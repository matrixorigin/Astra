//! Durable edge-to-cloud sync outbox.
//!
//! The session journal is the local fact log, but it is not a sync boundary by
//! itself: a local JSONL line only proves that the edge observed a fact.  This
//! module adds the missing durable queue boundary between local journal writes
//! and cloud ingestion.  Records have a stable logical event id, a separate
//! payload hash, explicit retry/backoff state, a contiguous ack watermark, and
//! poison isolation so one bad record cannot block later records forever.

use crate::session_journal::{JournalEvent, JournalEventType};
use crate::{OwnerScope, SessionArtifactStore};
use astra_core::canonical_json_string;
use astra_sync_protocol::{SYNC_OUTBOX_BATCH_BODY_LIMIT_BYTES, SyncOutboxEventBatch};
use fs2::FileExt;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::OpenOptions;
use std::io::{BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

/// Payload domain recorded by the durable outbox.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SyncDomain {
    Events,
    Tasks,
    Templates,
    Preferences,
}

impl std::fmt::Display for SyncDomain {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Events => "events",
            Self::Tasks => "tasks",
            Self::Templates => "templates",
            Self::Preferences => "preferences",
        })
    }
}

pub const SYNC_OUTBOX_SCHEMA_VERSION: u32 = 2;
pub const SYNC_OUTBOX_IN_FLIGHT_LEASE_MS: u64 = 5 * 60 * 1000;
pub const SYNC_OUTBOX_ACKED_RETAINED_RECORDS: usize = 128;
pub const SYNC_OUTBOX_ACK_TOMBSTONE_RETAINED_RECORDS: usize = 4096;
pub const SYNC_OUTBOX_SKIPPED_RETAINED_RECORDS: usize = 128;
/// Backlog level at which the outbox reports explicit degraded health. This is
/// intentionally a high-water mark, not an eviction limit: the canonical
/// journal and its at-least-once projection must never lose events merely
/// because cloud delivery is slow or unavailable.
pub const SYNC_OUTBOX_PENDING_HIGH_WATERMARK: usize = 8192;
const SYNC_OUTBOX_LOCK_TIMEOUT: Duration = Duration::from_secs(2);
const SYNC_OUTBOX_LOCK_POLL_INTERVAL: Duration = Duration::from_millis(10);
const SYNC_OUTBOX_DEFERRED_RETRY_DELAY: Duration = Duration::from_secs(16);

fn record_serialized_history<T: Serialize + ?Sized>(
    site: astra_core::history_work::HistoryWorkSite,
    value: &T,
    rows: usize,
) {
    if !astra_core::history_work::instrumentation_enabled() {
        return;
    }
    match astra_core::history_work::serialized_bytes(value) {
        Ok(bytes) => astra_core::history_work::record_operation(
            site,
            bytes,
            rows.try_into().unwrap_or(u64::MAX),
            0,
        ),
        Err(error) => astra_core::history_work::record_serialization_failure(site, &error),
    }
}

fn record_existing_history(
    site: astra_core::history_work::HistoryWorkSite,
    bytes: usize,
    rows: usize,
) {
    if astra_core::history_work::instrumentation_enabled() {
        astra_core::history_work::record_operation(
            site,
            bytes.try_into().unwrap_or(u64::MAX),
            rows.try_into().unwrap_or(u64::MAX),
            0,
        );
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SyncOutboxRecordState {
    Pending,
    InFlight,
    Acked,
    Poisoned,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SyncOutboxRecord {
    pub schema_version: u32,
    pub sequence: u64,
    pub record_id: String,
    pub domain: SyncDomain,
    pub session_id: String,
    pub event_type: String,
    pub event_ts: String,
    pub payload_hash: String,
    pub payload: Value,
    pub state: SyncOutboxRecordState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_retry_after_unix_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error_at_unix_ms: Option<u64>,
    pub created_at_unix_ms: u64,
    pub updated_at_unix_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acked_at_unix_ms: Option<u64>,
}

impl SyncOutboxRecord {
    pub fn canonical_payload_json(&self) -> String {
        let payload_json = canonical_json_string(&self.payload);
        record_existing_history(
            astra_core::history_work::HistoryWorkSite::SyncOutboxDeliverySerialization,
            payload_json.len(),
            1,
        );
        payload_json
    }

    pub fn delivery_event(&self) -> Value {
        self.delivery_event_from_payload(&self.canonical_payload_json(), self.sequence)
    }

    fn delivery_event_from_payload(&self, content: &str, sequence: u64) -> Value {
        serde_json::json!({
            "event_id": self.record_id,
            "session_id": self.session_id,
            "event_type": self.event_type,
            "content": content,
            "agent_id": "edge_sync",
            "agent_version": env!("CARGO_PKG_VERSION"),
            "metadata": {
                "sync_outbox": {
                    "schema_version": self.schema_version,
                    "record_id": self.record_id,
                    "sequence": sequence,
                    "payload_hash": self.payload_hash,
                    "event_ts": self.event_ts,
                }
            },
        })
    }
}

pub fn sync_outbox_canonical_payload_hash(payload: &Value) -> String {
    hash_canonical_payload(&canonical_json_string(payload))
}

fn hash_canonical_payload(payload_json: &str) -> String {
    record_existing_history(
        astra_core::history_work::HistoryWorkSite::SyncOutboxPayloadHash,
        payload_json.len(),
        1,
    );
    sha256_prefixed(payload_json.as_bytes())
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SyncOutboxFile {
    pub schema_version: u32,
    pub ack_watermark: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compacted_last_ack_at_unix_ms: Option<u64>,
    /// Server-wide backpressure applies to newly queued records and other
    /// processes as well as the batch which observed it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery_retry_after_unix_ms: Option<u64>,
    /// Per-source byte watermark for canonical session journals. The outbox is
    /// a derived delivery projection, so a process can recover a lost
    /// in-memory enqueue by replaying only journal bytes beyond this offset.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub journal_source_offsets: BTreeMap<String, u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub acked_tombstones: Vec<SyncOutboxAckTombstone>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub skipped_records: Vec<SyncOutboxSkippedRecord>,
    pub records: Vec<SyncOutboxRecord>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SyncOutboxAckTombstone {
    pub record_id: String,
    pub sequence: u64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub payload_hash: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SyncOutboxSkipKind {
    MissingSessionId,
    OversizedPayload,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SyncOutboxSkippedRecord {
    pub kind: SyncOutboxSkipKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub journal_location: Option<SyncOutboxJournalLocation>,
    pub event_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event_ts: Option<String>,
    pub reason: String,
    pub observed_at_unix_ms: u64,
}

/// Location in the local journal as it existed when the cursor advanced.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SyncOutboxJournalLocation {
    pub session_id: String,
    pub start_offset: u64,
    /// One-based index among nonblank records starting at `start_offset`.
    pub record_number: usize,
}

impl SyncOutboxJournalLocation {
    /// Find candidate source files without assuming which generation they hold.
    pub fn retained_source_paths(&self, owner: &OwnerScope) -> std::io::Result<Vec<PathBuf>> {
        let journal = crate::session_journal::journal_file_path_for_owner(owner, &self.session_id)?;
        let archive = journal.with_extension("jsonl.gz");
        let mut sources = Vec::new();
        for path in [journal, archive] {
            if path.try_exists()? {
                sources.push(path);
            }
        }
        Ok(sources)
    }
}

impl Default for SyncOutboxFile {
    fn default() -> Self {
        Self {
            schema_version: SYNC_OUTBOX_SCHEMA_VERSION,
            ack_watermark: 0,
            compacted_last_ack_at_unix_ms: None,
            delivery_retry_after_unix_ms: None,
            journal_source_offsets: BTreeMap::new(),
            acked_tombstones: Vec::new(),
            skipped_records: Vec::new(),
            records: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SyncOutboxEnqueueOutcome {
    LocalOnly,
    Skipped { kind: SyncOutboxSkipKind },
    Inserted { record_id: String, sequence: u64 },
    Duplicate { record_id: String, sequence: u64 },
    Poisoned { record_id: String, sequence: u64 },
}

/// Result of atomically projecting one append-only journal delta into the
/// outbox. A stale source offset means another process already advanced this
/// source; callers must reread from the returned offset instead of guessing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SyncOutboxJournalDeltaOutcome {
    Appended {
        end: u64,
        scanned_events: usize,
        inserted: usize,
        duplicates: usize,
        poisoned: usize,
        skipped: usize,
    },
    StaleSourceOffset {
        actual_offset: u64,
    },
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SyncOutboxJournalBatchOutcome {
    pub outcomes: BTreeMap<String, SyncOutboxJournalDeltaOutcome>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SyncOutboxAckOutcome {
    Acked { record_id: String, sequence: u64 },
    DuplicateAck { record_id: String, sequence: u64 },
    NotFound,
    Poisoned { record_id: String, sequence: u64 },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SyncOutboxDeliverySettlement {
    Ack {
        record_id: String,
        payload_hash: String,
    },
    Rejected {
        record_id: String,
        error: String,
    },
    /// A request-level failure with an unknown or non-record-specific outcome.
    /// Return the record to pending and retry later without poisoning it.
    Deferred {
        record_id: String,
        error: String,
        /// Server-directed delay; `None` uses the local retry default.
        retry_after: Option<std::time::Duration>,
    },
}

impl SyncOutboxDeliverySettlement {
    fn record_id(&self) -> &str {
        match self {
            Self::Ack { record_id, .. }
            | Self::Rejected { record_id, .. }
            | Self::Deferred { record_id, .. } => record_id,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SyncOutboxSettlementReport {
    pub acked: u32,
    pub failed: u32,
    pub missing: u32,
    pub poisoned: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SyncOutboxFailure {
    pub at_unix_ms: u64,
    pub reason: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SyncOutboxStatus {
    pub total: u64,
    pub pending: u64,
    pub ready: u64,
    pub claimable: u64,
    pub in_flight: u64,
    pub stale_in_flight: u64,
    pub acked: u64,
    #[serde(default)]
    pub ack_tombstones: u64,
    #[serde(default)]
    pub skipped: u64,
    pub poisoned: u64,
    pub retry_deferred: u64,
    /// Configured soft backlog threshold. Crossing it is visible degradation,
    /// not permission to delete or reject canonical events.
    #[serde(default)]
    pub pending_high_watermark: u64,
    #[serde(default)]
    pub pending_high_watermark_exceeded: bool,
    pub ack_watermark: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub oldest_pending_created_at_unix_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_retry_after_unix_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_pending_failure: Option<SyncOutboxFailure>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_historical_failure: Option<SyncOutboxFailure>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_ack_at_unix_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_skipped_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_skipped_event_type: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub skipped_journal_locations: Vec<SyncOutboxJournalLocation>,
    pub degraded: bool,
}

/// Blocking, file-backed durable outbox transaction boundary.
///
/// Every mutating method may wait for the cross-process file lock and perform
/// read/write/rename/fsync work. Async hosts must move the complete method call
/// to a blocking executor; moving only lock polling off-thread is insufficient.
#[derive(Debug, Clone)]
pub struct SyncOutboxStore {
    root: PathBuf,
}

impl SyncOutboxStore {
    pub fn local() -> Self {
        Self::for_owner(&crate::local_owner_scope())
            .expect("configured local owner scope must resolve an outbox path")
    }

    pub fn for_owner(owner_scope: &OwnerScope) -> std::io::Result<Self> {
        let root = crate::local_session_artifact_store()
            .owner_root(owner_scope)
            .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidInput, error))?
            .join("sync");
        Ok(Self::new(root))
    }

    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    pub fn path(&self) -> PathBuf {
        self.root.join("outbox.json")
    }

    pub fn enqueue_journal_event(
        &self,
        event: JournalEvent,
    ) -> std::io::Result<SyncOutboxEnqueueOutcome> {
        let mut outcomes = self.enqueue_journal_events(vec![event])?;
        // One input produces exactly one typed outcome. Keeping the single
        // event method as a thin wrapper means callers retain its precise
        // contract while multi-event turn sidecars share one lock/fsync.
        Ok(outcomes
            .pop()
            .expect("single outbox enqueue always returns one outcome"))
    }

    /// Enqueue a journal batch as one durable outbox transaction.
    ///
    /// Each event retains the same stable-id deduplication and poison rules as
    /// [`Self::enqueue_journal_event`]. The difference is purely transactional:
    /// callers that already committed an ordered journal sidecar batch do not
    /// pay one cross-process lock, file rewrite, and directory fsync per
    /// event.
    pub fn enqueue_journal_events(
        &self,
        events: Vec<JournalEvent>,
    ) -> std::io::Result<Vec<SyncOutboxEnqueueOutcome>> {
        if events.is_empty() {
            return Ok(Vec::new());
        }
        let now = unix_ms()?;
        let event_count = events.len();
        let candidates = events
            .into_iter()
            .map(|event| {
                if syncs_journal_event(&event) {
                    build_record(event, 0, now).map(Some)
                } else {
                    Ok(None)
                }
            })
            .collect::<std::io::Result<Vec<_>>>()?;
        if candidates.iter().all(Option::is_none) {
            return Ok(vec![SyncOutboxEnqueueOutcome::LocalOnly; event_count]);
        }
        self.with_state(|state| {
            let mut index = EnqueueIndex::new(
                state,
                candidates
                    .iter()
                    .flatten()
                    .filter_map(|item| item.as_ref().ok()),
            );
            Ok(candidates
                .into_iter()
                .map(|candidate| match candidate {
                    Some(Ok(record)) => index.enqueue(state, record, now),
                    Some(Err(skipped)) => {
                        let kind = skipped.kind.clone();
                        state.skipped_records.push(skipped);
                        SyncOutboxEnqueueOutcome::Skipped { kind }
                    }
                    None => SyncOutboxEnqueueOutcome::LocalOnly,
                })
                .collect())
        })
    }

    /// Return the durable cursor for an append-only canonical journal.
    pub fn journal_source_offset(&self, session_id: &str) -> std::io::Result<u64> {
        self.with_state_readonly(|state| {
            Ok(state
                .journal_source_offsets
                .get(session_id)
                .copied()
                .unwrap_or(0))
        })
    }

    /// Read several durable source cursors from one consistent outbox
    /// snapshot. This is the recovery counterpart to
    /// [`Self::append_journal_deltas`].
    pub fn journal_source_offsets(
        &self,
        session_ids: &[String],
    ) -> std::io::Result<BTreeMap<String, u64>> {
        self.with_state_readonly(|state| {
            Ok(session_ids
                .iter()
                .map(|session_id| {
                    (
                        session_id.clone(),
                        state
                            .journal_source_offsets
                            .get(session_id)
                            .copied()
                            .unwrap_or(0),
                    )
                })
                .collect())
        })
    }

    /// Project a journal byte range into the outbox and advance that journal's
    /// cursor in the exact same durable transaction.
    ///
    /// The source reader runs outside the outbox lock. `expected_offset` is
    /// therefore compared under the lock so multiple CLI processes cannot
    /// independently project overlapping ranges and accidentally move the
    /// cursor backwards.
    #[cfg(test)]
    pub(crate) fn append_journal_delta(
        &self,
        source_session_id: &str,
        expected_offset: u64,
        next_offset: u64,
        events: &[JournalEvent],
    ) -> std::io::Result<SyncOutboxJournalDeltaOutcome> {
        let source_session_id = source_session_id.to_string();
        let mut delta = PreparedJournalDelta::new(&self.root, &source_session_id, expected_offset);
        delta.next_offset = next_offset;
        let now = unix_ms()?;
        for event in events {
            delta.push(event.clone(), now)?;
        }
        let batch = self.append_journal_deltas(vec![delta])?;
        batch
            .outcomes
            .get(&source_session_id)
            .cloned()
            .ok_or_else(|| std::io::Error::other("single journal delta produced no batch outcome"))
    }

    /// Project several journal byte ranges in one durable outbox transaction.
    ///
    /// Hashing/serialization preparation happens before the file lock. Under
    /// the lock, every source still gets an independent stale-offset decision,
    /// but all accepted sources share one parse, rewrite, rename, and fsync.
    pub fn append_journal_deltas(
        &self,
        deltas: Vec<PreparedJournalDelta>,
    ) -> std::io::Result<SyncOutboxJournalBatchOutcome> {
        if deltas.is_empty() {
            return Ok(SyncOutboxJournalBatchOutcome::default());
        }
        let now = unix_ms()?;
        let mut source_ids = HashSet::with_capacity(deltas.len());
        for delta in &deltas {
            if delta.outbox_root != self.root {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "journal projection belongs to a different owner outbox",
                ));
            }
            if delta.next_offset < delta.expected_offset {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!(
                        "journal source offset cannot move backwards: session_id={}",
                        delta.source_session_id
                    ),
                ));
            }
            if !source_ids.insert(delta.source_session_id.as_str()) {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!(
                        "journal delta batch contains duplicate source session: {}",
                        delta.source_session_id
                    ),
                ));
            }
        }

        self.with_state(|state| {
            let mut outcomes = BTreeMap::new();
            let mut index = EnqueueIndex::new(
                state,
                deltas.iter().flat_map(|delta| delta.candidates.iter()),
            );
            for delta in deltas {
                let actual_offset = state
                    .journal_source_offsets
                    .get(&delta.source_session_id)
                    .copied()
                    .unwrap_or(0);
                if actual_offset != delta.expected_offset {
                    outcomes.insert(
                        delta.source_session_id,
                        SyncOutboxJournalDeltaOutcome::StaleSourceOffset { actual_offset },
                    );
                    continue;
                }

                let mut inserted = 0;
                let mut duplicates = 0;
                let mut poisoned = 0;
                for mut candidate in delta.candidates {
                    candidate.created_at_unix_ms = now;
                    candidate.updated_at_unix_ms = now;
                    match index.enqueue(state, candidate, now) {
                        SyncOutboxEnqueueOutcome::Inserted { .. } => inserted += 1,
                        SyncOutboxEnqueueOutcome::Duplicate { .. } => duplicates += 1,
                        SyncOutboxEnqueueOutcome::Poisoned { .. } => poisoned += 1,
                        SyncOutboxEnqueueOutcome::LocalOnly
                        | SyncOutboxEnqueueOutcome::Skipped { .. } => {
                            unreachable!("only deliverable records reach enqueue")
                        }
                    }
                }
                let skipped = delta.skipped_records.len();
                state
                    .skipped_records
                    .extend(delta.skipped_records.into_iter().map(|mut skipped| {
                        skipped.observed_at_unix_ms = now;
                        skipped
                    }));
                state
                    .journal_source_offsets
                    .insert(delta.source_session_id.clone(), delta.next_offset);
                outcomes.insert(
                    delta.source_session_id,
                    SyncOutboxJournalDeltaOutcome::Appended {
                        end: delta.next_offset,
                        scanned_events: delta.scanned_events,
                        inserted,
                        duplicates,
                        poisoned,
                        skipped,
                    },
                );
            }
            Ok(SyncOutboxJournalBatchOutcome { outcomes })
        })
    }

    pub fn record_skipped_journal_event(
        &self,
        event: &JournalEvent,
        kind: SyncOutboxSkipKind,
        reason: impl Into<String>,
    ) -> std::io::Result<()> {
        let reason = reason.into();
        self.with_state(|state| {
            state.skipped_records.push(SyncOutboxSkippedRecord {
                kind,
                journal_location: None,
                event_type: event_type_string(&event.event_type),
                event_ts: Some(event.ts.clone()).filter(|ts| !ts.trim().is_empty()),
                reason,
                observed_at_unix_ms: unix_ms()?,
            });
            state.compact_skipped_records();
            Ok(())
        })
    }

    pub fn acknowledge(
        &self,
        record_id: &str,
        payload_hash: Option<&str>,
    ) -> std::io::Result<SyncOutboxAckOutcome> {
        self.with_state(|state| {
            let Some(index) = state
                .records
                .iter()
                .position(|record| record.record_id == record_id)
            else {
                return Ok(SyncOutboxAckOutcome::NotFound);
            };
            Ok(acknowledge_record(
                &mut state.records[index],
                payload_hash,
                unix_ms()?,
            ))
        })
    }

    pub fn settle_delivery_batch(
        &self,
        settlements: &[SyncOutboxDeliverySettlement],
        service_retry_after: Option<std::time::Duration>,
    ) -> std::io::Result<SyncOutboxSettlementReport> {
        self.with_state(|state| {
            let now = unix_ms()?;
            if let Some(delay) = service_retry_after {
                let delay_ms = delay.as_millis().min(u128::from(u64::MAX)) as u64;
                let retry_at = now.saturating_add(delay_ms);
                state.delivery_retry_after_unix_ms = Some(
                    state
                        .delivery_retry_after_unix_ms
                        .unwrap_or(0)
                        .max(retry_at),
                );
            }
            let mut report = SyncOutboxSettlementReport::default();
            // Index only the current batch, then scan the outbox once. Looking
            // through the whole backlog for each settlement is quadratic.
            let mut positions = settlements
                .iter()
                .map(|settlement| (settlement.record_id(), None))
                .collect::<HashMap<_, _>>();
            for (index, record) in state.records.iter().enumerate() {
                if let Some(position) = positions.get_mut(record.record_id.as_str()) {
                    position.get_or_insert(index);
                }
            }
            for settlement in settlements {
                let Some(record) = positions
                    .get(settlement.record_id())
                    .copied()
                    .flatten()
                    .and_then(|index| state.records.get_mut(index))
                else {
                    report.missing = report.missing.saturating_add(1);
                    continue;
                };
                let updated = match settlement {
                    SyncOutboxDeliverySettlement::Ack { payload_hash, .. } => {
                        match acknowledge_record(record, Some(payload_hash.as_str()), now) {
                            SyncOutboxAckOutcome::Acked { .. }
                            | SyncOutboxAckOutcome::DuplicateAck { .. } => {
                                report.acked = report.acked.saturating_add(1);
                            }
                            SyncOutboxAckOutcome::Poisoned { .. } => {
                                report.poisoned = report.poisoned.saturating_add(1);
                            }
                            SyncOutboxAckOutcome::NotFound => {
                                report.missing = report.missing.saturating_add(1);
                            }
                        }
                        None
                    }
                    SyncOutboxDeliverySettlement::Rejected { error, .. } => {
                        Some(apply_delivery_rejection(record, error, now))
                    }
                    SyncOutboxDeliverySettlement::Deferred {
                        error, retry_after, ..
                    } => Some(apply_delivery_deferral(record, error, now, *retry_after)),
                };
                if let Some(updated) = updated {
                    if record.state == SyncOutboxRecordState::Poisoned {
                        report.poisoned = report.poisoned.saturating_add(1);
                    } else if updated {
                        report.failed = report.failed.saturating_add(1);
                    }
                }
            }
            Ok(report)
        })
    }

    /// Claim a count- and serialized-byte-bounded owned batch. The first ready
    /// record is always claimed so an oversized record reaches normal failure
    /// handling instead of permanently blocking the drain.
    pub fn claim_ready_records(
        &self,
        limit: usize,
        serialized_byte_budget: usize,
    ) -> std::io::Result<Vec<SyncOutboxRecord>> {
        self.with_state(|state| {
            // A competing claim made while we waited for the lock is not a clock rollback.
            let now = unix_ms()?;
            if state
                .delivery_retry_after_unix_ms
                .is_some_and(|deadline| deadline > now)
            {
                return Ok(Vec::new());
            }
            state.delivery_retry_after_unix_ms = None;
            let mut indices = Vec::new();
            let mut claimed_bytes = 0usize;
            let mut sessions = HashMap::<&str, usize>::new();
            for index in claimable_record_indices(&state.records, now) {
                if indices.len() >= limit {
                    break;
                }
                let record = &state.records[index];
                let count = sessions.entry(record.session_id.as_str()).or_default();
                if *count >= astra_sync_protocol::MAX_SYNC_OUTBOX_BATCH_EVENTS {
                    continue;
                }
                let record_bytes = serde_json::to_vec(record)
                    .map_err(std::io::Error::other)?
                    .len();
                if !indices.is_empty()
                    && claimed_bytes.saturating_add(record_bytes) > serialized_byte_budget
                {
                    break;
                }
                claimed_bytes = claimed_bytes.saturating_add(record_bytes);
                indices.push(index);
                *count += 1;
            }
            drop(sessions);
            let mut claimed = Vec::with_capacity(indices.len());
            for index in indices {
                let record = &mut state.records[index];
                // Preserve the last recorded failure time when upgrading an older outbox.
                if record.last_error.is_some() {
                    record
                        .last_error_at_unix_ms
                        .get_or_insert(record.updated_at_unix_ms);
                }
                record.state = SyncOutboxRecordState::InFlight;
                record.next_retry_after_unix_ms = None;
                record.updated_at_unix_ms = now;
                claimed.push(record.clone());
            }
            record_serialized_history(
                astra_core::history_work::HistoryWorkSite::SyncOutboxDeliveryClone,
                &claimed,
                claimed.len(),
            );
            Ok(claimed)
        })
    }

    /// Read a claimable snapshot without acquiring a delivery lease. A sender
    /// must still claim records, as another worker may take them first.
    pub fn ready_records(&self, limit: usize) -> std::io::Result<Vec<SyncOutboxRecord>> {
        self.with_state_readonly(|state| {
            let now = unix_ms()?;
            if state
                .delivery_retry_after_unix_ms
                .is_some_and(|deadline| deadline > now)
            {
                return Ok(Vec::new());
            }
            Ok(claimable_record_indices(&state.records, now)
                .take(limit)
                .map(|index| state.records[index].clone())
                .collect())
        })
    }

    pub fn status(&self) -> std::io::Result<SyncOutboxStatus> {
        self.status_with_observation(|| ())
            .map(|(status, ())| status)
    }

    /// Sample the caller's observation marker while the status is still protected
    /// by the outbox lock. The sampler must not block or re-enter the store.
    pub fn status_with_observation<T>(
        &self,
        sample: impl FnOnce() -> T,
    ) -> std::io::Result<(SyncOutboxStatus, T)> {
        self.with_state_readonly(|state| Ok((status_from_state(state, unix_ms()?), sample())))
    }

    fn with_state<R>(
        &self,
        f: impl FnOnce(&mut SyncOutboxFile) -> std::io::Result<R>,
    ) -> std::io::Result<R> {
        let path = self.path();
        self.locked(|state| {
            let result = f(state)?;
            // Compaction also recomputes the watermark once after all updates.
            state.compact_acked_tail();
            state.compact_skipped_records();
            write_state(&path, state)?;
            // The directory fsync is part of the same durable transaction as
            // the rename. Keep the cross-process lock until it succeeds so no
            // writer can observe and build on a state that has not crossed its
            // own durability boundary yet.
            sync_state_dir(&path)?;
            Ok(result)
        })
    }

    fn with_state_readonly<R>(
        &self,
        f: impl FnOnce(&SyncOutboxFile) -> std::io::Result<R>,
    ) -> std::io::Result<R> {
        self.locked(|state| f(state))
    }

    fn locked<R>(
        &self,
        f: impl FnOnce(&mut SyncOutboxFile) -> std::io::Result<R>,
    ) -> std::io::Result<R> {
        std::fs::create_dir_all(&self.root)?;
        let lock_path = self.root.join("outbox.lock");
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(lock_path)?;
        lock_exclusive_with_timeout(&lock, SYNC_OUTBOX_LOCK_TIMEOUT)?;
        let mut state = read_state(&self.path())?;
        state.normalize();
        let result = f(&mut state);
        let unlock_result = lock.unlock();

        // An explicit unlock failure is operational evidence, not a reason to
        // replay an already-committed transaction. The file handle is dropped
        // before this function returns, which releases the OS lock on every
        // supported platform (including Windows); surface the anomaly in logs
        // while preserving the authoritative operation result.
        match result {
            Ok(value) => {
                if let Err(unlock_err) = unlock_result {
                    tracing::warn!(
                        ?unlock_err,
                        "failed to unlock sync outbox after successful operation"
                    );
                }
                Ok(value)
            }
            Err(error) => {
                // Operation failed, unlock error is secondary
                if let Err(unlock_err) = unlock_result {
                    tracing::warn!(
                        ?unlock_err,
                        "failed to unlock sync outbox after failed operation"
                    );
                }
                Err(error)
            }
        }
    }
}

/// Transaction-local lookup for the submitted records, not another durable
/// index. Batch enqueue must not rescan the complete backlog for each event.
struct EnqueueIndex {
    positions: HashMap<String, (Option<usize>, Option<usize>)>,
    next_sequence: u64,
}

impl EnqueueIndex {
    fn new<'a>(
        state: &SyncOutboxFile,
        candidates: impl Iterator<Item = &'a SyncOutboxRecord>,
    ) -> Self {
        let mut positions = candidates
            .map(|candidate| (candidate.record_id.clone(), (None, None)))
            .collect::<HashMap<_, _>>();
        for (index, record) in state.records.iter().enumerate() {
            if let Some((position, _)) = positions.get_mut(&record.record_id) {
                position.get_or_insert(index);
            }
        }
        for (index, tombstone) in state.acked_tombstones.iter().enumerate() {
            if let Some((_, position)) = positions.get_mut(&tombstone.record_id) {
                position.get_or_insert(index);
            }
        }
        Self {
            positions,
            next_sequence: state.next_sequence(),
        }
    }

    fn enqueue(
        &mut self,
        state: &mut SyncOutboxFile,
        candidate: SyncOutboxRecord,
        now: u64,
    ) -> SyncOutboxEnqueueOutcome {
        let position = self
            .positions
            .get_mut(&candidate.record_id)
            .expect("the transaction indexed all submitted records");
        if let Some(index) = position.0 {
            let existing = &mut state.records[index];
            if existing.payload_hash == candidate.payload_hash {
                return SyncOutboxEnqueueOutcome::Duplicate {
                    record_id: existing.record_id.clone(),
                    sequence: existing.sequence,
                };
            }
            existing.state = SyncOutboxRecordState::Poisoned;
            existing.last_error_at_unix_ms = Some(now);
            existing.last_error = Some(format!(
                "same stable event id has different payload hash: existing={} incoming={}",
                existing.payload_hash, candidate.payload_hash
            ));
            existing.updated_at_unix_ms = now;
            return SyncOutboxEnqueueOutcome::Poisoned {
                record_id: existing.record_id.clone(),
                sequence: existing.sequence,
            };
        }
        if let Some(index) = position.1 {
            let tombstone = &state.acked_tombstones[index];
            if !tombstone.payload_hash.is_empty()
                && tombstone.payload_hash == candidate.payload_hash
            {
                return SyncOutboxEnqueueOutcome::Duplicate {
                    record_id: tombstone.record_id.clone(),
                    sequence: tombstone.sequence,
                };
            }

            let mut record = candidate;
            record.sequence = self.next_sequence;
            self.next_sequence = self.next_sequence.saturating_add(1);
            record.state = SyncOutboxRecordState::Poisoned;
            record.last_error_at_unix_ms = Some(now);
            record.last_error = Some(if tombstone.payload_hash.is_empty() {
                format!(
                    "compacted ack tombstone payload hash missing: record_id={}",
                    tombstone.record_id
                )
            } else {
                format!(
                    "compacted ack tombstone payload hash mismatch: tombstone={} incoming={}",
                    tombstone.payload_hash, record.payload_hash
                )
            });
            let outcome = SyncOutboxEnqueueOutcome::Poisoned {
                record_id: record.record_id.clone(),
                sequence: record.sequence,
            };
            position.0 = Some(state.records.len());
            state.records.push(record);
            return outcome;
        }

        let mut record = candidate;
        record.sequence = self.next_sequence;
        self.next_sequence = self.next_sequence.saturating_add(1);
        let outcome = SyncOutboxEnqueueOutcome::Inserted {
            record_id: record.record_id.clone(),
            sequence: record.sequence,
        };
        position.0 = Some(state.records.len());
        state.records.push(record);
        outcome
    }
}

fn lock_exclusive_with_timeout(lock: &std::fs::File, timeout: Duration) -> std::io::Result<()> {
    let deadline = Instant::now() + timeout;
    loop {
        match lock.try_lock_exclusive() {
            Ok(()) => return Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                let now = Instant::now();
                if now >= deadline {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        format!(
                            "timed out after {}ms waiting for the sync outbox lock",
                            timeout.as_millis()
                        ),
                    ));
                }
                std::thread::sleep(SYNC_OUTBOX_LOCK_POLL_INTERVAL.min(deadline - now));
            }
            Err(error) => return Err(error),
        }
    }
}

impl SyncOutboxFile {
    fn normalize(&mut self) {
        self.schema_version = SYNC_OUTBOX_SCHEMA_VERSION;
        self.records.sort_by_key(|record| record.sequence);
        self.compact_acked_tombstones();
        self.compact_skipped_records();
        self.recompute_ack_watermark();
    }

    fn next_sequence(&self) -> u64 {
        self.records
            .iter()
            .map(|record| record.sequence)
            .max()
            .unwrap_or(0)
            .saturating_add(1)
    }

    fn recompute_ack_watermark(&mut self) {
        let mut watermark = self.ack_watermark;
        if let Some(first_open_sequence) = self
            .records
            .iter()
            .filter(|record| {
                record.sequence > 0
                    && record.sequence <= watermark
                    && !record_is_terminal_for_watermark(record)
            })
            .map(|record| record.sequence)
            .min()
        {
            watermark = first_open_sequence.saturating_sub(1);
        }

        let terminal_sequences: std::collections::HashSet<u64> = self
            .records
            .iter()
            .filter(|record| {
                record.sequence > watermark && record_is_terminal_for_watermark(record)
            })
            .map(|record| record.sequence)
            .chain(
                self.acked_tombstones
                    .iter()
                    .filter(|tombstone| tombstone.sequence > watermark)
                    .map(|tombstone| tombstone.sequence),
            )
            .collect();
        while terminal_sequences.contains(&(watermark + 1)) {
            watermark += 1;
        }
        self.ack_watermark = watermark;
    }

    fn compact_acked_tail(&mut self) {
        self.recompute_ack_watermark();
        let compactable: Vec<u64> = self
            .records
            .iter()
            .filter(|record| {
                record.state == SyncOutboxRecordState::Acked
                    && record.sequence <= self.ack_watermark
            })
            .map(|record| record.sequence)
            .collect();
        let remove_count = compactable
            .len()
            .saturating_sub(SYNC_OUTBOX_ACKED_RETAINED_RECORDS);
        if remove_count == 0 {
            return;
        }
        let cutoff = compactable[remove_count - 1];
        let existing_tombstones: HashSet<String> = self
            .acked_tombstones
            .iter()
            .map(|tombstone| tombstone.record_id.clone())
            .collect();
        let mut new_tombstones = Vec::new();
        let mut new_tombstone_ids = HashSet::new();
        self.records.retain(|record| {
            let remove = record.state == SyncOutboxRecordState::Acked && record.sequence <= cutoff;
            if remove {
                self.compacted_last_ack_at_unix_ms = self
                    .compacted_last_ack_at_unix_ms
                    .max(record.acked_at_unix_ms);
            }
            if remove
                && !existing_tombstones.contains(&record.record_id)
                && new_tombstone_ids.insert(record.record_id.clone())
            {
                new_tombstones.push(SyncOutboxAckTombstone {
                    record_id: record.record_id.clone(),
                    sequence: record.sequence,
                    payload_hash: record.payload_hash.clone(),
                });
            }
            !remove
        });
        self.acked_tombstones.extend(new_tombstones);
        self.compact_acked_tombstones();
    }

    fn compact_acked_tombstones(&mut self) {
        self.acked_tombstones
            .sort_by_key(|tombstone| tombstone.sequence);
        let mut seen = HashSet::new();
        let mut deduped = Vec::with_capacity(self.acked_tombstones.len());
        for tombstone in self.acked_tombstones.iter().rev() {
            if seen.insert(tombstone.record_id.clone()) {
                deduped.push(tombstone.clone());
            }
        }
        deduped.reverse();
        self.acked_tombstones = deduped;
        let remove_count = self
            .acked_tombstones
            .len()
            .saturating_sub(SYNC_OUTBOX_ACK_TOMBSTONE_RETAINED_RECORDS);
        if remove_count > 0 {
            self.acked_tombstones.drain(0..remove_count);
        }
    }

    fn compact_skipped_records(&mut self) {
        let remove_count = self
            .skipped_records
            .len()
            .saturating_sub(SYNC_OUTBOX_SKIPPED_RETAINED_RECORDS);
        if remove_count > 0 {
            self.skipped_records.drain(0..remove_count);
        }
    }
}

/// A provisional projection of one durable journal prefix. Its cursor becomes
/// authoritative only when the outbox transaction accepts the expected offset.
#[cfg_attr(test, derive(Clone))]
pub struct PreparedJournalDelta {
    outbox_root: PathBuf,
    source_session_id: String,
    expected_offset: u64,
    next_offset: u64,
    scanned_events: usize,
    candidates: Vec<SyncOutboxRecord>,
    skipped_records: Vec<SyncOutboxSkippedRecord>,
}

fn syncs_journal_event(event: &JournalEvent) -> bool {
    // CLI transcript replay and process startup timing belong to the local
    // journal. Hosted replay and audit use their own conversation and Run facts.
    !matches!(
        event.event_type,
        JournalEventType::TranscriptItem | JournalEventType::Bootstrap
    ) && !(event.event_type.is_turn_diagnostic()
        && event
            .metadata
            .as_ref()
            .and_then(|metadata| metadata.get(crate::session_journal::LOCAL_TURN_DIAGNOSTIC_SPILL))
            .and_then(serde_json::Value::as_bool)
            == Some(true))
}

impl PreparedJournalDelta {
    fn new(outbox_root: &Path, source_session_id: &str, expected_offset: u64) -> Self {
        Self {
            outbox_root: outbox_root.to_owned(),
            source_session_id: source_session_id.to_owned(),
            expected_offset,
            next_offset: expected_offset,
            scanned_events: 0,
            candidates: Vec::new(),
            skipped_records: Vec::new(),
        }
    }

    pub fn source_session_id(&self) -> &str {
        &self.source_session_id
    }

    pub fn next_offset(&self) -> u64 {
        self.next_offset
    }

    fn push(&mut self, event: JournalEvent, now: u64) -> std::io::Result<()> {
        self.scanned_events += 1;
        if !syncs_journal_event(&event) {
            return Ok(());
        }
        let projected = if event
            .session_id
            .as_deref()
            .is_none_or(|session_id| session_id.trim().is_empty())
        {
            Err(SyncOutboxSkippedRecord {
                kind: SyncOutboxSkipKind::MissingSessionId,
                journal_location: None,
                event_type: event_type_string(&event.event_type),
                event_ts: Some(event.ts.clone()).filter(|timestamp| !timestamp.trim().is_empty()),
                reason: "journal event has no session_id and cannot be delivered to /events".into(),
                observed_at_unix_ms: now,
            })
        } else {
            build_record(event, 0, now)?
        };
        match projected {
            Ok(record) => self.candidates.push(record),
            Err(mut skipped) => {
                skipped.journal_location =
                    astra_core::session_id::validate(&self.source_session_id)
                        .is_ok()
                        .then(|| SyncOutboxJournalLocation {
                            session_id: self.source_session_id.clone(),
                            start_offset: self.expected_offset,
                            record_number: self.scanned_events,
                        });
                self.skipped_records.push(skipped);
            }
        }
        Ok(())
    }
}

/// Project one owner-scoped source without retaining its full local history.
/// No outbox state is modified until [`SyncOutboxStore::append_journal_deltas`]
/// commits the returned prefix together with its records.
pub fn prepare_journal_delta_for_owner(
    owner_scope: &OwnerScope,
    session_id: &str,
    offset: u64,
) -> std::io::Result<PreparedJournalDelta> {
    let store = SyncOutboxStore::for_owner(owner_scope)?;
    let mut delta = PreparedJournalDelta::new(&store.root, session_id, offset);
    let now = unix_ms()?;
    delta.next_offset = crate::session_journal::visit_durable_journal_append_delta_for_owner(
        owner_scope,
        session_id,
        offset,
        |event| delta.push(event, now),
    )?;
    Ok(delta)
}

fn build_record(
    mut event: JournalEvent,
    sequence: u64,
    now: u64,
) -> std::io::Result<Result<SyncOutboxRecord, SyncOutboxSkippedRecord>> {
    // The local journal owns prompt replay. Cloud events retain audit facts,
    // while hosted continuation and portable checkpoints use their own stores.
    // Remove local-only fields before serialization instead of copying their
    // potentially large contents into a JSON value only to discard them.
    event.conversation_commit = None;
    if let Some(calls) = &mut event.tool_calls {
        for call in calls {
            call.args_full = None;
            call.result_full = None;
            call.result_artifact = None;
            call.runtime_advisories.clear();
            call.runtime_advisory_artifact = None;
        }
    }
    let payload = serde_json::to_value(&event).map_err(invalid_data)?;
    let canonical = canonical_json_string(&payload);
    let event_type = event_type_string(&event.event_type);
    // The wire envelope contains the canonical JSON as a string, so even a
    // payload exactly at the body limit cannot fit in a singleton request.
    let oversized = |event_type| {
        Ok(Err(SyncOutboxSkippedRecord {
            kind: SyncOutboxSkipKind::OversizedPayload,
            journal_location: None,
            event_type,
            event_ts: None,
            reason: format!(
                "journal payload is {} canonical bytes and cannot fit the encoded sync request",
                canonical.len()
            ),
            observed_at_unix_ms: now,
        }))
    };
    if canonical.len() >= SYNC_OUTBOX_BATCH_BODY_LIMIT_BYTES {
        return oversized(event_type);
    }
    let payload_hash = hash_canonical_payload(&canonical);
    let record_id = sync_outbox_stable_event_id(&event, &payload_hash)?;
    let record = SyncOutboxRecord {
        schema_version: SYNC_OUTBOX_SCHEMA_VERSION,
        sequence,
        record_id,
        domain: SyncDomain::Events,
        session_id: event.session_id.clone().unwrap_or_default(),
        event_type,
        event_ts: event.ts.clone(),
        payload_hash,
        payload,
        state: SyncOutboxRecordState::Pending,
        next_retry_after_unix_ms: None,
        last_error: None,
        last_error_at_unix_ms: None,
        created_at_unix_ms: now,
        updated_at_unix_ms: now,
        acked_at_unix_ms: None,
    };
    // The durable sequence is assigned later. Reserve enough room for its
    // longest representation, including all envelope and JSON string escaping.
    let request = SyncOutboxEventBatch::new(vec![
        record.delivery_event_from_payload(&canonical, u64::MAX),
    ]);
    if !astra_turn_types::json_serialized_fits(&request, SYNC_OUTBOX_BATCH_BODY_LIMIT_BYTES as u64)
        .map_err(invalid_data)?
    {
        return oversized(record.event_type);
    }
    Ok(Ok(record))
}

pub fn sync_outbox_stable_event_id(
    event: &JournalEvent,
    payload_hash: &str,
) -> std::io::Result<String> {
    let event_type = event_type_string(&event.event_type);
    let identity = serde_json::json!({
        "session_id": event.session_id.as_deref().unwrap_or(""),
        "type": event_type,
        "ts": event.ts,
        "turn": event.turn,
        "agentic_step": event.agentic_step,
        "config_key": event.config_key,
        "trace_id": event.metadata.as_ref().and_then(|m| m.get("trace_id")).cloned(),
    });
    let identity_json = canonical_json_string(&identity);
    let id_input = format!("{identity_json}|payload:{payload_hash}");
    Ok(format!(
        "sync_evt_{}",
        sha256_hex_with_namespace(b"astra-sync-outbox-event-id", id_input.as_bytes())
    ))
}

fn event_type_string(event_type: &JournalEventType) -> String {
    serde_json::to_value(event_type)
        .ok()
        .and_then(|value| value.as_str().map(ToOwned::to_owned))
        .unwrap_or_else(|| format!("{event_type:?}"))
}

fn read_state(path: &Path) -> std::io::Result<SyncOutboxFile> {
    let mut file = match OpenOptions::new().read(true).open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(SyncOutboxFile::default());
        }
        Err(error) => return Err(error),
    };
    let mut text = String::new();
    file.read_to_string(&mut text)?;
    if text.trim().is_empty() {
        return Ok(SyncOutboxFile::default());
    }
    let state: SyncOutboxFile = serde_json::from_str(&text).map_err(invalid_data)?;
    record_existing_history(
        astra_core::history_work::HistoryWorkSite::SyncOutboxQueueRead,
        text.len(),
        state.records.len(),
    );
    Ok(state)
}

fn write_state(path: &Path, state: &SyncOutboxFile) -> std::io::Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let tmp = path.with_extension(format!("json.tmp.{}", fastrand::u64(..)));
    let file = OpenOptions::new().create_new(true).write(true).open(&tmp)?;
    let result = (|| {
        let mut writer = BufWriter::new(file);
        write_state_json(&mut writer, state)?;
        if astra_core::history_work::instrumentation_enabled() {
            match writer.get_ref().metadata() {
                Ok(metadata) => record_existing_history(
                    astra_core::history_work::HistoryWorkSite::SyncOutboxQueueRewrite,
                    usize::try_from(metadata.len()).unwrap_or(usize::MAX),
                    state.records.len(),
                ),
                Err(error) => tracing::debug!(?error, "outbox write size unavailable"),
            }
        }
        writer.get_ref().sync_data()
    })();
    if let Err(error) = result {
        let _ = std::fs::remove_file(&tmp);
        return Err(error);
    }
    if let Err(error) = std::fs::rename(&tmp, path) {
        let _ = std::fs::remove_file(&tmp);
        return Err(error);
    }
    Ok(())
}

fn write_state_json(writer: &mut impl Write, state: &SyncOutboxFile) -> std::io::Result<()> {
    serde_json::to_writer(&mut *writer, state).map_err(std::io::Error::from)?;
    writer.write_all(b"\n")?;
    writer.flush()
}

/// Sync the directory after a write. Callers hold the exclusive outbox lock so
/// the file rename and its durability barrier form one ordered transaction.
fn sync_state_dir(path: &Path) -> std::io::Result<()> {
    let Some(parent) = path.parent() else {
        return Ok(());
    };
    OpenOptions::new().read(true).open(parent)?.sync_all()
}

fn status_from_state(state: &SyncOutboxFile, now: u64) -> SyncOutboxStatus {
    let mut status = SyncOutboxStatus {
        total: state.records.len() as u64,
        ack_watermark: state.ack_watermark,
        last_ack_at_unix_ms: state.compacted_last_ack_at_unix_ms,
        ack_tombstones: state.acked_tombstones.len() as u64,
        skipped: state.skipped_records.len() as u64,
        pending_high_watermark: SYNC_OUTBOX_PENDING_HIGH_WATERMARK as u64,
        last_skipped_reason: state
            .skipped_records
            .last()
            .map(|record| record.reason.clone()),
        last_skipped_event_type: state
            .skipped_records
            .last()
            .map(|record| record.event_type.clone()),
        skipped_journal_locations: state
            .skipped_records
            .iter()
            .filter_map(|record| record.journal_location.clone())
            .collect(),
        ..Default::default()
    };
    let service_retry = state
        .delivery_retry_after_unix_ms
        .filter(|deadline| *deadline > now);
    if service_retry.is_none() {
        status.claimable = claimable_record_indices(&state.records, now).count() as u64;
    }
    let mut last_pending_failure: Option<&SyncOutboxRecord> = None;
    let mut last_historical_failure: Option<&SyncOutboxRecord> = None;
    let failure_time = |record: &SyncOutboxRecord| {
        record
            .last_error_at_unix_ms
            .unwrap_or(record.updated_at_unix_ms)
    };
    for record in &state.records {
        status.last_ack_at_unix_ms = status.last_ack_at_unix_ms.max(record.acked_at_unix_ms);
        match record.state {
            SyncOutboxRecordState::Pending => {
                status.pending += 1;
                status.oldest_pending_created_at_unix_ms = Some(
                    status
                        .oldest_pending_created_at_unix_ms
                        .map_or(record.created_at_unix_ms, |old| {
                            old.min(record.created_at_unix_ms)
                        }),
                );
                if record
                    .next_retry_after_unix_ms
                    .is_some_and(|retry_at| retry_at > now)
                {
                    status.retry_deferred += 1;
                    status.next_retry_after_unix_ms = Some(
                        status
                            .next_retry_after_unix_ms
                            .map_or(record.next_retry_after_unix_ms.unwrap_or(now), |old| {
                                old.min(record.next_retry_after_unix_ms.unwrap_or(now))
                            }),
                    );
                } else {
                    status.ready += 1;
                }
            }
            SyncOutboxRecordState::InFlight => {
                status.in_flight += 1;
                if in_flight_lease_expired(record, now) {
                    status.stale_in_flight += 1;
                } else {
                    let retry_at = record
                        .updated_at_unix_ms
                        .saturating_add(SYNC_OUTBOX_IN_FLIGHT_LEASE_MS);
                    status.next_retry_after_unix_ms = Some(
                        status
                            .next_retry_after_unix_ms
                            .map_or(retry_at, |old| old.min(retry_at)),
                    );
                }
            }
            SyncOutboxRecordState::Acked => status.acked += 1,
            SyncOutboxRecordState::Poisoned => status.poisoned += 1,
        }
        if record.last_error.is_some() {
            let latest = match record.state {
                SyncOutboxRecordState::Pending | SyncOutboxRecordState::InFlight => {
                    &mut last_pending_failure
                }
                SyncOutboxRecordState::Poisoned => &mut last_historical_failure,
                SyncOutboxRecordState::Acked => continue,
            };
            if latest.is_none_or(|previous| failure_time(previous) <= failure_time(record)) {
                *latest = Some(record);
            }
        }
    }
    let failure = |record: &SyncOutboxRecord| {
        record.last_error.as_ref().map(|reason| SyncOutboxFailure {
            at_unix_ms: failure_time(record),
            reason: reason.clone(),
        })
    };
    status.last_pending_failure = last_pending_failure.and_then(failure);
    status.last_historical_failure = last_historical_failure.and_then(failure);
    let open_backlog = status.pending.saturating_add(status.in_flight);
    if open_backlog > 0
        && let Some(deadline) = service_retry
    {
        status.next_retry_after_unix_ms = Some(deadline);
    }
    status.pending_high_watermark_exceeded = open_backlog > status.pending_high_watermark;
    status.degraded = status.poisoned > 0
        || status.retry_deferred > 0
        || status.stale_in_flight > 0
        || status.skipped > 0
        || status.pending_high_watermark_exceeded;
    status
}

/// A session's unresolved prefix owns its ordering. Derive the barrier from
/// durable record states so independent sessions remain claimable without a
/// second lease or scheduler.
fn claimable_record_indices(
    records: &[SyncOutboxRecord],
    now: u64,
) -> impl Iterator<Item = usize> + '_ {
    let mut blocked = HashSet::new();
    records
        .iter()
        .enumerate()
        .filter_map(move |(index, record)| {
            if record_is_terminal_for_watermark(record)
                || blocked.contains(record.session_id.as_str())
            {
                return None;
            }
            if !record_ready_for_claim(record, now) {
                blocked.insert(record.session_id.as_str());
                return None;
            }
            Some(index)
        })
}

fn in_flight_lease_expired(record: &SyncOutboxRecord, now: u64) -> bool {
    // A persistent lease needs wall-clock timestamps to survive process
    // restart. If the wall clock moves backwards past the recorded claim,
    // prefer an idempotent redelivery over leaving the outbox stuck until the
    // clock catches up. Stable record ids make that the safe at-least-once
    // failure mode.
    now < record.updated_at_unix_ms
        || record
            .updated_at_unix_ms
            .saturating_add(SYNC_OUTBOX_IN_FLIGHT_LEASE_MS)
            <= now
}

fn record_ready_for_claim(record: &SyncOutboxRecord, now: u64) -> bool {
    (record.state == SyncOutboxRecordState::Pending
        && record
            .next_retry_after_unix_ms
            .is_none_or(|retry_at| retry_at <= now))
        || (record.state == SyncOutboxRecordState::InFlight && in_flight_lease_expired(record, now))
}

fn record_is_terminal_for_watermark(record: &SyncOutboxRecord) -> bool {
    matches!(
        record.state,
        SyncOutboxRecordState::Acked | SyncOutboxRecordState::Poisoned
    )
}

fn acknowledge_record(
    record: &mut SyncOutboxRecord,
    payload_hash: Option<&str>,
    now: u64,
) -> SyncOutboxAckOutcome {
    if record.state == SyncOutboxRecordState::Acked {
        return SyncOutboxAckOutcome::DuplicateAck {
            record_id: record.record_id.clone(),
            sequence: record.sequence,
        };
    }
    if let Some(hash) = payload_hash
        && hash != record.payload_hash
    {
        record.state = SyncOutboxRecordState::Poisoned;
        record.last_error_at_unix_ms = Some(now);
        record.last_error = Some(format!(
            "ack payload hash mismatch: stored={} ack={}",
            record.payload_hash, hash
        ));
        record.updated_at_unix_ms = now;
        return SyncOutboxAckOutcome::Poisoned {
            record_id: record.record_id.clone(),
            sequence: record.sequence,
        };
    }
    record.state = SyncOutboxRecordState::Acked;
    // The journal owns the canonical payload. Acked records only need their
    // identity and hash for deduplication, not another retained payload copy.
    record.payload = Value::Null;
    record.acked_at_unix_ms = Some(now);
    record.updated_at_unix_ms = now;
    record.last_error = None;
    record.last_error_at_unix_ms = None;
    record.next_retry_after_unix_ms = None;
    SyncOutboxAckOutcome::Acked {
        record_id: record.record_id.clone(),
        sequence: record.sequence,
    }
}

fn apply_delivery_rejection(record: &mut SyncOutboxRecord, error: &str, now: u64) -> bool {
    if matches!(
        record.state,
        SyncOutboxRecordState::Acked | SyncOutboxRecordState::Poisoned
    ) {
        return false;
    }
    record.state = SyncOutboxRecordState::Poisoned;
    record.last_error_at_unix_ms = Some(now);
    record.last_error = Some(error.to_string());
    record.updated_at_unix_ms = now;
    record.next_retry_after_unix_ms = None;
    true
}

fn apply_delivery_deferral(
    record: &mut SyncOutboxRecord,
    error: &str,
    now: u64,
    retry_after: Option<std::time::Duration>,
) -> bool {
    if matches!(
        record.state,
        SyncOutboxRecordState::Acked | SyncOutboxRecordState::Poisoned
    ) {
        return false;
    }
    record.state = SyncOutboxRecordState::Pending;
    record.last_error_at_unix_ms = Some(now);
    record.last_error = Some(error.to_string());
    record.updated_at_unix_ms = now;
    let delay = retry_after.unwrap_or(SYNC_OUTBOX_DEFERRED_RETRY_DELAY);
    let delay_ms = delay.as_millis().min(u128::from(u64::MAX)) as u64;
    record.next_retry_after_unix_ms = Some(now.saturating_add(delay_ms));
    true
}

fn unix_ms() -> std::io::Result<u64> {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .map_err(|error| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("system clock is before UNIX epoch: {error}"),
            )
        })
}

fn sha256_prefixed(bytes: &[u8]) -> String {
    format!("sha256:{}", sha256_hex_with_namespace(b"", bytes))
}

fn sha256_hex_with_namespace(namespace: &[u8], bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    if !namespace.is_empty() {
        hasher.update((namespace.len() as u64).to_be_bytes());
        hasher.update(namespace);
    }
    hasher.update((bytes.len() as u64).to_be_bytes());
    hasher.update(bytes);
    format!("{:x}", hasher.finalize())
}

fn invalid_data(error: impl std::fmt::Display) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::session_journal::JournalDirGuard;

    #[test]
    fn local_diagnostic_spill_does_not_expand_cloud_sync_or_hide_audit() {
        use crate::session_journal::{
            LOCAL_TURN_DIAGNOSTIC_SPILL, TURN_EVENT_BUFFER_CAP, TURN_EVENT_SPILL_BATCH,
            TurnEventBuffer,
        };

        let temp = tempfile::tempdir().unwrap();
        let _guard = JournalDirGuard::new(temp.path());
        let owner = OwnerScope::user("spill-owner").unwrap();
        let session = "spill-sync-session";
        let mut buffer = TurnEventBuffer::begin_turn(Some(session), 1);
        buffer
            .bind_journal_owner(Some(owner.id()), session)
            .unwrap();
        for index in 0..(TURN_EVENT_BUFFER_CAP + TURN_EVENT_SPILL_BATCH + 7) {
            let mut event = JournalEvent::base_public(JournalEventType::TraceSpan, Some(session));
            event.metadata = Some(serde_json::json!({"index":index}));
            buffer.record(event);
        }
        buffer
            .flush_for_owner(Some(owner.id()), session, false)
            .unwrap();
        let delta = prepare_journal_delta_for_owner(&owner, session, 0).unwrap();
        assert_eq!(
            delta
                .candidates
                .iter()
                .filter(|item| item.event_type == "trace_span")
                .count(),
            TURN_EVENT_BUFFER_CAP
        );
        let first_trace = delta
            .candidates
            .iter()
            .find(|item| item.event_type == "trace_span")
            .unwrap();
        assert_eq!(
            first_trace.payload["metadata"]["turn_events_before_trace_window"],
            TURN_EVENT_SPILL_BATCH + 7
        );

        let mut audit = JournalEvent::base_public(JournalEventType::PermissionAudit, Some(session));
        audit.metadata = Some(serde_json::json!({(LOCAL_TURN_DIAGNOSTIC_SPILL):true}));
        assert!(
            syncs_journal_event(&audit),
            "a diagnostic marker must not suppress audit events"
        );
    }

    fn test_store() -> (tempfile::TempDir, JournalDirGuard, SyncOutboxStore) {
        let temp = tempfile::tempdir().expect("tempdir");
        let guard = JournalDirGuard::new(temp.path());
        let store = SyncOutboxStore::local();
        (temp, guard, store)
    }

    fn event(value: &str) -> JournalEvent {
        let mut event = JournalEvent::config_change(Some("sess-1"), "model", value);
        event.ts = "2026-07-08T00:00:00Z".to_string();
        event
    }

    fn delta(
        source: &str,
        start: u64,
        end: u64,
        events: Vec<JournalEvent>,
    ) -> PreparedJournalDelta {
        let mut delta = PreparedJournalDelta::new(&SyncOutboxStore::local().root, source, start);
        delta.next_offset = end;
        let now = unix_ms().unwrap();
        for event in events {
            delta.push(event, now).unwrap();
        }
        delta
    }

    #[test]
    fn owned_audit_projection_preserves_payload_and_identity() {
        use crate::session_journal::{
            ToolCallRecord, ToolResultArtifactDescriptor, ToolResultDocumentKind,
        };

        let mut event = event("model");
        event.metadata = Some(serde_json::json!({
            "trace_id": "trace",
            "args_full": {"result_full": "nested data must stay"}
        }));
        let artifact = ToolResultArtifactDescriptor {
            document_kind: ToolResultDocumentKind::Result,
            version: 1,
            call_id: "call".into(),
            run_id: "run".into(),
            byte_len: 12,
            content_sha256: "hash".into(),
        };
        event.tool_calls = Some(vec![ToolCallRecord {
            name: "bash".into(),
            ok: false,
            args_full: Some("large input".into()),
            result_full: Some("large output".into()),
            result_artifact: Some(artifact.clone()),
            runtime_advisories: vec!["detail".into()],
            runtime_advisory_artifact: Some(artifact),
            result_preview: Some("failed".into()),
            ..Default::default()
        }]);
        // The previous cloud contract removed only these top-level fields;
        // compare canonical bytes, hash and event identity against that contract.
        let mut expected = serde_json::to_value(&event).unwrap();
        expected
            .as_object_mut()
            .unwrap()
            .remove("conversation_commit");
        for call in expected["tool_calls"].as_array_mut().unwrap() {
            let call = call.as_object_mut().unwrap();
            for name in [
                "args_full",
                "result_full",
                "result_artifact",
                "runtime_advisories",
                "runtime_advisory_artifact",
            ] {
                call.remove(name);
            }
        }
        let expected_json = canonical_json_string(&expected);
        let expected_hash = hash_canonical_payload(&expected_json);
        let expected_id = sync_outbox_stable_event_id(&event, &expected_hash).unwrap();
        let actual = build_record(event, 0, 123).unwrap().unwrap();
        assert_eq!(actual.canonical_payload_json(), expected_json);
        assert_eq!(actual.payload_hash, expected_hash);
        assert_eq!(actual.record_id, expected_id);
        assert_eq!(
            actual.payload["metadata"]["args_full"]["result_full"],
            "nested data must stay"
        );
    }

    #[test]
    fn invalid_journal_does_not_commit_a_partial_projection() {
        let (_temp, _guard, store) = test_store();
        let session = "invalid-source";
        let path = crate::session_journal::journal_file_path(session);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let first = serde_json::to_vec(&event("ok")).unwrap();
        for invalid in [&b"not-json\n"[..], &b"\xff\n"[..]] {
            let mut source = first.clone();
            source.push(b'\n');
            source.extend_from_slice(invalid);
            std::fs::write(&path, source).unwrap();
            let error = match prepare_journal_delta_for_owner(&OwnerScope::local_user(), session, 0)
            {
                Ok(_) => panic!("invalid complete record must fail"),
                Err(error) => error,
            };
            assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
            assert!(error.to_string().contains("append line 2"));
            assert_eq!(store.journal_source_offset(session).unwrap(), 0);
            assert_eq!(store.status().unwrap().pending, 0);
        }
    }

    #[test]
    fn prepared_records_use_enqueue_time_for_pending_age() {
        let (_temp, _guard, store) = test_store();
        let mut prepared = delta("sess-1", 0, 1, vec![event("ready")]);
        prepared.candidates[0].created_at_unix_ms = 1;
        prepared.candidates[0].updated_at_unix_ms = 1;
        let before = unix_ms().unwrap();
        store.append_journal_deltas(vec![prepared]).unwrap();
        assert!(
            store
                .status()
                .unwrap()
                .oldest_pending_created_at_unix_ms
                .unwrap()
                >= before
        );
    }

    #[test]
    fn prepared_source_cannot_be_committed_to_another_owner() {
        let temp = tempfile::tempdir().unwrap();
        let _guard = JournalDirGuard::new(temp.path());
        let owner_a = OwnerScope::user("owner-a").unwrap();
        let owner_b = OwnerScope::user("owner-b").unwrap();
        let source = "same-session";
        let path = crate::session_journal::journal_file_path_for_owner(&owner_a, source).unwrap();
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let event = JournalEvent::config_change(Some(source), "model", "private");
        std::fs::write(
            &path,
            format!("{}\n", serde_json::to_string(&event).unwrap()),
        )
        .unwrap();

        let a = SyncOutboxStore::for_owner(&owner_a).unwrap();
        let b = SyncOutboxStore::for_owner(&owner_b).unwrap();
        let delta = prepare_journal_delta_for_owner(&owner_a, source, 0).unwrap();
        let error = b.append_journal_deltas(vec![delta.clone()]).unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
        assert_eq!(b.journal_source_offset(source).unwrap(), 0);
        assert_eq!(b.status().unwrap().pending, 0);
        a.append_journal_deltas(vec![delta]).unwrap();
        assert_eq!(a.status().unwrap().pending, 1);
    }

    #[test]
    fn journal_sync_keeps_prompt_replay_local_and_preserves_audit_payload() {
        use astra_turn_types::{
            CONVERSATION_COMMIT_SCHEMA_VERSION, CONVERSATION_PROJECTION_SCHEMA_VERSION,
            ConversationCommitV1, ConversationDeltaV1, ConversationReplaceReason,
            DEFAULT_CONVERSATION_BRANCH_ID, SESSION_CURSOR_SCHEMA_VERSION, SessionCursorV1,
            canonical_conversation_root,
        };

        let (_temp, _guard, store) = test_store();
        let session = "local-continuation";
        let messages: Vec<_> = (0..16)
            .map(|turn| {
                serde_json::json!({
                    "role": "user",
                    "content": format!("Retained input {turn}\n{}", "x".repeat(272 * 1024)),
                })
            })
            .collect();
        let commit = ConversationCommitV1 {
            schema_version: CONVERSATION_COMMIT_SCHEMA_VERSION,
            base_root_hash: canonical_conversation_root(&[]),
            cursor: SessionCursorV1 {
                schema_version: SESSION_CURSOR_SCHEMA_VERSION,
                owner_id: OwnerScope::local_user().id().to_owned(),
                session_id: session.into(),
                branch_id: DEFAULT_CONVERSATION_BRANCH_ID.into(),
                completed_turn: 16,
                journal_event_seq: 1,
                conversation_seq: 1,
                canonical_root_hash: canonical_conversation_root(&messages),
                projection_schema: CONVERSATION_PROJECTION_SCHEMA_VERSION,
                compaction_generation: 1,
                config_version_id: None,
            },
            delta: ConversationDeltaV1::Replace {
                messages,
                reason: ConversationReplaceReason::Compaction,
            },
        };
        let mut turn = JournalEvent::turn(
            Some(session),
            16,
            Some("test"),
            "question",
            "answer",
            1,
            10,
            5,
            1,
        );
        turn.metadata = Some(serde_json::json!({"trace_id":"trace-16"}));
        turn.tool_calls = Some(vec![
            serde_json::from_value(
                serde_json::json!({"name":"lookup","ok":true,"ms":3,"tool_call_id":"call-16"}),
            )
            .unwrap(),
        ]);
        let mut expected = serde_json::to_value(&turn).unwrap();
        let call = &mut turn.tool_calls.as_mut().unwrap()[0];
        call.args_full = Some("a".repeat(256 * 1024));
        call.result_full = Some("b".repeat(192 * 1024));
        call.runtime_advisories = vec!["c".repeat(128 * 1024)];
        call.result_preview = Some("lookup succeeded".into());
        expected["tool_calls"][0]["result_preview"] = "lookup succeeded".into();
        let previous_cloud_bytes =
            canonical_json_string(&serde_json::to_value(&turn).unwrap()).len();
        turn.conversation_commit = Some(commit.clone());
        let writer = crate::session_journal::JournalWriter::new(session).unwrap();
        writer.append(&turn).unwrap();

        let delta = prepare_journal_delta_for_owner(&OwnerScope::local_user(), session, 0).unwrap();
        let next_offset = delta.next_offset();
        store.append_journal_deltas(vec![delta]).unwrap();

        let reopened = SyncOutboxStore::local();
        assert_eq!(
            reopened.journal_source_offset(session).unwrap(),
            next_offset
        );
        let record = reopened
            .ready_records(10)
            .unwrap()
            .into_iter()
            .find(|record| record.event_type == "turn")
            .expect("projected turn");
        assert_eq!(record.payload, expected);
        let content = record.canonical_payload_json();
        let metadata = serde_json::json!({"sync_outbox":{"payload_hash":record.payload_hash}});
        let verified_hash =
            crate::events::verified_sync_outbox_payload_hash(&content, Some(&metadata))
                .unwrap()
                .unwrap();
        crate::events::verify_sync_outbox_event_identity(
            &content,
            &verified_hash,
            &record.record_id,
            session,
            "turn",
        )
        .unwrap();
        assert!(matches!(
            reopened.enqueue_journal_event(turn.clone()).unwrap(),
            SyncOutboxEnqueueOutcome::Duplicate { .. }
        ));
        let local = crate::session_journal::read_journal(session).unwrap();
        assert_eq!(
            local.last().unwrap().conversation_commit.as_ref(),
            Some(&commit)
        );
        assert_eq!(
            local.last().unwrap().tool_calls.as_ref().unwrap()[0].args_full,
            turn.tool_calls.as_ref().unwrap()[0].args_full
        );
        eprintln!(
            "Existing cloud audit -> compact cloud audit: {previous_cloud_bytes} -> {} bytes",
            content.len()
        );
        assert!(previous_cloud_bytes - content.len() >= 576 * 1024);
        // Reconstruct the old projection for a byte comparison of the same turn.
        expected["conversation_commit"] = serde_json::to_value(&commit).unwrap();
        let before = canonical_json_string(&expected).len();
        let after = content.len();
        eprintln!("Synced turn content: {before} -> {after} bytes");
        assert!(before - after >= 256 * 1024);
    }

    #[test]
    fn transcript_sidecars_advance_the_cursor_without_cloud_rows() {
        let (_temp, _guard, store) = test_store();
        let session = "sess-1";
        let writer = crate::session_journal::JournalWriter::new(session).unwrap();
        writer.append(&event("model")).unwrap();
        let initial =
            crate::session_journal::read_durable_journal_append_delta(session, 0).unwrap();
        store
            .append_journal_delta(session, 0, initial.next_offset, &initial.events)
            .unwrap();
        let transcript = (1..=64)
            .map(|seq| {
                JournalEvent::transcript_item(
                    session,
                    "run",
                    "agent",
                    seq,
                    &serde_json::json!({
                        "role": "tool", "content": "z".repeat(1024),
                    }),
                )
                .unwrap()
            })
            .collect::<Vec<_>>();
        writer.append_bulk(&transcript).unwrap();
        let delta =
            crate::session_journal::read_durable_journal_append_delta(session, initial.next_offset)
                .unwrap();
        assert!(matches!(
            store
                .append_journal_delta(
                    session,
                    initial.next_offset,
                    delta.next_offset,
                    &delta.events
                )
                .unwrap(),
            SyncOutboxJournalDeltaOutcome::Appended {
                end: _,
                scanned_events: 64,
                inserted: 0,
                duplicates: 0,
                poisoned: 0,
                skipped: 0,
            }
        ));
        assert_eq!(
            store.journal_source_offset(session).unwrap(),
            delta.next_offset
        );
        let records = store.ready_records(10).unwrap();
        assert_eq!(records.len(), initial.events.len());
        assert_eq!(records.last().unwrap().sequence as usize, records.len());
        assert_eq!(store.status().unwrap().skipped, 0);
        assert_eq!(
            store.enqueue_journal_event(transcript[0].clone()).unwrap(),
            SyncOutboxEnqueueOutcome::LocalOnly
        );
        let local = crate::session_journal::read_journal(session).unwrap();
        assert_eq!(
            local
                .iter()
                .filter(|event| event.transcript_item.is_some())
                .count(),
            64
        );
    }

    #[test]
    fn escaped_singleton_over_wire_budget_is_not_written_as_pending() {
        let (_temp, _guard, store) = test_store();
        let transcript = JournalEvent::transcript_item(
            "sess-1",
            "run",
            "agent",
            1,
            &serde_json::json!({"role":"tool","content":"local evidence"}),
        )
        .unwrap();
        let escaping = event(&"\"".repeat(1_100_000));
        let plain = event(&"x".repeat(1_100_000));
        assert!(
            canonical_json_string(&serde_json::to_value(&escaping).unwrap()).len()
                < SYNC_OUTBOX_BATCH_BODY_LIMIT_BYTES
        );
        let outcome = store
            .append_journal_delta("sess-1", 0, 128, &[transcript, escaping, plain])
            .unwrap();
        assert!(matches!(
            outcome,
            SyncOutboxJournalDeltaOutcome::Appended {
                inserted: 1,
                skipped: 1,
                ..
            }
        ));
        let records = store.ready_records(10).unwrap();
        assert_eq!(records.len(), 1);
        assert!(
            serde_json::to_vec(&SyncOutboxEventBatch::new(vec![
                records[0].delivery_event()
            ]))
            .unwrap()
            .len()
                < SYNC_OUTBOX_BATCH_BODY_LIMIT_BYTES
        );
        assert_eq!(store.journal_source_offset("sess-1").unwrap(), 128);
        assert_eq!(
            store.status().unwrap().skipped_journal_locations[0].record_number,
            2
        );
    }

    #[test]
    fn streamed_state_keeps_json_bytes_and_propagates_writer_errors() {
        struct TestWriter {
            bytes: Vec<u8>,
            fail_after: Option<usize>,
            fail_flush: bool,
        }
        impl Write for TestWriter {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                if self
                    .fail_after
                    .is_some_and(|limit| self.bytes.len() >= limit)
                {
                    return Err(std::io::Error::from(std::io::ErrorKind::PermissionDenied));
                }
                let remaining = self
                    .fail_after
                    .map_or(bytes.len(), |limit| limit - self.bytes.len());
                let count = bytes.len().min(remaining).min(7);
                self.bytes.extend_from_slice(&bytes[..count]);
                Ok(count)
            }
            fn flush(&mut self) -> std::io::Result<()> {
                if self.fail_flush {
                    Err(std::io::Error::from(std::io::ErrorKind::BrokenPipe))
                } else {
                    Ok(())
                }
            }
        }
        let mut state = SyncOutboxFile::default();
        state
            .records
            .push(build_record(event("模型🙂"), 1, 10).unwrap().unwrap());
        let mut expected = serde_json::to_vec(&state).unwrap();
        expected.push(b'\n');
        let mut writer = TestWriter {
            bytes: Vec::new(),
            fail_after: None,
            fail_flush: false,
        };
        write_state_json(&mut writer, &state).unwrap();
        assert_eq!(writer.bytes, expected);

        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("outbox.json");
        write_state(&path, &state).unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), expected);
        assert_eq!(read_state(&path).unwrap(), state);

        writer.fail_after = Some(writer.bytes.len());
        let error = write_state_json(&mut writer, &state).unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::PermissionDenied);
        writer.fail_after = None;
        writer.fail_flush = true;
        let error = write_state_json(&mut writer, &state).unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::BrokenPipe);
    }

    #[test]
    fn failed_rename_keeps_destination_and_removes_own_temporary_file() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("outbox.json");
        std::fs::create_dir(&path).unwrap();
        assert!(write_state(&path, &SyncOutboxFile::default()).is_err());
        assert!(path.is_dir());
        assert_eq!(std::fs::read_dir(tmp.path()).unwrap().count(), 1);
    }

    #[test]
    fn concurrent_processes_keep_outbox_records_and_claims_distinct() {
        fn wait_for(path: &Path) {
            let deadline = Instant::now() + Duration::from_secs(10);
            while !path.exists() {
                assert!(Instant::now() < deadline, "timed out waiting for {path:?}");
                std::thread::sleep(Duration::from_millis(5));
            }
        }

        const ROOT_ENV: &str = "ASTRA_TEST_OUTBOX_PROCESS_ROOT";
        const WORKER_ENV: &str = "ASTRA_TEST_OUTBOX_PROCESS_WORKER";
        if let (Some(root), Some(worker)) =
            (std::env::var_os(ROOT_ENV), std::env::var_os(WORKER_ENV))
        {
            let root = PathBuf::from(root);
            let worker = worker.to_string_lossy();
            let store = SyncOutboxStore::new(root.join("sync"));
            std::fs::write(root.join(format!("ready-{worker}")), b"").unwrap();
            wait_for(&root.join("enqueue"));
            let events = (0..8)
                .map(|index| event(&format!("worker-{worker}-{index}")))
                .collect::<Vec<_>>();
            let outcomes = store.enqueue_journal_events(events).unwrap();
            assert!(
                outcomes
                    .iter()
                    .all(|outcome| matches!(outcome, SyncOutboxEnqueueOutcome::Inserted { .. }))
            );
            std::fs::write(root.join(format!("enqueued-{worker}")), b"").unwrap();
            wait_for(&root.join("claim"));
            let claimed = store.claim_ready_records(16, usize::MAX).unwrap();
            let ids = claimed
                .into_iter()
                .map(|record| record.record_id)
                .collect::<Vec<_>>();
            std::fs::write(
                root.join(format!("claimed-{worker}")),
                serde_json::to_vec(&ids).unwrap(),
            )
            .unwrap();
            return;
        }

        let root = tempfile::tempdir().unwrap();
        let mut children = (0..2)
            .map(|worker| {
                std::process::Command::new(std::env::current_exe().unwrap())
                    .args(["--exact", "sync_outbox::tests::concurrent_processes_keep_outbox_records_and_claims_distinct"])
                    .env(ROOT_ENV, root.path())
                    .env(WORKER_ENV, worker.to_string())
                    .spawn()
                    .unwrap()
            })
            .collect::<Vec<_>>();
        for worker in 0..2 {
            wait_for(&root.path().join(format!("ready-{worker}")));
        }
        std::fs::write(root.path().join("enqueue"), b"").unwrap();
        for worker in 0..2 {
            wait_for(&root.path().join(format!("enqueued-{worker}")));
        }
        std::fs::write(root.path().join("claim"), b"").unwrap();
        for child in &mut children {
            assert!(child.wait().unwrap().success());
        }
        let ids = (0..2)
            .flat_map(|worker| {
                serde_json::from_slice::<Vec<String>>(
                    &std::fs::read(root.path().join(format!("claimed-{worker}"))).unwrap(),
                )
                .unwrap()
            })
            .collect::<Vec<_>>();
        assert_eq!(ids.len(), 16);
        assert_eq!(ids.iter().collect::<HashSet<_>>().len(), 16);
        let status = SyncOutboxStore::new(root.path().join("sync"))
            .status()
            .unwrap();
        assert_eq!(status.total, 16);
        assert_eq!(status.in_flight, 16);
    }

    #[test]
    fn full_request_payload_is_an_independent_nested_unicode_value() {
        let mut event = JournalEvent::llm_request_full(
            Some("sess-1"),
            3,
            2,
            serde_json::json!({
                "messages": [
                    {"role": "user", "content": "问题🙂"},
                    {
                        "role": "assistant",
                        "tool_calls": [{
                            "function": {
                                "name": "lookup",
                                "arguments": "{\"key\":\"值\"}"
                            }
                        }]
                    }
                ]
            }),
        );
        event.ts = "2026-07-08T00:00:00Z".to_string();
        let record = build_record(event.clone(), 1, 10)
            .expect("full request record")
            .unwrap();

        event.metadata.as_mut().unwrap()["messages"][0]["content"] = serde_json::json!("mutated");
        assert_eq!(
            record.payload["metadata"]["messages"][0]["content"],
            "问题🙂"
        );
        assert_eq!(
            record.payload["metadata"]["messages"][1]["tool_calls"][0]["function"]["name"],
            "lookup"
        );

        let canonical = record.canonical_payload_json();
        assert!(
            canonical.len() > canonical.chars().count(),
            "queue and hash accounting must use the actual UTF-8 payload bytes"
        );
    }

    #[test]
    fn store_lock_contention_times_out_and_recovers_after_release() {
        let (_temp, _guard, store) = test_store();
        std::fs::create_dir_all(&store.root).expect("create outbox root");
        let lock_path = store.root.join("outbox.lock");
        let held_lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&lock_path)
            .expect("open lock handle");
        held_lock.try_lock_exclusive().expect("acquire held lock");

        let error = store
            .status()
            .expect_err("contended store lock must time out");
        assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);

        held_lock.unlock().expect("release held lock");
        let status = store.status().expect("store must recover after release");
        assert_eq!(status.total, 0);
    }

    #[test]
    fn directory_sync_open_failure_is_reported() {
        let temp = tempfile::tempdir().expect("tempdir");
        let missing_path = temp.path().join("missing").join("outbox.json");
        let error = sync_state_dir(&missing_path).expect_err("missing parent must fail");
        assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
    }

    #[test]
    fn enqueue_is_durable_and_idempotent_by_stable_event_id_and_payload_hash() {
        let (_temp, _guard, store) = test_store();
        let first = event("gpt-5");
        let inserted = store.enqueue_journal_event(first.clone()).expect("enqueue");
        let (record_id, sequence) = match inserted {
            SyncOutboxEnqueueOutcome::Inserted {
                record_id,
                sequence,
            } => (record_id, sequence),
            other => panic!("expected insert, got {other:?}"),
        };
        assert_eq!(sequence, 1);

        let duplicate = store.enqueue_journal_event(first.clone()).expect("dedupe");
        assert_eq!(
            duplicate,
            SyncOutboxEnqueueOutcome::Duplicate {
                record_id: record_id.clone(),
                sequence
            }
        );

        let reloaded = SyncOutboxStore::local();
        let status = reloaded.status().expect("status");
        assert_eq!(status.pending, 1);
        assert_eq!(status.ready, 1);
        assert_eq!(status.ack_watermark, 0);
    }

    #[test]
    fn batch_enqueue_preserves_event_order_and_single_event_deduplication() {
        let (_temp, _guard, store) = test_store();
        let first = event("first");
        let mut second = event("second");
        second.ts = "2026-07-08T00:00:01Z".to_string();

        let outcomes = store
            .enqueue_journal_events(vec![first.clone(), second, first])
            .expect("batch enqueue");

        assert!(matches!(
            outcomes.as_slice(),
            [
                SyncOutboxEnqueueOutcome::Inserted { sequence: 1, .. },
                SyncOutboxEnqueueOutcome::Inserted { sequence: 2, .. },
                SyncOutboxEnqueueOutcome::Duplicate { sequence: 1, .. },
            ]
        ));
        let status = store.status().expect("status after batch enqueue");
        assert_eq!(status.total, 2);
        assert_eq!(status.pending, 2);
    }

    #[test]
    fn pending_high_watermark_degrades_health_without_discarding_records() {
        let template = build_record(event("backlog"), 1, 100).unwrap().unwrap();
        let state = SyncOutboxFile {
            records: (0..=SYNC_OUTBOX_PENDING_HIGH_WATERMARK)
                .map(|index| {
                    let mut record = template.clone();
                    record.sequence = index as u64 + 1;
                    record.record_id = format!("record-{index}");
                    record
                })
                .collect(),
            ..Default::default()
        };

        let status = status_from_state(&state, 100);
        assert_eq!(
            status.pending,
            SYNC_OUTBOX_PENDING_HIGH_WATERMARK as u64 + 1
        );
        assert!(status.pending_high_watermark_exceeded);
        assert!(status.degraded);
        assert_eq!(state.records.len(), SYNC_OUTBOX_PENDING_HIGH_WATERMARK + 1);
    }

    #[test]
    fn oversized_delta_advances_cursor_without_copying_payload_to_outbox() {
        let (_temp, _guard, store) = test_store();
        let oversized = event(&"标".repeat(SYNC_OUTBOX_BATCH_BODY_LIMIT_BYTES / 3 + 1));
        let events = [event("before"), oversized, event("after")];
        let outcome = store
            .append_journal_delta("sess-1", 0, 42, &events)
            .unwrap();
        assert!(matches!(
            outcome,
            SyncOutboxJournalDeltaOutcome::Appended {
                inserted: 2,
                skipped: 1,
                ..
            }
        ));

        let reopened = SyncOutboxStore::local();
        assert_eq!(reopened.journal_source_offset("sess-1").unwrap(), 42);
        let status = reopened.status().unwrap();
        assert_eq!(status.ready, 2);
        assert_eq!(status.skipped, 1);
        let file = read_state(&reopened.path()).unwrap();
        assert_eq!(
            file.skipped_records[0].kind,
            SyncOutboxSkipKind::OversizedPayload
        );
        assert_eq!(file.records[0].payload["config_value"], "before");
        assert_eq!(file.records[1].payload["config_value"], "after");
        assert!(std::fs::metadata(reopened.path()).unwrap().len() < 4096);
        assert_eq!(
            reopened
                .append_journal_delta("sess-1", 0, 42, &events)
                .unwrap(),
            SyncOutboxJournalDeltaOutcome::StaleSourceOffset { actual_offset: 42 }
        );
        assert_eq!(reopened.status().unwrap().skipped, 1);
        assert_eq!(
            reopened.enqueue_journal_event(events[1].clone()).unwrap(),
            SyncOutboxEnqueueOutcome::Skipped {
                kind: SyncOutboxSkipKind::OversizedPayload,
            }
        );
        assert_eq!(reopened.status().unwrap().ready, 2);
        assert!(std::fs::metadata(reopened.path()).unwrap().len() < 4096);
    }

    #[test]
    fn startup_timing_stays_local_during_direct_and_cursor_sync() {
        let (_temp, _guard, store) = test_store();
        let startup = JournalEvent::bootstrap(Some("sess-1"), &[("setup", 23)], 23);
        assert_eq!(
            store.enqueue_journal_event(startup.clone()).unwrap(),
            SyncOutboxEnqueueOutcome::LocalOnly
        );
        let outcome = store
            .append_journal_delta("sess-1", 0, 42, &[startup, event("model")])
            .unwrap();
        assert_eq!(
            outcome,
            SyncOutboxJournalDeltaOutcome::Appended {
                end: 42,
                scanned_events: 2,
                inserted: 1,
                duplicates: 0,
                poisoned: 0,
                skipped: 0,
            }
        );
        assert_eq!(store.status().unwrap().pending, 1);
        assert_eq!(store.journal_source_offset("sess-1").unwrap(), 42);
    }

    #[test]
    fn journal_delta_projection_advances_source_cursor_atomically() {
        let (_temp, _guard, store) = test_store();
        let first = event("first");
        let mut second = event("second");
        second.ts = "2026-07-08T00:00:01Z".to_string();

        let outcome = store
            .append_journal_delta("session-a", 0, 256, &[first.clone(), second.clone()])
            .expect("append journal delta");
        assert!(matches!(
            outcome,
            SyncOutboxJournalDeltaOutcome::Appended {
                end: 256,
                scanned_events: 2,
                inserted: 2,
                duplicates: 0,
                poisoned: 0,
                skipped: 0,
            }
        ));
        assert_eq!(
            store
                .journal_source_offset("session-a")
                .expect("source offset"),
            256
        );

        let stale = store
            .append_journal_delta("session-a", 0, 512, &[first, second])
            .expect("stale source offset is a normal outcome");
        assert_eq!(
            stale,
            SyncOutboxJournalDeltaOutcome::StaleSourceOffset { actual_offset: 256 }
        );
        assert_eq!(store.status().expect("status").pending, 2);
    }

    #[test]
    fn journal_delta_batch_isolates_stale_sources_and_commits_fresh_sources() {
        let (_temp, _guard, store) = test_store();
        let stale_event = JournalEvent::config_change(Some("session-stale"), "model", "old");
        store
            .append_journal_delta("session-stale", 0, 10, &[stale_event])
            .expect("seed stale source");

        let fresh_a = JournalEvent::config_change(Some("session-a"), "model", "a");
        let fresh_b = JournalEvent::config_change(Some("session-b"), "model", "b");
        let outcome = store
            .append_journal_deltas(vec![
                delta(
                    "session-stale",
                    0,
                    20,
                    vec![JournalEvent::config_change(
                        Some("session-stale"),
                        "model",
                        "must-not-append",
                    )],
                ),
                delta("session-a", 0, 30, vec![fresh_a]),
                delta("session-b", 0, 40, vec![fresh_b]),
            ])
            .expect("append journal batch");

        assert_eq!(
            outcome.outcomes["session-stale"],
            SyncOutboxJournalDeltaOutcome::StaleSourceOffset { actual_offset: 10 }
        );
        assert!(matches!(
            outcome.outcomes["session-a"],
            SyncOutboxJournalDeltaOutcome::Appended { inserted: 1, .. }
        ));
        assert!(matches!(
            outcome.outcomes["session-b"],
            SyncOutboxJournalDeltaOutcome::Appended { inserted: 1, .. }
        ));
        assert_eq!(
            store
                .journal_source_offsets(&[
                    "session-stale".into(),
                    "session-a".into(),
                    "session-b".into(),
                ])
                .expect("batched source offsets"),
            BTreeMap::from([
                ("session-a".into(), 30),
                ("session-b".into(), 40),
                ("session-stale".into(), 10),
            ])
        );
        assert_eq!(store.status().expect("status").pending, 3);
    }

    #[test]
    fn mixed_session_skips_keep_their_journal_locations_after_replay() {
        use crate::session_journal::{
            JournalWriter, journal_file_path, read_durable_journal_append_delta,
        };

        let (_temp, _guard, store) = test_store();
        let mut deltas = Vec::new();
        for session in ["session-a", "session-b"] {
            let writer = JournalWriter::new(session).unwrap();
            let path = journal_file_path(session);
            writer.append(&event("previous")).unwrap();
            let offset = std::fs::metadata(&path).unwrap().len();
            store.append_journal_delta(session, 0, offset, &[]).unwrap();
            OpenOptions::new()
                .append(true)
                .open(&path)
                .unwrap()
                .write_all(b"\n")
                .unwrap();
            writer.append(&event(session)).unwrap();
            // Both events carry the same embedded session and timestamp.
            let value = session.repeat(SYNC_OUTBOX_BATCH_BODY_LIMIT_BYTES / session.len() + 1);
            writer.append(&event(&value)).unwrap();
            deltas.push(
                prepare_journal_delta_for_owner(&OwnerScope::local_user(), session, offset)
                    .unwrap(),
            );
        }

        store.append_journal_deltas(deltas.clone()).unwrap();
        let reopened = SyncOutboxStore::local();
        let replay = reopened.append_journal_deltas(deltas.clone()).unwrap();
        let status = reopened.status().unwrap();
        assert_eq!(status.ready, 2);
        assert_eq!(status.skipped, 2);
        assert_eq!(status.skipped_journal_locations.len(), 2);
        for (location, delta) in status.skipped_journal_locations.iter().zip(&deltas) {
            assert_eq!(location.session_id, delta.source_session_id);
            assert_eq!(location.start_offset, delta.expected_offset);
            assert_eq!(location.record_number, 2);
            assert_eq!(
                replay.outcomes[&location.session_id],
                SyncOutboxJournalDeltaOutcome::StaleSourceOffset {
                    actual_offset: delta.next_offset,
                }
            );
            let source =
                read_durable_journal_append_delta(&location.session_id, location.start_offset)
                    .unwrap();
            let value = source.events[location.record_number - 1]
                .config_value
                .as_deref()
                .unwrap();
            assert!(value.starts_with(&location.session_id));
            assert!(value.len() > SYNC_OUTBOX_BATCH_BODY_LIMIT_BYTES);
        }
        assert!(std::fs::metadata(reopened.path()).unwrap().len() < 4096);
    }

    #[test]
    fn maintenance_archives_then_expires_a_skipped_events_source() {
        use crate::session_journal::{
            journal_file_path, read_durable_journal_append_delta, run_session_maintenance_for_owner,
        };

        let (_temp, _guard, store) = test_store();
        let session = "sess-1";
        let owner = OwnerScope::local_user();
        let path = journal_file_path(session);
        let mut raw = serde_json::to_vec(&event("before")).unwrap();
        raw.extend_from_slice(b"\r\n");
        let offset = raw.len() as u64;
        serde_json::to_writer(
            &mut raw,
            &event(&"x".repeat(SYNC_OUTBOX_BATCH_BODY_LIMIT_BYTES)),
        )
        .unwrap();
        raw.extend_from_slice(b"\r\n");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, &raw).unwrap();
        store.append_journal_delta(session, 0, offset, &[]).unwrap();
        let delta = read_durable_journal_append_delta(session, offset).unwrap();
        store
            .append_journal_delta(session, offset, delta.next_offset, &delta.events)
            .unwrap();
        let status = store.status().unwrap();
        assert_eq!(status.skipped, 1);
        let location = &status.skipped_journal_locations[0];
        assert_eq!(
            location.retained_source_paths(&owner).unwrap().as_slice(),
            std::slice::from_ref(&path)
        );

        let set_age = |file: &Path, days: u64| {
            let time = std::time::SystemTime::now() - Duration::from_secs(days * 86400);
            filetime::set_file_mtime(file, filetime::FileTime::from_system_time(time)).unwrap();
        };
        set_age(&path, 10);
        let report = run_session_maintenance_for_owner(&owner, None, 30, 7).unwrap();
        assert_eq!(report.journals_compressed, 1, "{:?}", report.errors);
        let archive = path.with_extension("jsonl.gz");
        assert_eq!(
            location.retained_source_paths(&owner).unwrap().as_slice(),
            std::slice::from_ref(&archive)
        );
        let mut restored = Vec::new();
        flate2::read::GzDecoder::new(std::fs::File::open(&archive).unwrap())
            .read_to_end(&mut restored)
            .unwrap();
        assert!(restored == raw, "compression must preserve journal offsets");

        set_age(&archive, 40);
        std::fs::write(&path, b"new journal generation\n").unwrap();
        set_age(&path, 10);
        assert_eq!(
            location.retained_source_paths(&owner).unwrap(),
            [path.clone(), archive.clone()]
        );
        let report = run_session_maintenance_for_owner(&owner, None, 30, 7).unwrap();
        assert_eq!(report.sessions_deleted, 0);
        assert_eq!(report.journals_compressed, 0);
        assert_eq!(std::fs::read(&path).unwrap(), b"new journal generation\n");
        std::fs::remove_file(&path).unwrap();

        let report = run_session_maintenance_for_owner(&owner, None, 30, 7).unwrap();
        assert_eq!(report.sessions_deleted, 1, "{:?}", report.errors);
        assert!(location.retained_source_paths(&owner).unwrap().is_empty());
        assert_eq!(store.status().unwrap(), status);
        assert_eq!(
            store.journal_source_offset(session).unwrap(),
            delta.next_offset
        );
        assert!(std::fs::metadata(store.path()).unwrap().len() < 4096);
    }

    #[test]
    fn journal_delta_batch_rejects_duplicate_sources_before_mutation() {
        let (_temp, _guard, store) = test_store();
        let duplicate = delta("session-a", 0, 1, Vec::new());
        let error = store
            .append_journal_deltas(vec![duplicate.clone(), duplicate])
            .expect_err("duplicate source must be rejected");
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
        assert!(
            !store.path().exists(),
            "validation must happen before mutation"
        );
    }

    #[test]
    fn enqueue_write_failure_does_not_commit_or_report_success() {
        let (_temp, _guard, store) = test_store();
        std::fs::create_dir_all(store.path()).expect("block outbox file path");

        let error = store
            .enqueue_journal_event(event("write-fails"))
            .expect_err("durable write failure must be reported");
        assert!(
            matches!(
                error.kind(),
                std::io::ErrorKind::AlreadyExists
                    | std::io::ErrorKind::IsADirectory
                    | std::io::ErrorKind::PermissionDenied
                    | std::io::ErrorKind::Other
            ),
            "unexpected write failure kind: {error:?}"
        );

        std::fs::remove_dir_all(store.path()).expect("remove blocked outbox path");
        let status = store.status().expect("status after failed write");
        assert_eq!(status.total, 0);
        assert_eq!(status.pending, 0);
    }

    #[test]
    fn ack_watermark_advances_only_contiguously() {
        let (_temp, _guard, store) = test_store();
        let mut first = event("one");
        let mut second = event("two");
        second.ts = "2026-07-08T00:00:01Z".to_string();
        let SyncOutboxEnqueueOutcome::Inserted {
            record_id: first_id,
            ..
        } = store.enqueue_journal_event(first.clone()).expect("first")
        else {
            panic!("first insert");
        };
        first.ts = "2026-07-08T00:00:02Z".to_string();
        let SyncOutboxEnqueueOutcome::Inserted {
            record_id: second_id,
            ..
        } = store.enqueue_journal_event(second.clone()).expect("second")
        else {
            panic!("second insert");
        };

        store
            .acknowledge(&second_id, None)
            .expect("ack second first");
        assert_eq!(store.status().expect("status").ack_watermark, 0);
        store.acknowledge(&first_id, None).expect("ack first");
        assert_eq!(store.status().expect("status").ack_watermark, 2);
    }

    #[test]
    fn same_weak_identity_with_different_payload_gets_distinct_record_id() {
        let (_temp, _guard, store) = test_store();
        let first = event("gpt-5");
        let mut changed = event("gpt-5-mini");
        changed.ts = first.ts.clone();

        let first_outcome = store
            .enqueue_journal_event(first.clone())
            .expect("enqueue first");
        let outcome = store
            .enqueue_journal_event(changed.clone())
            .expect("enqueue changed");
        let SyncOutboxEnqueueOutcome::Inserted {
            record_id: first_id,
            ..
        } = first_outcome
        else {
            panic!("first insert");
        };
        let SyncOutboxEnqueueOutcome::Inserted {
            record_id: changed_id,
            ..
        } = outcome
        else {
            panic!("changed insert");
        };
        assert_ne!(
            first_id, changed_id,
            "local journal entries do not have a durable offset/id, so payload hash must disambiguate otherwise identical event identities"
        );

        let status = store.status().expect("status");
        assert_eq!(status.total, 2);
        assert_eq!(status.pending, 2);
        assert_eq!(status.poisoned, 0);
        assert!(!status.degraded);
    }

    #[test]
    fn ready_records_excludes_deferred_and_in_flight_records() {
        let (_temp, _guard, store) = test_store();
        let first = event("ready");
        let mut second = event("deferred");
        second.ts = "2026-07-08T00:00:01Z".to_string();
        let mut third = event("in-flight");
        third.ts = "2026-07-08T00:00:02Z".to_string();
        third.session_id = Some("independent-session".to_string());

        let SyncOutboxEnqueueOutcome::Inserted {
            record_id: in_flight_id,
            ..
        } = store
            .enqueue_journal_event(third.clone())
            .expect("in-flight")
        else {
            panic!("in-flight insert");
        };
        assert_eq!(
            store.claim_ready_records(1, usize::MAX).unwrap()[0].record_id,
            in_flight_id
        );
        let SyncOutboxEnqueueOutcome::Inserted {
            record_id: ready_id,
            ..
        } = store.enqueue_journal_event(first.clone()).expect("ready")
        else {
            panic!("ready insert");
        };
        let SyncOutboxEnqueueOutcome::Inserted {
            record_id: deferred_id,
            ..
        } = store
            .enqueue_journal_event(second.clone())
            .expect("deferred")
        else {
            panic!("deferred insert");
        };

        let before_deferral = unix_ms().expect("time");
        store
            .settle_delivery_batch(
                &[SyncOutboxDeliverySettlement::Deferred {
                    record_id: deferred_id,
                    error: "offline".into(),
                    retry_after: Some(std::time::Duration::from_secs(120)),
                }],
                None,
            )
            .expect("defer");
        let ready = store.ready_records(10).expect("ready records");
        assert_eq!(ready.len(), 1);
        assert_eq!(ready[0].record_id, ready_id);
        let retry_at = store
            .status()
            .expect("status")
            .next_retry_after_unix_ms
            .expect("server-directed retry deadline");
        assert!(retry_at >= before_deferral.saturating_add(120_000));
        assert!(retry_at <= unix_ms().expect("time").saturating_add(120_000));
    }

    #[test]
    fn huge_retry_delay_saturates_instead_of_wrapping() {
        let mut record = build_record(event("retry-overflow"), 1, 100)
            .unwrap()
            .unwrap();
        assert!(apply_delivery_deferral(
            &mut record,
            "rate limited",
            100,
            Some(Duration::from_secs(u64::MAX)),
        ));
        assert_eq!(record.next_retry_after_unix_ms, Some(u64::MAX));
        assert_eq!(record.state, SyncOutboxRecordState::Pending);
    }

    #[test]
    fn stale_in_flight_records_are_reclaimed_by_ready_scan() {
        let (_temp, _guard, store) = test_store();
        let SyncOutboxEnqueueOutcome::Inserted { record_id, .. } = store
            .enqueue_journal_event(event("stale"))
            .expect("enqueue")
        else {
            panic!("insert");
        };
        assert_eq!(
            store.claim_ready_records(1, usize::MAX).unwrap()[0].record_id,
            record_id
        );

        store
            .with_state(|state| {
                let record = state
                    .records
                    .iter_mut()
                    .find(|record| record.record_id == record_id)
                    .expect("record");
                record.updated_at_unix_ms = unix_ms()
                    .expect("time")
                    .saturating_sub(SYNC_OUTBOX_IN_FLIGHT_LEASE_MS)
                    .saturating_sub(1);
                Ok(())
            })
            .expect("stale record");

        let status = store.status().expect("status");
        assert_eq!(status.in_flight, 1);
        assert_eq!(status.stale_in_flight, 1);
        assert_eq!(status.claimable, 1);
        assert!(status.degraded);

        let ready = store.ready_records(10).expect("ready");
        assert_eq!(ready.len(), 1);
        assert_eq!(ready[0].record_id, record_id);
        assert_eq!(
            store.claim_ready_records(1, usize::MAX).unwrap()[0].record_id,
            record_id
        );
    }

    #[test]
    fn wall_clock_rollback_reclaims_in_flight_record_for_idempotent_redelivery() {
        let (_temp, _guard, store) = test_store();
        let SyncOutboxEnqueueOutcome::Inserted { record_id, .. } = store
            .enqueue_journal_event(event("clock-rollback"))
            .expect("enqueue")
        else {
            panic!("insert");
        };
        assert_eq!(
            store.claim_ready_records(1, usize::MAX).unwrap()[0].record_id,
            record_id
        );

        let observed_now = unix_ms().expect("time");
        store
            .with_state(|state| {
                let record = state
                    .records
                    .iter_mut()
                    .find(|record| record.record_id == record_id)
                    .expect("record");
                record.updated_at_unix_ms = observed_now.saturating_add(60_000);
                Ok(())
            })
            .expect("future-dated claim");

        let status = store.status().expect("status");
        assert_eq!(status.stale_in_flight, 1);
        let ready = store.ready_records(10).expect("ready");
        assert_eq!(ready.len(), 1);
        assert_eq!(ready[0].record_id, record_id);
    }

    #[test]
    fn claim_ready_records_marks_batch_in_flight() {
        let (_temp, _guard, store) = test_store();
        for value in ["one", "two"] {
            store.enqueue_journal_event(event(value)).expect("enqueue");
        }

        let claimed = store.claim_ready_records(10, usize::MAX).expect("claim");
        assert_eq!(claimed.len(), 2);
        let status = store.status().expect("status");
        assert_eq!(status.in_flight, 2);
        assert_eq!(status.ready, 0);
        assert!(
            store
                .claim_ready_records(10, usize::MAX)
                .expect("claim again")
                .is_empty()
        );
    }

    #[test]
    fn service_retry_deadline_blocks_new_records_and_other_store_handles() {
        let (_temp, _guard, store) = test_store();
        store.enqueue_journal_event(event("first")).unwrap();
        let claimed = store.claim_ready_records(1, usize::MAX).unwrap();
        store
            .settle_delivery_batch(
                &[SyncOutboxDeliverySettlement::Deferred {
                    record_id: claimed[0].record_id.clone(),
                    error: "service unavailable".into(),
                    retry_after: Some(Duration::from_secs(32)),
                }],
                Some(Duration::from_secs(60)),
            )
            .unwrap();
        let mut later = event("later");
        later.session_id = Some("another-session".into());
        store.enqueue_journal_event(later.clone()).unwrap();

        let other = SyncOutboxStore::local();
        let status = other.status().unwrap();
        assert_eq!(status.pending, 2);
        assert_eq!(status.claimable, 0);
        assert!(status.next_retry_after_unix_ms.unwrap() > unix_ms().unwrap());
        assert!(other.claim_ready_records(2, usize::MAX).unwrap().is_empty());

        // Once the service pause expires, new sessions can advance while the
        // individual failed session still waits for its own retry deadline.
        store
            .with_state(|state| {
                state.delivery_retry_after_unix_ms = Some(0);
                Ok(())
            })
            .unwrap();
        let first = other.claim_ready_records(2, usize::MAX).unwrap();
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].session_id, "another-session");
        store
            .with_state(|state| {
                state
                    .records
                    .iter_mut()
                    .find(|record| record.record_id == claimed[0].record_id)
                    .unwrap()
                    .next_retry_after_unix_ms = Some(0);
                Ok(())
            })
            .unwrap();
        let second = other.claim_ready_records(2, usize::MAX).unwrap();
        assert_eq!(second.len(), 1);
        assert_eq!(second[0].session_id, "sess-1");
    }

    #[test]
    fn unresolved_session_prefix_blocks_later_records_but_not_other_sessions() {
        let (_temp, _guard, store) = test_store();
        let mut events = (0..65)
            .map(|index| event(&format!("ordered-{index}")))
            .collect::<Vec<_>>();
        let mut independent = event("independent");
        independent.session_id = Some("independent-session".to_string());
        events.push(independent);
        store.enqueue_journal_events(events).expect("enqueue");

        let first = store
            .claim_ready_records(64, usize::MAX)
            .expect("first claim");
        assert_eq!(first.len(), 64);
        let other = store
            .claim_ready_records(64, usize::MAX)
            .expect("second claim");
        assert_eq!(other.len(), 1);
        assert_eq!(other[0].session_id, "independent-session");

        let deferred = first
            .iter()
            .map(|record| SyncOutboxDeliverySettlement::Deferred {
                record_id: record.record_id.clone(),
                error: "unknown delivery outcome".into(),
                retry_after: None,
            })
            .collect::<Vec<_>>();
        store
            .settle_delivery_batch(&deferred, None)
            .expect("defer prefix");
        let status = store.status().expect("status");
        assert_eq!(status.claimable, 0);
        assert!(status.next_retry_after_unix_ms.is_some());
        assert!(
            store
                .claim_ready_records(64, usize::MAX)
                .unwrap()
                .is_empty()
        );

        store
            .with_state(|state| {
                for record in &mut state.records {
                    if record.next_retry_after_unix_ms.is_some() {
                        record.next_retry_after_unix_ms = Some(0);
                    }
                }
                Ok(())
            })
            .expect("expire retry deadlines");
        let recovered = store.claim_ready_records(64, usize::MAX).unwrap();
        assert_eq!(recovered.len(), 64);
        assert!(
            recovered
                .windows(2)
                .all(|pair| pair[0].sequence < pair[1].sequence)
        );
        let terminal = recovered
            .iter()
            .enumerate()
            .map(|(index, record)| {
                if index == 0 {
                    SyncOutboxDeliverySettlement::Rejected {
                        record_id: record.record_id.clone(),
                        error: "invalid record".into(),
                    }
                } else {
                    SyncOutboxDeliverySettlement::Ack {
                        record_id: record.record_id.clone(),
                        payload_hash: record.payload_hash.clone(),
                    }
                }
            })
            .collect::<Vec<_>>();
        store.settle_delivery_batch(&terminal, None).unwrap();
        let last = store.claim_ready_records(64, usize::MAX).unwrap();
        assert_eq!(last.len(), 1);
        assert_eq!(last[0].sequence, 65);
    }

    #[test]
    fn large_session_backlog_does_not_exclude_independent_sessions() {
        let (_temp, _guard, store) = test_store();
        let mut events = (0..=astra_sync_protocol::MAX_SYNC_OUTBOX_BATCH_EVENTS)
            .map(|index| event(&format!("large-session-{index}")))
            .collect::<Vec<_>>();
        let mut independent = event("independent");
        independent.session_id = Some("independent-session".into());
        events.push(independent);
        store.enqueue_journal_events(events).unwrap();

        let claimed = store.claim_ready_records(800, usize::MAX).unwrap();
        assert_eq!(
            claimed.len(),
            astra_sync_protocol::MAX_SYNC_OUTBOX_BATCH_EVENTS + 1
        );
        assert!(
            claimed
                .iter()
                .any(|record| record.session_id == "independent-session")
        );
        let settlements = claimed
            .into_iter()
            .map(|record| SyncOutboxDeliverySettlement::Ack {
                record_id: record.record_id,
                payload_hash: record.payload_hash,
            })
            .collect::<Vec<_>>();
        store.settle_delivery_batch(&settlements, None).unwrap();
        let remaining = store.claim_ready_records(800, usize::MAX).unwrap();
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].session_id, "sess-1");
    }

    #[test]
    fn claim_ready_records_bounds_bytes_and_admits_one_oversized_record() {
        let (_temp, _guard, store) = test_store();
        for value in ["one", "two"] {
            store.enqueue_journal_event(event(value)).expect("enqueue");
        }
        let first = store.ready_records(1).expect("ready records");
        let first_bytes = serde_json::to_vec(&first[0]).expect("record JSON").len();
        let claimed = store
            .claim_ready_records(10, first_bytes)
            .expect("byte-bounded claim");
        assert_eq!(claimed.len(), 1);
        assert_eq!(store.status().expect("status").ready, 1);

        let (_oversized_temp, _oversized_guard, oversized_store) = test_store();
        oversized_store
            .enqueue_journal_event(event("oversized"))
            .expect("enqueue oversized");
        let claimed = oversized_store
            .claim_ready_records(10, 1)
            .expect("oversized record must still be claimed");
        assert_eq!(claimed.len(), 1);
    }

    #[test]
    fn repeated_delivery_deferral_stays_retryable() {
        let (_temp, _guard, store) = test_store();
        let SyncOutboxEnqueueOutcome::Inserted { record_id, .. } = store
            .enqueue_journal_event(event("systemic-outage"))
            .expect("enqueue")
        else {
            panic!("enqueue record");
        };
        for attempt in 0..10 {
            if attempt > 0 {
                store
                    .with_state(|state| {
                        state.records[0].next_retry_after_unix_ms = Some(0);
                        Ok(())
                    })
                    .expect("expire retry deadline");
            }
            let claimed = store.claim_ready_records(1, usize::MAX).expect("claim");
            assert_eq!(claimed.len(), 1);
            assert_eq!(claimed[0].record_id, record_id);
            let report = store
                .settle_delivery_batch(
                    &[SyncOutboxDeliverySettlement::Deferred {
                        record_id: record_id.clone(),
                        error: "temporary cloud outage".to_string(),
                        retry_after: None,
                    }],
                    None,
                )
                .expect("defer delivery");
            assert_eq!(report.failed, 1);
            assert_eq!(report.poisoned, 0);
        }
        store
            .with_state_readonly(|state| {
                let record = state
                    .records
                    .iter()
                    .find(|record| record.record_id == record_id)
                    .expect("one record");
                assert_eq!(record.state, SyncOutboxRecordState::Pending);
                assert!(record.next_retry_after_unix_ms.is_some());
                Ok(())
            })
            .expect("deferred record state");
        assert_eq!(store.status().expect("status").poisoned, 0);
    }

    #[test]
    fn unrecognized_record_fields_do_not_hide_durable_sync_facts() {
        let (_temp, _guard, store) = test_store();
        store.enqueue_journal_event(event("pending")).unwrap();
        store.enqueue_journal_event(event("rejected")).unwrap();
        let records = store.ready_records(10).unwrap();
        store
            .settle_delivery_batch(
                &[SyncOutboxDeliverySettlement::Rejected {
                    record_id: records[1].record_id.clone(),
                    error: "delivery failed".into(),
                }],
                None,
            )
            .unwrap();

        let path = store.path();
        let mut serialized: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        let values = serialized["records"].as_array_mut().unwrap();
        for value in values {
            value["attempts"] = 5.into();
            value["poison_kind"] = "retry_exhausted".into();
            value["poison_reason"] = "delivery failed".into();
        }
        std::fs::write(&path, serde_json::to_vec(&serialized).unwrap()).unwrap();

        let before = store
            .with_state_readonly(|state| Ok(state.records.clone()))
            .unwrap();
        store.enqueue_journal_event(event("later")).unwrap();
        let after = store
            .with_state_readonly(|state| Ok(state.records.clone()))
            .unwrap();
        assert_eq!(&after[..before.len()], &before);
        assert_eq!(after[0].state, SyncOutboxRecordState::Pending);
        assert_eq!(after[1].state, SyncOutboxRecordState::Poisoned);
        assert_eq!(after[1].last_error.as_deref(), Some("delivery failed"));
    }

    #[test]
    fn settle_delivery_batch_applies_ack_and_retry_in_one_transition() {
        let (_temp, _guard, store) = test_store();
        let SyncOutboxEnqueueOutcome::Inserted {
            record_id: ack_id, ..
        } = store
            .enqueue_journal_event(event(&"x".repeat(256 * 1024)))
            .expect("ack enqueue")
        else {
            panic!("ack insert");
        };
        let SyncOutboxEnqueueOutcome::Inserted {
            record_id: fail_id, ..
        } = store
            .enqueue_journal_event(event("fail"))
            .expect("fail enqueue")
        else {
            panic!("fail insert");
        };
        let claimed = store.claim_ready_records(10, usize::MAX).expect("claim");
        assert_eq!(claimed.len(), 2);
        let ack_hash = claimed
            .iter()
            .find(|record| record.record_id == ack_id)
            .expect("claimed ack")
            .payload_hash
            .clone();
        let bytes_before_ack = std::fs::metadata(store.path())
            .expect("outbox metadata")
            .len();

        let report = store
            .settle_delivery_batch(
                &[
                    SyncOutboxDeliverySettlement::Ack {
                        record_id: ack_id,
                        payload_hash: ack_hash.clone(),
                    },
                    SyncOutboxDeliverySettlement::Deferred {
                        record_id: fail_id,
                        error: "temporary outage".to_string(),
                        retry_after: None,
                    },
                ],
                None,
            )
            .expect("settle");

        let bytes_after_ack = std::fs::metadata(store.path())
            .expect("outbox metadata")
            .len();
        assert!(
            bytes_before_ack - bytes_after_ack > 250_000,
            "ACK must release the retained payload from the durable outbox"
        );
        assert_eq!(report.acked, 1);
        assert_eq!(report.failed, 1);
        let status = store.status().expect("status");
        assert_eq!(status.acked, 1);
        assert_eq!(status.pending, 1);
        assert_eq!(status.retry_deferred, 1);
        store
            .with_state_readonly(|state| {
                let acked = state
                    .records
                    .iter()
                    .find(|record| record.state == SyncOutboxRecordState::Acked)
                    .expect("acked record");
                assert_eq!(acked.payload, Value::Null);
                assert_eq!(acked.payload_hash, ack_hash);
                let deferred = state
                    .records
                    .iter()
                    .find(|record| record.state == SyncOutboxRecordState::Pending)
                    .expect("deferred record");
                assert!(deferred.payload.is_object());
                Ok(())
            })
            .expect("persisted outbox");
    }

    #[test]
    fn settlement_keeps_ack_when_the_same_record_is_later_deferred() {
        let (_temp, _guard, store) = test_store();
        store.enqueue_journal_event(event("ack")).unwrap();
        let record = store.claim_ready_records(1, usize::MAX).unwrap().remove(0);
        let report = store
            .settle_delivery_batch(
                &[
                    SyncOutboxDeliverySettlement::Ack {
                        record_id: record.record_id.clone(),
                        payload_hash: record.payload_hash,
                    },
                    SyncOutboxDeliverySettlement::Deferred {
                        record_id: record.record_id,
                        error: "old request stopped".into(),
                        retry_after: None,
                    },
                    SyncOutboxDeliverySettlement::Rejected {
                        record_id: "missing".into(),
                        error: "missing".into(),
                    },
                ],
                None,
            )
            .unwrap();
        assert_eq!((report.acked, report.failed, report.missing), (1, 0, 1));
        assert_eq!(store.status().unwrap().acked, 1);
    }

    #[test]
    fn settle_delivery_batch_isolates_record_failure_without_replaying_sibling_ack() {
        let (_temp, _guard, store) = test_store();
        let SyncOutboxEnqueueOutcome::Inserted {
            record_id: ack_id, ..
        } = store
            .enqueue_journal_event(event("ack-stays-acked"))
            .expect("ack enqueue")
        else {
            panic!("ack insert");
        };
        let SyncOutboxEnqueueOutcome::Inserted {
            record_id: fail_id, ..
        } = store
            .enqueue_journal_event(event("failure-isolated"))
            .expect("fail enqueue")
        else {
            panic!("fail insert");
        };
        let claimed = store.claim_ready_records(10, usize::MAX).expect("claim");
        assert_eq!(claimed.len(), 2);
        let ack_hash = claimed
            .iter()
            .find(|record| record.record_id == ack_id)
            .expect("claimed ack")
            .payload_hash
            .clone();

        let report = store
            .settle_delivery_batch(
                &[
                    SyncOutboxDeliverySettlement::Ack {
                        record_id: ack_id,
                        payload_hash: ack_hash,
                    },
                    SyncOutboxDeliverySettlement::Rejected {
                        record_id: fail_id.clone(),
                        error: "invalid record".to_string(),
                    },
                ],
                None,
            )
            .expect("settle");

        assert_eq!(report.acked, 1);
        assert_eq!(report.failed, 0);
        assert_eq!(report.poisoned, 1);
        let status = store.status().expect("status");
        assert_eq!(status.acked, 1);
        assert_eq!(status.poisoned, 1);
        store
            .with_state_readonly(|state| {
                let rejected = state
                    .records
                    .iter()
                    .find(|record| record.record_id == fail_id)
                    .expect("rejected record");
                assert_eq!(rejected.last_error.as_deref(), Some("invalid record"));
                Ok(())
            })
            .expect("inspect rejection");
        assert_eq!(
            status.ack_watermark, 2,
            "a sibling failure must not cause the already-settled ack to replay"
        );
    }

    #[test]
    fn poisoned_gap_does_not_block_terminal_watermark() {
        let (_temp, _guard, store) = test_store();
        let SyncOutboxEnqueueOutcome::Inserted {
            record_id: poisoned_id,
            ..
        } = store
            .enqueue_journal_event(event("poisoned"))
            .expect("poison enqueue")
        else {
            panic!("poison insert");
        };
        let SyncOutboxEnqueueOutcome::Inserted {
            record_id: acked_id,
            ..
        } = store
            .enqueue_journal_event(event("acked-after-poison"))
            .expect("ack enqueue")
        else {
            panic!("ack insert");
        };

        store
            .settle_delivery_batch(
                &[SyncOutboxDeliverySettlement::Rejected {
                    record_id: poisoned_id,
                    error: "permanent failure".into(),
                }],
                None,
            )
            .expect("reject record");
        store.acknowledge(&acked_id, None).expect("ack second");

        let status = store.status().expect("status");
        assert_eq!(status.poisoned, 1);
        assert_eq!(
            status.ack_watermark, 2,
            "terminal poison isolation must not block later acked records"
        );
    }

    #[test]
    fn delivery_diagnostics_order_by_failure_and_confirmation_time() {
        let (_temp, _guard, store) = test_store();
        let mut old = build_record(event("older"), 1, 1).unwrap().unwrap();
        let mut recent = build_record(event("newer"), 2, 1).unwrap().unwrap();
        apply_delivery_deferral(&mut old, "older", 10, Some(std::time::Duration::ZERO));
        apply_delivery_deferral(&mut recent, "newer", 20, Some(std::time::Duration::ZERO));
        old.last_error_at_unix_ms = None; // Existing record written before failure timestamps.
        store
            .with_state(|s| {
                s.records = vec![old, recent];
                Ok(())
            })
            .unwrap();
        assert_eq!(store.claim_ready_records(1, usize::MAX).unwrap().len(), 1);
        let failure = store.status().unwrap().last_pending_failure.unwrap();
        assert_eq!((failure.reason.as_str(), failure.at_unix_ms), ("newer", 20));

        let mut state = SyncOutboxFile::default();
        for i in 0..=SYNC_OUTBOX_ACKED_RETAINED_RECORDS {
            let mut record = build_record(event(&i.to_string()), i as u64 + 1, 1)
                .unwrap()
                .unwrap();
            acknowledge_record(&mut record, None, if i == 0 { 100 } else { 20 });
            state.records.push(record);
        }
        state.compact_acked_tail();
        assert_eq!(state.acked_tombstones.len(), 1);
        let reopened = serde_json::from_slice(&serde_json::to_vec(&state).unwrap()).unwrap();
        assert_eq!(
            status_from_state(&reopened, 101).last_ack_at_unix_ms,
            Some(100)
        );
    }

    #[test]
    fn acked_compaction_preserves_watermark_and_bounds_tail() {
        let (_temp, _guard, store) = test_store();
        let total = SYNC_OUTBOX_ACKED_RETAINED_RECORDS + 3;
        let mut ids = Vec::new();
        let mut first_event = None;
        for index in 0..total {
            let mut item = event(&format!("value-{index}"));
            item.ts = format!("2026-07-08T00:{:02}:{:02}Z", index / 60, index % 60);
            if index == 0 {
                first_event = Some(item.clone());
            }
            let SyncOutboxEnqueueOutcome::Inserted { record_id, .. } =
                store.enqueue_journal_event(item.clone()).expect("enqueue")
            else {
                panic!("insert");
            };
            ids.push(record_id);
        }

        for record_id in &ids {
            store.acknowledge(record_id, None).expect("acknowledge");
        }

        let status = store.status().expect("status");
        assert_eq!(status.ack_watermark, total as u64);
        assert_eq!(status.acked, SYNC_OUTBOX_ACKED_RETAINED_RECORDS as u64);
        assert_eq!(status.total, SYNC_OUTBOX_ACKED_RETAINED_RECORDS as u64);
        assert_eq!(
            status.ack_tombstones,
            (total - SYNC_OUTBOX_ACKED_RETAINED_RECORDS) as u64
        );
        let tombstones = store
            .with_state_readonly(|state| Ok(state.acked_tombstones.clone()))
            .expect("tombstones");
        assert_eq!(tombstones.len(), total - SYNC_OUTBOX_ACKED_RETAINED_RECORDS);
        assert!(
            tombstones
                .iter()
                .all(|tombstone| !tombstone.payload_hash.is_empty())
        );

        let replay = store
            .enqueue_journal_event(first_event.expect("first event"))
            .expect("replay compacted ack");
        assert_eq!(
            replay,
            SyncOutboxEnqueueOutcome::Duplicate {
                record_id: ids[0].clone(),
                sequence: 1,
            }
        );
        let replay_status = store.status().expect("replay status");
        assert_eq!(
            replay_status.total,
            SYNC_OUTBOX_ACKED_RETAINED_RECORDS as u64
        );
        assert_eq!(replay_status.pending, 0);
    }

    #[test]
    fn skipped_local_only_event_is_durable_diagnostic_not_cloud_record() {
        let (_temp, _guard, store) = test_store();
        let mut missing_session = event("local-only");
        missing_session.session_id = None;

        store
            .record_skipped_journal_event(
                &missing_session,
                SyncOutboxSkipKind::MissingSessionId,
                "journal event has no session_id and cannot be delivered to /events",
            )
            .expect("record skipped");

        let status = store.status().expect("status");
        assert_eq!(status.total, 0);
        assert_eq!(status.pending, 0);
        assert_eq!(status.skipped, 1);
        assert_eq!(
            status.last_skipped_event_type.as_deref(),
            Some("config_change")
        );
        assert!(status.degraded);
    }

    #[test]
    fn compacted_tombstone_payload_hash_mismatch_is_poisoned() {
        let (_temp, _guard, store) = test_store();
        let item = event("future-migration-collision");
        let candidate = build_record(item.clone(), 0, unix_ms().expect("time"))
            .expect("candidate")
            .unwrap();
        store
            .with_state(|state| {
                state.acked_tombstones.push(SyncOutboxAckTombstone {
                    record_id: candidate.record_id.clone(),
                    sequence: 1,
                    payload_hash: "sha256:different".to_string(),
                });
                Ok(())
            })
            .expect("seed tombstone");

        let outcome = store.enqueue_journal_event(item.clone()).expect("enqueue");
        assert!(matches!(outcome, SyncOutboxEnqueueOutcome::Poisoned { .. }));
        let status = store.status().expect("status");
        assert_eq!(status.poisoned, 1);
        assert!(status.degraded);
        assert!(
            status
                .last_historical_failure
                .as_ref()
                .map(|failure| failure.reason.as_str())
                .is_some_and(|error| error.contains("tombstone payload hash mismatch"))
        );
    }

    #[test]
    fn compacted_tombstone_missing_payload_hash_is_poisoned() {
        let (_temp, _guard, store) = test_store();
        let item = event("legacy-tombstone-collision");
        let candidate = build_record(item.clone(), 0, unix_ms().expect("time"))
            .expect("candidate")
            .unwrap();
        store
            .with_state(|state| {
                state.acked_tombstones.push(SyncOutboxAckTombstone {
                    record_id: candidate.record_id.clone(),
                    sequence: 1,
                    payload_hash: String::new(),
                });
                Ok(())
            })
            .expect("seed tombstone");

        let outcome = store.enqueue_journal_event(item.clone()).expect("enqueue");
        assert!(matches!(outcome, SyncOutboxEnqueueOutcome::Poisoned { .. }));
        let status = store.status().expect("status");
        assert_eq!(status.poisoned, 1);
        assert!(status.degraded);
        assert!(
            status
                .last_historical_failure
                .as_ref()
                .map(|failure| failure.reason.as_str())
                .is_some_and(|error| error.contains("tombstone payload hash missing"))
        );
    }
}
