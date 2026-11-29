use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use astra_server_types::edge_ws_protocol::{
    EdgeClientMessage, MAX_EDGE_MESSAGE_BYTES, ToolInvocationIdentity,
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use thiserror::Error;
use tokio::io::AsyncWriteExt;

const JOURNAL_VERSION: &str = "edge-invocation-journal-v3";
const MAX_RECORDS: usize = 1_024;
const MAX_JOURNAL_STATE_BYTES: usize = 192 * 1024 * 1024;
// A wire-sized result plus the journal wrapper and terminal state tag.
const COMPLETION_RESERVE_BYTES: usize = MAX_EDGE_MESSAGE_BYTES + 64;
// Delivery generations and the snapshot's sequence can widen to 20 digits.
const JOURNAL_NUMBER_GROWTH_BYTES: usize = 20 * (MAX_RECORDS + 1);
const MAX_WAL_BYTES: usize = 256 * 1024 * 1024;
const WAL_COMPACTION_ENTRY_THRESHOLD: usize = 4_096;
const WAL_COMPACTION_BYTE_THRESHOLD: usize = 8 * 1024 * 1024;
const _: () = {
    assert!(MAX_RECORDS >= 512);
    assert!(MAX_JOURNAL_STATE_BYTES <= 256 * 1024 * 1024);
    assert!(MAX_WAL_BYTES <= 256 * 1024 * 1024);
    assert!(WAL_COMPACTION_BYTE_THRESHOLD < MAX_WAL_BYTES);
    assert!(WAL_COMPACTION_ENTRY_THRESHOLD > MAX_RECORDS);
};

#[derive(Debug, Error)]
pub(crate) enum JournalError {
    #[error("edge invocation journal I/O at {path}: {source}")]
    Io {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("edge invocation journal is corrupt at {path}: {detail}")]
    Corrupt { path: PathBuf, detail: String },
    #[error("edge invocation journal is full ({MAX_RECORDS} unacknowledged invocations)")]
    Full,
    #[error("edge invocation request conflicts with durable identity {request_id}")]
    IdentityConflict { request_id: String },
    #[error("edge invocation journal state would exceed {MAX_JOURNAL_STATE_BYTES} bytes")]
    TooLarge,
    #[error("edge invocation journal cannot reserve bytes for another tool result")]
    ByteCapacity,
    #[error("edge invocation journal WAL would exceed {MAX_WAL_BYTES} bytes")]
    WalFull,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum DurableState {
    Running,
    CompletedAwaitingAck,
    OutcomeUnknownAwaitingAck,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub(crate) struct DurableEdgeResult {
    pub(crate) output: String,
    pub(crate) is_error: bool,
    pub(crate) duration_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) tool_result_fields: Option<Map<String, Value>>,
}

impl DurableEdgeResult {
    pub(crate) fn from_tool_result(result: astra_tools::ToolResult, duration_ms: u64) -> Self {
        Self {
            output: result.output,
            is_error: result.is_error,
            duration_ms,
            tool_result_fields: result.metadata,
        }
    }

    fn outcome_unknown(reason: impl Into<String>) -> Self {
        Self {
            output: reason.into(),
            is_error: true,
            duration_ms: 0,
            tool_result_fields: Some(Map::from_iter([(
                "outcome_certainty".to_string(),
                Value::String("unknown".to_string()),
            )])),
        }
    }

    pub(crate) fn not_dispatched_rejection(reason: impl Into<String>) -> Self {
        Self {
            output: reason.into(),
            is_error: true,
            duration_ms: 0,
            tool_result_fields: Some(Map::from_iter([
                (
                    "outcome_certainty".to_string(),
                    Value::String("not_dispatched".to_string()),
                ),
                ("retryable".to_string(), Value::Bool(true)),
                (
                    "error_kind".to_string(),
                    Value::String("edge_admission_capacity".to_string()),
                ),
            ])),
        }
    }

    pub(crate) fn with_journal_status(mut self, status: &EdgeInvocationJournalStatus) -> Self {
        self.tool_result_fields
            .get_or_insert_with(Map::new)
            .insert("edgeJournal".to_string(), status.as_json());
        self
    }

    pub(crate) fn client_message(
        &self,
        request_id: String,
        identity: ToolInvocationIdentity,
        delivery_generation: u64,
    ) -> EdgeClientMessage {
        EdgeClientMessage::ToolResult {
            request_id,
            identity,
            delivery_generation,
            output: self.output.clone(),
            is_error: self.is_error,
            duration_ms: Some(self.duration_ms),
            tool_result_fields: self.tool_result_fields.clone(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct DurableInvocationRecord {
    identity: ToolInvocationIdentity,
    /// The latest server delivery incarnation. Results and ACKs use this
    /// generation so reconnect can supersede an older socket safely.
    delivery_generation: u64,
    /// The incarnation that crossed the side-effect boundary. It is stable
    /// across redelivery and is absent only for a durable not-dispatched
    /// admission rejection.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    execution_generation: Option<u64>,
    tool: String,
    canonical_arguments_hash: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    execution_ceiling: Option<astra_server_types::edge_ws_protocol::EdgeExecutionCeiling>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    approved_bash_write: Option<astra_turn_types::ApprovedBashWrite>,
    state: DurableState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    result: Option<DurableEdgeResult>,
}

impl DurableInvocationRecord {
    fn is_awaiting_ack(&self) -> bool {
        matches!(
            self.state,
            DurableState::CompletedAwaitingAck | DurableState::OutcomeUnknownAwaitingAck
        )
    }

    fn matches(
        &self,
        identity: &ToolInvocationIdentity,
        tool: &str,
        args: &Value,
        ceiling: Option<&astra_server_types::edge_ws_protocol::EdgeExecutionCeiling>,
        approved_bash_write: Option<&astra_turn_types::ApprovedBashWrite>,
    ) -> bool {
        self.identity == *identity
            && self.tool == tool
            && self.execution_ceiling.as_ref() == ceiling
            && self.approved_bash_write.as_ref() == approved_bash_write
            && self.canonical_arguments_hash
                == astra_turn_types::canonical_public_arguments_hash(args)
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct JournalFile {
    contract_version: String,
    last_sequence: u64,
    records: BTreeMap<String, DurableInvocationRecord>,
}

impl Default for JournalFile {
    fn default() -> Self {
        Self {
            contract_version: JOURNAL_VERSION.to_string(),
            last_sequence: 0,
            records: BTreeMap::new(),
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct JournalMutation {
    contract_version: String,
    sequence: u64,
    request_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    record: Option<DurableInvocationRecord>,
}

pub(crate) enum PrepareOutcome {
    Execute,
    Active,
    Replay(DurableEdgeResult),
}

pub(crate) struct PendingResult {
    pub(crate) request_id: String,
    pub(crate) identity: ToolInvocationIdentity,
    pub(crate) delivery_generation: u64,
    pub(crate) result: DurableEdgeResult,
}

impl PendingResult {
    pub(crate) fn into_message(self) -> EdgeClientMessage {
        self.result
            .client_message(self.request_id, self.identity, self.delivery_generation)
    }
}

pub(crate) struct EdgeInvocationJournal {
    path: PathBuf,
    wal_path: PathBuf,
    state: JournalFile,
    state_bytes: usize,
    running: usize,
    wal: tokio::fs::File,
    wal_entries: usize,
    wal_bytes: usize,
    _lock: std::fs::File,
}

impl Drop for EdgeInvocationJournal {
    fn drop(&mut self) {
        // Closing the descriptor normally releases an advisory lock, but an
        // explicit unlock makes the restart boundary deterministic across
        // supported filesystems and lock backends.
        let _ = fs2::FileExt::unlock(&self._lock);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct EdgeInvocationJournalStatus {
    pub(crate) records: usize,
    pub(crate) running: usize,
    pub(crate) awaiting_ack: usize,
    pub(crate) state_bytes: usize,
    pub(crate) wal_entries: usize,
    pub(crate) wal_bytes: usize,
}

impl EdgeInvocationJournalStatus {
    fn as_json(self) -> Value {
        serde_json::json!({
            "contractVersion": JOURNAL_VERSION,
            "records": self.records,
            "running": self.running,
            "awaitingAck": self.awaiting_ack,
            "recordCapacity": MAX_RECORDS,
            "stateBytes": self.state_bytes,
            "stateByteCapacity": MAX_JOURNAL_STATE_BYTES,
            "walEntries": self.wal_entries,
            "walBytes": self.wal_bytes,
            "walByteCapacity": MAX_WAL_BYTES,
        })
    }
}

impl EdgeInvocationJournal {
    pub(crate) async fn open(path: PathBuf) -> Result<Self, JournalError> {
        let parent = path.parent().unwrap_or_else(|| Path::new("."));
        tokio::fs::create_dir_all(parent)
            .await
            .map_err(|source| JournalError::Io {
                path: parent.to_path_buf(),
                source,
            })?;
        let lock_path = path.with_extension("json.lock");
        let lock = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&lock_path)
            .map_err(|source| JournalError::Io {
                path: lock_path.clone(),
                source,
            })?;
        fs2::FileExt::try_lock_exclusive(&lock).map_err(|source| JournalError::Io {
            path: lock_path,
            source,
        })?;
        let mut state = match tokio::fs::read(&path).await {
            Ok(bytes) => serde_json::from_slice::<JournalFile>(&bytes).map_err(|error| {
                JournalError::Corrupt {
                    path: path.clone(),
                    detail: error.to_string(),
                }
            })?,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => JournalFile::default(),
            Err(source) => {
                return Err(JournalError::Io {
                    path: path.clone(),
                    source,
                });
            }
        };
        validate_file(&path, &state)?;
        let wal_path = path.with_extension("json.wal");
        let wal_bytes = match tokio::fs::read(&wal_path).await {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
            Err(source) => {
                return Err(JournalError::Io {
                    path: wal_path.clone(),
                    source,
                });
            }
        };
        if wal_bytes.len() > MAX_WAL_BYTES {
            return Err(JournalError::WalFull);
        }
        let (wal_entries, valid_wal_bytes) = replay_wal(&wal_path, &wal_bytes, &mut state)?;
        validate_file(&path, &state)?;
        let wal_existed =
            tokio::fs::try_exists(&wal_path)
                .await
                .map_err(|source| JournalError::Io {
                    path: wal_path.clone(),
                    source,
                })?;
        let wal = tokio::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .read(true)
            .open(&wal_path)
            .await
            .map_err(|source| JournalError::Io {
                path: wal_path.clone(),
                source,
            })?;
        if valid_wal_bytes != wal_bytes.len() {
            wal.set_len(valid_wal_bytes as u64)
                .await
                .map_err(|source| JournalError::Io {
                    path: wal_path.clone(),
                    source,
                })?;
            wal.sync_data().await.map_err(|source| JournalError::Io {
                path: wal_path.clone(),
                source,
            })?;
        }
        if !wal_existed {
            sync_directory(parent).await?;
        }
        let state_bytes = encoded_state_len(&path, &state)?;
        let running = state
            .records
            .values()
            .filter(|record| record.state == DurableState::Running)
            .count();
        let mut journal = Self {
            path,
            wal_path,
            state,
            state_bytes,
            running,
            wal,
            wal_entries,
            wal_bytes: valid_wal_bytes,
            _lock: lock,
        };

        let running = journal
            .state
            .records
            .iter()
            .filter(|(_, record)| record.state == DurableState::Running)
            .map(|(request_id, record)| {
                let mut record = record.clone();
                record.state = DurableState::OutcomeUnknownAwaitingAck;
                record.result = Some(DurableEdgeResult::outcome_unknown(
                    "Edge recovered an invocation dispatched without a durable completion; the tool outcome is unknown and was not re-executed",
                ));
                (request_id.clone(), record)
            })
            .collect::<Vec<_>>();
        for (request_id, record) in running {
            journal.commit_record(request_id, Some(record)).await?;
        }
        let oversized = journal
            .state
            .records
            .iter()
            .filter_map(
                |(id, record)| match wire_result_len(&journal.path, id, record) {
                    Ok(Some(size)) if size > MAX_EDGE_MESSAGE_BYTES => {
                        Some(Ok((id.clone(), record.clone())))
                    }
                    Err(error) => Some(Err(error)),
                    _ => None,
                },
            )
            .collect::<Result<Vec<_>, _>>()?;
        for (id, record) in oversized {
            journal.commit_record(id, Some(record)).await?;
        }
        if journal.should_compact() {
            journal.compact().await?;
        }
        Ok(journal)
    }

    pub(crate) fn status(&self) -> EdgeInvocationJournalStatus {
        EdgeInvocationJournalStatus {
            records: self.state.records.len(),
            running: self.running,
            awaiting_ack: self.state.records.len() - self.running,
            state_bytes: self.state_bytes,
            wal_entries: self.wal_entries,
            wal_bytes: self.wal_bytes,
        }
    }

    // Keep the wire request key, durable identity, payload and frozen ceiling
    // explicit at this admission boundary; none is inferred from another.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn prepare(
        &mut self,
        request_id: &str,
        identity: &ToolInvocationIdentity,
        delivery_generation: u64,
        tool: &str,
        args: &Value,
        rejection: Option<&DurableEdgeResult>,
        execution_ceiling: Option<&astra_server_types::edge_ws_protocol::EdgeExecutionCeiling>,
        approved_bash_write: Option<&astra_turn_types::ApprovedBashWrite>,
    ) -> Result<PrepareOutcome, JournalError> {
        if request_id != identity.storage_key() {
            return Err(JournalError::IdentityConflict {
                request_id: request_id.to_string(),
            });
        }
        // Refuse identities that cannot carry even a bounded terminal result
        // before recording dispatch or permitting any side effects.
        let terminal = DurableEdgeResult::outcome_unknown(
            "Edge tool result exceeded the transport limit; outcome evidence is unavailable and the tool was not re-executed",
        ).client_message(request_id.to_owned(), identity.clone(), u64::MAX);
        if serialized_json_len(&self.path, &terminal, "terminal result")? > MAX_EDGE_MESSAGE_BYTES {
            return Err(JournalError::TooLarge);
        }
        if let Some(record) = self.state.records.get(request_id) {
            if !record.matches(identity, tool, args, execution_ceiling, approved_bash_write) {
                return Err(JournalError::IdentityConflict {
                    request_id: request_id.to_string(),
                });
            }
            if record.delivery_generation != delivery_generation {
                let mut record = record.clone();
                record.delivery_generation = delivery_generation;
                self.commit_record(request_id.to_string(), Some(record))
                    .await?;
            }
            let record = &self.state.records[request_id];
            let outcome = match record.state {
                DurableState::Running => PrepareOutcome::Active,
                DurableState::CompletedAwaitingAck | DurableState::OutcomeUnknownAwaitingAck => {
                    PrepareOutcome::Replay(self.terminal_result(request_id, record)?)
                }
            };
            return Ok(outcome);
        }
        if self.state.records.len() >= MAX_RECORDS {
            return Err(JournalError::Full);
        }
        let admitted = rejection.is_none();
        let record = DurableInvocationRecord {
            identity: identity.clone(),
            delivery_generation,
            execution_generation: admitted.then_some(delivery_generation),
            tool: tool.to_string(),
            canonical_arguments_hash: astra_turn_types::canonical_public_arguments_hash(args),
            execution_ceiling: execution_ceiling.cloned(),
            approved_bash_write: approved_bash_write.cloned(),
            state: if admitted {
                DurableState::Running
            } else {
                DurableState::CompletedAwaitingAck
            },
            result: rejection.cloned(),
        };
        self.commit_record(request_id.to_string(), Some(record))
            .await?;
        if admitted {
            Ok(PrepareOutcome::Execute)
        } else {
            self.terminal_result(request_id, &self.state.records[request_id])
                .map(PrepareOutcome::Replay)
        }
    }

    pub(crate) async fn complete(
        &mut self,
        request_id: &str,
        execution_generation: u64,
        result: DurableEdgeResult,
    ) -> Result<PendingResult, JournalError> {
        let mut record = self
            .execution_record(request_id, execution_generation)?
            .clone();
        if record.state != DurableState::Running {
            return Err(JournalError::Corrupt {
                path: self.path.clone(),
                detail: format!("record {request_id} is not running"),
            });
        }
        record.state = DurableState::CompletedAwaitingAck;
        record.result = Some(result);
        self.commit_record(request_id.to_string(), Some(record))
            .await?;
        self.pending_result(request_id, &self.state.records[request_id])
    }

    pub(crate) async fn acknowledge(
        &mut self,
        request_id: &str,
        delivery_generation: u64,
    ) -> Result<bool, JournalError> {
        let Some(record) = self.state.records.get(request_id) else {
            return Ok(false);
        };
        if record.delivery_generation != delivery_generation || !record.is_awaiting_ack() {
            return Ok(false);
        }
        self.commit_record(request_id.to_string(), None).await?;
        if self.should_compact() {
            self.compact().await?;
        }
        Ok(true)
    }

    pub(crate) fn running_execution_generation(
        &self,
        request_id: &str,
        delivery_generation: u64,
    ) -> Option<u64> {
        let record = self.state.records.get(request_id)?;
        (record.state == DurableState::Running && record.delivery_generation == delivery_generation)
            .then_some(record.execution_generation)
            .flatten()
    }

    pub(crate) fn pending_receipts(&self) -> impl Iterator<Item = (&str, u64)> {
        self.state
            .records
            .iter()
            .filter(|(_, record)| record.is_awaiting_ack())
            .map(|(request_id, record)| (request_id.as_str(), record.delivery_generation))
    }

    pub(crate) fn replay_result(
        &self,
        request_id: &str,
        delivery_generation: u64,
    ) -> Result<Option<PendingResult>, JournalError> {
        self.state
            .records
            .get(request_id)
            .filter(|record| {
                record.is_awaiting_ack() && record.delivery_generation == delivery_generation
            })
            .map(|record| self.pending_result(request_id, record))
            .transpose()
    }

    #[cfg(test)]
    pub(crate) fn pending_results(&self) -> Result<Vec<PendingResult>, JournalError> {
        self.pending_receipts()
            .map(|(request_id, _)| self.pending_result(request_id, &self.state.records[request_id]))
            .collect()
    }

    fn pending_result(
        &self,
        request_id: &str,
        record: &DurableInvocationRecord,
    ) -> Result<PendingResult, JournalError> {
        Ok(PendingResult {
            request_id: request_id.to_string(),
            identity: record.identity.clone(),
            delivery_generation: record.delivery_generation,
            result: self.terminal_result(request_id, record)?,
        })
    }

    fn terminal_result(
        &self,
        request_id: &str,
        record: &DurableInvocationRecord,
    ) -> Result<DurableEdgeResult, JournalError> {
        record.result.clone().ok_or_else(|| JournalError::Corrupt {
            path: self.path.clone(),
            detail: format!("terminal record {request_id} has no result"),
        })
    }

    fn execution_record(
        &self,
        request_id: &str,
        execution_generation: u64,
    ) -> Result<&DurableInvocationRecord, JournalError> {
        let record = self
            .state
            .records
            .get(request_id)
            .ok_or_else(|| JournalError::Corrupt {
                path: self.path.clone(),
                detail: format!("record {request_id} does not exist"),
            })?;
        if record.execution_generation != Some(execution_generation) {
            return Err(JournalError::IdentityConflict {
                request_id: request_id.to_string(),
            });
        }
        Ok(record)
    }

    async fn commit_record(
        &mut self,
        request_id: String,
        record: Option<DurableInvocationRecord>,
    ) -> Result<(), JournalError> {
        let record = record.map(|mut record| {
            if wire_result_len(&self.path, &request_id, &record)?.is_some_and(|size| size > MAX_EDGE_MESSAGE_BYTES) {
                // A completed tool may have had side effects. Preserve unknown
                // evidence semantics and never turn this into a retry request.
                record.result = Some(DurableEdgeResult::outcome_unknown(
                    "Edge tool result exceeded the transport limit; outcome evidence is unavailable and the tool was not re-executed",
                ));
                if record.execution_generation.is_some() {
                    record.state = DurableState::OutcomeUnknownAwaitingAck;
                }
                if wire_result_len(&self.path, &request_id, &record)?.is_some_and(|size| size > MAX_EDGE_MESSAGE_BYTES) {
                    return Err(JournalError::TooLarge);
                }
            }
            Ok(record)
        }).transpose()?;
        let old_record = self.state.records.get(&request_id);
        let old_bytes = old_record
            .map(|record| encoded_record_entry_len(&request_id, record))
            .transpose()?
            .unwrap_or_default();
        let running = self.running
            - usize::from(old_record.is_some_and(|record| record.state == DurableState::Running))
            + usize::from(
                record
                    .as_ref()
                    .is_some_and(|record| record.state == DurableState::Running),
            );
        let new_bytes = record
            .as_ref()
            .map(|record| encoded_record_entry_len(&request_id, record))
            .transpose()?
            .unwrap_or_default();
        let projected_bytes = self
            .state_bytes
            .checked_sub(old_bytes)
            .and_then(|value| value.checked_add(new_bytes))
            .ok_or(JournalError::TooLarge)?;
        // Reserve completion space before admission crosses the side-effect boundary.
        // Completing or acknowledging an existing record never needs a new reservation.
        if old_record.is_none()
            && record.is_some()
            && projected_bytes + running * COMPLETION_RESERVE_BYTES + JOURNAL_NUMBER_GROWTH_BYTES
                > MAX_JOURNAL_STATE_BYTES
        {
            return Err(JournalError::ByteCapacity);
        }
        if projected_bytes > MAX_JOURNAL_STATE_BYTES {
            return Err(JournalError::TooLarge);
        }
        let sequence =
            self.state
                .last_sequence
                .checked_add(1)
                .ok_or_else(|| JournalError::Corrupt {
                    path: self.path.clone(),
                    detail: "journal sequence overflow".to_string(),
                })?;
        let mutation = JournalMutation {
            contract_version: JOURNAL_VERSION.to_string(),
            sequence,
            request_id,
            record,
        };
        let mut line = serde_json::to_vec(&mutation).map_err(|error| JournalError::Corrupt {
            path: self.wal_path.clone(),
            detail: format!("WAL serialization failed: {error}"),
        })?;
        line.push(b'\n');
        if self.wal_bytes.saturating_add(line.len()) > MAX_WAL_BYTES {
            self.compact().await?;
        }
        if self.wal_bytes.saturating_add(line.len()) > MAX_WAL_BYTES {
            return Err(JournalError::WalFull);
        }
        self.wal
            .write_all(&line)
            .await
            .map_err(|source| JournalError::Io {
                path: self.wal_path.clone(),
                source,
            })?;
        self.wal
            .sync_data()
            .await
            .map_err(|source| JournalError::Io {
                path: self.wal_path.clone(),
                source,
            })?;
        let JournalMutation {
            request_id, record, ..
        } = mutation;
        match record {
            Some(record) => {
                self.state.records.insert(request_id, record);
            }
            None => {
                self.state.records.remove(&request_id);
            }
        }
        self.state.last_sequence = sequence;
        self.state_bytes = projected_bytes;
        self.running = running;
        self.wal_entries = self.wal_entries.saturating_add(1);
        self.wal_bytes = self.wal_bytes.saturating_add(line.len());
        Ok(())
    }

    fn should_compact(&self) -> bool {
        self.wal_entries >= WAL_COMPACTION_ENTRY_THRESHOLD
            || self.wal_bytes >= WAL_COMPACTION_BYTE_THRESHOLD
    }

    async fn compact(&mut self) -> Result<(), JournalError> {
        let bytes = serde_json::to_vec(&self.state).map_err(|error| JournalError::Corrupt {
            path: self.path.clone(),
            detail: format!("snapshot serialization failed: {error}"),
        })?;
        if bytes.len() > MAX_JOURNAL_STATE_BYTES {
            return Err(JournalError::TooLarge);
        }
        let parent = self.path.parent().unwrap_or_else(|| Path::new("."));
        let temp = self.path.with_extension("json.tmp");
        let mut file = tokio::fs::OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&temp)
            .await
            .map_err(|source| JournalError::Io {
                path: temp.clone(),
                source,
            })?;
        file.write_all(&bytes)
            .await
            .map_err(|source| JournalError::Io {
                path: temp.clone(),
                source,
            })?;
        file.sync_all().await.map_err(|source| JournalError::Io {
            path: temp.clone(),
            source,
        })?;
        drop(file);
        tokio::fs::rename(&temp, &self.path)
            .await
            .map_err(|source| JournalError::Io {
                path: self.path.clone(),
                source,
            })?;
        sync_directory(parent).await?;
        self.wal
            .set_len(0)
            .await
            .map_err(|source| JournalError::Io {
                path: self.wal_path.clone(),
                source,
            })?;
        self.wal
            .sync_data()
            .await
            .map_err(|source| JournalError::Io {
                path: self.wal_path.clone(),
                source,
            })?;
        self.state_bytes = bytes.len();
        self.wal_entries = 0;
        self.wal_bytes = 0;
        Ok(())
    }
}

fn encoded_state_len(path: &Path, state: &JournalFile) -> Result<usize, JournalError> {
    serialized_json_len(path, state, "snapshot")
}

fn encoded_record_entry_len(
    request_id: &str,
    record: &DurableInvocationRecord,
) -> Result<usize, JournalError> {
    let key_bytes = serialized_json_len(Path::new("<memory>"), request_id, "record key")?;
    let record_bytes = serialized_json_len(Path::new("<memory>"), record, "record")?;
    key_bytes
        .checked_add(1)
        .and_then(|bytes| bytes.checked_add(record_bytes))
        .and_then(|bytes| bytes.checked_add(1))
        .ok_or(JournalError::TooLarge)
}

fn serialized_json_len<T: Serialize + ?Sized>(
    path: &Path,
    value: &T,
    label: &str,
) -> Result<usize, JournalError> {
    let bytes =
        astra_turn_types::json_serialized_len(value).map_err(|error| JournalError::Corrupt {
            path: path.to_path_buf(),
            detail: format!("{label} serialization failed: {error}"),
        })?;
    usize::try_from(bytes).map_err(|_| JournalError::TooLarge)
}

fn replay_wal(
    path: &Path,
    bytes: &[u8],
    state: &mut JournalFile,
) -> Result<(usize, usize), JournalError> {
    let mut entries = 0;
    let mut offset = 0;
    while let Some(relative_end) = bytes[offset..].iter().position(|byte| *byte == b'\n') {
        let end = offset + relative_end;
        if end == offset {
            return Err(JournalError::Corrupt {
                path: path.to_path_buf(),
                detail: format!("empty WAL entry at byte {offset}"),
            });
        }
        let mutation: JournalMutation =
            serde_json::from_slice(&bytes[offset..end]).map_err(|error| JournalError::Corrupt {
                path: path.to_path_buf(),
                detail: format!("invalid WAL entry at byte {offset}: {error}"),
            })?;
        if mutation.contract_version != JOURNAL_VERSION {
            return Err(JournalError::Corrupt {
                path: path.to_path_buf(),
                detail: format!(
                    "unsupported WAL contract version {}",
                    mutation.contract_version
                ),
            });
        }
        if mutation.sequence > state.last_sequence {
            let expected = state.last_sequence + 1;
            if mutation.sequence != expected {
                return Err(JournalError::Corrupt {
                    path: path.to_path_buf(),
                    detail: format!(
                        "non-contiguous WAL sequence: expected {expected}, got {}",
                        mutation.sequence
                    ),
                });
            }
            if let Some(record) = mutation.record {
                validate_record(path, &mutation.request_id, &record)?;
                state.records.insert(mutation.request_id, record);
            } else {
                state.records.remove(&mutation.request_id);
            }
            state.last_sequence = mutation.sequence;
        }
        entries += 1;
        offset = end + 1;
    }
    Ok((entries, offset))
}

async fn sync_directory(path: &Path) -> Result<(), JournalError> {
    let directory = tokio::fs::File::open(path)
        .await
        .map_err(|source| JournalError::Io {
            path: path.to_path_buf(),
            source,
        })?;
    directory
        .sync_all()
        .await
        .map_err(|source| JournalError::Io {
            path: path.to_path_buf(),
            source,
        })
}

fn validate_file(path: &Path, state: &JournalFile) -> Result<(), JournalError> {
    if state.contract_version != JOURNAL_VERSION {
        return Err(JournalError::Corrupt {
            path: path.to_path_buf(),
            detail: format!("unsupported contract version {}", state.contract_version),
        });
    }
    if state.records.len() > MAX_RECORDS {
        return Err(JournalError::Corrupt {
            path: path.to_path_buf(),
            detail: format!("record count {} exceeds {MAX_RECORDS}", state.records.len()),
        });
    }
    if encoded_state_len(path, state)? > MAX_JOURNAL_STATE_BYTES {
        return Err(JournalError::TooLarge);
    }
    for (request_id, record) in &state.records {
        validate_record(path, request_id, record)?;
    }
    Ok(())
}

fn wire_result_len(
    path: &Path,
    request_id: &str,
    record: &DurableInvocationRecord,
) -> Result<Option<usize>, JournalError> {
    record
        .result
        .as_ref()
        .map(|result| {
            serialized_json_len(
                path,
                &result.client_message(
                    request_id.to_owned(),
                    record.identity.clone(),
                    record.delivery_generation,
                ),
                "result",
            )
        })
        .transpose()
}

fn validate_record(
    path: &Path,
    request_id: &str,
    record: &DurableInvocationRecord,
) -> Result<(), JournalError> {
    if request_id != record.identity.storage_key() {
        return Err(JournalError::Corrupt {
            path: path.to_path_buf(),
            detail: format!("record {request_id} does not match its logical identity"),
        });
    }
    let terminal = matches!(
        record.state,
        DurableState::CompletedAwaitingAck | DurableState::OutcomeUnknownAwaitingAck
    );
    if terminal != record.result.is_some() {
        return Err(JournalError::Corrupt {
            path: path.to_path_buf(),
            detail: format!("record {request_id} has inconsistent terminal evidence"),
        });
    }
    if matches!(
        record.state,
        DurableState::Running | DurableState::OutcomeUnknownAwaitingAck
    ) && record.execution_generation.is_none()
    {
        return Err(JournalError::Corrupt {
            path: path.to_path_buf(),
            detail: format!("record {request_id} crossed dispatch without an execution generation"),
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn identity(id: &str) -> ToolInvocationIdentity {
        ToolInvocationIdentity::new("user", "session", "run", "turn", id).unwrap()
    }

    #[tokio::test]
    async fn protected_write_scope_is_part_of_replayed_invocation_identity() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("journal.json");
        let identity = identity("protected");
        let request_id = identity.storage_key();
        let args = json!({"command":"printf x > .claude/settings.json"});
        let scope = astra_turn_types::ApprovedBashWrite {
            identity: identity.clone(),
            arguments_hash: astra_turn_types::canonical_public_arguments_hash(&args),
            executor_id: "runner".into(),
            workspace_root: "/workspace".into(),
            physical_workspace_id: "physical".into(),
            authority: astra_turn_types::ProtectedBashWriteAuthority::NativeSession {
                execution_binding_generation: 1,
            },
            permission_revision: -1,
            working_directory: "/workspace".into(),
            materialization_id: Some("materialization".into()),
        };
        let mut journal = EdgeInvocationJournal::open(path.clone()).await.unwrap();
        assert!(matches!(
            journal
                .prepare(
                    &request_id,
                    &identity,
                    1,
                    "bash",
                    &args,
                    None,
                    None,
                    Some(&scope)
                )
                .await
                .unwrap(),
            PrepareOutcome::Execute
        ));
        drop(journal);
        let mut journal = EdgeInvocationJournal::open(path).await.unwrap();
        let mut changed = scope.clone();
        changed.working_directory = "/workspace/other".into();
        for approval in [None, Some(&changed)] {
            assert!(matches!(
                journal
                    .prepare(
                        &request_id,
                        &identity,
                        2,
                        "bash",
                        &args,
                        None,
                        None,
                        approval
                    )
                    .await,
                Err(JournalError::IdentityConflict { .. })
            ));
        }
        assert!(matches!(
            journal
                .prepare(
                    &request_id,
                    &identity,
                    2,
                    "bash",
                    &args,
                    None,
                    None,
                    Some(&scope)
                )
                .await
                .unwrap(),
            PrepareOutcome::Replay(_)
        ));
    }

    #[tokio::test]
    async fn full_wire_budget_bounds_results_and_replays_until_ack() {
        for output in [
            "x".repeat(262_000),
            "\"\n".repeat(90_000),
            "界".repeat(90_000),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("journal.json");
            let identity = identity("boundary");
            let id = identity.storage_key();
            let mut journal = EdgeInvocationJournal::open(path.clone()).await.unwrap();
            journal
                .prepare(&id, &identity, 1, "bash", &json!({}), None, None, None)
                .await
                .unwrap();
            let result = journal
                .complete(
                    &id,
                    1,
                    DurableEdgeResult {
                        output,
                        is_error: false,
                        duration_ms: 1,
                        tool_result_fields: None,
                    },
                )
                .await
                .unwrap()
                .result;
            assert!(result.is_error);
            assert_eq!(
                result.tool_result_fields.as_ref().unwrap()["outcome_certainty"],
                "unknown"
            );
            let wire = result.client_message(id.clone(), identity.clone(), 1);
            assert!(serde_json::to_vec(&wire).unwrap().len() <= MAX_EDGE_MESSAGE_BYTES);
            drop(journal);
            let mut restored = EdgeInvocationJournal::open(path).await.unwrap();
            assert!(matches!(
                restored
                    .prepare(
                        &id,
                        &identity,
                        u64::MAX,
                        "bash",
                        &json!({}),
                        None,
                        None,
                        None
                    )
                    .await
                    .unwrap(),
                PrepareOutcome::Replay(_)
            ));
            assert!(!restored.acknowledge(&id, 1).await.unwrap());
            assert!(restored.acknowledge(&id, u64::MAX).await.unwrap());
        }
    }

    #[tokio::test]
    async fn exact_wire_boundary_survives_restart_and_bounds_new_delivery_generation() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("journal.json");
        let identity = identity(&"long-identity".repeat(100));
        let id = identity.storage_key();
        let args = json!({"command": "echo once"});
        let mut result = DurableEdgeResult {
            output: String::new(),
            is_error: false,
            duration_ms: u64::MAX,
            tool_result_fields: Some(Map::from_iter([(
                "metadata".into(),
                json!("\"界\n".repeat(1000)),
            )])),
        };
        let overhead = serde_json::to_vec(&result.client_message(id.clone(), identity.clone(), 1))
            .unwrap()
            .len();
        result.output = "x".repeat(MAX_EDGE_MESSAGE_BYTES - overhead);
        assert_eq!(
            serde_json::to_vec(&result.client_message(id.clone(), identity.clone(), 1))
                .unwrap()
                .len(),
            MAX_EDGE_MESSAGE_BYTES
        );
        let mut journal = EdgeInvocationJournal::open(path.clone()).await.unwrap();
        assert!(matches!(
            journal
                .prepare(&id, &identity, 1, "bash", &args, None, None, None)
                .await
                .unwrap(),
            PrepareOutcome::Execute
        ));
        assert_eq!(
            journal
                .complete(&id, 1, result.clone())
                .await
                .unwrap()
                .result,
            result
        );
        drop(journal);

        let mut journal = EdgeInvocationJournal::open(path.clone()).await.unwrap();
        assert_eq!(journal.pending_results().unwrap()[0].result, result);
        // Increasing the generation expands the envelope even when the result
        // body is unchanged. Bound and persist the new envelope before replay.
        let PrepareOutcome::Replay(bounded) = journal
            .prepare(&id, &identity, u64::MAX, "bash", &args, None, None, None)
            .await
            .unwrap()
        else {
            panic!("a completed invocation must never be executed again")
        };
        assert!(bounded.is_error);
        assert_eq!(
            bounded.tool_result_fields.as_ref().unwrap()["outcome_certainty"],
            "unknown"
        );
        assert!(
            serde_json::to_vec(&bounded.client_message(id.clone(), identity, u64::MAX))
                .unwrap()
                .len()
                <= MAX_EDGE_MESSAGE_BYTES
        );
        assert!(!journal.acknowledge(&id, 1).await.unwrap());
        drop(journal);
        let mut journal = EdgeInvocationJournal::open(path).await.unwrap();
        let pending = journal.pending_results().unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].delivery_generation, u64::MAX);
        assert_eq!(pending[0].result, bounded);
        assert!(journal.acknowledge(&id, u64::MAX).await.unwrap());
    }

    #[tokio::test]
    async fn oversized_persisted_result_is_repaired_durably_before_replay() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("journal.json");
        let identity = identity("oversized");
        let id = identity.storage_key();
        let result = DurableEdgeResult {
            // Keep this above the removed legacy body-only limit as well as
            // above the authoritative full-envelope limit.
            output: "x".repeat(262_200),
            is_error: false,
            duration_ms: 1,
            tool_result_fields: None,
        };
        let record = DurableInvocationRecord {
            identity,
            delivery_generation: 1,
            execution_generation: Some(1),
            tool: "bash".into(),
            canonical_arguments_hash: astra_turn_types::canonical_public_arguments_hash(&json!({})),
            execution_ceiling: None,
            approved_bash_write: None,
            state: DurableState::CompletedAwaitingAck,
            result: Some(result),
        };
        assert!(wire_result_len(&path, &id, &record).unwrap().unwrap() > MAX_EDGE_MESSAGE_BYTES);
        let mut state = JournalFile::default();
        state.records.insert(id.clone(), record);
        tokio::fs::write(&path, serde_json::to_vec(&state).unwrap())
            .await
            .unwrap();
        let journal = EdgeInvocationJournal::open(path.clone()).await.unwrap();
        assert!(journal.pending_results().unwrap()[0].result.is_error);
        drop(journal);
        let mut journal = EdgeInvocationJournal::open(path).await.unwrap();
        assert!(journal.pending_results().unwrap()[0].result.is_error);
        assert!(journal.acknowledge(&id, 1).await.unwrap());
    }

    #[tokio::test]
    async fn oversized_identity_is_rejected_before_dispatch() {
        let dir = tempfile::tempdir().unwrap();
        let mut journal = EdgeInvocationJournal::open(dir.path().join("journal.json"))
            .await
            .unwrap();
        let identity = identity(&"x".repeat(MAX_EDGE_MESSAGE_BYTES));
        assert!(matches!(
            journal
                .prepare(
                    &identity.storage_key(),
                    &identity,
                    1,
                    "bash",
                    &json!({}),
                    None,
                    None,
                    None
                )
                .await,
            Err(JournalError::TooLarge)
        ));
        assert_eq!(journal.status().records, 0);
    }

    #[tokio::test]
    async fn admission_reserves_bytes_for_running_tool_results() {
        let dir = tempfile::tempdir().unwrap();
        let mut journal = EdgeInvocationJournal::open(dir.path().join("journal.json"))
            .await
            .unwrap();
        let first = identity("running");
        let next = identity("does-not-fit");
        let args = json!({});
        journal
            .prepare(
                &first.storage_key(),
                &first,
                1,
                "bash",
                &args,
                None,
                None,
                None,
            )
            .await
            .unwrap();
        assert_eq!(journal.status().running, 1);

        // Charge the journal for a nearly full backlog without writing large fixtures.
        journal.state_bytes =
            MAX_JOURNAL_STATE_BYTES - COMPLETION_RESERVE_BYTES - JOURNAL_NUMBER_GROWTH_BYTES - 4096;
        assert!(matches!(
            journal
                .prepare(
                    &next.storage_key(),
                    &next,
                    1,
                    "bash",
                    &args,
                    None,
                    None,
                    None
                )
                .await,
            Err(JournalError::ByteCapacity)
        ));
        let result = DurableEdgeResult {
            output: "x".repeat(MAX_EDGE_MESSAGE_BYTES - 4096),
            is_error: false,
            duration_ms: 1,
            tool_result_fields: None,
        };
        let pending = journal
            .complete(&first.storage_key(), 1, result.clone())
            .await
            .unwrap();
        assert_eq!(result, pending.result);
        assert_eq!(journal.status().running, 0);
        assert_eq!(journal.status().awaiting_ack, 1);
    }

    #[tokio::test]
    async fn completed_result_survives_restart_until_exact_ack() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("journal.json");
        let identity = identity("call-1");
        let request_id = identity.storage_key();
        let mut journal = EdgeInvocationJournal::open(path.clone()).await.unwrap();
        assert!(matches!(
            journal
                .prepare(
                    &request_id,
                    &identity,
                    7,
                    "read_file",
                    &json!({"path":"a"}),
                    None,
                    None,
                    None,
                )
                .await
                .unwrap(),
            PrepareOutcome::Execute
        ));
        let pending = journal
            .complete(
                &request_id,
                7,
                DurableEdgeResult {
                    output: "body".into(),
                    is_error: false,
                    duration_ms: 3,
                    tool_result_fields: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(pending.request_id, request_id);
        assert_eq!(pending.delivery_generation, 7);
        assert_eq!(pending.result.output, "body");
        drop(journal);

        let mut restored = EdgeInvocationJournal::open(path).await.unwrap();
        let queued = restored
            .pending_receipts()
            .map(|(id, generation)| (id.to_owned(), generation))
            .collect::<Vec<_>>();
        assert_eq!(queued, vec![(request_id.clone(), 7)]);
        assert!(!restored.acknowledge(&request_id, 6).await.unwrap());
        assert!(matches!(
            restored
                .prepare(
                    &request_id, &identity, 8, "read_file", &json!({"path":"a"}),
                    None, None, None,
                )
                .await
                .unwrap(),
            PrepareOutcome::Replay(result) if result.output == "body"
        ));
        assert!(
            restored
                .replay_result(&queued[0].0, queued[0].1)
                .unwrap()
                .is_none()
        );
        assert!(restored.replay_result(&request_id, 8).unwrap().is_some());
        assert!(restored.acknowledge(&request_id, 8).await.unwrap());
        assert!(restored.replay_result(&request_id, 8).unwrap().is_none());
        assert!(restored.pending_results().unwrap().is_empty());
    }

    #[tokio::test]
    async fn redelivery_updates_ack_generation_without_stealing_execution_generation() {
        let dir = tempfile::tempdir().unwrap();
        let identity = identity("call-redelivered");
        let request_id = identity.storage_key();
        let args = json!({"command":"effect"});
        let mut journal = EdgeInvocationJournal::open(dir.path().join("journal.json"))
            .await
            .unwrap();
        assert!(matches!(
            journal
                .prepare(&request_id, &identity, 4, "bash", &args, None, None, None)
                .await
                .unwrap(),
            PrepareOutcome::Execute
        ));
        assert!(matches!(
            journal
                .prepare(&request_id, &identity, 5, "bash", &args, None, None, None)
                .await
                .unwrap(),
            PrepareOutcome::Active
        ));
        let completed = journal
            .complete(
                &request_id,
                4,
                DurableEdgeResult {
                    output: "done".into(),
                    is_error: false,
                    duration_ms: 1,
                    tool_result_fields: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(completed.request_id, request_id);
        assert_eq!(completed.delivery_generation, 5);
        assert_eq!(completed.result.output, "done");
        let wal_entries = journal.status().wal_entries;
        assert!(matches!(
            journal
                .prepare(&request_id, &identity, 5, "bash", &args, None, None, None)
                .await
                .unwrap(),
            PrepareOutcome::Replay(result) if result == completed.result
        ));
        assert_eq!(journal.status().wal_entries, wal_entries);
        let pending = journal.pending_results().unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].delivery_generation, 5);
        assert!(!journal.acknowledge(&request_id, 4).await.unwrap());
        assert!(journal.acknowledge(&request_id, 5).await.unwrap());
    }

    #[tokio::test]
    async fn restart_converts_running_to_outcome_unknown_without_redispatch() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("journal.json");
        let identity = identity("call-2");
        let request_id = identity.storage_key();
        let args = json!({"command":"effect"});
        let mut journal = EdgeInvocationJournal::open(path.clone()).await.unwrap();
        journal
            .prepare(&request_id, &identity, 4, "bash", &args, None, None, None)
            .await
            .unwrap();
        drop(journal);

        let mut restored = EdgeInvocationJournal::open(path).await.unwrap();
        let pending = restored.pending_results().unwrap();
        assert_eq!(pending.len(), 1);
        assert!(pending[0].result.is_error);
        assert_eq!(
            pending[0].result.tool_result_fields.as_ref().unwrap()["outcome_certainty"],
            "unknown"
        );
        assert!(matches!(
            restored
                .prepare(&request_id, &identity, 5, "bash", &args, None, None, None)
                .await
                .unwrap(),
            PrepareOutcome::Replay(_)
        ));
    }

    #[tokio::test]
    async fn saturated_admission_is_durable_not_dispatched_and_replays() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("journal.json");
        let identity = identity("call-saturated");
        let request_id = identity.storage_key();
        let args = json!({"command":"effect"});
        let mut journal = EdgeInvocationJournal::open(path.clone()).await.unwrap();
        assert!(matches!(
            journal
                .prepare(
                    &request_id,
                    &identity,
                    4,
                    "bash",
                    &args,
                    Some(&DurableEdgeResult::not_dispatched_rejection(
                        "Edge saturated"
                    )),
                    None,
                    None
                )
                .await
                .unwrap(),
            PrepareOutcome::Replay(_)
        ));
        assert_eq!(journal.status().running, 0);
        assert_eq!(journal.status().wal_entries, 1);
        drop(journal);

        let mut restored = EdgeInvocationJournal::open(path).await.unwrap();
        let pending = restored.pending_results().unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(
            pending[0].result.tool_result_fields.as_ref().unwrap()["outcome_certainty"],
            "not_dispatched"
        );
        assert!(matches!(
            restored
                .prepare(&request_id, &identity, 5, "bash", &args, None, None, None)
                .await
                .unwrap(),
            PrepareOutcome::Replay(_)
        ));
    }

    #[tokio::test]
    async fn incomplete_wal_tail_is_discarded_without_losing_durable_entries() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("journal.json");
        let wal_path = path.with_extension("json.wal");
        let identity = identity("call-partial-wal");
        let request_id = identity.storage_key();
        let args = json!({"path":"a"});
        let mut journal = EdgeInvocationJournal::open(path.clone()).await.unwrap();
        journal
            .prepare(
                &request_id,
                &identity,
                1,
                "read_file",
                &args,
                Some(&DurableEdgeResult::not_dispatched_rejection(
                    "Edge saturated",
                )),
                None,
                None,
            )
            .await
            .unwrap();
        drop(journal);
        let valid_len = tokio::fs::metadata(&wal_path).await.unwrap().len();
        let mut wal = tokio::fs::OpenOptions::new()
            .append(true)
            .open(&wal_path)
            .await
            .unwrap();
        wal.write_all(b"{\"contract_version\":").await.unwrap();
        wal.sync_data().await.unwrap();
        drop(wal);

        let mut restored = EdgeInvocationJournal::open(path).await.unwrap();
        assert_eq!(
            tokio::fs::metadata(&wal_path).await.unwrap().len(),
            valid_len
        );
        assert!(matches!(
            restored
                .prepare(
                    &request_id,
                    &identity,
                    2,
                    "read_file",
                    &args,
                    None,
                    None,
                    None
                )
                .await
                .unwrap(),
            PrepareOutcome::Replay(_)
        ));
    }

    #[tokio::test]
    async fn snapshot_compaction_preserves_state_and_bounds_the_wal() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("journal.json");
        let wal_path = path.with_extension("json.wal");
        let identity = identity("call-compact");
        let request_id = identity.storage_key();
        let mut journal = EdgeInvocationJournal::open(path.clone()).await.unwrap();
        journal
            .prepare(
                &request_id,
                &identity,
                1,
                "read_file",
                &json!({"path":"a"}),
                None,
                None,
                None,
            )
            .await
            .unwrap();
        journal
            .complete(
                &request_id,
                1,
                DurableEdgeResult {
                    output: "body".into(),
                    is_error: false,
                    duration_ms: 3,
                    tool_result_fields: None,
                },
            )
            .await
            .unwrap();
        assert!(tokio::fs::metadata(&wal_path).await.unwrap().len() > 0);
        journal.compact().await.unwrap();
        assert_eq!(tokio::fs::metadata(&wal_path).await.unwrap().len(), 0);
        drop(journal);

        let restored = EdgeInvocationJournal::open(path).await.unwrap();
        assert_eq!(restored.pending_results().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn identity_reuse_with_changed_arguments_fails_loudly() {
        let dir = tempfile::tempdir().unwrap();
        let identity = identity("call-3");
        let request_id = identity.storage_key();
        let mut journal = EdgeInvocationJournal::open(dir.path().join("journal.json"))
            .await
            .unwrap();
        journal
            .prepare(
                &request_id,
                &identity,
                1,
                "bash",
                &json!({"command":"a"}),
                None,
                None,
                None,
            )
            .await
            .unwrap();
        let error = journal
            .prepare(
                &request_id,
                &identity,
                2,
                "bash",
                &json!({"command":"b"}),
                None,
                None,
                None,
            )
            .await
            .err()
            .unwrap();
        assert!(matches!(error, JournalError::IdentityConflict { .. }));
    }

    #[tokio::test]
    async fn redelivery_cannot_change_or_remove_frozen_execution_grant() {
        use astra_server_types::edge_ws_protocol::EdgeExecutionCeiling;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("journal.json");
        let identity = identity("grant-fence");
        let id = identity.storage_key();
        let grant = EdgeExecutionCeiling {
            workspace_root: "/selected/workspace".into(),
            workspace_id: Some("workspace".into()),
            materialization_id: Some("materialization".into()),
            execution_binding_generation: 7,
            runtime_read_paths: vec!["/selected/runtime/codex".into()],
            workspace_write_allowed: false,
            network_allowed: false,
        };
        let mut journal = EdgeInvocationJournal::open(path.clone()).await.unwrap();
        assert!(matches!(
            journal
                .prepare(
                    &id,
                    &identity,
                    1,
                    "native",
                    &json!({}),
                    None,
                    Some(&grant),
                    None
                )
                .await
                .unwrap(),
            PrepareOutcome::Execute
        ));
        drop(journal);
        let mut journal = EdgeInvocationJournal::open(path).await.unwrap();
        let mut variants = Vec::new();
        let mut changed_runtime = grant.clone();
        changed_runtime
            .runtime_read_paths
            .push("/another/runtime".into());
        variants.push(changed_runtime);
        let mut changed = grant.clone();
        changed.workspace_root.push_str("/other");
        variants.push(changed);
        let mut changed = grant.clone();
        changed.workspace_id = None;
        variants.push(changed);
        let mut changed = grant.clone();
        changed.materialization_id = None;
        variants.push(changed);
        let mut changed = grant.clone();
        changed.execution_binding_generation += 1;
        variants.push(changed);
        let mut changed = grant.clone();
        changed.workspace_write_allowed = true;
        variants.push(changed);
        let mut changed = grant.clone();
        changed.network_allowed = true;
        variants.push(changed);
        for changed in &variants {
            assert!(matches!(
                journal
                    .prepare(
                        &id,
                        &identity,
                        2,
                        "native",
                        &json!({}),
                        None,
                        Some(changed),
                        None
                    )
                    .await,
                Err(JournalError::IdentityConflict { .. })
            ));
        }
        assert!(matches!(
            journal
                .prepare(&id, &identity, 2, "native", &json!({}), None, None, None)
                .await,
            Err(JournalError::IdentityConflict { .. })
        ));
        assert!(matches!(
            journal
                .prepare(
                    &id,
                    &identity,
                    2,
                    "native",
                    &json!({}),
                    None,
                    Some(&grant),
                    None
                )
                .await
                .unwrap(),
            PrepareOutcome::Replay(_)
        ));
    }

    #[tokio::test]
    async fn acknowledged_recovered_entries_stay_removed_after_restart() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("journal.json");
        let mut journal = EdgeInvocationJournal::open(path.clone()).await.unwrap();
        for call in ["recovered-0", "recovered-1"] {
            let identity = identity(call);
            journal
                .prepare(
                    &identity.storage_key(),
                    &identity,
                    1,
                    "bash",
                    &json!({}),
                    None,
                    None,
                    None,
                )
                .await
                .unwrap();
        }
        drop(journal);
        let mut journal = EdgeInvocationJournal::open(path.clone()).await.unwrap();
        let pending = journal.pending_results().unwrap();
        assert_eq!(pending.len(), 2);
        for result in pending {
            assert!(!journal.acknowledge(&result.request_id, 2).await.unwrap());
            assert!(journal.acknowledge(&result.request_id, 1).await.unwrap());
        }
        drop(journal);
        let journal = EdgeInvocationJournal::open(path).await.unwrap();
        assert_eq!(journal.status().records, 0);
        assert!(journal.pending_results().unwrap().is_empty());
    }

    #[tokio::test]
    async fn corrupt_journal_never_silently_resets() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("journal.json");
        tokio::fs::write(&path, b"not-json").await.unwrap();
        assert!(matches!(
            EdgeInvocationJournal::open(path).await.err().unwrap(),
            JournalError::Corrupt { .. }
        ));
    }

    #[tokio::test]
    async fn noncanonical_journal_version_is_rejected_explicitly() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("journal.json");
        tokio::fs::write(
            &path,
            br#"{"contract_version":"edge-invocation-journal-v2","last_sequence":0,"records":{}}"#,
        )
        .await
        .unwrap();
        let error = EdgeInvocationJournal::open(path).await.err().unwrap();
        assert!(matches!(error, JournalError::Corrupt { .. }));
        assert!(error.to_string().contains("unsupported contract version"));
    }

    #[tokio::test]
    async fn second_process_cannot_open_the_same_journal() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("journal.json");
        let first = EdgeInvocationJournal::open(path.clone()).await.unwrap();
        assert!(matches!(
            EdgeInvocationJournal::open(path.clone())
                .await
                .err()
                .unwrap(),
            JournalError::Io { .. }
        ));
        drop(first);
        EdgeInvocationJournal::open(path).await.unwrap();
    }

    #[test]
    fn admission_rejection_carries_bounded_journal_capacity_evidence() {
        let status = EdgeInvocationJournalStatus {
            records: 1_024,
            running: 7,
            awaiting_ack: 1_014,
            state_bytes: 42,
            wal_entries: 88,
            wal_bytes: 99,
        };
        let result =
            DurableEdgeResult::not_dispatched_rejection("saturated").with_journal_status(&status);
        let journal = &result.tool_result_fields.unwrap()["edgeJournal"];
        assert_eq!(journal["records"], 1_024);
        assert_eq!(journal["running"], 7);
        assert_eq!(journal["awaitingAck"], 1_014);
        assert_eq!(journal["recordCapacity"], MAX_RECORDS);
        assert_eq!(journal["walByteCapacity"], MAX_WAL_BYTES);
    }
}
