//! §5.5 edge callback ledger — single source of truth for keys and consume semantics.
//!
//! HTTP handlers insert; runtime consumers remove entries either by taking the
//! callback payload or by acknowledging its canonical continuation, so each
//! callback is delivered at most once and receipts cannot accumulate forever.

use std::collections::HashMap;
use std::io::{self, BufRead, Write};
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex as StdMutex, Weak};
use std::time::{Duration, Instant};

use astra_services::multi_agent::EdgeDispatchIdentity;
use astra_services::runs::WorkInvocationAttribution;
use serde::Serialize;
use serde::ser::{SerializeMap, SerializeSeq};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
#[cfg(test)]
use uuid::Uuid;

/// Cap in-memory map size. New entries are REJECTED (not evicted) when this
/// limit is reached, unless the durable-fallback path is active. Callers
/// receive `LedgerInsertError::CapacityExceeded`. See
/// `super::edge_callback_handlers::insert_approval_ledger_entry` for details.
pub const LEDGER_MAX_ENTRIES: usize = 4096;

pub const DEFAULT_POLL_INTERVAL_MS: u64 = 50;

/// audit-#6: maximum age for an entry in the §5.5 callback ledger before
/// lazy reclamation removes it. Without this,
/// orphaned tool-result / approval entries (e.g. when a turn aborts after
/// the edge POST landed) accumulate until they fill `LEDGER_MAX_ENTRIES`
/// and force a wholesale eviction.
/// Retain in-flight edge custody for the longest supported long-session tool
/// execution plus its result-settlement grace. This must not expire before the
/// execution deadline propagated to the edge connection pool, otherwise a
/// legitimate late result is rejected after the server has already forgotten
/// its durable waiter.
pub const MAX_LEDGER_ENTRY_AGE: Duration =
    Duration::from_secs(astra_server_types::MAX_EDGE_TOOL_TIMEOUT_SECS)
        .saturating_add(crate::chat_turn_heuristics::PROCESS_ACTION_SETTLEMENT_GRACE)
        .saturating_add(TOOL_RESULT_DELIVERY_GRACE)
        .saturating_add(CANCELLED_CALLBACK_ACK_GRACE);

/// A cancelled tool can finish its local cleanup just before the edge process
/// observes the cancellation and posts its final acknowledgement.  Keep the
/// exact callback custody for this short, terminal-only acknowledgement
/// window.  This is deliberately much shorter than normal ledger retention:
/// it is not another execution lease and never authorizes a completed result.
pub const CANCELLED_CALLBACK_ACK_GRACE: Duration = Duration::from_secs(15);

/// Time after the tool execution deadline in which its result may be delivered.
pub const TOOL_RESULT_DELIVERY_GRACE: Duration = Duration::from_secs(10);

pub const MSG_TOOL_LEDGER_TIMEOUT: &str =
    "timed out waiting for edge POST /tools/result (§5.5 ledger)";

/// Retry backoff configuration for [`take_ledger_entry`].
const BACKOFF_BASE_MS: u64 = 50;
const BACKOFF_CAP_MS: u64 = 2_000;
const BACKOFF_MULTIPLIER: u64 = 2;
const LEDGER_COMPACT_BYTES_THRESHOLD: u64 = 256 * 1024;

/// Compute next poll interval with exponential backoff.
/// Starts at `BACKOFF_BASE_MS`, doubles each retry, caps at `BACKOFF_CAP_MS`.
fn backoff_delay(retry_count: u32) -> Duration {
    let ms = BACKOFF_BASE_MS
        .saturating_mul(BACKOFF_MULTIPLIER.saturating_pow(retry_count))
        .min(BACKOFF_CAP_MS);
    Duration::from_millis(ms)
}

fn sync_parent_dir(dir: &Path) -> io::Result<()> {
    std::fs::File::open(dir)?.sync_all()
}

type CallbackLedger = tokio::sync::Mutex<HashMap<String, Value>>;

struct LedgerExpectation {
    ready: Arc<tokio::sync::Notify>,
    ledger: Weak<CallbackLedger>,
    /// Exact executor selected before the request was exposed. Authentication
    /// proves the user, not which of that user's Edge agents owns this call.
    edge_agent_id: String,
    registered_at: Instant,
    cancelled_at: Option<Instant>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LedgerExpectationError {
    InvalidEdgeAgentId,
    ConflictingExecutorCustody,
    ExpectationRegistryUnavailable,
}

impl std::fmt::Display for LedgerExpectationError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::InvalidEdgeAgentId => "selected edge agent id is invalid",
            Self::ConflictingExecutorCustody => {
                "callback identity is already bound to a different edge agent"
            }
            Self::ExpectationRegistryUnavailable => "callback expectation registry is unavailable",
        })
    }
}

impl std::error::Error for LedgerExpectationError {}

fn valid_edge_agent_custody(edge_agent_id: &str) -> bool {
    !edge_agent_id.is_empty()
        && edge_agent_id.trim() == edge_agent_id
        && edge_agent_id.len() <= 256
        && !edge_agent_id.chars().any(char::is_control)
}

/// Bounded replay evidence. HTTP idempotency uses the digest of an accepted payload.
/// The dispatch record identifies the call that may receive that result.
struct LedgerReplayReceipt {
    ledger: Weak<CallbackLedger>,
    dispatch: Option<RecordedToolDispatch>,
    digest: Option<[u8; 32]>,
    local_result: Option<Arc<[u8]>>,
    recorded_at: Instant,
}

/// Immutable request facts supplied by the guarded dispatch owner.
#[derive(Clone)]
struct RecordedToolDispatch {
    executor: Arc<str>,
    function_digest: [u8; 32],
    admission: Result<WorkInvocationAttribution, Arc<str>>,
}

/// What the ledger can establish about this particular call.
#[derive(Debug, PartialEq, Eq)]
pub enum ToolDispatchReplay {
    Submitted(WorkInvocationAttribution),
    Rejected(Arc<str>),
    Unverified,
}

const LOCAL_TOOL_REPLAY_BYTES: usize = 4096;
/// Process-local projection of a confirmed result whose full payload did not fit.
pub const TOOL_RESULT_SUMMARY: &str = "tool_result_summary";

impl LedgerReplayReceipt {
    fn belongs_to(&self, ledger: &Arc<CallbackLedger>) -> bool {
        self.ledger.as_ptr() == Arc::as_ptr(ledger)
            && self.recorded_at.elapsed() <= MAX_LEDGER_ENTRY_AGE
    }
}

/// Process-local callback expectations, scoped to the exact ledger instance.
/// A key alone is insufficient: tests and embedded servers may host multiple
/// independent AppStates in one process. Weak references prevent a discarded
/// state from authorizing a later ledger that happens to reuse its identity.
fn ledger_expectations() -> &'static StdMutex<HashMap<String, Vec<LedgerExpectation>>> {
    static EXPECTATIONS: std::sync::OnceLock<StdMutex<HashMap<String, Vec<LedgerExpectation>>>> =
        std::sync::OnceLock::new();
    EXPECTATIONS.get_or_init(|| StdMutex::new(HashMap::new()))
}

type LedgerReplayKey = ([u8; 32], usize);

fn ledger_replay_key(ledger: &Arc<CallbackLedger>, key: &str) -> LedgerReplayKey {
    (
        Sha256::digest(key.as_bytes()).into(),
        Arc::as_ptr(ledger) as usize,
    )
}

fn ledger_replays() -> &'static StdMutex<lru::LruCache<LedgerReplayKey, LedgerReplayReceipt>> {
    static REPLAYS: std::sync::OnceLock<
        StdMutex<lru::LruCache<LedgerReplayKey, LedgerReplayReceipt>>,
    > = std::sync::OnceLock::new();
    REPLAYS.get_or_init(|| {
        StdMutex::new(lru::LruCache::new(
            NonZeroUsize::new(LEDGER_MAX_ENTRIES).expect("ledger capacity is nonzero"),
        ))
    })
}

// Match Value equality, including positive and negative floating zero.
struct CallbackDigestValue<'a>(&'a Value, bool);

impl Serialize for CallbackDigestValue<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self.0 {
            Value::Object(object) => {
                let mut map = serializer.serialize_map(None)?;
                for (key, value) in object {
                    if !self.1 || key != "execution_completion" {
                        map.serialize_entry(key, &Self(value, false))?;
                    }
                }
                map.end()
            }
            Value::Array(array) => {
                let mut seq = serializer.serialize_seq(Some(array.len()))?;
                for value in array {
                    seq.serialize_element(&Self(value, false))?;
                }
                seq.end()
            }
            Value::Number(number) if number.is_f64() && number.as_f64() == Some(0.0) => {
                serializer.serialize_f64(0.0)
            }
            value => value.serialize(serializer),
        }
    }
}

fn is_tool_result(value: &Value) -> bool {
    value.get("kind").and_then(Value::as_str) == Some("tool_result")
}

fn callback_digest(value: &Value) -> [u8; 32] {
    let mut digest = Sha256::new();
    serde_json::to_writer(
        &mut digest,
        &CallbackDigestValue(value, is_tool_result(value)),
    )
    .expect("JSON callback and SHA-256 writer serialize infallibly");
    digest.finalize().into()
}

fn update_replay_receipt(
    ledger: &Arc<CallbackLedger>,
    key: &str,
    update: impl FnOnce(&mut LedgerReplayReceipt),
) {
    let key = ledger_replay_key(ledger, key);
    let Ok(mut replays) = ledger_replays().lock() else {
        return;
    };
    while replays.peek_lru().is_some_and(|(_, entry)| {
        entry.ledger.strong_count() == 0 || entry.recorded_at.elapsed() > MAX_LEDGER_ENTRY_AGE
    }) {
        replays.pop_lru();
    }
    if replays
        .peek(&key)
        .is_some_and(|old| !old.belongs_to(ledger))
    {
        replays.pop(&key);
    }
    let receipt = replays.get_or_insert_mut(key, || LedgerReplayReceipt {
        ledger: Arc::downgrade(ledger),
        dispatch: None,
        digest: None,
        local_result: None,
        recorded_at: Instant::now(),
    });
    update(receipt);
}

/// Record the original call once. Neither a callback nor a replay can rebind it.
pub fn remember_tool_dispatch(
    ledger: &Arc<CallbackLedger>,
    key: &str,
    executor: &str,
    call: &Value,
    admission: Result<&WorkInvocationAttribution, &str>,
) {
    let function_digest = callback_digest(&call["function"]);
    let admission = admission.cloned().map_err(|reason| {
        Arc::from(if reason.len() <= LOCAL_TOOL_REPLAY_BYTES {
            reason
        } else {
            "Durable Edge dispatch rejected this tool before execution."
        })
    });
    update_replay_receipt(ledger, key, |receipt| {
        receipt
            .dispatch
            .get_or_insert_with(|| RecordedToolDispatch {
                executor: Arc::from(executor),
                function_digest,
                admission,
            });
    });
}

pub fn has_tool_dispatch_evidence(ledger: &Arc<CallbackLedger>, key: &str) -> bool {
    read_replay_receipt(ledger, ledger_replay_key(ledger, key), |_| Some(())).is_some()
}

/// Canonical provider functions contain the normalized name and arguments.
/// An authenticated callback alone does not bind those inputs to its result.
pub fn tool_dispatch_replay(
    ledger: &Arc<CallbackLedger>,
    key: &str,
    executor: &str,
    call: &Value,
) -> Option<ToolDispatchReplay> {
    let dispatch = read_replay_receipt(ledger, ledger_replay_key(ledger, key), |r| {
        Some(r.dispatch.clone())
    })?;
    Some(match dispatch {
        Some(record)
            if record.executor.as_ref() == executor
                && record.function_digest == callback_digest(&call["function"]) =>
        {
            match record.admission {
                Ok(work) => ToolDispatchReplay::Submitted(work),
                Err(reason) => ToolDispatchReplay::Rejected(reason),
            }
        }
        _ => ToolDispatchReplay::Unverified,
    })
}

fn local_receipt_fields(body: &Value) -> Option<serde_json::Map<String, Value>> {
    let source = body["tool_result_fields"]
        .as_object()
        .or_else(|| body.as_object())?;
    let mut fields = astra_tools::execution_outcome::compact_execution_fields(
        source,
        (LOCAL_TOOL_REPLAY_BYTES / 2) as u64,
    );
    if source.contains_key("recovery_evidence")
        && let Some(mut evidence) =
            astra_tools::execution_outcome::execution_recovery_evidence(Some(source))
    {
        // Action order matters; repeated copies of the same advisory do not.
        let mut seen = std::collections::HashSet::new();
        evidence
            .recovery_actions
            .retain(|action| seen.insert(*action));
        fields.insert(
            "recovery_evidence".into(),
            serde_json::to_value(evidence).ok()?,
        );
    }
    Some(fields)
}

// The existing 4096-entry cache retains at most 16 MiB of callback payloads.
// Execution facts must survive compaction even when optional metadata is large.
fn bounded_local_receipt(entry: &Value) -> Option<Arc<[u8]>> {
    let mut bytes = [0u8; LOCAL_TOOL_REPLAY_BYTES];
    let mut writer = io::Cursor::new(&mut bytes[..]);
    if entry
        .pointer("/body/output")
        .and_then(Value::as_str)
        .is_some_and(|s| s.len() > LOCAL_TOOL_REPLAY_BYTES)
        || serde_json::to_writer(&mut writer, entry).is_err()
    {
        let body = entry.get("body")?;
        let agent = body["edge_agent_id"]
            .as_str()
            .filter(|agent| valid_edge_agent_custody(agent))?;
        let status = body["status"]
            .as_str()
            .filter(|status| status.len() <= 64)?;
        let mut fields = local_receipt_fields(body)?;
        let output = body["output"].as_str().filter(|s| {
            s.len() <= 512 && astra_turn_types::json_serialized_fits(s, 512).unwrap_or(false)
        });
        if output.is_none() {
            fields.insert("output_omitted".into(), Value::Bool(true));
        }
        let mut summary = json!({"kind": TOOL_RESULT_SUMMARY, "body": {"edge_agent_id":agent, "status":status,
            "output":output.unwrap_or("The tool result was confirmed. Its original output exceeded the local replay limit."), "tool_result_fields":fields}});
        if let Some(reference) = entry.get("execution_completion")
            && astra_turn_types::json_serialized_fits(reference, LOCAL_TOOL_REPLAY_BYTES as u64)
                .unwrap_or(false)
        {
            summary["execution_completion"] = reference.clone();
        }
        writer.set_position(0);
        if serde_json::to_writer(&mut writer, &summary).is_err() {
            summary.as_object_mut()?.remove("execution_completion");
            writer.set_position(0);
            serde_json::to_writer(&mut writer, &summary).ok()?;
        }
    }
    let len = writer.position() as usize;
    Some(Arc::from(&bytes[..len]))
}

fn cached_tool_receipt(
    ledger: &Arc<CallbackLedger>,
    key: LedgerReplayKey,
    agent: &str,
) -> Option<Value> {
    let bytes = read_replay_receipt(ledger, key, |r| r.local_result.clone())?;
    let entry: Value = serde_json::from_slice(&bytes).ok()?;
    (entry.pointer("/body/edge_agent_id")?.as_str()? == agent).then_some(entry)
}

/// Retain an accepted callback for idempotent replay. The caller holds the ledger lock.
pub fn remember_acknowledged_ledger_entry(ledger: &Arc<CallbackLedger>, key: &str, value: &Value) {
    record_callback_receipt(ledger, key, value, false);
}

/// Retain a verified receipt without taking custody from its live owner.
pub fn remember_observed_tool_receipt(ledger: &Arc<CallbackLedger>, key: &str, value: &Value) {
    record_callback_receipt(ledger, key, value, true);
}

fn record_callback_receipt(
    ledger: &Arc<CallbackLedger>,
    key: &str,
    value: &Value,
    retain_local: bool,
) {
    let local = (retain_local && is_tool_result(value))
        .then(|| bounded_local_receipt(value))
        .flatten();
    let digest = callback_digest(value);
    update_replay_receipt(ledger, key, |receipt| match receipt.digest {
        None => {
            receipt.digest = Some(digest);
            receipt.local_result = local;
            receipt.recorded_at = Instant::now();
        }
        Some(previous) if previous != digest => {
            tracing::warn!("conflicting callback did not replace its replay receipt");
        }
        Some(_) if local.is_some() => {
            receipt.local_result = local;
        }
        Some(_) => {}
    });
}

pub fn callback_content_eq(left: &Value, right: &Value) -> bool {
    if !is_tool_result(left) || !is_tool_result(right) {
        return left == right;
    }
    match (left.as_object(), right.as_object()) {
        (Some(left), Some(right)) => left
            .iter()
            .filter(|(key, _)| key.as_str() != "execution_completion")
            .eq(right
                .iter()
                .filter(|(key, _)| key.as_str() != "execution_completion")),
        _ => false,
    }
}

pub fn ledger_replay_status(
    ledger: &Arc<CallbackLedger>,
    key: &str,
    value: &Value,
) -> Option<bool> {
    // Hash the callback outside the cache lock.
    let digest = read_replay_receipt(ledger, ledger_replay_key(ledger, key), |r| r.digest)?;
    Some(digest == callback_digest(value))
}

fn read_replay_receipt<T>(
    ledger: &Arc<CallbackLedger>,
    key: LedgerReplayKey,
    read: impl FnOnce(&LedgerReplayReceipt) -> Option<T>,
) -> Option<T> {
    let mut replays = ledger_replays().lock().ok()?;
    let receipt = replays.peek(&key)?;
    if !receipt.belongs_to(ledger) {
        replays.pop(&key);
        return None;
    }
    read(receipt)
}

fn clear_ledger_expectation(ledger: &Arc<CallbackLedger>, key: &str) {
    let ledger = Arc::downgrade(ledger);
    if let Ok(mut expectations) = ledger_expectations().lock() {
        if let Some(ledgers) = expectations.get_mut(key) {
            ledgers.retain(|candidate| {
                candidate.ledger.upgrade().is_some() && !Weak::ptr_eq(&candidate.ledger, &ledger)
            });
            if ledgers.is_empty() {
                expectations.remove(key);
            }
        }
    }
}

fn expire_cancelled_expectation(ledger: Weak<CallbackLedger>, key: String, cancelled_at: Instant) {
    let deadline = tokio::time::Instant::now() + CANCELLED_CALLBACK_ACK_GRACE;
    tokio::spawn(async move {
        tokio::time::sleep_until(deadline).await;
        if let Ok(mut expectations) = ledger_expectations().lock()
            && let Some(candidates) = expectations.get_mut(&key)
        {
            candidates.retain(|candidate| {
                !Weak::ptr_eq(&candidate.ledger, &ledger)
                    || candidate.cancelled_at != Some(cancelled_at)
            });
            if candidates.is_empty() {
                expectations.remove(&key);
            }
        }
    });
}

/// Insertion timestamps used to reclaim stale ledger entries. Entries
/// introduced by other paths are first recorded during a capacity sweep.
fn ledger_timestamps() -> &'static StdMutex<HashMap<String, Instant>> {
    static TIMESTAMPS: std::sync::OnceLock<StdMutex<HashMap<String, Instant>>> =
        std::sync::OnceLock::new();
    TIMESTAMPS.get_or_init(|| StdMutex::new(HashMap::new()))
}

/// Pure helper used by [`sweep_expired_entries_locked`] and the unit tests.
/// Registers any newly-observed keys with `now`, evicts ledger entries
/// whose first-observed timestamp is older than `max_age`, and prunes
/// timestamps for keys that no longer exist in the ledger.
///
/// Returns the number of ledger entries that were evicted.
pub(crate) fn sweep_expired_entries_inner(
    ledger: &mut HashMap<String, Value>,
    timestamps: &mut HashMap<String, Instant>,
    now: Instant,
    max_age: Duration,
) -> usize {
    for k in ledger.keys() {
        timestamps.entry(k.clone()).or_insert(now);
    }
    let expired: Vec<String> = timestamps
        .iter()
        .filter(|(_, t)| now.saturating_duration_since(**t) > max_age)
        .map(|(k, _)| k.clone())
        .collect();
    let mut removed = 0usize;
    for k in &expired {
        if ledger.remove(k).is_some() {
            removed += 1;
        }
        timestamps.remove(k);
    }
    timestamps.retain(|k, _| ledger.contains_key(k));
    removed
}

/// Reclaim expired callback entries when the caller already owns the ledger
/// lock. Callback handlers use this before enforcing capacity so abandoned
/// streams cannot leave the process permanently full when no waiter remains.
pub fn sweep_expired_entries_locked(ledger: &mut HashMap<String, Value>) -> usize {
    let mut ts = match ledger_timestamps().lock() {
        Ok(g) => g,
        Err(poisoned) => poisoned.into_inner(),
    };
    sweep_expired_entries_inner(ledger, &mut ts, Instant::now(), MAX_LEDGER_ENTRY_AGE)
}

/// Returns `true` if any assistant message in `messages` carries a
/// `reasoning_content` field, indicating a thinking-enabled model session.
/// When true, **all** subsequent assistant messages must include the field
/// (even as an empty string) to satisfy the LLM API contract.
pub fn history_has_reasoning(messages: &[Value]) -> bool {
    messages.iter().any(|m| {
        m.get("role").and_then(Value::as_str) == Some("assistant")
            && m.get("reasoning_content").is_some()
    })
}

#[inline]
pub fn tool_callback_key(identity: &EdgeDispatchIdentity) -> String {
    format!(
        "{}:tool:{}:{}:{}:{}",
        identity.user_id,
        identity.session_id,
        identity.run_id,
        identity.turn_chain_id,
        identity.request_id
    )
}

#[inline]
pub fn approval_callback_key(
    user_id: &str,
    session_id: &str,
    run_id: &str,
    request_id: &str,
) -> String {
    format!("{user_id}:approval:{session_id}:{run_id}:{request_id}")
}

#[inline]
pub fn user_prompt_callback_key(
    user_id: &str,
    session_id: &str,
    run_id: &str,
    request_id: &str,
) -> String {
    format!("{user_id}:user_prompt:{session_id}:{run_id}:{request_id}")
}

/// Record metadata when a new entry is inserted into the ledger by
/// HTTP callback handlers. Called from
/// [`super::edge_callback_handlers::insert_ledger_entry`].
pub fn on_ledger_insert(key: &str) {
    // A wake is only a hint. Each waiter still checks its own ledger and executor.
    if let Ok(expectations) = ledger_expectations().lock()
        && let Some(entries) = expectations.get(key)
    {
        for entry in entries {
            entry.ready.notify_waiters();
        }
    }
    if let Ok(mut timestamps) = ledger_timestamps().lock() {
        timestamps
            .entry(key.to_string())
            .or_insert_with(Instant::now);
    }
    // Persist if configured.
    if let Some(p) = ledger_persistence() {
        let _ = p.write_op("insert", key);
    }
}

/// Mark a callback key as expected before its request is exposed to a client.
///
/// This is deliberately separate from event construction: formatting an SSE
/// map must not authorize a callback unless the caller will also consume it.
pub fn expect_ledger_entry(
    ledger: &Arc<tokio::sync::Mutex<HashMap<String, Value>>>,
    key: &str,
    edge_agent_id: &str,
) -> Result<(), LedgerExpectationError> {
    if !valid_edge_agent_custody(edge_agent_id) {
        return Err(LedgerExpectationError::InvalidEdgeAgentId);
    }
    let ledger = Arc::downgrade(ledger);
    {
        let mut expectations = ledger_expectations()
            .lock()
            .map_err(|_| LedgerExpectationError::ExpectationRegistryUnavailable)?;
        let ledgers = expectations.entry(key.to_string()).or_default();
        let now = Instant::now();
        ledgers.retain(|candidate| {
            candidate.ledger.upgrade().is_some()
                && now.saturating_duration_since(candidate.registered_at) <= MAX_LEDGER_ENTRY_AGE
        });
        if let Some(candidate) = ledgers
            .iter_mut()
            .find(|candidate| Weak::ptr_eq(&candidate.ledger, &ledger))
        {
            if candidate.edge_agent_id != edge_agent_id {
                return Err(LedgerExpectationError::ConflictingExecutorCustody);
            }
            candidate.registered_at = now;
            candidate.cancelled_at = None;
        } else {
            ledgers.push(LedgerExpectation {
                ready: Arc::default(),
                ledger,
                edge_agent_id: edge_agent_id.to_string(),
                registered_at: now,
                cancelled_at: None,
            });
        }
    }
    Ok(())
}

/// Withdraw an expectation when its request could not be committed and
/// delivered. Callers must do this before returning an execution error so a
/// request that was never visible cannot authorize a late/spoofed callback.
pub fn cancel_expected_ledger_entry(
    ledger: &Arc<tokio::sync::Mutex<HashMap<String, Value>>>,
    key: &str,
) {
    clear_ledger_expectation(ledger, key);
}

/// Whether this process has an active waiter or an unconsumed entry for `key`.
pub fn ledger_entry_is_expected(
    ledger: &Arc<tokio::sync::Mutex<HashMap<String, Value>>>,
    key: &str,
    edge_agent_id: &str,
) -> bool {
    if !valid_edge_agent_custody(edge_agent_id) {
        return false;
    }
    let ledger = Arc::downgrade(ledger);
    ledger_expectations()
        .lock()
        .map(|mut expectations| {
            let Some(ledgers) = expectations.get_mut(key) else {
                return false;
            };
            let now = Instant::now();
            ledgers.retain(|candidate| {
                candidate.ledger.upgrade().is_some()
                    && now.saturating_duration_since(candidate.registered_at)
                        <= MAX_LEDGER_ENTRY_AGE
            });
            ledgers.iter().any(|candidate| {
                Weak::ptr_eq(&candidate.ledger, &ledger)
                    && candidate.edge_agent_id == edge_agent_id
                    && candidate.cancelled_at.is_none()
            })
        })
        .unwrap_or(false)
}

/// Consume the terminal-only cancellation acknowledgement authority for one
/// exact edge executor.  Callers must additionally require `status=cancelled`
/// before accepting a callback through this route.
pub fn take_cancelled_callback_ack_expectation(
    ledger: &Arc<tokio::sync::Mutex<HashMap<String, Value>>>,
    key: &str,
    edge_agent_id: &str,
) -> bool {
    if !valid_edge_agent_custody(edge_agent_id) {
        return false;
    }
    let weak = Arc::downgrade(ledger);
    let Ok(mut expectations) = ledger_expectations().lock() else {
        return false;
    };
    let now = Instant::now();
    let Some(candidates) = expectations.get_mut(key) else {
        return false;
    };
    candidates.retain(|candidate| {
        candidate.ledger.upgrade().is_some()
            && now.saturating_duration_since(candidate.registered_at) <= MAX_LEDGER_ENTRY_AGE
            && candidate
                .cancelled_at
                .is_none_or(|at| now.saturating_duration_since(at) <= CANCELLED_CALLBACK_ACK_GRACE)
    });
    let Some(index) = candidates.iter().position(|candidate| {
        Weak::ptr_eq(&candidate.ledger, &weak)
            && candidate.edge_agent_id == edge_agent_id
            && candidate.cancelled_at.is_some()
    }) else {
        return false;
    };
    candidates.remove(index);
    if candidates.is_empty() {
        expectations.remove(key);
    }
    true
}

/// ── File-based persistence ──────────────────────────────────────────
///
/// Optional JSONL-based durability for edge callback ledger entries.
/// When configured via [`set_ledger_persistence`], every insert and
/// removal is appended to `edge_ledger.jsonl`. On process restart,
/// [`recover_from_persistence`] replays the journal to restore
/// un-consumed entries.
/// Persistence handle for the edge callback ledger.
#[derive(Debug, Clone)]
pub struct LedgerPersistence {
    dir: PathBuf,
}

impl LedgerPersistence {
    pub fn new(dir: PathBuf) -> Self {
        Self { dir }
    }

    fn file_path(&self) -> PathBuf {
        self.dir.join("edge_ledger.jsonl")
    }

    /// Append an operation line to the JSONL journal.
    fn write_op(&self, op: &str, key: &str) -> io::Result<()> {
        std::fs::create_dir_all(&self.dir)?;
        let path = self.file_path();
        let existed = path.exists();
        let line = serde_json::json!({
            "op": op,
            "key": key,
            "ts_ms": std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64,
        });
        #[cfg(unix)]
        let mut file = {
            use std::os::unix::fs::OpenOptionsExt;
            std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .mode(0o600)
                .open(&path)?
        };
        #[cfg(not(unix))]
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)?;
        writeln!(file, "{line}")?;
        file.sync_data()?;
        drop(file);
        if !existed {
            sync_parent_dir(&self.dir)?;
        }
        self.maybe_compact(op)?;
        Ok(())
    }

    fn maybe_compact(&self, op: &str) -> io::Result<()> {
        if op != "remove" {
            return Ok(());
        }
        let path = self.file_path();
        let len = std::fs::metadata(&path).map(|meta| meta.len()).unwrap_or(0);
        if len < LEDGER_COMPACT_BYTES_THRESHOLD {
            return Ok(());
        }
        let active = self.recover()?;
        self.compact(&active)
    }

    /// Read all insert/remove operations and build a recovered ledger.
    /// Returns the set of keys that were inserted but not yet removed.
    pub fn recover(&self) -> io::Result<Vec<String>> {
        let path = self.file_path();
        if !path.exists() {
            return Ok(Vec::new());
        }
        let file = std::fs::File::open(&path)?;
        let mut active = std::collections::HashSet::new();
        let mut order = Vec::new();
        for line in io::BufReader::new(file).lines() {
            let line = line?;
            if line.trim().is_empty() {
                continue;
            }
            let entry: serde_json::Value = match serde_json::from_str(&line) {
                Ok(entry) => entry,
                Err(error) => {
                    tracing::warn!(
                        error = %error,
                        "skipping malformed edge ledger JSONL line during recovery"
                    );
                    continue;
                }
            };
            let Some(op) = entry.get("op").and_then(|v| v.as_str()) else {
                continue;
            };
            let Some(key) = entry.get("key").and_then(|v| v.as_str()) else {
                continue;
            };
            match op {
                "insert" => {
                    active.insert(key.to_string());
                    order.push(key.to_string());
                }
                "remove" => {
                    active.remove(key);
                }
                _ => {}
            }
        }
        let mut recovered = Vec::with_capacity(active.len());
        let mut seen = std::collections::HashSet::with_capacity(active.len());
        for key in order.into_iter().rev() {
            if active.contains(&key) && seen.insert(key.clone()) {
                recovered.push(key);
            }
        }
        recovered.reverse();
        Ok(recovered)
    }

    /// Compact the journal: rewrite with only active (non-removed) entries.
    pub fn compact(&self, active_keys: &[String]) -> io::Result<()> {
        std::fs::create_dir_all(&self.dir)?;
        let path = self.file_path();
        let tmp = path.with_extension("jsonl.tmp");
        #[cfg(unix)]
        let mut file = {
            use std::os::unix::fs::OpenOptionsExt;
            std::fs::OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .mode(0o600)
                .open(&tmp)?
        };
        #[cfg(not(unix))]
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&tmp)?;
        for key in active_keys {
            let line = serde_json::json!({
                "op": "insert",
                "key": key,
                "ts_ms": std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis() as u64,
            });
            writeln!(file, "{line}")?;
        }
        file.sync_all()?;
        drop(file);
        std::fs::rename(&tmp, &path)?;
        sync_parent_dir(&self.dir)
    }
}

static PERSISTENCE: std::sync::OnceLock<Option<LedgerPersistence>> = std::sync::OnceLock::new();

/// Configure file-based persistence for the ledger.
/// Must be called at most once, before any ledger operations.
pub fn set_ledger_persistence(p: LedgerPersistence) {
    let _ = PERSISTENCE.set(Some(p));
}

fn ledger_persistence() -> Option<&'static LedgerPersistence> {
    PERSISTENCE.get().and_then(|opt| opt.as_ref())
}

/// Remove and return the value for `key`, waiting up to `timeout` with
/// exponential backoff (50ms → 100ms → 200ms → … → cap 2s).
///
/// Expired entries are reclaimed on insertion; the requested key is also
/// checked before delivery so a stale callback cannot be consumed.
pub async fn take_ledger_entry(
    ledger: &Arc<tokio::sync::Mutex<HashMap<String, Value>>>,
    key: &str,
    timeout: Duration,
) -> Option<Value> {
    take_callback_receipt(ledger, key, timeout, None).await
}

/// Only the waiter that registered callback custody can expire it.
#[derive(Clone, Copy)]
pub enum ToolReceiptWait<'a> {
    DispatchOwner(&'a str),
    Observer(&'a str),
}

impl<'a> ToolReceiptWait<'a> {
    pub fn executor(self) -> &'a str {
        match self {
            Self::DispatchOwner(agent) | Self::Observer(agent) => agent,
        }
    }
}

pub(crate) async fn take_callback_receipt(
    ledger: &Arc<CallbackLedger>,
    key: &str,
    timeout: Duration,
    wait: Option<ToolReceiptWait<'_>>,
) -> Option<Value> {
    let tool_executor = wait.map(ToolReceiptWait::executor);
    let started = tokio::time::Instant::now();
    let replay = tool_executor.map(|agent| (ledger_replay_key(ledger, key), agent));
    let ready = ledger_expectations().lock().ok().and_then(|entries| {
        entries
            .get(key)?
            .iter()
            .find(|entry| {
                entry.ledger.as_ptr() == Arc::as_ptr(ledger)
                    && tool_executor.is_none_or(|agent| agent == entry.edge_agent_id)
            })
            .map(|entry| entry.ready.clone())
    });
    let mut retries: u32 = 0;
    loop {
        // Subscribe before checking the ledger. notify_waiters also reaches
        // a Notified created before insertion but not yet polled.
        let notified = ready.as_ref().map(|ready| ready.notified());
        {
            let mut g = ledger.lock().await;
            if let Some(entry) = g.get(key) {
                if let Some(agent) = tool_executor
                    && let Some(owner) =
                        entry.pointer("/body/edge_agent_id").and_then(Value::as_str)
                    && owner != agent
                {
                    return None;
                }
                let mut timestamps = ledger_timestamps()
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let expired = timestamps
                    .get(key)
                    .is_some_and(|created| created.elapsed() > MAX_LEDGER_ENTRY_AGE);
                if !expired && matches!(wait, Some(ToolReceiptWait::Observer(_))) {
                    drop(timestamps);
                    let observed = entry.clone();
                    drop(g);
                    // An HTTP retry can be acknowledged as soon as the accepted
                    // receipt is observed. Its full payload still belongs to the owner.
                    remember_observed_tool_receipt(ledger, key, &observed);
                    return Some(observed);
                }
                timestamps.remove(key);
                drop(timestamps);
                let value = g.remove(key).expect("entry held under the ledger lock");
                if !expired {
                    record_callback_receipt(ledger, key, &value, true);
                    clear_ledger_expectation(ledger, key);
                    if let Some(p) = ledger_persistence() {
                        let _ = p.write_op("remove", key);
                    }
                    return Some(value);
                }
            }
            // Another waiter can consume the callback between polls. Its immutable
            // receipt remains observable without reopening callback custody.
            if let Some((replay_key, agent)) = replay
                && let Some(entry) = cached_tool_receipt(ledger, replay_key, agent)
            {
                return Some(entry);
            }
            let timed_out = started.elapsed() >= timeout;
            if let Some(ToolReceiptWait::Observer(agent)) = wait
                && (timed_out || !ledger_entry_is_expected(ledger, key, agent))
            {
                return None;
            }
            if timed_out {
                // Clear the authorization boundary while holding the ledger
                // lock. A callback handler takes the same lock before checking
                // the expectation, so it cannot enqueue an orphan in the
                // timeout check/return race window.
                // The edge executor commonly learns about the same timeout a
                // fraction later and posts its typed `cancelled` result.  The
                // waiter has already made the timeout authoritative, so do
                // not accept a late completion, but retain one exact
                // cancellation acknowledgement lease.  Clearing custody here
                // used to turn that normal race into a 404 callback failure
                // and an empty CLI envelope.
                let weak = Arc::downgrade(ledger);
                let mut cancelled_at = None;
                if let Ok(mut expectations) = ledger_expectations().lock() {
                    if let Some(candidates) = expectations.get_mut(key) {
                        let now = Instant::now();
                        for candidate in candidates.iter_mut() {
                            if Weak::ptr_eq(&candidate.ledger, &weak)
                                && tool_executor
                                    .is_none_or(|agent| agent == candidate.edge_agent_id)
                                && candidate.cancelled_at.is_none()
                            {
                                candidate.cancelled_at = Some(now);
                                cancelled_at = Some(now);
                            }
                        }
                    }
                }
                if let Some(cancelled_at) = cancelled_at {
                    expire_cancelled_expectation(weak, key.to_owned(), cancelled_at);
                }
                if let Ok(mut ts) = ledger_timestamps().lock() {
                    ts.remove(key);
                }
                return None;
            }
        }
        let delay = backoff_delay(retries);
        retries += 1;
        // Don't sleep beyond the remaining timeout.
        let remaining = timeout.saturating_sub(started.elapsed());
        let delay = delay.min(remaining);
        // Direct ledger writers and custody changes may have no insert hook.
        if let Some(notified) = notified {
            let _ = tokio::time::timeout(delay, notified).await;
        } else {
            tokio::time::sleep(delay).await;
        }
    }
}

/// Close custody and retain the replay digest when another authoritative path
/// supplies the receipt. A verified durable receipt can outlive the local payload.
pub async fn acknowledge_ledger_entry(
    ledger: &Arc<tokio::sync::Mutex<HashMap<String, Value>>>,
    key: &str,
    confirmed: Option<&Value>,
) -> bool {
    let removed = {
        let mut entries = ledger.lock().await;
        let removed = entries.remove(key);
        if let Some(value) = confirmed.or(removed.as_ref()) {
            record_callback_receipt(ledger, key, value, true);
        }
        // Keep expectation teardown under the ledger lock. Callback handlers
        // take the same lock before authorizing an insert, so a late duplicate
        // cannot race this acknowledgement into a new orphan entry.
        clear_ledger_expectation(ledger, key);
        removed.is_some()
    };
    if let Ok(mut timestamps) = ledger_timestamps().lock() {
        timestamps.remove(key);
    }
    if removed && let Some(persistence) = ledger_persistence() {
        let _ = persistence.write_op("remove", key);
    }
    removed
}

pub fn tool_content_from_ledger_entry(entry: &Value) -> String {
    let body = entry.get("body").unwrap_or(entry);
    let status = body
        .get("status")
        .and_then(Value::as_str)
        .unwrap_or("unknown");
    // If `output` is present but NOT a JSON string (e.g. some caller
    // posted `output: {}` or `output: null`), `as_str()` returns None
    // and we'd silently emit an empty body here. Detect that case and
    // fall back to the object's JSON form so the model sees SOMETHING
    // useful instead of `{"status":"completed"}`. Also logs so future
    // regressions of this kind surface in the session's tracing.
    let output = if let Some(s) = body.get("output").and_then(Value::as_str) {
        s.to_string()
    } else if let Some(v) = body.get("output") {
        // Non-string output value — likely a bug in the poster. Log
        // with enough fingerprint to track down the source.
        if !v.is_null() {
            tracing::warn!(
                target: "astra_turn_core::edge_ledger",
                status = %status,
                output_type = %json_type_name(v),
                sample = %truncate_for_log(&v.to_string(), 200),
                "tool_result body.output was not a string — recovering as JSON blob"
            );
            v.to_string()
        } else {
            String::new()
        }
    } else {
        String::new()
    };
    if entry["kind"] == TOOL_RESULT_SUMMARY
        && let Some(fields) = body["tool_result_fields"].as_object()
    {
        // The model receives the same bounded execution facts as the journal,
        // including uncertainty when the original output cannot be recovered.
        let mut facts = fields.clone();
        facts.insert("status".into(), status.into());
        if facts.get("output_omitted").and_then(Value::as_bool) != Some(true) {
            facts.insert("output".into(), output.into());
        }
        return Value::Object(facts).to_string();
    }
    tool_content_from_callback_output(status, output)
}

/// Model-visible callback content. Local and remote audit projections use
/// this same value; transport status is not a second result payload.
pub fn tool_content_from_callback_output(status: &str, output: String) -> String {
    if output.is_empty() {
        serde_json::to_string(&json!({"status": status})).unwrap_or_else(|_| status.to_string())
    } else if status == "completed" || serde_json::from_str::<Value>(&output).is_ok() {
        output
    } else {
        format!("status={status}\n{output}")
    }
}

fn json_type_name(v: &Value) -> &'static str {
    match v {
        Value::Null => "null",
        Value::Bool(_) => "bool",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

fn truncate_for_log(s: &str, max_chars: usize) -> String {
    if s.chars().count() <= max_chars {
        return s.to_string();
    }
    let cut: String = s.chars().take(max_chars).collect();
    format!("{cut}…")
}

pub fn persist_value_for_ledger_tool_result(
    tc: &Value,
    ledger_entry: Option<&Value>,
    timed_out: bool,
) -> Option<Value> {
    let id = tc
        .get("id")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string())?;
    let name = tc
        .get("function")
        .and_then(Value::as_object)
        .and_then(|f| f.get("name"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let result = if timed_out {
        MSG_TOOL_LEDGER_TIMEOUT.to_string()
    } else if let Some(e) = ledger_entry {
        tool_content_from_ledger_entry(e)
    } else {
        "missing tool_call id".to_string()
    };
    Some(json!({
        "tool_call_id": id,
        "name": name,
        "result": result,
    }))
}

pub fn assistant_message_with_tool_calls(tool_calls: &[Value]) -> Value {
    assistant_message_with_tool_calls_and_reasoning(tool_calls, "", false)
}

/// Build an assistant message with tool_calls, optionally including `reasoning_content`.
///
/// When `force_reasoning_field` is true, the field is always present (empty string if
/// `reasoning_content` is blank).  Thinking-enabled models (Claude extended thinking,
/// Kimi-k2.5, DeepSeek-R1, …) require `reasoning_content` on **every** assistant
/// message once thinking mode is active — even when the model produced no reasoning
/// for a particular turn.
pub fn assistant_message_with_tool_calls_and_reasoning(
    tool_calls: &[Value],
    reasoning_content: &str,
    force_reasoning_field: bool,
) -> Value {
    let mut msg = json!({
        "role": "assistant",
        "content": Value::Null,
    });
    if !tool_calls.is_empty() {
        msg["tool_calls"] = Value::Array(tool_calls.to_vec());
    }
    if !reasoning_content.is_empty() {
        msg["reasoning_content"] = Value::String(reasoning_content.to_string());
    } else if force_reasoning_field {
        msg["reasoning_content"] = Value::String(String::new());
    }
    msg
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReasoningReplayPolicy {
    enforce_reasoning_field: bool,
    placeholder: String,
    can_strip_unsigned_reasoning: bool,
}

impl ReasoningReplayPolicy {
    pub fn infer(
        messages: &[Value],
        thinking: &crate::thinking_config::ThinkingConfig,
        provider: &str,
        model: &str,
    ) -> Self {
        let caps = crate::reasoning_capabilities::reasoning_capabilities(provider, model);
        if caps.replay_mode == crate::reasoning_capabilities::ReasoningReplayMode::CapturedExact {
            // Captured history is already the only valid projection. Do not
            // normalize whitespace, insert placeholders, or strip old blocks.
            return Self {
                enforce_reasoning_field: false,
                placeholder: String::new(),
                can_strip_unsigned_reasoning: false,
            };
        }
        let enforce_reasoning_field =
            !matches!(thinking, crate::thinking_config::ThinkingConfig::Off)
                || history_has_reasoning(messages)
                || caps.requires_replay();
        let observed_placeholder = observed_reasoning_placeholder(messages);
        let placeholder = observed_placeholder
            .unwrap_or(caps.reasoning_placeholder)
            .to_string();
        Self {
            enforce_reasoning_field,
            placeholder,
            // `AlwaysReplay` providers (DeepSeek, Kimi, Moonshot) need the
            // reasoning field preserved for API replay. `OnDemand` providers
            // can strip unsigned reasoning to save tokens. Signed providers
            // (Anthropic) have a separate guard in the request builder that
            // omits malformed unsigned blocks.
            // See also: `reasoning_capabilities.rs` (single source of truth).
            can_strip_unsigned_reasoning: !caps.requires_replay(),
        }
    }

    fn placeholder_value(&self) -> Value {
        Value::String(self.placeholder.clone())
    }

    /// Whether `strip_stale_reasoning_with_policy` would be a no-op under
    /// this policy. Hot-path callers (the request-builder send-time guard)
    /// use this to avoid cloning the entire message vector when there is
    /// nothing to repair.
    ///
    /// A policy is a no-op when it does not enforce a reasoning field —
    /// in that case `strip_stale_reasoning_with_policy` returns
    /// immediately. This includes the common case: standard OpenAI /
    /// Anthropic providers, with thinking off, on a history that has not
    /// already accumulated reasoning blocks.
    pub fn is_no_op(&self) -> bool {
        !self.enforce_reasoning_field
    }
}

/// Inspect the message history for an assistant reasoning_content string that
/// is all-whitespace but non-empty.  This is the pattern used by Moonshot
/// (Kimi) to mark a turn where thinking is enabled but the model produced no
/// reasoning — it emits `" "` rather than `""`.  If we observe this pattern,
/// we adopt it as our own placeholder so that replayed messages match what the
/// upstream provider sent.  Falls back to `""` if the history only contains
/// genuinely empty strings, and `None` if no reasoning_content fields exist
/// at all (leaving the choice entirely to [`reasoning_capabilities`]).
fn observed_reasoning_placeholder(messages: &[Value]) -> Option<&str> {
    let mut saw_empty = false;
    for msg in messages {
        if msg.get("role").and_then(Value::as_str) != Some("assistant") {
            continue;
        }
        let Some(reasoning) = msg.get("reasoning_content").and_then(Value::as_str) else {
            continue;
        };
        if reasoning.trim().is_empty() {
            if !reasoning.is_empty() {
                return Some(reasoning);
            }
            saw_empty = true;
        }
    }
    saw_empty.then_some("")
}

fn needs_reasoning_placeholder(msg: &Value, placeholder: &str) -> bool {
    match msg.get("reasoning_content").and_then(Value::as_str) {
        None => true,
        Some(existing) if existing.trim().is_empty() && existing != placeholder => true,
        _ => false,
    }
}

/// Normalize assistant reasoning replay without corrupting provider-required history.
///
/// Thinking-model sessions accumulate large reasoning chains on every assistant
/// message. We still backfill missing placeholder fields for replay validity,
/// but we do NOT rewrite non-empty unsigned reasoning text because several
/// providers require the original content to be echoed verbatim on subsequent
/// rounds.
pub fn strip_stale_reasoning_with_policy(messages: &mut [Value], policy: &ReasoningReplayPolicy) {
    if !policy.enforce_reasoning_field {
        return;
    }
    let placeholder = policy.placeholder_value();
    // Find index of the last assistant message that has non-empty reasoning.
    let last_reasoning_idx = messages
        .iter()
        .enumerate()
        .rev()
        .find(|(_, m)| {
            m.get("role").and_then(Value::as_str) == Some("assistant")
                && m.get("reasoning_content")
                    .and_then(Value::as_str)
                    .is_some_and(|s| !s.is_empty())
        })
        .map(|(i, _)| i);

    let Some(last_idx) = last_reasoning_idx else {
        for msg in messages.iter_mut() {
            if msg.get("role").and_then(Value::as_str) != Some("assistant") {
                continue;
            }
            if needs_reasoning_placeholder(msg, policy.placeholder.as_str()) {
                msg["reasoning_content"] = placeholder.clone();
            }
        }
        return;
    };

    // Thinking is active — every assistant message must keep an explicit
    // `reasoning_content` field (even empty string) or providers such as
    // DeepSeek/Kimi reject the replayed history with HTTP 400.
    // See also `anthropic_message_from_openai` in `llm/client.rs` for the
    // request-builder-side guard that drops unsigned `reasoning_content`
    // when converting to Anthropic protocol (Anthropic requires a
    // `signature` for every `thinking` block).
    for (i, msg) in messages.iter_mut().enumerate() {
        if msg.get("role").and_then(Value::as_str) != Some("assistant") {
            continue;
        }
        // Anthropic-protocol guard: any assistant message carrying a
        // non-empty `reasoning_signature` is replaying a signed thinking
        // block. Stripping the paired `reasoning_content` would invalidate
        // the signature on the next turn. Preserve both fields verbatim
        // and skip this message entirely. See session
        // effccfcd-28d8-41f4-a4b0-ecd0ec503625 t4_r2 for the failure
        // mode (HTTP 400 from deepseek-*-anthropic).
        if msg
            .get("reasoning_signature")
            .and_then(Value::as_str)
            .is_some_and(|s| !s.is_empty())
            || astra_core::model_wire::anthropic::has_replay_blocks(msg)
        {
            continue;
        }
        if i < last_idx {
            if msg
                .get("reasoning_content")
                .and_then(Value::as_str)
                .is_some_and(|s| !s.is_empty())
                && policy.can_strip_unsigned_reasoning
            {
                // Replace with the policy placeholder (keep field for API compat).
                msg["reasoning_content"] = placeholder.clone();
                // Signature is meaningless without reasoning text — and
                // defensively stripped in case an empty signature leaked
                // through. The signed-message guard above already skipped
                // any message with a real signature.
                if let Some(obj) = msg.as_object_mut() {
                    obj.remove("reasoning_signature");
                }
            } else if needs_reasoning_placeholder(msg, policy.placeholder.as_str()) {
                // Assistant message from before thinking was enabled — add the
                // field so replay stays valid after a mid-session switch or a
                // provider that requires explicit reasoning placeholders.
                msg["reasoning_content"] = placeholder.clone();
            }
        } else if needs_reasoning_placeholder(msg, policy.placeholder.as_str()) {
            // Even at or after last_idx, ensure the field exists on assistant
            // messages that replay into a thinking-mode request.
            msg["reasoning_content"] = placeholder.clone();
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn callback_replay_identity_excludes_only_server_completion_provenance() {
        let original =
            serde_json::json!({"kind":"tool_result", "user_id":"owner", "body":{"output":"value"}});
        let mut durable = original.clone();
        durable["execution_completion"] = serde_json::json!({"authority":"edge_dispatch"});
        assert!(super::callback_content_eq(&original, &durable));
        let mut changed = durable.clone();
        changed["body"]["execution_completion"] = serde_json::json!("untrusted");
        assert!(!super::callback_content_eq(&original, &changed));
        changed = durable.clone();
        changed["user_id"] = serde_json::json!("other");
        assert!(!super::callback_content_eq(&original, &changed));
        changed = durable.clone();
        changed["body"]["output"] = serde_json::json!("different");
        assert!(!super::callback_content_eq(&original, &changed));
        let mut approval = original;
        approval["kind"] = serde_json::json!("approval");
        let mut changed_approval = approval.clone();
        changed_approval["execution_completion"] = serde_json::json!({});
        assert!(!super::callback_content_eq(&approval, &changed_approval));
    }
    #[test]
    fn replay_digest_preserves_json_equality_and_custody_fields() {
        let mut left =
            json!({"kind":"tool_result","body":{"nested":[-0.0, "雪".repeat(128 * 1024)]}});
        let mut right = left.clone();
        right["body"]["nested"][0] = json!(0.0);
        right["execution_completion"] = json!({"owner":"server"});
        assert!(callback_content_eq(&left, &right));
        assert_eq!(callback_digest(&left), callback_digest(&right));
        right["body"]["nested"][0] = json!(0);
        assert_ne!(callback_digest(&left), callback_digest(&right));
        left["kind"] = json!("approval");
        right = left.clone();
        right["execution_completion"] = json!({"owner":"server"});
        assert_ne!(callback_digest(&left), callback_digest(&right));
    }

    use super::*;

    use crate::history::{RecoveredEventRow, append_recovered_events};
    use tempfile::tempdir;

    fn test_identity(user_id: &str, request_id: &str) -> EdgeDispatchIdentity {
        EdgeDispatchIdentity::new(user_id, "s1", "run1", "chain1", request_id)
    }

    fn tool_callback_key(user_id: &str, request_id: &str) -> String {
        super::tool_callback_key(&test_identity(user_id, request_id))
    }

    #[test]
    fn callback_keys_match_handler_convention() {
        assert_eq!(tool_callback_key("u42", "r7"), "u42:tool:s1:run1:chain1:r7");
        assert_eq!(
            approval_callback_key("u42", "s1", "run1", "a1"),
            "u42:approval:s1:run1:a1"
        );
    }

    #[test]
    fn callback_keys_partition_user_and_callback_namespaces() {
        let request_id = "same-request";
        let user_a_tool = tool_callback_key("user-a", request_id);
        let user_b_tool = tool_callback_key("user-b", request_id);
        let user_a_approval = approval_callback_key("user-a", "session-a", "run-a", request_id);
        let user_a_prompt = user_prompt_callback_key("user-a", "session-a", "run-a", request_id);

        let keys: std::collections::HashSet<_> = [
            user_a_tool.as_str(),
            user_b_tool.as_str(),
            user_a_approval.as_str(),
            user_a_prompt.as_str(),
        ]
        .into_iter()
        .collect();

        assert_eq!(
            keys.len(),
            4,
            "same request_id must never collide across users or callback namespaces"
        );
        assert_eq!(user_a_tool, "user-a:tool:s1:run1:chain1:same-request");
        assert_eq!(user_b_tool, "user-b:tool:s1:run1:chain1:same-request");
        assert_eq!(
            user_a_approval,
            "user-a:approval:session-a:run-a:same-request"
        );
        assert_eq!(
            user_a_prompt,
            "user-a:user_prompt:session-a:run-a:same-request"
        );
    }

    #[test]
    fn tool_content_prefers_output_on_success_status() {
        let entry = json!({
            "kind": "tool_result",
            "body": {"status": "completed", "output": "hello"}
        });
        assert_eq!(tool_content_from_ledger_entry(&entry), "hello");
    }

    #[test]
    fn tool_content_wraps_non_success_with_status() {
        let entry = json!({
            "body": {"status": "failed", "output": "boom"}
        });
        assert_eq!(
            tool_content_from_ledger_entry(&entry),
            "status=failed\nboom"
        );
    }

    #[test]
    fn tool_content_preserves_structured_terminal_error_without_text_prefix() {
        let entry = json!({
            "body": {
                "status": "cancelled",
                "output": r#"{"status":"cancelled","error_kind":"cancelled","retryable":false}"#
            }
        });
        let content = tool_content_from_ledger_entry(&entry);
        let value: Value = serde_json::from_str(&content).expect("structured cancellation");
        assert_eq!(value["status"], "cancelled");
        assert_eq!(value["error_kind"], "cancelled");
        assert_eq!(value["retryable"], false);
    }

    #[test]
    fn tool_content_reads_handler_shaped_wrapper() {
        let entry = json!({
            "kind": "tool_result",
            "user_id": "u1",
            "edge_id": "e1",
            "body": {"request_id": "c1", "status": "completed", "output": "done"}
        });
        assert_eq!(tool_content_from_ledger_entry(&entry), "done");
    }

    #[test]
    fn tool_content_recovers_non_string_output_instead_of_emitting_empty() {
        // Regression guard: some posters may send `output` as a JSON
        // object or number instead of a string (e.g. the bash tool
        // serializing a structured result body). `as_str()` returns
        // None and the old code silently collapsed to `{"status":"completed"}`
        // — the model then sees the tool as having produced nothing.
        // Recover by stringifying the object so the content is at least
        // readable.
        let entry = json!({
            "kind": "tool_result",
            "body": {"status": "completed", "output": {"stdout": "hello"}}
        });
        let got = tool_content_from_ledger_entry(&entry);
        assert!(
            got.contains("hello"),
            "non-string output must be preserved as JSON, got: {got}"
        );
        assert_ne!(
            got, r#"{"status":"completed"}"#,
            "empty-body fallback would hide real output"
        );
    }

    #[test]
    fn tool_content_null_output_still_reports_status() {
        // JSON null output is explicitly "nothing to say" — keep the
        // historical status-only fallback rather than panicking or
        // emitting the literal string "null".
        let entry = json!({
            "kind": "tool_result",
            "body": {"status": "completed", "output": null}
        });
        assert_eq!(
            tool_content_from_ledger_entry(&entry),
            r#"{"status":"completed"}"#
        );
    }

    #[test]
    fn persist_value_matches_timeout_constant() {
        let tc = json!({"id": "i", "function": {"name": "n", "arguments": "{}"}});
        let v = persist_value_for_ledger_tool_result(&tc, None, true).unwrap();
        assert_eq!(v["result"].as_str().unwrap(), MSG_TOOL_LEDGER_TIMEOUT);
    }

    #[test]
    fn persist_value_rejects_missing_tool_call_identity() {
        let tc = json!({"function": {"name": "n", "arguments": "{}"}});
        assert!(persist_value_for_ledger_tool_result(&tc, None, true).is_none());
    }

    #[test]
    fn remembering_a_dispatch_does_not_acknowledge_or_authorize_its_callback() {
        let ledger = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
        let key = "scoped-dispatch";
        let callback = json!({"kind":"tool_result","body":{"output":"done"}});
        let call = json!({"function":{"name":"read_file","arguments":r#"{"path":"note"}"#}});
        remember_acknowledged_ledger_entry(&ledger, "unbound", &callback);
        assert_eq!(
            tool_dispatch_replay(&ledger, "unbound", "edge-a", &call),
            Some(ToolDispatchReplay::Unverified)
        );
        remember_tool_dispatch(
            &ledger,
            key,
            "edge-a",
            &call,
            Ok(&WorkInvocationAttribution::Unbound),
        );
        assert!(!ledger_entry_is_expected(&ledger, key, "edge-a"));
        assert_eq!(ledger_replay_status(&ledger, key, &callback), None);
        assert_eq!(
            tool_dispatch_replay(&ledger, key, "edge-b", &call),
            Some(ToolDispatchReplay::Unverified)
        );
        remember_acknowledged_ledger_entry(&ledger, key, &callback);
        assert_eq!(ledger_replay_status(&ledger, key, &callback), Some(true));
        assert_eq!(
            tool_dispatch_replay(&ledger, key, "edge-a", &call),
            Some(ToolDispatchReplay::Submitted(
                WorkInvocationAttribution::Unbound
            ))
        );
    }

    #[tokio::test(start_paused = true)]
    async fn matching_waiters_share_one_receipt_without_reopening_custody() {
        let ledger = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
        let key = "shared-write";
        expect_ledger_entry(&ledger, key, "edge-a").unwrap();
        let owner = ToolReceiptWait::DispatchOwner("edge-a");
        let observer = ToolReceiptWait::Observer("edge-a");
        let other = ToolReceiptWait::Observer("edge-b");
        let take = |wait, timeout| take_callback_receipt(&ledger, key, timeout, Some(wait));
        assert!(take(observer, Duration::ZERO).await.is_none());
        assert!(ledger_entry_is_expected(&ledger, key, "edge-a"));
        let expired_key = "expired-original";
        expect_ledger_entry(&ledger, expired_key, "edge-a").unwrap();
        let following = take_callback_receipt(
            &ledger,
            expired_key,
            Duration::from_secs(60),
            Some(observer),
        );
        tokio::pin!(following);
        assert!(futures_util::poll!(&mut following).is_pending());
        take_callback_receipt(&ledger, expired_key, Duration::ZERO, Some(owner)).await;
        assert!(
            tokio::time::timeout(Duration::from_secs(1), following)
                .await
                .unwrap()
                .is_none()
        );
        let first = take(owner, Duration::from_secs(1));
        let second = take(observer, Duration::from_secs(1));
        tokio::pin!(first, second);
        assert!(futures_util::poll!(&mut first).is_pending());
        assert!(futures_util::poll!(&mut second).is_pending());
        let entry = json!({"kind":"tool_result","body":{"edge_agent_id":"edge-a","status":"completed","output":"written once"}});
        ledger.lock().await.insert(key.into(), entry.clone());
        assert!(take(other, Duration::ZERO).await.is_none());
        let before = tokio::time::Instant::now();
        on_ledger_insert(key);
        let (first, second) = tokio::join!(first, second);
        assert_eq!(before.elapsed(), Duration::ZERO);
        assert_eq!(first.as_ref(), Some(&entry));
        assert_eq!(second, first);
        assert!(take(other, Duration::ZERO).await.is_none());
        assert_eq!(take(observer, Duration::ZERO).await, first);
        assert!(!ledger_entry_is_expected(&ledger, key, "edge-a"));
        assert_eq!(ledger_replay_status(&ledger, key, &entry), Some(true));
    }

    #[tokio::test]
    async fn large_local_receipt_replays_its_status_and_acknowledges_only_the_original_body() {
        let ledger = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
        let key = "large-local-result";
        let entry = json!({"kind":"tool_result", "body":{
            "edge_agent_id":"edge-a", "status":"failed", "output":"x".repeat(8192),
            "tool_result_fields":{"execution_fact":"unknown", "side_effects_maybe":true,
                "error_kind":"tool_timeout", "retryable":false, "runtime_environment_advertisement":"y".repeat(8192)}
        }});
        ledger.lock().await.insert(key.into(), entry.clone());
        let observed = take_callback_receipt(
            &ledger,
            key,
            Duration::ZERO,
            Some(ToolReceiptWait::Observer("edge-a")),
        )
        .await;
        assert_eq!(observed.as_ref(), Some(&entry));
        assert_eq!(ledger_replay_status(&ledger, key, &entry), Some(true));
        assert!(ledger.lock().await.contains_key(key));
        assert_eq!(
            take_callback_receipt(
                &ledger,
                key,
                Duration::ZERO,
                Some(ToolReceiptWait::DispatchOwner("edge-a"))
            )
            .await,
            Some(entry.clone())
        );
        let replay = take_callback_receipt(
            &ledger,
            key,
            Duration::ZERO,
            Some(ToolReceiptWait::Observer("edge-a")),
        )
        .await
        .unwrap();
        let call = json!({"id":"write","type":"function","function":{"name":"mcp_mutation","arguments":"{}"}});
        for receipt in [&entry, &replay] {
            let delivery = crate::cloud_tool_delivery::tool_result_from_ledger_entry(
                &call,
                Some(receipt),
                false,
            );
            let result = &delivery.tool_results[0];
            let fields = result.tool_result_fields.as_ref().unwrap();
            assert_eq!(fields["side_effects_maybe"], true);
            assert_eq!(fields["retryable"], false);
            let journal = crate::headless_tool_journal::journal_record_edge_tool_result(
                &crate::sse_stream_host::EdgeToolExecResult {
                    work_attribution: None,
                    execution_completion: result.execution_completion.clone(),
                    request_id: result.tool_call_id.clone(),
                    tool: "mcp_mutation".into(),
                    args: json!({}),
                    output: delivery.raw_tool_output(0).unwrap().into(),
                    tool_result_fields: result.tool_result_fields.clone(),
                    status: result.status.clone(),
                    duration_ms: 1,
                },
            );
            assert!(journal.outcome_is_unknown());
            assert_eq!(journal.error_kind, Some(astra_core::ErrorKind::ToolTimeout));
            assert_eq!(
                journal.recovery_evidence.unwrap().recovery_actions,
                [astra_core::ToolRecoveryAction::ReconcileOutcome]
            );
        }
        let replayed =
            crate::cloud_tool_delivery::tool_result_from_ledger_entry(&call, Some(&replay), false);
        let model: Value =
            serde_json::from_str(replayed.tool_messages[0]["content"].as_str().unwrap()).unwrap();
        assert_eq!(model["execution_fact"], "unknown");
        assert_eq!(model["side_effects_maybe"], true);
        assert_eq!(model["error_kind"], "tool_timeout");
        assert_eq!(model["output_omitted"], true);
        assert!(model.get("runtime_environment_advertisement").is_none());
        assert_eq!(replay["body"]["status"], "failed");
        assert_eq!(
            replay.pointer("/body/tool_result_fields/output_omitted"),
            Some(&json!(true))
        );
        assert!(
            take_callback_receipt(
                &ledger,
                key,
                Duration::ZERO,
                Some(ToolReceiptWait::Observer("edge-b"))
            )
            .await
            .is_none()
        );
        assert_eq!(ledger_replay_status(&ledger, key, &entry), Some(true));
        assert_eq!(ledger_replay_status(&ledger, key, &replay), Some(false));
    }

    #[tokio::test]
    async fn take_ledger_entry_immediate_remove() {
        let ledger = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
        let key = tool_callback_key("u", "1");
        ledger.lock().await.insert(key.clone(), json!({"k": 1}));
        let got = take_ledger_entry(&ledger, &key, Duration::from_secs(1))
            .await
            .unwrap();
        assert_eq!(got["k"], 1);
        assert_eq!(
            ledger_replay_status(&ledger, &key, &json!({"k": 1})),
            Some(true)
        );
        assert_eq!(
            ledger_replay_status(&ledger, &key, &json!({"k": 2})),
            Some(false)
        );
        remember_acknowledged_ledger_entry(&ledger, &key, &json!({"k": 2}));
        assert_eq!(
            ledger_replay_status(&ledger, &key, &json!({"k": 1})),
            Some(true),
            "a conflicting internal result must not replace the first receipt"
        );
        let independent_ledger = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
        assert_eq!(
            ledger_replay_status(&independent_ledger, &key, &json!({"k": 1})),
            None,
            "consumed receipts must not cross independent ledger instances"
        );
        let again = take_ledger_entry(&ledger, &key, Duration::from_millis(80)).await;
        assert!(again.is_none());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "local 1000-session ledger stress test"]
    async fn concurrent_sessions_consume_bounded_replay_receipts() {
        let ledger = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
        let started = Instant::now();
        let mut sessions = tokio::task::JoinSet::new();
        for session in 0..1_000 {
            let ledger = ledger.clone();
            sessions.spawn(async move {
                for tool in 0..6 {
                    let key = format!("stress-{session}-{tool}");
                    let value = json!({"session": session, "tool": tool});
                    ledger.lock().await.insert(key.clone(), value.clone());
                    assert_eq!(
                        take_ledger_entry(&ledger, &key, Duration::ZERO).await,
                        Some(value)
                    );
                }
            });
        }
        tokio::time::timeout(Duration::from_secs(30), async {
            while let Some(session) = sessions.join_next().await {
                session.unwrap();
            }
        })
        .await
        .expect("local ledger stress must finish");
        assert!(ledger.lock().await.is_empty());
        assert!(ledger_replays().lock().unwrap().len() <= LEDGER_MAX_ENTRIES);
        eprintln!(
            "1000 sessions, 6000 local receipts: {:?}",
            started.elapsed()
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "local 1000-session pending-waiter stress test"]
    async fn concurrent_sessions_wait_for_multiple_results() {
        let ledger = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
        let ready = Arc::new(tokio::sync::Barrier::new(6_001));
        let mut waiters = tokio::task::JoinSet::new();
        for session in 0..1_000 {
            for tool in 0..6 {
                let ledger = ledger.clone();
                let ready = ready.clone();
                waiters.spawn(async move {
                    let key = format!("pending-{session}-{tool}");
                    ready.wait().await;
                    assert!(
                        take_ledger_entry(&ledger, &key, Duration::from_secs(15))
                            .await
                            .is_some()
                    );
                });
            }
        }
        ready.wait().await;
        let started = Instant::now();
        tokio::time::sleep(Duration::from_secs(3)).await;
        {
            let mut entries = ledger.lock().await;
            for session in 0..1_000 {
                for tool in 0..6 {
                    entries.insert(format!("pending-{session}-{tool}"), json!({"ok": true}));
                }
            }
        }
        tokio::time::timeout(Duration::from_secs(10), async {
            while let Some(waiter) = waiters.join_next().await {
                waiter.unwrap();
            }
        })
        .await
        .expect("all local pending waiters must consume their results");
        assert!(ledger.lock().await.is_empty());
        eprintln!(
            "1000 sessions, 6000 pending local waiters: {:?}",
            started.elapsed()
        );
    }

    #[tokio::test]
    async fn continuation_acknowledgement_consumes_receipt_and_authorization() {
        let ledger = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
        let key = tool_callback_key("u", "continuation");
        expect_ledger_entry(&ledger, &key, "edge-a").unwrap();
        ledger
            .lock()
            .await
            .insert(key.clone(), json!({"body": {"output": "done"}}));

        assert!(acknowledge_ledger_entry(&ledger, &key, None).await);
        assert!(!ledger.lock().await.contains_key(&key));
        assert!(!ledger_entry_is_expected(&ledger, &key, "edge-a"));
        assert!(!acknowledge_ledger_entry(&ledger, &key, None).await);
    }

    #[tokio::test]
    async fn take_ledger_entry_waits_for_late_insert() {
        let ledger = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
        let key = tool_callback_key("u", "late");
        let l2 = ledger.clone();
        let k2 = key.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(25)).await;
            l2.lock().await.insert(k2, json!("ready"));
        });
        let got = take_ledger_entry(&ledger, &key, Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(got, json!("ready"));
    }

    #[tokio::test]
    async fn take_ledger_entry_times_out_when_never_inserted() {
        let ledger = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
        let key = tool_callback_key("u", "missing");
        let started = Instant::now();
        let got = take_ledger_entry(&ledger, &key, Duration::from_millis(60)).await;
        assert!(got.is_none());
        assert!(started.elapsed() >= Duration::from_millis(50));
    }

    #[tokio::test]
    async fn timeout_retains_only_one_exact_cancelled_callback_acknowledgement() {
        let ledger = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
        let independent_ledger = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
        let key = tool_callback_key("u", &Uuid::now_v7().to_string());

        assert!(!ledger_entry_is_expected(&ledger, &key, "edge-a"));
        expect_ledger_entry(&ledger, &key, "edge-a").unwrap();
        assert!(ledger_entry_is_expected(&ledger, &key, "edge-a"));
        assert!(
            !ledger_entry_is_expected(&independent_ledger, &key, "edge-a"),
            "the same callback key must not cross independent server states"
        );

        assert!(
            take_ledger_entry(&ledger, &key, Duration::ZERO)
                .await
                .is_none()
        );
        assert!(
            !ledger_entry_is_expected(&ledger, &key, "edge-a"),
            "a timed-out waiter must not authorize normal future callbacks"
        );
        assert!(
            take_cancelled_callback_ack_expectation(&ledger, &key, "edge-a"),
            "the exact executor may acknowledge the timeout once"
        );
        assert!(
            !take_cancelled_callback_ack_expectation(&ledger, &key, "edge-a"),
            "the terminal acknowledgement lease is one-shot"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn timed_out_expectations_expire_without_affecting_new_custody() {
        let ledger = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
        let prefix = format!("cancelled-storm-{}", Uuid::now_v7());
        let keys: Vec<_> = (0..1_000).map(|i| format!("{prefix}-{i}")).collect();
        for key in &keys {
            expect_ledger_entry(&ledger, key, "edge-a").unwrap();
            assert!(
                take_ledger_entry(&ledger, key, Duration::ZERO)
                    .await
                    .is_none()
            );
            tokio::task::yield_now().await;
        }
        // A renewed exact owner must not be removed by the old timer.
        expect_ledger_entry(&ledger, &keys[0], "edge-a").unwrap();
        tokio::time::advance(CANCELLED_CALLBACK_ACK_GRACE).await;
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                let remaining = {
                    let expectations = ledger_expectations().lock().unwrap();
                    keys[1..]
                        .iter()
                        .filter(|key| expectations.contains_key(*key))
                        .count()
                };
                if remaining == 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("expired cancellation receipts must be reclaimed");
        let expectations = ledger_expectations().lock().unwrap();
        assert!(expectations.contains_key(&keys[0]));
        assert!(keys[1..].iter().all(|key| !expectations.contains_key(key)));
        drop(expectations);
        assert!(ledger_entry_is_expected(&ledger, &keys[0], "edge-a"));
        cancel_expected_ledger_entry(&ledger, &keys[0]);
    }

    #[test]
    fn custody_retention_covers_the_supported_execution_and_settlement_window() {
        let ledger = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
        let key = tool_callback_key("u", &Uuid::now_v7().to_string());
        expect_ledger_entry(&ledger, &key, "edge-a").unwrap();
        {
            let mut expectations = ledger_expectations().lock().unwrap();
            expectations.get_mut(&key).unwrap()[0].registered_at =
                Instant::now() - Duration::from_secs(1_811);
        }
        assert!(ledger_entry_is_expected(&ledger, &key, "edge-a"));
        {
            let mut expectations = ledger_expectations().lock().unwrap();
            expectations.get_mut(&key).unwrap()[0].registered_at =
                Instant::now() - MAX_LEDGER_ENTRY_AGE - Duration::from_secs(1);
        }
        assert!(!ledger_entry_is_expected(&ledger, &key, "edge-a"));
    }

    #[test]
    fn undelivered_request_withdraws_callback_authority_immediately() {
        let ledger = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
        let key = tool_callback_key("u", &Uuid::now_v7().to_string());

        expect_ledger_entry(&ledger, &key, "edge-a").unwrap();
        assert!(ledger_entry_is_expected(&ledger, &key, "edge-a"));
        cancel_expected_ledger_entry(&ledger, &key);
        assert!(!ledger_entry_is_expected(&ledger, &key, "edge-a"));
    }

    #[test]
    fn callback_expectation_is_bound_to_one_exact_edge_executor() {
        let ledger = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
        let key = tool_callback_key("u", &Uuid::now_v7().to_string());

        expect_ledger_entry(&ledger, &key, "edge-a").unwrap();
        assert!(ledger_entry_is_expected(&ledger, &key, "edge-a"));
        assert!(!ledger_entry_is_expected(&ledger, &key, "edge-b"));
        assert_eq!(
            expect_ledger_entry(&ledger, &key, "edge-b"),
            Err(LedgerExpectationError::ConflictingExecutorCustody)
        );
        assert!(ledger_entry_is_expected(&ledger, &key, "edge-a"));
        assert!(!ledger_entry_is_expected(&ledger, &key, "edge-b"));
    }

    #[test]
    fn assistant_message_with_reasoning_includes_field_when_non_empty() {
        let tc =
            vec![json!({"id":"c1","type":"function","function":{"name":"bash","arguments":"{}"}})];
        let msg = assistant_message_with_tool_calls_and_reasoning(&tc, "I should run bash", false);
        assert_eq!(msg["role"], "assistant");
        assert_eq!(
            msg["reasoning_content"].as_str(),
            Some("I should run bash"),
            "reasoning_content must be present for thinking models"
        );
        assert!(msg["tool_calls"].as_array().unwrap().len() == 1);
    }

    #[test]
    fn assistant_message_with_reasoning_omits_field_when_empty() {
        let tc =
            vec![json!({"id":"c1","type":"function","function":{"name":"bash","arguments":"{}"}})];
        let msg = assistant_message_with_tool_calls_and_reasoning(&tc, "", false);
        assert!(
            msg.get("reasoning_content").is_none(),
            "reasoning_content must NOT be present for non-thinking models"
        );
    }

    #[test]
    fn assistant_message_force_reasoning_includes_empty_string() {
        let tc =
            vec![json!({"id":"c1","type":"function","function":{"name":"bash","arguments":"{}"}})];
        let msg = assistant_message_with_tool_calls_and_reasoning(&tc, "", true);
        assert_eq!(
            msg["reasoning_content"].as_str(),
            Some(""),
            "force_reasoning_field must include empty string for thinking models"
        );
    }

    #[test]
    fn assistant_message_without_reasoning_backward_compat() {
        let tc =
            vec![json!({"id":"c1","type":"function","function":{"name":"bash","arguments":"{}"}})];
        let msg = assistant_message_with_tool_calls(&tc);
        assert!(msg.get("reasoning_content").is_none());
        assert_eq!(msg["role"], "assistant");
    }

    #[test]
    fn assistant_message_omits_empty_tool_calls() {
        let msg = assistant_message_with_tool_calls_and_reasoning(&[], "", false);
        assert!(msg.get("tool_calls").is_none(), "{msg:?}");
    }

    #[test]
    fn history_has_reasoning_detects_thinking_session() {
        let messages = vec![
            json!({"role": "user", "content": "hi"}),
            json!({"role": "assistant", "content": "hello", "reasoning_content": "thinking..."}),
        ];
        assert!(history_has_reasoning(&messages));
    }

    #[test]
    fn history_has_reasoning_false_for_non_thinking_session() {
        let messages = vec![
            json!({"role": "user", "content": "hi"}),
            json!({"role": "assistant", "content": "hello"}),
        ];
        assert!(!history_has_reasoning(&messages));
    }

    // ── strip_stale_reasoning tests ──────────────────────────────────────

    #[test]
    fn strip_stale_reasoning_clears_old_keeps_latest() {
        let mut msgs = vec![
            json!({"role": "user", "content": "q1"}),
            json!({"role": "assistant", "content": null, "reasoning_content": "think1", "tool_calls": []}),
            json!({"role": "tool", "tool_call_id": "t1", "content": "r1"}),
            json!({"role": "user", "content": "q2"}),
            json!({"role": "assistant", "content": null, "reasoning_content": "think2", "tool_calls": []}),
            json!({"role": "tool", "tool_call_id": "t2", "content": "r2"}),
        ];
        let policy = super::ReasoningReplayPolicy::infer(
            &msgs,
            &crate::thinking_config::ThinkingConfig::Off,
            "openai",
            "gpt-4",
        );

        strip_stale_reasoning_with_policy(&mut msgs, &policy);
        // First assistant: reasoning cleared to empty
        assert_eq!(msgs[1]["reasoning_content"].as_str(), Some(""));
        // Second assistant: reasoning preserved
        assert_eq!(msgs[4]["reasoning_content"].as_str(), Some("think2"));
    }

    #[test]
    fn strip_stale_reasoning_noop_without_reasoning() {
        let mut msgs = vec![
            json!({"role": "user", "content": "hi"}),
            json!({"role": "assistant", "content": "hello"}),
        ];
        let original = msgs.clone();
        let policy = super::ReasoningReplayPolicy::infer(
            &msgs,
            &crate::thinking_config::ThinkingConfig::Off,
            "openai",
            "gpt-4",
        );

        strip_stale_reasoning_with_policy(&mut msgs, &policy);
        assert_eq!(msgs, original);
    }

    #[test]
    fn strip_stale_reasoning_noop_single_reasoning() {
        let mut msgs = vec![
            json!({"role": "user", "content": "hi"}),
            json!({"role": "assistant", "reasoning_content": "deep thought", "content": "42"}),
        ];
        let policy = super::ReasoningReplayPolicy::infer(
            &msgs,
            &crate::thinking_config::ThinkingConfig::Off,
            "openai",
            "gpt-4",
        );

        strip_stale_reasoning_with_policy(&mut msgs, &policy);
        assert_eq!(msgs[1]["reasoning_content"].as_str(), Some("deep thought"));
    }

    #[test]
    fn strip_stale_reasoning_preserves_empty_field() {
        let mut msgs = vec![
            json!({"role": "assistant", "reasoning_content": "", "content": "a"}),
            json!({"role": "assistant", "reasoning_content": "real", "content": "b"}),
        ];
        let policy = super::ReasoningReplayPolicy::infer(
            &msgs,
            &crate::thinking_config::ThinkingConfig::Off,
            "openai",
            "gpt-4",
        );

        strip_stale_reasoning_with_policy(&mut msgs, &policy);
        // Already-empty field stays empty (not removed).
        assert_eq!(msgs[0]["reasoning_content"].as_str(), Some(""));
        assert_eq!(msgs[1]["reasoning_content"].as_str(), Some("real"));
    }

    /// Session effccfcd-28d8-41f4-a4b0-ecd0ec503625 t4_r2 regression: older
    /// assistant messages that carry an Anthropic-style `reasoning_signature`
    /// (DeepSeek's `/anthropic` endpoint, real Anthropic thinking, Bedrock
    /// Converse) must keep BOTH `reasoning_content` and `reasoning_signature`
    /// verbatim — the signature is an HMAC over the original text and any
    /// divergence fails the next turn with
    /// `content[].thinking in the thinking mode must be passed back`.
    #[test]
    fn strip_stale_reasoning_preserves_signature_bearing_messages() {
        let mut msgs = vec![
            json!({"role": "user", "content": "q1"}),
            json!({
                "role": "assistant",
                "content": null,
                "reasoning_content": "deep thought 1",
                "reasoning_signature": "sig-abc-123",
                "tool_calls": [
                    {"id":"t1","type":"function","function":{"name":"bash","arguments":"{}"}}
                ]
            }),
            json!({"role": "tool", "tool_call_id": "t1", "content": "r1"}),
            json!({"role": "user", "content": "q2"}),
            json!({
                "role": "assistant",
                "content": null,
                "reasoning_content": "deep thought 2",
                "reasoning_signature": "sig-xyz-456",
                "tool_calls": [
                    {"id":"t2","type":"function","function":{"name":"bash","arguments":"{}"}}
                ]
            }),
            json!({"role": "tool", "tool_call_id": "t2", "content": "r2"}),
        ];
        let policy = super::ReasoningReplayPolicy::infer(
            &msgs,
            &crate::thinking_config::ThinkingConfig::Off,
            "anthropic",
            "deepseek-v4-pro-anthropic",
        );

        strip_stale_reasoning_with_policy(&mut msgs, &policy);
        // Older assistant (idx 1) has a signature — MUST be preserved verbatim,
        // not cleared to empty. That's the effccfcd regression.
        assert_eq!(
            msgs[1]["reasoning_content"].as_str(),
            Some("deep thought 1"),
            "signature-bearing assistant must keep reasoning_content verbatim",
        );
        assert_eq!(
            msgs[1]["reasoning_signature"].as_str(),
            Some("sig-abc-123"),
            "reasoning_signature must survive the strip pass",
        );
        // Latest also keeps its signature + content.
        assert_eq!(
            msgs[4]["reasoning_content"].as_str(),
            Some("deep thought 2")
        );
        assert_eq!(msgs[4]["reasoning_signature"].as_str(), Some("sig-xyz-456"));
    }

    /// Signature-bearing messages are preserved even when the latest
    /// assistant doesn't carry a signature (mid-session shape where only
    /// earlier turns have signed thinking). The per-message signature check
    /// must win over the "strip everything before last_idx" rule.
    #[test]
    fn strip_stale_reasoning_preserves_signed_even_when_latest_is_unsigned() {
        let mut msgs = vec![
            json!({"role": "user", "content": "q1"}),
            json!({
                "role": "assistant",
                "content": null,
                "reasoning_content": "signed thought",
                "reasoning_signature": "sig-keep-me",
                "tool_calls": [
                    {"id":"t1","type":"function","function":{"name":"bash","arguments":"{}"}}
                ]
            }),
            json!({"role": "tool", "tool_call_id": "t1", "content": "r1"}),
            json!({"role": "user", "content": "q2"}),
            json!({
                "role": "assistant",
                "content": null,
                "reasoning_content": "latest unsigned thought",
                "tool_calls": [
                    {"id":"t2","type":"function","function":{"name":"bash","arguments":"{}"}}
                ]
            }),
        ];
        let policy = super::ReasoningReplayPolicy::infer(
            &msgs,
            &crate::thinking_config::ThinkingConfig::Off,
            "anthropic",
            "claude-sonnet-4",
        );

        strip_stale_reasoning_with_policy(&mut msgs, &policy);
        assert_eq!(
            msgs[1]["reasoning_content"].as_str(),
            Some("signed thought")
        );
        assert_eq!(msgs[1]["reasoning_signature"].as_str(), Some("sig-keep-me"));
        assert_eq!(
            msgs[4]["reasoning_content"].as_str(),
            Some("latest unsigned thought")
        );
    }

    /// Mixed history: some older assistants have signatures, some don't.
    /// Only the unsigned older ones should get stripped to empty.
    #[test]
    fn glm_replay_keeps_every_original_byte_without_inventing_missing_history() {
        for thinking in [
            crate::thinking_config::ThinkingConfig::Off,
            crate::thinking_config::ThinkingConfig::Adaptive {
                effort: crate::thinking_config::ThinkingEffort::Low,
            },
            crate::thinking_config::ThinkingConfig::Adaptive {
                effort: crate::thinking_config::ThinkingEffort::Max,
            },
        ] {
            let original = vec![
                serde_json::json!({"role":"user", "content":"request"}),
                serde_json::json!({"role":"assistant", "reasoning_content":" first\n\t", "reasoning_signature":"captured-signature", "tool_calls":[{"id":"call-1","type":"function","function":{"name":"read_file","arguments":"{\"path\":\"a\"}"}}]}),
                serde_json::json!({"role":"tool", "tool_call_id":"call-1", "content":"result"}),
                serde_json::json!({"role":"assistant", "reasoning_content":" ", "content":"space"}),
                serde_json::json!({"role":"assistant", "reasoning_content":"", "content":"empty"}),
                serde_json::json!({"role":"assistant", "content":"not captured"}),
                serde_json::json!({"role":"assistant", "reasoning_content":"second original", "content":"response"}),
            ];
            let policy = ReasoningReplayPolicy::infer(&original, &thinking, "openai", "glm-5.3");
            assert!(policy.is_no_op());
            let mut projected = original.clone();
            strip_stale_reasoning_with_policy(&mut projected, &policy);
            assert_eq!(projected, original);
        }
    }

    #[test]
    fn strip_stale_reasoning_preserves_anthropic_replay_blocks_without_flat_signature() {
        let mut msgs = vec![
            json!({"role": "user", "content": "q1"}),
            json!({
                "role": "assistant",
                "content": "mid",
                "reasoning_content": "t1t2",
                astra_core::model_wire::anthropic::REPLAY_BLOCKS_KEY: [
                    {"type": "thinking", "thinking": "t1", "signature": "sig-a"},
                    {"type": "text", "text": "mid"},
                    {"type": "thinking", "thinking": "t2", "signature": "sig-b"},
                    {"type": "tool_use_ref", "id": "t1"}
                ],
                "tool_calls": [
                    {"id":"t1","type":"function","function":{"name":"bash","arguments":"{}"}}
                ]
            }),
            json!({"role": "tool", "tool_call_id": "t1", "content": "r1"}),
            json!({"role": "user", "content": "q2"}),
            json!({
                "role": "assistant",
                "content": "done",
                "reasoning_content": "latest"
            }),
        ];
        let policy = ReasoningReplayPolicy {
            enforce_reasoning_field: true,
            can_strip_unsigned_reasoning: true,
            placeholder: String::new(),
        };
        strip_stale_reasoning_with_policy(&mut msgs, &policy);
        assert_eq!(msgs[1]["reasoning_content"], "t1t2");
        assert!(
            msgs[1]
                .get(astra_core::model_wire::anthropic::REPLAY_BLOCKS_KEY)
                .is_some()
        );
    }

    #[test]
    fn strip_stale_reasoning_strips_only_unsigned_older_messages() {
        let mut msgs = vec![
            json!({"role": "user", "content": "q1"}),
            json!({
                "role": "assistant",
                "content": null,
                "reasoning_content": "older unsigned",
                "tool_calls": [
                    {"id":"t1","type":"function","function":{"name":"bash","arguments":"{}"}}
                ]
            }),
            json!({"role": "tool", "tool_call_id": "t1", "content": "r1"}),
            json!({"role": "user", "content": "q2"}),
            json!({
                "role": "assistant",
                "content": null,
                "reasoning_content": "older signed",
                "reasoning_signature": "sig-2",
                "tool_calls": [
                    {"id":"t2","type":"function","function":{"name":"bash","arguments":"{}"}}
                ]
            }),
            json!({"role": "tool", "tool_call_id": "t2", "content": "r2"}),
            json!({"role": "user", "content": "q3"}),
            json!({
                "role": "assistant",
                "content": null,
                "reasoning_content": "latest",
                "tool_calls": [
                    {"id":"t3","type":"function","function":{"name":"bash","arguments":"{}"}}
                ]
            }),
        ];
        let policy = super::ReasoningReplayPolicy::infer(
            &msgs,
            &crate::thinking_config::ThinkingConfig::Off,
            "anthropic",
            "claude-sonnet-4",
        );

        strip_stale_reasoning_with_policy(&mut msgs, &policy);
        // Unsigned older → stripped to empty
        assert_eq!(msgs[1]["reasoning_content"].as_str(), Some(""));
        assert!(msgs[1].get("reasoning_signature").is_none());
        // Signed older → kept verbatim
        assert_eq!(msgs[4]["reasoning_content"].as_str(), Some("older signed"));
        assert_eq!(msgs[4]["reasoning_signature"].as_str(), Some("sig-2"));
        // Latest → kept
        assert_eq!(msgs[7]["reasoning_content"].as_str(), Some("latest"));
    }

    #[test]
    fn strip_stale_reasoning_adds_field_to_tool_call_msg_missing_it() {
        // Simulates mid-session model switch: old assistant+tool_calls messages
        // lack reasoning_content, but a later thinking-model message has it.
        let mut msgs = vec![
            json!({"role": "user", "content": "q1"}),
            json!({"role": "assistant", "content": null, "tool_calls": [{"id":"t1","type":"function","function":{"name":"bash","arguments":"{}"}}]}),
            json!({"role": "tool", "tool_call_id": "t1", "content": "ok"}),
            json!({"role": "assistant", "content": "done"}),
            json!({"role": "user", "content": "q2"}),
            json!({"role": "assistant", "content": null, "reasoning_content": "think", "tool_calls": [{"id":"t2","type":"function","function":{"name":"bash","arguments":"{}"}}]}),
            json!({"role": "tool", "tool_call_id": "t2", "content": "ok2"}),
        ];
        let policy = super::ReasoningReplayPolicy::infer(
            &msgs,
            &crate::thinking_config::ThinkingConfig::Off,
            "openai",
            "gpt-4",
        );

        strip_stale_reasoning_with_policy(&mut msgs, &policy);
        // Old assistant+tool_calls at index 1 must now have reasoning_content
        assert_eq!(
            msgs[1]["reasoning_content"].as_str(),
            Some(""),
            "missing reasoning_content must be added as empty string"
        );
        // Latest reasoning preserved
        assert_eq!(msgs[5]["reasoning_content"].as_str(), Some("think"));
    }

    #[test]
    fn strip_stale_reasoning_adds_field_to_plain_assistant_missing_it() {
        let mut msgs = vec![
            json!({"role": "user", "content": "hi"}),
            json!({"role": "assistant", "content": "hello"}),
            json!({"role": "user", "content": "continue"}),
            json!({"role": "assistant", "content": "done", "reasoning_content": "deep thought"}),
        ];

        let policy = super::ReasoningReplayPolicy::infer(
            &msgs,
            &crate::thinking_config::ThinkingConfig::Off,
            "deepseek",
            "deepseek-v4-pro-official",
        );

        strip_stale_reasoning_with_policy(&mut msgs, &policy);

        assert_eq!(
            msgs[1]["reasoning_content"].as_str(),
            Some(""),
            "older plain assistant messages still need explicit reasoning placeholders",
        );
        assert_eq!(msgs[3]["reasoning_content"].as_str(), Some("deep thought"));
    }

    #[test]
    fn strip_stale_reasoning_moonshot_adds_placeholder_to_plain_assistant() {
        let mut msgs = vec![
            json!({"role": "user", "content": "hi"}),
            json!({"role": "assistant", "content": "hello"}),
            json!({"role": "user", "content": "continue"}),
            json!({"role": "assistant", "content": "done", "reasoning_content": "deep thought"}),
        ];

        let policy = super::ReasoningReplayPolicy::infer(
            &msgs,
            &crate::thinking_config::ThinkingConfig::Off,
            "moonshot",
            "kimi-k2.5",
        );

        strip_stale_reasoning_with_policy(&mut msgs, &policy);

        assert_eq!(msgs[1]["reasoning_content"].as_str(), Some(" "));
        assert_eq!(msgs[3]["reasoning_content"].as_str(), Some("deep thought"));
    }

    // ── Thinking-model / Kimi: reasoning_content on every assistant+tool_calls ──

    fn build_mid_switch_session() -> Vec<Value> {
        vec![
            json!({"role": "system", "content": "You are a helpful assistant."}),
            json!({"role": "user", "content": "list files"}),
            json!({
                "role": "assistant",
                "content": null,
                "tool_calls": [{"id": "tc-1", "type": "function", "function": {"name": "bash", "arguments": "{\"cmd\":\"ls\"}"}}]
            }),
            json!({"role": "tool", "tool_call_id": "tc-1", "content": "file1.txt\nfile2.txt"}),
            json!({"role": "assistant", "content": "Here are the files: file1.txt, file2.txt"}),
            json!({"role": "user", "content": "read both files"}),
            json!({
                "role": "assistant",
                "content": null,
                "tool_calls": [
                    {"id": "tc-2a", "type": "function", "function": {"name": "read_file", "arguments": "{\"path\":\"file1.txt\"}"}},
                    {"id": "tc-2b", "type": "function", "function": {"name": "read_file", "arguments": "{\"path\":\"file2.txt\"}"}}
                ]
            }),
            json!({"role": "tool", "tool_call_id": "tc-2a", "content": "contents of file1"}),
            json!({"role": "tool", "tool_call_id": "tc-2b", "content": "contents of file2"}),
            json!({"role": "assistant", "content": "File1 contains... File2 contains..."}),
            json!({"role": "user", "content": "write a new file"}),
            json!({
                "role": "assistant",
                "content": null,
                "tool_calls": [{"id": "tc-3", "type": "function", "function": {"name": "write_file", "arguments": "{\"path\":\"new.txt\",\"content\":\"hello\"}"}}]
            }),
            json!({"role": "tool", "tool_call_id": "tc-3", "content": "ok"}),
            json!({"role": "assistant", "content": "Done, created new.txt"}),
            json!({"role": "user", "content": "refactor the code"}),
            json!({
                "role": "assistant",
                "content": null,
                "reasoning_content": "I need to read the code first, then plan the refactoring.",
                "tool_calls": [{"id": "tc-4", "type": "function", "function": {"name": "read_file", "arguments": "{\"path\":\"main.rs\"}"}}]
            }),
            json!({"role": "tool", "tool_call_id": "tc-4", "content": "fn main() { println!(\"hello\"); }"}),
            json!({
                "role": "assistant",
                "content": null,
                "reasoning_content": "Now I'll write the refactored version.",
                "tool_calls": [{"id": "tc-5", "type": "function", "function": {"name": "write_file", "arguments": "{\"path\":\"main.rs\",\"content\":\"fn main() { greet(); }\"}"}}]
            }),
            json!({"role": "tool", "tool_call_id": "tc-5", "content": "ok"}),
            json!({
                "role": "assistant",
                "content": "Refactored the code.",
                "reasoning_content": "The refactoring is complete."
            }),
        ]
    }

    fn assert_all_assistant_tool_calls_have_reasoning(messages: &[Value]) {
        for (i, msg) in messages.iter().enumerate() {
            if msg.get("role").and_then(Value::as_str) != Some("assistant") {
                continue;
            }
            if msg.get("tool_calls").is_none() {
                continue;
            }
            assert!(
                msg.get("reasoning_content").is_some(),
                "assistant tool_call message at index {i} is missing reasoning_content"
            );
        }
    }

    #[test]
    fn mid_session_switch_to_thinking_model_all_tool_call_msgs_get_reasoning() {
        let mut msgs = build_mid_switch_session();
        let policy = super::ReasoningReplayPolicy::infer(
            &msgs,
            &crate::thinking_config::ThinkingConfig::Off,
            "openai",
            "gpt-4",
        );

        strip_stale_reasoning_with_policy(&mut msgs, &policy);
        assert!(history_has_reasoning(&msgs));
        assert_all_assistant_tool_calls_have_reasoning(&msgs);
    }

    #[test]
    fn mid_session_switch_preserves_latest_reasoning_content() {
        let mut msgs = build_mid_switch_session();
        let policy = super::ReasoningReplayPolicy::infer(
            &msgs,
            &crate::thinking_config::ThinkingConfig::Off,
            "openai",
            "gpt-4",
        );

        strip_stale_reasoning_with_policy(&mut msgs, &policy);
        let last_reasoning = msgs
            .iter()
            .rev()
            .find(|m| {
                m.get("role").and_then(Value::as_str) == Some("assistant")
                    && m.get("reasoning_content")
                        .and_then(Value::as_str)
                        .is_some_and(|s| !s.is_empty())
            })
            .expect("should have at least one message with non-empty reasoning");
        assert!(
            !last_reasoning["reasoning_content"]
                .as_str()
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn old_non_thinking_tool_call_msgs_get_empty_reasoning() {
        let mut msgs = build_mid_switch_session();
        let policy = super::ReasoningReplayPolicy::infer(
            &msgs,
            &crate::thinking_config::ThinkingConfig::Off,
            "openai",
            "gpt-4",
        );

        strip_stale_reasoning_with_policy(&mut msgs, &policy);
        assert_eq!(msgs[2]["reasoning_content"].as_str(), Some(""));
        assert_eq!(msgs[6]["reasoning_content"].as_str(), Some(""));
        assert_eq!(msgs[11]["reasoning_content"].as_str(), Some(""));
    }

    #[test]
    fn recovered_history_with_model_switch_has_reasoning_on_all_tool_call_msgs() {
        let rows = vec![
            RecoveredEventRow {
                event_type: "user_query".into(),
                content: Some("list files".into()),
                metadata: None,
                reasoning_content: None,
            },
            RecoveredEventRow {
                event_type: "tool_call".into(),
                content: Some(
                    r#"{"tool_call_id":"tc-1","name":"bash","arguments":"{\"cmd\":\"ls\"}"}"#.into(),
                ),
                metadata: None,
                reasoning_content: None,
            },
            RecoveredEventRow {
                event_type: "tool_result".into(),
                content: Some(r#"{"result":"file1.txt"}"#.into()),
                metadata: Some(r#"{"tool_call_id":"tc-1","name":"bash"}"#.into()),
                reasoning_content: None,
            },
            RecoveredEventRow {
                event_type: "llm_response".into(),
                content: Some("Here are the files.".into()),
                metadata: None,
                reasoning_content: None,
            },
            RecoveredEventRow {
                event_type: "user_query".into(),
                content: Some("refactor".into()),
                metadata: None,
                reasoning_content: None,
            },
            RecoveredEventRow {
                event_type: "tool_call".into(),
                content: Some(
                    r#"{"tool_call_id":"tc-2","name":"read_file","arguments":"{\"path\":\"main.rs\"}"}"#
                        .into(),
                ),
                metadata: None,
                reasoning_content: Some("Let me read the code first.".into()),
            },
            RecoveredEventRow {
                event_type: "tool_result".into(),
                content: Some(r#"{"result":"fn main() {}"}"#.into()),
                metadata: Some(r#"{"tool_call_id":"tc-2","name":"read_file"}"#.into()),
                reasoning_content: None,
            },
            RecoveredEventRow {
                event_type: "llm_response".into(),
                content: Some("Refactored.".into()),
                metadata: None,
                reasoning_content: Some("Done with refactoring.".into()),
            },
        ];

        let mut history: Vec<Value> = Vec::new();
        append_recovered_events(&mut history, &rows);
        assert_all_assistant_tool_calls_have_reasoning(&history);
    }

    #[test]
    fn full_pipeline_recovery_then_strip_all_tool_call_msgs_valid() {
        let rows = vec![
            RecoveredEventRow {
                event_type: "user_query".into(),
                content: Some("hello".into()),
                metadata: None,
                reasoning_content: None,
            },
            RecoveredEventRow {
                event_type: "tool_call".into(),
                content: Some(r#"{"tool_call_id":"tc-1","name":"bash","arguments":"{}"}"#.into()),
                metadata: None,
                reasoning_content: None,
            },
            RecoveredEventRow {
                event_type: "tool_result".into(),
                content: Some(r#"{"result":"ok"}"#.into()),
                metadata: Some(r#"{"tool_call_id":"tc-1","name":"bash"}"#.into()),
                reasoning_content: None,
            },
            RecoveredEventRow {
                event_type: "llm_response".into(),
                content: Some("done".into()),
                metadata: None,
                reasoning_content: None,
            },
        ];

        let mut history: Vec<Value> = Vec::new();
        append_recovered_events(&mut history, &rows);

        history.push(json!({"role": "user", "content": "now use kimi"}));
        history.push(json!({
            "role": "assistant",
            "content": null,
            "reasoning_content": "I need to search for this.",
            "tool_calls": [{"id": "tc-new", "type": "function", "function": {"name": "bash", "arguments": "{}"}}]
        }));
        history.push(json!({"role": "tool", "tool_call_id": "tc-new", "content": "result"}));

        let policy = super::ReasoningReplayPolicy::infer(
            &history,
            &crate::thinking_config::ThinkingConfig::Off,
            "openai",
            "gpt-4",
        );

        strip_stale_reasoning_with_policy(&mut history, &policy);
        assert_all_assistant_tool_calls_have_reasoning(&history);
    }

    #[test]
    fn pure_non_thinking_session_no_reasoning_added() {
        let mut msgs = vec![
            json!({"role": "user", "content": "hi"}),
            json!({
                "role": "assistant",
                "content": null,
                "tool_calls": [{"id": "tc-1", "type": "function", "function": {"name": "bash", "arguments": "{}"}}]
            }),
            json!({"role": "tool", "tool_call_id": "tc-1", "content": "ok"}),
            json!({"role": "assistant", "content": "done"}),
        ];
        let original = msgs.clone();
        let policy = super::ReasoningReplayPolicy::infer(
            &msgs,
            &crate::thinking_config::ThinkingConfig::Off,
            "openai",
            "gpt-4",
        );

        strip_stale_reasoning_with_policy(&mut msgs, &policy);
        assert_eq!(msgs, original);
    }

    #[test]
    fn last_message_is_thinking_tool_call_still_gets_field() {
        let mut msgs = vec![
            json!({"role": "user", "content": "hi"}),
            json!({
                "role": "assistant",
                "content": null,
                "tool_calls": [{"id": "tc-1", "type": "function", "function": {"name": "bash", "arguments": "{}"}}]
            }),
            json!({"role": "tool", "tool_call_id": "tc-1", "content": "ok"}),
            json!({"role": "assistant", "content": "done"}),
            json!({"role": "user", "content": "more"}),
            json!({
                "role": "assistant",
                "content": null,
                "reasoning_content": "thinking...",
                "tool_calls": [{"id": "tc-2", "type": "function", "function": {"name": "bash", "arguments": "{}"}}]
            }),
        ];
        let policy = super::ReasoningReplayPolicy::infer(
            &msgs,
            &crate::thinking_config::ThinkingConfig::Off,
            "openai",
            "gpt-4",
        );

        strip_stale_reasoning_with_policy(&mut msgs, &policy);
        assert_all_assistant_tool_calls_have_reasoning(&msgs);
        assert_eq!(msgs[1]["reasoning_content"].as_str(), Some(""));
        assert_eq!(msgs[5]["reasoning_content"].as_str(), Some("thinking..."));
    }

    // ── Reasoning replay policy tests ────────────────────────────────────

    #[test]
    fn reasoning_replay_policy_prefers_observed_placeholder_shape() {
        let msgs = vec![
            json!({"role": "assistant", "content": "older", "reasoning_content": "   "}),
            json!({"role": "assistant", "content": "newer", "reasoning_content": "think"}),
        ];

        let policy = super::ReasoningReplayPolicy::infer(
            &msgs,
            &crate::thinking_config::ThinkingConfig::Enabled {
                budget_tokens: 1024,
            },
            "openai",
            "gpt-4",
        );

        assert_eq!(policy.placeholder, "   ");
        // Non-reasoning providers can safely strip unsigned reasoning to save tokens
        assert!(policy.can_strip_unsigned_reasoning);
    }

    #[test]
    fn moonshot_strip_preserves_all_reasoning_content() {
        let mut msgs = vec![
            json!({"role": "user", "content": "q1"}),
            json!({"role": "assistant", "content": null, "reasoning_content": "think1", "tool_calls": [{"id":"t1","type":"function","function":{"name":"bash","arguments":"{}"}}]}),
            json!({"role": "tool", "tool_call_id": "t1", "content": "r1"}),
            json!({"role": "user", "content": "q2"}),
            json!({"role": "assistant", "content": null, "reasoning_content": "think2", "tool_calls": [{"id":"t2","type":"function","function":{"name":"bash","arguments":"{}"}}]}),
            json!({"role": "tool", "tool_call_id": "t2", "content": "r2"}),
        ];
        let policy = super::ReasoningReplayPolicy::infer(
            &msgs,
            &crate::thinking_config::ThinkingConfig::Enabled {
                budget_tokens: 1024,
            },
            "moonshot",
            "kimi-k2.5",
        );
        strip_stale_reasoning_with_policy(&mut msgs, &policy);
        assert_eq!(msgs[1]["reasoning_content"].as_str(), Some("think1"));
        assert_eq!(msgs[4]["reasoning_content"].as_str(), Some("think2"));
    }

    #[test]
    fn moonshot_strip_adds_field_to_missing_tool_call_msgs() {
        // Mid-session switch: old assistant+tool_calls lacks reasoning_content,
        // later thinking-model message has it.
        let mut msgs = vec![
            json!({"role": "user", "content": "q1"}),
            json!({"role": "assistant", "content": null, "tool_calls": [{"id":"t1","type":"function","function":{"name":"bash","arguments":"{}"}}]}),
            json!({"role": "tool", "tool_call_id": "t1", "content": "r1"}),
            json!({"role": "assistant", "content": null, "reasoning_content": "think", "tool_calls": [{"id":"t2","type":"function","function":{"name":"bash","arguments":"{}"}}]}),
            json!({"role": "tool", "tool_call_id": "t2", "content": "r2"}),
        ];
        let policy = super::ReasoningReplayPolicy::infer(
            &msgs,
            &crate::thinking_config::ThinkingConfig::Enabled {
                budget_tokens: 1024,
            },
            "moonshot",
            "kimi-k2.5",
        );
        strip_stale_reasoning_with_policy(&mut msgs, &policy);
        // Old message gets placeholder (no reasoning to preserve).
        assert_eq!(msgs[1]["reasoning_content"].as_str(), Some(" "));
        // Thinking message keeps its content.
        assert_eq!(msgs[3]["reasoning_content"].as_str(), Some("think"));
    }

    #[test]
    fn thinking_policy_without_reasoning_backfills_assistant_messages() {
        let mut msgs = vec![
            json!({"role": "user", "content": "hi"}),
            json!({"role": "assistant", "content": "hello"}),
        ];
        let policy = super::ReasoningReplayPolicy::infer(
            &msgs,
            &crate::thinking_config::ThinkingConfig::Enabled {
                budget_tokens: 1024,
            },
            "deepseek",
            "deepseek-v4-pro-official",
        );
        strip_stale_reasoning_with_policy(&mut msgs, &policy);
        assert_eq!(msgs[1]["reasoning_content"].as_str(), Some(""));
    }

    #[test]
    fn moonshot_full_mid_switch_session_preserves_all() {
        let mut msgs = build_mid_switch_session();
        let policy = super::ReasoningReplayPolicy::infer(
            &msgs,
            &crate::thinking_config::ThinkingConfig::Enabled {
                budget_tokens: 1024,
            },
            "moonshot",
            "kimi-k2.5",
        );
        strip_stale_reasoning_with_policy(&mut msgs, &policy);
        assert_all_assistant_tool_calls_have_reasoning(&msgs);
        // Old non-thinking tool_call messages get space placeholder.
        assert_eq!(msgs[2]["reasoning_content"].as_str(), Some(" "));
        assert_eq!(msgs[6]["reasoning_content"].as_str(), Some(" "));
        assert_eq!(msgs[11]["reasoning_content"].as_str(), Some(" "));
        // The two thinking messages must keep their original content.
        assert_eq!(
            msgs[15]["reasoning_content"].as_str(),
            Some("I need to read the code first, then plan the refactoring.")
        );
        assert_eq!(
            msgs[17]["reasoning_content"].as_str(),
            Some("Now I'll write the refactored version.")
        );
    }

    #[test]
    fn kimi_model_name_triggers_preserve_even_with_other_provider() {
        let mut msgs = vec![
            json!({"role": "user", "content": "q1"}),
            json!({"role": "assistant", "content": null, "reasoning_content": "think1", "tool_calls": [{"id":"t1","type":"function","function":{"name":"bash","arguments":"{}"}}]}),
            json!({"role": "tool", "tool_call_id": "t1", "content": "r1"}),
            json!({"role": "assistant", "content": null, "reasoning_content": "think2", "tool_calls": [{"id":"t2","type":"function","function":{"name":"bash","arguments":"{}"}}]}),
            json!({"role": "tool", "tool_call_id": "t2", "content": "r2"}),
        ];
        let policy = super::ReasoningReplayPolicy::infer(
            &msgs,
            &crate::thinking_config::ThinkingConfig::Enabled {
                budget_tokens: 1024,
            },
            "other",
            "kimi-k2.5",
        );
        strip_stale_reasoning_with_policy(&mut msgs, &policy);
        assert_eq!(msgs[1]["reasoning_content"].as_str(), Some("think1"));
        assert_eq!(msgs[3]["reasoning_content"].as_str(), Some("think2"));
    }

    #[test]
    fn deepseek_full_mid_switch_session_preserves_all_reasoning_content() {
        let mut msgs = build_mid_switch_session();
        let policy = super::ReasoningReplayPolicy::infer(
            &msgs,
            &crate::thinking_config::ThinkingConfig::Enabled {
                budget_tokens: 1024,
            },
            "openai",
            "deepseek-v4-pro-official",
        );
        strip_stale_reasoning_with_policy(&mut msgs, &policy);
        assert_all_assistant_tool_calls_have_reasoning(&msgs);
        assert_eq!(msgs[2]["reasoning_content"].as_str(), Some(""));
        assert_eq!(msgs[6]["reasoning_content"].as_str(), Some(""));
        assert_eq!(msgs[11]["reasoning_content"].as_str(), Some(""));
        assert_eq!(
            msgs[15]["reasoning_content"].as_str(),
            Some("I need to read the code first, then plan the refactoring.")
        );
        assert_eq!(
            msgs[17]["reasoning_content"].as_str(),
            Some("Now I'll write the refactored version.")
        );
    }

    #[test]
    fn reasoning_policy_enforces_for_native_deepseek_even_without_explicit_thinking() {
        let msgs = vec![
            json!({"role": "user", "content": "hi"}),
            json!({"role": "assistant", "content": "hello"}),
        ];
        let policy = super::ReasoningReplayPolicy::infer(
            &msgs,
            &crate::thinking_config::ThinkingConfig::Off,
            "openai",
            "deepseek-v4-pro-official",
        );
        assert!(
            policy.enforce_reasoning_field,
            "native DeepSeek replay must still force explicit reasoning fields",
        );
    }

    #[test]
    fn reasoning_policy_is_no_op_for_plain_openai_without_thinking() {
        // Hot-path contract: hot callers (the send-time request-builder guard)
        // use is_no_op() to skip cloning the message vector. The most common
        // case — standard OpenAI/Anthropic, thinking off, no prior reasoning —
        // must be a no-op so the clone is skipped.
        let msgs = vec![
            json!({"role": "user", "content": "hi"}),
            json!({"role": "assistant", "content": "hello"}),
        ];
        let policy = super::ReasoningReplayPolicy::infer(
            &msgs,
            &crate::thinking_config::ThinkingConfig::Off,
            "openai",
            "gpt-4.1",
        );
        assert!(
            policy.is_no_op(),
            "plain OpenAI without thinking or reasoning history must be a no-op",
        );
    }

    #[test]
    fn reasoning_policy_is_not_no_op_when_replay_required() {
        // Inverse: replay-required providers (DeepSeek native) and active
        // thinking sessions must NOT report no-op, otherwise the send-time
        // guard skips the field-backfill and the API rejects the request.
        let msgs = vec![
            json!({"role": "user", "content": "hi"}),
            json!({"role": "assistant", "content": "hello"}),
        ];
        let native_deepseek = super::ReasoningReplayPolicy::infer(
            &msgs,
            &crate::thinking_config::ThinkingConfig::Off,
            "openai",
            "deepseek-v4-pro-official",
        );
        assert!(
            !native_deepseek.is_no_op(),
            "DeepSeek native replay required"
        );

        let thinking_active = super::ReasoningReplayPolicy::infer(
            &msgs,
            &crate::thinking_config::ThinkingConfig::Enabled {
                budget_tokens: 1024,
            },
            "openai",
            "gpt-4.1",
        );
        assert!(
            !thinking_active.is_no_op(),
            "explicit thinking forces the policy"
        );
    }

    /// Contract: `is_no_op() == true` MUST imply that
    /// `strip_stale_reasoning_with_policy` does not mutate the message
    /// vector.  Hot-path callers (the request-builder send-time guard)
    /// rely on this to skip cloning a multi-MB message vector.  If a
    /// future early-exit branch in the strip function changes the
    /// no-op semantics without updating `is_no_op`, this test fails
    /// before the silent corruption ships.
    #[test]
    fn is_no_op_policy_does_not_mutate_under_diverse_histories() {
        // Each fixture is a representative shape that the strip function
        // could in principle want to touch — assistant messages with
        // reasoning fields, mixed roles, tool calls, signed/unsigned
        // reasoning combinations, empty placeholders, etc.  Any policy
        // that returns `is_no_op()` must leave all of them byte-identical.
        let fixtures: Vec<Vec<Value>> = vec![
            vec![],
            vec![json!({"role": "user", "content": "hi"})],
            vec![
                json!({"role": "user", "content": "hi"}),
                json!({"role": "assistant", "content": "hello"}),
            ],
            vec![
                json!({"role": "user", "content": "hi"}),
                json!({
                    "role": "assistant",
                    "content": "ok",
                    "tool_calls": [{
                        "id": "tc1",
                        "type": "function",
                        "function": {"name": "bash", "arguments": "{}"},
                    }],
                }),
                json!({"role": "tool", "tool_call_id": "tc1", "content": "ran"}),
                json!({"role": "assistant", "content": "done"}),
            ],
            vec![
                json!({"role": "user", "content": "hi"}),
                json!({
                    "role": "assistant",
                    "content": "with reasoning",
                    "reasoning_content": "I should think.",
                    "reasoning_signature": "abc",
                }),
            ],
            vec![
                json!({"role": "system", "content": "be terse"}),
                json!({"role": "user", "content": "hi"}),
                json!({
                    "role": "assistant",
                    "content": "",
                    "reasoning_content": "",
                }),
            ],
        ];

        // Construct a no-op policy from a known-no-op call site (plain
        // OpenAI / GPT-4.1 / thinking off / no reasoning history).  This
        // is the canonical no-op shape.
        for fixture in &fixtures {
            let policy = super::ReasoningReplayPolicy::infer(
                fixture,
                &crate::thinking_config::ThinkingConfig::Off,
                "openai",
                "gpt-4.1",
            );
            // Skip fixtures that happen to push the policy out of no-op
            // (e.g. signed reasoning is observed in history).  We only
            // make claims about the no-op case.
            if !policy.is_no_op() {
                continue;
            }
            let mut copy = fixture.clone();
            strip_stale_reasoning_with_policy(&mut copy, &policy);
            assert_eq!(
                &copy, fixture,
                "is_no_op() == true must imply zero mutation; fixture: {fixture:?}",
            );
        }
    }

    #[test]
    fn reasoning_policy_does_not_force_plain_openai_without_history_or_thinking() {
        let msgs = vec![
            json!({"role": "user", "content": "hi"}),
            json!({"role": "assistant", "content": "hello"}),
        ];
        let policy = super::ReasoningReplayPolicy::infer(
            &msgs,
            &crate::thinking_config::ThinkingConfig::Off,
            "openai",
            "gpt-4.1",
        );
        assert!(
            !policy.enforce_reasoning_field,
            "non-reasoning models should keep the old no-op behavior",
        );
    }

    // ── Phase-R edge ledger contract pins ────────────────────────────────

    /// Destructive-take: two concurrent pollers on the same key — exactly
    /// one gets `Some`, the other gets `None`. Pins the at-most-once
    /// delivery contract at the ledger level (the HTTP handler-side
    /// at-most-once INSERT contract is pinned separately in the runtime
    /// crate's edge_callback handler tests).
    #[tokio::test]
    async fn take_ledger_entry_destructive_exactly_one_poller_wins() {
        let ledger = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
        let key = tool_callback_key("u", "dup");
        ledger
            .lock()
            .await
            .insert(key.clone(), json!({"value": "once"}));

        let l1 = ledger.clone();
        let k1 = key.clone();
        let h1 =
            tokio::spawn(
                async move { take_ledger_entry(&l1, &k1, Duration::from_millis(500)).await },
            );
        let l2 = ledger.clone();
        let k2 = key.clone();
        let h2 =
            tokio::spawn(
                async move { take_ledger_entry(&l2, &k2, Duration::from_millis(500)).await },
            );

        let (a, b) = (h1.await.unwrap(), h2.await.unwrap());
        let some_count = usize::from(a.is_some()) + usize::from(b.is_some());
        assert_eq!(some_count, 1, "exactly one poller must receive the entry");
        let winner = a.or(b).unwrap();
        assert_eq!(winner, json!({"value": "once"}));
        assert!(ledger.lock().await.is_empty(), "entry removed after take");
    }

    /// In-memory only: a "restart" (new HashMap) loses all prior entries.
    /// Pinned explicitly so future refactors toward durable storage have
    /// to update this test and document the contract change.
    #[tokio::test]
    async fn ledger_is_in_memory_only_restart_loses_data() {
        let ledger = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
        let key = tool_callback_key("u", "restart");
        ledger.lock().await.insert(key.clone(), json!({"v": 1}));
        assert_eq!(ledger.lock().await.len(), 1);

        // "Restart": drop the old Arc, spin up a fresh ledger. Any real
        // process restart behaves identically — there is no persistence.
        let fresh: Arc<tokio::sync::Mutex<HashMap<String, Value>>> =
            Arc::new(tokio::sync::Mutex::new(HashMap::new()));
        assert!(
            take_ledger_entry(&fresh, &key, Duration::from_millis(20))
                .await
                .is_none(),
            "fresh ledger must not see the old entry"
        );
    }

    #[test]
    fn ledger_persistence_recover_round_trips_insert_and_remove() {
        let tmp = tempdir().unwrap();
        let persistence = LedgerPersistence::new(tmp.path().to_path_buf());

        persistence.write_op("insert", "k1").unwrap();
        persistence.write_op("insert", "k2").unwrap();
        persistence.write_op("remove", "k1").unwrap();

        assert_eq!(persistence.recover().unwrap(), vec!["k2".to_string()]);
    }

    #[test]
    fn ledger_persistence_compact_rewrites_only_active_keys() {
        let tmp = tempdir().unwrap();
        let persistence = LedgerPersistence::new(tmp.path().to_path_buf());

        persistence.write_op("insert", "stale").unwrap();
        persistence.write_op("insert", "keep").unwrap();
        persistence.compact(&["keep".to_string()]).unwrap();

        let persisted = std::fs::read_to_string(tmp.path().join("edge_ledger.jsonl")).unwrap();
        let lines: Vec<_> = persisted.lines().collect();
        assert_eq!(lines.len(), 1, "compact must rewrite a single active entry");
        assert!(
            lines[0].contains("\"key\":\"keep\""),
            "persisted ledger lines should be plaintext JSONL"
        );
        assert_eq!(persistence.recover().unwrap(), vec!["keep".to_string()]);
    }

    #[test]
    fn ledger_persistence_writes_plaintext_journal_lines() {
        let tmp = tempdir().unwrap();
        let persistence = LedgerPersistence::new(tmp.path().to_path_buf());

        persistence.write_op("insert", "secret-key").unwrap();

        let raw = std::fs::read_to_string(tmp.path().join("edge_ledger.jsonl")).unwrap();
        assert!(
            raw.contains("\"key\":\"secret-key\""),
            "raw persisted ledger should expose plaintext callback keys"
        );
        assert_eq!(
            persistence.recover().unwrap(),
            vec!["secret-key".to_string()]
        );
    }

    #[test]
    fn ledger_persistence_skips_malformed_jsonl_lines() {
        let tmp = tempdir().unwrap();
        let persistence = LedgerPersistence::new(tmp.path().to_path_buf());
        std::fs::write(
            tmp.path().join("edge_ledger.jsonl"),
            "{\"op\":\"insert\",\"key\":\"keep\",\"ts_ms\":1}\nnot-json\n{\"op\":\"remove\",\"key\":\"missing\",\"ts_ms\":2}\n",
        )
        .unwrap();

        assert_eq!(persistence.recover().unwrap(), vec!["keep".to_string()]);
    }

    #[tokio::test(start_paused = true)]
    async fn inserted_receipt_interrupts_capped_backoff_without_waking_unrelated_calls() {
        let ledger = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
        let key = "capped-backoff";
        expect_ledger_entry(&ledger, key, "edge-a").unwrap();
        let wait = take_callback_receipt(
            &ledger,
            key,
            Duration::from_secs(30),
            Some(ToolReceiptWait::DispatchOwner("edge-a")),
        );
        tokio::pin!(wait);
        for retry in 0..6 {
            assert!(futures_util::poll!(&mut wait).is_pending());
            tokio::time::advance(backoff_delay(retry)).await;
        }
        assert!(futures_util::poll!(&mut wait).is_pending());
        let entry = json!({"kind":"tool_result","body":{"edge_agent_id":"edge-a","output":"done"}});
        ledger.lock().await.insert(key.into(), entry.clone());
        on_ledger_insert("unrelated-call");
        assert!(futures_util::poll!(&mut wait).is_pending());
        let start = tokio::time::Instant::now();
        on_ledger_insert(key);
        assert_eq!(wait.await, Some(entry));
        assert_eq!(start.elapsed(), Duration::ZERO);
    }

    /// audit-#6: stale entries (older than [`MAX_LEDGER_ENTRY_AGE`]) must be
    /// reclaimed by the inner sweep helper.
    #[test]
    fn sweep_expired_entries_inner_evicts_old_keys() {
        let mut ledger: HashMap<String, Value> = HashMap::new();
        let mut ts: HashMap<String, Instant> = HashMap::new();
        let now = Instant::now();
        let max_age = Duration::from_secs(60);

        ledger.insert("fresh".into(), json!(1));
        ledger.insert("stale".into(), json!(2));
        // Backdate the "stale" key by an hour; "fresh" is unseen and will
        // be registered with `now` during the sweep.
        ts.insert("stale".into(), now - Duration::from_secs(3600));

        let removed = sweep_expired_entries_inner(&mut ledger, &mut ts, now, max_age);
        assert_eq!(removed, 1, "only the stale entry should be evicted");
        assert!(!ledger.contains_key("stale"));
        assert!(ledger.contains_key("fresh"));
        assert_eq!(ts.get("fresh"), Some(&now));
        assert!(!ts.contains_key("stale"));
    }

    #[test]
    fn sweep_expired_entries_inner_preserves_unexpired_observed_keys() {
        let mut ledger: HashMap<String, Value> = HashMap::new();
        let mut ts: HashMap<String, Instant> = HashMap::new();
        let now = Instant::now();
        let max_age = Duration::from_secs(60);

        ledger.insert("old-but-valid".into(), json!({"v": 1}));
        ledger.insert("brand-new".into(), json!({"v": 2}));
        ts.insert("old-but-valid".into(), now - Duration::from_secs(59));

        let removed = sweep_expired_entries_inner(&mut ledger, &mut ts, now, max_age);

        assert_eq!(removed, 0);
        assert_eq!(ledger.len(), 2);
        assert!(ledger.contains_key("old-but-valid"));
        assert!(ledger.contains_key("brand-new"));
        assert_eq!(
            ts.get("old-but-valid"),
            Some(&(now - Duration::from_secs(59)))
        );
        assert_eq!(ts.get("brand-new"), Some(&now));
    }

    /// audit-#6: the timestamps side-table must not retain entries for keys
    /// that are no longer in the ledger (e.g. a successful take).
    #[test]
    fn sweep_expired_entries_inner_prunes_orphan_timestamps() {
        let mut ledger: HashMap<String, Value> = HashMap::new();
        let mut ts: HashMap<String, Instant> = HashMap::new();
        let now = Instant::now();
        ts.insert("orphan".into(), now);

        let removed = sweep_expired_entries_inner(&mut ledger, &mut ts, now, MAX_LEDGER_ENTRY_AGE);
        assert_eq!(removed, 0);
        assert!(ts.is_empty(), "orphan timestamps must be pruned");
    }

    #[tokio::test]
    async fn take_ledger_entry_does_not_deliver_an_expired_callback() {
        let ledger: Arc<tokio::sync::Mutex<HashMap<String, Value>>> =
            Arc::new(tokio::sync::Mutex::new(HashMap::new()));
        let key = format!("expired-{}", Uuid::new_v4());
        ledger.lock().await.insert(key.clone(), json!(1));
        ledger_timestamps().lock().unwrap().insert(
            key.clone(),
            Instant::now() - MAX_LEDGER_ENTRY_AGE - Duration::from_secs(1),
        );
        assert!(
            take_ledger_entry(&ledger, &key, Duration::ZERO)
                .await
                .is_none()
        );
        assert!(ledger.lock().await.is_empty());
        assert!(!ledger_timestamps().lock().unwrap().contains_key(&key));
    }
}
