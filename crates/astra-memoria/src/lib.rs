//! Canonical Memoria boundary shared by CLI, edge, and server runtimes.
//!
//! Transports implement [`MemoriaPort`]. Prompt-facing tool gateways adapt
//! cognitive verbs to a port or HTTP protocol, but do not own a second memory
//! model. Ephemeral attention, surfaced-memory observation, and recall
//! attribution live in one session-keyed runtime state so every deployment
//! shape observes the same semantics. Prompt assembly owns per-payload
//! deduplication; this state never suppresses an explicit memory read.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock, RwLock};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use serde_json::Value;

mod inline;
pub use inline::{InlineMemory, InlineMemoryReply, InlineMemoryRequest};

/// Maximum semantic results exposed by a strict recall.
pub const MAX_STRICT_RECALL_RESULTS: usize = 100;
/// Maximum working-memory rows read for strict recall reconciliation.
pub const MAX_STRICT_RECALL_WORKING_ITEMS: usize = 50;
const MAX_RECALL_NOTICE_ID_BYTES: usize = 256;

/// Memoria's retrieve and search APIs do not support confidence filtering.
pub fn validate_recall_filters(request: &Value) -> Result<(), &'static str> {
    if request
        .get("min_confidence")
        .is_some_and(|value| !value.is_null())
    {
        Err(
            "Memory recall does not support min_confidence; omit it and assess the returned evidence.",
        )
    } else {
        Ok(())
    }
}

/// Per-operation authority resolved by the composition-owned memory port.
///
/// The credential is intentionally short-lived at the call site: user-scoped
/// implementations resolve it again for every operation so revocation and
/// consent changes take effect without rebuilding the agent runtime.
#[derive(Clone)]
pub struct MemoriaToolTransport {
    pub base_url: String,
    pub credential: String,
    pub owner_user_id: String,
    /// Authenticate a deployment master secret through Memoria's attenuated
    /// owner-only scheme instead of unrestricted Bearer master authority.
    pub owner_scoped_master: bool,
    /// Serve requests in process instead of over HTTP. Send every request
    /// through [`MemoriaToolTransport::send`] so this choice always applies.
    pub inline: Option<Arc<dyn InlineMemory>>,
}

impl MemoriaToolTransport {
    pub fn authorization_header(&self) -> String {
        let scheme = if self.owner_scoped_master {
            "Memoria-Owner"
        } else {
            "Bearer"
        };
        format!("{scheme} {}", self.credential)
    }
}

/// Canonical owner + session boundary for session-scoped memory operations.
///
/// `user_id` and `session_id` are distinct identities. A transport may derive
/// the owner from authentication, but it must never replace the durable
/// session id with that owner id. Keeping the pair typed makes that invariant
/// explicit at CLI, edge, and server boundaries.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryScope {
    pub user_id: String,
    pub session_id: String,
}

impl MemoryScope {
    pub fn new(user_id: impl Into<String>, session_id: impl Into<String>) -> Result<Self, String> {
        let user_id = exact_scope_component("user_id", user_id.into())?;
        let session_id = exact_scope_component("session_id", session_id.into())?;
        Ok(Self {
            user_id,
            session_id,
        })
    }
}

/// Per-response authority attestation from the authenticated Astra proxy.
/// Astra identity authorizes the session; Memoria identity owns its records.
/// Never derive this attestation from a backend response or a client request.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MemoryScopeAuthority {
    pub astra_user_id: String,
    pub memoria_owner_id: String,
    pub session_id: String,
}

pub fn attest_strict_recall_payload(
    payload: &mut Value,
    astra_user_id: &str,
    scope: &MemoryScope,
) -> Result<(), String> {
    validate_strict_recall_payload(payload, scope)?;
    exact_scope_component("astra_user_id", astra_user_id.to_string())?;
    if payload.is_array() {
        *payload = serde_json::json!({"memories": payload.take()});
    }
    let object = payload
        .as_object_mut()
        .ok_or("strict recall requires a response envelope")?;
    object.insert(
        "memory_scope".into(),
        serde_json::to_value(MemoryScopeAuthority {
            astra_user_id: astra_user_id.into(),
            memoria_owner_id: scope.user_id.clone(),
            session_id: scope.session_id.clone(),
        })
        .map_err(|error| error.to_string())?,
    );
    Ok(())
}

/// Validate a fresh proxy attestation and all records before admitting any row.
pub fn validate_attested_strict_recall_payload(
    payload: &Value,
    astra_user_id: &str,
    session_id: &str,
) -> Result<(), String> {
    let authority: MemoryScopeAuthority =
        serde_json::from_value(payload.get("memory_scope").cloned().unwrap_or(Value::Null))
            .map_err(|_| {
                "memory_scope_violation: missing or malformed proxy authority".to_string()
            })?;
    if authority.astra_user_id != astra_user_id || authority.session_id != session_id {
        return Err(
            "memory_scope_violation: proxy authority does not match the requested Astra session"
                .into(),
        );
    }
    let scope = MemoryScope::new(authority.memoria_owner_id, authority.session_id)
        .map_err(|error| format!("memory_scope_violation: {error}"))?;
    validate_strict_recall_payload(payload, &scope).map(|_| ())
}

fn exact_scope_component(field: &str, value: String) -> Result<String, String> {
    if value.is_empty() || value.trim() != value || value.chars().any(char::is_control) {
        return Err(format!(
            "memory scope {field} must be a non-empty exact string without surrounding whitespace or control characters"
        ));
    }
    Ok(value)
}

/// Fail-closed validation for a strict session recall response.
///
/// Memoria may return an array or an envelope with a single memory collection.
/// Every item must echo both owner and session identity. A missing identity is
/// treated as a boundary violation rather than as a legacy response: callers
/// cannot safely surface content whose ownership was not proven.
pub fn validate_strict_recall_payload<'a>(
    payload: &'a Value,
    expected: &MemoryScope,
) -> Result<&'a [Value], String> {
    let entries = strict_recall_entries(payload)?;

    for (index, entry) in entries.iter().enumerate() {
        validate_recall_entry_identity(entry, expected, index)?;
    }
    Ok(entries)
}

/// Validate the session half of a strict recall at an edge that does not own
/// the authenticated user id. The server must still call
/// [`validate_strict_recall_payload`] with the full owner/session pair.
pub fn validate_strict_recall_session_payload<'a>(
    payload: &'a Value,
    expected_session_id: &str,
) -> Result<&'a [Value], String> {
    let expected_session_id = exact_scope_component("session_id", expected_session_id.to_string())?;
    let entries = strict_recall_entries(payload)?;
    for (index, entry) in entries.iter().enumerate() {
        let object = entry.as_object().ok_or_else(|| {
            format!("memory_scope_violation: strict recall item {index} is not an object")
        })?;
        if object.get("session_id").and_then(Value::as_str) != Some(expected_session_id.as_str()) {
            let memory_id = object
                .get("memory_id")
                .and_then(Value::as_str)
                .unwrap_or("<missing>");
            return Err(format!(
                "memory_scope_violation: strict recall item {index} ({memory_id}) has invalid session_id"
            ));
        }
    }
    Ok(entries)
}

/// Check each complete page before rows can be replaced, truncated or
/// represented by an omitted ID. Owner and session checks are independent.
pub fn validate_recall_result_filters(
    entries: &[Value],
    subject: Option<&str>,
    memory_types: &[Value],
) -> Result<(), String> {
    if let Some(subject) = subject
        && entries.iter().any(|row| row["subject_id"] != subject)
    {
        return Err(
            "Memory service did not confirm the requested project. No results were selected."
                .into(),
        );
    }
    if !memory_types.is_empty()
        && entries
            .iter()
            .any(|row| !memory_types.contains(&row["memory_type"]))
    {
        return Err(
            "Memory service returned a different type than requested. No results were selected."
                .into(),
        );
    }
    Ok(())
}

/// Merge owner/session-validated `working` memories into a strict recall
/// response without introducing a second memory store. Listed working entries
/// replace semantic results with the same `memory_id` without changing their
/// relevance order. Other working entries fill remaining slots without a
/// relevance score. A bounded notice identifies listed entries which did not
/// fit. A type mismatch invalidates the entire supplemental page.
///
/// Identity validation intentionally remains outside this projection helper:
/// transports must validate the fallback payload against the authenticated
/// [`MemoryScope`] before calling it.
pub fn merge_strict_recall_working_memory(
    payload: &mut Value,
    working_payload: &Value,
    limit: usize,
) -> bool {
    let Some(destination) = strict_recall_entries_mut(payload) else {
        return false;
    };
    // Never let a merge silently pick one of two conflicting ranked rows.
    if validate_memory_rows(destination).is_err() {
        return false;
    }
    let Ok(candidates) = strict_recall_entries(working_payload) else {
        return note_strict_recall_working_unavailable(payload);
    };
    // Both transports request working only, even for an unfiltered ranked
    // query. Check the entire page before selecting rows or exposing IDs.
    if candidates.iter().any(|row| row["memory_type"] != "working") {
        return note_strict_recall_working_unavailable(payload);
    }
    let list_limit = limit.min(MAX_STRICT_RECALL_WORKING_ITEMS);
    let mut more_may_exist = candidates.len() > list_limit
        || match working_payload.get("next_cursor") {
            Some(Value::Null) => false,
            Some(_) => true,
            None => list_limit > 0 && candidates.len() >= list_limit,
        };
    // The backend can return more than requested. Consider the bounded page
    // we actually received; the output itself remains limited by `limit`.
    let candidates = &candidates[..candidates.len().min(MAX_STRICT_RECALL_WORKING_ITEMS)];

    let mut listed = HashMap::new();
    for entry in candidates {
        let Some(id) = entry
            .get("memory_id")
            .and_then(Value::as_str)
            .filter(|id| validate_memory_id(id).is_ok())
        else {
            return note_strict_recall_working_unavailable(payload);
        };
        if !entry
            .get("content")
            .and_then(Value::as_str)
            .is_some_and(|content| !content.trim().is_empty())
        {
            return note_strict_recall_working_unavailable(payload);
        }
        if let Some(previous) = listed.insert(id, entry)
            && previous != entry
        {
            return note_strict_recall_working_unavailable(payload);
        }
    }
    if listed.is_empty() {
        return more_may_exist
            && set_strict_recall_notice(
                payload,
                serde_json::json!({
                    "message": "Current session working-memory results may be incomplete.",
                    "more_working_memories_may_exist": true,
                }),
            );
    }

    let mut ids = HashSet::new();
    let mut merged = Vec::new();
    let mut added = false;
    let mut omitted = Vec::new();
    let mut updated_ranked = false;
    for entry in destination.iter() {
        if merged.len() >= limit {
            break;
        }
        match entry.get("memory_id").and_then(Value::as_str) {
            Some(id) if ids.insert(id) => {
                merged.push(match listed.get(id) {
                    Some(current) => {
                        let (fresh, same) = refreshed_working_memory(entry, current);
                        updated_ranked |= !same;
                        fresh
                    }
                    None => entry.clone(),
                });
            }
            None => merged.push(entry.clone()),
            _ => {}
        }
    }
    for entry in candidates {
        if let Some(id) = entry.get("memory_id").and_then(Value::as_str)
            && listed.contains_key(id)
            && ids.insert(id)
        {
            if merged.len() < limit {
                added = true;
                let mut unranked = entry.clone();
                if let Some(row) = unranked.as_object_mut() {
                    row.insert("retrieval_score".into(), Value::Null);
                }
                merged.push(unranked);
            } else if id.len() <= MAX_RECALL_NOTICE_ID_BYTES {
                omitted.push(id.to_owned());
            } else {
                more_may_exist = true;
            }
        }
    }
    let changed = *destination != merged;
    if changed {
        *destination = merged;
    }
    if !added && omitted.is_empty() && !more_may_exist && !updated_ranked {
        return changed;
    }
    let message = if omitted.is_empty() {
        "Session working memories may be unranked or differ from their ranked versions, and may not match the query."
    } else {
        "Session working memories may be unranked or differ from their ranked versions, and may not match the query. Expand an omitted ID if needed."
    };
    let notice = serde_json::json!({
        "message": message,
        "omitted_ids": omitted,
        "more_working_memories_may_exist": more_may_exist,
    });
    set_strict_recall_notice(payload, notice) || changed
}

fn refreshed_working_memory(ranked: &Value, listed: &Value) -> (Value, bool) {
    let mut current = listed.clone();
    let (Some(old), Some(new)) = (ranked.as_object(), current.as_object_mut()) else {
        return (current, false);
    };
    // A relevance score describes the retrieved version, not a later edit.
    // Preserve it only when the complete stored row is otherwise identical.
    let same = old.get("content").and_then(Value::as_str).is_some()
        && old
            .iter()
            .filter(|(key, _)| *key != "retrieval_score")
            .count()
            == new
                .iter()
                .filter(|(key, _)| *key != "retrieval_score")
                .count()
        && old
            .iter()
            .filter(|(key, _)| *key != "retrieval_score")
            .all(|(key, value)| new.get(key) == Some(value));
    if old.contains_key("retrieval_score") || new.contains_key("retrieval_score") {
        new.insert(
            "retrieval_score".to_string(),
            if same {
                old.get("retrieval_score").cloned().unwrap_or(Value::Null)
            } else {
                Value::Null
            },
        );
    }
    (current, same)
}

/// A refresh can explain changed rankings even when every row was returned.
/// Unknown notices, missing fields and omissions cannot confirm completeness.
pub fn working_recall_incomplete(payload: &Value) -> bool {
    payload
        .get("astra_memory_reconciliation")
        .is_some_and(|notice| {
            notice["more_working_memories_may_exist"] != false
                || notice["omitted_ids"]
                    .as_array()
                    .is_none_or(|ids| !ids.is_empty())
        })
}

/// Report that the optional current-working-memory read did not complete.
/// The ranked response remains usable, but may be stale or incomplete.
pub fn note_strict_recall_working_unavailable(payload: &mut Value) -> bool {
    strict_recall_entries(payload).is_ok()
        && set_strict_recall_notice(
            payload,
            serde_json::json!({
                "message": "Current session working memories could not be checked; ranked results may be stale or incomplete."
            }),
        )
}

fn set_strict_recall_notice(payload: &mut Value, notice: Value) -> bool {
    if payload.is_array() {
        *payload = serde_json::json!({"memories": payload.take()});
    }
    let Some(object) = payload.as_object_mut() else {
        return false;
    };
    if object.get("astra_memory_reconciliation") == Some(&notice) {
        return false;
    }
    object.insert("astra_memory_reconciliation".into(), notice);
    true
}

/// Check before projecting fields or merging rows. A failed envelope or an
/// inactive row cannot supply current evidence, even on HTTP success.
pub fn usable_read(value: &Value) -> bool {
    value.get("error").is_none_or(Value::is_null)
        && value.get("skipped").is_none_or(|v| v == false)
        && value.get("success").is_none_or(|v| v == true)
        && value.get("is_active").is_none_or(|v| v == true)
        && value
            .get("status")
            .is_none_or(|v| matches!(v.as_str(), Some("ok" | "success" | "completed")))
}

pub fn memory_result_id(m: &Value) -> Option<&str> {
    let id = match (m.get("memory_id"), m.get("id")) {
        (Some(primary), Some(alias)) if primary != alias => return None,
        (Some(value), _) | (_, Some(value)) => value.as_str()?,
        _ => return None,
    };
    validate_memory_id(id).ok()?;
    Some(id)
}

/// Validate the complete result before deduplication, previews or user actions.
/// Ranking fields may differ between hits. The same ID must describe one note.
pub fn validate_memory_rows(rows: &[Value]) -> Result<(), &'static str> {
    let mut seen = HashMap::new();
    for row in rows {
        if !usable_read(row) {
            return Err(
                "Memory service returned an inactive or unconfirmed record. Refresh before continuing.",
            );
        }
        let id =
            memory_result_id(row).ok_or("Memory service returned a record without a valid ID.")?;
        let content = row["content"]
            .as_str()
            .filter(|s| !s.trim().is_empty())
            .ok_or("Memory service returned a record without content.")?;
        let note = (content, &row["memory_type"], &row["subject_id"]);
        if rows.len() > 1 && seen.insert(id, note).is_some_and(|prior| prior != note) {
            return Err(
                "Memory service returned conflicting versions of the same record. Refresh before continuing.",
            );
        }
    }
    Ok(())
}

/// Check the response envelope and row status. Session reads must also
/// establish ownership through `validate_strict_recall_payload`.
pub fn strict_recall_entries(payload: &Value) -> Result<&[Value], String> {
    let entries = match payload {
        Value::Array(entries) => Some(entries),
        Value::Object(object) => {
            let mut collections = ["memories", "items", "results"]
                .into_iter()
                .filter_map(|key| object.get(key));
            match (collections.next(), collections.next()) {
                (Some(Value::Array(entries)), None) => Some(entries),
                _ => None,
            }
        }
        _ => None,
    };
    if !usable_read(payload) || entries.is_some_and(|rows| !rows.iter().all(usable_read)) {
        return Err("memory backend returned failed or inactive results".into());
    }
    entries.map(Vec::as_slice).ok_or_else(|| {
        "memory_scope_violation: strict recall response has no single supported memory collection".to_string()
    })
}

/// Select the single supported collection without validating its contents.
pub fn strict_recall_entries_mut(payload: &mut Value) -> Option<&mut Vec<Value>> {
    match payload {
        Value::Array(entries) => Some(entries),
        Value::Object(object) => {
            let mut keys = ["memories", "items", "results"]
                .into_iter()
                .filter(|key| object.contains_key(*key));
            let key = keys.next()?;
            if keys.next().is_some() {
                return None;
            }
            object.get_mut(key).and_then(Value::as_array_mut)
        }
        _ => None,
    }
}

fn validate_recall_entry_identity(
    entry: &Value,
    expected: &MemoryScope,
    index: usize,
) -> Result<(), String> {
    let object = entry.as_object().ok_or_else(|| {
        format!("memory_scope_violation: strict recall item {index} is not an object")
    })?;
    for (field, expected_value) in [
        ("user_id", expected.user_id.as_str()),
        ("session_id", expected.session_id.as_str()),
    ] {
        let actual = object.get(field).and_then(Value::as_str);
        if actual != Some(expected_value) {
            let memory_id = object
                .get("memory_id")
                .and_then(Value::as_str)
                .unwrap_or("<missing>");
            return Err(format!(
                "memory_scope_violation: strict recall item {index} ({memory_id}) has invalid {field}"
            ));
        }
    }
    Ok(())
}

/// Typed equivalent of [`validate_strict_recall_payload`] for runtime ports.
pub fn validate_strict_memories(
    memories: &[MemoriaMemory],
    expected: &MemoryScope,
) -> Result<(), String> {
    for (index, memory) in memories.iter().enumerate() {
        if memory.user_id.as_deref() != Some(expected.user_id.as_str()) {
            return Err(format!(
                "memory_scope_violation: strict recall item {index} ({}) has invalid user_id",
                memory.memory_id
            ));
        }
        if memory.session_id.as_deref() != Some(expected.session_id.as_str()) {
            return Err(format!(
                "memory_scope_violation: strict recall item {index} ({}) has invalid session_id",
                memory.memory_id
            ));
        }
    }
    Ok(())
}

/// Read admission and execution failures, classified at the operation boundary.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MemoriaOperationError {
    Disabled(String),
    AuthorityUnavailable(String),
    Failed(String),
}

impl std::fmt::Display for MemoriaOperationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Disabled(message)
            | Self::AuthorityUnavailable(message)
            | Self::Failed(message) => f.write_str(message),
        }
    }
}

impl std::error::Error for MemoriaOperationError {}

impl From<String> for MemoriaOperationError {
    fn from(message: String) -> Self {
        Self::Failed(message)
    }
}

impl From<&str> for MemoriaOperationError {
    fn from(message: &str) -> Self {
        Self::Failed(message.to_string())
    }
}

/// A successful write must identify the durable memory it created or updated.
/// HTTP success alone does not authorize cleanup or a claim of storage.
pub fn confirmed_memory_id(response: &serde_json::Value) -> Result<String, String> {
    if response
        .get("is_active")
        .is_some_and(|active| active != true)
    {
        return Err("memory backend did not confirm an active record".into());
    }
    memory_result_id(response)
        .filter(|_| response.get("memory_id").is_some())
        .map(str::to_owned)
        .ok_or_else(|| "memory backend did not return a valid memory_id receipt".to_string())
}

/// Validated counts shared by the model receipt and the management API.
#[derive(Serialize)]
pub struct ExactPurgeOutcome {
    pub requested_count: u64,
    pub deleted_count: u64,
    pub unresolved_count: u64,
    pub status: &'static str,
    pub identity_resolution: &'static str,
}

/// Memoria reports counts. The Server also echoes the distinct requested IDs.
/// Never accept a different set just because it has the same size.
pub fn exact_purge_outcome(
    response: &Value,
    ids: &[impl AsRef<str>],
) -> Result<ExactPurgeOutcome, &'static str> {
    if let Some(echo) = response.get("requested_memory_ids") {
        let values = echo
            .as_array()
            .ok_or("memory backend returned invalid purge identities")?;
        let mut expected: HashSet<&str> = ids.iter().map(AsRef::as_ref).collect();
        if values.len() != ids.len()
            || !values
                .iter()
                .all(|id| id.as_str().is_some_and(|id| expected.remove(id)))
        {
            return Err("memory backend returned inconsistent purge identities");
        }
    }
    let requested = ids.len() as u64;
    let deleted = response
        .get("purged")
        .or_else(|| response.get("deleted_count"))
        .and_then(serde_json::Value::as_u64)
        .ok_or("memory backend did not return a confirmed purge count")?;
    let unresolved = requested
        .checked_sub(deleted)
        .ok_or("memory backend returned a purge count larger than the exact request")?;
    let (status, identity_resolution) = if deleted == 0 {
        ("not_found", "none_requested_confirmed")
    } else if unresolved == 0 {
        ("completed", "all_requested_confirmed")
    } else {
        ("partial", "aggregate_count_only")
    };
    if requested == 0
        || response
            .get("skipped")
            .is_some_and(|v| v.as_bool() != Some(false))
        || response.get("error").is_some_and(|v| !v.is_null())
        || response
            .get("success")
            .is_some_and(|v| v.as_bool() != Some(true))
        || response
            .get("identity_resolution")
            .is_some_and(|v| v != identity_resolution)
        || response.get("status").is_some_and(|v| {
            !matches!(v.as_str(), Some("ok" | "success" | "deleted")) && v.as_str() != Some(status)
        })
        || [
            ("deleted_count", deleted),
            ("requested_count", requested),
            ("unresolved_count", unresolved),
        ]
        .iter()
        .any(|(key, count)| {
            response
                .get(key)
                .is_some_and(|v| v.as_u64() != Some(*count))
        })
    {
        return Err("memory backend returned an inconsistent exact purge receipt");
    }
    Ok(ExactPurgeOutcome {
        requested_count: requested,
        deleted_count: deleted,
        unresolved_count: unresolved,
        status,
        identity_resolution,
    })
}

/// Memoria treats malformed list cursors as a request for the first page.
pub fn valid_list_cursor(cursor: &str) -> bool {
    cursor.len() == 32 && cursor.bytes().all(|b| b.is_ascii_hexdigit())
}

/// Memoria pages by memory_id DESC with an exclusive upper bound.
/// Strict progress rules out cycles without tracking previous pages.
pub fn valid_next_cursor(next: &str, current: Option<&str>, last_id: Option<&str>) -> bool {
    valid_list_cursor(next)
        && Some(next) == last_id
        && current.is_none_or(|bound| {
            valid_list_cursor(bound)
                && next
                    .bytes()
                    .map(|b| b.to_ascii_lowercase())
                    .lt(bound.bytes().map(|b| b.to_ascii_lowercase()))
        })
}

/// Validate a receipt returned by any transport, including non-HTTP ports.
pub fn validate_memory_id(id: &str) -> Result<(), String> {
    if matches!(id, "" | "." | "..") || id.trim() != id || id.contains(char::is_control) {
        return Err("memory backend did not return a valid memory_id receipt".into());
    }
    Ok(())
}

/// Ensure Memoria can create and later resolve the exact requested name.
pub fn validate_snapshot_name(name: &str) -> Result<(), &'static str> {
    // Memoria currently truncates or rewrites other names on creation:
    // https://github.com/matrixorigin/memoria/issues/589
    let mut chars = name.chars();
    if name.len() <= 40
        && chars.next().is_some_and(char::is_alphabetic)
        && chars.all(|c| c.is_alphanumeric() || c == '_')
        // MatrixOne folds unquoted snapshot identifiers to lowercase.
        && name.chars().flat_map(char::to_lowercase).eq(name.chars())
        && !name.starts_with("mem_snap_")
        && !name.starts_with("mem_milestone_")
    {
        Ok(())
    } else {
        Err(
            "snapshot name must start with a letter, contain only lowercase or uncased letters, digits or underscores, and fit within 40 UTF-8 bytes; mem_snap_ and mem_milestone_ are reserved",
        )
    }
}

/// Provider-neutral Memoria operations used by runtime orchestration.
/// Reads resolve fresh authority within the actual operation and report disabled
/// separately from successful empty results. Defaults only delegate; callers do
/// not need a discarded read admission preflight.
#[async_trait::async_trait]
pub trait MemoriaPort: Send + Sync {
    /// Return a transport bound to an authenticated owner.
    ///
    /// Server runtimes are multi-tenant and must scope the port before placing
    /// it in request state.  Implementations that cannot establish a new owner
    /// boundary fail closed instead of silently reusing another tenant's
    /// credentials.
    fn bind_owner(&self, _user_id: &str) -> Result<Arc<dyn MemoriaPort>, String> {
        Err("Memoria transport does not support authenticated owner rebinding".to_string())
    }

    /// Bind the canonical Session identity as well as its authenticated user.
    /// User-scoped providers resolve any retained workspace binding afresh.
    fn bind_session(
        &self,
        user_id: &str,
        _session_id: &str,
    ) -> Result<Arc<dyn MemoriaPort>, String> {
        self.bind_owner(user_id)
    }

    /// Resolve the authority used by a prompt-facing memory tool operation.
    /// Runtime-only ports may leave this unsupported; concrete HTTP and
    /// user-scoped ports return an owner-bound transport.
    async fn resolve_tool_transport(
        &self,
        _write: bool,
    ) -> Result<Option<MemoriaToolTransport>, String> {
        Ok(None)
    }

    /// Resolve compound operations that both reveal stored memory and mutate it.
    /// Providers may override this to check both grants in one fresh snapshot.
    /// The default requires matching owner/backend identities across both checks.
    async fn resolve_read_write_transport(&self) -> Result<Option<MemoriaToolTransport>, String> {
        let Some(read) = self.resolve_tool_transport(false).await? else {
            return Ok(None);
        };
        let Some(write) = self.resolve_tool_transport(true).await? else {
            return Ok(None);
        };
        if read.owner_user_id != write.owner_user_id
            || read.base_url != write.base_url
            || read.owner_scoped_master != write.owner_scoped_master
        {
            return Err("memory_scope_violation: read and write authority differ".into());
        }
        Ok(Some(write))
    }

    async fn retrieve(
        &self,
        query: &str,
        session_id: Option<&str>,
        top_k: usize,
    ) -> Result<Vec<MemoriaMemory>, MemoriaOperationError> {
        self.retrieve_ext(query, session_id, top_k, false).await
    }

    async fn retrieve_ext(
        &self,
        query: &str,
        session_id: Option<&str>,
        top_k: usize,
        filter_session: bool,
    ) -> Result<Vec<MemoriaMemory>, MemoriaOperationError>;

    async fn retrieve_scoped_typed(
        &self,
        query: &str,
        session_id: &str,
        top_k: usize,
        memory_types: &[&str],
    ) -> Result<Vec<MemoriaMemory>, MemoriaOperationError> {
        let memories = self
            .retrieve_ext(query, Some(session_id), top_k, true)
            .await?;
        for (index, memory) in memories.iter().enumerate() {
            if memory.session_id.as_deref() != Some(session_id) {
                return Err(format!(
                    "memory_scope_violation: strict recall item {index} ({}) has invalid session_id",
                    memory.memory_id
                ).into());
            }
        }
        if memory_types.is_empty() {
            return Ok(memories);
        }
        Ok(memories
            .into_iter()
            .filter(|memory| memory_types.contains(&memory.memory_type.as_str()))
            .collect())
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct MemoriaMemory {
    pub memory_id: String,
    pub content: String,
    pub memory_type: String,
    #[serde(default)]
    pub retrieval_score: Option<f64>,
    #[serde(default)]
    pub observed_at: Option<String>,
    #[serde(default)]
    pub updated_at: Option<String>,
    #[serde(default)]
    pub trust_tier: Option<String>,
    #[serde(default)]
    pub session_id: Option<String>,
    #[serde(default)]
    pub user_id: Option<String>,
}

/// Tool rows and typed compaction records use the same elapsed 24-hour days.
/// Missing observations may fall back to updates; invalid or future timestamps
/// are not evidence of age.
pub fn memory_freshness(
    observed_at: Option<&str>,
    updated_at: Option<&str>,
    trust_tier: Option<&str>,
) -> Option<&'static str> {
    let days = age_days(observed_at.or(updated_at)?, chrono::Utc::now())?;
    astra_turn_types::freshness_label_for(days, trust_tier)
}

fn age_days(timestamp: &str, now: chrono::DateTime<chrono::Utc>) -> Option<i64> {
    let observed = chrono::DateTime::parse_from_rfc3339(timestamp).ok()?;
    let age = now.signed_duration_since(observed);
    (age >= chrono::Duration::zero()).then(|| age.num_days())
}

impl MemoriaMemory {
    pub fn freshness_suffix(&self) -> String {
        memory_freshness(
            self.observed_at.as_deref(),
            self.updated_at.as_deref(),
            self.trust_tier.as_deref(),
        )
        .map(|label| format!(" ({label})"))
        .unwrap_or_default()
    }
}

#[derive(Debug, Clone)]
pub struct RecallSnapshot {
    pub session_id: String,
    /// Owner captured when the recall was issued.
    pub user_id: Option<String>,
    /// Producer/run identity that owns attribution for this recall.
    pub producer_id: String,
    /// Session-scoped producer revision for referential follow-up actions.
    pub revision: u64,
    selection_token: String,
    pub memory_ids: Vec<String>,
    pub turn: u32,
    pub at: Instant,
}

impl RecallSnapshot {
    #[must_use]
    pub fn selection_id(&self) -> String {
        format!(
            "{}:memory-selection:{}",
            self.session_id, self.selection_token
        )
    }
}

pub const MAX_EXACT_PURGE_IDS: usize = 64;
pub const MAX_RUNTIME_SESSIONS: usize = 1024;
// Keep a working set of ten thousand active chats without round-robin
// eviction. Only bounded excerpts are retained, never the page responses.
const MAX_CONTEXT_INDEXES: usize = 16_384;

const RUNTIME_SESSION_IDLE_TTL: Duration = Duration::from_secs(24 * 60 * 60);

/// Only sanitized, bounded excerpts cross into the session index. Explicit
/// recall and organization still read the source under their own grants.
#[derive(Debug, Clone, Serialize)]
pub struct ContextNote {
    pub memory_id: String,
    pub memory_type: String,
    pub content: String,
    pub truncated: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
    /// The displayed name would address a different subject on this request.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub different_project_scope: bool,
    /// Short discovery hint from the same page, not a replacement for an exact read.
    #[serde(skip)]
    pub is_topic: bool,
    #[serde(skip)]
    pub profile_cursor: bool,
}

/// A scoped read of the profile and project pages. The session registry
/// owns validity. A late page completion can only fill its original slot.
pub struct ContextIndex {
    retired: AtomicBool,
    binding: OnceLock<[u8; 32]>,
    started_at: Instant,
    // A failed page leaves its cell empty. Concurrent readers join the
    // same bounded fetch and a cancelled initializer releases its slot.
    pub profiles: tokio::sync::OnceCell<Vec<ContextNote>>,
    pub projects: tokio::sync::OnceCell<Vec<ContextNote>>,
}

impl std::fmt::Debug for ContextIndex {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ContextIndex").finish_non_exhaustive()
    }
}

/// Only the registry owns the slot. Eviction, replacement, reset and writes
/// all drop it, even when a pending reader still holds the old pages.
#[derive(Debug)]
struct IndexSlot(Arc<ContextIndex>);

impl IndexSlot {
    fn new(binding: OnceLock<[u8; 32]>) -> Self {
        Self(Arc::new(ContextIndex {
            retired: AtomicBool::new(false),
            binding,
            started_at: Instant::now(),
            profiles: Default::default(),
            projects: Default::default(),
        }))
    }
}

impl Drop for IndexSlot {
    fn drop(&mut self) {
        self.0.retired.store(true, Ordering::Release);
    }
}

impl ContextIndex {
    /// No registry lock on the model dispatch path.
    pub fn is_current(&self) -> bool {
        !self.retired.load(Ordering::Acquire)
    }

    // Check age only on a fresh user grant. A tool loop has no refresh
    // timer. A local write retires the snapshot immediately, even mid-turn.
    const TTL: Duration = Duration::from_secs(5 * 60);

    fn expired(&self, now: Instant) -> bool {
        now.saturating_duration_since(self.started_at) >= Self::TTL
    }
}

/// Reserve the session before checking its grant. A local mutation can
/// retire this lookup while authorization is pending. No pages are exposed
/// until the caller supplies the freshly resolved binding.
pub struct ContextLookup<'a> {
    state: &'a MemoriaRuntimeState,
    session_id: &'a str,
    index: Arc<ContextIndex>,
}

impl ContextLookup<'_> {
    pub fn bind(self, binding: [u8; 32]) -> Option<Arc<ContextIndex>> {
        let index = self.index;
        if !index.is_current() {
            return None;
        }
        if *index.binding.get_or_init(|| binding) == binding {
            return Some(index);
        }

        // Rebinding is rare. Replace only the slot seen before the grant,
        // never one installed by a newer lookup or a concurrent mutation.
        let mut inner = self.state.inner.write().ok()?;
        if !index.is_current() {
            return None;
        }
        let (_, slot) = inner.indexes.slots.get_mut(self.session_id)?;
        *slot = IndexSlot::new(binding.into());
        Some(slot.0.clone())
    }

    pub fn deny(self) {
        self.state
            .discard_context_index(self.session_id, &self.index);
    }
}

#[derive(Debug, Default)]
struct SessionRuntimeState {
    latest_recall: Option<RecallSnapshot>,
    active_recall: Option<String>,
    in_flight_recall_tokens: HashMap<String, Instant>,
    recall_revision: u64,
}

impl SessionRuntimeState {
    // Expiry is per receipt/token, not sliding with activity in this session.
    // Untouched sessions are bounded by the registry's LRU.
    fn expire(&mut self, now: Instant) {
        self.latest_recall.take_if(|snapshot| {
            now.saturating_duration_since(snapshot.at) > RUNTIME_SESSION_IDLE_TTL
        });
        self.in_flight_recall_tokens.retain(|_, started_at| {
            now.saturating_duration_since(*started_at) <= RUNTIME_SESSION_IDLE_TTL
        });
        self.active_recall
            .take_if(|token| !self.in_flight_recall_tokens.contains_key(token));
    }

    fn is_empty(&self) -> bool {
        self.latest_recall.is_none() && self.in_flight_recall_tokens.is_empty()
    }
}

/// A session has only one current owner, including while its grant is pending.
/// Maintain both directions under the same lock. Replacement, explicit removal
/// and capacity eviction must all release the old owner's membership.
#[derive(Debug)]
struct OwnerSessions<T> {
    slots: lru::LruCache<String, (Option<String>, T)>,
    by_owner: HashMap<Option<String>, BTreeSet<String>>,
}

impl<T> OwnerSessions<T> {
    fn new(capacity: usize) -> Self {
        Self {
            slots: lru::LruCache::new(std::num::NonZeroUsize::new(capacity).unwrap()),
            by_owner: HashMap::new(),
        }
    }

    fn insert(&mut self, session: &str, owner: Option<String>, value: T) {
        if let Some((old_session, (old_owner, _))) =
            self.slots.push(session.into(), (owner.clone(), value))
        {
            self.unlink(&old_session, &old_owner);
        }
        self.by_owner
            .entry(owner)
            .or_default()
            .insert(session.into());
    }

    fn remove(&mut self, session: &str) -> Option<T> {
        let (owner, value) = self.slots.pop(session)?;
        self.unlink(session, &owner);
        Some(value)
    }

    fn unlink(&mut self, session: &str, owner: &Option<String>) {
        if let Some(sessions) = self.by_owner.get_mut(owner) {
            sessions.remove(session);
            if sessions.is_empty() {
                self.by_owner.remove(owner);
            }
        }
    }
}

/// Ephemeral, process-local memory state keyed by durable session identity.
///
/// It is intentionally not prompt history or durable memory. Explicit
/// [`Self::reset_session`] calls release state eagerly, while idle eviction and
/// hard per-session/global bounds keep correctness independent of every caller
/// observing a particular shutdown path.
#[derive(Debug, Default)]
pub struct MemoriaRuntimeState {
    inner: RwLock<RecallState>,
}

#[derive(Debug)]
struct RecallState {
    // Optional hints must never evict an explicit recall/deletion selection.
    indexes: OwnerSessions<IndexSlot>,
    sessions: OwnerSessions<SessionRuntimeState>,
    // Only live writes have entries. Overlapping requests can finish in any order.
    writers: HashMap<Option<String>, usize>,
}

impl Default for RecallState {
    fn default() -> Self {
        Self {
            indexes: OwnerSessions::new(MAX_CONTEXT_INDEXES),
            sessions: OwnerSessions::new(MAX_RUNTIME_SESSIONS),
            writers: HashMap::new(),
        }
    }
}

impl MemoriaRuntimeState {
    fn session_key(session_id: &str) -> Option<&str> {
        let session_id = session_id.trim();
        (!session_id.is_empty()).then_some(session_id)
    }

    pub fn begin_context_lookup<'a>(
        &'a self,
        user_id: &str,
        session_id: &'a str,
    ) -> Option<ContextLookup<'a>> {
        let session_id = Self::session_key(session_id)?;
        let mut inner = self.inner.write().ok()?;
        if user_id.trim().is_empty()
            || (!inner.writers.is_empty() && inner.writers.contains_key(&Some(user_id.to_owned())))
        {
            return None;
        }
        let index = match inner.indexes.slots.get(session_id) {
            Some((current, IndexSlot(index)))
                if current.as_deref() == Some(user_id) && !index.expired(Instant::now()) =>
            {
                index.clone()
            }
            _ => {
                let slot = IndexSlot::new(OnceLock::new());
                let index = slot.0.clone();
                inner
                    .indexes
                    .insert(session_id, Some(user_id.to_owned()), slot);
                index
            }
        };
        Some(ContextLookup {
            state: self,
            session_id,
            index,
        })
    }

    /// A late denial cannot retire a newly authorized replacement.
    pub fn discard_context_index(&self, session_id: &str, expected: &Arc<ContextIndex>) {
        let session_id = session_id.trim();
        if let Ok(mut inner) = self.inner.write()
            && inner
                .indexes
                .slots
                .peek(session_id)
                .is_some_and(|(_, IndexSlot(index))| Arc::ptr_eq(index, expected))
        {
            inner.indexes.remove(session_id);
        }
    }

    /// Invalidate the previous selection before starting I/O. Only the returned
    /// guard can settle this invocation. Its owner and producer cannot change
    /// between authorization and delivery.
    pub fn begin_recall(
        &self,
        session_id: &str,
        owner: Option<&str>,
        producer_id: &str,
        turn: u32,
    ) -> Option<RecallInvocation<'_>> {
        let session_id = Self::session_key(session_id)?;
        let mut inner = self.inner.write().ok()?;
        let owner = owner
            .map(str::trim)
            .filter(|id| !id.is_empty())
            .map(str::to_owned);
        let writing = inner.writers.contains_key(&owner);
        let now = Instant::now();
        let mut state = inner.sessions.remove(session_id).unwrap_or_default();
        state.expire(now);
        let token = uuid::Uuid::now_v7().to_string();
        let previous_ids = state
            .latest_recall
            .take()
            .filter(|previous| !writing && owner.is_some() && previous.user_id == owner)
            .map(|previous| previous.memory_ids)
            .unwrap_or_default();
        // Older tokens may still complete, but only this one can publish a
        // selection for the new owner. A racing read never gets that right.
        state.active_recall = (!writing).then(|| token.clone());
        state.in_flight_recall_tokens.insert(token.clone(), now);
        inner.sessions.insert(session_id, owner, state);
        Some(RecallInvocation {
            runtime: self,
            session_id: session_id.into(),
            producer_id: producer_id.trim().into(),
            turn,
            token: Some(token),
            previous_ids,
        })
    }

    /// A late delivery failure must never revoke a newer producer's selection.
    pub fn discard_recall_for_producer(&self, session_id: &str, producer_id: &str) {
        let Some(session_id) = Self::session_key(session_id) else {
            return;
        };
        let Ok(mut inner) = self.inner.write() else {
            return;
        };
        if let Some((_, state)) = inner.sessions.slots.peek_mut(session_id) {
            state
                .latest_recall
                .take_if(|recall| recall.producer_id == producer_id);
            if state.is_empty() {
                inner.sessions.remove(session_id);
            }
        }
    }

    /// Latest producer-owned recall selection for later referential turns.
    /// Process-local bounds, idle expiry, reset, or a new recall can remove it.
    pub fn latest_recall(&self, session_id: &str) -> Option<RecallSnapshot> {
        let session_id = Self::session_key(session_id)?;
        let Ok(mut inner) = self.inner.write() else {
            return None;
        };
        let (_, state) = inner.sessions.slots.get_mut(session_id)?;
        state.expire(Instant::now());
        if state.is_empty() {
            inner.sessions.remove(session_id);
            return None;
        }
        state.latest_recall.clone()
    }

    /// Check a selection and retire affected reads in one critical section.
    /// Empty targets retire the owner’s selections when old IDs are unknown.
    /// No lock is held during I/O. Drop also covers cancellation and lost replies.
    pub fn begin_mutation<'a>(
        &'a self,
        owner: Option<&'a str>,
        targets: &'a [String],
        selected: Option<&RecallSnapshot>,
    ) -> Result<impl Drop + 'a, &'static str> {
        struct Mutation<'a> {
            state: &'a MemoriaRuntimeState,
            owner: Option<String>,
        }
        impl Drop for Mutation<'_> {
            fn drop(&mut self) {
                if let Ok(mut inner) = self.state.inner.write()
                    && let Some(count) = inner.writers.get_mut(&self.owner)
                {
                    *count -= 1;
                    if *count == 0 {
                        inner.writers.remove(&self.owner);
                    }
                }
            }
        }
        let affected: HashSet<_> = targets.iter().map(String::as_str).collect();
        let mut inner = self
            .inner
            .write()
            .map_err(|_| "Memory selections unavailable.")?;
        if let Some(selected) = selected
            && !inner
                .sessions
                .slots
                .peek(&selected.session_id)
                .and_then(|(_, state)| state.latest_recall.as_ref())
                .is_some_and(|current| {
                    current.user_id.as_deref() == owner
                        && current.at.elapsed() <= RUNTIME_SESSION_IDLE_TTL
                        && current.selection_token == selected.selection_token
                        && current.memory_ids == targets
                })
        {
            return Err(
                "The memory selection is no longer available. Recall again before deleting.",
            );
        }
        // Any write can change page membership, even when it produces a new ID.
        // Retire the slots under the lock, but keep their pages alive until
        // after unlocking. Releasing a large account must not block other users.
        let owner = owner.map(str::to_owned);
        let mut retired = Vec::new();
        if let Some(sessions) = inner.indexes.by_owner.remove(&owner) {
            retired.reserve(sessions.len());
            for session in sessions {
                if let Some((_, slot)) = inner.indexes.slots.pop(&session) {
                    retired.push(slot.0.clone());
                    // Dropping the registry slot retires even pending grants.
                }
            }
        }
        let sessions = &mut inner.sessions;
        if let Some(ids) = sessions.by_owner.get_mut(&owner) {
            ids.retain(|id| {
                let Some((_, state)) = sessions.slots.peek_mut(id) else {
                    return false;
                };
                state.active_recall = None;
                state.latest_recall.take_if(|selection| {
                    affected.is_empty()
                        || selection
                            .memory_ids
                            .iter()
                            .any(|id| affected.contains(id.as_str()))
                });
                if state.is_empty() {
                    sessions.slots.pop(id);
                    return false;
                }
                true
            });
            if ids.is_empty() {
                sessions.by_owner.remove(&owner);
            }
        }
        *inner.writers.entry(owner.clone()).or_default() += 1;
        drop(inner);
        drop(retired);
        Ok(Mutation { state: self, owner })
    }

    #[cfg(test)]
    fn in_flight_recall_count(&self, session_id: &str) -> usize {
        let Some(session_id) = Self::session_key(session_id) else {
            return 0;
        };
        let Ok(mut inner) = self.inner.write() else {
            return 0;
        };
        let Some((_, state)) = inner.sessions.slots.get_mut(session_id) else {
            return 0;
        };
        state.expire(Instant::now());
        state.in_flight_recall_tokens.len()
    }

    pub fn reset_session(&self, session_id: &str) {
        let Some(session_id) = Self::session_key(session_id) else {
            return;
        };
        if let Ok(mut inner) = self.inner.write() {
            inner.indexes.remove(session_id);
            inner.sessions.remove(session_id);
        }
    }
}

/// Only a delivered response can publish a selection. Early returns,
/// cancellations and oversized results all settle without one.
pub struct RecallInvocation<'a> {
    runtime: &'a MemoriaRuntimeState,
    session_id: String,
    producer_id: String,
    turn: u32,
    token: Option<String>,
    previous_ids: Vec<String>,
}

impl RecallInvocation<'_> {
    /// A repeated ID proves neither unchanged text nor presence in context.
    pub fn previous_ids(&self) -> &[String] {
        &self.previous_ids
    }

    pub fn complete(mut self, memory_ids: Vec<String>) {
        self.finish(memory_ids);
    }

    fn finish(&mut self, memory_ids: Vec<String>) {
        let Some(invocation_token) = self.token.take() else {
            return;
        };
        // The producer already deduplicates visible notes. Never publish a
        // subset if an invalid or oversized result reaches this boundary.
        let mut unique = HashSet::new();
        let selectable = !self.producer_id.is_empty()
            && (1..=MAX_EXACT_PURGE_IDS).contains(&memory_ids.len())
            && memory_ids
                .iter()
                .all(|id| validate_memory_id(id).is_ok() && unique.insert(id.as_str()));
        let Ok(mut inner) = self.runtime.inner.write() else {
            return;
        };
        let Some((owner, state)) = inner.sessions.slots.get_mut(&self.session_id) else {
            return;
        };
        state.expire(Instant::now());
        let owns_latest = state.active_recall.as_deref() == Some(invocation_token.as_str());
        state.in_flight_recall_tokens.remove(&invocation_token);
        if owns_latest {
            state.active_recall = None;
        }
        if !owns_latest || !selectable {
            if state.is_empty() {
                inner.sessions.remove(&self.session_id);
            }
            return;
        }
        state.recall_revision = state.recall_revision.saturating_add(1);
        state.latest_recall = Some(RecallSnapshot {
            session_id: std::mem::take(&mut self.session_id),
            user_id: owner.clone(),
            producer_id: std::mem::take(&mut self.producer_id),
            revision: state.recall_revision,
            selection_token: invocation_token,
            memory_ids,
            turn: self.turn,
            at: Instant::now(),
        });
    }
}

impl Drop for RecallInvocation<'_> {
    fn drop(&mut self) {
        self.finish(Vec::new());
    }
}

pub fn memoria_runtime_state() -> &'static MemoriaRuntimeState {
    static STATE: OnceLock<MemoriaRuntimeState> = OnceLock::new();
    STATE.get_or_init(MemoriaRuntimeState::default)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn age_counts_elapsed_days_across_offsets_and_leap_days() {
        let now = "2024-03-01T00:00:00Z"
            .parse::<chrono::DateTime<chrono::Utc>>()
            .unwrap();
        assert_eq!(age_days("2024-02-28T08:00:00+08:00", now), Some(2));
        assert_eq!(age_days("2024-02-28T08:00:01+08:00", now), Some(1));
        for invalid in ["2023-02-29T00:00:00Z", "2024-02-28", "2024-03-01T00:00:01Z"] {
            assert_eq!(age_days(invalid, now), None);
        }
        let note = MemoriaMemory {
            updated_at: Some("2000-01-01T00:00:00Z".into()),
            ..Default::default()
        };
        assert_eq!(note.freshness_suffix(), " (stale — verify first)");
    }

    #[test]
    fn context_index_invalidation_fences_sibling_sessions_and_late_reads() {
        let state = MemoriaRuntimeState::default();
        let open = |user, session| {
            state
                .begin_context_lookup(user, session)
                .and_then(|lookup| lookup.bind([1; 32]))
        };
        let first = open("alice", "one").unwrap();
        let pending = open("alice", "two").unwrap();
        let authorizing = state.begin_context_lookup("alice", "cold").unwrap();
        let reauthorizing = state.begin_context_lookup("alice", "one").unwrap();
        let other = open("bob", "three").unwrap();
        first.profiles.set(Vec::new()).unwrap();
        assert!(
            open("alice", "one")
                .unwrap()
                .profiles
                .get()
                .unwrap()
                .is_empty()
        );
        let write = state.begin_mutation(Some("alice"), &[], None).unwrap();
        assert!(open("alice", "one").is_none());
        assert!(!first.is_current());
        assert!(!pending.is_current());
        assert!(other.is_current());
        drop(write);
        assert!(authorizing.bind([1; 32]).is_none());
        assert!(reauthorizing.bind([2; 32]).is_none());
        let current = open("alice", "two").unwrap();
        pending.profiles.set(Vec::new()).unwrap();
        assert!(current.profiles.get().is_none());
        let delayed_denial = state.begin_context_lookup("alice", "two").unwrap();
        let rebound = state
            .begin_context_lookup("alice", "two")
            .unwrap()
            .bind([2; 32])
            .unwrap();
        assert!(!current.is_current());
        delayed_denial.deny();
        assert!(rebound.is_current());
        state.reset_session("two");
        assert!(!rebound.is_current());
        open("alice", "three").unwrap();
        assert!(!other.is_current());
    }

    #[test]
    fn owner_membership_tracks_eviction_rebinding_and_reset_for_both_registries() {
        let state = MemoriaRuntimeState::default();
        {
            let mut inner = state.inner.write().unwrap();
            inner.indexes = OwnerSessions::new(2);
            inner.sessions = OwnerSessions::new(2);
        }
        let open = |user, session| {
            state
                .begin_recall(session, Some(user), "tool", 1)
                .unwrap()
                .complete(vec!["id".into()]);
            state
                .begin_context_lookup(user, session)
                .unwrap()
                .bind([1; 32])
                .unwrap()
        };
        let evicted = open("alice", "one");
        let replaced = open("alice", "two");
        let current = open("bob", "three");
        assert!(!evicted.is_current());
        let rebound = open("bob", "two");
        assert!(!replaced.is_current());
        drop(state.begin_mutation(Some("alice"), &[], None).unwrap());
        assert!(current.is_current() && rebound.is_current());
        assert!(state.latest_recall("one").is_none());
        for id in ["two", "three"] {
            assert_eq!(
                state.latest_recall(id).unwrap().user_id.as_deref(),
                Some("bob")
            );
        }
        state.reset_session("two");
        assert!(!rebound.is_current() && current.is_current());
        drop(state.begin_mutation(Some("bob"), &[], None).unwrap());
        assert!(!current.is_current());
        let inner = state.inner.read().unwrap();
        assert!(inner.sessions.by_owner.is_empty());
        assert!(inner.indexes.by_owner.is_empty());
        assert!(inner.sessions.slots.is_empty());
        assert!(inner.indexes.slots.is_empty());
    }

    #[test]
    fn dropping_a_recall_releases_its_token_and_rebinding_fences_older_owners() {
        let state = MemoriaRuntimeState::default();
        let older = state.begin_recall("s", Some("alice"), "one", 1).unwrap();
        let newer = state.begin_recall("s", Some("bob"), "two", 2).unwrap();
        assert_eq!(state.in_flight_recall_count("s"), 2);
        drop(newer);
        assert_eq!(state.in_flight_recall_count("s"), 1);
        older.complete(vec!["id".into()]);
        assert!(state.latest_recall("s").is_none());
        assert_eq!(state.in_flight_recall_count("s"), 0);
    }

    #[test]
    fn index_age_does_not_slide_or_interrupt_an_active_tool_loop() {
        let state = MemoriaRuntimeState::default();
        let open = || {
            state
                .begin_context_lookup("alice", "s")
                .unwrap()
                .bind([0; 32])
                .unwrap()
        };
        let index = open();
        index.profiles.set(Vec::new()).unwrap();
        let started = index.started_at;
        assert_eq!(open().started_at, started);
        drop(index);
        let active = {
            let mut inner = state.inner.write().unwrap();
            let (_, IndexSlot(index)) = inner.indexes.slots.get_mut("s").unwrap();
            Arc::get_mut(index).unwrap().started_at -= ContextIndex::TTL;
            index.clone()
        };
        assert!(active.is_current());
        let refreshed = open();
        assert!(refreshed.profiles.get().is_none());
        assert!(!active.is_current());
        drop(state);
        assert!(!refreshed.is_current());
    }

    #[test]
    fn active_sessions_reuse_their_index_and_overflow_preserves_explicit_recall() {
        let state = MemoriaRuntimeState::default();
        state
            .begin_recall("s", Some("alice"), "tool", 1)
            .unwrap()
            .complete(vec!["id".into()]);
        let oldest = state
            .begin_context_lookup("alice", "s")
            .unwrap()
            .bind([0; 32])
            .unwrap();
        for i in 0..10_000 {
            let id = i.to_string();
            state
                .begin_context_lookup(&id, &id)
                .unwrap()
                .bind([0; 32])
                .unwrap()
                .profiles
                .set(Vec::new())
                .unwrap();
        }
        for i in 0..10_000 {
            let id = i.to_string();
            assert!(
                state
                    .begin_context_lookup(&id, &id)
                    .unwrap()
                    .bind([0; 32])
                    .unwrap()
                    .profiles
                    .get()
                    .is_some()
            );
        }
        for i in 10_000..=MAX_CONTEXT_INDEXES {
            let id = i.to_string();
            state
                .begin_context_lookup(&id, &id)
                .unwrap()
                .bind([0; 32])
                .unwrap();
        }
        assert_eq!(
            state.inner.read().unwrap().indexes.slots.len(),
            MAX_CONTEXT_INDEXES
        );
        assert!(!oldest.is_current());
        assert_eq!(state.latest_recall("s").unwrap().memory_ids, ["id"]);
    }

    #[test]
    fn snapshot_names_must_survive_memoria_creation_unchanged() {
        for valid in [
            "s".to_string(),
            "s".repeat(40),
            format!("{}x", "中".repeat(13)),
            "café_2026".to_string(),
            "pre_update_1700000000000".to_string(),
        ] {
            assert!(validate_snapshot_name(&valid).is_ok(), "{valid:?}");
        }
        for invalid in [
            "".to_string(),
            "s".repeat(41),
            "中".repeat(14),
            "9snapshot".to_string(),
            "snapshot-name".to_string(),
            "Release_abc".to_string(),
            "快照A".to_string(),
            "École".to_string(),
            "mem_snap_internal".to_string(),
            "mem_milestone_internal".to_string(),
        ] {
            assert!(validate_snapshot_name(&invalid).is_err(), "{invalid:?}");
        }
    }

    #[test]
    fn write_receipts_require_an_exact_nonempty_memory_id() {
        for response in [
            json!({}),
            json!({"memory_id": null}),
            json!({"memory_id": 7}),
            json!({"memory_id": ""}),
            json!({"memory_id": " "}),
            json!({"memory_id": " id"}),
            json!({"memory_id": "."}),
            json!({"memory_id": ".."}),
            json!({"memory_id": "a\nb"}),
            json!({"id": "alias-only"}),
            json!({"memory_id": "a", "id": "b"}),
            json!({"memory_id": "a", "is_active": false}),
        ] {
            assert!(confirmed_memory_id(&response).is_err(), "{response}");
        }
        assert_eq!(
            confirmed_memory_id(&json!({"memory_id": "id-1"})).unwrap(),
            "id-1"
        );
    }

    #[test]
    fn memory_scope_keeps_owner_and_session_as_distinct_exact_identities() {
        let scope = MemoryScope::new("user-1", "session-1").unwrap();
        assert_eq!(scope.user_id, "user-1");
        assert_eq!(scope.session_id, "session-1");
        assert!(MemoryScope::new("user-1", "user-1").is_ok());
        assert!(MemoryScope::new(" user-1", "session-1").is_err());
        assert!(MemoryScope::new("user-1", "").is_err());
    }

    #[test]
    fn strict_recall_payload_rejects_foreign_or_unproven_identity() {
        let scope = MemoryScope::new("user-1", "session-1").unwrap();
        validate_strict_recall_payload(
            &json!([{
                "memory_id": "m-ok",
                "content": "safe",
                "user_id": "user-1",
                "session_id": "session-1"
            }]),
            &scope,
        )
        .unwrap();

        for payload in [
            json!([{
                "memory_id": "m-foreign-session",
                "user_id": "user-1",
                "session_id": "session-2"
            }]),
            json!([{
                "memory_id": "m-foreign-user",
                "user_id": "user-2",
                "session_id": "session-1"
            }]),
            json!([{
                "memory_id": "m-missing-owner",
                "session_id": "session-1"
            }]),
        ] {
            let error = validate_strict_recall_payload(&payload, &scope)
                .expect_err("strict recall must fail closed");
            assert!(error.starts_with("memory_scope_violation:"), "{error}");
            assert!(!error.contains("safe"));
        }
    }

    #[test]
    fn proxy_authority_distinguishes_astra_and_memoria_owners_and_is_request_scoped() {
        use serde_json::json;
        for owner in ["uc_owner", "connected-personal-owner", "local-astra-user"] {
            let mut payload =
                json!([{"memory_id":"m1", "user_id":owner, "session_id":"session-1"}]);
            let scope = MemoryScope::new(owner, "session-1").unwrap();
            attest_strict_recall_payload(&mut payload, "astra-user", &scope).unwrap();
            validate_attested_strict_recall_payload(&payload, "astra-user", "session-1").unwrap();
            assert!(
                validate_attested_strict_recall_payload(&payload, "other-user", "session-1")
                    .is_err()
            );
            assert!(
                validate_attested_strict_recall_payload(&payload, "astra-user", "session-2")
                    .is_err()
            );
            let mut foreign = payload.clone();
            foreign["memories"][0]["user_id"] = json!("other-owner");
            assert!(
                validate_attested_strict_recall_payload(&foreign, "astra-user", "session-1")
                    .is_err()
            );
            let mut forged = payload.clone();
            forged["memory_scope"]["memoria_owner_id"] = json!("other-owner");
            assert!(
                validate_attested_strict_recall_payload(&forged, "astra-user", "session-1")
                    .is_err()
            );
        }
        assert!(
            validate_attested_strict_recall_payload(
                &json!({"memories":[]}),
                "astra-user",
                "session-1"
            )
            .is_err()
        );
        let mut backend = json!({"memory_scope":{"astra_user_id":"forged"}, "memories":[]});
        attest_strict_recall_payload(
            &mut backend,
            "astra-user",
            &MemoryScope::new("real-owner", "session-1").unwrap(),
        )
        .unwrap();
        assert_eq!(backend["memory_scope"]["astra_user_id"], "astra-user");
    }

    #[test]
    fn strict_recall_working_projection_is_shared_and_bounded() {
        let mut response = json!({
            "items": [{
                "memory_id": "episodic-1",
                "content": "ranked",
                "memory_type": "episodic",
                "user_id": "user-1",
                "session_id": "session-1"
            }]
        });
        let working = json!({
            "items": [
                {"memory_id": "working-1", "memory_type": "working", "content": "first", "user_id": "user-1", "session_id": "session-1"},
                {"memory_id": "working-1", "memory_type": "working", "content": "first", "user_id": "user-1", "session_id": "session-1"},
                {"memory_id": "working-2", "memory_type": "working", "content": "second", "user_id": "user-1", "session_id": "session-1"}
            ]
        });

        let scope = MemoryScope::new("user-1", "session-1").unwrap();
        validate_strict_recall_payload(&working, &scope).unwrap();
        assert!(merge_strict_recall_working_memory(
            &mut response,
            &working,
            4
        ));
        let items = response["items"].as_array().unwrap();
        assert_eq!(items.len(), 3);
        assert_eq!(items[0]["memory_id"], "episodic-1");
        assert_eq!(items[1]["memory_id"], "working-1");
        assert_eq!(items[2]["memory_id"], "working-2");
    }

    #[test]
    fn strict_recall_retains_relevance_and_refreshes_listed_working_rows() {
        let mut response = json!({"items": [
            {"memory_id": "relevant", "memory_type": "episodic", "content": "relevant fact"},
            {"memory_id": "latest", "memory_type": "working", "content": "stale index"}
        ]});
        let working = json!({"items": [
            {"memory_id": "other", "memory_type": "working", "content": "other"},
            {"memory_id": "latest", "memory_type": "working", "content": "current snapshot"}
        ]});

        assert!(merge_strict_recall_working_memory(
            &mut response,
            &working,
            2
        ));
        assert_eq!(response["items"][0]["memory_id"], "relevant");
        assert_eq!(response["items"][1]["memory_id"], "latest");
        assert_eq!(response["items"][1]["content"], "current snapshot");
        assert!(!merge_strict_recall_working_memory(
            &mut response,
            &working,
            2
        ));
    }

    #[test]
    fn strict_recall_reports_unranked_and_incomplete_working_results() {
        let mut response =
            json!([{"memory_id":"ranked", "memory_type":"episodic", "content":"ranked"}]);
        let working = json!({"items":[
            {"memory_id":"recent", "memory_type":"working", "content":"recent fact"},
            {"memory_id":"extra", "memory_type":"working", "content":"extra fact"}
        ], "next_cursor":null});
        assert!(merge_strict_recall_working_memory(
            &mut response,
            &working,
            1
        ));
        assert!(working_recall_incomplete(&response));
        assert_eq!(response["memories"][0]["memory_id"], "ranked");
        assert_eq!(response["memories"].as_array().unwrap().len(), 1);
        assert_eq!(
            response["astra_memory_reconciliation"]["omitted_ids"],
            json!(["recent", "extra"])
        );
        assert_eq!(
            response["astra_memory_reconciliation"]["more_working_memories_may_exist"].as_bool(),
            Some(true)
        );

        let mut response = json!({"items":[{"memory_id":"ranked","content":"ranked"}]});
        let working = json!({"items": (0..=MAX_STRICT_RECALL_WORKING_ITEMS)
            .map(|index| json!({"memory_id":format!("m{index}"), "memory_type":"working", "content":"fact"}))
            .collect::<Vec<_>>(), "next_cursor":null});
        assert!(merge_strict_recall_working_memory(
            &mut response,
            &working,
            1
        ));
        assert_eq!(
            response["astra_memory_reconciliation"]["omitted_ids"]
                .as_array()
                .unwrap()
                .len(),
            MAX_STRICT_RECALL_WORKING_ITEMS
        );
        assert!(!response.to_string().contains("m50"));

        let mut response =
            json!({"items":[{"memory_id":"ranked", "memory_type":"working", "content":"same"}]});
        let working = json!({"items":[{"memory_id":"ranked", "memory_type":"working", "content":"same"}], "next_cursor":"a".repeat(32)});
        assert!(merge_strict_recall_working_memory(
            &mut response,
            &working,
            1
        ));
        assert_eq!(
            response["astra_memory_reconciliation"]["more_working_memories_may_exist"].as_bool(),
            Some(true)
        );

        let mut response = json!({"items":[{"memory_id":"ranked","content":"ranked"}]});
        let working = json!({"items":[{
            "memory_id":"x".repeat(MAX_RECALL_NOTICE_ID_BYTES + 1), "memory_type":"working", "content":"fact"
        }], "next_cursor":null});
        assert!(merge_strict_recall_working_memory(
            &mut response,
            &working,
            1
        ));
        assert_eq!(
            response["astra_memory_reconciliation"]["omitted_ids"],
            json!([])
        );
        assert_eq!(
            response["astra_memory_reconciliation"]["more_working_memories_may_exist"].as_bool(),
            Some(true)
        );
        assert!(response.to_string().len() < 1024);
    }

    #[test]
    fn malformed_working_pages_do_not_replace_valid_ranked_results() {
        let ranked = json!({"items":[{"memory_id":"m1", "content":"ranked fact"}]});
        for items in [
            json!([
                {"memory_id":"m1", "memory_type":"working", "content":"updated"},
                {"memory_id":"other", "memory_type":"semantic", "content":"unrelated"}
            ]),
            json!([{"memory_id":"m1", "memory_type":"working", "content":null}]),
            json!([{"memory_id":"m1", "memory_type":"working"}]),
            json!([{"memory_id":"m1", "memory_type":"working", "content":"  "}]),
            json!([
                {"memory_id":"m1", "memory_type":"working", "content":"first"},
                {"memory_id":"m1", "memory_type":"working", "content":"conflicting"}
            ]),
        ] {
            let mut response = ranked.clone();
            assert!(merge_strict_recall_working_memory(
                &mut response,
                &json!({"items":items, "next_cursor":null}),
                5
            ));
            assert_eq!(response["items"], ranked["items"]);
            assert!(
                response["astra_memory_reconciliation"]["message"]
                    .as_str()
                    .unwrap()
                    .contains("could not be checked")
            );
        }
    }

    #[test]
    fn strict_recall_payload_accepts_memories_envelope_and_empty_results() {
        let scope = MemoryScope::new("user-1", "session-1").unwrap();
        validate_strict_recall_payload(&json!([]), &scope).unwrap();
        validate_strict_recall_payload(&json!({"memories": []}), &scope).unwrap();
        assert!(validate_strict_recall_payload(&json!({"items": []}), &scope).is_ok());
        let mut explained = json!({"results":[{"memory_id":"m", "user_id":"user-1", "session_id":"session-1"}], "explain":{"reason":"ranked"}});
        attest_strict_recall_payload(&mut explained, "user-1", &scope).unwrap();
        assert_eq!(explained["explain"]["reason"], "ranked");
        assert!(
            validate_strict_recall_payload(
                &json!({"items":[], "results":[{"user_id":"other"}]}),
                &scope
            )
            .is_err()
        );
    }

    #[test]
    fn edge_session_validation_rejects_foreign_session_without_needing_owner_identity() {
        validate_strict_recall_session_payload(
            &json!([{"memory_id": "m1", "session_id": "session-1"}]),
            "session-1",
        )
        .unwrap();
        assert!(
            validate_strict_recall_session_payload(
                &json!([{"memory_id": "m1", "session_id": "session-2"}]),
                "session-1",
            )
            .is_err()
        );
    }

    #[test]
    fn reset_closes_the_recall_lifecycle() {
        let state = MemoriaRuntimeState::default();
        state
            .begin_recall("s", Some(" owner-1 "), "test", 3)
            .unwrap()
            .complete(vec!["m1".to_string()]);

        assert_eq!(
            state.latest_recall("s").unwrap().user_id.as_deref(),
            Some("owner-1")
        );

        state.reset_session("s");
        assert!(state.latest_recall("s").is_none());
    }

    #[test]
    fn a_batch_delete_retires_overlapping_selections_and_rejects_stale_dispatch() {
        let state = MemoriaRuntimeState::default();
        for (session, ids) in [
            ("s", vec!["a".into(), "b".into()]),
            ("other", vec!["b".into()]),
        ] {
            state
                .begin_recall(session, None, "test", 1)
                .unwrap()
                .complete(ids);
        }
        let selected = state.latest_recall("s").unwrap();
        drop(
            state
                .begin_mutation(None, &["c".into(), "b".into()], None)
                .unwrap(),
        );
        assert!(state.latest_recall("other").is_none());
        assert!(state.latest_recall("s").is_none());
        assert!(
            state
                .begin_mutation(None, &selected.memory_ids, Some(&selected))
                .is_err()
        );
    }

    #[test]
    fn correction_retires_all_matching_owner_selections_including_inflight_reads() {
        let state = MemoriaRuntimeState::default();
        for (session, owner, id) in [
            ("s", "alice", "a"),
            ("second", "alice", "a"),
            ("third", "alice", "b"),
            ("other", "bob", "a"),
        ] {
            state
                .begin_recall(session, Some(owner), "test", 1)
                .unwrap()
                .complete(vec![id.into()]);
        }
        let token = state
            .begin_recall("pending", Some("alice"), "test", 2)
            .unwrap();
        let ids = ["a".into()];
        let correction = state.begin_mutation(Some("alice"), &ids, None).unwrap();
        assert!(state.latest_recall("s").is_none());
        state
            .begin_recall("racing", Some("alice"), "test", 1)
            .unwrap()
            .complete(vec!["a".into()]);
        assert!(state.latest_recall("racing").is_none());
        let second = state.begin_mutation(Some("alice"), &ids, None).unwrap();
        drop(correction);
        state
            .begin_recall("racing", Some("alice"), "test", 2)
            .unwrap()
            .complete(ids.to_vec());
        assert!(state.latest_recall("racing").is_none());
        state
            .begin_recall("bob-read", Some("bob"), "test", 2)
            .unwrap()
            .complete(ids.to_vec());
        assert!(state.latest_recall("bob-read").is_some());
        let during = state
            .begin_recall("during", Some("alice"), "test", 2)
            .unwrap();
        drop(second);
        state
            .begin_recall("after", Some("alice"), "test", 3)
            .unwrap()
            .complete(ids.to_vec());
        assert!(state.latest_recall("after").is_some());
        during.complete(vec!["a".into()]);
        token.complete(vec!["a".into()]);
        for session in ["s", "second", "pending", "racing", "during"] {
            assert!(state.latest_recall(session).is_none());
        }
        assert!(state.latest_recall("third").is_some());
        drop(state.begin_mutation(Some("alice"), &[], None).unwrap());
        assert!(state.latest_recall("third").is_none());
        assert!(state.latest_recall("other").is_some());
    }

    #[test]
    fn recall_previous_ids_require_the_same_known_owner_and_live_selection() {
        for (first, next, expected) in [
            (Some("alice"), Some("alice"), vec!["m1"]),
            (Some("alice"), Some("bob"), vec![]),
            (Some("alice"), None, vec![]),
            (None, None, vec![]),
        ] {
            let state = MemoriaRuntimeState::default();
            state
                .begin_recall("s", first, "one", 1)
                .unwrap()
                .complete(vec!["m1".into()]);
            let next = state.begin_recall("s", next, "two", 2).unwrap();
            assert_eq!(next.previous_ids(), expected);
            assert!(state.latest_recall("s").is_none());
            let again = state.begin_recall("s", first, "three", 3).unwrap();
            assert!(again.previous_ids().is_empty());
        }
    }

    #[test]
    fn newer_empty_recall_closes_the_previous_selection() {
        let state = MemoriaRuntimeState::default();
        state
            .begin_recall("s", None, "test", 7)
            .unwrap()
            .complete(vec!["m1".to_string()]);
        assert!(state.latest_recall("s").is_some());

        state
            .begin_recall("s", None, "test", 8)
            .unwrap()
            .complete(Vec::new());

        assert!(state.latest_recall("s").is_none());
    }

    #[test]
    fn selection_receipts_do_not_alias_after_process_state_reset() {
        let state = MemoriaRuntimeState::default();
        state
            .begin_recall("s", None, "test", 1)
            .unwrap()
            .complete(vec!["old".to_string()]);
        let old = state.latest_recall("s").unwrap().selection_id();

        state.reset_session("s");
        state
            .begin_recall("s", None, "test", 1)
            .unwrap()
            .complete(vec!["new".to_string()]);
        let new = state.latest_recall("s").unwrap().selection_id();

        assert_ne!(old, new);
    }

    #[test]
    fn out_of_order_recall_completion_preserves_invocation_order_for_latest_selection() {
        let state = MemoriaRuntimeState::default();
        let older = state.begin_recall("s", None, "run-a", 1).unwrap();
        let newer = state.begin_recall("s", None, "run-b", 2).unwrap();
        newer.complete(vec!["new".into()]);
        older.complete(vec!["old".into()]);

        state.discard_recall_for_producer("s", "run-a");
        let latest = state.latest_recall("s").unwrap();
        assert_eq!(latest.producer_id, "run-b");
        assert_eq!(latest.memory_ids, vec!["new"]);
        assert_eq!(state.in_flight_recall_count("s"), 0);
    }

    #[test]
    fn concurrent_recall_completions_keep_latest_selection_per_session() {
        const SESSIONS: usize = 32;
        let state = MemoriaRuntimeState::default();
        let barrier = std::sync::Barrier::new(SESSIONS * 2 + 1);
        std::thread::scope(|scope| {
            for index in 0..SESSIONS {
                let session = format!("concurrent-{index}");
                let older = state.begin_recall(&session, None, "old", 1).unwrap();
                let newer = state.begin_recall(&session, None, "new", 1).unwrap();
                for (producer, invocation) in [("old", older), ("new", newer)] {
                    let barrier = &barrier;
                    scope.spawn(move || {
                        barrier.wait();
                        invocation.complete(vec![producer.into()]);
                    });
                }
            }
            barrier.wait();
        });
        for index in 0..SESSIONS {
            let session = format!("concurrent-{index}");
            assert_eq!(
                state.latest_recall(&session).unwrap().memory_ids,
                vec!["new"]
            );
            assert_eq!(state.in_flight_recall_count(&session), 0);
        }
    }

    #[test]
    fn completion_from_before_session_reset_has_no_new_lifecycle_authority() {
        let state = MemoriaRuntimeState::default();
        let stale = state.begin_recall("s", None, "old-run", 1).unwrap();
        state.reset_session("s");
        stale.complete(vec!["stale".into()]);

        assert!(state.latest_recall("s").is_none());
    }

    #[test]
    fn ephemeral_state_is_bounded_without_lifecycle_cleanup() {
        let state = MemoriaRuntimeState::default();
        state
            .begin_recall("bounded", None, "test", 1)
            .unwrap()
            .complete(
                (0..MAX_EXACT_PURGE_IDS + 8)
                    .map(|index| format!("r{index}"))
                    .collect(),
            );
        assert!(state.latest_recall("bounded").is_none());
        assert_eq!(state.in_flight_recall_count("bounded"), 0);

        for index in 0..MAX_RUNTIME_SESSIONS + 8 {
            state
                .begin_recall(&format!("session-{index}"), None, "test", 1)
                .unwrap()
                .complete(vec!["m".into()]);
        }
        assert!(state.inner.read().unwrap().sessions.slots.len() <= MAX_RUNTIME_SESSIONS);
        assert!(
            state
                .latest_recall(&format!("session-{}", MAX_RUNTIME_SESSIONS + 7))
                .is_some()
        );
    }

    #[test]
    fn stale_selection_and_inflight_recalls_expire_even_when_session_is_active() {
        let state = MemoriaRuntimeState::default();
        state
            .begin_recall("active", None, "producer", 1)
            .unwrap()
            .complete(vec!["memory".to_string()]);
        let inflight = state
            .begin_recall("inflight", None, "late", 1)
            .expect("recall token");
        let expired_at = Instant::now()
            .checked_sub(RUNTIME_SESSION_IDLE_TTL + Duration::from_secs(1))
            .expect("representable test instant");
        {
            let mut inner = state.inner.write().unwrap();
            let sessions = &mut inner.sessions.slots;
            let (_, session) = sessions.get_mut("active").unwrap();
            session.latest_recall.as_mut().unwrap().at = expired_at;
            let (_, session) = sessions.get_mut("inflight").unwrap();
            session
                .in_flight_recall_tokens
                .insert(inflight.token.clone().unwrap(), expired_at);
        }

        inflight.complete(vec!["old".into()]);
        assert!(state.latest_recall("inflight").is_none());
        assert_eq!(state.in_flight_recall_count("inflight"), 0);
        assert!(state.latest_recall("active").is_none());
    }
}
