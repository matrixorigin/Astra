//! Memoria (memory service) HTTP client for tool execution.
//!
//! Provides HTTP client for storing, retrieving, and managing memories
//! via the Memoria API, with circuit breaker for resilience.
//!
//! This module is shared between CLI and server — both use HTTP proxy
//! calls to the Memoria service.

use crate::memory_tool_contract::{ForgetTarget, forget_target};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::{Value, json};

mod context_index;
pub use astra_memoria::ContextNote;
pub use context_index::{IndexError, OpeningIndex, SessionIndex};

/// HTTP method for Memoria API calls.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HttpMethod {
    Get,
    Put,
    Post,
}

/// Return true when text appears to contain credentials or similarly
/// sensitive material that must never become durable memory.
pub fn contains_sensitive_memory_content(text: &str) -> bool {
    // Fast path: case-sensitive patterns (no allocation needed).
    let raw = text.trim();
    if raw.contains("ghp_")
        || raw.contains("github_pat_")
        || raw.contains("sk-live-")
        || raw.contains("sk_test_")
        || raw.contains("xoxb-")
        || raw.contains("xoxp-")
        || raw.contains("AKIA")
    {
        return true;
    }

    // Slow path: case-insensitive search.
    let lower = text.to_ascii_lowercase();
    let has_whitespace = lower.chars().any(char::is_whitespace);
    const NEEDLES: &[&str] = &[
        "password:",
        "password=",
        "passwd:",
        "passwd=",
        "api_key:",
        "api_key=",
        "apikey:",
        "apikey=",
        "access_token:",
        "access_token=",
        "refresh_token:",
        "refresh_token=",
        "secret_key:",
        "secret_key=",
        "client_secret:",
        "client_secret=",
        "authorization:",
        "beginprivatekey",
        "beginrsaprivatekey",
        "beginopensshprivatekey",
    ];
    if NEEDLES.iter().any(|needle| lower.contains(needle)) {
        return true;
    }
    if has_whitespace {
        let compact: String = lower.chars().filter(|c| !c.is_whitespace()).collect();
        if NEEDLES.iter().any(|needle| compact.contains(needle)) {
            return true;
        }
    }
    lower.contains("bearer ")
}

/// IDs cross into evidence markers and request diagnostics as plain text.
pub fn safe_memory_context_id(id: &str) -> bool {
    id.len() <= 128
        && !id.contains(['[', ']'])
        && astra_memoria::validate_memory_id(id).is_ok()
        && !contains_sensitive_memory_content(id)
}

const PROFILE_INDEX_LIMIT: usize = 5;
const MEMORY_COMPACT_VIEW_MAX_CHARS: usize = 96;
const MEMORY_OVERVIEW_VIEW_MAX_CHARS: usize = 280;

fn valid_project(name: &str) -> bool {
    !name.trim().is_empty()
        && name.chars().count() <= 120
        && !name.contains(char::is_control)
        && !contains_sensitive_memory_content(name)
}

/// Derive a local repository hint on the edge. Linked worktrees share the
/// common directory. Never forward its path or consult a remote URL.
pub fn git_project_subject(common_dir: &std::path::Path) -> Option<String> {
    use sha2::{Digest, Sha256};
    if !common_dir.is_absolute() || common_dir.file_name()? != ".git" {
        return None;
    }
    let name = common_dir.parent()?.file_name()?.to_str()?;
    let digest = Sha256::digest(common_dir.as_os_str().as_encoded_bytes());
    let subject = format!("git:{}:{name}", hex::encode(&digest[..16]));
    git_project_name(&subject)?;
    Some(subject)
}

fn git_project_name(subject: &str) -> Option<&str> {
    let (digest, name) = subject.strip_prefix("git:")?.split_once(':')?;
    (subject.chars().count() <= 128
        && digest.len() == 32
        && digest
            .bytes()
            .all(|c| c.is_ascii_digit() || matches!(c, b'a'..=b'f'))
        && !name.contains(['/', '\\'])
        && name == name.trim()
        && valid_project(name))
    .then_some(name)
}

/// Other Memoria subjects are opaque to Astra. Never display one as a project.
pub fn memory_project(row: &Value) -> Option<&str> {
    let subject = row.get("subject_id")?.as_str()?;
    match subject.strip_prefix("project:") {
        Some(name) => (name == name.trim() && valid_project(name)).then_some(name),
        None => git_project_name(subject),
    }
}

fn project_subject(name: &str, git: Option<&str>) -> String {
    let name = name.trim();
    git.filter(|subject| git_project_name(subject) == Some(name))
        .map_or_else(|| format!("project:{name}"), str::to_owned)
}

fn recall_limit(args: &Value) -> usize {
    args.get("top_k")
        .and_then(Value::as_u64)
        .unwrap_or(10)
        .clamp(1, astra_memoria::MAX_STRICT_RECALL_RESULTS as u64) as usize
}

/// Distinct IDs can still represent the same complete note. Compare before
/// preview clipping, never across subjects or working-memory sessions. Preserve
/// case, punctuation and internal whitespace (including code and negations).
fn complete_note_key(row: &Value) -> Option<impl Eq + std::hash::Hash + '_> {
    if row["truncated"] == true {
        return None;
    }
    let kind = row["memory_type"].as_str()?;
    Some((
        &row["user_id"],
        &row["subject_id"],
        kind,
        (kind == "working").then_some(&row["session_id"]),
        row["content"].as_str()?.trim(),
    ))
}

/// Neither hint is a filter. The project is a validated Git subject, not a
/// display name; the previous selection contains IDs, not record versions.
#[derive(Default)]
struct RecallHints<'a> {
    git_project: Option<&'a str>,
    previous_ids: &'a [String],
}

/// Exact matches outrank project hints. Keep one representative per complete
/// note ahead of extra copies, preserving backend order within each tier.
fn diversify_recall(rows: &mut Vec<Value>, query: &str, limit: usize, project: Option<&str>) {
    rows.sort_by_key(|row| {
        if row["memory_id"] == query {
            0
        } else if row["truncated"] != true && row["content"] == query {
            1
        } else if project.is_some_and(|subject| row["subject_id"] == subject) {
            2
        } else if project.is_some()
            && row["subject_id"].is_null()
            && row["memory_type"] == "profile"
        {
            3
        } else {
            4
        }
    });
    let mut seen = std::collections::HashSet::new();
    let mut selected = Vec::new();
    let mut copies = Vec::new();
    for (index, row) in rows.iter().enumerate() {
        if complete_note_key(row).is_some_and(|key| !seen.insert(key)) {
            copies.push(index);
        } else {
            selected.push(index);
            if selected.len() == limit {
                break;
            }
        }
    }
    drop(seen);
    if copies.is_empty() {
        rows.truncate(limit);
        return;
    }
    *rows = selected
        .into_iter()
        .chain(copies)
        .take(limit)
        .map(|index| rows[index].take())
        .collect();
}

fn memory_id_segment(id: &str) -> percent_encoding::PercentEncode<'_> {
    use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
    const SEGMENT: &percent_encoding::AsciiSet = &NON_ALPHANUMERIC
        .remove(b'-')
        .remove(b'_')
        .remove(b'.')
        .remove(b'~');
    utf8_percent_encode(id, SEGMENT)
}

fn valid_tool_rows(rows: &[Value]) -> bool {
    // Tool results must expose the canonical field used for follow-up actions.
    rows.iter().all(|row| {
        row.get("memory_id").is_some() && row.get("truncated").is_none_or(Value::is_boolean)
    }) && astra_memoria::validate_memory_rows(rows).is_ok()
}

/// Only run after the entire page and all requested filters are validated.
fn retain_unique_ids(rows: &mut Vec<Value>) {
    let mut ids = std::collections::HashSet::new();
    rows.retain(|row| ids.insert(row["memory_id"].clone()));
}

/// Derive previews from the current content only. Backend source and arbitrary
/// metadata may contain another copy of the entire record.
fn project_memory(item: &mut Value, view: &str) {
    let Some(row) = item.as_object_mut() else {
        return;
    };
    let limit = match view {
        "compact" | "abstract" => MEMORY_COMPACT_VIEW_MAX_CHARS,
        "overview" => MEMORY_OVERVIEW_VIEW_MAX_CHARS,
        _ => return,
    };
    row.retain(|key, _| {
        matches!(
            key.as_str(),
            "memory_id"
                | "memory_type"
                | "content"
                | "trust_tier"
                | "initial_confidence"
                | "retrieval_score"
                | "truncated"
                | "observed_at"
                | "updated_at"
                | "created_at"
                | "session_id"
                | "subject_id"
                | "user_id"
        )
    });
    truncate_preview(row, limit);
}

fn truncate_preview(row: &mut serde_json::Map<String, Value>, limit: usize) {
    if let Some(Value::String(content)) = row.get_mut("content")
        && let Some((end, _)) = content.char_indices().nth(limit)
    {
        content.truncate(end);
        content.push('…');
        row.insert("truncated".into(), Value::Bool(true));
    }
}

/// Validate the complete list page before projecting or selecting any rows.
fn list_page(
    body: &str,
    cursor: Option<&str>,
    limit: usize,
) -> Option<(Vec<Value>, Option<String>)> {
    let mut page: Value = serde_json::from_str(body).ok()?;
    if !astra_memoria::usable_read(&page) {
        return None;
    }
    let next = match page.get("next_cursor")? {
        Value::Null => None,
        Value::String(id) => Some(id.clone()),
        _ => return None,
    };
    let rows = page["items"].as_array_mut()?;
    if rows.len() > limit
        || !valid_tool_rows(rows)
        || next.as_ref().is_some_and(|id| {
            !astra_memoria::valid_next_cursor(
                id,
                cursor,
                rows.last().and_then(astra_memoria::memory_result_id),
            )
        })
    {
        return None;
    }
    Some((std::mem::take(rows), next))
}

/// A small, query-free entry point. Never treat a malformed page as empty.
fn profile_index(body: &str, cursor: Option<&str>) -> Value {
    let invalid = || invalid_read("profile");
    let Some((mut rows, next)) = list_page(body, cursor, PROFILE_INDEX_LIMIT) else {
        return invalid();
    };
    for item in rows.iter_mut() {
        if item["memory_type"] != "profile" {
            return invalid();
        }
        let Some(row) = item.as_object_mut() else {
            return invalid();
        };
        row.retain(|key, _| {
            matches!(
                key.as_str(),
                "memory_id" | "content" | "subject_id" | "truncated"
            )
        });
        truncate_preview(row, MEMORY_COMPACT_VIEW_MAX_CHARS);
    }
    retain_unique_ids(&mut rows);
    let mut index = json!({"items":rows, "has_more":next.is_some()});
    if let Some(id) = next {
        index["next_cursor"] = Value::String(id);
    }
    index
}

pub use astra_memoria::RecallSnapshot;

/// Small availability circuit shared by memory entry points.
///
/// Caller/content failures are deliberately classified outside this type. It
/// only tracks consecutive service failures and grants one half-open probe
/// after a cooldown.
pub struct MemoryCircuitBreaker {
    fail_count: AtomicU32,
    next_probe_at_unix_ms: AtomicU64,
    max_failures: u32,
    cooldown: Duration,
}

impl MemoryCircuitBreaker {
    pub fn new(max_failures: u32, cooldown: Duration) -> Self {
        Self {
            fail_count: AtomicU32::new(0),
            next_probe_at_unix_ms: AtomicU64::new(0),
            max_failures: max_failures.max(1),
            cooldown,
        }
    }

    pub fn record_service_failure(&self) {
        let previous = self
            .fail_count
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |value| {
                Some(value.saturating_add(1))
            })
            .unwrap_or_else(|value| value);
        if previous.saturating_add(1) >= self.max_failures {
            let cooldown_ms: u64 = self.cooldown.as_millis().try_into().unwrap_or(u64::MAX);
            self.next_probe_at_unix_ms.store(
                unix_time_ms().saturating_add(cooldown_ms),
                Ordering::Release,
            );
        }
    }

    pub fn record_service_success(&self) {
        self.fail_count.store(0, Ordering::Release);
        self.next_probe_at_unix_ms.store(0, Ordering::Release);
    }

    /// A side-effect-free degradation check for optional background work that
    /// must not consume the foreground half-open probe lease.
    pub fn is_degraded(&self) -> bool {
        self.fail_count.load(Ordering::Acquire) >= self.max_failures
    }

    fn cooling_down(&self) -> bool {
        self.is_degraded() && unix_time_ms() < self.next_probe_at_unix_ms.load(Ordering::Acquire)
    }

    /// Return true while open. Once the cooldown expires, exactly one caller
    /// receives `false` and owns the half-open probe lease.
    pub fn is_open(&self) -> bool {
        if !self.is_degraded() {
            return false;
        }
        let now = unix_time_ms();
        let next_probe = self.next_probe_at_unix_ms.load(Ordering::Acquire);
        if now < next_probe {
            return true;
        }
        let cooldown_ms: u64 = self.cooldown.as_millis().try_into().unwrap_or(u64::MAX);
        self.next_probe_at_unix_ms
            .compare_exchange(
                next_probe,
                now.saturating_add(cooldown_ms),
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_err()
    }
}

impl Default for MemoryCircuitBreaker {
    fn default() -> Self {
        Self::new(MAX_FAILS, CIRCUIT_COOLDOWN)
    }
}

/// Shared connection pools and independent failure circuits for one server.
/// Account headers and memory content stay with the individual request.
#[derive(Default)]
pub struct MemoryIndexRuntime {
    clients: context_index::IndexClients,
    grants: MemoryCircuitBreaker,
    profile: MemoryCircuitBreaker,
    project: MemoryCircuitBreaker,
}

/// Prompt-facing Memoria tool transport with a small failure circuit breaker.
///
/// This gateway translates LLM cognitive verbs to the Memoria wire protocol.
/// Runtime orchestration depends on [`astra_memoria::MemoriaPort`] instead; all
/// ephemeral session state is owned by [`astra_memoria::MemoriaRuntimeState`].
pub struct MemoriaToolGateway {
    pub cloud_base: Option<String>,
    pub cloud_token: Option<String>,
    memoria_port: Option<Arc<dyn astra_memoria::MemoriaPort>>,
    git_project: Option<String>,
    composition_port_required: bool,
    circuit: MemoryCircuitBreaker,
}

struct RecallInvocationGuard {
    session_id: String,
    user_id: Option<String>,
    producer_id: String,
    turn: u32,
    token: Option<String>,
    previous_ids: Vec<String>,
}

impl RecallInvocationGuard {
    fn begin(
        session_id: &str,
        user_id: Option<&str>,
        producer_id: &str,
        turn: u32,
    ) -> Option<Self> {
        let (token, previous_ids) = astra_memoria::memoria_runtime_state()
            .begin_recall_with_previous_ids(session_id, user_id)?;
        Some(Self {
            previous_ids,
            session_id: session_id.to_string(),
            user_id: user_id
                .map(str::trim)
                .filter(|user_id| !user_id.is_empty())
                .map(str::to_string),
            producer_id: producer_id.to_string(),
            turn,
            token: Some(token),
        })
    }

    fn complete(&mut self, memory_ids: Vec<String>) {
        let Some(token) = self.token.take() else {
            return;
        };
        MemoriaToolGateway::complete_recall_for_producer(
            &self.session_id,
            self.user_id.as_deref(),
            &self.producer_id,
            self.turn,
            &token,
            memory_ids,
        );
    }
}

impl Drop for RecallInvocationGuard {
    fn drop(&mut self) {
        self.complete(Vec::new());
    }
}

pub fn memoria_output_is_error(output: &str) -> bool {
    if output.starts_with("Error") {
        return true;
    }
    serde_json::from_str::<Value>(output)
        .ok()
        .and_then(|value| value.get("error").cloned())
        .is_some_and(|error| !error.is_null())
}

fn project_direct_memoria_scope(
    cloud_base: Option<&str>,
    cloud_token: Option<&str>,
    args: &Value,
    payload: &mut Value,
) -> Option<String> {
    if cloud_base.is_some() && cloud_token.is_some() {
        return None;
    }
    let user_id = args
        .get("user_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|user_id| !user_id.is_empty())
        .map(str::to_string)?;
    if let Some(payload) = payload.as_object_mut() {
        payload.remove("user_id");
    }
    Some(user_id)
}

fn memory_status_counts_toward_circuit(status: reqwest::StatusCode) -> bool {
    status.is_server_error()
        || matches!(
            status,
            reqwest::StatusCode::REQUEST_TIMEOUT | reqwest::StatusCode::TOO_MANY_REQUESTS
        )
}

/// Reflection can run a store on the server. Even when the tool requests
/// candidates, a stale backend may run its default synthesis instead.
pub fn changes_memory_records(operation: &str) -> bool {
    matches!(operation, "remember" | "update" | "forget" | "reflect")
}

pub fn memory_operation_requires_write(operation: &str) -> bool {
    changes_memory_records(operation) || operation == "feedback"
}

/// Only these Memoria write responses have defined receipt semantics.
/// Accepted means pending. The operation still has to validate its own body.
pub fn valid_memory_write_status(status: reqwest::StatusCode) -> bool {
    matches!(status.as_u16(), 200 | 201 | 202 | 204)
}

fn snapshot_transport_error(error: reqwest::Error) -> String {
    let kind = if error.is_timeout() {
        "timeout"
    } else if error.is_connect() {
        "connect"
    } else {
        "transport"
    };
    format!("memoria snapshot request failed: {kind}")
}

const INVALID_MEMORY_WRITE_RECEIPT: &str = "memory backend returned a malformed write receipt";

fn memory_receipt_status(
    response: &Value,
    http_status: reqwest::StatusCode,
    tool_operation: Option<&str>,
) -> Result<&'static str, &'static str> {
    // Management operations have no tool action and may be skipped or degraded.
    let management = tool_operation.is_none();
    if !valid_memory_write_status(http_status) || !response.is_object() {
        return Err(INVALID_MEMORY_WRITE_RECEIPT);
    }
    if response
        .get("status")
        .is_some_and(|status| !status.is_string())
        || response
            .get("success")
            .is_some_and(|success| !success.is_boolean())
    {
        return Err(INVALID_MEMORY_WRITE_RECEIPT);
    }
    let status = response.get("status").and_then(Value::as_str);
    let success = response.get("success").and_then(Value::as_bool);
    let rejected = matches!(status, Some("error" | "failed" | "rejected"));
    if rejected
        || success == Some(false)
        || response.get("error").is_some_and(|error| !error.is_null())
    {
        // Conflicting evidence after dispatch cannot establish a rejection.
        if !management
            && (http_status == reqwest::StatusCode::ACCEPTED
                || success == Some(true)
                || (status.is_some() && !rejected)
                || ["purged", "deleted_count"]
                    .iter()
                    .any(|key| response[*key].as_u64().is_some_and(|n| n > 0)))
        {
            return Err(INVALID_MEMORY_WRITE_RECEIPT);
        }
        return Err(if management {
            "memory backend did not complete the operation"
        } else {
            "memory backend rejected the write"
        });
    }
    match response.get("skipped") {
        Some(Value::Bool(true)) if management => return Ok("skipped"),
        Some(Value::Bool(false)) | None => {}
        _ => return Err(INVALID_MEMORY_WRITE_RECEIPT),
    }
    let status = match status {
        None | Some("ok" | "success" | "completed") => "completed",
        Some("created") if management || tool_operation == Some("remember") => "completed",
        Some("updated") if management || tool_operation == Some("update") => "completed",
        Some("deleted") if management || tool_operation == Some("forget") => "completed",
        Some("not_found") if tool_operation == Some("forget") => "not_found",
        Some("degraded") if management => "degraded",
        Some("skipped") if management => "skipped",
        Some("queued") => "queued",
        Some("pending") => "pending",
        Some("accepted") => "accepted",
        Some("partial")
            if management
                || tool_operation == Some("forget")
                || http_status == reqwest::StatusCode::ACCEPTED =>
        {
            "partial"
        }
        Some(_) => return Err(INVALID_MEMORY_WRITE_RECEIPT),
    };
    Ok(
        if http_status == reqwest::StatusCode::ACCEPTED
            && !matches!(status, "queued" | "pending")
            && (!management || matches!(status, "completed" | "accepted"))
        {
            "accepted"
        } else {
            status
        },
    )
}

/// Project a management mutation without exposing stored memory or diagnostics.
pub fn memory_management_receipt(
    http_status: reqwest::StatusCode,
    response: &Value,
) -> Result<Value, &'static str> {
    Ok(json!({"status": memory_receipt_status(response, http_status, None)?}))
}

/// Never relay backend diagnostics, even when the caller can read memories.
pub fn purge_warning(response: &Value) -> Option<&'static str> {
    (!response["warning"].is_null())
        .then_some("The memory service reported a purge warning. Check the result before retrying.")
}

/// A mutation can return a deduplicated record or metadata inherited from an
/// older record. Write authority permits its receipt, not that stored content.
/// Project every ordinary write the same way, without an additional read grant.
pub fn memory_write_receipt(
    operation: &str,
    targets: &[String],
    http_status: reqwest::StatusCode,
    response: Value,
) -> Value {
    let invalid = || unknown_write(operation);
    let status = match memory_receipt_status(&response, http_status, Some(operation)) {
        Ok(status) => status,
        Err(INVALID_MEMORY_WRITE_RECEIPT) => return invalid(),
        Err(error) => return json!({"error": error}),
    };
    if operation == "reflect" && status == "completed" {
        // Only confirmed candidate responses carry content. Pending replies
        // still use the ordinary receipt projection.
        return if http_status == reqwest::StatusCode::OK
            && response["candidates"].is_array()
            && response.get("scenes_created").is_none_or(|n| n == 0)
        {
            response
        } else {
            invalid()
        };
    }
    let mut receipt = json!({"status":status});
    if matches!(operation, "remember" | "update")
        && (status == "completed" || response.get("memory_id").is_some())
    {
        let id = match astra_memoria::confirmed_memory_id(&response) {
            Ok(id) => id,
            Err(_) => return invalid(),
        };
        receipt["memory_id"] = json!(id);
        if operation == "update"
            && status == "completed"
            && let [previous] = targets
            && previous != &id
            && astra_memoria::validate_memory_id(previous).is_ok()
        {
            receipt["replaces_memory_id"] = json!(previous);
        }
    }
    if operation == "forget" {
        if !matches!(status, "queued" | "pending" | "accepted") {
            let Ok(outcome) = astra_memoria::exact_purge_outcome(&response, targets) else {
                return invalid();
            };
            receipt = json!(outcome);
        }
        if let Some(warning) = purge_warning(&response) {
            receipt["warning"] = json!(warning);
        }
    }
    let receipt_keys: &[&str] = match operation {
        "forget" => &["snapshot_name"],
        "feedback" => &["feedback_id", "memory_id"],
        _ => &[],
    };
    for &key in receipt_keys {
        if let Some(id) = response.get(key).and_then(Value::as_str)
            && astra_memoria::validate_memory_id(id).is_ok()
        {
            receipt[key] = json!(id);
        }
    }
    receipt
}

/// Whether a prompt-facing memory response represents service availability,
/// rather than a caller/validation/content error.
///
/// The CLI owns a longer-lived breaker than the per-request gateway. Keeping
/// this classification here prevents a valid 4xx such as `memory_not_found`
/// from disabling memory for the rest of a session.
pub fn memory_output_indicates_service_failure(output: &str) -> bool {
    let Ok(value) = serde_json::from_str::<Value>(output) else {
        return false;
    };
    let Some(error) = value.get("error") else {
        return false;
    };
    if let Some(object) = error.as_object() {
        if let Some(status) = object.get("http_status").and_then(Value::as_u64) {
            return status == 408 || status == 429 || status >= 500;
        }
        return object.get("code").and_then(Value::as_str) == Some("memory_service_failure");
    }
    false
}

fn unavailable_recovery(op: &str) -> &'static str {
    if memory_operation_requires_write(op) {
        "The change is unconfirmed. Verify the result before repeating it."
    } else {
        "Continue with available evidence. Do not infer that no memories exist."
    }
}

pub fn memory_unavailable(op: &str, message: &str) -> String {
    json!({"error":{"code":"memory_service_failure","operation":op,"message":message,"recovery":unavailable_recovery(op)}}).to_string()
}

fn unknown_write(op: &str) -> Value {
    json!({"error":{"code":"memory_service_failure","operation":op,"outcome_unknown":true,
        "message":"Memory write outcome unknown after dispatch.","recovery":unavailable_recovery(op)}})
}

/// Preserve the same execution evidence across server and edge journals.
pub fn memory_tool_result(output: String) -> crate::ToolResult {
    if !memoria_output_is_error(&output) {
        return crate::ToolResult::text(output);
    }
    let unknown = serde_json::from_str::<Value>(&output)
        .is_ok_and(|value| value["error"]["outcome_unknown"] == true);
    let result = crate::ToolResult::error(output);
    if unknown {
        result.with_execution_outcome_unknown()
    } else {
        result
    }
}

fn invalid_read(op: &str) -> Value {
    json!({"error":{"code":"memory_invalid_response","operation":op,
        "message":"Memory returned an unusable response. Continue without relying on it."}})
}

/// Whether an output proves that the remote memory service answered.
/// Local validation/configuration errors return false and therefore neither
/// open nor close the availability circuit.
pub fn memory_output_proves_service_reachable(output: &str) -> bool {
    let Ok(value) = serde_json::from_str::<Value>(output) else {
        // Non-JSON output can only be the body of a successful HTTP response.
        return true;
    };
    let Some(error) = value.get("error") else {
        return true;
    };
    error
        .as_object()
        .and_then(|object| object.get("http_status"))
        .and_then(Value::as_u64)
        .is_some()
}

/// Recognize the pinned Memoria sensitivity response and Astra's public denial
/// codes. Never include free-form backend text in a mutation receipt.
pub fn memory_forbidden_code(body: &str) -> Option<&'static str> {
    let body = body.trim();
    if body == "Blocked: blocked by sensitivity filter"
        || (body.starts_with("Blocked: Memory blocked: contains sensitive content (")
            && body.ends_with(')'))
    {
        return Some("memory_content_blocked");
    }
    if body == "API key missing required scope: memory:write" {
        return Some("memory_write_scope_missing");
    }
    let response: Value = serde_json::from_str(body).ok()?;
    match response.get("error_code")?.as_str()? {
        "memory_content_blocked" => Some("memory_content_blocked"),
        "memory_write_scope_missing" => Some("memory_write_scope_missing"),
        "memory_access_disabled" => Some("memory_access_disabled"),
        "memory_consent_denied" => Some("memory_consent_denied"),
        "memory_self_hosted_access_disabled" => Some("memory_self_hosted_access_disabled"),
        _ => None,
    }
}

fn missing_memory(op: &str, id: &str) -> Value {
    json!({"error":{
        "code":"memory_not_found", "operation":op, "memory_id":id,
        "message":"This memory is missing, inactive or not visible.",
        "recovery":"Use the latest ID returned by update or recall. Do not invent an ID."
    }})
}

/// A rejected argument is safe to correct. Authentication failures and
/// ambiguous write outcomes can never authorize another write.
pub fn memory_write_arguments_rejected(args: &Value, receipt: &Value) -> bool {
    let error = &receipt["error"];
    matches!(args["action"].as_str(), Some("remember" | "update"))
        && error["operation"] == args["action"]
        && matches!(error["http_status"].as_u64(), Some(400 | 413 | 422))
        && matches!(
            error["code"].as_str(),
            Some("memory_request_rejected" | "memory_content_too_large")
        )
}

fn format_memory_http_error(
    op: &str,
    args: &Value,
    status: reqwest::StatusCode,
    body: &str,
) -> String {
    // Responses may contain stored content. Only expose known error categories.
    let memory_id = args
        .get("memory_id")
        .and_then(Value::as_str)
        .filter(|value| !value.trim().is_empty());
    let (code, message, recovery) = if memory_status_counts_toward_circuit(status) {
        let message = match status.as_u16() {
            408 => "The memory request timed out.",
            429 => "Memory requests are rate limited. Wait before retrying.",
            _ => "The memory service could not complete the request.",
        };
        ("memory_service_failure", message, unavailable_recovery(op))
    } else if status == reqwest::StatusCode::FORBIDDEN && !memory_operation_requires_write(op) {
        (
            memory_forbidden_code(body).unwrap_or("memory_read_denied"),
            "Memory reading is disabled or not permitted.",
            "Respect the current access settings. Continue without memory and do not retry this read.",
        )
    } else if status == reqwest::StatusCode::NOT_FOUND
        && let Some(id) = memory_id
    {
        let mut missing = missing_memory(op, id);
        missing["error"]["http_status"] = json!(status.as_u16());
        return missing.to_string();
    } else if matches!(op, "remember" | "update")
        && matches!(status.as_u16(), 413 | 422)
        && args
            .get("content")
            .and_then(Value::as_str)
            .is_some_and(|s| s.len() > 32 * 1024)
    {
        (
            "memory_content_too_large",
            "Memory content exceeds the 32 KiB UTF-8 limit.",
            "Shorten the submitted content to at most 32 KiB before retrying.",
        )
    } else if memory_operation_requires_write(op) && status.is_client_error() {
        match status.as_u16() {
            401 => (
                "memory_request_rejected",
                "The service could not authenticate this memory write.",
                "Check the current memory credential before retrying.",
            ),
            403 => match memory_forbidden_code(body) {
                Some("memory_content_blocked") => (
                    "memory_content_blocked",
                    "The memory service blocked sensitive content.",
                    "Remove sensitive information from the submitted content before retrying.",
                ),
                Some("memory_write_scope_missing") => (
                    "memory_write_scope_missing",
                    "The Memoria credential lacks write scope.",
                    "Use a credential with the memory:write scope before retrying.",
                ),
                Some(code) => (
                    code,
                    "The current memory access policy denies this write.",
                    "Check the current memory write grant and access configuration before retrying.",
                ),
                None => (
                    "memory_request_rejected",
                    "The memory service denied this write without a recognized reason.",
                    "The cause is unknown. Check write access and whether the submitted content is allowed before retrying.",
                ),
            },
            400 | 413 | 422 => (
                "memory_request_rejected",
                "The service rejected the write arguments.",
                "Check the operation's required fields, identifiers and submitted values before retrying.",
            ),
            _ => (
                "memory_request_rejected",
                "The service rejected this memory write.",
                "Check the operation and its arguments against the returned HTTP status before retrying.",
            ),
        }
    } else {
        (
            "memory_request_rejected",
            "The memory service rejected this request without indicating a service outage.",
            "Check access and request arguments before retrying.",
        )
    };
    json!({
        "error": {
            "code": code,
            "message": message,
            "operation": op,
            "http_status": status.as_u16(),
            "memory_id": memory_id,
            "recovery": recovery,
        }
    })
    .to_string()
}

fn validate_tool_recall_filters(
    rows: &[Value],
    args: &Value,
    subject: Option<&str>,
) -> Result<(), String> {
    let types = args
        .get("memory_type")
        .map(std::slice::from_ref)
        .unwrap_or_default();
    astra_memoria::validate_recall_result_filters(rows, subject, types)
}

fn validate_strict_recall_response(
    payload: &Value,
    args: &Value,
    subject: Option<&str>,
) -> Result<(), String> {
    let session_id = args
        .get("session_id")
        .and_then(Value::as_str)
        .ok_or_else(|| "memory_scope_violation: strict recall is missing session_id".to_string())?;
    let rows = if let Some(user_id) = args.get("user_id").and_then(Value::as_str) {
        let scope = astra_memoria::MemoryScope::new(user_id, session_id)?;
        astra_memoria::validate_strict_recall_payload(payload, &scope)?
    } else {
        // Edge callers do not own the bearer identity. The authenticated
        // server validates the full pair; retain a local session assertion.
        astra_memoria::validate_strict_recall_session_payload(payload, session_id)?
    };
    validate_tool_recall_filters(rows, args, subject)
}

const MAX_FAILS: u32 = 2;
const CIRCUIT_COOLDOWN: Duration = Duration::from_secs(30);

fn unix_time_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX)
}

impl MemoriaToolGateway {
    pub fn new(cloud_base: Option<String>, cloud_token: Option<String>) -> Self {
        Self {
            cloud_base,
            cloud_token,
            memoria_port: None,
            git_project: None,
            composition_port_required: false,
            circuit: MemoryCircuitBreaker::default(),
        }
    }

    /// Require the server composition to supply the selected memory authority.
    /// This disables the legacy environment-variable transport fallback used by
    /// standalone CLI callers.
    pub fn require_composition_port(mut self) -> Self {
        self.composition_port_required = true;
        self
    }

    /// Use the composition-owned, owner-bound Memoria port for every tool
    /// operation. The port resolves current consent and credentials at call
    /// time; no credential is cached in this gateway.
    pub fn with_memoria_port(mut self, memoria_port: Arc<dyn astra_memoria::MemoriaPort>) -> Self {
        self.memoria_port = Some(memoria_port);
        self
    }

    /// A relevance hint, independent of the authenticated user and workspace.
    pub fn with_git_project(mut self, subject: Option<&str>) -> Self {
        self.git_project = subject
            .filter(|subject| git_project_name(subject).is_some())
            .map(str::to_owned);
        self
    }

    /// Project caller arguments into the runtime-owned Memoria execution
    /// context. Identity fields are authoritative runtime data: prompt/tool
    /// arguments may not preserve, omit, or spoof them.
    pub fn args_with_runtime_context(
        args: &Value,
        session_id: Option<&str>,
        user_id: Option<&str>,
        turn: u32,
        producer_id: &str,
    ) -> Value {
        let mut projected = args.clone();
        let Some(object) = projected.as_object_mut() else {
            return projected;
        };

        for key in ["action", "session_id", "user_id", "turn", "_attribution_id"] {
            object.remove(key);
        }
        if let Some(session_id) = session_id.map(str::trim).filter(|id| !id.is_empty()) {
            object.insert("session_id".into(), Value::String(session_id.into()));
        }
        if let Some(user_id) = user_id.map(str::trim).filter(|id| !id.is_empty()) {
            object.insert("user_id".into(), Value::String(user_id.into()));
        }
        object.insert("turn".into(), Value::Number(turn.into()));
        let producer_id = match producer_id.trim() {
            "" => "session",
            producer_id => producer_id,
        };
        object.insert(
            "_attribution_id".into(),
            Value::String(producer_id.to_string()),
        );
        projected
    }

    /// Record a producer-owned selection for a later referential action.
    pub fn record_recall_for_producer(
        session_id: &str,
        user_id: Option<&str>,
        producer_id: &str,
        turn: u32,
        memory_ids: Vec<String>,
    ) {
        astra_memoria::memoria_runtime_state().record_recall_for_producer(
            session_id,
            user_id,
            producer_id,
            turn,
            memory_ids,
        );
    }

    pub fn complete_recall_for_producer(
        session_id: &str,
        user_id: Option<&str>,
        producer_id: &str,
        turn: u32,
        invocation_token: &str,
        memory_ids: Vec<String>,
    ) {
        astra_memoria::memoria_runtime_state().complete_recall_for_producer(
            session_id,
            user_id,
            producer_id,
            turn,
            invocation_token,
            memory_ids,
        );
    }

    /// Latest non-consuming selection receipt for a session.
    pub fn latest_recall(session_id: &str) -> Option<RecallSnapshot> {
        astra_memoria::memoria_runtime_state().latest_recall(session_id)
    }

    /// Render a compact typed selection receipt for dynamic runtime context.
    /// The envelope carries identities only; memory content remains in its
    /// producer-owned result and is never duplicated here.
    pub fn latest_selection_context(session_id: &str) -> Option<String> {
        let selection = Self::latest_recall(session_id)?;
        if selection.memory_ids.is_empty() {
            return None;
        }
        Some(
            json!({
                "schema": "astra.resource_selection.v1",
                "resource_kind": "memory",
                "source_tool": "memory",
                "source_action": "recall",
                "selection_id": selection.selection_id(),
                "selected_at_turn": selection.turn,
                "identities": selection.memory_ids,
                "instruction": "Use selection_id only for the entire result. If the preview is incomplete or the intended set is unclear, verify the records first. Never invent IDs."
            })
            .to_string(),
        )
    }

    fn resolve_selection_reference(
        op: &str,
        args: &Value,
    ) -> Result<(Value, Option<RecallSnapshot>), Value> {
        let mut resolved = args.clone();
        if op != "forget" || args.get("selection_id").is_none() {
            return Ok((resolved, None));
        }
        let target = forget_target(args).map_err(|error| {
            json!({"error": error, "error_kind": astra_core::ErrorKind::ToolInvalidArgs.as_str()})
        })?;
        let ForgetTarget::Selection(selection_id) = target else {
            return Ok((resolved, None));
        };
        let session_id = args
            .get("session_id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|session_id| !session_id.is_empty())
            .ok_or_else(|| {
                json!({
                    "error": "selection_id requires an active session_id",
                    "error_kind": astra_core::ErrorKind::ToolInvalidArgs.as_str(),
                })
            })?;
        let selection = Self::latest_recall(session_id)
            .filter(|current| current.selection_id() == selection_id)
            .ok_or_else(|| json!({
                "error": "The memory selection is no longer available. Recall just the intended records in compact view before deleting.",
                "error_kind": astra_core::ErrorKind::ToolInvalidArgs.as_str(),
            }))?;
        let Some(object) = resolved.as_object_mut() else {
            return Err(json!({
                "error": "memory arguments must be an object",
                "error_kind": astra_core::ErrorKind::ToolInvalidArgs.as_str(),
            }));
        };
        object.remove("selection_id");
        object.insert("memory_ids".to_string(), json!(selection.memory_ids));
        Ok((resolved, Some(selection)))
    }

    pub fn reset_session_process_state(session_id: &str) {
        astra_memoria::memoria_runtime_state().reset_session(session_id);
    }

    /// Post-process an explicit `recall` response for the model.
    ///
    /// 1. **Freshness suffix** appended to each memory's `content`
    ///    (e.g. ` (this week)`, ` (stale — verify first)`) — derived
    ///    from `observed_at`/`updated_at` and the memory's `trust_tier`.
    /// 2. **Per-response identity dedup**: duplicate `memory_id` values in
    ///    one backend response are reduced to the first result. A prior
    ///    session recall is deliberately not an admission filter: explicit
    ///    reads must remain repeatable and `[]` must mean a real empty result.
    ///
    /// Input `raw_text` is the HTTP body from Memoria's retrieve
    /// endpoint — expected to be a top-level array or a `{memories: [...]}` /
    /// `{items: [...]}` / `{results: [...]}` envelope. Unsupported bodies are never evidence.
    ///
    /// Pure so the wiring + the decoration logic stay testable in
    /// isolation. `returned_memory_ids` receives the unique IDs in the
    /// final (post-dedup) output so the caller can record this invocation's
    /// selection.
    pub fn decorate_recall_response(
        raw_text: &str,
        returned_memory_ids: &mut Vec<String>,
    ) -> String {
        let Ok(parsed) = serde_json::from_str(raw_text) else {
            return invalid_read("recall").to_string();
        };
        Self::decorate_recall_response_with_view(parsed, returned_memory_ids, &Value::Null, None)
    }

    fn decorate_recall_response_with_view(
        parsed: Value,
        returned_memory_ids: &mut Vec<String>,
        args: &Value,
        subject: Option<&str>,
    ) -> String {
        Self::decorate_recall(
            parsed,
            returned_memory_ids,
            args,
            subject,
            RecallHints::default(),
        )
    }

    fn decorate_recall(
        mut parsed: Value,
        returned_memory_ids: &mut Vec<String>,
        args: &Value,
        subject: Option<&str>,
        hints: RecallHints<'_>,
    ) -> String {
        if !astra_memoria::usable_read(&parsed) {
            return invalid_read("recall").to_string();
        }
        let Some(arr) = astra_memoria::strict_recall_entries_mut(&mut parsed) else {
            return invalid_read("recall").to_string();
        };
        if !valid_tool_rows(arr) {
            return invalid_read("recall").to_string();
        }
        if let Err(message) = validate_tool_recall_filters(arr, args, subject) {
            return json!({"error":message}).to_string();
        }
        // Explicit recall is repeatable. Deduplicate within this response only.
        let limit = recall_limit(args);
        retain_unique_ids(arr);
        let omitted = arr.len() > limit;
        if args["scope"] == "session" {
            // The reconciled tail may contain unrelated unranked working
            // notes. Never promote them past a ranked hit.
            arr.truncate(limit);
        } else {
            diversify_recall(
                arr,
                args["query"].as_str().unwrap_or_default(),
                limit,
                hints.git_project,
            );
        }
        let view = args
            .get("view")
            .and_then(Value::as_str)
            .unwrap_or("overview");
        for item in arr.iter_mut() {
            project_memory(item, view);
            if let Some(id) = item["memory_id"].as_str() {
                returned_memory_ids.push(id.to_owned());
                // A repeat ID can carry a correction. Never omit or demote it
                // based on identity alone; return the freshly fetched text.
                if hints.previous_ids.iter().any(|previous| previous == id) {
                    item["previously_recalled_id"] = Value::Bool(true);
                }
            }
            let days = item
                .get("observed_at")
                .or_else(|| item.get("updated_at"))
                .and_then(Value::as_str)
                .and_then(astra_turn_types::rfc3339_days_ago);
            if let Some(days) = days {
                let suffix =
                    astra_turn_types::freshness_suffix_for(days, item["trust_tier"].as_str());
                if !suffix.is_empty()
                    && let Value::String(content) = &mut item["content"]
                {
                    content.push_str(&suffix);
                }
            }
        }
        // Some backends include debug data or duplicate the full notes outside
        // the result collection. Keep the session reconciliation notice intact.
        if (view != "full" || omitted)
            && let Some(envelope) = parsed.as_object_mut()
        {
            if omitted {
                envelope.insert("has_more".into(), Value::Bool(true));
            }
            envelope.retain(|key, value| match key.as_str() {
                "memories" | "items" | "results" | "astra_memory_reconciliation" => true,
                "memory_scope" => args["scope"] == "session",
                "total" => value.is_u64(),
                "has_more" => value.is_boolean(),
                _ => false,
            });
        }
        parsed.to_string()
    }

    fn decorate_expand_response(
        raw_text: &str,
        requested_id: &str,
        requested_level: Option<&str>,
    ) -> String {
        let Ok(mut parsed) = serde_json::from_str::<Value>(raw_text) else {
            return invalid_read("expand").to_string();
        };
        if parsed.is_null()
            || (parsed["memory_id"] == requested_id
                && parsed["is_active"] == false
                && parsed["error"].is_null())
        {
            return missing_memory("expand", requested_id).to_string();
        }
        if parsed["memory_id"] != requested_id || !valid_tool_rows(std::slice::from_ref(&parsed)) {
            return invalid_read("expand").to_string();
        }
        if let Some(level) = requested_level {
            project_memory(&mut parsed, level);
            parsed["resolved_level"] = json!(level);
        }
        serde_json::to_string(&parsed).unwrap_or_else(|_| raw_text.to_string())
    }

    fn record_service_failure(&self) {
        self.circuit.record_service_failure();
    }

    fn record_service_success(&self) {
        // A valid HTTP response, including a deterministic 4xx, proves the
        // service is reachable. Clear both the failure streak and any stale
        // half-open lease so an earlier outage cannot poison later turns.
        self.circuit.record_service_success();
    }

    /// Check if the circuit breaker is open (too many consecutive failures).
    ///
    /// After a bounded cooldown exactly one caller receives a half-open probe.
    /// Its success closes the circuit; its failure starts a fresh cooldown.
    /// This keeps an outage from becoming a permanent process-wide failure.
    pub fn is_circuit_open(&self) -> bool {
        self.circuit.is_open()
    }

    /// Whitelist of agent_type values the client will forward to the
    /// Memoria backend. Kept in sync with the `agent_type` enum in the
    /// `memory` tool schema (astra-cli edge_tools). Unknown values are
    /// dropped client-side so that untrusted tool-call arguments from
    /// an LLM cannot smuggle arbitrary strings (`"../admin"`,
    /// `"' OR 1=1--"`, etc.) into request bodies even if the backend
    /// filter is misconfigured.
    const AGENT_TYPE_ALLOWLIST: &'static [&'static str] =
        &["explore", "code-review", "task", "general-purpose"];

    /// Pull an `agent_type` value out of tool args and apply the
    /// client-side allowlist. Returns `None` if the value is missing,
    /// empty, or not in [`AGENT_TYPE_ALLOWLIST`].
    fn sanitized_agent_type(args: &Value) -> Option<&str> {
        let v = args.get("agent_type").and_then(Value::as_str)?;
        let trimmed = v.trim();
        if trimmed.is_empty() {
            return None;
        }
        if Self::AGENT_TYPE_ALLOWLIST.contains(&trimmed) {
            Some(trimmed)
        } else {
            None
        }
    }

    /// Execute a memoria operation (store, retrieve, search, purge, correct, profile).
    pub async fn call(&self, op: &str, args: &Value) -> String {
        self.call_with_timeout(op, args, Duration::from_secs(10))
            .await
    }

    /// Execute a memoria operation with custom timeout.
    pub async fn call_with_timeout(&self, op: &str, args: &Value, timeout: Duration) -> String {
        let (resolved_args, selection) = match Self::resolve_selection_reference(op, args) {
            Ok(resolved) => resolved,
            Err(error) => return error.to_string(),
        };
        let args = &resolved_args;

        // Argument errors belong to the current call, not service health. Keep
        // them actionable even while the remote circuit is open and never let
        // them contribute to opening that circuit.
        if let Some(validation_error) = Self::validate_before_side_effects(op, args) {
            return validation_error.to_string();
        }

        let owner = args["user_id"].as_str();
        let mut recall_lifecycle = if op == "recall" {
            let session_id = args
                .get("session_id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let producer_id = args
                .get("_attribution_id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|producer_id| !producer_id.is_empty())
                .unwrap_or("session")
                .to_string();
            let turn = args.get("turn").and_then(Value::as_u64).unwrap_or(0) as u32;
            RecallInvocationGuard::begin(
                &session_id,
                args.get("user_id").and_then(Value::as_str),
                &producer_id,
                turn,
            )
        } else {
            None
        };

        if self.is_circuit_open() {
            return memory_unavailable(
                op,
                "Memory is temporarily unavailable. Please wait before retrying.",
            );
        }

        let tool_transport = if let Some(port) = self.memoria_port.as_ref() {
            let resolved = if op == "reflect" {
                // Candidate mode returns existing memory content, so a write
                // grant alone cannot authorize this compound operation.
                port.resolve_read_write_transport().await
            } else {
                port.resolve_tool_transport(memory_operation_requires_write(op))
                    .await
            };
            match resolved {
                Ok(Some(transport)) => Some(transport),
                Ok(None) => {
                    return json!({
                        "error": "Memory unavailable: the selected provider does not support explicit memory tools"
                    })
                    .to_string();
                }
                Err(error) => return json!({"error": error}).to_string(),
            }
        } else if self.composition_port_required {
            return json!({
                "error": "Memory service configuration is incomplete. Please contact the server administrator.",
                "code": "memory_service_misconfigured"
            })
            .to_string();
        } else {
            None
        };
        let mut transport_args = args.clone();
        if let Some(transport) = tool_transport.as_ref()
            && let Some(object) = transport_args.as_object_mut()
        {
            object.insert(
                "user_id".into(),
                Value::String(transport.owner_user_id.clone()),
            );
        }
        let args = &transport_args;

        let (endpoint, mut payload, mut auth_header, method) =
            if let Some(transport) = &tool_transport {
                let (endpoint, payload, method) =
                    Self::build_direct_request(&transport.base_url, op, args);
                if endpoint.is_empty() {
                    return payload.to_string();
                }
                (endpoint, payload, transport.authorization_header(), method)
            } else {
                match Self::build_request_transport(
                    self.cloud_base.as_deref(),
                    self.cloud_token.as_deref(),
                    op,
                    args,
                ) {
                    Ok(request) => request,
                    Err(response) => return response,
                }
            };

        // Only bind a matching explicit project. The model cannot supply a
        // raw subject ID. All response checks use the subject actually sent.
        if self.git_project.is_some()
            && let Some(name) = args.get("project").and_then(Value::as_str)
        {
            payload["subject_id"] =
                Value::String(project_subject(name, self.git_project.as_deref()));
        }

        // `build_request_transport` preserves the old `if ep.is_empty()`
        // short-circuit before we reach this point, so rejected destructive
        // calls still bypass auto-snapshot creation.
        // Auto-snapshot before destructive ops so `memory_rollback` is a
        // real recovery path. Happens AFTER validation (endpoint is
        // non-empty, required args were verified) so rejected
        // `forget`/`update` calls don't litter the snapshot store with
        // orphan `pre_*` entries. Best-effort: a snapshot failure
        // (cloud down, Memoria misconfigured) logs and continues — we'd
        // rather the op proceed than block on an unreachable snapshot
        // service. Name is deterministic so callers can find the
        // snapshot without listing: `pre_<op>_<ts_ms>`.
        if matches!(op, "forget" | "update") {
            let ts = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_millis())
                .unwrap_or(0);
            let name = pre_op_snapshot_name(op, ts);
            if let Err(e) = self
                .proxy_snapshot_create(&name, tool_transport.as_ref())
                .await
            {
                tracing::warn!(
                    target: "astra::memory::auto_snapshot",
                    op = %op,
                    error = %e,
                    "pre-op auto-snapshot failed; continuing without safety net"
                );
            }

            if let (Some(port), Some(snapshot_scope)) =
                (self.memoria_port.as_ref(), tool_transport.as_ref())
            {
                // A safety snapshot is a separate remote write. Its latency
                // must not extend the mutation's authority past a revocation
                // or silently move the mutation to an unprotected scope.
                let fresh = match port.resolve_tool_transport(true).await {
                    Ok(Some(transport)) => transport,
                    Ok(None) => {
                        return json!({"error": "Memory write authority is unavailable"})
                            .to_string();
                    }
                    Err(error) => return json!({"error": error}).to_string(),
                };
                if fresh.owner_user_id != snapshot_scope.owner_user_id
                    || fresh.base_url != snapshot_scope.base_url
                    || fresh.owner_scoped_master != snapshot_scope.owner_scoped_master
                {
                    return json!({"error":"memory_scope_violation: memory scope changed during safety snapshot"}).to_string();
                }
                auth_header = fresh.authorization_header();
            }
        }

        let Ok(client) = astra_core::net::client_builder_for_target(&endpoint)
            .timeout(timeout)
            .build()
        else {
            return memory_unavailable(op, "Could not initialize the memory client.");
        };
        let req = match method {
            HttpMethod::Get => client.get(&endpoint),
            HttpMethod::Put => client.put(&endpoint),
            HttpMethod::Post => client.post(&endpoint),
        };
        let req = req.header("Authorization", &auth_header);
        let direct_owner = if let Some(transport) = tool_transport.as_ref() {
            if let Some(payload) = payload.as_object_mut() {
                payload.remove("user_id");
            }
            Some(transport.owner_user_id.clone())
        } else {
            project_direct_memoria_scope(
                self.cloud_base.as_deref(),
                self.cloud_token.as_deref(),
                args,
                &mut payload,
            )
        };
        let req = match direct_owner {
            Some(user_id) => req.header("X-User-Id", user_id),
            None => req,
        };
        let req = match method {
            HttpMethod::Get => req.query(&payload),
            _ => req.json(&payload),
        };
        // Validate the original selection and retire matching reads atomically
        // after all remote preconditions. The guard holds no lock during I/O.
        let targets = match op {
            "forget" => match forget_target(args) {
                Ok(ForgetTarget::Ids(ids)) => ids,
                _ => return json!({"error":"Unresolved memory deletion target"}).to_string(),
            },
            "update" => args["memory_id"]
                .as_str()
                .map(String::from)
                .into_iter()
                .collect(),
            _ => Vec::new(),
        };
        let mutation = if changes_memory_records(op) {
            let state = astra_memoria::memoria_runtime_state();
            match state.begin_mutation(owner, &targets, selection.as_ref()) {
                Ok(guard) => Some(guard),
                Err(error) => {
                    return json!({
                        "error": error,
                        "error_kind": astra_core::ErrorKind::ToolInvalidArgs.as_str()
                    })
                    .to_string();
                }
            }
        } else {
            None
        };
        let response = async {
            let response = req.send().await?;
            Ok::<_, reqwest::Error>((response.status(), response.text().await?))
        }
        .await;
        drop(mutation);
        let (status, text) = match response {
            Ok(response) => response,
            Err(error) => {
                self.record_service_failure();
                if memory_operation_requires_write(op) && !error.is_connect() {
                    return unknown_write(op).to_string();
                }
                return memory_unavailable(
                    op,
                    if error.is_timeout() {
                        "The memory request timed out."
                    } else {
                        "The memory service could not be reached."
                    },
                );
            }
        };
        if memory_status_counts_toward_circuit(status) {
            self.record_service_failure();
        } else {
            self.record_service_success();
        }
        if !status.is_success() {
            if memory_operation_requires_write(op)
                && (status.is_server_error() || status == reqwest::StatusCode::REQUEST_TIMEOUT)
            {
                return unknown_write(op).to_string();
            }
            return format_memory_http_error(op, args, status, &text);
        }
        if memory_operation_requires_write(op) {
            if !valid_memory_write_status(status) {
                return unknown_write(op).to_string();
            }
        } else if status != reqwest::StatusCode::OK {
            return invalid_read(op).to_string();
        }
        if op == "profile" {
            return profile_index(&text, args["cursor"].as_str()).to_string();
        }
        if text.trim().is_empty() {
            return Self::empty_success_response(op, status).to_string();
        }
        if memory_operation_requires_write(op) {
            return match serde_json::from_str(&text) {
                Ok(response) => memory_write_receipt(op, &targets, status, response),
                Err(_) => unknown_write(op),
            }
            .to_string();
        }
        if op == "expand" {
            return Self::decorate_expand_response(
                &text,
                args["memory_id"].as_str().unwrap_or_default(),
                args.get("level").and_then(Value::as_str),
            );
        }
        if op != "recall" {
            return text;
        }

        // Validate each complete page before reconciliation can hide a
        // mismatched row by refreshing, truncating or listing an omitted ID.
        let Ok(mut response) = serde_json::from_str::<Value>(&text) else {
            return invalid_read(op).to_string();
        };
        if !astra_memoria::usable_read(&response) {
            return invalid_read(op).to_string();
        }
        let subject = payload.get("subject_id").and_then(Value::as_str);
        let strict_recall = args["scope"] == "session";
        let memory_type = args.get("memory_type").and_then(Value::as_str);
        if strict_recall
            && let Err(error) = validate_strict_recall_response(&response, args, subject)
        {
            tracing::error!(
                target: "astra::memory::scope",
                session_id = args.get("session_id").and_then(serde_json::Value::as_str).unwrap_or(""),
                error = %error,
                "strict memory recall failed scope or filter validation"
            );
            return json!({
                "error": {
                    "code": "memory_scope_violation",
                    "message": "Memory service did not confirm the requested session or filters. No results were selected."
                }
            })
            .to_string();
        }

        // Refresh same-ID results from the owner/session list and include
        // additional working rows when the ranked result has room. The server
        // proxy performs the same reconciliation for edge callers.
        if strict_recall
            && memory_type.is_none_or(|kind| kind == "working")
            && (tool_transport.is_some() || self.cloud_token.is_none())
        {
            match self
                .direct_session_working_list(args, subject, timeout, tool_transport.as_ref())
                .await
            {
                Some(working) => {
                    tracing::debug!(
                        target: "astra::memory::reconciliation",
                        session_id = args
                            .get("session_id")
                            .and_then(serde_json::Value::as_str)
                            .unwrap_or(""),
                        "strict session working list fetched"
                    );
                    astra_memoria::merge_strict_recall_working_memory(
                        &mut response,
                        &working,
                        recall_limit(args),
                    );
                }
                None => {
                    tracing::warn!(
                        target: "astra::memory::reconciliation",
                        session_id = args
                            .get("session_id")
                            .and_then(serde_json::Value::as_str)
                            .unwrap_or(""),
                        "strict session working list unavailable"
                    );
                    astra_memoria::note_strict_recall_working_unavailable(&mut response);
                }
            }
        }

        let hints = if !strict_recall && subject.is_none() && args["view"] != "full" {
            RecallHints {
                git_project: self.git_project.as_deref(),
                previous_ids: recall_lifecycle
                    .as_ref()
                    .map(|guard| guard.previous_ids.as_slice())
                    .unwrap_or_default(),
            }
        } else {
            RecallHints::default()
        };
        let mut returned_memory_ids = Vec::new();
        let decorated =
            Self::decorate_recall(response, &mut returned_memory_ids, args, subject, hints);
        // Generic tool delivery can omit whole rows from oversized results.
        // Keep the full document for recovery, but never offer a bulk
        // selection for a preview. Dropping the guard settles an empty read.
        let limit = astra_core::runtime_limits::DEFAULT_TOOL_RESULT_INLINE_CHARS;
        if let Some(lifecycle) = recall_lifecycle.as_mut()
            && (decorated.len() <= limit || decorated.chars().nth(limit).is_none())
        {
            lifecycle.complete(returned_memory_ids);
        }
        decorated
    }

    async fn direct_session_working_list(
        &self,
        args: &Value,
        subject: Option<&str>,
        timeout: Duration,
        tool_transport: Option<&astra_memoria::MemoriaToolTransport>,
    ) -> Option<Value> {
        let session_id = args.get("session_id").and_then(Value::as_str)?;
        let (base_url, authorization, user_id) = if let Some(transport) = tool_transport {
            (
                transport.base_url.clone(),
                transport.authorization_header(),
                transport.owner_user_id.clone(),
            )
        } else {
            let mem = astra_core::MemoriaSettings::from_env();
            (
                mem.base_url,
                format!("Bearer {}", mem.master_key?),
                args.get("user_id").and_then(Value::as_str)?.to_string(),
            )
        };
        let limit = recall_limit(args).min(astra_memoria::MAX_STRICT_RECALL_WORKING_ITEMS);
        let limit_text = limit.to_string();
        let url = format!("{}/v1/memories", base_url.trim_end_matches('/'));
        let client = astra_core::net::client_builder_for_target(&url)
            .timeout(timeout)
            .build()
            .ok()?;
        let mut request = client
            .get(url)
            .header("Authorization", authorization)
            .header("X-User-Id", &user_id)
            .query(&[
                ("session_id", session_id),
                ("memory_type", "working"),
                ("limit", limit_text.as_str()),
            ]);
        if let Some(subject) = subject {
            request = request.query(&[("subject_id", subject)]);
        }
        let response = request.send().await.ok()?;
        if response.status() != reqwest::StatusCode::OK {
            return None;
        }
        let page: Value = response.json().await.ok()?;
        validate_strict_recall_response(&page, args, subject).ok()?;
        Some(page)
    }

    fn build_request_transport(
        cloud_base: Option<&str>,
        cloud_token: Option<&str>,
        op: &str,
        args: &Value,
    ) -> Result<(String, Value, String, HttpMethod), String> {
        if let (Some(cloud_base), Some(token)) = (cloud_base, cloud_token)
            && let Some((endpoint, payload, method)) =
                Self::build_cloud_proxy_request(cloud_base, op, args)
        {
            if endpoint.is_empty() {
                return Err(payload.to_string());
            }
            return Ok((endpoint, payload, format!("Bearer {token}"), method));
        }

        let mem = astra_core::MemoriaSettings::from_env();
        let key = match mem.master_key {
            Some(k) => k,
            None => {
                return Err(
                    json!({
                        "error": "Memory is not configured for this local execution path: MEMORIA_MASTER_KEY is not set.",
                        "code": "local_memory_not_configured",
                        "hint": "For a local Memoria deployment, configure its endpoint and MEMORIA_MASTER_KEY. To use cloud memory, connect this client to your Astra server; memory sharing is configured separately in Memoria Settings → Connected apps → Astra Cloud → Memory sharing settings."
                    })
                    .to_string(),
                );
            }
        };
        let (ep, pl, m) = Self::build_direct_request(&mem.base_url, op, args);
        if ep.is_empty() {
            return Err(pl.to_string());
        }
        Ok((ep, pl, format!("Bearer {key}"), m))
    }

    fn build_cloud_proxy_request(
        cloud_base: &str,
        op: &str,
        args: &Value,
    ) -> Option<(String, Value, HttpMethod)> {
        let (direct_endpoint, payload, method) = Self::build_direct_request("", op, args);
        if direct_endpoint.is_empty() {
            return Some((String::new(), payload, method));
        }
        let endpoint = if op == "expand" {
            let id = direct_endpoint.strip_prefix("/v1/memories/")?;
            format!("{cloud_base}/memory/expand/{id}")
        } else if direct_endpoint == "/v1/memories" {
            match method {
                HttpMethod::Get => format!("{cloud_base}/memory/list"),
                _ => format!("{cloud_base}/memory/store"),
            }
        } else if direct_endpoint == "/v1/memories/retrieve" {
            format!("{cloud_base}/memory/retrieve")
        } else if direct_endpoint == "/v1/memories/search" {
            format!("{cloud_base}/memory/search")
        } else if direct_endpoint == "/v1/memories/purge" {
            format!("{cloud_base}/memory/purge")
        } else if direct_endpoint == "/v1/reflect" {
            format!("{cloud_base}/memory/reflect")
        } else if let Some(memory_id) = direct_endpoint
            .strip_prefix("/v1/memories/")
            .and_then(|tail| tail.strip_suffix("/correct"))
        {
            format!("{cloud_base}/memory/correct/{memory_id}")
        } else {
            let memory_id = direct_endpoint
                .strip_prefix("/v1/memories/")?
                .strip_suffix("/feedback")?;
            format!("{cloud_base}/memory/feedback/{memory_id}")
        };
        Some((endpoint, payload, method))
    }

    async fn proxy_snapshot_create(
        &self,
        name: &str,
        tool_transport: Option<&astra_memoria::MemoriaToolTransport>,
    ) -> Result<(), String> {
        if let Some(transport) = tool_transport {
            let url = format!("{}/v1/snapshots", transport.base_url.trim_end_matches('/'));
            let client = astra_core::net::client_builder_for_target(&url)
                .timeout(Duration::from_secs(5))
                .build()
                .map_err(|e| format!("build client: {e}"))?;
            let response = client
                .post(url)
                .header("Authorization", transport.authorization_header())
                .header("X-User-Id", &transport.owner_user_id)
                .json(&json!({"name": name}))
                .send()
                .await
                .map_err(snapshot_transport_error)?;
            if response.status().is_success() {
                return Ok(());
            }
            let status = response.status();
            return Err(format!("memoria snapshot request failed: status={status}"));
        }
        let Some((cloud_base, token)) = self.cloud_base.as_deref().zip(self.cloud_token.as_deref())
        else {
            // Legacy standalone transports have unstructured diagnostics.
            // This best-effort pre-op caller logs only a local failure marker.
            return memoria_snapshot_create(name)
                .await
                .map(|_| ())
                .map_err(|_| "memoria snapshot request failed".to_string());
        };
        let client = astra_core::net::client_builder_for_target(cloud_base)
            .timeout(Duration::from_secs(5))
            .build()
            .map_err(|e| format!("build client: {e}"))?;
        let resp = client
            .post(format!("{cloud_base}/memory/snapshots"))
            .header("Authorization", format!("Bearer {token}"))
            .json(&json!({ "name": name }))
            .send()
            .await
            .map_err(snapshot_transport_error)?;
        if resp.status().is_success() {
            Ok(())
        } else {
            let status = resp.status();
            Err(format!("memoria snapshot request failed: status={status}"))
        }
    }

    fn empty_success_response(op: &str, status: reqwest::StatusCode) -> Value {
        match op {
            "recall" | "expand" => invalid_read(op),
            _ if status == reqwest::StatusCode::ACCEPTED && memory_operation_requires_write(op) => {
                json!({"status":"accepted"})
            }
            "remember" | "update" | "forget" | "reflect" => unknown_write(op),
            "feedback" => json!({
                "status": "completed",
                "message": "memory feedback recorded",
            }),
            _ => json!({"status": "completed"}),
        }
    }

    /// Map an LLM-facing v2 cognitive verb (`op`) to a concrete Memoria
    /// v1 HTTP request.
    ///
    /// The LLM only ever sees v2 verbs: `remember`, `recall`, `expand`,
    /// `forget`, `update`, `reflect`, `profile`, `feedback`.
    /// Runtime translates each to the v1 endpoint with the appropriate
    /// body shape. Reflection requests candidates for the calling model.
    ///
    /// Returns `(endpoint, payload, method)`. An empty `endpoint` signals
    /// "client-side only, return `payload` verbatim as the tool output"
    /// (used for validation errors).
    pub fn build_direct_request(base: &str, op: &str, args: &Value) -> (String, Value, HttpMethod) {
        let inject_identity = |pl: &mut Value| {
            if let Some(obj) = pl.as_object_mut() {
                if let Some(sid) = args.get("session_id").and_then(Value::as_str) {
                    obj.insert("session_id".to_string(), json!(sid));
                }
                if let Some(uid) = args.get("user_id").and_then(Value::as_str) {
                    obj.insert("user_id".to_string(), json!(uid));
                }
            }
        };
        match op {
            "remember" => {
                let content = args.get("content").and_then(Value::as_str).unwrap_or("");
                if content.trim().is_empty() {
                    return (
                        String::new(),
                        json!({"error": "memory(action=remember) requires `content`"}),
                        HttpMethod::Post,
                    );
                }
                if contains_sensitive_memory_content(content) {
                    return (
                        String::new(),
                        json!({"error":
                            "memory(action=remember) refused sensitive-looking content; do not store secrets, credentials, or tokens"}),
                        HttpMethod::Post,
                    );
                }
                let raw_type = args
                    .get("memory_type")
                    .and_then(Value::as_str)
                    .unwrap_or("semantic");

                use astra_prompts::memory_types::{MemoryCategory, encode};
                // Public types never assert a trust level. Only an internal
                // category carries a predefined origin, prefix and tag.
                let category = MemoryCategory::from_name(raw_type);
                let (resolved_type, mut payload) = match category {
                    Some(category) => (
                        category.memoria_type(),
                        json!({"content":encode(category, content), "trust_tier":category.trust_tier()}),
                    ),
                    None => (raw_type, json!({"content":content})),
                };
                payload["memory_type"] = json!(resolved_type);

                // Memoria deduplicates within a subject. This is not an access boundary.
                if let Some(name) = args.get("project").and_then(Value::as_str) {
                    let subject = project_subject(name, None);
                    payload["subject_id"] = Value::String(subject);
                }

                if let Some(imp) = args.get("importance").and_then(Value::as_f64) {
                    payload["extra_metadata"]["importance"] = json!(imp);
                }

                // Tags: explicit caller tags plus the category tag used by
                // the memory API.
                let mut tags: Vec<Value> = args
                    .get("tags")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                if let Some(tag) = category.map(MemoryCategory::v2_tag)
                    && !tags.iter().any(|t| t.as_str() == Some(tag))
                {
                    tags.push(json!(tag));
                }

                if !tags.is_empty() {
                    payload["extra_metadata"]["tags"] = Value::Array(tags);
                }

                if let Some(at) = Self::sanitized_agent_type(args) {
                    payload["agent_type"] = json!(at);
                }
                inject_identity(&mut payload);

                // Session-scoped memory types MUST carry a session_id so
                // Memoria's governance can archive / isolate them. Without
                // it the row becomes orphaned and never cleans up.
                let has_sid = payload
                    .get("session_id")
                    .and_then(Value::as_str)
                    .is_some_and(|s| !s.is_empty());
                if matches!(resolved_type, "working" | "episodic") && !has_sid {
                    return (
                        String::new(),
                        json!({"error": format!(
                            "memory(action=remember, memory_type=\"{resolved_type}\") requires \
                             `session_id` for session-scoped isolation; the dispatcher must inject it"
                        )}),
                        HttpMethod::Post,
                    );
                }

                (format!("{base}/v1/memories"), payload, HttpMethod::Post)
            }
            // ── recall → v1 retrieve (`POST /v1/memories/retrieve`) ──────
            //
            // v2 collapses `retrieve` + `search` into a single `recall`.
            // Both v1 endpoints share the same request/response shape,
            // so we always hit `/v1/memories/retrieve` (the hybrid path).
            "recall" => {
                let query = args.get("query").and_then(Value::as_str).unwrap_or("");
                let limit = recall_limit(args);
                // One bounded window gives duplicate hits room to yield to a
                // distinct match. Strict session reconciliation owns its limit
                // (including omitted IDs); never widen its request.
                let top_k = if args["scope"] == "session" {
                    limit
                } else {
                    (2 * limit).min(astra_memoria::MAX_STRICT_RECALL_RESULTS)
                };
                let mut pl = json!({"query": query, "top_k": top_k});
                inject_identity(&mut pl);
                if let Some(kind) = args.get("memory_type").and_then(Value::as_str) {
                    pl["memory_types"] = json!([kind]);
                }
                if let Some(name) = args.get("project").and_then(Value::as_str) {
                    let subject = project_subject(name, None);
                    pl["subject_id"] = Value::String(subject);
                }
                // v2 `scope` → v1 `session_scope`. Memoria v1 understands
                // "prefer" (rank session matches higher, still surface
                // cross-session) and "only" (strict session isolation).
                // v2 only exposes a binary `scope`:
                //   - "session" → "only" (strict)
                //   - "all" (default) → no scope header (v1 default is "prefer"
                //     when session_id is present, otherwise unscoped).
                // `session_scope` + `session_id` is a hard pair in v1; we
                // forward scope only when session_id is already present.
                let has_sid = pl
                    .get("session_id")
                    .and_then(Value::as_str)
                    .is_some_and(|s| !s.is_empty());
                if let Some(scope) = args.get("scope").and_then(Value::as_str) {
                    match scope {
                        "session" if has_sid => {
                            pl["session_scope"] = json!("only");
                        }
                        "session" => {
                            // Can't enforce strict session-scope without a
                            // session id; fail loud so callers catch it
                            // instead of silently downgrading to unscoped.
                            return (
                                String::new(),
                                json!({"error":
                                    "memory(action=recall, scope=\"session\") requires an active session_id"}),
                                HttpMethod::Post,
                            );
                        }
                        _ => {}
                    }
                }
                if let Some(at) = Self::sanitized_agent_type(args) {
                    pl["agent_type"] = json!(at);
                }
                (format!("{base}/v1/memories/retrieve"), pl, HttpMethod::Post)
            }
            // ── expand → v1 GET memory by id (`GET /v1/memories/:id`) ────
            //
            // v2 has abstract / overview / detail / linked levels; v1
            // stores flat content. For now we fetch the full row; the
            // dispatcher downgrades according to `level`.
            "expand" => match args.get("memory_id").and_then(Value::as_str) {
                Some(mid) if astra_memoria::validate_memory_id(mid).is_ok() => (
                    format!("{base}/v1/memories/{}", memory_id_segment(mid)),
                    json!({}),
                    HttpMethod::Get,
                ),
                _ => (
                    String::new(),
                    json!({"error": "memory(action=expand) requires `memory_id`"}),
                    HttpMethod::Post,
                ),
            },
            // ── forget → v1 purge (`POST /v1/memories/purge`) ────────────
            //
            // `reason` is REQUIRED at the runtime boundary. Destructive
            // ops without a stated reason rot the audit trail — the LLM
            // must declare *why* it's purging so a future inspector can
            // understand how the state evolved. (The schema also marks
            // it required for this action; the runtime is the second
            // line of defense.)
            "forget" => {
                let reason = args
                    .get("reason")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty());
                let Some(reason) = reason else {
                    return (
                        String::new(),
                        json!({"error":
                            "memory(action=forget) requires a non-empty `reason` (audit trail)"}),
                        HttpMethod::Post,
                    );
                };
                let pl = match forget_target(args) {
                    Ok(ForgetTarget::Ids(ids)) => json!({"memory_ids":ids,"reason":reason}),
                    Ok(ForgetTarget::Selection(_)) => {
                        return (
                            String::new(),
                            json!({"error":"Resolve selection before deletion"}),
                            HttpMethod::Post,
                        );
                    }
                    Err(error) => return (String::new(), json!({"error":error}), HttpMethod::Post),
                };
                (format!("{base}/v1/memories/purge"), pl, HttpMethod::Post)
            }
            "update" => {
                let (id, content, reason) = match correction_fields(args) {
                    Ok(fields) => fields,
                    Err(error) => return (String::new(), error, HttpMethod::Post),
                };
                let mut payload = json!({"new_content": content, "reason": reason});
                inject_identity(&mut payload);
                (
                    format!("{base}/v1/memories/{}/correct", memory_id_segment(id)),
                    payload,
                    HttpMethod::Put,
                )
            }
            // ── feedback → v1 feedback (`POST /v1/memories/:id/feedback`) ─
            "feedback" => {
                let mid = args.get("memory_id").and_then(Value::as_str).unwrap_or("");
                let signal = args.get("signal").and_then(Value::as_str).unwrap_or("");
                if astra_memoria::validate_memory_id(mid).is_err() || signal.is_empty() {
                    return (
                        String::new(),
                        json!({"error":
                            "memory(action=feedback) requires `memory_id` and `signal` (useful|irrelevant|outdated|wrong)"}),
                        HttpMethod::Post,
                    );
                }
                let mut pl = json!({"signal": signal});
                if let Some(ctx) = args.get("context").and_then(Value::as_str) {
                    pl["context"] = json!(ctx);
                }
                (
                    format!("{base}/v1/memories/{}/feedback", memory_id_segment(mid)),
                    pl,
                    HttpMethod::Post,
                )
            }
            // ── reflect → v1 reflect (`POST /v1/reflect`) ────────────────
            "reflect" => {
                // Let the calling model decide what to save. Memoria's default
                // mode can invoke another model and silently replace notes.
                let mut pl = json!({"mode":"candidates"});
                inject_identity(&mut pl);
                (format!("{base}/v1/reflect"), pl, HttpMethod::Post)
            }
            // Account preferences span sessions. The transport owns identity.
            "profile" => {
                let mut params = json!({"memory_type":"profile","limit":PROFILE_INDEX_LIMIT});
                if let Some(cursor) = args.get("cursor") {
                    params["cursor"] = cursor.clone();
                }
                (format!("{base}/v1/memories"), params, HttpMethod::Get)
            }
            _ => (
                String::new(),
                json!({"error": format!("Unknown memory action: {op}")}),
                HttpMethod::Post,
            ),
        }
    }

    /// Validate caller-owned arguments without consulting service health.
    /// Entry points with a longer-lived circuit should run this first so an
    /// open circuit cannot hide a deterministic, actionable request error.
    pub fn validate_before_side_effects(op: &str, args: &Value) -> Option<Value> {
        if args.get("trust_tier").is_some() {
            return Some(json!({"error":"Omit trust_tier. The memory service manages trust."}));
        }
        if let Some(project) = args.get("project")
            && (!matches!(op, "remember" | "recall")
                || !project.as_str().is_some_and(valid_project))
        {
            return Some(
                json!({"error":"Use project with remember or recall and a non-sensitive project name of up to 120 characters."}),
            );
        }
        if let Some(cursor) = args.get("cursor")
            && (op != "profile"
                || !cursor
                    .as_str()
                    .is_some_and(astra_memoria::valid_list_cursor))
        {
            return Some(
                json!({"error":"Use cursor only with profile. Copy next_cursor from the preceding page."}),
            );
        }
        if args.get("tags_add").is_some()
            || args.get("tags_remove").is_some()
            || (op != "remember"
                && (args.get("tags").is_some() || args.get("importance").is_some()))
        {
            return Some(
                json!({"error":"Only remember accepts tags and importance. Update changes content only."}),
            );
        }
        if args
            .get("importance")
            .is_some_and(|v| !v.as_f64().is_some_and(|n| (0.0..=1.0).contains(&n)))
        {
            return Some(json!({"error":"Use a numeric importance between 0 and 1."}));
        }
        if args.get("tags").is_some_and(|v| {
            !v.as_array().is_some_and(|tags| {
                tags.iter().all(|tag| {
                    tag.as_str().is_some_and(|s| {
                        !s.trim().is_empty() && !contains_sensitive_memory_content(s)
                    })
                })
            })
        }) {
            return Some(json!({"error":"Use nonempty text tags without sensitive information."}));
        }
        match op {
            "remember" if args.get("scope").is_some() => Some(
                json!({"error":"scope filters recall only. Use memory_type=working for session notes. Include the project in content for durable project decisions."}),
            ),
            "profile"
                if args.get("query").is_some()
                    || args
                        .get("memory_type")
                        .is_some_and(|kind| kind != "profile") =>
            {
                Some(
                    json!({"error":"Profile browses a short preference index. Use recall with a query and optional memory_type to search."}),
                )
            }
            "profile" if args.get("scope").is_some_and(|scope| scope != "all") => Some(
                json!({"error":"Profile spans sessions. Use recall with memory_type=profile and scope=session for this session only."}),
            ),
            "recall" => {
                if args.get("memory_type").is_some_and(|kind| {
                    !kind.as_str().is_some_and(|name| {
                        astra_prompts::memory_types::SUPPORTED_MEMORIA_TYPES.contains(&name)
                    })
                }) {
                    return Some(
                        json!({"error":"Choose a supported memory_type or omit it to recall all types."}),
                    );
                }
                astra_memoria::validate_recall_filters(args)
                    .err()
                    .map(|error| json!({"error": error}))
            }
            "remember" => {
                let content = args.get("content").and_then(Value::as_str).unwrap_or("");
                if content.trim().is_empty() {
                    return Some(json!({"error": "memory(action=remember) requires `content`"}));
                }
                if contains_sensitive_memory_content(content) {
                    return Some(json!({"error":
                        "memory(action=remember) refused sensitive-looking content; do not store secrets, credentials, or tokens"}));
                }
                None
            }
            "forget" => {
                let reason = args
                    .get("reason")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty());
                if reason.is_none() {
                    return Some(json!({"error":
                        "memory(action=forget) requires a non-empty `reason` (audit trail)"}));
                }
                forget_target(args)
                    .err()
                    .map(|error| json!({"error":error}))
            }
            "update" => correction_fields(args).err(),
            _ => None,
        }
    }
}

fn correction_fields(args: &Value) -> Result<(&str, &str, &str), Value> {
    let Some(reason) = args["reason"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return Err(
            json!({"error":"memory(action=update) requires a non-empty reason for the correction"}),
        );
    };
    let Some(content) = args["content"].as_str().filter(|s| !s.trim().is_empty()) else {
        return Err(
            json!({"error":"Provide the complete corrected note in content. Use forget for deletion."}),
        );
    };
    if contains_sensitive_memory_content(content) {
        return Err(
            json!({"error":"memory(action=update) refused sensitive-looking content; do not store secrets, credentials, or tokens"}),
        );
    }
    let id = crate::memory_tool_contract::correction_target(args)
        .map_err(|error| json!({"error":error}))?;
    Ok((id, content, reason))
}

/// Build a one-shot Memoria HTTP client + auth header.
pub fn memoria_oneshot_client(timeout_secs: u64) -> Option<(reqwest::Client, String, String)> {
    let mem = astra_core::MemoriaSettings::from_env();
    let key = mem.master_key?;
    let client = astra_core::net::client_builder_for_target(&mem.base_url)
        .timeout(Duration::from_secs(timeout_secs))
        .build()
        .ok()?;
    Some((client, mem.base_url, key))
}

// ── Cloud memory helpers (shared between CLI and server) ────────────────

/// Generic Memoria API request for cloud management operations.
pub async fn memoria_cloud_request(
    method: HttpMethod,
    path: &str,
    timeout_secs: u64,
    body: Option<serde_json::Value>,
) -> Result<String, String> {
    let (client, base, key) =
        memoria_oneshot_client(timeout_secs).ok_or("Memoria not configured")?;
    let url = format!("{base}{path}");
    let req = match method {
        HttpMethod::Get => client.get(&url),
        HttpMethod::Put => client.put(&url),
        HttpMethod::Post => client.post(&url),
    };
    let req = req.header("Authorization", format!("Bearer {key}"));
    let req = if let Some(b) = body {
        req.json(&b)
    } else {
        req
    };
    let resp = req
        .send()
        .await
        .map_err(|e| format!("request failed: {e}"))?;
    let status = resp.status();
    let resp_body = resp.text().await.unwrap_or_default();
    if status.is_success() {
        Ok(resp_body)
    } else {
        Err(format!("({status}) {resp_body}"))
    }
}

/// Build the deterministic snapshot name used by the auto-snapshot
/// that brackets `forget` / `update`. Pure; returns `pre_<op>_<ms>`.
pub fn pre_op_snapshot_name(op: &str, ts_ms: u128) -> String {
    format!("pre_{op}_{ts_ms}")
}

pub async fn memoria_snapshot_create(name: &str) -> Result<String, String> {
    astra_memoria::validate_snapshot_name(name).map_err(str::to_owned)?;
    memoria_cloud_request(
        HttpMethod::Post,
        "/v1/snapshots",
        5,
        Some(json!({"name": name})),
    )
    .await
}
pub async fn memoria_snapshot_rollback(name: &str) -> Result<String, String> {
    memoria_cloud_request(
        HttpMethod::Post,
        &format!("/v1/snapshots/{name}/rollback"),
        10,
        None,
    )
    .await
}
pub async fn memoria_snapshot_diff(name: &str) -> Result<String, String> {
    memoria_cloud_request(
        HttpMethod::Get,
        &format!("/v1/snapshots/{name}/diff"),
        5,
        None,
    )
    .await
}
pub async fn memoria_snapshots_list() -> Result<String, String> {
    memoria_cloud_request(HttpMethod::Get, "/v1/snapshots", 5, None).await
}
pub async fn memoria_branch_create(name: &str) -> Result<String, String> {
    memoria_cloud_request(
        HttpMethod::Post,
        "/v1/branches",
        5,
        Some(json!({"name": name})),
    )
    .await
}
pub async fn memoria_branch_checkout(name: &str) -> Result<String, String> {
    memoria_cloud_request(
        HttpMethod::Post,
        &format!("/v1/branches/{name}/checkout"),
        5,
        None,
    )
    .await
}
pub async fn memoria_branch_merge(name: &str) -> Result<String, String> {
    memoria_cloud_request(
        HttpMethod::Post,
        &format!("/v1/branches/{name}/merge"),
        5,
        None,
    )
    .await
}
pub async fn memoria_branch_diff(name: &str) -> Result<String, String> {
    memoria_cloud_request(
        HttpMethod::Get,
        &format!("/v1/branches/{name}/diff"),
        5,
        None,
    )
    .await
}
pub async fn memoria_branches_list() -> Result<String, String> {
    memoria_cloud_request(HttpMethod::Get, "/v1/branches", 5, None).await
}
pub async fn memoria_health() -> Result<String, String> {
    memoria_cloud_request(HttpMethod::Get, "/v1/health/analyze", 5, None).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use serial_test::serial;
    use wiremock::matchers::{header, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    struct ToolTransportPort {
        transport: astra_memoria::MemoriaToolTransport,
        admission: Arc<std::sync::Mutex<Vec<bool>>>,
        denied: Option<bool>,
        write_owner: Option<String>,
        after_snapshot: Option<(
            Arc<std::sync::atomic::AtomicBool>,
            Result<astra_memoria::MemoriaToolTransport, String>,
        )>,
    }

    #[test]
    fn explicit_memory_operations_request_the_correct_access_level() {
        for operation in ["recall", "expand", "profile"] {
            assert!(!memory_operation_requires_write(operation), "{operation}");
        }
        for operation in ["remember", "forget", "update", "reflect", "feedback"] {
            assert!(memory_operation_requires_write(operation), "{operation}");
        }
    }

    #[test]
    fn memory_error_marker_ignores_json_null() {
        assert!(!memoria_output_is_error(r#"{"error":null,"status":"ok"}"#));
        assert!(memoria_output_is_error(r#"{"error":"denied"}"#));
    }

    #[async_trait::async_trait]
    impl astra_memoria::MemoriaPort for ToolTransportPort {
        async fn resolve_tool_transport(
            &self,
            write: bool,
        ) -> Result<Option<astra_memoria::MemoriaToolTransport>, String> {
            self.admission.lock().unwrap().push(write);
            // Keep grant dispatch and completion independently observable.
            tokio::task::yield_now().await;
            if write
                && let Some((snapshotted, refreshed)) = &self.after_snapshot
                && snapshotted.load(std::sync::atomic::Ordering::SeqCst)
            {
                return refreshed.clone().map(Some);
            }
            if self.denied == Some(write) {
                return Err("memory operation is disabled".into());
            }
            let mut transport = self.transport.clone();
            if write && let Some(owner) = &self.write_owner {
                transport.owner_user_id = owner.clone();
            }
            Ok(Some(transport))
        }

        async fn retrieve_ext(
            &self,
            _query: &str,
            _session_id: Option<&str>,
            _top_k: usize,
            _filter_session: bool,
        ) -> Result<Vec<astra_memoria::MemoriaMemory>, astra_memoria::MemoriaOperationError>
        {
            unreachable!("the prompt-facing gateway resolves raw tool transport")
        }
    }

    #[tokio::test]
    async fn destructive_memory_tools_refresh_authority_after_the_safety_snapshot() {
        use std::sync::atomic::{AtomicBool, Ordering};
        for operation in ["forget", "update"] {
            for outcome in ["revoked", "changed scope", "rotated key"] {
                let server = MockServer::start().await;
                let snapshot_completed = Arc::new(AtomicBool::new(false));
                let received_snapshot = snapshot_completed.clone();
                Mock::given(method("POST"))
                    .and(path("/v1/snapshots"))
                    .and(header("authorization", "Memoria-Owner old-key"))
                    .respond_with(move |_: &wiremock::Request| {
                        received_snapshot.store(true, Ordering::SeqCst);
                        ResponseTemplate::new(201)
                    })
                    .expect(1)
                    .mount(&server)
                    .await;
                let initial = astra_memoria::MemoriaToolTransport {
                    base_url: server.uri(),
                    credential: "old-key".into(),
                    owner_user_id: "test-owner".into(),
                    owner_scoped_master: true,
                };
                let mut refreshed = initial.clone();
                refreshed.credential = "new-key".into();
                if outcome == "changed scope" {
                    refreshed.owner_user_id = "other-owner".into();
                }
                let result = if outcome == "revoked" {
                    Err("memory write access revoked".into())
                } else {
                    Ok(refreshed)
                };
                let admitted = outcome == "rotated key";
                let (verb, route) = if operation == "forget" {
                    ("POST", "/v1/memories/purge")
                } else {
                    ("PUT", "/v1/memories/test-memory/correct")
                };
                Mock::given(method(verb))
                    .and(path(route))
                    .and(header("authorization", "Memoria-Owner new-key"))
                    .and(header("x-user-id", "test-owner"))
                    .respond_with(
                        ResponseTemplate::new(200)
                            .set_body_json(json!({"memory_id":"test-memory","purged":1})),
                    )
                    .expect(u64::from(admitted))
                    .mount(&server)
                    .await;
                let admission = Arc::new(std::sync::Mutex::new(Vec::new()));
                let gateway = MemoriaToolGateway::new(None, None).with_memoria_port(Arc::new(
                    ToolTransportPort {
                        transport: initial,
                        admission: admission.clone(),
                        denied: None,
                        write_owner: None,
                        after_snapshot: Some((snapshot_completed, result)),
                    },
                ));
                let output = gateway.call(operation, &json!({
                    "memory_id":"test-memory", "content":"updated text", "reason":"user correction"
                })).await;
                assert_eq!(
                    memoria_output_is_error(&output),
                    !admitted,
                    "{operation} {outcome}: {output}"
                );
                assert_eq!(*admission.lock().unwrap(), vec![true, true]);
                assert_eq!(
                    server.received_requests().await.unwrap().len(),
                    1 + usize::from(admitted)
                );
                server.verify().await;
            }
        }
    }

    #[tokio::test]
    async fn write_tools_expose_only_receipts_without_requiring_read_access() {
        for denied in [Some(false), None] {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/v1/snapshots"))
                .respond_with(ResponseTemplate::new(201))
                .expect(2)
                .mount(&server)
                .await;
            let cases = [
                (
                    "remember",
                    "POST",
                    "/v1/memories",
                    json!({"content":"new fact"}),
                    json!({"memory_id":"mem-after","content":"new fact","extra_metadata":{"structured_content":"PRIVATE-EXISTING-FACT"},"session_id":"PRIVATE-EXISTING-SESSION"}),
                    json!({"status":"completed","memory_id":"mem-after"}),
                ),
                (
                    "update",
                    "PUT",
                    "/v1/memories/mem-before/correct",
                    json!({"memory_id":"mem-before","content":"corrected fact","reason":"user correction"}),
                    json!({"memory_id":"mem-after","content":"corrected fact","extra_metadata":{"structured_content":"PRIVATE-EXISTING-FACT"},"session_id":"PRIVATE-EXISTING-SESSION"}),
                    json!({"status":"completed","memory_id":"mem-after","replaces_memory_id":"mem-before"}),
                ),
                (
                    "forget",
                    "POST",
                    "/v1/memories/purge",
                    json!({"memory_id":"mem-before","reason":"user request"}),
                    json!({"purged":1,"requested_count":1,"unresolved_count":0,"snapshot_name":"pre_purge_fixture","content":"PRIVATE-EXISTING-FACT","warning":"PRIVATE-EXISTING-FACT"}),
                    json!({"status":"completed","deleted_count":1,"requested_count":1,"unresolved_count":0,"identity_resolution":"all_requested_confirmed","snapshot_name":"pre_purge_fixture","warning":"The memory service reported a purge warning. Check the result before retrying."}),
                ),
                (
                    "feedback",
                    "POST",
                    "/v1/memories/mem-before/feedback",
                    json!({"memory_id":"mem-before","signal":"useful"}),
                    json!({"feedback_id":"feedback-receipt","memory_id":"mem-before","signal":"useful","content":"PRIVATE-EXISTING-FACT"}),
                    json!({"status":"completed","feedback_id":"feedback-receipt","memory_id":"mem-before"}),
                ),
            ];
            let admission = Arc::new(std::sync::Mutex::new(Vec::new()));
            let gateway = MemoriaToolGateway::new(None, None).with_memoria_port(Arc::new(
                ToolTransportPort {
                    transport: astra_memoria::MemoriaToolTransport {
                        base_url: server.uri(),
                        credential: "fixture-key".into(),
                        owner_user_id: "fixture-owner".into(),
                        owner_scoped_master: true,
                    },
                    admission: admission.clone(),
                    denied,
                    write_owner: None,
                    after_snapshot: None,
                },
            ));
            for (op, verb, endpoint, args, backend, expected) in cases {
                Mock::given(method(verb))
                    .and(path(endpoint))
                    .and(header("authorization", "Memoria-Owner fixture-key"))
                    .and(header("x-user-id", "fixture-owner"))
                    .respond_with(ResponseTemplate::new(200).set_body_json(backend))
                    .expect(1)
                    .mount(&server)
                    .await;
                let output = gateway.call(op, &args).await;
                assert!(!memoria_output_is_error(&output), "{op}: {output}");
                assert!(
                    !output.contains("PRIVATE-EXISTING"),
                    "{op} leaked stored data"
                );
                assert_eq!(serde_json::from_str::<Value>(&output).unwrap(), expected);
            }
            assert_eq!(*admission.lock().unwrap(), vec![true; 6]);
            server.verify().await;
        }
    }

    #[tokio::test]
    async fn write_receipt_errors_do_not_disclose_backend_content() {
        for (status, body, service_failure) in [
            (
                200,
                r#"{"error":{"content":"PRIVATE-EXISTING-FACT"}}"#,
                false,
            ),
            (200, "PRIVATE-EXISTING-FACT: invalid JSON", true),
            (400, r#"{"detail":"PRIVATE-EXISTING-FACT"}"#, false),
            (401, "PRIVATE-EXISTING-FACT: invalid credential", false),
            (403, "Blocked: dsn_password PRIVATE-EXISTING-FACT", false),
            (403, "PRIVATE-EXISTING-FACT: write grant denied", false),
            (408, "PRIVATE-EXISTING-FACT", true),
            (429, "PRIVATE-EXISTING-FACT", true),
            (503, r#"{"detail":"PRIVATE-EXISTING-FACT"}"#, true),
        ] {
            let server = MockServer::start().await;
            let (operation, verb, endpoint, args) = if body.starts_with("Blocked:") {
                Mock::given(method("POST"))
                    .and(path("/memory/snapshots"))
                    .respond_with(ResponseTemplate::new(201))
                    .expect(1)
                    .mount(&server)
                    .await;
                (
                    "update",
                    "PUT",
                    "/memory/correct/test-record",
                    json!({"memory_id":"test-record", "content":"mysql://tester:synthetic@host.local/db", "reason":"correction"}),
                )
            } else {
                (
                    "remember",
                    "POST",
                    "/memory/store",
                    json!({"content":"new fact"}),
                )
            };
            Mock::given(method(verb))
                .and(path(endpoint))
                .respond_with(ResponseTemplate::new(status).set_body_string(body))
                .expect(1)
                .mount(&server)
                .await;
            let gateway = MemoriaToolGateway::new(Some(server.uri()), Some("fixture-key".into()));
            let output = gateway.call(operation, &args).await;
            assert!(memoria_output_is_error(&output), "{status}: {output}");
            assert!(
                !output.contains("PRIVATE-EXISTING"),
                "{status} leaked stored data"
            );
            assert_eq!(
                memory_output_indicates_service_failure(&output),
                service_failure
            );
            let receipt: Value = serde_json::from_str(&output).unwrap();
            if service_failure {
                assert_eq!(receipt["error"]["code"], "memory_service_failure");
                assert!(
                    receipt["error"]["recovery"]
                        .as_str()
                        .unwrap()
                        .contains("Verify")
                );
            }
            if status == 403 {
                let recovery = receipt["error"]["recovery"].as_str().unwrap();
                assert!(recovery.contains("access") && recovery.contains("content"));
            }
            if status == 401 {
                assert!(
                    receipt["error"]["recovery"]
                        .as_str()
                        .unwrap()
                        .contains("credential")
                );
            }
            server.verify().await;
        }
    }

    #[tokio::test]
    #[serial]
    async fn snapshot_errors_omit_upstream_content_before_logging() {
        for mode in ["proxy", "direct", "legacy"] {
            let direct = mode == "direct";
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path(if direct || mode == "legacy" {
                    "/v1/snapshots"
                } else {
                    "/memory/snapshots"
                }))
                .respond_with(ResponseTemplate::new(503).set_body_string("PRIVATE-EXISTING-FACT"))
                .expect(1)
                .mount(&server)
                .await;
            let _env =
                (mode == "legacy").then(|| MemoriaEnvGuard::set(&server.uri(), "fixture-key"));
            let gateway = if mode == "legacy" {
                MemoriaToolGateway::new(None, None)
            } else {
                MemoriaToolGateway::new(Some(server.uri()), Some("fixture-key".into()))
            };
            let transport = astra_memoria::MemoriaToolTransport {
                base_url: server.uri(),
                credential: "fixture-key".into(),
                owner_user_id: "fixture-owner".into(),
                owner_scoped_master: true,
            };
            let error = gateway
                .proxy_snapshot_create("pre_update_fixture", direct.then_some(&transport))
                .await
                .unwrap_err();
            assert!(mode == "legacy" || error.contains("503"));
            assert!(!error.contains("PRIVATE-EXISTING"));
            assert!(!error.contains(&server.uri()));
            server.verify().await;
        }
    }

    #[tokio::test]
    async fn update_requires_a_confirmed_identity_to_report_completion() {
        let missing = unknown_write("update");
        for (status, body, expected) in [
            (200, "{}", missing.clone()),
            (
                200,
                r#"{"status":"completed","content":"private stored text"}"#,
                missing.clone(),
            ),
            (204, "", missing),
            (202, "", json!({"status":"accepted"})),
            (
                202,
                r#"{"memory_id":"new-id"}"#,
                json!({"status":"accepted","memory_id":"new-id"}),
            ),
            (200, r#"{"status":"queued"}"#, json!({"status":"queued"})),
            (
                200,
                r#"{"memory_id":"new-id","content":"private stored text"}"#,
                json!({"status":"completed","memory_id":"new-id","replaces_memory_id":"old-id"}),
            ),
        ] {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/memory/snapshots"))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({"name":"fixture"})))
                .mount(&server)
                .await;
            Mock::given(method("PUT"))
                .and(path("/memory/correct/old-id"))
                .respond_with(ResponseTemplate::new(status).set_body_string(body))
                .expect(1)
                .mount(&server)
                .await;
            let gateway = MemoriaToolGateway::new(Some(server.uri()), Some("test-token".into()));
            let result = gateway
                .call(
                    "update",
                    &json!({"memory_id":"old-id","content":"revised","reason":"correction"}),
                )
                .await;
            assert_eq!(serde_json::from_str::<Value>(&result).unwrap(), expected);
            server.verify().await;
        }
    }

    #[tokio::test]
    async fn write_receipts_preserve_incomplete_status_and_reject_false_success() {
        for (backend, expected) in [
            (
                json!({"memory_id":"mem-pending","status":"queued","content":"PRIVATE-EXISTING-FACT"}),
                json!({"memory_id":"mem-pending","status":"queued"}),
            ),
            (
                json!({"memory_id":"mem-pending","success":false,"content":"PRIVATE-EXISTING-FACT"}),
                json!({"error":"memory backend rejected the write"}),
            ),
            (
                json!({"memory_id":"mem-pending","status":"PRIVATE-EXISTING-FACT"}),
                unknown_write("remember"),
            ),
            (
                json!({"memory_id":"mem-pending","status":{"state":"pending"}}),
                unknown_write("remember"),
            ),
        ] {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/memory/store"))
                .respond_with(ResponseTemplate::new(200).set_body_json(backend))
                .expect(1)
                .mount(&server)
                .await;
            let gateway = MemoriaToolGateway::new(Some(server.uri()), Some("fixture-key".into()));
            let output = gateway
                .call("remember", &json!({"content":"new fact"}))
                .await;
            assert_eq!(serde_json::from_str::<Value>(&output).unwrap(), expected);
            server.verify().await;
        }
    }

    #[tokio::test]
    async fn reflection_requires_confirmed_candidates_or_a_pending_receipt() {
        let server = MockServer::start().await;
        for (body, expected_error) in [
            (
                json!({"status":"failed","success":false,"candidates":[]}),
                true,
            ),
            (json!({"skipped":true,"candidates":[]}), true),
            (json!({"scenes_created":1,"candidates":[]}), true),
            (json!({"candidates":[]}), false),
            (json!({"status":"accepted"}), false),
        ] {
            let _reply = Mock::given(path("/memory/reflect"))
                .respond_with(ResponseTemplate::new(200).set_body_json(body.clone()))
                .expect(1)
                .mount_as_scoped(&server)
                .await;
            let client = MemoriaToolGateway::new(Some(server.uri()), Some("fixture".into()));
            let result = memory_tool_result(
                client
                    .call("reflect", &json!({"user_id":"reflection-test"}))
                    .await,
            );
            assert_eq!(result.is_error, expected_error, "{body}");
            if !expected_error {
                assert_eq!(serde_json::from_str::<Value>(&result.output).unwrap(), body);
            }
        }
    }

    #[tokio::test]
    async fn reflection_requires_read_and_write_before_revealing_candidates() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/reflect"))
            .and(wiremock::matchers::body_partial_json(
                json!({"mode":"candidates"}),
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "candidates":[{"memories":[{"content":"PRIVATE-EXISTING-FACT"}]}]
            })))
            .expect(1)
            .mount(&server)
            .await;
        for (denied, write_owner) in [
            (Some(false), None),
            (Some(true), None),
            (None, Some("changed-owner".to_string())),
            (None, None),
        ] {
            let allowed = denied.is_none() && write_owner.is_none();
            let admission = Arc::new(std::sync::Mutex::new(Vec::new()));
            let port = Arc::new(ToolTransportPort {
                transport: astra_memoria::MemoriaToolTransport {
                    base_url: server.uri(),
                    credential: "fixture-key".into(),
                    owner_user_id: "fixture-owner".into(),
                    owner_scoped_master: true,
                },
                admission: admission.clone(),
                denied,
                write_owner,
                after_snapshot: None,
            });
            let gateway = MemoriaToolGateway::new(None, None).with_memoria_port(port);
            let sibling = "before-reflection";
            MemoriaToolGateway::record_recall_for_producer(
                sibling,
                Some(sibling),
                "test",
                1,
                vec!["prior".into()],
            );
            let output = gateway.call("reflect", &json!({"user_id":sibling})).await;
            assert_eq!(
                MemoriaToolGateway::latest_recall(sibling).is_none(),
                allowed
            );
            MemoriaToolGateway::reset_session_process_state(sibling);
            assert_eq!(memoria_output_is_error(&output), !allowed);
            assert_eq!(output.contains("PRIVATE-EXISTING-FACT"), allowed);
            assert_eq!(
                *admission.lock().unwrap(),
                if denied == Some(false) {
                    vec![false]
                } else {
                    vec![false, true]
                }
            );
            assert_eq!(
                server.received_requests().await.unwrap().len(),
                usize::from(allowed)
            );
        }
    }

    fn index_gateway(
        server: &MockServer,
        admission: &Arc<std::sync::Mutex<Vec<bool>>>,
    ) -> MemoriaToolGateway {
        index_gateway_for(
            astra_memoria::MemoriaToolTransport {
                base_url: server.uri(),
                credential: "scoped-key".into(),
                owner_user_id: "memoria-owner".into(),
                owner_scoped_master: false,
            },
            admission,
        )
    }

    fn index_gateway_for(
        transport: astra_memoria::MemoriaToolTransport,
        admission: &Arc<std::sync::Mutex<Vec<bool>>>,
    ) -> MemoriaToolGateway {
        let port = Arc::new(ToolTransportPort {
            transport,
            admission: Arc::clone(admission),
            denied: None,
            write_owner: None,
            after_snapshot: None,
        });
        MemoriaToolGateway::new(None, None).with_memoria_port(port)
    }

    #[tokio::test]
    async fn one_index_connection_uses_each_grant_and_never_follows_redirects() {
        use tokio::net::{TcpListener, TcpStream};

        let server = MockServer::start().await;
        // Accept exactly one connection so rebuilding a client per reader
        // fails this test even when the request headers are otherwise right.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        let upstream = *server.address();
        let relay = tokio::spawn(async move {
            let (mut client, _) = listener.accept().await.unwrap();
            drop(listener);
            let mut backend = TcpStream::connect(upstream).await.unwrap();
            tokio::io::copy_bidirectional(&mut client, &mut backend).await
        });
        let runtime = MemoryIndexRuntime::default();
        let admission = Arc::default();
        let gateway = |owner: &str, owner_scoped_master| {
            index_gateway_for(
                astra_memoria::MemoriaToolTransport {
                    base_url: base_url.clone(),
                    credential: format!("test-{owner}"),
                    owner_user_id: owner.into(),
                    owner_scoped_master,
                },
                &admission,
            )
        };
        let session = "index-connection-rebinding";
        let budget = Duration::from_secs(2);
        for (owner, scheme) in [("alice", "Bearer"), ("bob", "Memoria-Owner")] {
            let _allowed = Mock::given(method("GET"))
                .and(path("/v1/memories"))
                .and(header("x-user-id", owner))
                .and(header("authorization", format!("{scheme} test-{owner}")))
                .respond_with(
                    ResponseTemplate::new(200)
                        .set_body_json(json!({"items":[], "next_cursor":null})),
                )
                .expect(1)
                .mount_as_scoped(&server)
                .await;
            let opened = gateway(owner, scheme == "Memoria-Owner")
                .opening_index("astra-user", session, &runtime, budget)
                .await
                .unwrap();
            assert!(!opened.reused && opened.notes.is_empty());
        }
        let _redirect = Mock::given(path("/v1/memories"))
            .respond_with(ResponseTemplate::new(307).insert_header("location", "/unexpected"))
            .expect(1)
            .mount_as_scoped(&server)
            .await;
        assert!(matches!(
            gateway("alice", false)
                .opening_index("astra-user", session, &runtime, budget)
                .await,
            Err(IndexError::InvalidPage)
        ));
        assert_eq!(*admission.lock().unwrap(), [false; 3]);
        assert_eq!(server.received_requests().await.unwrap().len(), 3);
        relay.abort();
    }

    #[tokio::test]
    async fn verified_index_hits_skip_http_and_a_write_retires_all_sibling_hints() {
        let server = MockServer::start().await;
        let admission = Arc::default();
        let gateway = index_gateway(&server, &admission);
        let health = MemoryIndexRuntime::default();
        let budget = Duration::from_secs(2);
        let owner = "index-write-owner";
        let session = "index-write-reader";
        let open = || gateway.opening_index(owner, session, &health, budget);
        let row = json!({"user_id":"memoria-owner", "memory_id":"pref",
            "memory_type":"profile", "content":"Prefer short answers"});
        let before = {
            let _get = Mock::given(method("GET"))
                .respond_with(
                    ResponseTemplate::new(200)
                        .set_body_json(json!({"items":[], "next_cursor":null})),
                )
                .expect(1)
                .mount_as_scoped(&server)
                .await;
            let first = open().await.unwrap();
            assert!(!first.reused);
            for _ in 0..100 {
                let next = open().await.unwrap();
                assert!(next.reused && next.notes.is_empty());
            }
            // Run scheduled timers past the reuse window without issuing
            // another input. Neither grants nor list reads should recur.
            tokio::time::pause();
            tokio::time::sleep(Duration::from_secs(24 * 60 * 60)).await;
            tokio::time::resume();
            assert_eq!(*admission.lock().unwrap(), vec![false; 101]);
            first.index
        };
        // The sibling can still be resolving its first grant when the
        // write completes. Its late result must not initiate a list read.
        let mut pending = std::pin::pin!(gateway.opening_index(
            owner,
            "index-write-authorizing",
            &health,
            budget
        ));
        assert!(futures::poll!(&mut pending).is_pending());
        Mock::given(method("POST"))
            .and(path("/v1/memories"))
            .respond_with(ResponseTemplate::new(201).set_body_json(&row))
            .expect(1)
            .mount(&server)
            .await;
        let saved = gateway
            .call(
                "remember",
                &json!({
                    "user_id":owner, "session_id":"index-write-sibling",
                    "content":row["content"], "memory_type":"profile"
                }),
            )
            .await;
        assert!(!memoria_output_is_error(&saved), "{saved}");
        assert!(!before.is_current());
        assert!(matches!(pending.await, Err(IndexError::Changed)));
        assert_eq!(server.received_requests().await.unwrap().len(), 2);
        Mock::given(method("GET"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({"items":[row], "next_cursor":null})),
            )
            .expect(1)
            .mount(&server)
            .await;
        let fresh = open().await.unwrap();
        assert!(!fresh.reused);
        assert_eq!(fresh.notes[0].memory_id, "pref");
        assert!(open().await.unwrap().reused);
        assert_eq!(
            &admission.lock().unwrap()[101..],
            &[false, true, false, false]
        );
    }

    #[tokio::test]
    async fn concurrent_recovery_reads_only_the_missing_index_page() {
        use wiremock::matchers::query_param;
        let server = MockServer::start().await;
        let admission = Arc::default();
        let subject = "git:0123456789abcdef0123456789abcdef:Juniper";
        let gateway = index_gateway(&server, &admission).with_git_project(Some(subject));
        let health = MemoryIndexRuntime::default();
        let open = || {
            gateway.opening_index(
                "partial-owner",
                "partial-session",
                &health,
                Duration::from_secs(2),
            )
        };
        let profile = json!({"user_id":"memoria-owner", "memory_id":"pref",
            "memory_type":"profile", "content":"Use brief examples"});
        Mock::given(method("GET"))
            .and(query_param("memory_type", "profile"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({"items":[profile], "next_cursor":null})),
            )
            .expect(1)
            .mount(&server)
            .await;
        {
            let _failed = Mock::given(method("GET"))
                .and(query_param("subject_id", subject))
                .respond_with(ResponseTemplate::new(503))
                .expect(1)
                .mount_as_scoped(&server)
                .await;
            let first = open().await.unwrap();
            assert_eq!(first.partial, Some(("Project", IndexError::Unavailable)));
            assert_eq!(first.notes[0].memory_id, "pref");
        }
        let decision = json!({"user_id":"memoria-owner", "memory_id":"decision",
            "memory_type":"semantic", "subject_id":subject, "content":"Roll out in stages"});
        Mock::given(method("GET"))
            .and(query_param("subject_id", subject))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({"items":[decision], "next_cursor":null})),
            )
            .expect(1)
            .mount(&server)
            .await;
        let (a, b) = tokio::join!(open(), open());
        for recovered in [a.unwrap(), b.unwrap()] {
            assert!(recovered.partial.is_none());
            assert_eq!(
                recovered
                    .notes
                    .iter()
                    .map(|n| n.memory_id.as_str())
                    .collect::<Vec<_>>(),
                ["pref", "decision"]
            );
        }
        assert!(open().await.unwrap().reused);
        assert_eq!(*admission.lock().unwrap(), [false; 4]);
    }

    #[tokio::test]
    async fn denied_page_retires_even_a_previously_authorized_sibling() {
        use wiremock::matchers::query_param;
        let server = MockServer::start().await;
        let subject = "git:0123456789abcdef0123456789abcdef:Juniper";
        let gateway = index_gateway(&server, &Arc::default()).with_git_project(Some(subject));
        let health = MemoryIndexRuntime::default();
        let open =
            || gateway.opening_index("owner", "index-revoked", &health, Duration::from_secs(2));
        let note = json!({"user_id":"memoria-owner", "memory_id":"project-note",
            "memory_type":"semantic", "subject_id":subject, "content":"Archived decision"});
        Mock::given(method("GET"))
            .and(query_param("subject_id", subject))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({"items":[note], "next_cursor":null})),
            )
            .expect(1)
            .mount(&server)
            .await;
        let profile = |code| {
            Mock::given(method("GET"))
                .and(query_param("memory_type", "profile"))
                .respond_with(ResponseTemplate::new(code))
                .expect(1)
        };
        let first = {
            let _outage = profile(503).mount_as_scoped(&server).await;
            open().await.unwrap()
        };
        assert_eq!(first.notes[0].memory_id, "project-note");
        profile(403).mount(&server).await;
        assert_eq!(open().await.unwrap_err(), IndexError::Access);
        assert!(!first.index.is_current());
    }

    #[tokio::test]
    async fn git_project_binds_the_actual_write_opening_and_recall_to_one_subject() {
        use wiremock::matchers::{body_partial_json, query_param};
        let server = MockServer::start().await;
        let admission = Arc::default();
        let git = "git:0123456789abcdef0123456789abcdef:Juniper";
        let other = "git:00000000000000000000000000000000:Juniper";
        let gateway = index_gateway(&server, &admission).with_git_project(Some(git));
        let row = json!({"user_id":"memoria-owner","session_id":"s","memory_id":"m",
            "subject_id":git,"memory_type":"semantic","content":"Audit every release"});
        Mock::given(method("POST"))
            .and(path("/v1/memories"))
            .and(body_partial_json(json!({"subject_id":git})))
            .respond_with(ResponseTemplate::new(201).set_body_json(&row))
            .expect(1)
            .mount(&server)
            .await;
        let saved = gateway
            .call(
                "remember",
                &json!({"project":"Juniper","subject_id":other,
            "content":"Audit every release","memory_type":"semantic"}),
            )
            .await;
        assert!(!memoria_output_is_error(&saved), "{saved}");

        Mock::given(method("GET"))
            .and(query_param("memory_type", "profile"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(json!({"items":[],"next_cursor":null})),
            )
            .expect(2)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(query_param("subject_id", git))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(json!({"items":[row],"next_cursor":null})),
            )
            .expect(1)
            .mount(&server)
            .await;
        let health = MemoryIndexRuntime::default();
        let budget = Duration::from_secs(2);
        let notes = gateway
            .opening_index("astra-owner", "index-subject", &health, budget)
            .await
            .unwrap()
            .notes;
        assert_eq!(notes.len(), 1);
        assert_eq!(notes[0].project.as_deref(), Some("Juniper"));
        // A plain label cannot trigger an automatic project read.
        assert!(
            index_gateway(&server, &admission)
                .with_git_project(Some("Juniper"))
                .opening_index("astra-owner", "index-subject", &health, budget)
                .await
                .unwrap()
                .notes
                .is_empty()
        );

        // Only the exact subject can satisfy another write to this name.
        let items: Vec<_> = [git, other, "project:Juniper"]
            .into_iter()
            .enumerate()
            .map(|(i, subject)| {
                let mut note = row.clone();
                note["memory_id"] = json!(format!("note-{i}"));
                note["subject_id"] = json!(subject);
                note
            })
            .collect();
        Mock::given(method("GET"))
            .and(query_param("session_id", "s"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(json!({"items":items,"next_cursor":null})),
            )
            .expect(1)
            .mount(&server)
            .await;
        let session = gateway.session_index("s", budget).await.unwrap();
        assert_eq!(session.notes.len(), 3);
        for (i, note) in session.notes.iter().enumerate() {
            assert_eq!(note.project.as_deref(), Some("Juniper"));
            assert_eq!(note.different_project_scope, i != 0);
            assert!(!json!(note).to_string().contains("git:"));
        }

        for subject in [git, other] {
            let mut returned = row.clone();
            returned["subject_id"] = json!(subject);
            let _read = Mock::given(method("POST"))
                .and(path("/v1/memories/retrieve"))
                .and(body_partial_json(json!({"subject_id":git})))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!([returned])))
                .expect(1)
                .mount_as_scoped(&server)
                .await;
            let read = gateway
                .call(
                    "recall",
                    &json!({"query":"release","project":"Juniper",
                "subject_id":other}),
                )
                .await;
            assert_eq!(memoria_output_is_error(&read), subject != git, "{read}");
            assert_eq!(read.contains("Audit every release"), subject == git);
        }
    }

    #[tokio::test]
    async fn opening_index_filters_before_limiting_without_another_read() {
        let server = MockServer::start().await;
        let admission = Arc::default();
        let git = "git:0123456789abcdef0123456789abcdef:Juniper";
        let gateway = index_gateway(&server, &admission).with_git_project(Some(git));
        for crowded in [true, false] {
            let _pages = Mock::given(method("GET"))
                .and(path("/v1/memories"))
                .respond_with(move |req: &wiremock::Request| {
                    let params = req.url.query_pairs().collect::<std::collections::HashMap<_,_>>();
                    let profile = params.contains_key("memory_type");
                    let limit = params["limit"].parse::<usize>().unwrap();
                    let rows = (0..limit).map(|i| {
                        let (kind, subject) = match (profile,i) {
                            (true, 0..5) if crowded => ("profile", Some("project:Elsewhere")),
                            (true, _) => ("profile", None),
                            (false, 0..3) if crowded => ("working", Some(git)),
                            (false, _) => ("semantic", Some(git)),
                        };
                        // Repeat the boundary row before the next distinct note.
                        let i = match (crowded, profile, i) {
                            (false, true, 4) => 3,
                            (false, false, 2) => 1,
                            _ => i,
                        };
                        let id = if profile { 100-i } else { 50-i };
                        json!({"user_id":"memoria-owner","memory_id":format!("{id:032x}"),
                            "memory_type":kind,"subject_id":subject,"content":format!("{kind} {i}")})
                    }).collect::<Vec<_>>();
                    ResponseTemplate::new(200).set_body_json(json!({"items":rows,"next_cursor":null}))
                }).expect(2).mount_as_scoped(&server).await;
            let notes = gateway
                .opening_index(
                    "astra-owner",
                    if crowded {
                        "index-crowded"
                    } else {
                        "index-filtered"
                    },
                    &MemoryIndexRuntime::default(),
                    Duration::from_secs(2),
                )
                .await
                .unwrap()
                .notes;
            assert_eq!(notes.len(), if crowded { 8 } else { 14 });
            assert_eq!(
                notes[0].content,
                if crowded { "profile 5" } else { "profile 0" }
            );
            assert_eq!(
                notes[5].content,
                if crowded { "semantic 3" } else { "semantic 0" }
            );
            assert_eq!(
                notes[4].content,
                if crowded { "profile 9" } else { "profile 5" }
            );
            assert_eq!(
                notes[7].content,
                if crowded { "semantic 5" } else { "semantic 3" }
            );
            assert!(!notes.iter().any(|note| note.profile_cursor));
            if !crowded {
                assert_eq!(notes[8].content, "profile 6");
                assert_eq!(notes[13].content, "semantic 5");
            }
            assert!(!notes.iter().any(|note| note.memory_type == "working"));
        }
        assert_eq!(admission.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn opening_index_spends_each_scope_on_distinct_complete_notes() {
        use wiremock::matchers::query_param;
        let server = MockServer::start().await;
        let git = "git:0123456789abcdef0123456789abcdef:Juniper";
        let gateway = index_gateway(&server, &Arc::default()).with_git_project(Some(git));
        for (key, filter, subject, count) in [
            ("memory_type", "profile", None, 7),
            ("subject_id", git, Some(git), 4),
        ] {
            let rows = (0..count).map(|i| {
                let topic = if i == 1 { 0 } else { i };
                let id = if subject.is_some() { 50-i } else { 100-i };
                json!({"memory_id":format!("{id:032x}"), "user_id":"memoria-owner",
                    "memory_type":"profile", "subject_id":subject, "content":format!("Rule {topic}")})
            }).collect::<Vec<_>>();
            Mock::given(method("GET"))
                .and(query_param(key, filter))
                .respond_with(
                    ResponseTemplate::new(200)
                        .set_body_json(json!({"items":rows,"next_cursor":null})),
                )
                .expect(1)
                .mount(&server)
                .await;
        }
        let notes = gateway
            .opening_index(
                "astra-owner",
                "index-distinct",
                &MemoryIndexRuntime::default(),
                Duration::from_secs(2),
            )
            .await
            .unwrap()
            .notes;
        assert_eq!(
            notes
                .iter()
                .map(|note| note.content.as_str())
                .collect::<Vec<_>>(),
            [
                "Rule 0", "Rule 2", "Rule 3", "Rule 4", "Rule 5", "Rule 0", "Rule 2", "Rule 3",
                "Rule 6"
            ]
        );
        assert!(!notes.iter().any(|note| note.profile_cursor));
        assert_eq!(notes[4].memory_id, format!("{:032x}", 95));
        assert!(notes[0].project.is_none());
        assert_eq!(notes[5].project.as_deref(), Some("Juniper"));
    }

    #[tokio::test]
    async fn opening_index_backs_off_across_gateways_and_recovers_with_a_fresh_grant() {
        use wiremock::matchers::query_param;
        let server = MockServer::start().await;
        let admission = Arc::new(std::sync::Mutex::new(Vec::new()));
        let health = MemoryIndexRuntime::default();
        let budget = Duration::from_secs(2);
        let open = || async {
            index_gateway(&server, &admission)
                .opening_index("astra-owner", "index-backoff", &health, budget)
                .await
        };
        for (code, reason) in [
            (403, IndexError::Access),
            (429, IndexError::Throttled),
            (503, IndexError::Unavailable),
            (503, IndexError::Unavailable),
        ] {
            let _call = Mock::given(method("GET"))
                .and(query_param("memory_type", "profile"))
                .respond_with(ResponseTemplate::new(code))
                .expect(1)
                .mount_as_scoped(&server)
                .await;
            assert_eq!(open().await.unwrap_err(), reason);
        }
        assert_eq!(open().await.unwrap_err(), IndexError::Unavailable);
        assert_eq!(
            admission.lock().unwrap().len(),
            4,
            "a skipped opening needs no authority lookup"
        );
        // Advance only the cooldown, leaving the real HTTP path and probe intact.
        health
            .profile
            .next_probe_at_unix_ms
            .store(0, Ordering::Release);
        Mock::given(method("GET"))
            .and(query_param("memory_type", "profile"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(json!({"items":[],"next_cursor":null})),
            )
            .expect(1)
            .mount(&server)
            .await;
        assert!(open().await.unwrap().notes.is_empty());
        assert!(open().await.unwrap().notes.is_empty());
        assert_eq!(*admission.lock().unwrap(), vec![false; 6]);
    }

    #[tokio::test]
    async fn opening_index_backs_off_stalled_authorization_but_keeps_explicit_reads_available() {
        struct Resolver(AtomicU32);

        #[async_trait::async_trait]
        impl astra_memoria::MemoriaPort for Resolver {
            async fn resolve_tool_transport(
                &self,
                write: bool,
            ) -> Result<Option<astra_memoria::MemoriaToolTransport>, String> {
                assert!(!write);
                if self.0.fetch_add(1, Ordering::Relaxed) < 2 {
                    return Err("read denied".into());
                }
                std::future::pending().await
            }

            async fn retrieve_ext(
                &self,
                _: &str,
                _: Option<&str>,
                _: usize,
                _: bool,
            ) -> Result<Vec<astra_memoria::MemoriaMemory>, astra_memoria::MemoriaOperationError>
            {
                unreachable!()
            }
        }

        let health = MemoryIndexRuntime::default();
        let resolver = Arc::new(Resolver(AtomicU32::new(0)));
        let slow = MemoriaToolGateway::new(None, None)
            .with_memoria_port(resolver.clone())
            .with_git_project(Some("git:0123456789abcdef0123456789abcdef:Juniper"));
        let open = || {
            slow.opening_index(
                "astra-owner",
                "index-stalled",
                &health,
                Duration::from_millis(10),
            )
        };
        for expected in [
            IndexError::Access,
            IndexError::Access,
            IndexError::Timeout,
            IndexError::Timeout,
            IndexError::Unavailable,
        ] {
            assert_eq!(open().await.unwrap_err(), expected);
        }
        assert_eq!(resolver.0.load(Ordering::Relaxed), 4);

        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(json!({"items":[],"next_cursor":null})),
            )
            .expect(2)
            .mount(&server)
            .await;
        let admission = Arc::new(std::sync::Mutex::new(Vec::new()));
        let healthy = index_gateway(&server, &admission);
        let budget = Duration::from_secs(2);
        let fresh = || healthy.opening_index("astra-owner", "index-stalled", &health, budget);
        assert!(
            healthy
                .session_index("s", budget)
                .await
                .unwrap()
                .notes
                .is_empty()
        );
        // The first probe is still resolving. A concurrent opening must not
        // perform a second grant lookup, even on another gateway.
        health
            .grants
            .next_probe_at_unix_ms
            .store(0, Ordering::Release);
        let (stalled, skipped) = tokio::join!(biased; open(), fresh());
        assert_eq!(stalled.unwrap_err(), IndexError::Timeout);
        assert_eq!(skipped.unwrap_err(), IndexError::Unavailable);
        health
            .grants
            .next_probe_at_unix_ms
            .store(0, Ordering::Release);
        assert!(fresh().await.unwrap().notes.is_empty());
        assert!(!health.grants.is_degraded());
        assert_eq!(*admission.lock().unwrap(), [false, false]);
    }

    #[tokio::test]
    async fn context_index_distinguishes_empty_from_failed_or_out_of_scope_memoria_pages() {
        use wiremock::matchers::query_param;
        let server = MockServer::start().await;
        let admission = Arc::new(std::sync::Mutex::new(Vec::new()));
        let gateway = index_gateway(&server, &admission);
        let page = |items: Value| {
            ResponseTemplate::new(200).set_body_json(json!({"items":items,"next_cursor":null}))
        };
        let row = json!({"memory_id":"m","memory_type":"profile","session_id":"s","user_id":"memoria-owner","content":"private note"});
        let mut conflict = row.clone();
        conflict["content"] = json!("different");
        for (response, expected) in [
            (page(json!([])), Ok((0, false))),
            (page(json!([row])), Ok((1, false))),
            (page(json!([row, row])), Ok((1, false))),
            (
                page(
                    json!([{ "content": "x".repeat(300), "memory_id":"m","memory_type":"profile","session_id":"s","user_id":"memoria-owner" }]),
                ),
                Ok((1, true)),
            ),
            (
                page(
                    json!([{ "content": "password=hidden", "memory_id":"m","memory_type":"profile","session_id":"s","user_id":"memoria-owner" }]),
                ),
                Ok((0, true)),
            ),
            (page(json!([row, conflict])), Err(IndexError::InvalidPage)),
            (
                page(
                    json!([{"user_id":"other","session_id":"s","memory_id":"m","content":"hidden"}]),
                ),
                Err(IndexError::InvalidPage),
            ),
            (
                page(
                    json!([{"user_id":"memoria-owner","session_id":"other","memory_id":"m","content":"hidden"}]),
                ),
                Err(IndexError::InvalidPage),
            ),
            (
                ResponseTemplate::new(200).set_body_string("x".repeat(262145)),
                Err(IndexError::InvalidPage),
            ),
            (ResponseTemplate::new(403), Err(IndexError::Access)),
            (ResponseTemplate::new(503), Err(IndexError::Unavailable)),
        ] {
            let _request = Mock::given(method("GET"))
                .and(path("/v1/memories"))
                .and(query_param("session_id", "s"))
                .and(header("x-user-id", "memoria-owner"))
                .and(header("authorization", "Bearer scoped-key"))
                .respond_with(response)
                .expect(1)
                .mount_as_scoped(&server)
                .await;
            let actual = gateway.session_index("s", Duration::from_secs(2)).await;
            assert_eq!(
                actual.map(|page| (page.notes.len(), page.limited)),
                expected
            );
        }
        assert!(admission.lock().unwrap().iter().all(|write| !write));
    }

    #[tokio::test]
    async fn composition_owned_port_supplies_scoped_tool_transport() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/memories/retrieve"))
            .and(header("authorization", "Bearer scoped-key"))
            .and(header("x-user-id", "memoria-owner"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
            .expect(1)
            .mount(&server)
            .await;
        let admission = Arc::new(std::sync::Mutex::new(Vec::new()));
        let port = Arc::new(ToolTransportPort {
            transport: astra_memoria::MemoriaToolTransport {
                base_url: server.uri(),
                credential: "scoped-key".into(),
                owner_user_id: "memoria-owner".into(),
                owner_scoped_master: false,
            },
            admission: Arc::clone(&admission),
            denied: None,
            write_owner: None,
            after_snapshot: None,
        });
        let gateway = MemoriaToolGateway::new(None, None).with_memoria_port(port);

        let output = gateway
            .call(
                "recall",
                &json!({
                    "query": "preferences",
                    "top_k": 3,
                    "scope": "session",
                    "memory_type": "profile",
                    "session_id": "session-1",
                    "user_id": "astra-owner"
                }),
            )
            .await;

        assert!(!memoria_output_is_error(&output), "{output}");
        assert_eq!(*admission.lock().unwrap(), vec![false]);
        let requests = server.received_requests().await.unwrap();
        assert_eq!(
            requests.len(),
            1,
            "profile recall must skip the working list"
        );
        let body: Value = serde_json::from_slice(&requests[0].body).unwrap();
        assert_eq!(body["memory_types"], json!(["profile"]));
        assert_eq!(body["session_scope"], "only");
        assert!(body.get("user_id").is_none());
    }

    #[tokio::test]
    async fn strict_recall_surfaces_current_listed_memory_through_tool() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/memories/retrieve"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"items":[
                {"memory_id":"old", "memory_type":"working", "content":"old", "user_id":"u", "session_id":"s", "retrieval_score":0.8},
                {"memory_id":"latest", "memory_type":"working", "content":"stale", "user_id":"u", "session_id":"s", "retrieval_score":0.9},
                {"memory_id":"semantic", "memory_type":"episodic", "content":"relevant", "user_id":"u", "session_id":"s"}
            ]})))
            .expect(2)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/v1/memories"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"items":[
                {"memory_id":"other", "memory_type":"working", "content":"other", "user_id":"u", "session_id":"s"},
                {"memory_id":"old", "memory_type":"working", "content":"old", "user_id":"u", "session_id":"s", "retrieval_score":null},
                {"memory_id":"latest", "memory_type":"working", "content":"current", "user_id":"u", "session_id":"s", "retrieval_score":null}
            ]})))
            .expect(2)
            .mount(&server)
            .await;
        let port = Arc::new(ToolTransportPort {
            transport: astra_memoria::MemoriaToolTransport {
                base_url: server.uri(),
                credential: "scoped-key".into(),
                owner_user_id: "u".into(),
                owner_scoped_master: false,
            },
            admission: Arc::new(std::sync::Mutex::new(Vec::new())),
            denied: None,
            write_owner: None,
            after_snapshot: None,
        });
        let gateway = MemoriaToolGateway::new(None, None).with_memoria_port(port);
        // An explicit repeat must still return the same fresh evidence.
        for _ in 0..2 {
            let output = gateway
            .call("recall", &json!({"query":"context", "scope":"session", "session_id":"s", "user_id":"u", "top_k":3}))
            .await;
            let output: Value = serde_json::from_str(&output).unwrap();
            let items = output["items"].as_array().unwrap();
            assert_eq!(items.len(), 3);
            assert_eq!(items[0]["retrieval_score"], 0.8);
            assert_eq!(items[1]["memory_id"], "latest");
            assert_eq!(items[1]["content"], "current");
            assert!(items[1]["retrieval_score"].is_null());
            assert_eq!(
                output["astra_memory_reconciliation"]["omitted_ids"],
                json!(["other"])
            );
        }
        server.verify().await;
    }

    #[tokio::test]
    async fn strict_recall_retains_ranked_result_when_working_list_is_malformed() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/memories/retrieve"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"items":[{
                "memory_id":"m1", "memory_type":"working", "content":"valid fact",
                "user_id":"u", "session_id":"s", "retrieval_score":0.8
            }]})))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/v1/memories"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"items":[{
                "memory_id":"m1", "memory_type":"working", "content":null,
                "user_id":"u", "session_id":"s"
            }], "next_cursor":null})))
            .expect(1)
            .mount(&server)
            .await;
        let port = Arc::new(ToolTransportPort {
            transport: astra_memoria::MemoriaToolTransport {
                base_url: server.uri(),
                credential: "scoped-key".into(),
                owner_user_id: "u".into(),
                owner_scoped_master: false,
            },
            admission: Arc::new(std::sync::Mutex::new(Vec::new())),
            denied: None,
            write_owner: None,
            after_snapshot: None,
        });
        let gateway = MemoriaToolGateway::new(None, None).with_memoria_port(port);
        let output = gateway
            .call(
                "recall",
                &json!({"query":"context", "scope":"session", "session_id":"s", "user_id":"u"}),
            )
            .await;
        let output: Value = serde_json::from_str(&output).unwrap();
        assert_eq!(output["items"][0]["content"], "valid fact");
        assert_eq!(output["items"][0]["retrieval_score"], 0.8);
        assert!(
            output["astra_memory_reconciliation"]["message"]
                .as_str()
                .unwrap()
                .contains("could not be checked")
        );
        server.verify().await;
    }

    #[tokio::test]
    async fn unsupported_confidence_filter_fails_before_resolving_memory_authority() {
        let admission = Arc::new(std::sync::Mutex::new(Vec::new()));
        let port = Arc::new(ToolTransportPort {
            transport: astra_memoria::MemoriaToolTransport {
                base_url: "http://127.0.0.1:9".into(),
                credential: "scoped-key".into(),
                owner_user_id: "u".into(),
                owner_scoped_master: false,
            },
            admission: admission.clone(),
            denied: None,
            write_owner: None,
            after_snapshot: None,
        });
        let output = MemoriaToolGateway::new(None, None)
            .with_memoria_port(port)
            .call("recall", &json!({"query":"context", "min_confidence":0.9}))
            .await;
        assert!(
            output.contains("does not support min_confidence"),
            "{output}"
        );
        assert!(admission.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn strict_recall_preserves_scope_and_limit_and_reports_degraded_reads() {
        use wiremock::matchers::{body_partial_json, query_param};
        let server = MockServer::start().await;
        let ranked: Vec<_> = (0..80).map(|n| json!({
            "memory_id": format!("m{n}"), "memory_type": "working", "content": format!("item {n}"),
            "user_id": "u", "session_id": "large", "retrieval_score": 0.9
        })).collect();
        Mock::given(method("POST"))
            .and(path("/v1/memories/retrieve"))
            .and(body_partial_json(json!({"query":"large", "top_k":100})))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"items":ranked})))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/v1/memories"))
            .and(query_param("session_id", "large"))
            .and(query_param("limit", "50"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"items":[{
                "memory_id":"m0", "memory_type":"working", "content":"item 0",
                "user_id":"u", "session_id":"large", "retrieval_score":null
            }]})))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/v1/memories/retrieve"))
            .and(body_partial_json(json!({"query":"degraded"})))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/v1/memories"))
            .and(query_param("session_id", "degraded"))
            .respond_with(ResponseTemplate::new(503))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/v1/memories/retrieve"))
            .and(body_partial_json(json!({"query":"degraded-body"})))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/v1/memories"))
            .and(query_param("session_id", "degraded-body"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({"error":"backend failure", "items":[]})),
            )
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/v1/memories/retrieve"))
            .and(body_partial_json(json!({"query":"foreign"})))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"items":[
                {"memory_id":"own", "memory_type":"working", "user_id":"u", "session_id":"foreign"},
                {"memory_id":"foreign", "memory_type":"working", "user_id":"other", "session_id":"foreign", "content":"private-content"}
            ]})))
            .expect(1).mount(&server).await;
        Mock::given(method("GET"))
            .and(path("/v1/memories"))
            .and(query_param("session_id", "foreign"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"items":[
                {"memory_id":"own", "memory_type":"working", "user_id":"u", "session_id":"foreign"}
            ]})))
            .expect(0)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/v1/memories/retrieve"))
            .and(body_partial_json(json!({"query":"backend-error"})))
            .respond_with(ResponseTemplate::new(503))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/v1/memories"))
            .and(query_param("session_id", "backend-error"))
            .respond_with(ResponseTemplate::new(500))
            .expect(0)
            .mount(&server)
            .await;
        let port = Arc::new(ToolTransportPort {
            transport: astra_memoria::MemoriaToolTransport {
                base_url: server.uri(),
                credential: "scoped-key".into(),
                owner_user_id: "u".into(),
                owner_scoped_master: false,
            },
            admission: Arc::new(std::sync::Mutex::new(Vec::new())),
            denied: None,
            write_owner: None,
            after_snapshot: None,
        });
        let gateway = MemoriaToolGateway::new(None, None).with_memoria_port(port);
        let large = gateway.call("recall", &json!({
            "query":"large", "scope":"session", "session_id":"large", "user_id":"u", "top_k":100
        })).await;
        let large: Value = serde_json::from_str(&large).unwrap();
        assert_eq!(large["items"].as_array().unwrap().len(), 80);
        assert_eq!(large["items"][0]["retrieval_score"], 0.9);
        let degraded = gateway
            .call(
                "recall",
                &json!({
                    "query":"degraded", "scope":"session", "session_id":"degraded", "user_id":"u"
                }),
            )
            .await;
        let degraded: Value = serde_json::from_str(&degraded).unwrap();
        assert_eq!(degraded["memories"], json!([]));
        assert!(
            degraded["astra_memory_reconciliation"]["message"]
                .as_str()
                .unwrap()
                .contains("could not be checked")
        );
        let degraded_body = gateway.call("recall", &json!({
            "query":"degraded-body", "scope":"session", "session_id":"degraded-body", "user_id":"u"
        })).await;
        let degraded_body: Value = serde_json::from_str(&degraded_body).unwrap();
        assert!(
            degraded_body["astra_memory_reconciliation"]["message"]
                .as_str()
                .unwrap()
                .contains("could not be checked")
        );
        let foreign = gateway.call("recall", &json!({
            "query":"foreign", "scope":"session", "session_id":"foreign", "user_id":"u", "top_k":1
        })).await;
        assert_eq!(
            serde_json::from_str::<Value>(&foreign).unwrap()["error"]["code"],
            "memory_scope_violation"
        );
        assert!(!foreign.contains("private-content"));
        let error = gateway.call("recall", &json!({
            "query":"backend-error", "scope":"session", "session_id":"backend-error", "user_id":"u"
        })).await;
        assert!(memoria_output_is_error(&error), "{error}");
        server.verify().await;
    }

    #[tokio::test]
    async fn composition_owned_master_transport_uses_owner_only_authentication() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/memories/retrieve"))
            .and(header("authorization", "Memoria-Owner master-key"))
            .and(header("x-user-id", "astra-owner"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
            .expect(1)
            .mount(&server)
            .await;
        let port = Arc::new(ToolTransportPort {
            transport: astra_memoria::MemoriaToolTransport {
                base_url: server.uri(),
                credential: "master-key".into(),
                owner_user_id: "astra-owner".into(),
                owner_scoped_master: true,
            },
            admission: Arc::new(std::sync::Mutex::new(Vec::new())),
            denied: None,
            write_owner: None,
            after_snapshot: None,
        });
        let gateway = MemoriaToolGateway::new(None, None).with_memoria_port(port);

        let output = gateway
            .call(
                "recall",
                &json!({
                    "query": "preferences",
                    "top_k": 3,
                    "session_id": "session-1",
                    "user_id": "attacker-selected-owner"
                }),
            )
            .await;

        assert!(!memoria_output_is_error(&output), "{output}");
    }

    #[tokio::test]
    #[serial]
    async fn required_composition_port_never_falls_back_to_master_key_environment() {
        let server = MockServer::start().await;
        let _env = MemoriaEnvGuard::set(&server.uri(), "must-not-be-used");
        let gateway = MemoriaToolGateway::new(None, None).require_composition_port();

        let output = gateway
            .call(
                "recall",
                &json!({
                    "query": "preferences",
                    "session_id": "session-1",
                    "user_id": "astra-owner"
                }),
            )
            .await;

        assert!(memoria_output_is_error(&output), "{output}");
        assert!(output.contains("memory_service_misconfigured"), "{output}");
        assert!(output.contains("server administrator"));
        assert!(!output.contains("/login"));
        assert!(!output.contains("MEMORIA_MASTER_KEY"));
        assert!(server.received_requests().await.unwrap().is_empty());
    }

    struct MemoriaEnvGuard {
        base_url: Option<String>,
        master_key: Option<String>,
    }

    impl MemoriaEnvGuard {
        fn set(base_url: &str, master_key: &str) -> Self {
            let guard = Self {
                base_url: std::env::var("MEMORIA_BASE_URL").ok(),
                master_key: std::env::var("MEMORIA_MASTER_KEY").ok(),
            };
            // SAFETY: this test is serialized with other environment-mutating
            // tests; the guard restores both variables even on panic.
            unsafe {
                std::env::set_var("MEMORIA_BASE_URL", base_url);
                std::env::set_var("MEMORIA_MASTER_KEY", master_key);
            }
            guard
        }
    }

    impl Drop for MemoriaEnvGuard {
        fn drop(&mut self) {
            // SAFETY: see `MemoriaEnvGuard::set`.
            unsafe {
                match &self.base_url {
                    Some(value) => std::env::set_var("MEMORIA_BASE_URL", value),
                    None => std::env::remove_var("MEMORIA_BASE_URL"),
                }
                match &self.master_key {
                    Some(value) => std::env::set_var("MEMORIA_MASTER_KEY", value),
                    None => std::env::remove_var("MEMORIA_MASTER_KEY"),
                }
            }
        }
    }

    #[test]
    fn client_errors_do_not_count_as_memory_service_outages() {
        assert!(!memory_status_counts_toward_circuit(
            reqwest::StatusCode::BAD_REQUEST
        ));
        assert!(!memory_status_counts_toward_circuit(
            reqwest::StatusCode::NOT_FOUND
        ));
        assert!(memory_status_counts_toward_circuit(
            reqwest::StatusCode::REQUEST_TIMEOUT
        ));
        assert!(memory_status_counts_toward_circuit(
            reqwest::StatusCode::TOO_MANY_REQUESTS
        ));
        assert!(memory_status_counts_toward_circuit(
            reqwest::StatusCode::SERVICE_UNAVAILABLE
        ));
    }

    #[test]
    fn only_availability_errors_feed_the_long_lived_memory_circuit() {
        let missing = format_memory_http_error(
            "update",
            &json!({"memory_id": "missing"}),
            reqwest::StatusCode::NOT_FOUND,
            "not found",
        );
        let outage = format_memory_http_error(
            "recall",
            &json!({"query": "q"}),
            reqwest::StatusCode::SERVICE_UNAVAILABLE,
            "unavailable",
        );
        assert!(!memory_output_indicates_service_failure(&missing));
        assert!(memory_output_indicates_service_failure(&outage));
        assert!(memory_output_indicates_service_failure(
            &memory_unavailable("recall", "timeout")
        ));
        assert!(!memory_output_indicates_service_failure(
            &json!({"error": "validation failed"}).to_string()
        ));
        assert!(memory_output_proves_service_reachable(&missing));
        assert!(memory_output_proves_service_reachable(&outage));
        assert!(!memory_output_proves_service_reachable(
            &json!({"error": "validation failed"}).to_string()
        ));
    }

    #[test]
    fn memory_circuit_recovers_through_one_half_open_probe() {
        let gateway = MemoriaToolGateway::new(None, None);
        gateway.record_service_failure();
        gateway.record_service_failure();
        assert!(gateway.is_circuit_open());

        // Simulate expiry without making the unit test sleep for the real
        // production cooldown. Exactly one caller obtains the probe lease.
        gateway
            .circuit
            .next_probe_at_unix_ms
            .store(0, Ordering::Release);
        assert!(!gateway.is_circuit_open());
        assert!(gateway.is_circuit_open());

        gateway.record_service_success();
        assert!(!gateway.is_circuit_open());
    }

    #[test]
    fn expand_distinguishes_missing_notes_from_invalid_evidence() {
        let expand = |body| {
            serde_json::from_str::<Value>(&MemoriaToolGateway::decorate_expand_response(
                body,
                "old",
                Some("detail"),
            ))
            .unwrap()
        };
        let mut missing: Value = serde_json::from_str(&format_memory_http_error(
            "expand",
            &json!({"memory_id":"old"}),
            reqwest::StatusCode::NOT_FOUND,
            "private",
        ))
        .unwrap();
        assert_eq!(missing["error"]["code"], "memory_not_found");
        assert_eq!(
            missing["error"]
                .as_object_mut()
                .unwrap()
                .remove("http_status"),
            Some(json!(404))
        );
        for body in [
            "null",
            r#"{"memory_id":"old","is_active":false,"content":"private"}"#,
        ] {
            assert_eq!(expand(body), missing);
        }
        for body in [
            "{}",
            "invalid",
            r#"{"memory_id":"old","success":false,"content":"private"}"#,
            r#"{"memory_id":"other","is_active":false,"content":"private"}"#,
        ] {
            assert_eq!(expand(body), invalid_read("expand"));
        }
    }

    use serde_json::json;

    #[test]
    fn model_memory_types_preserve_content_and_leave_trust_to_memoria() {
        for kind in astra_prompts::memory_types::SUPPORTED_MEMORIA_TYPES {
            let mut args =
                json!({"action":"remember", "content":"Keep it brief.", "memory_type":kind});
            crate::schemas::validate_tool_arguments("memory", &args).unwrap();
            args["session_id"] = json!("current-session");
            let (_, payload, _) =
                MemoriaToolGateway::build_cloud_proxy_request("http://proxy", "remember", &args)
                    .unwrap();
            assert_eq!(payload["memory_type"], *kind);
            assert_eq!(payload["content"], args["content"]);
            assert!(payload.get("trust_tier").is_none());
        }
    }

    #[test]
    fn remember_stores_the_content_once() {
        let args = json!({"content":"Durable preference", "memory_type":"profile"});
        let (_, payload, _) =
            MemoriaToolGateway::build_direct_request("http://mem", "remember", &args);
        assert_eq!(payload["content"], "Durable preference");
        assert!(payload.get("source").is_none());
        assert!(payload.get("subject_id").is_none());
        for project in ["North", "South"] {
            let mut scoped = args.clone();
            scoped["project"] = json!(project);
            let (_, payload, _) =
                MemoriaToolGateway::build_cloud_proxy_request("http://proxy", "remember", &scoped)
                    .unwrap();
            assert_eq!(payload["subject_id"], format!("project:{project}"));
        }
    }

    #[test]
    fn project_recall_requires_exact_subject_before_selection_or_truncation() {
        let args = json!({"query":"release", "project":" North ", "scope":"session", "session_id":"s", "top_k":1});
        assert!(MemoriaToolGateway::validate_before_side_effects("recall", &args).is_none());
        let (_, body, _) =
            MemoriaToolGateway::build_cloud_proxy_request("http://proxy", "recall", &args).unwrap();
        assert_eq!(body["subject_id"], "project:North");
        assert_eq!(body["session_scope"], "only");
        let note = json!({"memory_id":"n","memory_type":"semantic","subject_id":"project:North","content":"release"});
        let read = |rows: Value, ids: &mut Vec<String>| {
            MemoriaToolGateway::decorate_recall_response_with_view(
                rows,
                ids,
                &args,
                body["subject_id"].as_str(),
            )
        };
        let mut ids = Vec::new();
        let result = read(json!([note]), &mut ids);
        assert_eq!(ids, ["n"]);
        assert!(result.contains("project:North"));
        for subject in [Value::Null, json!("project:north"), json!("project:South")] {
            ids.clear();
            let wrong = json!({"memory_id":"s","subject_id":subject,"content":"unrelated"});
            let result = read(json!([note, wrong]), &mut ids);
            assert!(memoria_output_is_error(&result));
            assert!(!result.contains("unrelated"));
            assert!(ids.is_empty());
        }
    }

    #[test]
    fn build_direct_request_propagates_session_and_user_id() {
        let args = json!({
            "query": "rust patterns",
            "top_k": 3,
            "session_id": "user-42",
            "user_id": "user-42"
        });

        // retrieve
        let (_, pl, _) = MemoriaToolGateway::build_direct_request("http://mem", "recall", &args);
        assert_eq!(pl["session_id"], "user-42");
        assert_eq!(pl["user_id"], "user-42");
        assert_eq!(pl["query"], "rust patterns");

        // search
        let (_, pl, _) = MemoriaToolGateway::build_direct_request("http://mem", "recall", &args);
        assert_eq!(pl["session_id"], "user-42");
        assert_eq!(pl["user_id"], "user-42");

        // store
        let store_args = json!({
            "content": "hello",
            "session_id": "user-42",
            "user_id": "user-42"
        });
        let (_, pl, _) =
            MemoriaToolGateway::build_direct_request("http://mem", "remember", &store_args);
        assert_eq!(pl["session_id"], "user-42");
        assert_eq!(pl["user_id"], "user-42");

        // correct — `reason` is REQUIRED at the runtime boundary (P8).
        let correct_args = json!({
            "memory_id": "m1",
            "content": "fixed",
            "reason": "refined after user clarification",
            "session_id": "user-42",
            "user_id": "user-42"
        });
        let (_, pl, _) =
            MemoriaToolGateway::build_direct_request("http://mem", "update", &correct_args);
        assert_eq!(pl["session_id"], "user-42");
        assert_eq!(pl["user_id"], "user-42");
    }

    #[tokio::test]
    async fn profile_uses_one_scoped_page_and_exposes_only_expandable_previews() {
        let server = MockServer::start().await;
        let args = json!({"session_id":"current","user_id":"local"});
        let (url, params, verb) =
            MemoriaToolGateway::build_direct_request("http://mem", "profile", &args);
        assert_eq!(url, "http://mem/v1/memories");
        assert_eq!(verb, HttpMethod::Get);
        assert_eq!(params, json!({"limit":5,"memory_type":"profile"}));
        let id = "a".repeat(32);
        let row = json!({
            "memory_id":id, "memory_type":"profile", "content":"文".repeat(120), "source":"private"
        });
        let page = json!({"items":[row], "next_cursor":id});
        let first = Mock::given(method("GET"))
            .and(path("/memory/list"))
            .and(header("authorization", "Bearer scoped"))
            .and(wiremock::matchers::query_param("memory_type", "profile"))
            .and(wiremock::matchers::query_param("limit", "5"))
            .respond_with(ResponseTemplate::new(200).set_body_json(page))
            .expect(1)
            .mount_as_scoped(&server)
            .await;
        let gateway = MemoriaToolGateway::new(Some(server.uri()), Some("scoped".into()));
        let result = gateway.call("profile", &args).await;
        assert_eq!(
            serde_json::from_str::<Value>(&result).unwrap(),
            json!({
                "items":[{"memory_id":id,"content":format!("{}…","文".repeat(96)),"truncated":true}],
                "has_more":true, "next_cursor":id
            })
        );
        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].url.query_pairs().count(), 2);
        assert!(requests[0].body.is_empty());
        drop(first);
        Mock::given(method("GET"))
            .and(path("/memory/list"))
            .and(wiremock::matchers::query_param("cursor", id.as_str()))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"items":[
                {"memory_id":"p6","memory_type":"profile","content":"Review workflow"}
            ],"next_cursor":null})))
            .expect(1)
            .mount(&server)
            .await;
        let mut args = args;
        args["cursor"] = json!(id);
        let next: Value = serde_json::from_str(&gateway.call("profile", &args).await).unwrap();
        assert_eq!(next["items"][0]["memory_id"], "p6");
        assert_eq!(next["has_more"], false);
        assert!(next.get("next_cursor").is_none());
        args["cursor"] = json!("invalid");
        assert!(gateway.call("profile", &args).await.contains("next_cursor"));
        assert_eq!(server.received_requests().await.unwrap().len(), 2);
    }

    #[tokio::test]
    async fn new_sessions_browse_expand_correct_and_forget_the_same_preference() {
        let server = MockServer::start().await;
        let note = std::sync::Mutex::new(None::<Value>);
        let reads = Arc::default();
        let reader = index_gateway_for(
            astra_memoria::MemoriaToolTransport {
                base_url: server.uri(),
                credential: "scoped".into(),
                owner_user_id: "memoria-owner".into(),
                owner_scoped_master: false,
            },
            &reads,
        );
        let runtime = MemoryIndexRuntime::default();
        let open = async |session: &str| {
            reader
                .opening_index(
                    "preference-lifecycle-owner",
                    session,
                    &runtime,
                    Duration::from_secs(2),
                )
                .await
                .unwrap()
        };
        Mock::given(header("authorization", "Bearer scoped"))
            .respond_with(move |request: &wiremock::Request| {
                let mut note = note.lock().unwrap();
                let body = || request.body_json::<Value>().unwrap();
                let response = match request.url.path() {
                    "/v1/memories" => {
                        // Put the target beyond the detailed preference window.
                        let mut items = (0..5).map(|i| json!({"user_id":"memoria-owner",
                            "memory_type":"profile","memory_id":format!("other-{i}"),"content":format!("Unrelated {i}")})).collect::<Vec<_>>();
                        if let Some(mut row) = note.clone() {
                            row["user_id"] = json!("memoria-owner");
                            items.push(row);
                        }
                        json!({"items":items,"next_cursor":null})
                    }
                    "/memory/store" => {
                        let row = json!({"memory_type":body()["memory_type"],"content":body()["content"],"memory_id":"first"});
                        assert!(note.replace(row).is_none());
                        json!({"memory_id":"first","session_id":body()["session_id"],"created_at":null,"retrieval_score":null})
                    }
                    "/memory/retrieve" => json!([note.as_ref().unwrap(), {"memory_id":"other","content":"unrelated"}]),
                    "/memory/list" => json!({"items":note.iter().collect::<Vec<_>>(),"next_cursor":null}),
                    "/memory/expand/first" => note.clone().unwrap(),
                    "/memory/snapshots" => json!({}),
                    "/memory/correct/first" => {
                        let row = note.as_mut().unwrap();
                        row["content"] = body()["new_content"].clone();
                        row["memory_id"] = json!("revised");
                        json!({"memory_id":"revised"})
                    }
                    "/memory/purge" => {
                        assert_eq!(body()["memory_ids"], json!(["revised"]));
                        assert!(note.take().is_some());
                        json!({"purged":1})
                    }
                    _ => return ResponseTemplate::new(404),
                };
                ResponseTemplate::new(200).set_body_json(response)
            }).mount(&server).await;
        let call = async |session: &str, action: &str, mut args: Value| {
            args["session_id"] = json!(session);
            args["user_id"] = json!("preference-lifecycle-owner");
            let gateway = MemoriaToolGateway::new(Some(server.uri()), Some("scoped".into()));
            let output = gateway.call(action, &args).await;
            let result = serde_json::from_str::<Value>(&output).unwrap();
            assert!(result["error"].is_null(), "{output}");
            result
        };
        let fact = format!(
            "Astra review: {} {}",
            "keep scope ".repeat(12),
            uuid::Uuid::new_v4()
        );
        let sibling = "store-may-supersede";
        MemoriaToolGateway::record_recall_for_producer(
            sibling,
            Some("preference-lifecycle-owner"),
            "old",
            1,
            vec!["prior".into()],
        );
        let saved = call(
            "a",
            "remember",
            json!({"content":fact,"memory_type":"profile"}),
        )
        .await;
        assert!(MemoriaToolGateway::latest_recall(sibling).is_none());
        assert_eq!(saved["status"], "completed");
        assert_eq!(saved, json!({"memory_id":"first","status":"completed"}));
        let original = open("preference-lifecycle-reader").await;
        let topic = original.notes.last().unwrap();
        assert!(topic.is_topic && topic.truncated);
        assert_eq!(topic.memory_id, saved["memory_id"]);
        assert!(open("preference-lifecycle-reader").await.reused);
        let index = call("b", "profile", json!({})).await;
        let preview = &index["items"][0];
        assert_eq!(preview["memory_id"], saved["memory_id"]);
        assert_eq!(preview["truncated"], true);
        assert_ne!(preview["content"], fact);
        let full = call("b", "expand", json!({"memory_id":topic.memory_id})).await;
        assert_eq!(full["content"], fact);
        call("b", "recall", json!({"query":"review"})).await;
        let selection = MemoriaToolGateway::latest_recall("b").unwrap();
        assert_eq!(selection.memory_ids, ["first", "other"]);
        let revised = call("b","update",json!({"memory_id":full["memory_id"], "content":"Astra review: include scope", "reason":"user correction"})).await;
        assert!(!original.index.is_current());
        let corrected = open("preference-lifecycle-reader").await;
        assert!(!corrected.reused);
        assert!(!corrected.notes.iter().any(|n| n.memory_id == "first"));
        assert_eq!(
            corrected.notes.last().unwrap().memory_id,
            revised["memory_id"]
        );
        assert_eq!(
            corrected.notes.last().unwrap().content,
            "Astra review: include scope"
        );
        assert!(MemoriaToolGateway::latest_selection_context("b").is_none());
        let gateway = MemoriaToolGateway::new(Some(server.uri()), Some("scoped".into()));
        let stale = gateway.call("forget", &json!({"session_id":"b","user_id":"preference-lifecycle-owner","selection_id":selection.selection_id(),"reason":"selected"})).await;
        assert!(stale.contains("no longer available"), "{stale}");
        let index = call("c", "profile", json!({})).await;
        assert_eq!(
            index["items"],
            json!([{"memory_id":revised["memory_id"],"content":"Astra review: include scope"}])
        );
        let removed = call(
            "c",
            "forget",
            json!({"memory_id":revised["memory_id"], "reason":"user request"}),
        )
        .await;
        assert_eq!(removed["status"], "completed");
        assert!(!corrected.index.is_current());
        for session in ["preference-lifecycle-reader", "preference-lifecycle-new"] {
            let fresh = open(session).await;
            assert!(!fresh.reused);
            assert_eq!(fresh.notes.len(), 5);
            assert!(
                fresh
                    .notes
                    .iter()
                    .all(|n| n.memory_id.starts_with("other-"))
            );
        }
        assert_eq!(call("d", "profile", json!({})).await["items"], json!([]));
    }

    #[tokio::test]
    async fn disabled_and_unavailable_profiles_do_not_look_empty_or_poison_later_reads() {
        let server = MockServer::start().await;
        let gateway = MemoriaToolGateway::new(Some(server.uri()), Some("fixture".into()));
        for (status, body, code) in [
            (
                403,
                r#"{"error_code":"memory_access_disabled","detail":"private"}"#,
                "memory_access_disabled",
            ),
            (
                403,
                r#"{"error_code":"memory_consent_denied","detail":"private"}"#,
                "memory_consent_denied",
            ),
            (503, "private", "memory_service_failure"),
            (200, r#"{"items":[],"next_cursor":null}"#, ""),
        ] {
            let _mock = Mock::given(method("GET"))
                .and(path("/memory/list"))
                .respond_with(ResponseTemplate::new(status).set_body_string(body))
                .expect(1)
                .mount_as_scoped(&server)
                .await;
            let out = gateway.call("profile", &json!({})).await;
            assert!(!out.contains("private"));
            let value: Value = serde_json::from_str(&out).unwrap();
            if code.is_empty() {
                assert_eq!(value["items"], json!([]));
            } else {
                assert_eq!(value["error"]["code"], code);
                assert!(value.get("items").is_none());
            }
            assert_eq!(memory_output_indicates_service_failure(&out), status == 503);
        }
    }

    #[tokio::test]
    async fn lost_update_response_retires_other_session_selection_and_marks_unknown_execution() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/memory/snapshots"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({})))
            .mount(&server)
            .await;
        Mock::given(method("PUT"))
            .and(path("/memory/correct/old"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({"memory_id":"new"}))
                    .set_delay(Duration::from_secs(2)),
            )
            .expect(1)
            .mount(&server)
            .await;
        let gateway = MemoriaToolGateway::new(Some(server.uri()), Some("fixture".into()));
        let session = "recall-before-timeout";
        MemoriaToolGateway::record_recall_for_producer(
            session,
            Some("owner-timeout"),
            "test",
            1,
            vec!["old".into()],
        );
        let result = memory_tool_result(gateway.call_with_timeout("update",&json!({
            "user_id":"owner-timeout","session_id":"writer","memory_id":"old","content":"revised","reason":"correction"
        }),Duration::from_millis(200)).await);
        assert!(
            crate::execution_outcome::outcome_is_unknown(result.metadata.as_ref()),
            "{}",
            result.output
        );
        assert!(MemoriaToolGateway::latest_recall(session).is_none());
        assert!(!crate::execution_outcome::outcome_is_unknown(
            memory_tool_result(memory_unavailable("remember", "circuit open"))
                .metadata
                .as_ref()
        ));
    }

    #[tokio::test]
    async fn timed_out_memory_reads_back_off_without_leaking_transport_details() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/memory/list"))
            .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_secs(2)))
            .expect(2)
            .mount(&server)
            .await;
        let gateway = MemoriaToolGateway::new(Some(server.uri()), Some("fixture".into()));
        for _ in 0..3 {
            let out = gateway
                .call_with_timeout("profile", &json!({}), Duration::from_millis(200))
                .await;
            assert!(memory_output_indicates_service_failure(&out));
            assert!(!out.contains(&server.uri()));
        }
        assert!(gateway.is_circuit_open());
    }

    #[test]
    fn preference_index_distinguishes_empty_from_unusable_results() {
        assert_eq!(
            profile_index(r#"{"items":[],"next_cursor":null}"#, None),
            json!({"items":[],"has_more":false})
        );
        let cursor = "a".repeat(32);
        for next in [cursor.clone(), "A".repeat(32), "b".repeat(32)] {
            let page = json!({"items":[{"memory_id":next,"memory_type":"profile","content":"private"}],"next_cursor":next});
            assert_eq!(
                profile_index(&page.to_string(), Some(&cursor)),
                invalid_read("profile")
            );
        }
        for body in [
            "",
            "null",
            r#"{"items":[]}"#,
            r#"{"items":[],"next_cursor":"invalid"}"#,
            r#"{"items":[{"memory_id":"p","memory_type":"profile","content":"private"}],"next_cursor":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}"#,
            r#"{"items":[{"memory_id":"p","content":"private","memory_type":"working"}],"next_cursor":null}"#,
            r#"{"items":[{"content":"private","memory_type":"profile"}],"next_cursor":null}"#,
        ] {
            let result = profile_index(body, None);
            assert_eq!(result["error"]["code"], "memory_invalid_response");
            assert!(!result.to_string().contains("private"));
        }
    }

    #[test]
    fn build_direct_request_omits_identity_when_absent() {
        let args = json!({"query": "test"});
        let (_, pl, _) = MemoriaToolGateway::build_direct_request("http://mem", "recall", &args);
        assert!(pl.get("session_id").is_none());
        assert!(pl.get("user_id").is_none());
    }

    #[test]
    fn build_cloud_proxy_request_maps_remember_to_store_route() {
        let args = json!({
            "content": "prefers smoke tests",
            "memory_type": "profile",
            "session_id": "sess-1",
            "user_id": "user-1"
        });
        let (endpoint, payload, method) = MemoriaToolGateway::build_cloud_proxy_request(
            "https://cloud.example",
            "remember",
            &args,
        )
        .expect("cloud remember route");
        assert_eq!(endpoint, "https://cloud.example/memory/store");
        assert!(matches!(method, HttpMethod::Post));
        assert_eq!(payload["content"], "prefers smoke tests");
    }

    #[test]
    fn build_cloud_proxy_request_maps_recall_to_retrieve_route() {
        let args = json!({
            "query": "smoke tests",
            "session_id": "sess-1",
            "user_id": "user-1"
        });
        let (endpoint, payload, method) =
            MemoriaToolGateway::build_cloud_proxy_request("https://cloud.example", "recall", &args)
                .expect("cloud recall route");
        assert_eq!(endpoint, "https://cloud.example/memory/retrieve");
        assert!(matches!(method, HttpMethod::Post));
        assert_eq!(payload["query"], "smoke tests");
    }

    #[test]
    fn opaque_memory_ids_round_trip_as_one_path_segment() {
        let args = json!({"memory_id":"a/b ?#%文","content":"updated","reason":"correction","signal":"useful"});
        let encoded = "a%2Fb%20%3F%23%25%E6%96%87";
        for (op, suffix, route) in [
            ("expand", "", "expand"),
            ("update", "/correct", "correct"),
            ("feedback", "/feedback", "feedback"),
        ] {
            let (direct, _, _) = MemoriaToolGateway::build_direct_request("http://mem", op, &args);
            assert_eq!(direct, format!("http://mem/v1/memories/{encoded}{suffix}"));
            let (proxy, _, _) =
                MemoriaToolGateway::build_cloud_proxy_request("http://proxy", op, &args).unwrap();
            assert_eq!(proxy, format!("http://proxy/memory/{route}/{encoded}"));
        }
        let (proxy, _, _) = MemoriaToolGateway::build_cloud_proxy_request(
            "http://proxy",
            "expand",
            &json!({"memory_id":"retrieve"}),
        )
        .unwrap();
        assert_eq!(proxy, "http://proxy/memory/expand/retrieve");
    }

    #[test]
    fn build_cloud_proxy_request_maps_update_by_id_route() {
        let args = json!({
            "memory_id": "mem-1",
            "content": "updated text",
            "reason": "correction"
        });
        let (endpoint, payload, method) =
            MemoriaToolGateway::build_cloud_proxy_request("https://cloud.example", "update", &args)
                .expect("cloud update route");
        assert_eq!(endpoint, "https://cloud.example/memory/correct/mem-1");
        assert!(matches!(method, HttpMethod::Put));
        assert_eq!(payload["new_content"], "updated text");
    }

    #[test]
    fn build_cloud_proxy_request_maps_feedback_route() {
        let args = json!({
            "memory_id": "mem-2",
            "signal": "useful"
        });
        let (endpoint, payload, method) = MemoriaToolGateway::build_cloud_proxy_request(
            "https://cloud.example",
            "feedback",
            &args,
        )
        .expect("cloud feedback route");
        assert_eq!(endpoint, "https://cloud.example/memory/feedback/mem-2");
        assert!(matches!(method, HttpMethod::Post));
        assert_eq!(payload["signal"], "useful");
    }

    #[tokio::test]
    async fn explicit_feedback_still_reaches_the_memory_service() {
        use wiremock::matchers::{body_partial_json, header, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/memory/feedback/memory-1"))
            .and(header("authorization", "Bearer token"))
            .and(body_partial_json(json!({"signal": "wrong"})))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"status":"completed"})))
            .expect(1)
            .mount(&server)
            .await;
        let gateway = MemoriaToolGateway::new(Some(server.uri()), Some("token".to_string()));
        let output = gateway
            .call_with_timeout(
                "feedback",
                &json!({"memory_id":"memory-1", "signal":"wrong"}),
                Duration::from_secs(1),
            )
            .await;
        assert_eq!(
            serde_json::from_str::<Value>(&output).unwrap()["status"],
            "completed"
        );
        server.verify().await;
    }

    #[test]
    fn build_request_transport_requires_server_proxy_auth() {
        let result = MemoriaToolGateway::build_request_transport(
            None,
            None,
            "remember",
            &json!({
                "content": "prefers smoke tests"
            }),
        );
        match astra_core::MemoriaSettings::from_env().master_key {
            Some(_) => assert!(result.is_ok(), "direct server path must remain available"),
            None => {
                let error = result.expect_err("without direct config this should stay an error");
                assert!(error.contains("MEMORIA_MASTER_KEY"));
            }
        }
    }

    #[test]
    fn empty_success_response_is_not_evidence_of_no_memories() {
        let value = MemoriaToolGateway::empty_success_response("recall", reqwest::StatusCode::OK);
        assert_eq!(value["error"]["code"], "memory_invalid_response");
    }

    #[test]
    fn empty_success_response_remember_rejects_missing_receipt() {
        let value = MemoriaToolGateway::empty_success_response("remember", reqwest::StatusCode::OK);
        assert!(value.get("error").is_some());
        assert!(value.get("status").is_none());
    }

    // ── Session isolation via v2 `scope` → v1 `session_scope` ──

    #[test]
    fn recall_scope_session_requires_session_id() {
        let args = json!({"query": "test", "top_k": 5, "scope": "session"});
        let (endpoint, pl, _) =
            MemoriaToolGateway::build_direct_request("http://mem", "recall", &args);
        assert!(
            endpoint.is_empty(),
            "scope=session without session_id must short-circuit to an error"
        );
        assert!(pl.get("error").is_some_and(Value::is_string));
    }

    #[test]
    fn recall_scope_session_sets_session_scope_only() {
        let args = json!({
            "query": "test",
            "top_k": 5,
            "session_id": "sess-abc",
            "scope": "session",
        });
        let (endpoint, pl, _) =
            MemoriaToolGateway::build_direct_request("http://mem", "recall", &args);
        assert_eq!(endpoint, "http://mem/v1/memories/retrieve");
        assert_eq!(pl["session_id"], "sess-abc");
        assert_eq!(pl["session_scope"], "only");
    }

    #[tokio::test]
    async fn strict_recall_checks_each_page_before_limiting_results_or_listing_omitted_ids() {
        use wiremock::matchers::{body_partial_json, query_param};
        let server = MockServer::start().await;
        let admission = Arc::default();
        let gateway = index_gateway(&server, &admission);
        let args = json!({"query":"release","scope":"session","session_id":"s",
            "project":"Juniper","memory_type":"working","top_k":1});
        let ranked = json!({"memory_id":"r1","user_id":"memoria-owner","session_id":"s",
            "memory_type":"working","subject_id":"project:Juniper","content":"ranked"});
        for (key, wrong) in [
            ("subject_id", "project:Other"),
            ("memory_type", "semantic"),
            ("user_id", "other-owner"),
        ] {
            let mut foreign = ranked.clone();
            foreign["memory_id"] = json!("foreign-id");
            foreign["content"] = json!("foreign-content");
            foreign[key] = json!(wrong);
            for bad_rank in [true, false] {
                let rows = if bad_rank {
                    json!([ranked, foreign])
                } else {
                    json!([ranked])
                };
                let _rank = Mock::given(method("POST"))
                    .and(path("/v1/memories/retrieve"))
                    .and(body_partial_json(
                        json!({"subject_id":"project:Juniper","top_k":1}),
                    ))
                    .respond_with(ResponseTemplate::new(200).set_body_json(json!({"items":rows})))
                    .expect(1)
                    .mount_as_scoped(&server)
                    .await;
                let _supplement = Mock::given(method("GET"))
                    .and(query_param("subject_id", "project:Juniper"))
                    .respond_with(
                        ResponseTemplate::new(200).set_body_json(json!({"items":[foreign]})),
                    )
                    .expect(u64::from(!bad_rank))
                    .mount_as_scoped(&server)
                    .await;
                let result = gateway.call("recall", &args).await;
                assert!(!result.contains("foreign-"), "{result}");
                assert_eq!(memoria_output_is_error(&result), bad_rank, "{result}");
                if !bad_rank {
                    let response: Value = serde_json::from_str(&result).unwrap();
                    assert_eq!(response["items"][0]["memory_id"], "r1");
                    let warning = &response["astra_memory_reconciliation"];
                    assert!(warning["message"].is_string());
                    assert!(warning.get("omitted_ids").is_none());
                }
            }
        }
    }

    #[test]
    fn strict_recall_response_rejects_foreign_session_before_prompt_decoration() {
        let args = json!({
            "scope": "session",
            "session_id": "session-1",
            "user_id": "user-1"
        });
        let raw = json!([{
            "memory_id": "foreign",
            "content": "must never surface",
            "session_id": "session-2",
            "user_id": "user-1"
        }]);
        let error = validate_strict_recall_response(&raw, &args, None)
            .expect_err("foreign session content must fail closed");
        assert!(error.starts_with("memory_scope_violation:"));
        assert!(!error.contains("must never surface"));
    }

    #[test]
    fn strict_recall_response_requires_owner_when_runtime_knows_owner() {
        let args = json!({
            "scope": "session",
            "session_id": "session-1",
            "user_id": "user-1"
        });
        let missing_owner = json!([{
            "memory_id": "unproven",
            "session_id": "session-1"
        }]);
        assert!(validate_strict_recall_response(&missing_owner, &args, None).is_err());

        let valid = json!([{
            "memory_id": "owned",
            "session_id": "session-1",
            "user_id": "user-1"
        }]);
        validate_strict_recall_response(&valid, &args, None).unwrap();
    }

    #[test]
    fn edge_strict_recall_still_rejects_foreign_session_without_user_field() {
        let args = json!({"scope": "session", "session_id": "session-1"});
        let valid = json!([{"memory_id": "m1", "session_id": "session-1"}]);
        validate_strict_recall_response(&valid, &args, None).unwrap();
        let foreign = json!([{"memory_id": "m2", "session_id": "session-2"}]);
        assert!(validate_strict_recall_response(&foreign, &args, None).is_err());
    }

    #[test]
    fn recall_scope_all_omits_session_scope() {
        let args = json!({
            "query": "test",
            "top_k": 10,
            "session_id": "sess-abc",
            "scope": "all",
        });
        let (_, pl, _) = MemoriaToolGateway::build_direct_request("http://mem", "recall", &args);
        assert!(pl.get("session_scope").is_none());
    }

    #[test]
    fn recall_omits_session_fields_when_absent() {
        let args = json!({"query": "test", "top_k": 10});
        let (_, pl, _) = MemoriaToolGateway::build_direct_request("http://mem", "recall", &args);
        assert!(pl.get("session_id").is_none());
        assert!(pl.get("session_scope").is_none());
    }

    #[test]
    fn recall_routes_to_v1_retrieve_endpoint() {
        let args = json!({"query": "test", "top_k": 10});
        let (endpoint, _, _) =
            MemoriaToolGateway::build_direct_request("http://mem", "recall", &args);
        assert_eq!(endpoint, "http://mem/v1/memories/retrieve");
    }

    // ── Owner-scoped memory and caller tags ─────────────────────────

    #[test]
    fn remember_adds_only_the_category_tag_by_default() {
        let args = json!({"content": "private fact", "memory_type": "feedback"});
        let (endpoint, pl, _) =
            MemoriaToolGateway::build_direct_request("http://mem", "remember", &args);
        assert_eq!(endpoint, "http://mem/v1/memories");
        let tags: Vec<&str> = pl["extra_metadata"]["tags"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap())
            .collect();
        assert_eq!(tags, vec!["astra:feedback"]);
    }

    #[test]
    fn remember_preserves_caller_tags_and_deduplicates_category_tag() {
        let args = json!({
            "content": "owner-scoped convention",
            "memory_type": "feedback",
            "importance": 0.9,
            "tags": ["custom:tag", "astra:feedback"],
        });
        let (endpoint, pl, _) =
            MemoriaToolGateway::build_direct_request("http://mem", "remember", &args);
        assert_eq!(endpoint, "http://mem/v1/memories");
        let tags: Vec<&str> = pl["extra_metadata"]["tags"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap())
            .collect();
        assert_eq!(
            tags.iter().filter(|t| **t == "astra:feedback").count(),
            1,
            "category tag must not duplicate: {tags:?}"
        );
        assert!(tags.contains(&"custom:tag"));
        assert_eq!(pl["extra_metadata"]["importance"], 0.9);
        assert!(pl.get("initial_confidence").is_none());
        assert!(pl.get("tags").is_none());
    }

    #[test]
    fn typed_recall_checks_proxy_and_rejects_mismatches_before_selection() {
        let args = json!({"query":"q","memory_type":"procedural"});
        let (_, body, _) =
            MemoriaToolGateway::build_cloud_proxy_request("http://server", "recall", &args)
                .unwrap();
        assert_eq!(body["memory_types"], json!(["procedural"]));
        let mut ids = Vec::new();
        let out = MemoriaToolGateway::decorate_recall_response_with_view(
            json!([{"memory_id":"a","memory_type":"working","content":"wrong row"}]),
            &mut ids,
            &args,
            None,
        );
        assert!(memoria_output_is_error(&out));
        assert!(ids.is_empty());
        assert!(!out.contains("wrong row"));
    }

    #[test]
    fn unsupported_memory_fields_are_rejected_before_dispatch() {
        for (op, args) in [
            ("recall", json!({"memory_type":"unknown"})),
            ("profile", json!({"scope":"session"})),
            ("remember", json!({"content":"ok","importance":1.2})),
            (
                "update",
                json!({"memory_id":"id","content":"new","reason":"fix","tags_add":["x"]}),
            ),
            ("recall", json!({"tags":["ignored"]})),
        ] {
            assert!(MemoriaToolGateway::validate_before_side_effects(op, &args).is_some());
        }
    }

    #[test]
    fn recall_does_not_add_an_unrequested_tag_filter() {
        let args = json!({"query": "q", "top_k": 5});
        let (_, pl, _) = MemoriaToolGateway::build_direct_request("http://mem", "recall", &args);
        assert!(pl.get("include_tags").is_none());
    }

    #[test]
    fn purge_with_memory_ids() {
        let args = json!({"memory_ids": ["id1", "id2"], "reason": "user cleanup"});
        let (_, pl, _) = MemoriaToolGateway::build_direct_request("http://mem", "forget", &args);
        assert!(pl["memory_ids"].is_array());
        assert!(pl.get("topic").is_none());
    }

    #[test]
    fn purge_with_one_opaque_memory_id_becomes_one_element_array() {
        let args = json!({"memory_id": "id1,id2", "reason": "batch cleanup"});
        let (_, pl, _) = MemoriaToolGateway::build_direct_request("http://mem", "forget", &args);
        let ids = pl["memory_ids"].as_array().expect("should be array");
        assert_eq!(ids, &vec![json!("id1,id2")]);
    }

    // ── P9: auto-snapshot naming helper (pure) ────────────────────────

    #[test]
    fn pre_op_snapshot_name_format() {
        use super::*;
        assert_eq!(
            pre_op_snapshot_name("forget", 1_700_000_000_000),
            "pre_forget_1700000000000"
        );
        assert_eq!(pre_op_snapshot_name("update", 42), "pre_update_42");
        for op in ["forget", "update"] {
            assert!(
                astra_memoria::validate_snapshot_name(&pre_op_snapshot_name(op, 1_700_000_000_000))
                    .is_ok()
            );
        }
    }

    #[tokio::test]
    async fn direct_snapshot_create_rejects_names_memoria_would_rewrite() {
        let error = memoria_snapshot_create(&"s".repeat(41)).await.unwrap_err();
        assert!(error.contains("40 UTF-8 bytes"), "{error}");
    }

    #[tokio::test]
    async fn invalid_memory_requests_never_reach_the_backend_or_create_snapshots() {
        let server = MockServer::start().await;
        let client = MemoriaToolGateway::new(Some(server.uri()), Some("token".to_string()));
        for tier in ["T1", "user-explicit"] {
            let args =
                json!({"action":"remember","content":"Prefer brief summaries.","trust_tier":tier});
            assert!(crate::schemas::validate_tool_arguments("memory", &args).is_err());
            assert!(client.call("remember", &args).await.contains("trust_tier"));
        }
        let scope_on_store = json!({"action":"remember","content":"Keep this.","scope":"session"});
        let rejection = crate::schemas::validate_tool_arguments("memory", &scope_on_store)
            .expect_err("recall-only fields must be rejected before dispatch");
        assert!(rejection.to_string().contains("scope filters recall"));
        for extra in [
            json!({"query":"style"}),
            json!({"scope":"session"}),
            json!({"memory_ids":["other"]}),
            json!({"selection_id":"earlier"}),
            json!({"trust_tier":"T1Verified"}),
        ] {
            for target in [json!({"query":"style"}), json!({"memory_id":"m1"})] {
                let mut args = json!({"action":"update","content":"new","reason":"fix"});
                args.as_object_mut()
                    .unwrap()
                    .extend(target.as_object().unwrap().clone());
                args.as_object_mut()
                    .unwrap()
                    .extend(extra.as_object().unwrap().clone());
                assert!(
                    crate::schemas::validate_tool_arguments("memory", &args).is_err(),
                    "{args}"
                );
                assert!(
                    memoria_output_is_error(&client.call("update", &args).await),
                    "{args}"
                );
            }
        }
        for (op, args, field) in [
            (
                "remember",
                json!({"memory_type":"profile","content":"only here","scope":"session"}),
                "working",
            ),
            (
                "update",
                json!({"memory_id":"m1","content":"unchanged","reason":"reclassify","memory_type":"semantic"}),
                "memory_type",
            ),
            ("forget", json!({"memory_id":"m1"}), "reason"),
            ("profile", json!({"query":"style"}), "recall"),
            ("profile", json!({"memory_type":"working"}), "recall"),
            (
                "update",
                json!({"memory_id":"m1","content":"fixed"}),
                "reason",
            ),
            (
                "update",
                json!({"memory_id":"m1","content":"fixed","reason":" "}),
                "reason",
            ),
            (
                "update",
                json!({"memory_id":"m1","reason":"fix"}),
                "content",
            ),
            (
                "update",
                json!({"query":"style","content":" ","reason":"fix"}),
                "content",
            ),
            (
                "update",
                json!({"query":"style","memory_id":" ","content":"fixed","reason":"fix"}),
                "memory_id",
            ),
        ] {
            let out = client.call(op, &args).await;
            assert!(
                memoria_output_is_error(&out) && out.contains(field),
                "{out}"
            );
        }
        assert!(server.received_requests().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn rejected_write_explains_the_request_without_exposing_stored_content() {
        for (content, status, body, code, recovery) in [
            (
                "界".repeat(11_000),
                422,
                "private stored memory",
                "memory_content_too_large",
                "32 KiB",
            ),
            (
                "A short preference".to_owned(),
                403,
                "API key missing required scope: memory:write",
                "memory_write_scope_missing",
                "memory:write",
            ),
            (
                "A short preference".to_owned(),
                403,
                r#"{"error_code":"memory_consent_denied","detail":"private stored memory"}"#,
                "memory_consent_denied",
                "write grant",
            ),
            (
                "A short preference".to_owned(),
                403,
                "Blocked: Memory blocked: contains sensitive content (private stored memory)",
                "memory_content_blocked",
                "Remove sensitive",
            ),
            (
                "A short preference".to_owned(),
                403,
                "private stored memory",
                "memory_request_rejected",
                "unknown",
            ),
        ] {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/memory/store"))
                .respond_with(ResponseTemplate::new(status).set_body_string(body))
                .expect(1)
                .mount(&server)
                .await;
            let gateway = MemoriaToolGateway::new(Some(server.uri()), Some("test-token".into()));
            let output = gateway
                .call_with_timeout(
                    "remember",
                    &json!({"content":content,"memory_type":"semantic"}),
                    Duration::from_secs(2),
                )
                .await;
            let receipt: Value = serde_json::from_str(&output).unwrap();
            assert_eq!(receipt["error"]["http_status"], status);
            assert_eq!(receipt["error"]["code"], code);
            assert!(receipt["error"].get("backend_detail").is_none());
            assert!(
                receipt["error"]["recovery"]
                    .as_str()
                    .unwrap()
                    .contains(recovery)
            );
            assert!(!output.contains("private stored memory"));
            assert!(output.len() < 1024);
            server.verify().await;
        }
    }

    #[test]
    fn contradictory_write_receipts_preserve_unknown_execution() {
        for (operation, body) in [
            (
                "remember",
                json!({"status":"completed","memory_id":"A","success":false}),
            ),
            ("remember", json!({"memory_id":"A","is_active":false})),
            ("update", json!({"memory_id":"B","is_active":false})),
            ("remember", json!({"memory_id":"A","id":"B"})),
            ("remember", json!({"status":"partial"})),
            ("remember", json!({"memory_id":"A","skipped":true})),
            ("update", json!({"status":"deleted","memory_id":"B"})),
            (
                "forget",
                json!({"status":"completed","deleted_count":1,"error":"private"}),
            ),
            ("forget", json!({"status":"failed","purged":1})),
            ("feedback", json!({"status":"failed","success":true})),
        ] {
            let receipt = memory_write_receipt(
                operation,
                &["A".into()],
                reqwest::StatusCode::OK,
                body.clone(),
            );
            assert_eq!(receipt, unknown_write(operation), "{body}");
            let result = memory_tool_result(receipt.to_string());
            assert!(crate::execution_outcome::outcome_is_unknown(
                result.metadata.as_ref()
            ));
        }
    }

    #[test]
    fn partial_and_accepted_http_responses_never_confirm_writes() {
        for op in ["remember", "update", "forget", "feedback", "reflect"] {
            let body = json!({"memory_id":"m", "purged":1});
            assert_eq!(
                memory_write_receipt(
                    op,
                    &["m".into()],
                    reqwest::StatusCode::PARTIAL_CONTENT,
                    body
                ),
                unknown_write(op)
            );
            let status = reqwest::StatusCode::ACCEPTED;
            assert_eq!(
                MemoriaToolGateway::empty_success_response(op, status),
                json!({"status":"accepted"})
            );
            for body in [
                json!({}),
                json!({"status":"completed"}),
                json!({"status":"partial","purged":1}),
            ] {
                let receipt = memory_write_receipt(op, &["a".into()], status, body);
                assert_eq!(receipt["status"], "accepted", "{op}: {receipt}");
            }
        }
    }

    #[test]
    fn management_receipts_preserve_safe_outcomes() {
        for (status, body, expected) in [
            (200, json!({"result":"private memory"}), "completed"),
            (
                200,
                json!({"skipped":true,"cooldown_remaining_s":3600}),
                "skipped",
            ),
            (
                200,
                json!({"status":"degraded","warnings":["private memory"]}),
                "degraded",
            ),
            (200, json!({"status":"partial"}), "partial"),
            (202, json!({}), "accepted"),
            (202, json!({"status":"pending"}), "pending"),
            (202, json!({"status":"degraded"}), "degraded"),
            (202, json!({"status":"skipped"}), "skipped"),
        ] {
            assert_eq!(
                memory_management_receipt(reqwest::StatusCode::from_u16(status).unwrap(), &body),
                Ok(json!({"status":expected})),
                "{body}"
            );
        }
        for body in [
            json!({"status":"failed","error":"private memory"}),
            json!({"status":"rejected"}),
            json!({"status":"unexpected"}),
            json!({"skipped":"yes"}),
        ] {
            let error = memory_management_receipt(reqwest::StatusCode::OK, &body).unwrap_err();
            assert!(!error.contains("private memory"));
        }
    }

    #[test]
    fn store_receipt_cannot_distinguish_fresh_and_existing_notes() {
        for row in [
            json!({"memory_id":"note","session_id":"current","created_at":null,"retrieval_score":null}),
            json!({"memory_id":"note","session_id":"other","created_at":"2026-01-01"}),
        ] {
            let receipt = memory_write_receipt("remember", &[], reqwest::StatusCode::CREATED, row);
            assert_eq!(receipt, json!({"status":"completed","memory_id":"note"}));
        }
    }

    #[tokio::test]
    async fn remember_requires_a_confirmed_http_write_receipt() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        for body in [
            "",
            "{}",
            r#"{"memory_id":""}"#,
            r#"{"memory_id":" "}"#,
            r#"{"memory_id":12}"#,
            "not-json",
            r#"{"error":null}"#,
            r#"{"memory_id":"mem-ok"}"#,
            r#"{"memory_id":"mem-ok","session_id":"other","created_at":null,"retrieval_score":null}"#,
            r#"{"memory_id":"mem-ok","session_id":"current","created_at":"2026-01-01","retrieval_score":null}"#,
            r#"{"memory_id":"mem-ok","session_id":"current","created_in_session":true}"#,
        ] {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/memory/store"))
                .respond_with(ResponseTemplate::new(201).set_body_string(body))
                .expect(1)
                .mount(&server)
                .await;
            let gateway = MemoriaToolGateway::new(Some(server.uri()), Some("test-token".into()));
            let output = gateway
                .call_with_timeout(
                    "remember",
                    &json!({
                        "content": "A durable preference for small focused changes",
                        "memory_type": "semantic", "session_id":"current"
                    }),
                    Duration::from_secs(1),
                )
                .await;
            let response: Value = serde_json::from_str(&output).unwrap();
            if body.contains("mem-ok") {
                assert_eq!(response, json!({"status":"completed","memory_id":"mem-ok"}));
            } else {
                let result = memory_tool_result(output);
                assert!(
                    crate::execution_outcome::outcome_is_unknown(result.metadata.as_ref()),
                    "body={body:?}, response={response}"
                );
                assert!(response.get("status").is_none());
            }
            server.verify().await;
        }
    }

    #[tokio::test]
    #[serial]
    async fn direct_remember_writes_once_without_retrieve_preflight() {
        use wiremock::matchers::{header, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        // A high, intentionally unbounded ranking score must not redirect a
        // write: retrieval is not a duplicate-probability oracle and should
        // not be contacted by the direct remember path at all.
        Mock::given(method("POST"))
            .and(path("/v1/memories/retrieve"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "memories": [{
                    "memory_id": "existing",
                    "retrieval_score": 100.0,
                    "content": "unrelated historical memory"
                }]
            })))
            .expect(0)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/v1/memories"))
            .and(header("authorization", "Bearer direct-test-key"))
            .and(header("x-user-id", "user-direct"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "status": "completed",
                "memory_id": "mem-new"
            })))
            .expect(1)
            .mount(&server)
            .await;

        let _env = MemoriaEnvGuard::set(&server.uri(), "direct-test-key");
        let gateway = MemoriaToolGateway::new(None, None);
        let output = gateway
            .call_with_timeout(
                "remember",
                &json!({
                    "content": "A fresh, intentionally distinct fact",
                    "memory_type": "semantic",
                    "session_id": "session-direct",
                    "user_id": "user-direct"
                }),
                Duration::from_secs(1),
            )
            .await;

        let parsed: Value = serde_json::from_str(&output).expect("write response must be JSON");
        assert_eq!(parsed["memory_id"], "mem-new");
        server.verify().await;
    }

    #[tokio::test]
    #[serial]
    async fn direct_remember_preserves_accepted_with_or_without_an_id() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        for body in [
            json!({}),
            json!({"memory_id": "mem-new", "status": "completed"}),
        ] {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/v1/memories"))
                .respond_with(ResponseTemplate::new(202).set_body_json(&body))
                .expect(1)
                .mount(&server)
                .await;
            let _env = MemoriaEnvGuard::set(&server.uri(), "direct-test-key");
            let output = MemoriaToolGateway::new(None, None)
                .call_with_timeout(
                    "remember",
                    &json!({"content": "A fresh fact", "memory_type": "semantic", "user_id": "user-direct"}),
                    Duration::from_secs(1),
                )
                .await;
            let receipt: Value = serde_json::from_str(&output).unwrap();
            assert_eq!(receipt["status"], "accepted");
            assert_eq!(receipt.get("memory_id"), body.get("memory_id"));
            server.verify().await;
        }
    }

    // ── P8: reason required on forget / update ────────────────────────

    #[test]
    fn forget_without_reason_rejected_loudly() {
        let args = json!({"memory_id": "m1"});
        let (ep, pl, _) = MemoriaToolGateway::build_direct_request("http://mem", "forget", &args);
        assert!(ep.is_empty(), "no endpoint → runtime short-circuits");
        let err = pl["error"].as_str().unwrap();
        assert!(err.contains("reason"), "error mentions reason: {err}");
        assert!(err.contains("audit"), "error mentions audit: {err}");
    }

    #[test]
    fn forget_with_empty_reason_rejected() {
        let args = json!({"memory_id": "m1", "reason": "   "});
        let (ep, pl, _) = MemoriaToolGateway::build_direct_request("http://mem", "forget", &args);
        assert!(ep.is_empty(), "whitespace-only reason is empty");
        assert!(pl["error"].as_str().unwrap().contains("reason"));
    }

    #[test]
    fn update_with_valid_reason_builds_correct_endpoint() {
        let args = json!({
            "memory_id": "m1",
            "content": "fixed",
            "reason": "user said the tool name changed last week"
        });
        let (ep, pl, _) = MemoriaToolGateway::build_direct_request("http://mem", "update", &args);
        assert!(ep.ends_with("/v1/memories/m1/correct"));
        assert_eq!(
            pl["reason"].as_str(),
            Some("user said the tool name changed last week")
        );
    }

    #[test]
    fn forget_with_valid_reason_builds_purge_endpoint() {
        let args = json!({
            "memory_id": "m1",
            "reason": "memory is stale; user confirmed"
        });
        let (ep, pl, _) = MemoriaToolGateway::build_direct_request("http://mem", "forget", &args);
        assert!(ep.ends_with("/v1/memories/purge"));
        assert_eq!(
            pl["reason"].as_str(),
            Some("memory is stale; user confirmed")
        );
    }
}

#[cfg(test)]
mod memoria_http_client_tests {
    use super::*;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[test]
    fn runtime_context_replaces_prompt_owned_identity_fields() {
        let projected = MemoriaToolGateway::args_with_runtime_context(
            &json!({
                "action": "recall",
                "query": "relevant decisions",
                "session_id": "spoofed-session",
                "user_id": "spoofed-user",
                "turn": 999,
                "_attribution_id": "spoofed-producer"
            }),
            Some(" session-1 "),
            Some(" user-1 "),
            7,
            "run-1",
        );

        assert!(projected.get("action").is_none());
        assert_eq!(projected["query"], "relevant decisions");
        assert_eq!(projected["session_id"], "session-1");
        assert_eq!(projected["user_id"], "user-1");
        assert_eq!(projected["turn"], 7);
        assert_eq!(projected["_attribution_id"], "run-1");
    }

    #[test]
    fn exact_forget_requires_consistent_terminal_evidence() {
        let ids = ["first".to_owned(), "second".to_owned()];
        let project = |body| memory_write_receipt("forget", &ids, reqwest::StatusCode::OK, body);
        for (count, status, resolution) in [
            (0, "not_found", "none_requested_confirmed"),
            (1, "partial", "aggregate_count_only"),
            (2, "completed", "all_requested_confirmed"),
        ] {
            let expected = json!({"status":status,"requested_count":2,"deleted_count":count,
                                  "unresolved_count":2-count,"identity_resolution":resolution});
            assert_eq!(project(json!({"purged":count})), expected);
            assert_eq!(project(expected.clone()), expected);
        }
        for body in [
            json!({}),
            json!({"purged":3}),
            json!({"purged":1,"deleted_count":2}),
            json!({"purged":2,"unresolved_count":1}),
            json!({"purged":2,"requested_memory_ids":["first","other"]}),
            json!({"purged":2,"requested_memory_ids":["first","first"]}),
            json!({"purged":2,"requested_memory_ids":["first"]}),
            json!({"purged":2,"requested_memory_ids":null}),
            json!({"purged":2,"identity_resolution":"aggregate_count_only"}),
            json!({"status":"not_found","purged":2}),
        ] {
            assert_eq!(project(body)["error"]["outcome_unknown"], true);
        }
        for status in ["accepted", "pending", "queued"] {
            let receipt = project(json!({"status":status,"purged":2}));
            assert_eq!(receipt["status"], status);
            assert!(receipt.get("purged").is_none());
        }
        assert!(
            MemoriaToolGateway::empty_success_response("forget", reqwest::StatusCode::NO_CONTENT)
                .get("error")
                .is_some()
        );
    }

    #[test]
    fn sensitive_memory_detection_preserves_whitespace_insensitive_needles() {
        use super::*;
        assert!(contains_sensitive_memory_content(
            "Please remember p a s s w o r d : hunter2 for later"
        ));
        assert!(contains_sensitive_memory_content(
            "api_key = secret-value\nkeep this handy"
        ));
    }

    // ── P6: decorate_recall_response (freshness + per-response identity) ──

    fn days_ago_ts(days: i64) -> String {
        let secs = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        let total_days = secs / 86_400 - days;
        // Inverse Howard-Hinnant
        let z = total_days + 719_468;
        let era = z.div_euclid(146_097);
        let doe = (z - era * 146_097) as u64;
        let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
        let y = yoe as i64 + era * 400;
        let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
        let mp = (5 * doy + 2) / 153;
        let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
        let m = (if mp < 10 { mp + 3 } else { mp - 9 }) as u32;
        let y = if m <= 2 { y + 1 } else { y };
        format!("{y:04}-{m:02}-{d:02}T00:00:00Z")
    }

    #[test]
    fn decorate_recall_appends_freshness_suffix_per_memory() {
        use super::*;
        let raw = serde_json::json!([
            {
                "memory_id": "m1",
                "content": "fresh memory",
                "observed_at": days_ago_ts(0),
                "trust_tier": "T1",
            },
            {
                "memory_id": "m2",
                "content": "mid memory",
                "observed_at": days_ago_ts(10),
                "trust_tier": "T3",
            },
            {
                "memory_id": "m3",
                "content": "stale memory",
                "observed_at": days_ago_ts(200),
                "trust_tier": "T3",
            },
        ])
        .to_string();
        let mut newly = Vec::new();
        let out = MemoriaToolGateway::decorate_recall_response(&raw, &mut newly);
        let arr: Vec<Value> = serde_json::from_str(&out).unwrap();
        assert_eq!(arr.len(), 3);
        assert_eq!(
            arr[0]["content"].as_str().unwrap(),
            "fresh memory",
            "≤1 day → no suffix"
        );
        let c2 = arr[1]["content"].as_str().unwrap();
        assert!(
            c2.ends_with(" (within the two months)"),
            "T3 10d bucket mismatch: {c2}"
        );
        let c3 = arr[2]["content"].as_str().unwrap();
        assert!(
            c3.ends_with(" (stale — verify first)"),
            "T3 200d → stale, got {c3}"
        );
        assert_eq!(newly, vec!["m1", "m2", "m3"]);
    }

    #[test]
    fn decorate_recall_deduplicates_duplicate_ids_within_one_response() {
        use super::*;
        let raw = serde_json::json!([
            {"memory_id": "m-duplicate", "content": "first result"},
            {"memory_id": "m-duplicate", "content": "first result", "retrieval_score": 0.4},
            {"memory_id": "m-new", "content": "new one"},
        ])
        .to_string();
        let mut newly = Vec::new();
        let out = MemoriaToolGateway::decorate_recall_response(&raw, &mut newly);
        let arr: Vec<Value> = serde_json::from_str(&out).unwrap();
        assert_eq!(
            arr.len(),
            2,
            "duplicate IDs must collapse within one response"
        );
        assert_eq!(arr[0]["content"].as_str(), Some("first result"));
        assert_eq!(arr[1]["memory_id"].as_str(), Some("m-new"));
        assert_eq!(newly, vec!["m-duplicate", "m-new"]);
    }

    #[tokio::test]
    async fn broad_recall_prefers_exact_git_and_global_preferences_without_filtering() {
        let server = MockServer::start().await;
        let git = "git:0123456789abcdef0123456789abcdef:Juniper";
        let other = "git:00000000000000000000000000000000:Juniper";
        let session = "broad-recall-project";
        let page = json!([
            {"memory_id":"foreign","subject_id":other,"memory_type":"profile","content":"foreign"},
            {"memory_id":"plain","subject_id":"project:Juniper","content":"plain"},
            {"memory_id":"global","memory_type":"profile","content":"ask before publishing"},
            {"memory_id":"local","subject_id":git,"content":"publish only after approval"},
            {"memory_id":"literal","subject_id":other,"content":"review"},
            {"memory_id":"review","subject_id":other,"content":"explicit target"}
        ]);
        Mock::given(method("POST"))
            .and(path("/memory/retrieve"))
            .respond_with(ResponseTemplate::new(200).set_body_json(page))
            .expect(3)
            .mount(&server)
            .await;
        for (project, view, expected) in [
            (
                Some(git),
                "overview",
                ["review", "literal", "local", "global"],
            ),
            (Some(git), "full", ["review", "literal", "foreign", "plain"]),
            (
                Some("Juniper"),
                "overview",
                ["review", "literal", "foreign", "plain"],
            ),
        ] {
            let gateway = MemoriaToolGateway::new(Some(server.uri()), Some("fixture".into()))
                .with_git_project(project);
            let output = gateway.call("recall", &json!({
                "query":"review", "top_k":4, "session_id":session, "user_id":"owner", "view":view
            })).await;
            let rows: Vec<Value> = serde_json::from_str(&output).unwrap();
            assert_eq!(
                MemoriaToolGateway::latest_recall(session)
                    .unwrap()
                    .memory_ids,
                expected
            );
            assert_eq!(rows[2]["memory_id"], expected[2]);
            if view == "full" {
                assert!(rows[0].get("previously_recalled_id").is_none());
            }
        }
        for request in server.received_requests().await.unwrap() {
            let payload: Value = serde_json::from_slice(&request.body).unwrap();
            assert!(payload.get("subject_id").is_none());
            assert_eq!(payload["top_k"], 8);
        }
    }

    #[tokio::test]
    async fn broad_recall_marks_previous_ids_without_suppressing_corrections() {
        let server = MockServer::start().await;
        let gateway = MemoriaToolGateway::new(Some(server.uri()), Some("fixture".into()));
        for (turn, text) in [(1, "ask before publishing"), (2, "never publish")] {
            let _read = Mock::given(method("POST"))
                .and(path("/memory/retrieve"))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!([
                    {"memory_id":"same","content":text,"memory_type":"profile","previously_recalled_id":true},
                    {"memory_id":format!("new-{turn}"),"content":"other"}
                ])))
                .expect(1)
                .mount_as_scoped(&server)
                .await;
            let output = gateway.call("recall", &json!({
                "session_id":"broad-recall-repeat", "user_id":"owner", "query":"publish", "turn":turn
            })).await;
            let rows: Vec<Value> = serde_json::from_str(&output).unwrap();
            assert_eq!(rows[0]["content"], text);
            assert_eq!(
                rows[0]["previously_recalled_id"].as_bool(),
                (turn == 2).then_some(true)
            );
            assert!(rows[1].get("previously_recalled_id").is_none());
        }
    }

    #[tokio::test]
    async fn recall_diversifies_before_limiting_and_selects_only_visible_ids() {
        use wiremock::matchers::{body_partial_json, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        let git = "git:0123456789abcdef0123456789abcdef:Juniper";
        let other = "git:00000000000000000000000000000000:Juniper";
        let session = "recall-diversity";
        let gateway = MemoriaToolGateway::new(Some(server.uri()), Some("fixture".into()))
            .with_git_project(Some(git));
        let hit = |id: &str, text: &str, subject: &str| {
            json!({
                "memory_id":id, "content":text, "subject_id":subject, "memory_type":"semantic"
            })
        };
        let args = json!({"query":"发布前审计", "project":"Juniper", "session_id":session,
            "user_id":"diversity-owner", "top_k":3});
        for subject in [git, git, other] {
            let page = json!({"items":[
                hit("a", "rehearse release", git),
                hit("copy", "rehearse release", git),
                hit("b", "audit migrations", git),
                hit("literal", "发布前审计", git),
                hit("last", "rehearse release", subject)
            ], "has_more":false});
            let _read = Mock::given(method("POST"))
                .and(path("/memory/retrieve"))
                .and(body_partial_json(json!({"subject_id":git,"top_k":6})))
                .respond_with(ResponseTemplate::new(200).set_body_json(page))
                .expect(1)
                .mount_as_scoped(&server)
                .await;
            let output = gateway.call("recall", &args).await;
            let selection = MemoriaToolGateway::latest_recall(session);
            if subject != git {
                assert!(memoria_output_is_error(&output));
                assert!(selection.is_none());
                assert!(!output.contains("rehearse release"));
                continue;
            }
            let result: Value = serde_json::from_str(&output).unwrap();
            let ids = result["items"]
                .as_array()
                .unwrap()
                .iter()
                .map(|row| row["memory_id"].as_str().unwrap())
                .collect::<Vec<_>>();
            assert_eq!(ids, ["literal", "a", "b"]);
            assert_eq!(selection.unwrap().memory_ids, ids);
            assert_eq!(result["has_more"], true);
        }
    }

    #[test]
    fn recall_diversity_preserves_exact_targets_scopes_and_uncertain_prefixes() {
        let note = |id: &str, subject: &str| {
            json!({"memory_id":id, "memory_type":"semantic",
            "subject_id":subject, "content":"same"})
        };
        let mut partial = note("partial", "project:A");
        partial["truncated"] = json!(true);
        let mut different_kind = note("preference", "project:A");
        different_kind["memory_type"] = json!("profile");
        let page = json!([
            note("old", "project:A"),
            note("old", "project:A"),
            note("target", "project:A"),
            note("other", "project:B"),
            partial,
            different_kind
        ]);
        let read = |args: Value| {
            let mut ids = Vec::new();
            MemoriaToolGateway::decorate_recall_response_with_view(
                page.clone(),
                &mut ids,
                &args,
                None,
            );
            ids
        };
        assert_eq!(
            read(json!({"query":"target"})),
            ["target", "other", "partial", "preference", "old"]
        );
        assert_eq!(read(json!({"query":"Target", "top_k":1})), ["old"]);
        assert_eq!(
            read(json!({"query":"target", "scope":"session"})),
            ["old", "target", "other", "partial", "preference"]
        );
    }

    #[test]
    fn profile_deduplicates_ids_only_after_validating_originals() {
        let first = json!({"memory_id":"a", "memory_type":"profile", "content":"same"});
        let second = json!({"memory_id":"b", "memory_type":"profile", "content":"same"});
        let page = json!({"items":[first, first, second], "next_cursor":null});
        let result = profile_index(&page.to_string(), None);
        assert_eq!(result["items"].as_array().unwrap().len(), 2);
        assert_eq!(result["items"][1]["memory_id"], "b");
        let mut conflict = page;
        conflict["items"][1]["content"] = json!("different");
        assert!(
            profile_index(&conflict.to_string(), None)
                .get("error")
                .is_some()
        );
    }

    #[tokio::test]
    async fn incomplete_and_conflicting_reads_never_create_a_selection() {
        let server = wiremock::MockServer::start().await;
        let gateway = MemoriaToolGateway::new(Some(server.uri()), Some("fixture".into()));
        let session = "unconfirmed-read";
        let row = json!({"memory_id":"a","content":"first"});
        for (status, body) in [
            (202, json!([row])),
            (206, json!([row])),
            (200, json!({"skipped":true,"items":[row]})),
            (200, json!([row, {"memory_id":"a","content":"different"}])),
        ] {
            let _mock = wiremock::Mock::given(wiremock::matchers::path("/memory/retrieve"))
                .respond_with(wiremock::ResponseTemplate::new(status).set_body_json(body))
                .expect(1)
                .mount_as_scoped(&server)
                .await;
            let output = gateway
                .call(
                    "recall",
                    &json!({"session_id":session,"query":"test","top_k":1}),
                )
                .await;
            assert_eq!(
                serde_json::from_str::<Value>(&output).unwrap(),
                invalid_read("recall")
            );
            assert!(MemoriaToolGateway::latest_recall(session).is_none());
        }
    }

    #[test]
    fn latest_selection_receipt_resolves_without_model_copying_identities() {
        let session_id = "selection-receipt-resolution";
        MemoriaToolGateway::reset_session_process_state(session_id);
        MemoriaToolGateway::record_recall_for_producer(
            session_id,
            Some(session_id),
            "test",
            4,
            vec!["m1".into(), "m2".into()],
        );
        let selection = MemoriaToolGateway::latest_recall(session_id).unwrap();

        let (resolved, _) = MemoriaToolGateway::resolve_selection_reference(
            "forget",
            &json!({
                "selection_id": selection.selection_id(),
                "session_id": session_id,
                "user_id": session_id,
                "reason": "user selected these resources"
            }),
        )
        .unwrap();

        assert_eq!(resolved["memory_ids"], json!(["m1", "m2"]));
        assert!(resolved.get("selection_id").is_none());
        assert!(MemoriaToolGateway::validate_before_side_effects("forget", &resolved).is_none());
        let context: Value = serde_json::from_str(
            &MemoriaToolGateway::latest_selection_context(session_id).unwrap(),
        )
        .unwrap();
        assert_eq!(context["schema"], "astra.resource_selection.v1");
        assert_eq!(context["selection_id"], selection.selection_id());
        assert_eq!(context["identities"], json!(["m1", "m2"]));
        MemoriaToolGateway::reset_session_process_state(session_id);
    }

    #[tokio::test]
    async fn selection_must_still_match_after_the_safety_snapshot() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let session = "forget-during-correction";
        let owner = Some("snapshot-race-owner");
        let state = astra_memoria::memoria_runtime_state();
        Mock::given(method("POST"))
            .and(path("/memory/snapshots"))
            .respond_with(move |_: &wiremock::Request| {
                drop(state.begin_mutation(owner, &["old".into()], None).unwrap());
                ResponseTemplate::new(201).set_body_json(json!({"status":"created"}))
            })
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(path("/memory/purge"))
            .respond_with(ResponseTemplate::new(200))
            .expect(0)
            .mount(&server)
            .await;
        state.record_recall_for_producer(
            session,
            owner,
            "test",
            1,
            vec!["old".into(), "other".into()],
        );
        let selection = state.latest_recall(session).unwrap();
        let gateway = MemoriaToolGateway::new(Some(server.uri()), Some("fixture".into()));
        let output = gateway
            .call(
                "forget",
                &json!({
                    "selection_id":selection.selection_id(), "session_id":session, "user_id":owner,
                    "reason":"remove the selected memories"
                }),
            )
            .await;
        assert!(output.contains("no longer available"), "{output}");
        server.verify().await;
    }

    #[tokio::test]
    async fn invalid_deletion_targets_never_reach_the_snapshot_or_backend() {
        let server = wiremock::MockServer::start().await;
        let gateway = MemoriaToolGateway::new(Some(server.uri()), Some("token".into()));
        for mut args in [
            json!({}),
            json!({"session_id":"sess-42"}),
            json!({"topic":"old"}),
            json!({"topic":"old","memory_id":"a"}),
            json!({"memory_id":"a","memory_ids":["b"]}),
            json!({"memory_id":"a","selection_id":"recent"}),
            json!({"memory_ids":["a",".."]}),
            json!({"memory_ids":["a"," "]}),
            json!({"memory_id":" a"}),
        ] {
            args["action"] = json!("forget");
            args["reason"] = json!("test");
            assert!(crate::schemas::validate_tool_arguments("memory", &args).is_err());
            assert!(
                MemoriaToolGateway::build_direct_request(&server.uri(), "forget", &args)
                    .0
                    .is_empty()
            );
            let result = gateway.call("forget", &args).await;
            assert!(
                serde_json::from_str::<Value>(&result).unwrap()["error"].is_string(),
                "{result}"
            );
        }
        assert!(server.received_requests().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn selection_receipt_executes_one_confirmed_bulk_mutation() {
        use wiremock::matchers::{body_json, header, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/memory/snapshots"))
            .and(header("authorization", "Bearer token"))
            .respond_with(ResponseTemplate::new(201).set_body_json(json!({"status": "created"})))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/memory/purge"))
            .and(header("authorization", "Bearer token"))
            .and(body_json(json!({
                "memory_ids": ["m1", "m2"],
                "reason": "user selected these resources"
            })))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "status": "completed",
                "requested_memory_ids": ["m2", "m1"],
                "requested_count": 2,
                "deleted_count": 2,
                "unresolved_count": 0
            })))
            .expect(1)
            .mount(&server)
            .await;

        let session_id = "selection-confirmed-bulk-mutation";
        let sibling = "selection-sibling";
        let owner = "bulk-mutation-owner";
        for (session, ids) in [
            (session_id, vec!["m1".into(), "m2".into()]),
            (sibling, vec!["m2".into()]),
        ] {
            MemoriaToolGateway::record_recall_for_producer(session, Some(owner), "test", 4, ids);
        }
        let selection_id = MemoriaToolGateway::latest_recall(session_id)
            .unwrap()
            .selection_id();
        let gateway = MemoriaToolGateway::new(Some(server.uri()), Some("token".to_string()));

        let output = gateway
            .call_with_timeout(
                "forget",
                &json!({
                    "selection_id": selection_id,
                    "user_id": owner,
                    "session_id": session_id,
                    "reason": "user selected these resources"
                }),
                Duration::from_secs(1),
            )
            .await;

        assert_eq!(
            serde_json::from_str::<Value>(&output).unwrap()["status"],
            "completed"
        );
        assert!(
            MemoriaToolGateway::latest_recall(session_id).is_none(),
            "dispatch retires the selection"
        );
        assert!(MemoriaToolGateway::latest_recall(sibling).is_none());
        MemoriaToolGateway::reset_session_process_state(sibling);
        server.verify().await;
        MemoriaToolGateway::reset_session_process_state(session_id);
    }

    #[tokio::test]
    async fn recall_only_issues_a_selection_for_the_entire_visible_set() {
        use astra_memoria::MAX_EXACT_PURGE_IDS as LIMIT;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let gateway = MemoriaToolGateway::new(Some(server.uri()), Some("token".into()));
        let session = "selection-size-boundary";
        for (count, content, selectable) in [
            (LIMIT, "note".to_owned(), true),
            (LIMIT + 1, "note".to_owned(), false),
            (32, "记".repeat(90), true),
            (32, "记".repeat(280), false),
            (LIMIT, "note".to_owned(), true),
            (0, "note".to_owned(), false),
        ] {
            let rows: Vec<_> = (0..count)
                .map(|i| json!({"memory_id":format!("m{i}"),"content":content}))
                .collect();
            let _page = Mock::given(method("POST"))
                .and(path("/memory/retrieve"))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({"memories":rows})))
                .expect(1)
                .mount_as_scoped(&server)
                .await;
            let output = gateway
                .call(
                    "recall",
                    &json!({
                        "session_id":session, "user_id":session, "query":"notes", "top_k":LIMIT + 1
                    }),
                )
                .await;
            let result: Value = serde_json::from_str(&output).unwrap();
            assert_eq!(result["memories"].as_array().unwrap().len(), count);
            let selection = MemoriaToolGateway::latest_recall(session);
            if selectable {
                assert_eq!(selection.unwrap().memory_ids.len(), count);
            } else {
                assert!(
                    selection.is_none(),
                    "neither a prefix nor an old selection is valid"
                );
            }
        }
    }

    #[test]
    fn stale_selection_receipt_cannot_target_a_newer_selection() {
        let session_id = "selection-stale-rejection";
        MemoriaToolGateway::reset_session_process_state(session_id);
        MemoriaToolGateway::record_recall_for_producer(
            session_id,
            Some(session_id),
            "test",
            1,
            vec!["m1".into()],
        );
        let stale = MemoriaToolGateway::latest_recall(session_id)
            .unwrap()
            .selection_id();
        MemoriaToolGateway::record_recall_for_producer(
            session_id,
            Some(session_id),
            "test",
            2,
            vec!["m2".into()],
        );

        let error = MemoriaToolGateway::resolve_selection_reference(
            "forget",
            &json!({
                "selection_id": stale,
                "session_id": session_id,
                "user_id": session_id,
                "reason": "cleanup"
            }),
        )
        .unwrap_err();

        assert_eq!(
            error["error_kind"],
            astra_core::ErrorKind::ToolInvalidArgs.as_str()
        );
        let current = MemoriaToolGateway::latest_recall(session_id).unwrap();
        assert!(!error.to_string().contains(&current.selection_id()));
        assert!(error["error"].as_str().unwrap().contains("Recall"));
        MemoriaToolGateway::reset_session_process_state(session_id);
    }

    #[test]
    fn direct_master_key_transport_projects_scope_out_of_domain_payload() {
        let args = json!({"user_id": " user-1 "});
        let mut direct_payload = json!({"user_id": " user-1 ", "query": "q"});
        assert_eq!(
            project_direct_memoria_scope(None, None, &args, &mut direct_payload),
            Some("user-1".to_string())
        );
        assert_eq!(direct_payload, json!({"query": "q"}));

        let mut cloud_payload = json!({"user_id": " user-1 ", "query": "q"});
        assert_eq!(
            project_direct_memoria_scope(
                Some("https://cloud"),
                Some("token"),
                &args,
                &mut cloud_payload,
            ),
            None,
            "the authenticated cloud proxy owns tenant projection"
        );
        assert_eq!(cloud_payload["user_id"], " user-1 ");
    }

    #[test]
    fn dropped_recall_invocation_releases_its_lifecycle_token() {
        let session_id = "cancelled-recall-guard";
        MemoriaToolGateway::reset_session_process_state(session_id);

        let guard = RecallInvocationGuard::begin(session_id, None, "run-1", 1).unwrap();
        assert_eq!(
            astra_memoria::memoria_runtime_state().in_flight_recall_count(session_id),
            1
        );

        drop(guard);

        assert_eq!(
            astra_memoria::memoria_runtime_state().in_flight_recall_count(session_id),
            0
        );
        MemoriaToolGateway::reset_session_process_state(session_id);
    }

    #[test]
    fn decorate_recall_preserves_supported_object_envelopes() {
        use super::*;
        for key in ["memories", "items", "results"] {
            let raw = serde_json::json!({
                key: [{"memory_id": "m-envelope", "content": "same fact"}],
                "total": 1,
                "debug": {"raw_content":"unbounded duplicate"},
            })
            .to_string();
            let mut returned = Vec::new();
            let out = MemoriaToolGateway::decorate_recall_response(&raw, &mut returned);
            let parsed: Value = serde_json::from_str(&out).unwrap();
            assert_eq!(parsed[key].as_array().map(Vec::len), Some(1));
            assert_eq!(parsed["total"], 1);
            assert!(!out.contains("unbounded duplicate"));
            assert_eq!(returned, vec!["m-envelope"]);
        }
        let ambiguous = r#"{"items":[],"results":[{"memory_id":"m"}]}"#;
        let mut returned = Vec::new();
        assert!(memoria_output_is_error(
            &MemoriaToolGateway::decorate_recall_response(ambiguous, &mut returned)
        ));
        assert!(returned.is_empty());
    }

    #[test]
    fn recall_previews_are_bounded_and_expand_reads_current_content_by_id() {
        let text = format!("{}end-of-record", "文".repeat(300));
        let row = json!({"memory_id":"m1", "content":text, "source":text, "extra_metadata":{"copy":text}});
        let raw = json!([row, {"memory_id":"m2","content":"unselected"}]);
        for (args, limit) in [
            (json!({"top_k":1}), 280),
            (json!({"top_k":1,"view":"compact"}), 96),
        ] {
            let mut selected = Vec::new();
            let out = MemoriaToolGateway::decorate_recall_response_with_view(
                raw.clone(),
                &mut selected,
                &args,
                None,
            );
            assert_eq!(selected, ["m1"]);
            assert!(!out.contains("end-of-record"));
            let rows: Value = serde_json::from_str(&out).unwrap();
            assert_eq!(rows[0]["content"], format!("{}…", "文".repeat(limit)));
            assert_eq!(rows[0]["truncated"], true);
        }
        let preview =
            MemoriaToolGateway::decorate_expand_response(&row.to_string(), "m1", Some("overview"));
        assert!(!preview.contains("end-of-record"));
        let partial = json!({"memory_id":"m1", "content":"backend preview", "truncated":true});
        let projected = MemoriaToolGateway::decorate_expand_response(
            &partial.to_string(),
            "m1",
            Some("overview"),
        );
        assert_eq!(
            serde_json::from_str::<Value>(&projected).unwrap()["truncated"],
            true
        );
        let wrong = MemoriaToolGateway::decorate_expand_response(&row.to_string(), "other", None);
        assert!(memoria_output_is_error(&wrong) && !wrong.contains("end-of-record"));
        let blank = MemoriaToolGateway::decorate_expand_response(
            r#"{"memory_id":"m1","content":" "}"#,
            "m1",
            None,
        );
        assert!(memoria_output_is_error(&blank));
        let detail =
            MemoriaToolGateway::decorate_expand_response(&row.to_string(), "m1", Some("detail"));
        assert_eq!(
            serde_json::from_str::<Value>(&detail).unwrap()["content"],
            text
        );
        let full = MemoriaToolGateway::decorate_recall_response_with_view(
            raw,
            &mut Vec::new(),
            &json!({"view":"full"}),
            None,
        );
        assert_eq!(
            serde_json::from_str::<Value>(&full).unwrap()[0]["content"],
            text
        );
    }

    #[test]
    fn profile_rejects_negative_evidence_before_projecting_previews() {
        for page in [
            json!({"items":[], "next_cursor":null, "status":"failed"}),
            json!({"items":[{"memory_id":"a","content":"old","memory_type":"profile","is_active":false}], "next_cursor":null}),
        ] {
            assert_eq!(
                profile_index(&page.to_string(), None),
                invalid_read("profile")
            );
        }
    }

    #[test]
    fn malformed_recall_never_supplies_evidence_or_echoes_the_response() {
        for body in [
            "private",
            r#"{"error":"private","items":[{"memory_id":"untrusted"}]}"#,
            r#"{"result":"private"}"#,
            r#"{"success":false,"items":[{"memory_id":"a","content":"private"}]}"#,
            r#"{"status":"failed","items":[{"memory_id":"b","content":"private"}]}"#,
            r#"[{"memory_id":"c","is_active":false,"content":"private"}]"#,
            r#"[{"content":"private"}]"#,
            r#"[{"memory_id":"m1","content":"  "}]"#,
        ] {
            let mut returned = Vec::new();
            let out = MemoriaToolGateway::decorate_recall_response(body, &mut returned);
            assert!(memoria_output_is_error(&out));
            assert!(!out.contains("private"));
            assert!(returned.is_empty());
        }
    }

    #[test]
    fn decorate_recall_empty_array_is_noop() {
        use super::*;
        let mut newly = Vec::new();
        let out = MemoriaToolGateway::decorate_recall_response("[]", &mut newly);
        let arr: Vec<Value> = serde_json::from_str(&out).unwrap();
        assert!(arr.is_empty());
        assert!(newly.is_empty());
    }

    #[test]
    fn remember_rejects_sensitive_secret_content() {
        use super::*;
        let args = json!({
            "content": "production api_key: sk-live-1234567890abcdef",
            "memory_type": "semantic",
        });
        let (endpoint, payload, _) =
            MemoriaToolGateway::build_direct_request("http://mem", "remember", &args);
        assert!(
            endpoint.is_empty(),
            "secret-bearing memory must not be sent"
        );
        assert!(
            payload["error"]
                .as_str()
                .unwrap_or_default()
                .contains("sensitive")
        );
    }

    #[tokio::test]
    async fn cloud_path_validates_destructive_args_before_network() {
        use super::*;
        let client =
            MemoriaToolGateway::new(Some("http://127.0.0.1:9".into()), Some("token".into()));
        let out = client
            .call_with_timeout(
                "forget",
                &json!({"memory_id": "m1"}),
                Duration::from_millis(1),
            )
            .await;
        assert!(out.contains("requires a non-empty `reason`"));
    }
}
