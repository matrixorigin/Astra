//! Memoria (memory service) HTTP client for tool execution.
//!
//! Provides HTTP client for storing, retrieving, and managing memories
//! via the Memoria API, with circuit breaker for resilience.
//!
//! This module is shared between CLI and server — both use HTTP proxy
//! calls to the Memoria service.

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::{Value, json};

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

const PROFILE_INDEX_LIMIT: usize = 5;
const MEMORY_COMPACT_VIEW_MAX_CHARS: usize = 96;
const MEMORY_OVERVIEW_VIEW_MAX_CHARS: usize = 280;

fn recall_limit(args: &Value) -> usize {
    args.get("top_k")
        .and_then(Value::as_u64)
        .unwrap_or(10)
        .clamp(1, astra_memoria::MAX_STRICT_RECALL_RESULTS as u64) as usize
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

fn usable_note(row: &Value) -> bool {
    row["memory_id"]
        .as_str()
        .is_some_and(|id| astra_memoria::validate_memory_id(id).is_ok())
        && row["content"]
            .as_str()
            .is_some_and(|text| !text.trim().is_empty())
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
                | "observed_at"
                | "updated_at"
                | "created_at"
                | "session_id"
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

/// A small, query-free entry point. Never treat a malformed page as an empty
/// profile or pass the original backend payload through to the model.
fn profile_index(body: &str, cursor: Option<&str>) -> Value {
    let invalid = || invalid_read("profile");
    let Ok(mut page) = serde_json::from_str::<Value>(body) else {
        return invalid();
    };
    if !page["error"].is_null() {
        return invalid();
    }
    let next = match page.get("next_cursor") {
        Some(Value::Null) => None,
        Some(Value::String(id))
            if astra_memoria::valid_list_cursor(id) && Some(id.as_str()) != cursor =>
        {
            Some(id.clone())
        }
        _ => return invalid(),
    };
    let Some(rows) = page["items"].as_array_mut() else {
        return invalid();
    };
    if rows.len() > PROFILE_INDEX_LIMIT
        || next.as_ref().is_some_and(|id| {
            rows.last().and_then(|row| row["memory_id"].as_str()) != Some(id.as_str())
        })
    {
        return invalid();
    }
    for item in rows.iter_mut() {
        if item["memory_type"] != "profile" || !usable_note(item) {
            return invalid();
        }
        let Some(row) = item.as_object_mut() else {
            return invalid();
        };
        row.retain(|key, _| matches!(key.as_str(), "memory_id" | "content"));
        truncate_preview(row, MEMORY_COMPACT_VIEW_MAX_CHARS);
    }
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

/// Prompt-facing Memoria tool transport with a small failure circuit breaker.
///
/// This gateway translates LLM cognitive verbs to the Memoria wire protocol.
/// Runtime orchestration depends on [`astra_memoria::MemoriaPort`] instead; all
/// ephemeral session state is owned by [`astra_memoria::MemoriaRuntimeState`].
pub struct MemoriaToolGateway {
    pub cloud_base: Option<String>,
    pub cloud_token: Option<String>,
    memoria_port: Option<Arc<dyn astra_memoria::MemoriaPort>>,
    composition_port_required: bool,
    circuit: MemoryCircuitBreaker,
}

struct RecallInvocationGuard {
    session_id: String,
    user_id: Option<String>,
    producer_id: String,
    turn: u32,
    token: Option<String>,
}

impl RecallInvocationGuard {
    fn begin(
        session_id: &str,
        user_id: Option<&str>,
        producer_id: &str,
        turn: u32,
    ) -> Option<Self> {
        let token = astra_memoria::memoria_runtime_state().begin_recall(session_id, user_id)?;
        Some(Self {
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

fn exact_memory_ids_from_args(args: &Value) -> Vec<String> {
    let mut ids = args
        .get("memory_ids")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(str::trim)
        .filter(|id| !id.is_empty())
        .map(str::to_string)
        .collect::<Vec<_>>();
    if ids.is_empty()
        && let Some(id) = args
            .get("memory_id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|id| !id.is_empty())
    {
        ids.push(id.to_string());
    }
    let mut seen = std::collections::HashSet::new();
    ids.retain(|id| seen.insert(id.clone()));
    ids
}

fn confirmed_purge_count(output: &str) -> Option<u64> {
    let response = serde_json::from_str::<Value>(output).ok()?;
    if response["status"] != "completed" {
        return None;
    }
    response
        .get("purged")
        .or_else(|| response.get("deleted_count"))?
        .as_u64()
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

pub fn memory_operation_requires_write(operation: &str) -> bool {
    matches!(
        operation,
        "remember" | "forget" | "update" | "reflect" | "feedback"
    )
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
    if !response.is_object() {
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
    if response.get("error").is_some_and(|error| !error.is_null())
        || response.get("success") == Some(&Value::Bool(false))
        || matches!(
            response.get("status").and_then(Value::as_str),
            Some("error" | "failed")
        )
    {
        return Err(if management {
            "memory backend did not complete the operation"
        } else {
            "memory backend rejected the write"
        });
    }
    if management {
        match response.get("skipped") {
            Some(Value::Bool(true)) => return Ok("skipped"),
            Some(Value::Bool(false)) | None => {}
            _ => return Err(INVALID_MEMORY_WRITE_RECEIPT),
        }
    }
    let status = match response.get("status").and_then(Value::as_str) {
        None | Some("ok" | "success" | "completed" | "created" | "updated" | "deleted") => {
            "completed"
        }
        Some("not_found") if tool_operation == Some("forget") => "not_found",
        Some("degraded") if management => "degraded",
        Some("skipped") if management => "skipped",
        Some("rejected") if management => {
            return Err("memory backend rejected the operation");
        }
        Some("queued") => "queued",
        Some("pending") => "pending",
        Some("accepted") => "accepted",
        Some("partial") => "partial",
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

/// A mutation can return a deduplicated record or metadata inherited from an
/// older record. Write authority permits its receipt, not that stored content.
/// Project every ordinary write the same way, without an additional read grant.
pub fn memory_write_receipt(
    operation: &str,
    args: &Value,
    http_status: reqwest::StatusCode,
    body: &str,
) -> Option<Value> {
    if !memory_operation_requires_write(operation)
        || (operation == "reflect" && http_status != reqwest::StatusCode::ACCEPTED)
    {
        return None;
    }
    let invalid = || unknown_write(operation);
    let Ok(response) = serde_json::from_str::<Value>(body) else {
        return Some(invalid());
    };
    let status = match memory_receipt_status(&response, http_status, Some(operation)) {
        Ok(status) => status,
        Err(INVALID_MEMORY_WRITE_RECEIPT) => return Some(invalid()),
        Err(error) => return Some(json!({"error": error})),
    };
    let mut receipt = json!({"status":status});
    if matches!(operation, "remember" | "update")
        && (status == "completed" || response.get("memory_id").is_some())
    {
        let id = match astra_memoria::confirmed_memory_id(&response) {
            Ok(id) => id,
            Err(_) => return Some(invalid()),
        };
        receipt["memory_id"] = json!(id);
        if operation == "update"
            && status == "completed"
            && let Some(previous) = args["memory_id"].as_str()
            && previous != id
            && astra_memoria::validate_memory_id(previous).is_ok()
        {
            receipt["replaces_memory_id"] = json!(previous);
        }
    }
    if operation == "forget" {
        if !matches!(status, "queued" | "pending" | "accepted") {
            let requested = exact_memory_ids_from_args(args).len() as u64;
            if requested > 0 {
                let Ok((_, outcome)) = astra_memoria::exact_purge_outcome(&response, requested)
                else {
                    return Some(invalid());
                };
                receipt["status"] = json!(outcome);
            }
            for key in [
                "purged",
                "deleted_count",
                "requested_count",
                "unresolved_count",
            ] {
                if let Some(count) = response.get(key) {
                    let Some(count) = count.as_u64() else {
                        return Some(invalid());
                    };
                    receipt[key] = json!(count);
                }
            }
        }
        if response
            .get("warning")
            .is_some_and(|warning| !warning.is_null())
        {
            receipt["warning"] = json!(
                "The memory service reported a purge warning; verify the returned counts before assuming all requested memories were removed."
            );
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
    Some(receipt)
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

fn validate_strict_recall_response(raw_text: &str, args: &Value) -> Result<(), String> {
    if args.get("scope").and_then(Value::as_str) != Some("session") {
        return Ok(());
    }
    let session_id = args
        .get("session_id")
        .and_then(Value::as_str)
        .ok_or_else(|| "memory_scope_violation: strict recall is missing session_id".to_string())?;
    let payload = serde_json::from_str::<Value>(raw_text).map_err(|error| {
        format!("memory_scope_violation: strict recall response is not valid JSON: {error}")
    })?;
    if let Some(user_id) = args.get("user_id").and_then(Value::as_str) {
        let scope = astra_memoria::MemoryScope::new(user_id, session_id)?;
        astra_memoria::validate_strict_recall_payload(&payload, &scope).map(|_| ())
    } else {
        // Edge callers do not own the bearer identity. The authenticated
        // server validates the full pair; retain a local session assertion.
        astra_memoria::validate_strict_recall_session_payload(&payload, session_id)
    }
}

fn merge_strict_recall_working_memory(raw_text: &str, working_text: &str, args: &Value) -> String {
    let Ok(mut original) = serde_json::from_str::<Value>(raw_text) else {
        return raw_text.to_string();
    };
    let Ok(working) = serde_json::from_str::<Value>(working_text) else {
        return raw_text.to_string();
    };
    let limit = recall_limit(args);
    astra_memoria::merge_strict_recall_working_memory(&mut original, &working, limit);
    serde_json::to_string(&original).unwrap_or_else(|_| raw_text.to_string())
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

    /// Record memory IDs surfaced to the LLM in a given session
    /// (process-global store).
    ///
    /// This is an observability ledger only. It must never be used
    /// to hide a later explicit `recall` result: a read operation is governed
    /// by its current query, scope, and backend response.
    ///
    /// This is the single canonical surfaced-evidence ledger for the
    /// process; callers use the gateway rather than maintaining a second
    /// recall lifecycle. Prompt assembly performs any per-payload
    /// deduplication locally and does not consult this ledger as a gate.
    pub fn record_seen(session_id: &str, ids: impl IntoIterator<Item = String>) {
        astra_memoria::memoria_runtime_state().record_seen(session_id, ids);
    }

    /// Snapshot surfaced IDs for a session (process-global store);
    /// caller drops the clone after use.
    ///
    /// Public: see [`record_seen`].
    pub fn seen_snapshot(session_id: &str) -> std::collections::HashSet<String> {
        astra_memoria::memoria_runtime_state().seen_snapshot(session_id)
    }

    /// Clear the surfaced-evidence set for a session. Intended for
    /// session-end cleanup. Public so the runtime's session-end path
    /// can keep tool-side state in lock-step with its own seen ledger.
    pub fn reset_seen(session_id: &str) {
        astra_memoria::memoria_runtime_state().reset_seen(session_id);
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
                "instruction": "For a referential follow-up about these selected resources, use selection_id directly. Do not recall again and do not invent or transcribe identities."
            })
            .to_string(),
        )
    }

    fn resolve_selection_reference(
        op: &str,
        args: &Value,
    ) -> Result<(Value, Option<RecallSnapshot>), Value> {
        let mut resolved = args.clone();
        if op != "forget" {
            return Ok((resolved, None));
        }
        let Some(selection_id) = args
            .get("selection_id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|selection_id| !selection_id.is_empty())
        else {
            return Ok((resolved, None));
        };
        if args.get("memory_id").is_some() || args.get("memory_ids").is_some() {
            return Err(json!({
                "error": "memory(action=forget) accepts selection_id or explicit memory identities, not both",
                "error_kind": astra_core::ErrorKind::ToolInvalidArgs.as_str(),
            }));
        }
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
        let selection = Self::latest_recall(session_id).ok_or_else(|| {
            json!({
                "error": "the referenced resource selection is no longer available; read the resources once to create a fresh selection receipt",
                "error_kind": astra_core::ErrorKind::ToolInvalidArgs.as_str(),
            })
        })?;
        if selection.selection_id() != selection_id {
            return Err(json!({
                "error": "selection_id does not match the latest producer-owned selection for this session",
                "error_kind": astra_core::ErrorKind::ToolInvalidArgs.as_str(),
                "expected_selection_id": selection.selection_id(),
            }));
        }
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

    /// Clear all process-global memory state for a session. Long-lived CLI
    /// and server processes call this at the session boundary so surfaced
    /// memory ids and selections cannot bleed into the next session.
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
        Self::decorate_recall_response_with_view(raw_text, returned_memory_ids, &Value::Null)
    }

    fn decorate_recall_response_with_view(
        raw_text: &str,
        returned_memory_ids: &mut Vec<String>,
        args: &Value,
    ) -> String {
        let Ok(mut parsed) = serde_json::from_str::<Value>(raw_text) else {
            return invalid_read("recall").to_string();
        };
        if !parsed["error"].is_null() {
            return invalid_read("recall").to_string();
        }
        let Some(arr) = astra_memoria::strict_recall_entries_mut(&mut parsed) else {
            return invalid_read("recall").to_string();
        };
        if !arr.iter().all(usable_note) {
            return invalid_read("recall").to_string();
        }
        // Deduplicate only within this one backend response. Historical
        // surfaced state is intentionally not consulted: explicit recall is a
        // repeatable read, and an empty result must not conflate a cache/dedup
        // decision with the backend's actual answer.
        if let Some(kind) = args.get("memory_type").and_then(Value::as_str)
            && arr.iter().any(|row| row["memory_type"] != kind)
        {
            return json!({"error":"Memory service returned a different type than requested. No results were selected."}).to_string();
        }
        let limit = recall_limit(args);
        let mut response_ids = std::collections::HashSet::new();
        arr.retain(|item| {
            response_ids.len() < limit && response_ids.insert(item["memory_id"].clone())
        });
        let view = args
            .get("view")
            .and_then(Value::as_str)
            .unwrap_or("overview");
        for item in arr.iter_mut() {
            project_memory(item, view);
            if let Some(id) = item["memory_id"].as_str() {
                returned_memory_ids.push(id.to_owned());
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
        if view != "full"
            && let Some(envelope) = parsed.as_object_mut()
        {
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
        if !parsed["error"].is_null()
            || parsed["memory_id"] != requested_id
            || !usable_note(&parsed)
        {
            return invalid_read("expand").to_string();
        }
        if let Some(level) = requested_level {
            project_memory(&mut parsed, level);
            parsed["resolved_level"] = json!(level);
        }
        serde_json::to_string(&parsed).unwrap_or_else(|_| raw_text.to_string())
    }

    /// Builds a tool result that confirms purge success to the agent.
    /// Use this instead of returning the raw Memoria `{}` response.
    pub fn purge_result_to_agent_response(raw: &Value, filter: &str) -> Value {
        let deleted = raw
            .get("deleted_count")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        json!({
            "status": "completed",
            "deleted_count": deleted,
            "message": Self::purge_success_message(deleted, filter),
        })
    }

    /// Returns a human-readable success message for a purge response.
    pub fn purge_success_message(deleted_count: u64, filter: &str) -> String {
        if deleted_count == 0 {
            format!("memory_purge: no entries matched filter [{filter}] (0 deleted)")
        } else {
            format!("memory_purge: deleted {deleted_count} entries matching [{filter}]")
        }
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

        // The v2→v1 translation — including business-category expansion
        // into (content-prefix + trust_tier + tag) — now happens inside
        // `build_direct_request` for the `remember` branch. No
        // pre-normalization needed here.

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
        // No await between this check and dispatch. Snapshot creation and
        // reauthorization can race another session's correction.
        if let Some(selected) = &selection
            && !astra_memoria::memoria_runtime_state().selection_is_current(selected)
        {
            return json!({
                "error": "The memory selection is no longer available. Recall again before deleting.",
                "error_kind": astra_core::ErrorKind::ToolInvalidArgs.as_str(),
            }).to_string();
        }
        let response = async {
            let _correction = (op == "update").then(|| {
                astra_memoria::memoria_runtime_state()
                    .begin_correction(owner, args["memory_id"].as_str())
            });
            let response = req.send().await?;
            Ok::<_, reqwest::Error>((response.status(), response.text().await?))
        }
        .await;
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
        if op == "profile" {
            return profile_index(&text, args["cursor"].as_str()).to_string();
        }
        if text.trim().is_empty() {
            return Self::empty_success_response(op, args, status).to_string();
        }
        let mut raw_text = memory_write_receipt(op, args, status, &text)
            .map(|receipt| receipt.to_string())
            .unwrap_or(text);

        // Validate the complete response before reconciliation can deduplicate
        // or bound it. Otherwise an out-of-scope row might be discarded first.
        let strict_recall =
            op == "recall" && args.get("scope").and_then(Value::as_str) == Some("session");
        let memory_type = args.get("memory_type").and_then(Value::as_str);
        if strict_recall && memoria_output_is_error(&raw_text) {
            return invalid_read(op).to_string();
        }
        if strict_recall && let Err(error) = validate_strict_recall_response(&raw_text, args) {
            tracing::error!(
                target: "astra::memory::scope",
                session_id = args.get("session_id").and_then(serde_json::Value::as_str).unwrap_or(""),
                error = %error,
                "strict memory recall response failed identity validation"
            );
            return json!({
                "error": {
                    "code": "memory_scope_violation",
                    "message": "memory backend violated the requested session scope"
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
                .direct_session_working_list(args, timeout, tool_transport.as_ref())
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
                    raw_text = merge_strict_recall_working_memory(&raw_text, &working, args);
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
                    if let Ok(mut response) = serde_json::from_str::<Value>(&raw_text) {
                        astra_memoria::note_strict_recall_working_unavailable(&mut response);
                        raw_text = response.to_string();
                    }
                }
            }
        }

        // Post-process explicit recall responses with requested view shaping,
        // freshness suffixes, and per-response identity dedup. The surfaced
        // ledger is recorded for attribution only; it never suppresses a
        // later explicit read.
        if op == "recall" {
            let session_id = args.get("session_id").and_then(Value::as_str).unwrap_or("");
            let mut returned_memory_ids = Vec::new();
            let decorated =
                Self::decorate_recall_response_with_view(&raw_text, &mut returned_memory_ids, args);
            if !returned_memory_ids.is_empty() {
                // Keep the bounded surfaced ledger for observability. It is
                // not an admission cache.
                Self::record_seen(session_id, returned_memory_ids.clone());
            }
            // The invocation token, rather than response arrival order, owns
            // the session's referential selection, even if calls finish out
            // of order.
            if let Some(lifecycle) = recall_lifecycle.as_mut() {
                lifecycle.complete(returned_memory_ids);
            }
            return decorated;
        }
        if op == "expand" {
            return Self::decorate_expand_response(
                &raw_text,
                args["memory_id"].as_str().unwrap_or_default(),
                args.get("level").and_then(Value::as_str),
            );
        }
        if op == "forget" {
            let session_id = args
                .get("session_id")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let ids = exact_memory_ids_from_args(args);
            if !ids.is_empty() && confirmed_purge_count(&raw_text) == Some(ids.len() as u64) {
                astra_memoria::memoria_runtime_state().acknowledge_removed(session_id, ids);
            }
        }
        raw_text
    }

    async fn direct_session_working_list(
        &self,
        args: &Value,
        timeout: Duration,
        tool_transport: Option<&astra_memoria::MemoriaToolTransport>,
    ) -> Option<String> {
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
        let response = client
            .get(url)
            .header("Authorization", authorization)
            .header("X-User-Id", &user_id)
            .query(&[
                ("session_id", session_id),
                ("memory_type", "working"),
                ("limit", limit_text.as_str()),
            ])
            .send()
            .await
            .ok()?;
        if !response.status().is_success() {
            return None;
        }
        let text = response.text().await.ok()?;
        if memoria_output_is_error(&text) || validate_strict_recall_response(&text, args).is_err() {
            return None;
        }
        Some(text)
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
        } else if direct_endpoint == "/v1/memories/correct" {
            format!("{cloud_base}/memory/correct")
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

    fn empty_success_response(op: &str, args: &Value, status: reqwest::StatusCode) -> Value {
        match op {
            "recall" | "expand" => invalid_read(op),
            _ if status == reqwest::StatusCode::ACCEPTED && memory_operation_requires_write(op) => {
                json!({"status":"accepted"})
            }
            "remember" | "update" => unknown_write(op),
            "forget" if !exact_memory_ids_from_args(args).is_empty() => unknown_write(op),
            "forget" => json!({
                "status": "completed",
                "message": "memory purge completed",
            }),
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
    /// body shape. Some richer semantics (`expand` detail levels and
    /// `reflect` candidate synthesis) are synthesized client-side on top of
    /// what v1 exposes — see per-verb comments.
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
            // ── remember → v1 store (`POST /v1/memories`) ────────────────
            //
            // v2 exposes an open-ended `memory_type` (any Memoria primitive
            // OR an astra business category). The mapping layer lives in
            // [`astra_prompts::memory_types`]:
            //   business `user`       → v1 `profile`     + trust_tier=T1
            //   business `feedback|project|lesson` → v1 `semantic` + T2/T3
            //   business `ref`        → v1 `procedural`  + T2
            //   business `episode`    → v1 `episodic`    + T3
            // The content is prefix-encoded (`[user] …`, `[feedback] …`)
            // so the category survives a v1 store→retrieve round-trip.
            // Tags and salience belong to Memoria's extra_metadata.
            // Neither is a confidence signal or a retrieval constraint.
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

                // Protocol translation between v2 taxonomy (business
                // categories: user/feedback/project/ref/lesson/episode) and
                // v1 primitives (semantic/profile/procedural/episodic/
                // working/tool_result).
                use astra_prompts::memory_types::{MemoryCategory, encode as encode_category};
                let (resolved_content, resolved_type, resolved_tier, category_tag) = match raw_type
                {
                    "user" => (
                        encode_category(MemoryCategory::User, content),
                        "profile",
                        Some(MemoryCategory::User.trust_tier()),
                        Some(MemoryCategory::User.v2_tag()),
                    ),
                    "feedback" => (
                        encode_category(MemoryCategory::Feedback, content),
                        "semantic",
                        Some(MemoryCategory::Feedback.trust_tier()),
                        Some(MemoryCategory::Feedback.v2_tag()),
                    ),
                    "project" => (
                        encode_category(MemoryCategory::Project, content),
                        "semantic",
                        Some(MemoryCategory::Project.trust_tier()),
                        Some(MemoryCategory::Project.v2_tag()),
                    ),
                    "ref" | "reference" => (
                        encode_category(MemoryCategory::Reference, content),
                        "procedural",
                        Some(MemoryCategory::Reference.trust_tier()),
                        Some(MemoryCategory::Reference.v2_tag()),
                    ),
                    "lesson" => (
                        encode_category(MemoryCategory::Lesson, content),
                        "semantic",
                        Some(MemoryCategory::Lesson.trust_tier()),
                        Some(MemoryCategory::Lesson.v2_tag()),
                    ),
                    "episode" => (
                        encode_category(MemoryCategory::Episode, content),
                        "episodic",
                        Some(MemoryCategory::Episode.trust_tier()),
                        Some(MemoryCategory::Episode.v2_tag()),
                    ),
                    // Already a v1 primitive — pass through with no
                    // prefix encoding and no implicit trust tier.
                    other => (
                        content.to_string(),
                        astra_prompts::memory_types::normalize_memoria_type(other),
                        None,
                        None,
                    ),
                };

                let mut payload =
                    json!({"content": resolved_content, "memory_type": resolved_type});

                // Memoria deduplicates within a subject. This is not an access boundary.
                if let Some(project) = args["project"].as_str() {
                    payload["subject_id"] = json!(format!("project:{}", project.trim()));
                }

                // Explicit `trust_tier` from the caller wins over the
                // category default — agents occasionally need to downgrade
                // confidence (e.g. speculative project memory).
                if let Some(tier) = args.get("trust_tier").and_then(Value::as_str) {
                    payload["trust_tier"] = json!(tier);
                } else if let Some(tier) = resolved_tier {
                    payload["trust_tier"] = json!(tier);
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
                if let Some(tag) = category_tag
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
                let top_k = recall_limit(args);
                let mut pl = json!({"query": query, "top_k": top_k});
                inject_identity(&mut pl);
                if let Some(kind) = args.get("memory_type").and_then(Value::as_str) {
                    pl["memory_types"] = json!([kind]);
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
                let mut pl = json!({"reason": reason});
                if let Some(ids) = args.get("memory_ids").or_else(|| args.get("memory_id")) {
                    pl["memory_ids"] = if ids.is_array() {
                        ids.clone()
                    } else if let Some(s) = ids.as_str() {
                        json!([s.trim()])
                    } else {
                        json!([ids.to_string()])
                    };
                } else if let Some(topic) = args.get("topic").and_then(Value::as_str) {
                    pl["topic"] = json!(topic);
                }
                let has_filter = pl
                    .as_object()
                    .is_some_and(|m| m.contains_key("memory_ids") || m.contains_key("topic"));
                if has_filter {
                    (format!("{base}/v1/memories/purge"), pl, HttpMethod::Post)
                } else {
                    (
                        String::new(),
                        json!({"error": "memory(action=forget) requires `memory_id` or `topic`"}),
                        HttpMethod::Post,
                    )
                }
            }
            "update" => {
                let (content, reason) = match correction_fields(args) {
                    Ok(fields) => fields,
                    Err(error) => return (String::new(), error, HttpMethod::Post),
                };
                let mut payload = json!({"new_content": content, "reason": reason});
                inject_identity(&mut payload);
                if let Some(id) = args["memory_id"].as_str() {
                    (
                        format!("{base}/v1/memories/{}/correct", memory_id_segment(id)),
                        payload,
                        HttpMethod::Put,
                    )
                } else {
                    payload["query"] = args["query"].clone();
                    (
                        format!("{base}/v1/memories/correct"),
                        payload,
                        HttpMethod::Post,
                    )
                }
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
                let mut pl = json!({});
                if let Some(force) = args.get("force").and_then(Value::as_bool) {
                    pl["force"] = json!(force);
                }
                if let Some(mode) = args.get("mode").and_then(Value::as_str) {
                    pl["mode"] = json!(mode);
                }
                if let Some(limit) = args.get("limit").and_then(Value::as_i64) {
                    pl["limit"] = json!(limit);
                }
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
        if let Some(project) = args.get("project")
            && (op != "remember"
                || !project.as_str().is_some_and(|name| {
                    !name.trim().is_empty()
                        && name.chars().count() <= 120
                        && !name.contains(char::is_control)
                        && !contains_sensitive_memory_content(name)
                }))
        {
            return Some(
                json!({"error":"Use project only with remember and a non-sensitive project name of up to 120 characters."}),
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
                if args
                    .get("memory_ids")
                    .or_else(|| args.get("memory_id"))
                    .is_none()
                    && args.get("topic").and_then(Value::as_str).is_none()
                {
                    return Some(
                        json!({"error": "memory(action=forget) requires `memory_id` or `topic`"}),
                    );
                }
                None
            }
            "update" => correction_fields(args).err(),
            _ => None,
        }
    }
}

/// A correction replaces the entire note. Never send an empty replacement or
/// silently fall back to a semantic match when a supplied ID is invalid.
fn correction_fields(args: &Value) -> Result<(&str, &str), Value> {
    if args.get("memory_type").is_some() {
        return Err(
            json!({"error":"Update changes content only and keeps the existing memory type. Omit memory_type for factual corrections. Skip classification-only changes."}),
        );
    }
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
    let valid_target = match args.get("memory_id") {
        Some(id) => id
            .as_str()
            .is_some_and(|id| astra_memoria::validate_memory_id(id).is_ok()),
        None => args["query"]
            .as_str()
            .is_some_and(|query| !query.trim().is_empty()),
    };
    if !valid_target {
        return Err(
            json!({"error":"memory(action=update) requires an exact memory_id or a non-empty query"}),
        );
    }
    Ok((content, reason))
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
pub async fn memoria_reflect() -> Result<String, String> {
    memoria_cloud_request(
        HttpMethod::Post,
        "/v1/reflect",
        15,
        Some(json!({"mode": "auto"})),
    )
    .await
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
                    json!({"status":"completed","purged":1,"requested_count":1,"unresolved_count":0,"snapshot_name":"pre_purge_fixture","warning":"The memory service reported a purge warning; verify the returned counts before assuming all requested memories were removed."}),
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
    async fn reflection_requires_read_and_write_before_revealing_candidates() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/reflect"))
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
            let output = gateway.call("reflect", &json!({"mode":"candidates"})).await;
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
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/v1/memories"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"items":[
                {"memory_id":"other", "memory_type":"working", "content":"other", "user_id":"u", "session_id":"s"},
                {"memory_id":"old", "memory_type":"working", "content":"old", "user_id":"u", "session_id":"s", "retrieval_score":null},
                {"memory_id":"latest", "memory_type":"working", "content":"current", "user_id":"u", "session_id":"s", "retrieval_score":null}
            ]})))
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
            r#"{"memory_id":"other","is_active":false,"content":"private"}"#,
        ] {
            assert_eq!(expand(body), invalid_read("expand"));
        }
    }

    use serde_json::json;

    #[test]
    fn map_business_types_to_memoria_primitives() {
        use astra_prompts::memory_types::normalize_memoria_type;
        assert_eq!(normalize_memoria_type("user"), "profile");
        assert_eq!(normalize_memoria_type("feedback"), "semantic");
        assert_eq!(normalize_memoria_type("project"), "semantic");
        assert_eq!(normalize_memoria_type("lesson"), "semantic");
        assert_eq!(normalize_memoria_type("ref"), "procedural");
        assert_eq!(normalize_memoria_type("reference"), "procedural");
        assert_eq!(normalize_memoria_type("episode"), "episodic");
        // V1 primitives pass through unchanged
        assert_eq!(normalize_memoria_type("semantic"), "semantic");
        assert_eq!(normalize_memoria_type("profile"), "profile");
        assert_eq!(normalize_memoria_type("working"), "working");
    }

    #[test]
    fn store_maps_business_type_before_sending() {
        let args = json!({"content": "test", "memory_type": "feedback"});
        let (_, pl, _) = MemoriaToolGateway::build_direct_request("http://mem", "remember", &args);
        assert_eq!(
            pl["memory_type"], "semantic",
            "business type 'feedback' must be mapped to 'semantic' for Memoria V1"
        );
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
            assert!(MemoriaToolGateway::validate_before_side_effects("recall", &scoped).is_some());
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

        // purge — Memoria requires ONLY ONE of memory_ids, topic, session_id.
        // inject_identity is NOT called (would add session_id alongside topic → 422).
        // `reason` is REQUIRED at the runtime boundary (P8).
        let purge_args = json!({
            "topic": "old",
            "reason": "user asked to forget",
            "session_id": "user-42",
            "user_id": "user-42"
        });
        let (_, pl, _) =
            MemoriaToolGateway::build_direct_request("http://mem", "forget", &purge_args);
        assert_eq!(pl["topic"], "old", "purge should use topic as the filter");
        assert!(
            pl.get("session_id").is_none() || pl.get("topic").is_some(),
            "purge must not send both topic AND session_id"
        );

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
        Mock::given(header("authorization", "Bearer scoped"))
            .respond_with(move |request: &wiremock::Request| {
                let mut note = note.lock().unwrap();
                let body = || request.body_json::<Value>().unwrap();
                let response = match request.url.path() {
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
        let saved = call(
            "a",
            "remember",
            json!({"content":fact,"memory_type":"profile"}),
        )
        .await;
        assert_eq!(saved["status"], "completed");
        assert_eq!(saved, json!({"memory_id":"first","status":"completed"}));
        let index = call("b", "profile", json!({})).await;
        let preview = &index["items"][0];
        assert_eq!(preview["memory_id"], saved["memory_id"]);
        assert_eq!(preview["truncated"], true);
        assert_ne!(preview["content"], fact);
        let full = call("b", "expand", json!({"memory_id":preview["memory_id"]})).await;
        assert_eq!(full["content"], fact);
        call("b", "recall", json!({"query":"review"})).await;
        let selection = MemoriaToolGateway::latest_recall("b").unwrap();
        assert_eq!(selection.memory_ids, ["first", "other"]);
        let revised = call("b","update",json!({"memory_id":full["memory_id"], "content":"Astra review: include scope", "reason":"user correction"})).await;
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
        let repeated = json!({"items":[{"memory_id":cursor,"memory_type":"profile","content":"private"}],"next_cursor":cursor});
        assert_eq!(
            profile_index(&repeated.to_string(), Some(&cursor))["error"]["code"],
            "memory_invalid_response"
        );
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
        let value = MemoriaToolGateway::empty_success_response(
            "recall",
            &json!({"query": "q"}),
            reqwest::StatusCode::OK,
        );
        assert_eq!(value["error"]["code"], "memory_invalid_response");
    }

    #[test]
    fn empty_success_response_remember_rejects_missing_receipt() {
        let value = MemoriaToolGateway::empty_success_response(
            "remember",
            &json!({"content": "prefers smoke tests"}),
            reqwest::StatusCode::OK,
        );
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

    #[test]
    fn strict_recall_working_reconciliation_is_bounded_and_deduplicated() {
        let original = r#"{"items":[
            {"memory_id":"episodic-1","memory_type":"episodic","user_id":"u","session_id":"s"},
            {"memory_id":"working-1","memory_type":"working","user_id":"u","session_id":"s","content":"stale"}
        ]}"#;
        let working = r#"{"items":[
            {"memory_id":"working-1","memory_type":"working","user_id":"u","session_id":"s","content":"current"},
            {"memory_id":"working-2","memory_type":"working","content":"second","user_id":"u","session_id":"s"},
            {"memory_id":"episodic-2","memory_type":"episodic","user_id":"u","session_id":"s"},
            {"memory_id":"working-3","memory_type":"working","content":"third","user_id":"u","session_id":"s"}
        ]}"#;
        let args = json!({"scope":"session", "session_id":"s", "user_id":"u", "top_k":3});

        let merged = merge_strict_recall_working_memory(original, working, &args);
        let merged: Value = serde_json::from_str(&merged).unwrap();
        let items = merged["items"].as_array().unwrap();
        assert_eq!(items.len(), 3);
        assert_eq!(items[0]["memory_id"], "episodic-1");
        assert_eq!(items[1]["memory_id"], "working-1");
        assert_eq!(items[1]["content"], "current");
        assert_eq!(items[2]["memory_id"], "working-2");
        assert!(!items.iter().any(|item| item["memory_id"] == "episodic-2"));
    }

    #[test]
    fn strict_recall_working_reconciliation_preserves_transport_for_caller_validation() {
        let original = r#"{"memories":[{"memory_id":"m1","memory_type":"episodic","user_id":"u","session_id":"s"}]}"#;
        let foreign = r#"{"memories":[{"memory_id":"m2","memory_type":"working","content":"other","user_id":"other","session_id":"s"}]}"#;
        let args = json!({"scope":"session", "session_id":"s", "user_id":"u"});
        let merged = merge_strict_recall_working_memory(original, foreign, &args);
        let merged: Value = serde_json::from_str(&merged).unwrap();
        assert_eq!(merged["memories"].as_array().unwrap().len(), 2);
        // The helper deliberately does not decide identity. The direct
        // caller validates the fallback before invoking it; this test keeps
        // that security boundary explicit rather than hiding validation here.
        assert_eq!(merged["memories"][1]["user_id"], "other");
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
        }])
        .to_string();
        let error = validate_strict_recall_response(&raw, &args)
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
        }])
        .to_string();
        assert!(validate_strict_recall_response(&missing_owner, &args).is_err());

        let valid = json!([{
            "memory_id": "owned",
            "session_id": "session-1",
            "user_id": "user-1"
        }])
        .to_string();
        validate_strict_recall_response(&valid, &args).unwrap();
    }

    #[test]
    fn edge_strict_recall_still_rejects_foreign_session_without_user_field() {
        let args = json!({"scope": "session", "session_id": "session-1"});
        let valid = json!([{"memory_id": "m1", "session_id": "session-1"}]).to_string();
        validate_strict_recall_response(&valid, &args).unwrap();
        let foreign = json!([{"memory_id": "m2", "session_id": "session-2"}]).to_string();
        assert!(validate_strict_recall_response(&foreign, &args).is_err());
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
            r#"[{"memory_id":"a","memory_type":"working","content":"wrong row"}]"#,
            &mut ids,
            &args,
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

    // ── purge exclusivity (Memoria requires ONE of memory_ids/topic/session_id) ──

    #[test]
    fn purge_with_topic_does_not_include_session_id() {
        let args = json!({
            "topic": "NEPTUNE",
            "reason": "obsolete project",
            "session_id": "sess-42"
        });
        let (_, pl, _) = MemoriaToolGateway::build_direct_request("http://mem", "forget", &args);
        assert_eq!(pl["topic"], "NEPTUNE");
        assert!(
            pl.get("session_id").is_none(),
            "purge by topic must not include session_id"
        );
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
    fn accepted_writes_are_nonterminal_on_direct_and_proxy_receipts() {
        for op in ["remember", "update", "forget", "feedback", "reflect"] {
            let status = reqwest::StatusCode::ACCEPTED;
            assert_eq!(
                MemoriaToolGateway::empty_success_response(op, &Value::Null, status),
                json!({"status":"accepted"})
            );
            for body in [
                json!({}),
                json!({"status":"completed"}),
                json!({"status":"partial","purged":1}),
            ] {
                let receipt = memory_write_receipt(
                    op,
                    &json!({"memory_ids":["a"]}),
                    status,
                    &body.to_string(),
                )
                .unwrap();
                assert_eq!(receipt["status"], "accepted", "{op}: {receipt}");
                assert_eq!(confirmed_purge_count(&receipt.to_string()), None);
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
        let args = json!({"session_id":"current"});
        for row in [
            json!({"memory_id":"note","session_id":"current","created_at":null,"retrieval_score":null}),
            json!({"memory_id":"note","session_id":"other","created_at":"2026-01-01"}),
        ] {
            let receipt = memory_write_receipt(
                "remember",
                &args,
                reqwest::StatusCode::CREATED,
                &row.to_string(),
            )
            .unwrap();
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
        let (endpoint, payload, method) = MemoriaToolGateway::build_direct_request(
            "http://mem",
            "update",
            &json!({"query":"style","content":"updated","reason":"correction"}),
        );
        assert_eq!(endpoint, "http://mem/v1/memories/correct");
        assert!(matches!(method, HttpMethod::Post));
        assert_eq!(
            payload,
            json!({"query":"style","new_content":"updated","reason":"correction"})
        );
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
    fn purge_session_id_not_supported() {
        // Memoria PurgeRequest only accepts memory_ids and topic.
        // session_id is NOT a valid filter — it would cause 422.
        let args = json!({"session_id": "sess-42"});
        let (ep, _, _) = MemoriaToolGateway::build_direct_request("http://mem", "forget", &args);
        assert!(
            ep.is_empty(),
            "purge with only session_id must fail (not supported by Memoria)"
        );
    }

    #[test]
    fn purge_empty_filter_returns_error() {
        let args = json!({});
        let (name, pl, _) = MemoriaToolGateway::build_direct_request("http://mem", "forget", &args);
        assert_eq!(name, "");
        assert!(pl.get("error").is_some());
        assert!(
            pl["error"]
                .as_str()
                .unwrap()
                .contains("memory(action=forget)")
        );
    }

    #[test]
    fn purge_topic_returns_topic_filter() {
        let args = json!({"topic": "NEPTUNE", "reason": "obsolete project"});
        let (_, pl, _) = MemoriaToolGateway::build_direct_request("http://mem", "forget", &args);
        assert_eq!(pl["topic"], "NEPTUNE");
        assert!(pl.get("session_id").is_none());
        assert!(pl.get("memory_ids").is_none());
    }

    #[test]
    fn exact_forget_requires_consistent_terminal_evidence() {
        let args = json!({"memory_ids":["first","second"]});
        let project = |body: Value| {
            memory_write_receipt("forget", &args, reqwest::StatusCode::OK, &body.to_string())
                .unwrap()
        };
        for (count, status) in [(0, "not_found"), (1, "partial"), (2, "completed")] {
            assert_eq!(
                project(json!({"purged":count})),
                json!({"status":status,"purged":count})
            );
        }
        for body in [
            json!({}),
            json!({"purged":3}),
            json!({"purged":1,"deleted_count":2}),
            json!({"purged":2,"unresolved_count":1}),
            json!({"status":"not_found","purged":2}),
        ] {
            assert_eq!(project(body)["error"]["outcome_unknown"], true);
        }
        for status in ["accepted", "pending", "queued"] {
            let receipt = project(json!({"status":status,"purged":2}));
            assert_eq!(receipt["status"], status);
            assert!(receipt.get("purged").is_none());
            assert_eq!(confirmed_purge_count(&receipt.to_string()), None);
        }
        assert!(
            MemoriaToolGateway::empty_success_response(
                "forget",
                &args,
                reqwest::StatusCode::NO_CONTENT
            )
            .get("error")
            .is_some()
        );
    }

    #[test]
    fn purge_responses_are_not_empty() {
        let args = json!({"topic": "NEPTUNE", "reason": "project wound down"});
        let (_, pl, _) = MemoriaToolGateway::build_direct_request("http://mem", "forget", &args);
        assert!(
            pl.is_object() && !pl.as_object().unwrap().contains_key("error"),
            "purge with valid filter must produce non-error payload, got: {pl}"
        );
    }

    #[test]
    fn purge_result_to_agent_response_delivers_message() {
        use super::*;
        let raw = json!({"deleted_count": 3});
        let enriched = MemoriaToolGateway::purge_result_to_agent_response(&raw, "topic:NEPTUNE");
        assert_eq!(enriched["status"], "completed");
        assert_eq!(enriched["deleted_count"], 3);
        assert!(enriched["message"].as_str().unwrap().contains("3"));
    }

    #[test]
    fn purge_result_to_agent_response_zero_deleted() {
        use super::*;
        let raw = json!({"deleted_count": 0});
        let enriched = MemoriaToolGateway::purge_result_to_agent_response(&raw, "session:abc");
        assert_eq!(enriched["deleted_count"], 0);
        assert!(enriched["message"].as_str().unwrap().contains("0 deleted"));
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
            {"memory_id": "m-duplicate", "content": "duplicate result"},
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

    #[test]
    fn decorate_recall_does_not_filter_ids_from_an_earlier_explicit_read() {
        use super::*;
        let session_id = "explicit-recall-repeat";
        MemoriaToolGateway::reset_session_process_state(session_id);
        MemoriaToolGateway::record_seen(session_id, ["m-seen".into()]);
        let raw = serde_json::json!([{"memory_id": "m-seen", "content": "same fact"}]).to_string();
        let mut returned = Vec::new();
        let out = MemoriaToolGateway::decorate_recall_response(&raw, &mut returned);
        let arr: Vec<Value> = serde_json::from_str(&out).unwrap();
        assert_eq!(arr.len(), 1);
        assert_eq!(returned, vec!["m-seen"]);
        MemoriaToolGateway::reset_session_process_state(session_id);
    }

    #[test]
    fn latest_selection_receipt_resolves_without_model_copying_identities() {
        let session_id = "selection-receipt-resolution";
        MemoriaToolGateway::reset_session_process_state(session_id);
        MemoriaToolGateway::record_seen(session_id, ["m1".into(), "m2".into()]);
        MemoriaToolGateway::record_recall_for_producer(
            session_id,
            None,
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
                drop(state.begin_correction(owner, Some("old")));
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
                "requested_count": 2,
                "deleted_count": 2,
                "unresolved_count": 0
            })))
            .expect(1)
            .mount(&server)
            .await;

        let session_id = "selection-confirmed-bulk-mutation";
        MemoriaToolGateway::reset_session_process_state(session_id);
        MemoriaToolGateway::record_seen(session_id, ["m1".into(), "m2".into()]);
        MemoriaToolGateway::record_recall_for_producer(
            session_id,
            None,
            "test",
            4,
            vec!["m1".into(), "m2".into()],
        );
        let selection_id = MemoriaToolGateway::latest_recall(session_id)
            .unwrap()
            .selection_id();
        let gateway = MemoriaToolGateway::new(Some(server.uri()), Some("token".to_string()));

        let output = gateway
            .call_with_timeout(
                "forget",
                &json!({
                    "selection_id": selection_id,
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
            "only a complete backend receipt closes the selected identities"
        );
        server.verify().await;
        MemoriaToolGateway::reset_session_process_state(session_id);
    }

    #[tokio::test]
    async fn newer_empty_recall_cannot_leave_an_older_selection_active() {
        use wiremock::matchers::{header, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/memory/retrieve"))
            .and(header("authorization", "Bearer token"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"memories": []})))
            .expect(1)
            .mount(&server)
            .await;

        let session_id = "selection-empty-recall-boundary";
        MemoriaToolGateway::reset_session_process_state(session_id);
        MemoriaToolGateway::record_recall_for_producer(
            session_id,
            None,
            "test",
            1,
            vec!["old-id".into()],
        );
        let gateway = MemoriaToolGateway::new(Some(server.uri()), Some("token".to_string()));

        let output = gateway
            .call_with_timeout(
                "recall",
                &json!({
                    "session_id": session_id,
                    "query": "new producer query",
                    "turn": 2
                }),
                Duration::from_secs(1),
            )
            .await;

        assert_eq!(
            serde_json::from_str::<Value>(&output).unwrap()["memories"],
            json!([])
        );
        assert!(MemoriaToolGateway::latest_recall(session_id).is_none());
        server.verify().await;
        MemoriaToolGateway::reset_session_process_state(session_id);
    }

    #[test]
    fn stale_selection_receipt_cannot_target_a_newer_selection() {
        let session_id = "selection-stale-rejection";
        MemoriaToolGateway::reset_session_process_state(session_id);
        MemoriaToolGateway::record_recall_for_producer(
            session_id,
            None,
            "test",
            1,
            vec!["m1".into()],
        );
        let stale = MemoriaToolGateway::latest_recall(session_id)
            .unwrap()
            .selection_id();
        MemoriaToolGateway::record_recall_for_producer(
            session_id,
            None,
            "test",
            2,
            vec!["m2".into()],
        );

        let error = MemoriaToolGateway::resolve_selection_reference(
            "forget",
            &json!({
                "selection_id": stale,
                "session_id": session_id,
                "reason": "cleanup"
            }),
        )
        .unwrap_err();

        assert_eq!(
            error["error_kind"],
            astra_core::ErrorKind::ToolInvalidArgs.as_str()
        );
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
        let raw = json!([row, {"memory_id":"m2","content":"unselected"}]).to_string();
        for (args, limit) in [
            (json!({"top_k":1}), 280),
            (json!({"top_k":1,"view":"compact"}), 96),
        ] {
            let mut selected = Vec::new();
            let out =
                MemoriaToolGateway::decorate_recall_response_with_view(&raw, &mut selected, &args);
            assert_eq!(selected, ["m1"]);
            assert!(!out.contains("end-of-record"));
            let rows: Value = serde_json::from_str(&out).unwrap();
            assert_eq!(rows[0]["content"], format!("{}…", "文".repeat(limit)));
            assert_eq!(rows[0]["truncated"], true);
        }
        let preview =
            MemoriaToolGateway::decorate_expand_response(&row.to_string(), "m1", Some("overview"));
        assert!(!preview.contains("end-of-record"));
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
            &raw,
            &mut Vec::new(),
            &json!({"view":"full"}),
        );
        assert_eq!(
            serde_json::from_str::<Value>(&full).unwrap()[0]["content"],
            text
        );
    }

    #[test]
    fn malformed_recall_never_supplies_evidence_or_echoes_the_response() {
        for body in [
            "private",
            r#"{"error":"private","items":[{"memory_id":"untrusted"}]}"#,
            r#"{"result":"private"}"#,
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
    fn seen_store_is_isolated_across_sessions() {
        use super::*;
        // Use unique session names so tests running concurrently don't
        // poison each other via the process-global store.
        MemoriaToolGateway::record_seen("p6-seen-isolation-a", ["m1".into()]);
        assert!(MemoriaToolGateway::seen_snapshot("p6-seen-isolation-a").contains("m1"));
        assert!(MemoriaToolGateway::seen_snapshot("p6-seen-isolation-b").is_empty());
        MemoriaToolGateway::reset_seen("p6-seen-isolation-a");
    }

    #[test]
    fn reset_seen_clears_session_state() {
        use super::*;
        MemoriaToolGateway::record_seen("p6-reset-sess", ["m1".into(), "m2".into()]);
        MemoriaToolGateway::reset_seen("p6-reset-sess");
        assert!(MemoriaToolGateway::seen_snapshot("p6-reset-sess").is_empty());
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
