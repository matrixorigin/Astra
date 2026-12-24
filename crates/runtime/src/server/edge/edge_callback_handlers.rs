//! §5.5 edge callbacks: tool results and approval responses from thin clients / edge executors.
//!
//! Entries are keyed `{user_id}:tool:{request_id}` / `{user_id}:approval:{request_id}`.
//! Runtime consumers either take the callback payload or acknowledge the
//! canonical continuation and remove its receipt. User identity comes from
//! the authenticated chat-turn boundary, never from an untrusted callback key.

use axum::extract::Extension;

use super::*;

use astra_services::multi_agent::edge_registry::{
    WORK_ATTESTATION_CAPABILITY, supports_work_attestation,
};
use astra_services::session_journal::{
    ApprovalDecisionAppendOutcome, append_approval_decision_for_user_run_if_absent,
    validate_session_id,
};
use astra_thin_client::{
    ASTRA_EDGE_ID_HEADER, EdgeHeartbeatReplayPolicy, EdgeHeartbeatRequest, EdgeHeartbeatResponse,
    EdgeRegisterRequest,
};
use astra_tools::{AskUserAnswers, AskUserPrompt, normalize_ask_user_answers};
use serde_json::Value;

use astra_turn_core::edge_ledger::{
    LEDGER_MAX_ENTRIES, approval_callback_key, ledger_entry_is_expected, ledger_replay_status,
    remember_acknowledged_ledger_entry, sweep_expired_entries_locked,
    take_cancelled_callback_ack_expectation, tool_callback_key,
};

/// Server-enforced cap on `last_seen_request_ids` entries per heartbeat.
/// Excess entries beyond this limit are silently dropped — the edge will
/// report them again on the next heartbeat cycle.
const MAX_LAST_SEEN_REQUEST_IDS: usize = 256;

fn dispatch_delivery_failure_response(
    error: &astra_services::multi_agent::EdgeDispatchDeliveryError,
    detail: &'static str,
) -> (
    axum::http::StatusCode,
    axum::Json<astra_core::ErrorResponse>,
) {
    if matches!(
        error,
        astra_services::multi_agent::EdgeDispatchDeliveryError::Database(_)
    ) {
        astra_core::error_response_coded(
            StatusCode::SERVICE_UNAVAILABLE,
            detail,
            astra_core::ErrorKind::DatabaseError.as_str(),
        )
    } else {
        error_response(StatusCode::SERVICE_UNAVAILABLE, detail)
    }
}

fn recorded_approval_conflict_response(
    request_id: &str,
    run_id: &str,
    existing: &Value,
) -> (
    axum::http::StatusCode,
    axum::Json<astra_core::ErrorResponse>,
) {
    let decision = existing
        .pointer("/data/decision")
        .and_then(Value::as_str)
        .unwrap_or("unknown");
    let outcome = existing
        .pointer("/data/outcome")
        .and_then(Value::as_str)
        .unwrap_or("unknown");
    astra_core::error_response_coded_with_metadata(
        axum::http::StatusCode::CONFLICT,
        format!(
            "approval decision already recorded for request {request_id} run {run_id} as {decision}"
        ),
        "approval_decision_already_recorded",
        serde_json::json!({
            "request_id": request_id,
            "run_id": run_id,
            "decision": decision,
            "outcome": outcome,
            "disposition": existing.pointer("/data/_durable_resolution/disposition")
                .and_then(Value::as_str),
        }),
    )
}

fn journal_worker_join_error(error: tokio::task::JoinError) -> std::io::Error {
    std::io::Error::other(format!("approval journal worker failed: {error}"))
}

#[allow(clippy::too_many_arguments)]
async fn append_approval_receipt_off_thread(
    user_id: &str,
    session_id: &str,
    turn: Option<u32>,
    request_id: &str,
    run_id: &str,
    tool_name: &str,
    approval_kind: &str,
    decision: &str,
    reason: Option<&str>,
) -> std::io::Result<ApprovalDecisionAppendOutcome> {
    let user_id = user_id.to_string();
    let session_id = session_id.to_string();
    let request_id = request_id.to_string();
    let run_id = run_id.to_string();
    let tool_name = tool_name.to_string();
    let approval_kind = approval_kind.to_string();
    let decision = decision.to_string();
    let reason = reason.map(ToString::to_string);
    let journal_dir = astra_services::session_journal::current_journal_dir_override();
    tokio::task::spawn_blocking(move || {
        let _journal_dir_guard = journal_dir
            .as_ref()
            .map(astra_services::session_journal::JournalDirGuard::new);
        append_approval_decision_for_user_run_if_absent(
            &user_id,
            &session_id,
            turn,
            &request_id,
            &run_id,
            Some(&tool_name),
            Some(&approval_kind),
            &decision,
            reason.as_deref(),
        )
    })
    .await
    .map_err(journal_worker_join_error)?
}

fn edge_id_from_headers(headers: &HeaderMap) -> String {
    headers
        .get(ASTRA_EDGE_ID_HEADER)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string()
}

/// Error returned by the ledger insert helpers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LedgerInsertError {
    /// Ledger is at capacity and this key is new.
    CapacityExceeded,
    /// Key already present with a DIFFERENT value — refuses to overwrite
    /// to preserve the at-most-once contract for `/tools/result` and
    /// `/approval/respond` callbacks. Duplicate POSTs with *identical*
    /// payload are treated as idempotent replays (Ok(false)); only a
    /// payload divergence surfaces as a conflict.
    DuplicateKey,
}

fn ledger_capacity_error() -> (StatusCode, Json<ErrorResponse>) {
    error_response(
        StatusCode::SERVICE_UNAVAILABLE,
        format!("edge callback ledger full ({LEDGER_MAX_ENTRIES})"),
    )
}

fn ledger_duplicate_error(key: &str) -> (StatusCode, Json<ErrorResponse>) {
    astra_core::error_response_coded(
        StatusCode::CONFLICT,
        format!("edge callback already recorded for key {key}; refusing to overwrite"),
        astra_thin_client::EDGE_CALLBACK_PAYLOAD_CONFLICT_CODE,
    )
}

fn ledger_insert_error_response(
    key: &str,
    err: LedgerInsertError,
) -> (StatusCode, Json<ErrorResponse>) {
    match err {
        LedgerInsertError::CapacityExceeded => ledger_capacity_error(),
        LedgerInsertError::DuplicateKey => ledger_duplicate_error(key),
    }
}

/// Insert a tool-callback ledger entry preserving HTTP idempotency.
///
/// Contract:
/// * Key absent + capacity OK → insert, return `Ok(true)`.
/// * Key present AND incoming value equals the stored value → no-op,
///   return `Ok(false)`. This is the edge-agent retry path: duplicate
///   POST /tools/result with identical payload must return 200 without
///   corrupting state (canonical HTTP idempotency).
/// * Key present AND incoming value differs from the stored value →
///   `Err(DuplicateKey)` (HTTP 409 conflict). Protects the at-most-once
///   contract against two writers competing for the same `request_id`.
/// * Key absent AND ledger full → `Err(CapacityExceeded)` (HTTP 503).
pub(crate) fn insert_ledger_entry(
    ledger: &mut std::collections::HashMap<String, serde_json::Value>,
    key: String,
    value: serde_json::Value,
) -> Result<bool, LedgerInsertError> {
    sweep_expired_entries_locked(ledger);
    if let Some(existing) = ledger.get(&key) {
        if astra_turn_core::edge_ledger::callback_content_eq(existing, &value) {
            return Ok(false);
        }
        return Err(LedgerInsertError::DuplicateKey);
    }
    if ledger.len() >= LEDGER_MAX_ENTRIES {
        return Err(LedgerInsertError::CapacityExceeded);
    }
    ledger.insert(key.clone(), value);
    astra_turn_core::edge_ledger::on_ledger_insert(&key);
    Ok(true)
}

/// Insert an approval response into the process-local delivery lane.
///
/// The session journal is written before this function is called, so a full
/// local ledger is not a lost response: the edge-tool waiter can recover the
/// same immutable decision from the journal. Divergent retries remain a hard
/// conflict in both stores.
fn insert_approval_ledger_entry(
    ledger: &mut std::collections::HashMap<String, serde_json::Value>,
    key: String,
    value: serde_json::Value,
    durable_fallback_ready: bool,
) -> Result<bool, LedgerInsertError> {
    sweep_expired_entries_locked(ledger);
    if let Some(existing) = ledger.get(&key) {
        return if existing == &value {
            Ok(false)
        } else {
            Err(LedgerInsertError::DuplicateKey)
        };
    }
    if ledger.len() >= LEDGER_MAX_ENTRIES {
        return if durable_fallback_ready {
            Ok(false)
        } else {
            Err(LedgerInsertError::CapacityExceeded)
        };
    }
    ledger.insert(key.clone(), value);
    astra_turn_core::edge_ledger::on_ledger_insert(&key);
    Ok(true)
}

fn validate_tool_result_request(
    body: &astra_thin_client::ToolResultRequest,
) -> Result<(), &'static str> {
    if body.session_id.trim().is_empty() {
        return Err("tool result session_id is required");
    }
    if body.run_id.trim().is_empty() {
        return Err("tool result run_id is required");
    }
    if body.turn_chain_id.trim().is_empty() {
        return Err("tool result turn_chain_id is required");
    }
    if body.request_id.trim().is_empty() {
        return Err("tool result request_id is required");
    }
    if body.edge_agent_id.trim().is_empty() {
        return Err("tool result edge_agent_id is required");
    }
    if body.edge_agent_id.len() > 256
        || body
            .edge_agent_id
            .chars()
            .any(|character| character.is_control() || character == '\n' || character == '\r')
    {
        return Err("tool result edge_agent_id is invalid");
    }
    let (_, edge_id_redactions) =
        astra_text_utils::credential_redaction::redact_credentials_for_display(&body.edge_agent_id);
    if edge_id_redactions > 0 {
        return Err("tool result edge_agent_id is invalid");
    }
    // `status` is a control field consumed by thin clients to decide whether
    // the result is an error.  It is not presentation text: never redact or
    // rewrite it before this closed-world validation, or a credential-shaped
    // invalid value could be projected as a successful callback.
    // Keep callback admission and downstream error/observability semantics on
    // one closed-world status contract. This includes legitimate unhappy
    // terminal outcomes such as partial failure, denial, rejection and
    // timeout; accepting fewer here strands already-settled Edge requests.
    if astra_thin_client::tool_result_status_is_error(&body.status).is_none() {
        return Err("tool result status is invalid");
    }
    let expected_hash = astra_thin_client::ToolResultRequest::compute_result_hash(
        astra_thin_client::ToolResultHashParts {
            session_id: &body.session_id,
            run_id: &body.run_id,
            turn_chain_id: &body.turn_chain_id,
            request_id: &body.request_id,
            edge_agent_id: &body.edge_agent_id,
            status: &body.status,
            output: &body.output,
            duration_ms: body.duration_ms,
            tool_result_fields: body.tool_result_fields.as_ref(),
        },
    );
    if body.result_hash != expected_hash {
        return Err("tool result result_hash does not match payload");
    }
    Ok(())
}

pub(crate) async fn post_tool_result_handler(
    Extension(trace): Extension<RequestTrace>,
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(mut body): Json<astra_thin_client::ToolResultRequest>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<ErrorResponse>)> {
    let user = state.auth_service.current_user(&headers).await?;
    let edge_id = edge_id_from_headers(&headers);
    let safe_edge_id =
        astra_text_utils::credential_redaction::redact_credentials_for_display(&edge_id).0;
    validate_tool_result_request(&body)
        .map_err(|error| error_response(StatusCode::BAD_REQUEST, error))?;
    let identity = astra_services::multi_agent::EdgeDispatchIdentity::new(
        &user.user_id,
        &body.session_id,
        &body.run_id,
        &body.turn_chain_id,
        &body.request_id,
    );
    // A bearer token authenticates the caller, but does not make the
    // session/run identity in an arbitrary callback body trustworthy. Resolve
    // the strongest durable ownership root available before touching either
    // delivery lane. Terminal callbacks may only settle an existing exact
    // durable dispatch; they must not reopen a local waiter or the run.
    let lookup_started = std::time::Instant::now();
    let target = state
        .execution
        .run_lifecycle_service
        .get_tool_callback_run_target(&identity, &body.edge_agent_id)
        .await;
    let target_lookup_ms = lookup_started.elapsed().as_millis() as u64;
    let target = target
        .and_then(|target| {
            if target.session_id == body.session_id {
                Ok(target)
            } else {
                Err(error_response(
                    StatusCode::NOT_FOUND,
                    "Tool result request not found in this session",
                ))
            }
        })
        .inspect_err(|(status, Json(error))| {
            tracing::warn!(
                target: "astra_runtime::edge_callback",
                request_id = %trace.log_id(),
                target_lookup_ms,
                http_status = status.as_u16(),
                error_code = error.error_code.as_deref(),
                "edge tool result target lookup failed"
            );
        })?;

    let mut dispatch_delivery_ms = None;
    let result = deliver_tool_result(
        &state,
        &mut body,
        identity,
        &target.status,
        &mut dispatch_delivery_ms,
    )
    .await;
    // A client can report elapsed time even for a preflight refusal.
    // Keep the producer's explicit fact separate from that duration.
    let execution_fact = body
        .tool_result_fields
        .as_ref()
        .and_then(|fields| fields.get("execution_fact"))
        .and_then(Value::as_str)
        .filter(|fact| matches!(*fact, "executed" | "not_executed" | "unknown"));
    match &result {
        Ok(Json(receipt)) => tracing::info!(
            target: "astra_runtime::edge_callback",
            request_id = %trace.log_id(),
            user_id = %user.user_id,
            edge_id = %safe_edge_id,
            callback_request_id = %body.request_id,
            kind = "tool_result",
            run_id = %body.run_id,
            client_reported_ms = body.duration_ms,
            tool_status = %body.status,
            execution_fact,
            target_lookup_ms,
            dispatch_delivery_ms,
            delivery_route = receipt["delivery_route"].as_str(),
            ledger_enqueued = receipt["ledger_enqueued"].as_bool(),
            "edge tool result callback recorded"
        ),
        Err((status, Json(error))) => tracing::warn!(
            target: "astra_runtime::edge_callback",
            request_id = %trace.log_id(),
            user_id = %user.user_id,
            callback_request_id = %body.request_id,
            run_id = %body.run_id,
            client_reported_ms = body.duration_ms,
            tool_status = %body.status,
            execution_fact,
            target_lookup_ms,
            dispatch_delivery_ms,
            http_status = status.as_u16(),
            error_code = error.error_code.as_deref(),
            "edge tool result callback failed"
        ),
    }
    result
}

async fn deliver_tool_result(
    state: &AppState,
    body: &mut astra_thin_client::ToolResultRequest,
    identity: astra_services::multi_agent::EdgeDispatchIdentity,
    run_status: &str,
    dispatch_delivery_ms: &mut Option<u64>,
) -> Result<Json<Value>, (StatusCode, Json<ErrorResponse>)> {
    // The HTTP callback is itself a persistence boundary. Do not put the
    // caller's raw output into the process ledger or cross-pod dispatch before
    // the later model/journal sanitizer gets a chance to run. Edge-owned
    // edit-capable markers are already opaque and remain unchanged; a legacy
    // raw callback receives a display-only marker and must be re-read through
    // its owning executor before an edit.
    use astra_text_utils::credential_redaction::{
        redact_credentials_for_display, redact_credentials_in_json_field,
    };
    // Durable replay compares the redacted result. Keep the canonical
    // projection stable across Server versions that can receive one retry.
    body.output = redact_credentials_for_display(&body.output).0;
    if let Some(fields) = body.tool_result_fields.as_mut() {
        for (key, value) in fields.iter_mut() {
            redact_credentials_in_json_field(value, key);
        }
    }
    body.result_hash = astra_thin_client::ToolResultRequest::compute_result_hash(
        astra_thin_client::ToolResultHashParts {
            session_id: &body.session_id,
            run_id: &body.run_id,
            turn_chain_id: &body.turn_chain_id,
            request_id: &body.request_id,
            edge_agent_id: &body.edge_agent_id,
            status: &body.status,
            output: &body.output,
            duration_ms: body.duration_ms,
            tool_result_fields: body.tool_result_fields.as_ref(),
        },
    );
    let key = tool_callback_key(&identity);
    let mut ledger_value = serde_json::json!({
        "kind": "tool_result",
        "user_id": identity.user_id,
        "session_id": body.session_id.as_str(),
        "run_id": body.run_id.as_str(),
        "turn_chain_id": body.turn_chain_id.as_str(),
    });
    ledger_value["body"] = serde_json::to_value(&*body).map_err(|e| {
        error_response(
            StatusCode::BAD_REQUEST,
            format!("failed to serialize tool_result body for ledger: {e}"),
        )
    })?;
    // The runtime consumes the first callback from the active ledger. A
    // bounded receipt preserves the HTTP idempotency contract for an exact
    // retry that arrives after that consumption, without reopening delivery
    // for an unknown or divergent callback key.
    match ledger_replay_status(&state.edge_callback_ledger, &key, &ledger_value) {
        Some(true) => {
            return Ok(Json(serde_json::json!({
                "ok": true,
                "request_id": body.request_id,
                "ledger_enqueued": false,
                "dispatch_delivered": false,
                "delivery_route": "idempotent_replay",
            })));
        }
        Some(false) => {
            return Err(ledger_insert_error_response(
                &key,
                LedgerInsertError::DuplicateKey,
            ));
        }
        None => {}
    }
    let terminal = astra_services::runs::durable_run_status_is_terminal(run_status);
    let dispatch = &state.execution.edge_dispatch_service;
    let serialized = serde_json::to_string(body).map_err(|error| {
        error_response(
            StatusCode::BAD_REQUEST,
            format!("invalid tool result: {error}"),
        )
    })?;
    let delivery_started = std::time::Instant::now();
    let delivery = if terminal {
        dispatch
            .deliver_terminal_result(&identity, &body.edge_agent_id, &serialized)
            .await
    } else {
        dispatch
            .deliver_result(&identity, &body.edge_agent_id, &serialized)
            .await
    };
    *dispatch_delivery_ms = Some(delivery_started.elapsed().as_millis() as u64);
    let dispatch_delivered = match delivery {
        Ok(accepted) => accepted,
        Err(astra_services::multi_agent::EdgeDispatchDeliveryError::Unconfigured)
            if terminal && body.status == "cancelled" =>
        {
            let _ledger = state.edge_callback_ledger.lock().await;
            let acknowledged =
                match ledger_replay_status(&state.edge_callback_ledger, &key, &ledger_value) {
                    Some(true) => true,
                    Some(false) => {
                        return Err(ledger_insert_error_response(
                            &key,
                            LedgerInsertError::DuplicateKey,
                        ));
                    }
                    None => {
                        let accepted = take_cancelled_callback_ack_expectation(
                            &state.edge_callback_ledger,
                            &key,
                            &body.edge_agent_id,
                        );
                        if accepted {
                            remember_acknowledged_ledger_entry(
                                &state.edge_callback_ledger,
                                &key,
                                &ledger_value,
                            );
                        }
                        accepted
                    }
                };
            if acknowledged {
                return Ok(Json(serde_json::json!({
                    "ok": true,
                    "request_id": body.request_id,
                    "ledger_enqueued": false,
                    "dispatch_delivered": false,
                    "delivery_route": "terminal_local_cancelled",
                    "terminal_status": run_status,
                })));
            }
            return Err(error_response(
                StatusCode::CONFLICT,
                "No matching cancellation acknowledgement can accept this result",
            ));
        }
        Err(astra_services::multi_agent::EdgeDispatchDeliveryError::PayloadConflict) => {
            return Err(ledger_insert_error_response(
                &key,
                LedgerInsertError::DuplicateKey,
            ));
        }
        Err(error) => {
            return Err(dispatch_delivery_failure_response(
                &error,
                if terminal {
                    "Cannot retain the late tool result"
                } else {
                    "Cannot retain the tool result; retry the callback"
                },
            ));
        }
    };
    if terminal {
        if !dispatch_delivered {
            return Err(error_response(
                StatusCode::CONFLICT,
                "No matching unsettled tool dispatch can accept this result",
            ));
        }
        return Ok(Json(serde_json::json!({
            "ok": true,
            "request_id": body.request_id,
            "ledger_enqueued": false,
            "dispatch_delivered": dispatch_delivered,
            "delivery_route": "terminal_dispatch",
            "terminal_status": run_status,
        })));
    }
    if dispatch_delivered {
        let reference =
            crate::server::tool_execution_service::edge_completion_reference(&identity, body)
                .map_err(|error| error_response(StatusCode::INTERNAL_SERVER_ERROR, error))?;
        ledger_value["execution_completion"] =
            serde_json::to_value(reference).map_err(|error| {
                error_response(StatusCode::INTERNAL_SERVER_ERROR, error.to_string())
            })?;
    }
    // A failed durable write may have committed before its acknowledgement was
    // lost. Do not release the local waiter until that outcome is known.
    // Recheck the expectation under lock after the await.
    let mut local_cancelled_callback_ack = false;
    let ledger_insert_result = {
        let mut lock = state.edge_callback_ledger.lock().await;
        // A prior delivery can be consumed while this request is awaiting the
        // durable dispatch. Recheck under the same lock as consumption.
        match ledger_replay_status(&state.edge_callback_ledger, &key, &ledger_value) {
            Some(true) => {
                return Ok(Json(serde_json::json!({
                    "ok": true,
                    "request_id": body.request_id,
                    "ledger_enqueued": false,
                    "dispatch_delivered": dispatch_delivered,
                    "delivery_route": "idempotent_replay",
                })));
            }
            Some(false) => {
                return Err(ledger_insert_error_response(
                    &key,
                    LedgerInsertError::DuplicateKey,
                ));
            }
            None => {}
        }
        if ledger_entry_is_expected(
            &state.edge_callback_ledger,
            &key,
            body.edge_agent_id.as_str(),
        ) {
            Some(insert_ledger_entry(&mut lock, key.clone(), ledger_value))
        } else {
            // A late cancellation ACK cannot reopen a waiter. Retain the
            // accepted receipt under the same lock so its retry is idempotent.
            local_cancelled_callback_ack = body.status.eq_ignore_ascii_case("cancelled")
                && take_cancelled_callback_ack_expectation(
                    &state.edge_callback_ledger,
                    &key,
                    body.edge_agent_id.as_str(),
                );
            if local_cancelled_callback_ack {
                remember_acknowledged_ledger_entry(
                    &state.edge_callback_ledger,
                    &key,
                    &ledger_value,
                );
            }
            None
        }
    };
    let (local_callback_accepted, ledger_enqueued, ledger_capacity_exceeded) =
        match ledger_insert_result {
            Some(Ok(enqueued)) => (true, enqueued, false),
            Some(Err(LedgerInsertError::DuplicateKey)) => {
                return Err(ledger_insert_error_response(
                    &key,
                    LedgerInsertError::DuplicateKey,
                ));
            }
            Some(Err(LedgerInsertError::CapacityExceeded)) => (false, false, true),
            None => (false, false, false),
        };
    let delivery_route = if dispatch_delivered {
        "durable_dispatch"
    } else if local_callback_accepted {
        "same_pod_ledger"
    } else if local_cancelled_callback_ack {
        "terminal_local_cancelled"
    } else {
        "none"
    };

    if ledger_capacity_exceeded && !dispatch_delivered && !local_cancelled_callback_ack {
        return Err(ledger_insert_error_response(
            &key,
            LedgerInsertError::CapacityExceeded,
        ));
    }
    if !local_callback_accepted && !dispatch_delivered && !local_cancelled_callback_ack {
        return Err(error_response(
            StatusCode::NOT_FOUND,
            "Tool result request not found or no longer awaiting a result",
        ));
    }

    Ok(Json(serde_json::json!({
        "ok": true,
        "request_id": body.request_id,
        "ledger_enqueued": ledger_enqueued,
        "dispatch_delivered": dispatch_delivered,
        "delivery_route": delivery_route,
    })))
}

pub(crate) async fn post_approval_respond_authenticated_handler(
    Extension(trace): Extension<RequestTrace>,
    State(state): State<AppState>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<ErrorResponse>)> {
    let principal = state
        .auth_service
        .current_principal_for_request(
            &headers,
            external_request_descriptor(
                &method,
                &uri,
                &headers,
                astra_thin_client::paths::APPROVAL_RESPOND,
                &body,
            ),
        )
        .await?;
    let body = serde_json::from_slice(&body).map_err(|error| {
        error_response(
            StatusCode::BAD_REQUEST,
            format!("Approval response payload is invalid: {error}"),
        )
    })?;
    post_approval_respond_inner(
        Extension(trace),
        State(state),
        headers,
        Json(body),
        principal,
    )
    .await
}

#[cfg(test)]
async fn post_approval_respond_handler(
    Extension(trace): Extension<RequestTrace>,
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<astra_thin_client::ApprovalRespondRequest>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<ErrorResponse>)> {
    let principal = state.auth_service.current_principal(&headers).await?;
    post_approval_respond_inner(
        Extension(trace),
        State(state),
        headers,
        Json(body),
        principal,
    )
    .await
}

async fn post_approval_respond_inner(
    Extension(trace): Extension<RequestTrace>,
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<astra_thin_client::ApprovalRespondRequest>,
    principal: astra_services::AuthPrincipal,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<ErrorResponse>)> {
    let user = &principal.user;
    let edge_id = edge_id_from_headers(&headers);
    let safe_edge_id =
        astra_text_utils::credential_redaction::redact_credentials_for_display(&edge_id).0;
    let registry = state.metrics_registry();
    let run_id = body.run_id.trim();
    if run_id.is_empty() {
        crate::server::interaction_metrics::record_approval_interaction_resolution(
            registry.as_ref(),
            "invalid_run",
        );
        return Err(error_response(StatusCode::BAD_REQUEST, "run_id required"));
    }
    let session_id = body.session_id.trim();
    if let Err(error) = validate_session_id(session_id) {
        crate::server::interaction_metrics::record_approval_interaction_resolution(
            registry.as_ref(),
            "invalid_session",
        );
        return Err(error_response(StatusCode::BAD_REQUEST, error));
    }
    if principal.is_edge_registration() {
        return Err(error_response(
            StatusCode::FORBIDDEN,
            "A Runner registration cannot approve tool calls",
        ));
    }
    super::super::run::handlers::authorize_provider_run_session(&state, &principal, run_id).await?;
    // Approval reasons are explanatory metadata only.  Sanitize them before
    // they enter either the durable interaction journal or the edge ledger;
    // the original decision/tool identity above remains authoritative for
    // protocol matching, while the reason must never become a raw secret
    // transport lane.
    let mut safe_body = body.clone();
    if let Some(reason) = safe_body.reason.as_deref() {
        let (safe_reason, _) =
            astra_text_utils::credential_redaction::redact_credentials_for_display(reason);
        safe_body.reason = Some(safe_reason);
    }
    // The bearer token proves the caller's identity, not that an arbitrary
    // session/run pair in its body belongs to that identity.  Resolve the
    // durable run through the lifecycle service before resolving shared state
    // so a callback cannot cross session boundaries.
    let target = state
        .execution
        .run_lifecycle_service
        .get_run_status(run_id.to_string(), user.user_id.clone())
        .await?;
    if target.session_id != session_id {
        crate::server::interaction_metrics::record_approval_interaction_resolution(
            registry.as_ref(),
            "session_mismatch",
        );
        return Err(error_response(
            StatusCode::NOT_FOUND,
            "Approval request not found in this session",
        ));
    }
    let decision = match &body.decision {
        astra_thin_client::ApprovalDecision::Allow => "allow",
        astra_thin_client::ApprovalDecision::Deny => "deny",
        astra_thin_client::ApprovalDecision::AllowSession => "allow_session",
    };
    let required = match state
        .execution
        .run_lifecycle_service
        .get_run_interaction_event(
            run_id.to_string(),
            user.user_id.clone(),
            body.request_id.clone(),
            "approval_required".to_string(),
        )
        .await
    {
        Ok(Some(request)) => {
            crate::server::interaction_metrics::record_approval_interaction_lookup(
                registry.as_ref(),
                "required",
                "hit",
            );
            request
        }
        Ok(None) => {
            crate::server::interaction_metrics::record_approval_interaction_lookup(
                registry.as_ref(),
                "required",
                "miss",
            );
            return Err(error_response(
                StatusCode::NOT_FOUND,
                "Approval request not found for this run",
            ));
        }
        Err((_, error)) => {
            crate::server::interaction_metrics::record_approval_interaction_lookup(
                registry.as_ref(),
                "required",
                "error",
            );
            tracing::warn!(
                target: "astra_runtime::edge_callback",
                session_id = %session_id,
                run_id = %run_id,
                request_id = %body.request_id,
                error = %error.0.detail,
                "approval durable interaction lookup failed"
            );
            return Err(error_response(
                StatusCode::SERVICE_UNAVAILABLE,
                "Approval request lookup failed",
            ));
        }
    };
    let required_data = required.get("data").unwrap_or(&required);
    let required_tool = required_data
        .get("tool")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            crate::server::interaction_metrics::record_approval_interaction_resolution(
                registry.as_ref(),
                "invalid_required_request",
            );
            error_response(
                StatusCode::CONFLICT,
                "Approval request is missing canonical tool identity",
            )
        })?;
    let required_kind = required_data
        .get("approval_kind")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            crate::server::interaction_metrics::record_approval_interaction_resolution(
                registry.as_ref(),
                "invalid_required_request",
            );
            error_response(
                StatusCode::CONFLICT,
                "Approval request is missing canonical approval kind",
            )
        })?;
    if body
        .tool_name
        .as_deref()
        .is_some_and(|tool| tool != required_tool)
    {
        crate::server::interaction_metrics::record_approval_interaction_resolution(
            registry.as_ref(),
            "tool_mismatch",
        );
        return Err(error_response(
            StatusCode::CONFLICT,
            "Approval response does not match the requested tool",
        ));
    }
    let body_kind = body.approval_kind.as_ref().map(|kind| match kind {
        astra_thin_client::ApprovalKind::Standard => "standard",
        astra_thin_client::ApprovalKind::Explicit => "explicit",
        astra_thin_client::ApprovalKind::ProtectedBashWrite => "protected_bash_write",
    });
    if body_kind.is_some_and(|kind| kind != required_kind)
        || (required_kind == "protected_bash_write" && body_kind != Some(required_kind))
        || (required_kind == "protected_bash_write" && decision == "allow_session")
    {
        crate::server::interaction_metrics::record_approval_interaction_resolution(
            registry.as_ref(),
            "kind_mismatch",
        );
        return Err(error_response(
            StatusCode::CONFLICT,
            "Approval response does not match the requested approval kind",
        ));
    }

    // The request fact, rather than the mutable current run status, owns the
    // delivery protocol. This matters for idempotent HTTP retries: a durable
    // approval has already resumed its run by the time the retry arrives and
    // must not be reclassified as an edge-ledger response.
    let delivery = required_data
        .get("delivery")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            crate::server::interaction_metrics::record_approval_interaction_resolution(
                registry.as_ref(),
                "invalid_required_request",
            );
            error_response(
                StatusCode::CONFLICT,
                "Approval request is missing canonical delivery protocol",
            )
        })?;
    if delivery == "edge_ledger" {
        let response_data = serde_json::json!({
            "request_id": body.request_id,
            "outcome": match decision { "allow" | "allow_session" => "approved", _ => "denied" },
            "decision": decision,
            "reason": safe_body.reason,
            "tool": required_tool,
            "approval_kind": required_kind,
        });

        // The resolver transaction is the sole callback and replay authority.
        // It strips only the internal receipt for payload comparison, then
        // replays the persisted disposition. A preliminary raw JSON equality
        // check would either reject valid receipts (because they contain the
        // disposition) or, worse, turn an authority-lost receipt into HTTP
        // success after a retry/restart.
        match state
            .execution
            .run_lifecycle_service
            .resolve_run_interaction(
                run_id.to_string(),
                user.user_id.clone(),
                session_id.to_string(),
                body.request_id.clone(),
                astra_services::runs::DurableRunInteractionKind::Approval,
                response_data,
            )
            .await
        {
            Ok(astra_services::runs::DurableRunInteractionResolveOutcome::Resolved(_)) => {}
            Ok(astra_services::runs::DurableRunInteractionResolveOutcome::Idempotent(_)) => {
                return Ok(Json(serde_json::json!({
                    "ok": true,
                    "request_id": body.request_id,
                    "durable": true,
                    "idempotent_replay": true,
                    "ledger_enqueued": false,
                })));
            }
            Ok(astra_services::runs::DurableRunInteractionResolveOutcome::Queued(_)) => {
                return Ok(Json(serde_json::json!({
                    "ok": true,
                    "request_id": body.request_id,
                    "durable": true,
                    "queued": true,
                    "ledger_enqueued": false,
                })));
            }
            Ok(astra_services::runs::DurableRunInteractionResolveOutcome::Conflict(existing)) => {
                return Err(recorded_approval_conflict_response(
                    &body.request_id,
                    run_id,
                    &existing,
                ));
            }
            Ok(astra_services::runs::DurableRunInteractionResolveOutcome::MissingRequest) => {
                return Err(error_response(
                    StatusCode::NOT_FOUND,
                    "Approval request not found for this run",
                ));
            }
            Ok(astra_services::runs::DurableRunInteractionResolveOutcome::NoLongerWaiting) => {
                return Err(error_response(
                    StatusCode::CONFLICT,
                    "Approval request is no longer waiting for a response",
                ));
            }
            Ok(astra_services::runs::DurableRunInteractionResolveOutcome::AuthorityLost {
                reason,
                ..
            }) => {
                return Err(astra_core::error_response_coded(
                    StatusCode::CONFLICT,
                    format!(
                        "Approval response was recorded, but the run no longer owns its execution authority: {reason:?}"
                    ),
                    astra_thin_client::RUN_INTERACTION_AUTHORITY_LOST_CODE,
                ));
            }
            Ok(astra_services::runs::DurableRunInteractionResolveOutcome::Superseded {
                user_intent_event_index,
                ..
            }) => {
                return Err(astra_core::error_response_coded(
                    StatusCode::CONFLICT,
                    format!(
                        "Approval response was recorded, but newer user guidance at event {user_intent_event_index} superseded it"
                    ),
                    astra_thin_client::RUN_INTERACTION_SUPERSEDED_CODE,
                ));
            }
            Err((_, error)) => {
                return Err(error_response(
                    StatusCode::SERVICE_UNAVAILABLE,
                    format!("approval durable resolution failed: {}", error.0.detail),
                ));
            }
        }

        let approval_turn = required_data
            .get("turn")
            .and_then(Value::as_u64)
            .and_then(|turn| u32::try_from(turn).ok());
        match append_approval_receipt_off_thread(
            &user.user_id,
            session_id,
            approval_turn,
            &body.request_id,
            run_id,
            required_tool,
            required_kind,
            decision,
            safe_body.reason.as_deref(),
        )
        .await
        {
            Ok(
                ApprovalDecisionAppendOutcome::Appended | ApprovalDecisionAppendOutcome::Idempotent,
            ) => {}
            Ok(ApprovalDecisionAppendOutcome::Conflict(existing)) => tracing::warn!(
                target: "astra_runtime::edge_callback",
                session_id = %session_id,
                run_id = %run_id,
                request_id = %body.request_id,
                existing_decision = %existing.decision,
                "shared approval committed over a conflicting local receipt projection"
            ),
            Err(error) => tracing::warn!(
                target: "astra_runtime::edge_callback",
                session_id = %session_id,
                run_id = %run_id,
                request_id = %body.request_id,
                error = %error,
                "shared approval committed but local receipt projection failed"
            ),
        }

        let key = approval_callback_key(&user.user_id, session_id, run_id, &body.request_id);
        let ledger_value = serde_json::json!({
            "kind": "approval_respond",
            "user_id": user.user_id,
            "edge_id": safe_edge_id,
            "body": serde_json::to_value(&safe_body).map_err(|error| {
                error_response(
                    StatusCode::BAD_REQUEST,
                    format!("failed to serialize approval response: {error}"),
                )
            })?,
        });
        let ledger_enqueued = {
            let mut ledger = state.edge_callback_ledger.lock().await;
            match insert_approval_ledger_entry(&mut ledger, key.clone(), ledger_value, true) {
                Ok(enqueued) => enqueued,
                Err(error) => {
                    tracing::warn!(
                        target: "astra_runtime::edge_callback",
                        session_id = %session_id,
                        run_id = %run_id,
                        request_id = %body.request_id,
                        ?error,
                        "shared approval committed but local ledger projection failed"
                    );
                    false
                }
            }
        };
        crate::server::interaction_metrics::record_approval_interaction_resolution(
            registry.as_ref(),
            if ledger_enqueued {
                "edge_delivered"
            } else {
                "edge_durable_replay"
            },
        );
        tracing::info!(
            target: "astra_runtime::edge_callback",
            request_id = %trace.log_id(),
            user_id = %user.user_id,
            edge_id = %safe_edge_id,
            callback_request_id = %body.request_id,
            ledger_enqueued,
            "edge approval callback committed"
        );
        return Ok(Json(serde_json::json!({
            "ok": true,
            "request_id": body.request_id,
            "durable": true,
            "ledger_enqueued": ledger_enqueued,
        })));
    }
    if delivery != "durable" {
        crate::server::interaction_metrics::record_approval_interaction_resolution(
            registry.as_ref(),
            "invalid_required_request",
        );
        return Err(error_response(
            StatusCode::CONFLICT,
            "Approval request has an unknown delivery protocol",
        ));
    }

    let response_data = serde_json::json!({
        "request_id": body.request_id,
        "outcome": match decision { "allow" | "allow_session" => "approved", _ => "denied" },
        "decision": decision,
        "reason": safe_body.reason,
        "tool": required_tool,
        "approval_kind": required_kind,
    });
    match state
        .execution
        .run_lifecycle_service
        .resolve_run_interaction(
            run_id.to_string(),
            user.user_id.clone(),
            session_id.to_string(),
            body.request_id.clone(),
            astra_services::runs::DurableRunInteractionKind::Approval,
            response_data,
        )
        .await
    {
        Ok(astra_services::runs::DurableRunInteractionResolveOutcome::Resolved(_)) => {
            crate::server::interaction_metrics::record_approval_interaction_lookup(
                registry.as_ref(),
                "decision",
                "miss",
            );
            crate::server::interaction_metrics::record_approval_interaction_resolution(
                registry.as_ref(),
                "ok",
            );
        }
        Ok(astra_services::runs::DurableRunInteractionResolveOutcome::Idempotent(_)) => {
            crate::server::interaction_metrics::record_approval_interaction_lookup(
                registry.as_ref(),
                "decision",
                "hit",
            );
            crate::server::interaction_metrics::record_approval_interaction_resolution(
                registry.as_ref(),
                "idempotent",
            );
        }
        Ok(astra_services::runs::DurableRunInteractionResolveOutcome::Queued(_)) => {
            crate::server::interaction_metrics::record_approval_interaction_resolution(
                registry.as_ref(),
                "queued",
            );
            return Ok(Json(serde_json::json!({
                "ok": true,
                "request_id": body.request_id,
                "durable": true,
                "queued": true,
            })));
        }
        Ok(astra_services::runs::DurableRunInteractionResolveOutcome::Conflict(existing)) => {
            crate::server::interaction_metrics::record_approval_interaction_lookup(
                registry.as_ref(),
                "decision",
                "hit",
            );
            crate::server::interaction_metrics::record_approval_interaction_resolution(
                registry.as_ref(),
                "conflict",
            );
            return Err(recorded_approval_conflict_response(
                &body.request_id,
                run_id,
                &existing,
            ));
        }
        Ok(astra_services::runs::DurableRunInteractionResolveOutcome::MissingRequest) => {
            return Err(error_response(
                StatusCode::NOT_FOUND,
                "Approval request not found for this run",
            ));
        }
        Ok(astra_services::runs::DurableRunInteractionResolveOutcome::NoLongerWaiting) => {
            return Err(error_response(
                StatusCode::CONFLICT,
                "Approval request is no longer waiting for a response",
            ));
        }
        Ok(astra_services::runs::DurableRunInteractionResolveOutcome::AuthorityLost {
            reason,
            ..
        }) => {
            crate::server::interaction_metrics::record_approval_interaction_resolution(
                registry.as_ref(),
                "authority_lost",
            );
            return Err(astra_core::error_response_coded(
                StatusCode::CONFLICT,
                format!(
                    "Approval response was recorded, but the run no longer owns its execution authority: {reason:?}"
                ),
                astra_thin_client::RUN_INTERACTION_AUTHORITY_LOST_CODE,
            ));
        }
        Ok(astra_services::runs::DurableRunInteractionResolveOutcome::Superseded {
            user_intent_event_index,
            ..
        }) => {
            crate::server::interaction_metrics::record_approval_interaction_resolution(
                registry.as_ref(),
                "superseded",
            );
            return Err(astra_core::error_response_coded(
                StatusCode::CONFLICT,
                format!(
                    "Approval response was recorded, but newer user guidance at event {user_intent_event_index} superseded it"
                ),
                astra_thin_client::RUN_INTERACTION_SUPERSEDED_CODE,
            ));
        }
        Err((_, error)) => {
            crate::server::interaction_metrics::record_approval_interaction_lookup(
                registry.as_ref(),
                "decision",
                "error",
            );
            crate::server::interaction_metrics::record_approval_interaction_resolution(
                registry.as_ref(),
                "error",
            );
            return Err(error_response(
                StatusCode::SERVICE_UNAVAILABLE,
                format!("approval durable resolution failed: {}", error.0.detail),
            ));
        }
    }
    tracing::info!(
        target: "astra_runtime::edge_callback",
        request_id = %trace.log_id(),
        user_id = %user.user_id,
        edge_id = %edge_id,
        callback_request_id = %body.request_id,
        kind = "approval_respond",
        "durable approval callback committed"
    );
    Ok(Json(serde_json::json!({
        "ok": true,
        "request_id": body.request_id,
        "durable": true,
    })))
}

/// Resolve a durable `ask_user` interaction.
///
/// This endpoint intentionally validates the authenticated run/session and
/// the canonical prompted questionnaire before resolving shared run state. A
/// response is an immutable terminal fact: identical
/// retries are accepted, while late or divergent answers conflict instead of
/// poisoning recovery state.
pub(crate) async fn post_user_prompt_respond_handler(
    Extension(trace): Extension<RequestTrace>,
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<astra_thin_client::UserPromptRespondRequest>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<ErrorResponse>)> {
    let user = state.auth_service.current_user(&headers).await?;
    let edge_id = edge_id_from_headers(&headers);
    let run_id = body.run_id.trim();
    let session_id = body.session_id.trim();
    let request_id = body.request_id.trim();
    if run_id.is_empty() || request_id.is_empty() {
        return Err(error_response(
            StatusCode::BAD_REQUEST,
            "run_id and request_id are required",
        ));
    }
    if let Err(error) = validate_session_id(session_id) {
        return Err(error_response(StatusCode::BAD_REQUEST, error));
    }
    if body.cancelled == body.answers.is_some() {
        return Err(error_response(
            StatusCode::BAD_REQUEST,
            "exactly one of cancelled=true or answers is required",
        ));
    }

    let target = state
        .execution
        .run_lifecycle_service
        .get_run_status(run_id.to_string(), user.user_id.clone())
        .await?;
    if target.session_id != session_id {
        return Err(error_response(
            StatusCode::NOT_FOUND,
            "User prompt request not found in this session",
        ));
    }

    let required = match state
        .execution
        .run_lifecycle_service
        .get_run_interaction_event(
            run_id.to_string(),
            user.user_id.clone(),
            request_id.to_string(),
            "ask_user_prompted".to_string(),
        )
        .await
    {
        Ok(Some(required)) => required,
        Ok(None) => {
            return Err(error_response(
                StatusCode::NOT_FOUND,
                "User prompt request not found for this run",
            ));
        }
        Err((_, error)) => {
            tracing::warn!(
                target: "astra_runtime::edge_callback",
                user_id = %user.user_id,
                session_id,
                run_id,
                request_id,
                error = %error.0.detail,
                "ask_user durable interaction lookup failed"
            );
            return Err(error_response(
                StatusCode::SERVICE_UNAVAILABLE,
                "User prompt request lookup failed",
            ));
        }
    };
    let prompt: AskUserPrompt = serde_json::from_value(
        required
            .pointer("/data/prompt")
            .cloned()
            .unwrap_or(Value::Null),
    )
    .map_err(|error| {
        error_response(
            StatusCode::CONFLICT,
            format!("User prompt request has invalid canonical questionnaire: {error}"),
        )
    })?;
    let normalized_answers = if body.cancelled {
        None
    } else {
        let raw_answers = body.answers.clone().ok_or_else(|| {
            error_response(
                StatusCode::BAD_REQUEST,
                "answers are required when cancelled is false",
            )
        })?;
        let submitted: AskUserAnswers = serde_json::from_value(raw_answers).map_err(|error| {
            error_response(
                StatusCode::UNPROCESSABLE_ENTITY,
                format!("Invalid user prompt answers: {error}"),
            )
        })?;
        let normalized = normalize_ask_user_answers(&prompt, &submitted)
            .map_err(|error| error_response(StatusCode::UNPROCESSABLE_ENTITY, error))?;
        Some(serde_json::to_value(normalized).map_err(|error| {
            error_response(
                StatusCode::BAD_REQUEST,
                format!("Failed to serialize normalized user prompt answers: {error}"),
            )
        })?)
    };
    let status = if body.cancelled {
        "cancelled"
    } else {
        "submitted"
    };
    let response_data = serde_json::json!({
        "request_id": request_id,
        "outcome": status,
        "answers": normalized_answers.clone(),
    });
    match state
        .execution
        .run_lifecycle_service
        .resolve_run_interaction(
            run_id.to_string(),
            user.user_id.clone(),
            session_id.to_string(),
            request_id.to_string(),
            astra_services::runs::DurableRunInteractionKind::AskUser,
            response_data,
        )
        .await
    {
        Ok(astra_services::runs::DurableRunInteractionResolveOutcome::Resolved(_))
        | Ok(astra_services::runs::DurableRunInteractionResolveOutcome::Idempotent(_)) => {}
        Ok(astra_services::runs::DurableRunInteractionResolveOutcome::Queued(_)) => {
            return Err(error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "User prompt response entered the approval-only queued protocol",
            ));
        }
        Ok(astra_services::runs::DurableRunInteractionResolveOutcome::Conflict(existing)) => {
            return Err(error_response(
                StatusCode::CONFLICT,
                format!(
                    "user prompt response already recorded for request {} run {} as {}",
                    request_id,
                    run_id,
                    existing
                        .pointer("/data/outcome")
                        .and_then(Value::as_str)
                        .unwrap_or("unknown")
                ),
            ));
        }
        Ok(astra_services::runs::DurableRunInteractionResolveOutcome::MissingRequest) => {
            return Err(error_response(
                StatusCode::NOT_FOUND,
                "User prompt request not found for this run",
            ));
        }
        Ok(astra_services::runs::DurableRunInteractionResolveOutcome::NoLongerWaiting) => {
            return Err(error_response(
                StatusCode::CONFLICT,
                "User prompt request is no longer waiting for a response",
            ));
        }
        Ok(astra_services::runs::DurableRunInteractionResolveOutcome::AuthorityLost {
            reason,
            ..
        }) => {
            return Err(astra_core::error_response_coded(
                StatusCode::CONFLICT,
                format!(
                    "User prompt response was recorded, but the run no longer owns its execution authority: {reason:?}"
                ),
                astra_thin_client::RUN_INTERACTION_AUTHORITY_LOST_CODE,
            ));
        }
        Ok(astra_services::runs::DurableRunInteractionResolveOutcome::Superseded {
            user_intent_event_index,
            ..
        }) => {
            return Err(astra_core::error_response_coded(
                StatusCode::CONFLICT,
                format!(
                    "User prompt response was recorded, but newer user guidance at event {user_intent_event_index} superseded it"
                ),
                astra_thin_client::RUN_INTERACTION_SUPERSEDED_CODE,
            ));
        }
        Err((_, error)) => {
            return Err(error_response(
                StatusCode::SERVICE_UNAVAILABLE,
                format!("user prompt durable resolution failed: {}", error.0.detail),
            ));
        }
    }

    tracing::info!(
        target: "astra_runtime::edge_callback",
        request_id = %trace.log_id(),
        user_id = %user.user_id,
        edge_id = %edge_id,
        callback_request_id = %request_id,
        kind = "user_prompt_respond",
        "durable user prompt callback committed"
    );
    Ok(Json(serde_json::json!({
        "ok": true,
        "request_id": request_id,
        "durable": true,
    })))
}

/// Resolve an opaque provider-owned interaction for a durable run.
///
/// This boundary authenticates the run and validates only Astra's generic
/// envelope. Business payload validation remains the provider's
/// responsibility when the suspended tool invocation resumes.
/// Intermediate request, not a terminal `/tools/result` callback. The
/// authenticated Edge supplies correlation only; Run/ledger own authority.
pub(crate) async fn post_tool_interaction_request_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<astra_thin_client::ToolInteractionRequest>,
) -> Result<axum::response::Response, (StatusCode, Json<ErrorResponse>)> {
    let user = state.auth_service.current_user(&headers).await?;
    if body.identity.user_id != user.user_id {
        return Err(error_response(
            StatusCode::FORBIDDEN,
            "Tool interaction crosses authenticated owner",
        ));
    }
    let edge_id = headers
        .get(astra_thin_client::ASTRA_EDGE_ID_HEADER)
        .and_then(|value| value.to_str().ok())
        .filter(|value| !value.trim().is_empty() && *value == value.trim())
        .ok_or_else(|| {
            error_response(
                StatusCode::BAD_REQUEST,
                "Tool interaction requires an Edge identity header",
            )
        })?;
    let edge = state
        .execution
        .edge_registry_service
        .find_by_user_agent_and_workspace(&user.user_id, &body.edge_agent_id, None)
        .await
        .map_err(|error| error_response(StatusCode::SERVICE_UNAVAILABLE, error))?
        .filter(|edge| edge.edge_id == edge_id)
        .ok_or_else(|| {
            error_response(
                StatusCode::FORBIDDEN,
                "Tool interaction is not from the selected registered Edge",
            )
        })?;
    let (Some(materialization_id), Some(worktree_path)) = (
        edge.materialization_id.as_deref(),
        edge.worktree_path.as_deref(),
    ) else {
        return Err(error_response(
            StatusCode::FORBIDDEN,
            "Tool interaction requires a registered physical workspace",
        ));
    };
    let physical_workspace_id =
        astra_services::SessionExecutionBindingV1::edge_materialization_physical_identity(
            materialization_id,
            worktree_path,
        );
    if body.physical_workspace_id != physical_workspace_id {
        return Err(error_response(
            StatusCode::FORBIDDEN,
            "Tool interaction is not from the selected physical workspace",
        ));
    }
    validate_session_id(&body.identity.session_id)
        .map_err(|error| error_response(StatusCode::BAD_REQUEST, error))?;
    body.interaction
        .validate()
        .map_err(|error| error_response(StatusCode::BAD_REQUEST, error.to_string()))?;
    let (tx, rx) = tokio::sync::mpsc::channel::<Value>(8);
    let lifecycle = state.execution.run_lifecycle_service.clone();
    // The response body owns this task. Disconnect aborts only the callback
    // waiter, never the durable Run or its actual invocation owner.
    let task = tokio_util::task::AbortOnDropHandle::new(tokio::spawn(async move {
        let result = lifecycle
            .request_tool_interaction(
                user.user_id,
                body.identity,
                edge.edge_agent_id,
                body.physical_workspace_id,
                body.interaction,
                Some(tx.clone()),
            )
            .await;
        let final_event = match result {
            Ok(response) => {
                serde_json::json!({"type":"tool_interaction_response", "response":response})
            }
            Err((status, _)) => serde_json::json!({
                "type":"error", "code":"tool_interaction_rejected", "status":status.as_u16(),
                "message":"Tool interaction could not be completed"
            }),
        };
        let _ = tx.send(final_event).await;
    }));
    let stream = futures_util::stream::unfold((rx, task), |(mut rx, task)| async move {
        rx.recv().await.map(|event| {
            let event = axum::response::sse::Event::default().data(event.to_string());
            (Ok::<_, std::convert::Infallible>(event), (rx, task))
        })
    });
    use axum::response::IntoResponse;
    Ok(axum::response::Sse::new(stream).into_response())
}

pub(crate) async fn post_provider_interaction_respond_handler(
    Extension(trace): Extension<RequestTrace>,
    State(state): State<AppState>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<ErrorResponse>)> {
    let principal = state
        .auth_service
        .current_principal_for_request(
            &headers,
            external_request_descriptor(
                &method,
                &uri,
                &headers,
                astra_thin_client::paths::PROVIDER_INTERACTION_RESPOND,
                &body,
            ),
        )
        .await?;
    let body =
        serde_json::from_slice::<astra_thin_client::ProviderInteractionRespondRequest>(&body)
            .map_err(|error| {
                error_response(
                    StatusCode::BAD_REQUEST,
                    format!("Provider interaction response payload is invalid: {error}"),
                )
            })?;
    let user = &principal.user;
    let run_id = body.run_id.as_str();
    let session_id = body.session_id.as_str();
    let request_id = body.request_id.as_str();
    if run_id.is_empty()
        || request_id.is_empty()
        || run_id != run_id.trim()
        || session_id != session_id.trim()
        || request_id != request_id.trim()
    {
        return Err(error_response(
            StatusCode::BAD_REQUEST,
            "run_id, session_id, and request_id must not be empty or contain surrounding whitespace",
        ));
    }
    if let Err(error) = validate_session_id(session_id) {
        return Err(error_response(StatusCode::BAD_REQUEST, error));
    }
    if body.cancelled == body.payload.is_some() {
        return Err(error_response(
            StatusCode::BAD_REQUEST,
            "exactly one of cancelled=true or payload is required",
        ));
    }
    if body
        .payload
        .as_ref()
        .is_some_and(|payload| !payload.is_object())
    {
        return Err(error_response(
            StatusCode::UNPROCESSABLE_ENTITY,
            "provider interaction payload must be an object",
        ));
    }

    super::super::run::handlers::authorize_provider_run_session(&state, &principal, run_id).await?;
    let target = state
        .execution
        .run_lifecycle_service
        .get_run_status(run_id.to_string(), user.user_id.clone())
        .await?;
    if target.session_id != session_id {
        return Err(error_response(
            StatusCode::NOT_FOUND,
            "Provider interaction not found in this session",
        ));
    }
    let required = match state
        .execution
        .run_lifecycle_service
        .get_run_interaction_event(
            run_id.to_string(),
            user.user_id.clone(),
            request_id.to_string(),
            "provider_interaction_required".to_string(),
        )
        .await
    {
        Ok(Some(required)) => required,
        Ok(None) => {
            return Err(error_response(
                StatusCode::NOT_FOUND,
                "Provider interaction not found for this run",
            ));
        }
        Err((_, error)) => {
            tracing::warn!(
                target: "astra_runtime::edge_callback",
                user_id = %user.user_id,
                session_id,
                run_id,
                request_id,
                error = %error.0.detail,
                "provider interaction lookup failed"
            );
            return Err(error_response(
                StatusCode::SERVICE_UNAVAILABLE,
                "Provider interaction lookup failed",
            ));
        }
    };
    let canonical: astra_turn_types::ProviderInteractionRequest = serde_json::from_value(
        required
            .pointer("/data/interaction")
            .cloned()
            .unwrap_or(Value::Null),
    )
    .map_err(|error| {
        error_response(
            StatusCode::CONFLICT,
            format!("Provider interaction has an invalid canonical envelope: {error}"),
        )
    })?;
    canonical.validate().map_err(|error| {
        error_response(
            StatusCode::CONFLICT,
            format!("Provider interaction has an invalid canonical envelope: {error}"),
        )
    })?;
    if canonical.request_id != request_id {
        return Err(error_response(
            StatusCode::CONFLICT,
            "Provider interaction request identity does not match its durable event",
        ));
    }
    match (
        required.pointer("/data/provider_run_owner"),
        required.pointer("/data/tool_invocation_origin"),
    ) {
        (Some(owner), None) => {
            let astra_services::AuthPrincipalOrigin::ProviderAuthorizedRequest(context) =
                &principal.origin
            else {
                return Err(error_response(
                    StatusCode::FORBIDDEN,
                    "Provider interaction responses require provider authorization",
                ));
            };
            let required_owner: astra_services::runs::ProviderRunOwner =
                serde_json::from_value(owner.clone()).map_err(|error| {
                    error_response(
                        StatusCode::CONFLICT,
                        format!("Provider interaction has an invalid owner boundary: {error}"),
                    )
                })?;
            if required_owner
                != (astra_services::runs::ProviderRunOwner {
                    provider_id: context.provider_id.clone(),
                    provider_scope_id: context.provider_scope_id.clone(),
                })
            {
                return Err(error_response(
                    StatusCode::FORBIDDEN,
                    "Provider interaction is owned by a different provider scope",
                ));
            }
        }
        (None, Some(origin)) => {
            if !matches!(
                &principal.origin,
                astra_services::AuthPrincipalOrigin::Internal
            ) {
                return Err(error_response(
                    StatusCode::FORBIDDEN,
                    "Remote tool interaction requires its authenticated user",
                ));
            }
            let origin: astra_services::runs::ToolInvocationInteractionOrigin =
                serde_json::from_value(origin.clone()).map_err(|error| {
                    error_response(
                        StatusCode::CONFLICT,
                        format!("Tool interaction has an invalid durable origin: {error}"),
                    )
                })?;
            if origin.identity.user_id != user.user_id
                || origin.identity.session_id != session_id
                || origin.identity.run_id != run_id
            {
                return Err(error_response(
                    StatusCode::FORBIDDEN,
                    "Tool interaction crosses its durable owner boundary",
                ));
            }
            // Active invocation/binding/generation are rechecked by the
            // existing store resolution transaction, not this observation.
        }
        _ => {
            return Err(error_response(
                StatusCode::CONFLICT,
                "Provider interaction must have exactly one durable origin",
            ));
        }
    }
    let expected_session_id = required
        .pointer("/data/session_id")
        .and_then(Value::as_str)
        .filter(|session_id| !session_id.trim().is_empty())
        .ok_or_else(|| {
            error_response(
                StatusCode::CONFLICT,
                "Provider interaction is missing its durable session boundary",
            )
        })?;

    let response_data = serde_json::json!({
        "request_id": request_id,
        "outcome": if body.cancelled { "cancelled" } else { "submitted" },
        "payload": body.payload,
    });
    let queued = match state
        .execution
        .run_lifecycle_service
        .resolve_run_interaction(
            run_id.to_string(),
            user.user_id.clone(),
            expected_session_id.to_string(),
            request_id.to_string(),
            astra_services::runs::DurableRunInteractionKind::Provider,
            response_data,
        )
        .await
    {
        Ok(astra_services::runs::DurableRunInteractionResolveOutcome::Resolved(_))
        | Ok(astra_services::runs::DurableRunInteractionResolveOutcome::Idempotent(_)) => false,
        Ok(astra_services::runs::DurableRunInteractionResolveOutcome::Queued(_)) => true,
        Ok(astra_services::runs::DurableRunInteractionResolveOutcome::Conflict(existing)) => {
            return Err(error_response(
                StatusCode::CONFLICT,
                format!(
                    "provider interaction response already recorded for request {} run {} as {}",
                    request_id,
                    run_id,
                    existing
                        .pointer("/data/outcome")
                        .and_then(Value::as_str)
                        .unwrap_or("unknown")
                ),
            ));
        }
        Ok(astra_services::runs::DurableRunInteractionResolveOutcome::MissingRequest) => {
            return Err(error_response(
                StatusCode::NOT_FOUND,
                "Provider interaction not found for this run",
            ));
        }
        Ok(astra_services::runs::DurableRunInteractionResolveOutcome::NoLongerWaiting) => {
            return Err(error_response(
                StatusCode::CONFLICT,
                "Provider interaction is no longer waiting for a response",
            ));
        }
        Ok(astra_services::runs::DurableRunInteractionResolveOutcome::AuthorityLost {
            reason,
            ..
        }) => {
            return Err(astra_core::error_response_coded(
                StatusCode::CONFLICT,
                format!(
                    "Provider interaction was recorded, but the run no longer owns its execution authority: {reason:?}"
                ),
                astra_thin_client::RUN_INTERACTION_AUTHORITY_LOST_CODE,
            ));
        }
        Ok(astra_services::runs::DurableRunInteractionResolveOutcome::Superseded {
            user_intent_event_index,
            ..
        }) => {
            return Err(astra_core::error_response_coded(
                StatusCode::CONFLICT,
                format!(
                    "Provider interaction was recorded, but newer user guidance at event {user_intent_event_index} superseded it"
                ),
                astra_thin_client::RUN_INTERACTION_SUPERSEDED_CODE,
            ));
        }
        Err((_, error)) => {
            return Err(error_response(
                StatusCode::SERVICE_UNAVAILABLE,
                format!("provider interaction resolution failed: {}", error.0.detail),
            ));
        }
    };

    tracing::info!(
        target: "astra_runtime::edge_callback",
        request_id = %trace.log_id(),
        user_id = %user.user_id,
        callback_request_id = %request_id,
        kind = "provider_interaction_respond",
        "durable provider interaction callback committed"
    );
    Ok(Json(serde_json::json!({
        "ok": true,
        "request_id": request_id,
        "durable": true,
        "queued": queued,
    })))
}

/// `POST /agents/edge` — upsert `edge_agent_registry` (Phase 3).
pub(crate) async fn post_agents_edge_register_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<EdgeRegisterRequest>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<ErrorResponse>)> {
    let user = state.auth_service.current_user(&headers).await?;
    if body.edge_agent_id.trim().is_empty() {
        return Err(error_response(
            StatusCode::BAD_REQUEST,
            "edge_agent_id required",
        ));
    }
    let requested_edge_id = edge_id_from_headers(&headers);
    let registration_lock = state
        .edge_connection_pool
        .registration_lock(&user.user_id, &body.edge_agent_id);
    let registration_guard = registration_lock.lock().await;
    let result = async {
        let connected = state
            .edge_connection_pool
            .get_all_user_edges(&user.user_id)
            .into_iter()
            .find(|connection| connection.edge_agent_id == body.edge_agent_id);
        // A live WebSocket owns a connection-scoped registry edge ID (usually
        // `ws-*`). Native CLI publication arrives over REST after that socket
        // is ready. Reusing the caller-supplied agent label here would replace
        // the socket's durable owner and make its next heartbeat look stale.
        // Update the same generation when it is already connected; standalone
        // REST registrations retain their authenticated header identity.
        let registration_edge_id = connected
            .as_ref()
            .and_then(|connection| connection.registry_edge_id.as_deref())
            .unwrap_or(requested_edge_id.as_str())
            .to_owned();
        let refresh = |rec: &astra_services::EdgeAgentRecord| {
            if let Some(connection) = connected.as_ref().filter(|connection| {
                connection.registry_id.as_deref() == Some(rec.registry_id.as_str())
                    && connection.materialization_id == rec.materialization_id
                    && connection.workspace_dir == rec.worktree_path
                    && connection.workspace_id == rec.workspace_id
            }) {
                state.edge_connection_pool.refresh_capabilities(
                    &user.user_id,
                    &rec.edge_agent_id,
                    connection,
                    rec.capabilities.clone(),
                );
            }
        };
        let materialized = body.materialization_id.is_some();
        let rec = if materialized {
            let capabilities = super::edge_ws_handler::validate_edge_capabilities(
                body.capabilities,
                &body.edge_agent_id,
                astra_runtime_env::ToolTransportKind::EdgeLedger,
            )
            .map_err(|error| error_response(StatusCode::BAD_REQUEST, error))?;
            let mut lease = state
                .execution
                .edge_registry_service
                .register_or_update_with_lease_and_materialization(
                    &user.user_id,
                    &body.edge_agent_id,
                    &registration_edge_id,
                    body.hostname.as_deref(),
                    body.worktree_path.as_deref(),
                    Some(capabilities),
                    None, // workspace_id not available via REST callback path
                    body.materialization_id.as_deref(),
                )
                .await
                .map_err(|e| error_response(StatusCode::SERVICE_UNAVAILABLE, e))?;
            // A discovery refresh can carry forward the proof of the existing
            // route for the same socket. Only the WebSocket establishes it.
            let has_attestation_route = if lease.claim_id.is_some() {
                lease.previous.as_ref().is_some_and(|previous| {
                    previous.edge_id == lease.current.edge_id
                        && previous.worktree_path == lease.current.worktree_path
                        && previous.materialization_id == lease.current.materialization_id
                        && previous.supports_work_attestation()
                })
            } else {
                connected.as_ref().is_some_and(|connection| {
                    connection.registry_edge_id.as_deref() == Some(lease.current.edge_id.as_str())
                        && connection.workspace_dir == lease.current.worktree_path
                        && connection.materialization_id == lease.current.materialization_id
                        && supports_work_attestation(connection.capabilities.as_ref())
                })
            };
            if has_attestation_route && let Some(capabilities) = lease.current.capabilities.as_mut()
            {
                capabilities["protocol_capabilities"][WORK_ATTESTATION_CAPABILITY] =
                    Value::Bool(true);
            }
            let finalized = state
                .execution
                .edge_registry_service
                .finalize_registration(&lease)
                .await
                .map_err(|e| error_response(StatusCode::SERVICE_UNAVAILABLE, e))?;
            if !finalized {
                return Err(error_response(
                    StatusCode::CONFLICT,
                    "edge registration was superseded before publication",
                ));
            }
            // Synchronize the local socket while the durable registration
            // claim still fences another node's competing publication.
            refresh(&lease.current);
            // REST registration has no long-lived socket publication phase. Move
            // the finalized generation into the published state before returning,
            // otherwise native execution lookup correctly excludes the setup-only
            // state even though the request supplied a valid materialization.
            let released = state
                .execution
                .edge_registry_service
                .release_registration(&lease)
                .await
                .map_err(|e| error_response(StatusCode::SERVICE_UNAVAILABLE, e))?;
            if lease.claim_id.is_some() && !released {
                return Err(error_response(
                    StatusCode::CONFLICT,
                    "edge registration was superseded before publication was released",
                ));
            }
            lease.current
        } else {
            state
                .execution
                .edge_registry_service
                .register_or_update(
                    &user.user_id,
                    &body.edge_agent_id,
                    &registration_edge_id,
                    body.hostname.as_deref(),
                    body.worktree_path.as_deref(),
                    body.capabilities,
                    None, // workspace_id not available via REST callback path
                )
                .await
                .map_err(|e| error_response(StatusCode::SERVICE_UNAVAILABLE, e))?
        };
        if !materialized {
            refresh(&rec);
        }
        Ok(Json(serde_json::json!({
            "ok": true,
            "registered": true,
            "record": rec,
        })))
    }
    .await;
    drop(registration_guard);
    result
}

pub(crate) async fn post_agents_edge_heartbeat_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<EdgeHeartbeatRequest>,
) -> Result<Json<EdgeHeartbeatResponse>, (StatusCode, Json<ErrorResponse>)> {
    let user = state.auth_service.current_user(&headers).await?;
    if body.edge_agent_id.trim().is_empty() {
        return Err(error_response(
            StatusCode::BAD_REQUEST,
            "edge_agent_id required",
        ));
    }
    let edge_id = edge_id_from_headers(&headers);
    state
        .execution
        .edge_registry_service
        .heartbeat(&user.user_id, &body.edge_agent_id, &edge_id, None)
        .await
        .map_err(|e| match e {
            astra_services::multi_agent::HeartbeatError::Superseded => error_response(
                StatusCode::CONFLICT,
                "edge connection superseded by newer registration",
            ),
            astra_services::multi_agent::HeartbeatError::StorageFailure(msg) => {
                error_response(StatusCode::SERVICE_UNAVAILABLE, msg)
            }
        })?;

    // ── Reconnection reconciliation ─────────────────────────────────
    // 1. Ack completed request IDs: remove them from the process-local
    //    delivery tracker. This is cleanup evidence only; it never grants
    //    authority to execute an invocation.
    //    Server-side scoping: each lookup key is "{user_id}:{request_id}",
    //    so the edge can only remove entries belonging to its authenticated
    //    user. Fabricated IDs for other users have no effect.
    let seen_ids: &[String] = if body.last_seen_request_ids.len() > MAX_LAST_SEEN_REQUEST_IDS {
        tracing::warn!(
            user_id = %user.user_id,
            edge_id = %edge_id,
            total = body.last_seen_request_ids.len(),
            limit = MAX_LAST_SEEN_REQUEST_IDS,
            "truncating last_seen_request_ids to server limit"
        );
        &body.last_seen_request_ids[..MAX_LAST_SEEN_REQUEST_IDS]
    } else {
        &body.last_seen_request_ids
    };
    if !seen_ids.is_empty() {
        state
            .edge_connection_pool
            .ack_completed_for_user(&user.user_id, seen_ids);
    }

    // 2. Report unresolved request identities without returning executable
    //    payloads. A request being pending proves neither that it was never
    //    executed nor that it is safe to retry. Re-execution is therefore
    //    forbidden until the Edge can reconcile a durable completed/unknown
    //    journal entry under the canonical invocation protocol.
    let unresolved_request_ids: Vec<String> = state
        .edge_connection_pool
        .get_pending_requests_for_user(&user.user_id)
        .into_iter()
        .map(|request| request.request_id)
        .collect();

    // Stale edge detection: warn if edge has pending tool requests with no progress.
    if body.pending_request_count > 0 {
        tracing::warn!(
            user_id = %user.user_id,
            edge_id = %edge_id,
            pending = body.pending_request_count,
            "edge heartbeat with active pending tool requests"
        );
    }

    if !unresolved_request_ids.is_empty() {
        tracing::error!(
            user_id = %user.user_id,
            edge_id = %edge_id,
            unresolved_request_ids = ?unresolved_request_ids,
            "edge heartbeat found unresolved invocations; automatic replay is disabled pending durable result reconciliation"
        );
    }

    Ok(Json(EdgeHeartbeatResponse {
        ok: true,
        user_id: user.user_id,
        edge_id,
        edge_agent_id: body.edge_agent_id,
        unresolved_request_ids,
        replay_policy: EdgeHeartbeatReplayPolicy::DurableResultReconciliationRequired,
        ack_request_ids: seen_ids.to_vec(),
    }))
}

#[cfg(test)]
mod edge_callback_insert_tests {
    //! Phase-R adversarial regression tests for the edge callback ledger
    //! insert helpers. These directly exercise [`insert_ledger_entry`] without
    //! the full HTTP stack and lock in tool-result callback idempotency.

    use super::{
        EdgeRegisterRequest, LedgerInsertError, append_approval_receipt_off_thread,
        insert_ledger_entry, post_approval_respond_authenticated_handler,
        post_approval_respond_handler, post_provider_interaction_respond_handler,
        post_tool_result_handler, post_user_prompt_respond_handler,
    };
    use crate::server::RequestTrace;
    use crate::server::hex_sha256;
    use crate::{AppState, HealthChecker, ServiceInfo};
    use astra_services::runs::{
        CancelRunRecord, ChatRequestData, ChatRunRecord, ChatStreamRecord, RunLifecycleService,
        RunListCursor, RunListRecord, RunStatusRecord,
    };
    use astra_services::{
        AuthLoginRequestData, AuthRefreshRequestData, AuthRegisterRequestData, AuthService,
        AuthTokenRecord, AuthUserRecord, EdgeDispatchIdentity, EdgeDispatchRow,
        EdgeDispatchService,
    };
    use astra_turn_core::edge_ledger::{
        LEDGER_MAX_ENTRIES, expect_ledger_entry, take_ledger_entry, tool_callback_key,
    };
    use async_trait::async_trait;
    use axum::{
        Json,
        body::Bytes,
        extract::{Extension, State},
        http::{HeaderMap, Method, StatusCode, Uri},
    };
    use serde_json::{Value, json};
    use sha2::{Digest, Sha256};
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    #[tokio::test(flavor = "current_thread")]
    async fn approval_journal_lock_wait_does_not_block_async_runtime() {
        use astra_services::session_journal::{JournalDirGuard, JournalEvent, JournalWriter};
        use fs2::FileExt;

        let tmp = tempfile::tempdir().unwrap();
        let _guard = JournalDirGuard::new(tmp.path());
        let writer = JournalWriter::for_user("u-approval", "sess-async-journal").unwrap();
        writer
            .append(&JournalEvent::session_start(
                Some("sess-async-journal"),
                Some("model"),
            ))
            .unwrap();
        let locked = std::fs::OpenOptions::new()
            .read(true)
            .append(true)
            .open(writer.path())
            .unwrap();
        FileExt::lock_exclusive(&locked).unwrap();

        let append = append_approval_receipt_off_thread(
            "u-approval",
            "sess-async-journal",
            Some(1),
            "req-async",
            "run-async",
            "bash",
            "standard",
            "allow",
            None,
        );
        tokio::pin!(append);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(25), &mut append)
                .await
                .is_err(),
            "the journal writer should still be waiting for the held file lock"
        );
        // The timer above can fire only if lock acquisition is not running on
        // this current-thread Tokio runtime.
        FileExt::unlock(&locked).unwrap();
        assert_eq!(
            tokio::time::timeout(std::time::Duration::from_secs(2), append)
                .await
                .expect("blocking worker should complete after unlock")
                .unwrap(),
            astra_services::session_journal::ApprovalDecisionAppendOutcome::Appended
        );
    }

    #[derive(Clone)]
    struct TestHealthChecker;

    #[async_trait]
    impl HealthChecker for TestHealthChecker {
        async fn database_healthy(&self) -> bool {
            true
        }
    }

    #[derive(Clone)]
    struct StaticAuthService;

    #[async_trait]
    impl AuthService for StaticAuthService {
        async fn register(
            &self,
            _request: AuthRegisterRequestData,
        ) -> Result<AuthUserRecord, (StatusCode, Json<crate::ErrorResponse>)> {
            unimplemented!("not used")
        }

        async fn login(
            &self,
            _request: AuthLoginRequestData,
        ) -> Result<AuthTokenRecord, (StatusCode, Json<crate::ErrorResponse>)> {
            unimplemented!("not used")
        }

        async fn refresh(
            &self,
            _request: AuthRefreshRequestData,
        ) -> Result<AuthTokenRecord, (StatusCode, Json<crate::ErrorResponse>)> {
            unimplemented!("not used")
        }

        async fn logout(
            &self,
            _request: AuthRefreshRequestData,
        ) -> Result<(), (StatusCode, Json<crate::ErrorResponse>)> {
            unimplemented!("not used")
        }

        async fn current_user(
            &self,
            _headers: &HeaderMap,
        ) -> Result<AuthUserRecord, (StatusCode, Json<crate::ErrorResponse>)> {
            Ok(AuthUserRecord {
                user_id: "u-approval".into(),
                username: "approval-user".into(),
                email: "approval@example.com".into(),
                display_name: None,
            })
        }
    }

    #[derive(Clone)]
    struct ProviderRequestOnlyAuthService {
        descriptor: Arc<Mutex<Option<astra_services::ProviderRequestDescriptor>>>,
        provider_id: String,
        provider_scope_id: String,
    }

    #[async_trait]
    impl AuthService for ProviderRequestOnlyAuthService {
        async fn register(
            &self,
            _request: AuthRegisterRequestData,
        ) -> Result<AuthUserRecord, (StatusCode, Json<crate::ErrorResponse>)> {
            unimplemented!("not used")
        }

        async fn login(
            &self,
            _request: AuthLoginRequestData,
        ) -> Result<AuthTokenRecord, (StatusCode, Json<crate::ErrorResponse>)> {
            unimplemented!("not used")
        }

        async fn refresh(
            &self,
            _request: AuthRefreshRequestData,
        ) -> Result<AuthTokenRecord, (StatusCode, Json<crate::ErrorResponse>)> {
            unimplemented!("not used")
        }

        async fn logout(
            &self,
            _request: AuthRefreshRequestData,
        ) -> Result<(), (StatusCode, Json<crate::ErrorResponse>)> {
            unimplemented!("not used")
        }

        async fn current_user(
            &self,
            _headers: &HeaderMap,
        ) -> Result<AuthUserRecord, (StatusCode, Json<crate::ErrorResponse>)> {
            panic!("provider interaction responses must use provider-request authentication")
        }

        async fn current_principal_for_request(
            &self,
            _headers: &HeaderMap,
            request: astra_services::ProviderRequestDescriptor,
        ) -> Result<crate::AuthPrincipal, (StatusCode, Json<crate::ErrorResponse>)> {
            *self.descriptor.lock().expect("descriptor lock") = Some(request);
            Ok(crate::AuthPrincipal {
                user: AuthUserRecord {
                    user_id: "u-approval".into(),
                    username: "approval-user".into(),
                    email: "approval@example.com".into(),
                    display_name: None,
                },
                session_id: None,
                execution_continuation: None,
                origin: astra_services::AuthPrincipalOrigin::ProviderAuthorizedRequest(
                    astra_services::AuthProviderAuthorizedRequestContext {
                        provider_id: self.provider_id.clone(),
                        external_subject: "approval-subject".into(),
                        provider_scope_id: self.provider_scope_id.clone(),
                        request_authorization_id: "approval-request".into(),
                        edge_agent_id: None,
                        runner_terminal: None,
                    },
                ),
            })
        }
    }

    #[derive(Clone)]
    struct ApprovalTargetRunLifecycle {
        run_id: String,
        session_id: String,
        owner: String,
        status: Arc<Mutex<String>>,
        waiting_for: Arc<Mutex<Option<String>>>,
        required: Arc<Mutex<HashMap<(String, String), serde_json::Value>>>,
        resolved: Arc<Mutex<HashMap<String, serde_json::Value>>>,
        queued: Arc<Mutex<HashMap<String, serde_json::Value>>>,
        force_queued: Arc<std::sync::atomic::AtomicBool>,
    }

    impl ApprovalTargetRunLifecycle {
        fn new(run_id: impl Into<String>, session_id: impl Into<String>) -> Self {
            Self {
                run_id: run_id.into(),
                session_id: session_id.into(),
                owner: "u-approval".into(),
                status: Arc::new(Mutex::new(astra_core::STATUS_WAITING.to_string())),
                waiting_for: Arc::new(Mutex::new(Some("tool_approval".to_string()))),
                required: Arc::new(Mutex::new(HashMap::new())),
                resolved: Arc::new(Mutex::new(HashMap::new())),
                queued: Arc::new(Mutex::new(HashMap::new())),
                force_queued: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            }
        }

        fn with_required(
            self,
            request_id: &str,
            event_type: &str,
            data: serde_json::Value,
        ) -> Self {
            self.required.lock().unwrap().insert(
                (request_id.to_string(), event_type.to_string()),
                json!({"event_type": event_type, "data": data}),
            );
            self
        }

        fn with_running_edge_wait(self) -> Self {
            *self.status.lock().unwrap() = astra_core::STATUS_RUNNING.to_string();
            *self.waiting_for.lock().unwrap() = None;
            self
        }

        fn with_queued_frontier(self) -> Self {
            self.force_queued
                .store(true, std::sync::atomic::Ordering::SeqCst);
            self
        }

        fn with_run_state(self, status: &str, waiting_for: Option<&str>) -> Self {
            *self.status.lock().unwrap() = status.to_string();
            *self.waiting_for.lock().unwrap() = waiting_for.map(ToString::to_string);
            self
        }

        fn with_resolved(self, request_id: &str, event_type: &str, data: Value) -> Self {
            self.resolved.lock().unwrap().insert(
                request_id.to_string(),
                json!({"event_type": event_type, "data": data}),
            );
            self
        }
    }

    #[async_trait]
    impl RunLifecycleService for ApprovalTargetRunLifecycle {
        async fn authorize_provider_run_scope(
            &self,
            user_id: String,
            run_id: String,
            owner: astra_services::runs::ProviderRunOwner,
            _requirement: astra_services::session_fork_coordinator::ProviderSessionScopeRequirement,
        ) -> Result<(), (StatusCode, Json<crate::ErrorResponse>)> {
            if user_id == "u-approval"
                && run_id == self.run_id
                && owner.provider_id == "moi"
                && owner.provider_scope_id == "workspace-a"
            {
                Ok(())
            } else {
                Err(astra_core::error_response_coded(
                    StatusCode::FORBIDDEN,
                    "Session is outside the authorized scope",
                    "session_fork_forbidden",
                ))
            }
        }

        async fn create_run(
            &self,
            _user_id: String,
            _request: ChatRequestData,
        ) -> Result<ChatRunRecord, (StatusCode, Json<crate::ErrorResponse>)> {
            unreachable!("approval callback only resolves an existing run")
        }

        async fn stream_chat(
            &self,
            _user_id: String,
            _request: ChatRequestData,
        ) -> Result<ChatStreamRecord, (StatusCode, Json<crate::ErrorResponse>)> {
            unreachable!("approval callback only resolves an existing run")
        }

        async fn get_run_status(
            &self,
            run_id: String,
            user_id: String,
        ) -> Result<RunStatusRecord, (StatusCode, Json<crate::ErrorResponse>)> {
            if run_id != self.run_id || user_id != self.owner {
                return Err(astra_core::error_response(
                    StatusCode::NOT_FOUND,
                    "Run not found",
                ));
            }
            Ok(RunStatusRecord {
                artifact_publication: None,
                explain_requested: false,
                root_run_id: Some(run_id.clone()),
                run_id,
                session_id: self.session_id.clone(),
                parent_run_id: None,
                depth: 0,
                status: self.status.lock().unwrap().clone(),
                waiting_for: self.waiting_for.lock().unwrap().clone(),
                events_count: 1,
                workspace: None,
                executor: None,
                transport: None,
                accounting: None,
            })
        }

        async fn get_run_interaction_event(
            &self,
            run_id: String,
            user_id: String,
            request_id: String,
            event_type: String,
        ) -> Result<Option<serde_json::Value>, (StatusCode, Json<crate::ErrorResponse>)> {
            if run_id != self.run_id || user_id != "u-approval" {
                return Err(astra_core::error_response(
                    StatusCode::NOT_FOUND,
                    "Run not found",
                ));
            }
            if event_type == "approval_resolved"
                && let Some(resolved) = self.resolved.lock().unwrap().get(&request_id).cloned()
            {
                return Ok(Some(resolved));
            }
            Ok(self
                .required
                .lock()
                .unwrap()
                .get(&(request_id, event_type))
                .cloned())
        }

        async fn resolve_run_interaction(
            &self,
            run_id: String,
            user_id: String,
            expected_session_id: String,
            request_id: String,
            kind: astra_services::runs::DurableRunInteractionKind,
            response_data: serde_json::Value,
        ) -> Result<
            astra_services::runs::DurableRunInteractionResolveOutcome,
            (StatusCode, Json<crate::ErrorResponse>),
        > {
            if run_id != self.run_id
                || user_id != "u-approval"
                || expected_session_id != self.session_id
            {
                return Err(astra_core::error_response(
                    StatusCode::NOT_FOUND,
                    "Run not found",
                ));
            }
            if !self
                .required
                .lock()
                .unwrap()
                .contains_key(&(request_id.clone(), kind.required_event_type().to_string()))
            {
                return Ok(
                    astra_services::runs::DurableRunInteractionResolveOutcome::MissingRequest,
                );
            }
            let mut resolved = self.resolved.lock().unwrap();
            if let Some(existing) = resolved.get(&request_id) {
                let mut durable_data = existing.get("data").cloned();
                if let Some(Value::Object(data)) = durable_data.as_mut() {
                    data.remove("_durable_resolution");
                }
                return Ok(if durable_data.as_ref() == Some(&response_data) {
                    match existing
                        .pointer("/data/_durable_resolution/disposition")
                        .and_then(Value::as_str)
                    {
                        Some("resumed") => {
                            astra_services::runs::DurableRunInteractionResolveOutcome::Idempotent(
                                existing.clone(),
                            )
                        }
                        Some("superseded") => astra_services::runs::DurableRunInteractionResolveOutcome::Superseded {
                            event: existing.clone(),
                            user_intent_event_index: existing
                                .pointer("/data/_durable_resolution/user_intent_event_index")
                                .and_then(Value::as_i64)
                                .unwrap_or(-1),
                        },
                        _ => astra_services::runs::DurableRunInteractionResolveOutcome::AuthorityLost {
                            event: existing.clone(),
                            reason: astra_services::runs::DurableRunInteractionAuthorityLoss::FrontierChanged,
                        },
                    }
                } else {
                    astra_services::runs::DurableRunInteractionResolveOutcome::Conflict(
                        existing.clone(),
                    )
                });
            }
            if self.force_queued.load(std::sync::atomic::Ordering::SeqCst) {
                let mut queued = self.queued.lock().unwrap();
                if let Some(existing) = queued.get(&request_id) {
                    return Ok(if existing.get("data") == Some(&response_data) {
                        astra_services::runs::DurableRunInteractionResolveOutcome::Queued(
                            existing.clone(),
                        )
                    } else {
                        astra_services::runs::DurableRunInteractionResolveOutcome::Conflict(
                            existing.clone(),
                        )
                    });
                }
                let event = json!({
                    "event_type": "approval_decision_queued",
                    "data": response_data,
                });
                queued.insert(request_id, event.clone());
                return Ok(
                    astra_services::runs::DurableRunInteractionResolveOutcome::Queued(event),
                );
            }
            if self.status.lock().unwrap().as_str() != astra_core::STATUS_WAITING
                || self.waiting_for.lock().unwrap().as_deref() != Some("tool_approval")
            {
                return Ok(
                    astra_services::runs::DurableRunInteractionResolveOutcome::NoLongerWaiting,
                );
            }
            let mut response_data = response_data;
            response_data["_durable_resolution"] = json!({
                "disposition": "resumed",
            });
            let event = json!({
                "event_type": kind.resolved_event_type(),
                "data": response_data,
            });
            resolved.insert(request_id, event.clone());
            *self.status.lock().unwrap() = astra_core::STATUS_RUNNING.to_string();
            *self.waiting_for.lock().unwrap() = None;
            Ok(astra_services::runs::DurableRunInteractionResolveOutcome::Resolved(event))
        }

        async fn stream_run(
            &self,
            _run_id: String,
            _user_id: String,
            _last_index: i64,
            _through_event_idx: i64,
        ) -> Result<
            astra_services::runs::DurableRunEventDelta,
            (StatusCode, Json<crate::ErrorResponse>),
        > {
            unreachable!("approval callback does not stream runs")
        }

        async fn cancel_run(
            &self,
            _run_id: String,
            _user_id: String,
        ) -> Result<CancelRunRecord, (StatusCode, Json<crate::ErrorResponse>)> {
            unreachable!("approval callback does not cancel runs")
        }

        async fn list_runs_cursor(
            &self,
            _user_id: String,
            _limit: u32,
            _cursor: Option<RunListCursor>,
        ) -> Result<RunListRecord, (StatusCode, Json<crate::ErrorResponse>)> {
            unreachable!("approval callback does not list runs")
        }
    }

    fn approval_callback_state(run_id: &str, session_id: &str) -> AppState {
        AppState::new(ServiceInfo::default(), Arc::new(TestHealthChecker))
            .with_auth_service(Arc::new(StaticAuthService))
            .with_run_lifecycle_service(Arc::new(ApprovalTargetRunLifecycle::new(
                run_id, session_id,
            )))
    }

    fn approval_callback_state_with_required(
        run_id: &str,
        session_id: &str,
        request_id: &str,
        event_type: &str,
        data: serde_json::Value,
    ) -> AppState {
        AppState::new(ServiceInfo::default(), Arc::new(TestHealthChecker))
            .with_auth_service(Arc::new(StaticAuthService))
            .with_run_lifecycle_service(Arc::new(
                ApprovalTargetRunLifecycle::new(run_id, session_id)
                    .with_required(request_id, event_type, data),
            ))
    }

    fn edge_approval_response(
        run_id: &str,
        session_id: &str,
        request_id: &str,
        decision: astra_thin_client::ApprovalDecision,
    ) -> astra_thin_client::ApprovalRespondRequest {
        astra_thin_client::ApprovalRespondRequest {
            request_id: request_id.to_string(),
            decision,
            reason: None,
            session_id: session_id.to_string(),
            run_id: run_id.to_string(),
            tool_name: Some("write_file".to_string()),
            approval_kind: Some(astra_thin_client::ApprovalKind::Standard),
        }
    }

    #[derive(Default)]
    struct RecordingEdgeDispatch {
        deliver_result: bool,
        delivered: Mutex<Vec<(String, String, String, String)>>,
        deliver_error: Option<fn() -> astra_services::multi_agent::EdgeDispatchDeliveryError>,
        first_delivery_gate: Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>,
        delivery_count: std::sync::atomic::AtomicUsize,
    }

    #[async_trait]
    impl EdgeDispatchService for RecordingEdgeDispatch {
        async fn poll_pending(
            &self,
            _user_id: &str,
            _edge_agent_id: &str,
        ) -> Result<Vec<EdgeDispatchRow>, String> {
            Ok(Vec::new())
        }

        async fn deliver_result(
            &self,
            identity: &EdgeDispatchIdentity,
            edge_agent_id: &str,
            result_json: &str,
        ) -> Result<bool, astra_services::multi_agent::EdgeDispatchDeliveryError> {
            if self
                .delivery_count
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                == 0
                && let Some((entered, resume)) = &self.first_delivery_gate
            {
                entered.notify_one();
                resume.notified().await;
            }
            if let Some(error) = self.deliver_error {
                return Err(error());
            }
            self.delivered.lock().unwrap().push((
                identity.user_id.clone(),
                identity.request_id.clone(),
                edge_agent_id.to_string(),
                result_json.to_string(),
            ));
            Ok(self.deliver_result)
        }

        async fn deliver_terminal_result(
            &self,
            identity: &EdgeDispatchIdentity,
            edge_agent_id: &str,
            result_json: &str,
        ) -> Result<bool, astra_services::multi_agent::EdgeDispatchDeliveryError> {
            self.deliver_result(identity, edge_agent_id, result_json)
                .await
        }

        async fn fail_dispatch(
            &self,
            _identity: &EdgeDispatchIdentity,
            _edge_agent_id: &str,
            _reason: &str,
        ) -> Result<bool, String> {
            Ok(false)
        }

        async fn wait_result(
            &self,
            _identity: &EdgeDispatchIdentity,
            _timeout: Option<std::time::Duration>,
        ) -> Result<Option<String>, String> {
            Ok(None)
        }

        async fn cleanup_stale(&self, _older_than: std::time::Duration) -> Result<u64, String> {
            Ok(0)
        }
    }

    #[test]
    fn edge_register_request_accepts_runtime_environment_advertisement() {
        let request: EdgeRegisterRequest = serde_json::from_value(json!({
            "edge_agent_id": "edge-a",
            "hostname": "host-a",
            "worktree_path": "/workspace/project",
            "capabilities": {
                "schema_version": 1,
                "binding": {
                    "workspace": {
                        "kind": "edge_workspace",
                        "cwd": "/workspace/project",
                        "authority": "read_write"
                    },
                    "executor": {
                        "kind": "edge_agent",
                        "executor_id": "edge-a"
                    },
                    "runtime": {
                        "provider": "host_process"
                    }
                }
            }
        }))
        .expect("edge register request");

        assert_eq!(request.edge_agent_id, "edge-a");
        assert_eq!(request.worktree_path.as_deref(), Some("/workspace/project"));
        assert_eq!(
            request.capabilities.as_ref().unwrap()["binding"]["runtime"]["provider"],
            "host_process"
        );
    }

    #[test]
    fn duplicate_tool_insert_different_payload_is_conflict() {
        let mut ledger: HashMap<String, serde_json::Value> = HashMap::new();
        let key = "u1:tool:r1".to_string();
        let first = json!({"body": {"output": "REAL"}});
        let second = json!({"body": {"output": "REPLAY"}});

        assert_eq!(
            insert_ledger_entry(&mut ledger, key.clone(), first.clone()),
            Ok(true)
        );

        let err = insert_ledger_entry(&mut ledger, key.clone(), second)
            .expect_err("different payload for same key must conflict");
        assert_eq!(err, LedgerInsertError::DuplicateKey);

        let stored = ledger.get(&key).expect("first insert still present");
        assert_eq!(stored, &first, "original value must not be overwritten");
    }

    /// HTTP idempotency: duplicate POST with *identical* payload must
    /// succeed (Ok(false)) so edge-agent retries don't hit 409 and the
    /// handler returns 200. Distinct from the different-payload case
    /// above which is a true conflict.
    #[test]
    fn duplicate_tool_insert_identical_payload_is_idempotent_replay() {
        let mut ledger: HashMap<String, serde_json::Value> = HashMap::new();
        let key = "u1:tool:r1".to_string();
        let value = json!({"body": {"output": "REAL"}});

        assert_eq!(
            insert_ledger_entry(&mut ledger, key.clone(), value.clone()),
            Ok(true)
        );
        assert_eq!(
            insert_ledger_entry(&mut ledger, key.clone(), value.clone()),
            Ok(false),
            "identical-payload replay must be a no-op idempotent success"
        );
        assert_eq!(ledger.get(&key), Some(&value));
        assert_eq!(ledger.len(), 1);
    }

    #[test]
    fn distinct_keys_still_insert_normally() {
        let mut ledger: HashMap<String, serde_json::Value> = HashMap::new();
        for i in 0..10 {
            let key = format!("u1:tool:r{i}");
            insert_ledger_entry(&mut ledger, key, json!({"i": i})).unwrap();
        }
        assert_eq!(ledger.len(), 10);
    }

    #[test]
    fn capacity_exceeded_reported_distinctly_from_duplicate() {
        let mut ledger: HashMap<String, serde_json::Value> = HashMap::new();
        for i in 0..LEDGER_MAX_ENTRIES {
            ledger.insert(format!("u:tool:k{i}"), json!(i));
        }
        assert_eq!(ledger.len(), LEDGER_MAX_ENTRIES);

        let err = insert_ledger_entry(&mut ledger, "u:tool:new".into(), json!("nope"))
            .expect_err("full ledger should reject new key");
        assert_eq!(err, LedgerInsertError::CapacityExceeded);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn approval_handler_resolves_shared_state_without_local_ledger_capacity() {
        let state = approval_callback_state_with_required(
            "run-approval",
            "sess-approval",
            "req-approval",
            "approval_required",
            json!({
                "request_id": "req-approval",
                "tool": "write_file",
                "approval_kind": "explicit",
                "delivery": "durable",
            }),
        );
        {
            let mut ledger = state.edge_callback_ledger.lock().await;
            for i in 0..LEDGER_MAX_ENTRIES {
                ledger.insert(format!("u-approval:tool:filled-{i}"), json!({"i": i}));
            }
        }

        let response = post_approval_respond_handler(
            Extension(RequestTrace {
                request_id: "trace-approval".into(),
            }),
            State(state.clone()),
            HeaderMap::new(),
            Json(astra_thin_client::ApprovalRespondRequest {
                request_id: "req-approval".into(),
                decision: astra_thin_client::ApprovalDecision::Allow,
                reason: Some("approved in another pod".into()),
                session_id: "sess-approval".into(),
                run_id: "run-approval".into(),
                tool_name: Some("write_file".into()),
                approval_kind: Some(astra_thin_client::ApprovalKind::Explicit),
            }),
        )
        .await
        .expect("durable approval response should not fail when local ledger is full");

        assert_eq!(response.0["ok"], true);
        assert_eq!(response.0["durable"], true);

        let replay = post_approval_respond_handler(
            Extension(RequestTrace {
                request_id: "trace-approval-replay".into(),
            }),
            State(state.clone()),
            HeaderMap::new(),
            Json(astra_thin_client::ApprovalRespondRequest {
                request_id: "req-approval".into(),
                decision: astra_thin_client::ApprovalDecision::Allow,
                reason: Some("approved in another pod".into()),
                session_id: "sess-approval".into(),
                run_id: "run-approval".into(),
                tool_name: Some("write_file".into()),
                approval_kind: Some(astra_thin_client::ApprovalKind::Explicit),
            }),
        )
        .await
        .expect("identical durable approval retry must remain idempotent");
        assert_eq!(replay.0["durable"], true);
        assert!(replay.0.get("ledger_enqueued").is_none());

        let ledger = state.edge_callback_ledger.lock().await;
        assert_eq!(ledger.len(), LEDGER_MAX_ENTRIES);
        assert!(
            ledger.keys().all(|key| !key.contains("req-approval")),
            "durable interactions must not depend on the process-local tool-result ledger"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn edge_approval_uses_durable_identity_before_waking_local_waiter() {
        let journal_dir = tempfile::tempdir().unwrap();
        let _journal_guard =
            astra_services::session_journal::JournalDirGuard::new(journal_dir.path());
        let lifecycle = Arc::new(
            ApprovalTargetRunLifecycle::new("run-edge-approval", "sess-edge-approval")
                .with_required(
                    "req-edge-approval",
                    "approval_required",
                    json!({
                    "request_id": "req-edge-approval",
                    "tool": "write_file",
                    "approval_kind": "standard",
                    "delivery": "edge_ledger",
                        }),
                ),
        );
        let state = AppState::new(ServiceInfo::default(), Arc::new(TestHealthChecker))
            .with_auth_service(Arc::new(StaticAuthService))
            .with_run_lifecycle_service(lifecycle.clone());

        let response = post_approval_respond_handler(
            Extension(RequestTrace {
                request_id: "trace-edge-approval".into(),
            }),
            State(state.clone()),
            HeaderMap::new(),
            Json(astra_thin_client::ApprovalRespondRequest {
                request_id: "req-edge-approval".into(),
                decision: astra_thin_client::ApprovalDecision::Allow,
                reason: None,
                session_id: "sess-edge-approval".into(),
                run_id: "run-edge-approval".into(),
                tool_name: Some("write_file".into()),
                approval_kind: Some(astra_thin_client::ApprovalKind::Standard),
            }),
        )
        .await
        .expect("canonical edge approval should be delivered");

        assert_eq!(response.0["durable"], true);
        assert_eq!(response.0["ledger_enqueued"], true);
        let key = astra_turn_core::edge_ledger::approval_callback_key(
            "u-approval",
            "sess-edge-approval",
            "run-edge-approval",
            "req-edge-approval",
        );
        assert!(state.edge_callback_ledger.lock().await.contains_key(&key));
        let decision = astra_services::session_journal::find_latest_approval_decision_for_user_run(
            "u-approval",
            "sess-edge-approval",
            "req-edge-approval",
            "run-edge-approval",
        )
        .unwrap()
        .expect("edge approval decision must survive local-ledger loss");
        assert!(
            astra_services::session_journal::find_latest_approval_decision_for_run(
                "sess-edge-approval",
                "req-edge-approval",
                "run-edge-approval",
            )
            .unwrap()
            .is_none(),
            "authenticated approval receipts must not leak into the local owner partition"
        );
        assert_eq!(decision.decision, "allow");
        assert_eq!(decision.tool_name.as_deref(), Some("write_file"));

        // Model the exact lost-ack race: the waiter consumed the callback and
        // the run reached a terminal state before the edge retried the same
        // HTTP request. The durable receipt, not run status, owns idempotency.
        state.edge_callback_ledger.lock().await.remove(&key);
        let running_replay = post_approval_respond_handler(
            Extension(RequestTrace {
                request_id: "trace-edge-approval-running-retry".into(),
            }),
            State(state.clone()),
            HeaderMap::new(),
            Json(astra_thin_client::ApprovalRespondRequest {
                request_id: "req-edge-approval".into(),
                decision: astra_thin_client::ApprovalDecision::Allow,
                reason: None,
                session_id: "sess-edge-approval".into(),
                run_id: "run-edge-approval".into(),
                tool_name: Some("write_file".into()),
                approval_kind: Some(astra_thin_client::ApprovalKind::Standard),
            }),
        )
        .await
        .expect("identical running retry must use the durable receipt");
        assert_eq!(running_replay.0["idempotent_replay"], true);
        assert_eq!(running_replay.0["ledger_enqueued"], false);
        assert!(!state.edge_callback_ledger.lock().await.contains_key(&key));

        *lifecycle.status.lock().unwrap() = "completed".to_string();
        let replay = post_approval_respond_handler(
            Extension(RequestTrace {
                request_id: "trace-edge-approval-retry".into(),
            }),
            State(state.clone()),
            HeaderMap::new(),
            Json(astra_thin_client::ApprovalRespondRequest {
                request_id: "req-edge-approval".into(),
                decision: astra_thin_client::ApprovalDecision::Allow,
                reason: None,
                session_id: "sess-edge-approval".into(),
                run_id: "run-edge-approval".into(),
                tool_name: Some("write_file".into()),
                approval_kind: Some(astra_thin_client::ApprovalKind::Standard),
            }),
        )
        .await
        .expect("identical retry must survive terminal run transition");
        assert_eq!(replay.0["idempotent_replay"], true);
        assert_eq!(replay.0["ledger_enqueued"], false);
        assert!(!state.edge_callback_ledger.lock().await.contains_key(&key));

        let conflict = post_approval_respond_handler(
            Extension(RequestTrace {
                request_id: "trace-edge-approval-conflict".into(),
            }),
            State(state.clone()),
            HeaderMap::new(),
            Json(astra_thin_client::ApprovalRespondRequest {
                request_id: "req-edge-approval".into(),
                decision: astra_thin_client::ApprovalDecision::Deny,
                reason: None,
                session_id: "sess-edge-approval".into(),
                run_id: "run-edge-approval".into(),
                tool_name: Some("write_file".into()),
                approval_kind: Some(astra_thin_client::ApprovalKind::Standard),
            }),
        )
        .await
        .expect_err("divergent terminal retry must remain a conflict");
        assert_eq!(conflict.0, StatusCode::CONFLICT);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn edge_approval_shared_resolution_crosses_app_state_and_local_journal_boundaries() {
        let callback_journal = tempfile::tempdir().unwrap();
        let owner_journal = tempfile::tempdir().unwrap();
        let lifecycle = Arc::new(
            ApprovalTargetRunLifecycle::new("run-edge-cross-pod", "sess-edge-cross-pod")
                .with_required(
                    "req-edge-cross-pod",
                    "approval_required",
                    json!({
                        "request_id": "req-edge-cross-pod",
                        "tool": "write_file",
                        "approval_kind": "standard",
                        "delivery": "edge_ledger",
                    }),
                ),
        );
        let callback_pod = AppState::new(ServiceInfo::default(), Arc::new(TestHealthChecker))
            .with_auth_service(Arc::new(StaticAuthService))
            .with_run_lifecycle_service(lifecycle.clone());
        let owner_pod = AppState::new(ServiceInfo::default(), Arc::new(TestHealthChecker))
            .with_auth_service(Arc::new(StaticAuthService))
            .with_run_lifecycle_service(lifecycle.clone());

        let response = {
            let _callback_journal_guard =
                astra_services::session_journal::JournalDirGuard::new(callback_journal.path());
            post_approval_respond_handler(
                Extension(RequestTrace {
                    request_id: "trace-edge-cross-pod".into(),
                }),
                State(callback_pod.clone()),
                HeaderMap::new(),
                Json(edge_approval_response(
                    "run-edge-cross-pod",
                    "sess-edge-cross-pod",
                    "req-edge-cross-pod",
                    astra_thin_client::ApprovalDecision::Allow,
                )),
            )
            .await
            .expect("callback pod must commit shared approval resolution")
        };
        assert_eq!(response.0["durable"], true);
        assert!(
            callback_pod.edge_callback_ledger.lock().await.len() == 1,
            "callback pod may retain a low-latency projection"
        );
        assert!(
            owner_pod.edge_callback_ledger.lock().await.is_empty(),
            "the owner pod must not depend on another process's ledger"
        );

        let shared = lifecycle
            .get_run_interaction_event(
                "run-edge-cross-pod".to_string(),
                "u-approval".to_string(),
                "req-edge-cross-pod".to_string(),
                "approval_resolved".to_string(),
            )
            .await
            .unwrap()
            .expect("shared lifecycle must expose the exact resolution to the owner pod");
        assert_eq!(shared.pointer("/data/decision"), Some(&json!("allow")));
        assert_eq!(
            lifecycle.status.lock().unwrap().as_str(),
            astra_core::STATUS_RUNNING
        );

        let _owner_journal_guard =
            astra_services::session_journal::JournalDirGuard::new(owner_journal.path());
        assert!(
            astra_services::session_journal::find_latest_approval_decision_for_user_run(
                "u-approval",
                "sess-edge-cross-pod",
                "req-edge-cross-pod",
                "run-edge-cross-pod",
            )
            .unwrap()
            .is_none(),
            "shared resolution must remain sufficient when the owner has a different local journal"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn edge_approval_pre_frontier_returns_stable_queued_success_without_local_delivery() {
        let journal_dir = tempfile::tempdir().unwrap();
        let _journal_guard =
            astra_services::session_journal::JournalDirGuard::new(journal_dir.path());
        let lifecycle = Arc::new(
            ApprovalTargetRunLifecycle::new("run-edge-queued", "sess-edge-queued")
                .with_required(
                    "req-edge-queued",
                    "approval_required",
                    json!({
                        "request_id": "req-edge-queued",
                        "tool": "write_file",
                        "approval_kind": "standard",
                        "delivery": "edge_ledger",
                    }),
                )
                .with_queued_frontier(),
        );
        let first_state = AppState::new(ServiceInfo::default(), Arc::new(TestHealthChecker))
            .with_auth_service(Arc::new(StaticAuthService))
            .with_run_lifecycle_service(lifecycle.clone());
        let restarted_state = AppState::new(ServiceInfo::default(), Arc::new(TestHealthChecker))
            .with_auth_service(Arc::new(StaticAuthService))
            .with_run_lifecycle_service(lifecycle.clone());

        for (trace_id, state) in [
            ("trace-edge-queued-first", first_state.clone()),
            ("trace-edge-queued-restart", restarted_state.clone()),
        ] {
            let response = post_approval_respond_handler(
                Extension(RequestTrace {
                    request_id: trace_id.to_string(),
                }),
                State(state.clone()),
                HeaderMap::new(),
                Json(edge_approval_response(
                    "run-edge-queued",
                    "sess-edge-queued",
                    "req-edge-queued",
                    astra_thin_client::ApprovalDecision::Allow,
                )),
            )
            .await
            .expect("pre-frontier callback must return durable queued success");
            assert_eq!(response.0["ok"], true);
            assert_eq!(response.0["queued"], true);
            assert_eq!(response.0["ledger_enqueued"], false);
            assert!(state.edge_callback_ledger.lock().await.is_empty());
        }
        assert_eq!(lifecycle.queued.lock().unwrap().len(), 1);
        assert!(lifecycle.resolved.lock().unwrap().is_empty());
        assert!(
            astra_services::session_journal::find_latest_approval_decision_for_user_run(
                "u-approval",
                "sess-edge-queued",
                "req-edge-queued",
                "run-edge-queued",
            )
            .unwrap()
            .is_none(),
            "queued approval must not enter the executable local journal lane"
        );

        let conflict = post_approval_respond_handler(
            Extension(RequestTrace {
                request_id: "trace-edge-queued-conflict".to_string(),
            }),
            State(restarted_state),
            HeaderMap::new(),
            Json(edge_approval_response(
                "run-edge-queued",
                "sess-edge-queued",
                "req-edge-queued",
                astra_thin_client::ApprovalDecision::Deny,
            )),
        )
        .await
        .expect_err("divergent queued callback must remain a conflict after restart");
        assert_eq!(conflict.0, StatusCode::CONFLICT);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn approval_nonresuming_outcomes_remain_coded_conflicts_across_retry_and_restart() {
        let journal_dir = tempfile::tempdir().unwrap();
        let _journal_guard =
            astra_services::session_journal::JournalDirGuard::new(journal_dir.path());
        for delivery in ["edge_ledger", "durable"] {
            for (disposition, code) in [
                (
                    "authority_lost",
                    astra_thin_client::RUN_INTERACTION_AUTHORITY_LOST_CODE,
                ),
                (
                    "superseded",
                    astra_thin_client::RUN_INTERACTION_SUPERSEDED_CODE,
                ),
            ] {
                let lifecycle = Arc::new(
                    ApprovalTargetRunLifecycle::new(
                        "run-edge-authority-lost",
                        "sess-edge-authority-lost",
                    )
                    .with_required(
                        "req-edge-authority-lost",
                        "approval_required",
                        json!({
                            "request_id": "req-edge-authority-lost",
                            "tool": "write_file",
                            "approval_kind": "standard",
                            "delivery": delivery,
                        }),
                    )
                    .with_resolved(
                        "req-edge-authority-lost",
                        "approval_resolved",
                        json!({
                            "request_id": "req-edge-authority-lost",
                            "outcome": "approved",
                            "decision": "allow",
                            "reason": null,
                            "tool": "write_file",
                            "approval_kind": "standard",
                            "_durable_resolution": {
                                "disposition": disposition,
                                "user_intent_event_index": 42,
                                "authority_loss": {"kind": "frontier_changed"},
                            }
                        }),
                    ),
                );
                let first_state =
                    AppState::new(ServiceInfo::default(), Arc::new(TestHealthChecker))
                        .with_auth_service(Arc::new(StaticAuthService))
                        .with_run_lifecycle_service(lifecycle.clone());
                let restarted_state =
                    AppState::new(ServiceInfo::default(), Arc::new(TestHealthChecker))
                        .with_auth_service(Arc::new(StaticAuthService))
                        .with_run_lifecycle_service(lifecycle);

                for (trace_id, state) in [
                    ("trace-edge-authority-lost-first", first_state),
                    ("trace-edge-authority-lost-restart", restarted_state),
                ] {
                    let error = post_approval_respond_handler(
                        Extension(RequestTrace {
                            request_id: trace_id.to_string(),
                        }),
                        State(state.clone()),
                        HeaderMap::new(),
                        Json(edge_approval_response(
                            "run-edge-authority-lost",
                            "sess-edge-authority-lost",
                            "req-edge-authority-lost",
                            astra_thin_client::ApprovalDecision::Allow,
                        )),
                    )
                    .await
                    .expect_err("a nonresuming allow must never become an idempotent success");
                    assert_eq!(error.0, StatusCode::CONFLICT);
                    assert_eq!(error.1.0.error_code.as_deref(), Some(code));
                    assert!(
                        error.1.0.metadata.is_none(),
                        "not a recorded-decision acknowledgement"
                    );
                    assert!(state.edge_callback_ledger.lock().await.is_empty());
                }
            }
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn edge_queued_denial_terminalized_without_resume_is_not_http_success() {
        let lifecycle = Arc::new(
            ApprovalTargetRunLifecycle::new(
                "run-edge-queued-deny-lost",
                "sess-edge-queued-deny-lost",
            )
            .with_required(
                "req-edge-queued-deny-lost",
                "approval_required",
                json!({
                    "request_id": "req-edge-queued-deny-lost",
                    "tool": "write_file",
                    "approval_kind": "standard",
                    "delivery": "edge_ledger",
                }),
            )
            .with_resolved(
                "req-edge-queued-deny-lost",
                "approval_resolved",
                json!({
                    "request_id": "req-edge-queued-deny-lost",
                    "outcome": "denied",
                    "decision": "deny",
                    "reason": null,
                    "tool": "write_file",
                    "approval_kind": "standard",
                    "_durable_resolution": {
                        "disposition": "authority_lost",
                        "authority_loss": {"kind": "owner_generation_mismatch"},
                    }
                }),
            ),
        );
        let state = AppState::new(ServiceInfo::default(), Arc::new(TestHealthChecker))
            .with_auth_service(Arc::new(StaticAuthService))
            .with_run_lifecycle_service(lifecycle);
        let error = post_approval_respond_handler(
            Extension(RequestTrace {
                request_id: "trace-edge-queued-deny-lost".to_string(),
            }),
            State(state.clone()),
            HeaderMap::new(),
            Json(edge_approval_response(
                "run-edge-queued-deny-lost",
                "sess-edge-queued-deny-lost",
                "req-edge-queued-deny-lost",
                astra_thin_client::ApprovalDecision::Deny,
            )),
        )
        .await
        .expect_err("authority-lost queued denial must not be accepted as user authority");
        assert_eq!(error.0, StatusCode::CONFLICT);
        assert!(state.edge_callback_ledger.lock().await.is_empty());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn edge_approval_without_receipt_requires_exact_active_durable_wait() {
        let journal_dir = tempfile::tempdir().unwrap();
        let _journal_guard =
            astra_services::session_journal::JournalDirGuard::new(journal_dir.path());
        let lifecycle = Arc::new(
            ApprovalTargetRunLifecycle::new("run-edge-inactive", "sess-edge-inactive")
                .with_required(
                    "req-edge-running",
                    "approval_required",
                    json!({
                        "request_id": "req-edge-running",
                        "tool": "write_file",
                        "approval_kind": "standard",
                        "delivery": "edge_ledger",
                    }),
                )
                .with_required(
                    "req-edge-terminal",
                    "approval_required",
                    json!({
                        "request_id": "req-edge-terminal",
                        "tool": "write_file",
                        "approval_kind": "standard",
                        "delivery": "edge_ledger",
                    }),
                )
                .with_required(
                    "req-edge-wrong-wait",
                    "approval_required",
                    json!({
                        "request_id": "req-edge-wrong-wait",
                        "tool": "write_file",
                        "approval_kind": "standard",
                        "delivery": "edge_ledger",
                    }),
                )
                .with_run_state(astra_core::STATUS_RUNNING, None),
        );
        let state = AppState::new(ServiceInfo::default(), Arc::new(TestHealthChecker))
            .with_auth_service(Arc::new(StaticAuthService))
            .with_run_lifecycle_service(lifecycle.clone());

        let running = post_approval_respond_handler(
            Extension(RequestTrace {
                request_id: "trace-edge-running-no-receipt".into(),
            }),
            State(state.clone()),
            HeaderMap::new(),
            Json(edge_approval_response(
                "run-edge-inactive",
                "sess-edge-inactive",
                "req-edge-running",
                astra_thin_client::ApprovalDecision::Allow,
            )),
        )
        .await
        .expect_err("a running run without a receipt is not fresh callback authority");
        assert_eq!(running.0, StatusCode::CONFLICT);

        *lifecycle.status.lock().unwrap() = "completed".to_string();
        let terminal = post_approval_respond_handler(
            Extension(RequestTrace {
                request_id: "trace-edge-terminal-no-receipt".into(),
            }),
            State(state.clone()),
            HeaderMap::new(),
            Json(edge_approval_response(
                "run-edge-inactive",
                "sess-edge-inactive",
                "req-edge-terminal",
                astra_thin_client::ApprovalDecision::Allow,
            )),
        )
        .await
        .expect_err("a terminal run without a receipt must remain fail-closed");
        assert_eq!(terminal.0, StatusCode::CONFLICT);

        *lifecycle.status.lock().unwrap() = astra_core::STATUS_WAITING.to_string();
        *lifecycle.waiting_for.lock().unwrap() = Some("user_input".to_string());
        let wrong_wait = post_approval_respond_handler(
            Extension(RequestTrace {
                request_id: "trace-edge-wrong-wait".into(),
            }),
            State(state.clone()),
            HeaderMap::new(),
            Json(edge_approval_response(
                "run-edge-inactive",
                "sess-edge-inactive",
                "req-edge-wrong-wait",
                astra_thin_client::ApprovalDecision::Allow,
            )),
        )
        .await
        .expect_err("another wait kind must not authorize an approval callback");
        assert_eq!(wrong_wait.0, StatusCode::CONFLICT);
        assert!(state.edge_callback_ledger.lock().await.is_empty());
        for request_id in [
            "req-edge-running",
            "req-edge-terminal",
            "req-edge-wrong-wait",
        ] {
            assert!(
                astra_services::session_journal::find_latest_approval_decision_for_user_run(
                    "u-approval",
                    "sess-edge-inactive",
                    request_id,
                    "run-edge-inactive",
                )
                .unwrap()
                .is_none(),
                "inactive callback must not create a durable receipt"
            );
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn edge_approval_shared_resolution_is_ack_replay_without_local_receipt() {
        let journal_dir = tempfile::tempdir().unwrap();
        let _journal_guard =
            astra_services::session_journal::JournalDirGuard::new(journal_dir.path());
        let lifecycle = ApprovalTargetRunLifecycle::new(
            "run-edge-resolved-no-receipt",
            "sess-edge-resolved-no-receipt",
        )
        .with_required(
            "req-edge-resolved-no-receipt",
            "approval_required",
            json!({
                "request_id": "req-edge-resolved-no-receipt",
                "tool": "write_file",
                "approval_kind": "standard",
                "delivery": "edge_ledger",
            }),
        )
        .with_resolved(
            "req-edge-resolved-no-receipt",
            "approval_resolved",
            json!({
                "request_id": "req-edge-resolved-no-receipt",
                "outcome": "approved",
                "decision": "allow",
                "reason": null,
                "tool": "write_file",
                "approval_kind": "standard",
                "_durable_resolution": {
                    "disposition": "resumed",
                },
            }),
        )
        .with_run_state("completed", None);
        let state = AppState::new(ServiceInfo::default(), Arc::new(TestHealthChecker))
            .with_auth_service(Arc::new(StaticAuthService))
            .with_run_lifecycle_service(Arc::new(lifecycle));

        let replay = post_approval_respond_handler(
            Extension(RequestTrace {
                request_id: "trace-edge-resolved-no-receipt".into(),
            }),
            State(state.clone()),
            HeaderMap::new(),
            Json(edge_approval_response(
                "run-edge-resolved-no-receipt",
                "sess-edge-resolved-no-receipt",
                "req-edge-resolved-no-receipt",
                astra_thin_client::ApprovalDecision::Allow,
            )),
        )
        .await
        .expect("shared resolution must make an exact ACK retry pod-independent");

        assert_eq!(replay.0["idempotent_replay"], true);
        assert_eq!(replay.0["ledger_enqueued"], false);
        assert!(state.edge_callback_ledger.lock().await.is_empty());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn concurrent_identical_edge_approval_callbacks_commit_once() {
        let journal_dir = tempfile::tempdir().unwrap();
        let _journal_guard =
            astra_services::session_journal::JournalDirGuard::new(journal_dir.path());
        let lifecycle =
            ApprovalTargetRunLifecycle::new("run-edge-concurrent", "sess-edge-concurrent")
                .with_required(
                    "req-edge-concurrent",
                    "approval_required",
                    json!({
                        "request_id": "req-edge-concurrent",
                        "tool": "write_file",
                        "approval_kind": "standard",
                        "delivery": "edge_ledger",
                    }),
                );
        let state = AppState::new(ServiceInfo::default(), Arc::new(TestHealthChecker))
            .with_auth_service(Arc::new(StaticAuthService))
            .with_run_lifecycle_service(Arc::new(lifecycle));
        let callback = edge_approval_response(
            "run-edge-concurrent",
            "sess-edge-concurrent",
            "req-edge-concurrent",
            astra_thin_client::ApprovalDecision::Allow,
        );

        let first = post_approval_respond_handler(
            Extension(RequestTrace {
                request_id: "trace-edge-concurrent-1".into(),
            }),
            State(state.clone()),
            HeaderMap::new(),
            Json(callback.clone()),
        );
        let second = post_approval_respond_handler(
            Extension(RequestTrace {
                request_id: "trace-edge-concurrent-2".into(),
            }),
            State(state.clone()),
            HeaderMap::new(),
            Json(callback),
        );
        let (first, second) = tokio::join!(first, second);
        let first = first.expect("first identical callback must succeed");
        let second = second.expect("concurrent identical retry must succeed");
        assert_eq!(first.0["ok"], true);
        assert_eq!(second.0["ok"], true);
        assert_eq!(
            [
                first.0["ledger_enqueued"].as_bool(),
                second.0["ledger_enqueued"].as_bool()
            ]
            .into_iter()
            .filter(|enqueued| *enqueued == Some(true))
            .count(),
            1,
            "exactly one concurrent callback may enqueue the live delivery"
        );
        assert_eq!(state.edge_callback_ledger.lock().await.len(), 1);
        assert!(
            astra_services::session_journal::find_latest_approval_decision_for_user_run(
                "u-approval",
                "sess-edge-concurrent",
                "req-edge-concurrent",
                "run-edge-concurrent",
            )
            .unwrap()
            .is_some()
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn user_prompt_handler_validates_canonical_request_and_survives_full_ledger() {
        let state = approval_callback_state_with_required(
            "run-user-prompt",
            "sess-user-prompt",
            "req-user-prompt",
            "ask_user_prompted",
            json!({
                "request_id": "req-user-prompt",
                "prompt": {
                    "context": null,
                    "questions": [{
                        "header": "Scope",
                        "question": "Continue?",
                        "options": [
                            {"label": "yes", "description": null, "preview": null},
                            {"label": "no", "description": null, "preview": null}
                        ],
                        "multi_select": false,
                        "allow_freeform": false
                    }],
                    "timeout_ms": null
                }
            }),
        );
        {
            let mut ledger = state.edge_callback_ledger.lock().await;
            for i in 0..LEDGER_MAX_ENTRIES {
                ledger.insert(format!("u-approval:tool:filled-{i}"), json!({"i": i}));
            }
        }

        let response = post_user_prompt_respond_handler(
            Extension(RequestTrace {
                request_id: "trace-user-prompt".into(),
            }),
            State(state.clone()),
            HeaderMap::new(),
            Json(astra_thin_client::UserPromptRespondRequest {
                request_id: "req-user-prompt".into(),
                session_id: "sess-user-prompt".into(),
                run_id: "run-user-prompt".into(),
                cancelled: false,
                answers: Some(json!({
                    "answers": [{
                        "question": "Continue?",
                        "answers": [" yes "],
                        "multi_select": false,
                        "annotation": null
                    }]
                })),
            }),
        )
        .await
        .expect("durable user prompt callback should not require local ledger capacity");
        assert_eq!(response.0["ok"], true);
        assert_eq!(response.0["durable"], true);

        let conflict = post_user_prompt_respond_handler(
            Extension(RequestTrace {
                request_id: "trace-user-prompt-late".into(),
            }),
            State(state.clone()),
            HeaderMap::new(),
            Json(astra_thin_client::UserPromptRespondRequest {
                request_id: "req-user-prompt".into(),
                session_id: "sess-user-prompt".into(),
                run_id: "run-user-prompt".into(),
                cancelled: true,
                answers: None,
            }),
        )
        .await
        .expect_err("late conflicting answer must not overwrite the durable response");
        assert_eq!(conflict.0, StatusCode::CONFLICT);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn provider_interaction_handler_resolves_only_the_matching_durable_request() {
        let descriptor = Arc::new(Mutex::new(None));
        let state = approval_callback_state_with_required(
            "run-provider-interaction",
            "sess-provider-interaction",
            "req-provider-interaction",
            "provider_interaction_required",
            json!({
                "request_id": "req-provider-interaction",
                "session_id": "sess-provider-interaction",
                "provider_run_owner": {
                    "provider_id": "moi",
                    "provider_scope_id": "workspace-a"
                },
                "interaction": {
                    "request_id": "req-provider-interaction",
                    "payload": {
                        "type": "provider.opaque.select",
                        "options": [{"id": "opaque-1"}]
                    },
                    "timeout_ms": 60_000
                }
            }),
        )
        .with_auth_service(Arc::new(ProviderRequestOnlyAuthService {
            descriptor: Arc::clone(&descriptor),
            provider_id: "moi".into(),
            provider_scope_id: "workspace-a".into(),
        }));

        let response_body =
            serde_json::to_vec(&astra_thin_client::ProviderInteractionRespondRequest {
                request_id: "req-provider-interaction".into(),
                session_id: "sess-provider-interaction".into(),
                run_id: "run-provider-interaction".into(),
                cancelled: false,
                payload: Some(json!({"selected": "opaque-1"})),
            })
            .expect("encode provider interaction response");

        let wrong_scope = post_provider_interaction_respond_handler(
            Extension(RequestTrace {
                request_id: "trace-provider-interaction-wrong-scope".into(),
            }),
            State(
                state
                    .clone()
                    .with_auth_service(Arc::new(ProviderRequestOnlyAuthService {
                        descriptor: Arc::clone(&descriptor),
                        provider_id: "moi".into(),
                        provider_scope_id: "workspace-b".into(),
                    })),
            ),
            Method::POST,
            Uri::from_static(astra_thin_client::paths::PROVIDER_INTERACTION_RESPOND),
            HeaderMap::new(),
            Bytes::from(response_body.clone()),
        )
        .await
        .expect_err("a different provider scope must not resolve this interaction");
        assert_eq!(wrong_scope.0, StatusCode::FORBIDDEN);

        let response = post_provider_interaction_respond_handler(
            Extension(RequestTrace {
                request_id: "trace-provider-interaction".into(),
            }),
            State(state.clone()),
            Method::POST,
            Uri::from_static(astra_thin_client::paths::PROVIDER_INTERACTION_RESPOND),
            HeaderMap::new(),
            Bytes::from(response_body.clone()),
        )
        .await
        .expect("matching provider interaction response should resolve durably");
        assert_eq!(response.0["ok"], true);
        assert_eq!(response.0["durable"], true);
        let authenticated = descriptor
            .lock()
            .expect("descriptor lock")
            .clone()
            .expect("provider request descriptor");
        assert_eq!(authenticated.method, "POST");
        assert_eq!(
            authenticated.path,
            astra_thin_client::paths::PROVIDER_INTERACTION_RESPOND
        );
        assert_eq!(
            authenticated.route.as_deref(),
            Some(astra_thin_client::paths::PROVIDER_INTERACTION_RESPOND)
        );
        assert_eq!(
            authenticated.body_digest,
            Some(format!("sha256:{}", hex_sha256(&response_body)))
        );

        let conflicting_body =
            serde_json::to_vec(&astra_thin_client::ProviderInteractionRespondRequest {
                request_id: "req-provider-interaction".into(),
                session_id: "sess-provider-interaction".into(),
                run_id: "run-provider-interaction".into(),
                cancelled: true,
                payload: None,
            })
            .expect("encode conflicting provider interaction response");

        let conflict = post_provider_interaction_respond_handler(
            Extension(RequestTrace {
                request_id: "trace-provider-interaction-late".into(),
            }),
            State(state),
            Method::POST,
            Uri::from_static(astra_thin_client::paths::PROVIDER_INTERACTION_RESPOND),
            HeaderMap::new(),
            Bytes::from(conflicting_body),
        )
        .await
        .expect_err("a conflicting late response must not replace the durable outcome");
        assert_eq!(conflict.0, StatusCode::CONFLICT);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn protected_write_approval_uses_authenticated_provider_scope_and_one_time_kind() {
        let descriptor = Arc::new(Mutex::new(None));
        let state = approval_callback_state_with_required(
            "run-provider-approval",
            "session-provider-approval",
            "request-provider-approval",
            "approval_required",
            json!({
                "request_id": "request-provider-approval", "tool": "bash",
                "approval_kind": "protected_bash_write", "delivery": "durable"
            }),
        );
        let auth = |scope: &str| {
            Arc::new(ProviderRequestOnlyAuthService {
                descriptor: Arc::clone(&descriptor),
                provider_id: "moi".into(),
                provider_scope_id: scope.into(),
            })
        };
        let mut response = edge_approval_response(
            "run-provider-approval",
            "session-provider-approval",
            "request-provider-approval",
            astra_thin_client::ApprovalDecision::Allow,
        );
        response.tool_name = Some("bash".into());
        response.approval_kind = Some(astra_thin_client::ApprovalKind::ProtectedBashWrite);
        let body = serde_json::to_vec(&response).unwrap();
        let send = |state: AppState, bytes: Vec<u8>| async move {
            post_approval_respond_authenticated_handler(
                Extension(RequestTrace {
                    request_id: "provider-approval".into(),
                }),
                State(state),
                Method::POST,
                Uri::from_static(astra_thin_client::paths::APPROVAL_RESPOND),
                HeaderMap::new(),
                Bytes::from(bytes),
            )
            .await
        };
        let wrong_scope = send(
            state.clone().with_auth_service(auth("workspace-b")),
            body.clone(),
        )
        .await
        .unwrap_err();
        assert_eq!(wrong_scope.0, StatusCode::FORBIDDEN);
        let mut no_kind = response.clone();
        no_kind.approval_kind = None;
        let missing_kind = send(
            state.clone().with_auth_service(auth("workspace-a")),
            serde_json::to_vec(&no_kind).unwrap(),
        )
        .await
        .unwrap_err();
        assert_eq!(missing_kind.0, StatusCode::CONFLICT);
        let mut session_allow = response;
        session_allow.decision = astra_thin_client::ApprovalDecision::AllowSession;
        let remembered = send(
            state.clone().with_auth_service(auth("workspace-a")),
            serde_json::to_vec(&session_allow).unwrap(),
        )
        .await
        .unwrap_err();
        assert_eq!(remembered.0, StatusCode::CONFLICT);
        let approved = send(state.with_auth_service(auth("workspace-a")), body.clone())
            .await
            .unwrap();
        assert_eq!(approved.0["ok"], true);
        let authenticated = descriptor.lock().unwrap().clone().unwrap();
        assert_eq!(
            authenticated.body_digest,
            Some(format!("sha256:{}", hex_sha256(&body)))
        );
        assert_eq!(
            authenticated.route.as_deref(),
            Some(astra_thin_client::paths::APPROVAL_RESPOND)
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn provider_interaction_handler_accepts_a_durable_pre_wait_queue() {
        let descriptor = Arc::new(Mutex::new(None));
        let lifecycle = Arc::new(
            ApprovalTargetRunLifecycle::new("run-provider-queued", "sess-provider-queued")
                .with_required(
                    "req-provider-queued",
                    "provider_interaction_required",
                    json!({
                        "request_id": "req-provider-queued",
                        "session_id": "sess-provider-queued",
                        "provider_run_owner": {
                            "provider_id": "moi",
                            "provider_scope_id": "workspace-a"
                        },
                        "interaction": {
                            "request_id": "req-provider-queued",
                            "payload": {"type": "provider.opaque.select"}
                        }
                    }),
                )
                .with_queued_frontier(),
        );
        let state = AppState::new(ServiceInfo::default(), Arc::new(TestHealthChecker))
            .with_auth_service(Arc::new(ProviderRequestOnlyAuthService {
                descriptor,
                provider_id: "moi".into(),
                provider_scope_id: "workspace-a".into(),
            }))
            .with_run_lifecycle_service(lifecycle.clone());
        let body = serde_json::to_vec(&astra_thin_client::ProviderInteractionRespondRequest {
            request_id: "req-provider-queued".into(),
            session_id: "sess-provider-queued".into(),
            run_id: "run-provider-queued".into(),
            cancelled: false,
            payload: Some(json!({"selected": "early-option"})),
        })
        .unwrap();

        let response = post_provider_interaction_respond_handler(
            Extension(RequestTrace {
                request_id: "trace-provider-queued".into(),
            }),
            State(state),
            Method::POST,
            Uri::from_static(astra_thin_client::paths::PROVIDER_INTERACTION_RESPOND),
            HeaderMap::new(),
            Bytes::from(body),
        )
        .await
        .expect("pre-wait Provider callback must return durable queued success");
        assert_eq!(response.0["ok"], true);
        assert_eq!(response.0["durable"], true);
        assert_eq!(response.0["queued"], true);
        assert_eq!(lifecycle.queued.lock().unwrap().len(), 1);
        assert!(lifecycle.resolved.lock().unwrap().is_empty());
    }

    fn capture_callback_logs() -> (tempfile::NamedTempFile, tracing::subscriber::DefaultGuard) {
        let file = tempfile::NamedTempFile::new().unwrap();
        let writer = file.reopen().unwrap();
        let subscriber = tracing_subscriber::fmt()
            .without_time()
            .with_ansi(false)
            .with_writer(move || writer.try_clone().unwrap())
            .finish();
        (file, tracing::subscriber::set_default(subscriber))
    }

    #[tokio::test(flavor = "current_thread")]
    async fn tool_result_handler_uses_dispatch_when_local_ledger_is_full() {
        for rejected in [false, true] {
            let identity = EdgeDispatchIdentity::new(
                "u-approval",
                "sess-tool-dispatch",
                "run-tool-dispatch",
                "chain-tool-dispatch",
                "req-tool-dispatch",
            );
            let dispatch = Arc::new(RecordingEdgeDispatch {
                deliver_result: true,
                delivered: Mutex::new(Vec::new()),
                ..Default::default()
            });
            let state = AppState::new(ServiceInfo::default(), Arc::new(TestHealthChecker))
                .with_auth_service(Arc::new(StaticAuthService))
                .with_run_lifecycle_service(Arc::new(
                    ApprovalTargetRunLifecycle::new("run-tool-dispatch", "sess-tool-dispatch")
                        .with_running_edge_wait(),
                ))
                .with_edge_dispatch_service(dispatch.clone());
            {
                let mut ledger = state.edge_callback_ledger.lock().await;
                for i in 0..LEDGER_MAX_ENTRIES {
                    ledger.insert(format!("u-approval:tool:filled-{i}"), json!({"i": i}));
                }
            }

            let (log, _guard) = capture_callback_logs();
            let response = post_tool_result_handler(
                Extension(RequestTrace {
                    request_id: "trace-tool-dispatch".into(),
                }),
                State(state.clone()),
                HeaderMap::new(),
                Json(astra_thin_client::ToolResultRequest::new_with_hash(
                    astra_thin_client::ToolResultRequestParts {
                        session_id: identity.session_id.clone(),
                        run_id: identity.run_id.clone(),
                        turn_chain_id: identity.turn_chain_id.clone(),
                        request_id: "req-tool-dispatch".into(),
                        edge_agent_id: "edge-a".into(),
                        status: if rejected { "failed" } else { "completed" }.into(),
                        output: "tool output".into(),
                        duration_ms: 12,
                        tool_result_fields: rejected.then(|| {
                            let mut fields = serde_json::Map::new();
                            astra_tools::execution_outcome::insert_not_executed_fact(&mut fields);
                            fields
                        }),
                    },
                )),
            )
            .await
            .expect("dispatch delivery should recover from local ledger capacity");

            assert_eq!(response.0["ok"], true);
            assert_eq!(response.0["ledger_enqueued"], false);
            assert_eq!(response.0["dispatch_delivered"], true);
            assert_eq!(response.0["delivery_route"], "durable_dispatch");

            let logs = std::fs::read_to_string(log.path()).unwrap();
            assert!(logs.contains("client_reported_ms=12"), "{logs}");
            assert!(logs.contains("ledger_enqueued=false"), "{logs}");
            assert_eq!(logs.contains("not_executed"), rejected);
            assert!(logs.contains("durable_dispatch"));
            assert!(!logs.contains("tool output"));

            let ledger = state.edge_callback_ledger.lock().await;
            assert_eq!(ledger.len(), LEDGER_MAX_ENTRIES);
            assert!(
                !ledger.contains_key(&astra_turn_core::edge_ledger::tool_callback_key(&identity)),
                "full local ledger should not be required when dispatch delivery succeeds"
            );
            drop(ledger);

            let delivered = dispatch.delivered.lock().unwrap();
            assert_eq!(delivered.len(), 1);
            assert_eq!(delivered[0].0, "u-approval");
            assert_eq!(delivered[0].1, "req-tool-dispatch");
            assert_eq!(delivered[0].2, "edge-a");
            assert!(delivered[0].3.contains("tool output"));
            let body: serde_json::Value = serde_json::from_str(&delivered[0].3).unwrap();
            assert_eq!(
                body["status"],
                if rejected { "failed" } else { "completed" }
            );
            if rejected {
                assert_eq!(body["tool_result_fields"]["disposition"], "rejected");
            }
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cancelled_callback_without_a_claim_is_not_acknowledged() {
        let dispatch = Arc::new(RecordingEdgeDispatch {
            deliver_result: false,
            delivered: Mutex::new(Vec::new()),
            ..Default::default()
        });
        let state = AppState::new(ServiceInfo::default(), Arc::new(TestHealthChecker))
            .with_auth_service(Arc::new(StaticAuthService))
            .with_run_lifecycle_service(Arc::new(
                ApprovalTargetRunLifecycle::new("run-server-cancelled", "sess-server-cancelled")
                    .with_running_edge_wait(),
            ))
            .with_edge_dispatch_service(dispatch.clone());

        let error = post_tool_result_handler(
            Extension(RequestTrace {
                request_id: "trace-server-cancelled".into(),
            }),
            State(state.clone()),
            HeaderMap::new(),
            Json(astra_thin_client::ToolResultRequest::new_with_hash(
                astra_thin_client::ToolResultRequestParts {
                    session_id: "sess-server-cancelled".into(),
                    run_id: "run-server-cancelled".into(),
                    turn_chain_id: "chain-server-cancelled".into(),
                    request_id: "req-server-cancelled".into(),
                    edge_agent_id: "edge-a".into(),
                    status: "cancelled".into(),
                    output: "executor cancellation acknowledgement".into(),
                    duration_ms: 12,
                    tool_result_fields: None,
                },
            )),
        )
        .await
        .expect_err("an unclaimed dispatch must not acknowledge an executor callback");

        assert_eq!(error.0, StatusCode::NOT_FOUND);
        assert!(state.edge_callback_ledger.lock().await.is_empty());
        assert_eq!(dispatch.delivered.lock().unwrap().len(), 1);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cancelled_callback_is_acknowledged_after_local_waiter_settles() {
        for terminal in [false, true] {
            let lifecycle = Arc::new(
                ApprovalTargetRunLifecycle::new("run-local-cancelled", "sess-local-cancelled")
                    .with_running_edge_wait(),
            );
            let state = AppState::new(ServiceInfo::default(), Arc::new(TestHealthChecker))
                .with_auth_service(Arc::new(StaticAuthService))
                .with_run_lifecycle_service(lifecycle.clone());
            let identity = EdgeDispatchIdentity::new(
                "u-approval",
                "sess-local-cancelled",
                "run-local-cancelled",
                "chain-local-cancelled",
                "req-local-cancelled",
            );
            let key = tool_callback_key(&identity);
            expect_ledger_entry(&state.edge_callback_ledger, &key, "edge-a")
                .expect("the emitted request owns callback custody");
            assert!(
                take_ledger_entry(&state.edge_callback_ledger, &key, Duration::ZERO)
                    .await
                    .is_none()
            );

            if terminal {
                *lifecycle.status.lock().unwrap() = astra_core::STATUS_CANCELLED.to_string();
            }
            let request = astra_thin_client::ToolResultRequest::new_with_hash(
                astra_thin_client::ToolResultRequestParts {
                    session_id: identity.session_id.clone(),
                    run_id: identity.run_id.clone(),
                    turn_chain_id: identity.turn_chain_id.clone(),
                    request_id: identity.request_id.clone(),
                    edge_agent_id: "edge-a".into(),
                    status: "cancelled".into(),
                    output: "executor stopped on timeout".into(),
                    duration_ms: 12,
                    tool_result_fields: None,
                },
            );
            let response = post_tool_result_handler(
                Extension(RequestTrace {
                    request_id: "trace-local-cancelled".into(),
                }),
                State(state.clone()),
                HeaderMap::new(),
                Json(request.clone()),
            )
            .await
            .expect("the exact post-cancellation acknowledgement is accepted");

            assert_eq!(response.0["ok"], true);
            assert_eq!(response.0["delivery_route"], "terminal_local_cancelled");
            let replay = post_tool_result_handler(
                Extension(RequestTrace {
                    request_id: "trace-local-cancelled-retry".into(),
                }),
                State(state.clone()),
                HeaderMap::new(),
                Json(request),
            )
            .await
            .expect("a lost cancellation acknowledgement can be retried");
            assert_eq!(replay.0["delivery_route"], "idempotent_replay");
            assert!(state.edge_callback_ledger.lock().await.is_empty());
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn local_cancelled_callback_receipt_never_accepts_completed_result() {
        let state = AppState::new(ServiceInfo::default(), Arc::new(TestHealthChecker))
            .with_auth_service(Arc::new(StaticAuthService))
            .with_run_lifecycle_service(Arc::new(
                ApprovalTargetRunLifecycle::new("run-local-completed", "sess-local-completed")
                    .with_running_edge_wait(),
            ));
        let identity = EdgeDispatchIdentity::new(
            "u-approval",
            "sess-local-completed",
            "run-local-completed",
            "chain-local-completed",
            "req-local-completed",
        );
        let key = tool_callback_key(&identity);
        expect_ledger_entry(&state.edge_callback_ledger, &key, "edge-a").unwrap();
        assert!(
            take_ledger_entry(&state.edge_callback_ledger, &key, Duration::ZERO)
                .await
                .is_none()
        );

        let error = post_tool_result_handler(
            Extension(RequestTrace {
                request_id: "trace-local-completed".into(),
            }),
            State(state),
            HeaderMap::new(),
            Json(astra_thin_client::ToolResultRequest::new_with_hash(
                astra_thin_client::ToolResultRequestParts {
                    session_id: identity.session_id,
                    run_id: identity.run_id,
                    turn_chain_id: identity.turn_chain_id,
                    request_id: identity.request_id,
                    edge_agent_id: "edge-a".into(),
                    status: "completed".into(),
                    output: "late success must not be accepted".into(),
                    duration_ms: 12,
                    tool_result_fields: None,
                },
            )),
        )
        .await
        .expect_err("a cancellation receipt must not authorize a completed callback");

        assert_eq!(error.0, StatusCode::NOT_FOUND);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn completed_callback_is_not_acknowledged_by_cancelled_dispatch_receipt() {
        let dispatch = Arc::new(RecordingEdgeDispatch {
            deliver_result: false,
            delivered: Mutex::new(Vec::new()),
            ..Default::default()
        });
        let state = AppState::new(ServiceInfo::default(), Arc::new(TestHealthChecker))
            .with_auth_service(Arc::new(StaticAuthService))
            .with_run_lifecycle_service(Arc::new(
                ApprovalTargetRunLifecycle::new("run-cancelled-receipt", "sess-cancelled-receipt")
                    .with_running_edge_wait(),
            ))
            .with_edge_dispatch_service(dispatch.clone());

        let error = post_tool_result_handler(
            Extension(RequestTrace {
                request_id: "trace-divergent".into(),
            }),
            State(state),
            HeaderMap::new(),
            Json(astra_thin_client::ToolResultRequest::new_with_hash(
                astra_thin_client::ToolResultRequestParts {
                    session_id: "sess-cancelled-receipt".into(),
                    run_id: "run-cancelled-receipt".into(),
                    turn_chain_id: "chain-cancelled-receipt".into(),
                    request_id: "req-cancelled-receipt".into(),
                    edge_agent_id: "edge-a".into(),
                    status: "completed".into(),
                    output: "divergent".into(),
                    duration_ms: 12,
                    tool_result_fields: None,
                },
            )),
        )
        .await
        .expect_err("only a cancelled callback may consume a server cancellation receipt");
        assert_eq!(error.0, StatusCode::NOT_FOUND);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn late_cancellation_ack_preserves_the_cancelled_run() {
        let lifecycle = Arc::new(
            ApprovalTargetRunLifecycle::new("run-cancelled", "sess-cancelled")
                .with_running_edge_wait(),
        );
        *lifecycle.status.lock().unwrap() = astra_core::STATUS_CANCELLED.to_string();
        let dispatch = Arc::new(RecordingEdgeDispatch {
            deliver_result: true,
            ..Default::default()
        });
        let state = AppState::new(ServiceInfo::default(), Arc::new(TestHealthChecker))
            .with_auth_service(Arc::new(StaticAuthService))
            .with_run_lifecycle_service(lifecycle)
            .with_edge_dispatch_service(dispatch.clone());

        let response = post_tool_result_handler(
            Extension(RequestTrace {
                request_id: "trace-late-tool-result".into(),
            }),
            State(state.clone()),
            HeaderMap::new(),
            Json(astra_thin_client::ToolResultRequest::new_with_hash(
                astra_thin_client::ToolResultRequestParts {
                    session_id: "sess-cancelled".into(),
                    run_id: "run-cancelled".into(),
                    turn_chain_id: "chain-cancelled".into(),
                    request_id: "req-cancelled".into(),
                    edge_agent_id: "edge-a".into(),
                    status: "cancelled".into(),
                    output: "late result".into(),
                    duration_ms: 12,
                    tool_result_fields: None,
                },
            )),
        )
        .await
        .expect("late terminal callback should be acknowledged without retry");

        assert_eq!(response.0["ok"], true);
        assert_eq!(response.0["delivery_route"], "terminal_dispatch");
        assert_eq!(dispatch.delivered.lock().unwrap().len(), 1);
        assert_eq!(response.0["terminal_status"], astra_core::STATUS_CANCELLED);
        assert!(
            state.edge_callback_ledger.lock().await.is_empty(),
            "a terminal run has no consumer, so its callback must not enter the ledger"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn late_result_settles_only_the_existing_dispatch() {
        let lifecycle = Arc::new(
            ApprovalTargetRunLifecycle::new("run-late", "sess-late").with_running_edge_wait(),
        );
        *lifecycle.status.lock().unwrap() = astra_core::STATUS_COMPLETED.to_string();
        let dispatch = Arc::new(RecordingEdgeDispatch {
            deliver_result: true,
            ..Default::default()
        });
        let state = AppState::new(ServiceInfo::default(), Arc::new(TestHealthChecker))
            .with_auth_service(Arc::new(StaticAuthService))
            .with_run_lifecycle_service(lifecycle)
            .with_edge_dispatch_service(dispatch.clone());
        let response = post_tool_result_handler(
            Extension(RequestTrace {
                request_id: "trace".into(),
            }),
            State(state.clone()),
            HeaderMap::new(),
            Json(astra_thin_client::ToolResultRequest::new_with_hash(
                astra_thin_client::ToolResultRequestParts {
                    session_id: "sess-late".into(),
                    run_id: "run-late".into(),
                    turn_chain_id: "chain-late".into(),
                    request_id: "req-late".into(),
                    edge_agent_id: "edge-a".into(),
                    status: "completed".into(),
                    output: "retained output".into(),
                    duration_ms: 12,
                    tool_result_fields: json!({"password":"plain-private-value", "nested":{"password":"second-private-value"}}).as_object().cloned(),
                },
            )),
        )
        .await
        .expect("the exact durable dispatch accepted the result");
        assert_eq!(response.0["delivery_route"], "terminal_dispatch");
        assert_eq!(response.0["terminal_status"], astra_core::STATUS_COMPLETED);
        assert!(state.edge_callback_ledger.lock().await.is_empty());
        let delivered = dispatch.delivered.lock().unwrap();
        assert_eq!(delivered.len(), 1);
        assert_eq!(delivered[0].1, "req-late");
        assert_eq!(delivered[0].2, "edge-a");
        assert!(delivered[0].3.contains("retained output"));
        assert!(!delivered[0].3.contains("plain-private-value"));
        assert!(!delivered[0].3.contains("second-private-value"));
    }

    #[tokio::test]
    #[ignore = "requires isolated MatrixOne and ASTRA_TEST_DB_IT=1"]
    async fn matrixone_late_terminal_callback_is_retrievable_without_reexecution() {
        assert_eq!(std::env::var("ASTRA_TEST_DB_IT").as_deref(), Ok("1"));
        let settings = astra_core::MatrixOneSettings::from_env();
        astra_services::storage::ensure_core_schema(&settings, "mysql")
            .await
            .unwrap();
        let pool = astra_core::SharedPool::new(&settings).await.unwrap();
        let sender =
            Arc::new(astra_services::multi_agent::DatabaseEdgeDispatchService::from_shared(&pool));
        let receiver =
            Arc::new(astra_services::multi_agent::DatabaseEdgeDispatchService::from_shared(&pool));
        let suffix = uuid::Uuid::new_v4().to_string();
        let session = format!("late-session-{suffix}");
        let run = format!("late-run-{suffix}");
        let identity = EdgeDispatchIdentity::new("u-approval", &session, &run, "chain", "request");
        let pending = identity.for_request_id("unclaimed");
        sender
            .admit_dispatch(
                &pending,
                "edge-a",
                &json!({"request_id":"unclaimed", "tool":"grep", "args":{}}),
            )
            .await
            .unwrap();
        sender
            .admit_and_claim_direct_dispatch(
                &identity,
                "edge-a",
                &json!({"request_id":"request", "tool":"grep", "args":{}}),
            )
            .await
            .unwrap();
        assert!(
            sender
                .wait_result(&identity, Some(Duration::ZERO))
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            matches!(
                sender.reconcile_timeout(&identity, "edge-a").await.unwrap(),
                astra_services::multi_agent::edge_dispatch::TimeoutReconciliation::Unknown
            ),
            "a waiting timeout must not retire an already claimed dispatch"
        );
        assert!(
            !sender
                .fail_dispatch(&identity, "edge-a", "cancelled")
                .await
                .unwrap(),
            "cancellation must not discard a claimed request's eventual result"
        );
        let expired = identity.for_request_id("expired-before-claim");
        sender
            .admit_dispatch(
                &expired,
                "edge-a",
                &json!({"request_id":"expired-before-claim", "tool":"grep", "args":{}}),
            )
            .await
            .unwrap();
        assert!(matches!(
            sender.reconcile_timeout(&expired, "edge-a").await.unwrap(),
            astra_services::multi_agent::edge_dispatch::TimeoutReconciliation::ExpiredBeforeClaim
        ));
        assert!(
            matches!(
                sender.reconcile_timeout(&expired, "edge-a").await.unwrap(),
                astra_services::multi_agent::edge_dispatch::TimeoutReconciliation::Terminal(
                    astra_services::multi_agent::edge_dispatch::EdgeDispatchTerminal::ServerReceipt(
                        _
                    )
                )
            ),
            "expiration must be idempotent"
        );
        let lifecycle =
            Arc::new(ApprovalTargetRunLifecycle::new(&run, &session).with_running_edge_wait());
        let state = AppState::new(ServiceInfo::default(), Arc::new(TestHealthChecker))
            .with_auth_service(Arc::new(StaticAuthService))
            .with_run_lifecycle_service(lifecycle.clone())
            .with_edge_dispatch_service(receiver);
        let request = |output| {
            astra_thin_client::ToolResultRequest::new_with_hash(
                astra_thin_client::ToolResultRequestParts {
                    session_id: session.clone(),
                    run_id: run.clone(),
                    turn_chain_id: "chain".into(),
                    request_id: "request".into(),
                    edge_agent_id: "edge-a".into(),
                    status: "completed".into(),
                    output,
                    duration_ms: 1,
                    tool_result_fields: None,
                },
            )
        };
        let body = request("x://@ tail ".repeat(15_000));
        // Simulate the older Server committing the canonical projection
        // before its HTTP acknowledgement reached the Edge.
        let projected = "x[REDACTED:CONNECTION_CREDENTIAL] tail ".repeat(15_000);
        let stored = serde_json::to_string(&request(projected.clone())).unwrap();
        assert!(
            sender
                .deliver_result(&identity, "edge-a", &stored)
                .await
                .unwrap()
        );
        let unclaimed = astra_thin_client::ToolResultRequest::new_with_hash(
            astra_thin_client::ToolResultRequestParts {
                session_id: session.clone(),
                run_id: run.clone(),
                turn_chain_id: "chain".into(),
                request_id: "unclaimed".into(),
                edge_agent_id: "edge-a".into(),
                status: "completed".into(),
                output: "never dispatched".into(),
                duration_ms: 1,
                tool_result_fields: None,
            },
        );
        *lifecycle.status.lock().unwrap() = astra_core::STATUS_CANCELLED.to_string();
        let rejected = post_tool_result_handler(
            Extension(RequestTrace {
                request_id: "trace".into(),
            }),
            State(state.clone()),
            HeaderMap::new(),
            Json(unclaimed),
        )
        .await
        .unwrap_err();
        assert_eq!(rejected.0, StatusCode::CONFLICT);
        let pending_row = sender
            .inspect_run_dispatches(
                "u-approval",
                &session,
                &run,
                None,
                Some(("chain", "unclaimed")),
            )
            .await
            .unwrap();
        assert_eq!(pending_row[0].status, "pending");
        for _ in 0..2 {
            let response = post_tool_result_handler(
                Extension(RequestTrace {
                    request_id: "trace".into(),
                }),
                State(state.clone()),
                HeaderMap::new(),
                Json(body.clone()),
            )
            .await
            .unwrap();
            assert_eq!(response.0["delivery_route"], "terminal_dispatch");
            assert_eq!(response.0["terminal_status"], astra_core::STATUS_CANCELLED);
        }
        for (edge, output, request) in [
            ("edge-b", body.output.as_str(), "request"),
            ("edge-a", "different result", "request"),
            ("edge-a", body.output.as_str(), "other-request"),
        ] {
            let conflict = astra_thin_client::ToolResultRequest::new_with_hash(
                astra_thin_client::ToolResultRequestParts {
                    session_id: session.clone(),
                    run_id: run.clone(),
                    turn_chain_id: "chain".into(),
                    request_id: request.into(),
                    edge_agent_id: edge.into(),
                    status: "completed".into(),
                    output: output.into(),
                    duration_ms: 1,
                    tool_result_fields: None,
                },
            );
            let error = post_tool_result_handler(
                Extension(RequestTrace {
                    request_id: "trace".into(),
                }),
                State(state.clone()),
                HeaderMap::new(),
                Json(conflict),
            )
            .await
            .unwrap_err();
            assert_eq!(error.0, StatusCode::CONFLICT);
        }
        let rows = sender
            .inspect_run_dispatches(
                "u-approval",
                &session,
                &run,
                None,
                Some(("chain", "request")),
            )
            .await
            .unwrap();
        let result = crate::server::tool_execution_service::canonical_edge_completion(
            &identity,
            "edge-a",
            rows[0].result_json.as_deref().unwrap(),
        )
        .unwrap();
        assert_eq!(result.output, projected);
        assert_eq!(rows.len(), 1);
        assert!(state.edge_callback_ledger.lock().await.is_empty());
        let claimable = sender.poll_pending("u-approval", "edge-a").await.unwrap();
        assert!(
            claimable
                .iter()
                .all(|row| row.request_id != expired.request_id)
        );
        assert!(
            sender
                .wait_result(&expired, Some(Duration::ZERO))
                .await
                .unwrap()
                .is_some()
        );
        sqlx::query(
            "DELETE FROM edge_pending_dispatch WHERE user_id = ? AND session_id = ? AND run_id = ?",
        )
        .bind("u-approval")
        .bind(session)
        .bind(run)
        .execute(pool.get())
        .await
        .unwrap();
    }

    #[tokio::test]
    #[ignore = "requires isolated MatrixOne and ASTRA_TEST_DB_IT=1"]
    async fn matrixone_service_account_callback_uses_the_dispatch_run_owner() {
        assert_eq!(std::env::var("ASTRA_TEST_DB_IT").as_deref(), Ok("1"));
        let settings = astra_core::MatrixOneSettings::from_env();
        astra_services::storage::ensure_core_schema(&settings, "mysql")
            .await
            .unwrap();
        let pool = astra_core::SharedPool::new(&settings).await.unwrap();
        let dispatch =
            Arc::new(astra_services::multi_agent::DatabaseEdgeDispatchService::from_shared(&pool));
        let suffix = uuid::Uuid::new_v4().to_string();
        let session = format!("service-account-session-{suffix}");
        let run = format!("service-account-run-{suffix}");
        sqlx::query("INSERT INTO agent_runs (run_id, user_id, session_id, root_run_id, ancestor_path, status) VALUES (?, ?, ?, ?, ?, ?)")
            .bind(&run).bind("run-owner").bind(&session).bind(&run).bind("/")
            .bind(astra_core::STATUS_COMPLETED).execute(pool.get()).await.unwrap();
        let invocation = astra_turn_types::ToolInvocationIdentity::new(
            "run-owner",
            &session,
            &run,
            "chain",
            "call",
        )
        .unwrap();
        let identity = EdgeDispatchIdentity::new(
            "u-approval",
            &session,
            &run,
            "chain",
            invocation.storage_key(),
        );
        let payload = json!({"identity":invocation, "tool":"grep", "args":{}});
        dispatch
            .admit_and_claim_direct_dispatch(&identity, "edge-a", &payload)
            .await
            .unwrap();
        // The run ended recently, but its request may have started long ago.
        // Cleanup must leave the normal authenticated late-result path open.
        sqlx::query("UPDATE edge_pending_dispatch SET created_at = DATE_SUB(NOW(6), INTERVAL 2 DAY) WHERE user_id = ? AND session_id = ? AND run_id = ?")
            .bind(&identity.user_id).bind(&session).bind(&run).execute(pool.get()).await.unwrap();
        dispatch
            .cleanup_stale(Duration::from_secs(86_400))
            .await
            .unwrap();
        let engine = crate::server::run::engine::RunEngine::new(Arc::new(
            astra_services::runs::DatabaseRunStateStore::new(pool.clone()),
        ));
        let lifecycle = Arc::new(
            crate::server::run::lifecycle::AgenticRunLifecycleService::new(
                settings.clone(),
                Arc::new(astra_services::FernetTokenEncryptor::new("callback-test-key").unwrap()),
                Arc::new(tokio::sync::Mutex::new(HashMap::new())),
                engine,
            )
            .with_pool(pool.clone()),
        );
        // Same-owner SSE callbacks need no durable dispatch row.
        let same_owner = EdgeDispatchIdentity::new("run-owner", &session, &run, "other", "other");
        assert_eq!(
            lifecycle
                .get_tool_callback_run_target(&same_owner, "edge-a")
                .await
                .unwrap()
                .status,
            astra_core::STATUS_COMPLETED
        );
        let wrong_request = identity.for_request_id("different-request");
        assert_eq!(
            lifecycle
                .get_tool_callback_run_target(&wrong_request, "edge-a")
                .await
                .unwrap_err()
                .0,
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            lifecycle
                .get_tool_callback_run_target(&identity, "edge-b")
                .await
                .unwrap_err()
                .0,
            StatusCode::NOT_FOUND
        );
        let forged = astra_turn_types::ToolInvocationIdentity::new(
            "other-owner",
            &session,
            &run,
            "chain",
            "call",
        )
        .unwrap();
        assert!(matches!(
            dispatch
                .admit_and_claim_direct_dispatch(&identity, "edge-a", &json!({"identity":forged}))
                .await,
            Err(astra_services::multi_agent::EdgeDispatchAdmissionError::Rejected(_))
        ));
        sqlx::query("UPDATE edge_pending_dispatch SET run_owner_user_id = 'other-owner' WHERE user_id = ? AND session_id = ? AND run_id = ? AND turn_chain_id = ? AND request_id = ?")
            .bind(&identity.user_id).bind(&session).bind(&run)
            .bind(&identity.turn_chain_id).bind(&identity.request_id).execute(pool.get()).await.unwrap();
        assert_eq!(
            lifecycle
                .get_tool_callback_run_target(&identity, "edge-a")
                .await
                .unwrap_err()
                .0,
            StatusCode::NOT_FOUND
        );
        sqlx::query("UPDATE edge_pending_dispatch SET run_owner_user_id = ? WHERE user_id = ? AND session_id = ? AND run_id = ? AND turn_chain_id = ? AND request_id = ?")
            .bind("run-owner").bind(&identity.user_id).bind(&session).bind(&run)
            .bind(&identity.turn_chain_id).bind(&identity.request_id).execute(pool.get()).await.unwrap();
        let state = AppState::new(ServiceInfo::default(), Arc::new(TestHealthChecker))
            .with_auth_service(Arc::new(StaticAuthService))
            .with_run_lifecycle_service(lifecycle)
            .with_edge_dispatch_service(dispatch.clone());
        let body = astra_thin_client::ToolResultRequest::new_with_hash(
            astra_thin_client::ToolResultRequestParts {
                session_id: session.clone(),
                run_id: run.clone(),
                turn_chain_id: "chain".into(),
                request_id: identity.request_id.clone(),
                edge_agent_id: "edge-a".into(),
                status: "completed".into(),
                output: "x".repeat(384 * 1024),
                duration_ms: 1,
                tool_result_fields: None,
            },
        );
        let response = post_tool_result_handler(
            Extension(RequestTrace {
                request_id: "trace".into(),
            }),
            State(state.clone()),
            HeaderMap::new(),
            Json(body.clone()),
        )
        .await
        .unwrap();
        assert_eq!(response.0["delivery_route"], "terminal_dispatch");
        let rows = dispatch
            .inspect_run_dispatches(
                "run-owner",
                &session,
                &run,
                None,
                Some(("chain", &identity.request_id)),
            )
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].edge_owner_user_id, "u-approval");
        let receipt: astra_thin_client::ToolResultRequest =
            serde_json::from_str(rows[0].result_json.as_deref().unwrap()).unwrap();
        assert_eq!(receipt.output, body.output);
        let mut wrong_edge = body;
        wrong_edge.edge_agent_id = "edge-b".into();
        wrong_edge.result_hash = astra_thin_client::ToolResultRequest::compute_result_hash(
            astra_thin_client::ToolResultHashParts {
                session_id: &wrong_edge.session_id,
                run_id: &wrong_edge.run_id,
                turn_chain_id: &wrong_edge.turn_chain_id,
                request_id: &wrong_edge.request_id,
                edge_agent_id: &wrong_edge.edge_agent_id,
                status: &wrong_edge.status,
                output: &wrong_edge.output,
                duration_ms: wrong_edge.duration_ms,
                tool_result_fields: wrong_edge.tool_result_fields.as_ref(),
            },
        );
        let rejected = post_tool_result_handler(
            Extension(RequestTrace {
                request_id: "trace".into(),
            }),
            State(state),
            HeaderMap::new(),
            Json(wrong_edge),
        )
        .await
        .unwrap_err();
        assert_eq!(rejected.0, StatusCode::NOT_FOUND);
        sqlx::query(
            "DELETE FROM edge_pending_dispatch WHERE user_id = ? AND session_id = ? AND run_id = ?",
        )
        .bind("u-approval")
        .bind(&session)
        .bind(&run)
        .execute(pool.get())
        .await
        .unwrap();
        sqlx::query("DELETE FROM agent_runs WHERE user_id = ? AND run_id = ?")
            .bind("run-owner")
            .bind(&run)
            .execute(pool.get())
            .await
            .unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn active_run_does_not_authorize_an_unrequested_tool_result() {
        let lifecycle = Arc::new(
            ApprovalTargetRunLifecycle::new("run-active", "sess-active").with_running_edge_wait(),
        );
        let state = AppState::new(ServiceInfo::default(), Arc::new(TestHealthChecker))
            .with_auth_service(Arc::new(StaticAuthService))
            .with_run_lifecycle_service(lifecycle);

        let error = post_tool_result_handler(
            Extension(RequestTrace {
                request_id: "trace-unrequested-tool-result".into(),
            }),
            State(state.clone()),
            HeaderMap::new(),
            Json(astra_thin_client::ToolResultRequest::new_with_hash(
                astra_thin_client::ToolResultRequestParts {
                    session_id: "sess-active".into(),
                    run_id: "run-active".into(),
                    turn_chain_id: "chain-active".into(),
                    request_id: "req-never-emitted".into(),
                    edge_agent_id: "edge-a".into(),
                    status: "completed".into(),
                    output: "forged result".into(),
                    duration_ms: 12,
                    tool_result_fields: None,
                },
            )),
        )
        .await
        .expect_err("an active run alone must not authorize arbitrary callback identities");

        assert_eq!(error.0, StatusCode::NOT_FOUND);
        assert!(state.edge_callback_ledger.lock().await.is_empty());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn local_waiter_is_not_released_when_durable_delivery_is_uncertain_or_conflicts() {
        use astra_services::multi_agent::EdgeDispatchDeliveryError;

        let failures: [(fn() -> EdgeDispatchDeliveryError, StatusCode, Option<&str>); 3] = [
            (
                || EdgeDispatchDeliveryError::PayloadConflict,
                StatusCode::CONFLICT,
                Some(astra_thin_client::EDGE_CALLBACK_PAYLOAD_CONFLICT_CODE),
            ),
            (
                || EdgeDispatchDeliveryError::Unavailable("lost acknowledgement".into()),
                StatusCode::SERVICE_UNAVAILABLE,
                None,
            ),
            (
                || EdgeDispatchDeliveryError::Database(sqlx::Error::PoolClosed),
                StatusCode::SERVICE_UNAVAILABLE,
                Some(astra_core::ErrorKind::DatabaseError.as_str()),
            ),
        ];
        for (failure, status, code) in failures {
            let lifecycle = Arc::new(
                ApprovalTargetRunLifecycle::new("run-durable", "sess-durable")
                    .with_running_edge_wait(),
            );
            let state = AppState::new(ServiceInfo::default(), Arc::new(TestHealthChecker))
                .with_auth_service(Arc::new(StaticAuthService))
                .with_run_lifecycle_service(lifecycle)
                .with_edge_dispatch_service(Arc::new(RecordingEdgeDispatch {
                    deliver_error: Some(failure),
                    ..Default::default()
                }));
            let identity = EdgeDispatchIdentity::new(
                "u-approval",
                "sess-durable",
                "run-durable",
                "chain-durable",
                "req-durable",
            );
            let key = tool_callback_key(&identity);
            astra_turn_core::edge_ledger::expect_ledger_entry(
                &state.edge_callback_ledger,
                &key,
                "edge-a",
            )
            .unwrap();
            let request = astra_thin_client::ToolResultRequest::new_with_hash(
                astra_thin_client::ToolResultRequestParts {
                    session_id: identity.session_id.clone(),
                    run_id: identity.run_id.clone(),
                    turn_chain_id: identity.turn_chain_id.clone(),
                    request_id: identity.request_id.clone(),
                    edge_agent_id: "edge-a".into(),
                    status: "completed".into(),
                    output: "tool result".into(),
                    duration_ms: 1,
                    tool_result_fields: None,
                },
            );
            let (log, _guard) = capture_callback_logs();
            let error = post_tool_result_handler(
                Extension(RequestTrace {
                    request_id: "trace-durable".into(),
                }),
                State(state.clone()),
                HeaderMap::new(),
                Json(request),
            )
            .await
            .expect_err("an uncertain or conflicting durable receipt cannot release a waiter");
            let logs = std::fs::read_to_string(log.path()).unwrap();
            assert!(logs.contains("target_lookup_ms="), "{logs}");
            assert!(logs.contains("dispatch_delivery_ms="), "{logs}");
            assert!(logs.contains(&format!("http_status={}", status.as_u16())));
            assert!(!logs.contains("ledger_enqueued="), "{logs}");
            assert_eq!(error.0, status);
            assert_eq!(error.1.0.error_code.as_deref(), code);
            assert!(state.edge_callback_ledger.lock().await.is_empty());
            assert!(astra_turn_core::edge_ledger::ledger_entry_is_expected(
                &state.edge_callback_ledger,
                &key,
                "edge-a",
            ));
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn same_session_edge_agent_cannot_steal_another_agents_callback_custody() {
        let lifecycle = Arc::new(
            ApprovalTargetRunLifecycle::new("run-owned-edge", "sess-shared")
                .with_running_edge_wait(),
        );
        let dispatch = Arc::new(RecordingEdgeDispatch::default());
        let state = AppState::new(ServiceInfo::default(), Arc::new(TestHealthChecker))
            .with_auth_service(Arc::new(StaticAuthService))
            .with_run_lifecycle_service(lifecycle)
            .with_edge_dispatch_service(dispatch);
        let identity = EdgeDispatchIdentity::new(
            "u-approval",
            "sess-shared",
            "run-owned-edge",
            "chain-owned-edge",
            "req-owned-edge",
        );
        let key = tool_callback_key(&identity);
        astra_turn_core::edge_ledger::expect_ledger_entry(
            &state.edge_callback_ledger,
            &key,
            "edge-a",
        )
        .unwrap();

        let request = |edge_agent_id: &str, output: &str| {
            astra_thin_client::ToolResultRequest::new_with_hash(
                astra_thin_client::ToolResultRequestParts {
                    session_id: identity.session_id.clone(),
                    run_id: identity.run_id.clone(),
                    turn_chain_id: identity.turn_chain_id.clone(),
                    request_id: identity.request_id.clone(),
                    edge_agent_id: edge_agent_id.to_string(),
                    status: "completed".into(),
                    output: output.to_string(),
                    duration_ms: 1,
                    tool_result_fields: None,
                },
            )
        };

        let stolen = post_tool_result_handler(
            Extension(RequestTrace {
                request_id: "trace-edge-b".into(),
            }),
            State(state.clone()),
            HeaderMap::new(),
            Json(request("edge-b", "forged by B")),
        )
        .await
        .expect_err("edge B must not satisfy edge A's callback expectation");
        assert_eq!(stolen.0, StatusCode::NOT_FOUND);
        assert!(state.edge_callback_ledger.lock().await.is_empty());
        assert!(astra_turn_core::edge_ledger::ledger_entry_is_expected(
            &state.edge_callback_ledger,
            &key,
            "edge-a",
        ));

        let accepted = post_tool_result_handler(
            Extension(RequestTrace {
                request_id: "trace-edge-a".into(),
            }),
            State(state.clone()),
            HeaderMap::new(),
            Json(request("edge-a", "owned by A")),
        )
        .await
        .expect("the selected edge executor must retain callback custody");
        assert_eq!(accepted.0["delivery_route"], "same_pod_ledger");
        let ledger = state.edge_callback_ledger.lock().await;
        assert!(
            ledger
                .get(&key)
                .unwrap()
                .get("execution_completion")
                .is_none(),
            "local-only acceptance cannot mint durable evidence"
        );
        assert_eq!(
            ledger
                .get(&key)
                .and_then(|entry| entry.pointer("/body/edge_agent_id"))
                .and_then(Value::as_str),
            Some("edge-a")
        );
        assert_eq!(
            ledger
                .get(&key)
                .and_then(|entry| entry.pointer("/body/output"))
                .and_then(Value::as_str),
            Some("owned by A")
        );
        drop(ledger);
        let consumed = astra_turn_core::edge_ledger::take_ledger_entry(
            &state.edge_callback_ledger,
            &key,
            Duration::ZERO,
        )
        .await;
        assert!(consumed.is_some());

        let (log, _guard) = capture_callback_logs();
        let replay = post_tool_result_handler(
            Extension(RequestTrace {
                request_id: "trace-edge-a-replay".into(),
            }),
            State(state.clone()),
            HeaderMap::new(),
            Json(request("edge-a", "owned by A")),
        )
        .await
        .expect("the selected executor's exact retry must remain idempotent");
        let logs = std::fs::read_to_string(log.path()).unwrap();
        assert!(logs.contains("idempotent_replay"), "{logs}");
        assert!(!logs.contains("dispatch_delivery_ms="));
        assert_eq!(replay.0["delivery_route"], "idempotent_replay");
        assert!(state.edge_callback_ledger.lock().await.is_empty());
        let divergent = post_tool_result_handler(
            Extension(RequestTrace {
                request_id: "trace-divergent-replay".into(),
            }),
            State(state.clone()),
            HeaderMap::new(),
            Json(request("edge-a", "different result")),
        )
        .await
        .expect_err("a divergent retry cannot overwrite the consumed result");
        assert_eq!(divergent.0, StatusCode::CONFLICT);
        assert_eq!(
            divergent.1.0.error_code.as_deref(),
            Some(astra_thin_client::EDGE_CALLBACK_PAYLOAD_CONFLICT_CODE)
        );
        assert!(state.edge_callback_ledger.lock().await.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn local_callback_replay_remains_idempotent_during_consumption_and_after_terminal() {
        for divergent in [false, true] {
            let lifecycle = Arc::new(
                ApprovalTargetRunLifecycle::new("run-replay-race", "sess-replay-race")
                    .with_running_edge_wait(),
            );
            let entered = Arc::new(tokio::sync::Notify::new());
            let resume = Arc::new(tokio::sync::Notify::new());
            let dispatch = Arc::new(RecordingEdgeDispatch {
                first_delivery_gate: Some((entered.clone(), resume.clone())),
                ..Default::default()
            });
            let state = AppState::new(ServiceInfo::default(), Arc::new(TestHealthChecker))
                .with_auth_service(Arc::new(StaticAuthService))
                .with_run_lifecycle_service(lifecycle.clone())
                .with_edge_dispatch_service(dispatch);
            let identity = EdgeDispatchIdentity::new(
                "u-approval",
                "sess-replay-race",
                "run-replay-race",
                "chain-replay-race",
                "request-replay-race",
            );
            let key = tool_callback_key(&identity);
            astra_turn_core::edge_ledger::expect_ledger_entry(
                &state.edge_callback_ledger,
                &key,
                "edge-a",
            )
            .unwrap();
            let request = |output: &str| {
                astra_thin_client::ToolResultRequest::new_with_hash(
                    astra_thin_client::ToolResultRequestParts {
                        session_id: identity.session_id.clone(),
                        run_id: identity.run_id.clone(),
                        turn_chain_id: identity.turn_chain_id.clone(),
                        request_id: identity.request_id.clone(),
                        edge_agent_id: "edge-a".into(),
                        status: "completed".into(),
                        output: output.into(),
                        duration_ms: 1,
                        tool_result_fields: None,
                    },
                )
            };
            // The delayed request has passed the fast replay check before the
            // winning request is inserted and consumed.
            let output = "x://@ tail ".repeat(15_000);
            let delayed_state = state.clone();
            let delayed_body = request(if divergent { "different" } else { &output });
            let delayed = tokio::spawn(async move {
                post_tool_result_handler(
                    Extension(RequestTrace {
                        request_id: "delayed".into(),
                    }),
                    State(delayed_state),
                    HeaderMap::new(),
                    Json(delayed_body),
                )
                .await
            });
            tokio::time::timeout(Duration::from_secs(5), entered.notified())
                .await
                .expect("first request reaches dispatch");
            let waiting = astra_turn_core::cloud_tool_delivery::receive_expected_tool_receipt(
                &state.edge_callback_ledger,
                &key,
                astra_turn_core::edge_ledger::ToolReceiptWait::DispatchOwner("edge-a"),
                Duration::from_secs(10),
                None,
            );
            tokio::pin!(waiting);
            assert!(futures_util::poll!(&mut waiting).is_pending());
            let winner = post_tool_result_handler(
                Extension(RequestTrace {
                    request_id: "winner".into(),
                }),
                State(state.clone()),
                HeaderMap::new(),
                Json(request(&output)),
            )
            .await
            .expect("winning local result");
            assert_eq!(winner.0["delivery_route"], "same_pod_ledger");
            let start = tokio::time::Instant::now();
            let (consumed, cancelled) = waiting.await;
            assert_eq!(
                start.elapsed(),
                Duration::ZERO,
                "callback must interrupt backoff"
            );
            assert!(!cancelled);
            let consumed = consumed.unwrap();
            let safe = consumed["body"]["output"].as_str().unwrap();
            assert_eq!(safe.matches("tail ").count(), 15_000);
            assert!(!safe.contains("://@"));
            resume.notify_one();
            let delayed = delayed.await.unwrap();
            if divergent {
                assert_eq!(delayed.unwrap_err().0, StatusCode::CONFLICT);
            } else {
                assert_eq!(delayed.unwrap().0["delivery_route"], "idempotent_replay");
            }
            *lifecycle.status.lock().unwrap() = astra_core::STATUS_COMPLETED.to_string();
            let terminal = post_tool_result_handler(
                Extension(RequestTrace {
                    request_id: "terminal-replay".into(),
                }),
                State(state.clone()),
                HeaderMap::new(),
                Json(request(&output)),
            )
            .await
            .expect("an exact consumed receipt remains valid after the run ends");
            assert_eq!(terminal.0["delivery_route"], "idempotent_replay");
            let conflict = post_tool_result_handler(
                Extension(RequestTrace {
                    request_id: "terminal-conflict".into(),
                }),
                State(state.clone()),
                HeaderMap::new(),
                Json(request("different")),
            )
            .await
            .expect_err("a different terminal result cannot be replayed");
            assert_eq!(conflict.0, StatusCode::CONFLICT);
            assert!(state.edge_callback_ledger.lock().await.is_empty());
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn durable_edge_callback_carries_only_server_owned_completion_reference() {
        let identity = EdgeDispatchIdentity::new(
            "u-approval",
            "sess-evidence",
            "run-evidence",
            "chain-evidence",
            "call-evidence",
        );
        let dispatch = Arc::new(RecordingEdgeDispatch {
            deliver_result: true,
            delivered: Mutex::new(Vec::new()),
            ..Default::default()
        });
        let state = AppState::new(ServiceInfo::default(), Arc::new(TestHealthChecker))
            .with_auth_service(Arc::new(StaticAuthService))
            .with_run_lifecycle_service(Arc::new(
                ApprovalTargetRunLifecycle::new("run-evidence", "sess-evidence")
                    .with_running_edge_wait(),
            ))
            .with_edge_dispatch_service(dispatch.clone());
        let key = tool_callback_key(&identity);
        astra_turn_core::edge_ledger::expect_ledger_entry(
            &state.edge_callback_ledger,
            &key,
            "edge-evidence",
        )
        .unwrap();
        let request = astra_thin_client::ToolResultRequest::new_with_hash(
            astra_thin_client::ToolResultRequestParts {
                session_id: identity.session_id.clone(),
                run_id: identity.run_id.clone(),
                turn_chain_id: identity.turn_chain_id.clone(),
                request_id: identity.request_id.clone(),
                edge_agent_id: "edge-evidence".into(),
                status: "completed".into(),
                output: "observed".into(),
                duration_ms: 1,
                tool_result_fields: Some(serde_json::Map::from_iter([
                    ("execution_completion".into(), json!({"authority":"forged"})),
                    ("api_key".into(), json!("first-nonplaceholder-secret")),
                ])),
            },
        );
        let response = post_tool_result_handler(
            Extension(RequestTrace {
                request_id: "trace-evidence".into(),
            }),
            State(state.clone()),
            HeaderMap::new(),
            Json(request.clone()),
        )
        .await
        .unwrap();
        assert_eq!(response.0["dispatch_delivered"], true);
        let entry = astra_turn_core::edge_ledger::take_ledger_entry(
            &state.edge_callback_ledger,
            &key,
            Duration::ZERO,
        )
        .await
        .unwrap();
        let reference: astra_turn_types::task_resolution::ToolExecutionEvidenceRef =
            serde_json::from_value(entry["execution_completion"].clone()).unwrap();
        assert_eq!(reference.identity().user_id, "u-approval");
        assert_eq!(reference.identity().invocation_id, "call-evidence");
        let astra_turn_types::task_resolution::ToolExecutionEvidenceRef::EdgeDispatch(reference) =
            reference
        else {
            panic!("wrong authority")
        };
        assert_eq!(reference.edge_agent_id, "edge-evidence");
        assert_eq!(
            Some(reference.result_hash.as_str()),
            entry.pointer("/body/result_hash").and_then(Value::as_str)
        );
        assert_ne!(reference.result_hash, request.result_hash);
        // Secret values intentionally form one canonical result after redaction;
        // the durable receipt must not preserve either raw value or its hash.
        let mut replay_fields = request.tool_result_fields.clone().unwrap();
        replay_fields.insert("api_key".into(), json!("second-nonplaceholder-secret"));
        let replay_request = astra_thin_client::ToolResultRequest::new_with_hash(
            astra_thin_client::ToolResultRequestParts {
                session_id: request.session_id,
                run_id: request.run_id,
                turn_chain_id: request.turn_chain_id,
                request_id: request.request_id,
                edge_agent_id: request.edge_agent_id,
                status: request.status,
                output: request.output,
                duration_ms: request.duration_ms,
                tool_result_fields: Some(replay_fields),
            },
        );
        assert_ne!(reference.result_hash, replay_request.result_hash);
        let replay = post_tool_result_handler(
            Extension(RequestTrace {
                request_id: "trace-replay".into(),
            }),
            State(state.clone()),
            HeaderMap::new(),
            Json(replay_request),
        )
        .await
        .unwrap();
        assert_eq!(replay.0["delivery_route"], "idempotent_replay");
        assert!(state.edge_callback_ledger.lock().await.is_empty());
        let delivered = dispatch.delivered.lock().unwrap();
        assert_eq!(delivered.len(), 1);
        assert!(!delivered[0].3.contains("nonplaceholder-secret"));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn tool_result_cannot_cross_the_authenticated_run_session_boundary() {
        let lifecycle = Arc::new(
            ApprovalTargetRunLifecycle::new("run-owned", "sess-owned").with_running_edge_wait(),
        );
        let state = AppState::new(ServiceInfo::default(), Arc::new(TestHealthChecker))
            .with_auth_service(Arc::new(StaticAuthService))
            .with_run_lifecycle_service(lifecycle);

        let (log, _guard) = capture_callback_logs();
        let error = post_tool_result_handler(
            Extension(RequestTrace {
                request_id: "trace-cross-session-tool-result".into(),
            }),
            State(state.clone()),
            HeaderMap::new(),
            Json(astra_thin_client::ToolResultRequest::new_with_hash(
                astra_thin_client::ToolResultRequestParts {
                    session_id: "sess-forged".into(),
                    run_id: "run-owned".into(),
                    turn_chain_id: "chain-owned".into(),
                    request_id: "req-forged".into(),
                    edge_agent_id: "edge-a".into(),
                    status: "completed".into(),
                    output: "forged result".into(),
                    duration_ms: 12,
                    tool_result_fields: None,
                },
            )),
        )
        .await
        .expect_err("a run cannot receive a tool result through another session identity");

        let logs = std::fs::read_to_string(log.path()).unwrap();
        assert!(logs.contains("target_lookup_ms="), "{logs}");
        assert!(!logs.contains("dispatch_delivery_ms="));
        assert!(!logs.contains("req-forged"));
        assert_eq!(error.0, StatusCode::NOT_FOUND);
        assert!(state.edge_callback_ledger.lock().await.is_empty());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn approval_handler_rejects_empty_run_id() {
        let state = AppState::new(ServiceInfo::default(), Arc::new(TestHealthChecker))
            .with_auth_service(Arc::new(StaticAuthService));

        let err = post_approval_respond_handler(
            Extension(RequestTrace {
                request_id: "trace-approval-empty-run".into(),
            }),
            State(state.clone()),
            HeaderMap::new(),
            Json(astra_thin_client::ApprovalRespondRequest {
                request_id: "req-empty-run".into(),
                decision: astra_thin_client::ApprovalDecision::Allow,
                reason: None,
                session_id: "sess-empty-run".into(),
                run_id: String::new(),
                tool_name: Some("write_file".into()),
                approval_kind: Some(astra_thin_client::ApprovalKind::Explicit),
            }),
        )
        .await
        .expect_err("approval response without run_id must be rejected");

        assert_eq!(err.0, StatusCode::BAD_REQUEST);
        assert!(
            state.edge_callback_ledger.lock().await.is_empty(),
            "invalid approval response must not populate same-pod ledger"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn approval_handler_rejects_run_from_another_session_without_side_effects() {
        let state = approval_callback_state("run-owned", "session-owned");

        let err = post_approval_respond_handler(
            Extension(RequestTrace {
                request_id: "trace-approval-mismatch".into(),
            }),
            State(state.clone()),
            HeaderMap::new(),
            Json(astra_thin_client::ApprovalRespondRequest {
                request_id: "request-mismatch".into(),
                decision: astra_thin_client::ApprovalDecision::Allow,
                reason: None,
                session_id: "session-not-owned-by-run".into(),
                run_id: "run-owned".into(),
                tool_name: Some("write_file".into()),
                approval_kind: Some(astra_thin_client::ApprovalKind::Standard),
            }),
        )
        .await
        .expect_err("run/session mismatch must be rejected before recording a decision");

        assert_eq!(err.0, StatusCode::NOT_FOUND);
        assert!(
            state.edge_callback_ledger.lock().await.is_empty(),
            "mismatched approval target must not enter the local callback ledger"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn approval_handler_rejects_unknown_request_without_recording_a_decision() {
        let state = approval_callback_state("run-known", "session-known");

        let err = post_approval_respond_handler(
            Extension(RequestTrace {
                request_id: "trace-approval-unknown".into(),
            }),
            State(state.clone()),
            HeaderMap::new(),
            Json(astra_thin_client::ApprovalRespondRequest {
                request_id: "unknown-request".into(),
                decision: astra_thin_client::ApprovalDecision::Allow,
                reason: None,
                session_id: "session-known".into(),
                run_id: "run-known".into(),
                tool_name: Some("write_file".into()),
                approval_kind: Some(astra_thin_client::ApprovalKind::Standard),
            }),
        )
        .await
        .expect_err("an approval response must name an existing durable request");

        assert_eq!(err.0, StatusCode::NOT_FOUND);
        assert!(state.edge_callback_ledger.lock().await.is_empty());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn approval_handler_rejects_tool_mismatch_without_overwriting_request_identity() {
        let state = approval_callback_state_with_required(
            "run-tool-match",
            "session-tool-match",
            "request-tool-match",
            "approval_required",
            json!({
                "request_id": "request-tool-match",
                "tool": "bash",
                "approval_kind": "standard",
                "delivery": "durable",
            }),
        );

        let err = post_approval_respond_handler(
            Extension(RequestTrace {
                request_id: "trace-approval-tool-mismatch".into(),
            }),
            State(state.clone()),
            HeaderMap::new(),
            Json(astra_thin_client::ApprovalRespondRequest {
                request_id: "request-tool-match".into(),
                decision: astra_thin_client::ApprovalDecision::Allow,
                reason: None,
                session_id: "session-tool-match".into(),
                run_id: "run-tool-match".into(),
                tool_name: Some("write_file".into()),
                approval_kind: Some(astra_thin_client::ApprovalKind::Standard),
            }),
        )
        .await
        .expect_err("approval response must retain the request's canonical tool identity");

        assert_eq!(err.0, StatusCode::CONFLICT);
        assert!(state.edge_callback_ledger.lock().await.is_empty());
    }

    #[test]
    fn tool_result_hash_mismatch_is_rejected() {
        let body = astra_thin_client::ToolResultRequest {
            session_id: "sess-1".to_string(),
            run_id: "run-1".to_string(),
            turn_chain_id: "chain-1".to_string(),
            request_id: "req-1".to_string(),
            edge_agent_id: "test-agent".to_string(),
            status: "completed".to_string(),
            output: "actual".to_string(),
            duration_ms: 1,
            result_hash: "wrong".to_string(),
            tool_result_fields: None,
        };
        assert_eq!(
            super::validate_tool_result_request(&body),
            Err("tool result result_hash does not match payload")
        );
    }

    #[test]
    fn tool_result_hash_matching_payload_is_accepted() {
        let body = astra_thin_client::ToolResultRequest::new_with_hash(
            astra_thin_client::ToolResultRequestParts {
                session_id: "sess-1".to_string(),
                run_id: "run-1".to_string(),
                turn_chain_id: "chain-1".to_string(),
                request_id: "req-1".to_string(),
                edge_agent_id: "test-agent".to_string(),
                status: "completed".to_string(),
                output: "actual".to_string(),
                duration_ms: 1,
                tool_result_fields: None,
            },
        );
        assert_eq!(super::validate_tool_result_request(&body), Ok(()));
    }

    #[test]
    fn legacy_tool_result_hash_is_rejected_without_fallback() {
        let mut body = astra_thin_client::ToolResultRequest::new_with_hash(
            astra_thin_client::ToolResultRequestParts {
                session_id: "sess-1".to_string(),
                run_id: "run-1".to_string(),
                turn_chain_id: "chain-1".to_string(),
                request_id: "req-1".to_string(),
                edge_agent_id: "test-agent".to_string(),
                status: "completed".to_string(),
                output: "actual".to_string(),
                duration_ms: 1,
                tool_result_fields: None,
            },
        );
        let mut legacy = Sha256::new();
        for part in [
            &body.session_id,
            &body.run_id,
            &body.turn_chain_id,
            &body.request_id,
        ] {
            legacy.update(part.as_bytes());
            legacy.update(b":");
        }
        legacy.update(body.output.as_bytes());
        // The v1 format omitted the producer and executor-owned fields.
        // Assigning its digest proves admission has no compatibility path.
        body.result_hash = format!("{:x}", legacy.finalize());

        assert_eq!(
            super::validate_tool_result_request(&body),
            Err("tool result result_hash does not match payload")
        );
    }

    #[test]
    fn tool_result_hash_rejects_tampered_receipt_metadata() {
        let mut body = astra_thin_client::ToolResultRequest::new_with_hash(
            astra_thin_client::ToolResultRequestParts {
                session_id: "sess-1".to_string(),
                run_id: "run-1".to_string(),
                turn_chain_id: "chain-1".to_string(),
                request_id: "req-1".to_string(),
                edge_agent_id: "test-agent".to_string(),
                status: "completed".to_string(),
                output: "actual".to_string(),
                duration_ms: 1,
                tool_result_fields: Some(serde_json::Map::from_iter([(
                    "workspace_observation_receipt".to_string(),
                    serde_json::json!({"schema": "workspace_observation_receipt.v2"}),
                )])),
            },
        );
        body.tool_result_fields
            .as_mut()
            .expect("fixture includes metadata")
            .insert(
                "workspace_observation_receipt".to_string(),
                serde_json::json!({"schema": "forged"}),
            );
        assert_eq!(
            super::validate_tool_result_request(&body),
            Err("tool result result_hash does not match payload")
        );
    }

    #[test]
    fn tool_result_control_fields_are_closed_world() {
        let mut body = astra_thin_client::ToolResultRequest::new_with_hash(
            astra_thin_client::ToolResultRequestParts {
                session_id: "sess-1".to_string(),
                run_id: "run-1".to_string(),
                turn_chain_id: "chain-1".to_string(),
                request_id: "req-1".to_string(),
                edge_agent_id: "edge-a".to_string(),
                status: "completed".to_string(),
                output: "actual".to_string(),
                duration_ms: 1,
                tool_result_fields: None,
            },
        );
        body.status = "AWS_SECRET_KEY=abcdefghijklmnopqrstuvwxyz0123456789".to_string();
        body.result_hash = astra_thin_client::ToolResultRequest::compute_result_hash(
            astra_thin_client::ToolResultHashParts {
                session_id: &body.session_id,
                run_id: &body.run_id,
                turn_chain_id: &body.turn_chain_id,
                request_id: &body.request_id,
                edge_agent_id: &body.edge_agent_id,
                status: &body.status,
                output: &body.output,
                duration_ms: body.duration_ms,
                tool_result_fields: body.tool_result_fields.as_ref(),
            },
        );
        assert_eq!(
            super::validate_tool_result_request(&body),
            Err("tool result status is invalid")
        );

        body.status = "completed".to_string();
        body.edge_agent_id = "AKIAIOSFODNN7EXAMPLE".to_string();
        assert_eq!(
            super::validate_tool_result_request(&body),
            Err("tool result edge_agent_id is invalid")
        );
    }

    #[test]
    fn tool_result_skipped_is_rejected_without_an_original_terminal_outcome() {
        let body = astra_thin_client::ToolResultRequest::new_with_hash(
            astra_thin_client::ToolResultRequestParts {
                session_id: "sess-skipped".to_string(),
                run_id: "run-skipped".to_string(),
                turn_chain_id: "chain-skipped".to_string(),
                request_id: "req-skipped".to_string(),
                edge_agent_id: "edge-skipped".to_string(),
                status: "skipped".to_string(),
                output: "Duplicate call skipped".to_string(),
                duration_ms: 0,
                tool_result_fields: Some(serde_json::Map::from_iter([(
                    "disposition".to_string(),
                    serde_json::json!("suppressed"),
                )])),
            },
        );

        assert_eq!(
            super::validate_tool_result_request(&body),
            Err("tool result status is invalid")
        );
    }

    #[test]
    fn tool_result_status_contract_accepts_every_terminal_outcome() {
        for status in [
            "completed",
            "failed",
            "partial_failure",
            "denied",
            "rejected",
            "cancelled",
            "interrupted",
            "timeout",
        ] {
            let body = astra_thin_client::ToolResultRequest::new_with_hash(
                astra_thin_client::ToolResultRequestParts {
                    session_id: "sess-terminal".to_string(),
                    run_id: "run-terminal".to_string(),
                    turn_chain_id: "chain-terminal".to_string(),
                    request_id: format!("req-{status}"),
                    edge_agent_id: "edge-terminal".to_string(),
                    status: status.to_string(),
                    output: "terminal result".to_string(),
                    duration_ms: 1,
                    tool_result_fields: None,
                },
            );
            assert_eq!(
                super::validate_tool_result_request(&body),
                Ok(()),
                "status {status} must remain aligned with runtime semantics"
            );
        }
    }

    #[test]
    fn tool_result_status_contract_rejects_aliases_and_suppressed_duplicates() {
        for status in [
            "success",
            "ok",
            "error",
            "timed_out",
            "skipped",
            " COMPLETED ",
        ] {
            let body = astra_thin_client::ToolResultRequest::new_with_hash(
                astra_thin_client::ToolResultRequestParts {
                    session_id: "sess-invalid".to_string(),
                    run_id: "run-invalid".to_string(),
                    turn_chain_id: "chain-invalid".to_string(),
                    request_id: format!("req-{status}"),
                    edge_agent_id: "edge-invalid".to_string(),
                    status: status.to_string(),
                    output: "ambiguous result".to_string(),
                    duration_ms: 1,
                    tool_result_fields: None,
                },
            );
            assert_eq!(
                super::validate_tool_result_request(&body),
                Err("tool result status is invalid"),
                "non-canonical status {status:?} must fail closed"
            );
        }
    }
}
