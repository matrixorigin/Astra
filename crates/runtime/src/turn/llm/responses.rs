//! Responses execution under the ordinary inference-attempt owner.
use super::*;
use astra_core::error_kind::{
    ProviderFieldState, ProviderPolicy, ProviderStreamDiagnostic,
    StreamDeliveryEvidence as Delivery,
};
use astra_core::model_wire::responses::{
    ResponseAccumulator, ResponseOutput, ResponsesStreamError, recognized_stream_diagnostic,
    temporary_server_error_code,
};

#[cfg(test)]
#[path = "responses/tests.rs"]
mod tests;

pub(super) fn error(kind: astra_core::ErrorKind, code: &str) -> astra_core::ClassifiedError {
    let message = match code {
        "unsupported_responses_generation_settings" => {
            "The selected model cannot use the requested generation settings".to_string()
        }
        "unsupported_responses_reasoning_control" => {
            "The selected model does not support the requested reasoning setting".to_string()
        }
        "unsupported_responses_input" => "The selected model cannot process this input".to_string(),
        "responses_continuation_scope_changed" => {
            "The model configuration changed during this turn. Start a new turn to continue."
                .to_string()
        }
        "responses_continuation_incomplete" => INCOMPLETE_TOOL_CONTINUATION_MESSAGE.to_string(),
        "response_interrupted" | "response_completion_missing" => {
            "The model stream ended before the response was complete.".to_string()
        }
        "responses_continuation_history_incomplete" => {
            astra_core::model_wire::responses::CONTINUATION_HISTORY_INCOMPLETE.to_string()
        }
        "responses_reasoning_continuation_missing" | "responses_invalid_output" => {
            "The selected model returned an incomplete response. Check the model configuration or choose another model."
                .to_string()
        }
        "provider_rate_limited" => {
            "The model provider is rate limiting requests. Try again later or choose another model."
                .to_string()
        }
        "auth" => "The model provider rejected its credentials.".to_string(),
        "provider_quota_exhausted" => {
            "The model provider account balance or quota is exhausted.".to_string()
        }
        RESPONSES_POLICY_REFUSAL => ProviderPolicy::Cybersecurity.message().to_owned(),
        "provider_incomplete" => {
            "The model provider reported an incomplete response.".to_string()
        }
        "server_error" => "The model provider reported a temporary response failure.".to_string(),
        "provider_failed" => "The model provider reported a response failure. Try again or choose another model.".to_string(),
        _ => format!("Model request failed: {code}"),
    };
    astra_core::ClassifiedError::new(kind, message)
        .with_details_json(json!({"source":"responses","code":code}).to_string())
}

/// Provider prose can contain credentials or shared account usage. Only the
/// dimension on the same structured rate-limit error is safe to describe.
fn rate_limit_dimension(event: &Value) -> Option<&'static str> {
    let error = [event.pointer("/response/error"), event.get("error")]
        .into_iter()
        .flatten()
        .find(|error| error.get("code").and_then(Value::as_str).is_some())?;
    let code = error.get("code").and_then(Value::as_str)?;
    if !matches!(
        astra_core::model_wire::responses::provider_error(code),
        Some(("provider_rate_limited", _))
    ) {
        return None;
    }
    match error.get("type").and_then(Value::as_str) {
        Some("tokens") => Some("tokens"),
        Some("requests") => Some("requests"),
        _ => None,
    }
}

fn rate_limit_error(event: &Value) -> astra_core::ClassifiedError {
    let mut classified = error(astra_core::ErrorKind::RateLimit, "provider_rate_limited");
    classified.message = match rate_limit_dimension(event) {
        Some("tokens") => "The model provider reported a token rate limit. Requests include conversation context and tools. Try again later, check the provider limit, or choose another model.",
        Some("requests") => "The model provider reported a request rate limit. Try again later, check the provider limit, or choose another model.",
        _ => return classified,
    }
    .to_string();
    classified
}
pub(super) fn credential_error(
    value: (
        axum::http::StatusCode,
        axum::Json<astra_core::ErrorResponse>,
    ),
) -> astra_core::ClassifiedError {
    let code = value
        .1
        .0
        .error_code
        .as_deref()
        .unwrap_or("model_connection_unavailable");
    let kind = if value.0 == axum::http::StatusCode::CONFLICT {
        astra_core::ErrorKind::Auth
    } else {
        provider_http_error_kind(value.0.as_u16(), code)
    };
    error(kind, code)
}

/// Only closed, local codes cross the durable subrun boundary. The parent gets
/// Display, not details_json, so keep the stage and reason in both projections.
fn projection_error(
    cause: &str,
    stage: &'static str,
    subscription: bool,
) -> astra_core::ClassifiedError {
    use astra_core::model_wire::responses as codec;
    let incomplete = "responses_continuation_incomplete";
    let (code, reason) = match cause {
        codec::CONTINUATION_SCOPE_CHANGED => {
            ("responses_continuation_scope_changed", "scope_changed")
        }
        codec::CONTINUATION_HISTORY_INCOMPLETE => (
            "responses_continuation_history_incomplete",
            "history_incomplete",
        ),
        codec::MISSING_RESULT => (incomplete, "missing_result"),
        codec::DUPLICATE_RESULT => (incomplete, "duplicate_result"),
        codec::UNMATCHED_RESULT => (incomplete, "unmatched_result"),
        codec::DUPLICATE_CALL_ID => (incomplete, "duplicate_call_id"),
        codec::CALL_MISMATCH => (incomplete, "call_mismatch"),
        codec::CONTINUATION_INCOMPLETE => (incomplete, "incomplete_continuation"),
        _ if stage == "active_continuation" => (incomplete, "invalid_continuation"),
        _ if subscription => ("unsupported_subscription_input", "unsupported_input"),
        _ => ("unsupported_responses_input", "unsupported_input"),
    };
    let mut classified = error(astra_core::ErrorKind::InvalidRequest, code);
    classified.message = format!("[responses:{stage}:{reason}] {}", classified.message);
    classified.with_details_json(
        json!({"source":"responses", "code":code, "stage":stage, "reason":reason}).to_string(),
    )
}

fn validated_history(
    messages: &[Value],
    provider: &str,
    cache: Option<CacheCapability>,
    model: &str,
    scope: &str,
    verified_origin: bool,
) -> Result<Vec<Value>, astra_core::ClassifiedError> {
    // Runtime context becomes user-role input on the wire. It must not turn
    // an incomplete active group into a recoverable previous human turn.
    let active_start = messages
        .iter()
        .rposition(astra_turn_types::is_human_user_message)
        .map_or(0, |index| index + 1);
    astra_core::model_wire::responses::validate_active_continuations_with_foreign(
        &messages[active_start..],
        model,
        scope,
        astra_turn_core::tool::args::shape::provider_tool_call_id,
        |message| verified_origin && message[crate::turn::llm::model_origin::FOREIGN_GROUP] == true,
    )
    .map_err(|cause| projection_error(&cause, "active_continuation", false))?;
    Ok(consolidate_system_messages_for_protocol(
        messages,
        provider,
        cache,
        LlmProviderProtocol::OpenAiResponses,
    ))
}

/// Server budget planning consumes the disposable model-origin projection.
/// Dispatch independently re-verifies its origin before preparing a request.
pub(crate) fn project_responses_input(
    history: &[Value],
    provider: &str,
    cache: Option<CacheCapability>,
    model: &str,
    scope: &str,
    verified_origin: bool,
) -> Result<Vec<Value>, astra_core::ClassifiedError> {
    let wire = validated_history(history, provider, cache, model, scope, verified_origin)?;
    let mut items = Vec::new();
    astra_core::model_wire::responses::visit_input_items(model, &wire, scope, |item| {
        items.push(item)
    })
    .map_err(|cause| projection_error(&cause, "input_projection", false))?;
    Ok(items)
}

pub(super) fn prepare(
    call: LlmCall<'_>,
    tool_choice: RuntimeToolChoice,
    started: Instant,
    verified_origin: bool,
) -> Result<PreparedStreamingCall<'_>, astra_core::ClassifiedError> {
    if call.cache_capability.is_some_and(|capability| {
        matches!(
            capability.protocol,
            astra_turn_core::cache_placement::CacheProtocol::MarkerExplicit
                | astra_turn_core::cache_placement::CacheProtocol::BedrockCachePoint
        )
    }) {
        return Err(error(
            astra_core::ErrorKind::ContractViolation,
            "unsupported_responses_cache_placement",
        ));
    }
    if let Some(credential) = call.route.subscription {
        let fixed_base = credential.api_base().map_err(credential_error)?;
        if call.route.base_url != fixed_base || call.route.completions_url_override.is_some() {
            return Err(error(
                astra_core::ErrorKind::ContractViolation,
                "subscription_endpoint_mismatch",
            ));
        }
    } else if call.route.completions_url_override.is_some() {
        return Err(error(
            astra_core::ErrorKind::ContractViolation,
            "responses_endpoint_override_unsupported",
        ));
    }
    let scope = call
        .route
        .subscription
        .map(|credential| credential.connection_id())
        .or(call.route.response_scope)
        .ok_or_else(|| {
            error(
                astra_core::ErrorKind::ContractViolation,
                "response_scope_missing",
            )
        })?;
    if call
        .route
        .request_body_overrides
        .is_some_and(|values| !values.is_empty())
        || call.route.fixed_temperature.is_some()
        || (call.route.subscription.is_none() && call.temperature.is_some())
    {
        return Err(error(
            astra_core::ErrorKind::InvalidRequest,
            if call.route.subscription.is_some() {
                "unsupported_subscription_generation_settings"
            } else {
                "unsupported_responses_generation_settings"
            },
        ));
    }
    let api_off = call.route.subscription.is_none()
        && matches!(call.thinking, ThinkingConfig::Off)
        && call
            .route
            .supported_reasoning_efforts
            .is_some_and(|efforts| efforts.iter().any(|effort| effort == "none"));
    if !(matches!(
        call.thinking,
        ThinkingConfig::ModelDefault | ThinkingConfig::Adaptive { .. }
    ) || api_off)
        || matches!(call.thinking, ThinkingConfig::Adaptive { .. })
            && (call.route.thinking_protocol
                != Some(astra_core::model_wire::thinking::ThinkingProtocol::ResponsesReasoning)
                || call.route.subscription.is_some()
                    && call.route.supported_reasoning_efforts.is_none())
    {
        return Err(error(
            astra_core::ErrorKind::InvalidRequest,
            if call.route.subscription.is_some() {
                "unsupported_subscription_reasoning_control"
            } else {
                "unsupported_responses_reasoning_control"
            },
        ));
    }
    call.validate_declared_reasoning()?;
    let model = call.route.wire_model_name.unwrap_or(call.route.model_name);
    let messages = validated_history(
        call.messages,
        call.route.provider,
        call.cache_capability,
        model,
        scope,
        verified_origin,
    )?;
    let mut tools = call.tools.to_vec();
    for tool in &mut tools {
        strip_internal_schema_extensions(tool);
    }
    let mut body = astra_core::model_wire::responses::request(
        model,
        &messages,
        Some(&tools),
        scope,
        matches!(tool_choice, RuntimeToolChoice::None),
        call.max_output_tokens,
    )
    .map_err(|cause| {
        projection_error(
            &cause,
            "request_encoding",
            call.route.subscription.is_some(),
        )
    })?;
    call.thinking.apply_openai_protocol(
        &mut body,
        astra_core::model_wire::thinking::ThinkingProtocol::ResponsesReasoning,
    );
    if api_off {
        body["reasoning"] = json!({"effort":"none"});
    }
    let declared_tool_names = call
        .tools
        .iter()
        .filter_map(tool_schema_name)
        .filter_map(canonical_valid_tool_name)
        .map(str::to_owned)
        .collect::<HashSet<_>>();
    let authorized_tool_names = if matches!(tool_choice, RuntimeToolChoice::None) {
        HashSet::new()
    } else {
        declared_tool_names.clone()
    };
    let judgment_provenance = discrete_judgment_provenance(&call);
    let request = PreparedProviderRequest::from_json_with_cache_capability(
        &body,
        LlmProviderProtocol::OpenAiResponses,
        call.cache_capability,
    )?;
    let url = astra_core::model_wire::responses::endpoint_url(call.route.base_url);
    Ok(PreparedStreamingCall {
        purpose: call.purpose,
        route: call.route,
        request,
        cache_capability: call.cache_capability,
        wire_output_limit: provider_request_output_limit(&body),
        authorized_tool_names,
        declared_tool_names,
        url,
        judgment_provenance,
        preparation_elapsed: started.elapsed(),
    })
}

fn normalized_usage(
    raw: &serde_json::Map<String, serde_json::Value>,
) -> (
    serde_json::Map<String, serde_json::Value>,
    crate::turn::token_usage::TokenUsagePresence,
) {
    crate::turn::token_usage::parse_usage(crate::turn::token_usage::UsageDialect::OpenAi, raw)
        .map(|(usage, presence)| (usage.to_qualified_json_map(presence), presence))
        .unwrap_or_default()
}

use astra_turn_types::token_usage::responses_usage_update as usage_update;

type UsageSnapshot = (
    crate::turn::token_usage::TokenUsage,
    crate::turn::token_usage::TokenUsagePresence,
);

fn observe_with_usage(
    accumulator: &mut ResponseAccumulator,
    event: &serde_json::Value,
    reported: &mut serde_json::Map<String, serde_json::Value>,
    latest: &mut Option<UsageSnapshot>,
    observer: Option<(&dyn super::ProviderAttemptObserver, u32)>,
) -> Result<Option<(String, bool)>, ResponsesStreamError> {
    let observed = accumulator.observe(event);
    // The codec captures usage even when a typed failed/incomplete event
    // returns an error, but it rejects a missing event type before capture.
    if event["type"].as_str().is_some()
        && let Some(raw) = event
            .pointer("/response/usage")
            .and_then(serde_json::Value::as_object)
    {
        let previous = latest.map(|(_, presence)| presence).unwrap_or_default();
        if let Some(snapshot) =
            crate::turn::token_usage::update_openai_usage(reported, &usage_update(raw), previous)
        {
            *latest = Some(snapshot);
            if let Some((observer, attempt)) = observer {
                observer.note_usage_snapshot(attempt, snapshot.0, snapshot.1);
            }
        }
    }
    observed
}

fn result(
    output: ResponseOutput,
    connection: &str,
    model: &str,
    display_model: &str,
    latest_usage: Option<(
        crate::turn::token_usage::TokenUsage,
        crate::turn::token_usage::TokenUsagePresence,
    )>,
) -> LlmCallResult {
    let continuation = (output.finish_reason.as_deref() != Some("length"))
        .then(|| output.continuation(connection, model));
    let (usage, presence) = latest_usage
        .map(|(usage, presence)| (usage.to_qualified_json_map(presence), presence))
        .unwrap_or_else(|| normalized_usage(&output.usage));
    let finish_reason = output.finish_reason.clone().unwrap_or_else(|| {
        if output.tool_calls.is_empty() {
            "stop".to_owned()
        } else {
            "tool_calls".to_owned()
        }
    });
    LlmCallResult {
        provider_continuation: continuation,
        response_id: output.response_id,
        full_text: output.text,
        reasoning: output.reasoning,
        tool_calls: output.tool_calls,
        usage,
        usage_presence: presence,
        model_used: display_model.into(),
        finish_reason: Some(finish_reason),
        ..Default::default()
    }
}

fn interrupted_stream(reason: &'static str) -> astra_core::ClassifiedError {
    let code = if matches!(reason, "eof_before_terminal" | "done_before_terminal") {
        "response_completion_missing"
    } else {
        "response_interrupted"
    };
    attach_provider_stream_event(error(astra_core::ErrorKind::StreamTransport, code), reason)
}

fn stream_error_statuses(event: &Value) -> impl Iterator<Item = &Value> {
    [event, &event["error"], &event["response"]["error"]]
        .into_iter()
        .flat_map(|source| [&source["status"], &source["status_code"]])
        .filter(|status| !status.is_null())
}

fn stream_error_status(event: &Value) -> Option<u16> {
    let mut statuses = stream_error_statuses(event);
    let first = statuses.next()?;
    let status = first.as_u64()?;
    ((400..=599).contains(&status) && statuses.all(|other| other == first)).then_some(status as u16)
}

/// All supplied machine codes and statuses must agree that a failure is
/// temporary; a conflicting authentication or other terminal signal forbids
/// recovery even when the parser selected a server-error code first.
fn consistent_temporary_stream_error(event: &Value) -> bool {
    let codes = [
        "/code",
        "/error/code",
        "/error/type",
        "/response/error/code",
        "/response/error/type",
    ];
    codes.into_iter().all(|pointer| {
        event.pointer(pointer).is_none_or(|value| {
            value.is_null()
                || value
                    .as_str()
                    .and_then(temporary_server_error_code)
                    .is_some()
        })
    }) && stream_error_statuses(event).all(|value| {
        value
            .as_u64()
            .is_some_and(|status| (500..600).contains(&status))
    })
}

// A policy refusal is still a provider failure. Only the specific machine
// code without contrary facts qualifies for a single delayed attempt.
fn cooldown_refusal(event: &Value, failure: &ResponsesStreamError) -> bool {
    matches!(failure, ResponsesStreamError::Provider(Some(code)) if code == "cyber_policy")
        && event["type"] == "error"
        && event.get("response").is_none()
        && stream_error_statuses(event).next().is_none()
        && ["/code", "/error/code"].iter().all(|path| {
            event
                .pointer(path)
                .is_none_or(|v| v.is_null() || v == "cyber_policy")
        })
        && (event["error"]["type"].is_null()
            || event["error"]["type"]
                .as_str()
                .and_then(recognized_stream_diagnostic)
                == Some("invalid_request_error"))
}

fn classify_stream_failure(
    event: &Value,
    failure: &ResponsesStreamError,
    direct_provider: bool,
) -> astra_core::ClassifiedError {
    use astra_core::ErrorKind;
    if let Some((code, status)) = failure.mapped() {
        if direct_provider && code == "provider_rate_limited" {
            return rate_limit_error(event);
        }
        return error(provider_http_error_kind(status, code), code);
    }
    let code = match failure {
        ResponsesStreamError::Provider(code) => code.as_deref(),
        ResponsesStreamError::Codec(reason) => return error(ErrorKind::StreamTransport, reason),
    };
    let incomplete = event["type"] == "response.incomplete";
    if direct_provider {
        if let Some(kind) = failure.access_error_kind() {
            return error(kind, kind.as_str());
        }
        // Some gateways report only an embedded HTTP status on a
        // successful SSE connection. Never infer transience from prose or
        // the outer HTTP 200. The recovery owner still requires clean EOF
        // before output and a remaining recovery attempt.
        let temporary_status = code.is_none()
            && event["type"] == "error"
            && event["response"]["error"].is_null()
            && matches!(stream_error_status(event), Some(502..=504));
        if !incomplete
            && (code.and_then(temporary_server_error_code).is_some() || temporary_status)
            && consistent_temporary_stream_error(event)
        {
            return error(ErrorKind::ServerError, "server_error");
        }
    }
    error(
        ErrorKind::ProviderFailure,
        if incomplete {
            "provider_incomplete"
        } else {
            "provider_failed"
        },
    )
}

// Correlate opaque machine labels within one process without persisting the
// labels or a reusable dictionary hash. Never include provider messages.
fn label_fingerprint(labels: &[(u8, &str)]) -> Option<u64> {
    use hmac::{Hmac, Mac};
    static KEY: std::sync::OnceLock<uuid::Uuid> = std::sync::OnceLock::new();
    if labels.is_empty() {
        return None;
    }
    let key = KEY.get_or_init(uuid::Uuid::new_v4);
    let mut mac = Hmac::<sha2::Sha256>::new_from_slice(key.as_bytes()).expect("valid HMAC key");
    for (field, label) in labels {
        mac.update(&[*field]);
        mac.update(label.as_bytes());
    }
    // Exact even through JSON clients using doubles.
    Some(u64::from_be_bytes(mac.finalize().into_bytes()[..8].try_into().unwrap()) >> 12)
}

fn stream_rejection_diagnostics<'a>(
    route: &LlmExecutionRoute<'_>,
    lease: Option<&astra_services::chatgpt::CredentialLease>,
    request_id: Option<&str>,
    event: &'a Value,
    direct_http: bool,
) -> ProviderStreamDiagnostic {
    let response = &event["response"];
    let incomplete_reason =
        (event["type"] == "response.incomplete").then(|| &response["incomplete_details"]["reason"]);
    let codes = [
        &response["error"]["code"],
        &event["error"]["code"],
        &event["code"],
    ];
    // The top-level type describes the event, never the provider error.
    let types = [&response["error"]["type"], &event["error"]["type"]];
    let code = codes
        .into_iter()
        .find(|v| !v.is_null())
        .or_else(|| incomplete_reason.filter(|v| *v == "content_filter"));
    let error_type = types.into_iter().find(|v| !v.is_null());

    // Projection preserves field precedence. A policy explanation also needs
    // agreement from all other policy labels, even ones hidden by redaction.
    let policy_of = |v: &Value| v.as_str().and_then(ProviderPolicy::from_label);
    let policy = code
        .and_then(policy_of)
        .or_else(|| error_type.and_then(policy_of))
        .filter(|candidate| {
            codes
                .into_iter()
                .chain(types)
                .chain(incomplete_reason)
                .filter_map(policy_of)
                .all(|other| other == *candidate)
        });

    let project = provider_diagnostic_projector(route, lease.map(|l| l.bearer()));
    let mut opaque = Vec::new();
    let mut field = |index, raw: Option<&'a Value>| {
        use ProviderFieldState::*;
        let Some(raw) = raw else {
            return Missing;
        };
        let Some(text) = raw.as_str().filter(|s| !s.trim().is_empty()) else {
            return Malformed;
        };
        let Some(label) = recognized_stream_diagnostic(text) else {
            if text.len() <= 128
                && text
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-' | b'.'))
            {
                if project(text, 128).as_deref() != Some(text) {
                    return Filtered;
                }
                opaque.push((index, text));
            }
            return Unrecognized;
        };
        match project(label, 128) {
            Some(safe) if safe == label => Recognized(safe),
            _ => Filtered,
        }
    };
    let event_status = stream_error_status(event);
    let diagnostics = ProviderStreamDiagnostic {
        code: field(0, code),
        error_type: field(1, error_type),
        policy,
        event_status,
        fingerprint: label_fingerprint(&opaque),
    };
    if !tracing::enabled!(target: "astra_runtime::llm_client", tracing::Level::WARN) {
        return diagnostics;
    }
    let event_type = match event["type"].as_str() {
        Some("error") => "error",
        Some("response.failed") => "response.failed",
        Some("response.incomplete") => "response.incomplete",
        _ => "<unavailable>",
    };
    let safe_request_id =
        request_id.and_then(|id| safe_provider_request_id(id, route, lease.map(|l| l.bearer())));
    // Only the direct HTTP owner has the original route for credential filtering.
    // Keep provider prose out of the durable diagnostic and all recovery decisions.
    let error = event
        .pointer("/response/error")
        .filter(|v| v.is_object())
        .or_else(|| event.get("error").filter(|v| v.is_object()));
    let field = |key: &str, limit| {
        if !direct_http {
            return None;
        }
        error
            .and_then(|v| v.get(key))
            .filter(|v| !v.is_null())
            .or_else(|| if key == "type" { None } else { event.get(key) })
            .and_then(Value::as_str)
            .filter(|text| !text.trim_start().starts_with(['<', '{', '[']))
            .and_then(|text| project(text, limit))
    };
    tracing::warn!(
        target: "astra_runtime::llm_client",
        provider_request_id = safe_request_id.as_deref().unwrap_or(""),
        event_type,
        upstream_status = event_status,
        policy = diagnostics.policy_message(),
        provider_error_fingerprint = diagnostics.fingerprint,
        upstream_code = field("code", 128).as_deref().unwrap_or(diagnostics.code.description()),
        upstream_type = field("type", 128).as_deref().unwrap_or(diagnostics.error_type.description()),
        upstream_message = field("message", 512),
        "Responses stream reported a provider error"
    );
    diagnostics
}

fn only_fields(value: &Value, allowed: &[&str]) -> bool {
    value
        .as_object()
        .is_some_and(|fields| fields.keys().all(|key| allowed.contains(&key.as_str())))
}

fn optional_string(value: &Value, key: &str) -> bool {
    value
        .get(key)
        .is_none_or(|field| field.is_null() || field.is_string())
}

fn optional_reasoning_parts(item: &Value, key: &str, part_type: &str) -> bool {
    item.get(key).is_none_or(|field| {
        field.is_null()
            || field.as_array().is_some_and(|parts| {
                parts.iter().all(|part| {
                    only_fields(part, &["type", "text"])
                        && part["type"] == part_type
                        && part["text"].is_string()
                })
            })
    })
}

/// An empty assistant message is metadata, not visible text or a tool selection.
fn response_item_before_output(item: &Value) -> bool {
    let status = &item["status"];
    if !status.is_null() && status != "in_progress" && status != "completed" {
        return false;
    }
    match item["type"].as_str() {
        Some("reasoning") => {
            only_fields(
                item,
                &[
                    "id",
                    "type",
                    "status",
                    "summary",
                    "content",
                    "encrypted_content",
                ],
            ) && optional_string(item, "id")
                && optional_string(item, "encrypted_content")
                && optional_reasoning_parts(item, "summary", "summary_text")
                && optional_reasoning_parts(item, "content", "reasoning_text")
        }
        Some("message") => {
            only_fields(item, &["id", "type", "role", "status", "phase", "content"])
                && optional_string(item, "id")
                && optional_string(item, "phase")
                && item["role"] == "assistant"
                && item["content"].as_array().is_some_and(Vec::is_empty)
        }
        _ => false,
    }
}

// Both tool families are required when usage is supplied. Only the
// output breakdown and cache counters can be omitted or null.
fn zero_tool_usage(value: &Value) -> bool {
    let zero = |v: &Value| v.as_u64() == Some(0);
    let details =
        |v: &Value, keys: [&str; 2]| only_fields(v, &keys) && keys.iter().all(|key| zero(&v[*key]));
    let web = &value["web_search"];
    let image = &value["image_gen"];
    let tokens = ["image_tokens", "text_tokens"];
    only_fields(value, &["web_search", "image_gen"])
        && only_fields(web, &["num_requests"])
        && zero(&web["num_requests"])
        && only_fields(
            image,
            &[
                "input_tokens",
                "output_tokens",
                "total_tokens",
                "input_tokens_details",
                "output_tokens_details",
                "cached_tokens",
                "cached_tokens_details",
            ],
        )
        && zero(&image["input_tokens"])
        && zero(&image["output_tokens"])
        && zero(&image["total_tokens"])
        && details(&image["input_tokens_details"], tokens)
        && (image["output_tokens_details"].is_null()
            || details(&image["output_tokens_details"], tokens))
        && (image["cached_tokens"].is_null() || zero(&image["cached_tokens"]))
        && (image["cached_tokens_details"].is_null()
            || details(
                &image["cached_tokens_details"],
                ["cached_image_tokens", "cached_text_tokens"],
            ))
}

fn response_object_before_output(event: &Value) -> bool {
    let response = &event["response"];
    let status = &response["status"];
    let consistent_status = status.is_null()
        || match event["type"].as_str() {
            Some("response.created") => status == "queued" || status == "in_progress",
            Some("response.queued") => status == "queued",
            Some("response.in_progress") => status == "in_progress",
            Some("error") => status == "failed",
            _ => false,
        };
    // Only output items can deliver content here. Echoed request configuration
    // (including arbitrary schema property names) is opaque below its outer type.
    consistent_status
        && response["id"].as_str().is_some_and(|id| !id.is_empty())
        && response["output"]
            .as_array()
            .is_some_and(|items| items.iter().all(response_item_before_output))
        && response.as_object().is_some_and(|fields| {
            fields.iter().all(|(key, value)| match key.as_str() {
                "id" | "status" | "output" => true, // checked above
                "object" => value.is_null() || value == "response",
                "completed_at" | "error" | "incomplete_details" | "moderation" => value.is_null(),
                "input_transformations" => {
                    value.is_null() || value.as_array().is_some_and(Vec::is_empty)
                }
                "tool_usage" => value.is_null() || zero_tool_usage(value),
                "access_programs" | "image" => {
                    value.is_null()
                        || value
                            .as_object()
                            .is_some_and(|fields| fields.values().all(Value::is_string))
                }
                "model"
                | "previous_response_id"
                | "prompt_cache_key"
                | "prompt_cache_retention"
                | "safety_identifier"
                | "service_tier"
                | "truncation"
                | "user" => value.is_null() || value.is_string(),
                "created_at" | "max_output_tokens" | "max_tool_calls" | "temperature"
                | "top_logprobs" | "top_p" | "frequency_penalty" | "presence_penalty" => {
                    value.is_null() || value.is_number()
                }
                "background" | "parallel_tool_calls" | "store" => {
                    value.is_null() || value.is_boolean()
                }
                "metadata" | "reasoning" | "text" | "prompt" | "usage" | "conversation" => {
                    value.is_null() || value.is_object()
                }
                "tools" => value.is_null() || value.is_array(),
                "instructions" => value.is_null() || value.is_string() || value.is_array(),
                "tool_choice" => value.is_null() || value.is_string() || value.is_object(),
                _ => false,
            })
        })
}

fn reasoning_event_before_output(event: &Value) -> bool {
    only_fields(
        event,
        &[
            "type",
            "sequence_number",
            "event_id",
            "item_id",
            "output_index",
            "content_index",
            "summary_index",
            "delta",
            "text",
            "part",
        ],
    ) && match event["type"].as_str() {
        Some("response.reasoning_text.delta" | "response.reasoning_summary_text.delta") => {
            event["delta"].is_string() && event.get("text").is_none() && event.get("part").is_none()
        }
        Some("response.reasoning_text.done" | "response.reasoning_summary_text.done") => {
            event["text"].is_string() && event.get("delta").is_none() && event.get("part").is_none()
        }
        Some("response.reasoning_summary_part.added" | "response.reasoning_summary_part.done") => {
            event.get("delta").is_none()
                && event.get("text").is_none()
                && only_fields(&event["part"], &["type", "text"])
                && event["part"]["type"] == "summary_text"
                && event["part"]["text"].is_string()
        }
        _ => false,
    }
}

/// Tools become executable only at completion. Until then, even an empty
/// tool_calls array can hide a selected tool or an argument fragment.
fn before_response_output(event: &Value) -> bool {
    if ![
        "event_id",
        "item_id",
        "code",
        "message",
        "param",
        "request_id",
    ]
    .into_iter()
    .all(|key| optional_string(event, key))
        || ![
            "sequence_number",
            "output_index",
            "content_index",
            "summary_index",
        ]
        .into_iter()
        .all(|key| {
            event
                .get(key)
                .is_none_or(|value| value.is_null() || value.as_u64().is_some())
        })
    {
        return false;
    }
    match event["type"].as_str() {
        Some("response.created" | "response.queued" | "response.in_progress") => {
            only_fields(event, &["type", "sequence_number", "event_id", "response"])
                && response_object_before_output(event)
        }
        Some("error") => {
            only_fields(
                event,
                &[
                    "type",
                    "sequence_number",
                    "event_id",
                    "code",
                    "message",
                    "param",
                    "status",
                    "status_code",
                    "request_id",
                    "error",
                    "response",
                ],
            ) && (event.get("response").is_none() || response_object_before_output(event))
                && stream_error_statuses(event).all(Value::is_u64)
                && event.get("error").is_none_or(|error| {
                    only_fields(
                        error,
                        &["type", "code", "message", "param", "status", "status_code"],
                    ) && ["type", "code", "message", "param"]
                        .into_iter()
                        .all(|key| optional_string(error, key))
                })
        }
        Some("response.output_item.added" | "response.output_item.done") => {
            only_fields(
                event,
                &[
                    "type",
                    "sequence_number",
                    "event_id",
                    "output_index",
                    "item_id",
                    "item",
                ],
            ) && response_item_before_output(&event["item"])
                && event["item_id"]
                    .as_str()
                    .zip(event["item"]["id"].as_str())
                    .is_none_or(|(outer, inner)| outer == inner)
                && !(event["type"] == "response.output_item.done"
                    && event["item"]["status"] == "in_progress")
        }
        Some("response.content_part.added" | "response.content_part.done") => {
            let part = &event["part"];
            only_fields(
                event,
                &[
                    "type",
                    "sequence_number",
                    "event_id",
                    "item_id",
                    "output_index",
                    "content_index",
                    "part",
                ],
            ) && only_fields(part, &["type", "text", "annotations", "logprobs"])
                && part["type"] == "output_text"
                && part["text"] == ""
                && ["annotations", "logprobs"].into_iter().all(|key| {
                    part.get(key)
                        .is_none_or(|value| value.as_array().is_some_and(Vec::is_empty))
                })
        }
        Some(
            "response.reasoning_text.delta"
            | "response.reasoning_text.done"
            | "response.reasoning_summary_text.delta"
            | "response.reasoning_summary_text.done"
            | "response.reasoning_summary_part.added"
            | "response.reasoning_summary_part.done",
        ) => reasoning_event_before_output(event),
        _ => false,
    }
}

fn observe_delivery(previous: Delivery, event: &Value, response_id: Option<&str>) -> Delivery {
    if !previous.before_output() {
        return previous;
    }
    let kind = event["type"].as_str().unwrap_or_default();
    if !before_response_output(event) {
        return match kind {
            "response.output_text.delta"
                if event["delta"].as_str().is_some_and(|s| !s.is_empty()) =>
            {
                Delivery::AssistantText
            }
            "response.output_text.done"
                if event["text"].as_str().is_some_and(|s| !s.is_empty()) =>
            {
                Delivery::AssistantText
            }
            // Argument fragments alone cannot prove a selection. An earlier
            // function item has already latched ToolSelection above.
            "response.output_item.added" | "response.output_item.done"
                if event["item"]["type"] == "function_call"
                    && event["item"]["name"]
                        .as_str()
                        .is_some_and(|name| !name.trim().is_empty()) =>
            {
                Delivery::ToolSelection
            }
            _ => Delivery::UnverifiedEvent,
        };
    }
    if response_id
        .zip(event["response"]["id"].as_str())
        .is_some_and(|(a, b)| a != b)
    {
        Delivery::ResponseIdChanged
    } else if kind.starts_with("response.reasoning_") || event["item"]["type"] == "reasoning" {
        Delivery::ReasoningOnly
    } else {
        previous
    }
}

/// Treat comment-only frames as heartbeats, but do not infer safety from
/// ignored fields, empty data, or a named event contradicting its JSON type.
fn sse_frame_before_output(block: &str, events: &[Value]) -> bool {
    let mut named = false;
    let mut saw_data = false;
    let mut saw_field = false;
    for line in block.split(['\r', '\n']) {
        if line.is_empty() || line.starts_with(':') {
            continue;
        }
        saw_field = true;
        let (field, value) = line.split_once(':').unwrap_or((line, ""));
        let value = value.strip_prefix(' ').unwrap_or(value);
        match field {
            "data" => saw_data = true,
            "event" => named = true,
            "id" if !value.contains('\0') => {}
            "retry" if !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit()) => {}
            _ => return false,
        }
    }
    if events.is_empty() {
        return !saw_field;
    }
    saw_data
        && events.len() == 1
        && (!named || astra_core::sse_blocks::event_type_matches(block, &events[0]))
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn collect(
    response: reqwest::Response,
    request_id: Option<&str>,
    route: &LlmExecutionRoute<'_>,
    names: &HashSet<String>,
    cancel: LlmCancel<'_>,
    callback: Option<&mut LlmStreamCallback<'_>>,
    started: Instant,
    budget: Option<Duration>,
    lease: Option<&astra_services::chatgpt::CredentialLease>,
    usage_observer: Option<(&dyn super::ProviderAttemptObserver, u32)>,
) -> Result<LlmCallResult, StreamCollectError> {
    let source = if response
        .headers()
        .contains_key(astra_services::models::MOI_MODEL_GATEWAY_ERROR_CONTRACT_HEADER)
    {
        StreamSource::GatewayHttp
    } else {
        StreamSource::Http
    };
    collect_stream(
        response.bytes_stream(),
        request_id,
        route,
        source,
        names,
        cancel,
        callback,
        started,
        budget,
        lease,
        usage_observer,
    )
    .await
}

pub(super) enum StreamSource {
    Http,
    GatewayHttp,
    RunnerEvents,
}

/// Both a live Server response and authenticated device custody use this
/// codec and the same tool admission, continuation and usage rules.
#[allow(clippy::too_many_arguments)]
pub(super) async fn collect_stream(
    stream: impl futures_util::Stream<Item = Result<axum::body::Bytes, reqwest::Error>> + Unpin,
    request_id: Option<&str>,
    route: &LlmExecutionRoute<'_>,
    source: StreamSource,
    names: &HashSet<String>,
    cancel: LlmCancel<'_>,
    mut callback: Option<&mut LlmStreamCallback<'_>>,
    started: Instant,
    budget: Option<Duration>,
    lease: Option<&astra_services::chatgpt::CredentialLease>,
    usage_observer: Option<(&dyn super::ProviderAttemptObserver, u32)>,
) -> Result<LlmCallResult, StreamCollectError> {
    let binding = route.subscription;
    let direct_provider = binding.is_none()
        && !uses_moi_model_gateway_error_contract(route.header_overrides)
        && !matches!(source, StreamSource::GatewayHttp);
    let scope = binding
        .map(|credential| credential.connection_id())
        .or(route.response_scope)
        .ok_or_else(|| StreamCollectError::Provider {
            error: error(
                astra_core::ErrorKind::ContractViolation,
                "response_scope_missing",
            ),
            partial: LlmCallResult::default(),
            rejected: false,
        })?;
    let mut accumulator = ResponseAccumulator::default();
    let mut reported_usage = serde_json::Map::new();
    let mut latest_usage = None;
    let mut rejected = false;
    let mut diagnostics = None;
    let mut delivery = Delivery::NoOutputObserved;
    let mut frames = SseBlankLineUtf8Buf::new();
    let mut stream = stream.fuse();
    let deadline = budget.map(|budget| TokioInstant::from_std(started + budget));
    let exchange = async {
        let mut size = 0usize;
        let mut idle_deadline = tokio::time::Instant::now() + stream_idle_timeout();
        let mut admitted_items = HashSet::new();
        loop {
            let next = tokio::select! {
                _=wait_lease_cancel(lease)=>return Err(error(astra_core::ErrorKind::Cancelled,"model_connection_unavailable")),
                _=wait_llm_cancel(cancel)=>return Err(error(astra_core::ErrorKind::Cancelled,"cancelled")),
                _=tokio::time::sleep_until(idle_deadline)=>return Err(error(astra_core::ErrorKind::ProviderDeadline,"stream_progress_deadline")),
                value=stream.next()=>value,
            };
            let chunk = next
                .transpose()
                .map_err(|cause| interrupted_stream(llm_transport_error_reason(&cause)))?;
            let mut input = chunk.as_deref().unwrap_or_default();
            loop {
                let block = if chunk.is_none() {
                    frames.finish().map_err(|_| {
                        error(
                            astra_core::ErrorKind::StreamTransport,
                            "invalid_response_encoding",
                        )
                    })?
                } else {
                    if input.is_empty() {
                        break;
                    }
                    let before = input.len();
                    let block = frames
                        .next_frame(&mut input, Some(MAX_STREAM_ACCUMULATION_BYTES))
                        .map_err(|failure| match failure {
                            astra_core::sse_blocks::SseFrameError::TooLarge { .. } => {
                                error(astra_core::ErrorKind::ResourceLimit, "stream_size_limit")
                            }
                            _ => error(
                                astra_core::ErrorKind::StreamTransport,
                                "invalid_response_encoding",
                            ),
                        })?;
                    size = size.saturating_add(before - input.len());
                    if size > MAX_STREAM_ACCUMULATION_BYTES {
                        return Err(error(
                            astra_core::ErrorKind::ResourceLimit,
                            "stream_size_limit",
                        ));
                    }
                    block
                };
                let Some(block) = block else { break };
                let parsed = validated_sse_event(&block).map_err(|failure| {
                    super::note_invalid_sse(&failure, chunk.is_none());
                    error(
                        astra_core::ErrorKind::StreamTransport,
                        "invalid_response_event",
                    )
                })?;
                let events = match parsed.as_ref() {
                    Some(ParsedSseEvent::Done) => {
                        if delivery.before_output() {
                            delivery = Delivery::UnverifiedFrame;
                        }
                        return Err(interrupted_stream("done_before_terminal"));
                    }
                    Some(ParsedSseEvent::Data(event)) => std::slice::from_ref(event),
                    None => &[],
                };
                if delivery.before_output() && !sse_frame_before_output(&block, events) {
                    delivery = Delivery::UnverifiedFrame;
                }
                if let Some(ParsedSseEvent::Data(event)) = parsed {
                    // Check continuity before observe_with_usage updates the stored ID.
                    delivery = observe_delivery(
                        delivery,
                        &event,
                        accumulator.output.response_id.as_deref(),
                    );
                    if event["type"] == "response.output_item.added"
                        && event["item"]["type"] == "function_call"
                    {
                        let name = event["item"]["name"].as_str().unwrap_or("");
                        if !names.contains(name) {
                            return Err(error(
                                astra_core::ErrorKind::ContractViolation,
                                "tool_not_admitted",
                            ));
                        }
                        if let Some(id) = event["item"]["id"].as_str() {
                            admitted_items.insert(id.to_owned());
                        }
                    }
                    if event["type"] == "response.function_call_arguments.delta"
                        && event["item_id"]
                            .as_str()
                            .is_some_and(|id| admitted_items.contains(id))
                        && event["delta"]
                            .as_str()
                            .is_some_and(|delta| !delta.is_empty())
                    {
                        idle_deadline =
                            tokio::time::Instant::now() + stream_idle_timeout_after_progress();
                    }
                    let delta = match observe_with_usage(
                        &mut accumulator,
                        &event,
                        &mut reported_usage,
                        &mut latest_usage,
                        usage_observer,
                    ) {
                        Ok(delta) => delta,
                        Err(failure) => {
                            // The decoder may leave later or torn frames in
                            // the same chunk. Bare line endings carry no data.
                            if delivery.before_output()
                                && input.iter().any(|byte| !matches!(byte, b'\r' | b'\n'))
                            {
                                delivery = Delivery::ExtraData;
                            }
                            let stream_reason = match event["type"].as_str() {
                                Some("response.incomplete") => Some("provider_incomplete_event"),
                                Some("response.failed") => Some("provider_failed_event"),
                                Some("error") => Some("provider_error_event"),
                                _ => None,
                            };
                            if matches!(
                                event["type"].as_str(),
                                Some("response.failed" | "response.incomplete" | "error")
                            ) {
                                rejected = true;
                            }
                            let direct_http = matches!(source, StreamSource::Http)
                                && direct_provider
                                && lease.is_none();
                            if matches!(failure, ResponsesStreamError::Provider(_)) {
                                diagnostics = Some(stream_rejection_diagnostics(
                                    route,
                                    lease,
                                    request_id,
                                    &event,
                                    direct_http,
                                ));
                            }
                            let classified = if direct_http && cooldown_refusal(&event, &failure) {
                                error(
                                    astra_core::ErrorKind::ProviderFailure,
                                    RESPONSES_POLICY_REFUSAL,
                                )
                            } else {
                                classify_stream_failure(&event, &failure, direct_provider)
                            };
                            return Err(match stream_reason {
                                Some(reason) => attach_provider_stream_event(classified, reason),
                                None => classified,
                            });
                        }
                    };
                    if event["type"] == "response.reasoning_text.delta"
                        && event["delta"]
                            .as_str()
                            .is_some_and(|delta| !delta.trim().is_empty())
                    {
                        idle_deadline =
                            tokio::time::Instant::now() + stream_idle_timeout_after_progress();
                    }
                    if let Some((delta, reasoning)) = delta {
                        if !delta.trim().is_empty() {
                            idle_deadline =
                                tokio::time::Instant::now() + stream_idle_timeout_after_progress();
                        }
                        if let Some(callback) = callback.as_mut() {
                            callback(if reasoning {
                                LlmStreamUpdate::Reasoning(delta)
                            } else {
                                LlmStreamUpdate::Text(delta)
                            });
                        }
                    }
                    if accumulator.completed() {
                        let output = &accumulator.output;
                        if output.tool_calls.len() > MAX_STREAM_TOOL_CALLS
                            || output.tool_calls.iter().any(|call| {
                                !call["function"]["name"]
                                    .as_str()
                                    .is_some_and(|name| names.contains(name))
                            })
                        {
                            return Err(error(
                                astra_core::ErrorKind::ContractViolation,
                                "tool_not_admitted",
                            ));
                        }
                        if let Some(binding) = binding {
                            binding.ensure_current().await.map_err(credential_error)?;
                        }
                        let output = std::mem::take(&mut accumulator).finish().map_err(|_| {
                            error(
                                astra_core::ErrorKind::StreamTransport,
                                "response_completion_missing",
                            )
                        })?;
                        let result = result(
                            output,
                            scope,
                            route.wire_model_name.unwrap_or(route.model_name),
                            route.model_name,
                            latest_usage,
                        );
                        return Ok(result);
                    }
                }
            }
            if chunk.is_none() {
                return Err(interrupted_stream("eof_before_terminal"));
            }
        }
    };
    let cancellation = async {
        tokio::select! {
            biased;
            _ = wait_llm_cancel(cancel) => error(astra_core::ErrorKind::Cancelled, "cancelled"),
            _ = wait_lease_cancel(lease) => error(astra_core::ErrorKind::Cancelled, "model_connection_unavailable"),
        }
    };
    tokio::pin!(cancellation);
    let mut failure = tokio::select! {
        biased;
        cancelled = &mut cancellation => cancelled,
        _ = wait_optional_deadline(deadline) => error(astra_core::ErrorKind::ProviderDeadline, "provider_deadline"),
        value = exchange => match value {
            Ok(result) => return Ok(result),
            Err(failure) => failure,
        }
    };
    if let Some(mut details) = failure
        .details_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .filter(Value::is_object)
    {
        // Runner custody retains JSON events, not SSE fields or a buffered
        // partial frame. Even a genuine EOF cannot verify the original framing.
        // Keep positive observations (e.g. tool selection) on either path.
        if delivery.before_output()
            && (matches!(source, StreamSource::RunnerEvents)
                || frames.buffered_bytes() != 0
                || (failure.kind == astra_core::ErrorKind::StreamTransport
                    && !matches!(
                        details["code"].as_str(),
                        Some("response_interrupted" | "response_completion_missing")
                    )))
        {
            delivery = Delivery::UnverifiedFrame;
        }
        if delivery.before_output()
            && (is_temporary_responses_error(&details)
                || details["code"] == RESPONSES_POLICY_REFUSAL)
        {
            // The provider rejection is already known. The remaining budget
            // only bounds how long we can wait for proof that no output follows.
            let grace = TokioInstant::now() + Duration::from_millis(200);
            let timeout = tokio::time::sleep_until(deadline.map_or(grace, |end| end.min(grace)));
            tokio::pin!(timeout);
            delivery = loop {
                let tail = tokio::select! {
                    biased;
                    cancelled = &mut cancellation => {
                        failure = cancelled;
                        break Delivery::TailInterrupted;
                    }
                    _ = &mut timeout => break Delivery::TailTimeout,
                    tail = stream.next() => tail,
                };
                match tail {
                    None => break delivery,
                    Some(Ok(bytes)) if bytes.iter().all(|byte| matches!(byte, b'\r' | b'\n')) => {}
                    Some(Ok(_)) => break Delivery::ExtraData,
                    Some(Err(_)) => break Delivery::TailInterrupted,
                }
            };
        }
        if failure.kind != astra_core::ErrorKind::Cancelled {
            // Runner replay requires retained events or a transport EOF.
            // It proves a response, but carries no successful HTTP status.
            if matches!(source, StreamSource::RunnerEvents) {
                details["provider_response_observed"] = true.into();
            }
            details["stream_before_output"] = json!(delivery.before_output());
            details["stream_delivery"] = json!(delivery);
            if let Some(evidence) = diagnostics {
                details["provider_diagnostic"] = json!(evidence);
                if failure.kind == astra_core::ErrorKind::ProviderFailure {
                    if let Some(message) = evidence.policy_message() {
                        failure.message = message.into();
                    } else if details["code"] == "provider_failed"
                        && [evidence.code.label(), evidence.error_type.label()]
                            .contains(&Some("invalid_request_error"))
                    {
                        failure.message = "The model provider reported an invalid request. Check the selected model and its settings before retrying.".into();
                    }
                }
                for (key, field) in [
                    ("upstream_code", evidence.code),
                    ("upstream_type", evidence.error_type),
                ] {
                    if let Some(label) = field.label() {
                        details[key] = label.into();
                    }
                }
            }
            if details["stream_failure_reason"] == "eof_before_terminal" {
                details["direct_provider"] = json!(direct_provider);
            }
            failure = failure.with_details_json(details.to_string());
        }
    }
    let (usage, presence) = latest_usage
        .map(|(usage, presence)| (usage.to_qualified_json_map(presence), presence))
        .unwrap_or_else(|| normalized_usage(&accumulator.output.usage));
    Err(StreamCollectError::Provider {
        error: failure,
        rejected,
        partial: LlmCallResult {
            full_text: accumulator.output.text,
            reasoning: accumulator.output.reasoning,
            response_id: accumulator.output.response_id,
            usage_presence: presence,
            usage,
            model_used: route.model_name.into(),
            ..Default::default()
        },
    })
}

async fn wait_lease_cancel(lease: Option<&astra_services::chatgpt::CredentialLease>) {
    match lease {
        Some(lease) => lease.cancel.cancelled().await,
        None => std::future::pending().await,
    }
}
