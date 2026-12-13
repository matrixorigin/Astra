//! Responses execution under the ordinary inference-attempt owner.
use super::*;
use astra_core::model_wire::responses::{
    ResponseAccumulator, ResponseOutput, ResponsesStreamError,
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
    // Decide whether this is a new human turn before runtime-owned context is
    // projected into user-role messages for the provider.
    let active_start = call
        .messages
        .iter()
        .rposition(astra_turn_types::is_human_user_message)
        .map_or(0, |index| index + 1);
    astra_core::model_wire::responses::validate_active_continuations_with_foreign(
        &call.messages[active_start..],
        model,
        scope,
        astra_turn_core::tool::args::shape::provider_tool_call_id,
        |message| verified_origin && message[crate::turn::llm::model_origin::FOREIGN_GROUP] == true,
    )
    .map_err(|cause| {
        error(
            astra_core::ErrorKind::InvalidRequest,
            if cause == astra_core::model_wire::responses::CONTINUATION_SCOPE_CHANGED {
                "responses_continuation_scope_changed"
            } else if cause == astra_core::model_wire::responses::CONTINUATION_HISTORY_INCOMPLETE {
                "responses_continuation_history_incomplete"
            } else {
                "responses_continuation_incomplete"
            },
        )
    })?;
    // Direct and pre-projected calls share runtime authority/order, continuation
    // and provider-call-ID projection before the codec encodes the request.
    let messages = consolidate_system_messages_for_protocol(
        call.messages,
        call.route.provider,
        call.cache_capability,
        LlmProviderProtocol::OpenAiResponses,
    );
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
        error(
            astra_core::ErrorKind::InvalidRequest,
            if cause == astra_core::model_wire::responses::CONTINUATION_SCOPE_CHANGED {
                "responses_continuation_scope_changed"
            } else if cause == astra_core::model_wire::responses::CONTINUATION_INCOMPLETE {
                "responses_continuation_incomplete"
            } else if cause == astra_core::model_wire::responses::CONTINUATION_HISTORY_INCOMPLETE {
                "responses_continuation_history_incomplete"
            } else if call.route.subscription.is_some() {
                "unsupported_subscription_input"
            } else {
                "unsupported_responses_input"
            },
        )
    })?;
    call.thinking.apply_openai_protocol(
        &mut body,
        astra_core::model_wire::thinking::ThinkingProtocol::ResponsesReasoning,
    );
    if api_off {
        body["reasoning"] = json!({"effort":"none"});
    }
    let authorized_tool_names = if matches!(tool_choice, RuntimeToolChoice::None) {
        HashSet::new()
    } else {
        call.tools
            .iter()
            .filter_map(tool_schema_name)
            .filter_map(canonical_valid_tool_name)
            .map(str::to_owned)
            .collect()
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
        wire_output_limit: provider_request_output_limit(&body),
        authorized_tool_names,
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

fn invalid_aliases(values: [Option<&serde_json::Value>; 2]) -> bool {
    let mut previous = None;
    for value in values
        .into_iter()
        .flatten()
        .filter(|value| !value.is_null())
    {
        let count = value.as_u64().filter(|count| i64::try_from(*count).is_ok());
        if count.is_none() || previous.is_some_and(|previous| Some(previous) != count) {
            return true;
        }
        previous = count;
    }
    false
}

// Only the fields understood by the usage parser belong in the cumulative
// snapshot; arbitrary provider extensions must not grow retained state.
fn usage_update(
    raw: &serde_json::Map<String, serde_json::Value>,
) -> serde_json::Map<String, serde_json::Value> {
    let mut update = serde_json::Map::new();
    for (source, target) in [
        ("prompt_tokens", "prompt_tokens"),
        ("completion_tokens", "completion_tokens"),
        ("prompt_cache_hit_tokens", "prompt_cache_hit_tokens"),
        ("prompt_cache_miss_tokens", "prompt_cache_miss_tokens"),
        ("cache_read_input_tokens", "cache_read_input_tokens"),
        ("cache_creation_input_tokens", "cache_creation_input_tokens"),
        ("input_tokens", "prompt_tokens"),
        ("output_tokens", "completion_tokens"),
    ] {
        if let Some(value) = raw.get(source).filter(|value| !value.is_null()) {
            update.insert(
                target.into(),
                if value.is_number() || value.is_null() {
                    value.clone()
                } else {
                    serde_json::Value::Bool(false)
                },
            );
        }
    }
    for (first, second, target) in [
        ("input_tokens", "prompt_tokens", "prompt_tokens"),
        ("output_tokens", "completion_tokens", "completion_tokens"),
    ] {
        if invalid_aliases([raw.get(first), raw.get(second)]) {
            update.insert(target.into(), serde_json::Value::Bool(false));
        }
    }
    let details = [
        raw.get("input_tokens_details"),
        raw.get("prompt_tokens_details"),
    ];
    if details.iter().flatten().any(|value| !value.is_null()) {
        let value = if details
            .iter()
            .flatten()
            .any(|value| !value.is_null() && !value.is_object())
        {
            serde_json::Value::Bool(false)
        } else {
            let mut filtered = serde_json::Map::new();
            for key in [
                "cached_tokens",
                "cache_creation_input_tokens",
                "cache_write_tokens",
            ] {
                let values = details.map(|detail| detail.and_then(|value| value.get(key)));
                if invalid_aliases(values) {
                    filtered.insert(key.into(), serde_json::Value::Bool(false));
                } else if let Some(value) =
                    values.into_iter().flatten().find(|value| !value.is_null())
                {
                    filtered.insert(key.into(), value.clone());
                }
            }
            serde_json::Value::Object(filtered)
        };
        update.insert("prompt_tokens_details".into(), value);
    }
    update
}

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
    let code = if reason == "eof_before_terminal" {
        "response_completion_missing"
    } else {
        "response_interrupted"
    };
    attach_provider_stream_event(error(astra_core::ErrorKind::StreamTransport, code), reason)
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
        if !incomplete
            && matches!(
                code,
                Some(
                    "server_error"
                        | "internal_server_error"
                        | "upstream_error"
                        | "overloaded_error"
                        | "api_error"
                )
            )
        {
            return error(ErrorKind::ServerError, "server_error");
        }
    }
    error(
        ErrorKind::Unknown,
        if incomplete {
            "provider_incomplete"
        } else {
            "provider_failed"
        },
    )
}

/// Never log a failed response body. It can contain partial model output,
/// echoed input or provider prose alongside the error.
fn log_stream_rejection(
    route: &LlmExecutionRoute<'_>,
    lease: Option<&astra_services::chatgpt::CredentialLease>,
    request_id: Option<&str>,
    event: &Value,
) {
    if !tracing::enabled!(target: "astra_runtime::llm_client", tracing::Level::WARN) {
        return;
    }
    let project = provider_diagnostic_projector(route, lease.map(|l| l.bearer()));
    let error = event
        .pointer("/response/error")
        .or_else(|| event.get("error"))
        .unwrap_or(event);
    let field = |key: &str| {
        error[key]
            .as_str()
            .filter(|s| {
                s.len() <= 128
                    && s.bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
            })
            .and_then(|s| project(s, 128))
    };
    tracing::warn!(
        target: "astra_runtime::llm_client",
        provider_request_id = request_id.unwrap_or(""),
        event_type = event["type"].as_str().unwrap_or(""),
        upstream_code = field("code").as_deref().unwrap_or("<unavailable>"),
        upstream_type = field("type").as_deref().unwrap_or("<unavailable>"),
        "Responses stream reported a provider error"
    );
}

/// Tools become executable only at completion. Until then, even an empty
/// tool_calls array can hide a selected tool or an argument fragment.
fn before_response_output(event: &Value) -> bool {
    match event["type"].as_str() {
        Some("response.created" | "response.queued" | "response.in_progress" | "error") => {
            event["response"].get("output").is_none_or(|output| {
                output
                    .as_array()
                    .is_some_and(|items| items.iter().all(|item| item["type"] == "reasoning"))
            })
        }
        Some("response.output_item.added" | "response.output_item.done") => {
            event["item"]["type"] == "reasoning"
        }
        Some(kind) => kind.starts_with("response.reasoning_"),
        None => false,
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn collect(
    response: reqwest::Response,
    request_id: Option<&str>,
    route: &LlmExecutionRoute<'_>,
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
        && !response
            .headers()
            .contains_key(astra_services::models::MOI_MODEL_GATEWAY_ERROR_CONTRACT_HEADER);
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
    let mut before_output = true;
    let mut frames = SseBlankLineUtf8Buf::new();
    let exchange = async {
        let mut stream = response.bytes_stream();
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
                if parsed.stream_finished {
                    return Err(interrupted_stream("eof_before_terminal"));
                }
                for event in parsed.events {
                    before_output = before_output && before_response_output(&event);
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
                    let delta = observe_with_usage(
                        &mut accumulator,
                        &event,
                        &mut reported_usage,
                        &mut latest_usage,
                        usage_observer,
                    )
                    .map_err(|failure| {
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
                        if matches!(failure, ResponsesStreamError::Provider(_)) {
                            log_stream_rejection(route, lease, request_id, &event);
                        }
                        let classified = classify_stream_failure(&event, &failure, direct_provider);
                        match stream_reason {
                            Some(reason) => attach_provider_stream_event(classified, reason),
                            None => classified,
                        }
                    })?;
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
    let outcome = {
        let deadline = budget.map(|budget| TokioInstant::from_std(started + budget));
        tokio::pin!(exchange);
        tokio::select! {
            biased;
            _=wait_llm_cancel(cancel)=>Err(error(astra_core::ErrorKind::Cancelled,"cancelled")),
            _=wait_lease_cancel(lease)=>Err(error(astra_core::ErrorKind::Cancelled,"model_connection_unavailable")),
            _=wait_optional_deadline(deadline)=>Err(error(astra_core::ErrorKind::ProviderDeadline,"provider_deadline")),
            value=&mut exchange=>value,
        }
    };
    outcome.map_err(|mut error| {
        if let Some(mut details) = error
            .details_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .filter(Value::is_object)
        {
            // A torn frame might contain the first tool or text event.
            // Codec failures also lack affirmative pre-delivery evidence.
            details["stream_before_output"] = json!(
                before_output
                    && frames.buffered_bytes() == 0
                    && (error.kind != astra_core::ErrorKind::StreamTransport
                        || matches!(
                            details["code"].as_str(),
                            Some("response_interrupted" | "response_completion_missing")
                        ))
            );
            error = error.with_details_json(details.to_string());
        }
        let (usage, presence) = latest_usage
            .map(|(usage, presence)| (usage.to_qualified_json_map(presence), presence))
            .unwrap_or_else(|| normalized_usage(&accumulator.output.usage));
        StreamCollectError::Provider {
            error,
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
        }
    })
}

async fn wait_lease_cancel(lease: Option<&astra_services::chatgpt::CredentialLease>) {
    match lease {
        Some(lease) => lease.cancel.cancelled().await,
        None => std::future::pending().await,
    }
}
