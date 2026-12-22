use super::header_utils::collect_forward_headers;
use super::*;
use crate::server::{
    provider_runtime_context::inject_effective_runtime_context,
    run::handlers::transform_stream_run_events_for_client,
};
use astra_server_types::{CompactSessionRequest, CompactSessionResponse, CompactSessionStatus};
use astra_services::runs::{
    RunStartIdempotency, RunStartIdempotencyKind, transform_run_event_for_client,
};
use axum::Extension;

/// A chunked upload can exceed the limit during extraction, before either
/// handler runs. Give it the same rejection as an oversized Content-Length.
pub(super) struct ChatBody(Bytes);

impl<S: Send + Sync> axum::extract::FromRequest<S> for ChatBody {
    type Rejection = Response;

    async fn from_request(request: axum::extract::Request, state: &S) -> Result<Self, Response> {
        use axum::response::IntoResponse as _;
        Bytes::from_request(request, state)
            .await
            .map(Self)
            .map_err(|error| {
                if error.status() == StatusCode::PAYLOAD_TOO_LARGE {
                    chat_upload_too_large().into_response()
                } else {
                    error.into_response()
                }
            })
    }
}

fn parse_chat_request_body(body: &Bytes) -> Result<ChatRequest, (StatusCode, Json<ErrorResponse>)> {
    let request: ChatRequest = serde_json::from_slice(body).map_err(|error| {
        error_response_coded(
            StatusCode::BAD_REQUEST,
            format!("invalid chat request JSON: {error}"),
            "chat_request_invalid",
        )
    })?;
    if request.execution_policy.external_invocation.is_some()
        && (request.client_action_id.is_none()
            || (request.context.is_some()
                && request.execution_policy.external_invocation
                    == Some(astra_services::runs::ExternalInvocation::ModelOnlyV1))
            || request.stable_runtime_system_prompt.is_some()
            || request.runtime_system_prompt.is_some()
            || request.plan_subtask_id.is_some()
            || request.is_plan_subtask.is_some()
            || request.resolved_model_selection.is_some()
            || request.requested_model_policy.is_some()
            || request.expected_model_name.is_some()
            || request.user_intent.is_some()
            || !request.attachments.is_empty())
    {
        return Err(error_response_coded(
            StatusCode::BAD_REQUEST,
            "External chat requires a scoped action without runtime overrides",
            "external_invocation_invalid",
        ));
    }
    super::model_execution_admission::check_message_image_budget(&request.parts)?;
    Ok(request)
}

#[cfg(test)]
pub(super) async fn resolve_or_create_chat_session_id(
    state: &AppState,
    user: &AuthUserRecord,
    requested_session_id: Option<String>,
    agent_id: Option<String>,
    session_id_is_trusted: bool,
) -> Result<Option<String>, (StatusCode, Json<ErrorResponse>)> {
    resolve_or_create_chat_session(
        state,
        user,
        requested_session_id,
        agent_id,
        session_id_is_trusted,
        false,
        None,
    )
    .await
    .map(|resolved| resolved.session_id)
}

pub(super) use astra_services::runs::ResolvedChatSession;

pub(super) async fn resolve_or_create_chat_session(
    state: &AppState,
    user: &AuthUserRecord,
    requested_session_id: Option<String>,
    agent_id: Option<String>,
    session_id_is_trusted: bool,
    provider_authorized: bool,
    provider_principal: Option<&AuthPrincipal>,
) -> Result<ResolvedChatSession, (StatusCode, Json<ErrorResponse>)> {
    match requested_session_id {
        Some(session_id) => {
            validate_requested_chat_session_id(&session_id)?;
            if !provider_authorized && state.shared_pool.is_some() {
                // This supplied ID is not an ownership proof. The canonical
                // Run admission checks current ownership/status under its
                // mutation fence, before any provider or tool dispatch.
                return Ok(ResolvedChatSession {
                    session_id: Some(session_id),
                    full_llm_capture: false,
                    session_admission_facts: None,
                });
            }

            let session = if provider_authorized {
                state
                    .session_service
                    .get_session_for_provider_request_with_admission_facts(
                        session_id.clone(),
                        user.user_id.clone(),
                    )
                    .await
            } else {
                state
                    .session_service
                    .get_session_with_admission_facts(session_id.clone(), user.user_id.clone())
                    .await
            };
            match session {
                Ok((session, session_admission_facts)) => Ok(ResolvedChatSession {
                    session_id: Some(session_id),
                    full_llm_capture:
                        crate::turn::llm::exchange_capture::session_full_llm_capture_enabled(Some(
                            &session.metadata,
                        )),
                    session_admission_facts,
                }),
                Err(error) if is_session_service_unconfigured_error(&error) => {
                    Ok(ResolvedChatSession {
                        session_id: session_id_is_trusted.then_some(session_id),
                        full_llm_capture: false,
                        session_admission_facts: None,
                    })
                }
                Err(error) => Err(normalize_chat_session_error(error)),
            }
        }
        None => {
            let metadata = agent_id.as_ref().map(|agent_id| {
                serde_json::Map::from_iter([(
                    "agent_id".to_string(),
                    serde_json::Value::String(agent_id.clone()),
                )])
            });

            if provider_authorized
                && !provider_principal.is_some_and(AuthPrincipal::is_edge_registration)
            {
                let principal = provider_principal.ok_or_else(|| {
                    error_response_coded(
                        StatusCode::FORBIDDEN,
                        "verified provider identity is required",
                        "provider_session_creation_forbidden",
                    )
                })?;
                let identity = astra_services::ProviderSessionCreationIdentity::from_principal(
                    principal,
                    &format!("chat-{}", uuid::Uuid::new_v4()),
                )?;
                let result = state
                    .session_service
                    .create_provider_session(
                        identity,
                        SessionCreateRequestData {
                            agent_id,
                            title: None,
                            metadata,
                        },
                        astra_services::resource_governor::LimitCheck::Allowed,
                    )
                    .await?;
                return Ok(ResolvedChatSession {
                    session_id: Some(result.session.session_id),
                    full_llm_capture:
                        crate::turn::llm::exchange_capture::session_full_llm_capture_enabled(Some(
                            &result.session.metadata,
                        )),
                    session_admission_facts: Some(result.admission_facts),
                });
            }

            match super::session::session_quota::create_session_with_resource_quota(
                state,
                user.user_id.clone(),
                SessionCreateRequestData {
                    agent_id,
                    title: None,
                    metadata,
                },
            )
            .await
            {
                Ok((session, session_admission_facts)) => Ok(ResolvedChatSession {
                    session_id: Some(session.session_id),
                    full_llm_capture:
                        crate::turn::llm::exchange_capture::session_full_llm_capture_enabled(Some(
                            &session.metadata,
                        )),
                    session_admission_facts,
                }),
                Err(error) if is_session_service_unconfigured_error(&error) => {
                    Ok(ResolvedChatSession {
                        session_id: None,
                        full_llm_capture: false,
                        session_admission_facts: None,
                    })
                }
                Err(error) => Err(error),
            }
        }
    }
}

fn validate_requested_chat_session_id(
    session_id: &str,
) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
    astra_services::validate_persisted_session_id(session_id).map_err(|error| {
        tracing::warn!(
            target: "astra_runtime::chat",
            session_id_bytes = session_id.len(),
            validation_error = %error,
            "rejected invalid requested session id"
        );
        error_response_coded(
            StatusCode::BAD_REQUEST,
            "session_id is invalid",
            "session_id_invalid",
        )
    })
}

pub(super) fn is_session_service_unconfigured_error(
    error: &(StatusCode, Json<ErrorResponse>),
) -> bool {
    error.0 == StatusCode::NOT_IMPLEMENTED && error.1.0.detail == "Session service not configured"
}

fn normalize_chat_session_error(
    error: (StatusCode, Json<ErrorResponse>),
) -> (StatusCode, Json<ErrorResponse>) {
    let (status, detail) = error;
    if status == StatusCode::NOT_FOUND {
        if detail.0.error_code.as_deref() == Some("session_not_found") {
            error_response_coded(
                StatusCode::NOT_FOUND,
                "Session not found",
                "session_not_found",
            )
        } else {
            error_response(StatusCode::NOT_FOUND, "Session not found")
        }
    } else {
        (status, detail)
    }
}

pub(super) async fn chat_handler(
    State(state): State<AppState>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    ChatBody(body): ChatBody,
) -> Result<Json<ChatResponse>, (StatusCode, Json<ErrorResponse>)> {
    let principal = state
        .auth_service
        .current_principal_for_request(
            &headers,
            external_request_descriptor(&method, &uri, &headers, "/chat", &body),
        )
        .await?;
    let request = parse_chat_request_body(&body).map_err(rejected_chat_attempt)?;
    if request.client_action_id.is_some() {
        return Err(error_response_coded(
            StatusCode::BAD_REQUEST,
            "client_action_id is supported by /chat/stream",
            "chat_action_invalid",
        ));
    }
    let user = principal.user.clone();
    let mut chat_data = chat_request_into_data(request);
    chat_data.forward_headers = collect_forward_headers(&headers);
    let supplied_session = chat_data.session_id.is_some();
    if supplied_session {
        let resolved = resolve_or_create_chat_session(
            &state,
            &user,
            chat_data.session_id.take(),
            chat_data.agent_id.clone(),
            false,
            principal.is_provider_authorized_request(),
            Some(&principal),
        )
        .await?;
        resolved.apply_to(&mut chat_data);
    }
    inject_effective_runtime_context(&state, &principal, &mut chat_data).await?;
    let lifecycle = &state.execution.run_lifecycle_service;
    let run = if supplied_session {
        lifecycle
            .create_run(user.user_id.clone(), chat_data)
            .await?
    } else {
        let agent_id = chat_data.agent_id.clone();
        let create_session = Box::pin(resolve_or_create_chat_session(
            &state,
            &user,
            None,
            agent_id,
            false,
            principal.is_provider_authorized_request(),
            Some(&principal),
        ));
        lifecycle
            .create_run_with_session(user.user_id.clone(), chat_data, create_session)
            .await?
    };
    Ok(Json(ChatResponse::from(run)))
}

async fn admit_bound_action(
    state: &AppState,
    user_id: String,
    chat_data: astra_services::runs::ChatRequestData,
) -> Result<astra_services::ChatStreamRecord, (StatusCode, Json<ErrorResponse>)> {
    let lifecycle = &state.execution.run_lifecycle_service;
    // The Run claim may commit before the execution task and its opening
    // frame are ready. Let Server-owned admission finish if this HTTP
    // caller disconnects in that window.
    let lifecycle = lifecycle.clone();
    let inbound = super::run_trace::inbound_carrier();
    tokio::spawn(super::run_trace::scope_inbound(inbound, async move {
        lifecycle.stream_chat(user_id, chat_data).await
    }))
    .await
    .unwrap_or_else(|_| {
        Err(error_response_coded(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Chat admission could not be confirmed",
            "chat_admission_unconfirmed",
        ))
    })
}

pub(super) async fn compact_session_handler(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    ChatBody(body): ChatBody,
) -> Result<Json<CompactSessionResponse>, (StatusCode, Json<ErrorResponse>)> {
    let principal = state
        .auth_service
        .current_principal_for_request(
            &headers,
            external_request_descriptor(
                &method,
                &uri,
                &headers,
                "/sessions/{session_id}/context:compact",
                &body,
            ),
        )
        .await?;
    let request: CompactSessionRequest = serde_json::from_slice(&body).map_err(|_| {
        error_response_coded(
            StatusCode::BAD_REQUEST,
            "Invalid context compaction request.",
            "context_compaction_invalid",
        )
    })?;
    validate_requested_chat_session_id(&session_id)?;
    let action = bound_action_identity(
        &principal,
        Some(&session_id),
        request.client_action_id,
        &body,
        RunStartIdempotencyKind::ContextCompaction,
    )?;
    let mut data = chat_request_into_data(ChatRequest {
        session_id: Some(session_id),
        context: request.memory_disabled.then(|| serde_json::Map::from_iter([(
            "edge_profile".into(),
            serde_json::json!({astra_turn_core::chat_turn_edge_profile::EDGE_PROFILE_KEY_RESTRICTED_TOOL_NAMES: ["memory"]}),
        )])),
        attached_session_cursor: request.attached_session_cursor,
        model_selection: request.model_selection,
        requested_model_policy: request.requested_model_policy,
        ..Default::default()
    });
    // As in bound chat, durable admission validates Session ownership and
    // the attached cursor in the same transaction that wins the Run slot.
    data.run_start_idempotency = Some(action);
    data.forward_headers = collect_forward_headers(&headers);
    inject_effective_runtime_context(&state, &principal, &mut data).await?;
    let stream = admit_bound_action(&state, principal.user.user_id, data).await?;
    compact_session_result(stream).await.map(Json)
}

fn unconfirmed_compaction(run_id: &str) -> (StatusCode, Json<ErrorResponse>) {
    error_response_coded_with_metadata(
        StatusCode::SERVICE_UNAVAILABLE,
        "Could not confirm compaction. Check the Run before retrying.",
        "context_compaction_unconfirmed",
        serde_json::json!({"run_id":run_id}),
    )
}

/// Only the terminal receipt carries both the committed disposition and the
/// history estimates. Ignore provisional compaction progress on the live lane.
async fn compact_session_result(
    mut stream: astra_services::ChatStreamRecord,
) -> Result<CompactSessionResponse, (StatusCode, Json<ErrorResponse>)> {
    let run_id = stream.run_id;
    let mut retained = stream.events.into_iter();
    loop {
        let event = match retained.next() {
            Some(event) => event,
            None => match stream.event_rx.as_mut() {
                Some(receiver) => receiver
                    .recv()
                    .await
                    .ok_or_else(|| unconfirmed_compaction(&run_id))?,
                None => return Err(unconfirmed_compaction(&run_id)),
            },
        };
        // A live reattachment can deliver durable envelopes just like retained replay.
        // Require the canonical receipt's own run ID and status on every path.
        let event = transform_run_event_for_client(event);
        if event["type"] != "run_finished" || event["run_id"] != run_id {
            continue;
        }
        if event["status"] != "completed" || event["context_not_saved"] == true {
            return Err(error_response_coded_with_metadata(
                StatusCode::CONFLICT,
                event["error"]
                    .as_str()
                    .unwrap_or("The context compaction did not complete."),
                event["error_code"]
                    .as_str()
                    .filter(|code| {
                        matches!(
                            *code,
                            "context_compaction_pending_input" | "session_context_needs_repair"
                        )
                    })
                    .unwrap_or("context_compaction_failed"),
                serde_json::json!({"run_id":run_id,"status":event["status"]}),
            ));
        }
        let stats: astra_services::runs::ContextCompactionStats =
            serde_json::from_value(event["context_compaction"].clone())
                .map_err(|_| unconfirmed_compaction(&run_id))?;
        let cursor = serde_json::from_value::<Option<astra_turn_types::SessionCursorV1>>(
            event["canonical_context_cursor"].clone(),
        )
        .map_err(|_| unconfirmed_compaction(&run_id))?;
        let status = match (
            cursor.is_some(),
            stats.tokens_before.cmp(&stats.tokens_after),
        ) {
            (true, std::cmp::Ordering::Greater) => CompactSessionStatus::Applied,
            (false, std::cmp::Ordering::Equal) if stats.messages_removed == 0 => {
                CompactSessionStatus::Unchanged
            }
            _ => return Err(unconfirmed_compaction(&run_id)),
        };
        return Ok(CompactSessionResponse {
            run_id,
            status,
            tokens_before: stats.tokens_before,
            tokens_after: stats.tokens_after,
            messages_removed: stats.messages_removed,
            canonical_context_cursor: cursor,
        });
    }
}

pub(super) async fn chat_stream_handler(
    State(state): State<AppState>,
    trace: Option<Extension<RequestTrace>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    ChatBody(body): ChatBody,
) -> Response {
    let request_id = trace
        .as_ref()
        .map(|Extension(trace)| trace.request_id.clone());
    let principal = match state
        .auth_service
        .current_principal_for_request(
            &headers,
            external_request_descriptor(&method, &uri, &headers, "/chat/stream", &body),
        )
        .await
    {
        Ok(principal) => principal,
        Err((status, mut error)) => {
            mark_attempt_rejected(&mut error.0);
            if status == StatusCode::UNAUTHORIZED {
                if let Some(metadata) = error
                    .0
                    .metadata
                    .as_mut()
                    .and_then(serde_json::Value::as_object_mut)
                {
                    metadata.insert("http_status".into(), serde_json::json!(401));
                }
            }
            return sse_error_response_from_error_with_request_id(
                status,
                error.0,
                request_id.as_deref(),
            );
        }
    };
    let request = match parse_chat_request_body(&body) {
        Ok(request) => request,
        Err((status, mut error)) => {
            mark_attempt_rejected(&mut error.0);
            return sse_error_response_from_error_with_request_id(
                status,
                error.0,
                request_id.as_deref(),
            );
        }
    };
    let user = principal.user.clone();
    let action = match chat_action_identity(&principal, &request, &body) {
        Ok(action) => action,
        Err((status, mut error)) => {
            mark_attempt_rejected(&mut error.0);
            return sse_error_response_from_error_with_request_id(
                status,
                error.0,
                request_id.as_deref(),
            );
        }
    };

    let action_ack = request
        .client_action_id
        .zip(action.as_ref().map(|identity| identity.run_id().to_owned()));
    let mut chat_data = chat_request_into_data(request);
    chat_data.run_start_idempotency = action;
    if let Err(reason) = chat_data.validate_external_invocation() {
        let (status, mut error) = error_response_coded(
            StatusCode::BAD_REQUEST,
            reason,
            "external_invocation_invalid",
        );
        mark_attempt_rejected(&mut error.0);
        return sse_error_response_from_error_with_request_id(
            status,
            error.0,
            request_id.as_deref(),
        );
    }
    chat_data.forward_headers = collect_forward_headers(&headers);
    if let Some(Extension(trace)) = trace {
        chat_data
            .forward_headers
            .entry("x-request-id".to_string())
            .or_insert(trace.request_id);
    }
    let requested_session_id = chat_data.session_id.clone();
    let requested_session_id_for_diagnostics = requested_session_id
        .as_deref()
        .filter(|session_id| astra_services::validate_persisted_session_id(session_id).is_ok());
    let requested_agent_id = chat_data.agent_id.clone();
    let (resolved, runtime_context) = tokio::join!(
        async {
            if requested_session_id.is_some() {
                resolve_or_create_chat_session(
                    &state,
                    &user,
                    requested_session_id.clone(),
                    requested_agent_id,
                    false,
                    principal.is_provider_authorized_request(),
                    Some(&principal),
                )
                .await
                .map(Some)
            } else {
                Ok(None)
            }
        },
        inject_effective_runtime_context(&state, &principal, &mut chat_data),
    );
    let resolved = match resolved {
        Ok(resolved) => resolved,
        Err((status, mut error)) => {
            mark_attempt_rejected(&mut error.0);
            return sse_error_response_from_error_with_context(
                status,
                error.0,
                SseErrorContext {
                    request_id: request_id.as_deref(),
                    session_id: requested_session_id_for_diagnostics,
                    ..SseErrorContext::default()
                },
            );
        }
    };
    if let Some(resolved) = resolved {
        resolved.apply_to(&mut chat_data);
    }
    if let Err((status, mut error)) = runtime_context {
        mark_attempt_rejected(&mut error.0);
        return sse_error_response_from_error_with_context(
            status,
            error.0,
            SseErrorContext {
                request_id: request_id.as_deref(),
                session_id: chat_data.session_id.as_deref(),
                ..SseErrorContext::default()
            },
        );
    }
    let mut error_session_id = chat_data.session_id.clone();
    let lifecycle = &state.execution.run_lifecycle_service;
    let result = if chat_data.run_start_idempotency.is_some() {
        admit_bound_action(&state, user.user_id, chat_data).await
    } else if requested_session_id.is_some() {
        lifecycle.stream_chat(user.user_id.clone(), chat_data).await
    } else {
        let agent_id = chat_data.agent_id.clone();
        let create_session = Box::pin(async {
            let resolved = resolve_or_create_chat_session(
                &state,
                &user,
                None,
                agent_id,
                false,
                principal.is_provider_authorized_request(),
                Some(&principal),
            )
            .await?;
            error_session_id = resolved.session_id.clone();
            Ok(resolved)
        });
        lifecycle
            .stream_chat_with_session(user.user_id.clone(), chat_data, create_session)
            .await
    };
    match result {
        Ok(mut stream) => {
            let action_ack = action_ack.filter(|(_, run_id)| {
                run_id == &stream.run_id
                    && requested_session_id.as_deref() == Some(&stream.session_id)
            });
            let mut response = if let Some(event_rx) = stream.event_rx.take() {
                // Incremental SSE streaming: convert channel into SSE body.
                let session_id = stream.session_id.clone();
                let run_id = stream.run_id.clone();
                crate::server::http_helpers::sse_run_stream_response(
                    session_id,
                    run_id,
                    request_id.clone(),
                    event_rx,
                    stream.attachment_completion,
                )
            } else {
                // Replay retained events for an already-settled durable run.
                let mut events = vec![serde_json::json!({
                    "type": "session_info",
                    "session_id": stream.session_id,
                    "run_id": stream.run_id,
                })];
                events.extend(transform_stream_run_events_for_client(
                    &stream.run_id,
                    stream.events,
                ));
                sse_json_response(events)
            };
            if let Some((action_id, _)) = action_ack {
                response.headers_mut().insert(
                    astra_server_types::CHAT_ACTION_HEADER,
                    axum::http::HeaderValue::from_str(&action_id.to_string())
                        .expect("UUID is a valid header value"),
                );
            }
            response
        }
        Err((status, error)) => sse_error_response_from_error_with_context(
            status,
            error.0,
            SseErrorContext {
                request_id: request_id.as_deref(),
                session_id: error_session_id.as_deref(),
                ..SseErrorContext::default()
            },
        ),
    }
}

fn chat_action_identity(
    principal: &AuthPrincipal,
    request: &ChatRequest,
    body: &Bytes,
) -> Result<Option<astra_services::runs::RunStartIdempotency>, (StatusCode, Json<ErrorResponse>)> {
    let Some(action_id) = request.client_action_id else {
        return Ok(None);
    };
    bound_action_identity(
        principal,
        request.session_id.as_deref(),
        action_id,
        body,
        RunStartIdempotencyKind::ChatAction,
    )
    .map(Some)
}

fn bound_action_identity(
    principal: &AuthPrincipal,
    session_id: Option<&str>,
    action_id: Uuid,
    body: &Bytes,
    kind: RunStartIdempotencyKind,
) -> Result<RunStartIdempotency, (StatusCode, Json<ErrorResponse>)> {
    let session_id = session_id
        .filter(|session_id| astra_services::validate_persisted_session_id(session_id).is_ok());
    let Some(session_id) = session_id.filter(|_| {
        action_id.get_version_num() == 4 && !principal.is_provider_authorized_request()
    }) else {
        return Err(error_response_coded(
            StatusCode::BAD_REQUEST,
            "A chat action needs a version 4 UUID and a bound Session",
            "chat_action_invalid",
        ));
    };
    let run_id =
        RunStartIdempotency::chat_action_run_id(&principal.user.user_id, session_id, action_id);
    let fingerprint = chat_action_fingerprint(body).map_err(|_| {
        error_response_coded(
            StatusCode::BAD_REQUEST,
            "Invalid chat action body",
            "chat_action_invalid",
        )
    })?;
    Ok(RunStartIdempotency::new(kind, run_id, fingerprint).expect("bounded action digests"))
}

fn chat_action_fingerprint(body: &Bytes) -> Result<String, serde_json::Error> {
    let mut payload: serde_json::Value = serde_json::from_slice(body)?;
    // These two fields describe the checkout at send time. The first
    // accepted submission retains its actual context. Keep every other
    // request field in the comparison, including the workspace, executor,
    // requested model, and tool permissions.
    if let Some(profile) = payload
        .pointer_mut("/context/edge_profile")
        .and_then(serde_json::Value::as_object_mut)
    {
        profile.remove("environment_volatile");
        profile.remove("git_branch");
    }
    payload.sort_all_objects();
    Ok(format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(&payload)?)
    ))
}

#[cfg(test)]
mod session_resolution_tests {
    use std::sync::Arc;

    use astra_core::error_response;
    use async_trait::async_trait;
    use tokio::sync::Mutex;

    use crate::{
        AppState, AuthUserRecord, ErrorResponse, HealthChecker, ServiceInfo, SessionActivityRecord,
        SessionCreateRequestData, SessionListFilter, SessionListRecord, SessionRecord,
        SessionService, SessionUpdateRequestData,
    };

    use super::*;

    #[test]
    fn session_error_normalization_preserves_only_confirmed_missing_code() {
        for (status, code, expected_code) in [
            (
                StatusCode::NOT_FOUND,
                Some("session_not_found"),
                Some("session_not_found"),
            ),
            (StatusCode::NOT_FOUND, None, None),
            (StatusCode::NOT_FOUND, Some("resource_not_found"), None),
            (
                StatusCode::FORBIDDEN,
                Some("permission_denied"),
                Some("permission_denied"),
            ),
            (
                StatusCode::SERVICE_UNAVAILABLE,
                Some("storage_unavailable"),
                Some("storage_unavailable"),
            ),
        ] {
            let error = match code {
                Some(code) => error_response_coded(status, "private lookup detail", code),
                None => error_response(status, "private lookup detail"),
            };
            let normalized = normalize_chat_session_error(error);
            assert_eq!(normalized.0, status);
            assert_eq!(normalized.1.0.error_code.as_deref(), expected_code);
            if status == StatusCode::NOT_FOUND {
                assert_eq!(normalized.1.0.detail, "Session not found");
            }
        }
    }

    #[derive(Clone)]
    struct StubHealthChecker;

    #[async_trait]
    impl HealthChecker for StubHealthChecker {
        async fn database_healthy(&self) -> bool {
            true
        }
    }

    #[derive(Clone, Default)]
    pub(super) struct RecordingSessionService {
        created: Arc<Mutex<Vec<(String, SessionCreateRequestData)>>>,
        missing_sessions: Arc<Mutex<Vec<String>>>,
        looked_up_session_ids: Arc<Mutex<Vec<String>>>,
        fail_creation: bool,
    }

    impl RecordingSessionService {
        async fn mark_missing(&self, session_id: &str) {
            self.missing_sessions
                .lock()
                .await
                .push(session_id.to_string());
        }

        pub(super) async fn created_requests(&self) -> Vec<(String, SessionCreateRequestData)> {
            self.created.lock().await.clone()
        }

        pub(super) async fn looked_up_session_ids(&self) -> Vec<String> {
            self.looked_up_session_ids.lock().await.clone()
        }
    }

    #[async_trait]
    impl SessionService for RecordingSessionService {
        async fn create_session(
            &self,
            user_id: String,
            request: SessionCreateRequestData,
        ) -> Result<SessionRecord, (StatusCode, Json<ErrorResponse>)> {
            self.created
                .lock()
                .await
                .push((user_id.clone(), request.clone()));
            if self.fail_creation {
                tokio::task::yield_now().await;
                return Err(error_response(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "creation failed",
                ));
            }
            Ok(SessionRecord {
                session_id: "s-created".to_string(),
                user_id,
                agent_id: request.agent_id,
                title: Some("Created".to_string()),
                metadata: request.metadata.unwrap_or_default(),
                status: "active".to_string(),
                event_count: 0,
                created_at: "2026-01-01T00:00:00".to_string(),
                updated_at: Some("2026-01-01T00:00:00".to_string()),
                ended_at: None,
            })
        }

        async fn list_sessions(
            &self,
            _filter: SessionListFilter,
        ) -> Result<SessionListRecord, (StatusCode, Json<ErrorResponse>)> {
            Ok(SessionListRecord {
                sessions: Vec::new(),
                total: Some(0),
                limit: 20,
                next_cursor: None,
            })
        }

        async fn get_session(
            &self,
            session_id: String,
            user_id: String,
        ) -> Result<SessionRecord, (StatusCode, Json<ErrorResponse>)> {
            self.looked_up_session_ids
                .lock()
                .await
                .push(session_id.clone());
            if self
                .missing_sessions
                .lock()
                .await
                .iter()
                .any(|missing| missing == &session_id)
            {
                return Err(error_response(
                    StatusCode::NOT_FOUND,
                    "session lookup missed backing record",
                ));
            }

            Ok(SessionRecord {
                session_id,
                user_id,
                agent_id: None,
                title: Some("Existing".to_string()),
                metadata: serde_json::Map::new(),
                status: "active".to_string(),
                event_count: 0,
                created_at: "2026-01-01T00:00:00".to_string(),
                updated_at: Some("2026-01-01T00:00:00".to_string()),
                ended_at: None,
            })
        }

        async fn get_session_for_provider_request(
            &self,
            session_id: String,
            user_id: String,
        ) -> Result<SessionRecord, (StatusCode, Json<ErrorResponse>)> {
            self.get_session(session_id, user_id)
                .await
                .map_err(|error| {
                    if error.0 == StatusCode::NOT_FOUND {
                        error_response_coded(
                            StatusCode::NOT_FOUND,
                            "confirmed absence",
                            "session_not_found",
                        )
                    } else {
                        error
                    }
                })
        }

        async fn update_session(
            &self,
            session_id: String,
            user_id: String,
            _request: SessionUpdateRequestData,
        ) -> Result<SessionRecord, (StatusCode, Json<ErrorResponse>)> {
            self.get_session(session_id, user_id).await
        }

        async fn delete_session(
            &self,
            _session_id: String,
            _user_id: String,
        ) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
            Ok(())
        }

        async fn get_session_activity(
            &self,
            _session_id: String,
            _user_id: String,
            _limit: u32,
            _cursor: Option<astra_services::auth::SessionActivityCursor>,
        ) -> Result<SessionActivityRecord, (StatusCode, Json<ErrorResponse>)> {
            Ok(SessionActivityRecord {
                session_id: String::new(),
                activities: vec![],
                total: 0,
                limit: 20,
                next_cursor: None,
            })
        }
    }

    fn test_user() -> AuthUserRecord {
        AuthUserRecord {
            user_id: "u1".to_string(),
            username: "test-user".to_string(),
            email: "u1@example.test".to_string(),
            display_name: None,
        }
    }

    #[tokio::test]
    async fn failed_chat_session_creation_does_not_consume_quota() {
        use astra_services::resource_governor::{InMemoryResourceGovernor, ResourceGovernor};

        let governor = Arc::new(InMemoryResourceGovernor::new());
        let mut state = AppState::new(ServiceInfo::default(), Arc::new(StubHealthChecker))
            .with_session_service(Arc::new(RecordingSessionService {
                fail_creation: true,
                ..Default::default()
            }));
        state.resource_governor = governor.clone();
        let result =
            resolve_or_create_chat_session(&state, &test_user(), None, None, false, false, None)
                .await;
        assert!(result.is_err());
        assert_eq!(result.err().unwrap().0, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(governor.get_usage("u1").await.sessions_created, 0);
    }

    #[tokio::test]
    async fn resolve_or_create_chat_session_id_creates_session_for_new_lifecycle_turn() {
        let session_service = RecordingSessionService::default();
        let state = AppState::new(ServiceInfo::default(), Arc::new(StubHealthChecker))
            .with_session_service(Arc::new(session_service.clone()));

        let resolved = resolve_or_create_chat_session(
            &state,
            &test_user(),
            None,
            Some("agent-1".to_string()),
            false,
            false,
            None,
        )
        .await
        .expect("session resolution should succeed");

        assert_eq!(resolved.session_id.as_deref(), Some("s-created"));
        assert!(
            resolved.session_admission_facts.is_none(),
            "a custom session creator without admission facts must retain the lifecycle fallback"
        );

        let created = session_service.created_requests().await;
        assert_eq!(created.len(), 1);
        assert_eq!(created[0].0, "u1");
        assert_eq!(created[0].1.agent_id.as_deref(), Some("agent-1"));
        assert_eq!(
            created[0]
                .1
                .metadata
                .as_ref()
                .and_then(|metadata| metadata.get("agent_id"))
                .and_then(serde_json::Value::as_str),
            Some("agent-1")
        );
    }

    #[tokio::test]
    async fn resolve_or_create_chat_session_id_rejects_unknown_requested_session() {
        let session_service = RecordingSessionService::default();
        session_service.mark_missing("missing-session").await;

        let state = AppState::new(ServiceInfo::default(), Arc::new(StubHealthChecker))
            .with_session_service(Arc::new(session_service));

        let error = resolve_or_create_chat_session_id(
            &state,
            &test_user(),
            Some("missing-session".to_string()),
            None,
            false,
        )
        .await
        .expect_err("missing session should be rejected");

        assert_eq!(error.0, StatusCode::NOT_FOUND);
        assert_eq!(error.1.0.detail, "Session not found");
        assert_eq!(error.1.0.error_code, None);
    }

    #[tokio::test]
    async fn custom_session_service_keeps_authoritative_plan_fallback_available() {
        let session_service = RecordingSessionService::default();
        let state = AppState::new(ServiceInfo::default(), Arc::new(StubHealthChecker))
            .with_session_service(Arc::new(session_service));

        let resolved = resolve_or_create_chat_session(
            &state,
            &test_user(),
            Some("existing-session".to_string()),
            None,
            false,
            false,
            None,
        )
        .await
        .expect("custom session service should resolve an existing session");

        assert_eq!(resolved.session_id.as_deref(), Some("existing-session"));
        assert!(
            resolved.session_admission_facts.is_none(),
            "implementations without the optimized admission read must let the lifecycle perform its authoritative plan lookup"
        );
    }

    #[tokio::test]
    async fn provider_missing_session_is_reported_without_creating_a_replacement() {
        let session_service = RecordingSessionService::default();
        session_service.mark_missing("missing-session").await;
        let state = AppState::new(ServiceInfo::default(), Arc::new(StubHealthChecker))
            .with_session_service(Arc::new(session_service.clone()));
        let error = match resolve_or_create_chat_session(
            &state,
            &test_user(),
            Some("missing-session".to_string()),
            None,
            false,
            true,
            None,
        )
        .await
        {
            Err(error) => error,
            Ok(_) => panic!("missing session must fail before run creation"),
        };
        assert_eq!(error.0, StatusCode::NOT_FOUND);
        assert_eq!(error.1.0.error_code.as_deref(), Some("session_not_found"));
        assert!(session_service.created_requests().await.is_empty());
        assert_eq!(
            session_service.looked_up_session_ids().await,
            vec!["missing-session"]
        );
    }

    #[tokio::test]
    async fn resolve_or_create_chat_session_id_rejects_invalid_id_before_lookup() {
        let session_service = RecordingSessionService::default();
        let state = AppState::new(ServiceInfo::default(), Arc::new(StubHealthChecker))
            .with_session_service(Arc::new(session_service.clone()));
        let invalid_session_id = "x".repeat(4 * 1024 * 1024);

        let error = resolve_or_create_chat_session_id(
            &state,
            &test_user(),
            Some(invalid_session_id),
            None,
            false,
        )
        .await
        .expect_err("oversized session id must be rejected");

        assert_eq!(error.0, StatusCode::BAD_REQUEST);
        assert_eq!(error.1.0.error_code.as_deref(), Some("session_id_invalid"));
        assert!(session_service.looked_up_session_ids().await.is_empty());
    }

    #[tokio::test]
    async fn resolve_or_create_chat_session_id_strips_untrusted_session_when_service_unconfigured()
    {
        let state = AppState::new(ServiceInfo::default(), Arc::new(StubHealthChecker));

        let session_id = resolve_or_create_chat_session_id(
            &state,
            &test_user(),
            Some("client-supplied".to_string()),
            None,
            false,
        )
        .await
        .expect("unconfigured service should fall back to server session creation");

        assert_eq!(session_id, None);
    }

    #[tokio::test]
    async fn resolve_or_create_chat_session_id_keeps_trusted_bound_session_when_service_unconfigured()
     {
        let state = AppState::new(ServiceInfo::default(), Arc::new(StubHealthChecker));

        let session_id = resolve_or_create_chat_session_id(
            &state,
            &test_user(),
            Some("bound-session".to_string()),
            None,
            true,
        )
        .await
        .expect("trusted server-bound session should survive unconfigured lookup");

        assert_eq!(session_id.as_deref(), Some("bound-session"));
    }
}

/// `/chat/stream` lifecycle HTTP behavior.
#[cfg(test)]
pub(crate) mod chat_stream_lifecycle_tests {
    use std::sync::Arc;

    use astra_core::error_response_coded;
    use astra_services::runs::{
        CancelRunRecord, ChatRequestData, ChatRunRecord, ChatStreamRecord, RunLifecycleService,
        RunListRecord, RunStatusRecord,
    };
    use async_trait::async_trait;
    use axum::{
        Json,
        body::{self, Body},
        http::{HeaderMap, Request, StatusCode},
    };
    use tokio::sync::Mutex;
    use tower::util::ServiceExt;

    use crate::{
        AppState, AuthLoginRequestData, AuthRefreshRequestData, AuthRegisterRequestData,
        AuthService, AuthTokenRecord, AuthUserRecord, ErrorResponse, HealthChecker, ServiceInfo,
        SessionActivityRecord, SessionCreateRequestData, SessionListFilter, SessionListRecord,
        SessionRecord, SessionService, SessionUpdateRequestData, build_app,
    };

    pub(crate) fn authenticated_app(lifecycle: Arc<dyn RunLifecycleService>) -> axum::Router {
        build_app(
            AppState::new(ServiceInfo::default(), Arc::new(StubHealthChecker))
                .with_auth_service(Arc::new(StubAuthService))
                .with_run_lifecycle_service(lifecycle),
        )
    }

    pub(crate) async fn post_compact(
        app: &axum::Router,
        session: &str,
        payload: &serde_json::Value,
    ) -> (StatusCode, serde_json::Value) {
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/sessions/{session}/context:compact"))
                    .header("authorization", "Bearer good-token")
                    .header("content-type", "application/json")
                    .body(Body::from(payload.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let bytes = body::to_bytes(response.into_body(), 1 << 20).await.unwrap();
        (status, serde_json::from_slice(&bytes).unwrap())
    }

    #[tokio::test]
    async fn compact_requires_the_same_root_receipt_on_live_reattach_and_replay() {
        use serde_json::{Value, json};

        fn stream(events: Vec<Value>, live: Vec<Value>) -> ChatStreamRecord {
            let (tx, rx) = tokio::sync::mpsc::channel(live.len().max(1));
            for event in live {
                tx.try_send(event).unwrap();
            }
            ChatStreamRecord {
                attachment_completion: None,
                session_id: "s".into(),
                run_id: "root".into(),
                events,
                event_rx: Some(rx.into()),
            }
        }

        let stats = json!({"tokens_before":42,"tokens_after":42,"messages_removed":0});
        let live = json!({"type":"run_finished","run_id":"root","status":"completed","context_compaction":stats});
        let durable = json!({"event_type":"run_finished","data":{
            "run_id":"root","status":"completed","context_compaction":stats
        }});
        let child =
            json!({"event_type":"run_finished","data":{"run_id":"child","status":"failed"}});
        for source in [
            stream(vec![], vec![live]),
            stream(vec![child.clone()], vec![durable.clone()]),
            stream(vec![durable.clone()], vec![]),
        ] {
            let result = super::compact_session_result(source).await.unwrap();
            assert_eq!(result.status, super::CompactSessionStatus::Unchanged);
            assert_eq!(result.tokens_after, 42);
            assert_eq!(result.run_id, "root");
        }

        for (data, expected) in [
            (child, StatusCode::SERVICE_UNAVAILABLE),
            (
                json!({"type":"run_finished","status":"completed","context_compaction":stats}),
                StatusCode::SERVICE_UNAVAILABLE,
            ),
            (
                json!({"type":"run_finished","run_id":"root","context_compaction":stats}),
                StatusCode::CONFLICT,
            ),
            (
                json!({"event_type":"run_finished","data":{"run_id":"root","status":"failed","error_code":"context_compaction_pending_input"}}),
                StatusCode::CONFLICT,
            ),
            (
                json!({"event_type":"run_finished","data":{"run_id":"root","status":"completed","context_not_saved":true,"context_compaction":stats}}),
                StatusCode::CONFLICT,
            ),
        ] {
            let (status, _) = super::compact_session_result(stream(vec![], vec![data]))
                .await
                .unwrap_err();
            assert_eq!(status, expected);
        }
    }

    #[tokio::test]
    async fn compact_accepts_only_a_bound_action_and_requires_a_terminal_receipt() {
        let lifecycle = RecordingStreamChatLifecycle::default();
        let app = authenticated_app(Arc::new(lifecycle.clone()));
        let id = uuid::Uuid::new_v4();
        for payload in [
            serde_json::json!({}),
            serde_json::json!({"client_action_id":uuid::Uuid::nil()}),
            serde_json::json!({"client_action_id":id, "message":"/compact"}),
            serde_json::json!({"client_action_id":id,"context":{"messages":[]}}),
        ] {
            assert_eq!(
                post_compact(&app, "s", &payload).await.0,
                StatusCode::BAD_REQUEST
            );
        }
        assert!(lifecycle.recorded_requests().await.is_empty());
        // A generic chat completion cannot establish that Context was saved.
        let (status, _) = post_compact(
            &app,
            "s",
            &serde_json::json!({"client_action_id":id,"memory_disabled":true,"model_selection":{"offering_id":"small"}}),
        )
        .await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        let requests = lifecycle.recorded_requests().await;
        assert_eq!(requests.len(), 1);
        assert!(requests[0].is_context_compaction());
        assert_eq!(
            requests[0].context.as_ref().unwrap()["edge_profile"]["restricted_tool_names"],
            serde_json::json!(["memory"])
        );
        assert_eq!(requests[0].session_id.as_deref(), Some("s"));
        assert!(requests[0].message.is_empty() && requests[0].parts.is_empty());
    }

    fn sse_json_events(body: &str) -> Vec<serde_json::Value> {
        body.split("\n\n")
            .filter_map(|frame| frame.strip_prefix("data: "))
            .filter(|data| *data != "[DONE]")
            .map(|data| serde_json::from_str(data).expect("SSE data must be JSON"))
            .collect()
    }

    #[tokio::test]
    async fn external_invocation_checks_effective_policy_before_chat_dispatch() {
        use astra_services::runs::{DurableExecutionRestrictions, ExecutionDeadlineAuthority};
        use serde_json::json;
        let lifecycle = RecordingStreamChatLifecycle::default();
        let app = build_app(
            AppState::new(ServiceInfo::default(), Arc::new(StubHealthChecker))
                .with_auth_service(Arc::new(StubAuthService))
                .with_session_service(Arc::new(CaptureEnabledSessionService))
                .with_run_lifecycle_service(Arc::new(lifecycle.clone())),
        );
        let valid = json!({
            "session_id":"capture-session","message":"hi","client_action_id":uuid::Uuid::new_v4(),
            "model_selection":{"offering_id":"small"},
            "execution_policy":{"external_invocation":"model_only_v1","turn_intent":"fixed_default","skill_auto_route":"disabled"},
            "execution_budget":{"hard_turn_limit":4},"execution_time_budget":{"remaining_seconds":60},
            "interaction_mode":"deny","interactive_client":false,
            "allow_tools":[],"enabled_tools":[],"allow_skills":[],"allow_skill_sources":[]
        });
        for (path, value) in [
            ("/execution_policy/external_invocation", json!("future")),
            ("/execution_policy/turn_intent", json!("auto")),
            ("/execution_policy/skill_auto_route", json!("auto")),
            ("/client_action_id", json!(null)),
            ("/allow_tools", json!(["shell"])),
            ("/enabled_tools", json!(null)),
            ("/allow_skills", json!(null)),
            ("/allow_skill_sources", json!(null)),
            ("/interactive_client", json!(true)),
            ("/interaction_mode", json!("auto")),
            ("/model_selection", json!(null)),
            ("/execution_budget/hard_turn_limit", json!(0)),
            ("/execution_time_budget/remaining_seconds", json!(0)),
            ("/context", json!({"edge_profile":{}})),
            ("/agent_id", json!("other")),
            ("", json!(null)),
        ] {
            let mut payload = valid.clone();
            if !path.is_empty() {
                if let Some(field) = payload.pointer_mut(path) {
                    *field = value;
                } else {
                    payload[&path[1..]] = value;
                }
            }
            let response = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri("/chat/stream")
                        .header("authorization", "Bearer good-token")
                        .header("content-type", "application/json")
                        .body(Body::from(payload.to_string()))
                        .unwrap(),
                )
                .await
                .unwrap();
            let bytes = body::to_bytes(response.into_body(), 1024 * 1024)
                .await
                .unwrap();
            let events = sse_json_events(std::str::from_utf8(&bytes).unwrap());
            if !path.is_empty() {
                assert_eq!(
                    events[0]["metadata"]["attempt_admission_state"], "rejected",
                    "{path}: {events:?}"
                );
                assert!(lifecycle.recorded_requests().await.is_empty());
            } else {
                assert_eq!(lifecycle.recorded_requests().await.len(), 1, "{events:?}");
            }
        }
        let mut request = lifecycle.recorded_requests().await.remove(0);
        assert!(DurableExecutionRestrictions::from_admitted_request(&request).is_err());
        request.admitted_execution_deadline = Some(
            ExecutionDeadlineAuthority::from_budget_at(
                request.execution_time_budget.unwrap(),
                1000,
            )
            .unwrap(),
        );
        let frozen = DurableExecutionRestrictions::from_admitted_request(&request).unwrap();
        assert!(matches!(
            frozen,
            DurableExecutionRestrictions::ModelOnly { .. }
        ));
        assert_eq!(frozen.execution_deadline_unix_ms(), Some(61000));
        request.allow_tools = None;
        assert!(DurableExecutionRestrictions::from_admitted_request(&request).is_err());
    }

    #[tokio::test]
    async fn chat_stream_early_rejections_prove_only_this_attempt_was_not_admitted() {
        for (authorization, payload, kind) in [
            ("Bearer revoked-token", r#"{"message":"hi"}"#, "auth"),
            ("Bearer good-token", "not JSON", "invalid_request"),
        ] {
            let lifecycle = RecordingStreamChatLifecycle::default();
            let app = build_app(
                AppState::new(ServiceInfo::default(), Arc::new(StubHealthChecker))
                    .with_auth_service(Arc::new(StubAuthService))
                    .with_session_service(Arc::new(StubSessionService))
                    .with_run_lifecycle_service(Arc::new(lifecycle.clone())),
            );
            let response = app
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri("/chat/stream")
                        .header("authorization", authorization)
                        .header("content-type", "application/json")
                        .body(Body::from(payload))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let bytes = body::to_bytes(response.into_body(), 1024 * 1024)
                .await
                .unwrap();
            let events = sse_json_events(std::str::from_utf8(&bytes).unwrap());
            assert_eq!(events.len(), 1);
            assert_eq!(events[0]["type"], "error");
            assert_eq!(events[0]["error_kind"], kind);
            assert_eq!(events[0]["metadata"]["attempt_admission_state"], "rejected");
            assert!(events[0]["metadata"].get("admission_state").is_none());
            assert!(events[0].get("run_id").is_none());
            assert!(lifecycle.recorded_requests().await.is_empty());
        }
    }

    #[derive(Clone)]
    struct StubHealthChecker;

    #[async_trait]
    impl HealthChecker for StubHealthChecker {
        async fn database_healthy(&self) -> bool {
            true
        }
    }

    #[derive(Clone)]
    struct StubAuthService;

    #[async_trait]
    impl AuthService for StubAuthService {
        async fn register(
            &self,
            _request: AuthRegisterRequestData,
        ) -> Result<AuthUserRecord, (StatusCode, Json<ErrorResponse>)> {
            unreachable!()
        }

        async fn login(
            &self,
            _request: AuthLoginRequestData,
        ) -> Result<AuthTokenRecord, (StatusCode, Json<ErrorResponse>)> {
            unreachable!()
        }

        async fn refresh(
            &self,
            _request: AuthRefreshRequestData,
        ) -> Result<AuthTokenRecord, (StatusCode, Json<ErrorResponse>)> {
            unreachable!()
        }

        async fn logout(
            &self,
            _request: AuthRefreshRequestData,
        ) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
            unreachable!()
        }

        async fn current_user(
            &self,
            headers: &HeaderMap,
        ) -> Result<AuthUserRecord, (StatusCode, Json<ErrorResponse>)> {
            if headers
                .get("authorization")
                .and_then(|value| value.to_str().ok())
                == Some("Bearer good-token")
            {
                Ok(AuthUserRecord {
                    user_id: "u1".to_string(),
                    username: "test-user".to_string(),
                    email: "u1@example.test".to_string(),
                    display_name: None,
                })
            } else {
                Err((
                    StatusCode::UNAUTHORIZED,
                    Json(ErrorResponse::new("Not authenticated".to_string())),
                ))
            }
        }
    }

    #[derive(Clone)]
    struct StubSessionService;

    #[derive(Clone)]
    struct CaptureEnabledSessionService;

    #[derive(Clone, Default)]
    struct RecordingCreateRunLifecycle {
        requests: Arc<Mutex<Vec<ChatRequestData>>>,
    }

    impl RecordingCreateRunLifecycle {
        async fn recorded_requests(&self) -> Vec<ChatRequestData> {
            self.requests.lock().await.clone()
        }
    }

    #[derive(Clone, Default)]
    struct RecordingStreamChatLifecycle {
        requests: Arc<Mutex<Vec<ChatRequestData>>>,
        carriers: Arc<Mutex<Vec<astra_logging::trace_context::Carrier>>>,
    }

    impl RecordingStreamChatLifecycle {
        async fn recorded_requests(&self) -> Vec<ChatRequestData> {
            self.requests.lock().await.clone()
        }
    }

    #[async_trait]
    impl SessionService for StubSessionService {
        async fn create_session(
            &self,
            user_id: String,
            request: SessionCreateRequestData,
        ) -> Result<SessionRecord, (StatusCode, Json<ErrorResponse>)> {
            Ok(SessionRecord {
                session_id: "s-created".to_string(),
                user_id,
                agent_id: request.agent_id,
                title: Some("Created".to_string()),
                metadata: request.metadata.unwrap_or_default(),
                status: "active".to_string(),
                event_count: 0,
                created_at: "2026-01-01T00:00:00".to_string(),
                updated_at: Some("2026-01-01T00:00:00".to_string()),
                ended_at: None,
            })
        }

        async fn list_sessions(
            &self,
            _filter: SessionListFilter,
        ) -> Result<SessionListRecord, (StatusCode, Json<ErrorResponse>)> {
            Ok(SessionListRecord {
                sessions: Vec::new(),
                total: Some(0),
                limit: 20,
                next_cursor: None,
            })
        }

        async fn get_session(
            &self,
            session_id: String,
            user_id: String,
        ) -> Result<SessionRecord, (StatusCode, Json<ErrorResponse>)> {
            Ok(SessionRecord {
                session_id,
                user_id,
                agent_id: None,
                title: Some("Existing".to_string()),
                metadata: serde_json::Map::new(),
                status: "active".to_string(),
                event_count: 0,
                created_at: "2026-01-01T00:00:00".to_string(),
                updated_at: Some("2026-01-01T00:00:00".to_string()),
                ended_at: None,
            })
        }

        async fn update_session(
            &self,
            session_id: String,
            user_id: String,
            _request: SessionUpdateRequestData,
        ) -> Result<SessionRecord, (StatusCode, Json<ErrorResponse>)> {
            self.get_session(session_id, user_id).await
        }

        async fn delete_session(
            &self,
            _session_id: String,
            _user_id: String,
        ) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
            Ok(())
        }

        async fn get_session_activity(
            &self,
            _session_id: String,
            _user_id: String,
            _limit: u32,
            _cursor: Option<astra_services::auth::SessionActivityCursor>,
        ) -> Result<SessionActivityRecord, (StatusCode, Json<ErrorResponse>)> {
            Ok(SessionActivityRecord {
                session_id: String::new(),
                activities: vec![],
                total: 0,
                limit: 20,
                next_cursor: None,
            })
        }
    }

    #[async_trait]
    impl SessionService for CaptureEnabledSessionService {
        async fn create_session(
            &self,
            user_id: String,
            request: SessionCreateRequestData,
        ) -> Result<SessionRecord, (StatusCode, Json<ErrorResponse>)> {
            Ok(SessionRecord {
                session_id: "s-created-capture".to_string(),
                user_id,
                agent_id: request.agent_id,
                title: Some("Created".to_string()),
                metadata: serde_json::Map::from_iter([(
                    crate::turn::llm::exchange_capture::FULL_LLM_CAPTURE_METADATA_KEY.to_string(),
                    serde_json::json!(true),
                )]),
                status: "active".to_string(),
                event_count: 0,
                created_at: "2026-01-01T00:00:00".to_string(),
                updated_at: Some("2026-01-01T00:00:00".to_string()),
                ended_at: None,
            })
        }

        async fn list_sessions(
            &self,
            _filter: SessionListFilter,
        ) -> Result<SessionListRecord, (StatusCode, Json<ErrorResponse>)> {
            Ok(SessionListRecord {
                sessions: Vec::new(),
                total: Some(0),
                limit: 20,
                next_cursor: None,
            })
        }

        async fn get_session(
            &self,
            session_id: String,
            user_id: String,
        ) -> Result<SessionRecord, (StatusCode, Json<ErrorResponse>)> {
            Ok(SessionRecord {
                session_id,
                user_id,
                agent_id: None,
                title: Some("Existing".to_string()),
                metadata: serde_json::Map::from_iter([(
                    crate::turn::llm::exchange_capture::FULL_LLM_CAPTURE_METADATA_KEY.to_string(),
                    serde_json::json!(true),
                )]),
                status: "active".to_string(),
                event_count: 0,
                created_at: "2026-01-01T00:00:00".to_string(),
                updated_at: Some("2026-01-01T00:00:00".to_string()),
                ended_at: None,
            })
        }

        async fn update_session(
            &self,
            session_id: String,
            user_id: String,
            _request: SessionUpdateRequestData,
        ) -> Result<SessionRecord, (StatusCode, Json<ErrorResponse>)> {
            self.get_session(session_id, user_id).await
        }

        async fn delete_session(
            &self,
            _session_id: String,
            _user_id: String,
        ) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
            Ok(())
        }

        async fn get_session_activity(
            &self,
            _session_id: String,
            _user_id: String,
            _limit: u32,
            _cursor: Option<astra_services::auth::SessionActivityCursor>,
        ) -> Result<SessionActivityRecord, (StatusCode, Json<ErrorResponse>)> {
            Ok(SessionActivityRecord {
                session_id: String::new(),
                activities: vec![],
                total: 0,
                limit: 20,
                next_cursor: None,
            })
        }
    }

    #[derive(Clone)]
    struct StubOtherNotImplementedLifecycle;

    #[derive(Clone)]
    struct StubConfiguredLifecycle;

    #[derive(Clone)]
    struct StubAssistantTextLifecycle;

    #[derive(Clone)]
    struct SkillDiscoveryFailureLifecycle {
        endpoint_url: String,
    }

    #[async_trait]
    impl RunLifecycleService for StubOtherNotImplementedLifecycle {
        async fn stream_chat_with_session(
            &self,
            user_id: String,
            mut request: ChatRequestData,
            create_session: astra_services::runs::ChatSessionCreation<'_>,
        ) -> Result<ChatStreamRecord, (StatusCode, Json<ErrorResponse>)> {
            create_session.await?.apply_to(&mut request);
            self.stream_chat(user_id, request).await
        }

        async fn create_run(
            &self,
            _user_id: String,
            _request: ChatRequestData,
        ) -> Result<ChatRunRecord, (StatusCode, Json<ErrorResponse>)> {
            Err(error_response_coded(
                StatusCode::NOT_IMPLEMENTED,
                "Run lifecycle service not configured",
                "different_not_implemented",
            ))
        }

        async fn stream_chat(
            &self,
            _user_id: String,
            _request: ChatRequestData,
        ) -> Result<ChatStreamRecord, (StatusCode, Json<ErrorResponse>)> {
            Err(error_response_coded(
                StatusCode::NOT_IMPLEMENTED,
                "Run lifecycle service not configured",
                "different_not_implemented",
            ))
        }

        async fn get_run_status(
            &self,
            _run_id: String,
            _user_id: String,
        ) -> Result<RunStatusRecord, (StatusCode, Json<ErrorResponse>)> {
            unreachable!()
        }

        async fn stream_run(
            &self,
            _run_id: String,
            _user_id: String,
            _last_index: i64,
            _through_event_idx: i64,
        ) -> Result<astra_services::runs::DurableRunEventDelta, (StatusCode, Json<ErrorResponse>)>
        {
            unreachable!()
        }

        async fn cancel_run(
            &self,
            _run_id: String,
            _user_id: String,
        ) -> Result<CancelRunRecord, (StatusCode, Json<ErrorResponse>)> {
            unreachable!()
        }

        async fn list_runs_cursor(
            &self,
            _user_id: String,
            _limit: u32,
            _cursor: Option<astra_services::runs::RunListCursor>,
        ) -> Result<RunListRecord, (StatusCode, Json<ErrorResponse>)> {
            unreachable!()
        }
    }

    #[async_trait]
    impl RunLifecycleService for StubConfiguredLifecycle {
        async fn stream_chat_with_session(
            &self,
            user_id: String,
            mut request: ChatRequestData,
            create_session: astra_services::runs::ChatSessionCreation<'_>,
        ) -> Result<ChatStreamRecord, (StatusCode, Json<ErrorResponse>)> {
            create_session.await?.apply_to(&mut request);
            self.stream_chat(user_id, request).await
        }

        async fn create_run(
            &self,
            _user_id: String,
            _request: ChatRequestData,
        ) -> Result<ChatRunRecord, (StatusCode, Json<ErrorResponse>)> {
            unreachable!()
        }

        async fn stream_chat(
            &self,
            _user_id: String,
            _request: ChatRequestData,
        ) -> Result<ChatStreamRecord, (StatusCode, Json<ErrorResponse>)> {
            Ok(ChatStreamRecord {
                attachment_completion: None,
                session_id: "s-live".to_string(),
                run_id: "run-live".to_string(),
                events: vec![
                    serde_json::json!({
                        "event_type": "run_error",
                        "data": {"error": "boom"}
                    }),
                    serde_json::json!({
                        "event_type": "run_finished",
                        "data": {"prompt_tokens": 7, "completion_tokens": 3, "tool_call_count": 2}
                    }),
                ],
                event_rx: None,
            })
        }

        async fn get_run_status(
            &self,
            _run_id: String,
            _user_id: String,
        ) -> Result<RunStatusRecord, (StatusCode, Json<ErrorResponse>)> {
            unreachable!()
        }

        async fn stream_run(
            &self,
            _run_id: String,
            _user_id: String,
            _last_index: i64,
            _through_event_idx: i64,
        ) -> Result<astra_services::runs::DurableRunEventDelta, (StatusCode, Json<ErrorResponse>)>
        {
            unreachable!()
        }

        async fn cancel_run(
            &self,
            _run_id: String,
            _user_id: String,
        ) -> Result<CancelRunRecord, (StatusCode, Json<ErrorResponse>)> {
            unreachable!()
        }

        async fn list_runs_cursor(
            &self,
            _user_id: String,
            _limit: u32,
            _cursor: Option<astra_services::runs::RunListCursor>,
        ) -> Result<RunListRecord, (StatusCode, Json<ErrorResponse>)> {
            unreachable!()
        }
    }

    #[async_trait]
    impl RunLifecycleService for SkillDiscoveryFailureLifecycle {
        async fn stream_chat_with_session(
            &self,
            user_id: String,
            mut request: ChatRequestData,
            create_session: astra_services::runs::ChatSessionCreation<'_>,
        ) -> Result<ChatStreamRecord, (StatusCode, Json<ErrorResponse>)> {
            create_session.await?.apply_to(&mut request);
            self.stream_chat(user_id, request).await
        }

        async fn create_run(
            &self,
            _user_id: String,
            _request: ChatRequestData,
        ) -> Result<ChatRunRecord, (StatusCode, Json<ErrorResponse>)> {
            unreachable!()
        }

        async fn stream_chat(
            &self,
            _user_id: String,
            request: ChatRequestData,
        ) -> Result<ChatStreamRecord, (StatusCode, Json<ErrorResponse>)> {
            let runtime_auth = request
                .runtime_auth
                .as_ref()
                .expect("agent binding stream request should carry runtime auth");
            let agent_binding_ids = if request.agent_bindings.is_empty() {
                request
                    .agent_binding
                    .iter()
                    .map(|binding| binding.id.clone())
                    .collect::<Vec<_>>()
            } else {
                request
                    .agent_bindings
                    .iter()
                    .map(|binding| binding.id.clone())
                    .collect::<Vec<_>>()
            };
            let _ =
                crate::server::agent_binding_skill_runtime::prepare_agent_binding_skill_resolver(
                    "skills",
                    &self.endpoint_url,
                    &runtime_auth.authorization,
                    &agent_binding_ids,
                )
                .await?;
            unreachable!("fake skill endpoint must return non-2xx")
        }

        async fn get_run_status(
            &self,
            _run_id: String,
            _user_id: String,
        ) -> Result<RunStatusRecord, (StatusCode, Json<ErrorResponse>)> {
            unreachable!()
        }

        async fn stream_run(
            &self,
            _run_id: String,
            _user_id: String,
            _last_index: i64,
            _through_event_idx: i64,
        ) -> Result<astra_services::runs::DurableRunEventDelta, (StatusCode, Json<ErrorResponse>)>
        {
            unreachable!()
        }

        async fn cancel_run(
            &self,
            _run_id: String,
            _user_id: String,
        ) -> Result<CancelRunRecord, (StatusCode, Json<ErrorResponse>)> {
            unreachable!()
        }

        async fn list_runs_cursor(
            &self,
            _user_id: String,
            _limit: u32,
            _cursor: Option<astra_services::runs::RunListCursor>,
        ) -> Result<RunListRecord, (StatusCode, Json<ErrorResponse>)> {
            unreachable!()
        }
    }

    #[async_trait]
    impl RunLifecycleService for RecordingCreateRunLifecycle {
        async fn create_run_with_session(
            &self,
            user_id: String,
            mut request: ChatRequestData,
            create_session: astra_services::runs::ChatSessionCreation<'_>,
        ) -> Result<ChatRunRecord, (StatusCode, Json<ErrorResponse>)> {
            create_session.await?.apply_to(&mut request);
            self.create_run(user_id, request).await
        }
        async fn create_run(
            &self,
            _user_id: String,
            request: ChatRequestData,
        ) -> Result<ChatRunRecord, (StatusCode, Json<ErrorResponse>)> {
            self.requests.lock().await.push(request);
            Ok(ChatRunRecord {
                session_id: "s-recorded".to_string(),
                run_id: "run-recorded".to_string(),
                status: "queued".to_string(),
                explain: None,
            })
        }

        async fn stream_chat(
            &self,
            _user_id: String,
            _request: ChatRequestData,
        ) -> Result<ChatStreamRecord, (StatusCode, Json<ErrorResponse>)> {
            unreachable!()
        }

        async fn get_run_status(
            &self,
            _run_id: String,
            _user_id: String,
        ) -> Result<RunStatusRecord, (StatusCode, Json<ErrorResponse>)> {
            unreachable!()
        }

        async fn stream_run(
            &self,
            _run_id: String,
            _user_id: String,
            _last_index: i64,
            _through_event_idx: i64,
        ) -> Result<astra_services::runs::DurableRunEventDelta, (StatusCode, Json<ErrorResponse>)>
        {
            unreachable!()
        }

        async fn cancel_run(
            &self,
            _run_id: String,
            _user_id: String,
        ) -> Result<CancelRunRecord, (StatusCode, Json<ErrorResponse>)> {
            unreachable!()
        }

        async fn list_runs_cursor(
            &self,
            _user_id: String,
            _limit: u32,
            _cursor: Option<astra_services::runs::RunListCursor>,
        ) -> Result<RunListRecord, (StatusCode, Json<ErrorResponse>)> {
            unreachable!()
        }
    }

    #[async_trait]
    impl RunLifecycleService for RecordingStreamChatLifecycle {
        async fn stream_chat_with_session(
            &self,
            user_id: String,
            mut request: ChatRequestData,
            create_session: astra_services::runs::ChatSessionCreation<'_>,
        ) -> Result<ChatStreamRecord, (StatusCode, Json<ErrorResponse>)> {
            create_session.await?.apply_to(&mut request);
            self.stream_chat(user_id, request).await
        }

        async fn create_run(
            &self,
            _user_id: String,
            _request: ChatRequestData,
        ) -> Result<ChatRunRecord, (StatusCode, Json<ErrorResponse>)> {
            unreachable!()
        }

        async fn stream_chat(
            &self,
            _user_id: String,
            request: ChatRequestData,
        ) -> Result<ChatStreamRecord, (StatusCode, Json<ErrorResponse>)> {
            self.carriers
                .lock()
                .await
                .push(crate::server::run_trace::inbound_carrier());
            self.requests.lock().await.push(request);
            Ok(ChatStreamRecord {
                attachment_completion: None,
                session_id: "s-stream-recorded".to_string(),
                run_id: "run-stream-recorded".to_string(),
                events: vec![serde_json::json!({
                    "event_type": "run_finished",
                    "data": {"status": "completed"}
                })],
                event_rx: None,
            })
        }

        async fn get_run_status(
            &self,
            _run_id: String,
            _user_id: String,
        ) -> Result<RunStatusRecord, (StatusCode, Json<ErrorResponse>)> {
            unreachable!()
        }

        async fn stream_run(
            &self,
            _run_id: String,
            _user_id: String,
            _last_index: i64,
            _through_event_idx: i64,
        ) -> Result<astra_services::runs::DurableRunEventDelta, (StatusCode, Json<ErrorResponse>)>
        {
            unreachable!()
        }

        async fn cancel_run(
            &self,
            _run_id: String,
            _user_id: String,
        ) -> Result<CancelRunRecord, (StatusCode, Json<ErrorResponse>)> {
            unreachable!()
        }

        async fn list_runs_cursor(
            &self,
            _user_id: String,
            _limit: u32,
            _cursor: Option<astra_services::runs::RunListCursor>,
        ) -> Result<RunListRecord, (StatusCode, Json<ErrorResponse>)> {
            unreachable!()
        }
    }

    #[derive(Clone)]
    struct StubConfiguredStreamingLifecycle;

    #[async_trait]
    impl RunLifecycleService for StubConfiguredStreamingLifecycle {
        async fn stream_chat_with_session(
            &self,
            user_id: String,
            mut request: ChatRequestData,
            create_session: astra_services::runs::ChatSessionCreation<'_>,
        ) -> Result<ChatStreamRecord, (StatusCode, Json<ErrorResponse>)> {
            create_session.await?.apply_to(&mut request);
            self.stream_chat(user_id, request).await
        }

        async fn create_run(
            &self,
            _user_id: String,
            _request: ChatRequestData,
        ) -> Result<ChatRunRecord, (StatusCode, Json<ErrorResponse>)> {
            unreachable!()
        }

        async fn stream_chat(
            &self,
            _user_id: String,
            _request: ChatRequestData,
        ) -> Result<ChatStreamRecord, (StatusCode, Json<ErrorResponse>)> {
            let (event_tx, event_rx) = tokio::sync::mpsc::channel(8);
            event_tx
                .try_send(serde_json::json!({
                    "event_type": "run_error",
                    "data": {"error": "live boom"}
                }))
                .expect("queue run_error");
            event_tx
                .try_send(serde_json::json!({
                    "event_type": "run_finished",
                    "data": {"prompt_tokens": 11, "completion_tokens": 4, "tool_call_count": 0}
                }))
                .expect("queue run_finished");
            drop(event_tx);
            Ok(ChatStreamRecord {
                attachment_completion: None,
                session_id: "s-live-stream".to_string(),
                run_id: "run-live-stream".to_string(),
                events: Vec::new(),
                event_rx: Some(event_rx.into()),
            })
        }

        async fn get_run_status(
            &self,
            _run_id: String,
            _user_id: String,
        ) -> Result<RunStatusRecord, (StatusCode, Json<ErrorResponse>)> {
            unreachable!()
        }

        async fn stream_run(
            &self,
            _run_id: String,
            _user_id: String,
            _last_index: i64,
            _through_event_idx: i64,
        ) -> Result<astra_services::runs::DurableRunEventDelta, (StatusCode, Json<ErrorResponse>)>
        {
            unreachable!()
        }

        async fn cancel_run(
            &self,
            _run_id: String,
            _user_id: String,
        ) -> Result<CancelRunRecord, (StatusCode, Json<ErrorResponse>)> {
            unreachable!()
        }

        async fn list_runs_cursor(
            &self,
            _user_id: String,
            _limit: u32,
            _cursor: Option<astra_services::runs::RunListCursor>,
        ) -> Result<RunListRecord, (StatusCode, Json<ErrorResponse>)> {
            unreachable!()
        }
    }

    #[async_trait]
    impl RunLifecycleService for StubAssistantTextLifecycle {
        async fn stream_chat_with_session(
            &self,
            user_id: String,
            mut request: ChatRequestData,
            create_session: astra_services::runs::ChatSessionCreation<'_>,
        ) -> Result<ChatStreamRecord, (StatusCode, Json<ErrorResponse>)> {
            create_session.await?.apply_to(&mut request);
            self.stream_chat(user_id, request).await
        }

        async fn create_run(
            &self,
            _user_id: String,
            _request: ChatRequestData,
        ) -> Result<ChatRunRecord, (StatusCode, Json<ErrorResponse>)> {
            unreachable!()
        }

        async fn stream_chat(
            &self,
            _user_id: String,
            _request: ChatRequestData,
        ) -> Result<ChatStreamRecord, (StatusCode, Json<ErrorResponse>)> {
            Ok(ChatStreamRecord {
                attachment_completion: None,
                session_id: "s-turn".to_string(),
                run_id: "run-turn".to_string(),
                events: vec![
                    serde_json::json!({
                        "event_type": "text_delta",
                        "data": {"chunk": "stale partial"}
                    }),
                    serde_json::json!({
                        "event_type": "turn_complete",
                        "data": {"assistant_text": "recovered final text", "has_tool_calls": false}
                    }),
                ],
                event_rx: None,
            })
        }

        async fn get_run_status(
            &self,
            _run_id: String,
            _user_id: String,
        ) -> Result<RunStatusRecord, (StatusCode, Json<ErrorResponse>)> {
            unreachable!()
        }

        async fn stream_run(
            &self,
            _run_id: String,
            _user_id: String,
            _last_index: i64,
            _through_event_idx: i64,
        ) -> Result<astra_services::runs::DurableRunEventDelta, (StatusCode, Json<ErrorResponse>)>
        {
            unreachable!()
        }

        async fn cancel_run(
            &self,
            _run_id: String,
            _user_id: String,
        ) -> Result<CancelRunRecord, (StatusCode, Json<ErrorResponse>)> {
            unreachable!()
        }

        async fn list_runs_cursor(
            &self,
            _user_id: String,
            _limit: u32,
            _cursor: Option<astra_services::runs::RunListCursor>,
        ) -> Result<RunListRecord, (StatusCode, Json<ErrorResponse>)> {
            unreachable!()
        }
    }

    #[tokio::test]
    async fn chat_stream_model_selection_shape_error_returns_typed_sse_error() {
        let app = build_app(
            AppState::new(ServiceInfo::default(), Arc::new(StubHealthChecker))
                .with_auth_service(Arc::new(StubAuthService))
                .with_session_service(Arc::new(StubSessionService))
                .with_run_lifecycle_service(Arc::new(StubConfiguredLifecycle)),
        );

        let resp = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/chat/stream")
                    .header("authorization", "Bearer good-token")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"message":"hi","model_selection":"offer-gpt-4"}"#,
                    ))
                    .expect("request should build"),
            )
            .await
            .expect("response should be returned");

        assert_eq!(resp.status(), StatusCode::OK);
        let body = body::to_bytes(resp.into_body(), 1024 * 1024)
            .await
            .expect("body should be readable");
        let text = String::from_utf8(body.to_vec()).expect("sse should be utf8");
        assert!(text.contains("\"type\":\"error\""));
        assert!(text.contains("\"error_code\":\"chat_request_invalid\""));
        assert!(!text.contains("\"type\":\"session_info\""));
    }

    #[tokio::test]
    async fn server_chat_rejects_controller_capabilities_before_admission() {
        use super::session_resolution_tests::RecordingSessionService;
        use serde_json::{Value, json};
        let sessions = RecordingSessionService::default();
        let lifecycle = RecordingCreateRunLifecycle::default();
        let app = build_app(
            AppState::new(ServiceInfo::default(), Arc::new(StubHealthChecker))
                .with_auth_service(Arc::new(StubAuthService))
                .with_session_service(Arc::new(sessions.clone()))
                .with_run_lifecycle_service(Arc::new(lifecycle.clone())),
        );
        for route in ["/chat", "/chat/stream"] {
            for authority in [
                Value::Null,
                json!({}),
                json!({"execution_grant": "forged", "run_id": "foreign-run"}),
                json!({"writer_epoch": 1, "expires_at_unix_ms": 0}),
                json!("malformed"),
            ] {
                let response = app
                    .clone()
                    .oneshot(
                        Request::builder()
                            .method("POST")
                            .uri(route)
                            .header("authorization", "Bearer good-token")
                            .header("content-type", "application/json")
                            .body(Body::from(
                                serde_json::to_vec(&json!({
                                    "message": "hi", "conversation_authority": authority,
                                }))
                                .unwrap(),
                            ))
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                assert_eq!(
                    response.status(),
                    if route == "/chat" {
                        StatusCode::BAD_REQUEST
                    } else {
                        StatusCode::OK
                    }
                );
                let body = body::to_bytes(response.into_body(), 1024 * 1024)
                    .await
                    .unwrap();
                let text = String::from_utf8(body.to_vec()).unwrap();
                assert!(text.contains("chat_request_invalid"), "{route}: {text}");
                assert!(!text.contains("session_info"));
            }
        }
        assert!(sessions.created_requests().await.is_empty());
        assert!(sessions.looked_up_session_ids().await.is_empty());
        assert!(lifecycle.recorded_requests().await.is_empty());
    }

    #[tokio::test]
    async fn chat_stream_agent_binding_skill_discovery_error_redacts_runtime_auth_in_sse() {
        use axum::{Router, routing::post};

        let fake_skill_server = Router::new().route(
            "/skills",
            post(|| async {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "upstream echoed Bearer astra-chat-runtime-secret-9f3c1d and astra-chat-runtime-secret-9f3c1d".to_string(),
                )
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind listener");
        let addr = listener.local_addr().expect("listener addr");
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, fake_skill_server).await;
        });
        let lifecycle = SkillDiscoveryFailureLifecycle {
            endpoint_url: format!("http://{addr}/skills"),
        };
        let app = build_app(
            AppState::new(ServiceInfo::default(), Arc::new(StubHealthChecker))
                .with_auth_service(Arc::new(StubAuthService))
                .with_session_service(Arc::new(StubSessionService))
                .with_run_lifecycle_service(Arc::new(lifecycle)),
        );

        let resp = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/chat/stream")
                    .header("authorization", "Bearer good-token")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{
                            "message": "hi",
                            "model_selection": {"offering_id": "offer-gpt-4o-mini"},
                            "agent_binding": {
                                "id": "ab_018f05f5-c7dd-7f43-83e6-93d56d9d7391"
                            },
                            "runtime_auth": {
                                "authorization": "Bearer astra-chat-runtime-secret-9f3c1d"
                            }
                        }"#,
                    ))
                    .expect("request should build"),
            )
            .await
            .expect("response should be returned");

        assert_eq!(resp.status(), StatusCode::OK);
        let body = body::to_bytes(resp.into_body(), 1024 * 1024)
            .await
            .expect("body should be readable");
        let text = String::from_utf8(body.to_vec()).expect("sse should be utf8");
        assert!(text.contains("\"type\":\"error\""));
        assert!(
            text.contains("\"error_code\":\"agent_binding_discovery_failed\""),
            "unexpected SSE body: {text}"
        );
        assert!(text.contains("[REDACTED]"));
        assert!(!text.contains("Bearer astra-chat-runtime-secret-9f3c1d"));
        assert!(!text.contains("astra-chat-runtime-secret-9f3c1d"));
        assert!(!text.contains("\"type\":\"session_info\""));
        server.abort();
    }

    #[tokio::test]
    async fn chat_stream_uses_client_run_event_shape_for_live_lifecycle_streams() {
        let app = build_app(
            AppState::new(ServiceInfo::default(), Arc::new(StubHealthChecker))
                .with_auth_service(Arc::new(StubAuthService))
                .with_session_service(Arc::new(StubSessionService))
                .with_run_lifecycle_service(Arc::new(StubConfiguredLifecycle)),
        );

        let resp = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/chat/stream")
                    .header("authorization", "Bearer good-token")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"message":"hi"}"#))
                    .expect("request should build"),
            )
            .await
            .expect("response should be returned");

        assert_eq!(resp.status(), StatusCode::OK);
        let body = body::to_bytes(resp.into_body(), 1024 * 1024)
            .await
            .expect("body should be readable");
        let text = String::from_utf8(body.to_vec()).expect("sse should be utf8");
        let events = sse_json_events(&text);
        assert!(
            events
                .iter()
                .any(|event| { event["type"] == "session_info" && event["run_id"] == "run-live" })
        );
        let usage = events
            .iter()
            .find(|event| event["type"] == "usage")
            .expect("terminal usage event");
        assert_eq!(usage["input_tokens"], 7);
        assert_eq!(usage["output_tokens"], 3);
        assert_eq!(usage["total_tokens"], 10);
        assert!(usage.get("prompt_tokens").is_none());
        assert!(usage.get("completion_tokens").is_none());
        assert!(events.iter().any(|event| {
            event["type"] == "run_finished"
                && event["status"] == "failed"
                && event["error"] == "boom"
        }));
    }

    #[tokio::test]
    async fn chat_handler_propagates_full_capture_from_session_metadata_into_run_request() {
        let lifecycle = RecordingCreateRunLifecycle::default();
        let app = build_app(
            AppState::new(ServiceInfo::default(), Arc::new(StubHealthChecker))
                .with_auth_service(Arc::new(StubAuthService))
                .with_session_service(Arc::new(CaptureEnabledSessionService))
                .with_run_lifecycle_service(Arc::new(lifecycle.clone())),
        );

        let resp = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/chat")
                    .header("authorization", "Bearer good-token")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"session_id":"capture-session","message":"hi"}"#,
                    ))
                    .expect("request should build"),
            )
            .await
            .expect("response should be returned");

        assert_eq!(resp.status(), StatusCode::OK);
        let requests = lifecycle.recorded_requests().await;
        assert_eq!(requests.len(), 1, "one run request expected");
        assert!(requests[0].full_llm_capture);
        assert_eq!(requests[0].session_id.as_deref(), Some("capture-session"));
    }

    #[tokio::test]
    async fn chat_stream_preserves_inbound_trace_for_action_admission() {
        let lifecycle = RecordingStreamChatLifecycle::default();
        let app = build_app(
            AppState::new(ServiceInfo::default(), Arc::new(StubHealthChecker))
                .with_auth_service(Arc::new(StubAuthService))
                .with_session_service(Arc::new(CaptureEnabledSessionService))
                .with_run_lifecycle_service(Arc::new(lifecycle.clone())),
        );
        let traceparent = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01";
        for action in [false, true] {
            let mut payload = serde_json::json!({"session_id":"capture-session","message":"hi"});
            if action {
                payload["client_action_id"] = serde_json::json!(uuid::Uuid::new_v4());
            }
            let response = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri("/chat/stream")
                        .header("authorization", "Bearer good-token")
                        .header("content-type", "application/json")
                        .header("traceparent", traceparent)
                        .header("tracestate", "vendor=value")
                        .body(Body::from(payload.to_string()))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
        }
        let carriers = lifecycle.carriers.lock().await;
        assert_eq!(carriers.len(), 2);
        for carrier in carriers.iter() {
            assert_eq!(carrier.traceparent.as_deref(), Some(traceparent));
            assert_eq!(carrier.tracestate.as_deref(), Some("vendor=value"));
        }
    }

    #[tokio::test]
    async fn chat_stream_handler_propagates_full_capture_from_session_metadata_into_stream_request()
    {
        let lifecycle = RecordingStreamChatLifecycle::default();
        let app = build_app(
            AppState::new(ServiceInfo::default(), Arc::new(StubHealthChecker))
                .with_auth_service(Arc::new(StubAuthService))
                .with_session_service(Arc::new(CaptureEnabledSessionService))
                .with_run_lifecycle_service(Arc::new(lifecycle.clone())),
        );

        let resp = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/chat/stream")
                    .header("authorization", "Bearer good-token")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"session_id":"capture-session","message":"hi"}"#,
                    ))
                    .expect("request should build"),
            )
            .await
            .expect("response should be returned");

        assert_eq!(resp.status(), StatusCode::OK);
        let response_request_id = resp
            .headers()
            .get("x-request-id")
            .and_then(|value| value.to_str().ok())
            .expect("request trace middleware must return x-request-id")
            .to_string();
        let requests = lifecycle.recorded_requests().await;
        assert_eq!(requests.len(), 1, "one stream request expected");
        assert!(requests[0].full_llm_capture);
        assert_eq!(requests[0].session_id.as_deref(), Some("capture-session"));
        assert_eq!(
            requests[0]
                .forward_headers
                .get("x-request-id")
                .map(String::as_str),
            Some(response_request_id.as_str()),
            "generated request id must reach the background runtime request"
        );
    }

    #[tokio::test]
    async fn chat_stream_streaming_path_uses_client_run_event_shape_for_terminal_events() {
        let app = build_app(
            AppState::new(ServiceInfo::default(), Arc::new(StubHealthChecker))
                .with_auth_service(Arc::new(StubAuthService))
                .with_session_service(Arc::new(StubSessionService))
                .with_run_lifecycle_service(Arc::new(StubConfiguredStreamingLifecycle)),
        );

        let resp = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/chat/stream")
                    .header("authorization", "Bearer good-token")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"message":"hi"}"#))
                    .expect("request should build"),
            )
            .await
            .expect("response should be returned");

        assert_eq!(resp.status(), StatusCode::OK);
        let body = body::to_bytes(resp.into_body(), 1024 * 1024)
            .await
            .expect("body should be readable");
        let text = String::from_utf8(body.to_vec()).expect("sse should be utf8");
        let events = sse_json_events(&text);
        assert!(events.iter().any(|event| {
            event["type"] == "session_info" && event["run_id"] == "run-live-stream"
        }));
        let usage = events
            .iter()
            .find(|event| event["type"] == "usage")
            .expect("terminal usage event");
        assert_eq!(usage["input_tokens"], 11);
        assert_eq!(usage["output_tokens"], 4);
        assert_eq!(usage["total_tokens"], 15);
        assert!(usage.get("prompt_tokens").is_none());
        assert!(usage.get("completion_tokens").is_none());
        assert!(events.iter().any(|event| {
            event["type"] == "run_finished"
                && event["status"] == "failed"
                && event["error"] == "live boom"
        }));
    }

    #[tokio::test]
    async fn chat_stream_does_not_fall_back_for_other_not_implemented_errors() {
        let app = build_app(
            AppState::new(ServiceInfo::default(), Arc::new(StubHealthChecker))
                .with_auth_service(Arc::new(StubAuthService))
                .with_session_service(Arc::new(StubSessionService))
                .with_run_lifecycle_service(Arc::new(StubOtherNotImplementedLifecycle)),
        );

        let resp = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/chat/stream")
                    .header("authorization", "Bearer good-token")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"message":"hi","session_id":"s1","model_selection":{"offering_id":"offer-demo-model"}}"#,
                    ))
                    .expect("request should build"),
            )
            .await
            .expect("response should be returned");

        assert_eq!(resp.status(), StatusCode::OK);
        let body = body::to_bytes(resp.into_body(), 1024 * 1024)
            .await
            .expect("body should be readable");
        let text = String::from_utf8(body.to_vec()).expect("sse should be utf8");
        assert!(text.contains("\"type\":\"error\""));
        assert!(!text.contains("\"type\":\"text_delta\""));
    }

    #[tokio::test]
    async fn chat_stream_emits_turn_complete_assistant_text_for_client_reconciliation() {
        let app = build_app(
            AppState::new(ServiceInfo::default(), Arc::new(StubHealthChecker))
                .with_auth_service(Arc::new(StubAuthService))
                .with_session_service(Arc::new(StubSessionService))
                .with_run_lifecycle_service(Arc::new(StubAssistantTextLifecycle)),
        );

        let resp = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/chat/stream")
                    .header("authorization", "Bearer good-token")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"message":"hi"}"#))
                    .expect("request should build"),
            )
            .await
            .expect("response should be returned");

        assert_eq!(resp.status(), StatusCode::OK);
        let body = body::to_bytes(resp.into_body(), 1024 * 1024)
            .await
            .expect("body should be readable");
        let text = String::from_utf8(body.to_vec()).expect("sse should be utf8");
        assert!(text.contains("\"type\":\"text_delta\""));
        assert!(text.contains("\"content\":\"stale partial\""));
        assert!(
            text.contains("\"type\":\"turn_complete\""),
            "turn completion event should reach the client: {text}"
        );
        assert!(
            text.contains("\"assistant_text\":\"recovered final text\""),
            "authoritative assistant text should survive the HTTP SSE route: {text}"
        );
    }
    #[tokio::test]
    async fn issue_1275_runtime_context_rejection_does_not_create_session() {
        use super::session_resolution_tests::RecordingSessionService;
        let sessions = RecordingSessionService::default();
        let lifecycle = RecordingCreateRunLifecycle::default();
        let app = build_app(
            AppState::new(ServiceInfo::default(), Arc::new(StubHealthChecker))
                .with_auth_service(Arc::new(StubAuthService))
                .with_session_service(Arc::new(sessions.clone()))
                .with_run_lifecycle_service(Arc::new(lifecycle.clone())),
        );
        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/chat/stream")
                    .header("authorization", "Bearer good-token")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"message":"hi","capability_descriptors":{}}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        let body = body::to_bytes(response.into_body(), 1024 * 1024)
            .await
            .unwrap();
        let text = String::from_utf8(body.to_vec()).unwrap();
        assert!(text.contains("provider_runtime_context_required"), "{text}");
        assert!(
            sessions.created_requests().await.is_empty(),
            "runtime context was rejected after creating an active empty session"
        );
    }
    #[tokio::test]
    async fn issue_1275_http_preflight_rejections_do_not_create_sessions() {
        use super::session_resolution_tests::RecordingSessionService;
        for route in ["/chat", "/chat/stream"] {
            for (body, code) in [
                (serde_json::json!({"message":"  "}), "chat_input_empty"),
                (
                    serde_json::json!({"message":"hi", "model_selection":{"offering_id":"model-test-model"}, "enabled_tools":["bash"]}),
                    "enabled_tools_invalid",
                ),
            ] {
                let sessions = RecordingSessionService::default();
                let lifecycle = crate::server::run::lifecycle::tests::test_service();
                let app = build_app(
                    AppState::new(ServiceInfo::default(), Arc::new(StubHealthChecker))
                        .with_auth_service(Arc::new(StubAuthService))
                        .with_session_service(Arc::new(sessions.clone()))
                        .with_run_lifecycle_service(Arc::new(lifecycle)),
                );
                let response = app
                    .oneshot(
                        Request::builder()
                            .method("POST")
                            .uri(route)
                            .header("authorization", "Bearer good-token")
                            .header("content-type", "application/json")
                            .body(Body::from(body.to_string()))
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                let body = body::to_bytes(response.into_body(), 1024 * 1024)
                    .await
                    .unwrap();
                let text = String::from_utf8(body.to_vec()).unwrap();
                assert!(text.contains(code), "{route}: {text}");
                assert!(
                    sessions.created_requests().await.is_empty(),
                    "{route}: {text}"
                );
            }
        }
    }

    #[tokio::test]
    async fn image_only_chat_forwards_the_image_or_rejects_before_admission() {
        use super::session_resolution_tests::RecordingSessionService;
        use crate::server::{
            model_execution_admission::inheritance_test_support::ServiceBackedOffering,
            provider_test_support::{
                ProviderGateway, ProviderResponse, ProviderScript, admitted_execution,
            },
            run::lifecycle::tests::test_service,
        };
        use serde_json::{Value, json};

        let image = json!({"type":"image_url","image_url":{"url":"data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII="}});
        for (supported, part, rejection) in [
            (true, image.clone(), None),
            (
                false,
                image.clone(),
                Some("model_input_modality_unsupported"),
            ),
            (
                true,
                json!({"type":"image_url","image_url":{"url":"data:image/png;base64,!!"}}),
                Some("invalid_image_part"),
            ),
        ] {
            for route in ["/chat/stream", "/chat"] {
                let expected = image.clone();
                let provider = ProviderGateway::start(vec![ProviderScript::new(
                    "image-only chat",
                    move |request| request.body["messages"].as_array().is_some_and(|messages| {
                        messages.iter().any(|message| message["role"] == "user"
                            && message["content"].as_array().is_some_and(|parts| parts.contains(&expected)))
                    }),
                    if rejection.is_some() { vec![] } else {
                        vec![ProviderResponse::OpenAi(json!({
                            "choices":[{"index":0,"message":{"role":"assistant","content":"done"},"finish_reason":"stop"}],
                            "usage":{"prompt_tokens":3,"completion_tokens":1,"total_tokens":4}
                        }))]
                    },
                )]).await;
                let mut execution = admitted_execution(&provider, "openai", "vision", None);
                execution.supports_image_input = supported;
                let payload = json!({"message":"","parts":[part],"model_selection":{"offering_id":execution.offering_id}});
                let sessions = RecordingSessionService::default();
                let lifecycle = Arc::new(
                    test_service()
                        .with_provider_observations(&Default::default())
                        .with_model_service(Arc::new(ServiceBackedOffering::for_user(
                            "u1", execution,
                        ))),
                );
                let app = build_app(
                    AppState::new(ServiceInfo::default(), Arc::new(StubHealthChecker))
                        .with_auth_service(Arc::new(StubAuthService))
                        .with_session_service(Arc::new(sessions.clone()))
                        .with_run_lifecycle_service(lifecycle.clone()),
                );
                let response = app
                    .oneshot(
                        Request::post(route)
                            .header("authorization", "Bearer good-token")
                            .header("content-type", "application/json")
                            .body(Body::from(payload.to_string()))
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                let status = response.status();
                let body = body::to_bytes(response.into_body(), 1024 * 1024)
                    .await
                    .unwrap();
                let reply = if route == "/chat" {
                    serde_json::from_slice::<Value>(&body).unwrap()
                } else {
                    let mut events = sse_json_events(std::str::from_utf8(&body).unwrap());
                    if rejection.is_none() {
                        assert!(
                            !events.iter().any(|event| matches!(
                                event["type"].as_str(),
                                Some("error" | "run_error")
                            )),
                            "{events:?}"
                        );
                    }
                    events.remove(0)
                };
                if let Some(code) = rejection {
                    assert_eq!(reply["error_code"], code, "{route}: {reply}");
                    assert_eq!(reply["metadata"]["attempt_admission_state"], "rejected");
                    assert!(sessions.created_requests().await.is_empty());
                } else {
                    assert!(status.is_success(), "{route}: {reply}");
                    assert!(
                        reply["run_id"].as_str().is_some_and(|id| !id.is_empty()),
                        "{route}: {reply}"
                    );
                    assert!(
                        lifecycle
                            .drain_background_tasks(std::time::Duration::from_secs(10))
                            .await
                    );
                }
                provider.assert_complete();
            }
        }
    }
}
