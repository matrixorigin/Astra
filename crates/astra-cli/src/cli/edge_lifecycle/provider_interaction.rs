use crate::cli::chat_stream;
#[cfg(test)]
use serde_json::Value;

// Allow two 250 ms server observation intervals for an answer whose receipt was lost.
const ANSWER_RECEIPT_GRACE: std::time::Duration = std::time::Duration::from_millis(500);

/// Invocation-local transport to the existing durable interaction owner.
/// No local question ledger or provider principal is created here.
pub(crate) struct NativeInvocationInteractionGate {
    pub(crate) api: astra_thin_client::ThinClient,
    /// Session-scoped authentication owned by the native delivery lifecycle.
    /// An invocation may outlive a token refresh while waiting for the user;
    /// reading it at each HTTP boundary avoids retaining an expired copy.
    pub(crate) auth: std::sync::Arc<tokio::sync::RwLock<String>>,
    pub(crate) auth_provider: Option<std::sync::Arc<dyn astra_thin_client::client::BearerProvider>>,
    pub(crate) edge_transport_id: std::sync::Arc<tokio::sync::RwLock<String>>,
    pub(crate) edge_agent_id: String,
    pub(crate) physical_workspace_id: String,
    pub(crate) identity: astra_turn_types::ToolInvocationIdentity,
    pub(crate) provider: astra_turn_core::provider_resolution::NativeCollaboratorProtocol,
    pub(crate) deadline: Option<std::time::Instant>,
    pub(crate) ask_user_request_tx: Option<chat_stream::AskUserRequestTx>,
}

impl NativeInvocationInteractionGate {
    async fn auth_token(&self) -> Result<String, astra_thin_client::ThinClientError> {
        if let Some(provider) = &self.auth_provider {
            provider.token().await
        } else {
            Ok(self.auth.read().await.clone())
        }
    }

    async fn prompt_for_answer(
        &self,
        interaction: &astra_turn_types::ProviderInteractionRequest,
        deadline: std::time::Instant,
    ) -> Result<
        astra_thin_client::ProviderInteractionRespondRequest,
        astra_thin_client::ThinClientError,
    > {
        use astra_thin_client::{ProviderInteractionRespondRequest, ThinClientError};
        let tx = self.ask_user_request_tx.as_ref().ok_or_else(|| {
            ThinClientError::InvalidInput("native question has no interactive consumer".into())
        })?;
        let mut prompt =
            crate::edge_tools::native_codex::question_prompt(interaction).map_err(|_| {
                ThinClientError::InvalidInput(
                    "native question cannot be represented by this UI".into(),
                )
            })?;
        prompt.context = Some(format!(
            "{} · session {} · run {}",
            self.provider.display_name(),
            self.identity.session_id,
            self.identity.run_id
        ));
        let (response_tx, response_rx) = tokio::sync::oneshot::channel();
        chat_stream::enqueue_interactive_request(
            tx,
            chat_stream::AskUserRequest {
                prompt: prompt.clone(),
                response_tx,
            },
        )
        .map_err(|_| {
            ThinClientError::InvalidInput("native question consumer is unavailable or busy".into())
        })?;
        let response =
            tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), response_rx)
                .await
                .map_err(|_| ThinClientError::AdmissionDeadlineExpired)?
                .map_err(|_| {
                    ThinClientError::InvalidInput("native question consumer closed".into())
                })?;
        let (cancelled, payload) = match response {
            chat_stream::AskUserResponse::Submitted(answers) => (
                false,
                Some(
                    crate::edge_tools::native_codex::question_response(
                        interaction,
                        &prompt,
                        &answers,
                    )
                    .map_err(|_| {
                        ThinClientError::InvalidInput("native question response is invalid".into())
                    })?,
                ),
            ),
            chat_stream::AskUserResponse::Cancelled => (true, None),
        };
        Ok(ProviderInteractionRespondRequest {
            request_id: interaction.request_id.clone(),
            session_id: self.identity.session_id.clone(),
            run_id: self.identity.run_id.clone(),
            cancelled,
            payload,
        })
    }
}

#[async_trait::async_trait]
impl astra_tools::ProviderInteractionGate for NativeInvocationInteractionGate {
    async fn request_interaction(
        &self,
        interaction: &astra_turn_types::ProviderInteractionRequest,
    ) -> astra_tools::ProviderInteractionDecision {
        use astra_tools::ProviderInteractionDecision;
        use astra_turn_types::ProviderInteractionOutcome;
        if interaction.validate().is_err() {
            return ProviderInteractionDecision::Error("invalid native interaction request".into());
        }
        let now = std::time::Instant::now();
        let question_cutoff = now
            + interaction
                .timeout_ms
                .map(std::time::Duration::from_millis)
                .unwrap_or(std::time::Duration::from_millis(
                    astra_turn_types::ProviderInteractionRequest::MAX_TIMEOUT_MS,
                ));
        let deadline = self
            .deadline
            .map_or(question_cutoff, |deadline| deadline.min(question_cutoff));
        let timeout = deadline.saturating_duration_since(now);
        if timeout.is_zero() {
            return ProviderInteractionDecision::Timeout;
        }
        let body = astra_thin_client::ToolInteractionRequest {
            identity: self.identity.clone(),
            edge_agent_id: self.edge_agent_id.clone(),
            physical_workspace_id: self.physical_workspace_id.clone(),
            interaction: interaction.clone(),
        };
        let (required_tx, mut required_rx) = tokio::sync::mpsc::channel(1);
        let edge_transport_id = self.edge_transport_id.read().await.clone();
        let failure = |error, accepted| {
            let decision = native_interaction_error(error, accepted);
            if let ProviderInteractionDecision::DeliveryFailed(failure) = &decision {
                tracing::warn!(
                    run_id = %self.identity.run_id,
                    request_id = %interaction.request_id,
                    category = failure.reason,
                    http_status = failure.http_status,
                    answer_receipt = ?failure.answer_receipt,
                    "native interaction failed"
                );
            }
            decision
        };
        let auth = match tokio::time::timeout_at(
            tokio::time::Instant::from_std(deadline),
            self.auth_token(),
        )
        .await
        {
            Ok(Ok(auth)) => auth,
            Ok(Err(error)) => return failure(error, false),
            Err(_) => return ProviderInteractionDecision::Timeout,
        };
        let receive = self.api.post_tool_interaction_request(
            Some(&auth),
            &edge_transport_id,
            &body,
            deadline.saturating_duration_since(std::time::Instant::now()),
            required_tx,
        );
        tokio::pin!(receive);
        let prompt = async {
            required_rx.recv().await.ok_or_else(|| {
                astra_thin_client::ThinClientError::InvalidProviderInteractionResponse(
                    "interaction stream closed before a question".into(),
                )
            })?;
            self.prompt_for_answer(interaction, deadline).await
        };
        let mut answer_accepted = false;
        let result = async {
            use astra_thin_client::ThinClientError as E;
            let body = tokio::select! {
                biased;
                terminal = &mut receive => return terminal,
                body = prompt => body?,
            };
            let post = self.api.post_tool_interaction_answer(&body, deadline, || self.auth_token());
            tokio::pin!(post);
            let settle_until = || tokio::time::Instant::from_std(deadline)
                .min(tokio::time::Instant::now() + ANSWER_RECEIPT_GRACE);
            tokio::select! {
                biased;
                terminal = &mut receive => match terminal {
                    Ok(_) | Err(E::Api { .. }) => terminal,
                    Err(stream_error) => {
                        // The user already answered. Keep the POST receipt if the stream fails first.
                        match tokio::time::timeout_at(settle_until(), post).await {
                            Ok(Err(rejection @ (E::Api { .. } | E::UnconfirmedInteractionAnswer(_)))) => Err(rejection),
                            Ok(Ok(())) => {
                                answer_accepted = true;
                                Err(stream_error)
                            }
                            _ => Err(stream_error),
                        }
                    }
                },
                delivery = &mut post => {
                    let error = match delivery {
                        Ok(()) => {
                            answer_accepted = true;
                            return receive.await;
                        }
                        Err(error @ E::UnconfirmedInteractionAnswer(_)) => error,
                        Err(error) => return Err(error),
                    };
                    match tokio::time::timeout_at(settle_until(), receive).await {
                        Ok(terminal @ (Ok(_) | Err(E::Api { .. }))) => {
                            tracing::debug!(run_id = %self.identity.run_id, request_id = %interaction.request_id,
                                "native interaction settled on stream after unconfirmed delivery");
                            terminal
                        }
                        _ => Err(error),
                    }
                }
            }
        }.await;
        match result {
            Ok(response) => match response.outcome {
                ProviderInteractionOutcome::Submitted => response
                    .payload
                    .map(ProviderInteractionDecision::Submitted)
                    .unwrap_or_else(|| {
                        ProviderInteractionDecision::Error(
                            "durable interaction response missing payload".into(),
                        )
                    }),
                ProviderInteractionOutcome::Cancelled => ProviderInteractionDecision::Cancelled,
                ProviderInteractionOutcome::TimedOut => ProviderInteractionDecision::Timeout,
            },
            Err(error) => failure(error, answer_accepted),
        }
    }
}

fn native_interaction_error(
    error: astra_thin_client::ThinClientError,
    answer_accepted: bool,
) -> astra_tools::ProviderInteractionDecision {
    use astra_thin_client::ThinClientError as E;
    use astra_tools::ProviderInteractionDecision as D;
    if answer_accepted && !matches!(error, E::Api { .. }) {
        return D::DeliveryFailed(astra_tools::InteractionDeliveryFailure {
            answer_receipt: Some(astra_tools::InteractionAnswerReceipt::Accepted),
            ..native_delivery_failure(&error)
        });
    }
    match error {
        E::AdmissionDeadlineExpired | E::CallbackDeadlineExpired | E::WorkStreamIdle => D::Timeout,
        E::Http(error) if error.is_timeout() => D::Timeout,
        E::CallbackRetryCancelled => D::Cancelled,
        error => D::DeliveryFailed(native_delivery_failure(&error)),
    }
}

fn native_delivery_failure(
    error: &astra_thin_client::ThinClientError,
) -> astra_tools::InteractionDeliveryFailure {
    use astra_thin_client::ThinClientError as E;
    use astra_tools::InteractionDeliveryFailure;
    // Never format the source: transport URLs, response bodies and auth values are private.
    let (reason, http_status) = match error {
        E::UnconfirmedInteractionAnswer(cause) => {
            return InteractionDeliveryFailure {
                answer_receipt: Some(astra_tools::InteractionAnswerReceipt::Unconfirmed),
                ..native_delivery_failure(cause)
            };
        }
        E::AdmissionDeadlineExpired | E::CallbackDeadlineExpired | E::WorkStreamIdle => {
            ("timed out", None)
        }
        E::Http(error) if error.is_timeout() => ("timed out", None),
        E::Http(error) if error.is_decode() => ("protocol failure", None),
        E::Http(_) => ("network failure", None),
        E::InvalidAuthHeader
        | E::CallbackOwnerUnconfirmed
        | E::CallbackOwnerUnconfirmedAfterAttempt(_)
        | E::CallbackAuthRefreshUnconfirmed(_)
        | E::CallbackRetryAuthFailed { .. } => ("authentication failure", None),
        E::CallbackRetryCancelled => ("cancelled", None),
        E::Api { status, .. } | E::SyncOutboxBackpressure { status, .. } => {
            let reason = match status.as_u16() {
                401 | 403 => "authentication",
                408 => "deadline",
                502 => "gateway failure",
                504 => "gateway timeout",
                409 => "conflict",
                _ => "server rejection",
            };
            (reason, Some(status.as_u16()))
        }
        E::InvalidBaseUrl(_) | E::InvalidInput(_) => ("configuration failure", None),
        E::SessionCancellationPending { .. } => ("cancellation pending", None),
        E::CallbackTaskFailed(_)
        | E::CallbackBookkeepingFailed(_)
        | E::SseParse(_)
        | E::IncompatibleRuntime { .. }
        | E::InvalidProviderInteractionResponse(_)
        | E::ResponseTooLarge { .. }
        | E::InvalidSessionCancellationResponse(_)
        | E::InvalidSseJson(_)
        | E::Json(_) => ("protocol failure", None),
    };
    InteractionDeliveryFailure {
        reason,
        http_status,
        answer_receipt: None,
    }
}

#[cfg(test)]
mod native_interaction_gate_tests {
    use super::*;
    use astra_tools::{ProviderInteractionDecision as Decision, ProviderInteractionGate};
    use axum::http::StatusCode;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use wiremock::matchers::{body_json, header, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[derive(Clone, Copy, PartialEq)]
    enum AnswerReply {
        TruncatedSuccess,
        TruncatedConflict,
        LostHeaders,
        LostThenInvalidCredential,
        LostThenUnauthorized { terminal: bool },
        StreamEndsBeforeConflict,
        Gateway { status: StatusCode, terminal: bool },
        AnswerWithStreamEof { ack_first: bool },
        TerminalAfterAck(&'static str),
        StalledBody(StatusCode),
        Silent,
    }

    #[tokio::test]
    async fn native_answer_survives_a_truncated_success_receipt() {
        assert_native_answer(AnswerReply::TruncatedSuccess).await;
    }

    #[tokio::test]
    async fn native_answer_replays_with_the_current_session_credential() {
        assert_native_answer(AnswerReply::TruncatedConflict).await;
    }

    #[tokio::test]
    async fn native_answer_surfaces_a_definitive_rejection() {
        for status in [
            StatusCode::FORBIDDEN,
            StatusCode::SERVICE_UNAVAILABLE,
            StatusCode::CONFLICT,
        ] {
            assert_native_answer(AnswerReply::StalledBody(status)).await;
        }
        assert_native_answer(AnswerReply::StreamEndsBeforeConflict).await;
    }

    #[tokio::test]
    async fn native_answer_without_headers_obeys_the_question_deadline() {
        assert_native_answer(AnswerReply::Silent).await;
    }

    #[tokio::test]
    async fn native_answer_uses_the_stream_after_a_lost_receipt() {
        for reply in [
            AnswerReply::LostHeaders,
            AnswerReply::LostThenInvalidCredential,
            AnswerReply::LostThenUnauthorized { terminal: true },
            AnswerReply::LostThenUnauthorized { terminal: false },
        ] {
            assert_native_answer(reply).await;
        }
    }

    #[tokio::test]
    async fn gateway_errors_wait_for_the_existing_terminal_stream() {
        for status in [StatusCode::BAD_GATEWAY, StatusCode::GATEWAY_TIMEOUT] {
            for terminal in [true, false] {
                assert_native_answer(AnswerReply::Gateway { status, terminal }).await;
            }
        }
    }

    #[tokio::test]
    async fn accepted_answer_survives_stream_eof_and_observation_timeout() {
        for ack_first in [true, false] {
            assert_native_answer(AnswerReply::AnswerWithStreamEof { ack_first }).await;
        }
        assert_native_answer(AnswerReply::StalledBody(StatusCode::OK)).await;
    }

    #[tokio::test]
    async fn terminal_event_after_acceptance_settles_the_question() {
        for outcome in ["cancelled", "timed_out", "error"] {
            assert_native_answer(AnswerReply::TerminalAfterAck(outcome)).await;
        }
    }

    // Forward the SSE connection. For each answer, let the upstream handler
    // receive the whole POST and start its reply before losing the receipt.
    async fn drop_answer_receipts(
        listener: tokio::net::TcpListener,
        upstream: std::net::SocketAddr,
        forward_replay: bool,
    ) {
        use tokio::{io::AsyncReadExt, net::TcpStream};
        let (mut sse, _) = listener.accept().await.unwrap();
        let mut upstream_sse = TcpStream::connect(upstream).await.unwrap();
        let _stream = tokio_util::task::AbortOnDropHandle::new(tokio::spawn(async move {
            let _ = tokio::io::copy_bidirectional(&mut sse, &mut upstream_sse).await;
        }));
        for attempt in 1.. {
            let (mut client, _) = listener.accept().await.unwrap();
            let mut server = TcpStream::connect(upstream).await.unwrap();
            if attempt > 1 && forward_replay {
                let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
                continue;
            }
            let (mut reply, mut request) = server.split();
            tokio::select! {
                _ = tokio::io::copy(&mut client, &mut request) => {},
                result = reply.read_u8() => { result.unwrap(); }
            }
        }
    }

    // HTTP dependency fixture, not a replacement Run/ledger implementation.
    // Durable registration and resolution have separate real-DB coverage.
    async fn assert_native_answer(first_reply: AnswerReply) {
        use astra_thin_client::{ProviderInteractionRespondRequest, ToolInteractionRequest};
        use axum::response::{IntoResponse, Response};
        use axum::{Json, Router, extract::State, routing::post};
        use futures_util::{StreamExt, stream};
        use std::time::Duration;
        struct Fixture {
            first_reply: AnswerReply,
            posts: AtomicUsize,
            token: std::sync::Arc<tokio::sync::RwLock<String>>,
            request: ToolInteractionRequest,
            answer: tokio::sync::Mutex<Option<Value>>,
            ready: tokio::sync::Notify,
        }
        async fn request(
            State(state): State<std::sync::Arc<Fixture>>,
            Json(body): Json<ToolInteractionRequest>,
        ) -> axum::response::Sse<
            impl futures_util::Stream<
                Item = Result<axum::response::sse::Event, std::convert::Infallible>,
            >,
        > {
            assert_eq!(body, state.request);
            let stream = futures_util::stream::unfold(
                (state, body, 0u8),
                |(state, body, phase)| async move {
                    if phase == 2 {
                        return None;
                    }
                    let event = if phase == 0 {
                        let required = serde_json::json!({
                            "type":"provider_interaction_required", "index":3,
                            "run_id":body.identity.run_id, "request_id":body.interaction.request_id,
                            "interaction":body.interaction,
                            "tool_invocation_origin":{"identity":body.identity,"edge_agent_id":body.edge_agent_id}
                        });
                        required
                    } else {
                        state.ready.notified().await;
                        if state.first_reply == AnswerReply::StreamEndsBeforeConflict {
                            return None;
                        }
                        if let AnswerReply::AnswerWithStreamEof { ack_first } = state.first_reply {
                            if ack_first {
                                tokio::time::sleep(Duration::from_millis(75)).await;
                            }
                            return None;
                        }
                        // The real durable waiter checks for the terminal event every 250 ms.
                        tokio::time::sleep(Duration::from_millis(250)).await;
                        match state.first_reply {
                            AnswerReply::TerminalAfterAck("error") => {
                                serde_json::json!({"type":"error", "status":403, "message":"upstream detail"})
                            }
                            AnswerReply::TerminalAfterAck(outcome) => {
                                serde_json::json!({"type":"tool_interaction_response", "response":{"request_id":body.interaction.request_id, "outcome":outcome}})
                            }
                            _ => {
                                let response = state.answer.lock().await.take().unwrap();
                                serde_json::json!({"type":"tool_interaction_response", "response":response})
                            }
                        }
                    };
                    Some((
                        Ok(axum::response::sse::Event::default().data(event.to_string())),
                        (state, body, phase + 1),
                    ))
                },
            );
            axum::response::Sse::new(stream)
        }
        async fn respond(
            State(state): State<std::sync::Arc<Fixture>>,
            headers: axum::http::HeaderMap,
            Json(body): Json<ProviderInteractionRespondRequest>,
        ) -> Response {
            let attempt = state.posts.fetch_add(1, Ordering::SeqCst) + 1;
            let expected = if attempt > 1 && state.first_reply == AnswerReply::TruncatedConflict {
                "Bearer refreshed-token"
            } else {
                "Bearer rotated-token"
            };
            if headers
                .get(axum::http::header::AUTHORIZATION)
                .and_then(|v| v.to_str().ok())
                != Some(expected)
            {
                return StatusCode::UNAUTHORIZED.into_response();
            }
            assert_eq!(body.request_id, state.request.interaction.request_id);
            assert_eq!(body.run_id, state.request.identity.run_id);
            assert_eq!(body.session_id, state.request.identity.session_id);
            assert!(!body.cancelled);
            assert_eq!(
                body.payload,
                Some(serde_json::json!({"answers":{"q":{"answers":["A"]}}}))
            );
            let partial = stream::iter([Ok::<_, std::io::Error>(axum::body::Bytes::from_static(
                b"{",
            ))]);
            let status = match state.first_reply {
                AnswerReply::LostThenUnauthorized { .. } if attempt > 1 => {
                    return StatusCode::UNAUTHORIZED.into_response();
                }
                AnswerReply::AnswerWithStreamEof { ack_first } => {
                    state.ready.notify_one();
                    if !ack_first {
                        tokio::time::sleep(Duration::from_millis(75)).await;
                    }
                    return StatusCode::OK.into_response();
                }
                AnswerReply::StreamEndsBeforeConflict => {
                    let tail = stream::once(async move {
                        state.ready.notify_one();
                        tokio::time::sleep(Duration::from_millis(75)).await;
                        Ok::<_, std::io::Error>(axum::body::Bytes::from_static(b"}"))
                    });
                    return (
                        StatusCode::CONFLICT,
                        axum::body::Body::from_stream(partial.chain(tail)),
                    )
                        .into_response();
                }
                AnswerReply::StalledBody(status) => {
                    return (
                        status,
                        axum::body::Body::from_stream(partial.chain(stream::pending())),
                    )
                        .into_response();
                }
                AnswerReply::Silent => return std::future::pending().await,
                AnswerReply::TruncatedConflict if attempt == 1 => StatusCode::CONFLICT,
                _ => StatusCode::OK,
            };
            match status {
                StatusCode::OK => {
                    if state.first_reply == AnswerReply::LostThenInvalidCredential {
                        *state.token.write().await = "\n".to_owned();
                    }
                    *state.answer.lock().await = Some(serde_json::json!({
                        "request_id":body.request_id, "outcome":"submitted", "payload":body.payload
                    }));
                    if let AnswerReply::Gateway { status, terminal } = state.first_reply {
                        if terminal {
                            state.ready.notify_one();
                        }
                        return status.into_response();
                    }
                    if !matches!(
                        state.first_reply,
                        AnswerReply::LostThenUnauthorized { terminal: false }
                    ) {
                        state.ready.notify_one();
                    }
                }
                StatusCode::CONFLICT => *state.token.write().await = "refreshed-token".into(),
                _ => return status.into_response(),
            }
            let disconnect = stream::once(async {
                tokio::time::sleep(Duration::from_millis(15)).await;
                Err(std::io::Error::other("receipt interrupted"))
            });
            (
                status,
                axum::body::Body::from_stream(partial.chain(disconnect)),
            )
                .into_response()
        }
        let identity = astra_turn_types::ToolInvocationIdentity::new(
            "account", "session", "run", "chain", "call",
        )
        .unwrap();
        let interaction = astra_turn_types::ProviderInteractionRequest {
            request_id: "rpc".into(),
            timeout_ms: Some(match first_reply {
                AnswerReply::StalledBody(_) | AnswerReply::Silent => 400,
                _ => 5000,
            }),
            payload: serde_json::json!({"provider":"codex", "method":"item/tool/requestUserInput",
                "params":{"questions":[{"id":"q", "header":"Direction", "question":"Choose a direction", "isOther":true}]}}),
        };
        let fixture = std::sync::Arc::new(Fixture {
            first_reply,
            posts: AtomicUsize::new(0),
            token: std::sync::Arc::new(tokio::sync::RwLock::new("fixture-token".into())),
            request: ToolInteractionRequest {
                identity: identity.clone(),
                edge_agent_id: "agent".into(),
                physical_workspace_id: "physical-test".into(),
                interaction: interaction.clone(),
            },
            answer: tokio::sync::Mutex::new(None),
            ready: tokio::sync::Notify::new(),
        });
        let router = Router::new()
            .route("/tools/interactions/request", post(request))
            .route("/provider-interactions/respond", post(respond))
            .with_state(fixture.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut address = listener.local_addr().unwrap();
        let server = tokio_util::task::AbortOnDropHandle::new(tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        }));
        let _proxy = if matches!(
            first_reply,
            AnswerReply::LostHeaders
                | AnswerReply::LostThenInvalidCredential
                | AnswerReply::LostThenUnauthorized { .. }
        ) {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let upstream = address;
            address = listener.local_addr().unwrap();
            Some(tokio_util::task::AbortOnDropHandle::new(tokio::spawn(
                drop_answer_receipts(
                    listener,
                    upstream,
                    matches!(first_reply, AnswerReply::LostThenUnauthorized { .. }),
                ),
            )))
        } else {
            None
        };
        let (ask_tx, mut ask_rx) = tokio::sync::mpsc::channel(1);
        let gate = NativeInvocationInteractionGate {
            api: astra_thin_client::ThinClient::new(&format!("http://{address}"), None).unwrap(),
            auth: fixture.token.clone(),
            auth_provider: None,
            edge_transport_id: std::sync::Arc::new(tokio::sync::RwLock::new("transport".into())),
            edge_agent_id: "agent".into(),
            physical_workspace_id: "physical-test".into(),
            identity,
            provider:
                astra_turn_core::provider_resolution::NativeCollaboratorProtocol::CodexAppServer,
            deadline: Some(std::time::Instant::now() + std::time::Duration::from_secs(5)),
            ask_user_request_tx: Some(ask_tx),
        };
        let execute = gate.request_interaction(&interaction);
        tokio::pin!(execute);
        let prompt = tokio::select! {
            result = &mut execute => panic!("question must arrive before completion: {result:?}"),
            prompt = ask_rx.recv() => prompt.unwrap(),
        };
        assert!(
            prompt
                .prompt
                .context
                .as_deref()
                .unwrap()
                .contains("session")
        );
        *fixture.token.write().await = "rotated-token".into();
        prompt
            .response_tx
            .send(chat_stream::AskUserResponse::Submitted(
                astra_tools::AskUserAnswers {
                    answers: vec![astra_tools::AskUserQuestionAnswer {
                        id: prompt.prompt.questions[0].id.clone(),
                        question: prompt.prompt.questions[0].question.clone(),
                        answers: vec!["A".into()],
                        multi_select: false,
                        annotation: None,
                    }],
                },
            ))
            .unwrap();
        let result = tokio::time::timeout(Duration::from_secs(2), execute)
            .await
            .unwrap();
        match first_reply {
            AnswerReply::TerminalAfterAck("cancelled") => assert_eq!(result, Decision::Cancelled),
            AnswerReply::TerminalAfterAck("timed_out") => assert_eq!(result, Decision::Timeout),
            AnswerReply::TerminalAfterAck("error") => assert!(
                matches!(result, Decision::DeliveryFailed(f) if f.http_status == Some(403) && f.answer_receipt.is_none())
            ),
            AnswerReply::StalledBody(StatusCode::OK) | AnswerReply::AnswerWithStreamEof { .. } => {
                let Decision::DeliveryFailed(f) = result else {
                    panic!("missing receipt: {result:?}")
                };
                assert_eq!(
                    f.answer_receipt,
                    Some(astra_tools::InteractionAnswerReceipt::Accepted)
                );
                assert_eq!(
                    f.reason,
                    if matches!(first_reply, AnswerReply::StalledBody(_)) {
                        "timed out"
                    } else {
                        "protocol failure"
                    }
                );
                assert!(f.to_string().contains("server accepted the answer"));
            }
            AnswerReply::Gateway {
                status,
                terminal: false,
            } => assert!(
                matches!(result, Decision::DeliveryFailed(ref f) if f.http_status == Some(status.as_u16()) && f.answer_receipt == Some(astra_tools::InteractionAnswerReceipt::Unconfirmed)),
                "{result:?}"
            ),
            AnswerReply::StalledBody(status) => assert!(
                matches!(result, Decision::DeliveryFailed(ref f) if f.http_status == Some(status.as_u16()) && f.answer_receipt.is_none()),
                "{result:?}"
            ),
            AnswerReply::StreamEndsBeforeConflict => assert!(
                matches!(result, Decision::DeliveryFailed(ref f) if f.http_status == Some(409) && f.answer_receipt.is_none()),
                "{result:?}"
            ),
            AnswerReply::LostThenUnauthorized { terminal: false } => assert!(
                matches!(result, Decision::DeliveryFailed(ref f) if f.http_status == Some(401) && f.answer_receipt == Some(astra_tools::InteractionAnswerReceipt::Unconfirmed)),
                "{result:?}"
            ),
            AnswerReply::Silent => assert!(matches!(result, Decision::Timeout), "{result:?}"),
            _ => assert!(
                matches!(result, Decision::Submitted(ref payload) if *payload == serde_json::json!({"answers":{"q":{"answers":["A"]}}})),
                "{result:?}"
            ),
        }
        let expected_posts = if matches!(
            first_reply,
            AnswerReply::LostHeaders
                | AnswerReply::LostThenUnauthorized { .. }
                | AnswerReply::TruncatedConflict
        ) {
            2
        } else {
            1
        };
        assert_eq!(fixture.posts.load(Ordering::SeqCst), expected_posts);
        assert!(ask_rx.try_recv().is_err(), "a replay must not prompt twice");
        drop(server);
    }

    #[tokio::test]
    async fn native_gate_routes_exact_identity_and_never_renews_expired_budget() {
        let server = MockServer::start().await;
        let edge_transport_id =
            std::sync::Arc::new(tokio::sync::RwLock::new("old-transport".into()));
        let mut gate = NativeInvocationInteractionGate {
            api: astra_thin_client::ThinClient::new(&server.uri(), None).unwrap(),
            auth: std::sync::Arc::new(tokio::sync::RwLock::new("fixture-token".into())),
            auth_provider: None,
            edge_transport_id: edge_transport_id.clone(),
            edge_agent_id: "agent".into(),
            physical_workspace_id: "physical-test".into(),
            identity: astra_turn_types::ToolInvocationIdentity::new(
                "account", "session", "run", "chain", "call",
            )
            .unwrap(),
            provider:
                astra_turn_core::provider_resolution::NativeCollaboratorProtocol::CodexAppServer,
            deadline: Some(std::time::Instant::now() + std::time::Duration::from_secs(10)),
            ask_user_request_tx: None,
        };
        let interaction = astra_turn_types::ProviderInteractionRequest {
            request_id: "native-rpc".into(),
            payload: serde_json::json!({"provider":"codex", "params":{"turnId":"turn"}}),
            timeout_ms: Some(60_000),
        };
        let body = astra_thin_client::ToolInteractionRequest {
            identity: gate.identity.clone(),
            edge_agent_id: gate.edge_agent_id.clone(),
            physical_workspace_id: gate.physical_workspace_id.clone(),
            interaction: interaction.clone(),
        };
        Mock::given(method("POST"))
            .and(path("/tools/interactions/request"))
            .and(header("authorization", "Bearer fixture-token"))
            .and(header("X-Astra-Edge-Id", "transport"))
            .and(body_json(serde_json::to_value(body).unwrap()))
            .respond_with(ResponseTemplate::new(200).insert_header("content-type", "text/event-stream")
                .set_body_string(format!("data: {}\n\n", serde_json::json!({
                    "type":"tool_interaction_response", "response": {
                        "request_id":"native-rpc", "outcome":"submitted", "payload":{"answer":"A"}
                    }
                }))))
            .expect(1)
            .mount(&server)
            .await;
        // A reconnect replaces the server-issued identity while this
        // invocation is still alive. The callback must use the replacement
        // identity, not the transport that admitted the invocation.
        *edge_transport_id.write().await = "transport".into();
        assert!(matches!(
            gate.request_interaction(&interaction).await,
            Decision::Submitted(_)
        ));
        // Advance this invocation's immutable boundary, not the next question's timeout.
        gate.deadline = Some(std::time::Instant::now());
        assert!(matches!(
            gate.request_interaction(&interaction).await,
            Decision::Timeout
        ));
        assert!(matches!(
            gate.request_interaction(&interaction).await,
            Decision::Timeout
        ));
        assert_eq!(server.received_requests().await.unwrap().len(), 1);
    }

    #[test]
    fn native_gate_errors_preserve_safe_category_without_private_payload() {
        use astra_thin_client::ThinClientError as E;
        for (error, expected) in [
            (
                E::Api {
                    status: reqwest::StatusCode::UNAUTHORIZED,
                    body: "private-secret".into(),
                },
                "authentication (HTTP 401)",
            ),
            (
                E::Api {
                    status: reqwest::StatusCode::GATEWAY_TIMEOUT,
                    body: "private-secret".into(),
                },
                "gateway timeout (HTTP 504)",
            ),
            (
                E::InvalidProviderInteractionResponse("private-secret".into()),
                "protocol",
            ),
        ] {
            let Decision::DeliveryFailed(failure) = native_interaction_error(error, false) else {
                panic!("expected categorized error")
            };
            let message = failure.to_string();
            assert!(message.contains(expected));
            assert!(!message.contains("private-secret"));
        }
        assert!(matches!(
            native_interaction_error(E::AdmissionDeadlineExpired, false),
            Decision::Timeout
        ));
    }
}
