//! One auxiliary judgment, using the canonical Server session and inference owners.

use astra_core::{ErrorKind, ErrorResponse};
use astra_thin_client::{
    CompletionOperation, CompletionRequest, SessionCreateRequest, ThinClient, ThinClientError,
};
use astra_turn_types::{JudgmentRequest, judgment_messages, normalize_judgment_response};
use serde_json::{Value, json};

/// A dash streams the same canonical JSON without the OS per-argument limit.
/// Request validation and provider/resource admission remain Server-owned.
pub(crate) fn read_message(message: String, input: impl std::io::Read) -> Result<String, String> {
    let message = if message == "-" {
        let mut message = String::new();
        let mut input = input;
        input
            .read_to_string(&mut message)
            .map_err(|error| format!("read judgment stdin: {error}"))?;
        message
    } else {
        message
    };
    if message.trim().is_empty() {
        return Err("judgment message must not be empty".into());
    }
    Ok(message)
}

fn client_failure_kind(error: &ThinClientError) -> ErrorKind {
    match error {
        ThinClientError::Api { body, .. } => serde_json::from_str::<ErrorResponse>(body)
            .ok()
            .and_then(|response| response.metadata)
            .and_then(|metadata| metadata.get("error_kind").cloned())
            .and_then(|kind| serde_json::from_value(kind).ok())
            .unwrap_or(ErrorKind::Unknown),
        ThinClientError::Http(_) => ErrorKind::Network,
        ThinClientError::Json(_) | ThinClientError::InvalidProviderInteractionResponse(_) => {
            ErrorKind::ContractViolation
        }
        ThinClientError::InvalidAuthHeader => ErrorKind::Auth,
        ThinClientError::ResponseTooLarge { .. } => ErrorKind::ResourceLimit,
        _ => ErrorKind::Unknown,
    }
}

fn judgment_session_request(client_session_ref: Option<String>) -> SessionCreateRequest {
    SessionCreateRequest {
        client_session_ref,
        auto_memory_enabled: Some(false),
        title: Some("Evidence judgment".into()),
        metadata: Some(serde_json::Map::from_iter([
            ("purpose".into(), json!("verification_judge")),
            ("source".into(), json!("cli_session_judge")),
        ])),
        ..Default::default()
    }
}

/// The Server alone knows whether the caller is an ordinary Astra principal or
/// a provider-authorized request. Ordinary principals must keep the ordinary
/// creation path (a `client_session_ref` routes to provider-only creation and is
/// rejected with 403), so the first attempt never carries one. Only the Server's
/// explicit `client_session_ref_invalid` answer for a provider-authorized
/// request selects the provider path, with a fresh namespaced reference.
async fn create_judgment_session(api: &ThinClient, token: &str) -> Result<Value, ThinClientError> {
    match api
        .create_session(Some(token), &judgment_session_request(None))
        .await
    {
        Err(error) if requires_client_session_ref(&error) => {
            let client_session_ref = format!("session-judge-{}", uuid::Uuid::new_v4());
            api.create_session(
                Some(token),
                &judgment_session_request(Some(client_session_ref)),
            )
            .await
        }
        other => other,
    }
}

fn requires_client_session_ref(error: &ThinClientError) -> bool {
    let ThinClientError::Api { status, body } = error else {
        return false;
    };
    status.as_u16() == 400
        && serde_json::from_str::<ErrorResponse>(body)
            .ok()
            .and_then(|response| response.error_code)
            .as_deref()
            == Some("client_session_ref_invalid")
}

/// The returned Session ID is opaque to the CLI. The Server's persisted-ID
/// contract (`validate_persisted_session_id`) owns its grammar and storage
/// limit; the thin client encodes it as one URL segment for cleanup.
fn is_persisted_session_id(id: &str) -> bool {
    astra_services::validate_persisted_session_id(id).is_ok()
}

/// The command's model selector uses the same catalog resolver as chat, with
/// the typed judgment purpose retained on every catalog page.
pub(crate) async fn execute_for_model(
    api: &ThinClient,
    token: &str,
    model: &str,
    message: &str,
    timeout_seconds: u64,
) -> Result<Value, String> {
    let selection = super::session::session_runtime::resolve_server_model_selection(
        api,
        token,
        model,
        astra_core::model_wire::purpose::ModelCatalogPurpose::TypedJudgment,
    )
    .await
    .map_err(|error| error.to_string())?;
    Ok(execute(api, token, &selection.offering_id, message, timeout_seconds).await)
}

pub(crate) async fn execute(
    api: &ThinClient,
    token: &str,
    offering_id: &str,
    message: &str,
    timeout_seconds: u64,
) -> Value {
    let judgment: JudgmentRequest = match serde_json::from_str(message) {
        Ok(request) => request,
        Err(error) => {
            return json!({"ok":false,"stage":"validate_request","error_kind":ErrorKind::InvalidRequest,"error":error.to_string()});
        }
    };
    if let Err(error) = judgment.validate() {
        return json!({"ok":false,"stage":"validate_request","error_kind":ErrorKind::InvalidRequest,"error":error});
    }
    let max_tokens = match u32::try_from(judgment.generation_token_budget()) {
        Ok(budget) => budget,
        Err(_) => {
            return json!({"ok":false,"stage":"validate_request","error_kind":ErrorKind::ResourceLimit,"error":"judgment output budget exceeds transport limits"});
        }
    };
    // A distinct real session keeps evaluation usage out of the measured agent
    // session. There is no agent run, local workspace, tool set, or chat turn.
    let session = match create_judgment_session(api, token).await {
        Ok(session) => session,
        Err(error) => {
            return json!({"ok": false, "stage": "create_session", "error_kind": client_failure_kind(&error), "error": error.to_string()});
        }
    };
    let Some(session_id) = session
        .get("session_id")
        .and_then(Value::as_str)
        .filter(|id| is_persisted_session_id(id))
    else {
        return json!({"ok": false, "stage": "create_session", "error_kind": ErrorKind::ContractViolation, "error": "Server omitted a valid session_id"});
    };
    // Every invocation (including a quorum vote) has its own
    // session, so these coordinates identify exactly one auxiliary operation.
    let mut request = CompletionRequest::new(
        CompletionOperation::VerificationJudge,
        session_id,
        1,
        1,
        1,
        judgment_messages(&judgment),
    )
    .with_offering_id(offering_id)
    .with_timeout(std::time::Duration::from_secs(timeout_seconds));
    request.max_tokens = max_tokens;
    let (mut result, close) = match api.post_completions(token, &request).await {
        Ok(response) => {
            let text = response.first_text();
            let finish_reason = response
                .choices
                .first()
                .map(|choice| choice.finish_reason.as_str());
            let normalized = if finish_reason == Some("stop") {
                text.map(|text| {
                    normalize_judgment_response(
                        &judgment,
                        text,
                        &response.model,
                        response.judgment_provenance,
                    )
                })
            } else {
                None
            };
            let error = if text.is_none() {
                Some("completion omitted text".to_string())
            } else if finish_reason != Some("stop") {
                Some(
                    "completion did not finish normally; incomplete judgments cannot be scored"
                        .to_string(),
                )
            } else {
                normalized
                    .as_ref()
                    .and_then(|result| result.as_ref().err())
                    .map(ToString::to_string)
            };
            let (answers, provenance) = match normalized {
                Some(Ok(normalized)) => (Some(normalized.response), Some(normalized.provenance)),
                _ => (None, None),
            };
            let error_kind = error.as_ref().map(|_| {
                if finish_reason == Some("length") {
                    ErrorKind::ResourceLimit
                } else if text.is_none() || finish_reason == Some("stop") {
                    ErrorKind::ContractViolation
                } else {
                    ErrorKind::Unknown
                }
            });
            (
                json!({
                    "ok": error.is_none(), "stage": "completion", "session_id": session_id,
                    "completion_id": response.id, "offering_id": response.offering_id,
                    "model": response.model, "text": text, "usage": response.usage,
                    "judgment": answers, "provenance": provenance,
                    "finish_reason": finish_reason, "error": error, "error_kind": error_kind,
                }),
                true,
            )
        }
        Err(error) => {
            // A client-error rejection is explicit. A gateway, transport or
            // decode failure can leave delivery uncertain: retain identity
            // without retrying or treating closure as inference cancellation.
            let close =
                matches!(&error, ThinClientError::Api { status, .. } if status.is_client_error());
            (
                json!({"ok": false, "stage": "completion", "session_id": session_id,
                "offering_id": offering_id, "error": error.to_string(),
                "error_kind": client_failure_kind(&error),
                "delivery_uncertain": !close}),
                close,
            )
        }
    };
    if close {
        match tokio::time::timeout(
            std::time::Duration::from_secs(10),
            api.post_session_close_text(token, session_id),
        )
        .await
        {
            Ok(Ok(_)) => {}
            Ok(Err(error)) => result["cleanup_warning"] = json!(error.to_string()),
            Err(_) => result["cleanup_warning"] = json!("session close timed out after 10s"),
        }
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use astra_turn_types::JUDGMENT_SCHEMA_VERSION;
    use wiremock::{
        Mock, MockServer, ResponseTemplate,
        matchers::{header, method, path},
    };

    #[test]
    fn judgment_message_stdin_preserves_complete_json_and_reports_input_errors() {
        let message = json!({"evidence":"界\"".repeat(100_000)}).to_string();
        assert_eq!(
            read_message("-".into(), message.as_bytes()).unwrap(),
            message
        );
        assert_eq!(
            read_message("literal".into(), std::io::empty()).unwrap(),
            "literal"
        );
        assert!(read_message("-".into(), std::io::empty()).is_err());
        assert!(read_message("-".into(), &[0xff][..]).is_err());
    }

    const SESSION: &str = "6bca9f9c-6d18-4579-bce1-2b45f573a098";

    #[tokio::test]
    async fn session_judge_resolves_typesafe_through_typed_catalog_before_execution() {
        let native =
            json!({"schema_version":JUDGMENT_SCHEMA_VERSION,"model":"jev","answers":{"0":{"type":"noul","noul":0.9}}})
                .to_string();
        let server = session_server(ResponseTemplate::new(200).set_body_json(json!({
            "id":"completion-1", "object":"chat.completion", "offering_id":"offering-1", "model":"jev",
            "judgment_provenance":"provider_probability",
            "choices":[{"index":0,"message":{"role":"assistant","content":native},"finish_reason":"stop"}]
        })), Some(200)).await;
        Mock::given(method("GET"))
            .and(path("/models"))
            .and(wiremock::matchers::query_param("purpose", "typed_judgment"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "items": [{"offering_id":"offering-1","access_id":"self-hosted",
                    "access_kind":"self_hosted","access_label":"Self-hosted",
                    "execution_placement":"server","name":"jev","provider":"typesafe",
                    "description":null,"is_active":true,"context_window":64000,
                    "max_completion_tokens":512,"architecture":null,"thinking_capability":null}],
                "total":1,"limit":50,"next_cursor":null,"catalog_revision":"judgment-only"
            })))
            .expect(1)
            .mount(&server)
            .await;
        let api = ThinClient::new(&server.uri(), None).unwrap();
        let result = execute_for_model(&api, "test-token", "jev", &judgment_input(), 37)
            .await
            .expect("CLI judge model selection");
        assert_eq!(result["ok"], true, "{result}");
        let requests = server.received_requests().await.unwrap();
        let completion = requests
            .iter()
            .find(|request| request.url.path() == "/v1/chat/completions")
            .unwrap();
        let body: Value = serde_json::from_slice(&completion.body).unwrap();
        assert_eq!(body["model_selection"]["offering_id"], "offering-1");
        assert!(
            !requests
                .iter()
                .any(|request| request.url.path() == "/chat/stream")
        );
    }

    async fn session_server(completion: ResponseTemplate, close_status: Option<u16>) -> MockServer {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/sessions"))
            .and(header("authorization", "Bearer test-token"))
            .respond_with(ResponseTemplate::new(201).set_body_json(json!({"session_id": SESSION})))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/v1/chat/completions"))
            .and(header("authorization", "Bearer test-token"))
            .respond_with(completion)
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path(format!("/sessions/{SESSION}/close")))
            .and(header("authorization", "Bearer test-token"))
            .respond_with(
                ResponseTemplate::new(close_status.unwrap_or(200)).set_body_json(json!({})),
            )
            .expect(u64::from(close_status.is_some()))
            .mount(&server)
            .await;
        server
    }

    fn completion_with_finish_reason(reason: &str) -> ResponseTemplate {
        ResponseTemplate::new(200).set_body_json(json!({
            "id": "completion-1", "object": "chat.completion", "offering_id": "offering-1", "model": "judge",
            "judgment_provenance": "discrete_decision",
            "choices": [{"index": 0, "message": {"role": "assistant", "content": "{\"answers\":{\"0\":\"no\"}}"}, "finish_reason": reason}],
            "usage": {"prompt_tokens": 100, "completion_tokens": 10, "total_tokens": 110},
        }))
    }

    fn judgment_input() -> String {
        json!({"schema_version":JUDGMENT_SCHEMA_VERSION,"state":{"evidence":"quoted evidence"},"questions":{"0":{"type":"noul","instructions":"Evidence supports the criterion."}}}).to_string()
    }

    fn completion() -> ResponseTemplate {
        completion_with_finish_reason("stop")
    }

    #[tokio::test]
    async fn nonterminal_judgment_is_rejected_even_with_valid_decisions() {
        for reason in ["length", "content_filter", "unknown"] {
            let server = session_server(completion_with_finish_reason(reason), Some(200)).await;
            let api = ThinClient::new(&server.uri(), None).unwrap();
            let result = execute(&api, "test-token", "offering-1", &judgment_input(), 37).await;
            assert_eq!(result["ok"], false);
            assert_eq!(result["finish_reason"], reason);
            assert_eq!(
                result["error_kind"],
                if reason == "length" {
                    "resource_limit"
                } else {
                    "unknown"
                }
            );
            assert_eq!(result["completion_id"], "completion-1");
            assert!(result["judgment"].is_null());
        }
    }

    #[tokio::test]
    async fn gateway_failure_retains_uncertain_delivery_without_closing_session() {
        let server = session_server(ResponseTemplate::new(504), None).await;
        let api = ThinClient::new(&server.uri(), None).unwrap();
        let result = execute(&api, "test-token", "offering-1", &judgment_input(), 37).await;
        assert_eq!(result["ok"], false);
        assert_eq!(result["session_id"], SESSION);
        assert_eq!(result["delivery_uncertain"], true);
    }

    #[tokio::test]
    async fn judgment_uses_only_governed_auxiliary_inference_and_closes_owned_session() {
        let server = session_server(completion(), Some(200)).await;
        let api = ThinClient::new(&server.uri(), None).unwrap();
        let result = execute(&api, "test-token", "offering-1", &judgment_input(), 37).await;
        assert_eq!(result["ok"], true);
        assert_eq!(result["session_id"], SESSION);
        assert_eq!(result["usage"]["total_tokens"], 110);
        let requests = server.received_requests().await.unwrap();
        assert_eq!(
            requests.len(),
            3,
            "no chat/run/tool HTTP requests permitted"
        );
        let body: Value = serde_json::from_slice(&requests[1].body).unwrap();
        let wire_request: CompletionRequest = serde_json::from_value(body.clone()).unwrap();
        wire_request
            .validate()
            .expect("judge request must satisfy the real Server completion contract");
        assert_eq!(body["operation"], "verification_judge");
        assert_eq!(body["session_id"], SESSION);
        assert_eq!(body["model_selection"]["offering_id"], "offering-1");
        let judgment: JudgmentRequest = serde_json::from_str(&judgment_input()).unwrap();
        assert_eq!(body["max_tokens"], judgment.generation_token_budget());
        assert_eq!(body["messages"], json!(judgment_messages(&judgment)));
        assert_eq!(result["provenance"], "discrete_decision");
        assert_eq!(result["judgment"]["answers"]["0"]["decision"], "no");
        assert_eq!(body["timeout_ms"], 37_000);
        assert!(body.get("tools").is_none());
        let session_create: Value = serde_json::from_slice(&requests[0].body).unwrap();
        assert!(
            session_create.get("client_session_ref").is_none(),
            "an ordinary Astra principal must keep the ordinary Session creation path"
        );
        assert!(!session_create.to_string().contains("quoted evidence"));
    }

    /// Provider-created Session IDs are SHA-256 hex, as produced by
    /// `ProviderSessionCreationIdentity` on the Server.
    const PROVIDER_SESSION: &str =
        "4f8b0a3c9d2e7f1a6b5c4d3e2f1a0b9c8d7e6f5a4b3c2d1e0f9a8b7c6d5e4f3a";

    async fn provider_session_server() -> MockServer {
        let server = MockServer::start().await;
        // Same contract as `create_session_handler`: a provider-authorized
        // request without a reference is rejected before creation.
        Mock::given(method("POST"))
            .and(path("/sessions"))
            .and(wiremock::matchers::body_partial_json(
                json!({"title":"Evidence judgment"}),
            ))
            .and(|request: &wiremock::Request| {
                serde_json::from_slice::<Value>(&request.body)
                    .map(|body| body.get("client_session_ref").is_none())
                    .unwrap_or(false)
            })
            .respond_with(ResponseTemplate::new(400).set_body_json(json!({
                "detail": "Provider session creation requires client_session_ref",
                "error_code": "client_session_ref_invalid"
            })))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/sessions"))
            .and(|request: &wiremock::Request| {
                serde_json::from_slice::<Value>(&request.body)
                    .ok()
                    .and_then(|body| body["client_session_ref"].as_str().map(str::to_owned))
                    .is_some_and(|reference| reference.starts_with("session-judge-"))
            })
            .respond_with(ResponseTemplate::new(201).set_body_json(json!({
                "session_id": PROVIDER_SESSION, "title": "Evidence judgment", "status": "active"
            })))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/v1/chat/completions"))
            .and(wiremock::matchers::body_partial_json(
                json!({"session_id": PROVIDER_SESSION}),
            ))
            .respond_with(completion())
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path(format!("/sessions/{PROVIDER_SESSION}/close")))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({})))
            .expect(1)
            .mount(&server)
            .await;
        server
    }

    #[tokio::test]
    async fn provider_principal_judgment_uses_provider_session_id_for_inference_and_cleanup() {
        let server = provider_session_server().await;
        let api = ThinClient::new(&server.uri(), None).unwrap();
        let result = execute(&api, "test-token", "offering-1", &judgment_input(), 37).await;
        assert_eq!(result["ok"], true, "{result}");
        assert_eq!(result["session_id"], PROVIDER_SESSION);
        let requests = server.received_requests().await.unwrap();
        let creates: Vec<Value> = requests
            .iter()
            .filter(|request| request.url.path() == "/sessions")
            .map(|request| serde_json::from_slice(&request.body).unwrap())
            .collect();
        assert_eq!(creates.len(), 2);
        assert!(creates[0].get("client_session_ref").is_none());
        let reference = creates[1]["client_session_ref"].as_str().unwrap();
        uuid::Uuid::parse_str(reference.strip_prefix("session-judge-").unwrap())
            .expect("judgment identity suffix must be a UUID");
        assert!(!creates[1].to_string().contains("quoted evidence"));
        // `MockServer` drop verifies the completion and close reached the
        // provider-created ID exactly once.
    }

    #[tokio::test]
    async fn ordinary_principal_forbidden_reference_is_not_retried() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/sessions"))
            .respond_with(ResponseTemplate::new(403).set_body_json(json!({
                "detail": "client_session_ref requires provider request authorization",
                "error_code": "provider_session_creation_forbidden"
            })))
            .expect(1)
            .mount(&server)
            .await;
        let api = ThinClient::new(&server.uri(), None).unwrap();
        let result = execute(&api, "test-token", "offering-1", &judgment_input(), 37).await;
        assert_eq!(result["ok"], false);
        assert_eq!(result["stage"], "create_session");
    }

    /// A persisted ID outside both creation generators' formats, as written by
    /// the production completion fixture (`jev-ledger-<uuid simple>`).
    const LEDGER_SESSION: &str = "jev-ledger-0f1e2d3c4b5a69788796a5b4c3d2e1f0";

    #[test]
    fn persisted_session_id_uses_the_server_persisted_contract() {
        assert!(is_persisted_session_id(SESSION));
        assert!(is_persisted_session_id(PROVIDER_SESSION));
        assert!(is_persisted_session_id(LEDGER_SESSION));
        assert!(is_persisted_session_id(
            &"a".repeat(astra_services::MAX_PERSISTED_SESSION_ID_BYTES)
        ));
        assert!(!is_persisted_session_id(
            &"a".repeat(astra_services::MAX_PERSISTED_SESSION_ID_BYTES + 1)
        ));
        assert!(!is_persisted_session_id("../sessions"));
        assert!(!is_persisted_session_id("unsafe/session"));
        assert!(!is_persisted_session_id(""));
    }

    #[tokio::test]
    async fn canonical_persisted_session_id_reaches_completion_and_cleanup() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/sessions"))
            .respond_with(
                ResponseTemplate::new(201).set_body_json(json!({"session_id": LEDGER_SESSION})),
            )
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/v1/chat/completions"))
            .and(wiremock::matchers::body_partial_json(
                json!({"session_id": LEDGER_SESSION}),
            ))
            .respond_with(completion())
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path(format!("/sessions/{LEDGER_SESSION}/close")))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({})))
            .expect(1)
            .mount(&server)
            .await;
        let api = ThinClient::new(&server.uri(), None).unwrap();
        let result = execute(&api, "test-token", "offering-1", &judgment_input(), 37).await;
        assert_eq!(result["ok"], true, "{result}");
        assert_eq!(result["session_id"], LEDGER_SESSION);
        assert!(result.get("cleanup_warning").is_none(), "{result}");
    }

    #[tokio::test]
    async fn session_close_failure_preserves_completed_judgment_with_warning() {
        let server = session_server(completion(), Some(503)).await;
        let api = ThinClient::new(&server.uri(), None).unwrap();
        let result = execute(&api, "test-token", "offering-1", &judgment_input(), 37).await;
        assert_eq!(result["ok"], true);
        assert!(result["cleanup_warning"].as_str().unwrap().contains("503"));
    }

    #[tokio::test]
    async fn completion_rejection_preserves_identity_and_does_not_retry() {
        for (status, metadata, expected) in [
            (
                429,
                json!({"error_kind":"rate_limit"}),
                ErrorKind::RateLimit,
            ),
            (
                502,
                json!({"error_kind":"provider_deadline"}),
                ErrorKind::ProviderDeadline,
            ),
            (
                503,
                json!({"error_kind":"database_error"}),
                ErrorKind::DatabaseError,
            ),
            (
                429,
                json!({"error_kind":"private-kind-sentinel"}),
                ErrorKind::Unknown,
            ),
            (429, Value::Null, ErrorKind::Unknown),
        ] {
            let explicit_rejection = status < 500;
            let server = session_server(
                ResponseTemplate::new(status).set_body_json(json!({
                    "detail":"[auth] private-provider-sentinel", "metadata":metadata,
                })),
                explicit_rejection.then_some(200),
            )
            .await;
            let api = ThinClient::new(&server.uri(), None).unwrap();
            let result = execute(&api, "test-token", "offering-1", &judgment_input(), 37).await;
            assert_eq!(result["ok"], false);
            assert_eq!(result["stage"], "completion");
            assert_eq!(result["error_kind"], json!(expected));
            assert_eq!(result["session_id"], SESSION);
            assert_eq!(result["delivery_uncertain"], !explicit_rejection);
            assert_eq!(
                server.received_requests().await.unwrap().len(),
                if explicit_rejection { 3 } else { 2 },
                "no retry or uncertain-session closure"
            );
        }
    }

    #[tokio::test]
    async fn malformed_completion_keeps_session_for_uncertain_delivery_diagnosis() {
        let server = session_server(
            ResponseTemplate::new(200).set_body_string("broken transport body"),
            None,
        )
        .await;
        let api = ThinClient::new(&server.uri(), None).unwrap();
        let result = execute(&api, "test-token", "offering-1", &judgment_input(), 37).await;
        assert_eq!(result["ok"], false);
        assert_eq!(result["session_id"], SESSION);
        assert_eq!(result["delivery_uncertain"], true);
        assert_eq!(result["error_kind"], "contract_violation");
    }
    #[tokio::test]
    async fn invalid_typed_request_does_not_create_session() {
        let server = MockServer::start().await;
        let api = ThinClient::new(&server.uri(), None).unwrap();
        for message in [
            "free form rubric",
            r#"{"schema_version":1,"state":null,"questions":{}}"#,
        ] {
            let result = execute(&api, "test-token", "offering-1", message, 37).await;
            assert_eq!(result["ok"], false);
            assert_eq!(result["stage"], "validate_request");
            assert_eq!(result["error_kind"], "invalid_request");
        }
        assert!(server.received_requests().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn malformed_decisions_close_completed_session_without_retry() {
        let body = json!({"id":"completion-1","object":"chat.completion","offering_id":"offering-1","model":"judge","judgment_provenance":"discrete_decision","choices":[{"index":0,"message":{"role":"assistant","content":"{\"true\":[\"unknown\"],\"uncertain\":[]}"},"finish_reason":"stop"}]});
        let server =
            session_server(ResponseTemplate::new(200).set_body_json(body), Some(200)).await;
        let api = ThinClient::new(&server.uri(), None).unwrap();
        let result = execute(&api, "test-token", "offering-1", &judgment_input(), 37).await;
        assert_eq!(result["ok"], false);
        assert_eq!(result["finish_reason"], "stop");
        assert!(result["judgment"].is_null());
        assert_eq!(server.received_requests().await.unwrap().len(), 3);
    }
    #[tokio::test]
    async fn judgment_source_and_identity_come_from_server_execution_metadata() {
        for (provenance, valid) in [
            (Some("provider_probability"), true),
            (Some("discrete_decision"), false),
            (None, false),
        ] {
            let text = json!({"schema_version":JUDGMENT_SCHEMA_VERSION,"model":"untrusted-answer-model","answers":{"0":{"type":"noul","noul":0.93}}}).to_string();
            let body = json!({"id":"completion-1","object":"chat.completion","offering_id":"offering-1","model":"native-judge","judgment_provenance":provenance,"choices":[{"index":0,"message":{"role":"assistant","content":text},"finish_reason":"stop"}]});
            let server =
                session_server(ResponseTemplate::new(200).set_body_json(body), Some(200)).await;
            let api = ThinClient::new(&server.uri(), None).unwrap();
            let result = execute(&api, "test-token", "offering-1", &judgment_input(), 37).await;
            assert_eq!(result["ok"], valid, "{result}");
            if valid {
                assert_eq!(result["provenance"], "provider_probability");
                assert_eq!(result["judgment"]["model"], "native-judge");
                assert_eq!(result["judgment"]["answers"]["0"]["noul"], 0.93);
            } else {
                assert!(result["judgment"].is_null());
            }
            assert_eq!(
                server.received_requests().await.unwrap().len(),
                3,
                "one completion and owned session create/close; no repair inference"
            );
        }
    }
}
