//! Strict loopback providers for tests of the real Server execution path.
//! Scripts match actual requests; no host lifecycle or response admission is simulated.

use std::collections::VecDeque;
use std::convert::Infallible;
use std::sync::{Arc, Mutex};

use axum::body::{Body, Bytes};
use axum::extract::{DefaultBodyLimit, State};
use axum::http::{Method, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Json, Router};
use serde_json::{Value, json};
use tokio::sync::Notify;

/// Read the entire POST, then close before headers (None) or mid-body (Some).
#[cfg(test)]
pub(crate) async fn spawn_interrupted_http_server(
    body: Option<&'static [u8]>,
    request_count: usize,
) -> (String, tokio::task::JoinHandle<Vec<Vec<u8>>>) {
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let mut requests = Vec::new();
        for _ in 0..request_count {
            let (socket, _) = listener.accept().await.unwrap();
            let mut request = tokio::io::BufReader::new(socket);
            let mut content_length = 0;
            loop {
                let mut line = String::new();
                assert!(request.read_line(&mut line).await.unwrap() > 0);
                if line == "\r\n" {
                    break;
                }
                if let Some((name, value)) = line.split_once(':')
                    && name.eq_ignore_ascii_case("content-length")
                {
                    content_length = value.trim().parse::<usize>().unwrap();
                }
            }
            // Drain POST bodies before closing so this fixture produces
            // HTTP premature EOF, not an OS-dependent TCP reset.
            let mut request_body = vec![0; content_length];
            request.read_exact(&mut request_body).await.unwrap();
            requests.push(request_body);
            let mut socket = request.into_inner();
            let Some(body) = body else {
                socket.shutdown().await.unwrap();
                continue;
            };
            let headers = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len() + 64
            );
            socket.write_all(headers.as_bytes()).await.unwrap();
            socket.write_all(body).await.unwrap();
            socket.shutdown().await.unwrap();
        }
        requests
    });
    (format!("http://{address}"), server)
}

/// Exercise provider/binding execution without a persistent Session. This
/// test-only boundary uses production request conversion, runtime injection,
/// lifecycle execution and SSE projection; it does not test inbound HTTP
/// authentication or Session creation/scope admission.
pub async fn ephemeral_provider_chat_stream(
    state: &super::AppState,
    principal: &astra_services::AuthPrincipal,
    payload: Value,
) -> Response {
    let request: super::ChatRequest = serde_json::from_value(payload).expect("test chat request");
    assert!(
        request.session_id.is_none(),
        "ephemeral fixture cannot address a persistent Session"
    );
    let mut request = super::chat_request_into_data(request);
    let result = async {
        super::provider_runtime_context::inject_effective_runtime_context(
            state,
            principal,
            &mut request,
        )
        .await?;
        state
            .execution
            .run_lifecycle_service
            .stream_chat(principal.user.user_id.clone(), request)
            .await
    }
    .await;
    match result {
        Ok(mut stream) => super::sse_streaming_response(
            stream.session_id,
            stream.run_id,
            None,
            stream
                .event_rx
                .take()
                .expect("a new ephemeral run streams its events"),
        ),
        Err((status, error)) => super::sse_error_response_from_error_with_context(
            status,
            error.0,
            super::SseErrorContext::default(),
        ),
    }
}

#[derive(Clone, Debug)]
pub struct ProviderRequest {
    pub method: Method,
    pub path: String,
    pub body: Value,
    pub raw_body: Vec<u8>,
}

pub enum ProviderResponse {
    OpenAi(Value),
    Anthropic(Value),
    Bedrock(Value),
    Json {
        status: StatusCode,
        body: Value,
    },
    Stream {
        content_type: &'static str,
        chunks: Vec<Vec<u8>>,
        release_before_chunk: Option<(usize, Arc<Notify>)>,
    },
}

impl ProviderResponse {
    /// Emit the usual OpenAI stream only after the test signals progress.
    pub fn gated_openai(body: &Value, release: Arc<Notify>) -> Self {
        Self::Stream {
            content_type: "text/event-stream",
            chunks: openai_events(body),
            release_before_chunk: Some((0, release)),
        }
    }
}

pub struct ProviderScript {
    name: String,
    matches: Arc<dyn Fn(&ProviderRequest) -> bool + Send + Sync>,
    responses: ScriptResponses,
}

enum ScriptResponses {
    Finite {
        remaining: VecDeque<ProviderResponse>,
        allowed_unconsumed: usize,
    },
    OptionalBackgroundJson(Value),
}

impl ProviderScript {
    pub fn new(
        name: impl Into<String>,
        matches: impl Fn(&ProviderRequest) -> bool + Send + Sync + 'static,
        responses: Vec<ProviderResponse>,
    ) -> Self {
        let required = responses.len();
        Self::bounded(name, matches, required, responses)
    }

    /// Background calls can be coalesced by their owner. Keep their matching
    /// and maximum count strict while allowing the declared minimum count.
    pub fn bounded(
        name: impl Into<String>,
        matches: impl Fn(&ProviderRequest) -> bool + Send + Sync + 'static,
        minimum_requests: usize,
        responses: Vec<ProviderResponse>,
    ) -> Self {
        assert!(minimum_requests <= responses.len());
        Self {
            name: name.into(),
            matches: Arc::new(matches),
            responses: ScriptResponses::Finite {
                allowed_unconsumed: responses.len() - minimum_requests,
                remaining: responses.into(),
            },
        }
    }
    /// An out-of-scope background owner may submit any number of snapshots.
    /// Only explicitly matched requests receive this fixed OpenAI response.
    pub fn optional_background_json(
        name: impl Into<String>,
        matches: impl Fn(&ProviderRequest) -> bool + Send + Sync + 'static,
        body: Value,
    ) -> Self {
        Self {
            name: name.into(),
            matches: Arc::new(matches),
            responses: ScriptResponses::OptionalBackgroundJson(body),
        }
    }
}

#[derive(Clone)]
struct GatewayState {
    scripts: Arc<Mutex<Vec<ProviderScript>>>,
    errors: Arc<Mutex<Vec<String>>>,
    requests: Arc<tokio::sync::Mutex<Vec<ProviderRequest>>>,
}

pub struct ProviderGateway {
    pub base_url: String,
    pub requests: Arc<tokio::sync::Mutex<Vec<ProviderRequest>>>,
    state: GatewayState,
    task: tokio::task::JoinHandle<()>,
}

impl ProviderGateway {
    pub async fn start(scripts: Vec<ProviderScript>) -> Self {
        assert!(
            !scripts.is_empty(),
            "provider fixture needs an explicit script"
        );
        let state = GatewayState {
            scripts: Arc::new(Mutex::new(scripts)),
            errors: Arc::new(Mutex::new(Vec::new())),
            requests: Arc::new(tokio::sync::Mutex::new(Vec::new())),
        };
        let app = Router::new()
            .route("/v1/chat/completions", post(provider_handler))
            .route("/v1/responses", post(provider_handler))
            .route("/v1/messages", post(provider_handler))
            .route("/v1/systemone", post(provider_handler))
            .route("/model/{model}/converse", post(provider_handler))
            .route("/model/{model}/converse-stream", post(provider_handler))
            .fallback(unexpected_request)
            .method_not_allowed_fallback(unexpected_request)
            .layer(DefaultBodyLimit::max(16 * 1024 * 1024))
            .with_state(state.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind provider fixture");
        let address = listener.local_addr().expect("provider fixture address");
        let task = tokio::spawn(async move {
            axum::serve(listener, app)
                .await
                .expect("serve provider fixture");
        });
        Self {
            base_url: format!("http://{address}"),
            requests: state.requests.clone(),
            state,
            task,
        }
    }

    pub fn assert_complete(&self) {
        let errors = self.state.errors.lock().unwrap();
        assert!(errors.is_empty(), "provider fixture errors: {errors:?}");
        let scripts = self.state.scripts.lock().unwrap();
        let pending: Vec<_> = scripts
            .iter()
            .filter_map(|s| match &s.responses {
                ScriptResponses::Finite {
                    remaining,
                    allowed_unconsumed,
                } if remaining.len() > *allowed_unconsumed => {
                    Some((&s.name, remaining.len() - allowed_unconsumed))
                }
                _ => None,
            })
            .collect();
        assert!(
            pending.is_empty(),
            "unconsumed provider responses: {pending:?}"
        );
    }

    pub fn assert_no_fixture_errors(&self) {
        let errors = self.state.errors.lock().unwrap();
        assert!(errors.is_empty(), "provider fixture errors: {errors:?}");
    }
}

impl Drop for ProviderGateway {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn unexpected_request(
    State(state): State<GatewayState>,
    method: Method,
    uri: Uri,
    body: Bytes,
) -> Response {
    state.requests.lock().await.push(ProviderRequest {
        method: method.clone(),
        path: uri.path().into(),
        body: serde_json::from_slice(&body).unwrap_or(Value::Null),
        raw_body: body.to_vec(),
    });
    state.errors.lock().unwrap().push(format!(
        "unexpected provider endpoint: {method} {}",
        uri.path()
    ));
    (
        StatusCode::BAD_REQUEST,
        Json(json!({"error":{"message":"unexpected provider endpoint"}})),
    )
        .into_response()
}

async fn provider_handler(State(state): State<GatewayState>, uri: Uri, body: Bytes) -> Response {
    let Ok(payload) = serde_json::from_slice(&body) else {
        state
            .errors
            .lock()
            .unwrap()
            .push("request was not JSON".into());
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error":{"message":"fixture expected JSON"}})),
        )
            .into_response();
    };
    let request = ProviderRequest {
        method: Method::POST,
        path: uri.path().into(),
        body: payload,
        raw_body: body.to_vec(),
    };
    state.requests.lock().await.push(request.clone());
    let response = {
        let mut scripts = state.scripts.lock().unwrap();
        let matching: Vec<_> = scripts
            .iter()
            .enumerate()
            .filter(|(_, s)| (s.matches)(&request))
            .map(|(i, _)| i)
            .collect();
        match matching.as_slice() {
            [index] => {
                let script = &mut scripts[*index];
                match &mut script.responses {
                    ScriptResponses::Finite { remaining, .. } => remaining
                        .pop_front()
                        .ok_or_else(|| format!("script {} exhausted", script.name)),
                    ScriptResponses::OptionalBackgroundJson(body) => {
                        Ok(ProviderResponse::OpenAi(body.clone()))
                    }
                }
            }
            [] => Err("request matched no script".into()),
            _ => Err(format!(
                "request ambiguously matched {} scripts",
                matching.len()
            )),
        }
    };
    match response {
        Ok(response) => {
            let valid_protocol = match &response {
                ProviderResponse::OpenAi(_) => request.path == "/v1/chat/completions",
                ProviderResponse::Anthropic(_) => request.path == "/v1/messages",
                ProviderResponse::Bedrock(_) => {
                    request.path.starts_with("/model/")
                        && (request.path.ends_with("/converse")
                            || request.path.ends_with("/converse-stream"))
                }
                ProviderResponse::Json { .. } | ProviderResponse::Stream { .. } => true,
            };
            if !valid_protocol {
                state
                    .errors
                    .lock()
                    .unwrap()
                    .push("script response used the wrong provider protocol endpoint".into());
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({"error":{"message":"fixture provider protocol mismatch"}})),
                )
                    .into_response();
            }
            render_response(response, &request)
        }
        Err(error) => {
            state.errors.lock().unwrap().push(error.clone());
            (
                StatusCode::BAD_REQUEST,
                Json(json!({"error":{"message":error}})),
            )
                .into_response()
        }
    }
}

fn render_response(response: ProviderResponse, request: &ProviderRequest) -> Response {
    match response {
        ProviderResponse::Json { status, body } => (status, Json(body)).into_response(),
        ProviderResponse::OpenAi(body) => {
            assert_eq!(
                request.path, "/v1/chat/completions",
                "OpenAI script must use its actual protocol endpoint"
            );
            openai_response(body, request.body["stream"] == true)
        }
        ProviderResponse::Anthropic(body) => {
            assert_eq!(
                request.path, "/v1/messages",
                "Anthropic script must use its actual protocol endpoint"
            );
            if request.body["stream"] == true {
                streamed("text/event-stream", anthropic_events(&body), None)
            } else {
                Json(body).into_response()
            }
        }
        ProviderResponse::Bedrock(body) => {
            assert!(
                request.path.starts_with("/model/"),
                "Bedrock script must use its actual protocol endpoint"
            );
            if request.path.ends_with("/converse-stream") {
                streamed(
                    "application/vnd.amazon.eventstream",
                    bedrock_events(&body),
                    None,
                )
            } else {
                Json(body).into_response()
            }
        }
        ProviderResponse::Stream {
            content_type,
            chunks,
            release_before_chunk,
        } => streamed(content_type, chunks, release_before_chunk),
    }
}

/// Render the same OpenAI fixture for provider gateways with consumer-owned routes.
pub fn openai_response(body: Value, stream: bool) -> Response {
    if stream {
        streamed("text/event-stream", openai_events(&body), None)
    } else {
        Json(body).into_response()
    }
}

fn streamed(
    content_type: &'static str,
    chunks: Vec<Vec<u8>>,
    gate: Option<(usize, Arc<Notify>)>,
) -> Response {
    let stream = async_stream::stream! {
        for (index, chunk) in chunks.into_iter().enumerate() {
            if let Some((gate_index, release)) = gate.as_ref() && *gate_index == index {
                release.notified().await;
            }
            yield Ok::<Bytes, Infallible>(Bytes::from(chunk));
        }
    };
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, content_type)
        .body(Body::from_stream(stream))
        .expect("fixture response")
}

fn sse(event: Option<&str>, value: Value) -> Vec<u8> {
    let prefix = event.map_or(String::new(), |event| format!("event: {event}\n"));
    format!("{prefix}data: {value}\n\n").into_bytes()
}

fn openai_events(body: &Value) -> Vec<Vec<u8>> {
    let chunk = |choice: Value, usage: Option<&Value>| {
        let mut event = json!({"object":"chat.completion.chunk","choices":[choice]});
        for field in ["id", "model", "created", "system_fingerprint"] {
            if let Some(value) = body.get(field) {
                event[field] = value.clone();
            }
        }
        if let Some(usage) = usage {
            event["usage"] = usage.clone();
        }
        sse(None, event)
    };
    let message = &body["choices"][0]["message"];
    let mut events = Vec::new();
    for field in ["role", "reasoning_content", "content", "tool_calls"] {
        if let Some(value) = message.get(field) {
            let value = if field == "tool_calls" {
                Value::Array(
                    value
                        .as_array()
                        .expect("explicit OpenAI tool calls")
                        .iter()
                        .enumerate()
                        .map(|(index, call)| {
                            let mut call = call.clone();
                            call["index"] = json!(index);
                            call
                        })
                        .collect(),
                )
            } else {
                value.clone()
            };
            let mut delta = serde_json::Map::new();
            delta.insert(field.to_owned(), value);
            events.push(chunk(json!({"index":0,"delta":delta}), None));
        }
    }
    events.push(chunk(
        json!({"index":0,"delta":{},"finish_reason":body["choices"][0]["finish_reason"]}),
        body.get("usage"),
    ));
    events.push(b"data: [DONE]\n\n".to_vec());
    events
}

fn anthropic_events(body: &Value) -> Vec<Vec<u8>> {
    let mut events = vec![sse(
        Some("message_start"),
        json!({"type":"message_start","message":{
            "id":body["id"],"type":"message","role":"assistant","model":body["model"],
            "content":[],"stop_reason":null,"usage":body["usage"]
        }}),
    )];
    for (index, block) in body["content"]
        .as_array()
        .expect("explicit Anthropic content")
        .iter()
        .enumerate()
    {
        let (start, delta) = match block["type"]
            .as_str()
            .expect("explicit Anthropic block type")
        {
            "text" => (
                json!({"type":"text","text":""}),
                json!({"type":"text_delta","text":block["text"]}),
            ),
            "thinking" => (
                json!({"type":"thinking","thinking":""}),
                json!({"type":"thinking_delta","thinking":block["thinking"]}),
            ),
            "tool_use" => (
                json!({"type":"tool_use","id":block["id"],"name":block["name"],"input":{}}),
                json!({"type":"input_json_delta","partial_json":block["input"].to_string()}),
            ),
            kind => panic!("unsupported explicit Anthropic fixture block {kind}"),
        };
        events.push(sse(
            Some("content_block_start"),
            json!({"type":"content_block_start","index":index,"content_block":start}),
        ));
        events.push(sse(
            Some("content_block_delta"),
            json!({"type":"content_block_delta","index":index,"delta":delta}),
        ));
        events.push(sse(
            Some("content_block_stop"),
            json!({"type":"content_block_stop","index":index}),
        ));
    }
    events.push(sse(Some("message_delta"), json!({"type":"message_delta","delta":{"stop_reason":body["stop_reason"]},"usage":{"output_tokens":body["usage"]["output_tokens"]}})));
    events.push(sse(Some("message_stop"), json!({"type":"message_stop"})));
    events
}

fn bedrock_events(body: &Value) -> Vec<Vec<u8>> {
    let mut events = vec![eventstream_frame(
        "messageStart",
        br#"{"role":"assistant"}"#,
    )];
    for (index, block) in body["output"]["message"]["content"]
        .as_array()
        .expect("explicit Bedrock content")
        .iter()
        .enumerate()
    {
        if let Some(text) = block.get("text") {
            events.push(eventstream_frame(
                "contentBlockDelta",
                &serde_json::to_vec(&json!({"contentBlockIndex":index,"delta":{"text":text}}))
                    .unwrap(),
            ));
        } else if let Some(tool) = block.get("toolUse") {
            events.push(eventstream_frame("contentBlockStart", &serde_json::to_vec(&json!({"contentBlockIndex":index,"start":{"toolUse":{"toolUseId":tool["toolUseId"],"name":tool["name"]}}})).unwrap()));
            events.push(eventstream_frame("contentBlockDelta", &serde_json::to_vec(&json!({"contentBlockIndex":index,"delta":{"toolUse":{"input":tool["input"].to_string()}}})).unwrap()));
        } else {
            panic!("unsupported explicit Bedrock fixture block");
        }
        events.push(eventstream_frame(
            "contentBlockStop",
            &serde_json::to_vec(&json!({"contentBlockIndex":index})).unwrap(),
        ));
    }
    events.push(eventstream_frame(
        "messageStop",
        &serde_json::to_vec(&json!({"stopReason":body["stopReason"]})).unwrap(),
    ));
    events.push(eventstream_frame(
        "metadata",
        &serde_json::to_vec(&json!({"usage":body["usage"],"metrics":{"latencyMs":1}})).unwrap(),
    ));
    events
}

pub(crate) fn eventstream_frame(event_type: &str, payload: &[u8]) -> Vec<u8> {
    fn string_header(out: &mut Vec<u8>, name: &str, value: &str) {
        out.push(name.len() as u8);
        out.extend_from_slice(name.as_bytes());
        out.push(7);
        out.extend_from_slice(&(value.len() as u16).to_be_bytes());
        out.extend_from_slice(value.as_bytes());
    }

    let mut headers = Vec::new();
    string_header(&mut headers, ":message-type", "event");
    string_header(&mut headers, ":event-type", event_type);
    let headers_len = headers.len() as u32;
    let total_len = 12 + headers_len + payload.len() as u32 + 4;
    let mut frame = Vec::with_capacity(total_len as usize);
    frame.extend_from_slice(&total_len.to_be_bytes());
    frame.extend_from_slice(&headers_len.to_be_bytes());
    frame.extend_from_slice(&crc32fast::hash(&frame[..8]).to_be_bytes());
    frame.extend_from_slice(&headers);
    frame.extend_from_slice(payload);
    frame.extend_from_slice(&crc32fast::hash(&frame).to_be_bytes());
    frame
}

/// Observations of the production transport. This fixture provides no model
/// admission, storage, lease or settlement implementation.
#[derive(Clone, Default)]
pub struct ProviderObservationsFixture {
    calls: Arc<Mutex<std::collections::BTreeMap<String, ObservedCall>>>,
    changed: Arc<tokio::sync::Notify>,
}

struct ObservedCall {
    scope: astra_turn_types::InferenceInvocationScope,
    authority: astra_services::InferenceRunAdmissionAuthority,
    attempts: Vec<crate::turn::llm::client::ProviderAttemptObservation>,
    finished: bool,
}

impl ProviderObservationsFixture {
    pub(crate) fn record(
        &self,
        id: &str,
        scope: &astra_turn_types::InferenceInvocationScope,
        authority: &astra_services::InferenceRunAdmissionAuthority,
        attempts: Vec<crate::turn::llm::client::ProviderAttemptObservation>,
        finished: bool,
    ) {
        if attempts.is_empty() {
            return;
        }
        self.calls.lock().unwrap().insert(
            id.to_string(),
            ObservedCall {
                scope: scope.clone(),
                authority: authority.clone(),
                attempts,
                finished,
            },
        );
        self.changed.notify_one();
    }

    pub fn requests(
        &self,
    ) -> Vec<(
        astra_turn_types::InferenceInvocationScope,
        Option<astra_services::InferenceRunAdmissionAuthority>,
    )> {
        self.calls
            .lock()
            .unwrap()
            .values()
            .map(|call| (call.scope.clone(), Some(call.authority.clone())))
            .collect()
    }

    pub async fn wait_for_completion(&self, timeout: std::time::Duration) -> bool {
        tokio::time::timeout(timeout, async {
            loop {
                let changed = self.changed.notified();
                if self
                    .calls
                    .lock()
                    .unwrap()
                    .values()
                    .all(|call| call.finished)
                {
                    return;
                }
                changed.await;
            }
        })
        .await
        .is_ok()
    }

    pub async fn wait_for_measured_input(&self, expected: u64) {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let changed = self.changed.notified();
                if self.calls.lock().unwrap().values().any(|call| {
                    call.attempts
                        .iter()
                        .any(|attempt| attempt.measured_input_tokens == Some(expected))
                }) {
                    return;
                }
                changed.await;
            }
        })
        .await
        .expect("provider usage must be observed before cancellation");
    }

    pub fn assert_quiescent(&self) {
        assert!(
            self.calls
                .lock()
                .unwrap()
                .values()
                .all(|call| call.finished),
            "provider transport still has an active request"
        );
    }

    pub fn dispatched_attempt_statuses(&self) -> Vec<astra_services::InferenceTerminalStatus> {
        let calls = self.calls.lock().unwrap();
        assert!(!calls.is_empty(), "no provider attempts observed");
        calls
            .values()
            .flat_map(|call| &call.attempts)
            .map(|attempt| {
                assert!(
                    attempt.dispatch_started,
                    "provider attempt was not dispatched"
                );
                attempt
                    .terminal
                    .as_ref()
                    .expect("provider attempt has no terminal fact")
                    .status
            })
            .collect()
    }

    pub fn attempt_count(&self) -> usize {
        self.calls
            .lock()
            .unwrap()
            .values()
            .map(|call| call.attempts.len())
            .sum()
    }
}

/// Construct the same explicitly registered Offering used by the real fixture
/// host, including native auxiliary routes without gateway wire overrides.
pub fn admitted_execution(
    gateway: &ProviderGateway,
    provider: &str,
    model: &str,
    cache: Option<astra_services::models::PromptCacheCapabilityData>,
) -> astra_services::AdmittedModelExecution {
    let offering = astra_services::ResolvedModelOffering {
        offering_id: format!("fixture-{provider}"),
        model: astra_services::ResolvedActiveLlmModel {
            responses_reasoning_history: None,
            inference_protocol: None,
            response_scope_key: None,
            supported_reasoning_efforts: None,
            price_snapshot: None,
            model_name: model.into(),
            wire_model_name: None,
            api_key: "fixture-key".into(),
            base_url: if provider == "bedrock" {
                gateway.base_url.clone()
            } else {
                format!("{}/v1", gateway.base_url)
            },
            provider: provider.into(),
            tags: Vec::new(),
            request_body_overrides: None,
            fixed_temperature: None,
            thinking_protocol: None,
            prompt_cache_capability: cache,
            thinking_capability: None,
            context_window: Some(128_000),
            max_completion_tokens: Some(4_096),
            request_headers: None,
        },
    };
    astra_services::AdmittedModelExecution::from_offering(offering).unwrap()
}

/// Assemble a real Server host with an explicitly admitted loopback Offering.
/// Semantic-admission tests supply their own policies and provider scripts;
/// these defaults exercise primary request/response execution only.
pub fn server_host_builder(
    gateway: &ProviderGateway,
    ledger: &ProviderObservationsFixture,
    session_id: &str,
    provider: &str,
    model: &str,
    cache: Option<astra_services::models::PromptCacheCapabilityData>,
) -> super::server_loop_host::ServerAgenticLoopHostBuilder {
    let execution = admitted_execution(gateway, provider, model, cache);
    super::server_loop_host::ServerAgenticLoopHostBuilder::new(
        // The fixture supplies its ledger persistence and never connects to a
        // database. Do not depend on dev-defaults or read operator credentials.
        crate::MatrixOneSettings {
            host: "127.0.0.1".into(),
            port: 9,
            user: "provider-fixture".into(),
            password: String::new(),
            database: "provider_fixture".into(),
            db_pool_max_connections: 1,
            db_pool_min_connections: 0,
            db_pool_acquire_timeout_secs: 1,
            db_pool_idle_timeout_secs: 1,
            db_pool_max_lifetime_secs: 1,
        },
        Arc::new(
            crate::FernetTokenEncryptor::new("cJ8pxr3t6iJmSYqe6wD7vu2rN_C3ovGUxkC5H3NXFNY=")
                .unwrap(),
        ),
        "provider-fixture-user".into(),
        session_id.into(),
    )
    .with_provider_observations(ledger.clone())
    .with_model_service(Some(Arc::new(OfferingCatalogFixture {
        execution: execution.clone(),
    })))
    .with_admitted_model_execution(Some(execution))
    .with_turn_intent_policy(astra_services::runs::TurnIntentExecutionPolicy::FixedDefault)
    .with_skill_auto_route_policy(astra_services::runs::SkillAutoRouteExecutionPolicy::Disabled)
    .with_static_tool_catalog_admissible(false)
    .with_explain_analyze_requested(true)
}

pub fn loop_state(
    session_id: &str,
    durable_prefix: Vec<Value>,
    message: &str,
) -> crate::turn::agentic_loop::host::AgenticLoopState {
    let mut state = crate::turn::agentic_loop::host::make_test_loop_state();
    state.current_session_id = Some(session_id.into());
    state.current_run_id = Some(format!("run-{}", uuid::Uuid::new_v4()));
    state.current_run_owner_generation = Some(1);
    state.message = message.into();
    state.user_intent = message.into();
    state.provider_canonical_wal_base =
        Some(astra_turn_types::ProviderCanonicalWalBaseV2::from_messages(&durable_prefix).unwrap());
    state.messages = durable_prefix;
    state
        .messages
        .push(json!({"role":"user", "content":message}));
    state
}

/// Bind the real process-local run ledger and an explicitly selected sandbox.
/// Tools still pass through production admission, invocation and execution.
pub async fn bind_server_workspace(
    state: &mut crate::turn::agentic_loop::host::AgenticLoopState,
    root: &std::path::Path,
) {
    let owner = state
        .owner_user_id
        .clone()
        .unwrap_or_else(|| "provider-fixture-user".into());
    let session = state.current_session_id.clone().expect("fixture session");
    let run = state.current_run_id.clone().expect("fixture run");
    let engine = crate::server::run::engine::RunEngine::new(Arc::new(
        astra_services::runs::InMemoryRunStateStore::new(),
    ));
    let authority = engine
        .start_run(&run, &owner, &session)
        .await
        .expect("admit fixture run");
    state.current_run_owner_generation = Some(authority.owner_generation);
    state.owner_user_id = Some(owner.clone());
    state.permission_context = Some(crate::orchestration::PermissionSyncContext::shared_root(
        crate::orchestration::PermissionMode::Auto,
    ));
    state.step_recorder =
        astra_pipeline::step_recorder::StepRecorder::new(&owner, &session, "provider-fixture-task");
    let ledger =
        crate::server::tool_invocation_runtime::RuntimeToolInvocationLedger::new_process_local(
            engine,
        )
        .expect("process-local tool ledger");
    let mut executor = crate::server::runtime_tool_executor::RuntimeToolExecutor::new(
        root.into(),
        owner,
        session,
        None,
        None,
    );
    executor.set_invocation_ledger(ledger);
    executor.set_execution_bindings(
        super::tool_transport::WorkspaceBinding::server_sandbox(root),
        super::tool_transport::ExecutorBinding::server_local(),
    );
    state.runtime_tool_executor = Some(Arc::new(executor));
}

/// A single owner-authorized Offering at the existing ModelService boundary.
/// Every primary request still performs the real catalog revalidation call.
struct OfferingCatalogFixture {
    execution: astra_services::AdmittedModelExecution,
}

#[async_trait::async_trait]
impl astra_services::ModelService for OfferingCatalogFixture {
    async fn admit_model_offering(
        &self,
        user_id: String,
        offering_id: String,
    ) -> Result<astra_services::AdmittedModelExecution, (StatusCode, Json<crate::ErrorResponse>)>
    {
        if user_id != "provider-fixture-user" || offering_id != self.execution.offering_id {
            return Err((
                StatusCode::FORBIDDEN,
                Json(crate::ErrorResponse::new(
                    "fixture Offering is not authorized for this owner",
                )),
            ));
        }
        Ok(self.execution.clone())
    }

    async fn create_model(
        &self,
        user_id: String,
        request: astra_services::ModelCreateRequestData,
    ) -> Result<astra_services::ModelRecord, (StatusCode, Json<crate::ErrorResponse>)> {
        astra_services::ModelService::create_model(
            &astra_services::models::UnconfiguredModelService,
            user_id,
            request,
        )
        .await
    }
    async fn list_models(
        &self,
        user_id: String,
        is_admin: bool,
    ) -> Result<Vec<astra_services::ModelListItem>, (StatusCode, Json<crate::ErrorResponse>)> {
        astra_services::ModelService::list_models(
            &astra_services::models::UnconfiguredModelService,
            user_id,
            is_admin,
        )
        .await
    }
    async fn get_model(
        &self,
        name: String,
    ) -> Result<astra_services::ModelRecord, (StatusCode, Json<crate::ErrorResponse>)> {
        astra_services::ModelService::get_model(
            &astra_services::models::UnconfiguredModelService,
            name,
        )
        .await
    }
    async fn resolve_model_offering(
        &self,
        id: String,
    ) -> Result<astra_services::ResolvedModelOffering, (StatusCode, Json<crate::ErrorResponse>)>
    {
        astra_services::ModelService::resolve_model_offering(
            &astra_services::models::UnconfiguredModelService,
            id,
        )
        .await
    }
    async fn update_model(
        &self,
        name: String,
        request: astra_services::ModelUpdateRequestData,
    ) -> Result<astra_services::ModelRecord, (StatusCode, Json<crate::ErrorResponse>)> {
        astra_services::ModelService::update_model(
            &astra_services::models::UnconfiguredModelService,
            name,
            request,
        )
        .await
    }
    async fn delete_model(
        &self,
        name: String,
    ) -> Result<(), (StatusCode, Json<crate::ErrorResponse>)> {
        astra_services::ModelService::delete_model(
            &astra_services::models::UnconfiguredModelService,
            name,
        )
        .await
    }
    async fn check_model(
        &self,
        name: String,
    ) -> Result<astra_services::ModelRecord, (StatusCode, Json<crate::ErrorResponse>)> {
        astra_services::ModelService::check_model(
            &astra_services::models::UnconfiguredModelService,
            name,
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "e2e-hooks")]
    #[tokio::test]
    async fn child_read_observation_requires_successful_provider_delivery() {
        use crate::turn::agentic_loop::host::AgenticLoopHost;
        use astra_services::session_journal::TurnEventBuffer;
        for success in [false, true] {
            let response = if success {
                ProviderResponse::OpenAi(json!({"id":"read-response","model":"fixture-model",
                    "choices":[{"index":0,"message":{"role":"assistant","content":"Result received."},"finish_reason":"stop"}],
                    "usage":{"prompt_tokens":100,"completion_tokens":3,"total_tokens":103}}))
            } else {
                ProviderResponse::Json {
                    status: StatusCode::BAD_REQUEST,
                    body: json!({"error":{"type":"invalid_request_error","message":"invalid fixture request"}}),
                }
            };
            let gateway = ProviderGateway::start(vec![ProviderScript::new(
                "child read delivery",
                |request| request.path == "/v1/chat/completions",
                vec![response],
            )])
            .await;
            let ledger = ProviderObservationsFixture::default();
            let session = format!("child-read-{}", uuid::Uuid::new_v4());
            let mut host =
                server_host_builder(&gateway, &ledger, &session, "openai", "fixture-model", None)
                    .build();
            let content = json!({"status":"completed","agent_id":"member","run_id":"child",
                "result":"界".repeat(2000)})
            .to_string();
            let mut message = json!({"role":"tool","tool_call_id":"read-child","_tool_name":"agent",
                "_round_index":0,"content":content});
            astra_turn_core::tool_result_storage::mark_tool_result_run_id(
                &mut message,
                Some("read-parent"),
            )
            .unwrap();
            let mut state = loop_state(
                &session,
                vec![
                    json!({"role":"user","content":"Read the child result."}),
                    json!({"role":"assistant","tool_calls":[{"id":"read-child","type":"function",
                    "function":{"name":"agent","arguments":"{\"action\":\"get_result\",\"agent_id\":\"member\"}"}}]}),
                    message,
                ],
                "Report the result.",
            );
            state.current_run_id = Some("read-parent".into());
            state.turn_event_buffer = Some(TurnEventBuffer::begin_turn(Some(&session), 1));
            host.prepare_model_selection(&mut state).await.unwrap();
            let result = host.execute_turn(&mut state).await;
            assert_eq!(result.is_ok(), success, "{:?}", result.as_ref().err());
            let requests = gateway.requests.lock().await;
            assert!(
                requests[0].body["messages"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|m| m["role"] == "tool" && m["content"] == content)
            );
            let events = state.turn_event_buffer.as_mut().unwrap().drain();
            let facts: Vec<_> = events
                .iter()
                .filter(|event| {
                    event.metadata.as_ref().is_some_and(|meta| {
                        meta["name"] == "agent_dependency_boundary"
                            && meta["attrs"]["outcome"] == "results_adopted"
                    })
                })
                .collect();
            assert_eq!(facts.len(), usize::from(success));
            if success {
                let children: Value = serde_json::from_str(
                    facts[0].metadata.as_ref().unwrap()["attrs"]["children"]
                        .as_str()
                        .unwrap(),
                )
                .unwrap();
                assert_eq!(children[0]["result_range"], json!([0, 6000, 6000]));
            }
            gateway.assert_complete();
            ledger.assert_quiescent();
        }
    }

    #[cfg(feature = "e2e-hooks")]
    #[tokio::test]
    async fn execute_turn_keeps_working_memory_after_compaction() {
        use crate::turn::agentic_loop::host::AgenticLoopHost;
        use astra_memoria::{MemoriaMemory, MemoriaOperationError, MemoriaPort};
        use astra_turn_core::cloud::compact_prompt::COMPACT_SYSTEM_PROMPT;
        use astra_turn_core::compaction_types::CompactionTier;

        struct CompactionMemoryFixture {
            session_id: String,
            reads: std::sync::atomic::AtomicUsize,
        }

        #[async_trait::async_trait]
        impl MemoriaPort for CompactionMemoryFixture {
            async fn retrieve_ext(
                &self,
                query: &str,
                session_id: Option<&str>,
                top_k: usize,
                filter_session: bool,
            ) -> Result<Vec<MemoriaMemory>, MemoriaOperationError> {
                assert_eq!(session_id, Some(self.session_id.as_str()));
                assert!(filter_session);
                assert!(
                    !query.starts_with("[@session/active]"),
                    "ordinary preparation must not load an implicit memory snapshot"
                );
                self.reads
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let mut memories = vec![MemoriaMemory {
                    memory_id: "working-note".into(),
                    session_id: Some(self.session_id.clone()),
                    memory_type: "working".into(),
                    content: "A saved note about this review.".into(),
                    ..Default::default()
                }];
                memories.extend((1..top_k).map(|index| MemoriaMemory {
                    memory_id: format!("working-{index}"),
                    session_id: Some(self.session_id.clone()),
                    memory_type: "working".into(),
                    content: format!("Working note {index}"),
                    ..Default::default()
                }));
                Ok(memories)
            }
        }

        let gateway = ProviderGateway::start(vec![
            ProviderScript::new(
                "one existing compaction summary",
                |request| request.path == "/v1/chat/completions"
                    && request.body["stream"] == true
                    && request.body["messages"][0]["content"] == COMPACT_SYSTEM_PROMPT,
                vec![ProviderResponse::OpenAi(json!({
                    "id":"compaction-summary", "model":"fixture-model",
                    "choices":[{"index":0,"message":{"role":"assistant","content":
                        "<summary>### Primary Request\nReview the historical evidence.\n### Pending Tasks\nReport the review.\n### Current Work\nReading the supplied evidence.\n### Current State\nThe review remains active.</summary>"
                    },"finish_reason":"stop"}],
                    "usage":{"prompt_tokens":100,"completion_tokens":30,"total_tokens":130}
                }))],
            ),
            ProviderScript::new(
                "one terminal provider response after memory refresh",
                |request| request.path == "/v1/chat/completions"
                    && request.body["stream"] == true
                    && request.body["messages"][0]["content"] != COMPACT_SYSTEM_PROMPT,
                vec![ProviderResponse::OpenAi(json!({
                    "id":"memory-refresh-response", "model":"fixture-model",
                    "choices":[{"index":0,"message":{"role":"assistant","content":"Review complete."},"finish_reason":"stop"}],
                    "usage":{"prompt_tokens":100,"completion_tokens":3,"total_tokens":103}
                }))],
            ),
        ])
        .await;
        let ledger = ProviderObservationsFixture::default();
        let session = format!("memory-refresh-{}", uuid::Uuid::new_v4());
        let memory = Arc::new(CompactionMemoryFixture {
            session_id: session.clone(),
            reads: std::sync::atomic::AtomicUsize::new(0),
        });
        let mut host =
            server_host_builder(&gateway, &ledger, &session, "openai", "fixture-model", None)
                .with_memoria_client(Some(memory.clone()))
                .build();
        let mut history =
            vec![json!({"role":"user","content":"Inspect the historical resources."})];
        for index in 0..12 {
            let id = format!("historical-read-{index}");
            history.extend([
                json!({"role":"assistant","tool_calls":[{
                    "id":id,"type":"function","function":{"name":"read_file","arguments":"{}"}
                }]}),
                json!({"role":"tool","tool_call_id":id,
                    "content":format!("Historical evidence {index}: {}", "review evidence ".repeat(if index < 4 {30_000} else {32}))}),
            ]);
        }
        let mut state = loop_state(&session, history, "Summarize the review evidence.");
        host.prepare_model_selection(&mut state).await.unwrap();
        let result = host
            .execute_turn(&mut state)
            .await
            .expect("refreshed turn must finish");

        // A real history compaction owns the only memory read; ordinary
        // preparation does not fetch a session snapshot before it.
        assert_eq!(memory.reads.load(std::sync::atomic::Ordering::Relaxed), 1);
        assert_eq!(state.compact_tier_applied, CompactionTier::AggressivePrune);
        assert_eq!(result.accum.full_text, "Review complete.");
        assert_eq!(result.accum.finish_reason.as_deref(), Some("stop"));
        gateway.assert_complete();
        ledger.assert_quiescent();
        assert_eq!(
            ledger.attempt_count(),
            2,
            "one summary and one main request"
        );
        let requests = gateway.requests.lock().await;
        assert_eq!(requests.len(), 2);
        let messages = serde_json::to_string(&requests[1].body["messages"]).unwrap();
        assert!(messages.contains("A saved note about this review."));
        assert!(messages.contains("working memories may be missing"));
        assert!(messages.contains("use the memory tool to recall"));
        assert!(messages.contains("Summarize the review evidence."));
    }

    #[tokio::test]
    async fn wrong_endpoint_or_method_is_captured_after_script_completion() {
        for wrong_method in [false, true] {
            let gateway = ProviderGateway::start(vec![ProviderScript::new(
                "expected request",
                |r| r.path == "/v1/chat/completions",
                vec![ProviderResponse::Json {
                    status: StatusCode::OK,
                    body: json!({}),
                }],
            )])
            .await;
            let client = astra_core::net::client_builder_for_target(&gateway.base_url)
                .build()
                .unwrap();
            client
                .post(format!("{}/v1/chat/completions", gateway.base_url))
                .json(&json!({}))
                .send()
                .await
                .unwrap();
            gateway.assert_complete();
            let response = if wrong_method {
                client
                    .get(format!("{}/v1/chat/completions", gateway.base_url))
                    .send()
                    .await
                    .unwrap()
            } else {
                client
                    .post(format!("{}/wrong-endpoint", gateway.base_url))
                    .json(&json!({"unexpected":true}))
                    .send()
                    .await
                    .unwrap()
            };
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
            assert_eq!(gateway.requests.lock().await.len(), 2);
            assert!(
                std::panic::catch_unwind(
                    std::panic::AssertUnwindSafe(|| gateway.assert_complete())
                )
                .is_err()
            );
        }
    }
}

#[cfg(test)]
mod response_bounds_tests {
    use super::*;
    #[tokio::test]
    async fn optional_background_keeps_primary_and_matching_strict() {
        fn background() -> ProviderScript {
            ProviderScript::optional_background_json(
                "background",
                |request| {
                    request.path == "/v1/chat/completions"
                        && request.body == json!({"model":"memory", "stream":false})
                },
                json!({"choices":[{"index":0,"message":{"role":"assistant","content":"{}"},"finish_reason":"stop"}]}),
            )
        }
        let gateway = ProviderGateway::start(vec![
            background(),
            ProviderScript::new(
                "primary",
                |request| request.body["model"] == "primary",
                vec![ProviderResponse::OpenAi(json!({"choices":[]}))],
            ),
        ])
        .await;
        let client = astra_core::net::client_builder_for_target(&gateway.base_url)
            .build()
            .unwrap();
        let url = format!("{}/v1/chat/completions", gateway.base_url);
        for _ in 0..5 {
            assert_eq!(
                client
                    .post(&url)
                    .json(&json!({"model":"memory","stream":false}))
                    .send()
                    .await
                    .unwrap()
                    .status(),
                StatusCode::OK
            );
        }
        assert_eq!(gateway.requests.lock().await.len(), 5);
        for expected in [StatusCode::OK, StatusCode::BAD_REQUEST] {
            assert_eq!(
                client
                    .post(&url)
                    .json(&json!({"model":"primary"}))
                    .send()
                    .await
                    .unwrap()
                    .status(),
                expected
            );
            if expected == StatusCode::OK {
                gateway.assert_complete();
            }
        }
        let optional = ProviderGateway::start(vec![background()]).await;
        optional.assert_complete();
        for body in [
            json!({"model":"wrong","stream":false}),
            json!({"model":"memory","stream":true}),
            json!({"model":"memory","stream":false,"tools":[]}),
        ] {
            assert_eq!(
                client
                    .post(format!("{}/v1/chat/completions", optional.base_url))
                    .json(&body)
                    .send()
                    .await
                    .unwrap()
                    .status(),
                StatusCode::BAD_REQUEST
            );
        }
        assert_eq!(
            client
                .post(format!("{}/v1/messages", optional.base_url))
                .json(&json!({"model":"memory","stream":false}))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::BAD_REQUEST
        );
        let ambiguous = ProviderGateway::start(vec![background(), background()]).await;
        assert_eq!(
            client
                .post(format!("{}/v1/chat/completions", ambiguous.base_url))
                .json(&json!({"model":"memory","stream":false}))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::BAD_REQUEST
        );
    }

    #[tokio::test]
    async fn background_response_bounds_preserve_strict_http_failures() {
        fn response() -> ProviderResponse {
            ProviderResponse::OpenAi(
                json!({"choices":[{"index":0,"message":{"role":"assistant","content":"{}"},"finish_reason":"stop"}]}),
            )
        }
        for attempts in 0..=3 {
            let gateway = ProviderGateway::start(vec![ProviderScript::bounded(
                "one or two owned background requests",
                |request| {
                    request.path == "/v1/chat/completions"
                        && request.body["model"] == "bounded-fixture"
                },
                1,
                vec![response(), response()],
            )])
            .await;
            for index in 0..attempts {
                let result = astra_core::net::client_builder_for_target(&gateway.base_url)
                    .build()
                    .unwrap()
                    .post(format!("{}/v1/chat/completions", gateway.base_url))
                    .json(&json!({"model":"bounded-fixture","stream":false}))
                    .send()
                    .await
                    .unwrap();
                assert_eq!(
                    result.status(),
                    if index < 2 {
                        StatusCode::OK
                    } else {
                        StatusCode::BAD_REQUEST
                    }
                );
            }
            assert_eq!(gateway.requests.lock().await.len(), attempts);
            let complete = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                gateway.assert_complete()
            }));
            assert_eq!(complete.is_ok(), (1..=2).contains(&attempts));
        }
        let strict = ProviderGateway::start(vec![ProviderScript::new(
            "required primary response",
            |_| true,
            vec![response()],
        )])
        .await;
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| strict.assert_complete()))
                .is_err()
        );
    }
}

/// Install the real workspace provider with an explicit fixture capability.
/// Its directory stays alive with the lifecycle and its running clones.
pub fn configure_workspace_provider(
    lifecycle: crate::AgenticRunLifecycleService,
    directory: Arc<tempfile::TempDir>,
    executor_id: &str,
) -> crate::AgenticRunLifecycleService {
    lifecycle.with_fixture_workspace_provider(directory, executor_id)
}

/// Create a canonical record using the fixture's selected real provider.
pub fn provision_workspace_fixture(
    lifecycle: &crate::AgenticRunLifecycleService,
    session_id: &str,
) -> Result<astra_runtime_env::WorkspaceRecord, astra_runtime_env::WorkspaceProvisionError> {
    lifecycle.fixture_server_workspace(session_id)
}

/// Give model-free delegation fixtures the same immutable admission pair as
/// a no-workspace Server run. Callers still own Run creation and status.
pub async fn append_control_plane_contract(
    engine: &crate::server::run::engine::RunEngine,
    user_id: &str,
    session_id: &str,
    run_id: &str,
) -> Result<(), String> {
    let binding = crate::server::tool_transport::ExecutionBindingSnapshot::inferred(
        crate::server::tool_transport::WorkspaceBinding::none(),
        crate::server::tool_transport::ExecutorBinding::server_control_plane(),
    );
    let events = crate::server::run::binding_resolution::binding_snapshot_events(
        run_id,
        session_id,
        &binding,
        &astra_turn_types::StopHookObligations::default(),
    );
    engine
        .append_events_batch(user_id, session_id, run_id, &events)
        .await
}
