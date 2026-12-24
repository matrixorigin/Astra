//! HTTP client: dispatch to cloud API, consume SSE streams.

use std::pin::Pin;
use std::time::Duration;

use astra_server_types::{
    CompactSessionRequest, CompactSessionResponse, WORK_API_MAJOR, WORK_API_MAJOR_HEADER,
    WorkBranchActivityResponseV1, WorkBranchAttachRequestV1, WorkBranchControlOperationRequestV1,
    WorkCreateRequestV1, WorkExecutionTargetPageV1, WorkExecutionViewV1,
    WorkSessionBindingResponseV1, WorkTurnRequestV1,
};
use astra_sync_protocol::{
    SYNC_OUTBOX_SIGNATURE_HEADER, SyncOutboxBatchResponse, SyncOutboxEventBatch,
    SyncOutboxReconcileRequest, sync_outbox_request_signature,
};
use async_stream::stream;
use futures_util::{Stream, StreamExt};
use reqwest::{
    Client, Response, Url,
    header::{self, HeaderMap, HeaderValue},
};
use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::edge::ASTRA_EDGE_ID_HEADER;
use crate::error::ThinClientError;
use crate::paths;
use crate::protocol::{
    ApprovalRespondRequest, ChatStreamRequest, EdgeHeartbeatRequest, EdgeHeartbeatResponse,
    EdgeRegisterRequest, ProviderInteractionRespondRequest, RunUserIntentRequest,
    RunUserIntentResponse, SessionCreateRequest, SessionTranscriptPage, SessionTranscriptReadScope,
    SessionUpdateRequest, StreamEvent, ToolInteractionRequest, ToolResultRequest,
    UserPromptRespondRequest,
};
use crate::sse::{RunStreamFrame, SseParser};
use crate::work::{WorkCatalogCursorV1, WorkCatalogPageV1, WorkTaskGraphPageV2};

const HTTP_STREAM_CONNECT_TIMEOUT_SECS: u64 = 60;
const AUTHED_TEXT_REQUEST_TIMEOUT_SECS: u64 = 30;

/// Edge callbacks are control-plane acknowledgements, not long-lived streams.
/// A peer that accepts bytes but never returns response headers must not stop
/// the SSE consumer indefinitely. The budget has to outlast one slow database
/// transaction; 10 seconds was short enough for the client to disconnect before
/// the acknowledgement returned. Server handlers are idempotent for an
/// identical request, so retrying delivery does not repeat tool execution.
const CONTROL_CALLBACK_TIMEOUT: Duration = Duration::from_secs(30);
const CONTROL_CALLBACK_ATTEMPTS: usize = 2;
const CALLBACK_ERROR_BODY_LIMIT: usize = 8 * 1024;
const HEALTH_REQUEST_TIMEOUT_SECS: u64 = 10;
const COMPACT_REQUEST_TIMEOUT_SECS: u64 = 120;

#[derive(Debug, serde::Deserialize)]
pub struct MemoryListPage {
    /// Preserve completion indicators until the caller validates the page.
    #[serde(flatten)]
    pub metadata: Value,
    pub items: Vec<Value>,
    /// A final page explicitly returns null; an absent cursor is not proof of completion.
    #[serde(deserialize_with = "serde::Deserialize::deserialize")]
    pub next_cursor: Option<String>,
}

#[derive(Clone, Copy)]
enum InteractionReceipt {
    Native(tokio::time::Instant),
    Status,
    Json,
}

/// Supplies the authenticated headers for one interaction send.
pub trait InteractionHeaders {
    fn headers(&mut self) -> impl Future<Output = Result<HeaderMap, ThinClientError>> + Send;
}

impl<F, R> InteractionHeaders for F
where
    F: FnMut() -> R,
    R: Future<Output = Result<HeaderMap, ThinClientError>> + Send,
{
    fn headers(&mut self) -> impl Future<Output = Result<HeaderMap, ThinClientError>> + Send {
        self()
    }
}

/// Scoped authority and budget for delivery of an already executed result.
pub struct ToolResultDelivery<'a> {
    pub budget: Duration,
    pub owner_current: &'a (dyn Fn() -> bool + Send + Sync),
    pub cancel: Option<&'a tokio_util::sync::CancellationToken>,
    /// The same result has already been sent, for example before a 401 refresh.
    pub previous_attempt: bool,
}

fn tool_result_retry_delay(body: &ToolResultRequest, attempt: u32, base: Duration) -> Duration {
    use std::hash::{Hash, Hasher};

    // Stable per invocation but spread across independent sessions.
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    (&body.session_id, &body.run_id, &body.request_id, attempt).hash(&mut hasher);
    let base_ms = base.as_millis().min(u128::from(u64::MAX)) as u64;
    let spread_ms = base_ms.saturating_mul(1_u64 << attempt.min(2));
    let jitter_ms = if spread_ms == 0 {
        0
    } else {
        hasher.finish() % spread_ms
    };
    Duration::from_millis((spread_ms / 2).saturating_add(jitter_ms))
}

fn stream_event_is_terminal(event: &StreamEvent) -> bool {
    matches!(
        event,
        StreamEvent::TurnComplete { .. }
            | StreamEvent::RunFinished { .. }
            | StreamEvent::RunCancelled { .. }
            | StreamEvent::RunError { .. }
            | StreamEvent::RunInterrupted { .. }
            | StreamEvent::RunPaused { .. }
            | StreamEvent::RunWaiting { .. }
            | StreamEvent::Done { .. }
            | StreamEvent::Error {
                retryable: false,
                ..
            }
    )
}

/// Decode Astra control events through clean EOF or the explicit terminator.
fn sse_response_events(
    resp: Response,
    max_frame_bytes: Option<usize>,
) -> impl Stream<Item = Result<StreamEvent, ThinClientError>> + Send + 'static {
    sse_response_frames(resp, max_frame_bytes).filter_map(|frame| {
        std::future::ready(match frame {
            Ok(RunStreamFrame::Event(event)) => Some(crate::protocol::classify_stream_event(event)),
            Ok(RunStreamFrame::End { .. }) => None,
            Err(error) => Some(Err(error)),
        })
    })
}

// Match the SDK's idle window. Each complete frame (including a heartbeat)
// starts a new window, so active turns have no total duration cap.
const WORK_STREAM_IDLE: Duration = Duration::from_secs(300);

fn validate_work_payload(event: &serde_json::Value) -> Result<(), ThinClientError> {
    let optional_text = |key: &str| event[key].is_null() || event[key].is_string();
    let valid = match event["type"].as_str() {
        Some("text_delta") => event["content"].is_string(),
        Some("text_done") => event["full_text"].is_string(),
        Some("turn_complete") => optional_text("assistant_text"),
        Some("warning") => event["message"].is_string(),
        Some("error") => {
            event["message"].is_string()
                && (event["action_hints"].is_null()
                    || event["action_hints"]
                        .as_array()
                        .is_some_and(|hints| hints.iter().all(serde_json::Value::is_string)))
        }
        Some("run_error" | "run_finished") => ["message", "error", "error_code"]
            .into_iter()
            .all(optional_text),
        _ => true,
    };
    if !valid {
        return Err(ThinClientError::SseParse(
            "Invalid Work event payload".into(),
        ));
    }
    Ok(())
}

async fn work_stream_progress<T>(
    future: impl std::future::Future<Output = T>,
) -> Result<T, ThinClientError> {
    tokio::time::timeout(WORK_STREAM_IDLE, future)
        .await
        .map_err(|_| ThinClientError::WorkStreamIdle)
}

fn sse_response_frames(
    resp: Response,
    max_frame_bytes: Option<usize>,
) -> impl Stream<Item = Result<RunStreamFrame, ThinClientError>> + Send + 'static {
    stream! {
        let mut parser = max_frame_bytes.map_or_else(SseParser::new, SseParser::with_max_frame_bytes);
        let mut byte_stream = resp.bytes_stream();
        while let Some(chunk) = byte_stream.next().await {
            let chunk = match chunk {
                Ok(c) => c,
                Err(e) => {
                    yield Err(e.into());
                    return;
                }
            };
            let mut input = chunk.as_ref();
            while !input.is_empty() {
                match parser.next_wire_frame(&mut input) {
                    Ok(Some(event)) => {
                        yield Ok(event);
                    }
                    Ok(None) => break,
                    Err(error) => {
                        yield Err(error);
                        return;
                    }
                }
            }
            if parser.is_finished() {
                break;
            }
        }
        match parser.finish_wire_frame() {
            Ok(Some(event)) => yield Ok(event),
            Ok(None) => {},
            Err(error) => yield Err(error),
        }
    }
    .boxed()
}

/// Require a semantic terminal so a partial turn cannot look successful.
fn classified_sse_response(
    resp: Response,
) -> impl Stream<Item = Result<StreamEvent, ThinClientError>> + Send + 'static {
    stream! {
        let mut events = sse_response_events(resp, None);
        let mut saw_terminal = false;
        while let Some(event) = events.next().await {
            match event {
                Ok(event) => {
                    saw_terminal |= stream_event_is_terminal(&event);
                    yield Ok(event);
                }
                Err(_) if saw_terminal => return,
                Err(error) => {
                    yield Err(error);
                    return;
                }
            }
        }
        if !saw_terminal {
            yield Err(ThinClientError::SseParse(
                "SSE stream ended before a terminal event (run_finished, turn_complete, or interruption)"
                    .to_string(),
            ));
        }
    }
    .boxed()
}

#[cfg(test)]
thread_local! {
    /// Test override: when `Some(ms)`, `sleep_between_attempts` uses this flat
    /// value instead of the real `delay_secs`. Lets retry-logic tests run in
    /// <100ms instead of waiting for real backoffs. Production ignores this.
    static TEST_RETRY_SLEEP_OVERRIDE_MS: std::cell::RefCell<Option<u64>> =
        const { std::cell::RefCell::new(None) };
    /// Test probe: the last retry delay selected for developer-loop admission.
    /// wait for. Recorded regardless of the sleep override, so tests can
    /// assert the policy (`Retry-After`, exponential) without relying on
    /// wall-clock timing.
    static TEST_LAST_RETRY_SLEEP_SECS: std::cell::RefCell<Option<u64>> =
        const { std::cell::RefCell::new(None) };
}

/// Sleep `delay_secs` unless a `#[cfg(test)]` TLS override shortens it.
/// Always records the *requested* delay to `TEST_LAST_RETRY_SLEEP_SECS` in
/// test builds so assertions can inspect policy without relying on real time.
async fn sleep_between_attempts(delay_secs: u64) {
    #[cfg(test)]
    {
        TEST_LAST_RETRY_SLEEP_SECS.with(|c| *c.borrow_mut() = Some(delay_secs));
        if let Some(ms) = TEST_RETRY_SLEEP_OVERRIDE_MS.with(|c| *c.borrow()) {
            tokio::time::sleep(Duration::from_millis(ms)).await;
            return;
        }
    }
    tokio::time::sleep(Duration::from_secs(delay_secs)).await;
}

/// Parse Retry-After, rounding dates up so a retry never precedes the deadline.
fn parse_retry_after(headers: &HeaderMap, now: std::time::SystemTime) -> Option<u64> {
    let raw = headers.get("retry-after")?.to_str().ok()?;
    let raw = raw.trim();
    if !raw.is_empty() && raw.bytes().all(|byte| byte.is_ascii_digit()) {
        return Some(raw.parse::<u64>().unwrap_or(u64::MAX).max(1));
    }
    let delay = httpdate::parse_http_date(raw)
        .ok()?
        .duration_since(now)
        .unwrap_or_default();
    Some(
        delay
            .as_secs()
            .saturating_add(u64::from(delay.subsec_nanos() > 0))
            .max(1),
    )
}

fn http_stream_connect_timeout() -> Duration {
    Duration::from_secs(HTTP_STREAM_CONNECT_TIMEOUT_SECS)
}

fn authed_text_request_timeout() -> Duration {
    Duration::from_secs(AUTHED_TEXT_REQUEST_TIMEOUT_SECS)
}

fn base_is_loopback(base: &Url) -> bool {
    let Some(host) = base.host_str() else {
        return false;
    };
    let host = host
        .strip_prefix('[')
        .and_then(|host| host.strip_suffix(']'))
        .unwrap_or(host);
    host.eq_ignore_ascii_case("localhost")
        || host
            .to_ascii_lowercase()
            .strip_suffix(".localhost")
            .is_some_and(|prefix| !prefix.is_empty())
        || host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
}

fn client_builder_for_base(base: &Url) -> reqwest::ClientBuilder {
    let builder = Client::builder().redirect(reqwest::redirect::Policy::none());
    if base_is_loopback(base) {
        // Loopback is a process-local control-plane boundary, never an
        // outbound destination. Bypass inherited proxy variables even when
        // NO_PROXY is absent so local Astra servers and test harnesses cannot
        // be redirected to an infrastructure proxy.
        builder.no_proxy()
    } else {
        // Remote Astra endpoints retain reqwest's environment-aware proxy
        // behavior, including HTTP(S)_PROXY and NO_PROXY.
        builder
    }
}

fn streaming_http_client(base: &Url) -> Result<Client, reqwest::Error> {
    // Auto-decompression is disabled so that Content-Encoding headers on SSE
    // responses do not cause reqwest to buffer chunks before handing them to
    // the caller, which would break streaming.
    //
    // Remote endpoints remain proxy-aware for OpenShell sandboxes. Loopback
    // endpoints are explicitly direct so inherited proxy variables cannot
    // hijack process-local control-plane traffic.
    client_builder_for_base(base)
        .no_gzip()
        .no_brotli()
        .no_deflate()
        .connect_timeout(http_stream_connect_timeout())
        .build()
}

/// Stateless façade over the astra HTTP API (thin client).
/// Credential providers must retain settlement of any rotation they start even
/// if a request stops waiting and drops the token future.
pub trait BearerProvider: std::fmt::Debug + Send + Sync {
    fn token(&self) -> futures_util::future::BoxFuture<'_, Result<String, ThinClientError>>;
}

#[derive(Clone)]
pub struct ThinClient {
    http: Client,
    /// Separate client for SSE streams — auto-decompression disabled to prevent
    /// "error decoding response body" when the server sends Content-Encoding on
    /// a streaming response.
    http_stream: Client,
    base: Url,
    /// Default bearer when call sites omit per-request token (optional).
    bearer_token: Option<String>,
    bearer_provider: Option<std::sync::Arc<dyn BearerProvider>>,
}

impl std::fmt::Debug for ThinClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ThinClient")
            .field("base", &self.base)
            .finish_non_exhaustive()
    }
}

impl ThinClient {
    /// Origin selected by the caller, for credential-transfer policy checks.
    pub fn base_url(&self) -> &Url {
        &self.base
    }
    /// `base` is the server origin, e.g. `https://api.example.com` (trailing slash optional).
    pub fn new(base: &str, bearer_token: Option<String>) -> Result<Self, ThinClientError> {
        let base =
            Url::parse(base).map_err(|_| ThinClientError::InvalidBaseUrl(base.to_string()))?;
        let http = client_builder_for_base(&base).build()?;
        // Bound TCP/TLS handshakes while leaving response body streaming uncapped.
        // Chat turns can run for many minutes after the connection is established.
        let http_stream = streaming_http_client(&base)?;
        Ok(Self {
            http,
            http_stream,
            base,
            bearer_token,
            bearer_provider: None,
        })
    }

    /// Credentials stay owned by the caller. The transport asks the owner at
    /// dispatch time, including reconnects and background requests.
    pub fn with_bearer_provider(mut self, provider: std::sync::Arc<dyn BearerProvider>) -> Self {
        self.bearer_provider = Some(provider);
        self
    }

    /// Explicit token-bound requests must not inherit another provider.
    pub fn without_bearer_provider(mut self) -> Self {
        self.bearer_provider = None;
        self
    }

    /// Shared `reqwest::Client` (TLS / proxy policy aligned with thin API). For optional in-library LLM tool surface and ad-hoc calls to other origins (e.g. Memoria health).
    pub fn http_client(&self) -> &Client {
        &self.http
    }

    /// Base URL without trailing slash — matches legacy `{base}` string in CLI.
    pub fn api_origin(&self) -> String {
        self.base.as_str().trim_end_matches('/').to_string()
    }

    fn url(&self, path: &str) -> Result<Url, ThinClientError> {
        self.base
            .join(path.trim_start_matches('/'))
            .map_err(|_| ThinClientError::InvalidBaseUrl(path.to_string()))
    }

    /// `Authorization: Bearer …` for raw `reqwest` call sites.
    pub fn bearer_headers(token: &str) -> Result<HeaderMap, ThinClientError> {
        let mut h = HeaderMap::new();
        let value = format!("Bearer {token}");
        let hv = HeaderValue::from_str(&value).map_err(|_| ThinClientError::InvalidAuthHeader)?;
        h.insert(header::AUTHORIZATION, hv);
        Ok(h)
    }

    async fn auth_headers_for(
        &self,
        token_override: Option<&str>,
    ) -> Result<HeaderMap, ThinClientError> {
        if let Some(provider) = &self.bearer_provider {
            return Self::bearer_headers(&provider.token().await?);
        }
        let token = token_override.or(self.bearer_token.as_deref());
        match token {
            Some(t) => Self::bearer_headers(t),
            None => Ok(HeaderMap::new()),
        }
    }

    async fn work_api_headers(&self, token: &str) -> Result<HeaderMap, ThinClientError> {
        let mut headers = self.auth_headers_for(Some(token)).await?;
        headers.insert(
            WORK_API_MAJOR_HEADER,
            HeaderValue::from_static(WORK_API_MAJOR),
        );
        Ok(headers)
    }

    async fn text_or_api(resp: Response) -> Result<String, ThinClientError> {
        let status = resp.status();
        let text = resp.text().await?;
        if !status.is_success() {
            return Err(ThinClientError::Api { status, body: text });
        }
        Ok(text)
    }

    async fn json_or_error(resp: Response) -> Result<Value, ThinClientError> {
        let text = Self::text_or_api(resp).await?;
        if text.trim().is_empty() {
            return Ok(Value::Null);
        }
        Ok(serde_json::from_str(&text)?)
    }

    async fn bounded_response_body(
        resp: &mut Response,
        max_bytes: usize,
    ) -> Result<Vec<u8>, ThinClientError> {
        if resp
            .content_length()
            .is_some_and(|length| length > max_bytes as u64)
        {
            return Err(ThinClientError::ResponseTooLarge { limit: max_bytes });
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = resp.chunk().await? {
            if chunk.len() > max_bytes.saturating_sub(bytes.len()) {
                return Err(ThinClientError::ResponseTooLarge { limit: max_bytes });
            }
            bytes.extend_from_slice(&chunk);
        }
        Ok(bytes)
    }

    fn callback_diagnostic(bytes: &[u8]) -> String {
        let mut body = String::from_utf8_lossy(bytes).into_owned();
        body.truncate(body.floor_char_boundary(CALLBACK_ERROR_BODY_LIMIT));
        body
    }

    /// Retain the received HTTP status even when its diagnostic is slow or incomplete.
    async fn bounded_api_error(
        mut resp: Response,
        deadline: tokio::time::Instant,
    ) -> ThinClientError {
        let status = resp.status();
        let deadline = deadline.min(tokio::time::Instant::now() + Duration::from_secs(1));
        let mut body = Vec::new();
        while body.len() < CALLBACK_ERROR_BODY_LIMIT {
            match tokio::time::timeout_at(deadline, resp.chunk()).await {
                Ok(Ok(Some(chunk))) => {
                    let length = chunk.len().min(CALLBACK_ERROR_BODY_LIMIT - body.len());
                    body.extend_from_slice(&chunk[..length]);
                }
                _ => break,
            }
        }
        ThinClientError::Api {
            status,
            body: Self::callback_diagnostic(&body),
        }
    }

    async fn typed_json_or_error<T: DeserializeOwned>(
        resp: Response,
    ) -> Result<T, ThinClientError> {
        let value = Self::json_or_error(resp).await?;
        serde_json::from_value(value).map_err(Into::into)
    }

    // ── Bearer-authenticated CRUD (admin routes, any path under API origin) ─

    /// `GET` with `Authorization: Bearer` and optional query pairs.
    pub async fn get_bearer_path_query_text(
        &self,
        token: &str,
        path: &str,
        query: &[(&str, String)],
    ) -> Result<String, ThinClientError> {
        let url = self.url(path)?;
        let mut req = self
            .http
            .get(url)
            .headers(self.auth_headers_for(Some(token)).await?);
        if !query.is_empty() {
            req = req.query(query);
        }
        let resp = req.send().await?;
        Self::text_or_api(resp).await
    }

    /// `GET` with `Authorization: Bearer` and optional query pairs, decoding JSON.
    pub async fn get_bearer_path_query_json<T: DeserializeOwned>(
        &self,
        token: &str,
        path: &str,
        query: &[(&str, String)],
    ) -> Result<T, ThinClientError> {
        let url = self.url(path)?;
        let mut req = self
            .http
            .get(url)
            .headers(self.auth_headers_for(Some(token)).await?);
        if !query.is_empty() {
            req = req.query(query);
        }
        let resp = req.send().await?;
        Self::typed_json_or_error(resp).await
    }

    /// `POST` JSON with bearer.
    pub async fn post_bearer_path_json_text(
        &self,
        token: &str,
        path: &str,
        body: &Value,
    ) -> Result<String, ThinClientError> {
        let url = self.url(path)?;
        let resp = self
            .http
            .post(url)
            .headers(self.auth_headers_for(Some(token)).await?)
            .header(header::CONTENT_TYPE, "application/json")
            .json(body)
            .send()
            .await?;
        Self::text_or_api(resp).await
    }

    pub async fn save_session_continuation(
        &self,
        token: &str,
        session_id: &str,
    ) -> Result<astra_turn_types::SessionCursorV1, ThinClientError> {
        self.post_bearer_path_empty_json(token, &paths::session_continuation_checkpoint(session_id))
            .await
    }

    /// `POST /sessions/{session_id}/context:compact`.
    ///
    /// Compaction is a single, idempotent action attempt. The caller owns the
    /// client action id and must decide how to present an unknown transport
    /// outcome; this method deliberately does not retry or issue a follow-up
    /// read that could race the canonical write.
    pub async fn compact_session(
        &self,
        token: &str,
        session_id: &str,
        body: &CompactSessionRequest,
    ) -> Result<CompactSessionResponse, ThinClientError> {
        let url = self.url(&paths::session_context_compact(session_id))?;
        let response = self
            .http
            .post(url)
            .timeout(Duration::from_secs(COMPACT_REQUEST_TIMEOUT_SECS))
            .headers(self.auth_headers_for(Some(token)).await?)
            .header(header::CONTENT_TYPE, "application/json")
            .json(body)
            .send()
            .await?;
        Self::typed_json_or_error(response).await
    }

    /// `POST` JSON with an optional bearer token.
    pub async fn post_path_json_text(
        &self,
        path: &str,
        body: &Value,
        bearer_override: Option<&str>,
    ) -> Result<String, ThinClientError> {
        let url = self.url(path)?;
        let resp = self
            .http
            .post(url)
            .headers(self.auth_headers_for(bearer_override).await?)
            .header(header::CONTENT_TYPE, "application/json")
            .json(body)
            .send()
            .await?;
        Self::text_or_api(resp).await
    }

    /// `PUT` with bearer, JSON body, returns response text.
    pub async fn put_bearer_path_json_text(
        &self,
        token: &str,
        path: &str,
        body: &Value,
    ) -> Result<String, ThinClientError> {
        let url = self.url(path)?;
        let resp = self
            .http
            .put(url)
            .headers(self.auth_headers_for(Some(token)).await?)
            .header(header::CONTENT_TYPE, "application/json")
            .json(body)
            .send()
            .await?;
        Self::text_or_api(resp).await
    }

    /// `POST` with bearer, empty body.
    pub async fn post_bearer_path_empty_text(
        &self,
        token: &str,
        path: &str,
    ) -> Result<String, ThinClientError> {
        let url = self.url(path)?;
        let resp = self
            .http
            .post(url)
            .headers(self.auth_headers_for(Some(token)).await?)
            .send()
            .await?;
        Self::text_or_api(resp).await
    }

    /// `POST` with bearer, empty body, decoding JSON.
    pub async fn post_bearer_path_empty_json<T: DeserializeOwned>(
        &self,
        token: &str,
        path: &str,
    ) -> Result<T, ThinClientError> {
        let url = self.url(path)?;
        let resp = self
            .http
            .post(url)
            .headers(self.auth_headers_for(Some(token)).await?)
            .send()
            .await?;
        Self::typed_json_or_error(resp).await
    }

    /// `DELETE` with bearer.
    pub async fn delete_bearer_path_text(
        &self,
        token: &str,
        path: &str,
    ) -> Result<String, ThinClientError> {
        let url = self.url(path)?;
        let resp = self
            .http
            .delete(url)
            .headers(self.auth_headers_for(Some(token)).await?)
            .send()
            .await?;
        Self::text_or_api(resp).await
    }

    // ── Public: health & auth (no bearer unless noted) ─────────────────────

    pub async fn get_health_text(&self) -> Result<String, ThinClientError> {
        let url = self.url(paths::HEALTH)?;
        let resp = self
            .http
            .get(url)
            .timeout(Duration::from_secs(HEALTH_REQUEST_TIMEOUT_SECS))
            .send()
            .await?;
        Self::text_or_api(resp).await
    }

    /// GET an absolute URL on another origin (e.g. Memoria `/health`). Uses the same HTTP client as API calls.
    pub async fn get_url(&self, url: &str) -> Result<Response, ThinClientError> {
        let u = Url::parse(url).map_err(|_| ThinClientError::InvalidBaseUrl(url.to_string()))?;
        Ok(self.http.get(u).send().await?)
    }

    pub async fn post_auth_register_json(&self, body: &Value) -> Result<String, ThinClientError> {
        let url = self.url(paths::AUTH_REGISTER)?;
        let resp = self
            .http
            .post(url)
            .header(header::CONTENT_TYPE, "application/json")
            .json(body)
            .send()
            .await?;
        Self::text_or_api(resp).await
    }

    pub async fn post_auth_login_json(&self, body: &Value) -> Result<String, ThinClientError> {
        let url = self.url(paths::AUTH_LOGIN)?;
        let resp = self
            .http
            .post(url)
            .header(header::CONTENT_TYPE, "application/json")
            .json(body)
            .send()
            .await?;
        Self::text_or_api(resp).await
    }

    pub async fn post_auth_memoria_json(&self, body: &Value) -> Result<String, ThinClientError> {
        let url = self.url(paths::AUTH_MEMORIA)?;
        let resp = self
            .http
            .post(url)
            .header(header::CONTENT_TYPE, "application/json")
            .json(body)
            .send()
            .await?;
        Self::text_or_api(resp).await
    }

    pub async fn get_auth_me_text(&self, token: &str) -> Result<String, ThinClientError> {
        let response = self
            .get_auth_me_text_timeout(token, authed_text_request_timeout())
            .await?;
        Self::text_or_api(response).await
    }

    pub async fn get_auth_methods(&self) -> Result<Value, ThinClientError> {
        let response = self
            .http
            .get(self.url(paths::AUTH_METHODS)?)
            .timeout(Duration::from_secs(10))
            .send()
            .await?;
        let text = Self::text_or_api(response).await?;
        Ok(serde_json::from_str(&text)?)
    }

    pub async fn get_auth_me_text_timeout(
        &self,
        token: &str,
        timeout: Duration,
    ) -> Result<Response, ThinClientError> {
        let url = self.url(paths::AUTH_ME)?;
        Ok(self
            .http
            .get(url)
            .headers(self.auth_headers_for(Some(token)).await?)
            .timeout(timeout)
            .send()
            .await?)
    }

    pub async fn post_auth_refresh_json(&self, body: &Value) -> Result<String, ThinClientError> {
        let url = self.url(paths::AUTH_REFRESH)?;
        let resp = self
            .http
            .post(url)
            .timeout(authed_text_request_timeout())
            .header(header::CONTENT_TYPE, "application/json")
            .json(body)
            .send()
            .await?;
        Self::text_or_api(resp).await
    }

    pub async fn post_auth_logout_json(&self, body: &Value) -> Result<String, ThinClientError> {
        let url = self.url(paths::AUTH_LOGOUT)?;
        let resp = self
            .http
            .post(url)
            .header(header::CONTENT_TYPE, "application/json")
            .json(body)
            .send()
            .await?;
        Self::text_or_api(resp).await
    }

    // ── Models ─────────────────────────────────────────────────────────────

    pub async fn get_models_response_timeout(
        &self,
        token: &str,
        timeout: Duration,
    ) -> Result<Response, ThinClientError> {
        self.get_models_page_response_timeout(
            token,
            timeout,
            None,
            astra_core::model_wire::purpose::ModelCatalogPurpose::Chat,
        )
        .await
    }

    /// Fetch one authoritative model-catalog page. The cursor is the complete
    /// `(provider, model_name, offering_id)` seek tuple; partial cursors are
    /// rejected by the server rather than silently changing pagination mode.
    pub async fn get_models_page_response_timeout(
        &self,
        token: &str,
        timeout: Duration,
        cursor: Option<(&str, &str, &str)>,
        purpose: astra_core::model_wire::purpose::ModelCatalogPurpose,
    ) -> Result<Response, ThinClientError> {
        let url = self.url(paths::MODELS)?;
        tracing::debug!(
            target: "astra_cli::http_proxy",
            url = %url,
            http_proxy_set = std::env::var("HTTP_PROXY").or_else(|_| std::env::var("http_proxy")).is_ok(),
            no_proxy_set = std::env::var("NO_PROXY").or_else(|_| std::env::var("no_proxy")).is_ok(),
            token_len = token.len(),
            "get_models_response_timeout: sending GET /models via self.http (proxy-aware client)"
        );
        let mut request = self
            .http
            .get(url.clone())
            .headers(self.model_catalog_headers(token).await?)
            .timeout(timeout)
            .query(&[("purpose", purpose.as_str())]);
        if let Some((provider, model_name, model_id)) = cursor {
            request = request.query(&[
                ("after_provider", provider),
                ("after_name", model_name),
                ("after_offering_id", model_id),
            ]);
        }
        let result = request.send().await;
        match &result {
            Ok(resp) => tracing::debug!(
                target: "astra_cli::http_proxy",
                url = %url,
                status = %resp.status(),
                "get_models_response_timeout: response received"
            ),
            Err(e) => tracing::warn!(
                target: "astra_cli::http_proxy",
                url = %url,
                error = %e,
                "get_models_response_timeout: request failed"
            ),
        }
        Ok(result?)
    }

    async fn model_catalog_headers(&self, token: &str) -> Result<HeaderMap, ThinClientError> {
        use astra_server_types::{
            GENESIS_REASONING_EFFORTS_FEATURE, MODEL_CATALOG_FEATURES_HEADER,
            MODEL_CATALOG_VERSION, MODEL_CATALOG_VERSION_HEADER,
        };
        let mut headers = self.auth_headers_for(Some(token)).await?;
        headers.insert(
            MODEL_CATALOG_VERSION_HEADER,
            HeaderValue::from_static(MODEL_CATALOG_VERSION),
        );
        headers.insert(
            MODEL_CATALOG_FEATURES_HEADER,
            HeaderValue::from_static(GENESIS_REASONING_EFFORTS_FEATURE),
        );
        Ok(headers)
    }

    pub async fn get_model_access_response_timeout(
        &self,
        token: &str,
        timeout: Duration,
    ) -> Result<Response, ThinClientError> {
        self.get_model_access_page_response_timeout(token, timeout, None)
            .await
    }

    pub async fn get_model_access_page_response_timeout(
        &self,
        token: &str,
        timeout: Duration,
        cursor: Option<(&str, &str, &str)>,
    ) -> Result<Response, ThinClientError> {
        let url = self.url(paths::MODEL_ACCESS)?;
        let mut request = self
            .http
            .get(url)
            .headers(self.model_catalog_headers(token).await?)
            .timeout(timeout);
        if let Some((provider, model_name, model_id)) = cursor {
            request = request.query(&[
                ("after_provider", provider),
                ("after_name", model_name),
                ("after_offering_id", model_id),
            ]);
        }
        Ok(request.send().await?)
    }

    pub async fn get_model_text(
        &self,
        token: &str,
        model_name: &str,
    ) -> Result<String, ThinClientError> {
        let url = self.url(&paths::model(model_name))?;
        let resp = self
            .http
            .get(url)
            .headers(self.auth_headers_for(Some(token)).await?)
            .send()
            .await?;
        Self::text_or_api(resp).await
    }

    // ── Sessions ───────────────────────────────────────────────────────────

    pub async fn post_sessions_json(
        &self,
        token: &str,
        body: &Value,
    ) -> Result<String, ThinClientError> {
        let url = self.url(paths::SESSIONS)?;
        let resp = self
            .http
            .post(url)
            .headers(self.auth_headers_for(Some(token)).await?)
            .json(body)
            .send()
            .await?;
        Self::text_or_api(resp).await
    }

    pub async fn get_sessions_query_text(
        &self,
        token: &str,
        query: &[(&str, String)],
    ) -> Result<String, ThinClientError> {
        let url = self.url(paths::SESSIONS)?;
        let resp = self
            .http
            .get(url)
            .headers(self.auth_headers_for(Some(token)).await?)
            .query(query)
            .send()
            .await?;
        Self::text_or_api(resp).await
    }

    pub async fn get_session_text(
        &self,
        token: &str,
        session_id: &str,
    ) -> Result<String, ThinClientError> {
        let url = self.url(&paths::session(session_id))?;
        let resp = self
            .http
            .get(url)
            .headers(self.auth_headers_for(Some(token)).await?)
            .send()
            .await?;
        Self::text_or_api(resp).await
    }

    pub async fn post_session_close_text(
        &self,
        token: &str,
        session_id: &str,
    ) -> Result<String, ThinClientError> {
        let url = self.url(&paths::session_close(session_id))?;
        let resp = self
            .http
            .post(url)
            .headers(self.auth_headers_for(Some(token)).await?)
            .send()
            .await?;
        Self::text_or_api(resp).await
    }

    pub async fn post_session_cancel_text(
        &self,
        token: &str,
        session_id: &str,
    ) -> Result<String, ThinClientError> {
        let url = self.url(&paths::session_cancel(session_id))?;
        let resp = self
            .http
            .post(url)
            .headers(self.auth_headers_for(Some(token)).await?)
            .send()
            .await?;
        Self::text_or_api(resp).await
    }

    /// Read the current session execution blocker without requesting cancellation.
    pub async fn get_session_execution_settlement_text(
        &self,
        token: &str,
        session_id: &str,
    ) -> Result<String, ThinClientError> {
        let url = self.url(&paths::session_cancel(session_id))?;
        let response = self
            .http
            .get(url)
            .headers(self.auth_headers_for(Some(token)).await?)
            .send()
            .await?;
        Self::text_or_api(response).await
    }

    /// Request cancellation and wait for the server's execution-settlement
    /// proof. A display status alone is not evidence that tools have stopped.
    /// Polling is bounded and never deletes history or forces a checkout unlock.
    pub async fn cancel_session_until_settled_text(
        &self,
        token: &str,
        session_id: &str,
        budget: Duration,
    ) -> Result<String, ThinClientError> {
        let deadline = tokio::time::Instant::now() + budget;
        let mut accepted = false;
        let mut poll_delay = Duration::from_millis(200);
        let mut reason = "execution shutdown is not yet confirmed".to_owned();
        loop {
            if tokio::time::Instant::now() >= deadline {
                return Err(ThinClientError::SessionCancellationPending {
                    session_id: session_id.to_owned(),
                    reason,
                });
            }
            let body = tokio::time::timeout_at(deadline, async {
                if accepted {
                    self.get_session_execution_settlement_text(token, session_id)
                        .await
                } else {
                    self.post_session_cancel_text(token, session_id).await
                }
            })
            .await
            .map_err(|_| ThinClientError::SessionCancellationPending {
                session_id: session_id.to_owned(),
                reason: reason.clone(),
            })?;
            let body = match body {
                Err(error) if error.cancellation_recovery().is_some() => {
                    accepted = false;
                    reason = "session execution changed during cancellation".into();
                    tokio::time::sleep_until(
                        deadline.min(tokio::time::Instant::now() + poll_delay),
                    )
                    .await;
                    poll_delay = (poll_delay * 2).min(Duration::from_secs(1));
                    continue;
                }
                result => result?,
            };
            let value: Value = serde_json::from_str(&body)?;
            if value.get("session_id").and_then(Value::as_str) != Some(session_id) {
                return Err(ThinClientError::InvalidSessionCancellationResponse(
                    "server did not confirm the requested session identity".into(),
                ));
            }
            match value.get("execution_settled").and_then(Value::as_bool) {
                Some(true) if accepted => {
                    // Commit the existing session transition once execution
                    // has stopped. A read-only projection is not durable state.
                    accepted = false;
                    continue;
                }
                Some(true) if value.get("status").and_then(Value::as_str) == Some("cancelled") => {
                    return Ok(body);
                }
                Some(false)
                    if value.get("status").and_then(Value::as_str)
                        == Some("cancellation_requested") =>
                {
                    accepted = true;
                }
                _ => {
                    return Err(ThinClientError::InvalidSessionCancellationResponse(
                        "server did not provide consistent execution-settlement evidence; upgrade or restart the Server".into(),
                    ));
                }
            }
            reason = match value.get("execution_blocker").and_then(Value::as_str) {
                Some("execution_slot" | "active_run") => "an execution is still stopping",
                Some("writer_or_reservation") => {
                    "a conversation write or turn admission is still in progress"
                }
                Some("binding_not_ready") => {
                    "the execution provider is switching or needs attention"
                }
                Some("unresolved_tool") => {
                    "a tool's external outcome is still unknown; the Session remains protected"
                }
                Some("owner_unavailable") => "the previous execution state could not be verified",
                _ => "execution shutdown is not yet confirmed",
            }
            .to_owned();
            if tokio::time::Instant::now() >= deadline {
                return Err(ThinClientError::SessionCancellationPending {
                    session_id: session_id.to_owned(),
                    reason,
                });
            }
            tokio::time::sleep_until(deadline.min(tokio::time::Instant::now() + poll_delay)).await;
            poll_delay = (poll_delay * 2).min(Duration::from_secs(1));
        }
    }

    pub async fn delete_session_text(
        &self,
        token: &str,
        session_id: &str,
    ) -> Result<String, ThinClientError> {
        let url = self.url(&paths::session(session_id))?;
        let resp = self
            .http
            .delete(url)
            .headers(self.auth_headers_for(Some(token)).await?)
            .send()
            .await?;
        Self::text_or_api(resp).await
    }

    pub async fn get_session_artifact_latest_text(
        &self,
        token: &str,
        session_id: &str,
        artifact_kind: &str,
    ) -> Result<String, ThinClientError> {
        let path = paths::session_artifact_latest(session_id, artifact_kind).ok_or_else(|| {
            ThinClientError::InvalidInput(format!("invalid artifact_kind: {artifact_kind}"))
        })?;
        let url = self.url(&path)?;
        let resp = self
            .http
            .get(url)
            .headers(self.auth_headers_for(Some(token)).await?)
            .send()
            .await?;
        Self::text_or_api(resp).await
    }

    // ── Skills ───────────────────────────────────────────────────────────────

    pub async fn get_skills_query_text(
        &self,
        token: &str,
        query: &[(&str, String)],
    ) -> Result<String, ThinClientError> {
        let url = self.url(paths::SKILLS)?;
        let resp = self
            .http
            .get(url)
            .headers(self.auth_headers_for(Some(token)).await?)
            .query(query)
            .timeout(authed_text_request_timeout())
            .send()
            .await?;
        Self::text_or_api(resp).await
    }

    pub async fn get_skill_query_text(
        &self,
        token: &str,
        skill_id: &str,
        query: &[(&str, String)],
    ) -> Result<String, ThinClientError> {
        let url = self.url(&paths::skill(skill_id))?;
        let resp = self
            .http
            .get(url)
            .headers(self.auth_headers_for(Some(token)).await?)
            .query(query)
            .timeout(authed_text_request_timeout())
            .send()
            .await?;
        Self::text_or_api(resp).await
    }

    pub async fn get_skills_status_query_text(
        &self,
        token: &str,
        query: &[(&str, String)],
    ) -> Result<String, ThinClientError> {
        let url = self.url(paths::SKILLS_STATUS)?;
        let resp = self
            .http
            .get(url)
            .headers(self.auth_headers_for(Some(token)).await?)
            .query(query)
            .send()
            .await?;
        Self::text_or_api(resp).await
    }

    // ── Memory proxy ───────────────────────────────────────────────────────

    pub async fn post_memory_store_json(
        &self,
        token: &str,
        body: &Value,
    ) -> Result<Response, ThinClientError> {
        let url = self.url(paths::MEMORY_STORE)?;
        Ok(self
            .http
            .post(url)
            .headers(self.auth_headers_for(Some(token)).await?)
            .json(body)
            .send()
            .await?)
    }

    pub async fn get_memory_list(
        &self,
        token: &str,
        limit: u32,
        memory_type: Option<&str>,
        cursor: Option<&str>,
    ) -> Result<MemoryListPage, ThinClientError> {
        let mut url = self.url(paths::MEMORY_LIST)?;
        url.query_pairs_mut()
            .append_pair("limit", &limit.to_string());
        if let Some(memory_type) = memory_type {
            url.query_pairs_mut()
                .append_pair("memory_type", memory_type);
        }
        if let Some(cursor) = cursor {
            url.query_pairs_mut().append_pair("cursor", cursor);
        }
        self.memory_rows(token, self.http.get(url)).await
    }

    pub async fn search_memories(
        &self,
        token: &str,
        body: &Value,
    ) -> Result<Vec<Value>, ThinClientError> {
        let url = self.url(paths::MEMORY_SEARCH)?;
        self.memory_rows(token, self.http.post(url).json(body))
            .await
    }

    pub async fn get_memory_detail(&self, token: &str, id: &str) -> Result<Value, ThinClientError> {
        let path = paths::memory_expand(id)
            .ok_or_else(|| ThinClientError::InvalidInput("Invalid memory ID".into()))?;
        self.memory_rows(token, self.http.get(self.url(&path)?))
            .await
    }

    async fn memory_rows<T: DeserializeOwned>(
        &self,
        token: &str,
        request: reqwest::RequestBuilder,
    ) -> Result<T, ThinClientError> {
        let mut response = request
            .headers(self.auth_headers_for(Some(token)).await?)
            .timeout(authed_text_request_timeout())
            .send()
            .await?;
        if response.status().is_success() && response.status() != reqwest::StatusCode::OK {
            return Err(ThinClientError::Api {
                status: response.status(),
                body: "Memory read did not complete.".into(),
            });
        }
        if !response.status().is_success() {
            return Err(Self::bounded_api_error(
                response,
                tokio::time::Instant::now() + Duration::from_secs(1),
            )
            .await);
        }
        let body = Self::bounded_response_body(
            &mut response,
            astra_server_types::MEMORY_LIST_MAX_RESPONSE_BYTES,
        )
        .await?;
        Ok(serde_json::from_slice(&body)?)
    }

    pub async fn post_memory_purge_json(
        &self,
        token: &str,
        body: &Value,
    ) -> Result<Response, ThinClientError> {
        let url = self.url(paths::MEMORY_PURGE)?;
        Ok(self
            .http
            .post(url)
            .headers(self.auth_headers_for(Some(token)).await?)
            .json(body)
            .send()
            .await?)
    }

    pub async fn post_memory_retrieve_json(
        &self,
        token: &str,
        body: &Value,
    ) -> Result<Response, ThinClientError> {
        let url = self.url(paths::MEMORY_RETRIEVE)?;
        Ok(self
            .http
            .post(url)
            .headers(self.auth_headers_for(Some(token)).await?)
            .json(body)
            .send()
            .await?)
    }
    // ── Context snapshots ──────────────────────────────────────────────────
    /// `POST /v1/chat/completions` — governed non-streaming model invocation.
    ///
    /// The typed request carries an Offering selection and causal scope, never
    /// provider credentials. The typed response keeps SDK consumers from
    /// duplicating response-shape parsing.
    pub async fn post_completions(
        &self,
        token: &str,
        request: &astra_server_types::CompletionRequest,
    ) -> Result<astra_server_types::CompletionResponse, ThinClientError> {
        let url = self.url(paths::COMPLETIONS)?;
        let resp = self
            .http
            .post(url)
            .headers(self.auth_headers_for(Some(token)).await?)
            .timeout(
                std::time::Duration::from_millis(request.timeout_ms)
                    .saturating_add(std::time::Duration::from_secs(5)),
            )
            .json(request)
            .send()
            .await?;
        Self::typed_json_or_error(resp).await
    }

    // ── Work ───────────────────────────────────────────────────────────────

    // Finite Work requests include admission, snapshots and cleanup. SSE
    // has its own progress deadline and must not inherit a total timeout.
    async fn work_request(
        &self,
        token: &str,
        method: reqwest::Method,
        url: Url,
    ) -> Result<reqwest::RequestBuilder, ThinClientError> {
        Ok(self
            .http
            .request(method, url)
            .headers(self.work_api_headers(token).await?)
            .timeout(authed_text_request_timeout()))
    }

    /// Atomically create one Work with a server-owned branch and conversation.
    pub async fn post_work(
        &self,
        token: &str,
        request: &WorkCreateRequestV1,
    ) -> Result<Value, ThinClientError> {
        let url = self.url(paths::WORKS)?;
        let response = self
            .work_request(token, reqwest::Method::POST, url)
            .await?
            .json(request)
            .send()
            .await?;
        Self::json_or_error(response).await
    }

    /// List the authenticated owner's Work catalog in stable creation order.
    /// This is the discovery path used by a fresh TUI session: it never
    /// resumes or attaches a Session, and choosing a row remains an explicit
    /// user action.
    pub async fn list_works(
        &self,
        token: &str,
        cursor: Option<&WorkCatalogCursorV1>,
        limit: u16,
    ) -> Result<WorkCatalogPageV1, ThinClientError> {
        if limit == 0 || limit > WorkCatalogPageV1::MAX_ENTRIES as u16 {
            return Err(ThinClientError::InvalidInput(
                "Work catalog limit must be between 1 and 50".into(),
            ));
        }
        let mut url = self.url(paths::WORKS)?;
        {
            let mut query = url.query_pairs_mut();
            query.append_pair("limit", &limit.to_string());
            if let Some(cursor) = cursor {
                if cursor.work_id.is_empty()
                    || cursor
                        .work_id
                        .bytes()
                        .any(|byte| byte.is_ascii_control() || byte.is_ascii_whitespace())
                {
                    return Err(ThinClientError::InvalidInput(
                        "invalid Work catalog cursor".into(),
                    ));
                }
                query.append_pair("before_created_at", &cursor.created_at);
                query.append_pair("before_work_id", &cursor.work_id);
            }
        }
        let response = self.work_request(token, reqwest::Method::GET, url).await?;
        let response = response.send().await?;
        let page: WorkCatalogPageV1 = Self::typed_json_or_error(response).await?;
        page.validate().map_err(|error| {
            ThinClientError::Json(<serde_json::Error as serde::de::Error>::custom(error))
        })?;
        Ok(page)
    }

    /// Read one bounded public Work observation.
    pub async fn get_work(&self, token: &str, work_id: &str) -> Result<Value, ThinClientError> {
        let path = paths::work(work_id)
            .ok_or_else(|| ThinClientError::InvalidInput("invalid work_id".into()))?;
        let response = self
            .work_request(token, reqwest::Method::GET, self.url(&path)?)
            .await?
            .send()
            .await?;
        Self::json_or_error(response).await
    }

    /// Read the branch's durable Run activity and its Work event head.
    pub async fn get_work_branch_activity(
        &self,
        token: &str,
        work_id: &str,
        branch_id: &str,
    ) -> Result<WorkBranchActivityResponseV1, ThinClientError> {
        let path = paths::work_branch_activity(work_id, branch_id)
            .ok_or_else(|| ThinClientError::InvalidInput("invalid Work branch identity".into()))?;
        let response = self
            .work_request(token, reqwest::Method::GET, self.url(&path)?)
            .await?
            .send()
            .await?;
        Self::typed_json_or_error(response).await
    }

    /// Read the authoritative provider and generation for one Work branch.
    /// The response is deliberately owner-scoped and contains no private
    /// Session identity, so it is safe to show in every client surface.
    pub async fn get_work_branch_execution(
        &self,
        token: &str,
        work_id: &str,
        branch_id: &str,
    ) -> Result<WorkExecutionViewV1, ThinClientError> {
        let path = paths::work_branch_execution(work_id, branch_id)
            .ok_or_else(|| ThinClientError::InvalidInput("invalid Work branch identity".into()))?;
        let response = self
            .work_request(token, reqwest::Method::GET, self.url(&path)?)
            .await?
            .send()
            .await?;
        let execution: WorkExecutionViewV1 = Self::typed_json_or_error(response).await?;
        if execution.work_id != work_id || execution.branch_id != branch_id {
            return Err(ThinClientError::Json(
                <serde_json::Error as serde::de::Error>::custom(
                    "Work execution identity disagrees with the requested branch",
                ),
            ));
        }
        Ok(execution)
    }

    /// Read the bounded owner-scoped Edge target directory for one Work
    /// branch. Target metadata is fetched only when a user explicitly asks
    /// to inspect or move execution, keeping ordinary Work status cheap.
    pub async fn get_work_branch_execution_targets(
        &self,
        token: &str,
        work_id: &str,
        branch_id: &str,
    ) -> Result<WorkExecutionTargetPageV1, ThinClientError> {
        let path = paths::work_branch_execution_targets(work_id, branch_id)
            .ok_or_else(|| ThinClientError::InvalidInput("invalid Work branch identity".into()))?;
        let response = self
            .work_request(token, reqwest::Method::GET, self.url(&path)?)
            .await?
            .send()
            .await?;
        let targets: WorkExecutionTargetPageV1 = Self::typed_json_or_error(response).await?;
        if targets.work_id != work_id || targets.branch_id != branch_id {
            return Err(ThinClientError::Json(
                <serde_json::Error as serde::de::Error>::custom(
                    "Work execution target identity disagrees with the requested branch",
                ),
            ));
        }
        Ok(targets)
    }

    /// Resolve one already-known session to the public Work branch that owns
    /// it. A session that is not Work-backed is a typed 404, never an empty or
    /// guessed binding.
    pub async fn get_work_session_binding(
        &self,
        token: &str,
        session_id: &str,
    ) -> Result<WorkSessionBindingResponseV1, ThinClientError> {
        let path = paths::work_session_binding(session_id)
            .ok_or_else(|| ThinClientError::InvalidInput("invalid session_id".into()))?;
        let response = self
            .work_request(token, reqwest::Method::GET, self.url(&path)?)
            .await?
            .send()
            .await?;
        Self::typed_json_or_error(response).await
    }

    /// Promote an existing active conversation into canonical Work. The
    /// server preserves the session identity and rejects promotion while a
    /// run owns the session, so clients never need a local binding authority.
    pub async fn post_work_session_binding(
        &self,
        token: &str,
        session_id: &str,
        request: &WorkCreateRequestV1,
    ) -> Result<Value, ThinClientError> {
        let path = paths::work_session_binding(session_id)
            .ok_or_else(|| ThinClientError::InvalidInput("invalid session_id".into()))?;
        let response = self
            .work_request(token, reqwest::Method::POST, self.url(&path)?)
            .await?
            .json(request)
            .send()
            .await?;
        Self::json_or_error(response).await
    }

    /// Read one bounded Task Graph page for a Work branch. Continuation calls
    /// must carry the exact graph revision returned by the first page so a
    /// client cannot splice pages from concurrent replans.
    pub async fn get_work_branch_task_graph_page(
        &self,
        token: &str,
        work_id: &str,
        branch_id: &str,
        graph_revision: Option<i64>,
        item_offset: u16,
        dependency_offset: u16,
    ) -> Result<WorkTaskGraphPageV2, ThinClientError> {
        if (item_offset > 0 || dependency_offset > 0) && graph_revision.is_none() {
            return Err(ThinClientError::InvalidInput(
                "Task Graph continuation requires graph_revision".into(),
            ));
        }
        if graph_revision.is_some_and(|revision| revision <= 0) {
            return Err(ThinClientError::InvalidInput(
                "invalid Task Graph revision".into(),
            ));
        }
        let path = paths::work_branch_task_graph(work_id, branch_id)
            .ok_or_else(|| ThinClientError::InvalidInput("invalid work_id or branch_id".into()))?;
        let mut query = Vec::with_capacity(3);
        if let Some(revision) = graph_revision {
            query.push(("graph_revision", revision.to_string()));
        }
        if item_offset > 0 {
            query.push(("item_offset", item_offset.to_string()));
        }
        if dependency_offset > 0 {
            query.push(("dependency_offset", dependency_offset.to_string()));
        }
        let response = self
            .work_request(token, reqwest::Method::GET, self.url(&path)?)
            .await?;
        let response = if query.is_empty() {
            response
        } else {
            response.query(&query)
        }
        .send()
        .await?;
        let page: WorkTaskGraphPageV2 = Self::typed_json_or_error(response).await?;
        page.validate().map_err(|reason| {
            ThinClientError::Json(<serde_json::Error as serde::de::Error>::custom(reason))
        })?;
        if page.basis.work_id != work_id || page.basis.branch_id != branch_id {
            return Err(ThinClientError::Json(
                <serde_json::Error as serde::de::Error>::custom(
                    "Task Graph identity disagrees with the requested Work or branch",
                ),
            ));
        }
        if graph_revision.is_some_and(|revision| revision != page.cursor.graph_revision)
            || page.cursor.item_offset != item_offset
            || page.cursor.dependency_offset != dependency_offset
        {
            return Err(ThinClientError::Json(
                <serde_json::Error as serde::de::Error>::custom(
                    "Task Graph response did not match the requested pinned cursor",
                ),
            ));
        }
        Ok(page)
    }

    /// Establish a durable attachment to the current Work branch head.
    pub async fn post_work_branch_attachment(
        &self,
        token: &str,
        work_id: &str,
        branch_id: &str,
        request: &WorkBranchAttachRequestV1,
    ) -> Result<Value, ThinClientError> {
        let path = paths::work_branch_attachments(work_id, branch_id)
            .ok_or_else(|| ThinClientError::InvalidInput("invalid work_id or branch_id".into()))?;
        let response = self
            .work_request(token, reqwest::Method::POST, self.url(&path)?)
            .await?
            .json(request)
            .send()
            .await?;
        Self::json_or_error(response).await
    }

    /// Submit one typed controller acquire/release/takeover operation.
    pub async fn post_work_branch_control_operation(
        &self,
        token: &str,
        work_id: &str,
        branch_id: &str,
        request: &WorkBranchControlOperationRequestV1,
    ) -> Result<Value, ThinClientError> {
        let path = paths::work_branch_control_operations(work_id, branch_id)
            .ok_or_else(|| ThinClientError::InvalidInput("invalid work_id or branch_id".into()))?;
        let response = self
            .work_request(token, reqwest::Method::POST, self.url(&path)?)
            .await?
            .json(request)
            .send()
            .await?;
        Self::json_or_error(response).await
    }

    /// Release one exact read-only attachment after any controller authority
    /// has been released through a control operation.
    pub async fn delete_work_branch_attachment(
        &self,
        token: &str,
        work_id: &str,
        branch_id: &str,
        attachment_id: &str,
    ) -> Result<(), ThinClientError> {
        let path =
            paths::work_branch_attachment(work_id, branch_id, attachment_id).ok_or_else(|| {
                ThinClientError::InvalidInput("invalid work_id, branch_id, or attachment_id".into())
            })?;
        let response = self
            .work_request(token, reqwest::Method::DELETE, self.url(&path)?)
            .await?
            .send()
            .await?;
        Self::text_or_api(response).await.map(|_| ())
    }

    /// Start one server-owned Work turn and return its SSE response. The caller
    /// may stream edge-tool callbacks while the response body remains open.
    pub async fn post_work_branch_turn(
        &self,
        token: &str,
        work_id: &str,
        branch_id: &str,
        request: &WorkTurnRequestV1,
    ) -> Result<Response, ThinClientError> {
        let path = paths::work_branch_turns(work_id, branch_id)
            .ok_or_else(|| ThinClientError::InvalidInput("invalid work_id or branch_id".into()))?;
        let mut headers = self.work_api_headers(token).await?;
        headers.insert(
            header::ACCEPT,
            HeaderValue::from_static("text/event-stream"),
        );
        let send = self
            .http_stream
            .post(self.url(&path)?)
            .headers(headers)
            .json(request)
            .send();
        let response = work_stream_progress(send).await??;
        if !response.status().is_success() {
            return Err(Self::bounded_api_error(
                response,
                tokio::time::Instant::now() + Duration::from_secs(1),
            )
            .await);
        }
        Ok(response)
    }

    // ── Reflect / decision trace ─────────────────────────────────────────────

    /// Read finite inspection JSON with a byte ceiling, including error bodies.
    /// Callers own the overall deadline when combining multiple reads.
    pub async fn get_authed_json_bounded<T: DeserializeOwned>(
        &self,
        token: &str,
        path_with_query: &str,
        max_bytes: usize,
    ) -> Result<T, ThinClientError> {
        let mut resp = self
            .http
            .get(self.url(path_with_query)?)
            .headers(self.auth_headers_for(Some(token)).await?)
            .timeout(authed_text_request_timeout())
            .send()
            .await?;
        let status = resp.status();
        let bytes = Self::bounded_response_body(&mut resp, max_bytes).await?;
        if !status.is_success() {
            return Err(ThinClientError::Api {
                status,
                body: String::from_utf8_lossy(&bytes).into_owned(),
            });
        }
        Ok(serde_json::from_slice(&bytes)?)
    }

    /// `path_with_query` is relative to origin, e.g. `chat/session/sid/reflect?topic=execution&facet=trace`.
    pub async fn get_authed_path_text(
        &self,
        token: &str,
        path_with_query: &str,
    ) -> Result<String, ThinClientError> {
        let url = self.url(path_with_query)?;
        // Bounded request timeout: this helper fetches finite text responses,
        // unlike chat turn SSE streams.
        let resp = self
            .http
            .get(url)
            .headers(self.auth_headers_for(Some(token)).await?)
            .timeout(authed_text_request_timeout())
            .send()
            .await?;
        Self::text_or_api(resp).await
    }

    // ── Chat turn (SSE) ─────────────────────────────────────────────────────

    /// Start one Server-owned developer loop and return its raw SSE response.
    ///
    /// The response remains raw because terminal clients execute typed edge
    /// callbacks while the same HTTP body is open. The Server, not the client,
    /// owns model rounds, continuation policy, and terminalization.
    pub async fn post_developer_loop(
        &self,
        token: &str,
        payload: &Value,
    ) -> Result<Response, ThinClientError> {
        self.post_developer_loop_with_payload(token, &mut || Ok(payload.clone()))
            .await
    }

    async fn post_developer_loop_with_payload<F>(
        &self,
        token: &str,
        payload_for_attempt: &mut F,
    ) -> Result<Response, ThinClientError>
    where
        F: FnMut() -> Result<Value, ThinClientError>,
    {
        let url = self.url(paths::CHAT_STREAM)?;
        tracing::debug!(
            target: "astra_cli::http_proxy",
            url = %url,
            "starting Server-owned developer loop"
        );
        let mut headers = self.auth_headers_for(Some(token)).await?;
        headers.insert(
            header::ACCEPT,
            HeaderValue::from_static("text/event-stream"),
        );
        // Credential preparation can wait for a refresh or owner lock. Check
        // the caller's admission guard and publish dispatch evidence only
        // after that wait, with no intervening await before sending. Once
        // sending begins, retain this same response for exact-run recovery.
        let payload = payload_for_attempt()?;
        let response = self
            .http_stream
            .post(url)
            .headers(headers)
            .json(&payload)
            .send()
            .await?;
        if response.status().is_success() {
            let actual = response
                .headers()
                .get(astra_server_types::AGENT_INTERACTION_API_MAJOR_HEADER)
                .and_then(|value| value.to_str().ok())
                .unwrap_or("missing");
            if actual != astra_server_types::AGENT_INTERACTION_API_MAJOR {
                return Err(ThinClientError::IncompatibleRuntime {
                    expected: astra_server_types::AGENT_INTERACTION_API_MAJOR.to_string(),
                    actual: actual.to_string(),
                });
            }
        }
        Ok(response)
    }

    /// Retry Server-owned loop admission only on 429 or proven connector failures.
    ///
    /// A lost response before headers can still belong to an admitted Run.
    /// Callers that interpret admission proofs must use the payload variant's
    /// attempt provenance; the final response alone cannot settle earlier I/O.
    pub async fn post_developer_loop_retry_429(
        &self,
        token: &str,
        payload: &Value,
        max_attempts: u32,
        quiet: bool,
    ) -> Result<Response, ThinClientError> {
        self.post_developer_loop_retry_429_with_payload(
            token,
            max_attempts,
            quiet,
            &mut false,
            || Ok(payload.clone()),
        )
        .await
    }

    /// Retry admission with a fresh payload at every physical attempt, after
    /// asynchronous credential preparation and immediately before dispatch.
    /// The factory may reject admission and record sticky dispatch evidence.
    /// Callers with an absolute execution deadline use this to publish a
    /// monotonically shrinking budget after 429 or transport waits.
    /// The caller owns live ambiguity evidence. Dispatch sets it before sending;
    /// a proven connector failure or rejection settles only this attempt. Success
    /// headers leave execution unknown until the caller observes a Run identity.
    /// Errors and a dropped deadline future retain evidence from any unsettled send.
    pub async fn post_developer_loop_retry_429_with_payload<F>(
        &self,
        token: &str,
        max_attempts: u32,
        quiet: bool,
        prior_dispatch_ambiguous: &mut bool,
        mut payload_for_attempt: F,
    ) -> Result<Response, ThinClientError>
    where
        F: FnMut() -> Result<Value, ThinClientError>,
    {
        let mut last_err: Option<ThinClientError> = None;
        for attempt in 0..max_attempts {
            let ambiguous_before_attempt = *prior_dispatch_ambiguous;
            let result = self
                .post_developer_loop_with_payload(token, &mut || {
                    let payload = payload_for_attempt()?;
                    *prior_dispatch_ambiguous = true;
                    Ok(payload)
                })
                .await;
            match result {
                Ok(resp) => {
                    if resp.status().as_u16() == 429 {
                        *prior_dispatch_ambiguous = ambiguous_before_attempt;
                    }
                    if resp.status().as_u16() == 429 && attempt + 1 < max_attempts {
                        let delay_secs =
                            parse_retry_after(resp.headers(), std::time::SystemTime::now())
                                .map(|seconds| seconds.min(120))
                                .unwrap_or(2u64 << attempt);
                        if !quiet {
                            tracing::warn!(
                                target: "astra.thin_client",
                                status = 429u16,
                                delay_secs,
                                attempt = attempt + 1,
                                max_attempts,
                                "developer loop admission rate limited, retrying"
                            );
                            eprintln!("  ⏳ Rate limited (429), retrying in {delay_secs}s…");
                        }
                        sleep_between_attempts(delay_secs).await;
                        continue;
                    }
                    return Ok(resp);
                }
                Err(e) => {
                    if matches!(&e, ThinClientError::Http(error) if error.is_connect()) {
                        *prior_dispatch_ambiguous = ambiguous_before_attempt;
                    }
                    // A non-idempotent start may already have committed. Only
                    // connector failure proves it is safe to start again.
                    if attempt + 1 < max_attempts
                        && matches!(&e, ThinClientError::Http(error) if error.is_connect())
                        && !*prior_dispatch_ambiguous
                    {
                        let delay_secs = 1u64 << attempt;
                        if !quiet {
                            tracing::warn!(
                                target: "astra.thin_client",
                                error = %e,
                                delay_secs,
                                attempt = attempt + 1,
                                max_attempts,
                                "developer loop admission transport error, retrying"
                            );
                            eprintln!("  ⏳ Transport error, retrying in {delay_secs}s… ({e})");
                        }
                        sleep_between_attempts(delay_secs).await;
                        last_err = Some(e);
                        continue;
                    }
                    return Err(e);
                }
            }
        }
        Err(last_err.unwrap_or_else(|| ThinClientError::SseParse("retry exhausted".into())))
    }

    /// `POST /chat/stream` — yields classified SSE events.
    pub fn chat_stream(
        &self,
        body: &ChatStreamRequest,
        bearer_override: Option<&str>,
    ) -> impl Stream<Item = Result<StreamEvent, ThinClientError>> + Send + '_ {
        let url = match self.url(paths::CHAT_STREAM) {
            Ok(u) => u,
            Err(e) => {
                return stream! {
                    yield Err(e);
                }
                .boxed();
            }
        };
        let req = self.http.post(url).json(body);
        let bearer_override = bearer_override.map(str::to_owned);
        let fut = async move {
            let req = req.headers(self.auth_headers_for(bearer_override.as_deref()).await?);
            let resp = req.send().await?;
            if !resp.status().is_success() {
                let status = resp.status();
                let text = resp.text().await.unwrap_or_default();
                return Err(ThinClientError::SseParse(format!("HTTP {status}: {text}")));
            }
            Ok(resp)
        };

        stream! {
            let resp = match fut.await {
                Ok(r) => r,
                Err(e) => {
                    yield Err(e);
                    return;
                }
            };
            let mut events = classified_sse_response(resp);
            while let Some(event) = events.next().await {
                yield event;
            }
        }
        .boxed()
    }

    /// `POST /v1/works/:work_id/branches/:branch_id/turns` — yields the same
    /// classified lifecycle events as ordinary chat streaming. Work callers
    /// consume this stream as a projection only; SessionInfo/RunBound events
    /// must never be applied to the caller's ordinary Session UI.
    pub fn work_branch_turn_stream<'a>(
        &'a self,
        token: &'a str,
        work_id: &'a str,
        branch_id: &'a str,
        request: &'a WorkTurnRequestV1,
    ) -> impl Stream<Item = Result<StreamEvent, ThinClientError>> + Send + 'a {
        async_stream::try_stream! {
            let response = self.post_work_branch_turn(token, work_id, branch_id, request).await?;
            let mut frames = sse_response_frames(response, None);
            let invalid = || ThinClientError::SseParse("Invalid or mismatched Work turn receipt".into());
            let Some(RunStreamFrame::Event(start)) = work_stream_progress(frames.next()).await?.transpose()? else {
                Err(invalid())?
            };
            let root = start["run_id"].as_str()
                .filter(|id| id.len() <= 64 && crate::paths::is_safe_path_segment(id))
                .ok_or_else(invalid)?.to_owned();
            if start["type"] != "work_turn_started" || start["schema_version"] != 2
                || start.as_object().is_none_or(|fields| fields.len() != 6)
                || start["work_id"] != work_id
                || start["branch_id"] != branch_id || !start["requires_turn_complete"].is_boolean()
            {
                Err(invalid())?;
            }
            yield crate::protocol::classify_stream_event(start)?;
            loop {
                let event = match work_stream_progress(frames.next()).await? {
                    Some(Ok(RunStreamFrame::Event(event))) => event,
                    Some(Ok(RunStreamFrame::End { .. })) => break,
                    Some(Err(error)) => Err(error)?,
                    None => Err(ThinClientError::SseParse("Work stream ended before [DONE]".into()))?,
                };
                match event["type"].as_str() {
                    Some("work_turn_started") => Err(invalid())?,
                    // Text events lose their producer ID during classification.
                    Some("text_delta" | "text_done" | "turn_complete")
                        if event.get("run_id").is_some_and(|id| id != &root) => continue,
                    _ => {}
                }
                // Do not promote provisional text when the final frame is damaged.
                validate_work_payload(&event)?;
                yield crate::protocol::classify_stream_event(event)?;
            }
        }
        .boxed()
    }

    pub async fn chat_stream_collect(
        &self,
        body: &ChatStreamRequest,
        bearer_override: Option<&str>,
    ) -> Result<Vec<StreamEvent>, ThinClientError> {
        let mut out = Vec::new();
        let mut stream = self.chat_stream(body, bearer_override);
        let mut s = Pin::new(&mut stream);
        while let Some(item) = s.next().await {
            out.push(item?);
        }
        Ok(out)
    }

    /// `POST /sessions` (typed body)
    pub async fn create_session(
        &self,
        bearer_override: Option<&str>,
        body: &SessionCreateRequest,
    ) -> Result<Value, ThinClientError> {
        let url = self.url(paths::SESSIONS)?;
        let resp = self
            .http
            .post(url)
            .headers(self.auth_headers_for(bearer_override).await?)
            .json(body)
            .timeout(std::time::Duration::from_secs(10))
            .send()
            .await?;
        Self::json_or_error(resp).await
    }

    pub async fn get_session(
        &self,
        bearer_override: Option<&str>,
        session_id: &str,
    ) -> Result<Value, ThinClientError> {
        let url = self.url(&paths::session(session_id))?;
        let resp = self
            .http
            .get(url)
            .headers(self.auth_headers_for(bearer_override).await?)
            .send()
            .await?;
        Self::json_or_error(resp).await
    }

    /// `GET /sessions/{session_id}/runs` — bounded durable run-tree snapshot.
    pub async fn get_session_run_tree(
        &self,
        bearer_override: Option<&str>,
        session_id: &str,
        limit: u32,
    ) -> Result<astra_server_types::SessionRunTreeSnapshot, ThinClientError> {
        let url = self.url(&paths::session_runs(session_id))?;
        let resp = self
            .http
            .get(url)
            .headers(self.auth_headers_for(bearer_override).await?)
            .query(&[("limit", limit)])
            .send()
            .await?;
        Self::typed_json_or_error(resp).await
    }

    /// Observe Run-tree invalidations. Use the snapshot endpoint for Run facts.
    pub async fn watch_session_run_admissions(
        &self,
        token: &str,
        session_id: &str,
        include_capacity: bool,
    ) -> Result<
        impl Stream<Item = Result<StreamEvent, ThinClientError>> + Send + 'static,
        ThinClientError,
    > {
        let url = self.url(&format!("{}/admissions", paths::session_runs(session_id)))?;
        let response = self
            .http_stream
            .get(url)
            .headers(self.auth_headers_for(Some(token)).await?)
            .query(&[("include_capacity", include_capacity)])
            .send()
            .await?;
        if !response.status().is_success() {
            return Err(ThinClientError::Api {
                status: response.status(),
                body: "Run observation stream unavailable".into(),
            });
        }
        Ok(sse_response_events(response, Some(2048)))
    }

    pub async fn get_run_activity(
        &self,
        token: &str,
        session_id: &str,
        run_id: &str,
        before: Option<i64>,
    ) -> Result<crate::protocol::RunActivityPage, ThinClientError> {
        let url = self.url(&paths::session_run_activity(session_id, run_id))?;
        let mut request = self
            .http
            .get(url)
            .headers(self.auth_headers_for(Some(token)).await?);
        if let Some(before) = before {
            request = request.query(&[("before_event_idx", before)]);
        }
        Self::typed_json_or_error(request.send().await?).await
    }

    /// Durable transcript projection with an explicit server-owned scope.
    pub async fn get_session_transcript(
        &self,
        bearer_override: Option<&str>,
        session_id: &str,
        scope: SessionTranscriptReadScope<'_>,
        before_seq: Option<i64>,
        limit: u32,
    ) -> Result<SessionTranscriptPage, ThinClientError> {
        let url = self.url(&paths::session_transcript(session_id))?;
        let mut query = vec![("limit", limit.to_string())];
        match scope {
            SessionTranscriptReadScope::Session => {}
            SessionTranscriptReadScope::RootConversation => {
                query.push(("scope", "root_conversation".to_string()));
            }
            SessionTranscriptReadScope::Run(run_id) => {
                query.push(("run_id", run_id.to_string()));
            }
        }
        if let Some(before_seq) = before_seq {
            query.push(("before_seq", before_seq.to_string()));
        }
        let resp = self
            .http
            .get(url)
            .headers(self.auth_headers_for(bearer_override).await?)
            .query(&query)
            .send()
            .await?;
        Self::typed_json_or_error(resp).await
    }

    pub async fn update_session(
        &self,
        bearer_override: Option<&str>,
        session_id: &str,
        body: &SessionUpdateRequest,
    ) -> Result<Value, ThinClientError> {
        let url = self.url(&paths::session(session_id))?;
        let resp = self
            .http
            .put(url)
            .headers(self.auth_headers_for(bearer_override).await?)
            .json(body)
            .send()
            .await?;
        Self::json_or_error(resp).await
    }

    pub async fn delete_session(
        &self,
        bearer_override: Option<&str>,
        session_id: &str,
    ) -> Result<Value, ThinClientError> {
        let url = self.url(&paths::session(session_id))?;
        let resp = self
            .http
            .delete(url)
            .headers(self.auth_headers_for(bearer_override).await?)
            .send()
            .await?;
        Self::json_or_error(resp).await
    }

    /// `GET /chat/runs/{run_id}` — durable run status/metadata.
    pub async fn get_run(
        &self,
        bearer_override: Option<&str>,
        run_id: &str,
    ) -> Result<Value, ThinClientError> {
        let url = self.url(&paths::chat_run(run_id))?;
        let resp = self
            .http
            .get(url)
            .headers(self.auth_headers_for(bearer_override).await?)
            .send()
            .await?;
        Self::json_or_error(resp).await
    }

    /// Request a model for the next available round; acceptance is not application.
    pub async fn request_run_model(
        &self,
        bearer_override: Option<&str>,
        run_id: &str,
        body: &astra_turn_types::RunModelRequest,
    ) -> Result<astra_turn_types::RunModelSelection, ThinClientError> {
        let url = self.url(&paths::chat_run_model(run_id))?;
        let resp = self
            .http
            .post(url)
            .headers(self.auth_headers_for(bearer_override).await?)
            .json(body)
            .send()
            .await?;
        Self::typed_json_or_error(resp).await
    }

    /// Reconcile one guidance receipt without replaying the Run stream.
    pub async fn get_run_user_intent(
        &self,
        bearer_override: Option<&str>,
        run_id: &str,
        expected_session_id: &str,
        intent_id: &str,
    ) -> Result<astra_turn_types::UserIntentStatus, ThinClientError> {
        let url = self.url(&paths::chat_run_user_intent(run_id, intent_id))?;
        let resp = self
            .http
            .get(url)
            .headers(self.auth_headers_for(bearer_override).await?)
            .query(&[("expected_session_id", expected_session_id)])
            .send()
            .await?;
        Self::typed_json_or_error(resp).await
    }

    /// Reconcile an uncertain model change without automatically resubmitting it.
    pub async fn get_run_model(
        &self,
        bearer_override: Option<&str>,
        run_id: &str,
        expected_session_id: &str,
    ) -> Result<astra_turn_types::RunModelSnapshot, ThinClientError> {
        let url = self.url(&paths::chat_run_model(run_id))?;
        let resp = self
            .http
            .get(url)
            .headers(self.auth_headers_for(bearer_override).await?)
            .query(&[("expected_session_id", expected_session_id)])
            .send()
            .await?;
        Self::typed_json_or_error(resp).await
    }

    /// Request a policy for the next model round; acceptance is not application.
    pub async fn request_run_permission_mode(
        &self,
        bearer_override: Option<&str>,
        run_id: &str,
        body: &astra_turn_types::RunPermissionModeRequest,
    ) -> Result<astra_turn_types::RunPermissionModeSelection, ThinClientError> {
        let url = self.url(&paths::chat_run_permission_mode(run_id))?;
        let resp = self
            .http
            .post(url)
            .headers(self.auth_headers_for(bearer_override).await?)
            .json(body)
            .send()
            .await?;
        Self::typed_json_or_error(resp).await
    }
    /// Read bounded requested/applied acknowledgements while a change is pending.
    pub async fn get_run_permission_mode(
        &self,
        bearer_override: Option<&str>,
        run_id: &str,
        expected_session_id: &str,
    ) -> Result<astra_turn_types::RunPermissionModeSnapshot, ThinClientError> {
        let url = self.url(&paths::chat_run_permission_mode(run_id))?;
        let resp = self
            .http
            .get(url)
            .headers(self.auth_headers_for(bearer_override).await?)
            .query(&[("expected_session_id", expected_session_id)])
            .send()
            .await?;
        Self::typed_json_or_error(resp).await
    }

    /// `POST /chat/runs/{run_id}/intents` — guide the active durable run.
    pub async fn submit_run_user_intent(
        &self,
        bearer_override: Option<&str>,
        run_id: &str,
        body: &RunUserIntentRequest,
    ) -> Result<RunUserIntentResponse, ThinClientError> {
        let url = self.url(&paths::chat_run_user_intents(run_id))?;
        let resp = self
            .http
            .post(url)
            .headers(self.auth_headers_for(bearer_override).await?)
            .json(body)
            .send()
            .await?;
        Self::typed_json_or_error(resp).await
    }

    /// Observe whether the exact run's execution has settled, without mutation.
    pub async fn get_run_execution_settlement(
        &self,
        bearer_override: Option<&str>,
        run_id: &str,
    ) -> Result<Value, ThinClientError> {
        let url = self.url(&paths::chat_run_cancel(run_id))?;
        let resp = self
            .http
            .get(url)
            .headers(self.auth_headers_for(bearer_override).await?)
            .send()
            .await?;
        Self::json_or_error(resp).await
    }

    /// Fence the action before admission. An admitted action uses exact Run cancellation.
    pub async fn stop_chat_action_before_admission(
        &self,
        action_id: &str,
        session_id: &str,
        token: &str,
    ) -> Result<astra_server_types::ChatActionStopResponse, ThinClientError> {
        if !paths::is_safe_path_segment(action_id) {
            return Err(ThinClientError::InvalidInput(
                "invalid chat action identifier".into(),
            ));
        }
        let url = self.url(&paths::chat_action(action_id))?;
        let mut response = self
            .http
            .delete(url)
            .query(&[("session_id", session_id)])
            .headers(Self::bearer_headers(token)?)
            .timeout(Duration::from_secs(35))
            .send()
            .await?;
        if !response.status().is_success() {
            return Err(Self::bounded_api_error(
                response,
                tokio::time::Instant::now() + Duration::from_secs(1),
            )
            .await);
        }
        let body = Self::bounded_response_body(&mut response, 4096).await?;
        Ok(serde_json::from_slice(&body)?)
    }

    /// `DELETE /chat/runs/{run_id}` — cancel a durable run.
    pub async fn cancel_run(
        &self,
        bearer_override: Option<&str>,
        run_id: &str,
    ) -> Result<Value, ThinClientError> {
        let url = self.url(&paths::chat_run(run_id))?;
        let resp = self
            .http
            .delete(url)
            .headers(self.auth_headers_for(bearer_override).await?)
            .send()
            .await?;
        Self::json_or_error(resp).await
    }

    /// `POST /chat/runs/{run_id}/pause` — pause a durable run.
    pub async fn pause_run(
        &self,
        bearer_override: Option<&str>,
        run_id: &str,
    ) -> Result<Value, ThinClientError> {
        let url = self.url(&paths::chat_run_pause(run_id))?;
        let resp = self
            .http
            .post(url)
            .headers(self.auth_headers_for(bearer_override).await?)
            .send()
            .await?;
        Self::json_or_error(resp).await
    }

    /// `POST /chat/runs/{run_id}/resume` — resume a paused durable run.
    pub async fn resume_run(
        &self,
        bearer_override: Option<&str>,
        run_id: &str,
    ) -> Result<Value, ThinClientError> {
        let url = self.url(&paths::chat_run_resume(run_id))?;
        let resp = self
            .http
            .post(url)
            .headers(self.auth_headers_for(bearer_override).await?)
            .send()
            .await?;
        Self::json_or_error(resp).await
    }

    /// `GET /runs` — list durable runs for the current user.
    pub async fn list_runs(
        &self,
        bearer_override: Option<&str>,
        limit: u32,
        after_updated_at: Option<&str>,
        after_run_id: Option<&str>,
    ) -> Result<Value, ThinClientError> {
        let url = self.url(paths::RUNS)?;
        let mut query = vec![("limit", limit.to_string())];
        if let Some(after_updated_at) = after_updated_at {
            query.push(("after_updated_at", after_updated_at.to_string()));
        }
        if let Some(after_run_id) = after_run_id {
            query.push(("after_run_id", after_run_id.to_string()));
        }
        let resp = self
            .http
            .get(url)
            .headers(self.auth_headers_for(bearer_override).await?)
            .query(&query)
            .send()
            .await?;
        Self::json_or_error(resp).await
    }

    /// `GET /chat/runs/{run_id}/stream` — yields classified lifecycle SSE events.
    pub fn stream_run(
        &self,
        run_id: &str,
        last_index: u32,
        bearer_override: Option<&str>,
    ) -> impl Stream<Item = Result<StreamEvent, ThinClientError>> + Send + '_ {
        self.stream_run_with_replay(run_id, last_index, bearer_override, false)
    }

    /// `GET /chat/runs/{run_id}/stream?replay_only=true` — read the durable
    /// run history and return without attaching to a live producer. This is
    /// for restoring a saved graph; interactive reconnects use [`Self::stream_run`].
    pub fn stream_run_replay(
        &self,
        run_id: &str,
        last_index: u32,
        bearer_override: Option<&str>,
    ) -> impl Stream<Item = Result<StreamEvent, ThinClientError>> + Send + '_ {
        self.stream_run_with_replay(run_id, last_index, bearer_override, true)
    }

    /// Observe the Run claimed by this action in its Session. Keep wire indexes
    /// even for presentation events this client does not interpret.
    pub fn observe_chat_action(
        &self,
        id: &str,
        action_session_id: &str,
        next_index: u32,
        token: &str,
    ) -> impl Stream<Item = Result<RunStreamFrame, ThinClientError>> + Send + '_ {
        self.observe_run_frames(id, Some(action_session_id), next_index, token)
    }

    /// Read durable events for one admitted Run without submitting input or claiming its executor.
    pub fn observe_run(
        &self,
        run_id: &str,
        next_index: u32,
        token: &str,
    ) -> impl Stream<Item = Result<RunStreamFrame, ThinClientError>> + Send + '_ {
        self.observe_run_frames(run_id, None, next_index, token)
    }

    fn observe_run_frames(
        &self,
        id: &str,
        action_session_id: Option<&str>,
        next_index: u32,
        token: &str,
    ) -> impl Stream<Item = Result<RunStreamFrame, ThinClientError>> + Send + '_ {
        let id = id.to_owned();
        let action_session_id = action_session_id.map(str::to_owned);
        let token = token.to_owned();
        stream! {
            let request = async {
                if !paths::is_safe_path_segment(&id) {
                    return Err(ThinClientError::InvalidInput("invalid Run observation identifier".into()));
                }
                let url = self.url(&paths::chat_run_stream(&id))?;
                let request = self.http_stream.get(url).query(&[("last_index", next_index)]);
                let request = match &action_session_id {
                    Some(session) => request.query(&[("action_session_id", session)]),
                    None => request,
                };
                let response = request
                    .headers(self.auth_headers_for(Some(&token)).await?)
                    .send().await?;
                if !response.status().is_success() {
                    return Err(Self::bounded_api_error(response, tokio::time::Instant::now() + Duration::from_secs(1)).await);
                }
                Ok(response)
            };
            let response = match request.await {
                Ok(response) => response,
                Err(error) => { yield Err(error); return; }
            };
            let bound = action_session_id.is_none() || response.headers().get(astra_server_types::CHAT_ACTION_HEADER)
                    .and_then(|value| value.to_str().ok()) == Some(id.as_str());
            // A canonical answer can be larger than a progress frame. Use
            // the existing Context batch limit plus the SSE envelope.
            let limit = astra_core::runtime_limits::MAX_CANONICAL_CONTEXT_BATCH_BYTES as usize + 1024;
            let mut events = Box::pin(sse_response_frames(response, Some(limit)));
            while let Some(frame) = events.next().await {
                if !bound && matches!(&frame, Ok(RunStreamFrame::Event(event))
                    if event["type"] != "error" || event["error_code"] == "chat_action_not_visible"
                ) {
                    yield Err(ThinClientError::SseParse("Server did not confirm the requested chat action".into()));
                    return;
                }
                yield frame;
            }
        }.boxed()
    }

    fn stream_run_with_replay(
        &self,
        run_id: &str,
        last_index: u32,
        bearer_override: Option<&str>,
        replay_only: bool,
    ) -> impl Stream<Item = Result<StreamEvent, ThinClientError>> + Send + '_ {
        let url = match self.url(&paths::chat_run_stream(run_id)) {
            Ok(u) => u,
            Err(e) => {
                return stream! {
                    yield Err(e);
                }
                .boxed();
            }
        };
        let mut query = vec![("last_index", last_index.to_string())];
        if replay_only {
            query.push(("replay_only", "true".to_string()));
        }
        let req = self.http.get(url).query(&query);
        let bearer_override = bearer_override.map(str::to_owned);
        let fut = async move {
            let req = req.headers(self.auth_headers_for(bearer_override.as_deref()).await?);
            let resp = req.send().await?;
            if !resp.status().is_success() {
                let status = resp.status();
                let text = resp.text().await.unwrap_or_default();
                return Err(ThinClientError::SseParse(format!("HTTP {status}: {text}")));
            }
            Ok(resp)
        };

        stream! {
            let resp = match fut.await {
                Ok(r) => r,
                Err(e) => {
                    yield Err(e);
                    return;
                }
            };
            let mut events = sse_response_events(resp, None);
            while let Some(event) = events.next().await {
                yield event;
            }
        }
        .boxed()
    }

    pub async fn stream_run_collect(
        &self,
        run_id: &str,
        last_index: u32,
        bearer_override: Option<&str>,
    ) -> Result<Vec<StreamEvent>, ThinClientError> {
        let mut out = Vec::new();
        let mut stream = self.stream_run(run_id, last_index, bearer_override);
        let mut s = Pin::new(&mut stream);
        while let Some(item) = s.next().await {
            out.push(item?);
        }
        Ok(out)
    }

    pub async fn stream_run_replay_collect(
        &self,
        run_id: &str,
        last_index: u32,
        bearer_override: Option<&str>,
    ) -> Result<Vec<StreamEvent>, ThinClientError> {
        let mut out = Vec::new();
        let mut stream = self.stream_run_replay(run_id, last_index, bearer_override);
        let mut stream = Pin::new(&mut stream);
        while let Some(item) = stream.next().await {
            out.push(item?);
        }
        Ok(out)
    }

    /// `POST /chat/runs/{run_id}/delegate` — dispatch a delegated sub-run plan.
    pub async fn delegate_run(
        &self,
        bearer_override: Option<&str>,
        run_id: &str,
        body: &Value,
    ) -> Result<Value, ThinClientError> {
        let url = self.url(&paths::chat_run_delegate(run_id))?;
        let resp = self
            .http
            .post(url)
            .headers(self.auth_headers_for(bearer_override).await?)
            .json(body)
            .send()
            .await?;
        Self::json_or_error(resp).await
    }

    /// `GET /chat/runs/{run_id}/delegations` — list delegated child run IDs.
    pub async fn list_run_delegations(
        &self,
        bearer_override: Option<&str>,
        run_id: &str,
    ) -> Result<Value, ThinClientError> {
        let url = self.url(&paths::chat_run_delegations(run_id))?;
        let resp = self
            .http
            .get(url)
            .headers(self.auth_headers_for(bearer_override).await?)
            .send()
            .await?;
        Self::json_or_error(resp).await
    }

    /// `POST /chat/runs/{run_id}/delegations/pause` — pause delegated child runs.
    pub async fn pause_run_delegations(
        &self,
        bearer_override: Option<&str>,
        run_id: &str,
        expected_session_id: &str,
    ) -> Result<Value, ThinClientError> {
        let url = self.url(&paths::chat_run_delegations_pause(run_id))?;
        let resp = self
            .http
            .post(url)
            .headers(self.auth_headers_for(bearer_override).await?)
            .json(&serde_json::json!({"expected_session_id": expected_session_id}))
            .send()
            .await?;
        Self::json_or_error(resp).await
    }

    /// `POST /chat/runs/{run_id}/delegations/resume` — resume delegated child runs.
    pub async fn resume_run_delegations(
        &self,
        bearer_override: Option<&str>,
        run_id: &str,
        expected_session_id: &str,
    ) -> Result<Value, ThinClientError> {
        let url = self.url(&paths::chat_run_delegations_resume(run_id))?;
        let resp = self
            .http
            .post(url)
            .headers(self.auth_headers_for(bearer_override).await?)
            .json(&serde_json::json!({"expected_session_id": expected_session_id}))
            .send()
            .await?;
        Self::json_or_error(resp).await
    }

    /// `POST /events` — create or replay an idempotent automation event.
    pub async fn post_event_json(
        &self,
        bearer_override: Option<&str>,
        body: &Value,
    ) -> Result<Value, ThinClientError> {
        let url = self.url(paths::EVENTS)?;
        let resp = self
            .http
            .post(url)
            .headers(self.auth_headers_for(bearer_override).await?)
            .json(body)
            .timeout(std::time::Duration::from_secs(10))
            .send()
            .await?;
        Self::json_or_error(resp).await
    }

    /// `POST /sync/outbox/events` — ingest one bounded durable sync batch.
    pub async fn post_sync_outbox_events_json(
        &self,
        bearer_override: Option<&str>,
        batch: &SyncOutboxEventBatch,
    ) -> Result<SyncOutboxBatchResponse, ThinClientError> {
        let body = serde_json::to_value(batch).map_err(|error| {
            ThinClientError::InvalidInput(format!("failed to encode sync-outbox batch: {error}"))
        })?;
        self.post_signed_sync_outbox_request(bearer_override, paths::SYNC_OUTBOX_EVENTS, body)
            .await
    }

    /// Reconcile a bounded set of record IDs with one read-only batch request.
    pub async fn reconcile_sync_outbox_events_json(
        &self,
        bearer_override: Option<&str>,
        request: &SyncOutboxReconcileRequest,
    ) -> Result<SyncOutboxBatchResponse, ThinClientError> {
        let body = serde_json::to_value(request).map_err(|error| {
            ThinClientError::InvalidInput(format!(
                "failed to encode sync-outbox reconciliation: {error}"
            ))
        })?;
        self.post_signed_sync_outbox_request(
            bearer_override,
            paths::SYNC_OUTBOX_EVENTS_RECONCILE,
            body,
        )
        .await
    }

    async fn post_signed_sync_outbox_request(
        &self,
        bearer_override: Option<&str>,
        path: &str,
        body: Value,
    ) -> Result<SyncOutboxBatchResponse, ThinClientError> {
        let url = self.url(path)?;
        let mut headers = self.auth_headers_for(bearer_override).await?;
        if let Some(token) = headers
            .get(header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.strip_prefix("Bearer "))
        {
            let signature = sync_outbox_request_signature(token, &body);
            let header = HeaderValue::from_str(&signature).map_err(|error| {
                ThinClientError::InvalidInput(format!(
                    "failed to encode sync-outbox signature header: {error}"
                ))
            })?;
            headers.insert(SYNC_OUTBOX_SIGNATURE_HEADER, header);
        }
        let resp = self
            .http
            .post(url)
            .headers(headers)
            .json(&body)
            .timeout(std::time::Duration::from_secs(10))
            .send()
            .await?;
        let status = resp.status();
        if status == reqwest::StatusCode::TOO_MANY_REQUESTS
            || (status.is_server_error() && resp.headers().contains_key(header::RETRY_AFTER))
        {
            let retry_after_seconds =
                parse_retry_after(resp.headers(), std::time::SystemTime::now());
            let body = resp.text().await?;
            return Err(ThinClientError::SyncOutboxBackpressure {
                status,
                body,
                retry_after_seconds,
            });
        }
        Self::typed_json_or_error(resp).await
    }

    /// Read back one authoritative event for delivery reconciliation.
    pub async fn get_event_json(
        &self,
        bearer_override: Option<&str>,
        event_id: &str,
    ) -> Result<Value, ThinClientError> {
        let url = self.url(&paths::event(event_id))?;
        let resp = self
            .http
            .get(url)
            .headers(self.auth_headers_for(bearer_override).await?)
            .timeout(std::time::Duration::from_secs(10))
            .send()
            .await?;
        Self::json_or_error(resp).await
    }

    pub async fn post_tool_result(
        &self,
        bearer_override: Option<&str>,
        edge_executor_id: Option<&str>,
        body: &ToolResultRequest,
        delivery: ToolResultDelivery<'_>,
    ) -> Result<Value, ThinClientError> {
        self.post_tool_result_with_policy(
            bearer_override,
            edge_executor_id,
            body,
            CONTROL_CALLBACK_TIMEOUT,
            Duration::from_secs(5),
            delivery,
        )
        .await
    }

    async fn post_tool_result_with_policy(
        &self,
        bearer_override: Option<&str>,
        edge_executor_id: Option<&str>,
        body: &ToolResultRequest,
        attempt_timeout: Duration,
        retry_base: Duration,
        delivery: ToolResultDelivery<'_>,
    ) -> Result<Value, ThinClientError> {
        let url = self.url(paths::TOOLS_RESULT)?;
        let deadline = tokio::time::Instant::now() + delivery.budget;
        let mut attempt = 0_u32;
        let mut previous_error = None;
        loop {
            let is_retry = attempt > 0 || delivery.previous_attempt;
            if is_retry && delivery.cancel.is_some_and(|cancel| cancel.is_cancelled()) {
                return Err(previous_error
                    .take()
                    .unwrap_or(ThinClientError::CallbackRetryCancelled));
            }
            if !(delivery.owner_current)() {
                return Err(ThinClientError::callback_owner_unconfirmed(
                    previous_error.take(),
                ));
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Err(previous_error
                    .take()
                    .unwrap_or(ThinClientError::CallbackDeadlineExpired));
            }
            // Credential acquisition is part of the same delivery budget.
            // Providers own settlement of any credential rotation they start.
            let headers = tokio::time::timeout_at(deadline, self.auth_headers_for(bearer_override));
            let headers = if is_retry && let Some(cancel) = delivery.cancel {
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return Err(previous_error
                        .take()
                        .unwrap_or(ThinClientError::CallbackRetryCancelled)),
                    result = headers => result,
                }
            } else {
                headers.await
            };
            let headers = match headers {
                Ok(Ok(headers)) => headers,
                Ok(Err(auth)) => {
                    return Err(match previous_error.take() {
                        Some(previous) => ThinClientError::CallbackRetryAuthFailed {
                            previous: Box::new(previous),
                            auth: Box::new(auth),
                        },
                        None => auth,
                    });
                }
                Err(_) => {
                    return Err(previous_error
                        .take()
                        .unwrap_or(ThinClientError::CallbackDeadlineExpired));
                }
            };
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Err(previous_error
                    .take()
                    .unwrap_or(ThinClientError::CallbackDeadlineExpired));
            }
            let mut req = self.http.post(url.clone()).headers(headers).json(body);
            if let Some(id) = edge_executor_id
                && let Ok(v) = HeaderValue::from_str(id)
            {
                req = req.header(ASTRA_EDGE_ID_HEADER, v);
            }
            if !(delivery.owner_current)() {
                return Err(ThinClientError::callback_owner_unconfirmed(
                    previous_error.take(),
                ));
            }
            if is_retry && delivery.cancel.is_some_and(|cancel| cancel.is_cancelled()) {
                return Err(previous_error
                    .take()
                    .unwrap_or(ThinClientError::CallbackRetryCancelled));
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Err(previous_error
                    .take()
                    .unwrap_or(ThinClientError::CallbackDeadlineExpired));
            }
            let response = req.timeout(attempt_timeout.min(remaining)).send().await;
            let (error, retry_after) = match response {
                Ok(resp) => {
                    let status = resp.status();
                    if status.is_success() {
                        return Ok(Value::Null);
                    }
                    let retry_after =
                        parse_retry_after(resp.headers(), std::time::SystemTime::now());
                    let error = Self::bounded_api_error(resp, deadline).await;
                    if !matches!(status.as_u16(), 408 | 429 | 500 | 502 | 503 | 504) {
                        return Err(error);
                    }
                    (error, retry_after)
                }
                Err(error) => {
                    let error = ThinClientError::from(error);
                    if !error.is_transport() {
                        return Err(error);
                    }
                    (error, None)
                }
            };

            let delay = tool_result_retry_delay(body, attempt, retry_base)
                .max(Duration::from_secs(retry_after.unwrap_or(0)));
            if delivery.cancel.is_some_and(|cancel| cancel.is_cancelled()) {
                return Err(error);
            }
            if delay >= deadline.saturating_duration_since(tokio::time::Instant::now()) {
                return Err(error);
            }
            let http_status = match &error {
                ThinClientError::Api { status, .. } => Some(status.as_u16()),
                _ => None,
            };
            tracing::warn!(request_id = %body.request_id, attempt, ?delay, ?http_status, "retrying tool-result delivery");
            previous_error = Some(error);
            if let Some(cancel) = delivery.cancel {
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return Err(previous_error.take().expect("a retry follows a failed attempt")),
                    _ = tokio::time::sleep(delay) => {},
                }
            } else {
                tokio::time::sleep(delay).await;
            }
            attempt = attempt.saturating_add(1);
        }
    }

    pub async fn post_approval(
        &self,
        bearer_override: Option<&str>,
        body: &ApprovalRespondRequest,
    ) -> Result<Value, ThinClientError> {
        self.post_approval_with_headers(body, || self.auth_headers_for(bearer_override))
            .await
    }

    /// Resolve the admitted caller's headers for every send, including receipt replay.
    pub async fn post_approval_with_headers(
        &self,
        body: &ApprovalRespondRequest,
        headers: impl InteractionHeaders,
    ) -> Result<Value, ThinClientError> {
        self.post_interaction_response(
            headers,
            paths::APPROVAL_RESPOND,
            &body.request_id,
            body,
            InteractionReceipt::Json,
            CONTROL_CALLBACK_TIMEOUT,
        )
        .await
    }

    /// Submit a response to a durable `ask_user` interaction.
    pub async fn post_user_prompt_response(
        &self,
        bearer_override: Option<&str>,
        body: &UserPromptRespondRequest,
    ) -> Result<Value, ThinClientError> {
        self.post_interaction_response(
            || self.auth_headers_for(bearer_override),
            paths::USER_PROMPT_RESPOND,
            &body.request_id,
            body,
            InteractionReceipt::Status,
            CONTROL_CALLBACK_TIMEOUT,
        )
        .await
    }

    async fn post_interaction_response(
        &self,
        mut resolve_headers: impl InteractionHeaders,
        path: &str,
        request_id: &str,
        body: &impl serde::Serialize,
        receipt: InteractionReceipt,
        timeout: Duration,
    ) -> Result<Value, ThinClientError> {
        let url = self.url(path)?;
        let mut replay_after_conflict = false;
        for attempt in 1..=CONTROL_CALLBACK_ATTEMPTS {
            // A gateway may replace a committed POST's receipt. Likewise a rejected
            // replay cannot settle an earlier POST whose headers were lost.
            let delivery_error = |error, status| {
                if let InteractionReceipt::Native(end) = receipt
                    && (matches!(
                        status,
                        Some(
                            reqwest::StatusCode::BAD_GATEWAY | reqwest::StatusCode::GATEWAY_TIMEOUT
                        )
                    ) || (attempt > 1
                        && !replay_after_conflict
                        && tokio::time::Instant::now() < end))
                {
                    ThinClientError::UnconfirmedInteractionAnswer(Box::new(error))
                } else {
                    error
                }
            };
            let now = tokio::time::Instant::now();
            let deadline = match receipt {
                InteractionReceipt::Native(end) => end.min(now + timeout),
                _ => now + timeout,
            };
            let headers = if now < deadline {
                tokio::time::timeout_at(deadline, resolve_headers.headers())
                    .await
                    .unwrap_or(Err(ThinClientError::CallbackDeadlineExpired))
            } else {
                Err(ThinClientError::CallbackDeadlineExpired)
            };
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            let headers = match headers {
                Ok(headers) if !remaining.is_zero() => headers,
                _ if replay_after_conflict => {
                    return Err(Self::unconfirmed_interaction_conflict(
                        "Replay could not obtain credentials before sending",
                    ));
                }
                Err(error) => return Err(delivery_error(error, None)),
                Ok(_) => {
                    return Err(delivery_error(
                        ThinClientError::CallbackDeadlineExpired,
                        None,
                    ));
                }
            };
            let response = self
                .http
                .post(url.clone())
                .headers(headers)
                .json(body)
                .timeout(remaining)
                .send()
                .await;
            let status = response.as_ref().ok().map(Response::status);
            let close_delimited = response.as_ref().is_ok_and(|r| {
                (r.status() == reqwest::StatusCode::CONFLICT
                    || matches!(receipt, InteractionReceipt::Json))
                    && matches!(
                        r.version(),
                        reqwest::Version::HTTP_10 | reqwest::Version::HTTP_11
                    )
                    && !r.headers().contains_key(header::CONTENT_LENGTH)
                    && !r.headers().contains_key(header::TRANSFER_ENCODING)
            });
            let result = match response {
                Ok(response) => {
                    Self::interaction_receipt(response, receipt, deadline, close_delimited).await
                }
                Err(_) if replay_after_conflict => {
                    return Err(Self::unconfirmed_interaction_conflict(
                        "Replay ended before receiving response headers",
                    ));
                }
                Err(error) => Err(error.into()),
            };
            let conflict = status == Some(reqwest::StatusCode::CONFLICT);
            let interrupted = match &result {
                Err(ThinClientError::Http(error)) => {
                    error.is_connect()
                        || error.is_timeout()
                        || error.is_request()
                        || error.is_body()
                        || error.is_decode()
                }
                Err(ThinClientError::Json(error)) => close_delimited && error.is_eof(),
                Err(ThinClientError::CallbackDeadlineExpired) => true,
                _ => false,
            };
            if interrupted && attempt < CONTROL_CALLBACK_ATTEMPTS {
                replay_after_conflict = conflict;
                tracing::debug!(
                    path,
                    request_id,
                    attempt,
                    http_status = status.map(|value| value.as_u16()),
                    "retrying interrupted interaction response"
                );
                continue;
            }
            return match &result {
                _ if conflict && interrupted => Err(Self::unconfirmed_interaction_conflict(
                    "Conflict receipt interrupted",
                )),
                Err(ThinClientError::ResponseTooLarge { limit }) if conflict => {
                    Err(Self::unconfirmed_interaction_conflict(&format!(
                        "Conflict receipt exceeded the {limit} byte limit"
                    )))
                }
                _ => result,
            }
            .map_err(|error| delivery_error(error, status));
        }
        unreachable!("the last attempt returns its result")
    }

    fn unconfirmed_interaction_conflict(reason: &str) -> ThinClientError {
        ThinClientError::Api {
            status: reqwest::StatusCode::CONFLICT,
            body: format!("{reason}. The outcome is unconfirmed."),
        }
    }

    async fn interaction_receipt(
        mut response: Response,
        receipt: InteractionReceipt,
        deadline: tokio::time::Instant,
        close_delimited: bool,
    ) -> Result<Value, ThinClientError> {
        let status = response.status();
        if status.is_success() && !matches!(receipt, InteractionReceipt::Json) {
            return Ok(Value::Null);
        }
        if !status.is_success() && status != reqwest::StatusCode::CONFLICT {
            if matches!(receipt, InteractionReceipt::Native(_)) {
                return Err(ThinClientError::Api {
                    status,
                    body: String::new(),
                });
            }
            return Err(Self::bounded_api_error(response, deadline).await);
        }
        // In HTTP/1 a clean close can end either a complete JSON document or a prefix.
        let bytes = tokio::time::timeout_at(
            deadline,
            Self::bounded_response_body(&mut response, CALLBACK_ERROR_BODY_LIMIT),
        )
        .await
        .map_err(|_| ThinClientError::CallbackDeadlineExpired)??;
        let content = bytes.trim_ascii_start();
        if !status.is_success() {
            if close_delimited
                && (content.is_empty()
                    || content.starts_with(b"{")
                    || response
                        .headers()
                        .get(header::CONTENT_TYPE)
                        .and_then(|value| value.to_str().ok())
                        .and_then(|value| value.split(';').next())
                        .is_some_and(|mime| mime.trim().eq_ignore_ascii_case("application/json")))
                && let Err(error) = serde_json::from_slice::<serde::de::IgnoredAny>(&bytes)
                && error.is_eof()
            {
                return Err(error.into());
            }
            return Err(ThinClientError::Api {
                status,
                body: Self::callback_diagnostic(&bytes),
            });
        }
        if content.is_empty() && !(close_delimited && status == reqwest::StatusCode::OK) {
            return Ok(Value::Null);
        }
        Ok(serde_json::from_slice(&bytes)?)
    }

    /// Register and await a native question through its canonical invocation.
    /// The timeout is the admitted remaining stage budget, not a short callback
    /// ACK timeout. Retrying a submitted question belongs to its durable owner.
    pub async fn post_tool_interaction_request(
        &self,
        bearer_override: Option<&str>,
        edge_transport_id: &str,
        body: &ToolInteractionRequest,
        timeout: Duration,
        required_events: tokio::sync::mpsc::Sender<Value>,
    ) -> Result<astra_turn_types::ProviderInteractionResponse, ThinClientError> {
        let deadline = tokio::time::Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| {
                ThinClientError::InvalidInput("interaction deadline is outside clock range".into())
            })?;
        let response = tokio::time::timeout_at(deadline, async {
            self.http
                .post(self.url(paths::TOOL_INTERACTION_REQUEST)?)
                .headers(self.auth_headers_for(bearer_override).await?)
                .header(ASTRA_EDGE_ID_HEADER, edge_transport_id)
                .timeout(deadline.saturating_duration_since(tokio::time::Instant::now()))
                .json(body)
                .send()
                .await
                .map_err(ThinClientError::from)
        })
        .await
        .map_err(|_| ThinClientError::AdmissionDeadlineExpired)??;
        if !response.status().is_success() {
            return Err(Self::bounded_api_error(response, deadline).await);
        }
        let receive = async {
            let mut events = sse_response_events(response, Some(256 * 1024));
            let mut required_index = None;
            while let Some(event) = events.next().await {
                let event = event?;
                let (event_type, raw) = match event {
                    StreamEvent::Other { event_type, raw } => (event_type, raw),
                    StreamEvent::Error { raw, .. } => {
                        let status = raw
                            .get("status")
                            .and_then(Value::as_u64)
                            .and_then(|status| u16::try_from(status).ok())
                            .and_then(|status| reqwest::StatusCode::from_u16(status).ok())
                            .filter(|status| status.is_client_error() || status.is_server_error())
                            .unwrap_or(reqwest::StatusCode::CONFLICT);
                        return Err(ThinClientError::Api {
                            status,
                            body: "native interaction request rejected".into(),
                        });
                    }
                    _ => {
                        return Err(ThinClientError::InvalidProviderInteractionResponse(
                            "unexpected interaction stream event".into(),
                        ));
                    }
                };
                match event_type.as_str() {
                    "provider_interaction_required" => {
                        let identity: astra_turn_types::ToolInvocationIdentity =
                            serde_json::from_value(
                                raw.pointer("/tool_invocation_origin/identity")
                                    .cloned()
                                    .ok_or_else(|| {
                                        ThinClientError::InvalidProviderInteractionResponse(
                                            "required event has no invocation origin".into(),
                                        )
                                    })?,
                            )?;
                        let interaction: astra_turn_types::ProviderInteractionRequest =
                            serde_json::from_value(raw.get("interaction").cloned().ok_or_else(
                                || {
                                    ThinClientError::InvalidProviderInteractionResponse(
                                        "required event has no interaction".into(),
                                    )
                                },
                            )?)?;
                        let index = raw.get("index").and_then(Value::as_u64).ok_or_else(|| {
                            ThinClientError::InvalidProviderInteractionResponse(
                                "required event has no durable index".into(),
                            )
                        })?;
                        if identity != body.identity
                            || interaction != body.interaction
                            || raw.get("run_id").and_then(Value::as_str)
                                != Some(body.identity.run_id.as_str())
                            || raw
                                .pointer("/tool_invocation_origin/edge_agent_id")
                                .and_then(Value::as_str)
                                != Some(body.edge_agent_id.as_str())
                            || required_index.is_some_and(|previous| previous != index)
                        {
                            return Err(ThinClientError::InvalidProviderInteractionResponse(
                                "required event changed interaction identity".into(),
                            ));
                        }
                        if required_index.is_none() {
                            required_events.send(raw).await.map_err(|_| {
                                ThinClientError::InvalidProviderInteractionResponse(
                                    "interaction consumer closed".into(),
                                )
                            })?;
                            required_index = Some(index);
                        }
                    }
                    "tool_interaction_response" => {
                        let response: astra_turn_types::ProviderInteractionResponse =
                            serde_json::from_value(raw.get("response").cloned().ok_or_else(
                                || {
                                    ThinClientError::InvalidProviderInteractionResponse(
                                        "missing terminal interaction response".into(),
                                    )
                                },
                            )?)?;
                        response.validate_for(&body.interaction).map_err(|error| {
                            ThinClientError::InvalidProviderInteractionResponse(error.to_string())
                        })?;
                        return Ok(response);
                    }
                    _ => {
                        return Err(ThinClientError::InvalidProviderInteractionResponse(
                            "unexpected interaction stream event".into(),
                        ));
                    }
                }
            }
            Err(ThinClientError::InvalidProviderInteractionResponse(
                "interaction stream ended without a terminal response".into(),
            ))
        };
        tokio::time::timeout_at(deadline, receive)
            .await
            .map_err(|_| ThinClientError::AdmissionDeadlineExpired)?
    }

    /// Answer a native question whose terminal result arrives on the open interaction stream.
    /// Resolve the admitted session's credential on each send, including a replay.
    pub async fn post_tool_interaction_answer<F>(
        &self,
        body: &ProviderInteractionRespondRequest,
        deadline: std::time::Instant,
        session_token: impl Fn() -> F + Sync,
    ) -> Result<(), ThinClientError>
    where
        F: Future<Output = Result<String, ThinClientError>> + Send,
    {
        self.post_interaction_response(
            || async { Self::bearer_headers(&session_token().await?) },
            paths::PROVIDER_INTERACTION_RESPOND,
            &body.request_id,
            body,
            InteractionReceipt::Native(deadline.into()),
            CONTROL_CALLBACK_TIMEOUT,
        )
        .await
        .map(|_| ())
    }

    /// Submit a response to a durable provider interaction.
    pub async fn post_provider_interaction_response(
        &self,
        bearer_override: Option<&str>,
        body: &ProviderInteractionRespondRequest,
    ) -> Result<Value, ThinClientError> {
        self.post_interaction_response(
            || self.auth_headers_for(bearer_override),
            paths::PROVIDER_INTERACTION_RESPOND,
            &body.request_id,
            body,
            InteractionReceipt::Json,
            CONTROL_CALLBACK_TIMEOUT,
        )
        .await
    }

    /// `POST /agents/edge` — persist edge registry row (JWT). `edge_transport_id` → [`ASTRA_EDGE_ID_HEADER`]
    /// (transport instance); `body.edge_agent_id` is the logical agent id (often the same string).
    pub async fn post_agents_edge_register(
        &self,
        bearer_override: Option<&str>,
        edge_transport_id: Option<&str>,
        body: &EdgeRegisterRequest,
    ) -> Result<Value, ThinClientError> {
        let url = self.url(paths::AGENTS_EDGE)?;
        let mut req = self
            .http
            .post(url)
            .headers(self.auth_headers_for(bearer_override).await?)
            .json(body);
        if let Some(id) = edge_transport_id
            && let Ok(v) = HeaderValue::from_str(id)
        {
            req = req.header(ASTRA_EDGE_ID_HEADER, v);
        }
        let resp = req.send().await?;
        Self::json_or_error(resp).await
    }

    /// `POST /agents/edge/heartbeat` — liveness ping (must register first).
    pub async fn post_agents_edge_heartbeat(
        &self,
        bearer_override: Option<&str>,
        edge_transport_id: Option<&str>,
        body: &EdgeHeartbeatRequest,
    ) -> Result<EdgeHeartbeatResponse, ThinClientError> {
        let url = self.url(paths::AGENTS_EDGE_HEARTBEAT)?;
        let mut req = self
            .http
            .post(url)
            .headers(self.auth_headers_for(bearer_override).await?)
            .json(body);
        if let Some(id) = edge_transport_id
            && let Ok(v) = HeaderValue::from_str(id)
        {
            req = req.header(ASTRA_EDGE_ID_HEADER, v);
        }
        let resp = req.send().await?;
        Self::typed_json_or_error(resp).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use wiremock::matchers::{body_json, header, method, path, query_param};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    fn tool_interaction_request() -> ToolInteractionRequest {
        ToolInteractionRequest {
            identity: astra_turn_types::ToolInvocationIdentity::new(
                "user", "session", "run", "chain", "call",
            )
            .unwrap(),
            edge_agent_id: "edge".into(),
            physical_workspace_id: "physical-test".into(),
            interaction: astra_turn_types::ProviderInteractionRequest {
                request_id: "question".into(),
                payload: serde_json::json!({"question": "Choose a direction"}),
                timeout_ms: Some(10_000),
            },
        }
    }

    #[tokio::test]
    async fn opening_interaction_errors_preserve_status_and_bound_diagnostics() {
        use tokio::io::AsyncWriteExt;

        let request = tool_interaction_request();
        let limit = CALLBACK_ERROR_BODY_LIMIT;
        for (status, body, advertised, expected) in [
            (403, vec![b'{'], 6, "{".to_owned()),
            (503, vec![b'x'; limit + 1], limit + 1, "x".repeat(limit)),
            (502, vec![0xff; limit], limit, "\u{fffd}".repeat(limit / 3)),
            (401, Vec::new(), 6, String::new()),
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let peer = tokio_util::task::AbortOnDropHandle::new(tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                read_callback_body(&mut stream).await;
                let head =
                    format!("HTTP/1.1 {status} Rejected\r\nContent-Length: {advertised}\r\n\r\n");
                stream.write_all(head.as_bytes()).await.unwrap();
                stream.write_all(&body).await.unwrap();
                if body.is_empty() {
                    std::future::pending::<()>().await;
                }
            }));
            let client = ThinClient::new(&format!("http://{address}"), None).unwrap();
            let (tx, _) = tokio::sync::mpsc::channel(1);
            let result = tokio::time::timeout(
                Duration::from_millis(800),
                client.post_tool_interaction_request(
                    None,
                    "edge",
                    &request,
                    Duration::from_millis(300),
                    tx,
                ),
            )
            .await
            .expect("diagnostic read must respect the shorter question deadline");
            let Err(ThinClientError::Api {
                status: received,
                body,
            }) = result
            else {
                panic!("lost HTTP status: {result:?}")
            };
            assert_eq!(received.as_u16(), status);
            assert_eq!(body, expected);
            drop(peer);
        }
    }

    #[tokio::test]
    async fn tool_interaction_response_preserves_identity_and_rejects_mismatch() {
        let server = MockServer::start().await;
        let client = ThinClient::new(&server.uri(), None).unwrap();
        let body = tool_interaction_request();
        for (case, terminal_id, required_run, expected_ok) in [
            ("resolved", Some("question"), None, true),
            ("wrong-final", Some("other-question"), None, false),
            ("required", Some("question"), Some("run"), true),
            ("wrong-origin", Some("question"), Some("other-run"), false),
            ("eof", None, Some("run"), false),
        ] {
            server.reset().await;
            let mut frames = Vec::new();
            if let Some(run_id) = required_run {
                let mut identity = body.identity.clone();
                identity.run_id = run_id.into();
                let required = serde_json::json!({
                    "type":"provider_interaction_required", "index":3,
                    "run_id":run_id, "request_id":body.interaction.request_id,
                    "interaction":body.interaction,
                    "tool_invocation_origin":{"identity":identity,"edge_agent_id":body.edge_agent_id}
                });
                frames.push(required.clone());
                frames.push(required); // An exact replay must not open twice.
            }
            if let Some(request_id) = terminal_id {
                frames.push(serde_json::json!({
                    "type":"tool_interaction_response",
                    "response":{"request_id":request_id,"outcome":"submitted","payload":{"answer":"A"}}
                }));
            }
            let stream_body = frames
                .iter()
                .map(|frame| format!("data: {frame}\n\n"))
                .collect::<String>();
            Mock::given(method("POST"))
                .and(path(paths::TOOL_INTERACTION_REQUEST))
                .and(header("authorization", "Bearer test-token"))
                .and(header(ASTRA_EDGE_ID_HEADER, "edge-transport"))
                .and(body_json(serde_json::to_value(&body).unwrap()))
                .respond_with(
                    ResponseTemplate::new(200)
                        .insert_header("content-type", "text/event-stream")
                        .set_body_string(stream_body),
                )
                .expect(1)
                .mount(&server)
                .await;
            let (required_tx, mut required_rx) = tokio::sync::mpsc::channel(1);
            let result = client
                .post_tool_interaction_request(
                    Some("test-token"),
                    "edge-transport",
                    &body,
                    Duration::from_secs(10),
                    required_tx,
                )
                .await;
            let observed = required_rx.try_recv().ok();
            assert_eq!(observed.is_some(), required_run == Some("run"), "{case}");
            assert!(
                required_rx.try_recv().is_err(),
                "duplicate required must not reopen: {case}"
            );
            if expected_ok {
                assert_eq!(
                    result.unwrap().payload,
                    Some(serde_json::json!({"answer": "A"}))
                );
            } else {
                let error = result.unwrap_err();
                assert!(matches!(
                    error,
                    ThinClientError::InvalidProviderInteractionResponse(_)
                ));
                assert!(!error.is_transport(), "{case}");
            }
            server.verify().await;
        }
    }

    #[tokio::test]
    async fn inspection_json_has_a_response_byte_ceiling_and_preserves_http_errors() {
        let server = MockServer::start().await;
        let client = ThinClient::new(&server.uri(), None).unwrap();
        for (route, status, body, limit, expected) in [
            ("/valid", 200, "{\"ok\":true}", 11, "ok"),
            ("/too-large", 200, "{\"ok\":true}", 10, "limit"),
            ("/error", 403, "denied", 6, "api"),
            ("/large-error", 403, "denied", 5, "limit"),
            ("/invalid", 200, "not-json", 8, "json"),
        ] {
            Mock::given(method("GET"))
                .and(path(route))
                .and(header("authorization", "Bearer inspection-token"))
                .respond_with(ResponseTemplate::new(status).set_body_string(body))
                .expect(1)
                .mount(&server)
                .await;
            let result = client
                .get_authed_json_bounded::<serde_json::Value>("inspection-token", route, limit)
                .await;
            match (expected, result) {
                ("ok", Ok(value)) => assert_eq!(value["ok"], true),
                ("limit", Err(ThinClientError::ResponseTooLarge { limit: actual })) => {
                    assert_eq!(actual, limit);
                }
                ("api", Err(ThinClientError::Api { status, body })) => {
                    assert_eq!(status, reqwest::StatusCode::FORBIDDEN);
                    assert_eq!(body, "denied");
                }
                ("json", Err(ThinClientError::Json(_))) => (),
                (_, result) => panic!("unexpected inspection result: {result:?}"),
            }
        }
        server.verify().await;
    }

    #[derive(Debug, Default)]
    struct RotatingBearer(std::sync::atomic::AtomicUsize);

    #[tokio::test]
    async fn inspection_chunked_body_enforces_the_accumulated_byte_limit() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                request.push(socket.read_u8().await.unwrap());
                assert!(request.len() < 4096);
            }
            socket.write_all(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n6\r\n{\"ok\":\r\n5\r\ntrue}\r\n0\r\n\r\n").await.unwrap();
        });
        let client = ThinClient::new(&format!("http://{address}"), None).unwrap();
        let result = client
            .get_authed_json_bounded::<Value>("inspection-token", "/", 10)
            .await;
        assert!(matches!(
            result,
            Err(ThinClientError::ResponseTooLarge { limit: 10 })
        ));
        server.await.unwrap();
    }

    impl BearerProvider for RotatingBearer {
        fn token(&self) -> futures_util::future::BoxFuture<'_, Result<String, ThinClientError>> {
            Box::pin(async move {
                let generation = self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                if generation >= 3 {
                    return Err(ThinClientError::InvalidInput("session logged out".into()));
                }
                Ok(format!("synthetic-fresh-{generation}"))
            })
        }
    }

    #[tokio::test]
    async fn explicit_token_binding_does_not_inherit_a_provider() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(paths::AUTH_ME))
            .and(header("authorization", "Bearer captured-token"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(serde_json::json!({"owner":"captured"})),
            )
            .expect(1)
            .mount(&server)
            .await;
        let client = ThinClient::new(&server.uri(), Some("ambient-default".into()))
            .unwrap()
            .with_bearer_provider(std::sync::Arc::new(RotatingBearer::default()))
            .without_bearer_provider();
        let response = client.get_auth_me_text("captured-token").await.unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&response).unwrap()["owner"],
            "captured"
        );
        server.verify().await;
    }

    #[tokio::test]
    async fn credential_owner_is_consulted_for_http_work_and_stream_without_legacy_fallback() {
        let server = MockServer::start().await;
        for (verb, route, generation) in [
            ("GET", paths::AUTH_ME, 0),
            ("GET", "/v1/works/work-1", 1),
            ("POST", paths::CHAT_STREAM, 2),
        ] {
            Mock::given(method(verb))
                .and(path(route))
                .and(header(
                    "authorization",
                    format!("Bearer synthetic-fresh-{generation}"),
                ))
                .respond_with(
                    ResponseTemplate::new(200)
                        .insert_header(
                            astra_server_types::AGENT_INTERACTION_API_MAJOR_HEADER,
                            astra_server_types::AGENT_INTERACTION_API_MAJOR,
                        )
                        .set_body_json(serde_json::json!({"ok":true})),
                )
                .expect(1)
                .mount(&server)
                .await;
        }
        let client = ThinClient::new(&server.uri(), Some("legacy-default-must-not-escape".into()))
            .unwrap()
            .with_bearer_provider(std::sync::Arc::new(RotatingBearer::default()));
        client
            .get_auth_me_text("stale-per-request-token")
            .await
            .unwrap();
        client
            .get_work("stale-per-request-token", "work-1")
            .await
            .unwrap();
        client
            .post_developer_loop("stale-per-request-token", &serde_json::json!({}))
            .await
            .unwrap();
        assert!(
            client
                .get_auth_me_text("stale-per-request-token")
                .await
                .is_err()
        );
        assert_eq!(server.received_requests().await.unwrap().len(), 3);
        assert!(!format!("{client:?}").contains("legacy-default"));
    }

    #[tokio::test]
    async fn authenticated_requests_do_not_follow_redirects() {
        let source = MockServer::start().await;
        let target = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(
                ResponseTemplate::new(302)
                    .insert_header("location", format!("{}/leak", target.uri())),
            )
            .expect(1)
            .mount(&source)
            .await;
        let client = ThinClient::new(&source.uri(), None).unwrap();
        let _ = client.get_auth_me_text("synthetic-secret").await;
        assert!(target.received_requests().await.unwrap().is_empty());
    }

    /// Override `sleep_between_attempts` to `ms` for the duration of a test,
    /// clearing the probe counter as it goes. Returns a guard that resets
    /// both on drop.
    fn set_test_retry_sleep_ms(ms: u64) -> impl Drop {
        TEST_RETRY_SLEEP_OVERRIDE_MS.with(|c| *c.borrow_mut() = Some(ms));
        TEST_LAST_RETRY_SLEEP_SECS.with(|c| *c.borrow_mut() = None);
        struct Guard;
        impl Drop for Guard {
            fn drop(&mut self) {
                TEST_RETRY_SLEEP_OVERRIDE_MS.with(|c| *c.borrow_mut() = None);
                TEST_LAST_RETRY_SLEEP_SECS.with(|c| *c.borrow_mut() = None);
            }
        }
        Guard
    }

    fn last_retry_sleep_secs() -> Option<u64> {
        TEST_LAST_RETRY_SLEEP_SECS.with(|c| *c.borrow())
    }

    #[tokio::test]
    async fn work_requests_share_the_canonical_wire_contract_and_version_header() {
        let srv = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/works"))
            .and(header("authorization", "Bearer work-token"))
            .and(header(WORK_API_MAJOR_HEADER, WORK_API_MAJOR))
            .and(body_json(serde_json::json!({
                "request_id": "start-1",
                "goal": "Ship the Work client boundary. The boundary tests pass."
            })))
            .respond_with(ResponseTemplate::new(201).set_body_json(serde_json::json!({
                "overview": {"work_id": "work-1"}
            })))
            .mount(&srv)
            .await;

        let client = ThinClient::new(&srv.uri(), None).unwrap();
        let response = client
            .post_work(
                "work-token",
                &WorkCreateRequestV1 {
                    request_id: "start-1".into(),
                    goal: "Ship the Work client boundary. The boundary tests pass.".into(),
                },
            )
            .await
            .unwrap();
        assert_eq!(
            response.pointer("/overview/work_id"),
            Some(&serde_json::json!("work-1"))
        );
    }

    #[tokio::test]
    async fn work_catalog_is_typed_and_keeps_cursor_pinned_to_page_tail() {
        let srv = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/v1/works"))
            .and(query_param("limit", "2"))
            .and(header("authorization", "Bearer work-token"))
            .and(header(WORK_API_MAJOR_HEADER, WORK_API_MAJOR))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "schema_version": 1,
                "entries": [{
                    "work_id": "work-2",
                    "goal": "Ship the second boundary",
                    "work_revision": 2,
                    "delivery_branch_id": "branch-2",
                    "delivery_branch_revision": 3,
                    "graph_revision": 4,
                    "graph_item_count": 2,
                    "event_head": 5,
                    "delivery_branch_activity": "working",
                    "created_at": "2026-08-02T00:00:00Z",
                    "last_activity_at": "2026-08-02T00:01:00Z"
                },
                {
                    "work_id": "work-1",
                    "goal": "Ship the first boundary",
                    "work_revision": 1,
                    "delivery_branch_id": "branch-1",
                    "delivery_branch_revision": 1,
                    "graph_revision": 1,
                    "graph_item_count": 1,
                    "event_head": 1,
                    "delivery_branch_activity": "idle",
                    "created_at": "2026-08-01T00:00:00Z",
                    "last_activity_at": "2026-08-01T00:02:00Z"
                }],
                "next_cursor": {
                    "created_at": "2026-08-01T00:00:00Z",
                    "work_id": "work-1"
                }
            })))
            .mount(&srv)
            .await;

        let client = ThinClient::new(&srv.uri(), None).unwrap();
        let page = client.list_works("work-token", None, 2).await.unwrap();
        assert_eq!(page.entries.len(), 2);
        assert_eq!(page.entries[0].work_id, "work-2");
        assert_eq!(page.entries[1].event_head, 1);
        assert_eq!(page.next_cursor.as_ref().unwrap().work_id, "work-1");
    }

    #[tokio::test]
    async fn work_attachment_and_turn_keep_session_authority_server_side() {
        let srv = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/works/work-1/branches/branch-1/attachments"))
            .and(header("authorization", "Bearer work-token"))
            .and(header(WORK_API_MAJOR_HEADER, WORK_API_MAJOR))
            .and(body_json(serde_json::json!({
                "request_id": "attach-1",
                "surface": "cli"
            })))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "work_id": "work-1",
                "branch_id": "branch-1",
                "attachment_id": "attachment-1"
            })))
            .mount(&srv)
            .await;
        Mock::given(method("POST"))
            .and(path("/v1/works/work-1/branches/branch-1/turns"))
            .and(header("authorization", "Bearer work-token"))
            .and(header(WORK_API_MAJOR_HEADER, WORK_API_MAJOR))
            .and(header("accept", "text/event-stream"))
            .and(body_json(serde_json::json!({
                "request_id": "turn-1",
                "attachment_id": "attachment-1",
                "message": "Continue from canonical Work state."
            })))
            .respond_with(ResponseTemplate::new(200).set_body_string(
                "data: {\"type\":\"work_turn_started\",\"schema_version\":2,\"work_id\":\"work-1\"}\n\n",
            ))
            .mount(&srv)
            .await;

        let client = ThinClient::new(&srv.uri(), None).unwrap();
        let attachment = client
            .post_work_branch_attachment(
                "work-token",
                "work-1",
                "branch-1",
                &WorkBranchAttachRequestV1 {
                    request_id: "attach-1".into(),
                    client_id: None,
                    surface: astra_turn_types::SessionSurfaceV1::Cli,
                },
            )
            .await
            .unwrap();
        assert_eq!(
            attachment.get("attachment_id"),
            Some(&serde_json::json!("attachment-1"))
        );

        let response = client
            .post_work_branch_turn(
                "work-token",
                "work-1",
                "branch-1",
                &WorkTurnRequestV1 {
                    request_id: "turn-1".into(),
                    attachment_id: "attachment-1".into(),
                    message: "Continue from canonical Work state.".into(),
                },
            )
            .await
            .unwrap();
        assert!(response.status().is_success());
        assert!(response.text().await.unwrap().contains("work_turn_started"));
    }

    #[tokio::test]
    async fn work_task_graph_read_is_bounded_and_revision_pinned() {
        let srv = MockServer::start().await;
        let first: Value = serde_json::from_str(include_str!(
            "../../../fixtures/contracts/work_task_graph_v2.json"
        ))
        .expect("shared Task Graph fixture");
        Mock::given(method("GET"))
            .and(path("/v1/works/work-1/branches/branch-1/task-graph"))
            .and(header("authorization", "Bearer work-token"))
            .and(header(WORK_API_MAJOR_HEADER, WORK_API_MAJOR))
            .respond_with(ResponseTemplate::new(200).set_body_json(first.clone()))
            .expect(1)
            .up_to_n_times(1)
            .mount(&srv)
            .await;

        let client = ThinClient::new(&srv.uri(), None).unwrap();
        let graph = client
            .get_work_branch_task_graph_page("work-token", "work-1", "branch-1", None, 0, 0)
            .await
            .unwrap();
        assert_eq!(graph.basis.work_id, "work-1");

        let mut continuation = first;
        continuation["cursor"] = serde_json::json!({
            "graph_revision": 1,
            "item_offset": 1,
            "dependency_offset": 1
        });
        continuation["next_cursor"] = Value::Null;
        continuation["items"]["offset"] = serde_json::json!(1);
        continuation["items"]["entries"] = serde_json::json!([{
            "item_id": "task-b",
            "revision": 1,
            "kind": "task",
            "objective": "Implement task-b",
            "expected_result": "Verify task-b",
            "declaration_state": "active",
            "execution": {"status": "not_started", "terminal": false, "run": null},
            "delivery": {"status": "unreported", "summary": null, "blocker_kind": null, "unavailable_capabilities": []}
        }]);
        continuation["dependencies"]["offset"] = serde_json::json!(1);
        continuation["dependencies"]["entries"] = serde_json::json!([]);
        Mock::given(method("GET"))
            .and(path("/v1/works/work-1/branches/branch-1/task-graph"))
            .and(query_param("graph_revision", "1"))
            .and(query_param("item_offset", "1"))
            .and(query_param("dependency_offset", "1"))
            .respond_with(ResponseTemplate::new(200).set_body_json(continuation))
            .expect(1)
            .mount(&srv)
            .await;
        client
            .get_work_branch_task_graph_page("work-token", "work-1", "branch-1", Some(1), 1, 1)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn work_task_graph_rejects_foreign_work_and_branch_pages() {
        let srv = MockServer::start().await;
        let page: Value = serde_json::from_str(include_str!(
            "../../../fixtures/contracts/work_task_graph_v2.json"
        ))
        .unwrap();
        let client = ThinClient::new(&srv.uri(), None).unwrap();
        for (work, branch) in [("work-2", "branch-1"), ("work-1", "branch-2")] {
            Mock::given(method("GET"))
                .and(path(format!(
                    "/v1/works/{work}/branches/{branch}/task-graph"
                )))
                .respond_with(ResponseTemplate::new(200).set_body_json(&page))
                .expect(1)
                .mount(&srv)
                .await;
            let error = client
                .get_work_branch_task_graph_page("token", work, branch, None, 0, 0)
                .await
                .unwrap_err();
            assert!(error.to_string().contains("Task Graph identity"), "{error}");
        }
    }

    #[tokio::test]
    async fn work_branch_activity_is_owner_scoped_and_path_safe() {
        let srv = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/v1/works/work-1/branches/branch-1/activity"))
            .and(header("authorization", "Bearer work-token"))
            .and(header(WORK_API_MAJOR_HEADER, WORK_API_MAJOR))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "schema_version": 1,
                "work_id": "work-1",
                "branch_id": "branch-1",
                "branch_revision": 3,
                "event_head": 7,
                "activity": "working",
                "pause_cursor": null,
                "observed_at": "2026-09-15T00:00:00Z"
            })))
            .mount(&srv)
            .await;

        let client = ThinClient::new(&srv.uri(), None).unwrap();
        let activity = client
            .get_work_branch_activity("work-token", "work-1", "branch-1")
            .await
            .unwrap();
        assert_eq!(activity.work_id, "work-1");
        assert_eq!(activity.branch_id, "branch-1");
        assert_eq!(activity.branch_revision, 3);
        assert_eq!(activity.event_head, 7);
        assert_eq!(
            activity.activity,
            astra_server_types::WorkBranchActivityV1::Working
        );

        let unsafe_error = client
            .get_work_branch_activity("work-token", "work-1", "../branch")
            .await
            .expect_err("path fragments must fail before transport");
        assert!(matches!(unsafe_error, ThinClientError::InvalidInput(_)));
    }

    #[tokio::test]
    async fn work_execution_reads_are_typed_owner_scoped_and_identity_checked() {
        let srv = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/v1/works/work-1/branches/branch-1/execution"))
            .and(header("authorization", "Bearer work-token"))
            .and(header(WORK_API_MAJOR_HEADER, WORK_API_MAJOR))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "schema_version": 1,
                "work_id": "work-1",
                "branch_id": "branch-1",
                "generation": 4,
                "state": "ready",
                "initialized": true,
                "placement": "edge",
                "executor_id": "edge-2",
                "executor_name": "laptop",
                "operation_id": null,
                "attempt": null,
                "failure_code": null
            })))
            .mount(&srv)
            .await;
        Mock::given(method("GET"))
            .and(path("/v1/works/work-1/branches/branch-1/execution/targets"))
            .and(header("authorization", "Bearer work-token"))
            .and(header(WORK_API_MAJOR_HEADER, WORK_API_MAJOR))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "schema_version": 1,
                "work_id": "work-1",
                "branch_id": "branch-1",
                "targets": [{
                    "executor_id": "edge-2",
                    "display_name": "laptop",
                    "hostname": "laptop.local",
                    "capabilities": ["shell"],
                    "connected": true
                }]
            })))
            .mount(&srv)
            .await;

        let client = ThinClient::new(&srv.uri(), None).unwrap();
        let execution = client
            .get_work_branch_execution("work-token", "work-1", "branch-1")
            .await
            .unwrap();
        assert_eq!(execution.generation, 4);
        assert_eq!(execution.executor_id.as_deref(), Some("edge-2"));
        let targets = client
            .get_work_branch_execution_targets("work-token", "work-1", "branch-1")
            .await
            .unwrap();
        assert_eq!(targets.targets.len(), 1);
        assert!(targets.targets[0].connected);

        Mock::given(method("GET"))
            .and(path("/v1/works/work-1/branches/branch-2/execution"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "schema_version": 1,
                "work_id": "work-other",
                "branch_id": "branch-2",
                "generation": 1,
                "state": "ready",
                "initialized": true,
                "placement": "server",
                "executor_id": null,
                "executor_name": null,
                "operation_id": null,
                "attempt": null,
                "failure_code": null
            })))
            .mount(&srv)
            .await;
        let error = client
            .get_work_branch_execution("work-token", "work-1", "branch-2")
            .await
            .expect_err("a response for another Work must never be projected");
        assert!(matches!(error, ThinClientError::Json(_)));
    }

    #[tokio::test]
    async fn work_session_binding_is_typed_owner_transport_and_path_safe() {
        let srv = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/v1/works/session-bindings/session-1"))
            .and(header("authorization", "Bearer work-token"))
            .and(header(WORK_API_MAJOR_HEADER, WORK_API_MAJOR))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "schema_version": 1,
                "work_id": "work-1",
                "branch_id": "branch-1",
                "graph_revision": 7
            })))
            .mount(&srv)
            .await;
        Mock::given(method("POST"))
            .and(path("/v1/works/session-bindings/session-1"))
            .and(header("authorization", "Bearer work-token"))
            .and(header(WORK_API_MAJOR_HEADER, WORK_API_MAJOR))
            .and(body_json(serde_json::json!({
                "request_id": "promote-1",
                "goal": "Track this conversation as Work."
            })))
            .respond_with(ResponseTemplate::new(201).set_body_json(serde_json::json!({
                "overview": {"work_id": "work-1"}
            })))
            .mount(&srv)
            .await;

        let client = ThinClient::new(&srv.uri(), None).unwrap();
        let binding = client
            .get_work_session_binding("work-token", "session-1")
            .await
            .unwrap();
        assert_eq!(binding.work_id, "work-1");
        assert_eq!(binding.branch_id, "branch-1");
        assert_eq!(binding.graph_revision, 7);
        let promoted = client
            .post_work_session_binding(
                "work-token",
                "session-1",
                &WorkCreateRequestV1 {
                    request_id: "promote-1".into(),
                    goal: "Track this conversation as Work.".into(),
                },
            )
            .await
            .unwrap();
        assert_eq!(
            promoted.pointer("/overview/work_id"),
            Some(&serde_json::json!("work-1"))
        );

        let unsafe_error = client
            .get_work_session_binding("work-token", "../session")
            .await
            .expect_err("path fragments must fail before transport");
        assert!(matches!(unsafe_error, ThinClientError::InvalidInput(_)));
        let unsafe_error = client
            .post_work_session_binding(
                "work-token",
                "../session",
                &WorkCreateRequestV1 {
                    request_id: "promote-unsafe".into(),
                    goal: "Never send this request.".into(),
                },
            )
            .await
            .expect_err("path fragments must fail before mutation transport");
        assert!(matches!(unsafe_error, ThinClientError::InvalidInput(_)));
    }

    #[tokio::test]
    async fn work_controller_release_and_attachment_delete_are_distinct_typed_calls() {
        let srv = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(
                "/v1/works/work-1/branches/branch-1/control-operations",
            ))
            .and(header("authorization", "Bearer work-token"))
            .and(header(WORK_API_MAJOR_HEADER, WORK_API_MAJOR))
            .and(body_json(serde_json::json!({
                "request_id": "release-1",
                "expected_branch_revision": 2,
                "expected_writer_epoch": 7,
                "expected_canonical_root_hash": "sha256:root",
                "command": {
                    "kind": "release_branch_control",
                    "attachment_id": "attachment-1"
                }
            })))
            .respond_with(ResponseTemplate::new(201).set_body_json(serde_json::json!({
                "state": "succeeded",
                "outcome": "released"
            })))
            .mount(&srv)
            .await;
        Mock::given(method("DELETE"))
            .and(path(
                "/v1/works/work-1/branches/branch-1/attachments/attachment-1",
            ))
            .and(header("authorization", "Bearer work-token"))
            .and(header(WORK_API_MAJOR_HEADER, WORK_API_MAJOR))
            .respond_with(ResponseTemplate::new(204))
            .mount(&srv)
            .await;

        let client = ThinClient::new(&srv.uri(), None).unwrap();
        let operation = client
            .post_work_branch_control_operation(
                "work-token",
                "work-1",
                "branch-1",
                &WorkBranchControlOperationRequestV1 {
                    request_id: "release-1".into(),
                    expected_branch_revision: 2,
                    expected_writer_epoch: 7,
                    expected_canonical_root_hash: Some("sha256:root".into()),
                    command: astra_server_types::WorkBranchControlCommandV1::ReleaseBranchControl {
                        attachment_id: "attachment-1".into(),
                    },
                },
            )
            .await
            .unwrap();
        assert_eq!(operation["outcome"], "released");
        client
            .delete_work_branch_attachment("work-token", "work-1", "branch-1", "attachment-1")
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn work_resource_ids_fail_before_transport_when_they_are_path_fragments() {
        let client = ThinClient::new("http://127.0.0.1:9", None).unwrap();
        let error = client
            .get_work("token", "work/other")
            .await
            .expect_err("path fragments must not reach transport");
        assert!(matches!(error, ThinClientError::InvalidInput(_)));

        let error = client
            .delete_work_branch_attachment("token", "work-1", "branch-1", "../attachment")
            .await
            .expect_err("unsafe attachment identity must not reach transport");
        assert!(matches!(error, ThinClientError::InvalidInput(_)));

        let error = client
            .get_work_branch_task_graph_page("token", "work-1", "../branch", None, 0, 0)
            .await
            .expect_err("unsafe Task Graph identity must not reach transport");
        assert!(matches!(error, ThinClientError::InvalidInput(_)));

        let error = client
            .get_work_branch_task_graph_page("token", "work-1", "branch-1", None, 1, 0)
            .await
            .expect_err("unpinned continuation must fail before transport");
        assert!(matches!(error, ThinClientError::InvalidInput(_)));

        let error = client
            .post_work_branch_turn(
                "token",
                "work-1",
                "../branch",
                &WorkTurnRequestV1 {
                    request_id: "turn-1".into(),
                    attachment_id: "attachment-1".into(),
                    message: "Continue.".into(),
                },
            )
            .await
            .expect_err("unsafe branch identity must not reach transport");
        assert!(matches!(error, ThinClientError::InvalidInput(_)));
    }

    #[tokio::test]
    async fn wiremock_chat_stream_parses_events() {
        let srv = MockServer::start().await;
        let sse = concat!(
            "data: {\"type\":\"session_info\",\"session_id\":\"s-x\",\"run_id\":\"r-y\"}\n\n",
            "data: {\"type\":\"text_delta\",\"content\":\"hello\"}\n\n",
            "data: {\"type\":\"run_finished\",\"run_id\":\"r-y\",\"status\":\"completed\"}\n\n",
        );
        Mock::given(method("POST"))
            .and(path("/chat/stream"))
            .and(header("authorization", "Bearer tkn"))
            .respond_with(ResponseTemplate::new(200).set_body_string(sse))
            .mount(&srv)
            .await;

        let client = ThinClient::new(&srv.uri(), None).unwrap();
        let req = ChatStreamRequest::new("ping", "test-model");
        let evs = client.chat_stream_collect(&req, Some("tkn")).await.unwrap();
        assert_eq!(evs.len(), 3);
        assert!(matches!(
            evs[0],
            StreamEvent::SessionInfo {
                ref session_id,
                ref run_id,
            } if session_id == "s-x" && run_id.as_deref() == Some("r-y")
        ));
        assert!(matches!(
            evs[2],
            StreamEvent::RunFinished {
                ref run_id,
                ref status,
                ref error,
                ..
            } if run_id.as_deref() == Some("r-y")
                && status.as_deref() == Some("completed")
                && error.is_none()
        ));
    }

    #[tokio::test]
    async fn wiremock_chat_stream_allows_session_info_without_run_id() {
        let srv = MockServer::start().await;
        let sse = concat!(
            "data: {\"type\":\"session_info\",\"session_id\":\"s-x\"}\n\n",
            "data: {\"type\":\"text_delta\",\"content\":\"hello\"}\n\n",
            "data: {\"type\":\"turn_complete\",\"assistant_text\":\"hello\"}\n\n",
        );
        Mock::given(method("POST"))
            .and(path("/chat/stream"))
            .and(header("authorization", "Bearer tkn"))
            .respond_with(ResponseTemplate::new(200).set_body_string(sse))
            .mount(&srv)
            .await;

        let client = ThinClient::new(&srv.uri(), None).unwrap();
        let req = ChatStreamRequest::new("ping", "test-model");
        let evs = client.chat_stream_collect(&req, Some("tkn")).await.unwrap();
        assert_eq!(evs.len(), 3);
        assert!(matches!(
            evs[0],
            StreamEvent::SessionInfo {
                ref session_id,
                ref run_id,
            } if session_id == "s-x" && run_id.is_none()
        ));
    }

    #[tokio::test]
    async fn work_stream_validates_identity_before_exposing_content() {
        let srv = MockServer::start().await;
        let client = ThinClient::new(&srv.uri(), None).unwrap();
        let request = WorkTurnRequestV1 {
            request_id: "turn-1".into(),
            attachment_id: "attachment-1".into(),
            message: "Continue".into(),
        };
        for (key, value) in [
            ("work_id", "other"),
            ("branch_id", "other"),
            ("run_id", " "),
            ("run_id", "bad id"),
            ("run_id", ".."),
            ("schema_version", "2"),
            ("requires_turn_complete", "false"),
            ("type", "text_delta"),
        ] {
            let mut start = serde_json::json!({"type":"work_turn_started","schema_version":2,"work_id":"work-1",
                "branch_id":"branch-1","run_id":"root","requires_turn_complete":false});
            start[key] = value.into();
            Mock::given(path("/v1/works/work-1/branches/branch-1/turns"))
                .respond_with(ResponseTemplate::new(200).set_body_string(format!(
                    "data: {start}\n\ndata: {{\"type\":\"text_done\",\"full_text\":\"foreign\"}}\n\n"
                )))
                .up_to_n_times(1).expect(1).mount(&srv).await;
            let events = client
                .work_branch_turn_stream("token", "work-1", "branch-1", &request)
                .collect::<Vec<_>>()
                .await;
            assert!(
                matches!(events.as_slice(), [Err(ThinClientError::SseParse(_))]),
                "{key}: {events:?}"
            );
        }
    }

    #[tokio::test]
    async fn work_cleanup_bounds_stalled_headers_and_body() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client =
            ThinClient::new(&format!("http://{}", listener.local_addr().unwrap()), None).unwrap();
        for partial_body in [false, true] {
            let cleanup =
                client.delete_work_branch_attachment("token", "work-1", "branch-1", "writer");
            tokio::pin!(cleanup);
            let mut socket = tokio::select! {
                socket = async {
                    let (mut socket, _) = listener.accept().await.unwrap();
                    assert_ne!(socket.read(&mut [0;1024]).await.unwrap(), 0);
                    socket
                } => socket,
                result = &mut cleanup => panic!("unexpected early result: {result:?}"),
            };
            if partial_body {
                socket
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nx")
                    .await
                    .unwrap();
                assert!(futures_util::poll!(&mut cleanup).is_pending());
            }
            tokio::time::pause();
            tokio::time::advance(authed_text_request_timeout() + Duration::from_secs(1)).await;
            let result = tokio::time::timeout(Duration::from_secs(1), &mut cleanup)
                .await
                .unwrap();
            tokio::time::resume();
            assert!(matches!(result, Err(ThinClientError::Http(error)) if error.is_timeout()));
        }
    }

    #[tokio::test]
    async fn work_stream_times_out_on_silence_and_renews_on_heartbeats() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::time::{advance, pause, resume};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client =
            ThinClient::new(&format!("http://{}", listener.local_addr().unwrap()), None).unwrap();
        let request = WorkTurnRequestV1 {
            request_id: "turn-1".into(),
            attachment_id: "attachment-1".into(),
            message: "Continue".into(),
        };
        for stall_headers in [true, false] {
            let mut events =
                client.work_branch_turn_stream("token", "work-1", "branch-1", &request);
            let mut socket = tokio::select! {
                socket = async {
                    let (mut socket, _) = listener.accept().await.unwrap();
                    assert_ne!(socket.read(&mut [0; 1024]).await.unwrap(), 0);
                    socket
                } => socket,
                event = events.next() => panic!("unexpected event before response: {event:?}"),
            };
            if !stall_headers {
                socket.write_all(concat!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n",
                    "data: {\"type\":\"work_turn_started\",\"schema_version\":2,\"work_id\":\"work-1\",\"branch_id\":\"branch-1\",\"run_id\":\"root\",\"requires_turn_complete\":false}\n\n"
                ).as_bytes()).await.unwrap();
                events.next().await.unwrap().unwrap();
                for _ in 0..2 {
                    pause();
                    assert!(futures_util::poll!(events.next()).is_pending());
                    advance(WORK_STREAM_IDLE * 2 / 3).await;
                    resume();
                    socket
                        .write_all(b"data: {\"type\":\"ping\"}\n\n")
                        .await
                        .unwrap();
                    events.next().await.unwrap().unwrap();
                }
            }
            pause();
            assert!(futures_util::poll!(events.next()).is_pending());
            advance(WORK_STREAM_IDLE + Duration::from_secs(1)).await;
            assert!(matches!(
                futures_util::poll!(events.next()),
                std::task::Poll::Ready(Some(Err(ThinClientError::WorkStreamIdle)))
            ));
            resume();
        }
    }

    #[tokio::test]
    async fn wiremock_work_branch_turn_stream_uses_work_contract_and_terminal_events() {
        for native in [false, true] {
            let srv = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/v1/works/work-1/branches/branch-1/turns"))
                .and(header(
                    "authorization",
                    if native {
                        "Bearer synthetic-fresh-0"
                    } else {
                        "Bearer work-token"
                    },
                ))
                .and(header(WORK_API_MAJOR_HEADER, WORK_API_MAJOR))
                .and(header("accept", "text/event-stream"))
                .and(body_json(serde_json::json!({
                    "request_id": "turn-1",
                    "attachment_id": "attachment-1",
                    "message": "Continue the Work."
                })))
                .respond_with(ResponseTemplate::new(200).set_body_string(concat!(
                    "data: {\"type\":\"work_turn_started\",\"schema_version\":2,\"work_id\":\"work-1\",\"branch_id\":\"branch-1\",\"run_id\":\"root\",\"requires_turn_complete\":true}\n\n",
                    "data: {\"type\":\"text_done\",\"run_id\":\"child\",\"full_text\":\"unrelated\"}\n\n",
                    "data: {\"type\":\"text_delta\",\"content\":\"continued\"}\n\n",
                    "data: {\"type\":\"turn_complete\",\"assistant_text\":\"continued\"}\n\n"
                )))
                .mount(&srv)
                .await;

            let mut client = ThinClient::new(&srv.uri(), None).unwrap();
            if native {
                client =
                    client.with_bearer_provider(std::sync::Arc::new(RotatingBearer::default()));
            }
            let request = WorkTurnRequestV1 {
                request_id: "turn-1".into(),
                attachment_id: "attachment-1".into(),
                message: "Continue the Work.".into(),
            };
            let events = futures_util::StreamExt::collect::<Vec<_>>(
                client.work_branch_turn_stream("work-token", "work-1", "branch-1", &request),
            )
            .await;
            assert_eq!(events.len(), 4);
            assert!(
                matches!(&events[3], Err(ThinClientError::SseParse(message)) if message.contains("[DONE]"))
            );
            assert!(matches!(events[1], Ok(StreamEvent::TextDelta { .. })));
            assert!(matches!(events[2], Ok(StreamEvent::TurnComplete { .. })));
        }
    }

    #[tokio::test]
    async fn wiremock_post_session() {
        let srv = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/sessions"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "session_id": "new",
                "status": "active"
            })))
            .mount(&srv)
            .await;

        let client = ThinClient::new(&srv.uri(), Some("tok".into())).unwrap();
        let v = client
            .create_session(
                None,
                &SessionCreateRequest {
                    title: Some("t".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(v["session_id"], "new");
    }

    #[tokio::test]
    async fn wiremock_compact_session_uses_typed_bound_action_contract() {
        let srv = MockServer::start().await;
        let action_id = "64109440-c254-41e6-851a-d9594681505b";
        let request = CompactSessionRequest {
            memory_disabled: false,
            client_action_id: action_id.parse().unwrap(),
            model_selection: Some(astra_turn_types::ModelSelection {
                offering_id: "small".into(),
            }),
            requested_model_policy: None,
            attached_session_cursor: None,
        };
        Mock::given(method("POST"))
            .and(path("/sessions/session-1/context:compact"))
            .and(header("authorization", "Bearer tok"))
            .and(body_json(serde_json::json!({
                "client_action_id": action_id,
                "model_selection": {"offering_id": "small"},
                "requested_model_policy": null,
                "attached_session_cursor": null,
            })))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "run_id": "run-1",
                "status": "unchanged",
                "tokens_before": 100,
                "tokens_after": 100,
                "messages_removed": 0,
                "canonical_context_cursor": null,
            })))
            .mount(&srv)
            .await;

        let client = ThinClient::new(&srv.uri(), None).unwrap();
        let response = client
            .compact_session("tok", "session-1", &request)
            .await
            .unwrap();
        assert_eq!(response.run_id, "run-1");
        assert_eq!(
            response.status,
            astra_server_types::CompactSessionStatus::Unchanged
        );
        assert_eq!(response.tokens_before, 100);
        assert_eq!(response.tokens_after, 100);
        assert_eq!(response.messages_removed, 0);
        assert!(response.canonical_context_cursor.is_none());
    }

    #[tokio::test]
    async fn wiremock_session_cancel_uses_the_run_converging_endpoint() {
        let srv = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/sessions/session-1/cancel"))
            .and(header("authorization", "Bearer tok"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "session_id": "session-1",
                "status": "cancelled"
            })))
            .mount(&srv)
            .await;

        let client = ThinClient::new(&srv.uri(), None).unwrap();
        let response = client
            .post_session_cancel_text("tok", "session-1")
            .await
            .unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&response).unwrap()["status"],
            "cancelled"
        );
    }

    #[tokio::test]
    async fn session_cancel_waits_for_execution_settlement_not_display_status() {
        let srv = MockServer::start().await;
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };
        let posts = Arc::new(AtomicUsize::new(0));
        let posted = posts.clone();
        Mock::given(method("POST")).and(path("/sessions/session-1/cancel"))
            .respond_with(move |_: &wiremock::Request| {
                if posted.fetch_add(1, Ordering::SeqCst) == 0 {
                    ResponseTemplate::new(202).set_body_json(serde_json::json!({
                        "session_id":"session-1", "status":"cancellation_requested", "execution_settled":false
                    }))
                } else {
                    ResponseTemplate::new(200).set_body_json(serde_json::json!({
                        "session_id":"session-1", "status":"cancelled", "execution_settled":true
                    }))
                }
            }).expect(2).mount(&srv).await;
        Mock::given(method("GET"))
            .and(path("/sessions/session-1/cancel"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "session_id":"session-1", "status":"active", "execution_settled":true
            })))
            .expect(1)
            .mount(&srv)
            .await;
        let client = ThinClient::new(&srv.uri(), None).unwrap();
        let body = client
            .cancel_session_until_settled_text("tok", "session-1", Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&body).unwrap()["status"],
            "cancelled"
        );
        assert_eq!(posts.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn session_cancel_retries_typed_recovery_from_initial_or_final_command() {
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };
        for first_command_conflicts in [false, true] {
            let srv = MockServer::start().await;
            let posts = Arc::new(AtomicUsize::new(0));
            let posted = posts.clone();
            Mock::given(method("POST")).and(path("/sessions/session-1/cancel"))
                .respond_with(move |_: &wiremock::Request| {
                    let index = posted.fetch_add(1, Ordering::SeqCst);
                    if index == usize::from(!first_command_conflicts) {
                        ResponseTemplate::new(409).set_body_json(serde_json::json!({
                            "detail":"repeat cancellation", "error_code":"cancellation_recovery_required"
                        }))
                    } else if index == 2 {
                        ResponseTemplate::new(200).set_body_json(serde_json::json!({
                            "session_id":"session-1", "status":"cancelled", "execution_settled":true
                        }))
                    } else {
                        ResponseTemplate::new(202).set_body_json(serde_json::json!({
                            "session_id":"session-1", "status":"cancellation_requested", "execution_settled":false
                        }))
                    }
                }).expect(3).mount(&srv).await;
            Mock::given(method("GET"))
                .and(path("/sessions/session-1/cancel"))
                .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "session_id":"session-1", "status":"active", "execution_settled":true
                })))
                .expect(1)
                .mount(&srv)
                .await;
            let result = ThinClient::new(&srv.uri(), None)
                .unwrap()
                .cancel_session_until_settled_text("tok", "session-1", Duration::from_secs(3))
                .await
                .unwrap();
            assert_eq!(
                serde_json::from_str::<Value>(&result).unwrap()["status"],
                "cancelled"
            );
            assert_eq!(posts.load(Ordering::SeqCst), 3);
        }
    }

    #[tokio::test]
    async fn session_cancel_deadline_preserves_pending_and_does_not_delete() {
        let srv = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/sessions/session-1/cancel"))
            .respond_with(ResponseTemplate::new(202).set_body_json(serde_json::json!({
                "session_id": "session-1", "status": "cancellation_requested", "execution_settled": false,
                "execution_blocker": "unresolved_tool",
            })))
            .mount(&srv)
            .await;
        Mock::given(method("GET")).and(path("/sessions/session-1/cancel"))
            .respond_with(ResponseTemplate::new(202).set_body_json(serde_json::json!({
                "session_id":"session-1", "status":"cancellation_requested", "execution_settled":false,
                "execution_blocker":"unresolved_tool"
            }))).mount(&srv).await;
        let client = ThinClient::new(&srv.uri(), None).unwrap();
        let result = client
            .cancel_session_until_settled_text("tok", "session-1", Duration::from_millis(500))
            .await;
        assert!(
            matches!(result, Err(ThinClientError::SessionCancellationPending { session_id, reason }) if session_id == "session-1" && reason.contains("external outcome is still unknown"))
        );
        assert!(
            srv.received_requests()
                .await
                .unwrap()
                .iter()
                .all(|request| matches!(request.method.as_str(), "POST" | "GET")
                    && request.url.path() == "/sessions/session-1/cancel")
        );
    }

    #[tokio::test]
    async fn session_cancel_rejects_missing_proof_or_wrong_identity() {
        for response in [
            serde_json::json!({"session_id": "session-1", "status": "cancelled"}),
            serde_json::json!({"session_id": "other", "status": "cancelled", "execution_settled": true}),
            serde_json::json!({"session_id": "session-1", "status": "active", "execution_settled": true}),
            serde_json::json!({"session_id": "session-1", "execution_settled": false}),
            serde_json::json!({"session_id": "session-1", "status": 42, "execution_settled": false}),
            serde_json::json!({"session_id": "session-1", "status": "cancelled", "execution_settled": false}),
        ] {
            let srv = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/sessions/session-1/cancel"))
                .respond_with(ResponseTemplate::new(200).set_body_json(response))
                .expect(1)
                .mount(&srv)
                .await;
            let client = ThinClient::new(&srv.uri(), None).unwrap();
            assert!(matches!(
                client
                    .cancel_session_until_settled_text("tok", "session-1", Duration::from_secs(1))
                    .await,
                Err(ThinClientError::InvalidSessionCancellationResponse(_))
            ));
        }
    }

    #[tokio::test]
    async fn wiremock_completion_uses_typed_scope_and_decodes_typed_response() {
        let srv = MockServer::start().await;
        let mut request = astra_server_types::CompletionRequest::new(
            astra_server_types::CompletionOperation::MemoryExtraction,
            "session-1",
            3,
            1,
            0,
            vec![serde_json::json!({"role": "user", "content": "summarize"})],
        )
        .with_offering_id("offer-memory");
        request.max_tokens = 128;
        request.temperature = Some(0.0);
        Mock::given(method("POST"))
            .and(path("/v1/chat/completions"))
            .and(header("authorization", "Bearer token"))
            .and(body_json(serde_json::to_value(&request).unwrap()))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "id": "response-1",
                "object": "chat.completion",
                "offering_id": "offer-memory",
                "model": "memory-model",
                "choices": [{
                    "index": 0,
                    "message": {"role": "assistant", "content": "summary"},
                    "finish_reason": "stop",
                    "future_optional_fact": true
                }],
                "usage": {
                    "prompt_tokens": 8,
                    "completion_tokens": 2,
                    "total_tokens": 10
                },
                "future_optional_projection": {"revision": 2}
            })))
            .expect(1)
            .mount(&srv)
            .await;

        let client = ThinClient::new(&srv.uri(), None).unwrap();
        let response = client.post_completions("token", &request).await.unwrap();

        assert_eq!(response.offering_id, "offer-memory");
        assert_eq!(response.first_text(), Some("summary"));
        assert_eq!(response.usage.unwrap().total_tokens, 10);
    }

    #[tokio::test]
    async fn wiremock_get_session_artifact_latest_text() {
        let srv = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/sessions/s-1/artifacts/latest/llm_capture"))
            .and(header("authorization", "Bearer tok"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "artifact_id": "art-1",
                "artifact_kind": "llm_capture"
            })))
            .mount(&srv)
            .await;

        let client = ThinClient::new(&srv.uri(), None).unwrap();
        let body = client
            .get_session_artifact_latest_text("tok", "s-1", "llm_capture")
            .await
            .unwrap();
        assert!(body.contains("\"artifact_id\":\"art-1\""));
    }

    #[tokio::test]
    async fn wiremock_get_run_status() {
        let srv = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/chat/runs/run-1"))
            .and(header("authorization", "Bearer tok"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "run_id": "run-1",
                "status": "running"
            })))
            .mount(&srv)
            .await;

        let client = ThinClient::new(&srv.uri(), None).unwrap();
        let v = client.get_run(Some("tok"), "run-1").await.unwrap();
        assert_eq!(v["run_id"], "run-1");
        assert_eq!(v["status"], "running");
    }

    #[tokio::test]
    async fn wiremock_get_session_run_tree_decodes_typed_snapshot() {
        let srv = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/sessions/s-1/runs"))
            .and(query_param("limit", "50"))
            .and(header("authorization", "Bearer tok"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "schema_version": 2,
                "session_id": "s-1",
                "snapshot_revision": "sha256:abc",
                "observed_at": "2026-07-11T00:00:00Z",
                "node_limit": 50,
                "truncated": false,
                "runs": [{
                    "run_id": "child-1",
                    "parent_run_id": "root-1",
                    "root_run_id": "root-1",
                    "depth": 1,
                    "agent_id": "reviewer",
                    "agent_name": "Reviewer",
                    "status": "waiting",
                    "waiting_for": "tool_result",
                    "run_event_high_watermark": 3,
                    "total_tool_calls": 1,
                    "runtime": {
                        "runtime_profile": "edge",
                        "model_name": "gpt-5",
                        "model_gateway": "primary",
                        "agent_binding_id": "reviewer-v2"
                    },
                    "available_actions": ["cancel"],
                    "created_at": "2026-07-11T00:00:00Z",
                    "updated_at": "2026-07-11T00:00:01Z"
                }]
            })))
            .mount(&srv)
            .await;

        let client = ThinClient::new(&srv.uri(), None).unwrap();
        let snapshot = client
            .get_session_run_tree(Some("tok"), "s-1", 50)
            .await
            .unwrap();
        assert_eq!(snapshot.session_id, "s-1");
        assert_eq!(
            snapshot.runs[0].status,
            astra_server_types::SessionRunLifecycleStatus::Waiting
        );
        assert_eq!(
            snapshot.runs[0].available_actions,
            vec![astra_server_types::SessionRunAction::Cancel]
        );
        let runtime = &snapshot.runs[0].runtime;
        assert_eq!(runtime.runtime_profile.as_deref(), Some("edge"));
        assert_eq!(runtime.model_name.as_deref(), Some("gpt-5"));
        assert_eq!(runtime.agent_binding_id.as_deref(), Some("reviewer-v2"));
    }

    #[tokio::test]
    async fn wiremock_session_transcript_preserves_run_filter_and_identity() {
        let srv = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/sessions/s-1/transcript"))
            .and(header("authorization", "Bearer tok"))
            .and(query_param("run_id", "child-run-1"))
            .and(query_param("before_seq", "42"))
            .and(query_param("limit", "200"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "session_id": "s-1",
                "items": [{
                    "session_id": "s-1",
                    "item_seq": 41,
                    "run_id": "child-run-1",
                    "role": "assistant",
                    "content": "Found the race.",
                    "reasoning": "Inspecting the state transition",
                    "reasoning_status": "done",
                    "created_at": "2026-07-11T00:00:00"
                }],
                "next_before_seq": 41,
                "has_more": false
            })))
            .expect(1)
            .mount(&srv)
            .await;

        let client = ThinClient::new(&srv.uri(), None).unwrap();
        let page = client
            .get_session_transcript(
                Some("tok"),
                "s-1",
                SessionTranscriptReadScope::Run("child-run-1"),
                Some(42),
                200,
            )
            .await
            .unwrap();
        assert_eq!(page.items.len(), 1);
        assert_eq!(page.items[0].run_id.as_deref(), Some("child-run-1"));
        assert_eq!(page.items[0].reasoning_status.as_deref(), Some("done"));
    }

    #[tokio::test]
    async fn wiremock_root_transcript_uses_typed_root_scope_without_run_filter() {
        let srv = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/sessions/s-1/transcript"))
            .and(header("authorization", "Bearer tok"))
            .and(query_param("scope", "root_conversation"))
            .and(query_param("before_seq", "42"))
            .and(query_param("limit", "200"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "session_id": "s-1",
                "items": [{
                    "session_id": "s-1",
                    "item_seq": 41,
                    "run_id": "root-run-1",
                    "role": "assistant",
                    "content": "Root answer only.",
                    "created_at": "2026-07-11T00:00:00"
                }],
                "next_before_seq": 41,
                "has_more": false
            })))
            .expect(1)
            .mount(&srv)
            .await;

        let client = ThinClient::new(&srv.uri(), None).unwrap();
        let page = client
            .get_session_transcript(
                Some("tok"),
                "s-1",
                SessionTranscriptReadScope::RootConversation,
                Some(42),
                200,
            )
            .await
            .unwrap();
        assert_eq!(page.items.len(), 1);
        assert_eq!(page.items[0].run_id.as_deref(), Some("root-run-1"));
    }

    #[tokio::test]
    async fn wiremock_cancel_run_uses_durable_run_endpoint() {
        let srv = MockServer::start().await;
        Mock::given(method("DELETE"))
            .and(path("/chat/runs/run-1"))
            .and(header("authorization", "Bearer tok"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "run_id": "run-1",
                "status": "cancelled"
            })))
            .expect(1)
            .mount(&srv)
            .await;

        let client = ThinClient::new(&srv.uri(), None).unwrap();
        let response = client.cancel_run(Some("tok"), "run-1").await.unwrap();
        assert_eq!(response["status"], "cancelled");
    }

    #[tokio::test]
    async fn wiremock_permission_mode_request_and_snapshot() {
        let srv = MockServer::start().await;
        let selected = serde_json::json!({"request_id":"mode-1","mode":"bypass","revision":12});
        Mock::given(method("POST")).and(path("/chat/runs/run-1/permission-mode"))
            .and(header("authorization","Bearer tok"))
            .and(body_json(serde_json::json!({"expected_session_id":"session-1","request_id":"mode-1","mode":"bypass"})))
            .respond_with(ResponseTemplate::new(200).set_body_json(&selected)).expect(1).mount(&srv).await;
        Mock::given(method("GET"))
            .and(path("/chat/runs/run-1/permission-mode"))
            .and(wiremock::matchers::query_param(
                "expected_session_id",
                "session-1",
            ))
            .and(header("authorization", "Bearer tok"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({"requested":selected,"applied":null})),
            )
            .expect(1)
            .mount(&srv)
            .await;
        let client = ThinClient::new(&srv.uri(), None).unwrap();
        let receipt = client
            .request_run_permission_mode(
                Some("tok"),
                "run-1",
                &astra_turn_types::RunPermissionModeRequest {
                    expected_session_id: "session-1".into(),
                    request_id: "mode-1".into(),
                    mode: astra_turn_types::PermissionMode::Bypass,
                },
            )
            .await
            .unwrap();
        assert_eq!(receipt.revision, 12);
        let snapshot = client
            .get_run_permission_mode(Some("tok"), "run-1", "session-1")
            .await
            .unwrap();
        assert_eq!(snapshot.requested, Some(receipt));
        assert!(snapshot.applied.is_none());
    }

    #[tokio::test]
    async fn wiremock_submit_run_user_intent() {
        let srv = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/chat/runs/run-1/intents"))
            .and(header("authorization", "Bearer tok"))
            .and(body_json(serde_json::json!({
                "intent_id": "intent-1",
                "delivery": "guide_current_run",
                "input": {
                    "content": "stop after next tool call"
                }
            })))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "run_id": "run-1",
                "intent_id": "intent-1",
                "status": "accepted_remote",
                "duplicate": false,
                "event_index": 19
            })))
            .mount(&srv)
            .await;

        let client = ThinClient::new(&srv.uri(), None).unwrap();
        let response = client
            .submit_run_user_intent(
                Some("tok"),
                "run-1",
                &RunUserIntentRequest {
                    intent_id: "intent-1".into(),
                    delivery: astra_turn_types::UserIntentDelivery::GuideCurrentRun,
                    input: serde_json::json!({
                        "content": "stop after next tool call"
                    }),
                },
            )
            .await
            .unwrap();
        assert_eq!(response.run_id, "run-1");
        assert_eq!(response.intent_id, "intent-1");
        assert_eq!(
            response.status,
            astra_turn_types::UserIntentStatus::AcceptedRemote
        );
        assert!(!response.duplicate);
        assert_eq!(response.event_index, 19);
    }

    #[tokio::test]
    async fn wiremock_pause_run() {
        let srv = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/chat/runs/run-1/pause"))
            .and(header("authorization", "Bearer tok"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "run_id": "run-1",
                "status": "paused",
                "previous_status": "running",
                "disposition": "applied"
            })))
            .mount(&srv)
            .await;

        let client = ThinClient::new(&srv.uri(), None).unwrap();
        let v = client.pause_run(Some("tok"), "run-1").await.unwrap();
        assert_eq!(v["status"], "paused");
        assert_eq!(v["previous_status"], "running");
    }

    #[tokio::test]
    async fn wiremock_resume_run() {
        let srv = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/chat/runs/run-1/resume"))
            .and(header("authorization", "Bearer tok"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "run_id": "run-1",
                "status": "running",
                "previous_status": "paused",
                "disposition": "applied"
            })))
            .mount(&srv)
            .await;

        let client = ThinClient::new(&srv.uri(), None).unwrap();
        let value = client.resume_run(Some("tok"), "run-1").await.unwrap();
        assert_eq!(value["status"], "running");
        assert_eq!(value["previous_status"], "paused");
    }

    #[tokio::test]
    async fn wiremock_list_runs() {
        let srv = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/runs"))
            .and(query_param("limit", "25"))
            .and(query_param(
                "after_updated_at",
                "2024-01-02T00:00:00.000000",
            ))
            .and(query_param("after_run_id", "run-0"))
            .and(header("authorization", "Bearer tok"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "runs": [{"run_id": "run-1", "status": "running"}],
                "total": null,
                "limit": 25,
                "next_cursor": {"updated_at": "2024-01-01T00:00:00.000000", "run_id": "run-1"}
            })))
            .mount(&srv)
            .await;

        let client = ThinClient::new(&srv.uri(), None).unwrap();
        let v = client
            .list_runs(
                Some("tok"),
                25,
                Some("2024-01-02T00:00:00.000000"),
                Some("run-0"),
            )
            .await
            .unwrap();
        assert!(v["total"].is_null());
        assert_eq!(v["runs"][0]["run_id"], "run-1");
    }

    #[tokio::test]
    async fn wiremock_stream_run_parses_events() {
        let srv = MockServer::start().await;
        let sse = concat!(
            "data: {\"type\":\"run_started\",\"run_id\":\"run-1\",\"session_id\":\"sess-1\"}\n\n",
            "data: {\"type\":\"run_paused\",\"run_id\":\"run-1\"}\n\n",
            "data: {\"type\":\"run_finished\",\"run_id\":\"run-1\",\"status\":\"completed\"}\n\n",
        );
        Mock::given(method("GET"))
            .and(path("/chat/runs/run-1/stream"))
            .and(query_param("last_index", "0"))
            .and(header("authorization", "Bearer tok"))
            .respond_with(ResponseTemplate::new(200).set_body_string(sse))
            .mount(&srv)
            .await;

        let client = ThinClient::new(&srv.uri(), None).unwrap();
        let evs = client
            .stream_run_collect("run-1", 0, Some("tok"))
            .await
            .unwrap();
        assert_eq!(evs.len(), 3);
        assert!(matches!(
            evs[0],
            StreamEvent::RunStarted {
                ref run_id,
                ref session_id,
            } if run_id.as_deref() == Some("run-1") && session_id.as_deref() == Some("sess-1")
        ));
        assert!(matches!(
            evs[1],
            StreamEvent::RunPaused {
                ref run_id,
            } if run_id.as_deref() == Some("run-1")
        ));
        assert!(matches!(
            evs[2],
            StreamEvent::RunFinished {
                ref run_id,
                ref status,
                ref error,
                ..
            } if run_id.as_deref() == Some("run-1")
                && status.as_deref() == Some("completed")
                && error.is_none()
        ));
    }

    #[tokio::test]
    async fn wiremock_stream_run_replay_is_finite_and_uses_the_durable_cursor() {
        let srv = MockServer::start().await;
        let event = serde_json::json!({
            "type": "explain_analyze",
            "index": 7,
            "schema_version": 1,
            "event_id": "clock-1:2",
            "run_id": "run-1",
            "turn_id": "turn-1",
            "node_id": "turn-1",
            "producer_id": "runtime",
            "clock_domain_id": "clock-1",
            "kind": "turn",
            "label": "User turn",
            "transition": "finished",
            "elapsed_ms": 35,
            "start_elapsed_ms": 0,
            "duration_ms": 35,
            "outcome": "completed"
        });
        Mock::given(method("GET"))
            .and(path("/chat/runs/run-1/stream"))
            .and(query_param("last_index", "6"))
            .and(query_param("replay_only", "true"))
            .and(header("authorization", "Bearer tok"))
            .respond_with(
                ResponseTemplate::new(200).set_body_string(format!("data: {}\n\n", event)),
            )
            .mount(&srv)
            .await;

        let client = ThinClient::new(&srv.uri(), None).unwrap();
        let events = client
            .stream_run_replay_collect("run-1", 6, Some("tok"))
            .await
            .unwrap();
        assert!(matches!(
            events.as_slice(),
            [StreamEvent::ExplainAnalyze(fact)]
                if fact.event_id == "clock-1:2" && fact.duration_ms == Some(35)
        ));
    }

    #[tokio::test]
    async fn wiremock_delegate_run() {
        let srv = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/chat/runs/run-1/delegate"))
            .and(header("authorization", "Bearer tok"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "delegation_id": "deleg-1",
                "status": "running"
            })))
            .mount(&srv)
            .await;

        let client = ThinClient::new(&srv.uri(), None).unwrap();
        let v = client
            .delegate_run(
                Some("tok"),
                "run-1",
                &serde_json::json!({"pattern": "fan_out", "agent_ids": ["a1"]}),
            )
            .await
            .unwrap();
        assert_eq!(v["delegation_id"], "deleg-1");
        assert_eq!(v["status"], "running");
    }

    #[tokio::test]
    async fn wiremock_list_run_delegations() {
        let srv = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/chat/runs/run-1/delegations"))
            .and(header("authorization", "Bearer tok"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "parent_run_id": "run-1",
                "sub_run_ids": ["child-1", "child-2"]
            })))
            .mount(&srv)
            .await;

        let client = ThinClient::new(&srv.uri(), None).unwrap();
        let v = client
            .list_run_delegations(Some("tok"), "run-1")
            .await
            .unwrap();
        assert_eq!(v["parent_run_id"], "run-1");
        assert_eq!(v["sub_run_ids"][0], "child-1");
    }

    #[tokio::test]
    async fn wiremock_pause_run_delegations() {
        let srv = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/chat/runs/run-1/delegations/pause"))
            .and(header("authorization", "Bearer tok"))
            .and(body_json(serde_json::json!({
                "expected_session_id": "session-1"
            })))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "parent_run_id": "run-1",
                "affected": 2
            })))
            .mount(&srv)
            .await;

        let client = ThinClient::new(&srv.uri(), None).unwrap();
        let v = client
            .pause_run_delegations(Some("tok"), "run-1", "session-1")
            .await
            .unwrap();
        assert_eq!(v["parent_run_id"], "run-1");
        assert_eq!(v["affected"], 2);
    }

    #[tokio::test]
    async fn wiremock_resume_run_delegations() {
        let srv = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/chat/runs/run-1/delegations/resume"))
            .and(header("authorization", "Bearer tok"))
            .and(body_json(serde_json::json!({
                "expected_session_id": "session-1"
            })))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "parent_run_id": "run-1",
                "affected": 2
            })))
            .mount(&srv)
            .await;

        let client = ThinClient::new(&srv.uri(), None).unwrap();
        let v = client
            .resume_run_delegations(Some("tok"), "run-1", "session-1")
            .await
            .unwrap();
        assert_eq!(v["parent_run_id"], "run-1");
        assert_eq!(v["affected"], 2);
    }

    #[tokio::test]
    async fn wiremock_save_session_continuation_preserves_server_conflict() {
        let srv = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/sessions/session%252D1/continuation-checkpoint"))
            .and(header("authorization", "Bearer tok"))
            .respond_with(ResponseTemplate::new(409).set_body_string("Session is busy"))
            .expect(1)
            .mount(&srv)
            .await;

        let client = ThinClient::new(&srv.uri(), None).unwrap();
        assert!(matches!(
            client.save_session_continuation("tok", "session%2D1").await,
            Err(ThinClientError::Api { status, body })
                if status.as_u16() == 409 && body.contains("Session is busy")
        ));
    }

    #[tokio::test]
    async fn wiremock_post_event_json() {
        let srv = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/events"))
            .and(header("authorization", "Bearer tok"))
            .respond_with(ResponseTemplate::new(201).set_body_json(serde_json::json!({
                "event_id": "event_1",
                "metadata": {
                    "source": "ordinary"
                }
            })))
            .mount(&srv)
            .await;

        let client = ThinClient::new(&srv.uri(), None).unwrap();
        let v = client
            .post_event_json(
                Some("tok"),
                &serde_json::json!({
                    "event_id": "event_1",
                    "session_id": "session-1",
                    "event_type": "ordinary_marker",
                    "content": "{}",
                    "metadata": {
                        "source": "ordinary"
                    }
                }),
            )
            .await
            .unwrap();
        assert_eq!(v["event_id"], "event_1");
        assert_eq!(v["metadata"]["source"], "ordinary");
    }

    #[tokio::test]
    async fn wiremock_post_sync_outbox_events_json() {
        let srv = MockServer::start().await;
        let batch = SyncOutboxEventBatch::new(vec![serde_json::json!({
            "event_id": "sync_evt_1",
            "session_id": "session-1",
            "event_type": "sync_marker",
            "content": "{}",
            "metadata": {
                "sync_outbox": {
                    "payload_hash": "sha256:abc"
                }
            }
        })]);
        let body = serde_json::to_value(&batch).unwrap();
        Mock::given(method("POST"))
            .and(path("/sync/outbox/events"))
            .and(header("authorization", "Bearer tok"))
            .and(header(
                "x-astra-sync-outbox-signature",
                sync_outbox_request_signature("tok", &body),
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "schema_version": 1,
                "acks": [{
                    "record_id": "sync_evt_1",
                    "payload_hash": "sha256:abc",
                    "ingestion_status": "created"
                }],
                "rejections": []
            })))
            .mount(&srv)
            .await;

        let client = ThinClient::new(&srv.uri(), None).unwrap();
        let ack = client
            .post_sync_outbox_events_json(Some("tok"), &batch)
            .await
            .unwrap();
        assert_eq!(ack.acks.len(), 1);
        assert!(ack.acks[0].matches("sync_evt_1", "sha256:abc"));
    }

    #[tokio::test]
    async fn wiremock_reconcile_sync_outbox_events_json() {
        let srv = MockServer::start().await;
        let request =
            SyncOutboxReconcileRequest::new(vec!["sync_evt_1".to_string(), "missing".to_string()]);
        let body = serde_json::to_value(&request).unwrap();
        Mock::given(method("POST"))
            .and(path("/sync/outbox/events/reconcile"))
            .and(header("authorization", "Bearer tok"))
            .and(header(
                "x-astra-sync-outbox-signature",
                sync_outbox_request_signature("tok", &body),
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "schema_version": 1,
                "acks": [{
                    "record_id": "sync_evt_1",
                    "payload_hash": "sha256:abc",
                    "ingestion_status": "idempotent_replay"
                }],
                "rejections": []
            })))
            .expect(1)
            .mount(&srv)
            .await;

        let client = ThinClient::new(&srv.uri(), None).unwrap();
        let ack = client
            .reconcile_sync_outbox_events_json(Some("tok"), &request)
            .await
            .unwrap();
        assert_eq!(ack.acks.len(), 1);
        assert!(ack.acks[0].matches("sync_evt_1", "sha256:abc"));
    }

    #[tokio::test]
    async fn wiremock_post_tool_result_sends_edge_header() {
        let srv = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/tools/result"))
            .and(header("x-astra-edge-id", "edge-abc"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"ok": true})))
            .mount(&srv)
            .await;

        let client = ThinClient::new(&srv.uri(), None).unwrap();
        let body = ToolResultRequest::new_with_hash(crate::protocol::ToolResultRequestParts {
            session_id: "sess-1".into(),
            run_id: "run-1".into(),
            turn_chain_id: "chain-1".into(),
            request_id: "tr-1".into(),
            edge_agent_id: "edge-abc".into(),
            status: "completed".into(),
            output: "out".into(),
            duration_ms: 12,
            tool_result_fields: None,
        });
        let v = client
            .post_tool_result(
                Some("tok"),
                Some("edge-abc"),
                &body,
                ToolResultDelivery {
                    budget: Duration::from_secs(5),
                    owner_current: &|| true,
                    cancel: None,
                    previous_attempt: false,
                },
            )
            .await
            .unwrap();
        assert!(v.is_null(), "callbacks acknowledge by successful status");
    }

    #[derive(Debug)]
    struct DelayedCallbackBearer(Option<Duration>);

    impl BearerProvider for DelayedCallbackBearer {
        fn token(&self) -> futures_util::future::BoxFuture<'_, Result<String, ThinClientError>> {
            Box::pin(async move {
                match self.0 {
                    Some(delay) => tokio::time::sleep(delay).await,
                    None => std::future::pending().await,
                }
                Ok("synthetic-token".into())
            })
        }
    }

    #[tokio::test]
    async fn tool_result_delivery_budget_includes_bearer_provider() {
        let server = MockServer::start().await;
        let body = ToolResultRequest::new_with_hash(crate::protocol::ToolResultRequestParts {
            session_id: "session".into(),
            run_id: "run".into(),
            turn_chain_id: "turn".into(),
            request_id: "request".into(),
            edge_agent_id: "edge".into(),
            status: "completed".into(),
            output: "result".into(),
            duration_ms: 1,
            tool_result_fields: None,
        });
        for delay in [None, Some(Duration::from_millis(150))] {
            let client = ThinClient::new(&server.uri(), None)
                .unwrap()
                .with_bearer_provider(std::sync::Arc::new(DelayedCallbackBearer(delay)));
            let result = tokio::time::timeout(
                Duration::from_secs(1),
                client.post_tool_result(
                    None,
                    Some("edge"),
                    &body,
                    ToolResultDelivery {
                        budget: Duration::from_millis(30),
                        owner_current: &|| true,
                        cancel: None,
                        previous_attempt: false,
                    },
                ),
            )
            .await
            .expect("credential acquisition must obey the delivery deadline");
            assert!(matches!(
                result,
                Err(ThinClientError::CallbackDeadlineExpired)
            ));
        }
        assert!(server.received_requests().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn tool_result_retry_bearer_failure_preserves_previous_error() {
        #[derive(Debug)]
        struct RetryBearer {
            calls: std::sync::atomic::AtomicUsize,
            waiting: tokio::sync::Notify,
            fail: bool,
        }
        impl BearerProvider for RetryBearer {
            fn token(
                &self,
            ) -> futures_util::future::BoxFuture<'_, Result<String, ThinClientError>> {
                Box::pin(async move {
                    if self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                        return Ok("synthetic-token".into());
                    }
                    self.waiting.notify_one();
                    if self.fail {
                        Err(ThinClientError::InvalidAuthHeader)
                    } else {
                        std::future::pending().await
                    }
                })
            }
        }
        for fail in [false, true] {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/tools/result"))
                .respond_with(ResponseTemplate::new(503))
                .expect(1)
                .mount(&server)
                .await;
            let provider = std::sync::Arc::new(RetryBearer {
                calls: std::sync::atomic::AtomicUsize::new(0),
                waiting: tokio::sync::Notify::new(),
                fail,
            });
            let client = ThinClient::new(&server.uri(), None)
                .unwrap()
                .with_bearer_provider(provider.clone());
            let body = ToolResultRequest::new_with_hash(crate::protocol::ToolResultRequestParts {
                session_id: "session".into(),
                run_id: "run".into(),
                turn_chain_id: "turn".into(),
                request_id: "request".into(),
                edge_agent_id: "edge".into(),
                status: "completed".into(),
                output: "result".into(),
                duration_ms: 1,
                tool_result_fields: None,
            });
            let cancel = tokio_util::sync::CancellationToken::new();
            let post = client.post_tool_result_with_policy(
                None,
                Some("edge"),
                &body,
                Duration::from_secs(2),
                Duration::from_millis(1),
                ToolResultDelivery {
                    budget: Duration::from_secs(5),
                    owner_current: &|| true,
                    cancel: Some(&cancel),
                    previous_attempt: false,
                },
            );
            tokio::pin!(post);
            if !fail {
                tokio::time::timeout(Duration::from_secs(2), async {
                    tokio::select! {
                        _ = provider.waiting.notified() => {},
                        result = &mut post => panic!("retry must wait for credentials: {result:?}"),
                    }
                })
                .await
                .expect("retry must reach the credential provider");
                cancel.cancel();
            }
            let error = tokio::time::timeout(Duration::from_secs(2), post)
                .await
                .unwrap()
                .unwrap_err();
            if fail {
                match error {
                    ThinClientError::CallbackRetryAuthFailed { previous, auth } => {
                        assert!(
                            matches!(*previous, ThinClientError::Api { status, .. } if status.as_u16() == 503)
                        );
                        assert!(matches!(*auth, ThinClientError::InvalidAuthHeader));
                    }
                    error => panic!("both observed causes must survive: {error:?}"),
                }
            } else {
                assert!(
                    matches!(error, ThinClientError::Api { status, .. } if status.as_u16() == 503)
                );
            }
            assert_eq!(server.received_requests().await.unwrap().len(), 1);
        }
    }

    #[tokio::test]
    async fn tool_result_delivery_retries_only_transient_failures_with_identical_payload() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        for first_status in [500, 429, 409] {
            let server = MockServer::start().await;
            let count = Arc::new(AtomicUsize::new(0));
            let replies = Arc::clone(&count);
            Mock::given(method("POST"))
                .and(path("/tools/result"))
                .respond_with(move |_: &wiremock::Request| {
                    let status = if replies.fetch_add(1, Ordering::SeqCst) == 0 {
                        first_status
                    } else {
                        200
                    };
                    ResponseTemplate::new(status)
                })
                .mount(&server)
                .await;
            let body = ToolResultRequest::new_with_hash(crate::protocol::ToolResultRequestParts {
                session_id: "session".into(),
                run_id: "run".into(),
                turn_chain_id: "turn".into(),
                request_id: "request".into(),
                edge_agent_id: "edge".into(),
                status: "completed".into(),
                output: "actual tool output".into(),
                duration_ms: 12,
                tool_result_fields: None,
            });
            let client = ThinClient::new(&server.uri(), None).unwrap();
            let result = client
                .post_tool_result_with_policy(
                    Some("tok"),
                    Some("edge"),
                    &body,
                    Duration::from_secs(1),
                    Duration::from_millis(5),
                    ToolResultDelivery {
                        budget: Duration::from_secs(2),
                        owner_current: &|| true,
                        cancel: None,
                        previous_attempt: false,
                    },
                )
                .await;
            let requests = server.received_requests().await.unwrap();
            if first_status == 409 {
                assert!(
                    matches!(result, Err(ThinClientError::Api { status, .. }) if status.as_u16() == 409)
                );
                assert_eq!(requests.len(), 1);
            } else {
                result.unwrap();
                assert_eq!(requests.len(), 2);
                assert_eq!(requests[0].body, requests[1].body);
                assert_eq!(
                    requests[0].headers.get("x-astra-edge-id"),
                    requests[1].headers.get("x-astra-edge-id")
                );
            }
        }
    }

    #[tokio::test]
    async fn tool_result_delivery_recovers_after_multiple_transient_failures() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let server = MockServer::start().await;
        let attempts = Arc::new(AtomicUsize::new(0));
        let replies = Arc::clone(&attempts);
        Mock::given(method("POST"))
            .and(path("/tools/result"))
            .respond_with(move |_: &wiremock::Request| {
                let status = if replies.fetch_add(1, Ordering::SeqCst) < 2 {
                    503
                } else {
                    200
                };
                ResponseTemplate::new(status)
            })
            .mount(&server)
            .await;
        let body = ToolResultRequest::new_with_hash(crate::protocol::ToolResultRequestParts {
            session_id: "session".into(),
            run_id: "run".into(),
            turn_chain_id: "turn".into(),
            request_id: "request".into(),
            edge_agent_id: "edge".into(),
            status: "completed".into(),
            output: "actual tool output".into(),
            duration_ms: 12,
            tool_result_fields: None,
        });
        let client = ThinClient::new(&server.uri(), None).unwrap();
        client
            .post_tool_result_with_policy(
                Some("tok"),
                Some("edge"),
                &body,
                Duration::from_secs(1),
                Duration::from_millis(1),
                ToolResultDelivery {
                    budget: Duration::from_secs(2),
                    owner_current: &|| true,
                    cancel: None,
                    previous_attempt: false,
                },
            )
            .await
            .unwrap();
        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 3);
        assert!(
            requests
                .iter()
                .all(|request| request.body == requests[0].body)
        );
        assert!(requests.iter().all(|request| {
            request.headers.get("x-astra-edge-id") == requests[0].headers.get("x-astra-edge-id")
        }));
    }

    #[tokio::test]
    async fn tool_result_retry_respects_server_advice_and_deadline() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/tools/result"))
            .respond_with(ResponseTemplate::new(503).insert_header("Retry-After", "10"))
            .expect(1)
            .mount(&server)
            .await;
        let body = ToolResultRequest::new_with_hash(crate::protocol::ToolResultRequestParts {
            session_id: "session".into(),
            run_id: "run".into(),
            turn_chain_id: "turn".into(),
            request_id: "request".into(),
            edge_agent_id: "edge".into(),
            status: "completed".into(),
            output: "actual tool output".into(),
            duration_ms: 12,
            tool_result_fields: None,
        });
        let client = ThinClient::new(&server.uri(), None).unwrap();
        let error = client
            .post_tool_result_with_policy(
                Some("tok"),
                Some("edge"),
                &body,
                Duration::from_secs(1),
                Duration::from_millis(1),
                ToolResultDelivery {
                    budget: Duration::from_millis(200),
                    owner_current: &|| true,
                    cancel: None,
                    previous_attempt: false,
                },
            )
            .await
            .unwrap_err();
        assert!(matches!(error, ThinClientError::Api { status, .. } if status.as_u16() == 503));
        server.verify().await;
    }

    #[tokio::test]
    async fn tool_result_retry_stops_when_the_original_owner_changes() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};

        let server = MockServer::start().await;
        let current = Arc::new(AtomicBool::new(true));
        let switched = Arc::clone(&current);
        Mock::given(method("POST"))
            .and(path("/tools/result"))
            .respond_with(move |_: &wiremock::Request| {
                switched.store(false, Ordering::SeqCst);
                ResponseTemplate::new(500)
            })
            .expect(1)
            .mount(&server)
            .await;
        let body = ToolResultRequest::new_with_hash(crate::protocol::ToolResultRequestParts {
            session_id: "session".into(),
            run_id: "run".into(),
            turn_chain_id: "turn".into(),
            request_id: "request".into(),
            edge_agent_id: "edge".into(),
            status: "completed".into(),
            output: "actual result".into(),
            duration_ms: 1,
            tool_result_fields: None,
        });
        let client = ThinClient::new(&server.uri(), None).unwrap();
        let error = client
            .post_tool_result_with_policy(
                Some("tok"),
                Some("edge"),
                &body,
                Duration::from_secs(1),
                Duration::from_millis(5),
                ToolResultDelivery {
                    budget: Duration::from_secs(1),
                    owner_current: &|| current.load(Ordering::SeqCst),
                    cancel: None,
                    previous_attempt: false,
                },
            )
            .await
            .unwrap_err();
        match error {
            ThinClientError::CallbackOwnerUnconfirmedAfterAttempt(previous) => {
                assert!(
                    matches!(*previous, ThinClientError::Api { status, .. } if status.as_u16() == 500)
                );
            }
            error => panic!("owner change must retain the observed callback failure: {error:?}"),
        }
        server.verify().await;
    }

    #[tokio::test]
    #[ignore = "65-second local outage recovery test"]
    async fn tool_result_recovers_after_a_long_outage_within_the_issued_budget() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let server = MockServer::start().await;
        let attempts = Arc::new(AtomicUsize::new(0));
        let observed = attempts.clone();
        Mock::given(method("POST"))
            .and(path("/tools/result"))
            .respond_with(move |_: &wiremock::Request| {
                if observed.fetch_add(1, Ordering::SeqCst) == 0 {
                    ResponseTemplate::new(503).insert_header("Retry-After", "65")
                } else {
                    ResponseTemplate::new(200)
                }
            })
            .mount(&server)
            .await;
        let body = ToolResultRequest::new_with_hash(crate::protocol::ToolResultRequestParts {
            session_id: "session".into(),
            run_id: "run".into(),
            turn_chain_id: "turn".into(),
            request_id: "request".into(),
            edge_agent_id: "edge".into(),
            status: "completed".into(),
            output: "actual result".into(),
            duration_ms: 1,
            tool_result_fields: None,
        });
        let client = ThinClient::new(&server.uri(), None).unwrap();
        let started = tokio::time::Instant::now();
        client
            .post_tool_result(
                Some("tok"),
                Some("edge"),
                &body,
                ToolResultDelivery {
                    budget: Duration::from_secs(180),
                    owner_current: &|| true,
                    cancel: None,
                    previous_attempt: false,
                },
            )
            .await
            .unwrap();
        assert!(started.elapsed() >= Duration::from_secs(65));
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn tool_result_backoff_does_not_block_other_completed_results() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let server = MockServer::start().await;
        let failed = Arc::new(AtomicUsize::new(0));
        let seen = Arc::clone(&failed);
        Mock::given(method("POST"))
            .and(path("/tools/result"))
            .respond_with(move |request: &wiremock::Request| {
                let body: Value = serde_json::from_slice(&request.body).unwrap();
                if body["request_id"] == "healthy" {
                    ResponseTemplate::new(200)
                } else {
                    seen.fetch_add(1, Ordering::SeqCst);
                    ResponseTemplate::new(503).insert_header("Retry-After", "10")
                }
            })
            .mount(&server)
            .await;
        let client = ThinClient::new(&server.uri(), None).unwrap();
        let body = |request_id: &str| {
            ToolResultRequest::new_with_hash(crate::protocol::ToolResultRequestParts {
                session_id: "session".into(),
                run_id: "run".into(),
                turn_chain_id: "turn".into(),
                request_id: request_id.into(),
                edge_agent_id: "edge".into(),
                status: "completed".into(),
                output: "actual result".into(),
                duration_ms: 1,
                tool_result_fields: None,
            })
        };
        let cancel = tokio_util::sync::CancellationToken::new();
        let mut blocked = Vec::new();
        for id in ["failed-a", "failed-b"] {
            let client = client.clone();
            let body = body(id);
            let cancel = cancel.clone();
            blocked.push(tokio::spawn(async move {
                client
                    .post_tool_result(
                        Some("tok"),
                        Some("edge"),
                        &body,
                        ToolResultDelivery {
                            budget: Duration::from_secs(30),
                            owner_current: &|| true,
                            cancel: Some(&cancel),
                            previous_attempt: false,
                        },
                    )
                    .await
            }));
        }
        tokio::time::timeout(Duration::from_secs(1), async {
            while failed.load(Ordering::SeqCst) < 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        tokio::time::timeout(
            Duration::from_secs(1),
            client.post_tool_result(
                Some("tok"),
                Some("edge"),
                &body("healthy"),
                ToolResultDelivery {
                    budget: Duration::from_secs(1),
                    owner_current: &|| true,
                    cancel: None,
                    previous_attempt: false,
                },
            ),
        )
        .await
        .expect("healthy delivery must not wait for sibling backoff")
        .unwrap();
        cancel.cancel();
        for task in blocked {
            assert!(task.await.unwrap().is_err());
        }
    }

    #[tokio::test]
    async fn tool_result_slow_error_body_does_not_delay_sibling() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (arrived, mut arrivals) = tokio::sync::mpsc::unbounded_channel();
        let server = tokio::spawn(async move {
            let mut connections = tokio::task::JoinSet::new();
            for index in 0..2 {
                let (mut stream, _) = listener.accept().await.unwrap();
                let arrived = arrived.clone();
                connections.spawn(async move {
                    let mut request = [0_u8; 2048];
                    let _ = stream.read(&mut request).await.unwrap();
                    if index == 0 {
                        stream.write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 1000\r\n\r\n{").await.unwrap();
                        arrived.send(()).unwrap();
                        tokio::time::sleep(Duration::from_secs(2)).await;
                    } else {
                        stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n").await.unwrap();
                    }
                });
            }
            while connections.join_next().await.is_some() {}
        });
        let client = ThinClient::new(&format!("http://{address}"), None).unwrap();
        let body = |id: &str| {
            ToolResultRequest::new_with_hash(crate::protocol::ToolResultRequestParts {
                session_id: "session".into(),
                run_id: "run".into(),
                turn_chain_id: "turn".into(),
                request_id: id.into(),
                edge_agent_id: "edge".into(),
                status: "completed".into(),
                output: "result".into(),
                duration_ms: 1,
                tool_result_fields: None,
            })
        };
        let slow = {
            let client = client.clone();
            let body = body("slow-a");
            tokio::spawn(async move {
                client
                    .post_tool_result(
                        Some("tok"),
                        Some("edge"),
                        &body,
                        ToolResultDelivery {
                            budget: Duration::from_millis(500),
                            owner_current: &|| true,
                            cancel: None,
                            previous_attempt: false,
                        },
                    )
                    .await
            })
        };
        arrivals.recv().await.unwrap();
        let healthy_body = body("healthy");
        tokio::time::timeout(
            Duration::from_millis(200),
            client.post_tool_result(
                Some("tok"),
                Some("edge"),
                &healthy_body,
                ToolResultDelivery {
                    budget: Duration::from_millis(200),
                    owner_current: &|| true,
                    cancel: None,
                    previous_attempt: false,
                },
            ),
        )
        .await
        .expect("a stalled sibling response must not consume this result's budget")
        .unwrap();
        assert!(slow.await.unwrap().is_err());
        server.abort();
    }

    #[test]
    fn tool_result_backoff_spreads_a_thousand_session_retries() {
        let mut body = ToolResultRequest::new_with_hash(crate::protocol::ToolResultRequestParts {
            session_id: String::new(),
            run_id: "run".into(),
            turn_chain_id: "turn".into(),
            request_id: "request".into(),
            edge_agent_id: "edge".into(),
            status: "completed".into(),
            output: String::new(),
            duration_ms: 0,
            tool_result_fields: None,
        });
        let mut buckets = [0_u32; 10];
        for index in 0..1000 {
            body.session_id = format!("session-{index}");
            let delay = tool_result_retry_delay(&body, 0, Duration::from_secs(5));
            let bucket = ((delay.as_millis() - 2500) / 500) as usize;
            buckets[bucket] += 1;
        }
        assert_eq!(buckets.iter().sum::<u32>(), 1000);
        assert!(buckets.iter().all(|count| *count < 200), "{buckets:?}");
    }

    async fn read_callback_body(stream: &mut tokio::net::TcpStream) -> Vec<u8> {
        use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};

        let mut reader = BufReader::new(stream);
        let mut line = String::new();
        let mut length = None;
        loop {
            line.clear();
            assert_ne!(reader.read_line(&mut line).await.unwrap(), 0);
            if line == "\r\n" {
                break;
            }
            if let Some((key, value)) = line.split_once(':')
                && key.eq_ignore_ascii_case("content-length")
            {
                length = Some(value.trim().parse().unwrap());
            }
        }
        let mut body = vec![0; length.expect("JSON POST has a content length")];
        reader.read_exact(&mut body).await.unwrap();
        body
    }

    #[tokio::test]
    async fn interrupted_interaction_responses_replay_the_identical_answer() {
        use tokio::io::AsyncWriteExt;

        let conflict = r#"{"error_code":"run_interaction_superseded"}"#;
        let queued = serde_json::json!({"ok":true,"queued":true,"request_id":"q"});
        let reply = |status: &str, body: &str, length: usize| {
            format!(
                "HTTP/1.1 {status}\r\nContent-Length: {length}\r\nConnection: close\r\n\r\n{body}"
            )
        };
        let partial_conflict = reply("409 Conflict", &conflict[..5], conflict.len());
        let full_conflict = reply("409 Conflict", conflict, conflict.len());
        let json = queued.to_string();
        let partial_json = reply("200 OK", &json[..5], json.len());
        let full_json = reply("200 OK", &json, json.len());
        let forbidden = reply("403 Forbidden", "denied", 6);
        let close_delimited_json = |status: &str, prefix: &str| {
            format!(
                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n{prefix}"
            )
        };
        let short_409 = close_delimited_json("409 Conflict", &conflict[..5]);
        let unlabelled_409 = short_409.replace("Content-Type: application/json\r\n", "");
        let short_200 = close_delimited_json("200 OK", &json[..5]);
        let empty_200 = close_delimited_json("200 OK", "");
        let unlabelled = |status: &str, prefix: &str| {
            format!("HTTP/1.1 {status}\r\nConnection: close\r\n\r\n{prefix}")
        };
        let blank_200 = unlabelled("200 OK", " \n");
        let empty_409 = unlabelled("409 Conflict", "");
        let approval = paths::APPROVAL_RESPOND;
        let prompt = paths::USER_PROMPT_RESPOND;
        let provider = paths::PROVIDER_INTERACTION_RESPOND;
        let recorded = Err((409, conflict));
        let incomplete = Err((
            409,
            "Conflict receipt interrupted. The outcome is unconfirmed.",
        ));
        let no_headers = Err((
            409,
            "Replay ended before receiving response headers. The outcome is unconfirmed.",
        ));
        for (endpoint, first, second, expected) in [
            (
                approval,
                &partial_conflict,
                full_conflict.as_str(),
                recorded,
            ),
            (prompt, &partial_conflict, &full_conflict, recorded),
            (approval, &partial_json, &full_json, Ok(&queued)),
            (provider, &partial_json, &full_json, Ok(&queued)),
            (provider, &short_200, &full_json, Ok(&queued)),
            (provider, &empty_200, &full_json, Ok(&queued)),
            (provider, &blank_200, &full_json, Ok(&queued)),
            (approval, &empty_409, &full_conflict, recorded),
            (approval, &short_409, &full_conflict, recorded),
            (approval, &unlabelled_409, &full_conflict, recorded),
            (approval, &short_409, &short_409, incomplete),
            (approval, &short_409, "", no_headers),
            (approval, &partial_conflict, &partial_conflict, incomplete),
            (approval, &partial_conflict, "", no_headers),
            (provider, &partial_conflict, &full_json, Ok(&queued)),
            (
                approval,
                &partial_conflict,
                &forbidden,
                Err((403, "denied")),
            ),
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let client =
                ThinClient::new(&format!("http://{}", listener.local_addr().unwrap()), None)
                    .unwrap();
            let replies = [first.clone(), second.to_owned()];
            let server = tokio::spawn(async move {
                let mut requests = Vec::new();
                for reply in replies {
                    let (mut stream, _) = listener.accept().await.unwrap();
                    requests.push(read_callback_body(&mut stream).await);
                    stream.write_all(reply.as_bytes()).await.unwrap();
                    stream.shutdown().await.unwrap();
                }
                assert_eq!(requests[0], requests[1]);
            });
            let mut body = serde_json::json!({"session_id":"s","run_id":"r","request_id":"q"});
            let result = match endpoint {
                paths::APPROVAL_RESPOND => {
                    body["decision"] = "deny".into();
                    client
                        .post_approval(Some("token"), &serde_json::from_value(body).unwrap())
                        .await
                }
                paths::USER_PROMPT_RESPOND => {
                    body["answers"] = serde_json::json!({"choice":"later"});
                    client
                        .post_user_prompt_response(
                            Some("token"),
                            &serde_json::from_value(body).unwrap(),
                        )
                        .await
                }
                _ => {
                    body["payload"] = serde_json::json!({"choice":"later"});
                    client
                        .post_provider_interaction_response(
                            Some("token"),
                            &serde_json::from_value(body).unwrap(),
                        )
                        .await
                }
            };
            let actual = result.as_ref().map_err(|error| match error {
                ThinClientError::Api { status, body } => (status.as_u16(), body.as_str()),
                other => panic!("{endpoint} lost the response status: {other}"),
            });
            assert_eq!(actual, expected, "{endpoint}");
            tokio::time::timeout(Duration::from_secs(5), server)
                .await
                .expect("expected an identical second POST")
                .unwrap();
        }
    }

    #[tokio::test]
    async fn completed_interaction_errors_are_not_replayed() {
        let request = ProviderInteractionRespondRequest {
            request_id: "question".into(),
            session_id: "session".into(),
            run_id: "run".into(),
            cancelled: true,
            payload: None,
        };
        for (status, body) in [
            (409, "already settled".to_owned()),
            (409, "x".repeat(CALLBACK_ERROR_BODY_LIMIT)),
            (409, "x".repeat(CALLBACK_ERROR_BODY_LIMIT + 1)),
            (200, "{".to_owned()),
            (200, "x".repeat(CALLBACK_ERROR_BODY_LIMIT + 1)),
        ] {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path(paths::PROVIDER_INTERACTION_RESPOND))
                .respond_with(ResponseTemplate::new(status).set_body_string(&body))
                .expect(1)
                .mount(&server)
                .await;
            let client = ThinClient::new(&server.uri(), None).unwrap();
            let error = client
                .post_provider_interaction_response(Some("token"), &request)
                .await
                .unwrap_err();
            match error {
                ThinClientError::Api {
                    status: received,
                    body: diagnostic,
                } if status == 409 => {
                    assert_eq!(received, reqwest::StatusCode::CONFLICT);
                    if body.len() > CALLBACK_ERROR_BODY_LIMIT {
                        assert_eq!(
                            diagnostic,
                            format!(
                                "Conflict receipt exceeded the {CALLBACK_ERROR_BODY_LIMIT} byte limit. The outcome is unconfirmed."
                            )
                        );
                    } else {
                        assert_eq!(diagnostic, body);
                    }
                }
                ThinClientError::Json(_) => assert_eq!(body, "{"),
                ThinClientError::ResponseTooLarge { limit } if status == 200 => {
                    assert!(body.len() > limit)
                }
                other => panic!("unexpected callback error: {other:?}"),
            }
            server.verify().await;
        }
    }

    #[tokio::test]
    async fn approval_callback_timeout_is_bounded_and_retries_identical_request() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (request_tx, mut request_rx) = tokio::sync::mpsc::unbounded_channel();
        let server = tokio::spawn(async move {
            for _ in 0..2 {
                let (mut stream, _) = listener.accept().await.unwrap();
                let request_tx = request_tx.clone();
                tokio::spawn(async move {
                    let _ = request_tx.send(read_callback_body(&mut stream).await);
                    tokio::time::sleep(Duration::from_secs(5)).await;
                });
            }
        });
        let client = ThinClient::new(&format!("http://{address}"), None).unwrap();
        let body = ApprovalRespondRequest {
            request_id: "approval-1".into(),
            decision: crate::protocol::ApprovalDecision::Allow,
            reason: None,
            session_id: "session-1".into(),
            run_id: "run-1".into(),
            tool_name: Some("bash".into()),
            approval_kind: Some(crate::protocol::ApprovalKind::Standard),
        };
        let started = std::time::Instant::now();

        let error = client
            .post_interaction_response(
                || client.auth_headers_for(Some("tok")),
                paths::APPROVAL_RESPOND,
                &body.request_id,
                &body,
                InteractionReceipt::Json,
                Duration::from_millis(250),
            )
            .await
            .expect_err("both response-header waits should time out");

        assert!(error.is_transport(), "{error}");
        assert!(started.elapsed() < Duration::from_secs(2));
        let first = tokio::time::timeout(Duration::from_secs(1), request_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let second = tokio::time::timeout(Duration::from_secs(1), request_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first, second, "one bounded identical retry is required");
        server.await.unwrap();
    }

    #[tokio::test]
    async fn approval_callback_does_not_confirm_a_stalled_receipt() {
        use tokio::io::AsyncWriteExt as _;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            read_callback_body(&mut stream).await;
            stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 100\r\n\r\n").await.unwrap();
            tokio::time::sleep(Duration::from_secs(5)).await;
        });
        let client = ThinClient::new(&format!("http://{address}"), None).unwrap();
        let body = ApprovalRespondRequest {
            request_id: "approval-2".into(),
            decision: crate::protocol::ApprovalDecision::Allow,
            reason: None,
            session_id: "session-1".into(),
            run_id: "run-1".into(),
            tool_name: Some("bash".into()),
            approval_kind: Some(crate::protocol::ApprovalKind::Standard),
        };

        let result = tokio::time::timeout(
            Duration::from_secs(1),
            client.post_interaction_response(
                || client.auth_headers_for(Some("tok")),
                paths::APPROVAL_RESPOND,
                &body.request_id,
                &body,
                InteractionReceipt::Json,
                Duration::from_millis(150),
            ),
        )
        .await
        .expect("approval receipt read must observe the HTTP deadline")
        .expect_err("status alone cannot confirm an incomplete receipt");

        assert!(
            result.is_transport() || matches!(result, ThinClientError::CallbackDeadlineExpired)
        );
        server.abort();
    }

    #[tokio::test]
    async fn wiremock_get_url_absolute() {
        let srv = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/mem/health"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&srv)
            .await;

        let client = ThinClient::new(&srv.uri(), None).unwrap();
        let url = format!("{}/mem/health", srv.uri().as_str().trim_end_matches('/'));
        let r = client.get_url(&url).await.unwrap();
        assert!(r.status().is_success());
    }

    #[tokio::test]
    async fn wiremock_model_catalog_cursor_is_encoded_as_seek_query() {
        let srv = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/models"))
            .and(query_param("after_provider", "bedrock/openai"))
            .and(query_param("after_name", "model two"))
            .and(query_param("after_offering_id", "offer/2"))
            .and(query_param("purpose", "typed_judgment"))
            .and(header(
                "x-astra-model-catalog-features",
                "genesis-reasoning-efforts",
            ))
            .and(header(
                astra_server_types::MODEL_CATALOG_VERSION_HEADER,
                astra_server_types::MODEL_CATALOG_VERSION,
            ))
            .and(header("authorization", "Bearer t"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "items": [],
                "next_cursor": null,
                "limit": 1,
                "total": 1,
                "catalog_revision": "sha256:test"
            })))
            .mount(&srv)
            .await;

        let client = ThinClient::new(&srv.uri(), None).unwrap();
        let response = client
            .get_models_page_response_timeout(
                "t",
                Duration::from_secs(1),
                Some(("bedrock/openai", "model two", "offer/2")),
                astra_core::model_wire::purpose::ModelCatalogPurpose::TypedJudgment,
            )
            .await
            .unwrap();
        assert!(response.status().is_success());
    }

    #[tokio::test]
    async fn wiremock_model_access_negotiates_catalog_format_on_every_page() {
        let srv = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/model-access"))
            .and(header(
                "x-astra-model-catalog-features",
                "genesis-reasoning-efforts",
            ))
            .and(header(
                astra_server_types::MODEL_CATALOG_VERSION_HEADER,
                astra_server_types::MODEL_CATALOG_VERSION,
            ))
            .and(query_param("after_offering_id", "offer/2"))
            .respond_with(ResponseTemplate::new(200))
            .expect(1)
            .mount(&srv)
            .await;
        let client = ThinClient::new(&srv.uri(), None).unwrap();
        let response = client
            .get_model_access_page_response_timeout(
                "t",
                Duration::from_secs(1),
                Some(("openai", "model two", "offer/2")),
            )
            .await
            .unwrap();
        assert!(response.status().is_success());
    }

    #[tokio::test]
    async fn chat_stream_non_ok_status_yields_error() {
        let srv = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/chat/stream"))
            .respond_with(ResponseTemplate::new(401).set_body_string("unauthorized"))
            .mount(&srv)
            .await;

        let client = ThinClient::new(&srv.uri(), None).unwrap();
        let err = client
            .chat_stream_collect(&ChatStreamRequest::new("x", "test-model"), None)
            .await
            .unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("401"), "{msg}");
    }

    #[tokio::test]
    async fn wiremock_agents_edge_register_typed_body() {
        let srv = MockServer::start().await;
        let capabilities =
            crate::edge::edge_runtime_environment_capabilities("agent-logical", "/workspace/app");
        Mock::given(method("POST"))
            .and(path("/agents/edge"))
            .and(header("authorization", "Bearer t"))
            .and(header("x-astra-edge-id", "transport-1"))
            .and(body_json(serde_json::json!({
                "edge_agent_id": "agent-logical",
                "hostname": "host-a",
                "worktree_path": "/workspace/app",
                "capabilities": capabilities,
            })))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"ok": true})))
            .mount(&srv)
            .await;

        let client = ThinClient::new(&srv.uri(), None).unwrap();
        let body = EdgeRegisterRequest {
            edge_agent_id: "agent-logical".into(),
            hostname: Some("host-a".into()),
            worktree_path: Some("/workspace/app".into()),
            materialization_id: None,
            capabilities: Some(crate::edge::edge_runtime_environment_capabilities(
                "agent-logical",
                "/workspace/app",
            )),
        };
        let v = client
            .post_agents_edge_register(Some("t"), Some("transport-1"), &body)
            .await
            .unwrap();
        assert_eq!(v["ok"], true);
    }

    #[tokio::test]
    async fn wiremock_agents_edge_heartbeat_round_trips_typed_reconciliation_contract() {
        let srv = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/agents/edge/heartbeat"))
            .and(header("authorization", "Bearer t"))
            .and(header("x-astra-edge-id", "transport-1"))
            .and(body_json(serde_json::json!({
                "edge_agent_id": "edge-1",
                "pending_request_count": 2,
                "last_seen_request_ids": ["invocation-2"]
            })))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "ok": true,
                "user_id": "user-1",
                "edge_id": "transport-1",
                "edge_agent_id": "edge-1",
                "unresolved_request_ids": ["invocation-1"],
                "replay_policy": "durable_result_reconciliation_required",
                "ack_request_ids": ["invocation-2"]
            })))
            .mount(&srv)
            .await;

        let client = ThinClient::new(&srv.uri(), None).unwrap();
        let response = client
            .post_agents_edge_heartbeat(
                Some("t"),
                Some("transport-1"),
                &EdgeHeartbeatRequest {
                    edge_agent_id: "edge-1".to_string(),
                    pending_request_count: 2,
                    last_seen_request_ids: vec!["invocation-2".to_string()],
                },
            )
            .await
            .unwrap();

        assert_eq!(
            response.replay_policy,
            crate::protocol::EdgeHeartbeatReplayPolicy::DurableResultReconciliationRequired
        );
        assert_eq!(
            response.unresolved_request_ids,
            vec!["invocation-1".to_string()]
        );
        assert_eq!(response.ack_request_ids, vec!["invocation-2".to_string()]);
    }

    // ── Constructor validation ──────────────────────────────────────────

    #[test]
    fn new_with_valid_url_succeeds() {
        let c = ThinClient::new("https://api.example.com", None);
        assert!(c.is_ok());
    }

    #[test]
    fn new_with_trailing_slash_succeeds() {
        let c = ThinClient::new("https://api.example.com/", None);
        assert!(c.is_ok());
    }

    #[test]
    fn new_with_invalid_url_returns_error() {
        let err = ThinClient::new("not a url", None).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("invalid base URL"), "{msg}");
    }

    #[test]
    fn new_stores_bearer_token() {
        let c = ThinClient::new("https://x.io", Some("secret".into())).unwrap();
        assert_eq!(c.bearer_token.as_deref(), Some("secret"));
    }

    #[test]
    fn new_without_bearer_token() {
        let c = ThinClient::new("https://x.io", None).unwrap();
        assert!(c.bearer_token.is_none());
    }

    // ── api_origin() trailing-slash handling ─────────────────────────────

    #[test]
    fn api_origin_strips_trailing_slash() {
        let c = ThinClient::new("https://api.example.com/", None).unwrap();
        assert_eq!(c.api_origin(), "https://api.example.com");
    }

    #[test]
    fn api_origin_without_trailing_slash() {
        let c = ThinClient::new("https://api.example.com", None).unwrap();
        // Url::parse adds a trailing slash for scheme://host, so api_origin strips it
        assert!(!c.api_origin().ends_with('/'));
    }

    // ── bearer_headers() ────────────────────────────────────────────────

    #[test]
    fn bearer_headers_format() {
        let h = ThinClient::bearer_headers("my-tok").unwrap();
        assert_eq!(
            h.get(header::AUTHORIZATION).unwrap().to_str().unwrap(),
            "Bearer my-tok"
        );
    }

    #[test]
    fn bearer_headers_rejects_non_ascii_token() {
        // Header values must be visible ASCII; newlines are rejected.
        let res = ThinClient::bearer_headers("bad\ntoken");
        assert!(res.is_err());
    }

    // ── Error paths via wiremock ─────────────────────────────────────────

    #[tokio::test]
    async fn wiremock_401_returns_api_error() {
        let srv = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/health"))
            .respond_with(ResponseTemplate::new(401).set_body_string("unauthorized"))
            .mount(&srv)
            .await;

        let client = ThinClient::new(&srv.uri(), None).unwrap();
        let err = client
            .get_bearer_path_query_text("tok", "/health", &[])
            .await
            .unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("401"), "{msg}");
        assert!(msg.contains("unauthorized"), "{msg}");
    }

    #[tokio::test]
    async fn wiremock_500_returns_api_error() {
        let srv = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/sessions"))
            .respond_with(ResponseTemplate::new(500).set_body_string("internal server error"))
            .mount(&srv)
            .await;

        let client = ThinClient::new(&srv.uri(), Some("tok".into())).unwrap();
        let err = client
            .create_session(
                None,
                &SessionCreateRequest {
                    title: Some("t".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("500"), "{msg}");
    }

    #[tokio::test]
    async fn wiremock_empty_body_returns_null() {
        let srv = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/sessions"))
            .respond_with(ResponseTemplate::new(200).set_body_string(""))
            .mount(&srv)
            .await;

        let client = ThinClient::new(&srv.uri(), Some("tok".into())).unwrap();
        let v = client
            .create_session(
                None,
                &SessionCreateRequest {
                    title: Some("t".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert!(v.is_null(), "expected Null for empty body, got {v}");
    }

    // ── Bearer override precedence ──────────────────────────────────────

    #[tokio::test]
    async fn bearer_override_takes_precedence_over_default() {
        let srv = MockServer::start().await;
        // Only match when the override token is used
        Mock::given(method("POST"))
            .and(path("/chat/stream"))
            .and(header("authorization", "Bearer override-tok"))
            .respond_with(ResponseTemplate::new(200).set_body_string(concat!(
                "data: {\"type\":\"text_delta\",\"content\":\"ok\"}\n\n",
                "data: {\"type\":\"turn_complete\"}\n\n"
            )))
            .expect(1)
            .mount(&srv)
            .await;

        let client = ThinClient::new(&srv.uri(), Some("default-tok".into())).unwrap();
        let req = ChatStreamRequest::new("hi", "test-model");
        let evs = client
            .chat_stream_collect(&req, Some("override-tok"))
            .await
            .unwrap();
        assert_eq!(evs.len(), 2);
    }

    #[tokio::test]
    async fn default_bearer_used_when_no_override() {
        let srv = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/chat/stream"))
            .and(header("authorization", "Bearer default-tok"))
            .respond_with(ResponseTemplate::new(200).set_body_string(concat!(
                "data: {\"type\":\"text_delta\",\"content\":\"ok\"}\n\n",
                "data: {\"type\":\"turn_complete\"}\n\n"
            )))
            .expect(1)
            .mount(&srv)
            .await;

        let client = ThinClient::new(&srv.uri(), Some("default-tok".into())).unwrap();
        let req = ChatStreamRequest::new("hi", "test-model");
        let evs = client.chat_stream_collect(&req, None).await.unwrap();
        assert_eq!(evs.len(), 2);
    }

    #[tokio::test]
    async fn chat_stream_eof_without_terminal_is_an_error() {
        let srv = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/chat/stream"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_string("data: {\"type\":\"text_delta\",\"content\":\"partial\"}\n\n"),
            )
            .mount(&srv)
            .await;

        let client = ThinClient::new(&srv.uri(), None).unwrap();
        let error = client
            .chat_stream_collect(&ChatStreamRequest::new("hi", "test-model"), None)
            .await
            .expect_err("a partial stream must not look like a completed turn");
        assert!(error.to_string().contains("terminal event"));
    }

    #[tokio::test]
    async fn chat_stream_preserves_valid_eof_terminal_and_rejects_malformed_tail() {
        for (tail, expected) in [
            (
                "\u{feff}data: {\"type\":\"run_finished\",\"run_id\":\"r\",\"status\":\"failed\"}",
                true,
            ),
            ("data: {\"type\":\"run_finished\"", false),
        ] {
            let srv = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/chat/stream"))
                .respond_with(ResponseTemplate::new(200).set_body_string(tail))
                .mount(&srv)
                .await;
            let client = ThinClient::new(&srv.uri(), None).unwrap();
            let result = client
                .chat_stream_collect(&ChatStreamRequest::new("hi", "m"), None)
                .await;
            if expected {
                assert!(
                    matches!(result.unwrap().as_slice(), [StreamEvent::RunFinished { status: Some(status), .. }] if status == "failed")
                );
            } else {
                assert!(result.is_err());
            }
        }
    }

    #[tokio::test]
    async fn done_finishes_control_stream_without_waiting_for_transport_close() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        for terminal in [true, false] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let server = tokio::spawn(async move {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = [0; 2048];
                let _ = socket.read(&mut request).await.unwrap();
                let body = if terminal {
                    "data: {\"type\":\"turn_complete\"}\n\ndata: [DONE]\n\n"
                } else {
                    "data: [DONE]\n\n"
                };
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n{:x}\r\n{}\r\n",
                    body.len(),
                    body
                );
                socket.write_all(response.as_bytes()).await.unwrap();
                std::future::pending::<()>().await;
            });
            let url = Url::parse(&format!("http://{addr}/")).unwrap();
            let response = streaming_http_client(&url)
                .unwrap()
                .get(url)
                .send()
                .await
                .unwrap();
            let mut events = classified_sse_response(response);
            let result = tokio::time::timeout(Duration::from_secs(2), async {
                let mut collected = Vec::new();
                while let Some(event) = events.next().await {
                    collected.push(event);
                }
                collected
            })
            .await
            .expect("DONE must not wait for the server to close");
            if terminal {
                assert!(matches!(
                    result.as_slice(),
                    [Ok(StreamEvent::TurnComplete { .. })]
                ));
            } else {
                assert!(matches!(
                    result.as_slice(),
                    [Err(ThinClientError::SseParse(_))]
                ));
            }
            server.abort();
        }
    }

    // ── 429 retry logic ─────────────────────────────────────────────────

    #[tokio::test]
    async fn retry_429_succeeds_on_second_attempt() {
        let _guard = set_test_retry_sleep_ms(0);
        let srv = MockServer::start().await;
        // First call → 429, second call → 200
        Mock::given(method("POST"))
            .and(path("/chat/stream"))
            .and(header("authorization", "Bearer t"))
            .respond_with(ResponseTemplate::new(429).set_body_string("rate limited"))
            .up_to_n_times(1)
            .mount(&srv)
            .await;
        Mock::given(method("POST"))
            .and(path("/chat/stream"))
            .and(header("authorization", "Bearer t"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header(
                        astra_server_types::AGENT_INTERACTION_API_MAJOR_HEADER,
                        astra_server_types::AGENT_INTERACTION_API_MAJOR,
                    )
                    .set_body_string("ok"),
            )
            .mount(&srv)
            .await;

        let client = ThinClient::new(&srv.uri(), None).unwrap();
        let payload = serde_json::json!({"msg": "hello"});
        let resp = client
            .post_developer_loop_retry_429("t", &payload, 3, true)
            .await
            .unwrap();
        assert_eq!(resp.status().as_u16(), 200);
        // No Retry-After header → fell back to the default exponential backoff
        // for attempt 0: `2u64 << 0` == 2s.
        assert_eq!(last_retry_sleep_secs(), Some(2));
    }

    #[tokio::test]
    async fn retry_429_exhausts_all_attempts() {
        let srv = MockServer::start().await;
        // Always return 429
        Mock::given(method("POST"))
            .and(path("/chat/stream"))
            .respond_with(ResponseTemplate::new(429).set_body_string("rate limited"))
            .mount(&srv)
            .await;

        let client = ThinClient::new(&srv.uri(), None).unwrap();
        let payload = serde_json::json!({"msg": "hello"});
        // With max_attempts=1, there is no retry — the 429 response is returned as-is.
        let resp = client
            .post_developer_loop_retry_429("t", &payload, 1, true)
            .await
            .unwrap();
        assert_eq!(resp.status().as_u16(), 429);
    }

    #[tokio::test]
    async fn retry_429_returns_ok_on_non_429_immediately() {
        let srv = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/chat/stream"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header(
                        astra_server_types::AGENT_INTERACTION_API_MAJOR_HEADER,
                        astra_server_types::AGENT_INTERACTION_API_MAJOR,
                    )
                    .set_body_string("ok"),
            )
            .expect(1)
            .mount(&srv)
            .await;

        let client = ThinClient::new(&srv.uri(), None).unwrap();
        let payload = serde_json::json!({"msg": "hello"});
        let resp = client
            .post_developer_loop_retry_429("t", &payload, 5, true)
            .await
            .unwrap();
        assert_eq!(resp.status().as_u16(), 200);
    }

    #[tokio::test]
    async fn developer_loop_rejects_a_server_without_the_interaction_contract() {
        let srv = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/chat/stream"))
            .respond_with(ResponseTemplate::new(200).set_body_string("stale server"))
            .mount(&srv)
            .await;

        let client = ThinClient::new(&srv.uri(), None).unwrap();
        let error = client
            .post_developer_loop("t", &serde_json::json!({"msg": "hello"}))
            .await
            .expect_err("missing protocol header must fail before SSE consumption");

        assert!(matches!(
            error,
            ThinClientError::IncompatibleRuntime { ref actual, .. } if actual == "missing"
        ));
        assert!(error.to_string().contains("restart or upgrade"));
    }

    #[tokio::test]
    async fn developer_loop_rejects_a_stale_interaction_contract_before_sse() {
        let srv = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/chat/stream"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header(astra_server_types::AGENT_INTERACTION_API_MAJOR_HEADER, "1")
                    .set_body_string("stale server"),
            )
            .mount(&srv)
            .await;

        let client = ThinClient::new(&srv.uri(), None).unwrap();
        let error = client
            .post_developer_loop("t", &serde_json::json!({"msg": "hello"}))
            .await
            .expect_err("stale protocol must fail before SSE consumption");
        assert!(matches!(
            error,
            ThinClientError::IncompatibleRuntime { ref expected, ref actual }
                if expected == "3" && actual == "1"
        ));
    }

    // ── parse_retry_after tests ─────────────────────────────────────────

    #[test]
    fn parse_retry_after_valid_integer() {
        let mut headers = HeaderMap::new();
        headers.insert("retry-after", HeaderValue::from_static("5"));
        assert_eq!(parse_retry_after(&headers, std::time::UNIX_EPOCH), Some(5));
    }

    #[test]
    fn parse_retry_after_preserves_long_delays() {
        let mut headers = HeaderMap::new();
        headers.insert("retry-after", HeaderValue::from_static("999"));
        assert_eq!(
            parse_retry_after(&headers, std::time::UNIX_EPOCH),
            Some(999)
        );
    }

    #[test]
    fn parse_retry_after_clamps_zero_to_one() {
        let mut headers = HeaderMap::new();
        headers.insert("retry-after", HeaderValue::from_static("0"));
        assert_eq!(parse_retry_after(&headers, std::time::UNIX_EPOCH), Some(1));
    }

    #[test]
    fn parse_retry_after_missing_header() {
        let headers = HeaderMap::new();
        assert_eq!(parse_retry_after(&headers, std::time::UNIX_EPOCH), None);
    }

    #[test]
    fn parse_retry_after_non_numeric() {
        let mut headers = HeaderMap::new();
        headers.insert("retry-after", HeaderValue::from_static("not a date"));
        assert_eq!(parse_retry_after(&headers, std::time::UNIX_EPOCH), None);
    }

    #[test]
    fn parse_retry_after_whitespace_trimmed() {
        let mut headers = HeaderMap::new();
        headers.insert("retry-after", HeaderValue::from_static("  10  "));
        assert_eq!(parse_retry_after(&headers, std::time::UNIX_EPOCH), Some(10));
    }

    #[test]
    fn parse_retry_after_http_date_rounds_up_and_limits_expired_dates() {
        let mut headers = HeaderMap::new();
        headers.insert(
            "retry-after",
            HeaderValue::from_static("Thu, 01 Jan 1970 00:01:40 GMT"),
        );
        let now = std::time::UNIX_EPOCH + Duration::from_millis(90_500);
        assert_eq!(parse_retry_after(&headers, now), Some(10));
        assert_eq!(
            parse_retry_after(&headers, std::time::UNIX_EPOCH + Duration::from_secs(200)),
            Some(1)
        );
    }

    #[test]
    fn parse_retry_after_saturates_integer_overflow() {
        let mut headers = HeaderMap::new();
        headers.insert(
            "retry-after",
            HeaderValue::from_static("18446744073709551616"),
        );
        assert_eq!(
            parse_retry_after(&headers, std::time::UNIX_EPOCH),
            Some(u64::MAX)
        );
    }

    #[tokio::test]
    async fn retry_429_honours_retry_after_header() {
        let _guard = set_test_retry_sleep_ms(0);
        let srv = MockServer::start().await;
        // First call → 429 with Retry-After: 1, second → 200
        Mock::given(method("POST"))
            .and(path("/chat/stream"))
            .respond_with(
                ResponseTemplate::new(429)
                    .insert_header("Retry-After", "1")
                    .set_body_string("rate limited"),
            )
            .up_to_n_times(1)
            .mount(&srv)
            .await;
        Mock::given(method("POST"))
            .and(path("/chat/stream"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header(
                        astra_server_types::AGENT_INTERACTION_API_MAJOR_HEADER,
                        astra_server_types::AGENT_INTERACTION_API_MAJOR,
                    )
                    .set_body_string("ok"),
            )
            .mount(&srv)
            .await;

        let client = ThinClient::new(&srv.uri(), None).unwrap();
        let payload = serde_json::json!({"msg": "hello"});
        let resp = client
            .post_developer_loop_retry_429("t", &payload, 3, true)
            .await
            .unwrap();
        assert_eq!(resp.status().as_u16(), 200);
        // The real invariant: the client picked the Retry-After value (1s),
        // not the default exponential backoff for the first 429 (2s).
        assert_eq!(
            last_retry_sleep_secs(),
            Some(1),
            "Retry-After: 1 should be honoured over default exponential backoff"
        );
    }

    #[tokio::test]
    async fn retry_admission_builds_a_fresh_payload_after_rate_limit() {
        let mut ambiguous = false;
        let _guard = set_test_retry_sleep_ms(0);
        let srv = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/chat/stream"))
            .respond_with(ResponseTemplate::new(429).insert_header("Retry-After", "1"))
            .up_to_n_times(1)
            .mount(&srv)
            .await;
        Mock::given(method("POST"))
            .and(path("/chat/stream"))
            .respond_with(ResponseTemplate::new(200).insert_header(
                astra_server_types::AGENT_INTERACTION_API_MAJOR_HEADER,
                astra_server_types::AGENT_INTERACTION_API_MAJOR,
            ))
            .mount(&srv)
            .await;

        let client = ThinClient::new(&srv.uri(), None).unwrap();
        let mut remaining = 60;
        let response = client
            .post_developer_loop_retry_429_with_payload("t", 3, true, &mut ambiguous, || {
                let current = remaining;
                remaining -= 20;
                Ok(serde_json::json!({"execution_time_budget": {"remaining_seconds": current}}))
            })
            .await
            .expect("second admission succeeds");
        assert_eq!(response.status().as_u16(), 200);
        assert!(
            ambiguous,
            "successful headers do not yet identify the accepted Run"
        );
        let requests = srv.received_requests().await.expect("request history");
        assert_eq!(requests.len(), 2);
        let budgets = requests
            .iter()
            .map(|request| {
                serde_json::from_slice::<Value>(&request.body)
                    .expect("JSON request")
                    ["execution_time_budget"]["remaining_seconds"]
                    .as_u64()
                    .expect("budget")
            })
            .collect::<Vec<_>>();
        assert_eq!(budgets, [60, 40]);
    }

    #[tokio::test]
    async fn expired_admission_dispatches_no_request() {
        let mut ambiguous = false;
        let srv = MockServer::start().await;
        let client = ThinClient::new(&srv.uri(), None).unwrap();
        let error = client
            .post_developer_loop_retry_429_with_payload("t", 3, true, &mut ambiguous, || {
                Err(ThinClientError::AdmissionDeadlineExpired)
            })
            .await
            .expect_err("expired admission must stop before POST");
        assert!(matches!(error, ThinClientError::AdmissionDeadlineExpired));
        assert_eq!(srv.received_requests().await.unwrap().len(), 0);
    }

    #[tokio::test]
    async fn expired_admission_after_rate_limit_dispatches_no_retry() {
        let mut ambiguous = false;
        let _guard = set_test_retry_sleep_ms(0);
        let srv = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/chat/stream"))
            .respond_with(ResponseTemplate::new(429).insert_header("Retry-After", "1"))
            .mount(&srv)
            .await;
        let client = ThinClient::new(&srv.uri(), None).unwrap();
        let mut attempts = 0;
        let error = client
            .post_developer_loop_retry_429_with_payload("t", 3, true, &mut ambiguous, || {
                attempts += 1;
                if attempts == 1 {
                    Ok(serde_json::json!({"msg": "first attempt"}))
                } else {
                    Err(ThinClientError::AdmissionDeadlineExpired)
                }
            })
            .await
            .expect_err("expired retry must stop before a second POST");
        assert!(matches!(error, ThinClientError::AdmissionDeadlineExpired));
        assert_eq!(attempts, 2);
        assert_eq!(srv.received_requests().await.unwrap().len(), 1);
    }

    #[test]
    fn thin_client_http_stream_connect_timeout_policy_is_bounded() {
        assert_eq!(http_stream_connect_timeout(), Duration::from_secs(60));
        streaming_http_client(&Url::parse("https://astra.example.com").unwrap())
            .expect("streaming HTTP client builder");
    }

    #[test]
    fn authed_text_request_timeout_policy_is_bounded() {
        let timeout = authed_text_request_timeout();
        assert!(
            timeout <= Duration::from_secs(30),
            "authed text requests must stay bounded so callers cannot hang indefinitely"
        );
        assert!(
            timeout >= Duration::from_secs(1),
            "authed text request timeout should not fail healthy calls immediately"
        );
    }

    #[test]
    fn health_request_timeout_policy_is_bounded() {
        let timeout = Duration::from_secs(HEALTH_REQUEST_TIMEOUT_SECS);
        assert!(
            timeout <= Duration::from_secs(10),
            "health probes must fail fast when the control plane is stuck"
        );
        assert!(
            timeout >= Duration::from_secs(1),
            "health probes should leave healthy local servers time to respond"
        );
    }

    // ── HTTP client proxy policy ──────────────────────────────────────────────
    //
    // The SSE chat-turn stream (`post_chat_turn`) and the model-list pre-flight
    // (`get_models_response_timeout`) both use `http_stream`, which is built by
    // `streaming_http_client()`.  Remote endpoints retain proxy-aware routing so
    // that sandbox environments with HTTP_PROXY as the only egress path continue
    // to work.  Loopback endpoints bypass the proxy so local Astra servers and
    // test harnesses cannot be redirected to an infrastructure proxy.

    #[test]
    fn proxy_policy_bypasses_only_process_local_base_urls() {
        for base in [
            "http://localhost:17001",
            "http://api.localhost:17001",
            "http://127.0.0.1:17001",
            "http://127.42.7.9:17001",
            "http://[::1]:17001",
        ] {
            assert!(
                base_is_loopback(&Url::parse(base).unwrap()),
                "{base} must bypass inherited outbound proxies"
            );
        }
        for base in [
            "https://astra.example.com",
            "http://10.0.0.8:17001",
            "http://host.docker.internal:17001",
            "http://notlocalhost:17001",
        ] {
            assert!(
                !base_is_loopback(&Url::parse(base).unwrap()),
                "{base} must retain environment-aware proxy routing"
            );
        }
    }
}
