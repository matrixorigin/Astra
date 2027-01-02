//! In-process delivery of the memory operations Astra sends to Memoria.
//!
//! Callers build one request and validate one reply shape. Only delivery
//! differs, so both memory modes share every scope, receipt and bounds check.

use std::sync::Arc;
use std::time::Duration;

use reqwest::{Method, StatusCode};
use serde_json::{Map, Value, json};

use crate::MemoriaToolTransport;

/// Reserved and unresolvable. A request that bypasses in-process delivery
/// therefore fails instead of reaching some other memory service.
const INLINE_BASE_URL: &str = "http://inline-memory.invalid";
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);

/// One memory operation. GET parameters are strings, as in a query string.
#[derive(Debug, Clone)]
pub struct InlineMemoryRequest {
    pub method: Method,
    pub path: String,
    pub params: Value,
}

/// A JSON document on success, or a plain diagnostic on failure.
#[derive(Debug, Clone)]
pub struct InlineMemoryReply {
    pub status: StatusCode,
    pub body: String,
}

/// Memory operations executed inside the Astra server.
#[async_trait::async_trait]
pub trait InlineMemory: Send + Sync {
    /// Dropping this future must leave no partial write and no reusable
    /// connection with an unread response.
    async fn call(&self, owner: &str, request: InlineMemoryRequest) -> InlineMemoryReply;

    /// Check the storage this backend depends on, without any owner's data.
    async fn health(&self) -> Result<(), String>;
}

impl MemoriaToolTransport {
    /// Authority for an owner whose memory lives in Astra's own database.
    pub fn in_process(owner_user_id: impl Into<String>, backend: Arc<dyn InlineMemory>) -> Self {
        Self {
            base_url: INLINE_BASE_URL.into(),
            credential: String::new(),
            owner_user_id: owner_user_id.into(),
            owner_scoped_master: false,
            inline: Some(backend),
        }
    }

    /// Deliver a request built for this transport. In-process calls take the
    /// owner from this resolved authority, never from request headers.
    pub async fn send(
        &self,
        request: reqwest::RequestBuilder,
    ) -> Result<reqwest::Response, reqwest::Error> {
        let Some(backend) = &self.inline else {
            return request.send().await;
        };
        let request = request.build()?;
        let timeout = request.timeout().copied().unwrap_or(DEFAULT_TIMEOUT);
        let reply = match inline_request(&request) {
            Some(call) => tokio::time::timeout(timeout, backend.call(&self.owner_user_id, call))
                .await
                // A commit may already be in flight. 408 keeps the outcome of
                // a write unknown and counts as an unavailable service.
                .unwrap_or_else(|_| InlineMemoryReply {
                    status: StatusCode::REQUEST_TIMEOUT,
                    body: "memory operation timed out".into(),
                }),
            None => InlineMemoryReply {
                status: StatusCode::BAD_REQUEST,
                body: "invalid memory request".into(),
            },
        };
        let mut response = http::Response::new(reply.body);
        *response.status_mut() = reply.status;
        Ok(response.into())
    }
}

fn inline_request(request: &reqwest::Request) -> Option<InlineMemoryRequest> {
    let params = match request.body() {
        Some(body) => serde_json::from_slice(body.as_bytes()?).ok()?,
        None => Value::Object(
            request
                .url()
                .query_pairs()
                .map(|(key, value)| (key.into_owned(), json!(value)))
                .collect::<Map<_, _>>(),
        ),
    };
    params.is_object().then(|| InlineMemoryRequest {
        method: request.method().clone(),
        path: request.url().path().to_string(),
        params,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Echo(Duration);

    #[async_trait::async_trait]
    impl InlineMemory for Echo {
        async fn call(&self, owner: &str, request: InlineMemoryRequest) -> InlineMemoryReply {
            tokio::time::sleep(self.0).await;
            InlineMemoryReply {
                status: StatusCode::CREATED,
                body: json!({"owner":owner, "path":request.path, "params":request.params})
                    .to_string(),
            }
        }

        async fn health(&self) -> Result<(), String> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn in_process_delivery_uses_the_resolved_owner_and_keeps_status_and_body() {
        let transport = MemoriaToolTransport::in_process("owner", Arc::new(Echo(Duration::ZERO)));
        let url = format!("{}/v1/memories", transport.base_url);
        let client = reqwest::Client::new();
        for (request, params) in [
            (
                client.get(&url).query(&[("session_id", "a b&c")]),
                json!({"session_id":"a b&c"}),
            ),
            (
                client.post(&url).json(&json!({"content":"note"})),
                json!({"content":"note"}),
            ),
            (client.delete(&url), json!({})),
        ] {
            let response = transport
                .send(request.header("X-User-Id", "someone-else"))
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::CREATED);
            let body: Value = response.json().await.unwrap();
            assert_eq!(
                body,
                json!({"owner":"owner", "path":"/v1/memories", "params":params})
            );
        }
        let invalid = transport.send(client.post(&url).body("[]")).await.unwrap();
        assert_eq!(invalid.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn in_process_delivery_honors_the_request_timeout() {
        let transport =
            MemoriaToolTransport::in_process("owner", Arc::new(Echo(Duration::from_secs(60))));
        let request = reqwest::Client::new()
            .get(&transport.base_url)
            .timeout(Duration::from_millis(5));
        let response = transport.send(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::REQUEST_TIMEOUT);
    }
}
