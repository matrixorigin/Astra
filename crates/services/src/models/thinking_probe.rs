//! Persistable, configuration-bound thinking observations. Never probe during
//! model resolution or inference; only explicit model checks perform I/O.
use super::*;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct ThinkingProbeSnapshot {
    revision: u32,
    identity: String,
    protocol: ThinkingProtocol,
    capability: Option<ThinkingCapability>,
    error: Option<String>,
    observed_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    supported_efforts: Option<Vec<String>>,
}

impl ThinkingProbeSnapshot {
    fn is_current(&self, identity: &str, protocol: ThinkingProtocol) -> bool {
        self.revision == ThinkingProtocol::REVISION
            && self.identity == identity
            && self.protocol == protocol
            && (protocol != ThinkingProtocol::ResponsesReasoning
                || (self.error.is_some() && self.capability.is_none())
                || self
                    .supported_efforts
                    .as_ref()
                    .is_some_and(|efforts| !efforts.is_empty()))
    }

    pub(super) fn result(
        &self,
        identity: &str,
        protocol: ThinkingProtocol,
    ) -> Option<ThinkingProbeResult> {
        self.is_current(identity, protocol)
            .then(|| ThinkingProbeResult {
                capability: self.capability.unwrap_or(ThinkingCapability::None),
                error: self.error.clone(),
            })
    }
    pub(super) fn new(
        identity: String,
        protocol: ThinkingProtocol,
        result: &ThinkingProbeResult,
    ) -> Self {
        Self {
            revision: ThinkingProtocol::REVISION,
            identity,
            protocol,
            capability: result.error.is_none().then_some(result.capability),
            error: result.error.clone(),
            observed_at: chrono::Utc::now().to_rfc3339(),
            supported_efforts: None,
        }
    }

    /// A provider catalog declaration is capability evidence, not a behavioral
    /// probe. Bind it to the same configuration-owned storage as observations.
    pub(super) fn declared(
        identity: String,
        protocol: ThinkingProtocol,
        efforts: Vec<String>,
    ) -> Option<Self> {
        if efforts.is_empty() {
            return None;
        }
        let mut snapshot = Self::new(
            identity,
            protocol,
            &ThinkingProbeResult {
                capability: ThinkingCapability::EffortOnly,
                error: None,
            },
        );
        snapshot.supported_efforts = Some(efforts);
        Some(snapshot)
    }

    pub(super) fn with_observed_effort(mut self, effort: &str) -> Self {
        if self.protocol == ThinkingProtocol::ResponsesReasoning && self.error.is_none() {
            self.supported_efforts = Some(vec![effort.to_string()]);
        }
        self
    }

    /// An inconclusive check is not a negative capability observation. Keep
    /// prior knowledge only for exactly the same configuration and protocol.
    pub(super) fn with_previous(mut self, raw: Option<&str>) -> Self {
        if self.error.is_some()
            && let Some(previous) = raw.and_then(|raw| serde_json::from_str::<Self>(raw).ok())
            && previous.is_current(&self.identity, self.protocol)
            && previous.capability.is_some()
        {
            self.capability = previous.capability;
            self.supported_efforts = previous.supported_efforts;
        }
        self
    }

    pub(super) fn capability(
        &self,
        identity: &str,
        protocol: ThinkingProtocol,
    ) -> Option<ThinkingCapability> {
        self.is_current(identity, protocol)
            .then_some(self.capability)
            .flatten()
    }
}

/// Hash configuration, not plaintext credentials. Ciphertext generation binds
/// the observation to credential rotation without persisting a key-derived hash.
pub(super) fn probe_identity(
    provider: &str,
    endpoint: &str,
    model: &str,
    encrypted: &str,
    config: &str,
) -> String {
    let serialized = serde_json::to_vec(&(provider, endpoint, model, encrypted, config))
        .expect("string tuple serializes");
    format!("{:x}", Sha256::digest(serialized))
}

pub(super) fn cached_capability(
    raw: Option<&str>,
    identity: &str,
    protocol: ThinkingProtocol,
) -> Option<ThinkingCapability> {
    raw.and_then(|raw| serde_json::from_str::<ThinkingProbeSnapshot>(raw).ok())
        .and_then(|snapshot| snapshot.capability(identity, protocol))
}

pub(super) fn cached_efforts(
    raw: Option<&str>,
    identity: &str,
    protocol: ThinkingProtocol,
) -> Option<Vec<String>> {
    let snapshot: ThinkingProbeSnapshot = serde_json::from_str(raw?).ok()?;
    snapshot.capability(identity, protocol)?;
    snapshot.supported_efforts
}

/// Binary controls require two-sided observation. Native/effort protocols
/// establish reasoning only, never suppression. An accepted but ignored toggle
/// is not `Both`; absent observable reasoning remains inconclusive.
pub(super) async fn probe_chat_protocol(
    client: &reqwest::Client,
    provider: &str,
    model: &str,
    url: &str,
    key: &str,
    protocol: ThinkingProtocol,
) -> ThinkingProbeResult {
    let unknown = |message: &str| ThinkingProbeResult {
        capability: ThinkingCapability::None,
        error: Some(message.to_string()),
    };
    let mut enabled = serde_json::json!({
        "model": model,
        "messages": [{"role": "user", "content": "Calculate 17 * 23. Reply with the result."}]
    });
    astra_core::model_wire::apply_chat_output_token_limit(&mut enabled, provider, 1024);
    protocol.apply(
        &mut enabled,
        true,
        // The enabled leg must make reasoning observable. At low effort a
        // reasoning-capable model may correctly answer without reasoning.
        (protocol == ThinkingProtocol::ReasoningEffort).then_some("high"),
    );
    if protocol == ThinkingProtocol::EnableThinking {
        // Some DashScope deployments require streaming when thinking is on.
        // Use it for both legs so the observation protocol is identical.
        enabled["stream"] = serde_json::json!(true);
    }
    match send_openai_probe(
        client,
        url,
        key,
        &enabled,
        protocol == ThinkingProtocol::ReasoningEffort,
    )
    .await
    {
        Ok(true) => {}
        Ok(false) => {
            return unknown("No observable reasoning in enabled mode; capability remains unknown");
        }
        Err(error) => return unknown(&error),
    }
    if !protocol.can_disable() {
        return ThinkingProbeResult {
            capability: if protocol == ThinkingProtocol::ReasoningEffort {
                ThinkingCapability::EffortOnly
            } else {
                // Observed native reasoning, but no evidence of a toggle.
                ThinkingCapability::NativeOnly
            },
            error: None,
        };
    }
    let mut disabled = enabled;
    protocol.apply(&mut disabled, false, None);
    match send_openai_probe(client, url, key, &disabled, false).await {
        Ok(false) => ThinkingProbeResult {
            capability: ThinkingCapability::Both,
            error: None,
        },
        Ok(true) => unknown(
            "Reasoning remained visible with suppression requested; capability remains unknown",
        ),
        Err(error) => unknown(&error),
    }
}

pub(super) fn transport_error(error: reqwest::Error) -> String {
    // Never format the original error: it may contain a private URL or key.
    let category = if error.is_timeout() {
        "timeout"
    } else if error.is_connect() {
        "connection/DNS/TLS"
    } else if error.is_body() || error.is_decode() {
        "response body"
    } else {
        "request transport"
    };
    format!("Thinking probe {category} failure")
}

pub(super) fn validate_output(json: &Value) -> Result<(), String> {
    let content = json
        .pointer("/choices/0/message/content")
        .and_then(Value::as_str);
    let finish = json.pointer("/choices/0/finish_reason");
    let acceptable_finish = match finish {
        None | Some(Value::Null) => true,
        Some(Value::String(reason)) => matches!(reason.as_str(), "stop" | "length"),
        _ => false,
    };
    // Missing finish metadata is common on compatible gateways. Truncated but
    // nonempty output can show reasoning; empty/refused/error output cannot
    // establish either positive capability or successful suppression.
    if json.get("error").is_some()
        || json
            .pointer("/choices/0/message/refusal")
            .is_some_and(|v| !v.is_null())
        || !acceptable_finish
        || content.is_none_or(|s| s.trim().is_empty())
    {
        return Err("Thinking probe returned incomplete or malformed output".into());
    }
    Ok(())
}

/// Bounded probe-only SSE normalization, not a runtime inference parser.
/// Operates after capped response collection, so network chunk/UTF-8 boundaries
/// cannot split a JSON event. Reject malformed frames rather than infer absence.
pub(super) fn parse_response(bytes: &[u8], streaming: bool) -> Result<Value, String> {
    let invalid = || "Thinking probe returned malformed response".to_string();
    if !streaming {
        return serde_json::from_slice(bytes).map_err(|_| invalid());
    }
    let text = std::str::from_utf8(bytes).map_err(|_| invalid())?;
    let mut data = Vec::new();
    let mut events = Vec::new();
    let mut done = false;
    for line in text.lines().chain(std::iter::once("")) {
        if line.is_empty() {
            if data.is_empty() {
                continue;
            }
            let payload = data.join("\n");
            data.clear();
            if done {
                return Err(invalid());
            }
            if payload.trim() == "[DONE]" {
                done = true;
                continue;
            }
            events.push(serde_json::from_str::<Value>(&payload).map_err(|_| invalid())?);
        } else if let Some(value) = line.strip_prefix("data:") {
            data.push(value.strip_prefix(' ').unwrap_or(value));
        }
    }
    let mut content = String::new();
    let mut reasoning = String::new();
    let mut finish = Value::Null;
    let mut usage = Value::Null;
    for event in events {
        if event.get("error").is_some() {
            return Err(invalid());
        }
        if let Some(value) = event.get("usage") {
            usage = value.clone();
        }
        let choices = event
            .get("choices")
            .and_then(Value::as_array)
            .ok_or_else(invalid)?;
        for choice in choices {
            if choice
                .get("index")
                .and_then(Value::as_u64)
                .is_some_and(|i| i != 0)
            {
                continue;
            }
            let delta = choice
                .get("delta")
                .and_then(Value::as_object)
                .ok_or_else(invalid)?;
            if delta.get("refusal").is_some_and(|v| !v.is_null()) {
                return Err(invalid());
            }
            for (key, target) in [
                ("content", &mut content),
                ("reasoning_content", &mut reasoning),
            ] {
                match delta.get(key) {
                    Some(Value::String(value)) => target.push_str(value),
                    None | Some(Value::Null) => {}
                    _ => return Err(invalid()),
                }
            }
            if let Some(value) = choice.get("finish_reason").filter(|v| !v.is_null()) {
                finish = value.clone();
            }
        }
    }
    if !done && finish.is_null() {
        return Err(invalid());
    }
    Ok(
        serde_json::json!({"choices":[{"finish_reason":finish,"message":{"content":content,"reasoning_content":reasoning}}],"usage":usage}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn declared_reasoning_is_bound_to_model_configuration() {
        let protocol = ThinkingProtocol::ResponsesReasoning;
        assert!(ThinkingProbeSnapshot::declared("identity".into(), protocol, vec![]).is_none());
        let snapshot = ThinkingProbeSnapshot::declared(
            "identity".into(),
            protocol,
            vec!["high".into(), "xhigh".into()],
        )
        .unwrap();
        let raw = serde_json::to_string(&snapshot).unwrap();
        assert_eq!(
            cached_efforts(Some(&raw), "identity", protocol),
            Some(vec!["high".into(), "xhigh".into()])
        );
        assert_eq!(
            cached_capability(Some(&raw), "identity", protocol),
            Some(ThinkingCapability::EffortOnly)
        );
        assert!(cached_efforts(Some(&raw), "changed-connection", protocol).is_none());
        assert!(
            cached_efforts(Some(&raw), "identity", ThinkingProtocol::ReasoningEffort).is_none()
        );
        let mut invalid: Value = serde_json::from_str(&raw).unwrap();
        invalid.as_object_mut().unwrap().remove("supported_efforts");
        assert!(cached_capability(Some(&invalid.to_string()), "identity", protocol).is_none());
        let observed = ThinkingProbeSnapshot::new(
            "identity".into(),
            protocol,
            &ThinkingProbeResult {
                capability: ThinkingCapability::EffortOnly,
                error: None,
            },
        )
        .with_observed_effort("high");
        let raw = serde_json::to_string(&observed).unwrap();
        assert_eq!(
            cached_capability(Some(&raw), "identity", protocol),
            Some(ThinkingCapability::EffortOnly)
        );
        assert_eq!(
            cached_efforts(Some(&raw), "identity", protocol),
            Some(vec!["high".into()])
        );
        let failed = ThinkingProbeSnapshot::new(
            "identity".into(),
            protocol,
            &ThinkingProbeResult {
                capability: ThinkingCapability::None,
                error: Some("provider unavailable".into()),
            },
        );
        assert_eq!(
            failed
                .result("identity", protocol)
                .unwrap()
                .error
                .as_deref(),
            Some("provider unavailable")
        );
        let retained = failed.with_previous(Some(&raw));
        assert_eq!(
            retained.capability("identity", protocol),
            Some(ThinkingCapability::EffortOnly)
        );
        assert_eq!(
            retained
                .result("identity", protocol)
                .unwrap()
                .error
                .as_deref(),
            Some("provider unavailable")
        );
    }

    #[test]
    fn optional_finish_metadata_does_not_reject_valid_gateway_output() {
        for finish in [
            Value::Null,
            serde_json::json!("stop"),
            serde_json::json!("length"),
        ] {
            let response = serde_json::json!({"choices":[{"finish_reason":finish,"message":{"content":"391"}}]});
            assert!(validate_output(&response).is_ok());
        }
        assert!(
            validate_output(&serde_json::json!({"choices":[{"message":{"content":"391"}}]}))
                .is_ok()
        );
        for response in [
            serde_json::json!({"choices":[{"message":{"content":""}}]}),
            serde_json::json!({"choices":[{"finish_reason":"content_filter","message":{"content":"blocked"}}]}),
            serde_json::json!({"choices":[{"message":{"content":"391","refusal":"no"}}]}),
            serde_json::json!({"error":"private upstream text"}),
        ] {
            assert!(validate_output(&response).is_err());
        }
    }

    #[test]
    fn streaming_probe_handles_multiline_utf8_usage_and_rejects_incomplete_frames() {
        let wire = concat!(
            ": keepalive\r\n\r\n",
            "data: {\"choices\":[{\"index\":0,\"delta\":{\"reasoning_content\":\"计算\"},\"finish_reason\":null}]}\r\n\r\n",
            "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"391\"},\n",
            "data: \"finish_reason\":\"stop\"}]}\n\n",
            "data: {\"choices\":[],\"usage\":{\"completion_tokens_details\":{\"reasoning_tokens\":3}}}\n\n",
            "data: [DONE]\n\n"
        );
        let json = parse_response(wire.as_bytes(), true).unwrap();
        validate_output(&json).unwrap();
        assert_eq!(json["choices"][0]["message"]["reasoning_content"], "计算");
        assert_eq!(json["choices"][0]["message"]["content"], "391");
        for wire in [
            "data: {broken}\n\n",
            "data: {\"error\":\"secret\"}\n\n",
            "data: {\"choices\":[{\"delta\":{\"content\":\"391\"}}]}\n\n",
        ] {
            assert!(parse_response(wire.as_bytes(), true).is_err());
        }
    }

    #[tokio::test]
    async fn probe_classifies_connect_failure_without_disclosing_url() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);
        let error = reqwest::Client::builder()
            .no_proxy()
            .build()
            .unwrap()
            .get(format!("http://{addr}/private-key"))
            .send()
            .await
            .unwrap_err();
        let safe = transport_error(error);
        assert!(safe.contains("connection/DNS/TLS"));
        assert!(!safe.contains("private-key"));
        assert!(!safe.contains(&addr.to_string()));
    }

    #[tokio::test]
    async fn probe_bounds_body_and_distinguishes_positive_from_negative_truncation() {
        use axum::{Json, Router, routing::post};
        let app = Router::new().route("/chat/completions", post(|Json(body): Json<Value>| async move {
            let model = body["model"].as_str().unwrap();
            if model == "oversized" { return "x".repeat(1024 * 1024 + 1); }
            let mut message = serde_json::json!({"content":"391"});
            if model == "reasoning-length" { message["reasoning_content"] = serde_json::json!("multiply"); }
            serde_json::json!({"choices":[{"message":message,"finish_reason":if model == "missing-finish" {Value::Null} else {serde_json::json!("length")}}]}).to_string()
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/chat/completions", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        for (model, expected) in [
            ("oversized", None),
            ("negative-length", None),
            ("reasoning-length", Some(true)),
            ("missing-finish", Some(false)),
        ] {
            let result = send_openai_probe(
                &client,
                &url,
                "fixture-secret",
                &serde_json::json!({"model":model}),
                false,
            )
            .await;
            match expected {
                Some(value) => assert_eq!(result.unwrap(), value),
                None => assert!(result.is_err()),
            }
        }
        server.abort();
    }

    #[tokio::test]
    async fn stalled_probe_body_honors_request_deadline() {
        use axum::{Router, body::Body, routing::post};
        let app = Router::new().route(
            "/chat/completions",
            post(|| async {
                Body::from_stream(futures_util::stream::pending::<
                    Result<String, std::io::Error>,
                >())
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/chat/completions", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let result = tokio::time::timeout(
            Duration::from_secs(2),
            send_openai_probe_with_timeout(
                &client,
                &url,
                "fixture-secret",
                &serde_json::json!({}),
                false,
                Duration::from_millis(50),
            ),
        )
        .await
        .expect("request body must honor its configured deadline");
        assert!(result.unwrap_err().contains("timeout"));
        server.abort();
    }

    #[tokio::test]
    async fn strict_toggle_probe_uses_shared_protocol_and_rejects_ignored_controls() {
        use axum::{Json, Router, routing::post};
        use serde_json::json;
        let app = Router::new().route(
            "/chat/completions",
            post(|Json(body): Json<Value>| async move {
                assert!(body.get("temperature").is_none());
                assert!(body.get("enable_thinking").is_none());
                assert_eq!(body["max_completion_tokens"], 1024);
                let mut message = json!({"content":"391"});
                if body["thinking"]["type"] == "enabled" || body["model"] == "ignores-control" {
                    message["reasoning_content"] = json!("multiplication");
                }
                Json(json!({"choices":[{"message":message,"finish_reason":"stop"}]}))
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/chat/completions", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let result = probe_chat_protocol(
            &client,
            "openai-compatible",
            "m",
            &url,
            "fixture",
            ThinkingProtocol::Moonshot,
        )
        .await;
        assert_eq!(result.capability, ThinkingCapability::Both);
        assert!(result.error.is_none());
        let result = probe_chat_protocol(
            &client,
            "openai-compatible",
            "ignores-control",
            &url,
            "fixture",
            ThinkingProtocol::Moonshot,
        )
        .await;
        assert!(result.error.is_some());
        server.abort();
    }

    #[tokio::test]
    async fn native_and_effort_probes_do_not_guess_binary_controls() {
        use axum::{Json, Router, routing::post};
        let app = Router::new().route("/chat/completions", post(|Json(body): Json<Value>| async move {
            assert!(body.get("thinking").is_none());
            assert!(body.get("enable_thinking").is_none());
            assert!(body.get("temperature").is_none());
            let mut response = serde_json::json!({"choices":[{"finish_reason":"stop","message":{"content":"391"}}]});
            if body["model"] == "native" {
                assert!(body.get("reasoning_effort").is_none());
                response["choices"][0]["message"]["reasoning_content"] = serde_json::json!("multiply");
            } else if body["model"] == "effort-sensitive" {
                response["usage"] = serde_json::json!({"completion_tokens_details": {
                    "reasoning_tokens": if body["reasoning_effort"] == "high" { 32 } else { 0 }
                }});
            } else if let Some((path, value)) = body["model"].as_str().unwrap().split_once('-') {
                if path == "unknown" {
                    assert!(body.get("reasoning_effort").is_none());
                } else {
                    assert_eq!(body["reasoning_effort"], "high");
                }
                let value: Value = serde_json::from_str(value).unwrap();
                response["usage"] = match path {
                    "nested" => serde_json::json!({"completion_tokens_details":{"reasoning_tokens":value}}),
                    "flat" => serde_json::json!({"reasoning_tokens":value}),
                    "mixed" => value,
                    "unknown" if value.is_object() => value,
                    "unknown" => serde_json::json!({"reasoning_tokens":value}),
                    "malformed" => {
                        response["choices"][0]["message"]["content"] = serde_json::json!("");
                        serde_json::json!({"reasoning_tokens":1})
                    }
                    _ => panic!("unexpected fixture path"),
                };
            }
            Json(response)
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/chat/completions", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let mut cases = vec![
            (
                "effort-sensitive".to_string(),
                ThinkingProtocol::ReasoningEffort,
                Some(ThinkingCapability::EffortOnly),
            ),
            (
                "native".to_string(),
                ThinkingProtocol::Unknown,
                Some(ThinkingCapability::NativeOnly),
            ),
            (
                "inconclusive".to_string(),
                ThinkingProtocol::ReasoningEffort,
                None,
            ),
            ("inconclusive".to_string(), ThinkingProtocol::Unknown, None),
        ];
        for path in ["nested", "flat"] {
            for (value, expected) in [
                (serde_json::json!(1), Some(ThinkingCapability::EffortOnly)),
                (serde_json::json!(12), Some(ThinkingCapability::EffortOnly)),
                (serde_json::json!(0), None),
                (serde_json::json!(-1), None),
                (serde_json::json!("1"), None),
                (serde_json::json!(1.5), None),
                (Value::Null, None),
                (serde_json::json!(true), None),
            ] {
                cases.push((
                    format!("{path}-{value}"),
                    ThinkingProtocol::ReasoningEffort,
                    expected,
                ));
            }
        }
        for usage in [
            serde_json::json!({"reasoning_tokens":1,"completion_tokens_details":{"reasoning_tokens":0}}),
            serde_json::json!({"reasoning_tokens":1,"completion_tokens_details":{"reasoning_tokens":"invalid"}}),
            serde_json::json!({"reasoning_tokens":0,"completion_tokens_details":{"reasoning_tokens":1}}),
            serde_json::json!({"reasoning_tokens":"invalid","completion_tokens_details":{"reasoning_tokens":1}}),
        ] {
            cases.push((
                format!("mixed-{usage}"),
                ThinkingProtocol::ReasoningEffort,
                Some(ThinkingCapability::EffortOnly),
            ));
        }
        cases.push(("unknown-1".into(), ThinkingProtocol::Unknown, None));
        cases.push((
            "unknown-{\"completion_tokens_details\":{\"reasoning_tokens\":1}}".into(),
            ThinkingProtocol::Unknown,
            None,
        ));
        cases.push((
            "malformed-1".into(),
            ThinkingProtocol::ReasoningEffort,
            None,
        ));
        for (model, protocol, expected) in cases {
            let result =
                probe_chat_protocol(&client, "openai", &model, &url, "fixture", protocol).await;
            assert_eq!(
                result.error.is_none().then_some(result.capability),
                expected,
                "{model}"
            );
            assert_eq!(result.error.is_some(), expected.is_none(), "{model}");
        }
        server.abort();
    }

    #[test]
    fn inconclusive_probe_preserves_only_matching_knowledge() {
        let protocol = ThinkingProtocol::ThinkingObject;
        let success = ThinkingProbeResult {
            capability: ThinkingCapability::Both,
            error: None,
        };
        let failure = ThinkingProbeResult {
            capability: ThinkingCapability::None,
            error: Some("inconclusive".into()),
        };
        let old = ThinkingProbeSnapshot::new("identity".into(), protocol, &success);
        let raw = serde_json::to_string(&old).unwrap();
        let retained = ThinkingProbeSnapshot::new("identity".into(), protocol, &failure)
            .with_previous(Some(&raw));
        assert_eq!(
            retained.capability("identity", protocol),
            Some(ThinkingCapability::Both)
        );
        assert!(
            retained
                .result("identity", protocol)
                .unwrap()
                .error
                .is_some()
        );
        for changed in ["rotated-key", "changed-model"] {
            let invalid = ThinkingProbeSnapshot::new(changed.into(), protocol, &failure)
                .with_previous(Some(&raw));
            assert_eq!(invalid.capability(changed, protocol), None);
        }
        let unobserved =
            ThinkingProbeSnapshot::new("identity".into(), protocol, &failure).with_previous(None);
        assert_eq!(unobserved.capability("identity", protocol), None);
        let malformed = ThinkingProbeSnapshot::new("identity".into(), protocol, &failure)
            .with_previous(Some("invalid"));
        assert_eq!(malformed.capability("identity", protocol), None);
        let native = ThinkingProbeResult {
            capability: ThinkingCapability::NativeOnly,
            error: None,
        };
        let baseline =
            ThinkingProbeSnapshot::new("identity".into(), ThinkingProtocol::Unknown, &native)
                .with_previous(None);
        assert_eq!(
            baseline.capability("identity", ThinkingProtocol::Unknown),
            Some(ThinkingCapability::NativeOnly)
        );
    }

    #[tokio::test]
    async fn invalid_output_and_error_bodies_cannot_become_capabilities_or_leak_secrets() {
        use axum::{Json, Router, routing::post};
        let app = Router::new().route("/chat/completions", post(|Json(body): Json<Value>| async move {
            if body["model"] == "error" {
                return (StatusCode::BAD_REQUEST, Json(serde_json::json!({"error":"fixture-secret"})));
            }
            (StatusCode::OK, Json(serde_json::json!({"choices":[{"finish_reason":"length", "message":{"content":"", "reasoning_content":"thinking"}}]})))
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/chat/completions", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        for model in ["error", "truncated"] {
            let result = probe_chat_protocol(
                &client,
                "openai-compatible",
                model,
                &url,
                "fixture-secret",
                ThinkingProtocol::Moonshot,
            )
            .await;
            assert!(result.error.is_some());
            assert!(!format!("{result:?}").contains("fixture-secret"));
        }
        server.abort();
    }

    #[tokio::test]
    #[cfg(feature = "live-provider-tests")]
    #[ignore = "requires a real paid provider credential in ASTRA_TEST_SUMMARY_CONFIG_FILE"]
    async fn live_thinking_protocol_probe() {
        let path = std::env::var("ASTRA_TEST_SUMMARY_CONFIG_FILE").expect("provider config path");
        let config = std::fs::read_to_string(path).expect("read config");
        let lines: Vec<_> = config
            .lines()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .collect();
        assert!(lines.len() >= 3);
        let fields = &lines[lines.len() - 3..];
        let model =
            std::env::var("ASTRA_TEST_SUMMARY_MODEL").unwrap_or_else(|_| fields[2].to_string());
        let protocol = match std::env::var("ASTRA_TEST_THINKING_PROTOCOL") {
            Ok(s) => serde_json::from_value(Value::String(s)).expect("protocol"),
            Err(_) => canonical_thinking_protocol(
                crate::byok_endpoint::COMPATIBLE_PROVIDER,
                fields[0],
                &model,
            ),
        };
        let result = probe_thinking_behavior_with_protocol(
            crate::byok_endpoint::COMPATIBLE_PROVIDER,
            &model,
            fields[1],
            Some(fields[0]),
            None,
            None,
            Some(protocol),
        )
        .await;
        eprintln!(
            "thinking_probe verified_toggle={}",
            result.error.is_none() && result.capability == ThinkingCapability::Both
        );
        assert!(
            result.error.is_none(),
            "probe failed (upstream details suppressed)"
        );
        assert_eq!(result.capability, ThinkingCapability::Both);
    }

    #[test]
    fn snapshot_reuse_is_bound_to_exact_configuration_and_revision() {
        let identity = probe_identity(
            "openai-compatible",
            "https://provider.test/v1",
            "m",
            "ciphertext-v1",
            "{}",
        );
        let result = ThinkingProbeResult {
            capability: ThinkingCapability::Both,
            error: None,
        };
        let snapshot =
            ThinkingProbeSnapshot::new(identity.clone(), ThinkingProtocol::ThinkingObject, &result);
        let raw = serde_json::to_string(&snapshot).unwrap();
        assert_eq!(
            cached_capability(Some(&raw), &identity, ThinkingProtocol::ThinkingObject),
            Some(ThinkingCapability::Both)
        );
        for changed in [
            probe_identity(
                "openai",
                "https://provider.test/v1",
                "m",
                "ciphertext-v1",
                "{}",
            ),
            probe_identity(
                "openai-compatible",
                "https://other.test/v1",
                "m",
                "ciphertext-v1",
                "{}",
            ),
            probe_identity(
                "openai-compatible",
                "https://provider.test/v1",
                "n",
                "ciphertext-v1",
                "{}",
            ),
            probe_identity(
                "openai-compatible",
                "https://provider.test/v1",
                "m",
                "ciphertext-v2",
                "{}",
            ),
            probe_identity(
                "openai-compatible",
                "https://provider.test/v1",
                "m",
                "ciphertext-v1",
                "{\"changed\":true}",
            ),
        ] {
            assert_eq!(
                cached_capability(Some(&raw), &changed, ThinkingProtocol::ThinkingObject),
                None
            );
        }
        assert_eq!(
            cached_capability(Some(&raw), &identity, ThinkingProtocol::Moonshot),
            None
        );
        assert_eq!(
            cached_capability(None, &identity, ThinkingProtocol::ThinkingObject),
            None
        );
        let mut stale = snapshot.clone();
        stale.revision += 1;
        assert_eq!(
            stale.capability(&identity, ThinkingProtocol::ThinkingObject),
            None
        );
        let mut previous_revision = serde_json::to_value(&snapshot).unwrap();
        previous_revision["revision"] = serde_json::json!(1);
        previous_revision["legacy_hint"] = serde_json::json!(true);
        let previous_raw = previous_revision.to_string();
        assert_eq!(
            cached_capability(
                Some(&previous_raw),
                &identity,
                ThinkingProtocol::ThinkingObject
            ),
            None
        );
        let inconclusive = ThinkingProbeSnapshot::new(
            identity.clone(),
            ThinkingProtocol::ThinkingObject,
            &ThinkingProbeResult {
                capability: ThinkingCapability::None,
                error: Some("inconclusive".into()),
            },
        )
        .with_previous(Some(&previous_raw));
        assert_eq!(
            inconclusive.capability(&identity, ThinkingProtocol::ThinkingObject),
            None
        );
        let failed = ThinkingProbeSnapshot::new(
            identity.clone(),
            ThinkingProtocol::ThinkingObject,
            &ThinkingProbeResult {
                capability: ThinkingCapability::Both,
                error: Some("failed".into()),
            },
        );
        assert_eq!(
            failed.capability(&identity, ThinkingProtocol::ThinkingObject),
            None
        );
    }
}
