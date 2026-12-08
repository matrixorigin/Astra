use rmcp::ServiceError;

/// Map a correlated JSON-RPC error without interpreting provider message text.
/// Unknown provider-specific codes remain unknown rather than becoming retries.
#[must_use]
pub fn json_rpc_error_kind(code: i64) -> astra_core::ErrorKind {
    match code {
        -32602 => astra_core::ErrorKind::ToolInvalidArgs,
        -32002 => astra_core::ErrorKind::ToolNotFound,
        -32600 | -32700 => astra_core::ErrorKind::InvalidRequest,
        _ => astra_core::ErrorKind::Unknown,
    }
}

/// Render one bounded, redacted copy of the provider's error for the tool result.
/// The code remains available separately as structured execution metadata.
pub fn format_json_rpc_error(code: i64, message: &str, data: Option<&serde_json::Value>) -> String {
    use astra_text_utils::credential_redaction::truncate_redacted_output;

    let limit = crate::MAX_RESULT_CONTENT_LENGTH;
    let message = crate::result_projection::project_text(message, limit);
    let mut result = format!("MCP JSON-RPC error {code}: {message}");
    if let Some(data) = data.filter(|data| !data.is_null()) {
        const NOTICE: &str = "; error data truncated";
        let remaining = limit.saturating_sub(result.len() + "; data: ".len() + NOTICE.len());
        if remaining >= 4 {
            let (safe_data, truncated) = crate::result_projection::project_json(data, remaining);
            result.push_str("; data: ");
            result.push_str(&safe_data.to_string());
            if truncated {
                result.push_str(NOTICE);
            }
        } else {
            // Reserve the notice even when the provider's message itself is oversized.
            result = truncate_redacted_output(result, limit.saturating_sub(NOTICE.len() + 16));
            result.push_str(NOTICE);
            return result;
        }
    }
    crate::result_projection::truncate_text(result, limit)
}

/// Use the same bounded, redacted error for diagnostics and tool results.
pub fn format_service_error(error: &ServiceError) -> String {
    match error {
        ServiceError::McpError(rpc) => {
            format_json_rpc_error(i64::from(rpc.code.0), &rpc.message, rpc.data.as_ref())
        }
        _ => crate::result_projection::project_text(
            &error.to_string(),
            crate::MAX_RESULT_CONTENT_LENGTH,
        ),
    }
}

/// Failure of a cancellation-aware tool call. Only the transport preflight
/// can prove that cancellation happened before the request was dispatched.
#[derive(Debug, thiserror::Error)]
pub enum McpToolCallError {
    #[error("MCP tool cancelled before dispatch")]
    CancelledBeforeDispatch,
    #[error(transparent)]
    Service(#[from] ServiceError),
}

impl McpToolCallError {
    /// Preserve the existing non-cancellable connection API's error contract.
    pub fn into_service_error(self) -> ServiceError {
        match self {
            Self::CancelledBeforeDispatch => ServiceError::Cancelled {
                reason: Some("run cancelled before dispatch".into()),
            },
            Self::Service(error) => error,
        }
    }
}

/// MCP client errors.
#[derive(Debug, thiserror::Error)]
pub enum McpError {
    #[error("Invalid configuration: {0}")]
    InvalidConfig(String),

    #[error("Failed to spawn MCP server: {0}")]
    Spawn(String),

    #[error("Failed to initialize MCP connection: {0}")]
    Initialize(String),

    #[error("MCP service error: {0}")]
    Service(#[from] ServiceError),

    #[error("Tool not found: {0}")]
    ToolNotFound(String),

    #[error("No resolved execution policy for MCP tool: {0}")]
    ToolPolicyUnavailable(String),

    #[error("Server not connected: {0}")]
    ServerNotConnected(String),

    #[error("Connection lost to server {0}: {1}")]
    ConnectionLost(String, String),

    #[error("Reconnection failed for server {0} after {1} attempts")]
    ReconnectionFailed(String, u32),
}

impl McpError {
    /// The provider's correlated JSON-RPC code, if this is a protocol error.
    #[must_use]
    pub fn json_rpc_code(&self) -> Option<i64> {
        match self {
            Self::Service(ServiceError::McpError(error)) => Some(i64::from(error.code.0)),
            _ => None,
        }
    }

    /// A correlated provider error is a terminal response, unlike a local
    /// transport/preparation failure while resuming an interaction.
    pub fn provider_acknowledged(&self) -> bool {
        matches!(self, Self::Service(ServiceError::McpError(_)))
    }

    /// Whether the provider explicitly reported an unknown outcome or the
    /// dispatched request did not receive a terminal acknowledgement.
    ///
    /// Callers must preserve this as outcome-unknown evidence; retrying such
    /// an invocation can duplicate external side effects.
    pub fn outcome_unknown(&self) -> bool {
        if let Self::Service(ServiceError::McpError(error)) = self
            && error
                .data
                .as_ref()
                .and_then(|data| data.get("execution_outcome"))
                .and_then(serde_json::Value::as_str)
                == Some("unknown")
        {
            return true;
        }
        matches!(
            self,
            Self::Service(
                ServiceError::TransportSend(_)
                    | ServiceError::TransportClosed
                    | ServiceError::UnexpectedResponse
                    | ServiceError::Cancelled { .. }
                    | ServiceError::Timeout { .. }
            ) | Self::ConnectionLost(_, _)
        )
    }

    pub fn is_timeout(&self) -> bool {
        matches!(self, Self::Service(ServiceError::Timeout { .. }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn correlated_json_rpc_codes_keep_distinct_recovery_kinds() {
        use astra_core::ErrorKind;

        for (code, expected) in [
            (-32602, ErrorKind::ToolInvalidArgs),
            (-32601, ErrorKind::Unknown),
            (-32002, ErrorKind::ToolNotFound),
            (-32600, ErrorKind::InvalidRequest),
            (-32700, ErrorKind::InvalidRequest),
            (-32603, ErrorKind::Unknown),
            (-32000, ErrorKind::Unknown),
        ] {
            assert_eq!(json_rpc_error_kind(code), expected);
            assert!(!json_rpc_error_kind(code).is_retryable());
        }
    }

    #[test]
    fn rpc_error_keeps_safe_correction_data_within_the_result_budget() {
        let detail = format_json_rpc_error(
            -32602,
            "Invalid parameters",
            Some(&serde_json::json!({"field": "operation", "api_key": "fake-secret-for-test"})),
        );
        assert!(detail.contains("operation"), "{detail}");
        assert!(!detail.contains("fake-secret-for-test"), "{detail}");

        let duplicate =
            r#"{"\u0070assword":"fake-hidden-secret","password":"","field":"operation"}"#;
        let detail = format_json_rpc_error(-32602, duplicate, None);
        assert!(!detail.contains("fake-hidden-secret"));
        assert!(detail.contains("operation"));

        let detail = format_json_rpc_error(
            -32602,
            "Invalid parameters",
            Some(&serde_json::json!({
                "password": 473829,
                "allowed": ["list_issues"],
                "entries": [
                    {"details": "x".repeat(200_000)},
                    {"artifact_id": "artifact_file_1469", "field": "operation"}
                ]
            })),
        );
        assert!(!detail.contains("473829"));
        assert!(detail.contains("artifact_file_1469"));
        assert!(detail.contains("operation"));

        let large = serde_json::json!({"details": "x".repeat(2_200_000)});
        let detail = format_json_rpc_error(-32603, "Internal error", Some(&large));
        assert!(detail.contains("error data truncated"), "{detail}");
        assert!(detail.len() <= crate::MAX_RESULT_CONTENT_LENGTH + 32);

        let nested = serde_json::json!({
            "body": serde_json::json!({"api_key": "short-secret"}).to_string()
        });
        let data = serde_json::json!({
            "allowed": ["list_issues"], "details": "x".repeat(101_000),
            "field": "operation", "upstream": nested.to_string()
        });
        let detail = format_json_rpc_error(-32602, "Invalid parameters", Some(&data));
        assert!(detail.contains("list_issues") && detail.contains("operation"));
        assert!(detail.contains("error data truncated"));
        assert!(!detail.contains("short-secret"));

        let long_message = "m".repeat(crate::MAX_RESULT_CONTENT_LENGTH + 1);
        let detail = format_json_rpc_error(-32603, &long_message, Some(&large));
        assert!(detail.contains("error data truncated"));
        assert!(detail.len() <= crate::MAX_RESULT_CONTENT_LENGTH + 32);

        let long_message = format!("api_key=short-secret {}", "x".repeat(200_000));
        let detail = format_json_rpc_error(-32603, &long_message, None);
        assert!(!detail.contains("short-secret"));
        assert!(detail.contains("truncated"));
        assert!(detail.len() <= crate::MAX_RESULT_CONTENT_LENGTH);
        assert!(detail.contains(&"x".repeat(1_000)));
    }

    #[test]
    fn correlated_provider_error_preserves_explicit_unknown_without_losing_acknowledgement() {
        for outcome in [None, Some("failed"), Some("unknown")] {
            let error = serde_json::from_value::<rmcp::model::ErrorData>(serde_json::json!({
                "code":-32000, "message":"unknown is only prose here", "data":outcome.map(|value| serde_json::json!({"execution_outcome":value}))
            })).unwrap();
            let error = McpError::Service(ServiceError::McpError(error));
            assert!(error.provider_acknowledged());
            assert_eq!(error.outcome_unknown(), outcome == Some("unknown"));
        }
    }

    #[test]
    fn timeout_is_outcome_unknown_but_pre_dispatch_lookup_failure_is_terminal() {
        let timeout = McpError::Service(ServiceError::Timeout {
            timeout: std::time::Duration::from_secs(30),
        });
        let lookup_failure = McpError::ToolNotFound("missing".to_string());

        assert!(timeout.outcome_unknown());
        assert!(timeout.is_timeout());
        assert!(!lookup_failure.outcome_unknown());
        assert!(!lookup_failure.is_timeout());
    }
}
