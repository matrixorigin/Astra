//! MCP (Model Context Protocol) tool dispatch with connection recovery.
//!
//! Routes tool calls to the appropriate MCP server, handling connection
//! failures without replaying a call whose result may have been lost.

use serde_json::Value;

use super::{ToolExecutionOutcome, ToolExecutor};

fn acknowledged_mcp_error_outcome(
    detail: String,
    error: &astra_mcp::McpError,
    may_have_effects: bool,
) -> ToolExecutionOutcome {
    let mut outcome = ToolExecutionOutcome::error(detail);
    let mut fields = serde_json::Map::from_iter([
        (
            "dispatch_certainty".into(),
            Value::String("dispatched".into()),
        ),
        ("execution_fact".into(), Value::String("failed".into())),
        ("side_effects_maybe".into(), Value::Bool(may_have_effects)),
    ]);
    if let Some(code) = error.json_rpc_code() {
        let kind = astra_mcp::json_rpc_error_kind(code);
        fields.insert("error_kind".into(), Value::String(kind.as_str().into()));
        fields.insert(
            "retryable".into(),
            Value::Bool(!may_have_effects && kind.is_retryable()),
        );
    }
    outcome.tool_result_fields = Some(fields);
    outcome
}

fn mcp_result_to_tool_outcome(
    result: astra_mcp::McpToolCallResult,
    may_have_effects: bool,
) -> ToolExecutionOutcome {
    let workspace_effect_settled = result.workspace_effect_is_settled();
    let (result, truncated) = result.project_for_delivery();
    let mut fields = serde_json::Map::new();
    if let Some(content) = result.structured_content {
        fields.insert("structuredContent".to_string(), content);
        if truncated {
            fields.insert("structuredContentTruncated".into(), Value::Bool(true));
        }
    }
    fields.insert("mcp_call_dispatched".to_string(), Value::Bool(true));
    if result.is_error {
        fields.insert("side_effects_maybe".into(), Value::Bool(may_have_effects));
    }
    fields.insert(
        "workspace_effect_settled".to_string(),
        Value::Bool(workspace_effect_settled),
    );
    ToolExecutionOutcome {
        sandbox_approval_scope: None,
        output: result.output,
        is_error: result.is_error,
        tool_result_fields: (!fields.is_empty()).then_some(fields),
    }
}

impl ToolExecutor {
    pub(super) async fn prepare_mcp_tool_call(
        &self,
        mcp_name: &str,
    ) -> Result<
        (
            std::sync::Arc<tokio::sync::RwLock<crate::mcp_client::McpClientManager>>,
            astra_mcp::PreparedMcpToolCall,
        ),
        ToolExecutionOutcome,
    > {
        let manager = self
            .mcp_runtime_snapshot("mcp_prepare_tool_call")
            .manager
            .ok_or_else(|| {
                ToolExecutionOutcome::error(format!(
                    "Error: MCP not available. Tool '{mcp_name}' cannot be executed."
                ))
            })?;
        let prepared = manager
            .read()
            .await
            .prepare_tool_call_by_mcp_name(mcp_name)
            .map_err(|error| ToolExecutionOutcome::error(format!("Error: {error}")))?;
        Ok((manager, prepared))
    }

    pub(super) async fn execute_mcp_tool(
        &self,
        mcp_name: &str,
        args: &Value,
    ) -> ToolExecutionOutcome {
        let (manager_arc, prepared) = match self.prepare_mcp_tool_call(mcp_name).await {
            Ok(prepared) => prepared,
            Err(outcome) => return outcome,
        };
        self.execute_prepared_mcp_tool(&manager_arc, mcp_name, &prepared, args)
            .await
    }

    pub(super) async fn execute_prepared_mcp_tool(
        &self,
        manager_arc: &std::sync::Arc<tokio::sync::RwLock<crate::mcp_client::McpClientManager>>,
        mcp_name: &str,
        prepared: &astra_mcp::PreparedMcpToolCall,
        args: &Value,
    ) -> ToolExecutionOutcome {
        let server_name = prepared.server_name();
        let original_name = prepared.original_tool_name();
        let conn = prepared.connection();

        let dispatch_advertisement = astra_runtime_env::RuntimeEnvironmentAdvertisement::new(
            Self::mcp_runtime_environment_binding(mcp_name, super::runtime_env_builtin_registry()),
        );

        // Once call_tool starts, a transport error cannot prove that the MCP
        // server did not apply the operation. Reconnect may restore the server
        // for later invocations, but must never replay this invocation.
        let mut outcome = match prepared.call(args.clone(), None).await {
            Ok(result) => mcp_result_to_tool_outcome(
                astra_mcp::extract_tool_call_result_with_limit(
                    &result,
                    crate::mcp_client::MAX_RESULT_CONTENT_LENGTH,
                ),
                prepared.policy().effect != astra_turn_types::ResolvedToolEffect::ReadOnly,
            ),
            Err(e) => {
                let detail = astra_mcp::format_service_error(&e);
                let error = astra_mcp::McpError::Service(e);
                let mut outcome = if error.outcome_unknown() {
                    if !error.provider_acknowledged() {
                        let mut mgr = manager_arc.write().await;
                        // Another caller may already have replaced this connection.
                        if mgr
                            .get(server_name)
                            .is_some_and(|current| std::sync::Arc::ptr_eq(&current, &conn))
                        {
                            if let Err(reconnect_error) = mgr.reconnect(server_name).await {
                                tracing::warn!(
                                    server = %server_name,
                                    error = %reconnect_error,
                                    "MCP connection recovery failed after an uncertain call"
                                );
                            }
                        }
                    }
                    let mut outcome = ToolExecutionOutcome::error(format!(
                        "Error: MCP tool '{original_name}' on server '{server_name}' has an unknown outcome ({detail}). Check the server state before deciding whether to call it again."
                    ));
                    outcome.tool_result_fields = Some(serde_json::Map::from_iter([
                        (
                            "error_kind".into(),
                            Value::String(
                                astra_core::ErrorKind::ToolOutcomeUnknown.as_str().into(),
                            ),
                        ),
                        (
                            "dispatch_certainty".into(),
                            Value::String(
                                if error.provider_acknowledged() {
                                    "dispatched"
                                } else {
                                    "unknown"
                                }
                                .into(),
                            ),
                        ),
                        ("execution_fact".into(), Value::String("unknown".into())),
                        ("side_effects_maybe".into(), Value::Bool(true)),
                        ("retryable".into(), Value::Bool(false)),
                        ("resumable".into(), Value::Bool(true)),
                    ]));
                    outcome
                } else {
                    // A JSON-RPC error is an acknowledgement, not a lost result.
                    acknowledged_mcp_error_outcome(
                        detail,
                        &error,
                        prepared.policy().effect != astra_turn_types::ResolvedToolEffect::ReadOnly,
                    )
                };
                if let Some(code) = error.json_rpc_code() {
                    outcome
                        .tool_result_fields
                        .get_or_insert_with(Default::default)
                        .insert("mcp_rpc_error".into(), serde_json::json!({"code": code}));
                }
                outcome
            }
        };
        outcome
            .tool_result_fields
            .get_or_insert_with(Default::default)
            .insert(
                "runtime_environment_advertisement".into(),
                serde_json::to_value(dispatch_advertisement)
                    .expect("MCP dispatch binding is serializable"),
            );
        outcome
            .tool_result_fields
            .get_or_insert_with(Default::default)
            .insert("mcp_call_dispatched".into(), Value::Bool(true));
        outcome
    }
}

#[cfg(test)]
mod tests {
    use crate::edge_tools::ToolExecutor;
    use serde_json::json;
    use std::sync::Arc;
    use tokio::sync::RwLock;

    /// Create a bare ToolExecutor without an MCP runtime snapshot.
    fn executor_no_mcp() -> ToolExecutor {
        ToolExecutor::new("/tmp")
    }

    /// Create a ToolExecutor with an empty McpClientManager (no tools, no servers).
    fn executor_empty_mcp() -> ToolExecutor {
        let manager = Arc::new(RwLock::new(crate::mcp_client::McpClientManager::new()));
        let mut executor = ToolExecutor::new("/tmp");
        executor.install_mcp_bundle(manager, Vec::new());
        executor
    }

    // ── Error path: MCP not available ─────────────────────────────────────

    #[tokio::test]
    async fn dispatch_without_mcp_runtime() {
        let executor = executor_no_mcp();
        let result = executor
            .execute_mcp_tool("mcp_test_tool", &serde_json::Value::Null)
            .await;
        assert!(result.is_error);
        assert!(result.output.contains("MCP not available"));
        assert!(result.output.contains("mcp_test_tool"));
    }

    // ── Error path: tool not found ────────────────────────────────────────

    #[tokio::test]
    async fn dispatch_tool_not_found() {
        let executor = executor_empty_mcp();
        let manager = executor
            .mcp_runtime_snapshot("test_missing_mcp_tool")
            .manager
            .unwrap();
        let error = manager
            .read()
            .await
            .prepare_tool_call_by_mcp_name("mcp_nonexistent_tool")
            .err()
            .expect("an empty manager must reject the missing tool before dispatch");
        assert!(
            matches!(&error, astra_mcp::McpError::ToolNotFound(name) if name == "mcp_nonexistent_tool")
        );
        let result = executor
            .execute_mcp_tool("mcp_nonexistent_tool", &serde_json::Value::Null)
            .await;
        assert!(result.is_error);
        assert_eq!(result.output, format!("Error: {error}"));
    }

    #[tokio::test]
    async fn pr887_review_mcp_lost_ack_does_not_repeat_mutation() {
        let dir = tempfile::tempdir().expect("tempdir");
        let counter = dir.path().join("applied.txt");
        let binary = crate::mcp_client::ensure_mock_mcp_server_binary();
        let mut manager = crate::mcp_client::McpClientManager::new();
        manager
            .connect(crate::mcp_client::McpServerConfig {
                name: "lost_ack".into(),
                transport: crate::mcp_client::Transport::Stdio {
                    command: vec![binary.to_string_lossy().into_owned()],
                    args: vec![],
                    env: Default::default(),
                },
                description: String::new(),
                enabled: true,
                retry: Default::default(),
            })
            .await
            .expect("connect real stdio MCP process");
        let schemas = manager.all_tool_schemas();
        let mut executor = ToolExecutor::new(dir.path());
        executor.install_mcp_bundle(Arc::new(RwLock::new(manager)), schemas.clone());
        executor.set_current_visible_tool_schemas(&schemas);

        let result = astra_tools::ToolExecutor::execute(
            &executor,
            "mcp__lost_ack__apply_then_drop_ack",
            &json!({"path": counter}),
        )
        .await;
        assert!(result.is_error, "{result:?}");
        assert!(result.output.contains("unknown outcome"), "{result:?}");
        let metadata = result.metadata.as_ref().expect("typed uncertainty");
        assert_eq!(metadata["side_effects_maybe"], true);
        assert_eq!(metadata["retryable"], false);
        assert_eq!(metadata["dispatch_certainty"], "unknown");
        assert_eq!(metadata["error_kind"], "tool_outcome_unknown");
        assert_eq!(metadata["mcp_call_dispatched"], true);
        assert_eq!(metadata["execution_fact"], "unknown");
        assert_eq!(
            std::fs::read_to_string(&counter).expect("durable fixture mutation"),
            "applied\n",
            "the lost acknowledgement must not cause a second physical execution"
        );

        let next = astra_tools::ToolExecutor::execute(
            &executor,
            "mcp__lost_ack__echo",
            &json!({"message": "reconnected"}),
        )
        .await;
        assert!(
            !next.is_error,
            "later MCP calls should use the recovered connection: {next:?}"
        );
        assert!(next.output.contains("reconnected"), "{next:?}");
        assert_eq!(
            std::fs::read_to_string(&counter).expect("durable fixture mutation"),
            "applied\n"
        );
    }

    #[test]
    fn mcp_status_is_preserved_independently_of_result_text() {
        let successful = super::mcp_result_to_tool_outcome(
            astra_mcp::McpToolCallResult {
                output: "Error: this is successful server-provided content".to_string(),
                structured_content: None,
                protocol_metadata: None,
                is_error: false,
            },
            false,
        );
        assert!(!successful.is_error);

        let failed = super::mcp_result_to_tool_outcome(
            astra_mcp::McpToolCallResult {
                output: r#"{"status":"completed","data":"partial"}"#.to_string(),
                structured_content: None,
                protocol_metadata: None,
                is_error: true,
            },
            true,
        );
        assert!(failed.is_error);
        assert_eq!(
            failed.tool_result_fields.unwrap()["side_effects_maybe"],
            true
        );
        assert_eq!(failed.output, r#"{"status":"completed","data":"partial"}"#);
    }
}
