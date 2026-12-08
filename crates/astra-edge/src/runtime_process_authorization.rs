use astra_server_types::edge_ws_protocol::{
    RuntimeProcessAuthorizationContext, RuntimeProductConnection,
};
use astra_tools::ToolResult;
use serde_json::Value;

pub(crate) struct CommandTraceContext {
    pub traceparent: Option<String>,
    pub tracestate: Option<String>,
}

pub(crate) fn provisioned_sandbox_connection(edge_id: &str) -> Option<RuntimeProductConnection> {
    if !edge_id.starts_with("sbx-") {
        return None;
    }
    let endpoint = std::env::var("MOI_ENDPOINT").ok()?;
    let workspace_id = std::env::var("MOI_WORKSPACE_ID").ok()?;
    if endpoint.is_empty() || workspace_id.is_empty() {
        return None;
    }
    Some(RuntimeProductConnection {
        endpoint,
        workspace_id,
    })
}

pub(crate) async fn execute_bash(
    executor: &astra_tools::executor::DefaultToolExecutor,
    args: &Value,
    context: &RuntimeProcessAuthorizationContext,
    sandbox_connection: Option<&RuntimeProductConnection>,
    trace: &CommandTraceContext,
    cancel: &tokio_util::sync::CancellationToken,
    approval: Option<&astra_turn_types::ApprovedBashWrite>,
) -> ToolResult {
    let Some(connection) = context.product_connection.as_ref().or(sandbox_connection) else {
        return ToolResult::error("The MOI Product connection is unavailable".into())
            .with_execution_not_started();
    };
    let mut environment = vec![
        ("MOI_API_KEY".into(), context.product_api_key.clone()),
        ("MOI_ENDPOINT".into(), connection.endpoint.clone()),
        ("MOI_WORKSPACE_ID".into(), connection.workspace_id.clone()),
    ];
    let accepted = astra_logging::trace_context::Carrier::from_header_values(
        trace.traceparent.as_deref(),
        trace.tracestate.as_deref(),
    );
    if let Some(traceparent) = accepted.traceparent {
        environment.push(("TRACEPARENT".to_string(), traceparent));
        if let Some(tracestate) = accepted.tracestate {
            environment.push(("TRACESTATE".to_string(), tracestate));
        }
    }
    executor
        .execute_bash_with_environment(args, &environment, cancel, approval)
        .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn managed_runner_bash_receives_call_scoped_product_credentials() {
        let temp = tempfile::tempdir().unwrap();
        let workspace = temp.path().join(".moi");
        std::fs::create_dir_all(&workspace).unwrap();
        let context = RuntimeProcessAuthorizationContext {
            product_api_key: "fixture-product-key".into(),
            product_connection: Some(RuntimeProductConnection {
                endpoint: "https://product.example/gateway/newmoi".into(),
                workspace_id: "workspace-a".into(),
            }),
        };
        let executor = astra_tools::executor::DefaultToolExecutor::for_workspace(
            &workspace,
            "user-1",
            "session-1",
        )
        .with_bash_preflight(astra_turn_core::permission::path_sensitivity::bash_path_preflight);

        let result = execute_bash(
            &executor,
            &json!({"command": r#"test "$MOI_API_KEY" = fixture-product-key && test "${MOI_RUNTIME_AUTHORIZATION-}" != 'Bearer task-scoped-grant' && printf '%s|%s' "$MOI_ENDPOINT" "$MOI_WORKSPACE_ID""#}),
            &context,
            None,
            &CommandTraceContext {
                traceparent: None,
                tracestate: None,
            },
            &tokio_util::sync::CancellationToken::new(),
            None,
        )
        .await;

        assert!(!result.is_error, "{result:?}");
        assert_eq!(
            result.output,
            "https://product.example/gateway/newmoi|workspace-a"
        );
    }

    #[tokio::test]
    async fn sandbox_bash_uses_provisioned_connection_and_current_trace() {
        let temp = tempfile::tempdir().unwrap();
        let workspace = temp.path().join(".moi");
        std::fs::create_dir_all(&workspace).unwrap();
        let context = RuntimeProcessAuthorizationContext {
            product_api_key: "fixture-product-key".into(),
            product_connection: None,
        };
        let sandbox_connection = RuntimeProductConnection {
            endpoint: "https://sandbox-gateway.example/newmoi".into(),
            workspace_id: "workspace-a".into(),
        };
        let executor = astra_tools::executor::DefaultToolExecutor::for_workspace(
            &workspace,
            "user-1",
            "session-1",
        )
        .with_bash_preflight(astra_turn_core::permission::path_sensitivity::bash_path_preflight);
        let traceparent = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01";
        unsafe {
            std::env::set_var(
                "TRACEPARENT",
                "00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01",
            );
        }
        let result = execute_bash(
            &executor,
            &json!({"command": r#"test "$MOI_API_KEY" = fixture-product-key && printf '%s|%s|%s' "$TRACEPARENT" "$MOI_ENDPOINT" "$MOI_WORKSPACE_ID""#}),
            &context,
            Some(&sandbox_connection),
            &CommandTraceContext {
                traceparent: Some(traceparent.to_string()),
                tracestate: None,
            },
            &tokio_util::sync::CancellationToken::new(),
            None,
        )
        .await;
        unsafe {
            std::env::remove_var("TRACEPARENT");
        }

        assert!(!result.is_error, "{result:?}");
        assert_eq!(
            result.output,
            format!("{traceparent}|https://sandbox-gateway.example/newmoi|workspace-a")
        );
    }
}
