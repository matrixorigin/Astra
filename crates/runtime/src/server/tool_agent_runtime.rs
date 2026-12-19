use serde_json::Value;

use astra_tools::agent_tool_contract::{
    AgentAction, agent_action_from_args, agent_fanout_action_from_args, has_malformed_tool_args,
};
use astra_tools::executor::DefaultToolExecutor;

use crate::orchestration::AgentToolContext;
use crate::server::tool_execution_result::{
    agent_tool_result_from_output, pre_dispatch_rejection_tool_result,
};
use crate::server::tool_local_transport::RuntimeToolExecutionResult;

pub(crate) async fn execute_agent_tool(
    _default_executor: &DefaultToolExecutor,
    agent_tool_context: Option<&AgentToolContext>,
    args: &Value,
    run_id: Option<&str>,
    tool_call_id: Option<&str>,
    delegation_model_admission: Option<&astra_turn_types::DelegationModelAdmission>,
) -> RuntimeToolExecutionResult {
    let scoped_context = agent_tool_context.map(|context| {
        let mut context = context.clone();
        if let Some(run_id) = run_id
            && matches!(agent_action_from_args(args), Ok(AgentAction::SendMessage))
        {
            context.run_id = run_id.to_string();
        }
        context.delegation_model_admission = delegation_model_admission.cloned();
        context
    });
    let agent_tool_context = scoped_context.as_ref();
    let correlated_args = correlated_agent_arguments(args, tool_call_id);
    if has_malformed_tool_args(args) {
        return agent_tool_result_from_output(
            "agent",
            crate::orchestration::handle_agent_tool(&correlated_args, agent_tool_context).await,
        )
        .into();
    }
    let action = match agent_action_from_args(args) {
        Ok(action) => action,
        Err(error) => {
            return agent_tool_result_from_output("agent", render_agent_error(error)).into();
        }
    };
    if agent_tool_context.is_none()
        && !astra_turn_core::tool::registry::meta::tool_allows_validation_without_runtime_binding(
            "agent",
            Some(action.as_str()),
        )
    {
        return agent_tool_result_from_output(
            "agent",
            crate::orchestration::render_agent_runtime_binding_error("agent", action.as_str()),
        )
        .into();
    }
    match action {
        AgentAction::RunChain => server_agent_run_chain_unavailable_result().into(),
        AgentAction::GetResult => {
            let mut agent_delivery = None;
            let output = crate::orchestration::agent_tool::prepare_agent_get_result(
                &correlated_args,
                agent_tool_context,
                &mut agent_delivery,
            )
            .await;
            RuntimeToolExecutionResult {
                result: agent_tool_result_from_output("agent", output),
                accepted_send: None,
                agent_delivery,
            }
        }
        AgentAction::Spawn | AgentAction::List | AgentAction::Wait | AgentAction::SendMessage => {
            let outcome = crate::orchestration::agent_tool::handle_agent_tool_observed(
                &correlated_args,
                agent_tool_context,
            )
            .await;
            RuntimeToolExecutionResult {
                result: agent_tool_result_from_output("agent", outcome.output),
                accepted_send: outcome.accepted_send,
                agent_delivery: None,
            }
        }
    }
}

fn server_agent_run_chain_unavailable_result() -> astra_tools::ToolResult {
    let mut result = pre_dispatch_rejection_tool_result(
        "The agent.run_chain action is local-executor-only and is not part of the server agent contract. Use start_work for durable task tracking, or call the visible tools directly."
            .to_string(),
    );
    result
        .metadata
        .get_or_insert_with(Default::default)
        .extend([
            (
                "error_kind".to_string(),
                Value::String("tool_action_not_available".to_string()),
            ),
            ("tool_name".to_string(), Value::String("agent".to_string())),
            ("action".to_string(), Value::String("run_chain".to_string())),
            (
                "available_actions".to_string(),
                serde_json::json!(["spawn", "list", "get_result", "wait", "send_message"]),
            ),
        ]);
    result
}

pub(crate) async fn execute_agent_fanout_tool(
    agent_tool_context: Option<&AgentToolContext>,
    args: &Value,
    tool_call_id: Option<&str>,
    delegation_model_admission: Option<&astra_turn_types::DelegationModelAdmission>,
    cancel_token: Option<&tokio_util::sync::CancellationToken>,
) -> RuntimeToolExecutionResult {
    if cancel_token.is_some_and(|token| token.is_cancelled()) {
        return astra_tools::cancelled_tool_result("agent_fanout", false).into();
    }
    let scoped_context = agent_tool_context.map(|context| {
        let mut context = context.clone();
        context.delegation_model_admission = delegation_model_admission.cloned();
        context
    });
    let agent_tool_context = scoped_context.as_ref();
    let correlated_args = correlated_agent_arguments(args, tool_call_id);
    let malformed = has_malformed_tool_args(args);
    if !malformed {
        let action = match agent_fanout_action_from_args(args) {
            Ok(action) => action,
            Err(error) => {
                return agent_tool_result_from_output("agent_fanout", render_agent_error(error))
                    .into();
            }
        };
        if agent_tool_context.is_none() {
            return agent_tool_result_from_output(
                "agent_fanout",
                crate::orchestration::render_agent_runtime_binding_error(
                    "agent_fanout",
                    action.as_str(),
                ),
            )
            .into();
        }
    }
    let mut agent_delivery = None;
    let output = crate::orchestration::agent_tool::prepare_agent_fanout(
        &correlated_args,
        agent_tool_context,
        None,
        &mut agent_delivery,
    )
    .await;
    let result = agent_tool_result_from_output("agent_fanout", output);
    RuntimeToolExecutionResult {
        result: if malformed {
            result
        } else {
            result.with_source_bounded_model_projection()
        },
        accepted_send: None,
        agent_delivery,
    }
}

fn correlated_agent_arguments(args: &Value, tool_call_id: Option<&str>) -> Value {
    let Some(tool_call_id) = tool_call_id.filter(|value| !value.is_empty()) else {
        return args.clone();
    };
    let Some(mut object) = args.as_object().cloned() else {
        return args.clone();
    };
    object.insert(
        "_tool_call_id".to_string(),
        Value::String(tool_call_id.to_string()),
    );
    Value::Object(object)
}

fn render_agent_error(error: String) -> String {
    astra_turn_core::orchestration::agent_result_wire::render_agent_tool_admission_error_with_kind(
        &error,
        Some(astra_core::ErrorKind::ToolInvalidArgs),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn forged_server_run_chain_is_typed_action_unavailable_not_agent_unavailable() {
        let result = server_agent_run_chain_unavailable_result();
        assert!(result.is_error);
        assert!(result.output.contains("local-executor-only"));
        assert!(!result.output.contains("Tool 'run_chain' not available"));
        let metadata = result.metadata.expect("typed metadata");
        assert_eq!(metadata["error_kind"], "tool_action_not_available");
        assert_eq!(metadata["disposition"], "rejected");
        assert_eq!(metadata["execution_started"], false);
        assert_eq!(metadata["tool_name"], "agent");
        assert_eq!(metadata["action"], "run_chain");
        assert_eq!(
            metadata["available_actions"],
            serde_json::json!(["spawn", "list", "get_result", "wait", "send_message"])
        );
    }
}
