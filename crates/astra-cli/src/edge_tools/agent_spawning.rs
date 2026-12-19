//! CLI bridge for the shared dynamic-agent tool handler.
//!
//! The `agent(action='spawn'|'get_result'|'send_message')` protocol lives in
//! `astra_runtime::orchestration::agent_tool`. Keep this module thin so CLI
//! and Web/server cannot drift in parsing, normalization, or result rendering.

use serde_json::Value;

pub use astra_runtime::orchestration::AgentToolContext as AgentActionContext;

/// Handle `agent(action='spawn')` using the shared runtime contract.
pub async fn handle_agent_spawn_action(args: &Value, ctx: Option<&AgentActionContext>) -> String {
    astra_runtime::orchestration::handle_agent_spawn_action(args, ctx).await
}

pub async fn handle_agent_list_action(args: &Value, ctx: Option<&AgentActionContext>) -> String {
    astra_runtime::orchestration::handle_agent_list_action(args, ctx).await
}

pub use astra_runtime::orchestration::agent_tool::{
    AGENT_DELIVERY_CHALLENGE, AgentDelivery, AgentDeliveryReceipt, prepare_agent_fanout,
    prepare_agent_get_result,
};

/// Owned by this turn's executor. Lost callbacks cannot retain unlimited pages;
/// eviction discards authority and leaves the child readable on a fresh call.
#[derive(Default)]
pub(super) struct PendingAgentResults(
    std::sync::Mutex<std::collections::VecDeque<(AgentDeliveryReceipt, AgentDelivery)>>,
);

impl PendingAgentResults {
    pub(super) fn stage(&self, run: &str, output: &str, delivery: AgentDelivery) -> uuid::Uuid {
        const MAX_PENDING: usize = 32;
        let challenge = uuid::Uuid::new_v4();
        let receipt = AgentDeliveryReceipt::new(run, challenge, output);
        let mut pending = astra_core::sync_poison::recover_mutex_lock(&self.0);
        if pending.len() == MAX_PENDING {
            pending.pop_front();
        }
        pending.push_back((receipt, delivery));
        challenge
    }

    pub(super) fn take(&self, receipt: &AgentDeliveryReceipt) -> Option<AgentDelivery> {
        let mut pending = astra_core::sync_poison::recover_mutex_lock(&self.0);
        let index = pending.iter().position(|(key, _)| key == receipt)?;
        pending.remove(index).map(|(_, delivery)| delivery)
    }
}

#[cfg(test)]
mod tests {
    use super::handle_agent_spawn_action;
    use serde_json::json;

    #[tokio::test]
    async fn wrapper_uses_shared_no_context_error() {
        let result = handle_agent_spawn_action(
            &json!({
                "description": "Test",
                "prompt": "Test prompt"
            }),
            None,
        )
        .await;

        assert!(
            result.contains("multi-agent runtime is not connected"),
            "{result}"
        );
        assert!(result.contains("\"status\":\"failed\""), "{result}");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&result).unwrap()["error_kind"].as_str(),
            Some(astra_core::ErrorKind::ToolBinding.as_str())
        );
    }
}
