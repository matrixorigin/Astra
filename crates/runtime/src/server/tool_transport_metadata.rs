use serde_json::{Map, Value, json};

use super::tool_execution_binding::{
    ExecutorBinding, ExecutorStatus, ToolExecutionRequest, ToolTransportKind, WorkspaceAuthority,
    WorkspaceBinding, WorkspaceBindingKind, capacity_provider_type_for_workspace_executor,
    runtime_execution_provider_id_for_executor,
};

/// A retained receipt carries the original outcome. It cannot establish
/// a second execution, or resolve an unknown effect or a rejection.
pub(super) fn mark_receipt_reused(result: &mut astra_tools::ToolResult) {
    let fields = result.metadata.get_or_insert_default();
    fields.remove("edge_execution_ms");
    if !astra_tools::execution_outcome::outcome_is_unknown(Some(fields))
        && !astra_tools::execution_outcome::execution_was_not_started(Some(fields))
    {
        fields.insert("disposition".into(), Value::String("reused".into()));
    }
}

pub const TOOL_ERROR_KIND_APPROVAL_TIMEOUT: &str = "approval_timeout";
pub const TOOL_ERROR_KIND_TOOL_TIMEOUT: &str = "tool_timeout";
pub const TOOL_ERROR_KIND_WORKSPACE_PATH_MISMATCH: &str = "workspace_path_mismatch";
pub const TOOL_ERROR_KIND_AGENT_WAITING: &str = "agent_waiting";
pub const TOOL_ERROR_KIND_EXECUTOR_OFFLINE: &str = "executor_offline";
pub const RUN_BLOCKED_REASON_EXECUTOR_OFFLINE: &str = TOOL_ERROR_KIND_EXECUTOR_OFFLINE;
pub const TOOL_ERROR_KIND_TRANSPORT_DISCONNECTED: &str = "transport_disconnected";
pub const TOOL_ERROR_KIND_TRANSPORT_UNAVAILABLE: &str = "transport_unavailable";
pub const TOOL_ERROR_KIND_CANCELLED: &str = "cancelled";
pub const TOOL_ERROR_KIND_CAPABILITY_DENIED: &str = "capability_denied";
pub const RUN_BLOCKED_REASON_TRANSPORT_DISCONNECTED: &str = TOOL_ERROR_KIND_TRANSPORT_DISCONNECTED;
pub const RUN_BLOCKED_REASON_TRANSPORT_UNAVAILABLE: &str = TOOL_ERROR_KIND_TRANSPORT_UNAVAILABLE;
pub const TOOL_ERROR_KIND_ROUTE_MISMATCH: &str = "route_mismatch";
pub const RUN_BLOCKED_REASON_ROUTE_MISMATCH: &str = TOOL_ERROR_KIND_ROUTE_MISMATCH;

pub(crate) fn cancelled_runtime_tool_result(
    request: &ToolExecutionRequest,
    binding: &astra_runtime_env::RunBinding,
    transport: ToolTransportKind,
) -> astra_tools::ToolResult {
    cancelled_runtime_tool_result_for_binding(
        &request.workspace,
        &request.executor,
        &request.tool_name,
        binding,
        transport,
    )
}

pub(crate) fn cancelled_runtime_tool_result_for_binding(
    workspace: &WorkspaceBinding,
    executor: &ExecutorBinding,
    tool_name: &str,
    binding: &astra_runtime_env::RunBinding,
    transport: ToolTransportKind,
) -> astra_tools::ToolResult {
    let mut metadata = delivered_binding_event_fields(workspace, executor, transport);
    attach_runtime_policy_metadata(&mut metadata, binding);
    metadata.insert("cancelled".to_string(), Value::Bool(true));
    let message = format!("Tool '{tool_name}' was not executed because the run was cancelled");
    let error = astra_runtime_env::RuntimeError::new(
        astra_runtime_env::RuntimeErrorKind::Cancelled,
        message.clone(),
    );
    attach_runtime_error_metadata(&mut metadata, &error, TOOL_ERROR_KIND_CANCELLED);
    // The metadata is authoritative for the UI and durable event stream, but
    // the model boundary historically received only the plain message.  That
    // made an expected parent cancellation look like an unclassified tool
    // failure and encouraged blind retries. Keep the human-readable message,
    // while carrying the same terminal state in a small typed envelope so all
    // transports expose one machine-readable contract.
    let output = json!({
        "status": "cancelled",
        "error_kind": TOOL_ERROR_KIND_CANCELLED,
        "error": message,
        "executed": false,
        "retryable": false,
        "next_action": "stop_or_resume_parent_turn",
    })
    .to_string();
    astra_tools::ToolResult {
        output,
        metadata: Some(metadata),
        is_error: true,
        exit_semantics: Some(astra_tools::exit_semantics::ExitSemantics::ExecutionError),
    }
    .with_execution_not_started()
}

pub(crate) fn attach_runtime_policy_metadata(
    metadata: &mut Map<String, Value>,
    binding: &astra_runtime_env::RunBinding,
) {
    metadata
        .entry("runtime".to_string())
        .or_insert_with(|| serde_json::to_value(&binding.runtime).unwrap_or(Value::Null));
    let policy = astra_runtime_env::CompiledRuntimePolicy::initial(binding.policy.clone());
    metadata.entry("policy".to_string()).or_insert_with(|| {
        json!({
            "revision": policy.revision,
            "update_mode": policy.update_mode,
            "intent": policy.intent,
        })
    });
    metadata
        .entry("runtime_environment".to_string())
        .or_insert_with(|| serde_json::to_value(binding).unwrap_or(Value::Null));
}

pub(crate) fn attach_runtime_result_binding(
    result: &mut astra_tools::ToolResult,
    workspace: &WorkspaceBinding,
    executor: &ExecutorBinding,
    binding: &astra_runtime_env::RunBinding,
    transport: ToolTransportKind,
) {
    let fields = result.metadata.get_or_insert_default();
    fields.extend(delivered_binding_event_fields(
        workspace, executor, transport,
    ));
    attach_runtime_policy_metadata(fields, binding);
}

pub(crate) fn attach_runtime_error_metadata(
    metadata: &mut Map<String, Value>,
    error: &astra_runtime_env::RuntimeError,
    reason: &str,
) {
    metadata.insert("status".to_string(), Value::String("failed".to_string()));
    metadata.insert(
        "error_kind".to_string(),
        Value::String(error.kind.to_string()),
    );
    metadata.insert("reason".to_string(), Value::String(reason.to_string()));
    metadata.insert("blocked".to_string(), Value::Bool(true));
    metadata.insert("retryable".to_string(), Value::Bool(error.retryable));
    metadata.insert(
        "execution_started".to_string(),
        Value::Bool(error.execution_started),
    );
    metadata.insert(
        "side_effects_maybe".to_string(),
        Value::Bool(error.side_effects_maybe),
    );
    metadata.insert(
        "next_action".to_string(),
        serde_json::to_value(error.next_action).unwrap_or(Value::Null),
    );
    metadata.insert(
        "runtime_error".to_string(),
        serde_json::to_value(error).unwrap_or(Value::Null),
    );
    metadata.insert(
        "result_class".to_string(),
        Value::String("execution_error".to_string()),
    );
}

pub(crate) fn delivered_binding_event_fields(
    workspace: &WorkspaceBinding,
    executor: &ExecutorBinding,
    transport: ToolTransportKind,
) -> Map<String, Value> {
    let mut delivered_executor = executor.clone();
    delivered_executor.transport = transport;
    delivered_executor.status = ExecutorStatus::Online;
    binding_event_fields(workspace, &delivered_executor)
}

pub fn binding_event_fields(
    workspace: &WorkspaceBinding,
    executor: &ExecutorBinding,
) -> Map<String, Value> {
    let mut fields = Map::new();
    fields.insert(
        "workspace".to_string(),
        serde_json::to_value(workspace).unwrap_or(Value::Null),
    );
    fields.insert(
        "executor".to_string(),
        serde_json::to_value(executor).unwrap_or(Value::Null),
    );
    fields.insert(
        "transport".to_string(),
        serde_json::to_value(executor.transport).unwrap_or(Value::Null),
    );
    fields.insert(
        "capacity_provider_coverage".to_string(),
        serde_json::to_value(capacity_provider_coverage(workspace, executor))
            .unwrap_or(Value::Null),
    );
    fields
}

pub fn capacity_provider_coverage(
    workspace: &WorkspaceBinding,
    executor: &ExecutorBinding,
) -> Vec<astra_turn_core::introspect::CapacityProviderCoverageEntry> {
    let mut providers = vec![
        astra_runtime_env::CapacityProviderCoverageEntry::ready(
            astra_runtime_env::CapacityProviderType::ServerService,
            "server-builtin",
            astra_runtime_env::server_service_capabilities(),
        ),
        astra_runtime_env::CapacityProviderCoverageEntry::ready(
            astra_runtime_env::CapacityProviderType::ControlPlane,
            "server-control-plane",
            astra_runtime_env::control_plane_capabilities([astra_runtime_env::CAP_MULTI_AGENT]),
        ),
    ];

    providers.push(runtime_executor_coverage(workspace, executor));
    providers
}

fn runtime_executor_coverage(
    workspace: &WorkspaceBinding,
    executor: &ExecutorBinding,
) -> astra_turn_core::introspect::CapacityProviderCoverageEntry {
    let authority_bound = !matches!(
        workspace.authority,
        WorkspaceAuthority::None | WorkspaceAuthority::Unknown
    );
    let workspace_bound = authority_bound
        && match workspace.kind {
            WorkspaceBindingKind::EdgeWorkspace => true,
            WorkspaceBindingKind::ServerSandbox | WorkspaceBindingKind::CloudWorkspace => {
                workspace.cwd.is_some()
            }
            WorkspaceBindingKind::LocalFilesystem
            | WorkspaceBindingKind::None
            | WorkspaceBindingKind::Unknown => false,
        };
    if !workspace_bound {
        return astra_runtime_env::CapacityProviderCoverageEntry::unavailable(
            astra_runtime_env::CapacityProviderType::Sandbox,
            "workspace-executor",
            astra_runtime_env::CapacityProviderStatus::Unbound,
            "no_workspace_provider_bound",
        );
    }

    let provider_id = runtime_execution_provider_id_for_executor(executor);
    let provider_type =
        capacity_provider_type_for_workspace_executor(workspace.kind, executor.kind);

    if matches!(
        provider_type,
        astra_runtime_env::CapacityProviderType::Unknown
    ) {
        return astra_turn_core::introspect::CapacityProviderCoverageEntry {
            provider_type,
            provider_id,
            status: astra_runtime_env::CapacityProviderStatus::Unbound,
            capabilities: Vec::new(),
            unavailable_reason: Some("workspace_executor_binding_mismatch".to_string()),
        };
    }

    let status = match executor.status {
        ExecutorStatus::Online => astra_runtime_env::CapacityProviderStatus::Ready,
        ExecutorStatus::Degraded => astra_runtime_env::CapacityProviderStatus::Degraded,
        ExecutorStatus::Offline | ExecutorStatus::Unknown => {
            astra_runtime_env::CapacityProviderStatus::Offline
        }
    };
    let unavailable_reason = match executor.status {
        ExecutorStatus::Online | ExecutorStatus::Degraded => None,
        ExecutorStatus::Offline => Some("executor_offline".to_string()),
        ExecutorStatus::Unknown => Some("executor_status_unknown_offline".to_string()),
    };
    let capabilities = if unavailable_reason.is_some() {
        Vec::new()
    } else {
        astra_runtime_env::workspace_runtime_capabilities(workspace.authority)
    };

    astra_turn_core::introspect::CapacityProviderCoverageEntry {
        provider_type,
        provider_id,
        status,
        capabilities,
        unavailable_reason,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn provider(
        providers: &[astra_turn_core::introspect::CapacityProviderCoverageEntry],
        provider_type: astra_runtime_env::CapacityProviderType,
    ) -> &astra_turn_core::introspect::CapacityProviderCoverageEntry {
        providers
            .iter()
            .find(|provider| provider.provider_type == provider_type)
            .unwrap_or_else(|| panic!("{provider_type} provider coverage"))
    }

    #[test]
    fn no_workspace_reports_sandbox_unbound() {
        let providers = capacity_provider_coverage(
            &WorkspaceBinding::none(),
            &ExecutorBinding::server_control_plane(),
        );

        assert!(providers.iter().any(
            |provider| provider.provider_type == "server_service" && provider.status == "ready"
        ));
        let runtime = provider(&providers, astra_runtime_env::CapacityProviderType::Sandbox);
        assert_eq!(runtime.provider_id, "workspace-executor");
        assert_eq!(runtime.status, "unbound");
        assert_eq!(
            runtime.unavailable_reason.as_deref(),
            Some("no_workspace_provider_bound")
        );
        assert!(runtime.capabilities.is_empty());
    }

    #[test]
    fn server_sandbox_reports_sandbox_ready() {
        let providers = capacity_provider_coverage(
            &WorkspaceBinding::server_sandbox("/tmp/astra-workspace"),
            &ExecutorBinding::server_local(),
        );

        let runtime = provider(&providers, astra_runtime_env::CapacityProviderType::Sandbox);
        assert_eq!(runtime.status, "ready");
        assert!(runtime.unavailable_reason.is_none());
        assert!(
            runtime
                .capabilities
                .iter()
                .any(|cap| cap == "workspace_read")
        );
        assert!(runtime.capabilities.iter().any(|cap| cap == "shell"));
        assert!(runtime.capabilities.iter().any(|cap| cap == "git"));
    }

    #[test]
    fn edge_workspace_without_server_cwd_reports_edge_capacity_ready() {
        let providers = capacity_provider_coverage(
            &WorkspaceBinding {
                kind: WorkspaceBindingKind::EdgeWorkspace,
                display_name: "MacBook Pro".to_string(),
                cwd: None,
                authority: WorkspaceAuthority::ReadWrite,
            },
            &ExecutorBinding::edge_agent(
                "edge-1",
                "MacBook Pro",
                ToolTransportKind::EdgeWs,
                ExecutorStatus::Online,
            ),
        );

        let runtime = provider(
            &providers,
            astra_runtime_env::CapacityProviderType::EdgeCapacity,
        );
        assert_eq!(runtime.provider_id, "edge-1");
        assert_eq!(runtime.status, "ready");
        assert!(runtime.unavailable_reason.is_none());
        assert!(
            runtime
                .capabilities
                .iter()
                .any(|cap| cap == "workspace_read")
        );
        assert!(runtime.capabilities.iter().any(|cap| cap == "shell"));
        assert!(runtime.capabilities.iter().any(|cap| cap == "git"));
    }

    #[test]
    fn edge_offline_reports_edge_capacity_offline() {
        let providers = capacity_provider_coverage(
            &WorkspaceBinding::edge_workspace(
                "MacBook Pro",
                "/Users/test/project",
                WorkspaceAuthority::ReadWrite,
            ),
            &ExecutorBinding::edge_agent(
                "edge-1",
                "MacBook Pro",
                ToolTransportKind::EdgeWs,
                ExecutorStatus::Offline,
            ),
        );

        let runtime = provider(
            &providers,
            astra_runtime_env::CapacityProviderType::EdgeCapacity,
        );
        assert_eq!(runtime.status, "offline");
        assert_eq!(
            runtime.unavailable_reason.as_deref(),
            Some("executor_offline")
        );
        assert!(runtime.capabilities.is_empty());
    }

    #[test]
    fn mismatched_workspace_executor_reports_unbound_provider() {
        let providers = capacity_provider_coverage(
            &WorkspaceBinding::server_sandbox("/tmp/astra-workspace"),
            &ExecutorBinding::edge_agent(
                "edge-1",
                "MacBook Pro",
                ToolTransportKind::EdgeWs,
                ExecutorStatus::Online,
            ),
        );

        let runtime = provider(&providers, astra_runtime_env::CapacityProviderType::Unknown);
        assert_eq!(runtime.provider_id, "edge-1");
        assert_eq!(runtime.status, "unbound");
        assert_eq!(
            runtime.unavailable_reason.as_deref(),
            Some("workspace_executor_binding_mismatch")
        );
        assert!(runtime.capabilities.is_empty());
    }

    #[test]
    fn binding_event_fields_include_capacity_provider_coverage() {
        let fields =
            binding_event_fields(&WorkspaceBinding::none(), &ExecutorBinding::server_local());
        let coverage = fields
            .get("capacity_provider_coverage")
            .and_then(Value::as_array)
            .expect("capacity coverage array");
        assert!(
            coverage.iter().any(|entry| {
                entry.get("provider_type").and_then(Value::as_str) == Some("sandbox")
                    && entry.get("status").and_then(Value::as_str) == Some("unbound")
            }),
            "{coverage:?}"
        );
    }
}
