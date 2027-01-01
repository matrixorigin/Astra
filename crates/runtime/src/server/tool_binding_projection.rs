use std::collections::HashSet;
use std::sync::OnceLock;

use astra_runtime_env::CapacityProvider;
use astra_turn_core::tool::schema::tool_schema_name;
use serde_json::Value;

use crate::server::tool_admission::{
    ToolAdmissionContext, ToolAdmissionDecision, ToolHiddenReason,
    active_provider_declarations_for_binding, has_explicit_runtime_executor_provider,
};
use crate::server::tool_route_selection::ToolExecutionRouteKind;

use super::tool_execution_binding::{
    ExecutorBinding, ExecutorBindingKind, ExecutorStatus, ToolExecutionRequest, ToolPolicySnapshot,
    ToolTransportKind, WorkspaceAuthority, WorkspaceBinding, WorkspaceBindingKind,
};

pub(crate) fn edge_tool_allowed_by_workspace_authority(
    authority: WorkspaceAuthority,
    tool_name: &str,
    registry: &astra_runtime_env::ToolRegistry,
) -> bool {
    authority != WorkspaceAuthority::ReadOnly
        || registry
            .get(tool_name)
            .is_some_and(astra_runtime_env::ToolSpec::is_read_only_execution_capability)
}

/// One authorization boundary's provider projection, shared by all tool decisions.
/// Callers must build a fresh snapshot after approval or another await boundary.
pub(crate) struct ToolBindingAdmissionSnapshot<'a> {
    schemas: &'a [Value],
    workspace: &'a WorkspaceBinding,
    executor: &'a ExecutorBinding,
    runtime: Option<&'a astra_runtime_env::RuntimeBinding>,
    registry: &'a astra_runtime_env::ToolRegistry,
    context: ToolAdmissionContext,
    providers: Vec<astra_runtime_env::CapacityProviderDeclaration>,
}

impl<'a> ToolBindingAdmissionSnapshot<'a> {
    pub(crate) fn new(
        schemas: &'a [Value],
        workspace: &'a WorkspaceBinding,
        executor: &'a ExecutorBinding,
        runtime: Option<&'a astra_runtime_env::RuntimeBinding>,
        registry: &'a astra_runtime_env::ToolRegistry,
        context: ToolAdmissionContext,
    ) -> Self {
        let providers = active_provider_declarations_for_binding(
            schemas, workspace, executor, runtime, registry, &context,
        );
        Self {
            schemas,
            workspace,
            executor,
            runtime,
            registry,
            context,
            providers,
        }
    }

    pub(super) fn providers(&self) -> &[astra_runtime_env::CapacityProviderDeclaration] {
        &self.providers
    }

    pub(crate) fn decision(&self, tool_name: &str) -> ToolAdmissionDecision {
        resolve_tool_visibility_for_providers_with_context_and_schemas(
            tool_name,
            self.schemas,
            self.workspace,
            self.executor,
            self.runtime,
            &self.providers,
            self.registry,
            &self.context,
        )
    }
}

const EDGE_CLIENT_WORKSPACE_SENTINEL_CWD: &str = "__edge_client_provided_workspace__";

pub fn capability_filter_tool_schemas_for_binding(
    schemas: Vec<Value>,
    workspace: &WorkspaceBinding,
    executor: &ExecutorBinding,
    runtime: Option<&astra_runtime_env::RuntimeBinding>,
) -> Vec<Value> {
    capability_filter_tool_schemas_for_binding_with_context(
        schemas,
        workspace,
        executor,
        runtime,
        ToolAdmissionContext::default(),
    )
}

pub(crate) fn capability_filter_tool_schemas_for_binding_with_context(
    schemas: Vec<Value>,
    workspace: &WorkspaceBinding,
    executor: &ExecutorBinding,
    runtime: Option<&astra_runtime_env::RuntimeBinding>,
    admission_context: ToolAdmissionContext,
) -> Vec<Value> {
    let registry = astra_runtime_env::ToolRegistry::builtins();
    let snapshot = ToolBindingAdmissionSnapshot::new(
        &schemas,
        workspace,
        executor,
        runtime,
        &registry,
        admission_context,
    );
    let prompt_schema_conflicts =
        astra_core::tool_schema::prompt_schema_conflicting_tool_names(&schemas);
    let mut seen_mcp_tool_names = HashSet::new();
    schemas
        .iter()
        .filter(|schema| {
            let Some(tool_name) = tool_schema_name(schema) else {
                return false;
            };
            if astra_runtime_env::is_mcp_namespaced_tool_name(tool_name) {
                if prompt_schema_conflicts.contains(tool_name) {
                    return false;
                }
                if !seen_mcp_tool_names.insert(tool_name.to_string()) {
                    return false;
                }
            }
            if !snapshot
                .providers
                .iter()
                .any(|provider| provider.declares_tool(tool_name))
            {
                return false;
            }
            let admission = snapshot.decision(tool_name);
            admission.visible
        })
        .cloned()
        .collect()
}

pub(crate) fn resolve_tool_visibility_for_binding_with_context(
    tool_name: &str,
    schemas: &[Value],
    workspace: &WorkspaceBinding,
    executor: &ExecutorBinding,
    runtime: Option<&astra_runtime_env::RuntimeBinding>,
    registry: &astra_runtime_env::ToolRegistry,
    admission_context: ToolAdmissionContext,
) -> ToolAdmissionDecision {
    ToolBindingAdmissionSnapshot::new(
        schemas,
        workspace,
        executor,
        runtime,
        registry,
        admission_context,
    )
    .decision(tool_name)
}

fn resolve_tool_visibility_for_providers_with_context_and_schemas(
    tool_name: &str,
    schemas: &[Value],
    workspace: &WorkspaceBinding,
    executor: &ExecutorBinding,
    runtime: Option<&astra_runtime_env::RuntimeBinding>,
    providers: &[astra_runtime_env::CapacityProviderDeclaration],
    registry: &astra_runtime_env::ToolRegistry,
    admission_context: &ToolAdmissionContext,
) -> ToolAdmissionDecision {
    let mut admission =
        crate::server::tool_admission::resolve_tool_admission_for_providers_with_context(
            tool_name,
            workspace,
            executor,
            providers,
            registry,
            admission_context,
        );
    if admission.visible
        && !runtime_surface_allows_selected_decision(
            &admission,
            schemas,
            workspace,
            executor,
            runtime,
            &ToolPolicySnapshot::default(),
            providers,
            registry,
            admission_context,
        )
    {
        admission.visible = false;
        admission.hidden_reason = Some(ToolHiddenReason::RuntimeSurfaceDenied);
    }
    admission
}

fn runtime_surface_allows_selected_decision(
    admission: &ToolAdmissionDecision,
    schemas: &[Value],
    workspace: &WorkspaceBinding,
    executor: &ExecutorBinding,
    runtime: Option<&astra_runtime_env::RuntimeBinding>,
    policy: &ToolPolicySnapshot,
    providers: &[astra_runtime_env::CapacityProviderDeclaration],
    registry: &astra_runtime_env::ToolRegistry,
    context: &ToolAdmissionContext,
) -> bool {
    let tool_name = admission.tool_name.as_str();
    // An immutable Edge execution ceiling must constrain both discovery and
    // dispatch. A provider declaration cannot make an unexecutable tool visible.
    if admission.selected_route() == ToolExecutionRouteKind::EdgeBound
        && !edge_tool_allowed_by_workspace_authority(workspace.authority, tool_name, registry)
    {
        return false;
    }
    // A capability-scoped runtime provider may own a schema that is not in the
    // server builtin registry. It is admitted only when the exact full schema
    // carried by the provider matches the digest bound into the selected
    // runtime declaration. A selected offer or tool name by itself is not an
    // authorization bypass.
    if registry.get(tool_name).is_none() {
        if let Some(expected_digest) = context.runtime_declared_tool_schema_digests.get(tool_name) {
            let schema_matches = schemas.iter().any(|schema| {
                tool_schema_name(schema) == Some(tool_name)
                    && astra_runtime_env::canonical_tool_schema_digest(schema) == *expected_digest
            });
            if !schema_matches
                || !admission.selected_offer.as_ref().is_some_and(|offer| {
                    offer.provider_type.is_runtime_executor()
                        && !matches!(offer.route, ToolExecutionRouteKind::Unsupported)
                        && providers
                            .iter()
                            .any(|provider| provider.provider_id == offer.provider_id)
                })
            {
                return false;
            }
            return true;
        }
    }
    // Validate the surface against the provider selected by admission, not
    // against the request's original executor. Shared tools can legitimately
    // select server service while the workspace executor is edge-bound, and
    // request-scoped MCP uses its own transport with no workspace.
    let (surface_workspace, surface_executor, surface_runtime) = match admission.selected_route() {
        ToolExecutionRouteKind::RequestScopedMcp => (
            WorkspaceBinding::none(),
            ExecutorBinding::request_scoped_mcp(),
            None,
        ),
        ToolExecutionRouteKind::ServerRuntime => {
            (workspace.clone(), ExecutorBinding::server_local(), None)
        }
        ToolExecutionRouteKind::ServerControlPlane => (
            WorkspaceBinding::none(),
            ExecutorBinding::server_control_plane(),
            None,
        ),
        _ => (workspace.clone(), executor.clone(), runtime.cloned()),
    };
    let binding = runtime_environment_binding_for_parts_with_provider_declarations(
        tool_name,
        &surface_workspace,
        &surface_executor,
        surface_runtime,
        policy,
        registry,
        providers,
    );
    astra_runtime_env::CapabilityResolver
        .check_tool_call_for_surface(
            registry,
            tool_name,
            &serde_json::json!({}),
            &binding.capabilities,
            &binding.tool_surface,
        )
        .is_ok()
}

pub fn capability_filter_edge_provided_tool_schemas_for_binding(
    schemas: Vec<Value>,
    workspace: &WorkspaceBinding,
    executor: &ExecutorBinding,
    runtime: Option<&astra_runtime_env::RuntimeBinding>,
) -> Vec<Value> {
    capability_filter_tool_schemas_for_binding(schemas, workspace, executor, runtime)
}

pub(crate) fn capability_filter_edge_provided_tool_schemas_for_binding_with_context(
    schemas: Vec<Value>,
    workspace: &WorkspaceBinding,
    executor: &ExecutorBinding,
    runtime: Option<&astra_runtime_env::RuntimeBinding>,
    admission_context: ToolAdmissionContext,
) -> Vec<Value> {
    capability_filter_tool_schemas_for_binding_with_context(
        schemas,
        workspace,
        executor,
        runtime,
        admission_context,
    )
}

pub fn capability_filtered_server_tool_schemas(
    capabilities: &astra_turn_core::capability::CapabilitySet,
    workspace: &WorkspaceBinding,
    executor: &ExecutorBinding,
    runtime: Option<&astra_runtime_env::RuntimeBinding>,
) -> Vec<Value> {
    capability_filtered_server_tool_schemas_with_context(
        capabilities,
        workspace,
        executor,
        runtime,
        ToolAdmissionContext::default(),
    )
}

pub(crate) fn capability_filtered_server_tool_schemas_with_context(
    capabilities: &astra_turn_core::capability::CapabilitySet,
    workspace: &WorkspaceBinding,
    executor: &ExecutorBinding,
    runtime: Option<&astra_runtime_env::RuntimeBinding>,
    admission_context: ToolAdmissionContext,
) -> Vec<Value> {
    let mut pool = crate::capabilities::server_builtin_tool_schemas(capabilities);
    if has_explicit_runtime_executor_provider(workspace, executor, runtime) {
        extend_tool_schema_pool_prefer_extra_for_duplicates(
            &mut pool,
            crate::capabilities::runtime_executor_tool_schemas(capabilities),
        );
    }
    capability_filter_tool_schemas_for_binding_with_context(
        pool,
        workspace,
        executor,
        runtime,
        admission_context,
    )
}

fn extend_tool_schema_pool_prefer_extra_for_duplicates(pool: &mut Vec<Value>, extra: Vec<Value>) {
    let mut index_by_name = pool
        .iter()
        .enumerate()
        .filter_map(|(index, schema)| {
            tool_schema_name(schema).map(|name| (name.to_string(), index))
        })
        .collect::<std::collections::HashMap<_, _>>();
    for schema in extra {
        let Some(name) = tool_schema_name(&schema).map(str::to_string) else {
            continue;
        };
        if let Some(index) = index_by_name.get(&name).copied() {
            pool[index] = schema;
        } else {
            index_by_name.insert(name, pool.len());
            pool.push(schema);
        }
    }
}

impl ToolExecutionRequest {
    pub fn runtime_environment_binding(
        &self,
        registry: &astra_runtime_env::ToolRegistry,
    ) -> astra_runtime_env::RunBinding {
        runtime_environment_binding_for_parts(
            &self.tool_name,
            &self.workspace,
            &self.executor,
            self.runtime.clone(),
            &self.policy,
            registry,
        )
    }
}

pub(crate) fn runtime_environment_binding_for_parts(
    tool_name: &str,
    workspace: &WorkspaceBinding,
    executor: &ExecutorBinding,
    runtime: Option<astra_runtime_env::RuntimeBinding>,
    policy: &ToolPolicySnapshot,
    registry: &astra_runtime_env::ToolRegistry,
) -> astra_runtime_env::RunBinding {
    let runtime = runtime.unwrap_or_else(|| runtime_env_runtime_binding(workspace, executor));
    let workspace_binding = runtime_env_workspace_binding(workspace);
    let executor_binding = runtime_env_executor_binding(tool_name, workspace, executor);
    let policy_intent = runtime_env_policy_intent(workspace, policy);
    if is_explicit_request_scoped_mcp_binding(tool_name, executor) {
        let providers = vec![astra_runtime_env::request_scoped_mcp_provider(
            "request-scoped-mcp",
            [tool_name.to_string()],
        )];
        return astra_runtime_env::RunBinding::resolve_with_provider_declarations(
            workspace_binding,
            executor_binding,
            runtime,
            policy_intent,
            registry,
            &providers,
        );
    }
    astra_runtime_env::RunBinding::resolve(
        workspace_binding,
        executor_binding,
        runtime,
        policy_intent,
        registry,
    )
}

pub(crate) fn runtime_environment_binding_for_parts_with_provider_declarations(
    tool_name: &str,
    workspace: &WorkspaceBinding,
    executor: &ExecutorBinding,
    runtime: Option<astra_runtime_env::RuntimeBinding>,
    policy: &ToolPolicySnapshot,
    registry: &astra_runtime_env::ToolRegistry,
    providers: &[astra_runtime_env::CapacityProviderDeclaration],
) -> astra_runtime_env::RunBinding {
    let runtime = runtime.unwrap_or_else(|| runtime_env_runtime_binding(workspace, executor));
    astra_runtime_env::RunBinding::resolve_with_provider_declarations(
        runtime_env_workspace_binding(workspace),
        runtime_env_executor_binding(tool_name, workspace, executor),
        runtime,
        runtime_env_policy_intent(workspace, policy),
        registry,
        providers,
    )
}

fn is_explicit_request_scoped_mcp_binding(tool_name: &str, executor: &ExecutorBinding) -> bool {
    astra_runtime_env::is_mcp_namespaced_tool_name(tool_name)
        && matches!(executor.kind, ExecutorBindingKind::Mcp)
}

fn runtime_env_workspace_binding(
    workspace: &WorkspaceBinding,
) -> astra_runtime_env::WorkspaceBinding {
    // WorkspaceAuthority and WorkspaceBindingKind are now the same type
    // (re-exported from astra_runtime_env).  LocalFilesystem is a
    // client-only variant; map it to Unknown on the server side.
    let authority = workspace.authority;
    let kind = match workspace.kind {
        WorkspaceBindingKind::LocalFilesystem => astra_runtime_env::WorkspaceBindingKind::Unknown,
        other => other,
    };
    astra_runtime_env::WorkspaceBinding {
        kind,
        display_name: workspace.display_name.clone(),
        cwd: runtime_env_workspace_cwd(workspace),
        authority,
        persistent: matches!(
            workspace.kind,
            WorkspaceBindingKind::ServerSandbox
                | WorkspaceBindingKind::EdgeWorkspace
                | WorkspaceBindingKind::CloudWorkspace
        ),
    }
}

fn runtime_env_workspace_cwd(workspace: &WorkspaceBinding) -> Option<String> {
    workspace.cwd.clone().or_else(|| {
        matches!(workspace.kind, WorkspaceBindingKind::EdgeWorkspace)
            .then(|| EDGE_CLIENT_WORKSPACE_SENTINEL_CWD.to_string())
    })
}

fn runtime_env_executor_binding(
    tool_name: &str,
    workspace: &WorkspaceBinding,
    executor: &ExecutorBinding,
) -> astra_runtime_env::ExecutorBinding {
    let request_scoped_mcp = is_explicit_request_scoped_mcp_binding(tool_name, executor);
    let server_owned_tool =
        is_server_control_plane_tool(tool_name) || is_server_runtime_tool(tool_name);
    let no_workspace_control_plane = matches!(workspace.kind, WorkspaceBindingKind::None)
        && matches!(
            executor.kind,
            ExecutorBindingKind::ServerLocal
                | ExecutorBindingKind::Mcp
                | ExecutorBindingKind::Unknown
        );
    let kind = if request_scoped_mcp {
        astra_runtime_env::ExecutorBindingKind::Mcp
    } else if server_owned_tool || no_workspace_control_plane {
        astra_runtime_env::ExecutorBindingKind::ControlPlane
    } else {
        match executor.kind {
            ExecutorBindingKind::ServerLocal => {
                astra_runtime_env::ExecutorBindingKind::ServerRuntime
            }
            ExecutorBindingKind::EdgeAgent => astra_runtime_env::ExecutorBindingKind::EdgeAgent,
            ExecutorBindingKind::OrchestratorManaged => {
                astra_runtime_env::ExecutorBindingKind::OrchestratorManaged
            }
            ExecutorBindingKind::ThinClient => astra_runtime_env::ExecutorBindingKind::ControlPlane,
            ExecutorBindingKind::Mcp => astra_runtime_env::ExecutorBindingKind::ControlPlane,
            ExecutorBindingKind::Unknown => astra_runtime_env::ExecutorBindingKind::Unknown,
        }
    };
    let transport = if request_scoped_mcp {
        astra_runtime_env::ToolTransportKind::McpHttp
    } else if server_owned_tool {
        astra_runtime_env::ToolTransportKind::InProcess
    } else {
        match executor.transport {
            ToolTransportKind::ServerLocal => astra_runtime_env::ToolTransportKind::InProcess,
            ToolTransportKind::EdgeWs => astra_runtime_env::ToolTransportKind::EdgeWebSocket,
            ToolTransportKind::EdgeLedger => astra_runtime_env::ToolTransportKind::EdgeLedger,
            ToolTransportKind::McpHttp => astra_runtime_env::ToolTransportKind::McpHttp,
            ToolTransportKind::GatewayRelay => astra_runtime_env::ToolTransportKind::GatewayRelay,
            ToolTransportKind::SandboxResidentAgent => {
                astra_runtime_env::ToolTransportKind::SandboxResidentAgent
            }
            ToolTransportKind::Unknown => astra_runtime_env::ToolTransportKind::Unknown,
        }
    };
    astra_runtime_env::ExecutorBinding {
        kind,
        executor_id: if request_scoped_mcp {
            "request-scoped-mcp".to_string()
        } else if server_owned_tool {
            "server-runtime".to_string()
        } else {
            executor.executor_id.clone()
        },
        display_name: if request_scoped_mcp {
            "Request-scoped MCP".to_string()
        } else if server_owned_tool {
            "Server runtime".to_string()
        } else {
            executor.display_name.clone()
        },
        transport,
        status: if request_scoped_mcp || server_owned_tool {
            astra_runtime_env::ExecutorStatus::Online
        } else {
            match executor.status {
                ExecutorStatus::Online => astra_runtime_env::ExecutorStatus::Online,
                ExecutorStatus::Offline => astra_runtime_env::ExecutorStatus::Offline,
                ExecutorStatus::Degraded => astra_runtime_env::ExecutorStatus::Degraded,
                ExecutorStatus::Unknown => astra_runtime_env::ExecutorStatus::Unknown,
            }
        },
    }
}

fn runtime_env_runtime_binding(
    workspace: &WorkspaceBinding,
    executor: &ExecutorBinding,
) -> astra_runtime_env::RuntimeBinding {
    if matches!(workspace.kind, WorkspaceBindingKind::None)
        || matches!(
            executor.status,
            ExecutorStatus::Offline | ExecutorStatus::Unknown
        )
    {
        return astra_runtime_env::RuntimeBinding::none();
    }

    let (session_manager, isolation_backend) = match executor.kind {
        ExecutorBindingKind::ServerLocal => (
            astra_runtime_env::RuntimeSessionManager::HostProcess,
            astra_runtime_env::RuntimeIsolationBackend::HostProcess,
        ),
        ExecutorBindingKind::EdgeAgent => (
            astra_runtime_env::RuntimeSessionManager::HostProcess,
            astra_runtime_env::RuntimeIsolationBackend::HostProcess,
        ),
        ExecutorBindingKind::OrchestratorManaged => (
            astra_runtime_env::RuntimeSessionManager::ProviderManaged,
            astra_runtime_env::RuntimeIsolationBackend::ProviderManaged,
        ),
        ExecutorBindingKind::ThinClient | ExecutorBindingKind::Mcp => (
            astra_runtime_env::RuntimeSessionManager::None,
            astra_runtime_env::RuntimeIsolationBackend::None,
        ),
        ExecutorBindingKind::Unknown => (
            astra_runtime_env::RuntimeSessionManager::Unknown,
            astra_runtime_env::RuntimeIsolationBackend::Unknown,
        ),
    };
    if matches!(
        session_manager,
        astra_runtime_env::RuntimeSessionManager::None
    ) {
        return astra_runtime_env::RuntimeBinding::none();
    }

    astra_runtime_env::RuntimeBinding {
        session_manager,
        isolation_backend,
        launch_driver: match executor.kind {
            ExecutorBindingKind::ServerLocal => astra_runtime_env::RuntimeLaunchDriver::InProcess,
            ExecutorBindingKind::EdgeAgent => astra_runtime_env::RuntimeLaunchDriver::HostService,
            ExecutorBindingKind::OrchestratorManaged => {
                astra_runtime_env::RuntimeLaunchDriver::Kubernetes
            }
            ExecutorBindingKind::ThinClient => astra_runtime_env::RuntimeLaunchDriver::InProcess,
            _ => astra_runtime_env::RuntimeLaunchDriver::Unknown,
        },
        runtime_id: format!("runtime:{}", executor.executor_id),
        display_name: executor.display_name.clone(),
        status: astra_runtime_env::RuntimeStatus::Ready,
        ephemeral: !matches!(executor.kind, ExecutorBindingKind::EdgeAgent),
        supports_long_sessions: true,
        platform: astra_runtime_env::RuntimePlatform::Unknown,
        interaction_channels: vec![
            astra_runtime_env::RuntimeInteractionChannel::Exec,
            astra_runtime_env::RuntimeInteractionChannel::StdinPipe,
        ],
    }
}

fn runtime_env_policy_intent(
    workspace: &WorkspaceBinding,
    policy: &ToolPolicySnapshot,
) -> astra_runtime_env::PolicyIntent {
    let mut intent = match workspace.authority {
        WorkspaceAuthority::None | WorkspaceAuthority::Unknown => {
            astra_runtime_env::PolicyIntent::cloud_control_plane()
        }
        WorkspaceAuthority::ReadOnly => astra_runtime_env::PolicyIntent::read_only_review(),
        WorkspaceAuthority::ReadWrite => astra_runtime_env::PolicyIntent::local_developer(),
        _ => astra_runtime_env::PolicyIntent::cloud_control_plane(),
    };

    if let Some(network_policy) = policy.network_policy.as_deref().map(str::trim) {
        intent.network = match network_policy {
            "disabled" | "deny" | "none" | "off" => astra_runtime_env::NetworkPolicy::Disabled,
            "open" | "allow_all" | "permissive" => astra_runtime_env::NetworkPolicy::Open,
            _ => intent.network,
        };
    }
    if let Some(secret_policy) = policy.secret_policy.as_deref().map(str::trim) {
        intent.credentials = match secret_policy {
            "disabled" | "deny" | "none" | "off" => astra_runtime_env::CredentialPolicy::Disabled,
            "scoped" | "scoped_injection" => astra_runtime_env::CredentialPolicy::ScopedInjection,
            "approved" | "user_approved" => astra_runtime_env::CredentialPolicy::UserApproved,
            _ => intent.credentials,
        };
    }
    intent.allowed_tools = policy
        .allowed_tools
        .iter()
        .filter_map(|tool| astra_runtime_env::ToolName::new(tool))
        .collect();
    if let Some(max_execution_secs) = policy.max_execution_secs {
        intent.resources.max_execution_secs = max_execution_secs
            .is_finite()
            .then_some(max_execution_secs.max(0.0));
    }
    if let Some(max_output_bytes) = policy.max_output_bytes {
        intent.resources.max_output_bytes = Some(max_output_bytes);
    }
    if let Some(max_background_session_secs) = policy.max_background_session_secs {
        intent.resources.max_background_session_secs = max_background_session_secs
            .is_finite()
            .then_some(max_background_session_secs.max(0.0));
    }
    intent
}

pub(crate) fn is_server_control_plane_tool(tool_name: &str) -> bool {
    builtin_tool_registry().get(tool_name).is_some_and(|spec| {
        matches!(
            spec.required.executor,
            astra_runtime_env::RequiredExecutor::ControlPlane
        )
    })
}

pub(crate) fn is_server_runtime_tool(tool_name: &str) -> bool {
    builtin_tool_registry().get(tool_name).is_some_and(|spec| {
        matches!(
            spec.required.executor,
            astra_runtime_env::RequiredExecutor::ServiceExecutor
        )
    })
}

fn builtin_tool_registry() -> &'static astra_runtime_env::ToolRegistry {
    static REGISTRY: OnceLock<astra_runtime_env::ToolRegistry> = OnceLock::new();
    REGISTRY.get_or_init(astra_runtime_env::ToolRegistry::builtins)
}

#[cfg(test)]
fn server_public_network_admission_context() -> ToolAdmissionContext {
    ToolAdmissionContext {
        provider_capabilities: std::collections::HashMap::from([(
            crate::server::tool_execution_service::SERVER_OPTIONAL_TOOL_PROVIDER_ID.to_string(),
            HashSet::from([astra_core::PROVIDER_CAPABILITY_PUBLIC_NETWORK.to_string()]),
        )]),
        ..ToolAdmissionContext::default()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};

    use serde_json::{Value, json};

    use super::*;

    fn schema(tool_name: &str) -> Value {
        json!({
            "type": "function",
            "function": {
                "name": tool_name,
                "description": "test schema",
                "parameters": {
                    "type": "object",
                    "properties": {}
                }
            }
        })
    }

    fn schema_with_description(tool_name: &str, description: &str) -> Value {
        let mut schema = schema(tool_name);
        schema["function"]["description"] = Value::String(description.to_string());
        schema
    }

    fn schema_names(schemas: Vec<Value>) -> HashSet<String> {
        schemas
            .into_iter()
            .filter_map(|schema| tool_schema_name(&schema).map(str::to_string))
            .collect()
    }

    fn no_workspace() -> WorkspaceBinding {
        WorkspaceBinding {
            kind: WorkspaceBindingKind::None,
            display_name: "No file environment".to_string(),
            cwd: None,
            authority: WorkspaceAuthority::None,
        }
    }

    fn mcp_executor() -> ExecutorBinding {
        ExecutorBinding {
            kind: ExecutorBindingKind::Mcp,
            executor_id: "mcp".to_string(),
            display_name: "MCP".to_string(),
            transport: ToolTransportKind::McpHttp,
            status: ExecutorStatus::Online,
        }
    }

    fn edge_workspace() -> WorkspaceBinding {
        WorkspaceBinding {
            kind: WorkspaceBindingKind::EdgeWorkspace,
            display_name: "Edge workspace".to_string(),
            cwd: Some("/Users/test/repo".to_string()),
            authority: WorkspaceAuthority::ReadWrite,
        }
    }

    fn edge_executor(executor_id: &str) -> ExecutorBinding {
        ExecutorBinding {
            kind: ExecutorBindingKind::EdgeAgent,
            executor_id: executor_id.to_string(),
            display_name: "Edge workspace".to_string(),
            transport: ToolTransportKind::EdgeWs,
            status: ExecutorStatus::Online,
        }
    }

    #[test]
    fn runtime_schema_replaces_duplicate_server_schema_without_reordering() {
        let mut pool = vec![
            schema_with_description("ask_user", "server ask"),
            schema_with_description("web_fetch", "server fetch"),
            schema_with_description("memory", "server memory"),
        ];

        extend_tool_schema_pool_prefer_extra_for_duplicates(
            &mut pool,
            vec![
                schema_with_description("web_fetch", "runtime fetch"),
                schema_with_description("bash", "runtime bash"),
            ],
        );

        let names = pool
            .iter()
            .filter_map(|schema| tool_schema_name(schema).map(str::to_string))
            .collect::<Vec<_>>();
        assert_eq!(names, vec!["ask_user", "web_fetch", "memory", "bash"]);
        assert_eq!(pool[1]["function"]["description"], "runtime fetch");
        assert_eq!(pool[3]["function"]["description"], "runtime bash");
    }

    #[test]
    fn filters_project_tools_without_workspace_runtime() {
        let names = schema_names(capability_filter_tool_schemas_for_binding(
            vec![
                schema("ask_user"),
                schema("skill"),
                schema("tool_search"),
                schema("enter_plan_mode"),
                schema("exit_plan_mode"),
                schema("bash"),
            ],
            &no_workspace(),
            &ExecutorBinding::server_local(),
            None,
        ));

        assert!(names.contains("ask_user"));
        assert!(names.contains("skill"));
        assert!(names.contains("tool_search"));
        assert!(names.contains("enter_plan_mode"));
        assert!(names.contains("exit_plan_mode"));
        assert!(!names.contains("bash"));
    }

    #[test]
    fn filters_malformed_and_unknown_schemas_closed() {
        let names = schema_names(capability_filter_tool_schemas_for_binding(
            vec![
                schema("ask_user"),
                json!({"function": {}}),
                json!({"type": "custom", "function": {"name": "ask_user"}}),
                json!({"function": {"name": "ask_user"}}),
                json!({"function": {"name": "not_registered"}}),
                json!({"bad": "schema"}),
            ],
            &no_workspace(),
            &ExecutorBinding::server_local(),
            None,
        ));

        assert_eq!(names, HashSet::from(["ask_user".to_string()]));
    }

    #[test]
    fn mcp_schema_is_hidden_without_request_scoped_mcp_provider() {
        let names = schema_names(capability_filter_tool_schemas_for_binding(
            vec![schema("ask_user"), schema("mcp__weather")],
            &no_workspace(),
            &ExecutorBinding::server_local(),
            None,
        ));

        assert!(names.contains("ask_user"));
        assert!(!names.contains("mcp__weather"));
    }

    #[test]
    fn mcp_executor_provider_declares_request_scoped_mcp_schemas() {
        let names = schema_names(capability_filter_tool_schemas_for_binding(
            vec![schema("mcp__weather")],
            &no_workspace(),
            &mcp_executor(),
            None,
        ));

        assert_eq!(names, HashSet::from(["mcp__weather".to_string()]));
    }

    #[test]
    fn mcp_executor_fails_closed_for_conflicting_mcp_schemas() {
        let names = schema_names(capability_filter_tool_schemas_for_binding(
            vec![
                schema("ask_user"),
                json!({
                    "type": "function",
                    "function": {
                        "name": "mcp__weather",
                        "parameters": {
                            "type": "object",
                            "properties": {
                                "city": {"type": "string"}
                            }
                        }
                    }
                }),
                json!({
                    "type": "function",
                    "function": {
                        "name": "mcp__weather",
                        "parameters": {
                            "type": "object",
                            "properties": {
                                "location": {"type": "string"}
                            }
                        }
                    }
                }),
            ],
            &no_workspace(),
            &mcp_executor(),
            None,
        ));

        assert!(names.contains("ask_user"));
        assert!(
            !names.contains("mcp__weather"),
            "conflicting MCP schemas for one canonical tool must fail closed"
        );
    }

    #[test]
    fn request_scoped_mcp_provider_does_not_hide_server_control_plane_tools() {
        for workspace in [
            no_workspace(),
            WorkspaceBinding::edge_workspace("Edge", "/repo", WorkspaceAuthority::ReadOnly),
        ] {
            let names = schema_names(capability_filter_tool_schemas_for_binding(
                vec![
                    schema("ask_user"),
                    schema("tool_search"),
                    schema("enter_plan_mode"),
                    schema("mcp__weather"),
                ],
                &workspace,
                &mcp_executor(),
                None,
            ));

            for expected in ["ask_user", "tool_search", "enter_plan_mode", "mcp__weather"] {
                assert!(
                    names.contains(expected),
                    "{expected} should remain visible when request-scoped MCP is also bound: {names:?}"
                );
            }
        }
    }

    #[test]
    fn non_mcp_tools_keep_server_executor_binding_when_mcp_provider_is_bound() {
        let registry = astra_runtime_env::ToolRegistry::builtins();
        let binding = runtime_environment_binding_for_parts(
            "ask_user",
            &no_workspace(),
            &mcp_executor(),
            None,
            &ToolPolicySnapshot::default(),
            &registry,
        );

        assert_eq!(
            binding.executor.kind,
            astra_runtime_env::ExecutorBindingKind::ControlPlane
        );
        assert!(
            astra_runtime_env::CapabilityResolver
                .check_tool_call(
                    &registry,
                    "ask_user",
                    &serde_json::json!({}),
                    &binding.capabilities,
                )
                .is_ok(),
            "server/control-plane tools must not be denied only because a request-scoped MCP provider is present"
        );
    }

    #[test]
    fn server_sandbox_binding_exposes_project_runtime_tools() {
        let names = schema_names(capability_filter_tool_schemas_for_binding(
            vec![
                schema("ask_user"),
                schema("read_file"),
                schema("write_file"),
                schema("bash"),
                schema("glob"),
            ],
            &WorkspaceBinding::server_sandbox("/workspace"),
            &ExecutorBinding::server_local(),
            None,
        ));

        for expected in ["ask_user", "read_file", "write_file", "bash", "glob"] {
            assert!(
                names.contains(expected),
                "{expected} should be visible for a read-write server sandbox runtime"
            );
        }
    }

    #[test]
    fn server_provider_surface_does_not_start_from_workspace_tools() {
        let names = schema_names(capability_filtered_server_tool_schemas(
            &crate::capabilities::full_server_capabilities_for_tests(),
            &no_workspace(),
            &ExecutorBinding::server_local(),
            None,
        ));

        for expected in ["ask_user", "agent", "tool_search", "memory"] {
            assert!(
                names.contains(expected),
                "{expected} should be visible from server builtin provider capacity"
            );
        }
        for hidden in [
            "web_fetch",
            "web_search",
            "bash",
            "read_file",
            "write_file",
            "str_replace",
            "glob",
            "run_script",
            "symbols",
        ] {
            assert!(
                !names.contains(hidden),
                "{hidden} must be absent until its server or runtime provider capability is declared"
            );
        }
    }

    #[test]
    fn explicit_server_sandbox_provider_adds_workspace_tools() {
        let names = schema_names(capability_filtered_server_tool_schemas(
            &crate::capabilities::full_server_capabilities_for_tests(),
            &WorkspaceBinding::server_sandbox("/workspace"),
            &ExecutorBinding::server_local(),
            None,
        ));

        for expected in [
            "ask_user",
            "tool_search",
            "web_fetch",
            "read_file",
            "write_file",
            "bash",
            "glob",
        ] {
            assert!(
                names.contains(expected),
                "{expected} should be visible for explicit server sandbox capacity"
            );
        }
    }

    #[test]
    fn mismatched_workspace_executor_does_not_expose_runtime_tools() {
        let names = schema_names(capability_filtered_server_tool_schemas(
            &crate::capabilities::full_server_capabilities_for_tests(),
            &WorkspaceBinding::server_sandbox("/workspace"),
            &ExecutorBinding::edge_agent(
                "edge-1",
                "MacBook Pro",
                ToolTransportKind::EdgeWs,
                ExecutorStatus::Online,
            ),
            None,
        ));

        for expected in ["ask_user", "tool_search"] {
            assert!(
                names.contains(expected),
                "{expected} should remain visible from server/control-plane providers"
            );
        }
        for hidden in ["web_fetch", "read_file", "write_file", "bash", "glob"] {
            assert!(
                !names.contains(hidden),
                "{hidden} must be invisible when workspace and executor provider ownership disagree"
            );
        }
    }

    #[test]
    fn explicit_offline_runtime_binding_does_not_expose_runtime_tools() {
        let mut runtime = astra_runtime_env::RuntimeBinding::host_process("server-host");
        runtime.status = astra_runtime_env::RuntimeStatus::Offline;

        let names = schema_names(capability_filtered_server_tool_schemas(
            &crate::capabilities::full_server_capabilities_for_tests(),
            &WorkspaceBinding::server_sandbox("/workspace"),
            &ExecutorBinding::server_local(),
            Some(&runtime),
        ));

        for expected in ["ask_user", "tool_search"] {
            assert!(
                names.contains(expected),
                "{expected} should remain visible from server/control-plane providers"
            );
        }
        for hidden in ["web_fetch", "read_file", "write_file", "bash", "glob"] {
            assert!(
                !names.contains(hidden),
                "{hidden} must be invisible when the explicit runtime binding is offline"
            );
        }
    }

    #[test]
    fn server_sandbox_hides_runtime_tools_without_server_local_adapter() {
        let names = schema_names(capability_filtered_server_tool_schemas(
            &crate::capabilities::full_server_capabilities_for_tests(),
            &WorkspaceBinding::server_sandbox("/workspace"),
            &ExecutorBinding::server_local(),
            None,
        ));

        assert!(names.contains("symbols"));
        for hidden in ["lsp", "powershell"] {
            assert!(
                !names.contains(hidden),
                "{hidden} must not be visible for server-local sandbox without an adapter"
            );
        }
    }

    #[test]
    fn edge_provider_exposes_runtime_tools_without_server_local_adapter() {
        let names = schema_names(capability_filtered_server_tool_schemas(
            &crate::capabilities::full_server_capabilities_for_tests(),
            &WorkspaceBinding {
                kind: WorkspaceBindingKind::EdgeWorkspace,
                display_name: "Edge workspace".to_string(),
                cwd: Some("/Users/test/repo".to_string()),
                authority: WorkspaceAuthority::ReadWrite,
            },
            &ExecutorBinding {
                kind: ExecutorBindingKind::EdgeAgent,
                executor_id: "edge-1".to_string(),
                display_name: "Edge workspace".to_string(),
                transport: ToolTransportKind::EdgeWs,
                status: ExecutorStatus::Online,
            },
            None,
        ));

        for expected in ["bash", "read_file", "lsp"] {
            assert!(
                names.contains(expected),
                "{expected} should be visible when the edge provider owns runtime execution"
            );
        }
        for hidden in ["powershell", "display_sixel"] {
            assert!(
                !names.contains(hidden),
                "{hidden} requires an explicit terminal/platform-local provider, not a generic edge workspace"
            );
        }
    }

    #[test]
    fn server_edge_composition_exposes_server_services_and_edge_runtime_tools() {
        let names = schema_names(capability_filtered_server_tool_schemas(
            &crate::capabilities::full_server_capabilities_for_tests(),
            &WorkspaceBinding {
                kind: WorkspaceBindingKind::EdgeWorkspace,
                display_name: "Edge workspace".to_string(),
                cwd: Some("/Users/test/repo".to_string()),
                authority: WorkspaceAuthority::ReadWrite,
            },
            &ExecutorBinding {
                kind: ExecutorBindingKind::EdgeAgent,
                executor_id: "edge-1".to_string(),
                display_name: "Edge workspace".to_string(),
                transport: ToolTransportKind::EdgeWs,
                status: ExecutorStatus::Online,
            },
            None,
        ));

        for expected in [
            "ask_user",
            "session",
            "tool_search",
            "memory",
            "web_fetch",
            "bash",
            "read_file",
            "write_file",
            "glob",
        ] {
            assert!(
                names.contains(expected),
                "{expected} must be visible in the composed server+edge runtime surface: {names:?}"
            );
        }
        for hidden in ["mcp__weather", "not_registered"] {
            assert!(
                !names.contains(hidden),
                "{hidden} must still require an explicit request-scoped provider"
            );
        }
    }

    #[test]
    fn binding_projection_hides_control_plane_tools_when_provider_is_unbound() {
        let names = schema_names(capability_filter_tool_schemas_for_binding_with_context(
            vec![
                schema("session"),
                schema("introspect"),
                schema("reflect"),
                schema("agent_fanout"),
                schema("memory"),
                schema("read_file"),
                schema("bash"),
            ],
            &WorkspaceBinding {
                kind: WorkspaceBindingKind::EdgeWorkspace,
                display_name: "Edge workspace".to_string(),
                cwd: Some("/Users/test/repo".to_string()),
                authority: WorkspaceAuthority::ReadWrite,
            },
            &ExecutorBinding {
                kind: ExecutorBindingKind::EdgeAgent,
                executor_id: "edge-1".to_string(),
                display_name: "Edge workspace".to_string(),
                transport: ToolTransportKind::EdgeWs,
                status: ExecutorStatus::Online,
            },
            None,
            ToolAdmissionContext {
                server_service_provider_ready: false,
                control_plane_provider_ready: false,
                ..ToolAdmissionContext::default()
            },
        ));

        assert!(names.contains("read_file"), "{names:?}");
        assert!(names.contains("bash"), "{names:?}");
        for hidden in ["session", "introspect", "reflect", "agent_fanout", "memory"] {
            assert!(
                !names.contains(hidden),
                "{hidden} must not be prompt-visible without a bound provider: {names:?}"
            );
        }
    }

    #[test]
    fn provider_allowlist_filters_prompt_visible_schema_without_server_reroute() {
        let names = schema_names(capability_filter_tool_schemas_for_binding_with_context(
            vec![
                schema("ask_user"),
                schema("memory"),
                schema("web_fetch"),
                schema("bash"),
            ],
            &WorkspaceBinding {
                kind: WorkspaceBindingKind::EdgeWorkspace,
                display_name: "Edge workspace".to_string(),
                cwd: Some("/Users/test/repo".to_string()),
                authority: WorkspaceAuthority::ReadWrite,
            },
            &ExecutorBinding {
                kind: ExecutorBindingKind::EdgeAgent,
                executor_id: "edge-1".to_string(),
                display_name: "Edge workspace".to_string(),
                transport: ToolTransportKind::EdgeWs,
                status: ExecutorStatus::Online,
            },
            None,
            ToolAdmissionContext {
                provider_allowed_tools: HashMap::from([
                    (
                        "server-builtin".to_string(),
                        HashSet::from(["memory".to_string()]),
                    ),
                    ("edge-1".to_string(), HashSet::from(["bash".to_string()])),
                ]),
                ..ToolAdmissionContext::default()
            },
        ));

        assert!(names.contains("ask_user"));
        assert!(names.contains("memory"));
        assert!(names.contains("bash"));
        assert!(
            !names.contains("web_fetch"),
            "web_fetch is disallowed on the selected edge offer and must not reroute to server: {names:?}"
        );
    }

    #[test]
    fn shared_network_tool_runtime_binding_follows_selected_executor() {
        let registry = astra_runtime_env::ToolRegistry::builtins();

        let server_only = runtime_environment_binding_for_parts(
            "web_fetch",
            &no_workspace(),
            &ExecutorBinding::server_local(),
            None,
            &ToolPolicySnapshot::default(),
            &registry,
        );
        assert_eq!(
            server_only.executor.kind,
            astra_runtime_env::ExecutorBindingKind::ControlPlane
        );
        assert!(server_only.capabilities.executor.server_service);
        assert!(!server_only.capabilities.executor.runtime_executor);

        let server_sandbox = runtime_environment_binding_for_parts(
            "web_fetch",
            &WorkspaceBinding::server_sandbox("/workspace"),
            &ExecutorBinding::server_local(),
            None,
            &ToolPolicySnapshot::default(),
            &registry,
        );
        assert_eq!(
            server_sandbox.executor.kind,
            astra_runtime_env::ExecutorBindingKind::ServerRuntime
        );
        assert!(server_sandbox.capabilities.executor.server_service);
        assert!(server_sandbox.capabilities.executor.runtime_executor);

        let edge = runtime_environment_binding_for_parts(
            "web_fetch",
            &WorkspaceBinding {
                kind: WorkspaceBindingKind::EdgeWorkspace,
                display_name: "Edge workspace".to_string(),
                cwd: Some("/Users/test/repo".to_string()),
                authority: WorkspaceAuthority::ReadWrite,
            },
            &ExecutorBinding {
                kind: ExecutorBindingKind::EdgeAgent,
                executor_id: "edge-1".to_string(),
                display_name: "Edge workspace".to_string(),
                transport: ToolTransportKind::EdgeWs,
                status: ExecutorStatus::Online,
            },
            None,
            &ToolPolicySnapshot::default(),
            &registry,
        );
        assert_eq!(
            edge.executor.kind,
            astra_runtime_env::ExecutorBindingKind::EdgeAgent
        );
        assert!(!edge.capabilities.executor.server_service);
        assert!(edge.capabilities.executor.runtime_executor);
        assert!(
            astra_runtime_env::CapabilityResolver
                .check_tool_call(
                    &registry,
                    "web_fetch",
                    &serde_json::json!({}),
                    &edge.capabilities,
                )
                .is_ok()
        );
    }

    #[test]
    fn shared_network_tool_schema_is_stable_across_selected_offers() {
        let canonical_schema = schema("web_fetch");
        let server_visible = capability_filter_tool_schemas_for_binding_with_context(
            vec![canonical_schema.clone()],
            &no_workspace(),
            &ExecutorBinding::server_local(),
            None,
            server_public_network_admission_context(),
        );
        let edge_visible = capability_filter_tool_schemas_for_binding(
            vec![canonical_schema.clone()],
            &edge_workspace(),
            &edge_executor("edge-1"),
            None,
        );

        assert_eq!(server_visible, vec![canonical_schema.clone()]);
        assert_eq!(edge_visible, vec![canonical_schema]);
        assert_eq!(
            server_visible, edge_visible,
            "provider/route selection must not mutate prompt-visible canonical schema"
        );
    }

    #[test]
    fn same_tool_schema_stays_stable_while_offer_selection_is_provider_scoped() {
        let registry = astra_runtime_env::ToolRegistry::builtins();
        let canonical_schema = schema("web_fetch");
        let workspace = edge_workspace();
        let alice = edge_executor("edge-alice");
        let bob = edge_executor("edge-bob");

        let alice_visible = capability_filter_tool_schemas_for_binding(
            vec![canonical_schema.clone()],
            &workspace,
            &alice,
            None,
        );
        let bob_visible = capability_filter_tool_schemas_for_binding(
            vec![canonical_schema.clone()],
            &workspace,
            &bob,
            None,
        );

        assert_eq!(alice_visible, vec![canonical_schema.clone()]);
        assert_eq!(
            alice_visible, bob_visible,
            "provider identity must not mutate prompt-visible canonical schema"
        );

        let alice_admission = crate::server::tool_admission::resolve_tool_admission_for_binding(
            "web_fetch",
            std::slice::from_ref(&canonical_schema),
            &workspace,
            &alice,
            None,
            &registry,
        );
        let bob_admission = crate::server::tool_admission::resolve_tool_admission_for_binding(
            "web_fetch",
            &[canonical_schema],
            &workspace,
            &bob,
            None,
            &registry,
        );

        assert_eq!(
            alice_admission.selected_offer_id(),
            Some("web_fetch@edge-alice")
        );
        assert_eq!(
            bob_admission.selected_offer_id(),
            Some("web_fetch@edge-bob")
        );
    }

    #[test]
    fn provider_allowlist_is_provider_scoped_not_global_tool_scoped() {
        let canonical_schema = schema("web_fetch");
        let workspace = edge_workspace();
        let alice = edge_executor("edge-alice");
        let bob = edge_executor("edge-bob");
        let context = ToolAdmissionContext {
            provider_allowed_tools: HashMap::from([(
                "edge-alice".to_string(),
                HashSet::from(["bash".to_string()]),
            )]),
            ..ToolAdmissionContext::default()
        };

        let alice_visible = capability_filter_tool_schemas_for_binding_with_context(
            vec![canonical_schema.clone()],
            &workspace,
            &alice,
            None,
            context.clone(),
        );
        let bob_visible = capability_filter_tool_schemas_for_binding_with_context(
            vec![canonical_schema.clone()],
            &workspace,
            &bob,
            None,
            context,
        );

        assert!(
            alice_visible.is_empty(),
            "edge-alice allowlist excludes web_fetch and must hide only that provider's offer"
        );
        assert_eq!(
            bob_visible,
            vec![canonical_schema],
            "edge-bob has no provider allowlist entry and must not inherit edge-alice policy"
        );
    }

    #[test]
    fn production_server_edge_surface_hides_admin_and_platform_local_tools() {
        let names = schema_names(capability_filtered_server_tool_schemas(
            &crate::capabilities::lifecycle_server_capabilities(true, true),
            &WorkspaceBinding {
                kind: WorkspaceBindingKind::EdgeWorkspace,
                display_name: "Edge workspace".to_string(),
                cwd: Some("/Users/test/repo".to_string()),
                authority: WorkspaceAuthority::ReadWrite,
            },
            &ExecutorBinding {
                kind: ExecutorBindingKind::EdgeAgent,
                executor_id: "edge-1".to_string(),
                display_name: "Edge workspace".to_string(),
                transport: ToolTransportKind::EdgeWs,
                status: ExecutorStatus::Online,
            },
            None,
        ));

        for expected in [
            "session",
            "introspect",
            "reflect",
            "tool_search",
            "bash",
            "read_file",
        ] {
            assert!(
                names.contains(expected),
                "{expected} must be visible in production server+edge surface: {names:?}"
            );
        }
        for hidden in [
            "mo_query",
            "rollback_database_snapshots",
            "powershell",
            "display_sixel",
            "task_output",
            "task_stop",
            "task_list",
        ] {
            assert!(
                !names.contains(hidden),
                "{hidden} must not be visible in ordinary production server+edge surface: {names:?}"
            );
        }
    }

    #[test]
    fn model_projection_preserves_only_matching_dynamic_provider_contract() {
        let tool = schema("custom_inspect");
        let workspace =
            WorkspaceBinding::edge_workspace("edge", "/workspace", WorkspaceAuthority::ReadWrite);
        let executor = ExecutorBinding {
            kind: ExecutorBindingKind::EdgeAgent,
            executor_id: "edge-ledger".into(),
            display_name: "edge".into(),
            transport: ToolTransportKind::EdgeLedger,
            status: ExecutorStatus::Online,
        };
        let context = ToolAdmissionContext {
            runtime_declared_tool_names: Some(["custom_inspect".to_string()].into_iter().collect()),
            runtime_declared_tool_schema_digests: [(
                "custom_inspect".to_string(),
                astra_runtime_env::canonical_tool_schema_digest(&tool),
            )]
            .into_iter()
            .collect(),
            runtime_declared_tool_native_ids: [(
                "custom_inspect".to_string(),
                "custom.inspect".to_string(),
            )]
            .into_iter()
            .collect(),
            ..Default::default()
        };
        let projected = capability_filter_tool_schemas_for_binding_with_context(
            vec![tool.clone()],
            &workspace,
            &executor,
            None,
            context.clone(),
        );
        assert_eq!(projected, vec![tool.clone()]);
        let mut read_only = workspace.clone();
        read_only.authority = WorkspaceAuthority::ReadOnly;
        assert!(
            capability_filter_tool_schemas_for_binding_with_context(
                vec![tool.clone()],
                &read_only,
                &executor,
                None,
                context.clone(),
            )
            .is_empty(),
            "a matching schema does not prove an unknown tool is read-only"
        );
        let mut changed = tool;
        changed["function"]["description"] = serde_json::json!("changed contract");
        assert!(
            capability_filter_tool_schemas_for_binding_with_context(
                vec![changed],
                &workspace,
                &executor,
                None,
                context
            )
            .is_empty()
        );
    }

    #[test]
    fn edge_provided_tools_allow_registered_project_tools_without_server_cwd() {
        let names = schema_names(capability_filter_edge_provided_tool_schemas_for_binding(
            vec![
                schema("read_file"),
                schema("write_file"),
                schema("not_registered"),
            ],
            &WorkspaceBinding {
                kind: WorkspaceBindingKind::EdgeWorkspace,
                display_name: "Edge workspace".to_string(),
                cwd: None,
                authority: WorkspaceAuthority::ReadWrite,
            },
            &ExecutorBinding {
                kind: ExecutorBindingKind::EdgeAgent,
                executor_id: "edge-ledger".to_string(),
                display_name: "Edge workspace".to_string(),
                transport: ToolTransportKind::EdgeLedger,
                status: ExecutorStatus::Online,
            },
            None,
        ));

        assert!(names.contains("read_file"));
        assert!(names.contains("write_file"));
        assert!(!names.contains("not_registered"));
    }

    #[test]
    fn edge_workspace_without_server_cwd_projects_runtime_capabilities() {
        let registry = astra_runtime_env::ToolRegistry::builtins();
        let binding = runtime_environment_binding_for_parts(
            "read_file",
            &WorkspaceBinding {
                kind: WorkspaceBindingKind::EdgeWorkspace,
                display_name: "Edge workspace".to_string(),
                cwd: None,
                authority: WorkspaceAuthority::ReadWrite,
            },
            &ExecutorBinding {
                kind: ExecutorBindingKind::EdgeAgent,
                executor_id: "edge-ledger".to_string(),
                display_name: "Edge workspace".to_string(),
                transport: ToolTransportKind::EdgeLedger,
                status: ExecutorStatus::Online,
            },
            None,
            &ToolPolicySnapshot::default(),
            &registry,
        );

        assert_eq!(
            binding.workspace.cwd.as_deref(),
            Some(EDGE_CLIENT_WORKSPACE_SENTINEL_CWD)
        );
        assert!(binding.capabilities.workspace.readable);
        assert!(binding.capabilities.workspace.writable);
        assert!(
            astra_runtime_env::CapabilityResolver
                .check_tool_call(
                    &registry,
                    "read_file",
                    &serde_json::json!({"path": "src/lib.rs"}),
                    &binding.capabilities,
                )
                .is_ok()
        );
    }

    #[test]
    fn runtime_without_long_session_support_does_not_hide_ready_runtime_provider() {
        let mut runtime = astra_runtime_env::RuntimeBinding::host_process("runtime-short-session");
        runtime.supports_long_sessions = false;

        let names = schema_names(capability_filtered_server_tool_schemas(
            &crate::capabilities::full_server_capabilities_for_tests(),
            &WorkspaceBinding::server_sandbox("/workspace"),
            &ExecutorBinding::server_local(),
            Some(&runtime),
        ));

        for expected in ["bash", "read_file", "write_file", "glob"] {
            assert!(
                names.contains(expected),
                "{expected} must remain visible when the runtime is ready and isolated even if it does not support long sessions"
            );
        }
    }

    #[test]
    fn ready_runtime_without_isolation_backend_hides_runtime_provider() {
        let mut runtime = astra_runtime_env::RuntimeBinding::host_process("runtime-no-isolation");
        runtime.isolation_backend = astra_runtime_env::RuntimeIsolationBackend::None;

        let names = schema_names(capability_filtered_server_tool_schemas(
            &crate::capabilities::full_server_capabilities_for_tests(),
            &WorkspaceBinding::server_sandbox("/workspace"),
            &ExecutorBinding::server_local(),
            Some(&runtime),
        ));

        for expected in ["bash", "read_file", "write_file", "glob"] {
            assert!(
                !names.contains(expected),
                "{expected} must be hidden when runtime topology lacks an enforceable isolation backend"
            );
        }
    }

    #[test]
    fn local_filesystem_maps_to_unknown_in_conversion() {
        // When the server receives a client-only LocalFilesystem workspace
        // kind, it should map to Unknown rather than propagating the variant.
        let workspace = WorkspaceBinding {
            kind: WorkspaceBindingKind::LocalFilesystem,
            display_name: "local".into(),
            cwd: Some("/tmp/test".into()),
            authority: WorkspaceAuthority::ReadWrite,
        };
        let runtime_ws = runtime_env_workspace_binding(&workspace);
        assert_eq!(
            runtime_ws.kind,
            astra_runtime_env::WorkspaceBindingKind::Unknown
        );
    }
}

#[cfg(test)]
mod provider_decision_projection_tests {
    use super::*;
    use crate::server::tool_execution_binding::{
        ExecutorBinding, ExecutorStatus, ToolTransportKind, WorkspaceAuthority, WorkspaceBinding,
    };
    use serde_json::json;

    fn schema(name: &str) -> Value {
        json!({
            "type": "function",
            "function": {
                "name": name,
                "description": "test schema",
                "parameters": {
                    "type": "object",
                    "properties": {}
                }
            }
        })
    }

    fn edge_executor() -> ExecutorBinding {
        ExecutorBinding::edge_agent(
            "edge-1",
            "Edge",
            ToolTransportKind::EdgeWs,
            ExecutorStatus::Online,
        )
    }

    fn edge_runtime() -> astra_runtime_env::RuntimeBinding {
        astra_runtime_env::RuntimeBinding::host_process("edge-host")
    }

    #[test]
    fn provider_decision_is_projection_source_for_read_only_workspace_denial() {
        let registry = astra_runtime_env::ToolRegistry::builtins();
        let workspace =
            WorkspaceBinding::edge_workspace("Edge", "/repo", WorkspaceAuthority::ReadOnly);
        let executor = edge_executor();
        let runtime = edge_runtime();
        let schemas = vec![schema("write_file")];

        let raw_admission =
            crate::server::tool_admission::resolve_tool_admission_for_binding_with_context(
                "write_file",
                &schemas,
                &workspace,
                &executor,
                Some(&runtime),
                &registry,
                ToolAdmissionContext::default(),
            );
        assert!(
            raw_admission.visible,
            "provider ownership alone should see the edge offer before runtime surface policy is applied"
        );

        let decision = resolve_tool_visibility_for_binding_with_context(
            "write_file",
            &schemas,
            &workspace,
            &executor,
            Some(&runtime),
            &registry,
            ToolAdmissionContext::default(),
        );
        assert!(!decision.visible);
        assert_eq!(
            decision.hidden_reason,
            Some(ToolHiddenReason::RuntimeSurfaceDenied)
        );
        assert_eq!(decision.selected_route(), ToolExecutionRouteKind::EdgeBound);
        assert_eq!(decision.selected_offer_id(), Some("write_file@edge-1"));

        let projected = capability_filter_tool_schemas_for_binding_with_context(
            schemas,
            &workspace,
            &executor,
            Some(&runtime),
            ToolAdmissionContext::default(),
        );
        assert!(
            projected.is_empty(),
            "projection must consume the same provider decision instead of running a private filter"
        );
    }

    #[test]
    fn server_local_route_still_obeys_runtime_surface_policy() {
        let registry = astra_runtime_env::ToolRegistry::builtins();
        let workspace = WorkspaceBinding::server_sandbox("/workspace");
        let executor = ExecutorBinding::server_local();
        let providers = active_provider_declarations_for_binding(
            &[],
            &workspace,
            &executor,
            None,
            &registry,
            &ToolAdmissionContext::default(),
        );
        let admission =
            crate::server::tool_admission::resolve_tool_admission_for_providers_with_context(
                "web_fetch",
                &workspace,
                &executor,
                &providers,
                &registry,
                &ToolAdmissionContext::default(),
            );
        assert!(admission.visible);
        assert_eq!(
            admission.selected_route(),
            ToolExecutionRouteKind::ServerLocal
        );

        let mut policy = ToolPolicySnapshot::default();
        policy.network_policy = Some("disabled".to_string());
        assert!(
            !runtime_surface_allows_selected_decision(
                &admission,
                &[],
                &workspace,
                &executor,
                None,
                &policy,
                &providers,
                &registry,
                &ToolAdmissionContext::default(),
            ),
            "route selection must not bypass runtime capability or policy checks"
        );
    }

    #[test]
    fn provider_decision_prefers_bound_edge_web_fetch_over_server_egress() {
        let registry = astra_runtime_env::ToolRegistry::builtins();
        let workspace =
            WorkspaceBinding::edge_workspace("Edge", "/repo", WorkspaceAuthority::ReadWrite);
        let executor = edge_executor();
        let runtime = edge_runtime();
        let schemas = vec![schema("web_fetch")];

        let decision = resolve_tool_visibility_for_binding_with_context(
            "web_fetch",
            &schemas,
            &workspace,
            &executor,
            Some(&runtime),
            &registry,
            server_public_network_admission_context(),
        );

        assert!(decision.visible);
        assert_eq!(decision.selected_route(), ToolExecutionRouteKind::EdgeBound);
        assert_eq!(decision.selected_offer_id(), Some("web_fetch@edge-1"));
        assert!(decision.candidates.iter().any(|candidate| {
            candidate.offer.offer_id == "web_fetch@edge-1"
                && candidate.selected
                && matches!(
                    candidate.reason,
                    crate::server::tool_admission::ToolOfferCandidateReason::Selected
                )
        }));
    }

    #[test]
    fn provider_decision_does_not_silently_fallback_when_selected_edge_is_offline() {
        let registry = astra_runtime_env::ToolRegistry::builtins();
        let workspace =
            WorkspaceBinding::edge_workspace("Edge", "/repo", WorkspaceAuthority::ReadWrite);
        let executor = ExecutorBinding::edge_agent(
            "edge-1",
            "Edge",
            ToolTransportKind::EdgeWs,
            ExecutorStatus::Offline,
        );
        let runtime = edge_runtime();
        let schemas = vec![schema("web_fetch")];

        let decision = resolve_tool_visibility_for_binding_with_context(
            "web_fetch",
            &schemas,
            &workspace,
            &executor,
            Some(&runtime),
            &registry,
            server_public_network_admission_context(),
        );

        assert!(!decision.visible);
        assert_eq!(
            decision.hidden_reason,
            Some(ToolHiddenReason::ProviderUnavailable)
        );
        assert_eq!(decision.selected_route(), ToolExecutionRouteKind::EdgeBound);
        assert_eq!(decision.selected_offer_id(), Some("web_fetch@edge-1"));
        assert!(decision.candidates.iter().any(|candidate| {
            candidate.offer.offer_id == "web_fetch@edge-1"
                && candidate.selected
                && matches!(
                    candidate.reason,
                    crate::server::tool_admission::ToolOfferCandidateReason::ProviderUnavailable
                )
        }));
    }
}

#[cfg(test)]
mod prompt_cache_provider_decision_tests {
    use super::*;
    use crate::server::tool_execution_binding::{
        ExecutorBinding, ExecutorStatus, ToolTransportKind, WorkspaceAuthority, WorkspaceBinding,
    };
    use serde_json::{Value, json};

    fn schema(name: &str) -> Value {
        json!({
            "type": "function",
            "function": {
                "name": name,
                "description": "stable schema",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "input": {"type": "string"}
                    }
                }
            }
        })
    }

    fn names_and_schemas(schemas: Vec<Value>) -> Vec<(String, String)> {
        schemas
            .into_iter()
            .map(|schema| {
                let name = tool_schema_name(&schema).expect("schema name").to_string();
                let bytes = serde_json::to_string(&schema).expect("schema json");
                (name, bytes)
            })
            .collect()
    }

    fn edge_workspace(authority: WorkspaceAuthority) -> WorkspaceBinding {
        WorkspaceBinding::edge_workspace("Edge", "/repo", authority)
    }

    fn edge_executor(status: ExecutorStatus) -> ExecutorBinding {
        ExecutorBinding::edge_agent("edge-1", "Edge", ToolTransportKind::EdgeWs, status)
    }

    fn edge_runtime() -> astra_runtime_env::RuntimeBinding {
        astra_runtime_env::RuntimeBinding::host_process("edge-host")
    }

    #[test]
    fn provider_state_does_not_leak_into_prompt_visible_tool_schema() {
        let runtime = edge_runtime();
        let schemas = vec![schema("web_fetch")];

        let online_surface = capability_filter_tool_schemas_for_binding_with_context(
            schemas.clone(),
            &edge_workspace(WorkspaceAuthority::ReadWrite),
            &edge_executor(ExecutorStatus::Online),
            Some(&runtime),
            ToolAdmissionContext::default(),
        );
        let offline_surface = capability_filter_tool_schemas_for_binding_with_context(
            schemas,
            &edge_workspace(WorkspaceAuthority::ReadWrite),
            &edge_executor(ExecutorStatus::Offline),
            Some(&runtime),
            ToolAdmissionContext::default(),
        );

        assert_eq!(online_surface.len(), 1);
        assert!(offline_surface.is_empty());
        let rendered = serde_json::to_string(&online_surface[0]).unwrap();
        for forbidden in [
            "provider_id",
            "provider_type",
            "selected_route",
            "hidden_reason",
            "reason_kind",
            "offline",
            "reconnect",
            "fallback",
        ] {
            assert!(
                !rendered.contains(forbidden),
                "provider decision detail `{forbidden}` must stay out of prompt-visible tool schema: {rendered}"
            );
        }
    }

    #[test]
    fn read_only_policy_changes_visibility_not_schema_bytes_for_surviving_tools() {
        let runtime = edge_runtime();
        let schemas = vec![schema("read_file"), schema("write_file"), schema("bash")];
        let read_write =
            names_and_schemas(capability_filter_tool_schemas_for_binding_with_context(
                schemas.clone(),
                &edge_workspace(WorkspaceAuthority::ReadWrite),
                &edge_executor(ExecutorStatus::Online),
                Some(&runtime),
                ToolAdmissionContext::default(),
            ));
        let read_only = names_and_schemas(capability_filter_tool_schemas_for_binding_with_context(
            schemas,
            &edge_workspace(WorkspaceAuthority::ReadOnly),
            &edge_executor(ExecutorStatus::Online),
            Some(&runtime),
            ToolAdmissionContext::default(),
        ));

        for denied in ["write_file", "bash"] {
            assert!(read_write.iter().any(|(name, _)| name == denied));
            assert!(!read_only.iter().any(|(name, _)| name == denied));
        }
        let read_write_read_file = read_write
            .iter()
            .find(|(name, _)| name == "read_file")
            .expect("read_file in read-write surface");
        let read_only_read_file = read_only
            .iter()
            .find(|(name, _)| name == "read_file")
            .expect("read_file in read-only surface");
        assert_eq!(
            read_write_read_file.1, read_only_read_file.1,
            "policy changes must not rewrite surviving prompt-visible schemas"
        );
    }

    #[test]
    fn edge_and_server_shared_tool_schema_bytes_are_provider_selection_stable() {
        let runtime = edge_runtime();
        let edge_schema = schema("web_fetch");
        let no_edge_surface = capability_filtered_server_tool_schemas_with_context(
            &astra_turn_core::capability::CapabilitySet::all(),
            &WorkspaceBinding::none(),
            &ExecutorBinding::server_control_plane(),
            None,
            server_public_network_admission_context(),
        );
        let server_web_fetch = no_edge_surface
            .into_iter()
            .find(|schema| tool_schema_name(schema) == Some("web_fetch"))
            .expect("server web_fetch schema");
        let edge_surface = capability_filter_tool_schemas_for_binding_with_context(
            vec![edge_schema.clone(), server_web_fetch.clone()],
            &edge_workspace(WorkspaceAuthority::ReadWrite),
            &edge_executor(ExecutorStatus::Online),
            Some(&runtime),
            server_public_network_admission_context(),
        );
        let selected = edge_surface
            .iter()
            .find(|schema| tool_schema_name(schema) == Some("web_fetch"))
            .expect("edge selected web_fetch schema");

        assert_eq!(
            serde_json::to_string(selected).unwrap(),
            serde_json::to_string(&edge_schema).unwrap(),
            "provider selection must choose an existing provider schema without injecting route/admission metadata"
        );
    }
}
