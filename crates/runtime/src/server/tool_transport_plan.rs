use std::sync::Arc;
use std::time::Duration;

use serde_json::{Map, Value};

use super::tool_execution_binding::{
    ExecutorBinding, ExecutorBindingKind, ToolExecutionRequest, ToolTransportKind,
    WorkspaceBinding, WorkspaceBindingKind,
};
use super::tool_transport_metadata::delivered_binding_event_fields;

pub(crate) enum EdgeTransportAttempt {
    Delivered(astra_tools::ToolResult),
    AdmissionRejected(String),
    AdmissionOutcomeUnknown(String),
    TransportDisconnected(&'static str),
    Unavailable(&'static str),
}

#[derive(Debug, Clone)]
pub(crate) struct EdgeBoundExecutionPlan {
    selected_executor_id: Option<String>,
    dispatch_request_id: String,
    identity: astra_turn_types::ToolInvocationIdentity,
    tool_name: String,
    args: Value,
    timeout_secs: Option<u64>,
    execution_deadline_unix_ms: Option<u64>,
    work_deadline: Option<tokio::time::Instant>,
    command_timeout_cap_ms: Option<u64>,
    execution_ceiling: Option<astra_server_types::edge_ws_protocol::EdgeExecutionCeiling>,
    approved_bash_write: Option<astra_turn_types::ApprovedBashWrite>,
    provider_binding: Option<astra_turn_types::ProviderBindingRef>,
    workspace: WorkspaceBinding,
    executor: ExecutorBinding,
    runtime_process_authorization:
        Option<Arc<astra_services::runs::RuntimeProcessAuthorizationContext>>,
    runtime_process_authorization_required: bool,
    runtime_edge_dispatch_authorization:
        Option<Arc<astra_services::runs::RuntimeEdgeDispatchAuthorizationContext>>,
    runtime_edge_dispatch_authorization_required: bool,
    requires_live_provider_interaction: bool,
}

impl EdgeBoundExecutionPlan {
    const DEFAULT_TIMEOUT_SECS: u64 = 300;
    const MIN_TIMEOUT_SECS: u64 = 1;
    const MAX_TIMEOUT_SECS: u64 = astra_server_types::MAX_EDGE_TOOL_TIMEOUT_SECS;
    const WAIT_GRACE_SECS: u64 = astra_server_types::EDGE_TOOL_RESULT_GRACE_SECS;

    pub(crate) fn try_from_request_with_binding(
        request: &ToolExecutionRequest,
        binding: &astra_runtime_env::RunBinding,
    ) -> Result<Self, astra_turn_types::ToolInvocationContractError> {
        let mut plan = Self::try_from_request(request)?;
        // A collaborator stage contains many commands. The command ceiling
        // must not become its whole-stage lifetime when no run cutoff exists.
        if !plan.requires_live_provider_interaction {
            plan.timeout_secs =
                Some(timeout_secs_from_policy(binding).unwrap_or(Self::DEFAULT_TIMEOUT_SECS));
        }
        plan.command_timeout_cap_ms =
            timeout_secs_from_policy(binding).map(|secs| secs.saturating_mul(1000));
        if let Some(requirements) = request
            .policy
            .resolved_provider_policy
            .as_ref()
            .and_then(|policy| policy.runtime_requirements.as_ref())
        {
            let invalid = || astra_turn_types::ToolInvocationContractError::InvalidExecutionCeiling;
            if request.policy.permission_grant.is_none()
                || request.workspace.kind != WorkspaceBindingKind::EdgeWorkspace
                || plan.selected_executor_id.is_none()
                || request.workspace.authority == astra_runtime_env::WorkspaceAuthority::None
                || !binding.capabilities.workspace.readable
                || !matches!(
                    binding.policy.filesystem,
                    astra_runtime_env::FilesystemPolicy::ReadOnlyWorkspace
                        | astra_runtime_env::FilesystemPolicy::ReadWriteWorkspace
                )
                || !matches!(
                    binding.policy.isolation,
                    astra_runtime_env::IsolationIntent::None
                        | astra_runtime_env::IsolationIntent::Process
                        | astra_runtime_env::IsolationIntent::ProviderEnforced
                )
            {
                return Err(invalid());
            }
            let generation = request
                .policy
                .execution_binding_generation
                .filter(|generation| *generation > 0)
                .ok_or_else(invalid)?;
            let root = request
                .workspace
                .cwd
                .as_ref()
                .filter(|root| !root.trim().is_empty())
                .ok_or_else(invalid)?;
            plan.execution_ceiling =
                Some(astra_server_types::edge_ws_protocol::EdgeExecutionCeiling {
                    workspace_root: root.clone(),
                    workspace_id: request
                        .workspace_record
                        .as_ref()
                        .map(|record| record.workspace_id.clone()),
                    materialization_id: None,
                    execution_binding_generation: generation,
                    runtime_read_paths: requirements.read_paths.clone(),
                    workspace_write_allowed: request.workspace.authority
                        == astra_runtime_env::WorkspaceAuthority::ReadWrite
                        && binding.policy.filesystem
                            == astra_runtime_env::FilesystemPolicy::ReadWriteWorkspace,
                    network_allowed: binding.policy.network
                        == astra_runtime_env::NetworkPolicy::Open,
                });
        }
        Ok(plan)
    }

    pub(crate) fn try_from_request(
        request: &ToolExecutionRequest,
    ) -> Result<Self, astra_turn_types::ToolInvocationContractError> {
        let identity = astra_turn_types::ToolInvocationIdentity::new(
            &request.user_id,
            &request.session_id,
            &request.run_id,
            &request.turn_chain_id,
            &request.tool_call_id,
        )?;
        if request
            .policy
            .permission_grant
            .as_ref()
            .and_then(|grant| grant.approved_bash_write.as_ref())
            .is_some_and(|scope| match &scope.authority {
                astra_turn_types::ProtectedBashWriteAuthority::NativeSession {
                    execution_binding_generation,
                } => {
                    request.policy.execution_binding_generation
                        != Some(*execution_binding_generation)
                }
                astra_turn_types::ProtectedBashWriteAuthority::ProviderRegistration { .. } => {
                    request.policy.execution_binding_generation.is_some()
                }
            })
        {
            return Err(
                astra_turn_types::ToolInvocationContractError::InvalidProtectedWriteApproval,
            );
        }
        let remaining_ms = request.policy.admission_deadline.map(|deadline| {
            u64::try_from(
                deadline
                    .saturating_duration_since(std::time::Instant::now())
                    .as_millis(),
            )
            .unwrap_or(u64::MAX)
        });
        let work_deadline = astra_server_types::edge_connection_pool::admitted_work_deadline(
            request.policy.execution_deadline_unix_ms,
            remaining_ms,
        )
        .map_err(|_| astra_turn_types::ToolInvocationContractError::InvalidExecutionBudget)?;
        Ok(Self {
            selected_executor_id: edge_executor_id(request).map(ToString::to_string),
            dispatch_request_id: identity.storage_key(),
            identity,
            tool_name: request.tool_name.clone(),
            args: request.args.clone(),
            timeout_secs: if request
                .policy
                .resolved_provider_policy
                .as_ref()
                .is_some_and(|policy| policy.is_collaborator_stage())
            {
                None
            } else {
                Some(Self::DEFAULT_TIMEOUT_SECS)
            },
            execution_deadline_unix_ms: request.policy.execution_deadline_unix_ms,
            work_deadline,
            command_timeout_cap_ms: None,
            execution_ceiling: None,
            approved_bash_write: request
                .policy
                .permission_grant
                .as_ref()
                .and_then(|grant| grant.approved_bash_write.clone()),
            provider_binding: request
                .policy
                .resolved_provider_policy
                .as_ref()
                .map(|policy| policy.descriptor.identity.provider_binding.clone()),
            workspace: request.workspace.clone(),
            executor: request.executor.clone(),
            runtime_process_authorization: request.runtime_process_authorization.clone(),
            runtime_process_authorization_required: request.runtime_process_authorization_required,
            runtime_edge_dispatch_authorization: request
                .runtime_edge_dispatch_authorization
                .clone(),
            runtime_edge_dispatch_authorization_required: request
                .runtime_edge_dispatch_authorization_required,
            requires_live_provider_interaction: request
                .policy
                .resolved_provider_policy
                .as_ref()
                .is_some_and(|policy| policy.is_collaborator_stage()),
        })
    }

    pub(crate) fn selected_executor_id(&self) -> Option<&str> {
        self.selected_executor_id.as_deref()
    }

    pub(crate) fn dispatch_request_id(&self) -> &str {
        &self.dispatch_request_id
    }

    pub(crate) fn identity(&self) -> &astra_turn_types::ToolInvocationIdentity {
        &self.identity
    }

    /// Bind the frozen upper limit to the registration already selected by
    /// transport. This performs no discovery/read and grants no local access:
    /// the CLI must also approve these requirements under its own policy.
    pub(crate) fn bind_execution_ceiling(
        &self,
        owner: &str,
        executor_id: &str,
        root: Option<&str>,
        workspace_id: Option<&str>,
        materialization_id: Option<&str>,
    ) -> Result<std::borrow::Cow<'_, Self>, String> {
        if self.execution_ceiling.is_none() && self.approved_bash_write.is_none() {
            return Ok(std::borrow::Cow::Borrowed(self));
        }
        let mut plan = self.clone();
        if let Some(ceiling) = plan.execution_ceiling.as_mut() {
            if owner != self.identity.user_id
                || self.selected_executor_id.as_deref() != Some(executor_id)
                || root != Some(ceiling.workspace_root.as_str())
                || workspace_id != ceiling.workspace_id.as_deref()
            {
                return Err(
                    "selected provider does not match the admitted execution ceiling".into(),
                );
            }
            let materialization = materialization_id
                .filter(|value| !value.trim().is_empty())
                .ok_or("selected provider has no registered materialization")?;
            let physical_identity =
                astra_services::SessionExecutionBindingV1::edge_materialization_physical_identity(
                    materialization,
                    &ceiling.workspace_root,
                );
            if self
                .provider_binding
                .as_ref()
                .map(|binding| binding.as_str())
                != Some(physical_identity.as_str())
            {
                return Err(
                    "selected provider materialization differs from the admitted descriptor".into(),
                );
            }
            ceiling.materialization_id = Some(materialization.to_owned());
        }
        if let Some(scope) = plan.approved_bash_write.as_mut() {
            let owner_matches = match &scope.authority {
                astra_turn_types::ProtectedBashWriteAuthority::NativeSession { .. } => {
                    owner == self.identity.user_id
                }
                astra_turn_types::ProtectedBashWriteAuthority::ProviderRegistration {
                    provider,
                    connection_user_id,
                } => {
                    owner == connection_user_id
                        && workspace_id == Some(provider.provider_scope_id.as_str())
                }
            };
            if !owner_matches
                || self.selected_executor_id.as_deref() != Some(executor_id)
                || scope.identity != self.identity
                || scope.arguments_hash
                    != astra_turn_types::canonical_public_arguments_hash(&self.args)
                || scope.executor_id != executor_id
                || root != Some(scope.workspace_root.as_str())
                || self.workspace.authority != astra_runtime_env::WorkspaceAuthority::ReadWrite
            {
                return Err("selected Runner does not match the protected-write approval".into());
            }
            let materialization = materialization_id
                .filter(|value| !value.trim().is_empty())
                .ok_or("selected Runner has no registered materialization")?;
            if scope
                .materialization_id
                .as_deref()
                .is_some_and(|expected| expected != materialization)
            {
                return Err("selected Runner materialization changed after approval".into());
            }
            if astra_services::SessionExecutionBindingV1::edge_materialization_physical_identity(
                materialization,
                &scope.workspace_root,
            ) != scope.physical_workspace_id
            {
                return Err(
                    "selected Runner materialization differs from the protected-write approval"
                        .into(),
                );
            }
            scope.materialization_id = Some(materialization.to_owned());
        }
        Ok(std::borrow::Cow::Owned(plan))
    }

    pub(crate) fn execution_ceiling(
        &self,
    ) -> Option<&astra_server_types::edge_ws_protocol::EdgeExecutionCeiling> {
        self.execution_ceiling.as_ref()
    }

    pub(crate) fn approved_bash_write(&self) -> Option<&astra_turn_types::ApprovedBashWrite> {
        self.approved_bash_write.as_ref()
    }

    pub(crate) fn runtime_process_authorization(
        &self,
    ) -> Option<&astra_services::runs::RuntimeProcessAuthorizationContext> {
        self.runtime_process_authorization.as_deref()
    }

    pub(crate) fn runtime_process_authorization_required(&self) -> bool {
        self.runtime_process_authorization_required
    }

    pub(crate) fn runtime_edge_dispatch_authorization(
        &self,
    ) -> Option<&astra_services::runs::RuntimeEdgeDispatchAuthorizationContext> {
        self.runtime_edge_dispatch_authorization.as_deref()
    }

    pub(crate) fn runtime_edge_dispatch_authorization_required(&self) -> bool {
        self.runtime_edge_dispatch_authorization_required
    }

    pub(crate) fn requires_live_provider_interaction(&self) -> bool {
        self.requires_live_provider_interaction
    }

    pub(crate) fn wait_timeout(&self) -> Option<Duration> {
        self.execution_timeout_ms()
            .map(Duration::from_millis)
            .into_iter()
            .chain(self.timeout_secs.map(Duration::from_secs))
            .min()
            .map(|duration| duration.saturating_add(Duration::from_secs(Self::WAIT_GRACE_SECS)))
    }

    /// Deadline sent to the edge executor.  Keep this distinct from the
    /// server-side wait grace so every layer agrees on the execution window.
    pub(crate) fn execution_timeout_secs(&self) -> Option<u64> {
        self.timeout_secs
    }

    pub(crate) fn execution_deadline_unix_ms(&self) -> Option<u64> {
        self.execution_deadline_unix_ms
    }
    pub(crate) fn execution_timeout_ms(&self) -> Option<u64> {
        self.work_deadline.map(|deadline| {
            u64::try_from(
                deadline
                    .saturating_duration_since(tokio::time::Instant::now())
                    .as_millis(),
            )
            .unwrap_or(u64::MAX)
        })
    }
    pub(crate) fn command_timeout_cap_ms(&self) -> Option<u64> {
        self.command_timeout_cap_ms
    }

    fn dispatch_message(&self) -> astra_server_types::edge_ws_protocol::EdgeServerMessage {
        astra_server_types::edge_ws_protocol::EdgeServerMessage::ToolRequest {
            request_id: self.dispatch_request_id.clone(),
            identity: Box::new(self.identity.clone()),
            delivery_generation: 1,
            tool: self.tool_name.clone(),
            args: self.args.clone(),
            execution_ceiling: self.execution_ceiling.clone().map(Box::new),
            approved_bash_write: self.approved_bash_write.clone().map(Box::new),
            runtime_process_authorization: None,
            runtime_process_authorization_required: self.runtime_process_authorization_required,
            timeout_secs: self.timeout_secs,
            execution_deadline_unix_ms: self.execution_deadline_unix_ms,
            execution_timeout_ms: self.execution_timeout_ms(),
            command_timeout_cap_ms: self.command_timeout_cap_ms,

            traceparent: None,
            tracestate: None,
        }
    }

    pub(crate) fn dispatch_payload(&self) -> Result<serde_json::Value, serde_json::Error> {
        if self.execution_ceiling.as_ref().is_some_and(|ceiling| {
            ceiling
                .materialization_id
                .as_deref()
                .is_none_or(str::is_empty)
        }) || self.approved_bash_write.as_ref().is_some_and(|scope| {
            scope
                .materialization_id
                .as_deref()
                .is_none_or(str::is_empty)
        }) {
            return Err(<serde_json::Error as serde::ser::Error>::custom(
                "execution ceiling has not been bound to a registered materialization",
            ));
        }
        // Durable dispatch rows contain only the authorization requirements.
        // The server uses the task grant with MOI and sends a Product key to
        // the live socket only after authorization.
        serde_json::to_value(self.dispatch_message())
    }

    pub(crate) fn delivered_result_with_fields(
        &self,
        output: String,
        is_error: bool,
        transport: ToolTransportKind,
        tool_result_fields: Option<Map<String, Value>>,
        duration_ms: Option<u64>,
    ) -> astra_tools::ToolResult {
        let mut metadata = tool_result_fields.unwrap_or_default();
        // Only the receipt envelope owns this measurement.
        metadata.insert("edge_execution_ms".into(), serde_json::json!(duration_ms));
        for (key, value) in
            delivered_binding_event_fields(&self.workspace, &self.executor, transport)
        {
            metadata.entry(key).or_insert(value);
        }
        astra_tools::ToolResult {
            output,
            metadata: Some(metadata),
            is_error,
            exit_semantics: None,
        }
    }
}

fn timeout_secs_from_policy(binding: &astra_runtime_env::RunBinding) -> Option<u64> {
    let seconds = binding.policy.resources.max_execution_secs?;
    if !seconds.is_finite() {
        return None;
    }
    Some((seconds.ceil().min(u64::MAX as f64) as u64).clamp(
        EdgeBoundExecutionPlan::MIN_TIMEOUT_SECS,
        EdgeBoundExecutionPlan::MAX_TIMEOUT_SECS,
    ))
}

pub(crate) fn edge_executor_id(request: &ToolExecutionRequest) -> Option<&str> {
    if matches!(request.executor.kind, ExecutorBindingKind::EdgeAgent) {
        let executor_id = request.executor.executor_id.trim();
        if !executor_id.is_empty() {
            return Some(executor_id);
        }
        None
    } else {
        None
    }
}
