//! Binding resolution logic for server-side runs.
//!
//! Extracted from `lifecycle.rs` to keep the run lifecycle module focused on
//! state-machine concerns. This module owns the mapping from API requests
//! (and edge profiles / persisted metadata) to concrete workspace + executor
//! bindings that flow through the agentic loop.

use std::path::{Path, PathBuf};

use astra_turn_core::chat_turn_edge_profile::{
    EDGE_PROFILE_KEY_RUNTIME_RECONCILIATION_TURN, RUNTIME_RECONCILIATION_USER_ENVELOPE,
};
use serde_json::{Map, Value};

use crate::server::run::engine::RunStartContext;
use crate::server::tool_transport::{
    ExecutionBindingSnapshot, ExecutorBinding, ExecutorBindingKind, ExecutorStatus,
    ToolTransportKind, WorkspaceAuthority, WorkspaceBinding, WorkspaceBindingKind,
    binding_event_fields,
};

pub(crate) fn resolve_request_execution_bindings(
    request: &astra_services::runs::ChatRequestData,
    server_workspace: &Path,
) -> (WorkspaceBinding, ExecutorBinding) {
    resolve_request_execution_bindings_from_request(request, Some(server_workspace))
        .expect("server workspace binding resolution should always succeed")
}

pub(crate) fn request_uses_server_workspace(
    request: &astra_services::runs::ChatRequestData,
) -> bool {
    match request
        .workspace_binding
        .as_ref()
        .map(|binding| binding.kind)
    {
        Some(astra_services::runs::WorkspaceBindingRequestKind::ServerSandbox) => true,
        Some(_) | None => false,
    }
}

pub(crate) fn resolve_request_execution_bindings_without_server_workspace(
    request: &astra_services::runs::ChatRequestData,
    edge_profile: &astra_services::edge_context::EdgeProfile,
) -> Option<(WorkspaceBinding, ExecutorBinding)> {
    // An entirely absent execution profile is the safe, explicit no-file
    // control-plane case.  Do not treat a populated legacy edge profile as
    // authority to infer a workspace or executor: those require typed request
    // bindings in the canonical architecture.
    if edge_profile == &astra_services::edge_context::EdgeProfile::default()
        && request.workspace_binding.is_none()
        && request.executor_binding.is_none()
    {
        return Some((
            WorkspaceBinding::none(),
            ExecutorBinding::server_control_plane(),
        ));
    }
    resolve_request_execution_bindings_from_request(request, None)
}

fn resolve_request_execution_bindings_from_request(
    request: &astra_services::runs::ChatRequestData,
    server_workspace: Option<&Path>,
) -> Option<(WorkspaceBinding, ExecutorBinding)> {
    let workspace = match request.workspace_binding.as_ref() {
        Some(binding) => workspace_binding_from_request(binding, server_workspace)?,
        None => match server_workspace {
            Some(_) => WorkspaceBinding::none(),
            None => return None,
        },
    };
    let executor = executor_binding_from_request(request.executor_binding.as_ref(), &workspace);
    Some((workspace, executor))
}

#[derive(Default)]
pub(crate) struct RunExecutionBindingSnapshot {
    pub workspace: Option<Value>,
    pub executor: Option<Value>,
    pub transport: Option<String>,
    pub execution_binding_generation: Option<u64>,
}

pub(crate) fn binding_snapshot_fields(snapshot: &ExecutionBindingSnapshot) -> Map<String, Value> {
    let mut fields = binding_event_fields(&snapshot.workspace, &snapshot.executor);
    if let Some(generation) = snapshot.execution_binding_generation {
        fields.insert(
            "execution_binding_generation".to_string(),
            Value::from(generation),
        );
    }
    if let Some(physical_workspace_id) = snapshot.physical_workspace_id.as_deref() {
        fields.insert(
            "physical_workspace_id".to_string(),
            Value::String(physical_workspace_id.to_string()),
        );
    }
    fields
}

pub(crate) fn agent_working_dir_for_bindings(
    execution_bindings: Option<&ExecutionBindingSnapshot>,
    runtime_workspace: &Path,
) -> PathBuf {
    let Some(snapshot) = execution_bindings else {
        return runtime_workspace.to_path_buf();
    };
    let workspace = &snapshot.workspace;
    if matches!(workspace.kind, WorkspaceBindingKind::ServerSandbox) {
        return runtime_workspace.to_path_buf();
    }
    workspace
        .cwd
        .as_deref()
        .map(str::trim)
        .filter(|cwd| !cwd.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| runtime_workspace.to_path_buf())
}

pub(crate) fn binding_snapshot_events(
    run_id: &str,
    session_id: &str,
    snapshot: &ExecutionBindingSnapshot,
    completion_checks: &astra_turn_types::StopHookObligations,
) -> [Value; 2] {
    let mut workspace_event = Map::new();
    workspace_event.insert(
        "type".to_string(),
        Value::String("workspace_bound".to_string()),
    );
    workspace_event.insert("run_id".to_string(), Value::String(run_id.to_string()));
    workspace_event.insert(
        "idempotency_key".to_string(),
        Value::String(format!("run-start:{run_id}:workspace-bound")),
    );
    workspace_event.insert(
        "session_id".to_string(),
        Value::String(session_id.to_string()),
    );
    for (key, value) in binding_snapshot_fields(snapshot) {
        workspace_event.insert(key, value);
    }
    workspace_event.insert("runtime".to_string(), serde_json::json!(snapshot.runtime));

    workspace_event.insert(
        "completion_checks".to_string(),
        serde_json::json!(completion_checks),
    );

    let mut executor_event = Map::new();
    executor_event.insert(
        "type".to_string(),
        Value::String("executor_bound".to_string()),
    );
    executor_event.insert("run_id".to_string(), Value::String(run_id.to_string()));
    executor_event.insert(
        "idempotency_key".to_string(),
        Value::String(format!("run-start:{run_id}:executor-bound")),
    );
    executor_event.insert(
        "session_id".to_string(),
        Value::String(session_id.to_string()),
    );
    for (key, value) in binding_snapshot_fields(snapshot) {
        executor_event.insert(key, value);
    }
    executor_event.insert("runtime".to_string(), serde_json::json!(snapshot.runtime));

    [
        Value::Object(workspace_event),
        Value::Object(executor_event),
    ]
}

/// Read the immutable admission pair, rather than routing observations or the
/// display projection. A terminal parent retains this contract for descendants.
pub(crate) fn durable_run_execution_contract(
    run: &astra_services::runs::DurableRunRecord,
) -> Result<
    (
        ExecutionBindingSnapshot,
        astra_turn_types::StopHookObligations,
    ),
    String,
> {
    let mut pair = [None, None];
    let keys = [
        format!("run-start:{}:workspace-bound", run.run_id),
        format!("run-start:{}:executor-bound", run.run_id),
    ];
    for event in &run.events {
        let Some(position) = keys.iter().position(|key| {
            event.get("idempotency_key").and_then(Value::as_str) == Some(key.as_str())
        }) else {
            continue;
        };
        let kind = astra_services::runs::extract_event_type(event);
        if kind != ["workspace_bound", "executor_bound"][position] {
            return Err("execution admission binding key has the wrong event kind".into());
        }
        let payload = if event.get("event_type").is_some() {
            event.get("data").and_then(Value::as_object)
        } else {
            event.as_object()
        }
        .ok_or("execution admission binding payload is malformed")?;
        if pair[position].replace(payload).is_some()
            || payload.get("run_id").and_then(Value::as_str) != Some(run.run_id.as_str())
            || payload.get("session_id").and_then(Value::as_str) != Some(run.session_id.as_str())
        {
            return Err("execution admission binding identity is duplicated or mismatched".into());
        }
    }
    let [Some(workspace), Some(executor)] = pair else {
        return Err("execution admission binding pair is missing".into());
    };
    for key in [
        "workspace",
        "executor",
        "transport",
        "execution_binding_generation",
        "physical_workspace_id",
        "runtime",
    ] {
        if workspace.get(key) != executor.get(key) {
            return Err("execution admission binding pair conflicts".into());
        }
    }
    let binding_workspace: WorkspaceBinding = serde_json::from_value(
        workspace
            .get("workspace")
            .cloned()
            .ok_or("workspace binding is missing")?,
    )
    .map_err(|error| format!("workspace binding is malformed: {error}"))?;
    let binding_executor: ExecutorBinding = serde_json::from_value(
        workspace
            .get("executor")
            .cloned()
            .ok_or("executor binding is missing")?,
    )
    .map_err(|error| format!("executor binding is malformed: {error}"))?;
    let transport: ToolTransportKind = serde_json::from_value(
        workspace
            .get("transport")
            .cloned()
            .ok_or("binding transport is missing")?,
    )
    .map_err(|error| format!("binding transport is malformed: {error}"))?;
    if transport != binding_executor.transport {
        return Err("binding transport conflicts with its executor".into());
    }
    let checks: astra_turn_types::StopHookObligations = serde_json::from_value(
        workspace
            .get("completion_checks")
            .cloned()
            .ok_or("completion contract is missing")?,
    )
    .map_err(|error| format!("completion contract is malformed: {error}"))?;
    astra_turn_types::validate_completion_check_declarations(&checks.declarations)?;
    let mut snapshot = ExecutionBindingSnapshot::inferred(binding_workspace, binding_executor);
    snapshot.runtime = serde_json::from_value(
        workspace
            .get("runtime")
            .cloned()
            .ok_or("runtime binding is missing")?,
    )
    .map_err(|error| format!("runtime binding is malformed: {error}"))?;
    snapshot.execution_binding_generation = workspace
        .get("execution_binding_generation")
        .map(|value| value.as_u64().ok_or("binding generation is malformed"))
        .transpose()?;
    snapshot.physical_workspace_id = workspace
        .get("physical_workspace_id")
        .map(|value| {
            value
                .as_str()
                .filter(|id| !id.trim().is_empty())
                .map(str::to_owned)
                .ok_or("physical workspace identity is malformed")
        })
        .transpose()?;
    Ok((snapshot, checks))
}

pub(super) fn is_runtime_reconciliation_request(
    request: &astra_services::runs::ChatRequestData,
) -> bool {
    request.message == RUNTIME_RECONCILIATION_USER_ENVELOPE
        && request
            .context
            .as_ref()
            .and_then(|context| context.get("edge_profile"))
            .and_then(|profile| profile.get(EDGE_PROFILE_KEY_RUNTIME_RECONCILIATION_TURN))
            .and_then(Value::as_bool)
            == Some(true)
}

pub(super) fn run_opening_user_input(request: &astra_services::runs::ChatRequestData) -> &str {
    if is_runtime_reconciliation_request(request) {
        ""
    } else {
        &request.message
    }
}

pub(super) fn run_opening_images(
    request: &astra_services::runs::ChatRequestData,
) -> impl Iterator<Item = &serde_json::Value> {
    request.parts.iter().filter(|part| {
        !is_runtime_reconciliation_request(request)
            && astra_core::model_wire::token_estimate::inline_image_url(part).is_some()
    })
}

pub(crate) fn run_start_context_from_request(
    request: &astra_services::runs::ChatRequestData,
    execution_bindings: Option<&ExecutionBindingSnapshot>,
    agent_bindings: Option<&[astra_services::AgentBindingRecord]>,
) -> RunStartContext {
    let resolved_primary_binding = agent_bindings.and_then(|bindings| bindings.last());
    let requested_primary_binding = request
        .agent_bindings
        .last()
        .or(request.agent_binding.as_ref());
    let agent_binding_ids = agent_bindings
        .filter(|bindings| !bindings.is_empty())
        .map(|bindings| bindings.iter().map(|binding| binding.id.clone()).collect())
        .unwrap_or_else(|| {
            request
                .agent_bindings
                .iter()
                .map(|binding| binding.id.clone())
                .chain(
                    request
                        .agent_binding
                        .iter()
                        .map(|binding| binding.id.clone()),
                )
                .collect()
        });
    RunStartContext {
        original_input: Some(run_opening_user_input(request).to_owned()),
        image_parts: run_opening_images(request).cloned().collect(),
        initial_execution_contract: None,
        execution_authentication: request.execution_authentication.clone(),
        delegation_authority: crate::orchestration::DelegationAuthority::Allowed,
        delegated_model_requirements: None,
        child_runtime_id: None,
        collaborator_stage: None,
        interaction_mode: super::engine::effective_requested_interaction_mode(
            request.interaction_mode,
            request.interactive_client,
        ),
        interactive_client: Some(request.interactive_client),
        turn_intent_policy: request.execution_policy.turn_intent,
        skill_auto_route_policy: request.execution_policy.skill_auto_route,
        execution_metadata: {
            let mut fields = execution_bindings
                .map(binding_snapshot_fields)
                .unwrap_or_default();
            if request.is_context_compaction() {
                fields.insert(
                    "operation".into(),
                    Value::String("context_compaction".into()),
                );
            }
            // Observation only. A caller can still identify its admitted message after losing the Run receipt.
            if let Some(id) = request
                .context
                .as_ref()
                .and_then(|context| context.get("client_message_id"))
                .and_then(Value::as_str)
                .and_then(|id| uuid::Uuid::try_parse(id).ok())
            {
                fields.insert("client_message_id".into(), Value::String(id.to_string()));
            }
            if let astra_services::runs::ModelSelectionMode::Auto(policy) =
                &request.model_selection_mode
            {
                fields.insert(
                    "model_routing_policy".to_string(),
                    serde_json::to_value(policy).expect("serializable routing policy"),
                );
            }
            if let Some(generation) = request.execution_binding_generation {
                fields.insert(
                    "execution_binding_generation".to_string(),
                    Value::from(generation),
                );
            }
            (!fields.is_empty()).then_some(fields)
        },
        execution_restrictions: None,
        admission_source: None,
        agent_binding_ids,
        agent_binding_id: resolved_primary_binding
            .map(|binding| binding.id.clone())
            .or_else(|| requested_primary_binding.map(|binding| binding.id.clone())),
        agent_binding_name: resolved_primary_binding.map(|binding| binding.binding_name.clone()),
        agent_binding_schema_version: resolved_primary_binding
            .map(|binding| binding.binding_schema_version.clone()),
        requested_model_policy: request.requested_model_policy.clone(),
        model_selection: request.model_selection.clone(),
        resolved_model_selection: request.resolved_model_selection.clone(),
        generation_controls: None,
        model_identity_admitted: false,
        runtime_profile: effective_runtime_profile(request),
        provider_request_fingerprint: None,
        provider_run_owner: request.provider_run_owner.clone(),
        start_request_fingerprint: None,
        explain_analyze_requested: request.explain,
        work_binding: None,
        validated_work_item_assignment: false,
    }
}

fn effective_runtime_profile(
    request: &astra_services::runs::ChatRequestData,
) -> Option<astra_services::runs::RuntimeProfileRequest> {
    if request.has_agent_binding_runtime() {
        return Some(astra_services::runs::RuntimeProfileRequest::AgentBindingRegistry);
    }
    if !request.runtime_mcp_bindings.is_empty()
        || matches!(
            request.runtime_profile,
            Some(astra_services::runs::RuntimeProfileRequest::RequestScopedRuntimeMcp)
        )
    {
        return Some(astra_services::runs::RuntimeProfileRequest::RequestScopedRuntimeMcp);
    }
    request.runtime_profile
}

pub(crate) fn executor_binding_from_request(
    binding: Option<&astra_services::runs::ExecutorBindingRequest>,
    workspace: &WorkspaceBinding,
) -> ExecutorBinding {
    match workspace.kind {
        WorkspaceBindingKind::ServerSandbox => {
            // When the caller explicitly requests an edge agent executor (e.g. a sandbox
            // connected via WebSocket), honour that kind instead of forcing server_local.
            if matches!(
                binding,
                Some(b) if b.kind == astra_services::runs::ExecutorBindingRequestKind::EdgeAgent
            ) {
                return edge_executor_binding_from_request(binding);
            }
            let mut executor = ExecutorBinding::server_local();
            if let Some(binding) = binding {
                if let Some(executor_id) = non_empty_string(binding.executor_id.as_deref()) {
                    executor.executor_id = executor_id;
                }
                if let Some(display_name) = non_empty_string(binding.display_name.as_deref()) {
                    executor.display_name = display_name;
                }
                if let Some(status) = binding.status {
                    executor.status = executor_status_from_request(status);
                }
            }
            executor
        }
        WorkspaceBindingKind::EdgeWorkspace => edge_executor_binding_from_request(binding),
        WorkspaceBindingKind::CloudWorkspace => {
            cloud_executor_binding_from_request(binding, &workspace.display_name)
        }
        WorkspaceBindingKind::None => ExecutorBinding::server_control_plane(),
        WorkspaceBindingKind::Unknown | WorkspaceBindingKind::LocalFilesystem => ExecutorBinding {
            kind: ExecutorBindingKind::Unknown,
            executor_id: "unknown".to_string(),
            display_name: "Unknown executor".to_string(),
            transport: ToolTransportKind::Unknown,
            status: ExecutorStatus::Unknown,
        },
    }
}

fn workspace_binding_from_request(
    binding: &astra_services::runs::WorkspaceBindingRequest,
    server_workspace: Option<&Path>,
) -> Option<WorkspaceBinding> {
    match binding.kind {
        astra_services::runs::WorkspaceBindingRequestKind::ServerSandbox => {
            let mut workspace = WorkspaceBinding::server_sandbox(server_workspace?);
            if let Some(display_name) = non_empty_string(binding.display_name.as_deref()) {
                workspace.display_name = display_name;
            }
            if let Some(authority) = binding.authority {
                workspace.authority = workspace_authority_from_request(authority);
            }
            Some(workspace)
        }
        astra_services::runs::WorkspaceBindingRequestKind::EdgeWorkspace => {
            Some(WorkspaceBinding {
                kind: WorkspaceBindingKind::EdgeWorkspace,
                display_name: non_empty_string(binding.display_name.as_deref())
                    .unwrap_or_else(|| "Edge workspace".to_string()),
                cwd: workspace_request_root(binding),
                authority: binding
                    .authority
                    .map(workspace_authority_from_request)
                    .unwrap_or(WorkspaceAuthority::ReadWrite),
            })
        }
        astra_services::runs::WorkspaceBindingRequestKind::CloudWorkspace => {
            Some(WorkspaceBinding {
                kind: WorkspaceBindingKind::CloudWorkspace,
                display_name: non_empty_string(binding.display_name.as_deref())
                    .unwrap_or_else(|| cloud_workspace_display_name(binding).to_string()),
                cwd: workspace_request_root(binding),
                authority: binding
                    .authority
                    .map(workspace_authority_from_request)
                    .unwrap_or_else(|| cloud_workspace_default_authority(binding)),
            })
        }
        astra_services::runs::WorkspaceBindingRequestKind::None => {
            let mut workspace = WorkspaceBinding::none();
            if let Some(display_name) = non_empty_string(binding.display_name.as_deref()) {
                workspace.display_name = display_name;
            }
            Some(workspace)
        }
    }
}

fn cloud_workspace_display_name(
    binding: &astra_services::runs::WorkspaceBindingRequest,
) -> &'static str {
    match binding.source.as_ref() {
        Some(astra_services::runs::WorkspaceSourceRequest::UploadedSnapshot { .. }) => {
            "Uploaded snapshot"
        }
        Some(astra_services::runs::WorkspaceSourceRequest::GitCheckout { .. }) => "Git checkout",
        Some(astra_services::runs::WorkspaceSourceRequest::Scratch) => "Scratch workspace",
        Some(astra_services::runs::WorkspaceSourceRequest::DatasetBundle { .. }) => {
            "Dataset workspace"
        }
        Some(astra_services::runs::WorkspaceSourceRequest::ArtifactBundle { .. }) => {
            "Artifact workspace"
        }
        Some(astra_services::runs::WorkspaceSourceRequest::Template { .. }) => "Template workspace",
        _ => "Cloud workspace",
    }
}

fn cloud_workspace_default_authority(
    binding: &astra_services::runs::WorkspaceBindingRequest,
) -> WorkspaceAuthority {
    match binding.source.as_ref() {
        Some(astra_services::runs::WorkspaceSourceRequest::UploadedSnapshot { .. })
        | Some(astra_services::runs::WorkspaceSourceRequest::DatasetBundle { .. })
        | Some(astra_services::runs::WorkspaceSourceRequest::ArtifactBundle { .. }) => {
            WorkspaceAuthority::ReadOnly
        }
        _ => WorkspaceAuthority::ReadWrite,
    }
}

fn workspace_request_root(
    binding: &astra_services::runs::WorkspaceBindingRequest,
) -> Option<String> {
    non_empty_string(binding.root.as_deref()).or_else(|| match binding.source.as_ref()? {
        astra_services::runs::WorkspaceSourceRequest::EdgePath { path } => {
            non_empty_string(Some(path.as_str()))
        }
        astra_services::runs::WorkspaceSourceRequest::UploadedSnapshot { root, .. } => {
            non_empty_string(root.as_deref())
        }
        astra_services::runs::WorkspaceSourceRequest::GitCheckout { .. }
        | astra_services::runs::WorkspaceSourceRequest::Template { .. }
        | astra_services::runs::WorkspaceSourceRequest::DatasetBundle { .. }
        | astra_services::runs::WorkspaceSourceRequest::ArtifactBundle { .. }
        | astra_services::runs::WorkspaceSourceRequest::Scratch
        | astra_services::runs::WorkspaceSourceRequest::PersistentVolume { .. } => None,
    })
}

fn edge_executor_binding_from_request(
    binding: Option<&astra_services::runs::ExecutorBindingRequest>,
) -> ExecutorBinding {
    let mut executor = ExecutorBinding::edge_agent(
        "edge-agent",
        "Edge workspace",
        ToolTransportKind::EdgeWs,
        ExecutorStatus::Unknown,
    );
    if let Some(binding) = binding {
        if let Some(executor_id) = non_empty_string(binding.executor_id.as_deref()) {
            executor.executor_id = executor_id;
        }
        if let Some(display_name) = non_empty_string(binding.display_name.as_deref()) {
            executor.display_name = display_name;
        }
        if let Some(transport) = binding.transport {
            executor.transport = tool_transport_from_request(transport);
        }
        if let Some(status) = binding.status {
            executor.status = executor_status_from_request(status);
        }
    }
    executor
}

fn cloud_executor_binding_from_request(
    binding: Option<&astra_services::runs::ExecutorBindingRequest>,
    workspace_display_name: &str,
) -> ExecutorBinding {
    let mut executor = ExecutorBinding {
        kind: ExecutorBindingKind::OrchestratorManaged,
        executor_id: "orchestrator-managed".to_string(),
        display_name: workspace_display_name.to_string(),
        transport: ToolTransportKind::SandboxResidentAgent,
        status: ExecutorStatus::Online,
    };
    if let Some(binding) = binding {
        if let Some(executor_id) = non_empty_string(binding.executor_id.as_deref()) {
            executor.executor_id = executor_id;
        }
        if let Some(display_name) = non_empty_string(binding.display_name.as_deref()) {
            executor.display_name = display_name;
        }
        if let Some(transport) = binding.transport {
            executor.transport = cloud_tool_transport_from_request(transport);
        }
        if let Some(status) = binding.status {
            executor.status = executor_status_from_request(status);
        }
    }
    executor
}

fn cloud_tool_transport_from_request(
    transport: astra_services::runs::ToolTransportKindRequest,
) -> ToolTransportKind {
    match transport {
        astra_services::runs::ToolTransportKindRequest::GatewayRelay => {
            ToolTransportKind::GatewayRelay
        }
        astra_services::runs::ToolTransportKindRequest::SandboxResidentAgent => {
            ToolTransportKind::SandboxResidentAgent
        }
        _ => ToolTransportKind::SandboxResidentAgent,
    }
}

fn workspace_authority_from_request(
    authority: astra_services::runs::WorkspaceAuthorityRequest,
) -> WorkspaceAuthority {
    match authority {
        astra_services::runs::WorkspaceAuthorityRequest::ReadOnly => WorkspaceAuthority::ReadOnly,
        astra_services::runs::WorkspaceAuthorityRequest::ReadWrite => WorkspaceAuthority::ReadWrite,
        astra_services::runs::WorkspaceAuthorityRequest::None => WorkspaceAuthority::None,
    }
}

fn tool_transport_from_request(
    transport: astra_services::runs::ToolTransportKindRequest,
) -> ToolTransportKind {
    match transport {
        astra_services::runs::ToolTransportKindRequest::ServerLocal => {
            ToolTransportKind::ServerLocal
        }
        astra_services::runs::ToolTransportKindRequest::EdgeWs
        | astra_services::runs::ToolTransportKindRequest::EdgeWsAuthorized => {
            ToolTransportKind::EdgeWs
        }
        astra_services::runs::ToolTransportKindRequest::EdgeLedger => ToolTransportKind::EdgeLedger,
        astra_services::runs::ToolTransportKindRequest::GatewayRelay => {
            ToolTransportKind::GatewayRelay
        }
        astra_services::runs::ToolTransportKindRequest::SandboxResidentAgent => {
            ToolTransportKind::SandboxResidentAgent
        }
        astra_services::runs::ToolTransportKindRequest::McpHttp => ToolTransportKind::McpHttp,
    }
}

fn executor_status_from_request(
    status: astra_services::runs::ExecutorStatusRequest,
) -> ExecutorStatus {
    match status {
        astra_services::runs::ExecutorStatusRequest::Online => ExecutorStatus::Online,
        astra_services::runs::ExecutorStatusRequest::Offline => ExecutorStatus::Offline,
        astra_services::runs::ExecutorStatusRequest::Degraded => ExecutorStatus::Degraded,
        astra_services::runs::ExecutorStatusRequest::Unknown => ExecutorStatus::Unknown,
    }
}

fn non_empty_string(value: Option<&str>) -> Option<String> {
    let value = value?.trim();
    (!value.is_empty()).then(|| value.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::path::Path;

    fn test_request(message: &str) -> astra_services::runs::ChatRequestData {
        astra_services::runs::ChatRequestData {
            completion_checks: None,
            model_catalog_reader: None,
            message: message.to_string(),

            user_intent: None,
            parts: Vec::new(),
            attachments: Vec::new(),
            stable_runtime_system_prompt: None,
            runtime_system_prompt: None,
            session_id: None,
            execution_authentication: None,
            session_admission_facts: None,
            attached_session_cursor: None,
            work_binding: None,
            run_start_idempotency: None,
            full_llm_capture: false,
            agent_id: None,
            model: None,
            expected_model_name: None,
            model_selection_mode: astra_services::runs::ModelSelectionMode::ExplicitOffering,
            model_selection: None,
            requested_model_policy: None,
            resolved_model_selection: None,
            admitted_model_execution: None,
            capability_descriptors: None,
            provider_runtime_authorized: false,
            agent_bindings: Vec::new(),
            agent_binding: None,
            runtime_auth: None,
            runtime_skill_binding: None,
            runtime_profile: None,
            skill_search: None,
            allow_skills: None,
            allow_skill_sources: None,
            allow_tools: None,
            enabled_tools: None,
            workspace_binding: None,
            executor_binding: None,
            execution_binding_generation: None,
            runtime_mcp_bindings: Vec::new(),
            context: None,
            edge_executor_id: None,
            capabilities: Vec::new(),
            forward_headers: std::collections::HashMap::new(),
            execution_budget: None,
            execution_time_budget: None,
            admitted_execution_deadline: None,
            execution_policy: Default::default(),
            explain: false,
            interaction_mode: None,
            interactive_client: false,
            provider_run_owner: None,
            provider_workspace_id: None,
        }
    }

    #[test]
    fn run_start_context_records_effective_agent_binding_profile_when_omitted() {
        let mut request = test_request("hello");
        request.agent_binding = Some(astra_services::runs::AgentBindingRuntimeRequest {
            id: "ab_018f05f5-c7dd-7f43-83e6-93d56d9d7391".to_string(),
        });

        let context = run_start_context_from_request(&request, None, None);

        assert_eq!(
            context.runtime_profile,
            Some(astra_services::runs::RuntimeProfileRequest::AgentBindingRegistry)
        );
    }

    #[test]
    fn run_start_context_preserves_requested_model_policy() {
        let mut request = test_request("child task");
        request.requested_model_policy = Some(astra_turn_types::RequestedModelPolicy::Inherit);

        let context = run_start_context_from_request(&request, None, None);

        assert_eq!(
            context.requested_model_policy,
            request.requested_model_policy
        );
    }

    #[test]
    fn run_start_context_records_skill_auto_route_policy() {
        let mut request = test_request("hello");
        request.execution_policy.skill_auto_route =
            astra_services::runs::SkillAutoRouteExecutionPolicy::Disabled;

        let context = run_start_context_from_request(&request, None, None);

        assert_eq!(
            context.skill_auto_route_policy,
            astra_services::runs::SkillAutoRouteExecutionPolicy::Disabled
        );
    }

    #[test]
    fn execution_binding_generation_is_durable_but_not_in_live_binding_events() {
        let mut request = test_request("continue Work");
        request.execution_binding_generation = Some(7);
        let mut snapshot = ExecutionBindingSnapshot::inferred(
            WorkspaceBinding::server_sandbox("/server/workspaces/session-1"),
            ExecutorBinding::server_local(),
        );
        snapshot.execution_binding_generation = Some(7);

        let context = run_start_context_from_request(&request, Some(&snapshot), None);
        assert_eq!(
            context
                .execution_metadata
                .as_ref()
                .and_then(|metadata| metadata.get("execution_binding_generation"))
                .and_then(Value::as_u64),
            Some(7)
        );
        assert_eq!(
            binding_snapshot_fields(&snapshot)
                .get("execution_binding_generation")
                .and_then(Value::as_u64),
            Some(7)
        );

        for event in binding_snapshot_events("run-1", "session-1", &snapshot, &Default::default()) {
            assert_eq!(event["execution_binding_generation"], 7);
            let wire = astra_services::runs::transform_run_event_for_client(event);
            assert!(wire.get("execution_binding_generation").is_none());
        }
    }

    #[test]
    fn run_start_context_records_ordered_binding_set_and_extension_primary() {
        let mut request = test_request("hello");
        request.agent_bindings = vec![
            astra_services::runs::AgentBindingRuntimeRequest {
                id: "binding-foundation".to_string(),
            },
            astra_services::runs::AgentBindingRuntimeRequest {
                id: "binding-extension".to_string(),
            },
        ];

        let context = run_start_context_from_request(&request, None, None);

        assert_eq!(
            context.agent_binding_ids,
            vec!["binding-foundation", "binding-extension"]
        );
        assert_eq!(
            context.agent_binding_id.as_deref(),
            Some("binding-extension")
        );
    }

    #[test]
    fn run_start_context_normalizes_effective_interaction_mode_at_request_boundary() {
        let mut request = test_request("hello");
        let headless = run_start_context_from_request(&request, None, None);
        assert_eq!(
            headless.interaction_mode,
            astra_services::runs::RequestedTurnInteractionMode::Headless
        );

        request.interactive_client = true;
        let prompt = run_start_context_from_request(&request, None, None);
        assert_eq!(
            prompt.interaction_mode,
            astra_services::runs::RequestedTurnInteractionMode::Prompt
        );

        request.interaction_mode = Some(astra_services::runs::RequestedTurnInteractionMode::Deny);
        let explicit = run_start_context_from_request(&request, None, None);
        assert_eq!(
            explicit.interaction_mode,
            astra_services::runs::RequestedTurnInteractionMode::Deny
        );
    }

    #[test]
    fn run_start_context_records_effective_request_scoped_profile_when_implicit_mcp_allowed() {
        let mut request = test_request("hello");
        request.runtime_mcp_bindings = vec![astra_services::runs::RuntimeMcpBindingRequest {
            id: "request-tools".to_string(),
            transport: "streamable_http".to_string(),
            url: "https://tools.example.test/mcp".to_string(),
            auth_token: None,
            headers: std::collections::HashMap::new(),
        }];

        let context = run_start_context_from_request(&request, None, None);

        assert_eq!(
            context.runtime_profile,
            Some(astra_services::runs::RuntimeProfileRequest::RequestScopedRuntimeMcp)
        );
    }

    #[test]
    fn request_uses_server_workspace_only_for_explicit_server_sandbox() {
        let request = test_request("hello");

        assert!(!request_uses_server_workspace(&request));
    }

    #[test]
    fn default_request_uses_no_file_environment_even_when_server_workspace_exists() {
        let request = test_request("web-only control plane");

        let (workspace, executor) =
            resolve_request_execution_bindings(&request, Path::new("/tmp/server-workspace"));

        assert_eq!(workspace.kind, WorkspaceBindingKind::None);
        assert_eq!(workspace.display_name, "No file environment");
        assert_eq!(workspace.cwd, None);
        assert_eq!(workspace.authority, WorkspaceAuthority::None);
        assert_eq!(executor.kind, ExecutorBindingKind::ServerLocal);
        assert_eq!(executor.executor_id, "server-control-plane");
        assert_eq!(executor.display_name, "Server control plane");
        assert_eq!(executor.transport, ToolTransportKind::ServerLocal);
        assert_eq!(executor.status, ExecutorStatus::Online);
    }

    #[test]
    fn request_execution_bindings_ignore_client_cwd_for_server_sandbox() {
        let mut request = test_request("hello");
        request.workspace_binding = Some(astra_services::runs::WorkspaceBindingRequest {
            kind: astra_services::runs::WorkspaceBindingRequestKind::ServerSandbox,
            display_name: Some("Requested server".to_string()),
            root: Some("/client/claimed/path".to_string()),
            source: None,
            authority: Some(astra_services::runs::WorkspaceAuthorityRequest::ReadWrite),
        });
        request.executor_binding = Some(astra_services::runs::ExecutorBindingRequest {
            kind: astra_services::runs::ExecutorBindingRequestKind::ServerLocal,
            executor_id: Some("server-local-2".to_string()),
            display_name: Some("Requested executor".to_string()),
            transport: Some(astra_services::runs::ToolTransportKindRequest::ServerLocal),
            status: Some(astra_services::runs::ExecutorStatusRequest::Online),
        });

        let server_workspace = Path::new("/tmp/astra-runtime-workspace");
        let (workspace, executor) = resolve_request_execution_bindings(&request, server_workspace);

        assert_eq!(workspace.kind, WorkspaceBindingKind::ServerSandbox);
        assert_eq!(
            workspace.cwd.as_deref(),
            Some("/tmp/astra-runtime-workspace")
        );
        assert_eq!(workspace.display_name, "Requested server");
        assert_eq!(executor.kind, ExecutorBindingKind::ServerLocal);
        assert_eq!(executor.executor_id, "server-local-2");
        assert_eq!(executor.display_name, "Requested executor");
    }

    #[test]
    fn cloud_workspace_executor_binding_ignores_local_executor_spoofing() {
        let mut request = test_request("run in cloud");
        request.workspace_binding = Some(astra_services::runs::WorkspaceBindingRequest {
            kind: astra_services::runs::WorkspaceBindingRequestKind::CloudWorkspace,
            display_name: Some("Cloud checkout".to_string()),
            root: Some("/cloud/checkouts/run-1".to_string()),
            source: Some(astra_services::runs::WorkspaceSourceRequest::GitCheckout {
                repository: "https://example.com/org/repo.git".to_string(),
                reference: None,
            }),
            authority: Some(astra_services::runs::WorkspaceAuthorityRequest::ReadWrite),
        });
        request.executor_binding = Some(astra_services::runs::ExecutorBindingRequest {
            kind: astra_services::runs::ExecutorBindingRequestKind::ServerLocal,
            executor_id: Some("client-claimed-local".to_string()),
            display_name: Some("Client claimed local executor".to_string()),
            transport: Some(astra_services::runs::ToolTransportKindRequest::ServerLocal),
            status: Some(astra_services::runs::ExecutorStatusRequest::Online),
        });

        let (workspace, executor) =
            resolve_request_execution_bindings(&request, Path::new("/tmp/server-workspace"));

        assert_eq!(workspace.kind, WorkspaceBindingKind::CloudWorkspace);
        assert_eq!(executor.kind, ExecutorBindingKind::OrchestratorManaged);
        assert_eq!(executor.executor_id, "client-claimed-local");
        assert_eq!(executor.display_name, "Client claimed local executor");
        assert_eq!(executor.transport, ToolTransportKind::SandboxResidentAgent);
        assert_eq!(executor.status, ExecutorStatus::Online);
    }

    #[test]
    fn cloud_workspace_executor_binding_allows_gateway_relay_transport() {
        let mut request = test_request("run through provider gateway");
        request.workspace_binding = Some(astra_services::runs::WorkspaceBindingRequest {
            kind: astra_services::runs::WorkspaceBindingRequestKind::CloudWorkspace,
            display_name: Some("OpenShell workspace".to_string()),
            root: Some("/sandbox".to_string()),
            source: Some(
                astra_services::runs::WorkspaceSourceRequest::PersistentVolume {
                    volume_id: "openshell-workspace-1".to_string(),
                },
            ),
            authority: Some(astra_services::runs::WorkspaceAuthorityRequest::ReadWrite),
        });
        request.executor_binding = Some(astra_services::runs::ExecutorBindingRequest {
            kind: astra_services::runs::ExecutorBindingRequestKind::OrchestratorManaged,
            executor_id: Some("openshell-gateway".to_string()),
            display_name: Some("OpenShell Gateway".to_string()),
            transport: Some(astra_services::runs::ToolTransportKindRequest::GatewayRelay),
            status: Some(astra_services::runs::ExecutorStatusRequest::Online),
        });

        let (_workspace, executor) =
            resolve_request_execution_bindings(&request, Path::new("/tmp/server-workspace"));

        assert_eq!(executor.kind, ExecutorBindingKind::OrchestratorManaged);
        assert_eq!(executor.transport, ToolTransportKind::GatewayRelay);
        assert_eq!(executor.executor_id, "openshell-gateway");
    }

    #[test]
    fn request_bindings_without_server_workspace_require_typed_binding() {
        let mut edge_profile = Map::new();
        edge_profile.insert("cwd".to_string(), Value::String("/repo".to_string()));
        edge_profile.insert(
            "edge_agent_id".to_string(),
            Value::String("edge-1".to_string()),
        );
        edge_profile.insert("hostname".to_string(), Value::String("devbox".to_string()));
        let edge_profile = serde_json::from_value(Value::Object(edge_profile)).unwrap();
        let request = test_request("hello");

        assert!(
            resolve_request_execution_bindings_without_server_workspace(&request, &edge_profile)
                .is_none()
        );
    }

    #[test]
    fn request_edge_identity_without_typed_workspace_is_rejected() {
        let edge_profile = serde_json::json!({
            "cwd": "/repo",
            "hostname": "devbox"
        });
        let mut request = test_request("hello");
        request.edge_executor_id = Some("edge-process-42".to_string());

        assert!(
            resolve_request_execution_bindings_without_server_workspace(
                &request,
                &serde_json::from_value(edge_profile).unwrap(),
            )
            .is_none()
        );
    }

    #[test]
    fn request_bindings_without_server_workspace_reject_server_sandbox_binding() {
        let mut request = test_request("hello");
        request.workspace_binding = Some(astra_services::runs::WorkspaceBindingRequest {
            kind: astra_services::runs::WorkspaceBindingRequestKind::ServerSandbox,
            display_name: None,
            root: None,
            source: None,
            authority: None,
        });

        assert!(
            resolve_request_execution_bindings_without_server_workspace(
                &request,
                &Default::default()
            )
            .is_none()
        );
    }

    #[test]
    fn edge_tools_without_profile_do_not_create_provider_binding() {
        let request = test_request("use client tools");

        let (workspace, executor) = resolve_request_execution_bindings_without_server_workspace(
            &request,
            &Default::default(),
        )
        .expect("missing profile should resolve to no-file control-plane bindings");

        assert_eq!(workspace.kind, WorkspaceBindingKind::None);
        assert_eq!(workspace.display_name, "No file environment");
        assert_eq!(workspace.cwd, None);
        assert_eq!(workspace.authority, WorkspaceAuthority::None);
        assert_eq!(executor.kind, ExecutorBindingKind::ServerLocal);
        assert_eq!(executor.executor_id, "server-control-plane");
        assert_eq!(executor.transport, ToolTransportKind::ServerLocal);
        assert_eq!(executor.status, ExecutorStatus::Online);
    }
}
