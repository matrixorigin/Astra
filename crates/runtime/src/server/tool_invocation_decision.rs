//! Immutable pre-dispatch decision consumed by durable invocation delivery.
//!
//! Every field that can change routing or authorization is frozen before the
//! ledger's `Prepared -> Dispatched` CAS. Route execution consumes the same
//! admission snapshot, preventing decision-hash/dispatch TOCTOU.

use std::sync::Arc;

use astra_turn_types::{
    DelegationModelAdmission, DurableToolReference, ResolvedSemanticCacheBaseline,
    ResolvedToolEffect, ResolvedToolIdempotency, SemanticReadCacheContractError,
    SemanticReadCacheKey, SemanticReadFreshnessContext, ToolInvocationContractError,
    ToolInvocationDecision, ToolInvocationFingerprint,
};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use super::tool_execution_binding::{
    ExecutorBindingKind, SelectedToolOfferSnapshot, ToolExecutionAdmissionSnapshot,
    ToolExecutionRequest, ToolPermissionGrantSource, ToolPolicySnapshot, ToolTransportKind,
    WorkspaceAuthority, WorkspaceBindingKind,
};
use super::tool_route_selection::ToolExecutionRouteKind;

const DECISION_CONTRACT_VERSION: &str = "tool-dispatch-decision-v7";

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub(crate) struct ToolInvocationDecisionSnapshot {
    pub work_attribution: astra_services::runs::WorkInvocationAttribution,
    contract_version: String,
    pub tool: DurableToolReference,
    pub route: ToolExecutionRouteKind,
    pub workspace: InvocationWorkspaceSnapshot,
    pub executor: InvocationExecutorSnapshot,
    pub runtime: Option<InvocationRuntimeSnapshot>,
    pub selected_offer: Option<SelectedToolOfferSnapshot>,
    pub transport_policy: ToolPolicySnapshot,
    pub provider_policy: Option<astra_turn_core::provider_resolution::ResolvedInvocationPolicy>,
    pub semantic_cache: InvocationSemanticReadCacheDecision,
    pub permission_grant: Option<InvocationPermissionGrantSnapshot>,
    pub admission: ToolExecutionAdmissionSnapshot,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delegation_model_admission: Option<DelegationModelAdmission>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub runtime_process_authorization_required: bool,
    pub runtime_edge_dispatch_authorization_required: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub provider_runner_registration_required: bool,
    /// Non-secret incarnation nonce. Durable replay cannot substitute a newly
    /// registered socket for the connection that owned this decision.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_runner_connection_id: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct InvocationWorkspaceSnapshot {
    kind: WorkspaceBindingKind,
    cwd: Option<String>,
    authority: WorkspaceAuthority,
    record: Option<InvocationWorkspaceRecordSnapshot>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
struct InvocationWorkspaceRecordSnapshot {
    workspace_id: String,
    owner_scope: astra_runtime_env::WorkspaceOwnerScope,
    kind: WorkspaceBindingKind,
    authority: WorkspaceAuthority,
    root_or_volume_ref: String,
    source: astra_runtime_env::WorkspaceSource,
    persistence: astra_runtime_env::WorkspacePersistence,
    revision: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct InvocationExecutorSnapshot {
    kind: ExecutorBindingKind,
    executor_id: String,
    transport: ToolTransportKind,
    status: astra_runtime_env::ExecutorStatus,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct InvocationRuntimeSnapshot {
    session_manager: astra_runtime_env::RuntimeSessionManager,
    isolation_backend: astra_runtime_env::RuntimeIsolationBackend,
    launch_driver: astra_runtime_env::RuntimeLaunchDriver,
    runtime_id: String,
    status: astra_runtime_env::RuntimeStatus,
    ephemeral: bool,
    supports_long_sessions: bool,
    platform: astra_runtime_env::RuntimePlatform,
    interaction_channels: Vec<astra_runtime_env::RuntimeInteractionChannel>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct InvocationPermissionGrantSnapshot {
    source: ToolPermissionGrantSource,
    updates_hash: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    approved_bash_write: Option<astra_turn_types::ApprovedBashWrite>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "state", rename_all = "snake_case")]
pub(crate) enum InvocationSemanticReadCacheDecision {
    Disabled {
        reason: SemanticReadCacheBypassReason,
    },
    /// The frozen policy permits semantic read reuse, but current freshness
    /// evidence is deliberately resolved per delivery attempt. Transient
    /// resource revisions are not durable execution authority.
    FreshnessRequired,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum SemanticReadCacheBypassReason {
    NoProviderPolicy,
    PolicyDisabled,
}

impl InvocationSemanticReadCacheDecision {
    pub(crate) fn trace_state(&self) -> &'static str {
        match self {
            Self::Disabled {
                reason: SemanticReadCacheBypassReason::NoProviderPolicy,
            } => "disabled_no_provider_policy",
            Self::Disabled {
                reason: SemanticReadCacheBypassReason::PolicyDisabled,
            } => "disabled_by_policy",
            Self::FreshnessRequired => "eligible_freshness_required",
        }
    }
}

impl ToolInvocationDecisionSnapshot {
    pub(crate) fn resolve(
        request: &ToolExecutionRequest,
        route: ToolExecutionRouteKind,
        registry: &astra_runtime_env::ToolRegistry,
    ) -> Result<Self, ToolInvocationDecisionError> {
        request
            .policy
            .work_attribution
            .validate(Some(&request.run_id))
            .map_err(ToolInvocationDecisionError::InvalidWorkAttribution)?;
        let provider_policy = request.policy.resolved_provider_policy.clone();
        if let Some(policy) = provider_policy.as_ref() {
            let offer = request.selected_offer.as_ref().ok_or_else(|| {
                ToolInvocationDecisionError::MissingProviderOffer {
                    tool_name: request.tool_name.clone(),
                }
            })?;
            validate_provider_offer_consistency(&request.tool_name, route, policy, offer)?;
        }
        let tool = if let Some(policy) = provider_policy.as_ref() {
            DurableToolReference::Provider {
                descriptor: policy.descriptor.clone(),
            }
        } else {
            let contract_version = registry
                .tool_contract_version(&request.tool_name)
                .ok_or_else(|| ToolInvocationDecisionError::MissingToolContract {
                    tool_name: request.tool_name.clone(),
                })?;
            DurableToolReference::built_in(&request.tool_name, contract_version)?
        };
        let admission = request
            .policy
            .admission_snapshot
            .clone()
            .ok_or(ToolInvocationDecisionError::MissingAdmissionSnapshot)?;
        let delegation_model_admission = request.policy.delegation_model_admission.clone();
        if let Some(delegation) = &delegation_model_admission {
            let expected_slots = delegation_slot_count(request).ok_or_else(|| {
                ToolInvocationDecisionError::InvalidDelegationModelAdmission(
                    "delegation model admission attached to an invalid delegation invocation"
                        .to_string(),
                )
            })?;
            delegation
                .validate_identity(
                    &request.tool_call_id,
                    &astra_turn_types::canonical_public_arguments_hash(&request.args),
                    delegation.source.control_epoch,
                    expected_slots,
                )
                .map_err(|reason| {
                    ToolInvocationDecisionError::InvalidDelegationModelAdmission(reason.to_string())
                })?;
            if delegation.source.user_id != request.user_id
                || delegation.source.session_id != request.session_id
                || delegation.source.run_id != request.run_id
                || delegation.source.turn_chain_id != request.turn_chain_id
            {
                return Err(
                    ToolInvocationDecisionError::InvalidDelegationModelAdmission(
                        "delegation source does not match invocation identity".to_string(),
                    ),
                );
            }
        }
        if request.policy.semantic_read_freshness.is_some()
            || request.policy.semantic_read_condition.is_some()
        {
            return Err(ToolInvocationDecisionError::UnexpectedSemanticReadFreshness);
        }
        let semantic_cache = resolve_semantic_read_cache_decision(provider_policy.as_ref())?;
        let mut transport_policy = request.policy.clone();
        transport_policy.work_attribution = Default::default();
        transport_policy.allowed_tools.sort();
        transport_policy.allowed_tools.dedup();
        transport_policy.resolved_provider_policy = None;
        transport_policy.permission_grant = None;
        transport_policy.admission_snapshot = None;
        transport_policy.delegation_model_admission = None;
        transport_policy.semantic_read_freshness = None;
        transport_policy.semantic_read_condition = None;

        Ok(Self {
            work_attribution: request.policy.work_attribution.clone(),
            contract_version: DECISION_CONTRACT_VERSION.to_string(),
            tool,
            route,
            workspace: InvocationWorkspaceSnapshot {
                kind: request.workspace.kind,
                cwd: request.workspace.cwd.clone(),
                authority: request.workspace.authority,
                record: request.workspace_record.as_ref().map(|record| {
                    InvocationWorkspaceRecordSnapshot {
                        workspace_id: record.workspace_id.clone(),
                        owner_scope: record.owner_scope,
                        kind: record.kind,
                        authority: record.authority,
                        root_or_volume_ref: record.root_or_volume_ref.clone(),
                        source: record.source.clone(),
                        persistence: record.persistence,
                        revision: record.revision.clone(),
                    }
                }),
            },
            executor: InvocationExecutorSnapshot {
                kind: request.executor.kind,
                executor_id: request.executor.executor_id.clone(),
                transport: request.executor.transport,
                status: request.executor.status,
            },
            runtime: request
                .runtime
                .as_ref()
                .map(|runtime| InvocationRuntimeSnapshot {
                    session_manager: runtime.session_manager,
                    isolation_backend: runtime.isolation_backend,
                    launch_driver: runtime.launch_driver,
                    runtime_id: runtime.runtime_id.clone(),
                    status: runtime.status,
                    ephemeral: runtime.ephemeral,
                    supports_long_sessions: runtime.supports_long_sessions,
                    platform: runtime.platform,
                    interaction_channels: runtime.interaction_channels.clone(),
                }),
            selected_offer: request.selected_offer.clone(),
            transport_policy,
            provider_policy,
            semantic_cache,
            permission_grant: request.policy.permission_grant.as_ref().map(|grant| {
                InvocationPermissionGrantSnapshot {
                    source: grant.source.clone(),
                    updates_hash: grant.updates_hash.clone(),
                    approved_bash_write: grant.approved_bash_write.clone(),
                }
            }),
            admission,
            delegation_model_admission,
            runtime_process_authorization_required: request.runtime_process_authorization_required,
            runtime_edge_dispatch_authorization_required: request
                .runtime_edge_dispatch_authorization_required,
            provider_runner_registration_required: request.provider_runner_registration_required,
            provider_runner_connection_id: request
                .provider_runner_registration
                .as_ref()
                .map(|registration| registration.connection.connection_id.clone()),
        })
    }

    pub(crate) fn decision_id(&self) -> Result<String, ToolInvocationDecisionError> {
        Ok(self.durable()?.decision_id)
    }

    pub(crate) fn validate_frozen_delegation(
        &self,
        request: &ToolExecutionRequest,
        admitted_control: Option<(i64, u64)>,
    ) -> Result<(), ToolInvocationDecisionError> {
        let Some(delegation) = &self.delegation_model_admission else {
            if request.policy.delegation_model_admission.is_some() {
                return Err(
                    ToolInvocationDecisionError::InvalidDelegationModelAdmission(
                        "frozen decision omitted proposed delegation admission".to_string(),
                    ),
                );
            }
            return Ok(());
        };
        let expected_slots = delegation_slot_count(request).ok_or_else(|| {
            ToolInvocationDecisionError::InvalidDelegationModelAdmission(
                "frozen admission is not a delegation invocation".to_string(),
            )
        })?;
        let epoch = admitted_control
            .and_then(|(epoch, generation)| {
                (generation == delegation.source.owner_generation)
                    .then(|| usize::try_from(epoch).ok())
                    .flatten()
            })
            .ok_or_else(|| {
                ToolInvocationDecisionError::InvalidDelegationModelAdmission(
                    "delegation has no current durable control admission".to_string(),
                )
            })?;
        delegation
            .validate_identity(
                &request.tool_call_id,
                &astra_turn_types::canonical_public_arguments_hash(&request.args),
                epoch,
                expected_slots,
            )
            .map_err(|reason| {
                ToolInvocationDecisionError::InvalidDelegationModelAdmission(reason.to_string())
            })?;
        if delegation.source.user_id != request.user_id
            || delegation.source.session_id != request.session_id
            || delegation.source.run_id != request.run_id
            || delegation.source.turn_chain_id != request.turn_chain_id
        {
            return Err(
                ToolInvocationDecisionError::InvalidDelegationModelAdmission(
                    "frozen delegation source does not match invocation identity".to_string(),
                ),
            );
        }
        Ok(())
    }

    pub(crate) fn durable(&self) -> Result<ToolInvocationDecision, ToolInvocationDecisionError> {
        Ok(ToolInvocationDecision::new(self)?)
    }

    pub(crate) fn from_durable(
        decision: &ToolInvocationDecision,
    ) -> Result<Self, ToolInvocationDecisionError> {
        let contract_version = decision
            .snapshot
            .get("contract_version")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| {
                ToolInvocationDecisionError::Serialization(
                    "tool invocation decision is missing contract_version".to_string(),
                )
            })?;
        if contract_version != DECISION_CONTRACT_VERSION {
            return Err(ToolInvocationDecisionError::UnsupportedContractVersion(
                contract_version.to_string(),
            ));
        }
        let snapshot: Self = serde_json::from_value(decision.snapshot.clone())
            .map_err(|error| ToolInvocationDecisionError::Serialization(error.to_string()))?;
        snapshot
            .work_attribution
            .validate(None)
            .map_err(ToolInvocationDecisionError::InvalidWorkAttribution)?;
        if snapshot.decision_id()? != decision.decision_id {
            return Err(ToolInvocationDecisionError::DecisionEnvelopeMismatch);
        }
        Ok(snapshot)
    }

    pub(crate) fn fingerprint(
        &self,
        arguments: &serde_json::Value,
    ) -> Result<ToolInvocationFingerprint, ToolInvocationDecisionError> {
        Ok(ToolInvocationFingerprint::new(
            self.tool.clone(),
            arguments,
            self.decision_id()?,
        )?)
    }

    pub(crate) fn semantic_read_cache_key(
        &self,
        arguments: &serde_json::Value,
        freshness: &SemanticReadFreshnessContext,
    ) -> Result<Option<SemanticReadCacheKey>, ToolInvocationDecisionError> {
        match &self.semantic_cache {
            InvocationSemanticReadCacheDecision::Disabled { .. } => Ok(None),
            InvocationSemanticReadCacheDecision::FreshnessRequired => {
                Ok(Some(SemanticReadCacheKey::new(
                    self.tool.clone(),
                    arguments,
                    &self.decision_id()?,
                    freshness,
                )?))
            }
        }
    }

    pub(crate) fn requires_semantic_read_freshness(&self) -> bool {
        matches!(
            self.semantic_cache,
            InvocationSemanticReadCacheDecision::FreshnessRequired
        )
    }

    /// Restore the operational request fields that were frozen before the
    /// original prepare. Display labels remain current because they are not
    /// execution authority; every route/policy/identity-bearing field comes
    /// from the durable decision.
    pub(crate) fn apply_to_request(
        &self,
        request: &mut ToolExecutionRequest,
    ) -> Result<(), ToolInvocationDecisionError> {
        self.work_attribution
            .validate(Some(&request.run_id))
            .map_err(ToolInvocationDecisionError::InvalidWorkAttribution)?;
        request.workspace.kind = self.workspace.kind;
        request.workspace.cwd = self.workspace.cwd.clone();
        request.workspace.authority = self.workspace.authority;
        request.workspace_record =
            self.workspace
                .record
                .as_ref()
                .map(|record| astra_runtime_env::WorkspaceRecord {
                    workspace_id: record.workspace_id.clone(),
                    owner_scope: record.owner_scope,
                    kind: record.kind,
                    authority: record.authority,
                    root_or_volume_ref: record.root_or_volume_ref.clone(),
                    source: record.source.clone(),
                    persistence: record.persistence,
                    revision: record.revision.clone(),
                    display_name: request.workspace.display_name.clone(),
                });
        request.executor.kind = self.executor.kind;
        request.executor.executor_id = self.executor.executor_id.clone();
        request.executor.transport = self.executor.transport;
        request.executor.status = self.executor.status;
        request.runtime = self.runtime.as_ref().map(|runtime| {
            let display_name = request
                .runtime
                .as_ref()
                .filter(|current| current.runtime_id == runtime.runtime_id)
                .map(|current| current.display_name.clone())
                .unwrap_or_else(|| runtime.runtime_id.clone());
            astra_runtime_env::RuntimeBinding {
                session_manager: runtime.session_manager,
                isolation_backend: runtime.isolation_backend,
                launch_driver: runtime.launch_driver,
                runtime_id: runtime.runtime_id.clone(),
                display_name,
                status: runtime.status,
                ephemeral: runtime.ephemeral,
                supports_long_sessions: runtime.supports_long_sessions,
                platform: runtime.platform,
                interaction_channels: runtime.interaction_channels.clone(),
            }
        });
        request.selected_offer = self.selected_offer.clone();
        let execution_binding_generation = request.policy.execution_binding_generation;
        let admission_deadline = request.policy.admission_deadline;
        let execution_deadline_unix_ms = request.policy.execution_deadline_unix_ms;
        request.policy = self.transport_policy.clone();
        request.policy.work_attribution = self.work_attribution.clone();
        request.policy.execution_binding_generation = execution_binding_generation;
        request.policy.admission_deadline = admission_deadline;
        request.policy.execution_deadline_unix_ms = execution_deadline_unix_ms;
        request.policy.resolved_provider_policy = self.provider_policy.clone();
        request.policy.permission_grant = self.permission_grant.as_ref().map(|grant| {
            super::tool_execution_binding::ToolPermissionGrantSnapshot {
                source: grant.source.clone(),
                reason: None,
                updates_hash: grant.updates_hash.clone(),
                approved_bash_write: grant.approved_bash_write.clone(),
            }
        });
        request.policy.admission_snapshot = Some(self.admission.clone());
        request.policy.delegation_model_admission = self.delegation_model_admission.clone();
        request.policy.semantic_read_freshness = None;
        request.policy.semantic_read_condition = None;
        request.runtime_process_authorization_required =
            self.runtime_process_authorization_required;
        request.runtime_edge_dispatch_authorization_required =
            self.runtime_edge_dispatch_authorization_required;
        let registration_required = self.provider_runner_registration_required
            || request.provider_runner_registration_required;
        if registration_required
            && (self.provider_runner_connection_id.is_none()
                || self.provider_runner_connection_id.as_deref()
                    != request
                        .provider_runner_registration
                        .as_ref()
                        .map(|registration| registration.connection.connection_id.as_str()))
        {
            request.provider_runner_registration = None;
        }
        request.provider_runner_registration_required = registration_required;
        Ok(())
    }
}

fn delegation_slot_count(request: &ToolExecutionRequest) -> Option<usize> {
    match (
        request.tool_name.as_str(),
        request.args.get("action")?.as_str()?,
    ) {
        ("agent", "spawn") => Some(1),
        ("agent_fanout", "start") => {
            let count = usize::try_from(request.args.get("target_count")?.as_u64()?).ok()?;
            let slots = request.args.get("slots")?.as_array()?;
            (count == slots.len() && (1..=16).contains(&count)).then_some(count)
        }
        _ => None,
    }
}

fn validate_provider_offer_consistency(
    tool_name: &str,
    route: ToolExecutionRouteKind,
    policy: &astra_turn_core::provider_resolution::ResolvedInvocationPolicy,
    offer: &SelectedToolOfferSnapshot,
) -> Result<(), ToolInvocationDecisionError> {
    let descriptor = &policy.descriptor;
    let mismatch = |field: &'static str| ToolInvocationDecisionError::ProviderOfferMismatch {
        tool_name: tool_name.to_string(),
        field,
    };
    if offer.route != route {
        return Err(mismatch("route"));
    }
    if offer.provider_id != descriptor.identity.provider_binding.as_str() {
        return Err(mismatch("provider_id"));
    }
    if offer.native_tool_id.as_deref() != Some(descriptor.identity.native_tool_id.as_str()) {
        return Err(mismatch("native_tool_id"));
    }
    if offer.schema_digest.as_deref() != Some(descriptor.descriptor_version.as_str()) {
        return Err(mismatch("schema_digest"));
    }
    Ok(())
}

fn is_false(value: &bool) -> bool {
    !*value
}

fn resolve_semantic_read_cache_decision(
    provider_policy: Option<&astra_turn_core::provider_resolution::ResolvedInvocationPolicy>,
) -> Result<InvocationSemanticReadCacheDecision, ToolInvocationDecisionError> {
    let Some(policy) = provider_policy else {
        return Ok(InvocationSemanticReadCacheDecision::Disabled {
            reason: SemanticReadCacheBypassReason::NoProviderPolicy,
        });
    };

    match policy.semantic_cache {
        ResolvedSemanticCacheBaseline::Disabled => {
            Ok(InvocationSemanticReadCacheDecision::Disabled {
                reason: SemanticReadCacheBypassReason::PolicyDisabled,
            })
        }
        ResolvedSemanticCacheBaseline::FreshnessBound => {
            if policy.effect != ResolvedToolEffect::ReadOnly
                || policy.idempotency != ResolvedToolIdempotency::PureRead
            {
                return Err(ToolInvocationDecisionError::InvalidSemanticReadCachePolicy);
            }
            Ok(InvocationSemanticReadCacheDecision::FreshnessRequired)
        }
    }
}
#[derive(Debug, Error)]
pub(crate) enum ToolInvocationDecisionError {
    #[error("tool '{tool_name}' has no exact provider descriptor or built-in registry contract")]
    MissingToolContract { tool_name: String },
    #[error("provider tool '{tool_name}' has no selected provider offer")]
    MissingProviderOffer { tool_name: String },
    #[error("provider offer for '{tool_name}' disagrees with the resolved policy ({field})")]
    ProviderOfferMismatch {
        tool_name: String,
        field: &'static str,
    },
    #[error("tool invocation is missing its frozen admission snapshot")]
    MissingAdmissionSnapshot,
    #[error("invalid Work invocation attribution: {0}")]
    InvalidWorkAttribution(String),
    #[error("invalid delegation model admission: {0}")]
    InvalidDelegationModelAdmission(String),
    #[error("serialize tool invocation decision: {0}")]
    Serialization(String),
    #[error("unsupported tool invocation decision contract version '{0}'")]
    UnsupportedContractVersion(String),
    #[error("tool invocation decision envelope does not match its decoded snapshot")]
    DecisionEnvelopeMismatch,
    #[error(
        "transient semantic read freshness must be resolved after the durable decision is restored"
    )]
    UnexpectedSemanticReadFreshness,
    #[error("freshness-bound semantic cache policy is not a pure read")]
    InvalidSemanticReadCachePolicy,
    #[error(transparent)]
    SemanticReadCache(#[from] SemanticReadCacheContractError),
    #[error(transparent)]
    Contract(#[from] ToolInvocationContractError),
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::tool_execution_binding::{
        ExecutionBindingState, ToolPermissionGrantSnapshot, ToolPermissionGrantSource,
    };
    use astra_turn_core::provider_resolution::{
        ProviderApprovalBaseline, ResolvedInvocationPolicy,
    };
    use astra_turn_types::{
        DelegationModelAdmissionOutcome, DelegationModelInstructionSource, NativeToolId,
        ProviderBindingRef, ResolvedToolDescriptorRef, SemanticFreshnessFact,
        SemanticFreshnessScope, ToolIdentity,
    };
    use serde_json::json;
    use std::collections::BTreeSet;

    fn request() -> ToolExecutionRequest {
        let binding = ExecutionBindingState::server_sandbox("/workspace");
        let identity =
            astra_turn_types::ToolInvocationIdentity::new("user", "session", "run", "turn", "call")
                .unwrap();
        let mut request = binding.tool_execution_request_for_invocation(
            &identity,
            "read_file",
            &json!({"path": "README.md"}),
        );
        request.policy.permission_grant = Some(ToolPermissionGrantSnapshot {
            source: ToolPermissionGrantSource::Policy,
            reason: None,
            updates_hash: None,

            approved_bash_write: None,
        });
        request.policy.admission_snapshot = Some(ToolExecutionAdmissionSnapshot::default());
        request
    }

    fn freshness(revision: &str) -> SemanticReadFreshnessContext {
        SemanticReadFreshnessContext::new(
            "tenant:user",
            vec![
                SemanticFreshnessFact::new(
                    SemanticFreshnessScope::Provider,
                    "provider-binding",
                    revision,
                )
                .unwrap(),
            ],
        )
        .unwrap()
    }

    fn provider_policy(
        descriptor_version: &str,
        effect: ResolvedToolEffect,
        idempotency: ResolvedToolIdempotency,
        semantic_cache: ResolvedSemanticCacheBaseline,
    ) -> ResolvedInvocationPolicy {
        ResolvedInvocationPolicy {
            runtime_requirements: None,
            native_collaborator_protocol: None,
            descriptor: ResolvedToolDescriptorRef::new(
                ToolIdentity::new(
                    ProviderBindingRef::new("provider-binding").unwrap(),
                    NativeToolId::new("native-read").unwrap(),
                ),
                descriptor_version,
            )
            .unwrap(),
            effect,
            parallelizable: effect == ResolvedToolEffect::ReadOnly,
            approval: ProviderApprovalBaseline::NoAdditionalApproval,
            idempotency,
            semantic_cache,
            diagnostics: Vec::new(),
        }
    }

    fn provider_request(
        descriptor_version: &str,
        semantic_cache: ResolvedSemanticCacheBaseline,
    ) -> ToolExecutionRequest {
        let mut request = request();
        request.tool_name = "projected_read_alias".to_string();
        request.selected_offer = Some(SelectedToolOfferSnapshot::new_with_route_digest_and_native(
            &request.tool_name,
            "provider-binding",
            ToolExecutionRouteKind::RequestScopedMcp,
            Some(descriptor_version.to_string()),
            "native-read",
        ));
        request.policy.resolved_provider_policy = Some(provider_policy(
            descriptor_version,
            ResolvedToolEffect::ReadOnly,
            ResolvedToolIdempotency::PureRead,
            semantic_cache,
        ));
        request
    }

    #[test]
    fn built_in_decision_is_stable_and_argument_hash_stays_separate() {
        let registry = astra_runtime_env::ToolRegistry::builtins();
        let request = request();
        let decision = ToolInvocationDecisionSnapshot::resolve(
            &request,
            ToolExecutionRouteKind::ServerLocal,
            &registry,
        )
        .unwrap();

        assert_eq!(
            decision.decision_id().unwrap(),
            decision.decision_id().unwrap()
        );
        let first = decision.fingerprint(&json!({"path": "README.md"})).unwrap();
        let second = decision
            .fingerprint(&json!({"path": "Cargo.toml"}))
            .unwrap();
        assert_eq!(first.policy_decision_id, second.policy_decision_id);
        assert_ne!(
            first.canonical_arguments_hash,
            second.canonical_arguments_hash
        );
    }

    #[test]
    fn delegation_admission_is_frozen_and_never_serialized_as_transport_policy() {
        let registry = astra_runtime_env::ToolRegistry::builtins();
        let mut request = request();
        request.tool_name = "agent".to_string();
        request.args = json!({"action": "spawn", "task": "review"});
        request.policy.delegation_model_admission = Some(DelegationModelAdmission {
            source: DelegationModelInstructionSource {
                user_id: request.user_id.clone(),
                session_id: request.session_id.clone(),
                run_id: request.run_id.clone(),
                turn_chain_id: request.turn_chain_id.clone(),
                owner_generation: 1,
                control_epoch: 2,
                applied_intent_id: None,
                session_turn: 1,
                user_intent_digest: "sha256:intent".to_string(),
            },
            invocation_id: request.tool_call_id.clone(),
            arguments_digest: astra_turn_types::canonical_public_arguments_hash(&request.args),
            child_requirements: vec![Default::default()],
            outcome: DelegationModelAdmissionOutcome::ExplicitlyUnconstrained { slot_count: 1 },
        });
        let snapshot = ToolInvocationDecisionSnapshot::resolve(
            &request,
            ToolExecutionRouteKind::ServerLocal,
            &registry,
        )
        .unwrap();
        assert!(
            snapshot
                .transport_policy
                .delegation_model_admission
                .is_none()
        );
        let durable = snapshot.durable().unwrap();
        let restored = ToolInvocationDecisionSnapshot::from_durable(&durable).unwrap();
        assert!(
            restored
                .validate_frozen_delegation(&request, Some((2, 1)))
                .is_ok()
        );
        assert!(
            restored
                .validate_frozen_delegation(&request, Some((3, 1)))
                .is_err()
        );
        assert!(
            restored
                .validate_frozen_delegation(&request, Some((2, 2)))
                .is_err()
        );
        assert!(restored.validate_frozen_delegation(&request, None).is_err());
        assert_eq!(
            restored.delegation_model_admission,
            request.policy.delegation_model_admission
        );
        let mut replay = request.clone();
        replay.policy.delegation_model_admission = None;
        restored.apply_to_request(&mut replay).unwrap();
        assert_eq!(
            replay.policy.delegation_model_admission,
            request.policy.delegation_model_admission
        );

        request.args["task"] = json!("different task");
        assert!(matches!(
            ToolInvocationDecisionSnapshot::resolve(
                &request,
                ToolExecutionRouteKind::ServerLocal,
                &registry
            ),
            Err(ToolInvocationDecisionError::InvalidDelegationModelAdmission(_))
        ));
    }

    #[test]
    fn provider_alias_does_not_redefine_native_route_identity() {
        let registry = astra_runtime_env::ToolRegistry::builtins();
        let mut request = provider_request(
            "descriptor-v1",
            ResolvedSemanticCacheBaseline::FreshnessBound,
        );
        let original = ToolInvocationDecisionSnapshot::resolve(
            &request,
            ToolExecutionRouteKind::RequestScopedMcp,
            &registry,
        )
        .unwrap();

        request.tool_name = "renamed_public_alias".to_string();
        let renamed = ToolInvocationDecisionSnapshot::resolve(
            &request,
            ToolExecutionRouteKind::RequestScopedMcp,
            &registry,
        )
        .unwrap();
        assert_eq!(
            original.decision_id().unwrap(),
            renamed.decision_id().unwrap()
        );

        request
            .policy
            .resolved_provider_policy
            .as_mut()
            .unwrap()
            .descriptor = provider_policy(
            "descriptor-v2",
            ResolvedToolEffect::ReadOnly,
            ResolvedToolIdempotency::PureRead,
            ResolvedSemanticCacheBaseline::FreshnessBound,
        )
        .descriptor;
        request.selected_offer.as_mut().unwrap().schema_digest = Some("descriptor-v2".to_string());
        let changed_descriptor = ToolInvocationDecisionSnapshot::resolve(
            &request,
            ToolExecutionRouteKind::RequestScopedMcp,
            &registry,
        )
        .unwrap();
        assert_ne!(
            original.decision_id().unwrap(),
            changed_descriptor.decision_id().unwrap()
        );
    }

    #[test]
    fn provider_policy_and_offer_must_be_one_execution_identity() {
        let registry = astra_runtime_env::ToolRegistry::builtins();
        let mut request = provider_request(
            "descriptor-v1",
            ResolvedSemanticCacheBaseline::FreshnessBound,
        );
        request.selected_offer.as_mut().unwrap().route = ToolExecutionRouteKind::ServerRuntime;
        assert!(matches!(
            ToolInvocationDecisionSnapshot::resolve(
                &request,
                ToolExecutionRouteKind::RequestScopedMcp,
                &registry,
            ),
            Err(ToolInvocationDecisionError::ProviderOfferMismatch { field: "route", .. })
        ));

        let mut request = provider_request(
            "descriptor-v1",
            ResolvedSemanticCacheBaseline::FreshnessBound,
        );
        request.selected_offer.as_mut().unwrap().native_tool_id =
            Some("different-native".to_string());
        assert!(matches!(
            ToolInvocationDecisionSnapshot::resolve(
                &request,
                ToolExecutionRouteKind::RequestScopedMcp,
                &registry,
            ),
            Err(ToolInvocationDecisionError::ProviderOfferMismatch {
                field: "native_tool_id",
                ..
            })
        ));

        let mut request = provider_request(
            "descriptor-v1",
            ResolvedSemanticCacheBaseline::FreshnessBound,
        );
        request.selected_offer = None;
        assert!(matches!(
            ToolInvocationDecisionSnapshot::resolve(
                &request,
                ToolExecutionRouteKind::RequestScopedMcp,
                &registry,
            ),
            Err(ToolInvocationDecisionError::MissingProviderOffer { .. })
        ));
    }

    #[test]
    fn durable_decision_freezes_eligibility_but_not_transient_freshness() {
        let registry = astra_runtime_env::ToolRegistry::builtins();
        let request = provider_request(
            "descriptor-v1",
            ResolvedSemanticCacheBaseline::FreshnessBound,
        );
        let decision = ToolInvocationDecisionSnapshot::resolve(
            &request,
            ToolExecutionRouteKind::RequestScopedMcp,
            &registry,
        )
        .unwrap();

        assert_eq!(
            decision.semantic_cache,
            InvocationSemanticReadCacheDecision::FreshnessRequired
        );
        assert!(decision.requires_semantic_read_freshness());
        assert_eq!(
            ToolInvocationDecisionSnapshot::from_durable(&decision.durable().unwrap()).unwrap(),
            decision
        );
    }

    #[test]
    fn current_freshness_builds_key_without_changing_durable_decision_identity() {
        let registry = astra_runtime_env::ToolRegistry::builtins();
        let request = provider_request(
            "descriptor-v1",
            ResolvedSemanticCacheBaseline::FreshnessBound,
        );
        let decision = ToolInvocationDecisionSnapshot::resolve(
            &request,
            ToolExecutionRouteKind::RequestScopedMcp,
            &registry,
        )
        .unwrap();
        let original_decision_id = decision.decision_id().unwrap();
        let first_freshness = freshness("rev-1");
        let second_freshness = freshness("rev-2");
        let first = decision
            .semantic_read_cache_key(&request.args, &first_freshness)
            .unwrap()
            .expect("eligible read cache key");
        let second = decision
            .semantic_read_cache_key(&request.args, &second_freshness)
            .unwrap()
            .expect("eligible read cache key");

        assert_eq!(first.policy_decision_id, original_decision_id);
        assert_eq!(second.policy_decision_id, original_decision_id);
        assert_ne!(first.freshness_context_id, second.freshness_context_id);
        assert_ne!(first.key_id, second.key_id);

        let restored =
            ToolInvocationDecisionSnapshot::from_durable(&decision.durable().unwrap()).unwrap();
        let mut current = provider_request(
            "descriptor-v1",
            ResolvedSemanticCacheBaseline::FreshnessBound,
        );
        current.policy.semantic_read_freshness =
            Some(astra_turn_types::SemanticReadFreshnessResolution::Available(second_freshness));
        restored.apply_to_request(&mut current).unwrap();
        assert!(
            current.policy.semantic_read_freshness.is_none(),
            "restoring execution authority must not restore stale freshness evidence"
        );
        assert_eq!(restored.decision_id().unwrap(), original_decision_id);
    }

    #[test]
    fn stale_or_ineligible_freshness_inputs_fail_closed() {
        let registry = astra_runtime_env::ToolRegistry::builtins();
        let mut built_in = request();
        built_in.policy.semantic_read_freshness =
            Some(astra_turn_types::SemanticReadFreshnessResolution::Available(freshness("rev-1")));
        assert!(matches!(
            ToolInvocationDecisionSnapshot::resolve(
                &built_in,
                ToolExecutionRouteKind::ServerLocal,
                &registry,
            ),
            Err(ToolInvocationDecisionError::UnexpectedSemanticReadFreshness)
        ));

        let mut request =
            provider_request("descriptor-v1", ResolvedSemanticCacheBaseline::Disabled);
        request.policy.semantic_read_freshness =
            Some(astra_turn_types::SemanticReadFreshnessResolution::Available(freshness("rev-1")));
        assert!(matches!(
            ToolInvocationDecisionSnapshot::resolve(
                &request,
                ToolExecutionRouteKind::RequestScopedMcp,
                &registry,
            ),
            Err(ToolInvocationDecisionError::UnexpectedSemanticReadFreshness)
        ));

        let mut invalid = provider_request(
            "descriptor-v1",
            ResolvedSemanticCacheBaseline::FreshnessBound,
        );
        invalid.policy.resolved_provider_policy = Some(provider_policy(
            "descriptor-v1",
            ResolvedToolEffect::Mutating,
            ResolvedToolIdempotency::NonIdempotent,
            ResolvedSemanticCacheBaseline::FreshnessBound,
        ));
        assert!(matches!(
            ToolInvocationDecisionSnapshot::resolve(
                &invalid,
                ToolExecutionRouteKind::RequestScopedMcp,
                &registry,
            ),
            Err(ToolInvocationDecisionError::InvalidSemanticReadCachePolicy)
        ));
    }

    #[test]
    fn obsolete_decision_contract_is_rejected_as_an_explicit_upgrade_boundary() {
        let legacy = ToolInvocationDecision::from_snapshot(json!({
            "contract_version": "tool-dispatch-decision-v3",
            "legacy": true,
        }))
        .unwrap();

        assert!(matches!(
            ToolInvocationDecisionSnapshot::from_durable(&legacy),
            Err(ToolInvocationDecisionError::UnsupportedContractVersion(version))
                if version == "tool-dispatch-decision-v3"
        ));
    }

    #[test]
    fn admission_or_route_changes_invalidate_decision_without_order_noise() {
        let registry = astra_runtime_env::ToolRegistry::builtins();
        let mut request = request();
        request.policy.allowed_tools = vec!["write_file".into(), "read_file".into()];
        let original = ToolInvocationDecisionSnapshot::resolve(
            &request,
            ToolExecutionRouteKind::ServerLocal,
            &registry,
        )
        .unwrap();

        request.policy.allowed_tools.reverse();
        request.workspace.display_name = "Renamed workspace".to_string();
        request.executor.display_name = "Renamed executor".to_string();
        request.policy.permission_grant.as_mut().unwrap().reason =
            Some("wording changed without changing authority".to_string());
        let reordered = ToolInvocationDecisionSnapshot::resolve(
            &request,
            ToolExecutionRouteKind::ServerLocal,
            &registry,
        )
        .unwrap();
        assert_eq!(
            original.decision_id().unwrap(),
            reordered.decision_id().unwrap()
        );

        request
            .policy
            .admission_snapshot
            .as_mut()
            .unwrap()
            .selected_provider_allowed_tools = Some(BTreeSet::from(["read_file".to_string()]));
        let changed = ToolInvocationDecisionSnapshot::resolve(
            &request,
            ToolExecutionRouteKind::ServerLocal,
            &registry,
        )
        .unwrap();
        assert_ne!(
            original.decision_id().unwrap(),
            changed.decision_id().unwrap()
        );

        let rerouted = ToolInvocationDecisionSnapshot::resolve(
            &request,
            ToolExecutionRouteKind::ServerRuntime,
            &registry,
        )
        .unwrap();
        assert_ne!(
            changed.decision_id().unwrap(),
            rerouted.decision_id().unwrap()
        );
    }

    #[test]
    fn missing_contract_or_admission_fails_loudly() {
        let registry = astra_runtime_env::ToolRegistry::builtins();
        let mut request = request();
        request.policy.admission_snapshot = None;
        assert!(matches!(
            ToolInvocationDecisionSnapshot::resolve(
                &request,
                ToolExecutionRouteKind::ServerLocal,
                &registry
            ),
            Err(ToolInvocationDecisionError::MissingAdmissionSnapshot)
        ));

        request.policy.admission_snapshot = Some(Default::default());
        request.tool_name = "provider_without_descriptor".to_string();
        assert!(matches!(
            ToolInvocationDecisionSnapshot::resolve(
                &request,
                ToolExecutionRouteKind::RequestScopedMcp,
                &registry
            ),
            Err(ToolInvocationDecisionError::MissingToolContract { .. })
        ));
    }

    #[test]
    fn durable_round_trip_restores_frozen_operational_fields() {
        let registry = astra_runtime_env::ToolRegistry::builtins();
        let mut request = request();
        request.workspace.cwd = Some("/original".to_string());
        request.policy.max_output_bytes = Some(4096);
        request.policy.work_attribution =
            astra_services::runs::WorkInvocationAttribution::Attempt {
                producer_run_id: request.run_id.clone(),
                binding: astra_services::runs::WorkRuntimeBindingRequest {
                    work_id: "work".into(),
                    branch_id: "branch".into(),
                    item: Some(astra_services::runs::WorkItemRuntimeBindingRequest {
                        item_id: "item".into(),
                        item_revision: 1,
                        attempt_id: "original-attempt".into(),
                    }),
                },
            };

        request.runtime_process_authorization = Some(std::sync::Arc::new(
            astra_services::runs::RuntimeProcessAuthorizationContext {
                authorization: "Bearer request-scoped".to_string(),
            },
        ));
        request.runtime_process_authorization_required = true;
        request.runtime_edge_dispatch_authorization = Some(std::sync::Arc::new(
            astra_services::runs::RuntimeEdgeDispatchAuthorizationContext {
                endpoint_url: "https://moi.example/runtime-executors/authorize".to_string(),
                authorization: "Bearer edge-secret-must-not-persist".to_string(),
                task_id: "task-1".to_string(),
                executor_id: "edge-1".to_string(),
            },
        ));
        request.runtime_edge_dispatch_authorization_required = true;
        let original = ToolInvocationDecisionSnapshot::resolve(
            &request,
            ToolExecutionRouteKind::ServerLocal,
            &registry,
        )
        .unwrap();
        let durable = original.durable().unwrap();
        let durable_json = durable.snapshot.to_string();
        assert!(!durable_json.contains("edge-secret-must-not-persist"));

        request.workspace.cwd = Some("/changed".to_string());
        request.workspace.authority = WorkspaceAuthority::None;
        request.executor.status = astra_runtime_env::ExecutorStatus::Offline;
        request.policy.max_output_bytes = Some(1);
        request.policy.work_attribution = astra_services::runs::WorkInvocationAttribution::Unknown;
        request.runtime_process_authorization = None;
        request.runtime_process_authorization_required = false;
        request.runtime_edge_dispatch_authorization = None;
        request.runtime_edge_dispatch_authorization_required = false;
        request.policy.admission_snapshot = Some(Default::default());
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        request.policy.admission_deadline = Some(deadline);
        request.policy.execution_deadline_unix_ms = Some(4_102_444_800_000);
        let restored = ToolInvocationDecisionSnapshot::from_durable(&durable).unwrap();
        restored.apply_to_request(&mut request).unwrap();

        assert_eq!(request.workspace.cwd.as_deref(), Some("/original"));
        assert_eq!(request.workspace.authority, WorkspaceAuthority::ReadWrite);
        assert_eq!(
            request.executor.status,
            astra_runtime_env::ExecutorStatus::Online
        );
        assert_eq!(request.policy.max_output_bytes, Some(4096));
        assert_eq!(request.policy.admission_deadline, Some(deadline));
        assert_eq!(
            request.policy.execution_deadline_unix_ms,
            Some(4_102_444_800_000)
        );
        assert_eq!(request.policy.work_attribution, original.work_attribution);
        let mut missing_scope = durable.clone();
        missing_scope
            .snapshot
            .as_object_mut()
            .unwrap()
            .remove("work_attribution");
        assert!(ToolInvocationDecisionSnapshot::from_durable(&missing_scope).is_err());
        let mut foreign_request = request.clone();
        foreign_request.run_id = "another-run".into();
        assert!(restored.apply_to_request(&mut foreign_request).is_err());
        for invalid in [
            serde_json::json!({"state":"attempt","producer_run_id":"","binding":{"work_id":"work","branch_id":"branch","item":{"item_id":"item","item_revision":1,"attempt_id":"attempt"}}}),
            serde_json::json!({"state":"attempt","producer_run_id":request.run_id,"binding":{"work_id":"work","branch_id":"branch"}}),
            serde_json::json!({"state":"attempt","producer_run_id":request.run_id,"binding":{"work_id":"work","branch_id":"branch","item":{"item_id":"item","item_revision":0,"attempt_id":"attempt"}}}),
        ] {
            let mut invalid_snapshot = durable.clone();
            invalid_snapshot.snapshot["work_attribution"] = invalid;
            assert!(ToolInvocationDecisionSnapshot::from_durable(&invalid_snapshot).is_err());
        }

        assert!(request.runtime_process_authorization.is_none());
        assert!(request.runtime_process_authorization_required);
        assert!(request.runtime_edge_dispatch_authorization.is_none());
        assert!(request.runtime_edge_dispatch_authorization_required);
        assert_eq!(restored.route, ToolExecutionRouteKind::ServerLocal);
        assert_eq!(restored, original);
    }
}
