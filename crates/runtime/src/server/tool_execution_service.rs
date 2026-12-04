use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use serde_json::Map;
use tokio::sync::RwLock;
use tokio_util::sync::CancellationToken;
use tracing::Instrument;

use super::runtime_tool_executor::ConcurrentToolDispatch;
use super::tool_admission::{
    ToolAdmissionContext, ToolHiddenReason, resolve_tool_admission_for_binding_with_context,
};
use super::tool_edge_transport::{edge_admission_rejected_result, execute_edge_bound};
use super::tool_execution_binding::{
    ExecutionBindingSnapshot, ExecutorBinding, ExecutorBindingKind, ExecutorStatus,
    ToolExecutionRequest, ToolTransportKind, WorkspaceAuthority, WorkspaceBinding,
    WorkspaceBindingKind,
};
use super::tool_local_transport::{
    ServerLocalToolTransport, ToolTransportResult, execute_local_transport,
};
use super::tool_route_boundary::{ToolRouteBoundary, route_binding_event_fields};
use super::tool_route_selection::ToolExecutionRouteKind;
use super::tool_route_selection::routing_decision_for_binding;
use super::tool_transport_errors::{
    capability_denied_result, selected_offer_route_mismatch_result,
    transport_adapter_unavailable_result, unsupported_workspace_executor_result,
};
use super::tool_transport_metadata::{
    cancelled_runtime_tool_result, cancelled_runtime_tool_result_for_binding,
};

pub(crate) const SERVER_OPTIONAL_TOOL_PROVIDER_ID: &str = "server-builtin";

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum OptionalToolProviderKind {
    Server,
    Edge,
}

impl OptionalToolProviderKind {
    pub(crate) fn as_str(&self) -> &'static str {
        match self {
            Self::Server => "server",
            Self::Edge => "edge",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct OptionalToolProvider {
    pub provider_id: String,
    pub kind: OptionalToolProviderKind,
    pub display_name: String,
}

struct OfferPolicySnapshot {
    disabled_tool_offers: HashSet<String>,
    provider_allowed_tools: HashMap<String, HashSet<String>>,
}

/// Builder for constructing a fully-configured [`ToolExecutionService`].
///
/// Eliminates semi-constructed state by requiring all dependencies to be
/// set before building the final service.
#[derive(Clone)]
pub struct ToolExecutionServiceBuilder {
    edge_connection_pool: Option<astra_server_types::edge_connection_pool::EdgeConnectionPool>,
    edge_dispatch_service: Option<Arc<dyn astra_services::multi_agent::EdgeDispatchService>>,
    edge_registry_service: Option<Arc<dyn astra_services::multi_agent::EdgeRegistryService>>,
    tool_registry: astra_runtime_env::ToolRegistry,
    provider_capabilities: Arc<HashMap<String, HashSet<String>>>,
    disabled_tool_offers: Arc<RwLock<HashSet<String>>>,
    provider_allowed_tools: Arc<RwLock<HashMap<String, HashSet<String>>>>,
}

impl Default for ToolExecutionServiceBuilder {
    fn default() -> Self {
        Self {
            edge_connection_pool: None,
            edge_dispatch_service: None,
            edge_registry_service: None,
            tool_registry: astra_runtime_env::ToolRegistry::builtins(),
            provider_capabilities: Arc::new(HashMap::new()),
            disabled_tool_offers: Arc::new(RwLock::new(HashSet::new())),
            provider_allowed_tools: Arc::new(RwLock::new(HashMap::new())),
        }
    }
}

impl ToolExecutionServiceBuilder {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn edge_connection_pool(
        mut self,
        pool: astra_server_types::edge_connection_pool::EdgeConnectionPool,
    ) -> Self {
        self.edge_connection_pool = Some(pool);
        self
    }

    pub fn edge_dispatch_service(
        mut self,
        svc: Arc<dyn astra_services::multi_agent::EdgeDispatchService>,
    ) -> Self {
        self.edge_dispatch_service = Some(svc);
        self
    }

    pub fn edge_registry_service(
        mut self,
        svc: Arc<dyn astra_services::multi_agent::EdgeRegistryService>,
    ) -> Self {
        self.edge_registry_service = Some(svc);
        self
    }

    pub fn tool_registry(mut self, registry: astra_runtime_env::ToolRegistry) -> Self {
        self.tool_registry = registry;
        self
    }

    pub fn initial_disabled_tool_offers(mut self, tools: &[String]) -> Self {
        let mut set = HashSet::new();
        for t in tools {
            validate_tool_offer_id(t).unwrap_or_else(|message| {
                panic!("invalid deployment disabled_tool_offers: {message}")
            });
            set.insert(t.clone());
        }
        self.disabled_tool_offers = Arc::new(RwLock::new(set));
        self
    }

    pub fn initial_provider_capabilities(
        mut self,
        capabilities: HashMap<String, HashSet<String>>,
    ) -> Self {
        self.provider_capabilities = Arc::new(capabilities);
        self
    }

    pub fn initial_provider_allowed_tools(
        mut self,
        tools: HashMap<String, HashSet<String>>,
    ) -> Self {
        validate_provider_allowed_tools(&tools).unwrap_or_else(|message| {
            panic!("invalid deployment provider_allowed_tools: {message}")
        });
        self.provider_allowed_tools = Arc::new(RwLock::new(tools));
        self
    }

    /// Build the final [`ToolExecutionService`] with all configured dependencies.
    pub fn build(self) -> ToolExecutionService {
        ToolExecutionService {
            edge_connection_pool: self.edge_connection_pool,
            edge_dispatch_service: self.edge_dispatch_service,
            edge_registry_service: self.edge_registry_service,
            tool_registry: self.tool_registry,
            provider_capabilities: self.provider_capabilities,
            disabled_tool_offers: self.disabled_tool_offers,
            provider_allowed_tools: self.provider_allowed_tools,
        }
    }
}

#[derive(Clone)]
pub struct ToolExecutionService {
    edge_connection_pool: Option<astra_server_types::edge_connection_pool::EdgeConnectionPool>,
    edge_dispatch_service: Option<Arc<dyn astra_services::multi_agent::EdgeDispatchService>>,
    edge_registry_service: Option<Arc<dyn astra_services::multi_agent::EdgeRegistryService>>,
    tool_registry: astra_runtime_env::ToolRegistry,
    /// Deployment-declared provider capacity. This is distinct from the user
    /// selecting an optional tool and from administrator offer policy.
    provider_capabilities: Arc<HashMap<String, HashSet<String>>>,
    /// Runtime-disabled tool offers (admin API/config). Checked before dispatch.
    disabled_tool_offers: Arc<RwLock<HashSet<String>>>,
    /// Optional exact allowlist per provider id. Missing provider id means
    /// unrestricted; present provider id means only listed canonical tools.
    provider_allowed_tools: Arc<RwLock<HashMap<String, HashSet<String>>>>,
}

impl ToolExecutionService {
    pub(crate) fn provider_runner_registration(
        &self,
        executor_id: &str,
        provider: &astra_turn_types::ProviderRunOwner,
    ) -> Option<(
        String,
        astra_server_types::edge_connection_pool::EdgeConnectionInfo,
    )> {
        self.edge_connection_pool
            .as_ref()?
            .find_provider_edge(executor_id, provider)
    }
    pub fn builder() -> ToolExecutionServiceBuilder {
        ToolExecutionServiceBuilder::default()
    }

    #[cfg(test)]
    pub(crate) fn new_for_test() -> Self {
        Self::builder().build()
    }

    /// Create a default instance (for testing)
    #[cfg(test)]
    pub fn new() -> Self {
        Self::builder().build()
    }
}

/// Validate the existing canonical Edge result format at every durable reader.
pub(crate) fn edge_completion_reference(
    identity: &astra_services::multi_agent::EdgeDispatchIdentity,
    result: &astra_thin_client::ToolResultRequest,
) -> Result<astra_turn_types::task_resolution::ToolExecutionEvidenceRef, String> {
    // Called only after durable acceptance or canonical durable read. Never
    // attach this reference to a merely process-local callback.
    let identity = astra_turn_types::ToolInvocationIdentity::new(
        &identity.user_id,
        &identity.session_id,
        &identity.run_id,
        &identity.turn_chain_id,
        &identity.request_id,
    )
    .map_err(|error| error.to_string())?;
    Ok(
        astra_turn_types::task_resolution::ToolExecutionEvidenceRef::EdgeDispatch(
            astra_turn_types::task_resolution::EdgeDispatchCompletionRef {
                identity,
                edge_agent_id: result.edge_agent_id.clone(),
                result_hash: result.result_hash.clone(),
            },
        ),
    )
}

/// Validate the existing canonical Edge result format at every durable reader.
pub(crate) fn canonical_edge_completion(
    identity: &astra_services::multi_agent::EdgeDispatchIdentity,
    expected_edge_agent_id: &str,
    result_json: &str,
) -> Result<astra_thin_client::ToolResultRequest, String> {
    let result = serde_json::from_str::<astra_thin_client::ToolResultRequest>(result_json)
        .map_err(|error| format!("invalid ToolResultRequest JSON: {error}"))?;
    if !identity.is_complete()
        || expected_edge_agent_id.trim().is_empty()
        || result.session_id != identity.session_id
        || result.run_id != identity.run_id
        || result.turn_chain_id != identity.turn_chain_id
        || result.request_id != identity.request_id
    {
        return Err("durable tool result identity does not match its dispatch".into());
    }
    if result.edge_agent_id != expected_edge_agent_id {
        return Err("durable tool result executor custody does not match its dispatch".into());
    }
    astra_thin_client::tool_result_status_is_error(&result.status)
        .ok_or("durable tool result status is not canonical")?;
    let expected_hash = astra_thin_client::ToolResultRequest::compute_result_hash(
        astra_thin_client::ToolResultHashParts {
            session_id: &result.session_id,
            run_id: &result.run_id,
            turn_chain_id: &result.turn_chain_id,
            request_id: &result.request_id,
            edge_agent_id: &result.edge_agent_id,
            status: &result.status,
            output: &result.output,
            duration_ms: result.duration_ms,
            tool_result_fields: result.tool_result_fields.as_ref(),
        },
    );
    if result.result_hash != expected_hash {
        return Err("durable tool result hash does not match its payload".into());
    }
    Ok(result)
}

#[cfg(test)]
impl Default for ToolExecutionService {
    fn default() -> Self {
        Self::new()
    }
}

impl ToolExecutionService {
    pub async fn disable_tool_offer(&self, offer_id: &str) -> Result<bool, String> {
        validate_tool_offer_id(offer_id)?;
        Ok(self
            .disabled_tool_offers
            .write()
            .await
            .insert(offer_id.to_string()))
    }

    /// Enable a previously disabled tool offer at runtime (returns true if it was disabled).
    pub async fn enable_tool_offer(&self, offer_id: &str) -> Result<bool, String> {
        validate_tool_offer_id(offer_id)?;
        Ok(self.disabled_tool_offers.write().await.remove(offer_id))
    }

    /// List currently disabled tool offers.
    pub async fn disabled_tool_offers(&self) -> Vec<String> {
        let mut offers = self
            .disabled_tool_offers
            .read()
            .await
            .iter()
            .cloned()
            .collect::<Vec<_>>();
        offers.sort();
        offers
    }

    pub fn disabled_tool_offers_handle(&self) -> Arc<RwLock<HashSet<String>>> {
        Arc::clone(&self.disabled_tool_offers)
    }

    pub fn provider_allowed_tools_handle(&self) -> Arc<RwLock<HashMap<String, HashSet<String>>>> {
        Arc::clone(&self.provider_allowed_tools)
    }

    pub fn provider_capabilities_handle(&self) -> Arc<HashMap<String, HashSet<String>>> {
        Arc::clone(&self.provider_capabilities)
    }

    pub(crate) async fn invocation_admission_snapshot(
        &self,
        request: &ToolExecutionRequest,
    ) -> super::tool_execution_binding::ToolExecutionAdmissionSnapshot {
        let selected_offer_disabled = if let Some(offer) = request.selected_offer.as_ref() {
            self.disabled_tool_offers
                .read()
                .await
                .contains(&offer.offer_id)
        } else {
            false
        };
        let selected_provider_allowed_tools = if let Some(offer) = request.selected_offer.as_ref() {
            self.provider_allowed_tools
                .read()
                .await
                .get(&offer.provider_id)
                .map(|tools| tools.iter().cloned().collect())
        } else {
            None
        };
        super::tool_execution_binding::ToolExecutionAdmissionSnapshot {
            selected_offer_disabled,
            selected_provider_allowed_tools,
        }
    }

    pub(crate) fn tool_admission_context_snapshot(&self) -> ToolAdmissionContext {
        let disabled_tool_offers = self.disabled_tool_offers.try_read().ok();
        let provider_allowed_tools = self.provider_allowed_tools.try_read().ok();
        ToolAdmissionContext {
            provider_capabilities: self.provider_capabilities.as_ref().clone(),
            policy_snapshot_available: disabled_tool_offers.is_some()
                && provider_allowed_tools.is_some(),
            disabled_tool_offers: disabled_tool_offers
                .map(|guard| guard.clone())
                .unwrap_or_default(),
            provider_allowed_tools: provider_allowed_tools
                .map(|guard| guard.clone())
                .unwrap_or_default(),
            ..ToolAdmissionContext::default()
        }
    }

    /// Check whether a tool is currently disabled.
    #[cfg(test)]
    pub(crate) async fn is_tool_offer_disabled(&self, name: &str) -> bool {
        self.disabled_tool_offers.read().await.contains(name)
    }

    pub fn tool_registry(&self) -> &astra_runtime_env::ToolRegistry {
        &self.tool_registry
    }

    /// Resolve the currently usable providers for every product-optional
    /// tool. Deployment capacity, live Edge advertisements, and administrator
    /// offer policy meet here so UI discovery and submit-time validation use
    /// the same facts as execution admission.
    pub(crate) async fn optional_tool_providers_for_user(
        &self,
        user_id: &str,
    ) -> BTreeMap<String, Vec<OptionalToolProvider>> {
        let policy_snapshot = self.snapshot_offer_policy().await;
        let mut providers_by_tool = self.collect_optional_tool_candidates();
        self.collect_server_providers(&mut providers_by_tool, &policy_snapshot);
        self.collect_edge_providers(&mut providers_by_tool, user_id, &policy_snapshot);
        providers_by_tool
            .into_iter()
            .map(|(name, providers)| (name, providers.into_iter().collect()))
            .collect()
    }

    async fn snapshot_offer_policy(&self) -> OfferPolicySnapshot {
        OfferPolicySnapshot {
            disabled_tool_offers: self.disabled_tool_offers.read().await.clone(),
            provider_allowed_tools: self.provider_allowed_tools.read().await.clone(),
        }
    }

    fn collect_optional_tool_candidates(&self) -> BTreeMap<String, BTreeSet<OptionalToolProvider>> {
        self.tool_registry
            .iter()
            .filter(|spec| spec.requires_explicit_user_enablement())
            .map(|spec| (spec.name.clone(), BTreeSet::new()))
            .collect()
    }

    fn collect_server_providers(
        &self,
        providers_by_tool: &mut BTreeMap<String, BTreeSet<OptionalToolProvider>>,
        policy: &OfferPolicySnapshot,
    ) {
        let server_capabilities = self
            .provider_capabilities
            .get(SERVER_OPTIONAL_TOOL_PROVIDER_ID);
        let has_public_network = server_capabilities
            .is_some_and(|caps| caps.contains(astra_core::PROVIDER_CAPABILITY_PUBLIC_NETWORK));
        if !has_public_network {
            return;
        }
        let has_credential_broker = server_capabilities
            .is_some_and(|caps| caps.contains(astra_core::PROVIDER_CAPABILITY_CREDENTIAL_BROKER));
        for (tool_name, providers) in providers_by_tool {
            let requirements_satisfied = self
                .tool_registry
                .get(tool_name)
                .is_some_and(|spec| !spec.required.credentials || has_credential_broker);
            if requirements_satisfied
                && provider_offer_is_enabled(
                    &policy.disabled_tool_offers,
                    &policy.provider_allowed_tools,
                    SERVER_OPTIONAL_TOOL_PROVIDER_ID,
                    tool_name,
                )
            {
                providers.insert(OptionalToolProvider {
                    provider_id: SERVER_OPTIONAL_TOOL_PROVIDER_ID.to_string(),
                    kind: OptionalToolProviderKind::Server,
                    display_name: "Server".to_string(),
                });
            }
        }
    }

    fn collect_edge_providers(
        &self,
        providers_by_tool: &mut BTreeMap<String, BTreeSet<OptionalToolProvider>>,
        user_id: &str,
        policy: &OfferPolicySnapshot,
    ) {
        let Some(pool) = self.edge_connection_pool.as_ref() else {
            return;
        };
        for edge in pool.get_all_user_edges(user_id) {
            let advertised_tools = edge
                .capabilities
                .and_then(|value| {
                    serde_json::from_value::<astra_runtime_env::RuntimeEnvironmentAdvertisement>(
                        value,
                    )
                    .ok()
                })
                .map(|advertisement| {
                    advertisement
                        .binding
                        .tool_surface
                        .tool_names
                        .into_iter()
                        .collect::<BTreeSet<_>>()
                })
                .unwrap_or_default();
            for (tool_name, providers) in &mut *providers_by_tool {
                if advertised_tools.contains(tool_name)
                    && provider_offer_is_enabled(
                        &policy.disabled_tool_offers,
                        &policy.provider_allowed_tools,
                        &edge.edge_agent_id,
                        tool_name,
                    )
                {
                    providers.insert(OptionalToolProvider {
                        provider_id: edge.edge_agent_id.clone(),
                        kind: OptionalToolProviderKind::Edge,
                        display_name: edge
                            .hostname
                            .clone()
                            .unwrap_or_else(|| edge.edge_agent_id.clone()),
                    });
                }
            }
        }
    }

    pub(crate) async fn unavailable_optional_tools_for_binding(
        &self,
        user_id: &str,
        enabled_tools: &HashSet<String>,
        binding: Option<&ExecutionBindingSnapshot>,
    ) -> Vec<String> {
        let providers = self.optional_tool_providers_for_user(user_id).await;
        let selected_edge = binding
            .filter(|snapshot| snapshot.executor.kind == ExecutorBindingKind::EdgeAgent)
            .map(|snapshot| snapshot.executor.executor_id.as_str());
        let mut unavailable = enabled_tools
            .iter()
            .filter(|tool_name| {
                !providers.get(tool_name.as_str()).is_some_and(|candidates| {
                    candidates.iter().any(|candidate| match selected_edge {
                        Some(edge_id) => {
                            candidate.kind == OptionalToolProviderKind::Edge
                                && candidate.provider_id == edge_id
                        }
                        None => {
                            candidate.kind == OptionalToolProviderKind::Server
                                && candidate.provider_id == SERVER_OPTIONAL_TOOL_PROVIDER_ID
                        }
                    })
                })
            })
            .cloned()
            .collect::<Vec<_>>();
        unavailable.sort();
        unavailable
    }

    #[cfg(test)]
    pub(crate) fn route_boundary(&self, request: ToolExecutionRequest) -> ToolRouteBoundary {
        let route = self.routing_decision(&request);
        ToolRouteBoundary::new(request, route)
    }

    /// Route a tool request to its execution kind.
    ///
    /// Primary resolution goes through the runtime tool registry: tool class
    /// declares the owner, then the current binding selects the transport.
    pub fn routing_decision(&self, request: &ToolExecutionRequest) -> ToolExecutionRouteKind {
        if let Some(offer) = request.selected_offer.as_ref()
            && !matches!(offer.route, ToolExecutionRouteKind::Unsupported)
        {
            return offer.route;
        }
        routing_decision_for_binding(
            &request.tool_name,
            request.workspace.kind,
            request.executor.transport,
            &self.tool_registry,
        )
    }

    /// Resolve only the registered builtin implementation selected by the
    /// canonical provider binding. Names, caller effect fields, and a local-
    /// looking route cannot turn a provider or Runner call into an observation.
    fn selected_builtin_spec<'a>(
        &'a self,
        request: &ToolExecutionRequest,
    ) -> Option<&'a astra_runtime_env::ToolSpec> {
        use std::sync::LazyLock;
        static BUILTINS: LazyLock<astra_runtime_env::ToolRegistry> =
            LazyLock::new(astra_runtime_env::ToolRegistry::builtins);
        if request.policy.resolved_provider_policy.is_some()
            || request.policy.delegation_model_admission.is_some()
            || request.runtime_process_authorization_required
            || request.runtime_process_authorization.is_some()
            || request.runtime_edge_dispatch_authorization_required
            || request.runtime_edge_dispatch_authorization.is_some()
        {
            return None;
        }
        let route = self.routing_decision(request);
        let provider_id = match route {
            ToolExecutionRouteKind::ServerControlPlane => "server-control-plane".to_owned(),
            ToolExecutionRouteKind::ServerLocal | ToolExecutionRouteKind::ServerRuntime => {
                super::tool_execution_binding::runtime_execution_provider_id_for_executor(
                    &request.executor,
                )
            }
            _ => return None,
        };
        let selected = request.selected_offer.as_ref()?;
        if selected.provider_id != provider_id || selected.route != route {
            return None;
        }
        let spec = self.tool_registry.get(&request.tool_name)?;
        (BUILTINS.get(&request.tool_name) == Some(spec)).then_some(spec)
    }

    pub(crate) fn builtin_agent_invocation_semantics(
        &self,
        request: &ToolExecutionRequest,
    ) -> Result<Option<astra_turn_types::agent_tool_contract::AgentInvocationSemantics>, String>
    {
        let Some(spec) = self.selected_builtin_spec(request) else {
            return Ok(None);
        };
        if self.routing_decision(request) != ToolExecutionRouteKind::ServerControlPlane
            || spec.required != astra_runtime_env::ToolRequirements::control_plane()
            || !spec.is_read_only_execution_capability()
        {
            return Ok(None);
        }
        astra_turn_types::agent_tool_contract::agent_invocation_semantics(
            &request.tool_name,
            &request.args,
        )
    }

    pub(crate) fn is_run_observation(
        &self,
        request: &ToolExecutionRequest,
    ) -> Result<bool, astra_tools::ToolResult> {
        let Some(spec) = self.selected_builtin_spec(request) else {
            return Ok(false);
        };
        let semantics = self.builtin_agent_invocation_semantics(request);
        if spec.is_run_observation() || !matches!(semantics, Ok(None)) {
            // Reuse the execution schema owner and its structured recovery
            // evidence before granting the observation exemption. Invalid
            // builtin calls create neither invocation custody nor effects.
            astra_tools::schemas::validate_tool_arguments(&request.tool_name, &request.args)
                .map_err(|error| error.into_tool_result())?;
        }
        // The schema and action parser share the canonical action contract.
        // A disagreement remains governed; it can never grant an exemption.
        Ok(semantics.ok().flatten().map_or_else(
            || spec.is_run_observation(),
            |semantics| semantics.run_observation,
        ))
    }

    pub(crate) fn cancelled_before_route_result(
        &self,
        request: &ToolExecutionRequest,
    ) -> astra_tools::ToolResult {
        let binding = request.runtime_environment_binding(&self.tool_registry);
        let route = self.routing_decision(request);
        match route {
            ToolExecutionRouteKind::ServerLocal
            | ToolExecutionRouteKind::ServerControlPlane
            | ToolExecutionRouteKind::ServerRuntime
            | ToolExecutionRouteKind::RequestScopedMcp => {
                let (result_workspace, result_executor, result_transport) =
                    local_result_binding(route, request);
                cancelled_runtime_tool_result_for_binding(
                    &result_workspace,
                    &result_executor,
                    &request.tool_name,
                    &binding,
                    result_transport,
                )
            }
            ToolExecutionRouteKind::GatewayRelay => {
                cancelled_runtime_tool_result(request, &binding, ToolTransportKind::GatewayRelay)
            }
            ToolExecutionRouteKind::SandboxResidentAgent => cancelled_runtime_tool_result(
                request,
                &binding,
                ToolTransportKind::SandboxResidentAgent,
            ),
            ToolExecutionRouteKind::EdgeBound | ToolExecutionRouteKind::Unsupported => {
                cancelled_runtime_tool_result(request, &binding, request.executor.transport)
            }
        }
    }

    pub async fn execute<L>(
        &self,
        request: ToolExecutionRequest,
        local_transport: &L,
    ) -> astra_tools::ToolResult
    where
        L: ServerLocalToolTransport + ?Sized,
    {
        self.execute_with_cancel(request, local_transport, None)
            .await
    }

    pub async fn execute_with_cancel<L>(
        &self,
        request: ToolExecutionRequest,
        local_transport: &L,
        cancel_token: Option<Arc<CancellationToken>>,
    ) -> astra_tools::ToolResult
    where
        L: ServerLocalToolTransport + ?Sized,
    {
        let route = self.routing_decision(&request);
        let span = astra_logging::trace_context::tool_span(
            &request.tool_name,
            Some(&request.tool_call_id),
            route.as_str(),
        );
        crate::server::run_trace::parent_to_active_run(&span);
        let result = self
            .execute_with_route_and_cancel(request, route, local_transport, cancel_token, None)
            .instrument(span.clone())
            .await;
        if result.is_error {
            astra_logging::trace_context::mark_error(
                &span,
                Self::exported_tool_error_code(&result),
            );
        }
        result
    }

    pub(crate) async fn execute_boundary_with_cancel<L, R>(
        &self,
        boundary: &ToolRouteBoundary,
        local_transport: &L,
        cancel_token: Option<Arc<CancellationToken>>,
        batch: Option<&mut ConcurrentToolDispatch>,
    ) -> R
    where
        L: ServerLocalToolTransport<R> + ?Sized,
        R: ToolTransportResult,
    {
        let span = astra_logging::trace_context::tool_span(
            boundary.tool_name(),
            boundary.tool_call_id(),
            boundary.route_kind().as_str(),
        );
        crate::server::run_trace::parent_to_active_run(&span);
        let mut result = self
            .execute_with_route_and_cancel(
                boundary.request().clone(),
                boundary.route_kind(),
                local_transport,
                cancel_token,
                batch,
            )
            .instrument(span.clone())
            .await;
        if result.result_mut().is_error {
            astra_logging::trace_context::mark_error(
                &span,
                Self::exported_tool_error_code(result.result_mut()),
            );
        }
        result
    }

    fn exported_tool_error_code(result: &astra_tools::ToolResult) -> &'static str {
        result
            .metadata
            .as_ref()
            .and_then(|metadata| metadata.get("error_kind"))
            .and_then(serde_json::Value::as_str)
            .and_then(astra_core::ErrorKind::parse_tag)
            .map(astra_core::ErrorKind::as_str)
            .unwrap_or("unknown")
    }

    async fn execute_with_route_and_cancel<L, R>(
        &self,
        request: ToolExecutionRequest,
        route: ToolExecutionRouteKind,
        local_transport: &L,
        cancel_token: Option<Arc<CancellationToken>>,
        batch: Option<&mut ConcurrentToolDispatch>,
    ) -> R
    where
        L: ServerLocalToolTransport<R> + ?Sized,
        R: ToolTransportResult,
    {
        let transport_request = request.with_transport_arguments();
        if transport_request.runtime_process_authorization_required
            && (!matches!(route, ToolExecutionRouteKind::EdgeBound)
                || transport_request.runtime_process_authorization.is_none())
        {
            let binding = transport_request.runtime_environment_binding(&self.tool_registry);
            let reason = if transport_request.runtime_process_authorization.is_none() {
                "runtime process authorization context is unavailable"
            } else {
                "runtime process authorization requires an edge-bound execution route"
            };
            return edge_admission_rejected_result(
                &transport_request,
                &binding,
                "process-authorization",
                reason,
            )
            .into();
        }
        if transport_request.runtime_edge_dispatch_authorization_required
            && (!matches!(route, ToolExecutionRouteKind::EdgeBound)
                || transport_request
                    .runtime_edge_dispatch_authorization
                    .is_none())
        {
            let binding = transport_request.runtime_environment_binding(&self.tool_registry);
            let reason = if transport_request
                .runtime_edge_dispatch_authorization
                .is_none()
            {
                "provider executor authorization context is unavailable"
            } else {
                "provider executor authorization requires an edge-bound execution route"
            };
            return edge_admission_rejected_result(
                &transport_request,
                &binding,
                "edge-authorization",
                reason,
            )
            .into();
        }
        if matches!(route, ToolExecutionRouteKind::Unsupported)
            && !matches!(
                transport_request.workspace.kind,
                WorkspaceBindingKind::None | WorkspaceBindingKind::Unknown
            )
        {
            let binding = transport_request.runtime_environment_binding(&self.tool_registry);
            return unsupported_workspace_executor_result(&transport_request, &binding).into();
        }
        let binding = match self.authorize_tool_request(&transport_request) {
            Ok(binding) => binding,
            Err(ref err) => {
                return capability_denied_result(&transport_request, &err.0, err.1.clone()).into();
            }
        };
        if selected_offer_route_mismatch(&transport_request, route) {
            return selected_offer_route_mismatch_result(&transport_request, &binding, route)
                .into();
        }
        if matches!(route, ToolExecutionRouteKind::RequestScopedMcp)
            && transport_request.selected_offer.is_none()
        {
            return capability_denied_result(
                &transport_request,
                &binding,
                astra_runtime_env::ToolUnavailableReason::PolicyDenied(
                    "selected tool offer is required for request-scoped MCP execution".to_string(),
                ),
            )
            .into();
        }

        // ── Runtime offer policy check (admin API / config) ──
        let (disabled_offer_ids, provider_allowed_tools) = if let Some(snapshot) =
            transport_request.policy.admission_snapshot.as_ref()
        {
            let disabled_offer_ids = transport_request
                .selected_offer
                .as_ref()
                .filter(|_| snapshot.selected_offer_disabled)
                .map(|offer| HashSet::from([offer.offer_id.clone()]))
                .unwrap_or_default();
            let provider_allowed_tools = transport_request
                .selected_offer
                .as_ref()
                .zip(snapshot.selected_provider_allowed_tools.as_ref())
                .map(|(offer, tools)| {
                    HashMap::from([(offer.provider_id.clone(), tools.iter().cloned().collect())])
                })
                .unwrap_or_default();
            (disabled_offer_ids, provider_allowed_tools)
        } else {
            (
                self.disabled_tool_offers.read().await.clone(),
                self.provider_allowed_tools.read().await.clone(),
            )
        };
        let admission_context = ToolAdmissionContext {
            disabled_tool_offers: disabled_offer_ids.clone(),
            provider_allowed_tools: provider_allowed_tools.clone(),
            ..ToolAdmissionContext::default()
        };
        let admission = resolve_tool_admission_for_binding_with_context(
            &transport_request.tool_name,
            &[],
            &transport_request.workspace,
            &transport_request.executor,
            transport_request.runtime.as_ref(),
            &self.tool_registry,
            admission_context,
        );
        if let Some(offer_id) =
            disabled_offer_id_for_request(&transport_request, &admission, &disabled_offer_ids)
        {
            let mut meta = serde_json::Map::new();
            meta.insert("tool_disabled".to_string(), serde_json::Value::Bool(true));
            meta.insert(
                "tool_name".to_string(),
                serde_json::Value::String(transport_request.tool_name.clone()),
            );
            meta.insert(
                "tool_offer_id".to_string(),
                serde_json::Value::String(offer_id.clone()),
            );
            meta.insert(
                "error_kind".to_string(),
                serde_json::Value::String("policy_denied".to_string()),
            );
            meta.insert(
                "rejection_code".to_string(),
                serde_json::Value::String("tool_offer_disabled".to_string()),
            );
            meta.insert("blocked".to_string(), serde_json::Value::Bool(true));
            meta.insert("retryable".to_string(), serde_json::Value::Bool(false));
            meta.insert(
                "execution_started".to_string(),
                serde_json::Value::Bool(false),
            );
            meta.insert(
                "side_effects_maybe".to_string(),
                serde_json::Value::Bool(false),
            );
            return astra_tools::ToolResult {
                output: format!(
                    "Tool offer `{}` is currently disabled by the server administrator.",
                    offer_id
                ),
                metadata: Some(meta),
                is_error: true,
                exit_semantics: None,
            }
            .into();
        }
        if let Some((offer_id, provider_id)) =
            disallowed_offer_id_for_request(&transport_request, &admission, &provider_allowed_tools)
        {
            let mut meta = serde_json::Map::new();
            meta.insert(
                "tool_provider_disallowed".to_string(),
                serde_json::Value::Bool(true),
            );
            meta.insert(
                "tool_name".to_string(),
                serde_json::Value::String(transport_request.tool_name.clone()),
            );
            meta.insert(
                "tool_offer_id".to_string(),
                serde_json::Value::String(offer_id.clone()),
            );
            meta.insert(
                "provider_id".to_string(),
                serde_json::Value::String(provider_id.clone()),
            );
            meta.insert(
                "error_kind".to_string(),
                serde_json::Value::String("policy_denied".to_string()),
            );
            meta.insert(
                "rejection_code".to_string(),
                serde_json::Value::String("provider_tool_disallowed".to_string()),
            );
            meta.insert("blocked".to_string(), serde_json::Value::Bool(true));
            meta.insert("retryable".to_string(), serde_json::Value::Bool(false));
            meta.insert(
                "execution_started".to_string(),
                serde_json::Value::Bool(false),
            );
            meta.insert(
                "side_effects_maybe".to_string(),
                serde_json::Value::Bool(false),
            );
            return astra_tools::ToolResult {
                output: format!(
                    "Tool offer `{}` is not enabled for provider `{}`.",
                    offer_id, provider_id
                ),
                metadata: Some(meta),
                is_error: true,
                exit_semantics: None,
            }
            .into();
        }
        // A selected offer is the authoritative, precomputed provider binding
        // from prompt-surface assembly. Dynamic providers such as
        // request-scoped MCP are not reconstructible from the builtin registry
        // and an empty schema slice here. Re-check administrator disable and
        // provider allowlists above, but do not replace the selected offer with
        // a synthetic NoProvider denial.
        if transport_request.selected_offer.is_none()
            && let Some(reason) = admission_denied_unavailable_reason(&admission)
        {
            return capability_denied_result(&transport_request, &binding, reason).into();
        }

        if let Some(batch) = batch {
            if let Some(result) =
                batch.dispatch_rejection(&transport_request, cancel_token.as_deref())
            {
                return result.into();
            }
            if matches!(
                route,
                ToolExecutionRouteKind::ServerLocal
                    | ToolExecutionRouteKind::ServerControlPlane
                    | ToolExecutionRouteKind::ServerRuntime
                    | ToolExecutionRouteKind::RequestScopedMcp
                    | ToolExecutionRouteKind::EdgeBound
            ) {
                batch.mark_dispatched();
            }
        } else if let Some(result) = transport_request.policy.dispatch_deadline_rejection() {
            return result.into();
        }

        match route {
            ToolExecutionRouteKind::ServerLocal | ToolExecutionRouteKind::ServerControlPlane => {
                execute_local_route(
                    &transport_request,
                    &binding,
                    route,
                    local_transport,
                    cancel_token.map(|t| (*t).clone()),
                )
                .await
            }
            ToolExecutionRouteKind::ServerRuntime | ToolExecutionRouteKind::RequestScopedMcp => {
                let mut result: R = execute_local_route(
                    &transport_request,
                    &binding,
                    route,
                    local_transport,
                    cancel_token.map(|t| (*t).clone()),
                )
                .await;
                append_route_binding_metadata(result.result_mut(), route, &transport_request);
                result
            }
            ToolExecutionRouteKind::EdgeBound => execute_edge_bound(
                transport_request,
                &binding,
                self.edge_connection_pool.clone(),
                self.edge_dispatch_service.clone(),
                self.edge_registry_service.clone(),
                &self.tool_registry,
                cancel_token,
            )
            .await
            .into(),
            ToolExecutionRouteKind::GatewayRelay | ToolExecutionRouteKind::SandboxResidentAgent => {
                let (transport, adapter) = if route == ToolExecutionRouteKind::GatewayRelay {
                    (ToolTransportKind::GatewayRelay, "gateway relay")
                } else {
                    (
                        ToolTransportKind::SandboxResidentAgent,
                        "sandbox resident agent",
                    )
                };
                if cancel_token
                    .as_ref()
                    .is_some_and(|token| token.is_cancelled())
                {
                    cancelled_runtime_tool_result(&transport_request, &binding, transport).into()
                } else {
                    transport_adapter_unavailable_result(
                        &transport_request,
                        &binding,
                        adapter,
                        &format!("{adapter} transport is not configured"),
                    )
                    .into()
                }
            }
            ToolExecutionRouteKind::Unsupported => {
                unsupported_workspace_executor_result(&transport_request, &binding).into()
            }
        }
    }

    fn authorize_tool_request(
        &self,
        request: &ToolExecutionRequest,
    ) -> Result<
        astra_runtime_env::RunBinding,
        Box<(
            astra_runtime_env::RunBinding,
            astra_runtime_env::ToolUnavailableReason,
        )>,
    > {
        let binding = request.runtime_environment_binding(&self.tool_registry);
        if !binding.policy.allows_tool(&request.tool_name) {
            return Err(Box::new((
                binding,
                astra_runtime_env::ToolUnavailableReason::PolicyDenied(
                    astra_runtime_env::PolicyIntent::disallowed_tool_reason(&request.tool_name),
                ),
            )));
        }
        // A selected Edge provider offer is already an authenticated,
        // schema-bound execution admission.  It may intentionally be absent
        // from the process-wide builtin registry; asking the builtin surface
        // to authorize it again turns every dynamic provider contract into
        // UnknownTool before the Edge capability check can verify the exact
        // provider snapshot.  Keep local policy above and let the Edge route
        // perform the provider-specific binding/availability check below.
        if request
            .selected_offer
            .as_ref()
            .is_some_and(|offer| matches!(offer.route, ToolExecutionRouteKind::EdgeBound))
            && request.policy.resolved_provider_policy.is_some()
        {
            return Ok(binding);
        }
        match astra_runtime_env::CapabilityResolver.check_tool_call_for_surface(
            &self.tool_registry,
            &request.tool_name,
            &request.args,
            &binding.capabilities,
            &binding.tool_surface,
        ) {
            Ok(()) => Ok(binding),
            Err(reason) => Err(Box::new((binding, reason))),
        }
    }
}

fn provider_offer_is_enabled(
    disabled_tool_offers: &HashSet<String>,
    provider_allowed_tools: &HashMap<String, HashSet<String>>,
    provider_id: &str,
    tool_name: &str,
) -> bool {
    let offer_id = astra_runtime_env::tool_offer_id(tool_name, provider_id);
    !disabled_tool_offers.contains(&offer_id)
        && provider_allowed_tools
            .get(provider_id)
            .is_none_or(|allowed| allowed.contains(tool_name))
}

fn selected_offer_route_mismatch(
    request: &ToolExecutionRequest,
    route: ToolExecutionRouteKind,
) -> bool {
    request.selected_offer.as_ref().is_some_and(|offer| {
        !matches!(offer.route, ToolExecutionRouteKind::Unsupported) && offer.route != route
    })
}

fn local_result_binding(
    route: ToolExecutionRouteKind,
    request: &ToolExecutionRequest,
) -> (WorkspaceBinding, ExecutorBinding, ToolTransportKind) {
    match route {
        ToolExecutionRouteKind::ServerLocal => (
            request.workspace.clone(),
            request.executor.clone(),
            request.executor.transport,
        ),
        ToolExecutionRouteKind::ServerControlPlane => {
            let executor = ExecutorBinding::server_control_plane();
            (no_workspace(), executor, ToolTransportKind::ServerLocal)
        }
        ToolExecutionRouteKind::ServerRuntime => (
            no_workspace(),
            ExecutorBinding {
                kind: ExecutorBindingKind::ServerLocal,
                executor_id: "server-runtime".to_string(),
                display_name: "Server runtime".to_string(),
                transport: ToolTransportKind::ServerLocal,
                status: ExecutorStatus::Online,
            },
            ToolTransportKind::ServerLocal,
        ),
        ToolExecutionRouteKind::RequestScopedMcp => (
            request.workspace.clone(),
            ExecutorBinding::request_scoped_mcp(),
            ToolTransportKind::McpHttp,
        ),
        _ => (
            request.workspace.clone(),
            request.executor.clone(),
            request.executor.transport,
        ),
    }
}

/// Execute a tool via the local transport, resolving binding metadata first.
async fn execute_local_route<L, R>(
    request: &ToolExecutionRequest,
    binding: &astra_runtime_env::RunBinding,
    route: ToolExecutionRouteKind,
    local_transport: &L,
    cancel_token: Option<CancellationToken>,
) -> R
where
    L: ServerLocalToolTransport<R> + ?Sized,
    R: ToolTransportResult,
{
    let (result_workspace, result_executor, result_transport) =
        local_result_binding(route, request);
    execute_local_transport(
        request,
        binding,
        &result_workspace,
        &result_executor,
        result_transport,
        local_transport,
        cancel_token,
    )
    .await
}

/// Append route-specific binding metadata to a tool result.
fn append_route_binding_metadata(
    result: &mut astra_tools::ToolResult,
    route: ToolExecutionRouteKind,
    request: &ToolExecutionRequest,
) {
    if let Some(fields) = route_binding_event_fields(route, request) {
        let metadata = result.metadata.get_or_insert_with(Map::new);
        for (key, value) in fields {
            metadata.entry(key).or_insert(value);
        }
    }
}

fn disabled_offer_id_for_request(
    request: &ToolExecutionRequest,
    admission: &super::tool_admission::ToolAdmissionDecision,
    disabled_offer_ids: &HashSet<String>,
) -> Option<String> {
    if let Some(offer) = request.selected_offer.as_ref() {
        return disabled_offer_ids
            .contains(&offer.offer_id)
            .then(|| offer.offer_id.clone());
    }
    if admission.hidden_reason == Some(ToolHiddenReason::DisabledOffer) {
        return admission.selected_offer_id().map(str::to_string);
    }
    None
}

fn disallowed_offer_id_for_request(
    request: &ToolExecutionRequest,
    admission: &super::tool_admission::ToolAdmissionDecision,
    provider_allowed_tools: &HashMap<String, HashSet<String>>,
) -> Option<(String, String)> {
    if let Some(offer) = request.selected_offer.as_ref() {
        return provider_allowed_tools
            .get(&offer.provider_id)
            .is_some_and(|allowed| !allowed.contains(&request.tool_name))
            .then(|| (offer.offer_id.clone(), offer.provider_id.clone()));
    }
    if admission.hidden_reason == Some(ToolHiddenReason::ProviderToolNotAllowed) {
        let offer = admission.selected_offer.as_ref()?;
        return Some((offer.offer_id.clone(), offer.provider_id.clone()));
    }
    None
}

fn admission_denied_unavailable_reason(
    admission: &super::tool_admission::ToolAdmissionDecision,
) -> Option<astra_runtime_env::ToolUnavailableReason> {
    if admission.visible {
        return None;
    }
    let reason = admission.hidden_reason?;
    Some(match reason {
        ToolHiddenReason::UnknownTool => astra_runtime_env::ToolUnavailableReason::UnknownTool,
        ToolHiddenReason::RuntimeSurfaceDenied => {
            astra_runtime_env::ToolUnavailableReason::RuntimeCapabilityMissing(
                "runtime_surface_denied".to_string(),
            )
        }
        ToolHiddenReason::SchemaConflict
        | ToolHiddenReason::DisabledOffer
        | ToolHiddenReason::ProviderToolNotAllowed => {
            astra_runtime_env::ToolUnavailableReason::PolicyDenied(format!(
                "tool admission denied: {reason:?}"
            ))
        }
        ToolHiddenReason::NoProvider
        | ToolHiddenReason::ProviderUnavailable
        | ToolHiddenReason::ProviderRouteMismatch
        | ToolHiddenReason::UnsupportedRoute => {
            astra_runtime_env::ToolUnavailableReason::ExecutorUnavailable(format!(
                "tool admission denied: {reason:?}"
            ))
        }
    })
}

fn validate_tool_offer_id(offer_id: &str) -> Result<(), String> {
    if astra_runtime_env::is_valid_tool_offer_id(offer_id) {
        Ok(())
    } else {
        Err(format!(
            "tool offer id must be a concrete '<tool>@<provider>' id (got '{offer_id}')"
        ))
    }
}

fn validate_provider_allowed_tools(
    provider_allowed_tools: &HashMap<String, HashSet<String>>,
) -> Result<(), String> {
    for (provider_id, tool_names) in provider_allowed_tools {
        if !astra_runtime_env::is_valid_provider_id(provider_id) {
            return Err(format!(
                "provider_allowed_tools keys must be concrete provider ids (got '{provider_id}')"
            ));
        }
        for tool_name in tool_names {
            if !astra_runtime_env::is_valid_tool_offer_tool_name(tool_name) {
                return Err(format!(
                    "provider_allowed_tools values must be canonical tool names (got '{tool_name}' for provider '{provider_id}')"
                ));
            }
        }
    }
    Ok(())
}

fn no_workspace() -> WorkspaceBinding {
    WorkspaceBinding {
        kind: WorkspaceBindingKind::None,
        display_name: "No file environment".to_string(),
        cwd: None,
        authority: WorkspaceAuthority::None,
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn observation_requires_the_selected_builtin_and_canonical_action() {
        use super::super::tool_execution_binding::{
            ExecutionBindingState, SelectedToolOfferSnapshot,
        };
        let service = ToolExecutionService::new_for_test();
        let mut request = ExecutionBindingState::none().tool_execution_request(
            "owner",
            "session",
            "agent",
            &serde_json::json!({"action":"list"}),
        );
        assert!(
            !service.is_run_observation(&request).unwrap(),
            "a name without implementation provenance is insufficient"
        );
        request.selected_offer = Some(SelectedToolOfferSnapshot::new_with_route(
            "agent",
            "server-control-plane",
            ToolExecutionRouteKind::ServerControlPlane,
        ));
        assert!(service.is_run_observation(&request).unwrap());
        assert!(
            !service
                .builtin_agent_invocation_semantics(&request)
                .unwrap()
                .unwrap()
                .receive_inbox
        );
        for action in astra_turn_types::agent_tool_contract::AGENT_ACTIONS {
            request.args = serde_json::json!({"action":action});
            let semantics = service
                .builtin_agent_invocation_semantics(&request)
                .unwrap()
                .unwrap();
            assert_eq!(semantics.run_observation, *action == "list");
            assert_eq!(semantics.receive_inbox, *action != "list");
        }
        request.args = serde_json::json!({"action":"unknown"});
        assert!(service.is_run_observation(&request).is_err());
        request.args = serde_json::json!({"action":"list","_parse_error":"broken"});
        assert!(service.is_run_observation(&request).is_err());
        request.args = serde_json::json!({"action":"list"});
        request.selected_offer.as_mut().unwrap().provider_id = "mcp:lookalike".into();
        assert!(
            !service.is_run_observation(&request).unwrap(),
            "a provider cannot borrow builtin semantics through local-looking routing"
        );
        request.selected_offer.as_mut().unwrap().provider_id = "server-control-plane".into();
        request.runtime_edge_dispatch_authorization_required = true;
        assert!(
            !service.is_run_observation(&request).unwrap(),
            "Runner custody cannot become local observation"
        );
        request.runtime_edge_dispatch_authorization_required = false;
        let mut forged = astra_runtime_env::ToolRegistry::builtins()
            .get("agent")
            .unwrap()
            .clone();
        forged.run_observation = true;
        forged.effect.spawns_process = true;
        let forged_service = ToolExecutionService::builder()
            .tool_registry(astra_runtime_env::ToolRegistry::new(vec![forged]))
            .build();
        assert!(
            !forged_service.is_run_observation(&request).unwrap(),
            "effect metadata cannot grant observation provenance"
        );
    }

    #[tokio::test]
    async fn disabled_tool_offers_are_offer_ids_with_idempotent_updates() {
        let svc = ToolExecutionService::new_for_test();
        assert!(svc.disabled_tool_offers().await.is_empty());
        assert!(!svc.is_tool_offer_disabled("web_fetch@server-builtin").await);

        svc.disable_tool_offer("web_fetch@server-builtin")
            .await
            .unwrap();
        svc.disable_tool_offer("web_search@server-builtin")
            .await
            .unwrap();
        assert!(svc.is_tool_offer_disabled("web_fetch@server-builtin").await);
        assert!(
            !svc.disable_tool_offer("web_fetch@server-builtin")
                .await
                .unwrap()
        );

        let list = svc.disabled_tool_offers().await;
        assert_eq!(
            list,
            vec![
                "web_fetch@server-builtin".to_string(),
                "web_search@server-builtin".to_string()
            ]
        );

        assert!(
            svc.enable_tool_offer("web_fetch@server-builtin")
                .await
                .unwrap()
        );
        assert!(!svc.is_tool_offer_disabled("web_fetch@server-builtin").await);
        assert!(
            !svc.enable_tool_offer("web_fetch@server-builtin")
                .await
                .unwrap()
        );
        assert!(
            !svc.enable_tool_offer("nonexistent@server-builtin")
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    async fn disabled_tool_offers_reject_global_or_ambiguous_ids() {
        let svc = ToolExecutionService::new_for_test();

        for offer_id in ["web_fetch", "web_fetch@edge@macpro", "web_fetch@../edge"] {
            let error = svc.disable_tool_offer(offer_id).await.unwrap_err();
            assert!(
                error.contains("tool offer id must be a concrete"),
                "invalid offer id {offer_id:?} should fail fast: {error}"
            );
        }

        assert!(svc.disabled_tool_offers().await.is_empty());
    }

    #[test]
    #[should_panic(expected = "invalid deployment disabled_tool_offers")]
    fn builder_rejects_invalid_initial_disabled_tool_offers() {
        let _ = ToolExecutionService::builder()
            .initial_disabled_tool_offers(&["web_fetch".to_string()])
            .build();
    }

    #[test]
    fn default_service_uses_the_canonical_builtin_registry() {
        let service = ToolExecutionService::new_for_test();

        assert!(service.tool_registry().get("task_board").is_none());
        assert!(service.tool_registry().get("inspect_work_plan").is_some());
        assert!(service.tool_registry().get("read_file").is_some());
    }

    #[tokio::test]
    async fn optional_provider_snapshot_requires_declared_server_capacity() {
        let service = ToolExecutionService::new_for_test();
        let unavailable = service.optional_tool_providers_for_user("user-1").await;
        assert!(unavailable["web_search"].is_empty());
        assert!(unavailable["web_fetch"].is_empty());

        let service = ToolExecutionService::builder()
            .initial_provider_capabilities(HashMap::from([(
                SERVER_OPTIONAL_TOOL_PROVIDER_ID.to_string(),
                HashSet::from([astra_core::PROVIDER_CAPABILITY_PUBLIC_NETWORK.to_string()]),
            )]))
            .initial_disabled_tool_offers(&["web_fetch@server-builtin".to_string()])
            .build();
        let available = service.optional_tool_providers_for_user("user-1").await;
        assert_eq!(
            available["web_search"],
            vec![OptionalToolProvider {
                provider_id: SERVER_OPTIONAL_TOOL_PROVIDER_ID.to_string(),
                kind: OptionalToolProviderKind::Server,
                display_name: "Server".to_string(),
            }]
        );
        assert!(available["web_fetch"].is_empty());
        assert!(
            !available.contains_key("github"),
            "provider capabilities must not resurrect removed tools"
        );

        let credential_service = ToolExecutionService::builder()
            .initial_provider_capabilities(HashMap::from([(
                SERVER_OPTIONAL_TOOL_PROVIDER_ID.to_string(),
                HashSet::from([
                    astra_core::PROVIDER_CAPABILITY_PUBLIC_NETWORK.to_string(),
                    astra_core::PROVIDER_CAPABILITY_CREDENTIAL_BROKER.to_string(),
                ]),
            )]))
            .build();
        let credential_tools = credential_service
            .optional_tool_providers_for_user("user-1")
            .await;
        assert!(!credential_tools.contains_key("github"));
    }

    #[tokio::test]
    async fn bound_edge_optional_tools_never_fall_back_to_server() {
        let pool = astra_server_types::edge_connection_pool::EdgeConnectionPool::new();
        let (tx, _rx) = tokio::sync::mpsc::channel(1);
        let mut advertisement =
            serde_json::to_value(astra_runtime_env::RuntimeEnvironmentAdvertisement::new(
                astra_runtime_env::RunBinding::edge_developer(
                    "/workspace",
                    &astra_runtime_env::ToolRegistry::builtins(),
                ),
            ))
            .unwrap();
        advertisement["binding"]["tool_surface"]["tool_names"] =
            serde_json::json!(["web_search", "web_fetch"]);
        pool.register_with_capabilities(
            "user-1",
            "edge-1",
            Some("Developer Mac".to_string()),
            Some("/workspace".to_string()),
            Some(advertisement),
            None,
            tx,
        );
        let service = ToolExecutionService::builder()
            .edge_connection_pool(pool)
            .initial_provider_capabilities(HashMap::from([(
                SERVER_OPTIONAL_TOOL_PROVIDER_ID.to_string(),
                HashSet::from([astra_core::PROVIDER_CAPABILITY_PUBLIC_NETWORK.to_string()]),
            )]))
            .build();
        let enabled = HashSet::from(["web_search".to_string(), "web_fetch".to_string()]);
        let edge_binding = ExecutionBindingSnapshot::inferred(
            WorkspaceBinding::edge_workspace(
                "Developer Mac",
                "/workspace",
                WorkspaceAuthority::ReadWrite,
            ),
            ExecutorBinding::edge_agent(
                "edge-1",
                "Developer Mac",
                ToolTransportKind::EdgeWs,
                ExecutorStatus::Online,
            ),
        );
        assert!(
            service
                .unavailable_optional_tools_for_binding("user-1", &enabled, Some(&edge_binding),)
                .await
                .is_empty()
        );

        let missing_edge_binding = ExecutionBindingSnapshot::inferred(
            edge_binding.workspace,
            ExecutorBinding::edge_agent(
                "edge-2",
                "Offline edge",
                ToolTransportKind::EdgeWs,
                ExecutorStatus::Offline,
            ),
        );
        assert_eq!(
            service
                .unavailable_optional_tools_for_binding(
                    "user-1",
                    &enabled,
                    Some(&missing_edge_binding),
                )
                .await,
            vec!["web_fetch".to_string(), "web_search".to_string()]
        );
    }

    #[tokio::test]
    async fn invocation_admission_snapshot_excludes_unrelated_provider_policy() {
        let service = ToolExecutionService::builder()
            .initial_disabled_tool_offers(&[
                "read_file@provider-a".to_string(),
                "write_file@provider-b".to_string(),
            ])
            .initial_provider_allowed_tools(HashMap::from([
                (
                    "provider-a".to_string(),
                    HashSet::from(["read_file".to_string()]),
                ),
                (
                    "provider-b".to_string(),
                    HashSet::from(["write_file".to_string()]),
                ),
            ]))
            .build();
        let request = ToolExecutionRequest {
            user_id: "user-1".to_string(),
            run_id: "run-1".to_string(),
            turn_chain_id: "turn-1".to_string(),
            session_id: "session-1".to_string(),
            tool_call_id: "call-1".to_string(),
            tool_name: "read_file".to_string(),
            args: serde_json::json!({"path": "/workspace/file.txt"}),
            workspace: WorkspaceBinding::server_sandbox("/workspace"),
            workspace_record: None,
            executor: ExecutorBinding::server_local(),
            runtime: None,
            runtime_process_authorization: None,
            runtime_process_authorization_required: false,
            runtime_edge_dispatch_authorization: None,
            runtime_edge_dispatch_authorization_required: false,
            provider_runner_registration: None,
            provider_runner_registration_required: false,
            provider_stage_dispatch: None,
            selected_offer: Some(
                super::super::tool_execution_binding::SelectedToolOfferSnapshot {
                    offer_id: "read_file@provider-a".to_string(),
                    provider_id: "provider-a".to_string(),
                    route: ToolExecutionRouteKind::ServerLocal,
                    schema_digest: None,
                    native_tool_id: None,
                },
            ),
            policy: Default::default(),
        };

        let snapshot = service.invocation_admission_snapshot(&request).await;
        assert!(snapshot.selected_offer_disabled);
        assert_eq!(
            snapshot.selected_provider_allowed_tools,
            Some(std::collections::BTreeSet::from(["read_file".to_string()]))
        );

        service
            .enable_tool_offer("write_file@provider-b")
            .await
            .unwrap();
        service
            .provider_allowed_tools_handle()
            .write()
            .await
            .insert("provider-b".to_string(), HashSet::new());
        assert_eq!(
            service.invocation_admission_snapshot(&request).await,
            snapshot,
            "unrelated provider changes must not invalidate this invocation"
        );
    }

    #[test]
    #[should_panic(expected = "provider_allowed_tools keys must be concrete provider ids")]
    fn builder_rejects_invalid_provider_allowed_tools_provider_id() {
        let _ = ToolExecutionService::builder()
            .initial_provider_allowed_tools(HashMap::from([(
                "edge@macpro".to_string(),
                HashSet::from(["web_fetch".to_string()]),
            )]))
            .build();
    }

    #[test]
    #[should_panic(expected = "provider_allowed_tools values must be canonical tool names")]
    fn builder_rejects_invalid_provider_allowed_tools_tool_name() {
        let _ = ToolExecutionService::builder()
            .initial_provider_allowed_tools(HashMap::from([(
                "edge-macpro".to_string(),
                HashSet::from(["web.fetch".to_string()]),
            )]))
            .build();
    }

    use std::sync::atomic::{AtomicBool, Ordering};

    struct RecordingLocalTransport {
        called: AtomicBool,
    }

    #[async_trait::async_trait]
    impl ServerLocalToolTransport for RecordingLocalTransport {
        async fn execute_server_local_tool(
            &self,
            _request: &ToolExecutionRequest,
            _cancel_token: Option<&CancellationToken>,
        ) -> astra_tools::ToolResult {
            self.called.store(true, Ordering::Release);
            astra_tools::ToolResult::text("executed".to_string())
        }
    }

    #[tokio::test]
    async fn execution_does_not_bypass_admission_when_runtime_provider_is_not_safe() {
        let service = ToolExecutionService::new_for_test();
        let transport = RecordingLocalTransport {
            called: AtomicBool::new(false),
        };
        let mut runtime = astra_runtime_env::RuntimeBinding::host_process("runtime-no-isolation");
        runtime.isolation_backend = astra_runtime_env::RuntimeIsolationBackend::None;
        let request = ToolExecutionRequest {
            user_id: "user-1".to_string(),
            run_id: "run-1".to_string(),
            turn_chain_id: "run-1".to_string(),
            session_id: "session-1".to_string(),
            tool_call_id: "tool-1".to_string(),
            tool_name: "read_file".to_string(),
            args: serde_json::json!({"path":"/workspace/file.txt"}),
            workspace: WorkspaceBinding::server_sandbox("/workspace"),
            workspace_record: None,
            executor: ExecutorBinding::server_local(),
            runtime: Some(runtime),
            runtime_process_authorization: None,
            runtime_process_authorization_required: false,
            runtime_edge_dispatch_authorization: None,
            runtime_edge_dispatch_authorization_required: false,
            provider_runner_registration: None,
            provider_runner_registration_required: false,
            provider_stage_dispatch: None,
            selected_offer: None,
            policy: Default::default(),
        };

        let result = service.execute(request, &transport).await;

        assert!(result.is_error);
        assert!(!transport.called.load(Ordering::Acquire));
    }
}
