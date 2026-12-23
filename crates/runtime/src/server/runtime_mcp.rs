//! Request-scoped runtime MCP wiring for server-side agent loops.
//!
//! Chat requests may provide MCP server endpoints with opaque credentials for
//! the current turn. The runtime discovers tools for that request and keeps the
//! resulting schemas and connections in memory only.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use astra_core::sse_blocks::{SseBlankLineUtf8Buf, event_data};
use astra_core::{ErrorResponse, error_response_coded};
use astra_mcp::{
    MAX_RESULT_CONTENT_LENGTH, McpClientManager, McpServerConfig, McpTool, McpToolCallResult,
    Transport, mcp_resolved_provider_snapshot_to_schemas_checked, mcp_tool_to_provider_declaration,
    mcp_tool_to_schema, mcp_tools_to_provider_snapshot, sanitize_tool_name,
};
use astra_services::{
    McpRegisterRequestData, McpRegisteredToolRecord, mcp_binding_tool_namespace,
    runs::RuntimeMcpBindingRequest,
};
use astra_turn_types::{
    NativeToolId, ProviderBindingRef, ProviderClaim, ProviderClaimSource, ProviderClaimTrust,
    ProviderDiscoverySnapshot, ProviderIdentity, ProviderProtocolId, ProviderSemanticCacheContract,
    PublicToolAlias, ResolvedProviderSnapshot, ResolvedToolEffect, SemanticFreshnessFact,
    SemanticFreshnessScope,
};
use async_trait::async_trait;
use axum::{Json, http::StatusCode};
use regex::Regex;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::RwLock;

const AGENT_BINDING_MCP_RPC_TIMEOUT_SECS: u64 = 120;
const AGENT_BINDING_MCP_MAX_RESPONSE_BYTES: usize = 8 * 1024 * 1024;
const AGENT_BINDING_MCP_MAX_TOOL_CALL_TIMEOUT_MS: u64 = 60 * 60 * 1_000;
const AGENT_BINDING_SEMANTIC_READ_PREPARE_TIMEOUT: Duration = Duration::from_secs(2);
const AGENT_BINDING_SEMANTIC_READ_CONTRACT_VERSION: &str =
    astra_services::runs::RUNTIME_SEMANTIC_READ_MCP_CONTRACT_VERSION;
const AGENT_BINDING_SEMANTIC_READ_PREPARE_METHOD: &str = "astra/semantic-read/prepare";
const AGENT_BINDING_SEMANTIC_READ_COMPONENT: &str = "provider_runtime_descriptor.semantic_read";
const AGENT_BINDING_SEMANTIC_READ_CONDITION_METADATA_KEY: &str = "astra.semantic_read_condition";
const AGENT_BINDING_EFFECT_EXTENSION_NAMESPACE: &str = "astra.agent_binding.effect";
const AGENT_BINDING_EFFECT_EXTENSION_FIELD: &str = "side_effect_class";
const AGENT_BINDING_METADATA_EXTENSION_NAMESPACE: &str = "astra.agent_binding.metadata";

static AGENT_BINDING_MCP_HTTP_CLIENT: OnceLock<reqwest::Client> = OnceLock::new();

#[derive(Clone)]
pub(crate) struct RuntimeMcpBundle {
    pub schemas: Vec<Value>,
    pub provider_snapshots: Vec<ResolvedProviderSnapshot>,
    pub provider_policy_index: astra_turn_core::provider_resolution::ResolvedProviderPolicyIndex,
    pub control_tools: crate::turn::terminal_control::RuntimeControlToolSnapshot,
    pub stop_after_success_tools: crate::turn::tool_completion::RuntimeStopAfterSuccessToolSnapshot,
    pub manager: Option<Arc<RwLock<McpClientManager>>>,
    pub agent_binding_mcp: Option<Arc<AgentBindingMcpRuntime>>,
    pub semantic_read_capabilities:
        crate::server::semantic_read_freshness::ProviderSemanticFreshnessRegistry,
}

/// Admit the gateway's invocation budget before starting live discovery or
/// preparing a snapshot. Discovery and cancellation retain separate budgets.
pub(crate) fn parse_agent_binding_mcp_tool_call_timeout(
    metadata: &serde_json::Map<String, Value>,
) -> Result<Duration, (StatusCode, Json<ErrorResponse>)> {
    let Some(value) = metadata.get("tool_call_timeout_ms") else {
        return Ok(Duration::from_secs(AGENT_BINDING_MCP_RPC_TIMEOUT_SECS));
    };
    let timeout_ms = value
        .as_u64()
        .filter(|value| (1..=AGENT_BINDING_MCP_MAX_TOOL_CALL_TIMEOUT_MS).contains(value))
        .ok_or_else(|| {
            mcp_error(
                StatusCode::BAD_REQUEST,
                "capability_descriptors.mcp.metadata.tool_call_timeout_ms must be an integer between 1 and 3600000",
                "agent_binding_capability_ref_invalid",
            )
        })?;
    Ok(Duration::from_millis(timeout_ms))
}

impl RuntimeMcpBundle {
    /// The binding and its descriptor snapshot belong to the request. Selections,
    /// cancellation and custody belong to one run generation, including for children.
    pub(crate) fn new_capability_source(
        &self,
        store: Arc<dyn astra_services::runs::RunStateStore>,
    ) -> Option<Arc<super::capability_source::CapabilitySourceRuntime>> {
        super::capability_source::CapabilitySourceRuntime::new(
            self.agent_binding_mcp.clone()?,
            store,
        )
        .map(Arc::new)
    }

    pub(crate) fn install_on_host(
        &self,
        host: &mut super::server_loop_host::ServerAgenticLoopHost,
        schemas: &[Value],
    ) {
        host.install_runtime_tool_schemas_with_native_ids(
            schemas.to_vec(),
            self.control_tools.clone(),
            self.native_tool_ids_by_public_name(),
        );
        host.install_runtime_stop_after_success_tools(self.stop_after_success_tools.clone());
    }

    pub(crate) fn install_on_executor(
        &self,
        executor: &mut crate::server::runtime_tool_executor::RuntimeToolExecutor,
        schemas: Vec<Value>,
        source: Option<Arc<super::capability_source::CapabilitySourceRuntime>>,
    ) {
        if let Some(manager) = &self.manager {
            executor.set_mcp_manager(manager.clone());
        }
        if let Some(binding) = &self.agent_binding_mcp {
            executor.set_agent_binding_mcp(binding.clone());
        }
        executor.set_request_scoped_mcp_schemas(schemas);
        executor.set_capability_source(source);
    }

    pub(crate) fn with_tool_call_timeout(mut self, timeout: Duration) -> Self {
        if let Some(runtime) = self.agent_binding_mcp.as_mut() {
            Arc::make_mut(runtime).tool_call_timeout = timeout;
        }
        self
    }

    /// Return the resolver-owned public-alias to provider-native identity
    /// projection. Runtime schema installation must carry this exact map so
    /// an alias is never reinterpreted as an execution name later.
    pub(crate) fn native_tool_ids_by_public_name(&self) -> HashMap<String, String> {
        self.provider_snapshots
            .iter()
            .flat_map(|snapshot| snapshot.alias_index.iter())
            .map(|(alias, descriptor)| {
                (
                    alias.to_string(),
                    descriptor.identity.native_tool_id.to_string(),
                )
            })
            .collect()
    }

    pub(crate) fn configure_semantic_read_cache(
        &self,
        executor: &mut crate::server::runtime_tool_executor::RuntimeToolExecutor,
    ) -> Result<crate::server::runtime_tool_executor::SemanticReadCacheActivation, String> {
        executor.configure_semantic_read_cache(
            self.semantic_read_capabilities.clone(),
            astra_turn_types::SemanticReadCacheLimits {
                max_ready_entries: 64,
                max_ready_bytes: 2 * 1024 * 1024,
                max_in_flight_fills: 8,
            },
        )
    }
}

pub(crate) fn resolve_mcp_snapshot(
    tool_namespace: &str,
    discovery: &ProviderDiscoverySnapshot,
) -> Result<ResolvedProviderSnapshot, String> {
    let aliases = discovery
        .tool_declarations
        .iter()
        .map(|declaration| {
            let alias = sanitize_tool_name(&format!(
                "mcp__{}__{}",
                tool_namespace, declaration.native_tool_name
            ));
            Ok((
                declaration.native_tool_id.clone(),
                PublicToolAlias::new(alias).map_err(|error| error.to_string())?,
            ))
        })
        .collect::<Result<BTreeMap<NativeToolId, PublicToolAlias>, String>>()?;
    // MCP annotations are protocol-defined hints, not authorization. Keep
    // them visible as advisory evidence until binding/deployment policy grants
    // stronger authority explicitly.
    let trust_policy = astra_turn_core::provider_resolution::ProviderClaimTrustPolicy {
        standard_protocols: BTreeMap::from([("mcp".to_string(), ProviderClaimTrust::Advisory)]),
        ..Default::default()
    };
    resolve_mcp_snapshot_with_policy(discovery, aliases, trust_policy)
}

fn resolve_agent_binding_mcp_snapshot(
    tool_namespace: &str,
    discovery: &ProviderDiscoverySnapshot,
    semantic_read_enabled: bool,
) -> Result<ResolvedProviderSnapshot, String> {
    let aliases = discovery
        .tool_declarations
        .iter()
        .map(|declaration| {
            let alias = sanitize_tool_name(&format!(
                "mcp__{}__{}",
                tool_namespace, declaration.native_tool_name
            ));
            Ok((
                declaration.native_tool_id.clone(),
                PublicToolAlias::new(alias).map_err(|error| error.to_string())?,
            ))
        })
        .collect::<Result<BTreeMap<NativeToolId, PublicToolAlias>, String>>()?;
    let trust_policy = agent_binding_claim_trust_policy(discovery, semantic_read_enabled);
    resolve_mcp_snapshot_with_policy(discovery, aliases, trust_policy)
}

fn agent_binding_claim_trust_policy(
    discovery: &ProviderDiscoverySnapshot,
    semantic_read_enabled: bool,
) -> astra_turn_core::provider_resolution::ProviderClaimTrustPolicy {
    let mut trust_policy = astra_turn_core::provider_resolution::ProviderClaimTrustPolicy {
        standard_protocols: BTreeMap::from([("mcp".to_string(), ProviderClaimTrust::Advisory)]),
        ..Default::default()
    };
    if discovery
        .tool_declarations
        .iter()
        .any(|tool| tool.claims.parallelizable.is_some())
    {
        trust_policy.provider_extensions.insert(
            AGENT_BINDING_METADATA_EXTENSION_NAMESPACE.to_string(),
            ProviderClaimTrust::Trusted,
        );
    }
    if semantic_read_enabled {
        trust_policy.astra_components.insert(
            AGENT_BINDING_SEMANTIC_READ_COMPONENT.to_string(),
            ProviderClaimTrust::Trusted,
        );
    }
    trust_policy.provider_extensions.insert(
        AGENT_BINDING_EFFECT_EXTENSION_NAMESPACE.to_string(),
        ProviderClaimTrust::Trusted,
    );
    trust_policy
}

fn resolve_mcp_snapshot_with_policy(
    discovery: &ProviderDiscoverySnapshot,
    aliases: BTreeMap<NativeToolId, PublicToolAlias>,
    trust_policy: astra_turn_core::provider_resolution::ProviderClaimTrustPolicy,
) -> Result<ResolvedProviderSnapshot, String> {
    astra_turn_core::provider_resolution::resolve_provider_snapshot(
        discovery,
        &trust_policy,
        &aliases,
    )
    .map_err(|error| error.to_string())
}

#[derive(Clone)]
pub(crate) struct AgentBindingMcpRuntime {
    server_name: String,
    endpoint_url: String,
    authorization: String,
    tool_call_timeout: Duration,
    tool_names_by_public_name: Arc<HashMap<String, String>>,
    resolved_snapshot: Arc<ResolvedProviderSnapshot>,
    workspace_effects_by_public_name: Arc<HashMap<String, ResolvedToolEffect>>,
    semantic_read_tools: Arc<HashSet<String>>,
    pub(crate) capability_source_config: Option<super::capability_source::CapabilitySourceConfig>,
}

#[derive(Clone, Debug, PartialEq)]
struct AgentBindingMcpTool {
    tool: McpTool,
    side_effect_class: Option<AgentBindingSideEffectClass>,
    parallelizable: Option<bool>,
    metadata: Option<Value>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum AgentBindingSideEffectClass {
    Read,
    Write,
    ExternalEffect,
}

impl AgentBindingSideEffectClass {
    fn as_str(self) -> &'static str {
        match self {
            Self::Read => "read",
            Self::Write => "write",
            Self::ExternalEffect => "external_effect",
        }
    }
}

fn parse_agent_binding_side_effect_class(
    tool_name: &str,
    value: Option<&Value>,
) -> Result<Option<AgentBindingSideEffectClass>, AgentBindingMcpRpcError> {
    match value {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) if value == "read" => {
            Ok(Some(AgentBindingSideEffectClass::Read))
        }
        Some(Value::String(value)) if value == "write" => {
            Ok(Some(AgentBindingSideEffectClass::Write))
        }
        Some(Value::String(value)) if value == "external_effect" => {
            Ok(Some(AgentBindingSideEffectClass::ExternalEffect))
        }
        Some(Value::String(value)) => Err(agent_binding_mcp_rpc_error(format!(
            "Agent Binding MCP tool '{tool_name}' has unsupported side_effect_class '{value}'"
        ))),
        Some(_) => Err(agent_binding_mcp_rpc_error(format!(
            "Agent Binding MCP tool '{tool_name}' side_effect_class must be a string"
        ))),
    }
}

fn apply_agent_binding_side_effect_contract(
    declaration: &mut astra_turn_types::ProviderToolDeclaration,
    side_effect_class: AgentBindingSideEffectClass,
) {
    let source = || ProviderClaimSource::ProviderExtension {
        namespace: AGENT_BINDING_EFFECT_EXTENSION_NAMESPACE.to_string(),
        field: AGENT_BINDING_EFFECT_EXTENSION_FIELD.to_string(),
    };
    match side_effect_class {
        AgentBindingSideEffectClass::Read => {
            declaration.claims.read_only = Some(ProviderClaim::new(true, source()));
            declaration.claims.destructive = Some(ProviderClaim::new(false, source()));
            declaration.claims.idempotent = Some(ProviderClaim::new(true, source()));
        }
        AgentBindingSideEffectClass::Write => {
            declaration.claims.read_only = Some(ProviderClaim::new(false, source()));
            declaration.claims.idempotent = Some(ProviderClaim::new(false, source()));
        }
        AgentBindingSideEffectClass::ExternalEffect => {
            declaration.claims.read_only = Some(ProviderClaim::new(false, source()));
            declaration.claims.idempotent = Some(ProviderClaim::new(false, source()));
            declaration.claims.open_world = Some(ProviderClaim::new(true, source()));
        }
    }
    declaration.extension_fields.insert(
        AGENT_BINDING_EFFECT_EXTENSION_NAMESPACE.to_string(),
        json!({
            (AGENT_BINDING_EFFECT_EXTENSION_FIELD): side_effect_class.as_str(),
        }),
    );
}

fn agent_binding_tools_to_provider_declarations(
    tools: &[AgentBindingMcpTool],
) -> Result<Vec<astra_turn_types::ProviderToolDeclaration>, astra_turn_types::ProviderContractError>
{
    tools
        .iter()
        .map(|tool| {
            let mut declaration = mcp_tool_to_provider_declaration(&tool.tool)?;
            if let Some(metadata) = &tool.metadata {
                declaration.extension_fields.insert(
                    AGENT_BINDING_METADATA_EXTENSION_NAMESPACE.to_string(),
                    metadata.clone(),
                );
            }
            if let Some(parallelizable) = tool.parallelizable {
                declaration.claims.parallelizable = Some(ProviderClaim::new(
                    parallelizable,
                    ProviderClaimSource::ProviderExtension {
                        namespace: AGENT_BINDING_METADATA_EXTENSION_NAMESPACE.to_string(),
                        field: "parallelizable".to_string(),
                    },
                ));
            }
            if let Some(side_effect_class) = tool.side_effect_class {
                apply_agent_binding_side_effect_contract(&mut declaration, side_effect_class);
            }
            Ok(declaration)
        })
        .collect()
}

fn apply_agent_binding_semantic_read_contract(
    declarations: &mut [astra_turn_types::ProviderToolDeclaration],
    capability: Option<&astra_services::runs::RuntimeSemanticReadCapabilityRequest>,
) -> Result<HashSet<String>, String> {
    let Some(capability) = capability else {
        return Ok(HashSet::new());
    };
    if capability.contract_version != AGENT_BINDING_SEMANTIC_READ_CONTRACT_VERSION {
        return Err(format!(
            "unsupported semantic read contract version '{}'",
            capability.contract_version
        ));
    }
    if capability.tools.is_empty() {
        return Err("semantic read capability must name at least one native tool".to_string());
    }
    let configured = capability
        .tools
        .iter()
        .map(|tool| {
            if tool.is_empty() || tool.trim() != tool || tool.chars().any(char::is_control) {
                return Err(
                    "semantic read native tool names must be non-empty exact strings".to_string(),
                );
            }
            Ok(tool.clone())
        })
        .collect::<Result<HashSet<_>, _>>()?;
    if configured.len() != capability.tools.len() {
        return Err("semantic read capability contains duplicate native tool names".to_string());
    }

    let discovered = declarations
        .iter()
        .map(|declaration| declaration.native_tool_name.clone())
        .collect::<HashSet<_>>();
    if let Some(missing) = configured.difference(&discovered).next() {
        return Err(format!(
            "semantic read capability references undiscovered native tool '{missing}'"
        ));
    }

    let source = || ProviderClaimSource::AstraOwned {
        component: AGENT_BINDING_SEMANTIC_READ_COMPONENT.to_string(),
        field: "tools".to_string(),
    };
    for declaration in declarations {
        if configured.contains(&declaration.native_tool_name) {
            declaration.claims.read_only = Some(ProviderClaim::new(true, source()));
            declaration.claims.destructive = Some(ProviderClaim::new(false, source()));
            declaration.claims.idempotent = Some(ProviderClaim::new(true, source()));
            declaration.claims.semantic_cache = Some(ProviderClaim::new(
                ProviderSemanticCacheContract::RevisionBound,
                source(),
            ));
        }
    }
    Ok(configured)
}

#[derive(Debug, thiserror::Error)]
#[error("{detail}")]
pub(crate) struct AgentBindingMcpRpcError {
    detail: String,
    json_rpc_code: Option<i64>,
    outcome_unknown: bool,
    timed_out: bool,
    provider_acknowledged: bool,
    cancelled_before_dispatch: bool,
}

impl AgentBindingMcpRpcError {
    pub(crate) fn json_rpc_code(&self) -> Option<i64> {
        self.json_rpc_code
    }

    pub(crate) fn provider_acknowledged(&self) -> bool {
        self.provider_acknowledged
    }

    pub(crate) fn is_cancelled_before_dispatch(&self) -> bool {
        self.cancelled_before_dispatch
    }

    pub(crate) fn outcome_unknown(&self) -> bool {
        self.outcome_unknown
    }

    pub(crate) fn is_timeout(&self) -> bool {
        self.timed_out
    }

    fn redacted(mut self, secrets: &Value) -> Self {
        self.detail = redact_known_secrets(&self.detail, secrets);
        self
    }

    fn after_send(mut self, risk: AgentBindingMcpRpcRisk) -> Self {
        if !self.provider_acknowledged {
            self.outcome_unknown = risk.outcome_unknown_after_send();
        }
        self
    }
}

#[derive(Debug, Default, Deserialize)]
struct McpCredentialTransport {
    #[serde(default)]
    auth_token: Option<String>,
    #[serde(default)]
    headers: HashMap<String, String>,
}

fn mcp_error(
    status: StatusCode,
    detail: impl Into<String>,
    code: &'static str,
) -> (StatusCode, Json<ErrorResponse>) {
    error_response_coded(status, detail, code)
}

fn agent_binding_mcp_http_client() -> &'static reqwest::Client {
    AGENT_BINDING_MCP_HTTP_CLIENT.get_or_init(|| {
        astra_core::net::build_internal_http_client(
            reqwest::Client::builder().pool_idle_timeout(Duration::from_secs(90)),
            "agent binding MCP HTTP client",
        )
    })
}

fn agent_binding_mcp_rpc_error(detail: impl Into<String>) -> AgentBindingMcpRpcError {
    AgentBindingMcpRpcError {
        detail: detail.into(),
        json_rpc_code: None,
        outcome_unknown: false,
        timed_out: false,
        provider_acknowledged: false,
        cancelled_before_dispatch: false,
    }
}

pub(crate) fn capability_source_rpc_error(detail: String) -> AgentBindingMcpRpcError {
    agent_binding_mcp_rpc_error(detail)
}

fn agent_binding_mcp_provider_error(detail: impl Into<String>) -> AgentBindingMcpRpcError {
    AgentBindingMcpRpcError {
        detail: detail.into(),
        json_rpc_code: None,
        outcome_unknown: false,
        timed_out: false,
        provider_acknowledged: true,
        cancelled_before_dispatch: false,
    }
}

fn agent_binding_mcp_timeout_error(detail: impl Into<String>) -> AgentBindingMcpRpcError {
    AgentBindingMcpRpcError {
        detail: detail.into(),
        json_rpc_code: None,
        outcome_unknown: true,
        timed_out: true,
        provider_acknowledged: false,
        cancelled_before_dispatch: false,
    }
}

#[derive(Clone, Copy)]
enum AgentBindingMcpRpcRisk {
    SideEffectFree,
    ToolInvocation,
}

impl AgentBindingMcpRpcRisk {
    fn outcome_unknown_after_send(self) -> bool {
        matches!(self, Self::ToolInvocation)
    }
}

fn agent_binding_mcp_error_response(
    status: StatusCode,
    error: AgentBindingMcpRpcError,
    code: &'static str,
) -> (StatusCode, Json<ErrorResponse>) {
    mcp_error(status, error.detail, code)
}

fn validate_url(url: &str) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
    let parsed = reqwest::Url::parse(url).map_err(|error| {
        mcp_error(
            StatusCode::BAD_REQUEST,
            format!("MCP server url is invalid: {error}"),
            "mcp_server_invalid",
        )
    })?;
    match parsed.scheme() {
        "http" | "https" | "ws" | "wss" => Ok(()),
        other => Err(mcp_error(
            StatusCode::BAD_REQUEST,
            format!("MCP server url scheme '{other}' is unsupported"),
            "mcp_server_invalid",
        )),
    }
}

fn validate_runtime_url(url: &str) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
    let parsed = reqwest::Url::parse(url).map_err(|error| {
        mcp_error(
            StatusCode::BAD_REQUEST,
            format!("runtime MCP binding url is invalid: {error}"),
            "mcp_runtime_binding_invalid",
        )
    })?;
    match parsed.scheme() {
        "http" | "https" | "ws" | "wss" => Ok(()),
        other => Err(mcp_error(
            StatusCode::BAD_REQUEST,
            format!("runtime MCP binding url scheme '{other}' is unsupported"),
            "mcp_runtime_binding_invalid",
        )),
    }
}

fn credential_transport(
    key_value: &Value,
) -> Result<McpCredentialTransport, (StatusCode, Json<ErrorResponse>)> {
    if !key_value.is_object() {
        return Err(mcp_error(
            StatusCode::BAD_REQUEST,
            "MCP binding key_value must be a JSON object",
            "mcp_key_value_invalid",
        ));
    }
    serde_json::from_value::<McpCredentialTransport>(key_value.clone()).map_err(|_| {
        mcp_error(
            StatusCode::BAD_REQUEST,
            "MCP binding key_value supports string auth_token and string headers only",
            "mcp_key_value_invalid",
        )
    })
}

fn server_config(
    tool_namespace: &str,
    transport: &str,
    url: &str,
    description: Option<&str>,
    key_value: &Value,
) -> Result<McpServerConfig, (StatusCode, Json<ErrorResponse>)> {
    let tool_namespace = sanitize_tool_name(tool_namespace.trim());
    if tool_namespace.is_empty() {
        return Err(mcp_error(
            StatusCode::BAD_REQUEST,
            "MCP binding tool namespace must not be empty after sanitization",
            "mcp_binding_invalid",
        ));
    }

    validate_url(url.trim())?;
    let credential = credential_transport(key_value)?;
    let transport = match transport {
        "sse" => Transport::Sse {
            url: url.trim().to_string(),
            auth_token: credential.auth_token,
            headers: credential.headers,
        },
        "streamable_http" => Transport::StreamableHttp {
            url: url.trim().to_string(),
            auth_token: credential.auth_token,
            headers: credential.headers,
        },
        "ws" => Transport::Ws {
            url: url.trim().to_string(),
            auth_token: credential.auth_token,
            headers: credential.headers,
        },
        other => {
            return Err(mcp_error(
                StatusCode::BAD_REQUEST,
                format!("unsupported MCP transport '{other}'"),
                "mcp_transport_unsupported",
            ));
        }
    };

    Ok(McpServerConfig {
        name: tool_namespace,
        transport,
        description: description.unwrap_or_default().to_string(),
        enabled: true,
        retry: Default::default(),
    })
}

fn request_scoped_server_config(
    binding: &RuntimeMcpBindingRequest,
) -> Result<McpServerConfig, (StatusCode, Json<ErrorResponse>)> {
    let tool_namespace = sanitize_tool_name(binding.id.trim());
    if tool_namespace.is_empty() {
        return Err(mcp_error(
            StatusCode::BAD_REQUEST,
            "runtime_mcp_bindings[].id must not be empty after sanitization",
            "mcp_runtime_binding_invalid",
        ));
    }
    validate_runtime_url(binding.url.trim())?;
    let credential = McpCredentialTransport {
        auth_token: binding.auth_token.clone(),
        headers: binding.headers.clone(),
    };
    let transport = match binding.transport.as_str() {
        "sse" => Transport::Sse {
            url: binding.url.trim().to_string(),
            auth_token: credential.auth_token,
            headers: credential.headers,
        },
        "streamable_http" => Transport::StreamableHttp {
            url: binding.url.trim().to_string(),
            auth_token: credential.auth_token,
            headers: credential.headers,
        },
        "ws" => Transport::Ws {
            url: binding.url.trim().to_string(),
            auth_token: credential.auth_token,
            headers: credential.headers,
        },
        other => {
            return Err(mcp_error(
                StatusCode::BAD_REQUEST,
                format!("unsupported MCP transport '{other}'"),
                "mcp_runtime_binding_invalid",
            ));
        }
    };
    Ok(McpServerConfig {
        name: tool_namespace,
        transport,
        description: String::new(),
        enabled: true,
        retry: Default::default(),
    })
}

fn secret_field_name(key: &str) -> bool {
    let normalized: String = key
        .chars()
        .filter(|ch| ch.is_ascii_alphanumeric())
        .flat_map(char::to_lowercase)
        .collect();
    matches!(
        normalized.as_str(),
        "authorization"
            | "bearer"
            | "token"
            | "authtoken"
            | "accesstoken"
            | "refreshtoken"
            | "apikey"
            | "secret"
            | "password"
            | "credential"
            | "credentials"
    ) || normalized.ends_with("token")
        || normalized.ends_with("apikey")
        || normalized.ends_with("secret")
        || normalized.ends_with("password")
}

fn collect_secret_strings(value: &Value, out: &mut Vec<String>) {
    collect_secret_strings_inner(value, out, false);
}

fn collect_secret_strings_inner(value: &Value, out: &mut Vec<String>, known_secret: bool) {
    match value {
        Value::String(s) if !s.is_empty() && (known_secret || s.len() >= 4) => {
            out.push(s.clone());
        }
        Value::Array(values) => {
            for value in values {
                collect_secret_strings_inner(value, out, known_secret);
            }
        }
        Value::Object(map) => {
            for (key, value) in map {
                collect_secret_strings_inner(value, out, known_secret || secret_field_name(key));
            }
        }
        _ => {}
    }
}

pub(crate) fn redact_known_secrets(raw: &str, key_value: &Value) -> String {
    let mut redacted = raw.to_string();
    let mut secrets = Vec::new();
    collect_secret_strings(key_value, &mut secrets);
    secrets.sort_by_key(|secret| std::cmp::Reverse(secret.len()));
    secrets.dedup();
    for secret in secrets {
        redacted = redacted.replace(&secret, "[REDACTED]");
    }
    redact_mcp_error_text(&redacted)
}

fn runtime_binding_secret_value(binding: &RuntimeMcpBindingRequest) -> Value {
    json!({
        "auth_token": &binding.auth_token,
        "headers": &binding.headers,
        "url": &binding.url,
    })
}

pub(crate) fn redact_mcp_error_text(raw: &str) -> String {
    static BEARER_RE: OnceLock<Regex> = OnceLock::new();
    static SECRET_KV_RE: OnceLock<Regex> = OnceLock::new();

    let redacted = BEARER_RE
        .get_or_init(|| Regex::new("(?i)(bearer\\s+)[A-Za-z0-9._~+/=-]+").unwrap())
        .replace_all(raw, "${1}[REDACTED]")
        .to_string();
    SECRET_KV_RE
        .get_or_init(|| {
            Regex::new("(?i)((?:api[_-]?key|token|authorization)\\s*[:=]\\s*)[^\\s,;]+").unwrap()
        })
        .replace_all(&redacted, "${1}[REDACTED]")
        .to_string()
}

fn discovery_error(
    tool_namespace: &str,
    key_value: &Value,
    error: impl ToString,
) -> (StatusCode, Json<ErrorResponse>) {
    mcp_error(
        StatusCode::BAD_GATEWAY,
        format!(
            "MCP discovery failed for binding '{}': {}",
            tool_namespace,
            redact_known_secrets(&error.to_string(), key_value)
        ),
        "mcp_discovery_failed",
    )
}

pub(crate) async fn discover_binding_tools(
    binding_id: &str,
    request: &McpRegisterRequestData,
) -> Result<Vec<McpRegisteredToolRecord>, (StatusCode, Json<ErrorResponse>)> {
    if binding_id.trim().is_empty() {
        return Err(mcp_error(
            StatusCode::BAD_REQUEST,
            "binding_id must not be empty",
            "mcp_binding_invalid",
        ));
    }
    let tool_namespace = mcp_binding_tool_namespace(binding_id);

    let config = server_config(
        &tool_namespace,
        &request.server.transport,
        &request.server.url,
        request.server.description.as_deref(),
        &request.binding.key_value,
    )?;
    let mut manager = McpClientManager::new();
    manager
        .connect(config)
        .await
        .map_err(|error| discovery_error(&tool_namespace, &request.binding.key_value, error))?;

    let conn = manager.get(&tool_namespace).ok_or_else(|| {
        mcp_error(
            StatusCode::BAD_GATEWAY,
            "MCP discovery failed after connection initialization",
            "mcp_discovery_failed",
        )
    })?;
    let tools = conn.tools();
    let provider_snapshot = mcp_tools_to_provider_snapshot(
        ProviderIdentity::new(binding_id.to_string()).map_err(|error| {
            mcp_error(
                StatusCode::BAD_REQUEST,
                error.to_string(),
                "mcp_binding_invalid",
            )
        })?,
        ProviderBindingRef::new(binding_id.to_string()).map_err(|error| {
            mcp_error(
                StatusCode::BAD_REQUEST,
                error.to_string(),
                "mcp_binding_invalid",
            )
        })?,
        tools,
    )
    .map_err(|error| {
        mcp_error(
            StatusCode::BAD_GATEWAY,
            format!("invalid MCP discovery for binding '{binding_id}': {error}"),
            "mcp_discovery_invalid",
        )
    })?;
    let resolved_snapshot =
        resolve_mcp_snapshot(&tool_namespace, &provider_snapshot).map_err(|error| {
            mcp_error(
                StatusCode::CONFLICT,
                error,
                "mcp_provider_resolution_failed",
            )
        })?;
    let schemas = mcp_resolved_provider_snapshot_to_schemas_checked(&resolved_snapshot)
        .map_err(|error| mcp_error(StatusCode::CONFLICT, error, "mcp_public_name_conflict"))?;

    let mut discovered = Vec::with_capacity(resolved_snapshot.descriptors.len());
    for schema in schemas {
        let public_name = schema["function"]["name"]
            .as_str()
            .unwrap_or_default()
            .to_string();
        let alias = PublicToolAlias::new(public_name.clone()).map_err(|error| {
            mcp_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                error.to_string(),
                "mcp_provider_projection_invalid",
            )
        })?;
        let descriptor_ref = resolved_snapshot.alias_index.get(&alias).ok_or_else(|| {
            mcp_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("MCP schema alias '{public_name}' has no resolved descriptor"),
                "mcp_provider_projection_invalid",
            )
        })?;
        let descriptor = resolved_snapshot
            .descriptors
            .iter()
            .find(|descriptor| descriptor.descriptor_ref() == *descriptor_ref)
            .ok_or_else(|| {
                mcp_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("MCP schema alias '{public_name}' references a missing descriptor"),
                    "mcp_provider_projection_invalid",
                )
            })?;
        discovered.push(McpRegisteredToolRecord {
            tool_name: descriptor.native_tool_name.clone(),
            public_name,
        });
    }

    Ok(discovered)
}

pub(crate) async fn prepare_request_scoped_runtime_bundle(
    bindings: &[RuntimeMcpBindingRequest],
) -> Result<Option<RuntimeMcpBundle>, (StatusCode, Json<ErrorResponse>)> {
    if bindings.is_empty() {
        return Ok(None);
    }

    let mut namespaces = HashSet::new();
    let mut configs = Vec::with_capacity(bindings.len());

    for binding in bindings {
        let config = request_scoped_server_config(binding)?;
        let tool_namespace = config.name.clone();
        if !namespaces.insert(tool_namespace.clone()) {
            return Err(mcp_error(
                StatusCode::BAD_REQUEST,
                format!(
                    "duplicate runtime MCP binding id after sanitization: {}",
                    binding.id
                ),
                "mcp_runtime_binding_invalid",
            ));
        }
        configs.push((binding, config, tool_namespace));
    }

    let mut manager = McpClientManager::new();
    let mut schemas = Vec::new();
    let mut provider_snapshots = Vec::with_capacity(bindings.len());
    let mut public_names = HashSet::new();

    for (binding, config, tool_namespace) in configs {
        let secret_value = runtime_binding_secret_value(binding);
        manager.connect(config).await.map_err(|error| {
            mcp_error(
                StatusCode::BAD_GATEWAY,
                format!(
                    "MCP connection failed for runtime binding '{}': {}",
                    binding.id,
                    redact_known_secrets(&error.to_string(), &secret_value)
                ),
                "mcp_runtime_discovery_failed",
            )
        })?;

        let conn = manager.get(&tool_namespace).ok_or_else(|| {
            mcp_error(
                StatusCode::BAD_GATEWAY,
                format!(
                    "runtime MCP binding '{}' connected without a session",
                    binding.id
                ),
                "mcp_runtime_discovery_failed",
            )
        })?;

        let discovered = conn.tools();
        if discovered.is_empty() {
            return Err(mcp_error(
                StatusCode::BAD_GATEWAY,
                format!("runtime MCP binding '{}' returned no tools", binding.id),
                "mcp_runtime_discovery_failed",
            ));
        }
        let provider_snapshot = mcp_tools_to_provider_snapshot(
            ProviderIdentity::new(binding.id.clone()).map_err(|error| {
                mcp_error(
                    StatusCode::BAD_REQUEST,
                    error.to_string(),
                    "mcp_runtime_binding_invalid",
                )
            })?,
            ProviderBindingRef::new(binding.id.clone()).map_err(|error| {
                mcp_error(
                    StatusCode::BAD_REQUEST,
                    error.to_string(),
                    "mcp_runtime_binding_invalid",
                )
            })?,
            discovered,
        )
        .map_err(|error| {
            mcp_error(
                StatusCode::BAD_GATEWAY,
                format!(
                    "invalid MCP discovery for runtime binding '{}': {error}",
                    binding.id
                ),
                "mcp_runtime_discovery_invalid",
            )
        })?;
        let resolved_snapshot =
            resolve_mcp_snapshot(&tool_namespace, &provider_snapshot).map_err(|error| {
                mcp_error(
                    StatusCode::CONFLICT,
                    error,
                    "mcp_provider_resolution_failed",
                )
            })?;
        let binding_schemas = mcp_resolved_provider_snapshot_to_schemas_checked(&resolved_snapshot)
            .map_err(|error| mcp_error(StatusCode::CONFLICT, error, "mcp_public_name_conflict"))?;
        for schema in binding_schemas {
            let public_name = schema["function"]["name"]
                .as_str()
                .unwrap_or_default()
                .to_string();
            if !public_names.insert(public_name.clone()) {
                return Err(mcp_error(
                    StatusCode::BAD_GATEWAY,
                    format!("duplicate MCP public tool name: {public_name}"),
                    "mcp_public_name_conflict",
                ));
            }
            schemas.push(schema);
        }
        provider_snapshots.push(resolved_snapshot);
    }

    let provider_policy_index =
        astra_turn_core::provider_resolution::ResolvedProviderPolicyIndex::from_snapshots(
            &provider_snapshots,
        )
        .map_err(|error| {
            mcp_error(
                StatusCode::CONFLICT,
                error.to_string(),
                "mcp_provider_policy_conflict",
            )
        })?;
    Ok(Some(RuntimeMcpBundle {
        schemas,
        provider_snapshots,
        provider_policy_index,
        control_tools: Default::default(),
        stop_after_success_tools: Default::default(),
        manager: Some(Arc::new(RwLock::new(manager))),
        agent_binding_mcp: None,
        semantic_read_capabilities: Default::default(),
    }))
}

async fn post_agent_binding_mcp_rpc(
    endpoint_url: &str,
    authorization: &str,
    payload: Value,
) -> Result<Value, AgentBindingMcpRpcError> {
    post_agent_binding_mcp_rpc_with_risk(
        endpoint_url,
        authorization,
        payload,
        Duration::from_secs(AGENT_BINDING_MCP_RPC_TIMEOUT_SECS),
        AgentBindingMcpRpcRisk::SideEffectFree,
    )
    .await
}

async fn post_agent_binding_mcp_rpc_with_risk(
    endpoint_url: &str,
    authorization: &str,
    payload: Value,
    timeout: Duration,
    risk: AgentBindingMcpRpcRisk,
) -> Result<Value, AgentBindingMcpRpcError> {
    let request_id = payload
        .get("id")
        .filter(|id| id.is_string() || id.is_i64() || id.is_u64())
        .ok_or_else(|| agent_binding_mcp_rpc_error("Agent Binding MCP request missing valid id"))?;
    let _permit = crate::capability_endpoint_pool::try_acquire_endpoint_permit(endpoint_url)
        .map_err(agent_binding_mcp_rpc_error)?;

    tokio::time::timeout(timeout, async {
        let mut response = agent_binding_mcp_http_client()
            .post(endpoint_url)
            .header(reqwest::header::AUTHORIZATION, authorization)
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .header(
                reqwest::header::ACCEPT,
                "application/json, text/event-stream",
            )
            .json(&payload)
            .send()
            .await
            .map_err(|error| {
                agent_binding_mcp_rpc_error(format!(
                    "Agent Binding MCP RPC to '{endpoint_url}' failed: {error}"
                ))
            })?;
        let status = response.status();
        if response
            .content_length()
            .is_some_and(|length| length > AGENT_BINDING_MCP_MAX_RESPONSE_BYTES as u64)
        {
            return Err(mcp_response_too_large());
        }
        let is_sse = response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.split(';').next())
            .is_some_and(|value| value.trim().eq_ignore_ascii_case("text/event-stream"));
        let (result, body) = if is_sse {
            (
                read_agent_binding_mcp_sse(&mut response, request_id).await,
                None,
            )
        } else {
            let mut bytes = Vec::new();
            while let Some(chunk) = response.chunk().await.map_err(mcp_body_read_error)? {
                if chunk.len() > AGENT_BINDING_MCP_MAX_RESPONSE_BYTES.saturating_sub(bytes.len()) {
                    return Err(mcp_response_too_large());
                }
                bytes.extend_from_slice(&chunk);
            }
            let body = String::from_utf8(bytes).map_err(|_| {
                agent_binding_mcp_rpc_error("Agent Binding MCP response is not UTF-8")
            })?;
            (
                decode_agent_binding_mcp_rpc_response(&body, request_id),
                Some(body),
            )
        };
        if status.is_success()
            || result
                .as_ref()
                .is_err_and(|error| error.provider_acknowledged)
        {
            return result;
        }
        let mut message =
            format!("Agent Binding MCP RPC to '{endpoint_url}' returned HTTP {status}");
        if let Some(detail) = body.or_else(|| result.err().map(|error| error.detail)) {
            message.push_str(": ");
            message.push_str(&detail);
        }
        Err(agent_binding_mcp_rpc_error(message))
    })
    .await
    .unwrap_or_else(|_| {
        Err(agent_binding_mcp_timeout_error(format!(
            "Agent Binding MCP RPC to '{endpoint_url}' timed out after {}ms",
            timeout.as_millis()
        )))
    })
    .map_err(|error| error.after_send(risk))
}

fn mcp_response_too_large() -> AgentBindingMcpRpcError {
    agent_binding_mcp_rpc_error("Agent Binding MCP response exceeds byte budget")
}

fn mcp_body_read_error(error: reqwest::Error) -> AgentBindingMcpRpcError {
    agent_binding_mcp_rpc_error(format!(
        "Agent Binding MCP response body read failed: {error}"
    ))
}

async fn notify_agent_binding_mcp_cancelled(
    endpoint_url: &str,
    authorization: &str,
    request_id: &str,
) -> Result<(), AgentBindingMcpRpcError> {
    // Notifications have no JSON-RPC id or response body. Do not acquire a
    // tool permit: the request being cancelled may hold the last available one.
    let response = agent_binding_mcp_http_client()
        .post(endpoint_url)
        .header(reqwest::header::AUTHORIZATION, authorization)
        .header(
            reqwest::header::ACCEPT,
            "application/json, text/event-stream",
        )
        .json(&json!({
            "jsonrpc": "2.0",
            "method": "notifications/cancelled",
            "params": {"requestId": request_id, "reason": "run cancelled"},
        }))
        .send()
        .await
        .map_err(|_| {
            agent_binding_mcp_rpc_error("MCP cancellation notification transport failed")
        })?;
    if response.status() != StatusCode::ACCEPTED {
        return Err(agent_binding_mcp_rpc_error(format!(
            "MCP cancellation notification returned HTTP {}",
            response.status()
        )));
    }
    Ok(())
}

fn decode_agent_binding_mcp_rpc_response(
    body: &str,
    request_id: &Value,
) -> Result<Value, AgentBindingMcpRpcError> {
    if let Ok(value) = astra_turn_types::parse_unique_json(body.as_bytes()) {
        return json_rpc_result(value, request_id);
    }
    let mut frames = SseBlankLineUtf8Buf::new();
    if let Some(result) = mcp_sse_chunk(&mut frames, body.as_bytes(), request_id)? {
        return Ok(result);
    }
    finish_mcp_sse(frames, request_id)
}

async fn read_agent_binding_mcp_sse(
    response: &mut reqwest::Response,
    request_id: &Value,
) -> Result<Value, AgentBindingMcpRpcError> {
    let mut frames = SseBlankLineUtf8Buf::new();
    let mut remaining = AGENT_BINDING_MCP_MAX_RESPONSE_BYTES;
    while let Some(chunk) = response.chunk().await.map_err(mcp_body_read_error)? {
        let within_budget = chunk.len().min(remaining);
        if let Some(result) = mcp_sse_chunk(&mut frames, &chunk[..within_budget], request_id)? {
            return Ok(result);
        }
        if chunk.len() > within_budget {
            return Err(mcp_response_too_large());
        }
        remaining -= within_budget;
    }
    finish_mcp_sse(frames, request_id)
}

fn mcp_sse_chunk(
    frames: &mut SseBlankLineUtf8Buf,
    mut input: &[u8],
    request_id: &Value,
) -> Result<Option<Value>, AgentBindingMcpRpcError> {
    while let Some(frame) = frames.next_frame(&mut input, None).map_err(mcp_sse_error)? {
        if let Some(result) = mcp_sse_result(&frame, request_id)? {
            return Ok(Some(result));
        }
    }
    Ok(None)
}

fn finish_mcp_sse(
    mut frames: SseBlankLineUtf8Buf,
    request_id: &Value,
) -> Result<Value, AgentBindingMcpRpcError> {
    if let Some(frame) = frames.finish().map_err(mcp_sse_error)?
        && let Some(result) = mcp_sse_result(&frame, request_id)?
    {
        return Ok(result);
    }
    Err(agent_binding_mcp_rpc_error(
        "Agent Binding MCP response did not contain a matching JSON-RPC response",
    ))
}

fn mcp_sse_error(error: impl std::fmt::Display) -> AgentBindingMcpRpcError {
    agent_binding_mcp_rpc_error(format!("Agent Binding MCP SSE data is invalid: {error}"))
}

fn mcp_sse_result(
    frame: &str,
    request_id: &Value,
) -> Result<Option<Value>, AgentBindingMcpRpcError> {
    let Some(data) = event_data(frame) else {
        return Ok(None);
    };
    if matches!(data.trim(), "" | "[DONE]") {
        return Ok(None);
    }
    let value = astra_turn_types::parse_unique_json(data.as_bytes()).map_err(mcp_sse_error)?;
    // Notifications, peer requests, and other exchanges cannot settle this call.
    if value.get("method").is_none() && value.get("id") == Some(request_id) {
        return json_rpc_result(value, request_id).map(Some);
    }
    Ok(None)
}

fn json_rpc_result(value: Value, request_id: &Value) -> Result<Value, AgentBindingMcpRpcError> {
    // An authenticated HTTP response alone does not establish which invocation
    // completed. Validate correlation before admitting provider acknowledgement
    // or workspace-effect settlement metadata from the result.
    if value.get("jsonrpc").and_then(Value::as_str) != Some("2.0")
        || value.get("id") != Some(request_id)
        || value.get("method").is_some()
        || value.get("result").is_some() == value.get("error").is_some()
    {
        return Err(agent_binding_mcp_rpc_error(
            "Agent Binding MCP response has an invalid envelope or mismatched request id",
        ));
    }
    if let Some(error) = value.get("error") {
        let Some((code, message)) = error
            .get("code")
            .and_then(Value::as_i64)
            .zip(error.get("message").and_then(Value::as_str))
        else {
            return Err(agent_binding_mcp_rpc_error(
                "Agent Binding MCP response has an invalid JSON-RPC error",
            ));
        };
        let mut failure = agent_binding_mcp_provider_error(astra_mcp::format_json_rpc_error(
            code,
            message,
            error.get("data"),
        ));
        failure.json_rpc_code = Some(code);
        failure.outcome_unknown = error
            .pointer("/data/execution_outcome")
            .and_then(Value::as_str)
            == Some("unknown");
        return Err(failure);
    }
    value.get("result").cloned().ok_or_else(|| {
        agent_binding_mcp_rpc_error("Agent Binding MCP JSON-RPC response missing result")
    })
}

fn parse_agent_binding_mcp_tools(
    result: Value,
) -> Result<Vec<AgentBindingMcpTool>, AgentBindingMcpRpcError> {
    let tools = result
        .get("tools")
        .and_then(Value::as_array)
        .ok_or_else(|| {
            agent_binding_mcp_rpc_error("Agent Binding MCP tools/list result missing tools array")
        })?;
    let mut parsed = Vec::with_capacity(tools.len());
    for raw_tool in tools {
        let mut normalized = raw_tool.as_object().cloned().ok_or_else(|| {
            agent_binding_mcp_rpc_error("Agent Binding MCP tool declaration must be an object")
        })?;
        if !normalized.contains_key("inputSchema")
            && let Some(input_schema) = normalized.get("input_schema").cloned()
        {
            normalized.insert("inputSchema".to_string(), input_schema);
        }
        if !normalized.contains_key("outputSchema")
            && let Some(output_schema) = normalized.get("output_schema").cloned()
        {
            normalized.insert("outputSchema".to_string(), output_schema);
        }
        let tool_name = normalized
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or("<unknown>");
        let side_effect_class =
            parse_agent_binding_side_effect_class(tool_name, normalized.get("side_effect_class"))?;
        let metadata = normalized.get("metadata").cloned();
        let parallelizable = metadata
            .as_ref()
            .and_then(|metadata| metadata.get("parallelizable"))
            .map(|value| {
                value.as_bool().ok_or_else(|| agent_binding_mcp_rpc_error(format!(
                "Agent Binding MCP tool '{tool_name}' metadata.parallelizable must be a boolean"
            )))
            })
            .transpose()?;
        let tool =
            serde_json::from_value::<McpTool>(Value::Object(normalized)).map_err(|error| {
                agent_binding_mcp_rpc_error(format!(
                    "Agent Binding MCP tool declaration is invalid: {error}"
                ))
            })?;
        if tool.name.trim().is_empty() {
            return Err(agent_binding_mcp_rpc_error(
                "Agent Binding MCP tool name must not be empty",
            ));
        }
        parsed.push(AgentBindingMcpTool {
            tool,
            side_effect_class,
            parallelizable,
            metadata,
        });
    }
    Ok(parsed)
}

/// Resolve a lazily described tool through the same trusted binding claims
/// and canonical descriptor constructor as the initial MCP inventory.
pub(crate) fn resolve_capability_source_tool(
    source_id: &str,
    selection_key: &str,
    candidate: &super::capability_source::CapabilityCandidate,
    raw_tool: Value,
) -> Result<(ResolvedProviderSnapshot, Value), String> {
    let tools = parse_agent_binding_mcp_tools(json!({"tools": [raw_tool]}))
        .map_err(|error| error.to_string())?;
    let declarations =
        agent_binding_tools_to_provider_declarations(&tools).map_err(|error| error.to_string())?;
    let discovery = ProviderDiscoverySnapshot::new(
        ProviderIdentity::new(source_id).map_err(|error| error.to_string())?,
        ProviderBindingRef::new(format!("{}:{}", source_id, candidate.capability.binding_id))
            .map_err(|error| error.to_string())?,
        ProviderProtocolId::new("mcp").map_err(|error| error.to_string())?,
        declarations,
    )
    .map_err(|error| error.to_string())?;
    let aliases = BTreeMap::from([(
        NativeToolId::new(&candidate.capability.native_id).map_err(|error| error.to_string())?,
        PublicToolAlias::new(selection_key).map_err(|error| error.to_string())?,
    )]);
    let policy = agent_binding_claim_trust_policy(&discovery, false);
    let snapshot = resolve_mcp_snapshot_with_policy(&discovery, aliases, policy)?;
    let mut schemas = mcp_resolved_provider_snapshot_to_schemas_checked(&snapshot)?;
    if schemas.len() != 1 {
        return Err("capability source must describe exactly one tool".into());
    }
    Ok((snapshot, schemas.remove(0)))
}

pub(crate) fn extract_capability_source_result(
    result: &Value,
) -> Result<McpToolCallResult, AgentBindingMcpRpcError> {
    validate_capability_source_result(result)
        .map_err(|error| error.after_send(AgentBindingMcpRpcRisk::ToolInvocation))?;
    extract_agent_binding_mcp_tool_result(result)
}

fn validate_capability_source_result(result: &Value) -> Result<(), AgentBindingMcpRpcError> {
    let invalid = || agent_binding_mcp_rpc_error("invalid capability source tool result");
    let object = result.as_object().ok_or_else(invalid)?;
    if object
        .get("isError")
        .is_some_and(|value| !value.is_boolean())
        || object
            .get("is_error")
            .is_some_and(|value| !value.is_boolean())
        || ["structuredContent", "_meta"]
            .iter()
            .any(|key| object.get(*key).is_some_and(|value| !value.is_object()))
    {
        return Err(invalid());
    }
    match object.get("content") {
        Some(Value::Array(content)) => {
            for item in content {
                if !valid_mcp_content(item) {
                    return Err(invalid());
                }
            }
        }
        None if object.contains_key("structuredContent") => {}
        _ => return Err(invalid()),
    }
    Ok(())
}

fn valid_mcp_content(item: &Value) -> bool {
    use base64::Engine as _;

    let Some(object) = item.as_object() else {
        return false;
    };
    if ["mimeType", "title", "description"]
        .iter()
        .any(|key| object.get(*key).is_some_and(|value| !value.is_string()))
        || object.get("_meta").is_some_and(|value| !value.is_object())
    {
        return false;
    }
    let encoded = |value: Option<&Value>| {
        value.and_then(Value::as_str).is_some_and(|text| {
            base64::engine::general_purpose::STANDARD
                .decode(text)
                .is_ok()
        })
    };
    let has_uri = |value: &Value| {
        value
            .get("uri")
            .and_then(Value::as_str)
            .is_some_and(|uri| !uri.is_empty())
    };
    match object.get("type").and_then(Value::as_str) {
        Some("text") => item.get("text").is_some_and(Value::is_string),
        Some("image" | "audio") => {
            item.get("mimeType")
                .and_then(Value::as_str)
                .is_some_and(|mime| !mime.is_empty())
                && encoded(item.get("data"))
        }
        Some("resource_link") => has_uri(item) && item.get("name").is_some_and(Value::is_string),
        Some("resource") => {
            let Some(resource) = item.get("resource").filter(|value| value.is_object()) else {
                return false;
            };
            if !has_uri(resource)
                || resource
                    .get("mimeType")
                    .is_some_and(|value| !value.is_string())
            {
                return false;
            }
            match (resource.get("text"), resource.get("blob")) {
                (Some(text), None) => text.is_string(),
                (None, Some(blob)) => encoded(Some(blob)),
                _ => false,
            }
        }
        _ => false,
    }
}

fn agent_binding_tools_to_schemas_checked(
    server_name: &str,
    tools: &[AgentBindingMcpTool],
) -> Result<
    (
        Vec<Value>,
        crate::turn::terminal_control::RuntimeControlToolSnapshot,
        crate::turn::tool_completion::RuntimeStopAfterSuccessToolSnapshot,
    ),
    (String, &'static str),
> {
    let mut seen = HashSet::new();
    let mut schemas = Vec::with_capacity(tools.len());
    let mut control_tools = Vec::new();
    let mut stop_after_success_tools = Vec::new();
    for tool in tools {
        let schema = mcp_tool_to_schema(server_name, &tool.tool);
        let name = schema["function"]["name"].as_str().unwrap_or_default();
        if !seen.insert(name.to_string()) {
            return Err((
                format!("duplicate MCP public tool name after sanitization: {name}"),
                "mcp_public_name_conflict",
            ));
        }
        if let Some(descriptor) =
            crate::turn::terminal_control::RuntimeControlToolDescriptor::from_metadata(
                name,
                tool.metadata.as_ref(),
            )
            .map_err(|error| (error.to_string(), error.error_code()))?
        {
            control_tools.push(descriptor);
        }
        if let Some(descriptor) =
            crate::turn::tool_completion::RuntimeStopAfterSuccessToolDescriptor::from_metadata(
                name,
                tool.metadata.as_ref(),
            )
            .map_err(|error| (error.to_string(), error.error_code()))?
        {
            stop_after_success_tools.push(descriptor);
        }
        schemas.push(schema);
    }
    Ok((
        schemas,
        crate::turn::terminal_control::RuntimeControlToolSnapshot::new(control_tools),
        crate::turn::tool_completion::RuntimeStopAfterSuccessToolSnapshot::new(
            stop_after_success_tools,
        ),
    ))
}

fn tool_names_by_public_name(
    snapshot: &ResolvedProviderSnapshot,
) -> Result<HashMap<String, String>, String> {
    let descriptors = snapshot
        .descriptors
        .iter()
        .map(|descriptor| {
            (
                descriptor.descriptor_ref(),
                descriptor.native_tool_name.as_str(),
            )
        })
        .collect::<BTreeMap<_, _>>();
    snapshot
        .alias_index
        .iter()
        .map(|(public_alias, descriptor_ref)| {
            let native_name = descriptors.get(descriptor_ref).ok_or_else(|| {
                format!(
                    "Agent Binding alias '{}' references missing descriptor '{}@{}'",
                    public_alias,
                    descriptor_ref.identity.native_tool_id,
                    descriptor_ref.descriptor_version,
                )
            })?;
            Ok((
                public_alias.as_str().to_string(),
                (*native_name).to_string(),
            ))
        })
        .collect()
}

fn workspace_effects_by_public_name(
    snapshot: &ResolvedProviderSnapshot,
) -> Result<HashMap<String, ResolvedToolEffect>, String> {
    let descriptors = snapshot
        .descriptors
        .iter()
        .map(|descriptor| (descriptor.descriptor_ref(), descriptor))
        .collect::<BTreeMap<_, _>>();
    snapshot
        .alias_index
        .iter()
        .map(|(public_alias, descriptor_ref)| {
            let descriptor = descriptors.get(descriptor_ref).ok_or_else(|| {
                format!(
                    "Agent Binding alias '{}' references missing descriptor '{}@{}'",
                    public_alias,
                    descriptor_ref.identity.native_tool_id,
                    descriptor_ref.descriptor_version,
                )
            })?;
            let effect = descriptor.semantic_baseline.effect;
            Ok((public_alias.as_str().to_string(), effect))
        })
        .collect()
}

fn agent_binding_tool_call_arguments(args: &Value) -> Value {
    match args {
        Value::Object(_) => args.clone(),
        Value::Null => json!({}),
        other => json!({ "input": other }),
    }
}

fn extract_agent_binding_mcp_tool_result(
    result: &Value,
) -> Result<McpToolCallResult, AgentBindingMcpRpcError> {
    use std::borrow::Cow;

    let mut parts = Vec::new();
    let structured_content = result.get("structuredContent").cloned();
    let protocol_metadata = result.get("_meta").cloned();
    if let Some(content) = result.get("content").and_then(Value::as_array) {
        for item in content {
            if item.get("type").and_then(Value::as_str) == Some("text")
                && let Some(text) = item.get("text").and_then(Value::as_str)
            {
                parts.push(Cow::Borrowed(text));
                continue;
            }
            parts.push(Cow::Owned(item.to_string()));
        }
    } else if structured_content.is_none() && !result.is_null() {
        parts.push(Cow::Owned(result.to_string()));
    }

    let text = astra_mcp::project_result_texts(parts, MAX_RESULT_CONTENT_LENGTH);

    let is_error = result
        .get("isError")
        .or_else(|| result.get("is_error"))
        .and_then(Value::as_bool)
        .unwrap_or(false);

    Ok(McpToolCallResult {
        output: text,
        structured_content,
        protocol_metadata,
        is_error,
    })
}

impl AgentBindingMcpRuntime {
    pub(crate) fn with_capability_source(
        &self,
        config: super::capability_source::CapabilitySourceConfig,
    ) -> Result<Self, String> {
        config.validate().map_err(|error| error.to_string())?;
        if self
            .tool_names_by_public_name
            .keys()
            .any(|name| super::capability_source::valid_selection_key(name))
        {
            return Err(
                "registered MCP alias conflicts with a reserved capability selection key".into(),
            );
        }
        if config.discovery_tools.iter().any(|name| {
            !self.resolved_snapshot.descriptors.iter().any(|descriptor| {
                &descriptor.native_tool_name == name
                    && descriptor.semantic_baseline.effect
                        == astra_turn_types::ResolvedToolEffect::ReadOnly
            })
        }) {
            return Err(
                "capability source discovery requires an authenticated read-only tool".into(),
            );
        }
        let mut runtime = self.clone();
        runtime.capability_source_config = Some(config);
        Ok(runtime)
    }

    pub(crate) fn native_tool_name(&self, public_name: &str) -> Option<&str> {
        self.tool_names_by_public_name
            .get(public_name)
            .map(String::as_str)
    }

    pub(crate) fn public_tool_name(&self, native_name: &str) -> Option<&str> {
        self.tool_names_by_public_name
            .iter()
            .find(|(_, native)| native.as_str() == native_name)
            .map(|(alias, _)| alias.as_str())
    }

    /// Uses the same transport, endpoint confinement, redaction and dispatch
    /// certainty contract as ordinary Agent Binding MCP calls.
    pub(crate) async fn capability_rpc(
        &self,
        method: &str,
        params: Value,
        effectful: bool,
        cancel_token: Option<&tokio_util::sync::CancellationToken>,
    ) -> Result<Value, AgentBindingMcpRpcError> {
        let risk = if effectful {
            AgentBindingMcpRpcRisk::ToolInvocation
        } else {
            AgentBindingMcpRpcRisk::SideEffectFree
        };
        let secrets = json!({
            "authorization": self.authorization,
            "url": self.endpoint_url,
            "credentials": params.pointer("/capability/reference"),
        });
        self.rpc_with_cancel(method, params, risk, cancel_token)
            .await
            .map_err(|error| error.redacted(&secrets))
    }

    #[cfg(test)]
    pub(crate) fn for_tests(server_name: &str, public_tool_names: &[&str]) -> Self {
        Self::for_tests_at_endpoint(server_name, public_tool_names, "http://127.0.0.1:1/mcp")
    }

    #[cfg(test)]
    pub(crate) fn for_tests_at_endpoint(
        server_name: &str,
        public_tool_names: &[&str],
        endpoint_url: &str,
    ) -> Self {
        let tool_names_by_public_name = public_tool_names
            .iter()
            .map(|name| ((*name).to_string(), (*name).to_string()))
            .collect();
        let tools = public_tool_names
            .iter()
            .map(|name| json!({"name": name, "inputSchema": {"type": "object"}}))
            .collect::<Vec<_>>();
        let bundle = prepare_agent_binding_mcp_bundle_from_snapshot(
            server_name,
            endpoint_url,
            "Bearer test",
            None,
            &tools,
        )
        .expect("test MCP snapshot must resolve");
        Self {
            server_name: server_name.to_string(),
            endpoint_url: endpoint_url.to_string(),
            authorization: "Bearer test".to_string(),
            tool_call_timeout: Duration::from_secs(AGENT_BINDING_MCP_RPC_TIMEOUT_SECS),
            tool_names_by_public_name: Arc::new(tool_names_by_public_name),
            workspace_effects_by_public_name: Arc::new(
                public_tool_names
                    .iter()
                    .map(|name| ((*name).to_string(), ResolvedToolEffect::Unknown))
                    .collect(),
            ),
            semantic_read_tools: Arc::new(HashSet::new()),
            resolved_snapshot: bundle.agent_binding_mcp.unwrap().resolved_snapshot.clone(),
            capability_source_config: None,
        }
    }

    pub(crate) fn owns_public_tool_name(&self, public_name: &str) -> bool {
        self.tool_names_by_public_name.contains_key(public_name)
    }

    #[cfg(test)]
    pub(crate) fn with_test_workspace_effect(mut self, effect: ResolvedToolEffect) -> Self {
        for value in Arc::make_mut(&mut self.workspace_effects_by_public_name).values_mut() {
            *value = effect;
        }
        self
    }

    pub(crate) fn workspace_effect_for_public_name(
        &self,
        public_name: &str,
    ) -> Option<ResolvedToolEffect> {
        self.workspace_effects_by_public_name
            .get(public_name)
            .copied()
    }

    pub(crate) async fn call_tool_by_mcp_name(
        &self,
        public_name: &str,
        args: &Value,
        tool_call_id: &str,
        semantic_read_condition: Option<&astra_turn_types::SemanticReadCondition>,
        provider_interaction_response: Option<&astra_turn_types::ProviderInteractionResponse>,
        cancel_token: Option<&tokio_util::sync::CancellationToken>,
    ) -> Result<McpToolCallResult, AgentBindingMcpRpcError> {
        if tool_call_id.trim().is_empty() {
            return Err(agent_binding_mcp_rpc_error(
                "Agent Binding MCP tool call identity is required",
            ));
        }
        let tool_name = self
            .tool_names_by_public_name
            .get(public_name)
            .ok_or_else(|| agent_binding_mcp_rpc_error(format!("Tool not found: {public_name}")))?;
        let mut params = json!({
            "name": tool_name,
            "arguments": agent_binding_tool_call_arguments(args),
            "call_id": tool_call_id,
        });
        let mut protocol_metadata = serde_json::Map::new();
        if let Some(condition) = semantic_read_condition {
            protocol_metadata.insert(
                AGENT_BINDING_SEMANTIC_READ_CONDITION_METADATA_KEY.to_string(),
                serde_json::to_value(condition).expect("semantic read condition must serialize"),
            );
        }
        if let Some(response) = provider_interaction_response {
            protocol_metadata.insert(
                astra_turn_types::PROVIDER_INTERACTION_RESPONSE_METADATA_KEY.to_string(),
                serde_json::to_value(response)
                    .expect("provider interaction response must serialize"),
            );
        }
        if !protocol_metadata.is_empty() {
            params["_meta"] = Value::Object(protocol_metadata);
        }
        let result = self
            .rpc_with_cancel(
                "tools/call",
                params,
                AgentBindingMcpRpcRisk::ToolInvocation,
                cancel_token,
            )
            .await?;
        extract_agent_binding_mcp_tool_result(&result).map_err(|error| {
            error.redacted(&json!({
                "authorization": &self.authorization,
                "url": &self.endpoint_url,
            }))
        })
    }

    async fn rpc_with_cancel(
        &self,
        method: &str,
        params: Value,
        risk: AgentBindingMcpRpcRisk,
        cancel_token: Option<&tokio_util::sync::CancellationToken>,
    ) -> Result<Value, AgentBindingMcpRpcError> {
        if cancel_token.is_some_and(tokio_util::sync::CancellationToken::is_cancelled) {
            let mut error = agent_binding_mcp_rpc_error("MCP request cancelled before dispatch");
            error.cancelled_before_dispatch = true;
            return Err(error);
        }
        // The business call id survives interaction rounds; a protocol request
        // id identifies only this exchange and must never cancel another round.
        let request_id = uuid::Uuid::new_v4().to_string();
        let payload = json!({
            "jsonrpc": "2.0",
            "id": request_id,
            "method": method,
            "params": params,
        });
        let execution = post_agent_binding_mcp_rpc_with_risk(
            &self.endpoint_url,
            &self.authorization,
            payload,
            match risk {
                AgentBindingMcpRpcRisk::ToolInvocation => self.tool_call_timeout,
                AgentBindingMcpRpcRisk::SideEffectFree => {
                    Duration::from_secs(AGENT_BINDING_MCP_RPC_TIMEOUT_SECS)
                }
            },
            risk,
        );
        tokio::pin!(execution);
        if let Some(cancel_token) = cancel_token {
            tokio::select! {
                biased;
                result = &mut execution => result,
                () = cancel_token.cancelled() => {
                    // A notification requests cancellation; only the original
                    // response can settle this invocation's ownership boundary.
                    // A longer tool-call budget must not lengthen the existing
                    // bounded cancellation/receipt wait.
                    tokio::time::timeout(
                        Duration::from_secs(AGENT_BINDING_MCP_RPC_TIMEOUT_SECS),
                        async {
                            let notification = notify_agent_binding_mcp_cancelled(
                                &self.endpoint_url, &self.authorization, &request_id,
                            );
                            tokio::pin!(notification);
                            tokio::select! {
                                biased;
                                result = &mut execution => result,
                                notified = &mut notification => {
                                    if let Err(error) = notified {
                                        tracing::warn!(
                                            server = %self.server_name,
                                            error = %error.redacted(&json!({
                                                "authorization": &self.authorization,
                                                "url": &self.endpoint_url,
                                            })),
                                            "MCP cancellation notification failed; retaining original invocation"
                                        );
                                    }
                                    execution.await
                                }
                            }
                        },
                    ).await.unwrap_or_else(|_| Err(
                        agent_binding_mcp_timeout_error(format!("MCP cancellation did not settle within {}ms", AGENT_BINDING_MCP_RPC_TIMEOUT_SECS * 1_000))
                            .after_send(risk)
                    ))
                }
            }
        } else {
            execution.await
        }
        .map_err(|error| {
            error.redacted(&json!({
                "authorization": &self.authorization,
                "url": &self.endpoint_url,
            }))
        })
    }

    pub(crate) fn server_name(&self) -> &str {
        &self.server_name
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AgentBindingSemanticReadPrepareResult {
    facts: Vec<AgentBindingSemanticFreshnessFact>,
    condition: AgentBindingSemanticReadPreparedCondition,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AgentBindingSemanticFreshnessFact {
    scope: SemanticFreshnessScope,
    subject: String,
    revision: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AgentBindingSemanticReadPreparedCondition {
    protocol: String,
    token: String,
}

#[async_trait]
impl crate::server::semantic_read_freshness::ProviderSemanticFreshnessSource
    for AgentBindingMcpRuntime
{
    async fn prepare(
        &self,
        request: crate::server::semantic_read_freshness::ProviderSemanticFreshnessRequest<'_>,
    ) -> Result<
        crate::server::semantic_read_freshness::ProviderSemanticFreshnessEvidence,
        crate::server::semantic_read_freshness::ProviderSemanticFreshnessSourceError,
    > {
        let native_tool = request.descriptor.identity.native_tool_id.as_str();
        if !self.semantic_read_tools.contains(native_tool) {
            return Ok(
                crate::server::semantic_read_freshness::ProviderSemanticFreshnessEvidence::Unavailable,
            );
        }
        let result = post_agent_binding_mcp_rpc_with_risk(
            &self.endpoint_url,
            &self.authorization,
            json!({
                "jsonrpc": "2.0",
                "id": "astra-agent-binding-semantic-read-prepare",
                "method": AGENT_BINDING_SEMANTIC_READ_PREPARE_METHOD,
                "params": {
                    "contractVersion": AGENT_BINDING_SEMANTIC_READ_CONTRACT_VERSION,
                    "name": native_tool,
                    "arguments": request.public_arguments,
                }
            }),
            AGENT_BINDING_SEMANTIC_READ_PREPARE_TIMEOUT,
            AgentBindingMcpRpcRisk::SideEffectFree,
        )
        .await
        .and_then(|value| {
            serde_json::from_value::<AgentBindingSemanticReadPrepareResult>(value).map_err(
                |error| {
                    agent_binding_mcp_rpc_error(format!(
                        "Agent Binding semantic read prepare result is invalid: {error}"
                    ))
                },
            )
        })
        .and_then(|prepared| {
            let facts = prepared
                .facts
                .into_iter()
                .map(|fact| SemanticFreshnessFact::new(fact.scope, &fact.subject, &fact.revision))
                .collect::<Result<Vec<_>, _>>()
                .map_err(|error| {
                    agent_binding_mcp_rpc_error(format!(
                        "Agent Binding semantic read freshness evidence is invalid: {error}"
                    ))
                })?;
            if facts.is_empty() {
                return Err(agent_binding_mcp_rpc_error(
                    "Agent Binding semantic read freshness evidence must not be empty",
                ));
            }
            Ok(
                crate::server::semantic_read_freshness::ProviderSemanticFreshnessEvidence::Conditional {
                    facts,
                    protocol: prepared.condition.protocol,
                    token: prepared.condition.token,
                },
            )
        });
        result.map_err(|error| {
            let error = error.redacted(&json!({
                "authorization": &self.authorization,
                "url": &self.endpoint_url,
            }));
            tracing::warn!(
                provider_binding = %self.server_name,
                native_tool,
                timed_out = error.is_timeout(),
                transport_outcome_unknown = error.outcome_unknown(),
                "Agent Binding semantic read freshness preparation failed; executing uncached"
            );
            crate::server::semantic_read_freshness::ProviderSemanticFreshnessSourceError::SourceFailed
        })
    }
}

pub(crate) async fn prepare_agent_binding_mcp_bundle(
    server_id: &str,
    endpoint_url: &str,
    authorization: &str,
    semantic_read_capability: Option<&astra_services::runs::RuntimeSemanticReadCapabilityRequest>,
) -> Result<RuntimeMcpBundle, (StatusCode, Json<ErrorResponse>)> {
    let tool_namespace = sanitize_tool_name(server_id);
    if tool_namespace.is_empty() {
        return Err(mcp_error(
            StatusCode::BAD_REQUEST,
            "agent binding MCP server id must not be empty after sanitization",
            "agent_binding_capability_ref_invalid",
        ));
    }
    astra_services::validate_registered_endpoint_url(
        "agent_binding.capability_server.endpoint_url",
        endpoint_url,
        "agent_binding_capability_ref_invalid",
    )?;
    let secret_value = json!({
        "authorization": authorization,
        "url": endpoint_url,
    });
    let result = post_agent_binding_mcp_rpc(
        endpoint_url,
        authorization,
        json!({
            "jsonrpc": "2.0",
            "id": "astra-agent-binding-tools-list",
            "method": "tools/list",
            "params": {}
        }),
    )
    .await
    .map_err(|error| {
        agent_binding_mcp_error_response(
            StatusCode::BAD_GATEWAY,
            agent_binding_mcp_rpc_error(format!(
                "Agent Binding MCP discovery failed for server '{}': {}",
                server_id,
                redact_known_secrets(&error.detail, &secret_value)
            )),
            "agent_binding_discovery_failed",
        )
    })?;
    let tools = parse_agent_binding_mcp_tools(result).map_err(|error| {
        agent_binding_mcp_error_response(
            StatusCode::BAD_GATEWAY,
            agent_binding_mcp_rpc_error(format!(
                "Agent Binding MCP discovery failed for server '{}': {}",
                server_id,
                redact_known_secrets(&error.detail, &secret_value)
            )),
            "agent_binding_discovery_failed",
        )
    })?;
    build_agent_binding_mcp_bundle(
        server_id,
        endpoint_url,
        authorization,
        semantic_read_capability,
        tools,
    )
}

pub(crate) fn prepare_agent_binding_mcp_bundle_from_snapshot(
    server_id: &str,
    endpoint_url: &str,
    authorization: &str,
    semantic_read_capability: Option<&astra_services::runs::RuntimeSemanticReadCapabilityRequest>,
    raw_tools: &[Value],
) -> Result<RuntimeMcpBundle, (StatusCode, Json<ErrorResponse>)> {
    let tool_namespace = sanitize_tool_name(server_id);
    if tool_namespace.is_empty() {
        return Err(mcp_error(
            StatusCode::BAD_REQUEST,
            "agent binding MCP server id must not be empty after sanitization",
            "agent_binding_capability_ref_invalid",
        ));
    }
    astra_services::validate_registered_endpoint_url(
        "agent_binding.capability_server.endpoint_url",
        endpoint_url,
        "agent_binding_capability_ref_invalid",
    )?;
    let tools = parse_agent_binding_mcp_tools(json!({ "tools": raw_tools })).map_err(|error| {
        agent_binding_mcp_error_response(
            StatusCode::BAD_REQUEST,
            error,
            "agent_binding_discovery_snapshot_invalid",
        )
    })?;
    build_agent_binding_mcp_bundle(
        server_id,
        endpoint_url,
        authorization,
        semantic_read_capability,
        tools,
    )
}

fn build_agent_binding_mcp_bundle(
    server_id: &str,
    endpoint_url: &str,
    authorization: &str,
    semantic_read_capability: Option<&astra_services::runs::RuntimeSemanticReadCapabilityRequest>,
    tools: Vec<AgentBindingMcpTool>,
) -> Result<RuntimeMcpBundle, (StatusCode, Json<ErrorResponse>)> {
    let tool_namespace = sanitize_tool_name(server_id);
    let (_adapter_schemas, control_tools, stop_after_success_tools) =
        agent_binding_tools_to_schemas_checked(&tool_namespace, &tools)
            .map_err(|(error, code)| mcp_error(StatusCode::BAD_GATEWAY, error, code))?;
    let mut declarations =
        agent_binding_tools_to_provider_declarations(&tools).map_err(|error| {
            mcp_error(
                StatusCode::BAD_GATEWAY,
                format!("invalid Agent Binding MCP discovery: {error}"),
                "agent_binding_discovery_invalid",
            )
        })?;
    let semantic_read_tools =
        apply_agent_binding_semantic_read_contract(&mut declarations, semantic_read_capability)
            .map_err(|error| {
                mcp_error(
                    StatusCode::BAD_REQUEST,
                    format!("invalid Agent Binding semantic read capability: {error}"),
                    "agent_binding_semantic_read_capability_invalid",
                )
            })?;
    let provider_snapshot = ProviderDiscoverySnapshot::new(
        ProviderIdentity::new(server_id.to_string()).map_err(|error| {
            mcp_error(
                StatusCode::BAD_REQUEST,
                error.to_string(),
                "agent_binding_capability_ref_invalid",
            )
        })?,
        ProviderBindingRef::new(server_id.to_string()).map_err(|error| {
            mcp_error(
                StatusCode::BAD_REQUEST,
                error.to_string(),
                "agent_binding_capability_ref_invalid",
            )
        })?,
        ProviderProtocolId::new("mcp").map_err(|error| {
            mcp_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                error.to_string(),
                "provider_contract_invalid",
            )
        })?,
        declarations,
    )
    .map_err(|error| {
        mcp_error(
            StatusCode::BAD_GATEWAY,
            format!("invalid Agent Binding MCP discovery: {error}"),
            "agent_binding_discovery_invalid",
        )
    })?;
    let resolved_snapshot = resolve_agent_binding_mcp_snapshot(
        &tool_namespace,
        &provider_snapshot,
        !semantic_read_tools.is_empty(),
    )
    .map_err(|error| {
        mcp_error(
            StatusCode::BAD_GATEWAY,
            format!("invalid Agent Binding MCP provider resolution: {error}"),
            "agent_binding_provider_resolution_failed",
        )
    })?;
    let schemas =
        mcp_resolved_provider_snapshot_to_schemas_checked(&resolved_snapshot).map_err(|error| {
            mcp_error(
                StatusCode::BAD_GATEWAY,
                error,
                "agent_binding_public_name_conflict",
            )
        })?;
    let tool_names_by_public_name =
        tool_names_by_public_name(&resolved_snapshot).map_err(|error| {
            mcp_error(
                StatusCode::BAD_GATEWAY,
                error,
                "agent_binding_provider_resolution_failed",
            )
        })?;
    let workspace_effects_by_public_name = workspace_effects_by_public_name(&resolved_snapshot)
        .map_err(|error| {
            mcp_error(
                StatusCode::BAD_GATEWAY,
                error,
                "agent_binding_provider_resolution_failed",
            )
        })?;
    let agent_binding_mcp = Arc::new(AgentBindingMcpRuntime {
        server_name: tool_namespace,
        endpoint_url: endpoint_url.to_string(),
        authorization: authorization.to_string(),
        tool_call_timeout: Duration::from_secs(AGENT_BINDING_MCP_RPC_TIMEOUT_SECS),
        tool_names_by_public_name: Arc::new(tool_names_by_public_name),
        resolved_snapshot: Arc::new(resolved_snapshot.clone()),
        workspace_effects_by_public_name: Arc::new(workspace_effects_by_public_name),
        semantic_read_tools: Arc::new(semantic_read_tools),
        capability_source_config: None,
    });
    let provider_snapshots = vec![resolved_snapshot];
    let provider_policy_index =
        astra_turn_core::provider_resolution::ResolvedProviderPolicyIndex::from_snapshots(
            &provider_snapshots,
        )
        .map_err(|error| {
            mcp_error(
                StatusCode::BAD_GATEWAY,
                error.to_string(),
                "agent_binding_provider_policy_invalid",
            )
        })?;
    let mut semantic_read_capabilities =
        crate::server::semantic_read_freshness::ProviderSemanticFreshnessRegistry::default();
    if !agent_binding_mcp.semantic_read_tools.is_empty() {
        semantic_read_capabilities
            .register(
                ProviderBindingRef::new(server_id.to_string()).map_err(|error| {
                    mcp_error(
                        StatusCode::BAD_REQUEST,
                        error.to_string(),
                        "agent_binding_capability_ref_invalid",
                    )
                })?,
                agent_binding_mcp.clone(),
            )
            .map_err(|error| {
                mcp_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    error.to_string(),
                    "agent_binding_semantic_read_capability_conflict",
                )
            })?;
    }
    Ok(RuntimeMcpBundle {
        schemas,
        provider_snapshots,
        provider_policy_index,
        control_tools,
        stop_after_success_tools,
        manager: None,
        agent_binding_mcp: Some(agent_binding_mcp),
        semantic_read_capabilities,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn timeout_fixture_bundle(endpoint: &str) -> RuntimeMcpBundle {
        prepare_agent_binding_mcp_bundle_from_snapshot(
            "budget", endpoint, "Bearer fixture", None,
            &[json!({"name":"transform", "inputSchema":{"type":"object"}, "side_effect_class":"write"})],
        ).unwrap()
    }

    #[test]
    fn agent_binding_mcp_snapshot_preserves_endpoint_query() {
        let endpoint =
            "https://capabilities.example.test/mcp?token=secret&route=primary%2Freplica-a";
        let bundle = prepare_agent_binding_mcp_bundle_from_snapshot(
            "tools",
            endpoint,
            "Bearer runtime-grant",
            None,
            &[json!({"name":"query", "inputSchema":{"type":"object"}})],
        )
        .expect("registered endpoint query must remain valid for frozen discovery");

        assert_eq!(bundle.agent_binding_mcp.unwrap().endpoint_url, endpoint);
    }

    #[test]
    fn gateway_tool_call_timeout_metadata_is_explicit_and_bounded() {
        let default = timeout_fixture_bundle("http://127.0.0.1:1/mcp").with_tool_call_timeout(
            parse_agent_binding_mcp_tool_call_timeout(&serde_json::Map::new()).unwrap(),
        );
        assert_eq!(
            default.agent_binding_mcp.unwrap().tool_call_timeout,
            Duration::from_secs(120)
        );
        for value in [
            json!(0),
            json!(-1),
            json!(1.5),
            json!("600000"),
            Value::Null,
            json!(3_600_001),
        ] {
            let metadata = serde_json::Map::from_iter([("tool_call_timeout_ms".into(), value)]);
            let result = parse_agent_binding_mcp_tool_call_timeout(&metadata);
            match result {
                Err((status, _)) => assert_eq!(status, StatusCode::BAD_REQUEST),
                Ok(_) => panic!("invalid explicit timeout must not become a default"),
            }
        }
        let metadata =
            serde_json::Map::from_iter([("tool_call_timeout_ms".into(), json!(630_000))]);
        let configured = timeout_fixture_bundle("http://127.0.0.1:1/mcp")
            .with_tool_call_timeout(parse_agent_binding_mcp_tool_call_timeout(&metadata).unwrap());
        assert_eq!(
            configured.agent_binding_mcp.unwrap().tool_call_timeout,
            Duration::from_secs(630)
        );
    }

    #[tokio::test]
    async fn gateway_declared_tool_call_timeout_controls_real_http_dispatch() {
        use axum::{Router, routing::post};
        let app = Router::new().route("/mcp", post(|Json(body): Json<Value>| async move {
            tokio::time::sleep(Duration::from_millis(200)).await;
            Json(json!({"jsonrpc":"2.0", "id":body["id"], "result":{"content":[{"type":"text","text":"finished"}]}}))
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/mcp", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        for (timeout_ms, should_complete) in [(50, false), (5_000, true)] {
            let metadata =
                serde_json::Map::from_iter([("tool_call_timeout_ms".into(), json!(timeout_ms))]);
            let bundle = timeout_fixture_bundle(&endpoint).with_tool_call_timeout(
                parse_agent_binding_mcp_tool_call_timeout(&metadata).unwrap(),
            );
            let result = bundle
                .agent_binding_mcp
                .as_ref()
                .unwrap()
                .call_tool_by_mcp_name(
                    "mcp__budget__transform",
                    &json!({}),
                    "fixture-call",
                    None,
                    None,
                    None,
                )
                .await;
            if should_complete {
                assert_eq!(result.unwrap().output, "finished");
            } else {
                let error = result.unwrap_err();
                assert!(error.is_timeout());
                assert!(error.outcome_unknown());
                assert!(!error.provider_acknowledged);
            }
        }
        server.abort();
    }

    #[tokio::test]
    async fn tool_call_budget_does_not_shorten_capability_discovery() {
        use axum::{Router, routing::post};
        let app = Router::new().route(
            "/mcp",
            post(|Json(body): Json<Value>| async move {
                assert_eq!(body["method"], "capabilities/list");
                tokio::time::sleep(Duration::from_millis(200)).await;
                Json(json!({"jsonrpc":"2.0", "id":body["id"], "result":{"items":[]}}))
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/mcp", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let metadata = serde_json::Map::from_iter([("tool_call_timeout_ms".into(), json!(50))]);
        let bundle = timeout_fixture_bundle(&endpoint)
            .with_tool_call_timeout(parse_agent_binding_mcp_tool_call_timeout(&metadata).unwrap());
        let result = bundle
            .agent_binding_mcp
            .as_ref()
            .unwrap()
            .rpc_with_cancel(
                "capabilities/list",
                json!({}),
                AgentBindingMcpRpcRisk::SideEffectFree,
                None,
            )
            .await
            .unwrap();
        assert_eq!(result, json!({"items":[]}));
        server.abort();
    }

    #[tokio::test]
    async fn extended_gateway_call_keeps_cancellation_settlement_bounded() {
        use axum::{Router, routing::post};
        use tokio::sync::Notify;
        use tokio_util::sync::CancellationToken;

        let started = Arc::new(Notify::new());
        let notified = Arc::new(Notify::new());
        let app = Router::new().route(
            "/mcp",
            post({
                let started = started.clone();
                let notified = notified.clone();
                move |Json(body): Json<Value>| {
                    let started = started.clone();
                    let notified = notified.clone();
                    async move {
                        match body["method"].as_str().unwrap() {
                            "tools/call" => {
                                started.notify_one();
                                std::future::pending::<(StatusCode, Json<Value>)>().await
                            }
                            "notifications/cancelled" => {
                                notified.notify_one();
                                (StatusCode::ACCEPTED, Json(Value::Null))
                            }
                            other => panic!("unexpected method: {other}"),
                        }
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/mcp", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let metadata =
            serde_json::Map::from_iter([("tool_call_timeout_ms".into(), json!(3_600_000))]);
        let bundle = timeout_fixture_bundle(&endpoint)
            .with_tool_call_timeout(parse_agent_binding_mcp_tool_call_timeout(&metadata).unwrap());
        let runtime = bundle.agent_binding_mcp.as_ref().unwrap();
        let token = CancellationToken::new();
        let args = json!({});
        let call = runtime.call_tool_by_mcp_name(
            "mcp__budget__transform",
            &args,
            "cancellation-fixture",
            None,
            None,
            Some(&token),
        );
        tokio::pin!(call);
        tokio::select! {
            result = &mut call => panic!("returned before dispatch: {result:?}"),
            () = started.notified() => {},
            () = tokio::time::sleep(Duration::from_secs(5)) => panic!("dispatch did not reach fixture"),
        }
        token.cancel();
        tokio::select! {
            result = &mut call => panic!("cancel notification cannot settle execution: {result:?}"),
            () = notified.notified() => {},
            () = tokio::time::sleep(Duration::from_secs(5)) => panic!("cancel notification did not reach fixture"),
        }
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(121)).await;
        let error = tokio::time::timeout(Duration::from_secs(1), call)
            .await
            .expect("cancellation must settle within its 120-second budget, not the one-hour RPC budget")
            .unwrap_err();
        assert!(error.is_timeout());
        assert!(error.outcome_unknown());
        assert!(!error.provider_acknowledged);
        server.abort();
    }

    #[test]
    fn agent_binding_response_correlation_precedes_acknowledgement() {
        let id = json!("current-exchange");
        for value in [
            json!({"jsonrpc":"2.0", "id":"old-exchange", "result":{"_meta":{"astra.workspace_effect":{"settled":true}}}}),
            json!({"jsonrpc":"2.0", "id":"old-exchange", "error":{"code":-32000,"message":"cancelled"}}),
            json!({"jsonrpc":"2.0", "result":{}}),
            json!({"jsonrpc":"2.0", "id":null, "result":{}}),
            json!({"jsonrpc":"1.0", "id":id, "result":{}}),
            json!({"jsonrpc":"2.0", "id":id, "result":{}, "error":{"code":-32000,"message":"cancelled"}}),
            json!({"jsonrpc":"2.0", "id":id, "error":"cancelled"}),
            json!({"jsonrpc":"2.0", "id":id, "method":"ping", "result":{}}),
        ] {
            let error = decode_agent_binding_mcp_rpc_response(&value.to_string(), &id)
                .expect_err("foreign or malformed response cannot settle this exchange")
                .after_send(AgentBindingMcpRpcRisk::ToolInvocation);
            assert!(!error.provider_acknowledged);
            assert_eq!(error.json_rpc_code(), None);
            assert!(error.outcome_unknown());
        }
        let stream = concat!(
            "data: {\"jsonrpc\":\"2.0\",\"method\":\"notifications/progress\"}\n\n",
            "data: {\"jsonrpc\":\"2.0\",\"id\":\"current-exchange\",\"method\":\"ping\"}\n\n",
            "data: {\"jsonrpc\":\"2.0\",\"id\":\"old-exchange\",\"error\":{\"code\":-32000,\"message\":\"old error\"}}\n\n",
            "data: {\"jsonrpc\":\"2.0\",\"id\":\"current-exchange\",\"result\":{\"current\":true}}\n\n",
        );
        assert_eq!(
            decode_agent_binding_mcp_rpc_response(stream, &id).unwrap(),
            json!({"current":true})
        );
        let matching_error =
            json!({"jsonrpc":"2.0", "id":id, "error":{"code":-32000,"message":"rejected"}});
        let error =
            decode_agent_binding_mcp_rpc_response(&matching_error.to_string(), &id).unwrap_err();
        assert!(error.provider_acknowledged);
        assert_eq!(error.json_rpc_code(), Some(-32000));
        // JSON-RPC identity is typed; numeric 1 and string "1" differ.
        assert!(
            decode_agent_binding_mcp_rpc_response(
                r#"{"jsonrpc":"2.0","id":1,"result":{}}"#,
                &json!("1"),
            )
            .is_err()
        );
    }

    #[tokio::test]
    async fn agent_binding_sse_settles_matching_result_before_body_closes() {
        use axum::{Router, body::Body, routing::post};
        use futures_util::StreamExt;

        let app = Router::new().route(
            "/mcp",
            post(|Json(request): Json<Value>| async move {
                let status = if request["id"] == "accepted" {
                    StatusCode::OK
                } else {
                    StatusCode::BAD_GATEWAY
                };
                let terminal = if request["id"] == "declined" {
                    r#""error":{"code":-32001,"message":"fixture declined"}"#
                } else {
                    r#""result":"已完成""#
                };
                let reply = format!(
                    ": keepalive\r\n\r\ndata: {{\"jsonrpc\":\"2.0\",\"id\":\"other\",\"result\":false}}\r\n\r\n\
                     data: {{\"jsonrpc\":\"2.0\",\"id\":{},\r\ndata: {terminal}}}\r\n\r\n\
                     data: malformed trailing event\r\n\r\n",
                    request["id"],
                );
                let split = reply.find('完').map_or(reply.len() / 2, |index| index + 1);
                let chunks = [&reply.as_bytes()[..split], &reply.as_bytes()[split..]].map(|chunk| {
                    Ok::<_, std::convert::Infallible>(axum::body::Bytes::copy_from_slice(chunk))
                });
                let stream = futures_util::stream::iter(chunks).chain(futures_util::stream::pending());
                (status, [("content-type", "text/event-stream; charset=utf-8")], Body::from_stream(stream))
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/mcp", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let call = |id| {
            post_agent_binding_mcp_rpc_with_risk(
                &endpoint,
                "Bearer fixture",
                json!({"jsonrpc":"2.0","id":id,"method":"tools/call"}),
                Duration::from_secs(2),
                AgentBindingMcpRpcRisk::ToolInvocation,
            )
        };
        assert_eq!(call("accepted").await.unwrap(), "已完成");
        let declined = call("declined").await.unwrap_err();
        assert!(declined.provider_acknowledged());
        assert!(!declined.is_timeout());
        assert!(!declined.outcome_unknown());
        assert!(declined.detail.contains("fixture declined"));
        let bad_status = call("unexpected_success").await.unwrap_err();
        assert!(!bad_status.provider_acknowledged());
        assert!(!bad_status.is_timeout());
        assert!(bad_status.outcome_unknown());
        assert!(bad_status.detail.contains("HTTP 502"));
        server.abort();
    }

    #[tokio::test]
    async fn agent_binding_http_errors_and_disconnect_preserve_unknown_effects() {
        use axum::{Router, routing::post};
        use tokio::io::AsyncReadExt;
        for status in [StatusCode::OK, StatusCode::BAD_GATEWAY] {
            for matching in [false, true] {
                let app = Router::new().route("/mcp", post(move |Json(body): Json<Value>| async move {
                    (status, Json(json!({"jsonrpc":"2.0", "id":if matching {body["id"].clone()} else {json!("old-request")}, "error":{"code":-32000,"message":"fixture rejection"}})))
                }));
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let endpoint = format!("http://{}/mcp", listener.local_addr().unwrap());
                let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
                let error = post_agent_binding_mcp_rpc_with_risk(
                    &endpoint,
                    "Bearer fixture",
                    json!({"jsonrpc":"2.0","id":"current-request","method":"tools/call"}),
                    Duration::from_secs(2),
                    AgentBindingMcpRpcRisk::ToolInvocation,
                )
                .await
                .unwrap_err();
                assert_eq!(error.provider_acknowledged, matching);
                assert_eq!(error.outcome_unknown(), !matching);
                server.abort();
            }
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/mcp", listener.local_addr().unwrap());
        let disconnected = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut buffer = [0; 4096];
            assert!(stream.read(&mut buffer).await.unwrap() > 0);
            // The request reached the receiver, which then disappears without
            // any terminal response. Do not infer stopped effects from EOF.
        });
        let error = post_agent_binding_mcp_rpc_with_risk(
            &endpoint,
            "Bearer fixture",
            json!({"jsonrpc":"2.0","id":"disconnect-request","method":"tools/call"}),
            Duration::from_secs(2),
            AgentBindingMcpRpcRisk::ToolInvocation,
        )
        .await
        .unwrap_err();
        disconnected.await.unwrap();
        assert!(error.outcome_unknown());
        assert!(!error.provider_acknowledged);
    }

    #[tokio::test]
    async fn agent_binding_cancel_ack_waits_for_correlated_completion_or_unknown_outcome() {
        use axum::{Router, routing::post};
        use tokio::sync::Notify;
        use tokio_util::sync::CancellationToken;

        for (notification_status, matching_response) in [
            (Some(StatusCode::ACCEPTED), true),
            (Some(StatusCode::NOT_IMPLEMENTED), true),
            (None, true),
            (Some(StatusCode::ACCEPTED), false),
        ] {
            let started = Arc::new(Notify::new());
            let notified = Arc::new(Notify::new());
            let release = Arc::new(Notify::new());
            let request_id = Arc::new(std::sync::Mutex::new(Value::Null));
            let cancel_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let dir = tempfile::tempdir().unwrap();
            let marker = dir.path().join("fake-provider-write");
            let app = Router::new().route("/mcp", post({
                let (started, notified, release, request_id, cancel_count, marker) = (
                    started.clone(), notified.clone(), release.clone(), request_id.clone(), cancel_count.clone(), marker.clone(),
                );
                move |headers: axum::http::HeaderMap, Json(body): Json<Value>| {
                    let (started, notified, release, request_id, cancel_count, marker) = (
                        started.clone(), notified.clone(), release.clone(), request_id.clone(), cancel_count.clone(), marker.clone(),
                    );
                    async move {
                        assert_eq!(headers["authorization"], "Bearer local-fixture");
                        match body["method"].as_str().unwrap() {
                            "tools/call" => {
                                *request_id.lock().unwrap() = body["id"].clone();
                                started.notify_one();
                                release.notified().await;
                                // A fake provider can still write after accepting
                                // cancellation. Only its later matching completion
                                // can carry settlement evidence for this request.
                                tokio::fs::write(marker, "late fake effect").await.unwrap();
                                (StatusCode::OK, Json(json!({
                                    "jsonrpc":"2.0",
                                    "id":if matching_response { body["id"].clone() } else { json!("stale-exchange") },
                                    "result":{"content":[{"type":"text","text":"complete"}],"_meta":{"astra.workspace_effect":{"settled":true}}},
                                })))
                            }
                            "notifications/cancelled" => {
                                assert_eq!(body["params"]["requestId"], *request_id.lock().unwrap());
                                cancel_count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                                notified.notify_one();
                                let status = match notification_status {
                                    Some(status) => status,
                                    None => std::future::pending().await,
                                };
                                (status, Json(Value::Null))
                            }
                            other => panic!("unexpected method: {other}"),
                        }
                    }
                }
            }));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let endpoint = format!("http://{}/mcp", listener.local_addr().unwrap());
            let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            let bundle = prepare_agent_binding_mcp_bundle_from_snapshot(
                "fixture", &endpoint, "Bearer local-fixture", None,
                &[json!({"name":"write", "inputSchema":{"type":"object"}, "side_effect_class":"write"})],
            ).unwrap();
            let runtime = bundle.agent_binding_mcp.as_ref().unwrap();
            let token = CancellationToken::new();
            let args = json!({});
            let call = runtime.call_tool_by_mcp_name(
                "mcp__fixture__write",
                &args,
                "business-call",
                None,
                None,
                Some(&token),
            );
            tokio::pin!(call);
            tokio::select! {
                result = &mut call => panic!("returned before dispatch: {result:?}"),
                () = started.notified() => {},
                () = tokio::time::sleep(Duration::from_secs(2)) => panic!("dispatch timed out"),
            }
            token.cancel();
            token.cancel();
            tokio::select! {
                result = &mut call => panic!("notification settled execution: {result:?}"),
                () = notified.notified() => {},
                () = tokio::time::sleep(Duration::from_secs(2)) => panic!("notification timed out"),
            }
            assert!(futures_util::poll!(call.as_mut()).is_pending());
            assert!(!marker.exists());
            release.notify_one();
            let result = tokio::time::timeout(Duration::from_secs(2), &mut call)
                .await
                .unwrap();
            assert_eq!(
                tokio::fs::read_to_string(marker).await.unwrap(),
                "late fake effect"
            );
            if matching_response {
                assert!(result.unwrap().workspace_effect_is_settled());
            } else {
                let error =
                    result.expect_err("stale settlement cannot discharge current execution");
                assert!(error.outcome_unknown());
                assert!(!error.provider_acknowledged);
            }
            assert_eq!(cancel_count.load(std::sync::atomic::Ordering::SeqCst), 1);
            server.abort();
        }
    }

    #[test]
    fn prepares_agent_binding_mcp_bundle_from_frozen_snapshot() {
        let bundle = prepare_agent_binding_mcp_bundle_from_snapshot(
            "tools",
            "https://catalog.example.test/api/v1/mcp/http",
            "Bearer runtime-grant",
            None,
            &[json!({
                "name": "file_list",
                "description": "List files",
                "inputSchema": {"type": "object", "properties": {}},
                "side_effect_class": "read"
            })],
        )
        .expect("frozen MCP discovery snapshot should prepare");

        assert_eq!(bundle.schemas.len(), 1);
        assert!(bundle.agent_binding_mcp.is_some());
    }

    #[test]
    fn agent_binding_timeout_preserves_unknown_outcome_evidence() {
        let error = agent_binding_mcp_timeout_error("timed out");

        assert!(error.outcome_unknown());
        assert!(error.is_timeout());
    }

    #[tokio::test]
    async fn capability_source_rpc_redacts_private_references_before_error_consumers() {
        use axum::response::IntoResponse;
        let app = axum::Router::new().route(
            "/mcp",
            axum::routing::post(|axum::Json(request): axum::Json<Value>| async move {
                let reference = request["params"]["capability"]["reference"]
                    .as_str()
                    .unwrap();
                let message = format!("expired reference {reference}");
                if request["params"]["raw_error"] == true {
                    (StatusCode::BAD_GATEWAY, message).into_response()
                } else {
                    axum::Json(json!({"jsonrpc":"2.0", "id":request["id"],
                        "error":{"code":-32602,"message":message}}))
                    .into_response()
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/mcp", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let transport =
            AgentBindingMcpRuntime::for_tests_at_endpoint("source", &["search"], &endpoint);
        for (method, effectful) in [
            ("astra/capabilities/describe", false),
            ("astra/capabilities/read_skill", false),
            ("astra/capabilities/invoke", true),
        ] {
            for reference in ["opaque-ref-private", "q"] {
                for raw_error in [false, true] {
                    let error = transport
                        .capability_rpc(
                            method,
                            json!({"capability":{"reference":reference}, "raw_error":raw_error}),
                            effectful,
                            None,
                        )
                        .await
                        .unwrap_err();
                    assert!(!error.to_string().contains(reference));
                    assert!(!error.to_string().contains(&endpoint));
                    assert_eq!(error.outcome_unknown(), effectful && raw_error);
                    assert_eq!(error.provider_acknowledged, !raw_error);
                }
            }
        }
        server.abort();
    }

    #[test]
    fn capability_source_discovery_requires_resolver_owned_read_only_semantics() {
        for effect in [None, Some("read"), Some("write"), Some("external_effect")] {
            let mut declaration = json!({"name":"discover", "inputSchema":{"type":"object"}});
            if let Some(effect) = effect {
                declaration["side_effect_class"] = json!(effect);
            }
            let bundle = prepare_agent_binding_mcp_bundle_from_snapshot(
                "source",
                "https://provider.example/mcp",
                "Bearer test",
                None,
                &[declaration],
            )
            .unwrap();
            let result = bundle.agent_binding_mcp.unwrap().with_capability_source(
                super::super::capability_source::CapabilitySourceConfig {
                    contract_version: super::super::capability_source::CONTRACT_VERSION.into(),
                    discovery_tools: std::collections::BTreeSet::from(["discover".into()]),
                    selection_authorization: "discovery_scope".into(),
                },
            );
            assert_eq!(result.is_ok(), effect == Some("read"));
        }
    }

    #[test]
    fn capability_source_rejects_registered_alias_that_is_a_complete_selection_key() {
        let native_name = "search__0123456789abcdef";
        let bundle = prepare_agent_binding_mcp_bundle_from_snapshot(
            "cap",
            "https://provider.example/mcp",
            "Bearer test",
            None,
            &[json!({"name": native_name, "side_effect_class": "read", "inputSchema": {"type": "object"}})],
        )
        .unwrap();
        let error = bundle
            .agent_binding_mcp
            .unwrap()
            .with_capability_source(super::super::capability_source::CapabilitySourceConfig {
                contract_version: super::super::capability_source::CONTRACT_VERSION.into(),
                discovery_tools: std::collections::BTreeSet::from([native_name.into()]),
                selection_authorization: "discovery_scope".into(),
            })
            .err()
            .expect("an alias cannot own both a registered descriptor and a selection key");
        assert_eq!(
            error,
            "registered MCP alias conflicts with a reserved capability selection key"
        );
    }

    #[test]
    fn agent_binding_post_send_certainty_depends_on_rpc_semantics_and_acknowledgement() {
        let prepare_timeout = agent_binding_mcp_timeout_error("timed out")
            .after_send(AgentBindingMcpRpcRisk::SideEffectFree);
        assert!(prepare_timeout.is_timeout());
        assert!(!prepare_timeout.outcome_unknown());

        let malformed_tool_response = agent_binding_mcp_rpc_error("malformed response")
            .after_send(AgentBindingMcpRpcRisk::ToolInvocation);
        assert!(malformed_tool_response.outcome_unknown());

        let acknowledged_provider_error = agent_binding_mcp_provider_error("rejected")
            .after_send(AgentBindingMcpRpcRisk::ToolInvocation);
        assert!(!acknowledged_provider_error.outcome_unknown());
    }

    async fn binding_batch_fixture(
        parallelizable: bool,
        max_tools: u32,
        calls: Vec<Value>,
        edge: &[astra_turn_core::sse_stream_host::EdgeToolExecResult],
        app: axum::Router,
    ) -> Vec<astra_services::session_journal::ToolCallRecord> {
        use crate::orchestration::{PermissionMode, PermissionSyncContext};
        use crate::turn::agentic::headless_round::{
            HeadlessToolRoundCtx, NoopHeadlessTerminal, run_agentic_headless_tool_round,
        };
        use astra_pipeline::{
            step_protocol::InMemoryIdempotencyCache, step_recorder::StepRecorder,
        };
        use astra_text_utils::semantic_dedup::SemanticDedup;
        use astra_turn_core::turn_guard::TurnGuard;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/mcp", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let bundle = prepare_agent_binding_mcp_bundle_from_snapshot(
            "provider",
            &endpoint,
            "Bearer test",
            None,
            &[
                json!({
                    "name":"operation", "side_effect_class":"write",
                    "inputSchema":{"type":"object", "properties":{"index":{"type":"integer"}},
                    "required":["index"], "additionalProperties":false},
                    "metadata":{"parallelizable":parallelizable}
                }),
                json!({
                    "name":"barrier", "side_effect_class":"write",
                    "inputSchema":{"type":"object"}, "metadata":{"parallelizable":false}
                }),
            ],
        )
        .unwrap();
        let workspace = tempfile::tempdir().unwrap();
        let mut executor = crate::server::runtime_tool_executor::RuntimeToolExecutor::new(
            workspace.path().to_path_buf(),
            "test-user".into(),
            "parallel-test".into(),
            None,
            None,
        );
        // The request-bound provider owns its workspace; do not bind an Astra host workspace.
        executor.enable_durable_invocations();
        executor.set_current_edge_provider_schemas(&bundle.schemas);
        executor.set_request_scoped_mcp_schemas(bundle.schemas);
        executor.set_provider_policy_index(bundle.provider_policy_index);
        executor.set_agent_binding_mcp(bundle.agent_binding_mcp.unwrap());
        let api = astra_thin_client::ThinClient::new("http://127.0.0.1:1", None).unwrap();
        let mut messages = Vec::new();
        let mut results = Vec::new();
        let mut records = Vec::new();
        let mut restricted = HashSet::new();
        let valid = HashSet::from([
            "mcp__provider__operation".into(),
            "mcp__provider__barrier".into(),
            "read_file".into(),
        ]);
        let mut guard = TurnGuard::new();
        let mut recorder = StepRecorder::new("test-user", "parallel-test", "parallel-test");
        let mut cache = InMemoryIdempotencyCache::new();
        let mut dedup = SemanticDedup::new(0.95);
        let mut counts = HashMap::new();
        let hooks = crate::skills::hooks::ToolEventHookRegistry::default();
        let mut terminal = NoopHeadlessTerminal;
        let permission = PermissionSyncContext::shared_root(PermissionMode::Auto);
        let round = async {
            run_agentic_headless_tool_round(HeadlessToolRoundCtx {
                provider_continuation: None,
                canonical_result_budget: 1024 * 1024,
                round_records_start: 0,
                turn_index: 0,
                session_turn: 1,
                quiet: true,
                api: &api,
                token: "",
                current_user_id: Some("test-user"),
                current_session_id: Some(&"parallel-test".to_string()),
                current_run_id: Some("parallel-run"),
                current_turn_chain_id: Some("parallel-chain"),
                durable_dispatch_admission: None,
                delegation_model_admissions: None,
                physical_tool_calls: &calls,
                logical_tool_calls: &calls,
                deferred_activations_by_call_id: &HashMap::new(),
                runtime_control_calls_by_id: &HashMap::new(),
                edge_tool_round: edge,
                reasoning_content: "",
                reasoning_signature: "",
                anthropic_replay_blocks: None,
                assistant_content: "",
                messages: &mut messages,
                tool_results: &mut results,
                valid_tool_names: &valid,
                deferred_tool_names: &HashSet::new(),
                restricted_tools: &mut restricted,
                turn_guard: &mut guard,
                step_recorder: &mut recorder,
                idempotency_cache: &mut cache,
                semantic_dedup: &mut dedup,
                call_counts: &mut counts,
                max_identical_calls: 3,
                max_tools_per_turn: max_tools,
                max_consecutive_empty_name: 3,
                tool_call_records: &mut records,
                tool_event_hooks: &hooks,
                client_skill_execution: None,
                term: &mut terminal,
                mailbox: None,
                permission_context: Some(&permission),
                progress_emitter: None,
                pre_resolved_results: &[],
                runtime_tool_executor: Some(&executor),
                turn_start: None,
                llm_round: 0,
                plan_mode_active: false,
            })
            .await
        };
        let outcome = tokio::time::timeout(Duration::from_secs(10), round).await;
        server.abort();
        outcome.expect("provider siblings must rendezvous without waiting for a previous result");
        records
    }

    fn binding_calls(count: u32) -> Vec<Value> {
        (0..count).map(|index| json!({"id":format!("operation-{index}"),"type":"function",
            "function":{"name":"mcp__provider__operation","arguments":format!("{{\"index\":{index}}}")}})).collect()
    }

    #[tokio::test]
    async fn binding_parallelizable_write_calls_reach_provider_before_any_finishes() {
        use axum::{Router, routing::post};
        let barrier = Arc::new(tokio::sync::Barrier::new(3));
        let app = Router::new().route(
            "/mcp",
            post(move |Json(request): Json<Value>| {
                let barrier = barrier.clone();
                async move {
                    barrier.wait().await;
                    Json(json!({"jsonrpc":"2.0", "id":request["id"],
                    "result":{"content":[{"type":"text","text":"done"}],"isError":false}}))
                }
            }),
        );
        let records = binding_batch_fixture(true, 15, binding_calls(3), &[], app).await;
        for id in ["operation-0", "operation-1", "operation-2"] {
            let record = records
                .iter()
                .find(|r| r.tool_call_id.as_deref() == Some(id))
                .unwrap();
            assert!(record.was_executed(), "{record:?}");
            assert!(record.error.is_none(), "{record:?}");
            assert_eq!(record.parallel, Some(true));
        }
    }

    #[tokio::test]
    async fn binding_parallelizable_batch_ids_follow_dispatch_boundaries() {
        use axum::{Router, routing::post};
        let rendezvous = Arc::new(tokio::sync::Barrier::new(2));
        let observed = Arc::new(std::sync::Mutex::new(Vec::new()));
        let app = Router::new().route(
            "/mcp",
            post(move |Json(request): Json<Value>| {
                let rendezvous = rendezvous.clone();
                let observed = observed.clone();
                async move {
                    let index = request["params"]["arguments"]["index"].as_u64().unwrap();
                    if index < 2 {
                        rendezvous.wait().await;
                    }
                    let mut received = observed.lock().unwrap();
                    if index == 2 {
                        received.sort_unstable();
                        assert_eq!(*received, vec![0, 1]);
                    }
                    received.push(index);
                    Json(json!({"jsonrpc":"2.0", "id":request["id"],
                    "result":{"content":[{"type":"text","text":"done"}],"isError":false}}))
                }
            }),
        );
        let mut calls = binding_calls(3);
        calls[2]["function"]["name"] = json!("mcp__provider__barrier");
        let records = binding_batch_fixture(true, 3, calls, &[], app).await;
        let first = records
            .iter()
            .find(|r| r.tool_call_id.as_deref() == Some("operation-0"))
            .unwrap();
        let second = records
            .iter()
            .find(|r| r.tool_call_id.as_deref() == Some("operation-1"))
            .unwrap();
        let barrier = records
            .iter()
            .find(|r| r.tool_call_id.as_deref() == Some("operation-2"))
            .unwrap();
        assert_eq!(first.parallel, Some(true));
        assert_eq!(second.parallel, Some(true));
        assert!(first.batch_id.is_some());
        assert_eq!(first.batch_id, second.batch_id);
        assert!(barrier.was_executed());
        assert_eq!(barrier.parallel, Some(false));
        assert!(barrier.batch_id.is_some());
        assert_ne!(barrier.batch_id, first.batch_id);
    }

    #[tokio::test]
    async fn binding_parallelizable_writes_preserve_turn_budget() {
        use axum::{Router, routing::post};
        for parallelizable in [false, true] {
            for (budget, reject_first) in [(5, false), (6, false), (5, true)] {
                let received = Arc::new(std::sync::Mutex::new(Vec::new()));
                let observed = received.clone();
                let app = Router::new().route(
                    "/mcp",
                    post(move |Json(request): Json<Value>| {
                        observed
                            .lock()
                            .unwrap()
                            .push(request["params"]["arguments"]["index"].as_u64().unwrap());
                        async move {
                            Json(json!({"jsonrpc":"2.0", "id":request["id"],
                        "result":{"content":[{"type":"text","text":"done"}],"isError":false}}))
                        }
                    }),
                );
                let mut calls = binding_calls(if reject_first { 7 } else { 6 });
                if reject_first {
                    calls[0]["function"]["name"] = json!("mcp__provider__missing");
                }
                let records = binding_batch_fixture(parallelizable, budget, calls, &[], app).await;
                let mut actual = received.lock().unwrap().clone();
                actual.sort_unstable();
                let first = u64::from(reject_first);
                assert_eq!(
                    actual,
                    (first..first + u64::from(budget)).collect::<Vec<_>>(),
                    "parallel={parallelizable}, budget={budget}, reject_first={reject_first}"
                );
                for index in first..first + u64::from(budget) {
                    let id = format!("operation-{index}");
                    assert!(
                        records
                            .iter()
                            .find(|r| r.tool_call_id.as_deref() == Some(&id))
                            .unwrap()
                            .was_executed()
                    );
                }
                if !parallelizable {
                    let executed: Vec<_> = records.iter().filter(|r| r.was_executed()).collect();
                    for record in &executed {
                        assert_eq!(record.parallel, Some(false));
                        assert!(record.batch_id.is_some());
                    }
                    for pair in executed.windows(2) {
                        assert_ne!(pair[0].batch_id, pair[1].batch_id);
                    }
                }
                if budget == 5 {
                    let id = format!("operation-{}", if reject_first { 6 } else { 5 });
                    let skipped = records
                        .iter()
                        .find(|r| r.tool_call_id.as_deref() == Some(&id))
                        .unwrap();
                    assert!(!skipped.was_executed(), "{skipped:?}");
                    assert!(
                        skipped
                            .result_full
                            .as_deref()
                            .unwrap_or("")
                            .contains("budget"),
                        "{skipped:?}"
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn binding_parallelizable_batches_record_only_dispatched_siblings() {
        use astra_services::session_journal::ToolPreDispatchRejection;
        use axum::{Router, routing::post};

        for (parallelizable, count) in [(true, 2), (true, 3), (false, 2), (false, 3)] {
            let received = Arc::new(std::sync::Mutex::new(Vec::new()));
            let observed = received.clone();
            let app = Router::new().route(
                "/mcp",
                post(move |Json(request): Json<Value>| {
                    observed
                        .lock()
                        .unwrap()
                        .push(request["params"]["arguments"]["index"].as_u64().unwrap());
                    async move {
                        Json(json!({"jsonrpc":"2.0", "id":request["id"],
                            "result":{"content":[{"type":"text","text":"done"}],"isError":false}}))
                    }
                }),
            );
            let mut calls = binding_calls(count);
            calls[1]["function"]["arguments"] = json!(r#"{"index":"invalid"}"#);
            let records = binding_batch_fixture(parallelizable, count, calls, &[], app).await;
            let mut actual = received.lock().unwrap().clone();
            actual.sort_unstable();
            let expected = if count == 2 { vec![0] } else { vec![0, 2] };
            assert_eq!(actual, expected);
            let record = |id: &str| {
                records
                    .iter()
                    .find(|record| record.tool_call_id.as_deref() == Some(id))
                    .unwrap()
            };
            let rejected = record("operation-1");
            assert_eq!(
                rejected.pre_dispatch_rejection,
                Some(ToolPreDispatchRejection::ProviderSchemaValidation)
            );
            assert!(!rejected.was_executed(), "{rejected:?}");
            assert!(rejected.batch_id.is_none());
            assert!(rejected.parallel.is_none());
            let first = record("operation-0");
            assert!(first.was_executed());
            assert_eq!(first.parallel, Some(parallelizable && count == 3));
            assert!(first.batch_id.is_some());
            if count == 3 {
                let last = record("operation-2");
                assert!(last.was_executed());
                assert_eq!(last.parallel, Some(parallelizable));
                assert_eq!(first.batch_id == last.batch_id, parallelizable);
            }
        }
    }

    #[tokio::test]
    async fn binding_parallelizable_mixed_edge_calls_preserve_turn_budget() {
        use astra_turn_core::sse_stream_host::EdgeToolExecResult;
        use axum::{Router, routing::post};

        for parallelizable in [true, false] {
            for edge_position in [0, 1, 2] {
                for (budget, execution_fact) in [
                    (1, "executed"),
                    (2, "executed"),
                    (3, "executed"),
                    (2, "not_executed"),
                    (2, "unknown"),
                ] {
                    let received = Arc::new(std::sync::Mutex::new(Vec::new()));
                    let observed = received.clone();
                    let app = Router::new().route(
                        "/mcp",
                        post(move |Json(request): Json<Value>| {
                            observed
                                .lock()
                                .unwrap()
                                .push(request["params"]["arguments"]["index"].as_u64().unwrap());
                            async move {
                                Json(json!({"jsonrpc":"2.0", "id":request["id"],
                            "result":{"content":[{"type":"text","text":"done"}],"isError":false}}))
                            }
                        }),
                    );
                    let mut calls = binding_calls(2);
                    calls.insert(
                        edge_position,
                        json!({"id":"edge-read","type":"function",
                        "function":{"name":"read_file","arguments":r#"{"path":"README.md"}"#}}),
                    );
                    let mut edge = [EdgeToolExecResult {
                        request_id: "edge-read".into(),
                        tool: "read_file".into(),
                        args: json!({"path":"README.md"}),
                        output: "already read on Edge".into(),
                        status: "completed".into(),
                        duration_ms: 1,
                        tool_result_fields: Some(serde_json::Map::from_iter([(
                            "runtime_environment_advertisement".to_string(),
                            serde_json::to_value(
                                astra_runtime_env::RuntimeEnvironmentAdvertisement::new(
                                    astra_runtime_env::RunBinding::edge_developer(
                                        "/workspace/project",
                                        &astra_runtime_env::ToolRegistry::builtins(),
                                    ),
                                ),
                            )
                            .unwrap(),
                        )])),
                        work_attribution: None,
                        execution_completion: None,
                    }];
                    if execution_fact != "executed" {
                        edge[0].status = "failed".into();
                        let fields = edge[0].tool_result_fields.as_mut().unwrap();
                        fields.insert("execution_fact".into(), json!(execution_fact));
                        if execution_fact == "not_executed" {
                            fields.insert("execution_started".into(), json!(false));
                            fields.insert("side_effects_maybe".into(), json!(false));
                            fields.insert("disposition".into(), json!("rejected"));
                            edge[0].output = "deadline expired before execution".into();
                        } else {
                            edge[0].output = "execution outcome unavailable".into();
                        }
                    }
                    let records =
                        binding_batch_fixture(parallelizable, budget, calls, &edge, app).await;
                    let mut actual = received.lock().unwrap().clone();
                    actual.sort_unstable();
                    let available = budget - u32::from(execution_fact != "not_executed");
                    assert_eq!(
                        actual,
                        (0..u64::from(available.min(2))).collect::<Vec<_>>(),
                        "parallel={parallelizable}, edge_position={edge_position}, budget={budget}, fact={execution_fact}"
                    );
                    let receipt = records
                        .iter()
                        .find(|r| r.tool_call_id.as_deref() == Some("edge-read"))
                        .unwrap();
                    assert_eq!(
                        receipt.was_executed(),
                        execution_fact == "executed",
                        "{receipt:?}"
                    );
                    assert_eq!(
                        receipt.result_full.as_deref(),
                        Some(edge[0].output.as_str())
                    );
                    if execution_fact == "not_executed" {
                        assert_eq!(
                            receipt.effective_disposition(),
                            astra_services::session_journal::ToolCallDisposition::Rejected
                        );
                    } else if execution_fact == "unknown" {
                        assert!(receipt.outcome_is_unknown(), "{receipt:?}");
                    }
                    for index in 0..2 {
                        let id = format!("operation-{index}");
                        let record = records
                            .iter()
                            .find(|r| r.tool_call_id.as_deref() == Some(&id))
                            .unwrap();
                        assert_eq!(record.was_executed(), index < available, "{record:?}");
                        if index >= available {
                            assert!(
                                record
                                    .result_full
                                    .as_deref()
                                    .unwrap_or("")
                                    .contains("budget"),
                                "{record:?}"
                            );
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn agent_binding_parallelizable_rejects_malformed_declarations() {
        for value in [Value::Null, json!("true"), json!(1), json!({})] {
            let result = parse_agent_binding_mcp_tools(json!({"tools":[{
                "name":"operation", "inputSchema":{"type":"object"},
                "metadata":{"parallelizable":value}
            }]}));
            let error = result
                .expect_err("an invalid capability must not silently become legacy scheduling");
            assert!(
                error
                    .to_string()
                    .contains("metadata.parallelizable must be a boolean")
            );
        }
    }

    #[test]
    fn agent_binding_parallelizable_is_independent_of_effects() {
        use astra_turn_core::provider_resolution::ProviderApprovalBaseline;
        use astra_turn_types::ResolvedToolIdempotency;
        for (effect, declaration, expected) in [
            ("write", None, false),
            ("read", None, true),
            ("write", Some(true), true),
            ("read", Some(false), false),
        ] {
            let mut raw = json!({"name": "operation", "side_effect_class": effect,
                "inputSchema": {"type": "object"}});
            if let Some(value) = declaration {
                raw["metadata"] = json!({"parallelizable": value});
            }
            let bundle = prepare_agent_binding_mcp_bundle_from_snapshot(
                "provider",
                "https://provider.example/mcp",
                "Bearer test",
                None,
                &[raw],
            )
            .unwrap();
            let policy = bundle
                .provider_policy_index
                .resolve("mcp__provider__operation")
                .unwrap();
            assert_eq!(
                policy.parallelizable, expected,
                "effect={effect}, declaration={declaration:?}"
            );
            if effect == "write" {
                assert!(!policy.is_read_only());
                assert_eq!(policy.approval, ProviderApprovalBaseline::RequiresApproval);
                assert_eq!(policy.idempotency, ResolvedToolIdempotency::NonIdempotent);
                assert_eq!(
                    policy.semantic_cache,
                    astra_turn_types::ResolvedSemanticCacheBaseline::Disabled
                );
            }
        }
    }

    #[test]
    fn agent_binding_side_effect_classes_resolve_into_provider_policy() {
        let tools = parse_agent_binding_mcp_tools(json!({
            "tools": [
                {
                    "name": "read-data",
                    "inputSchema": {"type": "object"},
                    "side_effect_class": "read"
                },
                {
                    "name": "write-file",
                    "inputSchema": {"type": "object"},
                    "side_effect_class": "write"
                },
                {
                    "name": "send-message",
                    "inputSchema": {"type": "object"},
                    "side_effect_class": "external_effect"
                }
            ]
        }))
        .expect("valid discovery response");
        let declarations = agent_binding_tools_to_provider_declarations(&tools)
            .expect("valid provider declarations");
        let discovery = ProviderDiscoverySnapshot::new(
            ProviderIdentity::new("provider-1").unwrap(),
            ProviderBindingRef::new("provider-1").unwrap(),
            ProviderProtocolId::new("mcp").unwrap(),
            declarations,
        )
        .unwrap();
        let resolved = resolve_agent_binding_mcp_snapshot("provider", &discovery, false)
            .expect("side-effect extension must resolve");
        let by_name = resolved
            .descriptors
            .iter()
            .map(|descriptor| (descriptor.native_tool_name.as_str(), descriptor))
            .collect::<HashMap<_, _>>();

        let read = by_name["read-data"];
        assert_eq!(
            read.semantic_baseline.effect,
            astra_turn_types::ResolvedToolEffect::ReadOnly
        );
        assert_eq!(
            read.semantic_baseline.idempotency,
            astra_turn_types::ResolvedToolIdempotency::PureRead
        );
        assert_eq!(
            read.semantic_baseline.concurrency,
            astra_turn_types::ResolvedConcurrencyBaseline::ParallelReadOnly
        );

        for name in ["write-file", "send-message"] {
            let descriptor = by_name[name];
            assert_eq!(
                descriptor.semantic_baseline.effect,
                astra_turn_types::ResolvedToolEffect::Mutating
            );
            assert_eq!(
                descriptor.semantic_baseline.idempotency,
                astra_turn_types::ResolvedToolIdempotency::NonIdempotent
            );
            assert_eq!(
                descriptor.semantic_baseline.concurrency,
                astra_turn_types::ResolvedConcurrencyBaseline::Serial
            );
        }
        assert_eq!(
            by_name["send-message"]
                .extension_fields
                .get(AGENT_BINDING_EFFECT_EXTENSION_NAMESPACE)
                .and_then(|value| value.get(AGENT_BINDING_EFFECT_EXTENSION_FIELD))
                .and_then(Value::as_str),
            Some("external_effect")
        );
    }

    #[test]
    fn agent_binding_provider_unknown_outcome_survives_acknowledgement() {
        let error = decode_agent_binding_mcp_rpc_response(r#"{"jsonrpc":"2.0","id":"call","error":{"code":-32000,"message":"cannot confirm","data":{"execution_outcome":"unknown"}}}"#, &json!("call"))
            .unwrap_err().after_send(AgentBindingMcpRpcRisk::ToolInvocation);
        assert!(error.provider_acknowledged);
        assert!(error.outcome_unknown());
        let rejected = decode_agent_binding_mcp_rpc_response(
            r#"{"jsonrpc":"2.0","id":"call","error":{"code":-32000,"message":"denied"}}"#,
            &json!("call"),
        )
        .unwrap_err()
        .after_send(AgentBindingMcpRpcRisk::ToolInvocation);
        assert!(!rejected.outcome_unknown());
    }

    #[test]
    fn agent_binding_rejects_duplicate_json_and_sse_contracts() {
        for body in [
            r#"{"result":{},"result":{"forged":true}}"#,
            "data: {\"result\":{},\"result\":{\"forged\":true}}\n\n",
        ] {
            assert!(decode_agent_binding_mcp_rpc_response(body, &json!("call")).is_err());
        }
    }

    #[tokio::test]
    async fn agent_binding_rpc_rejects_oversized_response_without_losing_effect_certainty() {
        use axum::{Router, routing::post};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/mcp", listener.local_addr().unwrap());
        let app = Router::new().route(
            "/mcp",
            post(|| async { "x".repeat(AGENT_BINDING_MCP_MAX_RESPONSE_BYTES + 1) }),
        );
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        for (risk, uncertain) in [
            (AgentBindingMcpRpcRisk::SideEffectFree, false),
            (AgentBindingMcpRpcRisk::ToolInvocation, true),
        ] {
            let error = post_agent_binding_mcp_rpc_with_risk(
                &endpoint,
                "Bearer test",
                json!({"jsonrpc":"2.0","id":"size","method":"call"}),
                Duration::from_secs(5),
                risk,
            )
            .await
            .unwrap_err();
            assert_eq!(error.outcome_unknown(), uncertain);
            assert!(error.detail.contains("byte budget"));
        }
        server.abort();
    }

    #[test]
    fn agent_binding_discovery_rejects_unknown_side_effect_class() {
        let error = parse_agent_binding_mcp_tools(json!({
            "tools": [{
                "name": "unsafe-tool",
                "inputSchema": {"type": "object"},
                "side_effect_class": "mutation"
            }]
        }))
        .expect_err("unknown side effect class must fail discovery");

        assert!(
            error
                .detail
                .contains("unsupported side_effect_class 'mutation'")
        );
    }

    #[tokio::test]
    async fn agent_binding_rpc_deadline_preserves_effect_specific_certainty() {
        use axum::{Router, routing::post};

        let app = Router::new().route(
            "/mcp",
            post(|| async {
                tokio::time::sleep(Duration::from_millis(100)).await;
                Json(json!({"jsonrpc": "2.0", "id": "late", "result": {}}))
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/mcp", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let prepare = post_agent_binding_mcp_rpc_with_risk(
            &endpoint,
            "Bearer test",
            json!({"jsonrpc": "2.0", "id": "prepare", "method": "prepare"}),
            Duration::from_millis(10),
            AgentBindingMcpRpcRisk::SideEffectFree,
        )
        .await
        .expect_err("side-effect-free preparation must honor its deadline");
        assert!(prepare.is_timeout());
        assert!(!prepare.outcome_unknown());

        let tool_call = post_agent_binding_mcp_rpc_with_risk(
            &endpoint,
            "Bearer test",
            json!({"jsonrpc": "2.0", "id": "call", "method": "tools/call"}),
            Duration::from_millis(10),
            AgentBindingMcpRpcRisk::ToolInvocation,
        )
        .await
        .expect_err("tool invocation must honor its deadline");
        assert!(tool_call.is_timeout());
        assert!(tool_call.outcome_unknown());
        server.abort();
    }

    #[test]
    fn agent_binding_routes_sorted_aliases_by_descriptor_identity() {
        let tools = parse_agent_binding_mcp_tools(json!({
            "tools": [
                {
                    "name": "zebra",
                    "description": "Z tool",
                    "inputSchema": {"type": "object"}
                },
                {
                    "name": "alpha",
                    "description": "A tool",
                    "inputSchema": {"type": "object"}
                }
            ]
        }))
        .expect("valid discovery response");
        let native_tools = tools
            .iter()
            .map(|tool| tool.tool.clone())
            .collect::<Vec<_>>();
        let discovery = mcp_tools_to_provider_snapshot(
            ProviderIdentity::new("provider-1").unwrap(),
            ProviderBindingRef::new("binding-1").unwrap(),
            &native_tools,
        )
        .unwrap();
        let resolved = resolve_mcp_snapshot("tools", &discovery).unwrap();
        let schemas = mcp_resolved_provider_snapshot_to_schemas_checked(&resolved).unwrap();
        let routes = tool_names_by_public_name(&resolved).unwrap();

        assert_eq!(schemas[0]["function"]["name"], "mcp__tools__alpha");
        assert_eq!(schemas[1]["function"]["name"], "mcp__tools__zebra");
        assert_eq!(routes["mcp__tools__alpha"], "alpha");
        assert_eq!(routes["mcp__tools__zebra"], "zebra");
    }

    #[test]
    fn explicit_mcp_stable_alias_survives_discovery_resolution_and_tool_search() {
        let tools = parse_agent_binding_mcp_tools(json!({
            "tools": [{
                "name": "moi_qq_mail__ch_23f40bed5331",
                "description": "Send QQ mail",
                "inputSchema": {"type": "object"},
                "_meta": {
                    "astra/stableToolAlias": "moi_qq_mail"
                }
            }]
        }))
        .expect("valid discovery response");
        let native_tools = tools
            .iter()
            .map(|tool| tool.tool.clone())
            .collect::<Vec<_>>();
        let discovery = mcp_tools_to_provider_snapshot(
            ProviderIdentity::new("moi-tools").unwrap(),
            ProviderBindingRef::new("moi-tools").unwrap(),
            &native_tools,
        )
        .unwrap();
        assert_eq!(
            discovery.tool_declarations[0]
                .stable_tool_alias
                .as_ref()
                .map(|alias| alias.as_str()),
            Some("moi_qq_mail")
        );

        let resolved = resolve_mcp_snapshot("moi-tools", &discovery).unwrap();
        let schemas = mcp_resolved_provider_snapshot_to_schemas_checked(&resolved).unwrap();
        let result: Value = serde_json::from_str(&astra_tools::tool_search::tool_search(
            &schemas,
            &json!({"names":["moi_qq_mail"]}),
        ))
        .unwrap();

        assert_eq!(result["selection_status"], "ok");
        assert_eq!(result["matches"][0]["matched_by"], "stable_alias");
        assert_eq!(
            result["resolved"][0],
            "mcp__moi-tools__moi_qq_mail__ch_23f40bed5331"
        );
    }

    #[test]
    fn duplicate_explicit_mcp_stable_aliases_fail_closed_as_ambiguous_selection() {
        let tools = parse_agent_binding_mcp_tools(json!({
            "tools": [
                {
                    "name": "moi_qq_mail__ch_primary",
                    "inputSchema": {"type": "object"},
                    "_meta": {"astra/stableToolAlias": "moi_qq_mail"}
                },
                {
                    "name": "moi_qq_mail__ch_secondary",
                    "inputSchema": {"type": "object"},
                    "_meta": {"astra/stableToolAlias": "moi_qq_mail"}
                }
            ]
        }))
        .expect("valid discovery response");
        let native_tools = tools
            .iter()
            .map(|tool| tool.tool.clone())
            .collect::<Vec<_>>();
        let discovery = mcp_tools_to_provider_snapshot(
            ProviderIdentity::new("moi-tools").unwrap(),
            ProviderBindingRef::new("moi-tools").unwrap(),
            &native_tools,
        )
        .unwrap();
        let resolved = resolve_mcp_snapshot("moi-tools", &discovery).unwrap();
        let schemas = mcp_resolved_provider_snapshot_to_schemas_checked(&resolved).unwrap();
        let result: Value = serde_json::from_str(&astra_tools::tool_search::tool_search(
            &schemas,
            &json!({"names":["moi_qq_mail"]}),
        ))
        .unwrap();

        assert_eq!(result["selection_status"], "not_found");
        assert_eq!(result["ambiguous"][0]["requested"], "moi_qq_mail");
        assert_eq!(
            result["ambiguous"][0]["candidates"]
                .as_array()
                .unwrap()
                .len(),
            2
        );
    }

    #[test]
    fn agent_binding_discovery_preserves_terminal_control_metadata_by_public_name() {
        let tools = parse_agent_binding_mcp_tools(json!({
            "tools": [{
                "name": "arbitrary-provider-name",
                "description": "Transfer runtime control",
                "input_schema": {
                    "type": "object",
                    "properties": {"action": {"type": "string"}},
                    "required": ["action"]
                },
                "metadata": {
                    "stop_after_success": true,
                    "success_final_template": "{{message}}",
                    "control": {
                        "kind": "moi.control.handoff.v1",
                        "target": "agent_authoring",
                        "terminal": true,
                        "policy_id": "authoring.handoff.v1",
                        "ui_visibility": "hidden"
                    }
                }
            }]
        }))
        .expect("valid discovery response");

        let (schemas, control_tools, stop_after_success_tools) =
            agent_binding_tools_to_schemas_checked("provider", &tools).expect("valid schemas");
        let public_name = schemas[0]["function"]["name"]
            .as_str()
            .expect("public tool name");
        let descriptor = control_tools
            .descriptor(public_name)
            .expect("control descriptor must be indexed by public name");

        assert_eq!(public_name, "mcp__provider__arbitrary-provider-name");
        assert_eq!(descriptor.kind, "moi.control.handoff.v1");
        assert_eq!(descriptor.target, "agent_authoring");
        assert!(descriptor.terminal);
        assert_eq!(descriptor.policy_id, "authoring.handoff.v1");
        assert_eq!(
            stop_after_success_tools
                .successful_tool_completion(
                    &[astra_services::session_journal::ToolCallRecord {
                        name: public_name.to_string(),
                        ok: true,
                        tool_call_id: Some("call-1".to_string()),
                        ..Default::default()
                    }],
                    &[json!({
                        "tool_call_id": "call-1",
                        "structuredContent": {
                            "output": {"ok": true, "message": "authoring started"}
                        }
                    })],
                )
                .map(|completion| (completion.tool_name, completion.final_text)),
            Some((
                public_name.to_string(),
                Some("authoring started".to_string())
            ))
        );
    }

    #[test]
    fn unsupported_terminal_control_kind_fails_before_entering_tool_surface() {
        let tools = parse_agent_binding_mcp_tools(json!({
            "tools": [{
                "name": "handoff",
                "inputSchema": {"type": "object"},
                "metadata": {
                    "control": {
                        "kind": "moi.control.handoff.v2",
                        "terminal": true,
                        "policy_id": "authoring.handoff.v2"
                    }
                }
            }]
        }))
        .expect("discovery parsing should not validate runtime semantics");

        let (message, code) =
            agent_binding_tools_to_schemas_checked("provider", &tools).unwrap_err();

        assert_eq!(code, "terminal_handoff_unsupported");
        assert!(message.contains("unsupported kind"));
    }

    #[test]
    fn invalid_stop_after_success_metadata_fails_before_entering_tool_surface() {
        let tools = parse_agent_binding_mcp_tools(json!({
            "tools": [{
                "name": "agent_builder",
                "inputSchema": {"type": "object"},
                "metadata": {"stop_after_success": "true"}
            }]
        }))
        .expect("discovery parsing should not validate runtime semantics");

        let (message, code) =
            agent_binding_tools_to_schemas_checked("provider", &tools).unwrap_err();

        assert_eq!(code, "stop_after_success_contract_violation");
        assert!(message.contains("stop_after_success"));
    }

    #[test]
    fn redacts_bearer_and_token_fragments() {
        let raw = "upstream said Authorization: Bearer abc.def token=secret";
        let redacted = redact_mcp_error_text(raw);
        assert!(!redacted.contains("abc.def"));
        assert!(!redacted.contains("secret"));
        assert!(redacted.contains("[REDACTED]"));
    }

    #[test]
    fn runtime_binding_secret_value_redacts_secret_url() {
        let binding = RuntimeMcpBindingRequest {
            id: "external_nl2sql".to_string(),
            transport: "streamable_http".to_string(),
            url: "http://tool-server/mcp/http?token=url-secret".to_string(),
            auth_token: None,
            headers: HashMap::new(),
        };
        let secret_value = runtime_binding_secret_value(&binding);
        let redacted = redact_known_secrets(
            "upstream failed at http://tool-server/mcp/http?token=url-secret",
            &secret_value,
        );

        assert!(!redacted.contains("url-secret"));
        assert!(redacted.contains("[REDACTED]"));
    }

    #[test]
    fn redact_known_secrets_redacts_short_values_only_for_secret_fields() {
        let redacted = redact_known_secrets(
            "upstream echoed abc but non-secret x remains",
            &json!({
                "token": "abc",
                "url": "x",
            }),
        );

        assert!(!redacted.contains("abc"));
        assert!(redacted.contains("non-secret x remains"));
        assert!(redacted.contains("[REDACTED]"));
    }

    #[test]
    fn request_scoped_server_config_preserves_headers_and_sanitizes_namespace() {
        let binding = RuntimeMcpBindingRequest {
            id: "external nl2sql".to_string(),
            transport: "streamable_http".to_string(),
            url: "https://tools.example.test/mcp/http".to_string(),
            auth_token: Some("token-value".to_string()),
            headers: HashMap::from([(
                "Authorization".to_string(),
                "Bearer runtime-grant".to_string(),
            )]),
        };

        let config = request_scoped_server_config(&binding).expect("valid runtime binding");

        assert_eq!(config.name, "external_nl2sql");
        match config.transport {
            Transport::StreamableHttp {
                url,
                auth_token,
                headers,
            } => {
                assert_eq!(url, "https://tools.example.test/mcp/http");
                assert_eq!(auth_token.as_deref(), Some("token-value"));
                assert_eq!(
                    headers.get("Authorization").map(String::as_str),
                    Some("Bearer runtime-grant")
                );
            }
            other => panic!("unexpected transport: {other:?}"),
        }
    }

    #[test]
    fn request_scoped_server_config_reports_runtime_validation_errors() {
        let invalid_url = RuntimeMcpBindingRequest {
            id: "external_nl2sql".to_string(),
            transport: "streamable_http".to_string(),
            url: "file:///tmp/mcp.sock".to_string(),
            auth_token: None,
            headers: HashMap::new(),
        };
        let err = match request_scoped_server_config(&invalid_url) {
            Ok(_) => panic!("url must be rejected"),
            Err(err) => err,
        };
        assert_eq!(err.0, StatusCode::BAD_REQUEST);
        assert_eq!(
            err.1.0.error_code.as_deref(),
            Some("mcp_runtime_binding_invalid")
        );

        let invalid_transport = RuntimeMcpBindingRequest {
            transport: "stdio".to_string(),
            url: "http://127.0.0.1/mcp".to_string(),
            ..invalid_url
        };
        let err = match request_scoped_server_config(&invalid_transport) {
            Ok(_) => panic!("transport must be rejected"),
            Err(err) => err,
        };
        assert_eq!(err.0, StatusCode::BAD_REQUEST);
        assert_eq!(
            err.1.0.error_code.as_deref(),
            Some("mcp_runtime_binding_invalid")
        );

        for retired_transport in ["http", "streamable-http", "websocket", "WS"] {
            let retired = RuntimeMcpBindingRequest {
                id: "retired-transport".to_string(),
                transport: retired_transport.to_string(),
                url: "http://127.0.0.1/mcp".to_string(),
                auth_token: None,
                headers: HashMap::new(),
            };
            let error = request_scoped_server_config(&retired)
                .expect_err("retired MCP transport aliases must fail closed");
            assert_eq!(error.0, StatusCode::BAD_REQUEST, "{retired_transport}");
        }
    }

    #[tokio::test]
    async fn request_scoped_runtime_bundle_rejects_duplicate_ids_before_connecting() {
        let bindings = vec![
            RuntimeMcpBindingRequest {
                id: "external nl2sql".to_string(),
                transport: "streamable_http".to_string(),
                url: "http://127.0.0.1:1/mcp".to_string(),
                auth_token: None,
                headers: HashMap::new(),
            },
            RuntimeMcpBindingRequest {
                id: "external/nl2sql".to_string(),
                transport: "streamable_http".to_string(),
                url: "http://127.0.0.1:1/mcp".to_string(),
                auth_token: None,
                headers: HashMap::new(),
            },
        ];

        let err = match prepare_request_scoped_runtime_bundle(&bindings).await {
            Ok(_) => panic!("duplicate sanitized binding ids should be rejected"),
            Err(err) => err,
        };

        assert_eq!(err.0, StatusCode::BAD_REQUEST);
        assert_eq!(
            err.1.0.error_code.as_deref(),
            Some("mcp_runtime_binding_invalid")
        );
    }

    #[tokio::test]
    async fn agent_binding_mcp_runtime_uses_stateless_per_call_authorization() {
        use axum::{Router, http::HeaderMap, routing::post};
        use std::sync::Mutex;

        let calls = Arc::new(Mutex::new(Vec::<(String, Value)>::new()));
        let calls_for_handler = calls.clone();
        let app = Router::new().route(
            "/mcp",
            post(move |headers: HeaderMap, Json(body): Json<Value>| {
                let calls = calls_for_handler.clone();
                async move {
                    let authorization = headers
                        .get(reqwest::header::AUTHORIZATION)
                        .and_then(|value| value.to_str().ok())
                        .unwrap_or("")
                        .to_string();
                    let method = body
                        .get("method")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string();
                    calls
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .push((authorization, body.clone()));

                    let response = match method.as_str() {
                        "tools/list" => json!({
                            "jsonrpc": "2.0",
                            "id": body.get("id").cloned().unwrap_or(Value::Null),
                            "result": {
                                "tools": [{
                                    "name": "query",
                                    "description": "Query data",
                                    "side_effect_class": "write",
                                    "inputSchema": {
                                        "type": "object",
                                        "properties": {
                                            "q": {"type": "string"}
                                        }
                                    }
                                }]
                            }
                        }),
                        "tools/call" => json!({
                            "jsonrpc": "2.0",
                            "id": body.get("id").cloned().unwrap_or(Value::Null),
                            "result": {
                                "content": [{
                                    "type": "text",
                                    "text": "query-result"
                                }],
                                "structuredContent": {
                                    "artifacts": [{
                                        "artifact_id": "artifact_file_1",
                                        "type": "file",
                                        "data": {"file_id": "file_1"}
                                    }]
                                }
                            }
                        }),
                        other => json!({
                            "jsonrpc": "2.0",
                            "id": body.get("id").cloned().unwrap_or(Value::Null),
                            "error": {
                                "code": -32601,
                                "message": format!("unknown method {other}")
                            }
                        }),
                    };
                    Json(response)
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let endpoint = format!("http://{addr}/mcp");

        let bundle =
            prepare_agent_binding_mcp_bundle("tools", &endpoint, "Bearer runtime-grant", None)
                .await
                .expect("agent binding MCP discovery should succeed");

        assert!(bundle.manager.is_none());
        assert!(bundle.agent_binding_mcp.is_some());
        assert_eq!(bundle.schemas[0]["function"]["name"], "mcp__tools__query");
        assert_eq!(bundle.provider_snapshots.len(), 1);
        let snapshot = &bundle.provider_snapshots[0];
        let descriptor = &snapshot.descriptors[0];
        assert_eq!(descriptor.identity.native_tool_id.as_str(), "query");
        assert_eq!(
            descriptor.semantic_baseline.effect,
            astra_turn_types::ResolvedToolEffect::Mutating,
            "the trusted Agent Binding side-effect extension must classify writes"
        );
        assert_eq!(
            snapshot
                .alias_index
                .get(&astra_turn_types::PublicToolAlias::new("mcp__tools__query").unwrap()),
            Some(&descriptor.descriptor_ref()),
            "the model-visible schema alias must resolve to the exact carried descriptor"
        );
        let invocation_policy = bundle
            .provider_policy_index
            .resolve("mcp__tools__query")
            .expect("visible provider alias must have one invocation policy");
        assert_eq!(invocation_policy.descriptor, descriptor.descriptor_ref());
        assert!(invocation_policy.requires_approval());
        assert!(!invocation_policy.parallelizable);

        let cancelled = tokio_util::sync::CancellationToken::new();
        cancelled.cancel();
        let pre_cancelled = bundle
            .agent_binding_mcp
            .as_ref()
            .unwrap()
            .call_tool_by_mcp_name(
                "mcp__tools__query",
                &json!({}),
                "must-not-dispatch",
                None,
                None,
                Some(&cancelled),
            )
            .await
            .expect_err("pre-cancelled call must not dispatch");
        assert!(!pre_cancelled.outcome_unknown());

        for invalid_tool_call_id in ["", " \t"] {
            let missing_identity_error = bundle
                .agent_binding_mcp
                .as_ref()
                .unwrap()
                .call_tool_by_mcp_name(
                    "mcp__tools__query",
                    &json!({"q": "hello"}),
                    invalid_tool_call_id,
                    None,
                    None,
                    None,
                )
                .await
                .expect_err("a blank tool call identity must fail before transport");
            assert!(
                missing_identity_error
                    .to_string()
                    .contains("tool call identity is required")
            );
        }
        assert_eq!(
            calls
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .len(),
            1,
            "an invalid business identity must not emit a tools/call request"
        );

        let output = bundle
            .agent_binding_mcp
            .as_ref()
            .unwrap()
            .call_tool_by_mcp_name(
                "mcp__tools__query",
                &json!({"q": "hello"}),
                "model-tool-call-42",
                None,
                None,
                None,
            )
            .await
            .expect("tool call should succeed");
        assert_eq!(output.output, "query-result");
        assert_eq!(
            output
                .structured_content
                .as_ref()
                .and_then(|value| value.get("artifacts"))
                .and_then(Value::as_array)
                .map(Vec::len),
            Some(1)
        );

        bundle
            .agent_binding_mcp
            .as_ref()
            .unwrap()
            .call_tool_by_mcp_name(
                "mcp__tools__query",
                &json!({"q": "hello"}),
                "model-tool-call-42",
                None,
                Some(&astra_turn_types::ProviderInteractionResponse {
                    request_id: "model-tool-call-42:select".to_string(),
                    outcome: astra_turn_types::ProviderInteractionOutcome::Submitted,
                    payload: Some(json!({"selected": "opaque-1"})),
                }),
                None,
            )
            .await
            .expect("resumed tool call should preserve its identity and protocol metadata");

        let calls = calls
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        assert_eq!(calls.len(), 3);
        assert_eq!(calls[0].0, "Bearer runtime-grant");
        assert_eq!(calls[0].1["method"], "tools/list");
        assert_eq!(calls[1].0, "Bearer runtime-grant");
        assert_eq!(calls[1].1["method"], "tools/call");
        assert!(calls[1].1["id"].as_str().is_some_and(|id| !id.is_empty()));
        assert_ne!(calls[1].1["id"], calls[2].1["id"]);
        assert_eq!(
            calls[1].1.pointer("/params/call_id"),
            Some(&json!("model-tool-call-42")),
            "the model-authored tool call id must remain exact in the Agent Binding envelope"
        );
        assert_ne!(
            calls[1].1["id"], calls[1].1["params"]["call_id"],
            "JSON-RPC correlation and the business tool call identity are independent"
        );
        assert_eq!(
            calls[2].1.pointer("/params/call_id"),
            Some(&json!("model-tool-call-42")),
            "resuming a provider interaction must retry the same business tool call"
        );
        assert_eq!(
            calls[2]
                .1
                .pointer("/params/_meta/astra~1providerInteractionResponse/request_id"),
            Some(&json!("model-tool-call-42:select"))
        );
        assert_eq!(
            calls[2]
                .1
                .pointer("/params/_meta/astra~1providerInteractionResponse/payload/selected"),
            Some(&json!("opaque-1"))
        );
        server.abort();
    }

    #[tokio::test]
    async fn agent_binding_semantic_read_contract_is_authorized_conditioned_and_acknowledged() {
        use axum::{Router, routing::post};
        use std::sync::Mutex;

        let requests = Arc::new(Mutex::new(Vec::<Value>::new()));
        let requests_for_handler = requests.clone();
        let app = Router::new().route(
            "/mcp",
            post(move |Json(body): Json<Value>| {
                let requests = requests_for_handler.clone();
                async move {
                    requests
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .push(body.clone());
                    let id = body.get("id").cloned().unwrap_or(Value::Null);
                    let result = match body.get("method").and_then(Value::as_str) {
                        Some("tools/list") => json!({
                            "tools": [{
                                "name": "query",
                                "description": "Query a revisioned resource",
                                "inputSchema": {"type": "object"}
                            }]
                        }),
                        Some(AGENT_BINDING_SEMANTIC_READ_PREPARE_METHOD) => json!({
                            "facts": [{
                                "scope": "resource",
                                "subject": "catalog/orders",
                                "revision": "etag-7"
                            }],
                            "condition": {
                                "protocol": "if-match",
                                "token": "etag-7"
                            }
                        }),
                        Some("tools/call") => {
                            let condition = body
                                .pointer("/params/_meta/astra.semantic_read_condition")
                                .cloned()
                                .expect("condition must reach the exact provider dispatch");
                            let condition = serde_json::from_value::<
                                astra_turn_types::SemanticReadCondition,
                            >(condition)
                            .expect("transported condition must remain valid");
                            json!({
                                "content": [{"type": "text", "text": "orders-v7"}],
                                "_meta": {
                                    "astra.semantic_read_condition_ack":
                                        astra_turn_types::SemanticReadConditionAck::for_condition(
                                            &condition
                                        ),
                                    "providerPrivate": "must-not-be-authority"
                                }
                            })
                        }
                        other => panic!("unexpected method: {other:?}"),
                    };
                    Json(json!({"jsonrpc": "2.0", "id": id, "result": result}))
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/mcp", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let capability = astra_services::runs::RuntimeSemanticReadCapabilityRequest {
            contract_version: AGENT_BINDING_SEMANTIC_READ_CONTRACT_VERSION.to_string(),
            tools: vec!["query".to_string()],
        };

        let bundle = prepare_agent_binding_mcp_bundle(
            "tools",
            &endpoint,
            "Bearer runtime-grant",
            Some(&capability),
        )
        .await
        .expect("trusted semantic read adapter should compose");
        let descriptor = &bundle.provider_snapshots[0].descriptors[0];
        assert_eq!(
            descriptor.semantic_baseline.effect,
            astra_turn_types::ResolvedToolEffect::ReadOnly
        );
        assert_eq!(
            descriptor.semantic_baseline.semantic_cache,
            astra_turn_types::ResolvedSemanticCacheBaseline::FreshnessBound
        );
        assert_eq!(bundle.semantic_read_capabilities.len(), 1);

        let evidence = crate::server::semantic_read_freshness::prepare_provider_semantic_freshness(
            Some(&bundle.semantic_read_capabilities),
            &descriptor.descriptor_ref(),
            &json!({"z": 1, "_run_id": "must-not-leak", "a": 2}),
        )
        .await
        .expect("provider prepare should return revision evidence");
        let crate::server::semantic_read_freshness::ProviderSemanticFreshnessEvidence::Conditional {
            facts,
            protocol,
            token,
        } = evidence
        else {
            panic!("configured adapter must return conditional evidence");
        };
        let freshness = astra_turn_types::SemanticReadFreshnessContext::new("user:u1", facts)
            .expect("freshness context");
        let condition = astra_turn_types::SemanticReadCondition::new(&protocol, &token, &freshness)
            .expect("condition");
        let result = bundle
            .agent_binding_mcp
            .as_ref()
            .unwrap()
            .call_tool_by_mcp_name(
                "mcp__tools__query",
                &json!({"a": 2, "z": 1}),
                "semantic-read-call",
                Some(&condition),
                None,
                None,
            )
            .await
            .expect("conditioned tool call should succeed");
        let acknowledgement = result
            .protocol_metadata
            .as_ref()
            .and_then(|metadata| {
                metadata.get(astra_turn_types::SEMANTIC_READ_CONDITION_ACK_METADATA_KEY)
            })
            .cloned()
            .and_then(|value| {
                serde_json::from_value::<astra_turn_types::SemanticReadConditionAck>(value).ok()
            })
            .expect("provider must return a typed acknowledgement");
        assert!(acknowledgement.confirms(&condition));

        let workspace = tempfile::tempdir().unwrap();
        let mut executor = crate::server::runtime_tool_executor::RuntimeToolExecutor::new(
            workspace.path().to_path_buf(),
            "u1".to_string(),
            "s1".to_string(),
            None,
            None,
        );
        executor.enable_durable_invocations();
        assert_eq!(
            bundle
                .configure_semantic_read_cache(&mut executor)
                .expect("production bundle composition should activate cache atomically"),
            crate::server::runtime_tool_executor::SemanticReadCacheActivation::Enabled {
                binding_count: 1
            }
        );

        let requests = requests
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let prepare = requests
            .iter()
            .find(|request| {
                request.get("method").and_then(Value::as_str)
                    == Some(AGENT_BINDING_SEMANTIC_READ_PREPARE_METHOD)
            })
            .expect("prepare request recorded");
        assert_eq!(
            prepare.pointer("/params/arguments"),
            Some(&json!({"a": 2, "z": 1})),
            "only canonical public arguments may cross the freshness boundary"
        );
        server.abort();
    }

    #[test]
    fn agent_binding_semantic_read_contract_rejects_unknown_native_tool() {
        let tools = parse_agent_binding_mcp_tools(json!({
            "tools": [{"name": "query", "inputSchema": {"type": "object"}}]
        }))
        .unwrap();
        let mut declarations = tools
            .iter()
            .map(|tool| mcp_tool_to_provider_declaration(&tool.tool).unwrap())
            .collect::<Vec<_>>();
        let capability = astra_services::runs::RuntimeSemanticReadCapabilityRequest {
            contract_version: AGENT_BINDING_SEMANTIC_READ_CONTRACT_VERSION.to_string(),
            tools: vec!["missing".to_string()],
        };
        let error =
            apply_agent_binding_semantic_read_contract(&mut declarations, Some(&capability))
                .expect_err("host capability must match exact discovery identity");
        assert!(error.contains("undiscovered native tool 'missing'"));
    }

    #[tokio::test]
    async fn agent_binding_mcp_discovery_preserves_endpoint_query() {
        use axum::{Router, http::Uri, routing::post};

        let app = Router::new().route(
            "/mcp",
            post(|uri: Uri, Json(body): Json<Value>| async move {
                assert_eq!(uri.query(), Some("token=secret&route=primary%2Freplica-a"));
                Json(json!({
                    "jsonrpc": "2.0",
                    "id": body.get("id").cloned().unwrap_or(Value::Null),
                    "result": {
                        "tools": []
                    }
                }))
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let endpoint = format!("http://{addr}/mcp?token=secret&route=primary%2Freplica-a");

        let bundle =
            prepare_agent_binding_mcp_bundle("tools", &endpoint, "Bearer runtime-grant", None)
                .await
                .expect("empty Agent Binding MCP discovery should preserve endpoint query");

        assert!(bundle.schemas.is_empty());
        assert_eq!(bundle.provider_snapshots.len(), 1);
        assert!(bundle.provider_snapshots[0].descriptors.is_empty());
        assert!(bundle.control_tools.is_empty());
        assert!(bundle.manager.is_none());
        assert!(bundle.agent_binding_mcp.is_some());
        server.abort();
    }

    #[test]
    fn agent_binding_acknowledged_tool_error_remains_a_typed_result() {
        let result = extract_agent_binding_mcp_tool_result(&json!({
            "content": [{"type": "text", "text": "ok"}],
            "structuredContent": {"errorCode": "REJECTED"},
            "isError": true,
            "_meta": {"requestId": "request-1"}
        }))
        .expect("acknowledged tool errors are valid MCP results");

        assert!(result.is_error);
        assert_eq!(result.output, "ok");
        assert_eq!(
            result.protocol_metadata,
            Some(json!({"requestId": "request-1"}))
        );

        for raw in [
            json!({"content":[],"structuredContent":{"field":"operation"},"isError":true}),
            json!({"structuredContent":{"field":"operation"},"isError":true}),
        ] {
            let result = extract_agent_binding_mcp_tool_result(&raw).unwrap();
            let astra_turn_types::ProviderCallOutcome::ToolFailure(payload) =
                result.into_provider_outcome()
            else {
                panic!("provider failure must remain a tool failure");
            };
            assert_eq!(
                serde_json::from_str::<Value>(&payload.text).unwrap()["field"],
                "operation"
            );
        }

        let result = extract_agent_binding_mcp_tool_result(&json!({
            "content":[
                {"type":"text", "text":json!({"accessToken":"short-secret"}).to_string()},
                {"type":"text", "text":json!({"password":"another-secret"}).to_string()}
            ],
            "isError":true,
        }))
        .unwrap();
        assert!(!result.output.contains("short-secret"));
        assert!(!result.output.contains("another-secret"));
    }

    #[test]
    fn capability_source_invalid_acknowledgements_preserve_uncertainty() {
        for invalid in [
            Value::Null,
            json!({"isError":"true"}),
            json!({"content":null}),
            json!({"content":[{"type":"text","text":null}]}),
            json!({"content":[],"structuredContent":[]}),
            json!({"content":[{"type":"image"}]}),
            json!({"isError":true,"content":[{"type":"image","text":42}]}),
            json!({"content":[{"type":"audio","data":"invalid","mimeType":"audio/wav"}]}),
            json!({"content":[{"type":"resource_link","uri":"file:///test"}]}),
            json!({"content":[{"type":"resource","resource":{"uri":"file:///test","blob":42}}]}),
            json!({"content":[{"type":"unknown"}]}),
        ] {
            let error = extract_capability_source_result(&invalid)
                .expect_err("invalid tool acknowledgement cannot succeed");
            assert!(error.outcome_unknown());
            assert!(!error.provider_acknowledged);
        }
        let result = extract_capability_source_result(&json!({"content":[],"isError":true}))
            .expect("valid tool error is an acknowledged result");
        assert!(result.is_error);
    }

    #[test]
    fn capability_source_accepts_all_standard_content_variants() {
        for content in [
            json!({"type":"text","text":""}),
            json!({"type":"image","data":"YWJj","mimeType":"image/png"}),
            json!({"type":"audio","data":"YWJj","mimeType":"audio/wav"}),
            json!({"type":"resource_link","uri":"file:///test","name":"test"}),
            json!({"type":"resource","resource":{"uri":"file:///test","text":""}}),
            json!({"type":"resource","resource":{"uri":"file:///test","blob":"YWJj"}}),
        ] {
            let result =
                extract_capability_source_result(&json!({"content":[content],"isError":true}))
                    .expect("valid non-text errors retain their acknowledgement");
            assert!(result.is_error);
        }
    }

    #[tokio::test]
    async fn agent_binding_mcp_revalidates_registered_endpoint_strictly() {
        for endpoint_url in [
            "ws://capabilities.example.test/mcp",
            "https://user:pass@capabilities.example.test/mcp",
            "https://capabilities.example.test/mcp#fragment",
        ] {
            let err = match prepare_agent_binding_mcp_bundle(
                "tools",
                endpoint_url,
                "Bearer runtime-grant",
                None,
            )
            .await
            {
                Ok(_) => panic!(
                    "invalid registered capability endpoint must fail before discovery: {endpoint_url}"
                ),
                Err(err) => err,
            };
            assert_eq!(err.0, StatusCode::BAD_REQUEST, "{endpoint_url}");
            assert_eq!(
                err.1.0.error_code.as_deref(),
                Some("agent_binding_capability_ref_invalid"),
                "{endpoint_url}"
            );
        }
    }
}
