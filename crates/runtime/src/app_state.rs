use super::server::tool_transport::ToolExecutionService;
use super::*;
use crate::turn::services::NoopTurnAuxiliaryEventWriter;
use astra_services::auth;

const DEFAULT_NAME: &str = "Agent Engine API";
const DEFAULT_VERSION: &str = env!("CARGO_PKG_VERSION");
const DEFAULT_DOCS: &str = "";

#[async_trait]
pub trait HealthChecker: Send + Sync {
    async fn database_healthy(&self) -> bool;

    async fn database_health(&self) -> DatabaseHealth {
        if self.database_healthy().await {
            DatabaseHealth::Connected
        } else {
            DatabaseHealth::Unavailable
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DatabaseHealth {
    Connected,
    Unavailable,
    Misconfigured,
}

impl DatabaseHealth {
    pub fn is_healthy(self) -> bool {
        matches!(self, Self::Connected)
    }

    pub fn database_label(self) -> &'static str {
        match self {
            Self::Connected => "connected",
            Self::Unavailable => "unavailable",
            Self::Misconfigured => "misconfigured",
        }
    }
}

/// Forwards a Memoria API call (already enriched with session_id) to the Memoria backend.
/// Injectable so tests can capture/verify the forwarded body without a real network.
#[async_trait]
pub trait MemoriaForwarder: Send + Sync {
    async fn forward(
        &self,
        method: reqwest::Method,
        endpoint: &str,
        body: serde_json::Value,
    ) -> Result<serde_json::Value, String>;

    /// HTTP transports retain successful status codes for asynchronous writes.
    async fn forward_with_status(
        &self,
        method: reqwest::Method,
        endpoint: &str,
        body: serde_json::Value,
    ) -> Result<(reqwest::StatusCode, serde_json::Value), String> {
        self.forward(method, endpoint, body)
            .await
            .map(|value| (reqwest::StatusCode::OK, value))
    }

    /// Return readiness from the same transport that owns Memoria requests.
    /// Keeping this on the forwarder prevents startup, request, and health
    /// paths from inventing independent dependency truth.
    async fn health(&self) -> MemoriaHealth;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MemoriaHealth {
    Connected,
    Unavailable(String),
    Disabled,
}

struct MemoriaHealthProbe {
    cached: std::sync::RwLock<CachedMemoriaHealth>,
    refresh: tokio::sync::Mutex<()>,
    requested: tokio::sync::Notify,
}

struct CachedMemoriaHealth {
    value: MemoriaHealth,
    refreshed_at: Option<tokio::time::Instant>,
}

impl MemoriaHealthProbe {
    const MAX_AGE: std::time::Duration = std::time::Duration::from_secs(60);

    fn new(value: MemoriaHealth) -> Self {
        Self {
            cached: std::sync::RwLock::new(CachedMemoriaHealth {
                value,
                refreshed_at: None,
            }),
            refresh: tokio::sync::Mutex::new(()),
            requested: tokio::sync::Notify::new(),
        }
    }
}

impl MemoriaHealth {
    pub fn label(&self) -> &'static str {
        match self {
            Self::Connected => "connected",
            Self::Unavailable(_) => "unavailable",
            Self::Disabled => "disabled",
        }
    }

    pub fn is_degraded(&self) -> bool {
        matches!(self, Self::Unavailable(_))
    }
}

#[derive(Clone)]
pub(crate) struct TurnPersistenceState {
    pub(crate) auxiliary_event_writer: Arc<dyn TurnAuxiliaryEventWriter>,
}

impl Default for TurnPersistenceState {
    fn default() -> Self {
        Self {
            auxiliary_event_writer: Arc::new(NoopTurnAuxiliaryEventWriter),
        }
    }
}

#[derive(Clone)]
pub(crate) struct AdminState {
    pub(crate) authorizer: Arc<dyn AdminAuthorizer>,
    pub(crate) initializer: Arc<dyn AdminInitializer>,
    pub(crate) token_reader: Arc<dyn AdminTokenReader>,
    pub(crate) token_writer: Arc<dyn AdminTokenWriter>,
    pub(crate) audit_reader: Arc<dyn AdminAuditReader>,
    pub(crate) user_role_manager: Arc<dyn AdminUserRoleManager>,
    pub(crate) config_service: Arc<dyn astra_services::AdminConfigService>,
}

impl Default for AdminState {
    fn default() -> Self {
        Self {
            authorizer: Arc::new(auth::UnconfiguredAdminAuthorizer),
            initializer: Arc::new(auth::UnconfiguredAdminInitializer),
            token_reader: Arc::new(auth::UnconfiguredAdminTokenReader),
            token_writer: Arc::new(auth::UnconfiguredAdminTokenWriter),
            audit_reader: Arc::new(auth::UnconfiguredAdminAuditReader),
            user_role_manager: Arc::new(auth::UnconfiguredAdminUserRoleManager),
            config_service: Arc::new(astra_services::UnconfiguredAdminConfigService),
        }
    }
}

#[derive(Clone)]
pub(crate) struct ExecutionServicesState {
    pub(crate) edge_capacity_relay_origin: Option<String>,
    pub(crate) edge_registry_service: Arc<dyn EdgeRegistryService>,
    pub(crate) edge_dispatch_service: Arc<dyn EdgeDispatchService>,
    pub(crate) run_lifecycle_service: Arc<dyn RunLifecycleService>,
}

impl Default for ExecutionServicesState {
    fn default() -> Self {
        Self {
            edge_capacity_relay_origin: None,
            edge_registry_service: Arc::new(UnconfiguredEdgeRegistryService),
            edge_dispatch_service: Arc::new(UnconfiguredEdgeDispatchService),
            run_lifecycle_service: Arc::new(UnconfiguredRunLifecycleService),
        }
    }
}

#[derive(Clone)]
pub struct AppState {
    pub(crate) service_info: ServiceInfo,
    pub(crate) health_checker: Arc<dyn HealthChecker>,
    pub(crate) auth_service: Arc<dyn AuthService>,
    pub(crate) session_service: Arc<dyn SessionService>,
    pub(crate) run_observation: Arc<crate::server::session::run_observation::RunObservation>,
    pub(crate) run_admissions: tokio::sync::broadcast::Sender<astra_services::runs::RunTreeNotice>,
    pub(crate) run_capacity: tokio::sync::broadcast::Sender<astra_services::runs::RunTreeNotice>,
    pub(crate) run_observation_peers: Option<crate::server::session::run_observation::Peers>,
    pub(crate) event_service: Arc<dyn EventService>,
    pub(crate) model_service: Arc<dyn ModelService>,
    pub(crate) model_catalog_cache: astra_services::models::AuthorizedModelCatalogCache,
    pub(crate) marketplace_service: Arc<dyn MarketplaceService>,
    pub(crate) session_audit_service: Arc<dyn SessionAuditService>,
    pub(crate) skill_service: Arc<dyn SkillService>,
    pub(crate) mcp_registry_service: Arc<dyn astra_services::McpRegistryService>,
    pub(crate) agent_binding_service: Arc<dyn astra_services::AgentBindingService>,
    pub(crate) llm_trusted_domain_service:
        Arc<dyn astra_services::llm_trusted_domains::LlmTrustedDomainService>,
    pub(crate) introspection_service: Arc<dyn IntrospectionService>,
    pub(crate) reflect_service: Arc<dyn ReflectService>,
    pub(crate) fernet_encryptor: FernetTokenEncryptor,
    pub(crate) turn_persistence: TurnPersistenceState,
    pub(crate) execution: ExecutionServicesState,
    pub(crate) admin: AdminState,
    pub(crate) artifact_signing_secret: String,
    pub memoria_base_url: String,
    pub memoria_master_key: Option<String>,
    pub memoria_forwarder: Arc<dyn MemoriaForwarder>,
    /// True only when the application composition explicitly injects a
    /// forwarder (normally an in-process test double). Production BYOK calls
    /// resolve a per-user credential instead of falling back to the
    /// server-wide forwarder merely because one is configured.
    pub(crate) memoria_forwarder_is_override: bool,
    /// Trusted self-hosted deployments may explicitly allow the configured
    /// master only when a user's scoped credential lookup reports no binding.
    /// Persisted consent and lookup errors never select this fallback.
    pub(crate) memoria_self_hosted_fallback_enabled: bool,
    memoria_health: Arc<MemoriaHealthProbe>,
    pub shared_pool: Option<SharedPool>,
    /// Auxiliary database pools owned by the application lifecycle, such as
    /// the bounded control-plane reservation used by auth and health checks.
    /// They must be closed with `shared_pool` during graceful shutdown.
    pub(crate) auxiliary_pools: Vec<SharedPool>,
    /// Owner-neutral Matrix pool, journal ingestion, sync persistence, and shutdown tracking.
    pub(crate) matrix_cloud_runtime: Option<Arc<crate::matrix_cloud_runtime::MatrixCloudRuntime>>,
    /// Edge §5.5 callbacks (`/tools/result`, `/approval/respond`); keys via [`astra_turn_core::edge_ledger`].
    pub(crate) edge_callback_ledger:
        Arc<tokio::sync::Mutex<std::collections::HashMap<String, serde_json::Value>>>,
    /// Delegation engine — coordinates multi-agent runs.
    pub(crate) delegation_engine: Option<Arc<crate::server::delegation::engine::DelegationEngine>>,
    /// Per-user resource governor for limit checking and usage tracking (Phase 5).
    pub resource_governor: std::sync::Arc<dyn astra_services::resource_governor::ResourceGovernor>,
    /// Canonical branch authority. Production always wires the database
    /// adapter; `None` exists only for narrow unit fixtures and cannot
    /// validate an authority-bearing request.
    pub(crate) session_context_coordinator:
        Option<Arc<dyn astra_services::SessionContextCoordinator>>,
    pub(crate) session_handoff_service: Option<Arc<astra_services::DatabaseSessionHandoffService>>,
    pub(crate) session_fork_coordinator:
        Option<Arc<astra_services::DatabaseSessionForkCoordinator>>,
    pub(crate) execution_grant_signer: Option<Arc<astra_services::ExecutionGrantSigner>>,
    pub(crate) session_actor_id: String,
    /// Live edge agent WebSocket connections for remote tool execution (Phase 6).
    pub edge_connection_pool: astra_server_types::edge_connection_pool::EdgeConnectionPool,
    /// Shared ToolExecutionService for admin-controllable disabled_tool_offers.
    /// All executors share a clone of this service so admin API changes
    /// take effect immediately on in-flight sessions.
    pub tool_execution_service: ToolExecutionService,
    /// Shared HTTP client for upstream LLM proxy requests (completions handler).
    /// Reuses connection pool and TLS state across requests.
    pub(crate) http_client: reqwest::Client,
    /// Cloud-authoritative repository for plan state and step-run history.
    /// Defaults to [`astra_plan::InMemoryPlanRepository`]; production wires
    /// [`astra_plan::CloudPlanRepository`] backed by the MatrixOne pool.
    pub(crate) plan_repo: Arc<dyn astra_plan::PlanRepository>,
    pub(crate) cors_origins: Option<String>,
    /// Prometheus-style metrics registry. Shared across handlers and the
    /// pipeline so /metrics exposes a single source of truth.
    pub(crate) metrics_registry: Arc<astra_turn_core::pipeline_metrics::MetricsRegistry>,
    /// Multi-agent coordination metrics — scraped into metrics_registry on each
    /// /metrics request for a unified exposition endpoint.
    pub(crate) multi_agent_metrics: astra_services::multi_agent::SharedMultiAgentMetrics,
}

impl AppState {
    /// Shared §5.5 ledger (`POST /tools/result`, `POST /approval/respond`).
    pub fn edge_callback_ledger(
        &self,
    ) -> Arc<tokio::sync::Mutex<std::collections::HashMap<String, serde_json::Value>>> {
        self.edge_callback_ledger.clone()
    }

    pub fn new(service_info: ServiceInfo, health_checker: Arc<dyn HealthChecker>) -> Self {
        let default_memoria = astra_core::MemoriaSettings::from_env();
        let edge_connection_pool =
            astra_server_types::edge_connection_pool::EdgeConnectionPool::new();
        let tool_execution_service = ToolExecutionService::builder()
            .edge_connection_pool(edge_connection_pool.clone())
            .build();
        Self {
            service_info,
            health_checker,
            auth_service: Arc::new(auth::UnconfiguredAuthService),
            session_service: Arc::new(auth::UnconfiguredSessionService),
            run_observation: Default::default(),
            run_admissions: tokio::sync::broadcast::channel(256).0,
            run_capacity: tokio::sync::broadcast::channel(256).0,
            run_observation_peers: None,
            event_service: Arc::new(UnconfiguredEventService),
            model_service: Arc::new(UnconfiguredModelService),
            model_catalog_cache: Default::default(),
            marketplace_service: Arc::new(UnconfiguredMarketplaceService),
            session_audit_service: Arc::new(UnconfiguredSessionAuditService),
            skill_service: Arc::new(UnconfiguredSkillService),
            mcp_registry_service: Arc::new(astra_services::UnconfiguredMcpRegistryService),
            agent_binding_service: Arc::new(astra_services::UnconfiguredAgentBindingService),
            llm_trusted_domain_service: Arc::new(
                astra_services::llm_trusted_domains::UnconfiguredLlmTrustedDomainService,
            ),
            introspection_service: Arc::new(UnconfiguredIntrospectionService),
            reflect_service: Arc::new(UnconfiguredReflectService),
            fernet_encryptor: FernetTokenEncryptor::new("dev-key-not-for-production")
                .or_else(|_| FernetTokenEncryptor::new("0123456789abcdef"))
                .unwrap_or_else(|e| {
                    tracing::warn!(
                        target: "astra_runtime::app_state",
                        error = %e,
                        "fallback encryption init failed; using insecure default key"
                    );
                    // Last resort: use a deterministic key so the app doesn't crash.
                    FernetTokenEncryptor::new("abcdefghijklmnop").expect("hardcoded key must work")
                }),
            turn_persistence: TurnPersistenceState::default(),
            execution: ExecutionServicesState::default(),
            admin: AdminState::default(),
            artifact_signing_secret: "dev-artifact-signing-secret-change-me".to_string(),
            memoria_base_url: default_memoria.base_url,
            memoria_master_key: default_memoria.master_key,
            memoria_forwarder: Arc::new(NoopMemoriaForwarder),
            memoria_forwarder_is_override: false,
            memoria_self_hosted_fallback_enabled: false,
            memoria_health: Arc::new(MemoriaHealthProbe::new(MemoriaHealth::Disabled)),
            shared_pool: None,
            auxiliary_pools: Vec::new(),
            matrix_cloud_runtime: None,
            edge_callback_ledger: Arc::new(tokio::sync::Mutex::new(
                std::collections::HashMap::new(),
            )),
            delegation_engine: None,
            resource_governor: std::sync::Arc::new(
                astra_services::resource_governor::InMemoryResourceGovernor::new(),
            ),
            session_context_coordinator: None,
            session_handoff_service: None,
            session_fork_coordinator: None,
            execution_grant_signer: None,
            session_actor_id: std::env::var("ASTRA_POD_ID")
                .ok()
                .filter(|value| !value.trim().is_empty())
                .unwrap_or_else(|| format!("astra-runtime-{}", uuid::Uuid::new_v4())),
            edge_connection_pool,
            tool_execution_service,
            http_client: reqwest::Client::builder()
                .no_proxy()
                .connect_timeout(std::time::Duration::from_secs(30))
                .timeout(std::time::Duration::from_secs(120))
                .build()
                .expect("failed to build shared HTTP client"),
            plan_repo: Arc::new(astra_plan::InMemoryPlanRepository::new()),
            cors_origins: None,
            metrics_registry: Arc::new(astra_turn_core::pipeline_metrics::MetricsRegistry::new()),
            multi_agent_metrics: astra_services::multi_agent::shared_metrics(),
        }
    }

    pub fn with_cors_origins(mut self, cors_origins: Option<String>) -> Self {
        self.cors_origins = cors_origins;
        self
    }

    pub fn with_session_context_authority(
        mut self,
        coordinator: Arc<dyn astra_services::SessionContextCoordinator>,
        signer: Arc<astra_services::ExecutionGrantSigner>,
    ) -> Self {
        self.session_context_coordinator = Some(coordinator);
        self.execution_grant_signer = Some(signer);
        self
    }

    pub fn with_session_handoff_service(
        mut self,
        service: Arc<astra_services::DatabaseSessionHandoffService>,
    ) -> Self {
        self.session_handoff_service = Some(service);
        self
    }

    pub fn with_session_fork_coordinator(
        mut self,
        coordinator: Arc<astra_services::DatabaseSessionForkCoordinator>,
    ) -> Self {
        self.session_fork_coordinator = Some(coordinator);
        self
    }

    /// Inject the plan repository — production wires
    /// [`astra_plan::CloudPlanRepository`]; tests typically keep the default
    /// [`astra_plan::InMemoryPlanRepository`].
    pub fn with_plan_repository(mut self, repo: Arc<dyn astra_plan::PlanRepository>) -> Self {
        self.plan_repo = repo;
        self
    }

    pub fn with_memoria_config(
        mut self,
        base_url: impl Into<String>,
        master_key: Option<String>,
    ) -> Self {
        let base_url = base_url.into();
        let initial = if let Some(key) = master_key.as_ref().filter(|key| !key.is_empty()) {
            self.memoria_forwarder =
                Arc::new(ReqwestMemoriaForwarder::new(base_url.clone(), key.clone()));
            MemoriaHealth::Unavailable("probe pending".to_string())
        } else {
            self.memoria_forwarder = Arc::new(NoopMemoriaForwarder);
            MemoriaHealth::Disabled
        };
        self.memoria_forwarder_is_override = false;
        self.memoria_self_hosted_fallback_enabled = false;
        self.memoria_health = Arc::new(MemoriaHealthProbe::new(initial));
        self.memoria_base_url = base_url;
        self.memoria_master_key = master_key;
        self
    }

    /// Report the health of in-process memory. Memory requests themselves reach
    /// it through the owner authority resolved for each call.
    pub fn with_inline_memory(mut self, memory: Arc<dyn astra_memoria::InlineMemory>) -> Self {
        self = self.with_memoria_config("inline-memory", None);
        self.memoria_forwarder = Arc::new(InlineMemoryHealth(memory));
        self.memoria_health = Arc::new(MemoriaHealthProbe::new(MemoriaHealth::Unavailable(
            "probe pending".to_string(),
        )));
        self
    }

    pub fn with_self_hosted_memoria_fallback(mut self, enabled: bool) -> Self {
        self.memoria_self_hosted_fallback_enabled = enabled
            && self
                .memoria_master_key
                .as_deref()
                .is_some_and(|key| !key.is_empty());
        self
    }

    /// Inject a custom MemoriaForwarder (for testing).
    pub fn with_memoria_forwarder(mut self, forwarder: Arc<dyn MemoriaForwarder>) -> Self {
        self.memoria_forwarder = forwarder;
        self.memoria_forwarder_is_override = true;
        self.memoria_health = Arc::new(MemoriaHealthProbe::new(MemoriaHealth::Unavailable(
            "probe pending".to_string(),
        )));
        self
    }

    pub fn cached_memoria_health(&self) -> MemoriaHealth {
        astra_core::sync_poison::recover_rwlock_read(&self.memoria_health.cached)
            .value
            .clone()
    }

    /// Only explicit diagnostics can wake the probe. Notify holds at most one
    /// pending request, even if many readers observe the same stale result.
    pub(crate) fn memoria_health_for_diagnostics(&self) -> (MemoriaHealth, Option<u64>) {
        let cached = astra_core::sync_poison::recover_rwlock_read(&self.memoria_health.cached);
        if cached.value == MemoriaHealth::Disabled {
            return (MemoriaHealth::Disabled, None);
        }
        let age = cached.refreshed_at.map(|at| at.elapsed());
        if age.is_none_or(|age| age >= MemoriaHealthProbe::MAX_AGE) {
            self.memoria_health.requested.notify_one();
        }
        (cached.value.clone(), age.map(|age| age.as_secs()))
    }

    pub(crate) async fn refresh_requested_memoria_health(&self) {
        self.memoria_health.requested.notified().await;
        self.refresh_memoria_health_if_stale(MemoriaHealthProbe::MAX_AGE)
            .await;
    }

    /// Refresh a capability probe at most once per `max_age`. The lock is
    /// rechecked after acquisition, so concurrent callers collapse into one
    /// outbound request instead of serially replaying the same probe.
    pub async fn refresh_memoria_health_if_stale(
        &self,
        max_age: std::time::Duration,
    ) -> MemoriaHealth {
        let _refresh = self.memoria_health.refresh.lock().await;
        {
            let cached = astra_core::sync_poison::recover_rwlock_read(&self.memoria_health.cached);
            if cached.refreshed_at.is_some_and(|at| at.elapsed() < max_age) {
                return cached.value.clone();
            }
        }
        let value = self.memoria_forwarder.health().await;
        *astra_core::sync_poison::recover_rwlock_write(&self.memoria_health.cached) =
            CachedMemoriaHealth {
                value: value.clone(),
                refreshed_at: Some(tokio::time::Instant::now()),
            };
        value
    }

    pub fn with_admin_authorizer(mut self, admin_authorizer: Arc<dyn AdminAuthorizer>) -> Self {
        self.admin.authorizer = admin_authorizer;
        self
    }

    pub fn with_admin_config_service(
        mut self,
        admin_config_service: Arc<dyn astra_services::AdminConfigService>,
    ) -> Self {
        self.admin.config_service = admin_config_service;
        self
    }

    pub fn with_auth_service(mut self, auth_service: Arc<dyn AuthService>) -> Self {
        self.auth_service = auth_service;
        self
    }

    pub fn with_session_service(mut self, session_service: Arc<dyn SessionService>) -> Self {
        self.session_service = session_service;
        self
    }

    pub fn with_event_service(mut self, event_service: Arc<dyn EventService>) -> Self {
        self.event_service = event_service;
        self
    }

    pub fn with_model_service(mut self, model_service: Arc<dyn ModelService>) -> Self {
        self.model_service = model_service;
        self
    }

    pub fn with_marketplace_service(
        mut self,
        marketplace_service: Arc<dyn MarketplaceService>,
    ) -> Self {
        self.marketplace_service = marketplace_service;
        self
    }

    pub fn with_session_audit_service(
        mut self,
        session_audit_service: Arc<dyn SessionAuditService>,
    ) -> Self {
        self.session_audit_service = session_audit_service;
        self
    }

    pub fn with_skill_service(mut self, skill_service: Arc<dyn SkillService>) -> Self {
        self.skill_service = skill_service;
        self
    }

    pub fn with_mcp_registry_service(
        mut self,
        mcp_registry_service: Arc<dyn astra_services::McpRegistryService>,
    ) -> Self {
        self.mcp_registry_service = mcp_registry_service;
        self
    }

    pub fn with_agent_binding_service(
        mut self,
        agent_binding_service: Arc<dyn astra_services::AgentBindingService>,
    ) -> Self {
        self.agent_binding_service = agent_binding_service;
        self
    }

    pub fn with_llm_trusted_domain_service(
        mut self,
        service: Arc<dyn astra_services::llm_trusted_domains::LlmTrustedDomainService>,
    ) -> Self {
        self.llm_trusted_domain_service = service;
        self
    }

    pub fn with_fernet_encryptor(mut self, encryptor: FernetTokenEncryptor) -> Self {
        self.fernet_encryptor = encryptor;
        self
    }

    pub fn with_introspection_service(
        mut self,
        introspection_service: Arc<dyn IntrospectionService>,
    ) -> Self {
        self.introspection_service = introspection_service;
        self
    }

    pub fn with_reflect_service(mut self, reflect_service: Arc<dyn ReflectService>) -> Self {
        self.reflect_service = reflect_service;
        self
    }

    pub fn with_turn_auxiliary_event_writer(
        mut self,
        turn_auxiliary_event_writer: Arc<dyn TurnAuxiliaryEventWriter>,
    ) -> Self {
        self.turn_persistence.auxiliary_event_writer = turn_auxiliary_event_writer;
        self
    }

    pub fn with_run_lifecycle_service(
        mut self,
        run_lifecycle_service: Arc<dyn RunLifecycleService>,
    ) -> Self {
        self.execution.run_lifecycle_service = run_lifecycle_service;
        self
    }

    pub fn with_edge_registry_service(
        mut self,
        edge_registry_service: Arc<dyn EdgeRegistryService>,
    ) -> Self {
        self.execution.edge_registry_service = edge_registry_service;
        self
    }

    /// Operator-owned address of this exact node, never a load-balanced
    /// service URL or an endpoint supplied by an Edge or invocation.
    pub fn with_edge_capacity_relay_origin(mut self, origin: String) -> Result<Self, String> {
        crate::server::validate_relay_origin(&origin)
            .map_err(|_| "invalid Edge capacity node origin".to_string())?;
        self.execution.edge_capacity_relay_origin = Some(origin);
        Ok(self)
    }

    pub fn with_edge_dispatch_service(
        mut self,
        edge_dispatch_service: Arc<dyn EdgeDispatchService>,
    ) -> Self {
        self.execution.edge_dispatch_service = edge_dispatch_service;
        self
    }

    pub fn with_tool_execution_service(
        mut self,
        tool_execution_service: ToolExecutionService,
    ) -> Self {
        self.tool_execution_service = tool_execution_service;
        self
    }

    pub fn with_admin_initializer(mut self, admin_initializer: Arc<dyn AdminInitializer>) -> Self {
        self.admin.initializer = admin_initializer;
        self
    }

    pub fn with_admin_token_reader(
        mut self,
        admin_token_reader: Arc<dyn AdminTokenReader>,
    ) -> Self {
        self.admin.token_reader = admin_token_reader;
        self
    }

    pub fn with_admin_token_writer(
        mut self,
        admin_token_writer: Arc<dyn AdminTokenWriter>,
    ) -> Self {
        self.admin.token_writer = admin_token_writer;
        self
    }

    pub fn with_admin_audit_reader(
        mut self,
        admin_audit_reader: Arc<dyn AdminAuditReader>,
    ) -> Self {
        self.admin.audit_reader = admin_audit_reader;
        self
    }

    pub fn with_admin_user_role_manager(
        mut self,
        admin_user_role_manager: Arc<dyn AdminUserRoleManager>,
    ) -> Self {
        self.admin.user_role_manager = admin_user_role_manager;
        self
    }

    pub fn with_artifact_signing_secret(
        mut self,
        artifact_signing_secret: impl Into<String>,
    ) -> Self {
        self.artifact_signing_secret = artifact_signing_secret.into();
        self
    }

    pub fn with_shared_pool(mut self, pool: SharedPool) -> Self {
        self.shared_pool = Some(pool);
        self
    }

    pub(crate) fn with_auxiliary_pools(mut self, pools: Vec<SharedPool>) -> Self {
        self.auxiliary_pools = pools;
        self
    }

    /// Stop application-owned database workers and close every pool whose
    /// lifetime belongs to this application.
    ///
    /// Services retain cloneable pool handles, so callers should invoke this
    /// only after stopping request processing. Matrix ingestion and audit
    /// workers are drained before their shared pool is closed.
    /// A timeout leaves admission closed and reports an incomplete drain.
    /// The owner can await close again after the last checkout returns.
    pub async fn close_database_pools(&self) -> std::io::Result<()> {
        // Provider settlement ownership is process-scoped so a detached
        // reconciliation job can outlive the request that admitted it. Drain
        // those jobs while the database pool is still usable; otherwise a
        // lifecycle that closes its pool can strand reservations in the
        // global coordinator and make later provider admissions fail closed
        // at capacity.
        if !crate::turn::llm::durable::wait_for_provider_settlement_coordinator(
            std::time::Duration::from_secs(2),
        )
        .await
        {
            tracing::warn!(
                "provider settlement coordinator did not drain before database pool shutdown"
            );
        }
        if let Some(runtime) = self.matrix_cloud_runtime.as_ref() {
            runtime.shutdown_ingestion_and_wait().await;
        }
        // Signal every pool before waiting for any one pool's checkouts.
        // A slow return must not leave control-plane admission open.
        let pools = self
            .shared_pool
            .iter()
            .map(|pool| ("shared", pool))
            .chain(self.auxiliary_pools.iter().map(|pool| ("auxiliary", pool)));
        futures_util::future::join_all(pools.map(|(role, pool)| async move {
            tokio::time::timeout(Duration::from_secs(10), pool.close())
                .await
                .map_err(|_| {
                    let stats = pool.stats();
                    std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        format!(
                            "{role} database pool did not close within 10s (size={}, idle={}, capacity={})",
                            stats.size, stats.num_idle, stats.max_connections
                        ),
                    )
                })
        }))
        .await
        .into_iter()
        .collect()
    }

    /// Begin graceful Run shutdown and drain tasks before removing durable
    /// resources or closing pools. New Run admissions stop during this drain.
    pub async fn drain_background_runs(&self, timeout: std::time::Duration) -> bool {
        let drained = self
            .execution
            .run_lifecycle_service
            .drain_background_tasks(timeout)
            .await;
        if drained && let Some(runtime) = self.matrix_cloud_runtime.as_ref() {
            runtime.shutdown_ingestion_and_wait().await;
        }
        drained
    }

    /// Abort server-owned run tasks after a preceding passive drain could not
    /// settle them before shutdown.
    pub async fn stop_background_runs(&self, timeout: std::time::Duration) -> bool {
        self.execution
            .run_lifecycle_service
            .stop_background_tasks_for_shutdown(timeout)
            .await
    }

    pub fn with_matrix_cloud_runtime(
        mut self,
        rt: Option<Arc<crate::matrix_cloud_runtime::MatrixCloudRuntime>>,
    ) -> Self {
        self.matrix_cloud_runtime = rt;
        self
    }

    pub fn with_delegation_engine(
        mut self,
        engine: Arc<crate::server::delegation::engine::DelegationEngine>,
    ) -> Self {
        self.delegation_engine = Some(engine);
        self
    }

    pub fn with_resource_governor(
        mut self,
        governor: Arc<dyn astra_services::resource_governor::ResourceGovernor>,
    ) -> Self {
        self.resource_governor = governor;
        self
    }

    /// Shared Prometheus-style metrics registry. Handlers and pipeline code
    /// register/increment counters here; `/metrics` renders its contents.
    pub fn metrics_registry(&self) -> Arc<astra_turn_core::pipeline_metrics::MetricsRegistry> {
        self.metrics_registry.clone()
    }

    /// Access the delegation engine (if configured).
    pub fn delegation_engine(
        &self,
    ) -> Option<&Arc<crate::server::delegation::engine::DelegationEngine>> {
        self.delegation_engine.as_ref()
    }
}

#[derive(Clone, Debug)]
pub struct ServiceInfo {
    pub(crate) name: String,
    pub(crate) version: String,
    pub(crate) docs: String,
}

impl ServiceInfo {
    pub fn new(
        name: impl Into<String>,
        version: impl Into<String>,
        docs: impl Into<String>,
    ) -> Self {
        Self {
            name: name.into(),
            version: version.into(),
            docs: docs.into(),
        }
    }
}

impl Default for ServiceInfo {
    fn default() -> Self {
        Self::new(DEFAULT_NAME, DEFAULT_VERSION, DEFAULT_DOCS)
    }
}

/// Bound memory inventory responses before allocating the full body.
pub(crate) async fn read_memoria_response(
    mut response: reqwest::Response,
    method: &reqwest::Method,
    endpoint: &str,
) -> Result<String, String> {
    if *method != reqwest::Method::GET || endpoint != "/v1/memories" {
        return response
            .text()
            .await
            .map_err(|error| format!("Memoria response read error: {error}"));
    }

    if !response.status().is_success() {
        return Ok(ReqwestMemoriaForwarder::bounded_error_body(response, 4096).await);
    }
    let limit = astra_server_types::MEMORY_LIST_MAX_RESPONSE_BYTES;
    let too_large = || {
        format!(
            "Memoria error 502 Bad Gateway: {}",
            astra_server_types::MEMORY_LIST_TOO_LARGE
        )
    };
    if response
        .content_length()
        .is_some_and(|size| size > limit as u64)
    {
        return Err(too_large());
    }
    let mut body = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|error| format!("Memoria response read error: {error}"))?
    {
        let remaining = limit.saturating_sub(body.len());
        if chunk.len() > remaining {
            return Err(too_large());
        }
        body.extend_from_slice(&chunk);
    }
    String::from_utf8(body).map_err(|error| format!("Memoria response is not UTF-8: {error}"))
}

/// Calls Memoria over HTTP using the server's MEMORIA_MASTER_KEY.
pub struct ReqwestMemoriaForwarder {
    pub base_url: String,
    pub master_key: String,
    client: reqwest::Client,
    health_timeout: std::time::Duration,
}

impl ReqwestMemoriaForwarder {
    pub fn new(base_url: String, master_key: String) -> Self {
        Self::new_with_timeouts(
            base_url,
            master_key,
            std::time::Duration::from_secs(10),
            std::time::Duration::from_secs(30),
        )
    }

    /// Build a forwarder with custom connect/request timeouts. Tests use this
    /// to shorten the black-hole timeout from 30s → 200ms without changing
    /// production defaults.
    pub fn new_with_timeouts(
        base_url: String,
        master_key: String,
        connect_timeout: std::time::Duration,
        request_timeout: std::time::Duration,
    ) -> Self {
        let client = reqwest::Client::builder()
            .no_proxy()
            .connect_timeout(connect_timeout)
            .timeout(request_timeout)
            .build()
            .expect("failed to build Memoria HTTP client");
        Self {
            base_url,
            master_key,
            client,
            health_timeout: request_timeout.min(std::time::Duration::from_secs(5)),
        }
    }

    fn request_builder(
        &self,
        method: reqwest::Method,
        endpoint: &str,
        body: &serde_json::Value,
    ) -> Result<reqwest::RequestBuilder, String> {
        let url = format!("{}{}", self.base_url, endpoint);
        let mut payload = body.clone();
        let object = payload
            .as_object_mut()
            .ok_or_else(|| "Memoria master-key request requires a JSON object body".to_string())?;
        let authenticated_user_id = object
            .remove("user_id")
            .and_then(|value| value.as_str().map(str::trim).map(str::to_string))
            .filter(|user_id| !user_id.is_empty())
            .ok_or_else(|| {
                "Memoria master-key request requires an authenticated owner".to_string()
            })?;
        let request = self.client.request(method.clone(), url).header(
            "Authorization",
            format!("Memoria-Owner {}", self.master_key),
        );
        // Memoria's owner-scoped list endpoint is a GET with query
        // parameters.  Keep the existing JSON body for write/POST/PUT
        // routes, but never send a JSON body on GET: some HTTP servers ignore
        // it and silently return an unscoped/default page.
        let request = if method == reqwest::Method::GET {
            request.query(&payload)
        } else {
            request.json(&payload)
        };
        // Astra authenticates the caller before reaching this boundary and
        // overwrites body.user_id. Memoria's master-key mode derives its
        // storage scope from X-User-Id, not from arbitrary request fields.
        // Project the authenticated principal into the transport header, and
        // keep that transport-only identity out of endpoint domain payloads.
        Ok(request.header("X-User-Id", authenticated_user_id))
    }

    async fn bounded_error_body(mut response: reqwest::Response, limit: usize) -> String {
        let mut body = Vec::with_capacity(limit.min(1024));
        while body.len() < limit {
            let Ok(Some(chunk)) = response.chunk().await else {
                break;
            };
            let remaining = limit - body.len();
            body.extend_from_slice(&chunk[..chunk.len().min(remaining)]);
        }
        String::from_utf8_lossy(&body).into_owned()
    }

    fn owner_scoped_error(status: reqwest::StatusCode, body: &str) -> String {
        if status == reqwest::StatusCode::UNAUTHORIZED {
            return format!(
                "Memoria error {status}: owner-scoped authentication failed; verify MEMORIA_MASTER_KEY and upgrade Memoria to a version that supports the Memoria-Owner authorization scheme. Backend response: {body}"
            );
        }
        format!("Memoria error {status}: {body}")
    }
}

#[async_trait]
impl MemoriaForwarder for ReqwestMemoriaForwarder {
    async fn forward(
        &self,
        method: reqwest::Method,
        endpoint: &str,
        body: serde_json::Value,
    ) -> Result<serde_json::Value, String> {
        self.forward_with_status(method, endpoint, body)
            .await
            .map(|(_, body)| body)
    }

    async fn forward_with_status(
        &self,
        method: reqwest::Method,
        endpoint: &str,
        body: serde_json::Value,
    ) -> Result<(reqwest::StatusCode, serde_json::Value), String> {
        let resp = self
            .request_builder(method.clone(), endpoint, &body)?
            .send()
            .await
            .map_err(|e| format!("Memoria request failed: {e}"))?;
        let status = resp.status();
        if !status.is_success() {
            let text = Self::bounded_error_body(resp, 4096).await;
            return Err(Self::owner_scoped_error(status, &text));
        }
        let text = read_memoria_response(resp, &method, endpoint).await?;
        if text.trim().is_empty() {
            return Ok((status, serde_json::json!({})));
        }
        serde_json::from_str(&text)
            .map(|body| (status, body))
            .map_err(|e| format!("Memoria parse error: {e}"))
    }

    async fn health(&self) -> MemoriaHealth {
        let url = format!("{}/v1/health/analyze", self.base_url.trim_end_matches('/'));
        match self
            .client
            .get(url)
            .header("Authorization", format!("Bearer {}", self.master_key))
            .timeout(self.health_timeout)
            .send()
            .await
        {
            Ok(response) if response.status().is_success() => MemoriaHealth::Connected,
            Ok(response) => {
                let status = response.status();
                let body = Self::bounded_error_body(response, 1024).await;
                MemoriaHealth::Unavailable(format!("status={status}, body={body}"))
            }
            Err(error) => MemoriaHealth::Unavailable(error.to_string()),
        }
    }
}

/// Inline memory has no deployment-wide owner, so nothing can be forwarded
/// without a resolved account.
struct InlineMemoryHealth(Arc<dyn astra_memoria::InlineMemory>);

#[async_trait]
impl MemoriaForwarder for InlineMemoryHealth {
    async fn forward(
        &self,
        _method: reqwest::Method,
        _endpoint: &str,
        _body: serde_json::Value,
    ) -> Result<serde_json::Value, String> {
        Err("Inline memory requires a resolved account".to_string())
    }

    async fn health(&self) -> MemoriaHealth {
        match tokio::time::timeout(Duration::from_secs(5), self.0.health()).await {
            Ok(Ok(())) => MemoriaHealth::Connected,
            Ok(Err(error)) => MemoriaHealth::Unavailable(error),
            Err(_) => MemoriaHealth::Unavailable("memory storage probe timed out".to_string()),
        }
    }
}

/// Disabled transport used when Memoria is not configured.
pub struct NoopMemoriaForwarder;

#[async_trait]
impl MemoriaForwarder for NoopMemoriaForwarder {
    async fn forward(
        &self,
        _method: reqwest::Method,
        _endpoint: &str,
        _body: serde_json::Value,
    ) -> Result<serde_json::Value, String> {
        Err("Memoria not configured on server".to_string())
    }

    async fn health(&self) -> MemoriaHealth {
        MemoriaHealth::Disabled
    }
}

#[derive(Clone, Debug)]
pub struct MatrixOneHealthChecker {
    settings: MatrixOneSettings,
    shared_pool: Option<SharedPool>,
    /// Optional control-plane pool. Health must not compete with long-running
    /// agent/session work for the last connection in the general pool.
    control_pool: Option<SharedPool>,
}

impl MatrixOneHealthChecker {
    pub fn new(settings: MatrixOneSettings) -> Self {
        Self {
            settings,
            shared_pool: None,
            control_pool: None,
        }
    }

    pub fn with_pool(mut self, shared_pool: SharedPool) -> Self {
        self.shared_pool = Some(shared_pool);
        self
    }

    pub fn with_control_pool(mut self, control_pool: SharedPool) -> Self {
        self.control_pool = Some(control_pool);
        self
    }
}

#[async_trait]
impl HealthChecker for MatrixOneHealthChecker {
    async fn database_healthy(&self) -> bool {
        self.database_health().await.is_healthy()
    }

    async fn database_health(&self) -> DatabaseHealth {
        let query_timeout = Duration::from_secs(2);
        if let Some(shared_pool) = self.control_pool.as_ref().or(self.shared_pool.as_ref()) {
            return match tokio::time::timeout(
                query_timeout,
                query("SELECT 1").execute(shared_pool.get()),
            )
            .await
            {
                Ok(Ok(_)) => DatabaseHealth::Connected,
                Ok(Err(error)) => {
                    tracing::warn!(
                        database = %self.settings.database,
                        %error,
                        "matrixone health probe failed"
                    );
                    DatabaseHealth::Unavailable
                }
                Err(_) => {
                    tracing::warn!(
                        database = %self.settings.database,
                        timeout_secs = query_timeout.as_secs(),
                        "matrixone health probe timed out"
                    );
                    DatabaseHealth::Unavailable
                }
            };
        }
        tracing::warn!(
            database = %self.settings.database,
            "matrixone health check invoked without injected SharedPool"
        );
        DatabaseHealth::Misconfigured
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::tool_local_transport::ServerLocalToolTransport;
    use crate::server::tool_transport::{
        ExecutorBinding, ExecutorStatus, ToolExecutionRequest, ToolTransportKind,
        WorkspaceAuthority, WorkspaceBinding,
    };
    use std::sync::Arc;
    use tokio_util::sync::CancellationToken;

    struct AlwaysHealthy;

    #[async_trait]
    impl HealthChecker for AlwaysHealthy {
        async fn database_healthy(&self) -> bool {
            true
        }
    }

    #[tokio::test]
    async fn memoria_forwarder_bounds_unscoped_and_session_scoped_lists() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = [0u8; 4096];
            let _ = socket.read(&mut request).await;
            let _ = socket
                .write_all(
                    b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n",
                )
                .await;
            let chunk = vec![b'x'; 64 * 1024];
            for _ in 0..=astra_server_types::MEMORY_LIST_MAX_RESPONSE_BYTES / chunk.len() {
                if socket.write_all(b"10000\r\n").await.is_err()
                    || socket.write_all(&chunk).await.is_err()
                    || socket.write_all(b"\r\n").await.is_err()
                {
                    break;
                }
            }
            drop(socket);
            let (mut socket, _) = listener.accept().await.unwrap();
            let _ = socket.read(&mut request).await;
            let headers = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                astra_server_types::MEMORY_LIST_MAX_RESPONSE_BYTES + 1
            );
            socket.write_all(headers.as_bytes()).await.unwrap();
        });
        let forwarder = ReqwestMemoriaForwarder::new_with_timeouts(
            format!("http://{addr}"),
            "test-key".into(),
            Duration::from_secs(1),
            Duration::from_secs(10),
        );
        let error = forwarder
            .forward_with_status(
                reqwest::Method::GET,
                "/v1/memories",
                serde_json::json!({"user_id":"fixture","limit":1}),
            )
            .await
            .unwrap_err();
        assert!(error.contains("smaller --limit"), "{error}");
        let error = forwarder
            .forward_with_status(
                reqwest::Method::GET,
                "/v1/memories",
                serde_json::json!({"user_id":"fixture","session_id":"session","limit":1}),
            )
            .await
            .unwrap_err();
        assert!(error.contains("smaller --limit"), "{error}");
        server.await.unwrap();
    }

    #[tokio::test]
    #[ignore = "requires ASTRA_TEST_DB_IT=1 and the configured MatrixOne test instance"]
    async fn database_shutdown_closes_control_admission_while_shared_checkout_is_held() {
        assert_eq!(std::env::var("ASTRA_TEST_DB_IT").as_deref(), Ok("1"));
        let mut settings = MatrixOneSettings::from_env();
        settings.db_pool_max_connections = 1;
        settings.db_pool_min_connections = 0;
        let shared = SharedPool::new(&settings).await.unwrap();
        let control = SharedPool::new(&settings).await.unwrap();
        let held = shared.get().acquire().await.unwrap();
        let state = AppState::new(ServiceInfo::default(), Arc::new(AlwaysHealthy))
            .with_shared_pool(shared.clone())
            .with_auxiliary_pools(vec![control.clone()]);
        tokio::time::pause();
        let shutdown = state.close_database_pools();
        tokio::pin!(shutdown);
        assert!(futures_util::poll!(&mut shutdown).is_pending());
        assert!(shared.get().is_closed());
        assert!(control.get().is_closed());
        tokio::time::advance(Duration::from_secs(10)).await;
        let error = shutdown.await.unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);
        assert!(error.to_string().contains("shared database pool"));
        assert_eq!(shared.stats().size, 1);
        tokio::time::resume();
        drop(held);
        state.close_database_pools().await.unwrap();
        assert_eq!(shared.stats().size, 0);
        assert_eq!(control.stats().size, 0);
    }

    #[tokio::test]
    async fn matrixone_health_without_pool_is_misconfigured() {
        let checker = MatrixOneHealthChecker::new(MatrixOneSettings::mock());
        assert_eq!(
            checker.database_health().await,
            DatabaseHealth::Misconfigured
        );
        assert!(!checker.database_healthy().await);
    }

    /// audit-A1: ReqwestMemoriaForwarder must set connect_timeout and timeout
    /// so a hung Memoria server cannot block the Axum handler indefinitely.
    /// This test starts a real TCP listener that accepts but never responds,
    /// proving the client times out instead of hanging forever.
    #[tokio::test]
    async fn memoria_forwarder_times_out_on_unresponsive_server() {
        // Black-hole server: accepts connections, never sends a response.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let _server = tokio::spawn(async move {
            loop {
                let (sock, _) = listener.accept().await.unwrap();
                // Hold the connection open, never respond.
                tokio::spawn(async move {
                    let _ = tokio::time::sleep(std::time::Duration::from_secs(300)).await;
                    drop(sock);
                });
            }
        });

        // Use a 200ms request timeout so the black-hole behaviour manifests
        // within the test budget; production still uses 30s.
        let forwarder = ReqwestMemoriaForwarder::new_with_timeouts(
            format!("http://{addr}"),
            "test-key".to_string(),
            std::time::Duration::from_millis(500),
            std::time::Duration::from_millis(200),
        );

        let start = std::time::Instant::now();
        let result = forwarder
            .forward(
                reqwest::Method::POST,
                "/v1/memories/retrieve",
                serde_json::json!({"query": "test"}),
            )
            .await;
        let elapsed = start.elapsed();

        assert!(result.is_err(), "should fail with timeout, got: {result:?}");
        assert!(
            elapsed < std::time::Duration::from_secs(60),
            "should time out well before 60s, took {elapsed:?}"
        );

        let health_started = std::time::Instant::now();
        let health = forwarder.health().await;
        assert!(matches!(health, MemoriaHealth::Unavailable(_)));
        assert!(
            health_started.elapsed() < std::time::Duration::from_secs(1),
            "readiness must honor the forwarder's bounded timeout"
        );
    }

    #[test]
    fn memoria_forwarder_request_builder_preserves_method_url_and_auth() {
        let forwarder = ReqwestMemoriaForwarder::new_with_timeouts(
            "http://memoria.test".to_string(),
            "test-key".to_string(),
            std::time::Duration::from_secs(1),
            std::time::Duration::from_secs(1),
        );

        let request = forwarder
            .request_builder(
                reqwest::Method::PUT,
                "/v1/memories/test-id/correct",
                &serde_json::json!({
                    "new_content": "x",
                    "reason": "y",
                    "user_id": "user-3"
                }),
            )
            .expect("authenticated owner")
            .build()
            .expect("request builder");

        assert_eq!(request.method(), reqwest::Method::PUT);
        assert_eq!(
            request.url().as_str(),
            "http://memoria.test/v1/memories/test-id/correct"
        );
        assert_eq!(
            request
                .headers()
                .get("Authorization")
                .and_then(|value| value.to_str().ok()),
            Some("Memoria-Owner test-key")
        );
        assert_eq!(
            request
                .headers()
                .get("X-User-Id")
                .and_then(|value| value.to_str().ok()),
            Some("user-3")
        );
        let payload: serde_json::Value = serde_json::from_slice(
            request
                .body()
                .and_then(reqwest::Body::as_bytes)
                .expect("JSON request body"),
        )
        .unwrap();
        assert!(payload.get("user_id").is_none());
    }

    #[test]
    fn owner_scoped_forwarder_unauthorized_error_explains_compatibility() {
        let error = ReqwestMemoriaForwarder::owner_scoped_error(
            reqwest::StatusCode::UNAUTHORIZED,
            "Missing Bearer token",
        );
        assert!(error.contains("verify MEMORIA_MASTER_KEY"));
        assert!(error.contains("supports the Memoria-Owner authorization scheme"));
        assert!(error.contains("Missing Bearer token"));
    }

    #[test]
    fn memoria_forwarder_get_uses_query_without_a_json_body() {
        let forwarder = ReqwestMemoriaForwarder::new_with_timeouts(
            "http://memoria.test".to_string(),
            "test-key".to_string(),
            std::time::Duration::from_secs(1),
            std::time::Duration::from_secs(1),
        );

        let request = forwarder
            .request_builder(
                reqwest::Method::GET,
                "/v1/memories",
                &serde_json::json!({
                    "session_id": "session-7",
                    "memory_type": "working",
                    "limit": 7,
                    "user_id": "user-3"
                }),
            )
            .expect("authenticated owner")
            .build()
            .expect("request builder");

        assert_eq!(request.method(), reqwest::Method::GET);
        assert!(
            request.body().is_none(),
            "GET list must not carry JSON body"
        );
        let query = request.url().query().expect("query parameters");
        assert!(query.contains("session_id=session-7"));
        assert!(query.contains("memory_type=working"));
        assert!(query.contains("limit=7"));
        assert!(!query.contains("user_id="));
        assert_eq!(
            request
                .headers()
                .get("X-User-Id")
                .and_then(|value| value.to_str().ok()),
            Some("user-3")
        );
    }

    #[test]
    fn memoria_forwarder_rejects_missing_or_non_object_owner_scope() {
        let forwarder = ReqwestMemoriaForwarder::new_with_timeouts(
            "http://memoria.test".to_string(),
            "test-key".to_string(),
            std::time::Duration::from_secs(1),
            std::time::Duration::from_secs(1),
        );

        let missing = forwarder.request_builder(
            reqwest::Method::POST,
            "/v1/memories",
            &serde_json::json!({"content": "unscoped"}),
        );
        assert!(missing.unwrap_err().contains("authenticated owner"));

        let non_object = forwarder.request_builder(
            reqwest::Method::POST,
            "/v1/memories",
            &serde_json::json!([]),
        );
        assert!(non_object.unwrap_err().contains("JSON object"));
    }

    #[tokio::test]
    async fn memoria_forwarder_honors_http_method() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                use tokio::io::{AsyncReadExt, AsyncWriteExt};
                let mut buf = vec![0u8; 4096];
                let n = socket.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]);
                assert!(
                    req.to_ascii_lowercase()
                        .contains("authorization: memoria-owner test-key\r\n"),
                    "self-hosted user requests must attenuate master authority: {req}"
                );
                assert!(
                    req.to_ascii_lowercase().contains("x-user-id: user-3\r\n"),
                    "authenticated owner must be projected to Memoria scope: {req}"
                );
                assert!(
                    !req.contains("\"user_id\""),
                    "transport identity must not leak into the Memoria domain body: {req}"
                );
                let method = req
                    .lines()
                    .next()
                    .and_then(|line| line.split_whitespace().next())
                    .unwrap_or("UNKNOWN");
                let body = format!(r#"{{"method":"{method}"}}"#);
                let resp = format!(
                    "HTTP/1.1 202 Accepted\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = socket.write_all(resp.as_bytes()).await;
            });
        });

        let forwarder = ReqwestMemoriaForwarder::new_with_timeouts(
            format!("http://{addr}"),
            "test-key".to_string(),
            std::time::Duration::from_secs(1),
            std::time::Duration::from_secs(1),
        );
        let (status, result) = forwarder
            .forward_with_status(
                reqwest::Method::PUT,
                "/v1/memories/test-id/correct",
                serde_json::json!({
                    "new_content": "x",
                    "reason": "y",
                    "user_id": "user-3"
                }),
            )
            .await
            .expect("forward success");
        assert_eq!(status, reqwest::StatusCode::ACCEPTED);
        assert_eq!(result["method"], "PUT");
        server.await.unwrap();
    }

    #[tokio::test]
    async fn memoria_health_uses_authenticated_readiness_endpoint() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};

            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 4096];
            let n = socket.read(&mut buf).await.unwrap_or(0);
            let request = String::from_utf8_lossy(&buf[..n]);
            assert!(request.starts_with("GET /v1/health/analyze "), "{request}");
            assert!(
                request
                    .to_ascii_lowercase()
                    .contains("authorization: bearer test-key"),
                "{request}"
            );
            let body = format!("database absent{}", "x".repeat(8192));
            socket
                .write_all(
                    format!(
                        "HTTP/1.1 503 Service Unavailable\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(), body
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
        });
        let forwarder = ReqwestMemoriaForwarder::new_with_timeouts(
            format!("http://{addr}"),
            "test-key".to_string(),
            std::time::Duration::from_secs(1),
            std::time::Duration::from_secs(1),
        );

        let health = forwarder.health().await;

        assert!(matches!(
            health,
            MemoriaHealth::Unavailable(detail)
                if detail.contains("503")
                    && detail.contains("database absent")
                    && detail.len() < 1200
        ));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn memoria_forwarder_accepts_successful_empty_delete_response() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let mut buf = vec![0u8; 4096];
            let n = socket.read(&mut buf).await.unwrap_or(0);
            let request = String::from_utf8_lossy(&buf[..n]);
            assert!(request.starts_with("DELETE /v1/memories/memory-1 "));
            assert!(
                request
                    .to_ascii_lowercase()
                    .contains("x-user-id: user-1\r\n"),
                "authenticated owner must be projected to Memoria scope: {request}"
            );
            assert!(
                !request.contains("\"user_id\""),
                "transport identity must not leak into the Memoria domain body: {request}"
            );
            let _ = socket
                .write_all(
                    b"HTTP/1.1 204 No Content\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
                )
                .await;
        });

        let forwarder = ReqwestMemoriaForwarder::new_with_timeouts(
            format!("http://{addr}"),
            "test-key".to_string(),
            std::time::Duration::from_secs(1),
            std::time::Duration::from_secs(1),
        );
        let response = forwarder
            .forward(
                reqwest::Method::DELETE,
                "/v1/memories/memory-1",
                serde_json::json!({"user_id": "user-1"}),
            )
            .await
            .expect("204 delete is a confirmed successful operation");
        assert_eq!(response, serde_json::json!({}));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn edge_callback_ledger_accessor_shares_backing_store() {
        let state = AppState::new(ServiceInfo::default(), Arc::new(AlwaysHealthy));
        let ledger = state.edge_callback_ledger();
        ledger
            .lock()
            .await
            .insert("req-1".into(), serde_json::json!({ "status": "scheduled" }));

        let snapshot = state.edge_callback_ledger();
        assert_eq!(
            snapshot.lock().await.get("req-1"),
            Some(&serde_json::json!({ "status": "scheduled" }))
        );
    }

    struct NoopLocalTransport;

    #[async_trait]
    impl ServerLocalToolTransport for NoopLocalTransport {
        async fn execute_server_local_tool(
            &self,
            request: &ToolExecutionRequest,
            _cancel_token: Option<&CancellationToken>,
        ) -> astra_tools::ToolResult {
            astra_tools::ToolResult::text(format!("local:{}", request.tool_name))
        }
    }

    fn edge_runtime_environment_advertisement(edge_agent_id: &str) -> serde_json::Value {
        let registry = astra_runtime_env::ToolRegistry::builtins();
        let binding = astra_runtime_env::RunBinding::resolve(
            astra_runtime_env::WorkspaceBinding::edge_workspace(
                "/Users/test/project",
                astra_runtime_env::WorkspaceAuthority::ReadWrite,
            ),
            astra_runtime_env::ExecutorBinding::edge_agent(edge_agent_id.to_string()),
            astra_runtime_env::RuntimeBinding::host_process(format!("edge-host:{edge_agent_id}")),
            astra_runtime_env::PolicyIntent::local_developer(),
            &registry,
        );
        serde_json::to_value(astra_runtime_env::RuntimeEnvironmentAdvertisement::new(
            binding,
        ))
        .expect("edge advertisement serializes")
    }

    #[tokio::test]
    async fn default_tool_execution_service_does_not_bypass_durable_dispatch() {
        let state = AppState::new(ServiceInfo::default(), Arc::new(AlwaysHealthy));
        let (tx, mut rx) =
            tokio::sync::mpsc::channel::<astra_server_types::edge_connection_pool::EdgeOutbound>(1);
        state.edge_connection_pool.register_with_capabilities(
            "user-1",
            "edge-selected",
            Some("MacBook Pro".to_string()),
            Some("/Users/test/project".to_string()),
            Some(edge_runtime_environment_advertisement("edge-selected")),
            None,
            tx,
        );

        let service = state.tool_execution_service.clone();
        let request = ToolExecutionRequest {
            user_id: "user-1".to_string(),
            run_id: "run-1".to_string(),
            session_id: "session-1".to_string(),
            turn_chain_id: "chain-1".to_string(),
            tool_call_id: "call-1".to_string(),
            tool_name: "bash".to_string(),
            args: serde_json::json!({"cmd": "pwd"}),
            workspace: WorkspaceBinding::edge_workspace(
                "MacBook Pro",
                "/Users/test/project",
                WorkspaceAuthority::ReadWrite,
            ),
            executor: ExecutorBinding::edge_agent(
                "edge-selected",
                "MacBook Pro",
                ToolTransportKind::EdgeWs,
                ExecutorStatus::Online,
            ),
            workspace_record: None,
            runtime: None,
            runtime_process_authorization: None,
            runtime_process_authorization_required: false,
            runtime_edge_dispatch_authorization: None,
            runtime_edge_dispatch_authorization_required: false,
            provider_stage_dispatch: None,
            selected_offer: None,
            policy: crate::server::tool_transport::ToolPolicySnapshot::default(),
        };
        let result = service.execute(request, &NoopLocalTransport).await;
        assert!(result.is_error, "{result:?}");
        let metadata = result.metadata.expect("transport metadata");
        assert_eq!(metadata["error_kind"], "transport_unavailable");
        assert_eq!(metadata["execution_started"], false);
        assert_eq!(metadata["side_effects_maybe"], false);
        assert!(
            matches!(
                rx.try_recv(),
                Err(tokio::sync::mpsc::error::TryRecvError::Empty)
            ),
            "a connected socket must not bypass durable dispatch admission"
        );
    }

    #[test]
    fn metrics_registry_accessor_returns_same_arc_and_no_delegation_by_default() {
        let state = AppState::new(ServiceInfo::default(), Arc::new(AlwaysHealthy));
        let first = state.metrics_registry();
        let second = state.metrics_registry();

        assert!(Arc::ptr_eq(&first, &second));
        assert!(state.delegation_engine().is_none());
    }

    #[tokio::test]
    async fn default_memoria_forwarder_is_noop_until_configured() {
        let state = AppState::new(ServiceInfo::default(), Arc::new(AlwaysHealthy));
        let err = state
            .memoria_forwarder
            .forward(
                reqwest::Method::POST,
                "/v1/memories/retrieve",
                serde_json::json!({ "query": "test" }),
            )
            .await
            .expect_err("default AppState should not talk to Memoria");

        assert!(err.contains("Memoria not configured"));
    }
}
