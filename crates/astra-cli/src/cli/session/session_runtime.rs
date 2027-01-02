use crate::cli::auth_flow::{parse_auth_tokens, save_refreshed_profile_tokens};
use crate::cli::cli_config::cli_utils::{load_credentials, normalize_model_override, profile_name};
use crate::cli::permission_manager::PermissionManager;
use crate::cli::session::session_state::SessionState;
use crate::cli::theme;
use crate::{manifest_loader, mcp_client};
use astra_services::{
    ModelAccessProjectionResponse, ModelDefaultInvalidReason, ModelDefaultResolution,
    ModelListCursor, ModelListItemResponse, ModelListPageResponse, session_journal,
};
use crossterm::style::Stylize;
use std::collections::HashSet;
pub(crate) async fn create_pipeline_modules(
    api: &astra_thin_client::ThinClient,
    profile: Option<&str>,
) -> PipelineModules {
    create_pipeline_modules_inner(api, profile, true, true, None).await
}

pub(crate) async fn create_pipeline_modules_quiet(
    api: &astra_thin_client::ThinClient,
    profile: Option<&str>,
) -> PipelineModules {
    create_pipeline_modules_inner(api, profile, false, true, None).await
}

/// Build the local interactive baseline and defer every external provider.
/// The TUI event loop owns and supervises convergence through
/// [`discover_external_pipeline_capabilities`].
///
/// `project_root` anchors the local skill registry's project walk-up. Pass the
/// session's resolved workspace root (git root preferred) so skills stay
/// visible even when the process cwd differs from the tool execution workdir.
/// `None` falls back to the process current directory.
pub(crate) async fn create_tui_pipeline_modules(
    api: &astra_thin_client::ThinClient,
    profile: Option<&str>,
    project_root: Option<&std::path::Path>,
) -> PipelineModules {
    create_pipeline_modules_inner(api, profile, false, false, project_root).await
}

/// Resolve the astra server base URL. Returns `None` when no server
/// is configured (offline mode).
pub(crate) fn resolve_cloud_base() -> Option<String> {
    if let Some(binding) = crate::cli::runner_terminal_auth::active() {
        return Some(binding.api_url.clone());
    }
    if let Some(binding) = crate::cli::native_auth::active() {
        return Some(binding.endpoint().to_owned());
    }
    std::env::var("ASTRA_API_URL")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .map(|s| s.trim_end_matches('/').to_string())
}

/// Replace the task manager's store (used once at startup when we upgrade
/// from the synchronous in-memory fallback to an API-backed durable store).
/// The new manager inherits the current session_id.
/// Shared runtime modules created during pipeline construction.
///
/// Holds the unified skill registry, MCP client manager, and skill-watcher
/// handle so the REPL can wire them into its shared state after startup.
pub(crate) struct PipelineModules {
    /// Unified skill registry (single source of truth for all skill resolution).
    pub unified_skill_registry: std::sync::Arc<astra_runtime::skills::UnifiedSkillRegistry>,
    /// MCP client manager for external tool servers.
    pub mcp_manager: std::sync::Arc<tokio::sync::RwLock<mcp_client::McpClientManager>>,
    /// File-system watcher for skill hot-reload (kept alive while REPL runs).
    pub _skill_watcher: Option<astra_runtime::skills::watcher::SkillWatcherHandle>,
}

#[derive(Debug)]
pub(crate) struct McpConnectionFailure {
    pub name: String,
    pub error: String,
}

#[derive(Debug)]
pub(crate) struct ExternalPipelineDiscoveryReport {
    pub skills:
        Result<astra_runtime::skills::SkillDiscoveryReport, astra_runtime::skills::SkillError>,
    pub mcp_failures: Vec<McpConnectionFailure>,
}

/// Format an [`McpError`] as a concise user-facing message without redundant
/// server-name prefixes (we print the server name separately).
fn format_mcp_error(error: &crate::mcp_client::McpError) -> String {
    match error {
        crate::mcp_client::McpError::InvalidConfig(msg) => format!("invalid configuration — {msg}"),
        crate::mcp_client::McpError::Spawn(msg) => format!("failed to start — {msg}"),
        crate::mcp_client::McpError::Initialize(msg) => {
            // Initialize errors embed the server name ("xxx: <reason>");
            // strip it since we already print the name in the output line.
            if let Some((_name, rest)) = msg.split_once(": ") {
                rest.to_string()
            } else {
                msg.clone()
            }
        }
        crate::mcp_client::McpError::Service(e) => format!("service error — {e}"),
        crate::mcp_client::McpError::ToolNotFound(tool) => format!("tool '{tool}' not found"),
        crate::mcp_client::McpError::ToolPolicyUnavailable(tool) => {
            format!("tool '{tool}' has no resolved execution policy")
        }
        crate::mcp_client::McpError::ServerNotConnected(name) => {
            format!("server '{name}' is not connected")
        }
        crate::mcp_client::McpError::ConnectionLost(_name, reason) => {
            format!("connection lost — {reason}")
        }
        crate::mcp_client::McpError::ReconnectionFailed(_name, attempts) => {
            format!("all {attempts} reconnection attempts failed")
        }
    }
}

async fn connect_mcp_configs(
    configs: Vec<crate::mcp_client::McpServerConfig>,
    manager: &std::sync::Arc<tokio::sync::RwLock<mcp_client::McpClientManager>>,
    registry: &std::sync::Arc<astra_runtime::skills::UnifiedSkillRegistry>,
) -> Vec<(String, Result<(), String>)> {
    let mut results = Vec::with_capacity(configs.len());
    for config in configs {
        let name = config.name.clone();
        let result = mcp_client::connect_and_discover_skills(manager, config, registry)
            .await
            .map(|_| ())
            .map_err(|error| format_mcp_error(&error));
        results.push((name, result));
    }
    results
}

/// Converge server skills and configured MCP providers without blocking the
/// interactive event loop. The caller owns the task lifecycle and presents the
/// typed report on its own UI surface.
pub(crate) async fn discover_external_pipeline_capabilities(
    registry: std::sync::Arc<astra_runtime::skills::UnifiedSkillRegistry>,
    manager: std::sync::Arc<tokio::sync::RwLock<mcp_client::McpClientManager>>,
) -> ExternalPipelineDiscoveryReport {
    let config_result =
        tokio::task::spawn_blocking(manifest_loader::collect_mcp_server_configs).await;
    let mut mcp_failures = Vec::new();
    match config_result {
        Ok(mut configs) => {
            // A user refresh can reuse the live manager. Retry missing or
            // failed MCP sources without replacing healthy connections.
            {
                use mcp_client::ConnectionState;
                let manager = manager.read().await;
                configs.retain(|config| {
                    matches!(
                        manager.server_state(&config.name),
                        None | Some(ConnectionState::Failed | ConnectionState::Disconnected)
                    )
                });
            }
            for (name, result) in connect_mcp_configs(configs, &manager, &registry).await {
                if let Err(error) = result {
                    mcp_failures.push(McpConnectionFailure { name, error });
                }
            }
        }
        Err(error) => mcp_failures.push(McpConnectionFailure {
            name: "configuration".into(),
            error: format!("MCP configuration discovery task stopped: {error}"),
        }),
    }

    ExternalPipelineDiscoveryReport {
        skills: registry.discover_all_report().await,
        mcp_failures,
    }
}

async fn create_pipeline_modules_inner(
    api: &astra_thin_client::ThinClient,
    profile: Option<&str>,
    announce_skills: bool,
    connect_external: bool,
    project_root: Option<&std::path::Path>,
) -> PipelineModules {
    // Selector removed — the runtime now builds the turn-specific tool surface
    // directly from the local CLI catalog plus any mounted server/MCP schemas.

    // Initialize the local CLI capability catalog.
    //
    // Local project/home skills remain CLI-local. If the user is authenticated
    // against an API server, we also mount that server's visible catalog
    // (server HOME skills + database skills visible to this user). That keeps
    // CLI and Web aligned for shared server capabilities without pretending
    // that project-local CLI skills are available to Web sessions.
    // Runner terminals are bound for the life of the process and cannot read /skills.
    // A one-shot command cannot sign in later. Without a token it would only wait
    // out the catalog's startup retries, so leave the catalog out.
    // Interactive sessions resolve the token on each call so login and refresh still work.
    let can_read_remote_catalog = crate::cli::runner_terminal_auth::active().is_none()
        && (!connect_external || fresh_access_token(api, profile).await.is_some());
    let remote_catalog = can_read_remote_catalog.then(|| {
        let profile_owned = profile.map(str::to_string);
        let token_provider: astra_runtime::capabilities::TokenProvider =
            std::sync::Arc::new(move || current_access_token(profile_owned.as_deref()));
        astra_runtime::capabilities::RemoteSkillCatalogProvider::new(api.clone(), token_provider)
    });
    let unified_skill_registry = if connect_external {
        astra_runtime::capabilities::build_cli_local_skill_registry(remote_catalog, project_root)
            .await
    } else {
        astra_runtime::capabilities::build_cli_local_skill_registry_bootstrap(
            remote_catalog,
            project_root,
        )
        .await
    };

    // Initialize MCP client manager and connect any MCP servers declared in
    // skill manifests. This registers `skill://` resources from connected
    // servers into the unified skill registry.
    let mcp_manager =
        std::sync::Arc::new(tokio::sync::RwLock::new(mcp_client::McpClientManager::new()));

    let workspace_root = project_root
        .map(std::path::Path::to_path_buf)
        .or_else(|| std::env::current_dir().ok());

    // MCP roots, skill discovery, and the watcher must describe the same
    // workspace.  Deriving them independently from process cwd lets a session
    // discover one catalog at startup and watch a different one afterwards.
    {
        if let Some(root_path) = workspace_root.as_deref() {
            let uri = format!("file://{}", root_path.display());
            let root = rmcp::model::Root::new(uri).with_name("workspace");
            let roots = mcp_manager.read().await.roots().clone();
            roots.write().await.push(root);
        }
    }

    if connect_external {
        let mcp_configs = manifest_loader::collect_mcp_server_configs();
        if !mcp_configs.is_empty() {
            let results =
                connect_mcp_configs(mcp_configs, &mcp_manager, &unified_skill_registry).await;

            if announce_skills {
                // Count MCP tools per server (0 is fine — e.g. memoria).
                let manager = mcp_manager.read().await;
                let mut tool_counts: std::collections::HashMap<String, usize> =
                    std::collections::HashMap::new();
                for (server, _) in manager.all_tools() {
                    *tool_counts.entry(server.to_string()).or_insert(0) += 1;
                }

                let ok: Vec<&str> = results
                    .iter()
                    .filter_map(|(n, r)| r.is_ok().then_some(n.as_str()))
                    .collect();
                let failures: Vec<(&str, &str)> = results
                    .iter()
                    .filter_map(|(n, r)| r.as_ref().err().map(|e| (n.as_str(), e.as_str())))
                    .collect();

                // ✓ N MCP server(s) connected: name1 (12)  ·  name2  ·  name3 (5)
                if !ok.is_empty() {
                    let list = ok
                        .iter()
                        .map(|name| match tool_counts.get(*name).copied().unwrap_or(0) {
                            0 => name.to_string(),
                            n => format!("{name} ({n})"),
                        })
                        .collect::<Vec<_>>()
                        .join("  ·  ");
                    eprintln!(
                        "  {} {} MCP server{} connected: {}",
                        theme::icon_ok(),
                        ok.len(),
                        if ok.len() == 1 { "" } else { "s" },
                        list,
                    );
                }

                // ✗ bad-server: <reason>  (one line per failure)
                for (name, err) in &failures {
                    eprintln!("  {} MCP '{}': {}", theme::icon_err(), name, err,);
                }
            }
        }
    }

    // Start file-system watcher for skill hot-reload
    let skill_watcher = astra_runtime::skills::watcher::start_watching(
        unified_skill_registry.clone(),
        workspace_root.as_deref().map_or_else(
            astra_skills::loader::skill_search_paths,
            astra_skills::loader::skill_search_paths_from_root,
        ),
    );

    PipelineModules {
        unified_skill_registry,
        mcp_manager,
        _skill_watcher: skill_watcher,
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ServerModelSelection {
    pub name: String,
    pub context_window: Option<u32>,
    pub offering_id: String,
    pub pricing: Option<astra_services::models::PricingData>,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum ServerDefaultModel {
    Selected(ServerModelSelection),
    NoModels,
    Unavailable(astra_core::ClassifiedError),
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum ModelCatalogError {
    #[error("not logged in")]
    NotAuthenticated,
    #[error("{}", .0.user_warning().trim())]
    Credential(AccessMiss),
    #[error(transparent)]
    Request(#[from] astra_thin_client::ThinClientError),
    #[error("Model catalog response is not valid JSON. Check the model service and try again.")]
    InvalidJson(#[source] serde_json::Error),
    #[error(
        "Model catalog response does not match this client's supported schema. Run `astra update`, or ask the server administrator to restore a supported client/server combination."
    )]
    UnsupportedSchema(#[source] serde_json::Error),
    #[error("invalid model catalog protocol: {0}")]
    Protocol(String),
    #[error("Model catalog request timed out")]
    TimedOut,
}

impl From<serde_json::Error> for ModelCatalogError {
    fn from(error: serde_json::Error) -> Self {
        if error.is_data() {
            Self::UnsupportedSchema(error)
        } else {
            Self::InvalidJson(error)
        }
    }
}

impl ModelCatalogError {
    fn into_classified(self) -> astra_core::ClassifiedError {
        match self {
            Self::InvalidJson(error) | Self::UnsupportedSchema(error) => {
                model_catalog_decode_error(error)
            }
            Self::Request(astra_thin_client::ThinClientError::Api { status, .. }) => {
                model_catalog_http_error(status)
            }
            Self::NotAuthenticated => astra_core::ClassifiedError::new(
                astra_core::ErrorKind::Auth,
                "Sign in before reading the model catalog.",
            ),
            other => astra_core::ClassifiedError::from(other.to_string()),
        }
    }
}

/// Fetch the exact public model catalog. Only active Offerings reach the
/// picker; administration surfaces use the server catalog directly.
pub(crate) async fn fetch_model_catalog(
    api: &astra_thin_client::ThinClient,
    token: Option<&str>,
) -> Result<Vec<ModelListItemResponse>, ModelCatalogError> {
    Ok(active_catalog(chat_catalog(api, token).await?))
}

fn active_catalog(mut models: Vec<ModelListItemResponse>) -> Vec<ModelListItemResponse> {
    models.retain(model_list_entry_is_active);
    models
}

async fn chat_catalog(
    api: &astra_thin_client::ThinClient,
    token: Option<&str>,
) -> Result<Vec<ModelListItemResponse>, ModelCatalogError> {
    fetch_server_model_catalog(
        api,
        token,
        astra_core::model_wire::purpose::ModelCatalogPurpose::Chat,
    )
    .await
    .map(|(rows, _)| rows)
}

/// Load a catalog for the captured credential owner, including one 401 retry.
/// The deadline bounds waiting, pagination, and retry; refresh settlement stays
/// with the credential owner even when this operation stops waiting.
pub(crate) async fn fetch_owner_model_catalog(
    api: &astra_thin_client::ThinClient,
    owner: &crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot,
) -> Result<Vec<ModelListItemResponse>, ModelCatalogError> {
    fetch_owner_chat_catalog(api, owner, None)
        .await
        .map(active_catalog)
}

async fn fetch_owner_chat_catalog(
    api: &astra_thin_client::ThinClient,
    owner: &crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot,
    exact_device: Option<&str>,
) -> Result<Vec<ModelListItemResponse>, ModelCatalogError> {
    let api = api.clone().without_bearer_provider();
    tokio::time::timeout(astra_thin_client::MODEL_CATALOG_REQUEST_TIMEOUT, async {
        // An already committed action may finish with its captured binding
        // after the user selects a different profile. The binding itself
        // still rejects logout, re-login, and credential replacement.
        let token = owner_access_token(&api, owner, None)
            .await
            .ok_or(ModelCatalogError::NotAuthenticated)?;
        fetch_model_catalog_with_retry(
            &api,
            &token,
            async {
                owner_access_token(&api, owner, Some(&token))
                    .await
                    .ok_or(ModelCatalogError::NotAuthenticated)
            },
            true,
            exact_device,
        )
        .await
    })
    .await
    .map_err(|_| ModelCatalogError::TimedOut)?
}

pub(crate) async fn fetch_admitted_model_catalog(
    api: &astra_thin_client::ThinClient,
    auth: &AdmittedAuth,
) -> Result<Vec<ModelListItemResponse>, ModelCatalogError> {
    let api = api.clone().without_bearer_provider();
    let token = auth
        .access_token_with_rotation_wait(&api, None, true)
        .await
        .map_err(ModelCatalogError::Credential)?;
    fetch_model_catalog_with_retry(
        &api,
        &token,
        async {
            auth.access_token_with_rotation_wait(&api, Some(&token), true)
                .await
                .map_err(ModelCatalogError::Credential)
        },
        matches!(auth, AdmittedAuth::Owner(_)),
        None,
    )
    .await
    .map(active_catalog)
}

async fn fetch_model_catalog_with_retry(
    api: &astra_thin_client::ThinClient,
    token: &str,
    refresh: impl std::future::Future<Output = Result<String, ModelCatalogError>>,
    owner_bound: bool,
    exact_device: Option<&str>,
) -> Result<Vec<ModelListItemResponse>, ModelCatalogError> {
    match chat_catalog_for_selection(api, token, exact_device).await {
        Err(
            error @ ModelCatalogError::Request(astra_thin_client::ThinClientError::Api {
                status: reqwest::StatusCode::UNAUTHORIZED,
                ..
            }),
        ) => {
            if !owner_bound {
                return Err(error);
            }
            let refreshed = refresh.await?;
            chat_catalog_for_selection(api, &refreshed, exact_device).await
        }
        result => result,
    }
}

fn is_device_catalog_entry(row: &ModelListItemResponse) -> bool {
    row.access_kind == astra_services::ModelAccessKind::ThisDevice
        && row.execution_placement == astra_services::ModelExecutionPlacement::Edge
}

async fn chat_catalog_for_selection(
    api: &astra_thin_client::ThinClient,
    token: &str,
    exact_device: Option<&str>,
) -> Result<Vec<ModelListItemResponse>, ModelCatalogError> {
    let mut catalog = chat_catalog(api, Some(token)).await?;
    if let Some(id) = exact_device.filter(|id| !catalog.iter().any(|row| row.offering_id == *id)) {
        let path = format!("/model-access/device-offerings/{id}");
        match api
            .get_authed_json_bounded::<ModelListItemResponse>(token, &path, 64 * 1024)
            .await
        {
            Ok(row) if row.offering_id == id && row.is_active && is_device_catalog_entry(&row) => {
                catalog.push(row)
            }
            Ok(_) => {
                return Err(ModelCatalogError::Protocol(
                    "unexpected exact device Offering".into(),
                ));
            }
            // Publication may still be in progress. Reobserve under the existing deadline.
            Err(astra_thin_client::ThinClientError::Api {
                status: reqwest::StatusCode::CONFLICT,
                ..
            }) => {}
            Err(error) => return Err(error.into()),
        }
    }
    Ok(catalog)
}

#[cfg(unix)]
pub(crate) async fn wait_for_device_catalog(
    api: &astra_thin_client::ThinClient,
    owner: &crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot,
    offering: &str,
) -> Result<Vec<astra_services::ModelListItemResponse>, String> {
    let selector = astra_turn_core::thinking_config::resolve_model_thinking(offering).0;
    let exact_device =
        astra_services::runner_model_bindings::is_runner_offering_id(selector).then_some(selector);
    poll_device_catalog(offering, move || async move {
        if !owner.is_current() {
            return Err("MOI account changed; reopen /model".into());
        }
        let catalog = fetch_owner_chat_catalog(api, owner, exact_device)
            .await
            .map_err(|error| error.to_string())?;
        if !owner.is_current() {
            return Err("MOI account changed; reopen /model".into());
        }
        Ok(catalog)
    })
    .await
}

#[cfg(unix)]
async fn poll_device_catalog<F, Fut>(
    offering: &str,
    mut fetch: F,
) -> Result<Vec<ModelListItemResponse>, String>
where
    F: FnMut() -> Fut + Send,
    Fut: std::future::Future<Output = Result<Vec<ModelListItemResponse>, String>> + Send,
{
    const UNAVAILABLE: &str = "Device model is unavailable in the Server catalog. Check the device connection and workspace model-source policy, then retry";
    use tokio::time::{Duration, Instant, sleep_until, timeout_at};

    const PUBLICATION_WINDOW_SECS: u64 = 20;
    let started = Instant::now();
    let publication_deadline = started + Duration::from_secs(PUBLICATION_WINDOW_SECS);
    let selector = astra_turn_core::thinking_config::resolve_model_thinking(offering).0;
    for offset in [0, 1, 4, 10, PUBLICATION_WINDOW_SECS] {
        let final_read = offset == PUBLICATION_WINDOW_SECS;
        let scheduled = started + Duration::from_secs(offset);
        if offset != 0 && !final_read && Instant::now() >= scheduled {
            continue; // A slow catalog read already used this polling slot.
        }
        sleep_until(scheduled).await;
        let deadline = if final_read {
            // The last observation may paginate and request exact device admission.
            // Give it the same end-to-end budget as the catalog operation it wraps.
            publication_deadline + astra_thin_client::MODEL_CATALOG_REQUEST_TIMEOUT
        } else {
            publication_deadline
        };
        let catalog = match timeout_at(deadline, fetch()).await {
            Ok(result) => result?,
            Err(_) if !final_read => continue,
            Err(_) => break,
        };
        if find_model_entry_by_name(&catalog, selector).is_some_and(|row| {
            is_device_catalog_entry(row)
                && row.is_active
                && model_selection_from_list_entry(row).is_some()
        }) {
            return Ok(active_catalog(catalog));
        }
        if final_read
            && let Some(reason) = catalog
                .iter()
                .find(|row| {
                    is_device_catalog_entry(row)
                        && !row.is_active
                        && (row.offering_id == selector || row.name.eq_ignore_ascii_case(selector))
                })
                .and_then(|row| row.description.as_deref())
        {
            return Err(reason.to_owned());
        }
    }
    Err(UNAVAILABLE.into())
}

/// Lookup a model entry by canonical Offering ID or display name.
pub(crate) fn find_model_entry_by_name<'a>(
    models: &'a [ModelListItemResponse],
    name: &str,
) -> Option<&'a ModelListItemResponse> {
    if let Some(entry) = models.iter().find(|entry| entry.offering_id == name) {
        return Some(entry);
    }
    if astra_services::runner_model_bindings::is_runner_offering_id(name) {
        return None;
    }
    let mut matches = models.iter().filter(|entry| {
        model_list_entry_is_active(entry)
            && model_list_entry_name(entry).is_some_and(|value| value.eq_ignore_ascii_case(name))
    });
    let first = matches.next()?;
    matches.next().is_none().then_some(first)
}

pub(crate) fn model_list_entry_is_active(entry: &ModelListItemResponse) -> bool {
    entry.is_active
}

pub(crate) fn model_list_entry_name(entry: &ModelListItemResponse) -> Option<&str> {
    let name = entry.name.trim();
    (!name.is_empty()).then_some(name)
}

pub(crate) fn model_list_entry_context_window(entry: &ModelListItemResponse) -> Option<u32> {
    u32::try_from(entry.context_window)
        .ok()
        .filter(|value| *value > 0)
}

pub(crate) fn model_selection_from_list_entry(
    entry: &ModelListItemResponse,
) -> Option<ServerModelSelection> {
    let offering_id = entry.offering_id.as_str();
    if offering_id.is_empty() || offering_id.trim() != offering_id {
        return None;
    }
    Some(ServerModelSelection {
        name: model_list_entry_name(entry)?.to_string(),
        context_window: model_list_entry_context_window(entry),
        offering_id: offering_id.to_string(),
        pricing: entry
            .pricing
            .as_ref()
            .map(|price| astra_services::models::PricingData {
                prompt: price.prompt,
                completion: price.completion,
                cache_read: price.cache_read,
                cache_write: price.cache_write,
            }),
    })
}

pub(crate) async fn load_server_model_catalog(
    api: &astra_thin_client::ThinClient,
    token: &str,
    purpose: astra_core::model_wire::purpose::ModelCatalogPurpose,
) -> Result<(Vec<ModelListItemResponse>, String), String> {
    fetch_server_model_catalog(api, Some(token), purpose)
        .await
        .map_err(|error| error.to_string())
}

/// Fetch and validate the complete public model catalog once. Interactive
/// pickers and server-governed model selection must share this pagination and
/// protocol-validation path; otherwise a client can make different decisions
/// about the same catalog depending on which UI surface requested it.
pub(crate) async fn fetch_server_model_catalog(
    api: &astra_thin_client::ThinClient,
    token: Option<&str>,
    purpose: astra_core::model_wire::purpose::ModelCatalogPurpose,
) -> Result<(Vec<ModelListItemResponse>, String), ModelCatalogError> {
    let tok = token.ok_or(ModelCatalogError::NotAuthenticated)?;
    let mut cursor: Option<ModelListCursor> = None;
    let mut items = Vec::new();
    let mut total = None;
    let mut revision = None;
    let mut seen_cursors = HashSet::new();
    loop {
        if let Some(current) = &cursor {
            if !seen_cursors.insert(current.clone()) {
                return Err(ModelCatalogError::Protocol(
                    "server model registry cycled its continuation cursor".to_string(),
                ));
            }
        }
        let cursor_tuple = cursor.as_ref().map(|value| {
            (
                value.provider.as_str(),
                value.model_name.as_str(),
                value.model_id.as_str(),
            )
        });
        let response = api
            .get_models_page_response_timeout(
                tok,
                astra_thin_client::MODEL_CATALOG_REQUEST_TIMEOUT,
                cursor_tuple,
                purpose,
            )
            .await?;
        if !response.status().is_success() {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            return Err(ModelCatalogError::Request(
                astra_thin_client::ThinClientError::Api { status, body },
            ));
        }
        let body = response.text().await.map_err(|error| {
            ModelCatalogError::Request(astra_thin_client::ThinClientError::from(error))
        })?;
        let page: ModelListPageResponse = serde_json::from_str(&body)?;
        if page.limit == 0 || page.limit > 200 {
            return Err(ModelCatalogError::Protocol(
                "server model registry returned an invalid page limit".to_string(),
            ));
        }
        if total.get_or_insert(page.total) != &page.total {
            return Err(ModelCatalogError::Protocol(
                "server model registry changed total during pagination".to_string(),
            ));
        }
        if revision.get_or_insert_with(|| page.catalog_revision.clone()) != &page.catalog_revision {
            return Err(ModelCatalogError::Protocol(
                "server model registry changed revision during pagination".to_string(),
            ));
        }
        let page_had_items = !page.items.is_empty();
        items.extend(page.items);
        let Some(next) = page.next_cursor else {
            if items.len() != page.total as usize {
                return Err(ModelCatalogError::Protocol(format!(
                    "server model registry ended with {} items but advertised {}",
                    items.len(),
                    page.total
                )));
            }
            return Ok((items, revision.unwrap_or_default()));
        };
        if !page_had_items {
            return Err(ModelCatalogError::Protocol(
                "server model registry returned a cursor without items".to_string(),
            ));
        }
        if cursor.as_ref() == Some(&next) {
            return Err(ModelCatalogError::Protocol(
                "server model registry repeated its continuation cursor".to_string(),
            ));
        }
        cursor = Some(next);
    }
}

pub(crate) async fn load_server_model_catalog_json(
    api: &astra_thin_client::ThinClient,
    token: &str,
    purpose: astra_core::model_wire::purpose::ModelCatalogPurpose,
) -> Result<String, String> {
    let (items, revision) = load_server_model_catalog(api, token, purpose).await?;
    serde_json::to_string_pretty(&ModelListPageResponse {
        total: items.len() as u32,
        limit: 200,
        items,
        next_cursor: None,
        catalog_revision: revision,
    })
    .map_err(|error| format!("failed to render complete model catalog: {error}"))
}

fn model_catalog_http_error(status: reqwest::StatusCode) -> astra_core::ClassifiedError {
    use astra_core::ErrorKind;
    let kind = match status.as_u16() {
        401 | 403 => ErrorKind::Auth,
        402 => ErrorKind::PaymentRequired,
        408 => ErrorKind::Network,
        429 => ErrorKind::RateLimit,
        400..=499 => ErrorKind::InvalidRequest,
        _ => ErrorKind::ServerError,
    };
    astra_core::ClassifiedError::new(
        kind,
        format!("Model catalog request failed with status {status}. Check model service access and try again."),
    ).with_details_json(serde_json::json!({"http_status": status.as_u16()}).to_string())
}

fn model_catalog_contract_error(message: impl Into<String>) -> astra_core::ClassifiedError {
    astra_core::ClassifiedError::new(astra_core::ErrorKind::ContractViolation, message)
}

fn model_catalog_decode_error(error: serde_json::Error) -> astra_core::ClassifiedError {
    let schema_mismatch = error.is_data();
    let message = ModelCatalogError::from(error).to_string();
    astra_core::ClassifiedError::new(astra_core::ErrorKind::ContractViolation, message)
        .with_details_json(
            serde_json::json!({
                "reason": if schema_mismatch {
                    "model_catalog_schema_mismatch"
                } else {
                    "model_catalog_json_invalid"
                }
            })
            .to_string(),
        )
}

/// Keep the catalog owner and HTTP status through the string-based turn boundary.
/// Auth also covers forbidden access and provider credentials; only a catalog
/// session 401 can authorize the existing session refresh retry.
pub(crate) fn model_catalog_turn_failure(
    error: astra_core::ClassifiedError,
    session_id: Option<&str>,
) -> crate::TurnFailure {
    let mut metadata = error
        .details_json
        .as_deref()
        .and_then(|details| serde_json::from_str::<serde_json::Value>(details).ok())
        .unwrap_or_else(|| serde_json::json!({}));
    metadata["source"] = serde_json::json!("model_access");
    crate::TurnFailure {
        error: error.to_string(),
        partial: crate::PartialTurnData {
            session_id: session_id.map(str::to_string),
            error_code: Some(error.kind.as_str().to_string()),
            error_metadata: Some(metadata),
            ..Default::default()
        },
    }
}

async fn load_server_model_access(
    api: &astra_thin_client::ThinClient,
    token: &str,
) -> Result<ModelAccessProjectionResponse, astra_core::ClassifiedError> {
    let mut cursor: Option<ModelListCursor> = None;
    let mut first: Option<ModelAccessProjectionResponse> = None;
    let mut expected_revision = None;
    let mut expected_total = None;
    let mut seen_cursors = HashSet::new();
    loop {
        if let Some(current) = &cursor {
            if !seen_cursors.insert(current.clone()) {
                return Err(model_catalog_contract_error(
                    "Model Access projection cycled its continuation cursor",
                ));
            }
        }
        let cursor_tuple = cursor.as_ref().map(|value| {
            (
                value.provider.as_str(),
                value.model_name.as_str(),
                value.model_id.as_str(),
            )
        });
        let response = api
            .get_model_access_page_response_timeout(
                token,
                astra_thin_client::MODEL_CATALOG_REQUEST_TIMEOUT,
                cursor_tuple,
            )
            .await
            .map_err(|error| {
                let timed_out = matches!(&error, astra_thin_client::ThinClientError::Http(error) if error.is_timeout());
                tracing::warn!(
                    target: "astra_cli::model_selection",
                    operation = "model_access", stage = "request", timed_out,
                    error = ?error, "model catalog request failed"
                );
                let (kind, message) = match &error {
                    astra_thin_client::ThinClientError::Api { status, .. } => return model_catalog_http_error(*status),
                    astra_thin_client::ThinClientError::InvalidAuthHeader => (
                        astra_core::ErrorKind::Auth,
                        "Could not authenticate the model catalog request. Sign in again.",
                    ),
                    astra_thin_client::ThinClientError::Http(_) => (astra_core::ErrorKind::Network, if timed_out {
                        "Model catalog request timed out. Try again, or check the model service if this persists."
                    } else {
                        "Could not reach the model catalog. Check your connection and try again."
                    }),
                    _ => (
                        astra_core::ClassifiedError::from(error.to_string()).kind,
                        "Could not prepare the model catalog request. Check your sign-in and client configuration.",
                    ),
                };
                astra_core::ClassifiedError::new(kind, message)
            })?;
        if !response.status().is_success() {
            return Err(model_catalog_http_error(response.status()));
        }
        let bytes = response
            .bytes()
            .await
            .map_err(|error| {
                tracing::warn!(
                    target: "astra_cli::model_selection",
                    operation = "model_access", stage = "response_body",
                    error = ?error, "model catalog response could not be decoded"
                );
                let (kind, message) = if error.is_timeout() {
                    (astra_core::ErrorKind::Network, "Model catalog response timed out. Try again.")
                } else {
                    (astra_core::ErrorKind::Network, "Model catalog response could not be read. Check your connection and try again.")
                };
                astra_core::ClassifiedError::new(kind, message)
            })?;
        let page: ModelAccessProjectionResponse =
            serde_json::from_slice(&bytes).map_err(model_catalog_decode_error)?;
        if page.limit == 0 || page.limit > 200 {
            return Err(model_catalog_contract_error(
                "Model Access projection returned an invalid page limit",
            ));
        }
        if expected_total.get_or_insert(page.total) != &page.total {
            return Err(model_catalog_contract_error(
                "Model Access projection changed total during pagination",
            ));
        }
        if expected_revision.get_or_insert_with(|| page.catalog_revision.clone())
            != &page.catalog_revision
        {
            return Err(model_catalog_contract_error(
                "Model Access projection changed catalog revision during pagination",
            ));
        }
        let page_had_offerings = !page.offerings.is_empty();
        if page.next_cursor.is_some() && !page_had_offerings {
            return Err(model_catalog_contract_error(
                "Model Access projection returned a cursor without offerings",
            ));
        }
        if let Some(existing) = &mut first {
            if existing.accesses != page.accesses {
                return Err(model_catalog_contract_error(
                    "Model Access projection changed access declarations during pagination",
                ));
            }
            existing.offerings.extend(page.offerings);
            existing.next_cursor = page.next_cursor.clone();
        } else {
            first = Some(page);
        }
        let next = first.as_ref().and_then(|page| page.next_cursor.clone());
        let Some(next) = next else {
            let projection = first.ok_or_else(|| {
                model_catalog_contract_error("Model Access projection returned no page")
            })?;
            if projection.offerings.len() != projection.total as usize {
                return Err(model_catalog_contract_error(format!(
                    "Model Access projection ended with {} offerings but advertised {}",
                    projection.offerings.len(),
                    projection.total
                )));
            }
            for access in &projection.accesses {
                let count = projection
                    .offerings
                    .iter()
                    .filter(|offering| offering.access_id == access.id)
                    .count() as u32;
                if count != access.available_model_count {
                    return Err(model_catalog_contract_error(format!(
                        "Model Access count for '{}' advertised {} but drained {}",
                        access.id, access.available_model_count, count
                    )));
                }
            }
            return Ok(projection);
        };
        if cursor.as_ref() == Some(&next) {
            return Err(model_catalog_contract_error(
                "Model Access projection repeated its continuation cursor",
            ));
        }
        cursor = Some(next);
    }
}

pub(crate) fn default_model_selection_from_access(
    projection: &ModelAccessProjectionResponse,
) -> Result<Option<ServerModelSelection>, astra_core::ClassifiedError> {
    match projection.default_resolution.as_ref() {
        Some(ModelDefaultResolution::Invalid { reason }) => {
            return Err(model_catalog_contract_error(format!(
                "Model Access rejected the provider default because {}; choose an available model explicitly",
                model_default_invalid_reason_message(*reason)
            )));
        }
        Some(ModelDefaultResolution::Missing) => {
            return if projection.offerings.is_empty() {
                Ok(None)
            } else {
                Err(model_catalog_contract_error(
                    "Model Access has no resolved default for a non-empty effective catalog",
                ))
            };
        }
        Some(ModelDefaultResolution::Selected { offering_id, .. })
            if projection.default_offering_id.as_deref() != Some(offering_id) =>
        {
            return Err(model_catalog_contract_error(
                "Model Access default resolution disagrees with default_offering_id",
            ));
        }
        Some(ModelDefaultResolution::Selected { .. }) => {}
        None => {
            return Err(model_catalog_contract_error(
                "Model Access omitted required default_resolution",
            ));
        }
    }
    let Some(default_offering_id) = projection.default_offering_id.as_deref() else {
        return if projection.offerings.is_empty() {
            Ok(None)
        } else {
            Err(model_catalog_contract_error(
                "Model Access omitted its default for a non-empty effective catalog",
            ))
        };
    };
    let entry = projection
        .offerings
        .iter()
        .find(|entry| entry.offering_id == default_offering_id)
        .ok_or_else(|| {
            model_catalog_contract_error(
                "Model Access default does not reference an effective Offering",
            )
        })?;
    if !model_list_entry_is_active(entry) {
        return Err(model_catalog_contract_error(
            "Model Access default references an inactive Offering",
        ));
    }
    model_selection_from_list_entry(entry)
        .map(Some)
        .ok_or_else(|| {
            model_catalog_contract_error("Model Access default has invalid selection metadata")
        })
}

fn model_default_invalid_reason_message(reason: ModelDefaultInvalidReason) -> &'static str {
    match reason {
        ModelDefaultInvalidReason::InvalidOfferingId => "its offering identity is invalid",
        ModelDefaultInvalidReason::NotEffectiveOffering => {
            "it is not part of the effective model catalog"
        }
    }
}

pub(crate) fn model_selection_for_name_from_catalog(
    models: &[ModelListItemResponse],
    model: &str,
) -> Option<ServerModelSelection> {
    let registry_model = astra_turn_core::thinking_config::resolve_model_thinking(model).0;
    find_model_entry_by_name(models, &registry_model)
        .filter(|entry| model_list_entry_is_active(entry))
        .and_then(model_selection_from_list_entry)
}

pub(crate) async fn resolve_server_model_selection(
    api: &astra_thin_client::ThinClient,
    token: &str,
    model: &str,
    purpose: astra_core::model_wire::purpose::ModelCatalogPurpose,
) -> Result<ServerModelSelection, astra_core::ClassifiedError> {
    let selector = astra_turn_core::thinking_config::resolve_model_thinking(model).0;
    let catalog = if purpose == astra_core::model_wire::purpose::ModelCatalogPurpose::Chat
        && astra_services::runner_model_bindings::is_runner_offering_id(selector)
    {
        chat_catalog_for_selection(api, token, Some(selector)).await
    } else {
        fetch_server_model_catalog(api, Some(token), purpose)
            .await
            .map(|(rows, _)| rows)
    }
    .map_err(ModelCatalogError::into_classified)?;
    resolve_server_model_selection_from_catalog(model, &catalog).map_err(|error| {
        astra_core::ClassifiedError::new(astra_core::ErrorKind::InvalidRequest, error)
    })
}

/// Resolve an explicit selector against the complete authoritative catalog.
/// The server catalog is paginated but this function only receives the fully
/// drained projection, so a missing entry is a definitive admission failure.
pub(crate) fn resolve_server_model_selection_from_catalog(
    model: &str,
    catalog: &[ModelListItemResponse],
) -> Result<ServerModelSelection, String> {
    if let Some(selection) = model_selection_for_name_from_catalog(catalog, model) {
        return Ok(selection);
    }
    Err(format!(
        "model '{model}' is not an active Server Offering in the authoritative catalog"
    ))
}

/// Resolve the Server-governed default Offering when the user did not choose
/// one. Catalog failure remains distinct from a valid empty catalog.
pub(crate) async fn resolve_server_default_model(
    api: &astra_thin_client::ThinClient,
    token: &str,
) -> ServerDefaultModel {
    tracing::debug!(
        target: "astra_cli::model_selection",
        "resolve_server_default_model: calling GET /model-access"
    );
    let projection = match load_server_model_access(api, token).await {
        Ok(projection) => projection,
        Err(error) => {
            tracing::warn!(
                target: "astra_cli::model_selection",
                %error,
                "resolve_server_default_model: failed to load complete Model Access projection → Unavailable"
            );
            return ServerDefaultModel::Unavailable(error);
        }
    };
    let result = match default_model_selection_from_access(&projection) {
        Ok(Some(selection)) => ServerDefaultModel::Selected(selection),
        Ok(None) => ServerDefaultModel::NoModels,
        Err(error) => {
            tracing::warn!(
                target: "astra_cli::model_selection",
                %error,
                catalog_revision = %projection.catalog_revision,
                "resolve_server_default_model: invalid Model Access projection"
            );
            ServerDefaultModel::Unavailable(error)
        }
    };
    tracing::debug!(
        target: "astra_cli::model_selection",
        result = ?result,
        "resolve_server_default_model: completed"
    );
    result
}

pub(crate) async fn ensure_state_default_model(
    api: &astra_thin_client::ThinClient,
    token: &str,
    state: &mut SessionState,
) -> Result<Option<String>, astra_core::ClassifiedError> {
    if let Some(super::session_state::SessionModelChoice::Selected(selection)) =
        state.model.as_ref()
    {
        if let Some(context_window) = selection.context_window {
            state.context_budget =
                astra_runtime::prompts::ContextBudget::from_runtime_config_with_context_window(
                    &state.runtime_config,
                    Some(&selection.name),
                    Some(context_window),
                );
        }
        return Ok(Some(selection.name.clone()));
    }
    if let Some(model) = normalize_model_override(state.model.as_deref()).map(str::to_string) {
        let pinned = state.pinned_model_offering();
        match resolve_server_model_selection(
            api,
            token,
            pinned.unwrap_or(&model),
            astra_core::model_wire::purpose::ModelCatalogPurpose::Chat,
        )
        .await
        {
            Ok(selection) if pinned.is_some_and(|id| id != selection.offering_id) => {
                return Err(astra_core::ClassifiedError::new(
                    astra_core::ErrorKind::InvalidRequest,
                    "The saved model offering is unavailable. Select another with /model.",
                ));
            }
            Ok(mut selection) => {
                selection.name = model.clone();
                state.model = Some(super::session_state::SessionModelChoice::Selected(
                    selection.clone(),
                ));
                if let Some(context_window) = selection.context_window {
                    state.context_budget = astra_runtime::prompts::ContextBudget::from_runtime_config_with_context_window(
                        &state.runtime_config,
                        Some(&model),
                        Some(context_window),
                    );
                }
            }
            Err(error) if pinned.is_some() => return Err(error),
            Err(error) => {
                tracing::warn!(
                    target: "astra_cli::model_selection",
                    model,
                    error = %error,
                    "could not resolve explicit model context_window from server registry"
                );
                eprintln!("warning: {error}; keeping current context budget");
            }
        }
        return Ok(Some(model));
    }
    match resolve_server_default_model(api, token).await {
        ServerDefaultModel::Selected(selection) => {
            state.model = Some(super::session_state::SessionModelChoice::Selected(
                selection.clone(),
            ));
            if let Some(context_window) = selection.context_window {
                state.context_budget =
                    astra_runtime::prompts::ContextBudget::from_runtime_config_with_context_window(
                        &state.runtime_config,
                        Some(&selection.name),
                        Some(context_window),
                    );
            } else {
                tracing::warn!(
                    target: "astra_cli::model_selection",
                    model = %selection.name,
                    "server default model is missing positive context_window metadata"
                );
                eprintln!(
                    "warning: model '{}' is missing positive context_window metadata; keeping current context budget",
                    selection.name
                );
            }
            Ok(Some(selection.name))
        }
        ServerDefaultModel::NoModels => Ok(None),
        ServerDefaultModel::Unavailable(error) => Err(error),
    }
}

/// Outcome of `try_refresh_token` for deciding whether on-disk credentials may still be valid.
#[derive(Debug)]
pub(crate) enum SilentRefreshError {
    Thin(astra_thin_client::ThinClientError),
    /// HTTP 200 body was not usable; keep existing tokens.
    BadResponse(String),
    /// New tokens could not be written; do not clear the file.
    SaveFailed(String),
    /// The same owner already has an unconfirmed rotation.
    Unconfirmed,
    /// Another process owns this profile's refresh or its file transaction.
    Busy,
}

impl SilentRefreshError {
    fn keep_credentials(&self) -> bool {
        match self {
            SilentRefreshError::Thin(e) => should_keep_credentials_on_refresh_error(e),
            SilentRefreshError::BadResponse(_)
            | SilentRefreshError::SaveFailed(_)
            | SilentRefreshError::Unconfirmed
            | SilentRefreshError::Busy => true,
        }
    }
}

/// Best-effort silent auth: validate existing token or try refresh.
/// Never blocks or prompts — just ensures credentials are fresh if possible.
/// Clears credentials only when the server definitively rejects auth (after handling
/// refresh-token rotation races — see `recover_credentials_after_refresh_race`).
pub(crate) async fn try_silent_auth(api: &astra_thin_client::ThinClient, profile: Option<&str>) {
    if let Some(binding) = crate::cli::native_auth::active() {
        // Dispatch-time authentication reports failures; legacy refresh must
        // never receive a UC refresh token or replace the selected account.
        let _ = binding.access_token().await;
        return;
    }
    // When gateway provides a pre-validated token via env, skip auth entirely —
    // the gateway owns token lifecycle and the HTTP round-trip is wasteful.
    if std::env::var("ASTRA_ACCESS_TOKEN")
        .map(|t| !t.is_empty())
        .unwrap_or(false)
    {
        return;
    }
    let Ok(creds) = crate::cli::cli_config::cli_utils::credential_store().try_load() else {
        return;
    };
    let name = profile_name(profile, &creds);
    let Some(prof) = creds.profiles.get(&name) else {
        return;
    };
    if prof.refresh_pending {
        return;
    }

    // Try existing access_token
    if let Some(token) = prof.access_token.as_ref() {
        match api
            .get_auth_me_text_timeout(token, std::time::Duration::from_secs(3))
            .await
        {
            Ok(resp) if resp.status().is_success() => return,
            Ok(resp) if resp.status().as_u16() == 401 => {
                // 401 Unauthorized — token is definitely invalid, try refresh
            }
            _ => return, // Network error, proxy error, 5xx, other 4xx: keep cached creds
        }
    } else {
        return;
    }

    let Some(refresh) = prof.refresh_token.as_ref() else {
        return;
    };
    let refresh_str = refresh.as_str();

    match try_refresh_token(api, &name, prof, None).await {
        Ok(_) => {
            eprintln!("  {} Token refreshed", theme::icon_ok());
        }
        Err(err) => {
            // Do not wipe local creds on transport failures, 5xx, or malformed JSON —
            // the access/refresh pair on disk may still be valid.
            if err.keep_credentials() {
                return;
            }
            // Another CLI may have won refresh first (server revokes old refresh on success).
            if recover_credentials_after_refresh_race(api, profile, refresh_str).await {}
        }
    }

    // Never wipe credentials in try_silent_auth — it's a best-effort check.
    // If both access_token validation and refresh fail, the user still has
    // their saved credentials for the next explicit login or refresh attempt.
    // Wiping here causes repeated "not logged in" after proxy/network issues.
}

fn should_keep_credentials_on_refresh_error(err: &astra_thin_client::ThinClientError) -> bool {
    match err {
        astra_thin_client::ThinClientError::Http(_) => true,
        astra_thin_client::ThinClientError::Json(_) => true,
        astra_thin_client::ThinClientError::Api { status, .. } => status.is_server_error(),
        _ => false,
    }
}

/// After `POST /auth/refresh` fails with 4xx, re-read credentials: another process may have
/// rotated the refresh token and saved new tokens while we still held the old refresh value.
async fn recover_credentials_after_refresh_race(
    api: &astra_thin_client::ThinClient,
    profile: Option<&str>,
    attempted_refresh: &str,
) -> bool {
    let Ok(creds) = crate::cli::cli_config::cli_utils::credential_store().try_load() else {
        return false;
    };
    let name = profile_name(profile, &creds);
    let Some(prof) = creds.profiles.get(&name) else {
        return false;
    };
    if prof.refresh_pending {
        return false;
    }
    if let Some(tok) = prof.access_token.as_ref() {
        if let Ok(resp) = api
            .get_auth_me_text_timeout(tok, std::time::Duration::from_secs(3))
            .await
            && resp.status().is_success()
        {
            return true;
        }
    }
    if let Some(r) = prof.refresh_token.as_ref()
        && r.as_str() != attempted_refresh
        && try_refresh_token(api, &name, prof, None).await.is_ok()
    {
        eprintln!("  {} Token refreshed", theme::icon_ok());
        return true;
    }
    false
}

/// A credential file lock can outlive a caller's deadline. Use a detached OS
/// thread so a stuck lock also cannot hold Tokio runtime shutdown indefinitely.
/// Callers must retain their existing owner or operation gate inside `work`.
pub(crate) async fn credential_io<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> std::io::Result<T> {
    let (sender, receiver) = tokio::sync::oneshot::channel();
    let _worker = std::thread::Builder::new()
        .name("astra-credential-io".into())
        .spawn(move || {
            let _ = sender.send(work());
        })?;
    receiver
        .await
        .map_err(|_| std::io::Error::other("credential worker terminated"))
}

fn legacy_refresh_storage_error(error: astra_credentials::CredentialError) -> SilentRefreshError {
    match error {
        astra_credentials::CredentialError::Io { ref source, .. }
            if source.kind() == std::io::ErrorKind::WouldBlock =>
        {
            SilentRefreshError::Busy
        }
        _ => SilentRefreshError::SaveFailed(error.to_string()),
    }
}

fn set_legacy_refresh_pending(
    store: &astra_credentials::CredentialStore,
    profile: &str,
    expected: &astra_credentials::Profile,
    pending: bool,
) -> Result<(), SilentRefreshError> {
    let update = |credentials: &mut astra_credentials::CredentialsFile| {
        let saved = credentials.profiles.get_mut(profile).ok_or_else(|| {
            SilentRefreshError::SaveFailed("refresh credential source was removed".into())
        })?;
        if saved.account_id != expected.account_id
            || saved.access_token != expected.access_token
            || saved.refresh_token != expected.refresh_token
            || crate::cli::cli_config::cli_utils::legacy_auth_generation(saved)
                != crate::cli::cli_config::cli_utils::legacy_auth_generation(expected)
        {
            return Err(SilentRefreshError::SaveFailed(
                "refresh credential source changed".into(),
            ));
        }
        if pending && saved.refresh_pending {
            return Err(SilentRefreshError::Unconfirmed);
        }
        if !pending && !saved.refresh_pending {
            return Err(SilentRefreshError::SaveFailed(
                "refresh intent changed".into(),
            ));
        }
        saved.refresh_pending = pending;
        Ok(())
    };
    let (result, directory_synced) = if pending {
        store.try_mutate_durable(update)
    } else {
        store.mutate_durable(update)
    }
    .map_err(legacy_refresh_storage_error)?;
    result?;
    if pending && !directory_synced {
        return Err(SilentRefreshError::Unconfirmed);
    }
    Ok(())
}

/// Try to refresh an expired access token using the stored refresh_token.
pub(crate) async fn try_refresh_token(
    api: &astra_thin_client::ThinClient,
    profile: &str,
    expected: &astra_credentials::Profile,
    owner_binding: Option<std::sync::Arc<crate::cli::cli_config::cli_utils::LegacyAuthBinding>>,
) -> Result<crate::cli::auth_flow::AuthTokenPayload, SilentRefreshError> {
    // The credential owner retains settlement once refresh starts. A timed-out
    // background operation may stop waiting, but cannot abandon a rotated token pair
    // before checked persistence. Dropping this join handle never resends HTTP.
    let api = api.clone();
    let profile = profile.to_owned();
    let mut expected = expected.clone();
    let binding = match owner_binding {
        Some(binding) => Some(binding),
        None => crate::cli::cli_config::cli_utils::legacy_refresh_binding(&profile, &expected)
            .map_err(legacy_refresh_storage_error)?,
    }
    .ok_or_else(|| SilentRefreshError::SaveFailed("refresh source is unbound".into()))?;
    if !binding.matches_profile(&profile) {
        return Err(SilentRefreshError::SaveFailed(
            "refresh login binding was replaced".into(),
        ));
    }
    // Waiting for the owner and reading its credentials are cancellable. The
    // file worker keeps the owner lock until the read actually returns.
    let pair = binding.pair.clone().lock_owned().await;
    let (mut pair, current) = credential_io(move || {
        let current = crate::cli::cli_config::cli_utils::credential_store().try_load();
        (pair, current)
    })
    .await
    .map_err(|_| SilentRefreshError::SaveFailed("credential read interrupted".into()))?;
    let current = current.map_err(legacy_refresh_storage_error)?;
    let Some(saved) = current.profiles.get(&profile) else {
        binding.retire();
        return Err(SilentRefreshError::SaveFailed(
            "refresh credential source changed or is unbound".into(),
        ));
    };
    if !binding.matches_profile(&profile) || !binding.matches_credentials(saved) {
        binding.retire();
        return Err(SilentRefreshError::SaveFailed(
            "refresh credential source changed or is unbound".into(),
        ));
    }
    if saved.account_id != expected.account_id {
        return Err(SilentRefreshError::SaveFailed(
            "refresh credential account does not match".into(),
        ));
    }
    if !saved.refresh_pending {
        *pair = (saved.access_token.clone(), saved.refresh_token.clone());
    }
    if !saved.refresh_pending
        && (saved.access_token != expected.access_token
            || saved.refresh_token != expected.refresh_token)
        && let Some(access) = saved.access_token.as_ref()
        && !access_token_needs_refresh(access, chrono::Utc::now().timestamp())
        && let (Some(account), Some(refresh)) = (&saved.account_id, &saved.refresh_token)
    {
        return Ok(crate::cli::auth_flow::AuthTokenPayload {
            user_id: account.clone(),
            access_token: access.clone(),
            refresh_token: refresh.clone(),
        });
    }
    expected = saved.clone();
    refresh_locked_legacy_token(api, profile, expected, binding, pair).await
}

/// The same owner guard covers credential validation, request and settlement.
/// A cancelled caller can leave only an already-started request to settle.
async fn refresh_locked_legacy_token(
    api: astra_thin_client::ThinClient,
    profile: String,
    expected: astra_credentials::Profile,
    binding: std::sync::Arc<crate::cli::cli_config::cli_utils::LegacyAuthBinding>,
    pair: tokio::sync::OwnedMutexGuard<(Option<String>, Option<String>)>,
) -> Result<crate::cli::auth_flow::AuthTokenPayload, SilentRefreshError> {
    if !binding.matches_profile(&profile) {
        return Err(SilentRefreshError::SaveFailed(
            "refresh login binding was replaced".into(),
        ));
    }
    let account = expected
        .account_id
        .as_deref()
        .filter(|id| !id.trim().is_empty())
        .ok_or_else(|| {
            SilentRefreshError::SaveFailed("refresh credential source changed or is unbound".into())
        })?
        .to_owned();
    let refresh_token = expected
        .refresh_token
        .as_deref()
        .filter(|token| !token.is_empty())
        .ok_or_else(|| {
            SilentRefreshError::SaveFailed("refresh credential source changed or is unbound".into())
        })?
        .to_owned();
    // From the network boundary onward, a dropped waiter must not abandon a
    // rotated token pair before checked persistence finishes.
    astra_credentials::spawn_refresh(async move {
        let lock_profile = profile.clone();
        let lock_expected = expected.clone();
        let lock_binding = binding.clone();
        let rotation = credential_io(move || {
            if !lock_binding.matches_profile(&lock_profile) {
                return Err(SilentRefreshError::SaveFailed("refresh login binding was replaced".into()));
            }
            let store = crate::cli::cli_config::cli_utils::credential_store();
            let rotation = store
                .try_lock_refresh(&lock_profile)
                .map_err(legacy_refresh_storage_error)?
                .ok_or(SilentRefreshError::Busy)?;
            set_legacy_refresh_pending(&store, &lock_profile, &lock_expected, true)?;
            Ok(rotation)
        })
        .await
        .map_err(|_| SilentRefreshError::SaveFailed("credential write interrupted".into()))??;
        if !binding.matches_profile(&profile) {
            let clear_profile = profile.clone();
            let clear_expected = expected.clone();
            let _ = credential_io(move || {
                let _rotation = rotation;
                set_legacy_refresh_pending(
                    &crate::cli::cli_config::cli_utils::credential_store(),
                    &clear_profile,
                    &clear_expected,
                    false,
                )
            }).await;
            return Err(SilentRefreshError::SaveFailed("refresh login binding was replaced".into()));
        }
        let body = match api
            .post_auth_refresh_json(&serde_json::json!({ "refresh_token": refresh_token }))
            .await
        {
            Ok(body) => body,
            Err(error) => {
                if matches!(&error, astra_thin_client::ThinClientError::Http(error) if error.is_connect()) {
                    let clear_profile = profile.clone();
                    let clear_expected = expected.clone();
                    credential_io(move || {
                        let _rotation = rotation;
                        set_legacy_refresh_pending(
                            &crate::cli::cli_config::cli_utils::credential_store(),
                            &clear_profile,
                            &clear_expected,
                            false,
                        )
                    })
                    .await
                    .map_err(|_| SilentRefreshError::SaveFailed("credential write interrupted".into()))??;
                }
                return Err(SilentRefreshError::Thin(error));
            }
        };
        let tokens = parse_auth_tokens(&body).map_err(|error| {
            SilentRefreshError::BadResponse(format!("refresh response: {error}"))
        })?;
        if tokens.user_id != account {
            return Err(SilentRefreshError::BadResponse(
                "refresh response account changed".into(),
            ));
        }
        // The settlement retains the binding lock and the rotated pair until
        // checked persistence finishes, even if its original waiter timed out.
        credential_io(move || {
            let _rotation = rotation;
            let mut pair = pair;
            save_refreshed_profile_tokens(&profile, &expected, &tokens, &binding, &mut pair)
                .map_err(SilentRefreshError::SaveFailed)?;
            Ok(tokens)
        })
        .await
        .map_err(|_| SilentRefreshError::SaveFailed("credential write interrupted".into()))?
    })
    .map_err(SilentRefreshError::SaveFailed)?
    .await
    .map_err(|_| SilentRefreshError::SaveFailed("refresh settlement interrupted".into()))?
}

/// Attempt to refresh an expired token mid-session.
///
/// Returns `true` (and persists new credentials) on success.
/// On failure, logs the underlying reason before returning `false`, so users
/// can see why a refresh did not recover their session.
pub(crate) async fn attempt_token_refresh(
    api: &astra_thin_client::ThinClient,
    profile: Option<&str>,
) -> bool {
    attempt_token_refresh_result(api, profile).await.is_ok()
}

async fn attempt_token_refresh_result(
    api: &astra_thin_client::ThinClient,
    profile: Option<&str>,
) -> Result<(), AccessMiss> {
    if crate::cli::native_auth::active().is_some() {
        // The native bearer provider rotates UC credentials before dispatch.
        // A rejected native token must never send a legacy profile's refresh
        // token to this server; explicit sign-in owns recovery in that case.
        return Err(AccessMiss::NotLoggedIn);
    }
    let creds = crate::cli::cli_config::cli_utils::credential_store()
        .try_load()
        .map_err(legacy_credential_error)?;
    let name = profile_name(profile, &creds);
    let Some(refresh) = creds
        .profiles
        .get(&name)
        .and_then(|p| p.refresh_token.as_ref())
    else {
        astra_core::agent_warn!(
            "auth",
            "token refresh skipped: no refresh_token stored for profile '{name}'"
        );
        return Err(AccessMiss::NotLoggedIn);
    };
    let refresh_str = refresh.clone();
    match try_refresh_token(api, &name, &creds.profiles[&name], None).await {
        Ok(_) => Ok(()),
        Err(err) => {
            if err.keep_credentials() {
                astra_core::agent_warn!(
                    "auth",
                    "token refresh failed (credentials preserved): {err:?}"
                );
                return Err(legacy_refresh_access_miss(err));
            }
            astra_core::agent_warn!(
                "auth",
                "token refresh failed, attempting race-recovery path: {err:?}"
            );
            let recovered =
                recover_credentials_after_refresh_race(api, profile, &refresh_str).await;
            if !recovered {
                astra_core::agent_warn!(
                    "auth",
                    "token refresh race-recovery also failed for profile '{name}'"
                );
            }
            if recovered {
                Ok(())
            } else {
                Err(legacy_refresh_access_miss(err))
            }
        }
    }
}

const ACCESS_TOKEN_REFRESH_SKEW_SECS: i64 = 60;

fn jwt_expiry_epoch(token: &str) -> Option<i64> {
    use base64::Engine;

    let payload = token.split('.').nth(1)?;
    let decoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload)
        .or_else(|_| base64::engine::general_purpose::URL_SAFE.decode(payload))
        .ok()?;
    let value: serde_json::Value = serde_json::from_slice(&decoded).ok()?;
    value.get("exp").and_then(|v| {
        v.as_i64()
            .or_else(|| v.as_u64().and_then(|n| i64::try_from(n).ok()))
    })
}

fn access_token_needs_refresh(token: &str, now_epoch: i64) -> bool {
    jwt_expiry_epoch(token)
        .map(|exp| exp <= now_epoch + ACCESS_TOKEN_REFRESH_SKEW_SECS)
        .unwrap_or(false)
}

pub(crate) fn active_env_access_token(now_epoch: i64) -> Option<String> {
    if let Some(binding) = crate::cli::runner_terminal_auth::active() {
        return (!access_token_needs_refresh(&binding.access_token, now_epoch))
            .then(|| binding.access_token.clone());
    }
    let token = std::env::var("ASTRA_ACCESS_TOKEN").ok()?;
    if token.is_empty() || access_token_needs_refresh(&token, now_epoch) {
        return None;
    }
    Some(token)
}

pub(crate) fn has_environment_access_token() -> bool {
    active_env_access_token(chrono::Utc::now().timestamp()).is_some()
}

/// Whether the token selected for a turn came from the environment bearer.
/// Keep this decision next to `fresh_access_token` so delivery code does not
/// reimplement expiry or precedence rules and accidentally replace it with a
/// profile credential.
pub(crate) fn uses_environment_access_token(token: &str) -> bool {
    if let Some(binding) = crate::cli::runner_terminal_auth::active() {
        return binding.access_token == token;
    }
    // Provenance only: a bearer selected from ASTRA_ACCESS_TOKEN keeps that
    // classification even after it expires. Compare the raw nonempty
    // environment bearer instead of re-deriving expiry/precedence; never log
    // or expose the compared token.
    match std::env::var("ASTRA_ACCESS_TOKEN") {
        Ok(env_token) if !env_token.is_empty() => env_token == token,
        _ => false,
    }
}

/// Pre-admission capture of the owner that admitted a bearer. Environment
/// bearers carry no legacy refresh authority; an explicit profile must match
/// the installed owner; the owner must be account/source-bound; and the
/// supplied token must actually belong to the captured owner's binding. A
/// changed or unbound source yields `None` rather than borrowing another
/// login, and a matching account label alone never confers ownership.
/// Ownership is rechecked with `is_current` after the async validation.
/// Refresh itself remains `owner_access_token`, unchanged.
pub(crate) async fn capture_admitted_auth_owner(
    api: &astra_thin_client::ThinClient,
    profile: Option<&str>,
    token: &str,
) -> Option<crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot> {
    let owner = crate::cli::cli_config::cli_utils::cli_owner_auth_snapshot();
    if uses_environment_access_token(token) {
        return None;
    }
    if let Some(profile) = profile
        && owner.profile_name.as_deref() != Some(profile)
    {
        return None;
    }
    let _account = owner
        .server_account_id
        .as_deref()
        .filter(|id| !id.trim().is_empty())?;
    if !owner.is_current() {
        return None;
    }
    if let Some(binding) = &owner.native_binding {
        if binding.endpoint().trim_end_matches('/') != api.api_origin().trim_end_matches('/') {
            return None;
        }
        let snapshot = binding.snapshot_off_runtime().await.ok()?;
        if snapshot.refresh_pending || snapshot.access_token != token {
            return None;
        }
    } else {
        let profile_name = owner.profile_name.as_deref()?;
        owner.legacy_binding.as_ref()?;
        // Verify the supplied admitted bearer actually belongs to this
        // captured owner's binding; never infer ownership from the profile
        // name alone.
        let bound_token = owner.access_token().await?;
        if profile_name.is_empty() || bound_token != token {
            return None;
        }
    }
    if !owner.is_current() {
        return None;
    }
    Some(owner)
}

/// Verified refresh authority or the immutable bearer that entered the turn.
#[derive(Clone)]
pub(crate) enum AdmittedAuth {
    Owner(crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot),
    Static(std::sync::Arc<str>),
}

impl AdmittedAuth {
    pub(crate) fn new(
        bearer: &str,
        owner: Option<crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot>,
    ) -> Self {
        match owner {
            Some(owner) => Self::Owner(owner),
            None => Self::Static(bearer.into()),
        }
    }

    pub(crate) async fn access_token(
        &self,
        api: &astra_thin_client::ThinClient,
        rejected: Option<&str>,
    ) -> Option<String> {
        self.access_token_with_rotation_wait(api, rejected, true)
            .await
            .ok()
    }

    /// Keep the credential owner's recovery outcome available to callers
    /// which distinguish a safe network failure from an uncertain rotation.
    pub(crate) async fn access_token_result(
        &self,
        api: &astra_thin_client::ThinClient,
        rejected: Option<&str>,
    ) -> Result<String, AccessMiss> {
        self.access_token_with_rotation_wait(api, rejected, false)
            .await
    }

    async fn access_token_with_rotation_wait(
        &self,
        api: &astra_thin_client::ThinClient,
        rejected: Option<&str>,
        wait: bool,
    ) -> Result<String, AccessMiss> {
        match self {
            Self::Owner(owner) if owner.is_current() => {
                let result = owner_access_token_result(
                    api,
                    owner,
                    rejected,
                    OwnerTokenUse::Request { wait },
                )
                .await;
                if owner.is_current() {
                    result
                } else {
                    Err(AccessMiss::AccountChanged)
                }
            }
            Self::Owner(_) => Err(AccessMiss::AccountChanged),
            Self::Static(bearer) if rejected != Some(bearer.as_ref()) => Ok(bearer.to_string()),
            Self::Static(_) => Err(AccessMiss::ReauthenticationRequired),
        }
    }

    /// The native owner records intent before sending and fences concurrent
    /// rotations. A completed or still-owned rotation is safe to check again;
    /// a marked ambiguous outcome still requires a live UC policy check.
    pub(crate) async fn can_retry_after_timeout(&self) -> bool {
        let Self::Owner(owner) = self else {
            return false;
        };
        let Some(binding) = owner.native_binding.as_ref() else {
            return false;
        };
        owner.is_current()
            && matches!(
                binding.sign_in_status().await,
                Ok(astra_credentials::native::SignInStatus::SignedIn
                    | astra_credentials::native::SignInStatus::RefreshOutcomeUnknown
                    | astra_credentials::native::SignInStatus::RefreshInProgress)
            )
            && owner.is_current()
    }
}

pub(crate) async fn session_execution_status(
    api: &astra_thin_client::ThinClient,
    token: &str,
    profile: Option<&str>,
    id: &str,
    run: bool,
) -> Result<String, String> {
    use crate::cli::cli_config::cli_utils::map_thin_err;
    use astra_services::session_context_coordinator::SessionExecutionBlocker;

    astra_core::session_id::validate(id)?;
    let encoded = urlencoding::encode(id);
    let (id_field, observation) = if run {
        (
            "run_id",
            api.get_run_execution_settlement(Some(token), &encoded)
                .await,
        )
    } else {
        (
            "session_id",
            api.get_session_execution_settlement_text(token, &encoded)
                .await
                .and_then(|body| Ok(serde_json::from_str(&body)?)),
        )
    };
    let observation = observation.map_err(|error| {
        let Some(recovery) = error.cancellation_recovery() else {
            return map_thin_err(error);
        };
        let owner_session = if run {
            recovery
                .get("metadata")
                .filter(|m| m["run_id"] == id)
                .and_then(|m| m["session_id"].as_str())
        } else {
            Some(id)
        };
        let (cli, needs_endpoint) =
            crate::cli::cli_config::cli_utils::recovery_cli(api, profile);
        let mut detail = map_thin_err(error);
        if needs_endpoint {
            detail.push_str("\nSet ASTRA_API_URL to the current server URL before running the following commands; sensitive URL details are omitted.");
        }
        match crate::cli::stream::streaming_types::session_cancel_and_resume_commands(&cli, owner_session) {
            Some((cancel, resume)) => format!(
                "{detail}\nTo stop outstanding execution, run {cancel}. Then use {resume} to continue."
            ),
            None => format!("{detail}\nUse `{cli} session list` to locate the owning session."),
        }
    })?;
    if observation[id_field].as_str() != Some(id) {
        return Err(format!(
            "The server did not confirm the requested {id_field}."
        ));
    }
    match observation["execution_settled"].as_bool() {
        Some(true) if run => match observation["status"].as_str() {
            Some(status) => Ok(format!("Run {id} has finished ({status}).")),
            None => Ok(format!("Run {id} has finished.")),
        },
        Some(true) if observation["status"] == "active" => {
            Ok(format!("Session {id} is ready for your next message."))
        }
        Some(true) => match observation["status"].as_str() {
            Some(status) => Ok(format!(
                "Session {id} is {status}. Its previous work has finished."
            )),
            None => Ok(format!("Session {id} has no outstanding execution.")),
        },
        Some(false) if run => match observation["status"].as_str() {
            Some(
                status @ (astra_core::STATUS_RUNNING
                | astra_core::STATUS_WAITING
                | astra_core::STATUS_PAUSED),
            ) => Ok(format!("Run {id} is {status}.")),
            Some(status) => Ok(format!(
                "Run {id} reports {status}. Its execution has not settled."
            )),
            None => Ok(format!("Run {id} has outstanding execution.")),
        },
        Some(false) => match serde_json::from_value::<SessionExecutionBlocker>(
            observation["execution_blocker"].clone(),
        ) {
            Ok(blocker) => Ok(format!(
                "Session {id} is waiting because {}.",
                blocker.explanation()
            )),
            Err(_) => Ok(format!(
                "Execution for {id} has not finished or could not be confirmed."
            )),
        },
        None => Err(format!(
            "The server did not provide execution status for {id}."
        )),
    }
}

/// Capture the source selected for a user action before any asynchronous wait.
/// The bearer itself or verified owner remains fixed even if ambient state changes.
pub(crate) fn capture_presented_auth(
    profile: Option<&str>,
    owner: &crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot,
) -> Option<AdmittedAuth> {
    if !owner.is_current() {
        return None;
    }
    if owner.native_binding.is_none()
        && let Some(token) = active_env_access_token(chrono::Utc::now().timestamp())
    {
        return Some(AdmittedAuth::new(&token, None));
    }
    if profile.is_some_and(|name| owner.profile_name.as_deref() != Some(name)) {
        return None;
    }
    if owner.native_binding.is_some() {
        return Some(AdmittedAuth::Owner(owner.clone()));
    }
    owner.legacy_binding.as_ref()?;
    Some(AdmittedAuth::Owner(owner.clone()))
}

pub(crate) fn can_manage_personal_models(auth: &AdmittedAuth) -> bool {
    matches!(auth, AdmittedAuth::Owner(owner)
        if owner.server_account_id.is_some() && owner.native_binding.is_none())
}

pub(crate) async fn fresh_access_token(
    api: &astra_thin_client::ThinClient,
    profile: Option<&str>,
) -> Option<String> {
    fresh_access_token_result(api, profile).await.ok()
}

async fn fresh_access_token_result(
    api: &astra_thin_client::ThinClient,
    profile: Option<&str>,
) -> Result<String, AccessMiss> {
    if let Some(binding) = crate::cli::runner_terminal_auth::active() {
        if !binding.matches_endpoint(api) {
            return Err(AccessMiss::AccountChanged);
        }
        return active_env_access_token(chrono::Utc::now().timestamp())
            .ok_or(AccessMiss::ReauthenticationRequired);
    }
    if let Some(binding) = crate::cli::native_auth::active() {
        return binding
            .access_token()
            .await
            .map_err(|error| error.access_miss());
    }
    let now = chrono::Utc::now().timestamp();
    if let Some(token) = active_env_access_token(now) {
        tracing::debug!(
            target: "astra_cli::auth",
            "fresh_access_token: using ASTRA_ACCESS_TOKEN env var (valid, not expired)"
        );
        return Ok(token);
    }
    tracing::debug!(
        target: "astra_cli::auth",
        "fresh_access_token: ASTRA_ACCESS_TOKEN env var absent/expired, falling back to profile credentials"
    );

    let creds = crate::cli::cli_config::cli_utils::credential_store()
        .try_load()
        .map_err(legacy_credential_error)?;
    let name = profile_name(profile, &creds);
    let profile_entry = creds.profiles.get(&name).ok_or(AccessMiss::NotLoggedIn)?;
    if profile_entry.refresh_pending {
        return Err(legacy_refresh_miss(name)
            .await
            .unwrap_or(AccessMiss::RefreshInProgress));
    }
    let access = profile_entry.access_token.clone();
    let has_refresh = profile_entry.refresh_token.is_some();
    drop(creds);

    if let Some(token) = access
        && !access_token_needs_refresh(&token, now)
    {
        return Ok(token);
    }
    if !has_refresh {
        return Err(AccessMiss::NotLoggedIn);
    }
    attempt_token_refresh_result(api, profile).await?;
    let creds = crate::cli::cli_config::cli_utils::credential_store()
        .try_load()
        .map_err(legacy_credential_error)?;
    let name = profile_name(profile, &creds);
    creds
        .profiles
        .get(&name)
        .and_then(crate::cli::cli_config::cli_utils::bound_profile_access_token)
        .map(str::to_owned)
        .filter(|fresh| !access_token_needs_refresh(fresh, chrono::Utc::now().timestamp()))
        .ok_or(AccessMiss::NotLoggedIn)
}

pub(crate) use astra_credentials::native::AccessMiss;

/// Credentials for a queued owner-bound operation. Never reselect the active
/// native binding, current legacy profile, or environment bearer at dispatch.
pub(crate) async fn owner_access_token(
    api: &astra_thin_client::ThinClient,
    owner: &crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot,
    rejected_access_token: Option<&str>,
) -> Option<String> {
    owner_access_token_result(
        api,
        owner,
        rejected_access_token,
        OwnerTokenUse::Request { wait: true },
    )
    .await
    .ok()
}

fn legacy_credential_error(error: astra_credentials::CredentialError) -> AccessMiss {
    match error {
        astra_credentials::CredentialError::Io { source, .. }
            if source.kind() == std::io::ErrorKind::WouldBlock =>
        {
            AccessMiss::CredentialBusy
        }
        _ => AccessMiss::Unavailable,
    }
}

async fn read_legacy_owner_credentials(
    binding: &std::sync::Arc<crate::cli::cli_config::cli_utils::LegacyAuthBinding>,
    wait: bool,
) -> Result<
    (
        tokio::sync::OwnedMutexGuard<(Option<String>, Option<String>)>,
        astra_credentials::CredentialsFile,
    ),
    AccessMiss,
> {
    let mut retry_delay = std::time::Duration::from_millis(250);
    loop {
        if !binding.is_active() {
            return Err(AccessMiss::AccountChanged);
        }
        let pair = if wait {
            binding.pair.clone().lock_owned().await
        } else {
            binding
                .pair
                .clone()
                .try_lock_owned()
                .map_err(|_| AccessMiss::RefreshInProgress)?
        };
        let (pair, credentials) = credential_io(move || {
            let credentials = crate::cli::cli_config::cli_utils::credential_store().try_load();
            (pair, credentials)
        })
        .await
        .map_err(|_| AccessMiss::Unavailable)?;
        match credentials.map_err(legacy_credential_error) {
            Ok(credentials) => return Ok((pair, credentials)),
            Err(AccessMiss::CredentialBusy) if wait => {
                drop(pair);
                tokio::time::sleep(retry_delay).await;
                retry_delay = (retry_delay * 2).min(std::time::Duration::from_secs(2));
            }
            Err(error) => return Err(error),
        }
    }
}

fn legacy_refresh_access_miss(error: SilentRefreshError) -> AccessMiss {
    match error {
        SilentRefreshError::Thin(astra_thin_client::ThinClientError::Http(error))
            if error.is_connect() =>
        {
            AccessMiss::NetworkUnavailable
        }
        SilentRefreshError::Busy => AccessMiss::RefreshInProgress,
        SilentRefreshError::SaveFailed(_) => AccessMiss::Unavailable,
        _ => AccessMiss::ReauthenticationRequired,
    }
}

/// Inspect the existing rotation owner without waiting or starting a refresh.
pub(crate) async fn legacy_refresh_miss(profile: String) -> Option<AccessMiss> {
    match credential_io(move || {
        let store = crate::cli::cli_config::cli_utils::credential_store();
        let Some(_rotation) = store
            .try_lock_refresh(&profile)
            .map_err(legacy_credential_error)?
        else {
            return Ok(Some(AccessMiss::RefreshInProgress));
        };
        let credentials = store.try_load().map_err(legacy_credential_error)?;
        Ok(credentials
            .profiles
            .get(&profile)
            .is_some_and(|saved| saved.refresh_pending)
            .then_some(AccessMiss::ReauthenticationRequired))
    })
    .await
    {
        Ok(Ok(miss)) => miss,
        Ok(Err(miss)) => Some(miss),
        Err(_) => Some(AccessMiss::Unavailable),
    }
}

/// A pending intent outlives a crashed writer. Inspect the rotation lock
/// after releasing the credential read lease, then re-read on a raced commit.
pub(crate) async fn resolve_legacy_read<T>(
    owner: &crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot,
    read: Result<T, AccessMiss>,
) -> Result<T, AccessMiss> {
    match read {
        Err(AccessMiss::RefreshInProgress) => Err(legacy_refresh_miss(
            owner.profile_name.clone().ok_or(AccessMiss::Unavailable)?,
        )
        .await
        .unwrap_or(AccessMiss::CredentialBusy)),
        other => other,
    }
}

pub(crate) async fn authorize_grant(
    api: &astra_thin_client::ThinClient,
    owner: &crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot,
) -> Result<astra_credentials::CredentialReadLease, AccessMiss> {
    let token = owner_access_token_result(api, owner, None, OwnerTokenUse::Grant).await?;
    if let Some(binding) = &owner.native_binding {
        binding.validate_grant(&token).await
    } else {
        let binding = owner
            .legacy_binding
            .as_ref()
            .ok_or(AccessMiss::Unavailable)?;
        resolve_legacy_read(owner, binding.check_binding(false, Some(&token))).await
    }
}

enum OwnerTokenUse {
    Request { wait: bool },
    Grant,
}

async fn owner_access_token_result(
    api: &astra_thin_client::ThinClient,
    owner: &crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot,
    rejected_access_token: Option<&str>,
    usage: OwnerTokenUse,
) -> Result<String, AccessMiss> {
    let wait = matches!(usage, OwnerTokenUse::Request { wait: true });
    let account = owner
        .server_account_id
        .as_deref()
        .filter(|id| !id.trim().is_empty())
        .ok_or(AccessMiss::NotLoggedIn)?;
    let profile = owner
        .profile_name
        .as_deref()
        .ok_or(AccessMiss::NotLoggedIn)?;
    if let Some(binding) = &owner.native_binding {
        if binding.endpoint().trim_end_matches('/') != api.api_origin().trim_end_matches('/') {
            return Err(AccessMiss::AccountChanged);
        }
        let token = if wait {
            binding
                .access_token_with_rejected(rejected_access_token)
                .await
        } else {
            binding
                .try_access_token_with_rejected(rejected_access_token)
                .await
        }
        .map_err(|error| error.access_miss())?;
        return (rejected_access_token != Some(token.as_str()))
            .then_some(token)
            .ok_or(AccessMiss::ReauthenticationRequired);
    }
    let binding = owner
        .legacy_binding
        .as_ref()
        .ok_or(AccessMiss::NotLoggedIn)?
        .clone();
    let (mut pair, credentials) = read_legacy_owner_credentials(&binding, wait).await?;
    let Some(expected) = credentials.profiles.get(profile) else {
        binding.retire();
        return Err(AccessMiss::AccountChanged);
    };
    if !binding.matches_profile(profile) || !binding.matches_credentials(expected) {
        binding.retire();
        return Err(AccessMiss::AccountChanged);
    }
    if expected.account_id.as_deref() != Some(account) {
        return Err(AccessMiss::AccountChanged);
    }
    if expected.refresh_pending {
        drop(pair);
        return Err(legacy_refresh_miss(profile.to_owned())
            .await
            .unwrap_or(AccessMiss::RefreshInProgress));
    }
    *pair = (
        expected.access_token.clone(),
        expected.refresh_token.clone(),
    );
    if let Some(token) = crate::cli::cli_config::cli_utils::bound_profile_access_token(expected)
        && rejected_access_token != Some(token)
    {
        // Only a fresh issuer response can establish an opaque grant token.
        let fresh = match jwt_expiry_epoch(token) {
            Some(exp) => exp > chrono::Utc::now().timestamp() + ACCESS_TOKEN_REFRESH_SKEW_SECS,
            None => matches!(usage, OwnerTokenUse::Request { .. }),
        };
        if fresh {
            return Ok(token.to_owned());
        }
    }
    // Keep the checked owner guard through the request. Do not follow the
    // ambient profile or reopen a race between validation and rotation.
    let expected = expected.clone();
    let refreshed = refresh_locked_legacy_token(
        api.clone(),
        profile.to_owned(),
        expected,
        binding.clone(),
        pair,
    )
    .await
    .map_err(legacy_refresh_access_miss)?;
    let (pair, credentials) = read_legacy_owner_credentials(&binding, wait).await?;
    let saved = credentials
        .profiles
        .get(profile)
        .ok_or(AccessMiss::AccountChanged)?;
    if saved.refresh_pending {
        drop(pair);
        return Err(legacy_refresh_miss(profile.to_owned())
            .await
            .unwrap_or(AccessMiss::RefreshInProgress));
    }
    (binding.matches_profile(profile)
        && saved.account_id.as_deref() == Some(account)
        && saved.access_token.as_deref() == Some(refreshed.access_token.as_str())
        && saved.refresh_token.as_deref() == Some(refreshed.refresh_token.as_str())
        && saved.access_token == pair.0
        && saved.refresh_token == pair.1
        && rejected_access_token != Some(refreshed.access_token.as_str())
        && !access_token_needs_refresh(&refreshed.access_token, chrono::Utc::now().timestamp()))
    .then_some(refreshed.access_token)
    .ok_or(AccessMiss::AccountChanged)
}

/// Token for a user-visible turn. Unlike `fresh_access_token`, a failure stays
/// typed so the TUI can distinguish "not logged in" from a network blip or an
/// unconfirmed refresh.
pub(crate) async fn presented_access_token(
    api: &astra_thin_client::ThinClient,
    profile: Option<&str>,
) -> Result<String, AccessMiss> {
    fresh_access_token_result(api, profile).await
}

pub(crate) fn initialize_session_state(
    profile: Option<&str>,
    initial_model: Option<&str>,
    cli_context: &crate::cli::cli_config::cli_context::CliContext,
) -> SessionState {
    let account_id = crate::cli::cli_config::cli_utils::cli_account_id();
    let mut state = SessionState::default();
    state.ingestion_user_id = account_id.clone();
    state.cli_context = cli_context.clone();
    let project_root = std::env::current_dir().unwrap_or_default();
    state.perm_manager = match cli_context.permission_mode {
        Some(mode) => PermissionManager::with_workspace_trust_mode(mode, &project_root),
        None => PermissionManager::with_workspace_trust(cli_context.auto_approve, &project_root),
    };
    state
        .perm_manager
        .set_danger_full_access_opt_in(cli_context.danger_full_access());
    if let Some(session_id) = &cli_context.session_id {
        state.set_session_id(session_id.clone());
    }
    state.session_name = cli_context.session_name.clone();
    state.pending_recovery = detect_pending_recovery_session(profile);
    if state.cli_context.session_id.is_some() {
        state.pending_recovery = None;
    }
    if let Some(m) = normalize_model_override(initial_model) {
        state.model = Some((m.to_string()).into());
    }

    // Initialize observability hub for M1-M6 integration
    // Use persistent storage under ~/.astra/observability for user profiles
    let obs_path = astra_runtime_env::local_state_root().join("observability");
    state.observability_hub = Some(std::sync::Arc::new(
        astra_runtime::observability::ObservabilityHub::with_storage(obs_path),
    ));

    // Create an early observability session so the very first turn can record
    // context assembly traces.  The session keeps this "pending" ID for its
    // lifetime — handle_turn_result skips re-creation since is_none() is false.
    if let Some(ref hub) = state.observability_hub {
        let user_id = account_id.as_deref().unwrap_or("anonymous");
        state.observability_session = Some(hub.start_session(user_id, "pending"));
        state.context_budget =
            astra_runtime::prompts::ContextBudget::from_runtime_config(&state.runtime_config, None);
        state.observability_config_pending = true;
        super::session_startup::sync_pending_observability_config(&mut state);
    }

    state
}

fn detect_pending_recovery_session(cli_profile: Option<&str>) -> Option<String> {
    let session_id = crate::cli::cli_config::cli_utils::stored_last_session_id(cli_profile)?;
    match astra_services::session_workspace::read_workspace_optional(&session_id) {
        Ok(Some(workspace)) => {
            if workspace.status.eq_ignore_ascii_case("completed") {
                return None;
            }
            workspace_matches_current_project(&workspace).then_some(session_id)
        }
        Ok(None) => crate::cli::cli_config::cli_utils::local_session_is_resumable(&session_id)
            .then_some(session_id),
        Err(error) => {
            eprintln!(
                "  ⚠ workspace read failed while checking pending recovery for {session_id}: {error}"
            );
            Some(session_id)
        }
    }
}

fn pending_recovery_status_line(state: &SessionState) -> Option<String> {
    state.pending_recovery.as_ref().map(|session_id| {
        let mut line = "Continue previous session".to_string();
        match astra_services::session_workspace::read_workspace_optional(session_id) {
            Ok(Some(workspace)) => {
                if let Some(error) = workspace
                    .last_persistence_error
                    .as_deref()
                    .map(str::trim)
                    .filter(|error| !error.is_empty())
                {
                    line.push_str(&format!(" [persistence degraded: {error}]"));
                }
            }
            Ok(None) => {}
            Err(error) => {
                line.push_str(&format!(
                    " [workspace metadata unreadable: {}]",
                    truncate_label(&error.to_string(), 96)
                ));
            }
        }
        line
    })
}

use crate::cli::effects::truncate_label;

fn workspace_matches_current_project(
    workspace: &astra_services::session_workspace::WorkspaceMetadata,
) -> bool {
    let current_cwd = match std::env::current_dir() {
        Ok(path) => path,
        Err(_) => return false,
    };

    if let (Some(current_root), Some(workspace_root)) =
        (current_git_root(), workspace.git_root.as_deref())
    {
        return same_path(&current_root, std::path::Path::new(workspace_root));
    }

    path_contains_or_matches(&current_cwd, std::path::Path::new(&workspace.cwd))
}

fn git_root_from(cwd: &std::path::Path) -> Option<std::path::PathBuf> {
    std::process::Command::new("git")
        .args(["rev-parse", "--show-toplevel"])
        .current_dir(cwd)
        .output()
        .ok()
        .filter(|output| output.status.success())
        .and_then(|output| {
            let root = String::from_utf8(output.stdout).ok()?;
            let trimmed = root.trim();
            (!trimmed.is_empty()).then(|| std::path::PathBuf::from(trimmed))
        })
}

fn current_git_root() -> Option<std::path::PathBuf> {
    git_root_from(&std::env::current_dir().ok()?)
}

/// Resolve the session's project root for skill registry anchoring.
///
/// Preferred: the git repository root of the process cwd (the canonical
/// project root for tool execution). Fallback: the process current directory.
/// This keeps project skill discovery anchored at the tool execution
/// workspace instead of a possibly-unrelated process cwd.
pub(crate) fn resolved_session_project_root() -> Option<std::path::PathBuf> {
    let cwd = std::env::current_dir().ok()?;
    Some(git_root_from(&cwd).unwrap_or(cwd))
}

fn canonical_or_original(path: &std::path::Path) -> std::path::PathBuf {
    std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
}

fn same_path(left: &std::path::Path, right: &std::path::Path) -> bool {
    canonical_or_original(left) == canonical_or_original(right)
}

fn path_contains_or_matches(left: &std::path::Path, right: &std::path::Path) -> bool {
    let left = canonical_or_original(left);
    let right = canonical_or_original(right);
    left == right || left.starts_with(&right) || right.starts_with(&left)
}

#[derive(Debug, Default, PartialEq, Clone)]
pub struct RestoredSessionState {
    pub history: Vec<(String, String)>,
    pub turn: u32,
    pub recent_tools: Vec<String>,
    pub total_prompt_tokens: u64,
    pub total_completion_tokens: u64,
    pub total_cache_read_tokens: u64,
    pub total_cache_creation_tokens: u64,
}

#[derive(Debug, Default, Clone)]
pub(crate) struct RestoredJournalState {
    pub exists: bool,
    pub session: RestoredSessionState,
    pub last_turn_event: Option<session_journal::JournalEvent>,
}

/// Rebuild display history from the session's durable terminal events,
/// including failed-turn guidance.
pub(crate) fn restore_history_from_journal(
    session_id: &str,
) -> Result<Vec<(String, String)>, String> {
    Ok(restore_session_state_from_journal(session_id)?
        .session
        .history)
}

/// Full session counters and history materialized from the local JSONL projection.
pub fn session_state_from_journal(session_id: &str) -> Result<RestoredSessionState, String> {
    Ok(restore_session_state_from_journal(session_id)?.session)
}

/// Return the newest durable context-assembly trace for a local session.
///
/// Context traces are derived sidecar evidence, but the journal is still the
/// recovery authority when a process exits between the primary turn commit
/// and its workspace projection. Callers use the event turn as the monotonic
/// boundary; the trace's internal `turn_id` may identify a model round rather
/// than a user turn.
pub(crate) fn latest_context_assembly_trace_from_journal(
    session_id: &str,
    restore_compressed_turns: Option<&mut Vec<u32>>,
) -> Result<
    Option<(
        u32,
        astra_turn_core::context_assembly_trace::ContextAssemblyTrace,
    )>,
    String,
> {
    session_journal::validate_session_id(session_id)
        .map_err(|error| format!("failed to read session journal for {session_id}: {error}"))?;
    if !session_journal::journal_file_path(session_id).exists() {
        return Ok(None);
    }
    let events = session_journal::read_journal(session_id)
        .map_err(|error| format!("failed to read session journal for {session_id}: {error}"))?;
    if let Some(turns) = restore_compressed_turns {
        *turns = session_journal::compressed_turns(&events);
    }
    // Older deferred sidecars can land after a failure was journaled.
    // Prefer the newest turn, resolving ties by append order.
    let mut latest = None;
    for event in events.into_iter().rev() {
        let Some(turn) = event.turn else {
            continue;
        };
        if event.event_type != session_journal::JournalEventType::ContextAssemblyRecorded
            || latest.as_ref().is_some_and(|(seen, _)| *seen >= turn)
        {
            continue;
        }
        let Some(trace_json) = event.context_assembly_trace else {
            continue;
        };
        match serde_json::from_value::<astra_turn_core::context_assembly_trace::ContextAssemblyTrace>(
            trace_json,
        ) {
            Ok(trace) => latest = Some((turn, trace)),
            Err(error) => tracing::warn!(
                session_id,
                turn,
                %error,
                "ignored malformed durable context-assembly trace during recovery"
            ),
        }
    }
    Ok(latest)
}

pub(crate) fn restored_journal_state(session_id: &str) -> Result<RestoredJournalState, String> {
    restore_session_state_from_journal(session_id)
}

/// Recover terminal events after the selected canonical conversation head.
pub(crate) fn restore_history_after_commit(
    events: &[session_journal::JournalEvent],
    cursor: &astra_turn_types::SessionCursorV1,
) -> Result<Vec<(String, String)>, String> {
    let retry = || {
        format!(
            "session {} changed during restore; retry",
            cursor.session_id
        )
    };
    let index = events
        .iter()
        .rposition(|event| {
            event
                .conversation_commit
                .as_ref()
                .is_some_and(|commit| commit.cursor == *cursor)
        })
        .ok_or_else(retry)?;
    let trailing = &events[index + 1..];
    if trailing
        .iter()
        .any(|event| event.conversation_commit.is_some())
    {
        return Err(retry());
    }
    Ok(
        restored_journal_state_from_append_order_events(true, trailing, true)
            .session
            .history,
    )
}

fn restore_session_state_from_journal(session_id: &str) -> Result<RestoredJournalState, String> {
    session_journal::validate_session_id(session_id)
        .map_err(|error| format!("failed to read session journal for {session_id}: {error}"))?;
    let journal_exists = session_journal::journal_file_path(session_id).exists();
    if !journal_exists {
        return Ok(RestoredJournalState::default());
    }
    let events = match session_journal::read_journal_append_order(session_id) {
        Ok(events) => events,
        Err(error) => {
            return Err(format!(
                "failed to read session journal for {session_id}: {error}"
            ));
        }
    };

    Ok(restored_journal_state_from_append_order_events(
        journal_exists,
        &events,
        true,
    ))
}

/// Rebuild interactive turn authority from one already-fenced physical
/// append-order snapshot. Callers holding a session execution lease use this
/// to avoid mixing a continuation cursor from one journal generation with
/// counters/history from another.
pub(crate) fn restored_journal_state_from_append_order_events(
    journal_exists: bool,
    events: &[session_journal::JournalEvent],
    include_display_history: bool,
) -> RestoredJournalState {
    let mut restored = RestoredSessionState::default();
    let mut last_turn_event = None;
    // Start/end markers belong to the same session ID. Failed terminal turns
    // consume their numbers even before the first canonical commit.
    for (index, event) in events.iter().enumerate() {
        if !matches!(
            event.event_type,
            session_journal::JournalEventType::Turn | session_journal::JournalEventType::TurnError
        ) {
            continue;
        }
        last_turn_event = Some(event);
        if include_display_history {
            if event.event_type == session_journal::JournalEventType::Turn {
                // A root transcript immediately follows its primary event in
                // the same journal append. Never search a different turn.
                let run_id = event
                    .metadata
                    .as_ref()
                    .and_then(|meta| meta["run_id"].as_str());
                let transcript = events[index + 1..]
                    .iter()
                    .map_while(|row| row.transcript_item.as_ref())
                    .take_while(|item| {
                        item.agent_id == "root" && Some(item.run_id.as_str()) == run_id
                    })
                    .map(|item| &item.message);
                let intents = event.applied_user_intents();
                restored.history.extend(successful_turn_history_pairs(
                    session_journal::ordered_user_inputs(event.user_input.as_deref(), &intents),
                    event.assistant_output.clone().unwrap_or_default(),
                    &intents,
                    transcript,
                ));
            } else {
                restored.history.extend(turn_error_history_pairs(event));
            }
        }
        restored.turn = restored
            .turn
            .max(event.turn.unwrap_or(restored.turn.saturating_add(1)));
        restored.total_prompt_tokens += event.tokens_in.unwrap_or(0);
        restored.total_completion_tokens += event.tokens_out.unwrap_or(0);
        restored.total_cache_read_tokens += event.cache_read_tokens.unwrap_or(0);
        restored.total_cache_creation_tokens += event.cache_creation_tokens.unwrap_or(0);
        if let Some(tools_used) = &event.tools_used {
            restored.recent_tools = tools_used.clone();
        }
    }
    crate::cli::history_work::record_pair_history(
        astra_core::history_work::HistoryWorkSite::CliJournalHistoryHydration,
        &restored.history,
    );

    RestoredJournalState {
        exists: journal_exists,
        session: restored,
        last_turn_event: last_turn_event.cloned(),
    }
}

pub(crate) fn turn_error_history_pairs(
    event: &session_journal::JournalEvent,
) -> Vec<(String, String)> {
    let failure = event.error.as_deref().unwrap_or("turn failed");
    event
        .user_inputs()
        .into_iter()
        .map(|input| (input, format!("[Previous turn failed: {failure}]")))
        .collect()
}

pub(crate) fn successful_turn_history_pairs<'a>(
    inputs: Vec<String>,
    assistant: String,
    intents: &[session_journal::AppliedStreamUserIntent],
    transcript: impl Iterator<Item = &'a serde_json::Value>,
) -> Vec<(String, String)> {
    let mut rows: Vec<_> = inputs
        .into_iter()
        .map(|input| (input, String::new()))
        .collect();
    let append = |response: &mut String, text: &str| {
        if !response.is_empty() && !text.is_empty() {
            response.push_str("\n\n");
        }
        response.push_str(text);
    };
    if !intents.is_empty() {
        let ordered = session_journal::ordered_applied_user_intents(intents);
        let start = rows.len().saturating_sub(ordered.len());
        let positions = ordered
            .iter()
            .enumerate()
            .map(|(index, intent)| (intent.intent_id.as_str(), start + index))
            .collect::<std::collections::HashMap<_, _>>();
        for message in transcript {
            if astra_turn_types::model_item_id(message).is_none() {
                continue;
            }
            let Some(text) = message["content"].as_str().filter(|text| !text.is_empty()) else {
                continue;
            };
            let Ok(Some(source)) = astra_turn_types::turn_message_provenance(message) else {
                continue;
            };
            if let Some(&index) = positions.get(source.turn_chain_id.as_str())
                && let Some((_, response)) = rows.get_mut(index)
            {
                append(response, text);
            }
        }
    }
    if let Some((_, response)) = rows.last_mut() {
        append(response, &assistant);
    }
    rows
}

// Banner text is clipped before styling, in terminal cells rather than bytes.
fn banner_clip(text: &str, width: usize) -> String {
    use unicode_segmentation::UnicodeSegmentation;
    use unicode_width::UnicodeWidthStr;
    let text: String = text.chars().filter(|c| !c.is_control()).collect();
    if width == 0 {
        return String::new();
    }
    if text.width() <= width {
        return text;
    }
    let mut result = String::new();
    let mut used = 0;
    for part in text.graphemes(true) {
        if used + part.width() > width - 1 {
            break;
        }
        used += part.width();
        result.push_str(part);
    }
    result.push('…');
    result
}

fn banner_permission_status(
    mode: crate::cli::permission_manager::PermissionMode,
) -> Option<(&'static str, &'static str)> {
    use crate::cli::permission_manager::PermissionMode;

    match mode {
        PermissionMode::Auto => Some(("AUTO", "Routine approvals off · sensitive gates remain")),
        PermissionMode::Bypass => Some((
            "BYPASS",
            "Approval prompts off · safety & policy limits enforced",
        )),
        PermissionMode::DangerFullAccess => Some((
            "DANGER",
            "Approval prompts & executor sandbox off · output redaction remains",
        )),
        PermissionMode::Plan
        | PermissionMode::AcceptEdits
        | PermissionMode::Prompt
        | PermissionMode::Deny => None,
    }
}

fn banner_wrap_detail(detail: &str, width: usize) -> Vec<String> {
    let sanitized: String = detail.chars().filter(|c| !c.is_control()).collect();
    let options = textwrap::Options::new(width.max(1))
        .word_separator(textwrap::WordSeparator::AsciiSpace)
        .word_splitter(textwrap::WordSplitter::NoHyphenation);
    textwrap::wrap(&sanitized, options)
        .into_iter()
        .map(|line| line.into_owned())
        .collect()
}

pub(crate) fn print_session_banner(
    profile: Option<&str>,
    state: &SessionState,
    native_auth: Option<Result<(), AccessMiss>>,
) {
    let creds = load_credentials();
    let pname = profile_name(profile, &creds);
    let p = creds.profiles.get(&pname);
    let legacy_logged_in = p.and_then(|p| p.access_token.as_ref()).is_some()
        || active_env_access_token(chrono::Utc::now().timestamp()).is_some();
    let auth_notice = match native_auth {
        Some(Ok(())) => None,
        Some(Err(AccessMiss::RefreshInProgress | AccessMiss::CredentialBusy)) => {
            Some("sign-in refreshing…")
        }
        Some(Err(AccessMiss::ReauthenticationRequired)) => Some("sign-in needs renewal · /login"),
        Some(Err(AccessMiss::RefreshDeferred)) => Some("sign-in refresh delayed"),
        Some(Err(AccessMiss::RefreshOutcomeUnknown)) => Some("sign-in refresh unconfirmed"),
        Some(Err(AccessMiss::NetworkUnavailable | AccessMiss::Unavailable)) => {
            Some("sign-in temporarily unavailable")
        }
        Some(Err(AccessMiss::AccountChanged)) => Some("sign-in changed · /login"),
        Some(Err(AccessMiss::NotLoggedIn)) => Some("not logged in · /login"),
        None if legacy_logged_in => None,
        None => Some("not logged in · /login"),
    };
    let version = env!("CARGO_PKG_VERSION");
    let colors_enabled = std::env::var_os("NO_COLOR").is_none();
    let term_w = crossterm::terminal::size()
        .ok()
        .map(|(columns, _)| columns as usize)
        .unwrap_or(80)
        .saturating_sub(1)
        .min(120);
    let recovery_notice = pending_recovery_status_line(state);
    let permission_notice = banner_permission_status(state.perm_manager.mode());
    let has_details =
        auth_notice.is_some() || recovery_notice.is_some() || permission_notice.is_some();
    let print_line = |text: &str, style: BannerTextStyle| {
        eprintln!(
            "  {}",
            style_banner_text(
                banner_clip(text, term_w.saturating_sub(2)),
                style,
                colors_enabled,
            )
        );
    };
    let print_detail = |label: &str, detail: &str, style: BannerTextStyle| {
        if term_w <= 11 {
            print_line(&format!("{label} {detail}"), style);
            return;
        }
        for (index, line) in banner_wrap_detail(detail, term_w - 11)
            .into_iter()
            .enumerate()
        {
            let label = if index == 0 { label } else { "" };
            eprintln!(
                "  {}{}",
                style_banner_text(format!("{label:<9}"), style, colors_enabled),
                style_banner_text(line, BannerTextStyle::Body, colors_enabled)
            );
        }
    };

    print_line("A S T R A", BannerTextStyle::BrandBold);
    print_line("─────────", BannerTextStyle::Muted);
    print_line(&format!("v{version}"), BannerTextStyle::Muted);
    if has_details {
        eprintln!();
    }
    if let Some(notice) = auth_notice {
        print_detail("AUTH", notice, BannerTextStyle::Warning);
    }
    if let Some(notice) = recovery_notice {
        print_detail("/resume", &notice, BannerTextStyle::AccentBold);
    }
    if let Some((label, detail)) = permission_notice {
        print_detail(label, detail, BannerTextStyle::Warning);
    }
    eprintln!();
}

#[derive(Clone, Copy)]
enum BannerTextStyle {
    Body,
    BrandBold,
    Warning,
    AccentBold,
    Muted,
}

fn style_banner_text(
    text: impl Into<String>,
    style: BannerTextStyle,
    colors_enabled: bool,
) -> String {
    let text = text.into();
    if !colors_enabled {
        return text;
    }
    let palette = crate::tui::current_stderr_theme();
    let (color, bold) = match style {
        BannerTextStyle::Body => (palette.fg, false),
        BannerTextStyle::BrandBold => (palette.gutter, true),
        BannerTextStyle::Warning => (palette.warn, false),
        BannerTextStyle::AccentBold => (palette.accent, true),
        BannerTextStyle::Muted => (palette.dim, false),
    };
    let styled = text.with(crate::tui::to_crossterm_color(color));
    if bold {
        styled.bold().to_string()
    } else {
        styled.to_string()
    }
}

pub(crate) fn current_access_token(profile: Option<&str>) -> Option<String> {
    if let Some(binding) = crate::cli::native_auth::active() {
        return binding.snapshot().ok().map(|session| session.access_token);
    }
    // An expired terminal binding must not fall back to a local profile.
    let token = active_env_access_token(chrono::Utc::now().timestamp());
    if token.is_some() || crate::cli::runner_terminal_auth::active().is_some() {
        return token;
    }
    let creds = load_credentials();
    let name = profile_name(profile, &creds);
    creds
        .profiles
        .get(&name)
        .filter(|profile| !profile.refresh_pending)
        .and_then(|p| p.access_token.clone())
}

#[cfg(test)]
mod tests {
    #[cfg(unix)]
    #[test]
    fn banner_pty_child() {
        if std::env::var_os("ASTRA_TEST_BANNER_CHILD").is_none() {
            return;
        }
        let native_auth = match std::env::var("ASTRA_TEST_BANNER_AUTH").as_deref() {
            Ok("refreshing") => Some(Err(super::AccessMiss::RefreshInProgress)),
            Ok("renewal") => Some(Err(super::AccessMiss::ReauthenticationRequired)),
            Ok("unknown") => Some(Err(super::AccessMiss::RefreshOutcomeUnknown)),
            Ok("offline") => Some(Err(super::AccessMiss::NetworkUnavailable)),
            Ok("signed_in") => Some(Ok(())),
            _ => None,
        };
        if native_auth.is_some() {
            let mut credentials = astra_credentials::CredentialsFile::default();
            credentials.profiles.insert(
                "default".to_string(),
                astra_credentials::Profile {
                    username: Some("test-user".to_string()),
                    ..Default::default()
                },
            );
            crate::cli::cli_config::cli_utils::save_credentials(&credentials).unwrap();
        }
        let long_profile = "moi-internal-profile-".repeat(10);
        let profile = if native_auth.is_some() {
            "default"
        } else {
            &long_profile
        };
        super::print_session_banner(
            Some(profile),
            &super::SessionState {
                model: Some(("模型-deepseek-".repeat(10)).into()),
                ..Default::default()
            },
            native_auth,
        );
    }

    #[cfg(unix)]
    #[test]
    fn banner_access_states_are_accurate_and_quiet() {
        use std::process::Command;

        for (auth, expected) in [
            ("refreshing", "sign-in refreshing"),
            ("renewal", "sign-in needs renewal"),
            ("unknown", "sign-in refresh unconfirmed"),
            ("offline", "sign-in temporarily unavailable"),
            ("signed_in", "A S T R A"),
        ] {
            let home = tempfile::tempdir().unwrap();
            let output = Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "cli::session::session_runtime::tests::banner_pty_child",
                    "--nocapture",
                ])
                .env("ASTRA_TEST_BANNER_CHILD", "1")
                .env("ASTRA_TEST_BANNER_AUTH", auth)
                .env("ASTRA_CLI_CREDENTIALS_DIR", home.path())
                .env("HOME", home.path())
                .env("NO_COLOR", "1")
                .output()
                .unwrap();
            assert!(output.status.success(), "{output:?}");
            let visible = String::from_utf8_lossy(&output.stderr);
            assert!(visible.contains(expected), "{auth}: {visible}");
            assert!(!visible.contains("not logged in"), "{auth}: {visible}");
            for obsolete in ["Welcome", "Tips", "Status", "skills", "deepseek"] {
                assert!(!visible.contains(obsolete), "{auth}: {visible}");
            }
            if matches!(auth, "unknown" | "offline") {
                assert!(!visible.contains("/login"), "{auth}: {visible}");
            }
            if auth == "signed_in" {
                assert!(!visible.contains("logged in"), "{visible}");
            }
        }
    }

    #[cfg(unix)]
    #[test]
    fn banner_renders_compact_static_layout_in_real_terminal() {
        use nix::pty::{Winsize, openpty};
        use std::fs::File;
        use std::io::Read;
        use std::process::{Command, Stdio};

        for width in [40, 80, 180] {
            let home = tempfile::tempdir().unwrap();
            let pty = openpty(
                Some(&Winsize {
                    ws_row: 80,
                    ws_col: width,
                    ws_xpixel: 0,
                    ws_ypixel: 0,
                }),
                None,
            )
            .unwrap();
            let mut master = File::from(pty.master);
            let slave = File::from(pty.slave);
            let slave_fd = std::os::unix::io::AsRawFd::as_raw_fd(&slave);
            let mut command = Command::new(std::env::current_exe().unwrap());
            command
                .args([
                    "--exact",
                    "cli::session::session_runtime::tests::banner_pty_child",
                    "--nocapture",
                ])
                .env("ASTRA_TEST_BANNER_CHILD", "1")
                .env("HOME", home.path())
                .env("ASTRA_CLI_CREDENTIALS_DIR", home.path())
                .env("TERM", "xterm-256color")
                .env_remove("ASTRA_ACCESS_TOKEN")
                .env_remove("ASTRA_TEST_BANNER_AUTH")
                .env_remove("CI")
                .env_remove("NO_COLOR");
            // crossterm queries `/dev/tty`; make that the test PTY rather than
            // the developer terminal inherited from the nextest process.
            unsafe {
                std::os::unix::process::CommandExt::pre_exec(&mut command, move || {
                    if libc::setsid() == -1 {
                        return Err(std::io::Error::last_os_error());
                    }
                    if libc::ioctl(slave_fd, libc::TIOCSCTTY as _, 0) == -1 {
                        return Err(std::io::Error::last_os_error());
                    }
                    Ok(())
                })
            };
            let mut child = command
                .stdin(Stdio::from(slave.try_clone().unwrap()))
                .stdout(Stdio::from(slave.try_clone().unwrap()))
                .stderr(Stdio::from(slave))
                .spawn()
                .unwrap();
            // Close the parent's slave descriptors so master EOF observes child exit.
            drop(command);
            let reader = std::thread::spawn(move || {
                let mut output = Vec::new();
                let _ = master.read_to_end(&mut output); // PTY EOF can be EIO.
                output
            });
            assert!(child.wait().unwrap().success());
            let bytes = reader.join().unwrap();
            let raw = String::from_utf8_lossy(&bytes);
            let has_cursor_up = raw.split("\x1b[").any(|sequence| {
                let digits = sequence
                    .chars()
                    .take_while(|character| character.is_ascii_digit())
                    .count();
                digits > 0 && sequence.chars().nth(digits) == Some('A')
            });
            assert!(!has_cursor_up, "width {width}: banner animated");

            let mut screen = vt100::Parser::new(80, width, 0);
            screen.process(&bytes);
            let rendered = screen.screen().contents();
            assert_eq!(
                rendered.matches("A S T R A").count(),
                1,
                "width {width}: {rendered}"
            );
            assert!(rendered.contains("not logged in"), "{rendered}");
            assert!(rendered.contains("/login"), "{rendered}");
            for obsolete in [
                "▟██▙",
                "╭",
                "╰",
                "Welcome",
                "Tips",
                "Status",
                "skills",
                "deepseek",
                "Ctrl+K",
                "Alt+Enter",
                "/model",
            ] {
                assert!(
                    !rendered.contains(obsolete),
                    "width {width}: obsolete {obsolete}: {rendered}"
                );
            }
        }
    }

    #[test]
    fn banner_permission_rows_are_compact_and_preserve_safety_limits() {
        use crate::cli::permission_manager::PermissionMode;

        assert_eq!(
            super::banner_permission_status(PermissionMode::Bypass),
            Some((
                "BYPASS",
                "Approval prompts off · safety & policy limits enforced"
            ))
        );
        assert_eq!(
            super::banner_permission_status(PermissionMode::Auto),
            Some(("AUTO", "Routine approvals off · sensitive gates remain"))
        );
        for mode in [
            PermissionMode::Plan,
            PermissionMode::AcceptEdits,
            PermissionMode::Prompt,
            PermissionMode::Deny,
        ] {
            assert_eq!(super::banner_permission_status(mode), None);
        }
    }

    #[test]
    fn banner_detail_wrapping_preserves_words_within_the_detail_column() {
        use crate::cli::terminal_region::visible_char_width;

        let detail = "Approval prompts off · safety & policy limits enforced";
        let lines = super::banner_wrap_detail(detail, 28);
        assert!(lines.len() > 1, "{lines:?}");
        assert_eq!(lines.join(" "), detail);
        for line in lines {
            assert!(visible_char_width(&line) <= 28, "{line:?}");
        }
        assert_eq!(super::banner_wrap_detail(detail, 68), [detail]);
    }

    #[test]
    fn banner_clipping_bounds_long_profiles_and_unicode_in_terminal_cells() {
        use super::banner_clip;
        use crate::cli::terminal_region::visible_char_width;
        for text in [
            "moi-".repeat(40),
            "模型👩‍💻e\u{301}".repeat(20),
            "foo\n\x1bbar".to_owned(),
        ] {
            for width in 0..120 {
                let clipped = banner_clip(&text, width);
                assert!(visible_char_width(&clipped) <= width);
                assert!(!clipped.chars().any(char::is_control));
            }
        }
        assert_eq!(banner_clip("MOI", 3), "MOI");
        assert_eq!(banner_clip("hello", 1), "…");
    }

    use super::{
        ACCESS_TOKEN_REFRESH_SKEW_SECS, BannerTextStyle, RestoredSessionState, ServerDefaultModel,
        SilentRefreshError, access_token_needs_refresh, create_pipeline_modules,
        create_pipeline_modules_quiet, current_access_token, current_git_root,
        default_model_selection_from_access, ensure_state_default_model,
        fetch_server_model_catalog, fresh_access_token, git_root_from, initialize_session_state,
        load_server_model_access, model_default_invalid_reason_message,
        model_selection_for_name_from_catalog, pending_recovery_status_line,
        resolve_server_default_model, resolve_server_model_selection, restore_history_from_journal,
        restore_session_state_from_journal, restored_journal_state,
        should_keep_credentials_on_refresh_error, style_banner_text,
    };
    use crate::cli::cli_config::cli_utils::{
        CredentialsFile, Profile, load_credentials, save_credentials,
    };
    use crate::cli::session::session_state::SessionState;
    use crate::tests::isolate_credentials;
    use astra_services::{
        ModelAccessKind, ModelAccessProjectionResponse, ModelDefaultInvalidReason,
        ModelDefaultResolution, ModelDefaultScope, ModelDefaultSource, ModelExecutionPlacement,
        ModelListCursor, ModelListItemResponse, session_journal,
    };
    use tempfile::tempdir;
    use wiremock::matchers::{method, path, query_param, query_param_is_missing};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    struct EnvGuard {
        key: &'static str,
        old: Option<String>,
    }

    impl EnvGuard {
        fn set(key: &'static str, value: &str) -> Self {
            let old = std::env::var(key).ok();
            unsafe {
                std::env::set_var(key, value);
            }
            Self { key, old }
        }
    }

    impl Drop for EnvGuard {
        fn drop(&mut self) {
            match &self.old {
                Some(value) => unsafe {
                    std::env::set_var(self.key, value);
                },
                None => unsafe {
                    std::env::remove_var(self.key);
                },
            }
        }
    }

    fn jwt_with_exp(exp: i64) -> String {
        use base64::Engine;

        let header = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(br#"{"alg":"none","typ":"JWT"}"#);
        let payload =
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(format!(r#"{{"exp":{exp}}}"#));
        format!("{header}.{payload}.sig")
    }

    fn catalog_entry(
        offering_id: &str,
        name: &str,
        is_active: bool,
        context_window: i32,
    ) -> ModelListItemResponse {
        ModelListItemResponse {
            supported_reasoning_efforts: None,
            thinking_protocol: None,
            supports_image_input: false,
            offering_id: offering_id.to_string(),
            access_id: "self-hosted".to_string(),
            access_kind: ModelAccessKind::SelfHosted,
            access_label: "Self-hosted".to_string(),
            execution_placement: ModelExecutionPlacement::Server,
            name: name.to_string(),
            provider: "openai".to_string(),
            description: None,
            is_active,
            context_window,
            max_completion_tokens: None,
            architecture: None,
            thinking_capability: None,
            pricing: None,
        }
    }

    #[test]
    fn catalog_lookup_preserves_offering_and_model_facts() {
        let mut entry = catalog_entry("offer-coding", "Coding Model", true, 128000);
        entry.thinking_capability = Some(astra_services::models::ThinkingCapability::Both);
        let models = vec![entry];
        let entry = super::find_model_entry_by_name(&models, "offer-coding").unwrap();
        assert_eq!(entry.offering_id, "offer-coding");
        assert_eq!(super::model_list_entry_name(entry), Some("Coding Model"));
        assert_eq!(
            entry.thinking_capability.map(|value| value.as_str()),
            Some("both")
        );
        assert!(super::model_list_entry_is_active(entry));
        assert!(super::find_model_entry_by_name(&models, "coding model").is_some());
        assert!(super::find_model_entry_by_name(&models, "missing").is_none());
    }

    fn access_projection(
        offerings: Vec<ModelListItemResponse>,
        default_offering_id: Option<&str>,
    ) -> ModelAccessProjectionResponse {
        let default_resolution = match default_offering_id {
            Some(offering_id) => ModelDefaultResolution::Selected {
                offering_id: offering_id.to_string(),
                source: ModelDefaultSource::Astra,
                scope: ModelDefaultScope::EffectiveCatalog,
            },
            None => ModelDefaultResolution::Missing,
        };
        let total = offerings.len() as u32;
        ModelAccessProjectionResponse {
            accesses: Vec::new(),
            offerings,
            default_offering_id: default_offering_id.map(str::to_string),
            default_resolution: Some(default_resolution),
            next_cursor: None,
            limit: 50,
            total,
            catalog_revision: "sha256:test-catalog".to_string(),
            observed_at: "2026-07-20T00:00:00Z".to_string(),
        }
    }

    fn catalog_page(items: Vec<ModelListItemResponse>) -> serde_json::Value {
        let total = items.len();
        serde_json::json!({
            "items": items,
            "next_cursor": null,
            "limit": 50,
            "total": total,
            "catalog_revision": "sha256:test-catalog"
        })
    }

    #[serial_test::serial]
    #[tokio::test(flavor = "current_thread")]
    async fn create_pipeline_modules_current_thread_awaits_remote_catalog() {
        let _credentials = isolate_credentials();
        let _token = EnvGuard::set("ASTRA_ACCESS_TOKEN", "pipeline-test-token");
        let mock = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/skills"))
            .and(query_param("limit", "500"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "skills": [],
                "limit": 500,
                "total": 0,
                "next_cursor": null
            })))
            .expect(1)
            .mount(&mock)
            .await;

        let api = astra_thin_client::ThinClient::new(&mock.uri(), None).unwrap();
        let _modules = create_pipeline_modules(&api, None).await;
        assert_eq!(mock.received_requests().await.unwrap().len(), 1);
    }

    #[serial_test::serial]
    #[tokio::test(start_paused = true)]
    async fn one_shot_pipeline_does_not_wait_for_a_catalog_it_cannot_read() {
        let _home = crate::tests::HomeGuard::temp();
        let _credentials = isolate_credentials();
        let _token = crate::test_utils::ProcessEnvGuard::remove("ASTRA_ACCESS_TOKEN");
        let api = astra_thin_client::ThinClient::new("http://127.0.0.1:9", None).unwrap();

        let started = tokio::time::Instant::now();
        let _modules = create_pipeline_modules_quiet(&api, None).await;

        let waited = started.elapsed();
        assert!(
            waited < std::time::Duration::from_secs(1),
            "signed out, so retrying the remote catalog cannot succeed: {waited:?}"
        );
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn one_shot_pipeline_refreshes_an_expired_token_before_reading_the_catalog() {
        let _home = crate::tests::HomeGuard::temp();
        let _credentials = isolate_credentials();
        let _token = crate::test_utils::ProcessEnvGuard::remove("ASTRA_ACCESS_TOKEN");
        let mut credentials = CredentialsFile::default();
        credentials.profiles.insert(
            "default".to_string(),
            Profile {
                account_id: Some("user-id-1".to_string()),
                access_token: Some(jwt_with_exp(1)),
                refresh_token: Some("old-refresh".to_string()),
                ..Profile::default()
            },
        );
        save_credentials(&credentials).unwrap();
        let mock = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/auth/refresh"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "user_id": "user-id-1",
                "access_token": "fresh-access",
                "refresh_token": "fresh-refresh"
            })))
            .expect(1)
            .mount(&mock)
            .await;
        Mock::given(method("GET"))
            .and(path("/skills"))
            .and(wiremock::matchers::header(
                "authorization",
                "Bearer fresh-access",
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "skills": [],
                "limit": 500,
                "total": 0,
                "next_cursor": null
            })))
            .expect(1)
            .mount(&mock)
            .await;

        let api = astra_thin_client::ThinClient::new(&mock.uri(), None).unwrap();
        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            create_pipeline_modules_quiet(&api, None),
        )
        .await
        .expect("the catalog must be read with a usable token on the first attempt");
    }

    #[tokio::test]
    async fn model_catalog_fetch_distinguishes_json_syntax_from_unsupported_schema() {
        for (body, expected_reason) in [
            ("not-json", "model_catalog_json_invalid"),
            (r#"{"models":[]}"#, "model_catalog_schema_mismatch"),
            ("[]", "model_catalog_schema_mismatch"),
        ] {
            let mock = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/models"))
                .respond_with(ResponseTemplate::new(200).set_body_string(body))
                .mount(&mock)
                .await;
            let api = astra_thin_client::ThinClient::new(&mock.uri(), None).unwrap();

            let error = fetch_server_model_catalog(
                &api,
                Some("token"),
                astra_core::model_wire::purpose::ModelCatalogPurpose::Chat,
            )
            .await
            .expect_err("obsolete or malformed catalog shapes must fail at the shared boundary");
            let classified = error.into_classified();
            assert_eq!(classified.kind, astra_core::ErrorKind::ContractViolation);
            let details: serde_json::Value =
                serde_json::from_str(classified.details_json.as_deref().unwrap()).unwrap();
            assert_eq!(details["reason"], expected_reason);
            if expected_reason == "model_catalog_schema_mismatch" {
                assert!(classified.message.contains("astra update"));
                assert!(!classified.message.contains("not valid JSON"));
            }
        }
    }

    #[tokio::test]
    async fn model_access_decode_errors_preserve_safe_machine_classification() {
        for (body, expected_reason) in [
            ("{", "model_catalog_json_invalid"),
            (
                r#"{"private":"synthetic-response-must-not-be-displayed"}"#,
                "model_catalog_schema_mismatch",
            ),
        ] {
            let mock = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/model-access"))
                .respond_with(ResponseTemplate::new(200).set_body_string(body))
                .mount(&mock)
                .await;
            let api = astra_thin_client::ThinClient::new(&mock.uri(), None).unwrap();
            let error = super::load_server_model_access(&api, "token")
                .await
                .expect_err("malformed or unsupported projections cannot select a model");
            assert_eq!(error.kind, astra_core::ErrorKind::ContractViolation);
            let details: serde_json::Value =
                serde_json::from_str(error.details_json.as_deref().unwrap()).unwrap();
            assert_eq!(details["reason"], expected_reason);
            assert!(
                !error
                    .message
                    .contains("synthetic-response-must-not-be-displayed")
            );
        }
    }

    #[test]
    fn default_model_selection_uses_server_projection_not_catalog_order() {
        let projection = access_projection(
            vec![
                catalog_entry(
                    "offer-flash",
                    "  deepseek-v4-flash-anthropic  ",
                    true,
                    128_000,
                ),
                catalog_entry("offer-pro", "deepseek-v4-pro-official", true, 128_000),
            ],
            Some("offer-pro"),
        );

        let selection = default_model_selection_from_access(&projection)
            .expect("valid projection")
            .expect("default Offering");
        assert_eq!(selection.name, "deepseek-v4-pro-official");
        assert_eq!(selection.offering_id, "offer-pro");
    }

    #[test]
    fn default_model_selection_carries_configured_context_window() {
        let projection = access_projection(
            vec![catalog_entry(
                "offer-claude",
                "claude-sonnet-4",
                true,
                200_000,
            )],
            Some("offer-claude"),
        );

        let selection = default_model_selection_from_access(&projection)
            .expect("valid projection")
            .expect("default model selection");
        assert_eq!(selection.name, "claude-sonnet-4");
        assert_eq!(selection.offering_id, "offer-claude");
        assert_eq!(selection.context_window, Some(200_000));
    }

    #[test]
    fn named_selection_uses_active_model_entry() {
        let catalog = vec![
            catalog_entry("offer-inactive", "custom-model", false, 8_000),
            catalog_entry("offer-active", "custom-model", true, 500_000),
        ];

        let selection = model_selection_for_name_from_catalog(&catalog, "CUSTOM-MODEL")
            .expect("active Offering");
        assert_eq!(selection.offering_id, "offer-active");
        assert_eq!(selection.context_window, Some(500_000));
    }

    #[test]
    fn named_selection_strips_thinking_suffix_for_registry_match() {
        let catalog = vec![catalog_entry(
            "offer-deepseek-pro",
            "deepseek-v4-pro-official",
            true,
            1_000_000,
        )];

        let selection = model_selection_for_name_from_catalog(
            &catalog,
            "deepseek-v4-pro-official(thinking:high)",
        )
        .expect("active Offering");
        assert_eq!(selection.offering_id, "offer-deepseek-pro");
        assert_eq!(selection.context_window, Some(1_000_000));
    }

    #[cfg(unix)]
    fn device_entry(id: &str, name: &str, active: bool) -> ModelListItemResponse {
        let mut row = catalog_entry(id, name, active, 8192);
        row.access_kind = ModelAccessKind::ThisDevice;
        row.execution_placement = ModelExecutionPlacement::Edge;
        row
    }

    #[cfg(unix)]
    #[serial_test::serial]
    #[tokio::test]
    async fn device_catalog_waits_for_delayed_publication_and_accepts_aliases() {
        use crate::cli::cli_config::cli_utils::{self, CredentialsFile, Profile, save_credentials};
        let _credentials = crate::tests::isolate_credentials();
        let _identity =
            cli_utils::install_cli_profile_identity_for_test("default", Some("owner")).unwrap();
        let mut credentials = CredentialsFile::default();
        credentials.profiles.insert(
            "default".into(),
            Profile {
                account_id: Some("owner".into()),
                access_token: Some("synthetic-token".into()),
                ..Default::default()
            },
        );
        save_credentials(&credentials).unwrap();
        let mock = MockServer::start().await;
        let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let seen = calls.clone();
        let delay_final_observation = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
        let delayed = delay_final_observation.clone();
        let published = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let publication = published.clone();
        let id = format!("runner-{}", "d".repeat(48));
        let published_id = id.clone();
        Mock::given(method("GET"))
            .and(path("/models"))
            .respond_with(move |_: &wiremock::Request| {
                seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let active = publication.load(std::sync::atomic::Ordering::SeqCst);
                let mut offline = device_entry("runner-offline", "offline", false);
                offline.description = Some("Reconnect the chosen device".into());
                let response = ResponseTemplate::new(200).set_body_json(catalog_page(vec![
                    device_entry(&published_id, "my-chatgpt", active),
                    catalog_entry("org", "org", true, 8192),
                    offline,
                ]));
                if active && delayed.load(std::sync::atomic::Ordering::SeqCst) {
                    response.set_delay(std::time::Duration::from_secs(6))
                } else {
                    response
                }
            })
            .mount(&mock)
            .await;
        let api = astra_thin_client::ThinClient::new(&mock.uri(), None).unwrap();
        let owner = cli_utils::cli_owner_auth_snapshot();
        use crate::cli::turn::turn_entry::ensure_default_turn_model;
        let mut state = SessionState {
            model: Some("org".into()),
            ..Default::default()
        };
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            ensure_default_turn_model(&mut state, &api, "synthetic-token", Some(&owner)),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(state.model.as_ref().unwrap().offering_id(), Some("org"));
        state.model = Some(id.clone().into());
        // Advance the gaps after both HTTP requests are observed. Keep time
        // running during real socket I/O and the final catalog observation.
        let drive = async {
            for (expected, step) in [(4, 1000), (6, 3000), (8, 6000), (10, 7000)] {
                tokio::time::timeout(std::time::Duration::from_secs(3), async {
                    while calls.load(std::sync::atomic::Ordering::SeqCst) < expected {
                        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                    }
                })
                .await
                .expect("both catalog readers reached the observation");
                tokio::time::pause();
                tokio::time::advance(std::time::Duration::from_millis(step)).await;
                tokio::time::resume();
            }
            published.store(true, std::sync::atomic::Ordering::SeqCst);
        };
        let (restored, inactive, ()) = tokio::join!(
            ensure_default_turn_model(&mut state, &api, "synthetic-token", Some(&owner)),
            super::wait_for_device_catalog(&api, &owner, "runner-offline"),
            drive
        );
        restored.unwrap();
        assert_eq!(
            state.model.as_ref().unwrap().offering_id(),
            Some(id.as_str())
        );
        assert_eq!(inactive.unwrap_err(), "Reconnect the chosen device");
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 12);
        // The final HTTP responses above exercise the readiness deadline. The
        // subsequent lookup only verifies selection of the published alias.
        delay_final_observation.store(false, std::sync::atomic::Ordering::SeqCst);
        super::wait_for_device_catalog(&api, &owner, "my-chatgpt(thinking:high)")
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn exact_device_selection_loads_an_offering_outside_the_display_window() {
        use wiremock::{
            Mock, MockServer, ResponseTemplate,
            matchers::{method, path},
        };
        let mock = MockServer::start().await;
        let id = format!("runner-{}", "a".repeat(48));
        Mock::given(method("GET"))
            .and(path("/models"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(catalog_page(vec![catalog_entry("org", "org", true, 8192)])),
            )
            .expect(1)
            .mount(&mock)
            .await;
        let mut device = catalog_entry(&id, "my-chatgpt", true, 8192);
        device.access_kind = ModelAccessKind::ThisDevice;
        device.execution_placement = ModelExecutionPlacement::Edge;
        Mock::given(method("GET"))
            .and(path(format!("/model-access/device-offerings/{id}")))
            .respond_with(ResponseTemplate::new(200).set_body_json(device))
            .expect(1)
            .mount(&mock)
            .await;
        let api = astra_thin_client::ThinClient::new(&mock.uri(), None).unwrap();
        let selected = super::resolve_server_model_selection(
            &api,
            "synthetic",
            &id,
            astra_core::model_wire::purpose::ModelCatalogPurpose::Chat,
        )
        .await
        .unwrap();
        assert_eq!(selected.offering_id, id);
    }

    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn device_catalog_accepts_late_publication_with_a_delayed_response() {
        use tokio::time::{Duration, Instant, sleep};

        for latency in [
            Duration::from_millis(300),
            Duration::from_secs(6),
            astra_thin_client::MODEL_CATALOG_REQUEST_TIMEOUT - Duration::from_secs(1),
        ] {
            let started = Instant::now();
            let mut reads = 0;
            let catalog = super::poll_device_catalog("runner-device", || {
                reads += 1;
                // The server observes publication when it receives the request.
                let active = started.elapsed() >= Duration::from_secs(17);
                async move {
                    sleep(latency).await;
                    Ok(vec![device_entry("runner-device", "device", active)])
                }
            })
            .await
            .expect("the final catalog response should reach the caller");
            assert_eq!(catalog[0].offering_id, "runner-device");
            assert!(reads <= 5);
            assert!(started.elapsed() >= Duration::from_secs(20) + latency);
            assert!(
                started.elapsed()
                    <= Duration::from_secs(20) + astra_thin_client::MODEL_CATALOG_REQUEST_TIMEOUT
            );
        }
    }

    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn device_catalog_bounds_a_stalled_response_and_does_not_select_an_organization_alias() {
        use tokio::time::{Duration, Instant};
        let started = Instant::now();
        let mut reads = 0;
        let error = super::poll_device_catalog("shared-name", || {
            reads += 1;
            let final_read = reads == 5;
            async move {
                if final_read {
                    std::future::pending::<()>().await;
                }
                Ok(vec![catalog_entry("org", "shared-name", true, 8192)])
            }
        })
        .await
        .unwrap_err();
        assert!(error.contains("unavailable"));
        assert_eq!(reads, 5);
        assert_eq!(
            started.elapsed(),
            Duration::from_secs(20) + astra_thin_client::MODEL_CATALOG_REQUEST_TIMEOUT
        );
    }

    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn device_catalog_bounds_reads_for_offline_and_policy_denied_models() {
        for offline in [true, false] {
            let mut reads = 0;
            let error = super::poll_device_catalog("runner-device", || {
                reads += 1;
                async move {
                    if offline {
                        let mut entry = device_entry("runner-device", "my-chatgpt", false);
                        entry.description = Some("Runner offline".into());
                        Ok(vec![entry])
                    } else {
                        // MOI policy denial hides the Offering from inventory.
                        Ok(vec![catalog_entry("org", "org-model", true, 8192)])
                    }
                }
            })
            .await
            .unwrap_err();
            assert_eq!(reads, 5);
            if offline {
                assert_eq!(error, "Runner offline");
            } else {
                assert!(error.contains("workspace model-source policy"));
            }
        }
    }

    #[tokio::test]
    async fn server_model_resolution_preserves_offering_identity_and_optional_context() {
        let mock = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/models"))
            .respond_with(ResponseTemplate::new(200).set_body_json(catalog_page(vec![
                catalog_entry("offer-small", "small-model", true, 8_192),
                catalog_entry(
                    "offer-deepseek",
                    "deepseek-v4-pro-official",
                    true,
                    1_000_000,
                ),
            ])))
            .mount(&mock)
            .await;
        let api = astra_thin_client::ThinClient::new(&mock.uri(), None).unwrap();

        let small = resolve_server_model_selection(
            &api,
            "token",
            "small-model",
            astra_core::model_wire::purpose::ModelCatalogPurpose::Chat,
        )
        .await
        .expect("active Offering without optional context metadata");
        assert_eq!(small.offering_id, "offer-small");
        assert_eq!(small.context_window, Some(8_192));

        let deepseek = resolve_server_model_selection(
            &api,
            "token",
            "deepseek-v4-pro-official(thinking:high)",
            astra_core::model_wire::purpose::ModelCatalogPurpose::Chat,
        )
        .await
        .expect("active Offering selected through thinking suffix");
        assert_eq!(deepseek.offering_id, "offer-deepseek");
        assert_eq!(deepseek.context_window, Some(1_000_000));
    }

    #[tokio::test]
    async fn server_model_resolution_rejects_model_missing_from_authoritative_catalog() {
        let mock = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/models"))
            .respond_with(ResponseTemplate::new(200).set_body_json(catalog_page(vec![
                catalog_entry("offer-listed", "listed-model", true, 8_192),
            ])))
            .mount(&mock)
            .await;
        let api = astra_thin_client::ThinClient::new(&mock.uri(), None).expect("client");
        let error = resolve_server_model_selection(
            &api,
            "token",
            "overflow-model(thinking:high)",
            astra_core::model_wire::purpose::ModelCatalogPurpose::Chat,
        )
        .await
        .expect_err("a missing Offering must fail closed");
        assert!(
            error.to_string().contains("authoritative catalog"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn server_model_resolution_drains_catalog_before_admission() {
        let mock = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/models"))
            .and(query_param_is_missing("after_provider"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "items": [catalog_entry("offer-first", "first-model", true, 8_192)],
                "next_cursor": {
                    "provider": "openai",
                    "model_name": "first-model",
                    "model_id": "offer-first"
                },
                "limit": 200,
                "total": 2,
                "catalog_revision": "sha256:drain"
            })))
            .mount(&mock)
            .await;
        Mock::given(method("GET"))
            .and(path("/models"))
            .and(query_param("after_provider", "openai"))
            .and(query_param("after_name", "first-model"))
            .and(query_param("after_offering_id", "offer-first"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "items": [catalog_entry("offer-second", "second-model", true, 16_384)],
                "next_cursor": null,
                "limit": 200,
                "total": 2,
                "catalog_revision": "sha256:drain"
            })))
            .mount(&mock)
            .await;

        let api = astra_thin_client::ThinClient::new(&mock.uri(), None).expect("client");
        let selection = resolve_server_model_selection(
            &api,
            "token",
            "second-model",
            astra_core::model_wire::purpose::ModelCatalogPurpose::Chat,
        )
        .await
        .expect("second-page Offering should resolve");
        assert_eq!(selection.offering_id, "offer-second");
    }

    #[tokio::test]
    async fn server_default_resolution_accepts_slow_model_access_default() {
        let mock = MockServer::start().await;
        let projection = access_projection(
            vec![
                catalog_entry("offer-alpha", "alpha-model", true, 8_192),
                catalog_entry("offer-beta", "beta-model", true, 128_000),
            ],
            Some("offer-beta"),
        );
        Mock::given(method("GET"))
            .and(path("/model-access"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(projection)
                    .set_delay(std::time::Duration::from_secs(4)),
            )
            .expect(1)
            .mount(&mock)
            .await;
        let api = astra_thin_client::ThinClient::new(&mock.uri(), None).unwrap();

        let mut state = SessionState::default();
        let resolved = ensure_state_default_model(&api, "token", &mut state)
            .await
            .expect("a healthy catalog may take longer than the old three-second timeout");

        assert_eq!(resolved, Some("beta-model".to_string()));
        assert_eq!(state.model.as_deref(), Some("beta-model"));
        assert_eq!(state.context_budget.model_limit, 128_000);
        assert_eq!(
            state.cli_context.requested_model_policy, None,
            "resolving a default must not create explicit user intent"
        );
    }

    #[tokio::test]
    async fn model_access_rejects_cursor_without_pagination_progress() {
        let mock = MockServer::start().await;
        let mut projection = access_projection(Vec::new(), None);
        projection.total = 1;
        projection.next_cursor = Some(ModelListCursor {
            provider: "openai".to_string(),
            model_name: "missing".to_string(),
            model_id: "offer-missing".to_string(),
        });
        Mock::given(method("GET"))
            .and(path("/model-access"))
            .respond_with(ResponseTemplate::new(200).set_body_json(projection))
            .mount(&mock)
            .await;
        let api = astra_thin_client::ThinClient::new(&mock.uri(), None).expect("client");

        let error = load_server_model_access(&api, "token")
            .await
            .expect_err("a continuation cursor must accompany progress");

        assert_eq!(error.kind, astra_core::ErrorKind::ContractViolation);
        assert!(
            error.message.contains("cursor without offerings"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn saved_picker_offering_preserves_identity_with_duplicate_names() {
        use astra_turn_types::{ModelSelector, RequestedModelPolicy};
        let mock = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/models"))
            .respond_with(ResponseTemplate::new(200).set_body_json(catalog_page(vec![
                catalog_entry("first", "shared", true, 32_000),
                catalog_entry("second", "shared", true, 96_000),
                catalog_entry("unrelated", "removed-id", true, 32_000),
            ])))
            .mount(&mock)
            .await;
        let api = astra_thin_client::ThinClient::new(&mock.uri(), None).unwrap();
        let requested = |id: &str| {
            let mut state = SessionState {
                model: Some("shared(thinking:high)".into()),
                ..Default::default()
            };
            state.cli_context.requested_model_policy = Some(RequestedModelPolicy::Fixed {
                selector: ModelSelector::OfferingId {
                    offering_id: id.to_owned(),
                },
            });
            state
        };
        let mut state = requested("second");
        let name = ensure_state_default_model(&api, "token", &mut state)
            .await
            .unwrap();
        assert_eq!(name.as_deref(), Some("shared(thinking:high)"));
        assert_eq!(state.model.as_ref().unwrap().offering_id(), Some("second"));
        assert_eq!(state.context_budget.model_limit, 96_000);
        assert!(
            ensure_state_default_model(&api, "token", &mut requested("removed-id"))
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn ensure_state_default_model_updates_budget_for_explicit_model() {
        let mock = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/models"))
            .respond_with(ResponseTemplate::new(200).set_body_json(catalog_page(vec![
                catalog_entry(
                    "offer-deepseek",
                    "deepseek-v4-pro-official",
                    true,
                    1_000_000,
                ),
            ])))
            .mount(&mock)
            .await;
        let api = astra_thin_client::ThinClient::new(&mock.uri(), None).unwrap();
        let mut state = SessionState {
            model: Some(("deepseek-v4-pro-official(thinking:high)".to_string()).into()),
            ..SessionState::default()
        };

        let selected = ensure_state_default_model(&api, "token", &mut state)
            .await
            .expect("explicit model resolution");

        assert_eq!(
            selected.as_deref(),
            Some("deepseek-v4-pro-official(thinking:high)"),
            "explicit model selection should be preserved"
        );
        assert_eq!(state.model.as_deref(), selected.as_deref());
        assert_eq!(
            state.model.as_ref().and_then(|model| model.offering_id()),
            Some("offer-deepseek")
        );
        assert_eq!(
            state.context_budget.model_limit, 1_000_000,
            "state diagnostics must reflect the server model context_window, not the client default"
        );
        assert_eq!(
            state.cli_context.requested_model_policy, None,
            "an already populated model is not proof of an explicit user choice"
        );
    }

    #[tokio::test]
    async fn selected_offering_and_reasoning_are_preserved_without_catalog_io() {
        let mock = MockServer::start().await;
        let api = astra_thin_client::ThinClient::new(&mock.uri(), None).unwrap();
        let mut state = SessionState {
            model: Some(super::super::session_state::SessionModelChoice::Selected(
                super::ServerModelSelection {
                    name: "same-name(thinking:high)".into(),
                    offering_id: "chosen-offering".into(),
                    context_window: Some(64_000),
                    pricing: None,
                },
            )),
            ..SessionState::default()
        };
        assert_eq!(
            ensure_state_default_model(&api, "token", &mut state)
                .await
                .unwrap()
                .as_deref(),
            Some("same-name(thinking:high)")
        );
        assert_eq!(
            state.model.as_ref().and_then(|model| model.offering_id()),
            Some("chosen-offering")
        );
        assert_eq!(state.context_budget.model_limit, 64_000);
        assert!(mock.received_requests().await.unwrap().is_empty());
    }

    #[test]
    fn default_model_selection_rejects_inconsistent_projection() {
        let missing_default = access_projection(
            vec![catalog_entry("offer-active", "active-model", true, 8_192)],
            None,
        );
        assert_eq!(
            default_model_selection_from_access(&missing_default)
                .unwrap_err()
                .kind,
            astra_core::ErrorKind::ContractViolation
        );

        let unknown_default = access_projection(
            vec![catalog_entry("offer-active", "active-model", true, 8_192)],
            Some("offer-missing"),
        );
        assert_eq!(
            default_model_selection_from_access(&unknown_default)
                .unwrap_err()
                .kind,
            astra_core::ErrorKind::ContractViolation
        );

        let valid = access_projection(
            vec![catalog_entry("offer-active", "active-model", true, 8_192)],
            Some("offer-active"),
        );
        let mut omitted_resolution = valid.clone();
        omitted_resolution.default_resolution = None;
        let mut disagrees = valid.clone();
        disagrees.default_offering_id = Some("other-offering".into());
        let mut inactive = valid.clone();
        inactive.offerings[0].is_active = false;
        let mut missing_metadata = valid.clone();
        missing_metadata.offerings[0].name = " ".into();
        for projection in [omitted_resolution, disagrees, inactive, missing_metadata] {
            assert_eq!(
                default_model_selection_from_access(&projection)
                    .unwrap_err()
                    .kind,
                astra_core::ErrorKind::ContractViolation,
            );
        }
    }

    #[test]
    fn invalid_provider_default_message_is_human_readable_and_stable() {
        assert_eq!(
            model_default_invalid_reason_message(ModelDefaultInvalidReason::InvalidOfferingId),
            "its offering identity is invalid"
        );
        assert_eq!(
            model_default_invalid_reason_message(ModelDefaultInvalidReason::NotEffectiveOffering),
            "it is not part of the effective model catalog"
        );
    }

    #[tokio::test]
    async fn invalid_provider_default_keeps_manual_model_selection_available() {
        let mock = MockServer::start().await;
        let projection = ModelAccessProjectionResponse {
            accesses: Vec::new(),
            offerings: vec![catalog_entry("offer-valid", "valid-model", true, 8_192)],
            default_offering_id: None,
            default_resolution: Some(ModelDefaultResolution::Invalid {
                reason: ModelDefaultInvalidReason::NotEffectiveOffering,
            }),
            next_cursor: None,
            limit: 50,
            total: 1,
            catalog_revision: "sha256:invalid-provider-default".to_string(),
            observed_at: "2026-08-10T00:00:00Z".to_string(),
        };
        Mock::given(method("GET"))
            .and(path("/model-access"))
            .respond_with(ResponseTemplate::new(200).set_body_json(projection))
            .mount(&mock)
            .await;
        Mock::given(method("GET"))
            .and(path("/models"))
            .respond_with(ResponseTemplate::new(200).set_body_json(catalog_page(vec![
                catalog_entry("offer-valid", "valid-model", true, 8_192),
            ])))
            .mount(&mock)
            .await;
        let api = astra_thin_client::ThinClient::new(&mock.uri(), None).unwrap();

        assert!(
            matches!(
                resolve_server_default_model(&api, "token").await,
                ServerDefaultModel::Unavailable(astra_core::ClassifiedError {
                    kind: astra_core::ErrorKind::ContractViolation,
                    ..
                })
            ),
            "an invalid provider default must not silently fall back"
        );
        let manual = resolve_server_model_selection(
            &api,
            "token",
            "valid-model",
            astra_core::model_wire::purpose::ModelCatalogPurpose::Chat,
        )
        .await
        .expect("valid effective Offering remains selectable manually");
        assert_eq!(manual.offering_id, "offer-valid");
    }

    #[test]
    fn restore_history_empty_for_unknown_session() {
        let (_tmp, _g) = crate::tests::isolated_sessions_dir();
        let _credentials = isolate_credentials();
        let history = restore_history_from_journal("nonexistent-session-xyz-123").unwrap();
        assert!(history.is_empty());
    }

    #[serial_test::serial]
    #[test]
    fn restore_history_from_journal_roundtrip() {
        let (_tmp, _g) = crate::tests::isolated_sessions_dir();
        let _credentials = isolate_credentials();
        let sid = format!("test-restore-{}", uuid::Uuid::new_v4());
        let writer = session_journal::JournalWriter::new(&sid).unwrap();

        writer
            .append(&session_journal::JournalEvent::turn(
                Some(&sid),
                1,
                None,
                "what is Rust?",
                "Rust is a systems language.",
                0,
                10,
                5,
                100,
            ))
            .unwrap();
        writer
            .append(&session_journal::JournalEvent::turn(
                Some(&sid),
                2,
                None,
                "show me an example",
                "fn main() {}",
                0,
                8,
                4,
                80,
            ))
            .unwrap();

        let history = restore_history_from_journal(&sid).unwrap();
        assert_eq!(history.len(), 2);
        assert_eq!(history[0].0, "what is Rust?");
        assert_eq!(history[0].1, "Rust is a systems language.");
        assert_eq!(history[1].0, "show me an example");
    }

    #[test]
    fn restore_history_preserves_applied_user_intents_as_ordered_events() {
        let (_tmp, _g) = crate::tests::isolated_sessions_dir();
        let _credentials = isolate_credentials();
        let sid = format!("test-restore-deferred-{}", uuid::Uuid::new_v4());
        let writer = session_journal::JournalWriter::new(&sid).unwrap();

        writer
            .append(
                &session_journal::JournalEvent::turn(
                    Some(&sid),
                    1,
                    None,
                    "1",
                    "handled latest input",
                    0,
                    10,
                    5,
                    100,
                )
                .with_turn_inputs(
                    &[],
                    &[crate::test_utils::applied_guidance("intent-2", 2, "2")],
                ),
            )
            .unwrap();

        let history = restore_history_from_journal(&sid).unwrap();
        assert_eq!(history.len(), 2);
        assert_eq!(history[0], ("1".to_string(), String::new()));
        assert_eq!(
            history[1],
            ("2".to_string(), "handled latest input".to_string())
        );
    }

    #[test]
    fn restore_history_preserves_duplicate_deferred_user_events() {
        let (_tmp, _g) = crate::tests::isolated_sessions_dir();
        let _credentials = isolate_credentials();
        let sid = format!("test-restore-deferred-dup-{}", uuid::Uuid::new_v4());
        let writer = session_journal::JournalWriter::new(&sid).unwrap();

        writer
            .append(
                &session_journal::JournalEvent::turn(
                    Some(&sid),
                    1,
                    None,
                    "retry",
                    "handled retry",
                    0,
                    10,
                    5,
                    100,
                )
                .with_turn_inputs(
                    &[],
                    &[
                        crate::test_utils::applied_guidance("intent-retry-1", 2, "retry"),
                        crate::test_utils::applied_guidance("intent-retry-2", 3, "retry"),
                    ],
                ),
            )
            .unwrap();

        let history = restore_history_from_journal(&sid).unwrap();
        assert_eq!(history.len(), 3);
        assert_eq!(history[0], ("retry".to_string(), String::new()));
        assert_eq!(history[1], ("retry".to_string(), String::new()));
        assert_eq!(
            history[2],
            ("retry".to_string(), "handled retry".to_string())
        );
    }

    #[test]
    fn applied_user_intents_restore_by_event_index_and_ignore_malformed_entries() {
        let metadata = serde_json::json!({
            "user_intents": [
                {"content": "missing-a"},
                {
                    "intent_id": "intent-3",
                    "delivery": "guide_current_run",
                    "status": "applied",
                    "event_index": 3,
                    "content": "third"
                },
                {
                    "intent_id": "intent-2",
                    "delivery": "guide_current_run",
                    "status": "applied",
                    "event_index": 2,
                    "content": "second"
                }
            ]
        });

        let mut event =
            astra_services::session_journal::JournalEvent::turn(None, 1, None, "", "", 0, 0, 0, 0);
        event.metadata = Some(metadata);
        assert_eq!(
            event.user_inputs(),
            vec!["second".to_string(), "third".to_string()]
        );
    }

    #[test]
    fn restore_history_skips_non_turn_events() {
        let (_tmp, _g) = crate::tests::isolated_sessions_dir();
        let _credentials = isolate_credentials();
        let sid = format!("test-skip-{}", uuid::Uuid::new_v4());
        let writer = session_journal::JournalWriter::new(&sid).unwrap();

        writer
            .append(&session_journal::JournalEvent::session_start(
                Some(&sid),
                Some("gpt-4o"),
            ))
            .unwrap();
        writer
            .append(&session_journal::JournalEvent::config_change(
                Some(&sid),
                "model",
                "gpt-4o",
            ))
            .unwrap();
        writer
            .append(&session_journal::JournalEvent::turn(
                Some(&sid),
                1,
                None,
                "hello",
                "hi there",
                0,
                5,
                3,
                50,
            ))
            .unwrap();

        let history = restore_history_from_journal(&sid).unwrap();
        assert_eq!(history.len(), 1, "only Turn events should be included");
        assert_eq!(history[0].0, "hello");
    }

    #[test]
    fn restore_session_state_recovers_turn_tools_and_tokens() {
        let (_tmp, _g) = crate::tests::isolated_sessions_dir();
        let _credentials = isolate_credentials();
        let sid = format!("test-state-{}", uuid::Uuid::new_v4());
        let writer = session_journal::JournalWriter::new(&sid).unwrap();

        writer
            .append(
                &session_journal::JournalEvent::turn(
                    Some(&sid),
                    1,
                    None,
                    "memoria 最新的一个ci?",
                    "ok",
                    1,
                    120,
                    30,
                    100,
                )
                .with_tool_surface(
                    vec!["github".into()],
                    vec![],
                    vec!["github".into()],
                    30,
                ),
            )
            .unwrap();
        writer
            .append(
                &session_journal::JournalEvent::turn(
                    Some(&sid),
                    2,
                    None,
                    "pr呢？",
                    "ok",
                    1,
                    80,
                    20,
                    90,
                )
                .with_cache_tokens(80, 10)
                .with_tool_surface(
                    vec!["github".into()],
                    vec![],
                    vec!["github".into()],
                    35,
                ),
            )
            .unwrap();

        let restored = restore_session_state_from_journal(&sid).unwrap().session;
        assert_eq!(
            restored.turn, 2,
            "turn should reflect restored conversation length"
        );
        assert_eq!(restored.total_prompt_tokens, 200);
        assert_eq!(restored.total_completion_tokens, 50);
        assert_eq!(restored.total_cache_read_tokens, 80);
        assert_eq!(restored.total_cache_creation_tokens, 10);
        assert_eq!(restored.recent_tools, vec!["github".to_string()]);
        assert_eq!(restored.history.len(), 2);
    }

    #[test]
    fn restore_session_state_retains_terminal_facts_across_session_starts() {
        use session_journal::JournalEvent;

        let (_tmp, _guard) = crate::tests::isolated_sessions_dir();
        let _credentials = isolate_credentials();
        // A historical counter restart cannot make an already used turn free.
        for (ended, next_turn, expected_turn) in [(true, 1, 3), (false, 4, 4)] {
            let sid = format!("test-reopen-{}", uuid::Uuid::new_v4());
            let writer = session_journal::JournalWriter::new(&sid).unwrap();
            writer
                .append(&JournalEvent::session_start(Some(&sid), None))
                .unwrap();
            writer
                .append(&JournalEvent::turn(
                    Some(&sid),
                    3,
                    None,
                    "old question",
                    "old answer",
                    0,
                    500,
                    50,
                    10,
                ))
                .unwrap();
            if ended {
                writer
                    .append(&JournalEvent::session_end(Some(&sid), 3))
                    .unwrap();
            }
            writer
                .append(&JournalEvent::session_start(Some(&sid), None))
                .unwrap();
            writer
                .append(
                    &JournalEvent::turn(
                        Some(&sid),
                        next_turn,
                        None,
                        "latest question",
                        "latest answer",
                        0,
                        80,
                        20,
                        10,
                    )
                    .with_tool_surface(
                        vec!["github".into()],
                        vec![],
                        vec!["github".into()],
                        20,
                    ),
                )
                .unwrap();

            let restored = restored_journal_state(&sid).unwrap();
            assert_eq!(
                restored.session.history,
                vec![
                    ("old question".into(), "old answer".into()),
                    ("latest question".into(), "latest answer".into()),
                ]
            );
            assert_eq!(restored.session.turn, expected_turn);
            assert_eq!(restored.session.total_prompt_tokens, 580);
            assert_eq!(restored.session.total_completion_tokens, 70);
            assert_eq!(restored.session.recent_tools, vec!["github".to_string()]);
            assert_eq!(restored.last_turn_event.unwrap().turn, Some(next_turn));
        }
    }

    #[test]
    #[serial_test::serial]
    fn canonical_reopen_preserves_history_usage_and_failed_turn_allocation() {
        use astra_turn_core::active_conversation::ActiveConversation;
        use session_journal::{JournalEvent, JournalEventType};

        let sid = "canonical-reopen";
        let messages = vec![
            serde_json::json!({"role":"user", "content":"question"}),
            serde_json::json!({"role":"assistant", "content":"answer"}),
        ];
        let committed = ActiveConversation::empty("owner", sid)
            .unwrap()
            .prepare_commit(5, None, messages)
            .unwrap();
        let mut failed =
            JournalEvent::turn_error(Some(sid), 6, None, "retry", "request interrupted", 0);
        failed.tokens_in = Some(5);
        failed.tokens_out = Some(2);
        failed.tools_used = Some(vec!["shell".into()]);
        let mut events = vec![
            JournalEvent::session_start(Some(sid), None),
            JournalEvent::turn(Some(sid), 5, None, "question", "answer", 0, 10, 4, 0)
                .with_cache_tokens(7, 2)
                .with_conversation_commit(committed.commit),
            JournalEvent::session_end(Some(sid), 5),
            JournalEvent::session_start(Some(sid), None),
            failed.with_cache_tokens(3, 1),
            JournalEvent::session_end(Some(sid), 6),
            JournalEvent::session_start(Some(sid), None),
            JournalEvent::session_start(Some(sid), None),
        ];

        let restored = super::restored_journal_state_from_append_order_events(true, &events, true);
        let attached = super::restored_journal_state_from_append_order_events(true, &events, false);
        assert!(attached.session.history.is_empty());
        assert_eq!(attached.session.turn, restored.session.turn);
        assert_eq!(
            attached.session.total_prompt_tokens,
            restored.session.total_prompt_tokens
        );
        assert_eq!(
            attached.session.total_completion_tokens,
            restored.session.total_completion_tokens
        );
        assert_eq!(
            attached.session.total_cache_read_tokens,
            restored.session.total_cache_read_tokens
        );
        assert_eq!(
            attached.session.total_cache_creation_tokens,
            restored.session.total_cache_creation_tokens
        );
        assert_eq!(attached.session.recent_tools, restored.session.recent_tools);
        assert_eq!(attached.last_turn_event.as_ref().unwrap().turn, Some(6));
        assert!(restored.exists);
        assert_eq!(restored.session.turn, 6);
        assert_eq!(
            restored.session.history,
            vec![
                ("question".into(), "answer".into()),
                (
                    "retry".into(),
                    "[Previous turn failed: request interrupted]".into()
                ),
            ]
        );
        assert_eq!(restored.session.total_prompt_tokens, 15);
        assert_eq!(restored.session.total_completion_tokens, 6);
        assert_eq!(restored.session.total_cache_read_tokens, 10);
        assert_eq!(restored.session.total_cache_creation_tokens, 3);
        assert_eq!(restored.session.recent_tools, vec!["shell".to_string()]);
        let last = restored.last_turn_event.unwrap();
        assert_eq!(last.event_type, JournalEventType::TurnError);
        assert_eq!(last.turn, Some(6));

        let active = ActiveConversation::replay(
            "owner",
            sid,
            events
                .iter()
                .filter_map(|event| event.conversation_commit.clone()),
        )
        .unwrap()
        .unwrap();
        assert_eq!(active.cursor().completed_turn, 5);
        assert_eq!(
            super::restore_history_after_commit(&events, active.cursor()).unwrap(),
            vec![(
                "retry".into(),
                "[Previous turn failed: request interrupted]".into()
            )]
        );
        let next = active
            .prepare_commit(
                restored.session.turn + 1,
                None,
                vec![
                    serde_json::json!({"role":"user", "content":"after compaction"}),
                    serde_json::json!({"role":"assistant", "content":"new answer"}),
                ],
            )
            .unwrap();
        assert_eq!(next.next.cursor().completed_turn, 7);
        assert!(matches!(
            next.commit.delta,
            astra_turn_types::ConversationDeltaV1::Replace { .. }
        ));
        events.push(
            JournalEvent::turn(
                Some(sid),
                7,
                None,
                "after compaction",
                "new answer",
                0,
                0,
                0,
                0,
            )
            .with_conversation_commit(next.commit),
        );
        events.push(JournalEvent::turn_error(
            Some(sid),
            8,
            None,
            "retry again",
            "unavailable",
            0,
        ));
        assert!(
            super::restore_history_after_commit(&events, active.cursor())
                .unwrap_err()
                .contains("changed during restore")
        );
        assert_eq!(
            super::restore_history_after_commit(&events, next.next.cursor()).unwrap(),
            vec![(
                "retry again".into(),
                "[Previous turn failed: unavailable]".into()
            )]
        );
    }

    #[test]
    fn restore_session_state_from_journal_surfaces_unreadable_journal() {
        let (_tmp, _g) = crate::tests::isolated_sessions_dir();
        let _credentials = isolate_credentials();
        let sid = format!("test-unreadable-{}", uuid::Uuid::new_v4());
        std::fs::create_dir_all(session_journal::journal_file_path(&sid)).unwrap();

        let error = restore_session_state_from_journal(&sid)
            .expect_err("directory journal path should surface an error");

        assert!(error.contains("failed to read session journal"), "{error}");
    }

    #[test]
    fn restored_journal_state_tracks_existence_and_last_turn_event() {
        let (_tmp, _g) = crate::tests::isolated_sessions_dir();
        let _credentials = isolate_credentials();
        let sid = format!("test-restore-journal-state-{}", uuid::Uuid::new_v4());
        let writer = session_journal::JournalWriter::new(&sid).unwrap();

        let missing = restored_journal_state("missing-session-xyz").unwrap();
        assert!(!missing.exists);
        assert!(missing.last_turn_event.is_none());
        assert_eq!(missing.session, RestoredSessionState::default());

        writer
            .append(&session_journal::JournalEvent::session_start(
                Some(&sid),
                Some("gpt-5"),
            ))
            .unwrap();
        writer
            .append(&session_journal::JournalEvent::turn(
                Some(&sid),
                1,
                None,
                "first",
                "one",
                0,
                10,
                4,
                10,
            ))
            .unwrap();
        writer
            .append(&session_journal::JournalEvent::session_start(
                Some(&sid),
                Some("gpt-5"),
            ))
            .unwrap();
        writer
            .append(&session_journal::JournalEvent::turn(
                Some(&sid),
                3,
                None,
                "latest",
                "three",
                0,
                30,
                8,
                10,
            ))
            .unwrap();

        let restored = restored_journal_state(&sid).unwrap();
        assert!(restored.exists);
        assert_eq!(restored.session.turn, 3);
        assert_eq!(
            restored.last_turn_event.and_then(|event| event.turn),
            Some(3)
        );
    }

    #[test]
    #[serial_test::serial]
    fn restore_turn_error_advances_cursor_usage_and_guidance_without_partial_success() {
        let (_tmp, _guard) = crate::tests::isolated_sessions_dir();
        let _credentials = isolate_credentials();
        let sid = format!("restore-turn-error-{}", uuid::Uuid::new_v4());
        let writer = astra_services::session_journal::JournalWriter::new(&sid).unwrap();
        let mut event = astra_services::session_journal::JournalEvent::turn_error(
            Some(&sid),
            1,
            Some("test-model"),
            "original",
            "approval callback failed",
            10,
        )
        .with_turn_inputs(
            &[],
            &[crate::test_utils::applied_guidance(
                "intent-recovered",
                17,
                "do not modify",
            )],
        );
        event.tokens_in = Some(80);
        event.tokens_out = Some(6);
        event.cache_read_tokens = Some(70);
        event.cache_creation_tokens = Some(2);
        writer.append(&event).unwrap();
        writer
            .append(&session_journal::JournalEvent::session_end(Some(&sid), 1))
            .unwrap();
        for _ in 0..2 {
            writer
                .append(&session_journal::JournalEvent::session_start(
                    Some(&sid),
                    None,
                ))
                .unwrap();
        }

        let restored = restore_session_state_from_journal(&sid).unwrap().session;
        assert_eq!(restored.turn, 1);
        assert_eq!(restored.total_prompt_tokens, 80);
        assert_eq!(restored.total_completion_tokens, 6);
        assert_eq!(restored.total_cache_read_tokens, 70);
        assert_eq!(restored.total_cache_creation_tokens, 2);
        assert!(restored.history.iter().any(|(input, output)| {
            input == "do not modify"
                && output.contains("Previous turn failed")
                && !output.contains("partial assistant")
        }));
    }

    #[serial_test::serial]
    #[test]
    fn initialize_session_state_skips_cleanly_ended_session() {
        let (_tmp, _g) = crate::tests::isolated_sessions_dir();
        let _creds_guard = isolate_credentials();

        let sid = format!("test-ended-init-{}", uuid::Uuid::new_v4());
        let writer = session_journal::JournalWriter::new(&sid).unwrap();
        writer
            .append(&session_journal::JournalEvent::session_start(
                Some(&sid),
                Some("gpt-5"),
            ))
            .unwrap();
        writer
            .append(&session_journal::JournalEvent::turn(
                Some(&sid),
                1,
                None,
                "old question",
                "old answer",
                0,
                20,
                10,
                10,
            ))
            .unwrap();
        writer
            .append(&session_journal::JournalEvent::session_end(Some(&sid), 1))
            .unwrap();

        let mut creds = CredentialsFile::default();
        creds.profiles.insert(
            "default".to_string(),
            Profile {
                last_session_id: Some(sid.clone()),
                ..Default::default()
            },
        );
        save_credentials(&creds).unwrap();

        let state = initialize_session_state(
            None,
            Some("gpt-5"),
            &crate::cli::cli_config::cli_context::CliContext::default(),
        );
        assert_eq!(state.session_id, None);
        assert_eq!(state.pending_recovery, None);
        assert!(state.history.is_empty());
        assert_eq!(state.turn, 0);
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn initialized_profile_identity_survives_fresh_session_rebind() {
        let (tmp, _guard) = crate::tests::isolated_sessions_dir();
        let _credentials = isolate_credentials();
        let _identity = crate::cli::cli_config::cli_utils::install_cli_profile_identity_for_test(
            "default", None,
        )
        .unwrap();
        let _root = EnvGuard::set("ASTRA_LOCAL_STATE_ROOT", tmp.path().to_str().unwrap());
        let hub = astra_runtime::observability::ObservabilityHub::with_storage(
            tmp.path().join("observability"),
        );
        let mut profile = hub.profiles().get_profile("anonymous");
        profile.stats.total_queries = 12345;
        hub.profiles().update_profile(profile);
        let mut state = initialize_session_state(
            None,
            None,
            &crate::cli::cli_config::cli_context::CliContext::default(),
        );
        assert_eq!(
            state
                .observability_session
                .as_ref()
                .unwrap()
                .read()
                .unwrap()
                .profile
                .stats
                .total_queries,
            12345
        );
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/sessions"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({"session_id":"profile-rebind"})),
            )
            .expect(1)
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        crate::cli::slash::slash_state::start_fresh_session(&api, "fixture-token", &mut state)
            .await
            .unwrap();
        server.verify().await;
        assert_eq!(
            state
                .observability_session
                .as_ref()
                .unwrap()
                .read()
                .unwrap()
                .profile
                .stats
                .total_queries,
            12345
        );
        // A bound account must not inherit anonymous profile statistics.
        let _account = crate::cli::cli_config::cli_utils::install_cli_profile_identity_for_test(
            "default",
            Some("unconfigured-account"),
        )
        .unwrap();
        let state = initialize_session_state(
            None,
            None,
            &crate::cli::cli_config::cli_context::CliContext::default(),
        );
        assert_eq!(
            serde_json::to_value(&state.runtime_config).unwrap(),
            serde_json::to_value(astra_config::RuntimeConfig::load()).unwrap()
        );
        let obs = state
            .observability_session
            .as_ref()
            .unwrap()
            .read()
            .unwrap();
        assert_eq!(obs.user_id, "unconfigured-account");
        assert_eq!(obs.profile.user_id, "unconfigured-account");
        assert_eq!(obs.profile.stats.total_queries, 0);
    }

    #[serial_test::serial]
    #[test]
    fn initialize_session_state_treats_symbolic_default_as_no_model_selection() {
        let (_tmp, _g) = crate::tests::isolated_sessions_dir();
        let _creds_guard = isolate_credentials();

        let state = initialize_session_state(
            None,
            Some("default"),
            &crate::cli::cli_config::cli_context::CliContext::default(),
        );

        assert_eq!(state.model, None);
    }

    #[serial_test::serial]
    #[test]
    fn initialize_session_state_records_project_scoped_pending_recovery() {
        let (_tmp, _g) = crate::tests::isolated_sessions_dir();
        let _creds_guard = isolate_credentials();

        let sid = format!("test-pending-recovery-{}", uuid::Uuid::new_v4());
        let writer = session_journal::JournalWriter::new(&sid).unwrap();
        writer
            .append(&session_journal::JournalEvent::session_start(
                Some(&sid),
                Some("gpt-5"),
            ))
            .unwrap();
        writer
            .append(&session_journal::JournalEvent::turn(
                Some(&sid),
                1,
                None,
                "continue the refactor",
                "I updated the parser entry point.",
                0,
                20,
                10,
                10,
            ))
            .unwrap();
        writer
            .append(&session_journal::JournalEvent::interruption_recorded(
                Some(&sid),
                1,
                serde_json::json!({
                    "kind": "rate_limited",
                    "resumable": true,
                    "has_checkpoint": true,
                    "tool_calls_completed": 1,
                    "turns_completed": 1,
                    "remaining_turns": 4,
                }),
            ))
            .unwrap();

        let current_cwd = std::env::current_dir().unwrap();
        let mut ws = astra_services::session_workspace::WorkspaceMetadata::with_context(
            &sid,
            "gpt-5",
            &current_cwd.display().to_string(),
            Some("main"),
        );
        ws.git_root = current_git_root().map(|path| path.display().to_string());
        astra_services::session_workspace::write_workspace(&ws).unwrap();

        let mut creds = CredentialsFile::default();
        creds.profiles.insert(
            "default".to_string(),
            Profile {
                last_session_id: Some(sid.clone()),
                ..Default::default()
            },
        );
        save_credentials(&creds).unwrap();

        let state = initialize_session_state(
            None,
            Some("gpt-5"),
            &crate::cli::cli_config::cli_context::CliContext::default(),
        );
        assert_eq!(state.session_id, None);
        assert_eq!(state.pending_recovery.as_deref(), Some(sid.as_str()));
        assert!(state.history.is_empty());
        assert_eq!(state.turn, 0);
    }

    #[serial_test::serial]
    #[test]
    fn initialize_session_state_explicit_session_id_suppresses_pending_recovery() {
        let (_tmp, _g) = crate::tests::isolated_sessions_dir();
        let _creds_guard = isolate_credentials();

        let sid = uuid::Uuid::new_v4().to_string();
        let writer = session_journal::JournalWriter::new(&sid).unwrap();
        writer
            .append(&session_journal::JournalEvent::session_start(
                Some(&sid),
                Some("gpt-5"),
            ))
            .unwrap();
        writer
            .append(&session_journal::JournalEvent::interruption_recorded(
                Some(&sid),
                0,
                serde_json::json!({
                    "kind": "rate_limited",
                    "resumable": true,
                    "has_checkpoint": true,
                    "tool_calls_completed": 0,
                    "turns_completed": 0,
                    "remaining_turns": 5,
                }),
            ))
            .unwrap();

        let current_cwd = std::env::current_dir().unwrap();
        let mut ws = astra_services::session_workspace::WorkspaceMetadata::with_context(
            &sid,
            "gpt-5",
            &current_cwd.display().to_string(),
            Some("main"),
        );
        ws.git_root = current_git_root().map(|path| path.display().to_string());
        astra_services::session_workspace::write_workspace(&ws).unwrap();

        let mut creds = CredentialsFile::default();
        creds.profiles.insert(
            "default".to_string(),
            Profile {
                last_session_id: Some(sid.clone()),
                ..Default::default()
            },
        );
        save_credentials(&creds).unwrap();

        let cli_context = crate::cli::cli_config::cli_context::CliContext::from_launch_options(
            false,
            &[],
            &[],
            &[],
            false,
            Some(sid.clone()),
            None,
        )
        .expect("valid cli context");
        let state = initialize_session_state(None, Some("gpt-5"), &cli_context);

        assert_eq!(state.session_id.as_deref(), Some(sid.as_str()));
        assert_eq!(state.pending_recovery, None);
    }

    #[test]
    fn pending_recovery_status_line_describes_explicit_resume_intents() {
        let state = SessionState {
            pending_recovery: Some("sess-123".to_string()),
            ..SessionState::default()
        };
        assert_eq!(
            pending_recovery_status_line(&state).as_deref(),
            Some("Continue previous session")
        );
        assert_eq!(pending_recovery_status_line(&SessionState::default()), None);
    }

    #[serial_test::serial]
    #[test]
    fn pending_recovery_status_line_surfaces_persistence_degradation() {
        let (_tmp, _g) = crate::tests::isolated_sessions_dir();
        let _credentials = isolate_credentials();
        let sid = format!("pending-recovery-{}", uuid::Uuid::new_v4());
        let mut workspace =
            astra_services::session_workspace::WorkspaceMetadata::new(&sid, "gpt-5");
        workspace.last_persistence_error = Some("failed to append turn event".to_string());
        astra_services::session_workspace::write_workspace(&workspace).unwrap();

        let state = SessionState {
            pending_recovery: Some(sid),
            ..SessionState::default()
        };

        let line = pending_recovery_status_line(&state).expect("pending recovery line");
        assert!(line.contains("Continue previous session"));
        assert!(line.contains("persistence degraded: failed to append turn event"));
    }

    #[serial_test::serial]
    #[test]
    fn initialize_session_state_ignores_pending_recovery_from_other_project() {
        let (_tmp, _g) = crate::tests::isolated_sessions_dir();
        let _creds_guard = isolate_credentials();

        let sid = format!("test-other-project-{}", uuid::Uuid::new_v4());
        let writer = session_journal::JournalWriter::new(&sid).unwrap();
        writer
            .append(&session_journal::JournalEvent::session_start(
                Some(&sid),
                Some("gpt-5"),
            ))
            .unwrap();
        writer
            .append(&session_journal::JournalEvent::interruption_recorded(
                Some(&sid),
                0,
                serde_json::json!({
                    "kind": "rate_limited",
                    "resumable": true,
                    "has_checkpoint": true,
                    "tool_calls_completed": 0,
                    "turns_completed": 0,
                    "remaining_turns": 5,
                }),
            ))
            .unwrap();

        let other_project = tempdir().unwrap();
        let ws = astra_services::session_workspace::WorkspaceMetadata::with_context(
            &sid,
            "gpt-5",
            &other_project.path().display().to_string(),
            None,
        );
        astra_services::session_workspace::write_workspace(&ws).unwrap();

        let mut creds = CredentialsFile::default();
        creds.profiles.insert(
            "default".to_string(),
            Profile {
                last_session_id: Some(sid.clone()),
                ..Default::default()
            },
        );
        save_credentials(&creds).unwrap();

        let state = initialize_session_state(
            None,
            Some("gpt-5"),
            &crate::cli::cli_config::cli_context::CliContext::default(),
        );
        assert_eq!(state.session_id, None);
        assert_eq!(state.pending_recovery, None);
        assert!(state.history.is_empty());
        assert_eq!(state.turn, 0);
    }

    #[serial_test::serial]
    #[test]
    fn initialize_session_state_preserves_pending_recovery_when_workspace_is_corrupt() {
        let (_tmp, _g) = crate::tests::isolated_sessions_dir();
        let _creds_guard = isolate_credentials();

        let sid = format!("test-corrupt-pending-recovery-{}", uuid::Uuid::new_v4());
        let writer = session_journal::JournalWriter::new(&sid).unwrap();
        writer
            .append(&session_journal::JournalEvent::session_start(
                Some(&sid),
                Some("gpt-5"),
            ))
            .unwrap();
        writer
            .append(&session_journal::JournalEvent::interruption_recorded(
                Some(&sid),
                0,
                serde_json::json!({
                    "kind": "rate_limited",
                    "resumable": true,
                    "has_checkpoint": true,
                    "tool_calls_completed": 0,
                    "turns_completed": 0,
                    "remaining_turns": 5,
                }),
            ))
            .unwrap();

        let workspace_dir = astra_services::session_workspace::workspace_dir_for(&sid);
        std::fs::create_dir_all(&workspace_dir).unwrap();
        std::fs::write(workspace_dir.join("workspace.yaml"), ":\nnot-valid-yaml").unwrap();

        let mut creds = CredentialsFile::default();
        creds.profiles.insert(
            "default".to_string(),
            Profile {
                last_session_id: Some(sid.clone()),
                ..Default::default()
            },
        );
        save_credentials(&creds).unwrap();

        let state = initialize_session_state(
            None,
            Some("gpt-5"),
            &crate::cli::cli_config::cli_context::CliContext::default(),
        );
        assert_eq!(state.session_id, None);
        assert_eq!(state.pending_recovery.as_deref(), Some(sid.as_str()));
    }

    #[serial_test::serial]
    #[test]
    fn initialize_session_state_preserves_pending_recovery_for_workspace_only_corrupt_session() {
        let (_tmp, _g) = crate::tests::isolated_sessions_dir();
        let _creds_guard = isolate_credentials();

        let sid = format!(
            "test-workspace-only-corrupt-recovery-{}",
            uuid::Uuid::new_v4()
        );
        let workspace_dir = astra_services::session_workspace::workspace_dir_for(&sid);
        std::fs::create_dir_all(&workspace_dir).unwrap();
        std::fs::write(workspace_dir.join("workspace.yaml"), ":\nnot-valid-yaml").unwrap();

        let mut creds = CredentialsFile::default();
        creds.profiles.insert(
            "default".to_string(),
            Profile {
                last_session_id: Some(sid.clone()),
                ..Default::default()
            },
        );
        save_credentials(&creds).unwrap();

        let state = initialize_session_state(
            None,
            Some("gpt-5"),
            &crate::cli::cli_config::cli_context::CliContext::default(),
        );
        assert_eq!(state.session_id, None);
        assert_eq!(state.pending_recovery.as_deref(), Some(sid.as_str()));
    }

    #[serial_test::serial]
    #[test]
    fn initialize_session_state_preserves_pending_recovery_when_workspace_missing() {
        let (_tmp, _g) = crate::tests::isolated_sessions_dir();
        let _creds_guard = isolate_credentials();

        let sid = format!("test-missing-pending-recovery-{}", uuid::Uuid::new_v4());
        let writer = session_journal::JournalWriter::new(&sid).unwrap();
        writer
            .append(&session_journal::JournalEvent::session_start(
                Some(&sid),
                Some("gpt-5"),
            ))
            .unwrap();
        writer
            .append(&session_journal::JournalEvent::interruption_recorded(
                Some(&sid),
                0,
                serde_json::json!({
                    "kind": "rate_limited",
                    "resumable": true,
                    "has_checkpoint": true,
                    "tool_calls_completed": 0,
                    "turns_completed": 0,
                    "remaining_turns": 5,
                }),
            ))
            .unwrap();

        let mut creds = CredentialsFile::default();
        creds.profiles.insert(
            "default".to_string(),
            Profile {
                last_session_id: Some(sid.clone()),
                ..Default::default()
            },
        );
        save_credentials(&creds).unwrap();

        let state = initialize_session_state(
            None,
            Some("gpt-5"),
            &crate::cli::cli_config::cli_context::CliContext::default(),
        );
        assert_eq!(state.session_id, None);
        assert_eq!(state.pending_recovery.as_deref(), Some(sid.as_str()));
    }

    #[serial_test::serial]
    #[test]
    fn initialize_session_state_ignores_stale_pending_recovery_without_local_state() {
        let (_tmp, _g) = crate::tests::isolated_sessions_dir();
        let _creds_guard = isolate_credentials();

        let sid = format!("test-stale-pending-recovery-{}", uuid::Uuid::new_v4());
        let mut creds = CredentialsFile::default();
        creds.profiles.insert(
            "default".to_string(),
            Profile {
                last_session_id: Some(sid),
                ..Default::default()
            },
        );
        save_credentials(&creds).unwrap();

        let state = initialize_session_state(
            None,
            Some("gpt-5"),
            &crate::cli::cli_config::cli_context::CliContext::default(),
        );
        assert_eq!(state.session_id, None);
        assert_eq!(state.pending_recovery, None);
    }

    #[serial_test::serial]
    #[test]
    fn pending_recovery_status_line_surfaces_workspace_unreadable() {
        let (_tmp, _g) = crate::tests::isolated_sessions_dir();
        let _credentials = isolate_credentials();
        let sid = format!("pending-recovery-corrupt-{}", uuid::Uuid::new_v4());
        let workspace_dir = astra_services::session_workspace::workspace_dir_for(&sid);
        std::fs::create_dir_all(&workspace_dir).unwrap();
        std::fs::write(workspace_dir.join("workspace.yaml"), ":\nnot-valid-yaml").unwrap();

        let state = SessionState {
            pending_recovery: Some(sid),
            ..SessionState::default()
        };

        let line = pending_recovery_status_line(&state).expect("pending recovery line");
        assert!(line.contains("Continue previous session"));
        assert!(line.contains("workspace metadata unreadable:"), "{line}");
    }

    #[test]
    fn banner_style_omits_ansi_when_colors_are_disabled() {
        let plain = style_banner_text("Message", BannerTextStyle::BrandBold, false);
        assert_eq!(plain, "Message");
        assert!(!plain.contains('\x1b'));
    }

    #[test]
    fn banner_keeps_colour_without_background_hints() {
        const CASE: &str = "ASTRA_TEST_BANNER_COLOURS";
        if std::env::var_os(CASE).is_none() {
            let test = format!(
                "{}::banner_keeps_colour_without_background_hints",
                module_path!().split_once("::").unwrap().1
            );
            for profile in ["auto", "light", "dark", "plain", "no-color"] {
                let mut child = std::process::Command::new(std::env::current_exe().unwrap());
                child
                    .args(["--exact", &test, "--nocapture"])
                    .env(CASE, profile)
                    .env_remove("NO_COLOR")
                    .env_remove("COLORFGBG");
                let theme = if profile == "no-color" {
                    "auto"
                } else {
                    profile
                };
                let _config = crate::test_utils::configure_terminal(
                    &mut child,
                    &format!("theme = {theme:?}"),
                );
                if profile == "no-color" {
                    child.env("NO_COLOR", "1");
                }
                let output = child.output().unwrap();
                assert!(output.status.success(), "{profile}: {output:?}");
                assert!(
                    String::from_utf8_lossy(&output.stdout).contains("1 passed"),
                    "{output:?}"
                );
            }
            return;
        }
        let profile = std::env::var(CASE).unwrap();
        let uncoloured = matches!(profile.as_str(), "plain" | "no-color");
        let mut colours = Vec::new();
        for role in [
            BannerTextStyle::BrandBold,
            BannerTextStyle::AccentBold,
            BannerTextStyle::Warning,
        ] {
            let output = style_banner_text("Astra", role, true);
            let mut parser = vt100::Parser::new(2, 20, 0);
            parser.process(output.as_bytes());
            assert_eq!(parser.screen().contents(), "Astra");
            let cell = parser.screen().cell(0, 0).unwrap();
            assert_eq!(cell.bgcolor(), vt100::Color::Default);
            assert_eq!(cell.fgcolor() == vt100::Color::Default, uncoloured);
            colours.push(cell.fgcolor());
        }
        if !uncoloured {
            assert_ne!(colours[0], colours[1]);
            assert_ne!(colours[1], colours[2]);
        }
    }

    #[test]
    fn banner_body_preserves_terminal_foreground() {
        let output = style_banner_text("Text", BannerTextStyle::Body, true);
        let mut parser = vt100::Parser::new(2, 20, 0);
        parser.process(output.as_bytes());
        assert_eq!(parser.screen().contents(), "Text");
        for col in 0..4 {
            let cell = parser.screen().cell(0, col).unwrap();
            assert_eq!(cell.fgcolor(), vt100::Color::Default);
            assert!(!cell.bold());
        }
    }

    // ─── auto-auth regression guards ──────────────────────────
    //
    // During real-world verification the credentials file appeared
    // to have its access_token cleared after a `chat -m` run with
    // a still-valid token — which would be a real bug (forces the
    // user to /login every turn). The underlying behavior is
    // actually correct: `try_silent_auth` only reaches the
    // token-clearing branch when (a) auth_me returns 4xx AND (b)
    // refresh fails with a non-transient error AND (c) no
    // concurrent process has rotated the refresh token. The
    // perceived regression was from a specific 401 during one run
    // that happened to coincide with manual inspection.
    //
    // These tests pin the semantics of
    // `should_keep_credentials_on_refresh_error` so transport /
    // server-side / parse errors don't accidentally start clearing
    // creds — those are all recoverable conditions.

    #[test]
    fn server_5xx_preserves_credentials() {
        // Server is down temporarily — do NOT clobber creds. If we
        // cleared on 5xx, a transient server outage would force
        // every user to /login every time.
        use astra_thin_client::ThinClientError;
        let err = ThinClientError::Api {
            status: reqwest::StatusCode::INTERNAL_SERVER_ERROR,
            body: "oops".into(),
        };
        assert!(
            should_keep_credentials_on_refresh_error(&err),
            "5xx from server must preserve credentials"
        );
    }

    #[test]
    fn malformed_refresh_response_preserves_credentials() {
        // Server returned 200 but body didn't parse — treat like
        // transient error. If refresh truly failed, next attempt
        // will classify correctly.
        let raw = serde_json::from_str::<serde_json::Value>("not-json").unwrap_err();
        let err = astra_thin_client::ThinClientError::Json(raw);
        assert!(
            should_keep_credentials_on_refresh_error(&err),
            "malformed refresh response must not clear credentials"
        );
    }

    #[test]
    fn server_4xx_clears_credentials() {
        // The one path that SHOULD clear: 4xx from /auth/refresh
        // means the refresh token is permanently invalid (revoked /
        // expired). Leaving it around would cause silent failure
        // on every subsequent refresh. Pin this behavior so a
        // future over-correction toward "never clear" doesn't sneak
        // in and hide real auth failures.
        use astra_thin_client::ThinClientError;
        let err = ThinClientError::Api {
            status: reqwest::StatusCode::UNAUTHORIZED,
            body: "token revoked".into(),
        };
        assert!(
            !should_keep_credentials_on_refresh_error(&err),
            "4xx from /auth/refresh must clear credentials so \
             next login works cleanly"
        );
    }

    #[test]
    fn keep_credentials_helper_enum_matches_silent_refresh_error() {
        // Cross-check: SilentRefreshError::keep_credentials must
        // agree with should_keep_credentials_on_refresh_error for
        // every Thin variant. A mismatch would make one code path
        // clear creds while another preserves them on the same
        // underlying error — confusing and hard to debug. Pin the
        // agreement at compile/test time.
        let thin = astra_thin_client::ThinClientError::Api {
            status: reqwest::StatusCode::UNAUTHORIZED,
            body: "".into(),
        };
        let direct = should_keep_credentials_on_refresh_error(&thin);
        let wrapped = SilentRefreshError::Thin(thin).keep_credentials();
        assert_eq!(
            direct, wrapped,
            "SilentRefreshError::Thin wrapper must defer to \
             should_keep_credentials_on_refresh_error"
        );
    }

    // ── ASTRA_ACCESS_TOKEN env var ──────────────────────────────

    #[serial_test::serial]
    #[test]
    fn current_access_token_prefers_env_var() {
        let _g = isolate_credentials();
        let _env = EnvGuard::set("ASTRA_ACCESS_TOKEN", "env-token-xyz");
        assert_eq!(
            current_access_token(None),
            Some("env-token-xyz".to_string()),
            "should return env var token when ASTRA_ACCESS_TOKEN is set"
        );
    }

    #[serial_test::serial]
    #[test]
    fn current_access_token_ignores_empty_env_var() {
        let _g = isolate_credentials();
        let _env = EnvGuard::set("ASTRA_ACCESS_TOKEN", "");
        // With empty env and no credentials file, should return None
        assert_eq!(
            current_access_token(None),
            None,
            "empty env var should be ignored"
        );
    }

    #[serial_test::serial]
    #[test]
    fn current_access_token_falls_back_to_file_without_env() {
        let _g = isolate_credentials();
        // Make sure ASTRA_ACCESS_TOKEN is not set (empty = ignored)
        let _env_clear = EnvGuard::set("ASTRA_ACCESS_TOKEN", "");
        // Write a credentials file to the isolated path
        let mut creds = CredentialsFile {
            current_profile: Some("default".to_string()),
            ..Default::default()
        };
        creds.profiles.insert(
            "default".to_string(),
            Profile {
                username: Some("user".into()),
                access_token: Some("file-token-abc".into()),
                refresh_token: None,
                ..Default::default()
            },
        );
        let path = crate::cli::cli_config::cli_utils::credentials_path();
        if let Some(parent) = path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        std::fs::write(&path, serde_json::to_string(&creds).unwrap()).unwrap();
        assert_eq!(
            current_access_token(None),
            Some("file-token-abc".to_string()),
            "should fall back to credentials file when env var is empty"
        );
    }

    #[serial_test::serial]
    #[test]
    fn current_access_token_falls_back_to_file_when_env_token_expired() {
        let _g = isolate_credentials();
        let _env = EnvGuard::set("ASTRA_ACCESS_TOKEN", &jwt_with_exp(1));

        let mut creds = CredentialsFile {
            current_profile: Some("default".to_string()),
            ..Default::default()
        };
        creds.profiles.insert(
            "default".to_string(),
            Profile {
                username: Some("user".into()),
                access_token: Some("file-token-abc".into()),
                refresh_token: Some("refresh-token".into()),
                ..Default::default()
            },
        );
        save_credentials(&creds).unwrap();

        assert_eq!(
            current_access_token(None),
            Some("file-token-abc".to_string()),
            "expired env token must not mask usable file credentials"
        );
    }

    #[test]
    fn access_token_needs_refresh_only_when_expired_or_near_expiry() {
        let now = 1_700_000_000_i64;
        assert!(access_token_needs_refresh(
            &jwt_with_exp(now + ACCESS_TOKEN_REFRESH_SKEW_SECS - 1),
            now
        ));
        assert!(access_token_needs_refresh(&jwt_with_exp(now - 1), now));
        assert!(!access_token_needs_refresh(
            &jwt_with_exp(now + ACCESS_TOKEN_REFRESH_SKEW_SECS + 120),
            now
        ));
        assert!(!access_token_needs_refresh("not-a-jwt", now));
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn fresh_access_token_refreshes_expired_saved_token() {
        let _g = isolate_credentials();
        let mut creds = CredentialsFile::default();
        creds.profiles.insert(
            "default".into(),
            Profile {
                account_id: Some("user-id-1".to_string()),
                access_token: Some(
                    "eyJhbGciOiJub25lIiwidHlwIjoiSldUIn0.eyJleHAiOjF9.sig".to_string(),
                ),
                refresh_token: Some("refresh-old".to_string()),
                ..Default::default()
            },
        );
        save_credentials(&creds).unwrap();

        let mock = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/auth/refresh"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "user_id": "user-id-1",
                "access_token": "fresh-access",
                "refresh_token": "fresh-refresh"
            })))
            .mount(&mock)
            .await;
        let api = astra_thin_client::ThinClient::new(&mock.uri(), None).unwrap();

        let token = fresh_access_token(&api, None).await;

        assert_eq!(token.as_deref(), Some("fresh-access"));
        let creds = load_credentials();
        let profile = creds.profiles.get("default").unwrap();
        assert_eq!(profile.access_token.as_deref(), Some("fresh-access"));
        assert_eq!(profile.refresh_token.as_deref(), Some("fresh-refresh"));
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn fresh_access_token_keeps_valid_saved_token_without_refresh() {
        let _g = isolate_credentials();
        let token = "eyJhbGciOiJub25lIiwidHlwIjoiSldUIn0.eyJleHAiOjQxMDAwMDAwMDB9.sig".to_string();
        let mut creds = CredentialsFile::default();
        creds.profiles.insert(
            "default".into(),
            Profile {
                access_token: Some(token.clone()),
                refresh_token: Some("refresh-old".to_string()),
                ..Default::default()
            },
        );
        save_credentials(&creds).unwrap();

        let mock = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/auth/refresh"))
            .respond_with(ResponseTemplate::new(500))
            .mount(&mock)
            .await;
        let api = astra_thin_client::ThinClient::new(&mock.uri(), None).unwrap();

        let fresh = fresh_access_token(&api, None).await;

        assert_eq!(fresh.as_deref(), Some(token.as_str()));
        let creds = load_credentials();
        let profile = creds.profiles.get("default").unwrap();
        assert_eq!(profile.access_token.as_deref(), Some(token.as_str()));
        assert_eq!(profile.refresh_token.as_deref(), Some("refresh-old"));
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn fresh_access_token_fails_closed_when_expired_saved_token_refresh_fails() {
        let _g = isolate_credentials();
        let stale = jwt_with_exp(1);
        let mut creds = CredentialsFile::default();
        creds.profiles.insert(
            "default".into(),
            Profile {
                access_token: Some(stale.clone()),
                refresh_token: Some("refresh-old".to_string()),
                ..Default::default()
            },
        );
        save_credentials(&creds).unwrap();

        let mock = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/auth/refresh"))
            .respond_with(ResponseTemplate::new(500))
            .mount(&mock)
            .await;
        let api = astra_thin_client::ThinClient::new(&mock.uri(), None).unwrap();

        let fresh = fresh_access_token(&api, None).await;

        assert_eq!(
            fresh, None,
            "expired credentials must not be reported as fresh when refresh fails"
        );
        let creds = load_credentials();
        let profile = creds.profiles.get("default").unwrap();
        assert_eq!(
            profile.access_token.as_deref(),
            Some(stale.as_str()),
            "transient refresh failure should preserve saved credentials for a later retry"
        );
        assert_eq!(profile.refresh_token.as_deref(), Some("refresh-old"));
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn fresh_access_token_fails_closed_when_expired_saved_token_has_no_refresh_token() {
        let _g = isolate_credentials();
        let stale = jwt_with_exp(1);
        let mut creds = CredentialsFile::default();
        creds.profiles.insert(
            "default".into(),
            Profile {
                access_token: Some(stale.clone()),
                refresh_token: None,
                ..Default::default()
            },
        );
        save_credentials(&creds).unwrap();

        let mock = MockServer::start().await;
        let api = astra_thin_client::ThinClient::new(&mock.uri(), None).unwrap();

        let fresh = fresh_access_token(&api, None).await;

        assert_eq!(
            fresh, None,
            "an expired token without refresh credentials is not usable auth"
        );
        assert!(mock.received_requests().await.unwrap().is_empty());
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn fresh_access_token_refreshes_profile_when_env_token_is_expired() {
        let _g = isolate_credentials();
        let _env = EnvGuard::set("ASTRA_ACCESS_TOKEN", &jwt_with_exp(1));
        let mut creds = CredentialsFile::default();
        creds.profiles.insert(
            "default".into(),
            Profile {
                account_id: Some("user-id-1".to_string()),
                access_token: Some(jwt_with_exp(1)),
                refresh_token: Some("refresh-old".to_string()),
                ..Default::default()
            },
        );
        save_credentials(&creds).unwrap();

        let mock = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/auth/refresh"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "user_id": "user-id-1",
                "access_token": "fresh-access",
                "refresh_token": "fresh-refresh"
            })))
            .mount(&mock)
            .await;
        let api = astra_thin_client::ThinClient::new(&mock.uri(), None).unwrap();

        let token = fresh_access_token(&api, None).await;

        assert_eq!(token.as_deref(), Some("fresh-access"));
        let creds = load_credentials();
        let profile = creds.profiles.get("default").unwrap();
        assert_eq!(profile.access_token.as_deref(), Some("fresh-access"));
        assert_eq!(profile.refresh_token.as_deref(), Some("fresh-refresh"));
    }

    #[test]
    fn git_root_from_prefers_repository_root_without_mutating_process_cwd() {
        let dir = tempfile::TempDir::new().unwrap();
        let nested = dir.path().join("nested");
        std::process::Command::new("git")
            .args(["init", "-q"])
            .current_dir(dir.path())
            .output()
            .unwrap();
        std::fs::create_dir_all(&nested).unwrap();
        let root = git_root_from(&nested).unwrap();
        assert_eq!(
            std::fs::canonicalize(&root).unwrap(),
            std::fs::canonicalize(dir.path()).unwrap()
        );
    }

    #[test]
    fn git_root_from_returns_none_outside_repository() {
        let dir = tempfile::TempDir::new().unwrap();
        // TMPDIR may be inside the checkout: stop Git's ancestor discovery.
        std::fs::write(dir.path().join(".git"), "gitdir: absent-repository\n").unwrap();
        assert!(git_root_from(dir.path()).is_none());
    }
}

#[cfg(test)]
mod admitted_owner_tests {
    use super::capture_admitted_auth_owner;
    use crate::cli::cli_config::cli_utils::{self, CredentialsFile, Profile, save_credentials};

    #[tokio::test]
    async fn legacy_refresh_process_fixture() {
        let Some(directory) = std::env::var_os("ASTRA_TEST_LEGACY_REFRESH_DIR") else {
            return;
        };
        let _credentials = astra_credentials::set_test_credentials_dir(directory.into());
        let mode = std::env::var("ASTRA_TEST_LEGACY_REFRESH_MODE").unwrap();
        match mode.as_str() {
            "login_same" | "login_other" => {
                let tokens = crate::cli::auth_flow::AuthTokenPayload {
                    user_id: if mode == "login_same" {
                        "owner"
                    } else {
                        "other"
                    }
                    .into(),
                    access_token: "replacement-access".into(),
                    refresh_token: "replacement-refresh".into(),
                };
                crate::cli::auth_flow::save_profile_auth_tokens(Some("default"), "user", &tokens)
                    .unwrap();
                return;
            }
            "logout" => {
                crate::cli::auth_flow::clear_profile_auth(Some("default")).unwrap();
                return;
            }
            _ => {}
        }
        let api = astra_thin_client::ThinClient::new(
            &std::env::var("ASTRA_TEST_LEGACY_REFRESH_URL").unwrap(),
            None,
        )
        .unwrap();
        let profile = cli_utils::credential_store().load().unwrap().profiles["default"].clone();
        let outcome = super::try_refresh_token(&api, "default", &profile, None).await;
        match mode.as_str() {
            "success" => assert!(outcome.is_ok(), "refresh failed"),
            "busy" => assert!(matches!(outcome, Err(super::SilentRefreshError::Busy))),
            "unconfirmed" => assert!(matches!(
                outcome,
                Err(super::SilentRefreshError::Unconfirmed)
            )),
            _ => panic!("the first refresh must be interrupted while in flight"),
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn owner_follows_confirmed_cross_process_rotation() {
        use std::process::Stdio;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let _credentials = crate::tests::isolate_credentials();
        let _environment = crate::test_utils::ProcessEnvGuard::remove("ASTRA_ACCESS_TOKEN");
        let mut credentials = CredentialsFile::default();
        credentials.profiles.insert(
            "default".into(),
            Profile {
                account_id: Some("owner".into()),
                access_token: Some("old-access".into()),
                refresh_token: Some("old-refresh".into()),
                ..Default::default()
            },
        );
        let original = credentials.profiles["default"].clone();
        save_credentials(&credentials).unwrap();
        let _identity =
            cli_utils::install_cli_profile_identity_for_test("default", Some("owner")).unwrap();
        let owner = cli_utils::cli_owner_auth_snapshot();
        assert!(owner.legacy_binding.is_some());
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/auth/refresh"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "user_id": "owner",
                "access_token": "new-access",
                "refresh_token": "new-refresh"
            })))
            .expect(1)
            .mount(&server)
            .await;
        let directory = cli_utils::credential_store()
            .path()
            .parent()
            .unwrap()
            .to_owned();
        let child = tokio::process::Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg("cli::session::session_runtime::admitted_owner_tests::legacy_refresh_process_fixture")
            .arg("--nocapture")
            .env("ASTRA_TEST_LEGACY_REFRESH_DIR", directory)
            .env("ASTRA_TEST_LEGACY_REFRESH_URL", server.uri())
            .env("ASTRA_TEST_LEGACY_REFRESH_MODE", "success")
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let result =
            tokio::time::timeout(std::time::Duration::from_secs(10), child.wait_with_output())
                .await
                .unwrap()
                .unwrap();
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let observed = cli_utils::cli_owner_auth_snapshot();
        assert!(std::sync::Arc::ptr_eq(
            owner.legacy_binding.as_ref().unwrap(),
            observed.legacy_binding.as_ref().unwrap()
        ));
        assert_eq!(
            super::owner_access_token_result(
                &api,
                &owner,
                None,
                super::OwnerTokenUse::Request { wait: false }
            )
            .await,
            Ok("new-access".into())
        );
        let binding = owner.legacy_binding.as_ref().unwrap();
        assert_eq!(
            binding
                .check_binding(false, Some("previous-access"))
                .map(drop),
            Err(super::AccessMiss::CredentialBusy)
        );
        let lease = binding.check_binding(false, Some("new-access")).unwrap();
        let store = cli_utils::credential_store();
        let logout = || store.try_mutate_durable(|file| file.profiles.clear());
        assert!(
            matches!(logout(), Err(astra_credentials::CredentialError::Io { source, .. }) if source.kind() == std::io::ErrorKind::WouldBlock)
        );
        drop(lease);
        let concurrent = super::try_refresh_token(&api, "default", &original, None)
            .await
            .expect("a concurrent reader should use the confirmed rotation");
        assert_eq!(concurrent.access_token, "new-access");
        assert!(owner.is_current());
        server.verify().await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn cross_process_login_or_logout_retires_the_old_owner() {
        use std::process::Stdio;

        let _credentials = crate::tests::isolate_credentials();
        let _environment = crate::test_utils::ProcessEnvGuard::remove("ASTRA_ACCESS_TOKEN");
        let _identity =
            cli_utils::install_cli_profile_identity_for_test("default", Some("owner")).unwrap();
        let api = astra_thin_client::ThinClient::new("http://127.0.0.1:1", None).unwrap();
        let directory = cli_utils::credential_store()
            .path()
            .parent()
            .unwrap()
            .to_owned();
        for mode in ["login_same", "login_other", "logout"] {
            let tokens = crate::cli::auth_flow::AuthTokenPayload {
                user_id: "owner".into(),
                access_token: "original-access".into(),
                refresh_token: "original-refresh".into(),
            };
            crate::cli::auth_flow::save_profile_auth_tokens(Some("default"), "user", &tokens)
                .unwrap();
            let owner = cli_utils::cli_owner_auth_snapshot();
            let child = tokio::process::Command::new(std::env::current_exe().unwrap())
                .arg("--exact")
                .arg("cli::session::session_runtime::admitted_owner_tests::legacy_refresh_process_fixture")
                .arg("--nocapture")
                .env("ASTRA_TEST_LEGACY_REFRESH_DIR", &directory)
                .env("ASTRA_TEST_LEGACY_REFRESH_MODE", mode)
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                .kill_on_drop(true)
                .spawn()
                .unwrap();
            let result =
                tokio::time::timeout(std::time::Duration::from_secs(10), child.wait_with_output())
                    .await
                    .unwrap()
                    .unwrap();
            assert!(
                result.status.success(),
                "{mode}: {}",
                String::from_utf8_lossy(&result.stderr)
            );
            assert_eq!(
                super::owner_access_token_result(
                    &api,
                    &owner,
                    None,
                    super::OwnerTokenUse::Request { wait: false }
                )
                .await,
                Err(super::AccessMiss::AccountChanged),
                "old owner inherited {mode}"
            );
            assert!(!owner.is_current(), "old owner survived {mode}");
            let current = cli_utils::cli_owner_auth_snapshot();
            if mode == "login_same" {
                assert!(
                    current.legacy_binding.is_some(),
                    "new login was not captured"
                );
            }
        }
    }

    #[tokio::test(start_paused = true)]
    #[serial_test::serial]
    async fn stalled_legacy_refresh_settles_without_replaying_the_token() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let _credentials = crate::tests::isolate_credentials();
        let _environment = crate::test_utils::ProcessEnvGuard::remove("ASTRA_ACCESS_TOKEN");
        let mut credentials = CredentialsFile::default();
        credentials.profiles.insert(
            "default".into(),
            Profile {
                account_id: Some("owner".into()),
                access_token: Some("header.eyJleHAiOjF9.signature".into()),
                refresh_token: Some("refresh-a".into()),
                ..Default::default()
            },
        );
        save_credentials(&credentials).unwrap();
        let binding =
            cli_utils::legacy_refresh_binding("default", &credentials.profiles["default"])
                .unwrap()
                .unwrap();
        let server = MockServer::start().await;
        let (seen, mut observed) = tokio::sync::oneshot::channel();
        let seen = std::sync::Mutex::new(Some(seen));
        Mock::given(method("POST"))
            .and(path("/auth/refresh"))
            .respond_with(move |_: &wiremock::Request| {
                if let Some(sender) = seen.lock().unwrap().take() {
                    let _ = sender.send(());
                }
                ResponseTemplate::new(200).set_delay(std::time::Duration::from_secs(120))
            })
            .expect(1)
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let refresh_api = api.clone();
        let refresh = tokio::spawn(async move {
            super::presented_access_token(&refresh_api, Some("default")).await
        });
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            match observed.try_recv() {
                Ok(()) => break,
                Err(tokio::sync::oneshot::error::TryRecvError::Empty) => {
                    assert!(
                        std::time::Instant::now() < deadline,
                        "refresh request did not arrive"
                    );
                    tokio::task::yield_now().await;
                }
                Err(error) => panic!("refresh request observer failed: {error}"),
            }
        }
        assert!(binding.pair.try_lock().is_err());
        assert_eq!(
            binding.try_validate(true),
            Ok(()),
            "Stop must not need the bearer"
        );
        assert_eq!(
            binding.try_validate(false),
            Err(super::AccessMiss::RefreshInProgress)
        );
        tokio::time::advance(std::time::Duration::from_secs(31)).await;
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while !refresh.is_finished() {
            assert!(
                std::time::Instant::now() < deadline,
                "refresh deadline did not settle"
            );
            tokio::task::yield_now().await;
        }
        assert!(matches!(
            refresh.await.unwrap(),
            Err(super::AccessMiss::ReauthenticationRequired)
        ));
        assert!(cli_utils::credential_store().load().unwrap().profiles["default"].refresh_pending);
        assert!(matches!(
            super::presented_access_token(&api, Some("default")).await,
            Err(super::AccessMiss::ReauthenticationRequired)
        ));
        server.verify().await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn legacy_rotation_is_fenced_across_processes_and_owner_crash() {
        use std::process::Stdio;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let _credentials = crate::tests::isolate_credentials();
        let _environment = crate::test_utils::ProcessEnvGuard::remove("ASTRA_ACCESS_TOKEN");
        let mut credentials = CredentialsFile::default();
        credentials.profiles.insert(
            "default".into(),
            Profile {
                account_id: Some("owner".into()),
                access_token: Some("header.eyJleHAiOjF9.signature".into()),
                refresh_token: Some("refresh-a".into()),
                ..Default::default()
            },
        );
        save_credentials(&credentials).unwrap();
        let server = MockServer::start().await;
        let (seen, observed) = tokio::sync::oneshot::channel();
        let seen = std::sync::Mutex::new(Some(seen));
        Mock::given(method("POST"))
            .and(path("/auth/refresh"))
            .respond_with(move |_: &wiremock::Request| {
                if let Some(sender) = seen.lock().unwrap().take() {
                    let _ = sender.send(());
                }
                ResponseTemplate::new(503).set_delay(std::time::Duration::from_secs(30))
            })
            .expect(1)
            .mount(&server)
            .await;
        let directory = cli_utils::credential_store()
            .path()
            .parent()
            .unwrap()
            .to_owned();
        let spawn = |mode: &str| {
            let mut command = tokio::process::Command::new(std::env::current_exe().unwrap());
            command
                .arg("--exact")
                .arg("cli::session::session_runtime::admitted_owner_tests::legacy_refresh_process_fixture")
                .arg("--nocapture")
                .env("ASTRA_TEST_LEGACY_REFRESH_DIR", &directory)
                .env("ASTRA_TEST_LEGACY_REFRESH_URL", server.uri())
                .env("ASTRA_TEST_LEGACY_REFRESH_MODE", mode)
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                .kill_on_drop(true)
                .spawn()
                .unwrap()
        };
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let unused = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let unavailable_url = format!("http://{}", unused.local_addr().unwrap());
        drop(unused);
        let unavailable = astra_thin_client::ThinClient::new(&unavailable_url, None).unwrap();
        assert!(matches!(
            super::presented_access_token(&unavailable, Some("default")).await,
            Err(super::AccessMiss::NetworkUnavailable)
        ));
        assert!(!cli_utils::credential_store().load().unwrap().profiles["default"].refresh_pending);
        let lock = cli_utils::credential_store()
            .try_lock_refresh("default")
            .unwrap()
            .unwrap();
        assert!(matches!(
            super::presented_access_token(&api, Some("default")).await,
            Err(super::AccessMiss::RefreshInProgress)
        ));
        drop(lock);
        let mut first = spawn("first");
        tokio::time::timeout(std::time::Duration::from_secs(10), observed)
            .await
            .expect("refresh did not reach the issuer")
            .unwrap();
        assert!(cli_utils::credential_store().load().unwrap().profiles["default"].refresh_pending);
        assert!(matches!(
            super::presented_access_token(&api, Some("default")).await,
            Err(super::AccessMiss::RefreshInProgress)
        ));
        let concurrent = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            spawn("busy").wait_with_output(),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(
            concurrent.status.success(),
            "{}",
            String::from_utf8_lossy(&concurrent.stderr)
        );
        first.kill().await.unwrap();
        let _ = first.wait().await.unwrap();
        assert!(matches!(
            super::presented_access_token(&api, Some("default")).await,
            Err(super::AccessMiss::ReauthenticationRequired)
        ));
        let restarted = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            spawn("unconfirmed").wait_with_output(),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(
            restarted.status.success(),
            "{}",
            String::from_utf8_lossy(&restarted.stderr)
        );
        server.verify().await;
    }

    #[test]
    fn cancelled_credential_io_does_not_hold_runtime_shutdown() {
        let (release, held) = std::sync::mpsc::channel();
        let (shutdown, stopped) = std::sync::mpsc::channel();
        let runtime_thread = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async move {
                let (started, ready) = tokio::sync::oneshot::channel();
                let task = tokio::spawn(super::credential_io(move || {
                    let _ = started.send(());
                    let _ = held.recv_timeout(std::time::Duration::from_secs(10));
                }));
                ready.await.unwrap();
                task.abort();
            });
            drop(runtime);
            let _ = shutdown.send(());
        });
        let completed = stopped.recv_timeout(std::time::Duration::from_secs(3));
        let _ = release.send(());
        runtime_thread.join().unwrap();
        assert!(
            completed.is_ok(),
            "a cancelled credential read blocked shutdown"
        );
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn cancelled_refresh_before_request_does_not_run_later() {
        use fs2::FileExt;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let _credentials = crate::tests::isolate_credentials();
        let profile = Profile {
            account_id: Some("owner".into()),
            access_token: Some("old-access".into()),
            refresh_token: Some("old-refresh".into()),
            ..Default::default()
        };
        let mut creds = CredentialsFile::default();
        creds.profiles.insert("default".into(), profile.clone());
        save_credentials(&creds).unwrap();
        let binding = cli_utils::legacy_refresh_binding("default", &profile)
            .unwrap()
            .unwrap();
        let held = binding.pair.clone().lock_owned().await;
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/auth/refresh"))
            .respond_with(ResponseTemplate::new(500))
            .expect(0)
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        for _ in 0..2 {
            assert!(
                tokio::time::timeout(
                    std::time::Duration::from_millis(50),
                    super::try_refresh_token(&api, "default", &profile, Some(binding.clone())),
                )
                .await
                .is_err()
            );
        }
        drop(held);
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(
                cli_utils::credential_store()
                    .path()
                    .with_extension("json.lock"),
            )
            .unwrap();
        FileExt::lock_exclusive(&file).unwrap();
        assert!(matches!(
            tokio::time::timeout(
                std::time::Duration::from_secs(3),
                super::try_refresh_token(&api, "default", &profile, Some(binding.clone())),
            )
            .await
            .expect("a locked credential file must not block the caller"),
            Err(super::SilentRefreshError::Busy)
        ));
        drop(file);
        let owner = tokio::time::timeout(std::time::Duration::from_secs(3), binding.pair.lock())
            .await
            .expect("the busy credential read must release its owner");
        drop(owner);
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        server.verify().await;
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn admitted_owner_requires_the_selected_bearer_and_never_borrows_for_env() {
        let _credentials = crate::tests::isolate_credentials();
        let _identity =
            cli_utils::install_cli_profile_identity_for_test("default", Some("owner")).unwrap();
        let mut creds = CredentialsFile::default();
        creds.profiles.insert(
            "default".into(),
            Profile {
                account_id: Some("owner".into()),
                access_token: Some("selected".into()),
                refresh_token: Some("refresh".into()),
                ..Default::default()
            },
        );
        save_credentials(&creds).unwrap();
        let server = wiremock::MockServer::start().await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        assert!(
            capture_admitted_auth_owner(&api, None, "selected")
                .await
                .is_some()
        );
        assert!(
            capture_admitted_auth_owner(&api, Some("default"), "selected")
                .await
                .is_some()
        );
        assert!(
            capture_admitted_auth_owner(&api, Some("other"), "selected")
                .await
                .is_none()
        );
        assert!(
            capture_admitted_auth_owner(&api, None, "unknown")
                .await
                .is_none()
        );
        // Even an expired environment bearer equal to a saved token must not
        // acquire refresh authority from the saved profile.
        struct RestoreEnv(Option<std::ffi::OsString>);
        impl Drop for RestoreEnv {
            fn drop(&mut self) {
                unsafe {
                    match self.0.take() {
                        Some(value) => std::env::set_var("ASTRA_ACCESS_TOKEN", value),
                        None => std::env::remove_var("ASTRA_ACCESS_TOKEN"),
                    }
                }
            }
        }
        let _env = RestoreEnv(std::env::var_os("ASTRA_ACCESS_TOKEN"));
        let expired = "eyJhbGciOiJub25lIn0.eyJleHAiOjF9.signature";
        creds.profiles.get_mut("default").unwrap().access_token = Some(expired.into());
        save_credentials(&creds).unwrap();
        unsafe {
            std::env::set_var("ASTRA_ACCESS_TOKEN", expired);
        }
        assert!(
            capture_admitted_auth_owner(&api, None, expired)
                .await
                .is_none()
        );
        assert!(server.received_requests().await.unwrap().is_empty());
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn native_admission_capture_is_read_only_even_inside_refresh_skew() {
        let _credentials = crate::tests::isolate_credentials();
        let root = tempfile::tempdir().unwrap();
        let store =
            astra_credentials::native::NativeStore::with_directory(root.path().join("native"));
        let server = wiremock::MockServer::start().await;
        let mut session = crate::cli::native_auth::test_session();
        session.environment.astra_url = server.uri();
        session.expires_at = astra_credentials::native::unix_now().unwrap() + 10;
        let (session, _) = store.publish(session).unwrap();
        let binding = crate::cli::native_auth::binding_for_test(store, session.clone());
        let _active = crate::cli::native_auth::install_active_for_test(binding.clone());
        let _identity = cli_utils::install_cli_profile_identity_for_test(
            &binding.profile_name(),
            Some(&session.astra_user_id),
        )
        .unwrap();
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        assert!(
            capture_admitted_auth_owner(&api, None, &session.access_token)
                .await
                .is_some()
        );
        assert!(
            capture_admitted_auth_owner(&api, None, "unknown")
                .await
                .is_none()
        );
        let wrong_endpoint =
            astra_thin_client::ThinClient::new("http://127.0.0.1:9", None).unwrap();
        assert!(
            capture_admitted_auth_owner(&wrong_endpoint, None, &session.access_token)
                .await
                .is_none()
        );
        assert!(
            server.received_requests().await.unwrap().is_empty(),
            "capture cannot rotate a token or probe another identity"
        );
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn presented_environment_bearer_stays_static_and_never_borrows_profile() {
        let _credentials = crate::tests::isolate_credentials();
        let _env = crate::test_utils::ProcessEnvGuard::remove("ASTRA_ACCESS_TOKEN");
        unsafe {
            std::env::set_var("ASTRA_ACCESS_TOKEN", "gateway-token");
        }
        let _identity =
            cli_utils::install_cli_profile_identity_for_test("default", Some("owner")).unwrap();
        let mut creds = CredentialsFile::default();
        creds.profiles.insert(
            "default".into(),
            Profile {
                account_id: Some("owner".into()),
                access_token: Some("profile-token".into()),
                refresh_token: Some("profile-refresh".into()),
                ..Default::default()
            },
        );
        save_credentials(&creds).unwrap();
        let server = wiremock::MockServer::start().await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let owner = cli_utils::cli_owner_auth_snapshot();
        let auth = super::capture_presented_auth(Some("default"), &owner).unwrap();
        assert_eq!(
            auth.access_token(&api, None).await.as_deref(),
            Some("gateway-token")
        );
        assert!(
            auth.access_token(&api, Some("gateway-token"))
                .await
                .is_none()
        );
        assert!(server.received_requests().await.unwrap().is_empty());
    }
}
