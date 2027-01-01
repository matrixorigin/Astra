use super::*;
use crate::server::run::lifecycle::AgenticRunLifecycleService;

mod core;
mod runtime;

#[cfg(test)]
pub(super) use runtime::default_agent_profile_registry;

struct RuntimeWiring {
    matrix_rt: Arc<crate::matrix_cloud_runtime::MatrixCloudRuntime>,
    run_lifecycle: AgenticRunLifecycleService,
    delegation_engine: Arc<crate::server::delegation::engine::DelegationEngine>,
    resource_governor: std::sync::Arc<dyn astra_services::resource_governor::ResourceGovernor>,
}

/// Build the same [`AppState`] as production `astra-server` (MatrixOne, auth, durable runs).
///
/// Intended for **ignored** integration tests (`ASTRA_TEST_DB_IT=1`) that hit real HTTP
/// routes and assert database rows. Load `.env` / secrets the same way as local server startup.
pub async fn build_server_state(
    settings: AppSettings,
) -> Result<AppState, Box<dyn std::error::Error>> {
    let uc_provider = settings
        .uc_native
        .clone()
        .map(astra_services::auth::uc::UcNativeProvider::new)
        .transpose()?;
    ensure_core_schema(&settings.matrixone, &settings.database_bootstrap_catalog).await?;
    // Keep a small, bounded control-plane reservation inside the configured
    // total. Long-running runs and background persistence use the general pool;
    // auth/health retain a lane even when that pool is temporarily saturated.
    let control_max = control_pool_max_connections(settings.matrixone.db_pool_max_connections);
    let shared_max = settings
        .matrixone
        .db_pool_max_connections
        .saturating_sub(control_max)
        .max(1);
    let shared_settings = pool_settings_with_limit(&settings.matrixone, shared_max);
    let shared_pool = SharedPool::new(&shared_settings).await?;
    let control_pool = if control_max == 0 {
        None
    } else {
        Some(SharedPool::new(&pool_settings_with_limit(&settings.matrixone, control_max)).await?)
    };

    let shared_encryptor = Arc::new(
        FernetTokenEncryptor::from_key(settings.token_encryption_key.as_deref())
            .map_err(Box::<dyn std::error::Error>::from)?,
    );
    let auth_service = core::build_auth_service(
        &settings,
        &shared_pool,
        control_pool.as_ref(),
        &shared_encryptor,
        uc_provider.clone(),
    )?;

    let mut state = core::build_core_state(
        &settings,
        &shared_pool,
        control_pool.as_ref(),
        &shared_encryptor,
        auth_service,
        uc_provider,
    );
    state.run_observation_peers = super::session::run_observation::Peers::configured(
        core::derive_runtime_subkey(&settings.runtime_root_secret, b"run-observation-peer"),
    )?;
    let memoria_port = runtime::build_memoria_port(&settings, &state);
    let state = core::install_turn_persistence_services(state, &settings, &shared_pool);
    let state =
        core::install_admin_services(state, &settings, &shared_pool, control_pool.as_ref())?;
    let state = core::install_execution_services(state, &shared_pool)?;
    let inline_memory = state
        .auth_service
        .memoria_credentials()
        .and_then(|resolver| resolver.provider.inline_memory().cloned());
    let state = match inline_memory {
        Some(memory) => state.with_inline_memory(memory),
        None if settings.memoria.is_inline() => {
            return Err("inline memory was selected but not installed".into());
        }
        None => state
            .with_memoria_config(
                settings.memoria.base_url.clone(),
                settings.memoria.master_key.clone(),
            )
            .with_self_hosted_memoria_fallback(
                settings.memoria.allows_self_hosted_master_fallback(),
            ),
    };

    let wiring = runtime::build_runtime_wiring(
        &settings,
        &shared_pool,
        &shared_encryptor,
        &state,
        memoria_port,
    )
    .await?;
    let matrix_rt = Arc::clone(&wiring.matrix_rt);

    let artifact_signing_secret =
        core::derive_runtime_subkey(&settings.runtime_root_secret, b"artifact-signing")
            .iter()
            .fold(String::with_capacity(64), |mut encoded, byte| {
                use std::fmt::Write;
                write!(&mut encoded, "{byte:02x}").expect("writing to a String cannot fail");
                encoded
            });

    let run_lifecycle = Arc::new(wiring.run_lifecycle);
    let lifecycle_owner = Arc::downgrade(&run_lifecycle);
    let delegation_engine = Arc::new(
        wiring
            .delegation_engine
            .as_ref()
            .clone()
            .with_supervisor_resolver(Arc::new(move |user_id, session_id| {
                let lifecycle_owner = lifecycle_owner.clone();
                Box::pin(async move {
                    let lifecycle = lifecycle_owner
                        .upgrade()
                        .ok_or_else(|| "run lifecycle owner is unavailable".to_string())?;
                    Ok(lifecycle
                        .delegation_child_supervisor(&user_id, &session_id)
                        .await)
                })
            })),
    );
    let state = state
        .with_artifact_signing_secret(artifact_signing_secret)
        .with_run_lifecycle_service(run_lifecycle)
        .with_delegation_engine(delegation_engine)
        .with_resource_governor(Arc::clone(&wiring.resource_governor))
        .with_auxiliary_pools(control_pool.into_iter().collect());
    let state = state.with_matrix_cloud_runtime(Some(matrix_rt));
    Ok(state)
}

/// Reserve at most four connections, or roughly five percent of a smaller
/// configured pool, for control-plane work. A pool below four connections is
/// left intact rather than creating a second pool that would exceed the
/// operator's explicit total.
fn control_pool_max_connections(total: u32) -> u32 {
    (total / 20).clamp(0, 4)
}

fn pool_settings_with_limit(
    base: &astra_core::MatrixOneSettings,
    max_connections: u32,
) -> astra_core::MatrixOneSettings {
    let mut settings = base.clone();
    settings.db_pool_max_connections = max_connections.max(1);
    settings.db_pool_min_connections = settings
        .db_pool_min_connections
        .min(settings.db_pool_max_connections);
    settings
}

#[cfg(test)]
mod tests {
    use super::runtime::default_agent_profile_registry;
    use super::{control_pool_max_connections, pool_settings_with_limit};
    use astra_services::coordination::AgentTier;

    #[test]
    fn default_agent_profile_registry_registers_core_profiles() {
        let registry = default_agent_profile_registry();

        assert_eq!(registry.list().len(), 4);

        let orchestrator = registry.get("orchestrator").expect("orchestrator profile");
        assert_eq!(orchestrator.name, "Orchestrator");
        assert_eq!(orchestrator.tier, AgentTier::Orchestrator);
        assert!(orchestrator.can_delegate);

        let coder = registry.get("coder").expect("coder profile");
        assert_eq!(coder.tier, AgentTier::System);
        assert!(
            coder
                .allow_tools
                .as_ref()
                .unwrap()
                .iter()
                .any(|tool| tool == "write_file")
        );
        assert!(coder.skill_filter.is_empty());

        let reviewer = registry.get("reviewer").expect("reviewer profile");
        assert_eq!(
            reviewer.allow_tools.as_deref(),
            Some(["read_file".to_string(), "bash".to_string()].as_slice())
        );
        assert!(reviewer.skill_filter.is_empty());

        let writer = registry.get("writer").expect("writer profile");
        assert_eq!(writer.tier, AgentTier::User);
        assert!(!writer.can_delegate);

        // Builtin target scopes remain explicit configuration, not a tier
        // exception inside the shared delegation authorization contract.
        for source in registry.list() {
            for target in registry.list() {
                let expected = match source.agent_id.as_str() {
                    "orchestrator" => target.agent_id != "orchestrator",
                    "coder" | "reviewer" => target.agent_id == "writer",
                    _ => false,
                };
                assert_eq!(
                    source.can_delegate_to_agent(target),
                    expected,
                    "{} -> {}",
                    source.agent_id,
                    target.agent_id
                );
            }
            let other = astra_services::coordination::AgentProfile::new(
                "unselected",
                "Unselected",
                AgentTier::User,
            );
            assert!(!source.can_delegate_to_agent(&other));
        }
    }

    #[test]
    fn control_pool_reservation_stays_inside_configured_total() {
        assert_eq!(control_pool_max_connections(1), 0);
        assert_eq!(control_pool_max_connections(19), 0);
        assert_eq!(control_pool_max_connections(20), 1);
        assert_eq!(control_pool_max_connections(80), 4);
        assert_eq!(control_pool_max_connections(u32::MAX), 4);
    }

    #[test]
    fn pool_settings_limit_never_leaves_min_above_max() {
        let mut base = astra_core::MatrixOneSettings::default();
        base.db_pool_min_connections = 10;
        let limited = pool_settings_with_limit(&base, 4);
        assert_eq!(limited.db_pool_max_connections, 4);
        assert_eq!(limited.db_pool_min_connections, 4);
    }
}
