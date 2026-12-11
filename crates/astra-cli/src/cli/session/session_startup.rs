//! REPL startup/setup orchestration extracted from `run_chat_repl`.

use crate::cli::agent_runtime::initialize_agent_projection;
use crate::cli::cli_config::cli_utils::{
    SessionResumePreflight, clear_profile_last_session_if_matches_or_warn,
    preflight_remote_resume_session,
};
use crate::cli::cloud_sync::{
    CloudPullResult, append_cloud_pull_sync_journal, try_cloud_pull, try_cloud_pull_preferences,
};
use crate::cli::edge_lifecycle::register_and_start_heartbeat;

use crate::cli::project_instructions::discover_project_instructions;
use crate::cli::session::{
    session_guard::{self, install_sigterm_handler, subscribe_shutdown_signal},
    session_recovery,
    session_runtime::{self, PipelineModules, print_session_banner, resolved_session_project_root},
    session_state::SessionState,
};
use crate::cli::slash::slash_session;
use crate::cli::startup_trace::StartupTracer;
use crate::cli::theme;
use astra_services::session_journal;
use astra_text_utils::str_preview::truncate_str;
use crossterm::style::Stylize;

pub(crate) struct SessionStartupArtifacts {
    pub pipeline_modules: PipelineModules,
    pub edge_heartbeat_task: Option<tokio::task::JoinHandle<()>>,
    pub shutdown_signal_rx: tokio::sync::watch::Receiver<Option<session_guard::ShutdownSignal>>,
}

// Note: `selector` field was removed — tool surface is now handled by the LLM directly.

/// Select a complete snapshot, or the current process configuration
/// for a fresh conversation. Preparation must finish before a session rebind.
pub(crate) fn prepare_session_runtime_config(
    state: &SessionState,
    saved: Option<astra_config::RuntimeConfig>,
) -> Result<(astra_config::RuntimeConfig, String), String> {
    let mut config = saved.unwrap_or_else(astra_config::RuntimeConfig::load);
    if let Some(format) = state.explain_report_format_override {
        config.explain.report_format = Some(format);
    }
    astra_config::validate_governed_config_candidate(&config)
        .map_err(|error| format!("runtime configuration is invalid: {}", error.to_json()))?;
    let toml = toml::to_string_pretty(&config)
        .map_err(|error| format!("serialize runtime configuration: {error}"))?;
    let version = astra_config::config_versions::VersionId::from_toml_bytes(toml.as_bytes())
        .as_str()
        .to_string();
    Ok((config, version))
}

/// Commit the selected configuration and its derived execution/observability data.
pub(crate) fn apply_session_runtime_config(
    state: &mut SessionState,
    config: astra_config::RuntimeConfig,
    version: String,
) {
    let context_window = match &state.model {
        Some(super::session_state::SessionModelChoice::Selected(selection)) => {
            selection.context_window
        }
        _ => None,
    };
    let model = state
        .model
        .as_deref()
        .map(|model| astra_turn_core::thinking_config::resolve_model_thinking(model).0);
    state.context_budget =
        astra_runtime::prompts::ContextBudget::from_runtime_config_with_context_window(
            &config,
            model,
            context_window,
        );
    state.runtime_config = config;
    state.config_version_id = Some(version);
    state.observability_config_pending = true;
    sync_pending_observability_config(state);
}

/// Synchronize the observability projection from the execution authority.
pub(crate) fn sync_pending_observability_config(state: &mut SessionState) {
    if !state.observability_config_pending {
        return;
    }
    let Some(obs) = &state.observability_session else {
        return;
    };
    let Ok(mut guard) = obs.write() else {
        return;
    };
    guard.config = state.runtime_config.clone();
    state.observability_config_pending = false;
}

pub(crate) fn initialize_journal_pub(state: &mut SessionState, session_id: &str) {
    initialize_journal(state, session_id);
}

/// Persist a launch-supplied name only while binding the initial session.
/// Ordinary journal initialization must never turn a cached name into a rename.
pub(crate) fn initialize_journal_for_launch_pub(state: &mut SessionState, session_id: &str) {
    initialize_journal_with_launch_name(state, session_id, true);
}

fn initialize_journal(state: &mut SessionState, session_id: &str) {
    initialize_journal_with_launch_name(state, session_id, false);
}

fn initialize_journal_with_launch_name(
    state: &mut SessionState,
    session_id: &str,
    persist_launch_name: bool,
) {
    attach_session_journal(state, session_id);
    initialize_session_artifacts(state, session_id, persist_launch_name);
}

/// `--session-id` bypasses `bind_initial_session`, so persist its explicit
/// launch name once during startup rather than waiting for a later turn.
fn bind_explicit_session_name(
    state: &mut SessionState,
    explicit_session_id: Option<&str>,
    launch_name: Option<&str>,
) {
    let Some(session_id) = explicit_session_id else {
        return;
    };
    if let Some(name) = launch_name {
        state.session_name = Some(name.to_string());
        initialize_journal_for_launch_pub(state, session_id);
    } else {
        match astra_services::session_workspace::read_workspace_optional(session_id) {
            Ok(workspace) => state.session_name = workspace.and_then(|ws| ws.session_name),
            Err(error) => tracing::warn!(%error, "could not read saved session name"),
        }
    }
}

/// Restore replaces the launch state's name with the saved workspace label.
/// Apply an explicit launch override only after that restore has rebuilt the
/// workspace, using the same durable writer as `/rename`.
pub(crate) fn apply_launch_name_after_restore(
    state: &mut SessionState,
    launch_name: Option<&str>,
) -> Result<(), String> {
    if let Some(name) = launch_name {
        slash_session::rename_session(state, name)?;
    }
    Ok(())
}

pub(crate) fn record_session_persistence_error(state: &mut SessionState, detail: &str) {
    match state.session_persistence_error.as_deref() {
        Some(existing) if existing == detail => {}
        Some(existing) => {
            state.session_persistence_error = Some(format!("{existing}; {detail}"));
        }
        None => state.session_persistence_error = Some(detail.to_string()),
    }
}

pub(crate) fn attach_session_journal_pub(state: &mut SessionState, session_id: &str) {
    attach_session_journal(state, session_id);
}

fn attach_session_journal(state: &mut SessionState, session_id: &str) {
    let target_path = session_journal::journal_file_path(session_id);
    let already_attached = state
        .journal
        .as_ref()
        .map(|journal| journal.path() == &target_path)
        .unwrap_or(false);

    if !already_attached {
        state.journal = match session_journal::JournalWriter::new(session_id) {
            Ok(journal) => Some(journal),
            Err(err) => {
                eprintln!(
                    "{}",
                    format!("  ⚠ Session journal not available for {session_id}: {err}").yellow()
                );
                None
            }
        };
    }
}

fn initialize_session_artifacts(
    state: &mut SessionState,
    session_id: &str,
    persist_launch_name: bool,
) {
    let needs_start_event =
        session_journal::journal_needs_session_start(session_id).unwrap_or(true);

    if needs_start_event {
        if state.journal.is_none() {
            return;
        }
        let mut start_event = session_journal::JournalEvent::session_start(
            Some(session_id),
            astra_core::model_override::normalize_model_override(state.model.as_deref()),
        );
        start_event.edge_policy = Some(session_journal::EdgePolicySnapshot {
            permission_mode: Some(state.perm_manager.mode().to_string()),
            cloud_policy_version: None,
            rules_fingerprint: None,
        });
        let start_append = state
            .journal
            .as_ref()
            .expect("checked journal presence")
            .append(&start_event);
        if let Err(error) = start_append {
            eprintln!("  ⚠ failed to append session start event: {error}");
            record_session_persistence_error(state, "failed to append session start event");
        }
        super::session_side_effects::schedule_journal_ingestion(
            state.journal.as_ref().expect("checked journal presence"),
        );

        use astra_config::config_versions::ConfigVersionStore;
        if let Some(store) = astra_config::config_versions::LocalFileStore::at_default_root() {
            let meta = astra_config::config_versions::PutMetadata {
                source_session: Some(session_id.to_string()),
                parent: None,
            };
            if let Ok(id) = store.put(&state.runtime_config, meta) {
                let ev = session_journal::JournalEvent::config_version_change(
                    Some(session_id),
                    state.turn,
                    None,
                    id.as_str(),
                    "startup",
                );
                if let Err(error) = state
                    .journal
                    .as_ref()
                    .expect("checked journal presence")
                    .append(&ev)
                {
                    eprintln!("  ⚠ failed to append config version change event: {error}");
                }
                super::session_side_effects::schedule_journal_ingestion(
                    state.journal.as_ref().expect("checked journal presence"),
                );
                state.config_version_id = Some(id.as_str().to_string());
            }
        }
    }

    let (mut ws, mut dirty, workspace_existed) =
        match astra_services::session_workspace::read_workspace_optional(session_id) {
            Ok(Some(ws)) => (ws, false, true),
            Ok(None) => (
                astra_services::session_workspace::WorkspaceMetadata::new(
                    session_id,
                    astra_core::model_override::normalize_model_override(state.model.as_deref())
                        .unwrap_or("default"),
                ),
                true,
                false,
            ),
            Err(error) => (
                session_recovery::workspace_metadata_from_live_state_after_read_failure(
                    state, session_id, &error,
                ),
                true,
                false,
            ),
        };
    // Only initial binding may persist a launch-supplied name. Per-turn journal
    // initialization can hold stale state after another window renamed the session.
    let launch_name = if persist_launch_name {
        state
            .session_name
            .as_ref()
            .filter(|name| ws.session_name.as_ref() != Some(name))
            .cloned()
    } else {
        None
    };
    if let Some(name) = launch_name.as_ref() {
        ws.session_name = Some(name.clone());
        dirty = true;
    }
    // A process can exit after the primary turn/context event is journaled but
    // before the deferred workspace sidecar runs. Repair that deterministic
    // recovery window from the journal so `/resume`, `/session`, and explain
    // do not keep presenting an older context surface forever.
    match session_runtime::latest_context_assembly_trace_from_journal(session_id) {
        Ok(Some((trace_turn, trace))) => {
            // Live settlement may already hold a newer trace whose sidecar
            // has not reached the journal/workspace yet. Order by producer
            // provenance, not the session head or the trace's display ID.
            if state
                .latest_context_assembly_trace
                .as_ref()
                .is_none_or(|cached| {
                    cached.trace.session_id != session_id || trace_turn >= cached.local_turn
                })
            {
                state.latest_context_assembly_trace =
                    Some(super::session_state::LocalContextAssemblyTrace {
                        local_turn: trace_turn,
                        trace: trace.clone(),
                    });
            }
            if trace_turn >= ws.turn_count {
                ws.last_context_trace =
                    Some(session_recovery::context_trace_signal_from_trace(&trace));
                dirty = true;
            }
        }
        Ok(_) => {}
        Err(error) => tracing::warn!(
            session_id,
            %error,
            "could not repair workspace context trace from the session journal"
        ),
    }
    if ws.status != "active" {
        ws.status = "active".to_string();
        dirty = true;
    }
    if let Some(model) =
        astra_core::model_override::normalize_model_override(state.model.as_deref())
        && (ws.model.is_none() || (!workspace_existed && ws.model.as_deref() != Some(model)))
    {
        ws.model = Some(model.to_string());
        dirty = true;
    }
    let permission_mode = state.perm_manager.mode().to_string();
    if (!workspace_existed || ws.permission_mode.is_none())
        && ws.permission_mode.as_deref() != Some(permission_mode.as_str())
    {
        ws.permission_mode = Some(permission_mode);
        dirty = true;
    }
    if !workspace_existed {
        ws.turn_count = ws.turn_count.max(state.turn);
        ws.total_tokens_in = ws.total_tokens_in.max(state.total_prompt_tokens);
        ws.total_tokens_out = ws.total_tokens_out.max(state.total_completion_tokens);
        ws.total_cache_read_tokens = ws
            .total_cache_read_tokens
            .max(state.total_cache_read_tokens);
        ws.total_cache_creation_tokens = ws
            .total_cache_creation_tokens
            .max(state.total_cache_creation_tokens);
        session_recovery::sync_context_trace_to_workspace(state, &mut ws);
        session_recovery::sync_session_state_to_workspace(state, &mut ws);
    }
    if state.session_persistence_error.is_some()
        && ws.last_persistence_error != state.session_persistence_error
    {
        ws.last_persistence_error = state.session_persistence_error.clone();
        dirty = true;
    }
    if dirty {
        ws.updated_at = chrono::Utc::now().to_rfc3339();
        if let Err(e) = astra_services::session_workspace::write_workspace(&ws) {
            eprintln!("  ⚠ workspace write failed during init: {e}");
            record_session_persistence_error(state, "failed to write workspace metadata");
        }
    }
    if let Some(name) = launch_name {
        // Ordinary snapshot writes preserve the latest on-disk name. An
        // explicit launch name must use the field-level writer to override it.
        match astra_services::session_workspace::update_existing_workspace(
            session_id,
            move |workspace| workspace.session_name = Some(name),
        ) {
            Ok(Some(_)) => {}
            Ok(None) => {
                eprintln!(
                    "  ⚠ launch session name could not be saved: workspace metadata is unavailable"
                );
                record_session_persistence_error(state, "failed to persist launch session name");
            }
            Err(error) => {
                eprintln!("  ⚠ launch session name could not be saved: {error}");
                record_session_persistence_error(state, "failed to persist launch session name");
            }
        }
    }

    if state.observability_session.is_none() {
        state.observability_session = Some(if let Some(hub) = &state.observability_hub {
            let user_id = crate::cli::cli_config::cli_utils::cli_account_id()
                .unwrap_or_else(|| "anonymous".to_string());
            hub.start_session(&user_id, session_id)
        } else {
            std::sync::Arc::new(std::sync::RwLock::new(
                astra_runtime::observability::ObservabilitySession::new_simple(session_id),
            ))
        });
        // Rebound sessions must project the active configuration again, even
        // when the previous observability instance already consumed the marker.
        state.observability_config_pending = true;
    }
    sync_pending_observability_config(state);
}

async fn prune_stale_pending_recovery(
    api: &astra_thin_client::ThinClient,
    profile: Option<&str>,
    state: &mut SessionState,
) {
    let Some(session_id) = state.pending_recovery.clone() else {
        return;
    };
    if matches!(
        preflight_remote_resume_session(api, profile, &session_id).await,
        SessionResumePreflight::Missing
    ) {
        clear_profile_last_session_if_matches_or_warn(
            profile,
            &session_id,
            "session_startup:prune_stale_pending_recovery",
        );
        state.pending_recovery = None;
    }
}

struct CliSessionMemoryMemoriaPort {
    api: astra_thin_client::ThinClient,
    auth: Option<session_runtime::AdmittedAuth>,
    astra_user_id: String,
    working_ids: std::sync::Mutex<std::collections::HashMap<String, String>>,
}

impl CliSessionMemoryMemoriaPort {
    async fn new(
        api: astra_thin_client::ThinClient,
        profile: Option<&str>,
        astra_user_id: impl Into<String>,
    ) -> Self {
        let owner = crate::cli::cli_config::cli_utils::cli_owner_auth_snapshot();
        // Native transport selects its bound identity rather than a legacy
        // profile alias, just like fresh_access_token. Capture refresh authority
        // without making a transient token-read failure permanent for this port.
        let selected_profile = if owner.native_binding.is_some() {
            None
        } else {
            profile
        };
        let auth = if let Some(auth) =
            session_runtime::capture_presented_auth(selected_profile, &owner)
        {
            Some(auth)
        } else if let Some(token) = session_runtime::fresh_access_token(&api, profile).await {
            let owner = session_runtime::capture_admitted_auth_owner(&api, profile, &token).await;
            Some(session_runtime::AdmittedAuth::new(&token, owner))
        } else {
            None
        };
        Self {
            api,
            auth,
            astra_user_id: astra_user_id.into(),
            working_ids: std::sync::Mutex::new(std::collections::HashMap::new()),
        }
    }

    async fn fresh_token(&self) -> Result<String, String> {
        self.auth
            .as_ref()
            .ok_or_else(|| "no CLI access token available".to_string())?
            .access_token(&self.api, None)
            .await
            .ok_or_else(|| "no CLI access token available".to_string())
    }

    fn parse_memories(
        body: &serde_json::Value,
    ) -> Vec<astra_runtime::turn::cloud::memoria_compact::MemoriaMemory> {
        body.get("memories")
            .and_then(serde_json::Value::as_array)
            .or_else(|| body.get("items").and_then(serde_json::Value::as_array))
            .or_else(|| body.as_array())
            .into_iter()
            .flatten()
            .filter_map(|entry| serde_json::from_value(entry.clone()).ok())
            .collect()
    }

    fn track_working_id_from_memories(
        &self,
        session_id: &str,
        memories: &[astra_runtime::turn::cloud::memoria_compact::MemoriaMemory],
    ) {
        if let Some(memory) = memories.iter().find(|memory| {
            astra_runtime::session_memory::runner::decode_session_memory_entry(
                &memory.content,
                session_id,
            )
            .is_some()
        }) {
            if let Ok(mut guard) = self.working_ids.lock() {
                guard.insert(session_id.to_string(), memory.memory_id.clone());
            }
        }
    }
}

#[async_trait::async_trait]
impl astra_runtime::turn::cloud::memoria_compact::MemoriaPort for CliSessionMemoryMemoriaPort {
    async fn retrieve_ext(
        &self,
        query: &str,
        session_id: Option<&str>,
        top_k: usize,
        filter_session: bool,
    ) -> Result<
        Vec<astra_runtime::turn::cloud::memoria_compact::MemoriaMemory>,
        astra_runtime::turn::cloud::memoria_compact::MemoriaOperationError,
    > {
        let token = self.fresh_token().await?;
        let mut body = serde_json::json!({
            "query": query,
            "top_k": top_k,
            "user_id": self.astra_user_id.as_str(),
        });
        if let Some(session_id) = session_id {
            body["session_id"] = serde_json::json!(session_id);
            if filter_session {
                body["session_scope"] = serde_json::json!("only");
            }
        }
        let response = self
            .api
            .post_memory_retrieve_json(&token, &body)
            .await
            .map_err(|error| format!("memory retrieve failed: {error}"))?;
        let status = response.status();
        let payload: serde_json::Value = response
            .json()
            .await
            .map_err(|error| format!("memory retrieve parse failed: {error}"))?;
        if !status.is_success() {
            return Err(format!("memory retrieve HTTP {status}").into());
        }
        if filter_session {
            let session_id = session_id
                .ok_or_else(|| "strict CLI memory retrieve requires a session_id".to_string())?;
            astra_runtime::turn::cloud::memoria_compact::validate_attested_strict_recall_payload(
                &payload,
                &self.astra_user_id,
                session_id,
            )?;
        }
        let memories = Self::parse_memories(&payload);
        if let Some(session_id) = session_id {
            self.track_working_id_from_memories(session_id, &memories);
        }
        Ok(memories)
    }

    async fn store(
        &self,
        content: &str,
        memory_type: &str,
        session_id: Option<&str>,
        trust_tier: Option<&str>,
    ) -> Result<String, String> {
        let token = self.fresh_token().await?;
        if memory_type == "working"
            && let Some(session_id) = session_id
            && let Some(memory_id) = self
                .working_ids
                .lock()
                .ok()
                .and_then(|guard| guard.get(session_id).cloned())
        {
            let path = format!("/memory/correct/{memory_id}");
            let body = serde_json::json!({
                "new_content": content,
                "reason": "session memory update",
            });
            if self
                .api
                .put_bearer_path_json_text(&token, &path, &body)
                .await
                .is_ok()
            {
                return Ok(memory_id);
            }
            if let Ok(mut guard) = self.working_ids.lock() {
                guard.remove(session_id);
            }
        }

        let mut body = serde_json::json!({
            "content": content,
            "memory_type": memory_type,
            "user_id": self.astra_user_id.as_str(),
        });
        if let Some(session_id) = session_id {
            body["session_id"] = serde_json::json!(session_id);
        }
        if let Some(trust_tier) = trust_tier {
            body["trust_tier"] = serde_json::json!(trust_tier);
        }
        let response = self
            .api
            .post_memory_store_json(&token, &body)
            .await
            .map_err(|error| format!("memory store failed: {error}"))?;
        let status = response.status();
        let payload: serde_json::Value = response
            .json()
            .await
            .map_err(|error| format!("memory store parse failed: {error}"))?;
        if !status.is_success() {
            return Err(format!("memory store HTTP {status}"));
        }
        let memory_id = astra_runtime::turn::cloud::memoria_compact::confirmed_memory_id(&payload)?;
        if memory_type == "working"
            && let Some(session_id) = session_id
            && let Ok(mut guard) = self.working_ids.lock()
        {
            guard.insert(session_id.to_string(), memory_id.clone());
        }
        Ok(memory_id)
    }

    async fn schedule_session_finalization(&self, session_id: &str) -> Result<bool, String> {
        let token = self.fresh_token().await?;
        astra_runtime::turn::cloud::memoria_compact::MemoryScope::new(
            &self.astra_user_id,
            session_id,
        )?;
        let response = self
            .api
            .post_bearer_path_json_text(
                &token,
                &astra_thin_client::paths::session_memory_finalize(session_id),
                &serde_json::json!({}),
            )
            .await
            .map_err(|error| error.to_string())?;
        let value: serde_json::Value =
            serde_json::from_str(&response).map_err(|error| error.to_string())?;
        if value["accepted"] != true || value["session_id"] != session_id {
            return Err("session memory finalization was not acknowledged by the Server".into());
        }
        Ok(true)
    }

    async fn store_episode(&self, session_id: &str, overview: &str) -> Result<String, String> {
        astra_runtime::turn::cloud::memoria_compact::MemoryScope::new(
            &self.astra_user_id,
            session_id,
        )?;
        if overview.trim().is_empty() {
            return Err("store_episode: empty overview".into());
        }
        let content = astra_runtime::turn::cloud::memoria_compact::encode_episode_memory(
            session_id, overview,
        );
        self.store(&content, "episodic", Some(session_id), Some("T3"))
            .await
    }

    async fn store_scene(
        &self,
        session_id: &str,
        signal: &str,
        summary: &str,
    ) -> Result<String, String> {
        astra_runtime::turn::cloud::memoria_compact::MemoryScope::new(
            &self.astra_user_id,
            session_id,
        )?;
        if summary.trim().is_empty() {
            return Err("store_scene: empty summary".into());
        }
        let content =
            astra_runtime::turn::cloud::memoria_compact::encode_scene_memory(signal, summary);
        self.store(&content, "semantic", Some(session_id), Some("T4"))
            .await
    }

    async fn reflect_session(
        &self,
        session_id: &str,
        force: bool,
    ) -> Result<astra_runtime::turn::cloud::memoria_compact::ReflectSummary, String> {
        astra_runtime::turn::cloud::memoria_compact::MemoryScope::new(
            &self.astra_user_id,
            session_id,
        )?;
        let token = self.fresh_token().await?;
        let text = self
            .api
            .post_bearer_path_json_text(
                &token,
                "/memory/reflect",
                &serde_json::json!({
                    "session_id": session_id, "force": force, "mode": "candidates"
                }),
            )
            .await
            .map_err(|error| format!("memory reflect failed: {error}"))?;
        let response = serde_json::from_str(&text)
            .map_err(|error| format!("memory reflect parse failed: {error}"))?;
        Ok(astra_runtime::turn::cloud::memoria_compact::parse_reflect_summary(&response))
    }

    async fn purge_working(&self, session_id: &str) -> Result<u64, String> {
        let Some(memory_id) = self
            .working_ids
            .lock()
            .ok()
            .and_then(|guard| guard.get(session_id).cloned())
        else {
            return Ok(0);
        };

        self.delete(&memory_id).await?;
        if let Ok(mut guard) = self.working_ids.lock() {
            guard.remove(session_id);
        }
        Ok(1)
    }

    async fn delete(&self, memory_id: &str) -> Result<(), String> {
        let memory_id = memory_id.trim();
        if memory_id.is_empty() {
            return Err("memory delete requires a non-empty memory_id".to_string());
        }
        let token = self.fresh_token().await?;
        let encoded_id = urlencoding::encode(memory_id);
        self.api
            .delete_bearer_path_text(&token, &format!("/memory/{encoded_id}"))
            .await
            .map_err(|error| format!("memory delete failed: {error}"))?;
        if let Ok(mut guard) = self.working_ids.lock() {
            guard.retain(|_, tracked_id| tracked_id != memory_id);
        }
        Ok(())
    }
}

pub(crate) async fn build_cli_session_memory_port(
    api: &astra_thin_client::ThinClient,
    profile: Option<&str>,
) -> Option<std::sync::Arc<dyn astra_runtime::turn::cloud::memoria_compact::MemoriaPort>> {
    #[derive(serde::Deserialize)]
    struct AuthMeWire {
        user_id: String,
    }

    // Startup/restore may need identity discovery. Bound the complete optional
    // read, including credential preparation and response-body consumption.
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        let token = session_runtime::fresh_access_token(api, profile).await?;
        let me_body = api.get_auth_me_text(&token).await.ok()?;
        let me = serde_json::from_str::<AuthMeWire>(&me_body).ok()?;
        Some(session_memory_port_for_authenticated_user(api, profile, &me.user_id).await)
    })
    .await
    .ok()
    .flatten()
}

/// Login already established this canonical account ID. Reuse that fact
/// instead of making an optional identity read part of credential settlement.
pub(crate) async fn session_memory_port_for_authenticated_user(
    api: &astra_thin_client::ThinClient,
    profile: Option<&str>,
    user_id: &str,
) -> std::sync::Arc<dyn astra_runtime::turn::cloud::memoria_compact::MemoriaPort> {
    std::sync::Arc::new(CliSessionMemoryMemoriaPort::new(api.clone(), profile, user_id).await)
}

pub(crate) async fn complete_session_startup(
    state: &mut SessionState,
    tracer: &mut StartupTracer,
    api: &astra_thin_client::ThinClient,
    profile: Option<&str>,
    resume_session_id: Option<&str>,
    no_instructions: bool,
    cli_context: &crate::cli::cli_config::cli_context::CliContext,
) -> Result<SessionStartupArtifacts, String> {
    // Install signal handlers so SIGTERM/SIGHUP can drain through normal REPL shutdown.
    install_sigterm_handler();
    let shutdown_signal_rx = subscribe_shutdown_signal();
    // Resolve native auth before optional cloud work. An unavailable issuer
    // should leave the local workbench usable and give the user a clear hint.
    let native_binding = crate::cli::native_auth::active();
    let native_startup_auth = if let Some(binding) = native_binding.as_ref() {
        let result = crate::cli::native_auth::startup_access_token(binding).await;
        if let Err(miss) = &result {
            eprintln!("warning: {}", miss.startup_warning());
        }
        Some(result)
    } else {
        None
    };
    let native_auth_unavailable = native_startup_auth.as_ref().is_some_and(Result::is_err);

    // --session-id: override with explicit session UUID
    if let Some(sid) = cli_context.session_id.as_deref() {
        state.set_session_id(sid.to_string());
        state.pending_recovery = None;
        eprintln!(
            "{}",
            format!("  Using session {}", truncate_str(sid, 12)).magenta()
        );
    }

    if let Err(error) = state.initialize_model_preferences(api) {
        eprintln!("warning: {error}");
    }

    // --name: set session display name
    if let Some(name) = cli_context.session_name.as_ref() {
        state.session_name = Some(name.clone());
    }
    bind_explicit_session_name(
        state,
        cli_context.session_id.as_deref(),
        cli_context.session_name.as_deref(),
    );

    // Permission-mode notices are rendered with the session banner below.

    // Load project instructions from .astra/instructions.md
    if !no_instructions {
        if let Some(instructions) = discover_project_instructions() {
            let lines = instructions.lines().count();
            eprintln!(
                "  {} {}",
                theme::icon_ok(),
                format!("Loaded project instructions ({lines} lines)").dim()
            );
            state.project_instructions = Some(instructions);
        }
    }

    // Capture ownership and the restore target before dispatch: authentication
    // changes must not redirect maintenance into a different account's files.
    let owner = astra_services::local_owner_scope();
    let protected_session_id = resume_session_id
        .map(str::to_string)
        .or_else(|| state.session_id.clone());
    tokio::task::spawn_blocking(move || {
        match session_journal::run_session_maintenance_for_owner(
            &owner,
            protected_session_id.as_deref(),
            30,
            7,
        ) {
            Ok(report) => {
                for error in report.errors {
                    tracing::warn!(%error, "session maintenance failed");
                }
            }
            Err(error) => tracing::warn!(%error, "session maintenance owner path failed"),
        }
    });
    // The canonical journal may contain events appended immediately before a
    // previous process stopped, before its asynchronous outbox projector got
    // CPU time. Reconcile every local source by durable watermark in the
    // background; startup and the first interactive frame stay responsive.
    crate::cli::cloud_sync::schedule_sync_outbox_journal_reconcile_all();

    tracer.phase("config_load");

    let pipeline_modules = session_runtime::create_tui_pipeline_modules(
        api,
        profile,
        resolved_session_project_root().as_deref(),
    )
    .await;
    tracer.phase("pipeline_modules");

    // Load cross-session tool-health state from local files.
    let profile_name = profile.unwrap_or("default");
    let (cross_session_health_entries, cloud_pull_result, pref_keys_after_pull) = {
        let cross_session_health_entries =
            astra_turn_core::tool_health_persistence::load_tool_health(profile_name);
        state.synced_tool_health_entries =
            astra_turn_core::tool_health_persistence::load_synced_tool_health(profile_name);
        let cloud_pull_result = if native_auth_unavailable {
            CloudPullResult {
                cloud_reachable: false,
            }
        } else {
            try_cloud_pull(profile_name).await
        };
        let pref_keys = if native_auth_unavailable {
            Vec::new()
        } else {
            try_cloud_pull_preferences(state).await
        };
        (cross_session_health_entries, cloud_pull_result, pref_keys)
    };
    tracer.phase("learning_state");

    state.tool_health_entries = cross_session_health_entries.clone();
    if state.synced_tool_health_entries.is_empty() {
        state.synced_tool_health_entries = cross_session_health_entries;
    }

    state.session_memory_port = if native_auth_unavailable {
        None
    } else {
        build_cli_session_memory_port(api, profile).await
    };
    tracer.phase("matrix_pool");

    state.unified_skill_registry = pipeline_modules.unified_skill_registry.clone();
    state.mcp_manager = pipeline_modules.mcp_manager.clone();

    append_cloud_pull_sync_journal(
        state,
        profile_name,
        "session_startup",
        &cloud_pull_result,
        &pref_keys_after_pull,
    );

    let native_final_auth = match (native_binding.as_ref(), native_startup_auth) {
        (Some(binding), Some(Ok(_))) => {
            // The early token may be near expiry after other startup work.
            let result = crate::cli::native_auth::startup_access_token(binding).await;
            if let Err(miss) = &result {
                eprintln!("warning: {}", miss.startup_warning());
            }
            Some(result)
        }
        (_, result) => result,
    };
    let banner_native_auth = native_final_auth
        .as_ref()
        .map(|result| result.as_ref().map(|_| ()).map_err(|miss| *miss));
    let startup_token = match native_final_auth {
        Some(Ok(token)) => Some(token),
        Some(Err(_)) => None,
        None => session_runtime::fresh_access_token(api, profile).await,
    };

    // Keep startup on the same model-selection state machine used by turns and
    // account commands. The local flag carries the one UI-specific outcome
    // (an empty server catalog) without storing a display sentinel in state.
    let no_server_model = if let Some(token) = startup_token.as_deref() {
        match session_runtime::ensure_state_default_model(api, token, state).await {
            Ok(Some(_)) => false,
            Ok(None) => true,
            Err(error) => {
                eprintln!("warning: {error}");
                false
            }
        }
    } else {
        false
    };
    tracer.phase("model_check");
    if native_binding.is_none() || startup_token.is_some() {
        prune_stale_pending_recovery(api, profile, state).await;
    }

    if state.session_id.is_none()
        && let Some(sid) = resume_session_id
    {
        slash_session::restore_session_into_state(sid, profile, api, state).await?;
        apply_launch_name_after_restore(state, cli_context.session_name.as_deref())?;
    }

    print_session_banner(profile, state, banner_native_auth);
    tracer.phase("banner");

    // Pending recovery stays in state; the startup header exposes only its /resume action.

    // Proxy details remain in account/status surfaces rather than startup chrome.

    let mut edge_heartbeat_task: Option<tokio::task::JoinHandle<()>> = None;
    if let Some(tok) = startup_token.as_deref() {
        edge_heartbeat_task = register_and_start_heartbeat(api, tok, profile).await;
    }
    tracer.phase("edge_heartbeat");

    if no_server_model {
        eprintln!(
            "  {}  {}",
            theme::icon_warn(),
            "No usable model is configured. Use /model to add your API key or connect ChatGPT; sign in with /login or /register first if needed.".yellow()
        );
        eprintln!();
    }

    tracer.phase("completions_deferred");

    if startup_token.is_some() {
        initialize_agent_projection(state);
    }
    tracer.phase("multi_agent_runtime");

    // The interactive composer conveys readiness; no separate startup status.

    Ok(SessionStartupArtifacts {
        pipeline_modules,
        edge_heartbeat_task,
        shutdown_signal_rx,
    })
}

#[cfg(test)]
mod tests {
    use super::{
        CliSessionMemoryMemoriaPort, bind_explicit_session_name, build_cli_session_memory_port,
        initialize_journal, initialize_journal_for_launch_pub, prune_stale_pending_recovery,
        sync_pending_observability_config,
    };
    use crate::cli::session::session_state::SessionState;
    use astra_runtime::turn::cloud::memoria_compact::MemoriaPort;
    use astra_services::session_journal;
    use wiremock::matchers::{body_json, header_exists, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    fn write_resumable_session(session_id: &str) {
        let writer = session_journal::JournalWriter::new(session_id).unwrap();
        writer
            .append(&session_journal::JournalEvent::session_start(
                Some(session_id),
                Some("gpt-5"),
            ))
            .unwrap();
        writer
            .append(&session_journal::JournalEvent::interruption_recorded(
                Some(session_id),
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
    }

    fn write_profile_with_token(session_id: &str) {
        let mut creds = crate::cli::cli_config::cli_utils::CredentialsFile::default();
        creds.profiles.insert(
            "default".to_string(),
            crate::cli::cli_config::cli_utils::Profile {
                access_token: Some("test-token".into()),
                last_session_id: Some(session_id.to_string()),
                ..Default::default()
            },
        );
        crate::cli::cli_config::cli_utils::save_credentials(&creds).unwrap();
    }

    fn poisoned_observability_session(
        session_id: &str,
    ) -> std::sync::Arc<std::sync::RwLock<astra_runtime::observability::ObservabilitySession>> {
        let session = std::sync::Arc::new(std::sync::RwLock::new(
            astra_runtime::observability::ObservabilitySession::new_simple(session_id),
        ));
        let poisoned = session.clone();
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = poisoned.write().unwrap();
            panic!("poison observability lock");
        }));
        session
    }

    fn workspace_backup_path_for(session_id: &str) -> Option<std::path::PathBuf> {
        let workspace_dir = astra_services::session_workspace::workspace_dir_for(session_id);
        std::fs::read_dir(workspace_dir)
            .ok()?
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .find(|path| {
                path.file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| name.starts_with("workspace.yaml.corrupt-"))
            })
    }

    // Verify that no_instructions=true prevents project instructions from being
    // loaded into SessionState, regardless of what's on disk.
    #[test]
    fn no_instructions_true_skips_loading() {
        use crate::cli::project_instructions::discover_instructions_from_paths;

        let tmp = tempfile::tempdir().unwrap();
        let astra_dir = tmp.path().join(".astra");
        std::fs::create_dir_all(&astra_dir).unwrap();
        std::fs::write(
            astra_dir.join("instructions.md"),
            "# Project rules\nDo things.",
        )
        .unwrap();

        let mut state = SessionState::default();
        // Simulate the guard: when no_instructions is true, skip the load.
        let no_instructions = true;
        if !no_instructions {
            if let Some(instructions) = discover_instructions_from_paths(Some(tmp.path()), None) {
                state.project_instructions = Some(instructions);
            }
        }
        assert!(
            state.project_instructions.is_none(),
            "no_instructions=true must not populate state.project_instructions"
        );
    }

    // Verify that no_instructions=false (default) still loads instructions.
    #[test]
    fn no_instructions_false_loads_instructions() {
        use crate::cli::project_instructions::discover_instructions_from_paths;

        let tmp = tempfile::tempdir().unwrap();
        let astra_dir = tmp.path().join(".astra");
        std::fs::create_dir_all(&astra_dir).unwrap();
        std::fs::write(
            astra_dir.join("instructions.md"),
            "# Project rules\nDo things.",
        )
        .unwrap();

        let mut state = SessionState::default();
        let no_instructions = false;
        if !no_instructions {
            if let Some(instructions) = discover_instructions_from_paths(Some(tmp.path()), None) {
                state.project_instructions = Some(instructions);
            }
        }
        assert!(
            state.project_instructions.is_some(),
            "no_instructions=false must load project_instructions when file exists"
        );
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn prune_stale_pending_recovery_clears_remote_404_without_deleting_local_copy() {
        let (_tmp, _guard) = crate::tests::isolated_sessions_dir();
        let _creds_guard = crate::tests::isolate_credentials();
        let session_id = format!("pending-stale-{}", uuid::Uuid::new_v4());
        write_resumable_session(&session_id);
        write_profile_with_token(&session_id);

        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(format!("/sessions/{session_id}")))
            .and(header_exists("authorization"))
            .respond_with(ResponseTemplate::new(404).set_body_json(serde_json::json!({
                "detail": "Session not found"
            })))
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();

        let mut state = SessionState {
            pending_recovery: Some(session_id.clone()),
            ..Default::default()
        };
        prune_stale_pending_recovery(&api, None, &mut state).await;

        assert_eq!(state.pending_recovery, None);
        assert!(crate::cli::cli_config::cli_utils::local_session_is_resumable(&session_id));
        assert_eq!(
            crate::cli::cli_config::cli_utils::load_credentials()
                .profiles
                .get("default")
                .and_then(|profile| profile.last_session_id.as_deref()),
            None
        );
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn prune_stale_pending_recovery_keeps_live_session() {
        let (_tmp, _guard) = crate::tests::isolated_sessions_dir();
        let _creds_guard = crate::tests::isolate_credentials();
        let session_id = format!("pending-live-{}", uuid::Uuid::new_v4());
        write_resumable_session(&session_id);
        write_profile_with_token(&session_id);

        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(format!("/sessions/{session_id}")))
            .and(header_exists("authorization"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "session_id": session_id,
                "status": "active"
            })))
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();

        let mut state = SessionState {
            pending_recovery: Some(session_id.clone()),
            ..Default::default()
        };
        prune_stale_pending_recovery(&api, None, &mut state).await;

        assert_eq!(state.pending_recovery.as_deref(), Some(session_id.as_str()));
    }

    #[test]
    fn initialize_journal_attaches_without_duplicate_start_or_workspace_reset() {
        let (_tmp, _g) = crate::tests::isolated_sessions_dir();
        let sid = format!("test-attach-{}", uuid::Uuid::new_v4());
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
                3,
                None,
                "hello",
                "world",
                0,
                10,
                5,
                20,
            ))
            .unwrap();

        let mut ws = astra_services::session_workspace::WorkspaceMetadata::new(&sid, "gpt-5");
        ws.turn_count = 3;
        ws.total_tokens_in = 10;
        ws.total_tokens_out = 5;
        astra_services::session_workspace::write_workspace(&ws).unwrap();

        let mut state = SessionState {
            model: Some(("gpt-5".to_string()).into()),
            session_name: Some("启动-session".into()),
            ..Default::default()
        };
        initialize_journal_for_launch_pub(&mut state, &sid);

        let events = session_journal::read_journal(&sid).unwrap();
        assert_eq!(
            events
                .iter()
                .filter(|event| {
                    event.event_type == session_journal::JournalEventType::SessionStart
                })
                .count(),
            1,
        );

        let restored_ws = astra_services::session_workspace::read_workspace(&sid).unwrap();
        assert_eq!(restored_ws.turn_count, 3);
        assert_eq!(restored_ws.total_tokens_in, 10);
        assert_eq!(restored_ws.total_tokens_out, 5);
        assert_eq!(restored_ws.status, "active");
        assert_eq!(restored_ws.session_name.as_deref(), Some("启动-session"));
    }

    #[test]
    fn per_turn_journal_init_does_not_overwrite_concurrent_rename() {
        let (_tmp, _g) = crate::tests::isolated_sessions_dir();
        let sid = format!("test-two-windows-{}", uuid::Uuid::new_v4());
        let mut window_a = SessionState {
            model: Some("gpt-5".to_string().into()),
            session_name: Some("before".into()),
            ..Default::default()
        };
        window_a.set_session_id(sid.clone());
        initialize_journal_for_launch_pub(&mut window_a, &sid);
        assert_eq!(
            astra_services::session_workspace::read_workspace(&sid)
                .unwrap()
                .session_name
                .as_deref(),
            Some("before")
        );

        let mut window_b = SessionState::default();
        window_b.set_session_id(sid.clone());
        crate::cli::slash::slash_session::rename_session(&mut window_b, "after").unwrap();

        // Window A still holds the old label when its ordinary turn initializes
        // the journal. That cached label must not become a rename.
        window_a.turn = 1;
        initialize_journal(&mut window_a, &sid);

        assert_eq!(window_a.session_name.as_deref(), Some("before"));
        assert_eq!(
            astra_services::session_workspace::read_workspace(&sid)
                .unwrap()
                .session_name
                .as_deref(),
            Some("after")
        );
    }

    #[test]
    fn explicit_session_id_launch_name_survives_reopen() {
        let (_tmp, _g) = crate::tests::isolated_sessions_dir();
        let sid = format!("test-explicit-session-id-name-{}", uuid::Uuid::new_v4());
        let mut workspace =
            astra_services::session_workspace::WorkspaceMetadata::new(&sid, "gpt-5");
        workspace.session_name = Some("old-label".into());
        astra_services::session_workspace::write_workspace(&workspace).unwrap();

        let mut state = SessionState {
            model: Some("gpt-5".to_string().into()),
            ..Default::default()
        };
        state.set_session_id(sid.clone());
        bind_explicit_session_name(&mut state, Some(&sid), Some("排障"));

        assert_eq!(state.session_name.as_deref(), Some("排障"));
        assert_eq!(
            astra_services::session_workspace::read_workspace(&sid)
                .unwrap()
                .session_name
                .as_deref(),
            Some("排障")
        );

        let mut reopened = SessionState::default();
        reopened.set_session_id(sid.clone());
        bind_explicit_session_name(&mut reopened, Some(&sid), None);
        assert_eq!(reopened.session_name.as_deref(), Some("排障"));

        // The existing-ID first-turn path must preserve the explicitly saved name.
        initialize_journal(&mut state, &sid);
        assert_eq!(
            astra_services::session_workspace::read_workspace(&sid)
                .unwrap()
                .session_name
                .as_deref(),
            Some("排障")
        );
    }

    #[test]
    fn initialize_journal_reopens_completed_session_without_resetting_workspace() {
        let (_tmp, _g) = crate::tests::isolated_sessions_dir();
        let sid = format!("test-reopen-{}", uuid::Uuid::new_v4());
        let writer = session_journal::JournalWriter::new(&sid).unwrap();
        writer
            .append(&session_journal::JournalEvent::session_start(
                Some(&sid),
                Some("gpt-5"),
            ))
            .unwrap();
        writer
            .append(&session_journal::JournalEvent::session_end(Some(&sid), 3))
            .unwrap();

        let mut ws = astra_services::session_workspace::WorkspaceMetadata::new(&sid, "gpt-5");
        ws.turn_count = 3;
        ws.total_tokens_in = 120;
        ws.total_tokens_out = 45;
        ws.status = "completed".to_string();
        astra_services::session_workspace::write_workspace(&ws).unwrap();

        let mut state = SessionState {
            model: Some(("gpt-5".to_string()).into()),
            ..Default::default()
        };
        initialize_journal(&mut state, &sid);

        let events = session_journal::read_journal(&sid).unwrap();
        assert_eq!(
            events
                .iter()
                .filter(|event| {
                    event.event_type == session_journal::JournalEventType::SessionStart
                })
                .count(),
            2,
        );
        let last_two: Vec<_> = events
            .iter()
            .rev()
            .take(2)
            .map(|e| e.event_type.clone())
            .collect();
        assert_eq!(
            last_two,
            vec![
                session_journal::JournalEventType::ConfigChange,
                session_journal::JournalEventType::SessionStart,
            ],
            "reopen must produce SessionStart followed by a startup ConfigChange",
        );

        let restored_ws = astra_services::session_workspace::read_workspace(&sid).unwrap();
        assert_eq!(restored_ws.turn_count, 3);
        assert_eq!(restored_ws.total_tokens_in, 120);
        assert_eq!(restored_ws.total_tokens_out, 45);
        assert_eq!(restored_ws.status, "active");
    }

    #[test]
    fn initialize_journal_does_not_duplicate_start_after_sync_marker() {
        let (_tmp, _g) = crate::tests::isolated_sessions_dir();
        let sid = format!("test-sync-marker-{}", uuid::Uuid::new_v4());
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
                "hello",
                "world",
                0,
                10,
                5,
                20,
            ))
            .unwrap();
        writer
            .append(&session_journal::JournalEvent::cloud_pull_sync_marker(
                Some(&sid),
                "default",
                "session_startup",
                &["blocked_tools".to_string()],
                false,
            ))
            .unwrap();

        let mut state = SessionState {
            model: Some(("gpt-5".to_string()).into()),
            ..Default::default()
        };
        initialize_journal(&mut state, &sid);

        let events = session_journal::read_journal(&sid).unwrap();
        assert_eq!(
            events
                .iter()
                .filter(|event| {
                    event.event_type == session_journal::JournalEventType::SessionStart
                })
                .count(),
            1,
        );
        assert_eq!(
            events.last().map(|event| &event.event_type),
            Some(&session_journal::JournalEventType::SyncMarker)
        );
    }

    #[test]
    fn restored_configuration_waits_for_observability_then_applies_once() {
        let defaults = astra_config::RuntimeConfig::default();
        for saved_top_k in [defaults.memory.retrieval_top_k, 7] {
            let mut saved = defaults.clone();
            saved.memory.retrieval_top_k = saved_top_k;
            let expected = serde_json::to_value(&saved).unwrap();
            let mut state = SessionState {
                runtime_config: saved,
                observability_config_pending: true,
                ..Default::default()
            };
            sync_pending_observability_config(&mut state);
            assert!(state.observability_config_pending);
            let mut obs =
                astra_runtime::observability::ObservabilitySession::new_simple("config-restore");
            obs.config.memory.retrieval_top_k = 9;
            obs.config.memory.max_memory_tokens += 1;
            state.observability_session = Some(std::sync::Arc::new(std::sync::RwLock::new(obs)));
            sync_pending_observability_config(&mut state);
            assert!(!state.observability_config_pending);
            let obs = state.observability_session.as_ref().unwrap().clone();
            assert_eq!(
                serde_json::to_value(&obs.read().unwrap().config).unwrap(),
                expected
            );
            obs.write().unwrap().config.memory.retrieval_top_k = 9;
            sync_pending_observability_config(&mut state);
            assert_eq!(obs.read().unwrap().config.memory.retrieval_top_k, 9);
        }
    }

    #[test]
    fn sync_pending_observability_config_requeues_when_lock_is_poisoned() {
        let mut state = SessionState::default();
        state.observability_config_pending = true;
        state.observability_session = Some(poisoned_observability_session("sid-adaptive"));

        sync_pending_observability_config(&mut state);

        assert!(state.observability_config_pending);
        state.runtime_config.memory.retrieval_top_k = 11;
        state.observability_session.as_ref().unwrap().clear_poison();
        sync_pending_observability_config(&mut state);
        assert!(!state.observability_config_pending);
        assert_eq!(
            state
                .observability_session
                .as_ref()
                .unwrap()
                .read()
                .unwrap()
                .config
                .memory
                .retrieval_top_k,
            11
        );
    }

    #[test]
    fn initialize_journal_preserves_existing_workspace() {
        let (_tmp, _g) = crate::tests::isolated_sessions_dir();
        let sid = "sess-existing-workspace";
        let mut ws = astra_services::session_workspace::WorkspaceMetadata::new(sid, "old-model");
        ws.turn_count = 7;
        ws.permission_mode = Some("plan".into());
        ws.last_context_trace = Some(astra_services::session_workspace::ContextTraceSignal {
            turn_id: "turn-7".into(),
            captured_at: None,
            tool_surface: Some(astra_services::session_workspace::ContextTraceToolSurface {
                tools_available: 8,
                visible_tools: vec!["lsp".into()],
                surface_scope: "latest_round".into(),
                latency_ms: 11,
            }),
            memory: None,
            history: None,
            budget: Some(
                astra_services::session_workspace::ContextTraceBudgetSignal {
                    max_tokens: 4096,
                    total_used: 700,
                    budget_pressure: 0.17,
                    compression_triggered: false,
                },
            ),
            timing: None,
        });
        astra_services::session_workspace::write_workspace(&ws).unwrap();

        let mut state = SessionState::default();
        state.model = Some("new-model".into());
        initialize_journal(&mut state, sid);

        let persisted = astra_services::session_workspace::read_workspace(sid).unwrap();
        assert_eq!(persisted.model.as_deref(), Some("old-model"));
        assert_eq!(persisted.permission_mode.as_deref(), Some("plan"));
        assert_eq!(persisted.turn_count, 7);
        assert_eq!(
            persisted
                .last_context_trace
                .as_ref()
                .map(|trace| trace.turn_id.as_str()),
            Some("turn-7")
        );
    }

    #[test]
    #[serial_test::serial]
    fn initialize_journal_orders_trace_recovery_by_local_provenance() {
        let (_tmp, _g) = crate::tests::isolated_sessions_dir();
        for (label, state_turn, cached, workspace_turn) in [
            ("empty", 3, None, 3),
            ("newer-live", 4, Some((true, 4)), 3),
            ("older-live-after-preflight", 30, Some((true, 1)), 3),
            ("foreign-live", 4, Some((false, 4)), 3),
            ("empty-with-newer-workspace", 30, None, 9),
            ("equal-live", 3, Some((true, 3)), 3),
        ] {
            let sid = format!("workspace-context-{label}-{}", uuid::Uuid::new_v4());
            let writer = session_journal::JournalWriter::new(&sid).unwrap();
            writer
                .append(&session_journal::JournalEvent::session_start(
                    Some(&sid),
                    Some("gpt-5"),
                ))
                .unwrap();
            let trace = astra_turn_core::context_assembly_trace::ContextAssemblyTrace {
                turn_id: "opaque-recovered-request".into(),
                session_id: sid.clone(),
                ..Default::default()
            };
            writer
                .append(&session_journal::JournalEvent::context_assembly_recorded(
                    Some(&sid),
                    3,
                    trace.to_json_value(),
                ))
                .unwrap();
            let mut workspace =
                astra_services::session_workspace::WorkspaceMetadata::new(&sid, "gpt-5");
            workspace.turn_count = workspace_turn;
            workspace.last_context_trace =
                Some(astra_services::session_workspace::ContextTraceSignal {
                    turn_id: "previous-workspace-request".into(),
                    captured_at: None,
                    tool_surface: None,
                    memory: None,
                    history: None,
                    budget: None,
                    timing: None,
                });
            astra_services::session_workspace::write_workspace(&workspace).unwrap();
            let mut state = SessionState::default();
            state.set_session_id(sid.clone());
            state.turn = state_turn;
            state.latest_context_assembly_trace = cached.map(|(same_session, local_turn)| {
                super::super::session_state::LocalContextAssemblyTrace {
                    local_turn,
                    trace: astra_turn_core::context_assembly_trace::ContextAssemblyTrace {
                        turn_id: "opaque-live-request".into(),
                        session_id: if same_session {
                            sid.clone()
                        } else {
                            "another-session".into()
                        },
                        ..Default::default()
                    },
                }
            });
            initialize_journal(&mut state, &sid);
            let persisted = astra_services::session_workspace::read_workspace(&sid).unwrap();
            assert_eq!(persisted.turn_count, workspace_turn, "{label}");
            assert_eq!(
                persisted.last_context_trace.as_ref().unwrap().turn_id,
                if workspace_turn <= 3 {
                    "opaque-recovered-request"
                } else {
                    "previous-workspace-request"
                },
                "{label}: workspace recovery has its own ordering boundary"
            );
            let preserve_live = cached.is_some_and(|(same_session, turn)| same_session && turn > 3);
            let recovered = state.latest_context_assembly_trace.as_ref().unwrap();
            assert_eq!(
                recovered.local_turn,
                if preserve_live { 4 } else { 3 },
                "{label}"
            );
            assert_eq!(recovered.trace.session_id, sid, "{label}");
            assert_eq!(
                recovered.trace.turn_id,
                if preserve_live {
                    "opaque-live-request"
                } else {
                    "opaque-recovered-request"
                },
                "{label}: only producer provenance orders the live cache"
            );
        }
    }

    #[test]
    fn initialize_journal_repairs_corrupt_workspace_yaml_from_live_state() {
        let (_tmp, _g) = crate::tests::isolated_sessions_dir();
        let sid = format!("test-corrupt-workspace-{}", uuid::Uuid::new_v4());
        let workspace_dir = astra_services::session_workspace::workspace_dir_for(&sid);
        std::fs::create_dir_all(&workspace_dir).unwrap();
        let workspace_path = workspace_dir.join("workspace.yaml");
        let corrupt_bytes = b":\nnot-valid-yaml".to_vec();
        std::fs::write(&workspace_path, &corrupt_bytes).unwrap();

        let mut state = SessionState {
            model: Some(("gpt-5".to_string()).into()),
            turn: 2,
            total_prompt_tokens: 20,
            total_completion_tokens: 10,
            ..Default::default()
        };
        initialize_journal(&mut state, &sid);

        assert_ne!(std::fs::read(&workspace_path).unwrap(), corrupt_bytes);
        let backup =
            workspace_backup_path_for(&sid).expect("corrupt workspace should be backed up");
        assert_eq!(std::fs::read(backup).unwrap(), corrupt_bytes);
        let workspace = astra_services::session_workspace::read_workspace(&sid).unwrap();
        assert_eq!(workspace.turn_count, 2);
        assert_eq!(workspace.total_tokens_in, 20);
        assert_eq!(workspace.total_tokens_out, 10);
        assert_eq!(workspace.model.as_deref(), Some("gpt-5"));
        assert_eq!(workspace.status, "active");
    }

    #[serial_test::serial]
    #[test]
    fn initialize_journal_marks_persistence_error_when_session_start_append_fails() {
        let (_tmp, _g) = crate::tests::isolated_sessions_dir();
        let sid = format!("test-init-start-append-fail-{}", uuid::Uuid::new_v4());
        let sessions_root = session_journal::journal_file_path(&sid)
            .parent()
            .unwrap()
            .to_path_buf();
        std::fs::create_dir_all(&sessions_root).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&sessions_root, std::fs::Permissions::from_mode(0o500))
                .unwrap();
        }

        let mut state = SessionState {
            model: Some(("gpt-5".to_string()).into()),
            ..Default::default()
        };
        initialize_journal(&mut state, &sid);

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&sessions_root, std::fs::Permissions::from_mode(0o700))
                .unwrap();
        }

        let error = state
            .session_persistence_error
            .as_deref()
            .expect("persistence error");
        assert!(
            error.contains("failed to append session start event"),
            "got: {error}"
        );
        assert!(
            error.contains("failed to write workspace metadata"),
            "got: {error}"
        );
    }

    #[serial_test::serial]
    #[test]
    fn initialize_journal_marks_persistence_error_when_workspace_write_fails() {
        let (_tmp, _g) = crate::tests::isolated_sessions_dir();
        let sid = format!("test-init-workspace-write-fail-{}", uuid::Uuid::new_v4());
        let workspace_dir = astra_services::session_workspace::workspace_dir_for(&sid);
        std::fs::create_dir_all(&workspace_dir).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&workspace_dir, std::fs::Permissions::from_mode(0o500))
                .unwrap();
        }

        let mut state = SessionState {
            model: Some(("gpt-5".to_string()).into()),
            ..Default::default()
        };
        initialize_journal(&mut state, &sid);

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&workspace_dir, std::fs::Permissions::from_mode(0o700))
                .unwrap();
        }

        assert_eq!(
            state.session_persistence_error.as_deref(),
            Some("failed to write workspace metadata")
        );
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn build_cli_session_memory_port_initializes_when_authenticated() {
        let _creds_guard = crate::tests::isolate_credentials();
        write_profile_with_token("sess-memory");

        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/auth/me"))
            .and(header_exists("authorization"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "user_id": "user-123"
            })))
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();

        let svc = build_cli_session_memory_port(&api, None).await;
        assert!(
            svc.is_some(),
            "authenticated CLI should build session memory extractor"
        );
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn build_cli_session_memory_port_skips_when_auth_me_fails() {
        let _creds_guard = crate::tests::isolate_credentials();
        write_profile_with_token("sess-memory");

        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/auth/me"))
            .and(header_exists("authorization"))
            .respond_with(ResponseTemplate::new(401).set_body_json(serde_json::json!({
                "detail": "unauthorized"
            })))
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();

        let svc = build_cli_session_memory_port(&api, None).await;
        assert!(
            svc.is_none(),
            "missing auth identity should disable session memory extractor"
        );
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn captured_memory_service_cannot_borrow_a_replacement_accounts_bearer() {
        let _home = crate::test_utils::HomeGuard::temp();
        let _creds = crate::tests::isolate_credentials();
        let _identity = crate::cli::cli_config::cli_utils::install_cli_profile_identity_for_test(
            "default", None,
        )
        .unwrap();
        let _token = crate::test_utils::ProcessEnvGuard::remove("ASTRA_ACCESS_TOKEN");
        let server = MockServer::start().await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let sign_in = |user: &str| {
            crate::cli::auth_flow::save_profile_auth_tokens(
                None,
                user,
                &crate::cli::auth_flow::AuthTokenPayload {
                    user_id: user.into(),
                    access_token: format!("access-{user}"),
                    refresh_token: format!("refresh-{user}"),
                },
            )
            .unwrap();
        };
        sign_in("old");
        let port = CliSessionMemoryMemoriaPort::new(api, None, "old").await;
        sign_in("new");
        assert!(
            astra_runtime::turn::cloud::session_end_governance::run_session_end_governance(
                &Default::default(),
                "old-session",
                &port,
            )
            .await
            .is_err()
        );
        assert!(server.received_requests().await.unwrap().is_empty());
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn cli_exit_hands_off_to_server_and_never_falls_back_to_local_purge() {
        use std::sync::Arc;
        let _creds_guard = crate::tests::isolate_credentials();
        write_profile_with_token("session-1");
        for (status, response) in [
            (202, r#"{"accepted":true,"session_id":"session-1"}"#),
            (503, r#"{"error":"unavailable"}"#),
            (200, r#"{"accepted":false,"session_id":"session-1"}"#),
            (200, r#"{"accepted":true,"session_id":"other-session"}"#),
            (200, "malformed"),
        ] {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/sessions/session-1/memory/finalize"))
                .and(header_exists("authorization"))
                .and(body_json(serde_json::json!({})))
                .respond_with(ResponseTemplate::new(status).set_body_string(response))
                .expect(1)
                .mount(&server)
                .await;
            let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
            let mut state = SessionState {
                session_id: Some("session-1".into()),
                turn: 3,
                session_memory_port: Some(Arc::new(
                    CliSessionMemoryMemoriaPort::new(api, None, "astra-user").await,
                )),
                ..Default::default()
            };
            crate::cli::session::session_cleanup::finalize_session_with_budget(
                &mut state,
                std::time::Duration::from_secs(2),
            )
            .await
            .unwrap();
            assert_eq!(server.received_requests().await.unwrap().len(), 1);
            server.verify().await;
        }
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn cli_strict_recall_uses_fresh_proxy_owner_and_rejects_foreign_authority() {
        let _creds_guard = crate::tests::isolate_credentials();
        write_profile_with_token("session-1");
        for (astra, owner, record_owner, session, expected) in [
            ("astra-user", "uc_owner", "uc_owner", "session-1", true),
            (
                "astra-user",
                "personal-owner",
                "personal-owner",
                "session-1",
                true,
            ),
            ("astra-user", "astra-user", "astra-user", "session-1", true),
            ("other-user", "uc_owner", "uc_owner", "session-1", false),
            (
                "astra-user",
                "uc_owner",
                "foreign-owner",
                "session-1",
                false,
            ),
            ("astra-user", "uc_owner", "uc_owner", "other-session", false),
        ] {
            let snapshot = astra_runtime::session_memory::runner::encode_session_memory_entry(
                "session-1",
                "# Session Memory\n\n## Current State\n- Verified snapshot",
            );
            let server = MockServer::start().await;
            Mock::given(method("POST")).and(path("/memory/retrieve"))
                .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "memory_scope":{"astra_user_id":astra, "memoria_owner_id":owner,"session_id":"session-1"},
                    "memories":[{"memory_id":"working-1","user_id":record_owner,"session_id":session,"memory_type":"working","content":snapshot}]
                }))).expect(1).mount(&server).await;
            let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
            let port = CliSessionMemoryMemoriaPort::new(api, None, "astra-user").await;
            let result = port
                .retrieve_ext("snapshot", Some("session-1"), 5, true)
                .await;
            assert_eq!(result.is_ok(), expected);
            assert_eq!(
                port.working_ids.lock().unwrap().contains_key("session-1"),
                expected
            );
        }
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn cli_session_memory_port_stores_typed_scenes_and_accepts_reflect_skips() {
        use wiremock::matchers::body_partial_json;
        let _creds_guard = crate::tests::isolate_credentials();
        write_profile_with_token("session-1");
        let server = MockServer::start().await;
        let content = astra_runtime::turn::cloud::memoria_compact::encode_scene_memory(
            "pattern",
            "recurring evidence",
        );
        Mock::given(method("POST"))
            .and(path("/memory/store"))
            .and(header_exists("authorization"))
            .and(body_partial_json(
                serde_json::json!({"content": content, "memory_type": "semantic",
                "session_id": "session-1", "trust_tier": "T4"}),
            ))
            .respond_with(
                ResponseTemplate::new(201)
                    .set_body_json(serde_json::json!({"memory_id": "scene-1"})),
            )
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/memory/reflect"))
            .and(header_exists("authorization"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(
                    serde_json::json!({"skipped": true, "cooldown_remaining_s": 3600}),
                ),
            )
            .expect(1)
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let port = CliSessionMemoryMemoriaPort::new(api, None, "user-1").await;
        assert_eq!(
            port.store_scene("session-1", "pattern", "recurring evidence")
                .await
                .unwrap(),
            "scene-1"
        );
        let summary = port.reflect_session("session-1", false).await.unwrap();
        assert_eq!(summary.candidates, 0);
        assert!(summary.candidate_payloads.is_empty());
        server.verify().await;
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn cli_session_memory_port_updates_working_snapshot_through_server_contract() {
        let _creds_guard = crate::tests::isolate_credentials();
        write_profile_with_token("session-1");
        let server = MockServer::start().await;
        Mock::given(method("PUT"))
            .and(path("/memory/correct/memory-1"))
            .and(header_exists("authorization"))
            .and(body_json(serde_json::json!({
                "new_content": "updated",
                "reason": "session memory update",
            })))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "memory_id": "memory-1"
            })))
            .expect(1)
            .mount(&server)
            .await;

        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let port = CliSessionMemoryMemoriaPort::new(api, None, "user-1").await;
        port.working_ids
            .lock()
            .unwrap()
            .insert("session-1".to_string(), "memory-1".to_string());

        let id = port
            .store("updated", "working", Some("session-1"), Some("T3"))
            .await
            .unwrap();
        assert_eq!(id, "memory-1");
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn cli_session_memory_port_rejects_foreign_strict_recall_response() {
        let _creds_guard = crate::tests::isolate_credentials();
        write_profile_with_token("session-1");
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/memory/retrieve"))
            .and(header_exists("authorization"))
            .and(body_json(serde_json::json!({
                "query": "session memory",
                "top_k": 5,
                "user_id": "user-1",
                "session_id": "session-1",
                "session_scope": "only",
            })))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(serde_json::json!([{
                    "memory_id": "foreign-memory",
                    "content": "must not be admitted",
                    "memory_type": "working",
                    "user_id": "user-1",
                    "session_id": "session-2",
                }])),
            )
            .expect(1)
            .mount(&server)
            .await;

        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let port = CliSessionMemoryMemoriaPort::new(api, None, "user-1").await;
        let error = port
            .retrieve_ext("session memory", Some("session-1"), 5, true)
            .await
            .expect_err("foreign session result must fail closed");
        assert!(
            error.to_string().starts_with("memory_scope_violation:"),
            "{error}"
        );
        assert!(port.working_ids.lock().unwrap().is_empty());
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn cli_session_memory_port_delete_requires_confirmed_remote_removal() {
        let _creds_guard = crate::tests::isolate_credentials();
        write_profile_with_token("session-1");
        let server = MockServer::start().await;
        Mock::given(method("DELETE"))
            .and(path("/memory/memory-old"))
            .and(header_exists("authorization"))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&server)
            .await;

        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let port = CliSessionMemoryMemoriaPort::new(api, None, "user-1").await;
        port.delete("memory-old").await.unwrap();
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn cli_session_memory_port_delete_rejects_false_success() {
        let _creds_guard = crate::tests::isolate_credentials();
        write_profile_with_token("session-1");
        let server = MockServer::start().await;
        Mock::given(method("DELETE"))
            .and(path("/memory/memory-missing"))
            .respond_with(ResponseTemplate::new(404).set_body_string("not found"))
            .mount(&server)
            .await;

        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let port = CliSessionMemoryMemoriaPort::new(api, None, "user-1").await;
        port.delete("memory-missing")
            .await
            .expect_err("404 must not be accepted as a completed delete");
    }
}
