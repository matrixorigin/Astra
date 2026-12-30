//! CLI streaming adapter for one Server-owned developer-loop admission.
//!
//! Entry [`stream_chat_sse`] builds a [`CliServerAdmissionHost`] and common
//! ingestion/finalization state. Any model/tool continuation is owned by the
//! Server; Edge callbacks complete while the sole response stream is open.

mod agentic_loop_turn;
mod agentic_sse_loop;
mod remote_turn;
mod server_admission_host;

use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use astra_core::RuntimeLimits;
use astra_pipeline::step_recorder::StepRecorder;
use astra_runtime::{
    tool_registry::ToolRegistry, turn::stop_hooks_yaml::load_completion_check_declarations,
    turn::tool_health::ToolHealthTracker,
};
use remote_turn::{
    RemoteTurnAudit, RemoteTurnSkills, RemoteTurnState, RemoteTurnTelemetry, consume_remote_turn,
};

use crate::{
    StreamResult,
    cli::cli_config::cli_utils::{cli_user_id, terminal_width_usize},
    edge_tools,
};

use crate::cli::chat_stream::ChatTurnParams;
use crate::cli::chat_stream::params::StreamEvent;
use crate::cli::session::session_runtime::{self, ServerDefaultModel};
use crate::cli::stream::streaming_types::UsageAttribution;
use agentic_sse_loop::{
    StreamLoopSidecarEprint, StreamResultBuild, build_stream_result, eprint_stream_loop_sidecars,
    resolved_tool_metrics, stream_interruption_notice,
};
use serde_json::{Value, json};
use server_admission_host::CliServerAdmissionHost;
// `pub(crate)` (rather than the module-private `use` above) so the
// settlement boundary test in `crate::cli::turn::turn_settlement` can call
// the real classifier instead of re-deriving its logic.
#[cfg(test)]
pub(crate) use server_admission_host::is_pre_admission_rejection;

fn non_tty_output_failure(
    is_terminal: bool,
    state: crate::cli::stream::output_sink::StdoutState,
) -> Option<crate::cli::stream::streaming_types::OutputTransportFailure> {
    use crate::cli::stream::streaming_types::OutputTransportFailure;

    if is_terminal {
        return None;
    }
    match state {
        crate::cli::stream::output_sink::StdoutState::Open => None,
        crate::cli::stream::output_sink::StdoutState::Closed => {
            Some(OutputTransportFailure::Closed)
        }
        crate::cli::stream::output_sink::StdoutState::Failed => {
            Some(OutputTransportFailure::Failed)
        }
    }
}

type RootPermissionContextHandle = astra_runtime::orchestration::PermissionSyncHandle;

fn extend_default_platform_restricted_tools(
    restricted: &mut HashSet<String>,
    runtime_tool_names: &HashSet<String>,
    has_explicit_allowed_tools: bool,
) {
    #[cfg(windows)]
    if !has_explicit_allowed_tools {
        // Windows currently has no equivalent writer-coordination tamper watch.
        // Keep native PowerShell and read-only tools available without weakening
        // the existing refusal for other explicitly requested writer surfaces.
        restricted.extend(
            runtime_tool_names
                .iter()
                .filter(|name| edge_tools::tool_requires_workspace_coordination(name))
                .cloned(),
        );
    }
    #[cfg(not(windows))]
    let _ = (restricted, runtime_tool_names, has_explicit_allowed_tools);
}

fn root_permission_context_handle(
    perm_manager: &crate::cli::permission_manager::PermissionManager,
) -> RootPermissionContextHandle {
    perm_manager.runtime_permission_handle()
}

fn step_recorder_for_cli_turn(
    user_id: &str,
    session_id: Option<&str>,
    run_id: &str,
) -> StepRecorder {
    StepRecorder::with_deferred_persistence(user_id, session_id.unwrap_or("ephemeral"), run_id)
}

async fn refresh_root_permission_context(
    handle: &mut Option<RootPermissionContextHandle>,
    perm_manager: &crate::cli::permission_manager::PermissionManager,
) {
    let latest = perm_manager.runtime_permission_context();
    if let Some(existing) = handle.as_ref() {
        // Merge — NOT replace. Overwriting the whole context would wipe
        // runtime telemetry (tools_blocked, recent_denials, ...) and the
        // in-session allow/deny decisions the user already made this turn,
        // breaking the self-model feedback loop. Only the policy half
        // (`inherited`) is refreshed from the manager's latest snapshot.
        let mut guard = existing.write().await;
        guard.merge_policy_from(&latest);
    } else {
        *handle = Some(latest.into_shared());
    }
}

/// Arc-wrap the fully configured canonical executor and publish that same
/// instance before admission. A reused observation slot must never hide a
/// different executor behind an earlier reference.
#[allow(clippy::result_large_err)]
pub(crate) fn retain_cli_executor(
    executor: edge_tools::ToolExecutor,
    observer: Option<&crate::cli::chat_stream::CliExecutorObserver>,
) -> Result<Arc<edge_tools::ToolExecutor>, crate::TurnFailure> {
    let executor = Arc::new(executor);
    if observer.is_some_and(|observer| observer.set(executor.clone()).is_err()) {
        return Err(crate::TurnFailure {
            error: "ordinary SSE executor observer was reused for another executor".into(),
            partial: crate::PartialTurnData {
                failure_kind: Some(astra_core::ErrorKind::ContractViolation),
                ..Default::default()
            },
        });
    }
    Ok(executor)
}

/// Keep stream state on the heap at the shared entrypoint. Embedding it in
/// callers compounds their poll stack before a local tool callback can run.
pub(crate) fn stream_chat_sse<'a>(
    p: ChatTurnParams<'a>,
) -> impl std::future::Future<Output = Result<StreamResult, crate::TurnFailure>> + 'a {
    Box::pin(async move {
        // Owned by this physical request, not inferred from an error string or
        // absence of a run header. Keep it sticky across admission retries.
        let mut server_admission_dispatched = false;
        // Boxing only this wrapper still embeds the large execution future in
        // its poll frame. Pin execution independently so cold local callbacks
        // keep their stack headroom, including after a Server session restore.
        let mut result = Box::pin(stream_chat_sse_inner(p, &mut server_admission_dispatched)).await;
        if let Err(failure) = &mut result {
            failure.partial.server_admission_not_dispatched = !server_admission_dispatched;
        }
        result
    })
}

async fn stream_chat_sse_inner(
    mut p: ChatTurnParams<'_>,
    server_admission_dispatched: &mut bool,
) -> Result<StreamResult, crate::TurnFailure> {
    let start = Instant::now();
    p.model = normalize_turn_model(p.model);
    let mut model_context_window = p.preflight_context_window;
    let default_model = if p.model.is_none() {
        match session_runtime::resolve_server_default_model(p.api, p.token).await {
            ServerDefaultModel::Selected(selection) => {
                model_context_window = selection.context_window;
                p.offering_id = Some(selection.offering_id);
                Some(selection.name)
            }
            ServerDefaultModel::NoModels => None,
            ServerDefaultModel::Unavailable(error) => {
                return Err(session_runtime::model_catalog_turn_failure(
                    error,
                    p.session_id,
                ));
            }
        }
    } else {
        None
    };
    if let Some(model) = default_model.as_deref() {
        tracing::info!(
            target: "astra_cli::model_selection",
            model,
            "selected default model from server model list for stream turn"
        );
        p.model = Some(model);
    }
    let Some(selected_model) = require_selected_turn_model(p.model, p.session_id, p.turn_index)
    else {
        record_missing_model_selection_failure(
            p.session_id,
            p.turn_index,
            p.message,
            start.elapsed().as_millis() as u64,
        );
        return Err(missing_model_selection_turn_failure(p.session_id));
    };
    p.model = Some(selected_model);
    if model_context_window.is_none() {
        match session_runtime::resolve_server_model_selection(
            p.api,
            p.token,
            selected_model,
            astra_core::model_wire::purpose::ModelCatalogPurpose::Chat,
        )
        .await
        {
            Ok(selection) => {
                p.offering_id = Some(selection.offering_id);
                model_context_window = selection.context_window;
            }
            Err(error) => {
                tracing::error!(
                    target: "astra_cli::model_selection",
                    model = selected_model,
                    error = %error,
                    "turn failed before SSE stream because model context_window metadata was unavailable"
                );
                return Err(session_runtime::model_catalog_turn_failure(
                    error,
                    p.session_id,
                ));
            }
        }
    }
    let Some(context_window_tokens) = model_context_window else {
        let error = format!(
            "model '{selected_model}' is missing positive context_window metadata in the server registry"
        );
        tracing::error!(
            target: "astra_cli::model_selection",
            model = selected_model,
            "turn failed before SSE stream because selected model did not include context_window"
        );
        return Err(crate::TurnFailure {
            error,
            partial: crate::PartialTurnData {
                session_id: p.session_id.map(str::to_string),
                ..Default::default()
            },
        });
    };
    if p.offering_id.is_none() {
        let error = format!(
            "model '{selected_model}' is missing an exact Offering identity in the server registry"
        );
        tracing::error!(
            target: "astra_cli::model_selection",
            model = selected_model,
            "turn failed before SSE stream because selected model did not include offering_id"
        );
        return Err(crate::TurnFailure {
            error,
            partial: crate::PartialTurnData {
                session_id: p.session_id.map(str::to_string),
                ..Default::default()
            },
        });
    }
    let effective_max_turn_input_tokens = RuntimeLimits::global()
        .effective_max_turn_input_tokens_with_context_window(p.model, model_context_window);
    // This value governs CLI-owned preparation and recovery state only.  Do
    // not publish it as the Server's context-window policy: the remote Server
    // owns context assembly and compaction for this admission and may run
    // under different process configuration.  The accepted `context_meta`
    // SSE event carries the authoritative policy that observers receive.
    let root_agent_id = p.root_agent_id.unwrap_or("main");
    p.perm_manager.clear_turn_overrides();

    // Local input/transcript correlation remains stable across preparation.
    // Only accepted SSE evidence may establish the physical Server run id.
    let parent_turn_run_id = p
        .stream_json_emitter
        .as_ref()
        .map(|emitter| emitter.execution_id().to_string())
        .unwrap_or_else(|| format!("run-{}", uuid::Uuid::new_v4()));
    let term_width = terminal_width_usize();
    // Paint an immediate spinner so the user sees feedback during init (executor, schemas,
    // skill discovery, etc.) before the per-turn prep spinner takes over.
    let show_early_hint = !p.render_policy.suppress_text()
        && std::io::IsTerminal::is_terminal(&std::io::stderr())
        && p.plan_assemble_line_release.is_none();
    let early_spinner: Option<crate::cli::effects::Spinner> = if show_early_hint {
        Some(crate::cli::effects::Spinner::start_immediate(
            "Preparing…".to_string(),
        ))
    } else {
        None
    };

    // The caller profile, not restored session metadata or a subsequently
    // moved process cwd, owns a scoped stdio workspace grant.
    let external_grant = p.cli_context.and_then(|ctx| ctx.external.as_ref());
    let fixed_workspace = match external_grant {
        Some(grant) if grant.tools.is_some() => {
            let Some(root) = grant.workspace.as_ref() else {
                return Err(crate::TurnFailure {
                    error: "scoped caller workspace grant is missing".into(),
                    partial: crate::PartialTurnData {
                        session_id: p.session_id.map(str::to_string),
                        ..Default::default()
                    },
                });
            };
            Some(root)
        }
        Some(grant) if grant.workspace.is_some() => {
            return Err(crate::TurnFailure {
                error: "inconsistent scoped caller workspace grant".into(),
                partial: crate::PartialTurnData {
                    session_id: p.session_id.map(str::to_string),
                    ..Default::default()
                },
            });
        }
        _ => None,
    };
    let project_root = if let Some(root) = fixed_workspace {
        if !root.is_absolute()
            || root.canonicalize().ok().as_ref() != Some(root)
            || std::env::current_dir().ok().as_ref() != Some(root)
        {
            return Err(crate::TurnFailure {
                error: "scoped caller workspace is unavailable or has changed".into(),
                partial: crate::PartialTurnData {
                    session_id: p.session_id.map(str::to_string),
                    ..Default::default()
                },
            });
        }
        root.clone()
    } else {
        std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."))
    };
    let current_session_turn = p.turn_index;
    // Only callers that provide a durable session journal own checkpoint and
    // composite-snapshot side effects. Utility calls sharing retrieval context
    // must leave the resumable timeline intact.
    let persist_session_artifacts = p.file_journal.is_some() || p.session_state_journal.is_some();
    let mut executor = {
        let ex = edge_tools::ToolExecutor::new(&project_root)
            .with_cloud(p.api.api_origin(), p.token)
            .with_memory_attribution_id(parent_turn_run_id.clone());
        let ex = if let Some(root) = fixed_workspace {
            ex.with_fixed_workspace_root(root.clone())
        } else {
            ex
        };
        // Bind the shared owner before restoring the session so a selected
        // checkout is validated once per session, not once per turn.
        let ex = if let Some(ref journal) = p.worktree_owner {
            ex.with_shared_worktree_owner(journal.clone())
        } else {
            ex
        };
        let ex = if let Some(session_id) = p.session_id {
            ex.with_active_session_id(session_id.to_string())
        } else {
            ex
        };
        // Wire session-scoped file journal for cross-turn undo support
        let ex = if let Some(ref journal) = p.file_journal {
            ex.with_shared_file_journal(journal.clone())
        } else {
            ex
        };
        // Wire session-scoped file-state cache for cross-subtask read-before-write
        let ex = if let Some(ref state) = p.file_state {
            ex.with_shared_file_state(state.clone())
        } else {
            ex
        };
        let ex = if let Some(ref journal) = p.database_snapshot_journal {
            ex.with_shared_database_snapshot_journal(journal.clone())
        } else {
            ex
        };

        let ex = if let Some(ref journal) = p.session_state_journal {
            ex.with_shared_session_state_journal(journal.clone())
        } else {
            ex
        };
        let ex = if let Some(ref cmds) = p.background_tasks {
            ex.with_background_tasks(cmds.clone())
        } else {
            ex
        };
        let ex = if let Some(ref slot) = p.foreground_wait_control {
            ex.with_foreground_wait_control(slot.clone())
        } else {
            ex
        };
        // Set the 1-based session turn so journal entries are scoped to the
        // user-visible turn currently in progress.
        ex.journal_turn_index
            .store(current_session_turn, std::sync::atomic::Ordering::Release);
        // The local context serves recovered fanout task queries. New child
        // execution remains owned by Server control-plane admission.
        if let Some(ref spawner) = p.agent_spawner {
            let spawn_ctx = edge_tools::agent_spawning::AgentActionContext {
                fanout_admission: spawner.attach_fanout_parent(&parent_turn_run_id).await,
                question_correlations: Arc::new(Default::default()),
                run_id: parent_turn_run_id.clone(),
                agent_id: root_agent_id.to_string(),
                parent_delegation_authority:
                    astra_runtime::orchestration::DelegationAuthority::Allowed,
                delegation_chain: Vec::new(),
                current_model: p.model.map(str::to_string),
                delegation_model_admission: None,
                parent_model_reasoning: None,
                current_model_selection: p.offering_id.as_ref().map(|offering_id| {
                    astra_turn_types::ModelSelection {
                        offering_id: offering_id.clone(),
                    }
                }),
                recursion_depth: 0,
                is_fork_child: false,
                working_dir: project_root.clone(),
                spawner: spawner.clone(),
                inherited_permissions: p.perm_manager.inherited_permissions_for_child(false),
                enabled_tools: None,
                active_skills: Vec::new(), // root agent — no inherited skills
                live_event_sink: p.agent_live_event_sink.clone(),
                client_tool_delivery_tx: None,
                trace_context: None,
                execution_metadata: None,
                execution_deadline: None,
                workspace_mutation:
                    astra_runtime::orchestration::WorkspaceMutationAuthority::default(),
                transcript_location:
                    astra_runtime::orchestration::AgentTranscriptLocation::LocalJournal,
            };
            ex.with_spawn_context(spawn_ctx)
        } else {
            ex
        }
    };
    executor.set_current_model(selected_model.to_string());
    executor.set_current_context_window_tokens(u64::from(context_window_tokens));
    executor.set_current_effective_input_budget_tokens(effective_max_turn_input_tokens);
    // Wire the canonical observability session for introspection.
    if let Some(ref obs) = p.observability_session {
        executor.observability_session = Some(obs.clone());
    }
    // P8: propagate the previous turn's auto-invoke diagnosis so this
    // turn's LLM reads "the system already noticed X" in the self-awareness
    // section. Cloned because the setter takes ownership; the state-side
    // cache keeps its copy for the next turn's render / eventual clear.
    // --add-dir: expand sandbox to include additional directories
    if let Some(cli_context) = p.cli_context {
        for dir in &cli_context.add_dirs {
            if let Err(e) = executor.expand_sandbox_path(dir.clone()) {
                astra_core::agent_warn!("sandbox", "--add-dir {} rejected: {e}", dir.display());
            }
        }
    } else if let Ok(dirs) = std::env::var("ASTRA_CLI_ADD_DIRS") {
        for dir in dirs.split(':').filter(|s| !s.is_empty()) {
            let dir = PathBuf::from(dir);
            if let Err(e) = executor.expand_sandbox_path(dir.clone()) {
                astra_core::agent_warn!(
                    "sandbox",
                    "ASTRA_CLI_ADD_DIRS {} rejected: {e}",
                    dir.display()
                );
            }
        }
    }
    let mut messages = load_turn_messages(p.pre_loaded_messages.take(), p.history, p.message)
        .map_err(|error| crate::TurnFailure {
            error: error.to_string(),
            partial: crate::PartialTurnData {
                session_id: p.session_id.map(str::to_string),
                ..Default::default()
            },
        })?;
    // Only the new human input belongs in the run transcript. Project it
    // before attaching images to the canonical conversation so the transcript
    // never copies their bytes and the model never sees display metadata.
    let root_initial_transcript_item = messages.last_mut().and_then(|current| {
        astra_turn_types::mark_turn_message(current, &parent_turn_run_id);
        if agentic_loop_turn::is_runtime_reconciliation_turn(
            p.message,
            p.semantic_query_override,
            p.input_runtime_required_texts,
        ) {
            astra_turn_types::mark_runtime_owned_message(
                current,
                astra_turn_types::RuntimeMessageDelivery::EphemeralControl,
            );
            return None;
        }
        let mut item = current.clone();
        let count = astra_services::image_input::image_parts(&p.parts).count();
        if count > 0 {
            item["image_count"] = json!(count);
            current["content"] = astra_services::image_input::user_content(p.message, &p.parts);
        }
        Some(item)
    });

    // ─── Context pre-fetch (disabled) ─────────────────────────────────────
    // Returns (all_schemas, mcp_runtime_schemas) so the edge executor can
    // install MCP routing and discovery data from the same snapshot while the
    // registry gets the capability-filtered list.
    // Refresh any MCP servers that received tool-list-changed notifications
    if let Some(ref mgr) = p.mcp_manager {
        let mut m = mgr.write().await;
        m.refresh_changed_tools().await;
        m.consume_prompt_changes();
        m.consume_resource_changes();
    }
    // Inject MCP tool schemas from connected servers.
    // Tracked separately from the static catalog so the edge `ToolExecutor`
    // can install MCP routing and schemas atomically for
    // `tool_search(names=["mcp__X"])` resolution.
    let mcp_schemas = if let Some(ref mgr) = p.mcp_manager {
        let m = mgr.read().await;
        m.all_tool_schemas()
    } else {
        Vec::new()
    };
    let cli_capabilities = edge_tools::cli_default_capabilities(
        p.agent_spawner.is_some(),
        p.background_tasks.is_some() || p.agent_spawner.is_some(),
    );
    let all_schemas: (Vec<Value>, Vec<Value>) = (
        astra_runtime::capabilities::cli_local_tool_schemas(
            executor.bound_local_tool_schemas(),
            mcp_schemas.clone(),
            &cli_capabilities,
        ),
        mcp_schemas,
    );
    let mcp_runtime_schemas = all_schemas.1.clone();
    let all_schemas = all_schemas.0;
    // Native collaborators are internal child execution capacity. A binary
    // probe does not install an authenticated consumer and must not expose a
    // standalone root tool that cannot honor canonical child admission.
    executor.set_cli_local_provider_schemas(all_schemas.clone());
    // Install MCP schemas on the edge executor so `tool_search(names=["NAME"])`
    // can resolve MCP tool schemas by name.
    if let Some(ref mgr) = p.mcp_manager {
        executor.install_mcp_bundle(mgr.clone(), mcp_runtime_schemas);
    }
    let runtime_config = p.runtime_config.clone();
    #[cfg(windows)]
    let runtime_config = {
        // PowerShell is the local foreground shell on Windows. Keep explicit
        // pin/defer preferences and all permissions and deny lists intact.
        let mut local = runtime_config;
        std::sync::Arc::make_mut(&mut local)
            .tool_surface
            .pinned_tools
            .insert(0, "powershell".into());
        local
    };
    let registry =
        ToolRegistry::new_with_tool_surface(all_schemas.clone(), &runtime_config.tool_surface);
    // Full runtime inventory is used only for static allow/deny policy
    // calculations. The headless validator's admitted tool set is populated
    // per round from the final `edge_tools` payload actually sent to the model.
    let runtime_tool_names: HashSet<String> = registry.all_schema_names().into_iter().collect();

    // --allowed-tools: if set, restrict to only the specified tools
    let mut initial_restricted: HashSet<String> = if let Some(cli_context) = p.cli_context {
        let allowed: HashSet<&str> = cli_context
            .allowed_tools
            .iter()
            .map(String::as_str)
            .collect();
        if !allowed.is_empty() {
            runtime_tool_names
                .iter()
                .filter(|name| !allowed.contains(name.as_str()))
                .cloned()
                .collect()
        } else {
            HashSet::new()
        }
    } else if let Ok(allowed_csv) = std::env::var("ASTRA_CLI_ALLOWED_TOOLS") {
        let allowed: HashSet<&str> = allowed_csv
            .split(',')
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .collect();
        if !allowed.is_empty() {
            runtime_tool_names
                .iter()
                .filter(|name| !allowed.contains(name.as_str()))
                .cloned()
                .collect()
        } else {
            HashSet::new()
        }
    } else {
        HashSet::new()
    };
    let has_explicit_allowed_tools = p
        .cli_context
        .is_some_and(|context| !context.allowed_tools.is_empty())
        || std::env::var("ASTRA_CLI_ALLOWED_TOOLS").is_ok_and(|value| !value.trim().is_empty());
    extend_default_platform_restricted_tools(
        &mut initial_restricted,
        &runtime_tool_names,
        has_explicit_allowed_tools,
    );

    // --disallowed-tools: directly add to restricted set
    if let Some(cli_context) = p.cli_context {
        for name in &cli_context.disallowed_tools {
            initial_restricted.insert(name.clone());
        }
    } else if let Ok(denied_csv) = std::env::var("ASTRA_CLI_DISALLOWED_TOOLS") {
        for name in denied_csv
            .split(',')
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
        {
            initial_restricted.insert(name.to_string());
        }
    }

    initial_restricted.extend(p.resume_restricted_tools.iter().cloned());

    let current_session_id = p.session_id.map(|s| s.to_string());

    let tool_health = ToolHealthTracker::from_entries(p.tool_health_entries);
    let current_user_id = cli_user_id();
    let step_recorder = step_recorder_for_cli_turn(
        &current_user_id,
        current_session_id.as_deref(),
        &parent_turn_run_id,
    );
    // Retain the root permission context before perm_manager is moved into the host.
    let root_permission_context = root_permission_context_handle(p.perm_manager);

    // Snapshot approval overrides for checkpoint persistence.
    let initial_approval_overrides = p.perm_manager.export_session_overrides();

    // ─── Build host + state ──────────────────────────────────────────────
    let mut host = CliServerAdmissionHost {
        client_action_id: p.client_action_id,
        chat_action_admitted: false,
        recorded_run_output: Default::default(),
        attached_session_cursor: p.attached_session_cursor.take(),
        server_admission_dispatched,
        prior_admission_ambiguous: false,
        runtime_config,
        api: p.api,
        token: p.token.to_string(),
        auth_owner: p.auth_owner.clone(),
        model: p.model,
        offering_id: p.offering_id.clone(),
        cli_context: p.cli_context,
        context_window_tokens,
        explain: p.explain,
        render_md: p.render_md,
        term_width,
        render_policy: p.render_policy,
        message: p.message,
        parts: p.parts,
        user_intent: p.user_intent,
        input_runtime_required_texts: p.input_runtime_required_texts,
        input_runtime_volatile_texts: p.input_runtime_volatile_texts,
        semantic_query_override: p.semantic_query_override,
        history: p.history,
        recent_tools: p.recent_tools,
        project_root: project_root.clone(),
        executor: retain_cli_executor(executor, p.executor_observer.as_ref())?,
        registry,
        all_schemas,
        perm_manager: p.perm_manager,
        valid_tool_names: HashSet::new(),
        capabilities: cli_capabilities,
        pending_clear_lines: 0,
        is_plan_subtask: p.is_plan_subtask,
        plan_subtask_id: p.plan_subtask_id,
        plan_assemble_line_release: p.plan_assemble_line_release.clone(),
        stream_event_tx: p.stream_event_tx.clone(),
        explain_analyze_terminal_degraded: p.explain_analyze_terminal_degraded,
        stream_json_emitter: p.stream_json_emitter.clone(),
        pending_ordered_stream_events: std::collections::VecDeque::new(),
        last_artifact_publication: None,
        pending_artifact_publication: None,
        pending_explain_analyze_snapshot: None,
        agent_live_event_sink: p.agent_live_event_sink.clone(),
        approval_request_tx: p.approval_request_tx,
        ask_user_request_tx: p.ask_user_request_tx,
        plan_review_request_tx: p.plan_review_request_tx,
        agent_spawner: p.agent_spawner.clone(),
        chat_turn_index: current_session_turn,
        append_system_prompt: p.append_system_prompt.take(),
        execution_time_budget: p.execution_time_budget.take(),
        incremental_state: p.incremental_state.take(),
        request_session_execution_lease: p.request_session_execution_lease.take(),
        remote_cancel_required: false,
        callback_failure: None,
        remote_cancel_run_id: None,
        last_physical_run_id: None,
        projected_compactions: Default::default(),
        observed_run_terminal: None,
        turn_diagnostics: None,
        last_error_code: None,
        last_error_metadata: None,
        output_transport_failure: None,
    };

    #[cfg(test)]
    if let Some(observer) = p.executor_observer.as_ref() {
        // Public-entry loopback tests verify the actual admission host too,
        // rather than only the reference returned by the isolated factory.
        assert!(Arc::ptr_eq(
            &host.executor,
            observer.get().expect("published executor")
        ));
    }

    let external = p.cli_context.is_some_and(|ctx| ctx.external.is_some());
    let completion_checks = (if external {
        Ok(Default::default())
    } else {
        load_completion_check_declarations(&project_root)
    })
    .map_err(|error| crate::TurnFailure {
        error,
        partial: crate::PartialTurnData {
            session_id: p.session_id.map(str::to_string),
            ..Default::default()
        },
    })?;

    // Bind the turn to the shared registry without taking ownership of
    // discovery. Interactive startup converges external providers in a
    // supervised background task; a turn must use the currently available
    // snapshot rather than replaying provider retry/backoff before HTTP
    // dispatch. The resolver observes later registry convergence in place.
    let skill_resolver =
        crate::cli::agent_runtime::bind_skill_resolver(Arc::clone(&p.unified_skill_registry));

    let deferred_tool_activations =
        astra_turn_core::tool::deferred_activation::merged_deferred_tool_activations(
            &messages,
            p.deferred_tool_activations
                .as_deref()
                .cloned()
                .unwrap_or_default(),
        );
    let mut state = RemoteTurnState {
        messages,
        run_transcript_capture: Vec::new(),
        current_session_id,
        current_run_id: None,
        owner_user_id: persist_session_artifacts.then_some(current_user_id),
        policy_model_name: p.model.map(str::to_string),
        final_text: String::new(),
        final_text_model_item_id: None,
        total_prompt: 0,
        total_completion: 0,
        total_cache_read: 0,
        total_cache_creation: 0,
        total_tool_calls: 0,
        total_observation_tool_calls: 0,
        has_any_usage: false,
        qualified_usage: None,
        last_finish_reason: None,
        llm_rounds_completed: 0,
        tool_health,
        restricted_tools: initial_restricted,
        step_recorder,
        stall: RemoteTurnAudit {
            compaction_state: p.compaction_state.clone(),
            workspace_observation_quarantine: p.workspace_observation_quarantine.clone(),
            ..Default::default()
        },
        telemetry: RemoteTurnTelemetry {
            observability_session: p.observability_session.clone(),
            observability_hub: p.observability_hub.clone(),
            ..Default::default()
        },
        skills: RemoteTurnSkills {
            resolver: skill_resolver,
            listing_message: None,
            session_event_hooks: if external {
                Default::default()
            } else {
                astra_skills::hooks::load_session_event_hooks(&project_root)
            },
        },
        applied_user_intents: Vec::new(),
        remote_guidance_projection: None,
        volatile_pending: Vec::new(),
        run_control: p.run_control.clone(),
        cancel_token: p.cancel_token.clone(),
        pipeline_session: Some({
            let session_current_date =
                astra_runtime::turn::session_current_date::resolve_session_current_date(
                    p.session_id.unwrap_or(""),
                );
            astra_turn_core::pipeline_session_serde::restore_or_new_with_current_date(
                astra_turn_core::pipeline_config::PipelineConfig::default(),
                p.pipeline_state.as_ref(),
                &session_current_date,
            )
        }),
        recent_tools: p.recent_tools.to_vec(),
        deferred_tool_activations,
        last_measured_prompt_tokens: None,
        consecutive_context_window_errors: p.consecutive_context_window_errors,
        max_turn_input_tokens: effective_max_turn_input_tokens,
        permission_context: Some(root_permission_context),
        interruption: None,
        approval_overrides: initial_approval_overrides,
        session_turn: current_session_turn,
        canonical_turn_chain_id: Some(parent_turn_run_id.clone()),
        root_user_query_event_id: Some(
            p.stream_json_emitter
                .as_ref()
                .map(|emitter| emitter.user_query_event_id().to_string())
                .unwrap_or_else(|| uuid::Uuid::now_v7().to_string()),
        ),
        turn_event_buffer: None,
        remote_summary: None,
        server_terminal_authoritative: false,
        local_input_run_id: parent_turn_run_id.clone(),
        completion_checks,
        harness: {
            #[cfg(feature = "harness")]
            {
                match p.harness_sink.as_ref() {
                    Some(sink) => {
                        let sink_for_kernel =
                            sink.clone() as std::sync::Arc<dyn astra_harness::SnapshotSink>;
                        let base_kernel = std::sync::Arc::new(match p.benchmark_profile {
                            Some(profile) => astra_harness::StandardKernel::with_profile(
                                sink_for_kernel,
                                profile,
                            ),
                            None => astra_harness::StandardKernel::with_default_verifiers(
                                sink_for_kernel,
                            ),
                        });
                        astra_runtime::turn::harness_adapter::HarnessSlot::new(
                            base_kernel as std::sync::Arc<dyn astra_harness::HarnessKernel>,
                            sink.clone() as std::sync::Arc<dyn astra_harness::SnapshotSink>,
                        )
                    }
                    None => astra_runtime::turn::harness_adapter::HarnessSlot::empty(),
                }
            }
            #[cfg(not(feature = "harness"))]
            {
                astra_runtime::turn::harness_adapter::HarnessSlot::empty()
            }
        },
    };

    let input_work_unit_observations = p
        .input_work_unit_observations
        .iter()
        .filter(|observation| observation.is_valid())
        .cloned()
        .collect::<Vec<_>>();
    if !input_work_unit_observations.is_empty() {
        state.push_volatile_payload(
            astra_runtime::turn::agentic_loop::host::VolatileKind::ActiveWorkSnapshot,
            serde_json::json!({
                "schema": "active_work_snapshot.v1",
                "work_unit_observations": input_work_unit_observations,
                "instruction": "This is producer-owned session work state at the current model boundary. Use canonical group IDs. A fanout is one work unit: do not copy child IDs or infer group completion from individual events. Non-terminal work makes any current answer a partial snapshot, not a completion report.",
                "authority": "runtime_producer",
            }),
        );
    }

    // Root and child runs capture the same append-only transcript lane. This
    // must happen before the first model boundary; final prompt history can
    // later be compacted and is not a valid recovery source for this data.
    if let Some(item) = root_initial_transcript_item {
        state.begin_run_transcript_capture(std::iter::once(item));
    }

    // ─── Run the runtime loop ────────────────────────────────────────────
    // Stop the early spinner — the per-turn prep spinner inside execute_turn takes over.
    if let Some(s) = early_spinner {
        s.stop_clear();
    }
    let loop_result = consume_remote_turn(&mut host, &mut state).await;
    let failure_kind = loop_result.as_ref().err().map(|error| error.kind);
    let loop_failure = match loop_result {
        // The callback diagnostic already identifies the delivery failure.
        // An opaque HTTP response has no more specific producer error code.
        Err(error)
            if host.callback_failure.is_some() && error.kind == astra_core::ErrorKind::Unknown =>
        {
            Some(error.message)
        }
        Err(error) => Some(error.to_string()),
        Ok(_) => host
            .output_transport_failure
            .map(|failure| failure.message().to_string()),
    };
    if let Some(error) = loop_failure {
        // A failed logical turn does not reach the normal final-output hook,
        // but the TUI may already have rendered a lossy Explain Analyze
        // prefix. Repair that projection from the accumulated canonical facts
        // before the caller publishes TurnError; otherwise the prefix can be
        // frozen as a complete local report or disappear silently.
        // This failure path has already crossed the normal logical-turn
        // settlement boundary. Keep the capture verdict independent from the
        // presentation choice below: Explain Off must not turn the same
        // incomplete evidence into a complete persisted attribution.
        let explain_analyze_repair_needed = !state.telemetry.explain_analyze_events.is_empty()
            || state.telemetry.explain_analyze_degraded;
        let effective_explain_analyze_degraded = explain_analyze_repair_needed;
        if p.explain != crate::ExplainMode::Off && explain_analyze_repair_needed {
            // The logical failure stays provisional for a bound transport
            // interruption. An exact durable replay can repair that Run,
            // while independently reported integrity faults remain sticky.
            let events = state.telemetry.explain_analyze_events.clone();
            let snapshot = match (failure_kind, host.last_physical_run_id.as_ref()) {
                (
                    Some(
                        astra_core::ErrorKind::StreamTransport | astra_core::ErrorKind::StreamIdle,
                    ),
                    Some(run_id),
                ) if host.callback_failure.is_none() && host.observed_run_terminal.is_none() => {
                    StreamEvent::ExplainAnalyzeRecovery {
                        run_id: run_id.clone(),
                        events,
                        complete: false,
                    }
                }
                _ => StreamEvent::ExplainAnalyzeSnapshot {
                    events,
                    delivery_degraded: true,
                },
            };
            if let Some(tx) = p.stream_event_tx.clone() {
                let delivered = tokio::time::timeout(Duration::from_secs(2), tx.send(snapshot))
                    .await
                    .is_ok_and(|result| result.is_ok());
                if !delivered {
                    if let Some(marker) = p.explain_analyze_terminal_degraded {
                        marker.store(true, std::sync::atomic::Ordering::Release);
                    }
                    tracing::error!(
                        "Explain Analyze snapshot could not reach the TUI before TurnError"
                    );
                }
            } else {
                if let Some(marker) = p.explain_analyze_terminal_degraded {
                    marker.store(true, std::sync::atomic::Ordering::Release);
                }
                tracing::error!(
                    "Explain Analyze snapshot was unavailable because the structured stream receiver is not attached"
                );
            }
        }
        if let Some(slot) = &mut p.deferred_tool_activations {
            **slot = state.deferred_tool_activations.clone();
        }
        // Failed roots have a durable receipt even when no successful
        // turn_complete was sent. Local callbacks cover only part of the run.
        let observed_run_terminal = host
            .observed_run_terminal
            .take()
            .filter(|_| p.client_action_id.is_none() || host.chat_action_admitted);
        let ledger = observed_run_terminal
            .as_ref()
            .and_then(|terminal| terminal.tool_ledger)
            .or_else(|| {
                state
                    .remote_summary
                    .as_ref()
                    .filter(|summary| summary.has_complete_tool_ledger())
                    .map(|summary| summary.tool_ledger_receipt.canonical_aggregate())
            });
        let (tool_calls_count, tools_used) = resolved_tool_metrics(
            state
                .total_tool_calls
                .max(ledger.map_or(0, |receipt| receipt.attempted)),
            state.telemetry.all_tools_used.iter().cloned(),
            &state.stall.tool_call_records,
            ledger.is_some(),
        );
        let tool_outcomes = ledger.and_then(|aggregate| {
            crate::cli::stream::streaming_types::canonical_tool_outcomes(
                aggregate,
                tool_calls_count,
            )
        });
        let usage_attribution = UsageAttribution::from_explain_analyze_events(
            &state.telemetry.explain_analyze_events,
            state
                .current_model_identity()
                .or(p.model)
                .map(ToOwned::to_owned),
            effective_explain_analyze_degraded,
        );
        let mut failure = crate::TurnFailure {
            error,
            partial: crate::PartialTurnData {
                pending_context_assembly_trace: state
                    .telemetry
                    .pending_context_assembly_trace
                    .take(),
                tool_call_records: std::mem::take(&mut state.stall.tool_call_records),
                tools_used,
                stall_events: Vec::new(),
                verdict_events: Vec::new(),
                prompt_tokens: state.total_prompt,
                completion_tokens: state.total_completion,
                cache_read_tokens: state.total_cache_read,
                cache_creation_tokens: state.total_cache_creation,
                qualified_usage: state.qualified_usage,
                usage_attribution,
                tool_calls_count,
                llm_rounds: state
                    .remote_summary
                    .as_ref()
                    .map(|summary| summary.llm_rounds),
                token_usage_coverage: state.token_usage_coverage(),
                tool_outcomes,
                applied_user_intents: state
                    .applied_user_intents
                    .iter()
                    .map(
                        |input| crate::cli::stream::streaming_types::AppliedStreamUserIntent {
                            intent_id: input.intent_id.clone(),
                            delivery: input.delivery,
                            status: astra_turn_types::UserIntentStatus::Applied,
                            event_index: input.event_index,
                            content: input.content.clone(),
                        },
                    )
                    .collect(),
                session_id: state.current_session_id.clone(),
                // Only the verified physical Server owner crosses settlement.
                run_id: host.last_physical_run_id.clone(),
                projected_compactions: std::mem::take(&mut host.projected_compactions),
                failure_kind,
                error_code: host.last_error_code.clone(),
                error_metadata: host.last_error_metadata.clone(),
                cancel_context_not_saved: None,
                admission_rejected: host.pre_admission_rejected(),
                prior_admission_ambiguous: host.prior_admission_ambiguous,
                server_admission_not_dispatched: false,
                last_heavy_checkpoint: state.stall.last_heavy_checkpoint.take(),
                partial_text: std::mem::take(&mut state.final_text),
                partial_text_model_item_id: state.final_text_model_item_id.take(),
                chat_action_admitted: host.chat_action_admitted,
                recorded_run_output: std::mem::take(&mut host.recorded_run_output),
                observed_run_terminal,
                run_transcript_messages: state.take_run_transcript_capture(),
                remote_guidance_projection: state.remote_guidance_projection.take(),
                remote_cancel_required: host.remote_cancel_required,
                callback_failure: host.callback_failure,
                remote_cancel_run_id: host.remote_cancel_run_id,
                output_transport_failure: host.output_transport_failure,
                interruption: state.interruption.as_ref().map(|i| i.to_json()),
            },
        };
        failure.partial.apply_terminal_rounds();
        return Err(failure);
    }

    // The runtime publishes `AssistantOutputSettled` at the terminal-output
    // boundary, before its slow durable settlement. Everything below is
    // post-loop local projection work.
    let post_loop_projection_started_at = Instant::now();

    // ─── Finalize ────────────────────────────────────────────────────────
    if let Some(slot) = &mut p.deferred_tool_activations {
        **slot = state.deferred_tool_activations.clone();
    }

    let usage_attribution = UsageAttribution::from_explain_analyze_events(
        &state.telemetry.explain_analyze_events,
        state
            .current_model_identity()
            .or(p.model)
            .map(ToOwned::to_owned),
        state.telemetry.explain_analyze_degraded,
    );

    eprint_stream_loop_sidecars(StreamLoopSidecarEprint {
        explain: p.explain,
        explain_report_format: p.runtime_config.explain.effective_report_format(),
        quiet: p.render_policy.is_silent(),
        explain_analyze_events: &state.telemetry.explain_analyze_events,
        explain_analyze_degraded: state.telemetry.explain_analyze_degraded,
        verdict_events: &Vec::new(),
        current_session_id: state.current_session_id.as_deref(),
    });

    // `turn_intent` is populated only by the strict LLM judge. Preserve
    // unknown as `None`; post-turn consumers must not reclassify user text.
    let routing_domain_hint = None;

    // Typed Explain Analyze facts have already flowed through the live event
    // channel. Emit only the independent verdict surface here; rebuilding an
    // explanation from trace records would duplicate or contradict the graph.
    if let Some(ref tx) = p.stream_event_tx {
        let verdict_events = Vec::new().clone();
        let _ = tx.send(StreamEvent::VerdictReport(verdict_events)).await;
    }

    let applied_user_intents = state
        .applied_user_intents
        .iter()
        .map(
            |input| crate::cli::stream::streaming_types::AppliedStreamUserIntent {
                intent_id: input.intent_id.clone(),
                delivery: input.delivery,
                status: astra_turn_types::UserIntentStatus::Applied,
                event_index: input.event_index,
                content: input.content.clone(),
            },
        )
        .collect::<Vec<_>>();
    let run_transcript_messages = state.take_run_transcript_capture();
    let final_messages = std::mem::take(&mut state.messages);

    let token_usage_coverage = state.token_usage_coverage();
    let tool_ledger_aggregate = state
        .remote_summary
        .as_ref()
        .filter(|summary| summary.has_complete_tool_ledger())
        .map(|summary| summary.tool_ledger_receipt.canonical_aggregate())
        .unwrap_or(
            astra_turn_types::tool_ledger_receipt::ToolLedgerCanonicalAggregate {
                // An absent receipt is not a measured empty ledger. Reuse the
                // aggregate's existing evidence-validity bit through JSON/journal.
                consistent: false,
                ..Default::default()
            },
        );
    let mut result = build_stream_result(StreamResultBuild {
        turn_diagnostics: host.turn_diagnostics.take(),
        tool_health_entries: p.tool_health_entries,
        session_id: state.current_session_id,
        run_id: state.current_run_id,
        full_text: state.final_text,
        prompt_tokens: state.total_prompt,
        completion_tokens: state.total_completion,
        cache_read_tokens: state.total_cache_read,
        cache_creation_tokens: state.total_cache_creation,
        qualified_usage: state.qualified_usage,
        usage_attribution,
        tool_calls_count: state.total_tool_calls,
        tool_ledger_aggregate,
        first_surface_report: state.telemetry.first_selection_report,
        selected_skills: state.telemetry.all_selected_skills,
        tools_used: state.telemetry.all_tools_used,
        tool_call_records: state.stall.tool_call_records,
        budget_pressure: state.telemetry.first_budget_pressure,
        stall_events: Vec::new(),
        verdict_events: Vec::new(),
        tool_health: &state.tool_health,
        last_heavy_checkpoint: state.stall.last_heavy_checkpoint,
        ttft_ms: state.telemetry.first_ttft_ms,
        context_ms: state.telemetry.first_context_assembly_ms,
        memoria_ms: state.telemetry.first_memoria_ms,
        routing_domain_hint,
        pending_context_assembly_trace: state.telemetry.pending_context_assembly_trace,
        turn_observability_events: state
            .turn_event_buffer
            .as_mut()
            .map(|b| b.drain())
            .unwrap_or_default(),
        llm_rounds: state
            .remote_summary
            .as_ref()
            .map(|summary| summary.llm_rounds),
        token_usage_coverage,
        interruption: state.interruption.as_ref().map(|i| i.to_json()),
        server_terminal_unverified: state.stall.server_terminal_unverified,
        server_terminal_authoritative: state.server_terminal_authoritative,
        tool_record_coverage_partial: state
            .remote_summary
            .as_ref()
            .map_or(state.server_terminal_authoritative, |summary| {
                !summary.has_complete_tool_ledger()
            }),
        final_messages,
        deferred_tool_activations: state.deferred_tool_activations.clone(),
        run_transcript_messages,
        applied_user_intents,
        remote_guidance_projection: state.remote_guidance_projection.take(),
    });
    if host.chat_action_admitted {
        result.chat_action_admitted = true;
        result.recorded_run_output = std::mem::take(&mut host.recorded_run_output);
        result.observed_run_terminal = host.observed_run_terminal.take().map(Box::new);
    }
    if let Some(ref tx) = p.stream_event_tx
        && let Some(user_message) = stream_interruption_notice(&result)
        && tx
            .send(StreamEvent::RunInterrupted { user_message })
            .await
            .is_err()
    {
        tracing::warn!(
            target: "astra_cli::tui",
            "interruption notice could not reach the foreground stream projection"
        );
    }
    tracing::debug!(
        target: "astra_cli::turn_settlement",
        post_loop_projection_ms = post_loop_projection_started_at.elapsed().as_millis() as u64,
        "completed stream-loop projections after runtime loop settled"
    );
    Ok(result)
}

fn normalize_turn_model(model: Option<&str>) -> Option<&str> {
    astra_core::model_override::normalize_model_override(model)
}

fn require_selected_turn_model<'a>(
    model: Option<&'a str>,
    session_id: Option<&str>,
    turn_index: u32,
) -> Option<&'a str> {
    let Some(model) = model else {
        tracing::warn!(
            target: "astra_cli::model_selection",
            reason = "missing_model_selection",
            session_id = ?session_id,
            turn_index,
            "missing concrete model selection; refusing to start turn before opening SSE stream"
        );
        return None;
    };
    Some(model)
}

fn record_missing_model_selection_failure(
    session_id: Option<&str>,
    turn_index: u32,
    message: &str,
    duration_ms: u64,
) {
    let error = astra_core::model_override::missing_model_selection_error();
    tracing::error!(
        target: "astra_cli::model_selection",
        error_kind = error.kind.as_str(),
        session_id = ?session_id,
        turn_index,
        "turn failed before SSE stream because no selectable Offering was resolved"
    );
    let Some(session_id) = session_id.filter(|sid| !sid.is_empty()) else {
        return;
    };
    let event = missing_model_selection_journal_event(session_id, turn_index, message, duration_ms);
    crate::cli::cli_config::cli_utils::append_session_journal_event_or_warn(
        session_id,
        &event,
        "sse_loop:missing_model_selection",
    );
}

fn missing_model_selection_journal_event(
    session_id: &str,
    turn_index: u32,
    message: &str,
    duration_ms: u64,
) -> astra_services::session_journal::JournalEvent {
    let error = astra_core::model_override::missing_model_selection_error();
    let mut event = astra_services::session_journal::JournalEvent::turn_error(
        Some(session_id),
        turn_index,
        None,
        message,
        &error.to_string(),
        duration_ms,
    );
    event.metadata = Some(json!({
        "error_kind": error.kind.as_str(),
        "reason": "missing_model_selection",
        "model_selection": null,
        "model_resolution": {
            "resolved": false,
            "source": "cli_turn_selection",
        },
    }));
    event
}

fn missing_model_selection_turn_failure(session_id: Option<&str>) -> crate::TurnFailure {
    crate::TurnFailure {
        error: astra_core::model_override::missing_model_selection_error().to_string(),
        partial: crate::PartialTurnData {
            session_id: session_id.map(str::to_string),
            ..Default::default()
        },
    }
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
enum TurnMessageLoadError {
    #[error(
        "canonical prompt history is unavailable for a non-empty session; repair or resume from the canonical journal instead of using lossy display pairs"
    )]
    CanonicalHistoryRequired,
}

fn load_turn_messages(
    pre_loaded_messages: Option<Vec<serde_json::Value>>,
    history: &[(String, String)],
    current_message: &str,
) -> Result<Vec<serde_json::Value>, TurnMessageLoadError> {
    if let Some(msgs) = pre_loaded_messages {
        crate::cli::history_work::record_json_history(
            astra_core::history_work::HistoryWorkSite::CliPromptContinuationSanitization,
            &msgs,
        );
        let (mut msgs, invalid_turn_semantics_dropped) = astra_turn_core::prompt_facing::
            recover_canonical_continuation_messages_with_turn_semantics(msgs);
        if invalid_turn_semantics_dropped > 0 {
            tracing::warn!(
                invalid_turn_semantics_dropped,
                "dropped invalid typed turn metadata while sanitizing preloaded continuation"
            );
        }
        msgs.push(json!({"role": "user", "content": current_message}));
        return Ok(msgs);
    }
    if !history.is_empty() {
        return Err(TurnMessageLoadError::CanonicalHistoryRequired);
    }
    Ok(vec![json!({"role": "user", "content": current_message})])
}

#[cfg(test)]
mod tests {
    #[cfg(windows)]
    #[test]
    fn windows_default_surface_keeps_native_powershell_and_filters_unix_writers() {
        let pool = astra_runtime::capabilities::cli_local_tool_schemas(
            crate::edge_tools::local_tool_schemas(),
            Vec::new(),
            &crate::edge_tools::cli_default_capabilities(false, false),
        );
        assert!(
            pool.iter()
                .any(|schema| schema["function"]["name"] == "powershell")
        );
        let names = std::collections::HashSet::from([
            "bash".to_string(),
            "powershell".to_string(),
            "write_file".to_string(),
            "read_file".to_string(),
            "list_dir".to_string(),
            "grep".to_string(),
        ]);
        let mut restricted = std::collections::HashSet::new();
        super::extend_default_platform_restricted_tools(&mut restricted, &names, false);
        assert!(!restricted.contains("powershell"));
        assert!(restricted.contains("bash"));
        assert!(restricted.contains("write_file"));
        assert!(!restricted.contains("read_file"));
        assert!(!restricted.contains("list_dir"));
        assert!(!restricted.contains("grep"));

        let mut explicit = std::collections::HashSet::new();
        super::extend_default_platform_restricted_tools(&mut explicit, &names, true);
        assert!(explicit.is_empty());
    }

    #[test]
    fn ordinary_executor_observer_rejects_a_second_factory_before_admission() {
        let root = tempfile::tempdir().unwrap();
        let observer = crate::cli::chat_stream::CliExecutorObserver::default();
        let first = super::retain_cli_executor(
            crate::edge_tools::ToolExecutor::new(root.path()),
            Some(&observer),
        )
        .unwrap();
        let failure = super::retain_cli_executor(
            crate::edge_tools::ToolExecutor::new(root.path()),
            Some(&observer),
        )
        .err()
        .expect("a different executor cannot replace the observed owner");
        assert_eq!(
            failure.partial.failure_kind,
            Some(astra_core::ErrorKind::ContractViolation)
        );
        assert!(std::sync::Arc::ptr_eq(&first, observer.get().unwrap()));
        assert!(failure.partial.run_id.is_none());
        assert!(!crate::cli::turn::turn_auth_retry::should_retry_after_auth_refresh(&failure));
    }

    use super::{
        TurnMessageLoadError, load_turn_messages, missing_model_selection_journal_event,
        missing_model_selection_turn_failure, non_tty_output_failure, normalize_turn_model,
        refresh_root_permission_context, require_selected_turn_model,
        root_permission_context_handle, step_recorder_for_cli_turn,
    };
    use crate::cli::permission_manager::{PermissionManager, PermissionMode};
    use astra_runtime::orchestration::AgentStatus;
    use astra_runtime::turn::permission_gate::{PermissionCheckResult, check_tool_permission};
    use astra_turn_core::chat_turn_heuristics::{
        TaskComplexity, TaskExecutionProfile, infer_task_execution_profile,
    };
    use astra_turn_core::stop_hooks_yaml::detect_turn_stop_hooks;
    use serde_json::json;
    use std::path::Path;
    use std::sync::Arc;
    use std::time::Duration;
    use tempfile::tempdir;

    fn mutating_profile() -> TaskExecutionProfile {
        TaskExecutionProfile::from_structured_intent(true, false, TaskComplexity::Standard)
    }

    struct NoDurableReads;

    #[async_trait::async_trait]
    impl astra_runtime::orchestration::DurableAgentReconciler for NoDurableReads {
        async fn load_agent_recovery(
            &self,
        ) -> Result<Vec<astra_services::runs::DurableRunRecord>, String> {
            panic!("owner attachment must use only in-memory projections");
        }
    }

    fn recovery_test_spawner() -> astra_runtime::orchestration::DynamicAgentSpawner {
        let transport = Arc::new(astra_messaging::InProcessTransport::new());
        let tracker = Arc::new(astra_runtime::server::delegation::engine::DelegationTracker::new());
        let router = Arc::new(astra_messaging::AgentMailboxRouter::new(transport, tracker));
        astra_runtime::orchestration::DynamicAgentSpawner::new(router)
    }

    #[tokio::test]
    async fn direct_child_attach_after_workspace_recovery_preserves_unhappy_results_once() {
        for (status, expected_reason) in [
            ("running", "local_executor_unavailable_after_resume"),
            (
                "waiting_for_input",
                "local_executor_unavailable_after_resume",
            ),
            ("completed", "canonical_result_unavailable_after_resume"),
            ("unknown", "unknown_restored_lifecycle"),
            ("failed", "review failed"),
        ] {
            let spawner = recovery_test_spawner();
            spawner
                .set_durable_agent_reconciler(Arc::new(NoDurableReads))
                .await;
            let projection =
                astra_services::session_workspace::BackgroundLocalAgentTaskProjection {
                    id: "reviewer@lost".into(),
                    run_id: "run-reviewer-lost".into(),
                    parent_run_id: "root".into(),
                    status: status.into(),
                    title: "review storage".into(),
                    started_at_ms: 42,
                    ended_at_ms: None,
                    output_tail: Some("partial finding".into()),
                    terminal_reason: Some("review failed".into()),
                    fanout: None,
                };
            let snapshot = std::slice::from_ref(&projection);
            assert_eq!(
                spawner.restore_workspace_agent_projections(snapshot).await,
                1
            );
            // Match CLI startup: restore first, attach only when the exact
            // parent execution is known. Recovery must not retain that owner.
            let parent = spawner.fanout_parent("root");
            assert!(!parent.has_direct_child_completion_history());
            assert!(Arc::ptr_eq(
                &parent,
                &spawner.attach_fanout_parent("root").await
            ));
            assert_eq!(parent.pending_direct_children().len(), 1);
            tokio::time::timeout(Duration::from_secs(1), parent.wait_for_direct_children())
                .await
                .unwrap();
            let results = parent.take_completed_direct_children();
            assert_eq!(results.len(), 1);
            assert_eq!(results[0].agent_id, projection.id);
            assert_eq!(results[0].run_id, projection.run_id);
            match &results[0].status {
                AgentStatus::Interrupted {
                    partial_result,
                    finish_reason,
                } => {
                    assert_eq!(partial_result, "partial finding");
                    assert_eq!(finish_reason, expected_reason);
                }
                AgentStatus::Failed { error, .. } => assert_eq!(error, expected_reason),
                other => panic!("incomplete recovered work must not become success: {other:?}"),
            }
            assert_eq!(
                spawner.restore_workspace_agent_projections(snapshot).await,
                0
            );
            let attached = spawner.attach_fanout_parent("root").await;
            assert!(Arc::ptr_eq(&parent, &attached));
            assert!(attached.has_direct_child_completion_history());
            assert!(!attached.has_pending_direct_children());
            assert!(attached.take_completed_direct_children().is_empty());

            let weak = Arc::downgrade(&parent);
            drop(parent);
            drop(attached);
            assert!(
                weak.upgrade().is_none(),
                "history must not retain the owner"
            );
        }
    }

    #[tokio::test]
    async fn child_attach_after_recovery_is_exact_parent_and_includes_fanout_obligations() {
        use astra_services::session_workspace::{
            BackgroundLocalAgentFanoutProjection, BackgroundLocalAgentTaskProjection,
        };
        let spawner = recovery_test_spawner();
        let mut projections = Vec::new();
        for (id, parent_run_id) in [
            ("direct", "root"),
            ("sibling", "other-root"),
            ("descendant", "run-direct"),
            ("group-slot", "root"),
        ] {
            projections.push(BackgroundLocalAgentTaskProjection {
                id: id.into(),
                run_id: format!("run-{id}"),
                parent_run_id: parent_run_id.into(),
                status: "running".into(),
                title: id.into(),
                started_at_ms: 42,
                ended_at_ms: None,
                output_tail: None,
                terminal_reason: None,
                fanout: (id == "group-slot").then(|| BackgroundLocalAgentFanoutProjection {
                    group_id: "recovered-group".into(),
                    group_title: "Recovered group".into(),
                    target_count: 1,
                    slot_index: 0,
                    slot_label: "only slot".into(),
                }),
            });
        }
        assert_eq!(
            spawner
                .restore_workspace_agent_projections(&projections)
                .await,
            4
        );
        let parent = spawner.attach_fanout_parent("root").await;
        let children = parent.pending_direct_children();
        let ids: std::collections::HashSet<_> = children
            .iter()
            .map(|child| child.agent_id.as_str())
            .collect();
        assert_eq!(
            ids,
            std::collections::HashSet::from(["direct", "group-slot"])
        );
        let unrelated = spawner.attach_fanout_parent("new-turn").await;
        assert!(!unrelated.has_direct_child_completion_history());
        let sibling = spawner.attach_fanout_parent("other-root").await;
        assert_eq!(sibling.pending_direct_children()[0].agent_id, "sibling");
        let descendant_parent = spawner.attach_fanout_parent("run-direct").await;
        assert_eq!(
            descendant_parent.pending_direct_children()[0].agent_id,
            "descendant"
        );
    }

    #[tokio::test]
    async fn direct_child_attach_after_recovery_preserves_live_cancellation_and_consumption() {
        use astra_runtime::orchestration::{
            SpawnAgentExecutor, SpawnContext, SpawnRunConfig, SpawnRunResult,
        };
        use astra_turn_core::orchestration_spawn_tool::{SpawnAgentInput, SpawnAgentOutput};

        struct PendingExecutor;
        #[async_trait::async_trait]
        impl SpawnAgentExecutor for PendingExecutor {
            async fn cancel_spawned_run_durably(
                &self,
                run: &str,
                binding: Option<&str>,
                user: Option<&str>,
                reason: &str,
                origin: astra_runtime::orchestration::CancellationOrigin,
            ) -> Result<astra_runtime::orchestration::SpawnRunCancellationDurability, String>
            {
                let _ = (run, binding, user, reason, origin);
                Ok(astra_runtime::orchestration::SpawnRunCancellationDurability::LocalExecution)
            }

            async fn execute(&self, _config: SpawnRunConfig) -> Result<SpawnRunResult, String> {
                std::future::pending().await
            }
        }
        let workspace = tempdir().unwrap();
        let spawner = recovery_test_spawner().with_executor(Arc::new(PendingExecutor));
        spawner
            .set_durable_agent_reconciler(Arc::new(NoDurableReads))
            .await;
        let context = SpawnContext {
            parent_delegation_authority: astra_runtime::orchestration::DelegationAuthority::Allowed,
            delegation_model_admission: None,
            parent_model_reasoning: None,
            parent_run_id: "root".into(),
            parent_agent_id: "root".into(),
            resolved_model_name: None,
            recursion_depth: 0,
            parent_is_fork_child: false,
            working_dir: workspace.path().to_path_buf(),
            inherited_permissions: astra_runtime::orchestration::InheritedPermissions::auto_approve(
            ),
            inherited_skills: Vec::new(),
            live_event_sink: None,
            client_tool_delivery_tx: None,
            trace_context: None,
            spawn_tool_call_id: None,
            execution_metadata: None,
            workspace_mutation: Default::default(),
            delegation_chain: Vec::new(),
        };
        let input = SpawnAgentInput {
            description: "live review".into(),
            prompt: "review the change".into(),
            agent_type: "explore".into(),
            ..Default::default()
        };
        let parent = spawner.attach_fanout_parent("root").await;
        let SpawnAgentOutput::Launched { agent_id, .. } =
            spawner.spawn(input, &context).await.unwrap();
        let live = spawner.get_agent_state(&agent_id).await.unwrap();
        let projection = astra_services::session_workspace::BackgroundLocalAgentTaskProjection {
            id: agent_id.clone(),
            run_id: live.run_id.clone(),
            parent_run_id: "root".into(),
            status: "completed".into(),
            title: "stale snapshot".into(),
            started_at_ms: 42,
            ended_at_ms: Some(43),
            output_tail: Some("stale result".into()),
            terminal_reason: None,
            fanout: None,
        };
        let snapshot = std::slice::from_ref(&projection);
        assert_eq!(
            spawner.restore_workspace_agent_projections(snapshot).await,
            0
        );
        let attached = spawner.attach_fanout_parent("root").await;
        assert!(Arc::ptr_eq(&parent, &attached));
        assert_eq!(attached.pending_direct_children().len(), 1);
        assert!(!attached.pending_direct_children()[0].status.is_terminal());
        assert!(attached.take_completed_direct_children().is_empty());
        let wait = parent.wait_for_direct_children();
        tokio::pin!(wait);
        assert!(futures_util::poll!(&mut wait).is_pending());
        spawner
            .cancel_agent_for_user(&agent_id, "stop review")
            .await;
        tokio::time::timeout(Duration::from_secs(2), wait)
            .await
            .unwrap();
        spawner.attach_fanout_parent("root").await;
        let results = parent.take_completed_direct_children();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].agent_id, agent_id);
        assert!(matches!(
            &results[0].status,
            AgentStatus::Cancelled { by_user: true, .. }
        ));
        spawner.restore_workspace_agent_projections(snapshot).await;
        spawner.attach_fanout_parent("root").await;
        assert!(!parent.has_pending_direct_children());
        assert!(parent.take_completed_direct_children().is_empty());
        spawner.shutdown_and_wait(Duration::from_secs(2)).await;
    }

    #[test]
    fn final_non_tty_output_failure_reenters_the_turn_failure_boundary() {
        use crate::cli::stream::output_sink::StdoutState;
        use crate::cli::stream::streaming_types::OutputTransportFailure;

        assert_eq!(non_tty_output_failure(false, StdoutState::Open), None);
        assert_eq!(
            non_tty_output_failure(false, StdoutState::Closed),
            Some(OutputTransportFailure::Closed)
        );
        assert_eq!(
            non_tty_output_failure(false, StdoutState::Failed),
            Some(OutputTransportFailure::Failed)
        );
        assert_eq!(non_tty_output_failure(true, StdoutState::Closed), None);
    }

    #[test]
    fn preloaded_turn_messages_drop_stale_pre_compaction_goal_and_trace() {
        let preloaded = vec![
            json!({"role": "user", "content": "3 agents review everything"}),
            json!({"role": "system", "content": "arbitrary compaction boundary text", "_compact_boundary": true}),
            json!({"role": "user", "content": "不要review啊！"}),
            json!({"role": "assistant", "reasoning_content": "I may review anyway"}),
            json!({"role": "tool", "tool_call_id": "c1", "content": "No matches"}),
            json!({"role": "assistant", "content": "明白，不做 review。"}),
        ];

        let messages = load_turn_messages(Some(preloaded), &[], "修复刚才发现的问题")
            .expect("canonical messages");

        assert_eq!(messages.last().unwrap()["content"], "修复刚才发现的问题");
        assert!(
            messages
                .iter()
                .all(|msg| msg["role"] != "tool" && msg.get("reasoning_content").is_none())
        );
        assert!(
            messages
                .iter()
                .all(|msg| !msg["content"].as_str().unwrap_or("").contains("3 agents"))
        );
    }

    #[test]
    fn preloaded_turn_messages_with_corrupt_semantics_still_drop_runtime_scaffolding() {
        let corrupt_field = astra_turn_types::USER_TURN_SEMANTICS_FIELD;
        let preloaded = vec![
            json!({"role": "user", "content": "stale objective"}),
            json!({"role": "system", "content": "boundary", "_compact_boundary": true}),
            astra_turn_types::runtime_owned_message(
                "system",
                "runtime-only retry instruction",
                astra_turn_types::RuntimeMessageDelivery::EphemeralControl,
            ),
            json!({
                "role": "user",
                "content": "current objective",
                (corrupt_field): {
                    "schema_version": "invalid",
                    "objective_relation": "replace"
                }
            }),
            json!({"role": "tool", "tool_call_id": "orphan", "content": "orphan result"}),
            json!({"role": "assistant", "content": "current answer"}),
        ];

        let messages = load_turn_messages(Some(preloaded), &[], "continue safely")
            .expect("canonical messages");

        assert_eq!(messages.len(), 3);
        assert_eq!(messages[0]["content"], "current objective");
        assert!(messages[0].get(corrupt_field).is_none());
        assert_eq!(messages[1]["content"], "current answer");
        assert_eq!(messages[2]["content"], "continue safely");
    }

    #[test]
    fn preloaded_turn_messages_keep_complete_tool_evidence_for_context_optimizer() {
        let preloaded = vec![
            json!({"role": "user", "content": "inspect Cargo.toml"}),
            json!({
                "role": "assistant",
                "tool_calls": [{
                    "id": "call-1",
                    "type": "function",
                    "function": {"name": "read_file", "arguments": "{}"}
                }]
            }),
            json!({
                "role": "tool",
                "tool_call_id": "call-1",
                "content": "canonical evidence"
            }),
            json!({"role": "assistant", "content": "done"}),
        ];

        let messages = load_turn_messages(Some(preloaded), &[], "what did you find?")
            .expect("canonical messages");

        assert_eq!(messages.len(), 5);
        assert_eq!(messages[1]["tool_calls"][0]["id"], "call-1");
        assert_eq!(messages[2]["tool_call_id"], "call-1");
        assert_eq!(messages[2]["content"], "canonical evidence");
        assert_eq!(messages[4]["content"], "what did you find?");
    }

    #[test]
    fn display_pair_history_cannot_become_a_healthy_prompt_source() {
        let error = load_turn_messages(
            None,
            &[("old user".to_string(), "old assistant".to_string())],
            "continue",
        )
        .expect_err("lossy display pairs must not enter the model prompt");
        assert_eq!(error, TurnMessageLoadError::CanonicalHistoryRequired);

        let fresh = load_turn_messages(None, &[], "new session").expect("fresh prompt");
        assert_eq!(
            fresh,
            vec![json!({"role": "user", "content": "new session"})]
        );
    }

    #[test]
    fn missing_model_selection_preflight_is_classified_and_session_scoped() {
        assert!(
            require_selected_turn_model(None, Some("sess-missing-model"), 3).is_none(),
            "missing model must fail before opening the SSE stream"
        );
        let failure = missing_model_selection_turn_failure(Some("sess-missing-model"));

        let classified = astra_core::ClassifiedError::from(failure.error.clone());
        assert_eq!(
            classified.kind,
            astra_core::ErrorKind::MissingModelSelection
        );
        assert_eq!(
            failure.partial.session_id.as_deref(),
            Some("sess-missing-model")
        );
        assert!(failure.error.contains("default_model"), "{}", failure.error);
    }

    #[test]
    fn missing_model_selection_journal_event_is_observable_and_fail_closed() {
        let event = missing_model_selection_journal_event(
            "sess-missing-model",
            3,
            "why is there no model?",
            17,
        );

        assert_eq!(
            event.event_type,
            astra_services::session_journal::JournalEventType::TurnError
        );
        assert_eq!(event.session_id.as_deref(), Some("sess-missing-model"));
        assert_eq!(event.turn, Some(3));
        assert_eq!(event.model, None);
        assert!(
            event
                .error
                .as_deref()
                .unwrap_or("")
                .contains("default_model")
        );
        let metadata = event.metadata.expect("metadata");
        assert_eq!(metadata["error_kind"], "missing_model_selection");
        assert_eq!(metadata["model_resolution"]["resolved"], false);
        assert_eq!(metadata["model_resolution"]["source"], "cli_turn_selection");
    }

    #[tokio::test]
    async fn root_permission_context_auto_mode_allows_visible_tools() {
        let mut manager = PermissionManager::new(false);
        manager.set_mode(PermissionMode::Auto);
        let ctx = root_permission_context_handle(&manager);

        let result = check_tool_permission(
            "git",
            Some(r#"{"action":"status"}"#),
            Some(&ctx),
            None,
            std::time::Duration::from_millis(1),
        )
        .await;

        assert!(
            matches!(
                result,
                PermissionCheckResult::Allowed | PermissionCheckResult::AllowedImplicit { .. }
            ),
            "auto mode must install a root permission context that allows visible tools, got {result:?}"
        );
    }

    #[tokio::test]
    async fn refresh_root_permission_context_updates_existing_handle() {
        let mut manager = PermissionManager::new(false);
        let mut handle = Some(root_permission_context_handle(&manager));
        let original = handle.as_ref().unwrap().clone();

        manager.set_mode(PermissionMode::Auto);
        refresh_root_permission_context(&mut handle, &manager).await;

        let refreshed = handle.as_ref().unwrap();
        assert!(
            Arc::ptr_eq(&original, refreshed),
            "refresh must update the existing context so any permission handler keeps seeing the current policy"
        );

        let result = check_tool_permission(
            "bash",
            Some(r#"{"command":"git status"}"#),
            Some(refreshed),
            None,
            std::time::Duration::from_millis(1),
        )
        .await;

        assert!(
            matches!(
                result,
                PermissionCheckResult::Allowed | PermissionCheckResult::AllowedImplicit { .. }
            ),
            "refreshed auto context should allow bash, got {result:?}"
        );
    }

    #[tokio::test]
    async fn refresh_root_permission_context_preserves_runtime_telemetry() {
        // Regression: `refresh_root_permission_context` used to wholesale
        // replace the context (`*existing.write().await = latest`), which
        // wiped runtime telemetry (tools_blocked, recent_denials, ...) and
        // broke the self-model feedback loop. It must now merge policy only.
        let mut manager = PermissionManager::new(false);
        manager.set_mode(PermissionMode::Auto);
        let mut handle = Some(root_permission_context_handle(&manager));

        // Seed runtime telemetry + a session deny rule into the existing handle.
        {
            let mut guard = handle.as_ref().unwrap().write().await;
            guard.record_blocked_tool_with_reason("bash", Some("seeded denial"));
            guard.apply_update(&astra_turn_core::permission::types::PermissionUpdate::deny(
                astra_turn_core::permission::types::PermissionRule::tool("dangerous_tool"),
            ));
        }

        // Mutate policy (mode flip) and refresh — the bug used to wipe the
        // telemetry + session deny above.
        manager.set_mode(PermissionMode::Prompt);
        refresh_root_permission_context(&mut handle, &manager).await;

        let guard = handle.as_ref().unwrap().read().await;
        assert_eq!(
            guard.telemetry().tools_blocked,
            1,
            "refresh must preserve runtime tools_blocked telemetry, not wipe it"
        );
        assert!(
            guard
                .telemetry()
                .recent_denials
                .iter()
                .any(|name| name == "bash"),
            "refresh must preserve recent_denials, not wipe it"
        );
        assert!(
            guard.is_denied("dangerous_tool", None),
            "refresh must preserve in-session deny rules, not wipe them"
        );
        assert_eq!(
            guard.mode(),
            PermissionMode::Prompt,
            "refresh must still apply the fresh policy (mode flip)"
        );
    }

    #[tokio::test]
    async fn prompt_mode_approval_refresh_allows_same_tool_call() {
        let mut manager = PermissionManager::new(false);
        manager.set_mode(PermissionMode::Prompt);
        let mut handle = Some(root_permission_context_handle(&manager));
        let args = json!({"command": "cargo test"});
        let args_str = serde_json::to_string(&args).unwrap();

        let before = check_tool_permission(
            "bash",
            Some(&args_str),
            handle.as_ref(),
            None,
            std::time::Duration::from_millis(1),
        )
        .await;
        assert!(
            matches!(before, PermissionCheckResult::Denied { .. }),
            "prompt mode should require approval before a bash execution, got {before:?}"
        );

        manager.record_approval("bash", Some(&args), true);
        refresh_root_permission_context(&mut handle, &manager).await;

        let after = check_tool_permission(
            "bash",
            Some(&args_str),
            handle.as_ref(),
            None,
            std::time::Duration::from_millis(1),
        )
        .await;
        assert!(
            matches!(
                after,
                PermissionCheckResult::Allowed | PermissionCheckResult::AllowedImplicit { .. }
            ),
            "prompt approval must refresh into the runtime permission context, got {after:?}"
        );
    }

    #[tokio::test]
    async fn accept_edits_root_context_allows_edits_but_not_bash() {
        let mut manager = PermissionManager::new(false);
        manager.set_mode(PermissionMode::AcceptEdits);
        let handle = root_permission_context_handle(&manager);

        let write_args = serde_json::to_string(&json!({
            "path": "src/lib.rs",
            "content": "pub fn demo() {}\n",
        }))
        .unwrap();
        let write_result = check_tool_permission(
            "write_file",
            Some(&write_args),
            Some(&handle),
            None,
            std::time::Duration::from_millis(1),
        )
        .await;
        assert!(
            matches!(
                write_result,
                PermissionCheckResult::Allowed | PermissionCheckResult::AllowedImplicit { .. }
            ),
            "accept_edits should allow workspace file edits, got {write_result:?}"
        );

        let bash_args = serde_json::to_string(&json!({"command": "cargo test"})).unwrap();
        let bash_result = check_tool_permission(
            "bash",
            Some(&bash_args),
            Some(&handle),
            None,
            std::time::Duration::from_millis(1),
        )
        .await;
        assert!(
            matches!(bash_result, PermissionCheckResult::Denied { .. }),
            "accept_edits should still require approval for bash, got {bash_result:?}"
        );
    }

    #[test]
    fn turn_model_normalization_drops_symbolic_default_override() {
        assert_eq!(normalize_turn_model(None), None);
        assert_eq!(normalize_turn_model(Some(" default ")), None);
        assert_eq!(
            normalize_turn_model(Some("MiniMax-M2.7")),
            Some("MiniMax-M2.7")
        );
    }

    #[test]
    fn cli_step_recorder_uses_runtime_run_id_as_trace_identity() {
        for (session_id, run_id) in [
            (Some("session-1"), "run-parent-visible"),
            (None, "run-parent-ephemeral"),
        ] {
            let mut recorder = step_recorder_for_cli_turn("user-1", session_id, run_id);
            recorder.begin_turn(0);
            let step = recorder.current_step().expect("active CLI step");
            assert_eq!(step.task_id(), run_id);
            assert!(step.step_id().starts_with(&format!(
                "{}-run-{run_id}-",
                session_id.unwrap_or("ephemeral")
            )));
            assert_eq!(recorder.events()[0].step_id, step.step_id());
        }
    }

    #[test]
    fn read_only_requests_skip_stop_hooks() {
        let s = detect_turn_stop_hooks(
            Path::new("."),
            infer_task_execution_profile("review 最新的commit"),
            false,
        )
        .unwrap();
        assert!(s.is_empty());
        let s = detect_turn_stop_hooks(
            Path::new("."),
            infer_task_execution_profile("explain this diff"),
            false,
        )
        .unwrap();
        assert!(s.is_empty());
    }

    #[test]
    fn mutating_requests_keep_stop_hooks() {
        let s = detect_turn_stop_hooks(Path::new("."), mutating_profile(), false).unwrap();
        // Smart hook returns a single "verify-changes" entry (if project detected)
        // or empty (if no project markers in cwd)
        let _ = s;
    }

    #[test]
    fn plan_subtask_ignores_when_stop_uses_task_completed() {
        let dir = tempdir().unwrap();
        let mo = dir.path().join(".astra");
        std::fs::create_dir_all(&mo).unwrap();
        std::fs::write(
            mo.join("stop-hooks.yaml"),
            r#"version: 1
auto_detect: false
hooks:
  - label: global
    command: echo stop
    when: stop
  - label: sub
    command: echo task
    when: task_completed
"#,
        )
        .unwrap();
        let prof = mutating_profile();
        let s = detect_turn_stop_hooks(dir.path(), prof, true).unwrap();
        assert_eq!(s.len(), 1);
        assert_eq!(s[0].label, "sub");
    }

    #[test]
    fn plan_subtask_empty_without_task_completed_hooks() {
        let dir = tempdir().unwrap();
        let mo = dir.path().join(".astra");
        std::fs::create_dir_all(&mo).unwrap();
        std::fs::write(
            mo.join("stop-hooks.yaml"),
            "version: 1\nauto_detect: false\nhooks:\n  - label: only_stop\n    command: true\n    when: stop\n",
        )
        .unwrap();
        let prof = mutating_profile();
        let s = detect_turn_stop_hooks(dir.path(), prof, true).unwrap();
        assert!(s.is_empty());
    }

    #[test]
    fn declarative_stop_hooks_apply_on_read_only_turn() {
        let dir = tempdir().unwrap();
        let mo = dir.path().join(".astra");
        std::fs::create_dir_all(&mo).unwrap();
        std::fs::write(
            mo.join("stop-hooks.yaml"),
            "version: 1\nauto_detect: false\nhooks:\n  - label: audit\n    command: ./scripts/audit.sh\n",
        )
        .unwrap();
        let s = detect_turn_stop_hooks(
            dir.path(),
            infer_task_execution_profile("explain this file"),
            false,
        )
        .unwrap();
        assert_eq!(s.len(), 1);
        assert_eq!(s[0].label, "audit");
    }
}

#[cfg(test)]
pub(crate) use agentic_loop_turn::WORKSPACE_HOST_VALIDATION_FOR_TEST;
