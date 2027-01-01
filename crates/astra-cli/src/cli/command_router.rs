use crate::cli::arg_render::{
    apply_system_prompt, render_agent_args, render_bug_args, render_debug_args, render_diff_args,
    render_grep_args, render_permissions_args, render_review_args,
};
use crate::cli::auth_flow::{clear_profile_auth, do_login, do_memoria_login_with_key, do_register};
use crate::cli::cli_config::cli_args::{
    AuditCmd, Cli, Command, JournalCmd, ModelCmd, SessionCaptureCmd, SessionCmd, SkillCmd,
    WorkspaceCmd,
};
use crate::cli::cli_config::cli_utils;
use crate::cli::cli_config::cli_utils::{
    clear_profile_last_session_if_matches_or_warn, get_profile_and_token, load_credentials,
    map_thin_err, persist_profile_last_session, print_json_or_raw, profile_name, prompt_or,
    prompt_password_masked, validate_cli_session_id,
};
use crate::cli::config_manager::{
    execute_config_command, resolve_remote_session_id, save_latest_capture,
};
use crate::cli::exit_code::ExitCode;
use crate::cli::interactive_chat::run_interactive_chat;
use crate::cli::mcp_config::execute_mcp_command;
use crate::cli::one_shot_session_routing::{
    admit_one_shot_session, resolve_one_shot_session_identity,
};
use crate::cli::permission_command::handle_permission_command;
use crate::cli::permission_manager::{PermissionManager, PermissionMode};
use crate::cli::project_instructions::discover_project_instructions;
use crate::cli::session::session_runtime;
use crate::cli::session::session_runtime::session_execution_status;
use crate::cli::session::session_runtime::{
    create_pipeline_modules, create_pipeline_modules_quiet, initialize_session_state,
    try_silent_auth,
};
use crate::cli::session::session_side_effects;
use crate::cli::session::session_state::{ExplainMode, SessionState};
use crate::cli::skill_catalog::{
    SkillCatalogFilter, list_skill_record_from_registry, load_skill_record_from_registry,
    normalize_source_filter,
};
use crate::cli::slash::slash_bug::handle_bug_command;
use crate::cli::slash::slash_debug::handle_debug_command;
use crate::cli::slash::{slash_agent, slash_telemetry};
use crate::cli::stream::streaming_types::StreamResult;
use crate::cli::workspace_inspection::{handle_grep_command, handle_review_command};
use crate::cli::{diff_presenter, journal_diff, journal_digest, journal_tree, theme};
use astra_thin_client::{ThinClientError, paths};
use clap::CommandFactory;
use crossterm::style::Stylize;
use std::io::IsTerminal;
use std::io::Read;

/// A wall deadline has already stopped useful new work.  The rest of its
/// reserve belongs to proving the server-side run reached a terminal state,
/// not to returning a local partial while an owned provider call is still
/// live.  Keep a small serialization margin for the caller/supervisor.
const WALL_DEADLINE_SERVER_TERMINAL_SETTLE_MARGIN: std::time::Duration =
    std::time::Duration::from_secs(5);

/// Time deliberately held back from a bounded one-shot turn for cancellation,
/// durable settlement, and final serialization. The model must plan against
/// the execution slice, not the supervisor-facing wall limit.
const WALL_DEADLINE_TERMINAL_RESERVE: std::time::Duration = std::time::Duration::from_secs(70);

/// Additional client-side allowance for payload construction, transport, and
/// request admission. This is deducted in addition to the terminal reserve so
/// the Server never receives a rounded-up execution slice.
const WALL_BUDGET_REQUEST_SAFETY_MARGIN: std::time::Duration = std::time::Duration::from_secs(2);

async fn create_native_server_session_identity(
    api: &astra_thin_client::ThinClient,
    token: &str,
    deadline: Option<tokio::time::Instant>,
) -> Result<String, String> {
    let create = crate::cli::slash::slash_state::create_server_session_identity(api, token);
    match deadline {
        Some(deadline) => tokio::time::timeout_at(deadline, create)
            .await
            .map_err(|_| {
                "request wall deadline expired while creating Server session".to_string()
            })?,
        None => create.await,
    }
}

/// Ctrl+C, or SIGTERM from `kill`, `timeout` or a service manager. Without a
/// handler, SIGTERM ends the process with the run and its local command still
/// active. The first poll installs the handlers and a pending future keeps the
/// signal.
async fn one_shot_interrupt() -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut terminate = signal(SignalKind::terminate())?;
        tokio::select! {
            result = tokio::signal::ctrl_c() => result,
            Some(()) = terminate.recv() => Ok(()),
        }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await
}

/// Keep both signal observations alive while joining the same cleanup future.
/// A first interrupt during cleanup establishes the existing request deadline;
/// a second interrupt vetoes recovery without abandoning owned cleanup work.
async fn settle_one_shot_cleanup_observing_interrupt(
    cleanup: impl std::future::Future<Output = Result<(), String>>,
    phase: &str,
    first_interrupt: &mut (impl std::future::Future<Output = std::io::Result<()>> + Unpin),
    second_interrupt: &mut (impl std::future::Future<Output = std::io::Result<()>> + Unpin),
    user_interrupted: &mut bool,
    second_interrupted: &mut bool,
    terminal_deadline: &mut Option<tokio::time::Instant>,
) -> Result<(), String> {
    tokio::pin!(cleanup);
    loop {
        tokio::select! {
            biased;
            _ = &mut *first_interrupt, if !*user_interrupted => {
                *user_interrupted = true;
                let signal_deadline = tokio::time::Instant::now()
                    + std::time::Duration::from_secs(10);
                *terminal_deadline = Some(terminal_deadline.map_or(signal_deadline,
                    |deadline| deadline.min(signal_deadline)));
            }
            _ = &mut *second_interrupt, if *user_interrupted && !*second_interrupted => {
                *second_interrupted = true;
            }
            result = &mut cleanup => return result,
            _ = async {
                match *terminal_deadline {
                    Some(deadline) => tokio::time::sleep_until(deadline).await,
                    None => std::future::pending::<()>().await,
                }
            } => return Err(format!("request interruption {phase} did not settle")),
        }
    }
}

async fn settle_one_shot_stream_event_writer(
    writer: Option<tokio::task::JoinHandle<std::io::Result<()>>>,
    terminal_deadline: Option<tokio::time::Instant>,
) -> Result<(), String> {
    let Some(mut writer) = writer else {
        return Ok(());
    };

    let result = if let Some(deadline) = terminal_deadline {
        let writer_budget = deadline
            .saturating_duration_since(tokio::time::Instant::now())
            .min(std::time::Duration::from_secs(5));
        match tokio::time::timeout(writer_budget, &mut writer).await {
            Ok(result) => result,
            Err(_) => {
                writer.abort();
                return Err("request wall deadline stream-event writer did not settle".to_string());
            }
        }
    } else {
        writer.await
    };

    result
        .map_err(|error| format!("stream-event writer task failed: {error}"))?
        .map_err(|error| format!("stream-event file write failed: {error}"))
}

/// Inspection only: two existing Server reads under one captured owner and
/// deadline. Neither partial output nor a local journal substitutes for a
/// failed read. This is not a transactional snapshot; both source coverages
/// and timestamps remain in the returned envelope.
async fn capture_session_execution(
    api: &astra_thin_client::ThinClient,
    profile: Option<&str>,
    session_id: &str,
    include_transcript: bool,
    include_run_events: bool,
) -> Result<serde_json::Value, String> {
    const MAX_SOURCE_BYTES: usize = 2 * 1024 * 1024;
    const MAX_CAPTURE_BYTES: usize = 5 * 1024 * 1024;
    let (_, selected_profile, selected, token) = get_profile_and_token(profile)?;
    let auth = cli_utils::cli_owner_auth_snapshot();
    if !auth.is_current()
        || auth.profile_name.as_deref() != Some(selected_profile.as_str())
        || auth.server_account_id.is_none()
        || auth.server_account_id != selected.account_id
    {
        return Err("execution capture requires the attached signed-in account".into());
    }
    let owner = crate::cli::stream::stream_events_writer::StreamEventOwner::capture(api)?;
    if owner.account_id != auth.server_account_id || owner.profile_name != auth.profile_name {
        return Err("execution capture owner changed before dispatch".into());
    }
    let api = match &auth.native_binding {
        Some(binding) => api.clone().with_bearer_provider(binding.clone()),
        None => api.clone().without_bearer_provider(),
    };
    let read = async {
        let tree: astra_server_types::SessionRunTreeSnapshot = api
            .get_authed_json_bounded(
                &token,
                &format!("{}?limit=200", paths::session_runs(session_id)),
                MAX_SOURCE_BYTES,
            )
            .await
            .map_err(map_thin_err)?;
        if !auth.is_current() {
            return Err("execution capture owner changed between reads".into());
        }
        let reflection: astra_services::reflect::ReflectReport = api
            .get_authed_json_bounded(
                &token,
                &format!(
                    "{}?topic=execution&facet=trace&depth=forensic&horizon=session",
                    paths::chat_session_reflect(session_id)
                ),
                MAX_SOURCE_BYTES,
            )
            .await
            .map_err(map_thin_err)?;
        if tree.schema_version != astra_server_types::SESSION_RUN_TREE_SCHEMA_VERSION
            || reflection.schema_version != 2
            || tree.session_id != session_id
            || reflection.session_id != session_id
            || !auth.is_current()
        {
            return Err("execution capture identity or source schema changed".to_string());
        }
        let run_ids: Vec<_> = if include_run_events {
            tree.runs.iter().map(|run| run.run_id.clone()).collect()
        } else {
            Vec::new()
        };
        if include_run_events
            && (tree.truncated
                || run_ids.len() > 200
                || run_ids.iter().any(String::is_empty)
                || run_ids
                    .iter()
                    .collect::<std::collections::BTreeSet<_>>()
                    .len()
                    != run_ids.len())
        {
            return Err("run event capture requires a complete bounded run tree".into());
        }
        let mut capture = serde_json::json!({
            "schema_version": 1,
            "session_id": session_id,
            "owner": owner,
            "run_tree": tree,
            "run_tree_note": "Tool-call totals are persisted aggregates and may lag while a run is active.",
            "reflection": reflection,
        });
        if include_run_events {
            let mut projections = Vec::new();
            let mut retained_bytes = serde_json::to_vec(&capture)
                .map_err(|e| e.to_string())?
                .len();
            for batch in run_ids.chunks(4) {
                // The existing projection is an authenticated, sanitized recent
                // tail. Preserve its watermark; absence is not historical proof.
                let reads = batch.iter().map(|run_id| async {
                    if !auth.is_current() {
                        return Err("execution capture owner changed during run event read".into());
                    }
                    let projection: serde_json::Value = api
                        .get_authed_json_bounded(
                            &token,
                            &format!("{}/projection?recent_limit=500", paths::chat_run(run_id)),
                            MAX_SOURCE_BYTES,
                        )
                        .await
                        .map_err(map_thin_err)?;
                    if projection["session_id"].as_str() != Some(session_id)
                        || projection["run_id"].as_str() != Some(run_id.as_str())
                        || !projection["recent_events"].is_array()
                        || projection["run_event_high_watermark"].as_i64().is_none()
                        || !auth.is_current()
                    {
                        return Err(
                            "execution run projection identity or coverage unavailable".into()
                        );
                    }
                    Ok::<_, String>(projection)
                });
                for result in futures_util::future::join_all(reads).await {
                    let projection = result?;
                    retained_bytes += serde_json::to_vec(&projection)
                        .map_err(|e| e.to_string())?
                        .len();
                    if retained_bytes >= MAX_CAPTURE_BYTES {
                        return Err(
                            "execution run projections exceeded the capture byte limit".into()
                        );
                    }
                    projections.push(projection);
                }
            }
            capture["run_projections"] = serde_json::Value::Array(projections);
        }
        if include_transcript {
            let mut items = Vec::new();
            let mut before = None;
            let mut retained_bytes = 0usize;
            loop {
                if !auth.is_current() {
                    return Err("execution capture owner changed during transcript read".into());
                }
                let mut route = format!("{}?limit=200", paths::session_transcript(session_id));
                if let Some(cursor) = before {
                    route.push_str(&format!("&before_seq={cursor}"));
                }
                let page: astra_thin_client::SessionTranscriptPage = api
                    .get_authed_json_bounded(&token, &route, MAX_SOURCE_BYTES)
                    .await
                    .map_err(map_thin_err)?;
                retained_bytes += serde_json::to_vec(&page).map_err(|e| e.to_string())?.len();
                if page.session_id != session_id
                    || retained_bytes > MAX_SOURCE_BYTES
                    || items.len() + page.items.len() > 4096
                    || !auth.is_current()
                    || page.items.iter().any(|item| {
                        item.session_id != session_id
                            || item.item_seq <= 0
                            || before.is_some_and(|cursor| item.item_seq >= cursor)
                    })
                {
                    return Err("execution transcript identity or capacity boundary failed".into());
                }
                let oldest = page.items.iter().map(|item| item.item_seq).min();
                items.extend(page.items);
                if !page.has_more {
                    if page.next_before_seq.is_some() && page.next_before_seq != oldest {
                        return Err(
                            "execution transcript has a contradictory terminal cursor".into()
                        );
                    }
                    break;
                }
                let cursor = page
                    .next_before_seq
                    .ok_or("execution transcript is missing its cursor")?;
                if oldest != Some(cursor) || before.is_some_and(|prior| cursor >= prior) {
                    return Err("execution transcript cursor did not advance".into());
                }
                before = Some(cursor);
            }
            items.sort_by_key(|item| item.item_seq);
            if items
                .windows(2)
                .any(|pair| pair[0].item_seq == pair[1].item_seq)
            {
                return Err("execution transcript has duplicate item identities".into());
            }
            capture["transcript"] =
                serde_json::to_value(astra_thin_client::SessionTranscriptPage {
                    session_id: session_id.to_string(),
                    items,
                    next_before_seq: None,
                    has_more: false,
                })
                .map_err(|e| e.to_string())?;
        }
        if serde_json::to_vec(&capture)
            .map_err(|e| e.to_string())?
            .len()
            > MAX_CAPTURE_BYTES
        {
            return Err("execution capture exceeded its output byte limit".into());
        }
        if !auth.is_current() {
            return Err("execution capture owner changed before publication".into());
        }
        Ok(capture)
    };
    tokio::time::timeout(std::time::Duration::from_secs(15), read)
        .await
        .map_err(|_| "execution capture exceeded its total read deadline".to_string())?
}

async fn start_http_server(host: &str, port: u16) -> Result<(), String> {
    let addr: std::net::SocketAddr = format!("{host}:{port}")
        .parse()
        .map_err(|e| format!("Invalid listen address: {e}"))?;
    eprintln!(
        "  {} {} on {}",
        "▸".bold().magenta(),
        "Starting API server".bold(),
        addr.to_string().magenta()
    );
    astra_runtime::serve(addr)
        .await
        .map_err(|e| format!("API server failed to start: {e}"))
}

async fn fresh_access_token_or_error(
    api: &astra_thin_client::ThinClient,
    profile: Option<&str>,
) -> Result<String, String> {
    session_runtime::presented_access_token(api, profile)
        .await
        .map_err(|miss| {
            format!(
                "Unable to obtain a valid access token. {}",
                miss.startup_warning()
            )
        })
}

fn repl_bridge_command_requires_access_token(slash_cmd: &str) -> bool {
    matches!(slash_cmd, "/plan" | "/review" | "/grep")
}

async fn repl_bridge_access_token(
    slash_cmd: &str,
    api: &astra_thin_client::ThinClient,
    profile: Option<&str>,
) -> Result<Option<String>, String> {
    if repl_bridge_command_requires_access_token(slash_cmd) {
        return fresh_access_token_or_error(api, profile).await.map(Some);
    }
    Ok(session_runtime::fresh_access_token(api, profile).await)
}

impl From<ExitCode> for i32 {
    fn from(code: ExitCode) -> i32 {
        code as i32
    }
}

fn maybe_load_project_instructions(state: &mut SessionState) {
    state.project_instructions = discover_project_instructions().map(Into::into);
}

fn validated_cli_session_arg(session_id: &str) -> Result<&str, String> {
    validate_cli_session_id(session_id)?;
    Ok(session_id)
}

async fn delete_session_and_local_history(
    api: &astra_thin_client::ThinClient,
    token: &str,
    session_id: &str,
) -> Result<String, String> {
    validate_cli_session_id(session_id)?;
    let owner = astra_services::local_owner_scope();
    // Do not race a live local turn or allow it to recreate a deleted journal.
    let _lease = astra_services::session_journal::SessionExecutionLease::try_acquire_for_owner(
        &owner, session_id,
    )
    .map_err(|error| format!("cannot delete active local session {session_id}: {error}"))?;
    let body = api
        .delete_session_text(token, session_id)
        .await
        .map_err(map_thin_err)?;
    // The server cannot remove CLI-local journal/CSL files. Only clean this
    // profile's exact session after remote deletion has succeeded.
    astra_services::session_journal::delete_session_for_owner(&owner, session_id).map_err(|error| {
        format!("session {session_id} was deleted on the server, but local history cleanup failed: {error}")
    })?;
    Ok(body)
}

fn record_stream_persistence_error(sr: &mut StreamResult, detail: impl Into<String>) {
    let detail = detail.into();
    match sr.session_persistence_error.as_deref() {
        Some(existing) if existing == detail => {}
        Some(existing) => {
            sr.session_persistence_error = Some(format!("{existing}; {detail}"));
        }
        None => sr.session_persistence_error = Some(detail),
    }
}

/// Durable settlement authority for a headless turn.
///
/// A canonical journal commit is irreversible business-turn progress. Derived
/// CSL/profile projections may still fail afterwards; callers must repair
/// those projections instead of retrying the already-committed turn.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum HeadlessCanonicalCommitStatus {
    NotRequested,
    ContentOmitted,
    Committed,
    NotCommitted,
    Unknown,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct HeadlessSessionSettlement {
    pub(crate) canonical_session_id: Option<String>,
    pub(crate) commit_status: HeadlessCanonicalCommitStatus,
    pub(crate) projection_repair_required: bool,
    pub(crate) persistence_error: Option<String>,
}

pub(crate) fn persist_headless_session_state(
    profile: Option<&str>,
    model: Option<&str>,
    line: &str,
    sr: &mut StreamResult,
    turn_start: std::time::Instant,
    execution_lease: Option<&astra_services::session_journal::SessionExecutionLease>,
) -> HeadlessSessionSettlement {
    let requested_session_id = sr.session_id.clone();
    let (commit_status, persisted_turn) = match session_side_effects::append_one_shot_journal_events(
        sr.session_id.as_deref(),
        model,
        line,
        sr,
        turn_start,
        execution_lease,
    ) {
        Ok(Some(session_side_effects::OneShotJournalSettlement::Canonical(turn))) => {
            if let Some(error) = turn.persistence_error.as_ref() {
                record_stream_persistence_error(sr, error.clone());
            }
            (HeadlessCanonicalCommitStatus::Committed, Some(turn))
        }
        Ok(Some(session_side_effects::OneShotJournalSettlement::ContentOmitted {
            persistence_error,
        })) => {
            sr.local_continuation_omitted = true;
            if let Some(error) = persistence_error {
                record_stream_persistence_error(sr, error);
            }
            (HeadlessCanonicalCommitStatus::ContentOmitted, None)
        }
        Ok(None) => (HeadlessCanonicalCommitStatus::NotRequested, None),
        Err(session_side_effects::OneShotJournalCommitError::NotCommitted(error)) => {
            record_stream_persistence_error(sr, error);
            (HeadlessCanonicalCommitStatus::NotCommitted, None)
        }
        Err(session_side_effects::OneShotJournalCommitError::CommitUnknown(error)) => {
            record_stream_persistence_error(sr, error);
            (HeadlessCanonicalCommitStatus::Unknown, None)
        }
    };

    // Local journal and CSL persistence are independent of any degradation
    // already reported by the remote session. The local journal turn supplies
    // the sequence number and remains a lower-fidelity recovery fallback when
    // the richer CSL snapshot cannot be written.
    let canonical_committed = commit_status == HeadlessCanonicalCommitStatus::Committed;
    let mut canonical_recovery_persisted = false;
    if let (Some(session_id), Some(persisted)) = (sr.session_id.clone(), persisted_turn) {
        // A later interactive resume treats a missing workspace as lost
        // checkout authority. Initialize it only for the first committed turn.
        // Never infer a replacement for a missing selection on a later turn.
        if persisted.turn == 1
            && let Err(error) = astra_services::session_workspace::update_workspace(
                &session_id,
                || {
                    astra_services::session_workspace::WorkspaceMetadata::new(
                        &session_id,
                        model.unwrap_or_default(),
                    )
                },
                |workspace| workspace.turn_count = workspace.turn_count.max(persisted.turn),
            )
        {
            record_stream_persistence_error(
                sr,
                format!("failed to persist one-shot workspace: {error}"),
            );
        }
        let canonical_messages = persisted.conversation.messages();
        if canonical_messages.is_empty() {
            record_stream_persistence_error(
                sr,
                "failed to persist one-shot canonical continuation: canonical messages are empty",
            );
        } else {
            let csl_state = astra_turn_core::conversation_log::SessionStateCompact {
                source_cursor: Some(persisted.conversation.cursor().clone()),
                recent_tools: sr.tools_used.clone(),
                deferred_tool_activations:
                    astra_turn_core::tool::deferred_activation::merged_deferred_tool_activations(
                        canonical_messages,
                        sr.deferred_tool_activations.clone(),
                    ),
                ..Default::default()
            };
            match crate::cli::session::session_recovery::csl::write_full_csl_snapshot_atomic(
                &session_id,
                persisted.turn,
                canonical_messages,
                &csl_state,
            ) {
                Ok(()) => canonical_recovery_persisted = true,
                Err(error) => record_stream_persistence_error(
                    sr,
                    format!("failed to persist one-shot canonical continuation: {error}"),
                ),
            }
        }
    }

    if canonical_committed
        && canonical_recovery_persisted
        && sr.session_persistence_error.is_none()
        && let Some(sid) = sr.session_id.as_deref()
        && let Err(error) = persist_profile_last_session(profile, sid)
    {
        record_stream_persistence_error(
            sr,
            format!("failed to persist last session pointer: {error}"),
        );
    }

    HeadlessSessionSettlement {
        canonical_session_id: canonical_committed
            .then_some(requested_session_id)
            .flatten(),
        commit_status,
        projection_repair_required: canonical_committed && sr.session_persistence_error.is_some(),
        persistence_error: sr.session_persistence_error.clone(),
    }
}

fn finalize_one_shot_stream_result(
    profile: Option<&str>,
    model: Option<&str>,
    line: &str,
    sr: &mut StreamResult,
    turn_start: std::time::Instant,
    execution_lease: Option<&astra_services::session_journal::SessionExecutionLease>,
) -> ExitCode {
    retain_interrupted_partial_canonical_messages(sr, line);
    let _settlement =
        persist_headless_session_state(profile, model, line, sr, turn_start, execution_lease);
    compute_exit_code(sr)
}

pub(crate) fn finalize_one_shot_stream_result_with_request_lease(
    profile: Option<&str>,
    model: Option<&str>,
    line: &str,
    sr: &mut StreamResult,
    turn_start: std::time::Instant,
    request_lease: &crate::cli::session::session_execution_lease::RequestSessionExecutionLease,
) -> ExitCode {
    let session_id = sr.session_id.clone();
    match request_lease.with_matching_lease(session_id.as_deref(), |lease| {
        finalize_one_shot_stream_result(profile, model, line, sr, turn_start, Some(lease))
    }) {
        Ok(exit_code) => exit_code,
        Err(failure) => {
            // Identity/lease admission precedes persistence. Once persistence
            // itself has reported a durability error, retain that exact cause
            // instead of replacing it with a secondary wrapper failure.
            if sr.session_persistence_error.is_none() {
                record_stream_persistence_error(sr, failure.message);
            }
            compute_exit_code(sr)
        }
    }
}

fn effective_one_shot_model<'a>(
    explicit_model: Option<&'a str>,
    restored_model: Option<&'a str>,
    fallback_model: Option<&'a str>,
) -> Option<&'a str> {
    explicit_model
        .filter(|model| !model.trim().is_empty())
        .or_else(|| restored_model.filter(|model| !model.trim().is_empty()))
        .or_else(|| fallback_model.filter(|model| !model.trim().is_empty()))
}

#[derive(Debug)]
struct ResolvedOneShotModel {
    #[cfg(unix)]
    _device_runner: Option<crate::cli::device_models::DeviceRunner>,
    model: Option<String>,
    offering_id: Option<String>,
    context_window: Option<u32>,
}

fn validated_one_shot_selection(
    selection: session_runtime::ServerModelSelection,
    requested_model: Option<&str>,
    #[cfg(unix)] device_runner: Option<crate::cli::device_models::DeviceRunner>,
) -> Result<ResolvedOneShotModel, String> {
    let Some(window) = selection.context_window.filter(|value| *value > 0) else {
        return Err(format!(
            "model '{}' is missing positive context_window metadata in the server registry",
            selection.name
        ));
    };
    Ok(ResolvedOneShotModel {
        #[cfg(unix)]
        _device_runner: device_runner,
        // Keep the requested spelling and thinking suffix, but pin the
        // offering and its budget to the same catalog observation.
        model: Some(requested_model.map(str::to_owned).unwrap_or(selection.name)),
        offering_id: Some(selection.offering_id),
        context_window: Some(window),
    })
}

async fn resolve_one_shot_model(
    api: &astra_thin_client::ThinClient,
    token: &str,
    explicit_model: Option<&str>,
    restored_model: Option<&str>,
    fallback_model: Option<&str>,
) -> Result<ResolvedOneShotModel, String> {
    let requested_model = effective_one_shot_model(explicit_model, restored_model, fallback_model);
    let Some(requested_model) = requested_model else {
        return match session_runtime::resolve_server_default_model(api, token).await {
            session_runtime::ServerDefaultModel::Selected(selection) => {
                validated_one_shot_selection(
                    selection,
                    None,
                    #[cfg(unix)]
                    None,
                )
            }
            session_runtime::ServerDefaultModel::NoModels => Ok(ResolvedOneShotModel {
                #[cfg(unix)]
                _device_runner: None,
                model: None,
                offering_id: None,
                context_window: None,
            }),
            session_runtime::ServerDefaultModel::Unavailable(error) => Err(error.to_string()),
        };
    };

    let resolve = || {
        session_runtime::resolve_server_model_selection(
            api,
            token,
            requested_model,
            astra_core::model_wire::purpose::ModelCatalogPurpose::Chat,
        )
    };
    #[cfg(unix)]
    let (selection, device_runner) = {
        use crate::cli::device_models::start_for_model;
        let exact_device = crate::cli::device_models::is_device_offering_selector(requested_model);
        let mut runner = if exact_device {
            start_for_model(Some(requested_model), false).await?
        } else {
            None
        };
        let mut selection = resolve().await;
        // Resolve an active organization Offering before inspecting local
        // device state. A missing alias can still be a saved, offline model.
        let needs_device_lookup = match &selection {
            Ok(selected) => {
                astra_services::runner_model_bindings::is_runner_offering_id(&selected.offering_id)
            }
            Err(error) => error.kind == astra_core::ErrorKind::InvalidRequest,
        };
        if !exact_device && needs_device_lookup {
            runner = start_for_model(Some(requested_model), false).await?;
        }
        if runner.is_some() && needs_device_lookup {
            let owner = crate::cli::cli_config::cli_utils::cli_owner_auth_snapshot();
            let catalog =
                session_runtime::wait_for_device_catalog(api, &owner, requested_model).await?;
            selection = session_runtime::resolve_server_model_selection_from_catalog(
                requested_model,
                &catalog,
            )
            .map_err(|error| {
                astra_core::ClassifiedError::new(astra_core::ErrorKind::InvalidRequest, error)
            });
        }
        (selection, runner)
    };
    #[cfg(not(unix))]
    let selection = resolve().await;
    let selection = selection.map_err(|error| {
        format!("failed to resolve selected model '{requested_model}': {error}")
    })?;
    validated_one_shot_selection(
        selection,
        Some(requested_model),
        #[cfg(unix)]
        device_runner,
    )
}

#[cfg(test)]
mod session_delete_tests {
    use super::delete_session_and_local_history;
    use astra_services::session_journal;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    fn seed_local_history(session_id: &str) -> std::path::PathBuf {
        let base = session_journal::local_owner_sessions_dir();
        std::fs::create_dir_all(base.join(session_id)).unwrap();
        std::fs::write(base.join(format!("{session_id}.jsonl")), "{}\n").unwrap();
        std::fs::write(base.join(session_id).join("conversation_log.jsonl"), "{}\n").unwrap();
        base
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn session_delete_removes_only_selected_local_history_after_remote_success() {
        let (_tmp, _guard) = crate::tests::isolated_sessions_dir();
        let sid = "delete-selected";
        let base = seed_local_history(sid);
        seed_local_history("keep-other-session");
        let other_owner = astra_services::OwnerScope::user("other-account").unwrap();
        let other_path = session_journal::journal_file_path_for_owner(&other_owner, sid).unwrap();
        std::fs::create_dir_all(other_path.parent().unwrap()).unwrap();
        std::fs::write(&other_path, "{}\n").unwrap();
        let server = MockServer::start().await;
        Mock::given(method("DELETE"))
            .and(path(format!("/sessions/{sid}")))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        delete_session_and_local_history(&api, "test-token", sid)
            .await
            .unwrap();
        assert!(!base.join(format!("{sid}.jsonl")).exists());
        assert!(!base.join(sid).exists());
        assert!(
            !session_journal::list_sessions()
                .unwrap()
                .contains(&sid.to_string())
        );
        assert!(base.join("keep-other-session.jsonl").exists());
        assert!(
            base.join("keep-other-session/conversation_log.jsonl")
                .exists()
        );
        assert!(other_path.exists());
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn session_delete_keeps_local_history_when_remote_delete_fails() {
        let (_tmp, _guard) = crate::tests::isolated_sessions_dir();
        let sid = "delete-remote-failure";
        let base = seed_local_history(sid);
        let server = MockServer::start().await;
        Mock::given(method("DELETE"))
            .and(path(format!("/sessions/{sid}")))
            .respond_with(ResponseTemplate::new(403))
            .expect(1)
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        assert!(
            delete_session_and_local_history(&api, "test-token", sid)
                .await
                .is_err()
        );
        assert!(base.join(format!("{sid}.jsonl")).exists());
        assert!(base.join(sid).join("conversation_log.jsonl").exists());
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn session_delete_rejects_live_local_session_before_remote_mutation() {
        let (_tmp, _guard) = crate::tests::isolated_sessions_dir();
        let sid = "delete-live-session";
        let base = seed_local_history(sid);
        let _lease = session_journal::SessionExecutionLease::try_acquire(sid).unwrap();
        let server = MockServer::start().await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let error = delete_session_and_local_history(&api, "test-token", sid)
            .await
            .unwrap_err();
        assert!(error.contains("cannot delete active local session"));
        assert!(server.received_requests().await.unwrap().is_empty());
        assert!(base.join(format!("{sid}.jsonl")).exists());
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn session_delete_reports_local_cleanup_failure_after_remote_success() {
        let (_tmp, _guard) = crate::tests::isolated_sessions_dir();
        let sid = "delete-local-failure";
        let journal = session_journal::journal_file_path(sid);
        // A directory at the journal path produces a deterministic I/O error.
        std::fs::create_dir_all(journal).unwrap();
        let server = MockServer::start().await;
        Mock::given(method("DELETE"))
            .and(path(format!("/sessions/{sid}")))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let error = delete_session_and_local_history(&api, "test-token", sid)
            .await
            .unwrap_err();
        assert!(error.contains("was deleted on the server, but local history cleanup failed"));
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn session_delete_retries_busy_local_history_after_remote_success() {
        let (_tmp, _guard) = crate::tests::isolated_sessions_dir();
        let sid = "delete-retry";
        let base = seed_local_history(sid);
        let journal = base.join(format!("{sid}.jsonl"));
        let busy = std::fs::File::open(&journal).unwrap();
        fs2::FileExt::lock_exclusive(&busy).unwrap();
        let server = MockServer::start().await;
        Mock::given(method("DELETE"))
            .and(path(format!("/sessions/{sid}")))
            .respond_with(ResponseTemplate::new(204))
            .expect(2)
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();

        let error = delete_session_and_local_history(&api, "test-token", sid)
            .await
            .unwrap_err();
        assert!(error.contains("was deleted on the server, but local history cleanup failed"));
        assert!(journal.exists());
        drop(busy);
        delete_session_and_local_history(&api, "test-token", sid)
            .await
            .unwrap();
        assert!(!journal.exists());
        assert!(!base.join(sid).exists());
    }
}

#[cfg(test)]
mod exact_model_resolution_tests {
    use super::{register_one_shot_edge, resolve_one_shot_model};
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[tokio::test]
    #[serial_test::serial]
    async fn one_shot_edge_registration_requires_server_admission_and_honors_deadline() {
        let _home = crate::test_utils::HomeGuard::temp();
        let _state_root = crate::test_utils::ProcessEnvGuard::remove("ASTRA_LOCAL_STATE_ROOT");
        assert!(crate::cli::edge_lifecycle::edge_cloud_registry_enabled());
        let server = MockServer::start().await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).expect("client");
        Mock::given(method("POST"))
            .and(path("/agents/edge"))
            .respond_with(ResponseTemplate::new(403))
            .expect(1)
            .mount(&server)
            .await;
        let error: String = register_one_shot_edge(&api, "token", None)
            .await
            .expect_err("registration failure must stop the turn")
            .into();
        assert!(error.contains("Edge registration failed before chat"));
        let requests = server.received_requests().await.expect("requests");
        let body: serde_json::Value = serde_json::from_slice(&requests[0].body).expect("body");
        assert!(body["materialization_id"].as_str().is_some());
        assert!(body["worktree_path"].as_str().is_some());
        server.reset().await;
        Mock::given(method("POST"))
            .and(path("/agents/edge"))
            .respond_with(ResponseTemplate::new(200).set_delay(std::time::Duration::from_secs(1)))
            .mount(&server)
            .await;
        let error = register_one_shot_edge(
            &api,
            "token",
            Some(tokio::time::Instant::now() + std::time::Duration::from_millis(50)),
        )
        .await
        .expect_err("registration must respect the caller deadline");
        let error: String = error.into();
        assert!(error.contains("deadline expired during Edge registration"));
    }

    /// #1341 review: with the default registry, a stale checkout binding must
    /// reach `chat --json` as the typed workspace code (not `turn_failed` /
    /// `[auth]`), non-retryable, before any turn request.
    #[tokio::test]
    #[serial_test::serial]
    async fn one_shot_stale_checkout_reports_workspace_code_before_turn() {
        let _home = crate::test_utils::HomeGuard::temp();
        let _state_root = crate::test_utils::ProcessEnvGuard::remove("ASTRA_LOCAL_STATE_ROOT");
        let _registry = crate::test_utils::ProcessEnvGuard::remove("ASTRA_EDGE_REGISTRY");
        assert!(crate::cli::edge_lifecycle::edge_cloud_registry_enabled());
        let server = MockServer::start().await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).expect("client");
        Mock::given(method("POST"))
            .and(path("/agents/edge"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"ok": true})))
            .expect(1)
            .mount(&server)
            .await;
        assert!(
            register_one_shot_edge(&api, "token", None).await.is_ok(),
            "a fresh checkout registers"
        );
        crate::cli::edge_lifecycle::make_current_checkout_binding_stale_for_test();
        let failure = match register_one_shot_edge(&api, "token", None).await {
            Err(super::OneShotEdgeFailure::Workspace(failure)) => *failure,
            Err(super::OneShotEdgeFailure::Message(message)) => {
                panic!("stale checkout lost its code: {message}")
            }
            Ok(()) => panic!("stale checkout must not register"),
        };
        assert_eq!(
            super::hard_failure_exit_code(&failure),
            crate::cli::exit_code::ExitCode::ToolFailure
        );
        let output = super::hard_failure_json_output(failure);
        assert_eq!(
            output["error_code"],
            astra_runtime_env::WORKSPACE_CHECKOUT_BINDING_MISMATCH
        );
        assert_eq!(output["error_kind"], "tool_unavailable");
        assert_eq!(output["error_metadata"]["retryable"], false);
        assert_eq!(output["server_admission_not_dispatched"], true);
        assert!(!output["error"].as_str().unwrap().starts_with("[auth]"));
        // Only the fresh registration reached the server; nothing after it.
        server.verify().await;
    }

    #[tokio::test]
    async fn async_resolution_rejects_model_missing_from_authoritative_catalog() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/models"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "items": [{
                    "offering_id": "offer-1",
                    "access_id": "self-hosted",
                    "access_kind": "self_hosted",
                    "access_label": "Self-hosted",
                    "execution_placement": "server",
                    "name": "listed-model",
                    "provider": "openai",
                    "description": null,
                    "is_active": true,
                    "context_window": 128000,
                    "max_completion_tokens": null,
                    "architecture": null,
                    "thinking_capability": null
                }],
                "next_cursor": null,
                "limit": 50,
                "total": 1,
                "catalog_revision": "sha256:test"
            })))
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).expect("client");
        let error = resolve_one_shot_model(&api, "token", Some("overflow-model"), None, None)
            .await
            .expect_err("missing Offering must fail closed");
        assert!(error.contains("authoritative catalog"), "{error}");
    }

    #[tokio::test]
    async fn default_model_failure_does_not_become_missing_model_selection() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/model-access"))
            .respond_with(ResponseTemplate::new(503).set_body_json(serde_json::json!({
                "error": "Service Unavailable",
                "error_code": "genesis_unavailable",
                "detail": "Genesis is temporarily unavailable"
            })))
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).expect("client");
        let error = resolve_one_shot_model(&api, "token", None, None, None)
            .await
            .expect_err("owner failure must not become an empty model selection");
        assert!(
            error.contains("503") || error.contains("genesis_unavailable"),
            "{error}"
        );
        assert!(!error.contains("missing_model_selection"));
    }

    #[tokio::test]
    async fn default_model_resolution_reuses_the_authoritative_offering() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/model-access"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "accesses": [],
                "offerings": [{
                    "offering_id": "offer-default",
                    "access_id": "self-hosted",
                    "access_kind": "self_hosted",
                    "access_label": "Self-hosted",
                    "execution_placement": "server",
                    "name": "default-model",
                    "provider": "openai",
                    "description": null,
                    "is_active": true,
                    "context_window": 128000,
                    "max_completion_tokens": null,
                    "architecture": null,
                    "thinking_capability": null
                }],
                "default_offering_id": "offer-default",
                "default_resolution": {
                    "state": "selected",
                    "offering_id": "offer-default",
                    "source": "astra",
                    "scope": "effective_catalog"
                },
                "next_cursor": null,
                "limit": 50,
                "total": 1,
                "catalog_revision": "sha256:test",
                "observed_at": "2026-09-21T00:00:00Z"
            })))
            .expect(1)
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).expect("client");

        let resolved = resolve_one_shot_model(&api, "token", None, None, None)
            .await
            .expect("default model should resolve");

        assert_eq!(resolved.model.as_deref(), Some("default-model"));
        assert_eq!(resolved.offering_id.as_deref(), Some("offer-default"));
        assert_eq!(resolved.context_window, Some(128000));
        let requests = server.received_requests().await.expect("requests");
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].url.path(), "/model-access");
    }
}

fn effective_one_shot_permission_mode(
    explicit_mode: Option<&str>,
    explicit_auto: bool,
    restored_mode: Option<&str>,
    launch_mode: Option<PermissionMode>,
) -> Result<PermissionMode, String> {
    let danger_full_access = launch_mode == Some(PermissionMode::DangerFullAccess);
    Cli::validate_permission_mode_combination(danger_full_access, explicit_mode)?;
    if danger_full_access {
        return Ok(PermissionMode::DangerFullAccess);
    }
    if let Some(mode) = explicit_mode.filter(|mode| !mode.trim().is_empty()) {
        return mode
            .parse::<PermissionMode>()
            .map_err(|error| format!("invalid permission mode '{mode}': {error}"));
    }
    if explicit_auto {
        return Ok(PermissionMode::Auto);
    }
    if let Some(mode) = launch_mode {
        return Ok(mode);
    }
    if let Some(mode) = restored_mode.filter(|mode| !mode.trim().is_empty()) {
        return PermissionMode::from_persisted_str(mode, false).map_err(|error| {
            format!("invalid restored session permission mode '{mode}': {error}")
        });
    }
    Ok(PermissionMode::Prompt)
}

#[cfg(test)]
mod one_shot_permission_mode_tests {
    use super::*;

    #[test]
    fn restored_danger_requires_renewed_process_opt_in() {
        assert_eq!(
            effective_one_shot_permission_mode(None, false, Some("danger_full_access"), None,)
                .unwrap(),
            PermissionMode::Auto
        );
        assert_eq!(
            effective_one_shot_permission_mode(
                None,
                false,
                Some("danger_full_access"),
                Some(PermissionMode::DangerFullAccess),
            )
            .unwrap(),
            PermissionMode::DangerFullAccess
        );
        assert_eq!(
            effective_one_shot_permission_mode(None, false, Some("plan"), None).unwrap(),
            PermissionMode::Plan
        );
        assert_eq!(
            effective_one_shot_permission_mode(
                Some("bypass"),
                false,
                Some("danger_full_access"),
                None,
            )
            .unwrap(),
            PermissionMode::Bypass
        );
    }
}

fn one_shot_completion_warning(sr: &StreamResult, exit_code: ExitCode) -> Option<String> {
    if let Some(error) = sr.session_persistence_error.as_deref() {
        Some(format!("Session persistence degraded: {error}"))
    } else if sr.local_continuation_omitted {
        Some("Local conversation content omitted by privacy policy; this turn cannot be recovered or automatically resumed locally.".into())
    } else if !sr.server_terminal_authoritative
        && exit_code != ExitCode::Success
        && astra_turn_core::evaluation::has_unresolved_tool_result_delivery_failure(
            &sr.tool_call_records,
        )
    {
        Some("A tool result could not be saved or delivered. Check what completed before continuing; do not repeat an action just to recover its output.".into())
    } else if exit_code == ExitCode::Partial {
        if let Some(message) = sr
            .interruption
            .as_ref()
            .and_then(|interruption| interruption.get("user_message"))
            .and_then(serde_json::Value::as_str)
            .filter(|message| !message.trim().is_empty())
        {
            return Some(message.to_string());
        }
        Some(match sr.interruption_kind.as_deref() {
            Some(kind) => format!(
                "Turn finished partially ({kind}). Inspect partial output before continuing."
            ),
            None => {
                "Turn finished partially. Inspect partial output before continuing.".to_string()
            }
        })
    } else {
        None
    }
}

fn print_one_shot_completion_warning(sr: &StreamResult, exit_code: ExitCode, json_output: bool) {
    if let Some(message) = one_shot_completion_warning(sr, exit_code)
        && !json_output
    {
        eprintln!("  {}", message.yellow());
    }
}

fn write_headless_stdout(bytes: &[u8]) -> Result<(), String> {
    crate::cli::stream::output_sink::write_stdout(bytes)
        .map(|_| ())
        .map_err(|error| format!("failed to write command output: {error}"))
}

fn write_headless_stdout_line(text: &str) -> Result<(), String> {
    crate::cli::stream::output_sink::write_stdout_line(text)
        .map(|_| ())
        .map_err(|error| format!("failed to write command output: {error}"))
}

fn execute_repl_bridge_command<'a>(
    slash_cmd: &'a str,
    arg: &'a str,
    profile: Option<&'a str>,
    global_model: Option<&'a str>,
    api: &'a astra_thin_client::ThinClient,
    cli_context: &'a crate::cli::cli_config::cli_context::CliContext,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<ExitCode, String>> + 'a>> {
    Box::pin(execute_repl_bridge_command_impl(
        slash_cmd,
        arg,
        profile,
        global_model,
        api,
        cli_context,
    ))
}

async fn execute_repl_bridge_command_impl(
    slash_cmd: &str,
    arg: &str,
    profile: Option<&str>,
    global_model: Option<&str>,
    api: &astra_thin_client::ThinClient,
    cli_context: &crate::cli::cli_config::cli_context::CliContext,
) -> Result<ExitCode, String> {
    try_silent_auth(api, profile).await;

    let mut state = initialize_session_state(profile, global_model, cli_context);
    // Local journal diagnostics do not consume tools or remote skill catalogs.
    if slash_cmd == "/debug" {
        handle_debug_command(arg, &state);
        return Ok(ExitCode::Success);
    }
    maybe_load_project_instructions(&mut state);

    let pipeline_modules = create_pipeline_modules(api, profile).await;
    state.unified_skill_registry = pipeline_modules.unified_skill_registry.clone();
    state.mcp_manager = pipeline_modules.mcp_manager.clone();

    let token = repl_bridge_access_token(slash_cmd, api, profile).await?;

    match slash_cmd {
        "/telemetry" => slash_telemetry::handle_telemetry_command(arg, &state),
        "/plan" => {
            crate::cli::slash::slash_plan::handle_plan_command(
                arg,
                api,
                profile,
                &mut state,
                token.as_deref(),
            )
            .await?
        }
        "/review" => handle_review_command(arg, api, &mut state, profile, token.as_deref()).await?,
        "/grep" => handle_grep_command(arg).await?,
        "/diff" => {
            let root = std::env::current_dir().unwrap_or_else(|_| std::path::PathBuf::from("."));
            diff_presenter::run_diff_command(&root, arg, cli_utils::terminal_width_usize());
        }
        "/allow" => {
            handle_permission_command(arg, &mut state);
        }
        "/bug" => handle_bug_command(arg, &state),
        "/agent" => {
            let ctx = slash_agent::AgentCommandContext {
                spawner: state.agent_spawner.clone(),
                session_id: state.session_id.clone(),
            };
            slash_agent::handle_agent_command(arg, &ctx).await;
        }
        _ => return Err(format!("unsupported bridged command: {slash_cmd}")),
    }

    Ok(ExitCode::Success)
}

#[cfg(test)]
mod permission_mode_display_tests {
    use super::PermissionMode;
    use crate::cli::permission_command::{
        handle_permission_command, permission_mode_display_label,
    };
    use crate::cli::session::session_state::SessionState;

    #[test]
    fn labels_match_tui_status_chips() {
        assert_eq!(permission_mode_display_label(PermissionMode::Prompt), "Ask");
        assert_eq!(permission_mode_display_label(PermissionMode::Auto), "Auto");
        assert_eq!(
            permission_mode_display_label(PermissionMode::Bypass),
            "Bypass"
        );
        assert_eq!(
            permission_mode_display_label(PermissionMode::AcceptEdits),
            "Edits"
        );
        assert_eq!(
            permission_mode_display_label(PermissionMode::Plan),
            "Read-only"
        );
        assert_eq!(permission_mode_display_label(PermissionMode::Deny), "Deny");
    }

    #[test]
    fn removed_permission_aliases_do_not_change_mode() {
        for alias in ["all", "default", "ask", "accept-edits", "plan"] {
            let mut state = SessionState::default();
            state.perm_manager.set_mode(PermissionMode::Deny);

            handle_permission_command(alias, &mut state);

            assert_eq!(
                state.perm_manager.mode(),
                PermissionMode::Deny,
                "removed alias must be rejected: {alias}"
            );
        }
    }
}

#[cfg(test)]
mod native_session_deadline_tests {
    use super::create_native_server_session_identity;
    use std::time::Duration;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[tokio::test]
    async fn session_status_observes_only_the_requested_owner() {
        use crate::cli::cli_config::cli_args::{Cli, Command, SessionCmd};
        use clap::Parser;
        use serde_json::json;
        use wiremock::matchers::header;
        let server = MockServer::start().await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        for (args, route, response, expected) in [
            (
                vec!["astra", "session", "status", "s1"],
                "/sessions/s1/cancel",
                json!({"session_id":"s1","status":"cancellation_requested","execution_settled":false,"execution_blocker":"active_run"}),
                "a run or child task has not stopped",
            ),
            (
                vec!["astra", "session", "status", "closed"],
                "/sessions/closed/cancel",
                json!({"session_id":"closed","status":"cancelled","execution_settled":true}),
                "is cancelled. Its previous work has finished.",
            ),
            (
                vec!["astra", "session", "status", "--run", "live"],
                "/chat/runs/live/cancel",
                json!({"run_id":"live","status":"running","execution_settled":false}),
                "Run live is running.",
            ),
            (
                vec!["astra", "session", "status", "--run", "r1"],
                "/chat/runs/r1/cancel",
                json!({"run_id":"r1","status":"completed","execution_settled":true}),
                "Run r1 has finished (completed).",
            ),
        ] {
            Mock::given(method("GET"))
                .and(path(route))
                .and(header("authorization", "Bearer test-token"))
                .respond_with(ResponseTemplate::new(200).set_body_json(response))
                .expect(1)
                .mount(&server)
                .await;
            let Some(Command::Session(SessionCmd::Status { id, run })) =
                Cli::try_parse_from(args).unwrap().command
            else {
                panic!("expected execution status")
            };
            let output = super::session_execution_status(&api, "test-token", None, &id, run)
                .await
                .unwrap();
            assert!(output.contains(expected), "{output}");
        }
        let recovery = |run, session| {
            ResponseTemplate::new(409).set_body_json(json!({
                "error_code": "cancellation_recovery_required",
                "detail": "The execution owner expired.",
                "metadata": { "run_id": run, "session_id": session }
            }))
        };
        for (id, run, route, response, expected) in [
            (
                "recover",
                true,
                "/chat/runs/recover/cancel",
                recovery("recover", "-a b"),
                &[
                    "The execution owner expired.",
                    "session cancel -- '-a b'",
                    "--resume='-a b'",
                ][..],
            ),
            (
                "s2",
                false,
                "/sessions/s2/cancel",
                recovery("r2", "s2"),
                &[
                    "The execution owner expired.",
                    "session cancel s2",
                    "--resume s2",
                ],
            ),
            (
                "mismatch",
                true,
                "/chat/runs/mismatch/cancel",
                recovery("other", "unrelated"),
                &["The execution owner expired.", "session list"],
            ),
            (
                "foreign",
                true,
                "/chat/runs/foreign/cancel",
                ResponseTemplate::new(200)
                    .set_body_json(json!({"run_id":"other","execution_settled":true})),
                &["did not confirm the requested run_id"],
            ),
        ] {
            Mock::given(method("GET"))
                .and(path(route))
                .respond_with(response)
                .expect(1)
                .mount(&server)
                .await;
            let message = super::session_execution_status(&api, "test-token", None, id, run)
                .await
                .unwrap_err();
            assert!(
                expected.iter().all(|part| message.contains(part)),
                "{message}"
            );
            assert!(!message.contains("session cancel unrelated"), "{message}");
        }
        assert_eq!(server.received_requests().await.unwrap().len(), 8);
    }

    #[tokio::test]
    async fn native_session_creation_observes_the_request_wall_deadline() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/sessions"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_delay(Duration::from_millis(250))
                    .set_body_json(serde_json::json!({"session_id": "new-session"})),
            )
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_millis(80);

        let error = create_native_server_session_identity(&api, "test-token", Some(deadline))
            .await
            .expect_err("session creation must not outlive the request deadline");

        assert!(error.contains("request wall deadline expired"), "{error}");
    }
}

#[cfg(test)]
mod token_refresh_error_tests {
    use super::{
        execute_cli_command, repl_bridge_access_token, repl_bridge_command_requires_access_token,
    };
    use crate::cli::cli_config::cli_args::Cli;
    use crate::cli::cli_config::cli_context::CliContext;
    use clap::Parser;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    struct EnvVarGuard {
        key: &'static str,
        previous: Option<String>,
    }

    impl EnvVarGuard {
        fn set(key: &'static str, value: &str) -> Self {
            let previous = std::env::var(key).ok();
            // SAFETY: callers use `#[serial]` to isolate process env mutation.
            unsafe { std::env::set_var(key, value) };
            Self { key, previous }
        }

        fn remove(key: &'static str) -> Self {
            let previous = std::env::var(key).ok();
            // SAFETY: callers use `#[serial]` to isolate process env mutation.
            unsafe { std::env::remove_var(key) };
            Self { key, previous }
        }
    }

    impl Drop for EnvVarGuard {
        fn drop(&mut self) {
            match &self.previous {
                Some(value) => {
                    // SAFETY: callers use `#[serial]` to isolate process env mutation.
                    unsafe { std::env::set_var(self.key, value) };
                }
                None => {
                    // SAFETY: callers use `#[serial]` to isolate process env mutation.
                    unsafe { std::env::remove_var(self.key) };
                }
            }
        }
    }

    #[test]
    fn repl_bridge_auth_policy_matches_command_capabilities() {
        for command in ["/plan", "/review", "/grep"] {
            assert!(
                repl_bridge_command_requires_access_token(command),
                "{command} needs cloud auth or delegation wiring and must fail fast"
            );
        }
        for command in ["/diff", "/allow", "/debug", "/bug", "/agent", "/telemetry"] {
            assert!(
                !repl_bridge_command_requires_access_token(command),
                "{command} must remain available without cloud auth"
            );
        }
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn repl_bridge_auth_policy_fails_fast_only_for_cloud_commands() {
        let _env = EnvVarGuard::remove("ASTRA_ACCESS_TOKEN");

        let api = astra_thin_client::ThinClient::new("http://127.0.0.1:9", None).unwrap();
        let missing_profile = Some("__missing_repl_bridge_auth_test_profile__");

        let err = repl_bridge_access_token("/review", &api, missing_profile)
            .await
            .unwrap_err();
        assert!(
            err.contains("Unable to obtain a valid access token") && err.contains("astra login"),
            "cloud-backed slash commands should fail before running half-wired: {err}"
        );

        let local_token = repl_bridge_access_token("/diff", &api, missing_profile)
            .await
            .expect("local slash command auth lookup should be best-effort");
        assert_eq!(local_token, None);
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn headless_chat_accepts_gateway_token_without_a_local_profile() {
        let _env = EnvVarGuard::set("ASTRA_ACCESS_TOKEN", "gateway-token");
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/models"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "items": [],
                "next_cursor": null,
                "limit": 50,
                "total": 0,
                "catalog_revision": "sha256:test"
            })))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/sessions"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "session_id": "gateway-token-session"
            })))
            .mount(&server)
            .await;
        // Headless chat performs the same explicit Edge admission as the TUI
        // when the registry is enabled. Keep this test focused on gateway
        // auth/model selection by providing that protocol boundary too.
        Mock::given(method("POST"))
            .and(path("/agents/edge"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "ok": true
            })))
            .mount(&server)
            .await;

        let parsed = Cli::try_parse_from([
            "astra",
            "chat",
            "--no-resume",
            "--model",
            "missing-model",
            "--message",
            "hello",
        ])
        .expect("headless chat arguments");
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).expect("client");
        let error = execute_cli_command(
            parsed.command,
            Some("__missing_gateway_profile__".to_string()),
            None,
            false,
            None,
            &api,
            true,
            &CliContext::default(),
        )
        .await
        .expect_err("the deliberately missing model should stop the request");

        assert!(
            error.contains("failed to resolve selected model 'missing-model'"),
            "gateway auth must advance past local-profile admission: {error}"
        );
        assert!(!error.contains("no profile"), "{error}");
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn execution_capture_keeps_one_owner_and_rejects_partial_or_foreign_sources() {
        const CHILD: &str = "ASTRA_EXECUTION_CAPTURE_CONTRACT_TEST";
        if std::env::var_os(CHILD).is_none() {
            let result = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "cli::command_router::token_refresh_error_tests::execution_capture_keeps_one_owner_and_rejects_partial_or_foreign_sources", "--nocapture"])
                .env(CHILD, "1").output().unwrap();
            assert!(
                result.status.success(),
                "{}\n{}",
                String::from_utf8_lossy(&result.stdout),
                String::from_utf8_lossy(&result.stderr)
            );
            return;
        }
        use crate::cli::cli_config::cli_utils;
        use wiremock::matchers::{header, query_param};

        let _creds = crate::tests::isolate_credentials();
        let _token = EnvVarGuard::remove("ASTRA_ACCESS_TOKEN");
        let mut credentials = astra_credentials::CredentialsFile::default();
        credentials.profiles.insert(
            "default".into(),
            astra_credentials::Profile {
                account_id: Some("owner".into()),
                access_token: Some("inspection-token".into()),
                ..Default::default()
            },
        );
        cli_utils::save_credentials(&credentials).unwrap();
        let _identity =
            cli_utils::install_cli_profile_identity_for_test("default", Some("owner")).unwrap();
        let mut valid_sources = None;
        for (
            tree_session,
            reflect_session,
            reflect_schema,
            reflect_status,
            transcript_fault,
            valid,
        ) in [
            ("session", "session", 2, 200, None, true),
            ("foreign", "session", 2, 200, None, false),
            ("session", "foreign", 2, 200, None, false),
            ("session", "session", 1, 200, None, false),
            ("session", "session", 2, 503, None, false),
            ("session", "session", 2, 200, Some("foreign"), false),
            ("session", "session", 2, 200, Some("cursor"), false),
        ] {
            let server = MockServer::start().await;
            let tree = serde_json::json!({
                "schema_version": astra_server_types::SESSION_RUN_TREE_SCHEMA_VERSION,
                "session_id": tree_session, "snapshot_revision": "revision",
                "observed_at": "2026-10-07T00:00:00Z", "node_limit": 200,
                "truncated": false, "runs": [],
            });
            let reflection = serde_json::json!({
                "schema_version": reflect_schema, "tool": "reflect",
                "session_id": reflect_session, "analysis_view": "execution_trace",
                "topic": "execution", "facet": "trace", "depth": "forensic",
                "horizon": "session", "source_policy": "local_first", "include_context": false,
                "data_coverage": {"source": "server", "events": 0, "decisions": 0},
                "model_requests": astra_services::reflect::ModelRequestCapture::default(),
            });
            if valid {
                valid_sources = Some((tree.clone(), reflection.clone()));
            }
            for (route, status, body) in [
                ("/sessions/session/runs", 200, tree),
                ("/chat/session/session/reflect", reflect_status, reflection),
            ] {
                Mock::given(method("GET"))
                    .and(path(route))
                    .and(header("authorization", "Bearer inspection-token"))
                    .and(query_param(
                        if route.ends_with("/runs") {
                            "limit"
                        } else {
                            "depth"
                        },
                        if route.ends_with("/runs") {
                            "200"
                        } else {
                            "forensic"
                        },
                    ))
                    .respond_with(ResponseTemplate::new(status).set_body_json(body))
                    .expect(1)
                    .mount(&server)
                    .await;
            }
            if valid || transcript_fault.is_some() {
                for (before, seq, has_more) in [(None, 2, true), (Some("2"), 1, false)] {
                    let mut mock = Mock::given(method("GET"))
                        .and(path("/sessions/session/transcript"))
                        .and(header("authorization", "Bearer inspection-token"))
                        .and(query_param("limit", "200"));
                    if let Some(before) = before {
                        mock = mock.and(query_param("before_seq", before));
                    } else {
                        mock = mock.and(wiremock::matchers::query_param_is_missing("before_seq"));
                    }
                    mock.respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                        "session_id":if transcript_fault == Some("foreign") { "foreign" } else { "session" },
                        "has_more":has_more,
                        "next_before_seq":if transcript_fault == Some("cursor") { seq + 1 } else { seq },
                        "items":[{"session_id":"session", "item_seq":seq, "run_id":"root",
                            "role":"user", "content":"test", "created_at":"2026-10-07T00:00:00Z"}],
                    }))).expect(1).mount(&server).await;
                    if transcript_fault.is_some() {
                        break;
                    }
                }
            }
            let api =
                astra_thin_client::ThinClient::new(&server.uri(), Some("wrong-default".into()))
                    .unwrap();
            let result = super::capture_session_execution(
                &api,
                Some("default"),
                "session",
                valid || transcript_fault.is_some(),
                false,
            )
            .await;
            assert_eq!(result.is_ok(), valid, "{result:?}");
            if let Ok(capture) = result {
                assert_eq!(capture["owner"]["account_id"], "owner");
                assert_eq!(capture["owner"]["profile_name"], "default");
                assert_eq!(capture["transcript"]["has_more"], false);
                assert_eq!(capture["transcript"]["items"][0]["item_seq"], 1);
                assert_eq!(capture["transcript"]["items"][1]["item_seq"], 2);
                assert_eq!(capture["owner"]["api_origin"], api.api_origin());
                assert_eq!(capture["run_tree"]["session_id"], "session");
                assert!(
                    capture["run_tree_note"]
                        .as_str()
                        .unwrap()
                        .contains("may lag")
                );
                assert_eq!(capture["reflection"]["schema_version"], 2);
            }
            server.verify().await;
        }
        let (tree, reflection) = valid_sources.unwrap();
        for (projection_session, projection_run, truncated, valid) in [
            ("session", "root", false, true),
            ("foreign", "root", false, false),
            ("session", "foreign", false, false),
            ("session", "root", true, false),
        ] {
            let server = MockServer::start().await;
            let mut event_tree = tree.clone();
            event_tree["truncated"] = truncated.into();
            event_tree["runs"] = serde_json::json!([{
                "run_id":"root", "root_run_id":"root", "depth":0,
                "status":"completed", "run_event_high_watermark":7,
                "total_tool_calls":0, "runtime":{}, "available_actions":[],
                "created_at":"2026-10-07T00:00:00Z", "updated_at":"2026-10-07T00:00:00Z",
            }]);
            for (route, body, expected) in [
                ("/sessions/session/runs", event_tree, 1),
                ("/chat/session/session/reflect", reflection.clone(), 1),
                (
                    "/chat/runs/root/projection",
                    serde_json::json!({
                        "run_id":projection_run, "session_id":projection_session,
                        "run_event_high_watermark":7,
                        "recent_events":[{"index":7,"type":"run_finished"}],
                    }),
                    u64::from(!truncated),
                ),
            ] {
                Mock::given(method("GET"))
                    .and(path(route))
                    .and(header("authorization", "Bearer inspection-token"))
                    .respond_with(ResponseTemplate::new(200).set_body_json(body))
                    .expect(expected)
                    .mount(&server)
                    .await;
            }
            let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
            let result =
                super::capture_session_execution(&api, Some("default"), "session", false, true)
                    .await;
            assert_eq!(result.is_ok(), valid, "{result:?}");
            if let Ok(capture) = result {
                assert_eq!(capture["run_projections"][0]["run_event_high_watermark"], 7);
                assert_eq!(
                    capture["run_projections"][0]["recent_events"][0]["index"],
                    7
                );
                assert!(capture.get("transcript").is_none());
                let requests = server.received_requests().await.unwrap();
                assert!(
                    requests
                        .iter()
                        .any(|request| request.url.query() == Some("recent_limit=500"))
                );
            }
            server.verify().await;
        }
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/sessions/session/runs"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(&tree)
                    .set_delay(std::time::Duration::from_millis(100)),
            )
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/chat/session/session/reflect"))
            .respond_with(ResponseTemplate::new(200).set_body_json(&reflection))
            .expect(0)
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let replace = async {
            tokio::time::timeout(std::time::Duration::from_secs(2), async {
                while server.received_requests().await.unwrap().is_empty() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            cli_utils::install_cli_profile_identity_for_test("other", Some("other-owner")).unwrap()
        };
        let (result, replacement) = tokio::join!(
            super::capture_session_execution(&api, Some("default"), "session", false, false),
            replace
        );
        assert!(result.unwrap_err().contains("between reads"));
        server.verify().await;
        drop(replacement);

        // A native binding replaces even a valid but unrelated ambient provider.
        let server = MockServer::start().await;
        let root = tempfile::tempdir().unwrap();
        let store =
            astra_credentials::native::NativeStore::with_directory(root.path().join("native"));
        let mut session = crate::cli::native_auth::test_session();
        session.environment.astra_url = server.uri();
        let (mut session, _) = store.publish(session.clone()).unwrap();
        let binding = crate::cli::native_auth::binding_for_test(store, session.clone());
        let _active = crate::cli::native_auth::install_active_for_test(binding.clone());
        let _native_identity = cli_utils::install_cli_profile_identity_for_test(
            &binding.profile_name(),
            Some("astra-a"),
        )
        .unwrap();
        let other_store =
            astra_credentials::native::NativeStore::with_directory(root.path().join("other"));
        session.access_token = "wrong-provider".into();
        let (session, _) = other_store.publish(session).unwrap();
        let other = crate::cli::native_auth::binding_for_test(other_store, session);
        let api = astra_thin_client::ThinClient::new(&server.uri(), None)
            .unwrap()
            .with_bearer_provider(other);
        for (route, body) in [
            ("/sessions/session/runs", tree),
            ("/chat/session/session/reflect", reflection),
        ] {
            Mock::given(method("GET"))
                .and(path(route))
                .and(header("authorization", "Bearer test-access-a"))
                .respond_with(ResponseTemplate::new(200).set_body_json(body))
                .expect(1)
                .mount(&server)
                .await;
        }
        let capture = super::capture_session_execution(
            &api,
            Some(&binding.profile_name()),
            "session",
            false,
            false,
        )
        .await
        .unwrap();
        assert_eq!(capture["owner"]["account_id"], "astra-a");
        server.verify().await;
        assert!(
            Cli::try_parse_from(["astra", "session", "show", "session", "--execution"]).is_ok()
        );
        assert!(
            Cli::try_parse_from([
                "astra",
                "session",
                "show",
                "session",
                "--execution",
                "--run-events",
            ])
            .is_ok()
        );
        assert!(
            Cli::try_parse_from(["astra", "session", "show", "session", "--run-events",]).is_err()
        );
        for mutation in ["close", "cancel", "delete"] {
            assert!(
                Cli::try_parse_from(["astra", "session", mutation, "session", "--execution"])
                    .is_err()
            );
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn execute_cli_command<'a>(
    command: Option<Command>,
    profile: Option<String>,
    global_model: Option<String>,
    auto_approve: bool,
    system_prompt: Option<crate::cli::project_instructions::ResolvedPrompt>,
    api: &'a astra_thin_client::ThinClient,
    no_instructions: bool,
    cli_context: &'a crate::cli::cli_config::cli_context::CliContext,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<ExitCode, String>> + 'a>> {
    // Erase the large command-dispatch future at the API boundary. Keeping this
    // wrapper as `async fn` embeds both `Command` and the boxed implementation
    // in every caller's state machine, which can overflow the normal Tokio test
    // thread stack even for small branches such as `health`.
    Box::pin(execute_cli_command_impl(
        command,
        profile,
        global_model,
        auto_approve,
        system_prompt,
        api,
        no_instructions,
        cli_context,
    ))
}

async fn find_personal_model_id(
    api: &astra_thin_client::ThinClient,
    token: &str,
    name: &str,
) -> Result<Option<String>, String> {
    let body = api
        .get_bearer_path_query_text(token, paths::ME_MODELS, &[])
        .await
        .map_err(map_thin_err)?;
    let value: serde_json::Value = serde_json::from_str(&body)
        .map_err(|error| format!("Invalid /me/models response: {error}"))?;
    let items = value
        .get("items")
        .and_then(serde_json::Value::as_array)
        .ok_or_else(|| "Invalid /me/models response: items is missing".to_string())?;
    Ok(items.iter().find_map(|item| {
        (item.get("name").and_then(serde_json::Value::as_str) == Some(name))
            .then(|| item.get("model_id").and_then(serde_json::Value::as_str))
            .flatten()
            .map(str::to_string)
    }))
}

fn personal_model_id_prompt() -> inquire::Text<'static, 'static> {
    inquire::Text::new("Model ID from your provider:")
        .with_help_message("Copy the exact model ID from your provider's API documentation; this is sent to the provider.")
}

fn personal_model_alias_prompt(model: &str) -> inquire::Text<'_, '_> {
    inquire::Text::new("Configuration alias in Astra:")
        .with_default(model)
        .with_help_message("Press Enter to use the model ID, or choose a unique alias (e.g. work-model). Use this alias with astra chat --model <alias>.")
}

#[cfg(test)]
mod personal_model_prompt_tests {
    use super::*;

    #[test]
    fn provider_id_has_explanation_but_no_guessed_default() {
        let prompt = personal_model_id_prompt();
        assert_eq!(prompt.message, "Model ID from your provider:");
        assert_eq!(prompt.default, None);
        assert!(
            prompt
                .help_message
                .unwrap()
                .contains("sent to the provider")
        );
    }

    #[test]
    fn alias_defaults_to_exact_provider_model_id() {
        for model in ["deepseek-v4-flash", "vendor/model-1", "kimi-k2.6"] {
            let prompt = personal_model_alias_prompt(model);
            assert_eq!(prompt.message, "Configuration alias in Astra:");
            assert_eq!(prompt.default, Some(model));
            assert!(
                prompt
                    .help_message
                    .unwrap()
                    .contains("astra chat --model <alias>")
            );
        }
    }
}

fn read_model_api_key_from_stdin() -> Result<String, String> {
    let mut api_key = String::new();
    std::io::stdin()
        .read_to_string(&mut api_key)
        .map_err(|error| format!("Failed to read model API key from stdin: {error}"))?;
    let api_key = api_key.trim().to_string();
    if api_key.is_empty() {
        return Err("Model API key from stdin cannot be empty".to_string());
    }
    Ok(api_key)
}

#[allow(clippy::too_many_arguments)]
async fn execute_cli_command_impl(
    command: Option<Command>,
    profile: Option<String>,
    global_model: Option<String>,
    auto_approve: bool,
    system_prompt: Option<crate::cli::project_instructions::ResolvedPrompt>,
    api: &astra_thin_client::ThinClient,
    no_instructions: bool,
    cli_context: &crate::cli::cli_config::cli_context::CliContext,
) -> Result<ExitCode, String> {
    #[cfg(not(unix))]
    if crate::cli::native_auth::active().is_some()
        && matches!(
            &command,
            Some(Command::Model(
                ModelCmd::Connect(_) | ModelCmd::Connections | ModelCmd::Disconnect { .. }
            ))
        )
    {
        return Err("Device ChatGPT requires Linux or macOS. Organizational models remain available; device operations cannot use Server credentials.".into());
    }
    // Normalize local Work into a fresh one-shot request before resolving
    // history. The new identity is created under the same lease as Chat.
    let (command, local_work) = match command {
        Some(Command::Work(crate::cli::cli_config::cli_args::WorkSubcommand::Start(args)))
            if args.workspace.is_some() =>
        {
            let options = crate::cli::work_command::resolve_local_work_start(&args)?;
            std::env::set_current_dir(&options.workspace).map_err(|error| {
                format!(
                    "Unable to enter Work workspace {}: {error}",
                    options.workspace.display()
                )
            })?;
            let mut chat =
                crate::cli::cli_config::cli_args::ChatArgs::one_shot_message(options.goal);
            chat.no_resume = true;
            chat.permission_mode = Some(options.permission_mode);
            (Some(Command::Chat(chat)), true)
        }
        other => (other, false),
    };
    match command {
        // No subcommand → interactive TUI (Codex-style default)
        None | Some(Command::Interactive) => {
            let mut interactive_context = cli_context.clone();
            let resume_session_id = interactive_context.session_id.take();
            run_interactive_chat(
                api,
                profile.as_deref(),
                global_model.as_deref(),
                None,
                resume_session_id.as_deref(),
                no_instructions,
                &interactive_context,
            )
            .await?;
            Ok(ExitCode::Success)
        }

        Some(Command::Serve(args)) => {
            match args.mode {
                None => {
                    start_http_server(&args.host, args.port).await?;
                }
                Some(crate::cli::cli_config::cli_args::ServeMode::Http(http_args)) => {
                    start_http_server(&http_args.host, http_args.port).await?;
                }
                Some(crate::cli::cli_config::cli_args::ServeMode::Stdio { .. }) => {
                    return Err("stdio must launch before workspace setup".into());
                }
            }
            Ok(ExitCode::Success)
        }

        Some(Command::Admin(args)) => {
            let inherited_api_url = api.api_origin();
            crate::admin_cli::run(args, Some(&inherited_api_url), profile.as_deref()).await?;
            Ok(ExitCode::Success)
        }

        // Inline message: astra "what is the answer to life?"
        Some(Command::Message(words)) => {
            let system_prompt = crate::cli::project_instructions::workspace_prompt(
                system_prompt,
                no_instructions,
                None,
            );
            let raw_message = words.join(" ");
            let message = apply_system_prompt(&raw_message, system_prompt.as_deref());
            let token = fresh_access_token_or_error(api, profile.as_deref()).await?;
            register_one_shot_edge(api, &token, None).await?;
            let session_routing = resolve_one_shot_session_identity(
                api,
                profile.as_deref(),
                cli_context.session_id.clone(),
                true,
            )
            .await?;
            let (mut session_routing, request_session_execution_lease) =
                admit_one_shot_session(session_routing, api, profile.as_deref()).await?;
            let session_id = session_routing.server_session_id.clone();
            let resolved_model = resolve_one_shot_model(
                api,
                &token,
                global_model.as_deref().filter(|_| {
                    matches!(
                        cli_context.requested_model_policy,
                        Some(astra_turn_types::RequestedModelPolicy::Fixed { .. })
                    )
                }),
                session_routing.restored_model(),
                global_model.as_deref(),
            )
            .await?;
            let effective_model = resolved_model.model;
            let effective_permission_mode = effective_one_shot_permission_mode(
                None,
                auto_approve,
                session_routing.restored_permission_mode(),
                cli_context.permission_mode,
            )?;
            let (mut continuation_messages, deferred_tool_activations) =
                session_routing.continuation_turn_inputs()?;
            let _pipeline = create_pipeline_modules(api, profile.as_deref()).await;
            let mut pm = PermissionManager::with_load_policy(
                effective_permission_mode,
                &std::env::current_dir().unwrap_or_default(),
                &crate::cli::permission_manager::PermissionLoadPolicy::HeadlessSafe,
            );
            pm.set_danger_full_access_opt_in(cli_context.danger_full_access());

            let auth_owner = crate::cli::session::session_runtime::capture_admitted_auth_owner(
                api,
                profile.as_deref(),
                &token,
            )
            .await;

            let chat_ctx = crate::cli::chat_stream::BasicCliChatContext {
                mcp_manager: Some(_pipeline.mcp_manager.clone()),
                api,
                auth_owner,
                message: &message,
                model: effective_model.as_deref(),
                offering_id: resolved_model.offering_id.as_deref(),
                preflight_context_window: resolved_model.context_window,
                provider: None,
                explain: ExplainMode::Off,
                runtime_config: std::sync::Arc::new(astra_config::RuntimeConfig::load()),
                render_md: std::io::stdout().is_terminal(),
                verbose_mode: true,
                render_policy: crate::cli::stream::stream_render::RenderPolicy::Stream,
                cli_context: Some(cli_context),
                unified_skill_registry: astra_runtime::skills::default_unified_registry(),
                agent_spawner: None,
                root_agent_id: None,
                background_tasks: None,
                bg_task_list_cache: None,
                foreground_wait_control: None,
                stream_event_tx: None,
                stream_json_emitter: None,
                #[cfg(feature = "harness")]
                harness_sink: Some(astra_harness::InMemorySnapshotSink::arc()),

                #[cfg(feature = "harness")]
                benchmark_profile: None,
            };
            let turn_options = crate::cli::turn::turn_facade::BasicCliTurnOptions {
                pre_loaded_messages: continuation_messages.take(),
                deferred_tool_activations,
                turn_index: Some(session_routing.next_server_turn_index()),
                request_session_execution_lease: Some(request_session_execution_lease.clone()),
                ..Default::default()
            };
            let turn_start = std::time::Instant::now();
            let mut sr = match crate::cli::turn::execute_basic_cli_turn(
                &chat_ctx,
                &token,
                session_id.as_deref(),
                &mut pm,
                turn_options.clone(),
            )
            .await
            {
                Ok(sr) => sr,
                Err(e) if crate::cli::turn::turn_facade::is_settled_stdout_closure(&e) => {
                    return Ok(ExitCode::Success);
                }
                Err(e)
                    if crate::cli::turn::turn_auth_retry::should_retry_after_auth_refresh(&e) =>
                {
                    let Some(owner) = chat_ctx.auth_owner.as_ref() else {
                        return Err(e.error);
                    };
                    if !owner.is_current() {
                        return Err(e.error);
                    }
                    let Some(new_token) = session_runtime::owner_access_token(
                        &api.clone().without_bearer_provider(),
                        owner,
                        Some(&token),
                    )
                    .await
                    else {
                        return Err(e.error);
                    };
                    if !owner.is_current() {
                        return Err(e.error);
                    }
                    eprintln!(
                        "  {} Token refreshed, retrying…",
                        crate::cli::theme::icon_ok()
                    );
                    match crate::cli::turn::execute_basic_cli_turn(
                        &chat_ctx,
                        &new_token,
                        session_id.as_deref(),
                        &mut pm,
                        turn_options.clone(),
                    )
                    .await
                    {
                        Ok(sr) => sr,
                        Err(failure)
                            if crate::cli::turn::turn_facade::is_settled_stdout_closure(
                                &failure,
                            ) =>
                        {
                            return Ok(ExitCode::Success);
                        }
                        Err(failure) => return Err(failure.error),
                    }
                }
                Err(e) => return Err(e.error),
            };
            let exit_code = finalize_one_shot_stream_result_with_request_lease(
                profile.as_deref(),
                effective_model.as_deref(),
                &message,
                &mut sr,
                turn_start,
                request_session_execution_lease.as_ref(),
            );
            print_one_shot_completion_warning(&sr, exit_code, false);
            Ok(exit_code)
        }

        Some(Command::Register(args)) => {
            eprintln!(
                "\n{}",
                "  ── Register a new account ─────────────────────"
                    .magenta()
                    .bold()
            );
            let username = prompt_or("Username", args.username)?;
            let email = prompt_or("Email   ", args.email)?;
            let password = prompt_password_masked("Password", args.password)?;
            do_register(api, profile.as_deref(), &username, &email, &password).await?;
            eprintln!(
                "{}",
                "  ✓  Registered and logged in. Run `astra` to start chatting.".green()
            );
            Ok(ExitCode::Success)
        }

        Some(Command::Login(args)) => {
            eprintln!(
                "\n{}",
                "  ── Login ───────────────────────────────────────"
                    .magenta()
                    .bold()
            );
            if args.device_code {
                if profile.is_some() {
                    return Err(
                        "Device code sign-in requires MOI UC login without --profile".into(),
                    );
                }
                let method = crate::cli::auth_flow::discover_login_method(api, None).await?;
                let crate::cli::auth_flow::LoginMethod::Uc(discovery) = method else {
                    return Err("This server does not support MOI device code sign-in".into());
                };
                crate::cli::auth_flow::uc::login_device_code(api, discovery).await?;
            } else if args.username.is_some() || args.password.is_some() {
                let username = prompt_or("Username", args.username)?;
                let password = prompt_password_masked("Password", args.password)?;
                do_login(api, profile.as_deref(), &username, &password).await?;
            } else if args.manual {
                let connection_key = prompt_password_masked("Memoria connection key", None)?;
                do_memoria_login_with_key(api, profile.as_deref(), &connection_key).await?;
            } else {
                let method =
                    crate::cli::auth_flow::discover_login_method(api, profile.as_deref()).await?;
                if matches!(method, crate::cli::auth_flow::LoginMethod::Password) {
                    let username = prompt_or("Username", None)?;
                    let password = prompt_password_masked("Password", None)?;
                    do_login(api, profile.as_deref(), &username, &password).await?;
                } else if let Some(warning) = crate::cli::auth_flow::browser_login(
                    api,
                    profile.as_deref(),
                    method,
                    crate::cli::auth_flow::terminal_login_observer(),
                    true,
                )
                .await?
                {
                    eprintln!("{warning}");
                }
            }
            eprintln!(
                "{}",
                "  ✓  Logged in. Run `astra` to start chatting.".green()
            );
            Ok(ExitCode::Success)
        }

        Some(Command::Whoami) => {
            let (_, _, _, token) = get_profile_and_token(profile.as_deref())?;
            let body = api.get_auth_me_text(&token).await.map_err(map_thin_err)?;
            print_json_or_raw(&body);
            Ok(ExitCode::Success)
        }

        Some(Command::Auth(command)) => {
            crate::cli::native_auth::command(&command).await?;
            Ok(ExitCode::Success)
        }

        Some(Command::Refresh) => {
            if let Some(binding) = crate::cli::native_auth::active() {
                binding.access_token().await?;
                stdout_println!("MOI credential is ready");
                return Ok(ExitCode::Success);
            }
            let creds = load_credentials();
            let name = profile_name(profile.as_deref(), &creds);
            let saved_profile = creds
                .profiles
                .get(&name)
                .cloned()
                .ok_or_else(|| format!("no profile '{name}'"))?;
            if saved_profile
                .account_id
                .as_deref()
                .is_none_or(|id| id.trim().is_empty())
            {
                return Err("refresh requires a server-issued account_id; log in again".into());
            }
            session_runtime::try_refresh_token(api, &name, &saved_profile, None)
                .await
                .map_err(|error| format!("refresh failed: {error:?}"))?;
            stdout_println!("  {} {}", theme::icon_ok(), "Token refreshed".green());
            Ok(ExitCode::Success)
        }

        Some(Command::Logout) => {
            if crate::cli::native_auth::active().is_some() {
                crate::cli::native_auth::logout().await?;
                crate::cli::cloud_sync::clear_sync_cloud_access();
                stdout_println!("Logged out of MOI");
                return Ok(ExitCode::Success);
            }
            let creds = load_credentials();
            let name = profile_name(profile.as_deref(), &creds);
            let saved_profile = creds
                .profiles
                .get(&name)
                .cloned()
                .ok_or_else(|| format!("no profile '{name}'"))?;
            let refresh_token = saved_profile
                .refresh_token
                .ok_or_else(|| format!("profile '{name}' has no refresh token"))?;
            let body = api
                .post_auth_logout_json(&serde_json::json!({ "refresh_token": refresh_token }))
                .await
                .map_err(map_thin_err)?;
            clear_profile_auth(profile.as_deref())?;
            crate::cli::cloud_sync::clear_sync_cloud_access();
            print_json_or_raw(&body);
            Ok(ExitCode::Success)
        }

        Some(Command::Health) => {
            let body = api.get_health_text().await.map_err(map_thin_err)?;
            print_json_or_raw(&body);
            Ok(
                if crate::cli::surface::health_status_surface::api_health_body_is_healthy(&body) {
                    ExitCode::Success
                } else {
                    ExitCode::ApiError
                },
            )
        }

        Some(Command::Work(command)) => {
            let token = fresh_access_token_or_error(api, profile.as_deref()).await?;
            crate::cli::work_command::execute_work_command(command, &token, api).await
        }

        Some(Command::Memory(args)) => {
            try_silent_auth(api, profile.as_deref()).await;
            let token = fresh_access_token_or_error(api, profile.as_deref()).await?;
            crate::cli::slash::slash_memory::execute_memory_command(api, &token, args.command)
                .await?;
            Ok(ExitCode::Success)
        }

        Some(Command::Review(args)) => {
            execute_repl_bridge_command(
                "/review",
                &render_review_args(&args),
                profile.as_deref(),
                global_model.as_deref(),
                api,
                cli_context,
            )
            .await
        }

        Some(Command::Grep(args)) => {
            execute_repl_bridge_command(
                "/grep",
                &render_grep_args(&args),
                profile.as_deref(),
                global_model.as_deref(),
                api,
                cli_context,
            )
            .await
        }

        Some(Command::Diff(args)) => {
            execute_repl_bridge_command(
                "/diff",
                &render_diff_args(&args),
                profile.as_deref(),
                global_model.as_deref(),
                api,
                cli_context,
            )
            .await
        }

        Some(Command::Permissions(args)) => {
            execute_repl_bridge_command(
                "/allow",
                &render_permissions_args(&args),
                profile.as_deref(),
                global_model.as_deref(),
                api,
                cli_context,
            )
            .await
        }

        Some(Command::Debug(args)) => {
            execute_repl_bridge_command(
                "/debug",
                &render_debug_args(&args),
                profile.as_deref(),
                global_model.as_deref(),
                api,
                cli_context,
            )
            .await
        }

        Some(Command::Bug(args)) => {
            execute_repl_bridge_command(
                "/bug",
                &render_bug_args(&args),
                profile.as_deref(),
                global_model.as_deref(),
                api,
                cli_context,
            )
            .await
        }

        Some(Command::Agent(args)) => {
            execute_repl_bridge_command(
                "/agent",
                &render_agent_args(&args),
                profile.as_deref(),
                global_model.as_deref(),
                api,
                cli_context,
            )
            .await
        }

        Some(Command::Context(ctx_cmd)) => {
            // Forensic `/context dump` — reads a persisted journal
            // and writes a snapshot JSON file (or prints a
            // human-readable summary with `--summary`). No TUI,
            // no REPL — just enough to let users share a full
            // context state from a session that's already been
            // closed.
            match ctx_cmd {
                crate::cli::cli_config::cli_args::ContextCmd::Dump(args) => {
                    // Resolve session: explicit arg → prefix match;
                    // omitted → most recently touched session on disk.
                    let sid =
                        match crate::cli::context_dump::resolve_session_id(args.session.as_deref())
                        {
                            Ok(s) => s,
                            Err(e) => {
                                eprintln!("context dump: {e}");
                                return Ok(ExitCode::ApiError);
                            }
                        };
                    if args.summary {
                        match crate::cli::context_dump::print_summary(&sid) {
                            Ok(()) => Ok(ExitCode::Success),
                            Err(e) => {
                                eprintln!("context dump failed: {e}");
                                Ok(ExitCode::ApiError)
                            }
                        }
                    } else {
                        match crate::cli::context_dump::write_dump_from_journal(
                            &sid,
                            args.output.as_deref(),
                        ) {
                            Ok(p) => {
                                stdout_println!("Context snapshot written to {}", p.display());
                                Ok(ExitCode::Success)
                            }
                            Err(e) => {
                                eprintln!("context dump failed: {e}");
                                Ok(ExitCode::ApiError)
                            }
                        }
                    }
                }
            }
        }

        Some(Command::Chat(args)) => {
            // Poll before admission: Tokio installs the process signal handler on
            // first poll, and the pending future retains an interrupt during setup.
            let interrupt = one_shot_interrupt();
            tokio::pin!(interrupt);
            if let std::task::Poll::Ready(result) = futures_util::poll!(&mut interrupt) {
                result.map_err(|error| error.to_string())?;
                return interrupted_before_chat_admission(args.json, local_work);
            }
            let mut chat_context = cli_context.clone();
            if let Some(model) = args.model.as_deref() {
                chat_context.select_model(Some(model));
            }
            let cli_context = &chat_context;
            // Anchor before any token/session/model/spawner await so the
            // process-level deadline covers the complete one-shot lifecycle.
            let one_shot_terminal_deadline = args.max_wall_time_seconds.map(|seconds| {
                tokio::time::Instant::now() + std::time::Duration::from_secs(seconds)
            });
            let one_shot_execution_time_budget = one_shot_terminal_deadline.map(|deadline| {
                crate::cli::chat_stream::ExecutionTimeBudgetClock::new(
                    deadline,
                    WALL_DEADLINE_TERMINAL_RESERVE,
                    WALL_BUDGET_REQUEST_SAFETY_MARGIN,
                )
            });
            // Handle --no-color or non-terminal stderr: disable ANSI colors via NO_COLOR env.
            // crossterm checks NO_COLOR to suppress escape sequences globally.
            if args.no_color
                || (!std::io::IsTerminal::is_terminal(&std::io::stderr())
                    && std::env::var("NO_COLOR").is_err())
            {
                astra_core::session_env_overlay::set("NO_COLOR", "1");
                // `crossterm` reads the real process environment for ANSI suppression, not the
                // overlay. SAFETY: CLI `/chat` dispatch runs before concurrent tool work; setting
                // `NO_COLOR` here matches the prior single-threaded initialization pattern.
                unsafe {
                    std::env::set_var("NO_COLOR", "1");
                }
            }

            // Setup cannot admit a model run. Keep it interruptible as well,
            // including authentication/catalog waits before the stream exists.
            macro_rules! setup_await {
                ($future:expr) => {
                    setup_await!(
                        $future,
                        interrupted_before_chat_admission(args.json, local_work)
                    )
                };
                ($future:expr, $on_interrupt:expr) => {
                    tokio::select! {
                        biased;
                        signal = &mut interrupt => {
                            signal.map_err(|error| error.to_string())?;
                            return $on_interrupt;
                        }
                        result = $future => result,
                    }
                };
            }

            // Determine message source: --stdin, -m, or start REPL
            let message = if args.stdin {
                // An ordinary detached reader lets cancellation terminate this
                // process even while the pipe's writer stays open. Tokio stdin
                // and spawn_blocking would keep runtime shutdown waiting on the
                // uncancellable OS read after the signal branch returned.
                let (input_tx, input_rx) = tokio::sync::oneshot::channel();
                std::thread::Builder::new()
                    .name("astra-chat-stdin".to_string())
                    .spawn(move || {
                        let mut input = String::new();
                        let result = std::io::stdin().read_to_string(&mut input).map(|_| input);
                        let _ = input_tx.send(result);
                    })
                    .map_err(|error| format!("Could not start stdin reader: {error}"))?;
                let input = setup_await!(input_rx)
                    .map_err(|error| format!("Could not receive input from stdin: {error}"))?
                    .map_err(|error| format!("Could not read input from stdin: {error}"))?;
                let msg = input.trim().to_string();
                if msg.is_empty() {
                    return Err(
                        "message cannot be empty (stdin was empty or whitespace-only)".to_string(),
                    );
                }
                msg
            } else if let Some(m) = args.message {
                if m.trim().is_empty() {
                    return Err("message cannot be empty".to_string());
                }
                m
            } else {
                // No message → start interactive TUI with optional pre-set session/model
                let model = args.model.as_deref().or(global_model.as_deref());
                let mut interactive_context = cli_context.clone();
                let resume_session_id = args
                    .session_id
                    .clone()
                    .or_else(|| interactive_context.session_id.take());
                run_interactive_chat(
                    api,
                    profile.as_deref(),
                    model,
                    args.explain,
                    resume_session_id.as_deref(),
                    no_instructions,
                    &interactive_context,
                )
                .await?;
                return Ok(ExitCode::Success);
            };

            let append_system_prompt = crate::cli::project_instructions::workspace_prompt(
                system_prompt,
                no_instructions,
                args.append_system_prompt,
            );
            let token = if let Some(deadline) = one_shot_terminal_deadline {
                setup_await!(tokio::time::timeout_at(
                    deadline,
                    fresh_access_token_or_error(api, profile.as_deref()),
                ))
                .map_err(|_| "request wall deadline expired during authentication".to_string())??
            } else {
                setup_await!(fresh_access_token_or_error(api, profile.as_deref()))?
            };
            match setup_await!(register_one_shot_edge(
                api,
                &token,
                one_shot_terminal_deadline
            )) {
                Ok(()) => {}
                Err(OneShotEdgeFailure::Workspace(failure)) => {
                    return report_one_shot_hard_failure(*failure, args.json);
                }
                Err(failure) => return Err(failure.into()),
            }
            let explicit_session_id = args.session_id.clone();
            let session_routing_future = resolve_one_shot_session_identity(
                api,
                profile.as_deref(),
                match explicit_session_id {
                    Some(session_id) => Some(session_id),
                    None => cli_context.session_id.clone(),
                },
                !args.no_resume,
            );
            let session_routing = if let Some(deadline) = one_shot_terminal_deadline {
                setup_await!(tokio::time::timeout_at(deadline, session_routing_future)).map_err(
                    |_| "request wall deadline expired during session routing".to_string(),
                )??
            } else {
                setup_await!(session_routing_future)?
            };
            let restore = admit_one_shot_session(session_routing, api, profile.as_deref());
            let (mut session_routing, request_session_execution_lease) =
                if let Some(deadline) = one_shot_terminal_deadline {
                    setup_await!(tokio::time::timeout_at(deadline, restore)).map_err(|_| {
                        "request wall deadline expired while restoring admitted session".to_string()
                    })??
                } else {
                    setup_await!(restore)?
                };

            let effective_permission_mode = effective_one_shot_permission_mode(
                args.permission_mode.as_deref(),
                args.auto_approve || auto_approve,
                session_routing.restored_permission_mode(),
                cli_context.permission_mode,
            )?;
            let model_future = resolve_one_shot_model(
                api,
                &token,
                args.model.as_deref().or_else(|| {
                    global_model.as_deref().filter(|_| {
                        matches!(
                            cli_context.requested_model_policy,
                            Some(astra_turn_types::RequestedModelPolicy::Fixed { .. })
                        )
                    })
                }),
                session_routing.restored_model(),
                global_model.as_deref(),
            );
            let resolved_model = if let Some(deadline) = one_shot_terminal_deadline {
                setup_await!(tokio::time::timeout_at(deadline, model_future)).map_err(|_| {
                    "request wall deadline expired during model resolution".to_string()
                })??
            } else {
                setup_await!(model_future)?
            };
            let effective_model = resolved_model.model;
            // A bound Work is durable even when its first Chat cannot start.
            if local_work && resolved_model.offering_id.is_none() {
                return Err(astra_core::model_override::missing_model_selection_error().to_string());
            }
            let native_collaborators_requested =
                crate::cli::edge_lifecycle::native_delivery::native_collaborators_requested()?;
            let account_id = cli_utils::cli_account_id();
            if native_collaborators_requested && account_id.is_none() {
                return Err(
                    "selected native collaborators require an authenticated Session owner".into(),
                );
            }
            let fresh_session = local_work
                || (session_routing.server_session_id.is_none() && native_collaborators_requested);
            let mut bound_work = None;
            if fresh_session {
                let session_id = if local_work {
                    setup_await!(
                        crate::cli::work_command::create_work_session(api, &token, cli_context.session_name.as_deref()),
                        Err("Interrupted while creating the Session. Session creation is unconfirmed. No Work binding was requested. No Chat turn was sent.".into())
                    )?
                } else {
                    setup_await!(create_native_server_session_identity(
                        api,
                        &token,
                        one_shot_terminal_deadline
                    ))?
                };
                request_session_execution_lease
                    .bind(&session_id)
                    .map_err(|failure| {
                        if local_work {
                            format!("Session {session_id} was created, but Work was not bound and no Chat turn was sent. {}", failure.message)
                        } else {
                            failure.message
                        }
                    })?;
                if local_work {
                    use crate::cli::work_command::{bind_work_session, binding_error};
                    bound_work = Some(setup_await!(
                        bind_work_session(api, profile.as_deref(), &token, &session_id, &message),
                        Err(binding_error(
                            api,
                            profile.as_deref(),
                            &session_id,
                            "Interrupted during binding"
                        ))
                    )?);
                }
                session_routing.bind_fresh_server_session(session_id);
            }
            let session_id = session_routing.server_session_id.clone();
            let (mut continuation_messages, deferred_tool_activations) = if fresh_session {
                // A new identity has no history or ResumeBundle.
                (None, Vec::new())
            } else {
                session_routing.continuation_turn_inputs()?
            };
            let work_error = |cause: &str| {
                let work = bound_work.as_ref()?;
                Some(work.before_chat_error(api, profile.as_deref(), session_id.as_deref()?, cause))
            };
            let interrupted_during_setup = || {
                if let Some(error) = work_error("Interrupted during setup.") {
                    return Err(error);
                }
                interrupted_before_chat_admission(args.json, local_work)
            };
            let _pipeline = setup_await!(
                create_pipeline_modules(api, profile.as_deref()),
                interrupted_during_setup()
            );
            let mut pm = {
                let project_root = std::env::current_dir().unwrap_or_default();
                PermissionManager::with_load_policy(
                    effective_permission_mode,
                    &project_root,
                    &crate::cli::permission_manager::PermissionLoadPolicy::HeadlessSafe,
                )
            };
            pm.set_danger_full_access_opt_in(cli_context.danger_full_access());
            // One-shot chat owns shell tasks for this turn only. The same
            // registry is shared by every tool callback until shutdown.
            let mut background_tasks =
                crate::edge_tools::background_tasks::BackgroundTaskRegistry::new(
                    astra_runtime_env::local_state_root()
                        .join("bg_tasks")
                        .join("one-shot"),
                );
            let mut native_executor = None;
            let mut native_delivery =
                if let (Some(session_id), Some(account_id)) = (session_id.as_deref(), account_id) {
                    // This is the first local permission attachment for a
                    // one-shot session, matching SessionState::set_session_id.
                    // The server remains the authority for the invocation
                    // ceiling; the epoch only prevents stale local policy from
                    // being reused by this process.
                    pm.bind_permission_attachment(session_id, 1);
                    let project_root = std::env::current_dir().unwrap_or_default();
                    let executor = std::sync::Arc::new(
                        crate::edge_tools::ToolExecutor::new(project_root)
                            .with_active_session_id(session_id.to_owned())
                            .with_cloud(api.api_origin(), token.to_owned()),
                    );
                    native_executor = Some(executor.clone());
                    setup_await!(
                        crate::cli::edge_lifecycle::native_delivery::start_headless_native_delivery(
                            api,
                            &token,
                            account_id,
                            session_id,
                            executor,
                            pm.subscribe_permission_policy(),
                            one_shot_terminal_deadline,
                        ),
                        interrupted_during_setup()
                    )
                    .map_err(|cause| work_error(&cause).unwrap_or(cause))?
                } else {
                    None
                };
            let explain_mode = args.explain.unwrap_or(ExplainMode::Off);

            // --json implies --quiet
            let quiet = args.quiet || args.json;
            // When quiet, don't render markdown (no terminal formatting)
            let render_md = std::io::stdout().is_terminal() && !quiet;

            let render_policy = if quiet {
                crate::cli::stream::stream_render::RenderPolicy::Silent
            } else {
                crate::cli::stream::stream_render::RenderPolicy::Stream
            };

            let (stream_event_tx, stream_event_writer) = if let Some(path) =
                args.stream_events.as_deref()
            {
                let (tx, rx) = crate::cli::chat_stream::stream_event_channel();
                let owner =
                    crate::cli::stream::stream_events_writer::StreamEventOwner::capture(api)?;
                let handle =
                    crate::cli::stream::stream_events_writer::spawn_file_writer(rx, path, owner)
                        .map_err(|error| {
                            format!(
                                "failed to open stream-event file {}: {error}",
                                path.display()
                            )
                        })?;
                (Some(tx), Some(handle))
            } else {
                (None, None)
            };
            #[cfg(feature = "harness")]
            let harness_sink = astra_harness::InMemorySnapshotSink::arc();

            let auth_owner = setup_await!(
                crate::cli::session::session_runtime::capture_admitted_auth_owner(
                    api,
                    profile.as_deref(),
                    &token,
                ),
                interrupted_during_setup()
            );

            let chat_ctx = crate::cli::chat_stream::BasicCliChatContext {
                mcp_manager: Some(_pipeline.mcp_manager.clone()),
                api,
                auth_owner,
                message: &message,
                model: effective_model.as_deref(),
                offering_id: resolved_model.offering_id.as_deref(),
                preflight_context_window: resolved_model.context_window,
                provider: None,
                explain: explain_mode,
                runtime_config: std::sync::Arc::new(astra_config::RuntimeConfig::load()),
                render_md,
                verbose_mode: !quiet,
                render_policy,
                cli_context: Some(cli_context),
                unified_skill_registry: astra_runtime::skills::default_unified_registry(),
                agent_spawner: None,
                root_agent_id: None,
                background_tasks: Some(background_tasks.clone()),
                bg_task_list_cache: None,
                foreground_wait_control: None,
                stream_event_tx,
                stream_json_emitter: None,
                #[cfg(feature = "harness")]
                harness_sink: Some(harness_sink.clone()),

                #[cfg(feature = "harness")]
                benchmark_profile: args.benchmark_profile,
            };
            let wall_deadline_cancel_token = Some(std::sync::Arc::new(
                tokio_util::sync::CancellationToken::new(),
            ));
            let wall_deadline_incremental_state = Some(std::sync::Arc::new(
                astra_turn_core::turn_event_sink::IncrementalTurnState::default(),
            ));
            let executor_observer = crate::cli::chat_stream::CliExecutorObserver::default();
            let turn_options = crate::cli::turn::turn_facade::BasicCliTurnOptions {
                pre_loaded_messages: continuation_messages.take(),
                deferred_tool_activations,
                append_system_prompt,
                execution_time_budget: one_shot_execution_time_budget,
                turn_index: Some(session_routing.next_server_turn_index()),
                cancel_token: wall_deadline_cancel_token.clone(),
                incremental_state: wall_deadline_incremental_state.clone(),
                executor_observer: Some(executor_observer.clone()),
                request_session_execution_lease: Some(request_session_execution_lease.clone()),
                ..Default::default()
            };
            let turn_start = std::time::Instant::now();
            let mut terminal_deadline = one_shot_terminal_deadline;
            let execution_deadline =
                terminal_deadline.map(|deadline| deadline - WALL_DEADLINE_TERMINAL_RESERVE);
            let mut wall_deadline_reached = false;
            let mut user_interrupted = false;
            let mut wall_deadline_root_settled = false;
            let mut wall_deadline_server_terminal_settled = false;
            let mut cancelled_context_observation = None;
            // First polled after the initial interruption, then retained through
            // every settlement phase. Never poll again after it completes.
            // Ctrl+C only: `timeout` can deliver one SIGTERM twice.
            let second_interrupt = tokio::signal::ctrl_c();
            tokio::pin!(second_interrupt);
            let mut second_interrupted = false;
            let turn_result = {
                let turn_future = crate::cli::turn::execute_basic_cli_turn(
                    &chat_ctx,
                    &token,
                    session_id.as_deref(),
                    &mut pm,
                    turn_options,
                );
                tokio::pin!(turn_future);
                tokio::select! {
                        biased;
                        interrupted = async {
                            tokio::select! {
                                result = &mut interrupt => {
                                    result.map_err(|error| error.to_string())?;
                                    Ok::<_, String>(true)
                                }
                                _ = async {
                                    match execution_deadline {
                                        Some(deadline) => tokio::time::sleep_until(deadline).await,
                                        None => std::future::pending().await,
                                    }
                                } => Ok(false),
                            }
                        } => {
                            user_interrupted = interrupted?;
                            wall_deadline_reached = !user_interrupted;
                            if user_interrupted {
                                let signal_deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
                                terminal_deadline = Some(terminal_deadline.map_or(signal_deadline, |deadline| deadline.min(signal_deadline)));
                            }
                            if let Some(cancel_token) = wall_deadline_cancel_token.as_ref() {
                                cancel_token.cancel();
                            }
                            let snapshot = wall_deadline_incremental_state
                                .as_ref()
                                .map(|state| state.snapshot())
                                .unwrap_or_default();
                            async {
                                let Some(run_id) = snapshot.run_id.clone() else {
                                    return crate::cli::turn::turn_cancellation::fabricate_user_cancel_failure(
                                        "request interrupted before an authoritative run id was observed; remote execution settlement is unverified",
                                        wall_deadline_incremental_state.as_ref().expect("one-shot state").clone(),
                                    );
                                };
                                let terminal = terminal_deadline.expect("interrupt establishes terminal deadline");
                                let terminal_settle_deadline = terminal
                                    .checked_sub(WALL_DEADLINE_SERVER_TERMINAL_SETTLE_MARGIN)
                                    .unwrap_or(terminal);
                                let cancel_deadline = terminal_settle_deadline;
                                let cancel = crate::cli::turn::turn_facade::cancel_exact_run_until_settled_with_deadline(
                                    api, &token, &run_id, chat_ctx.auth_owner.as_ref(), cancel_deadline,
                                );
                                let context_observation = match tokio::select! {
                                    biased;
                                    _ = &mut second_interrupt => {
                                        second_interrupted = true;
                                        Err("user_interrupted (second Ctrl+C); remote execution settlement is unverified".to_string())
                                    }
                                    result = cancel => result,
                                } {
                                    Ok(observation) => observation,
                                    Err(error) => return crate::cli::turn::turn_cancellation::fabricate_user_cancel_failure(
                                        &error, wall_deadline_incremental_state.as_ref().expect("one-shot state").clone(),
                                    ),
                                };
                                cancelled_context_observation = Some(context_observation);
                                request_session_execution_lease.mark_remote_execution_settled();
                                wall_deadline_server_terminal_settled = true;
                                let drain_budget = terminal
                                    .saturating_duration_since(tokio::time::Instant::now())
                                    .min(std::time::Duration::from_secs(20));
                                let drained = tokio::select! {
                                    biased;
                                    _ = &mut second_interrupt => {
                                        second_interrupted = true;
                                        None
                                    }
                                    result = tokio::time::timeout(drain_budget, &mut turn_future) => result.ok(),
                                };
                                match drained {
                                    Some(result) => {
                                        wall_deadline_root_settled = true;
                                        if let Err(failure) = &result {
                                            cancelled_context_observation = Some(
                                                merge_cancelled_context_for_run(context_observation, &run_id, failure),
                                            );
                                        }
                                        recover_wall_deadline_clean_cancel(
                                            result,
                                            !user_interrupted && request_session_execution_lease.failure().is_none(),
                                            wall_deadline_incremental_state.as_ref().expect("one-shot state"),
                                        )
                                    }
                                    None => crate::cli::turn::turn_cancellation::fabricate_user_cancel_failure(
                                        &format!("request interruption root drain did not settle for run {run_id}"),
                                        wall_deadline_incremental_state.as_ref().expect("one-shot state").clone(),
                                    ),
                                }
                            }.await
                        }
                        result = &mut turn_future => result,
                }
            };
            // An additional cleanup failure is a negative veto, independent
            // of the original error class and exact Server cancellation proof.
            let mut interruption_cleanup_settled = true;
            let mut turn_result =
                if (user_interrupted || wall_deadline_reached) && !wall_deadline_root_settled {
                    if !wall_deadline_server_terminal_settled {
                        request_session_execution_lease.retain_unsettled_owner_until_process_exit();
                    }
                    apply_one_shot_cleanup_result(
                        turn_result,
                        Err("request interrupted without root execution settlement".to_string()),
                        wall_deadline_incremental_state
                            .as_ref()
                            .expect("one-shot state"),
                        &mut interruption_cleanup_settled,
                    )
                } else {
                    turn_result
                };

            let interrupted_before_cleanup = user_interrupted;
            if let Some(handle) = native_delivery.take() {
                let shutdown = settle_one_shot_cleanup_observing_interrupt(
                    async {
                        handle.shutdown().await;
                        Ok(())
                    },
                    "native delivery shutdown",
                    &mut interrupt,
                    &mut second_interrupt,
                    &mut user_interrupted,
                    &mut second_interrupted,
                    &mut terminal_deadline,
                )
                .await;
                if shutdown.is_err() {
                    request_session_execution_lease.retain_unsettled_owner_until_process_exit();
                }
                turn_result = apply_one_shot_cleanup_result(
                    turn_result,
                    shutdown,
                    wall_deadline_incremental_state
                        .as_ref()
                        .expect("one-shot state"),
                    &mut interruption_cleanup_settled,
                );
            }

            let mut shell_settlement_confirmed = false;
            let shell_shutdown = settle_one_shot_cleanup_observing_interrupt(
                async {
                    let report = background_tasks.kill_all_and_wait(std::time::Duration::from_secs(2)).await;
                    let unsettled = report.unsettled.len();
                    let unknown = report.unknown.len();
                    shell_settlement_confirmed = unsettled == 0 && unknown == 0;
                    if !shell_settlement_confirmed {
                        Err(format!("one-shot shell shutdown could not confirm execution outcomes or cleanup: {unsettled} unsettled, {unknown} unobserved unknown"))
                    } else if !report.requested.is_empty() {
                        Err(format!("one-shot turn ended with {} shell task(s) still running; cancellation was requested during shutdown", report.requested.len()))
                    } else {
                        Ok(())
                    }
                },
                "shell task shutdown",
                &mut interrupt,
                &mut second_interrupt,
                &mut user_interrupted,
                &mut second_interrupted,
                &mut terminal_deadline,
            ).await;
            if !shell_settlement_confirmed {
                request_session_execution_lease.retain_unsettled_owner_until_process_exit();
            }
            turn_result = apply_one_shot_cleanup_result(
                turn_result,
                shell_shutdown,
                wall_deadline_incremental_state
                    .as_ref()
                    .expect("one-shot state"),
                &mut interruption_cleanup_settled,
            );

            // Flush the completed stream before publishing. Retain the abort
            // authority outside the join future in case a late signal bounds
            // a writer that started without a wall deadline.
            drop(chat_ctx);
            let writer_abort = stream_event_writer
                .as_ref()
                .map(|writer| writer.abort_handle());
            let writer_settlement = settle_one_shot_cleanup_observing_interrupt(
                settle_one_shot_stream_event_writer(stream_event_writer, terminal_deadline),
                "stream-event writer",
                &mut interrupt,
                &mut second_interrupt,
                &mut user_interrupted,
                &mut second_interrupted,
                &mut terminal_deadline,
            )
            .await;
            if writer_settlement.is_err()
                && let Some(writer) = writer_abort
            {
                writer.abort();
            }
            turn_result = apply_one_shot_cleanup_result(
                turn_result,
                writer_settlement,
                wall_deadline_incremental_state
                    .as_ref()
                    .expect("one-shot state"),
                &mut interruption_cleanup_settled,
            );
            if !user_interrupted && futures_util::poll!(&mut interrupt).is_ready() {
                user_interrupted = true;
            }
            if !interrupted_before_cleanup && user_interrupted {
                wall_deadline_cancel_token
                    .as_ref()
                    .expect("one-shot token")
                    .cancel();
                request_session_execution_lease.retain_unsettled_owner_until_process_exit();
                turn_result = apply_one_shot_cleanup_result(
                    turn_result,
                    Err(
                        "user_interrupted during final cleanup; execution settlement is unverified"
                            .into(),
                    ),
                    wall_deadline_incremental_state
                        .as_ref()
                        .expect("one-shot state"),
                    &mut interruption_cleanup_settled,
                );
            }

            if user_interrupted {
                if !second_interrupted && futures_util::poll!(&mut second_interrupt).is_ready() {
                    second_interrupted = true;
                }
                if second_interrupted {
                    turn_result = apply_one_shot_cleanup_result(
                        turn_result,
                        Err(
                            "user_interrupted (second Ctrl+C); partial recovery is disabled".into(),
                        ),
                        wall_deadline_incremental_state
                            .as_ref()
                            .expect("one-shot state"),
                        &mut interruption_cleanup_settled,
                    );
                }
                // Native shutdown joins callbacks and their local scope cleanup.
                // Only now can its sticky ownership barrier veto partial recovery.
                turn_result = settle_one_shot_user_interrupt_result(
                    turn_result,
                    executor_observer.get().map(|executor| executor.as_ref()),
                    native_executor.as_deref(),
                    interruption_cleanup_settled
                        && wall_deadline_root_settled
                        && wall_deadline_server_terminal_settled
                        && request_session_execution_lease.failure().is_none(),
                    wall_deadline_incremental_state
                        .as_ref()
                        .expect("one-shot state"),
                );
            }

            if let Some(observation) = cancelled_context_observation
                && let Err(failure) = &mut turn_result
            {
                failure.partial.cancel_context_not_saved = Some(observation);
            }
            let mut sr = match turn_result {
                Ok(sr) => sr,
                Err(e)
                    if one_shot_stdout_closure_is_settled(
                        &e,
                        user_interrupted,
                        interruption_cleanup_settled,
                        executor_observer.get().map(|executor| executor.as_ref()),
                        native_executor.as_deref(),
                    ) =>
                {
                    return Ok(ExitCode::Success);
                }
                Err(e) => {
                    let failure_exit = hard_failure_exit_code(&e);
                    if (quiet || !std::io::stdout().is_terminal())
                        && !args.json
                        && !e.partial.partial_text.is_empty()
                    {
                        write_headless_stdout_line(&e.partial.partial_text)?;
                    }
                    eprintln!(
                        "{}",
                        crate::cli::turn::turn_failure_reporting::turn_failure_diagnostic(&e)
                    );
                    if args.json {
                        let mut output = hard_failure_json_output(e);
                        if let Some(observation) = cancelled_context_observation {
                            output["context_not_saved"] = serde_json::json!(observation);
                        }
                        write_headless_stdout_line(
                            &serde_json::to_string_pretty(&output)
                                .map_err(|error| error.to_string())?,
                        )?;
                        return Ok(failure_exit);
                    }
                    return Ok(failure_exit);
                }
            };
            if wall_deadline_reached || user_interrupted {
                if !wall_deadline_root_settled {
                    return Err(
                        "request wall deadline ended without root execution settlement".to_string(),
                    );
                }
                let had_partial_text = !sr.full_text.trim().is_empty();
                apply_wall_deadline_interruption(&mut sr, wall_deadline_server_terminal_settled);
                if user_interrupted {
                    sr.interruption = Some(serde_json::json!({
                        "kind": "execution_incomplete",
                        "reason": "user_interrupted",
                        "resumable": true,
                    }));
                    if !had_partial_text {
                        sr.full_text = "Execution interrupted by the user.".to_string();
                    }
                }
                if let Some(observation) = cancelled_context_observation {
                    if let Some(interruption) = sr
                        .interruption
                        .as_mut()
                        .and_then(serde_json::Value::as_object_mut)
                    {
                        interruption
                            .insert("context_not_saved".into(), serde_json::json!(observation));
                    }
                    if let Some(notice) =
                        crate::cli::turn::turn_cancellation::cancelled_context_notice(observation)
                    {
                        eprintln!("{notice}");
                    }
                }
                retain_interrupted_partial_canonical_messages(&mut sr, &message);
            }

            let exit_code = finalize_one_shot_stream_result_with_request_lease(
                profile.as_deref(),
                effective_model.as_deref(),
                &message,
                &mut sr,
                turn_start,
                request_session_execution_lease.as_ref(),
            );

            // Output result
            if args.json {
                // Pure JSON output for scripting
                let mut json_output = final_json_output(&sr, exit_code);
                if let Some(obj) = json_output.as_object_mut() {
                    obj.insert("ttft_ms".to_string(), serde_json::json!(sr.ttft_ms));
                    obj.insert("context_ms".to_string(), serde_json::json!(sr.context_ms));
                }
                write_headless_stdout_line(
                    &serde_json::to_string_pretty(&json_output).unwrap_or_default(),
                )?;
                return Ok(exit_code);
            } else if quiet {
                // Quiet mode: just print the text without formatting
                write_headless_stdout_line(&sr.full_text)?;
            }
            // Normal mode output is already handled by stream_chat_sse

            print_one_shot_completion_warning(&sr, exit_code, args.json);

            Ok(exit_code)
        }

        Some(Command::Workspace(WorkspaceCmd::ConfirmStopped)) => {
            if !std::io::stdin().is_terminal() {
                return Err("Confirm workspace recovery from an interactive terminal.".into());
            }
            let root = std::env::current_dir().map_err(|error| error.to_string())?;
            let recovery = astra_tools::workspace_observation::begin_workspace_recovery(&root)
                .await
                .map_err(|error| format!("Workspace recovery failed: {error}"))?;
            eprintln!("Workspace: {}", root.display());
            let confirmed = inquire::Confirm::new(
                "Have all local and connected commands that may still use this workspace stopped?",
            )
            .with_default(false)
            .prompt()
            .map_err(|error| format!("Could not confirm workspace recovery: {error}"))?;
            if !confirmed {
                eprintln!("Workspace recovery cancelled.");
                return Ok(ExitCode::Success);
            }
            recovery
                .confirm()
                .await
                .map_err(|error| format!("Workspace recovery failed: {error}"))?;
            eprintln!(
                "Workspace confirmed. Restart any running Astra sessions from this workspace before retrying the rollback."
            );
            Ok(ExitCode::Success)
        }

        Some(Command::Session(SessionCmd::Judge(args))) => {
            let message =
                crate::cli::session_judge::read_message(args.message, std::io::stdin().lock())?;
            let token = fresh_access_token_or_error(&api, profile.as_deref()).await?;
            let result = crate::cli::session_judge::execute_for_model(
                &api,
                &token,
                &args.model,
                &message,
                args.timeout_seconds,
            )
            .await?;
            if let Some(warning) = result.get("cleanup_warning") {
                eprintln!("judge session cleanup: {warning}");
            }
            print_json_or_raw(&result.to_string());
            Ok(if result["ok"] == true {
                ExitCode::Success
            } else {
                ExitCode::ApiError
            })
        }

        Some(Command::Session(SessionCmd::List(args))) => {
            let token = fresh_access_token_or_error(api, profile.as_deref()).await?;
            let mut q: Vec<(&str, String)> = vec![
                ("limit", args.limit.to_string()),
                ("offset", args.offset.to_string()),
            ];
            if let Some(ref agent_id) = args.agent_id {
                q.push(("agent_id", agent_id.clone()));
            }
            if let Some(ref status) = args.status {
                q.push(("session_status", status.clone()));
            }
            let body = api
                .get_sessions_query_text(&token, &q)
                .await
                .map_err(map_thin_err)?;
            print_json_or_raw(&body);
            Ok(ExitCode::Success)
        }

        Some(Command::Session(SessionCmd::Show(args))) => {
            let session_id = validated_cli_session_arg(&args.session_id)?;
            if args.execution {
                let capture = capture_session_execution(
                    api,
                    profile.as_deref(),
                    session_id,
                    args.transcript,
                    args.run_events,
                )
                .await?;
                stdout_println!(
                    "{}",
                    serde_json::to_string(&capture).map_err(|e| e.to_string())?
                );
                return Ok(ExitCode::Success);
            }
            let token = if crate::cli::runner_terminal_auth::active().is_some() {
                fresh_access_token_or_error(api, profile.as_deref()).await?
            } else {
                get_profile_and_token(profile.as_deref())?.3
            };
            let body = api
                .get_session_text(&token, session_id)
                .await
                .map_err(map_thin_err)?;
            print_json_or_raw(&body);
            Ok(ExitCode::Success)
        }

        Some(Command::Session(SessionCmd::Status { id, run })) => {
            let token = fresh_access_token_or_error(api, profile.as_deref()).await?;
            stdout_println!(
                "{}",
                session_execution_status(api, &token, profile.as_deref(), &id, run).await?
            );
            Ok(ExitCode::Success)
        }

        Some(Command::Session(SessionCmd::SaveContinuation(args))) => {
            let session_id = validated_cli_session_arg(&args.session_id)?;
            let (_, _, _, token) = get_profile_and_token(profile.as_deref())?;
            let cursor = api
                .save_session_continuation(&token, session_id)
                .await
                .map_err(map_thin_err)?;
            stdout_println!(
                "{}",
                serde_json::to_string(&cursor).map_err(|e| e.to_string())?
            );
            Ok(ExitCode::Success)
        }

        Some(Command::Session(SessionCmd::Close(args))) => {
            let session_id = validated_cli_session_arg(&args.session_id)?;
            let (_, _, _, token) = get_profile_and_token(profile.as_deref())?;
            let body = api
                .post_session_close_text(&token, session_id)
                .await
                .map_err(map_thin_err)?;
            clear_profile_last_session_if_matches_or_warn(
                profile.as_deref(),
                session_id,
                "command_router:session_close",
            );
            print_json_or_raw(&body);
            Ok(ExitCode::Success)
        }

        Some(Command::Session(SessionCmd::Cancel(args))) => {
            let session_id = validated_cli_session_arg(&args.session_id)?;
            let token = fresh_access_token_or_error(api, profile.as_deref()).await?;
            let local_owner = (!session_runtime::uses_environment_access_token(&token))
                .then(cli_utils::cli_owner_auth_snapshot);
            let body = match api
                .cancel_session_until_settled_text(
                    &token,
                    session_id,
                    std::time::Duration::from_secs(10),
                )
                .await
            {
                Ok(body) => body,
                Err(astra_thin_client::ThinClientError::SessionCancellationPending {
                    session_id: pending_id,
                    reason,
                }) if pending_id == args.session_id => {
                    let error = astra_thin_client::ThinClientError::SessionCancellationPending {
                        session_id: pending_id,
                        reason,
                    };
                    eprintln!("Error: {error}");
                    return Ok(ExitCode::CancellationPending);
                }
                Err(error) => return Err(map_thin_err(error)),
            };
            if let Some(owner) = local_owner.filter(|owner| owner.is_current())
                && let Some(name) = owner.profile_name.as_deref()
            {
                clear_profile_last_session_if_matches_or_warn(
                    Some(name),
                    session_id,
                    "command_router:session_cancel",
                );
            }
            print_json_or_raw(&body);
            Ok(ExitCode::Success)
        }

        Some(Command::Session(SessionCmd::Delete(args))) => {
            let session_id = validated_cli_session_arg(&args.session_id)?;
            let (_, _, _, token) = get_profile_and_token(profile.as_deref())?;
            let body = delete_session_and_local_history(api, &token, session_id).await?;
            clear_profile_last_session_if_matches_or_warn(
                profile.as_deref(),
                session_id,
                "command_router:session_delete",
            );
            if body.is_empty() {
                stdout_println!("  {} {}", theme::icon_ok(), "Deleted".green());
            } else {
                print_json_or_raw(&body);
            }
            Ok(ExitCode::Success)
        }

        Some(Command::Session(SessionCmd::Capture(SessionCaptureCmd::Latest(args)))) => {
            let (_, _, _, token) = get_profile_and_token(profile.as_deref())?;
            let session_id =
                resolve_remote_session_id(api, profile.as_deref(), args.session_id.as_deref())
                    .await?;
            let body = api
                .get_session_artifact_latest_text(&token, &session_id, &args.artifact_kind)
                .await
                .map_err(map_thin_err)?;
            print_json_or_raw(&body);
            Ok(ExitCode::Success)
        }

        Some(Command::Session(SessionCmd::Capture(SessionCaptureCmd::Download(args)))) => {
            let (_, _, _, token) = get_profile_and_token(profile.as_deref())?;
            let session_id =
                resolve_remote_session_id(api, profile.as_deref(), args.session_id.as_deref())
                    .await?;
            let latest_body = api
                .get_session_artifact_latest_text(&token, &session_id, &args.artifact_kind)
                .await
                .map_err(map_thin_err)?;
            let output_path = save_latest_capture(
                &latest_body,
                &session_id,
                &args.artifact_kind,
                args.output.as_deref(),
            )?;
            stdout_println!(
                "{} Saved latest {} for session {} to {}",
                theme::icon_ok(),
                args.artifact_kind,
                session_id,
                output_path.display()
            );
            Ok(ExitCode::Success)
        }

        Some(Command::SelfInspect(cmd)) => {
            let body =
                crate::cli::self_command::execute_self_command(&cmd, profile.as_deref()).await?;
            print_json_or_raw(&body);
            Ok(ExitCode::Success)
        }

        Some(Command::Model(ModelCmd::Connect(args))) => {
            #[cfg(unix)]
            if let Some(binding) = crate::cli::native_auth::active() {
                if args.retry_authorization_id.is_some() {
                    return Err("Device ChatGPT cannot reuse a Server authorization ID. Start a new browser authorization with model connect chatgpt, optionally using --connection.".into());
                }
                let device = crate::cli::device_models::DeviceModels::current(binding).await?;
                let connection = device
                    .connect(
                        args.connection,
                        args.label,
                        tokio_util::sync::CancellationToken::new(),
                        |progress| {
                            if let crate::cli::model_connections::ConnectProgress::Waiting(url) =
                                progress
                            {
                                // Ephemeral authorization output, never persisted in a transcript.
                                stdout_println!(
                                    "Open this page to authorize ChatGPT on this device:\n{url}"
                                );
                            }
                            Ok(())
                        },
                    )
                    .await?;
                print_json_or_raw(&serde_json::json!({"connection_id":connection.connection_ref,
                    "label":connection.label,"enabled":connection.enabled,"state":connection.credential_state,"execution":"device"}).to_string());
                return Ok(ExitCode::Success);
            }
            let token = fresh_access_token_or_error(api, profile.as_deref()).await?;
            let value =
                crate::cli::model_connections::connect(api, &token, args, profile.as_deref())
                    .await?;
            print_json_or_raw(&value.to_string());
            Ok(ExitCode::Success)
        }
        Some(Command::Model(ModelCmd::Connections)) => {
            #[cfg(unix)]
            if let Some(binding) = crate::cli::native_auth::active() {
                let device = crate::cli::device_models::DeviceModels::current(binding).await?;
                let rows: Vec<_> = device.connections().await?.into_iter().map(|connection| serde_json::json!({
                    "connection_id":connection.connection_ref,"label":connection.label,
                    "enabled":connection.enabled,"state":connection.credential_state,"execution":"device"
                })).collect();
                print_json_or_raw(&serde_json::json!({"connections":rows}).to_string());
                return Ok(ExitCode::Success);
            }
            let token = fresh_access_token_or_error(api, profile.as_deref()).await?;
            let body = api
                .get_bearer_path_query_text(&token, crate::cli::model_connections::CONNECTIONS, &[])
                .await
                .map_err(map_thin_err)?;
            print_json_or_raw(&body);
            Ok(ExitCode::Success)
        }
        Some(Command::Model(ModelCmd::Disconnect { connection_id })) => {
            #[cfg(unix)]
            if let Some(binding) = crate::cli::native_auth::active() {
                let device = crate::cli::device_models::DeviceModels::current(binding).await?;
                let revoked = device.disconnect(&connection_id).await?;
                print_json_or_raw(&serde_json::json!({"disconnected_locally":true,"revocation_confirmed":revoked,"execution":"device"}).to_string());
                return Ok(ExitCode::Success);
            }
            let token = fresh_access_token_or_error(api, profile.as_deref()).await?;
            let path =
                crate::cli::model_connections::connection_path(&connection_id, "disconnect")?;
            let body = api
                .post_bearer_path_empty_text(&token, &path)
                .await
                .map_err(map_thin_err)?;
            print_json_or_raw(&body);
            Ok(ExitCode::Success)
        }
        Some(Command::Model(ModelCmd::List)) => {
            let (_, _, _, token) = get_profile_and_token(profile.as_deref())?;
            let body = session_runtime::load_server_model_catalog_json(
                api,
                &token,
                astra_core::model_wire::purpose::ModelCatalogPurpose::All,
            )
            .await
            .map_err(|error| error.to_string())?;
            print_json_or_raw(&body);
            Ok(ExitCode::Success)
        }

        Some(Command::Model(ModelCmd::Add(args))) => {
            if crate::cli::native_auth::active().is_some() {
                return Err("For MOI device models, open Astra and use /model to choose the ChatGPT model and its context/output limits. Server personal model configuration is separate.".into());
            }
            let (_, _, _, token) = get_profile_and_token(profile.as_deref())?;
            let interactive =
                !args.api_key_stdin && std::io::IsTerminal::is_terminal(&std::io::stdin());
            let mut wizard = args.provider.is_none() || args.model.is_none() || args.name.is_none();
            let required_text =
                |value: Option<String>, label: &str, flag: &str| -> Result<String, String> {
                    let value = match value {
                        Some(value) => value,
                        None if interactive => inquire::Text::new(&format!("{label}:"))
                            .prompt()
                            .map_err(|e| e.to_string())?,
                        None => return Err(format!("{flag} is required in non-interactive mode")),
                    };
                    if value.trim().is_empty() {
                        return Err(format!("{label} must not be empty"));
                    }
                    Ok(value.trim().to_string())
                };
            let provider = match args.provider.clone() {
                Some(provider) => provider,
                None if interactive => {
                    let label = inquire::Select::new(
                        "Model provider:",
                        vec![
                            "OpenAI",
                            "Anthropic",
                            "DeepSeek",
                            "OpenAI-compatible",
                            "ChatGPT subscription",
                        ],
                    )
                    .prompt()
                    .map_err(|e| e.to_string())?;
                    if label == "ChatGPT subscription" {
                        "chatgpt".into()
                    } else {
                        label.to_ascii_lowercase()
                    }
                }
                None => return Err("--provider is required in non-interactive mode".into()),
            };
            let subscription = provider == "chatgpt";
            if subscription && (args.api_key_stdin || args.base_url.is_some()) {
                return Err(
                    "ChatGPT models use a linked connection and fixed OpenAI endpoint".into(),
                );
            }
            if !subscription && args.connection_id.is_some() {
                return Err("--connection is only valid for --provider chatgpt".into());
            }
            wizard |= subscription && args.connection_id.is_none();
            let connection = if subscription {
                Some(
                    crate::cli::model_connections::select_connection(
                        api,
                        &token,
                        args.connection_id,
                        interactive,
                        profile.as_deref(),
                    )
                    .await?,
                )
            } else {
                None
            };
            let token = if subscription {
                fresh_access_token_or_error(api, profile.as_deref()).await?
            } else {
                token
            };
            let base_url = if provider == "openai-compatible" {
                Some(required_text(
                    args.base_url,
                    "API base URL (HTTPS, including /v1 when required)",
                    "--base-url",
                )?)
            } else {
                if args.base_url.is_some() {
                    return Err("Use --provider openai-compatible to configure --base-url".into());
                }
                None
            };
            if let Some(base_url) = &base_url {
                api.post_bearer_path_json_text(
                    &token,
                    paths::ME_MODEL_VALIDATE_ENDPOINT,
                    &serde_json::json!({ "base_url": base_url }),
                )
                .await
                .map_err(map_thin_err)?;
            }
            let model = match args.model {
                None if interactive && subscription => Some(
                    crate::cli::model_connections::select_model(
                        api,
                        &token,
                        connection
                            .as_deref()
                            .expect("subscription connection selected"),
                    )
                    .await?,
                ),
                None if interactive => Some(
                    personal_model_id_prompt()
                        .prompt()
                        .map_err(|e| e.to_string())?,
                ),
                value => value,
            };
            let model = required_text(model, "Model ID from your provider", "--model")?;
            let name = match args.name {
                None if interactive => Some(
                    personal_model_alias_prompt(&model)
                        .prompt()
                        .map_err(|e| e.to_string())?,
                ),
                value => value,
            };
            let name = required_text(name, "Configuration alias in Astra", "configuration alias")?;
            let context_window = if wizard && interactive {
                inquire::CustomType::<i32>::new("Context window (tokens):")
                    .with_default(args.context_window)
                    .prompt()
                    .map_err(|e| e.to_string())?
            } else {
                args.context_window
            };
            if context_window <= 0 {
                return Err("Context window must be positive".into());
            }
            let is_default = if wizard && interactive && !args.default {
                inquire::Confirm::new("Use this as your default model?")
                    .with_default(!subscription)
                    .prompt()
                    .map_err(|e| e.to_string())?
            } else {
                args.default
            };
            let api_key = if subscription {
                String::new()
            } else if args.api_key_stdin {
                read_model_api_key_from_stdin()?
            } else {
                prompt_password_masked(
                    "Model API key (input hidden; press Enter to confirm)",
                    None,
                )?
            };
            let mut payload = serde_json::json!({
                "name": name,
                "provider": provider,
                "model": model,
                "base_url": base_url,
                "api_key": api_key,
                "context_window": context_window,
                "is_default": is_default,
            });
            if let Some(format) = args.api_format {
                payload["inference_protocol"] = serde_json::json!(match format.as_str() {
                    "responses" => "openai_responses",
                    _ => "openai_compatible",
                });
            }
            if let Some(connection) = connection {
                payload["connection_id"] = serde_json::json!(connection);
            }
            let body = api
                .post_bearer_path_json_text(&token, paths::ME_MODELS, &payload)
                .await
                .map_err(crate::cli::cli_config::cli_utils::model_creation_error)?;
            if interactive {
                stdout_println!(
                    "{} Personal model '{name}' added; provider check passed.",
                    theme::icon_ok()
                );
            } else {
                print_json_or_raw(&body);
            }
            Ok(ExitCode::Success)
        }

        Some(Command::Model(ModelCmd::Show(args))) => {
            if crate::cli::native_auth::active().is_some() {
                return Err("Use /model to manage MOI device models. This command manages standalone Server personal models.".into());
            }
            let (_, _, _, token) = get_profile_and_token(profile.as_deref())?;
            let body = if let Some(model_id) =
                find_personal_model_id(api, &token, &args.model_name).await?
            {
                api.get_bearer_path_query_text(&token, &paths::me_model(&model_id), &[])
                    .await
                    .map_err(map_thin_err)?
            } else {
                api.get_model_text(&token, &args.model_name)
                    .await
                    .map_err(map_thin_err)?
            };
            print_json_or_raw(&body);
            Ok(ExitCode::Success)
        }

        Some(Command::Model(ModelCmd::Probe(args))) => {
            if crate::cli::native_auth::active().is_some() {
                return Err("Use /model to manage MOI device models. This command manages standalone Server personal models.".into());
            }
            let (_, _, _, token) = get_profile_and_token(profile.as_deref())?;
            let model_id = find_personal_model_id(api, &token, &args.model_name)
                .await?
                .ok_or_else(|| format!("Personal model '{}' not found", args.model_name))?;
            let body = api
                .post_bearer_path_empty_text(&token, &paths::me_model_check(&model_id))
                .await
                .map_err(map_thin_err)?;
            print_json_or_raw(&body);
            Ok(ExitCode::Success)
        }

        Some(Command::Model(ModelCmd::Delete(args))) => {
            if crate::cli::native_auth::active().is_some() {
                return Err("Use /model to manage MOI device models. This command manages standalone Server personal models.".into());
            }
            let (_, _, _, token) = get_profile_and_token(profile.as_deref())?;
            let model_id = find_personal_model_id(api, &token, &args.model_name)
                .await?
                .ok_or_else(|| format!("Personal model '{}' not found", args.model_name))?;
            api.delete_bearer_path_text(&token, &paths::me_model(&model_id))
                .await
                .map_err(map_thin_err)?;
            stdout_println!(
                "{} Deleted personal model {}",
                theme::icon_ok(),
                args.model_name
            );
            Ok(ExitCode::Success)
        }

        Some(Command::Skill(SkillCmd::List(args))) => {
            let pipeline_modules = create_pipeline_modules_quiet(api, profile.as_deref()).await;
            let filter = SkillCatalogFilter {
                query: (!args.query.is_empty()).then(|| args.query.join(" ").to_lowercase()),
                source: args
                    .source
                    .as_deref()
                    .map(normalize_source_filter)
                    .transpose()?,
                category: args
                    .category
                    .as_ref()
                    .map(|category| category.to_lowercase()),
            };
            let body = serde_json::to_string(&list_skill_record_from_registry(
                &pipeline_modules.unified_skill_registry,
                &filter,
                args.limit,
                args.offset,
            ))
            .map_err(|source| format!("failed to serialize skill list: {source}"))?;
            print_json_or_raw(&body);
            Ok(ExitCode::Success)
        }

        Some(Command::Skill(SkillCmd::Show(args))) => {
            let pipeline_modules = create_pipeline_modules_quiet(api, profile.as_deref()).await;
            let body = serde_json::to_string(
                &load_skill_record_from_registry(
                    &pipeline_modules.unified_skill_registry,
                    &args.skill_id,
                    args.version.as_deref(),
                )
                .await?,
            )
            .map_err(|source| format!("failed to serialize skill record: {source}"))?;
            print_json_or_raw(&body);
            Ok(ExitCode::Success)
        }

        Some(Command::Skill(SkillCmd::Status(args))) => {
            let (_, _, _, token) = get_profile_and_token(profile.as_deref())?;
            let q = vec![("per_group", args.per_group.to_string())];
            let body = api
                .get_skills_status_query_text(&token, &q)
                .await
                .map_err(map_thin_err)?;
            print_json_or_raw(&body);
            Ok(ExitCode::Success)
        }

        // ── Audit commands ──────────────────────────────────────────────────
        Some(Command::Audit(AuditCmd::List(args))) => {
            let (_, _, _, token) = get_profile_and_token(profile.as_deref())?;
            let mut q: Vec<(&str, String)> = vec![
                ("page", args.page.to_string()),
                ("per_page", args.limit.to_string()),
                ("sort", args.sort.clone()),
            ];
            if let Some(ref s) = args.status {
                q.push(("status", s.clone()));
            }
            if let Some(ref m) = args.model {
                q.push(("model", m.clone()));
            }
            if let Some(ref s) = args.since {
                q.push(("since", s.clone()));
            }
            if let Some(ref u) = args.until {
                q.push(("until", u.clone()));
            }
            if let Some(mt) = args.min_turns {
                q.push(("min_turns", mt.to_string()));
            }
            let body = api
                .get_bearer_path_query_text(&token, paths::AUDIT_SESSIONS, &q)
                .await
                .map_err(map_thin_err)?;
            print_json_or_raw(&body);
            Ok(ExitCode::Success)
        }

        Some(Command::Audit(AuditCmd::Show(args))) => {
            let session_id = validated_cli_session_arg(&args.session_id)?;
            let (_, _, _, token) = get_profile_and_token(profile.as_deref())?;
            let body = api
                .get_bearer_path_query_text(&token, &paths::session_audit_summary(session_id), &[])
                .await
                .map_err(map_thin_err)?;
            print_json_or_raw(&body);
            Ok(ExitCode::Success)
        }

        Some(Command::Audit(AuditCmd::Turns(args))) => {
            let session_id = validated_cli_session_arg(&args.session_id)?;
            let (_, _, _, token) = get_profile_and_token(profile.as_deref())?;
            let body = if let Some(turn) = args.turn {
                api.get_bearer_path_query_text(
                    &token,
                    &paths::session_audit_turn_detail(session_id, turn),
                    &[],
                )
                .await
            } else {
                let q = vec![
                    ("page", args.page.to_string()),
                    ("per_page", args.per_page.to_string()),
                ];
                api.get_bearer_path_query_text(&token, &paths::session_audit_turns(session_id), &q)
                    .await
            }
            .map_err(map_thin_err)?;
            print_json_or_raw(&body);
            Ok(ExitCode::Success)
        }

        Some(Command::Audit(AuditCmd::Tools(args))) => {
            let session_id = args
                .session_id
                .as_deref()
                .map(validated_cli_session_arg)
                .transpose()?;
            let (_, _, _, token) = get_profile_and_token(profile.as_deref())?;
            let body = if let Some(sid) = session_id {
                api.get_bearer_path_query_text(&token, &paths::session_audit_tools(sid), &[])
                    .await
            } else {
                let mut q: Vec<(&str, String)> = Vec::new();
                if let Some(ref s) = args.since {
                    q.push(("since", s.clone()));
                }
                if let Some(ref u) = args.until {
                    q.push(("until", u.clone()));
                }
                api.get_bearer_path_query_text(&token, paths::AUDIT_TOOLS, &q)
                    .await
            }
            .map_err(map_thin_err)?;
            print_json_or_raw(&body);
            Ok(ExitCode::Success)
        }

        Some(Command::Journal(JournalCmd::Digest(args))) => {
            journal_digest::run_digest(&args)?;
            Ok(ExitCode::Success)
        }

        Some(Command::Journal(JournalCmd::Tree(args))) => {
            journal_tree::run_tree(&args)?;
            Ok(ExitCode::Success)
        }

        Some(Command::Journal(JournalCmd::Diff(args))) => {
            journal_diff::run_diff(&args)?;
            Ok(ExitCode::Success)
        }

        // ── MCP server management (offline, no server needed) ──────────
        Some(Command::Mcp(mcp_cmd)) => {
            execute_mcp_command(mcp_cmd).await?;
            Ok(ExitCode::Success)
        }

        // ── Shell completion script generation ──────────────────────────
        Some(Command::Completion(args)) => {
            let mut cmd = Cli::command();
            let mut completion = Vec::new();
            clap_complete::generate(args.shell, &mut cmd, "astra", &mut completion);
            write_headless_stdout(&completion)?;
            Ok(ExitCode::Success)
        }

        // ── Doctor: diagnose installation and config ────────────────────
        Some(Command::Doctor) => {
            run_doctor(api, profile.as_deref()).await;
            Ok(ExitCode::Success)
        }

        // ── Config management ───────────────────────────────────────────
        Some(Command::Config(cfg_cmd)) => {
            execute_config_command(cfg_cmd).await?;
            Ok(ExitCode::Success)
        }
    }
}

/// Compute exit code from StreamResult using semantic exit classification.
///
/// Tool-call records carry an optional `exit_semantics` field (snake_case
/// serialization of [`astra_tools::exit_semantics::ExitSemantics`]) that
/// distinguishes real execution errors from domain-negative outcomes
/// (grep no-match, diff differences, test failures). This function reads
/// that field to avoid treating those as tool failures — a grep that
/// finds nothing or a diff that reports differences is a successful tool
/// execution, not an error the agent needs to recover from.
fn interrupted_before_chat_admission(json: bool, local_work: bool) -> Result<ExitCode, String> {
    if local_work {
        return Err("Interrupted before creating the Work session. No Chat turn was sent.".into());
    }
    if json {
        write_headless_stdout_line(
            &hard_failure_json_output(crate::TurnFailure {
                error: "user_interrupted before chat stream admission".to_string(),
                partial: Default::default(),
            })
            .to_string(),
        )?;
    }
    Ok(ExitCode::ApiError)
}

fn one_shot_local_ownership_unsettled(
    executor: Option<&crate::edge_tools::ToolExecutor>,
    native_executor: Option<&crate::edge_tools::ToolExecutor>,
) -> bool {
    executor.into_iter().chain(native_executor).any(|executor| {
        astra_tools::workspace_observation::workspace_ownership_is_unsettled(
            &executor.effective_project_root(),
        ) == Some(true)
    })
}

pub(crate) fn one_shot_stdout_closure_is_settled(
    failure: &crate::TurnFailure,
    user_interrupted: bool,
    cleanup_settled: bool,
    executor: Option<&crate::edge_tools::ToolExecutor>,
    native_executor: Option<&crate::edge_tools::ToolExecutor>,
) -> bool {
    cleanup_settled
        && crate::cli::turn::turn_facade::is_settled_stdout_closure(failure)
        && (!user_interrupted || !one_shot_local_ownership_unsettled(executor, native_executor))
}

#[allow(clippy::result_large_err)]
fn apply_one_shot_cleanup_result(
    result: Result<StreamResult, crate::TurnFailure>,
    cleanup: Result<(), String>,
    incremental_state: &astra_turn_core::turn_event_sink::IncrementalTurnState,
    cleanup_settled: &mut bool,
) -> Result<StreamResult, crate::TurnFailure> {
    match cleanup {
        Ok(()) => result,
        Err(reason) => {
            *cleanup_settled = false;
            retain_one_shot_interruption_failure(result, &reason, incremental_state)
        }
    }
}

fn retain_one_shot_observed_partial(
    failure: &mut crate::TurnFailure,
    incremental_state: &astra_turn_core::turn_event_sink::IncrementalTurnState,
) {
    // Physical-stream failure may precede terminal text ingestion. Keep only
    // already-observed request evidence, without changing failure authority.
    if failure.partial.partial_text.is_empty() {
        failure.partial.partial_text = incremental_state.snapshot().partial_text;
    }
}

/// Preserve an existing failure and all of its typed evidence. Cleanup causes
/// are additive; only a result without a failure needs a new failure envelope.
#[allow(clippy::result_large_err)]
fn retain_one_shot_interruption_failure(
    result: Result<StreamResult, crate::TurnFailure>,
    reason: &str,
    incremental_state: &astra_turn_core::turn_event_sink::IncrementalTurnState,
) -> Result<StreamResult, crate::TurnFailure> {
    let had_failure = result.is_err();
    let mut failure = match result {
        Err(failure) => failure,
        Ok(sr) => {
            let tool_outcomes = sr.canonical_tool_outcomes();
            crate::TurnFailure {
                error: reason.to_string(),
                partial: crate::PartialTurnData {
                    qualified_usage: sr.qualified_usage,
                    session_id: sr.session_id,
                    run_id: sr.run_id,
                    partial_text: sr.full_text,
                    prompt_tokens: sr.prompt_tokens,
                    completion_tokens: sr.completion_tokens,
                    cache_read_tokens: sr.cache_read_tokens,
                    cache_creation_tokens: sr.cache_creation_tokens,
                    usage_attribution: sr.usage_attribution,
                    tool_calls_count: sr.tool_calls_count,
                    tool_call_records: sr.tool_call_records,
                    tools_used: sr.tools_used,
                    stall_events: sr.stall_events,
                    verdict_events: sr.verdict_events,
                    last_heavy_checkpoint: sr.last_heavy_checkpoint,
                    llm_rounds: sr.llm_rounds,
                    token_usage_coverage: sr.token_usage_coverage,
                    tool_outcomes,
                    applied_user_intents: sr.applied_user_intents,
                    run_transcript_messages: sr.run_transcript_messages,
                    interruption: sr.interruption,
                    ..Default::default()
                },
            }
        }
    };
    if failure.partial.callback_failure.is_none() {
        failure.partial.observed_run_terminal = None;
    }
    retain_one_shot_observed_partial(&mut failure, incremental_state);
    if had_failure {
        if !failure.error.is_empty() {
            failure.error.push_str("; ");
        }
        failure.error.push_str(reason);
    }
    Err(failure)
}

/// Called only after native delivery shutdown; a settled Server run cannot
/// discharge the executor's independent, canonical local ownership barrier.
#[allow(clippy::result_large_err)]
pub(crate) fn settle_one_shot_user_interrupt_result(
    result: Result<StreamResult, crate::TurnFailure>,
    executor: Option<&crate::edge_tools::ToolExecutor>,
    native_executor: Option<&crate::edge_tools::ToolExecutor>,
    recover_clean_cancel: bool,
    incremental_state: &astra_turn_core::turn_event_sink::IncrementalTurnState,
) -> Result<StreamResult, crate::TurnFailure> {
    let result = result.map_err(|mut failure| {
        retain_one_shot_observed_partial(&mut failure, incremental_state);
        if failure.partial.callback_failure.is_some() {
            use astra_turn_core::interruption::{
                InterruptionKind, InterruptionRecord, InterruptionStateSummary, ResumeAction,
            };
            if failure.partial.failure_kind != Some(astra_core::ErrorKind::Cancelled) {
                failure.error = format!("user interrupted the turn; {}", failure.error);
            }
            failure.partial.failure_kind = Some(astra_core::ErrorKind::Cancelled);
            let previous = failure.partial.interruption.take().and_then(|value| {
                serde_json::from_value::<InterruptionRecord>(value).ok()
            });
            let summary = previous.map_or_else(InterruptionStateSummary::default, |record| {
                InterruptionStateSummary {
                    has_checkpoint: record.has_checkpoint,
                    tool_calls_completed: record.tool_calls_completed,
                    turns_completed: record.turns_completed,
                    remaining_turns: record.remaining_turns,
                    error_detail: record.error_detail,
                    stall_signal: record.stall_signal,
                    resume_restricted_tools: record.resume_restricted_tools,
                }
            });
            let mut interruption = InterruptionRecord::new(
                InterruptionKind::UserCancelled,
                ResumeAction::RequiresIntervention {
                    description: "A tool-result callback or its local bookkeeping needs attention; check the run before continuing.".into(),
                },
                InterruptionStateSummary { error_detail: Some(failure.error.clone()), ..summary },
            );
            if failure.partial.observed_run_terminal.as_ref().is_some_and(|terminal| {
                terminal.status == astra_turn_core::chat_turn_sse_dispatch::DurableRunTerminalStatus::Completed
            }) {
                interruption.user_message = "The server run completed, but the client was cancelled while confirming a tool result; check the run before continuing.".into();
            }
            failure.partial.interruption = Some(interruption.to_json());
        }
        failure
    });
    let local_unsettled = one_shot_local_ownership_unsettled(executor, native_executor);
    if local_unsettled {
        return retain_one_shot_interruption_failure(
            result,
            "workspace_ownership_unsettled; local execution settlement is unverified",
            incremental_state,
        );
    }
    match result {
        Err(failure) if recover_clean_cancel && failure.is_clean_local_cancel() => Ok(
            stream_result_from_incremental_snapshot(incremental_state.snapshot()),
        ),
        result => result,
    }
}

/// Only a clean local cancellation may be projected as a deadline partial.
/// Observed callback, session, output and other failures remain failures.
#[allow(clippy::result_large_err)]
fn recover_wall_deadline_clean_cancel(
    result: Result<StreamResult, crate::TurnFailure>,
    recovery_allowed: bool,
    incremental_state: &astra_turn_core::turn_event_sink::IncrementalTurnState,
) -> Result<StreamResult, crate::TurnFailure> {
    match result {
        Err(failure) if recovery_allowed && failure.is_clean_local_cancel() => Ok(
            stream_result_from_incremental_snapshot(incremental_state.snapshot()),
        ),
        result => result,
    }
}

fn apply_wall_deadline_interruption(sr: &mut StreamResult, server_terminal_verified: bool) {
    sr.final_state = "interrupted".to_string();
    sr.interruption_kind = Some("execution_incomplete".to_string());
    sr.interruption = Some(serde_json::json!({
        "kind": "execution_incomplete",
        "reason": "request_wall_deadline_reached",
        "resumable": true,
    }));
    sr.server_terminal_unverified = !server_terminal_verified;
    if sr.full_text.trim().is_empty() {
        sr.full_text = "Execution stopped at the request wall-time boundary before all work could be verified.".to_string();
    }
}

fn retain_interrupted_partial_canonical_messages(sr: &mut StreamResult, user_message: &str) {
    if !sr.final_messages.is_empty()
        || sr.full_text.trim().is_empty()
        || sr.final_state != "interrupted"
    {
        return;
    }
    // Any interrupted transport can return only the live incremental
    // snapshot. Preserve the exact user input and already-observed assistant
    // bytes as a resumable canonical partial; never turn this into a completed
    // turn or discard progress merely because the richer transcript did not
    // finish materializing.  Tool provenance remains separately fail-closed.
    sr.final_messages = vec![
        serde_json::json!({"role": "user", "content": user_message}),
        serde_json::json!({"role": "assistant", "content": sr.full_text}),
    ];
}

fn stream_result_from_incremental_snapshot(
    snapshot: astra_turn_core::turn_event_sink::TurnIncrementalSnapshot,
) -> StreamResult {
    StreamResult {
        session_id: snapshot.session_id,
        run_id: snapshot.run_id,
        full_text: snapshot.partial_text,
        prompt_tokens: snapshot.prompt_tokens,
        completion_tokens: snapshot.completion_tokens,
        cache_read_tokens: snapshot.cache_read_tokens,
        cache_creation_tokens: snapshot.cache_creation_tokens,
        // The retained record window is intentionally capped. Use the
        // monotonic logical counter for the aggregate and keep the window
        // separately as partial audit evidence.
        tool_calls_count: snapshot.tool_calls_count,
        tools_used: snapshot.tools_used,
        tool_call_records: snapshot.tool_call_records,
        llm_rounds: snapshot.llm_rounds,
        token_usage_coverage: snapshot.token_usage_coverage,
        tool_record_coverage_partial: true,
        ..StreamResult::default()
    }
}

fn compute_exit_code(sr: &StreamResult) -> ExitCode {
    let is_error = |record: &astra_services::session_journal::ToolCallRecord| {
        if record.effective_disposition()
            != astra_services::session_journal::ToolCallDisposition::Executed
        {
            return false;
        }
        if record.execution_ok.is_some() && !record.ok {
            return true;
        }
        match record.exit_semantics.as_deref().and_then(|tag| {
            serde_json::from_value::<astra_tools::exit_semantics::ExitSemantics>(
                serde_json::Value::String(tag.to_string()),
            )
            .ok()
        }) {
            Some(
                astra_tools::exit_semantics::ExitSemantics::Success
                | astra_tools::exit_semantics::ExitSemantics::EmptyResult
                | astra_tools::exit_semantics::ExitSemantics::DomainNegative,
            ) => false,
            None => !record.ok,
            Some(
                astra_tools::exit_semantics::ExitSemantics::TimedOut
                | astra_tools::exit_semantics::ExitSemantics::Cancelled
                | astra_tools::exit_semantics::ExitSemantics::Signaled
                | astra_tools::exit_semantics::ExitSemantics::ExecutionError,
            ) => true,
        }
    };

    if sr.session_persistence_error.is_some() {
        return ExitCode::PersistenceError;
    }
    // A typed interruption is the terminal lifecycle authority once the
    // request owner has confirmed execution settlement.  Its partial ledger
    // commonly ends in the tool cancellation that made settlement possible;
    // that cancellation must not demote the resumable outcome to an ordinary
    // tool failure (exit 1), which benchmark/process callers cannot
    // distinguish from an unstructured crash.  Durability failure remains a
    // harder error and is intentionally checked first.
    if sr.final_state == "interrupted" {
        return ExitCode::Partial;
    }
    // The shared loop's completed response follows its tool-result feedback.
    // An earlier failed call remains audit evidence, not an exit-code veto.
    if sr.final_state == "completed" && !sr.full_text.trim().is_empty() {
        return ExitCode::Success;
    }
    if !sr.server_terminal_authoritative
        && astra_turn_core::evaluation::has_unresolved_tool_result_delivery_failure(
            &sr.tool_call_records,
        )
    {
        return ExitCode::ToolFailure;
    }
    if !sr.server_terminal_authoritative
        && sr.tool_call_records.iter().any(&is_error)
        && sr.tool_call_records.last().is_none_or(|record| {
            is_error(record)
                && astra_turn_core::evaluation::tool_outcome_requires_terminal_attention(
                    record,
                    record.result_class.as_deref().unwrap_or("execution_error"),
                )
        })
    {
        return ExitCode::ToolFailure;
    }
    ExitCode::Success
}

/// Classify the user-visible terminal contract without turning advisory
/// evidence into another execution/retry authority. A natural-language stop
/// can still be useful output. Historical tool failures remain diagnostics;
/// lifecycle and explicit verification own the terminal disposition.
fn completion_disposition(sr: &StreamResult, exit_code: ExitCode) -> &'static str {
    if exit_code != ExitCode::Success {
        return if sr.final_state == "interrupted" {
            "interrupted"
        } else {
            "failed"
        };
    }
    if sr.server_terminal_unverified {
        return "responded_unverified";
    }
    if sr.server_terminal_authoritative {
        return "completed";
    }
    "completed"
}

fn error_kind_for_exit_code(exit_code: ExitCode) -> Option<&'static str> {
    match exit_code {
        ExitCode::Success => None,
        ExitCode::ToolFailure => Some("tool_failure"),
        ExitCode::Cancelled => Some("cancelled"),
        ExitCode::ApiError => Some("api_error"),
        ExitCode::PersistenceError => Some("persistence_error"),
        ExitCode::Partial => Some("partial"),
        ExitCode::Unfinished => Some("unfinished"),
        ExitCode::CancellationPending => Some("session_cancellation_pending"),
    }
}

fn gateway_env_context() -> (Option<String>, Option<String>) {
    (
        std::env::var("ASTRA_GATEWAY_TRACE_ID")
            .ok()
            .filter(|value| !value.is_empty()),
        std::env::var("ASTRA_GATEWAY_REQUEST_ID")
            .ok()
            .filter(|value| !value.is_empty()),
    )
}

fn final_json_output(sr: &StreamResult, exit_code: ExitCode) -> serde_json::Value {
    let (trace_id, request_id) = gateway_env_context();
    final_json_output_with_context(sr, exit_code, trace_id, request_id)
}

fn hard_failure_exit_code(failure: &crate::TurnFailure) -> ExitCode {
    if failure.partial.server_admission_not_dispatched
        && failure.partial.failure_kind == Some(astra_core::ErrorKind::ToolUnavailable)
    {
        ExitCode::ToolFailure
    } else {
        ExitCode::ApiError
    }
}

/// Project observed failure facts without committing a successful turn or
/// inferring a durable terminal from a transport error. Run identity comes
/// only from the physical stream's validated root binding.
fn hard_failure_json_output(failure: crate::TurnFailure) -> serde_json::Value {
    let exit_code = hard_failure_exit_code(&failure);
    let mut diagnostic = failure.error.clone();
    crate::cli::turn::turn_failure_reporting::append_cancelled_context_notice(
        &mut diagnostic,
        failure.partial.cancel_context_not_saved,
    );
    let partial = failure.partial;
    let observed_terminal = partial
        .callback_failure
        .is_some()
        .then(|| {
            partial.observed_run_terminal.as_ref().map(|terminal| {
                use astra_turn_core::chat_turn_sse_dispatch::DurableRunTerminalStatus;
                let status = match terminal.status {
                    DurableRunTerminalStatus::Completed => "completed",
                    DurableRunTerminalStatus::Cancelled => "cancelled",
                    DurableRunTerminalStatus::Failed => "failed",
                    DurableRunTerminalStatus::Delegated => "delegated",
                    DurableRunTerminalStatus::Paused => "paused",
                };
                serde_json::json!({
                    "run_id": terminal.run_id, "status": status,
                    "owner_generation": terminal.owner_generation,
                    "error_kind": terminal.error_kind.map(|kind| kind.as_str()),
                })
            })
        })
        .flatten();
    let authoritative_failed = partial
        .observed_run_terminal
        .as_ref()
        .is_some_and(|terminal| {
            terminal.status
                == astra_turn_core::chat_turn_sse_dispatch::DurableRunTerminalStatus::Failed
        })
        && !partial.remote_cancel_required
        && partial.callback_failure.is_none()
        && !partial.admission_rejected
        && partial.output_transport_failure.is_none();
    let model_item_id = partial.partial_text_model_item_id.clone();
    let classes = partial
        .tool_outcomes
        .as_ref()
        .filter(|outcomes| {
            outcomes.is_consistent() && outcomes.requested == partial.tool_calls_count
        })
        .map(|outcomes| {
            serde_json::json!({
                "succeeded": outcomes.succeeded,
                "failed": outcomes.failed,
                "rejected": outcomes.rejected,
                "reused": outcomes.reused,
                "suppressed": outcomes.suppressed,
            })
        })
        .unwrap_or_else(|| serde_json::json!({}));
    let result = StreamResult {
        session_id: partial.session_id,
        run_id: partial.run_id,
        full_text: partial.partial_text,
        prompt_tokens: partial.prompt_tokens,
        completion_tokens: partial.completion_tokens,
        cache_read_tokens: partial.cache_read_tokens,
        cache_creation_tokens: partial.cache_creation_tokens,
        qualified_usage: partial.qualified_usage,
        usage_attribution: partial.usage_attribution,
        token_usage_coverage: partial.token_usage_coverage,
        llm_rounds: partial.llm_rounds,
        tool_calls_count: partial.tool_calls_count,
        tools_used: partial.tools_used,
        final_state: "failed".to_string(),
        server_terminal_authoritative: authoritative_failed,
        server_terminal_unverified: !authoritative_failed,
        tool_record_coverage_partial: true,
        ..Default::default()
    };
    let mut output = final_json_output(&result, exit_code);
    if partial.server_admission_not_dispatched {
        output["server_admission_not_dispatched"] = serde_json::json!(true);
    }
    if let Some(kind) = partial.failure_kind {
        output["error_kind"] = serde_json::json!(kind.as_str());
    }
    if let Some(model_item_id) = model_item_id {
        output["model_item_id"] = serde_json::json!(model_item_id);
    }
    output["tool_result_class_counts"] = classes;
    output["error"] = serde_json::json!(diagnostic);
    output["error_code"] = serde_json::json!(partial.error_code);
    output["error_metadata"] = serde_json::json!(partial.error_metadata);
    if let Some(callback) = &partial.callback_failure {
        output["callback_error_kind"] = serde_json::json!(callback.kind.as_str());
    }
    if let Some(terminal) = observed_terminal {
        output["server_terminal_observation"] = terminal;
    }
    if partial.callback_failure.is_some()
        && let Some(interruption) = partial.interruption
    {
        output["interruption"] = interruption;
    }
    if let Some(observation) = partial.cancel_context_not_saved {
        output["context_not_saved"] = serde_json::json!(observation);
    }
    output
}

fn merge_cancelled_context_observations(first: Option<bool>, second: Option<bool>) -> Option<bool> {
    match (first, second) {
        (Some(a), Some(b)) if a != b => None,
        (Some(value), _) | (_, Some(value)) => Some(value),
        (None, None) => None,
    }
}

fn merge_cancelled_context_for_run(
    outer: Option<bool>,
    run_id: &str,
    failure: &crate::TurnFailure,
) -> Option<bool> {
    if failure.partial.run_id.as_deref() != Some(run_id) {
        return None;
    }
    failure
        .partial
        .cancel_context_not_saved
        .map_or(outer, |inner| {
            merge_cancelled_context_observations(outer, inner)
        })
}

fn final_stream_json_result(sr: &StreamResult, exit_code: ExitCode) -> serde_json::Value {
    let mut result = final_json_output(sr, exit_code);
    if let Some(object) = result.as_object_mut() {
        object.remove("run_id");
    }
    result
}

fn final_json_output_with_context(
    sr: &StreamResult,
    exit_code: ExitCode,
    trace_id: Option<String>,
    request_id: Option<String>,
) -> serde_json::Value {
    let total_prompt_tokens = sr
        .qualified_usage
        .and_then(astra_turn_types::CanonicalTokenUsage::measured_input_tokens)
        .unwrap_or_else(|| {
            astra_turn_types::NormalizedPromptCacheUsage::new(
                sr.prompt_tokens,
                sr.cache_read_tokens,
                sr.cache_creation_tokens,
            )
            .total_input_tokens()
        });
    let tool_result_class_counts = if !sr
        .tool_ledger_aggregate
        .is_complete_for(sr.tool_calls_count)
        || (sr.server_terminal_unverified && sr.tool_record_coverage_partial)
    {
        serde_json::json!({})
    } else {
        serde_json::to_value(sr.tool_ledger_aggregate.result_classes)
            .expect("fixed tool result-class aggregate must serialize")
    };
    let disposition = completion_disposition(sr, exit_code);
    let cache_hit = match sr
        .qualified_usage
        .and_then(astra_turn_types::CanonicalTokenUsage::cached_input_tokens)
    {
        Some(read) if read > 0 || sr.token_usage_coverage.status() == "complete" => Some(read > 0),
        _ if sr.cache_read_tokens > 0 => Some(true),
        _ => None,
    };
    let mut output = serde_json::json!({
        "trace_id": trace_id,
        "request_id": request_id,
        "run_id": sr.run_id,
        "session_id": sr.session_id,
        "text": sr.full_text,
        "final_state": sr.final_state,
        "interruption_kind": sr.interruption_kind,
        "interruption_reason": sr.interruption.as_ref()
            .and_then(|interruption| interruption.get("reason"))
            .and_then(serde_json::Value::as_str),
        "server_terminal_unverified": sr.server_terminal_unverified,
        "server_terminal_authoritative": sr.server_terminal_authoritative,
        "tool_record_coverage": if sr.tool_record_coverage_partial {
            "partial"
        } else {
            "complete"
        },
        "tool_result_class_counts": tool_result_class_counts,
        "prompt_tokens": total_prompt_tokens,
        "fresh_prompt_tokens": sr.prompt_tokens,
        "cache": {
            "hit": cache_hit,
            "read_tokens": sr.cache_read_tokens,
            "creation_tokens": sr.cache_creation_tokens,
        },
        "completion_tokens": sr.completion_tokens,
        "qualified_usage": sr.qualified_usage.map(astra_turn_types::CanonicalTokenUsage::to_json),
        "token_usage_coverage": {
            "scope": "logical_provider_calls",
            "attempts": sr.token_usage_coverage.attempts,
            "provider_reported": sr.token_usage_coverage.provider_reported,
            "unavailable": sr.token_usage_coverage.unavailable,
            "status": sr.token_usage_coverage.status(),
        },
        "llm_rounds": sr.llm_rounds,
        "tool_calls_count": sr.tool_calls_count,
        "tools_used": sr.tools_used,
        "local_continuation": if sr.local_continuation_omitted { Some("omitted_by_policy") } else { None },
        "persistence_error": sr.session_persistence_error,
        "warning": one_shot_completion_warning(sr, exit_code),
        "exit_code": i32::from(exit_code),
        "success": exit_code == ExitCode::Success && disposition == "completed",
        "completion_disposition": disposition,
        "error_kind": error_kind_for_exit_code(exit_code),
    });
    if let Some(observation) = sr
        .interruption
        .as_ref()
        .and_then(|value| value.get("context_not_saved"))
    {
        output["context_not_saved"] = observation.clone();
    }
    output
}

// All one-shot entrypoints bypass interactive startup but advertise a native
// Edge executor. Register its stable materialization before admitting a turn.
async fn register_one_shot_edge(
    api: &astra_thin_client::ThinClient,
    token: &str,
    deadline: Option<tokio::time::Instant>,
) -> Result<(), OneShotEdgeFailure> {
    use crate::cli::edge_lifecycle::TurnRegistrationError;

    let registration = crate::cli::edge_lifecycle::register_edge_before_turn(api, token);
    let result = if let Some(deadline) = deadline {
        tokio::time::timeout_at(deadline, registration)
            .await
            .map_err(|_| {
                OneShotEdgeFailure::Message(
                    "request wall deadline expired during Edge registration".to_string(),
                )
            })?
    } else {
        registration.await
    };
    result.map_err(|failure| match TurnRegistrationError::from(failure) {
        TurnRegistrationError::Workspace { code, message } => {
            OneShotEdgeFailure::Workspace(Box::new(crate::TurnFailure {
                error: message,
                partial: crate::PartialTurnData {
                    failure_kind: Some(astra_core::ErrorKind::ToolUnavailable),
                    error_code: Some(code.to_string()),
                    error_metadata: Some(serde_json::json!({ "retryable": false })),
                    server_admission_not_dispatched: true,
                    ..Default::default()
                },
            }))
        }
        TurnRegistrationError::Other(error) => {
            OneShotEdgeFailure::Message(format!("Edge registration failed before chat: {error}"))
        }
    })
}

/// Pre-admission Edge registration failure for one-shot entrypoints. A coded
/// local workspace failure is a typed turn failure so `chat --json` reports it
/// through its normal hard-failure output (#1341); other failures keep the
/// existing message path.
enum OneShotEdgeFailure {
    Workspace(Box<crate::TurnFailure>),
    Message(String),
}

impl From<OneShotEdgeFailure> for String {
    fn from(failure: OneShotEdgeFailure) -> Self {
        match failure {
            OneShotEdgeFailure::Workspace(failure) => failure.error,
            OneShotEdgeFailure::Message(message) => message,
        }
    }
}

/// Report a pre-admission one-shot failure like any other hard turn failure:
/// diagnostic on stderr, the typed JSON result on stdout for `--json`, and the
/// shared exit classification. No turn request has been sent.
fn report_one_shot_hard_failure(
    failure: crate::TurnFailure,
    json: bool,
) -> Result<ExitCode, String> {
    let failure_exit = hard_failure_exit_code(&failure);
    eprintln!(
        "{}",
        crate::cli::turn::turn_failure_reporting::turn_failure_diagnostic(&failure)
    );
    if json {
        write_headless_stdout_line(
            &serde_json::to_string_pretty(&hard_failure_json_output(failure))
                .map_err(|error| error.to_string())?,
        )?;
    }
    Ok(failure_exit)
}

/// `--print` / `-p` mode: headless single-shot query, prints response and exits.
/// Reads message from positional args (Message variant) or stdin.
pub(crate) async fn run_print_mode(
    api: &astra_thin_client::ThinClient,
    profile: Option<&str>,
    output_format: &str,
    model: Option<&str>,
    system_prompt: Option<&str>,
    command: Option<Command>,
    cli_context: &crate::cli::cli_config::cli_context::CliContext,
) -> Result<ExitCode, String> {
    // Print mode is a text-only entrypoint. Override caller/environment tool
    // lists before payload assembly so local and Server admission both see an
    // empty executable surface.
    let print_cli_context = cli_context.clone().without_tools();
    // Extract message from command or stdin
    let raw_message = match command {
        Some(Command::Message(words)) if !words.is_empty() => words.join(" "),
        _ => {
            // Try reading from stdin
            let mut buf = String::new();
            std::io::stdin()
                .read_to_string(&mut buf)
                .map_err(|e| format!("Failed to read stdin: {e}"))?;
            let msg = buf.trim().to_string();
            if msg.is_empty() {
                return Err(
                    "Print mode requires a message. Usage: astra -p \"question\" or echo \"question\" | astra -p"
                        .to_string(),
                );
            }
            msg
        }
    };
    let message = apply_system_prompt(&raw_message, system_prompt);

    let token = fresh_access_token_or_error(api, profile).await?;
    register_one_shot_edge(api, &token, None).await?;
    let session_routing =
        resolve_one_shot_session_identity(api, profile, cli_context.session_id.clone(), true)
            .await?;
    let (mut session_routing, request_session_execution_lease) =
        admit_one_shot_session(session_routing, api, profile).await?;
    let session_id = session_routing.server_session_id.clone();
    let resolved_model = resolve_one_shot_model(
        api,
        &token,
        model.filter(|_| {
            matches!(
                cli_context.requested_model_policy,
                Some(astra_turn_types::RequestedModelPolicy::Fixed { .. })
            )
        }),
        session_routing.restored_model(),
        model,
    )
    .await?;
    let effective_model = resolved_model.model;
    let (mut continuation_messages, deferred_tool_activations) =
        session_routing.continuation_turn_inputs()?;
    let _pipeline = create_pipeline_modules(api, profile).await;
    // Print has no tools or approval channel. Keep its headless default
    // independent of saved session policy and CLI permission settings.
    // Issue #326 P5b: print mode is headless — strip project
    // allow rules so a hostile project file can't quietly enable
    // capabilities the user didn't ask for. Project deny rules
    // still apply (a project can tighten, never loosen, the
    // headless policy).
    let mut pm = PermissionManager::with_load_policy(
        PermissionMode::Auto,
        &std::env::current_dir().unwrap_or_default(),
        &crate::cli::permission_manager::PermissionLoadPolicy::HeadlessSafe,
    );
    // Surface load_errors as exit-1: a corrupt project permissions.json
    // in CI must not silently fall back to "no rules" (issue #326 P0
    // task #12 / scenario #34).
    if !pm.load_errors().is_empty() {
        for err in pm.load_errors() {
            eprintln!("astra: {err}");
        }
        return Ok(ExitCode::ToolFailure);
    }

    let session_turn = session_routing.next_server_turn_index();
    let stream_json_emitter = if output_format == "stream-json" {
        Some(crate::cli::stream::stream_json::StreamJsonEmitter::stdout(
            session_turn,
        )?)
    } else {
        None
    };

    let auth_owner =
        crate::cli::session::session_runtime::capture_admitted_auth_owner(api, profile, &token)
            .await;

    let chat_ctx = crate::cli::chat_stream::BasicCliChatContext {
        mcp_manager: Some(_pipeline.mcp_manager.clone()),
        api,
        auth_owner,
        message: &message,
        model: effective_model.as_deref(),
        offering_id: resolved_model.offering_id.as_deref(),
        preflight_context_window: resolved_model.context_window,
        provider: None,
        explain: ExplainMode::Off,
        runtime_config: std::sync::Arc::new(astra_config::RuntimeConfig::load()),
        render_md: false,
        verbose_mode: false,
        render_policy: crate::cli::stream::stream_render::RenderPolicy::Silent,
        cli_context: Some(&print_cli_context),
        unified_skill_registry: astra_runtime::skills::default_unified_registry(),
        agent_spawner: None,
        root_agent_id: None,
        background_tasks: None,
        bg_task_list_cache: None,
        foreground_wait_control: None,
        stream_event_tx: None,
        stream_json_emitter: stream_json_emitter.clone(),
        #[cfg(feature = "harness")]
        harness_sink: Some(astra_harness::InMemorySnapshotSink::arc()),

        #[cfg(feature = "harness")]
        benchmark_profile: None,
    };

    let turn_options = crate::cli::turn::turn_facade::BasicCliTurnOptions {
        pre_loaded_messages: continuation_messages.take(),
        deferred_tool_activations,
        turn_index: Some(session_turn),
        request_session_execution_lease: Some(request_session_execution_lease.clone()),
        ..Default::default()
    };
    let turn_start = std::time::Instant::now();
    let mut sr = match crate::cli::turn::execute_basic_cli_turn(
        &chat_ctx,
        &token,
        session_id.as_deref(),
        &mut pm,
        turn_options,
    )
    .await
    {
        Ok(sr) => sr,
        Err(e) if crate::cli::turn::turn_facade::is_settled_stdout_closure(&e) => {
            return Ok(ExitCode::Success);
        }
        Err(e) => {
            let failure_exit = hard_failure_exit_code(&e);
            if output_format == "text" && !e.partial.partial_text.is_empty() {
                write_headless_stdout(e.partial.partial_text.as_bytes())?;
            }
            eprintln!(
                "{}",
                crate::cli::turn::turn_failure_reporting::turn_failure_diagnostic(&e)
            );
            if output_format == "json" || stream_json_emitter.is_some() {
                let mut output = hard_failure_json_output(e);
                if let Some(emitter) = stream_json_emitter.as_ref() {
                    let result_session_id = output["session_id"].as_str().map(str::to_string);
                    output
                        .as_object_mut()
                        .expect("terminal projection is an object")
                        .remove("run_id");
                    emitter.emit_result(result_session_id.as_deref(), output)?;
                } else {
                    write_headless_stdout_line(
                        &serde_json::to_string_pretty(&output)
                            .map_err(|error| error.to_string())?,
                    )?;
                }
                return Ok(failure_exit);
            }
            return Ok(failure_exit);
        }
    };

    let exit_code = finalize_one_shot_stream_result_with_request_lease(
        profile,
        effective_model.as_deref(),
        &message,
        &mut sr,
        turn_start,
        request_session_execution_lease.as_ref(),
    );

    match output_format {
        "json" => {
            let json_output = final_json_output(&sr, exit_code);
            write_headless_stdout_line(
                &serde_json::to_string_pretty(&json_output).unwrap_or_default(),
            )?;
        }
        "stream-json" => {
            let emitter = stream_json_emitter.as_ref().ok_or_else(|| {
                "stream-json output selected without a protocol emitter".to_string()
            })?;
            emitter.emit_result(
                sr.session_id.as_deref(),
                final_stream_json_result(&sr, exit_code),
            )?;
        }
        _ => {
            // text mode: just the response
            write_headless_stdout(sr.full_text.as_bytes())?;
        }
    }

    print_one_shot_completion_warning(
        &sr,
        exit_code,
        matches!(output_format, "json" | "stream-json"),
    );

    Ok(exit_code)
}

// ═══════════════════════════════════════════════════════ Doctor ═══════════

async fn run_doctor(api: &astra_thin_client::ThinClient, profile: Option<&str>) {
    let owner = cli_utils::cli_owner_auth_snapshot();
    let has_native_binding = owner.native_binding.is_some();
    let terminal = crate::cli::runner_terminal_auth::active();
    let environment_token = if terminal.is_none() && !has_native_binding {
        session_runtime::active_env_access_token(chrono::Utc::now().timestamp())
    } else {
        None
    };
    let creds = load_credentials();
    let name = owner
        .profile_name
        .clone()
        .unwrap_or_else(|| profile_name(profile, &creds));
    let login_profile = profile.or_else(|| {
        (!has_native_binding
            && owner
                .server_account_id
                .as_deref()
                .is_some_and(|account| !account.trim().is_empty()))
        .then_some(name.as_str())
    });
    let saved_profile = creds.profiles.get(&name).cloned();

    stdout_println!("\n{}", "Astra Doctor".bold());
    stdout_println!("{}\n", "═".repeat(50).dim());
    let mut issues: Vec<String> = Vec::new();

    // 1. Version
    let version = env!("CARGO_PKG_VERSION");
    stdout_println!("{}", "Version".bold().magenta());
    stdout_println!("  {} {}", "Binary:".dim(), version);
    stdout_println!(
        "  {} {}",
        "Executable:".dim(),
        std::env::current_exe()
            .map(|p| p.display().to_string())
            .unwrap_or_else(|_| "unknown".into())
    );
    stdout_println!();

    // 2. API server connectivity
    stdout_println!("{}", "API Server".bold().magenta());
    stdout_println!(
        "  {} {}",
        "URL:".dim(),
        cli_utils::display_api_url(api.base_url())
    );
    let health = match api.get_health_text().await {
        Ok(body) => crate::cli::surface::health_status_surface::doctor_health_status(&body),
        Err(ThinClientError::Api { status, .. }) => {
            Err(format!("Health check returned HTTP {}.", status.as_u16()))
        }
        Err(error) if error.is_transport() => {
            Err("Could not reach the API server. Check your connection and server URL.".into())
        }
        Err(_) => Err("Could not check API server health.".into()),
    };
    print_doctor_status(health, &mut issues);
    stdout_println!();

    // 3. Authentication
    stdout_println!("{}", "Authentication".bold().magenta());
    let authentication = if let Some(binding) = terminal {
        stdout_println!("  {} Runner terminal", "Source:".dim());
        doctor_runner_terminal(api, binding).await
    } else {
        if environment_token.is_some() {
            stdout_println!("  {} ASTRA_ACCESS_TOKEN", "Source:".dim());
        } else {
            stdout_println!("  {} {}", "Profile:".dim(), name);
        }
        doctor_authentication(
            api,
            &owner,
            login_profile,
            saved_profile.as_ref(),
            has_native_binding,
            environment_token,
        )
        .await
    };
    print_doctor_status(authentication, &mut issues);
    stdout_println!();

    // 4. Cloud synchronization
    stdout_println!("{}", "Cloud Sync".bold().magenta());
    match crate::cli::cloud_sync::read_sync_outbox_diagnostics().await {
        Ok(diagnostics) => {
            let status = diagnostics.status;
            let pending = status.pending.saturating_add(status.in_flight);
            stdout_println!("  {} {pending}", "Records awaiting delivery:".dim());
            let format_time = |ms: u64| {
                i64::try_from(ms)
                    .ok()
                    .and_then(chrono::DateTime::from_timestamp_millis)
                    .map(|time| time.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
            };
            if let Some(ack_at) = status.last_ack_at_unix_ms.and_then(format_time) {
                stdout_println!("  {} {ack_at}", "Last confirmed delivery:".dim());
            } else if status.acked > 0 || status.ack_tombstones > 0 {
                stdout_println!("  Cloud delivery confirmed. Last confirmation time unavailable.");
            } else {
                stdout_println!("  Cloud delivery unverified. No delivery confirmation recorded.");
            }
            if let Some(failure) = status.last_pending_failure.as_ref() {
                stdout_println!(
                    "  {} {}",
                    "Last pending delivery error:".dim(),
                    failure.reason
                );
            }
            if status.poisoned > 0 || status.skipped > 0 {
                stdout_println!("  {}", "Historical failures retained locally".bold());
            }
            if status.poisoned > 0 {
                let summary = format!(
                    "{} item(s) could not be synchronized and remain on this device",
                    status.poisoned
                );
                stdout_println!("  {} {}", theme::icon_warn(), summary.as_str().yellow());
                issues.push(summary);
            }
            if status.skipped > 0 {
                let summary = format!(
                    "{} item(s) could not be prepared for synchronization",
                    status.skipped
                );
                stdout_println!("  {} {}", theme::icon_warn(), summary.as_str().yellow());
                if let Some(reason) = status.last_skipped_reason {
                    stdout_println!("  {} {}", "Last skip reason:".dim(), reason);
                }
                for location in status.skipped_journal_locations {
                    let source = match diagnostics.sources.get(&location.session_id) {
                        Some(Ok(paths)) if paths.is_empty() => {
                            "source no longer retained locally".into()
                        }
                        Some(Ok(paths)) => format!("candidate source files {paths:?}"),
                        Some(Err(_)) | None => "source availability could not be checked".into(),
                    };
                    stdout_println!(
                        "  Skipped journal record {} from byte {} in session {:?} ({})",
                        location.record_number,
                        location.start_offset,
                        location.session_id,
                        source
                    );
                }
                issues.push(summary);
            }
            if let Some(failure) = status.last_historical_failure {
                if let Some(time) = format_time(failure.at_unix_ms) {
                    stdout_println!("  {} {time}", "Last historical failure at:".dim());
                }
                stdout_println!(
                    "  {} {}",
                    "Last historical delivery error:".dim(),
                    failure.reason
                );
            }
        }
        Err(error) => {
            stdout_println!(
                "  {} {}",
                theme::icon_warn(),
                "Unable to read sync status".yellow()
            );
            issues.push(format!("Unable to read sync status: {error}"));
        }
    }
    stdout_println!();

    // 5. Project config
    stdout_println!("{}", "Project Configuration".bold().magenta());
    let cwd = std::env::current_dir().unwrap_or_default();
    let astra_dir = cwd.join(".astra");
    if astra_dir.is_dir() {
        stdout_println!(
            "  {} {} {}",
            ".astra/:".dim(),
            theme::icon_ok(),
            "Found".green()
        );
    } else {
        stdout_println!("  {} {}", ".astra/:".dim(), "Not found (optional)".dim());
    }
    stdout_println!("  {} {}", "Working dir:".dim(), cwd.display());
    stdout_println!();

    // 6. MCP configuration
    stdout_println!("{}", "MCP Configuration".bold().magenta());
    for (scope, path_fn) in &[
        (
            "project",
            crate::manifest_loader::project_mcp_json_path as fn() -> Option<std::path::PathBuf>,
        ),
        (
            "user",
            crate::manifest_loader::global_mcp_json_path as fn() -> Option<std::path::PathBuf>,
        ),
    ] {
        if let Some(path) = path_fn() {
            if path.is_file() {
                match std::fs::read_to_string(&path) {
                    Ok(content) => match serde_json::from_str::<serde_json::Value>(&content) {
                        Ok(config) => {
                            let count = config
                                .get("mcpServers")
                                .and_then(|v| v.as_object())
                                .map(|m| m.len())
                                .unwrap_or(0);
                            stdout_println!(
                                "  {} {} {} in {}",
                                scope,
                                theme::icon_ok(),
                                format!("{count} server(s)").green(),
                                path.display().to_string().dim()
                            );
                        }
                        Err(e) => {
                            stdout_println!(
                                "  {} {} {}",
                                scope,
                                "✗".red(),
                                format!("Invalid JSON in {}", path.display()).red()
                            );
                            issues.push(format!("MCP {scope} config parse error: {e}"));
                        }
                    },
                    Err(e) => {
                        stdout_println!(
                            "  {} {} {}",
                            scope,
                            "✗".red(),
                            format!("Cannot read {}", path.display()).red()
                        );
                        issues.push(format!("MCP {scope} config read error: {e}"));
                    }
                }
            } else {
                stdout_println!("  {} {}", scope, "No config file".dim());
            }
        }
    }
    stdout_println!();

    // 7. Environment
    stdout_println!("{}", "Environment".bold().magenta());
    stdout_println!("  {} {}", "OS:".dim(), std::env::consts::OS);
    stdout_println!("  {} {}", "Arch:".dim(), std::env::consts::ARCH);
    if let Ok(shell) = std::env::var("SHELL") {
        stdout_println!("  {} {shell}", "Shell:".dim());
    }
    if let Ok(term) = std::env::var("TERM") {
        stdout_println!("  {} {term}", "Terminal:".dim());
    }
    stdout_println!();

    // Summary
    if issues.is_empty() {
        stdout_println!("{} {}", theme::icon_ok().bold(), "No issues found".green());
    } else {
        stdout_println!(
            "{} {}:",
            "Found".yellow(),
            format!("{} issue(s)", issues.len()).yellow().bold()
        );
        for issue in &issues {
            stdout_println!("  {} {}", theme::icon_warn(), issue);
        }
    }
}

fn print_doctor_status(result: Result<String, String>, issues: &mut Vec<String>) {
    match result {
        Ok(status) => stdout_println!(
            "  {} {} {}",
            "Status:".dim(),
            theme::icon_ok(),
            status.green()
        ),
        Err(issue) => {
            stdout_println!(
                "  {} {} {}",
                "Status:".dim(),
                theme::icon_warn(),
                issue.as_str().yellow()
            );
            issues.push(issue);
        }
    }
}

fn doctor_auth_issue(
    api: &astra_thin_client::ThinClient,
    profile: Option<&str>,
    issue: astra_credentials::native::AccessMiss,
) -> String {
    use astra_credentials::native::AccessMiss;
    match issue {
        AccessMiss::NotLoggedIn => format!(
            "No usable saved sign-in. Run {} to sign in.",
            doctor_auth_command(api, profile, "login")
        ),
        AccessMiss::NetworkUnavailable => format!(
            "Could not reach the sign-in service. Retry {} when the connection is available.",
            doctor_auth_command(api, profile, "doctor")
        ),
        AccessMiss::ReauthenticationRequired => format!(
            "Sign-in needs to be renewed. Run {}.",
            doctor_auth_command(api, profile, "login")
        ),
        AccessMiss::RefreshOutcomeUnknown => format!(
            "Astra could not confirm the sign-in refresh. Check {}.",
            doctor_auth_command(api, profile, "auth status")
        ),
        AccessMiss::RefreshDeferred => format!(
            "The sign-in service asked Astra to wait. Retry {} later.",
            doctor_auth_command(api, profile, "doctor")
        ),
        AccessMiss::RefreshInProgress => format!(
            "Sign-in refresh is in progress. Wait a moment, then retry {}.",
            doctor_auth_command(api, profile, "doctor")
        ),
        AccessMiss::CredentialBusy => format!(
            "Sign-in is temporarily busy. Wait a moment, then retry {}.",
            doctor_auth_command(api, profile, "doctor")
        ),
        AccessMiss::AccountChanged => format!(
            "Sign-in changed. Run {} again.",
            doctor_auth_command(api, profile, "doctor")
        ),
        AccessMiss::Unavailable => format!(
            "Could not use the saved sign-in. Retry {}.",
            doctor_auth_command(api, profile, "doctor")
        ),
    }
}

fn doctor_auth_command(
    api: &astra_thin_client::ThinClient,
    profile: Option<&str>,
    action: &str,
) -> String {
    let (cli, needs_endpoint) = cli_utils::recovery_cli(api, profile);
    let command = format!("`{cli} {action}`");
    if needs_endpoint {
        format!(
            "{command} with ASTRA_API_URL set to the current server URL (sensitive URL details omitted)"
        )
    } else {
        command
    }
}

fn doctor_legacy_recovery(
    api: &astra_thin_client::ThinClient,
    profile: Option<&str>,
    saved: Option<&astra_credentials::Profile>,
) -> String {
    let can_refresh = saved.is_some_and(|saved| {
        saved
            .account_id
            .as_deref()
            .is_some_and(|id| !id.trim().is_empty())
            && saved
                .refresh_token
                .as_deref()
                .is_some_and(|token| !token.is_empty())
    });
    if can_refresh {
        format!(
            "Try {} to renew this profile's sign-in. If refresh is rejected, wait for any concurrent sign-in to finish and retry {}; if sign-in is still unusable, run {}.",
            doctor_auth_command(api, profile, "refresh"),
            doctor_auth_command(api, profile, "doctor"),
            doctor_auth_command(api, profile, "login")
        )
    } else {
        let login = doctor_auth_command(api, profile, "login");
        if std::env::var_os("ASTRA_ACCESS_TOKEN").is_some() {
            format!(
                "ASTRA_ACCESS_TOKEN is unusable. Replace it, or unset it and run {login} to sign in."
            )
        } else {
            format!("Run {login} to sign in.")
        }
    }
}

async fn doctor_runner_terminal(
    api: &astra_thin_client::ThinClient,
    binding: &crate::cli::runner_terminal_auth::RunnerTerminalAuth,
) -> Result<String, String> {
    if !binding.matches_endpoint(api) {
        return Err("The server URL does not match the Runner terminal.".into());
    }
    // One catalog page verifies the terminal without requesting a model turn.
    let response = api
        .clone()
        .without_bearer_provider()
        .get_model_access_response_timeout(
            &binding.access_token,
            astra_thin_client::MODEL_CATALOG_REQUEST_TIMEOUT,
        )
        .await
        .map_err(|_| "Could not reach the server to verify Runner terminal access.")?;
    match response.status().as_u16() {
        200 => {
            response.json::<astra_services::ModelAccessProjectionResponse>().await
                .map_err(|_| "The server returned an invalid model catalog.")?;
            Ok("Runner terminal authenticated for model access.".into())
        }
        401 | 403 => Err("Runner terminal access was denied. Start a new terminal or check your MOI permissions.".into()),
        status => Err(format!("Could not verify Runner terminal access (HTTP {status}).")),
    }
}

async fn doctor_authentication(
    api: &astra_thin_client::ThinClient,
    owner: &cli_utils::CliOwnerAuthSnapshot,
    login_profile: Option<&str>,
    saved_profile: Option<&astra_credentials::Profile>,
    has_native_binding: bool,
    environment_token: Option<String>,
) -> Result<String, String> {
    use astra_credentials::native::{AccessMiss, SignInStatus};

    // Environment credentials can intentionally select a different account.
    // Saved credentials remain bound to the identity installed at startup.
    let uses_saved_credentials = has_native_binding || environment_token.is_none();
    let (token, rejected_hint) = if has_native_binding {
        let binding = owner
            .native_binding
            .as_deref()
            .ok_or_else(|| doctor_auth_issue(api, None, AccessMiss::AccountChanged))?;
        // Inspect an existing rotation without waiting for its writer. If a
        // refresh is needed, carry the credential owner's typed result.
        match binding.sign_in_status().await {
            Ok(SignInStatus::RefreshInProgress) => {
                return Err(doctor_auth_issue(api, None, AccessMiss::RefreshInProgress));
            }
            Ok(SignInStatus::ReauthenticationRequired) => {
                return Err(doctor_auth_issue(
                    api,
                    None,
                    AccessMiss::ReauthenticationRequired,
                ));
            }
            Ok(SignInStatus::SignedIn | SignInStatus::RefreshOutcomeUnknown) => {}
            Err(error) => return Err(doctor_auth_issue(api, None, error)),
        }
        let token = binding
            .access_token()
            .await
            .map_err(|error| doctor_auth_issue(api, None, error.access_miss()))?;
        (
            token,
            format!(
                "Check the server or renew sign-in if needed; {} only shows local state.",
                doctor_auth_command(api, None, "auth status")
            ),
        )
    } else if let Some(token) = environment_token {
        (token, "Check or replace ASTRA_ACCESS_TOKEN.".into())
    } else {
        if !owner.is_current() {
            return Err(format!(
                "Sign-in changed. Run {} again.",
                doctor_auth_command(api, login_profile, "doctor")
            ));
        }
        let token = owner.access_token().await;
        if !owner.is_current() {
            return Err(format!(
                "Sign-in changed. Run {} again.",
                doctor_auth_command(api, login_profile, "doctor")
            ));
        }
        if token.is_none()
            && owner.legacy_binding.is_some()
            && let Some(profile) = owner.profile_name.as_ref()
            && let Some(miss) = session_runtime::legacy_refresh_miss(profile.clone()).await
        {
            if miss == AccessMiss::ReauthenticationRequired {
                return Err(format!(
                    "The last sign-in refresh could not be confirmed. Run {} to sign in again.",
                    doctor_auth_command(api, login_profile, "login")
                ));
            }
            return Err(doctor_auth_issue(api, login_profile, miss));
        }
        let token = token.ok_or_else(|| {
            format!(
                "No usable saved sign-in. {}",
                doctor_legacy_recovery(api, login_profile, saved_profile)
            )
        })?;
        let profile = saved_profile.ok_or_else(|| {
            format!(
                "No usable saved sign-in. {}",
                doctor_legacy_recovery(api, login_profile, None)
            )
        })?;
        let hint = doctor_legacy_recovery(api, login_profile, Some(profile));
        (token, format!("Check the server. {hint}"))
    };

    let expected_user_id = if uses_saved_credentials {
        Some(owner.server_account_id.clone().ok_or_else(|| {
            format!(
                "Sign-in changed. Run {} again.",
                doctor_auth_command(api, login_profile, "doctor")
            )
        })?)
    } else {
        None
    };
    if uses_saved_credentials && !owner.is_current() {
        return Err(format!(
            "Sign-in changed. Run {} again.",
            doctor_auth_command(api, login_profile, "doctor")
        ));
    }
    // This diagnostic has already acquired the bearer for its selected owner.
    let body = api
        .clone()
        .without_bearer_provider()
        .get_auth_me_text(&token)
        .await
        .map_err(|error| match error {
            ThinClientError::Api {
                status: reqwest::StatusCode::UNAUTHORIZED,
                ..
            } => format!("Server rejected your current sign-in (HTTP 401). {rejected_hint}"),
            ThinClientError::Api { status, .. } => {
                format!("Could not verify sign-in (HTTP {}).", status.as_u16())
            }
            error if error.is_transport() => {
                "Could not reach the API server to verify sign-in. Check your connection and retry."
                    .into()
            }
            _ => "Could not verify sign-in.".into(),
        })?;
    let identity: serde_json::Map<String, serde_json::Value> = serde_json::from_str(&body)
        .map_err(|_| "The server returned an invalid sign-in response.")?;
    let user_id = identity
        .get("user_id")
        .and_then(serde_json::Value::as_str)
        .filter(|id| !id.trim().is_empty())
        .ok_or("The server returned an invalid sign-in response.")?;
    if expected_user_id
        .as_deref()
        .is_some_and(|expected| expected != user_id)
    {
        return Err("The server reports a different account for the selected sign-in. Check the server URL and credentials.".into());
    }
    let name = identity
        .get("username")
        .or_else(|| identity.get("name"))
        .and_then(serde_json::Value::as_str);
    Ok(match name {
        Some(name) => format!("Logged in as {name}"),
        None => "Authenticated".into(),
    })
}

#[cfg(test)]
mod exit_code_tests {
    use super::{
        ExitCode, StreamResult, WALL_BUDGET_REQUEST_SAFETY_MARGIN,
        WALL_DEADLINE_SERVER_TERMINAL_SETTLE_MARGIN, apply_wall_deadline_interruption,
        compute_exit_code, settle_one_shot_stream_event_writer,
        stream_result_from_incremental_snapshot,
    };
    use crate::cli::stream::streaming_types::VerdictEvent;

    #[test]
    fn local_host_failure_json_and_process_exit_share_classification() {
        let failure = crate::TurnFailure {
            error: "Local workspace execution requires an administrator to repair /tmp".into(),
            partial: crate::PartialTurnData {
                failure_kind: Some(astra_core::ErrorKind::ToolUnavailable),
                error_code: Some(astra_tools::TOOL_ERROR_KIND_WORKSPACE_HOST_UNSUPPORTED.into()),
                error_metadata: Some(serde_json::json!({"retryable":false})),
                server_admission_not_dispatched: true,
                ..Default::default()
            },
        };
        assert_eq!(
            super::hard_failure_exit_code(&failure),
            ExitCode::ToolFailure
        );
        let output = super::hard_failure_json_output(failure);
        assert_eq!(output["exit_code"], 1);
        assert_eq!(output["error_kind"], "tool_unavailable");
        assert_eq!(output["error_code"], "workspace_host_unsupported");
        assert_eq!(output["server_admission_not_dispatched"], true);
        assert_eq!(output["success"], false);
        assert!(output["run_id"].is_null());
        assert_eq!(output["prompt_tokens"], 0);
        assert_eq!(output["tool_calls_count"], 0);
    }

    #[test]
    fn post_admission_failure_json_retains_the_typed_cause() {
        let failure = crate::TurnFailure {
            error: "[rate_limit] provider limit reached".into(),
            partial: crate::PartialTurnData {
                failure_kind: Some(astra_core::ErrorKind::RateLimit),
                error_code: Some("rate_limit".into()),
                ..Default::default()
            },
        };
        let output = super::hard_failure_json_output(failure);
        assert_eq!(output["error_kind"], "rate_limit");
        assert_eq!(output["error_code"], "rate_limit");
        assert_eq!(output["exit_code"], 3);
        assert_eq!(output["success"], false);
    }

    fn empty_stream_result() -> StreamResult {
        StreamResult::default()
    }

    #[test]
    fn user_interrupt_local_fence_rejects_drained_ok_and_preserves_partial_json() {
        let root = tempfile::tempdir().unwrap();
        let executor = crate::edge_tools::ToolExecutor::new(root.path());
        assert!(
            astra_tools::workspace_observation::mark_workspace_observation_unsettled(root.path())
        );
        let result = StreamResult {
            session_id: Some("session".into()),
            run_id: Some("run".into()),
            full_text: "observed prefix".into(),
            prompt_tokens: 17,
            llm_rounds: Some(2),
            server_terminal_authoritative: true,
            run_transcript_messages: vec![
                serde_json::json!({"role": "assistant", "content": "observed prefix"}),
            ],
            ..Default::default()
        };
        let failure = super::settle_one_shot_user_interrupt_result(
            Ok(result),
            Some(&executor),
            None,
            true,
            &Default::default(),
        )
        .unwrap_err();
        assert_eq!(failure.partial.llm_rounds, Some(2));
        assert_eq!(failure.partial.run_transcript_messages.len(), 1);
        let json = super::hard_failure_json_output(failure);
        assert_eq!(json["session_id"], "session");
        assert_eq!(json["run_id"], "run");
        assert_eq!(json["text"], "observed prefix");
        assert_eq!(json["prompt_tokens"], 17);
        assert_eq!(json["success"], false);
        assert_eq!(json["server_terminal_unverified"], true);
        let error = json["error"].as_str().unwrap();
        assert!(error.contains("workspace_ownership_unsettled"));
        assert!(error.contains("local execution settlement is unverified"));
    }

    #[test]
    fn user_interrupt_local_fence_preserves_clean_cancel_and_hard_failure() {
        let root = tempfile::tempdir().unwrap();
        let executor = crate::edge_tools::ToolExecutor::new(root.path());
        assert!(
            astra_tools::workspace_observation::mark_workspace_observation_unsettled(root.path())
        );
        for kind in [
            astra_core::ErrorKind::Cancelled,
            astra_core::ErrorKind::ContractViolation,
        ] {
            let failure = crate::TurnFailure {
                error: "original failure".into(),
                partial: crate::PartialTurnData {
                    failure_kind: Some(kind),
                    partial_text: "retained partial".into(),
                    error_code: (kind != astra_core::ErrorKind::Cancelled)
                        .then(|| "original_code".into()),
                    prompt_tokens: 23,
                    ..Default::default()
                },
            };
            let expected_code = failure.partial.error_code.clone();
            let failure = super::settle_one_shot_user_interrupt_result(
                Err(failure),
                Some(&executor),
                None,
                true,
                &Default::default(),
            )
            .unwrap_err();
            assert!(
                failure
                    .error
                    .starts_with("original failure; workspace_ownership_unsettled")
            );
            assert_eq!(failure.partial.failure_kind, Some(kind));
            assert_eq!(failure.partial.error_code, expected_code);
            assert_eq!(failure.partial.partial_text, "retained partial");
            assert_eq!(failure.partial.prompt_tokens, 23);
        }
    }

    #[test]
    fn user_interrupt_local_fence_recovers_observed_prefix_without_promoting_cancel() {
        let root = tempfile::tempdir().unwrap();
        let executor = crate::edge_tools::ToolExecutor::new(root.path());
        assert!(
            astra_tools::workspace_observation::mark_workspace_observation_unsettled(root.path())
        );
        let state = astra_turn_core::turn_event_sink::IncrementalTurnState::default();
        state.replace_text("observed prefix before text_done");
        let failure = crate::TurnFailure {
            error: "original cancellation".into(),
            partial: crate::PartialTurnData {
                failure_kind: Some(astra_core::ErrorKind::Cancelled),
                prompt_tokens: 9,
                ..Default::default()
            },
        };
        let failure = super::settle_one_shot_user_interrupt_result(
            Err(failure),
            Some(&executor),
            None,
            true,
            &state,
        )
        .unwrap_err();
        assert_eq!(
            failure.partial.failure_kind,
            Some(astra_core::ErrorKind::Cancelled)
        );
        assert_eq!(failure.partial.prompt_tokens, 9);
        assert!(
            failure
                .error
                .starts_with("original cancellation; workspace_ownership_unsettled")
        );
        let json = super::hard_failure_json_output(failure);
        assert_eq!(json["text"], "observed prefix before text_done");
        assert_eq!(json["exit_code"], 3);
        assert_eq!(json["final_state"], "failed");
        assert_eq!(json["server_terminal_unverified"], true);
        assert_eq!(json["success"], false);
    }

    #[test]
    fn user_interrupt_local_fence_keeps_existing_hard_error_prefix_and_metadata() {
        let root = tempfile::tempdir().unwrap();
        let executor = crate::edge_tools::ToolExecutor::new(root.path());
        assert!(
            astra_tools::workspace_observation::mark_workspace_observation_unsettled(root.path())
        );
        let state = astra_turn_core::turn_event_sink::IncrementalTurnState::default();
        state.replace_text("incremental prefix must not replace retained text");
        let metadata = serde_json::json!({"source": "synthetic binding failure"});
        let failure = crate::TurnFailure {
            error: "original contract violation".into(),
            partial: crate::PartialTurnData {
                failure_kind: Some(astra_core::ErrorKind::ContractViolation),
                error_code: Some("original_code".into()),
                error_metadata: Some(metadata.clone()),
                partial_text: "original canonical partial".into(),
                ..Default::default()
            },
        };
        let failure = super::settle_one_shot_user_interrupt_result(
            Err(failure),
            Some(&executor),
            None,
            true,
            &state,
        )
        .unwrap_err();
        assert_eq!(
            failure.partial.failure_kind,
            Some(astra_core::ErrorKind::ContractViolation)
        );
        assert!(
            failure
                .error
                .starts_with("original contract violation; workspace_ownership_unsettled")
        );
        let json = super::hard_failure_json_output(failure);
        assert_eq!(json["text"], "original canonical partial");
        assert_eq!(json["error_code"], "original_code");
        assert_eq!(json["error_metadata"], metadata);
        assert_eq!(json["exit_code"], 3);
        assert_eq!(json["server_terminal_unverified"], true);
    }

    #[test]
    fn user_interrupt_without_local_fence_retains_existing_partial_contract() {
        let root = tempfile::tempdir().unwrap();
        let executor = crate::edge_tools::ToolExecutor::new(root.path());
        for executor in [None, Some(&executor)] {
            let state = astra_turn_core::turn_event_sink::IncrementalTurnState::default();
            let failure = crate::TurnFailure {
                error: "cancelled".into(),
                partial: crate::PartialTurnData {
                    failure_kind: Some(astra_core::ErrorKind::Cancelled),
                    ..Default::default()
                },
            };
            let mut recovered = super::settle_one_shot_user_interrupt_result(
                Err(failure),
                executor,
                None,
                true,
                &state,
            )
            .unwrap();
            super::apply_wall_deadline_interruption(&mut recovered, true);
            assert_eq!(super::compute_exit_code(&recovered), ExitCode::Partial);
            assert!(!recovered.server_terminal_unverified);
            let unchanged = super::settle_one_shot_user_interrupt_result(
                Ok(StreamResult {
                    full_text: "unchanged".into(),
                    ..Default::default()
                }),
                executor,
                None,
                true,
                &state,
            )
            .unwrap();
            assert_eq!(unchanged.full_text, "unchanged");
            for kind in [
                astra_core::ErrorKind::Cancelled,
                astra_core::ErrorKind::ContractViolation,
            ] {
                let failure = crate::TurnFailure {
                    error: "unsettled or hard failure".into(),
                    partial: crate::PartialTurnData {
                        failure_kind: Some(kind),
                        ..Default::default()
                    },
                };
                assert!(
                    super::settle_one_shot_user_interrupt_result(
                        Err(failure),
                        executor,
                        None,
                        kind != astra_core::ErrorKind::Cancelled,
                        &state,
                    )
                    .is_err()
                );
            }
        }
    }

    #[test]
    fn user_interrupt_unfenced_hard_failure_retains_observed_prefix_without_promotion() {
        let state = astra_turn_core::turn_event_sink::IncrementalTurnState::default();
        state.replace_text("observed partial");
        let metadata = serde_json::json!({"source": "original contract failure"});
        for original_text in ["", "original retained partial"] {
            let failure = crate::TurnFailure {
                error: "original contract violation".into(),
                partial: crate::PartialTurnData {
                    failure_kind: Some(astra_core::ErrorKind::ContractViolation),
                    error_code: Some("original_code".into()),
                    error_metadata: Some(metadata.clone()),
                    partial_text: original_text.into(),
                    prompt_tokens: 11,
                    ..Default::default()
                },
            };
            // No local fence or secondary cleanup error: the hard failure
            // still owns the terminal while its visible prefix survives.
            let failure = super::settle_one_shot_user_interrupt_result(
                Err(failure),
                None,
                None,
                true,
                &state,
            )
            .unwrap_err();
            assert_eq!(failure.error, "original contract violation");
            assert_eq!(
                failure.partial.failure_kind,
                Some(astra_core::ErrorKind::ContractViolation)
            );
            let json = super::hard_failure_json_output(failure);
            assert_eq!(
                json["text"],
                if original_text.is_empty() {
                    "observed partial"
                } else {
                    original_text
                }
            );
            assert_eq!(json["error_code"], "original_code");
            assert_eq!(json["error_metadata"], metadata);
            assert_eq!(json["prompt_tokens"], 11);
            assert_eq!(json["exit_code"], 3);
            assert_eq!(json["final_state"], "failed");
            assert_eq!(json["server_terminal_unverified"], true);
            assert_eq!(json["success"], false);
        }
    }

    fn one_shot_cleanup_test_failure(kind: astra_core::ErrorKind) -> crate::TurnFailure {
        crate::TurnFailure {
            error: "original turn failure".into(),
            partial: crate::PartialTurnData {
                failure_kind: Some(kind),
                error_code: (kind == astra_core::ErrorKind::ContractViolation)
                    .then(|| "original_code".into()),
                error_metadata: Some(serde_json::json!({"source": "original failure"})),
                partial_text: "original failure prefix".into(),
                prompt_tokens: 11,
                ..Default::default()
            },
        }
    }

    fn assert_one_shot_cleanup_stays_failed(
        result: Result<StreamResult, crate::TurnFailure>,
        cleanup_settled: bool,
        kind: Option<astra_core::ErrorKind>,
        state: &astra_turn_core::turn_event_sink::IncrementalTurnState,
        causes: &[&str],
    ) {
        assert!(!cleanup_settled);
        // This is the same recovery gate used after the production cleanup
        // boundaries, even when the prior kind was a clean cancellation.
        let failure = super::settle_one_shot_user_interrupt_result(
            result,
            None,
            None,
            cleanup_settled,
            state,
        )
        .unwrap_err();
        assert_eq!(failure.partial.failure_kind, kind);
        for cause in causes {
            assert!(failure.error.contains(cause), "{}", failure.error);
        }
        let json = super::hard_failure_json_output(failure);
        assert_eq!(json["exit_code"], 3);
        assert_eq!(json["final_state"], "failed");
        assert_eq!(json["server_terminal_unverified"], true);
        assert_eq!(json["success"], false);
        if kind.is_some() {
            assert!(
                json["error"]
                    .as_str()
                    .unwrap()
                    .starts_with("original turn failure;")
            );
            assert_eq!(json["text"], "original failure prefix");
            assert_eq!(json["prompt_tokens"], 11);
            assert_eq!(
                json["error_metadata"],
                serde_json::json!({"source": "original failure"})
            );
            if kind == Some(astra_core::ErrorKind::ContractViolation) {
                assert_eq!(json["error_code"], "original_code");
            } else {
                assert!(json["error_code"].is_null());
            }
        } else {
            assert_eq!(json["text"], "observed result prefix");
            assert_eq!(json["prompt_tokens"], 7);
        }
    }

    #[tokio::test]
    async fn interrupts_survive_successful_native_and_writer_cleanup() {
        async fn signal(receiver: tokio::sync::oneshot::Receiver<()>) -> std::io::Result<()> {
            receiver.await.unwrap();
            Ok(())
        }
        for first_signal in [false, true] {
            for event_writer in [false, true] {
                for kind in [
                    None,
                    Some(astra_core::ErrorKind::Cancelled),
                    Some(astra_core::ErrorKind::ContractViolation),
                ] {
                    let started = std::sync::Arc::new(tokio::sync::Notify::new());
                    let finished = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
                    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
                    let (signal_tx, signal_rx) = tokio::sync::oneshot::channel();
                    let (_unsent, pending_rx) = tokio::sync::oneshot::channel();
                    let (first_rx, second_rx) = if first_signal {
                        (signal_rx, pending_rx)
                    } else {
                        (pending_rx, signal_rx)
                    };
                    let first = signal(first_rx);
                    let second = signal(second_rx);
                    tokio::pin!(first, second);
                    let cleanup_started = started.clone();
                    let cleanup_finished = finished.clone();
                    let work = async move {
                        cleanup_started.notify_one();
                        release_rx.await.unwrap();
                        cleanup_finished.store(true, std::sync::atomic::Ordering::SeqCst);
                    };
                    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
                    let cleanup = async {
                        if event_writer {
                            let writer = tokio::spawn(async move {
                                work.await;
                                Ok(())
                            });
                            super::settle_one_shot_stream_event_writer(Some(writer), Some(deadline))
                                .await
                        } else {
                            work.await;
                            Ok(())
                        }
                    };
                    let mut interrupted = false;
                    let mut user_interrupted = !first_signal;
                    let mut deadline = Some(deadline);
                    let observe = super::settle_one_shot_cleanup_observing_interrupt(
                        cleanup,
                        if event_writer {
                            "stream-event writer"
                        } else {
                            "native delivery shutdown"
                        },
                        &mut first,
                        &mut second,
                        &mut user_interrupted,
                        &mut interrupted,
                        &mut deadline,
                    );
                    let signal = async {
                        started.notified().await;
                        signal_tx.send(()).unwrap();
                        release_tx.send(()).unwrap();
                    };
                    let (cleanup, ()) = tokio::join!(observe, signal);
                    cleanup.unwrap();
                    assert!(
                        user_interrupted,
                        "the late signal survives successful cleanup"
                    );
                    assert_eq!(interrupted, !first_signal);
                    assert!(finished.load(std::sync::atomic::Ordering::SeqCst));
                    // The next phase must join without polling the completed signal.
                    super::settle_one_shot_cleanup_observing_interrupt(
                        std::future::ready(Ok(())),
                        "later cleanup",
                        &mut first,
                        &mut second,
                        &mut user_interrupted,
                        &mut interrupted,
                        &mut deadline,
                    )
                    .await
                    .unwrap();
                    let state = astra_turn_core::turn_event_sink::IncrementalTurnState::default();
                    let result = match kind {
                        Some(kind) => Err(one_shot_cleanup_test_failure(kind)),
                        None => Ok(StreamResult {
                            full_text: "observed result prefix".into(),
                            prompt_tokens: 7,
                            ..Default::default()
                        }),
                    };
                    let mut cleanup_settled = true;
                    let cause = if first_signal {
                        "user_interrupted during final cleanup"
                    } else {
                        "second Ctrl+C"
                    };
                    let result = super::apply_one_shot_cleanup_result(
                        result,
                        Err(cause.into()),
                        &state,
                        &mut cleanup_settled,
                    );
                    assert_one_shot_cleanup_stays_failed(
                        result,
                        cleanup_settled,
                        kind,
                        &state,
                        &[cause],
                    );
                }
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn first_interrupt_during_cleanup_bounds_the_original_wait() {
        let started = tokio::time::Instant::now();
        let first = std::future::ready(Ok::<(), std::io::Error>(()));
        let second = std::future::pending::<std::io::Result<()>>();
        tokio::pin!(first, second);
        let mut user_interrupted = false;
        let mut second_interrupted = false;
        let mut deadline = None;
        let failure = super::settle_one_shot_cleanup_observing_interrupt(
            std::future::pending(),
            "native delivery shutdown",
            &mut first,
            &mut second,
            &mut user_interrupted,
            &mut second_interrupted,
            &mut deadline,
        )
        .await
        .unwrap_err();
        assert!(user_interrupted);
        assert!(!second_interrupted);
        assert_eq!(deadline, Some(started + std::time::Duration::from_secs(10)));
        assert_eq!(tokio::time::Instant::now(), deadline.unwrap());
        assert!(failure.contains("native delivery shutdown did not settle"));
        // A completed cleanup is still a fact even when the budget is spent.
        super::settle_one_shot_cleanup_observing_interrupt(
            std::future::ready(Ok(())),
            "already joined writer",
            &mut first,
            &mut second,
            &mut user_interrupted,
            &mut second_interrupted,
            &mut deadline,
        )
        .await
        .unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn one_shot_native_shutdown_timeout_preserves_prior_failure_and_cleanup_veto() {
        for kind in [
            None,
            Some(astra_core::ErrorKind::Cancelled),
            Some(astra_core::ErrorKind::ContractViolation),
        ] {
            let state = astra_turn_core::turn_event_sink::IncrementalTurnState::default();
            state.replace_text("incremental prefix cannot replace existing text");
            let input = match kind {
                None => Ok(StreamResult {
                    full_text: "observed result prefix".into(),
                    prompt_tokens: 7,
                    ..Default::default()
                }),
                Some(kind) => Err(one_shot_cleanup_test_failure(kind)),
            };
            if kind == Some(astra_core::ErrorKind::Cancelled) {
                assert!(input.as_ref().unwrap_err().is_clean_local_cancel());
            }
            let first = std::future::pending::<std::io::Result<()>>();
            let second = std::future::pending::<std::io::Result<()>>();
            tokio::pin!(first, second);
            let mut user_interrupted = true;
            let mut second_interrupted = false;
            let mut deadline =
                Some(tokio::time::Instant::now() + std::time::Duration::from_secs(5));
            let shutdown = super::settle_one_shot_cleanup_observing_interrupt(
                std::future::pending(),
                "native delivery shutdown",
                &mut first,
                &mut second,
                &mut user_interrupted,
                &mut second_interrupted,
                &mut deadline,
            )
            .await;
            let mut cleanup_settled = true;
            let result =
                super::apply_one_shot_cleanup_result(input, shutdown, &state, &mut cleanup_settled);
            // A later successful cleanup cannot erase the earlier timeout veto.
            let result =
                super::apply_one_shot_cleanup_result(result, Ok(()), &state, &mut cleanup_settled);
            let writer = tokio::spawn(async {
                Err::<(), _>(std::io::Error::from_raw_os_error(libc::ENOSPC))
            });
            let writer_result =
                super::settle_one_shot_stream_event_writer(Some(writer), None).await;
            let result = super::apply_one_shot_cleanup_result(
                result,
                writer_result,
                &state,
                &mut cleanup_settled,
            );
            assert_one_shot_cleanup_stays_failed(
                result,
                cleanup_settled,
                kind,
                &state,
                &[
                    "native delivery shutdown did not settle",
                    "stream-event file write failed",
                ],
            );
        }
    }

    #[tokio::test]
    async fn one_shot_event_writer_failure_preserves_prior_failure_and_cleanup_veto() {
        for kind in [
            None,
            Some(astra_core::ErrorKind::Cancelled),
            Some(astra_core::ErrorKind::ContractViolation),
        ] {
            let state = astra_turn_core::turn_event_sink::IncrementalTurnState::default();
            let writer = tokio::spawn(async {
                Err::<(), _>(std::io::Error::from_raw_os_error(libc::ENOSPC))
            });
            let writer_result =
                super::settle_one_shot_stream_event_writer(Some(writer), None).await;
            let mut cleanup_settled = true;
            let input = match kind {
                None => Ok(StreamResult {
                    full_text: "observed result prefix".into(),
                    prompt_tokens: 7,
                    ..Default::default()
                }),
                Some(kind) => Err(one_shot_cleanup_test_failure(kind)),
            };
            let result = super::apply_one_shot_cleanup_result(
                input,
                writer_result,
                &state,
                &mut cleanup_settled,
            );
            assert_one_shot_cleanup_stays_failed(
                result,
                cleanup_settled,
                kind,
                &state,
                &["stream-event file write failed"],
            );
        }
    }

    #[tokio::test]
    async fn one_shot_cleanup_failure_prevents_settled_stdout_success() {
        let state = astra_turn_core::turn_event_sink::IncrementalTurnState::default();
        state.replace_text("observed prefix");
        let failure = crate::TurnFailure {
            error: "stdout closed".into(),
            partial: crate::PartialTurnData {
                output_transport_failure: Some(
                    crate::cli::stream::streaming_types::OutputTransportFailure::Closed,
                ),
                ..Default::default()
            },
        };
        assert!(super::one_shot_stdout_closure_is_settled(
            &failure, true, true, None, None
        ));
        let writer =
            tokio::spawn(async { Err::<(), _>(std::io::Error::from_raw_os_error(libc::ENOSPC)) });
        let writer_result = super::settle_one_shot_stream_event_writer(Some(writer), None).await;
        let mut cleanup_settled = true;
        let failure = super::apply_one_shot_cleanup_result(
            Err(failure),
            writer_result,
            &state,
            &mut cleanup_settled,
        )
        .unwrap_err();
        assert!(!super::one_shot_stdout_closure_is_settled(
            &failure,
            true,
            cleanup_settled,
            None,
            None
        ));
        assert_eq!(failure.partial.partial_text, "observed prefix");
        assert!(
            failure
                .error
                .starts_with("stdout closed; stream-event file write failed")
        );
    }

    fn accepted_failed_run() -> crate::TurnFailure {
        crate::TurnFailure {
            error: "provider stream stopped".into(),
            partial: crate::PartialTurnData {
                run_id: Some("failed-root".into()),
                failure_kind: Some(astra_core::ErrorKind::StreamTransport),
                observed_run_terminal: Some(astra_turn_core::chat_turn_sse_dispatch::DurableRunTerminal {
                    llm_rounds: None,
                    tool_ledger: None,
                    canonical_context_cursor: None,
                    last_request_context: None,
                    run_id: "failed-root".into(), owner_generation: Some(4),
                    status: astra_turn_core::chat_turn_sse_dispatch::DurableRunTerminalStatus::Failed,
                    error: Some("provider stream stopped".into()),
                    error_kind: Some(astra_core::ErrorKind::StreamTransport),
                    recovery_block: None,
                    interruption: None,
                }),
                partial_text: "  real partial bytes\n".into(),
                partial_text_model_item_id: Some("partial-model-item".into()),
                qualified_usage: Some(astra_turn_types::CanonicalTokenUsage::new(Some(17), None, None, Some(3)).unwrap()),
                prompt_tokens: 17, completion_tokens: 3,
                interruption: Some(serde_json::json!({"kind":"stream_transport","resumable":true})),
                ..Default::default()
            },
        }
    }

    #[test]
    fn failed_terminal_stays_failed_with_observed_identity_and_unknown_usage_lanes() {
        let failure = accepted_failed_run();
        assert!(!failure.is_clean_local_cancel());
        let json = super::hard_failure_json_output(failure);
        assert_eq!(json["final_state"], "failed");
        assert_eq!(json["exit_code"], 3);
        assert_eq!(json["success"], false);
        assert_eq!(json["server_terminal_authoritative"], true);
        assert_eq!(json["server_terminal_unverified"], false);
        assert_eq!(json["text"], "  real partial bytes\n");
        assert_eq!(json["model_item_id"], "partial-model-item");
        assert_eq!(
            json["qualified_usage"],
            serde_json::json!({"input_tokens":17,"output_tokens":3})
        );
        assert!(
            json["cache"]["hit"].is_null(),
            "unknown cache reads are not a measured miss: {json}"
        );
        assert!(json["llm_rounds"].is_null());
        assert!(json["local_continuation"].is_null());
    }

    #[test]
    fn cache_hit_reports_observed_hits_complete_zero_and_unknown_reads() {
        for (read, missing, expected) in [
            (None, 0, serde_json::Value::Null),
            (Some(0), 0, serde_json::json!(false)),
            (Some(0), 1, serde_json::Value::Null),
            (Some(7), 1, serde_json::json!(true)),
        ] {
            let mut failure = accepted_failed_run();
            failure.partial.qualified_usage = Some(
                astra_turn_types::CanonicalTokenUsage::new(Some(17), read, None, Some(3)).unwrap(),
            );
            failure.partial.cache_read_tokens = read.unwrap_or(0);
            failure.partial.token_usage_coverage =
                astra_turn_core::chat_turn_sse_dispatch::TokenUsageCoverage {
                    attempts: 1 + missing,
                    provider_reported: 1,
                    unavailable: missing,
                };
            let output = super::hard_failure_json_output(failure);
            assert_eq!(output["cache"]["hit"], expected, "{output}");
            assert_eq!(output["cache"]["read_tokens"], read.unwrap_or(0));
        }
    }

    #[test]
    fn callback_failure_json_keeps_typed_callback_and_root_observation() {
        let mut failure = accepted_failed_run();
        failure.error = "root failed; callback request=req-a was unconfirmed".into();
        failure.partial.callback_failure = Some(astra_core::ClassifiedError::new(
            astra_core::ErrorKind::Auth,
            "callback auth failed",
        ));
        failure.partial.interruption = Some(serde_json::json!({
            "kind":"interrupted", "resume_action":"requires_intervention"
        }));
        let output = super::hard_failure_json_output(failure);
        assert_eq!(output["callback_error_kind"], "auth");
        assert_eq!(output["server_terminal_observation"]["status"], "failed");
        assert_eq!(
            output["server_terminal_observation"]["run_id"],
            "failed-root"
        );
        assert_eq!(
            output["interruption"]["resume_action"],
            "requires_intervention"
        );
        assert!(output["error"].as_str().unwrap().contains("req-a"));
        assert_eq!(output["server_terminal_authoritative"], false);
    }

    #[test]
    fn failed_remote_run_does_not_invent_tool_result_classes() {
        for (count, outcomes) in [
            (0, None),
            (1, None),
            (4, None),
            (4, Some(Default::default())),
        ] {
            let mut failure = accepted_failed_run();
            failure.partial.tool_calls_count = count;
            failure.partial.tool_outcomes = outcomes;
            let json = super::hard_failure_json_output(failure);
            assert_eq!(json["tool_calls_count"], count);
            assert_eq!(json["tool_result_class_counts"], serde_json::json!({}));
        }
    }

    #[test]
    fn local_failure_owner_revokes_failed_terminal_projection_without_losing_observations() {
        let mut settled = true;
        let failure = super::apply_one_shot_cleanup_result(
            Err(accepted_failed_run()),
            Err("local output writer failed".into()),
            &Default::default(),
            &mut settled,
        )
        .unwrap_err();
        assert!(!settled);
        assert!(failure.partial.observed_run_terminal.is_none());
        let mut callback_failure = accepted_failed_run();
        callback_failure.partial.callback_failure = Some(astra_core::ClassifiedError::new(
            astra_core::ErrorKind::Unknown,
            "callback failed",
        ));
        let mut callback_settled = true;
        let callback_failure = super::apply_one_shot_cleanup_result(
            Err(callback_failure),
            Err("local output writer failed".into()),
            &Default::default(),
            &mut callback_settled,
        )
        .unwrap_err();
        assert!(!callback_settled);
        assert!(callback_failure.partial.observed_run_terminal.is_some());
        let json = super::hard_failure_json_output(failure);
        assert_eq!(json["server_terminal_authoritative"], false);
        assert_eq!(json["server_terminal_unverified"], true);
        assert_eq!(json["text"], "  real partial bytes\n");
        assert_eq!(json["model_item_id"], "partial-model-item");
        assert!(
            json["error"]
                .as_str()
                .unwrap()
                .contains("local output writer failed")
        );
    }

    #[test]
    fn one_shot_root_drain_failure_preserves_original_partial_classification() {
        let state = astra_turn_core::turn_event_sink::IncrementalTurnState::default();
        let kind = Some(astra_core::ErrorKind::ContractViolation);
        let interruption = serde_json::json!({
            "kind": "execution_incomplete", "resumable": true, "reason": "original reason",
        });
        let mut prior = one_shot_cleanup_test_failure(astra_core::ErrorKind::ContractViolation);
        prior.partial.interruption = Some(interruption.clone());
        let mut cleanup_settled = true;
        let result = super::apply_one_shot_cleanup_result(
            Err(prior),
            Err("request interrupted without root execution settlement".into()),
            &state,
            &mut cleanup_settled,
        );
        let failure = result.unwrap_err();
        assert_eq!(failure.partial.interruption, Some(interruption));
        assert_one_shot_cleanup_stays_failed(
            Err(failure),
            cleanup_settled,
            kind,
            &state,
            &["request interrupted without root execution settlement"],
        );
    }

    #[test]
    fn exit_code_success_on_empty_result() {
        let sr = empty_stream_result();
        assert_eq!(compute_exit_code(&sr), ExitCode::Success);
    }

    #[test]
    fn one_shot_user_interrupt_keeps_callback_failure_and_origin() {
        let state = astra_turn_core::turn_event_sink::IncrementalTurnState::default();
        let mut failure = one_shot_cleanup_test_failure(astra_core::ErrorKind::Auth);
        failure.error = "callback req-child rejected with 401".into();
        failure.partial.callback_failure = Some(astra_core::ClassifiedError::new(
            astra_core::ErrorKind::Auth,
            "callback auth failed",
        ));
        let failure =
            super::settle_one_shot_user_interrupt_result(Err(failure), None, None, true, &state)
                .unwrap_err();
        assert_eq!(
            failure.partial.failure_kind,
            Some(astra_core::ErrorKind::Cancelled)
        );
        assert_eq!(
            failure
                .partial
                .callback_failure
                .as_ref()
                .map(|failure| failure.kind),
            Some(astra_core::ErrorKind::Auth)
        );
        assert!(failure.error.contains("user interrupted"));
        assert!(failure.error.contains("req-child"));
        let json = super::hard_failure_json_output(failure);
        assert_eq!(json["callback_error_kind"], "auth");
        assert_eq!(json["interruption"]["kind"], "user_cancelled");
        assert!(
            json["interruption"]
                .to_string()
                .contains("requires_intervention")
        );
    }

    #[test]
    fn one_shot_user_interrupt_and_wall_deadline_preserve_prefix_for_the_cancelled_root() {
        use astra_turn_core::chat_turn_sse_dispatch::durable_run_terminal_from_event;

        let state = astra_turn_core::turn_event_sink::IncrementalTurnState::default();
        state.set_run_id("root".into());
        state.append_text("observed prefix");
        for (receipt_run, callback_failed, recover) in [
            ("root", false, true),
            ("other", false, false),
            ("root", true, false),
        ] {
            for user_interrupt in [true, false] {
                let mut failure = one_shot_cleanup_test_failure(astra_core::ErrorKind::Cancelled);
                failure.partial.run_id = Some("root".into());
                failure.partial.callback_failure = callback_failed.then(|| {
                    astra_core::ClassifiedError::new(
                        astra_core::ErrorKind::Unknown,
                        "callback failed",
                    )
                });
                failure.partial.observed_run_terminal =
                    durable_run_terminal_from_event(&serde_json::json!({
                        "type": "run_finished", "status": "cancelled",
                        "run_id": receipt_run, "owner_generation": 1,
                    }))
                    .unwrap();
                let result = if user_interrupt {
                    super::settle_one_shot_user_interrupt_result(
                        Err(failure),
                        None,
                        None,
                        true,
                        &state,
                    )
                } else {
                    super::recover_wall_deadline_clean_cancel(Err(failure), true, &state)
                };
                if recover {
                    assert_eq!(result.unwrap().full_text, "observed prefix");
                } else {
                    assert!(result.is_err());
                }
            }
        }
    }

    #[test]
    fn wall_deadline_drain_keeps_callback_and_other_hard_failures() {
        let state = astra_turn_core::turn_event_sink::IncrementalTurnState::default();
        let mut callback = one_shot_cleanup_test_failure(astra_core::ErrorKind::Cancelled);
        callback.error = "callback req-child rejected with 401".into();
        callback.partial.callback_failure = Some(astra_core::ClassifiedError::new(
            astra_core::ErrorKind::Auth,
            "callback auth failed",
        ));
        let retained =
            super::recover_wall_deadline_clean_cancel(Err(callback), true, &state).unwrap_err();
        assert!(retained.error.contains("req-child"));
        assert_eq!(
            retained
                .partial
                .callback_failure
                .as_ref()
                .map(|failure| failure.kind),
            Some(astra_core::ErrorKind::Auth)
        );

        let failure = one_shot_cleanup_test_failure(astra_core::ErrorKind::ContractViolation);
        assert!(super::recover_wall_deadline_clean_cancel(Err(failure), true, &state).is_err());
        let clean = || one_shot_cleanup_test_failure(astra_core::ErrorKind::Cancelled);
        assert!(super::recover_wall_deadline_clean_cancel(Err(clean()), false, &state).is_err());
        assert!(super::recover_wall_deadline_clean_cancel(Err(clean()), true, &state).is_ok());
    }

    #[test]
    fn wall_deadline_is_a_typed_partial_even_with_no_terminal_server_frame() {
        let mut sr = empty_stream_result();
        apply_wall_deadline_interruption(&mut sr, false);

        assert_eq!(sr.final_state, "interrupted");
        assert_eq!(
            sr.interruption_kind.as_deref(),
            Some("execution_incomplete")
        );
        assert!(sr.server_terminal_unverified);
        assert!(!sr.full_text.is_empty());
        assert_eq!(compute_exit_code(&sr), ExitCode::Partial);
        assert_eq!(
            sr.interruption
                .as_ref()
                .and_then(|value| value.get("reason"))
                .and_then(serde_json::Value::as_str),
            Some("request_wall_deadline_reached")
        );
    }

    #[tokio::test]
    async fn one_shot_stream_event_writer_propagates_enospc_with_and_without_deadline() {
        let expected = std::io::Error::from_raw_os_error(libc::ENOSPC).to_string();
        for terminal_deadline in [
            None,
            Some(tokio::time::Instant::now() + std::time::Duration::from_secs(1)),
        ] {
            let writer = tokio::spawn(async {
                Err::<(), _>(std::io::Error::from_raw_os_error(libc::ENOSPC))
            });

            let error = settle_one_shot_stream_event_writer(Some(writer), terminal_deadline)
                .await
                .expect_err("an explicitly requested stream-event sink must not fail silently");

            assert_eq!(error, format!("stream-event file write failed: {expected}"));
        }
    }

    #[tokio::test]
    async fn one_shot_stream_event_writer_accepts_disabled_and_successful_sinks() {
        settle_one_shot_stream_event_writer(None, None)
            .await
            .expect("a disabled stream-event sink has nothing to settle");

        let writer = tokio::spawn(async { Ok(()) });
        settle_one_shot_stream_event_writer(
            Some(writer),
            Some(tokio::time::Instant::now() + std::time::Duration::from_secs(1)),
        )
        .await
        .expect("a successful stream-event sink must preserve command success");
    }

    #[test]
    fn wall_deadline_keeps_a_small_terminal_serialization_margin() {
        assert_eq!(
            WALL_DEADLINE_SERVER_TERMINAL_SETTLE_MARGIN,
            std::time::Duration::from_secs(5)
        );
        assert!(
            WALL_DEADLINE_SERVER_TERMINAL_SETTLE_MARGIN < std::time::Duration::from_secs(70),
            "terminal settlement must leave time for final CLI serialization"
        );
        assert_eq!(
            WALL_BUDGET_REQUEST_SAFETY_MARGIN,
            std::time::Duration::from_secs(2),
            "request admission needs a small margin beyond terminal settlement"
        );
    }

    #[test]
    fn wall_deadline_preserves_a_verified_server_terminal_state() {
        let mut sr = empty_stream_result();

        apply_wall_deadline_interruption(&mut sr, true);

        assert_eq!(sr.final_state, "interrupted");
        assert!(!sr.server_terminal_unverified);
    }

    #[test]
    fn wall_deadline_remains_partial_when_settlement_cancelled_the_last_tool() {
        let mut sr = empty_stream_result();
        sr.tool_call_records
            .push(astra_services::session_journal::ToolCallRecord {
                ok: false,
                exit_semantics: Some("cancelled".to_string()),
                disposition: Some(astra_services::session_journal::ToolCallDisposition::Executed),
                ..Default::default()
            });

        apply_wall_deadline_interruption(&mut sr, false);

        assert_eq!(compute_exit_code(&sr), ExitCode::Partial);
    }

    #[test]
    fn wall_deadline_snapshot_preserves_run_usage_text_and_partial_coverage() {
        let snapshot = astra_turn_core::turn_event_sink::TurnIncrementalSnapshot {
            prompt_tokens: 123,
            completion_tokens: 45,
            cache_read_tokens: 67,
            cache_creation_tokens: 8,
            llm_rounds: Some(4),
            tool_calls_count: 201,
            token_usage_coverage: astra_turn_core::chat_turn_sse_dispatch::TokenUsageCoverage {
                attempts: 4,
                provider_reported: 3,
                unavailable: 1,
            },
            partial_text: "partial answer".to_string(),
            tool_call_records: vec![Default::default()],
            tools_used: vec!["bash".to_string()],
            session_id: Some("session-1".to_string()),
            run_id: Some("run-1".to_string()),
        };

        let sr = stream_result_from_incremental_snapshot(snapshot);
        assert_eq!(sr.session_id.as_deref(), Some("session-1"));
        assert_eq!(sr.run_id.as_deref(), Some("run-1"));
        assert_eq!(sr.prompt_tokens, 123);
        assert_eq!(sr.completion_tokens, 45);
        assert_eq!(sr.full_text, "partial answer");
        assert_eq!(sr.tool_calls_count, 201);
        assert_eq!(sr.llm_rounds, Some(4));
        assert_eq!(sr.token_usage_coverage.attempts, 4);
        assert_eq!(sr.token_usage_coverage.provider_reported, 3);
        assert!(sr.tool_record_coverage_partial);
    }

    #[test]
    fn server_terminal_authority_overrides_stale_local_failure() {
        let mut sr = empty_stream_result();
        sr.server_terminal_authoritative = true;
        sr.tool_call_records
            .push(astra_services::session_journal::ToolCallRecord {
                name: "bash".to_string(),
                ok: false,
                result_class: Some("execution_error".to_string()),
                ..Default::default()
            });

        assert_eq!(compute_exit_code(&sr), ExitCode::Success);
        assert_eq!(
            super::completion_disposition(&sr, ExitCode::Success),
            "completed"
        );

        sr.server_terminal_unverified = true;
        assert_eq!(
            super::completion_disposition(&sr, ExitCode::Success),
            "responded_unverified"
        );
    }

    #[test]
    fn exit_code_persistence_error_on_successful_turn_with_durability_failure() {
        let mut sr = empty_stream_result();
        sr.session_persistence_error = Some("failed to append one-shot journal events".into());
        assert_eq!(compute_exit_code(&sr), ExitCode::PersistenceError);
    }

    #[test]
    fn exit_code_partial_on_interrupted_turn_without_harder_failure() {
        let mut sr = empty_stream_result();
        sr.final_state = "interrupted".into();
        sr.interruption_kind = Some("budget_exhausted".into());
        assert_eq!(compute_exit_code(&sr), ExitCode::Partial);
    }

    #[test]
    fn exit_code_persistence_error_overrides_partial_turn() {
        let mut sr = empty_stream_result();
        sr.final_state = "interrupted".into();
        sr.interruption_kind = Some("budget_exhausted".into());
        sr.session_persistence_error = Some("journal append failed".into());
        assert_eq!(compute_exit_code(&sr), ExitCode::PersistenceError);
    }

    #[test]
    fn exit_code_persistence_error_overrides_interrupted_tool_failure() {
        let mut sr = empty_stream_result();
        sr.final_state = "interrupted".into();
        sr.interruption_kind = Some("execution_incomplete".into());
        sr.session_persistence_error = Some("failed to append one-shot journal events".into());
        sr.tool_call_records
            .push(astra_services::session_journal::ToolCallRecord {
                name: "Bash".to_string(),
                ok: false,
                ms: 100,
                error: Some("exit code 1".to_string()),
                ..Default::default()
            });
        assert_eq!(compute_exit_code(&sr), ExitCode::PersistenceError);
    }

    #[test]
    fn exit_code_tool_failure_on_failed_tool() {
        let mut sr = empty_stream_result();
        sr.tool_call_records
            .push(astra_services::session_journal::ToolCallRecord {
                name: "Bash".to_string(),
                ok: false,
                ms: 100,
                error: Some("exit code 1".to_string()),
                input_bytes: None,
                output_bytes: None,
                args_preview: None,
                result_preview: None,
                file_path: None,
                surgically_removed: None,
                original_tool_name: None,
                ..Default::default()
            });
        assert_eq!(compute_exit_code(&sr), ExitCode::ToolFailure);
    }

    #[test]
    fn exit_code_reports_delivery_failure_after_successful_command() {
        let mut sr = empty_stream_result();
        sr.tool_call_records
            .push(astra_services::session_journal::ToolCallRecord {
                name: "bash".to_string(),
                ok: false,
                execution_ok: Some(true),
                exit_semantics: Some("success".to_string()),
                ..Default::default()
            });
        assert_eq!(compute_exit_code(&sr), ExitCode::ToolFailure);
    }

    #[test]
    fn completed_model_response_is_not_overridden_by_an_earlier_delivery_failure() {
        let mut sr = empty_stream_result();
        sr.full_text = "I verified the output.".into();
        sr.tool_call_records
            .push(astra_services::session_journal::ToolCallRecord {
                name: "write_file".into(),
                ok: false,
                execution_ok: Some(true),
                ..Default::default()
            });
        assert_eq!(compute_exit_code(&sr), ExitCode::Success);
        assert_eq!(
            super::one_shot_completion_warning(&sr, ExitCode::Success),
            None
        );

        sr.final_state = "interrupted".into();
        assert_eq!(compute_exit_code(&sr), ExitCode::Partial);
    }

    #[test]
    fn read_delivery_failure_does_not_block_an_alternative_observation() {
        let mut sr = empty_stream_result();
        sr.tool_call_records
            .push(astra_services::session_journal::ToolCallRecord {
                name: "read_file".into(),
                ok: false,
                execution_ok: Some(true),
                args_full: Some(r#"{"path":"one.txt"}"#.into()),
                ..Default::default()
            });
        sr.tool_call_records
            .push(astra_services::session_journal::ToolCallRecord {
                name: "read_file".into(),
                ok: true,
                args_full: Some(r#"{"path":"two.txt"}"#.into()),
                ..Default::default()
            });
        assert_eq!(compute_exit_code(&sr), ExitCode::Success);
        assert_eq!(
            super::one_shot_completion_warning(&sr, ExitCode::Success),
            None
        );

        // A lost mutation outcome cannot be recovered by an unrelated read.
        sr.tool_call_records[0].name = "write_file".into();
        assert_eq!(compute_exit_code(&sr), ExitCode::ToolFailure);
        assert!(
            super::one_shot_completion_warning(&sr, ExitCode::ToolFailure)
                .unwrap()
                .contains("result could not be saved or delivered")
        );

        // The server's terminal state supersedes stale local tool records.
        sr.server_terminal_authoritative = true;
        assert_eq!(compute_exit_code(&sr), ExitCode::Success);
        assert_eq!(
            super::one_shot_completion_warning(&sr, ExitCode::Success),
            None
        );
    }

    fn tool_call_record(
        name: &str,
        ok: bool,
        error: Option<&str>,
        exit_semantics: Option<&str>,
    ) -> astra_services::session_journal::ToolCallRecord {
        astra_services::session_journal::ToolCallRecord {
            name: name.to_string(),
            ok,
            ms: 100,
            error: error.map(str::to_string),
            exit_semantics: exit_semantics.map(str::to_string),
            ..Default::default()
        }
    }

    #[test]
    fn exit_code_success_on_empty_result_semantics() {
        let mut sr = empty_stream_result();
        sr.tool_call_records.push(tool_call_record(
            "Bash",
            false,
            Some("grep returned 1"),
            Some("empty_result"),
        ));
        assert_eq!(compute_exit_code(&sr), ExitCode::Success);
    }

    #[test]
    fn exit_code_success_on_domain_negative_semantics() {
        let mut sr = empty_stream_result();
        sr.tool_call_records.push(tool_call_record(
            "Bash",
            false,
            Some("cargo test returned 1"),
            Some("domain_negative"),
        ));
        assert_eq!(compute_exit_code(&sr), ExitCode::Success);
    }

    #[test]
    fn exit_code_tool_failure_on_execution_error_semantics() {
        let mut sr = empty_stream_result();
        sr.tool_call_records.push(tool_call_record(
            "Bash",
            false,
            Some("command not found"),
            Some("execution_error"),
        ));
        assert_eq!(compute_exit_code(&sr), ExitCode::ToolFailure);
    }

    #[test]
    fn exit_code_ignores_failed_read_only_process_probe() {
        let mut sr = empty_stream_result();
        sr.tool_call_records
            .push(astra_services::session_journal::ToolCallRecord {
                name: "bash".into(),
                ok: false,
                args_full: Some(serde_json::json!({"command": "lsof -p 1"}).to_string()),
                result_class: Some("execution_error".into()),
                error: Some("permission denied".into()),
                ..Default::default()
            });

        assert_eq!(
            compute_exit_code(&sr),
            ExitCode::Success,
            "an expected diagnostic probe failure must not fail the CLI turn"
        );
    }

    #[test]
    fn exit_code_unknown_semantics_falls_back_to_legacy_failure() {
        let mut sr = empty_stream_result();
        sr.tool_call_records.push(tool_call_record(
            "Bash",
            false,
            Some("unknown failure"),
            Some("mystery_status"),
        ));
        assert_eq!(compute_exit_code(&sr), ExitCode::ToolFailure);
    }

    #[test]
    fn exit_code_success_when_execution_error_is_followed_by_domain_negative() {
        let mut sr = empty_stream_result();
        sr.tool_call_records.push(tool_call_record(
            "Bash",
            false,
            Some("permission denied"),
            Some("execution_error"),
        ));
        sr.tool_call_records.push(tool_call_record(
            "Bash",
            false,
            Some("git diff reported changes"),
            Some("domain_negative"),
        ));
        assert_eq!(compute_exit_code(&sr), ExitCode::Success);
    }

    #[test]
    fn strong_behavior_advisory_does_not_override_tool_failure() {
        let mut sr = empty_stream_result();
        sr.tool_call_records
            .push(astra_services::session_journal::ToolCallRecord {
                name: "Bash".to_string(),
                ok: false,
                ms: 100,
                error: None,
                input_bytes: None,
                output_bytes: None,
                args_preview: None,
                result_preview: None,
                file_path: None,
                surgically_removed: None,
                original_tool_name: None,
                ..Default::default()
            });
        sr.verdict_events.push(VerdictEvent {
            turn: 1,
            severity: "critical".to_string(),
            injections: vec![],
            avoid_tools: vec![],
            health_avoidance_tools: vec![],
            advisory_threshold_reached: true,
            nudge_count: 0,
            interaction_mode: "prompt".to_string(),
            total_errors: 3,
            health_avoidance_count: 0,
            recent_error_pressure: 0,
            recent_timeout_pressure: 0,
            total_timeouts: 0,
            timeout_dominant_tools: vec![],
            total_cache_hits: 0,
            flaky_count: 0,
        });
        assert_eq!(compute_exit_code(&sr), ExitCode::ToolFailure);
    }

    #[test]
    fn exit_code_success_when_all_tools_ok() {
        let mut sr = empty_stream_result();
        sr.tool_call_records
            .push(astra_services::session_journal::ToolCallRecord {
                name: "Read".to_string(),
                ok: true,
                ms: 50,
                error: None,
                input_bytes: None,
                output_bytes: None,
                args_preview: None,
                result_preview: None,
                file_path: None,
                surgically_removed: None,
                original_tool_name: None,
                ..Default::default()
            });
        sr.tool_call_records
            .push(astra_services::session_journal::ToolCallRecord {
                name: "Edit".to_string(),
                ok: true,
                ms: 80,
                error: None,
                input_bytes: None,
                output_bytes: None,
                args_preview: None,
                result_preview: None,
                file_path: None,
                surgically_removed: None,
                original_tool_name: None,
                ..Default::default()
            });
        assert_eq!(compute_exit_code(&sr), ExitCode::Success);
    }

    #[test]
    fn exit_code_success_same_tool_retry() {
        let mut sr = empty_stream_result();
        // bash fails first
        sr.tool_call_records
            .push(astra_services::session_journal::ToolCallRecord {
                name: "Bash".to_string(),
                ok: false,
                ms: 50,
                error: Some("exit 1".to_string()),
                ..Default::default()
            });
        // agent retries bash successfully
        sr.tool_call_records
            .push(astra_services::session_journal::ToolCallRecord {
                name: "Bash".to_string(),
                ok: true,
                ms: 80,
                ..Default::default()
            });
        assert_eq!(compute_exit_code(&sr), ExitCode::Success);
    }

    #[test]
    fn exit_code_success_cross_tool_recovery() {
        let mut sr = empty_stream_result();
        // write_file fails (sandbox denied)
        sr.tool_call_records
            .push(astra_services::session_journal::ToolCallRecord {
                name: "write_file".to_string(),
                ok: false,
                ms: 30,
                error: Some("SANDBOX_DENIED".to_string()),
                ..Default::default()
            });
        // agent self-corrects by using bash instead
        sr.tool_call_records
            .push(astra_services::session_journal::ToolCallRecord {
                name: "Bash".to_string(),
                ok: true,
                ms: 100,
                ..Default::default()
            });
        assert_eq!(compute_exit_code(&sr), ExitCode::Success);
    }

    #[test]
    fn exit_code_failure_when_last_call_fails() {
        let mut sr = empty_stream_result();
        sr.tool_call_records
            .push(astra_services::session_journal::ToolCallRecord {
                name: "Bash".to_string(),
                ok: true,
                ms: 50,
                ..Default::default()
            });
        sr.tool_call_records
            .push(astra_services::session_journal::ToolCallRecord {
                name: "Bash".to_string(),
                ok: false,
                ms: 100,
                error: Some("exit 1".to_string()),
                ..Default::default()
            });
        assert_eq!(compute_exit_code(&sr), ExitCode::ToolFailure);
    }

    #[test]
    fn exit_code_success_with_behavior_advisory() {
        let mut sr = empty_stream_result();
        sr.verdict_events.push(VerdictEvent {
            turn: 1,
            severity: "warning".to_string(),
            injections: vec![],
            avoid_tools: vec![],
            health_avoidance_tools: vec![],
            advisory_threshold_reached: false,
            nudge_count: 1,
            interaction_mode: "prompt".to_string(),
            total_errors: 1,
            health_avoidance_count: 0,
            recent_error_pressure: 0,
            recent_timeout_pressure: 0,
            total_timeouts: 0,
            timeout_dominant_tools: vec![],
            total_cache_hits: 0,
            flaky_count: 0,
        });
        assert_eq!(compute_exit_code(&sr), ExitCode::Success);
    }
}

#[cfg(test)]
mod final_json_output_tests {
    use super::{
        ExitCode, StreamResult, final_json_output_with_context, final_stream_json_result,
        hard_failure_json_output,
    };

    #[test]
    fn interrupted_json_preserves_context_save_observation() {
        for observed in [Some(true), Some(false), None] {
            let mut result = StreamResult::default();
            result.interruption = Some(serde_json::json!({"context_not_saved": observed}));
            let output = final_json_output_with_context(&result, ExitCode::Partial, None, None);
            assert_eq!(output["context_not_saved"], serde_json::json!(observed));
        }
    }

    #[test]
    fn failed_json_preserves_context_save_observation() {
        for observed in [Some(true), Some(false), None] {
            let output = hard_failure_json_output(crate::TurnFailure {
                error: "cancelled during cleanup".into(),
                partial: crate::PartialTurnData {
                    cancel_context_not_saved: Some(observed),
                    ..Default::default()
                },
            });
            assert_eq!(output["context_not_saved"], serde_json::json!(observed));
        }
    }

    #[test]
    fn stronger_cancelled_context_observation_wins_but_conflicts_are_unknown() {
        use super::merge_cancelled_context_observations as merge;
        assert_eq!(merge(None, Some(true)), Some(true));
        assert_eq!(merge(Some(false), None), Some(false));
        assert_eq!(merge(Some(true), Some(false)), None);
        assert_eq!(merge(None, None), None);
        let failure = crate::TurnFailure {
            error: "cancelled".into(),
            partial: crate::PartialTurnData {
                run_id: Some("root".into()),
                cancel_context_not_saved: Some(Some(true)),
                ..Default::default()
            },
        };
        assert_eq!(
            super::merge_cancelled_context_for_run(None, "root", &failure),
            Some(true)
        );
        assert_eq!(
            super::merge_cancelled_context_for_run(None, "child", &failure),
            None
        );
    }

    fn stream_result_for_json() -> StreamResult {
        StreamResult {
            session_id: Some("session-1".to_string()),
            run_id: Some("run-1".to_string()),
            full_text: "hello".to_string(),
            prompt_tokens: 10,
            completion_tokens: 3,
            cache_read_tokens: 2,
            cache_creation_tokens: 1,
            tool_calls_count: 2,
            tool_ledger_aggregate:
                astra_turn_core::tool_ledger_receipt::ToolLedgerCanonicalAggregate {
                    attempted: 2,
                    terminal: 2,
                    unresolved: 0,
                    result_classes:
                        astra_turn_core::tool_ledger_receipt::ToolLedgerResultClassCounts {
                            succeeded: 2,
                            ..Default::default()
                        },
                    consistent: true,
                },
            tools_used: vec!["bash".to_string(), "read_file".to_string()],
            llm_rounds: Some(3),
            token_usage_coverage: astra_turn_core::chat_turn_sse_dispatch::TokenUsageCoverage {
                attempts: 3,
                provider_reported: 2,
                unavailable: 1,
            },
            ..Default::default()
        }
    }

    #[test]
    fn final_json_output_contains_gateway_contract_fields() {
        let sr = stream_result_for_json();
        let output = final_json_output_with_context(
            &sr,
            ExitCode::Success,
            Some("trace-1".to_string()),
            Some("request-1".to_string()),
        );

        assert_eq!(output["trace_id"], "trace-1");
        assert_eq!(output["request_id"], "request-1");
        assert_eq!(output["run_id"], "run-1");
        assert_eq!(output["session_id"], "session-1");
        assert_eq!(output["text"], "hello");
        assert_eq!(output["final_state"], "completed");
        assert!(output["interruption_kind"].is_null());
        assert!(output["interruption_reason"].is_null());
        assert_eq!(
            output["tool_result_class_counts"],
            serde_json::json!({
                "succeeded": 2,
                "failed": 0,
                "started_unknown": 0,
                "unknown": 0,
                "rejected": 0,
                "reused": 0,
                "suppressed": 0,
            })
        );
        assert_eq!(output["prompt_tokens"], 13);
        assert_eq!(output["fresh_prompt_tokens"], 10);
        assert!(output.get("cached_input_tokens").is_none());
        assert!(output.get("cache_creation_tokens").is_none());
        assert_eq!(output["cache"]["hit"], true);
        assert_eq!(output["cache"]["read_tokens"], 2);
        assert_eq!(output["cache"]["creation_tokens"], 1);
        assert_eq!(output["completion_tokens"], 3);
        assert_eq!(output["token_usage_coverage"]["status"], "partial");
        assert_eq!(output["token_usage_coverage"]["attempts"], 3);
        assert_eq!(output["token_usage_coverage"]["provider_reported"], 2);
        assert_eq!(output["token_usage_coverage"]["unavailable"], 1);
        assert_eq!(output["llm_rounds"], 3);
        assert_eq!(output["tool_calls_count"], 2);
        assert_eq!(output["tool_record_coverage"], "complete");
        assert_eq!(
            output["tools_used"],
            serde_json::json!(["bash", "read_file"])
        );
        assert_eq!(output["exit_code"], 0);
        assert_eq!(output["success"], true);
        assert_eq!(output["completion_disposition"], "completed");
        assert!(output["error_kind"].is_null());

        for field in [
            "trace_id",
            "request_id",
            "run_id",
            "session_id",
            "text",
            "final_state",
            "interruption_kind",
            "interruption_reason",
            "tool_result_class_counts",
            "prompt_tokens",
            "fresh_prompt_tokens",
            "cache",
            "completion_tokens",
            "token_usage_coverage",
            "llm_rounds",
            "tool_calls_count",
            "tools_used",
            "exit_code",
            "success",
            "completion_disposition",
            "error_kind",
        ] {
            assert!(output.get(field).is_some(), "missing {field}");
        }
    }

    #[test]
    fn final_json_preserves_inclusive_input_when_only_cache_reads_are_itemized() {
        let mut sr = stream_result_for_json();
        sr.prompt_tokens = 0;
        sr.cache_creation_tokens = 0;
        let measured = serde_json::json!({
            "measured_input_tokens":100, "cached_input_tokens":2, "output_tokens":3
        });
        sr.qualified_usage = Some(serde_json::from_value(measured.clone()).unwrap());
        let output = final_json_output_with_context(&sr, ExitCode::Success, None, None);
        assert_eq!(output["prompt_tokens"], 100);
        assert_eq!(output["cache"]["read_tokens"], 2);
        assert_eq!(output["qualified_usage"], measured);
    }

    #[test]
    fn final_json_marks_partial_tool_coverage_independently_of_terminal_authority() {
        let mut sr = stream_result_for_json();
        sr.tool_record_coverage_partial = true;
        sr.server_terminal_authoritative = false;

        let output = final_json_output_with_context(&sr, ExitCode::Success, None, None);

        assert_eq!(output["tool_record_coverage"], "partial");
        assert_eq!(output["server_terminal_authoritative"], false);
    }

    #[test]
    fn final_json_preserves_authoritative_terminal_with_partial_local_coverage() {
        let mut sr = stream_result_for_json();
        // The remote server owns the complete execution ledger; this flag
        // only describes the thin client's local per-call projection.
        sr.tool_record_coverage_partial = true;
        sr.server_terminal_authoritative = true;

        let completed = final_json_output_with_context(&sr, ExitCode::Success, None, None);
        assert_eq!(completed["tool_record_coverage"], "partial");
        assert_eq!(completed["completion_disposition"], "completed");
        assert_eq!(completed["success"], true);

        sr.server_terminal_unverified = true;
        let unverified = final_json_output_with_context(&sr, ExitCode::Success, None, None);
        assert_eq!(unverified["completion_disposition"], "responded_unverified");
        assert_eq!(unverified["success"], false);
    }

    #[test]
    fn final_json_uses_canonical_result_classes_without_local_record_inference() {
        let mut sr = stream_result_for_json();
        sr.tool_call_records.clear();
        sr.tool_ledger_aggregate.result_classes =
            astra_turn_core::tool_ledger_receipt::ToolLedgerResultClassCounts {
                succeeded: 1,
                failed: 1,
                ..Default::default()
            };

        let output = final_json_output_with_context(&sr, ExitCode::Success, None, None);

        assert_eq!(output["tool_result_class_counts"]["succeeded"], 1);
        assert_eq!(output["tool_result_class_counts"]["failed"], 1);
        assert_eq!(output["tool_calls_count"], 2);
    }

    #[test]
    fn final_json_does_not_invent_zero_classes_for_missing_remote_accounting() {
        let mut sr = stream_result_for_json();
        sr.tool_calls_count = 4;
        sr.tool_ledger_aggregate = Default::default();
        sr.server_terminal_authoritative = true;
        sr.server_terminal_unverified = true;
        sr.tool_record_coverage_partial = true;
        let output = final_json_output_with_context(&sr, ExitCode::Partial, None, None);
        assert_eq!(output["tool_calls_count"], 4);
        assert_eq!(output["tool_result_class_counts"], serde_json::json!({}));
        sr.tool_calls_count = 0;
        sr.server_terminal_unverified = false;
        sr.tool_ledger_aggregate.consistent = false;
        let unknown = final_json_output_with_context(&sr, ExitCode::Partial, None, None);
        assert_eq!(unknown["tool_result_class_counts"], serde_json::json!({}));
        assert!(sr.canonical_tool_outcomes().is_none());
        sr.tool_ledger_aggregate =
            astra_turn_types::tool_ledger_receipt::ToolLedgerReceipt::empty("run", 1)
                .canonical_aggregate();
        let measured = final_json_output_with_context(&sr, ExitCode::Partial, None, None);
        assert_eq!(measured["tool_result_class_counts"]["failed"], 0);
        assert_eq!(sr.canonical_tool_outcomes().unwrap().requested, 0);
    }

    #[test]
    fn execution_incomplete_receipt_can_never_serialize_as_success() {
        let mut sr = stream_result_for_json();
        sr.final_state = "interrupted".into();
        sr.interruption_kind = Some("execution_incomplete".into());
        sr.interruption = Some(serde_json::json!({
            "kind": "execution_incomplete",
            "reason": "remote_tool_receipt_unresolved",
            "resumable": true,
        }));
        sr.server_terminal_authoritative = false;
        sr.server_terminal_unverified = true;

        let output = final_json_output_with_context(&sr, ExitCode::Partial, None, None);

        assert_eq!(output["final_state"], "interrupted");
        assert_eq!(output["completion_disposition"], "interrupted");
        assert_eq!(
            output["interruption_reason"],
            "remote_tool_receipt_unresolved"
        );
        assert_eq!(output["success"], false);
        assert_eq!(output["exit_code"], 5);
    }

    #[test]
    fn final_json_output_sets_error_kind_on_failure() {
        let sr = stream_result_for_json();
        let output = final_json_output_with_context(
            &sr,
            ExitCode::ToolFailure,
            Some("trace-1".to_string()),
            Some("request-1".to_string()),
        );

        assert_eq!(output["exit_code"], 1);
        assert_eq!(output["success"], false);
        assert_eq!(output["error_kind"], "tool_failure");
    }

    #[test]
    fn final_json_output_includes_persistence_error() {
        let mut sr = stream_result_for_json();
        sr.session_persistence_error = Some("failed to append one-shot journal events".into());
        let output = final_json_output_with_context(&sr, ExitCode::PersistenceError, None, None);

        assert_eq!(output["exit_code"], 4);
        assert_eq!(output["success"], false);
        assert_eq!(output["error_kind"], "persistence_error");
        assert_eq!(
            output["persistence_error"],
            "failed to append one-shot journal events"
        );
    }

    #[test]
    fn final_json_output_keeps_historical_failure_separate_from_completion() {
        let mut sr = stream_result_for_json();
        sr.tool_call_records
            .push(astra_services::session_journal::ToolCallRecord {
                name: "bash".to_string(),
                ok: false,
                args_full: Some(serde_json::json!({"command": "cargo test"}).to_string()),
                result_class: Some("execution_error".to_string()),
                error: Some("command failed".to_string()),
                ..Default::default()
            });
        let output = final_json_output_with_context(&sr, ExitCode::Success, None, None);

        assert_eq!(output["completion_disposition"], "completed");
        assert_eq!(output["success"], true);
        assert_eq!(output["exit_code"], 0);
        assert!(
            !sr.tool_call_records[0].ok,
            "failure remains diagnostic evidence"
        );
    }

    #[test]
    fn final_json_output_keeps_read_only_probe_advisory() {
        let mut sr = stream_result_for_json();
        sr.tool_call_records
            .push(astra_services::session_journal::ToolCallRecord {
                name: "bash".into(),
                ok: false,
                args_full: Some(serde_json::json!({"command": "lsof -p 1"}).to_string()),
                result_class: Some("execution_error".into()),
                error: Some("permission denied".into()),
                ..Default::default()
            });

        let output = final_json_output_with_context(&sr, ExitCode::Success, None, None);

        assert_eq!(output["completion_disposition"], "completed");
        assert_eq!(output["success"], true);
    }

    #[test]
    fn final_json_output_marks_exact_failure_recovery_completed() {
        let mut sr = stream_result_for_json();
        let args = serde_json::json!({"command": "cargo test"}).to_string();
        sr.tool_call_records
            .push(astra_services::session_journal::ToolCallRecord {
                name: "bash".to_string(),
                ok: false,
                args_full: Some(args.clone()),
                result_class: Some("execution_error".to_string()),
                ..Default::default()
            });
        sr.tool_call_records
            .push(astra_services::session_journal::ToolCallRecord {
                name: "bash".to_string(),
                ok: true,
                args_full: Some(args),
                result_class: Some("success".to_string()),
                ..Default::default()
            });
        let output = final_json_output_with_context(&sr, ExitCode::Success, None, None);

        assert_eq!(output["completion_disposition"], "completed");
        assert_eq!(output["success"], true);
    }

    #[test]
    fn final_json_output_preserves_server_owned_unverified_fact() {
        let mut sr = stream_result_for_json();
        sr.server_terminal_unverified = true;
        let output = final_json_output_with_context(&sr, ExitCode::Success, None, None);

        assert_eq!(output["completion_disposition"], "responded_unverified");
        assert_eq!(output["server_terminal_unverified"], true);
        assert_eq!(output["success"], false);
        assert_eq!(output["exit_code"], 0);
    }

    #[test]
    fn stream_json_result_does_not_alias_local_execution_as_durable_run() {
        let sr = stream_result_for_json();
        let output = final_stream_json_result(&sr, ExitCode::Success);

        assert!(output.get("run_id").is_none());
        assert_eq!(output["session_id"], "session-1");
        assert_eq!(output["success"], true);
    }
}

#[cfg(test)]
mod one_shot_effective_settings_tests {
    use super::{effective_one_shot_model, effective_one_shot_permission_mode};
    use crate::cli::permission_manager::PermissionMode;

    #[test]
    fn effective_one_shot_model_prefers_explicit_then_restored_then_fallback() {
        assert_eq!(
            effective_one_shot_model(Some("chat-explicit"), Some("restored"), Some("fallback")),
            Some("chat-explicit")
        );
        assert_eq!(
            effective_one_shot_model(None, Some("restored"), Some("fallback")),
            Some("restored")
        );
        assert_eq!(
            effective_one_shot_model(None, None, Some("fallback")),
            Some("fallback")
        );
    }

    #[test]
    fn configured_permission_mode_precedes_saved_mode_and_fallback() {
        assert_eq!(
            effective_one_shot_permission_mode(
                None,
                false,
                Some("bypass"),
                Some(PermissionMode::Deny)
            )
            .unwrap(),
            PermissionMode::Deny
        );
    }

    #[test]
    fn effective_one_shot_permission_mode_prefers_explicit_then_auto_then_restored() {
        assert_eq!(
            effective_one_shot_permission_mode(Some("plan"), true, Some("accept_edits"), None,)
                .unwrap(),
            PermissionMode::Plan
        );
        assert_eq!(
            effective_one_shot_permission_mode(Some("bypass"), false, Some("plan"), None,).unwrap(),
            PermissionMode::Bypass
        );
        assert_eq!(
            effective_one_shot_permission_mode(None, true, Some("plan"), None).unwrap(),
            PermissionMode::Auto
        );
        assert_eq!(
            effective_one_shot_permission_mode(None, false, Some("accept_edits"), None,).unwrap(),
            PermissionMode::AcceptEdits
        );
        assert_eq!(
            effective_one_shot_permission_mode(None, false, None, None).unwrap(),
            PermissionMode::Prompt
        );
    }

    #[test]
    fn danger_opt_in_applies_to_one_shot_and_gates_persisted_danger() {
        assert_eq!(
            effective_one_shot_permission_mode(
                None,
                false,
                None,
                Some(PermissionMode::DangerFullAccess)
            )
            .unwrap(),
            PermissionMode::DangerFullAccess
        );
        let error = effective_one_shot_permission_mode(
            Some("plan"),
            false,
            Some("danger_full_access"),
            Some(PermissionMode::DangerFullAccess),
        )
        .expect_err("an explicit restricted mode must not be overwritten by danger full access");
        assert!(error.contains("--permission-mode"));
        assert_eq!(
            effective_one_shot_permission_mode(
                None,
                false,
                Some("danger_full_access"),
                Some(PermissionMode::DangerFullAccess),
            )
            .unwrap(),
            PermissionMode::DangerFullAccess
        );
        assert_eq!(
            effective_one_shot_permission_mode(None, false, Some("danger_full_access"), None,)
                .unwrap(),
            PermissionMode::Auto
        );
        assert!(
            effective_one_shot_permission_mode(Some("danger_full_access"), false, None, None,)
                .is_err()
        );
    }
}

#[cfg(test)]
mod one_shot_persistence_tests {
    use super::{
        ExitCode, HeadlessCanonicalCommitStatus, StreamResult, apply_wall_deadline_interruption,
        finalize_one_shot_stream_result, finalize_one_shot_stream_result_with_request_lease,
        persist_headless_session_state, retain_interrupted_partial_canonical_messages,
        stream_result_from_incremental_snapshot,
    };

    #[cfg(unix)]
    use std::os::unix::fs::PermissionsExt;

    fn execution_lease(session_id: &str) -> astra_services::session_journal::SessionExecutionLease {
        astra_services::session_journal::SessionExecutionLease::try_acquire(session_id).unwrap()
    }

    #[test]
    #[serial_test::serial]
    fn privacy_one_shot_settles_success_without_content_or_local_resume() {
        let (sessions, _sessions_guard) = crate::tests::isolated_sessions_dir();
        let _credentials = crate::test_utils::isolate_credentials();
        let credential_path = crate::cli::cli_config::cli_utils::credentials_path();
        let _env = crate::test_utils::ProcessEnvGuard::remove("ASTRA_JOURNAL_CONTENT_REDACT");
        unsafe { crate::test_utils::set_var_serial("ASTRA_JOURNAL_CONTENT_REDACT", "1") };
        let sid = "privacy-one-shot-success";
        let lease = execution_lease(sid);
        let mut result = crate::tests::stub_stream_result("private-answer-sentinel");
        result.session_id = Some(sid.into());
        result.final_messages = vec![
            serde_json::json!({"role": "user", "content": "private-input-sentinel"}),
            serde_json::json!({"role": "assistant", "content": result.full_text}),
        ];
        result.tool_call_records = vec![astra_services::session_journal::ToolCallRecord {
            name: "read_file".into(),
            ok: true,
            args_full: Some("private-tool-args-sentinel".into()),
            result_preview: Some("private-tool-result-sentinel".into()),
            ..Default::default()
        }];
        result.run_transcript_messages = result.final_messages.clone();
        result.pending_context_assembly_trace =
            Some((1, serde_json::json!({"secret": "private-trace-sentinel"})));
        let settlement = persist_headless_session_state(
            None,
            Some("test-model"),
            "private-input-sentinel",
            &mut result,
            std::time::Instant::now(),
            Some(&lease),
        );
        assert_eq!(
            settlement.commit_status,
            HeadlessCanonicalCommitStatus::ContentOmitted
        );
        assert_eq!(settlement.canonical_session_id, None);
        assert!(!settlement.projection_repair_required);
        assert_eq!(settlement.persistence_error, None);
        assert!(
            !credential_path.exists(),
            "privacy settlement must not create a last-session pointer"
        );
        assert!(!crate::cli::session::session_recovery::io::csl_log_path_for(sid).exists());
        let exit = super::compute_exit_code(&result);
        assert_eq!(exit, ExitCode::Success);
        let output = super::final_json_output(&result, exit);
        assert_eq!(output["success"], true);
        assert_eq!(output["local_continuation"], "omitted_by_policy");
        assert!(
            super::one_shot_completion_warning(&result, exit)
                .unwrap()
                .contains("cannot be recovered")
        );
        let events = astra_services::session_journal::read_journal_append_order(sid).unwrap();
        assert!(astra_services::session_journal::has_content_omitted_turn(
            &events
        ));
        assert!(
            events
                .iter()
                .all(|event| event.conversation_commit.is_none())
        );
        assert!(!crate::cli::cli_config::cli_utils::local_session_is_resumable(sid));
        assert!(
            crate::cli::session::session_continuation::load_session_continuation_for_recovery(sid)
                .is_none()
        );
        fn persisted_files(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
            std::fs::read_dir(dir)
                .unwrap()
                .flat_map(|entry| {
                    let path = entry.unwrap().path();
                    if path.is_dir() {
                        persisted_files(&path)
                    } else {
                        vec![path]
                    }
                })
                .collect()
        }
        for path in persisted_files(sessions.path()) {
            let bytes = std::fs::read(&path).unwrap();
            let bytes = String::from_utf8_lossy(&bytes);
            for secret in [
                "private-input-sentinel",
                "private-answer-sentinel",
                "private-trace-sentinel",
                "private-tool-args-sentinel",
                "private-tool-result-sentinel",
            ] {
                assert!(
                    !bytes.contains(secret),
                    "content leaked into {}",
                    path.display()
                );
            }
        }
    }

    #[test]
    #[serial_test::serial]
    fn privacy_one_shot_invalidates_old_csl_and_can_settle_after_server_restore() {
        let (_sessions, _guard) = crate::tests::isolated_sessions_dir();
        let _credentials = crate::test_utils::isolate_credentials();
        let _env = crate::test_utils::ProcessEnvGuard::remove("ASTRA_JOURNAL_CONTENT_REDACT");
        let sid = uuid::Uuid::new_v4().to_string();
        let lease = execution_lease(&sid);
        let mut result = crate::tests::stub_stream_result("original answer");
        result.session_id = Some(sid.clone());
        result.final_messages = vec![
            serde_json::json!({"role": "user", "content": "original question"}),
            serde_json::json!({"role": "assistant", "content": "original answer"}),
        ];
        let settlement = persist_headless_session_state(
            None,
            None,
            "original question",
            &mut result,
            std::time::Instant::now(),
            Some(&lease),
        );
        assert_eq!(
            settlement.commit_status,
            HeadlessCanonicalCommitStatus::Committed
        );
        assert!(
            crate::cli::session::session_continuation::load_session_continuation_for_recovery(&sid)
                .is_some()
        );
        let credential_path = crate::cli::cli_config::cli_utils::credentials_path();
        let credentials_before = std::fs::read(&credential_path).unwrap();
        let csl_path = crate::cli::session::session_recovery::io::csl_log_path_for(&sid);
        let csl_before = std::fs::read(&csl_path).unwrap();
        unsafe { crate::test_utils::set_var_serial("ASTRA_JOURNAL_CONTENT_REDACT", "1") };
        result.full_text = "private answer".into();
        result.final_messages.extend([
            serde_json::json!({"role": "user", "content": "private question"}),
            serde_json::json!({"role": "assistant", "content": "private answer"}),
        ]);
        let settlement = persist_headless_session_state(
            None,
            None,
            "private question",
            &mut result,
            std::time::Instant::now(),
            Some(&lease),
        );
        assert_eq!(
            settlement.commit_status,
            HeadlessCanonicalCommitStatus::ContentOmitted
        );
        assert_eq!(std::fs::read(&credential_path).unwrap(), credentials_before);
        assert_eq!(
            std::fs::read(&csl_path).unwrap(),
            csl_before,
            "privacy settlement must not update old CSL"
        );
        assert!(
            crate::cli::session::session_continuation::load_session_continuation_for_recovery(&sid)
                .is_none(),
            "old canonical journal and CSL must not mask the omitted turn"
        );
        assert!(!crate::cli::cli_config::cli_utils::local_session_is_resumable(&sid));
        let journal_path = astra_services::session_journal::journal_file_path(&sid);
        let journal_before_corruption = std::fs::read(&journal_path).unwrap();
        let tail_start = journal_before_corruption[..journal_before_corruption.len() - 1]
            .iter()
            .rposition(|byte| *byte == b'\n')
            .map_or(0, |position| position + 1);
        for suffix in [vec![0xff], b"not-json\n".to_vec(), b"{\"type\":".to_vec()] {
            let mut corrupt = journal_before_corruption[..tail_start].to_vec();
            corrupt.extend(suffix);
            std::fs::write(&journal_path, corrupt).unwrap();
            assert!(
                crate::cli::session::session_continuation::load_session_continuation_for_recovery(
                    &sid
                )
                .is_none(),
                "an unreadable privacy boundary must not restore old CSL"
            );
            assert!(!crate::cli::cli_config::cli_utils::local_session_is_resumable(&sid));
        }
        std::fs::write(&journal_path, &journal_before_corruption).unwrap();
        let mut invalid_commit =
            astra_services::session_journal::read_complete_journal_append_order(&sid)
                .unwrap()
                .into_iter()
                .find_map(|event| event.conversation_commit)
                .unwrap();
        invalid_commit.base_root_hash = invalid_commit.cursor.canonical_root_hash.clone();
        invalid_commit.cursor.completed_turn = 3;
        invalid_commit.cursor.conversation_seq += 1;
        invalid_commit.cursor.journal_event_seq += 1;
        invalid_commit.cursor.canonical_root_hash = "invalid-successor-root".into();
        let mut invalid_successor = astra_services::session_journal::JournalEvent::turn(
            Some(&sid),
            3,
            None,
            "",
            "",
            0,
            0,
            0,
            0,
        );
        invalid_successor.conversation_commit = Some(invalid_commit);
        astra_services::session_journal::JournalWriter::new(&sid)
            .unwrap()
            .append(&invalid_successor)
            .unwrap();
        assert!(
            crate::cli::session::session_continuation::local_journal_privacy_allows_resume(&sid)
                .is_err(),
            "invalid core commit cannot clear an earlier omission"
        );
        assert!(
            crate::cli::session::session_continuation::load_session_continuation_for_recovery(&sid)
                .is_none(),
            "invalid successor must not restore old CSL"
        );
        assert!(!crate::cli::cli_config::cli_utils::local_session_is_resumable(&sid));
        std::fs::write(&journal_path, &journal_before_corruption).unwrap();
        // Model the final messages of a later explicitly authorized Server
        // restoration. No local loader is allowed to invent these messages.
        unsafe { crate::test_utils::set_var_serial("ASTRA_JOURNAL_CONTENT_REDACT", "0") };
        result.local_continuation_omitted = false;
        result.full_text = "restored answer".into();
        result.final_messages.extend([
            serde_json::json!({"role": "user", "content": "restored question"}),
            serde_json::json!({"role": "assistant", "content": "restored answer"}),
        ]);
        let settlement = persist_headless_session_state(
            None,
            None,
            "restored question",
            &mut result,
            std::time::Instant::now(),
            Some(&lease),
        );
        assert_eq!(
            settlement.commit_status,
            HeadlessCanonicalCommitStatus::Committed
        );
        let continuation =
            crate::cli::session::session_continuation::load_session_continuation_for_recovery(&sid)
                .unwrap();
        assert_eq!(continuation.messages, result.final_messages);
    }

    #[test]
    #[serial_test::serial]
    fn privacy_one_shot_does_not_hide_missing_lease_or_invalid_continuation() {
        let (_sessions, _guard) = crate::tests::isolated_sessions_dir();
        let _credentials = crate::test_utils::isolate_credentials();
        let _env = crate::test_utils::ProcessEnvGuard::remove("ASTRA_JOURNAL_CONTENT_REDACT");
        unsafe { crate::test_utils::set_var_serial("ASTRA_JOURNAL_CONTENT_REDACT", "1") };
        let sid = "privacy-one-shot-invalid";
        let mut result = crate::tests::stub_stream_result("answer");
        result.session_id = Some(sid.into());
        let settlement = persist_headless_session_state(
            None,
            None,
            "hello",
            &mut result,
            std::time::Instant::now(),
            None,
        );
        assert_eq!(
            settlement.commit_status,
            HeadlessCanonicalCommitStatus::NotCommitted
        );
        assert!(
            result
                .session_persistence_error
                .as_deref()
                .unwrap()
                .contains("execution lease")
        );
        assert!(!result.local_continuation_omitted);
        assert_eq!(
            super::compute_exit_code(&result),
            ExitCode::PersistenceError
        );
        let lease = execution_lease(sid);
        result.session_persistence_error = None;
        let settlement = persist_headless_session_state(
            None,
            None,
            "hello",
            &mut result,
            std::time::Instant::now(),
            Some(&lease),
        );
        assert_eq!(
            settlement.commit_status,
            HeadlessCanonicalCommitStatus::NotCommitted
        );
        assert!(
            result
                .session_persistence_error
                .as_deref()
                .unwrap()
                .contains("canonical messages are empty")
        );
        assert!(!result.local_continuation_omitted);
        result.session_persistence_error = None;
        result.final_messages = vec![
            serde_json::json!({"role": "user", "content": "unsafe", "_astra_user_turn_semantics": {"schema_version": "invalid"}}),
        ];
        let settlement = persist_headless_session_state(
            None,
            None,
            "hello",
            &mut result,
            std::time::Instant::now(),
            Some(&lease),
        );
        assert_eq!(
            settlement.commit_status,
            HeadlessCanonicalCommitStatus::NotCommitted
        );
        assert!(!result.local_continuation_omitted);
        assert!(result.session_persistence_error.is_some());
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn one_shot_csl_resume_matches_committed_messages_with_turn_provenance() {
        let (_sessions, _sessions_guard) = crate::tests::isolated_sessions_dir();
        let sid = format!("one-shot-csl-provenance-{}", uuid::Uuid::new_v4());
        let lease = execution_lease(&sid);
        let mut result = crate::tests::stub_stream_result("Approval required; tool not executed.");
        result.session_id = Some(sid.clone());
        result.selected_skills = vec!["moi-cli".into()];
        result.final_messages = vec![
            serde_json::json!({"role": "user", "content": "list my MOI workspaces",
                "_astra_turn_provenance": {"schema_version": 1, "turn_chain_id": "run-test"}}),
            serde_json::json!({"role": "assistant", "content": result.full_text,
                "_astra_turn_provenance": {"schema_version": 1, "turn_chain_id": "run-test"}}),
        ];
        let settlement = persist_headless_session_state(
            None,
            Some("test-model"),
            "list my MOI workspaces",
            &mut result,
            std::time::Instant::now(),
            Some(&lease),
        );
        assert_eq!(
            settlement.commit_status,
            HeadlessCanonicalCommitStatus::Committed
        );
        assert_eq!(settlement.persistence_error, None);

        // A fresh manager is the same validation boundary used by /resume,
        // not the more permissive blocking display-history reader.
        let store = std::sync::Arc::new(
            astra_turn_core::conversation_log::file_store::FileCslStore::new(
                astra_services::session_journal::local_owner_sessions_dir(),
            ),
        );
        let mut manager = astra_turn_core::conversation_log::manager::CslManager::new(
            store,
            sid,
            Default::default(),
        )
        .unwrap();
        let restored = manager.load().await.expect("valid canonical CSL").unwrap();
        assert_eq!(restored.messages.len(), 2);
        assert_eq!(restored.messages[1]["content"], result.full_text);
        assert_eq!(
            astra_turn_types::canonical_conversation_root(&restored.messages),
            restored
                .session_state
                .source_cursor
                .unwrap()
                .canonical_root_hash,
        );
    }

    #[test]
    #[serial_test::serial]
    fn one_shot_settlement_persists_canonical_tool_evidence_for_next_process() {
        let (_sessions, _sessions_guard) = crate::tests::isolated_sessions_dir();
        let sid = format!("one-shot-csl-tools-{}", uuid::Uuid::new_v4());
        let lease = execution_lease(&sid);
        let mut result = crate::tests::stub_stream_result("manifest inspected");
        result.session_id = Some(sid.clone());
        result.tools_used = vec!["read_file".to_string()];
        result.tool_calls_count = 1;
        // The selecting tool-search message may already have been compacted
        // out of this one-shot transcript. Its typed digest evidence must
        // survive independently, then be revalidated against the next turn's
        // current capability-scoped deferred catalog.
        result.deferred_tool_activations = vec![astra_turn_types::DeferredToolActivation {
            name: "memory".to_string(),
            schema_digest: "sha256:memory-v1".to_string(),
            descriptor: None,
        }];
        result.final_messages = vec![
            serde_json::json!({"role": "user", "content": "inspect Cargo.toml"}),
            serde_json::json!({
                "role": "assistant",
                "tool_calls": [{
                    "id": "call-1",
                    "type": "function",
                    "function": {
                        "name": "read_file",
                        "arguments": "{\"path\":\"Cargo.toml\"}"
                    }
                }]
            }),
            serde_json::json!({
                "role": "tool",
                "tool_call_id": "call-1",
                "content": "[package]\nname = \"astra\""
            }),
            serde_json::json!({"role": "assistant", "content": "manifest inspected"}),
        ];

        let settlement = persist_headless_session_state(
            None,
            Some("test-model"),
            "inspect Cargo.toml",
            &mut result,
            std::time::Instant::now(),
            Some(&lease),
        );

        assert_eq!(result.session_persistence_error, None);
        assert_eq!(
            settlement.commit_status,
            HeadlessCanonicalCommitStatus::Committed
        );
        assert!(!settlement.projection_repair_required);
        assert_eq!(
            settlement.canonical_session_id.as_deref(),
            Some(sid.as_str())
        );
        assert_eq!(settlement.persistence_error, None);
        let workspace = astra_services::session_workspace::read_workspace(&sid).unwrap();
        assert_eq!(workspace.turn_count, 1);
        assert!(workspace.selected_worktree.is_none());
        assert_eq!(
            std::path::Path::new(&workspace.cwd),
            std::env::current_dir().unwrap()
        );
        let restored =
            crate::cli::session::session_continuation::load_session_messages_for_continuation(&sid)
                .expect("one-shot canonical continuation");
        let tool_call = restored
            .iter()
            .find(|message| message.get("tool_calls").is_some())
            .expect("assistant tool call");
        let tool_result = restored
            .iter()
            .find(|message| message["role"] == "tool")
            .expect("paired tool result");
        assert_eq!(tool_call["tool_calls"][0]["id"], "call-1");
        assert_eq!(tool_result["tool_call_id"], "call-1");
        assert_eq!(tool_result["content"], "[package]\nname = \"astra\"");
        assert_eq!(
            crate::cli::session::session_continuation::load_csl_continuation(&sid)
                .unwrap()
                .unwrap()
                .deferred_tool_activations,
            result.deferred_tool_activations
        );
    }

    #[test]
    #[serial_test::serial]
    fn fresh_wall_deadline_partial_commits_and_restores_partial_canonical_output() {
        let (_sessions, _sessions_guard) = crate::tests::isolated_sessions_dir();
        let sid = format!("fresh-wall-partial-{}", uuid::Uuid::new_v4());
        let request_lease =
            crate::cli::session::session_execution_lease::RequestSessionExecutionLease::new(None)
                .unwrap();
        request_lease.bind(&sid).unwrap();
        let mut result = stream_result_from_incremental_snapshot(
            astra_turn_core::turn_event_sink::TurnIncrementalSnapshot {
                session_id: Some(sid.clone()),
                run_id: Some("run-fresh-wall-partial".to_string()),
                partial_text: "partial answer before deadline".to_string(),
                ..Default::default()
            },
        );
        apply_wall_deadline_interruption(&mut result, false);
        retain_interrupted_partial_canonical_messages(&mut result, "perform bounded work");

        let exit_code = finalize_one_shot_stream_result_with_request_lease(
            None,
            Some("test-model"),
            "perform bounded work",
            &mut result,
            std::time::Instant::now(),
            request_lease.as_ref(),
        );

        assert_eq!(exit_code, ExitCode::Partial);
        assert_eq!(result.session_persistence_error, None);
        let restored =
            crate::cli::session::session_continuation::load_session_messages_for_continuation(&sid)
                .expect("fresh partial canonical continuation");
        assert_eq!(
            restored
                .last()
                .and_then(|message| message["content"].as_str()),
            Some("partial answer before deadline")
        );
        assert!(
            astra_services::session_journal::SessionExecutionLease::try_acquire(&sid).is_err(),
            "request authority remains held after canonical commit until request teardown"
        );
    }

    #[test]
    #[serial_test::serial]
    fn interrupted_transport_partial_commits_resumable_canonical_output() {
        let (_sessions, _sessions_guard) = crate::tests::isolated_sessions_dir();
        let sid = format!("transport-partial-{}", uuid::Uuid::new_v4());
        let lease = execution_lease(&sid);
        let mut result =
            crate::tests::stub_stream_result("partial reasoning before transport loss");
        result.session_id = Some(sid.clone());
        result.final_state = "interrupted".to_string();
        result.interruption_kind = Some("stream_transport".to_string());
        result.server_terminal_unverified = true;

        let exit_code = finalize_one_shot_stream_result(
            None,
            Some("test-model"),
            "continue the workspace task",
            &mut result,
            std::time::Instant::now(),
            Some(&lease),
        );

        assert_eq!(exit_code, ExitCode::Partial);
        assert_eq!(result.session_persistence_error, None);
        assert!(result.server_terminal_unverified);
        let restored =
            crate::cli::session::session_continuation::load_session_messages_for_continuation(&sid)
                .expect("transport continuation");
        assert_eq!(restored[0]["content"], "continue the workspace task");
        assert_eq!(
            restored
                .last()
                .and_then(|message| message["content"].as_str()),
            Some("partial reasoning before transport loss")
        );
    }

    #[test]
    #[serial_test::serial]
    fn remote_persistence_degradation_withholds_durable_session_pointer() {
        let _home = crate::tests::HomeGuard::temp();
        let sessions = dirs::home_dir().unwrap().join(".astra").join("sessions");
        std::fs::create_dir_all(&sessions).unwrap();
        let _guard = astra_services::session_journal::JournalDirGuard::new(&sessions);

        let sid = format!("one-shot-local-recovery-{}", uuid::Uuid::new_v4());
        let lease = execution_lease(&sid);
        let mut result = crate::tests::stub_stream_result("locally recoverable answer");
        result.session_id = Some(sid.clone());
        result.session_persistence_error = Some("remote journal returned 503".into());
        result.final_messages = vec![
            serde_json::json!({"role": "user", "content": "keep this turn"}),
            serde_json::json!({"role": "assistant", "content": "locally recoverable answer"}),
        ];

        let settlement = persist_headless_session_state(
            Some("default"),
            Some("test-model"),
            "keep this turn",
            &mut result,
            std::time::Instant::now(),
            Some(&lease),
        );

        assert_eq!(
            settlement.commit_status,
            HeadlessCanonicalCommitStatus::Committed
        );
        assert!(settlement.projection_repair_required);
        assert_eq!(
            settlement.canonical_session_id.as_deref(),
            Some(sid.as_str())
        );
        assert_eq!(
            settlement.persistence_error.as_deref(),
            Some("remote journal returned 503")
        );
        assert_eq!(
            result.session_persistence_error.as_deref(),
            Some("remote journal returned 503"),
            "local recovery must not hide the remote durability degradation"
        );
        let credentials = crate::cli::cli_config::cli_utils::load_credentials();
        assert_eq!(
            credentials
                .profiles
                .get("default")
                .and_then(|profile| profile.last_session_id.as_deref()),
            None,
            "a degraded settlement must not publish a session pointer as fully durable"
        );
        let restored =
            crate::cli::session::session_continuation::load_session_messages_for_continuation(&sid)
                .expect("local continuation");
        assert_eq!(
            restored.last().unwrap()["content"],
            "locally recoverable answer"
        );
    }

    #[test]
    #[serial_test::serial]
    fn missing_canonical_messages_withhold_durable_session_pointer() {
        let _home = crate::tests::HomeGuard::temp();
        let sessions = dirs::home_dir().unwrap().join(".astra").join("sessions");
        std::fs::create_dir_all(&sessions).unwrap();
        let _guard = astra_services::session_journal::JournalDirGuard::new(&sessions);

        let sid = format!("one-shot-no-canonical-messages-{}", uuid::Uuid::new_v4());
        let lease = execution_lease(&sid);
        let mut result = crate::tests::stub_stream_result("answer missing canonical history");
        result.session_id = Some(sid.clone());

        let settlement = persist_headless_session_state(
            Some("default"),
            Some("test-model"),
            "keep this turn",
            &mut result,
            std::time::Instant::now(),
            Some(&lease),
        );

        assert_eq!(
            settlement.commit_status,
            HeadlessCanonicalCommitStatus::Committed
        );
        assert!(settlement.projection_repair_required);
        assert_eq!(
            settlement.canonical_session_id.as_deref(),
            Some(sid.as_str())
        );
        assert!(
            result
                .session_persistence_error
                .as_deref()
                .unwrap_or_default()
                .contains("canonical messages are empty")
        );
        assert!(
            astra_services::session_journal::read_journal(&sid)
                .unwrap()
                .iter()
                .any(|event| event.event_type
                    == astra_services::session_journal::JournalEventType::Turn),
            "journal success must not be mistaken for complete canonical recovery"
        );
        assert_eq!(
            crate::cli::cli_config::cli_utils::load_credentials()
                .profiles
                .get("default")
                .and_then(|profile| profile.last_session_id.as_deref()),
            None
        );
    }

    #[cfg(unix)]
    #[test]
    #[serial_test::serial]
    fn persist_headless_session_state_marks_stream_result_and_skips_pointer_update_on_append_failure()
     {
        let _home = crate::tests::HomeGuard::temp();
        let sessions = dirs::home_dir().unwrap().join(".astra").join("sessions");
        std::fs::create_dir_all(&sessions).unwrap();
        let _guard = astra_services::session_journal::JournalDirGuard::new(&sessions);

        let sid = format!("one-shot-persist-{}", uuid::Uuid::new_v4());
        let lease = execution_lease(&sid);
        let writer = astra_services::session_journal::JournalWriter::new(&sid).unwrap();
        writer
            .append(
                &astra_services::session_journal::JournalEvent::llm_request_full(
                    Some(&sid),
                    1,
                    0,
                    serde_json::json!({
                        "request": {
                            "messages": [{"role": "user", "content": "hi"}],
                            "tools": []
                        },
                        "model": "test-model",
                        "provider": "openai"
                    }),
                ),
            )
            .unwrap();
        writer
            .append(
                &astra_services::session_journal::JournalEvent::llm_response_full(
                    Some(&sid),
                    1,
                    0,
                    serde_json::json!({
                        "response": {
                            "response": {
                                "usage": {
                                    "input_tokens": 1,
                                    "output_tokens": 1
                                }
                            }
                        },
                        "provider": "openai"
                    }),
                ),
            )
            .unwrap();

        let journal_path = astra_services::session_journal::journal_file_path(&sid);
        std::fs::set_permissions(&journal_path, std::fs::Permissions::from_mode(0o444)).unwrap();

        let mut sr = StreamResult {
            turn_diagnostics: None,
            qualified_usage: None,
            session_id: Some(sid.clone()),
            run_id: None,
            chat_action_admitted: false,
            recorded_run_output: Default::default(),
            observed_run_terminal: None,
            cancel_context_not_saved: None,
            session_persistence_error: None,
            local_continuation_omitted: false,
            full_text: "answer".into(),
            prompt_tokens: 0,
            completion_tokens: 0,
            cache_read_tokens: 0,
            cache_creation_tokens: 0,
            usage_attribution: Default::default(),
            tool_calls_count: 0,
            tool_ledger_aggregate: Default::default(),
            visible_tools: Vec::new(),
            selected_skills: Vec::new(),
            tools_used: Vec::new(),
            tool_call_records: Vec::new(),
            budget_used: 0,
            budget_pressure: 0.0,
            stall_events: Vec::new(),
            verdict_events: Vec::new(),
            tool_health_export: Vec::new(),
            last_heavy_checkpoint: None,
            ttft_ms: None,
            context_ms: None,
            memoria_ms: None,
            routing_domain_hint: None,
            pending_context_assembly_trace: None,
            turn_observability_events: Vec::new(),
            llm_rounds: None,
            token_usage_coverage: Default::default(),
            interruption: None,
            final_state: "completed".into(),
            interruption_kind: None,
            server_terminal_unverified: false,
            server_terminal_authoritative: false,
            tool_record_coverage_partial: false,
            final_messages: Vec::new(),
            deferred_tool_activations: Vec::new(),
            run_transcript_messages: Vec::new(),
            applied_user_intents: Vec::new(),
            remote_guidance_projection: None,
        };

        let settlement = persist_headless_session_state(
            Some("default"),
            Some("test-model"),
            "continue",
            &mut sr,
            std::time::Instant::now(),
            Some(&lease),
        );

        assert_eq!(
            settlement.commit_status,
            HeadlessCanonicalCommitStatus::Unknown
        );
        assert!(!settlement.projection_repair_required);
        assert_eq!(settlement.canonical_session_id, None);
        assert!(
            sr.session_persistence_error
                .as_deref()
                .unwrap_or_default()
                .contains("canonical journal commit")
        );
        let creds = crate::cli::cli_config::cli_utils::load_credentials();
        assert_eq!(
            creds
                .profiles
                .get("default")
                .and_then(|profile| profile.last_session_id.clone()),
            None
        );

        std::fs::set_permissions(&journal_path, std::fs::Permissions::from_mode(0o644)).unwrap();
    }

    #[cfg(unix)]
    #[test]
    #[serial_test::serial]
    fn finalize_one_shot_stream_result_returns_persistence_error_on_append_failure() {
        let _home = crate::tests::HomeGuard::temp();
        let sessions = dirs::home_dir().unwrap().join(".astra").join("sessions");
        std::fs::create_dir_all(&sessions).unwrap();
        let _guard = astra_services::session_journal::JournalDirGuard::new(&sessions);

        let sid = format!("one-shot-exit-{}", uuid::Uuid::new_v4());
        let request_lease =
            crate::cli::session::session_execution_lease::RequestSessionExecutionLease::new(Some(
                &sid,
            ))
            .unwrap();
        let writer = astra_services::session_journal::JournalWriter::new(&sid).unwrap();
        writer
            .append(
                &astra_services::session_journal::JournalEvent::llm_request_full(
                    Some(&sid),
                    1,
                    0,
                    serde_json::json!({
                        "request": {
                            "messages": [{"role": "user", "content": "hi"}],
                            "tools": []
                        },
                        "model": "test-model",
                        "provider": "openai"
                    }),
                ),
            )
            .unwrap();
        writer
            .append(
                &astra_services::session_journal::JournalEvent::llm_response_full(
                    Some(&sid),
                    1,
                    0,
                    serde_json::json!({
                        "response": {
                            "response": {
                                "usage": {
                                    "input_tokens": 1,
                                    "output_tokens": 1
                                }
                            }
                        },
                        "provider": "openai"
                    }),
                ),
            )
            .unwrap();
        let journal_path = astra_services::session_journal::journal_file_path(&sid);
        std::fs::set_permissions(&journal_path, std::fs::Permissions::from_mode(0o444)).unwrap();

        let mut sr = StreamResult {
            turn_diagnostics: None,
            qualified_usage: None,
            session_id: Some(sid.clone()),
            run_id: None,
            chat_action_admitted: false,
            recorded_run_output: Default::default(),
            observed_run_terminal: None,
            cancel_context_not_saved: None,
            session_persistence_error: None,
            local_continuation_omitted: false,
            full_text: "answer".into(),
            prompt_tokens: 0,
            completion_tokens: 0,
            cache_read_tokens: 0,
            cache_creation_tokens: 0,
            usage_attribution: Default::default(),
            tool_calls_count: 0,
            tool_ledger_aggregate: Default::default(),
            visible_tools: Vec::new(),
            selected_skills: Vec::new(),
            tools_used: Vec::new(),
            tool_call_records: Vec::new(),
            budget_used: 0,
            budget_pressure: 0.0,
            stall_events: Vec::new(),
            verdict_events: Vec::new(),
            tool_health_export: Vec::new(),
            last_heavy_checkpoint: None,
            ttft_ms: None,
            context_ms: None,
            memoria_ms: None,
            routing_domain_hint: None,
            pending_context_assembly_trace: None,
            turn_observability_events: Vec::new(),
            llm_rounds: None,
            token_usage_coverage: Default::default(),
            interruption: None,
            final_state: "completed".into(),
            interruption_kind: None,
            server_terminal_unverified: false,
            server_terminal_authoritative: false,
            tool_record_coverage_partial: false,
            final_messages: Vec::new(),
            deferred_tool_activations: Vec::new(),
            run_transcript_messages: Vec::new(),
            applied_user_intents: Vec::new(),
            remote_guidance_projection: None,
        };

        let exit_code = finalize_one_shot_stream_result_with_request_lease(
            Some("default"),
            Some("test-model"),
            "continue",
            &mut sr,
            std::time::Instant::now(),
            request_lease.as_ref(),
        );

        assert_eq!(exit_code, ExitCode::PersistenceError);
        assert!(
            sr.session_persistence_error
                .as_deref()
                .unwrap_or_default()
                .contains("canonical journal commit")
        );

        std::fs::set_permissions(&journal_path, std::fs::Permissions::from_mode(0o644)).unwrap();
    }
}

#[cfg(test)]
mod show_policy_tests {
    use crate::cli::config_manager::format_policy_output;
    use astra_config::runtime_config::EffectiveToolPolicy;

    fn fake_policy() -> EffectiveToolPolicy {
        EffectiveToolPolicy {
            max_identical_tool_calls: 4,
            max_tools_per_turn: 20,
            max_consecutive_empty_name: 3,
            parallel_batching_force_streak: 5,
        }
    }

    #[test]
    fn human_output_includes_all_guard_fields_and_model_label() {
        let out = format_policy_output(Some("opus"), &fake_policy(), "strict", &[], false);
        assert!(out.contains("opus"), "model label missing: {out}");
        assert!(
            out.contains("max_identical_tool_calls"),
            "field name missing: {out}"
        );
        assert!(out.contains("= 4"), "opus's value 4 missing: {out}");
        assert!(out.contains("max_tools_per_turn"), "field missing: {out}");
        assert!(out.contains("= 20"), "opus's value 20 missing: {out}");
        assert!(
            out.contains("max_consecutive_empty_name"),
            "field missing: {out}"
        );
        assert!(
            out.contains("parallel_batching_force_streak"),
            "field missing: {out}"
        );
        assert!(
            out.contains("trust_mode") && out.contains("strict"),
            "trust_mode row missing: {out}"
        );
    }

    #[test]
    fn human_output_shows_trusted_mode_when_configured() {
        let out = format_policy_output(Some("opus"), &fake_policy(), "trusted", &[], false);
        assert!(
            out.contains("trust_mode") && out.contains("trusted"),
            "expected trust_mode=trusted line: {out}"
        );
    }

    #[test]
    fn human_output_without_model_shows_global_defaults_label() {
        let out = format_policy_output(None, &fake_policy(), "strict", &[], false);
        assert!(
            out.contains("global defaults"),
            "no-model label missing: {out}"
        );
    }

    #[test]
    fn json_output_is_parseable_and_contains_expected_keys() {
        let out = format_policy_output(Some("haiku"), &fake_policy(), "strict", &[], true);
        let parsed: serde_json::Value = serde_json::from_str(&out).expect("json output must parse");
        assert_eq!(parsed["model"], "haiku");
        assert_eq!(parsed["trust_mode"], "strict");
        assert_eq!(parsed["max_identical_tool_calls"], 4);
        assert_eq!(parsed["max_tools_per_turn"], 20);
        assert_eq!(parsed["max_consecutive_empty_name"], 3);
    }

    #[test]
    fn json_output_with_none_model_yields_json_null() {
        let out = format_policy_output(None, &fake_policy(), "strict", &[], true);
        let parsed: serde_json::Value = serde_json::from_str(&out).unwrap();
        assert!(parsed["model"].is_null());
    }

    #[test]
    fn config_show_policy_end_to_end_opus_hits_builtin_profile() {
        // End-to-end: load config, resolve, format. Asserts the whole
        // wiring works — not just the string formatter. Opus's built-in
        // profile is 4 / 128 / 4 / 3 (see
        // `ToolPolicyConfig::builtin_model_profiles`).
        let cfg = astra_config::runtime_config::RuntimeConfig::load();
        let policy = cfg.tool_policy.resolve_for_model(Some("opus"));
        let human = format_policy_output(Some("opus"), &policy, "strict", &[], false);
        assert!(human.contains("= 4"), "expected 4s for opus: {human}");
        assert!(human.contains("= 128"), "expected 128 for opus: {human}");

        let json = format_policy_output(Some("opus"), &policy, "strict", &[], true);
        let parsed: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed["max_identical_tool_calls"], 4);
        assert_eq!(parsed["max_tools_per_turn"], 128);
    }

    #[test]
    fn human_output_surfaces_rejected_short_patterns() {
        // When the config has model_profiles with patterns shorter than
        // MIN_MODEL_MATCH_LEN, they're silently ignored at resolve time
        // but `show-policy` must call it out so the user can spot the
        // misconfig. Pattern is surfaced verbatim (quoted).
        let out = format_policy_output(
            Some("opus"),
            &fake_policy(),
            "strict",
            &["4".to_string(), "op".to_string()],
            false,
        );
        assert!(
            out.contains("rejected"),
            "expected 'rejected' warning in output: {out}"
        );
        assert!(out.contains("\"4\""), "pattern not quoted: {out}");
        assert!(out.contains("\"op\""), "pattern not quoted: {out}");
    }

    #[test]
    fn human_output_has_no_warning_block_when_no_rejections() {
        // Don't add a warning section when everything is clean — the output
        // should be identical to the pre-feature version.
        let out = format_policy_output(Some("opus"), &fake_policy(), "strict", &[], false);
        assert!(
            !out.to_lowercase().contains("rejected"),
            "output should not contain 'rejected' when no short patterns: {out}"
        );
    }

    #[test]
    fn json_output_includes_rejected_patterns_array() {
        let out = format_policy_output(
            Some("opus"),
            &fake_policy(),
            "strict",
            &["4".to_string()],
            true,
        );
        let parsed: serde_json::Value = serde_json::from_str(&out).unwrap();
        let rejected = parsed["rejected_model_match_patterns"]
            .as_array()
            .expect("rejected_model_match_patterns must be an array");
        assert_eq!(rejected.len(), 1);
        assert_eq!(rejected[0], "4");
    }

    #[test]
    fn json_output_rejected_patterns_empty_array_when_clean() {
        // Always present as an array — never missing / null — so json
        // consumers don't have to special-case the absent-vs-empty case.
        let out = format_policy_output(Some("opus"), &fake_policy(), "strict", &[], true);
        let parsed: serde_json::Value = serde_json::from_str(&out).unwrap();
        assert_eq!(
            parsed["rejected_model_match_patterns"]
                .as_array()
                .expect("must be array")
                .len(),
            0
        );
    }
}

#[cfg(test)]
mod default_model_tests {
    #[test]
    fn read_config_default_model_from_file() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("settings.json");
        let settings = serde_json::json!({
            "default_model": "gpt-4o",
            "verbose": true
        });
        std::fs::write(&path, serde_json::to_string_pretty(&settings).unwrap()).unwrap();

        // read_config_default_model uses the real settings_path, so we test the
        // extraction logic directly
        let content = std::fs::read_to_string(&path).unwrap();
        let val: serde_json::Value = serde_json::from_str(&content).unwrap();
        let model = val
            .get("default_model")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());
        assert_eq!(model, Some("gpt-4o".to_string()));
    }

    #[test]
    fn read_config_default_model_missing_key() {
        let settings = serde_json::json!({ "verbose": true });
        let model = settings
            .get("default_model")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());
        assert_eq!(model, None);
    }

    #[test]
    fn read_config_default_model_non_string_value() {
        let settings = serde_json::json!({ "default_model": 42 });
        let model = settings
            .get("default_model")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());
        assert_eq!(model, None); // non-string returns None
    }
}

#[cfg(test)]
mod api_url_config_tests {
    use crate::cli::config_manager::{
        DEFAULT_API_URL, KNOWN_SETTINGS, read_config_api_url_from, resolve_api_url_with,
        save_latest_capture,
    };

    fn no_env() -> Option<String> {
        None
    }
    fn no_config() -> Result<Option<String>, String> {
        Ok(None)
    }
    fn env_val(url: &str) -> impl FnOnce() -> Option<String> {
        let s = url.to_string();
        move || Some(s)
    }
    fn config_val(url: &str) -> impl FnOnce() -> Result<Option<String>, String> {
        let s = url.to_string();
        move || Ok(Some(s))
    }

    #[test]
    fn flag_wins_over_env_and_config() {
        let url = resolve_api_url_with(
            Some("http://flag:8000"),
            env_val("http://env:8000"),
            config_val("http://config:8000"),
        )
        .expect("flag should win");
        assert_eq!(url, "http://flag:8000");
    }

    #[test]
    fn env_wins_over_config() {
        let url = resolve_api_url_with(
            None,
            env_val("http://env:8000"),
            config_val("http://config:8000"),
        )
        .expect("env should win");
        assert_eq!(url, "http://env:8000");
    }

    #[test]
    fn config_wins_over_default() {
        let url = resolve_api_url_with(None, no_env, config_val("http://config:8000"))
            .expect("config should win");
        assert_eq!(url, "http://config:8000");
    }

    #[test]
    fn falls_back_to_default_when_all_none() {
        let url = resolve_api_url_with(None, no_env, no_config).expect("default should apply");
        assert_eq!(url, DEFAULT_API_URL);
    }

    #[test]
    fn trailing_slash_stripped_from_flag() {
        let url = resolve_api_url_with(Some("http://flag:8000/"), no_env, no_config)
            .expect("flag should trim slash");
        assert_eq!(url, "http://flag:8000");
    }

    #[test]
    fn trailing_slash_stripped_from_env() {
        let url = resolve_api_url_with(None, env_val("http://env:8000/"), no_config)
            .expect("env should trim slash");
        assert_eq!(url, "http://env:8000");
    }

    #[test]
    fn trailing_slash_stripped_from_config() {
        let url = resolve_api_url_with(None, no_env, config_val("http://config:8000/"))
            .expect("config should trim slash");
        assert_eq!(url, "http://config:8000");
    }

    #[test]
    fn config_error_is_propagated() {
        let err = resolve_api_url_with(None, no_env, || Err("broken".to_string()))
            .expect_err("config error should not fall through");
        assert_eq!(err, "broken");
    }

    #[test]
    fn api_url_is_known_setting() {
        assert!(
            KNOWN_SETTINGS.iter().any(|(k, _)| *k == "api_url"),
            "api_url must be in KNOWN_SETTINGS"
        );
    }

    /// Integration test: `read_config_api_url` actually reads `settings.json` from disk.
    #[test]
    fn read_config_api_url_reads_real_file() {
        let tmp = tempfile::tempdir().unwrap();
        let astra_dir = tmp.path().join(".astra");
        std::fs::create_dir_all(&astra_dir).unwrap();
        let settings = astra_dir.join("settings.json");
        std::fs::write(
            &settings,
            r#"{"api_url":"http://from-disk:9999","default_model":"gpt-4"}"#,
        )
        .unwrap();

        let result = read_config_api_url_from(Some(&settings));
        assert_eq!(
            result.unwrap().as_deref(),
            Some("http://from-disk:9999"),
            "read_config_api_url should read from disk"
        );
    }

    #[test]
    fn read_config_api_url_returns_none_when_key_missing() {
        let tmp = tempfile::tempdir().unwrap();
        let astra_dir = tmp.path().join(".astra");
        std::fs::create_dir_all(&astra_dir).unwrap();
        std::fs::write(astra_dir.join("settings.json"), r#"{}"#).unwrap();

        let settings = astra_dir.join("settings.json");
        let result = read_config_api_url_from(Some(&settings));
        assert_eq!(result.unwrap(), None);
    }

    #[test]
    fn capture_download_writes_only_the_matching_payload() {
        let dir = tempfile::tempdir().unwrap();
        let body = r#"{"session_id":"s","artifact_id":"a","artifact_kind":"llm_capture","status":"active","content":{"request": [1,2,3]}}"#;
        for output in [
            dir.path().to_path_buf(),
            dir.path().join("nested/custom.json"),
        ] {
            let path = save_latest_capture(body, "s", "llm_capture", Some(&output)).unwrap();
            let expected = if output.is_dir() {
                output.join("llm_capture_a.json")
            } else {
                output
            };
            assert_eq!(path, expected);
            assert_eq!(
                std::fs::read_to_string(&path).unwrap(),
                r#"{"request": [1,2,3]}"#
            );
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                assert_eq!(
                    std::fs::metadata(path).unwrap().permissions().mode() & 0o077,
                    0
                );
            }
        }
    }

    #[test]
    fn capture_download_rejects_missing_expired_or_unrelated_data_before_writing() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("existing.json");
        std::fs::write(&target, "keep").unwrap();
        let body = serde_json::json!({"session_id":"s","artifact_id":"a","artifact_kind":"llm_capture","status":"active","content":{"ok":true}});
        for (key, value) in [
            ("session_id", "other"),
            ("artifact_kind", "other"),
            ("artifact_id", "../unsafe"),
            ("status", "expired"),
            ("content", ""),
        ] {
            let mut invalid = body.clone();
            invalid[key] = if value.is_empty() {
                serde_json::Value::Null
            } else {
                value.into()
            };
            assert!(
                save_latest_capture(&invalid.to_string(), "s", "llm_capture", Some(&target))
                    .is_err()
            );
        }
        assert!(
            save_latest_capture(
                r#"{"artifact_id":"a","download_url":"/signed"}"#,
                "s",
                "llm_capture",
                Some(&target)
            )
            .is_err()
        );
        assert_eq!(std::fs::read_to_string(target).unwrap(), "keep");
    }
}
