//! Background task proxy — data projection, persistence, and output queries.
//!
//! Pure data layer. No TUI type dependencies.
//! For TUI rendering, see [`super::bg_task_rendering`].

//! Background task proxy and projection functions.
//!
//! Bridges between [`crate::edge_tools::background_tasks::BackgroundTaskRegistry`] and
//! the TUI rendering layer ([`super::bottom_pane::background_task_view`]).
//! Extracted from `event_loop.rs` to keep the event loop focused on
//! orchestration.

use std::{collections::BTreeMap, sync::Arc};

use crate::background_task_error::BackgroundTaskError;
use astra_services::SessionArtifactStore;

pub(crate) fn background_task_rejected_fanout_slot_id(group_id: &str, slot_index: usize) -> String {
    format!("fanout:{group_id}:slot:{slot_index}:spawn_rejected")
}

pub(crate) fn background_task_rejected_fanout_slot_label(
    slot: &astra_turn_core::orchestration_fanout_group::AgentFanoutSlot,
) -> String {
    let requested = slot.requested_description.trim();
    if !requested.is_empty() {
        return requested.to_string();
    }
    let role = slot.role.trim();
    if !role.is_empty() {
        return role.to_string();
    }
    let ordinal = slot.slot_index.saturating_add(1);
    format!("fanout slot {ordinal}")
}

pub(crate) fn background_local_agent_fanout_projection(
    slot: &astra_turn_core::orchestration_fanout_group::AgentFanoutSlotIdentity,
    group_title: Option<&str>,
    slot_label: &str,
) -> astra_services::session_workspace::BackgroundLocalAgentFanoutProjection {
    let group_title = group_title
        .map(str::trim)
        .filter(|title| !title.is_empty())
        .unwrap_or(slot.group_id.as_str())
        .to_string();
    astra_services::session_workspace::BackgroundLocalAgentFanoutProjection {
        group_id: slot.group_id.clone(),
        group_title,
        target_count: slot.target_count,
        slot_index: slot.slot_index,
        slot_label: slot_label.to_string(),
    }
}

pub(crate) const LOCAL_AGENT_OUTPUT_TAIL_CHARS: usize = 8192;

/// Build the presentation view before applying an arbitrary byte offset.
/// Local-agent/fanout text is not an authoritative source read, so this is a
/// display-only boundary.  Offsets and totals intentionally refer to the
/// redacted view; otherwise a page starting inside a credential can leak a
/// regex-unrecognisable fragment.
pub(crate) fn safe_output_window(
    raw: &str,
    offset: u64,
    max_bytes: usize,
) -> (String, u64, u64, u64) {
    let (output, end, total_bytes, total_lines) =
        astra_text_utils::credential_redaction::redacted_output_window(
            raw,
            offset as usize,
            max_bytes,
        );
    (output, end as u64, total_bytes as u64, total_lines as u64)
}

pub(crate) fn local_agent_status_projection(
    status: &astra_turn_core::orchestration_types::AgentStatus,
) -> (&'static str, Option<String>, Option<String>) {
    use astra_turn_core::orchestration_types::AgentStatus;

    match status {
        AgentStatus::Initializing => ("pending", None, None),
        AgentStatus::Running { activity } => (
            "running",
            Some(activity.clone()).filter(|activity| !activity.trim().is_empty()),
            None,
        ),
        AgentStatus::Idle => (
            "waiting_for_input",
            Some("Agent is waiting for input.".to_string()),
            None,
        ),
        AgentStatus::Waiting { reason } => (
            "waiting_for_input",
            Some(format!("Agent is waiting: {reason}")),
            None,
        ),
        AgentStatus::Paused { reason } => (
            "waiting_for_input",
            Some(format!("Agent is paused: {reason}")),
            None,
        ),
        AgentStatus::Completed {
            result,
            finish_reason,
        } => (
            "completed",
            Some(result.clone()).filter(|result| !result.trim().is_empty()),
            finish_reason.clone(),
        ),
        AgentStatus::Interrupted {
            partial_result,
            finish_reason,
        } => (
            "interrupted",
            Some(partial_result.clone()).filter(|result| !result.trim().is_empty()),
            Some(finish_reason.clone()),
        ),
        AgentStatus::Failed {
            error,
            finish_reason,
            ..
        } => (
            "failed",
            Some(error.clone()).filter(|error| !error.trim().is_empty()),
            finish_reason.clone().or_else(|| Some(error.clone())),
        ),
        AgentStatus::Cancelled { reason, .. } => (
            "cancelled",
            Some(reason.clone()).filter(|reason| !reason.trim().is_empty()),
            Some(if reason.trim().is_empty() {
                "cancelled".to_string()
            } else {
                reason.clone()
            }),
        ),
    }
}

pub(crate) fn local_agent_output_tail(output: Option<String>) -> Option<String> {
    output.and_then(|output| {
        let trimmed = output.trim();
        if trimmed.is_empty() {
            return None;
        }
        Some(
            astra_text_utils::credential_redaction::redacted_output_tail_chars(
                &output,
                LOCAL_AGENT_OUTPUT_TAIL_CHARS,
            ),
        )
    })
}

pub(crate) fn background_local_agent_projection_from_info(
    agent: &astra_turn_core::orchestration_types::SpawnedAgentInfo,
    fanout_title: Option<&str>,
) -> Option<astra_services::session_workspace::BackgroundLocalAgentTaskProjection> {
    let (status, output, terminal_reason) = local_agent_status_projection(&agent.status);
    let started_at_ms = agent
        .started_at
        .duration_since(std::time::UNIX_EPOCH)
        .ok()
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0);
    let ended_at_ms = agent
        .ended_at
        .and_then(|ended_at| ended_at.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|duration| duration.as_millis() as u64);

    Some(
        astra_services::session_workspace::BackgroundLocalAgentTaskProjection {
            id: agent.agent_id.clone(),
            run_id: agent.run_id.clone(),
            parent_run_id: agent.parent_run_id.clone(),
            status: status.to_string(),
            title: agent.description.clone(),
            started_at_ms,
            ended_at_ms,
            output_tail: local_agent_output_tail(output),
            terminal_reason,
            fanout: agent.fanout_slot.as_ref().map(|slot| {
                background_local_agent_fanout_projection(slot, fanout_title, &agent.description)
            }),
        },
    )
}

pub(crate) async fn export_background_local_agent_task_projections(
    agent_spawner: Option<&Arc<astra_runtime::orchestration::DynamicAgentSpawner>>,
    restored: &[astra_services::session_workspace::BackgroundLocalAgentTaskProjection],
) -> Vec<astra_services::session_workspace::BackgroundLocalAgentTaskProjection> {
    let snapshot = super::local_agent_snapshot::LocalAgentSnapshot::capture(agent_spawner).await;
    export_background_local_agent_task_projections_from_snapshot(&snapshot, restored)
}

pub(crate) fn export_background_local_agent_task_projections_from_snapshot(
    snapshot: &super::local_agent_snapshot::LocalAgentSnapshot,
    restored: &[astra_services::session_workspace::BackgroundLocalAgentTaskProjection],
) -> Vec<astra_services::session_workspace::BackgroundLocalAgentTaskProjection> {
    let mut by_id: BTreeMap<
        String,
        astra_services::session_workspace::BackgroundLocalAgentTaskProjection,
    > = restored
        .iter()
        .cloned()
        .map(|projection| (projection.id.clone(), projection))
        .collect();

    if snapshot.available {
        let fanout_titles = snapshot.fanout_titles();
        for agent in &snapshot.agents {
            let fanout_title = agent
                .fanout_slot
                .as_ref()
                .and_then(|slot| fanout_titles.get(&slot.group_id).map(String::as_str));
            if let Some(mut projection) =
                background_local_agent_projection_from_info(agent, fanout_title)
            {
                if projection.ended_at_ms.is_some()
                    && let Some(existing_ended_at_ms) = by_id
                        .get(&projection.id)
                        .and_then(|existing| existing.ended_at_ms)
                {
                    projection.ended_at_ms = Some(existing_ended_at_ms);
                }
                by_id.insert(projection.id.clone(), projection);
            }
        }
    }

    let mut projections: Vec<_> = by_id.into_values().collect();
    projections.sort_by(|a, b| a.started_at_ms.cmp(&b.started_at_ms).then(a.id.cmp(&b.id)));
    projections
}

pub(crate) fn background_task_output_dir(session_id: Option<&str>) -> std::path::PathBuf {
    static UNBOUND_PROCESS_SCOPE: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    let scope = session_id
        .filter(|sid| astra_core::session_id::validate(sid).is_ok())
        .map_or_else(
            || {
                UNBOUND_PROCESS_SCOPE
                    .get_or_init(|| {
                        let started_at = std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .unwrap_or_default()
                            .as_nanos();
                        format!("unbound-{}-{started_at:x}", std::process::id())
                    })
                    .as_str()
            },
            |session_id| session_id,
        );
    // A TUI can launch work before the server assigns its durable session id.
    // Give that pre-binding window a process-unique owner: the old shared
    // `default/bg-shell-1.stdout` path let a second Astra process overwrite
    // the first session's only failure evidence.
    std::env::temp_dir()
        .join("astra")
        .join("bg_tasks")
        .join(scope)
}

pub(crate) async fn restore_background_task_projections(
    background_registry: &mut crate::edge_tools::background_tasks::BackgroundTaskRegistry,
    session_id: Option<&str>,
) -> Vec<astra_services::session_workspace::BackgroundLocalAgentTaskProjection> {
    let Some(session_id) = session_id.filter(|sid| !sid.is_empty()) else {
        return Vec::new();
    };
    let session_id_owned = session_id.to_string();
    let owner = background_registry.owner_scope().clone();
    let workspace_result = match tokio::task::spawn_blocking(move || {
        astra_services::session_workspace::read_workspace_optional_for_owner(
            &owner,
            &session_id_owned,
        )
    })
    .await
    {
        Ok(result) => result,
        Err(error) => {
            tracing::warn!(
                session_id = %session_id,
                error = %error,
                "workspace background projection read task failed"
            );
            return Vec::new();
        }
    };
    let workspace = match workspace_result {
        Ok(Some(workspace)) => workspace,
        Ok(None) => return Vec::new(),
        Err(error) => {
            tracing::warn!(
                session_id = %session_id,
                error = %error,
                "failed to read workspace background shell projections"
            );
            return Vec::new();
        }
    };
    let local_agent_projections = workspace.background_local_agent_tasks.clone();
    if let Err(error) =
        background_registry.restore_shell_task_projections(workspace.background_shell_tasks)
    {
        tracing::warn!(
            session_id = %session_id,
            error = %error,
            "failed to restore workspace background shell projections"
        );
    }
    local_agent_projections
}

pub(crate) async fn persist_background_task_projections_if_changed(
    background_registry: &mut crate::edge_tools::background_tasks::BackgroundTaskRegistry,
    session_id: Option<&str>,
    model: Option<&str>,
    last_persisted: &mut Vec<astra_services::session_workspace::BackgroundShellTaskProjection>,
    reporter: Option<&super::file_writer::TuiFileWriter>,
) {
    let Some(session_id) = session_id.filter(|sid| !sid.is_empty()) else {
        if background_registry.has_unsettled_shell_tasks()
            && let Some(reporter) = reporter
        {
            reporter.report_failure(
                "Background task history",
                std::path::PathBuf::new(),
                "no session is bound yet; unconfirmed task details may be lost on exit or restart. Record important details before exiting".into(),
            );
        }
        return;
    };
    let projections = background_registry.export_shell_task_projections();
    if projections == *last_persisted {
        return;
    }

    let session_id_owned = session_id.to_string();
    let model = model.unwrap_or("default").to_string();
    let projections_for_write = projections.clone();
    let owner = background_registry.owner_scope().clone();
    let write_owner = owner.clone();
    let persisted = tokio::task::spawn_blocking(move || {
        astra_services::session_workspace::update_workspace_for_owner(
            &write_owner,
            &session_id_owned,
            || astra_services::session_workspace::WorkspaceMetadata::new(&session_id_owned, &model),
            |workspace| {
                workspace.background_shell_tasks = projections_for_write;
                workspace.updated_at = chrono::Utc::now().to_rfc3339();
            },
        )
    })
    .await;
    match persisted {
        Ok(Ok(())) => {
            *last_persisted = projections;
            report_workspace_projection_recovery(
                reporter,
                super::file_writer::BackgroundProjectionKind::Shell,
                &owner,
                session_id,
            );
        }
        Ok(Err(error)) => report_workspace_projection_error(
            reporter,
            super::file_writer::BackgroundProjectionKind::Shell,
            &owner,
            session_id,
            error.to_string(),
        ),
        Err(error) => report_workspace_projection_error(
            reporter,
            super::file_writer::BackgroundProjectionKind::Shell,
            &owner,
            session_id,
            error.to_string(),
        ),
    }
}

fn report_workspace_projection_error(
    reporter: Option<&super::file_writer::TuiFileWriter>,
    target: super::file_writer::BackgroundProjectionKind,
    owner: &astra_services::OwnerScope,
    session_id: &str,
    error: String,
) {
    let message = format!(
        "{error}; background task results may be lost on restart. Record important details before exiting"
    );
    if let Some(reporter) = reporter {
        reporter.report_projection_failure(
            target,
            workspace_projection_path(owner, session_id),
            message,
        );
    } else {
        tracing::warn!(session_id, %message, "failed to persist background task projections");
    }
}

fn workspace_projection_path(
    owner: &astra_services::OwnerScope,
    session_id: &str,
) -> std::path::PathBuf {
    astra_services::local_session_artifact_store()
        .session_dir_for_owner(owner, session_id)
        .map(|dir| dir.join("workspace.yaml"))
        .unwrap_or_else(|_| "workspace.yaml".into())
}

fn report_workspace_projection_recovery(
    reporter: Option<&super::file_writer::TuiFileWriter>,
    target: super::file_writer::BackgroundProjectionKind,
    owner: &astra_services::OwnerScope,
    session_id: &str,
) {
    if let Some(reporter) = reporter {
        reporter.report_recovery(target, workspace_projection_path(owner, session_id));
    }
}

pub(crate) async fn persist_background_local_agent_task_projections_if_changed(
    owner: &astra_services::OwnerScope,
    agent_spawner: Option<&Arc<astra_runtime::orchestration::DynamicAgentSpawner>>,
    restored_local_agents: &[astra_services::session_workspace::BackgroundLocalAgentTaskProjection],
    session_id: Option<&str>,
    model: Option<&str>,
    last_persisted: &mut Vec<astra_services::session_workspace::BackgroundLocalAgentTaskProjection>,
    reporter: Option<&super::file_writer::TuiFileWriter>,
) -> Vec<astra_services::session_workspace::BackgroundLocalAgentTaskProjection> {
    let snapshot = super::local_agent_snapshot::LocalAgentSnapshot::capture(agent_spawner).await;
    persist_background_local_agent_task_projections_from_snapshot_if_changed(
        owner,
        &snapshot,
        restored_local_agents,
        session_id,
        model,
        last_persisted,
        reporter,
    )
    .await
}

pub(crate) async fn persist_background_local_agent_task_projections_from_snapshot_if_changed(
    owner: &astra_services::OwnerScope,
    snapshot: &super::local_agent_snapshot::LocalAgentSnapshot,
    restored_local_agents: &[astra_services::session_workspace::BackgroundLocalAgentTaskProjection],
    session_id: Option<&str>,
    model: Option<&str>,
    last_persisted: &mut Vec<astra_services::session_workspace::BackgroundLocalAgentTaskProjection>,
    reporter: Option<&super::file_writer::TuiFileWriter>,
) -> Vec<astra_services::session_workspace::BackgroundLocalAgentTaskProjection> {
    let projections = export_background_local_agent_task_projections_from_snapshot(
        snapshot,
        restored_local_agents,
    );
    let Some(session_id) = session_id.filter(|sid| !sid.is_empty()) else {
        return projections;
    };
    if projections == *last_persisted {
        return projections;
    }

    let session_id_owned = session_id.to_string();
    let model = model.unwrap_or("default").to_string();
    let projections_for_write = projections.clone();
    let write_owner = owner.clone();
    let persisted = tokio::task::spawn_blocking(move || {
        astra_services::session_workspace::update_workspace_for_owner(
            &write_owner,
            &session_id_owned,
            || astra_services::session_workspace::WorkspaceMetadata::new(&session_id_owned, &model),
            |workspace| {
                workspace.background_local_agent_tasks = projections_for_write;
                workspace.updated_at = chrono::Utc::now().to_rfc3339();
            },
        )
    })
    .await;
    match persisted {
        Ok(Ok(())) => {
            *last_persisted = projections.clone();
            report_workspace_projection_recovery(
                reporter,
                super::file_writer::BackgroundProjectionKind::Agent,
                owner,
                session_id,
            );
        }
        Ok(Err(error)) => report_workspace_projection_error(
            reporter,
            super::file_writer::BackgroundProjectionKind::Agent,
            owner,
            session_id,
            error.to_string(),
        ),
        Err(error) => report_workspace_projection_error(
            reporter,
            super::file_writer::BackgroundProjectionKind::Agent,
            owner,
            session_id,
            error.to_string(),
        ),
    }
    projections
}

pub(crate) fn format_background_task_output_read_error(error: &BackgroundTaskError) -> String {
    match error {
        BackgroundTaskError::NotFound { task_id } => {
            format!("Background task not found: {task_id}")
        }
        BackgroundTaskError::OutputArtifactMissing { .. } => "Output artifact missing".into(),
        BackgroundTaskError::OutputUnavailable { detail, .. } => {
            format!("Output unavailable · {detail}")
        }
        BackgroundTaskError::AlreadyTerminated { .. }
        | BackgroundTaskError::StaleHandle { .. }
        | BackgroundTaskError::CannotStop { .. } => format!("Output unavailable · {error}"),
    }
}

pub(crate) fn format_background_task_stop_error_system_message(
    error: &BackgroundTaskError,
) -> String {
    match error {
        BackgroundTaskError::NotFound { task_id } => {
            format!("Background task not found: {task_id}")
        }
        BackgroundTaskError::AlreadyTerminated { task_id } => {
            format!("Background task {task_id} already finished.")
        }
        BackgroundTaskError::StaleHandle { task_id } => format!(
            "Background task {task_id} cannot be stopped because it was restored from a previous session and no live process handle is available."
        ),
        BackgroundTaskError::CannotStop { task_id } => {
            format!("Background task {task_id} cannot be stopped in its current state.")
        }
        BackgroundTaskError::OutputArtifactMissing { task_id, .. }
        | BackgroundTaskError::OutputUnavailable { task_id, .. } => {
            format!("Failed to stop background task {task_id}: {error}")
        }
    }
}

pub(crate) async fn background_task_output_snapshot(
    background_registry: &mut crate::edge_tools::background_tasks::BackgroundTaskRegistry,
    task_id: &str,
    offset: u64,
    max_bytes: usize,
    latest_if_incomplete: bool,
) -> Result<crate::edge_tools::BgTaskOutputSnapshot, BackgroundTaskError> {
    background_registry.drain_join_set();
    let (status, title, output_ref, output_complete) = {
        let handle = background_registry
            .get(task_id)
            .ok_or_else(|| BackgroundTaskError::not_found(task_id))?;
        (
            handle.work_unit_status(),
            handle.description.clone(),
            handle.output_reference(),
            handle.output_complete(),
        )
    };
    // Sample before reading either stream. A racing write can cause a later
    // duplicate wake, but cannot be acknowledged before it was observable.
    let output_revision = if status.is_terminal() {
        None
    } else {
        background_registry
            .output_activity(task_id)
            .map(|activity| *activity.borrow())
    };
    let (output, end_offset, total_bytes, total_lines) =
        if status.is_terminal() && !(latest_if_incomplete && output_complete == Some(false)) {
            background_registry
                .get_combined_output_since_async(task_id, offset, max_bytes)
                .await?
        } else {
            background_registry
                .get_live_output_async(task_id, max_bytes)
                .await?
        };

    Ok(crate::edge_tools::BgTaskOutputSnapshot {
        kind: "shell".to_string(),
        title: Some(title),
        output,
        end_offset,
        total_bytes,
        total_lines,
        status,
        output_ref,
        output_revision,
        output_complete: background_registry
            .get(task_id)
            .and_then(|handle| handle.output_complete())
            .or(output_complete)
            .filter(|complete| !complete || status.is_terminal()),
    })
}

pub(crate) async fn background_task_output_search_snapshot(
    background_registry: &mut crate::edge_tools::background_tasks::BackgroundTaskRegistry,
    task_id: &str,
    pattern: &str,
    context_lines: usize,
    max_bytes: usize,
) -> Result<crate::edge_tools::BgTaskOutputSearchSnapshot, BackgroundTaskError> {
    background_registry.drain_join_set();
    let (status, title, output_ref, output_complete) = {
        let handle = background_registry
            .get(task_id)
            .ok_or_else(|| BackgroundTaskError::not_found(task_id))?;
        (
            handle.work_unit_status(),
            handle.description.clone(),
            handle.output_reference(),
            handle.output_complete(),
        )
    };
    let (output, matching_lines, truncated) = background_registry
        .search_combined_output_async(task_id, pattern, context_lines, max_bytes)
        .await?;

    Ok(crate::edge_tools::BgTaskOutputSearchSnapshot {
        kind: "shell".to_string(),
        title: Some(title),
        output,
        matching_lines,
        truncated,
        status,
        output_ref,
        output_complete: background_registry
            .get(task_id)
            .and_then(|handle| handle.output_complete())
            .or(output_complete)
            .filter(|complete| !complete || status.is_terminal()),
    })
}

pub(crate) fn background_task_output_snapshot_for_local_agent(
    agent: &astra_turn_core::orchestration_types::SpawnedAgentInfo,
    offset: u64,
    max_bytes: usize,
) -> crate::edge_tools::BgTaskOutputSnapshot {
    use astra_turn_core::orchestration_types::AgentStatus;

    let (status, full_output) = match &agent.status {
        AgentStatus::Initializing => (
            crate::edge_tools::BgTaskOutputStatus::Pending,
            String::new(),
        ),
        AgentStatus::Running { activity } => (
            crate::edge_tools::BgTaskOutputStatus::Running,
            activity.clone(),
        ),
        AgentStatus::Idle => (
            crate::edge_tools::BgTaskOutputStatus::WaitingForInput,
            "Agent is waiting for input.".to_string(),
        ),
        AgentStatus::Waiting { reason } | AgentStatus::Paused { reason } => (
            crate::edge_tools::BgTaskOutputStatus::WaitingForInput,
            format!("Agent is waiting: {reason}"),
        ),
        AgentStatus::Completed { result, .. } => (
            crate::edge_tools::BgTaskOutputStatus::Completed,
            result.clone(),
        ),
        AgentStatus::Interrupted { partial_result, .. } => (
            crate::edge_tools::BgTaskOutputStatus::Interrupted,
            partial_result.clone(),
        ),
        AgentStatus::Failed { error, .. } => (
            crate::edge_tools::BgTaskOutputStatus::Failed,
            agent.status.retained_output().unwrap_or(error).to_owned(),
        ),
        AgentStatus::Cancelled { reason, .. } => (
            crate::edge_tools::BgTaskOutputStatus::Cancelled,
            agent.status.retained_output().unwrap_or(reason).to_owned(),
        ),
    };
    let (output, end, total_bytes, total_lines) =
        safe_output_window(&full_output, offset, max_bytes);
    crate::edge_tools::BgTaskOutputSnapshot {
        kind: "local agent".to_string(),
        title: Some(agent.description.clone()),
        output,
        end_offset: end,
        total_bytes,
        total_lines,
        status,
        output_ref: format!("agent_state: {}", agent.agent_id),
        output_revision: None,
        output_complete: None,
    }
}

pub(crate) fn background_task_output_snapshot_for_local_agent_projection(
    projection: &astra_services::session_workspace::BackgroundLocalAgentTaskProjection,
    offset: u64,
    max_bytes: usize,
) -> crate::edge_tools::BgTaskOutputSnapshot {
    let full_output = projection.output_tail.clone().unwrap_or_default();
    let (output, end, total_bytes, total_lines) =
        safe_output_window(&full_output, offset, max_bytes);
    let status = match crate::edge_tools::BgTaskOutputStatus::parse(&projection.status) {
        Some(status) if status.is_terminal() => status,
        Some(_) => {
            // A workspace projection is last-observed evidence, not a live
            // executor. If no current local-agent snapshot matched this id,
            // reporting a restored `running`/`waiting` row as non-terminal
            // makes task_output wait or poll forever for a process this
            // runtime cannot observe. Keep the captured output but fail
            // closed on lifecycle truth.
            crate::edge_tools::BgTaskOutputStatus::Unavailable
        }
        None => {
            tracing::warn!(
                task_id = projection.id,
                status = projection.status,
                "restored local agent has unknown status; marking output unavailable"
            );
            crate::edge_tools::BgTaskOutputStatus::Unavailable
        }
    };

    crate::edge_tools::BgTaskOutputSnapshot {
        kind: "local agent".to_string(),
        title: Some(projection.title.clone()),
        output,
        end_offset: end,
        total_bytes,
        total_lines,
        status,
        output_ref: format!("workspace_projection: {}", projection.id),
        output_revision: None,
        output_complete: None,
    }
}

pub(crate) fn format_background_task_output_system_message(
    task_id: &str,
    title: &str,
    status: &str,
    offset: u64,
    total_bytes: u64,
    total_lines: u64,
    output: &str,
) -> String {
    format_background_task_output_system_message_for_kind(
        "shell",
        BackgroundTaskOutputSystemMessage {
            task_id,
            title,
            status,
            offset,
            total_bytes,
            total_lines,
            output,
        },
    )
}

pub(crate) struct BackgroundTaskOutputSystemMessage<'a> {
    pub task_id: &'a str,
    pub title: &'a str,
    pub status: &'a str,
    pub offset: u64,
    pub total_bytes: u64,
    pub total_lines: u64,
    pub output: &'a str,
}

pub(crate) fn format_background_task_output_system_message_for_kind(
    kind: &str,
    message: BackgroundTaskOutputSystemMessage<'_>,
) -> String {
    let BackgroundTaskOutputSystemMessage {
        task_id,
        title,
        status,
        offset,
        total_bytes,
        total_lines,
        output,
    } = message;
    let label = background_shell_notification_label(task_id, title);
    let read_label = match kind.trim() {
        "" | "shell" => "Read shell output".to_string(),
        "local agent" => "Read local agent output".to_string(),
        "cloud session" => "Read cloud session output".to_string(),
        "main session" => "Read main session output".to_string(),
        "monitor" => "Read monitor output".to_string(),
        other => format!("Read {other} output"),
    };
    let tail = output.trim_end();
    if tail.is_empty() {
        return format!(
            "{read_label} {task_id} · {label}\n{} · offset {offset} -> {total_bytes} · total {total_bytes} bytes · {total_lines} total lines",
            background_task_empty_output_state(status)
        );
    }

    let line_count = tail.lines().count();
    format!(
        "{read_label} {task_id} · {label}\n{line_count} new {} · offset {offset} -> {total_bytes} · total {total_bytes} bytes · {total_lines} total lines · {}\nOutput chunk:\n{tail}",
        if line_count == 1 { "line" } else { "lines" },
        background_task_status_label(status)
    )
}

pub(crate) fn background_task_empty_output_state(status: &str) -> &'static str {
    match status {
        "pending" => "Pending · no output yet",
        "running" => "No output yet · still running",
        "stopping" => "Stopping · no new output",
        "waiting_for_input" => "Waiting for input · no new output",
        "interrupted" => "Interrupted with no output",
        "completed" => "Completed with no output",
        "failed" => "Failed with no output",
        "cancelled" | "killed" => "Stopped with no output",
        "unavailable" => "Unavailable · stale handle or unsupported runner",
        _ => "No output yet",
    }
}

pub(crate) fn background_task_status_label(status: &str) -> &'static str {
    match status {
        "pending" => "pending",
        "running" => "still running",
        "stopping" => "stopping",
        "waiting_for_input" => "needs input",
        "interrupted" => "interrupted",
        "completed" => "completed",
        "failed" => "failed",
        "cancelled" | "killed" => "stopped",
        "unavailable" => "unavailable",
        _ => "unknown",
    }
}

pub(crate) fn background_task_event_system_message(
    ev: &crate::edge_tools::background_tasks::BgTaskEvent,
) -> Option<String> {
    match ev {
        crate::edge_tools::background_tasks::BgTaskEvent::Completed {
            id,
            title,
            exit_code,
            summary,
        } => {
            let label = background_shell_notification_label(id, title);
            let exit = exit_code
                .map(|code| format!(" (exit {code})"))
                .unwrap_or_default();
            if summary.trim().is_empty() {
                Some(format!("Background shell {label} completed{exit}"))
            } else {
                Some(format!(
                    "Background shell {label} completed{exit}: {summary}"
                ))
            }
        }
        crate::edge_tools::background_tasks::BgTaskEvent::Failed { id, title, error } => {
            Some(format!(
                "Background shell {} failed: {error}",
                background_shell_notification_label(id, title)
            ))
        }
        crate::edge_tools::background_tasks::BgTaskEvent::Killed { id, title } => Some(format!(
            "Background shell {} was stopped",
            background_shell_notification_label(id, title)
        )),
        crate::edge_tools::background_tasks::BgTaskEvent::Started { .. }
        | crate::edge_tools::background_tasks::BgTaskEvent::Updated { .. } => None,
    }
}

pub(crate) fn background_shell_notification_label(id: &str, title: &str) -> String {
    let title = title.trim();
    if title.is_empty() || title == id {
        id.to_string()
    } else {
        format!("\"{}\"", title.replace('"', "\\\""))
    }
}

pub(crate) fn background_task_event_system_messages(
    events: &[crate::edge_tools::background_tasks::BgTaskEvent],
) -> Vec<String> {
    let low_risk_successes = events
        .iter()
        .filter(|ev| {
            matches!(
                ev,
                crate::edge_tools::background_tasks::BgTaskEvent::Completed {
                    exit_code: Some(0),
                    ..
                }
            )
        })
        .count();
    let collapse_successes = low_risk_successes > 1;
    let mut emitted_collapsed_success = false;
    let mut messages = Vec::new();

    for ev in events {
        let is_low_risk_success = matches!(
            ev,
            crate::edge_tools::background_tasks::BgTaskEvent::Completed {
                exit_code: Some(0),
                ..
            }
        );
        if collapse_successes && is_low_risk_success {
            if !emitted_collapsed_success {
                messages.push(format!("{low_risk_successes} background shells completed"));
                emitted_collapsed_success = true;
            }
            continue;
        }

        if let Some(msg) = background_task_event_system_message(ev) {
            messages.push(msg);
        }
    }

    messages
}

#[cfg(test)]
mod tests {
    use super::{background_task_output_dir, background_task_output_search_snapshot};

    #[tokio::test]
    #[serial_test::serial]
    async fn unbound_uncertain_task_warns_then_persists_after_binding() {
        use astra_services::session_workspace::{
            BackgroundShellTaskProjection, BackgroundShellTerminalFacts,
        };
        let temp = crate::tests::test_temp_dir();
        let _guard = astra_services::session_journal::ProcessJournalDirGuard::new(temp.path());
        let mut registry = crate::edge_tools::background_tasks::BackgroundTaskRegistry::new(
            temp.path().join("tasks"),
        );
        let (writer, runtime, mut errors) = super::super::file_writer::spawn();
        let control = super::super::permission_control::ActivePermissionControl::new(
            astra_thin_client::ThinClient::new("http://127.0.0.1:1", None).unwrap(),
            crate::cli::cli_config::cli_utils::cli_owner_auth_snapshot(),
            tokio::sync::watch::channel(None).1,
            tokio::sync::watch::channel(None).1,
            crate::cli::permission_manager::PermissionManager::new(false)
                .permission_control_signal(),
        );
        control.bind_session(" ");
        let mut cache = Vec::new();
        super::persist_background_task_projections_if_changed(
            &mut registry,
            control.bound_session_id().as_deref(),
            None,
            &mut cache,
            Some(&writer),
        )
        .await;
        assert!(
            errors.try_recv().is_err(),
            "ordinary unbound sessions do not warn"
        );
        registry
            .restore_shell_task_projection(BackgroundShellTaskProjection {
                terminal_facts: Some(BackgroundShellTerminalFacts {
                    unobserved: true,
                    outcome_unknown: true,
                    cleanup_unconfirmed: false,
                }),
                id: "unknown-task".into(),
                status: "failed".into(),
                title: "command".into(),
                started_at_ms: 1,
                ended_at_ms: Some(2),
                stdout_path: String::new(),
                stderr_path: String::new(),
                exit_code: None,
                terminal_reason: Some("execution unknown".into()),
            })
            .unwrap();
        for _ in 0..2 {
            super::persist_background_task_projections_if_changed(
                &mut registry,
                control.bound_session_id().as_deref(),
                None,
                &mut cache,
                Some(&writer),
            )
            .await;
        }
        let super::super::file_writer::TuiFileWriteEvent::Failed(first) =
            errors.try_recv().unwrap()
        else {
            panic!("expected failure")
        };
        let super::super::file_writer::TuiFileWriteEvent::Failed(second) =
            errors.try_recv().unwrap()
        else {
            panic!("expected failure")
        };
        assert_eq!(
            first, second,
            "the TUI deduplicates repeated identical warnings"
        );
        assert!(first.path.as_os_str().is_empty());
        assert!(first.user_message().contains("no session is bound yet"));
        control.bind_session("bound-unknown-task");
        control.bind_session("unrelated-session");
        super::persist_background_task_projections_if_changed(
            &mut registry,
            control.bound_session_id().as_deref(),
            None,
            &mut cache,
            Some(&writer),
        )
        .await;
        assert!(matches!(
            errors.try_recv(),
            Ok(super::super::file_writer::TuiFileWriteEvent::ProjectionRecovered { .. })
        ));
        let workspace =
            astra_services::session_workspace::read_workspace("bound-unknown-task").unwrap();
        assert_eq!(workspace.background_shell_tasks[0].id, "unknown-task");
        assert!(
            workspace.background_shell_tasks[0]
                .terminal_facts
                .as_ref()
                .unwrap()
                .outcome_unknown
        );
        runtime.shutdown().await.unwrap();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn failed_workspace_write_warns_user_and_preserves_previous_history() {
        let temp = crate::tests::test_temp_dir();
        let _guard = astra_services::session_journal::ProcessJournalDirGuard::new(temp.path());
        let session_id = "background-projection-full-workspace";
        let mut workspace =
            astra_services::session_workspace::WorkspaceMetadata::new(session_id, "model");
        let base_len = serde_yaml_ng::to_string(&workspace).unwrap().len();
        workspace.summary = Some("x".repeat(1024 * 1024 - base_len - 700));
        astra_services::session_workspace::write_workspace(&workspace).unwrap();

        let mut registry = crate::edge_tools::background_tasks::BackgroundTaskRegistry::new(
            temp.path().join("tasks"),
        );
        registry
            .restore_shell_task_projection(
                astra_services::session_workspace::BackgroundShellTaskProjection {
                    terminal_facts: Some(
                        astra_services::session_workspace::BackgroundShellTerminalFacts {
                            unobserved: true,
                            outcome_unknown: true,
                            cleanup_unconfirmed: true,
                        },
                    ),
                    id: "unknown-task".into(),
                    status: "failed".into(),
                    title: "t".repeat(500),
                    started_at_ms: 1,
                    ended_at_ms: Some(2),
                    stdout_path: String::new(),
                    stderr_path: String::new(),
                    exit_code: None,
                    terminal_reason: Some("r".repeat(1000)),
                },
            )
            .unwrap();
        let (writer, runtime, mut errors) = super::super::file_writer::spawn();
        let mut cache = Vec::new();
        super::persist_background_task_projections_if_changed(
            &mut registry,
            Some(session_id),
            None,
            &mut cache,
            Some(&writer),
        )
        .await;
        let super::super::file_writer::TuiFileWriteEvent::ProjectionFailed {
            error: warning, ..
        } = errors
            .try_recv()
            .expect("failed persistence must reach the TUI")
        else {
            panic!("expected a failure")
        };
        let warning = warning.user_message();
        assert!(warning.contains("may be lost on restart"), "{warning}");
        assert!(warning.contains("Record important details"), "{warning}");
        assert!(cache.is_empty());
        let previous = astra_services::session_workspace::read_workspace(session_id).unwrap();
        assert_eq!(previous.summary, workspace.summary);
        assert!(previous.background_shell_tasks.is_empty());

        astra_services::session_workspace::update_workspace(
            session_id,
            || panic!("workspace exists"),
            |workspace| workspace.summary = None,
        )
        .unwrap();
        super::persist_background_task_projections_if_changed(
            &mut registry,
            Some(session_id),
            None,
            &mut cache,
            Some(&writer),
        )
        .await;
        assert!(matches!(
            errors.try_recv(),
            Ok(
                super::super::file_writer::TuiFileWriteEvent::ProjectionRecovered {
                    kind: super::super::file_writer::BackgroundProjectionKind::Shell,
                    ..
                }
            )
        ));
        let saved = astra_services::session_workspace::read_workspace(session_id).unwrap();
        assert_eq!(saved.background_shell_tasks[0].id, "unknown-task");
        assert!(
            saved.background_shell_tasks[0]
                .terminal_facts
                .as_ref()
                .unwrap()
                .outcome_unknown
        );
        runtime.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn diagnostic_search_observes_live_output_without_completing_the_task() {
        let temp = crate::tests::test_temp_dir();
        let mut registry = crate::edge_tools::background_tasks::BackgroundTaskRegistry::new(
            temp.path().join("tasks"),
        );
        let task_id = registry.spawn_shell("sleep 10", "live diagnostics").await;
        let snapshot =
            background_task_output_search_snapshot(&mut registry, &task_id, "failure", 3, 8192)
                .await
                .unwrap();
        assert!(!snapshot.status.is_terminal());
        assert_eq!(snapshot.matching_lines, 0);
        registry
            .kill_all_and_wait(std::time::Duration::from_secs(3))
            .await;
    }

    #[test]
    fn unbound_background_output_scope_is_process_owned_not_shared_default() {
        let first = background_task_output_dir(None);
        let second = background_task_output_dir(None);

        assert_eq!(first, second, "one process must keep one provisional owner");
        let scope = first
            .file_name()
            .and_then(|scope| scope.to_str())
            .expect("UTF-8 provisional scope");
        assert!(scope.starts_with("unbound-"), "{scope}");
        assert_ne!(scope, "default");
    }

    #[test]
    fn bound_background_output_scope_uses_durable_session_identity() {
        let path = background_task_output_dir(Some("session-123"));
        assert_eq!(
            path.file_name().and_then(|scope| scope.to_str()),
            Some("session-123")
        );
    }

    #[test]
    fn invalid_session_ids_never_escape_the_private_output_root() {
        let unbound = background_task_output_dir(None);
        for id in ["../workspace", "/absolute/path", "a/b", ".."] {
            assert_eq!(background_task_output_dir(Some(id)), unbound);
        }
    }

    #[test]
    fn terminal_status_is_derived_from_the_shared_protocol() {
        use crate::edge_tools::BgTaskOutputStatus;

        for status in [
            BgTaskOutputStatus::Completed,
            BgTaskOutputStatus::Failed,
            BgTaskOutputStatus::Interrupted,
            BgTaskOutputStatus::Cancelled,
            BgTaskOutputStatus::Unavailable,
        ] {
            assert!(status.is_terminal(), "{status:?}");
        }
        for status in [
            BgTaskOutputStatus::Pending,
            BgTaskOutputStatus::Running,
            BgTaskOutputStatus::Stopping,
            BgTaskOutputStatus::WaitingForInput,
        ] {
            assert!(!status.is_terminal(), "{status:?}");
        }
    }
}
