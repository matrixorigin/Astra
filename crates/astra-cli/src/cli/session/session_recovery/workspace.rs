//! Workspace metadata: build, sync plan/session/context-trace fields, snapshot.
use crate::cli::session::session_state::SessionState;

/// Sync session state fields to workspace for resume capability.
pub(crate) fn sync_session_state_to_workspace(
    state: &SessionState,
    ws: &mut astra_services::session_workspace::WorkspaceMetadata,
) {
    ws.last_persistence_error = state.session_persistence_error.clone();
    ws.permission_mode = Some(state.perm_manager.mode().to_string());
}

pub(crate) use astra_runtime::observability::context_trace_signal_from_trace;

pub(crate) fn latest_context_trace_signal(
    state: &SessionState,
) -> Option<astra_services::session_workspace::ContextTraceSignal> {
    if let Some(trace) = state.latest_context_assembly_trace.as_ref() {
        return Some(context_trace_signal_from_trace(&trace.trace));
    }
    let obs = state.observability_session.as_ref()?;
    let guard = obs.read().ok()?;
    astra_runtime::observability::latest_context_trace_signal(&guard)
}

pub(crate) fn sync_context_trace_to_workspace(
    state: &SessionState,
    ws: &mut astra_services::session_workspace::WorkspaceMetadata,
) {
    ws.last_context_trace = latest_context_trace_signal(state);
}

pub(crate) fn fresh_workspace_metadata(
    state: &SessionState,
    sid: &str,
) -> astra_services::session_workspace::WorkspaceMetadata {
    astra_services::session_workspace::WorkspaceMetadata::new(
        sid,
        state.model.as_deref().unwrap_or("default"),
    )
}

pub(crate) fn session_workspace_git_root(session_id: Option<&str>) -> Option<String> {
    let session_id = session_id?;
    match astra_services::session_workspace::read_workspace_optional(session_id) {
        Ok(Some(workspace)) => workspace.git_root,
        Ok(None) => None,
        Err(error) => {
            astra_core::agent_warn!(
                "workspace",
                "failed to read workspace for git snapshot: {error}"
            );
            None
        }
    }
}

pub(crate) fn workspace_metadata_from_live_state_after_read_failure(
    state: &SessionState,
    sid: &str,
    error: &std::io::Error,
) -> astra_services::session_workspace::WorkspaceMetadata {
    match astra_services::session_workspace::backup_invalid_workspace_file(sid) {
        Ok(Some(backup_path)) => {
            astra_core::agent_warn!(
                "workspace",
                "rebuilding workspace metadata from live state after read failure: {error}; preserved previous workspace at {}",
                backup_path.display()
            );
        }
        Ok(None) => {
            astra_core::agent_warn!(
                "workspace",
                "rebuilding workspace metadata from live state after read failure: {error}"
            );
        }
        Err(backup_error) => {
            astra_core::agent_warn!(
                "workspace",
                "rebuilding workspace metadata from live state after read failure: {error}; failed to preserve prior workspace: {backup_error}"
            );
        }
    }
    fresh_workspace_metadata(state, sid)
}

pub(crate) fn workspace_metadata_from_live_state(
    state: &SessionState,
    sid: &str,
) -> astra_services::session_workspace::WorkspaceMetadata {
    let mut ws = match astra_services::session_workspace::read_workspace_optional(sid) {
        Ok(Some(ws)) => ws,
        Ok(None) => fresh_workspace_metadata(state, sid),
        Err(error) => workspace_metadata_from_live_state_after_read_failure(state, sid, &error),
    };
    sync_live_state_into_workspace(state, sid, &mut ws);
    ws
}

fn sync_live_state_into_workspace(
    state: &SessionState,
    sid: &str,
    ws: &mut astra_services::session_workspace::WorkspaceMetadata,
) {
    let journal_state = match super::super::session_runtime::session_state_from_journal(sid) {
        Ok(state) => state,
        Err(error) => {
            astra_core::agent_warn!(
                "workspace",
                "rebuilding workspace metadata from live state without journal state: {error}"
            );
            super::super::session_runtime::RestoredSessionState::default()
        }
    };
    ws.turn_count = state.turn.max(ws.turn_count).max(journal_state.turn);
    ws.total_tokens_in = state
        .total_prompt_tokens
        .max(ws.total_tokens_in)
        .max(journal_state.total_prompt_tokens);
    ws.total_tokens_out = state
        .total_completion_tokens
        .max(ws.total_tokens_out)
        .max(journal_state.total_completion_tokens);
    ws.total_cache_read_tokens = state
        .total_cache_read_tokens
        .max(ws.total_cache_read_tokens)
        .max(journal_state.total_cache_read_tokens);
    ws.total_cache_creation_tokens = state
        .total_cache_creation_tokens
        .max(ws.total_cache_creation_tokens)
        .max(journal_state.total_cache_creation_tokens);
    ws.status = "active".to_string();
    ws.updated_at = chrono::Utc::now().to_rfc3339();
    match astra_services::session_checkpoint::read_checkpoint_turns(sid) {
        Ok(turns) => {
            if !turns.is_empty() || ws.checkpoints.is_empty() {
                ws.checkpoints = turns;
            }
        }
        Err(error) => {
            astra_core::agent_warn!(
                "workspace",
                "failed to read checkpoint index while rebuilding workspace: {error}"
            );
        }
    }
    sync_context_trace_to_workspace(state, ws);
    sync_session_state_to_workspace(state, ws);
}
