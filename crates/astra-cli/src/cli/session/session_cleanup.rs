//! Session finalization.
//!
//! This module handles cleanup tasks when an interactive session ends:
//! - Writing session end journal events
//! - Finalizing workspace state
//! - Ending observability sessions

use astra_services::session_journal;

use super::session_guard::ShutdownSignal;
use crate::cli::session::session_state::SessionState;

/// Why the interactive session is exiting. The TUI uses this reason to decide:
///   * whether to print the "Session … saved. To resume: …" hint
///   * whether to clear `last_session_id` from the credentials file
///     (so the next `astra` launch does NOT keep offering this sid for resume)
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum SessionExit {
    /// User typed `/exit` / `/quit` (or any slash command that returned
    /// the exit sentinel).
    Command,
    /// Ctrl-D / ESC at idle composer — true EOF. The user is walking
    /// away from this session intentionally, so clear `last_session_id`.
    Eof,
    /// Ctrl-C at idle. Treated like a "cancel" rather than EOF: the
    /// session is saved (and resumable via the hint) but
    /// `last_session_id` stays put so the next launch can still offer `/resume`.
    Interrupt,
    /// SIGTERM / SIGHUP received.
    Shutdown(ShutdownSignal),
    /// The TUI loop bailed with an error (terminal draw failure, etc.).
    /// Session stays addressable so the user can investigate and
    /// the next launch can still offer `/resume`.
    Error,
}

fn should_show_resume_hint(reason: SessionExit) -> bool {
    // Error path skips the hint: the loop crashed, so we don't want to
    // imply the session is in a clean resumable state.
    !matches!(reason, SessionExit::Error)
}

pub(crate) fn resume_hint_for_exit(
    reason: SessionExit,
    session_id: Option<&str>,
) -> Option<(String, String)> {
    if !should_show_resume_hint(reason) {
        return None;
    }
    let session_id = session_id.filter(|id| !id.is_empty())?;
    session_journal::validate_session_id(session_id).ok()?;
    let session_argument = if session_id
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
    {
        session_id.to_string()
    } else {
        crate::edge_tools::shell_escape(session_id)
    };
    Some((
        "Resume this session with:".to_string(),
        format!("astra --resume {session_argument}"),
    ))
}

/// Commit the local session boundary and release process-local resources.
pub(crate) fn finalize_session(state: &mut SessionState) -> Result<(), String> {
    let result = SessionFinalization::capture(state)
        .run()
        .map_err(|error| error.to_string());
    if let Err(error) = &result {
        state.session_persistence_error = Some(error.clone());
    }
    result
}

/// The canonical finalizer's owned input. Login can supervise this work without
/// borrowing the terminal state or reselecting its artifact owner.
pub(crate) struct SessionFinalization {
    owner: astra_services::OwnerScope,
    journal: Option<(String, std::path::PathBuf)>,
    session_id: Option<String>,
    turn: u32,
    require_existing_journal: bool,
    observability_hub: Option<std::sync::Arc<astra_runtime::observability::ObservabilityHub>>,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum SessionFinalizationError {
    #[error("{0}")]
    BeforeEnd(String),
    #[error("{0}")]
    EndUnconfirmed(String),
}

impl SessionFinalization {
    pub(crate) fn capture(state: &SessionState) -> Self {
        Self {
            owner: state
                .journal
                .as_ref()
                .map_or_else(astra_services::local_owner_scope, |journal| {
                    journal.owner_scope().clone()
                }),
            journal: state
                .journal
                .as_ref()
                .map(|journal| (journal.session_id().to_owned(), journal.path().clone())),
            session_id: state.session_id.clone(),
            turn: state.turn,
            require_existing_journal: false,
            observability_hub: state.observability_hub.clone(),
        }
    }

    pub(crate) fn capture_for_password_switch(state: &SessionState) -> Self {
        let mut finalization = Self::capture(state);
        // Lazy writers and a server-restored session can legitimately have no
        // local file yet. Never manufacture end-only history for a local turn.
        finalization.require_existing_journal = state.session_id.is_some()
            && state.server_resume_attachment.is_none()
            && (state.turn > 0 || !state.history.is_empty() || state.last_turn_event.is_some());
        finalization
    }

    pub(crate) fn run(self) -> Result<(), SessionFinalizationError> {
        let journal_id = self.journal.as_ref().map(|(sid, _)| sid).or_else(|| {
            self.session_id
                .as_ref()
                .filter(|_| self.require_existing_journal)
        });
        let journal = journal_id
            .map(|sid| session_journal::JournalWriter::for_owner(&self.owner, sid))
            .transpose()
            .map_err(|error| {
                SessionFinalizationError::BeforeEnd(format!(
                    "failed to open session finalization journal: {error}"
                ))
            })?;
        if let (Some(writer), Some((_, expected))) = (&journal, &self.journal)
            && writer.path() != expected
        {
            return Err(SessionFinalizationError::BeforeEnd(
                "session journal location changed during finalization".into(),
            ));
        }
        commit_session_durable_boundary(
            &self.owner,
            journal.as_ref(),
            self.session_id.as_deref(),
            self.turn,
            self.require_existing_journal,
        )?;
        finish_session_process_boundary(
            self.observability_hub.as_ref(),
            self.session_id.as_deref(),
        );
        Ok(())
    }
}

/// Commit the local session boundary during signal-driven shutdown.
/// The journal append is idempotent.
pub(crate) fn finalize_session_durable_boundary(state: &mut SessionState) -> Result<(), String> {
    let result = commit_session_durable_boundary(
        &state
            .journal
            .as_ref()
            .map_or_else(astra_services::local_owner_scope, |journal| {
                journal.owner_scope().clone()
            }),
        state.journal.as_ref(),
        state.session_id.as_deref(),
        state.turn,
        false,
    )
    .map_err(|error| error.to_string());
    if let Err(error) = &result {
        state.session_persistence_error = Some(error.clone());
    }
    result
}

fn commit_session_durable_boundary(
    owner: &astra_services::OwnerScope,
    journal: Option<&session_journal::JournalWriter>,
    session_id: Option<&str>,
    turn: u32,
    require_existing_journal: bool,
) -> Result<(), SessionFinalizationError> {
    if let Some(journal) = journal {
        journal
            .try_append_session_end(turn, require_existing_journal)
            .map_err(|error| {
                let message = format!("failed to commit session end: {error}");
                match error {
                    session_journal::SessionEndWriteError::BeforeWrite(_) => {
                        SessionFinalizationError::BeforeEnd(message)
                    }
                    session_journal::SessionEndWriteError::Unconfirmed(_) => {
                        SessionFinalizationError::EndUnconfirmed(message)
                    }
                }
            })?;
        crate::cli::cloud_sync::schedule_sync_outbox_journal_ingestion_for_owner(
            journal.owner_scope(),
            journal.session_id(),
        );
    }
    if turn > 0
        && let Some(sid) = session_id
    {
        astra_services::session_workspace::finalize_workspace_on_end_for_owner(owner, sid)
            .map_err(|error| {
                SessionFinalizationError::EndUnconfirmed(format!(
                    "failed to finalize session workspace: {error}"
                ))
            })?;
    }
    Ok(())
}

/// Release process-local session state after the durable boundary is safe.
pub(crate) fn finalize_session_process_boundary(state: &mut SessionState) {
    finish_session_process_boundary(
        state.observability_hub.as_ref(),
        state.session_id.as_deref(),
    );
}

fn finish_session_process_boundary(
    hub: Option<&std::sync::Arc<astra_runtime::observability::ObservabilityHub>>,
    session_id: Option<&str>,
) {
    if let (Some(hub), Some(session_id)) = (hub, session_id) {
        let _ = hub.end_session(session_id);
    }
    if let Some(sid) = session_id {
        // This is the actual session boundary, so the canonical reset owns all
        // remaining producer state. Per-turn cleanup must stay producer-scoped.
        astra_tools::memoria::MemoriaToolGateway::reset_session_process_state(sid);
    }
}

#[cfg(test)]
mod tests {
    use super::{SessionExit, resume_hint_for_exit, should_show_resume_hint};
    use crate::cli::session::session_guard::ShutdownSignal;
    use crate::cli::session::session_state::SessionState;
    use astra_services::session_journal::JournalEvent;

    #[test]
    fn resume_hint_is_shown_for_graceful_exit_paths() {
        assert!(should_show_resume_hint(SessionExit::Command));
        assert!(should_show_resume_hint(SessionExit::Eof));
        assert!(should_show_resume_hint(SessionExit::Interrupt));
        assert!(should_show_resume_hint(SessionExit::Shutdown(
            ShutdownSignal::Sigterm
        )));
        assert!(should_show_resume_hint(SessionExit::Shutdown(
            ShutdownSignal::Sighup
        )));
        assert!(!should_show_resume_hint(SessionExit::Error));
    }

    #[test]
    fn resume_hint_prints_copyable_resume_command() {
        let (label, command) = resume_hint_for_exit(
            SessionExit::Command,
            Some("550e8400-e29b-41d4-a716-446655440000"),
        )
        .expect("completed interactive session is resumable");
        assert_eq!(label, "Resume this session with:");
        assert_eq!(
            command,
            "astra --resume 550e8400-e29b-41d4-a716-446655440000"
        );
        assert_eq!(resume_hint_for_exit(SessionExit::Command, None), None);
        assert_eq!(
            resume_hint_for_exit(SessionExit::Command, Some(" session-1 ")),
            Some((
                "Resume this session with:".to_string(),
                "astra --resume ' session-1 '".to_string(),
            ))
        );
        assert_eq!(
            resume_hint_for_exit(SessionExit::Error, Some("session-1")),
            None
        );
        assert_eq!(
            resume_hint_for_exit(SessionExit::Command, Some("../../unsafe")),
            None
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn finalization_commits_once_across_repeated_calls() {
        let (_tmp, _guard) = crate::tests::isolated_sessions_dir();
        let sid = format!("end-retry-{}", uuid::Uuid::new_v4());
        let journal = astra_services::session_journal::JournalWriter::new(&sid).unwrap();
        let path = journal.path().clone();
        let mut state = SessionState {
            session_id: Some(sid),
            journal: Some(journal),
            ..Default::default()
        };
        super::finalize_session(&mut state).unwrap();
        super::finalize_session(&mut state).unwrap();
        let count = std::fs::read_to_string(path)
            .unwrap()
            .lines()
            .filter(|line| {
                serde_json::from_str::<serde_json::Value>(line).unwrap()["type"] == "session_end"
            })
            .count();
        assert_eq!(count, 1);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn failed_end_commit_remains_retryable() {
        let (_tmp, _guard) = crate::tests::isolated_sessions_dir();
        let sid = format!("end-failure-{}", uuid::Uuid::new_v4());
        let journal = astra_services::session_journal::JournalWriter::new(&sid).unwrap();
        let path = journal.path().clone();
        if path.exists() {
            std::fs::remove_file(&path).unwrap();
        }
        std::fs::create_dir(&path).unwrap();
        let mut state = SessionState {
            session_id: Some(sid),
            journal: Some(journal),
            ..Default::default()
        };
        assert!(super::finalize_session(&mut state).is_err());
        std::fs::remove_dir(&path).unwrap();
        super::finalize_session(&mut state).unwrap();
    }
    #[tokio::test]
    #[serial_test::serial]
    async fn workspace_end_failure_then_another_turn_commits_a_new_end() {
        let (_tmp, _guard) = crate::tests::isolated_sessions_dir();
        let sid = format!("end-workspace-failure-{}", uuid::Uuid::new_v4());
        let journal = astra_services::session_journal::JournalWriter::new(&sid).unwrap();
        let path = journal.path().clone();
        let workspace = astra_services::session_workspace::workspace_file_path(&sid).unwrap();
        std::fs::create_dir_all(workspace.parent().unwrap()).unwrap();
        std::fs::write(&workspace, "invalid json").unwrap();
        let mut state = SessionState {
            session_id: Some(sid.clone()),
            journal: Some(journal),
            turn: 1,
            ..Default::default()
        };
        assert!(super::finalize_session(&mut state).is_err());
        std::fs::remove_file(workspace).unwrap();
        state.turn = 2;
        state
            .journal
            .as_ref()
            .unwrap()
            .append(&JournalEvent::turn(
                Some(&sid),
                2,
                None,
                "continue",
                "done",
                1,
                1,
                1,
                1,
            ))
            .unwrap();
        super::finalize_session(&mut state).unwrap();
        let events: Vec<serde_json::Value> = std::fs::read_to_string(path)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(
            events
                .iter()
                .filter(|event| event["type"] == "session_end")
                .count(),
            2
        );
        assert_eq!(events.last().unwrap()["type"], "session_end");
    }
}
