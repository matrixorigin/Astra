//! Git worktree session management for isolated branch work.
//!
//! Provides enter/exit workflow for git worktrees with session tracking,
//! change counting, and safe cleanup.

use std::path::{Path, PathBuf};

use serde_json::Value;

use super::ToolExecutor;

pub(super) fn workspace_safe_for_cleanup(path: &Path) -> bool {
    astra_tools::workspace_observation::workspace_ownership_is_unsettled(path) == Some(false)
        && astra_tools::workspace_observation::workspace_observation_is_quarantined(path)
            == Some(false)
}

// Checkout hooks run in the new worktree, so their ownership applies there
// as well as to the repository where `git worktree add` was invoked.
fn record_checkout_ownership(path: &Path, ownership: Option<astra_sandbox::ScopeOwnership>) {
    match ownership {
        None => {
            astra_tools::workspace_observation::mark_workspace_observation_unsettled(path);
        }
        Some(owner) if !owner.is_authoritative() => {
            astra_tools::workspace_observation::quarantine_after_weak_receipt(
                path,
                Some(owner.as_str()),
            );
        }
        Some(_) => {}
    }
}

#[derive(Debug)]
enum WorktreeError {
    Domain(String),
    Unsupported(String),
    Process(astra_tools::git_gix::GitProcessError),
}
impl From<String> for WorktreeError {
    fn from(value: String) -> Self {
        Self::Domain(value)
    }
}
impl From<&str> for WorktreeError {
    fn from(value: &str) -> Self {
        Self::Domain(value.into())
    }
}
impl From<astra_tools::git_gix::GitProcessError> for WorktreeError {
    fn from(value: astra_tools::git_gix::GitProcessError) -> Self {
        Self::Process(value)
    }
}
impl std::fmt::Display for WorktreeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Domain(message) | Self::Unsupported(message) => write!(f, "{message}"),
            Self::Process(error) => write!(f, "{error}"),
        }
    }
}
impl WorktreeError {
    fn into_outcome(self) -> super::ToolExecutionOutcome {
        match self {
            Self::Domain(message) => {
                super::ToolExecutionOutcome::error(format!("Error: {message}"))
            }
            Self::Unsupported(message) => {
                let evidence = astra_core::ToolFailureEvidence::new(
                    astra_core::ErrorKind::ToolUnavailable,
                    astra_core::ToolFailureCause::CapabilityUnavailable,
                    false,
                    vec![astra_core::ToolRecoveryAction::InspectStructuredFailure],
                );
                let mut outcome = super::ToolExecutionOutcome::error_with_evidence(
                    format!("Error: {message}"),
                    evidence,
                );
                let fields = outcome.tool_result_fields.get_or_insert_default();
                astra_tools::execution_outcome::insert_not_executed_fact(fields);
                fields.insert("side_effects_maybe".into(), Value::Bool(false));
                outcome
            }
            Self::Process(error) => error.into_outcome("worktree"),
        }
    }
}

/// State for an active worktree session created by `worktree(action=enter)`.
/// Tracks the worktree path, branch, and original directory for restoration.
#[derive(Debug, Clone)]
pub struct WorktreeSession {
    /// Path to the worktree directory (new working root).
    pub worktree_path: PathBuf,
    /// Branch name of the worktree.
    pub branch_name: String,
    /// Original project root to restore on `exit`.
    pub original_root: PathBuf,
    /// Creation baseline for a new worktree; absent for a selected existing checkout.
    pub original_head_commit: Option<String>,
    /// Creation marker for a new checkout, directory identity for a borrowed one.
    pub(crate) git_identity: String,
    /// Set when a saved checkout cannot safely be rebound on resume.
    pub(crate) recovery_error: Option<String>,
}

impl WorktreeSession {
    pub(super) fn removal_baseline(&self) -> Result<&str, &'static str> {
        let baseline = self.original_head_commit.as_deref().ok_or(
            "This checkout predates the selection. Use exit_action=keep to leave it intact. discard_changes does not grant ownership.",
        )?;
        if uuid::Uuid::parse_str(&self.git_identity).is_err() {
            return Err("Checkout ownership is unverified. Use exit_action=keep to preserve it.");
        }
        Ok(baseline)
    }
}

fn validate_saved_worktree(
    project_root: &Path,
    original_root: &Path,
    selected_path: &Path,
    expected_identity: Option<&str>,
) -> Result<(), String> {
    let original = original_root
        .canonicalize()
        .map_err(|error| error.to_string())?;
    let selected = selected_path
        .canonicalize()
        .map_err(|error| error.to_string())?;
    let current = project_root
        .canonicalize()
        .map_err(|error| error.to_string())?;
    if !current.starts_with(&original) && !current.starts_with(&selected) {
        return Err("the current directory does not belong to the saved session workspace".into());
    }
    let open = |path: &Path| -> Result<gix::Repository, String> {
        let repo = gix::open(path).map_err(|error| error.to_string())?;
        if repo
            .workdir()
            .and_then(|dir| dir.canonicalize().ok())
            .as_deref()
            != Some(path)
        {
            return Err("the saved checkout is no longer a Git worktree".into());
        }
        Ok(repo)
    };
    let checkout = open(&selected)?;
    let common =
        |repo: &gix::Repository| repo.common_dir().canonicalize().map_err(|e| e.to_string());
    if common(&open(&original)?)? != common(&checkout)? {
        return Err("the saved checkout no longer belongs to the original repository".into());
    }
    if let Some(expected) = expected_identity {
        check_checkout_identity(checkout.git_dir(), expected)?;
    }
    Ok(())
}

fn validate_fixed_selected_worktree(root: &Path, session: &WorktreeSession) -> Result<(), String> {
    // Saved worktree paths are canonical. Do not inspect a different checkout,
    // even if it is another worktree of the same repository.
    if session.worktree_path.as_path() != root {
        return Err("the saved checkout is not the caller's fixed workspace".into());
    }
    let repo = gix::open(root).map_err(|error| error.to_string())?;
    if repo
        .workdir()
        .and_then(|path| path.canonicalize().ok())
        .as_deref()
        != Some(root)
    {
        return Err("the saved checkout is no longer a Git worktree".into());
    }
    check_checkout_identity(repo.git_dir(), &session.git_identity)
}

// Git removes the private administration directory when a worktree is removed.
// A fresh checkout can reuse its inode immediately. Bind creation to a unique
// empty entry there, without changing the index, refs or tracked files.
fn checkout_marker(git_dir: &Path, id: uuid::Uuid) -> PathBuf {
    git_dir.join(format!("astra-checkout-{id}"))
}

fn check_checkout_identity(git_dir: &Path, expected: &str) -> Result<(), String> {
    let matches = if let Ok(id) = uuid::Uuid::parse_str(expected) {
        checkout_marker(git_dir, id)
            .symlink_metadata()
            .is_ok_and(|m| m.is_file())
    } else {
        borrowed_checkout_identity(git_dir).map_err(|e| e.to_string())? == expected
    };
    if !matches {
        return Err("the saved checkout has been replaced or its identity is unavailable".into());
    }
    Ok(())
}

// Selecting an existing checkout never writes into its Git metadata or grants removal.
pub(super) fn borrowed_checkout_identity(git_dir: &Path) -> std::io::Result<String> {
    let metadata = std::fs::metadata(git_dir)?;
    let created = metadata.created().ok();
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Ok(format!("{}:{}:{created:?}", metadata.dev(), metadata.ino()))
    }
    #[cfg(not(unix))]
    {
        Ok(format!("{}:{created:?}", git_dir.display()))
    }
}

fn existing_worktree_for_branch(
    root: &Path,
    branch: &str,
) -> Result<Option<PathBuf>, WorktreeError> {
    let output = astra_tools::git_gix::inspect_bound_git_worktree(
        root,
        &["worktree", "list", "--porcelain", "-z"],
    )?;
    if !output.status.success() {
        return Err(astra_tools::git_gix::GitProcessError::Exit(format!(
            "could not list worktrees: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ))
        .into());
    }

    let target = format!("branch refs/heads/{branch}");
    let mut path = None;
    let mut found = None;
    for field in output.stdout.split(|byte| *byte == 0) {
        if let Some(value) = field.strip_prefix(b"worktree ") {
            path = Some(value);
        } else if field == target.as_bytes() {
            let value = path.ok_or("Git returned a worktree branch without a path")?;
            #[cfg(unix)]
            let candidate = {
                use std::os::unix::ffi::OsStringExt;
                PathBuf::from(std::ffi::OsString::from_vec(value.to_vec()))
            };
            #[cfg(not(unix))]
            let candidate = PathBuf::from(
                std::str::from_utf8(value).map_err(|_| "Git returned an invalid worktree path")?,
            );
            if found.replace(candidate).is_some() {
                return Err(
                    "The branch is checked out in multiple worktrees; select it with Git first."
                        .into(),
                );
            }
        } else if field.is_empty() {
            path = None;
        }
    }
    Ok(found)
}

const START_POINT_MISMATCH: &str = "The branch is at a different commit than start_point. Omit start_point to use its current tip.";

fn resolve_worktree_start_point(root: &Path, start_point: &str) -> Result<String, WorktreeError> {
    let revision = format!("{start_point}^{{commit}}");
    let resolved = astra_tools::git_gix::inspect_bound_git_worktree(
        root,
        &["rev-parse", "--verify", "--end-of-options", &revision],
    )?;
    if !resolved.status.success() {
        return Err("Worktree start point is not an existing commit".into());
    }
    Ok(String::from_utf8_lossy(&resolved.stdout).trim().to_string())
}

#[derive(Debug, Default)]
pub(crate) struct WorktreeSessionOwner {
    pub(super) active_session: std::sync::Arc<std::sync::Mutex<Option<WorktreeSession>>>,
    pub(super) transition: std::sync::Arc<tokio::sync::RwLock<()>>,
    restored_session_id: Option<String>,
    session_root: Option<PathBuf>,
}

/// Count uncommitted changes and new commits in a worktree since a baseline commit.
/// Returns (changed_files, commits). Used by `exit_worktree` to warn before discarding work.
fn count_worktree_changes(
    worktree_path: &Path,
    base: &str,
) -> Result<(usize, usize), WorktreeError> {
    // A directory entry is enough to establish that untracked work exists.
    let status = astra_tools::git_gix::inspect_bound_git_worktree(
        worktree_path,
        &[
            "-c",
            "core.fsmonitor=false",
            "-c",
            "core.untrackedCache=false",
            "status",
            "--porcelain",
            "--ignored=matching",
            "--untracked-files=normal",
            "--ignore-submodules=none",
        ],
    )?;
    if !status.status.success() || !status.stderr.is_empty() {
        return Err(astra_tools::git_gix::GitProcessError::Exit(
            "failed to inspect the exact bound worktree status".to_string(),
        )
        .into());
    }
    let changed_files = String::from_utf8_lossy(&status.stdout)
        .lines()
        .filter(|line| !line.trim().is_empty())
        .count();

    // Treat any history change as user work, including a reset to an ancestor.
    let output = astra_tools::git_gix::inspect_bound_git_worktree(
        worktree_path,
        &["rev-list", "--count", &format!("{base}...HEAD")],
    )?;
    if !output.status.success() || !output.stderr.is_empty() {
        return Err(astra_tools::git_gix::GitProcessError::Exit(
            "failed to inspect commits in the exact bound worktree".to_string(),
        )
        .into());
    }
    let commits: usize = String::from_utf8_lossy(&output.stdout)
        .trim()
        .parse()
        .map_err(|_| "git returned an invalid structural commit count".to_string())?;
    Ok((changed_files, commits))
}

fn ensure_worktree_index_is_visible(worktree_path: &Path) -> Result<(), WorktreeError> {
    let mut command = astra_tools::git_gix::prepare_bound_git_command(worktree_path)
        .map_err(astra_tools::git_gix::GitProcessError::RepositoryBinding)?;
    let mut index = IndexVisibility::default();
    let output = command
        .args(["ls-files", "-v", "-z"])
        .output_with_stdout(&mut |chunk| index.feed(chunk))
        .map_err(astra_tools::git_gix::GitProcessError::Execution)?;
    if !output.status.success() || !output.stderr.is_empty() || !index.complete() {
        return Err(astra_tools::git_gix::GitProcessError::Exit(
            "failed to inspect the worktree index".to_string(),
        )
        .into());
    }
    // Git status ignores paths marked assume-unchanged or skip-worktree, so a
    // clean status cannot establish that removing their files is safe.
    if index.hidden {
        return Err("Git skips checking some tracked files in this worktree; they may contain changes. Inspect them before setting discard_changes=true, or use exit_action=keep.".into());
    }
    Ok(())
}

/// `git ls-files -v -z` emits a tag, space, path and NUL for each entry.
/// Paths may contain arbitrary bytes, and need not be retained.
#[derive(Default)]
struct IndexVisibility {
    position: u8,
    hidden: bool,
    invalid: bool,
}

impl IndexVisibility {
    fn feed(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            match self.position {
                0 if matches!(
                    byte.to_ascii_uppercase(),
                    b'H' | b'S' | b'M' | b'R' | b'C' | b'K' | b'?'
                ) =>
                {
                    self.hidden |= byte.is_ascii_lowercase() || byte == b'S';
                    self.position = 1;
                }
                1 if byte == b' ' => self.position = 2,
                2 if byte != 0 => self.position = 3,
                3 if byte == 0 => self.position = 0,
                3 => {}
                _ => self.invalid = true,
            }
        }
    }

    fn complete(&self) -> bool {
        !self.invalid && self.position == 0
    }
}

impl ToolExecutor {
    pub(super) fn workspace_selection_is_unknown(&self) -> bool {
        self.worktree_session
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
            .is_some_and(|session| {
                session.branch_name.is_empty() && session.recovery_error.is_some()
            })
    }

    pub(super) fn accept_current_workspace(&self) -> Result<String, String> {
        let session = self
            .get_worktree_session()
            .ok_or("Workspace selection has changed")?;
        if !session.branch_name.is_empty() || session.recovery_error.is_none() {
            return Err("Workspace selection has changed".into());
        }
        if let Some(session_id) = self.active_session_id()
            && astra_services::session_workspace::read_workspace(&session_id)
                .is_err_and(|error| error.kind() == std::io::ErrorKind::InvalidData)
        {
            astra_services::session_workspace::backup_invalid_workspace_file(&session_id).map_err(
                |error| format!("Could not preserve the damaged workspace metadata: {error}"),
            )?;
        }
        self.persist_selected_worktree(None, &session.original_root)?;
        *self
            .worktree_session
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
        self.clear_file_state();
        Ok(format!(
            "Using workspace {}.",
            session.original_root.display()
        ))
    }

    fn persist_selected_worktree(
        &self,
        session: Option<&WorktreeSession>,
        root: &Path,
    ) -> Result<(), String> {
        let Some(session_id) = self.active_session_id().filter(|id| !id.is_empty()) else {
            return Ok(());
        };
        let selected =
            session.map(
                |session| astra_services::session_workspace::SelectedWorktree::Selected {
                    path: session.worktree_path.clone(),
                    branch: session.branch_name.clone(),
                    original_root: session.original_root.clone(),
                    original_head_commit: session.original_head_commit.clone(),
                    git_identity: session.git_identity.clone(),
                },
            );
        astra_services::session_workspace::update_workspace(
            &session_id,
            || {
                astra_services::session_workspace::WorkspaceMetadata::with_context(
                    &session_id,
                    "default",
                    &root.to_string_lossy(),
                    None,
                )
            },
            |metadata| {
                metadata.cwd = root.to_string_lossy().into_owned();
                metadata.selected_worktree = selected;
            },
        )
        .map_err(|error| format!("could not save the selected worktree: {error}"))
    }

    pub(super) fn restore_selected_worktree(&self) {
        let Some(session_id) = self.active_session_id().filter(|id| !id.is_empty()) else {
            return;
        };
        let mut owner = self
            .worktree_owner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if owner.restored_session_id.as_deref() == Some(session_id.as_str()) {
            return;
        }
        let mut current = self
            .worktree_session
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if current.is_some() {
            owner.restored_session_id = Some(session_id);
            return;
        }
        match astra_services::session_workspace::read_workspace_optional(&session_id) {
            Ok(Some(metadata)) => {
                if let Some(astra_services::session_workspace::SelectedWorktree::Selected {
                    path,
                    branch,
                    original_root,
                    original_head_commit,
                    git_identity,
                }) = metadata.selected_worktree
                {
                    owner.session_root = Some(original_root.clone());
                    // Scoped authorization belongs to this executor, not the
                    // shared session. Do not probe an out-of-grant checkout or
                    // store a scope-specific error on the shared owner; check it
                    // for each invocation instead.
                    let error = if self.fixed_workspace_root.is_some() {
                        None
                    } else {
                        validate_saved_worktree(
                            &self.project_root,
                            &original_root,
                            &path,
                            Some(&git_identity),
                        )
                        .err()
                    };
                    *current = Some(WorktreeSession {
                        worktree_path: path,
                        branch_name: branch,
                        original_root,
                        original_head_commit,
                        git_identity,
                        recovery_error: error,
                    });
                } else if matches!(
                    metadata.selected_worktree,
                    Some(astra_services::session_workspace::SelectedWorktree::Unknown)
                ) {
                    *current = Some(WorktreeSession {
                        worktree_path: self.project_root.clone(),
                        branch_name: String::new(),
                        original_root: self.project_root.clone(),
                        original_head_commit: None,
                        git_identity: String::new(),
                        recovery_error: Some("the saved workspace selection was lost; confirm the current directory before using local tools".into()),
                    });
                } else if self.fixed_workspace_root.is_none() {
                    let original = PathBuf::from(metadata.cwd);
                    // The saved session root is usable only when the current
                    // directory is that root or another checkout of its repo.
                    let same_root = original.is_absolute()
                        && original
                            .canonicalize()
                            .ok()
                            .zip(self.project_root.canonicalize().ok())
                            .is_some_and(|(original, current)| original == current);
                    if same_root
                        || validate_saved_worktree(
                            &self.project_root,
                            &original,
                            &self.project_root,
                            None,
                        )
                        .is_ok()
                    {
                        owner.session_root = Some(original);
                    }
                }
            }
            Ok(None) => {}
            Err(error) => {
                *current = Some(WorktreeSession {
                    worktree_path: self.project_root.clone(),
                    branch_name: String::new(),
                    original_root: self.project_root.clone(),
                    original_head_commit: None,
                    git_identity: String::new(),
                    recovery_error: Some(format!(
                        "session workspace metadata is unavailable: {error}"
                    )),
                });
            }
        }
        owner.restored_session_id = Some(session_id);
    }

    fn fixed_workspace_root_error(&self) -> Option<String> {
        let root = self.fixed_workspace_root.as_ref()?;
        if !root.is_absolute() || root.canonicalize().ok().as_ref() != Some(root) {
            Some("The caller's fixed workspace is unavailable or has changed.".into())
        } else {
            None
        }
    }

    pub(super) fn worktree_recovery_error(&self, name: &str, args: &Value) -> Option<String> {
        if let Some(error) = self.fixed_workspace_root_error() {
            return Some(error);
        }
        // An unavailable checkout should not disable independent capabilities.
        let registry = astra_turn_core::tool::categories::registry();
        if registry.get(name).is_some_and(|tool| {
            tool.category == astra_turn_core::tool::categories::ToolCategory::Consultative
                || tool
                    .flags
                    .contains(astra_turn_core::tool::categories::ToolFlags::WEB)
                || tool
                    .flags
                    .contains(astra_turn_core::tool::categories::ToolFlags::MEMORY)
                || tool
                    .flags
                    .contains(astra_turn_core::tool::categories::ToolFlags::MATRIXONE)
        }) {
            return None;
        }
        if name == "worktree"
            && args.get("action").and_then(Value::as_str) == Some("exit")
            && args
                .get("exit_action")
                .and_then(Value::as_str)
                .unwrap_or("keep")
                == "keep"
        {
            return None;
        }
        if let Some(root) = self.fixed_workspace_root.as_deref() {
            if name == "worktree" {
                return Some("The caller's workspace grant is fixed; worktree switching and removal are unavailable. Use exit_action=keep to preserve and leave a saved selection.".into());
            }
            let session = self.get_worktree_session()?;
            let error = if session.branch_name.is_empty() {
                session.recovery_error
            } else {
                validate_fixed_selected_worktree(root, &session).err()
            }?;
            return Some(format!(
                "The session's selected worktree is unavailable under the caller's fixed workspace grant: {error}. Restore the original grant or explicitly leave it with worktree action=exit and exit_action=keep."
            ));
        }
        let mut current = self
            .worktree_session
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let session = current.as_mut()?;
        // The checkout may have been restored, removed, or replaced since the
        // previous call. Validate at the point where local tools will use it.
        if !session.branch_name.is_empty() {
            session.recovery_error = validate_saved_worktree(
                &self.project_root,
                &session.original_root,
                &session.worktree_path,
                Some(&session.git_identity),
            )
            .err();
        }
        let error = session.recovery_error.as_ref()?;
        Some(format!(
            "The session's selected worktree is unavailable: {error}. Restore that worktree or leave it with worktree action=exit and exit_action=keep."
        ))
    }

    /// Return the fixed caller grant for scoped sessions. Otherwise, use the
    /// selected worktree when present or the original session project root.
    pub fn effective_project_root(&self) -> PathBuf {
        if let Some(root) = &self.fixed_workspace_root {
            return root.clone();
        }
        let selected = self
            .worktree_session
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
            .map(|session| session.worktree_path.clone());
        selected.unwrap_or_else(|| self.session_project_root())
    }

    pub(super) fn session_project_root(&self) -> PathBuf {
        if let Some(root) = &self.fixed_workspace_root {
            return root.clone();
        }
        self.worktree_owner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .session_root
            .clone()
            .unwrap_or_else(|| self.project_root.clone())
    }

    /// Check if there is an active worktree session.
    pub fn in_worktree_session(&self) -> bool {
        self.get_worktree_session().is_some()
    }

    /// Get a clone of the current worktree session state, if any.
    pub fn get_worktree_session(&self) -> Option<WorktreeSession> {
        self.worktree_session
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Enter a worktree session, creating a checkout or selecting an existing one.
    pub fn enter_worktree(&self, branch: &str) -> Result<WorktreeSession, String> {
        self.enter_worktree_result(branch, None)
            .map_err(|error| error.to_string())
    }
    fn enter_worktree_result(
        &self,
        branch: &str,
        start_point: Option<&str>,
    ) -> Result<WorktreeSession, WorktreeError> {
        if self.fixed_workspace_root.is_some() {
            return Err(
                "The caller's workspace grant is fixed; worktree switching is unavailable.".into(),
            );
        }
        // Check if already in a worktree session
        if self.in_worktree_session() {
            return Err(
                ("Already in a worktree session. Use worktree action=exit first.".to_string())
                    .into(),
            );
        }
        let project_root = self.session_project_root();
        if astra_tools::workspace_observation::workspace_ownership_is_unsettled(&project_root)
            != Some(false)
        {
            return Err(
                "Workspace process ownership is unsettled; no worktree was created.".into(),
            );
        }

        // Validate branch name
        if branch.is_empty() {
            return Err(("Branch name is required".to_string()).into());
        }
        if branch.starts_with('-')
            || branch == "HEAD"
            || gix::refs::FullName::try_from(format!("refs/heads/{branch}")).is_err()
        {
            return Err("Invalid Git branch name".into());
        }
        let branch_ref = format!("refs/heads/{branch}");
        let base = start_point
            .map(|point| resolve_worktree_start_point(&project_root, point))
            .transpose()?;
        let existing = existing_worktree_for_branch(&project_root, branch)?;
        let (worktree_path, original_head) = if let Some(path) = existing {
            if path.canonicalize().ok() == project_root.canonicalize().ok() {
                return Err("This branch is already checked out in the current workspace.".into());
            }
            // Removal authority belongs to a newly created checkout only.
            (path, None)
        } else {
            let repo = gix::open(&project_root).map_err(|error| error.to_string())?;
            let retained = repo
                .try_find_reference(branch_ref.as_str())
                .map_err(|error| error.to_string())?
                .is_some();
            let original_head = if retained {
                let tip = resolve_worktree_start_point(&project_root, &branch_ref)?;
                if base.as_ref().is_some_and(|base| base != &tip) {
                    return Err(START_POINT_MISMATCH.into());
                }
                tip
            } else if let Some(base) = &base {
                base.clone()
            } else {
                resolve_worktree_start_point(&project_root, "HEAD")?
            };
            let repo_name = project_root
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or("repo");
            let sanitized_branch = branch.replace('/', "-");
            let path = project_root
                .parent()
                .unwrap_or(&project_root)
                .join(format!("{repo_name}-wt-{sanitized_branch}"));

            let mut command = astra_tools::git_gix::prepare_bound_git_command(&project_root)
                .map_err(astra_tools::git_gix::GitProcessError::RepositoryBinding)?;
            command.args(["worktree", "add", "--no-guess-remote"]);
            if !retained {
                command.args(["-b", branch]);
            }
            command
                .arg("--")
                .arg(&path)
                .arg(if retained { branch } else { &original_head });
            let output = match command.output_with_ownership() {
                Ok(output) => {
                    record_checkout_ownership(&path, output.ownership);
                    output
                }
                Err(error) => {
                    if error.started {
                        record_checkout_ownership(&path, error.ownership);
                    }
                    return Err(astra_tools::git_gix::GitProcessError::Execution(error).into());
                }
            };
            if !output.output.status.success() {
                return Err(astra_tools::git_gix::GitProcessError::Exit(format!(
                    "git worktree add failed: {}. Worktree files may remain at {}",
                    String::from_utf8_lossy(&output.output.stderr).trim(),
                    path.display()
                ))
                .into());
            }
            (path, Some(original_head))
        };

        // Git may report the same checkout through a resolved path (for
        // example, /private/var instead of /var on macOS). Keep one identity
        // for session selection across turns and executors.
        let worktree_path = worktree_path.canonicalize().map_err(|error| {
            WorktreeError::Domain(format!(
                "Cannot resolve the worktree: {error}. Worktree was kept at {}",
                worktree_path.display()
            ))
        })?;
        validate_saved_worktree(&project_root, &project_root, &worktree_path, None)?;
        let checkout = gix::open(&worktree_path).map_err(|error| error.to_string())?;
        if checkout
            .head_name()
            .map_err(|error| error.to_string())?
            .as_ref()
            .map(ToString::to_string)
            != Some(branch_ref)
        {
            return Err(format!(
                "The worktree branch changed while selecting it. Checkout kept at {}",
                worktree_path.display()
            )
            .into());
        }
        if let Some(expected) = original_head.as_ref().or(base.as_ref())
            && checkout
                .head_id()
                .map_err(|error| error.to_string())?
                .to_string()
                != *expected
        {
            return Err(format!(
                "{START_POINT_MISMATCH} Checkout kept at {}",
                worktree_path.display()
            )
            .into());
        }
        let git_identity = if original_head.is_some() {
            let id = uuid::Uuid::new_v4();
            std::fs::File::create_new(checkout_marker(checkout.git_dir(), id))
                .map(|_| id.to_string())
        } else {
            borrowed_checkout_identity(checkout.git_dir())
        }
        .map_err(|error| {
            WorktreeError::Domain(format!(
                "Cannot identify the worktree: {error}. Worktree was kept at {}",
                worktree_path.display()
            ))
        })?;
        let session = WorktreeSession {
            worktree_path: worktree_path.clone(),
            branch_name: branch.to_string(),
            original_root: project_root,
            original_head_commit: original_head,
            git_identity,
            recovery_error: None,
        };

        // Persist before switching so a resumed session keeps the same root.
        // On failure the created checkout is retained and its path is shown.
        self.persist_selected_worktree(Some(&session), &session.original_root)
            .map_err(|error| {
                WorktreeError::Domain(format!(
                    "{error}. Worktree was kept at {}",
                    worktree_path.display()
                ))
            })?;
        *self
            .worktree_session
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(session.clone());

        // Clear file state cache (paths are relative to project root)
        if let Ok(mut state) = self.file_state.lock() {
            state.clear();
        }

        Ok(session)
    }

    /// Exit the current worktree session.
    /// `action`: "keep" preserves the worktree; "remove" deletes it.
    /// `discard_changes`: required when removing a worktree with uncommitted changes.
    pub fn exit_worktree(&self, action: &str, discard_changes: bool) -> Result<String, String> {
        self.exit_worktree_result(action, discard_changes)
            .map_err(|error| error.to_string())
    }
    fn exit_worktree_result(
        &self,
        action: &str,
        discard_changes: bool,
    ) -> Result<String, WorktreeError> {
        let session = {
            let guard = self
                .worktree_session
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.clone().ok_or("Not in a worktree session")?
        };

        if let Some(root) = self.fixed_workspace_root.as_ref() {
            if action != "keep" {
                return Err("The caller's workspace grant is fixed; removing a saved worktree is unavailable.".into());
            }
            if let Some(error) = self.fixed_workspace_root_error() {
                return Err(error.into());
            }
            // An explicit keep may recover the same session under its current
            // grant. Never remove or inspect the previously selected checkout.
            self.persist_selected_worktree(None, root)?;
            *self
                .worktree_session
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
            self.worktree_owner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .session_root = Some(root.clone());
            self.clear_file_state();
            return Ok(format!(
                "Saved worktree preserved. Session now uses the caller's fixed workspace {}.",
                root.display()
            ));
        }

        if session.recovery_error.is_some() && session.branch_name.is_empty() {
            return Err(
                "The workspace selection needs confirmation in the interactive session.".into(),
            );
        }
        if session.recovery_error.is_some() && action == "keep" {
            self.persist_selected_worktree(None, &session.original_root)?;
            *self
                .worktree_session
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
            self.clear_file_state();
            return Ok(format!(
                "Returned to {}. The previous worktree was not removed; check {} if it still exists.",
                session.original_root.display(),
                session.worktree_path.display()
            ));
        }

        if cfg!(target_os = "macos") && action == "remove" {
            return Err(WorktreeError::Unsupported(format!(
                "Automatic worktree removal is unavailable on macOS. Nothing was removed or discarded; the session is still in {}. Use exit_action=keep to leave, then check for running processes before removing the worktree with Git.",
                session.worktree_path.display()
            )));
        }

        let worktree_path_str = session.worktree_path.display().to_string();
        let original_root = session.original_root.clone();
        if action == "remove" {
            let base = session.removal_baseline()?;
            if !workspace_safe_for_cleanup(&session.worktree_path) {
                return Err("A previous command may still be running; the worktree was kept. Choose keep to return to the original workspace.".into());
            }

            // Only an unconfirmed removal needs to inspect local work. Explicit
            // discard must also work when the checkout is too large or damaged to
            // inspect, provided its process ownership is settled.
            if !discard_changes {
                let repo = gix::open(&session.worktree_path).map_err(|e| e.to_string())?;
                let head = repo.head_name().map_err(|e| e.to_string())?;
                if head.as_ref().map(ToString::to_string).as_deref()
                    != Some(&format!("refs/heads/{}", session.branch_name))
                {
                    return Err("The worktree changed branches or has a detached HEAD. Use exit_action=keep to preserve it, or explicitly confirm removal with discard_changes=true.".into());
                }
                let (changed_files, commits) =
                    count_worktree_changes(&session.worktree_path, base)?;
                if !workspace_safe_for_cleanup(&session.worktree_path) {
                    return Err("A command may still be running; the worktree was kept. Choose keep to return to the original workspace.".into());
                }
                if changed_files > 0 || commits > 0 {
                    let mut parts = Vec::new();
                    if changed_files > 0 {
                        parts.push(format!("{} uncommitted path(s)", changed_files));
                    }
                    if commits > 0 {
                        parts.push(format!("{commits} changed commit(s) since checkout"));
                    }
                    return Err(format!(
                        "Worktree has {}. Set discard_changes=true to confirm removal, or use exit_action=keep to preserve it.",
                        parts.join(" and ")
                    ).into());
                }
                ensure_worktree_index_is_visible(&session.worktree_path)?;
                if !workspace_safe_for_cleanup(&session.worktree_path) {
                    return Err("A command may still be running; the worktree was kept. Choose keep to return to the original workspace.".into());
                }
            }

            // Branch names are reusable. Checkout cleanup never owns a ref deletion.
            let mut remove_command =
                astra_tools::git_gix::prepare_bound_git_command(&original_root)
                    .map_err(astra_tools::git_gix::GitProcessError::RepositoryBinding)?;
            remove_command.args(["worktree", "remove"]);
            if discard_changes {
                remove_command.arg("--force");
            }
            // Revalidate after inspection, including direct callers without a tool lease.
            validate_saved_worktree(
                &self.project_root,
                &original_root,
                &session.worktree_path,
                Some(&session.git_identity),
            )?;
            let removed = remove_command
                .arg(&session.worktree_path)
                .output()
                .map_err(astra_tools::git_gix::GitProcessError::Execution)?;
            if !removed.status.success() {
                return Err(astra_tools::git_gix::GitProcessError::Exit(format!(
                    "Worktree removal failed; session remains active: {}",
                    String::from_utf8_lossy(&removed.stderr).trim()
                ))
                .into());
            }
        }
        // Only forget the session once removal succeeded (or keep was selected)
        // and the session's durable selection has been updated.
        self.persist_selected_worktree(None, &session.original_root)?;
        *self
            .worktree_session
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
        if let Ok(mut state) = self.file_state.lock() {
            state.clear();
        }
        if action == "remove" {
            let discard_note = if discard_changes {
                " Local changes may have been discarded."
            } else {
                ""
            };

            Ok(format!(
                "✓ Exited and removed worktree at {worktree_path_str}.{discard_note} No branches deleted. Session restored to {}",
                original_root.display()
            ))
        } else {
            Ok(format!(
                "✓ Exited worktree. Work preserved at {}. Session restored to {}",
                worktree_path_str,
                original_root.display()
            ))
        }
    }

    pub(crate) fn worktree_with_metadata(&self, args: &Value) -> super::ToolExecutionOutcome {
        match args.get("action").and_then(Value::as_str) {
            Some("enter") => {
                let branch = match args.get("branch").and_then(Value::as_str) {
                    Some(b) if !b.is_empty() => b,
                    _ => {
                        return super::ToolExecutionOutcome::error(
                            "Error: 'branch' is required for enter".to_string(),
                        );
                    }
                };
                let start_point = args.get("start_point").and_then(Value::as_str);
                match self.enter_worktree_result(branch, start_point) {
                    Ok(session) => {
                        let created = session.original_head_commit.is_some();
                        let mut tool_result_fields = serde_json::Map::from_iter([
                            (
                                "worktree_path".to_string(),
                                Value::String(session.worktree_path.display().to_string()),
                            ),
                            (
                                "branch".to_string(),
                                Value::String(session.branch_name.clone()),
                            ),
                            ("session_scoped".to_string(), Value::Bool(true)),
                            ("created".to_string(), Value::Bool(created)),
                        ]);
                        if let Some(original_head_commit) = session.original_head_commit.as_ref() {
                            tool_result_fields.insert(
                                "original_head_commit".to_string(),
                                Value::String(original_head_commit.clone()),
                            );
                        }
                        super::ToolExecutionOutcome {
                            sandbox_approval_scope: None,
                            output: format!(
                                "✓ Entered {}worktree\n  Branch: {}\n{}  Path: {}\n  Use action=exit to leave. {}",
                                if created { "" } else { "existing " },
                                session.branch_name,
                                session
                                    .original_head_commit
                                    .as_ref()
                                    .map(|head| format!("  Commit: {head}\n"))
                                    .unwrap_or_default(),
                                session.worktree_path.display(),
                                if created {
                                    "Remove it after temporary work only when safe."
                                } else {
                                    "Existing checkout: exit_action=keep only."
                                }
                            ),
                            tool_result_fields: Some(tool_result_fields),
                            is_error: false,
                        }
                    }
                    Err(e) => e.into_outcome(),
                }
            }
            Some("exit") => {
                let exit_action = args
                    .get("exit_action")
                    .and_then(Value::as_str)
                    .unwrap_or("keep");
                let discard = args
                    .get("discard_changes")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                match self.exit_worktree_result(exit_action, discard) {
                    Ok(msg) => super::ToolExecutionOutcome {
                        sandbox_approval_scope: None,
                        output: msg,
                        tool_result_fields: None,
                        is_error: false,
                    },
                    Err(e) => e.into_outcome(),
                }
            }
            _ => super::ToolExecutionOutcome::error(
                "Error: worktree requires action=enter or action=exit".to_string(),
            ),
        }
    }

    /// Execute the session worktree lifecycle.
    pub(super) fn worktree(&self, args: &Value) -> String {
        self.worktree_with_metadata(args).output
    }
}

#[cfg(test)]
mod tests {
    use super::{IndexVisibility, count_worktree_changes, ensure_worktree_index_is_visible};
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    use super::{record_checkout_ownership, workspace_safe_for_cleanup};
    use std::process::Command;

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[tokio::test]
    async fn weak_checkout_ownership_allows_work_but_not_cleanup_until_confirmed() {
        use serde_json::json;

        let repo = crate::edge_tools::tests::worktree_tests::init_temp_git_repo();
        let executor = super::ToolExecutor::new(repo.path());
        let entered = executor
            .execute_with_metadata(
                "worktree",
                &json!({"action":"enter", "branch":"weak-owner"}),
            )
            .await;
        assert!(!entered.is_error, "{entered:?}");
        let checkout = executor.get_worktree_session().unwrap().worktree_path;
        astra_tools::workspace_observation::confirm_workspace_stopped(&checkout)
            .await
            .unwrap();
        assert!(workspace_safe_for_cleanup(&checkout));
        record_checkout_ownership(
            &checkout,
            Some(astra_sandbox::ScopeOwnership::ForegroundProcessGroup),
        );
        assert_eq!(
            astra_tools::workspace_observation::workspace_ownership_is_unsettled(&checkout),
            Some(false)
        );
        assert!(!workspace_safe_for_cleanup(&checkout));
        let written = executor
            .execute_with_metadata("write_file", &json!({"path":"kept.txt", "content":"keep"}))
            .await;
        assert!(!written.is_error, "{written:?}");
        if !cfg!(target_os = "macos") {
            let refused = executor
                .execute_with_metadata(
                    "worktree",
                    &json!({"action":"exit", "exit_action":"remove", "discard_changes":true}),
                )
                .await;
            assert!(
                refused.is_error && refused.output.contains("may still be running"),
                "{refused:?}"
            );
            assert!(checkout.exists() && executor.in_worktree_session());
        }
        astra_tools::workspace_observation::confirm_workspace_stopped(&checkout)
            .await
            .unwrap();
        assert!(workspace_safe_for_cleanup(&checkout));
        let kept = executor
            .execute_with_metadata("worktree", &json!({"action":"exit", "exit_action":"keep"}))
            .await;
        assert!(!kept.is_error, "{kept:?}");
        crate::edge_tools::tests::worktree_tests::remove_preserved_test_worktree(
            repo.path(),
            &checkout,
        );
    }

    #[test]
    fn cleanup_inspection_does_not_trust_hidden_git_index_flags() {
        let repo = crate::edge_tools::tests::worktree_tests::init_temp_git_repo();
        let git = |args: &[&str]| {
            let output = Command::new("git")
                .current_dir(repo.path())
                .args(args)
                .output()
                .unwrap();
            assert!(output.status.success(), "git {args:?}: {output:?}");
        };
        assert!(ensure_worktree_index_is_visible(repo.path()).is_ok());
        for (set, clear) in [
            ("--assume-unchanged", "--no-assume-unchanged"),
            ("--skip-worktree", "--no-skip-worktree"),
        ] {
            git(&["update-index", set, "tracked.txt"]);
            assert!(ensure_worktree_index_is_visible(repo.path()).is_err());
            git(&["update-index", clear, "tracked.txt"]);
        }
        git(&["config", "status.showUntrackedFiles", "no"]);
        let untracked = repo.path().join("untracked");
        std::fs::create_dir(&untracked).unwrap();
        for index in 0..100 {
            std::fs::write(untracked.join(index.to_string()), "local work\n").unwrap();
        }
        let (files, _) = count_worktree_changes(repo.path(), "HEAD").unwrap();
        assert_eq!(
            files, 1,
            "untracked directories must stay visible without expanding each file"
        );
    }

    #[test]
    fn index_visibility_handles_fragmented_and_non_utf8_names() {
        let mut index = IndexVisibility::default();
        for chunk in [&b"H "[..], &b"a\xff\n\0s"[..], &b" hidden\0"[..]] {
            index.feed(chunk);
        }
        assert!(index.complete());
        assert!(index.hidden);
        for incomplete in [
            &b"H name"[..],
            &b"H \0"[..],
            &b"Hname\0"[..],
            &b"X name\0"[..],
        ] {
            let mut index = IndexVisibility::default();
            index.feed(incomplete);
            assert!(!index.complete());
        }
    }

    #[test]
    fn index_inspection_streams_beyond_the_capture_limit() {
        use std::io::Write;
        use std::process::Stdio;

        let repo = crate::edge_tools::tests::worktree_tests::init_temp_git_repo();
        let hash = Command::new("git")
            .current_dir(repo.path())
            .args(["rev-parse", "HEAD:tracked.txt"])
            .output()
            .unwrap();
        assert!(hash.status.success());
        let hash = String::from_utf8(hash.stdout).unwrap();
        let mut update = Command::new("git")
            .current_dir(repo.path())
            .args(["update-index", "-z", "--index-info"])
            .stdin(Stdio::piped())
            .spawn()
            .unwrap();
        let mut input = update.stdin.take().unwrap();
        let directory = format!("{}/", "d".repeat(80)).repeat(10);
        for index in 0..21_000 {
            write!(input, "100644 {}\t{directory}{index:05}\0", hash.trim()).unwrap();
        }
        drop(input);
        assert!(update.wait().unwrap().success());
        let mut listing = Command::new("git")
            .current_dir(repo.path())
            .args(["ls-files", "-v", "-z"])
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let bytes =
            std::io::copy(&mut listing.stdout.take().unwrap(), &mut std::io::sink()).unwrap();
        assert!(listing.wait().unwrap().success());
        assert!(bytes > 16 * 1024 * 1024);
        assert!(ensure_worktree_index_is_visible(repo.path()).is_ok());

        let last = format!("{directory}20999");
        for (set, clear) in [
            ("--skip-worktree", "--no-skip-worktree"),
            ("--assume-unchanged", "--no-assume-unchanged"),
        ] {
            assert!(
                Command::new("git")
                    .current_dir(repo.path())
                    .args(["update-index", set, "--", &last])
                    .status()
                    .unwrap()
                    .success()
            );
            assert!(ensure_worktree_index_is_visible(repo.path()).is_err());
            assert!(
                Command::new("git")
                    .current_dir(repo.path())
                    .args(["update-index", clear, "--", &last])
                    .status()
                    .unwrap()
                    .success()
            );
        }
    }
}
