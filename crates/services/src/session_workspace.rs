//! Session workspace metadata — describes a session's runtime context.
//!
//! Written once on session start and updated per-turn with cumulative stats.
//! Stored at
//! `~/.astra/sessions/v1/users/<owner>/sessions/<session_id>/workspace.yaml`.
//!
//! This provides:
//! - Quick session identification without parsing the JSONL journal
//! - Context for session resumption and debugging
//! - Foundation for checkpoint-based rewind

use serde::{Deserialize, Deserializer, Serialize};
use serde_json::json;
use std::path::{Path, PathBuf};

use astra_core::canonical_names::normalize_name_list;

use crate::{
    SessionArtifactJsonRecord, SessionArtifactJsonStore, SessionArtifactStore,
    StoredSessionArtifact,
};

pub const WORKSPACE_METADATA_ARTIFACT_KIND: &str = "workspace_metadata";
pub const WORKSPACE_METADATA_PROJECTION_ID: &str = "projection:workspace-metadata";
const MAX_WORKSPACE_YAML_SIZE: u64 = 1024 * 1024;

fn is_zero_u64(v: &u64) -> bool {
    *v == 0
}

fn canonical_workspace_metadata(metadata: &WorkspaceMetadata) -> WorkspaceMetadata {
    let mut canonical = metadata.clone();
    canonical.discovered_skills = normalize_name_list(&canonical.discovered_skills);
    if let Some(trace) = canonical.last_context_trace.as_mut()
        && let Some(surface) = trace.tool_surface.as_mut()
    {
        surface.visible_tools = normalize_name_list(&surface.visible_tools);
    }
    canonical
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ContextTraceToolSurface {
    #[serde(default)]
    pub tools_available: u32,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub visible_tools: Vec<String>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub surface_scope: String,
    #[serde(default)]
    pub latency_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ContextTraceMemorySignal {
    /// Counts for the final request, distinct from a ranked retrieval.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt_excerpts: Option<usize>,
    #[serde(default)]
    pub history_results: usize,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub index_reused: bool,
    pub outcome: astra_turn_types::MemoryRetrievalOutcome,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub query: String,
    #[serde(default)]
    pub candidates_considered: u32,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub selected_memory_ids: Vec<String>,
    #[serde(default)]
    pub total_tokens: u32,
    #[serde(default)]
    pub latency_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ContextTraceHistorySignal {
    /// Observed CLI admission input groups, not canonical session turns.
    pub retained_groups: usize,
    pub total_tokens: u32,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ContextTraceBudgetSignal {
    #[serde(default)]
    pub max_tokens: u32,
    #[serde(default)]
    pub total_used: u32,
    #[serde(default)]
    pub budget_pressure: f64,
    #[serde(default)]
    pub compression_triggered: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ContextTraceTimingSignal {
    #[serde(default)]
    pub turn: u32,
    #[serde(default)]
    pub context_assembly_ms: Option<u64>,
    #[serde(default)]
    pub ttft_ms: Option<u64>,
    #[serde(default)]
    pub llm_total_ms: Option<u64>,
    #[serde(default)]
    pub tool_execution_ms: Option<u64>,
    #[serde(default)]
    pub total_ms: u64,
}

/// Canonical per-turn cloud/local trace signal for resume and adaptive runtime views.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ContextTraceSignal {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub turn_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub captured_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_surface: Option<ContextTraceToolSurface>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory: Option<ContextTraceMemorySignal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history: Option<ContextTraceHistorySignal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub budget: Option<ContextTraceBudgetSignal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timing: Option<ContextTraceTimingSignal>,
}

impl ContextTraceSignal {
    pub fn preview(&self) -> String {
        let mut parts = Vec::new();
        if !self.turn_id.is_empty() {
            parts.push(self.turn_id.clone());
        }
        if let Some(selection) = self.tool_surface.as_ref()
            && !selection.visible_tools.is_empty()
        {
            let label = if selection.surface_scope.is_empty() {
                "tools".to_string()
            } else {
                format!("tools[{}]", selection.surface_scope)
            };
            parts.push(format!("{label}: {}", selection.visible_tools.join(", ")));
        }
        if let Some(memory) = self.memory.as_ref() {
            if memory.outcome.was_attempted()
                && memory.outcome != astra_turn_types::MemoryRetrievalOutcome::Complete
            {
                parts.push(format!("memory: {}", memory.outcome.as_str()));
            }
            if let Some(count) = memory.prompt_excerpts {
                let source = if memory.index_reused {
                    " · index reused"
                } else {
                    ""
                };
                parts.push(format!("saved excerpts in prompt · {count}{source}"));
            }
            if memory.history_results > 0 {
                parts.push(format!(
                    "memory tool results in history · {}",
                    memory.history_results
                ));
            }
            if !memory.selected_memory_ids.is_empty() {
                let detail = if !memory.query.is_empty() {
                    {
                        let preview: String = memory.query.chars().take(64).collect();
                        if memory.query.chars().count() > 64 {
                            format!(" for \"{preview}...\"")
                        } else {
                            format!(" for \"{preview}\"")
                        }
                    }
                } else {
                    Default::default()
                };
                parts.push(format!(
                    "memory: {} selected{}",
                    memory.selected_memory_ids.len(),
                    detail
                ));
            }
        }
        if let Some(history) = self.history.as_ref() {
            parts.push(format!(
                "admission history: {} groups (~{} tokens)",
                history.retained_groups, history.total_tokens
            ));
        }
        if let Some(budget) = self.budget.as_ref()
            && (budget.max_tokens > 0 || budget.total_used > 0)
        {
            parts.push(format!("budget: {:.2}", budget.budget_pressure));
            parts.push(format!("tokens: {}", budget.total_used));
        }
        if let Some(timing) = self.timing.as_ref()
            && timing.total_ms > 0
        {
            parts.push(format!("time: {}ms", timing.total_ms));
        }

        parts.join(" | ")
    }
}

/// Durable projection for a background shell owned by a session.
///
/// This is intentionally not a process handle. On resume, non-terminal rows
/// retain their last-observed lifecycle state and are marked as restored
/// snapshots with no live control. This keeps observation freshness separate
/// from the task's lifecycle instead of inventing a terminal outcome.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackgroundShellTerminalFacts {
    pub unobserved: bool,
    pub outcome_unknown: bool,
    pub cleanup_unconfirmed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackgroundShellTaskProjection {
    // Delivery/uncertainty facts can also accompany a restored running snapshot.
    // They do not establish process exit or recreate execution ownership.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal_facts: Option<BackgroundShellTerminalFacts>,
    pub id: String,
    pub status: String,
    pub title: String,
    pub started_at_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended_at_ms: Option<u64>,
    pub stdout_path: String,
    pub stderr_path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal_reason: Option<String>,
}

/// Durable projection for a background local agent owned by a session.
///
/// This stores the user/model-visible lifecycle state, not a runtime handle.
/// On resume, non-terminal agents retain their last-observed lifecycle state
/// and are marked as restored snapshots: the previous local executor is gone,
/// but the task remains visible with the latest known tail/result/error for
/// inspection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackgroundLocalAgentFanoutProjection {
    pub group_id: String,
    pub group_title: String,
    pub target_count: usize,
    pub slot_index: usize,
    pub slot_label: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackgroundLocalAgentTaskProjection {
    pub id: String,
    pub run_id: String,
    pub parent_run_id: String,
    pub status: String,
    pub title: String,
    pub started_at_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended_at_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_tail: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fanout: Option<BackgroundLocalAgentFanoutProjection>,
}

/// Local checkout selection, or an explicit unknown after local metadata loss.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum SelectedWorktree {
    Selected {
        path: PathBuf,
        branch: String,
        original_root: PathBuf,
        original_head_commit: Option<String>,
        git_identity: String,
    },
    Unknown,
}

/// Session workspace metadata.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceMetadata {
    /// Session ID (UUID).
    pub session_id: String,
    /// Working directory at session start.
    pub cwd: String,
    /// Git repository root (if in a git repo).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub git_root: Option<String>,
    /// Git branch at session start.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub git_branch: Option<String>,
    /// Git HEAD commit at session start.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub git_head: Option<String>,
    /// Local checkout selection, restored when this session is resumed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selected_worktree: Option<SelectedWorktree>,
    /// Concrete LLM model override used to start the session.
    ///
    /// `None` means the runtime used the server/API default. Symbolic values
    /// such as `default` are normalized away at this persistence boundary.
    #[serde(
        default,
        skip_serializing_if = "is_model_override_none",
        serialize_with = "serialize_model_override",
        deserialize_with = "deserialize_model_override"
    )]
    pub model: Option<String>,
    /// Permission mode active for this session.
    ///
    /// Stored as the canonical CLI string (`auto`, `plan`,
    /// `accept_edits`, `prompt`, or `deny`). Missing means the session
    /// predates mode persistence.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permission_mode: Option<String>,
    /// User-assigned local display name for this session.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_name: Option<String>,
    /// ISO 8601 creation timestamp.
    pub created_at: String,
    /// ISO 8601 last-updated timestamp.
    pub updated_at: String,
    /// Total turn count.
    pub turn_count: u32,
    /// Cumulative prompt tokens.
    pub total_tokens_in: u64,
    /// Cumulative completion tokens.
    pub total_tokens_out: u64,
    /// Cumulative prompt-cache read tokens.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub total_cache_read_tokens: u64,
    /// Cumulative prompt-cache creation tokens.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub total_cache_creation_tokens: u64,
    /// Session status: "active", "completed", "error".
    pub status: String,
    /// Brief summary (updated on checkpoints or session end).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    /// Checkpoint turns (turn numbers where checkpoints were created).
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    pub checkpoints: Vec<u32>,
    /// Set when this session was forked from another local session.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_session_id: Option<String>,
    /// Turn count on the parent at fork time (audit boundary).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub forked_at_turn: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fork_note: Option<String>,
    /// Correlates this session with multi-agent / cloud-orchestrated work.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correlation_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_role: Option<String>,
    /// Compact summary of the most recent context-assembly trace.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_context_trace: Option<ContextTraceSignal>,
    /// Durable projection of local background shell tasks for resume.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub background_shell_tasks: Vec<BackgroundShellTaskProjection>,
    /// Durable projection of local background agent tasks for resume.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub background_local_agent_tasks: Vec<BackgroundLocalAgentTaskProjection>,
    /// Last turn-commit persistence error observed by the live session.
    /// When present, local resume should assume workspace/journal state may be stale.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_persistence_error: Option<String>,

    // ─── Session state persistence (for resume) ───
    /// Skills discovered during this session.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub discovered_skills: Vec<String>,
    /// Tools manually pinned by self-modification actions for this session.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pinned_tools: Vec<String>,
    /// Tools manually deprioritized by self-modification actions for this session.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub deprioritized_tools: Vec<String>,

    // ─── Explicit runtime configuration (for resume) ───
    /// RuntimeConfig override snapshot (JSON) persisted for local resume.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tuned_config_json: Option<String>,
    /// Monotonic owner token for the complete remote workspace projection.
    pub projection_revision: u64,
    /// Monotonic ownership token for accepted runtime-config mutations.
    ///
    /// The config mutation owner increments this revision even when the
    /// replacement JSON is byte-for-byte identical. Compensation compares the
    /// token, rather than the config value, so distinct writers and ABA updates
    /// cannot be mistaken for the mutation being compensated.
    pub config_mutation_revision: u64,
}

fn deserialize_model_override<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: Deserializer<'de>,
{
    let raw = Option::<String>::deserialize(deserializer)?;
    Ok(astra_core::model_override::normalize_model_override_owned(
        raw,
    ))
}

fn serialize_model_override<S>(model: &Option<String>, serializer: S) -> Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    astra_core::model_override::normalize_model_override(model.as_deref()).serialize(serializer)
}

fn is_model_override_none(model: &Option<String>) -> bool {
    astra_core::model_override::normalize_model_override(model.as_deref()).is_none()
}

impl WorkspaceMetadata {
    fn bump_projection_revision(&mut self) -> std::io::Result<()> {
        self.projection_revision = self
            .projection_revision
            .checked_add(1)
            .ok_or_else(|| std::io::Error::other("workspace projection revision exhausted"))?;
        Ok(())
    }

    /// Create initial metadata for a new session.
    pub fn new(session_id: &str, model: &str) -> Self {
        let now = chrono::Utc::now().to_rfc3339();

        // Detect git context
        let cwd = std::env::current_dir()
            .map(|p| p.display().to_string())
            .unwrap_or_else(|_| ".".to_string());

        let git_root = std::process::Command::new("git")
            .args(["rev-parse", "--show-toplevel"])
            .output()
            .ok()
            .and_then(|o| {
                if o.status.success() {
                    String::from_utf8(o.stdout)
                        .ok()
                        .map(|s| s.trim().to_string())
                } else {
                    None
                }
            });

        let git_branch = std::process::Command::new("git")
            .args(["rev-parse", "--abbrev-ref", "HEAD"])
            .output()
            .ok()
            .and_then(|o| {
                if o.status.success() {
                    String::from_utf8(o.stdout)
                        .ok()
                        .map(|s| s.trim().to_string())
                } else {
                    None
                }
            });

        let git_head = std::process::Command::new("git")
            .args(["rev-parse", "--short", "HEAD"])
            .output()
            .ok()
            .and_then(|o| {
                if o.status.success() {
                    String::from_utf8(o.stdout)
                        .ok()
                        .map(|s| s.trim().to_string())
                } else {
                    None
                }
            });

        Self {
            session_id: session_id.to_string(),
            cwd,
            git_root,
            git_branch,
            git_head,
            selected_worktree: None,
            model: astra_core::model_override::normalize_model_override(Some(model))
                .map(str::to_string),
            permission_mode: None,
            session_name: None,
            created_at: now.clone(),
            updated_at: now,
            turn_count: 0,
            total_tokens_in: 0,
            total_tokens_out: 0,
            total_cache_read_tokens: 0,
            total_cache_creation_tokens: 0,
            status: "active".to_string(),
            summary: None,
            checkpoints: Vec::new(),
            parent_session_id: None,
            forked_at_turn: None,
            fork_note: None,
            correlation_id: None,
            agent_role: None,
            last_context_trace: None,
            background_shell_tasks: Vec::new(),
            background_local_agent_tasks: Vec::new(),
            last_persistence_error: None,
            discovered_skills: Vec::new(),
            pinned_tools: Vec::new(),
            deprioritized_tools: Vec::new(),
            tuned_config_json: None,
            projection_revision: 0,
            config_mutation_revision: 0,
        }
    }
    pub fn with_context(
        session_id: &str,
        model: &str,
        cwd: &str,
        git_branch: Option<&str>,
    ) -> Self {
        let now = chrono::Utc::now().to_rfc3339();
        Self {
            session_id: session_id.to_string(),
            cwd: cwd.to_string(),
            git_root: None,
            git_branch: git_branch.map(|s| s.to_string()),
            git_head: None,
            selected_worktree: None,
            model: astra_core::model_override::normalize_model_override(Some(model))
                .map(str::to_string),
            permission_mode: None,
            session_name: None,
            created_at: now.clone(),
            updated_at: now,
            turn_count: 0,
            total_tokens_in: 0,
            total_tokens_out: 0,
            total_cache_read_tokens: 0,
            total_cache_creation_tokens: 0,
            status: "active".to_string(),
            summary: None,
            checkpoints: Vec::new(),
            parent_session_id: None,
            forked_at_turn: None,
            fork_note: None,
            correlation_id: None,
            agent_role: None,
            last_context_trace: None,
            background_shell_tasks: Vec::new(),
            background_local_agent_tasks: Vec::new(),
            last_persistence_error: None,
            discovered_skills: Vec::new(),
            pinned_tools: Vec::new(),
            deprioritized_tools: Vec::new(),
            tuned_config_json: None,
            projection_revision: 0,
            config_mutation_revision: 0,
        }
    }

    /// Update after a turn completes.
    pub fn record_turn(
        &mut self,
        tokens_in: u64,
        tokens_out: u64,
        cache_read_tokens: u64,
        cache_creation_tokens: u64,
    ) {
        self.turn_count += 1;
        self.total_tokens_in += tokens_in;
        self.total_tokens_out += tokens_out;
        self.total_cache_read_tokens += cache_read_tokens;
        self.total_cache_creation_tokens += cache_creation_tokens;
        self.updated_at = chrono::Utc::now().to_rfc3339();
    }

    /// Record a checkpoint at the current turn.
    pub fn record_checkpoint(&mut self) {
        self.checkpoints.push(self.turn_count);
        self.updated_at = chrono::Utc::now().to_rfc3339();
    }

    /// Mark session as completed.
    pub fn mark_completed(&mut self, summary: Option<&str>) {
        self.status = "completed".to_string();
        if let Some(s) = summary {
            self.summary = Some(s.to_string());
        }
        self.updated_at = chrono::Utc::now().to_rfc3339();
    }

    /// Mark session as errored.
    pub fn mark_error(&mut self, error: &str) {
        self.status = "error".to_string();
        self.summary = Some(format!("Error: {}", &error[..error.len().min(200)]));
        self.updated_at = chrono::Utc::now().to_rfc3339();
    }
}

pub fn to_remote_artifact_record(
    metadata: &WorkspaceMetadata,
    user_id: &str,
) -> Result<SessionArtifactJsonRecord, serde_json::Error> {
    let mut metadata = canonical_workspace_metadata(metadata);
    // A selected checkout belongs to the local execution boundary.
    metadata.selected_worktree = None;
    Ok(SessionArtifactJsonRecord {
        artifact_id: WORKSPACE_METADATA_PROJECTION_ID.to_string(),
        session_id: metadata.session_id.clone(),
        user_id: user_id.to_string(),
        artifact_kind: WORKSPACE_METADATA_ARTIFACT_KIND.to_string(),
        source: Some("workspace_metadata".to_string()),
        turn: Some(metadata.turn_count),
        round: None,
        content: serde_json::to_value(&metadata)?,
        metadata: Some(json!({
            "model": astra_core::model_override::normalize_model_override(metadata.model.as_deref()),
            "status": metadata.status,
            "git_branch": metadata.git_branch,
        })),
        references: Vec::new(),
    })
}

pub async fn persist_remote_workspace(
    metadata: &WorkspaceMetadata,
    user_id: &str,
    store: &(impl SessionArtifactJsonStore + ?Sized),
) -> Result<StoredSessionArtifact, String> {
    let record = to_remote_artifact_record(metadata, user_id).map_err(|error| error.to_string())?;
    store
        .upsert_monotonic_workspace_projection(record, metadata.projection_revision)
        .await
        .map_err(|error| error.to_string())
}

pub fn read_workspace(session_id: &str) -> std::io::Result<WorkspaceMetadata> {
    read_workspace_at_path(session_id, &workspace_file_path(session_id)?)
}

fn read_workspace_at_path(session_id: &str, path: &Path) -> std::io::Result<WorkspaceMetadata> {
    let metadata = std::fs::metadata(path)?;
    if metadata.len() > MAX_WORKSPACE_YAML_SIZE {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!(
                "workspace.yaml too large ({} bytes, max {})",
                metadata.len(),
                MAX_WORKSPACE_YAML_SIZE
            ),
        ));
    }
    let content = std::fs::read_to_string(path)?;
    let metadata: WorkspaceMetadata = serde_yaml_ng::from_str(&content)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    validate_workspace_identity(session_id, &metadata)?;
    Ok(metadata)
}

/// Write workspace metadata to disk.
pub fn write_workspace(metadata: &WorkspaceMetadata) -> std::io::Result<()> {
    let dir = validated_workspace_dir(&metadata.session_id)?;
    std::fs::create_dir_all(&dir)?;
    sync_parent_dir(&dir)?;
    let _lock = lock_workspace(&dir)?;
    let mut candidate = metadata.clone();
    if let Some(current) = read_workspace_optional(&metadata.session_id)? {
        // Worktree selection and display names are changed atomically by their
        // explicit writers. A stale whole-session snapshot must not overwrite
        // either field after another runtime has committed an update.
        candidate.selected_worktree = current.selected_worktree;
        candidate.session_name = current.session_name;
        candidate.cwd = current.cwd;
        candidate.tuned_config_json = current.tuned_config_json;
        candidate.config_mutation_revision = current.config_mutation_revision;
        candidate.projection_revision = current.projection_revision;
    }
    candidate.bump_projection_revision()?;
    write_workspace_unlocked(&candidate, &dir)
}

/// Atomically read, update, and rewrite a workspace under its per-session lock.
///
/// Use this for field-level projections whose writer does not own the complete
/// workspace snapshot. A plain read followed by [`write_workspace`] is not an
/// atomic update and can otherwise erase fields written by another runtime.
pub fn update_workspace(
    session_id: &str,
    initialize: impl FnOnce() -> WorkspaceMetadata,
    update: impl FnOnce(&mut WorkspaceMetadata),
) -> std::io::Result<()> {
    update_workspace_for_owner(
        &crate::OwnerScope::local_user(),
        session_id,
        initialize,
        update,
    )
}

/// Apply the same atomic workspace update in an explicitly captured owner scope.
pub fn update_workspace_for_owner(
    owner_scope: &crate::OwnerScope,
    session_id: &str,
    initialize: impl FnOnce() -> WorkspaceMetadata,
    update: impl FnOnce(&mut WorkspaceMetadata),
) -> std::io::Result<()> {
    let dir = crate::local_session_artifact_store()
        .session_dir_for_owner(owner_scope, session_id)
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidInput, error))?;
    std::fs::create_dir_all(&dir)?;
    sync_parent_dir(&dir)?;
    let _lock = lock_workspace(&dir)?;
    let (mut metadata, existing_config) =
        match read_workspace_at_path(session_id, &dir.join("workspace.yaml")) {
            Ok(metadata) => {
                let config = (
                    metadata.tuned_config_json.clone(),
                    metadata.config_mutation_revision,
                    metadata.projection_revision,
                );
                (metadata, Some(config))
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => (initialize(), None),
            Err(error) => return Err(error),
        };
    validate_workspace_identity(session_id, &metadata)?;
    update(&mut metadata);
    if let Some((tuned_config_json, revision, projection_revision)) = existing_config {
        metadata.tuned_config_json = tuned_config_json;
        metadata.config_mutation_revision = revision;
        metadata.projection_revision = projection_revision;
    }
    metadata.bump_projection_revision()?;
    validate_workspace_identity(session_id, &metadata)?;
    write_workspace_unlocked(&metadata, &dir)
}

/// Update an existing workspace under its per-session lock.
///
/// Returns the canonical, committed workspace, or `None` when it does not
/// exist. Corrupt workspaces remain errors and are never silently replaced.
pub fn update_existing_workspace(
    session_id: &str,
    update: impl FnOnce(&mut WorkspaceMetadata),
) -> std::io::Result<Option<WorkspaceMetadata>> {
    update_existing_workspace_for_owner(&crate::OwnerScope::local_user(), session_id, update)
}

/// Update an existing workspace in the owner scope captured by its caller.
pub fn update_existing_workspace_for_owner(
    owner_scope: &crate::OwnerScope,
    session_id: &str,
    update: impl FnOnce(&mut WorkspaceMetadata),
) -> std::io::Result<Option<WorkspaceMetadata>> {
    let dir = validated_workspace_dir_for_owner(owner_scope, session_id)?;
    if !dir.exists() {
        return Ok(None);
    }
    let _lock = lock_workspace(&dir)?;
    let Some(mut metadata) = read_workspace_optional_for_owner(owner_scope, session_id)? else {
        return Ok(None);
    };
    validate_workspace_identity(session_id, &metadata)?;
    let tuned_config_json = metadata.tuned_config_json.clone();
    let config_mutation_revision = metadata.config_mutation_revision;
    let projection_revision = metadata.projection_revision;
    update(&mut metadata);
    metadata.tuned_config_json = tuned_config_json;
    metadata.config_mutation_revision = config_mutation_revision;
    metadata.projection_revision = projection_revision;
    metadata.bump_projection_revision()?;
    validate_workspace_identity(session_id, &metadata)?;
    let metadata = canonical_workspace_metadata(&metadata);
    write_workspace_unlocked(&metadata, &dir)?;
    Ok(Some(metadata))
}

/// Durable outcome of a conditional workspace config mutation.
///
/// `OutcomeUnknown` is reserved for a failure after the atomic rename. The
/// replacement is visible to this process, but its directory entry may not be
/// durable across a crash. Callers must not treat it as either an applied or a
/// rejected mutation, and must not issue an unconditional compensation.
#[derive(Debug)]
pub enum WorkspaceConfigMutationOutcome<T, R> {
    Applied {
        value: T,
        revision: u64,
        workspace: Box<WorkspaceMetadata>,
        postcommit: WorkspaceConfigPostCommitReceipt,
    },
    Rejected(R),
    OutcomeUnknown {
        value: T,
        revision: u64,
        observed: Option<Box<WorkspaceMetadata>>,
        reason: String,
    },
}

/// Result of a local side effect linearized with an applied workspace config
/// commit. A side-effect failure never rolls back or disguises the durable
/// config mutation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkspaceConfigPostCommitReceipt {
    pub recorded: bool,
    pub warning: Option<String>,
}

/// Return the proposed revision only when readback proves exact ownership of a
/// config mutation. Revision equality prevents ABA/same-value writers from
/// being mistaken for the caller, while the canonical config projection
/// prevents a conflicting value at the same revision from being accepted.
pub fn exact_workspace_config_owner_revision(
    proposed_revision: u64,
    proposed_tuned_config_json: &Option<String>,
    observed: Option<&WorkspaceMetadata>,
) -> Option<u64> {
    observed
        .filter(|workspace| {
            workspace.config_mutation_revision == proposed_revision
                && &workspace.tuned_config_json == proposed_tuned_config_json
        })
        .map(|_| proposed_revision)
}

#[derive(Debug)]
pub enum WorkspaceConfigRestoreOutcome {
    Applied {
        previous_value: serde_json::Value,
        config: Box<astra_config::RuntimeConfig>,
        revision: u64,
        workspace: Box<WorkspaceMetadata>,
        postcommit: WorkspaceConfigPostCommitReceipt,
    },
    Rejected {
        current_revision: u64,
        current_config: Box<astra_config::RuntimeConfig>,
        current_workspace: Box<WorkspaceMetadata>,
    },
    OutcomeUnknown {
        revision: u64,
        reason: String,
        observed_config: Option<Box<astra_config::RuntimeConfig>>,
        retry_revision: Option<u64>,
    },
}

struct WorkspaceConfigRestoreMutation {
    previous_value: serde_json::Value,
    committed_config: Box<astra_config::RuntimeConfig>,
    committed_tuned_config_json: Option<String>,
}

fn effective_workspace_config(
    workspace: &WorkspaceMetadata,
) -> std::io::Result<astra_config::RuntimeConfig> {
    workspace
        .tuned_config_json
        .as_deref()
        .map(serde_json::from_str)
        .transpose()
        .map(|config| config.unwrap_or_else(astra_config::RuntimeConfig::load))
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))
}

pub fn restore_workspace_config_override(
    session_id: &str,
    path: &str,
    new_value: serde_json::Value,
    expected_revision: u64,
    postcommit: impl FnOnce(&WorkspaceMetadata, u64, &serde_json::Value) -> Result<(), String>,
) -> Result<WorkspaceConfigRestoreOutcome, String> {
    let baseline = serde_json::to_value(astra_config::RuntimeConfig::load())
        .map_err(|error| error.to_string())?;
    let outcome = update_existing_workspace_config(
        session_id,
        |workspace| {
            let current_config = effective_workspace_config(workspace)?;
            if workspace.config_mutation_revision != expected_revision {
                return Ok(std::ops::ControlFlow::Break((
                    workspace.config_mutation_revision,
                    Box::new(current_config),
                    Box::new(workspace.clone()),
                )));
            }
            let mut candidate =
                serde_json::to_value(&current_config).map_err(std::io::Error::other)?;
            let previous_value =
                astra_config::replace_existing_json_path(&mut candidate, path, new_value.clone())
                    .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidInput, error))?;
            let committed_config: astra_config::RuntimeConfig =
                serde_json::from_value(candidate.clone()).map_err(std::io::Error::other)?;
            workspace.tuned_config_json = if candidate == baseline {
                None
            } else {
                Some(serde_json::to_string(&committed_config).map_err(std::io::Error::other)?)
            };
            workspace.updated_at = chrono::Utc::now().to_rfc3339();
            Ok(std::ops::ControlFlow::Continue(
                WorkspaceConfigRestoreMutation {
                    previous_value,
                    committed_config: Box::new(committed_config),
                    committed_tuned_config_json: workspace.tuned_config_json.clone(),
                },
            ))
        },
        |workspace, revision, mutation| postcommit(workspace, revision, &mutation.previous_value),
    )
    .map_err(|error| error.to_string())?;
    match outcome {
        WorkspaceConfigMutationOutcome::Applied {
            value,
            revision,
            workspace,
            postcommit,
        } => Ok(WorkspaceConfigRestoreOutcome::Applied {
            previous_value: value.previous_value,
            config: value.committed_config,
            revision,
            workspace,
            postcommit,
        }),
        WorkspaceConfigMutationOutcome::Rejected((
            current_revision,
            current_config,
            current_workspace,
        )) => Ok(WorkspaceConfigRestoreOutcome::Rejected {
            current_revision,
            current_config,
            current_workspace,
        }),
        WorkspaceConfigMutationOutcome::OutcomeUnknown {
            value,
            revision,
            observed,
            reason,
        } => {
            let retry_revision = exact_workspace_config_owner_revision(
                revision,
                &value.committed_tuned_config_json,
                observed.as_deref(),
            );
            let observed_config = observed
                .as_deref()
                .and_then(|workspace| effective_workspace_config(workspace).ok())
                .map(Box::new);
            Ok(WorkspaceConfigRestoreOutcome::OutcomeUnknown {
                revision,
                reason,
                observed_config,
                retry_revision,
            })
        }
    }
}

/// Conditionally mutate the config projection of an existing workspace under
/// its per-session file lock.
///
/// This is the sole owner-level write primitive for `tuned_config_json`. Every
/// accepted decision receives a fresh revision, including same-value writes.
/// A rejected decision never rewrites the workspace.
///
/// `postcommit` runs only after an `Applied` commit is durable and while the
/// per-session workspace file lock is still held. It must remain bounded and
/// local, and must not re-enter a workspace mutation for the same session.
/// Its error or panic is reported in the applied receipt without changing the
/// authoritative commit. It never runs for `Rejected` or `OutcomeUnknown`.
pub fn update_existing_workspace_config<T, R>(
    session_id: &str,
    update: impl FnOnce(&mut WorkspaceMetadata) -> std::io::Result<std::ops::ControlFlow<R, T>>,
    postcommit: impl FnOnce(&WorkspaceMetadata, u64, &T) -> Result<(), String>,
) -> std::io::Result<WorkspaceConfigMutationOutcome<T, R>> {
    let dir = validated_workspace_dir(session_id)?;
    if !dir.exists() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            format!("workspace does not exist for session {session_id}"),
        ));
    }
    let _lock = lock_workspace(&dir)?;
    let Some(mut metadata) = read_workspace_optional(session_id)? else {
        return Err(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            format!("workspace does not exist for session {session_id}"),
        ));
    };
    let projection_revision = metadata.projection_revision;
    let value = match update(&mut metadata)? {
        std::ops::ControlFlow::Continue(value) => value,
        std::ops::ControlFlow::Break(rejection) => {
            return Ok(WorkspaceConfigMutationOutcome::Rejected(rejection));
        }
    };
    metadata.config_mutation_revision = metadata
        .config_mutation_revision
        .checked_add(1)
        .ok_or_else(|| std::io::Error::other("workspace config mutation revision exhausted"))?;
    metadata.projection_revision = projection_revision;
    metadata.bump_projection_revision()?;
    validate_workspace_identity(session_id, &metadata)?;
    let revision = metadata.config_mutation_revision;
    let metadata = canonical_workspace_metadata(&metadata);
    match commit_workspace_unlocked(&metadata, &dir)? {
        WorkspaceCommitOutcome::Applied => {
            let postcommit = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                postcommit(&metadata, revision, &value)
            })) {
                Ok(Ok(())) => WorkspaceConfigPostCommitReceipt {
                    recorded: true,
                    warning: None,
                },
                Ok(Err(warning)) => WorkspaceConfigPostCommitReceipt {
                    recorded: false,
                    warning: Some(warning),
                },
                Err(_) => WorkspaceConfigPostCommitReceipt {
                    recorded: false,
                    warning: Some("workspace config postcommit callback panicked".to_string()),
                },
            };
            Ok(WorkspaceConfigMutationOutcome::Applied {
                value,
                revision,
                workspace: Box::new(metadata),
                postcommit,
            })
        }
        WorkspaceCommitOutcome::OutcomeUnknown(error) => {
            let (observed, readback_error) = match read_workspace_optional(session_id) {
                Ok(observed) => (observed, None),
                Err(readback_error) => (None, Some(readback_error)),
            };
            let reason = match readback_error {
                Some(readback_error) => {
                    format!("{error}; workspace readback also failed: {readback_error}")
                }
                None => error.to_string(),
            };
            Ok(WorkspaceConfigMutationOutcome::OutcomeUnknown {
                value,
                revision,
                observed: observed.map(Box::new),
                reason,
            })
        }
    }
}

fn validate_workspace_identity(
    expected_session_id: &str,
    metadata: &WorkspaceMetadata,
) -> std::io::Result<()> {
    if metadata.session_id == expected_session_id {
        return Ok(());
    }
    Err(std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        format!(
            "workspace session_id mismatch: expected {expected_session_id}, found {}",
            metadata.session_id
        ),
    ))
}

fn lock_workspace(dir: &Path) -> std::io::Result<std::fs::File> {
    use fs2::FileExt;

    let lock_path = dir.join(".workspace.lock");
    let create_attempt = std::fs::OpenOptions::new()
        .create_new(true)
        .read(true)
        .write(true)
        .open(&lock_path);
    let (file, created) = match create_attempt {
        Ok(file) => (file, true),
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => (
            std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&lock_path)?,
            false,
        ),
        Err(error) => return Err(error),
    };
    if created {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
        }
        sync_parent_dir(&lock_path)?;
    }
    file.lock_exclusive()?;
    Ok(file)
}

enum WorkspaceCommitOutcome {
    Applied,
    OutcomeUnknown(std::io::Error),
}

fn write_workspace_unlocked(metadata: &WorkspaceMetadata, dir: &Path) -> std::io::Result<()> {
    match commit_workspace_unlocked(metadata, dir)? {
        WorkspaceCommitOutcome::Applied => Ok(()),
        WorkspaceCommitOutcome::OutcomeUnknown(error) => Err(error),
    }
}

fn commit_workspace_unlocked(
    metadata: &WorkspaceMetadata,
    dir: &Path,
) -> std::io::Result<WorkspaceCommitOutcome> {
    let metadata = canonical_workspace_metadata(metadata);
    let path = dir.join("workspace.yaml");
    let yaml = serde_yaml_ng::to_string(&metadata)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    if yaml.len() as u64 > MAX_WORKSPACE_YAML_SIZE {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!(
                "workspace.yaml too large ({} bytes, max {})",
                yaml.len(),
                MAX_WORKSPACE_YAML_SIZE
            ),
        ));
    }

    // Atomic write: tmp → fsync → rename → fsync parent
    let tmp_path = path.with_extension("yaml.tmp");
    {
        use std::io::Write;
        let file = std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&tmp_path)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            // Set restrictive permissions (0o600) before writing sensitive session data
            file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
        }
        let mut writer = std::io::BufWriter::new(file);
        writer.write_all(yaml.as_bytes())?;
        writer.flush()?;
        writer.get_ref().sync_all()?; // fsync data to disk
    }
    // Atomic rename
    std::fs::rename(&tmp_path, &path).inspect_err(|_| {
        let _ = std::fs::remove_file(&tmp_path);
    })?;
    match sync_workspace_commit_parent(&path) {
        Ok(()) => Ok(WorkspaceCommitOutcome::Applied),
        Err(error) => Ok(WorkspaceCommitOutcome::OutcomeUnknown(error)),
    }
}

/// Read workspace metadata when present, while preserving corruption as an error.
pub fn read_workspace_optional(session_id: &str) -> std::io::Result<Option<WorkspaceMetadata>> {
    match read_workspace(session_id) {
        Ok(metadata) => Ok(Some(metadata)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

/// Read a workspace from a previously captured owner scope.
pub fn read_workspace_optional_for_owner(
    owner_scope: &crate::OwnerScope,
    session_id: &str,
) -> std::io::Result<Option<WorkspaceMetadata>> {
    let dir = crate::local_session_artifact_store()
        .session_dir_for_owner(owner_scope, session_id)
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidInput, error))?;
    match read_workspace_at_path(session_id, &dir.join("workspace.yaml")) {
        Ok(metadata) => Ok(Some(metadata)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

/// Get the `workspace.yaml` path for a validated session id.
pub fn workspace_file_path(session_id: &str) -> std::io::Result<PathBuf> {
    Ok(validated_workspace_dir(session_id)?.join("workspace.yaml"))
}

/// Move an unreadable or corrupt `workspace.yaml` aside before rebuilding it.
///
/// Returns the backup path when a workspace file existed and was renamed.
pub fn backup_invalid_workspace_file(session_id: &str) -> std::io::Result<Option<PathBuf>> {
    backup_invalid_workspace_file_for_owner(&crate::OwnerScope::local_user(), session_id)
}

/// Preserve an invalid workspace without consulting the current global owner.
pub fn backup_invalid_workspace_file_for_owner(
    owner_scope: &crate::OwnerScope,
    session_id: &str,
) -> std::io::Result<Option<PathBuf>> {
    let dir = validated_workspace_dir_for_owner(owner_scope, session_id)?;
    if !dir.exists() {
        return Ok(None);
    }
    let _lock = lock_workspace(&dir)?;
    let path = dir.join("workspace.yaml");
    if !path.exists() {
        return Ok(None);
    }
    // The caller's read happened before this lock was acquired. Another
    // writer may have repaired the file meanwhile, so revalidate under the
    // lock before moving anything aside.
    if read_workspace_at_path(session_id, &path).is_ok() {
        return Ok(None);
    }

    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let backup_path = path.with_file_name(format!("workspace.yaml.corrupt-{stamp}"));
    std::fs::rename(&path, &backup_path)?;
    sync_parent_dir(&backup_path)?;
    Ok(Some(backup_path))
}

fn validated_workspace_dir(session_id: &str) -> std::io::Result<PathBuf> {
    validated_workspace_dir_for_owner(&crate::OwnerScope::local_user(), session_id)
}

pub(crate) fn validated_workspace_dir_for_owner(
    owner_scope: &crate::OwnerScope,
    session_id: &str,
) -> std::io::Result<PathBuf> {
    crate::local_session_artifact_store()
        .session_dir_for_owner(owner_scope, session_id)
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidInput, error))
}

#[cfg(unix)]
fn sync_parent_dir(path: &Path) -> std::io::Result<()> {
    let Some(parent) = path.parent() else {
        return Ok(());
    };
    std::fs::File::open(parent)?.sync_all()
}

#[cfg(windows)]
fn sync_parent_dir(path: &Path) -> std::io::Result<()> {
    use std::os::windows::fs::OpenOptionsExt;

    const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;

    let Some(parent) = path.parent() else {
        return Ok(());
    };
    std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
        .open(parent)?
        .sync_all()
}

#[cfg(not(any(unix, windows)))]
fn sync_parent_dir(path: &Path) -> std::io::Result<()> {
    let _ = path;
    Ok(())
}

fn sync_workspace_commit_parent(path: &Path) -> std::io::Result<()> {
    #[cfg(any(test, feature = "e2e-hooks"))]
    if WORKSPACE_COMMIT_SYNC_FAILURE_ONCE.with(|fail| fail.replace(false)) {
        return Err(std::io::Error::other(
            "injected workspace commit directory sync failure",
        ));
    }
    sync_parent_dir(path)
}

#[cfg(any(test, feature = "e2e-hooks"))]
thread_local! {
    static WORKSPACE_COMMIT_SYNC_FAILURE_ONCE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(any(test, feature = "e2e-hooks"))]
#[doc(hidden)]
pub fn inject_workspace_commit_parent_sync_failure_once() {
    WORKSPACE_COMMIT_SYNC_FAILURE_ONCE.with(|fail| fail.set(true));
}

/// Get the workspace directory for a session.
fn workspace_dir(session_id: &str) -> PathBuf {
    assert!(
        crate::session_journal::validate_session_id(session_id).is_ok(),
        "unsafe session ID passed to workspace_dir: {session_id}"
    );
    crate::local_session_artifact_store()
        .session_dir(session_id)
        .expect("validated session_id must resolve workspace dir")
}

/// Get the workspace directory path (public, for use by checkpoint module).
pub fn workspace_dir_for(session_id: &str) -> PathBuf {
    workspace_dir(session_id)
}

/// Summary of a historical session for the same project.
#[derive(Debug, Clone)]
pub struct ProjectSessionSummary {
    pub session_id: String,
    pub summary: Option<String>,
    pub model: Option<String>,
    pub turn_count: u32,
    pub status: String,
    pub updated_at: String,
    pub git_branch: Option<String>,
}

/// Maximum number of sessions to scan when searching by git_root.
/// We over-scan since many sessions may belong to other repos.
const GIT_ROOT_SCAN_MULTIPLIER: usize = 5;
/// Maximum characters for summary preview in project context formatting.
const SUMMARY_PREVIEW_CHARS: usize = 200;

/// List recent sessions that share the same `git_root`, excluding the current session.
/// Returns up to `limit` sessions, most-recent first.
pub fn list_sessions_by_git_root(
    git_root: &str,
    exclude_session: Option<&str>,
    limit: usize,
) -> Vec<ProjectSessionSummary> {
    // Get recent session IDs (scan a wider set to filter down)
    let scan_limit = limit * GIT_ROOT_SCAN_MULTIPLIER;
    let session_ids = match crate::session_journal::list_sessions_by_time(scan_limit) {
        Ok(ids) => ids,
        Err(e) => {
            eprintln!("[knowledge-backflow] Failed to scan sessions: {e}");
            return Vec::new();
        }
    };

    let mut results = Vec::new();
    for sid in &session_ids {
        if let Some(exclude) = exclude_session
            && sid == exclude
        {
            continue;
        }
        // Try reading workspace metadata; skip if unavailable, but surface corruption.
        let workspace = match read_workspace_optional(sid) {
            Ok(workspace) => workspace,
            Err(error) => {
                eprintln!(
                    "[knowledge-backflow] Failed to read workspace for {}: {}",
                    sid, error
                );
                continue;
            }
        };
        if let Some(ws) = workspace
            && ws.git_root.as_deref() == Some(git_root)
        {
            results.push(ProjectSessionSummary {
                session_id: sid.clone(),
                summary: ws.summary,
                model: ws.model,
                turn_count: ws.turn_count,
                status: ws.status,
                updated_at: ws.updated_at,
                git_branch: ws.git_branch,
            });
            if results.len() >= limit {
                break;
            }
        }
    }
    results
}

/// Format project session summaries into a context string for injection.
pub fn format_project_context(summaries: &[ProjectSessionSummary]) -> String {
    if summaries.is_empty() {
        return String::new();
    }
    let mut out = String::from("[Project context — previous sessions on this repo]\n");
    for (i, s) in summaries.iter().enumerate() {
        let branch = s.git_branch.as_deref().unwrap_or("?");
        let summary = s.summary.as_deref().unwrap_or("(no summary)");
        // Truncate summary preview
        let summary: String = summary.chars().take(SUMMARY_PREVIEW_CHARS).collect();
        out.push_str(&format!(
            "{}. [{}] ({}, {} turns, branch: {}) {}\n",
            i + 1,
            s.status,
            &s.updated_at[..10.min(s.updated_at.len())],
            s.turn_count,
            branch,
            summary,
        ));
    }
    out
}

/// Finalize workspace at session end: extract summary from journal and mark completed.
/// Returns the summary string if one was found.
pub fn finalize_workspace_on_end(session_id: &str) -> std::io::Result<Option<String>> {
    finalize_workspace_on_end_for_owner(&crate::local_owner_scope(), session_id)
}

/// Complete only the captured owner's workspace after an identity replacement.
pub fn finalize_workspace_on_end_for_owner(
    owner: &crate::OwnerScope,
    session_id: &str,
) -> std::io::Result<Option<String>> {
    let dir = crate::local_session_artifact_store()
        .session_dir_for_owner(owner, session_id)
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidInput, error))?;
    match read_workspace_at_path(session_id, &dir.join("workspace.yaml")) {
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    }
    let summary = extract_last_compact_summary_for_owner(owner, session_id)?;
    update_existing_workspace_for_owner(owner, session_id, |workspace| {
        workspace.mark_completed(summary.as_deref());
    })?;
    Ok(summary)
}

/// Extract the summary from the last Compact journal event that has compact_summary metadata.
#[cfg(test)]
fn extract_last_compact_summary(session_id: &str) -> std::io::Result<Option<String>> {
    extract_last_compact_summary_for_owner(&crate::local_owner_scope(), session_id)
}

fn extract_last_compact_summary_for_owner(
    owner: &crate::OwnerScope,
    session_id: &str,
) -> std::io::Result<Option<String>> {
    let events = crate::session_journal::read_journal_for_owner(owner, session_id)?;
    Ok(events
        .iter()
        .rev()
        .filter(|e| e.event_type == crate::session_journal::JournalEventType::Compact)
        .find_map(|e| {
            e.metadata
                .as_ref()
                .and_then(|m| m.get("compact_summary"))
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
                .map(|s| s.to_string())
        }))
}

// ─── Tests ───────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    #[test]
    #[serial_test::serial]
    fn finalization_after_owner_change_only_completes_the_captured_workspace() {
        use super::*;
        let root = tempfile::tempdir().unwrap();
        let _guard = crate::session_journal::JournalDirGuard::new(root.path());
        let old = crate::OwnerScope::user("finalizer-old-owner").unwrap();
        let current = crate::local_owner_scope();
        let sid = "same-session-id";
        for owner in [&old, &current] {
            update_workspace_for_owner(owner, sid, || WorkspaceMetadata::new(sid, "model"), |_| {})
                .unwrap();
        }
        finalize_workspace_on_end_for_owner(&old, sid).unwrap();
        let old_path = crate::local_session_artifact_store()
            .session_dir_for_owner(&old, sid)
            .unwrap()
            .join("workspace.yaml");
        assert_eq!(
            read_workspace_at_path(sid, &old_path).unwrap().status,
            "completed"
        );
        assert_eq!(read_workspace(sid).unwrap().status, "active");
    }

    #[test]
    #[serial_test::serial]
    fn explicit_owner_workspace_update_reads_and_writes_only_the_captured_namespace() {
        use super::*;
        let root = tempfile::tempdir().unwrap();
        let _guard = crate::session_journal::JournalDirGuard::new(root.path());
        let sid = "workspace-explicit-owner-update";
        let owner = crate::OwnerScope::user("captured-workspace-owner").unwrap();
        assert_ne!(owner, crate::OwnerScope::local_user());
        update_workspace_for_owner(
            &owner,
            sid,
            || WorkspaceMetadata::new(sid, "default"),
            |workspace| {
                workspace.turn_count = 3;
                workspace.summary = Some("captured owner evidence".into());
            },
        )
        .unwrap();
        update_workspace(
            sid,
            || WorkspaceMetadata::new(sid, "default"),
            |workspace| workspace.turn_count = 20,
        )
        .unwrap();
        update_workspace_for_owner(
            &owner,
            sid,
            || panic!("existing captured workspace must be read"),
            |workspace| {
                assert_eq!(workspace.turn_count, 3);
                workspace.turn_count = 4;
                workspace.discovered_skills.push("captured-skill".into());
            },
        )
        .unwrap();
        assert_eq!(read_workspace(sid).unwrap().turn_count, 20);
        let captured = read_workspace_optional_for_owner(&owner, sid)
            .unwrap()
            .unwrap();
        assert_eq!(captured.turn_count, 4);
        assert_eq!(captured.summary.as_deref(), Some("captured owner evidence"));
        assert_eq!(
            captured.discovered_skills,
            vec!["captured-skill".to_string()]
        );

        let error = update_workspace_for_owner(
            &owner,
            sid,
            || panic!("workspace exists"),
            |workspace| workspace.summary = Some("x".repeat(MAX_WORKSPACE_YAML_SIZE as usize)),
        )
        .unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
        assert_eq!(
            read_workspace_optional_for_owner(&owner, sid)
                .unwrap()
                .unwrap()
                .summary
                .as_deref(),
            Some("captured owner evidence"),
            "a rejected oversized update must leave the prior workspace readable"
        );
    }

    use super::*;
    use crate::session_journal::{JournalDirGuard, ProcessJournalDirGuard};
    use async_trait::async_trait;
    use std::sync::{Arc, Mutex};

    #[derive(Clone, Default)]
    struct RecordingArtifactStore {
        seen: Arc<Mutex<Option<SessionArtifactJsonRecord>>>,
    }

    fn stored(record: SessionArtifactJsonRecord) -> StoredSessionArtifact {
        StoredSessionArtifact {
            artifact_id: record.artifact_id.clone(),
            session_id: record.session_id,
            user_id: record.user_id,
            artifact_kind: record.artifact_kind,
            source: record.source,
            turn: record.turn,
            round: record.round,
            content: record.content,
            metadata: record.metadata,
            retention_policy: Some("default".into()),
            retention_until: None,
            status: Some("active".into()),
            referenced_by_citation_count: 0,
            referenced_by_durable_count: 0,
            created_at: Some("2026-04-25T14:00:00Z".into()),
        }
    }

    #[async_trait]
    impl SessionArtifactJsonStore for RecordingArtifactStore {
        async fn persist_json_artifact(
            &self,
            record: SessionArtifactJsonRecord,
        ) -> Result<StoredSessionArtifact, crate::SessionArtifactStoreError> {
            *astra_core::sync_poison::recover_mutex_lock(&self.seen) = Some(record.clone());
            Ok(stored(record))
        }

        async fn upsert_json_artifact_projection(
            &self,
            record: SessionArtifactJsonRecord,
        ) -> Result<StoredSessionArtifact, crate::SessionArtifactStoreError> {
            self.persist_json_artifact(record).await
        }

        async fn upsert_monotonic_workspace_projection(
            &self,
            record: SessionArtifactJsonRecord,
            projection_revision: u64,
        ) -> Result<StoredSessionArtifact, crate::SessionArtifactStoreError> {
            let mut current = astra_core::sync_poison::recover_mutex_lock(&self.seen);
            if let Some(stored_record) = current.as_ref() {
                let stored_revision = stored_record.content["projection_revision"]
                    .as_u64()
                    .expect("stored workspace projection revision");
                if stored_revision > projection_revision {
                    return Ok(stored(stored_record.clone()));
                }
                if stored_revision == projection_revision && stored_record.content != record.content
                {
                    return Err(
                        crate::SessionArtifactStoreError::WorkspaceProjectionRevisionConflict {
                            revision: projection_revision,
                        },
                    );
                }
            }
            *current = Some(record.clone());
            Ok(stored(record))
        }

        async fn load_json_artifact(
            &self,
            _user_id: &str,
            _session_id: &str,
            _artifact_id: &str,
        ) -> Result<Option<StoredSessionArtifact>, crate::SessionArtifactStoreError> {
            Ok(None)
        }

        async fn load_latest_json_artifact(
            &self,
            _user_id: &str,
            _session_id: &str,
            _artifact_kind: &str,
        ) -> Result<Option<StoredSessionArtifact>, crate::SessionArtifactStoreError> {
            Ok(None)
        }

        async fn list_json_artifacts(
            &self,
            _user_id: &str,
            _session_id: &str,
            _artifact_kind: Option<&str>,
            _limit: usize,
            _cursor: Option<crate::SessionArtifactListCursor>,
        ) -> Result<crate::SessionArtifactListPage, crate::SessionArtifactStoreError> {
            Ok(crate::SessionArtifactListPage {
                artifacts: Vec::new(),
                limit: 0,
                next_cursor: None,
            })
        }
    }

    #[test]
    fn new_workspace_has_correct_defaults() {
        let ws =
            WorkspaceMetadata::with_context("sess-1", "gpt-4", "/home/user/project", Some("main"));
        assert_eq!(ws.session_id, "sess-1");
        assert_eq!(ws.model.as_deref(), Some("gpt-4"));
        assert_eq!(ws.cwd, "/home/user/project");
        assert_eq!(ws.git_branch, Some("main".to_string()));
        assert_eq!(ws.turn_count, 0);
        assert_eq!(ws.total_tokens_in, 0);
        assert_eq!(ws.status, "active");
        assert!(ws.checkpoints.is_empty());
    }

    #[test]
    fn record_turn_increments_counters() {
        let mut ws = WorkspaceMetadata::with_context("s", "m", "/tmp", None);
        ws.record_turn(100, 50, 20, 5);
        assert_eq!(ws.turn_count, 1);
        assert_eq!(ws.total_tokens_in, 100);
        assert_eq!(ws.total_tokens_out, 50);
        assert_eq!(ws.total_cache_read_tokens, 20);
        assert_eq!(ws.total_cache_creation_tokens, 5);

        ws.record_turn(200, 100, 30, 7);
        assert_eq!(ws.turn_count, 2);
        assert_eq!(ws.total_tokens_in, 300);
        assert_eq!(ws.total_tokens_out, 150);
        assert_eq!(ws.total_cache_read_tokens, 50);
        assert_eq!(ws.total_cache_creation_tokens, 12);
    }

    #[test]
    fn record_checkpoint_appends_turn_number() {
        let mut ws = WorkspaceMetadata::with_context("s", "m", "/tmp", None);
        ws.record_turn(10, 5, 0, 0);
        ws.record_turn(10, 5, 0, 0);
        ws.record_turn(10, 5, 0, 0);
        ws.record_checkpoint();
        ws.record_checkpoint();
        assert_eq!(ws.checkpoints, vec![3, 3]);

        ws.record_turn(10, 5, 0, 0);
        ws.record_turn(10, 5, 0, 0);
        ws.record_checkpoint();
        assert_eq!(ws.checkpoints, vec![3, 3, 5]);
    }

    #[test]
    fn mark_completed_updates_status() {
        let mut ws = WorkspaceMetadata::with_context("s", "m", "/tmp", None);
        ws.mark_completed(Some("Task done"));
        assert_eq!(ws.status, "completed");
        assert_eq!(ws.summary, Some("Task done".to_string()));
    }

    #[test]
    fn mark_error_updates_status() {
        let mut ws = WorkspaceMetadata::with_context("s", "m", "/tmp", None);
        ws.mark_error("Connection refused");
        assert_eq!(ws.status, "error");
        assert!(ws.summary.as_ref().unwrap().contains("Connection refused"));
    }

    #[test]
    fn workspace_serializes_to_yaml() {
        let ws = WorkspaceMetadata::with_context("sess-1", "gpt-4", "/home/user", Some("main"));
        let yaml = serde_yaml_ng::to_string(&ws).unwrap();
        assert!(yaml.contains("session_id: sess-1"));
        assert!(yaml.contains("model: gpt-4"));
        assert!(yaml.contains("status: active"));
        // Optional empty fields should be omitted
        assert!(!yaml.contains("summary"));
    }

    #[test]
    fn workspace_does_not_persist_symbolic_default_model() {
        let ws = WorkspaceMetadata::with_context("sess-1", " default ", "/home/user", Some("main"));
        let yaml = serde_yaml_ng::to_string(&ws).unwrap();
        assert!(!yaml.contains("model:"));
    }

    #[test]
    fn workspace_legacy_default_model_deserializes_as_no_override() {
        let yaml = "session_id: s\ncwd: /tmp\nmodel: default\ncreated_at: '2025-01-01T00:00:00Z'\nupdated_at: '2025-01-01T00:00:00Z'\nturn_count: 0\ntotal_tokens_in: 0\ntotal_tokens_out: 0\nstatus: active\nprojection_revision: 0\nconfig_mutation_revision: 0\n";
        let ws: WorkspaceMetadata = serde_yaml_ng::from_str(yaml).unwrap();
        assert!(ws.model.is_none());
    }

    #[test]
    fn workspace_yaml_round_trip() {
        let mut ws = WorkspaceMetadata::with_context("sess-1", "gpt-4", "/home/user", Some("main"));
        ws.permission_mode = Some("plan".into());
        ws.record_turn(100, 50, 25, 4);
        ws.record_checkpoint();
        ws.mark_completed(Some("Done"));

        let yaml = serde_yaml_ng::to_string(&ws).unwrap();
        let parsed: WorkspaceMetadata = serde_yaml_ng::from_str(&yaml).unwrap();
        assert_eq!(parsed.session_id, "sess-1");
        assert_eq!(parsed.permission_mode.as_deref(), Some("plan"));
        assert_eq!(parsed.turn_count, 1);
        assert_eq!(parsed.checkpoints, vec![1]);
        assert_eq!(parsed.status, "completed");
        assert_eq!(parsed.summary, Some("Done".to_string()));
        assert_eq!(parsed.total_cache_read_tokens, 25);
        assert_eq!(parsed.total_cache_creation_tokens, 4);
        assert!(
            !yaml.contains("health_avoidance_tools"),
            "tool health belongs in turn health surfaces, not workspace metadata"
        );
    }

    #[test]
    fn selected_worktree_is_local_and_survives_stale_workspace_updates() {
        let temp = tempfile::tempdir().unwrap();
        let _guard = JournalDirGuard::new(temp.path());
        let initial = WorkspaceMetadata::with_context("selected-worktree", "model", "/repo", None);
        write_workspace(&initial).unwrap();
        let selected = SelectedWorktree::Selected {
            path: PathBuf::from("/local/checkout"),
            branch: "feature".into(),
            original_root: PathBuf::from("/repo"),
            original_head_commit: Some("abc".into()),
            git_identity: "fixture".into(),
        };
        update_workspace(
            &initial.session_id,
            || unreachable!(),
            |metadata| metadata.selected_worktree = Some(selected.clone()),
        )
        .unwrap();
        write_workspace(&initial).unwrap();
        let current = read_workspace(&initial.session_id).unwrap();
        assert_eq!(current.selected_worktree, Some(selected));
        let remote = to_remote_artifact_record(&current, "user").unwrap();
        assert!(remote.content.get("selected_worktree").is_none());
    }

    #[test]
    fn workspace_remote_artifact_record_uses_workspace_kind() {
        let mut ws = WorkspaceMetadata::with_context("sess-1", "gpt-4", "/home/user", Some("main"));
        ws.record_turn(100, 50, 0, 0);
        let record = to_remote_artifact_record(&ws, "user-1").unwrap();
        assert_eq!(record.session_id, "sess-1");
        assert_eq!(record.user_id, "user-1");
        assert_eq!(record.artifact_id, WORKSPACE_METADATA_PROJECTION_ID);
        assert_eq!(record.artifact_kind, WORKSPACE_METADATA_ARTIFACT_KIND);
        assert_eq!(record.source.as_deref(), Some("workspace_metadata"));
        assert_eq!(record.turn, Some(1));
        assert_eq!(record.content["cwd"], "/home/user");
        assert_eq!(record.metadata.as_ref().unwrap()["status"], "active");
    }

    #[tokio::test]
    async fn persist_remote_workspace_uses_workspace_record() {
        let mut ws = WorkspaceMetadata::with_context("sess-1", "gpt-4", "/home/user", Some("main"));
        ws.record_turn(100, 50, 0, 0);
        ws.projection_revision = 2;
        let store = RecordingArtifactStore::default();

        persist_remote_workspace(&ws, "user-1", &store)
            .await
            .unwrap();
        let mut stale = ws.clone();
        stale.projection_revision = 1;
        stale.status = "completed".into();
        let retained = persist_remote_workspace(&stale, "user-1", &store)
            .await
            .unwrap();
        let seen = store
            .seen
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .expect("captured record");

        assert_eq!(seen.artifact_kind, WORKSPACE_METADATA_ARTIFACT_KIND);
        assert_eq!(seen.artifact_id, WORKSPACE_METADATA_PROJECTION_ID);
        assert_eq!(seen.turn, Some(1));
        assert_eq!(retained.content["projection_revision"], 2);
        assert_eq!(seen.content["status"], "active");
    }

    #[test]
    fn workspace_context_trace_signal_round_trip() {
        let mut ws = WorkspaceMetadata::with_context("sess-trace", "gpt-4", "/tmp", Some("main"));
        ws.last_context_trace = Some(ContextTraceSignal {
            turn_id: "turn-7".into(),
            captured_at: Some("2026-04-10T12:00:00Z".into()),
            tool_surface: Some(ContextTraceToolSurface {
                tools_available: 12,
                visible_tools: vec!["lsp".into(), "view".into()],
                surface_scope: "latest_round".into(),
                latency_ms: 18,
            }),
            memory: Some(ContextTraceMemorySignal {
                prompt_excerpts: Some(1),
                index_reused: true,
                history_results: 2,
                outcome: astra_turn_types::MemoryRetrievalOutcome::Complete,
                query: "resume trace persistence".into(),
                candidates_considered: 7,
                selected_memory_ids: vec!["m1".into(), "m2".into()],
                total_tokens: 240,
                latency_ms: 9,
            }),
            history: Some(ContextTraceHistorySignal {
                retained_groups: 5,
                total_tokens: 522,
            }),
            budget: Some(ContextTraceBudgetSignal {
                max_tokens: 20_000,
                total_used: 14_200,
                budget_pressure: 0.84,
                compression_triggered: true,
            }),
            timing: Some(ContextTraceTimingSignal {
                turn: 7,
                context_assembly_ms: Some(14),
                ttft_ms: Some(220),
                llm_total_ms: Some(1100),
                tool_execution_ms: Some(330),
                total_ms: 1600,
            }),
        });

        let yaml = serde_yaml_ng::to_string(&ws).unwrap();
        let parsed: WorkspaceMetadata = serde_yaml_ng::from_str(&yaml).unwrap();

        assert_eq!(parsed.last_context_trace, ws.last_context_trace);
    }

    #[test]
    #[serial_test::serial]
    fn workspace_persistence_canonicalizes_tool_and_skill_names() {
        let temp = tempfile::tempdir().unwrap();
        let sessions_dir = temp.path().join("sessions");
        std::fs::create_dir_all(&sessions_dir).unwrap();
        let _guard = JournalDirGuard::new(&sessions_dir);

        let session_id = "workspace-canonical-names";
        let mut ws = WorkspaceMetadata::with_context(session_id, "gpt-4", "/tmp", Some("main"));
        ws.discovered_skills = vec![
            "".into(),
            " review ".into(),
            "review".into(),
            " planning".into(),
        ];
        ws.last_context_trace = Some(ContextTraceSignal {
            turn_id: "turn-7".into(),
            captured_at: None,
            tool_surface: Some(ContextTraceToolSurface {
                tools_available: 4,
                visible_tools: vec![" ".into(), " rg ".into(), "rg".into(), "bash".into()],
                surface_scope: "latest_round".into(),
                latency_ms: 18,
            }),
            memory: None,
            history: None,
            budget: None,
            timing: None,
        });

        write_workspace(&ws).unwrap();
        let parsed = read_workspace(session_id).unwrap();
        assert_eq!(
            parsed.discovered_skills,
            vec!["review".to_string(), "planning".to_string()]
        );
        assert_eq!(
            parsed
                .last_context_trace
                .as_ref()
                .and_then(|trace| trace.tool_surface.as_ref())
                .map(|surface| surface.visible_tools.clone())
                .unwrap(),
            vec!["rg".to_string(), "bash".to_string()]
        );

        let record = to_remote_artifact_record(&ws, "user-1").unwrap();
        assert_eq!(
            record.content["discovered_skills"],
            serde_json::json!(["review", "planning"])
        );
        assert_eq!(
            record.content["last_context_trace"]["tool_surface"]["visible_tools"],
            serde_json::json!(["rg", "bash"])
        );
    }

    #[test]
    fn background_shell_tasks_round_trip_through_workspace_yaml() {
        let mut ws = WorkspaceMetadata::with_context("sess-bg", "gpt-4", "/tmp", Some("main"));
        ws.background_shell_tasks = vec![BackgroundShellTaskProjection {
            terminal_facts: None,
            id: "bg-shell-1".into(),
            status: "running".into(),
            title: "cargo test -p astra-cli".into(),
            started_at_ms: 1_766_000_000_123,
            ended_at_ms: Some(1_766_000_005_678),
            stdout_path: "/tmp/astra/bg-shell-1.stdout".into(),
            stderr_path: "/tmp/astra/bg-shell-1.stderr".into(),
            exit_code: None,
            terminal_reason: None,
        }];

        let yaml = serde_yaml_ng::to_string(&ws).unwrap();
        let parsed: WorkspaceMetadata = serde_yaml_ng::from_str(&yaml).unwrap();

        assert_eq!(parsed.background_shell_tasks, ws.background_shell_tasks);
    }

    #[test]
    fn background_local_agent_tasks_round_trip_through_workspace_yaml() {
        let mut ws =
            WorkspaceMetadata::with_context("sess-bg-agent", "gpt-4", "/tmp", Some("main"));
        ws.background_local_agent_tasks = vec![BackgroundLocalAgentTaskProjection {
            id: "agent-1".into(),
            run_id: "run-agent-1".into(),
            parent_run_id: "root".into(),
            status: "running".into(),
            title: "review auth flow".into(),
            started_at_ms: 1_766_000_000_123,
            ended_at_ms: None,
            output_tail: Some("reviewing auth middleware".into()),
            terminal_reason: None,
            fanout: Some(BackgroundLocalAgentFanoutProjection {
                group_id: "review-1".into(),
                group_title: "review fanout".into(),
                target_count: 3,
                slot_index: 1,
                slot_label: "review auth flow".into(),
            }),
        }];

        let yaml = serde_yaml_ng::to_string(&ws).unwrap();
        let parsed: WorkspaceMetadata = serde_yaml_ng::from_str(&yaml).unwrap();

        assert_eq!(
            parsed.background_local_agent_tasks,
            ws.background_local_agent_tasks
        );
    }

    #[test]
    fn context_trace_preview_labels_tool_surface_scope() {
        let trace = ContextTraceSignal {
            turn_id: "turn-7".into(),
            captured_at: None,
            tool_surface: Some(ContextTraceToolSurface {
                tools_available: 4,
                visible_tools: vec!["lsp".into()],
                surface_scope: "latest_round".into(),
                latency_ms: 9,
            }),
            memory: None,
            history: None,
            budget: None,
            timing: None,
        };

        assert!(trace.preview().contains("tools[latest_round]: lsp"));
    }

    #[test]
    fn workspace_fork_and_coordination_round_trip() {
        let mut ws = WorkspaceMetadata::with_context("child", "gpt-4", "/proj", Some("main"));
        ws.parent_session_id = Some("parent-uuid".into());
        ws.forked_at_turn = Some(7);
        ws.fork_note = Some("experiment".into());
        ws.correlation_id = Some("corr-abc".into());
        ws.agent_role = Some("planner".into());
        let yaml = serde_yaml_ng::to_string(&ws).unwrap();
        let parsed: WorkspaceMetadata = serde_yaml_ng::from_str(&yaml).unwrap();
        assert_eq!(parsed.parent_session_id.as_deref(), Some("parent-uuid"));
        assert_eq!(parsed.forked_at_turn, Some(7));
        assert_eq!(parsed.fork_note.as_deref(), Some("experiment"));
        assert_eq!(parsed.correlation_id.as_deref(), Some("corr-abc"));
        assert_eq!(parsed.agent_role.as_deref(), Some("planner"));
    }

    #[test]
    fn write_read_workspace_file() {
        let tmp = tempfile::tempdir().unwrap();
        let session_id = "test-ws-1";
        let dir = tmp.path().join(".astra").join("sessions").join(session_id);
        std::fs::create_dir_all(&dir).unwrap();

        let mut ws = WorkspaceMetadata::with_context(session_id, "claude", "/tmp", None);
        ws.record_turn(200, 100, 40, 8);

        // Write to the temp dir
        let path = dir.join("workspace.yaml");
        let yaml = serde_yaml_ng::to_string(&ws).unwrap();
        std::fs::write(&path, &yaml).unwrap();

        // Read back
        let content = std::fs::read_to_string(&path).unwrap();
        let parsed: WorkspaceMetadata = serde_yaml_ng::from_str(&content).unwrap();
        assert_eq!(parsed.session_id, session_id);
        assert_eq!(parsed.turn_count, 1);
        assert_eq!(parsed.total_tokens_in, 200);
        assert_eq!(parsed.total_cache_read_tokens, 40);
        assert_eq!(parsed.total_cache_creation_tokens, 8);
    }

    #[test]
    fn format_project_context_empty() {
        assert!(format_project_context(&[]).is_empty());
    }

    #[test]
    fn format_project_context_renders_summaries() {
        let summaries = vec![
            ProjectSessionSummary {
                session_id: "s1".into(),
                summary: Some("Fixed auth bug".into()),
                model: Some("gpt-4".into()),
                turn_count: 15,
                status: "completed".into(),
                updated_at: "2025-01-15T10:00:00Z".into(),
                git_branch: Some("main".into()),
            },
            ProjectSessionSummary {
                session_id: "s2".into(),
                summary: None,
                model: Some("claude".into()),
                turn_count: 3,
                status: "active".into(),
                updated_at: "2025-01-14T08:00:00Z".into(),
                git_branch: None,
            },
        ];
        let ctx = format_project_context(&summaries);
        assert!(ctx.contains("[Project context"));
        assert!(ctx.contains("Fixed auth bug"));
        assert!(ctx.contains("(no summary)"));
        assert!(ctx.contains("branch: main"));
        assert!(ctx.contains("15 turns"));
    }

    #[test]
    fn format_project_context_truncates_long_summary() {
        let long_summary = "x".repeat(300);
        let summaries = vec![ProjectSessionSummary {
            session_id: "s1".into(),
            summary: Some(long_summary),
            model: Some("gpt-4".into()),
            turn_count: 5,
            status: "completed".into(),
            updated_at: "2025-01-15T10:00:00Z".into(),
            git_branch: Some("main".into()),
        }];
        let ctx = format_project_context(&summaries);
        // Summary should be truncated to 200 chars
        assert!(
            ctx.len() < 400,
            "context should be bounded, got {} chars",
            ctx.len()
        );
        // But should still contain the core structure
        assert!(ctx.contains("[Project context"));
        assert!(ctx.contains("[completed]"));
    }

    #[test]
    fn format_project_context_handles_short_updated_at() {
        // Edge case: updated_at shorter than 10 chars
        let summaries = vec![ProjectSessionSummary {
            session_id: "s1".into(),
            summary: Some("Short summary".into()),
            model: Some("m".into()),
            turn_count: 1,
            status: "active".into(),
            updated_at: "2025".into(), // only 4 chars
            git_branch: None,
        }];
        let ctx = format_project_context(&summaries);
        assert!(ctx.contains("2025")); // should not panic on short string
        assert!(ctx.contains("branch: ?"));
    }

    #[test]
    #[serial_test::serial]
    fn list_sessions_by_git_root_skips_corrupt_workspace_without_hiding_valid_matches() {
        let temp = tempfile::tempdir().unwrap();
        let sessions_dir = temp.path().join("sessions");
        std::fs::create_dir_all(&sessions_dir).unwrap();
        let _guard = JournalDirGuard::new(&sessions_dir);

        let valid_sid = "git-root-valid";
        let corrupt_sid = "git-root-corrupt";
        std::fs::create_dir_all(
            crate::session_journal::journal_file_path(valid_sid)
                .parent()
                .unwrap(),
        )
        .unwrap();
        std::fs::write(crate::session_journal::journal_file_path(valid_sid), "").unwrap();
        std::fs::write(crate::session_journal::journal_file_path(corrupt_sid), "").unwrap();

        let mut valid = WorkspaceMetadata::new(valid_sid, "gpt-5");
        valid.git_root = Some("/repo".to_string());
        valid.summary = Some("keep me".to_string());
        write_workspace(&valid).unwrap();

        let mut corrupt = WorkspaceMetadata::new(corrupt_sid, "gpt-5");
        corrupt.git_root = Some("/repo".to_string());
        write_workspace(&corrupt).unwrap();
        let corrupt_path = workspace_file_path(corrupt_sid).unwrap();
        std::fs::write(&corrupt_path, ":\nnot-valid-yaml").unwrap();

        let summaries = list_sessions_by_git_root("/repo", None, 10);
        assert_eq!(summaries.len(), 1);
        assert_eq!(summaries[0].session_id, valid_sid);
        assert_eq!(summaries[0].summary.as_deref(), Some("keep me"));
    }

    #[test]
    fn finalize_workspace_on_end_with_compact_summary() {
        use crate::session_journal;

        let temp = tempfile::tempdir().unwrap();
        let sessions_dir = temp.path().join("sessions");
        std::fs::create_dir_all(&sessions_dir).unwrap();
        let _guard = JournalDirGuard::new(&sessions_dir);
        let sid = "test-finalize";
        // Create workspace
        let ws = WorkspaceMetadata::new(sid, "test-model");
        write_workspace(&ws).unwrap();

        // Write a compact event with summary
        let journal = session_journal::JournalWriter::new(sid).unwrap();
        let evt = session_journal::JournalEvent::compact_with_summary(
            Some(sid),
            5,
            3,
            1,
            Some("User implemented auth system"),
        );
        journal.append(&evt).unwrap();

        // Finalize
        let summary = finalize_workspace_on_end(sid).unwrap();
        assert_eq!(summary.as_deref(), Some("User implemented auth system"));

        // Verify workspace was updated
        let ws2 = read_workspace(sid).unwrap();
        assert_eq!(ws2.status, "completed");
        assert_eq!(ws2.summary.as_deref(), Some("User implemented auth system"));
    }

    #[test]
    fn finalize_workspace_on_end_no_compact_no_summary() {
        let temp = tempfile::tempdir().unwrap();
        let sessions_dir = temp.path().join("sessions");
        std::fs::create_dir_all(&sessions_dir).unwrap();
        let _guard = JournalDirGuard::new(&sessions_dir);
        let sid = "test-finalize-empty";
        // Create workspace with no journal events
        let ws = WorkspaceMetadata::new(sid, "test-model");
        write_workspace(&ws).unwrap();

        // Finalize: no compact events → no summary
        let summary = finalize_workspace_on_end(sid).unwrap();
        assert!(summary.is_none());

        // Verify workspace was marked completed but has no summary
        let ws2 = read_workspace(sid).unwrap();
        assert_eq!(ws2.status, "completed");
        assert!(ws2.summary.is_none());
    }

    #[test]
    fn finalize_workspace_on_end_reports_invalid_workspace_without_overwriting() {
        let temp = tempfile::tempdir().unwrap();
        let sessions_dir = temp.path().join("sessions");
        std::fs::create_dir_all(&sessions_dir).unwrap();
        let _guard = JournalDirGuard::new(&sessions_dir);
        let sid = "test-finalize-invalid";
        let ws = WorkspaceMetadata::new(sid, "test-model");
        write_workspace(&ws).unwrap();

        let workspace_path = workspace_file_path(sid).unwrap();
        std::fs::write(&workspace_path, ":\nnot-valid-yaml").unwrap();

        assert!(finalize_workspace_on_end(sid).is_err());
        assert_eq!(
            std::fs::read_to_string(&workspace_path).unwrap(),
            ":\nnot-valid-yaml"
        );
    }

    #[test]
    #[serial_test::serial]
    fn extract_last_compact_summary_surfaces_unreadable_journal() {
        let temp = tempfile::tempdir().unwrap();
        let sessions_dir = temp.path().join("sessions");
        std::fs::create_dir_all(&sessions_dir).unwrap();
        let _guard = JournalDirGuard::new(&sessions_dir);
        let sid = "workspace-summary-unreadable";
        let journal_path = crate::session_journal::journal_file_path(sid);
        std::fs::create_dir_all(&journal_path).unwrap();
        let expected = std::fs::read_to_string(&journal_path)
            .expect_err("directory journal path should not be readable")
            .kind();

        let error = extract_last_compact_summary(sid)
            .expect_err("directory journal path should surface an error");

        assert_eq!(error.kind(), expected);
    }

    #[test]
    fn workspace_tuned_config_round_trip() {
        let mut ws =
            WorkspaceMetadata::with_context("adapt-sess", "gpt-4", "/tmp", Some("feature-x"));
        ws.tuned_config_json = Some(r#"{"max_tokens":4096}"#.to_string());

        let yaml = serde_yaml_ng::to_string(&ws).unwrap();
        let parsed: WorkspaceMetadata = serde_yaml_ng::from_str(&yaml).unwrap();

        assert_eq!(
            parsed.tuned_config_json.as_deref(),
            Some(r#"{"max_tokens":4096}"#)
        );
    }

    #[test]
    fn workspace_tuned_config_defaults_on_missing_fields() {
        // A session without an explicit override uses the configured defaults.
        let yaml = "session_id: s\ncwd: /tmp\nmodel: m\ncreated_at: '2025-01-01T00:00:00Z'\nupdated_at: '2025-01-01T00:00:00Z'\nturn_count: 5\ntotal_tokens_in: 100\ntotal_tokens_out: 50\nstatus: active\nprojection_revision: 0\nconfig_mutation_revision: 0\n";
        let ws: WorkspaceMetadata = serde_yaml_ng::from_str(yaml).unwrap();
        assert_eq!(ws.tuned_config_json, None);
    }

    #[test]
    fn workspace_tuned_config_omitted_when_default() {
        let ws = WorkspaceMetadata::with_context("s", "m", "/tmp", None);
        let yaml = serde_yaml_ng::to_string(&ws).unwrap();
        assert!(
            !yaml.contains("tuned_config_json"),
            "should omit None fields"
        );
        assert!(
            !yaml.contains("health_avoidance_tools"),
            "tool health belongs in turn health surfaces, not workspace metadata"
        );
    }

    #[test]
    #[serial_test::serial]
    fn read_workspace_optional_distinguishes_missing_invalid_and_existing() {
        let temp = tempfile::tempdir().unwrap();
        let sessions_dir = temp.path().join("sessions");
        std::fs::create_dir_all(&sessions_dir).unwrap();
        let _guard = JournalDirGuard::new(&sessions_dir);
        let session_id = "workspace-optional-session";

        assert!(read_workspace_optional(session_id).unwrap().is_none());

        let mut ws = WorkspaceMetadata::new(session_id, "gpt-5");
        ws.cwd = "/repo".to_string();
        write_workspace(&ws).unwrap();
        assert_eq!(
            read_workspace_optional(session_id).unwrap().unwrap().cwd,
            "/repo"
        );

        std::fs::write(
            workspace_file_path(session_id).unwrap(),
            ":\nnot-valid-yaml",
        )
        .unwrap();
        let error = read_workspace_optional(session_id).unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
    }

    #[test]
    #[serial_test::serial]
    fn update_existing_workspace_does_not_create_a_missing_session_directory() {
        let temp = tempfile::tempdir().unwrap();
        let sessions_dir = temp.path().join("sessions");
        std::fs::create_dir_all(&sessions_dir).unwrap();
        let _guard = JournalDirGuard::new(&sessions_dir);
        let session_id = "workspace-update-existing-missing";
        let dir = workspace_dir_for(session_id);

        assert!(
            update_existing_workspace(session_id, |_| {})
                .unwrap()
                .is_none()
        );
        assert!(!dir.exists());
    }

    #[test]
    #[serial_test::serial]
    fn workspace_writers_advance_owner_revision_without_rewriting_rejections() {
        let temp = tempfile::tempdir().unwrap();
        let sessions_dir = temp.path().join("sessions");
        std::fs::create_dir_all(&sessions_dir).unwrap();
        let _guard = JournalDirGuard::new(&sessions_dir);
        let session_id = "workspace-config-rejected";
        write_workspace(&WorkspaceMetadata::new(session_id, "gpt-5")).unwrap();
        assert_eq!(read_workspace(session_id).unwrap().projection_revision, 1);
        let applied = update_existing_workspace_config(
            session_id,
            |workspace| {
                workspace.tuned_config_json = Some("owned".to_string());
                Ok::<_, std::io::Error>(std::ops::ControlFlow::<(), _>::Continue(()))
            },
            |_, _, _| Ok(()),
        )
        .unwrap();
        let WorkspaceConfigMutationOutcome::Applied {
            revision,
            workspace: committed,
            postcommit,
            ..
        } = applied
        else {
            panic!("config mutation must apply")
        };
        assert_eq!(revision, 1);
        assert_eq!(
            postcommit,
            WorkspaceConfigPostCommitReceipt {
                recorded: true,
                warning: None,
            }
        );
        assert_eq!(committed.projection_revision, 2);
        assert_eq!(
            serde_json::to_value(&*committed).unwrap(),
            serde_json::to_value(read_workspace(session_id).unwrap()).unwrap()
        );
        let path = workspace_file_path(session_id).unwrap();
        let before = std::fs::read(&path).unwrap();

        let outcome: WorkspaceConfigMutationOutcome<(), &str> = update_existing_workspace_config(
            session_id,
            |workspace| {
                workspace.tuned_config_json = Some("must-not-persist".to_string());
                Ok(std::ops::ControlFlow::Break("stale revision"))
            },
            |_, _, _| panic!("rejected mutation must not run postcommit"),
        )
        .unwrap();

        assert!(matches!(
            outcome,
            WorkspaceConfigMutationOutcome::Rejected("stale revision")
        ));
        assert_eq!(std::fs::read(path).unwrap(), before);

        let mut stale_whole_snapshot = WorkspaceMetadata::new(session_id, "gpt-5");
        stale_whole_snapshot.status = "completed".to_string();
        write_workspace(&stale_whole_snapshot).unwrap();
        assert_eq!(read_workspace(session_id).unwrap().projection_revision, 3);
        let committed = update_existing_workspace(session_id, |workspace| {
            workspace.tuned_config_json = Some("generic-writer-must-not-own-config".to_string());
            workspace.config_mutation_revision = 0;
        })
        .unwrap()
        .unwrap();
        assert_eq!(committed.projection_revision, 4);
        assert_eq!(
            serde_json::to_value(&committed).unwrap(),
            serde_json::to_value(read_workspace(session_id).unwrap()).unwrap()
        );
        update_workspace(
            session_id,
            || panic!("workspace exists"),
            |workspace| workspace.summary = Some("updated".into()),
        )
        .unwrap();
        let workspace = read_workspace(session_id).unwrap();
        assert_eq!(workspace.projection_revision, 5);
        assert_eq!(workspace.status, "completed");
        assert_eq!(workspace.tuned_config_json.as_deref(), Some("owned"));
        assert_eq!(workspace.config_mutation_revision, 1);
    }

    #[test]
    #[serial_test::serial(process_journal_dir_guard)]
    fn stale_snapshot_preserves_concurrently_renamed_session_name() {
        let temp = tempfile::tempdir().unwrap();
        let sessions_dir = temp.path().join("sessions");
        std::fs::create_dir_all(&sessions_dir).unwrap();
        let _guard = ProcessJournalDirGuard::new(&sessions_dir);
        let session_id = "workspace-stale-session-name";
        let mut initial = WorkspaceMetadata::new(session_id, "gpt-5");
        initial.session_name = Some("before".into());
        write_workspace(&initial).unwrap();

        // Window A reads the old snapshot before window B commits a rename.
        let mut stale_snapshot = read_workspace(session_id).unwrap();
        update_existing_workspace(session_id, |workspace| {
            workspace.session_name = Some("after".into());
        })
        .unwrap()
        .unwrap();
        assert_eq!(
            read_workspace(session_id).unwrap().session_name.as_deref(),
            Some("after")
        );

        // Window A subsequently writes its stale snapshot for an unrelated
        // field. The committed rename must survive that write.
        stale_snapshot.turn_count = 7;
        write_workspace(&stale_snapshot).unwrap();

        let current = read_workspace(session_id).unwrap();
        assert_eq!(current.session_name.as_deref(), Some("after"));
        assert_eq!(current.turn_count, 7);
    }

    #[test]
    #[serial_test::serial(process_journal_dir_guard)]
    fn config_postcommit_callbacks_follow_durable_revision_order() {
        let temp = tempfile::tempdir().unwrap();
        let sessions_dir = temp.path().join("sessions");
        std::fs::create_dir_all(&sessions_dir).unwrap();
        let _guard = ProcessJournalDirGuard::new(&sessions_dir);
        let session_id = "workspace-config-postcommit-order";
        write_workspace(&WorkspaceMetadata::new(session_id, "gpt-5")).unwrap();

        let revisions = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let (first_entered_tx, first_entered_rx) = std::sync::mpsc::sync_channel(0);
        let (release_first_tx, release_first_rx) = std::sync::mpsc::sync_channel(0);
        let first_revisions = revisions.clone();
        let first = std::thread::spawn(move || {
            update_existing_workspace_config(
                session_id,
                |workspace| {
                    workspace.tuned_config_json = Some("first".to_string());
                    Ok::<_, std::io::Error>(std::ops::ControlFlow::<(), _>::Continue(()))
                },
                move |_, revision, _| {
                    first_revisions.lock().unwrap().push(revision);
                    first_entered_tx.send(()).unwrap();
                    release_first_rx.recv().unwrap();
                    Ok(())
                },
            )
            .unwrap()
        });
        first_entered_rx.recv().unwrap();

        let second_start = std::sync::Arc::new(std::sync::Barrier::new(2));
        let second_start_in_thread = second_start.clone();
        let (second_attempted_tx, second_attempted_rx) = std::sync::mpsc::channel();
        let (second_mutation_tx, second_mutation_rx) = std::sync::mpsc::channel();
        let second_revisions = revisions.clone();
        let second = std::thread::spawn(move || {
            second_start_in_thread.wait();
            second_attempted_tx.send(()).unwrap();
            update_existing_workspace_config(
                session_id,
                |workspace| {
                    second_mutation_tx.send(()).unwrap();
                    workspace.tuned_config_json = Some("second".to_string());
                    Ok::<_, std::io::Error>(std::ops::ControlFlow::<(), _>::Continue(()))
                },
                move |_, revision, _| {
                    second_revisions.lock().unwrap().push(revision);
                    Ok(())
                },
            )
            .unwrap()
        });
        second_start.wait();
        second_attempted_rx.recv().unwrap();
        let entered_before_release = second_mutation_rx
            .recv_timeout(std::time::Duration::from_millis(100))
            .is_ok();
        release_first_tx.send(()).unwrap();

        let first = first.join().unwrap();
        let second = second.join().unwrap();
        assert!(
            !entered_before_release,
            "second writer entered its mutation while the first postcommit was pending"
        );
        assert!(matches!(
            first,
            WorkspaceConfigMutationOutcome::Applied { revision: 1, .. }
        ));
        assert!(matches!(
            second,
            WorkspaceConfigMutationOutcome::Applied { revision: 2, .. }
        ));
        assert_eq!(*revisions.lock().unwrap(), vec![1, 2]);
    }

    #[test]
    #[serial_test::serial]
    fn config_postcommit_panic_is_an_applied_warning_and_releases_owner_lock() {
        let temp = tempfile::tempdir().unwrap();
        let sessions_dir = temp.path().join("sessions");
        std::fs::create_dir_all(&sessions_dir).unwrap();
        let _guard = JournalDirGuard::new(&sessions_dir);
        let session_id = "workspace-config-postcommit-panic";
        write_workspace(&WorkspaceMetadata::new(session_id, "gpt-5")).unwrap();

        let outcome = update_existing_workspace_config(
            session_id,
            |workspace| {
                workspace.tuned_config_json = Some("committed".to_string());
                Ok::<_, std::io::Error>(std::ops::ControlFlow::<(), _>::Continue(()))
            },
            |_, _, _| panic!("injected postcommit panic"),
        )
        .unwrap();
        let WorkspaceConfigMutationOutcome::Applied {
            revision,
            postcommit,
            ..
        } = outcome
        else {
            panic!("durable commit must remain applied")
        };
        assert_eq!(revision, 1);
        assert!(!postcommit.recorded);
        assert!(postcommit.warning.is_some());

        let next = update_existing_workspace_config(
            session_id,
            |workspace| {
                workspace.tuned_config_json = Some("next".to_string());
                Ok::<_, std::io::Error>(std::ops::ControlFlow::<(), _>::Continue(()))
            },
            |_, _, _| Ok(()),
        )
        .unwrap();
        assert!(matches!(
            next,
            WorkspaceConfigMutationOutcome::Applied {
                revision: 2,
                postcommit: WorkspaceConfigPostCommitReceipt { recorded: true, .. },
                ..
            }
        ));
    }

    #[test]
    #[serial_test::serial]
    fn config_restore_owner_rejects_stale_and_aba_revisions() {
        let temp = tempfile::tempdir().unwrap();
        let sessions_dir = temp.path().join("sessions");
        std::fs::create_dir_all(&sessions_dir).unwrap();
        let _guard = JournalDirGuard::new(&sessions_dir);
        let session_id = "workspace-config-restore-owner";
        write_workspace(&WorkspaceMetadata::new(session_id, "gpt-5")).unwrap();
        let baseline = astra_config::RuntimeConfig::load().memory.retrieval_top_k;
        let changed = (1..=20).find(|value| *value != baseline).unwrap();

        let applied = restore_workspace_config_override(
            session_id,
            "memory.retrieval_top_k",
            serde_json::json!(changed),
            0,
            |_, _, _| Ok(()),
        )
        .unwrap();
        assert!(matches!(
            applied,
            WorkspaceConfigRestoreOutcome::Applied { revision: 1, .. }
        ));
        let same_value = restore_workspace_config_override(
            session_id,
            "memory.retrieval_top_k",
            serde_json::json!(changed),
            1,
            |_, _, _| Ok(()),
        )
        .unwrap();
        assert!(matches!(
            same_value,
            WorkspaceConfigRestoreOutcome::Applied { revision: 2, .. }
        ));
        let rejected = restore_workspace_config_override(
            session_id,
            "memory.retrieval_top_k",
            serde_json::json!(baseline),
            0,
            |_, _, _| panic!("rejected restore must not run postcommit"),
        )
        .unwrap();
        assert!(matches!(
            rejected,
            WorkspaceConfigRestoreOutcome::Rejected {
                current_revision: 2,
                ..
            }
        ));
        let workspace = read_workspace(session_id).unwrap();
        assert_eq!(workspace.config_mutation_revision, 2);
        assert_eq!(
            effective_workspace_config(&workspace)
                .unwrap()
                .memory
                .retrieval_top_k,
            changed
        );
    }

    #[test]
    #[serial_test::serial]
    fn post_rename_sync_failure_returns_unknown_with_lock_scoped_readback() {
        let temp = tempfile::tempdir().unwrap();
        let sessions_dir = temp.path().join("sessions");
        std::fs::create_dir_all(&sessions_dir).unwrap();
        let _guard = JournalDirGuard::new(&sessions_dir);
        let session_id = "workspace-config-sync-unknown";
        write_workspace(&WorkspaceMetadata::new(session_id, "gpt-5")).unwrap();
        inject_workspace_commit_parent_sync_failure_once();
        let postcommit_called = std::cell::Cell::new(false);

        let outcome = update_existing_workspace_config(
            session_id,
            |workspace| {
                workspace.tuned_config_json = Some("candidate".to_string());
                Ok::<_, std::io::Error>(std::ops::ControlFlow::<(), _>::Continue("candidate"))
            },
            |_, _, _| {
                postcommit_called.set(true);
                Ok(())
            },
        )
        .unwrap();

        let WorkspaceConfigMutationOutcome::OutcomeUnknown {
            value,
            revision,
            observed,
            reason,
        } = outcome
        else {
            panic!("post-rename sync failure must remain outcome-unknown");
        };
        assert_eq!(value, "candidate");
        assert_eq!(revision, 1);
        let observed = observed.expect("renamed candidate must be readable under the same lock");
        assert_eq!(observed.config_mutation_revision, 1);
        assert_eq!(observed.tuned_config_json.as_deref(), Some("candidate"));
        assert!(reason.contains("injected workspace commit directory sync failure"));
        assert!(!postcommit_called.get());
    }

    #[test]
    #[serial_test::serial]
    fn workspace_identity_is_validated_and_healthy_files_are_never_backed_up() {
        let temp = tempfile::tempdir().unwrap();
        let sessions_dir = temp.path().join("sessions");
        std::fs::create_dir_all(&sessions_dir).unwrap();
        let _guard = JournalDirGuard::new(&sessions_dir);
        let session_id = "workspace-identity-owner";
        let valid = WorkspaceMetadata::with_context(session_id, "gpt-5", "/repo", None);
        write_workspace(&valid).unwrap();
        assert!(backup_invalid_workspace_file(session_id).unwrap().is_none());
        assert_eq!(read_workspace(session_id).unwrap().session_id, session_id);

        let misplaced =
            WorkspaceMetadata::with_context("different-session", "gpt-5", "/repo", None);
        std::fs::write(
            workspace_file_path(session_id).unwrap(),
            serde_yaml_ng::to_string(&misplaced).unwrap(),
        )
        .unwrap();
        let error = read_workspace(session_id).unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
        assert!(error.to_string().contains("session_id mismatch"));
        assert!(backup_invalid_workspace_file(session_id).unwrap().is_some());
    }

    #[test]
    #[serial_test::serial]
    fn backup_invalid_workspace_file_preserves_corrupt_bytes() {
        let temp = tempfile::tempdir().unwrap();
        let sessions_dir = temp.path().join("sessions");
        std::fs::create_dir_all(&sessions_dir).unwrap();
        let _guard = JournalDirGuard::new(&sessions_dir);
        let session_id = "workspace-backup-session";

        let path = workspace_file_path(session_id).unwrap();
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let corrupt_bytes = b":\nnot-valid-yaml".to_vec();
        std::fs::write(&path, &corrupt_bytes).unwrap();

        let backup = backup_invalid_workspace_file(session_id)
            .unwrap()
            .expect("existing corrupt workspace should be moved aside");

        assert!(!path.exists(), "original workspace path should be vacated");
        assert_eq!(std::fs::read(&backup).unwrap(), corrupt_bytes);
        assert!(
            backup
                .file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.starts_with("workspace.yaml.corrupt-"))
        );
    }

    #[test]
    #[serial_test::serial(process_journal_dir_guard)]
    fn concurrent_workspace_field_updates_are_serialized_without_lost_fields() {
        let temp = tempfile::tempdir().unwrap();
        let sessions_dir = temp.path().join("sessions");
        std::fs::create_dir_all(&sessions_dir).unwrap();
        let _guard = ProcessJournalDirGuard::new(&sessions_dir);
        let session_id = "workspace-concurrent-field-updates";
        write_workspace(&WorkspaceMetadata::with_context(
            session_id, "gpt-5", "/repo", None,
        ))
        .unwrap();

        let (first_entered_tx, first_entered_rx) = std::sync::mpsc::channel();
        let (release_first_tx, release_first_rx) = std::sync::mpsc::channel();
        let first_session_id = session_id.to_string();
        let first = std::thread::spawn(move || {
            update_workspace(
                &first_session_id,
                || panic!("workspace should already exist"),
                |workspace| {
                    workspace.background_shell_tasks = vec![BackgroundShellTaskProjection {
                        terminal_facts: None,
                        id: "shell-1".into(),
                        status: "running".into(),
                        title: "make check".into(),
                        started_at_ms: 1,
                        ended_at_ms: None,
                        stdout_path: "/tmp/shell-1.stdout".into(),
                        stderr_path: "/tmp/shell-1.stderr".into(),
                        exit_code: None,
                        terminal_reason: None,
                    }];
                    first_entered_tx.send(()).unwrap();
                    release_first_rx.recv().unwrap();
                },
            )
            .unwrap();
        });
        first_entered_rx.recv().unwrap();

        let (second_started_tx, second_started_rx) = std::sync::mpsc::channel();
        let (second_entered_tx, second_entered_rx) = std::sync::mpsc::channel();
        let second_session_id = session_id.to_string();
        let second = std::thread::spawn(move || {
            second_started_tx.send(()).unwrap();
            update_workspace(
                &second_session_id,
                || panic!("workspace should already exist"),
                |workspace| {
                    second_entered_tx.send(()).unwrap();
                    workspace.background_local_agent_tasks =
                        vec![BackgroundLocalAgentTaskProjection {
                            id: "agent-1".into(),
                            run_id: "run-1".into(),
                            parent_run_id: "parent-1".into(),
                            status: "working".into(),
                            title: "review persistence".into(),
                            started_at_ms: 2,
                            ended_at_ms: None,
                            output_tail: None,
                            terminal_reason: None,
                            fanout: None,
                        }];
                },
            )
            .unwrap();
        });
        second_started_rx.recv().unwrap();
        assert!(
            matches!(
                second_entered_rx.recv_timeout(std::time::Duration::from_millis(100)),
                Err(std::sync::mpsc::RecvTimeoutError::Timeout)
            ),
            "a second field update entered while the first still held the workspace lock"
        );

        release_first_tx.send(()).unwrap();
        first.join().unwrap();
        second.join().unwrap();

        let workspace = read_workspace(session_id).unwrap();
        assert_eq!(workspace.background_shell_tasks.len(), 1);
        assert_eq!(workspace.background_local_agent_tasks.len(), 1);
    }

    #[test]
    fn write_workspace_rejects_invalid_session_id() {
        let ws = WorkspaceMetadata::with_context("../bad", "gpt-5", "/repo", Some("main"));
        let error = write_workspace(&ws).unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
    }
}
