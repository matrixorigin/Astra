//! REPL state management.
//!
//! This module defines `SessionState`, the central struct that holds all session state
//! for the CLI REPL. It also includes helper types like `ExplainMode`.

use crate::cli::cli_config::cli_context::CliContext;
use crate::cli::permission_manager::PermissionManager;
use crate::mcp_client;
use astra_config::runtime_config::ExplainReportFormat;
use astra_runtime::plan as runtime_plan;
use astra_runtime::prompts;
use astra_services::session_journal;
use astra_turn_core::conversation_log::manager::CslManager;

/// Verbosity level for explain mode.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum ExplainMode {
    Off,
    On,
    Verbose,
}

impl std::fmt::Display for ExplainMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ExplainMode::Off => write!(f, "off"),
            ExplainMode::On => write!(f, "on"),
            ExplainMode::Verbose => write!(f, "verbose"),
        }
    }
}

impl ExplainMode {
    /// The slash command is an explicit setting, rather than a cycling
    /// toggle.  A bare command is the shortest spelling for the useful
    /// concise mode; repeating it is therefore idempotent and safe when an
    /// input is retried after a reconnect or session handoff.
    pub(crate) const SLASH_USAGE: &'static str =
        "Usage: /explain [on|verbose|off] [--format html|markdown|text]";

    /// Parse the user-facing `/explain` argument contract shared by the TUI
    /// and line-mode command paths.  This deliberately does not accept the
    /// `true`/`false` aliases used by the process CLI flag: slash commands are
    /// documented with the three explain modes and should fail clearly on a
    /// typo without changing the current state.
    pub(crate) fn parse_slash_arg(arg: &str) -> Result<Self, String> {
        match arg.trim().to_ascii_lowercase().as_str() {
            "" | "on" => Ok(Self::On),
            "verbose" => Ok(Self::Verbose),
            "off" => Ok(Self::Off),
            other => Err(format!(
                "Invalid explain mode `{other}`. {}",
                Self::SLASH_USAGE
            )),
        }
    }

    /// Parse the clap `--explain [mode]` value.  Boolean aliases remain
    /// accepted here because they are already part of the non-interactive
    /// CLI contract; both parsers still produce the same canonical enum.
    pub(crate) fn parse_cli_arg(value: &str) -> Result<Self, String> {
        match value.trim().to_ascii_lowercase().as_str() {
            "on" | "true" => Ok(Self::On),
            "off" | "false" => Ok(Self::Off),
            "verbose" => Ok(Self::Verbose),
            other => Err(format!(
                "invalid explain mode `{other}` (expected on, off, or verbose)"
            )),
        }
    }

    /// Parse the full `/explain` command. Mode and artifact format are
    /// independent controls: a format-only command leaves the current mode
    /// unchanged, while a bare command remains the concise `on` shorthand.
    pub(crate) fn parse_slash_command(arg: &str) -> Result<ExplainSlashCommand, String> {
        let tokens = arg.split_whitespace().collect::<Vec<_>>();
        if tokens.is_empty() {
            return Ok(ExplainSlashCommand {
                mode: Some(Self::On),
                report_format: None,
            });
        }

        let mut mode = None;
        let mut report_format = None;
        let mut index = 0;
        while index < tokens.len() {
            let token = tokens[index].to_ascii_lowercase();
            if let Some(value) = token.strip_prefix("--format=") {
                if value.is_empty() {
                    return Err(format!("Missing report format. {}", Self::SLASH_USAGE));
                }
                if report_format.is_some() {
                    return Err(format!(
                        "Report format was provided more than once. {}",
                        Self::SLASH_USAGE
                    ));
                }
                report_format = Some(ExplainReportFormat::parse(value).map_err(|_| {
                    format!("Invalid report format `{value}`. {}", Self::SLASH_USAGE)
                })?);
                index += 1;
                continue;
            }
            if token == "--format" || token == "format" {
                let Some(value) = tokens.get(index + 1) else {
                    return Err(format!("Missing report format. {}", Self::SLASH_USAGE));
                };
                if report_format.is_some() {
                    return Err(format!(
                        "Report format was provided more than once. {}",
                        Self::SLASH_USAGE
                    ));
                }
                report_format = Some(ExplainReportFormat::parse(value).map_err(|_| {
                    format!("Invalid report format `{value}`. {}", Self::SLASH_USAGE)
                })?);
                index += 2;
                continue;
            }
            if matches!(
                token.as_str(),
                "html" | "markdown" | "md" | "text" | "txt" | "plain"
            ) {
                if report_format.is_some() {
                    return Err(format!(
                        "Report format was provided more than once. {}",
                        Self::SLASH_USAGE
                    ));
                }
                report_format = Some(ExplainReportFormat::parse(&token).map_err(|_| {
                    format!("Invalid report format `{token}`. {}", Self::SLASH_USAGE)
                })?);
                index += 1;
                continue;
            }
            let parsed_mode = match token.as_str() {
                "on" => Self::On,
                "verbose" => Self::Verbose,
                "off" => Self::Off,
                _ => {
                    return Err(format!(
                        "Invalid explain argument `{token}`. {}",
                        Self::SLASH_USAGE
                    ));
                }
            };
            if mode.replace(parsed_mode).is_some() {
                return Err(format!(
                    "Explain mode was provided more than once. {}",
                    Self::SLASH_USAGE
                ));
            }
            index += 1;
        }

        Ok(ExplainSlashCommand {
            mode,
            report_format,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ExplainSlashCommand {
    pub(crate) mode: Option<ExplainMode>,
    pub(crate) report_format: Option<ExplainReportFormat>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) struct ContinuationAnchor {
    pub text: String,
    pub recent_user_input: Option<String>,
    pub objective_context: Vec<String>,
    pub assistant_direction: Option<String>,
}

impl ContinuationAnchor {
    pub(crate) fn from_parts(
        text: impl Into<String>,
        recent_user_input: Option<String>,
        objective_context: Vec<String>,
        assistant_direction: Option<String>,
    ) -> Self {
        Self {
            text: text.into(),
            recent_user_input,
            objective_context,
            assistant_direction,
        }
    }

    #[cfg(test)]
    pub(crate) fn rendered_for_test(text: impl Into<String>) -> Self {
        Self {
            text: text.into(),
            ..Self::default()
        }
    }
}

impl std::ops::Deref for ContinuationAnchor {
    type Target = str;

    fn deref(&self) -> &Self::Target {
        &self.text
    }
}

impl AsRef<str> for ContinuationAnchor {
    fn as_ref(&self) -> &str {
        &self.text
    }
}

impl std::fmt::Display for ContinuationAnchor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.text)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum SessionModelChoice {
    Requested(String),
    Selected(super::session_runtime::ServerModelSelection),
}

impl From<&str> for SessionModelChoice {
    fn from(name: &str) -> Self {
        Self::Requested(name.to_string())
    }
}

impl From<String> for SessionModelChoice {
    fn from(name: String) -> Self {
        Self::Requested(name)
    }
}

impl std::ops::Deref for SessionModelChoice {
    type Target = str;
    fn deref(&self) -> &str {
        match self {
            Self::Requested(name) => name,
            Self::Selected(selection) => &selection.name,
        }
    }
}

impl SessionModelChoice {
    pub(crate) fn offering_id(&self) -> Option<&str> {
        match self {
            Self::Selected(selection) => Some(&selection.offering_id),
            Self::Requested(_) => None,
        }
    }
    pub(crate) fn pricing(&self) -> Option<&astra_services::models::PricingData> {
        match self {
            Self::Selected(selection) => selection.pricing.as_ref(),
            Self::Requested(_) => None,
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct LocalContextAssemblyTrace {
    /// Producer-assigned local journal turn, independent of the display ID.
    pub local_turn: u32,
    pub trace: astra_turn_core::context_assembly_trace::ContextAssemblyTrace,
}

// NOTE: SessionState is per-session and NOT shared across sessions. In future
// server/multi-session mode, ensure each session gets its own SessionState
// instance to prevent cross-session data leakage (permissions, history, tokens).
#[derive(Clone, Debug)]
pub(crate) struct ImageSubmission {
    pub(crate) submission_id: String,
    pub(crate) parts: Vec<serde_json::Value>,
}

pub(crate) struct SessionState {
    pub session_id: Option<String>,
    /// Project-scoped recoverable session detected at startup.
    /// Becomes a true resume only through the explicit `/resume` control path.
    pub pending_recovery: Option<String>,
    pub run_id: Option<String>,
    /// Display name for this session (set via --name flag).
    pub session_name: Option<String>,
    /// Session-owned caller intent (including model policy/profile selection),
    /// independent of `model`, which may be populated by default resolution.
    pub cli_context: CliContext,
    pub model: Option<SessionModelChoice>,
    pub(crate) preference_writer: Option<crate::tui::file_writer::TuiFileWriter>,
    pub(crate) model_preference_warning: Option<String>,
    pub(crate) model_preferences: Option<super::model_preferences::InteractiveModelPreferences>,
    pub turn: u32,
    pub last_response: Option<String>,
    /// Session-scoped file edit journal — shared with ToolExecutors for undo.
    pub file_journal:
        std::sync::Arc<std::sync::Mutex<astra_turn_core::file_edit_journal::FileEditJournal>>,
    /// Session-scoped file-state cache — shared with ToolExecutors so
    /// read-before-write tracking persists across turns.
    pub file_state: crate::edge_tools::SharedFileState,
    /// Session-scoped MatrixOne snapshot journal — shared with ToolExecutors for
    /// bounded database rollback support across turns.
    pub database_snapshot_journal:
        std::sync::Arc<std::sync::Mutex<crate::edge_tools::DatabaseSnapshotRollbackJournal>>,

    /// Shared session workspace selection and transition guard.
    pub worktree_owner: std::sync::Arc<std::sync::Mutex<crate::edge_tools::WorktreeSessionOwner>>,
    /// Session-scoped session-state rollback journal — shared with ToolExecutors for
    /// bounded self-mod/task rollback across turns.
    pub session_state_journal:
        std::sync::Arc<std::sync::Mutex<crate::edge_tools::SessionStateRollbackJournal>>,
    /// Sticky task/thread summary used to anchor ultra-short follow-ups like
    /// "继续" even after history compaction prunes earlier turns.
    pub continuation_anchor: Option<ContinuationAnchor>,
    /// One-shot diagnostics context injected by `/ask`. Prepended to the next
    /// user message so the LLM sees runtime state alongside the question.
    /// Consumed (cleared) after one turn.
    pub diagnostics_context: Option<String>,
    /// Message queued by a slash command (e.g. `/ask`) for immediate send
    /// on the next REPL iteration. Consumed once after dispatch.
    pub queued_message: Option<String>,
    /// Suggested next prompt shown after a completed turn when the next action is obvious.
    pub pending_followup_suggestion: Option<crate::cli::followup_suggestion::FollowupSuggestion>,
    pub explain: ExplainMode,
    /// Local edit versions fence delayed cloud reads, including ABA edits.
    pub(crate) local_preference_revisions: std::collections::BTreeMap<&'static str, u64>,
    pub verbose_mode: bool,
    /// User preference: send desktop notifications when turns complete.
    /// Synced via `pref_keys::NOTIFICATIONS_ENABLED`.
    pub notifications_enabled: bool,
    /// User preference: notification delivery method.
    /// Synced via `pref_keys::NOTIFICATION_METHOD`.
    pub notification_method: crate::cli::notifications::NotificationMethod,
    /// User preference: minimum elapsed seconds before a notification fires.
    /// Synced via `pref_keys::NOTIFICATION_THRESHOLD_SECS`.
    pub notification_threshold_secs: u64,
    /// Full-fidelity canonical prompt history for the attached session.
    ///
    /// This is installed only from a validated recovery source or after the
    /// primary journal turn has committed. `history` below remains a derived
    /// display projection and must never be promoted into this field.
    pub active_conversation: Option<astra_turn_core::active_conversation::ActiveConversation>,
    /// Monotonic identity of the live session attachment. Deferred work must
    /// carry and match this epoch before it can update mutable session state.
    pub session_attachment_epoch: u64,
    /// Validated Server restore provenance, bound to this owner/session attachment.
    /// Its cursor is never advanced or used as a local journal clock.
    pub(crate) server_resume_attachment: Option<(astra_turn_types::SessionCursorV1, u64)>,
    pub history: Vec<(String, String)>, // (user_msg, assistant_msg)
    pub total_prompt_tokens: u64,
    pub total_completion_tokens: u64,
    pub total_cache_read_tokens: u64,
    pub total_cache_creation_tokens: u64,
    /// Complete attributed estimate, or unknown. Current-rate scenarios are separate.
    pub total_session_cost: Option<f64>,
    /// Runtime configuration loaded from config files + env vars (M3).
    pub runtime_config: astra_config::runtime_config::RuntimeConfig,
    /// Explicit `/explain --format …` choice for this running CLI session.
    ///
    /// Keep this separate from `runtime_config`: a read-only `/config` action
    /// may reload the file-backed snapshot, but must not erase a deliberate
    /// session choice. The override is applied to the in-memory snapshot only
    /// and is never written to a config file.
    pub explain_report_format_override: Option<ExplainReportFormat>,
    /// Content-addressed id of `runtime_config`. Set by
    /// `RuntimeConfig::load_with_version` at startup and whenever
    /// `/config` saves an edit. Threaded into HeavyCheckpoint writes
    /// and ConfigChange journal events so post-hoc audit can answer
    /// "what config did this session/turn run under".
    ///
    /// The id may be computed without storing a configuration blob.
    /// `None` means the session configuration has not yet been versioned.
    pub config_version_id: Option<String>,
    pub context_budget: prompts::ContextBudget,
    pub journal: Option<session_journal::JournalWriter>,
    /// Most recent non-empty tool usage context — fed into tool-surface
    /// continuity for short follow-up turns.
    pub recent_tools: Vec<String>,
    /// Schema-addressed evidence for stable deferred carrier calls. Tool names
    /// remain UI continuity only; this field is the recoverable proof.
    pub deferred_tool_activations: Vec<astra_turn_types::DeferredToolActivation>,
    /// Session-persistent permission manager — "always"/"skip" survives across turns.
    pub perm_manager: PermissionManager,
    /// User ID for event ingestion attribution.
    pub ingestion_user_id: Option<String>,
    /// Cross-session tool health data for error budget persistence.
    pub tool_health_entries: Vec<astra_turn_core::tool_health_persistence::ToolHealthEntry>,
    /// Last successfully synced tool health snapshot, used to compute deltas.
    pub synced_tool_health_entries: Vec<astra_turn_core::tool_health_persistence::ToolHealthEntry>,
    /// Local mirror of the cloud `plans` row when plan mode was
    /// entered through the cloud workflow (`/plan "goal"` or the
    /// `enter_plan_mode` tool against an authenticated cloud
    /// session). `None` for the Shift+Tab / offline path — those
    /// runs hold no plan goal text and rely entirely on
    /// `perm_manager.mode() == Plan`.
    ///
    /// Step 4 invariant I6: this field is **not** the source of
    /// truth for "am I in plan mode". Use `state.plan_mode_active()`
    /// (which reads `perm_manager`) for that. The mirror only
    /// supplies the goal/plan-text consumers need (status line,
    /// `execution_state_summary`, plan-monitor UI).
    pub cloud_plan_mirror: Option<runtime_plan::PlanModeState>,
    /// Last remote mirror-sync failure for the active cloud plan.
    /// When set, the mirror in `cloud_plan_mirror` may be stale and
    /// callers that want fresh data should re-sync before reading.
    pub plan_mode_sync_error: Option<String>,
    /// Whether the last chat turn was interrupted by Ctrl+C (used by plan auto-execution).
    pub last_turn_interrupted: bool,
    /// Last turn's journal event — for /turn command display.
    pub last_turn_event: Option<session_journal::JournalEvent>,
    /// Last failure while durably persisting session state after a turn.
    /// When set, local resume/fork may restore stale data until a later
    /// successful commit or recovery sync clears it.
    pub session_persistence_error: Option<String>,
    /// Independent pending failures writing the current local projections.
    pub(crate) background_persistence_errors:
        std::collections::BTreeMap<(&'static str, std::path::PathBuf), String>,
    /// Full context-assembly trace from the last successfully committed turn.
    pub latest_context_assembly_trace: Option<LocalContextAssemblyTrace>,
    /// Serialized context-pipeline state restored from the latest heavy checkpoint.
    pub runtime_pipeline_state: Option<serde_json::Value>,
    /// Serialized compaction effectiveness tracker restored from the latest heavy checkpoint.
    pub runtime_compaction_state: Option<serde_json::Value>,
    /// Consecutive context-window failures restored from the latest heavy checkpoint.
    pub runtime_consecutive_context_window_errors: u32,
    /// Sticky workspace-observation safety state restored from a heavy
    /// checkpoint.  This is not execution authority; it only keeps later
    /// turns conservative until the session/workspace binding changes.
    pub workspace_observation_quarantine:
        Option<astra_pipeline::step_protocol::WorkspaceObservationQuarantineV1>,
    /// Tool replay guard rebuilt from step events on resume.
    /// Unified skill registry (single source of truth for all skill resolution).
    pub unified_skill_registry: std::sync::Arc<astra_runtime::skills::UnifiedSkillRegistry>,
    pub mcp_manager: std::sync::Arc<tokio::sync::RwLock<mcp_client::McpClientManager>>,
    /// Project-level instructions loaded from `.astra/instructions.md`.
    /// Injected into every turn's effective message as `<project_instructions>`.
    pub project_instructions: Option<String>,
    /// Session-local recovery and observation projection for child runs.
    pub agent_spawner: Option<std::sync::Arc<astra_runtime::orchestration::DynamicAgentSpawner>>,
    /// Session-scoped typed authority for every asynchronous work kind. Model
    /// boundaries consume this registry instead of querying UI projections or
    /// one producer-specific cache.
    pub active_work_registry: std::sync::Arc<astra_core::work_unit::ActiveWorkRegistry>,

    // ── Drift tracking ──
    /// Resume guidance message from a previously interrupted checkpoint.
    /// One-shot: consumed and cleared after the first turn that uses it.
    pub resume_guidance: Option<String>,
    /// Tool names blocked on the next resumed/continued turn so the model
    /// cannot immediately repeat the exploratory path that just tripped a guard.
    pub resume_restricted_tools: Vec<String>,

    /// Original user query at session start (for drift baseline comparison).
    pub drift_original_query: Option<String>,

    // ── Observability ──
    /// Global observability hub for profiles, traces, and feedback signals.
    /// Created at REPL startup, shared across sessions.
    pub observability_hub: Option<std::sync::Arc<astra_runtime::observability::ObservabilityHub>>,
    /// Per-session observability context for tracing, drift detection, and timing.
    /// Created when a session starts, reset on `/session new`.
    pub observability_session: Option<
        std::sync::Arc<std::sync::RwLock<astra_runtime::observability::ObservabilitySession>>,
    >,
    /// The observability projection needs the current authoritative runtime configuration.
    pub observability_config_pending: bool,

    // ── User Profile (M5) ──
    /// User profile manager for preferences and scenario detection.
    pub user_profile_manager: std::sync::Arc<astra_config::user_profile::UserProfileManager>,

    // ── Conversation State Log (CSL) ──
    /// Unified CSL manager for persisting/restoring conversation state.
    /// Created lazily when session_id is first known.
    pub csl_manager: Option<CslManager>,

    // ── TUI mode overrides ──
    /// When set, `run_chat_turn` uses this render policy instead of `Stream`.
    pub tui_render_policy: Option<crate::cli::stream::stream_render::RenderPolicy>,
    /// Image content parts attached to the next interactive user turn.
    pub pending_image_parts: Vec<serde_json::Value>,
    /// Attachments bound to one exact submission and its same-input retries.
    pub image_submission: Option<ImageSubmission>,
    pub turn_image_submission_id: Option<String>,
    /// When set, `run_chat_turn` injects this channel into ChatTurnParams.
    pub tui_stream_event_tx: Option<crate::cli::chat_stream::StreamEventTx>,
    /// Live child-agent event lane; does not gate parent TurnComplete.
    pub tui_agent_live_event_sink:
        Option<astra_turn_core::agent_live_event::SharedAgentLiveEventSink>,
    /// Explicit TUI cancellation of the active turn, including Ctrl+C.
    /// The TUI event loop separately owns process shutdown.
    pub tui_cancel_token: Option<std::sync::Arc<tokio_util::sync::CancellationToken>>,
    /// Live local deferred-input provider for the currently streaming turn.
    /// TUI mid-turn actions enqueue here so the in-process agentic loop can
    /// release user input after the next tool-call boundary.
    pub active_turn_local_run_control: std::sync::Arc<
        std::sync::Mutex<
            Option<std::sync::Arc<crate::cli::turn::local_run_control::LocalRunControl>>,
        >,
    >,
    /// When set, tool approval requests are sent through this channel
    /// instead of using interactive inquire prompts.
    pub tui_approval_request_tx: Option<crate::cli::chat_stream::ApprovalRequestTx>,
    /// When set, ask_user requests are rendered by the native TUI overlay.
    pub tui_ask_user_request_tx: Option<crate::cli::chat_stream::AskUserRequestTx>,
    /// Session-owned native collaborator delivery. The transport is kept
    /// outside the turn future so a long external stage can outlive one
    /// foreground turn without becoming a second lifecycle owner.
    pub(crate) native_delivery:
        Option<crate::cli::edge_lifecycle::native_delivery::NativeDeliveryHandle>,
    /// Stable request path for TUI refresh actions. The underlying transport
    /// sender is replaced when the session supervisor reconnects.
    pub(crate) native_delivery_refresh:
        crate::cli::edge_lifecycle::native_delivery::NativeDeliveryRefreshHandle,
    pub(crate) native_delivery_session_id: Option<String>,
    pub(crate) native_delivery_attachment_epoch: Option<u64>,
    /// Set by the interactive surface. Turn cancellation must never cancel
    /// native delivery; only session shutdown or attachment replacement does.
    pub(crate) native_delivery_shutdown: Option<tokio_util::sync::CancellationToken>,
    /// When set, `exit_plan_mode` surfaces its 4-way plan-review
    /// overlay through the native TUI instead of headless / inquire
    /// prompts. Independent of `tui_ask_user_request_tx` because the
    /// plan-review overlay renders a markdown body, not the
    /// question/option layout `ask_user` expects.
    pub tui_plan_review_request_tx: Option<crate::cli::chat_stream::PlanReviewRequestTx>,

    /// Notifications from background tasks (completed/failed/stalled)
    /// queued for injection into the model's next turn context.
    pub pending_bg_notifications: Vec<crate::cli::turn::local_run_control::RuntimeNotification>,
    /// Shared command queue for background task operations.
    /// The tool executor pushes spawn/kill/output commands; the TUI drains them.
    pub(crate) background_tasks: crate::edge_tools::background_tasks::BackgroundTaskRegistry,
    /// Shared background task list cache.
    /// The TUI event loop writes the rendered task-list XML here every tick
    /// (not just on-demand) so [`ToolExecutor::task_list_bg`] can read the
    /// latest snapshot directly without serializing through the BG command
    /// queue, completely avoiding event-loop tick latency.
    pub bg_task_list_cache: std::sync::Arc<tokio::sync::RwLock<String>>,
    /// Shared detach slot for bash Ctrl+B promotion. Always present
    /// (cheap to construct); when the TUI is attached it's wired
    /// into the executor's ToolContext so each bash invocation can
    /// observe the signal. Headless paths still see it but never
    /// fire the signal so behaviour is unchanged.
    pub foreground_wait_control: astra_tools::detach::ForegroundWaitControl,

    // ── Harness (observation + verification layer) ──
    #[cfg(feature = "harness")]
    pub harness_sink: std::sync::Arc<astra_harness::InMemorySnapshotSink>,
}

impl Default for SessionState {
    fn default() -> Self {
        Self {
            session_id: None,
            pending_recovery: None,
            run_id: None,
            session_name: None,
            cli_context: CliContext::default(),
            model: None,
            preference_writer: None,
            model_preference_warning: None,
            model_preferences: None,
            turn: 0,
            last_response: None,
            file_journal: std::sync::Arc::new(std::sync::Mutex::new(
                astra_turn_core::file_edit_journal::FileEditJournal::default(),
            )),
            file_state: std::sync::Arc::new(
                std::sync::Mutex::new(std::collections::HashMap::new()),
            ),
            database_snapshot_journal: std::sync::Arc::new(std::sync::Mutex::new(
                crate::edge_tools::DatabaseSnapshotRollbackJournal::default(),
            )),

            worktree_owner: std::sync::Arc::new(std::sync::Mutex::new(
                crate::edge_tools::WorktreeSessionOwner::default(),
            )),
            session_state_journal: std::sync::Arc::new(std::sync::Mutex::new(
                crate::edge_tools::SessionStateRollbackJournal::default(),
            )),
            continuation_anchor: None,
            diagnostics_context: None,
            queued_message: None,
            pending_followup_suggestion: None,
            explain: ExplainMode::Off,
            local_preference_revisions: Default::default(),
            verbose_mode: true,
            notifications_enabled: true,
            notification_method: crate::cli::notifications::NotificationMethod::Auto,
            notification_threshold_secs: 10,
            active_conversation: None,
            session_attachment_epoch: 0,
            server_resume_attachment: None,
            history: Vec::new(),
            total_prompt_tokens: 0,
            total_completion_tokens: 0,
            total_cache_read_tokens: 0,
            total_cache_creation_tokens: 0,
            total_session_cost: Some(0.0),
            // Load RuntimeConfig from config files + env vars, then create
            // ContextBudget using the loaded config (M3 wiring).
            runtime_config: { astra_config::runtime_config::RuntimeConfig::load() },
            // Startup id is resolved after SessionState is constructed so
            // `adopt_session_id` can stamp the pointer with the actual
            // session id as PutMetadata.source_session. See
            // `session_runtime::resolve_startup_config_version`. Until
            // then, legacy code paths treat None as "unknown".
            config_version_id: None,
            explain_report_format_override: None,
            // Temporary: will be replaced with from_runtime_config when model is known
            context_budget: prompts::ContextBudget::default(),
            journal: None,
            recent_tools: Vec::new(),
            deferred_tool_activations: Vec::new(),
            perm_manager: PermissionManager::with_workspace_trust(
                default_auto_approve_from_env(),
                &std::env::current_dir().unwrap_or_default(),
            ),
            ingestion_user_id: None,
            tool_health_entries: Vec::new(),
            synced_tool_health_entries: Vec::new(),
            cloud_plan_mirror: None,
            plan_mode_sync_error: None,
            last_turn_interrupted: false,
            last_turn_event: None,
            session_persistence_error: None,
            background_persistence_errors: std::collections::BTreeMap::new(),
            latest_context_assembly_trace: None,
            runtime_pipeline_state: None,
            runtime_compaction_state: None,
            runtime_consecutive_context_window_errors: 0,
            workspace_observation_quarantine: None,
            unified_skill_registry: astra_runtime::skills::default_unified_registry().clone(),
            mcp_manager: std::sync::Arc::new(tokio::sync::RwLock::new(
                mcp_client::McpClientManager::new(),
            )),
            project_instructions: None,
            agent_spawner: None, // Installed by session projection initialization
            active_work_registry: std::sync::Arc::new(
                astra_core::work_unit::ActiveWorkRegistry::default(),
            ),
            resume_guidance: None,
            resume_restricted_tools: Vec::new(),
            drift_original_query: None,

            // Observability: hub is created at REPL startup, session on first turn
            observability_hub: None,
            observability_session: None,
            observability_config_pending: false,
            user_profile_manager: {
                let store =
                    std::sync::Arc::new(astra_config::user_profile::UserProfileStore::new());
                std::sync::Arc::new(astra_config::user_profile::UserProfileManager::new(store))
            },
            csl_manager: None,
            tui_render_policy: None,
            pending_image_parts: Vec::new(),
            image_submission: None,
            turn_image_submission_id: None,
            tui_stream_event_tx: None,
            tui_agent_live_event_sink: None,
            tui_cancel_token: None,
            active_turn_local_run_control: std::sync::Arc::new(std::sync::Mutex::new(None)),
            tui_approval_request_tx: None,
            tui_ask_user_request_tx: None,
            native_delivery: None,
            native_delivery_refresh: Default::default(),
            native_delivery_session_id: None,
            native_delivery_attachment_epoch: None,
            native_delivery_shutdown: None,
            tui_plan_review_request_tx: None,
            pending_bg_notifications: Vec::new(),
            background_tasks: crate::edge_tools::background_tasks::BackgroundTaskRegistry::new(
                std::env::temp_dir()
                    .join("astra")
                    .join("bg_tasks")
                    .join(uuid::Uuid::new_v4().to_string()),
            ),
            bg_task_list_cache: std::sync::Arc::new(tokio::sync::RwLock::new(String::new())),
            foreground_wait_control: astra_tools::detach::ForegroundWaitControl::default(),
            #[cfg(feature = "harness")]
            harness_sink: astra_harness::InMemorySnapshotSink::arc(),
        }
    }
}

/// Backward-compatible default for ad-hoc `SessionState::default()` callers.
///
/// Startup paths should prefer `session_runtime::initialize_session_state`,
/// which threads the validated `CliContext` through explicitly. We still honor
/// `ASTRA_CLI_AUTO_APPROVE` here because a few tests and legacy call sites
/// construct `SessionState` directly.
fn default_auto_approve_from_env() -> bool {
    std::env::var("ASTRA_CLI_AUTO_APPROVE")
        .map(|value| value == "1")
        .unwrap_or(false)
}

impl SessionState {
    pub(crate) fn reset_tui_turn_cancel_token(
        &mut self,
    ) -> std::sync::Arc<tokio_util::sync::CancellationToken> {
        let token = std::sync::Arc::new(tokio_util::sync::CancellationToken::new());
        self.tui_cancel_token = Some(token.clone());
        token
    }

    pub(crate) fn current_persistence_error(&self) -> Option<&str> {
        use astra_services::SessionArtifactStore;
        let current_workspace = self.session_id.as_deref().and_then(|session| {
            astra_services::local_session_artifact_store()
                .session_dir_for_owner(self.background_tasks.owner_scope(), session)
                .ok()
                .map(|dir| dir.join("workspace.yaml"))
        });
        self.background_persistence_errors
            .iter()
            .find_map(|((_, path), error)| {
                (Some(path) == current_workspace.as_ref()).then_some(error.as_str())
            })
            .or(self.session_persistence_error.as_deref())
    }

    pub(crate) fn native_delivery_refresh_handle(
        &self,
    ) -> crate::cli::edge_lifecycle::native_delivery::NativeDeliveryRefreshHandle {
        self.native_delivery_refresh.clone()
    }

    /// Record local edits so an already pending cloud read cannot erase them.
    pub(crate) fn set_explain_mode(&mut self, mode: ExplainMode) {
        self.explain = mode;
        let revision = self
            .local_preference_revisions
            .entry(astra_services::state_sync::pref_keys::EXPLAIN_MODE)
            .or_default();
        *revision = revision.wrapping_add(1);
    }

    /// Apply a format selected through `/explain` and remember its precedence
    /// across config reloads during this CLI session.
    pub(crate) fn set_explain_report_format_override(&mut self, format: ExplainReportFormat) {
        self.explain_report_format_override = Some(format);
        self.runtime_config.explain.report_format = Some(format);
    }

    fn clear_image_input(&mut self) {
        self.pending_image_parts.clear();
        self.image_submission = None;
        self.turn_image_submission_id = None;
    }

    fn advance_session_attachment(&mut self) {
        self.native_delivery_refresh.clear();
        if let Some(handle) = self.native_delivery.as_ref() {
            // The handle remains stored so the next attachment can await
            // transport settlement before publishing a replacement.
            handle.cancel();
        }
        self.session_attachment_epoch = self
            .session_attachment_epoch
            .checked_add(1)
            .expect("session attachment epoch exhausted");
        self.active_conversation = None;
        self.server_resume_attachment = None;
        // Invalidate before publishing any new identity. Never pair an old
        // session id with a newly advanced attachment epoch.
        self.perm_manager.clear_active_session_id();
    }

    fn clear_resume_recovery_state(&mut self) {
        self.plan_mode_sync_error = None;
        self.resume_guidance = None;
        self.resume_restricted_tools.clear();
    }

    fn clear_runtime_recovery_state(&mut self) {
        self.runtime_pipeline_state = None;
        self.runtime_compaction_state = None;
        self.runtime_consecutive_context_window_errors = 0;
        self.workspace_observation_quarantine = None;
    }

    /// Set the current session id and advance the attachment generation when
    /// the identity changes.
    pub fn set_session_id(&mut self, session_id: impl Into<String>) {
        let sid: String = session_id.into();
        if self.session_id.as_deref() != Some(sid.as_str()) {
            // The first server-assigned id still belongs to the opening draft.
            if self.session_id.is_some() {
                self.clear_image_input();
            }
            self.advance_session_attachment();
            // Attaching an identity does not establish historical billing coverage.
            self.total_session_cost = None;
        }
        self.session_id = Some(sid);
        self.perm_manager.bind_permission_attachment(
            self.session_id
                .as_deref()
                .expect("just assigned session id"),
            self.session_attachment_epoch,
        );
    }

    /// Clear the current session id and its session-scoped runtime state.
    pub fn clear_session_id(&mut self) {
        self.clear_image_input();
        if self.session_id.is_some() {
            self.advance_session_attachment();
        } else {
            self.active_conversation = None;
            self.server_resume_attachment = None;
        }
        self.perm_manager.clear_active_session_id();
        self.session_id = None;
        // Deferred materialization is evidence from this session's retained
        // conversation. Never carry a selected schema into a newly bound
        // session after the identity is cleared.
        self.deferred_tool_activations.clear();
        self.clear_resume_recovery_state();
        self.clear_runtime_recovery_state();
        self.session_persistence_error = None;
        self.background_persistence_errors.clear();
    }

    /// Bind draft images to one explicit user submission. Background wake turns
    /// pass `None` and neither consume nor send the current draft attachments.
    pub(crate) fn bind_image_submission_for_turn(&mut self, submission_id: Option<&str>) {
        self.turn_image_submission_id = submission_id.map(str::to_owned);
        let Some(submission_id) = submission_id else {
            return;
        };
        if self
            .image_submission
            .as_ref()
            .is_some_and(|submission| submission.submission_id == submission_id)
        {
            return;
        }
        let parts = std::mem::take(&mut self.pending_image_parts);
        self.image_submission = Some(ImageSubmission {
            submission_id: submission_id.to_string(),
            parts,
        });
    }

    pub(crate) fn image_parts_for_turn(&self) -> &[serde_json::Value] {
        self.image_submission
            .as_ref()
            .filter(|submission| {
                self.turn_image_submission_id.as_ref() == Some(&submission.submission_id)
            })
            .map_or(&[], |submission| submission.parts.as_slice())
    }

    /// Background notifications have neither user text nor a bound attachment.
    pub(crate) fn has_turn_input(&self, line: &str) -> bool {
        !line.trim().is_empty() || !self.image_parts_for_turn().is_empty()
    }

    /// Reset session-scoped runtime state after starting a new session.
    ///
    /// Intentionally preserves user preferences, model selection, project
    /// instructions, and long-lived registries/services. This mechanical reset
    /// does not select configuration: new-session boundaries must prepare and
    /// install process/profile settings, while restore installs its snapshot.
    ///
    /// Call `prepare_for_session_rebind().await` before using this at a
    /// session boundary to clear the asynchronously shared background-task view.
    pub fn reset_for_new_session(&mut self) {
        self.clear_image_input();
        self.advance_session_attachment();
        self.session_name = None;
        // A registry generation belongs to exactly one session. Old producers
        // may still be retiring after the bounded rebind deadline; replacing
        // the Arc keeps their late observations isolated from the new model
        // boundary without requiring unbounded shutdown waits.
        self.active_work_registry =
            std::sync::Arc::new(astra_core::work_unit::ActiveWorkRegistry::default());
        // A selected checkout belongs to this session. Rotate the shared
        // owner so a retiring turn cannot redirect a different session.
        self.worktree_owner = std::sync::Arc::new(std::sync::Mutex::new(
            crate::edge_tools::worktree::WorktreeSessionOwner::default(),
        ));
        self.pending_recovery = None;
        self.run_id = None;
        *astra_core::sync_poison::recover_mutex_lock(&self.active_turn_local_run_control) = None;
        self.turn = 0;
        self.last_response = None;
        self.continuation_anchor = None;
        self.diagnostics_context = None;
        self.queued_message = None;
        self.pending_followup_suggestion = None;
        self.history.clear();
        self.total_prompt_tokens = 0;
        self.total_completion_tokens = 0;
        self.total_cache_read_tokens = 0;
        self.total_cache_creation_tokens = 0;
        self.total_session_cost = Some(0.0);
        self.journal = None;
        self.recent_tools.clear();
        self.deferred_tool_activations.clear();
        self.last_turn_interrupted = false;
        self.last_turn_event = None;
        self.session_persistence_error = None;
        self.background_persistence_errors.clear();
        self.latest_context_assembly_trace = None;
        self.clear_runtime_recovery_state();
        self.clear_resume_recovery_state();
        self.drift_original_query = None;
        self.cloud_plan_mirror = None;
        self.observability_session = None;
        self.observability_config_pending = false;
        self.csl_manager = None;
        self.perm_manager.clear_session_overrides();
        self.pending_bg_notifications.clear();
        if let Some(session_id) = self.session_id.as_deref() {
            self.perm_manager
                .bind_permission_attachment(session_id, self.session_attachment_epoch);
        }
    }

    /// Reset live state before restoring a different session into this REPL.
    ///
    /// Stronger than `reset_for_new_session()`: resume must also drop the
    /// current session binding and any workspace-derived skills and configuration
    /// so the next restore cannot inherit stale values from the previous
    /// session. Call `prepare_for_session_rebind().await` first to clear
    /// the previous session's background-task view.
    pub fn reset_for_session_restore(&mut self) {
        self.reset_for_new_session();
        self.clear_session_id();
    }

    /// Clear the shared background-task projection before rebinding the session.
    pub async fn prepare_for_session_rebind(&mut self) {
        self.bg_task_list_cache.write().await.clear();
    }

    /// Single source of truth for "is the CLI session currently in
    /// plan mode?".
    ///
    /// Step 4 invariant I6/I7: callers must not peek at
    /// `cloud_plan_mirror.is_some()` to decide plan-mode state —
    /// that field is the cloud row mirror, present only when entry
    /// went through the cloud workflow. The Shift+Tab / offline
    /// path leaves the mirror as `None` while still being in plan
    /// mode. The permission manager is the only authoritative
    /// signal; UI / nudge / status-line consumers must call this
    /// helper.
    pub fn plan_mode_active(&self) -> bool {
        self.perm_manager.mode() == crate::cli::permission_manager::PermissionMode::Plan
    }
}

/// Apply an explicit process launch choice after session preferences have
/// been restored and before the first turn is assembled. A missing choice
/// deliberately leaves the synced preference untouched.
pub(crate) fn apply_initial_explain_mode(
    state: &mut SessionState,
    initial_explain: Option<ExplainMode>,
) {
    if let Some(mode) = initial_explain {
        state.set_explain_mode(mode);
    }
}

#[cfg(test)]
mod default_tests {
    use super::{ContinuationAnchor, ExplainMode, SessionState, apply_initial_explain_mode};
    use crate::cli::permission_manager::PermissionManager;

    #[test]
    fn permission_policy_attachment_tracks_canonical_reset_and_coalesced_rebind() {
        let mut state = SessionState::default();
        let observer = state.perm_manager.subscribe_permission_policy();
        state.perm_manager.set_active_session_id("ordinary-only");
        state
            .perm_manager
            .set_mode(crate::cli::permission_manager::PermissionMode::Bypass);
        assert!(
            observer.current().is_none(),
            "ordinary identity is not an attachment"
        );

        state.set_session_id("attached");
        let first = observer.current().unwrap();
        assert_eq!(first.session_id(), "attached");
        assert_eq!(first.attachment_epoch(), state.session_attachment_epoch);
        state
            .perm_manager
            .set_mode(crate::cli::permission_manager::PermissionMode::Deny);
        assert_eq!(
            observer.current().unwrap().attachment_epoch(),
            first.attachment_epoch()
        );
        state.set_session_id("attached");
        assert_eq!(
            observer.current().unwrap().attachment_epoch(),
            first.attachment_epoch()
        );

        state.reset_for_new_session();
        let reset = observer.current().unwrap();
        assert_eq!(reset.session_id(), "attached");
        assert_eq!(reset.attachment_epoch(), state.session_attachment_epoch);
        assert_ne!(reset.attachment_epoch(), first.attachment_epoch());

        // Deliberately do not consume watch changes between clear and bind.
        state.clear_session_id();
        assert!(observer.current().is_none());
        state.set_session_id("attached");
        let rebound = observer.current().unwrap();
        assert_eq!(rebound.session_id(), reset.session_id());
        assert_ne!(rebound.attachment_epoch(), reset.attachment_epoch());
        assert_eq!(rebound.attachment_epoch(), state.session_attachment_epoch);

        state.set_session_id("different");
        let different = observer.current().unwrap();
        assert_eq!(different.session_id(), "different");
        assert_eq!(different.attachment_epoch(), state.session_attachment_epoch);
        state.reset_for_session_restore();
        assert!(observer.current().is_none());
    }

    #[test]
    fn explain_slash_parser_is_explicit_and_idempotent() {
        assert_eq!(ExplainMode::parse_slash_arg(""), Ok(ExplainMode::On));
        assert_eq!(ExplainMode::parse_slash_arg(" on "), Ok(ExplainMode::On));
        assert_eq!(
            ExplainMode::parse_slash_arg("VERBOSE"),
            Ok(ExplainMode::Verbose)
        );
        assert_eq!(ExplainMode::parse_slash_arg("off"), Ok(ExplainMode::Off));
        assert!(ExplainMode::parse_slash_arg("true").is_err());
        assert!(ExplainMode::parse_slash_arg("on extra").is_err());
    }

    #[test]
    fn explain_slash_command_supports_independent_report_format() {
        let command = ExplainMode::parse_slash_command("verbose --format html").unwrap();
        assert_eq!(command.mode, Some(ExplainMode::Verbose));
        assert_eq!(
            command.report_format,
            Some(astra_config::runtime_config::ExplainReportFormat::Html)
        );

        let command = ExplainMode::parse_slash_command("format markdown").unwrap();
        assert_eq!(command.mode, None);
        assert_eq!(
            command.report_format,
            Some(astra_config::runtime_config::ExplainReportFormat::Markdown)
        );
        let command = ExplainMode::parse_slash_command("txt").unwrap();
        assert_eq!(
            command.report_format,
            Some(astra_config::runtime_config::ExplainReportFormat::Text)
        );
    }

    #[test]
    fn invalid_explain_slash_command_does_not_have_a_partial_result() {
        assert!(ExplainMode::parse_slash_command("on --format pdf").is_err());
        assert!(ExplainMode::parse_slash_command("--format").is_err());
        assert!(ExplainMode::parse_slash_command("on on").is_err());
        assert!(ExplainMode::parse_slash_command("format html markdown").is_err());
    }

    #[test]
    fn explain_cli_parser_keeps_boolean_aliases() {
        assert_eq!(ExplainMode::parse_cli_arg("true"), Ok(ExplainMode::On));
        assert_eq!(ExplainMode::parse_cli_arg("false"), Ok(ExplainMode::Off));
        assert_eq!(
            ExplainMode::parse_cli_arg("verbose"),
            Ok(ExplainMode::Verbose)
        );
    }

    #[test]
    fn explicit_launch_explain_mode_overrides_synced_preference_before_first_turn() {
        let mut state = SessionState {
            explain: ExplainMode::Verbose,
            ..SessionState::default()
        };

        apply_initial_explain_mode(&mut state, Some(ExplainMode::Off));
        assert_eq!(state.explain, ExplainMode::Off);

        apply_initial_explain_mode(&mut state, Some(ExplainMode::Verbose));
        assert_eq!(state.explain, ExplainMode::Verbose);
    }

    #[test]
    fn missing_launch_explain_mode_preserves_synced_preference() {
        let mut state = SessionState {
            explain: ExplainMode::On,
            ..SessionState::default()
        };

        apply_initial_explain_mode(&mut state, None);
        assert_eq!(state.explain, ExplainMode::On);
    }

    #[test]
    fn default_auto_approve_reads_env_flag() {
        unsafe { std::env::set_var("ASTRA_CLI_AUTO_APPROVE", "1") };
        let state = SessionState::default();
        assert_eq!(
            state.perm_manager.mode(),
            PermissionManager::new(true).mode()
        );
        unsafe { std::env::remove_var("ASTRA_CLI_AUTO_APPROVE") };
    }

    #[test]
    fn reset_for_new_session_clears_session_scoped_fields() {
        let mut state = SessionState {
            pending_recovery: Some("stale".into()),
            run_id: Some("run-1".into()),
            session_name: Some("old-session-name".into()),
            turn: 3,
            last_response: Some("answer".into()),
            continuation_anchor: Some(ContinuationAnchor::rendered_for_test("anchor")),
            diagnostics_context: Some("diag".into()),
            queued_message: Some("queued".into()),
            history: vec![("u".into(), "a".into())],
            total_prompt_tokens: 11,
            total_completion_tokens: 22,
            total_cache_read_tokens: 33,
            total_cache_creation_tokens: 44,
            total_session_cost: Some(1.25),
            recent_tools: vec!["bash".into()],
            deferred_tool_activations: vec![astra_turn_types::DeferredToolActivation {
                name: "write_file".into(),
                schema_digest: "sha256:write-file".into(),
                descriptor: None,
            }],
            resume_guidance: Some("resume".into()),
            resume_restricted_tools: vec!["read_file".into()],
            drift_original_query: Some("orig".into()),
            last_turn_interrupted: true,
            plan_mode_sync_error: Some("err".into()),
            session_persistence_error: Some("journal append failed".into()),
            pending_bg_notifications: vec!["bg".into()],
            ..Default::default()
        };
        state.perm_manager.record_approval("bash", None, true);

        state.reset_for_new_session();

        assert!(state.pending_recovery.is_none());
        assert!(state.run_id.is_none());
        assert!(state.session_name.is_none());
        assert_eq!(state.turn, 0);
        assert!(state.last_response.is_none());
        assert!(state.continuation_anchor.is_none());
        assert!(state.diagnostics_context.is_none());
        assert!(state.queued_message.is_none());
        assert!(state.history.is_empty());
        assert_eq!(state.total_prompt_tokens, 0);
        assert_eq!(state.total_completion_tokens, 0);
        assert_eq!(state.total_cache_read_tokens, 0);
        assert_eq!(state.total_cache_creation_tokens, 0);
        assert_eq!(state.total_session_cost, Some(0.0));
        assert!(state.recent_tools.is_empty());
        assert!(state.deferred_tool_activations.is_empty());
        assert!(state.resume_guidance.is_none());
        assert!(state.resume_restricted_tools.is_empty());
        assert!(state.drift_original_query.is_none());
        assert!(!state.last_turn_interrupted);
        assert!(state.plan_mode_sync_error.is_none());
        assert!(state.session_persistence_error.is_none());
        assert!(state.perm_manager.export_session_overrides().is_none());
        assert!(state.pending_bg_notifications.is_empty());
    }

    #[test]
    fn resetting_session_replaces_the_worktree_owner() {
        let mut state = SessionState::default();
        let prior = state.worktree_owner.clone();
        state.reset_for_new_session();
        assert!(!std::sync::Arc::ptr_eq(&prior, &state.worktree_owner));
    }

    #[test]
    fn reset_for_new_session_rotates_active_work_generation() {
        use astra_core::work_unit::{WorkUnitObservation, WorkUnitObservationMode, WorkUnitStatus};

        let mut state = SessionState::default();
        let old_registry = state.active_work_registry.clone();
        let old_running = WorkUnitObservation::new(
            "agent-old",
            "agent",
            WorkUnitStatus::Running,
            1,
            WorkUnitObservationMode::Transition,
        )
        .unwrap();
        old_registry.observe(&old_running);

        state.reset_for_new_session();

        assert!(!std::sync::Arc::ptr_eq(
            &old_registry,
            &state.active_work_registry
        ));
        assert!(
            state
                .active_work_registry
                .active_work_observations()
                .is_empty()
        );

        let late_old_observation = WorkUnitObservation::new(
            "agent-late",
            "agent",
            WorkUnitStatus::Running,
            1,
            WorkUnitObservationMode::Transition,
        )
        .unwrap();
        old_registry.observe(&late_old_observation);
        assert!(
            state
                .active_work_registry
                .active_work_observations()
                .is_empty(),
            "late observations from a retiring producer must remain in the old generation"
        );
    }

    #[test]
    fn reset_for_new_session_preserves_user_preferences() {
        let runtime_config = astra_config::runtime_config::RuntimeConfig::load();
        let mut state = SessionState {
            model: Some("gpt-5".into()),
            explain: ExplainMode::Verbose,
            verbose_mode: true,
            notifications_enabled: false,
            notification_method: crate::cli::notifications::NotificationMethod::Bell,
            notification_threshold_secs: 30,
            project_instructions: Some("follow repo policy".into()),
            runtime_config: runtime_config.clone(),
            ..Default::default()
        };

        state.reset_for_new_session();

        assert_eq!(state.model.as_deref(), Some("gpt-5"));
        assert_eq!(state.explain, ExplainMode::Verbose);
        assert!(state.verbose_mode);
        assert!(!state.notifications_enabled);
        assert_eq!(
            state.notification_method,
            crate::cli::notifications::NotificationMethod::Bell
        );
        assert_eq!(state.notification_threshold_secs, 30);
        assert_eq!(
            state.project_instructions.as_deref(),
            Some("follow repo policy")
        );
        assert_eq!(
            serde_json::to_value(&state.runtime_config.tool_policy).unwrap(),
            serde_json::to_value(&runtime_config.tool_policy).unwrap()
        );
    }

    #[test]
    fn clear_session_id_clears_resume_recovery_fields() {
        let mut state = SessionState {
            session_id: Some("sess-1".into()),
            resume_guidance: Some("resume".into()),
            resume_restricted_tools: vec!["read_file".into()],
            plan_mode_sync_error: Some("sync".into()),
            session_persistence_error: Some("journal append failed".into()),
            runtime_pipeline_state: Some(serde_json::json!({"old_session": true})),
            runtime_compaction_state: Some(serde_json::json!({"attempt_count": 3})),
            runtime_consecutive_context_window_errors: 2,
            deferred_tool_activations: vec![astra_turn_types::DeferredToolActivation {
                name: "web_fetch".into(),
                schema_digest: "sha256:web-fetch".into(),
                descriptor: None,
            }],
            ..Default::default()
        };

        state.clear_session_id();

        assert!(state.session_id.is_none());
        assert!(state.resume_guidance.is_none());
        assert!(state.resume_restricted_tools.is_empty());
        assert!(state.plan_mode_sync_error.is_none());
        assert!(state.session_persistence_error.is_none());
        assert!(state.runtime_pipeline_state.is_none());
        assert!(state.runtime_compaction_state.is_none());
        assert_eq!(state.runtime_consecutive_context_window_errors, 0);
        assert!(state.deferred_tool_activations.is_empty());
    }

    #[test]
    fn session_state_accumulates_cache_tokens_across_turns() {
        let mut state = SessionState::default();

        state.total_prompt_tokens += 1000;
        state.total_completion_tokens += 500;
        state.total_cache_read_tokens += 800;
        state.total_cache_creation_tokens += 100;
        state.turn += 1;

        state.total_prompt_tokens += 2000;
        state.total_completion_tokens += 1000;
        state.total_cache_read_tokens += 1500;
        state.total_cache_creation_tokens += 0;
        state.turn += 1;

        assert_eq!(state.total_prompt_tokens, 3000);
        assert_eq!(state.total_completion_tokens, 1500);
        assert_eq!(state.total_cache_read_tokens, 2300);
        assert_eq!(state.total_cache_creation_tokens, 100);
        assert_eq!(state.turn, 2);
    }

    #[test]
    fn attaching_history_does_not_invent_cost_coverage() {
        let mut state = SessionState::default();
        assert_eq!(state.total_session_cost, Some(0.0));
        state.set_session_id("restored-session");
        assert_eq!(state.total_session_cost, None);
        state.set_session_id("restored-session");
        assert_eq!(state.total_session_cost, None);
        state.total_session_cost = Some(1.0);
        state.set_session_id("different-session");
        assert_eq!(state.total_session_cost, None);
        state.reset_for_new_session();
        assert_eq!(state.total_session_cost, Some(0.0));
        state.set_session_id("new-attached-session");
        assert_eq!(state.total_session_cost, None);
    }

    #[test]
    fn reset_for_session_restore_clears_resume_specific_state() {
        let mut state = SessionState {
            session_id: Some("sess-restore".into()),
            history: vec![("u".into(), "a".into())],
            recent_tools: vec!["bash".into()],
            deferred_tool_activations: vec![astra_turn_types::DeferredToolActivation {
                name: "write_file".into(),
                schema_digest: "sha256:write-file".into(),
                descriptor: None,
            }],
            plan_mode_sync_error: Some("sync".into()),
            resume_guidance: Some("resume".into()),
            resume_restricted_tools: vec!["read_file".into()],
            session_persistence_error: Some("journal append failed".into()),
            ..Default::default()
        };
        state.perm_manager.record_approval("bash", None, false);

        state.reset_for_session_restore();

        assert!(state.session_id.is_none());
        assert!(state.history.is_empty());
        assert!(state.recent_tools.is_empty());
        assert!(state.deferred_tool_activations.is_empty());
        assert!(state.plan_mode_sync_error.is_none());
        assert!(state.resume_guidance.is_none());
        assert!(state.resume_restricted_tools.is_empty());
        assert!(state.session_persistence_error.is_none());
        assert!(state.perm_manager.export_session_overrides().is_none());
    }

    #[tokio::test]
    async fn prepare_for_session_rebind_clears_background_task_projection() {
        let mut state = SessionState::default();
        *state.bg_task_list_cache.write().await =
            "<background_tasks count=\"1\"><task id=\"old\" /></background_tasks>".into();

        state.prepare_for_session_rebind().await;
        assert!(state.bg_task_list_cache.read().await.is_empty());
    }
}

#[cfg(test)]
mod plan_mode_invariant_tests {
    use super::SessionState;

    /// Invariant I7: TUI / nudge / status-line consumers can ask
    /// `state.plan_mode_active()` and always get a fresh truth
    /// derived from `perm_manager.mode()`. No cached field is
    /// allowed to drift.
    #[test]
    fn plan_mode_active_tracks_perm_manager_only() {
        let mut state = SessionState::default();
        // Default is `Prompt`, not Plan.
        assert!(
            !state.plan_mode_active(),
            "fresh session must not report plan_mode_active"
        );

        state
            .perm_manager
            .set_mode(crate::cli::permission_manager::PermissionMode::Plan);
        assert!(
            state.plan_mode_active(),
            "switching perm_manager to Plan must immediately surface as plan_mode_active"
        );

        state
            .perm_manager
            .set_mode(crate::cli::permission_manager::PermissionMode::Auto);
        assert!(
            !state.plan_mode_active(),
            "switching back must clear plan_mode_active without any other state change"
        );
    }
}

#[cfg(test)]
mod image_submission_reset_tests {
    use super::*;

    #[test]
    fn session_reset_clears_image_drafts_and_submissions() {
        let mut state = SessionState::default();
        state.pending_image_parts = vec![serde_json::json!({"type": "image_url"})];
        state.image_submission = Some(ImageSubmission {
            submission_id: "turn-a".into(),
            parts: vec![serde_json::json!({"type": "image_url"})],
        });
        state.turn_image_submission_id = Some("turn-a".into());
        state.set_session_id("opening");
        assert_eq!(state.pending_image_parts.len(), 1);
        assert_eq!(state.image_parts_for_turn().len(), 1);
        state.set_session_id("another");
        assert!(state.pending_image_parts.is_empty());
        assert!(state.image_submission.is_none());
        assert!(state.turn_image_submission_id.is_none());

        state
            .pending_image_parts
            .push(serde_json::json!({"type": "image_url"}));
        state.bind_image_submission_for_turn(Some("turn-b"));
        state.reset_for_new_session();
        assert!(state.pending_image_parts.is_empty());
        assert!(state.image_submission.is_none());
        assert!(state.turn_image_submission_id.is_none());
    }
}
