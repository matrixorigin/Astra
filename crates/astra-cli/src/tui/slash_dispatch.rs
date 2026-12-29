//! TUI-native slash command dispatch.
//!
//! Each command is handled inline without leaving the TUI. Commands that need
//! complex interactive UI push a `BottomPaneView`; commands that only produce
//! output render to scrollback. The dispatcher never swaps to a second
//! terminal UI to complete an action.

use crate::cli::command_registry;
use crate::cli::session::session_state::SessionState;
use crate::cli::session::session_state::{ExplainMode, ExplainSlashCommand};
use crate::tui::bottom_pane::BottomPane;
use crate::tui::bottom_pane::list_selection_view::{ListSelectionView, SelectionItem};
use crate::tui::bottom_pane::view::{ProjectInstructionsAction, StatsPanel, ViewResult};
use crate::tui::history_cell::system::SystemCell;
use crate::tui::terminal::TerminalGuard;

pub(crate) enum SlashResult {
    Handled,
    Deferred,
    Authenticate {
        register: bool,
    },
    /// Open the canonical root transcript workspace. The event loop owns the
    /// durable/local source selection because it also owns session binding,
    /// live suffix refresh and asynchronous page loading.
    OpenRootTranscript {
        session_id: Option<String>,
    },
    OpenWorkTasks,
    /// Open the same live background-task panel used by Shift+Down/Ctrl+B.
    /// The event loop owns the registry so this route cannot accidentally
    /// create a second task model or lose session-bound local projections.
    OpenBackgroundTasks,
    /// Reuse the supervised discovery task that also populates the `$` popup.
    RefreshSkills,
    StartWork(Box<WorkStartRequest>),
    BackgroundRead(Box<SlashBackgroundRead>),
    Exit,
}

pub(crate) struct WorkStartRequest {
    pub api: astra_thin_client::ThinClient,
    pub profile: Option<String>,
    /// A new TUI has no durable Session until its first turn. Starting Work
    /// is itself a durable action, so the worker creates and binds one rather
    /// than asking the user to send a meaningless message first.
    pub session_id: Option<String>,
    /// Attachment generation at the moment the user asked to start Work.
    /// A completion from an earlier conversation must never adopt a Session
    /// after the user has explicitly switched elsewhere.
    pub attachment_epoch: u64,
    pub goal: String,
}

/// Session-lifecycle controls that must be honored before an input can enter
/// the active-run intent ledger. These controls are phase-independent: a
/// settling model turn must never reinterpret them as conversational input.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ImmediateControl {
    Exit,
    StopCurrentRun,
}

/// Classify raw composer text before command dispatch. Queues retain the raw
/// spelling; literal escapes are removed only when projecting or delivering it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SubmissionInput<'a> {
    Conversation(&'a str),
    Literal(&'a str),
    Command(&'a str),
}

impl<'a> SubmissionInput<'a> {
    pub(crate) fn text(self) -> &'a str {
        match self {
            Self::Conversation(text) | Self::Literal(text) | Self::Command(text) => text,
        }
    }

    pub(crate) fn is_command(self) -> bool {
        matches!(self, Self::Command(_))
    }

    pub(crate) fn is_literal(self) -> bool {
        matches!(self, Self::Literal(_))
    }
}

pub(crate) fn parse_submission(text: &str) -> SubmissionInput<'_> {
    let trimmed = text.trim_start();
    if trimmed.starts_with("//") {
        SubmissionInput::Literal(&trimmed[1..])
    } else if trimmed.starts_with('/') {
        let (command, _args) = parse_slash(trimmed);
        match command_registry::resolve_command(command) {
            Ok(_) => SubmissionInput::Command(text),
            Err(candidates) if !candidates.is_empty() => SubmissionInput::Command(text),
            Err(_) => SubmissionInput::Conversation(text),
        }
    } else {
        SubmissionInput::Conversation(text)
    }
}

/// Return semantic conversation text to the command-aware composer. Custody
/// returns carry already decoded text, so escape it again before an Enter can
/// interpret it as a local control.
pub(crate) fn conversation_for_composer(text: &str) -> std::borrow::Cow<'_, str> {
    let trimmed = text.trim_start();
    if trimmed.starts_with('/') {
        std::borrow::Cow::Owned(format!("/{trimmed}"))
    } else {
        std::borrow::Cow::Borrowed(text)
    }
}

pub(crate) fn immediate_control(text: &str) -> Option<ImmediateControl> {
    let SubmissionInput::Command(text) = parse_submission(text) else {
        return None;
    };
    let (command, _args) = parse_slash(text);
    match command_registry::resolve_command(command).ok()? {
        "/exit" => Some(ImmediateControl::Exit),
        "/stop" => Some(ImmediateControl::StopCurrentRun),
        _ => None,
    }
}

impl SlashResult {
    fn background_read(action: SlashBackgroundRead) -> Self {
        Self::BackgroundRead(Box::new(action))
    }
}

/// A workbench action whose I/O is owned by the event loop rather than the
/// slash dispatcher. Reads and the small, idempotent progress-save request
/// can complete after the user keeps composing without borrowing UI state
/// across a network wait.
pub(crate) enum SlashBackgroundRead {
    Config,
    Stats {
        panel: StatsPanel,
        attachment_epoch: u64,
        session_id: String,
        rows: Vec<(&'static str, String)>,
        at_turn_start: bool,
    },
    ModelInfo {
        api: astra_thin_client::ThinClient,
        auth: Box<crate::cli::session::session_runtime::AdmittedAuth>,
        owner: Box<crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot>,
        name: String,
        current: Option<Box<crate::cli::session::session_state::SessionModelChoice>>,
        attachment_epoch: u64,
    },
    Diff {
        root: std::path::PathBuf,
        args: String,
    },
    Clipboard {
        text: String,
        success_message: String,
    },
    Worktrees,
    Timeline {
        session_id: String,
    },
    WorkExecution {
        read: Box<PanelReadAuth>,
        session_id: String,
    },
    WorkCatalog {
        read: Box<PanelReadAuth>,
        cursor: Option<astra_thin_client::WorkCatalogCursorV1>,
    },
    WorkContinue {
        recovering: bool,
        api: astra_thin_client::ThinClient,
        profile: Option<String>,
        work_id: String,
        branch_id: Option<String>,
        message: String,
        client_id: String,
        request_id: String,
        attachment_request_id: String,
    },
    ResumePicker,
    SaveSessionContinuation {
        api: astra_thin_client::ThinClient,
        auth: Box<crate::cli::session::session_runtime::AdmittedAuth>,
        session_id: String,
    },
    SessionStatus {
        api: astra_thin_client::ThinClient,
        auth: Option<Box<crate::cli::session::session_runtime::AdmittedAuth>>,
        session_id: String,
        attachment_epoch: u64,
        profile: Option<String>,
    },
    SessionHub {
        snapshot: Box<SessionHubSnapshot>,
    },
    SessionAnalysis {
        session_id: String,
    },
    Reflection {
        session_id: String,
        api: astra_thin_client::ThinClient,
        profile: Option<String>,
        token: Option<String>,
        args: String,
    },
    Memory {
        read: Box<PanelReadAuth>,
        request: MemoryReadRequest,
    },
    MemoryForget {
        api: astra_thin_client::ThinClient,
        auth: Box<crate::cli::session::session_runtime::AdmittedAuth>,
        owner: Box<crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot>,
        args: crate::cli::cli_config::cli_args::MemoryForgetArgs,
    },
    Mcp {
        manager: McpManagerHandle,
        action: McpReadAction,
    },
    Context {
        history: Vec<std::sync::Arc<dyn crate::tui::history_cell::HistoryCell>>,
        breakdown: Box<crate::tui::context_panel::ContextBreakdown>,
        session_id: Option<String>,
        journal_dir_override: Option<std::path::PathBuf>,
    },
    /// Compact the currently bound Server session. This is a durable action,
    /// not a chat turn: the event loop owns its background task and only
    /// presents the result after the Server confirms the canonical commit.
    Compact {
        api: astra_thin_client::ThinClient,
        auth: Box<crate::cli::session::session_runtime::AdmittedAuth>,
        owner: Box<crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot>,
        request: astra_server_types::CompactSessionRequest,
        journal: Option<Box<astra_services::session_journal::JournalWriter>>,
        session_id: String,
        attachment_epoch: u64,
    },
}

/// A Work turn whose transport ended before the Server proved a terminal
/// outcome. Keeping the exact request identity lets `/work retry <id>` ask
/// the canonical lifecycle to replay or reconcile the same turn instead of
/// creating a second run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PendingWorkContinue {
    pub work_id: String,
    pub branch_id: Option<String>,
    pub message: String,
    pub request_id: String,
    pub attachment_request_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum WorkCommandRoute {
    Catalog,
    Tasks,
    Execution,
    Start(String),
    Continue { work_id: String, message: String },
    Retry(String),
    MissingGoal,
    MissingContinueInput,
    MissingRetryInput,
    Unsupported,
}

pub(crate) fn work_command_route(args: &str) -> WorkCommandRoute {
    let (subcommand, remainder) = split_sub(args.trim());
    match subcommand {
        "" | "list" if remainder.trim().is_empty() => WorkCommandRoute::Catalog,
        "status" if remainder.trim().is_empty() => WorkCommandRoute::Tasks,
        "execution" if remainder.trim().is_empty() => WorkCommandRoute::Execution,
        "start" if remainder.trim().is_empty() => WorkCommandRoute::MissingGoal,
        "start" => WorkCommandRoute::Start(remainder.trim().to_owned()),
        "continue" if remainder.trim().is_empty() => WorkCommandRoute::MissingContinueInput,
        "continue" => {
            let (work_id, message) = split_sub(remainder);
            if work_id.is_empty() || message.trim().is_empty() {
                WorkCommandRoute::MissingContinueInput
            } else {
                WorkCommandRoute::Continue {
                    work_id: work_id.to_owned(),
                    message: message.trim().to_owned(),
                }
            }
        }
        "retry" if remainder.trim().is_empty() => WorkCommandRoute::MissingRetryInput,
        "retry" => WorkCommandRoute::Retry(remainder.trim().to_owned()),
        _ => WorkCommandRoute::Unsupported,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BackgroundTasksCommandRoute {
    Open,
    Unsupported,
}

fn background_tasks_command_route(args: &str) -> BackgroundTasksCommandRoute {
    if args.trim().is_empty() {
        BackgroundTasksCommandRoute::Open
    } else {
        BackgroundTasksCommandRoute::Unsupported
    }
}

fn explain_mode_for_command(args: &str) -> Result<ExplainMode, String> {
    ExplainMode::parse_slash_arg(args)
}

fn explain_command_for_command(args: &str) -> Result<ExplainSlashCommand, String> {
    ExplainMode::parse_slash_command(args)
}

/// Immutable request captured when a read-only memory surface is submitted.
/// Authentication, local artifact reads and remote retrieval happen in the
/// background worker; the event loop only projects a typed completion.
pub(crate) enum MemoryReadRequest {
    Health,
    List(crate::cli::cli_config::cli_args::MemoryListArgs),
    Show(String),
    Search(crate::cli::cli_config::cli_args::MemorySearchArgs),
}

/// View results retain the identity of the originating presentation, never
/// its bearer or client. A page gesture must acquire fresh matching authority.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PanelReadScope {
    pub(super) owner: crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot,
    pub(super) attachment_epoch: u64,
}

impl PanelReadScope {
    pub(super) fn is_current(&self, epoch: u64) -> bool {
        self.attachment_epoch == epoch && self.owner.is_current()
    }
}

pub(crate) struct PanelReadAuth {
    pub(super) scope: std::sync::Arc<PanelReadScope>,
    pub(super) api: astra_thin_client::ThinClient,
    pub(super) auth: crate::cli::session::session_runtime::AdmittedAuth,
}

impl PanelReadAuth {
    fn capture(
        api: &astra_thin_client::ThinClient,
        scope: std::sync::Arc<PanelReadScope>,
        auth: impl FnOnce() -> Option<crate::cli::session::session_runtime::AdmittedAuth>,
    ) -> Result<Box<Self>, String> {
        use crate::cli::session::session_runtime::AdmittedAuth;
        let auth = auth().ok_or("Not logged in. Use /login.")?;
        if !scope.owner.is_current()
            || matches!(&auth, AdmittedAuth::Owner(owner) if owner != &scope.owner)
        {
            return Err("Account changed. Open the panel again.".into());
        }
        Ok(Box::new(Self {
            scope,
            api: api.clone().without_bearer_provider(),
            auth,
        }))
    }

    pub(super) async fn token(&self) -> Result<String, String> {
        if !self.scope.owner.is_current() {
            return Err("Account changed. Open the panel again.".into());
        }
        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            self.auth.access_token(&self.api, None),
        )
        .await
        .map_err(|_| "Account verification timed out.".to_owned())?
        .ok_or_else(|| "The selected Server account is no longer available.".into())
    }
}

pub(super) fn next_work_page(
    scope: std::sync::Arc<PanelReadScope>,
    cursor: astra_thin_client::WorkCatalogCursorV1,
    api: &astra_thin_client::ThinClient,
    epoch: u64,
    auth: impl FnOnce() -> Option<crate::cli::session::session_runtime::AdmittedAuth>,
) -> Result<SlashBackgroundRead, String> {
    if !scope.is_current(epoch) {
        return Err("Account or session changed. Open /work again.".into());
    }
    Ok(SlashBackgroundRead::WorkCatalog {
        read: PanelReadAuth::capture(api, scope, auth)?,
        cursor: Some(cursor),
    })
}

/// Read-only MCP surface requested from the workbench. Parsing happens while
/// the user submits the command; the manager lock and any provider I/O belong
/// to the background worker.
pub(crate) enum McpReadAction {
    Help,
    Overview,
    Servers,
    Tools(Option<String>),
    Prompts,
    Resources,
    Read(String),
    History,
    Inspect(String),
    Ping(Option<String>),
}

impl McpReadAction {
    pub(super) fn command(&self) -> &'static str {
        match self {
            Self::Help => "/mcp help",
            Self::Overview => "/mcp",
            Self::Servers => "/mcp servers",
            Self::Tools(_) => "/mcp tools",
            Self::Prompts => "/mcp prompts",
            Self::Resources => "/mcp resources",
            Self::Read(_) => "/mcp read",
            Self::History => "/mcp history",
            Self::Inspect(_) => "/mcp inspect",
            Self::Ping(_) => "/mcp ping",
        }
    }
}

/// Context needed by slash dispatch — avoids passing 8+ loose arguments.
pub(crate) struct DispatchContext<'a> {
    pub api: &'a astra_thin_client::ThinClient,
    pub profile: Option<&'a str>,
    pub state: &'a mut SessionState,
    pub guard: &'a mut TerminalGuard,
    pub bottom_pane: &'a mut BottomPane,
    pub chat_widget: &'a mut crate::tui::chat_widget::ChatWidget,
    pub width: u16,
    /// Stable identity for this TUI process. Work attachments use it to keep
    /// two local TUIs independent while allowing retries from one process to
    /// renew the same bounded attachment.
    pub client_id: &'a str,
    /// Work continuation identities that ended without a proven terminal
    /// event. They are keyed by the full request id so a retry can be
    /// explicit and exact without coupling Work state to the current Session.
    pub pending_work_retries: &'a mut std::collections::BTreeMap<String, PendingWorkContinue>,
}

impl<'a> DispatchContext<'a> {
    /// Free-floating informational line (dim, no corner glyph).
    /// Use for passive state ("No history yet", "astra v0.1.0"),
    /// NOT for command acknowledgements — those should visually pair
    /// with the `› /cmd` prompt above them; see `show_response`.
    ///
    /// Routed through `ChatWidget::commit_system` so the line lands in
    /// scrollback and the durable workbench transcript. Prompt continuation
    /// deliberately excludes these local UI/control events.
    fn show_info(&mut self, msg: String) {
        self.chat_widget.commit_system(SystemCell::info(msg));
    }

    /// Slash-command response ("Set model to Opus 4.6", "Permission
    /// mode → auto"). Rendered with the `⎿` corner glyph on the first
    /// line so the eye visually threads `› /cmd` → `⎿ …`.
    fn show_response(&mut self, msg: String) {
        self.chat_widget.commit_system(SystemCell::response(msg));
    }

    fn show_error(&mut self, msg: String) {
        self.chat_widget.commit_system(SystemCell::error(msg));
    }
}

/// Parse and dispatch a slash command. Returns how the caller should proceed.
pub(crate) async fn dispatch(text: &str, ctx: &mut DispatchContext<'_>) -> SlashResult {
    let (cmd, args) = parse_slash(text);

    // Resolve command name via registry (handles prefix matching)
    let resolved = match command_registry::resolve_command(cmd) {
        Ok(name) => name,
        Err(candidates) => {
            if candidates.is_empty() {
                // No registry match → use the shared fuzzy scorer to surface
                // the top-3 closest known commands as a "did you mean?" hint.
                // Keeps the suggestion UX aligned with the slash popup.
                let needle = cmd.trim_start_matches('/');
                let mut scored: Vec<(u32, &'static str)> =
                    crate::cli::command_registry::tui_commands()
                        .filter(|m| !m.name.contains(' '))
                        .filter_map(|m| {
                            let name = m.name.trim_start_matches('/');
                            crate::tui::score_slash_token(needle, name).map(|s| (s, m.name))
                        })
                        .collect();
                scored.sort_by_key(|(score, _)| std::cmp::Reverse(*score));
                let hints: Vec<&'static str> = scored.into_iter().take(3).map(|(_, n)| n).collect();
                if hints.is_empty() {
                    ctx.show_error(format!(
                        "Unknown command: {cmd}  ·  type / to browse all commands\nFor literal slash text, use // (for example //tmp/path)."
                    ));
                } else {
                    ctx.show_error(format!(
                        "Unknown command: {cmd}  ·  did you mean: {}?\nFor literal slash text, use // (for example //tmp/path).",
                        hints.join(", ")
                    ));
                }
            } else {
                ctx.show_error(format!(
                    "Ambiguous command: {cmd} (did you mean: {}?)",
                    candidates.join(", ")
                ));
            }
            return SlashResult::Handled;
        }
    };

    if let Some(meta) = command_registry::resolve_command_meta(resolved)
        && !meta.is_available_in_tui()
    {
        ctx.show_error(format!(
            "`{resolved}` is not available in the workbench. Type `/` to browse actions that preserve this session."
        ));
        return SlashResult::Handled;
    }

    if resolved == "/memory" && args.trim() == "context" {
        let view =
            memory_context_picker(ctx.state, ctx.bottom_pane.footer.recovered_request_context);
        ctx.bottom_pane.push_view(Box::new(view));
        return SlashResult::Handled;
    }

    let owner = crate::cli::cli_config::cli_utils::cli_owner_auth_snapshot();
    if let Some(result) = dispatch_panel(
        resolved,
        args,
        &mut PanelContext {
            api: ctx.api,
            profile: ctx.profile,
            owner: &owner,
            auth: &|| {
                crate::cli::session::session_runtime::capture_presented_auth(ctx.profile, &owner)
            },
            session_id: ctx.state.session_id.as_deref(),
            attachment_epoch: ctx.state.session_attachment_epoch,
            during_turn: false,
            hub: &|| session_hub_snapshot(ctx.state),
            skills: &ctx.state.unified_skill_registry,
            mcp_manager: &ctx.state.mcp_manager,
            model: ctx.state.model.as_ref(),
            instructions: ctx.state.project_instructions.as_deref(),
            rules: &|| ctx.state.perm_manager.rules_summary(),
            inspection: &|| crate::tui::inspection::inspect_workbench(ctx.state),
            last_response: ctx.state.last_response.as_deref(),
            bottom_pane: ctx.bottom_pane,
            chat_widget: ctx.chat_widget,
            width: ctx.width,
        },
    ) {
        return result;
    }

    match resolved {
        // ── Exit ────────────────────────────────────────────────────
        "/exit" => SlashResult::Exit,
        "/stop" => {
            ctx.show_info("No active run to stop.".to_string());
            SlashResult::Handled
        }

        // ── Help ────────────────────────────────────────────────────
        "/help" => {
            open_help(args, ctx.bottom_pane, ctx.chat_widget);
            SlashResult::Handled
        }

        // ── Auth forms (inline TUI card instead of dropping out to
        //    bare-terminal prompts that looked disjoint and stole keys) ─
        "/login" => SlashResult::Authenticate { register: false },
        "/register" => SlashResult::Authenticate { register: true },

        // ── Model ───────────────────────────────────────────────────
        //
        // Forms:
        //   /model                   → open the picker (legacy default)
        //   /model list              → explicit alias for the picker
        //   /model info              → details panel for current model
        //   /model clear             → clear the active model selection
        //   /model <name>            → direct switch to <name>
        //
        // There is intentionally no `/model set <name>` — the
        // direct-name form is already the shortest path, and
        // having `set` as a second way to express the same thing
        // just clutters the subcommand popup.
        "/model" => {
            let trimmed = args.trim();
            if trimmed.is_empty() || trimmed == "list" {
                return open_model_picker(ctx).await;
            }
            let (sub, _) = split_sub(trimmed);
            match sub {
                "add" => {
                    crate::tui::model_setup::sources(ctx.bottom_pane);
                    SlashResult::Handled
                }
                "manage" => {
                    crate::tui::model_setup::open(
                        ctx.bottom_pane,
                        crate::tui::model_setup::Action::Manage,
                    );
                    SlashResult::Handled
                }
                "clear" => handle_model_clear(ctx).await,
                // Everything else is the `/model <name>` shorthand.
                _ => {
                    handle_model_set(ctx, trimmed);
                    SlashResult::Handled
                }
            }
        }

        "/work" => match work_command_route(args) {
            WorkCommandRoute::Catalog | WorkCommandRoute::Execution | WorkCommandRoute::Tasks => {
                unreachable!("read-only Work actions are dispatched above")
            }
            WorkCommandRoute::MissingGoal => {
                ctx.show_error("Add a goal, e.g. /work start Fix the flaky API test".into());
                SlashResult::Handled
            }
            WorkCommandRoute::Start(goal) => {
                ctx.show_response("Starting tracked Work…".to_string());
                SlashResult::StartWork(Box::new(WorkStartRequest {
                    api: ctx.api.clone(),
                    profile: ctx.profile.map(str::to_owned),
                    session_id: ctx
                        .state
                        .session_id
                        .as_deref()
                        .filter(|session_id| !session_id.is_empty())
                        .map(str::to_owned),
                    attachment_epoch: ctx.state.session_attachment_epoch,
                    goal,
                }))
            }
            WorkCommandRoute::Continue { work_id, message } => {
                let operation_id = uuid::Uuid::now_v7().simple().to_string();
                let request_id = format!("tui-work-turn-{operation_id}");
                let attachment_request_id = format!("tui-work-attach-{operation_id}");
                ctx.pending_work_retries.insert(
                    request_id.clone(),
                    PendingWorkContinue {
                        work_id: work_id.clone(),
                        branch_id: None,
                        message: message.clone(),
                        request_id: request_id.clone(),
                        attachment_request_id: attachment_request_id.clone(),
                    },
                );
                ctx.show_response("Continuing Work…".to_string());
                SlashResult::background_read(SlashBackgroundRead::WorkContinue {
                    recovering: false,
                    api: ctx.api.clone(),
                    profile: ctx.profile.map(str::to_owned),
                    work_id,
                    branch_id: None,
                    message,
                    client_id: ctx.client_id.to_owned(),
                    request_id,
                    attachment_request_id,
                })
            }
            WorkCommandRoute::Retry(request_id) => {
                let Some(pending) = ctx.pending_work_retries.get(&request_id).cloned() else {
                    ctx.show_error(format!(
                        "No pending Work request `{request_id}`. Open `/work` to inspect the current state."
                    ));
                    return SlashResult::Handled;
                };
                ctx.show_response(format!("Retrying Work request {request_id}…"));
                SlashResult::background_read(SlashBackgroundRead::WorkContinue {
                    recovering: true,
                    api: ctx.api.clone(),
                    profile: ctx.profile.map(str::to_owned),
                    work_id: pending.work_id,
                    branch_id: pending.branch_id,
                    message: pending.message,
                    client_id: ctx.client_id.to_owned(),
                    request_id: pending.request_id,
                    attachment_request_id: pending.attachment_request_id,
                })
            }
            WorkCommandRoute::MissingContinueInput => {
                ctx.show_error("Usage: /work continue <work-id> <message>".to_string());
                SlashResult::Handled
            }
            WorkCommandRoute::MissingRetryInput => {
                ctx.show_error("Usage: /work retry <request-id>".to_string());
                SlashResult::Handled
            }
            WorkCommandRoute::Unsupported => {
                ctx.show_error(
                    "Use /work to browse saved Work or /work start <goal> to begin.".into(),
                );
                SlashResult::Handled
            }
        },

        "/tasks" => match background_tasks_command_route(args) {
            BackgroundTasksCommandRoute::Open => SlashResult::OpenBackgroundTasks,
            BackgroundTasksCommandRoute::Unsupported => {
                ctx.show_error("Usage: /tasks".to_string());
                SlashResult::Handled
            }
        },

        "/messages" if args.trim().is_empty() => {
            ctx.bottom_pane.open_message_recovery();
            SlashResult::Handled
        }
        "/messages" => {
            ctx.show_error("Usage: /messages".to_string());
            SlashResult::Handled
        }

        "/agent" if matches!(args.trim(), "" | "list") => {
            if !crate::tui::agent_view::open_agents_view(ctx.chat_widget, ctx.bottom_pane) {
                ctx.show_info(
                    "No agent runs yet. Active and recent delegated work will appear here."
                        .to_string(),
                );
            }
            SlashResult::Handled
        }

        "/agent" => {
            ctx.show_error(
                "Usage: /agent [list] — select an agent in the workbench to inspect, guide, pause, resume, or stop it."
                    .to_string(),
            );
            SlashResult::Handled
        }

        // ── Stats ───────────────────────────────────────────────────
        "/stats" => stats_command(
            args,
            StatsSource::Idle(ctx.state),
            ctx.bottom_pane,
            ctx.chat_widget,
        )
        .map_or(SlashResult::Handled, SlashResult::background_read),

        "/skill" => SlashResult::RefreshSkills,

        // ── Allow / permission mode ─────────────────────────────────
        "/allow" => {
            use crate::cli::permission_command::{
                PERMISSION_COMMAND_USAGE, PermissionCommandAction, parse_permission_command,
            };

            match parse_permission_command(args) {
                PermissionCommandAction::ChooseMode => {
                    ctx.bottom_pane
                        .push_view(Box::new(build_permission_mode_picker(
                            ctx.state.perm_manager.mode(),
                        )));
                    SlashResult::Handled
                }
                PermissionCommandAction::SetMode(mode) => {
                    if permission_mode_requires_confirmation(mode) {
                        ctx.bottom_pane
                            .push_view(Box::new(build_permission_mode_confirmation(mode)));
                    } else {
                        ctx.state.perm_manager.set_mode(mode);
                        crate::cli::plan::plan_lifecycle::clear_pending_local_plan_entry_if_inactive(
                            ctx.state,
                        );
                        ctx.show_response(permission_mode_feedback(mode));
                    }
                    SlashResult::Handled
                }
                PermissionCommandAction::ShowRules | PermissionCommandAction::ShowTrace => {
                    unreachable!("read-only permission panel")
                }
                PermissionCommandAction::TrustWorkspace => {
                    match ctx.state.perm_manager.trust_workspace() {
                        Ok(message) => ctx.show_response(message),
                        Err(err) => {
                            ctx.show_error(format!("Failed to trust workspace: {err}"));
                        }
                    }
                    SlashResult::Handled
                }
                PermissionCommandAction::UntrustWorkspace => {
                    match ctx.state.perm_manager.untrust_workspace() {
                        Ok(message) => ctx.show_response(message),
                        Err(err) => {
                            ctx.show_error(format!("Failed to mark workspace untrusted: {err}"));
                        }
                    }
                    SlashResult::Handled
                }
                PermissionCommandAction::ExportTrace(path) => {
                    let lines = astra_turn_core::permission::audit::snapshot_redacted_jsonl_lines();
                    match export_permission_trace(std::path::Path::new(path), &lines).await {
                        Ok(0) => ctx.show_info(
                            "No permission events to export. The destination was left unchanged."
                                .into(),
                        ),
                        Ok(count) => ctx.show_response(format!(
                            "Permission trace exported to {path} ({count} redacted events)."
                        )),
                        Err(err) => {
                            ctx.show_error(format!("Failed to export permission trace: {err}"))
                        }
                    }
                    SlashResult::Handled
                }
                PermissionCommandAction::MissingTraceExport => {
                    ctx.show_error("Usage: /allow trace --export <path>".into());
                    SlashResult::Handled
                }
                PermissionCommandAction::Unknown(args) => {
                    ctx.show_error(format!(
                        "Unknown mode '{args}'. Use: {PERMISSION_COMMAND_USAGE}"
                    ));
                    SlashResult::Handled
                }
            }
        }

        // ── State commands → with_restored (share full logic with non-TUI) ──
        "/clear" => {
            if !args.trim().is_empty() {
                ctx.show_error("Usage: /clear".into());
                return SlashResult::Handled;
            }
            if !ctx
                .bottom_pane
                .can_park_editors_for(None, ctx.state.session_attachment_epoch)
            {
                ctx.show_error("Could not start a new session. Wait for pending messages, or review the open draft or press Alt+U to copy or discard it.".into());
                return SlashResult::Handled;
            }
            let Some(token) =
                crate::cli::session::session_runtime::fresh_access_token(ctx.api, ctx.profile)
                    .await
            else {
                ctx.show_error("Not logged in. Use /login.".into());
                return SlashResult::Handled;
            };
            match crate::cli::slash::slash_state::start_fresh_session(ctx.api, &token, ctx.state)
                .await
            {
                Ok(session_id) => {
                    crate::tui::terminal::set_session_title(None);
                    ctx.show_response(format!("Started new session {session_id}"));
                    SlashResult::Handled
                }
                Err(error) => {
                    ctx.show_error(format!("Could not start a new session: {error}"));
                    SlashResult::Handled
                }
            }
        }

        // ── Explain ─────────────────────────────────────────────────
        "/explain" => {
            let command = match explain_command_for_command(args) {
                Ok(command) => command,
                Err(error) => {
                    ctx.show_error(error);
                    return SlashResult::Handled;
                }
            };
            if let Some(mode) = command.mode {
                ctx.state.set_explain_mode(mode);
                ctx.chat_widget
                    .set_explain_verbose(matches!(mode, ExplainMode::Verbose));
            }
            if let Some(format) = command.report_format {
                ctx.state.set_explain_report_format_override(format);
                ctx.chat_widget.set_explain_report_format(format);
            }
            let format = ctx.state.runtime_config.explain.effective_report_format();
            let message = match ctx.state.explain {
                ExplainMode::Off => "Explain off · no report for subsequent turns".to_string(),
                ExplainMode::On => format!("Explain on · report after each turn ({format})"),
                ExplainMode::Verbose => {
                    format!("Explain verbose · detailed report after each turn ({format})")
                }
            };
            ctx.show_response(message);
            SlashResult::Handled
        }

        // ── Reflect (TUI-native) ───────────────────────────────────
        //
        // Reflection is a read-only evidence surface. It shares the exact
        // local-first/server-fallback operation with line mode, then presents
        // its provenance and proposals in a scrollable workbench panel.
        "/reflect" => handle_reflect_dispatch(args, ctx),

        // ── Context panel (TUI-native) ──────────────────────────────
        //
        // Only two forms are supported:
        //   `/context`            → open the TUI panel
        //   `/context dump [path]` → write a JSON snapshot to disk
        //
        // Earlier iterations fell through to a rustyline-style
        // `breakdown`/`explain`/`cognition` printer, but those just
        // duplicate what the panel shows.  Anything else now gets
        // a short error that points the user at the two valid forms.
        "/context" => {
            let args_trim = args.trim();
            if let Some(path) = context_dump_argument(args_trim) {
                return handle_context_dump(path, ctx);
            }
            if !args_trim.is_empty() {
                ctx.show_info(CONTEXT_USAGE_MESSAGE.into());
                return SlashResult::Handled;
            }
            use crate::tui::context_panel::ContextSnapshot;
            use crate::tui::context_panel::model::SessionSummary;

            // Collect human-readable previews the trace doesn't carry:
            // per-turn transcript snippets and already-observed process
            // state. Slash dispatch runs on the UI event path, so it must
            // not probe the filesystem or walk a git repository here.
            let mut snap = ContextSnapshot::default();
            snap.model = ctx.state.model.as_deref();
            (snap.cwd, snap.git_branch) = context_environment_from_footer(&ctx.bottom_pane.footer);

            snap.selected_skills = ctx
                .state
                .last_turn_event
                .as_ref()
                .and_then(|event| event.selected_skills.clone())
                .unwrap_or_default();

            // Build the Session summary from SessionState.
            // All fields are cheap reads — no I/O, no extra locks.
            snap.session = Some(SessionSummary {
                session_id: ctx.state.session_id.clone().unwrap_or_default(),
                turn: ctx.state.turn,
                model: ctx.state.model.as_deref().map(str::to_string),
                total_cost: ctx.state.total_session_cost,
                prompt_tokens: ctx.state.total_prompt_tokens,
                completion_tokens: ctx.state.total_completion_tokens,
                cache_read_tokens: ctx.state.total_cache_read_tokens,
                cache_creation_tokens: ctx.state.total_cache_creation_tokens,
                canonical_conversation: ctx.state.active_conversation.as_ref().map(
                    |conversation| {
                        crate::tui::context_panel::model::CanonicalConversationEvidence {
                            cursor: conversation.cursor().clone(),
                            source: conversation.source(),
                        }
                    },
                ),
                request_context: request_context(false, &ctx.bottom_pane.footer),
                continuation_anchor: ctx.state.continuation_anchor.clone(),
                queued_message: ctx.state.queued_message.clone(),
                diagnostics_context: ctx.state.diagnostics_context.clone(),
                read_activity: Default::default(),
            });

            let breakdown = context_breakdown_for_panel(
                ctx.state,
                &mut snap,
                ctx.bottom_pane.footer.recovered_request_context,
            );
            context_read(breakdown, ctx.state.session_id.as_deref(), ctx.chat_widget)
        }

        // ── Explicit context compaction ────────────────────────────
        //
        // `/compact` is deliberately a typed Server action. It must never be
        // projected as a normal user message (or as the model-facing
        // `compress_context` tool), because only the Server owns the canonical
        // conversation rewrite.
        "/compact" => {
            if !args.trim().is_empty() {
                ctx.show_error("Usage: /compact (this command takes no arguments)".into());
                return SlashResult::Handled;
            }
            // The active loop rejects compaction before queuing input.
            // This idle dispatcher also shows "Sending" for local actions.
            let Some(session_id) = ctx
                .state
                .session_id
                .as_deref()
                .filter(|session_id| !session_id.trim().is_empty())
                .map(str::to_owned)
            else {
                ctx.show_error(
                    "There is no bound Server session to compact. Send a message first or use `/resume`."
                        .into(),
                );
                return SlashResult::Handled;
            };

            let owner = crate::cli::cli_config::cli_utils::cli_owner_auth_snapshot();
            let Some(auth) =
                crate::cli::session::session_runtime::capture_presented_auth(ctx.profile, &owner)
            else {
                ctx.show_error("Sign in with `/login` before compacting this session.".into());
                return SlashResult::Handled;
            };

            let attached_session_cursor = match ctx.state.server_resume_attachment.as_ref() {
                None => None,
                Some((cursor, epoch))
                    if *epoch == ctx.state.session_attachment_epoch
                        && cursor.session_id == session_id =>
                {
                    Some(cursor.clone())
                }
                Some(_) => {
                    ctx.show_error(
                        "The Server session attachment is stale. Use `/resume` before compacting it."
                            .into(),
                    );
                    return SlashResult::Handled;
                }
            };
            let request = compact_request(ctx.state, attached_session_cursor);
            ctx.show_response("Compacting context…".into());
            SlashResult::background_read(SlashBackgroundRead::Compact {
                api: ctx.api.clone().without_bearer_provider(),
                auth: Box::new(auth),
                owner: Box::new(owner),
                request,
                journal: ctx
                    .state
                    .journal
                    .as_ref()
                    .filter(|writer| writer.session_id() == session_id)
                    .cloned()
                    .map(Box::new),
                session_id,
                attachment_epoch: ctx.state.session_attachment_epoch,
            })
        }

        // ── Session display name ─────────────────────────────────────
        "/rename" => {
            let has_session = ctx.state.session_id.is_some();
            match crate::cli::slash::slash_session::rename_session(ctx.state, args) {
                Ok(name) => {
                    crate::tui::terminal::set_session_title(Some(&name));
                    let message = if has_session {
                        format!("Renamed session to {name}")
                    } else {
                        format!("Named new session {name}")
                    };
                    ctx.show_response(message);
                }
                Err(error) => ctx.show_error(error),
            }
            SlashResult::Handled
        }

        // ── Resume picker (TUI-native) ──────────────────────────────
        "/resume" => match resume_session_id(args) {
            Ok(Some(session_id)) => {
                if !ctx
                    .bottom_pane
                    .can_park_editors_for(Some(session_id), ctx.state.session_attachment_epoch)
                {
                    ctx.show_error("Could not switch sessions. Wait for pending messages, or review the open draft or press Alt+U to copy or discard it.".into());
                    return SlashResult::Handled;
                }
                match crate::cli::slash::slash_session::restore_session_into_state(
                    session_id,
                    ctx.profile,
                    ctx.api,
                    ctx.state,
                )
                .await
                {
                    Ok(()) => {
                        crate::tui::terminal::set_session_title(ctx.state.session_name.as_deref());
                        ctx.show_response(format!("Resumed session {session_id}"));
                    }
                    Err(error) => ctx.show_error(format!("Could not resume session: {error}")),
                }
                SlashResult::Handled
            }
            Ok(None) => {
                ctx.show_response("Loading previous sessions…".into());
                SlashResult::background_read(SlashBackgroundRead::ResumePicker)
            }
            Err(error) => {
                ctx.show_error(error);
                SlashResult::Handled
            }
        },

        // ── Session ─────────────────────────────────────────────────
        //
        // The default hub and native subcommands cover interactive usage.
        // Diagnostic subs (cleanup /
        // drift / errors / trace / verify / adaptive / switch) used
        // to live here too, but they duplicate functionality that
        // already exists elsewhere (diag tooling, /resume for
        // switch). Unsupported subcommands are rejected by this
        // native dispatcher; there is no console fallback.
        //
        //   /session                 → session hub (current overview)
        //   /session list            → session picker
        //   /session history [id]    → conversation history
        //   /session status          → check the current session before sending
        //   /session analyze [id]    → counter-only diagnostics
        //   /session export [id]     → write markdown, echo path
        //   /session save            → save the current cloud continuation
        //   everything else          → explain the available workbench action
        "/session" => {
            let trimmed = args.trim();
            let (sub, rest) = split_sub(trimmed);
            match sub {
                "status" if rest == "details" => {
                    ctx.chat_widget
                        .commit_system(last_turn_details_cell(ctx.state));
                    SlashResult::Handled
                }
                "history" => match resolve_session_arg(ctx, rest) {
                    Some(session_id) => SlashResult::OpenRootTranscript {
                        session_id: Some(session_id),
                    },
                    None => SlashResult::Handled,
                },
                "export" => handle_session_export_view(ctx, rest).await,
                "save" => {
                    if !rest.is_empty() {
                        ctx.show_error("Usage: /session save".into());
                        return SlashResult::Handled;
                    }
                    let Some(session_id) = resolve_session_arg(ctx, "") else {
                        return SlashResult::Handled;
                    };
                    if let Err(error) =
                        crate::cli::cli_config::cli_utils::validate_cli_session_id(&session_id)
                    {
                        ctx.show_error(error);
                        return SlashResult::Handled;
                    }
                    let owner = crate::cli::cli_config::cli_utils::cli_owner_auth_snapshot();
                    let Some(auth) = crate::cli::session::session_runtime::capture_presented_auth(
                        ctx.profile,
                        &owner,
                    ) else {
                        ctx.show_error("Sign in with /login to save a cloud continuation.".into());
                        return SlashResult::Handled;
                    };
                    ctx.show_response("Saving cloud continuation…".into());
                    SlashResult::background_read(SlashBackgroundRead::SaveSessionContinuation {
                        api: ctx.api.clone().without_bearer_provider(),
                        auth: Box::new(auth),
                        session_id,
                    })
                }
                _ => {
                    ctx.show_error(
                        "Unknown session action. Type /session and a space to browse actions."
                            .to_string(),
                    );
                    SlashResult::Handled
                }
            }
        }

        "/info" => {
            if args.is_empty() {
                let view = system_info_view(
                    &session_hub_snapshot(ctx.state),
                    &ctx.bottom_pane.footer,
                    ctx.width,
                    false,
                );
                ctx.bottom_pane.push_view(Box::new(view));
            } else {
                ctx.show_error("Usage: /info".into());
            }
            SlashResult::Handled
        }

        // ── History — canonical transcript workspace ─────────────────
        // `/history` used to open a second, in-memory `(user, assistant)`
        // list. That view silently omitted tools, reasoning, compacted turns,
        // delegated runs and server history. One conversation must have one
        // browser and one source-selection contract, so this command is now a
        // discoverable alias for the same workspace as Ctrl+O.
        "/history" => match history_command_route(args) {
            HistoryCommandRoute::Transcript => SlashResult::OpenRootTranscript { session_id: None },
            HistoryCommandRoute::Unsupported => {
                ctx.show_error(
                    "Usage: /history — open the transcript, then press / to search.".into(),
                );
                SlashResult::Handled
            }
        },

        "/instructions" => {
            let action = if args == "off" {
                ProjectInstructionsAction::Disable
            } else {
                ProjectInstructionsAction::Reload
            };
            handle_view_result(
                ViewResult::Instructions(action),
                ctx.state,
                ctx.bottom_pane,
                ctx.chat_widget,
            );
            SlashResult::Handled
        }
        // ── /memory ─────────────────────────────────────────────────────
        "/memory" => match memory_command_route(args) {
            Ok(MemoryCommandRoute::Forget(args)) => {
                let owner = crate::cli::cli_config::cli_utils::cli_owner_auth_snapshot();
                let Some(auth) = crate::cli::session::session_runtime::capture_presented_auth(
                    ctx.profile,
                    &owner,
                ) else {
                    ctx.show_error("Sign in with /login to delete a memory.".into());
                    return SlashResult::Handled;
                };
                ctx.show_response(format!("Deleting memory {}…", args.memory_id));
                SlashResult::background_read(SlashBackgroundRead::MemoryForget {
                    api: ctx.api.clone().without_bearer_provider(),
                    auth: Box::new(auth),
                    owner: Box::new(owner),
                    args,
                })
            }

            _ => SlashResult::Handled,
        },

        // A native registry entry without a dispatcher is a product bug. It
        // must never fall through into a user prompt or a terminal handoff.
        _ => {
            ctx.show_error(format!(
                "Command `{resolved}` is registered but has no workbench action."
            ));
            SlashResult::Handled
        }
    }
}

fn request_context(
    during_turn: bool,
    footer: &crate::tui::bottom_pane::footer::Footer,
) -> Option<crate::tui::context_panel::model::RequestContextEvidence> {
    use crate::tui::context_panel::model::{RequestContextEvidence, RequestContextScope};
    footer.context_window.map(|usage| {
        let scope = if during_turn && footer.context_window_is_previous() {
            RequestContextScope::PreviousRequestWhileAssembling
        } else if during_turn {
            RequestContextScope::CurrentRequest
        } else {
            RequestContextScope::LastCompletedRequest
        };
        RequestContextEvidence {
            usage,
            scope,
            raw_window_tokens: footer.raw_context_window_tokens,
            token_usage: footer.request_token_usage,
        }
    })
}

/// The active turn can supply live request occupancy and visible conversation,
/// but not its in-progress assembly trace. Never substitute a previous trace.
fn active_context_panel(ctx: &mut PanelContext<'_>) -> SlashResult {
    use crate::tui::context_panel::{ContextBreakdown, ContextSnapshot, model::SessionSummary};
    let session = (ctx.hub)();
    let (cwd, git_branch) = context_environment_from_footer(&ctx.bottom_pane.footer);
    let model = ctx.model.map(std::ops::Deref::deref);
    let snapshot = ContextSnapshot {
        model,
        cwd,
        git_branch,
        session: Some(SessionSummary {
            session_id: session.session_id,
            turn: session.turn,
            model: model.map(str::to_owned),
            total_cost: session.total_cost,
            prompt_tokens: session.prompt_tokens,
            completion_tokens: session.completion_tokens,
            cache_read_tokens: session.cache_read_tokens,
            cache_creation_tokens: session.cache_creation_tokens,
            canonical_conversation: None,
            request_context: request_context(true, &ctx.bottom_pane.footer),
            continuation_anchor: None,
            queued_message: None,
            diagnostics_context: None,
            read_activity: Default::default(),
        }),
        ..Default::default()
    };
    context_read(
        ContextBreakdown::from_snapshot_without_trace(&snapshot),
        ctx.session_id,
        ctx.chat_widget,
    )
}

fn context_read(
    breakdown: crate::tui::context_panel::ContextBreakdown,
    session_id: Option<&str>,
    chat: &crate::tui::chat_widget::ChatWidget,
) -> SlashResult {
    use crate::tui::context_panel::model::HistoryEvidenceSource;
    // A local transcript is a fallback only. Never pair it with actual
    // admission records by ordinal. The worker owns all body extraction.
    let history =
        if breakdown.history.evidence_source == HistoryEvidenceSource::LocalVisibleConversation {
            chat.history().to_vec()
        } else {
            Vec::new()
        };
    SlashResult::background_read(SlashBackgroundRead::Context {
        history,
        breakdown: Box::new(breakdown),
        session_id: session_id.filter(|id| !id.is_empty()).map(str::to_owned),
        journal_dir_override: astra_services::session_journal::current_journal_dir_override(),
    })
}

/// Only the committed trace carries a local turn number. The observability
/// ring can supply historical diagnostics but cannot prove prompt freshness.
fn current_memory_prompt(
    state: &SessionState,
    recovered: bool,
) -> Option<&astra_turn_core::context_assembly_trace::SystemPromptBreakdown> {
    let cached = state.latest_context_assembly_trace.as_ref()?;
    (state.runtime_config.memory.enabled
        && !recovered
        && cached.local_turn == state.turn
        && state.session_id.as_deref() == Some(cached.trace.session_id.as_str()))
    .then_some(&cached.trace.system_prompt)
}

/// A local command can finish without committing a new provider request.
/// Never print the previous command's receipt again in that case.
pub(super) fn new_organization_summary(
    state: &SessionState,
    recovered: bool,
    previous_turn: Option<&str>,
) -> Option<String> {
    let cached = state.latest_context_assembly_trace.as_ref()?;
    if previous_turn == Some(cached.trace.turn_id.as_str()) {
        return None;
    }
    let prompt = current_memory_prompt(state, recovered)?;
    crate::tui::context_panel::model::organization_scope(prompt)
}

/// Build `/context` from the same committed trace that session recovery and
/// `/inspect` use. Streaming/server paths may commit a trace into
/// `SessionState` without mirroring it into the local observability ring, so
/// treating that ring as the only source makes a completed turn appear to
/// have no context. The ring remains a fallback for older local traces and
/// retains cross-turn compaction history.
fn context_breakdown_for_panel(
    state: &SessionState,
    snapshot: &mut crate::tui::context_panel::ContextSnapshot<'_>,
    recovered_request: bool,
) -> crate::tui::context_panel::ContextBreakdown {
    use crate::tui::context_panel::ContextBreakdown;

    if let Some(session) = state.observability_session.as_ref() {
        let guard = astra_core::sync_poison::recover_rwlock_read(session);
        // Pull session-level compaction history into the snapshot so the
        // Compaction section shows all past events, not just the latest turn.
        snapshot.compressed_turns = guard.compressed_turns.clone();
    }

    // Reconnect can settle a later provider request without recovering that
    // request's composition. Do not present the earlier live trace as current.
    if recovered_request {
        return ContextBreakdown::from_snapshot_without_trace(snapshot);
    }
    if let Some(trace) = state.latest_context_assembly_trace.as_ref() {
        return ContextBreakdown::from_trace_with(
            &trace.trace,
            snapshot,
            current_memory_prompt(state, recovered_request),
        );
    }

    let Some(session) = state.observability_session.as_ref() else {
        return ContextBreakdown::from_snapshot_without_trace(snapshot);
    };
    let guard = astra_core::sync_poison::recover_rwlock_read(session);
    guard
        .context_traces
        .last()
        .map(|trace| ContextBreakdown::from_trace_with(trace, snapshot, None))
        .unwrap_or_else(|| ContextBreakdown::from_snapshot_without_trace(snapshot))
}

pub(crate) fn build_permission_mode_picker(
    current: crate::cli::permission_manager::PermissionMode,
) -> ListSelectionView {
    use crate::cli::permission_command::{PermissionCommandAction, parse_permission_command};
    let command =
        command_registry::resolve_command_meta("/allow").expect("registered permission command");
    let (items, results) = command
        .visible_tui_subcommands()
        .iter()
        .filter_map(|&(token, description)| {
            let PermissionCommandAction::SetMode(mode) = parse_permission_command(token) else {
                return None;
            };
            Some((
                SelectionItem {
                    name: mode.chip_text().into(),
                    description: Some(description.into()),
                    is_current: current == mode,
                },
                ViewResult::Permission(mode),
            ))
        })
        .unzip();
    ListSelectionView::new(items, Some("Tool permissions · /plan starts a plan".into()))
        .with_command("/allow")
        .with_results(results)
        .with_footer_hint("Enter choose · Esc keep current · /allow rules")
}

pub(crate) fn build_permission_mode_confirmation(
    mode: crate::cli::permission_manager::PermissionMode,
) -> ListSelectionView {
    debug_assert!(permission_mode_requires_confirmation(mode));
    ListSelectionView::new(
        vec![
            SelectionItem {
                name: "Keep current permissions".into(),
                description: Some("No policy change".into()),
                is_current: true,
            },
            SelectionItem {
                name: "Use Bypass".into(),
                description: Some(
                    "Skip prompts. Mandatory safety and policy checks still apply.".into(),
                ),
                is_current: false,
            },
        ],
        Some("Confirm Bypass permission mode".into()),
    )
    .with_command("/allow bypass")
    .with_results(vec![
        ViewResult::PermissionConfirmation {
            mode,
            confirmed: false,
        },
        ViewResult::PermissionConfirmation {
            mode,
            confirmed: true,
        },
    ])
    .with_footer_hint("Enter confirm · Esc keep current permissions")
}

pub(crate) fn permission_mode_requires_confirmation(
    mode: crate::cli::permission_manager::PermissionMode,
) -> bool {
    matches!(mode, crate::cli::permission_manager::PermissionMode::Bypass)
}

pub(crate) fn permission_mode_feedback(
    mode: crate::cli::permission_manager::PermissionMode,
) -> String {
    crate::cli::permission_command::permission_mode_feedback(mode)
}

pub(crate) fn next_permission_mode_for_cycle(
    current: crate::cli::permission_manager::PermissionMode,
) -> crate::cli::permission_manager::PermissionMode {
    crate::cli::permission_command::next_permission_mode_for_cycle(current)
}

pub(crate) fn apply_permission_mode_selection(
    state: &mut SessionState,
    bottom_pane: &mut BottomPane,
    chat_widget: &mut crate::tui::chat_widget::ChatWidget,
    mode: crate::cli::permission_manager::PermissionMode,
) {
    // Applying a mode is the ownership boundary for any active-turn staged
    // intent. Clear both the queue and its status-line projection before
    // publishing the new live policy so one frame cannot show stale pending
    // state after settlement.
    bottom_pane.clear_staged_permission_mode();
    state.perm_manager.set_mode(mode);
    crate::cli::plan::plan_lifecycle::clear_pending_local_plan_entry_if_inactive(state);
    let released = bottom_pane.reevaluate_approvals_for_mode(mode);
    chat_widget.commit_system(SystemCell::response(permission_mode_feedback(mode)));
    if released > 0 {
        chat_widget.commit_system(SystemCell::response(format!(
            "{released} pending approval(s) resolved by the selected permission mode"
        )));
    }
}

fn apply_or_confirm_permission_mode_selection(
    state: &mut SessionState,
    bottom_pane: &mut BottomPane,
    chat_widget: &mut crate::tui::chat_widget::ChatWidget,
    mode: crate::cli::permission_manager::PermissionMode,
) {
    if permission_mode_requires_confirmation(mode) {
        bottom_pane.push_view(Box::new(build_permission_mode_confirmation(mode)));
    } else {
        apply_permission_mode_selection(state, bottom_pane, chat_widget, mode);
    }
}

fn resume_session_id(args: &str) -> Result<Option<&str>, String> {
    let session_id = args.trim();
    if session_id.is_empty() {
        return Ok(None);
    }
    crate::cli::cli_config::cli_utils::validate_cli_session_id(session_id)?;
    Ok(Some(session_id))
}

pub(super) fn memory_picker(title: &str, action: Option<&str>) -> ListSelectionView {
    let mut items = Vec::new();
    let mut results = Vec::new();
    let mut add = |name: &str, hint: &str, command: String| {
        items.push(SelectionItem {
            name: name.into(),
            description: Some(hint.into()),
            is_current: false,
        });
        results.push(ViewResult::InsertCommand(command));
    };
    if action.is_none() {
        add(
            "Search",
            "Find saved memories by topic",
            "/memory search".into(),
        );
        add(
            "Organize this chat",
            "Compare recent decisions with saved notes and save changes",
            "/memory organize".into(),
        );
        add(
            "Last prompt",
            "See saved notes and earlier memory results in the last model request",
            "/memory context".into(),
        );
        add("All memories", "Browse every type", "/memory list".into());
    }
    for &kind in astra_prompts::memory_types::SUPPORTED_MEMORIA_TYPES {
        let hint = match kind {
            "profile" => "Your preferences and defaults",
            "semantic" => "Facts and project decisions",
            "procedural" => "Workflows and conventions",
            "episodic" => "Past events and outcomes",
            "working" => "Session notes",
            _ => "",
        };
        add(
            kind,
            hint,
            format!("/memory {} --type {kind}", action.unwrap_or("list")),
        );
    }
    ListSelectionView::new(items, Some(title.into()))
        .with_command("/memory")
        .with_results(results)
        .with_footer_hint("↑↓ select · Enter fill command · Esc cancel · Type to filter")
}

/// A historical preview never authorizes a fresh read. Selecting a row
/// prepares the normal show command, which rechecks the current grant.
fn memory_context_picker(state: &SessionState, recovered: bool) -> ListSelectionView {
    if !state.runtime_config.memory.enabled {
        return ListSelectionView::new(
            vec![SelectionItem {
                name: "Open settings".into(),
                description: Some("Search for memory.enabled to turn it on".into()),
                is_current: false,
            }],
            Some("Memory is off · Saved notes are kept".into()),
        )
        .with_command("/memory context")
        .with_results(vec![ViewResult::InsertCommand("/config".into())]);
    }
    let Some(prompt) = current_memory_prompt(state, recovered) else {
        return memory_picker("No prompt record for this turn · Browse saved notes", None);
    };
    let Some(notes) = prompt.admitted_memories() else {
        return memory_picker(
            "Memory details unavailable for this prompt · Browse saved notes",
            None,
        );
    };
    let mut items = Vec::new();
    let mut results = Vec::new();
    for note in notes {
        if !astra_prompts::memory_types::SUPPORTED_MEMORIA_TYPES
            .contains(&note.memory_type.as_str())
            || astra_memoria::validate_memory_id(&note.memory_id).is_err()
        {
            continue;
        }
        items.push(SelectionItem {
            name: note.content_preview.replace(char::is_control, " "),
            description: Some(format!(
                "{}{} · ~{} tokens",
                note.memory_type,
                if note.is_topic {
                    " · Topic preview"
                } else {
                    ""
                },
                note.tokens
            )),
            is_current: false,
        });
        results.push(ViewResult::InsertCommand(format!(
            "/memory show -- {}",
            shell_words::quote(&note.memory_id)
        )));
    }
    let available = items.len();
    // Historical references are separate from the current authorized index.
    // Enter still prepares an explicit read, which rechecks access.
    for id in &prompt.memory_history.ids {
        if notes.iter().any(|note| note.memory_id == *id)
            || astra_memoria::validate_memory_id(id).is_err()
        {
            continue;
        }
        items.push(SelectionItem {
            name: format!("Earlier tool result · {id}"),
            description: Some("Check the current saved note".into()),
            is_current: false,
        });
        results.push(ViewResult::InsertCommand(format!(
            "/memory show -- {}",
            shell_words::quote(id)
        )));
    }
    let summary = crate::tui::context_panel::model::memory_prompt_summary(prompt);
    let title = if prompt.memory_organization.is_some()
        || prompt.memory_opening_issue.is_some()
        || notes.is_empty()
    {
        format!("Last prompt · {summary}")
    } else if available != notes.len() {
        format!(
            "Last prompt · {available} of {} excerpts available",
            notes.len()
        )
    } else {
        format!(
            "Last prompt · {available} memory excerpt{} · {summary}",
            if available == 1 { "" } else { "s" }
        )
    };
    if items.is_empty() {
        return memory_picker(&title, None);
    }
    ListSelectionView::new(items, Some(title))
        .with_command("/memory context")
        .with_stacked_descriptions()
        .with_results(results)
        .with_tab_result(ViewResult::MemoryActions)
        .with_footer_hint("Enter prepare /memory show · Tab actions · Type to filter · Esc close")
}

pub(crate) fn memory_detail_view(
    memory: &serde_json::Value,
    parent: Option<&str>,
) -> crate::tui::bottom_pane::info_view::InfoView {
    use ratatui::{
        style::Style,
        text::{Line, Span},
    };
    let theme = crate::tui::theme::current();
    use crate::cli::slash::slash_memory::{memory_body, memory_metadata};
    let mut body: Vec<_> = memory_body(memory)
        .map(|line| Line::styled(line, Style::default().fg(theme.fg)))
        .collect();
    body.push(Line::default());
    for (label, value) in memory_metadata(memory) {
        body.push(Line::from(vec![
            Span::styled(format!("{label}: "), Style::default().fg(theme.accent)),
            Span::styled(value, Style::default().fg(theme.dim)),
        ]));
    }
    let view = crate::tui::bottom_pane::info_view::InfoView::new("Memory detail".into(), body)
        .with_command("/memory show");
    let view = match crate::cli::slash::slash_memory::memory_result_id(memory) {
        Some(id) => view.with_memory_id(id),
        _ => view,
    };
    match parent {
        Some(parent) => view.with_reopen(parent),
        None => view,
    }
}

pub(crate) fn handle_display_view_result(result: ViewResult, bottom_pane: &mut BottomPane) {
    match result {
        ViewResult::MemoryActions => {
            bottom_pane.push_view(Box::new(memory_picker("Memory · Actions and types", None)))
        }
        ViewResult::Memory(memory) => {
            bottom_pane.push_view(Box::new(memory_detail_view(
                &memory.memory,
                Some(&memory.reopen),
            )));
        }
        ViewResult::InsertCommand(command) => {
            bottom_pane.start_composer_draft(&format!("{command} "));
        }
        // History search is inline in ChatComposer and emits no ViewResult.
        _ => {}
    }
}

pub(super) fn show_instructions(text: Option<&str>, bottom_pane: &mut BottomPane) {
    use crate::tui::bottom_pane::info_view::InfoView;
    let (title, lines) = match text {
        Some(text) => (
            format!("Project Instructions ({} lines)", text.lines().count()),
            text.lines().map(|line| format!("  {line}")).collect(),
        ),
        None => (
            "Project Instructions".to_string(),
            vec![
                "No instructions loaded for this session.".into(),
                "Create .astra/instructions.md and use /instructions reload.".into(),
            ],
        ),
    };
    bottom_pane.push_view(Box::new(
        InfoView::from_plain(&title, lines)
            .with_reopen("/instructions")
            .with_command("/instructions show"),
    ));
}

pub(crate) fn handle_view_result(
    result: ViewResult,
    state: &mut SessionState,
    bottom_pane: &mut BottomPane,
    chat_widget: &mut crate::tui::chat_widget::ChatWidget,
) {
    match result {
        ViewResult::Instructions(ProjectInstructionsAction::Show) => {
            show_instructions(state.project_instructions.as_deref(), bottom_pane);
        }
        ViewResult::Instructions(ProjectInstructionsAction::Reload) => {
            if let Some(instructions) =
                crate::cli::project_instructions::discover_project_instructions()
            {
                let lines = instructions.lines().count();
                state.project_instructions = Some(instructions.into());
                chat_widget.commit_system(SystemCell::response(format!(
                    "Reloaded project instructions ({lines} lines)"
                )));
            } else {
                state.project_instructions = None;
                chat_widget.commit_system(SystemCell::info("No .astra/instructions.md found"));
            }
        }
        ViewResult::Instructions(ProjectInstructionsAction::Disable) => {
            state.project_instructions = None;
            chat_widget.commit_system(SystemCell::response(
                "Project instructions disabled for this session",
            ));
        }
        ViewResult::Permission(mode) => {
            apply_or_confirm_permission_mode_selection(state, bottom_pane, chat_widget, mode)
        }
        ViewResult::PermissionConfirmation {
            mode,
            confirmed: true,
        } => apply_permission_mode_selection(state, bottom_pane, chat_widget, mode),
        ViewResult::PermissionConfirmation {
            confirmed: false, ..
        } => {}
        result @ (ViewResult::Memory(_)
        | ViewResult::MemoryActions
        | ViewResult::InsertCommand(_)) => {
            handle_display_view_result(result, bottom_pane);
        }
        // These results have async or state-transition handling in the event
        // loop. Keeping them explicit prevents a future picker from silently
        // falling through based on its rendered label.
        ViewResult::Stats(_)
        | ViewResult::ModelSetup(_)
        | ViewResult::Login { .. }
        | ViewResult::Register { .. }
        | ViewResult::ConfigEdit { .. }
        | ViewResult::Model { .. }
        | ViewResult::ModelThinking { .. }
        | ViewResult::Session { .. }
        | ViewResult::WorkspaceTrust(_)
        | ViewResult::WorkCatalogNextPage { .. }
        | ViewResult::WorkSelection { .. }
        | ViewResult::WorkAction { .. } => {}
    }
}

async fn export_permission_trace(
    path: &std::path::Path,
    redacted: &[String],
) -> std::io::Result<usize> {
    if !redacted.is_empty() {
        let body = format!("{}\n", redacted.join("\n"));
        tokio::fs::write(path, body).await?;
    }
    Ok(redacted.len())
}

const STATS_PANELS: &[(&str, StatsPanel)] = &[
    ("overview", StatsPanel::Overview),
    ("history", StatsPanel::History),
    ("tools", StatsPanel::Tools),
    ("cost", StatsPanel::Cost),
    ("health", StatsPanel::Health),
    ("learn", StatsPanel::Learn),
];

fn stats_panel(token: &str) -> Option<StatsPanel> {
    STATS_PANELS
        .iter()
        .find_map(|&(name, panel)| (token == name).then_some(panel))
}

pub(super) fn stats_picker() -> ListSelectionView {
    let stats =
        command_registry::resolve_command_meta("/stats").expect("registered statistics command");
    let (items, results) = stats
        .visible_tui_subcommands()
        .iter()
        .map(|&(token, description)| {
            let panel = stats_panel(token).expect("registered statistics panel");
            let mut name = token.to_owned();
            if let Some(initial) = name.get_mut(..1) {
                initial.make_ascii_uppercase();
            }
            (
                SelectionItem {
                    name,
                    description: Some(description.into()),
                    is_current: false,
                },
                ViewResult::Stats(panel),
            )
        })
        .unzip();
    ListSelectionView::new(items, Some("Session statistics".into()))
        .with_results(results)
        .with_command("/stats")
}

type StatsRows = Vec<(&'static str, String)>;

/// Price and feedback projections need the live state, unlike journal reads.
/// Capture these bounded rows before the turn borrows the session.
pub(super) struct TurnStats {
    cost: StatsRows,
    feedback: StatsRows,
}

pub(super) fn turn_stats(state: &SessionState) -> TurnStats {
    TurnStats {
        cost: stats_cost_rows(state),
        feedback: session_learning_rows(state),
    }
}

pub(super) enum StatsSource<'a> {
    Idle(&'a SessionState),
    Active {
        snapshot: &'a SessionHubSnapshot,
        stats: &'a TurnStats,
        session_id: String,
        attachment_epoch: u64,
    },
}

pub(super) fn stats_command(
    args: &str,
    source: StatsSource<'_>,
    bottom_pane: &mut BottomPane,
    chat: &mut crate::tui::chat_widget::ChatWidget,
) -> Option<SlashBackgroundRead> {
    if args.is_empty() {
        bottom_pane.push_view(Box::new(stats_picker()));
    } else if let Some(panel) = stats_panel(args) {
        return Some(stats_read(panel, source));
    } else {
        chat.commit_concurrent_system(SystemCell::error(
            "Unknown statistics view. Use /stats to choose a view.",
        ));
    }
    None
}

pub(super) fn stats_read(panel: StatsPanel, source: StatsSource<'_>) -> SlashBackgroundRead {
    let (session_id, attachment_epoch, rows, at_turn_start) = match source {
        StatsSource::Idle(state) => {
            let rows = match panel {
                StatsPanel::Overview => {
                    let snapshot = session_hub_snapshot(state);
                    stats_overview_rows(&snapshot, &snapshot.session_id)
                }
                StatsPanel::Cost => stats_cost_rows(state),
                StatsPanel::Learn => session_learning_rows(state),
                _ => Vec::new(),
            };
            (
                state.session_id.clone().unwrap_or_default(),
                state.session_attachment_epoch,
                rows,
                false,
            )
        }
        StatsSource::Active {
            snapshot,
            stats,
            session_id,
            attachment_epoch,
        } => {
            // The first turn may bind its session after the counters were
            // captured. The validated live attachment owns the journal.
            let rows = match panel {
                StatsPanel::Overview => stats_overview_rows(snapshot, &session_id),
                StatsPanel::Cost => stats.cost.clone(),
                StatsPanel::Learn => stats.feedback.clone(),
                _ => Vec::new(),
            };
            (session_id, attachment_epoch, rows, true)
        }
    };
    SlashBackgroundRead::Stats {
        panel,
        session_id,
        attachment_epoch,
        rows,
        at_turn_start,
    }
}

fn stats_overview_rows(snapshot: &SessionHubSnapshot, session_id: &str) -> StatsRows {
    let mut rows = vec![
        (
            "Session",
            if session_id.is_empty() {
                "No active session".into()
            } else {
                session_id.to_owned()
            },
        ),
        (
            "Model",
            if snapshot.model == "—" {
                "No model selected".into()
            } else {
                snapshot.model.clone()
            },
        ),
        ("Turns", snapshot.turn.to_string()),
        (
            "Cost",
            crate::cli::session::session_stats_scan::format_optional_cost(snapshot.total_cost),
        ),
    ];
    rows.extend(token_usage_rows(
        snapshot.prompt_tokens,
        snapshot.completion_tokens,
        snapshot.cache_read_tokens,
        snapshot.cache_creation_tokens,
    ));
    rows
}

fn stats_cost_rows(state: &SessionState) -> StatsRows {
    let mut rows = crate::cli::session::session_stats_scan::current_rate_cost_rows(state);
    if state
        .model
        .as_ref()
        .and_then(|model| model.pricing())
        .is_none()
    {
        rows.push((
            "Pricing",
            "No rates available. Check the selected model with /model info.".into(),
        ));
    }
    rows
}

/// Called by the blocking read worker, never by the input loop.
pub(super) fn stats_view(
    panel: StatsPanel,
    session_id: &str,
    mut rows: StatsRows,
    at_turn_start: bool,
) -> crate::tui::bottom_pane::info_view::InfoView {
    use crate::cli::session::session_stats_scan;
    use crate::tui::bottom_pane::info_view::InfoView;

    if at_turn_start && !rows.is_empty() {
        rows.insert(0, ("Snapshot", "At turn start".into()));
    }
    let view = match panel {
        StatsPanel::Overview => {
            if !session_id.is_empty() {
                match session_stats_scan::read_session_journal_for_stats(session_id) {
                    Ok(events) if events.is_empty() => {
                        rows.push(("Journal", "No local events for this session yet.".into()));
                    }
                    Ok(events) => {
                        let stats = astra_services::session_analytics::compute_session_stats(
                            session_id, &events,
                        );
                        append_journal_metrics(&mut rows, &stats);
                    }
                    Err(error) => rows.push(("Journal", error)),
                }
            }
            InfoView::from_key_value("Session statistics", rows)
        }
        StatsPanel::History => {
            let lines = build_recent_session_history_lines(10).unwrap_or_else(|error| vec![error]);
            InfoView::from_plain("Recent sessions", lines)
        }
        StatsPanel::Tools | StatsPanel::Health => {
            let health = panel == StatsPanel::Health;
            let title = if health {
                "Tool health"
            } else {
                "Tool performance"
            };
            let lines = if session_id.is_empty() {
                vec!["Start a session or use /resume to review recorded tool calls.".into()]
            } else {
                match session_stats_scan::read_session_journal_for_stats(session_id) {
                    Ok(events) => tool_stats_lines(events, health),
                    Err(error) => vec![error],
                }
            };
            InfoView::from_plain(title, lines)
        }
        StatsPanel::Cost => InfoView::from_key_value("Cost at current rates", rows),
        StatsPanel::Learn => InfoView::from_key_value("Session feedback", rows),
    };
    let token = STATS_PANELS
        .iter()
        .find_map(|&(name, kind)| (kind == panel).then_some(name))
        .expect("registered statistics panel");
    view.with_reopen("/stats")
        .with_command(format!("/stats {token}"))
}

/// The journal separates fresh input from both cache buckets.
fn token_usage_rows(fresh: u64, output: u64, read: u64, write: u64) -> Vec<(&'static str, String)> {
    let input = fresh.saturating_add(read).saturating_add(write);
    let mut rows = vec![
        ("Total tokens", fmt_tokens(input.saturating_add(output))),
        (
            "Input / output",
            format!("{} / {}", fmt_tokens(input), fmt_tokens(output)),
        ),
    ];
    if read != 0 || write != 0 {
        rows.push((
            "Input detail",
            format!(
                "{} fresh · {} cache read · {} cache write",
                fmt_tokens(fresh),
                fmt_tokens(read),
                fmt_tokens(write)
            ),
        ));
    }
    rows
}

fn append_journal_metrics(
    rows: &mut Vec<(&'static str, String)>,
    stats: &astra_services::session_analytics::SessionStats,
) {
    if stats.turn_count > 0 {
        rows.push((
            "Turn time",
            format!(
                "{:.1}s total · {} ms average",
                stats.total_duration_ms as f64 / 1000.0,
                stats.avg_duration_ms
            ),
        ));
        rows.push((
            "Tool calls",
            format!(
                "{} · {} failed",
                stats.total_tool_calls, stats.failed_tool_calls
            ),
        ));
    }
    if !stats.unique_tools.is_empty() {
        rows.push(("Tools used", stats.unique_tools.join(", ")));
    }
    if stats.error_count > 0 || stats.stall_count > 0 {
        rows.push((
            "Issues",
            format!(
                "{} turn errors · {} stalls",
                stats.error_count, stats.stall_count
            ),
        ));
    }
    if stats.approval_required_count > 0
        || stats.approval_decision_count > 0
        || stats.approval_timeout_count > 0
    {
        rows.push((
            "Approvals",
            format!(
                "{} requests · {} decisions · {} timeouts",
                stats.approval_required_count,
                stats.approval_decision_count,
                stats.approval_timeout_count
            ),
        ));
    }
    if stats.checkpoint_count > 0 || stats.compact_count > 0 {
        rows.push((
            "Context",
            format!(
                "{} checkpoints · {} compactions",
                stats.checkpoint_count, stats.compact_count
            ),
        ));
    }
}

fn tool_stats_lines(
    mut events: Vec<astra_services::session_journal::JournalEvent>,
    health: bool,
) -> Vec<String> {
    // Match session analytics: a rejected, deferred or reused request is
    // not evidence of failure or latency at the executor.
    let mut excluded = 0;
    for calls in events
        .iter_mut()
        .filter_map(|event| event.tool_calls.as_mut())
    {
        let before = calls.len();
        calls.retain(|call| call.was_executed() && !call.outcome_is_unknown());
        excluded += before - calls.len();
    }
    let mut profiles = astra_services::session_analytics::compute_tool_profiles(&events);
    let mut lines = Vec::new();
    if profiles.is_empty() {
        lines.push("No executed calls with tool details in this session's local journal.".into());
        lines.push("Open /history to review the recorded conversation.".into());
    } else {
        let calls: u64 = profiles.iter().map(|p| u64::from(p.call_count)).sum();
        let failed: u64 = profiles.iter().map(|p| u64::from(p.fail_count)).sum();
        let total_ms: u64 = profiles.iter().map(|p| p.total_ms).sum();
        lines.push(format!(
            "{calls} calls · {failed} failed · {:.1}s combined tool time",
            total_ms as f64 / 1000.0
        ));
        if health {
            profiles.sort_by_key(|p| std::cmp::Reverse(p.fail_count));
        } else {
            profiles.sort_by_key(|p| std::cmp::Reverse(p.total_ms));
        }
        for p in profiles {
            if health {
                lines.push(format!(
                    "{} · {} of {} succeeded · {:.0}% failed",
                    p.name,
                    p.success_count,
                    p.call_count,
                    p.error_rate * 100.0
                ));
                if let Some(error) = p.last_error.filter(|error| !error.trim().is_empty()) {
                    lines.push(format!("  Last error · {}", one_line_preview(&error)));
                }
            } else {
                lines.push(format!(
                    "{} · {} calls · {} failed · {} ms average · {} ms peak",
                    p.name, p.call_count, p.fail_count, p.avg_ms, p.max_ms
                ));
            }
        }
    }
    if excluded > 0 {
        lines.push(format!(
            "Excluded {excluded} records without a confirmed execution result."
        ));
    }
    lines
}

/// Use only evidence already attached to this session. A busy diagnostics
/// writer must never block the composer or reveal the previous session.
fn session_learning_rows(state: &SessionState) -> Vec<(&'static str, String)> {
    let observed = state
        .observability_session
        .as_ref()
        .and_then(|session| session.try_read().ok())
        .filter(|session| Some(session.session_id.as_str()) == state.session_id.as_deref());
    let turn = state
        .last_turn_event
        .as_ref()
        .filter(|event| event.session_id.is_some() && event.session_id == state.session_id);
    let original = observed
        .as_ref()
        .and_then(|session| session.original_query.as_deref())
        .or(state.drift_original_query.as_deref())
        .or_else(|| state.history.first().map(|(query, _)| query.as_str()));
    let latest = observed
        .as_ref()
        .and_then(|session| session.recent_queries.last().map(String::as_str))
        .or_else(|| turn.and_then(|event| event.user_input.as_deref()))
        .or_else(|| state.history.last().map(|(query, _)| query.as_str()));

    let mut rows = Vec::new();
    if let Some(query) = original.filter(|q| !q.trim().is_empty()) {
        rows.push(("First request", one_line_preview(query)));
    }
    if let Some(query) = latest.filter(|q| !q.trim().is_empty() && Some(*q) != original) {
        rows.push(("Latest request", one_line_preview(query)));
    }
    if let Some(session) = observed.as_ref() {
        if !session.user_corrections.is_empty() {
            rows.push((
                "Corrections",
                format!(
                    "{} turns with direct corrections",
                    session.user_corrections.len()
                ),
            ));
        }
        if let Some(excerpt) = session
            .recent_correction_excerpts
            .last()
            .filter(|text| !text.trim().is_empty() && Some(text.as_str()) != latest)
        {
            rows.push(("Last correction", one_line_preview(excerpt)));
        }
        if let Some(rejection) = session.recent_rejections.last() {
            rows.push((
                "Last denial",
                format!("{} · review /allow trace", rejection.tool),
            ));
        }
        if !session.compressed_turns.is_empty() {
            rows.push((
                "Compactions",
                format!("{} turns · review /context", session.compressed_turns.len()),
            ));
        }
    }
    if let Some(skills) = turn
        .and_then(|event| event.selected_skills.as_ref())
        .filter(|items| !items.is_empty())
    {
        rows.push(("Last turn skills", skills.join(", ")));
    }
    if let Some(tools) = turn
        .and_then(|event| event.tools_used.as_ref())
        .filter(|items| !items.is_empty())
    {
        rows.push(("Last turn tools", tools.join(", ")));
    }
    if let Some(outcome) = turn
        .and_then(|event| event.tool_outcomes.as_ref())
        .filter(|summary| summary.requested > 0 && summary.is_consistent())
    {
        rows.push((
            "Last results",
            format!(
                "{} requested · {} executed · {} failed · {} rejected",
                outcome.requested, outcome.executed, outcome.failed, outcome.rejected
            ),
        ));
        if outcome.failed > 0 {
            rows.push((
                "Errors",
                "Check the latest tool errors in /stats health.".into(),
            ));
        }
        let unknown = outcome.unknown.saturating_add(outcome.started_unknown);
        if unknown > 0 {
            rows.push((
                "Unconfirmed",
                format!("{unknown} unknown outcomes · check /session status details"),
            ));
        }
    }
    if rows.is_empty() {
        rows.push((
            "Session",
            "No requests or feedback recorded yet. Complete a turn or open /history.".into(),
        ));
    }
    rows
}

fn build_recent_session_history_lines(limit: usize) -> Result<Vec<String>, String> {
    use astra_services::session_analytics;

    let scan = crate::cli::session::session_stats_scan::collect_recent_session_stats(limit)?;
    if scan.stats.is_empty() && scan.unreadable.is_empty() {
        return Ok(vec![
            "No recent local journals. Use /resume to find a saved session.".into(),
        ]);
    }

    let mut lines = Vec::new();
    for stats in &scan.stats {
        let short = stats.session_id.get(..8).unwrap_or(&stats.session_id);
        let model = stats.model.as_deref().unwrap_or("?");
        lines.push(format!(
            "{short} · {model} · {} turns · {} fresh input · {} output · {} calls",
            stats.turn_count, stats.total_tokens_in, stats.total_tokens_out, stats.total_tool_calls,
        ));
    }
    for unreadable in &scan.unreadable {
        let short = unreadable
            .session_id
            .get(..8)
            .unwrap_or(&unreadable.session_id);
        let preview: String = unreadable.error.chars().take(96).collect();
        lines.push(format!("  {short}  journal unreadable ({preview})"));
    }

    if scan.stats.is_empty() {
        if !lines.is_empty() {
            lines.push(String::new());
        }
        lines.push("  Summary: no readable session data".into());
        lines.push(format!(
            "  Skipped {} unreadable journal(s).",
            scan.unreadable.len()
        ));
        return Ok(lines);
    }

    let agg = session_analytics::aggregate_stats(&scan.stats);
    if !lines.is_empty() {
        lines.push(String::new());
    }
    lines.push(format!(
        "  Summary: {} sessions, {} turns, {} fresh input tokens, {} output tokens",
        agg.session_count, agg.total_turns, agg.total_tokens_in, agg.total_tokens_out,
    ));
    if !scan.unreadable.is_empty() {
        lines.push(format!(
            "  Skipped {} unreadable journal(s).",
            scan.unreadable.len()
        ));
    }

    Ok(lines)
}

/// Split `"sub rest of args"` → `("sub", "rest of args")`.  Trims
/// both halves.  Used by slash commands that want a clean
/// `match sub { … }` without re-parsing with `split_whitespace`
/// everywhere.
fn split_sub(text: &str) -> (&str, &str) {
    let t = text.trim();
    match t.find(char::is_whitespace) {
        Some(pos) => (&t[..pos], t[pos..].trim()),
        None => (t, ""),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ParsedMcpCommand<'a> {
    Help,
    Overview,
    Servers,
    Tools(Option<&'a str>),
    Prompts,
    Resources,
    Read(Option<&'a str>),
    History,
    Inspect(Option<&'a str>),
    Add(Option<&'a str>),
    Remove(Option<&'a str>),
    Subscribe(Option<&'a str>),
    Unsubscribe(Option<&'a str>),
    LogLevel(Option<&'a str>),
    Prompt(Option<&'a str>),
    Complete(Option<&'a str>),
    Ping(Option<&'a str>),
    Unknown(&'a str),
}

pub(crate) fn parse_mcp_command(arg: &str) -> ParsedMcpCommand<'_> {
    let trimmed = arg.trim();
    if trimmed.is_empty() {
        return ParsedMcpCommand::Help;
    }

    let (sub, rest) = split_sub(trimmed);
    match sub {
        "help" if rest.is_empty() => ParsedMcpCommand::Help,
        "status" if rest.is_empty() => ParsedMcpCommand::Overview,
        "list" => match split_sub(rest) {
            ("" | "status", "") => ParsedMcpCommand::Overview,
            ("servers", "") => ParsedMcpCommand::Servers,
            ("tools", tail) => ParsedMcpCommand::Tools((!tail.is_empty()).then_some(tail)),
            ("prompts", "") => ParsedMcpCommand::Prompts,
            ("resources", "") => ParsedMcpCommand::Resources,
            _ => ParsedMcpCommand::Unknown(trimmed),
        },
        "servers" if rest.is_empty() => ParsedMcpCommand::Servers,
        "tools" => ParsedMcpCommand::Tools((!rest.is_empty()).then_some(rest)),
        "prompts" if rest.is_empty() => ParsedMcpCommand::Prompts,
        "resources" if rest.is_empty() => ParsedMcpCommand::Resources,
        "resource" | "read" => ParsedMcpCommand::Read((!rest.is_empty()).then_some(rest)),
        "history" if rest.is_empty() => ParsedMcpCommand::History,
        "inspect" => ParsedMcpCommand::Inspect((!rest.is_empty()).then_some(rest)),
        "add" => ParsedMcpCommand::Add((!rest.is_empty()).then_some(rest)),
        "remove" => ParsedMcpCommand::Remove((!rest.is_empty()).then_some(rest)),
        "subscribe" => ParsedMcpCommand::Subscribe((!rest.is_empty()).then_some(rest)),
        "unsubscribe" => ParsedMcpCommand::Unsubscribe((!rest.is_empty()).then_some(rest)),
        "log-level" => ParsedMcpCommand::LogLevel((!rest.is_empty()).then_some(rest)),
        "prompt" => ParsedMcpCommand::Prompt((!rest.is_empty()).then_some(rest)),
        "complete" => ParsedMcpCommand::Complete((!rest.is_empty()).then_some(rest)),
        "ping" => ParsedMcpCommand::Ping((!rest.is_empty()).then_some(rest)),
        _ => ParsedMcpCommand::Unknown(trimmed),
    }
}

/// Build dynamic subcommand completions for `/mcp` from the live MCP manager.
///
/// Returns `(subcommand_suffix, description)` pairs that are injected into the
/// slash menu's `extra_subcommands` so the user gets real server/tool names
/// when they type `/mcp ` and press Tab. For example:
///
///   `("inspect github:list_prs",  "github · list_prs")`
///   `("tools github",             "Tools on github")`
///   `("ping github",              "Ping github")`
///
/// This feeds the interactive workbench, so it only lists operations that
/// the TUI can actually carry out. Configuration mutations unsupported by the workbench are
/// intentionally absent instead of leading users into an unavailable action.
pub(crate) fn build_mcp_extra_subcommands(
    manager: &crate::mcp_client::McpClientManager,
) -> Vec<(String, String)> {
    let mut servers = manager.connected_servers();
    servers.sort_unstable();
    let mut items = workbench_server_completions(servers);

    // Keep completion order stable as connections change.
    let mut tools = manager.all_tools();
    tools.sort_by(|(a, x), (b, y)| a.cmp(b).then(x.name.cmp(&y.name)));
    for (server, tool) in tools {
        let description = tool
            .description
            .as_deref()
            .map(|text| mcp_trim_text(text, 90))
            .filter(|text| !text.is_empty())
            .unwrap_or_else(|| format!("See parameters for {}", tool.name));
        items.push((format!("inspect {server}:{}", tool.name), description));
    }

    items
}

fn workbench_server_completions<'a>(
    servers: impl IntoIterator<Item = &'a str>,
) -> Vec<(String, String)> {
    let mut items = Vec::new();
    for server in servers {
        items.push((format!("tools {server}"), format!("Tools on {server}")));
        items.push((format!("ping {server}"), format!("Ping {server}")));
    }
    items
}

pub(crate) fn resolve_protocol_tool_query<'a>(
    manager: &'a crate::mcp_client::McpClientManager,
    query: &str,
) -> Result<(&'a str, &'a rmcp::model::Tool), String> {
    let query = query.trim();
    if query.is_empty() {
        return Err("Usage: /mcp inspect <server>:<tool>  ·  try `/mcp tools` first.".into());
    }

    if let Some((server, tool_name)) = query.split_once(':') {
        if let Some((resolved_server, tool)) = manager
            .all_tools()
            .into_iter()
            .find(|(resolved_server, tool)| *resolved_server == server && tool.name == tool_name)
        {
            return Ok((resolved_server, tool));
        }
        if manager.get(server).is_none() {
            return Err(format!(
                "Server '{server}' not found. Try `/mcp list` or `/mcp servers`."
            ));
        }
        return Err(format!(
            "Tool '{tool_name}' not found on server '{server}'. Try `/mcp tools {server}`."
        ));
    }

    let exact: Vec<(&str, &rmcp::model::Tool)> = manager
        .all_tools()
        .into_iter()
        .filter(|(_, tool)| tool.name == query)
        .collect();
    match exact.len() {
        1 => return Ok(exact[0]),
        n if n > 1 => {
            let locations = exact
                .iter()
                .map(|(server, _)| (*server).to_string())
                .collect::<Vec<_>>()
                .join(", ");
            return Err(format!(
                "Tool '{query}' exists on multiple servers ({locations}). Use `/mcp inspect <server>:<tool>`."
            ));
        }
        _ => {}
    }

    let sanitized: Vec<(&str, &rmcp::model::Tool)> = manager
        .all_tools()
        .into_iter()
        .filter(|(server, tool)| {
            crate::mcp_client::sanitize_tool_name(&format!("mcp__{server}__{}", tool.name)) == query
        })
        .collect();
    match sanitized.len() {
        1 => Ok(sanitized[0]),
        n if n > 1 => Err(format!(
            "Tool id '{query}' is ambiguous across {n} servers. Use `/mcp inspect <server>:<tool>`."
        )),
        _ => Err(format!(
            "Tool '{query}' not found. Try `/mcp tools` or `/mcp tools <server>`."
        )),
    }
}

fn handle_mcp_dispatch(args: &str, ctx: &mut PanelContext<'_>) -> SlashResult {
    use ParsedMcpCommand as Cmd;

    let action = match parse_mcp_command(args) {
        Cmd::Help => McpReadAction::Help,
        Cmd::Overview => McpReadAction::Overview,
        Cmd::Servers => McpReadAction::Servers,
        Cmd::Tools(server) => McpReadAction::Tools(server.map(str::to_owned)),
        Cmd::Prompts => McpReadAction::Prompts,
        Cmd::Resources => McpReadAction::Resources,
        Cmd::Read(Some(spec)) => McpReadAction::Read(spec.to_owned()),
        Cmd::Read(None) => {
            ctx.show_error("Usage: /mcp read <server>:<uri>".into());
            return SlashResult::Handled;
        }
        Cmd::History => McpReadAction::History,
        Cmd::Inspect(Some(query)) => McpReadAction::Inspect(query.to_owned()),
        Cmd::Inspect(None) => {
            ctx.show_error(
                "Usage: /mcp inspect <server>:<tool>  ·  try `/mcp tools` first.".into(),
            );
            return SlashResult::Handled;
        }
        Cmd::Ping(server) => McpReadAction::Ping(server.map(str::to_owned)),
        Cmd::Add(_) => return mcp_unavailable_notice(ctx, "add"),
        Cmd::Remove(_) => return mcp_unavailable_notice(ctx, "remove"),
        Cmd::Subscribe(_) => return mcp_unavailable_notice(ctx, "subscribe"),
        Cmd::Unsubscribe(_) => return mcp_unavailable_notice(ctx, "unsubscribe"),
        Cmd::LogLevel(_) => return mcp_unavailable_notice(ctx, "log-level"),
        Cmd::Prompt(_) => return mcp_unavailable_notice(ctx, "prompt"),
        Cmd::Complete(_) => return mcp_unavailable_notice(ctx, "complete"),
        Cmd::Unknown(sub) => {
            ctx.show_error(format!(
                "Unknown `/mcp` subcommand: `{sub}`. Try `/mcp help`."
            ));
            return SlashResult::Handled;
        }
    };

    SlashResult::background_read(SlashBackgroundRead::Mcp {
        manager: ctx.mcp_manager.clone(),
        action,
    })
}

fn mcp_unavailable_notice(ctx: &mut PanelContext<'_>, subcommand: &str) -> SlashResult {
    ctx.show_error(format!(
        "`/mcp {subcommand}` is unavailable here. Use `/mcp` to see supported actions."
    ));
    SlashResult::Handled
}

pub(crate) type McpManagerHandle =
    std::sync::Arc<tokio::sync::RwLock<crate::mcp_client::McpClientManager>>;

async fn mcp_help_text(manager: &McpManagerHandle) -> String {
    let count = manager.read().await.connection_count();
    mcp_command_guide(count)
}

fn mcp_command_guide(count: usize) -> String {
    let mut lines = vec![match count {
        0 => mcp_no_servers_text(),
        1 => "1 MCP server connected".into(),
        _ => format!("{count} MCP servers connected"),
    }];
    let mcp = command_registry::resolve_command_meta("/mcp").expect("registered MCP command");
    for &(action, description) in mcp.visible_tui_subcommands() {
        lines.push(format!("{}  {description}", mcp.tui_usage(Some(action))));
    }
    lines.join("\n")
}

fn mcp_no_servers_text() -> String {
    "No MCP servers connected. Configure a server before starting the workbench, then use `/mcp list` or `/mcp tools`.".into()
}

fn mcp_format_duration(d: std::time::Duration) -> String {
    let secs = d.as_secs();
    if secs < 60 {
        format!("{secs}s")
    } else if secs < 3600 {
        format!("{}m {}s", secs / 60, secs % 60)
    } else {
        format!("{}h {}m", secs / 3600, (secs % 3600) / 60)
    }
}

fn mcp_state_text(state: crate::mcp_client::ConnectionState) -> &'static str {
    match state {
        crate::mcp_client::ConnectionState::Connected => "connected",
        crate::mcp_client::ConnectionState::Connecting => "connecting",
        crate::mcp_client::ConnectionState::Reconnecting => "reconnecting",
        crate::mcp_client::ConnectionState::Disconnected => "disconnected",
        crate::mcp_client::ConnectionState::Failed => "failed",
    }
}

fn mcp_trim_text(text: &str, max_chars: usize) -> String {
    let text = text.trim();
    if text.chars().count() <= max_chars {
        return text.to_string();
    }
    let end = text
        .char_indices()
        .nth(max_chars)
        .map(|(idx, _)| idx)
        .unwrap_or(text.len());
    format!("{}…", &text[..end])
}

fn mcp_truncate_block(text: &str, max_lines: usize, max_chars_per_line: usize) -> String {
    let lines: Vec<&str> = text.lines().collect();
    let mut out = lines
        .iter()
        .take(max_lines)
        .map(|line| mcp_trim_text(line, max_chars_per_line))
        .collect::<Vec<_>>();
    if lines.len() > max_lines {
        out.push(format!("… (+{} more lines)", lines.len() - max_lines));
    }
    out.join("\n")
}

async fn mcp_overview_text(manager: &McpManagerHandle) -> String {
    let manager = manager.read().await;
    let count = manager.connection_count();
    if count == 0 {
        return mcp_no_servers_text();
    }

    let tools = manager.all_tools().len();
    let prompts = manager.all_prompts().await.len();
    let resources = manager.all_resources().await.len();
    let mut lines = vec![
        "MCP overview".into(),
        format!("Servers: {count} connected"),
        format!("Tools: {tools}  ·  Prompts: {prompts}  ·  Resources: {resources}"),
    ];

    let roots = manager.roots().read().await;
    if !roots.is_empty() {
        let names = roots
            .iter()
            .map(|root| root.name.clone().unwrap_or_else(|| root.uri.clone()))
            .collect::<Vec<_>>()
            .join(", ");
        lines.push(format!("Roots: {names}"));
    }
    drop(roots);

    let mut servers = manager.connected_servers();
    servers.sort_unstable();
    lines.push(format!("Connected · {}", servers.join(", ")));
    lines.push("Check connection details with /mcp servers.".into());
    let mut available = Vec::new();
    if tools > 0 {
        available.push("/mcp tools");
    }
    if prompts > 0 {
        available.push("/mcp prompts");
    }
    if resources > 0 {
        available.push("/mcp resources");
    }
    if available.is_empty() {
        lines.push("No capabilities advertised. Check connectivity with /mcp ping.".into());
    } else {
        lines.push(available.join(" · "));
    }
    lines.join("\n")
}

async fn mcp_servers_text(manager: &McpManagerHandle) -> String {
    let manager = manager.read().await;
    if manager.connection_count() == 0 {
        return mcp_no_servers_text();
    }

    let mut lines = vec!["MCP servers".into()];
    let mut servers = manager.connected_servers();
    servers.sort_unstable();
    for name in servers {
        if let Some(conn) = manager.get(name) {
            let state_text = mcp_state_text(
                manager
                    .server_state(name)
                    .unwrap_or(crate::mcp_client::ConnectionState::Connected),
            );
            let uptime = conn
                .uptime()
                .map(mcp_format_duration)
                .unwrap_or_else(|| "n/a".into());
            let preview = conn
                .tools()
                .iter()
                .take(4)
                .map(|tool| tool.name.to_string())
                .collect::<Vec<_>>()
                .join(", ");
            lines.push(format!(
                "- {name} — {state_text} · {} tools · uptime {uptime}",
                conn.tools().len()
            ));
            if !preview.is_empty() {
                let more = conn.tools().len().saturating_sub(4);
                if more > 0 {
                    lines.push(format!("  tools: {preview}, … (+{more} more)"));
                } else {
                    lines.push(format!("  tools: {preview}"));
                }
            }
        }
    }
    lines.push(String::new());
    lines.push("Check a connection with /mcp ping <server>.".into());
    lines.join("\n")
}

async fn mcp_tools_text(manager: &McpManagerHandle, server: Option<&str>) -> String {
    let manager = manager.read().await;
    if manager.connection_count() == 0 {
        return mcp_no_servers_text();
    }

    let mut lines = Vec::new();
    match server.map(str::trim).filter(|s| !s.is_empty()) {
        Some(server_name) => {
            let Some(conn) = manager.get(server_name) else {
                return format!(
                    "Server '{server_name}' not found.\nTry `/mcp list` or `/mcp servers`."
                );
            };
            if conn.tools().is_empty() {
                return format!(
                    "{server_name} advertises no tools. Check available capabilities with /mcp list."
                );
            }
            lines.push(format!(
                "MCP tools from {server_name} ({})",
                conn.tools().len()
            ));
            for tool in conn.tools() {
                let desc = tool.description.as_deref().unwrap_or("(no description)");
                lines.push(format!("- {} — {}", tool.name, mcp_trim_text(desc, 90)));
            }
            lines.push(String::new());
            lines.push(format!("Inspect one: /mcp inspect {server_name}:<tool>"));
        }
        None => {
            let mut tools = manager
                .all_tools()
                .into_iter()
                .map(|(server_name, tool)| {
                    (
                        server_name.to_string(),
                        tool.name.to_string(),
                        tool.description
                            .as_deref()
                            .map(|text| mcp_trim_text(text, 90))
                            .unwrap_or_else(|| "(no description)".into()),
                    )
                })
                .collect::<Vec<_>>();
            tools.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)));
            if tools.is_empty() {
                return "Connected servers advertise no tools. Check available capabilities with /mcp list.".into();
            }
            lines.push(format!("MCP tools ({})", tools.len()));
            for (server_name, tool_name, desc) in tools {
                lines.push(format!("- {server_name}:{tool_name} — {desc}"));
            }
            lines.push(String::new());
            lines.push("Inspect one: /mcp inspect <server>:<tool>".into());
        }
    }
    lines.join("\n")
}

async fn mcp_prompts_text(manager: &McpManagerHandle) -> String {
    let manager = manager.read().await;
    if manager.connection_count() == 0 {
        return mcp_no_servers_text();
    }

    let mut prompts = manager.all_prompts().await;
    if prompts.is_empty() {
        return "No prompt templates available. Check server capabilities with /mcp list.".into();
    }
    prompts.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.name.cmp(&b.1.name)));

    let mut lines = vec![format!("MCP prompts ({})", prompts.len())];
    for (server_name, prompt) in prompts {
        let args = prompt
            .arguments
            .as_ref()
            .map(|args| {
                args.iter()
                    .map(|arg| {
                        if arg.required.unwrap_or(false) {
                            format!("<{}>", arg.name)
                        } else {
                            format!("[{}]", arg.name)
                        }
                    })
                    .collect::<Vec<_>>()
                    .join(" ")
            })
            .unwrap_or_default();
        let desc = prompt
            .description
            .as_deref()
            .map(|text| mcp_trim_text(text, 90))
            .unwrap_or_else(|| "(no description)".into());
        if args.is_empty() {
            lines.push(format!("- {server_name}:{} — {desc}", prompt.name));
        } else {
            lines.push(format!("- {server_name}:{} {args} — {desc}", prompt.name));
        }
    }
    lines.push(String::new());
    lines.push("Template arguments use <required> and [optional].".into());
    lines.join("\n")
}

async fn mcp_resources_text(manager: &McpManagerHandle) -> String {
    let manager = manager.read().await;
    if manager.connection_count() == 0 {
        return mcp_no_servers_text();
    }

    let mut resources = manager.all_resources().await;
    if resources.is_empty() {
        return "No readable resources available. Check server capabilities with /mcp list.".into();
    }
    resources.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.raw.uri.cmp(&b.1.raw.uri)));

    let mut lines = vec![format!("MCP resources ({})", resources.len())];
    for (server_name, resource) in resources {
        let mime = resource.raw.mime_type.as_deref().unwrap_or("unknown");
        let desc = resource
            .description
            .as_deref()
            .map(|text| mcp_trim_text(text, 80))
            .unwrap_or_default();
        if desc.is_empty() {
            lines.push(format!("- {server_name}:{} [{mime}]", resource.raw.uri));
        } else {
            lines.push(format!(
                "- {server_name}:{} [{mime}] — {desc}",
                resource.raw.uri
            ));
        }
    }
    lines.push(String::new());
    lines.push("Read one: /mcp read <server>:<uri>".into());
    lines.join("\n")
}

async fn mcp_read_text(manager: &McpManagerHandle, spec: &str) -> String {
    let spec = spec.trim();
    let (server_name, uri) = match spec.split_once(':') {
        Some((server_name, uri)) if !server_name.is_empty() && !uri.is_empty() => {
            (server_name, uri)
        }
        _ => return "Usage: /mcp read <server>:<uri>".into(),
    };

    let conn = {
        let manager = manager.read().await;
        if manager.connection_count() == 0 {
            return mcp_no_servers_text();
        }
        match manager.get(server_name) {
            Some(conn) => conn,
            None => {
                return format!(
                    "Server '{server_name}' not found.\nTry `/mcp list` or `/mcp servers`."
                );
            }
        }
    };

    match conn.read_resource(uri).await {
        Ok(content) if content.trim().is_empty() => {
            format!("{server_name}:{uri}\n(empty resource)")
        }
        Ok(content) => format!(
            "{server_name}:{uri}\n\n{}",
            mcp_truncate_block(&content, 40, 140)
        ),
        Err(error) => format!("Failed to read '{uri}' from '{server_name}': {error}"),
    }
}

async fn mcp_history_text(manager: &McpManagerHandle) -> String {
    let connections = {
        let manager = manager.read().await;
        if manager.connection_count() == 0 {
            return mcp_no_servers_text();
        }
        manager
            .connected_servers()
            .into_iter()
            .filter_map(|name| manager.get(name))
            .collect::<Vec<_>>()
    };

    let mut entries = Vec::new();
    for conn in connections {
        let log = conn.call_log.read().await;
        entries.extend(log.iter().cloned());
    }
    if entries.is_empty() {
        return "No MCP tool calls recorded yet.\nUse an MCP tool, then run `/mcp history` again."
            .into();
    }
    entries.sort_by(|a, b| b.timestamp.cmp(&a.timestamp));

    let mut lines = vec![format!("MCP call history ({})", entries.len())];
    for entry in entries.into_iter().take(20) {
        let status = if entry.success { "ok" } else { "fail" };
        lines.push(format!(
            "- {} · {}:{} · {}ms · {status}",
            entry.timestamp, entry.server, entry.tool, entry.latency_ms
        ));
        if let Some(error) = entry.error {
            lines.push(format!("  error: {}", mcp_trim_text(&error, 120)));
        }
    }
    lines.join("\n")
}

fn mcp_protocol_tool_text(server: &str, tool: &rmcp::model::Tool) -> String {
    let mut lines = vec![
        format!("Tool: {server}:{}", tool.name),
        format!(
            "Description: {}",
            tool.description.as_deref().unwrap_or("(no description)")
        ),
    ];
    let schema = &*tool.input_schema;
    if let Some(props) = schema.get("properties").and_then(|value| value.as_object()) {
        let required = schema
            .get("required")
            .and_then(|value| value.as_array())
            .map(|values| {
                values
                    .iter()
                    .filter_map(|value| value.as_str())
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        if props.is_empty() {
            lines.push("Parameters: none".into());
        } else {
            lines.push("Parameters:".into());
            for (name, param_schema) in props {
                let required_marker = if required.contains(&name.as_str()) {
                    "required"
                } else {
                    "optional"
                };
                let param_type = param_schema
                    .get("type")
                    .and_then(|value| value.as_str())
                    .unwrap_or("any");
                let desc = param_schema
                    .get("description")
                    .and_then(|value| value.as_str())
                    .unwrap_or("");
                if desc.is_empty() {
                    lines.push(format!("- {name}: {param_type} ({required_marker})"));
                } else {
                    lines.push(format!(
                        "- {name}: {param_type} ({required_marker}) — {}",
                        mcp_trim_text(desc, 100)
                    ));
                }
            }
        }
    } else {
        lines.push("Parameters: none".into());
    }
    lines.join("\n")
}

fn mcp_builtin_tool_text(meta: &astra_turn_core::tool::registry::meta::ToolMeta) -> String {
    [
        format!("Tool: {}", meta.name),
        format!("Description: {}", meta.description),
        format!("Scope: {:?}", meta.scope),
        format!("Intents: {:?}", meta.intents),
        format!("Schema tokens: {}", meta.schema_tokens),
    ]
    .join("\n")
}

async fn mcp_inspect_text(manager: &McpManagerHandle, query: &str) -> String {
    let manager = manager.read().await;
    match resolve_protocol_tool_query(&manager, query) {
        Ok((server, tool)) => mcp_protocol_tool_text(server, tool),
        Err(protocol_error) => {
            for meta in astra_turn_core::tool::registry::meta::TOOL_CATALOG {
                if meta.name == query {
                    return mcp_builtin_tool_text(meta);
                }
            }
            protocol_error
        }
    }
}

#[cfg(test)]
mod mcp_command_tests {
    use super::{ParsedMcpCommand, parse_mcp_command, workbench_server_completions};

    #[test]
    fn mcp_fixed_actions_reject_unexpected_arguments() {
        for action in [
            "prompts",
            "resources",
            "servers",
            "history",
            "list prompts",
            "status",
        ] {
            let arg = format!("{action} extra");
            assert_eq!(
                parse_mcp_command(&arg),
                ParsedMcpCommand::Unknown(arg.as_str())
            );
        }
    }

    #[tokio::test]
    async fn disconnected_mcp_reads_return_guidance_instead_of_empty_panels() {
        let manager = super::McpManagerHandle::default();
        for text in [
            super::mcp_tools_text(&manager, None).await,
            super::mcp_prompts_text(&manager).await,
            super::mcp_resources_text(&manager).await,
            super::mcp_servers_text(&manager).await,
            super::mcp_overview_text(&manager).await,
            super::mcp_ping_text(&manager, None).await,
        ] {
            assert!(text.contains("No MCP servers connected"), "{text}");
            assert!(text.contains("/mcp list"), "{text}");
            assert!(!text.contains("/mcp prompt "), "{text}");
        }
    }

    #[test]
    fn parse_mcp_command_defaults_to_help() {
        assert_eq!(parse_mcp_command(""), ParsedMcpCommand::Help);
        assert_eq!(parse_mcp_command("help"), ParsedMcpCommand::Help);
    }

    #[test]
    fn parse_mcp_command_supports_list_aliases() {
        assert_eq!(parse_mcp_command("list"), ParsedMcpCommand::Overview);
        assert_eq!(parse_mcp_command("status"), ParsedMcpCommand::Overview);
        assert_eq!(
            parse_mcp_command("list tools github"),
            ParsedMcpCommand::Tools(Some("github"))
        );
        assert_eq!(parse_mcp_command("list prompts"), ParsedMcpCommand::Prompts);
        assert_eq!(
            parse_mcp_command("list resources"),
            ParsedMcpCommand::Resources
        );
    }

    #[test]
    fn parse_mcp_command_supports_read_alias() {
        assert_eq!(
            parse_mcp_command("read github:file:///README.md"),
            ParsedMcpCommand::Read(Some("github:file:///README.md"))
        );
        assert_eq!(
            parse_mcp_command("resource github:file:///README.md"),
            ParsedMcpCommand::Read(Some("github:file:///README.md"))
        );
    }

    #[test]
    fn workbench_completions_only_offer_supported_server_actions() {
        let entries = workbench_server_completions(["github"]);
        let names = entries
            .iter()
            .map(|(name, _)| name.as_str())
            .collect::<Vec<_>>();
        assert_eq!(names, vec!["tools github", "ping github"]);
        assert!(
            !names
                .iter()
                .any(|name| matches!(*name, "remove github" | "log-level github"))
        );
    }
}

async fn mcp_ping_text(manager: &McpManagerHandle, server: Option<&str>) -> String {
    let requested = server.map(str::trim).filter(|name| !name.is_empty());
    let connections = {
        let manager = manager.read().await;
        if manager.connection_count() == 0 {
            return mcp_no_servers_text();
        }
        match requested {
            Some(name) => match manager.get(name) {
                Some(connection) => vec![(name.to_string(), connection)],
                None => {
                    return format!(
                        "Server '{name}' not found. Try `/mcp list` or `/mcp servers`."
                    );
                }
            },
            None => manager
                .connected_servers()
                .into_iter()
                .filter_map(|name| {
                    manager
                        .get(name)
                        .map(|connection| (name.to_string(), connection))
                })
                .collect::<Vec<_>>(),
        }
    };

    let mut lines = Vec::with_capacity(connections.len());
    for (name, connection) in connections {
        let started = std::time::Instant::now();
        match connection.ping().await {
            Ok(()) => lines.push(format!(
                "✓ {name}: {:.1}ms",
                started.elapsed().as_secs_f64() * 1000.0
            )),
            Err(error) => lines.push(format!("✗ {name}: {error}")),
        }
    }
    lines.join("\n")
}

/// Execute one already-parsed MCP workbench read. This owns all manager
/// contention and provider waits, and is deliberately invoked only by the
/// event loop's background-read worker.
pub(crate) async fn execute_mcp_read(manager: McpManagerHandle, action: McpReadAction) -> String {
    match action {
        McpReadAction::Help => mcp_help_text(&manager).await,
        McpReadAction::Overview => mcp_overview_text(&manager).await,
        McpReadAction::Servers => mcp_servers_text(&manager).await,
        McpReadAction::Tools(server) => mcp_tools_text(&manager, server.as_deref()).await,
        McpReadAction::Prompts => mcp_prompts_text(&manager).await,
        McpReadAction::Resources => mcp_resources_text(&manager).await,
        McpReadAction::Read(spec) => mcp_read_text(&manager, &spec).await,
        McpReadAction::History => mcp_history_text(&manager).await,
        McpReadAction::Inspect(query) => mcp_inspect_text(&manager, &query).await,
        McpReadAction::Ping(server) => mcp_ping_text(&manager, server.as_deref()).await,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ConfigCommandRoute {
    Panel,
    Unsupported,
}

fn config_command_route(args: &str) -> Result<ConfigCommandRoute, &'static str> {
    let trimmed = args.trim();
    if trimmed.is_empty() {
        return Ok(ConfigCommandRoute::Panel);
    }

    let (sub, _) = split_sub(trimmed);
    match sub {
        "edit" => Ok(ConfigCommandRoute::Panel),
        "show" | "paths" | "sources" | "diff" | "export" | "help" | "-h" | "--help" => {
            Ok(ConfigCommandRoute::Unsupported)
        }
        _ => Err("Use /config to edit user or project settings."),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum MemoryCommandRoute {
    List(crate::cli::cli_config::cli_args::MemoryListArgs),
    Search(crate::cli::cli_config::cli_args::MemorySearchArgs),
    Show(String),
    Forget(crate::cli::cli_config::cli_args::MemoryForgetArgs),
    Health,
    Unsupported,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SkillCommandRoute<'a> {
    Browse,
    List(Option<&'a str>),
    Info(&'a str),
    Refresh,
    Invalid(&'static str),
}

const NO_SKILLS: &str =
    "No skills available to activate in this workspace. Use /skill refresh to check again.";

fn skill_command_route(args: &str) -> SkillCommandRoute<'_> {
    match split_sub(args) {
        ("" | "browse", "") => SkillCommandRoute::Browse,
        ("list", "") => SkillCommandRoute::List(None),
        ("search", "") => SkillCommandRoute::Invalid("Usage: /skill search <query>"),
        ("search", query) => SkillCommandRoute::List(Some(query)),
        ("info" | "show", "" | "$") => SkillCommandRoute::Invalid("Usage: /skill info <name>"),
        ("info" | "show", name) => SkillCommandRoute::Info(name.strip_prefix('$').unwrap_or(name)),
        ("refresh", "") => SkillCommandRoute::Refresh,
        _ => SkillCommandRoute::Invalid(
            "Usage: /skill [list | search <query> | info <name> | refresh]",
        ),
    }
}

/// The CLI catalog owns visibility, ordering and multi-word search. Selecting
/// a result only prepares the existing `$name` draft for the user to edit.
fn skill_picker(
    registry: &astra_runtime::skills::UnifiedSkillRegistry,
    query: Option<&str>,
) -> Option<ListSelectionView> {
    use crate::cli::skill_catalog::{
        SKILL_CATALOG_MAX_LIMIT, SkillCatalogFilter, list_skill_record_from_registry,
    };

    let page = list_skill_record_from_registry(
        registry,
        &SkillCatalogFilter {
            query: query.map(str::to_lowercase),
            ..Default::default()
        },
        SKILL_CATALOG_MAX_LIMIT,
        0,
    );
    if page.skills.is_empty() {
        return None;
    }
    let mut heading = format!("Skills · {}", page.skills.len());
    if let Some(total) = page.total.filter(|_| page.next_cursor.is_some()) {
        heading.push_str(&format!(" of {total} · narrow with /skill search"));
    } else if let Some(query) = query {
        heading.push_str(&format!(" matching {query}"));
    }
    let (items, results) = page
        .skills
        .into_iter()
        .map(|skill| {
            let mut detail = skill.source.unwrap_or_default();
            if let Some(description) = skill.description {
                detail.push_str(" · ");
                detail.push_str(&description);
            }
            let draft = format!("${}", skill.skill_name);
            (
                SelectionItem {
                    name: skill.skill_name,
                    description: Some(detail),
                    is_current: false,
                },
                ViewResult::InsertCommand(draft),
            )
        })
        .unzip();
    Some(
        ListSelectionView::new(items, Some(heading))
            .with_command(if query.is_some() {
                "/skill search"
            } else {
                "/skill list"
            })
            .with_results(results)
            .with_footer_hint("↑↓ select · Enter insert skill · Type to filter · Esc close"),
    )
}

/// Use cached public metadata only. Loading a skill would read its private
/// instructions and may contact a provider merely to show this panel.
fn skill_info_view(
    registry: &astra_runtime::skills::UnifiedSkillRegistry,
    name: &str,
) -> Option<crate::tui::bottom_pane::info_view::InfoView> {
    use crate::tui::bottom_pane::info_view::InfoView;
    let skill = registry.get_manifest(name).filter(|m| m.user_invocable)?;
    let mut rows = vec![
        ("Use", format!("${}", skill.name)),
        ("Source", skill.source.to_string()),
        ("Version", skill.version.to_string()),
        (
            "Execution",
            if skill.is_isolated() {
                "Requires a Server subagent. Unavailable as a local skill."
            } else {
                "In this conversation"
            }
            .into(),
        ),
    ];
    if !skill.description.is_empty() {
        rows.push(("Description", skill.description));
    }
    if let Some(when) = skill.when_to_use {
        rows.push(("When to use", when));
    }
    if let Some(category) = skill.category {
        rows.push(("Category", category));
    }
    if !skill.tags.is_empty() {
        rows.push(("Tags", skill.tags.join(", ")));
    }
    for arg in skill.arguments {
        let label = if arg.required { "Required" } else { "Optional" };
        let value = if arg.description.is_empty() {
            arg.name
        } else {
            format!("{} · {}", arg.name, arg.description)
        };
        rows.push((label, value));
    }
    Some(
        InfoView::from_key_value(&format!("Skill · {}", skill.name), rows)
            .with_command("/skill info"),
    )
}

fn memory_command_route(args: &str) -> Result<MemoryCommandRoute, String> {
    let trimmed = args.trim();
    if trimmed.is_empty() {
        return Ok(MemoryCommandRoute::List(Default::default()));
    }

    let (sub, rest) = split_sub(trimmed);
    match sub {
        "search" if rest.is_empty() => Ok(MemoryCommandRoute::Unsupported),
        "list" | "ls" | "show" | "forget" | "search" => {
            use crate::cli::cli_config::cli_args::{Cli, Command, MemorySubcommand};
            use clap::Parser;
            // A free-text search can contain apostrophes and shell punctuation.
            let words = if sub == "search" {
                let (flag, tail) = split_sub(rest);
                let mut words = Vec::new();
                let query = if flag == "--type" {
                    let (kind, query) = split_sub(tail);
                    words.extend([flag.to_owned(), kind.to_owned()]);
                    query
                } else if flag == "--" {
                    tail
                } else {
                    rest
                };
                words.push("--".to_owned());
                if !query.is_empty() {
                    words.push(query.to_owned());
                }
                words
            } else {
                shell_words::split(rest).map_err(|error| error.to_string())?
            };
            let cli = Cli::try_parse_from(
                ["astra", "memory", if sub == "ls" { "list" } else { sub }]
                    .into_iter()
                    .chain(words.iter().map(String::as_str)),
            )
            .map_err(|error| error.to_string())?;
            match cli.command {
                Some(Command::Memory(args)) => match args.command {
                    Some(MemorySubcommand::List(args)) => Ok(MemoryCommandRoute::List(args)),
                    Some(MemorySubcommand::Search(args)) => Ok(MemoryCommandRoute::Search(args)),
                    Some(MemorySubcommand::Show(args)) => {
                        Ok(MemoryCommandRoute::Show(args.memory_id))
                    }
                    Some(MemorySubcommand::Forget(args)) => Ok(MemoryCommandRoute::Forget(args)),
                    _ => unreachable!("parsed a memory command"),
                },
                _ => unreachable!("parsed a memory list command"),
            }
        }
        "stats" | "count" | "health" if rest.is_empty() => Ok(MemoryCommandRoute::Health),
        _ => Ok(MemoryCommandRoute::Unsupported),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HelpCommandRoute {
    Commands,
    Keys,
    Unsupported,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HistoryCommandRoute {
    Transcript,
    Unsupported,
}

fn history_command_route(args: &str) -> HistoryCommandRoute {
    if args.trim().is_empty() {
        HistoryCommandRoute::Transcript
    } else {
        HistoryCommandRoute::Unsupported
    }
}

fn help_command_route(args: &str) -> HelpCommandRoute {
    match args.trim() {
        "" => HelpCommandRoute::Commands,
        "keys" => HelpCommandRoute::Keys,
        _ => HelpCommandRoute::Unsupported,
    }
}

fn open_help(
    args: &str,
    bottom_pane: &mut BottomPane,
    chat_widget: &mut crate::tui::chat_widget::ChatWidget,
) {
    use crate::tui::bottom_pane::{help_view::HelpView, info_view::InfoView};
    match help_command_route(args) {
        HelpCommandRoute::Commands => {
            bottom_pane.push_view(Box::new(HelpView::new()));
        }
        HelpCommandRoute::Keys => {
            bottom_pane.push_view(Box::new(
                InfoView::from_key_value("Keyboard shortcuts", keyboard_shortcut_pairs())
                    .with_command("/help keys"),
            ));
        }
        HelpCommandRoute::Unsupported => {
            chat_widget.commit_concurrent_system(SystemCell::error("Usage: /help [keys]"))
        }
    }
}

pub(crate) fn open_active_local_view(
    text: &str,
    bottom_pane: &mut BottomPane,
    chat_widget: &mut crate::tui::chat_widget::ChatWidget,
    snapshot: &SessionHubSnapshot,
    width: u16,
) -> bool {
    let SubmissionInput::Command(text) = parse_submission(text) else {
        return false;
    };
    let (command, args) = parse_slash(text);
    match command_registry::resolve_command(command) {
        Ok("/help") => open_help(args, bottom_pane, chat_widget),
        Ok("/config") => chat_widget.commit_concurrent_system(SystemCell::error(
            "Use /config to edit user or project settings.",
        )),
        Ok("/info") if args.is_empty() => {
            let view = system_info_view(snapshot, &bottom_pane.footer, width, true);
            bottom_pane.push_view(Box::new(view));
        }
        Ok("/info") => chat_widget.commit_concurrent_system(SystemCell::error("Usage: /info")),
        _ => return false,
    }
    true
}

pub(crate) fn active_permission_command(
    text: &str,
) -> Option<crate::cli::permission_command::PermissionCommandAction<'_>> {
    use crate::cli::permission_command::{PermissionCommandAction, parse_permission_command};
    let SubmissionInput::Command(text) = parse_submission(text) else {
        return None;
    };
    let (command, args) = parse_slash(text);
    if !matches!(command_registry::resolve_command(command), Ok("/allow")) {
        return None;
    }
    match parse_permission_command(args) {
        action @ (PermissionCommandAction::ChooseMode | PermissionCommandAction::SetMode(_)) => {
            Some(action)
        }
        _ => None,
    }
}

/// Key bindings that are meaningful in the current workbench.  This is an
/// action-oriented panel, not a dump of every editor binding: it answers the
/// user's high-frequency questions about recovery, transcript navigation,
/// agent work, and input control.
fn keyboard_shortcut_pairs() -> Vec<(&'static str, String)> {
    vec![
        ("Enter", "Send a message or guide the current run".into()),
        (
            "Ctrl+Q",
            "Queue for the next turn, or send when idle".into(),
        ),
        ("Shift+Enter", "Insert a new line".into()),
        (
            "Ctrl+C",
            "Clear a draft, stop a run, or quit when idle".into(),
        ),
        ("Esc", "Close a menu or dismiss a draft".into()),
        (
            "/ then Tab",
            "Find a command and complete its next part".into(),
        ),
        (
            "//",
            "Send literal slash text, e.g. //stop sends /stop".into(),
        ),
        ("@", "Find a workspace file".into()),
        ("$", "Find a skill".into()),
        (
            "Ctrl+R",
            "Search past input. Enter inserts the match".into(),
        ),
        ("Alt+E", "Edit the draft in your external editor".into()),
        ("Ctrl+O", "Open or close the main transcript".into()),
        ("Ctrl+G", "Choose the main run or a delegated agent".into()),
        ("Ctrl+T", "Toggle the current task board".into()),
        (
            "Shift+Down",
            "Manage background tasks and local agents".into(),
        ),
        (
            crate::tui::background_shortcut::ctrl_b_background_shortcut(),
            "Move eligible work to the background".into(),
        ),
        (
            "Shift+Left/Right",
            "Switch between open conversations".into(),
        ),
        (
            "Ctrl+E",
            "Expand transcript details or go to the end of a draft line".into(),
        ),
        (
            "Alt+S",
            "Check session status without leaving your draft".into(),
        ),
        ("Alt+U", "Review unsent or unconfirmed messages".into()),
        ("Alt+R", "Read guidance applied to the main run".into()),
        ("Shift+Tab", "Cycle tool permissions".into()),
        (
            "Left/Right",
            "Choose an approval action, then press Enter".into(),
        ),
        ("Tab", "Move to the next pending approval".into()),
        ("Ctrl+Enter", "Allow the focused request once".into()),
        (
            "Ctrl+D",
            "With an empty draft, reject the focused request or quit if none".into(),
        ),
        ("Ctrl+L", "Redraw the terminal".into()),
    ]
}

const CONTEXT_USAGE_MESSAGE: &str = "Usage: /context — open the context panel\n       /context dump [path] — write a JSON snapshot.";

/// Return the optional dump path only when `dump` is the complete first token.
/// Prefixes such as `dumpster` are ordinary invalid `/context` arguments.
fn context_dump_argument(args: &str) -> Option<&str> {
    let mut tokens = args.splitn(2, char::is_whitespace);
    (tokens.next() == Some("dump")).then(|| tokens.next().unwrap_or_default().trim())
}

// ── /model subcommand helpers ───────────────────────────────────

pub(crate) const MODEL_PICKER_FOOTER_HINT: &str =
    "Type to filter · Enter choose · Some models offer a thinking mode · Esc close";
pub(crate) const MODEL_THINKING_PICKER_FOOTER_HINT: &str =
    "Enter finish model selection · Esc back";

/// `/model` with no args (or `list`) — fetch the catalog and push
/// the picker. The typed result lets the outer loop check the model's
/// `thinking_capability` and
/// either commits or pushes a thinking-mode picker.
/// Whether a slash submission asks to browse the model catalog. Kept separate
/// from direct model selection so the event loop can fetch the catalog without
/// borrowing its UI state across a network wait.
pub(crate) fn is_model_picker_request(text: &str) -> bool {
    let SubmissionInput::Command(text) = parse_submission(text) else {
        return false;
    };
    let (command, args) = parse_slash(text);
    matches!(command_registry::resolve_command(command), Ok("/model"))
        && matches!(args.trim(), "" | "list")
}

/// Direct model choices are configuration for future turns. Management and
/// info remain separate actions, and a bare `/model` opens the picker.
pub(crate) fn active_model_override(text: &str) -> Option<Option<String>> {
    let SubmissionInput::Command(text) = parse_submission(text) else {
        return None;
    };
    let (command, args) = parse_slash(text);
    if !matches!(command_registry::resolve_command(command), Ok("/model")) {
        return None;
    }
    let args = args.trim();
    let (sub, _) = split_sub(args);
    if args.is_empty() || matches!(sub, "list" | "add" | "manage" | "info") {
        return None;
    }
    if sub == "clear" {
        return Some(None);
    }
    Some(crate::cli::cli_config::cli_utils::normalize_model_override(Some(args)).map(str::to_owned))
}

fn compact_request(
    state: &SessionState,
    attached_session_cursor: Option<astra_turn_types::SessionCursorV1>,
) -> astra_server_types::CompactSessionRequest {
    let offering = state
        .model
        .as_ref()
        .and_then(|model| model.offering_id())
        .or_else(|| state.pinned_model_offering());
    astra_server_types::CompactSessionRequest {
        memory_disabled: !state.runtime_config.memory.enabled,
        client_action_id: uuid::Uuid::new_v4(),
        model_selection: offering.map(|id| astra_turn_types::ModelSelection {
            offering_id: id.to_owned(),
        }),
        requested_model_policy: state.cli_context.requested_model_policy.clone(),
        attached_session_cursor,
    }
}

/// Resolve an unselected name or default once, before sending the bound action.
/// A resumed session may already have the exact Offering in its saved policy.
pub(super) async fn resolve_compact_model(
    api: &astra_thin_client::ThinClient,
    token: &str,
    request: &mut astra_server_types::CompactSessionRequest,
) -> Result<(), String> {
    use crate::cli::session::session_runtime::{
        ServerDefaultModel, resolve_server_default_model, resolve_server_model_selection,
    };
    use astra_turn_types::{ModelSelector, RequestedModelPolicy};

    if request.model_selection.is_some() {
        return Ok(());
    }
    let selection = match request.requested_model_policy.as_ref() {
        Some(RequestedModelPolicy::Fixed {
            selector: ModelSelector::ConfiguredName { model_name, .. },
        }) => resolve_server_model_selection(
            api,
            token,
            model_name,
            astra_core::model_wire::purpose::ModelCatalogPurpose::Chat,
        )
        .await
        .map_err(|error| error.to_string())?,
        None | Some(RequestedModelPolicy::Inherit) => {
            match resolve_server_default_model(api, token).await {
                ServerDefaultModel::Selected(selected) => selected,
                ServerDefaultModel::Unavailable(error) => return Err(error.to_string()),
                ServerDefaultModel::NoModels => {
                    return Err("Choose a model with /model first.".into());
                }
            }
        }
        _ => return Err("Choose a model with /model before compacting this session.".into()),
    };
    request.model_selection = Some(astra_turn_types::ModelSelection {
        offering_id: selection.offering_id,
    });
    Ok(())
}

/// Whether an input is the explicit `/compact` action. The event loop uses
/// this while a foreground turn owns the session so the action is rejected
/// with a busy message instead of entering the conversational next-turn FIFO.
pub(crate) fn is_compact_command(text: &str) -> bool {
    let SubmissionInput::Command(text) = parse_submission(text) else {
        return false;
    };
    let (command, _args) = parse_slash(text);
    matches!(command_registry::resolve_command(command), Ok("/compact"))
}

/// Build the model picker view from a fetched model list and push it.
///
/// This is deliberately a synchronous UI projection: networking belongs to
/// the captured auth transport, so callers never have to hold the TUI loop while
/// waiting for a remote catalog.
pub(crate) fn push_model_picker(
    state: &SessionState,
    bottom_pane: &mut BottomPane,
    chat_widget: &mut crate::tui::chat_widget::ChatWidget,
    models: Vec<String>,
    personal: bool,
) -> bool {
    push_model_picker_for_choice(
        state.model.as_ref(),
        bottom_pane,
        chat_widget,
        models,
        personal,
    )
}

pub(crate) fn push_model_picker_for_choice(
    current: Option<&crate::cli::session::session_state::SessionModelChoice>,
    bottom_pane: &mut BottomPane,
    chat_widget: &mut crate::tui::chat_widget::ChatWidget,
    models: Vec<String>,
    personal: bool,
) -> bool {
    // Strip any `-thinking:*` suffix from the cached model when
    // highlighting the current row — the picker shows base names only,
    // and the suffix is re-applied by the thinking stage.
    let current_raw = current
        .map(|choice| &**choice)
        .map(str::to_string)
        .unwrap_or_default();
    let current_base = current_raw
        .split_once("-thinking:")
        .map(|(b, _)| b.to_string())
        .unwrap_or(current_raw);
    let catalog: Vec<_> = bottom_pane
        .current_model_catalog()
        .iter()
        .filter(|row| crate::cli::session::session_runtime::model_list_entry_name(row).is_some())
        .collect();
    let exact_catalog = catalog
        .iter()
        .map(|row| row.name.as_str())
        .eq(models.iter().map(String::as_str));
    let selected_id = match current {
        Some(crate::cli::session::session_state::SessionModelChoice::Selected(choice)) => {
            Some(choice.offering_id.as_str())
        }
        _ => None,
    };
    let (mut items, mut results): (Vec<_>, Vec<_>) = models
        .iter()
        .enumerate()
        .map(|(index, name)| {
            let entry = exact_catalog.then(|| catalog[index]);
            let id = entry.map(|row| row.offering_id.as_str()).unwrap_or(name);
            (
                SelectionItem {
                    name: name.clone(),
                    description: entry.map(|row| row.access_label.clone()),
                    is_current: selected_id
                        .map(|selected| selected == id)
                        .unwrap_or(*name == current_base),
                },
                ViewResult::Model {
                    name: id.to_owned(),
                },
            )
        })
        .unzip();
    if personal {
        if items.is_empty() {
            crate::tui::model_setup::sources(bottom_pane);
            return true;
        }
        items.push(SelectionItem {
            name: "Add or manage my models…".into(),
            description: Some("Personal API keys and ChatGPT accounts".into()),
            is_current: false,
        });
        results.push(ViewResult::ModelSetup(
            crate::tui::model_setup::Action::Sources,
        ));
    }
    if items.is_empty() {
        chat_widget.commit_concurrent_system(SystemCell::info("No models available"));
        false
    } else {
        let view = ListSelectionView::new(items, Some("Select model:".into()))
            .with_command("/model")
            .with_footer_hint(MODEL_PICKER_FOOTER_HINT)
            .with_results(results);
        chat_widget.commit_concurrent_system(SystemCell::response("Opened model picker"));
        bottom_pane.push_view(Box::new(view));
        true
    }
}

/// Consume both picker stages against the current authorized snapshot.
/// `Some(true)` keeps a thinking picker open; `Some(false)` settles the modal.
pub(crate) fn apply_model_picker_result(
    result: &ViewResult,
    state: &mut SessionState,
    bottom_pane: &mut BottomPane,
    chat_widget: &mut crate::tui::chat_widget::ChatWidget,
) -> Option<bool> {
    match prepare_model_picker_result(result, bottom_pane, chat_widget)? {
        Ok(Some(selection)) => {
            apply_model_selection(state, bottom_pane, chat_widget, selection);
            Some(false)
        }
        Ok(None) => Some(true),
        Err(()) => Some(false),
    }
}

/// Validate the same catalog and thinking selection for both idle and active turns.
/// `Ok(None)` means the second picker is now open.
pub(crate) fn prepare_model_picker_result(
    result: &ViewResult,
    bottom_pane: &mut BottomPane,
    chat_widget: &mut crate::tui::chat_widget::ChatWidget,
) -> Option<Result<Option<crate::cli::session::session_runtime::ServerModelSelection>, ()>> {
    let (base_model, config) = match result {
        ViewResult::Model { name } => (name, None),
        ViewResult::ModelThinking { base_model, config } => (base_model, Some(config)),
        _ => return None,
    };
    let entry = crate::cli::session::session_runtime::find_model_entry_by_name(
        bottom_pane.current_model_catalog(),
        base_model,
    )
    .filter(|entry| crate::cli::session::session_runtime::model_list_entry_is_active(entry));
    let resolved = entry.and_then(|entry| {
        crate::cli::session::session_runtime::model_selection_from_list_entry(entry)
            .map(|selection| (entry, selection))
    });
    let Some((entry, mut selection)) = resolved else {
        chat_widget.commit_concurrent_system(SystemCell::error(
            "Selected model is no longer available in this account's catalog. Reopen /model.",
        ));
        return Some(Err(()));
    };
    let protocol = entry.thinking_protocol.unwrap_or_default();
    let personal_responses = entry.access_kind
        == astra_services::models::ModelAccessKind::CloudByok
        && entry.access_id == "cloud-byok"
        && protocol == astra_core::model_wire::thinking::ThinkingProtocol::ResponsesReasoning;
    let observed_capability = entry.thinking_capability.map(|value| value.as_str());
    let picker_capability =
        if personal_responses && !matches!(observed_capability, Some("both" | "effort_only")) {
            Some("effort_only")
        } else {
            observed_capability
        };
    let opts = astra_turn_core::thinking_config::thinking_options(
        (!entry.provider.trim().is_empty()).then_some(entry.provider.trim()),
        picker_capability,
        protocol,
        entry.supported_reasoning_efforts.as_deref(),
    );
    if let Some(config) = config {
        if !opts.iter().any(|option| &option.config == config) {
            chat_widget.commit_concurrent_system(SystemCell::error(
                "Selected thinking mode is no longer supported. Reopen /model.",
            ));
            return Some(Err(()));
        }
    } else if !opts.is_empty() {
        let items = opts
            .iter()
            .map(|option| SelectionItem {
                name: option.label.into(),
                description: (protocol
                    == astra_core::model_wire::thinking::ThinkingProtocol::ResponsesReasoning
                    && entry.supported_reasoning_efforts.is_none()
                    && !matches!(
                        option.config,
                        astra_turn_core::thinking_config::ThinkingConfig::ModelDefault
                    ))
                .then(|| "Provider support for this setting is not verified".into()),
                is_current: option.is_default,
            })
            .collect();
        bottom_pane.push_view(Box::new(
            ListSelectionView::new(
                items,
                Some(format!("Select thinking mode for {}:", entry.name)),
            )
            .with_command("/model")
            .with_footer_hint(MODEL_THINKING_PICKER_FOOTER_HINT)
            .with_results(
                opts.into_iter()
                    .map(|option| ViewResult::ModelThinking {
                        base_model: base_model.clone(),
                        config: option.config,
                    })
                    .collect(),
            ),
        ));
        return Some(Ok(None));
    }
    let suffix = config
        .map(astra_turn_core::thinking_config::thinking_suffix_for)
        .unwrap_or_default();
    let name = format!("{}{suffix}", entry.name);
    selection.name = name.clone();
    Some(Ok(Some(selection)))
}

pub(crate) fn apply_model_selection(
    state: &mut SessionState,
    bottom_pane: &mut BottomPane,
    chat_widget: &mut crate::tui::chat_widget::ChatWidget,
    selection: crate::cli::session::session_runtime::ServerModelSelection,
) {
    let name = selection.name.clone();
    let choice = crate::cli::session::session_state::SessionModelChoice::Selected(selection);
    if let Err(error) = state.remember_model_selection(Some(&choice)) {
        chat_widget.commit_system(SystemCell::error(error));
        return;
    }
    state.cli_context.select_model(Some(&name));
    state.model = Some(choice);
    bottom_pane.footer.model = Some(name.clone());
    chat_widget.commit_system(SystemCell::response(format!("Set model to {name}")));
}

async fn open_model_picker(ctx: &mut DispatchContext<'_>) -> SlashResult {
    let Some(token) =
        crate::cli::session::session_runtime::fresh_access_token(ctx.api, ctx.profile).await
    else {
        ctx.show_error("Not logged in. Use /login.".into());
        return SlashResult::Handled;
    };
    match crate::cli::session::session_runtime::fetch_model_catalog(ctx.api, Some(&token)).await {
        Ok(models) => {
            let names = models
                .iter()
                .filter_map(crate::cli::session::session_runtime::model_list_entry_name)
                .map(ToOwned::to_owned)
                .collect();
            let owner = crate::cli::cli_config::cli_utils::cli_owner_auth_snapshot();
            let personal = owner.server_account_id.is_some()
                && owner.native_binding.is_none()
                && !crate::cli::session::session_runtime::uses_environment_access_token(&token);
            if push_model_picker(ctx.state, ctx.bottom_pane, ctx.chat_widget, names, personal) {
                return SlashResult::Deferred;
            }
        }
        Err(error) => ctx.show_error(error.to_string()),
    }
    SlashResult::Handled
}

/// Apply a direct `/model <name>` selection immediately.
fn handle_model_set(ctx: &mut DispatchContext<'_>, name: &str) {
    let name = name.trim();
    if name.is_empty() {
        ctx.show_error("Model name cannot be empty — choose one with `/model`.".into());
        return;
    }
    let name = crate::cli::cli_config::cli_utils::normalize_model_override(Some(name));
    apply_requested_model(ctx.state, ctx.bottom_pane, ctx.chat_widget, name);
}

pub(crate) fn apply_requested_model(
    state: &mut SessionState,
    bottom_pane: &mut BottomPane,
    chat_widget: &mut crate::tui::chat_widget::ChatWidget,
    name: Option<&str>,
) {
    let choice = name.map(|name| name.to_owned().into());
    if let Err(error) = state.remember_model_selection(choice.as_ref()) {
        chat_widget.commit_system(SystemCell::error(error));
        return;
    }
    state.cli_context.select_model(name);
    state.model = choice;
    bottom_pane.footer.model = name.map(str::to_owned);
    chat_widget.commit_system(SystemCell::response(match name {
        Some(name) => format!("Set model to {name}"),
        None => "Cleared the model choice for this session.".into(),
    }));
}

/// `/model clear` — unset the session model. Reports the change to
/// scrollback so the user sees the footer switch.
async fn handle_model_clear(ctx: &mut DispatchContext<'_>) -> SlashResult {
    apply_requested_model(ctx.state, ctx.bottom_pane, ctx.chat_widget, None);
    SlashResult::Handled
}

/// `/model info [name]` — push a read-only [`InfoView`] with the
/// model's metadata.  Without an explicit name, uses the
/// currently-selected model.
fn handle_model_info(ctx: &mut PanelContext<'_>, arg: &str) -> SlashResult {
    let target = if arg.is_empty() {
        ctx.model.map(std::ops::Deref::deref).map(str::to_string)
    } else {
        Some(arg.trim().to_string())
    };
    let Some(name) = target else {
        ctx.show_error("No active model — choose one with `/model` or run `/model <name>`.".into());
        return SlashResult::Handled;
    };

    use crate::cli::session::session_state::SessionModelChoice;
    let current = ctx.model;
    let cached = match current {
        Some(SessionModelChoice::Selected(model))
            if model.name == name || model.offering_id == name =>
        {
            Some(model.clone())
        }
        _ => find_model_info(ctx.bottom_pane.current_model_catalog(), &name),
    };
    if let Some(selected) = cached {
        ctx.bottom_pane
            .push_view(Box::new(model_info_view(&selected, current)));
        return SlashResult::Handled;
    }
    let owner = ctx.owner.clone();
    let Some(auth) = (ctx.auth)() else {
        ctx.show_error("Sign in with /login to look up model details.".into());
        return SlashResult::Handled;
    };
    let read = SlashBackgroundRead::ModelInfo {
        api: ctx.api.clone().without_bearer_provider(),
        auth: Box::new(auth),
        owner: Box::new(owner),
        name,
        current: current.cloned().map(Box::new),
        attachment_epoch: ctx.attachment_epoch,
    };
    SlashResult::background_read(read)
}

pub(super) fn find_model_info(
    catalog: &[astra_services::ModelListItemResponse],
    name: &str,
) -> Option<crate::cli::session::session_runtime::ServerModelSelection> {
    use crate::cli::session::session_runtime;
    let base = astra_turn_core::thinking_config::resolve_model_thinking(name).0;
    session_runtime::find_model_entry_by_name(catalog, base)
        .and_then(session_runtime::model_selection_from_list_entry)
}

pub(super) fn model_info_view(
    selected: &crate::cli::session::session_runtime::ServerModelSelection,
    current: Option<&crate::cli::session::session_state::SessionModelChoice>,
) -> crate::tui::bottom_pane::info_view::InfoView {
    use crate::cli::session::session_state::SessionModelChoice;
    use crate::tui::bottom_pane::info_view::InfoView;
    let active = match current {
        Some(SessionModelChoice::Selected(model)) => model.offering_id == selected.offering_id,
        Some(SessionModelChoice::Requested(requested)) => {
            let requested = astra_turn_core::thinking_config::resolve_model_thinking(requested).0;
            requested.eq_ignore_ascii_case(&selected.name) || requested == selected.offering_id
        }
        None => false,
    };
    InfoView::from_key_value(
        &format!("Model · {}", selected.name),
        model_info_rows(selected, active),
    )
    .with_command("/model info")
}

fn model_info_rows(
    selected: &crate::cli::session::session_runtime::ServerModelSelection,
    active: bool,
) -> Vec<(&'static str, String)> {
    let mut rows = vec![
        ("Current", if active { "Yes" } else { "No" }.to_owned()),
        ("Offering ID", selected.offering_id.clone()),
    ];
    if let Some(window) = selected.context_window {
        rows.push(("Context window", format!("{window} tokens")));
    }
    if let Some(price) = selected.pricing.as_ref() {
        let rate = |value: f64| format!("${:.3} / 1M tokens", value * 1_000_000.0);
        rows.push(("Fresh input", rate(price.prompt)));
        rows.push(("Output", rate(price.completion)));
        if let Some(read) = price.cache_read {
            rows.push(("Cache read", rate(read)));
        }
        if let Some(write) = price.cache_write {
            rows.push(("Cache write", rate(write)));
        }
    } else {
        rows.push(("Pricing", "No rates published for this model.".into()));
    }
    if active {
        rows.push((
            "Session usage",
            "Review tokens and costs with /stats overview.".into(),
        ));
    }
    rows
}

fn fmt_tokens(n: u64) -> String {
    if n < 1_000 {
        n.to_string()
    } else if n < 999_950 {
        // Cut over to the "M" scale slightly before exactly 1_000_000
        // so boundary values (999_999) don't render as "1000.0k" —
        // the "1000.0k" suffix is wider than the 6-char column the
        // InfoView reserves and visually jarring next to "1.0M".
        format!("{:.1}k", n as f64 / 1_000.0)
    } else {
        format!("{:.1}M", n as f64 / 1_000_000.0)
    }
}

// ── /session subcommand helpers ─────────────────────────────────

/// Immutable input captured when `/session` is submitted. The background
/// workspace read must never inspect a later re-bound `SessionState`.
#[derive(Clone)]
pub(crate) struct SessionHubSnapshot {
    at_turn_start: bool,
    pub(crate) session_id: String,
    pending_recovery: Option<String>,
    turn: u32,
    model: String,
    total_cost: Option<f64>,
    prompt_tokens: u64,
    completion_tokens: u64,
    cache_read_tokens: u64,
    cache_creation_tokens: u64,
    permission: String,
    explain: String,
    skills: usize,
    recent_tools: Option<String>,
    run_id: Option<String>,
    compactions: usize,
    journal_path: Option<String>,
    pub(crate) persistence_error: Option<String>,
    cwd_fallback: String,
}

pub(crate) fn session_hub_snapshot(state: &SessionState) -> SessionHubSnapshot {
    let compactions = state
        .observability_session
        .as_ref()
        .and_then(|observation| observation.try_read().ok())
        .map(|observation| observation.compressed_turns.len())
        .unwrap_or_default();
    let cwd_fallback = std::env::current_dir()
        .map(|path| tilde_session_path(&path.to_string_lossy()))
        .unwrap_or_else(|_| "?".into());
    SessionHubSnapshot {
        at_turn_start: false,
        session_id: state.session_id.clone().unwrap_or_default(),
        pending_recovery: state.pending_recovery.clone(),
        turn: state.turn,
        model: state
            .model
            .as_deref()
            .map(str::to_string)
            .unwrap_or_else(|| "—".into()),
        total_cost: state.total_session_cost,
        prompt_tokens: state.total_prompt_tokens,
        completion_tokens: state.total_completion_tokens,
        cache_read_tokens: state.total_cache_read_tokens,
        cache_creation_tokens: state.total_cache_creation_tokens,
        permission: state.perm_manager.mode().to_string(),
        explain: state.explain.to_string(),
        skills: state.unified_skill_registry.len(),
        recent_tools: (!state.recent_tools.is_empty()).then(|| {
            state
                .recent_tools
                .iter()
                .take(6)
                .cloned()
                .collect::<Vec<_>>()
                .join(", ")
        }),
        run_id: state.run_id.clone(),
        compactions,
        journal_path: state
            .journal
            .as_ref()
            .map(|journal| tilde_session_path(&journal.path().display().to_string())),
        persistence_error: state.current_persistence_error().map(str::to_owned),
        cwd_fallback,
    }
}

/// A panel can inspect the current binding, never borrow or mutate the
/// running turn. Acquire authorization and materialize the overview only for
/// the command that actually needs them.
pub(super) struct PanelContext<'a> {
    pub api: &'a astra_thin_client::ThinClient,
    pub profile: Option<&'a str>,
    pub session_id: Option<&'a str>,
    pub attachment_epoch: u64,
    pub owner: &'a crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot,
    pub auth: &'a dyn Fn() -> Option<crate::cli::session::session_runtime::AdmittedAuth>,
    // The idle loop briefly displays Dispatching as well. Only a real
    // running turn must omit its unavailable context assembly trace.
    pub during_turn: bool,
    pub hub: &'a dyn Fn() -> SessionHubSnapshot,
    pub skills: &'a astra_runtime::skills::UnifiedSkillRegistry,
    pub mcp_manager: &'a McpManagerHandle,
    pub model: Option<&'a crate::cli::session::session_state::SessionModelChoice>,
    pub last_response: Option<&'a str>,
    pub instructions: Option<&'a str>,
    pub rules: &'a dyn Fn() -> String,
    pub inspection: &'a dyn Fn() -> crate::tui::inspection::WorkbenchInspection,
    pub bottom_pane: &'a mut BottomPane,
    pub chat_widget: &'a mut crate::tui::chat_widget::ChatWidget,
    pub width: u16,
}

impl PanelContext<'_> {
    fn account_read(
        &mut self,
        build: impl FnOnce(Box<PanelReadAuth>) -> SlashBackgroundRead,
    ) -> SlashResult {
        let scope = std::sync::Arc::new(PanelReadScope {
            owner: self.owner.clone(),
            attachment_epoch: self.attachment_epoch,
        });
        match PanelReadAuth::capture(self.api, scope, self.auth) {
            Ok(read) => SlashResult::background_read(build(read)),
            Err(error) => {
                self.show_error(error);
                SlashResult::Handled
            }
        }
    }

    fn show_error(&mut self, msg: String) {
        self.chat_widget
            .commit_concurrent_system(SystemCell::error(msg));
    }
    fn show_info(&mut self, msg: String) {
        self.chat_widget
            .commit_concurrent_system(SystemCell::info(msg));
    }
}

/// Both dispatch loops call this before routing state changes. Returning None
/// leaves the command with its existing owner (session, policy or turn).
pub(super) fn dispatch_panel(
    resolved: &str,
    args: &str,
    ctx: &mut PanelContext<'_>,
) -> Option<SlashResult> {
    Some(match resolved {
        // The picker and explicit commands share the same typed outcomes.
        "/instructions" => {
            if args.is_empty() {
                let status = match ctx.instructions {
                    Some(text) => format!("{} lines loaded", text.lines().count()),
                    None => "No instructions loaded".into(),
                };
                let items = vec![
                    SelectionItem {
                        name: "Show".into(),
                        description: Some(status),
                        is_current: false,
                    },
                    SelectionItem {
                        name: "Reload".into(),
                        description: Some("Read workspace and user instructions".into()),
                        is_current: false,
                    },
                    SelectionItem {
                        name: "Off".into(),
                        description: Some("Disable instructions for this session".into()),
                        is_current: false,
                    },
                ];
                ctx.bottom_pane.push_view(Box::new(
                    ListSelectionView::new(items, Some("Project Instructions".into()))
                        .with_command("/instructions")
                        .with_results(vec![
                            ViewResult::Instructions(ProjectInstructionsAction::Show),
                            ViewResult::Instructions(ProjectInstructionsAction::Reload),
                            ViewResult::Instructions(ProjectInstructionsAction::Disable),
                        ]),
                ));
            } else if args == "show" {
                show_instructions(ctx.instructions, ctx.bottom_pane);
            } else if matches!(args, "reload" | "off") {
                return None;
            } else {
                ctx.show_error("Usage: /instructions [show|reload|off]".into());
            }
            SlashResult::Handled
        }

        "/allow" => {
            use crate::cli::permission_command::{
                PermissionCommandAction, parse_permission_command,
            };
            match parse_permission_command(args) {
                PermissionCommandAction::ShowRules => {
                    use crate::tui::bottom_pane::info_view::InfoView;
                    let summary = (ctx.rules)();
                    ctx.bottom_pane.push_view(Box::new(
                        InfoView::from_plain(
                            if ctx.during_turn {
                                "Permission Rules · at turn start"
                            } else {
                                "Permission Rules"
                            },
                            summary.lines().map(|l| l.to_string()).collect(),
                        )
                        .with_command("/allow rules"),
                    ));
                    SlashResult::Handled
                }
                PermissionCommandAction::ShowTrace => {
                    use crate::tui::bottom_pane::info_view::InfoView;
                    let mut lines = astra_turn_core::permission::audit::format_snapshot_lines(50);
                    lines.push(
                        "Review the current mode and workspace rules with /allow rules.".into(),
                    );
                    ctx.bottom_pane.push_view(Box::new(
                        InfoView::from_plain("Permission Trace", lines)
                            .with_command("/allow trace"),
                    ));
                    SlashResult::Handled
                }
                PermissionCommandAction::Unknown(_)
                | PermissionCommandAction::MissingTraceExport => {
                    ctx.show_error(crate::cli::permission_command::PERMISSION_COMMAND_USAGE.into());
                    SlashResult::Handled
                }
                _ => return None,
            }
        }
        "/inspect" => handle_inspect_dispatch(args, ctx),
        "/context" if args.is_empty() && ctx.during_turn => active_context_panel(ctx),
        "/context" if !args.is_empty() && context_dump_argument(args).is_none() => {
            ctx.show_error(CONTEXT_USAGE_MESSAGE.into());
            SlashResult::Handled
        }
        // ── /config (the workbench editor) ────────────────────────────
        "/config" => match config_command_route(args) {
            Ok(ConfigCommandRoute::Panel) => {
                SlashResult::background_read(SlashBackgroundRead::Config)
            }
            Ok(ConfigCommandRoute::Unsupported) => {
                ctx.show_error("Use /config to edit user or project settings.".to_string());
                SlashResult::Handled
            }
            Err(usage) => {
                ctx.show_error(usage.to_string());
                SlashResult::Handled
            }
        },

        // ── Worktrees (TUI-native) ──────────────────────────────────
        "/diff" => {
            if matches!(args.trim(), "help" | "-h" | "--help") {
                ctx.show_info(
                    "Usage: /diff [staged|unstaged|stat|show <rev>] [path…] · opens a bounded, read-only Git view."
                        .into(),
                );
                return Some(SlashResult::Handled);
            }
            let root = std::env::current_dir().unwrap_or_else(|_| std::path::PathBuf::from("."));
            SlashResult::background_read(SlashBackgroundRead::Diff {
                root,
                args: args.to_owned(),
            })
        }

        // ── Worktrees (TUI-native) ──────────────────────────────────
        "/timeline" | "/worktrees" | "/copy" if !args.is_empty() => {
            ctx.show_error(format!("Usage: {resolved}"));
            SlashResult::Handled
        }
        "/worktrees" => SlashResult::background_read(SlashBackgroundRead::Worktrees),

        // ── Session timeline (TUI-native) ───────────────────────────
        "/timeline" => {
            let Some(sid) = ctx.session_id.filter(|id| !id.is_empty()) else {
                ctx.show_info("No active session — /timeline needs a session id.".into());
                return Some(SlashResult::Handled);
            };
            SlashResult::background_read(SlashBackgroundRead::Timeline {
                session_id: sid.to_owned(),
            })
        }

        "/mcp" => handle_mcp_dispatch(args, ctx),

        // ── Skills ──────────────────────────────────────────────────
        "/skill" => {
            match skill_command_route(args) {
                SkillCommandRoute::Browse => {
                    if ctx
                        .skills
                        .all_manifests()
                        .iter()
                        .any(|manifest| manifest.user_invocable)
                    {
                        ctx.bottom_pane.start_composer_draft("$");
                    } else {
                        ctx.show_info(NO_SKILLS.into());
                    }
                }
                SkillCommandRoute::List(query) => match skill_picker(ctx.skills, query) {
                    Some(picker) => ctx.bottom_pane.push_view(Box::new(picker)),
                    None if query.is_some() => ctx.show_info(
                        "No matching skills. Try fewer words or browse /skill list.".into(),
                    ),
                    None => ctx.show_info(NO_SKILLS.into()),
                },
                SkillCommandRoute::Info(name) => match skill_info_view(ctx.skills, name) {
                    Some(view) => ctx.bottom_pane.push_view(Box::new(view)),
                    None => ctx.show_error(
                        "Skill unavailable. Use /skill list to find its exact name.".into(),
                    ),
                },
                SkillCommandRoute::Refresh => return None,
                SkillCommandRoute::Invalid(usage) => ctx.show_error(usage.into()),
            }
            SlashResult::Handled
        }

        "/explain" if args.trim().eq_ignore_ascii_case("report") => {
            use std::sync::Arc;

            use crate::tui::bottom_pane::transcript_view::{
                TranscriptItem, TranscriptItemId, TranscriptView,
            };
            use crate::tui::history_cell::explain_analyze::ExplainAnalyzeCell;

            if let Some((index, cell)) = ctx
                .chat_widget
                .history()
                .iter()
                .enumerate()
                .rfind(|(_, cell)| cell.as_any_ref().is::<ExplainAnalyzeCell>())
            {
                let item = TranscriptItem::committed(
                    TranscriptItemId::from_widget_id(ctx.chat_widget.history_cell_id(index)),
                    Arc::clone(cell),
                    0,
                );
                let height = crossterm::terminal::size().map_or(0, |(_, height)| height);
                ctx.bottom_pane
                    .push_view(Box::new(TranscriptView::explain_report(
                        item, height, ctx.width,
                    )));
            } else {
                ctx.show_info(
                    "No settled Explain report in this session · /explain enables capture".into(),
                );
            }
            SlashResult::Handled
        }
        // ── Copy last response ──────────────────────────────────────
        "/copy" => {
            // The rendered reply can precede durable settlement. Use the same
            // body as the conversation, never the live reasoning or a tool.
            let visible = ctx
                .during_turn
                .then(|| ctx.chat_widget.current_reply_body())
                .flatten();
            let label = if visible.is_some() { "visible" } else { "last" };
            match visible.or_else(|| ctx.last_response.map(str::to_owned)) {
                Some(text) if !text.is_empty() => {
                    let n = text.chars().count();
                    return Some(SlashResult::background_read(
                        SlashBackgroundRead::Clipboard {
                            text,
                            success_message: format!("Copied the {label} reply ({n} characters)."),
                        },
                    ));
                }
                _ => ctx.show_info("No response to copy".into()),
            }
            SlashResult::Handled
        }

        "/model" if split_sub(args).0 == "info" => handle_model_info(ctx, split_sub(args).1),
        "/resume" if args.is_empty() => {
            SlashResult::background_read(SlashBackgroundRead::ResumePicker)
        }
        "/session" => {
            match split_sub(args) {
                ("", _) => SlashResult::background_read(SlashBackgroundRead::SessionHub {
                    snapshot: Box::new((ctx.hub)()),
                }),
                ("status", "") => SlashResult::background_read(session_status_read(
                    ctx.api,
                    ctx.session_id.unwrap_or_default().to_owned(),
                    ctx.attachment_epoch,
                    ctx.profile,
                    (ctx.auth)(),
                )),
                ("list", "") => SlashResult::background_read(SlashBackgroundRead::ResumePicker),
                ("analyze" | "diag", rest) => {
                    let id = if rest.is_empty() {
                        ctx.session_id.unwrap_or_default()
                    } else {
                        rest
                    };
                    if id.is_empty() {
                        ctx.show_info("Start a session or use /session list to choose one.".into());
                    } else if split_sub(id).0 == "deep" {
                        ctx.show_error("Use /session analyze [session-id] for a summary of local journal events.".into());
                    } else if let Err(error) =
                        crate::cli::cli_config::cli_utils::validate_cli_session_id(id)
                    {
                        ctx.show_error(error);
                    } else {
                        return Some(SlashResult::background_read(
                            SlashBackgroundRead::SessionAnalysis {
                                session_id: id.into(),
                            },
                        ));
                    }
                    SlashResult::Handled
                }
                ("status", "details") | ("history" | "export" | "save", _) => return None,
                _ => {
                    ctx.show_error(
                        "Use /session with list, status, history, analyze, save or export.".into(),
                    );
                    SlashResult::Handled
                }
            }
        }
        // Run as a regular turn after the current one settles.
        "/memory" if args == "context" && ctx.during_turn => {
            ctx.show_info(
                "Run /memory context after this turn finishes to see its last prompt.".into(),
            );
            SlashResult::Handled
        }
        "/memory" if args == "organize" => return None,
        "/memory" => {
            let (action, rest) = split_sub(args.trim());
            if matches!(
                (action, rest),
                ("list", "--type" | "type") | ("search", "--type")
            ) {
                ctx.bottom_pane.push_view(Box::new(memory_picker(
                    "Memory · Choose a type",
                    Some(action),
                )));
                return Some(SlashResult::Handled);
            }
            let route = match memory_command_route(args) {
                Ok(route) => route,
                Err(message) => {
                    ctx.show_error(message);
                    return Some(SlashResult::Handled);
                }
            };
            match route {
                MemoryCommandRoute::Unsupported => {
                    ctx.show_error("Use /memory to browse saved memories or /memory search [--type profile] <query> to find one.".into());
                    SlashResult::Handled
                }
                MemoryCommandRoute::Forget(_) => return None,
                MemoryCommandRoute::Health => {
                    ctx.account_read(|read| SlashBackgroundRead::Memory {
                        read,
                        request: MemoryReadRequest::Health,
                    })
                }
                MemoryCommandRoute::Show(id) => {
                    ctx.account_read(|read| SlashBackgroundRead::Memory {
                        read,
                        request: MemoryReadRequest::Show(id),
                    })
                }
                MemoryCommandRoute::List(args) => {
                    ctx.account_read(|read| SlashBackgroundRead::Memory {
                        read,
                        request: MemoryReadRequest::List(args),
                    })
                }
                MemoryCommandRoute::Search(query) => {
                    ctx.account_read(|read| SlashBackgroundRead::Memory {
                        read,
                        request: MemoryReadRequest::Search(query),
                    })
                }
            }
        }

        "/work" => match work_command_route(args) {
            WorkCommandRoute::Catalog => {
                ctx.account_read(|read| SlashBackgroundRead::WorkCatalog { read, cursor: None })
            }
            WorkCommandRoute::Tasks => SlashResult::OpenWorkTasks,
            WorkCommandRoute::Execution => {
                let Some(session_id) = ctx
                    .session_id
                    .filter(|session_id| !session_id.is_empty())
                    .map(str::to_owned)
                else {
                    ctx.show_error(
                        "Select saved Work with /work or start tracking a goal with /work start <goal>."
                            .to_string(),
                    );
                    return Some(SlashResult::Handled);
                };
                ctx.account_read(|read| SlashBackgroundRead::WorkExecution { read, session_id })
            }
            _ => return None,
        },

        _ => return None,
    })
}

impl SessionHubSnapshot {
    pub(super) fn during_turn(&self, session_id: Option<&str>) -> Self {
        Self {
            at_turn_start: true,
            session_id: session_id.unwrap_or_default().to_owned(),
            ..self.clone()
        }
    }
}

pub(super) fn requests_last_turn_details(text: &str) -> bool {
    let (command, args) = resolved_slash(text);
    command == "/session" && args.split_whitespace().eq(["status", "details"])
}

pub(super) fn last_turn_details_cell(state: &SessionState) -> SystemCell {
    use crate::cli::turn::turn_failure_reporting::{
        last_provider_details, last_tool_delivery_details,
    };
    let details = [
        last_provider_details(state),
        last_tool_delivery_details(state).map(|text| format!("Last tool delivery\n{text}")),
    ]
    .into_iter()
    .flatten()
    .collect::<Vec<_>>()
    .join("\n");
    if details.is_empty() {
        SystemCell::info("No model or tool diagnostics for the last turn on this device.")
    } else {
        SystemCell::response(details)
    }
}

pub(super) fn session_status_read(
    api: &astra_thin_client::ThinClient,
    session_id: String,
    attachment_epoch: u64,
    profile: Option<&str>,
    auth: Option<crate::cli::session::session_runtime::AdmittedAuth>,
) -> SlashBackgroundRead {
    SlashBackgroundRead::SessionStatus {
        api: api.clone().without_bearer_provider(),
        auth: auth.map(Box::new),
        session_id,
        attachment_epoch,
        profile: profile.map(str::to_owned),
    }
}

/// `/tasks` is a local navigation action and remains safe while a model turn
/// is active. The event loop opens the already-owned registry directly so a
/// user never has to send a control command as model guidance.
pub(crate) fn active_run_opens_background_tasks(text: &str) -> bool {
    resolved_slash(text) == ("/tasks", "")
}

/// Build the session hub after its workspace read finishes. All live state was
/// captured in [`SessionHubSnapshot`] at submit time, keeping a late result
/// attributable to the session the user actually asked to inspect.
pub(crate) fn session_hub_view(
    snapshot: SessionHubSnapshot,
    workspace: Result<Option<astra_services::session_workspace::WorkspaceMetadata>, String>,
) -> crate::tui::bottom_pane::info_view::InfoView {
    use crate::tui::bottom_pane::info_view::InfoView;

    use ratatui::style::Style;
    use ratatui::text::{Line, Span};
    let theme = crate::tui::theme::current();
    let dim = Style::default().fg(theme.dim);
    let body = Style::default().fg(theme.fg);
    let accent = Style::default().fg(theme.accent).bold();
    let warning = Style::default().fg(theme.warn);
    let row = |key: &str, value: String| {
        Line::from(vec![
            Span::styled(format!("  {key:<15}"), dim),
            Span::styled(value, body),
        ])
    };
    let action = |command: &str, label: &str| {
        Line::from(vec![
            Span::styled(format!("  {command:<18}"), accent),
            Span::styled(label.to_owned(), body),
        ])
    };
    let mut lines = Vec::new();
    let ws = workspace.as_ref().ok().and_then(Option::as_ref);
    let bound = !snapshot.session_id.is_empty();
    let title = if let Some(name) = ws
        .and_then(|w| w.session_name.as_deref())
        .filter(|s| !s.is_empty())
    {
        format!("Session · {name}")
    } else if bound {
        format!(
            "Session · {}",
            crate::tui::truncate_ellipsis(&snapshot.session_id, 24)
        )
    } else if snapshot.at_turn_start {
        "Session · First turn".to_string()
    } else {
        "Session · New conversation".to_string()
    };
    if snapshot.at_turn_start {
        lines.push(Line::styled("  Snapshot at turn start", dim));
    }
    if let Some(owner) = snapshot
        .pending_recovery
        .as_deref()
        .filter(|id| !id.is_empty() && **id != snapshot.session_id)
    {
        if bound {
            lines.push(Line::styled(
                "  Another session owns this checkout.",
                warning,
            ));
        }
        lines.push(Line::styled(
            format!("  Resume with /resume {owner}"),
            accent,
        ));
    }
    if let Some(error) = session_hub_persistence_error(snapshot.persistence_error.as_deref(), ws) {
        lines.push(Line::styled(format!("  {error}"), warning));
    }
    if workspace.is_err() {
        lines.push(Line::styled(
            "  Workspace metadata unavailable. Showing local details.",
            warning,
        ));
    }
    if !bound && !snapshot.at_turn_start {
        lines.push(Line::styled("  Send a message to start a session.", body));
        lines.push(action("/resume", "Resume saved work"));
        lines.push(Line::default());
    }
    if let Some(status) = ws
        .map(|w| &w.status)
        .filter(|status| !status.is_empty() && *status != "active")
    {
        lines.push(row("Status", status.clone()));
    }
    lines.push(row("Model", snapshot.model));
    lines.push(row("Permissions", snapshot.permission));
    lines.push(row(
        "Workspace",
        ws.filter(|w| !w.cwd.is_empty())
            .map(|w| tilde_session_path(&w.cwd))
            .unwrap_or(snapshot.cwd_fallback),
    ));
    if let Some(ws) = ws {
        let git = match (&ws.git_branch, &ws.git_head) {
            (Some(b), Some(h)) => Some(format!("{b} @ {}", h.chars().take(8).collect::<String>())),
            (Some(b), None) => Some(b.clone()),
            (None, Some(h)) => Some(h.chars().take(8).collect()),
            _ => None,
        };
        if let Some(git) = git {
            lines.push(row("Git at start", git));
        }
    }
    if bound || snapshot.at_turn_start {
        lines.push(row(
            "Session ID",
            if bound {
                snapshot.session_id
            } else {
                "Not assigned at turn start".into()
            },
        ));
        lines.push(Line::default());
        lines.push(action("/history", "Open transcript"));
        lines.push(action("/session status", "Check availability"));
        if bound {
            lines.push(action("/session analyze", "Review tool and token use"));
        }
        lines.push(Line::default());
        lines.push(Line::styled("  Usage", accent));
        lines.push(row("Turns", snapshot.turn.to_string()));
        for (label, value) in token_usage_rows(
            snapshot.prompt_tokens,
            snapshot.completion_tokens,
            snapshot.cache_read_tokens,
            snapshot.cache_creation_tokens,
        ) {
            lines.push(row(label, value));
        }
        lines.push(row(
            "Cost",
            crate::cli::session::session_stats_scan::format_optional_cost(snapshot.total_cost),
        ));
        if snapshot.compactions > 0 {
            lines.push(row("Compactions", snapshot.compactions.to_string()));
        }
        lines.push(Line::default());
        lines.push(Line::styled("  Session details", accent));
    }
    lines.push(row("Skills", snapshot.skills.to_string()));
    lines.push(row("Explain", snapshot.explain));
    if let Some(tools) = snapshot.recent_tools {
        lines.push(row("Recent tools", tools));
    }
    if let Some(ws) = ws {
        for (key, time) in [("Started", &ws.created_at), ("Updated", &ws.updated_at)] {
            if !time.is_empty() {
                lines.push(row(key, time.get(..19).unwrap_or(time).replace('T', " ")));
            }
        }
    }
    if let Some(run_id) = snapshot.run_id {
        lines.push(row("Run ID", run_id));
    }
    if let Some(path) = snapshot.journal_path {
        lines.push(row("Journal", path));
    }
    if bound {
        lines.push(Line::default());
        lines.push(action("/session save", "Save for another device"));
        lines.push(action("/session export", "Export Markdown"));
    }
    InfoView::new(title, lines).with_command("/session")
}

fn session_hub_persistence_error(
    state_error: Option<&str>,
    workspace: Option<&astra_services::session_workspace::WorkspaceMetadata>,
) -> Option<String> {
    state_error
        .or_else(|| workspace.and_then(|ws| ws.last_persistence_error.as_deref()))
        .map(str::trim)
        .filter(|error| !error.is_empty())
        .map(|error| {
            format!(
                "degraded: {error} · live session can continue; resume metadata may be stale until the next successful save"
            )
        })
}

fn tilde_session_path(abs: &str) -> String {
    let Some(home) = dirs::home_dir() else {
        return abs.to_string();
    };
    let home = home.to_string_lossy();
    let home = home.trim_end_matches('/');
    if abs == home {
        return "~".to_string();
    }
    let prefix = format!("{home}/");
    if let Some(rest) = abs.strip_prefix(&prefix) {
        return format!("~/{rest}");
    }
    abs.to_string()
}

/// Keep the same journal accounting as the session overview. The transcript
/// is the native place to follow an individual event back to its turn.
pub(crate) fn session_analysis_view(
    sid: &str,
    events: &[astra_services::session_journal::JournalEvent],
) -> crate::tui::bottom_pane::info_view::InfoView {
    use crate::tui::bottom_pane::info_view::InfoView;
    let stats = astra_services::session_analytics::compute_session_stats(sid, events);
    let mut pairs = vec![("Session", sid.to_owned())];
    if let (Some(first), Some(last)) = (events.first(), events.last()) {
        pairs.push(("Started", first.ts.clone()));
        if first.ts != last.ts {
            pairs.push(("Last event", last.ts.clone()));
        }
        if let Some(model) = stats.model.as_ref() {
            pairs.push(("First model", model.clone()));
        }
        pairs.push(("Turns", stats.turn_count.to_string()));
        append_journal_metrics(&mut pairs, &stats);
        if stats.turn_count > 0 {
            pairs.extend(token_usage_rows(
                stats.total_tokens_in,
                stats.total_tokens_out,
                stats.total_cache_read,
                stats.total_cache_creation,
            ));
        }
    } else {
        pairs.push(("Journal", "No local events for this session.".into()));
    }
    pairs.push(("Transcript", format!("/session history {sid}")));
    let short = sid.get(..8).unwrap_or(sid);
    InfoView::from_key_value(&format!("Session analysis · {short}"), pairs)
        .with_command("/session analyze")
}

fn write_session_export(path: &std::path::Path, markdown: &str) -> std::io::Result<()> {
    use std::io::Write;
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(path)?.write_all(markdown.as_bytes())
}

async fn handle_session_export_view(ctx: &mut DispatchContext<'_>, arg: &str) -> SlashResult {
    let Some(sid) = resolve_session_arg(ctx, arg) else {
        return SlashResult::Handled;
    };
    let sid_for_export = sid.clone();
    let export = tokio::task::spawn_blocking(move || {
        let events = astra_services::session_journal::read_journal(&sid_for_export)
            .map_err(|error| format!("Failed to read journal: {error}"))?;
        if events.is_empty() {
            return Ok(None);
        }
        let (workspace, workspace_warning) =
            match astra_services::session_workspace::read_workspace_optional(&sid_for_export) {
                Ok(workspace) => (workspace, None),
                Err(error) => (
                    None,
                    Some(format!(
                        "workspace.yaml is invalid; export omits workspace health metadata: {error}"
                    )),
                ),
            };
        let markdown = crate::cli::slash::slash_session::build_export_markdown(
            &sid_for_export,
            workspace.as_ref(),
            &events,
        );
        let path = format!(
            "astra-session-{}.md",
            chrono::Local::now().format("%Y%m%d-%H%M%S-%3f")
        );
        write_session_export(std::path::Path::new(&path), &markdown)
            .map_err(|error| format!("Failed to write {path}: {error}"))?;
        Ok(Some((path, workspace_warning)))
    })
    .await;
    match export {
        Ok(Ok(Some((path, workspace_warning)))) => {
            if let Some(warning) = workspace_warning {
                ctx.show_info(warning);
            }
            ctx.show_response(format!("Exported {sid} → {path}"));
        }
        Ok(Ok(None)) => {
            ctx.show_info(format!("Session {sid} has no journal events to export."));
        }
        Ok(Err(error)) => ctx.show_error(error),
        Err(error) => ctx.show_error(format!("Session export task failed: {error}")),
    }
    SlashResult::Handled
}

/// Resolve a user-supplied session id (or default-to-current)
/// and surface a helpful error on the common failure modes.
fn resolve_session_arg(ctx: &mut DispatchContext<'_>, arg: &str) -> Option<String> {
    if arg.is_empty() {
        match ctx.state.session_id.clone() {
            Some(id) if !id.is_empty() => Some(id),
            _ => {
                ctx.show_error("No active session — try `/session list` first.".into());
                None
            }
        }
    } else {
        Some(arg.trim().to_string())
    }
}

fn parse_slash(text: &str) -> (&str, &str) {
    split_sub(text)
}

pub(super) fn is_memory_organization(text: &str) -> bool {
    resolved_slash(text) == ("/memory", "organize")
}

pub(super) fn check_memory_organization(state: &SessionState) -> Result<(), &'static str> {
    if !state.runtime_config.memory.enabled {
        return Err("Memory is off. Enable memory in /config before organizing.");
    }
    if state.session_id.as_deref().is_none_or(str::is_empty) {
        return Err("Start or resume a conversation before organizing its memories.");
    }
    if state.plan_mode_active() {
        return Err("Leave Plan mode before organizing memories.");
    }
    Ok(())
}

/// Active controls accept the same unique root prefixes as idle dispatch.
/// Keep literal, ambiguous and conversational text out of the control path.
pub(super) fn resolved_slash(text: &str) -> (&str, &str) {
    let (root, args) = parse_slash(text);
    if !root.starts_with('/') || root.starts_with("//") {
        return ("", "");
    }
    (command_registry::resolve_command(root).unwrap_or(""), args)
}

fn system_info_view(
    snapshot: &SessionHubSnapshot,
    footer: &crate::tui::bottom_pane::footer::Footer,
    width: u16,
    at_turn_start: bool,
) -> crate::tui::bottom_pane::info_view::InfoView {
    let (cwd, branch) = context_environment_from_footer(footer);
    let mut pairs = vec![
        ("Model", snapshot.model.clone()),
        ("Permissions", snapshot.permission.clone()),
        (
            "Workspace",
            cwd.unwrap_or_else(|| snapshot.cwd_fallback.clone()),
        ),
    ];
    if let Some(branch) = branch {
        pairs.push(("Git branch", branch));
    }
    let session = if snapshot.session_id.is_empty() {
        "No active session".into()
    } else {
        snapshot.session_id.clone()
    };
    pairs.extend([
        ("Session", session),
        ("Turn", snapshot.turn.to_string()),
        ("Skills loaded", snapshot.skills.to_string()),
    ]);
    if let Some(tools) = snapshot.recent_tools.as_ref() {
        pairs.push(("Recent tools", tools.clone()));
    }
    pairs.push(("Terminal width", format!("{width} columns")));
    pairs.push(("Version", format!("Astra v{}", env!("CARGO_PKG_VERSION"))));
    let title = if at_turn_start {
        "System info · at turn start"
    } else {
        "System info"
    };
    crate::tui::bottom_pane::info_view::InfoView::from_key_value(title, pairs).with_command("/info")
}

/// Both /info and /context use the last observed workspace. Environment
/// refresh belongs to turn boundaries and never blocks a command on Git.
fn context_environment_from_footer(
    footer: &crate::tui::bottom_pane::footer::Footer,
) -> (Option<String>, Option<String>) {
    (footer.cwd.clone(), footer.git_branch.clone())
}

/// Collect user-visible conversation cells as local evidence. This vector is
/// intentionally not keyed by `ContextAssemblyTrace::turn_index`: the trace
/// represents exact prompt groups, while the TUI transcript represents
/// rendered cells and may have a different shape after resume, tool activity,
/// or server-side compaction.
pub(super) fn collect_visible_conversation(
    history: &[std::sync::Arc<dyn crate::tui::history_cell::HistoryCell>],
) -> Vec<crate::tui::context_panel::model::VisibleConversationItem> {
    use crate::tui::history_cell::{
        assistant::AssistantCell, reasoning::ReasoningCell, user::UserCell,
    };
    let mut visible = Vec::new();
    for cell in history {
        let any = cell.as_any_ref();
        if let Some(u) = any.downcast_ref::<UserCell>() {
            let body = u.text();
            let preview = one_line_preview(body);
            if !preview.is_empty() {
                visible.push(crate::tui::context_panel::model::VisibleConversationItem {
                    role: "user".into(),
                    preview,
                    body: body.to_string(),
                });
            }
        } else if let Some(a) = any.downcast_ref::<AssistantCell>() {
            let body = a.source();
            let preview = one_line_preview(body);
            if !preview.is_empty() {
                visible.push(crate::tui::context_panel::model::VisibleConversationItem {
                    role: "assistant".into(),
                    preview,
                    body: body.to_string(),
                });
            }
        } else if let Some(r) = any.downcast_ref::<ReasoningCell>() {
            let body = r.text();
            let preview = one_line_preview(body);
            if !preview.is_empty() {
                visible.push(crate::tui::context_panel::model::VisibleConversationItem {
                    role: "reasoning".into(),
                    preview,
                    body: body.to_string(),
                });
            }
        }
    }
    visible
}

fn one_line_preview(text: &str) -> String {
    text.lines()
        .find(|l| !l.trim().is_empty())
        .unwrap_or("")
        .trim()
        .chars()
        .take(200)
        .collect()
}

pub(crate) fn diff_info_view(
    scope: &crate::cli::diff_presenter::DiffScope,
    text: &str,
) -> crate::tui::bottom_pane::info_view::InfoView {
    let theme = crate::tui::theme::current();
    let title = match scope {
        crate::cli::diff_presenter::DiffScope::VsHead => "Git diff · working tree",
        crate::cli::diff_presenter::DiffScope::Staged => "Git diff · staged",
        crate::cli::diff_presenter::DiffScope::Unstaged => "Git diff · unstaged",
        crate::cli::diff_presenter::DiffScope::Show { rev } => {
            // Keep the title bounded even when a user supplied an unusually
            // long ref. The Git command itself remains argument based.
            let short = visible_diff_text(rev).chars().take(48).collect::<String>();
            return crate::tui::bottom_pane::info_view::InfoView::new(
                format!("Git diff · show {short}"),
                diff_info_lines(scope, text, theme),
            )
            .with_command("/diff")
            .with_data_rows()
            .with_primary_workspace();
        }
        crate::cli::diff_presenter::DiffScope::StatHead => "Git diff · stat",
    };
    crate::tui::bottom_pane::info_view::InfoView::new(
        title.to_owned(),
        diff_info_lines(scope, text, theme),
    )
    .with_command("/diff")
    .with_data_rows()
    .with_primary_workspace()
}

fn diff_info_lines(
    scope: &crate::cli::diff_presenter::DiffScope,
    text: &str,
    theme: &crate::tui::theme::Theme,
) -> Vec<ratatui::text::Line<'static>> {
    use ratatui::style::Style;
    use ratatui::text::{Line, Span};

    if text.trim().is_empty() {
        return vec![Line::from(Span::styled(
            "No changes in this scope.",
            Style::default().fg(theme.dim),
        ))];
    }
    let stats = crate::cli::diff_presenter::summarize_unified_diff(text);
    let mut lines = Vec::with_capacity(text.lines().count().min(8_001) + 1);
    if !matches!(scope, crate::cli::diff_presenter::DiffScope::StatHead) {
        lines.push(Line::from(Span::styled(
            format!(
                "{} file{} · +{} · -{}",
                stats.files,
                if stats.files == 1 { "" } else { "s" },
                stats.lines_added,
                stats.lines_removed
            ),
            Style::default().fg(theme.dim),
        )));
    }
    for raw in text.lines().take(8_000) {
        let display = visible_diff_text(raw);
        let style = if raw.starts_with("+++") || raw.starts_with("---") {
            Style::default().fg(theme.dim)
        } else if raw.starts_with('+') {
            Style::default().fg(theme.success)
        } else if raw.starts_with('-') {
            Style::default().fg(theme.error)
        } else if raw.starts_with("@@") || raw.starts_with("diff --git ") {
            Style::default().fg(theme.accent)
        } else {
            Style::default().fg(theme.fg)
        };
        lines.push(Line::from(Span::styled(display, style)));
    }
    if text.lines().count() > 8_000 {
        lines.push(Line::from(Span::styled(
            "… diff truncated after 8,000 lines · narrow with a path",
            Style::default().fg(theme.warn),
        )));
    }
    lines
}

fn visible_diff_text(text: &str) -> String {
    text.chars()
        .filter(|character| !character.is_control() || *character == '\t')
        .collect()
}

/// `/context dump [path]` — write a full JSON snapshot of the
/// context-panel state (trace + chat history + environment) to
/// disk for sharing or forensic replay.  When `path` is empty,
/// writes to `~/.astra/context-dumps/<session>-<turn>-<ts>.json`.
///
/// Kept inline so the user sees the output path as a normal
/// scrollback cell instead of tearing down the TUI like the
/// fallback printer would.
fn handle_context_dump(arg: &str, ctx: &mut DispatchContext<'_>) -> SlashResult {
    use crate::tui::history_cell::system::SystemCell;
    let chat_history = crate::tui::collect_chat_turns_for_dump(ctx.chat_widget);
    let path = match crate::cli::context_dump::write_dump_for_repl(
        ctx.state,
        chat_history,
        if arg.is_empty() { None } else { Some(arg) },
    ) {
        Ok(p) => p,
        Err(e) => {
            ctx.chat_widget
                .commit_system(SystemCell::error(format!("/context dump failed: {e}")));
            return SlashResult::Handled;
        }
    };
    ctx.chat_widget.commit_system(SystemCell::info(format!(
        "Context snapshot written to {}",
        path.display()
    )));
    SlashResult::Handled
}

// ── /inspect dispatch ────────────────────────────────────────────────
#[cfg(test)]
fn inspection_for_command(
    state: &SessionState,
    args: &str,
) -> Option<crate::tui::inspection::WorkbenchInspection> {
    filter_inspection(crate::tui::inspection::inspect_workbench(state), args)
}

fn filter_inspection(
    mut inspection: crate::tui::inspection::WorkbenchInspection,
    args: &str,
) -> Option<crate::tui::inspection::WorkbenchInspection> {
    let key = args.trim();
    if !key.is_empty() {
        inspection.sections.retain(|section| section.key == key);
    }
    (!inspection.sections.is_empty()).then_some(inspection)
}

fn handle_inspect_dispatch(args: &str, ctx: &mut PanelContext<'_>) -> SlashResult {
    use crate::tui::bottom_pane::info_view::InfoView;
    let Some(mut inspection) = filter_inspection((ctx.inspection)(), args) else {
        let command =
            command_registry::resolve_command_meta("/inspect").expect("registered inspector");
        ctx.show_error(format!("Usage: {}", command.tui_usage(None)));
        return SlashResult::Handled;
    };
    let title = if ctx.during_turn {
        for section in &mut inspection.sections {
            section.source = section.source.replace("captured now", "at turn start");
        }
        "Runtime Inspector · at turn start"
    } else {
        "Runtime Inspector"
    };
    ctx.bottom_pane.push_view(Box::new(
        InfoView::from_inspection(title, inspection)
            .with_command(format!("/inspect {args}").trim())
            .with_primary_workspace(),
    ));
    SlashResult::Handled
}

// ── /reflect dispatch ───────────────────────────────────────────────
fn handle_reflect_dispatch(args: &str, ctx: &mut DispatchContext<'_>) -> SlashResult {
    use crate::cli::session::session_runtime::current_access_token;
    use crate::cli::slash::slash_state::{is_reflect_diff_request, render_reflect_diff};
    use crate::tui::bottom_pane::info_view::InfoView;

    if is_reflect_diff_request(args) {
        let body = render_reflect_diff(ctx.state);
        let lines = body.lines().map(str::to_owned).collect();
        ctx.bottom_pane.push_view(Box::new(
            InfoView::from_plain("Reflection · Session Delta", lines)
                .with_command("/reflect diff")
                .with_primary_workspace(),
        ));
        return SlashResult::Handled;
    }

    let Some(session_id) = ctx
        .state
        .session_id
        .as_deref()
        .filter(|session_id| !session_id.trim().is_empty())
        .map(ToOwned::to_owned)
    else {
        ctx.show_error("Reflect needs an active session.".into());
        return SlashResult::Handled;
    };
    ctx.show_response("Loading session reflection…".into());
    SlashResult::background_read(SlashBackgroundRead::Reflection {
        session_id,
        api: ctx.api.clone(),
        profile: ctx.profile.map(str::to_owned),
        token: current_access_token(ctx.profile),
        args: args.to_owned(),
    })
}

#[cfg(test)]
mod routing_tests {
    use super::{
        BackgroundTasksCommandRoute, CONTEXT_USAGE_MESSAGE, ConfigCommandRoute, HelpCommandRoute,
        HistoryCommandRoute, MODEL_PICKER_FOOTER_HINT, MODEL_THINKING_PICKER_FOOTER_HINT,
        MemoryCommandRoute, SkillCommandRoute, WorkCommandRoute, background_tasks_command_route,
        check_memory_organization, config_command_route, context_breakdown_for_panel,
        context_dump_argument, explain_command_for_command, explain_mode_for_command,
        help_command_route, history_command_route, is_compact_command, is_memory_organization,
        is_model_picker_request, keyboard_shortcut_pairs, memory_command_route,
        skill_command_route, work_command_route,
    };
    use crate::cli::command_registry;
    use crate::cli::session::session_state::{ExplainMode, SessionState};
    use crate::tui::context_panel::{
        ContextSnapshot,
        model::{SessionSummary, VisibleConversationItem},
    };
    use astra_turn_core::context_assembly_trace::ContextAssemblyTrace;

    #[test]
    fn config_route_marks_non_editor_forms_unavailable_in_tui() {
        for form in [
            "show",
            "paths",
            "sources",
            "diff",
            "export ./runtime.toml",
            "help",
        ] {
            assert_eq!(
                config_command_route(form),
                Ok(ConfigCommandRoute::Unsupported),
                "{form} has no native editor action"
            );
        }
    }

    #[test]
    fn config_route_opens_panel_for_edit_forms() {
        assert_eq!(config_command_route(""), Ok(ConfigCommandRoute::Panel));
        assert_eq!(config_command_route("edit"), Ok(ConfigCommandRoute::Panel));
    }

    #[test]
    fn help_keys_is_a_native_keyboard_shortcut_surface() {
        assert_eq!(help_command_route(""), HelpCommandRoute::Commands);
        assert_eq!(help_command_route(" keys "), HelpCommandRoute::Keys);
        assert_eq!(
            help_command_route("commands"),
            HelpCommandRoute::Unsupported
        );

        let bindings = keyboard_shortcut_pairs();
        assert!(bindings.iter().any(|(key, hint)| {
            *key == "Ctrl+Q" && hint.contains("next turn") && hint.contains("idle")
        }));
        assert!(bindings.iter().any(|(key, _)| *key == "Ctrl+O"));
        assert!(bindings.iter().any(|(key, _)| *key == "Ctrl+G"));
        assert!(bindings.iter().any(|(key, _)| *key == "Ctrl+E"));
        assert!(bindings.iter().any(|(key, _)| *key == "Shift+Down"));
        for shortcut in [
            "Ctrl+T",
            "Ctrl+C",
            "Ctrl+D",
            "Shift+Tab",
            "Alt+R",
            "Alt+U",
            "/",
            "@",
            "$",
        ] {
            assert!(
                bindings.iter().any(|(key, _)| key.starts_with(shortcut)),
                "{shortcut}"
            );
        }
    }

    #[test]
    fn session_export_never_replaces_an_existing_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("session.md");
        super::write_session_export(&path, "original").unwrap();
        let error = super::write_session_export(&path, "replacement").unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::AlreadyExists);
        assert_eq!(std::fs::read_to_string(path).unwrap(), "original");
    }

    #[tokio::test]
    async fn exporting_empty_permission_history_leaves_the_destination_untouched() {
        let directory = crate::tests::test_temp_dir();
        let path = directory.path().join("trace.jsonl");
        std::fs::write(&path, "old contents").unwrap();
        assert_eq!(super::export_permission_trace(&path, &[]).await.unwrap(), 0);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "old contents");
        let rows = vec![r#"{"tool":"read"}"#.into(), r#"{"tool":"list"}"#.into()];
        assert_eq!(
            super::export_permission_trace(&path, &rows).await.unwrap(),
            2
        );
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            format!("{}\n", rows.join("\n"))
        );
        assert!(
            super::export_permission_trace(directory.path(), &rows)
                .await
                .is_err()
        );
    }

    fn view_text(view: &dyn crate::tui::bottom_pane::view::BottomPaneView) -> String {
        let area = ratatui::layout::Rect::new(0, 0, 100, 20);
        let mut buf = ratatui::buffer::Buffer::empty(area);
        view.render(area, &mut buf);
        crate::tui::testing::render::buffer_to_string(&buf)
    }

    #[test]
    fn system_info_marks_active_snapshots_and_closes_without_reopening_itself() {
        use crate::tui::bottom_pane::view::BottomPaneView;
        use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
        let mut state = SessionState::default();
        state.session_id = Some("info-session".into());
        state.model = Some("model-x".into());
        let snapshot = super::session_hub_snapshot(&state);
        let mut footer = crate::tui::bottom_pane::footer::Footer::new();
        footer.cwd = Some("~/work/astra".into());
        footer.git_branch = Some("feature/workbench".into());
        for active in [false, true] {
            let mut view = super::system_info_view(&snapshot, &footer, 100, active);
            let text = view_text(&view);
            assert_eq!(text.contains("at turn start"), active, "{text}");
            for fact in [
                "info-session",
                "model-x",
                "~/work/astra",
                "feature/workbench",
                "100 columns",
            ] {
                assert!(text.contains(fact), "{text}");
            }
            view.handle_key(KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE));
            assert!(view.completion().unwrap().reopen.is_none());
        }
    }

    #[test]
    fn session_analysis_uses_journal_metrics_and_links_to_the_native_transcript() {
        use astra_services::session_journal::JournalEvent;
        let sid = "session-check";
        let mut turn = JournalEvent::turn(Some(sid), 1, None, "hello", "world", 3, 40, 20, 1250);
        turn.cache_read_tokens = Some(10);
        turn.cache_creation_tokens = Some(5);
        let approval =
            JournalEvent::approval_required(Some(sid), Some(1), "req", "read", "tool", None);
        let text = view_text(&super::session_analysis_view(sid, &[turn, approval]));
        for fact in [
            "1250 ms average",
            "3 · 0 failed",
            "1 requests",
            "75",
            "55 / 20",
            "10 cache read",
            "5 cache write",
            "/session history session-check",
        ] {
            assert!(text.contains(fact), "missing {fact} in {text}");
        }
        assert!(!text.contains("analyze deep"));
        let empty = view_text(&super::session_analysis_view("一个长的会话标识", &[]));
        assert!(empty.contains("No local events"), "{empty}");
        assert!(!empty.contains("Total tokens"), "{empty}");
    }

    #[test]
    fn model_info_shows_only_published_rates_and_distinguishes_session_usage() {
        let mut model = crate::cli::session::session_runtime::ServerModelSelection {
            name: "example".into(),
            context_window: Some(32000),
            offering_id: "id-1".into(),
            pricing: None,
        };
        let rows = super::model_info_rows(&model, false);
        assert!(rows.contains(&("Context window", "32000 tokens".into())));
        assert!(rows.iter().any(|(key, _)| *key == "Pricing"));
        assert!(!rows.iter().any(|(key, _)| *key == "Session usage"));
        model.pricing = Some(astra_services::models::PricingData {
            prompt: 0.000002,
            completion: 0.000005,
            cache_read: Some(0.0),
            cache_write: None,
        });
        let rows = super::model_info_rows(&model, true);
        assert!(rows.contains(&("Fresh input", "$2.000 / 1M tokens".into())));
        assert!(rows.contains(&("Cache read", "$0.000 / 1M tokens".into())));
        assert!(!rows.iter().any(|(key, _)| *key == "Cache write"));
        assert!(rows.iter().any(|(key, _)| *key == "Session usage"));
    }

    #[test]
    fn inspect_filters_the_same_evidence_shown_by_the_full_report() {
        let state = SessionState::default();
        let full = super::inspection_for_command(&state, "").unwrap();
        let command = command_registry::resolve_command_meta("/inspect").unwrap();
        assert_eq!(full.sections.len(), command.visible_tui_subcommands().len());
        for &(key, _) in command.visible_tui_subcommands() {
            let filtered = super::inspection_for_command(&state, key).unwrap();
            let original = full.sections.iter().find(|s| s.key == key).unwrap();
            assert_eq!(filtered.sections.as_slice(), std::slice::from_ref(original));
            assert!(!original.facts.is_empty());
        }
        assert!(super::inspection_for_command(&state, "context unexpected").is_none());
    }

    #[test]
    fn active_help_and_info_can_close_without_adding_navigation_to_the_transcript() {
        use crate::tui::bottom_pane::BottomPane;
        use crate::tui::chat_widget::ChatWidget;
        use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
        let mut pane = BottomPane::new();
        let mut chat = ChatWidget::new("session");
        let snapshot = super::session_hub_snapshot(&SessionState::default());
        for command in ["/help", "/help keys", "/info"] {
            assert!(super::open_active_local_view(
                command, &mut pane, &mut chat, &snapshot, 80
            ));
            assert!(pane.has_active_view());
            pane.handle_key(KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE));
            assert!(!pane.has_active_view());
            assert!(chat.history().is_empty());
        }
    }

    #[test]
    fn stats_commands_use_scoped_reads_for_idle_and_live_sessions() {
        use super::{SlashBackgroundRead, StatsSource};
        let mut state = SessionState::default();
        state.turn = 17;
        let snapshot = super::session_hub_snapshot(&state);
        let turn = super::turn_stats(&state);
        state.turn = 18;
        state.session_id = Some("bound-session".into());
        state.session_attachment_epoch = 1;
        let mut pane = crate::tui::bottom_pane::BottomPane::new();
        let mut chat = crate::tui::chat_widget::ChatWidget::new("bound-session");
        let active = || StatsSource::Active {
            snapshot: &snapshot,
            stats: &turn,
            session_id: "bound-session".into(),
            attachment_epoch: 1,
        };
        for &(token, _) in command_registry::resolve_command_meta("/stats")
            .unwrap()
            .visible_tui_subcommands()
        {
            for (source, running) in [(StatsSource::Idle(&state), false), (active(), true)] {
                let Some(SlashBackgroundRead::Stats {
                    panel,
                    attachment_epoch,
                    session_id,
                    rows,
                    at_turn_start,
                }) = super::stats_command(token, source, &mut pane, &mut chat)
                else {
                    panic!("missing stats read for {token}");
                };
                assert_eq!(Some(panel), super::stats_panel(token));
                assert_eq!(attachment_epoch, 1);
                assert_eq!(session_id, "bound-session");
                assert_eq!(at_turn_start, running);
                if token == "overview" {
                    let turns = rows.iter().find(|(key, _)| *key == "Turns").unwrap();
                    assert_eq!(turns.1, if running { "17" } else { "18" });
                }
                assert!(
                    !pane.has_active_view(),
                    "a pending read must not take focus"
                );
            }
        }
        assert!(super::stats_command("invalid", active(), &mut pane, &mut chat).is_none());
        assert!(!pane.has_active_view());
        assert!(super::stats_command("", active(), &mut pane, &mut chat).is_none());
        assert!(pane.has_active_view());
    }

    #[test]
    fn every_statistics_picker_row_routes_like_its_typed_command() {
        use crate::tui::bottom_pane::view::{BottomPaneView, ViewResult};
        use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
        let stats = command_registry::resolve_command_meta("/stats").unwrap();
        for &(token, _) in stats.visible_tui_subcommands() {
            let mut picker = super::stats_picker();
            for ch in token.chars() {
                picker.handle_key(KeyEvent::new(KeyCode::Char(ch), KeyModifiers::NONE));
            }
            picker.handle_key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE));
            let Some(ViewResult::Stats(panel)) = picker.completion().unwrap().result else {
                panic!("No statistics action for {token}");
            };
            assert_eq!(Some(panel), super::stats_panel(token), "{token}");
        }
        assert_eq!(super::stats_panel("unknown"), None);
    }

    #[test]
    fn mcp_guide_covers_every_native_action_even_before_connecting() {
        let mcp = command_registry::resolve_command_meta("/mcp").unwrap();
        for count in [0, 1, 3] {
            let guide = super::mcp_command_guide(count);
            for &(action, description) in mcp.visible_tui_subcommands() {
                let usage = mcp.tui_usage(Some(action));
                assert!(
                    guide.contains(&format!("{usage}  {description}")),
                    "{guide}"
                );
            }
            assert!(!guide.contains("/mcp add"), "{guide}");
            assert_eq!(guide.contains("No MCP servers connected"), count == 0);
        }
    }

    #[test]
    fn history_routes_only_to_the_canonical_transcript_workspace() {
        assert_eq!(history_command_route(""), HistoryCommandRoute::Transcript);
        assert_eq!(
            history_command_route(" grep old text "),
            HistoryCommandRoute::Unsupported
        );
    }

    #[tokio::test]
    async fn compact_resolves_restored_preferences_before_the_first_chat() {
        use astra_turn_types::{ModelSelector, RequestedModelPolicy};
        use wiremock::{Mock, MockServer, ResponseTemplate, matchers::path};
        let server = MockServer::start().await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let mut state = SessionState::default();
        state.model = Some("chosen".into());
        state.cli_context.requested_model_policy = Some(RequestedModelPolicy::Fixed {
            selector: ModelSelector::OfferingId {
                offering_id: "pinned".into(),
            },
        });
        state.runtime_config.memory.enabled = false;
        let mut request = super::compact_request(&state, None);
        assert!(request.memory_disabled);
        super::resolve_compact_model(&api, "token", &mut request)
            .await
            .unwrap();
        assert_eq!(request.model_selection.unwrap().offering_id, "pinned");
        assert!(server.received_requests().await.unwrap().is_empty());

        let model = serde_json::json!({
            "offering_id": "named", "access_id": "self-hosted", "access_kind": "self_hosted",
            "access_label": "Self-hosted", "execution_placement": "server", "name": "chosen",
            "provider": "openai", "is_active": true, "context_window": 8192,
            "supports_image_input": false
        });
        Mock::given(path("/models"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({"items":[model], "limit":200, "total":1,
                "next_cursor":null, "catalog_revision":"sha256:catalog"})),
            )
            .expect(1)
            .mount(&server)
            .await;
        state.cli_context.select_model(Some("chosen"));
        let mut named = super::compact_request(&state, None);
        super::resolve_compact_model(&api, "token", &mut named)
            .await
            .unwrap();
        assert_eq!(named.model_selection.unwrap().offering_id, "named");

        Mock::given(path("/model-access"))
            .respond_with(ResponseTemplate::new(200).set_body_json(
                serde_json::json!({"accesses":[], "offerings":[model],
                "default_offering_id":"named", "next_cursor":null, "total":1, "limit":50,
                "default_resolution": {"state":"selected", "offering_id":"named",
                    "source":"astra", "scope":"effective_catalog"},
                "observed_at":"2026-09-21T00:00:00Z", "catalog_revision":"sha256:catalog"}),
            ))
            .expect(1)
            .mount(&server)
            .await;
        let mut default = super::compact_request(&SessionState::default(), None);
        super::resolve_compact_model(&api, "token", &mut default)
            .await
            .unwrap();
        assert_eq!(default.model_selection.unwrap().offering_id, "named");
    }

    #[test]
    fn compact_is_a_real_command_but_literal_escape_stays_conversation() {
        assert!(is_compact_command("/compact"));
        assert!(is_compact_command("/compact extra"));
        assert!(!is_compact_command("//compact"));
        assert!(!is_compact_command("talk about /compact"));
    }

    #[test]
    fn model_picker_footer_warns_about_thinking_follow_up() {
        assert!(MODEL_PICKER_FOOTER_HINT.contains("thinking mode"));
        assert!(MODEL_THINKING_PICKER_FOOTER_HINT.contains("finish model selection"));
    }

    #[test]
    fn hidden_model_list_alias_remains_a_typed_picker_dispatch() {
        let model = command_registry::resolve_command_meta("/model").expect("model command");
        assert!(
            model.subcommands.iter().any(|(name, _)| *name == "list"),
            "the shared command parser must retain the typed `/model list` alias"
        );
        assert!(
            model
                .visible_tui_subcommands()
                .iter()
                .all(|(name, _)| *name != "list"),
            "the redundant picker alias must stay out of TUI completion"
        );

        assert!(is_model_picker_request("/model"));
        assert!(is_model_picker_request("/model list"));
        assert!(!is_model_picker_request("/model info"));
        assert!(!is_model_picker_request("/model gpt-5"));
        assert!(!is_model_picker_request("/context"));
        assert_eq!(
            super::active_model_override("/model gpt-5"),
            Some(Some("gpt-5".into()))
        );
        assert_eq!(super::active_model_override("/model clear"), Some(None));
        for text in [
            "/model",
            "/model list",
            "/model info",
            "/model add",
            "/model manage",
            "please use /model gpt-5",
        ] {
            assert_eq!(super::active_model_override(text), None, "{text}");
        }
    }

    #[test]
    fn memory_organization_requires_an_enabled_bound_chat_outside_plan_mode() {
        assert!(is_memory_organization(" /memory  organize "));
        for other in [
            "//memory organize",
            "/memory organize extra",
            "/memory",
            "/memory search organize",
        ] {
            assert!(!is_memory_organization(other));
        }
        let mut state = SessionState::default();
        state.runtime_config.memory.enabled = true;
        assert!(check_memory_organization(&state).is_err());
        state.set_session_id("chat");
        assert_eq!(check_memory_organization(&state), Ok(()));
        state.runtime_config.memory.enabled = false;
        assert!(
            check_memory_organization(&state)
                .unwrap_err()
                .contains("/config")
        );
        state.runtime_config.memory.enabled = true;
        crate::cli::slash::slash_plan::ensure_local_plan_mode(&mut state, "plan");
        assert!(check_memory_organization(&state).is_err());
    }

    #[test]
    fn memory_context_only_offers_reads_from_the_current_recorded_turn() {
        use crate::cli::session::session_state::LocalContextAssemblyTrace;
        use crate::tui::bottom_pane::view::{BottomPaneView, ViewResult};
        use astra_turn_core::context_assembly_trace::MemoryInjection;
        use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

        let mut state = SessionState::default();
        state.set_session_id("current");
        state.turn = 3;
        state.runtime_config.memory.enabled = true;
        let mut trace = ContextAssemblyTrace {
            session_id: "current".into(),
            ..Default::default()
        };
        trace.token_budget.total_used = 120;
        trace.system_prompt.repository_memories = vec![MemoryInjection {
            excerpt_sha256: None,
            is_topic: false,
            memory_id: "-note with spaces".into(),
            memory_type: "profile".into(),
            content_preview: "Keep replies short".into(),
            tokens: 6,
            relevance_score: 1.0,
        }];
        state.latest_context_assembly_trace = Some(LocalContextAssemblyTrace {
            local_turn: 3,
            trace,
        });
        let select = |state: &SessionState, recovered| {
            let mut picker = super::memory_context_picker(state, recovered);
            picker.handle_key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE));
            let Some(ViewResult::InsertCommand(command)) = picker.completion().unwrap().result
            else {
                panic!("expected an editable command")
            };
            command
        };
        let panel_notes = |state: &SessionState, recovered| {
            let panel =
                context_breakdown_for_panel(state, &mut ContextSnapshot::default(), recovered);
            if !recovered {
                assert_eq!(panel.total_used, 120, "keep historical usage diagnostics");
            }
            panel.memory_focus.prompt_injected
        };
        assert!(panel_notes(&state, false).is_empty());
        let legacy = view_text(&super::memory_context_picker(&state, false));
        assert!(legacy.contains("Memory details unavailable"));
        assert!(!legacy.contains("Keep replies short"));
        assert_eq!(select(&state, false), "/memory search");
        let cached = state.latest_context_assembly_trace.as_mut().unwrap();
        cached.trace.system_prompt.memory_admission_recorded = true;
        assert_eq!(panel_notes(&state, false)[0].preview, "Keep replies short");
        assert!(panel_notes(&state, true).is_empty());
        state.runtime_config.memory.enabled = false;
        assert!(panel_notes(&state, false).is_empty());
        state.runtime_config.memory.enabled = true;
        let cached = state.latest_context_assembly_trace.as_mut().unwrap();
        let mut invalid = cached.trace.system_prompt.repository_memories[0].clone();
        invalid.memory_id.clear();
        cached.trace.system_prompt.repository_memories.push(invalid);
        let partial = view_text(&super::memory_context_picker(&state, false));
        assert!(partial.contains("1 of 2 excerpts available"));
        let command = select(&state, false);
        assert!(
            matches!(memory_command_route(command.strip_prefix("/memory ").unwrap()),
            Ok(MemoryCommandRoute::Show(id)) if id == "-note with spaces")
        );
        assert_eq!(select(&state, true), "/memory search");
        state.turn += 1;
        assert!(panel_notes(&state, false).is_empty());
        assert_eq!(select(&state, false), "/memory search");
        state.turn -= 1;
        let cached = state.latest_context_assembly_trace.as_mut().unwrap();
        cached.trace.session_id = "other".into();
        assert!(panel_notes(&state, false).is_empty());
        assert_eq!(select(&state, false), "/memory search");
        let cached = state.latest_context_assembly_trace.as_mut().unwrap();
        cached.trace.session_id = "current".into();
        cached.trace.system_prompt.repository_memories.clear();
        let empty = view_text(&super::memory_context_picker(&state, false));
        assert!(empty.contains("Index not checked"));
        let cached = state.latest_context_assembly_trace.as_mut().unwrap();
        cached.trace.system_prompt.memory_organization = Some(
            astra_turn_core::context_assembly_trace::MemoryOrganizationCoverage {
                user_messages: 2,
                history_limited: true,
                notes_limited: false,
            },
        );
        let organized = view_text(&super::memory_context_picker(&state, false));
        assert!(organized.contains("2 user messages (partial history)"));
        assert!(organized.contains("0 saved previews"));
        assert!(!organized.contains("Index not checked"));
        let summary =
            |recovered, previous| super::new_organization_summary(&state, recovered, previous);
        assert!(
            summary(false, Some("prior"))
                .unwrap()
                .contains("partial history")
        );
        assert!(summary(true, None).is_none());
        let cached = state.latest_context_assembly_trace.as_ref().unwrap();
        assert!(summary(false, Some(&cached.trace.turn_id)).is_none());
        let cached = state.latest_context_assembly_trace.as_mut().unwrap();
        cached.trace.system_prompt.memory_organization = None;
        assert!(super::new_organization_summary(&state, false, None).is_none());
        let cached = state.latest_context_assembly_trace.as_mut().unwrap();
        cached.trace.system_prompt.memory_index.outcome =
            astra_turn_types::MemoryRetrievalOutcome::Complete;
        assert!(
            view_text(&super::memory_context_picker(&state, false)).contains("No eligible notes")
        );
        let cached = state.latest_context_assembly_trace.as_mut().unwrap();
        cached
            .trace
            .system_prompt
            .memory_history
            .ids
            .push("old-note".into());
        cached.trace.system_prompt.memory_history.results = 1;
        assert_eq!(select(&state, false), "/memory show -- old-note");
        let cached = state.latest_context_assembly_trace.as_mut().unwrap();
        cached.trace.system_prompt.memory_opening_issue =
            Some("The memory check timed out.".into());
        let failed = view_text(&super::memory_context_picker(&state, false));
        assert!(failed.contains("The memory check timed out."));
        assert!(!failed.contains("No eligible notes"));
        state.runtime_config.memory.enabled = false;
        assert_eq!(select(&state, false), "/config");
    }

    #[test]
    fn memory_route_keeps_discovery_actions_native_and_marks_the_rest_unsupported() {
        for args in ["", "list", "ls"] {
            assert_eq!(
                memory_command_route(args),
                Ok(MemoryCommandRoute::List(Default::default()))
            );
        }
        let listed = memory_command_route(
            "list --type working --limit 2 --cursor aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        )
        .unwrap();
        assert_eq!(
            listed,
            MemoryCommandRoute::List(crate::cli::cli_config::cli_args::MemoryListArgs {
                memory_type: Some("working".into()),
                limit: 2,
                cursor: Some("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into()),
            })
        );
        assert!(memory_command_route("list --limit 0").is_err());
        assert!(
            memory_command_route("list --type bad")
                .unwrap_err()
                .contains("procedural")
        );
        assert_eq!(
            memory_command_route("search auth preferences"),
            Ok(MemoryCommandRoute::Search(
                crate::cli::cli_config::cli_args::MemorySearchArgs {
                    memory_type: None,
                    query: vec!["auth preferences".into()],
                }
            ))
        );
        assert!(
            matches!(memory_command_route("search --type profile code style"),
            Ok(MemoryCommandRoute::Search(args)) if args.memory_type.as_deref() == Some("profile") && args.query.join(" ") == "code style")
        );
        assert!(memory_command_route("search --type bad query").is_err());
        assert_eq!(
            memory_command_route("show mem_123"),
            Ok(MemoryCommandRoute::Show("mem_123".into()))
        );
        assert_eq!(
            memory_command_route("forget mem_123 --reason 'no longer true' --if-session-id case"),
            Ok(MemoryCommandRoute::Forget(
                crate::cli::cli_config::cli_args::MemoryForgetArgs {
                    memory_id: "mem_123".into(),
                    reason: Some("no longer true".into()),
                    if_session_id: Some("case".into()),
                }
            ))
        );
        assert!(memory_command_route("forget").is_err());
        assert_eq!(
            memory_command_route("inspect mem_123"),
            Ok(MemoryCommandRoute::Unsupported)
        );
        assert_eq!(
            memory_command_route("search"),
            Ok(MemoryCommandRoute::Unsupported)
        );
        assert_eq!(
            memory_command_route("stats"),
            Ok(MemoryCommandRoute::Health)
        );
        assert_eq!(
            memory_command_route("health"),
            Ok(MemoryCommandRoute::Health)
        );
        assert_eq!(
            memory_command_route("session"),
            Ok(MemoryCommandRoute::Unsupported)
        );
        assert_eq!(
            memory_command_route("help"),
            Ok(MemoryCommandRoute::Unsupported)
        );
    }

    #[test]
    fn work_route_separates_catalog_from_current_session_tasks() {
        assert_eq!(work_command_route(""), WorkCommandRoute::Catalog);
        assert_eq!(work_command_route("list"), WorkCommandRoute::Catalog);
        assert_eq!(work_command_route("status"), WorkCommandRoute::Tasks);
        assert_eq!(
            work_command_route(" execution "),
            WorkCommandRoute::Execution
        );
        assert_eq!(
            work_command_route("start ship the durable flow"),
            WorkCommandRoute::Start("ship the durable flow".into())
        );
        assert_eq!(work_command_route("start"), WorkCommandRoute::MissingGoal);
        assert_eq!(
            work_command_route("continue work-1 ship the next step"),
            WorkCommandRoute::Continue {
                work_id: "work-1".into(),
                message: "ship the next step".into(),
            }
        );
        assert_eq!(
            work_command_route("continue work-1"),
            WorkCommandRoute::MissingContinueInput
        );
        assert_eq!(
            work_command_route("continue"),
            WorkCommandRoute::MissingContinueInput
        );
        assert_eq!(
            work_command_route("retry"),
            WorkCommandRoute::MissingRetryInput
        );
        assert_eq!(
            work_command_route("retry tui-work-turn-1"),
            WorkCommandRoute::Retry("tui-work-turn-1".into())
        );
        assert_eq!(
            work_command_route("execution extra"),
            WorkCommandRoute::Unsupported
        );
    }

    #[test]
    fn explain_route_matches_the_shared_slash_contract() {
        assert_eq!(explain_mode_for_command(""), Ok(ExplainMode::On));
        assert_eq!(explain_mode_for_command("on"), Ok(ExplainMode::On));
        assert_eq!(
            explain_mode_for_command("verbose"),
            Ok(ExplainMode::Verbose)
        );
        assert_eq!(explain_mode_for_command("off"), Ok(ExplainMode::Off));
        assert!(explain_mode_for_command("typo").is_err());
        let command = explain_command_for_command("--format html").unwrap();
        assert_eq!(command.mode, None);
        assert_eq!(
            command.report_format,
            Some(astra_config::runtime_config::ExplainReportFormat::Html)
        );
    }

    #[test]
    fn tasks_route_only_accepts_the_root_form() {
        assert_eq!(
            background_tasks_command_route(""),
            BackgroundTasksCommandRoute::Open
        );
        assert_eq!(
            background_tasks_command_route("   "),
            BackgroundTasksCommandRoute::Open
        );
        assert_eq!(
            background_tasks_command_route("list"),
            BackgroundTasksCommandRoute::Unsupported
        );
    }

    #[test]
    fn skill_routes_keep_required_arguments_and_reject_unsupported_actions() {
        assert_eq!(skill_command_route(""), SkillCommandRoute::Browse);
        assert_eq!(skill_command_route("browse"), SkillCommandRoute::Browse);
        assert_eq!(skill_command_route("list"), SkillCommandRoute::List(None));
        assert_eq!(
            skill_command_route("search  code review "),
            SkillCommandRoute::List(Some("code review"))
        );
        for form in ["info demo", "show demo", "info $demo"] {
            assert_eq!(skill_command_route(form), SkillCommandRoute::Info("demo"));
        }
        assert_eq!(skill_command_route("refresh"), SkillCommandRoute::Refresh);
        for form in [
            "install demo",
            "info",
            "info $",
            "search",
            "refresh demo",
            "list extra",
        ] {
            assert!(
                matches!(skill_command_route(form), SkillCommandRoute::Invalid(_)),
                "{form}"
            );
        }
    }

    #[tokio::test]
    async fn skill_search_and_info_use_visible_metadata_without_loading_instructions() {
        use crate::tui::bottom_pane::{BottomPane, view::BottomPaneView};
        use astra_runtime::skills::{BundledSkillProvider, SkillManifest, UnifiedSkillRegistry};
        use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
        use ratatui::{buffer::Buffer, layout::Rect};

        let provider = BundledSkillProvider::new();
        for (name, visible) in [("hidden", false), ("review", true), ("verify", true)] {
            provider
                .register(
                    SkillManifest {
                        name: name.into(),
                        user_invocable: visible,
                        description: format!("Trace {name} changes"),
                        category: Some("quality".into()),
                        tags: vec!["rust".into()],
                        ..Default::default()
                    },
                    "private instructions".into(),
                )
                .unwrap();
        }
        let mut registry = UnifiedSkillRegistry::new();
        assert!(super::skill_picker(&registry, None).is_none());
        registry.add_provider(Box::new(provider));
        registry.discover_local_bootstrap().await.unwrap();
        assert!(super::skill_picker(&registry, Some("hidden")).is_none());
        assert!(super::skill_picker(&registry, Some("review missing")).is_none());
        assert!(super::skill_info_view(&registry, "hidden").is_none());
        assert!(super::skill_info_view(&registry, "missing").is_none());

        let mut picker = super::skill_picker(&registry, Some("Rust TRACE quality")).unwrap();
        for code in [KeyCode::Char('v'), KeyCode::Char('e'), KeyCode::Enter] {
            picker.handle_key(KeyEvent::new(code, KeyModifiers::NONE));
        }
        let result = picker.completion().unwrap().result.unwrap();
        let mut pane = BottomPane::new();
        super::handle_display_view_result(result, &mut pane);
        assert_eq!(pane.composer.text(), "$verify ");

        let view = super::skill_info_view(&registry, "review").unwrap();
        let area = Rect::new(0, 0, 80, 16);
        let mut buffer = Buffer::empty(area);
        view.render(area, &mut buffer);
        let text = buffer
            .content()
            .iter()
            .map(|cell| cell.symbol())
            .collect::<String>();
        for fact in [
            "$review",
            "bundled",
            "Trace review changes",
            "quality",
            "rust",
        ] {
            assert!(text.contains(fact), "missing {fact}: {text}");
        }
        assert!(!text.contains("private instructions"));
        assert!(registry.get_loaded_skill("review").is_none());
    }

    #[test]
    fn context_usage_message_is_aligned() {
        assert_eq!(
            CONTEXT_USAGE_MESSAGE,
            "Usage: /context — open the context panel\n       /context dump [path] — write a JSON snapshot."
        );
    }

    #[test]
    fn context_dump_requires_an_exact_command_token() {
        assert_eq!(context_dump_argument("dump"), Some(""));
        assert_eq!(
            context_dump_argument("dump   snapshot.json"),
            Some("snapshot.json")
        );
        assert_eq!(context_dump_argument("dumpster"), None);
        assert_eq!(context_dump_argument("dumpster output.json"), None);
        assert_eq!(context_dump_argument(""), None);
    }

    #[test]
    fn context_panel_uses_committed_trace_when_observability_ring_is_empty() {
        let mut state = SessionState::default();
        state.latest_context_assembly_trace = Some(
            crate::cli::session::session_state::LocalContextAssemblyTrace {
                local_turn: 7,
                trace: ContextAssemblyTrace {
                    turn_id: "turn-7".into(),
                    token_budget: astra_turn_core::context_assembly_trace::TokenBudgetTrace {
                        max_tokens: 100_000,
                        system_prompt_tokens: 5_000,
                        history_tokens: 12_000,
                        tool_schema_tokens: 3_000,
                        user_message_tokens: 200,
                        total_used: 20_200,
                        ..Default::default()
                    },
                    ..Default::default()
                },
            },
        );
        let mut snapshot = ContextSnapshot::default();

        let breakdown = context_breakdown_for_panel(&state, &mut snapshot, false);

        assert_eq!(breakdown.limit, 100_000);
        assert_eq!(breakdown.total_used, 20_200);
        assert!(
            breakdown
                .categories
                .iter()
                .any(|category| category.tokens == 12_000)
        );
    }

    #[test]
    fn context_panel_keeps_session_and_history_visible_without_a_trace() {
        let mut state = SessionState::default();
        state.session_id = Some("session-context".into());
        state.turn = 3;
        state.model = Some("model-x".into());
        state.total_prompt_tokens = 1_200;
        state.total_completion_tokens = 600;
        let mut snapshot = ContextSnapshot::default();
        snapshot.session = Some(SessionSummary {
            session_id: "session-context".into(),
            turn: 3,
            model: Some("model-x".into()),
            total_cost: Some(0.01),
            prompt_tokens: 1_200,
            completion_tokens: 600,
            cache_read_tokens: 0,
            cache_creation_tokens: 0,
            canonical_conversation: None,
            request_context: None,
            continuation_anchor: None,
            queued_message: None,
            diagnostics_context: None,
            read_activity: Default::default(),
        });
        snapshot.visible_conversation.push(VisibleConversationItem {
            role: "user".into(),
            preview: "first request".into(),
            body: "first request\nfull body".into(),
        });

        let breakdown = context_breakdown_for_panel(&state, &mut snapshot, false);

        assert_eq!(breakdown.limit, 0, "do not fabricate a prompt budget");
        assert!(breakdown.categories.is_empty());
        assert!(breakdown.session_summary.is_some());
        assert_eq!(breakdown.history.turns.len(), 1);
        assert_eq!(breakdown.history.turns[0].preview, "first request");
        assert!(breakdown.has_observable_data());
    }

    #[test]
    fn context_environment_uses_the_latest_footer_observation() {
        let mut footer = crate::tui::bottom_pane::footer::Footer::new();
        footer.cwd = Some("~/work/astra".into());
        footer.git_branch = Some("feature/workbench".into());

        assert_eq!(
            super::context_environment_from_footer(&footer),
            (
                Some("~/work/astra".into()),
                Some("feature/workbench".into())
            )
        );
    }
}

#[cfg(test)]
mod context_history_tests {
    use super::{collect_visible_conversation, one_line_preview};
    use crate::tui::chat_widget::ChatWidget;
    use crate::tui::turn_event::{SystemLevel, TurnEvent};

    #[test]
    fn one_line_preview_skips_leading_blanks_crlf_and_truncates() {
        assert_eq!(one_line_preview("\n\n  first line  \nsecond"), "first line");
        assert_eq!(one_line_preview("\r\nCRLF line\r\n"), "CRLF line");

        let long = "a".repeat(240);
        let preview = one_line_preview(&long);
        assert_eq!(preview.chars().count(), 200);
        assert!(preview.chars().all(|ch| ch == 'a'));
    }

    #[test]
    fn visible_conversation_keeps_unpaired_rendered_cells_without_faking_turn_identity() {
        let mut chat = ChatWidget::new("");
        chat.replay(vec![
            TurnEvent::Assistant {
                ts: None,
                markdown: "orphan assistant should not attach to turn zero".into(),
            },
            TurnEvent::Thinking {
                ts: None,
                text: "orphan reasoning should not attach to turn zero".into(),
                duration_ms: None,
            },
        ]);

        let visible = collect_visible_conversation(chat.history());

        assert_eq!(visible.len(), 2);
        assert_eq!(visible[0].role, "assistant");
        assert_eq!(visible[1].role, "reasoning");
    }

    #[test]
    fn visible_conversation_keeps_real_roles_and_excludes_system_cells() {
        let mut chat = ChatWidget::new("");
        chat.replay(vec![
            TurnEvent::User {
                image_count: 0,
                ts: None,
                text: "first user".into(),
            },
            TurnEvent::System {
                ts: None,
                level: SystemLevel::Info,
                text: "system note should not appear in context history".into(),
                link: None,
            },
            TurnEvent::Assistant {
                ts: None,
                markdown: "assistant answer".into(),
            },
            TurnEvent::User {
                image_count: 0,
                ts: None,
                text: "second user".into(),
            },
        ]);

        let visible = collect_visible_conversation(chat.history());

        assert_eq!(visible.len(), 3);
        assert_eq!(visible[0].role, "user");
        assert_eq!(visible[0].body, "first user");
        assert_eq!(visible[1].role, "assistant");
        assert_eq!(visible[1].body, "assistant answer");
        assert_eq!(visible[2].role, "user");
        assert_eq!(visible[2].body, "second user");
        assert!(
            visible
                .iter()
                .all(|item| item.body != "system note should not appear in context history"),
            "system cells should not pollute visible conversation evidence"
        );
    }
}

#[cfg(test)]
mod view_result_tests {
    use super::handle_view_result;
    use crate::cli::permission_manager::PermissionMode;
    use crate::cli::session::session_state::SessionState;
    use crate::tui::bottom_pane::BottomPane;
    use crate::tui::bottom_pane::view::{BottomPaneView, ViewResult};
    use crate::tui::chat_widget::ChatWidget;
    use crate::tui::history_cell::system::SystemCell;
    use astra_runtime::plan;
    use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

    fn last_system_message(widget: &ChatWidget) -> Option<String> {
        widget
            .history()
            .last()
            .and_then(|cell| cell.as_any_ref().downcast_ref::<SystemCell>())
            .map(|cell| cell.message().to_string())
    }

    #[test]
    fn permission_picker_returns_a_typed_selected_mode() {
        let mut picker = super::build_permission_mode_picker(PermissionMode::Prompt);
        picker.handle_key(KeyEvent::new(KeyCode::Down, KeyModifiers::NONE));
        picker.handle_key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE));

        assert_eq!(
            picker.completion().and_then(|completion| completion.result),
            Some(ViewResult::Permission(PermissionMode::AcceptEdits))
        );
    }

    #[test]
    fn permission_picker_retains_all_and_only_the_native_modes() {
        let modes = [
            PermissionMode::Prompt,
            PermissionMode::AcceptEdits,
            PermissionMode::Plan,
            PermissionMode::Auto,
            PermissionMode::Bypass,
            PermissionMode::Deny,
        ];
        for (moves, expected) in modes.into_iter().enumerate() {
            let mut picker = super::build_permission_mode_picker(PermissionMode::Prompt);
            for _ in 0..moves {
                picker.handle_key(KeyEvent::new(KeyCode::Down, KeyModifiers::NONE));
            }
            picker.handle_key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE));
            assert_eq!(
                picker.completion().and_then(|completion| completion.result),
                Some(ViewResult::Permission(expected))
            );
        }
        let mut picker = super::build_permission_mode_picker(PermissionMode::Deny);
        picker.handle_key(KeyEvent::new(KeyCode::Down, KeyModifiers::NONE));
        picker.handle_key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE));
        assert_eq!(
            picker.completion().and_then(|completion| completion.result),
            Some(ViewResult::Permission(PermissionMode::Prompt))
        );
    }

    #[test]
    fn bypass_selection_requires_a_separate_typed_confirmation() {
        let mut state = SessionState::default();
        state.perm_manager.set_mode(PermissionMode::Prompt);
        let mut bottom_pane = BottomPane::new();
        let mut chat_widget = ChatWidget::new("");

        handle_view_result(
            ViewResult::Permission(PermissionMode::Bypass),
            &mut state,
            &mut bottom_pane,
            &mut chat_widget,
        );

        assert_eq!(state.perm_manager.mode(), PermissionMode::Prompt);
        assert!(bottom_pane.has_active_view());
    }

    #[test]
    fn bypass_confirmation_has_typed_keep_and_apply_outcomes() {
        let mut confirmation = super::build_permission_mode_confirmation(PermissionMode::Bypass);
        confirmation.handle_key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE));
        assert_eq!(
            confirmation
                .completion()
                .and_then(|completion| completion.result),
            Some(ViewResult::PermissionConfirmation {
                mode: PermissionMode::Bypass,
                confirmed: false,
            })
        );

        let mut confirmation = super::build_permission_mode_confirmation(PermissionMode::Bypass);
        confirmation.handle_key(KeyEvent::new(KeyCode::Down, KeyModifiers::NONE));
        confirmation.handle_key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE));
        assert_eq!(
            confirmation
                .completion()
                .and_then(|completion| completion.result),
            Some(ViewResult::PermissionConfirmation {
                mode: PermissionMode::Bypass,
                confirmed: true,
            })
        );
    }

    #[test]
    fn confirmed_bypass_changes_policy_but_cancel_keeps_it_unchanged() {
        let mut state = SessionState::default();
        state.perm_manager.set_mode(PermissionMode::Prompt);
        let mut bottom_pane = BottomPane::new();
        let mut chat_widget = ChatWidget::new("");

        handle_view_result(
            ViewResult::PermissionConfirmation {
                mode: PermissionMode::Bypass,
                confirmed: false,
            },
            &mut state,
            &mut bottom_pane,
            &mut chat_widget,
        );
        assert_eq!(state.perm_manager.mode(), PermissionMode::Prompt);

        handle_view_result(
            ViewResult::PermissionConfirmation {
                mode: PermissionMode::Bypass,
                confirmed: true,
            },
            &mut state,
            &mut bottom_pane,
            &mut chat_widget,
        );
        assert_eq!(state.perm_manager.mode(), PermissionMode::Bypass);
    }

    #[test]
    fn session_picker_result_is_reserved_for_outer_resume_pipeline() {
        let mut state = SessionState::default();
        let mut bottom_pane = BottomPane::new();
        let mut chat_widget = ChatWidget::new("");

        handle_view_result(
            ViewResult::Session {
                session_id: "sess_1234567890".into(),
            },
            &mut state,
            &mut bottom_pane,
            &mut chat_widget,
        );

        assert!(chat_widget.history().is_empty());
        assert!(bottom_pane.composer.is_empty());
        assert_eq!(state.model, None);
    }

    #[test]
    fn permission_selection_updates_state_and_commits_feedback() {
        let mut state = SessionState::default();
        let mut bottom_pane = BottomPane::new();
        let mut chat_widget = ChatWidget::new("");

        handle_view_result(
            ViewResult::Permission(PermissionMode::Auto),
            &mut state,
            &mut bottom_pane,
            &mut chat_widget,
        );

        assert_eq!(state.perm_manager.mode(), PermissionMode::Auto);
        assert_eq!(
            last_system_message(&chat_widget).as_deref(),
            Some("Mode → Auto")
        );
    }

    #[test]
    fn permission_selection_clears_stale_pending_local_plan_entry() {
        let mut state = SessionState::default();
        state.cloud_plan_mirror = Some(plan::PlanModeState::new(String::new()));
        state.perm_manager.set_mode(PermissionMode::Plan);
        let mut bottom_pane = BottomPane::new();
        let mut chat_widget = ChatWidget::new("");

        handle_view_result(
            ViewResult::Permission(PermissionMode::Auto),
            &mut state,
            &mut bottom_pane,
            &mut chat_widget,
        );

        assert_eq!(state.perm_manager.mode(), PermissionMode::Auto);
        assert!(
            state.cloud_plan_mirror.is_none(),
            "permission picker leaving Plan must clear a bare-/plan pending goal"
        );
    }

    #[test]
    fn accept_selection_updates_state_and_commits_feedback() {
        let mut state = SessionState::default();
        let mut bottom_pane = BottomPane::new();
        let mut chat_widget = ChatWidget::new("");

        handle_view_result(
            ViewResult::Permission(PermissionMode::AcceptEdits),
            &mut state,
            &mut bottom_pane,
            &mut chat_widget,
        );

        assert_eq!(state.perm_manager.mode(), PermissionMode::AcceptEdits);
        assert_eq!(
            last_system_message(&chat_widget).as_deref(),
            Some("Mode → Edits")
        );
    }

    #[test]
    fn read_only_policy_result_updates_state_and_commits_feedback() {
        let mut state = SessionState::default();
        let mut bottom_pane = BottomPane::new();
        let mut chat_widget = ChatWidget::new("");

        handle_view_result(
            ViewResult::Permission(PermissionMode::Plan),
            &mut state,
            &mut bottom_pane,
            &mut chat_widget,
        );

        assert_eq!(state.perm_manager.mode(), PermissionMode::Plan);
        assert_eq!(
            last_system_message(&chat_widget).as_deref(),
            Some("Mode → Read-only")
        );
    }

    #[test]
    fn default_selection_updates_state_and_commits_feedback() {
        let mut state = SessionState::default();
        state.perm_manager.set_mode(PermissionMode::Auto);
        let mut bottom_pane = BottomPane::new();
        let mut chat_widget = ChatWidget::new("");

        handle_view_result(
            ViewResult::Permission(PermissionMode::Prompt),
            &mut state,
            &mut bottom_pane,
            &mut chat_widget,
        );

        assert_eq!(state.perm_manager.mode(), PermissionMode::Prompt);
        assert_eq!(
            last_system_message(&chat_widget).as_deref(),
            Some("Mode → Ask")
        );
    }

    #[test]
    fn slash_command_selection_returns_command_to_composer() {
        let mut state = SessionState::default();
        let mut bottom_pane = BottomPane::new();
        let mut chat_widget = ChatWidget::new("");

        handle_view_result(
            ViewResult::InsertCommand("/resume".into()),
            &mut state,
            &mut bottom_pane,
            &mut chat_widget,
        );

        assert_eq!(bottom_pane.composer.text(), "/resume ");
        assert!(
            chat_widget.history().is_empty(),
            "selecting a command hint should not emit scrollback noise"
        );
    }

    #[test]
    fn memory_selection_opens_the_observed_record_without_mutating_model() {
        let mut state = SessionState::default();
        state.model = Some(("deepseek-v4-pro".to_string()).into());
        let mut bottom_pane = BottomPane::new();
        bottom_pane.footer.model = Some("deepseek-v4-pro".to_string());
        let mut chat_widget = ChatWidget::new("");

        handle_view_result(
            ViewResult::Memory(crate::tui::bottom_pane::view::MemorySelection {
                memory: serde_json::json!({"memory_id":"mem-1","content":"remembered fact"}),
                reopen: "/memory".into(),
            }),
            &mut state,
            &mut bottom_pane,
            &mut chat_widget,
        );

        assert_eq!(state.model.as_deref(), Some("deepseek-v4-pro"));
        assert_eq!(bottom_pane.footer.model.as_deref(), Some("deepseek-v4-pro"));
        assert!(chat_widget.history().is_empty());
        assert!(
            bottom_pane.has_active_view(),
            "memory selection must open detail"
        );
    }
}

#[cfg(test)]
mod split_sub_tests {
    use super::split_sub;

    #[test]
    fn split_sub_no_whitespace_returns_empty_rest() {
        assert_eq!(split_sub("info"), ("info", ""));
    }

    #[test]
    fn split_sub_single_space() {
        assert_eq!(split_sub("set gpt-4"), ("set", "gpt-4"));
    }

    #[test]
    fn split_sub_trims_both_halves() {
        assert_eq!(split_sub("  set   gpt-4  "), ("set", "gpt-4"));
    }

    #[test]
    fn split_sub_empty_input() {
        assert_eq!(split_sub(""), ("", ""));
    }

    #[test]
    fn split_sub_preserves_multi_word_rest() {
        assert_eq!(
            split_sub("analyze deep abc-123"),
            ("analyze", "deep abc-123")
        );
    }
}

#[cfg(test)]
mod immediate_control_tests {
    use super::{ImmediateControl, immediate_control};

    #[test]
    fn exit_is_phase_independent_even_with_whitespace_or_arguments() {
        for input in ["/exit", "  /exit  ", "/exit now"] {
            assert_eq!(immediate_control(input), Some(ImmediateControl::Exit));
        }
    }

    #[test]
    fn stop_is_a_typed_phase_independent_control() {
        for input in ["/stop", "  /stop  ", "/stop now"] {
            assert_eq!(
                immediate_control(input),
                Some(ImmediateControl::StopCurrentRun)
            );
        }
    }

    #[test]
    fn ordinary_slash_and_conversation_inputs_are_not_immediate_controls() {
        for input in [
            "/agent",
            "/help",
            "please /exit later",
            "停！",
            "stop the server",
            "",
        ] {
            assert_eq!(immediate_control(input), None, "input: {input}");
        }
    }
}

#[cfg(test)]
mod stats_view_tests {
    use super::build_recent_session_history_lines;
    use astra_services::session_journal::{self, JournalDirGuard};

    #[test]
    fn feedback_uses_session_evidence_without_waiting_for_a_busy_or_stale_observer() {
        use astra_runtime::observability::ObservabilitySession;
        use std::sync::{Arc, RwLock};
        let mut state = super::SessionState::default();
        state.session_id = Some("review".into());
        let mut session = ObservabilitySession::new_simple("review");
        session.record_query("检查这个项目");
        session.record_query("Focus on the tests");
        session.record_user_correction();
        session.record_correction_excerpt("Use local fixtures");
        session.record_rejection("shell", "private reason");
        session.record_compression(1);
        let observer = Arc::new(RwLock::new(session));
        state.observability_session = Some(observer.clone());
        let mut event = session_journal::JournalEvent::turn(
            Some("review"),
            2,
            None,
            "Focus on the tests",
            "ok",
            1,
            2,
            3,
            4,
        );
        event.selected_skills = Some(vec!["review".into()]);
        event.tools_used = Some(vec!["read".into()]);
        event.tool_outcomes = Some(session_journal::ToolOutcomeSummary {
            requested: 2,
            executed: 1,
            failed: 1,
            rejected: 1,
            ..Default::default()
        });
        state.last_turn_event = Some(event);
        let rows = super::session_learning_rows(&state);
        let text = rows
            .iter()
            .map(|(_, value)| value.as_str())
            .collect::<Vec<_>>()
            .join(" ");
        for fact in [
            "检查这个项目",
            "Focus on the tests",
            "Use local fixtures",
            "shell",
            "/allow trace",
            "/context",
            "review",
            "read",
            "1 failed",
            "1 rejected",
            "/stats health",
        ] {
            assert!(text.contains(fact), "missing {fact} in {text}");
        }
        assert!(!text.contains("private reason"));
        let guard = observer.write().unwrap();
        let busy = super::session_learning_rows(&state);
        assert!(
            busy.iter()
                .any(|(_, value)| value.contains("Focus on the tests"))
        );
        assert!(
            !busy
                .iter()
                .any(|(_, value)| value.contains("Use local fixtures"))
        );
        drop(guard);
        state.session_id = Some("another".into());
        let empty = super::session_learning_rows(&state);
        assert_eq!(empty.len(), 1);
        assert!(empty[0].1.contains("/history"));
    }

    #[test]
    fn tool_metrics_separate_unknown_and_rejected_requests_from_confirmed_results() {
        use session_journal::{JournalEvent, ToolCallDisposition, ToolCallRecord};
        let mut event = JournalEvent::turn(Some("tools"), 1, None, "go", "ok", 4, 1, 2, 3);
        let call = |name: &str, disposition, ok, ms| ToolCallRecord {
            name: name.into(),
            disposition: Some(disposition),
            ok,
            ms,
            error: (!ok).then(|| "first error\nsecond line".into()),
            ..Default::default()
        };
        event.tool_calls = Some(vec![
            call("slow", ToolCallDisposition::Executed, true, 200),
            call("failed", ToolCallDisposition::Executed, false, 10),
            call("denied", ToolCallDisposition::Rejected, false, 0),
            call("uncertain", ToolCallDisposition::Unknown, false, 0),
        ]);
        let health = super::tool_stats_lines(vec![event.clone()], true);
        assert!(health[0].contains("2 calls · 1 failed"), "{health:?}");
        assert!(health[1].starts_with("failed"));
        assert!(health[2].contains("first error") && !health[2].contains("second line"));
        let tools = super::tool_stats_lines(vec![event], false);
        assert!(tools[1].starts_with("slow"));
        assert!(tools[1].contains("200 ms average"));
        for lines in [health, tools] {
            let text = lines.join(" ");
            assert!(text.contains("Excluded 2"), "{text}");
            assert!(!text.contains("denied") && !text.contains("uncertain"));
        }
        assert!(
            super::tool_stats_lines(vec![], true)
                .join(" ")
                .contains("/history")
        );
    }

    fn write_stats_session(session_id: &str) -> std::io::Result<()> {
        let writer = session_journal::JournalWriter::new(session_id)?;
        writer.append(&session_journal::JournalEvent::session_start(
            Some(session_id),
            Some("gpt-5"),
        ))?;
        writer.append(&session_journal::JournalEvent::turn(
            Some(session_id),
            1,
            Some("gpt-5"),
            "continue",
            "restored",
            0,
            15,
            7,
            8,
        ))?;
        Ok(())
    }

    #[test]
    #[serial_test::serial]
    fn build_recent_session_history_lines_surfaces_scan_error() {
        let tmp = crate::tests::test_temp_dir();
        let _guard = JournalDirGuard::new(tmp.path());
        let owner_sessions_root = session_journal::local_owner_sessions_dir();
        std::fs::create_dir_all(owner_sessions_root.parent().unwrap())
            .expect("create owner layout parent");
        std::fs::write(&owner_sessions_root, "not-a-directory")
            .expect("write broken owner sessions root");

        let error = build_recent_session_history_lines(10)
            .expect_err("session scan failure should surface");

        assert!(error.contains("failed to scan local sessions"), "{error}");
    }

    #[test]
    #[serial_test::serial]
    fn build_recent_session_history_lines_marks_unreadable_journals() {
        let (_tmp, _guard) = crate::tests::isolated_sessions_dir();
        let good_session = format!("stats-good-{}", uuid::Uuid::new_v4());
        let bad_session = format!("stats-bad-{}", uuid::Uuid::new_v4());
        write_stats_session(&good_session).expect("write_stats_session");
        std::fs::create_dir_all(session_journal::journal_file_path(&bad_session)).unwrap();

        let rendered = build_recent_session_history_lines(10)
            .expect("history lines should still render")
            .join("\n");

        assert!(rendered.contains("journal unreadable"), "{rendered}");
        assert!(
            rendered.contains("Skipped 1 unreadable journal"),
            "{rendered}"
        );
        assert!(rendered.contains("Summary: 1 sessions"), "{rendered}");
    }

    #[test]
    #[serial_test::serial]
    fn build_recent_session_history_lines_surfaces_no_readable_sessions() {
        let (_tmp, _guard) = crate::tests::isolated_sessions_dir();
        let bad_session = format!("stats-bad-only-{}", uuid::Uuid::new_v4());
        std::fs::create_dir_all(session_journal::journal_file_path(&bad_session)).unwrap();

        let rendered = build_recent_session_history_lines(10)
            .expect("history lines should still render")
            .join("\n");

        assert!(rendered.contains("journal unreadable"), "{rendered}");
        assert!(
            rendered.contains("Summary: no readable session data"),
            "{rendered}"
        );
        assert!(
            rendered.contains("Skipped 1 unreadable journal"),
            "{rendered}"
        );
    }

    #[test]
    #[serial_test::serial]
    fn read_session_journal_for_stats_surfaces_directory_error() {
        let (_tmp, _guard) = crate::tests::isolated_sessions_dir();
        let session_id = format!("stats-dir-{}", uuid::Uuid::new_v4());
        std::fs::create_dir_all(session_journal::journal_file_path(&session_id)).unwrap();

        let error =
            crate::cli::session::session_stats_scan::read_session_journal_for_stats(&session_id)
                .expect_err("directory journal path should fail to read");

        assert!(error.contains("failed to read session journal"), "{error}");
    }
}

#[cfg(test)]
mod model_catalog_loading_tests {
    use crate::cli::cli_config::cli_utils::{
        CredentialsFile, Profile, cli_owner_auth_snapshot, install_cli_profile_identity_for_test,
        load_credentials, save_credentials,
    };
    use crate::cli::session::session_runtime::{
        AdmittedAuth, ModelCatalogError, fetch_admitted_model_catalog, fetch_owner_model_catalog,
    };
    use crate::test_utils::ProcessEnvGuard;
    use crate::tests::isolate_credentials;
    use wiremock::matchers::{body_partial_json, header, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[derive(Debug)]
    struct UnrelatedBearer;

    impl astra_thin_client::client::BearerProvider for UnrelatedBearer {
        fn token(
            &self,
        ) -> std::pin::Pin<
            Box<
                dyn std::future::Future<Output = Result<String, astra_thin_client::ThinClientError>>
                    + Send
                    + '_,
            >,
        > {
            Box::pin(async { panic!("catalog must use its captured credential owner") })
        }
    }

    fn save_profile(access_token: &str, refresh_token: &str) {
        let mut credentials = CredentialsFile {
            current_profile: Some("default".into()),
            ..Default::default()
        };
        credentials.profiles.insert(
            "default".into(),
            Profile {
                account_id: Some("user-id-1".into()),
                access_token: Some(access_token.into()),
                refresh_token: Some(refresh_token.into()),
                ..Default::default()
            },
        );
        save_credentials(&credentials).expect("save isolated credentials");
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn model_setup_sends_selected_api_format() {
        use crate::tui::{
            login_control::LoginControl,
            model_setup::{self, Action, Outcome},
        };
        let _credentials = isolate_credentials();
        let _env = ProcessEnvGuard::remove("ASTRA_ACCESS_TOKEN");
        save_profile("valid-access", "refresh-unused");
        let _identity =
            install_cli_profile_identity_for_test("default", Some("user-id-1")).unwrap();
        for succeeds in [true, false] {
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/me/model-connections"))
                .respond_with(
                    ResponseTemplate::new(200)
                        .set_body_json(serde_json::json!({"management_available":true})),
                )
                .expect(1)
                .mount(&server)
                .await;
            Mock::given(method("POST"))
            .and(path("/me/models"))
            .and(body_partial_json(
                serde_json::json!({"inference_protocol":"openai_responses"}),
            ))
            .respond_with(if succeeds {
                ResponseTemplate::new(200).set_body_json(serde_json::json!({"model_id":"fixture"}))
            } else {
                ResponseTemplate::new(502).set_body_json(serde_json::json!({"detail":"Could not connect","error_code":"model_probe_network", "metadata":{"model_saved":false}}))
            })
            .expect(1)
            .mount(&server)
            .await;
            Mock::given(method("GET"))
                .and(path("/models"))
                .respond_with(ResponseTemplate::new(503))
                .expect(usize::from(succeeds) as u64)
                .mount(&server)
                .await;
            let (progress, _) = tokio::sync::mpsc::unbounded_channel();
            let owner = cli_owner_auth_snapshot();
            let result = model_setup::run(
                Action::Create {
                    request: astra_services::UserModelCreateRequestData {
                        connection_id: None,
                        responses_reasoning_history: None,
                        name: "mine".into(),
                        provider: "openai".into(),
                        inference_protocol: Some(
                            astra_core::model_wire::LlmProviderProtocol::OpenAiResponses,
                        ),
                        model: "fixture".into(),
                        base_url: None,
                        api_key: "synthetic-key".into(),
                        context_window: 128000,
                        is_default: false,
                    },
                    owner: owner.clone(),
                },
                astra_thin_client::ThinClient::new(&server.uri(), None).unwrap(),
                owner,
                tokio_util::sync::CancellationToken::new(),
                std::sync::Arc::new(LoginControl::default()),
                progress,
            )
            .await;
            if succeeds {
                assert!(
                    matches!(result, Ok(Outcome::Saved { model_id, .. }) if model_id == "fixture")
                );
            } else {
                let Ok(Outcome::CreateRejected { request, message }) = result else {
                    panic!("probe failure must retain the editable request");
                };
                assert!(message.contains("model was not saved"), "{message}");
                assert!(message.contains("DNS, proxy and TLS"), "{message}");
                assert_eq!(request.api_key, "synthetic-key");
                assert_eq!(request.model, "fixture");
                assert_eq!(
                    request.inference_protocol,
                    Some(astra_core::model_wire::LlmProviderProtocol::OpenAiResponses)
                );
                assert!(!message.contains("synthetic-key"));
            }
        }
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn model_setup_never_sends_a_form_under_a_different_account() {
        use crate::tui::{
            login_control::LoginControl,
            model_setup::{self, Action},
        };
        let _credentials = isolate_credentials();
        let _env = ProcessEnvGuard::remove("ASTRA_ACCESS_TOKEN");
        save_profile("valid-access", "refresh-unused");
        let _first = install_cli_profile_identity_for_test("default", Some("user-id-1")).unwrap();
        let form_owner = cli_owner_auth_snapshot();
        let _second = install_cli_profile_identity_for_test("other", Some("user-id-2")).unwrap();
        let server = MockServer::start().await;
        let (progress, _) = tokio::sync::mpsc::unbounded_channel();
        let result = model_setup::run(
            Action::Create {
                request: astra_services::UserModelCreateRequestData {
                    connection_id: None,
                    responses_reasoning_history: None,
                    name: "mine".into(),
                    provider: "openai".into(),
                    inference_protocol: None,
                    model: "fixture".into(),
                    base_url: None,
                    api_key: "synthetic-key".into(),
                    context_window: 128000,
                    is_default: false,
                },
                owner: form_owner,
            },
            astra_thin_client::ThinClient::new(&server.uri(), None).unwrap(),
            cli_owner_auth_snapshot(),
            tokio_util::sync::CancellationToken::new(),
            std::sync::Arc::new(LoginControl::default()),
            progress,
        )
        .await;
        assert!(matches!(result, Err(error) if error.contains("Account changed")));
        assert!(server.received_requests().await.unwrap().is_empty());
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn model_setup_keeps_acknowledged_write_when_catalog_read_fails() {
        use crate::tui::{
            login_control::LoginControl,
            model_setup::{self, Action, Outcome},
        };
        let _credentials = isolate_credentials();
        let _env = ProcessEnvGuard::remove("ASTRA_ACCESS_TOKEN");
        save_profile("valid-access", "refresh-unused");
        let _identity =
            install_cli_profile_identity_for_test("default", Some("user-id-1")).unwrap();
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/me/model-connections"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({"management_available":true})),
            )
            .expect(1)
            .mount(&server)
            .await;
        let id = "00000000-0000-4000-8000-000000000001";
        Mock::given(method("PUT"))
            .and(path(format!("/me/models/{id}")))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(serde_json::json!({"model_id":id})),
            )
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/models"))
            .respond_with(ResponseTemplate::new(503))
            .expect(1)
            .mount(&server)
            .await;
        let (progress, _) = tokio::sync::mpsc::unbounded_channel();
        let result = model_setup::run(
            Action::Activate(id.into()),
            astra_thin_client::ThinClient::new(&server.uri(), None).unwrap(),
            cli_owner_auth_snapshot(),
            tokio_util::sync::CancellationToken::new(),
            std::sync::Arc::new(LoginControl::default()),
            progress,
        )
        .await;
        assert!(
            matches!(result, Ok(Outcome::Saved { model_id, catalog: Err(_), .. }) if model_id == id)
        );
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn model_setup_finishes_bound_catalog_after_account_switch() {
        use crate::tui::{
            login_control::LoginControl,
            model_setup::{self, Action, Outcome},
        };
        use axum::{
            Json, Router,
            extract::State,
            http::HeaderMap,
            routing::{get, put},
        };
        use std::sync::Arc;

        #[derive(Clone, Default)]
        struct Gate {
            write_started: Arc<tokio::sync::Notify>,
            release_write: Arc<tokio::sync::Notify>,
        }
        fn require_old_owner(headers: &HeaderMap) {
            assert_eq!(
                headers.get("authorization").and_then(|v| v.to_str().ok()),
                Some("Bearer valid-access")
            );
        }
        async fn sources(headers: HeaderMap) -> Json<serde_json::Value> {
            require_old_owner(&headers);
            Json(serde_json::json!({"management_available": true}))
        }
        async fn activate(State(gate): State<Gate>, headers: HeaderMap) -> Json<serde_json::Value> {
            require_old_owner(&headers);
            gate.write_started.notify_one();
            gate.release_write.notified().await;
            Json(serde_json::json!({}))
        }
        async fn models(headers: HeaderMap) -> Json<serde_json::Value> {
            require_old_owner(&headers);
            Json(
                serde_json::json!({"items":[], "next_cursor":null, "limit":50, "total":0, "catalog_revision":"sha256:empty"}),
            )
        }
        let _credentials = isolate_credentials();
        let _env = ProcessEnvGuard::remove("ASTRA_ACCESS_TOKEN");
        save_profile("valid-access", "refresh-unused");
        let mut creds = load_credentials();
        creds.profiles.insert(
            "other".into(),
            Profile {
                account_id: Some("other-user".into()),
                access_token: Some("other-access".into()),
                ..Default::default()
            },
        );
        save_credentials(&creds).unwrap();
        let _identity =
            install_cli_profile_identity_for_test("default", Some("user-id-1")).unwrap();
        let owner = cli_owner_auth_snapshot();
        let gate = Gate::default();
        let app = Router::new()
            .route("/me/model-connections", get(sources))
            .route("/me/models/{id}", put(activate))
            .route("/models", get(models))
            .with_state(gate.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let api = astra_thin_client::ThinClient::new(&format!("http://{addr}"), None).unwrap();
        let (progress, _) = tokio::sync::mpsc::unbounded_channel();
        let id = "00000000-0000-4000-8000-000000000001";
        let setup = model_setup::run(
            Action::Activate(id.into()),
            api,
            owner.clone(),
            tokio_util::sync::CancellationToken::new(),
            Arc::new(LoginControl::default()),
            progress,
        );
        tokio::pin!(setup);
        tokio::select! {
            _ = &mut setup => panic!("model write must be held"),
            _ = gate.write_started.notified() => {}
        }
        creds.current_profile = Some("other".into());
        save_credentials(&creds).unwrap();
        let _selected = install_cli_profile_identity_for_test("other", Some("other-user")).unwrap();
        assert!(!owner.is_current());
        gate.release_write.notify_one();
        let result = tokio::time::timeout(std::time::Duration::from_secs(2), &mut setup)
            .await
            .unwrap()
            .unwrap();
        assert!(
            matches!(result, Outcome::Saved { model_id, catalog: Ok(models) } if model_id == id && models.is_empty())
        );
        server.abort();
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn model_setup_disabled_chatgpt_is_discovered_before_authorization() {
        use crate::tui::{
            login_control::LoginControl,
            model_setup::{self, Action, Outcome},
        };
        let _credentials = isolate_credentials();
        let _env = ProcessEnvGuard::remove("ASTRA_ACCESS_TOKEN");
        save_profile("valid-access", "refresh-unused");
        let _identity =
            install_cli_profile_identity_for_test("default", Some("user-id-1")).unwrap();
        let server = MockServer::start().await;
        Mock::given(method("GET")).and(path("/me/model-connections"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "items": [], "management_available": true,
                "chatgpt": {"available": false, "error_code": "chatgpt_subscription_disabled", "detail": "ChatGPT disabled by Server"}
            }))).expect(2).mount(&server).await;
        for action in [Action::Sources, Action::Connect(None)] {
            let connecting = matches!(action, Action::Connect(_));
            let (progress, _) = tokio::sync::mpsc::unbounded_channel();
            let result = model_setup::run(
                action,
                astra_thin_client::ThinClient::new(&server.uri(), None).unwrap(),
                cli_owner_auth_snapshot(),
                tokio_util::sync::CancellationToken::new(),
                std::sync::Arc::new(LoginControl::default()),
                progress,
            )
            .await;
            if connecting {
                let message = result.err().expect("disabled feature cannot start OAuth");
                assert!(message.contains("Server operator"));
                assert!(!message.contains("try again shortly"));
            } else {
                assert!(
                    matches!(result, Ok(Outcome::Sources(value)) if value["available"] == false)
                );
            }
        }
        assert!(
            server
                .received_requests()
                .await
                .unwrap()
                .iter()
                .all(|request| request.method == "GET")
        );
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn model_setup_existing_connection_catalog_retries_without_authorization() {
        use crate::tui::{
            login_control::LoginControl,
            model_setup::{self, Action, Outcome},
        };
        let _credentials = isolate_credentials();
        let _env = ProcessEnvGuard::remove("ASTRA_ACCESS_TOKEN");
        save_profile("valid-access", "refresh-unused");
        let _identity =
            install_cli_profile_identity_for_test("default", Some("user-id-1")).unwrap();
        for status in [503, 200] {
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/me/model-connections"))
                .respond_with(
                    ResponseTemplate::new(200)
                        .set_body_json(serde_json::json!({"items":[],"management_available":true})),
                )
                .expect(1)
                .mount(&server)
                .await;
            Mock::given(method("GET"))
                .and(path(
                    "/me/model-connections/00000000-0000-4000-8000-000000000001/models",
                ))
                .respond_with(ResponseTemplate::new(status).set_body_json(
                    serde_json::json!({"items":[{"slug":"fixture"}],"configured_models":[]}),
                ))
                .expect(1)
                .mount(&server)
                .await;
            let (progress, _) = tokio::sync::mpsc::unbounded_channel();
            let result = model_setup::run(
                Action::Models("00000000-0000-4000-8000-000000000001".into()),
                astra_thin_client::ThinClient::new(&server.uri(), None).unwrap(),
                cli_owner_auth_snapshot(),
                tokio_util::sync::CancellationToken::new(),
                std::sync::Arc::new(LoginControl::default()),
                progress,
            )
            .await;
            if status == 200 {
                assert!(
                    matches!(result, Ok(Outcome::Models { slugs, .. }) if slugs == ["fixture"])
                );
            } else {
                assert!(matches!(result, Err(error) if error.contains("Choose models")));
            }
            assert!(
                server
                    .received_requests()
                    .await
                    .unwrap()
                    .iter()
                    .all(|request| request.method == "GET")
            );
        }
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn model_setup_cancel_releases_stalled_read_without_starting_a_write() {
        use crate::tui::{
            login_control::LoginControl,
            model_setup::{self, Action},
        };
        let _credentials = isolate_credentials();
        let _env = ProcessEnvGuard::remove("ASTRA_ACCESS_TOKEN");
        save_profile("valid-access", "refresh-unused");
        let _identity =
            install_cli_profile_identity_for_test("default", Some("user-id-1")).unwrap();
        // Exercise both preflight and the subsequent personal-model list.
        for stalled_path in [
            "/me/model-connections",
            "/me/models",
            "/me/model-connections/00000000-0000-4000-8000-000000000001/models",
        ] {
            let server = MockServer::start().await;
            let dispatched = std::sync::Arc::new(tokio::sync::Notify::new());
            let notified = dispatched.clone();
            Mock::given(method("GET"))
                .and(path(stalled_path))
                .and(header("authorization", "Bearer valid-access"))
                .respond_with(move |_: &wiremock::Request| {
                    notified.notify_one();
                    ResponseTemplate::new(200).set_delay(std::time::Duration::from_secs(30))
                })
                .expect(1)
                .mount(&server)
                .await;
            if stalled_path != "/me/model-connections" {
                Mock::given(method("GET"))
                    .and(path("/me/model-connections"))
                    .respond_with(ResponseTemplate::new(200).set_body_json(
                        serde_json::json!({"items":[], "management_available":true}),
                    ))
                    .expect(1)
                    .mount(&server)
                    .await;
            }
            let cancel = tokio_util::sync::CancellationToken::new();
            let phase = std::sync::Arc::new(LoginControl::default());
            let (progress, _) = tokio::sync::mpsc::unbounded_channel();
            let task = model_setup::run(
                if stalled_path.ends_with("/models") && stalled_path != "/me/models" {
                    Action::Models("00000000-0000-4000-8000-000000000001".into())
                } else {
                    Action::Manage
                },
                astra_thin_client::ThinClient::new(&server.uri(), None).unwrap(),
                cli_owner_auth_snapshot(),
                cancel.clone(),
                phase.clone(),
                progress,
            );
            tokio::pin!(task);
            tokio::select! {
                _ = &mut task => panic!("stalled read completed before cancellation"),
                () = dispatched.notified() => {}
            }
            assert!(phase.cancel(), "read must remain cancellable");
            cancel.cancel();
            let result = tokio::time::timeout(std::time::Duration::from_secs(1), task)
                .await
                .expect("cancel must not await the HTTP timeout");
            assert!(matches!(result, Err(ref error) if error.contains("cancelled")));
            assert!(
                server
                    .received_requests()
                    .await
                    .unwrap()
                    .iter()
                    .all(|request| request.method == "GET")
            );
        }
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn model_catalog_unauthorized_response_refreshes_and_retries_with_new_token() {
        let _credentials = isolate_credentials();
        let _env = ProcessEnvGuard::remove("ASTRA_ACCESS_TOKEN");
        save_profile("stale-access", "refresh-old");
        let _identity = crate::cli::cli_config::cli_utils::install_cli_profile_identity_for_test(
            "default",
            Some("user-id-1"),
        )
        .unwrap();
        let owner = cli_owner_auth_snapshot();

        // A queued catalog retains its owner when selection and environment
        // credentials change before the worker starts.
        let mut credentials = load_credentials();
        credentials.current_profile = Some("other".into());
        let other = Profile {
            account_id: Some("other-user".into()),
            access_token: Some("other-access".into()),
            refresh_token: Some("other-refresh".into()),
            ..Default::default()
        };
        credentials.profiles.insert("other".into(), other.clone());
        save_credentials(&credentials).unwrap();
        let _selected = install_cli_profile_identity_for_test("other", Some("other-user")).unwrap();
        unsafe {
            std::env::set_var("ASTRA_ACCESS_TOKEN", "unrelated-env-access");
        }

        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/models"))
            .and(header("authorization", "Bearer stale-access"))
            .respond_with(ResponseTemplate::new(401).set_body_string("expired"))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/auth/refresh"))
            .and(wiremock::matchers::body_json(serde_json::json!({
                "refresh_token": "refresh-old"
            })))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "user_id": "user-id-1",
                "access_token": "fresh-access",
                "refresh_token": "refresh-new"
            })))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/models"))
            .and(header("authorization", "Bearer fresh-access"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "items": [{
                    "offering_id": "offer-gpt-5",
                    "access_id": "self-hosted",
                    "access_kind": "self_hosted",
                    "access_label": "Self-hosted",
                    "execution_placement": "server",
                    "name": "gpt-5",
                    "provider": "openai",
                    "description": null,
                    "is_active": true,
                    "context_window": 128000,
                    "max_completion_tokens": null,
                    "architecture": null,
                    "thinking_capability": "both"
                }],
                "next_cursor": null,
                "limit": 50,
                "total": 1,
                "catalog_revision": "sha256:test"
            })))
            .expect(1)
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None)
            .unwrap()
            .with_bearer_provider(std::sync::Arc::new(UnrelatedBearer));

        // A new UI action cannot use the old owner after the account switch.
        // The already-bound operation below can still finish with that owner.
        assert!(matches!(
            fetch_admitted_model_catalog(&api, &AdmittedAuth::Owner(owner.clone())).await,
            Err(ModelCatalogError::Credential(
                astra_credentials::native::AccessMiss::AccountChanged
            ))
        ));
        assert!(server.received_requests().await.unwrap().is_empty());

        let models = fetch_owner_model_catalog(&api, &owner)
            .await
            .expect("refreshed catalog");

        assert_eq!(models.len(), 1);
        assert_eq!(models[0].offering_id, "offer-gpt-5");
        let credentials = load_credentials();
        let profile = credentials.profiles.get("default").unwrap();
        assert_eq!(profile.access_token.as_deref(), Some("fresh-access"));
        assert_eq!(profile.refresh_token.as_deref(), Some("refresh-new"));
        assert_eq!(credentials.current_profile.as_deref(), Some("other"));
        let saved_other = &credentials.profiles["other"];
        assert_eq!(saved_other.account_id, other.account_id);
        assert_eq!(saved_other.access_token, other.access_token);
        assert_eq!(saved_other.refresh_token, other.refresh_token);
        let requests = server.received_requests().await.unwrap();
        assert_eq!(
            requests
                .iter()
                .map(|request| (request.method.as_str(), request.url.path()))
                .collect::<Vec<_>>(),
            vec![
                ("GET", "/models"),
                ("POST", "/auth/refresh"),
                ("GET", "/models")
            ]
        );
        server.verify().await;
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn model_catalog_retries_only_http_401_and_only_once() {
        let _credentials = isolate_credentials();
        let _env = ProcessEnvGuard::remove("ASTRA_ACCESS_TOKEN");
        for status in [401, 403, 500] {
            save_profile("stale-access", "refresh-old");
            let _identity =
                install_cli_profile_identity_for_test("default", Some("user-id-1")).unwrap();
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/models"))
                .and(header("authorization", "Bearer stale-access"))
                .respond_with(ResponseTemplate::new(status).set_body_string("401 expired"))
                .expect(1)
                .mount(&server)
                .await;
            Mock::given(method("POST"))
                .and(path("/auth/refresh"))
                .and(wiremock::matchers::body_json(serde_json::json!({
                    "refresh_token": "refresh-old"
                })))
                .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "user_id": "user-id-1",
                    "access_token": "fresh-access",
                    "refresh_token": "refresh-new"
                })))
                .expect(u64::from(status == 401))
                .mount(&server)
                .await;
            Mock::given(method("GET"))
                .and(path("/models"))
                .and(header("authorization", "Bearer fresh-access"))
                .respond_with(ResponseTemplate::new(401))
                .expect(u64::from(status == 401))
                .mount(&server)
                .await;
            let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();

            let error = fetch_owner_model_catalog(&api, &cli_owner_auth_snapshot())
                .await
                .expect_err("catalog failure must remain visible");
            assert!(matches!(
                error,
                ModelCatalogError::Request(astra_thin_client::ThinClientError::Api {
                    status: actual,
                    ..
                }) if actual.as_u16() == status
            ));
            assert_eq!(
                server.received_requests().await.unwrap().len(),
                if status == 401 { 3 } else { 1 }
            );
            server.verify().await;
        }
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn model_catalog_401_never_borrows_a_replacement_login() {
        let _credentials = isolate_credentials();
        let _env = ProcessEnvGuard::remove("ASTRA_ACCESS_TOKEN");
        // Re-login with identical account/tokens still replaces the generation.
        for account in ["user-id-1", "replacement-user"] {
            save_profile("stale-access", "refresh-old");
            let _identity =
                install_cli_profile_identity_for_test("default", Some("user-id-1")).unwrap();
            let owner = cli_owner_auth_snapshot();
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/models"))
                .and(header("authorization", "Bearer stale-access"))
                .respond_with(move |_request: &wiremock::Request| {
                    crate::cli::auth_flow::save_profile_auth_tokens(
                        Some("default"),
                        "replacement-login",
                        &crate::cli::auth_flow::AuthTokenPayload {
                            user_id: account.into(),
                            access_token: "stale-access".into(),
                            refresh_token: "refresh-old".into(),
                        },
                    )
                    .unwrap();
                    ResponseTemplate::new(401)
                })
                .expect(1)
                .mount(&server)
                .await;
            let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();

            let error = fetch_owner_model_catalog(&api, &owner)
                .await
                .expect_err("replaced login must not authorize catalog retry");
            assert!(matches!(error, ModelCatalogError::NotAuthenticated));
            assert!(!owner.legacy_binding.as_ref().unwrap().is_active());
            assert_eq!(server.received_requests().await.unwrap().len(), 1);
            let credentials = load_credentials();
            let saved = &credentials.profiles["default"];
            assert_eq!(saved.account_id.as_deref(), Some(account));
            assert_eq!(saved.access_token.as_deref(), Some("stale-access"));
            assert_eq!(saved.refresh_token.as_deref(), Some("refresh-old"));
            server.verify().await;
        }
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn model_catalog_deadline_bounds_credential_wait_before_dispatch() {
        let _credentials = isolate_credentials();
        let _env = ProcessEnvGuard::remove("ASTRA_ACCESS_TOKEN");
        save_profile("valid-access", "refresh-unused");
        let _identity =
            install_cli_profile_identity_for_test("default", Some("user-id-1")).unwrap();
        let owner = cli_owner_auth_snapshot();
        let _pending_rotation = owner.legacy_binding.as_ref().unwrap().pair.lock().await;
        let server = MockServer::start().await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let catalog = fetch_owner_model_catalog(&api, &owner);
        tokio::pin!(catalog);
        tokio::select! {
            biased;
            result = &mut catalog => panic!("catalog escaped pending rotation: {result:?}"),
            () = tokio::task::yield_now() => {}
        }
        tokio::time::pause();
        tokio::time::advance(
            astra_thin_client::MODEL_CATALOG_REQUEST_TIMEOUT + std::time::Duration::from_secs(1),
        )
        .await;
        let error = catalog.await.expect_err("credential wait must be bounded");
        tokio::time::resume();
        assert!(matches!(error, ModelCatalogError::TimedOut));
        assert!(server.received_requests().await.unwrap().is_empty());
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn model_catalog_invalid_payload_is_visible_without_auth_retry() {
        let _credentials = isolate_credentials();
        let _env = ProcessEnvGuard::remove("ASTRA_ACCESS_TOKEN");
        save_profile("valid-access", "refresh-unused");
        let _identity = crate::cli::cli_config::cli_utils::install_cli_profile_identity_for_test(
            "default",
            Some("user-id-1"),
        )
        .unwrap();

        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/models"))
            .and(header("authorization", "Bearer valid-access"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "data": []
            })))
            .expect(1)
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();

        let error = fetch_owner_model_catalog(&api, &cli_owner_auth_snapshot())
            .await
            .expect_err("invalid catalog shape must fail visibly");
        assert!(matches!(error, ModelCatalogError::UnsupportedSchema(_)));
        assert_eq!(server.received_requests().await.unwrap().len(), 1);
        assert_eq!(
            load_credentials()
                .profiles
                .get("default")
                .and_then(|profile| profile.access_token.as_deref()),
            Some("valid-access")
        );
        server.verify().await;
    }
}

#[cfg(test)]
mod fmt_tokens_tests {
    use super::fmt_tokens;

    #[test]
    fn fmt_tokens_handles_all_magnitudes() {
        assert_eq!(fmt_tokens(0), "0");
        assert_eq!(fmt_tokens(42), "42");
        assert_eq!(fmt_tokens(1_200), "1.2k");
        assert_eq!(fmt_tokens(999_999), "1.0M");
        assert_eq!(fmt_tokens(1_500_000), "1.5M");
    }
}

#[cfg(test)]
mod session_hub_tests {
    use super::{
        SlashBackgroundRead, active_run_opens_background_tasks, session_hub_persistence_error,
    };
    use crate::cli::session::session_state::SessionState;
    use astra_services::session_workspace::WorkspaceMetadata;

    #[test]
    fn session_overview_prioritizes_the_next_action_and_recovery() {
        use crate::tui::bottom_pane::view::BottomPaneView;
        use ratatui::{buffer::Buffer, layout::Rect};
        let draw = |snapshot, workspace, width| {
            let view = super::session_hub_view(snapshot, workspace);
            let area = Rect::new(0, 0, width, 18);
            let mut buf = Buffer::empty(area);
            view.render(area, &mut buf);
            crate::tui::testing::render::buffer_to_string(&buf)
        };
        let mut snapshot = super::session_hub_snapshot(&SessionState::default());
        snapshot.cwd_fallback = "~/code".into();
        let new = draw(snapshot.clone(), Ok(None), 42);
        assert!(
            new.contains("New conversation") && new.contains("/resume"),
            "{new}"
        );
        assert!(!new.contains("/session save") && !new.contains("Total tokens"));
        snapshot.session_id = "测试-session".into();
        snapshot.persistence_error = Some("disk full".into());
        let mut ws = WorkspaceMetadata::new(&snapshot.session_id, "model");
        ws.session_name = Some("Payment retry".into());
        ws.cwd = "~/code".into();
        let current = draw(snapshot.clone(), Ok(Some(ws)), 80);
        assert!(
            current.contains("Session · Payment retry") && current.contains("disk full"),
            "{current}"
        );
        assert!(current.find("disk full").unwrap() < current.find("Model").unwrap());
        let degraded = draw(snapshot, Err("unreadable".into()), 42);
        assert!(
            degraded.contains("Workspace metadata") && degraded.contains("~/code"),
            "{degraded}"
        );
    }

    #[test]
    fn session_hub_persistence_error_prefers_live_state() {
        let mut ws = WorkspaceMetadata::new("sess-hub", "gpt-5");
        ws.last_persistence_error = Some("stale workspace error".into());

        assert_eq!(
            session_hub_persistence_error(Some("live commit failed"), Some(&ws)).as_deref(),
            Some(
                "degraded: live commit failed · live session can continue; resume metadata may be stale until the next successful save"
            )
        );
    }

    #[test]
    fn session_hub_persistence_error_falls_back_to_workspace_state() {
        let mut ws = WorkspaceMetadata::new("sess-hub", "gpt-5");
        ws.last_persistence_error = Some("workspace write failed".into());

        assert_eq!(
            session_hub_persistence_error(None, Some(&ws)).as_deref(),
            Some(
                "degraded: workspace write failed · live session can continue; resume metadata may be stale until the next successful save"
            )
        );
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn work_pagination_requires_the_original_owner_and_session_before_readmission() {
        use super::{PanelReadScope, next_work_page};
        use crate::cli::session::session_runtime::AdmittedAuth;
        use std::sync::Arc;

        let api = astra_thin_client::ThinClient::new("http://127.0.0.1:1", None).unwrap();
        let scope = Arc::new(PanelReadScope {
            owner: crate::cli::cli_config::cli_utils::cli_owner_auth_snapshot(),
            attachment_epoch: 7,
        });
        let cursor = astra_thin_client::WorkCatalogCursorV1 {
            created_at: "2026-01-01T00:00:00Z".into(),
            work_id: "work-1".into(),
        };
        let stale = || panic!("stale page must not request authorization");
        assert!(next_work_page(scope.clone(), cursor.clone(), &api, 8, stale).is_err());
        let mut other = scope.owner.clone();
        other.owner_scope = astra_services::OwnerScope::user("other-work-owner").unwrap();
        let previous = Arc::new(PanelReadScope {
            owner: other.clone(),
            attachment_epoch: 7,
        });
        assert!(next_work_page(previous, cursor.clone(), &api, 7, stale).is_err());
        assert!(
            next_work_page(scope.clone(), cursor.clone(), &api, 7, || {
                Some(AdmittedAuth::Owner(other))
            })
            .is_err()
        );
        assert!(next_work_page(scope.clone(), cursor.clone(), &api, 7, || None).is_err());

        let next = next_work_page(scope.clone(), cursor.clone(), &api, 7, || {
            Some(AdmittedAuth::new("test-only", None))
        })
        .unwrap();
        let SlashBackgroundRead::WorkCatalog { read, cursor: next } = next else {
            panic!("expected a Work page");
        };
        assert!(Arc::ptr_eq(&scope, &read.scope));
        assert_eq!(next, Some(cursor));
        assert_eq!(read.token().await.unwrap(), "test-only");
    }

    #[serial_test::serial]
    #[test]
    fn active_run_executes_only_snapshot_safe_local_reads() {
        let state = SessionState::default();
        let snapshot = super::session_hub_snapshot(&state);
        let api = astra_thin_client::ThinClient::new("http://127.0.0.1:1", None).unwrap();
        let owner = crate::cli::cli_config::cli_utils::cli_owner_auth_snapshot();
        let mut pane = crate::tui::bottom_pane::BottomPane::new();
        let mut widget = crate::tui::chat_widget::ChatWidget::new("session-1");
        use crate::tui::chat_widget::{AppEvent, ChatWidget, WireEvent};
        let mut dispatch = |command: &str, widget: &mut ChatWidget| {
            let (root, args) = super::resolved_slash(command);
            let outcome = super::dispatch_panel(
                root,
                args,
                &mut super::PanelContext {
                    api: &api,
                    profile: None,
                    session_id: Some("session-1"),
                    attachment_epoch: state.session_attachment_epoch,
                    owner: &owner,
                    auth: &|| {
                        Some(crate::cli::session::session_runtime::AdmittedAuth::new(
                            "test-only",
                            None,
                        ))
                    },
                    during_turn: true,
                    hub: &|| snapshot.during_turn(Some("session-1")),
                    skills: &state.unified_skill_registry,
                    mcp_manager: &state.mcp_manager,
                    model: None,
                    last_response: Some("earlier answer"),
                    instructions: None,
                    rules: &|| String::new(),
                    inspection: &|| crate::tui::inspection::inspect_workbench(&state),
                    bottom_pane: &mut pane,
                    chat_widget: widget,
                    width: 80,
                },
            );
            match outcome {
                Some(super::SlashResult::BackgroundRead(read)) => Some(*read),
                None => None,
                _ => panic!("unexpected non-worker action for {command}"),
            }
        };
        let mut streaming = ChatWidget::new("session-1");
        streaming.handle_event(AppEvent::wire(WireEvent::AnswerDelta {
            model_item_id: None,
            text: "visible answer<think>private".into(),
        }));
        assert!(matches!(
            dispatch("/copy", &mut streaming),
            Some(SlashBackgroundRead::Clipboard { text, .. }) if text == "visible answer"
        ));
        let mut read = |command: &str| dispatch(command, &mut widget);
        for command in ["/session list", "/resume"] {
            assert!(matches!(
                read(command),
                Some(SlashBackgroundRead::ResumePicker)
            ));
        }
        assert!(matches!(
            read("/worktrees"),
            Some(SlashBackgroundRead::Worktrees)
        ));
        assert!(matches!(
            read("/work list"),
            Some(SlashBackgroundRead::WorkCatalog { .. })
        ));
        assert!(matches!(
            read("/work execution"),
            Some(SlashBackgroundRead::WorkExecution { .. })
        ));
        assert!(
            matches!(read("/copy"), Some(SlashBackgroundRead::Clipboard { text, .. }) if text == "earlier answer")
        );
        assert!(
            matches!(read("/timeline"), Some(SlashBackgroundRead::Timeline { session_id }) if session_id == "session-1")
        );
        assert!(
            matches!(read("/session analyze"), Some(SlashBackgroundRead::SessionAnalysis { session_id }) if session_id == "session-1")
        );
        for command in [
            "/mcp",
            "/mcp help",
            "/mcp servers",
            "/mcp tools",
            "/mcp prompts",
            "/mcp resources",
            "/mcp history",
            "/mcp inspect server:tool",
            "/mcp ping",
        ] {
            assert!(
                matches!(read(command), Some(SlashBackgroundRead::Mcp { .. })),
                "{command}"
            );
        }
        for command in [
            "/memory",
            "/memory list",
            "/memory health",
            "/memory show stored-id",
            "/memory search preference",
        ] {
            assert!(
                matches!(read(command), Some(SlashBackgroundRead::Memory { .. })),
                "{command}"
            );
        }
        for command in ["/config", "/config edit", "/conf edit", "/conf "] {
            assert!(matches!(read(command), Some(SlashBackgroundRead::Config)));
        }
        assert!(matches!(
            read(" /session "),
            Some(SlashBackgroundRead::SessionHub { .. })
        ));
        assert!(matches!(
            read("/sess status"),
            Some(SlashBackgroundRead::SessionStatus { .. })
        ));
        assert!(matches!(
            read("/diff stat"),
            Some(SlashBackgroundRead::Diff { args, .. }) if args == "stat"
        ));
        for command in [
            "/memory forget stored-id",
            "/memory organize",
            "/work start goal",
            "/resume session-2",
            "/session history",
            "/session export",
            "/session save",
            "/model",
            "show the current work",
            "/unknown",
            "//config",
            "/co",
        ] {
            assert!(
                read(command).is_none(),
                "stateful or unknown commands must wait for idle dispatch: {command}"
            );
        }
    }

    #[test]
    fn resume_accepts_saved_session_ids_without_assuming_a_server_naming_scheme() {
        assert_eq!(super::resume_session_id("  "), Ok(None));
        for id in ["abc123", "mock-session", "sess_123", "session_with.dots"] {
            assert_eq!(super::resume_session_id(&format!(" {id} ")), Ok(Some(id)));
        }
        for id in ["sess_invalid/path", "sess_..", "sess_\ninvalid"] {
            assert!(super::resume_session_id(id).is_err(), "{id:?}");
        }
    }

    #[test]
    fn active_run_opens_background_tasks_without_sending_guidance() {
        assert!(active_run_opens_background_tasks(" /tasks "));
        assert!(active_run_opens_background_tasks(" /tas "));
        assert!(!active_run_opens_background_tasks("/t"));
        assert!(!active_run_opens_background_tasks("//tas"));
        assert!(!active_run_opens_background_tasks("/tas list"));
        assert!(!active_run_opens_background_tasks("/tasks list"));
        assert!(!active_run_opens_background_tasks("show my tasks"));
    }
}
