//! CLI argument structs and subcommand enums for clap.
//!
//! All main entry point arguments, subcommands, and their nested argument
//! types are defined here. These are used by `main.rs` for parsing and
//! by `command_router.rs` for dispatch.
//!
//! ## Observability (flags and environment)
//!
//! Applied in [`crate::cli::diagnostic_log::init_cli_observability`] immediately after [`Cli`] is parsed.
//!
//! **Priority:** `--log-file` → `ASTRA_LOG_FILE` → (`--diagnostic-log` or `ASTRA_DIAGNOSTIC_LOG=1`) for stderr.
//!
//! - **`--log-file <PATH>`** (hidden): append JSON lines to a file; overrides `ASTRA_LOG_FILE` when both are set.
//! - **`--diagnostic-log`** (hidden): structured [`tracing`] on stderr (`astra-logging`); same effect as `ASTRA_DIAGNOSTIC_LOG=1`.
//! - **`ASTRA_LOG_FILE`**: same as `--log-file` when the flag is absent.
//! - **`ASTRA_DIAGNOSTIC_LOG=1`**: stderr diagnostics when no file target is selected.
//!
//! See repository `README.md` for `RUST_LOG` / `ASTRA_LOG_FORMAT`.

use crate::cli::permission_manager::PermissionMode;
use astra_core::DEFAULT_API_PORT;
use clap::{Args, Parser, Subcommand};
use std::path::PathBuf;

fn parse_permission_mode_arg(value: &str) -> Result<String, String> {
    value
        .parse::<crate::cli::permission_manager::PermissionMode>()
        .map(|mode| mode.to_string())
}

fn parse_explain_mode_arg(
    value: &str,
) -> Result<crate::cli::session::session_state::ExplainMode, String> {
    crate::cli::session::session_state::ExplainMode::parse_cli_arg(value)
}

#[cfg(feature = "harness")]
fn parse_benchmark_profile_arg(value: &str) -> Result<astra_harness::HarnessProfile, String> {
    value.parse()
}

#[derive(Parser, Debug)]
#[command(name = "astra", version)]
#[command(about = "AI agent CLI — run `astra` for interactive chat")]
#[command(
    after_help = "MOI-managed installations: astra update check | astra update | astra update --rollback"
)]
pub(crate) struct Cli {
    /// API server base URL [env: ASTRA_API_URL] [config: api_url] [default: http://127.0.0.1:17001]
    #[arg(long)]
    pub api_url: Option<String>,
    /// Config profile name
    #[arg(long)]
    pub profile: Option<String>,
    /// Model to use (overrides config default_model)
    #[arg(long = "model")]
    pub model: Option<String>,
    /// Print mode: send prompt, print response, exit. No tools, no interaction.
    /// Usage: astra -p "your question" or echo "question" | astra -p
    #[arg(short = 'p', long = "print")]
    pub print: bool,
    /// Output format for --print mode
    #[arg(
        long = "output-format",
        default_value = "text",
        value_parser = ["text", "json", "stream-json"]
    )]
    pub output_format: String,
    /// Continue the most recent conversation
    #[arg(short = 'c', long = "continue")]
    pub continue_last: bool,
    /// Resume a specific session by ID (or prefix)
    #[arg(short = 'r', long = "resume")]
    pub resume: Option<String>,
    /// Skip approval prompts; hard safety denies still apply
    #[arg(short = 'y', long = "yes")]
    pub yes: bool,
    /// Skip approvals, disable executor sandbox restrictions and trust local fake-IP
    /// routing by default (EXTREMELY DANGEROUS)
    #[arg(long = "dangerously-bypass-approvals-and-sandbox")]
    pub dangerously_bypass_approvals_and_sandbox: bool,
    /// System prompt to prepend (useful with --print for scripting)
    #[arg(long = "system-prompt")]
    pub system_prompt: Option<String>,
    /// Comma or space-separated list of tool names to allow (e.g. "Bash Edit Read")
    #[arg(long = "allowed-tools", num_args = 1..)]
    pub allowed_tools: Vec<String>,
    /// Comma or space-separated list of tool names to deny (e.g. "Bash Edit")
    #[arg(long = "disallowed-tools", num_args = 1..)]
    pub disallowed_tools: Vec<String>,
    /// Additional directories to allow tool access to
    #[arg(long = "add-dir", num_args = 1..)]
    pub add_dir: Vec<String>,
    /// Enable verbose output (overrides config setting)
    #[arg(long = "verbose")]
    pub verbose: bool,
    /// Load MCP server config from JSON file(s) or inline JSON strings
    #[arg(long = "mcp-config", num_args = 1..)]
    pub mcp_config: Vec<String>,
    /// Overlay runtime settings from a JSON string or file path.
    ///
    /// Partial overlay: the JSON needs to mention only the fields you
    /// want to change; everything else keeps the value from config file
    /// + env + defaults. Inline vs. file is decided by a leading `{`.
    ///
    /// Examples:
    ///   astra -p 'fix tests' --model sonnet-4-6 \
    ///     --settings '{"memory":{"retrieval_top_k":8}}'
    ///   astra --settings overrides.json
    #[arg(long = "settings", value_name = "JSON-OR-PATH")]
    pub settings: Option<String>,
    /// Use a specific session ID (must be a valid UUID)
    #[arg(long = "session-id")]
    pub session_id: Option<String>,
    /// Set a display name for this session
    #[arg(short = 'n', long = "name")]
    pub session_name: Option<String>,
    /// Disable auto-loading of .astra/instructions.md project instructions
    #[arg(long = "no-instructions")]
    pub no_instructions: bool,
    /// Redact local journal content (ASTRA_JOURNAL_CONTENT_REDACT=1).
    /// One-shot results remain usable, but cannot be recovered or auto-resumed locally.
    #[arg(long = "no-journal-content")]
    pub no_journal_content: bool,
    /// Emit structured tracing to stderr (same as ASTRA_DIAGNOSTIC_LOG=1); hidden from --help
    #[arg(long = "diagnostic-log", hide = true)]
    pub diagnostic_log: bool,
    /// Append JSON tracing lines to this file (overrides ASTRA_LOG_FILE env); hidden from --help
    #[arg(long = "log-file", value_name = "PATH", hide = true)]
    pub log_file: Option<String>,
    /// Trace profile for this session: "production" (lean) or "dev" (verbose).
    /// Production keeps coarse operational traces; Dev enables full Trace-level capture.
    #[arg(long = "trace-profile", value_parser = ["production", "dev", "custom"])]
    pub trace_profile: Option<String>,
    /// Minimum trace level for this session: error, warn, info, debug, trace.
    /// Overrides the profile default.
    #[arg(long = "trace-level", value_parser = ["error", "warn", "info", "debug", "trace"])]
    pub trace_level: Option<String>,
    /// Comma-separated trace categories to enable (e.g. "tool_calls,llm_exchanges,phase_transition").
    /// Use "all" for every category.
    #[arg(long = "trace-cat", value_name = "CATS")]
    pub trace_cat: Option<String>,
    #[command(subcommand)]
    pub(crate) command: Option<Command>,
}

#[derive(Subcommand, Debug)]
#[command(allow_external_subcommands = true)]
pub(crate) enum Command {
    /// Start the interactive TUI (default when no args given)
    Interactive,
    /// Start an Astra service process
    Serve(ServeArgs),
    /// Register a new account
    Register(RegisterArgs),
    /// Log in with stored credentials
    Login(LoginArgs),
    /// Inspect the shared MOI login session (internal credential helper included)
    #[command(subcommand)]
    Auth(NativeAuthCommand),
    /// Show the current authenticated user
    Whoami,
    /// Refresh the current auth token
    Refresh,
    /// Log out and clear local credentials
    Logout,
    /// Check API health
    Health,
    /// Run a one-shot chat request
    Chat(ChatArgs),
    /// Inspect and manage sessions
    #[command(alias = "sessions")]
    #[command(subcommand)]
    Session(SessionCmd),
    /// Recover local workspace operations after checking that commands stopped
    #[command(subcommand)]
    Workspace(WorkspaceCmd),
    /// Introspect persistent agent state
    #[command(name = "self")]
    #[command(subcommand)]
    SelfInspect(SelfCmd),
    /// Inspect available models
    #[command(alias = "models")]
    #[command(subcommand)]
    Model(ModelCmd),
    /// Inspect and manage skills
    #[command(alias = "skills")]
    #[command(subcommand)]
    Skill(SkillCmd),
    /// Session audit: astra audit list/show/turns/tools
    #[command(subcommand)]
    Audit(AuditCmd),
    /// Local session journal (offline): astra journal digest
    #[command(subcommand)]
    Journal(JournalCmd),
    /// Manage MCP servers: astra mcp add/remove/list/get
    #[command(subcommand)]
    Mcp(McpCmd),
    /// Manage settings: astra config list/get/set
    #[command(subcommand)]
    Config(ConfigCmd),
    /// Administrative operations
    Admin(crate::admin_cli::AdminArgs),
    /// Generate shell completion script
    Completion(CompletionArgs),
    /// Diagnose installation, config, and connectivity
    Doctor,
    /// Start, inspect, and continue durable Work
    #[command(subcommand)]
    Work(WorkSubcommand),
    /// Memory search and inspection
    #[command(alias = "memories")]
    Memory(MemoryArgs),
    /// Review git changes with the agent
    Review(ReviewArgs),
    /// Search workspace content or changed files
    Grep(GrepArgs),
    /// Show git diffs
    Diff(DiffArgs),
    /// Permission mode and rule inspection
    #[command(visible_alias = "allow")]
    Permissions(PermissionsArgs),
    /// Inspect session checkpoints and turn payloads
    Debug(DebugArgs),
    /// Generate a bug report from current local state
    Bug(BugArgs),
    /// Inspect spawned agents
    #[command(alias = "agents")]
    Agent(AgentArgs),
    /// Dump the `/context` snapshot for a persisted session
    #[command(subcommand)]
    Context(ContextCmd),
    /// Direct message: astra "your question here"
    #[command(external_subcommand)]
    Message(Vec<String>),
}

#[derive(Subcommand, Debug)]
pub(crate) enum NativeAuthCommand {
    /// Select a MOI workspace; omit the ID to choose interactively (requires a terminal)
    Workspace {
        #[arg(conflicts_with = "clear")]
        id: Option<String>,
        #[arg(long)]
        clear: bool,
    },
    /// Show non-secret MOI session state
    Status {
        #[arg(long)]
        json: bool,
    },
    /// Internal pipe-only access credential protocol
    #[command(hide = true)]
    Credential {
        #[arg(long, value_parser = ["moi", "astra"])]
        target: String,
        #[arg(long)]
        output_fd: i32,
        #[arg(long)]
        generation: Option<String>,
    },
}

impl Command {
    pub(crate) fn profile_identity_admission(
        &self,
    ) -> crate::cli::cli_config::cli_utils::CliProfileIdentityAdmission {
        use crate::cli::cli_config::cli_utils::CliProfileIdentityAdmission;

        match self {
            Self::Login(_) | Self::Register(_) | Self::Workspace(_) => {
                CliProfileIdentityAdmission::AuthenticationBootstrap
            }
            Self::Admin(args) if args.is_authentication_bootstrap() => {
                CliProfileIdentityAdmission::AuthenticationBootstrap
            }
            _ => CliProfileIdentityAdmission::RequireBoundAccount,
        }
    }
}

#[derive(Subcommand, Debug)]
pub(crate) enum WorkspaceCmd {
    /// Confirm that earlier commands have stopped and allow file rollback
    ConfirmStopped,
}

impl Cli {
    /// Reject the ambiguous `astra <unknown> --help` shape before it can be
    /// interpreted as a direct model message and appended to a session.
    /// Direct-message shorthand remains supported; command-looking help must
    /// fail fast because its natural meaning is CLI discovery, not chat.
    fn validate_external_message_shorthand(&self) -> Result<(), String> {
        let Some(Command::Message(words)) = self.command.as_ref() else {
            return Ok(());
        };
        if words.len() == 2 && matches!(words[1].as_str(), "--help" | "-h") {
            return Err(format!(
                "unknown command `{}`; run `astra --help` to list commands, or use `astra chat -m ...` for an explicit message",
                words[0]
            ));
        }
        Ok(())
    }

    /// Explicit permission options take precedence over the user setting.
    /// The danger flag conflicts with an explicit mode (validated separately).
    pub(crate) fn resolve_launch_permission_mode(
        &self,
        user_mode: impl FnOnce() -> Result<Option<PermissionMode>, String>,
    ) -> Result<Option<PermissionMode>, String> {
        // Print and scoped stdio never inherit executor authority from launch options.
        if self.print
            || matches!(self.command.as_ref(), Some(Command::Serve(args)) if matches!(args.mode, Some(ServeMode::Stdio { .. })))
        {
            return Ok(None);
        }
        if self.dangerously_bypass_approvals_and_sandbox {
            return Ok(Some(PermissionMode::DangerFullAccess));
        }
        if let Some(Command::Chat(args)) = &self.command {
            if let Some(mode) = &args.permission_mode {
                return mode.parse().map(Some);
            }
            if args.auto_approve {
                return Ok(Some(PermissionMode::Auto));
            }
        }
        if self.yes {
            // Preserve the surface-specific semantics of --yes.
            return Ok(None);
        }
        match self.command.as_ref() {
            None
            | Some(
                Command::Interactive
                | Command::Chat(_)
                | Command::Message(_)
                | Command::Permissions(_),
            ) => user_mode(),
            _ => Ok(None),
        }
    }

    /// Resolve conflicts before print or resume can take over command dispatch.
    pub(crate) fn validate_launch_options(&self) -> Result<(), String> {
        self.validate_external_message_shorthand()?;
        if matches!(self.command, Some(Command::Work(_))) {
            for (selected, flag) in [
                (self.print, "--print"),
                (self.continue_last, "--continue"),
                (self.resume.is_some(), "--resume"),
                (self.session_id.is_some(), "--session-id"),
            ] {
                if selected {
                    return Err(format!("Remove {flag} to run a Work command."));
                }
            }
        }
        let explicit_mode = match self.command.as_ref() {
            Some(Command::Chat(args)) => args.permission_mode.as_deref(),
            Some(Command::Work(WorkSubcommand::Continue(args))) if !args.use_goal => {
                astra_thin_client::WorkTurnRequestV1::validate_message(&args.message.join(" "))?;
                None
            }
            Some(Command::Work(WorkSubcommand::Start(args))) => {
                if args.goal.iter().all(|word| word.trim().is_empty()) {
                    return Err("work start requires a non-blank goal".into());
                }
                if args
                    .done_when
                    .iter()
                    .any(|criterion| criterion.trim().is_empty())
                {
                    return Err("Each --done-when criterion must contain text".into());
                }
                args.permission_mode.as_deref()
            }
            _ => None,
        };
        Self::validate_permission_mode_combination(
            self.dangerously_bypass_approvals_and_sandbox,
            explicit_mode,
        )
    }

    pub(crate) fn validate_permission_mode_combination(
        danger_full_access: bool,
        explicit_mode: Option<&str>,
    ) -> Result<(), String> {
        if danger_full_access && explicit_mode.is_some_and(|mode| !mode.trim().is_empty()) {
            return Err(
                "--dangerously-bypass-approvals-and-sandbox cannot be used with --permission-mode; remove --permission-mode to use danger full access, or remove the danger flag to honor the selected permission mode"
                    .to_string(),
            );
        }
        Ok(())
    }
}

/// Subcommands for the standalone `astra context` group.  Mirrors
/// the TUI's `/context` slash command but works without a running
/// TUI session — useful for forensic replay from a persisted session.
#[derive(Subcommand, Debug)]
pub(crate) enum ContextCmd {
    /// Dump a session's context as JSON, or a human-readable
    /// summary to stdout.
    ///
    /// Examples:
    ///     astra context dump                # most-recent session, JSON to ~/.astra/context-dumps/
    ///     astra context dump -s 01e363ed    # 8-char prefix (any unique prefix works)
    ///     astra context dump --summary      # plain-text summary to stdout, no file write
    ///     astra context dump -s abc -o snap.json
    #[command(verbatim_doc_comment)]
    Dump(ContextDumpArgs),
}

#[derive(clap::Args, Debug)]
pub(crate) struct ContextDumpArgs {
    /// Session id — any unique prefix (e.g. first 8 chars) works.
    /// When omitted, falls back to the most recently modified
    /// session in `~/.astra/sessions/`.
    #[arg(short = 's', long)]
    pub session: Option<String>,
    /// Write a JSON dump to this path instead of the default
    /// `~/.astra/context-dumps/<sid>-t<turn>-<ts>.json`.  Ignored
    /// when `--summary` is set.
    #[arg(short = 'o', long)]
    pub output: Option<String>,
    /// Print a human-readable summary to stdout instead of writing
    /// a JSON file.  Useful for `| grep`, CI logs, bug reports.
    #[arg(long)]
    pub summary: bool,
}

#[derive(Args, Debug)]
#[command(
    after_help = "Examples:\n  astra register --username alice --email alice@example.com --password secret"
)]
pub(crate) struct RegisterArgs {
    /// Username for the new account
    #[arg(long)]
    pub username: Option<String>,
    /// Email for the new account
    #[arg(long)]
    pub email: Option<String>,
    /// Password for the new account
    #[arg(long)]
    pub password: Option<String>,
}

#[derive(Args, Debug)]
#[command(
    after_help = "Examples:\n  astra login\n  astra login --device-code\n  astra login --manual\n  astra login --username alice --password secret"
)]
pub(crate) struct LoginArgs {
    /// Username to log in with
    #[arg(long)]
    pub username: Option<String>,
    /// Password to log in with
    #[arg(long)]
    pub password: Option<String>,
    /// Enter a Memoria connection key instead of opening the browser
    #[arg(long)]
    pub manual: bool,
    /// Sign in to MOI from a headless terminal using another device's browser
    #[arg(long, conflicts_with_all = ["username", "password", "manual"])]
    pub device_code: bool,
}

#[derive(Args, Debug)]
#[command(
    after_help = "Examples:\n  astra serve\n  astra serve http --host 127.0.0.1 --port 17001\n  astra serve stdio --caller-profile reviewer\n\nModes:\n  http   Starts the Axum HTTP API server. This is also the default when no mode is provided.\n  stdio  Starts a long-lived app-server over stdin/stdout JSON-RPC. A parent process sends requests on stdin and reads events/responses from stdout, allowing one child process to keep session and turn state across requests. In stdio mode stdout is reserved for protocol messages; diagnostics must go to stderr or a log file."
)]
pub(crate) struct ServeArgs {
    /// Serve mode. Defaults to `http` for backwards compatibility.
    #[command(subcommand)]
    pub mode: Option<ServeMode>,
    /// Address to listen on for the default HTTP mode
    #[arg(long, default_value = "127.0.0.1")]
    pub host: String,
    /// Port to listen on for the default HTTP mode
    #[arg(short, long, default_value_t = DEFAULT_API_PORT)]
    pub port: u16,
}

#[derive(Subcommand, Debug)]
pub(crate) enum ServeMode {
    /// Start the HTTP API server
    Http(ServeHttpArgs),
    /// Start the stdio JSON-RPC app-server
    #[command(
        after_help = "This mode speaks newline-delimited JSON-RPC on stdin/stdout. The parent process writes requests to stdin, reads responses and notifications from stdout, and may keep the child alive for multiple turns. Do not print human-readable output to stdout in this mode; use stderr or ASTRA_LOG_FILE for diagnostics."
    )]
    Stdio {
        /// Trusted configuration under ~/.astra/callers/<name>.json
        #[arg(long)]
        caller_profile: String,
        /// Pin this process to a previously issued Server Session.
        #[arg(long)]
        bound_thread: Option<String>,
    },
}

#[derive(Args, Debug)]
pub(crate) struct ServeHttpArgs {
    /// Address to listen on
    #[arg(long, default_value = "127.0.0.1")]
    pub host: String,
    /// Port to listen on
    #[arg(short, long, default_value_t = DEFAULT_API_PORT)]
    pub port: u16,
}

#[derive(Args, Debug)]
#[command(
    after_help = "Examples:\n  astra chat -m \"总结当前仓库结构\"\n  echo \"解释当前配置\" | astra chat --stdin --json --permission-mode deny"
)]
pub(crate) struct ChatArgs {
    /// Chat message text
    // A task, shell snippet, diff, or Markdown list commonly begins with a
    // hyphen.  Treat the next token as the explicit `--message` value rather
    // than attempting to parse it as another CLI option.
    #[arg(short = 'm', long = "message", allow_hyphen_values = true)]
    pub message: Option<String>,
    /// Existing session id to continue
    #[arg(long)]
    pub session_id: Option<String>,
    /// Do not auto-resume the most recent session when running one-shot chat.
    ///
    /// This is useful for benchmark/scripted runs where every invocation must
    /// start with an isolated server-created session.
    #[arg(long)]
    pub no_resume: bool,
    /// Model override
    #[arg(long)]
    pub model: Option<String>,
    /// Benchmark execution profile. Currently supports `swebench`.
    #[cfg(feature = "harness")]
    #[arg(long = "benchmark-profile", value_parser = parse_benchmark_profile_arg)]
    pub benchmark_profile: Option<astra_harness::HarnessProfile>,
    /// Enable explain mode (`--explain` => on, `--explain verbose` => verbose)
    #[arg(
        long,
        num_args = 0..=1,
        default_missing_value = "on",
        value_name = "MODE",
        value_parser = parse_explain_mode_arg
    )]
    pub explain: Option<crate::cli::session::session_state::ExplainMode>,
    /// Skip approval prompts; hard safety denies still apply
    #[arg(short = 'y', long = "auto-approve", default_value_t = false)]
    pub auto_approve: bool,
    /// Permission mode: auto, bypass, plan, accept_edits, prompt (interactive, default), or deny.
    #[arg(long = "permission-mode", value_parser = parse_permission_mode_arg)]
    pub permission_mode: Option<String>,
    /// Suppress spinner and progress output (result still printed)
    #[arg(long, default_value_t = false)]
    pub quiet: bool,
    /// Output result as JSON (implies --quiet)
    #[arg(long, default_value_t = false)]
    pub json: bool,
    /// Read message from stdin instead of -m
    #[arg(long, default_value_t = false)]
    pub stdin: bool,
    /// Disable ANSI colors in output
    #[arg(long, default_value_t = false)]
    pub no_color: bool,
    /// Append extra context to the system prompt (used by gateway)
    #[arg(long = "append-system-prompt", hide = true)]
    pub append_system_prompt: Option<String>,
    /// Write structured JSONL events to this dedicated machine-event file.
    /// stderr remains a diagnostic channel and is never part of the JSONL
    /// protocol.
    #[arg(long = "stream-events", hide = true, value_name = "PATH")]
    pub stream_events: Option<PathBuf>,
    /// Bound a one-shot turn's execution time so cancellation and terminal
    /// serialization finish before an external process supervisor intervenes.
    #[arg(
        long = "max-wall-time-seconds",
        hide = true,
        value_parser = clap::value_parser!(u64).range(71..)
    )]
    pub max_wall_time_seconds: Option<u64>,
}

impl ChatArgs {
    pub(crate) fn one_shot_message(message: String) -> Self {
        Self {
            message: Some(message),
            session_id: None,
            no_resume: false,
            model: None,
            #[cfg(feature = "harness")]
            benchmark_profile: None,
            explain: None,
            auto_approve: false,
            permission_mode: None,
            quiet: false,
            json: false,
            stdin: false,
            no_color: false,
            append_system_prompt: None,
            stream_events: None,
            max_wall_time_seconds: None,
        }
    }
}

#[derive(Subcommand, Debug)]
pub(crate) enum WorkSubcommand {
    /// Start Work on the Server or in a local --workspace
    Start(WorkStartArgs),
    /// Show the current Goal, delivery state, and canonical Task Graph
    Show(WorkShowArgs),
    /// Look up the Work and branch bound to a Session without resuming it
    Binding { session_id: String },
    /// Continue a Work branch with guidance or a new constraint
    Continue(WorkContinueArgs),
}

#[derive(Args, Debug)]
pub(crate) struct WorkStartArgs {
    /// Run through the CLI local-tool runtime rooted at this workspace
    #[arg(long, value_name = "PATH")]
    pub workspace: Option<PathBuf>,
    /// Explicit non-interactive permission policy required with --workspace
    #[arg(long = "permission-mode", requires = "workspace", value_parser = ["deny", "plan", "accept_edits", "auto", "bypass"])]
    pub permission_mode: Option<String>,
    /// Explicit user-authored Done-when criterion; may be repeated
    #[arg(long = "done-when")]
    pub done_when: Vec<String>,
    /// Desired outcome. Use -- before literal text that looks like an option.
    #[arg(required = true, num_args = 1..)]
    pub goal: Vec<String>,
}

#[derive(Args, Debug)]
pub(crate) struct WorkShowArgs {
    /// Public Work identity
    pub work_id: String,
    /// Inspect a non-delivery branch
    #[arg(long)]
    pub branch: Option<String>,
    /// Print the exact JSON observation and Task Graph
    #[arg(long, default_value_t = false)]
    pub json: bool,
}

#[derive(Args, Debug)]
pub(crate) struct WorkContinueArgs {
    /// Public Work identity
    pub work_id: String,
    /// Continue a non-delivery branch
    #[arg(long)]
    pub branch: Option<String>,
    /// Send the full current Work goal to its delivery branch
    #[arg(long, conflicts_with = "message")]
    pub use_goal: bool,
    /// Guidance, correction, or additional constraint. Use -- before literal option names.
    #[arg(required_unless_present = "use_goal", num_args = 1..)]
    pub message: Vec<String>,
}

pub(crate) const DEFAULT_MEMORY_LIST_LIMIT: u32 = 20;

#[derive(Args, Debug)]
#[command(
    after_help = "Examples:\n  astra memory list\n  astra memory list --type profile\n  astra memory search --type profile 用户偏好\n  astra memory show <memory_id>\n  astra memory forget <memory_id>"
)]
pub(crate) struct MemoryArgs {
    #[command(subcommand)]
    pub command: Option<MemorySubcommand>,
}

#[derive(Subcommand, Debug)]
pub(crate) enum MemorySubcommand {
    /// List recent memories, newest first.
    List(MemoryListArgs),
    /// Semantic search across all memories.
    Search(MemorySearchArgs),
    /// Show full content of a single memory by id.
    Show(MemoryShowArgs),
    /// Permanently delete one memory by ID.
    Forget(MemoryForgetArgs),
}

#[derive(Args, Debug, Clone, PartialEq, Eq)]
pub(crate) struct MemoryListArgs {
    /// Filter by type. Omit to browse all saved memories.
    #[arg(long = "type", value_parser = clap::builder::PossibleValuesParser::new(astra_prompts::memory_types::SUPPORTED_MEMORIA_TYPES.iter().copied()))]
    pub memory_type: Option<String>,
    /// Maximum number of entries to print.
    #[arg(long, default_value_t = DEFAULT_MEMORY_LIST_LIMIT, value_parser = clap::value_parser!(u32).range(1..=500))]
    pub limit: u32,
    /// Continue from the cursor returned by a previous list request.
    #[arg(long)]
    pub cursor: Option<String>,
}

impl Default for MemoryListArgs {
    fn default() -> Self {
        Self {
            memory_type: None,
            limit: DEFAULT_MEMORY_LIST_LIMIT,
            cursor: None,
        }
    }
}

#[derive(Args, Debug, Clone, PartialEq, Eq)]
pub(crate) struct MemorySearchArgs {
    /// Limit results to one memory type. Place this before the query.
    #[arg(long = "type", value_parser = clap::builder::PossibleValuesParser::new(astra_prompts::memory_types::SUPPORTED_MEMORIA_TYPES.iter().copied()))]
    pub memory_type: Option<String>,
    /// Search query
    #[arg(required = true, num_args = 1.., trailing_var_arg = true)]
    pub query: Vec<String>,
}

#[derive(Args, Debug)]
pub(crate) struct MemoryShowArgs {
    /// Full memory ID from `astra memory list`.
    pub memory_id: String,
}

#[derive(Args, Debug, Clone, PartialEq, Eq)]
pub(crate) struct MemoryForgetArgs {
    /// Memory id to delete.
    pub memory_id: String,
    /// Reason to record in the audit trail.
    #[arg(long)]
    pub reason: Option<String>,
    /// Require read access and verify the record belongs to this session before deleting.
    #[arg(long)]
    pub if_session_id: Option<String>,
}

#[derive(Args, Debug)]
#[command(
    after_help = "Examples:\n  astra review\n  astra review working\n  astra review rev HEAD~2",
    override_usage = "astra review [head|working|rev <TARGET>|<TARGET>]"
)]
pub(crate) struct ReviewArgs {
    #[command(subcommand)]
    pub command: Option<ReviewSubcommand>,
    /// Optional review target such as a revision when not using a named subcommand
    #[arg(trailing_var_arg = true)]
    pub target: Vec<String>,
}

#[derive(Subcommand, Debug)]
pub(crate) enum ReviewSubcommand {
    /// Review the current HEAD commit
    Head,
    /// Review working tree changes
    Working,
    /// Review a specific git revision
    Rev(ReviewTargetArgs),
}

#[derive(Args, Debug)]
pub(crate) struct ReviewTargetArgs {
    /// Revision, commit hash, or ref
    #[arg(required = true, num_args = 1.., trailing_var_arg = true)]
    pub target: Vec<String>,
}

#[derive(Args, Debug)]
#[command(
    after_help = "Examples:\n  astra grep selector\n  astra grep files 'rust/**/*.rs'\n  astra grep review permission",
    override_usage = "astra grep <PATTERN> | astra grep content <PATTERN> | astra grep files <GLOB> | astra grep review <PATTERN>"
)]
pub(crate) struct GrepArgs {
    #[command(subcommand)]
    pub command: Option<GrepSubcommand>,
    /// Workspace content search pattern when not using a named subcommand
    #[arg(required = true, num_args = 1.., trailing_var_arg = true)]
    pub pattern: Vec<String>,
}

#[derive(Subcommand, Debug)]
pub(crate) enum GrepSubcommand {
    /// Search workspace content
    Content(GrepPatternArgs),
    /// Match files by glob
    Files(GrepPatternArgs),
    /// Search only changed files relevant to review
    Review(GrepPatternArgs),
}

#[derive(Args, Debug)]
pub(crate) struct GrepPatternArgs {
    /// Search pattern or glob
    #[arg(required = true, num_args = 1.., trailing_var_arg = true)]
    pub pattern: Vec<String>,
}

#[derive(Args, Debug)]
#[command(
    after_help = "Examples:\n  astra permissions rules\n  astra permissions auto\n  astra permissions bypass\n  astra permissions plan\n  astra permissions accept_edits\n  astra permissions prompt\n  astra permissions trust\n  astra permissions trace"
)]
pub(crate) struct PermissionsArgs {
    #[command(subcommand)]
    pub command: Option<PermissionsSubcommand>,
}

#[derive(Subcommand, Debug)]
pub(crate) enum PermissionsSubcommand {
    /// Auto-approve allowed tool calls
    Auto,
    /// Skip approval prompts; catastrophic and policy hard-denies still apply
    Bypass,
    /// Auto-approve workspace-local edits while still prompting for shell and external writes
    #[command(name = "accept_edits")]
    AcceptEdits,
    /// Read-only investigation mode: allow reads, deny mutations
    Plan,
    /// Prompt before running allowed tool calls
    Prompt,
    /// Deny writes and high-risk tools
    Deny,
    /// Show permission rules summary
    Rules,
    /// Trust this workspace and enable saved workspace allow rules
    Trust,
    /// Mark this workspace untrusted and ignore saved workspace allow rules
    Untrust,
    /// Show recent permission audit events
    Trace(PermissionsTraceArgs),
}

#[derive(Args, Debug)]
pub(crate) struct PermissionsTraceArgs {
    /// Write redacted JSONL audit events to this file
    #[arg(long = "export", value_name = "PATH")]
    pub export: Option<PathBuf>,
}

#[derive(Args, Debug)]
#[command(
    after_help = "Examples:\n  astra debug\n  astra debug d5c81bcf-d811-4d66-a559-e4da775d6e92"
)]
pub(crate) struct DebugArgs {
    /// Session id to inspect; defaults to the active session
    pub session_id: Option<String>,
}

#[derive(Args, Debug)]
#[command(
    after_help = "Examples:\n  astra agent list\n  astra agent status dev-planner\n  astra agent logs dev-planner"
)]
pub(crate) struct AgentArgs {
    #[command(subcommand)]
    pub command: Option<AgentSubcommand>,
}

#[derive(Subcommand, Debug)]
pub(crate) enum AgentSubcommand {
    /// List active agents
    List,
    /// Show agent status
    Status(AgentIdArgs),
    /// Stop an agent
    Stop(AgentIdArgs),
    /// Show recent agent logs
    Logs(AgentIdArgs),
}

#[derive(Args, Debug)]
pub(crate) struct AgentIdArgs {
    /// Agent identifier
    pub agent_id: String,
}

#[derive(Args, Debug)]
#[command(
    after_help = "Examples:\n  astra diff\n  astra diff staged\n  astra diff stat crates/astra-cli/src/main.rs\n  astra diff show HEAD~1",
    override_usage = "astra diff [<PATH>...] | astra diff staged [<PATH>...] | astra diff unstaged [<PATH>...] | astra diff stat [<PATH>...] | astra diff show <REV> [<PATH>...]"
)]
pub(crate) struct DiffArgs {
    #[command(subcommand)]
    pub command: Option<DiffSubcommand>,
    /// Optional path filters when not using a named subcommand
    #[arg(trailing_var_arg = true)]
    pub paths: Vec<String>,
}

#[derive(Subcommand, Debug)]
pub(crate) enum DiffSubcommand {
    /// Show staged changes
    Staged(DiffPathsArgs),
    /// Show unstaged changes
    Unstaged(DiffPathsArgs),
    /// Show diff stat summary
    Stat(DiffPathsArgs),
    /// Show a specific revision
    Show(DiffShowArgs),
}

#[derive(Args, Debug)]
pub(crate) struct DiffPathsArgs {
    /// Optional path filters
    #[arg(trailing_var_arg = true)]
    pub paths: Vec<String>,
}

#[derive(Args, Debug)]
pub(crate) struct DiffShowArgs {
    /// Revision, commit hash, or ref
    pub rev: String,
    /// Optional path filters
    #[arg(trailing_var_arg = true)]
    pub paths: Vec<String>,
}

#[derive(Args, Debug)]
#[command(after_help = "Examples:\n  astra bug\n  astra bug copy\n  astra bug save")]
pub(crate) struct BugArgs {
    #[command(subcommand)]
    pub command: Option<BugSubcommand>,
}

#[derive(Subcommand, Debug)]
pub(crate) enum BugSubcommand {
    /// Print the report to the terminal
    Print,
    /// Copy the report to the clipboard
    Copy,
    /// Save the report to a file
    Save,
}

#[derive(Subcommand, Debug)]
#[command(
    after_help = "Examples:\n  astra session list\n  astra session show 550e8400-e29b-41d4-a716-446655440000\n  astra session cancel 550e8400-e29b-41d4-a716-446655440000\n  astra session capture latest\n  astra session capture download --output llm_capture.json"
)]
pub(crate) enum SessionCmd {
    /// Evaluate supplied evidence with one governed, tool-free model invocation
    Judge(SessionJudgeArgs),
    /// List sessions
    List(SessionListArgs),
    /// Show session details
    Show(SessionShowArgs),
    /// Check whether session execution has finished
    Status {
        /// Session ID, or the exact run ID with --run
        id: String,
        /// Inspect a single run
        #[arg(long)]
        run: bool,
    },
    /// Save a compact continuation for an idle Server-backed session
    SaveContinuation(SessionIdArgs),
    /// Close an active session
    Close(SessionIdArgs),
    /// Cancel active runs in a session and mark it cancelled
    Cancel(SessionIdArgs),
    /// Delete a session record
    Delete(SessionIdArgs),
    /// Inspect or download session-scoped LLM captures
    #[command(subcommand)]
    Capture(SessionCaptureCmd),
}

#[derive(Args, Debug)]
pub(crate) struct SessionJudgeArgs {
    /// JudgmentRequest JSON with shared evidence and typed questions; use - to read stdin
    #[arg(short, long)]
    pub message: String,
    /// Active Server model selector
    #[arg(long)]
    pub model: String,
    /// Server-owned provider deadline in seconds
    #[arg(long, default_value_t = 120, value_parser = clap::value_parser!(u64).range(1..=120))]
    pub timeout_seconds: u64,
}

#[derive(Subcommand, Debug)]
pub(crate) enum SessionCaptureCmd {
    /// Show the latest capture for a session
    Latest(SessionCaptureLatestArgs),
    /// Download the latest capture for a session to a JSON file
    Download(SessionCaptureDownloadArgs),
}

#[derive(Args, Debug)]
pub(crate) struct SessionCaptureLatestArgs {
    /// Session id or unique prefix (defaults to the most recent resumable session)
    pub session_id: Option<String>,
    /// Artifact kind to read (defaults to llm_capture)
    #[arg(long, default_value = "llm_capture")]
    pub artifact_kind: String,
}

#[derive(Args, Debug)]
pub(crate) struct SessionCaptureDownloadArgs {
    /// Session id or unique prefix (defaults to the most recent resumable session)
    pub session_id: Option<String>,
    /// Artifact kind to download (defaults to llm_capture)
    #[arg(long, default_value = "llm_capture")]
    pub artifact_kind: String,
    /// Output file or directory (defaults to <kind>_<artifact-id>.json in the current directory)
    #[arg(long)]
    pub output: Option<std::path::PathBuf>,
}

#[derive(Subcommand, Debug)]
#[command(
    after_help = "Examples:\n  astra self snapshot\n  astra self reflect\n  astra self profile 550e8400-e29b-41d4-a716-446655440000\n  astra self mutate preview --path compression.compression_threshold --value 0.8\n  astra self mutate apply --session-id 550e8400-e29b-41d4-a716-446655440000 --path memory.retrieval_top_k --value 7"
)]
pub(crate) enum SelfCmd {
    /// Full persistent self snapshot for a session
    Snapshot(SelfSessionArgs),
    /// Liquid reflection summary reconstructed from persistent local state
    Reflect(SelfReflectArgs),
    /// Core self-model profile (capabilities, state, goals, constraints)
    Profile(SelfSessionArgs),
    /// Goal and plan state for a session
    Goal(SelfSessionArgs),
    /// Latest context-assembly trace and selector context
    Trace(SelfSessionArgs),
    /// Budget and pressure view for the effective runtime config
    Budget(SelfSessionArgs),
    /// Recent adaptive and feedback-like signals
    Signals(SelfSessionArgs),
    /// Session-scoped tool health and blocked tool state
    Health(SelfSessionArgs),
    /// Recent journal events
    Journal(SelfJournalArgs),
    /// Validate persisted self state and tuned config invariants
    Verify(SelfSessionArgs),
    /// Preview or apply persistent self mutations
    #[command(subcommand)]
    Mutate(SelfMutateCmd),
}

#[derive(Args, Debug)]
pub(crate) struct SelfSessionArgs {
    /// Session id or unique prefix (defaults to the most recent resumable session)
    pub session_id: Option<String>,
}

#[derive(Args, Debug)]
pub(crate) struct SelfReflectArgs {
    /// Session id or unique prefix (defaults to the most recent resumable session)
    pub session_id: Option<String>,
    /// Observation topic to prioritize in the local reflection surface
    #[arg(long, default_value = "overview", value_parser = ["overview", "runtime", "execution", "knowledge", "adaptation"])]
    pub topic: String,
    /// Optional observation facet under the selected topic
    #[arg(long)]
    pub facet: Option<String>,
    /// Optional concrete question to keep in the reflection prompt preview
    #[arg(long)]
    pub question: Option<String>,
    /// Maximum number of recent events to use for the reflection window
    #[arg(long, default_value_t = 20)]
    pub last_n: usize,
}

#[derive(Args, Debug)]
pub(crate) struct SelfJournalArgs {
    /// Session id or unique prefix (defaults to the most recent resumable session)
    pub session_id: Option<String>,
    /// Maximum number of recent events to return
    #[arg(long, default_value_t = 20)]
    pub limit: usize,
}

#[derive(Subcommand, Debug)]
pub(crate) enum SelfMutateCmd {
    /// Preview a RuntimeConfig mutation without persisting it
    Preview(SelfMutateConfigArgs),
    /// Apply a RuntimeConfig mutation to persisted session state
    Apply(SelfMutateConfigArgs),
}

#[derive(Args, Debug)]
pub(crate) struct SelfMutateConfigArgs {
    /// Session id or unique prefix (defaults to the most recent resumable session)
    #[arg(long)]
    pub session_id: Option<String>,
    /// Dotted RuntimeConfig path (for example: compression.compression_threshold)
    #[arg(long)]
    pub path: String,
    /// New value as JSON (falls back to a raw string when not valid JSON)
    #[arg(long)]
    pub value: String,
}

#[derive(Args, Debug)]
pub(crate) struct SessionListArgs {
    #[arg(long)]
    pub agent_id: Option<String>,
    #[arg(long)]
    pub status: Option<String>,
    #[arg(long, default_value_t = 20)]
    pub limit: u32,
    #[arg(long, default_value_t = 0)]
    pub offset: u32,
}

#[derive(Args, Debug)]
pub(crate) struct SessionShowArgs {
    pub session_id: String,
    /// Capture the Server run tree and reflection together for execution inspection
    #[arg(long)]
    pub execution: bool,
    /// Include the complete bounded Server transcript in execution inspection
    #[arg(long, requires = "execution")]
    pub transcript: bool,
    /// Include bounded recent Server events for each run; not complete event history
    #[arg(long, requires = "execution")]
    pub run_events: bool,
}

#[derive(Args, Debug)]
pub(crate) struct SessionIdArgs {
    pub session_id: String,
}

#[derive(Subcommand, Debug)]
#[command(
    after_help = "Examples:\n  astra model add\n  astra model list\n  astra model add deepseek --provider deepseek --model deepseek-v4-flash --context-window 1000000 --api-key-stdin --default\n  astra model add gateway --provider openai-compatible --base-url https://gateway.example/v1 --model MODEL_ID --api-key-stdin\n  astra model show deepseek\n  astra model probe deepseek"
)]
pub(crate) enum ModelCmd {
    /// Link a subscription account using browser authorization
    Connect(ModelConnectArgs),
    /// List your provider connections without credential material
    Connections,
    /// Revoke a linked account and disable its models
    Disconnect { connection_id: String },
    /// List available models
    List,
    /// Add a personal Cloud BYOK model
    Add(ModelAddArgs),
    /// Show model details
    Show(ModelShowArgs),
    /// Check a personal model credential and endpoint
    Probe(ModelShowArgs),
    /// Delete a personal Cloud BYOK model
    Delete(ModelShowArgs),
}

#[derive(Args, Debug)]
pub(crate) struct ModelAddArgs {
    /// Subscription connection UUID (for provider chatgpt)
    #[arg(long = "connection")]
    pub connection_id: Option<String>,
    /// Configuration alias used with chat --model (wizard default: provider model ID)
    #[arg(value_name = "ALIAS")]
    pub name: Option<String>,
    /// Model provider (omit to choose interactively)
    #[arg(long, value_parser = ["openai", "anthropic", "deepseek", "openai-compatible", "chatgpt"])]
    pub provider: Option<String>,
    /// Exact model ID from your provider's API documentation (not the Astra alias)
    #[arg(long)]
    pub model: Option<String>,
    /// HTTPS API base URL, required for openai-compatible
    #[arg(long)]
    pub base_url: Option<String>,
    /// API format required by the provider (default: chat)
    #[arg(long = "api-format", value_parser = ["chat", "responses"])]
    pub api_format: Option<String>,
    /// Read the API key from standard input
    #[arg(long)]
    pub api_key_stdin: bool,
    /// Make this the default model for the current user
    #[arg(long)]
    pub default: bool,
    /// Model context-window size in tokens
    #[arg(long, default_value_t = 128_000)]
    pub context_window: i32,
}

#[derive(Args, Debug)]
pub(crate) struct ModelConnectArgs {
    #[arg(value_parser=["chatgpt"])]
    pub provider: String,
    #[arg(long)]
    pub label: Option<String>,
    /// Reauthorize the same account registration
    #[arg(long)]
    pub connection: Option<String>,
    /// Retry a failed code exchange using its issued registration
    #[arg(long = "retry", conflicts_with = "connection")]
    pub retry_authorization_id: Option<String>,
}

#[derive(Args, Debug)]
pub(crate) struct ModelShowArgs {
    pub model_name: String,
}

#[derive(Subcommand, Debug)]
#[command(
    after_help = "Examples:\n  astra skill list\n  astra skill show memory-search\n  astra skill status"
)]
pub(crate) enum SkillCmd {
    /// List visible skills
    List(SkillListArgs),
    /// Show skill details
    Show(SkillShowArgs),
    /// Show skill group status
    Status(SkillStatusArgs),
}

#[derive(Args, Debug)]
pub(crate) struct SkillListArgs {
    #[arg()]
    pub query: Vec<String>,
    #[arg(long, default_value_t = 50)]
    pub limit: u32,
    #[arg(long, default_value_t = 0)]
    pub offset: u32,
    #[arg(long)]
    pub source: Option<String>,
    #[arg(long)]
    pub category: Option<String>,
}

#[derive(Args, Debug)]
pub(crate) struct SkillShowArgs {
    pub skill_id: String,
    #[arg(long)]
    pub version: Option<String>,
}

#[derive(Args, Debug)]
pub(crate) struct SkillStatusArgs {
    #[arg(long, default_value_t = 50)]
    pub per_group: u32,
}

#[derive(Subcommand, Debug)]
pub(crate) enum AuditCmd {
    /// List sessions with filters (status, model, since/until)
    List(AuditListArgs),
    /// Show audit summary for a session
    Show(AuditShowArgs),
    /// List turns in a session (paginated)
    Turns(AuditTurnsArgs),
    /// Show tool analytics for a session (or cross-session)
    Tools(AuditToolsArgs),
}

#[derive(Args, Debug)]
pub(crate) struct AuditListArgs {
    #[arg(long)]
    pub status: Option<String>,
    #[arg(long)]
    pub model: Option<String>,
    #[arg(long)]
    pub since: Option<String>,
    #[arg(long)]
    pub until: Option<String>,
    #[arg(long)]
    pub min_turns: Option<u32>,
    #[arg(long, default_value = "created")]
    pub sort: String,
    #[arg(long, default_value_t = 20)]
    pub limit: u32,
    #[arg(long, default_value_t = 1)]
    pub page: u32,
}

#[derive(Args, Debug)]
pub(crate) struct AuditShowArgs {
    pub session_id: String,
}

#[derive(Args, Debug)]
pub(crate) struct AuditTurnsArgs {
    pub session_id: String,
    /// Show detail for a specific turn number
    #[arg(long)]
    pub turn: Option<u32>,
    #[arg(long, default_value_t = 1)]
    pub page: u32,
    #[arg(long, default_value_t = 20)]
    pub per_page: u32,
}

#[derive(Args, Debug)]
pub(crate) struct AuditToolsArgs {
    /// Session ID; omit for cross-session tool analytics
    pub session_id: Option<String>,
    #[arg(long)]
    pub since: Option<String>,
    #[arg(long)]
    pub until: Option<String>,
}

#[derive(Subcommand, Debug)]
pub(crate) enum JournalCmd {
    /// Print a deterministic digest of a local session journal (JSON or text)
    Digest(JournalDigestArgs),
    /// Render the delegation / sub-run tree for a session (ASCII or JSON)
    Tree(JournalTreeArgs),
    /// Compare two session journals on tool sequence, token totals, event counts
    Diff(JournalDiffArgs),
}

#[derive(Args, Debug)]
pub(crate) struct JournalTreeArgs {
    /// Session id, unique prefix, `last`, or omit for most recent local journal
    #[arg(value_name = "SESSION")]
    pub session_id: Option<String>,
    /// Same meaning as positional SESSION (positional wins if both are set)
    #[arg(long = "session", value_name = "SESSION")]
    pub session: Option<String>,
    /// Output format: text (default) or json
    #[arg(long, default_value = "text")]
    pub format: String,
}

#[derive(Args, Debug)]
pub(crate) struct JournalDiffArgs {
    /// First session id (or unique prefix / `last`).
    #[arg(value_name = "A")]
    pub a: String,
    /// Second session id (or unique prefix / `last`).
    #[arg(value_name = "B")]
    pub b: String,
    /// Output format: text (default) or json
    #[arg(long, default_value = "text")]
    pub format: String,
}

#[derive(Args, Debug)]
pub(crate) struct JournalDigestArgs {
    /// Session id, unique prefix, `last`, or omit for most recent local journal
    #[arg(value_name = "SESSION")]
    pub session_id: Option<String>,
    /// Same meaning as positional SESSION (positional wins if both are set)
    #[arg(long = "session", value_name = "SESSION")]
    pub session: Option<String>,
    /// Output format: json or text
    #[arg(long, default_value = "json")]
    pub format: String,
    /// all (default) or summary (smaller turn rows)
    #[arg(long)]
    pub focus: Option<String>,
}

#[derive(Subcommand, Debug)]
#[command(
    after_long_help = "MCP configuration: project $CWD/.astra/mcp.json; user ~/.astra/mcp.json (or $ASTRA_LOCAL_STATE_ROOT/mcp.json).\nChat loads the first enabled definition by name: project > skill manifests > user.\nUse `astra mcp list --effective` to inspect that configuration without connecting.\nUse `astra mcp add-json NAME JSON [-s project|user]` for one server entry (not a mcpServers wrapper).\nSupported JSON types: stdio (command, args, env), sse, streamable_http, ws (url, headers, auth_token).\nConfiguration changes apply on the next chat startup. Adding configuration does not install a server."
)]
pub(crate) enum McpCmd {
    /// List configured MCP servers
    List(McpListArgs),
    /// Add a stdio MCP server
    Add(McpAddArgs),
    /// Add an MCP server from a JSON config string
    #[command(name = "add-json")]
    AddJson(McpAddJsonArgs),
    /// Remove an MCP server
    Remove(McpRemoveArgs),
    /// Show the effective MCP server and its source (connection settings hidden)
    Get(McpGetArgs),
    /// Test connection to an MCP server and list its tools
    Test(McpTestArgs),
    /// Ping an MCP server to check connectivity
    Ping(McpPingArgs),
}

#[derive(Args, Debug)]
pub(crate) struct McpListArgs {
    /// Config scope: project or user (use --effective for chat's merged config)
    #[arg(short = 's', long, default_value = "project", value_parser = ["project", "user"])]
    pub scope: String,
    /// Show chat's effective project + skills + user configuration without connecting
    #[arg(long, conflicts_with = "scope")]
    pub effective: bool,
}

#[derive(Args, Debug)]
pub(crate) struct McpAddArgs {
    /// Server name
    pub name: String,
    /// Command to run
    pub command: String,
    /// Command arguments
    #[arg(trailing_var_arg = true)]
    pub args: Vec<String>,
    /// Config scope: project or user
    #[arg(short = 's', long, default_value = "project")]
    pub scope: String,
}

#[derive(Args, Debug)]
pub(crate) struct McpAddJsonArgs {
    /// Server name
    pub name: String,
    /// JSON configuration string
    pub json: String,
    /// Config scope: project or user
    #[arg(short = 's', long, default_value = "project")]
    pub scope: String,
}

#[derive(Args, Debug)]
pub(crate) struct McpRemoveArgs {
    /// Server name to remove
    pub name: String,
    /// Config scope: project or user
    #[arg(short = 's', long, default_value = "project")]
    pub scope: String,
}

#[derive(Args, Debug)]
pub(crate) struct McpGetArgs {
    /// Server name to inspect
    pub name: String,
}

#[derive(Args, Debug)]
pub(crate) struct McpTestArgs {
    /// Server name to test
    pub name: String,
    /// Config scope: project or user
    #[arg(short = 's', long, default_value = "project")]
    pub scope: String,
}

#[derive(Args, Debug)]
pub(crate) struct McpPingArgs {
    /// Server name to ping
    pub name: String,
    /// Config scope: project or user
    #[arg(short = 's', long, default_value = "project")]
    pub scope: String,
}

#[derive(Args, Debug)]
pub(crate) struct CompletionArgs {
    /// Shell to generate completions for
    #[arg(value_enum)]
    pub shell: clap_complete::Shell,
}

#[derive(Subcommand, Debug)]
pub(crate) enum ConfigCmd {
    /// List all settings and their values
    List,
    /// Get a specific setting value
    Get(ConfigGetArgs),
    /// Set a setting value
    Set(ConfigSetArgs),
    /// Show the resolved workflow-guard policy for a model
    ShowPolicy(ConfigShowPolicyArgs),
    /// Inspect the content-addressed history of saved configs.
    #[command(subcommand)]
    Version(ConfigVersionCmd),
}

/// `astra config version ...` — browse, diff, and inspect saved config
/// versions. Every `/config` save and every session startup writes an
/// entry to the version store (`~/.astra/config/versions/`); these
/// commands are the read-side of that store.
#[derive(Subcommand, Debug)]
pub(crate) enum ConfigVersionCmd {
    /// List versions newest-first.
    List(ConfigVersionListArgs),
    /// Print the TOML body of a specific version.
    Show(ConfigVersionShowArgs),
    /// Show field-level diff between two versions.
    Diff(ConfigVersionDiffArgs),
    /// Print the id of the config the current process would run under.
    Current,
}

#[derive(Args, Debug)]
pub(crate) struct ConfigVersionListArgs {
    /// Maximum number of rows to render (default: all).
    #[arg(long)]
    pub limit: Option<usize>,
}

#[derive(Args, Debug)]
pub(crate) struct ConfigVersionShowArgs {
    /// Version id (full or a unique prefix, e.g. `cfg_a7b2`).
    pub id: String,
}

#[derive(Args, Debug)]
pub(crate) struct ConfigVersionDiffArgs {
    /// First version id (or unique prefix).
    pub a: String,
    /// Second version id (or unique prefix).
    pub b: String,
}

#[derive(Args, Debug)]
pub(crate) struct ConfigGetArgs {
    /// Setting key (e.g. default_model, verbose, api_url)
    pub key: String,
}

#[derive(Args, Debug)]
pub(crate) struct ConfigSetArgs {
    /// Setting key
    pub key: String,
    /// Setting value
    pub value: String,
}

#[derive(Args, Debug)]
pub(crate) struct ConfigShowPolicyArgs {
    /// Model id to resolve the policy for (substring-matched against
    /// built-in and user profiles). Omit to show global defaults.
    #[arg(long)]
    pub model: Option<String>,
    /// Emit the resolved policy as JSON instead of human-readable text.
    #[arg(long)]
    pub json: bool,
}

#[cfg(test)]
mod tests {
    use super::{Cli, Command, ModelCmd, SessionCmd, WorkSubcommand};
    use clap::{CommandFactory, Parser};

    #[test]
    fn work_start_distinguishes_options_from_literal_goal_text() {
        for args in [
            ["--workspace", ".", "--permission-mode", "deny", "build"],
            ["--workspace", ".", "build", "--permission-mode", "deny"],
            ["build", "--workspace", ".", "--permission-mode", "deny"],
        ] {
            let cli =
                Cli::try_parse_from(["astra", "work", "start"].into_iter().chain(args)).unwrap();
            let Some(Command::Work(WorkSubcommand::Start(start))) = cli.command else {
                panic!()
            };
            assert_eq!(start.workspace, Some(".".into()));
            assert_eq!(start.permission_mode.as_deref(), Some("deny"));
            assert_eq!(start.goal, ["build"]);
        }
        let cli =
            Cli::try_parse_from(["astra", "work", "start", "--", "build", "--workspace", "."])
                .unwrap();
        let Some(Command::Work(WorkSubcommand::Start(start))) = cli.command else {
            panic!()
        };
        assert_eq!(start.goal, ["build", "--workspace", "."]);
        assert!(start.workspace.is_none());
    }

    #[test]
    fn device_code_login_is_explicit_and_conflicts_with_other_login_methods() {
        let cli = Cli::try_parse_from(["astra", "login", "--device-code"]).unwrap();
        assert!(matches!(cli.command, Some(Command::Login(args)) if args.device_code));
        for extra in [
            vec!["--manual"],
            vec!["--username", "alice"],
            vec!["--password", "secret"],
        ] {
            let mut args = vec!["astra", "login", "--device-code"];
            args.extend(extra);
            assert!(Cli::try_parse_from(args).is_err());
        }
        let cli = Cli::try_parse_from(["astra", "login"]).unwrap();
        assert!(matches!(cli.command, Some(Command::Login(args)) if !args.device_code));
    }

    #[test]
    fn mcp_effective_view_is_explicit_and_conflicts_with_a_selected_scope() {
        let cli = Cli::try_parse_from(["astra", "mcp", "list", "--effective"]).unwrap();
        assert!(
            matches!(cli.command, Some(Command::Mcp(super::McpCmd::List(args))) if args.effective)
        );
        let cli = Cli::try_parse_from(["astra", "mcp", "list"]).unwrap();
        assert!(
            matches!(cli.command, Some(Command::Mcp(super::McpCmd::List(args))) if !args.effective && args.scope == "project")
        );
        for scope in ["project", "user"] {
            let cli = Cli::try_parse_from(["astra", "mcp", "list", "-s", scope]).unwrap();
            assert!(
                matches!(cli.command, Some(Command::Mcp(super::McpCmd::List(args))) if args.scope == scope)
            );
            assert!(
                Cli::try_parse_from(["astra", "mcp", "list", "--effective", "-s", scope]).is_err()
            );
        }
        assert!(Cli::try_parse_from(["astra", "mcp", "list", "-s", "unknown"]).is_err());
        let cli = Cli::try_parse_from([
            "astra",
            "mcp",
            "add",
            "-s",
            "project",
            "example",
            "/path/to/mcp-server",
            "--",
            "--server-argument",
        ])
        .unwrap();
        assert!(
            matches!(cli.command, Some(Command::Mcp(super::McpCmd::Add(args))) if args.args == ["--server-argument"])
        );
        let mut command = Cli::command();
        let help = command
            .find_subcommand_mut("mcp")
            .unwrap()
            .render_long_help()
            .to_string();
        assert!(help.contains(".astra/mcp.json"));
        assert!(help.contains("streamable_http"));
        assert!(help.contains("add-json"));
        assert!(help.contains("does not install"));
    }

    #[test]
    fn cli_has_no_unbacked_messaging_or_session_replay_commands() {
        let mut command = Cli::command();
        for name in ["messaging", "replay"] {
            assert!(command.find_subcommand(name).is_none());
            assert!(!command.render_long_help().to_string().contains(name));
            assert!(Cli::try_parse_from(["astra", "help", name]).is_err());
            // Retired names remain ordinary free text, not compatibility commands.
            let cli = Cli::try_parse_from(["astra", name]).unwrap();
            assert!(matches!(cli.command, Some(Command::Message(words)) if words == [name]));
        }
    }

    #[test]
    fn session_judge_is_an_explicit_command_with_a_bounded_provider_deadline() {
        let args = [
            "astra",
            "session",
            "judge",
            "--model",
            "judge-model",
            "-m",
            "evaluate evidence",
        ];
        let cli = Cli::try_parse_from(args).unwrap();
        assert!(matches!(
            cli.command,
            Some(Command::Session(SessionCmd::Judge(_)))
        ));
        for invalid in ["0", "121"] {
            assert!(
                Cli::try_parse_from(args.into_iter().chain(["--timeout-seconds", invalid]))
                    .is_err()
            );
        }
    }

    #[test]
    fn session_cancel_is_a_distinct_lifecycle_command() {
        let cli = Cli::try_parse_from([
            "astra",
            "session",
            "cancel",
            "550e8400-e29b-41d4-a716-446655440000",
        ])
        .expect("session cancel command");
        let Some(Command::Session(SessionCmd::Cancel(args))) = cli.command else {
            panic!("expected SessionCmd::Cancel")
        };
        assert_eq!(args.session_id, "550e8400-e29b-41d4-a716-446655440000");
    }

    #[test]
    fn work_guidance_validates_the_joined_message_before_authentication() {
        let limit = astra_thin_client::WorkTurnRequestV1::MAX_MESSAGE_BYTES;
        let prefix = "x".repeat(limit - 4);
        for (words, valid) in [
            (vec![" ", "  "], false),
            (vec![prefix.as_str(), "界"], true),
            (vec![prefix.as_str(), "界!"], false),
            (vec!["--use-goal"], true),
        ] {
            let args = ["astra", "work", "continue", "work-1"]
                .into_iter()
                .chain(words);
            assert_eq!(
                Cli::try_parse_from(args)
                    .unwrap()
                    .validate_launch_options()
                    .is_ok(),
                valid
            );
        }
    }

    #[test]
    fn work_commands_are_typed_and_do_not_reinterpret_goal_or_guidance() {
        let start = Cli::try_parse_from([
            "astra",
            "work",
            "start",
            "--done-when",
            "targeted tests pass",
            "implement",
            "the",
            "feature",
        ])
        .expect("Start Work");
        let Some(Command::Work(WorkSubcommand::Start(start))) = start.command else {
            panic!("expected typed Start Work")
        };
        assert_eq!(start.done_when, ["targeted tests pass"]);
        assert_eq!(start.goal, ["implement", "the", "feature"]);

        let continuation = Cli::try_parse_from([
            "astra", "work", "continue", "work-1", "--branch", "branch-2", "cancel", "the",
            "obsolete", "path",
        ])
        .expect("Continue Work");
        let Some(Command::Work(WorkSubcommand::Continue(continuation))) = continuation.command
        else {
            panic!("expected typed Continue Work")
        };
        assert_eq!(continuation.branch.as_deref(), Some("branch-2"));
        assert_eq!(continuation.message, ["cancel", "the", "obsolete", "path"]);
        assert!(!continuation.use_goal);
        let literal = Cli::try_parse_from([
            "astra",
            "work",
            "continue",
            "work-1",
            "--",
            "explain",
            "--use-goal",
        ])
        .unwrap();
        let Some(Command::Work(WorkSubcommand::Continue(literal))) = literal.command else {
            panic!("expected typed Continue Work")
        };
        assert_eq!(literal.message, ["explain", "--use-goal"]);
        assert!(!literal.use_goal);
        for extra in [
            &[][..],
            &["--use-goal", "different guidance"],
            &["different guidance", "--use-goal"],
        ] {
            assert!(
                Cli::try_parse_from(
                    ["astra", "work", "continue", "work-1"]
                        .into_iter()
                        .chain(extra.iter().copied())
                )
                .is_err()
            );
        }
    }

    #[test]
    fn unknown_command_help_cannot_become_a_model_message() {
        for help in ["--help", "-h"] {
            let cli = Cli::try_parse_from(["astra", "history", help]).unwrap();
            let error = cli
                .validate_external_message_shorthand()
                .expect_err("command-looking help must fail before session dispatch");
            assert!(error.contains("unknown command `history`"));
        }

        let message = Cli::try_parse_from(["astra", "explain", "history", "please"]).unwrap();
        assert!(message.validate_external_message_shorthand().is_ok());
    }

    #[test]
    fn user_permission_mode_respects_explicit_cli_choices() {
        use super::PermissionMode::{Auto, DangerFullAccess, Deny};
        for (argv, expected) in [
            (vec!["astra"], Some(DangerFullAccess)),
            (vec!["astra", "permissions"], Some(DangerFullAccess)),
            (vec!["astra", "chat"], Some(DangerFullAccess)),
            (vec!["astra", "--print", "hello"], None),
            (
                vec!["astra", "serve", "stdio", "--caller-profile", "test"],
                None,
            ),
            (vec!["astra", "serve"], None),
            (
                vec![
                    "astra",
                    "--yes",
                    "serve",
                    "stdio",
                    "--caller-profile",
                    "test",
                ],
                None,
            ),
            (vec!["astra", "--yes", "hello"], None),
            (vec!["astra", "chat", "--auto-approve"], Some(Auto)),
            (
                vec!["astra", "chat", "--permission-mode", "deny"],
                Some(Deny),
            ),
        ] {
            let cli = Cli::try_parse_from(&argv).unwrap();
            assert_eq!(
                cli.resolve_launch_permission_mode(|| Ok(Some(DangerFullAccess)))
                    .unwrap(),
                expected,
                "{argv:?}"
            );
        }
        let cli = Cli::try_parse_from([
            "astra",
            "--dangerously-bypass-approvals-and-sandbox",
            "serve",
            "stdio",
            "--caller-profile",
            "test",
        ])
        .unwrap();
        assert_eq!(
            cli.resolve_launch_permission_mode(|| Ok(Some(Deny)))
                .unwrap(),
            None
        );
    }

    #[test]
    fn danger_full_access_conflicts_with_explicit_permission_mode() {
        for mode in ["auto", "bypass", "plan", "accept_edits", "prompt", "deny"] {
            let cli = Cli::try_parse_from([
                "astra",
                "--dangerously-bypass-approvals-and-sandbox",
                "chat",
                "--message",
                "test",
                "--permission-mode",
                mode,
            ])
            .expect("the individual options should parse");
            let error = cli
                .validate_launch_options()
                .expect_err("contradictory explicit modes must fail before dispatch");
            assert!(error.contains("--dangerously-bypass-approvals-and-sandbox"));
            assert!(error.contains("remove --permission-mode"));
        }

        let danger_only = Cli::try_parse_from([
            "astra",
            "--dangerously-bypass-approvals-and-sandbox",
            "chat",
            "--message",
            "test",
        ])
        .unwrap();
        assert!(danger_only.validate_launch_options().is_ok());

        let mode_only = Cli::try_parse_from([
            "astra",
            "chat",
            "--message",
            "test",
            "--permission-mode",
            "plan",
        ])
        .unwrap();
        assert!(mode_only.validate_launch_options().is_ok());
    }

    #[test]
    fn personal_byok_model_add_is_a_typed_user_command() {
        let cli = Cli::try_parse_from([
            "astra",
            "model",
            "add",
            "deepseek",
            "--provider",
            "deepseek",
            "--model",
            "deepseek-chat",
            "--api-key-stdin",
            "--default",
        ])
        .expect("personal model add command");
        let Some(Command::Model(ModelCmd::Add(args))) = cli.command else {
            panic!("expected ModelCmd::Add")
        };
        assert_eq!(args.name.as_deref(), Some("deepseek"));
        assert_eq!(args.provider.as_deref(), Some("deepseek"));
        assert_eq!(args.model.as_deref(), Some("deepseek-chat"));
        assert!(args.api_key_stdin);
        assert!(args.default);
        assert_eq!(args.context_window, 128_000);
    }

    #[test]
    fn personal_byok_supports_wizard_and_compatible_flags() {
        assert!(Cli::try_parse_from(["astra", "model", "add"]).is_ok());
        let cli = Cli::try_parse_from([
            "astra",
            "model",
            "add",
            "gateway",
            "--provider",
            "openai-compatible",
            "--base-url",
            "https://gateway.example/v1",
            "--model",
            "custom-model",
            "--api-key-stdin",
        ])
        .unwrap();
        let Some(Command::Model(ModelCmd::Add(args))) = cli.command else {
            panic!("model add")
        };
        assert_eq!(args.base_url.as_deref(), Some("https://gateway.example/v1"));
        assert_eq!(args.provider.as_deref(), Some("openai-compatible"));
        assert!(Cli::try_parse_from(["astra", "model", "add", "--provider", "unknown"]).is_err());
    }

    #[test]
    fn subscription_commands_keep_connection_and_registration_retry_explicit() {
        let cli = Cli::try_parse_from([
            "astra",
            "model",
            "add",
            "coding",
            "--provider",
            "chatgpt",
            "--connection",
            "connection-id",
            "--model",
            "visible-model",
            "--default",
        ])
        .unwrap();
        let Some(Command::Model(ModelCmd::Add(args))) = cli.command else {
            panic!("model add")
        };
        assert_eq!(args.connection_id.as_deref(), Some("connection-id"));
        assert!(!args.api_key_stdin);
        assert!(args.default);
        for command in [
            vec![
                "astra", "model", "connect", "chatgpt", "--label", "personal",
            ],
            vec![
                "astra",
                "model",
                "connect",
                "chatgpt",
                "--retry",
                "attempt-id",
            ],
            vec!["astra", "model", "connections"],
            vec!["astra", "model", "disconnect", "connection-id"],
        ] {
            assert!(Cli::try_parse_from(command).is_ok());
        }
        assert!(
            Cli::try_parse_from([
                "astra",
                "model",
                "connect",
                "chatgpt",
                "--connection",
                "connection-id",
                "--retry",
                "attempt-id"
            ])
            .is_err()
        );
    }
}
