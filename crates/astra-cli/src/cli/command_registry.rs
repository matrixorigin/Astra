//! Unified slash command registry — single source of truth for command metadata.
//!
//! This module consolidates:
//! - Command names and descriptions
//! - Group categorization
//! - Subcommand completions
//! - Argument hints
//!
//! All slash command metadata should be defined here. Other modules (TUI slash
//! menus, main.rs) should query this registry rather than maintaining their
//! own static arrays.

/// Task-oriented groups for the TUI command browser and grouped popup.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CommandGroup {
    Common,
    Sessions,
    Work,
    Inspect,
    Tools,
    Settings,
    /// Local workspace operations. Only native routes appear in the workbench.
    Workspace,
}

impl CommandGroup {
    /// All groups in display order.
    pub const ALL: &'static [CommandGroup] = &[
        CommandGroup::Common,
        CommandGroup::Sessions,
        CommandGroup::Work,
        CommandGroup::Inspect,
        CommandGroup::Tools,
        CommandGroup::Settings,
        CommandGroup::Workspace,
    ];

    /// Display title for this group.
    pub const fn title(&self) -> &'static str {
        match self {
            CommandGroup::Common => "Common",
            CommandGroup::Sessions => "Sessions",
            CommandGroup::Work => "Work",
            CommandGroup::Inspect => "Inspect",
            CommandGroup::Tools => "Tools",
            CommandGroup::Settings => "Settings",
            CommandGroup::Workspace => "Workspace",
        }
    }
}

/// Whether a slash command can be completed inside the workbench.
///
/// A command that is unavailable here is still valid for non-interactive
/// command-line use. It must never cause the workbench to tear itself down and
/// hand control to a different UI.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TuiCommandRoute {
    /// Handled without tearing down the TUI.
    Native,
    /// Has no truthful workbench action yet.
    Unavailable,
}

/// How prominently an action appears in interactive discovery surfaces.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommandDiscoverability {
    /// Featured in command help and ranked first in the slash list.
    Primary,
    /// Available through the complete slash list and typed search, but not
    /// featured in command help or ranked ahead of other actions.
    SearchOnly,
}

/// Metadata for a single slash command.
#[derive(Debug, Clone, Copy)]
pub struct CommandMeta {
    /// The command name, including the leading slash (e.g., "/help").
    pub name: &'static str,
    /// Short description shown in help.
    pub description: &'static str,
    /// Which group this command belongs to.
    pub group: CommandGroup,
    /// Subcommand completions (token, description) for Tab completion.
    pub subcommands: &'static [(&'static str, &'static str)],
    /// Workbench-specific completions. `None` means the command's complete
    /// CLI surface is also available in the TUI; `Some` prevents a native
    /// command from advertising subcommands that would leave the workbench or
    /// merely print an unavailable usage string.
    pub tui_subcommands: Option<&'static [(&'static str, &'static str)]>,
    /// Argument hint shown inline (e.g., "<name>").
    pub arg_hint: Option<&'static str>,
    /// How this command is delivered inside the TUI.
    pub tui_route: TuiCommandRoute,
    /// Whether this command is featured in curated command help and slash
    /// completion ordering.
    pub discoverability: CommandDiscoverability,
    /// Usage examples for the help display (without leading `/`).
    pub usage_examples: &'static [&'static str],
}

impl CommandMeta {
    /// Create a new command with defaults.
    pub const fn new(name: &'static str, description: &'static str, group: CommandGroup) -> Self {
        Self {
            name,
            description,
            group,
            subcommands: &[],
            tui_subcommands: None,
            arg_hint: None,
            tui_route: TuiCommandRoute::Unavailable,
            discoverability: CommandDiscoverability::SearchOnly,
            usage_examples: &[],
        }
    }

    /// Add subcommands for Tab completion.
    pub const fn with_subcommands(
        mut self,
        subcommands: &'static [(&'static str, &'static str)],
    ) -> Self {
        self.subcommands = subcommands;
        self
    }

    /// Select the native actions for this command. The terminal and
    /// non-interactive CLI can offer different actions and descriptions.
    pub const fn with_tui_subcommands(
        mut self,
        subcommands: &'static [(&'static str, &'static str)],
    ) -> Self {
        self.tui_subcommands = Some(subcommands);
        self
    }

    pub const fn visible_tui_subcommands(&self) -> &'static [(&'static str, &'static str)] {
        match self.tui_subcommands {
            Some(subcommands) => subcommands,
            None => self.subcommands,
        }
    }

    /// Arguments still needed after completing a menu row. Match the entire
    /// suffix so a dynamic entry such as "inspect docs:search" is complete.
    /// The first argument uses the usual <required> or [optional] notation.
    pub(crate) fn tui_argument_hint(&self, subcommand: Option<&str>) -> Option<&'static str> {
        match (self.name, subcommand) {
            ("/help", None) => Some("[keys]"),
            ("/plan", None) => Some("[goal]"),
            ("/model", Some("info")) => Some("[name]"),
            ("/skill", Some("search")) => Some("<query>"),
            ("/skill", Some("info")) => Some("<name>"),
            ("/session", Some("analyze" | "export" | "history")) => Some("[session-id]"),
            ("/work", None) => Some("[action]"),
            ("/work", Some("start")) => Some("<goal>"),
            ("/work", Some("continue")) => Some("<work-id> <message>"),
            ("/work", Some(suffix))
                if suffix.split_whitespace().next() == Some("continue")
                    && suffix.split_whitespace().take(3).count() == 2 =>
            {
                Some("<message>")
            }
            ("/work", Some("retry")) => Some("<request-id>"),
            ("/memory", Some("list")) => Some("[--type <type>] [--limit <n>] [--cursor <cursor>]"),
            ("/memory", Some("search")) => Some("<query>"),
            ("/memory", Some("list --type" | "search --type")) => {
                Some("[choose a type with Enter]")
            }
            ("/memory", Some(suffix))
                if suffix.starts_with("search --type ")
                    && suffix.split_whitespace().count() == 3 =>
            {
                Some("<query>")
            }
            ("/inspect", None) => Some("[state | capability | context | harness]"),
            ("/memory", Some("show")) => Some("<id>"),
            ("/memory", Some("forget")) => Some("<id> [--reason <text>]"),
            ("/memory", Some(suffix)) => {
                let mut words = suffix.split_whitespace();
                match (words.next()?, words.next_back()?) {
                    ("list" | "ls", "--type") => Some("<type> [--limit <n>] [--cursor <cursor>]"),
                    ("list" | "ls", "--limit") => Some("<n>"),
                    ("list" | "ls", "--cursor") => Some("<cursor>"),
                    ("forget", "--reason") => Some("<text>"),
                    _ => None,
                }
            }
            ("/diff", Some("show")) => Some("<rev> [path…]"),
            ("/mcp", Some("inspect")) => Some("<server>:<tool>"),
            ("/mcp", Some("read")) => Some("<server>:<uri>"),
            ("/mcp", Some("ping" | "tools")) => Some("[server]"),
            ("/context", Some("dump")) => Some("[path]"),
            ("/allow", Some("trace --export")) => Some("<path>"),
            ("/reflect", None) => Some("[question | diff]"),
            ("/explain", None) => Some("[on | verbose | off | report | --format <format>]"),
            ("/explain", Some("on" | "verbose" | "off")) => Some("[--format html|markdown|text]"),
            ("/explain", Some(suffix)) => match suffix.split_whitespace().next_back()? {
                "--format" | "format" => Some("<html|markdown|text>"),
                _ => None,
            },
            (_, None) => self.arg_hint,
            (_, Some(_)) => None,
        }
    }

    /// Display syntax only. Placeholders never become part of a draft.
    pub fn tui_usage(&self, subcommand: Option<&str>) -> String {
        let mut usage = self.name.to_owned();
        for part in [subcommand, self.tui_argument_hint(subcommand)]
            .into_iter()
            .flatten()
        {
            usage.push(' ');
            usage.push_str(part);
        }
        usage
    }

    /// Selection of an incomplete command should keep the composer open.
    pub fn tui_requires_argument(&self, subcommand: Option<&str>) -> bool {
        self.tui_argument_hint(subcommand)
            .is_some_and(|hint| hint.starts_with('<'))
    }

    /// Add argument hint.
    pub const fn with_arg_hint(mut self, hint: &'static str) -> Self {
        self.arg_hint = Some(hint);
        self
    }

    /// Set how this command is delivered inside the TUI.
    pub const fn with_tui_route(mut self, route: TuiCommandRoute) -> Self {
        self.tui_route = route;
        self
    }

    /// Promote this command into curated command help and the top of the
    /// slash completion list.
    pub const fn primary(mut self) -> Self {
        self.discoverability = CommandDiscoverability::Primary;
        self
    }

    pub const fn is_primary(&self) -> bool {
        matches!(self.discoverability, CommandDiscoverability::Primary)
    }

    /// Whether this action can be discovered and completed inside the TUI.
    pub const fn is_available_in_tui(&self) -> bool {
        matches!(self.tui_route, TuiCommandRoute::Native)
    }

    /// Add usage examples for help display.
    pub const fn with_usage_examples(mut self, examples: &'static [&'static str]) -> Self {
        self.usage_examples = examples;
        self
    }
}

// ── Subcommand completion arrays ────────────────────────────────────────────

const MODEL_SUBCOMMANDS: &[(&str, &str)] = &[
    ("add", "Add a personal API key or ChatGPT model"),
    ("manage", "Manage personal models and connections"),
    ("info", "Inspect model limits and capabilities"),
    ("list", "Open the picker to choose a model"),
    ("clear", "Clear the active model selection"),
];

// The picker is the default `/model` action, so its `list` alias is accepted
// but does not need a second completion row.
const TUI_MODEL_SUBCOMMANDS: &[(&str, &str)] = &[
    ("add", "Connect a model account"),
    ("manage", "Manage connections"),
    ("info", "Pricing and token limits"),
    ("clear", "Use the default model"),
];

const STATS_SUBCOMMANDS: &[(&str, &str)] = &[
    ("cost", "Review estimated API cost per session"),
    ("health", "Find tools with recurring failures"),
    ("history", "Compare usage across recent sessions"),
    ("learn", "Review patterns and changes across sessions"),
    ("tools", "Compare tool calls, latency, and success rates"),
];

const TUI_STATS_SUBCOMMANDS: &[(&str, &str)] = &[
    ("overview", "Turns, tokens and cost"),
    ("history", "Last ten sessions"),
    ("tools", "Calls, time and errors"),
    ("cost", "Cost at current rates"),
    ("health", "Recent errors"),
    ("learn", "Feedback and corrections"),
];

const EXPLAIN_SUBCOMMANDS: &[(&str, &str)] = &[
    ("on", "Show a report when each turn settles"),
    (
        "verbose",
        "Include context budgets, dependencies, and coverage",
    ),
    ("off", "Hide reports for subsequent turns"),
    ("--format html", "Write a standalone HTML report"),
    ("--format markdown", "Write the report as Markdown"),
    ("--format text", "Write the report as plain text"),
];

const TUI_EXPLAIN_SUBCOMMANDS: &[(&str, &str)] = &[
    ("report", "Open the last completed report"),
    ("on", "Show a report after each turn"),
    ("verbose", "Include evidence and coverage details"),
    ("off", "Stop reports for future turns"),
    ("--format html", "Use HTML for future reports"),
    ("--format markdown", "Use Markdown for future reports"),
    ("--format text", "Use plain text for future reports"),
];

const REVIEW_SUBCOMMANDS: &[(&str, &str)] = &[
    ("latest", "Review HEAD (default)"),
    ("working", "Review working tree vs HEAD"),
];

const SKILL_SUBCOMMANDS: &[(&str, &str)] = &[
    ("browse", "Browse marketplace"),
    ("create", "Generate skill from session"),
    ("dev", "Skill dev mode"),
    ("feedback", "Record user feedback (+/-)"),
    ("health", "Skill catalog health"),
    ("info", "Skill details"),
    ("installed", "List installed marketplace skills"),
    ("install", "Install from marketplace"),
    ("list", "List skills"),
    ("new", "Create skill"),
    ("publish", "Publish to marketplace"),
    ("rollback", "Rollback installed skill version"),
    ("search", "Keyword search catalog"),
    ("stats", "Learning summary"),
    ("surfacing", "Agent catalog surfacing (dynamic/min/cap)"),
    ("system", "System skill helpers"),
    ("test", "Run skill test"),
    ("trending", "Show trending marketplace skills"),
    ("uninstall", "Remove local skill"),
    ("upgrade", "Upgrade installed skill version"),
];

const MCP_SUBCOMMANDS: &[(&str, &str)] = &[
    ("help", "Show MCP commands with examples"),
    ("list", "Overview: servers, tools, prompts, resources"),
    ("servers", "Server details and tool counts"),
    ("status", "Alias for /mcp list"),
    ("tools", "All callable tools (or: tools <server>)"),
    ("inspect", "Tool schema: /mcp inspect <server>:<tool>"),
    ("prompts", "List prompt templates from MCP servers"),
    ("resources", "List readable MCP resources"),
    ("read", "Read a resource: /mcp read <server>:<uri>"),
    ("ping", "Ping: /mcp ping [server]"),
    ("history", "Recent MCP tool-call history"),
];

// `/mcp` and `/mcp help` both show command guidance; `/mcp status` is an
// alias for `/mcp list`. Keep one discoverable entry for each distinct action.
const TUI_MCP_SUBCOMMANDS: &[(&str, &str)] = &[
    ("list", "Connected servers"),
    ("servers", "Status and tool counts"),
    ("tools", "Browse server tools"),
    ("inspect", "Tool inputs and schema"),
    ("prompts", "Prompt templates"),
    ("resources", "Resources and URIs"),
    ("read", "Open a resource URI"),
    ("ping", "Test connectivity"),
    ("history", "Recent tool calls"),
];

const MEMORY_SUBCOMMANDS: &[(&str, &str)] = &[
    // ── Browse ──
    ("list", "List memories grouped by type"),
    ("ls", "Alias for list"),
    ("search", "Search memories by content (needs query)"),
    ("show", "Inspect one memory in detail (needs id)"),
    ("inspect", "Alias for show (needs id)"),
    ("stats", "Count memories by type"),
    (
        "dismiss",
        "Lower retrieval score for matching memories (needs query)",
    ),
    ("help", "Show the full /memory help surface"),
    // ── Manage ──
    ("forget", "Delete a memory (needs id)"),
    ("snapshot", "Create a memory checkpoint"),
    ("rollback", "Restore to a memory checkpoint (needs name)"),
    ("snapshots", "List all memory checkpoints"),
    // ── Branches ──
    ("branch", "Create an experiment memory branch (needs name)"),
    ("checkout", "Switch to a memory branch (needs name)"),
    ("merge", "Merge a branch back into main (needs name)"),
    ("diff", "Preview branch or snapshot changes (needs name)"),
    ("branches", "List all memory branches"),
    // ── Analysis ──
    ("reflect", "Analyze memory patterns"),
    ("health", "Memory hygiene status"),
];

// List options are separate completions so a filter or cursor can be
// entered without knowing the underlying CLI spelling.
const TUI_MEMORY_SUBCOMMANDS: &[(&str, &str)] = &[
    ("list", "Browse saved memories"),
    ("context", "See saved excerpts in the last prompt"),
    ("list --type", "Choose a type with Enter"),
    ("list --limit", "Page size (1–500)"),
    ("list --cursor", "Continue from a cursor"),
    ("search", "Find by topic or phrase"),
    ("search --type", "Choose a type, then enter a topic"),
    ("show", "Read a memory by ID"),
    (
        "organize",
        "Compare recent decisions with saved notes and save changes",
    ),
    ("forget", "Delete a memory by ID"),
    ("health", "Counts and health"),
];

// `/session list` is a native alias for the resume picker. Keep it accepted
// without advertising a duplicate picker action in workbench completion.
const SESSION_SUBCOMMANDS: &[(&str, &str)] = &[
    ("analyze", "Counter-only diagnostics for a session"),
    ("export", "Write a markdown transcript to disk"),
    ("history", "Scroll a session's conversation history"),
    ("list", "Pick a session to resume"),
];

// Surface only actions that add a distinct workbench flow.
const TUI_SESSION_SUBCOMMANDS: &[(&str, &str)] = &[
    ("analyze", "Turns, tools and tokens"),
    ("export", "Export Markdown"),
    ("history", "Read a transcript"),
    ("save", "Continue on a new device"),
    ("status", "Can you send a message?"),
    ("status details", "Model and tool details"),
];

const DIFF_SUBCOMMANDS: &[(&str, &str)] = &[
    ("help", "Diff usage"),
    ("patch", "Unstaged diff alias"),
    ("show", "git show <rev> (needs rev)"),
    ("staged", "Staged vs HEAD"),
    ("stat", "Diff stat vs HEAD"),
    ("unstaged", "Unstaged only"),
];

const TUI_DIFF_SUBCOMMANDS: &[(&str, &str)] = &[
    ("staged", "Staged changes vs HEAD"),
    ("unstaged", "Unstaged changes"),
    ("stat", "Files and line counts"),
    ("show", "Patch for a Git revision"),
];

// TURN_SUBCOMMANDS removed — /turn merged into /timeline

// EXPERIMENT_SUBCOMMANDS removed — /experiment is dead code

const ALLOW_SUBCOMMANDS: &[(&str, &str)] = &[
    (
        "auto",
        "Auto-approve normal tool risk; some git/sensitive gates may still stop",
    ),
    (
        "bypass",
        "Skip approval prompts; catastrophic and policy hard-denies still apply",
    ),
    (
        "read_only",
        "Read-only tool capability; use /plan to enter the planning workflow",
    ),
    (
        "accept_edits",
        "Auto-approve workspace-local file edits while still prompting for shell and external writes",
    ),
    ("deny", "Deny all tool use"),
    ("prompt", "Prompt before tool use"),
    ("rules", "Show current permission rules"),
    ("trust", "Trust this workspace"),
    ("untrust", "Mark this workspace untrusted"),
    ("trace", "Show recent permission audit events"),
];

const TUI_ALLOW_SUBCOMMANDS: &[(&str, &str)] = &[
    ("prompt", "Ask before writing or running commands"),
    (
        "accept_edits",
        "Allow workspace edits, ask for shell or external writes",
    ),
    ("read_only", "Limit tools to read-only access"),
    ("auto", "Approve normal tool risk, keep sensitive checks"),
    ("bypass", "Skip prompts, keep mandatory policy checks"),
    ("deny", "Block all tool calls"),
    ("rules", "Review the active permission rules"),
    ("trust", "Enable saved rules for this workspace"),
    ("untrust", "Turn off trust for this workspace"),
    ("trace", "Read recent permission decisions"),
    ("trace --export", "Save redacted decisions as JSON Lines"),
];

const INSTRUCTIONS_SUBCOMMANDS: &[(&str, &str)] = &[
    ("off", "Disable instructions for this session"),
    ("reload", "Reload workspace and user instructions"),
    ("show", "Read the active project instructions"),
];

const CONFIG_SUBCOMMANDS: &[(&str, &str)] = &[("edit", "Open the runtime configuration editor")];

const HELP_SUBCOMMANDS: &[(&str, &str)] = &[("keys", "Find keyboard shortcuts")];

// The bare command opens the agent workbench; `list` is only an alias.
const TUI_AGENT_SUBCOMMANDS: &[(&str, &str)] = &[];
// `/work` opens the owner's Work hub. Keep the inline descriptions phrased as
// user outcomes: this menu is the first place most people learn what Work is.
// `status` stays focused on the current conversation's task board; discovery
// and execution are separate actions.
const TUI_WORK_SUBCOMMANDS: &[(&str, &str)] = &[
    ("start", "Track a new goal"),
    ("list", "Browse saved Work"),
    ("status", "Plan and task progress"),
    ("continue", "Message saved Work"),
    ("execution", "View execution targets"),
    ("retry", "Retry a request by ID"),
];
// The bare command opens the editor; `edit` is only an alias.
const TUI_CONFIG_SUBCOMMANDS: &[(&str, &str)] = &[];
const WORK_SUBCOMMANDS: &[(&str, &str)] = &[
    ("list", "Browse your durable Work"),
    ("start", "Track this conversation as durable Work"),
    ("status", "Open the canonical Work task board"),
];

// `/skill` opens the inline `$` browser. These actions use the same catalog.
const TUI_SKILL_SUBCOMMANDS: &[(&str, &str)] = &[
    ("list", "Browse and insert skills"),
    ("search", "Find by name or topic"),
    ("info", "Source and arguments"),
    ("refresh", "Reload skill sources"),
];

// ── The unified command registry ────────────────────────────────────────────

/// All registered slash commands.
pub static COMMANDS: &[CommandMeta] = &[
    // ── Common and session commands ───────────────────────────────────────
    CommandMeta::new(
        "/help",
        "Browse commands and keyboard shortcuts",
        CommandGroup::Common,
    )
    .with_subcommands(HELP_SUBCOMMANDS)
    .with_usage_examples(&["help keys"])
    .with_tui_route(TuiCommandRoute::Native)
    .primary(),
    CommandMeta::new(
        "/model",
        "Choose a model and thinking depth",
        CommandGroup::Common,
    )
    .with_subcommands(MODEL_SUBCOMMANDS)
    .with_tui_subcommands(TUI_MODEL_SUBCOMMANDS)
    .with_arg_hint("[add | manage | info | clear | <name>]")
    .with_usage_examples(&["model info", "model add", "model clear"])
    .with_tui_route(TuiCommandRoute::Native)
    .primary(),
    CommandMeta::new(
        "/clear",
        "Start a new session in this workspace",
        CommandGroup::Sessions,
    )
    .with_usage_examples(&["clear"])
    .with_tui_route(TuiCommandRoute::Native)
    .primary(),
    CommandMeta::new(
        "/history",
        "Search the current conversation",
        CommandGroup::Sessions,
    )
    .with_usage_examples(&["history"])
    .with_tui_route(TuiCommandRoute::Native)
    .primary(),
    CommandMeta::new(
        "/compact",
        "Compact this session's context",
        CommandGroup::Sessions,
    )
    .with_usage_examples(&["compact"])
    .with_tui_route(TuiCommandRoute::Native)
    .primary(),
    CommandMeta::new(
        "/copy",
        "Copy the last assistant reply",
        CommandGroup::Common,
    )
    .with_usage_examples(&["copy"])
    .with_tui_route(TuiCommandRoute::Native),
    CommandMeta::new(
        "/resume",
        "Find and resume a previous session",
        CommandGroup::Sessions,
    )
    .with_arg_hint("[session_id]")
    .with_usage_examples(&["resume", "resume <session-id>"])
    .with_tui_route(TuiCommandRoute::Native)
    .primary(),
    CommandMeta::new(
        "/rename",
        "Rename this session and terminal title",
        CommandGroup::Sessions,
    )
    .with_arg_hint("<name>")
    .with_usage_examples(&["rename Release checklist"])
    .with_tui_route(TuiCommandRoute::Native),
    CommandMeta::new(
        "/timeline",
        "Review turn outcomes and durations",
        CommandGroup::Sessions,
    )
    .with_usage_examples(&["timeline"])
    .with_tui_route(TuiCommandRoute::Native),
    CommandMeta::new(
        "/worktrees",
        "See Git worktrees and session counts",
        CommandGroup::Work,
    )
    .with_usage_examples(&["worktrees"])
    .with_tui_route(TuiCommandRoute::Native),
    CommandMeta::new("/exit", "Close Astra", CommandGroup::Common)
        .with_usage_examples(&["exit"])
        .with_tui_route(TuiCommandRoute::Native),
    CommandMeta::new("/stop", "Stop the current run", CommandGroup::Work)
        .with_usage_examples(&["stop"])
        .with_tui_route(TuiCommandRoute::Native)
        .primary(),
    // ── Workspace-only CLI commands ────────────────────────────────────────
    CommandMeta::new(
        "/grep",
        "Workspace ripgrep: <pattern> | files <glob> | review <pattern>",
        CommandGroup::Workspace,
    )
    .with_arg_hint("<pattern>")
    .with_tui_route(TuiCommandRoute::Unavailable),
    CommandMeta::new(
        "/diff",
        "Review local Git changes or a commit patch",
        CommandGroup::Workspace,
    )
    .with_subcommands(DIFF_SUBCOMMANDS)
    .with_tui_subcommands(TUI_DIFF_SUBCOMMANDS)
    .with_arg_hint("[staged|unstaged|stat|show <rev>]")
    .with_usage_examples(&["diff", "diff staged", "diff stat", "diff show <rev>"])
    .with_tui_route(TuiCommandRoute::Native),
    CommandMeta::new(
        "/review",
        "LLM review of git changes: /review [latest|<rev>|working]",
        CommandGroup::Workspace,
    )
    .with_subcommands(REVIEW_SUBCOMMANDS)
    .with_arg_hint("[latest|<rev>|working]")
    .with_tui_route(TuiCommandRoute::Unavailable),
    // ── Sessions and work ─────────────────────────────────────────────────
    CommandMeta::new(
        "/session",
        "View session details, export or save progress",
        CommandGroup::Sessions,
    )
    .with_subcommands(SESSION_SUBCOMMANDS)
    .with_tui_subcommands(TUI_SESSION_SUBCOMMANDS)
    .with_arg_hint("[action]")
    .with_usage_examples(&["session status", "session export", "session save"])
    .with_tui_route(TuiCommandRoute::Native),
    CommandMeta::new(
        "/plan",
        "Ask for a read-only plan before making changes",
        CommandGroup::Work,
    )
    .with_usage_examples(&["plan Investigate the failing tests"])
    .with_tui_route(TuiCommandRoute::Native)
    .primary(),
    CommandMeta::new(
        "/report",
        "Show the latest delivery report",
        CommandGroup::Work,
    )
    .with_tui_route(TuiCommandRoute::Unavailable),
    // ── Tools and durable work ────────────────────────────────────────────
    CommandMeta::new(
        "/memory",
        "Find, organize or delete saved memories",
        CommandGroup::Tools,
    )
    .with_subcommands(MEMORY_SUBCOMMANDS)
    .with_tui_subcommands(TUI_MEMORY_SUBCOMMANDS)
    .with_arg_hint("[action]")
    .with_usage_examples(&[
        "memory search --type profile test setup",
        "memory list --type working --limit 10",
        "memory show mem_123",
        "memory forget mem_123 --reason 'Outdated'",
    ])
    .with_tui_route(TuiCommandRoute::Native),
    CommandMeta::new("/work", "Browse or continue saved Work", CommandGroup::Work)
        .with_subcommands(WORK_SUBCOMMANDS)
        .with_tui_subcommands(TUI_WORK_SUBCOMMANDS)
        .with_arg_hint("[start <goal> | list | status | continue <work-id> <message>]")
        .with_usage_examples(&[
            "work start Fix the flaky API test",
            "work status",
            "work continue work-123 Run the tests",
            "work retry tui-work-turn-123",
        ])
        .with_tui_route(TuiCommandRoute::Native)
        .primary(),
    CommandMeta::new(
        "/tasks",
        "Manage background tasks and local agents",
        CommandGroup::Work,
    )
    .with_usage_examples(&["tasks"])
    .with_tui_route(TuiCommandRoute::Native),
    CommandMeta::new(
        "/messages",
        "Review pending and unsent messages without sending input",
        CommandGroup::Work,
    )
    .with_usage_examples(&["messages"])
    .with_tui_route(TuiCommandRoute::Native),
    // ── Inspect and settings ───────────────────────────────────────────────
    CommandMeta::new(
        "/explain",
        "Enable turn reports or review the last report",
        CommandGroup::Inspect,
    )
    .with_subcommands(EXPLAIN_SUBCOMMANDS)
    .with_tui_subcommands(TUI_EXPLAIN_SUBCOMMANDS)
    .with_arg_hint("[on|verbose|off] [--format html|markdown|text]")
    .with_usage_examples(&[
        "explain report",
        "explain verbose --format markdown",
        "explain off",
    ])
    .with_tui_route(TuiCommandRoute::Native),
    CommandMeta::new(
        "/reflect",
        "Ask about the evidence from this session",
        CommandGroup::Inspect,
    )
    .with_arg_hint("[topic | diff]")
    .with_tui_subcommands(&[("diff", "Compare tool health since the last sync")])
    .with_usage_examples(&["reflect Why did the tests fail?", "reflect diff"])
    .with_tui_route(TuiCommandRoute::Native),
    CommandMeta::new(
        "/debug",
        "Developer-oriented session debugger: messages, tools, injections",
        CommandGroup::Inspect,
    )
    .with_tui_route(TuiCommandRoute::Unavailable),
    CommandMeta::new(
        "/inspect",
        "Check runtime state and diagnostic evidence",
        CommandGroup::Inspect,
    )
    .with_tui_subcommands(&[
        (
            "state",
            "Check the model, permissions and session persistence",
        ),
        ("capability", "See provider connections and deferred tools"),
        ("context", "Review usage and context assembly evidence"),
        ("harness", "Check the latest runtime snapshot"),
    ])
    .with_usage_examples(&["inspect", "inspect context", "inspect capability"])
    .with_tui_route(TuiCommandRoute::Native),
    CommandMeta::new(
        "/stats",
        "Review session usage, costs and tool health",
        CommandGroup::Inspect,
    )
    .with_subcommands(STATS_SUBCOMMANDS)
    .with_tui_subcommands(TUI_STATS_SUBCOMMANDS)
    .with_arg_hint("[subcommand]")
    .with_usage_examples(&["stats overview", "stats tools", "stats cost"])
    .with_tui_route(TuiCommandRoute::Native),
    CommandMeta::new(
        "/lsp",
        "LSP backend status: /lsp [status]",
        CommandGroup::Inspect,
    )
    .with_arg_hint("[status]")
    .with_tui_route(TuiCommandRoute::Unavailable),
    CommandMeta::new(
        "/telemetry",
        "Deep observability traces: turns, drift, decisions, profile, context",
        CommandGroup::Inspect,
    )
    .with_tui_route(TuiCommandRoute::Unavailable),
    CommandMeta::new(
        "/config",
        "Edit user or project settings",
        CommandGroup::Settings,
    )
    .with_subcommands(CONFIG_SUBCOMMANDS)
    .with_tui_subcommands(TUI_CONFIG_SUBCOMMANDS)
    .with_usage_examples(&["config"])
    .with_tui_route(TuiCommandRoute::Native),
    CommandMeta::new(
        "/context",
        "Review context usage or save a snapshot",
        CommandGroup::Inspect,
    )
    .with_subcommands(&[("dump", "Save a JSON snapshot to disk")])
    .with_arg_hint("[dump [path]]")
    .with_usage_examples(&["context dump context.json"])
    .with_tui_route(TuiCommandRoute::Native)
    .primary(),
    CommandMeta::new(
        "/rewind",
        "Rewind conversation to an earlier turn",
        CommandGroup::Sessions,
    )
    .with_arg_hint("<turn>")
    .with_tui_route(TuiCommandRoute::Unavailable),
    CommandMeta::new(
        "/info",
        "Check the model, permissions and workspace",
        CommandGroup::Inspect,
    )
    .with_usage_examples(&["info"])
    .with_tui_route(TuiCommandRoute::Native),
    // ── Tool discovery ─────────────────────────────────────────────────────
    CommandMeta::new(
        "/skill",
        "Find, inspect or activate a skill",
        CommandGroup::Tools,
    )
    .with_subcommands(SKILL_SUBCOMMANDS)
    .with_tui_subcommands(TUI_SKILL_SUBCOMMANDS)
    .with_usage_examples(&[
        "skill",
        "skill search review",
        "skill info <name>",
        "skill refresh",
    ])
    .with_tui_route(TuiCommandRoute::Native),
    CommandMeta::new(
        "/mcp",
        "Explore connected servers, tools and resources",
        CommandGroup::Tools,
    )
    .with_subcommands(MCP_SUBCOMMANDS)
    .with_tui_subcommands(TUI_MCP_SUBCOMMANDS)
    .with_arg_hint("[subcommand]")
    .with_usage_examples(&[
        "mcp list",
        "mcp tools docs",
        "mcp inspect docs:search",
        "mcp read docs:file:///README.md",
        "mcp ping docs",
    ])
    .with_tui_route(TuiCommandRoute::Native),
    CommandMeta::new(
        "/agent",
        "Open the main run and delegated agents",
        CommandGroup::Work,
    )
    .with_tui_subcommands(TUI_AGENT_SUBCOMMANDS)
    .with_usage_examples(&["agent"])
    .with_tui_route(TuiCommandRoute::Native)
    .primary(),
    CommandMeta::new("/login", "Sign in to your account", CommandGroup::Settings)
        .with_usage_examples(&["login"])
        .with_tui_route(TuiCommandRoute::Native),
    CommandMeta::new(
        "/register",
        "Create an Astra account",
        CommandGroup::Settings,
    )
    .with_usage_examples(&["register"])
    .with_tui_route(TuiCommandRoute::Native),
    CommandMeta::new("/logout", "Logout from the API", CommandGroup::Settings)
        .with_tui_route(TuiCommandRoute::Unavailable),
    CommandMeta::new(
        "/memory-setup",
        "Guided Memoria configuration",
        CommandGroup::Settings,
    )
    .with_tui_route(TuiCommandRoute::Unavailable),
    // ── Settings and policy ────────────────────────────────────────────────
    CommandMeta::new(
        "/allow",
        "Choose tool permissions and workspace trust",
        CommandGroup::Settings,
    )
    .with_subcommands(ALLOW_SUBCOMMANDS)
    .with_tui_subcommands(TUI_ALLOW_SUBCOMMANDS)
    .with_arg_hint("[subcommand]")
    .with_usage_examples(&[
        "allow rules",
        "allow read_only",
        "allow trace --export decisions.jsonl",
    ])
    .with_tui_route(TuiCommandRoute::Native),
    CommandMeta::new(
        "/instructions",
        "Read, reload or disable project instructions",
        CommandGroup::Settings,
    )
    .with_subcommands(INSTRUCTIONS_SUBCOMMANDS)
    .with_arg_hint("[action]")
    .with_usage_examples(&[
        "instructions show",
        "instructions reload",
        "instructions off",
    ])
    .with_tui_route(TuiCommandRoute::Native),
    CommandMeta::new(
        "/diagnostics",
        "Binary, API, auth, environment checks",
        CommandGroup::Settings,
    )
    .with_arg_hint("— run all checks")
    .with_tui_route(TuiCommandRoute::Unavailable),
    // Note: /lsp is in Inspect, not duplicated here
    CommandMeta::new(
        "/bug",
        "Generate bug report: /bug [copy|save]",
        CommandGroup::Settings,
    )
    .with_arg_hint("[copy|save]")
    .with_tui_route(TuiCommandRoute::Unavailable),
];

// ── Query functions ─────────────────────────────────────────────────────────

/// Resolve a command input to an exact command name.
/// Returns Ok(name) if exact match or unique prefix match.
/// Returns Err(candidates) if ambiguous or no match.
pub fn resolve_command(input: &str) -> Result<&'static str, Vec<&'static str>> {
    // Exact match
    if let Some(meta) = COMMANDS.iter().find(|m| m.name == input) {
        return Ok(meta.name);
    }
    // Prefix match
    let mut matches: Vec<&'static str> = COMMANDS
        .iter()
        .map(|m| m.name)
        .filter(|name| name.starts_with(input))
        .collect();
    matches.sort_unstable();
    matches.dedup();
    if matches.len() == 1 {
        Ok(matches[0])
    } else {
        Err(matches)
    }
}

/// Resolve a command input to its full metadata, including TUI handler info.
/// Returns `None` when the command can't be resolved.
pub fn resolve_command_meta(input: &str) -> Option<&'static CommandMeta> {
    let name = resolve_command(input).ok()?;
    COMMANDS.iter().find(|m| m.name == name)
}

/// Registered commands that have a complete native workbench interaction.
///
/// This is deliberately separate from `COMMANDS`: the registry also serves
/// non-interactive CLI entry points, while the TUI must not advertise actions
/// that would require a terminal handoff.
pub fn tui_commands() -> impl Iterator<Item = &'static CommandMeta> {
    COMMANDS
        .iter()
        .filter(|command| command.is_available_in_tui())
}

/// Get subcommand completions for a parent command.
pub fn subcommand_completions(parent: &str) -> Option<&'static [(&'static str, &'static str)]> {
    COMMANDS
        .iter()
        .find(|m| m.name == parent && !m.subcommands.is_empty())
        .map(|m| m.subcommands)
}

/// Get commands belonging to a specific group.
pub fn commands_by_group(group: CommandGroup) -> impl Iterator<Item = &'static CommandMeta> {
    tui_commands().filter(move |command| command.group == group)
}

/// Get argument hint for a command (e.g., "/model" → "<name>").
pub fn get_arg_hint(command: &str) -> Option<&'static str> {
    COMMANDS
        .iter()
        .find(|m| m.name == command)
        .and_then(|m| m.arg_hint)
}

// ── Tests ───────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::{
        COMMANDS, CommandGroup, TuiCommandRoute, get_arg_hint, resolve_command,
        resolve_command_meta, subcommand_completions, tui_commands,
    };

    #[test]
    fn all_commands_start_with_slash() {
        for meta in COMMANDS {
            assert!(
                meta.name.starts_with('/'),
                "command '{}' should start with /",
                meta.name
            );
        }
    }

    #[test]
    fn all_commands_have_descriptions() {
        for meta in COMMANDS {
            assert!(
                !meta.description.is_empty(),
                "command '{}' has empty description",
                meta.name
            );
        }
    }

    #[test]
    fn native_menu_rows_have_unique_paths_and_complete_usage() {
        let mut paths = std::collections::BTreeSet::new();
        let mut required = Vec::new();
        for command in tui_commands() {
            assert!(!command.usage_examples.is_empty(), "{}", command.name);
            for example in command.usage_examples {
                assert_eq!(
                    example.split_whitespace().next(),
                    command.name.strip_prefix('/'),
                    "{example}"
                );
            }
            for (subcommand, description) in std::iter::once((None, command.description)).chain(
                command
                    .visible_tui_subcommands()
                    .iter()
                    .map(|&(token, description)| {
                        assert_eq!(token.trim(), token);
                        assert!(!token.is_empty() && !token.contains(['<', '[']), "{token}");
                        (Some(token), description)
                    }),
            ) {
                let path = match subcommand {
                    Some(token) => format!("{} {token}", command.name),
                    None => command.name.to_owned(),
                };
                assert!(!description.trim().is_empty(), "{path}");
                let usage = command.tui_usage(subcommand);
                assert!(
                    usage == path || usage.starts_with(&format!("{path} ")),
                    "{usage}"
                );
                assert!(paths.insert(path), "duplicate completion {usage}");
                if command.tui_requires_argument(subcommand) {
                    required.push(usage);
                }
            }
        }
        required.sort();
        assert_eq!(
            required,
            [
                "/allow trace --export <path>",
                "/diff show <rev> [path…]",
                "/mcp inspect <server>:<tool>",
                "/mcp read <server>:<uri>",
                "/memory forget <id> [--reason <text>]",
                "/memory list --cursor <cursor>",
                "/memory list --limit <n>",
                "/memory search <query>",
                "/memory show <id>",
                "/rename <name>",
                "/skill info <name>",
                "/skill search <query>",
                "/work continue <work-id> <message>",
                "/work retry <request-id>",
                "/work start <goal>",
            ]
        );
    }

    #[test]
    fn native_optional_and_dynamic_arguments_do_not_block_default_actions() {
        for (command, subcommand, usage) in [
            ("/plan", None, "/plan [goal]"),
            ("/model", Some("info"), "/model info [name]"),
            ("/session", Some("export"), "/session export [session-id]"),
            (
                "/session",
                Some("status details"),
                "/session status details",
            ),
            ("/context", Some("dump"), "/context dump [path]"),
            ("/mcp", Some("tools"), "/mcp tools [server]"),
            (
                "/mcp",
                Some("inspect docs:search"),
                "/mcp inspect docs:search",
            ),
            ("/explain", Some("--format text"), "/explain --format text"),
        ] {
            let meta = resolve_command_meta(command).unwrap();
            assert_eq!(meta.tui_usage(subcommand), usage);
            assert!(!meta.tui_requires_argument(subcommand), "{usage}");
        }
    }

    #[test]
    fn work_continuation_remains_editable_until_it_has_a_message() {
        let work = resolve_command_meta("/work").unwrap();
        assert!(work.tui_requires_argument(Some("continue work-123")));
        assert_eq!(
            work.tui_usage(Some("continue work-123")),
            "/work continue work-123 <message>"
        );
        assert!(!work.tui_requires_argument(Some("continue work-123 继续检查")));
    }

    #[test]
    fn no_duplicate_command_names() {
        let mut names: Vec<_> = COMMANDS.iter().map(|m| m.name).collect();
        names.sort();
        let original_len = names.len();
        names.dedup();
        assert_eq!(
            names.len(),
            original_len,
            "duplicate command names detected"
        );
    }

    #[test]
    fn duplicate_and_obsolete_entry_points_are_removed() {
        for command in [
            "/quit",
            "/whoami",
            "/health",
            "/cache",
            "/sync",
            "/profile",
            "/panels",
            "/turn",
            "/verbose",
            "/experiment",
        ] {
            assert!(
                resolve_command_meta(command).is_none(),
                "removed command {command} must not remain in the action surface"
            );
        }
    }

    #[test]
    fn removed_tuning_command_is_not_registered() {
        assert!(
            COMMANDS.iter().all(|m| m.name != "/tuning"),
            "/tuning must not remain as a removed alias or deprecated command"
        );
        assert!(resolve_command_meta("/tuning").is_none());
        assert!(resolve_command("/tuning").is_err());
    }

    #[test]
    fn every_group_has_commands() {
        for group in CommandGroup::ALL {
            let count = COMMANDS.iter().filter(|m| m.group == *group).count();
            assert!(count > 0, "group {:?} has no commands", group);
        }
    }

    #[test]
    fn resolve_exact_match() {
        let result = resolve_command("/help");
        assert!(result.is_ok());
        assert_eq!(result.unwrap(), "/help");
    }

    #[test]
    fn resolve_prefix_unique() {
        let result = resolve_command("/hel");
        assert!(result.is_ok(), "got: {result:?}");
        assert_eq!(result.unwrap(), "/help");
    }

    #[test]
    fn resolve_prefix_ambiguous() {
        // Several current commands (including /session and /stats) start with /s
        let result = resolve_command("/s");
        assert!(result.is_err());
        let candidates = result.unwrap_err();
        assert!(candidates.len() > 1);
    }

    #[test]
    fn subcommand_completions_work() {
        let subs = subcommand_completions("/skill");
        assert!(subs.is_some());
        let subs = subs.unwrap();
        assert!(subs.iter().any(|(tok, _)| *tok == "browse"));
        assert!(subs.iter().any(|(tok, _)| *tok == "installed"));
        assert!(subs.iter().any(|(tok, _)| *tok == "list"));
        assert!(subs.iter().any(|(tok, _)| *tok == "info"));
        assert!(subs.iter().any(|(tok, _)| *tok == "publish"));
        assert!(subs.iter().any(|(tok, _)| *tok == "rollback"));
        assert!(subs.iter().any(|(tok, _)| *tok == "trending"));
        assert!(subs.iter().any(|(tok, _)| *tok == "uninstall"));
        assert!(subs.iter().any(|(tok, _)| *tok == "upgrade"));
    }

    #[test]
    fn workbench_subcommands_only_advertise_native_actions() {
        let agent = resolve_command_meta("/agent").expect("agent command registered");
        assert!(agent.visible_tui_subcommands().is_empty());

        let inspect = resolve_command_meta("/inspect").expect("inspect command registered");
        assert_eq!(
            inspect
                .visible_tui_subcommands()
                .iter()
                .map(|(key, _)| *key)
                .collect::<Vec<_>>(),
            ["state", "capability", "context", "harness"],
        );
        assert_eq!(inspect.arg_hint, None);

        let plan = resolve_command_meta("/plan").expect("plan command registered");
        assert_eq!(plan.arg_hint, None);

        let session = resolve_command_meta("/session").expect("session command registered");
        assert_eq!(
            session
                .visible_tui_subcommands()
                .iter()
                .map(|(name, _)| *name)
                .collect::<Vec<_>>(),
            vec![
                "analyze",
                "export",
                "history",
                "save",
                "status",
                "status details"
            ]
        );
        assert_eq!(session.arg_hint, Some("[action]"));

        let model = resolve_command_meta("/model").expect("model command registered");
        assert_eq!(
            model
                .visible_tui_subcommands()
                .iter()
                .map(|(name, _)| *name)
                .collect::<Vec<_>>(),
            vec!["add", "manage", "info", "clear"]
        );

        let work = resolve_command_meta("/work").expect("work command registered");
        assert_eq!(
            work.visible_tui_subcommands()
                .iter()
                .map(|(name, _)| *name)
                .collect::<Vec<_>>(),
            ["start", "list", "status", "continue", "execution", "retry",],
        );

        let tasks = resolve_command_meta("/tasks").expect("tasks command registered");
        assert_eq!(tasks.tui_route, TuiCommandRoute::Native);
        assert!(tasks.visible_tui_subcommands().is_empty());
        assert_eq!(tasks.arg_hint, None);

        let config = resolve_command_meta("/config").expect("config command registered");
        assert!(config.visible_tui_subcommands().is_empty());
    }

    #[test]
    fn allow_command_lists_accept_edits_mode() {
        let allow = COMMANDS
            .iter()
            .find(|meta| meta.name == "/allow")
            .expect("/allow command");
        assert_eq!(allow.arg_hint, Some("[subcommand]"));

        let subs = subcommand_completions("/allow").expect("/allow subcommands");
        assert!(subs.iter().any(|(tok, _)| *tok == "bypass"));
        assert!(subs.iter().any(|(tok, _)| *tok == "accept_edits"));
        assert!(!subs.iter().any(|(tok, _)| *tok == "accept-edits"));
        assert!(!subs.iter().any(|(tok, _)| *tok == "default"));
        assert!(!subs.iter().any(|(tok, _)| *tok == "ask"));
        assert!(!subs.iter().any(|(tok, _)| *tok == "all"));
        assert!(!subs.iter().any(|(tok, _)| *tok == "status"));
        assert!(subs.iter().any(|(tok, _)| *tok == "read_only"));
        assert!(!subs.iter().any(|(tok, _)| *tok == "plan"));
        assert!(subs.iter().any(|(tok, _)| *tok == "trust"));
        assert!(subs.iter().any(|(tok, _)| *tok == "untrust"));
        assert!(subs.iter().any(|(tok, _)| *tok == "trace"));
    }

    #[test]
    fn session_subcommand_completions_include_runtime_tools() {
        let subs = subcommand_completions("/session");
        assert!(subs.is_some());
        let subs = subs.unwrap();
        assert!(subs.iter().any(|(tok, _)| *tok == "list"));
        assert!(subs.iter().any(|(tok, _)| *tok == "history"));
        assert!(!subs.iter().any(|(tok, _)| *tok == "fork"));
        assert!(subs.iter().any(|(tok, _)| *tok == "analyze"));
        assert!(subs.iter().any(|(tok, _)| *tok == "export"));
    }

    #[test]
    fn get_arg_hint_from_registry() {
        // Commands with arg_hint defined in registry
        assert_eq!(
            get_arg_hint("/model"),
            Some("[add | manage | info | clear | <name>]")
        );
        assert_eq!(get_arg_hint("/resume"), Some("[session_id]"));

        // Commands with subcommands should also have arg hints
        assert!(get_arg_hint("/session").is_some());
        assert!(get_arg_hint("/skill").is_none());

        // Command without arg_hint should return None
        assert!(get_arg_hint("/clear").is_none());
        assert!(get_arg_hint("/nonexistent").is_none());
    }

    // ── resolve_command_meta / TUI delivery tests ────────────────────────

    #[test]
    fn native_routes_cover_inline_panels_and_selectors_without_decorative_subtypes() {
        for command in [
            "/help", "/model", "/clear", "/compact", "/stop", "/context", "/mcp", "/agent",
            "/reflect",
        ] {
            let meta = resolve_command_meta(command).unwrap_or_else(|| panic!("missing {command}"));
            assert_eq!(meta.tui_route, TuiCommandRoute::Native, "{command}");
        }
    }

    #[test]
    fn retired_history_edit_commands_are_not_registered() {
        for command in ["/undo", "/redo", "/checkpoint"] {
            assert!(resolve_command_meta(command).is_none(), "{command}");
        }
    }

    #[test]
    fn resolve_command_meta_returns_none_for_unknown_command() {
        assert!(resolve_command_meta("/nonexistent_cmd_xyz").is_none());
    }

    #[test]
    fn resolve_command_meta_prefix_match_also_resolves_route() {
        let meta = resolve_command_meta("/reg").expect("should resolve /reg → /register");
        assert_eq!(meta.name, "/register");
        assert_eq!(meta.tui_route, TuiCommandRoute::Native);
    }

    #[test]
    fn primary_action_surface_is_curated_and_native() {
        let info = resolve_command_meta("/info").expect("should resolve /info");
        assert_eq!(info.tui_route, TuiCommandRoute::Native);

        let names: Vec<_> = COMMANDS
            .iter()
            .filter(|command| command.is_primary())
            .map(|command| command.name)
            .collect();
        assert_eq!(
            names,
            vec![
                "/help", "/model", "/clear", "/history", "/compact", "/resume", "/stop", "/plan",
                "/work", "/context", "/agent",
            ]
        );
        assert!(
            COMMANDS
                .iter()
                .filter(|command| command.is_primary())
                .all(|command| command.tui_route == TuiCommandRoute::Native)
        );
    }

    #[test]
    fn tui_discovery_exposes_only_actions_the_workbench_can_complete() {
        let commands: Vec<_> = tui_commands().collect();
        assert!(!commands.is_empty());
        assert!(commands.iter().all(|command| command.is_available_in_tui()));
        assert_eq!(
            commands
                .iter()
                .map(|command| command.name)
                .collect::<Vec<_>>(),
            vec![
                "/help",
                "/model",
                "/clear",
                "/history",
                "/compact",
                "/copy",
                "/resume",
                "/rename",
                "/timeline",
                "/worktrees",
                "/exit",
                "/stop",
                "/diff",
                "/session",
                "/plan",
                "/memory",
                "/work",
                "/tasks",
                "/messages",
                "/explain",
                "/reflect",
                "/inspect",
                "/stats",
                "/config",
                "/context",
                "/info",
                "/skill",
                "/mcp",
                "/agent",
                "/login",
                "/register",
                "/allow",
                "/instructions",
            ]
        );
        assert!(
            !commands.iter().any(|command| command.name == "/undo"),
            "a terminal-only command must not appear in the TUI command surface"
        );
    }

    #[test]
    fn tui_subcommand_discovery_shows_distinct_workbench_actions_only() {
        let memory = resolve_command_meta("/memory").expect("memory command");
        let memory_subcommands: Vec<_> = memory
            .visible_tui_subcommands()
            .iter()
            .map(|(name, _)| *name)
            .collect();
        assert_eq!(
            memory_subcommands,
            vec![
                "list",
                "context",
                "list --type",
                "list --limit",
                "list --cursor",
                "search",
                "search --type",
                "show",
                "organize",
                "forget",
                "health"
            ]
        );

        let skill = resolve_command_meta("/skill").expect("skill command");
        assert_eq!(
            skill
                .visible_tui_subcommands()
                .iter()
                .map(|(name, _)| *name)
                .collect::<Vec<_>>(),
            vec!["list", "search", "info", "refresh"]
        );
        assert!(skill.tui_requires_argument(Some("search")));
        assert!(skill.tui_requires_argument(Some("info")));
        assert!(!skill.tui_requires_argument(Some("info code-review")));

        let mcp = resolve_command_meta("/mcp").expect("MCP command");
        let mcp_subcommands: Vec<_> = mcp
            .visible_tui_subcommands()
            .iter()
            .map(|(name, _)| *name)
            .collect();
        assert_eq!(
            mcp_subcommands,
            vec![
                "list",
                "servers",
                "tools",
                "inspect",
                "prompts",
                "resources",
                "read",
                "ping",
                "history",
            ]
        );

        let cli_session_subcommands = subcommand_completions("/session").unwrap();
        assert!(
            cli_session_subcommands
                .iter()
                .all(|(name, _)| *name != "fork")
        );
        let tui_session = resolve_command_meta("/session")
            .unwrap()
            .visible_tui_subcommands();
        assert!(
            tui_session.iter().all(|(name, _)| *name != "fork"),
            "unsupported fork must not appear in workbench completion"
        );
    }
}
