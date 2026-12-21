//! Skill lifecycle hooks, tool event hooks, and session event hooks.
//!
//! Three hook systems coexist:
//!
//! 1. **Skill lifecycle hooks** (`SkillHooks`) — pre/post invocation of a skill itself.
//! 2. **Tool event hooks** (`ToolEventHook`) — fire on any tool call matching a pattern.
//! 3. **Session event hooks** (`SessionEventHook`) — fire on session lifecycle events
//!    (SessionStart, SessionEnd, UserPromptSubmit).

use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

const TOOL_HOOK_CONSECUTIVE_FAILURE_LIMIT: u32 = 3;
const TOOL_HOOK_CIRCUIT_BREAKER_SKIP_MATCHES: u32 = 3;
const SHELL_HOOK_POLICY_PREFIX: &str = "shell hook command blocked";

// ── Skill lifecycle hooks (existing) ─────────────────────────────────────

/// An action to execute as part of a hook.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum HookAction {
    /// Run a shell command.
    Shell { command: String },
    /// Set an environment variable.
    SetEnv { key: String, value: String },
    /// Custom hook identifier (for extensibility).
    Custom {
        id: String,
        config: Option<serde_json::Value>,
    },
    /// Send an HTTP webhook (POST with JSON body).
    Http {
        url: String,
        #[serde(default)]
        headers: std::collections::HashMap<String, String>,
        /// Timeout in seconds for the HTTP request (default: 10).
        #[serde(default = "default_hook_timeout")]
        timeout_secs: u32,
    },
}

/// Lifecycle hooks for a skill.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SkillHooks {
    /// Actions to run before skill invocation.
    #[serde(default)]
    pub pre_invoke: Vec<HookAction>,
    /// Actions to run after successful skill completion.
    #[serde(default)]
    pub post_invoke: Vec<HookAction>,
    /// Actions to run when skill execution fails.
    #[serde(default)]
    pub on_error: Vec<HookAction>,
}

impl SkillHooks {
    pub fn is_empty(&self) -> bool {
        self.pre_invoke.is_empty() && self.post_invoke.is_empty() && self.on_error.is_empty()
    }
}

// ── Tool event hooks (CC-inspired) ──────────────────────────────────────

/// When in the tool lifecycle the hook fires.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolEventKind {
    /// Before the tool executes. Can block or inject context.
    PreToolUse,
    /// After the tool completes successfully. Can append context.
    PostToolUse,
}

/// Outcome of a pre-tool-use hook evaluation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PreToolDecision {
    /// Allow the tool call to proceed.
    Allow,
    /// Allow, but inject additional context into the tool output.
    AllowWithContext(String),
    /// Block the tool call with a reason.
    Block(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum PreToolHookOutcome {
    Decision(PreToolDecision),
    OperationalFailure(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum PostToolHookOutcome {
    Success(Option<String>),
    OperationalFailure(String),
}

impl PreToolDecision {
    pub fn from_json_contract(
        value: &serde_json::Value,
    ) -> Result<Self, HookDecisionContractError> {
        let obj = value
            .as_object()
            .ok_or(HookDecisionContractError::ExpectedObject)?;
        let decision = obj
            .get("decision")
            .and_then(serde_json::Value::as_str)
            .ok_or(HookDecisionContractError::MissingDecision)?;
        match decision {
            "allow" => Ok(Self::Allow),
            "allow_with_context" => {
                let context = obj
                    .get("context")
                    .and_then(serde_json::Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .ok_or(HookDecisionContractError::MissingContext)?;
                Ok(Self::AllowWithContext(context.to_string()))
            }
            "block" => {
                let reason = obj
                    .get("reason")
                    .and_then(serde_json::Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .ok_or(HookDecisionContractError::MissingBlockReason)?;
                Ok(Self::Block(reason.to_string()))
            }
            other => Err(HookDecisionContractError::UnknownDecision(
                other.to_string(),
            )),
        }
    }
}

#[derive(Debug, Clone, thiserror::Error, PartialEq, Eq)]
pub enum HookDecisionContractError {
    #[error("hook output must be a JSON object")]
    ExpectedObject,
    #[error("hook output is missing string field 'decision'")]
    MissingDecision,
    #[error("allow_with_context hook output requires non-empty string field 'context'")]
    MissingContext,
    #[error("block hook output requires non-empty string field 'reason'")]
    MissingBlockReason,
    #[error("unknown hook decision '{0}'")]
    UnknownDecision(String),
}

/// A single tool event hook configuration.
///
/// Configured in project settings (`.astra/hooks.json`) or skill frontmatter.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ToolEventHook {
    /// Which event triggers this hook.
    pub event: ToolEventKind,
    /// Tool name matcher — glob-style pattern (e.g. `"bash"`, `"read_*"`, `"*"`).
    /// If empty or `"*"`, matches all tools.
    #[serde(default)]
    pub matcher: String,
    /// The action to execute when the hook fires.
    pub action: HookAction,
    /// Optional timeout in seconds for shell actions (default: 10).
    #[serde(default = "default_hook_timeout")]
    pub timeout_secs: u32,
    /// Execute asynchronously (non-blocking). Default: false.
    #[serde(default)]
    pub is_async: bool,
    /// Execution priority — lower numbers run first. Default: 0.
    #[serde(default)]
    pub priority: i32,
    /// If true, execute only once per session then auto-disable. Default: false.
    #[serde(default)]
    pub once: bool,
    /// Optional condition expression (simple key=value checks on tool args).
    /// e.g. `"tool_name=bash"` or `"path=*.rs"`.
    #[serde(default)]
    pub condition: Option<String>,
}

pub fn default_hook_timeout() -> u32 {
    10
}

pub fn shell_hook_policy_error(command: &str) -> Option<String> {
    let risks = shell_hook_risks(command);
    if risks.is_empty() {
        return None;
    }
    let reasons = risks.join(", ");
    Some(format!("{SHELL_HOOK_POLICY_PREFIX} ({reasons})"))
}

fn shell_hook_risks(command: &str) -> Vec<String> {
    let lower = command.to_ascii_lowercase();
    let mut risks = Vec::new();

    if lower.contains("../") || lower.contains("..\\") {
        risks.push("path traversal (../)".to_string());
    }

    for sensitive in ["/etc/", "/root/", "/var/log/", "/proc/", "/sys/"] {
        if lower.contains(sensitive) {
            risks.push(format!("sensitive path access ({sensitive})"));
            break;
        }
    }

    for credential in [
        "~/.ssh",
        "/.ssh/",
        "~/.aws",
        "/.aws/",
        "~/.config/gcloud",
        "/.config/gcloud/",
        "~/.config/gh",
        "/.config/gh/",
        "~/.npmrc",
        "~/.pypirc",
        "id_rsa",
        "id_ed25519",
    ] {
        if lower.contains(credential) {
            risks.push(format!("credential path access ({credential})"));
            break;
        }
    }

    if lower.contains("curl ")
        || lower.contains("wget ")
        || lower.starts_with("curl")
        || lower.starts_with("wget")
    {
        risks.push("network access".to_string());
        if ["| sh", "| bash", "| zsh", "| fish", "| dash", "| ksh"]
            .iter()
            .any(|pattern| lower.contains(pattern))
        {
            risks.push("remote code execution".to_string());
        }
    }

    if lower.starts_with("sudo ")
        || lower.contains(" sudo ")
        || lower.starts_with("doas ")
        || lower.contains(" doas ")
        || lower.contains("su -")
        || lower.contains("chmod +s")
        || lower.contains("chmod u+s")
        || lower.contains("chmod g+s")
    {
        risks.push("privilege escalation".to_string());
    }

    if lower.starts_with("kill ")
        || lower.contains(" kill ")
        || lower.starts_with("pkill ")
        || lower.contains(" pkill ")
        || lower.starts_with("killall ")
        || lower.contains(" killall ")
    {
        risks.push("process control".to_string());
    }

    if lower.starts_with("eval ") || lower.contains(" eval ") {
        risks.push("eval usage".to_string());
    }

    if lower.contains("$(") || lower.contains('`') {
        risks.push("command substitution ($() or backticks)".to_string());
    }

    if lower.contains("<(") || lower.contains(">(") {
        risks.push("process substitution (<(cmd) / >(cmd))".to_string());
    }

    if lower.contains("path=") || lower.contains("export path=") || lower.contains("ld_") {
        risks.push("environment manipulation".to_string());
    }

    if lower.contains("rm -rf /")
        || lower.contains("rm -fr /")
        || lower.contains("mkfs")
        || lower.contains("dd if=")
    {
        risks.push("destructive command".to_string());
    }

    for token in [
        "> /", ">> /", "> ~", ">> ~", "> ../", ">> ../", "> ..\\", ">> ..\\",
    ] {
        if lower.contains(token) {
            risks.push(format!("workspace-out write ({})", token.trim()));
            break;
        }
    }

    risks
}

fn log_blocked_shell_hook(scope: &'static str, error: &str) {
    // Commands can contain credentials. Policy reasons contain only fixed labels.
    tracing::warn!(target: "hook", "Blocking unsafe {scope} shell hook: {error}");
}

fn sanitize_tool_hooks(
    hooks: Vec<ToolEventHook>,
    source: &'static str,
    diagnostics: &mut Vec<HookConfigDiagnostic>,
) -> Vec<ToolEventHook> {
    hooks
        .into_iter()
        .enumerate()
        .filter_map(|(index, hook)| {
            if let HookAction::Shell { command } = &hook.action
                && shell_hook_policy_error(command).is_some()
            {
                diagnostics.push(HookConfigDiagnostic::new(
                    source,
                    format!("hooks[{index}].action.command"),
                    HookConfigDiagnosticKind::RejectedShell,
                ));
                None
            } else {
                Some(hook)
            }
        })
        .collect()
}

fn sanitize_session_hooks(
    hooks: Vec<SessionEventHook>,
    source: &'static str,
    diagnostics: &mut Vec<HookConfigDiagnostic>,
) -> Vec<SessionEventHook> {
    hooks
        .into_iter()
        .enumerate()
        .filter_map(|(index, hook)| {
            if !matches!(
                hook.event,
                SessionEvent::SessionStart | SessionEvent::SessionEnd
            ) {
                diagnostics.push(HookConfigDiagnostic::new(
                    source,
                    format!("session_hooks[{index}].event"),
                    HookConfigDiagnosticKind::UnsupportedEvent,
                ));
            }
            if let HookAction::Shell { command } = &hook.action
                && shell_hook_policy_error(command).is_some()
            {
                diagnostics.push(HookConfigDiagnostic::new(
                    source,
                    format!("session_hooks[{index}].action.command"),
                    HookConfigDiagnosticKind::RejectedShell,
                ));
                None
            } else {
                Some(hook)
            }
        })
        .collect()
}

impl ToolEventHook {
    /// Check if this hook's matcher matches the given tool name.
    pub fn matches_tool(&self, tool_name: &str) -> bool {
        let pattern = self.matcher.trim();
        if pattern.is_empty() || pattern == "*" {
            return true;
        }
        glob_match(pattern, tool_name)
    }
}

/// Simple glob matching: `*` matches any sequence, `?` matches one char.
fn glob_match(pattern: &str, text: &str) -> bool {
    let pat: Vec<char> = pattern.chars().collect();
    let txt: Vec<char> = text.chars().collect();
    let (mut pi, mut ti) = (0, 0);
    let (mut star_pi, mut star_ti) = (usize::MAX, 0);

    while ti < txt.len() {
        if pi < pat.len() && (pat[pi] == '?' || pat[pi] == txt[ti]) {
            pi += 1;
            ti += 1;
        } else if pi < pat.len() && pat[pi] == '*' {
            star_pi = pi;
            star_ti = ti;
            pi += 1;
        } else if star_pi != usize::MAX {
            pi = star_pi + 1;
            star_ti += 1;
            ti = star_ti;
        } else {
            return false;
        }
    }
    while pi < pat.len() && pat[pi] == '*' {
        pi += 1;
    }
    pi == pat.len()
}

/// A collection of tool event hooks with efficient lookup.
#[derive(Debug, Default)]
pub struct ToolEventHookRegistry {
    hooks: Vec<ToolEventHook>,
    execution: Arc<Mutex<ToolHookExecution>>,
    execution_disabled: bool,
    config_diagnostics: Arc<Mutex<Vec<HookConfigDiagnostic>>>,
}

#[derive(Debug, Default)]
struct ToolHookExecution {
    fired_once: BTreeSet<usize>,
    tripped_circuits: BTreeMap<usize, u32>,
    consecutive_failures: BTreeMap<usize, u32>,
    active_async: usize,
    unconfirmed_async: bool,
}

/// Execution facts only; definitions must be loaded under current authority.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ToolHookContinuation {
    definitions: [u8; 32],
    fired_once: BTreeSet<usize>,
    tripped_circuits: BTreeMap<usize, u32>,
    consecutive_failures: BTreeMap<usize, u32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[serde(rename_all = "snake_case")]
pub enum HookContinuationError {
    #[error("hook definitions differ from the current authorized registry")]
    DefinitionsChanged,
    #[error("hook continuation contains invalid execution facts")]
    InvalidState,
    #[error("asynchronous hooks are still executing")]
    AsyncPending,
    #[error("an asynchronous hook ended without a confirmed terminal outcome")]
    AsyncUnconfirmed,
    #[error("hook-derived environment requires authorized reconstruction")]
    EnvironmentReconstructionRequired,
}

fn hook_definitions_digest(hooks: &impl Serialize) -> [u8; 32] {
    use sha2::{Digest, Sha256};
    let value = serde_json::to_value(hooks).expect("hook definitions are JSON serializable");
    let canonical = astra_core::canonical_json_string(&value);
    let mut hash = Sha256::new();
    hash.update(b"astra/hook-definitions/v1\0");
    hash.update(canonical.as_bytes());
    hash.finalize().into()
}

/// Registered before spawn so cancellation before the first poll is not lost.
struct AsyncHookExecution {
    execution: Arc<Mutex<ToolHookExecution>>,
    completed: bool,
}

impl AsyncHookExecution {
    fn complete(mut self) {
        self.completed = true;
    }
}

impl Drop for AsyncHookExecution {
    fn drop(&mut self) {
        let mut execution = astra_core::sync_poison::recover_mutex_lock(&self.execution);
        execution.active_async -= 1;
        execution.unconfirmed_async |= !self.completed;
    }
}

impl ToolEventHookRegistry {
    pub fn new(hooks: Vec<ToolEventHook>) -> Self {
        Self {
            hooks,
            execution: Arc::default(),
            execution_disabled: false,
            config_diagnostics: Arc::default(),
        }
    }

    /// Drain configuration diagnostics once per load, shared by the tool/session pair.
    /// These are display-only facts, never hook authority or continuation state.
    pub fn take_config_diagnostics(&self) -> Vec<HookConfigDiagnostic> {
        std::mem::take(&mut *astra_core::sync_poison::recover_mutex_lock(
            &self.config_diagnostics,
        ))
    }

    pub fn disable_execution(&mut self) {
        self.execution_disabled = true;
    }

    pub fn capture_continuation(&self) -> Result<ToolHookContinuation, HookContinuationError> {
        let execution = astra_core::sync_poison::recover_mutex_lock(&self.execution);
        Self::require_quiescence(&execution)?;
        Ok(ToolHookContinuation {
            definitions: hook_definitions_digest(&self.hooks),
            fired_once: execution.fired_once.clone(),
            tripped_circuits: execution.tripped_circuits.clone(),
            consecutive_failures: execution.consecutive_failures.clone(),
        })
    }

    pub fn restore_continuation(
        &mut self,
        snapshot: ToolHookContinuation,
    ) -> Result<(), HookContinuationError> {
        if snapshot.definitions != hook_definitions_digest(&self.hooks) {
            return Err(HookContinuationError::DefinitionsChanged);
        }
        if snapshot
            .fired_once
            .iter()
            .any(|&i| self.hooks.get(i).is_none_or(|h| !h.once))
            || snapshot.tripped_circuits.iter().any(|(&i, &remaining)| {
                i >= self.hooks.len() || remaining > TOOL_HOOK_CIRCUIT_BREAKER_SKIP_MATCHES
            })
            || snapshot.consecutive_failures.iter().any(|(&i, &count)| {
                i >= self.hooks.len() || count == 0 || count >= TOOL_HOOK_CONSECUTIVE_FAILURE_LIMIT
            })
        {
            return Err(HookContinuationError::InvalidState);
        }
        let mut execution = astra_core::sync_poison::recover_mutex_lock(&self.execution);
        Self::require_quiescence(&execution)?;
        execution.fired_once = snapshot.fired_once;
        execution.tripped_circuits = snapshot.tripped_circuits;
        execution.consecutive_failures = snapshot.consecutive_failures;
        Ok(())
    }

    fn require_quiescence(execution: &ToolHookExecution) -> Result<(), HookContinuationError> {
        if execution.unconfirmed_async {
            Err(HookContinuationError::AsyncUnconfirmed)
        } else if execution.active_async != 0 {
            Err(HookContinuationError::AsyncPending)
        } else {
            Ok(())
        }
    }

    fn begin_async(&self) -> AsyncHookExecution {
        let mut execution = astra_core::sync_poison::recover_mutex_lock(&self.execution);
        execution.active_async += 1;
        AsyncHookExecution {
            execution: self.execution.clone(),
            completed: false,
        }
    }

    /// Return all hooks that match the given event kind and tool name,
    /// sorted by priority (ascending) and filtered by `once` status.
    pub fn matching(&self, event: ToolEventKind, tool_name: &str) -> Vec<&ToolEventHook> {
        self.matching_indexed(event, tool_name)
            .into_iter()
            .map(|(_, hook)| hook)
            .collect()
    }

    fn matching_indexed(
        &self,
        event: ToolEventKind,
        tool_name: &str,
    ) -> Vec<(usize, &ToolEventHook)> {
        if self.execution_disabled {
            return Vec::new();
        }
        let mut execution = astra_core::sync_poison::recover_mutex_lock(&self.execution);
        let mut result: Vec<(usize, &ToolEventHook)> = self
            .hooks
            .iter()
            .enumerate()
            .filter(|(i, h)| {
                let circuit_open = match execution.tripped_circuits.get_mut(i) {
                    Some(remaining) if *remaining > 0 => {
                        *remaining -= 1;
                        true
                    }
                    Some(_) => {
                        execution.tripped_circuits.remove(i);
                        false
                    }
                    None => false,
                };
                h.event == event
                    && h.matches_tool(tool_name)
                    && !(h.once && execution.fired_once.contains(i))
                    && !circuit_open
            })
            .collect();
        result.sort_by_key(|(_, h)| h.priority);
        result
    }

    /// Mark a `once` hook as fired (by matching identity).
    pub fn mark_once_fired(&self, hook: &ToolEventHook) {
        if !hook.once {
            return;
        }
        let mut execution = astra_core::sync_poison::recover_mutex_lock(&self.execution);
        for (i, h) in self.hooks.iter().enumerate() {
            if std::ptr::eq(h, hook) {
                execution.fired_once.insert(i);
                return;
            }
        }
    }

    pub fn is_empty(&self) -> bool {
        self.execution_disabled || self.hooks.is_empty()
    }

    pub fn len(&self) -> usize {
        if self.execution_disabled {
            0
        } else {
            self.hooks.len()
        }
    }

    fn note_hook_success(&self, index: usize) {
        let mut execution = astra_core::sync_poison::recover_mutex_lock(&self.execution);
        execution.consecutive_failures.remove(&index);
        execution.tripped_circuits.remove(&index);
    }

    fn note_hook_failure(&self, index: usize) -> bool {
        let mut execution = astra_core::sync_poison::recover_mutex_lock(&self.execution);
        let failure_count = execution.consecutive_failures.entry(index).or_insert(0);
        *failure_count = failure_count.saturating_add(1);
        if *failure_count < TOOL_HOOK_CONSECUTIVE_FAILURE_LIMIT {
            return false;
        }
        execution.consecutive_failures.remove(&index);
        execution
            .tripped_circuits
            .insert(index, TOOL_HOOK_CIRCUIT_BREAKER_SKIP_MATCHES);
        true
    }
}

// ── Config loading ──────────────────────────────────────────────────────────

/// File names to search for in `.astra/` directory.
const HOOK_CONFIG_CANDIDATES: &[&str] = &["hooks.json", "hooks.yaml", "hooks.yml"];

/// A redacted configuration failure or compatibility warning.
/// Only fixed candidate names, schema fields and numeric locations are retained.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HookConfigDiagnostic {
    pub source: &'static str,
    pub field: String,
    pub line: Option<usize>,
    pub column: Option<usize>,
    pub kind: HookConfigDiagnosticKind,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HookConfigDiagnosticKind {
    Read(std::io::ErrorKind),
    InvalidConfiguration,
    InvalidEvent,
    UnsupportedEvent,
    RejectedShell,
}

impl HookConfigDiagnostic {
    fn new(source: &'static str, field: String, kind: HookConfigDiagnosticKind) -> Self {
        Self {
            source,
            field,
            line: None,
            column: None,
            kind,
        }
    }

    fn parse_error(
        source: &'static str,
        path: &serde_path_to_error::Path,
        location: Option<(usize, usize)>,
    ) -> Self {
        let field = safe_config_field(path);
        let kind = if field.ends_with(".event") {
            HookConfigDiagnosticKind::InvalidEvent
        } else {
            HookConfigDiagnosticKind::InvalidConfiguration
        };
        let mut diagnostic = Self::new(source, field, kind);
        if let Some((line, column)) = location {
            diagnostic.line = Some(line);
            diagnostic.column = Some(column);
        }
        diagnostic
    }
}

impl std::fmt::Display for HookConfigDiagnostic {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Hook configuration .astra/{}", self.source)?;
        if let (Some(line), Some(column)) = (self.line, self.column) {
            write!(f, ":{line}:{column}")?;
        }
        write!(f, " ({}): ", self.field)?;
        match self.kind {
            HookConfigDiagnosticKind::Read(kind) => write!(f,
                "cannot read file ({kind:?}); check that this is a readable UTF-8 regular file. Trying the next candidate."),
            HookConfigDiagnosticKind::InvalidConfiguration => f.write_str(
                "invalid syntax, unknown field, or invalid field type; check the configuration at this location. No hooks loaded from this file; lower-priority files are not used."),
            HookConfigDiagnosticKind::InvalidEvent => {
                let events = if self.field.starts_with("session_hooks[") {
                    "session_start or session_end"
                } else {
                    "pre_tool_use or post_tool_use"
                };
                write!(f, "invalid or unknown event; use {events} for standard runtime dispatch. No hooks loaded from this file; lower-priority files are not used.")
            }
            HookConfigDiagnosticKind::UnsupportedEvent => f.write_str(
                "event is not dispatched by the standard runtime; use session_start or session_end. The definition is retained for compatibility; no new dispatch is enabled."),
            HookConfigDiagnosticKind::RejectedShell => f.write_str(
                "shell command rejected by the existing hook safety policy; review the command. This hook was skipped; other valid hooks are retained."),
        }
    }
}

// Parser messages and arbitrary map keys may contain secrets. Preserve only
// known schema fields; never format the underlying serde error or input value.
fn safe_config_field(path: &serde_path_to_error::Path) -> String {
    use serde_path_to_error::Segment;
    let mut field = String::new();
    for segment in path {
        match segment {
            Segment::Map { key }
                if matches!(
                    key.as_str(),
                    "hooks"
                        | "session_hooks"
                        | "default_timeout_secs"
                        | "event"
                        | "matcher"
                        | "action"
                        | "timeout_secs"
                        | "is_async"
                        | "priority"
                        | "once"
                        | "condition"
                        | "type"
                        | "command"
                        | "key"
                        | "value"
                        | "id"
                        | "config"
                        | "url"
                        | "headers"
                ) =>
            {
                if !field.is_empty() {
                    field.push('.');
                }
                field.push_str(key);
                if matches!(key.as_str(), "headers" | "config") {
                    break;
                }
            }
            Segment::Seq { index } => field.push_str(&format!("[{index}]")),
            _ => break,
        }
    }
    if field.is_empty() {
        "$".to_string()
    } else {
        field
    }
}

/// Load tool event hooks from the project's `.astra/` directory.
/// See [`load_all_hooks`] for precedence and diagnostic behavior.
pub fn load_tool_event_hooks(project_root: &std::path::Path) -> ToolEventHookRegistry {
    let (tool_hooks, _) = load_all_hooks(project_root);
    tool_hooks
}

/// Load session event hooks from the project's `.astra/` directory.
/// See [`load_all_hooks`] for precedence and diagnostic behavior.
pub fn load_session_event_hooks(project_root: &std::path::Path) -> SessionEventHookRegistry {
    let (_, session_hooks) = load_all_hooks(project_root);
    session_hooks
}

/// Load both registries once from the first readable `.astra/hooks.json`,
/// `hooks.yaml`, or `hooks.yml`. Missing files are optional. Read failures fall
/// through; a readable but invalid file returns empty registries without fallback.
/// Callers drain `take_config_diagnostics` from either registry for user display;
/// the returned pair shares a queue so a diagnostic is only delivered once.
pub fn load_all_hooks(
    project_root: &std::path::Path,
) -> (ToolEventHookRegistry, SessionEventHookRegistry) {
    let mut diagnostics = Vec::new();
    let mut tools = Vec::new();
    let mut sessions = Vec::new();
    for &candidate in HOOK_CONFIG_CANDIDATES {
        let path = project_root.join(".astra").join(candidate);
        // Preserve the regular-file boundary: never read a directory, device or FIFO.
        let content = std::fs::metadata(&path).and_then(|metadata| {
            if !metadata.is_file() {
                return Err(std::io::Error::from(std::io::ErrorKind::InvalidInput));
            }
            std::fs::read_to_string(&path)
        });
        match content {
            Ok(content) => {
                match parse_all_hooks(&content, candidate) {
                    Ok(config) => {
                        tools = sanitize_tool_hooks(
                            apply_default_timeout(config.hooks, config.default_timeout_secs),
                            candidate,
                            &mut diagnostics,
                        );
                        sessions = sanitize_session_hooks(
                            apply_default_timeout_session(
                                config.session_hooks,
                                config.default_timeout_secs,
                            ),
                            candidate,
                            &mut diagnostics,
                        );
                    }
                    Err(diagnostic) => diagnostics.push(diagnostic),
                }
                if !tools.is_empty() || !sessions.is_empty() {
                    tracing::info!(target: "hook", "Loaded {} tool + {} session hooks from .astra/{}", tools.len(), sessions.len(), candidate);
                }
                break;
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => diagnostics.push(HookConfigDiagnostic::new(
                candidate,
                "$".to_string(),
                HookConfigDiagnosticKind::Read(error.kind()),
            )),
        }
    }
    let diagnostics = Arc::new(Mutex::new(diagnostics));
    let mut tools = ToolEventHookRegistry::new(tools);
    let mut sessions = SessionEventHookRegistry::new(sessions);
    tools.config_diagnostics = Arc::clone(&diagnostics);
    sessions.config_diagnostics = diagnostics;
    (tools, sessions)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct HookConfig {
    #[serde(default)]
    hooks: Vec<ToolEventHook>,
    #[serde(default)]
    session_hooks: Vec<SessionEventHook>,
    default_timeout_secs: Option<u32>,
}

fn parse_all_hooks(
    content: &str,
    source: &'static str,
) -> Result<HookConfig, HookConfigDiagnostic> {
    if source.ends_with(".json") {
        let mut deserializer = serde_json::Deserializer::from_str(content);
        let config = serde_path_to_error::deserialize(&mut deserializer).map_err(|error| {
            HookConfigDiagnostic::parse_error(
                source,
                error.path(),
                Some((error.inner().line(), error.inner().column())),
            )
        })?;
        // Keep from_str's rejection of trailing input when using the streaming deserializer.
        deserializer.end().map_err(|error| {
            let mut diagnostic = HookConfigDiagnostic::new(
                source,
                "$".to_string(),
                HookConfigDiagnosticKind::InvalidConfiguration,
            );
            diagnostic.line = Some(error.line());
            diagnostic.column = Some(error.column());
            diagnostic
        })?;
        Ok(config)
    } else {
        serde_path_to_error::deserialize(serde_yaml_ng::Deserializer::from_str(content)).map_err(
            |error| {
                HookConfigDiagnostic::parse_error(
                    source,
                    error.path(),
                    error
                        .inner()
                        .location()
                        .map(|location| (location.line(), location.column())),
                )
            },
        )
    }
}

/// Apply `default_timeout_secs` to hooks that still have the built-in default (10).
fn apply_default_timeout(
    mut hooks: Vec<ToolEventHook>,
    default: Option<u32>,
) -> Vec<ToolEventHook> {
    if let Some(dt) = default {
        let builtin = default_hook_timeout();
        for h in &mut hooks {
            if h.timeout_secs == builtin {
                h.timeout_secs = dt;
            }
        }
    }
    hooks
}

/// Apply `default_timeout_secs` to session hooks that still have the built-in default.
fn apply_default_timeout_session(
    mut hooks: Vec<SessionEventHook>,
    default: Option<u32>,
) -> Vec<SessionEventHook> {
    if let Some(dt) = default {
        let builtin = default_hook_timeout();
        for h in &mut hooks {
            if h.timeout_secs == builtin {
                h.timeout_secs = dt;
            }
        }
    }
    hooks
}

// ── Hook execution ──────────────────────────────────────────────────────────

/// Maximum bytes to read from a hook's stdout. Prevents a runaway hook from
/// consuming unbounded memory. 256 KiB is generous for JSON context output.
pub const HOOK_STDOUT_MAX_BYTES: usize = 256 * 1024;

/// Read up to [`HOOK_STDOUT_MAX_BYTES`] from an async reader.
pub(crate) async fn read_capped(reader: &mut (impl tokio::io::AsyncRead + Unpin)) -> Vec<u8> {
    use tokio::io::AsyncReadExt;
    let mut buf = Vec::with_capacity(4096);
    let mut tmp = [0u8; 8192];
    loop {
        match reader.read(&mut tmp).await {
            Ok(0) => break,
            Ok(n) => {
                let remaining = HOOK_STDOUT_MAX_BYTES - buf.len();
                buf.extend_from_slice(&tmp[..n.min(remaining)]);
                if buf.len() >= HOOK_STDOUT_MAX_BYTES {
                    break;
                }
            }
            Err(_) => break,
        }
    }
    buf
}

/// Convenience: fire SessionEnd hooks, ignoring output.
pub async fn fire_session_end(registry: &SessionEventHookRegistry, session_id: &str) {
    let _ = evaluate_session_hooks(registry, SessionEvent::SessionEnd, session_id, None).await;
}

/// Execute all PreToolUse hooks matching a tool name.
///
/// Returns the aggregate decision:
/// - If any hook returns Block, the tool is blocked.
/// - If any hook returns AllowWithContext, the context is appended.
/// - Otherwise, Allow.
///
/// Shell hooks receive tool info via stdin JSON and produce a JSON decision:
/// ```json
/// {"decision": "allow"}
/// {"decision": "block", "reason": "dangerous command"}
/// {"decision": "allow_with_context", "context": "extra info to append"}
/// ```
pub async fn evaluate_pre_tool_hooks(
    registry: &ToolEventHookRegistry,
    tool_name: &str,
    tool_args: &serde_json::Value,
) -> PreToolDecision {
    let hooks = registry.matching_indexed(ToolEventKind::PreToolUse, tool_name);
    if hooks.is_empty() {
        return PreToolDecision::Allow;
    }

    let mut accumulated_context: Vec<String> = Vec::new();

    for (hook_index, hook) in hooks {
        // Async hooks: fire-and-forget in background
        if hook.is_async {
            let action = hook.action.clone();
            let tn = tool_name.to_string();
            let ta = tool_args.clone();
            let execution = registry.begin_async();
            tokio::spawn(async move {
                run_hook_action_fire_and_forget(&action, &tn, &ta).await;
                execution.complete();
            });
            continue;
        }

        match &hook.action {
            HookAction::Shell { command } => {
                let outcome =
                    run_shell_pre_hook(command, tool_name, tool_args, hook.timeout_secs).await;
                match outcome {
                    PreToolHookOutcome::Decision(PreToolDecision::Block(reason)) => {
                        registry.note_hook_success(hook_index);
                        return PreToolDecision::Block(reason);
                    }
                    PreToolHookOutcome::Decision(PreToolDecision::AllowWithContext(ctx)) => {
                        registry.note_hook_success(hook_index);
                        accumulated_context.push(ctx);
                    }
                    PreToolHookOutcome::Decision(PreToolDecision::Allow) => {
                        registry.note_hook_success(hook_index);
                    }
                    PreToolHookOutcome::OperationalFailure(reason) => {
                        let tripped = registry.note_hook_failure(hook_index);
                        if tripped {
                            tracing::error!(
                                target: "hook",
                                "PreToolUse hook {} for '{}' tripped its circuit breaker after {} consecutive failures: {}",
                                hook_index,
                                tool_name,
                                TOOL_HOOK_CONSECUTIVE_FAILURE_LIMIT,
                                reason
                            );
                            continue;
                        }
                        return PreToolDecision::Block(reason);
                    }
                }
            }
            HookAction::Http {
                url,
                headers,
                timeout_secs,
            } => {
                let outcome =
                    run_http_pre_hook(url, headers, tool_name, tool_args, *timeout_secs).await;
                match outcome {
                    PreToolHookOutcome::Decision(PreToolDecision::Block(reason)) => {
                        registry.note_hook_success(hook_index);
                        return PreToolDecision::Block(reason);
                    }
                    PreToolHookOutcome::Decision(PreToolDecision::AllowWithContext(ctx)) => {
                        registry.note_hook_success(hook_index);
                        accumulated_context.push(ctx);
                    }
                    PreToolHookOutcome::Decision(PreToolDecision::Allow) => {
                        registry.note_hook_success(hook_index);
                    }
                    PreToolHookOutcome::OperationalFailure(reason) => {
                        let tripped = registry.note_hook_failure(hook_index);
                        if tripped {
                            tracing::error!(
                                target: "hook",
                                "PreToolUse HTTP hook {} for '{}' tripped its circuit breaker after {} consecutive failures: {}",
                                hook_index,
                                tool_name,
                                TOOL_HOOK_CONSECUTIVE_FAILURE_LIMIT,
                                reason
                            );
                            continue;
                        }
                        return PreToolDecision::Block(reason);
                    }
                }
            }
            HookAction::SetEnv { key, value } => {
                registry.note_hook_success(hook_index);
                astra_core::session_env_overlay::set(key, value);
            }
            HookAction::Custom { id, config } => {
                // Custom hooks delegate to shell execution when config
                // carries a `command` key, otherwise they pass through.
                if let Some(config) = config
                    && let Some(cmd) = config.get("command").and_then(|v| v.as_str())
                {
                    let outcome =
                        run_shell_pre_hook(cmd, tool_name, tool_args, hook.timeout_secs).await;
                    match outcome {
                        PreToolHookOutcome::Decision(decision) => {
                            registry.note_hook_success(hook_index);
                            if let PreToolDecision::Allow = &decision {
                                // no-op: proceed to next hook
                            } else {
                                return decision;
                            }
                        }
                        PreToolHookOutcome::OperationalFailure(reason) => {
                            let tripped = registry.note_hook_failure(hook_index);
                            if tripped {
                                tracing::error!(
                                    target: "hook",
                                    "PreToolUse custom hook '{}' (id={}) for '{}' tripped its circuit breaker after {} consecutive failures: {}",
                                    hook_index,
                                    id,
                                    tool_name,
                                    TOOL_HOOK_CONSECUTIVE_FAILURE_LIMIT,
                                    reason
                                );
                                continue;
                            }
                            return PreToolDecision::Block(reason);
                        }
                    }
                } else {
                    registry.note_hook_success(hook_index);
                    tracing::info!(
                        target: "hook",
                        "Custom hook '{}' matched tool '{}' — no command in config, passing through",
                        id,
                        tool_name
                    );
                }
            }
        }
    }

    if accumulated_context.is_empty() {
        PreToolDecision::Allow
    } else {
        PreToolDecision::AllowWithContext(accumulated_context.join("\n"))
    }
}

/// Execute all PostToolUse hooks matching a tool name.
///
/// Returns modified output if any hook changed it, otherwise None.
pub async fn evaluate_post_tool_hooks(
    registry: &ToolEventHookRegistry,
    tool_name: &str,
    tool_args: &serde_json::Value,
    tool_output: &str,
) -> Option<String> {
    let hooks = registry.matching_indexed(ToolEventKind::PostToolUse, tool_name);
    if hooks.is_empty() {
        return None;
    }

    let mut current_output = tool_output.to_string();

    for (hook_index, hook) in hooks {
        // Async hooks: fire-and-forget in background
        if hook.is_async {
            let action = hook.action.clone();
            let tn = tool_name.to_string();
            let ta = tool_args.clone();
            let execution = registry.begin_async();
            tokio::spawn(async move {
                run_hook_action_fire_and_forget(&action, &tn, &ta).await;
                execution.complete();
            });
            continue;
        }

        match &hook.action {
            HookAction::Shell { command } => match run_shell_post_hook(
                command,
                tool_name,
                tool_args,
                &current_output,
                hook.timeout_secs,
            )
            .await
            {
                PostToolHookOutcome::Success(modified) => {
                    registry.note_hook_success(hook_index);
                    if let Some(modified) = modified {
                        current_output = modified;
                    }
                }
                PostToolHookOutcome::OperationalFailure(reason) => {
                    let tripped = registry.note_hook_failure(hook_index);
                    if tripped {
                        tracing::error!(
                            target: "hook",
                            "PostToolUse hook {} for '{}' tripped its circuit breaker after {} consecutive failures: {}",
                            hook_index,
                            tool_name,
                            TOOL_HOOK_CONSECUTIVE_FAILURE_LIMIT,
                            reason
                        );
                    }
                }
            },
            HookAction::Http {
                url,
                headers,
                timeout_secs,
            } => match run_http_post_hook(
                url,
                headers,
                tool_name,
                tool_args,
                &current_output,
                *timeout_secs,
            )
            .await
            {
                PostToolHookOutcome::Success(modified) => {
                    registry.note_hook_success(hook_index);
                    if let Some(modified) = modified {
                        current_output = modified;
                    }
                }
                PostToolHookOutcome::OperationalFailure(reason) => {
                    let tripped = registry.note_hook_failure(hook_index);
                    if tripped {
                        tracing::error!(
                            target: "hook",
                            "PostToolUse HTTP hook {} for '{}' tripped its circuit breaker after {} consecutive failures: {}",
                            hook_index,
                            tool_name,
                            TOOL_HOOK_CONSECUTIVE_FAILURE_LIMIT,
                            reason
                        );
                    }
                }
            },
            HookAction::Custom { id, config } => {
                // Custom hooks delegate to shell execution when config
                // carries a `command` key, otherwise they pass through.
                if let Some(config) = config
                    && let Some(cmd) = config.get("command").and_then(|v| v.as_str())
                {
                    match run_shell_post_hook(
                        cmd,
                        tool_name,
                        tool_args,
                        &current_output,
                        hook.timeout_secs,
                    )
                    .await
                    {
                        PostToolHookOutcome::Success(modified) => {
                            registry.note_hook_success(hook_index);
                            if let Some(modified) = modified {
                                current_output = modified;
                            }
                        }
                        PostToolHookOutcome::OperationalFailure(reason) => {
                            let tripped = registry.note_hook_failure(hook_index);
                            if tripped {
                                tracing::error!(
                                    target: "hook",
                                    "PostToolUse custom hook '{}' (id={}) for '{}' tripped its circuit breaker after {} consecutive failures: {}",
                                    hook_index,
                                    id,
                                    tool_name,
                                    TOOL_HOOK_CONSECUTIVE_FAILURE_LIMIT,
                                    reason
                                );
                            }
                        }
                    }
                } else {
                    registry.note_hook_success(hook_index);
                    tracing::info!(
                        target: "hook",
                        "PostToolUse custom hook '{}' for '{}' — no command in config, passing through",
                        id,
                        tool_name
                    );
                }
            }
            _ => registry.note_hook_success(hook_index),
        }
    }

    if current_output != tool_output {
        Some(current_output)
    } else {
        None
    }
}

/// Run a shell command for a PreToolUse hook, with timeout.
async fn run_shell_pre_hook(
    command: &str,
    tool_name: &str,
    tool_args: &serde_json::Value,
    timeout_secs: u32,
) -> PreToolHookOutcome {
    use tokio::io::AsyncWriteExt;
    use tokio::process::Command;

    if let Some(error) = shell_hook_policy_error(command) {
        log_blocked_shell_hook("pre-tool", &error);
        return PreToolHookOutcome::Decision(PreToolDecision::Block(error));
    }

    let input = serde_json::json!({
        "hook_event": "pre_tool_use",
        "tool_name": tool_name,
        "tool_input": tool_args,
    });

    let mut child = match Command::new("sh")
        .args(["-c", command])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .spawn()
    {
        Ok(c) => c,
        Err(e) => {
            tracing::warn!(target: "hook", "Failed to spawn hook '{}': {}", command, e);
            return PreToolHookOutcome::OperationalFailure(format!(
                "Hook '{command}' failed to spawn: {e}"
            ));
        }
    };

    if let Some(mut stdin) = child.stdin.take() {
        let _ = stdin.write_all(input.to_string().as_bytes()).await;
        drop(stdin);
    }

    let mut stdout_handle = child.stdout.take();
    let timeout = std::time::Duration::from_secs(timeout_secs as u64);

    // Read stdout first (capped) to prevent pipe-full deadlock, then wait.
    let read_fut = async {
        let buf = match stdout_handle.as_mut() {
            Some(s) => read_capped(s).await,
            None => Vec::new(),
        };
        let status = child.wait().await;
        (buf, status)
    };

    let wait_result = tokio::time::timeout(timeout, read_fut).await;
    match wait_result {
        Ok((_, Ok(status))) if !status.success() => {
            PreToolHookOutcome::OperationalFailure(format!(
                "Hook '{}' exited with status {}",
                command,
                status.code().unwrap_or(-1)
            ))
        }
        Ok((buf, Ok(_))) => parse_pre_hook_output(&buf),
        Ok((_, Err(e))) => {
            tracing::warn!(target: "hook", "Hook I/O error for '{}': {}", command, e);
            PreToolHookOutcome::OperationalFailure(format!(
                "Hook '{command}' failed during I/O: {e}"
            ))
        }
        Err(_) => {
            let _ = child.kill().await;
            PreToolHookOutcome::OperationalFailure(format!(
                "Hook '{}' timed out after {}s",
                command, timeout_secs
            ))
        }
    }
}

/// Run a shell command for a PostToolUse hook, with timeout.
async fn run_shell_post_hook(
    command: &str,
    tool_name: &str,
    tool_args: &serde_json::Value,
    tool_output: &str,
    timeout_secs: u32,
) -> PostToolHookOutcome {
    use tokio::io::AsyncWriteExt;
    use tokio::process::Command;

    if let Some(error) = shell_hook_policy_error(command) {
        log_blocked_shell_hook("post-tool", &error);
        return PostToolHookOutcome::OperationalFailure(error);
    }

    let input = serde_json::json!({
        "hook_event": "post_tool_use",
        "tool_name": tool_name,
        "tool_input": tool_args,
        "tool_output": tool_output,
    });

    let mut child = match Command::new("sh")
        .args(["-c", command])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .spawn()
    {
        Ok(c) => c,
        Err(e) => {
            tracing::warn!(target: "hook", "Failed to spawn post-hook '{}': {}", command, e);
            return PostToolHookOutcome::OperationalFailure(format!(
                "Hook '{command}' failed to spawn: {e}"
            ));
        }
    };

    if let Some(mut stdin) = child.stdin.take() {
        let _ = stdin.write_all(input.to_string().as_bytes()).await;
        drop(stdin);
    }

    let mut stdout_handle = child.stdout.take();
    let timeout = std::time::Duration::from_secs(timeout_secs as u64);

    // Read stdout first (capped) to prevent pipe-full deadlock, then wait.
    let read_fut = async {
        let buf = match stdout_handle.as_mut() {
            Some(s) => read_capped(s).await,
            None => Vec::new(),
        };
        let status = child.wait().await;
        (buf, status)
    };

    let wait_result = tokio::time::timeout(timeout, read_fut).await;
    match wait_result {
        Ok((buf, Ok(status))) if status.success() => parse_post_hook_output(&buf),
        Ok((_, Ok(status))) => PostToolHookOutcome::OperationalFailure(format!(
            "Hook '{}' exited with status {}",
            command,
            status.code().unwrap_or(-1)
        )),
        Ok((_, Err(e))) => {
            tracing::warn!(target: "hook", "Post-hook I/O error for '{}': {}", command, e);
            PostToolHookOutcome::OperationalFailure(format!(
                "Hook '{command}' failed during I/O: {e}"
            ))
        }
        Err(_) => {
            let _ = child.kill().await;
            PostToolHookOutcome::OperationalFailure(format!(
                "Hook '{}' timed out after {}s",
                command, timeout_secs
            ))
        }
    }
}

/// Parse stdout from a PreToolUse shell hook into a decision.
fn parse_pre_hook_output(stdout: &[u8]) -> PreToolHookOutcome {
    let text = String::from_utf8_lossy(stdout);
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return PreToolHookOutcome::Decision(PreToolDecision::Allow);
    }

    if let Ok(v) = serde_json::from_str::<serde_json::Value>(trimmed) {
        match PreToolDecision::from_json_contract(&v) {
            Ok(decision) => PreToolHookOutcome::Decision(decision),
            Err(err) => PreToolHookOutcome::OperationalFailure(format!(
                "invalid hook decision contract: {err}"
            )),
        }
    } else {
        PreToolHookOutcome::OperationalFailure(
            "invalid hook decision contract: stdout was not JSON".into(),
        )
    }
}

/// Parse stdout from a PostToolUse shell hook for output modification.
fn parse_post_hook_output(stdout: &[u8]) -> PostToolHookOutcome {
    let text = String::from_utf8_lossy(stdout);
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return PostToolHookOutcome::Success(None);
    }

    if let Ok(v) = serde_json::from_str::<serde_json::Value>(trimmed) {
        PostToolHookOutcome::Success(v.get("output").and_then(|o| o.as_str()).map(String::from))
    } else {
        PostToolHookOutcome::OperationalFailure(
            "invalid post-tool hook contract: stdout was not JSON".into(),
        )
    }
}

// ── HTTP hook execution ─────────────────────────────────────────────────────

/// Execute an HTTP webhook for PreToolUse, returning a decision.
async fn run_http_pre_hook(
    url: &str,
    headers: &std::collections::HashMap<String, String>,
    tool_name: &str,
    tool_args: &serde_json::Value,
    timeout_secs: u32,
) -> PreToolHookOutcome {
    let payload = serde_json::json!({
        "hook_event": "pre_tool_use",
        "tool_name": tool_name,
        "tool_input": tool_args,
    });

    match http_post_json(url, headers, &payload, timeout_secs).await {
        Some(body) => parse_pre_hook_output(body.as_bytes()),
        None => PreToolHookOutcome::OperationalFailure(format!("HTTP hook '{url}' failed")),
    }
}

/// Execute an HTTP webhook for PostToolUse, returning modified output if any.
async fn run_http_post_hook(
    url: &str,
    headers: &std::collections::HashMap<String, String>,
    tool_name: &str,
    tool_args: &serde_json::Value,
    tool_output: &str,
    timeout_secs: u32,
) -> PostToolHookOutcome {
    let payload = serde_json::json!({
        "hook_event": "post_tool_use",
        "tool_name": tool_name,
        "tool_input": tool_args,
        "tool_output": tool_output,
    });

    match http_post_json(url, headers, &payload, timeout_secs).await {
        Some(body) => parse_post_hook_output(body.as_bytes()),
        None => PostToolHookOutcome::OperationalFailure(format!("HTTP hook '{url}' failed")),
    }
}

/// POST JSON to a URL with timeout. Returns response body on success, None on failure.
async fn http_post_json(
    url: &str,
    extra_headers: &std::collections::HashMap<String, String>,
    payload: &serde_json::Value,
    timeout_secs: u32,
) -> Option<String> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    let timeout = std::time::Duration::from_secs(timeout_secs as u64);
    let body = payload.to_string();

    // Simple HTTP POST using tokio TcpStream (no external HTTP client dependency).
    // Parse URL to extract host, port, path.
    let url_str = url.trim();
    let (host, port, path) = if let Some(rest) = url_str.strip_prefix("http://") {
        parse_http_url(rest, 80)
    } else if url_str.starts_with("https://") {
        // HTTPS not supported without TLS — log warning and skip.
        tracing::warn!(target: "hook", "HTTP hook: HTTPS not supported, skipping {}", url);
        return None;
    } else {
        parse_http_url(url_str, 80)
    };

    let connect_fut = async {
        let addr = format!("{}:{}", host, port);
        let mut stream = TcpStream::connect(&addr).await.ok()?;

        let request = format!(
            "POST {} HTTP/1.1\r\nHost: {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n{}\r\n{}",
            path,
            host,
            body.len(),
            extra_headers
                .iter()
                .map(|(k, v)| format!("{}: {}\r\n", k, v))
                .collect::<String>(),
            body
        );
        stream.write_all(request.as_bytes()).await.ok()?;

        let mut response = Vec::new();
        stream.read_to_end(&mut response).await.ok()?;

        let text = String::from_utf8_lossy(&response);
        // Simple HTTP response body extraction: find blank line after headers.
        text.find("\r\n\r\n").map(|idx| text[idx + 4..].to_string())
    };

    match tokio::time::timeout(timeout, connect_fut).await {
        Ok(Some(body)) => Some(body),
        _ => {
            tracing::warn!(target: "hook", "HTTP hook to {} timed out or failed", url);
            None
        }
    }
}

/// Parse an HTTP URL (without scheme) into (host, port, path).
fn parse_http_url(url_without_scheme: &str, default_port: u16) -> (String, u16, String) {
    let (host_port, path) = if let Some(idx) = url_without_scheme.find('/') {
        (
            &url_without_scheme[..idx],
            url_without_scheme[idx..].to_string(),
        )
    } else {
        (url_without_scheme, "/".to_string())
    };

    let (host, port) = if let Some(idx) = host_port.rfind(':') {
        let port_str = &host_port[idx + 1..];
        if let Ok(p) = port_str.parse::<u16>() {
            (host_port[..idx].to_string(), p)
        } else {
            (host_port.to_string(), default_port)
        }
    } else {
        (host_port.to_string(), default_port)
    };

    (host, port, path)
}

// ── Fire-and-forget helper for async hooks ──────────────────────────────────

/// Execute a hook action without waiting for completion or checking results.
async fn run_hook_action_fire_and_forget(
    action: &HookAction,
    tool_name: &str,
    tool_args: &serde_json::Value,
) {
    match action {
        HookAction::Shell { command } => {
            let _ = run_shell_pre_hook(command, tool_name, tool_args, 30).await;
        }
        HookAction::Http {
            url,
            headers,
            timeout_secs,
        } => {
            let payload = serde_json::json!({
                "hook_event": "async_hook",
                "tool_name": tool_name,
                "tool_input": tool_args,
            });
            let _ = http_post_json(url, headers, &payload, *timeout_secs).await;
        }
        _ => {}
    }
}

// ── Session event hooks (CC-compatible) ─────────────────────────────────

/// Session lifecycle events that can trigger hooks.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionEvent {
    /// Fires once when a new session begins, before the first LLM turn.
    SessionStart,
    /// Fires when a session ends (explicit `/quit`, timeout, or graceful close).
    SessionEnd,
    /// Fires after the user submits a prompt, before tool surface / LLM call.
    UserPromptSubmit,
    /// Fires before context compaction begins.
    PreCompact,
    /// Fires after context compaction completes.
    PostCompact,
    /// Fires when a file has been written or modified by a tool.
    FileChanged,
    /// Fires when the working directory changes.
    CwdChanged,
    /// Fires when a turn begins (before LLM call).
    TurnStart,
    /// Fires when a turn completes (after tool execution + post-tool policy).
    TurnEnd,
}

/// A single session event hook configuration.
///
/// Configured in `.astra/hooks.json` / `.astra/hooks.yaml` alongside tool event hooks.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionEventHook {
    /// Which session event triggers this hook.
    pub event: SessionEvent,
    /// The action to execute when the event fires.
    pub action: HookAction,
    /// Timeout in seconds for shell actions (default: 10).
    #[serde(default = "default_hook_timeout")]
    pub timeout_secs: u32,
    /// Execute asynchronously (non-blocking). Default: false.
    #[serde(default)]
    pub is_async: bool,
    /// Execution priority — lower numbers run first. Default: 0.
    #[serde(default)]
    pub priority: i32,
    /// If true, execute only once per session then auto-disable. Default: false.
    #[serde(default)]
    pub once: bool,
    /// Optional condition expression.
    #[serde(default)]
    pub condition: Option<String>,
}

/// Output from a session event hook execution.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SessionHookOutput {
    /// Context to inject into the conversation (e.g. greeting, env info).
    pub context: Option<String>,
    /// Environment variables to set.
    pub env_vars: Vec<(String, String)>,
}

/// Registry of session event hooks with lookup by event type.
#[derive(Debug, Default)]
pub struct SessionEventHookRegistry {
    hooks: Vec<SessionEventHook>,
    execution: Mutex<SessionHookExecution>,
    execution_disabled: bool,
    config_diagnostics: Arc<Mutex<Vec<HookConfigDiagnostic>>>,
}

#[derive(Debug, Default)]
struct SessionHookExecution {
    fired_once: BTreeSet<usize>,
    environment_applied: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionHookContinuation {
    definitions: [u8; 32],
    fired_once: BTreeSet<usize>,
}

/// A non-reconstructable hook obligation preserves checkpoint custody, but
/// must not be treated as permission to resume with an empty hook registry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum HookContinuation {
    Bound {
        tools: ToolHookContinuation,
        sessions: SessionHookContinuation,
    },
    Unavailable {
        reason: HookContinuationError,
    },
}

impl HookContinuation {
    pub fn capture(tools: &ToolEventHookRegistry, sessions: &SessionEventHookRegistry) -> Self {
        match tools.capture_continuation().and_then(|tools| {
            sessions
                .capture_continuation()
                .map(|sessions| (tools, sessions))
        }) {
            Ok((tools, sessions)) => Self::Bound { tools, sessions },
            Err(reason) => Self::Unavailable { reason },
        }
    }

    /// Consume currently authorized registries so a failed restore cannot
    /// expose a partially restored pair to an executor.
    pub fn restore(
        self,
        mut tools: ToolEventHookRegistry,
        mut sessions: SessionEventHookRegistry,
    ) -> Result<(ToolEventHookRegistry, SessionEventHookRegistry), HookContinuationError> {
        let Self::Bound {
            tools: tool_state,
            sessions: session_state,
        } = self
        else {
            let Self::Unavailable { reason } = self else {
                unreachable!()
            };
            return Err(reason);
        };
        tools.restore_continuation(tool_state)?;
        sessions.restore_continuation(session_state)?;
        Ok((tools, sessions))
    }
}

impl SessionEventHookRegistry {
    pub fn new(hooks: Vec<SessionEventHook>) -> Self {
        Self {
            hooks,
            execution: Mutex::default(),
            execution_disabled: false,
            config_diagnostics: Arc::default(),
        }
    }

    /// Drain configuration diagnostics once per load, shared by the tool/session pair.
    /// These are display-only facts, never hook authority or continuation state.
    pub fn take_config_diagnostics(&self) -> Vec<HookConfigDiagnostic> {
        std::mem::take(&mut *astra_core::sync_poison::recover_mutex_lock(
            &self.config_diagnostics,
        ))
    }

    pub fn disable_execution(&mut self) {
        self.execution_disabled = true;
    }

    /// Call only after the environment output has actually been applied.
    /// Values remain outside the checkpoint; the process-global overlay is
    /// not evidence of authority in a new user/session executor.
    pub fn note_environment_applied(&self) {
        astra_core::sync_poison::recover_mutex_lock(&self.execution).environment_applied = true;
    }

    pub fn capture_continuation(&self) -> Result<SessionHookContinuation, HookContinuationError> {
        let execution = astra_core::sync_poison::recover_mutex_lock(&self.execution);
        if execution.environment_applied {
            return Err(HookContinuationError::EnvironmentReconstructionRequired);
        }
        Ok(SessionHookContinuation {
            definitions: hook_definitions_digest(&self.hooks),
            fired_once: execution.fired_once.clone(),
        })
    }

    pub fn restore_continuation(
        &mut self,
        snapshot: SessionHookContinuation,
    ) -> Result<(), HookContinuationError> {
        if snapshot.definitions != hook_definitions_digest(&self.hooks) {
            return Err(HookContinuationError::DefinitionsChanged);
        }
        if snapshot
            .fired_once
            .iter()
            .any(|&i| self.hooks.get(i).is_none_or(|h| !h.once))
        {
            return Err(HookContinuationError::InvalidState);
        }
        let mut execution = astra_core::sync_poison::recover_mutex_lock(&self.execution);
        if execution.environment_applied {
            return Err(HookContinuationError::EnvironmentReconstructionRequired);
        }
        execution.fired_once = snapshot.fired_once;
        Ok(())
    }

    /// Return all hooks matching the given event, sorted by priority and filtered by `once`.
    pub fn matching(&self, event: SessionEvent) -> Vec<&SessionEventHook> {
        if self.execution_disabled {
            return Vec::new();
        }
        let execution = astra_core::sync_poison::recover_mutex_lock(&self.execution);
        let mut result: Vec<(usize, &SessionEventHook)> = self
            .hooks
            .iter()
            .enumerate()
            .filter(|(i, h)| h.event == event && !(h.once && execution.fired_once.contains(i)))
            .collect();
        result.sort_by_key(|(_, h)| h.priority);
        result.into_iter().map(|(_, h)| h).collect()
    }

    /// Mark a `once` hook as fired.
    pub fn mark_once_fired(&self, hook: &SessionEventHook) {
        if !hook.once {
            return;
        }
        let mut execution = astra_core::sync_poison::recover_mutex_lock(&self.execution);
        for (i, h) in self.hooks.iter().enumerate() {
            if std::ptr::eq(h, hook) {
                execution.fired_once.insert(i);
                return;
            }
        }
    }

    /// Check if any hooks exist for the given event (no allocation).
    pub fn has_event(&self, event: SessionEvent) -> bool {
        !self.execution_disabled && self.hooks.iter().any(|h| h.event == event)
    }

    pub fn is_empty(&self) -> bool {
        self.execution_disabled || self.hooks.is_empty()
    }

    pub fn len(&self) -> usize {
        if self.execution_disabled {
            0
        } else {
            self.hooks.len()
        }
    }
}

/// Execute all hooks for a session event.
///
/// Shell hooks receive event info via stdin JSON:
/// ```json
/// {"hook_event": "session_start", "session_id": "...", "user_message": "hello"}
/// ```
///
/// And produce optional JSON output:
/// ```json
/// {"context": "Welcome back! Last session was about X."}
/// ```
pub async fn evaluate_session_hooks(
    registry: &SessionEventHookRegistry,
    event: SessionEvent,
    session_id: &str,
    user_message: Option<&str>,
) -> SessionHookOutput {
    let hooks = registry.matching(event);
    if hooks.is_empty() {
        return SessionHookOutput::default();
    }

    let mut output = SessionHookOutput::default();
    let mut contexts: Vec<String> = Vec::new();

    for hook in hooks {
        match &hook.action {
            HookAction::Shell { command } => {
                if let Some(result) = run_shell_session_hook(
                    command,
                    event,
                    session_id,
                    user_message,
                    hook.timeout_secs,
                )
                .await
                {
                    if let Some(ctx) = result.context {
                        contexts.push(ctx);
                    }
                    output.env_vars.extend(result.env_vars);
                }
            }
            HookAction::SetEnv { key, value } => {
                output.env_vars.push((key.clone(), value.clone()));
            }
            HookAction::Custom { id, config } => {
                // Custom hooks delegate to shell execution when config
                // carries a `command` key, otherwise they pass through.
                if let Some(config) = config
                    && let Some(cmd) = config.get("command").and_then(|v| v.as_str())
                {
                    if let Some(result) = run_shell_session_hook(
                        cmd,
                        event,
                        session_id,
                        user_message,
                        hook.timeout_secs,
                    )
                    .await
                    {
                        if let Some(ctx) = result.context {
                            contexts.push(ctx);
                        }
                        output.env_vars.extend(result.env_vars);
                    }
                } else {
                    tracing::info!(
                        target: "hook",
                        "Custom session hook '{}' for {:?} — no command in config, passing through",
                        id,
                        event
                    );
                }
            }
            HookAction::Http {
                url,
                headers,
                timeout_secs,
            } => {
                let payload = serde_json::json!({
                    "hook_event": format!("{:?}", event).to_lowercase(),
                    "session_id": session_id,
                    "user_message": user_message,
                });
                if let Some(body) = http_post_json(url, headers, &payload, *timeout_secs).await
                    && let Ok(v) = serde_json::from_str::<serde_json::Value>(&body)
                    && let Some(ctx) = v.get("context").and_then(|c| c.as_str())
                {
                    contexts.push(ctx.to_string());
                }
            }
        }
    }

    if !contexts.is_empty() {
        output.context = Some(contexts.join("\n"));
    }
    output
}

/// Run a shell command for a session event hook.
async fn run_shell_session_hook(
    command: &str,
    event: SessionEvent,
    session_id: &str,
    user_message: Option<&str>,
    timeout_secs: u32,
) -> Option<SessionHookOutput> {
    use tokio::io::AsyncWriteExt;
    use tokio::process::Command;

    if let Some(error) = shell_hook_policy_error(command) {
        log_blocked_shell_hook("session", &error);
        return None;
    }

    let input = serde_json::json!({
        "hook_event": event,
        "session_id": session_id,
        "user_message": user_message,
    });

    let mut child = match Command::new("sh")
        .args(["-c", command])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .spawn()
    {
        Ok(c) => c,
        Err(e) => {
            tracing::warn!(target: "hook", "Failed to spawn session hook '{}': {}", command, e);
            return None;
        }
    };

    if let Some(mut stdin) = child.stdin.take() {
        let _ = stdin.write_all(input.to_string().as_bytes()).await;
        drop(stdin);
    }

    let mut stdout_handle = child.stdout.take();
    let timeout = std::time::Duration::from_secs(timeout_secs as u64);

    // Read stdout first (capped) to prevent pipe-full deadlock, then wait.
    let read_fut = async {
        let buf = match stdout_handle.as_mut() {
            Some(s) => read_capped(s).await,
            None => Vec::new(),
        };
        let status = child.wait().await;
        (buf, status)
    };

    match tokio::time::timeout(timeout, read_fut).await {
        Ok((buf, Ok(status))) if status.success() => Some(parse_session_hook_output(&buf)),
        Ok((_, Ok(status))) => {
            tracing::warn!(
                target: "hook",
                "Session hook '{}' exited with status {}",
                command,
                status.code().unwrap_or(-1)
            );
            None
        }
        Ok((_, Err(e))) => {
            tracing::warn!(target: "hook", "Session hook I/O error for '{}': {}", command, e);
            None
        }
        Err(_) => {
            let _ = child.kill().await;
            tracing::warn!(
                target: "hook",
                "Session hook '{}' timed out after {}s",
                command,
                timeout_secs
            );
            None
        }
    }
}

/// Parse stdout from a session event hook.
///
/// Expected JSON: `{"context": "...", "env": {"KEY": "VALUE"}}`
/// Plain text stdout is treated as context.
fn parse_session_hook_output(stdout: &[u8]) -> SessionHookOutput {
    let text = String::from_utf8_lossy(stdout);
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return SessionHookOutput::default();
    }

    if let Ok(v) = serde_json::from_str::<serde_json::Value>(trimmed) {
        let context = v.get("context").and_then(|c| c.as_str()).map(String::from);
        let env_vars = v
            .get("env")
            .and_then(|e| e.as_object())
            .map(|obj| {
                obj.iter()
                    .filter_map(|(k, v)| v.as_str().map(|val| (k.clone(), val.to_string())))
                    .collect()
            })
            .unwrap_or_default();
        SessionHookOutput { context, env_vars }
    } else {
        // Plain text → treat as context
        SessionHookOutput {
            context: Some(trimmed.to_string()),
            env_vars: Vec::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn continuation_tool(once: bool, priority: i32) -> ToolEventHook {
        ToolEventHook {
            event: ToolEventKind::PreToolUse,
            matcher: "*".into(),
            action: HookAction::Custom {
                id: "continuation-test".into(),
                config: None,
            },
            timeout_secs: 10,
            is_async: false,
            priority,
            once,
            condition: None,
        }
    }

    #[test]
    fn hook_continuation_preserves_original_indices_once_and_zero_cooldown() {
        let definitions = vec![continuation_tool(true, 20), continuation_tool(false, -1)];
        let continuous = ToolEventHookRegistry::new(definitions.clone());
        let first = continuous.matching(ToolEventKind::PreToolUse, "bash");
        assert_eq!(first[0].priority, -1);
        continuous.mark_once_fired(first[1]);
        assert!(!continuous.note_hook_failure(1));
        let mut restored = ToolEventHookRegistry::new(definitions.clone());
        let wire = serde_json::to_string(&continuous.capture_continuation().unwrap()).unwrap();
        restored
            .restore_continuation(serde_json::from_str(&wire).unwrap())
            .unwrap();
        for registry in [&continuous, &restored] {
            assert!(!registry.note_hook_failure(1));
            assert!(registry.note_hook_failure(1));
            for _ in 0..TOOL_HOOK_CIRCUIT_BREAKER_SKIP_MATCHES {
                assert!(
                    registry
                        .matching(ToolEventKind::PreToolUse, "bash")
                        .is_empty()
                );
            }
        }
        let zero = continuous.capture_continuation().unwrap();
        assert_eq!(zero.tripped_circuits.get(&1), Some(&0));
        restored.restore_continuation(zero).unwrap();
        assert_eq!(
            continuous.matching(ToolEventKind::PreToolUse, "bash"),
            restored.matching(ToolEventKind::PreToolUse, "bash")
        );
        assert_eq!(
            continuous.matching(ToolEventKind::PreToolUse, "bash").len(),
            1
        );
        let mut invalid = continuous.capture_continuation().unwrap();
        invalid.fired_once.insert(1); // Exists, but is not a once hook.
        let before = restored.capture_continuation().unwrap();
        assert_eq!(
            restored.restore_continuation(invalid),
            Err(HookContinuationError::InvalidState)
        );
        assert_eq!(restored.capture_continuation().unwrap(), before);
    }

    #[test]
    fn hook_continuation_preserves_late_inflight_failure_after_circuit_opens() {
        let definitions = vec![continuation_tool(false, 0)];
        let continuous = ToolEventHookRegistry::new(definitions.clone());
        assert!(!continuous.note_hook_failure(0));
        assert!(!continuous.note_hook_failure(0));
        // Both calls were admitted before either completed. Opening a circuit
        // cannot retroactively remove the already executing second call.
        let first = continuous.matching_indexed(ToolEventKind::PreToolUse, "bash");
        let second = continuous.matching_indexed(ToolEventKind::PreToolUse, "bash");
        assert!(continuous.note_hook_failure(first[0].0));
        assert!(!continuous.note_hook_failure(second[0].0));
        let snapshot = continuous.capture_continuation().unwrap();
        assert_eq!(snapshot.consecutive_failures.get(&0), Some(&1));
        assert_eq!(
            snapshot.tripped_circuits.get(&0),
            Some(&TOOL_HOOK_CIRCUIT_BREAKER_SKIP_MATCHES)
        );
        let mut restored = ToolEventHookRegistry::new(definitions);
        restored.restore_continuation(snapshot).unwrap();
        for _ in 0..=TOOL_HOOK_CIRCUIT_BREAKER_SKIP_MATCHES {
            assert_eq!(
                continuous.matching(ToolEventKind::PreToolUse, "bash"),
                restored.matching(ToolEventKind::PreToolUse, "bash")
            );
        }
        assert_eq!(
            continuous.capture_continuation().unwrap(),
            restored.capture_continuation().unwrap()
        );
    }

    #[tokio::test]
    async fn hook_continuation_tracks_real_async_pre_and_post_evaluators() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            for event in [ToolEventKind::PreToolUse, ToolEventKind::PostToolUse] {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let mut hook = continuation_tool(false, 0);
                hook.event = event;
                hook.is_async = true;
                hook.action = HookAction::Http {
                    url: format!("http://{}/hook", listener.local_addr().unwrap()),
                    headers: Default::default(),
                    timeout_secs: 5,
                };
                let registry = ToolEventHookRegistry::new(vec![hook]);
                match event {
                    ToolEventKind::PreToolUse => assert_eq!(
                        evaluate_pre_tool_hooks(&registry, "bash", &serde_json::json!({})).await,
                        PreToolDecision::Allow
                    ),
                    ToolEventKind::PostToolUse => assert_eq!(
                        evaluate_post_tool_hooks(
                            &registry,
                            "bash",
                            &serde_json::json!({}),
                            "output"
                        )
                        .await,
                        None
                    ),
                }
                // The evaluator has returned but the remote effect is pending.
                assert_eq!(
                    registry.capture_continuation(),
                    Err(HookContinuationError::AsyncPending)
                );
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = [0; 4096];
                assert!(socket.read(&mut request).await.unwrap() > 0);
                assert_eq!(
                    registry.capture_continuation(),
                    Err(HookContinuationError::AsyncPending)
                );
                socket
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}",
                    )
                    .await
                    .unwrap();
                socket.shutdown().await.unwrap();
                loop {
                    match registry.capture_continuation() {
                        Ok(_) => break,
                        Err(HookContinuationError::AsyncPending) => tokio::task::yield_now().await,
                        other => panic!("unexpected completion: {other:?}"),
                    }
                }
            }
        })
        .await
        .expect("async hook completion must not hang");
    }

    #[test]
    fn hook_continuation_binds_ordered_definitions_without_persisting_secrets() {
        let mut first = continuation_tool(false, 0);
        first.action = HookAction::Http {
            url: "https://invalid.example/hook".into(),
            headers: [
                ("authorization".into(), "private-hook-sentinel".into()),
                ("x-value".into(), "other".into()),
            ]
            .into(),
            timeout_secs: 5,
        };
        let mut equivalent = first.clone();
        if let HookAction::Http { headers, .. } = &mut equivalent.action {
            let mut entries: Vec<_> = headers
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            entries.reverse();
            *headers = entries.into_iter().collect();
        }
        let second = continuation_tool(true, 1);
        let original = ToolEventHookRegistry::new(vec![first.clone(), second.clone()]);
        let snapshot = original.capture_continuation().unwrap();
        let wire = serde_json::to_string(&snapshot).unwrap();
        assert!(!wire.contains("private-hook-sentinel"));
        assert!(!wire.contains("invalid.example"));
        ToolEventHookRegistry::new(vec![equivalent, second.clone()])
            .restore_continuation(snapshot.clone())
            .unwrap();
        assert_eq!(
            ToolEventHookRegistry::new(vec![second.clone(), first.clone()])
                .restore_continuation(snapshot.clone()),
            Err(HookContinuationError::DefinitionsChanged)
        );
        first.timeout_secs += 1;
        assert_eq!(
            ToolEventHookRegistry::new(vec![first, second]).restore_continuation(snapshot),
            Err(HookContinuationError::DefinitionsChanged)
        );
        let empty = HookContinuation::capture(
            &ToolEventHookRegistry::default(),
            &SessionEventHookRegistry::default(),
        );
        empty
            .restore(
                ToolEventHookRegistry::default(),
                SessionEventHookRegistry::default(),
            )
            .unwrap();
    }

    #[tokio::test]
    async fn hook_continuation_async_completion_cancel_and_panic() {
        let registry = ToolEventHookRegistry::default();
        let execution = registry.begin_async();
        let (release, wait) = tokio::sync::oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            wait.await.unwrap();
            execution.complete();
        });
        assert_eq!(
            registry.capture_continuation(),
            Err(HookContinuationError::AsyncPending)
        );
        release.send(()).unwrap();
        task.await.unwrap();
        assert!(registry.capture_continuation().is_ok());

        for panic in [false, true] {
            let registry = ToolEventHookRegistry::default();
            let execution = registry.begin_async();
            let task = tokio::spawn(async move {
                let _execution = execution;
                if panic {
                    panic!("injected hook task panic");
                }
                std::future::pending::<()>().await;
            });
            if !panic {
                task.abort();
            }
            assert!(task.await.is_err());
            assert_eq!(
                registry.capture_continuation(),
                Err(HookContinuationError::AsyncUnconfirmed)
            );
            assert_eq!(
                astra_core::sync_poison::recover_mutex_lock(&registry.execution).active_async,
                0
            );
        }
    }

    #[tokio::test]
    async fn hook_continuation_session_once_and_applied_environment() {
        let hook = SessionEventHook {
            event: SessionEvent::SessionStart,
            action: HookAction::SetEnv {
                key: "TEST_CONTINUATION".into(),
                value: "secret-env-sentinel".into(),
            },
            timeout_secs: 10,
            is_async: false,
            priority: 0,
            once: true,
            condition: None,
        };
        let registry = SessionEventHookRegistry::new(vec![hook.clone()]);
        let output =
            evaluate_session_hooks(&registry, SessionEvent::SessionStart, "test", None).await;
        assert_eq!(output.env_vars[0].1, "secret-env-sentinel");
        // Merely producing output does not mean it was applied.
        assert!(registry.capture_continuation().is_ok());
        registry.mark_once_fired(registry.matching(SessionEvent::SessionStart)[0]);
        let wire = serde_json::to_string(&registry.capture_continuation().unwrap()).unwrap();
        assert!(!wire.contains("secret-env-sentinel"));
        let mut restored = SessionEventHookRegistry::new(vec![hook]);
        restored
            .restore_continuation(serde_json::from_str(&wire).unwrap())
            .unwrap();
        assert!(
            evaluate_session_hooks(&restored, SessionEvent::SessionStart, "test", None)
                .await
                .env_vars
                .is_empty()
        );
        registry.note_environment_applied();
        let unavailable = HookContinuation::capture(&ToolEventHookRegistry::default(), &registry);
        assert_eq!(
            unavailable,
            HookContinuation::Unavailable {
                reason: HookContinuationError::EnvironmentReconstructionRequired
            }
        );
        assert!(
            !serde_json::to_string(&unavailable)
                .unwrap()
                .contains("secret-env-sentinel")
        );
    }

    // ── Skill lifecycle hook tests ──────────────────────────────────────

    #[test]
    fn hooks_empty_check() {
        let h = SkillHooks::default();
        assert!(h.is_empty());

        let h = SkillHooks {
            pre_invoke: vec![HookAction::Shell {
                command: "echo test".into(),
            }],
            ..Default::default()
        };
        assert!(!h.is_empty());
    }

    #[test]
    fn hook_action_serde_roundtrip() {
        let actions = vec![
            HookAction::Shell {
                command: "echo hello".into(),
            },
            HookAction::SetEnv {
                key: "FOO".into(),
                value: "bar".into(),
            },
            HookAction::Custom {
                id: "my-hook".into(),
                config: Some(serde_json::json!({"key": "value"})),
            },
        ];

        let json = serde_json::to_string(&actions).unwrap();
        let parsed: Vec<HookAction> = serde_json::from_str(&json).unwrap();
        assert_eq!(actions, parsed);
    }

    #[test]
    fn hooks_all_phases_non_empty() {
        let h = SkillHooks {
            pre_invoke: vec![HookAction::Shell {
                command: "before".into(),
            }],
            post_invoke: vec![HookAction::SetEnv {
                key: "K".into(),
                value: "V".into(),
            }],
            on_error: vec![HookAction::Custom {
                id: "cleanup".into(),
                config: None,
            }],
        };
        assert!(!h.is_empty());
    }

    #[test]
    fn hooks_only_on_error_non_empty() {
        let h = SkillHooks {
            on_error: vec![HookAction::Shell {
                command: "notify".into(),
            }],
            ..Default::default()
        };
        assert!(!h.is_empty());
    }

    #[test]
    fn hook_action_shell_deserialize_from_json() {
        let json = r#"{"type": "shell", "command": "echo test"}"#;
        let action: HookAction = serde_json::from_str(json).unwrap();
        assert_eq!(
            action,
            HookAction::Shell {
                command: "echo test".into()
            }
        );
    }

    #[test]
    fn hook_action_set_env_deserialize_from_json() {
        let json = r#"{"type": "set_env", "key": "PATH", "value": "/usr/bin"}"#;
        let action: HookAction = serde_json::from_str(json).unwrap();
        assert_eq!(
            action,
            HookAction::SetEnv {
                key: "PATH".into(),
                value: "/usr/bin".into()
            }
        );
    }

    #[test]
    fn hook_action_custom_no_config() {
        let json = r#"{"type": "custom", "id": "webhook"}"#;
        let action: HookAction = serde_json::from_str(json).unwrap();
        assert_eq!(
            action,
            HookAction::Custom {
                id: "webhook".into(),
                config: None
            }
        );
    }

    #[test]
    fn skill_hooks_yaml_roundtrip() {
        let hooks = SkillHooks {
            pre_invoke: vec![
                HookAction::Shell {
                    command: "make lint".into(),
                },
                HookAction::SetEnv {
                    key: "SKILL_ACTIVE".into(),
                    value: "1".into(),
                },
            ],
            post_invoke: vec![HookAction::Shell {
                command: "echo done".into(),
            }],
            on_error: vec![],
        };

        let yaml = serde_yaml_ng::to_string(&hooks).unwrap();
        let parsed: SkillHooks = serde_yaml_ng::from_str(&yaml).unwrap();
        assert_eq!(hooks, parsed);
    }

    // ── Glob matching tests ─────────────────────────────────────────────

    #[test]
    fn glob_matching() {
        for (pattern, text, expect) in [
            // exact match
            ("bash", "bash", true),
            ("bash", "read_file", false),
            // wildcard star
            ("read_*", "read_file", true),
            ("read_*", "read_dir", true),
            ("read_*", "write_file", false),
            // wildcard question
            ("git_?", "git_a", true),
            ("git_?", "git_ab", false),
            // star matches all
            ("*", "anything", true),
            ("*", "", true),
            // complex patterns
            ("*file*", "read_file_contents", true),
            ("tool_*_*", "tool_read_file", true),
            ("tool_*_*", "tool_status", false),
        ] {
            assert_eq!(
                glob_match(pattern, text),
                expect,
                "glob_match({pattern:?}, {text:?}) should be {expect}"
            );
        }
    }

    // ── Tool event hook tests ───────────────────────────────────────────

    #[test]
    fn tool_event_hook_matches_exact() {
        let hook = ToolEventHook {
            event: ToolEventKind::PreToolUse,
            matcher: "bash".into(),
            action: HookAction::Shell {
                command: "check".into(),
            },
            timeout_secs: 10,
            is_async: false,
            condition: None,
            once: false,
            priority: 0,
        };
        assert!(hook.matches_tool("bash"));
        assert!(!hook.matches_tool("read_file"));
    }

    #[test]
    fn tool_event_hook_matches_glob() {
        let hook = ToolEventHook {
            event: ToolEventKind::PostToolUse,
            matcher: "write_*".into(),
            action: HookAction::Shell {
                command: "lint".into(),
            },
            timeout_secs: 10,
            is_async: false,
            condition: None,
            once: false,
            priority: 0,
        };
        assert!(hook.matches_tool("write_file"));
        assert!(hook.matches_tool("write_new_file"));
        assert!(!hook.matches_tool("read_file"));
    }

    #[test]
    fn tool_event_hook_empty_matcher_matches_all() {
        let hook = ToolEventHook {
            event: ToolEventKind::PreToolUse,
            matcher: String::new(),
            action: HookAction::Shell {
                command: "log".into(),
            },
            timeout_secs: 10,
            is_async: false,
            condition: None,
            once: false,
            priority: 0,
        };
        assert!(hook.matches_tool("bash"));
        assert!(hook.matches_tool("read_file"));
    }

    #[test]
    fn tool_event_hook_serde_roundtrip() {
        let hook = ToolEventHook {
            event: ToolEventKind::PreToolUse,
            matcher: "bash".into(),
            action: HookAction::Shell {
                command: "echo pre".into(),
            },
            timeout_secs: 5,
            is_async: false,
            condition: None,
            once: false,
            priority: 0,
        };
        let json = serde_json::to_string(&hook).unwrap();
        let parsed: ToolEventHook = serde_json::from_str(&json).unwrap();
        assert_eq!(hook, parsed);
    }

    #[test]
    fn registry_matching_filters_by_event_and_tool() {
        let registry = ToolEventHookRegistry::new(vec![
            ToolEventHook {
                event: ToolEventKind::PreToolUse,
                matcher: "bash".into(),
                action: HookAction::Shell {
                    command: "pre-bash".into(),
                },
                timeout_secs: 10,
                is_async: false,
                condition: None,
                once: false,
                priority: 0,
            },
            ToolEventHook {
                event: ToolEventKind::PostToolUse,
                matcher: "bash".into(),
                action: HookAction::Shell {
                    command: "post-bash".into(),
                },
                timeout_secs: 10,
                is_async: false,
                condition: None,
                once: false,
                priority: 0,
            },
            ToolEventHook {
                event: ToolEventKind::PreToolUse,
                matcher: "read_*".into(),
                action: HookAction::Shell {
                    command: "pre-read".into(),
                },
                timeout_secs: 10,
                is_async: false,
                condition: None,
                once: false,
                priority: 0,
            },
        ]);
        assert_eq!(registry.len(), 3);

        let pre_bash = registry.matching(ToolEventKind::PreToolUse, "bash");
        assert_eq!(pre_bash.len(), 1);
        assert_eq!(
            pre_bash[0].action,
            HookAction::Shell {
                command: "pre-bash".into()
            }
        );

        let post_bash = registry.matching(ToolEventKind::PostToolUse, "bash");
        assert_eq!(post_bash.len(), 1);

        let pre_read = registry.matching(ToolEventKind::PreToolUse, "read_file");
        assert_eq!(pre_read.len(), 1);

        let pre_write = registry.matching(ToolEventKind::PreToolUse, "write_file");
        assert!(pre_write.is_empty());
    }

    #[test]
    fn registry_empty_returns_no_matches() {
        let registry = ToolEventHookRegistry::default();
        assert!(registry.is_empty());
        assert!(
            registry
                .matching(ToolEventKind::PreToolUse, "bash")
                .is_empty()
        );
    }

    #[test]
    fn pre_tool_decision_variants() {
        let allow = PreToolDecision::Allow;
        let ctx = PreToolDecision::AllowWithContext("extra info".into());
        let block = PreToolDecision::Block("denied".into());

        assert_eq!(allow, PreToolDecision::Allow);
        assert_eq!(ctx, PreToolDecision::AllowWithContext("extra info".into()));
        assert_eq!(block, PreToolDecision::Block("denied".into()));
    }

    // ── E2E: full hook pipeline ─────────────────────────────────────────

    #[test]
    fn e2e_hooks_json_config_to_registry_to_decisions() {
        // Simulates the full hook lifecycle:
        // 1. Load hooks from JSON config
        // 2. Build registry
        // 3. Match against tool calls
        // 4. Produce pre-tool decisions

        // Step 1: Parse hook config from JSON (as would come from .astra/hooks.json)
        let config_json = r#"[
            {
                "event": "pre_tool_use",
                "matcher": "bash",
                "action": {"type": "shell", "command": "echo 'checking bash command'"},
                "timeout_secs": 5
            },
            {
                "event": "post_tool_use",
                "matcher": "write_*",
                "action": {"type": "shell", "command": "make lint"},
                "timeout_secs": 30
            },
            {
                "event": "pre_tool_use",
                "matcher": "*",
                "action": {"type": "custom", "id": "audit_log"},
                "timeout_secs": 2
            }
        ]"#;
        let hooks: Vec<ToolEventHook> = serde_json::from_str(config_json).unwrap();
        assert_eq!(hooks.len(), 3);

        // Step 2: Build registry
        let registry = ToolEventHookRegistry::new(hooks);
        assert_eq!(registry.len(), 3);

        // Step 3: Match against various tool calls
        // bash: should match both the "bash" hook and the "*" hook
        let pre_bash = registry.matching(ToolEventKind::PreToolUse, "bash");
        assert_eq!(pre_bash.len(), 2);
        assert_eq!(pre_bash[0].matcher, "bash");
        assert_eq!(pre_bash[1].matcher, "*");

        // write_file: should match post_tool_use "write_*" and pre_tool_use "*"
        let post_write = registry.matching(ToolEventKind::PostToolUse, "write_file");
        assert_eq!(post_write.len(), 1);
        assert_eq!(post_write[0].matcher, "write_*");

        let pre_write = registry.matching(ToolEventKind::PreToolUse, "write_file");
        assert_eq!(pre_write.len(), 1); // only the "*" catch-all
        assert_eq!(pre_write[0].matcher, "*");

        // read_file: only the catch-all "*" for pre_tool_use
        let pre_read = registry.matching(ToolEventKind::PreToolUse, "read_file");
        assert_eq!(pre_read.len(), 1);

        // no post_tool_use hooks for read_file
        let post_read = registry.matching(ToolEventKind::PostToolUse, "read_file");
        assert!(post_read.is_empty());

        // Step 4: Verify decision flow
        // Simulate: a pre-tool hook returns "block" for dangerous bash command
        let bash_hooks = registry.matching(ToolEventKind::PreToolUse, "bash");
        let first_hook = bash_hooks[0];
        match &first_hook.action {
            HookAction::Shell { command } => {
                assert!(command.contains("checking bash"));
                // In a real system: run the shell command, parse its JSON output
                // to get allow/block decision. Here we verify the config is correct.
            }
            _ => panic!("expected shell action"),
        }

        // The catch-all audit hook should be a Custom action
        let audit_hook = bash_hooks[1];
        match &audit_hook.action {
            HookAction::Custom { id, .. } => assert_eq!(id, "audit_log"),
            _ => panic!("expected custom action"),
        }
    }

    #[test]
    fn e2e_hooks_yaml_config_roundtrip() {
        let hooks = vec![
            ToolEventHook {
                event: ToolEventKind::PreToolUse,
                matcher: "bash".into(),
                action: HookAction::Shell {
                    command: "validate-command.sh".into(),
                },
                timeout_secs: 10,
                is_async: false,
                condition: None,
                once: false,
                priority: 0,
            },
            ToolEventHook {
                event: ToolEventKind::PostToolUse,
                matcher: "write_*".into(),
                action: HookAction::Shell {
                    command: "run-linter.sh".into(),
                },
                timeout_secs: 30,
                is_async: false,
                condition: None,
                once: false,
                priority: 0,
            },
        ];

        // Roundtrip through YAML (skill frontmatter format)
        let yaml = serde_yaml_ng::to_string(&hooks).unwrap();
        let parsed: Vec<ToolEventHook> = serde_yaml_ng::from_str(&yaml).unwrap();
        assert_eq!(hooks, parsed);

        // Roundtrip through JSON (project config format)
        let json = serde_json::to_string_pretty(&hooks).unwrap();
        let parsed: Vec<ToolEventHook> = serde_json::from_str(&json).unwrap();
        assert_eq!(hooks, parsed);
    }

    #[test]
    fn e2e_multiple_matchers_priority_order() {
        // Hooks are evaluated in config order — most specific first, catch-all last
        let registry = ToolEventHookRegistry::new(vec![
            ToolEventHook {
                event: ToolEventKind::PreToolUse,
                matcher: "bash".into(),
                action: HookAction::Shell {
                    command: "specific-bash-check".into(),
                },
                timeout_secs: 5,
                is_async: false,
                condition: None,
                once: false,
                priority: 0,
            },
            ToolEventHook {
                event: ToolEventKind::PreToolUse,
                matcher: "bas*".into(),
                action: HookAction::Shell {
                    command: "glob-bash-check".into(),
                },
                timeout_secs: 5,
                is_async: false,
                condition: None,
                once: false,
                priority: 0,
            },
            ToolEventHook {
                event: ToolEventKind::PreToolUse,
                matcher: "*".into(),
                action: HookAction::Shell {
                    command: "catch-all".into(),
                },
                timeout_secs: 5,
                is_async: false,
                condition: None,
                once: false,
                priority: 0,
            },
        ]);

        let matches = registry.matching(ToolEventKind::PreToolUse, "bash");
        assert_eq!(matches.len(), 3);
        // Order preserved from config
        match &matches[0].action {
            HookAction::Shell { command } => assert_eq!(command, "specific-bash-check"),
            _ => panic!(),
        }
        match &matches[1].action {
            HookAction::Shell { command } => assert_eq!(command, "glob-bash-check"),
            _ => panic!(),
        }
        match &matches[2].action {
            HookAction::Shell { command } => assert_eq!(command, "catch-all"),
            _ => panic!(),
        }
    }

    // ── E2E: async hook execution with real shell commands ──────────

    #[tokio::test]
    async fn e2e_pre_hook_shell_allow() {
        let registry = ToolEventHookRegistry::new(vec![ToolEventHook {
            event: ToolEventKind::PreToolUse,
            matcher: "bash".into(),
            action: HookAction::Shell {
                command: r#"echo '{"decision": "allow"}'"#.into(),
            },
            timeout_secs: 5,
            is_async: false,
            condition: None,
            once: false,
            priority: 0,
        }]);

        let decision = evaluate_pre_tool_hooks(&registry, "bash", &serde_json::json!({})).await;
        assert_eq!(decision, PreToolDecision::Allow);
    }

    #[tokio::test]
    async fn e2e_pre_hook_shell_block() {
        let registry = ToolEventHookRegistry::new(vec![ToolEventHook {
            event: ToolEventKind::PreToolUse,
            matcher: "bash".into(),
            action: HookAction::Shell {
                command: r#"echo '{"decision": "block", "reason": "rm -rf detected"}'"#.into(),
            },
            timeout_secs: 5,
            is_async: false,
            condition: None,
            once: false,
            priority: 0,
        }]);

        let decision = evaluate_pre_tool_hooks(&registry, "bash", &serde_json::json!({})).await;
        assert_eq!(decision, PreToolDecision::Block("rm -rf detected".into()));
    }

    #[tokio::test]
    async fn e2e_pre_hook_unsafe_shell_command_is_blocked_by_policy() {
        let registry = ToolEventHookRegistry::new(vec![ToolEventHook {
            event: ToolEventKind::PreToolUse,
            matcher: "bash".into(),
            action: HookAction::Shell {
                command: "sudo rm -rf /".into(),
            },
            timeout_secs: 5,
            is_async: false,
            condition: None,
            once: false,
            priority: 0,
        }]);

        let decision = evaluate_pre_tool_hooks(&registry, "bash", &serde_json::json!({})).await;
        match decision {
            PreToolDecision::Block(reason) => {
                assert!(reason.contains(SHELL_HOOK_POLICY_PREFIX));
                assert!(reason.contains("privilege escalation"));
                assert!(reason.contains("destructive command"));
            }
            other => panic!("expected policy block, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn e2e_pre_hook_shell_allow_with_context() {
        let registry = ToolEventHookRegistry::new(vec![ToolEventHook {
            event: ToolEventKind::PreToolUse,
            matcher: "*".into(),
            action: HookAction::Shell {
                command:
                    r#"echo '{"decision": "allow_with_context", "context": "hook injected info"}'"#
                        .into(),
            },
            timeout_secs: 5,
            is_async: false,
            condition: None,
            once: false,
            priority: 0,
        }]);

        let decision =
            evaluate_pre_tool_hooks(&registry, "read_file", &serde_json::json!({})).await;
        assert_eq!(
            decision,
            PreToolDecision::AllowWithContext("hook injected info".into())
        );
    }

    #[tokio::test]
    async fn e2e_pre_hook_shell_exit_nonzero_blocks() {
        let registry = ToolEventHookRegistry::new(vec![ToolEventHook {
            event: ToolEventKind::PreToolUse,
            matcher: "bash".into(),
            action: HookAction::Shell {
                command: "exit 1".into(),
            },
            timeout_secs: 5,
            is_async: false,
            condition: None,
            once: false,
            priority: 0,
        }]);

        let decision = evaluate_pre_tool_hooks(&registry, "bash", &serde_json::json!({})).await;
        match decision {
            PreToolDecision::Block(reason) => assert!(reason.contains("exited with status")),
            _ => panic!("expected Block, got {:?}", decision),
        }
    }

    #[tokio::test]
    async fn e2e_pre_hook_non_json_stdout_blocks() {
        let registry = ToolEventHookRegistry::new(vec![ToolEventHook {
            event: ToolEventKind::PreToolUse,
            matcher: "bash".into(),
            action: HookAction::Shell {
                command: "echo definitely-not-json".into(),
            },
            timeout_secs: 5,
            is_async: false,
            condition: None,
            once: false,
            priority: 0,
        }]);

        let decision = evaluate_pre_tool_hooks(&registry, "bash", &serde_json::json!({})).await;
        match decision {
            PreToolDecision::Block(reason) => assert!(reason.contains("not JSON")),
            _ => panic!("expected Block, got {:?}", decision),
        }
    }

    #[tokio::test]
    async fn e2e_pre_hook_operational_failures_trip_circuit_breaker() {
        let registry = ToolEventHookRegistry::new(vec![ToolEventHook {
            event: ToolEventKind::PreToolUse,
            matcher: "bash".into(),
            action: HookAction::Shell {
                command: "echo definitely-not-json".into(),
            },
            timeout_secs: 5,
            is_async: false,
            condition: None,
            once: false,
            priority: 0,
        }]);

        for _ in 0..(TOOL_HOOK_CONSECUTIVE_FAILURE_LIMIT - 1) {
            let decision = evaluate_pre_tool_hooks(&registry, "bash", &serde_json::json!({})).await;
            match decision {
                PreToolDecision::Block(reason) => assert!(reason.contains("not JSON")),
                _ => panic!("expected Block before circuit opens, got {:?}", decision),
            }
        }

        let decision = evaluate_pre_tool_hooks(&registry, "bash", &serde_json::json!({})).await;
        assert_eq!(
            decision,
            PreToolDecision::Allow,
            "failing hooks should fail open after the circuit breaker trips"
        );

        for _ in 0..TOOL_HOOK_CIRCUIT_BREAKER_SKIP_MATCHES {
            let decision = evaluate_pre_tool_hooks(&registry, "bash", &serde_json::json!({})).await;
            assert_eq!(decision, PreToolDecision::Allow);
        }

        let retried = evaluate_pre_tool_hooks(&registry, "bash", &serde_json::json!({})).await;
        match retried {
            PreToolDecision::Block(reason) => assert!(reason.contains("not JSON")),
            _ => panic!("expected breaker to retry the hook after suppression window"),
        }
    }

    #[tokio::test]
    async fn e2e_pre_hook_policy_blocks_do_not_trip_circuit_breaker() {
        let registry = ToolEventHookRegistry::new(vec![ToolEventHook {
            event: ToolEventKind::PreToolUse,
            matcher: "bash".into(),
            action: HookAction::Shell {
                command: r#"echo '{"decision": "block", "reason": "still blocked"}'"#.into(),
            },
            timeout_secs: 5,
            is_async: false,
            condition: None,
            once: false,
            priority: 0,
        }]);

        for _ in 0..(TOOL_HOOK_CONSECUTIVE_FAILURE_LIMIT + 1) {
            let decision = evaluate_pre_tool_hooks(&registry, "bash", &serde_json::json!({})).await;
            assert_eq!(decision, PreToolDecision::Block("still blocked".into()));
        }
    }

    #[tokio::test]
    async fn e2e_pre_hook_no_match_allows() {
        let registry = ToolEventHookRegistry::new(vec![ToolEventHook {
            event: ToolEventKind::PreToolUse,
            matcher: "bash".into(),
            action: HookAction::Shell {
                command: r#"echo '{"decision": "block", "reason": "nope"}'"#.into(),
            },
            timeout_secs: 5,
            is_async: false,
            condition: None,
            once: false,
            priority: 0,
        }]);

        let decision =
            evaluate_pre_tool_hooks(&registry, "read_file", &serde_json::json!({})).await;
        assert_eq!(decision, PreToolDecision::Allow);
    }

    #[tokio::test]
    async fn e2e_pre_hook_reads_tool_input() {
        let registry = ToolEventHookRegistry::new(vec![ToolEventHook {
            event: ToolEventKind::PreToolUse,
            matcher: "*".into(),
            action: HookAction::Shell {
                command: r#"IFS= read -r input; case "$input" in *'"tool_name":"write_file"'*) echo '{"decision":"block","reason":"writes blocked"}' ;; *) echo '{"decision":"allow"}' ;; esac"#.into(),
            },
            timeout_secs: 5,
        is_async: false,
        condition: None,
        once: false,
        priority: 0,
        }]);

        let allow = evaluate_pre_tool_hooks(&registry, "read_file", &serde_json::json!({})).await;
        assert_eq!(allow, PreToolDecision::Allow);

        let block = evaluate_pre_tool_hooks(&registry, "write_file", &serde_json::json!({})).await;
        assert_eq!(block, PreToolDecision::Block("writes blocked".into()));
    }

    #[tokio::test]
    async fn e2e_post_hook_shell_modifies_output() {
        let registry = ToolEventHookRegistry::new(vec![ToolEventHook {
            event: ToolEventKind::PostToolUse,
            matcher: "bash".into(),
            action: HookAction::Shell {
                command: r#"echo '{"output": "modified output"}'"#.into(),
            },
            timeout_secs: 5,
            is_async: false,
            condition: None,
            once: false,
            priority: 0,
        }]);

        let result =
            evaluate_post_tool_hooks(&registry, "bash", &serde_json::json!({}), "original output")
                .await;
        assert_eq!(result, Some("modified output".into()));
    }

    #[tokio::test]
    async fn e2e_post_hook_shell_no_modification() {
        let registry = ToolEventHookRegistry::new(vec![ToolEventHook {
            event: ToolEventKind::PostToolUse,
            matcher: "bash".into(),
            action: HookAction::Shell {
                command: r#"echo '{}'"#.into(),
            },
            timeout_secs: 5,
            is_async: false,
            condition: None,
            once: false,
            priority: 0,
        }]);

        let result =
            evaluate_post_tool_hooks(&registry, "bash", &serde_json::json!({}), "original output")
                .await;
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn e2e_post_hook_unsafe_shell_command_is_blocked_by_policy() {
        let registry = ToolEventHookRegistry::new(vec![ToolEventHook {
            event: ToolEventKind::PostToolUse,
            matcher: "bash".into(),
            action: HookAction::Shell {
                command: "cat ~/.ssh/id_rsa".into(),
            },
            timeout_secs: 5,
            is_async: false,
            condition: None,
            once: false,
            priority: 0,
        }]);

        let result =
            evaluate_post_tool_hooks(&registry, "bash", &serde_json::json!({}), "original output")
                .await;
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn e2e_post_custom_hook_invalid_contract_trips_circuit_breaker() {
        let hit_dir = tempfile::tempdir().unwrap();
        let hit_log = hit_dir.path().join("hit.log");
        let command = format!(
            "cd {} && printf 'definitely-not-json'; printf 'hit\\n' >> hit.log",
            hit_dir.path().display()
        );
        let registry = ToolEventHookRegistry::new(vec![ToolEventHook {
            event: ToolEventKind::PostToolUse,
            matcher: "bash".into(),
            action: HookAction::Custom {
                id: "custom-post".into(),
                config: Some(serde_json::json!({ "command": command })),
            },
            timeout_secs: 5,
            is_async: false,
            condition: None,
            once: false,
            priority: 0,
        }]);

        let count_hits = || {
            std::fs::read_to_string(&hit_log)
                .unwrap_or_default()
                .lines()
                .count()
        };

        for expected_hits in 1..=TOOL_HOOK_CONSECUTIVE_FAILURE_LIMIT as usize {
            let result =
                evaluate_post_tool_hooks(&registry, "bash", &serde_json::json!({}), "original")
                    .await;
            assert!(result.is_none());
            assert_eq!(count_hits(), expected_hits);
        }

        for _ in 0..TOOL_HOOK_CIRCUIT_BREAKER_SKIP_MATCHES {
            let result =
                evaluate_post_tool_hooks(&registry, "bash", &serde_json::json!({}), "original")
                    .await;
            assert!(result.is_none());
        }
        assert_eq!(count_hits(), TOOL_HOOK_CONSECUTIVE_FAILURE_LIMIT as usize);

        let retried =
            evaluate_post_tool_hooks(&registry, "bash", &serde_json::json!({}), "original").await;
        assert!(retried.is_none());
        assert_eq!(
            count_hits(),
            TOOL_HOOK_CONSECUTIVE_FAILURE_LIMIT as usize + 1
        );
    }

    #[tokio::test]
    async fn e2e_pre_hook_empty_registry_allows() {
        let registry = ToolEventHookRegistry::default();
        let decision = evaluate_pre_tool_hooks(&registry, "bash", &serde_json::json!({})).await;
        assert_eq!(decision, PreToolDecision::Allow);
    }

    #[tokio::test]
    async fn e2e_pre_hook_empty_output_allows() {
        let registry = ToolEventHookRegistry::new(vec![ToolEventHook {
            event: ToolEventKind::PreToolUse,
            matcher: "*".into(),
            action: HookAction::Shell {
                command: "true".into(),
            },
            timeout_secs: 5,
            is_async: false,
            condition: None,
            once: false,
            priority: 0,
        }]);

        let decision = evaluate_pre_tool_hooks(&registry, "bash", &serde_json::json!({})).await;
        assert_eq!(decision, PreToolDecision::Allow);
    }

    #[tokio::test]
    async fn e2e_pre_hook_multiple_context_accumulates() {
        let registry = ToolEventHookRegistry::new(vec![
            ToolEventHook {
                event: ToolEventKind::PreToolUse,
                matcher: "*".into(),
                action: HookAction::Shell {
                    command: r#"echo '{"decision":"allow_with_context","context":"hook1 info"}'"#
                        .into(),
                },
                timeout_secs: 5,
                is_async: false,
                condition: None,
                once: false,
                priority: 0,
            },
            ToolEventHook {
                event: ToolEventKind::PreToolUse,
                matcher: "*".into(),
                action: HookAction::Shell {
                    command: r#"echo '{"decision":"allow_with_context","context":"hook2 info"}'"#
                        .into(),
                },
                timeout_secs: 5,
                is_async: false,
                condition: None,
                once: false,
                priority: 0,
            },
        ]);

        let decision = evaluate_pre_tool_hooks(&registry, "bash", &serde_json::json!({})).await;
        match decision {
            PreToolDecision::AllowWithContext(ctx) => {
                assert!(ctx.contains("hook1 info"));
                assert!(ctx.contains("hook2 info"));
            }
            _ => panic!("expected AllowWithContext, got {:?}", decision),
        }
    }

    // ── Config loading tests ────────────────────────────────────────

    #[test]
    fn hook_config_matcher_typo_never_broadens_to_all_tools() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join(".astra")).unwrap();
        std::fs::write(dir.path().join(".astra/hooks.json"), r#"{"hooks":[{"event":"pre_tool_use","matchr":"bash","action":{"type":"shell","command":"echo safe"}}]}"#).unwrap();
        let (tools, sessions) = load_all_hooks(dir.path());
        assert!(
            tools
                .matching(ToolEventKind::PreToolUse, "read_file")
                .is_empty(),
            "a misspelled matcher must not activate on unrelated tools"
        );
        assert!(tools.is_empty() && sessions.is_empty());
        assert_eq!(tools.take_config_diagnostics().len(), 1);
    }

    #[test]
    fn hook_config_unknown_fields_reject_the_whole_first_readable_file() {
        let tool = serde_json::json!({"event":"pre_tool_use", "action":{"type":"shell", "command":"echo command-secret"}});
        let session = serde_json::json!({"event":"session_start", "action":{"type":"set_env", "key":"UNUSED", "value":"env-secret"}});
        let valid = serde_json::json!({"hooks":[tool.clone()], "session_hooks":[session.clone()]});
        let mut cases = Vec::new();
        let mut top = valid.clone();
        top["unknown-secret\nforged warning"] = serde_json::json!("value-secret");
        cases.push((top, "$"));
        for (collection, definition) in [("hooks", &tool), ("session_hooks", &session)] {
            let mut typo = valid.clone();
            typo[collection][0][if collection == "hooks" {
                "matchr"
            } else {
                "onec"
            }] = serde_json::json!("field-secret");
            cases.push((typo, collection));
            for action in [
                serde_json::json!({"type":"shell", "command":"echo command-secret", "commmand":"typo-secret"}),
                serde_json::json!({"type":"set_env", "key":"UNUSED", "value":"env-secret", "vaule":"typo-secret"}),
                serde_json::json!({"type":"http", "url":"https://invalid.example/url-secret", "headers":{}, "header":"typo-secret"}),
                serde_json::json!({"type":"custom", "id":"id-secret", "config":{}, "confg":"typo-secret"}),
            ] {
                let mut invalid = valid.clone();
                let mut hook = definition.clone();
                hook["action"] = action;
                invalid[collection].as_array_mut().unwrap().push(hook);
                cases.push((invalid, collection));
            }
        }
        for (index, name) in HOOK_CONFIG_CANDIDATES.iter().copied().enumerate() {
            for (value, field_prefix) in &cases {
                let dir = tempfile::tempdir().unwrap();
                let astra = dir.path().join(".astra");
                std::fs::create_dir(&astra).unwrap();
                for candidate in &HOOK_CONFIG_CANDIDATES[index..] {
                    let value = if *candidate == name { value } else { &valid };
                    let content = if candidate.ends_with("json") {
                        value.to_string()
                    } else {
                        serde_yaml_ng::to_string(value).unwrap()
                    };
                    std::fs::write(astra.join(candidate), content).unwrap();
                }
                let (tools, sessions) = load_all_hooks(dir.path());
                assert!(tools.is_empty() && sessions.is_empty(), "{name}: {value}");
                let diagnostics = sessions.take_config_diagnostics();
                assert_eq!(diagnostics.len(), 1);
                let diagnostic = &diagnostics[0];
                assert_eq!(diagnostic.source, name);
                assert_eq!(
                    diagnostic.kind,
                    HookConfigDiagnosticKind::InvalidConfiguration
                );
                assert!(diagnostic.field.starts_with(field_prefix), "{diagnostic:?}");
                assert!(diagnostic.line.is_some_and(|line| line > 0));
                assert!(diagnostic.column.is_some());
                assert!(
                    diagnostic
                        .to_string()
                        .contains("lower-priority files are not used")
                );
                let output = format!("{diagnostic} {diagnostic:?}");
                for secret in [
                    "secret",
                    "forged warning",
                    "invalid.example",
                    "matchr",
                    "onec",
                ] {
                    assert!(!output.contains(secret), "{output}");
                }
                assert!(tools.take_config_diagnostics().is_empty());
            }
        }
    }

    #[test]
    fn hook_config_strict_fields_preserve_defaults_and_extension_maps() {
        for name in HOOK_CONFIG_CANDIDATES {
            let dir = tempfile::tempdir().unwrap();
            let astra = dir.path().join(".astra");
            std::fs::create_dir(&astra).unwrap();
            let value = serde_json::json!({"default_timeout_secs":27, "hooks":[
                {"event":"pre_tool_use", "action":{"type":"custom", "id":"extension", "config":{"matchr":"extension-owned", "nested":{"future":true}}}},
                {"event":"post_tool_use", "matcher":"read_*", "action":{"type":"http", "url":"https://invalid.example", "headers":{"X-Extension":"ok", "Authorization":"header-secret"}}}
            ], "session_hooks":[{"event":"session_start", "action":{"type":"set_env", "key":"UNUSED", "value":"unused"}}]});
            let content = if name.ends_with("json") {
                value.to_string()
            } else {
                serde_yaml_ng::to_string(&value).unwrap()
            };
            std::fs::write(astra.join(name), content).unwrap();
            let (tools, sessions) = load_all_hooks(dir.path());
            assert_eq!(tools.len(), 2);
            assert_eq!(sessions.len(), 1);
            assert!(tools.take_config_diagnostics().is_empty());
            let all = tools.matching(ToolEventKind::PreToolUse, "any_tool");
            assert_eq!(
                all.len(),
                1,
                "omitted matcher intentionally still matches all tools"
            );
            assert_eq!(all[0].timeout_secs, 27);
            assert!(!all[0].is_async && !all[0].once);
            assert_eq!(
                serde_json::to_value(&all[0].action).unwrap(),
                value["hooks"][0]["action"]
            );
            let http = tools.matching(ToolEventKind::PostToolUse, "read_file");
            assert_eq!(
                serde_json::to_value(&http[0].action).unwrap()["headers"],
                value["hooks"][1]["action"]["headers"]
            );
            assert!(
                tools
                    .matching(ToolEventKind::PostToolUse, "bash")
                    .is_empty()
            );
        }
    }

    #[test]
    fn hook_config_diagnostics_distinguish_missing_empty_and_malformed() {
        let dir = tempfile::tempdir().unwrap();
        let (tools, sessions) = load_all_hooks(dir.path());
        assert!(tools.is_empty() && sessions.is_empty());
        assert!(tools.take_config_diagnostics().is_empty());
        let astra = dir.path().join(".astra");
        std::fs::create_dir(&astra).unwrap();
        assert!(
            load_session_event_hooks(dir.path())
                .take_config_diagnostics()
                .is_empty()
        );

        for (name, valid, malformed) in [
            (
                "hooks.json",
                r#"{"hooks":[],"session_hooks":[]}"#,
                "{\n\"hooks\": [",
            ),
            ("hooks.yaml", "hooks: []\nsession_hooks: []\n", "hooks: [\n"),
            ("hooks.yml", "hooks: []\n", "hooks: [\n"),
        ] {
            let path = astra.join(name);
            std::fs::write(&path, valid).unwrap();
            assert!(
                load_tool_event_hooks(dir.path())
                    .take_config_diagnostics()
                    .is_empty()
            );
            std::fs::write(&path, malformed).unwrap();
            let (tools, sessions) = load_all_hooks(dir.path());
            assert!(tools.is_empty() && sessions.is_empty());
            let diagnostics = sessions.take_config_diagnostics();
            assert_eq!(diagnostics.len(), 1);
            assert_eq!(diagnostics[0].source, name);
            assert_eq!(
                diagnostics[0].kind,
                HookConfigDiagnosticKind::InvalidConfiguration
            );
            assert!(diagnostics[0].line.is_some_and(|line| line > 0));
            assert!(diagnostics[0].column.is_some());
            assert!(diagnostics[0].to_string().contains("No hooks loaded"));
            assert!(
                tools.take_config_diagnostics().is_empty(),
                "shared diagnostics must not duplicate"
            );
            std::fs::remove_file(path).unwrap();
        }
    }

    #[test]
    fn hook_config_diagnostics_preserve_precedence_and_atomic_parse_failure() {
        let dir = tempfile::tempdir().unwrap();
        let astra = dir.path().join(".astra");
        std::fs::create_dir(&astra).unwrap();
        let valid = serde_json::json!({"hooks": [{
            "event": "pre_tool_use", "action": {"type": "set_env", "key": "UNUSED", "value": "unused"}
        }]});
        std::fs::write(
            astra.join("hooks.yaml"),
            serde_yaml_ng::to_string(&valid).unwrap(),
        )
        .unwrap();
        std::fs::write(astra.join("hooks.yml"), "invalid: [").unwrap();
        let mut invalid = valid.clone();
        invalid["session_hooks"] = serde_json::json!([{
            "event": "unknown-event-secret", "action": {"type": "set_env", "key": "UNUSED", "value": "unused"}
        }]);
        std::fs::write(astra.join("hooks.json"), invalid.to_string()).unwrap();
        let (tools, sessions) = load_all_hooks(dir.path());
        assert!(
            tools.is_empty() && sessions.is_empty(),
            "do not load a partial config or fall back after a parse error"
        );
        let diagnostics = tools.take_config_diagnostics();
        assert_eq!(diagnostics.len(), 1);
        assert_eq!(diagnostics[0].source, "hooks.json");
        assert_eq!(diagnostics[0].field, "session_hooks[0].event");
        assert_eq!(diagnostics[0].kind, HookConfigDiagnosticKind::InvalidEvent);
        assert!(!format!("{diagnostics:?}").contains("unknown-event-secret"));

        std::fs::write(astra.join("hooks.json"), "{}").unwrap();
        let (tools, sessions) = load_all_hooks(dir.path());
        assert!(
            tools.is_empty() && sessions.is_empty(),
            "valid empty JSON still shadows YAML"
        );
        assert!(tools.take_config_diagnostics().is_empty());
        std::fs::remove_file(astra.join("hooks.json")).unwrap();
        let tools = load_tool_event_hooks(dir.path());
        assert_eq!(tools.len(), 1);
        assert!(
            tools.take_config_diagnostics().is_empty(),
            "lower-priority files are not parsed"
        );
    }

    #[test]
    fn hook_config_diagnostics_read_errors_fall_through() {
        let dir = tempfile::tempdir().unwrap();
        let astra = dir.path().join(".astra");
        std::fs::create_dir(&astra).unwrap();
        // Invalid UTF-8 is a deterministic read failure, including when tests run as root.
        std::fs::write(astra.join("hooks.json"), [0xff]).unwrap();
        std::fs::create_dir(astra.join("hooks.yaml")).unwrap();
        std::fs::write(astra.join("hooks.yml"), "session_hooks:\n  - event: session_end\n    action:\n      type: set_env\n      key: UNUSED\n      value: unused\n").unwrap();
        let (tools, sessions) = load_all_hooks(dir.path());
        assert!(tools.is_empty());
        assert_eq!(sessions.len(), 1);
        let diagnostics = tools.take_config_diagnostics();
        assert_eq!(diagnostics.len(), 2);
        assert_eq!(diagnostics[0].source, "hooks.json");
        assert_eq!(
            diagnostics[0].kind,
            HookConfigDiagnosticKind::Read(std::io::ErrorKind::InvalidData)
        );
        assert_eq!(diagnostics[1].source, "hooks.yaml");
        assert!(matches!(
            diagnostics[1].kind,
            HookConfigDiagnosticKind::Read(_)
        ));
        assert!(
            diagnostics
                .iter()
                .all(|d| d.to_string().contains("Trying the next candidate"))
        );
        assert!(sessions.take_config_diagnostics().is_empty());
    }

    #[test]
    fn hook_config_diagnostics_unknown_events_are_located_and_redacted() {
        for name in ["hooks.json", "hooks.yaml"] {
            for collection in ["hooks", "session_hooks"] {
                let dir = tempfile::tempdir().unwrap();
                let astra = dir.path().join(".astra");
                std::fs::create_dir(&astra).unwrap();
                let value = serde_json::json!({collection: [{
                    "event": "event-secret\nforged warning",
                    "action": {"type":"http", "url":"https://invalid.example/secret", "headers":{"Authorization":"header-secret"}}
                }]});
                let content = if name.ends_with("json") {
                    value.to_string()
                } else {
                    serde_yaml_ng::to_string(&value).unwrap()
                };
                std::fs::write(astra.join(name), content).unwrap();
                let (tools, sessions) = load_all_hooks(dir.path());
                assert!(tools.is_empty() && sessions.is_empty());
                let diagnostics = tools.take_config_diagnostics();
                assert_eq!(diagnostics.len(), 1);
                let diagnostic = &diagnostics[0];
                assert_eq!(diagnostic.kind, HookConfigDiagnosticKind::InvalidEvent);
                assert_eq!(diagnostic.field, format!("{collection}[0].event"));
                assert!(diagnostic.line.is_some());
                let output = format!("{diagnostic} {diagnostic:?}");
                for secret in [
                    "event-secret",
                    "forged warning",
                    "header-secret",
                    "invalid.example",
                ] {
                    assert!(!output.contains(secret));
                }
            }
        }
    }

    #[test]
    fn hook_config_diagnostics_do_not_enable_or_remove_dormant_events() {
        let events = [
            "session_start",
            "session_end",
            "user_prompt_submit",
            "pre_compact",
            "post_compact",
            "file_changed",
            "cwd_changed",
            "turn_start",
            "turn_end",
        ];
        for name in ["hooks.json", "hooks.yaml"] {
            let dir = tempfile::tempdir().unwrap();
            let astra = dir.path().join(".astra");
            std::fs::create_dir(&astra).unwrap();
            let value = serde_json::json!({"default_timeout_secs": 23, "session_hooks": events.iter().map(|event| serde_json::json!({
                "event":event, "action":{"type":"set_env","key":"UNUSED","value":"env-secret"}
            })).collect::<Vec<_>>()});
            let content = if name.ends_with("json") {
                value.to_string()
            } else {
                serde_yaml_ng::to_string(&value).unwrap()
            };
            std::fs::write(astra.join(name), content).unwrap();
            let mut sessions = load_session_event_hooks(dir.path());
            assert_eq!(sessions.len(), events.len());
            assert!(sessions.hooks.iter().all(|hook| hook.timeout_secs == 23));
            let continuation = sessions.capture_continuation().unwrap();
            sessions.disable_execution();
            let diagnostics = sessions.take_config_diagnostics();
            assert_eq!(diagnostics.len(), 7);
            for (index, diagnostic) in diagnostics.iter().enumerate() {
                assert_eq!(diagnostic.kind, HookConfigDiagnosticKind::UnsupportedEvent);
                assert_eq!(
                    diagnostic.field,
                    format!("session_hooks[{}].event", index + 2)
                );
                assert!(!format!("{diagnostic:?} {diagnostic}").contains("env-secret"));
            }
            assert_eq!(sessions.capture_continuation().unwrap(), continuation);
            assert!(sessions.take_config_diagnostics().is_empty());
        }
    }

    #[test]
    fn hook_config_diagnostics_schema_errors_never_echo_payloads() {
        let cases = [
            (
                serde_json::json!({"hooks":[{"event":"pre_tool_use", "timeout_secs":"timeout-secret", "action":{"type":"shell","command":"command-secret"}}]}),
                "hooks[0].timeout_secs",
            ),
            (
                serde_json::json!({"hooks":[{"event":"pre_tool_use", "action":{"type":"shell","command":{"secret-key":"command-secret"}}}]}),
                "hooks[0].action",
            ),
            (
                serde_json::json!({"session_hooks":[{"event":"session_start", "action":{"type":"http","url":"url-secret","headers":{"header-secret":{"secret-key":"secret-value"}}}}]}),
                "session_hooks[0].action",
            ),
            (
                serde_json::json!({"session_hooks":[{"event":"session_start", "action":{"type":"set_env","key":"env-secret","value":[]}}]}),
                "session_hooks[0].action",
            ),
        ];
        for name in ["hooks.json", "hooks.yaml"] {
            for (value, field_prefix) in &cases {
                let dir = tempfile::tempdir().unwrap();
                let astra = dir.path().join(".astra");
                std::fs::create_dir(&astra).unwrap();
                let content = if name.ends_with("json") {
                    value.to_string()
                } else {
                    serde_yaml_ng::to_string(value).unwrap()
                };
                std::fs::write(astra.join(name), content).unwrap();
                let (tools, sessions) = load_all_hooks(dir.path());
                assert!(tools.is_empty() && sessions.is_empty());
                let diagnostics = sessions.take_config_diagnostics();
                assert_eq!(diagnostics.len(), 1);
                assert!(
                    diagnostics[0].field.starts_with(field_prefix),
                    "{:?}",
                    diagnostics[0]
                );
                assert!(!format!("{:?} {}", diagnostics[0], diagnostics[0]).contains("secret"));
            }
        }
    }

    #[test]
    fn hook_config_diagnostics_rejected_commands_preserve_partial_success() {
        let dir = tempfile::tempdir().unwrap();
        let astra = dir.path().join(".astra");
        std::fs::create_dir(&astra).unwrap();
        std::fs::write(astra.join("hooks.json"), r#"{
            "hooks":[
                {"event":"pre_tool_use","action":{"type":"set_env","key":"UNUSED","value":"unused"}},
                {"event":"post_tool_use","action":{"type":"shell","command":"sudo command-secret"}}
            ],
            "session_hooks":[
                {"event":"session_start","action":{"type":"shell","command":"sudo other-secret"}},
                {"event":"session_end","action":{"type":"set_env","key":"UNUSED","value":"unused"}}
            ]
        }"#).unwrap();
        let (tools, sessions) = load_all_hooks(dir.path());
        assert_eq!(tools.len(), 1);
        assert_eq!(sessions.len(), 1);
        let diagnostics = sessions.take_config_diagnostics();
        assert_eq!(diagnostics.len(), 2);
        assert_eq!(diagnostics[0].field, "hooks[1].action.command");
        assert_eq!(diagnostics[1].field, "session_hooks[0].action.command");
        assert!(
            diagnostics
                .iter()
                .all(|d| d.kind == HookConfigDiagnosticKind::RejectedShell)
        );
        assert!(!format!("{diagnostics:?}").contains("secret"));
    }

    #[test]
    fn hook_config_diagnostics_report_exact_parser_locations() {
        for (name, content, line, column) in [
            (
                "hooks.json",
                "{\n\"hooks\": [\n{\"event\":\"unknown\"}\n]\n}",
                3,
                18,
            ),
            ("hooks.yaml", "hooks:\n  - event: unknown\n", 2, 12),
        ] {
            let dir = tempfile::tempdir().unwrap();
            std::fs::create_dir(dir.path().join(".astra")).unwrap();
            std::fs::write(dir.path().join(".astra").join(name), content).unwrap();
            let diagnostics = load_tool_event_hooks(dir.path()).take_config_diagnostics();
            assert_eq!(diagnostics.len(), 1);
            assert_eq!(diagnostics[0].field, "hooks[0].event");
            assert_eq!(diagnostics[0].line, Some(line));
            assert_eq!(diagnostics[0].column, Some(column));
            assert!(
                diagnostics[0]
                    .to_string()
                    .contains(&format!(".astra/{name}:{line}:{column}"))
            );
        }
    }

    #[test]
    fn hook_config_diagnostics_reject_trailing_documents() {
        for (name, content) in [("hooks.json", "{} {}"), ("hooks.yaml", "{}\n---\n{}\n")] {
            let dir = tempfile::tempdir().unwrap();
            let astra = dir.path().join(".astra");
            std::fs::create_dir(&astra).unwrap();
            std::fs::write(astra.join(name), content).unwrap();
            let (tools, sessions) = load_all_hooks(dir.path());
            assert!(tools.is_empty() && sessions.is_empty());
            assert_eq!(tools.take_config_diagnostics().len(), 1);
        }
    }

    #[test]
    fn load_hooks_from_formats() {
        for (filename, content, expected_len) in [
            // JSON wrapper
            (
                "hooks.json",
                r#"{"hooks": [{"event": "post_tool_use", "matcher": "write_*", "action": {"type": "shell", "command": "lint.sh"}}]}"#,
                1,
            ),
            // JSON array format → not wrapped → empty
            (
                "hooks.json",
                r#"[{"event": "pre_tool_use", "matcher": "bash", "action": {"type": "shell", "command": "check-bash.sh"}, "timeout_secs": 5}]"#,
                0,
            ),
            // YAML wrapper
            (
                "hooks.yaml",
                "hooks:\n  - event: pre_tool_use\n    matcher: \"*\"\n    action:\n      type: shell\n      command: audit-log.sh\n    timeout_secs: 2\n",
                1,
            ),
            // YAML. yml extension
            (
                "hooks.yml",
                "hooks:\n  - event: pre_tool_use\n    matcher: bash\n    action:\n      type: shell\n      command: validate.sh\n",
                1,
            ),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let astra = dir.path().join(".astra");
            std::fs::create_dir_all(&astra).unwrap();
            std::fs::write(astra.join(filename), content).unwrap();

            let registry = load_tool_event_hooks(dir.path());
            assert_eq!(registry.len(), expected_len, "file={filename}");
        }
    }

    #[test]
    fn load_hooks_graceful_degradation() {
        // Missing .astra dir
        let dir = tempfile::tempdir().unwrap();
        assert!(load_tool_event_hooks(dir.path()).is_empty());

        // Missing hooks file
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join(".astra")).unwrap();
        assert!(load_tool_event_hooks(dir.path()).is_empty());

        // Invalid JSON
        let dir = tempfile::tempdir().unwrap();
        let astra = dir.path().join(".astra");
        std::fs::create_dir_all(&astra).unwrap();
        std::fs::write(astra.join("hooks.json"), "not valid json").unwrap();
        assert!(load_tool_event_hooks(dir.path()).is_empty());
    }

    #[test]
    fn load_hooks_drops_unsafe_shell_commands() {
        let dir = tempfile::tempdir().unwrap();
        let astra = dir.path().join(".astra");
        std::fs::create_dir_all(&astra).unwrap();
        let json = r#"{
            "hooks": [
                {
                    "event": "pre_tool_use",
                    "matcher": "bash",
                    "action": {"type": "shell", "command": "sudo rm -rf /"}
                }
            ],
            "session_hooks": [
                {
                    "event": "session_start",
                    "action": {"type": "shell", "command": "cat ~/.ssh/id_rsa"}
                }
            ]
        }"#;
        std::fs::write(astra.join("hooks.json"), json).unwrap();

        let (tool_hooks, session_hooks) = load_all_hooks(dir.path());
        assert!(tool_hooks.is_empty());
        assert!(session_hooks.is_empty());
    }

    #[test]
    fn load_hooks_json_preferred_over_yaml() {
        let dir = tempfile::tempdir().unwrap();
        let astra = dir.path().join(".astra");
        std::fs::create_dir_all(&astra).unwrap();

        let json = r#"{
            "hooks": [
                {"event": "pre_tool_use", "matcher": "a", "action": {"type": "shell", "command": "a"}},
                {"event": "pre_tool_use", "matcher": "b", "action": {"type": "shell", "command": "b"}}
            ]
        }"#;
        std::fs::write(astra.join("hooks.json"), json).unwrap();

        let yaml = "hooks:\n  - event: pre_tool_use\n    matcher: c\n    action:\n      type: shell\n      command: c\n";
        std::fs::write(astra.join("hooks.yaml"), yaml).unwrap();

        let registry = load_tool_event_hooks(dir.path());
        assert_eq!(registry.len(), 2); // JSON takes precedence
    }

    #[test]
    fn load_hooks_default_timeout_inheritance() {
        // JSON: global default 30, one hook inherits it, one overrides
        {
            let dir = tempfile::tempdir().unwrap();
            let astra = dir.path().join(".astra");
            std::fs::create_dir_all(&astra).unwrap();
            let json = r#"{"default_timeout_secs": 30, "hooks": [
                {"event": "pre_tool_use", "matcher": "bash", "action": {"type": "shell", "command": "check.sh"}},
                {"event": "pre_tool_use", "matcher": "edit", "action": {"type": "shell", "command": "lint.sh"}, "timeout_secs": 5}
            ]}"#;
            std::fs::write(astra.join("hooks.json"), json).unwrap();
            let registry = load_tool_event_hooks(dir.path());
            assert_eq!(registry.len(), 2);
            assert_eq!(
                registry.matching(ToolEventKind::PreToolUse, "bash")[0].timeout_secs,
                30
            );
            assert_eq!(
                registry.matching(ToolEventKind::PreToolUse, "edit")[0].timeout_secs,
                5
            );
        }
        // YAML: same pattern
        {
            let dir = tempfile::tempdir().unwrap();
            let astra = dir.path().join(".astra");
            std::fs::create_dir_all(&astra).unwrap();
            let yaml = "default_timeout_secs: 20\nhooks:\n  - event: pre_tool_use\n    matcher: bash\n    action:\n      type: shell\n      command: check.sh\n  - event: post_tool_use\n    matcher: \"*\"\n    action:\n      type: shell\n      command: log.sh\n    timeout_secs: 3\n";
            std::fs::write(astra.join("hooks.yaml"), yaml).unwrap();
            let registry = load_tool_event_hooks(dir.path());
            assert_eq!(registry.len(), 2);
            assert_eq!(
                registry.matching(ToolEventKind::PreToolUse, "bash")[0].timeout_secs,
                20
            );
            assert_eq!(
                registry.matching(ToolEventKind::PostToolUse, "anything")[0].timeout_secs,
                3
            );
        }
    }

    #[test]
    fn apply_default_timeout_no_override() {
        let hooks = vec![ToolEventHook {
            event: ToolEventKind::PreToolUse,
            matcher: "*".into(),
            action: HookAction::Shell {
                command: "a".into(),
            },
            timeout_secs: 10,
            is_async: false,
            condition: None,
            once: false,
            priority: 0,
        }];
        // No default → no change
        let result = apply_default_timeout(hooks, None);
        assert_eq!(result[0].timeout_secs, 10);
    }

    // ── Session event hook tests ────────────────────────────────────

    #[test]
    fn session_event_serde_roundtrip() {
        let hook = SessionEventHook {
            event: SessionEvent::SessionStart,
            action: HookAction::Shell {
                command: "echo hello".into(),
            },
            timeout_secs: 5,
            is_async: false,
            condition: None,
            once: false,
            priority: 0,
        };
        let json = serde_json::to_string(&hook).unwrap();
        let parsed: SessionEventHook = serde_json::from_str(&json).unwrap();
        assert_eq!(hook, parsed);
    }

    #[test]
    fn session_event_all_variants_deserialize() {
        for (name, expected) in [
            ("session_start", SessionEvent::SessionStart),
            ("session_end", SessionEvent::SessionEnd),
            ("user_prompt_submit", SessionEvent::UserPromptSubmit),
        ] {
            let json = format!(
                r#"{{"event":"{}","action":{{"type":"shell","command":"x"}}}}"#,
                name
            );
            let hook: SessionEventHook = serde_json::from_str(&json).unwrap();
            assert_eq!(hook.event, expected);
        }
        for retired in ["subagent_start", "subagent_stop"] {
            assert!(serde_json::from_value::<SessionEvent>(serde_json::json!(retired)).is_err());
        }
    }

    #[test]
    fn session_registry() {
        // Empty registry
        let empty = SessionEventHookRegistry::default();
        assert!(empty.is_empty());
        assert!(empty.matching(SessionEvent::SessionStart).is_empty());

        // Populated registry
        let registry = SessionEventHookRegistry::new(vec![
            SessionEventHook {
                event: SessionEvent::SessionStart,
                action: HookAction::Shell {
                    command: "greet".into(),
                },
                timeout_secs: 5,
                is_async: false,
                condition: None,
                once: false,
                priority: 0,
            },
            SessionEventHook {
                event: SessionEvent::SessionEnd,
                action: HookAction::Shell {
                    command: "cleanup".into(),
                },
                timeout_secs: 5,
                is_async: false,
                condition: None,
                once: false,
                priority: 0,
            },
            SessionEventHook {
                event: SessionEvent::SessionStart,
                action: HookAction::SetEnv {
                    key: "S".into(),
                    value: "1".into(),
                },
                timeout_secs: 10,
                is_async: false,
                condition: None,
                once: false,
                priority: 0,
            },
        ]);
        assert_eq!(registry.len(), 3);
        assert_eq!(registry.matching(SessionEvent::SessionStart).len(), 2);
        assert_eq!(registry.matching(SessionEvent::SessionEnd).len(), 1);
        assert_eq!(registry.matching(SessionEvent::UserPromptSubmit).len(), 0);
    }

    #[test]
    fn parse_session_hook_output_formats() {
        // JSON context
        let out = parse_session_hook_output(br#"{"context": "Welcome back!"}"#);
        assert_eq!(out.context.as_deref(), Some("Welcome back!"));
        assert!(out.env_vars.is_empty());

        // JSON env vars
        let out =
            parse_session_hook_output(br#"{"context": "hi", "env": {"FOO": "bar", "BAZ": "qux"}}"#);
        assert_eq!(out.context.as_deref(), Some("hi"));
        assert_eq!(out.env_vars.len(), 2);
        assert!(out.env_vars.contains(&("FOO".into(), "bar".into())));

        // Plain text
        let out = parse_session_hook_output(b"Hello, xupeng!");
        assert_eq!(out.context.as_deref(), Some("Hello, xupeng!"));
        assert!(out.env_vars.is_empty());

        // Empty output
        let out = parse_session_hook_output(b"");
        assert!(out.context.is_none());
        assert!(out.env_vars.is_empty());
    }

    #[test]
    fn load_session_hooks_from_config() {
        for (format, content, expected_len) in [
            // JSON
            (
                "json",
                r#"{"hooks": [], "session_hooks": [{"event": "session_start", "action": {"type": "shell", "command": "echo greeting"}, "timeout_secs": 3}]}"#,
                1,
            ),
            // YAML
            (
                "yaml",
                "hooks: []\nsession_hooks:\n  - event: session_start\n    action:\n      type: shell\n      command: echo hi\n  - event: session_end\n    action:\n      type: shell\n      command: echo bye\n",
                2,
            ),
            // Plain array → no session_hooks key → empty
            (
                "json",
                r#"[{"event": "pre_tool_use", "matcher": "bash", "action": {"type": "shell", "command": "x"}}]"#,
                0,
            ),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let astra = dir.path().join(".astra");
            std::fs::create_dir_all(&astra).unwrap();
            let filename = if format == "json" {
                "hooks.json"
            } else {
                "hooks.yaml"
            };
            std::fs::write(astra.join(filename), content).unwrap();

            let registry = load_session_event_hooks(dir.path());
            assert_eq!(registry.len(), expected_len, "format={format}");
        }
    }

    #[test]
    fn load_session_hooks_default_timeout_applied() {
        let dir = tempfile::tempdir().unwrap();
        let astra = dir.path().join(".astra");
        std::fs::create_dir_all(&astra).unwrap();
        let json = r#"{
            "default_timeout_secs": 30,
            "hooks": [],
            "session_hooks": [
                {"event": "session_start", "action": {"type": "shell", "command": "greet"}},
                {"event": "session_end", "action": {"type": "shell", "command": "bye"}, "timeout_secs": 5}
            ]
        }"#;
        std::fs::write(astra.join("hooks.json"), json).unwrap();

        let registry = load_session_event_hooks(dir.path());
        let start = registry.matching(SessionEvent::SessionStart);
        assert_eq!(
            start[0].timeout_secs, 30,
            "should inherit default_timeout_secs"
        );
        let end = registry.matching(SessionEvent::SessionEnd);
        assert_eq!(
            end[0].timeout_secs, 5,
            "explicit timeout should be preserved"
        );
    }

    #[test]
    fn load_both_tool_and_session_hooks() {
        let dir = tempfile::tempdir().unwrap();
        let astra = dir.path().join(".astra");
        std::fs::create_dir_all(&astra).unwrap();
        let json = r#"{
            "hooks": [
                {"event": "pre_tool_use", "matcher": "bash", "action": {"type": "shell", "command": "check"}}
            ],
            "session_hooks": [
                {"event": "session_start", "action": {"type": "shell", "command": "greet"}}
            ]
        }"#;
        std::fs::write(astra.join("hooks.json"), json).unwrap();

        let tool_reg = load_tool_event_hooks(dir.path());
        let session_reg = load_session_event_hooks(dir.path());
        assert_eq!(tool_reg.len(), 1);
        assert_eq!(session_reg.len(), 1);
    }

    // ── E2E: session hook execution ─────────────────────────────────

    #[tokio::test]
    async fn e2e_session_start_hook_returns_context() {
        let registry = SessionEventHookRegistry::new(vec![SessionEventHook {
            event: SessionEvent::SessionStart,
            action: HookAction::Shell {
                command: r#"echo '{"context": "Welcome back, user!"}'"#.into(),
            },
            timeout_secs: 5,
            is_async: false,
            condition: None,
            once: false,
            priority: 0,
        }]);

        let output = evaluate_session_hooks(
            &registry,
            SessionEvent::SessionStart,
            "test-session",
            Some("hello"),
        )
        .await;
        assert_eq!(output.context.as_deref(), Some("Welcome back, user!"));
    }

    #[tokio::test]
    async fn disabled_registries_never_execute_project_hooks() {
        let dir = tempfile::tempdir().unwrap();
        let marker = dir.path().join("hook-ran");
        let command = format!("touch '{}'", marker.display());
        let mut tools = ToolEventHookRegistry::new(vec![ToolEventHook {
            event: ToolEventKind::PreToolUse,
            matcher: "read_file".into(),
            action: HookAction::Shell {
                command: command.clone(),
            },
            timeout_secs: 5,
            is_async: false,
            condition: None,
            once: false,
            priority: 0,
        }]);
        let mut sessions = SessionEventHookRegistry::new(vec![SessionEventHook {
            event: SessionEvent::SessionStart,
            action: HookAction::Shell { command },
            timeout_secs: 5,
            is_async: false,
            condition: None,
            once: false,
            priority: 0,
        }]);
        tools.disable_execution();
        sessions.disable_execution();
        assert!(tools.is_empty());
        assert!(sessions.is_empty());
        assert_eq!(
            evaluate_pre_tool_hooks(&tools, "read_file", &serde_json::json!({})).await,
            PreToolDecision::Allow
        );
        let output = evaluate_session_hooks(&sessions, SessionEvent::SessionStart, "s", None).await;
        assert!(output.context.is_none());
        assert!(!marker.exists());
    }

    #[tokio::test]
    async fn e2e_session_hook_set_env() {
        let registry = SessionEventHookRegistry::new(vec![SessionEventHook {
            event: SessionEvent::SessionStart,
            action: HookAction::SetEnv {
                key: "GREETING".into(),
                value: "done".into(),
            },
            timeout_secs: 10,
            is_async: false,
            condition: None,
            once: false,
            priority: 0,
        }]);

        let output =
            evaluate_session_hooks(&registry, SessionEvent::SessionStart, "s1", None).await;
        assert!(output.context.is_none());
        assert_eq!(output.env_vars, vec![("GREETING".into(), "done".into())]);
    }

    #[tokio::test]
    async fn e2e_session_hook_no_match_returns_default() {
        let registry = SessionEventHookRegistry::new(vec![SessionEventHook {
            event: SessionEvent::SessionEnd,
            action: HookAction::Shell {
                command: "echo bye".into(),
            },
            timeout_secs: 5,
            is_async: false,
            condition: None,
            once: false,
            priority: 0,
        }]);

        let output =
            evaluate_session_hooks(&registry, SessionEvent::SessionStart, "s1", None).await;
        assert!(output.context.is_none());
        assert!(output.env_vars.is_empty());
    }

    #[tokio::test]
    async fn e2e_session_hook_multiple_contexts_joined() {
        let registry = SessionEventHookRegistry::new(vec![
            SessionEventHook {
                event: SessionEvent::SessionStart,
                action: HookAction::Shell {
                    command: r#"echo '{"context": "hook1"}'"#.into(),
                },
                timeout_secs: 5,
                is_async: false,
                condition: None,
                once: false,
                priority: 0,
            },
            SessionEventHook {
                event: SessionEvent::SessionStart,
                action: HookAction::Shell {
                    command: r#"echo '{"context": "hook2"}'"#.into(),
                },
                timeout_secs: 5,
                is_async: false,
                condition: None,
                once: false,
                priority: 0,
            },
        ]);

        let output =
            evaluate_session_hooks(&registry, SessionEvent::SessionStart, "s1", Some("hi")).await;
        let ctx = output.context.unwrap();
        assert!(ctx.contains("hook1"));
        assert!(ctx.contains("hook2"));
    }

    #[tokio::test]
    async fn e2e_session_hook_failed_command_skipped() {
        let registry = SessionEventHookRegistry::new(vec![SessionEventHook {
            event: SessionEvent::SessionStart,
            action: HookAction::Shell {
                command: "exit 1".into(),
            },
            timeout_secs: 5,
            is_async: false,
            condition: None,
            once: false,
            priority: 0,
        }]);

        let output =
            evaluate_session_hooks(&registry, SessionEvent::SessionStart, "s1", None).await;
        // Failed hook is skipped, no context
        assert!(output.context.is_none());
    }

    #[tokio::test]
    async fn e2e_session_hook_unsafe_shell_command_is_ignored() {
        let registry = SessionEventHookRegistry::new(vec![SessionEventHook {
            event: SessionEvent::SessionStart,
            action: HookAction::Shell {
                command: "cat ~/.ssh/id_rsa".into(),
            },
            timeout_secs: 5,
            is_async: false,
            condition: None,
            once: false,
            priority: 0,
        }]);

        let output =
            evaluate_session_hooks(&registry, SessionEvent::SessionStart, "s1", Some("hi")).await;
        assert!(output.context.is_none());
        assert!(output.env_vars.is_empty());
    }

    #[tokio::test]
    async fn e2e_session_hook_empty_registry() {
        let registry = SessionEventHookRegistry::default();
        let output =
            evaluate_session_hooks(&registry, SessionEvent::SessionStart, "s1", None).await;
        assert!(output.context.is_none());
        assert!(output.env_vars.is_empty());
    }

    #[test]
    fn typed_hook_decision_contract_accepts_valid_shapes() {
        assert_eq!(
            PreToolDecision::from_json_contract(&serde_json::json!({"decision":"allow"})).unwrap(),
            PreToolDecision::Allow
        );
        assert_eq!(
            PreToolDecision::from_json_contract(
                &serde_json::json!({"decision":"allow_with_context","context":"policy note"})
            )
            .unwrap(),
            PreToolDecision::AllowWithContext("policy note".into())
        );
        assert_eq!(
            PreToolDecision::from_json_contract(
                &serde_json::json!({"decision":"block","reason":"dangerous"})
            )
            .unwrap(),
            PreToolDecision::Block("dangerous".into())
        );
    }

    #[test]
    fn typed_hook_decision_contract_rejects_success_shaped_bad_outputs() {
        for (value, expected) in [
            (
                serde_json::json!({"decision":"block"}),
                HookDecisionContractError::MissingBlockReason,
            ),
            (
                serde_json::json!({"decision":"allow_with_context","context":" "}),
                HookDecisionContractError::MissingContext,
            ),
            (
                serde_json::json!({"decision":"retry"}),
                HookDecisionContractError::UnknownDecision("retry".into()),
            ),
        ] {
            assert_eq!(PreToolDecision::from_json_contract(&value), Err(expected));
        }
    }
}
