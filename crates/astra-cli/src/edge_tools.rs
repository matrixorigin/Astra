//! Edge tool definitions and execution for the astra CLI.
//!
//! Tools: bash, read_file (with outline mode), write_file, str_replace (with fuzzy matching),
//!        list_dir, grep (with context_lines/max_matches), glob,
//!        worktree, web_fetch, mo_query.

use std::{
    collections::{HashMap, HashSet},
    env,
    path::{Path, PathBuf},
    time::Duration,
};

use astra_core::work_unit::{
    WorkUnitObservation, WorkUnitObservationMode, WorkUnitStatus, WorkUnitWakePolicy,
};
use astra_runtime::tool_sandbox::{
    SandboxPolicy, sandbox_command, validate_path, wrap_command_with_limits,
};
use astra_services::SessionArtifactStore;
use astra_turn_core::sync_utils::{
    rwlock_read_clone_or_default, rwlock_read_project_or_default, rwlock_write_reset_on_poison,
};
use astra_turn_core::tool::deferred_activation::ToolSurfaceNames;

use crate::background_task_error::BackgroundTaskError;

/// Prefix returned by tool execution when the sandbox blocks a path.
/// The agentic loop / permission manager can detect this to prompt the user
/// for authorization instead of letting the model silently fall back to bash.
pub const SANDBOX_DENIED_PREFIX: &str = "SANDBOX_DENIED: ";

#[derive(Clone, Default)]
pub(super) struct EdgeMcpRuntimeSnapshot {
    manager: Option<std::sync::Arc<tokio::sync::RwLock<crate::mcp_client::McpClientManager>>>,
    schemas: Vec<Value>,
}

/// Error returned by [`ToolExecutor::expand_sandbox_path`] when a path is
/// rejected by the validation gate.
///
/// Every variant maps to a concrete, auditable rejection reason so callers
/// (CLI flag parsing, TUI approval flow) can surface a precise message
/// instead of a generic "denied".
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SandboxExpansionError {
    #[error("sandbox expansion path cannot be resolved or changed while approval was pending")]
    UnresolvedPath,
    /// The path was not absolute. Only absolute, concrete paths are expandable.
    #[error("sandbox expansion requires an absolute path")]
    NotAbsolute,
    /// The path is the filesystem root `/`, which would open the entire
    /// filesystem to the sandbox — always rejected.
    #[error("sandbox expansion cannot open the filesystem root")]
    RootPath,
    /// The path contains a `..` component that escapes the supplied directory.
    #[error("sandbox expansion rejects parent-dir traversal escapes")]
    TraversalEscape,
    /// The path is a system-sensitive directory or credential store whose
    /// children include secrets (e.g. `/etc`, `~/.ssh`, `/var/run/secrets`).
    #[error("sandbox expansion rejects system-sensitive path")]
    SystemSensitivePath,
    /// The sandbox policy lock is poisoned. The sandbox cannot be mutated
    /// safely — the request must be rejected rather than silently dropped.
    #[error("sandbox policy lock is poisoned; cannot expand safely")]
    PolicyLockPoisoned,
    /// No sandbox policy is installed. The caller asked to expand a path
    /// into a sandbox that doesn't exist (e.g. headless path before init).
    /// Returning `Ok` here would be a silent no-op: the user believes
    /// `--add-dir` took effect, but the sandbox was never updated.
    #[error("no sandbox policy installed; cannot expand path")]
    NoSandboxPolicy,
}

use crossterm::style::Stylize;
use serde_json::{Value, json};

#[path = "edge_tools/agent_spawning.rs"]
pub mod agent_spawning;
pub use astra_tools::code_intel;
use astra_tools::truncate_output;
#[path = "edge_tools/background_tasks.rs"]
pub(crate) mod background_tasks;
#[path = "edge_tools/fs.rs"]
mod fs_tools;
pub(crate) use fs_tools::resolve_native_tool_path;
#[path = "edge_tools/lsp_stdio_session.rs"]
mod lsp_stdio_session;
#[path = "edge_tools/mo_tools.rs"]
mod mo_tools;
#[path = "edge_tools/native_codex.rs"]
pub mod native_codex;
pub(crate) use mo_tools::DatabaseSnapshotRollbackJournal;
pub(crate) use session_state::SessionStateRollbackJournal;
#[path = "edge_tools/passive_lsp.rs"]
mod passive_lsp;
#[path = "edge_tools/shell.rs"]
mod shell;
use astra_tools::env_tools;
use astra_tools::schemas::all_tool_schemas as full_tool_schemas;
pub use env_tools::apply_overlay as apply_env_overlay;
pub(crate) use shell::shell_escape;
#[path = "edge_tools/code_analysis.rs"]
mod code_analysis;

pub fn all_tool_schemas() -> Vec<Value> {
    tool_schemas_with_background(shell::environment_background_authorized())
}

fn tool_schemas_with_background(authorized: bool) -> Vec<Value> {
    let mut schemas = full_tool_schemas();
    if authorized {
        astra_tools::schemas::enable_managed_background_bash_schema(&mut schemas);
    }
    if let Some(bash) = schemas
        .iter_mut()
        .find(|schema| schema.pointer("/function/name").and_then(Value::as_str) == Some("bash"))
    {
        if let Some(properties) = bash
            .pointer_mut("/function/parameters/properties")
            .and_then(Value::as_object_mut)
        {
            properties.remove("source_artifacts");
        }
        if let Some(description) = bash.pointer_mut("/function/description") {
            *description = Value::String(if authorized
                && astra_tools::schemas::managed_background_bash_supported()
            {
                "Execute a command and report its output and exit status. workdir is call-local. Environment-lifetime services use run_in_background and ready_check."
            } else {
                "Execute a command and report its output and exit status. workdir is call-local."
            }.into());
        }
    }
    if let Some(rollback) = schemas.iter_mut().find(|schema| {
        schema.pointer("/function/name").and_then(Value::as_str) == Some("rollback_file_edits")
    }) {
        if let Some(properties) = rollback
            .pointer_mut("/function/parameters/properties")
            .and_then(Value::as_object_mut)
        {
            properties.remove("receipt_id");
            if let Some(scopes) = properties
                .get_mut("scope")
                .and_then(|scope| scope.get_mut("enum"))
                .and_then(Value::as_array_mut)
            {
                scopes.retain(|scope| scope.as_str() != Some("source_receipt"));
            }
        }
        if let Some(description) = rollback.pointer_mut("/function/description") {
            *description = Value::String("List or restore file edits recorded by write_file and str_replace. Use scope=current_turn, file, turn, or list.".into());
        }
    }
    schemas
}

pub(crate) fn is_native_collaborator_tool(name: &str) -> bool {
    name == native_codex::TOOL_NAME
}

const CLI_LOCAL_EXECUTOR_TOOL_NAMES: &[&str] = &[
    "adjust_config",
    "agent",
    "agent_fanout",
    "ask_user",
    "call_graph",
    "compress_context",
    "dead_code",
    "enter_plan_mode",
    "env",
    "exit_plan_mode",
    "extract_members",
    "find_definition",
    "find_references",
    "get_agent_info",
    "hover_info",
    "introspect",
    "model_catalog",
    "lsp",
    "mo_query",
    "notify",
    "reflect",
    "rename_symbol",
    "rollback_database_snapshots",
    "rollback_file_edits",
    "rollback_session_state",
    "session",
    "symbol_search",
    "task_list",
    "task_input",
    "task_output",
    "task_stop",
    "type_hierarchy",
    "web_search",
];

fn runtime_env_builtin_registry() -> &'static astra_runtime_env::ToolRegistry {
    static REGISTRY: std::sync::OnceLock<astra_runtime_env::ToolRegistry> =
        std::sync::OnceLock::new();
    REGISTRY.get_or_init(astra_runtime_env::ToolRegistry::builtins)
}

fn local_runtime_tool_schemas(raw_schemas: Vec<Value>) -> Vec<Value> {
    let registry = runtime_env_builtin_registry();
    let binding = astra_runtime_env::RunBinding::local_developer(".", registry);
    astra_runtime_env::CapabilityResolver
        .filter_tool_schemas_for_binding(registry, raw_schemas, &binding)
        .into_iter()
        // A CLI-local catalog has no trusted server-reserved WorkItem-attempt
        // identity. Attempt-owned transitions are surfaced only when the
        // Server binds that identity to a run.
        .filter(|schema| {
            astra_turn_core::tool::schema::tool_schema_name(schema)
                .is_none_or(|name| registry.permits_work_execution_role(name, false))
        })
        .collect()
}

/// Construct the CLI's session-wide `CapabilitySet`.
pub fn cli_default_capabilities(
    has_agent_spawner: bool,
    has_local_background_tasks: bool,
) -> astra_turn_core::capability::CapabilitySet {
    use astra_turn_core::capability::{Capability, CapabilitySet};
    CapabilitySet::empty()
        .with(Capability::MemoryService)
        .with(Capability::Database)
        .with(Capability::LSPServer)
        .with(Capability::SkillsCatalog)
        .with(Capability::PlanLifecycle)
        .with_if(has_local_background_tasks, Capability::LocalBackgroundTasks)
        .with_if(has_agent_spawner, Capability::AgentSpawner)
}

struct CliCapabilityView {
    active_names: Vec<String>,
    inactive_names: Vec<String>,
    visible_names: Vec<String>,
    dropped_by_capability: Vec<Value>,
    dropped_by_surface: Vec<String>,
    mcp_pass_through: Vec<String>,
    capacity_provider_coverage: Vec<astra_turn_core::introspect::CapacityProviderCoverageEntry>,
}

/// Authorized inventory for registry/provider setup before request restrictions.
pub fn local_tool_schemas() -> Vec<Value> {
    let schemas = all_tool_schemas()
        .into_iter()
        .filter(|schema| {
            astra_turn_core::tool::schema::tool_schema_name(schema)
                .and_then(astra_turn_core::tool::registry::meta::tool_meta)
                .is_none_or(|meta| {
                    !meta
                        .requires
                        .contains(&astra_turn_core::capability::Capability::SkillsCatalog)
                })
        })
        .collect();
    local_runtime_tool_schemas(schemas)
}

/// Plan-mode write guard tool list (CLI parity with
/// `runtime_tool_executor::is_plan_mode_blocked_tool`). While a plan is
/// in `phase=planning` these tools must be short-circuited: they all
/// mutate the world (filesystem, DB, git, GitHub), so allowing them
/// would let the model execute a plan it has not yet had approved.
/// Read-only tools (read_file, grep, glob) and
/// session-scoped authoring tools (`task`, memory_*) stay available so the
/// agent can keep authoring without mutating the external world.
pub(crate) fn is_plan_mode_blocked_tool(tool: &str, args: &Value) -> bool {
    astra_turn_core::plan_mode_policy::is_plan_mode_blocked_tool(tool, args)
}

#[path = "edge_tools/file_state.rs"]
mod file_state;
#[path = "edge_tools/lsp_tools.rs"]
mod lsp_tools;
#[path = "edge_tools/self_mod_tools.rs"]
mod self_mod_tools;
#[path = "edge_tools/session_state.rs"]
mod session_state;
use file_state::FileState;

/// Shared file-state cache handle for cross-turn read-before-write tracking.
pub(crate) type SharedFileState = std::sync::Arc<std::sync::Mutex<HashMap<PathBuf, FileState>>>;

/// Per-session directory for persisted file-edit checkpoints.
/// Default location: `~/.astra/sessions/<session_id>/file_checkpoints/`.
///
/// Test-only override: `_ASTRA_FILE_CHECKPOINT_ROOT` (underscore-prefix
/// = internal; **not** a supported production configuration knob). When
/// set, checkpoints live at `$_ASTRA_FILE_CHECKPOINT_ROOT/<session_id>/
/// file_checkpoints/`. Used by `#[serial]` tests to redirect writes away
/// from the developer's real `~/.astra/`.
///
/// Returns `None` when neither override nor `HOME` is available, or the
/// session_id is empty / whitespace-only — in those cases persistence is
/// silently disabled and the journal runs in-memory only.
///
/// **Single-writer invariant**: two CLI instances against the same
/// `session_id` will share this directory and destructively prune each
/// other's entries (see `FileEditJournal::save_to_dir` docstring).
/// This is a known limitation. Callers with multiple concurrent
/// executors for the same session SHOULD share one `FileEditJournal`
/// via `with_shared_file_journal` — that's how the sse_loop path wires
/// it in production, and the in-process Mutex then serializes writes.
/// Cross-process (two separate CLI invocations) has no enforcement;
/// either avoid the setup or accept the data loss.
fn file_checkpoint_dir_for(session_id: &str) -> Option<PathBuf> {
    if session_id.trim().is_empty() {
        return None;
    }
    // Test-only override takes precedence so tests don't pollute the real HOME.
    if let Ok(root) = std::env::var("_ASTRA_FILE_CHECKPOINT_ROOT") {
        if !root.is_empty() {
            return Some(
                PathBuf::from(root)
                    .join(session_id)
                    .join("file_checkpoints"),
            );
        }
    }
    let store = astra_services::local_session_artifact_store();
    astra_services::SessionArtifactStore::session_path(&store, session_id, "file_checkpoints").ok()
}
#[path = "edge_tools/worktree.rs"]
pub(crate) mod worktree;
use crate::lock_recovery::LockRecovery;
pub use worktree::WorktreeSession;
pub(crate) use worktree::WorktreeSessionOwner;

/// Permission admission for one provider-owned collaborator declaration.
/// This is a receipt from the existing CLI permission owner; it is not a
/// session registry and cannot be constructed from model-visible arguments.
pub(crate) struct ApprovedNativeRuntime {
    pub(crate) protocol: astra_turn_core::provider_resolution::NativeCollaboratorProtocol,
    pub(crate) snapshot: astra_turn_types::ProviderDiscoverySnapshot,
    pub(crate) requirements: astra_turn_types::ProviderRuntimeRequirements,
    pub(crate) workspace_root: PathBuf,
    pub(crate) admission_source: astra_tools::tool_engine::ToolInvocationAdmissionSource,
}
#[path = "edge_tools/ask_user.rs"]
mod ask_user;
#[path = "edge_tools/memoria.rs"]
pub(crate) mod memoria;
pub(crate) use ask_user::parse_ask_user_prompt;
#[path = "edge_tools/mcp_dispatch.rs"]
mod mcp_dispatch;
#[path = "edge_tools/tool_search.rs"]
mod tool_search;

// ─── Tool schema ─────────────────────────────────────────────────────────────

/// Git porcelain status codes for git status --porcelain output parsing.
/// Format: XY PATH or XY ORIG_PATH -> PATH where X and Y are status codes.
mod porcelain_status {
    /// Modified in index (staged)
    pub const MODIFIED: char = 'M';
    /// Added to index (staged)
    pub const ADDED: char = 'A';
    /// Deleted from index (staged)
    pub const DELETED: char = 'D';
    /// Renamed in index (staged)
    pub const RENAMED: char = 'R';
    /// Untracked file marker (both positions are '?')
    pub const UNTRACKED_PREFIX: &str = "??";
}

// ─── Tool execution ───────────────────────────────────────────────────────────

/// Global output size limit. Individual tools may have tighter limits.
/// Override with `ASTRA_GLOBAL_OUTPUT_LIMIT` env var.
fn global_output_limit() -> usize {
    astra_core::RuntimeLimits::global().global_output_limit
}
/// Per-tool default output limit for tools without explicit truncation.
/// Override with `ASTRA_TOOL_OUTPUT_LIMIT` env var.
fn tool_output_limit() -> usize {
    astra_core::RuntimeLimits::global().tool_output_limit
}

/// Per-tool output size caps (bytes).
///
/// Grep results are content-heavy (line-by-line matches), so a 10KB cap
/// bounds the cost of a single broad grep in the current context.
/// Glob results are filename-only, so 100KB is fine. Bash has its own
/// streaming cap at 30KB. Everything else uses the global default.
///
/// Per-tool output size overrides (grep: 10K, glob: 100K, default: 50K).
pub(crate) fn per_tool_output_limit(tool_name: &str) -> usize {
    let base = tool_output_limit();
    match tool_name {
        "grep" => base.min(10_000),
        "glob" => base.min(100_000),
        "find_definition" | "find_references" => base.min(15_000),
        _ => base,
    }
}

/// Maximum file size (10MB) for LSP operations to prevent OOM.
const MAX_LSP_FILE_SIZE: usize = 10 * 1024 * 1024;

/// Convert UTF-16 column position to char index.
/// LSP protocol uses UTF-16 code units, Rust uses UTF-8 chars.
/// Handles surrogate pairs (emoji, etc.) correctly.
fn utf16_col_to_char_idx(line: &str, col_utf16: usize) -> usize {
    let mut utf16_offset = 0;
    for (char_idx, c) in line.chars().enumerate() {
        // Check if we've reached or passed the target UTF-16 offset
        if utf16_offset + c.len_utf16() > col_utf16 {
            return char_idx;
        }
        utf16_offset += c.len_utf16();
    }
    // Column is past end of line - return line length
    line.chars().count()
}

/// Normalize empty/whitespace-only tool output to a short marker.
/// Prevents model confusion from truly empty tool results.
fn normalize_empty_output(output: String, tool_name: &str) -> String {
    if output.trim().is_empty() {
        format!("({tool_name} completed with no output)")
    } else {
        output
    }
}

fn cli_tool_output_is_error(output: &str) -> bool {
    astra_turn_core::tool_result_semantics::classify_tool_result_status(output)
        == astra_turn_core::tool_result_semantics::ToolResultStatus::Failed
}

pub(crate) use astra_tools::execution_outcome::ToolExecutionOutcome;

pub(crate) fn nonexecuted_tool_result_fields(
    disposition: astra_services::session_journal::ToolCallDisposition,
) -> serde_json::Map<String, Value> {
    serde_json::Map::from_iter([
        ("executed".to_string(), Value::Bool(false)),
        (
            "result_class".to_string(),
            Value::String(astra_services::session_journal::NOOP_OR_CACHED_RESULT_CLASS.to_string()),
        ),
        (
            "disposition".to_string(),
            serde_json::to_value(disposition).expect("tool disposition must serialize"),
        ),
    ])
}

fn sandbox_denied_outcome_from_output(output: &str) -> Option<ToolExecutionOutcome> {
    let message = crate::sandbox_retry::sandbox_denied_message(output)?.into_owned();
    Some(ToolExecutionOutcome {
        sandbox_approval_scope: None,
        output: format!("Error: {message}"),
        tool_result_fields: Some(crate::sandbox_retry::sandbox_denied_tool_result_fields(
            &message,
        )),
        is_error: true,
    })
}

fn tool_execution_outcome_from_output(output: String) -> ToolExecutionOutcome {
    if let Some(outcome) = sandbox_denied_outcome_from_output(&output) {
        return outcome;
    }
    if cli_tool_output_is_error(&output) {
        let kind = astra_core::classify_tool_output(&output);
        ToolExecutionOutcome::error_with_evidence(
            output,
            astra_core::ToolFailureEvidence::from_error_kind(kind),
        )
    } else {
        ToolExecutionOutcome::ok(output)
    }
}

fn cancelled_tool_execution_outcome(name: &str, execution_started: bool) -> ToolExecutionOutcome {
    let result = astra_tools::cancelled_tool_result(name, execution_started);
    ToolExecutionOutcome {
        sandbox_approval_scope: None,
        output: result.output,
        tool_result_fields: result.metadata,
        is_error: result.is_error,
    }
}

fn tool_result_from_cli_outcome(outcome: ToolExecutionOutcome) -> astra_tools::ToolResult {
    astra_tools::ToolResult {
        output: outcome.output,
        metadata: outcome.tool_result_fields,
        is_error: outcome.is_error,
        exit_semantics: None,
    }
}

fn control_tool_result(
    mut outcome: ToolExecutionOutcome,
    snapshot: Option<serde_json::Map<String, Value>>,
) -> astra_tools::ToolResult {
    // Redact individual strings before JSON escaping. Redacting the encoded
    // envelope can miss credentials whose quotes have already been escaped.
    let structured = snapshot
        .map(Value::Object)
        .or_else(|| serde_json::from_str::<Value>(&outcome.output).ok());
    if let Some(mut value) = structured {
        astra_text_utils::credential_redaction::redact_credentials_in_json(&mut value);
        outcome.output = value.to_string();
    } else {
        outcome.output =
            astra_text_utils::credential_redaction::redact_credentials_for_display(&outcome.output)
                .0;
    }
    if let Some(fields) = outcome.tool_result_fields.as_mut() {
        for (key, value) in fields {
            astra_text_utils::credential_redaction::redact_credentials_in_json_field(value, key);
        }
    }
    tool_result_from_cli_outcome(outcome)
}

fn unknown_shell_tasks<'a>(
    tool: &str,
    fields: Option<&'a serde_json::Map<String, Value>>,
) -> Vec<&'a str> {
    let Some(fields) = fields else {
        return Vec::new();
    };
    match tool {
        "bash" if astra_tools::execution_outcome::outcome_is_unknown(Some(fields)) => fields
            .get("task_id")
            .and_then(Value::as_str)
            .into_iter()
            .collect(),
        "task_output" => fields
            .get("task")
            .filter(|task| {
                task.get("execution")
                    .and_then(Value::as_object)
                    .is_some_and(|execution| {
                        astra_tools::execution_outcome::outcome_is_unknown(Some(execution))
                    })
            })
            .and_then(|task| task.get("task_id"))
            .and_then(Value::as_str)
            .into_iter()
            .collect(),
        "agent" if astra_tools::execution_outcome::outcome_is_unknown(Some(fields)) => fields
            .get("nested_unknown_shell_tasks")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .collect(),
        _ => Vec::new(),
    }
}

/// Lift the shared work-unit protocol out of structured tool output.
///
/// Runtime/server executors already perform this projection before the
/// agentic loop sees metadata. The local CLI executor must do the same for
/// tools such as `agent_fanout` whose canonical observation is produced by a
/// shared handler inside its JSON result rather than a CLI-specific branch.
fn embedded_work_unit_observation(output: &str) -> Option<WorkUnitObservation> {
    serde_json::from_str::<Value>(output)
        .ok()?
        .get(astra_core::work_unit::WORK_UNIT_OBSERVATION_FIELD)
        .and_then(|value| serde_json::from_value(value.clone()).ok())
        .filter(WorkUnitObservation::is_valid)
}

#[derive(Default)]
struct ToolExecutionFacts {
    sandbox_approval_scope: Option<astra_sandbox::SandboxApprovalScope>,
    fields: Option<serde_json::Map<String, Value>>,
    is_error: Option<bool>,
}

impl ToolExecutionFacts {
    fn absorb_tool_result(&mut self, result: astra_tools::ToolResult) -> String {
        self.fields = result.metadata;
        self.is_error = Some(result.is_error);
        result.output
    }
}

struct EdgeToolRun {
    sandbox_approval_scope: Option<astra_sandbox::SandboxApprovalScope>,
    output: String,
    is_error: bool,
    error_kind: Option<astra_core::ErrorKind>,
    tool_result_fields: Option<serde_json::Map<String, Value>>,
}

impl EdgeToolRun {
    fn ok(output: String) -> Self {
        Self {
            sandbox_approval_scope: None,
            output,
            is_error: false,
            error_kind: None,
            tool_result_fields: None,
        }
    }

    fn error(output: String) -> Self {
        Self {
            sandbox_approval_scope: None,
            output,
            is_error: true,
            error_kind: None,
            tool_result_fields: None,
        }
    }

    fn from_tool_result(result: astra_tools::ToolResult) -> Self {
        Self {
            sandbox_approval_scope: None,
            output: result.output,
            is_error: result.is_error,
            error_kind: None,
            tool_result_fields: result.metadata,
        }
    }

    fn classified_error(output: String, kind: astra_core::ErrorKind) -> Self {
        let evidence = astra_core::ToolFailureEvidence::from_error_kind(kind);
        let mut fields = serde_json::Map::new();
        fields.insert(
            "disposition".to_string(),
            serde_json::Value::String("rejected".to_string()),
        );
        if let Ok(value) = serde_json::to_value(evidence) {
            fields.insert("recovery_evidence".to_string(), value);
        }
        Self {
            sandbox_approval_scope: None,
            output,
            is_error: true,
            error_kind: Some(kind),
            tool_result_fields: Some(fields),
        }
    }

    fn failure_evidence(output: String, evidence: astra_core::ToolFailureEvidence) -> Self {
        let mut fields = serde_json::Map::new();
        fields.insert(
            "disposition".to_string(),
            serde_json::Value::String("rejected".to_string()),
        );
        if let Ok(value) = serde_json::to_value(&evidence) {
            fields.insert("recovery_evidence".to_string(), value);
        }
        astra_tools::execution_outcome::insert_not_executed_fact(&mut fields);
        fields.insert("side_effects_maybe".into(), Value::Bool(false));
        Self {
            sandbox_approval_scope: None,
            output,
            is_error: true,
            error_kind: Some(evidence.kind),
            tool_result_fields: Some(fields),
        }
    }

    fn with_tool_result_fields(mut self, fields: Option<serde_json::Map<String, Value>>) -> Self {
        if let Some(fields) = fields {
            self.tool_result_fields
                .get_or_insert_with(serde_json::Map::new)
                .extend(fields);
        }
        self
    }

    fn with_sandbox_approval_scope(
        mut self,
        scope: Option<astra_sandbox::SandboxApprovalScope>,
    ) -> Self {
        self.sandbox_approval_scope = scope;
        self
    }

    fn into_outcome(self) -> ToolExecutionOutcome {
        let EdgeToolRun {
            output,
            is_error,
            error_kind,
            sandbox_approval_scope,
            tool_result_fields,
        } = self;

        let mut outcome = if is_error {
            ToolExecutionOutcome::error(output)
        } else {
            ToolExecutionOutcome::ok(output)
        };
        if let Some(fields) = tool_result_fields {
            let metadata = outcome
                .tool_result_fields
                .get_or_insert_with(serde_json::Map::new);
            metadata.extend(fields);
        }
        if let Some(kind) = error_kind {
            let metadata = outcome
                .tool_result_fields
                .get_or_insert_with(serde_json::Map::new);
            metadata.insert(
                "error_kind".to_string(),
                Value::String(kind.as_str().to_string()),
            );
        }
        outcome.sandbox_approval_scope = sandbox_approval_scope;
        outcome
    }
}

fn cancelled_edge_tool_run(name: &str, execution_started: bool) -> EdgeToolRun {
    let result = astra_tools::cancelled_tool_result(name, execution_started);
    EdgeToolRun {
        sandbox_approval_scope: None,
        output: result.output,
        is_error: true,
        error_kind: Some(astra_core::ErrorKind::Cancelled),
        tool_result_fields: result.metadata,
    }
}

pub(crate) fn workspace_lease_failure_tool_execution_outcome(
    name: &str,
    failure: astra_tools::workspace_observation::WorkspaceLeaseFailure,
    root: &std::path::Path,
) -> ToolExecutionOutcome {
    let result = local_workspace_lease_failure(name, failure, root);
    ToolExecutionOutcome {
        sandbox_approval_scope: None,
        output: result.output,
        tool_result_fields: result.metadata,
        is_error: result.is_error,
    }
}

fn local_workspace_lease_failure(
    name: &str,
    failure: astra_tools::workspace_observation::WorkspaceLeaseFailure,
    root: &std::path::Path,
) -> astra_tools::ToolResult {
    let mut result = astra_tools::workspace_lease_failure_tool_result(name, failure);
    if failure == astra_tools::workspace_observation::WorkspaceLeaseFailure::OwnershipUnsettled {
        result.output.push_str(&format!(
            " After checking that all commands stopped, run `astra workspace confirm-stopped` from {} and resume the session from that same workspace. If another system user started the work, that user must confirm it or ask the host administrator for help.",
            root.display()
        ));
    }
    result
}

/// Parse a grep output line to extract the file path and line number.
/// Handles format: `file:line:content` or `file:line:col:content`.
fn parse_grep_file_line(line: &str) -> Option<(&str, usize)> {
    let first_colon = line.find(':')?;
    let file = &line[..first_colon];
    let rest = &line[first_colon + 1..];
    let second_colon = rest.find(':')?;
    let line_str = &rest[..second_colon];
    let line_num: usize = line_str.parse().ok()?;
    Some((file, line_num))
}

/// Categorize a grep reference line as definition, import, call, or usage.
///
/// Examines the content after the `file:line:` prefix for language-specific
/// patterns to determine the kind of reference.
fn categorize_reference(line: &str, _symbol: &str) -> &'static str {
    // Extract content after file:line: prefix
    let content = if let Some(first_colon) = line.find(':') {
        let rest = &line[first_colon + 1..];
        if let Some(second_colon) = rest.find(':') {
            rest[second_colon + 1..].trim()
        } else {
            rest.trim()
        }
    } else {
        line.trim()
    };

    let lower = content.to_lowercase();

    // 1. Import patterns (check FIRST — some overlap with definitions via `const`)
    if lower.starts_with("use ")
        || lower.starts_with("pub use ")
        || lower.starts_with("import ")
        || lower.starts_with("from ")
        || lower.contains("require(")
        || lower.starts_with("#include")
    {
        return "import";
    }

    // 2. Definition patterns — type/function/class declarations (NOT variable bindings)
    if lower.starts_with("fn ")
        || lower.starts_with("pub fn ")
        || lower.starts_with("pub(crate) fn ")
        || lower.starts_with("async fn ")
        || lower.starts_with("pub async fn ")
        || lower.starts_with("def ")
        || lower.starts_with("async def ")
        || lower.starts_with("function ")
        || lower.starts_with("func ")
        || lower.starts_with("class ")
        || lower.starts_with("pub struct ")
        || lower.starts_with("struct ")
        || lower.starts_with("pub enum ")
        || lower.starts_with("enum ")
        || lower.starts_with("pub trait ")
        || lower.starts_with("trait ")
        || lower.starts_with("interface ")
        || lower.starts_with("type ")
        || lower.starts_with("pub type ")
        || lower.starts_with("pub const ")
        || lower.starts_with("pub static ")
        || lower.starts_with("static ")
    {
        return "definition";
    }

    // 3. Call patterns: contains parentheses (likely a function/method call)
    if content.contains('(') {
        return "call";
    }

    // 4. Everything else is a usage (type annotations, field access, etc.)
    "usage"
}

/// Commands queued by the tool executor for the TUI's BackgroundTaskRegistry.
pub type BgTaskOutputStatus = WorkUnitStatus;

#[derive(Debug, Clone)]
pub struct BgTaskOutputSnapshot {
    pub kind: String,
    pub title: Option<String>,
    pub output: String,
    pub end_offset: u64,
    pub total_bytes: u64,
    pub total_lines: u64,
    pub status: BgTaskOutputStatus,
    pub output_ref: String,
    /// Producer activity observed before reading the live capture, not a byte cursor.
    pub output_revision: Option<u64>,
    pub output_complete: Option<bool>,
}

#[derive(Debug, Clone)]
struct FanoutTaskOutputProjection {
    group_id: String,
    revision: u64,
    snapshot: BgTaskOutputSnapshot,
}

#[derive(Debug, Clone)]
pub struct BgTaskOutputSearchSnapshot {
    pub kind: String,
    pub title: Option<String>,
    pub output: String,
    pub matching_lines: u64,
    pub truncated: bool,
    pub status: BgTaskOutputStatus,
    pub output_ref: String,
    pub output_complete: Option<bool>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BgTaskOutputReadMode {
    Current,
    Historical,
}

async fn request_background_task_output_snapshot(
    executor: &ToolExecutor,
    task_id: &str,
    offset: u64,
    max_bytes: usize,
    latest_if_incomplete: bool,
) -> Result<BgTaskOutputSnapshot, String> {
    let mut tasks = executor.background_tasks.clone();
    if tasks.get(task_id).is_some() {
        return crate::tui::bg_task_proxy::background_task_output_snapshot(
            &mut tasks,
            task_id,
            offset,
            max_bytes,
            latest_if_incomplete,
        )
        .await
        .map_err(|error| format_background_task_error(&error));
    }
    if let Some(ctx) = &executor.spawn_context
        && let Some(state) = ctx
            .spawner
            .child_status_snapshot(&ctx.agent_id)
            .await
            .into_iter()
            .find(|state| state.agent_id == task_id)
    {
        let info = astra_turn_core::orchestration_types::SpawnedAgentInfo::from(&state);
        return Ok(
            crate::tui::bg_task_proxy::background_task_output_snapshot_for_local_agent(
                &info, offset, max_bytes,
            ),
        );
    }
    Err(format_background_task_error(
        &BackgroundTaskError::not_found(task_id),
    ))
}

async fn request_background_task_output_search(
    executor: &ToolExecutor,
    task_id: &str,
    pattern: &str,
    context_lines: usize,
    max_bytes: usize,
) -> Result<BgTaskOutputSearchSnapshot, String> {
    let mut tasks = executor.background_tasks.clone();
    crate::tui::bg_task_proxy::background_task_output_search_snapshot(
        &mut tasks,
        task_id,
        pattern,
        context_lines,
        max_bytes,
    )
    .await
    .map_err(|error| format_background_task_error(&error))
}

async fn background_task_output_view(
    bg_commands: &ToolExecutor,
    task_id: &str,
    requested_offset: Option<u64>,
    max_bytes: usize,
) -> Result<(u64, BgTaskOutputSnapshot), String> {
    let first_offset = requested_offset.unwrap_or(0);
    let first = request_background_task_output_snapshot(
        bg_commands,
        task_id,
        first_offset,
        max_bytes,
        requested_offset.is_none(),
    )
    .await?;
    if requested_offset.is_some()
        || first.kind != "shell"
        || !first.status.is_terminal()
        || first.output_complete == Some(false)
        || first.total_bytes <= max_bytes as u64
    {
        return Ok((first_offset, first));
    }

    // An offset-free shell read is a current-status observation. Anchor it at
    // the latest bounded tail instead of replaying byte zero, which made models
    // paginate megabytes of historical test output just to answer "still running?".
    let tail_offset = first.total_bytes.saturating_sub(max_bytes as u64);
    let tail = request_background_task_output_snapshot(
        bg_commands,
        task_id,
        tail_offset,
        max_bytes,
        false,
    )
    .await?;
    if tail.end_offset >= tail.total_bytes {
        return Ok((tail_offset, tail));
    }

    // A very noisy process may advance between the probe and tail read. Make
    // one bounded correction to stay current without turning the tool itself
    // into an unbounded follower.
    let latest_offset = tail.total_bytes.saturating_sub(max_bytes as u64);
    let latest = request_background_task_output_snapshot(
        bg_commands,
        task_id,
        latest_offset,
        max_bytes,
        false,
    )
    .await?;
    Ok((latest_offset, latest))
}

fn format_background_task_error(error: &BackgroundTaskError) -> String {
    let (task_id, status, detail) = match error {
        BackgroundTaskError::NotFound { task_id } => (
            task_id.as_str(),
            "not_found",
            format!(
                "Background task not found in retained history: {task_id}. It may have expired or never existed; this does not establish whether it ran or caused effects."
            ),
        ),
        BackgroundTaskError::OutputArtifactMissing { task_id, .. } => (
            task_id.as_str(),
            "output_missing",
            "Output artifact missing".to_string(),
        ),
        BackgroundTaskError::OutputUnavailable { task_id, detail } => {
            (task_id.as_str(), "output_unavailable", detail.clone())
        }
        BackgroundTaskError::AlreadyTerminated { task_id } => {
            (task_id.as_str(), "already_terminal", error.to_string())
        }
        BackgroundTaskError::StaleHandle { task_id } => {
            (task_id.as_str(), "stale_handle", error.to_string())
        }
        BackgroundTaskError::CannotStop { task_id } => {
            (task_id.as_str(), "cannot_read", error.to_string())
        }
    };
    serde_json::json!({
        "ok": false,
        "kind": "background_task",
        "task_id": task_id,
        "status": status,
        "error": detail,
    })
    .to_string()
}

fn format_background_task_stop_error(error: &BackgroundTaskError) -> String {
    let (task_id, status, ok, terminal, detail) = match error {
        BackgroundTaskError::NotFound { task_id } => (
            task_id.as_str(),
            "not_found",
            false,
            false,
            format!(
                "Background task not found in retained history: {task_id}. It may have expired or never existed; this does not establish whether it ran or caused effects."
            ),
        ),
        BackgroundTaskError::AlreadyTerminated { task_id } => (
            task_id.as_str(),
            "already_terminal",
            true,
            true,
            format!("Background task {task_id} already finished."),
        ),
        BackgroundTaskError::StaleHandle { task_id } => (
            task_id.as_str(),
            "stale_handle",
            false,
            false,
            format!(
                "Background task {task_id} cannot be stopped because no live process handle is available."
            ),
        ),
        BackgroundTaskError::CannotStop { task_id } => (
            task_id.as_str(),
            "cannot_stop",
            false,
            false,
            format!("Background task {task_id} cannot be stopped in its current state."),
        ),
        BackgroundTaskError::OutputArtifactMissing { task_id, .. }
        | BackgroundTaskError::OutputUnavailable { task_id, .. } => (
            task_id.as_str(),
            "stop_failed",
            false,
            false,
            format!("Background task stop failed: {error}"),
        ),
    };
    let mut response = serde_json::json!({
        "ok": ok,
        "kind": "background_task",
        "task_id": task_id,
        "status": status,
        "terminal": terminal,
    });
    if ok {
        response["message"] = serde_json::Value::String(detail);
    } else {
        response["error"] = serde_json::Value::String(detail);
    }
    response.to_string()
}

fn format_background_task_argument_error(error: &str) -> String {
    serde_json::json!({
        "ok": false,
        "kind": "background_task",
        "status": "invalid_argument",
        "error": error,
    })
    .to_string()
}

fn format_background_task_output(
    task_id: &str,
    offset: u64,
    snapshot: &BgTaskOutputSnapshot,
    read_mode: BgTaskOutputReadMode,
) -> String {
    let kind = if snapshot.kind.trim().is_empty() {
        "shell"
    } else {
        snapshot.kind.trim()
    };
    let live_shell = kind == "shell" && !snapshot.status.is_terminal();
    let mut result = json!({
        "ok": true,
        "task_id": task_id,
        "kind": kind,
        "status": snapshot.status.as_str(),
        "terminal": snapshot.status.is_terminal(),
        "output": snapshot.output,
        "total_bytes": snapshot.total_bytes,
        "total_lines": snapshot.total_lines,
    });
    // A shell title can repeat the full command. The task ID identifies the observation.
    if kind != "shell"
        && let Some(title) = snapshot
            .title
            .as_deref()
            .filter(|title| !title.trim().is_empty())
    {
        result["title"] = json!(title);
    }
    if !snapshot.output_ref.trim().is_empty() {
        result["output_ref"] = json!(snapshot.output_ref);
    }
    if let Some(complete) = snapshot.output_complete {
        result["output_complete"] = json!(complete);
        if !complete {
            result["output_note"] = if live_shell {
                json!("The retained history is incomplete; live output is bounded.")
            } else if kind == "shell" && read_mode == BgTaskOutputReadMode::Current {
                json!("The retained history is incomplete; this is recent available output.")
            } else {
                json!("Only retained output is available; later output may be missing.")
            };
        }
    }
    let actual_start = snapshot
        .end_offset
        .saturating_sub(snapshot.output.len() as u64);
    if snapshot.status.is_terminal()
        && (actual_start > 0 || snapshot.end_offset < snapshot.total_bytes)
    {
        result["window_notice"] = json!(
            "This is only part of the retained output; other output may not be shown, and retained output may expire."
        );
    }
    if live_shell {
        result["note"] = json!(
            "Current snapshot; earlier output may be outside this window and incomplete sensitive values may be withheld."
        );
        if let Some(revision) = snapshot.output_revision {
            result["output_revision"] = json!(revision);
        }
    } else if snapshot.output_complete == Some(false)
        && kind == "shell"
        && read_mode == BgTaskOutputReadMode::Current
    {
        result["note"] =
            json!("Recent bounded output; use offset to inspect the retained history.");
    } else {
        result["offset"] = json!(offset);
        result["next_offset"] = json!(snapshot.end_offset);
        if (read_mode == BgTaskOutputReadMode::Historical || kind != "shell")
            && snapshot.end_offset < snapshot.total_bytes
        {
            result["more_output"] = json!(true);
        }
    }
    if kind == "shell" && snapshot.status == BgTaskOutputStatus::Failed {
        result["diagnosis"] = json!(
            "The failure cause is unverified. Search captured output before assigning a cause; a failed status alone does not establish a flaky test."
        );
    }
    if snapshot.status == BgTaskOutputStatus::Unavailable {
        result["status_note"] = json!(
            "Live observation and control are unavailable. Terminal means waiting cannot continue, not that the underlying work exited; its outcome is unknown. Only retained output is available."
        );
    }
    if live_shell
        && (snapshot.output.contains("[REDACTED:")
            || snapshot.output.contains("[Live output withheld:"))
    {
        result["withheld_output"] = json!(
            "Some output may be redacted or withheld. In the local task panel, the user can press V to inspect the original output. If this client supports user interaction, ask for a non-secret answer; otherwise wait for more output or explain the limitation. Do not rerun a potentially side-effecting command just to change its output."
        );
    }
    result.to_string()
}

fn format_background_task_output_search(
    task_id: &str,
    pattern: &str,
    context_lines: usize,
    snapshot: &BgTaskOutputSearchSnapshot,
) -> String {
    let pattern = astra_text_utils::credential_redaction::redact_credentials_for_display(pattern).0;
    let kind = snapshot.kind.trim();
    let kind = if kind.is_empty() { "shell" } else { kind };
    let status_label = match snapshot.status.as_str() {
        "pending" => "pending",
        "running" => "still running",
        "waiting_for_input" => "needs input",
        "completed" => "completed",
        "failed" => "failed",
        "cancelled" => "stopped",
        other => other,
    };
    let title = snapshot
        .title
        .as_deref()
        .filter(|title| !title.trim().is_empty())
        .map(|title| {
            let title =
                astra_text_utils::credential_redaction::redact_credentials_for_display(title).0;
            format!(" · title {}", title.trim())
        })
        .unwrap_or_default();
    let output_ref = if snapshot.output_ref.trim().is_empty() {
        String::new()
    } else {
        let output_ref = astra_text_utils::credential_redaction::redact_credentials_for_display(
            &snapshot.output_ref,
        )
        .0;
        format!(" · output_ref {output_ref}")
    };
    let truncation = if snapshot.truncated {
        " · result_truncated true"
    } else {
        ""
    };
    let incomplete = if snapshot.output_complete == Some(false) {
        " · output_complete false (search covers captured output only)"
    } else {
        ""
    };
    let header = format!(
        "Search {kind} output {task_id}\npattern {pattern:?} · {} matching {} · context_lines {context_lines} · terminal {} · {status_label}{truncation}{incomplete}{title}{output_ref}",
        snapshot.matching_lines,
        if snapshot.matching_lines == 1 {
            "line"
        } else {
            "lines"
        },
        snapshot.status.is_terminal(),
    );
    let evidence_contract = if snapshot.status == BgTaskOutputStatus::Failed {
        "\nDiagnostic search returns evidence, not a classification. Call a test flaky only after a controlled rerun succeeds or equivalent repeatability evidence exists. Retained output may expire."
    } else {
        "\nRetained output may expire."
    };
    if snapshot.output.trim().is_empty() {
        return format!("{header}\nNo matching output lines.{evidence_contract}");
    }
    format!(
        "{header}\nMatched output:\n{}{evidence_contract}",
        snapshot.output.trim_end()
    )
}

fn format_background_task_output_wait_timeout(
    task_id: &str,
    offset: u64,
    snapshot: &BgTaskOutputSnapshot,
) -> String {
    let mut result: Value = serde_json::from_str(&format_background_task_output(
        task_id,
        offset,
        snapshot,
        BgTaskOutputReadMode::Current,
    ))
    .expect("task output is a JSON object");
    result["wait_result"] = json!("timeout");
    result["notice"] = json!(
        "Observation deadline reached. The task was not stopped and remains available for observation, input when supported, or cancellation."
    );
    result.to_string()
}

fn background_task_output_result_fields(
    task_id: &str,
    snapshot: &BgTaskOutputSnapshot,
    read_mode: BgTaskOutputReadMode,
    block: bool,
) -> serde_json::Map<String, Value> {
    let observation_mode = if block {
        "wait"
    } else {
        match read_mode {
            BgTaskOutputReadMode::Current => "current",
            BgTaskOutputReadMode::Historical => "historical",
        }
    };
    let mut observation = serde_json::json!({
        "task_id": task_id,
        "task_kind": snapshot.kind,
        "status": snapshot.status.as_str(),
        "terminal": snapshot.status.is_terminal(),
        "mode": observation_mode,
        "end_offset": snapshot.end_offset,
        "total_bytes": snapshot.total_bytes,
    });
    if let Some(revision) = snapshot.output_revision {
        observation["output_revision"] = json!(revision);
    }
    if let Some(complete) = snapshot.output_complete {
        observation["output_complete"] = json!(complete);
    }
    serde_json::Map::from_iter([("background_task_observation".to_string(), observation)])
}

fn background_task_output_search_result_fields(
    task_id: &str,
    pattern: &str,
    snapshot: &BgTaskOutputSearchSnapshot,
) -> serde_json::Map<String, Value> {
    serde_json::Map::from_iter([(
        "background_task_observation".to_string(),
        serde_json::json!({
            "task_id": task_id,
            "task_kind": snapshot.kind,
            "status": snapshot.status.as_str(),
            "terminal": snapshot.status.is_terminal(),
            "mode": "diagnostic",
            "pattern": pattern,
            "matching_lines": snapshot.matching_lines,
            "truncated": snapshot.truncated,
            "output_complete": snapshot.output_complete,
        }),
    )])
}

fn background_task_id_arg(args: &Value) -> Result<Option<String>, &'static str> {
    let Some(value) = args.get("task_id") else {
        return Ok(None);
    };
    let Some(raw) = value.as_str() else {
        return Err("task_id must be a non-empty string");
    };
    let id = raw.trim();
    if id.is_empty() {
        return Err("Task id is required");
    }
    Ok(Some(id.to_string()))
}

/// Sandbox basis captured for one foreground exchange. A permission change may
/// replace the root mode overlay but must retain an explicit skill restriction.
#[derive(Clone)]
pub(crate) struct PermissionSandboxBasis {
    pub(crate) baseline: Option<SandboxPolicy>,
    pub(crate) skill_policy: Option<SandboxPolicy>,
}

pub struct ToolExecutor {
    pub(crate) background_tasks: background_tasks::BackgroundTaskRegistry,
    // A task may outlive a turn only when a session owner holds this registry.
    background_tasks_shared: bool,
    pub project_root: PathBuf,
    /// Cloud API base URL — used to proxy memory tool calls through the server
    /// so the server can add user_id for proper multi-user isolation.
    pub cloud_base: Option<String>,
    /// Auth token for cloud proxy calls.
    cloud_token: std::sync::Arc<std::sync::RwLock<Option<String>>>,

    /// Security sandbox policy for tool execution (None = Permissive/legacy).
    ///
    /// Wrapped in `RwLock` so the policy can be swapped per-turn (e.g. skill
    /// sandbox activation) while the executor is shared via `Arc<ToolExecutor>`.
    pub sandbox_policy: std::sync::RwLock<Option<SandboxPolicy>>,
    pub(crate) permission_sandbox_basis: std::sync::Mutex<Option<PermissionSandboxBasis>>,
    /// Request policy published by the canonical permission owner, not selected
    /// by model plan-authoring arguments.
    permission_mode: std::sync::RwLock<crate::cli::permission_manager::PermissionMode>,

    /// Per-turn budget pressure (0.0 = normal, 1.0 = critical).
    /// Set before each tool execution batch, read by tools that produce
    /// variable-size output to scale their limits.
    budget_pressure: std::sync::Mutex<f64>,
    /// Shared-state circuit breaker for process-lived Memoria availability.
    memoria_circuit: astra_tools::memoria::MemoryCircuitBreaker,
    /// Whether the user has been notified about Memoria being down.
    /// Prevents spamming the same warning every turn.
    memoria_notified_down: std::sync::atomic::AtomicBool,
    /// Canonical executor identity used to attribute memory recalls and their
    /// eventual feedback. Isolated sub-runs use their host-owned identity even
    /// when they intentionally have no durable `AgenticLoopState` run id.
    memory_attribution_id: Option<String>,
    /// File state tracker: records mtime after each read/write/edit.
    /// Used for staleness detection (prevent overwriting user edits)
    /// and dedup (skip re-reading unchanged files).
    file_state: std::sync::Arc<std::sync::Mutex<HashMap<PathBuf, FileState>>>,
    convergence_tracker: astra_tools::workspace_observation::DesiredStateConvergenceTracker,
    convergence_authority: String,
    /// Optional progress sink for the *currently running* bash
    /// invocation. `stream_render::execute_tool` installs a fresh
    /// sink before dispatching bash and clears it on completion,
    /// so the sink pointer is alive only for the duration of a
    /// single in-flight call. Read by `shell_ops`/`edge_tools::shell`
    /// wait loops to record byte/line counters; polled by a
    /// `StreamEvent::ToolOutput` ticker.
    pub(crate) bash_progress_sink:
        std::sync::RwLock<Option<std::sync::Arc<crate::cli::chat_stream::ToolProgressSink>>>,
    /// Optional passive LSP sessions (rust-analyzer, typescript-language-server).
    passive_lsp: passive_lsp::PassiveLspManager,
    /// MCP routing snapshot. Manager and MCP schemas are installed together so
    /// `tool_search(select:mcp__*)` sees the same discovery snapshot as
    /// execution.
    mcp_runtime: std::sync::RwLock<EdgeMcpRuntimeSnapshot>,
    /// File edit journal — records before-state of every file write for undo.
    /// Wrapped in Arc so the chat session can share the journal across turns.
    pub file_journal:
        std::sync::Arc<std::sync::Mutex<astra_turn_core::file_edit_journal::FileEditJournal>>,
    /// MatrixOne snapshot journal — records captured pre-state snapshots so the
    /// executor can perform a bounded restore without reconstructing tool history.
    pub(crate) database_snapshot_journal:
        std::sync::Arc<std::sync::Mutex<mo_tools::DatabaseSnapshotRollbackJournal>>,

    /// Shared session workspace selection and transition guard.
    pub(crate) worktree_owner: std::sync::Arc<std::sync::Mutex<worktree::WorktreeSessionOwner>>,
    /// Session-state rollback journal — records bounded self-mod mutations so
    /// same-turn rollback can restore prior in-memory session state.
    session_state_journal:
        std::sync::Arc<std::sync::Mutex<session_state::SessionStateRollbackJournal>>,
    /// Current turn index for file journal entries. Set externally per-turn.
    pub journal_turn_index: std::sync::atomic::AtomicU32,
    /// Active worktree session state. When set, `effective_project_root()` returns
    /// the worktree path instead of the original `project_root`.
    worktree_session: std::sync::Arc<std::sync::Mutex<Option<WorktreeSession>>>,
    worktree_transition: std::sync::Arc<tokio::sync::RwLock<()>>,
    /// Presentation control for this caller's current waits. Releasing it
    /// neither transfers task ownership nor sends process input.
    pub(crate) foreground_wait_control: astra_tools::detach::ForegroundWaitControl,
    /// Optional agent spawning context for `agent(action='spawn'|'get_result')`.
    pub spawn_context: Option<agent_spawning::AgentActionContext>,
    /// CLI has no trusted natural-language binder for inherited descendant
    /// requirements. A constrained child must not delegate without one.
    delegation_requires_admission: bool,
    /// A read-only child has no shell capability. Typed observation tools are
    /// the only execution surface that remains available under this ceiling.
    read_only_execution: bool,
    /// Effective request setting, published after payload preparation. This
    /// bounded snapshot is copied into each child admission context.
    parent_model_reasoning:
        std::sync::Mutex<Option<astra_turn_core::orchestration_spawn_tool::ParentModelReasoning>>,
    /// Optional canonical observability session for introspection.
    /// Provides access to per-turn context assembly traces, timing data,
    /// and drift detection.
    pub observability_session: Option<
        std::sync::Arc<std::sync::RwLock<astra_runtime::observability::ObservabilitySession>>,
    >,
    /// Budget-adaptive introspection snapshot, updated each turn by the
    /// execution phase. The `introspect` tool reads this to return runtime
    /// state to the model.
    introspect_snapshot:
        std::sync::Arc<std::sync::RwLock<Option<astra_turn_core::introspect::IntrospectSnapshot>>>,
    /// Session id for persisting self-modification state and serving `astra self`
    /// compatible diagnostics from inside the live agent loop.
    active_session_id: std::sync::Mutex<Option<String>>,
    /// Concrete model selected for the active turn/session. This is the
    /// source used by self-introspection tools; it is set by the CLI turn
    /// boundary and never inferred from a tool surface default.
    current_model: std::sync::RwLock<Option<String>>,
    /// Effective per-turn input budget for the active model/config. This is
    /// populated at the CLI turn boundary so first-round introspection does not
    /// need to infer context capacity from pressure percentages.
    current_effective_input_budget_tokens: std::sync::RwLock<Option<u64>>,
    /// Full provider context window from the server model registry for the
    /// active model. Kept separate from effective input budget so introspection
    /// can answer both questions without guessing.
    current_context_window_tokens: std::sync::RwLock<Option<u64>>,
    /// Per-turn mutation accounting for adjust_config governor.
    /// (turn_number, mutations_applied_on_turn)
    self_mod_mutation_counter: std::sync::Mutex<(u32, u32)>,
    /// Shared implementation host for explicitly delegated tools.
    default_executor: astra_tools::executor::DefaultToolExecutor,
    /// Schemas declared by CLI-side providers except CLI MCP
    /// (server service, control plane, and CLI local executor). MCP schemas live
    /// in `mcp_runtime` so routing ownership and discovery data stay atomic.
    cli_local_provider_schemas: std::sync::RwLock<Vec<Value>>,
    /// Atomic snapshot of the current visible/deferred execution surface.
    ///
    /// Visible and activatable names are read together by admission and
    /// activation paths. Keeping them behind one lock prevents impossible
    /// mixed snapshots such as "new activatable names with old visible names".
    current_tool_surface: std::sync::RwLock<ToolSurfaceNames>,
    /// Cached plan-mode authoring flag keyed by the session it was
    /// computed for. Mirrors the server-side write guard so a CLI run
    /// that talks to the same plan store cannot bypass plan mode by
    /// routing mutations through the local executor (session b4cef5bb
    /// regression). The session key is load-bearing: web-agent and
    /// scripted callers may reuse one executor across sessions, so a
    /// `Some(true)` probe for session A must never block writes in
    /// session B.
    plan_mode_authoring_cache: std::sync::Arc<tokio::sync::RwLock<Option<(String, bool)>>>,
    /// Per-turn ask-user channel — the host swaps a fresh sender in
    /// before each turn so the `ask_user` tool can reach the
    /// bottom-pane overlay.
    ask_user_request_tx: std::sync::Mutex<Option<crate::cli::chat_stream::AskUserRequestTx>>,
    /// Avoid presenting the same recovery prompt for parallel tool calls.
    workspace_recovery_prompt: tokio::sync::Mutex<Option<PathBuf>>,
    /// Per-turn plan-review channel — installed by the host before
    /// each turn so `exit_plan_mode` can surface the dedicated
    /// plan-review overlay (scrollable plan body + 4-way radio).
    /// Separate from `ask_user_request_tx` because the plan overlay
    /// renders a markdown body, not the question/option layout
    /// `ask_user` needs.
    plan_review_request_tx: std::sync::Mutex<Option<crate::cli::chat_stream::PlanReviewRequestTx>>,
    /// Slot recording a permission-mode switch that the user
    /// confirmed inside a tool overlay (currently `exit_plan_mode`'s
    /// 4-option dialog). The host drains this slot at the start of
    /// the next turn — applying mid-turn would race the agentic
    /// loop's borrow of `perm_manager`.
    pending_permission_mode_change:
        std::sync::Mutex<Option<crate::cli::permission_manager::PermissionMode>>,
    /// One-shot schema boost for the next agentic round. Used by
    /// `exit_plan_mode` so the model immediately regains the core
    /// edit tools (`bash` / `read_file` / `write_file` /
    /// `str_replace`) after the user approves execution.
    pending_round_tool_boost: std::sync::Mutex<Option<Vec<String>>>,
}

impl ToolExecutor {
    pub(crate) fn acknowledge_delivered_task_result(
        &self,
        tool: &str,
        fields: Option<&serde_json::Map<String, Value>>,
    ) {
        let observation = fields.and_then(|fields| fields.get("background_task_observation"));
        if tool == "task_output"
            && let Some(observation) = observation
        {
            // This acknowledges delivery of the terminal fact, not every
            // byte of output. Truncation and retention remain explicit.
            if observation.get("task_kind").and_then(Value::as_str) == Some("shell")
                && observation.get("terminal").and_then(Value::as_bool) == Some(true)
                && let Some(id) = observation.get("task_id").and_then(Value::as_str)
                && fields
                    .and_then(|fields| fields.get("wait_result"))
                    .and_then(Value::as_str)
                    != Some("timeout")
                && fields
                    .and_then(|fields| fields.get("task"))
                    .is_some_and(|task| {
                        task.get("task_id").and_then(Value::as_str) == Some(id)
                            && (task.get("status") == observation.get("status")
                                || (task.get("status").and_then(Value::as_str) == Some("killed")
                                    && observation.get("status").and_then(Value::as_str)
                                        == Some("cancelled")))
                    })
            {
                self.background_tasks.acknowledge_terminal(id);
            }
        } else {
            // With no output snapshot, an unknown execution fact can still
            // be delivered explicitly (for example, unavailable capture).
            for id in unknown_shell_tasks(tool, fields) {
                self.background_tasks.acknowledge_terminal(id);
            }
            if tool == "task_output"
                && let Some(task) = fields.and_then(|fields| fields.get("task"))
                && task
                    .get("restored_output_unavailable")
                    .and_then(Value::as_bool)
                    == Some(true)
                && let Some(id) = task.get("task_id").and_then(Value::as_str)
            {
                self.background_tasks.acknowledge_terminal(id);
            }
        }
    }

    pub(crate) fn shell_task_controls_available(&self) -> bool {
        self.background_tasks_shared && !self.read_only_execution
    }

    pub(crate) fn bound_local_tool_schemas(&self) -> Vec<Value> {
        let mut schemas = local_tool_schemas();
        if !self.shell_task_controls_available() {
            astra_tools::schemas::hide_shell_task_controls(&mut schemas);
        }
        schemas
    }

    pub(crate) fn set_read_only_execution(&mut self) {
        self.read_only_execution = true;
    }

    pub(crate) fn apply_runtime_permission_sandbox(
        &self,
        mode: crate::cli::permission_manager::PermissionMode,
    ) {
        *astra_core::sync_poison::recover_rwlock_write(&self.permission_mode) = mode;
        let basis = astra_core::sync_poison::recover_mutex_lock(&self.permission_sandbox_basis);
        let Some(basis) = basis.as_ref() else {
            return;
        };
        let next = basis.skill_policy.clone().or_else(|| {
            (mode != crate::cli::permission_manager::PermissionMode::Bypass)
                .then(|| basis.baseline.clone())
                .flatten()
        });
        *astra_core::sync_poison::recover_rwlock_write(&self.sandbox_policy) = next;
    }

    /// Retain explicitly added directories when bypass mode removes the
    /// active sandbox overlay for a turn.
    fn additional_workspace_paths(&self) -> Vec<PathBuf> {
        let basis = astra_core::sync_poison::recover_mutex_lock(&self.permission_sandbox_basis);
        let policy = astra_core::sync_poison::recover_rwlock_read(&self.sandbox_policy);
        policy
            .as_ref()
            .or_else(|| basis.as_ref().and_then(|basis| basis.baseline.as_ref()))
            .map(|policy| policy.non_default_allowed_paths().cloned().collect())
            .unwrap_or_default()
    }

    pub fn new(project_root: impl Into<PathBuf>) -> Self {
        let root: PathBuf = project_root.into();
        let sandbox = astra_runtime::tool_sandbox::SandboxPolicy::for_project(&root);
        let worktree_owner = std::sync::Arc::new(std::sync::Mutex::new(
            worktree::WorktreeSessionOwner::default(),
        ));
        let (worktree_session, worktree_transition) = {
            let owner = worktree_owner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            (owner.active_session.clone(), owner.transition.clone())
        };
        let executor = Self {
            background_tasks: background_tasks::BackgroundTaskRegistry::new(
                std::env::temp_dir()
                    .join("astra")
                    .join("bg_tasks")
                    .join(uuid::Uuid::new_v4().to_string()),
            ),
            background_tasks_shared: false,
            project_root: root.clone(),
            cloud_base: None,
            cloud_token: std::sync::Arc::new(std::sync::RwLock::new(None)),
            // TODO: Consider using a zeroize-capable wrapper for tokens to prevent
            // memory-resident secrets from lingering after drop.

            // GitHub API is external traffic (api.github.com), so it honours
            // HTTPS_PROXY/ALL_PROXY via the authoritative helper in astra_core::net.
            // See core/src/net.rs for the workspace proxy policy (3e3d6fa8).
            cli_local_provider_schemas: std::sync::RwLock::new(Vec::new()),
            current_tool_surface: std::sync::RwLock::new(ToolSurfaceNames::default()),
            sandbox_policy: std::sync::RwLock::new(Some(sandbox)),
            permission_sandbox_basis: std::sync::Mutex::new(None),
            permission_mode: std::sync::RwLock::new(
                crate::cli::permission_manager::PermissionMode::Prompt,
            ),

            budget_pressure: std::sync::Mutex::new(0.0),
            memoria_circuit: astra_tools::memoria::MemoryCircuitBreaker::default(),
            memoria_notified_down: std::sync::atomic::AtomicBool::new(false),
            memory_attribution_id: None,
            file_state: std::sync::Arc::new(std::sync::Mutex::new(HashMap::new())),
            convergence_tracker: Default::default(),
            convergence_authority: uuid::Uuid::new_v4().to_string(),
            bash_progress_sink: std::sync::RwLock::new(None),
            passive_lsp: passive_lsp::PassiveLspManager::new(),
            mcp_runtime: std::sync::RwLock::new(EdgeMcpRuntimeSnapshot::default()),
            file_journal: std::sync::Arc::new(std::sync::Mutex::new(
                astra_turn_core::file_edit_journal::FileEditJournal::default(),
            )),
            database_snapshot_journal: std::sync::Arc::new(std::sync::Mutex::new(
                mo_tools::DatabaseSnapshotRollbackJournal::default(),
            )),

            worktree_owner,
            session_state_journal: std::sync::Arc::new(std::sync::Mutex::new(
                session_state::SessionStateRollbackJournal::default(),
            )),
            journal_turn_index: std::sync::atomic::AtomicU32::new(0),
            worktree_session,
            worktree_transition,
            foreground_wait_control: astra_tools::detach::ForegroundWaitControl::default(),
            spawn_context: None,
            delegation_requires_admission: false,
            read_only_execution: false,
            parent_model_reasoning: std::sync::Mutex::new(None),
            observability_session: None,
            introspect_snapshot: std::sync::Arc::new(std::sync::RwLock::new(None)),
            active_session_id: std::sync::Mutex::new(None),
            current_model: std::sync::RwLock::new(None),
            current_effective_input_budget_tokens: std::sync::RwLock::new(None),
            current_context_window_tokens: std::sync::RwLock::new(None),
            self_mod_mutation_counter: std::sync::Mutex::new((0, 0)),
            default_executor: astra_tools::executor::DefaultToolExecutor::new(
                astra_tools::ToolContext {
                    project_root: root.clone(),
                    workspace_root: root.clone(),
                    user_id: String::new(),
                    session_id: String::new(),
                    sandbox: astra_tools::SandboxConfig::standard(&root),
                    cancel_token: None,
                },
            )
            .with_bash_preflight(astra_turn_core::permission::path_sensitivity::bash_path_preflight)
            .with_local_network(astra_tools::web_fetch::configured_fake_ip_policy()),
            plan_mode_authoring_cache: std::sync::Arc::new(tokio::sync::RwLock::new(None)),
            ask_user_request_tx: std::sync::Mutex::new(None),
            workspace_recovery_prompt: tokio::sync::Mutex::new(None),
            plan_review_request_tx: std::sync::Mutex::new(None),
            pending_permission_mode_change: std::sync::Mutex::new(None),
            pending_round_tool_boost: std::sync::Mutex::new(None),
        };
        #[cfg(test)]
        {
            executor.install_default_test_visible_surface();
        }
        executor
    }

    #[cfg(test)]
    fn install_default_test_visible_surface(&self) {
        let mut schemas = all_tool_schemas();
        schemas.extend(CLI_LOCAL_EXECUTOR_TOOL_NAMES.iter().map(|name| {
            serde_json::json!({
                "type": "function",
                "function": {
                    "name": name,
                    "description": "test-only local executor surface",
                    "parameters": {"type": "object", "properties": {}}
                }
            })
        }));
        let mut guard =
            rwlock_write_reset_on_poison(&self.current_tool_surface, "current_tool_surface");
        *guard = ToolSurfaceNames::installed_with_schemas(schemas, HashSet::new());
    }

    /// Install the per-turn `ask_user` channel so tools can surface a
    /// TUI overlay for confirmations.
    /// `None` clears the slot — passed at turn boundaries so a stale
    /// sender never leaks across turns.
    pub fn set_ask_user_request_tx(&self, tx: Option<crate::cli::chat_stream::AskUserRequestTx>) {
        let mut guard = self.ask_user_request_tx.lock().unwrap_or_else(|e| {
            tracing::error!(
                "ask_user_request_tx lock poisoned; recovering and overwriting stale sender"
            );
            e.into_inner()
        });
        *guard = tx;
    }

    async fn confirm_workspace_recovery_in_tui(
        &self,
        root: &std::path::Path,
        cancel: Option<&tokio_util::sync::CancellationToken>,
    ) -> bool {
        use crate::cli::chat_stream::{AskUserRequest, AskUserResponse};

        let Some(tx) = self
            .ask_user_request_tx
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
        else {
            return false;
        };
        let root_key = root.canonicalize().unwrap_or_else(|_| root.to_path_buf());
        let (mut prompt_guard, waited) = match self.workspace_recovery_prompt.try_lock() {
            Ok(guard) => (guard, false),
            Err(_) => {
                let guard = if let Some(cancel) = cancel {
                    tokio::select! {
                        biased;
                        _ = cancel.cancelled() => return false,
                        guard = self.workspace_recovery_prompt.lock() => guard,
                    }
                } else {
                    self.workspace_recovery_prompt.lock().await
                };
                (guard, true)
            }
        };
        let recovery = if let Some(cancel) = cancel {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return false,
                result = astra_tools::workspace_observation::begin_workspace_recovery(root) => result,
            }
        } else {
            astra_tools::workspace_observation::begin_workspace_recovery(root).await
        };
        let Ok(recovery) = recovery else {
            return false;
        };
        if !recovery.ownership_is_unsettled() {
            return true;
        }
        if waited && prompt_guard.as_ref() == Some(&root_key) {
            return false;
        }
        *prompt_guard = None;
        let prompt = astra_tools::AskUserPrompt {
            context: Some(format!("Workspace: {}", root.display())),
            questions: vec![astra_tools::AskUserQuestion {
                id: Some("workspace_recovery".into()),
                header: "Earlier work".into(),
                question: "Earlier work may still be changing files. Has it stopped?".into(),
                options: ["Not sure", "It has stopped"]
                    .into_iter()
                    .map(|label| astra_tools::AskUserChoice {
                        label: label.into(),
                        description: None,
                        preview: None,
                    })
                    .collect(),
                multi_select: false,
                allow_freeform: false,
            }],
            timeout_ms: None,
        };
        let (response_tx, response_rx) = tokio::sync::oneshot::channel();
        if crate::cli::chat_stream::enqueue_interactive_request(
            &tx,
            AskUserRequest {
                prompt,
                response_tx,
            },
        )
        .is_err()
        {
            return false;
        }
        let response = if let Some(cancel) = cancel {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return false,
                response = response_rx => response,
            }
        } else {
            response_rx.await
        };
        let Ok(AskUserResponse::Submitted(answers)) = response else {
            return false;
        };
        if !answers.answers.iter().any(|answer| {
            answer.id.as_deref() == Some("workspace_recovery")
                && answer.answers.as_slice() == ["It has stopped"]
        }) {
            *prompt_guard = Some(root_key);
            return false;
        }
        recovery.confirm().await.is_ok()
    }

    async fn confirm_current_workspace_in_tui(
        &self,
        cancel: Option<&tokio_util::sync::CancellationToken>,
    ) -> bool {
        use crate::cli::chat_stream::{AskUserRequest, AskUserResponse};
        let Some(tx) = self
            .ask_user_request_tx
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
        else {
            return false;
        };
        let Ok(workspace) =
            astra_tools::workspace_observation::begin_workspace_recovery(&self.project_root).await
        else {
            return false;
        };
        let prompt = astra_tools::AskUserPrompt {
            context: Some(format!("Current directory: {}", self.project_root.display())),
            questions: vec![astra_tools::AskUserQuestion {
                id: Some("workspace_selection".into()),
                header: "Workspace".into(),
                question: "The saved workspace could not be recovered. Use this directory for the session?".into(),
                options: ["Not now", "Use this directory"].into_iter().map(|label| astra_tools::AskUserChoice {
                    label: label.into(), description: None, preview: None,
                }).collect(),
                multi_select: false,
                allow_freeform: false,
            }],
            timeout_ms: None,
        };
        let (response_tx, response_rx) = tokio::sync::oneshot::channel();
        if crate::cli::chat_stream::enqueue_interactive_request(
            &tx,
            AskUserRequest {
                prompt,
                response_tx,
            },
        )
        .is_err()
        {
            return false;
        }
        let response = if let Some(cancel) = cancel {
            tokio::select! { biased; _ = cancel.cancelled() => return false, response = response_rx => response }
        } else {
            response_rx.await
        };
        workspace.binding_is_unchanged()
            && matches!(response, Ok(AskUserResponse::Submitted(answers)) if answers.answers.iter().any(|answer| {
                answer.id.as_deref() == Some("workspace_selection") && answer.answers.as_slice() == ["Use this directory"]
            }))
    }

    pub(super) async fn acquire_local_workspace_lease(
        &self,
        root: &std::path::Path,
        additional_roots: &[PathBuf],
        cancel: Option<&tokio_util::sync::CancellationToken>,
        max_wait: std::time::Duration,
        admission_deadline: Option<std::time::Instant>,
    ) -> Result<
        astra_tools::workspace_observation::WorkspaceObservationLease,
        astra_tools::workspace_observation::WorkspaceLeaseFailure,
    > {
        use astra_tools::workspace_observation::{
            WorkspaceLeaseFailure, acquire_workspace_mutation_lease_with_paths,
        };

        let mut remaining = max_wait;
        let mut confirmed = std::collections::HashSet::new();
        loop {
            if cancel.is_some_and(tokio_util::sync::CancellationToken::is_cancelled) {
                return Err(WorkspaceLeaseFailure::Cancelled);
            }
            let attempt_wait = admission_deadline
                .map(|deadline| {
                    remaining.min(deadline.saturating_duration_since(std::time::Instant::now()))
                })
                .unwrap_or(remaining);
            if attempt_wait.is_zero() {
                return Err(WorkspaceLeaseFailure::Contended);
            }
            let started = std::time::Instant::now();
            let result = acquire_workspace_mutation_lease_with_paths(
                root,
                additional_roots,
                cancel,
                attempt_wait,
            )
            .await;
            remaining = remaining.saturating_sub(started.elapsed());
            if !matches!(&result, Err(WorkspaceLeaseFailure::OwnershipUnsettled)) {
                return result;
            }
            let blocked = self.unsettled_workspace_root(root, additional_roots);
            let key = blocked.canonicalize().unwrap_or_else(|_| blocked.clone());
            if !confirmed.insert(key) {
                return result;
            }
            // Human confirmation does not consume a command's execution or
            // lock-contention budget. A server admission deadline still applies.
            let confirmation = self.confirm_workspace_recovery_in_tui(&blocked, cancel);
            let accepted = if let Some(deadline) = admission_deadline {
                tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), confirmation)
                    .await
                    .map_err(|_| WorkspaceLeaseFailure::Contended)?
            } else {
                confirmation.await
            };
            if !accepted {
                return if cancel.is_some_and(tokio_util::sync::CancellationToken::is_cancelled) {
                    Err(WorkspaceLeaseFailure::Cancelled)
                } else {
                    result
                };
            }
        }
    }

    fn unsettled_workspace_root(&self, root: &Path, additional_roots: &[PathBuf]) -> PathBuf {
        std::iter::once(root)
            .chain(additional_roots.iter().map(PathBuf::as_path))
            .map(|path| {
                if path.is_file() {
                    path.parent().unwrap_or(path)
                } else {
                    path
                }
            })
            .find(|path| {
                astra_tools::workspace_observation::workspace_ownership_is_unsettled(path)
                    == Some(true)
            })
            .unwrap_or(root)
            .to_path_buf()
    }

    /// Install the per-turn plan-review channel so `exit_plan_mode`
    /// can surface the dedicated plan-approval overlay. Cleared at
    /// turn boundaries to keep stale senders from leaking into
    /// background sub-runs that share the same `Arc<ToolExecutor>`.
    pub fn set_plan_review_request_tx(
        &self,
        tx: Option<crate::cli::chat_stream::PlanReviewRequestTx>,
    ) {
        let mut guard = self.plan_review_request_tx.lock().unwrap_or_else(|e| {
            tracing::error!(
                "plan_review_request_tx lock poisoned; recovering and overwriting stale sender"
            );
            e.into_inner()
        });
        *guard = tx;
    }

    /// Drain a permission-mode change recorded by a tool overlay (see
    /// `pending_permission_mode_change`). Returns the requested mode
    /// once and clears the slot. Called at turn start by the loop host.
    pub fn take_pending_permission_mode_change(
        &self,
    ) -> Option<crate::cli::permission_manager::PermissionMode> {
        self.pending_permission_mode_change
            .lock()
            .ok()
            .and_then(|mut g| g.take())
    }

    /// Drain a one-shot list of tool names that should be force-injected into
    /// the next agentic round's schema selection.
    pub fn take_pending_round_tool_boost(&self) -> Option<Vec<String>> {
        self.pending_round_tool_boost
            .lock()
            .ok()
            .and_then(|mut g| g.take())
    }

    /// Set the spawn context for agent spawning.
    pub fn with_spawn_context(mut self, ctx: agent_spawning::AgentActionContext) -> Self {
        *self.parent_model_reasoning.lock_recover() = ctx.parent_model_reasoning.clone();
        self.spawn_context = Some(ctx);
        #[cfg(test)]
        {
            self.install_default_test_visible_surface();
        }
        self
    }

    pub(crate) fn require_delegation_admission(mut self, required: bool) -> Self {
        self.delegation_requires_admission = required;
        self
    }

    pub(crate) fn publish_parent_model_reasoning(
        &self,
        offering_id: Option<&str>,
        resolved_model_name: Option<&str>,
        thinking: astra_turn_core::thinking_config::ThinkingConfig,
    ) {
        *self.parent_model_reasoning.lock_recover() = offering_id.map(|offering_id| {
            astra_turn_core::orchestration_spawn_tool::ParentModelReasoning {
                selection: astra_turn_types::ModelSelection {
                    offering_id: offering_id.to_string(),
                },
                resolved_model_name: resolved_model_name.map(str::to_string),
                thinking,
            }
        });
    }

    fn spawn_context_for_admission(&self) -> Option<agent_spawning::AgentActionContext> {
        let mut context = self.spawn_context.clone()?;
        context.parent_model_reasoning = self.parent_model_reasoning_snapshot();
        Some(context)
    }

    pub(crate) fn parent_model_reasoning_snapshot(
        &self,
    ) -> Option<astra_turn_core::orchestration_spawn_tool::ParentModelReasoning> {
        self.parent_model_reasoning.lock_recover().clone()
    }

    /// Bind memory calls to one host-owned producer identity.
    pub fn with_memory_attribution_id(mut self, producer_id: impl Into<String>) -> Self {
        let producer_id = producer_id.into();
        self.memory_attribution_id = (!producer_id.trim().is_empty()).then_some(producer_id);
        self
    }

    /// Install schemas declared by CLI-side providers so
    /// `tool_search(select:NAME)` can resolve provider-owned dynamic tools. MCP
    /// schemas are rejected here: they require an MCP runtime binding and must
    /// be installed through `install_mcp_bundle`.
    ///
    /// Poison handling: provider schemas are a rebuildable cache. Reset cached
    /// state on poison instead of reusing possibly half-written inner data.
    pub fn set_cli_local_provider_schemas(&self, schemas: Vec<Value>) {
        let mut dropped_mcp_schema_names = Vec::new();
        let schemas = schemas
            .into_iter()
            .filter(|schema| {
                let Some(name) = astra_turn_core::tool::schema::tool_schema_name(schema) else {
                    return true;
                };
                if astra_runtime_env::is_mcp_namespaced_tool_name(name) {
                    dropped_mcp_schema_names.push(name.to_string());
                    return false;
                }
                true
            })
            .collect();
        if !dropped_mcp_schema_names.is_empty() {
            tracing::warn!(
                target: "astra.cli.capacity_provider",
                dropped = ?dropped_mcp_schema_names,
                "dropped MCP schemas from CLI local provider; install them through the MCP runtime provider"
            );
        }

        let mut guard = rwlock_write_reset_on_poison(
            &self.cli_local_provider_schemas,
            "cli_local_provider_schemas",
        );
        *guard = schemas;
    }

    /// Install MCP routing and schemas from one discovery snapshot.
    pub fn install_mcp_bundle(
        &mut self,
        manager: std::sync::Arc<tokio::sync::RwLock<crate::mcp_client::McpClientManager>>,
        schemas: Vec<Value>,
    ) {
        let mut guard = rwlock_write_reset_on_poison(&self.mcp_runtime, "mcp_runtime");
        *guard = EdgeMcpRuntimeSnapshot {
            manager: Some(manager),
            schemas,
        };
    }

    /// Install the visible `tools[]` names for the current LLM request.
    pub fn set_current_visible_tool_schemas(&self, schemas: &[Value]) {
        let visible_schemas = self.runtime_bound_tool_schemas(schemas.to_vec());
        let mut guard =
            rwlock_write_reset_on_poison(&self.current_tool_surface, "current_tool_surface");
        let activatable = guard.activatable().cloned().unwrap_or_default();
        *guard = ToolSurfaceNames::installed_with_schemas(visible_schemas, activatable);
    }

    /// Install the names that this turn's deferred manifest allows
    /// `tool_search(select:NAME)` to activate.
    pub fn set_current_activatable_tool_names(&self, names: HashSet<String>) {
        let names = self.runtime_bound_tool_names(names);
        let mut guard =
            rwlock_write_reset_on_poison(&self.current_tool_surface, "current_tool_surface");
        let visible = guard.visible().cloned().unwrap_or_default();
        let visible_schemas = guard.visible_schemas().unwrap_or_default().to_vec();
        *guard = ToolSurfaceNames::Installed {
            visible,
            activatable: names,
            visible_schemas: std::sync::Arc::new(visible_schemas),
        };
    }

    /// Reconcile a Server-owned wire-schema admission into the Edge executor.
    ///
    /// This does not widen runtime capabilities: the tool must still have a
    /// local public-schema binding, and argument validation, permission and
    /// sandbox gates remain in the normal execution path.  It only removes a
    /// second, stale deferred-surface decision after the Server already made
    /// the authoritative per-round admission decision.
    pub(crate) fn accept_server_tool_surface_admission(&self, name: &str) -> Result<(), String> {
        if !self.tool_has_public_schema_runtime_binding(name) {
            return Err(format!(
                "Server admitted tool '{name}', but this Edge has no executable public-schema binding"
            ));
        }

        let mut surface = rwlock_write_reset_on_poison(
            &self.current_tool_surface,
            "current_tool_surface_server_admission",
        );
        match &mut *surface {
            ToolSurfaceNames::Uninstalled => {
                *surface =
                    ToolSurfaceNames::installed(HashSet::from([name.to_string()]), HashSet::new());
            }
            ToolSurfaceNames::Installed { visible, .. } => {
                visible.insert(name.to_string());
            }
        }
        Ok(())
    }

    /// Install the exact current surface in one write.
    ///
    /// Use this when both visible and activatable names are derived from the
    /// same payload assembly pass. It prevents readers from observing a
    /// half-updated surface between two setter calls.
    pub fn set_current_tool_surface(
        &self,
        visible_schemas: &[Value],
        activatable_names: HashSet<String>,
    ) {
        let visible_schemas = self.runtime_bound_tool_schemas(visible_schemas.to_vec());
        let activatable = self.runtime_bound_tool_names(activatable_names);
        let mut guard =
            rwlock_write_reset_on_poison(&self.current_tool_surface, "current_tool_surface");
        *guard = ToolSurfaceNames::installed_with_schemas(visible_schemas, activatable);
    }

    #[cfg(test)]
    pub(crate) fn clear_current_tool_surface_for_tests(&self) {
        *rwlock_write_reset_on_poison(
            &self.current_tool_surface,
            "current_tool_surface_test_clear",
        ) = ToolSurfaceNames::default();
    }

    /// Inspect the current admitted surface and discovered provider policies.
    /// This reads existing snapshots; it does not discover or invoke providers.
    pub(crate) async fn current_surface_requires_workspace_coordination(&self) -> bool {
        let registry = runtime_env_builtin_registry();
        let visible = self.current_visible_tool_schemas_snapshot();
        let deferred = self.current_activatable_tool_names_snapshot();
        for name in visible
            .iter()
            .filter_map(astra_turn_core::tool::schema::tool_schema_name)
            .chain(deferred.iter().map(String::as_str))
        {
            if registry
                .get(name)
                .is_some_and(|spec| spec.effect.writes_workspace || spec.required.shell)
                || astra_tools::executor::may_require_workspace_serialization(name)
            {
                return true;
            }
            if astra_runtime_env::is_mcp_namespaced_tool_name(name)
                && let Ok((_, prepared)) = self.prepare_mcp_tool_call(name).await
                && prepared.policy().effect == astra_turn_types::ResolvedToolEffect::Mutating
            {
                return true;
            }
        }
        false
    }

    /// Snapshot the exact names of deferred tools that the current prompt
    /// currently advertises. Used by the host to keep its validator-side
    /// `deferred_tool_names` set in lockstep with what the prompt rendered.
    pub fn current_activatable_tool_names_snapshot(&self) -> HashSet<String> {
        self.current_tool_surface_snapshot("current_tool_surface_snapshot")
            .activatable()
            .cloned()
            .unwrap_or_default()
    }

    /// Snapshot the exact provider-facing schemas from the last outbound
    /// request.  Retention uses this structural snapshot so a follow-up
    /// surface never replaces a compact/provider-specific schema with the
    /// richer canonical catalog entry.
    pub fn current_visible_tool_schemas_snapshot(&self) -> Vec<Value> {
        self.current_tool_surface_snapshot("current_visible_tool_schemas_snapshot")
            .visible_schemas()
            .map(|schemas| schemas.to_vec())
            .unwrap_or_default()
    }

    fn current_searchable_tool_names(&self) -> Option<HashSet<String>> {
        let surface = self.current_tool_surface_snapshot("current_tool_surface_search_pool");

        astra_turn_core::tool::deferred_activation::searchable_runtime_bound_tool_names(
            &surface,
            |name| self.tool_has_public_schema_runtime_binding(name),
        )
    }

    fn current_tool_surface_snapshot(&self, label: &str) -> ToolSurfaceNames {
        rwlock_read_clone_or_default(&self.current_tool_surface, label)
    }

    fn runtime_bound_tool_names(&self, names: HashSet<String>) -> HashSet<String> {
        astra_turn_core::tool::deferred_activation::runtime_bound_tool_names(names, |name| {
            self.tool_has_public_schema_runtime_binding(name)
        })
    }

    pub(crate) fn runtime_bound_tool_schemas(&self, schemas: Vec<Value>) -> Vec<Value> {
        schemas
            .into_iter()
            .filter(|schema| {
                astra_turn_core::tool::schema::tool_schema_name(schema).is_some_and(|name| {
                    self.tool_has_public_schema_runtime_binding(name)
                        && runtime_env_builtin_registry().permits_work_execution_role(name, false)
                })
            })
            .collect()
    }

    fn runtime_available_tool_schemas(&self) -> Vec<Value> {
        let mut schemas = self.bound_local_tool_schemas();
        schemas.extend(self.provider_owned_schemas_snapshot("shared_tool_executor_surface"));
        let mut seen = HashSet::new();
        let mut schemas: Vec<Value> = self
            .runtime_bound_tool_schemas(schemas)
            .into_iter()
            .filter(|schema| {
                astra_turn_core::tool::schema::tool_schema_name(schema)
                    .is_some_and(|name| seen.insert(name.to_string()))
            })
            .collect();
        if !astra_sandbox::process_scope_available() {
            schemas.retain(|schema| {
                astra_turn_core::tool::schema::tool_schema_name(schema) != Some("run_script")
            });
        }
        astra_core::tool_schema::sort_tool_schemas_by_name(&mut schemas);
        schemas
    }

    fn tool_has_public_schema_runtime_binding(&self, name: &str) -> bool {
        if astra_runtime_env::is_mcp_namespaced_tool_name(name) {
            return self.mcp_tool_has_runtime_binding(name);
        }

        let registry = runtime_env_builtin_registry();
        if let Some(spec) = registry.get(name) {
            if !spec.load_policy.is_public_schema_policy() {
                return false;
            }
            if !registry.permits_work_execution_role(name, false) {
                return false;
            }
            return self.tool_has_runtime_binding(name);
        }

        self.cli_local_provider_schema_has_name(name) && self.tool_has_runtime_binding(name)
    }

    fn tool_has_runtime_binding(&self, name: &str) -> bool {
        self.tool_has_runtime_binding_for_call(name, &Value::Null)
    }

    fn tool_has_runtime_binding_for_call(&self, name: &str, args: &Value) -> bool {
        if self.runtime_environment_tool_denial(name, args).is_some() {
            return false;
        }
        if astra_runtime_env::is_mcp_namespaced_tool_name(name) {
            return self.mcp_tool_has_runtime_binding(name);
        }

        let Some(meta) = astra_turn_core::tool::registry::meta::tool_meta(name) else {
            return self.cli_declared_local_tool_has_name(name)
                || self.cli_local_provider_schema_has_name(name);
        };
        meta.requires
            .iter()
            .all(|capability| self.capability_has_runtime_binding(*capability))
    }

    fn runtime_environment_tool_denial(
        &self,
        name: &str,
        args: &Value,
    ) -> Option<astra_runtime_env::ToolUnavailableReason> {
        let registry = runtime_env_builtin_registry();
        if registry.get(name).is_none() && !astra_runtime_env::is_mcp_namespaced_tool_name(name) {
            return None;
        }
        let binding = self.runtime_environment_binding_for_tool(name, registry);
        astra_runtime_env::CapabilityResolver
            .check_tool_call(registry, name, args, &binding.capabilities)
            .err()
    }

    pub(crate) fn runtime_environment_binding_for_tool(
        &self,
        name: &str,
        registry: &astra_runtime_env::ToolRegistry,
    ) -> astra_runtime_env::RunBinding {
        if astra_runtime_env::is_mcp_namespaced_tool_name(name)
            && self.mcp_tool_has_runtime_binding(name)
        {
            return Self::mcp_runtime_environment_binding(name, registry);
        }

        astra_runtime_env::RunBinding::local_developer(
            self.effective_project_root().display().to_string(),
            registry,
        )
    }

    /// Describe a verified MCP route. Dispatch retains this binding in its result
    /// even if connection recovery removes the route for future invocations.
    fn mcp_runtime_environment_binding(
        name: &str,
        registry: &astra_runtime_env::ToolRegistry,
    ) -> astra_runtime_env::RunBinding {
        let providers = vec![astra_runtime_env::mcp_provider(
            "cli-mcp",
            [name.to_string()],
        )];
        astra_runtime_env::RunBinding::resolve_with_provider_declarations(
            astra_runtime_env::WorkspaceBinding::none(),
            astra_runtime_env::ExecutorBinding {
                kind: astra_runtime_env::ExecutorBindingKind::Mcp,
                executor_id: "cli-mcp".to_string(),
                display_name: "CLI MCP server".to_string(),
                transport: astra_runtime_env::ToolTransportKind::McpHttp,
                status: astra_runtime_env::ExecutorStatus::Online,
            },
            astra_runtime_env::RuntimeBinding::none(),
            astra_runtime_env::PolicyIntent::cloud_control_plane(),
            registry,
            &providers,
        )
    }

    fn cli_declared_local_tool_has_name(&self, name: &str) -> bool {
        static STATIC_SCHEMA_NAMES: std::sync::OnceLock<std::collections::HashSet<String>> =
            std::sync::OnceLock::new();
        CLI_LOCAL_EXECUTOR_TOOL_NAMES.contains(&name)
            || STATIC_SCHEMA_NAMES
                .get_or_init(|| {
                    full_tool_schemas()
                        .iter()
                        .filter_map(astra_turn_core::tool::schema::tool_schema_name)
                        .map(str::to_string)
                        .collect()
                })
                .contains(name)
    }

    fn cli_local_provider_schema_has_name(&self, name: &str) -> bool {
        self.cli_local_provider_schemas_snapshot("cli_local_provider_schemas_runtime_binding")
            .iter()
            .any(|schema| {
                astra_turn_core::tool::schema::tool_schema_name(schema)
                    .is_some_and(|schema_name| schema_name == name)
            })
    }

    fn mcp_tool_has_runtime_binding(&self, name: &str) -> bool {
        let runtime = self.mcp_runtime_snapshot("mcp_runtime_binding");
        let schema_declared = runtime.schemas.iter().any(|schema| {
            astra_turn_core::tool::schema::tool_schema_name(schema)
                .is_some_and(|schema_name| schema_name == name)
        });
        if !schema_declared {
            return false;
        }
        let Some(manager) = &runtime.manager else {
            return false;
        };
        match manager.try_read() {
            Ok(manager) => manager.find_tool_by_mcp_name(name).is_some(),
            Err(_) => {
                tracing::debug!(
                    target: "astra_cli::tool_binding",
                    tool = %name,
                    "MCP registry busy while checking runtime binding; preserving schema-declared availability"
                );
                true
            }
        }
    }

    fn capability_has_runtime_binding(
        &self,
        capability: astra_turn_core::capability::Capability,
    ) -> bool {
        if !capability.is_executor_gated() {
            // Non-gated capabilities are always available — they are backed by
            // services or static features on this node.
            return true;
        }
        // Executor-gated capabilities require an active executor handle.
        self.executor_binding_is_active(capability)
    }

    /// Check whether this runtime node has an active executor for a gated capability.
    fn executor_binding_is_active(
        &self,
        capability: astra_turn_core::capability::Capability,
    ) -> bool {
        use astra_turn_core::capability::Capability;
        match capability {
            Capability::AgentSpawner => self.spawn_context.is_some(),

            Capability::LocalBackgroundTasks => {
                !self.read_only_execution
                    && (self.background_tasks_shared || self.spawn_context.is_some())
            }
            // Fail-closed: unknown executor-gated capabilities are denied.
            // If a new executor-gated variant is added here, it MUST get an
            // explicit match arm — the wildcard is a safety net, not a policy.
            _ => false,
        }
    }

    fn tool_can_validate_without_runtime_binding(&self, name: &str, args: &Value) -> bool {
        let action = args.get("action").and_then(Value::as_str);
        astra_turn_core::tool::registry::meta::tool_allows_validation_without_runtime_binding(
            name, action,
        )
    }

    fn tool_binding_admission_denial(&self, name: &str, args: &Value) -> Option<EdgeToolRun> {
        if self.tool_has_runtime_binding_for_call(name, args) {
            return None;
        }
        // Terminal fanout evidence is durable session data, not a live
        // spawner mutation. Admit this one read action only when the requested
        // group is actually recoverable from the current session journal.
        if name == "agent_fanout"
            && args.get("action").and_then(Value::as_str) == Some("get_results")
            && let Some(group_id) = args.get("group_id").and_then(Value::as_str)
            && self
                .journal_fanout_task_output_snapshot(group_id, 0, 1)
                .is_some()
        {
            return None;
        }
        if self.tool_can_validate_without_runtime_binding(name, args) {
            return None;
        }
        let message = astra_turn_core::tool::runtime_binding::runtime_binding_denial_message(
            name,
            args.get("action").and_then(Value::as_str),
        );
        Some(EdgeToolRun::classified_error(
            format!("Error: {message}"),
            astra_core::ErrorKind::ToolBinding,
        ))
    }

    fn tool_admission_denial(&self, name: &str, args: &Value) -> Option<EdgeToolRun> {
        if name == "agent_fanout"
            && args.get("action").and_then(Value::as_str) == Some("get_results")
            && let Some(group_id) = args.get("group_id").and_then(Value::as_str)
            && self
                .journal_fanout_task_output_snapshot(group_id, 0, 1)
                .is_some()
        {
            return None;
        }
        // ── Phase 1: Structural binding (no locks) ───────────────────────
        //
        // First principles: "does this tool have an executor attached?" is
        // the most fundamental admission question. It runs before the visible
        // surface admission locks so lock recovery cannot widen the set of
        // tools admitted for this turn.
        //
        // Whether a tool needs binding is declared by its Capability list.
        // Each capability self-declares `is_executor_gated()`. The binding
        // check is structural (no tool-name special cases) and runs lock-free.
        if let Some(denial) = self.tool_binding_admission_denial(name, args) {
            return Some(denial);
        }

        // ── Phase 2: Admission-set membership (lock-protected) ──────────
        //
        // An executor is bound; now confirm the tool was actually
        // advertised / activated in this session.
        let surface = self.current_tool_surface_snapshot("current_tool_surface_admission");
        if surface.visible_contains(name) {
            return None;
        }

        // If no visible-set restriction is configured, deny (fail-closed).
        // First principles: if the visible tool set was never configured (e.g.
        // crash recovery before `set_current_visible_tool_schemas` ran), we
        // cannot confirm the tool was ever advertised in this session. Admitting
        // would widen the gate past what Phase 1 (binding) alone guarantees.
        if matches!(surface, ToolSurfaceNames::Uninstalled) {
            return Some(EdgeToolRun::classified_error(
                astra_turn_core::tool::deferred_activation::tool_not_admitted_message(name, false),
                astra_core::ErrorKind::ToolBinding,
            ));
        }

        let can_select = surface.activatable_contains(name);
        // A deferred target cannot be called by its own name merely because
        // it appeared in discovery metadata.  Older clients turned such a
        // call into a mutable name-only activation and reinjected the full
        // schema next round, which both widened authority and changed the
        // provider prefix.  The only transition is now
        // `tool_search(select:NAME)` followed by the stable `invoke_tool`
        // carrier, whose schema-addressed evidence is resolved by the shared
        // admission path.
        if can_select {
            return Some(EdgeToolRun::classified_error(
                format!(
                    "Tool '{name}' is deferred. Call tool_search with query 'select:{name}', then invoke it through invoke_tool."
                ),
                astra_core::ErrorKind::ToolBinding,
            ));
        }
        Some(EdgeToolRun::classified_error(
            astra_turn_core::tool::deferred_activation::tool_not_admitted_message(name, false),
            astra_core::ErrorKind::ToolBinding,
        ))
    }

    pub(crate) fn runtime_bound_provider_owned_schemas_excluding(
        &self,
        restricted_tools: &HashSet<String>,
    ) -> Vec<Value> {
        let provider_schemas: Vec<Value> = self
            .provider_owned_schemas_snapshot("provider_owned_schemas_deferred_manifest")
            .into_iter()
            .filter(|schema| {
                astra_turn_core::tool::schema::tool_schema_name(schema)
                    .is_none_or(|name| !restricted_tools.contains(name))
            })
            .collect();
        self.runtime_bound_tool_schemas(provider_schemas)
    }

    pub(super) fn provider_owned_schemas_snapshot(&self, label: &str) -> Vec<Value> {
        let mut schemas = self.cli_local_provider_schemas_snapshot(label);
        schemas.extend(
            self.mcp_runtime_snapshot("mcp_runtime_schema_snapshot")
                .schemas,
        );
        schemas
    }

    fn cli_local_provider_schemas_snapshot(&self, label: &str) -> Vec<Value> {
        rwlock_read_clone_or_default(&self.cli_local_provider_schemas, label)
    }

    pub(super) fn mcp_runtime_snapshot(&self, label: &str) -> EdgeMcpRuntimeSnapshot {
        rwlock_read_clone_or_default(&self.mcp_runtime, label)
    }

    /// Set the observability session for context analysis tools.
    pub fn with_observability_session(
        mut self,
        session: std::sync::Arc<
            std::sync::RwLock<astra_runtime::observability::ObservabilitySession>,
        >,
    ) -> Self {
        self.observability_session = Some(session);
        self
    }

    pub fn with_active_session_id(self, session_id: impl Into<String>) -> Self {
        self.set_active_session_id(session_id);
        self
    }

    /// Install a progress sink for the next/currently-running bash
    /// invocation. Passing `None` clears the sink. Kept as a
    /// pointer rather than passed on every call so `shell.rs` can
    /// reach it from the sync wait loop without threading a new arg
    /// through half the shell module.
    pub fn set_bash_progress_sink(
        &self,
        sink: Option<std::sync::Arc<crate::cli::chat_stream::ToolProgressSink>>,
    ) {
        let mut slot = self.bash_progress_sink.write().unwrap_or_else(|e| {
            tracing::error!(
                "bash_progress_sink lock poisoned; recovering and overwriting stale sink"
            );
            e.into_inner()
        });
        *slot = sink;
    }

    /// Non-blocking read of the active bash progress sink. Used by
    /// `shell.rs`'s read-with-timeout loop to bump counters; returns
    /// `None` when no sink is installed (non-TUI callers, tests).
    pub(crate) fn current_bash_progress_sink(
        &self,
    ) -> Option<std::sync::Arc<crate::cli::chat_stream::ToolProgressSink>> {
        self.bash_progress_sink.read().ok().and_then(|g| g.clone())
    }

    pub fn set_active_session_id(&self, session_id: impl Into<String>) {
        let session_id = session_id.into();
        let previous_session_id = self.active_session_id();
        let session_changed = previous_session_id.as_deref() != Some(session_id.as_str());
        // File-edit checkpoint persistence: on session-id set, rebind the
        // journal to an auto-persist directory keyed by session.
        //
        // True merge (R9.1): load any prior-run entries from disk,
        // then merge them UNDER any pre-session in-memory entries via
        // `merge_older_entries`. Both sides survive, sequences are
        // re-issued contiguously, and `enable_persistence`'s initial
        // flush pushes the combined state back to disk.
        //
        // This handles all four quadrants of (memory empty/not) ×
        // (disk empty/not):
        // - (empty, empty): no-op merge, empty journal + persistence
        // - (empty, has): merge loads disk entries → memory reflects disk
        // - (has, empty): merge is no-op, flush writes memory to disk
        // - (has, has): both preserved, resequenced, flushed together
        if astra_services::session_journal::journal_content_redact_enabled() {
            let mut journal = self.file_journal.lock_recover();
            if session_changed && previous_session_id.is_some() {
                // The in-memory undo history still belongs to one session.
                *journal = astra_turn_core::file_edit_journal::FileEditJournal::new(500);
            } else {
                journal.disable_persistence();
            }
        } else if let Some(dir) = file_checkpoint_dir_for(&session_id)
            && let Ok(mut journal) = self.file_journal.lock()
        {
            // Three cases:
            //   (a) Already bound to the same dir → idempotent short-circuit.
            //       Skipping the merge prevents re-reading our own flushed
            //       entries and prepending them as older duplicates.
            //   (b) Bound to a DIFFERENT dir → rebinding sessions.
            //       Sessions are isolation boundaries: sid1's entries must
            //       NOT leak into sid2's dir. Reset in-memory state
            //       before loading sid2's own disk history.
            //   (c) Unbound → first binding. Merge disk entries under any
            //       pre-session in-memory entries (R9.1).
            match journal.persist_dir() {
                Some(existing) if existing == dir.as_path() => {
                    // Case (a): nothing to do.
                }
                Some(_) => {
                    // Case (b): different session. Clear memory first so
                    // sid1 entries don't flow into sid2's dir via the
                    // initial flush. Then load sid2's own disk state.
                    *journal = astra_turn_core::file_edit_journal::FileEditJournal::new(500);
                    if let Ok(disk_journal) =
                        astra_turn_core::file_edit_journal::FileEditJournal::load_from_dir(
                            &dir, 500,
                        )
                    {
                        journal.merge_older_entries(disk_journal);
                    }
                    journal.enable_persistence(dir);
                }
                None => {
                    // Case (c): first binding — R9.1 merge policy.
                    if let Ok(disk_journal) =
                        astra_turn_core::file_edit_journal::FileEditJournal::load_from_dir(
                            &dir, 500,
                        )
                    {
                        journal.merge_older_entries(disk_journal);
                    }
                    journal.enable_persistence(dir);
                }
            }
        }
        if session_changed {
            if previous_session_id.is_some() {
                *self
                    .worktree_session
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
            }
            if let Ok(mut pending_mode) = self.pending_permission_mode_change.lock() {
                *pending_mode = None;
            }
            if let Ok(mut pending_boost) = self.pending_round_tool_boost.lock() {
                *pending_boost = None;
            }
            if let Ok(mut current_model) = self.current_model.write() {
                *current_model = None;
            }
            if let Ok(mut budget) = self.current_effective_input_budget_tokens.write() {
                *budget = None;
            }
            if let Ok(mut window) = self.current_context_window_tokens.write() {
                *window = None;
            }
        }
        if let Ok(mut guard) = self.active_session_id.lock() {
            *guard = Some(session_id);
        }
        self.restore_selected_worktree();
    }

    pub(crate) fn active_session_id(&self) -> Option<String> {
        self.active_session_id.lock().ok().and_then(|g| g.clone())
    }

    pub fn set_current_model(&self, model: impl Into<String>) {
        let raw = model.into();
        let model = astra_core::model_override::normalize_model_override(Some(raw.as_str()))
            .map(str::to_string);
        if let Ok(mut guard) = self.current_model.write() {
            *guard = model;
        }
    }

    pub fn set_current_effective_input_budget_tokens(&self, tokens: u64) {
        if let Ok(mut guard) = self.current_effective_input_budget_tokens.write() {
            *guard = (tokens > 0).then_some(tokens);
        }
    }

    pub fn set_current_context_window_tokens(&self, tokens: u64) {
        if let Ok(mut guard) = self.current_context_window_tokens.write() {
            *guard = (tokens > 0).then_some(tokens);
        }
    }

    fn current_model(&self) -> Option<String> {
        self.current_model.read().ok().and_then(|g| g.clone())
    }

    fn current_effective_input_budget_tokens(&self) -> Option<u64> {
        self.current_effective_input_budget_tokens
            .read()
            .ok()
            .and_then(|g| *g)
    }

    fn current_context_window_tokens(&self) -> Option<u64> {
        self.current_context_window_tokens
            .read()
            .ok()
            .and_then(|g| *g)
    }

    fn memory_args_with_context(&self, args: &Value) -> Value {
        let session_id = self.active_session_id();
        let turn = self
            .journal_turn_index
            .load(std::sync::atomic::Ordering::Acquire);
        astra_tools::memoria::MemoriaToolGateway::args_with_runtime_context(
            args,
            session_id.as_deref(),
            None,
            turn,
            self.memory_attribution_id.as_deref().unwrap_or("session"),
        )
    }

    /// Use a shared file edit journal (session-scoped) instead of the default.
    ///
    /// If an `active_session_id` is already set when this is called, the
    /// persistence binding is re-applied to the incoming journal so the
    /// `ToolExecutor::new(..).with_active_session_id(sid).with_shared_file_journal(arc)`
    /// order (as used by `sse_loop/mod.rs`) preserves crash-recovery
    /// semantics. Without this, the prior call to `with_active_session_id`
    /// would be silently discarded by the journal swap.
    ///
    /// **First-binding-wins policy**: if the incoming journal is already
    /// persistence-enabled (e.g. it was configured by an earlier
    /// ToolExecutor sharing the same Arc), this is a no-op. Rebinding
    /// mid-life would churn disk writes and is surprising — a shared
    /// journal carries its first binding. Set session_id on the first
    /// executor that sees the journal.
    ///
    /// **True merge policy**: if the incoming journal already holds
    /// in-memory entries AND the session's on-disk dir has prior-run
    /// entries, BOTH sides are preserved via
    /// [`FileEditJournal::merge_older_entries`] — disk entries go first
    /// (chronologically earlier), pre-session entries follow, all
    /// re-sequenced contiguously. The initial flush then writes the
    /// combined state to disk.
    pub fn with_shared_file_journal(
        mut self,
        journal: std::sync::Arc<
            std::sync::Mutex<astra_turn_core::file_edit_journal::FileEditJournal>,
        >,
    ) -> Self {
        self.file_journal = journal;
        // Re-apply persistence to the new journal if a session is already active.
        // Guarded by session_id presence so pure in-memory callers (no session
        // set) keep the original zero-side-effect behavior.
        if astra_services::session_journal::journal_content_redact_enabled() {
            self.file_journal.lock_recover().disable_persistence();
        } else if let Some(sid) = self.active_session_id()
            && let Some(dir) = file_checkpoint_dir_for(&sid)
            && let Ok(mut j) = self.file_journal.lock()
            && j.persist_dir().is_none()
        {
            // True merge (R9.1): load disk into a temp journal, then
            // merge_older_entries into self's in-memory state. See
            // set_active_session_id for the rationale matrix.
            if let Ok(disk_journal) =
                astra_turn_core::file_edit_journal::FileEditJournal::load_from_dir(&dir, 500)
            {
                j.merge_older_entries(disk_journal);
            }
            j.enable_persistence(dir);
        }
        self
    }

    /// Use a shared file-state cache (session-scoped) so read-before-write
    /// tracking survives across plan executor subtask turns.
    pub(crate) fn with_shared_file_state(mut self, state: SharedFileState) -> Self {
        self.file_state = state;
        self
    }

    /// Return a clone of the shared file-state Arc for cross-turn sharing.
    pub(crate) fn shared_file_state(&self) -> SharedFileState {
        self.file_state.clone()
    }

    /// Use a shared MatrixOne snapshot journal (session-scoped) instead of the default.
    pub(crate) fn with_shared_database_snapshot_journal(
        mut self,
        journal: std::sync::Arc<std::sync::Mutex<mo_tools::DatabaseSnapshotRollbackJournal>>,
    ) -> Self {
        self.database_snapshot_journal = journal;
        self
    }

    /// Share the session workspace selection across executors.
    pub(crate) fn with_shared_worktree_owner(
        mut self,
        journal: std::sync::Arc<std::sync::Mutex<worktree::WorktreeSessionOwner>>,
    ) -> Self {
        {
            let owner = journal
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            self.worktree_session = owner.active_session.clone();
            self.worktree_transition = owner.transition.clone();
        }
        self.worktree_owner = journal;
        self.restore_selected_worktree();
        self
    }

    /// Use a shared session-state rollback journal (session-scoped) instead of the default.
    pub(crate) fn with_shared_session_state_journal(
        mut self,
        journal: std::sync::Arc<std::sync::Mutex<session_state::SessionStateRollbackJournal>>,
    ) -> Self {
        self.session_state_journal = journal;
        self
    }

    pub(crate) fn with_background_tasks(
        mut self,
        tasks: background_tasks::BackgroundTaskRegistry,
    ) -> Self {
        self.background_tasks = tasks;
        self.background_tasks_shared = true;
        self
    }

    pub fn with_foreground_wait_control(
        mut self,
        slot: astra_tools::detach::ForegroundWaitControl,
    ) -> Self {
        // Keep the slot on the top-level responsive Bash lane only.  The
        // DefaultToolExecutor is also used as the nested `run_script` RPC
        // delegate; giving it the host's live-child handle would allow a
        // script-invoked Bash to outlive its executor-owned observation
        // window.  The shared shell runner still has its own shape gate as a
        // defense in depth, but nested calls must not receive the transport
        // capability in the first place.
        self.foreground_wait_control = slot;
        self
    }

    /// Configure cloud proxy for memory tool calls.
    pub fn with_cloud(mut self, base: impl Into<String>, token: impl Into<String>) -> Self {
        self.cloud_base = Some(base.into());
        self.set_cloud_token(token);
        self
    }

    pub(crate) fn set_cloud_token(&self, token: impl Into<String>) {
        *astra_core::sync_poison::recover_rwlock_write(&self.cloud_token) = Some(token.into());
    }

    pub(crate) fn cloud_token(&self) -> Option<String> {
        astra_core::sync_poison::recover_rwlock_read(&self.cloud_token).clone()
    }

    // ─── Plan-mode write guard (parity with runtime_tool_executor) ───────────
    //
    // While plan mode is active, world-mutating tools must be short-circuited
    // so the model cannot bypass the client permission overlay. This cache is
    // session-bound client state, not a shadow remote plan lifecycle.

    async fn plan_mode_authoring_active(&self) -> bool {
        let Some(session_id) = self.active_session_id().filter(|sid| !sid.is_empty()) else {
            return false;
        };
        if let Some((cached_session_id, cached)) =
            self.plan_mode_authoring_cache.read().await.as_ref()
            && cached_session_id == &session_id
        {
            return *cached;
        }
        false
    }

    pub(crate) async fn invalidate_plan_mode_cache(&self) {
        *self.plan_mode_authoring_cache.write().await = None;
    }

    async fn set_plan_mode_authoring_cache_for_active_session(&self, active: bool) {
        if let Some(session_id) = self.active_session_id().filter(|sid| !sid.is_empty()) {
            *self.plan_mode_authoring_cache.write().await = Some((session_id, active));
        } else {
            self.invalidate_plan_mode_cache().await;
        }
    }

    async fn enter_plan_mode_remote(&self, args: &Value) -> String {
        let goal = args
            .get("goal")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|goal| !goal.is_empty())
            .unwrap_or("(pending)");

        self.set_plan_mode_authoring_cache_for_active_session(true)
            .await;
        format!(
            "Entered plan mode. goal=\"{goal}\". Write tools are now blocked — investigate read-only, then call exit_plan_mode(plan=\"<markdown>\") when ready."
        )
    }

    fn stage_pending_permission_mode_change(
        &self,
        mode: crate::cli::permission_manager::PermissionMode,
    ) {
        if let Ok(mut slot) = self.pending_permission_mode_change.lock() {
            *slot = Some(mode);
        }
    }

    fn stage_pending_round_tool_boost(&self, tools: &[&str]) {
        if let Ok(mut slot) = self.pending_round_tool_boost.lock() {
            *slot = Some(tools.iter().map(|name| (*name).to_string()).collect());
        }
    }

    #[cfg(test)]
    pub(crate) fn debug_stage_pending_round_tool_boost_for_test(&self, tools: &[&str]) {
        self.stage_pending_round_tool_boost(tools);
    }

    #[cfg(test)]
    pub(crate) fn debug_stage_pending_permission_mode_change_for_test(
        &self,
        mode: crate::cli::permission_manager::PermissionMode,
    ) {
        self.stage_pending_permission_mode_change(mode);
    }

    async fn exit_plan_mode_remote(&self, args: &Value) -> String {
        let plan_markdown = args
            .get("plan")
            .and_then(Value::as_str)
            .or_else(|| args.get("plan_markdown").and_then(Value::as_str))
            .or_else(|| args.get("plan_md").and_then(Value::as_str))
            .map(str::trim)
            .filter(|plan| !plan.is_empty())
            .map(str::to_string);
        self.exit_plan_mode_local_path(
            plan_markdown.as_deref(),
            args.get("review").and_then(Value::as_bool).unwrap_or(false),
        )
        .await
    }

    /// Finish local plan authoring under the current policy. When review is
    /// required, only the trusted overlay can approve it or select a mode.
    async fn exit_plan_mode_local_path(
        &self,
        plan_markdown: Option<&str>,
        explicit_review: bool,
    ) -> String {
        let mode = *astra_core::sync_poison::recover_rwlock_read(&self.permission_mode);
        if mode.auto_resolves_approval_prompts() && !explicit_review {
            self.set_plan_mode_authoring_cache_for_active_session(false)
                .await;
            self.stage_pending_round_tool_boost(&[
                "bash",
                "read_file",
                "write_file",
                "str_replace",
            ]);
            return format!(
                "Plan finalized; continuing under your existing permissions.{}",
                plan_markdown
                    .map(|plan| format!("\n{plan}"))
                    .unwrap_or_default()
            );
        }
        let (approved, follow_up_mode) =
            match self.resolve_exit_plan_mode_via_overlay(plan_markdown).await {
                Ok(decision) => decision,
                Err(message) => return message,
            };

        if approved {
            // Local guard cache is informational only here — there
            // is no cloud guard to mirror. Setting it to `Some(false)`
            // keeps the cached flag consistent with "writes are
            // unlocked" so any tool that consults it reads the same
            // outcome the cloud path would have set.
            self.set_plan_mode_authoring_cache_for_active_session(false)
                .await;
            let next_mode = self.stage_plan_review_mode(follow_up_mode);
            self.stage_pending_round_tool_boost(&[
                "bash",
                "read_file",
                "write_file",
                "str_replace",
            ]);
            let plan_suffix = plan_markdown
                .filter(|plan| !plan.is_empty())
                .map(|plan| format!(" Plan recorded:\n{plan}"))
                .unwrap_or_default();
            let mode_suffix = next_mode
                .map(|mode| format!(" Next turn will run in {mode} mode."))
                .unwrap_or_else(|| " Existing execution permissions remain unchanged.".into());
            format!("Exited plan mode; user approved.{mode_suffix}{plan_suffix}")
        } else {
            // Keep planning: the local perm_manager mode is unchanged
            // (the host never staged a switch). The cache flag
            // mirrors "writes still gated" for downstream consultation.
            self.set_plan_mode_authoring_cache_for_active_session(true)
                .await;
            "Plan left open for another authoring pass. Address the user's feedback and call exit_plan_mode again when ready.".to_string()
        }
    }

    fn stage_plan_review_mode(
        &self,
        selected: Option<crate::cli::permission_manager::PermissionMode>,
    ) -> Option<crate::cli::permission_manager::PermissionMode> {
        use crate::cli::permission_manager::PermissionMode;
        let current = *astra_core::sync_poison::recover_rwlock_read(&self.permission_mode);
        // An explicit Plan mode is non-executing. Otherwise keeping the
        // current permissions must not enqueue a stale mode change.
        let next = selected.or((current == PermissionMode::Plan).then_some(PermissionMode::Prompt));
        if let Some(mode) = next {
            self.stage_pending_permission_mode_change(mode);
        }
        next
    }

    /// Surface the Approve / Keep-planning overlay through the
    /// per-turn `ask_user` channel. Returns `(approved, next_mode)`
    /// when the user submits an answer; `Err(message)` when the
    /// channel is missing (headless context) or the prompt is
    /// cancelled — in that case the model sees the message as the
    /// tool result and stays in plan mode.
    pub(crate) async fn resolve_exit_plan_mode_via_overlay(
        &self,
        plan_markdown: Option<&str>,
    ) -> Result<(bool, Option<crate::cli::permission_manager::PermissionMode>), String> {
        use crate::cli::chat_stream::{PlanReviewDecision, PlanReviewRequest};

        let tx = self
            .plan_review_request_tx
            .lock()
            .ok()
            .and_then(|guard| guard.clone());
        let Some(tx) = tx else {
            return Err(
                "Error: exit_plan_mode requires a trusted interactive plan-review overlay; model-supplied approval arguments are ignored."
                    .to_string(),
            );
        };

        let plan_body = plan_markdown
            .unwrap_or("(plan body was empty — pass a `plan` argument so the user can review it)")
            .to_string();

        let (response_tx, response_rx) = tokio::sync::oneshot::channel();
        if let Err(error) = crate::cli::chat_stream::enqueue_interactive_request(
            &tx,
            PlanReviewRequest {
                plan_markdown: plan_body,
                response_tx,
            },
        ) {
            return Err(format!(
                "Error: exit_plan_mode cannot open its review because {error}."
            ));
        }

        match response_rx.await.unwrap_or(PlanReviewDecision::Cancelled) {
            PlanReviewDecision::Approve { mode } => Ok((true, mode)),
            PlanReviewDecision::KeepPlanning | PlanReviewDecision::Cancelled => Ok((false, None)),
        }
    }

    /// Apply the local projection of an acknowledged server-owned plan review.
    pub(crate) async fn apply_remote_plan_review(
        &self,
        approved: bool,
        follow_up_mode: Option<crate::cli::permission_manager::PermissionMode>,
    ) {
        self.set_plan_mode_authoring_cache_for_active_session(!approved)
            .await;
        if approved {
            self.stage_plan_review_mode(follow_up_mode);
            self.stage_pending_round_tool_boost(&[
                "bash",
                "read_file",
                "write_file",
                "str_replace",
            ]);
        }
    }

    async fn task_list_bg(&self) -> String {
        let mut tasks = self.background_tasks.clone();
        let mut rows = crate::tui::bg_task_rendering::background_task_rows(&mut tasks);
        if let Some(ctx) = &self.spawn_context {
            for state in ctx.spawner.child_status_snapshot(&ctx.agent_id).await {
                let info = astra_turn_core::orchestration_types::SpawnedAgentInfo::from(&state);
                if let Some(row) =
                    crate::tui::bg_task_rendering::background_task_row_for_local_agent(&info)
                {
                    rows.push(row);
                }
            }
        }
        let output = crate::tui::bg_task_rendering::render_background_task_rows_xml(&rows);
        self.attach_recoverable_fanouts_to_task_list(output).await
    }

    async fn attach_recoverable_fanouts_to_task_list(&self, output: String) -> String {
        let Some(addendum) = self.recoverable_fanout_task_list_addendum().await else {
            return output;
        };
        if output.trim() == "<background_tasks count=\"0\" />" {
            return Self::empty_background_task_list_with_fanouts(&addendum);
        }
        if let Some(close_tag) = output.rfind("</background_tasks>") {
            let mut merged = String::with_capacity(output.len() + addendum.len() + 2);
            merged.push_str(&output[..close_tag]);
            merged.push('\n');
            merged.push_str(&addendum);
            merged.push('\n');
            merged.push_str(&output[close_tag..]);
            return merged;
        }
        format!("{output}\n{addendum}")
    }

    fn empty_background_task_list_with_fanouts(addendum: &str) -> String {
        format!(
            "<background_tasks count=\"0\" active_task_semantics=\"no active shell background tasks; recoverable terminal agent_fanout results may still exist\">\n{addendum}\n</background_tasks>"
        )
    }

    async fn recoverable_fanout_task_list_addendum(&self) -> Option<String> {
        let ctx = self.spawn_context.as_ref()?;
        let groups: Vec<_> = ctx
            .spawner
            .list_fanout_groups()
            .await
            .into_iter()
            .filter(|group| {
                let summary = group.summary();
                group.is_terminal() || summary.active > 0
            })
            .collect();
        if groups.is_empty() {
            return None;
        }

        const MAX_GROUPS_IN_TASK_LIST: usize = 8;
        let visible_count = groups.len().min(MAX_GROUPS_IN_TASK_LIST);
        let mut xml = format!(
            "<agent_fanouts count=\"{}\" visible=\"{}\" semantics=\"recoverable terminal fanout results are independent from active background shell tasks\">",
            groups.len(),
            visible_count,
        );
        for group in groups.iter().take(MAX_GROUPS_IN_TASK_LIST) {
            let summary = group.summary();
            let status = group.work_unit_status().as_str();
            let get_results_call = format!(
                "agent_fanout(action='get_results', group_id='{}')",
                group.group_id
            );
            let task_output_call = format!("task_output(task_id='{}')", group.group_id);
            let instruction = format!(
                "Recover existing results with {get_results_call} or {task_output_call}. Do not rerun solely because background_tasks count is zero."
            );
            xml.push_str(&format!(
                "<agent_fanout id=\"{}\" title=\"{}\" status=\"{}\" terminal=\"{}\" active=\"{}\" completed=\"{}\" failed=\"{}\" uncollected=\"{}\" result_ref=\"{}\" get_results_call=\"{}\" task_output_call=\"{}\" instruction=\"{}\" />",
                Self::xml_attr(&group.group_id),
                Self::xml_attr(&group.title),
                status,
                group.is_terminal(),
                summary.active,
                summary.completed,
                summary.failed,
                summary.uncollected,
                Self::xml_attr(&format!("agent_fanout:{}", group.group_id)),
                Self::xml_attr(&get_results_call),
                Self::xml_attr(&task_output_call),
                Self::xml_attr(&instruction),
            ));
        }
        if groups.len() > MAX_GROUPS_IN_TASK_LIST {
            xml.push_str(&format!(
                "<truncated hidden=\"{}\" />",
                groups.len() - MAX_GROUPS_IN_TASK_LIST
            ));
        }
        xml.push_str("</agent_fanouts>");
        Some(xml)
    }

    fn xml_attr(value: &str) -> String {
        background_tasks::xml_escape(value)
    }

    #[cfg(test)]
    async fn task_output(&self, args: &Value) -> String {
        let mut fields = None;
        self.task_output_with_fields(args, &mut fields, None, None)
            .await
    }

    async fn task_output_with_fields(
        &self,
        args: &Value,
        tool_result_fields: &mut Option<serde_json::Map<String, Value>>,
        observation_deadline: Option<tokio::time::Instant>,
        foreground_wait_epoch: Option<astra_tools::detach::ForegroundWaitEpoch>,
    ) -> String {
        let task_id = match background_task_id_arg(args) {
            Ok(Some(id)) => id,
            Err(error) => return format_background_task_argument_error(error),
            Ok(None) => return format_background_task_argument_error("task_id is required"),
        };
        let block = args.get("block").and_then(Value::as_bool).unwrap_or(false);
        let wake_on_output = args
            .get("wake_on_output")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        if wake_on_output && !block {
            return format_background_task_argument_error("wake_on_output requires block=true");
        }
        let requested_offset = args.get("offset").and_then(Value::as_u64);
        let after_output_revision = match args.get("after_output_revision") {
            Some(value) => match value.as_u64() {
                Some(revision) => Some(revision),
                None => {
                    return format_background_task_argument_error(
                        "after_output_revision must be a non-negative integer",
                    );
                }
            },
            None => None,
        };
        if after_output_revision.is_some() && (!wake_on_output || requested_offset.is_some()) {
            return format_background_task_argument_error(
                "after_output_revision requires block=true, wake_on_output=true and no offset",
            );
        }
        let pattern = match args.get("pattern") {
            None => None,
            Some(Value::String(pattern)) => {
                let pattern = pattern.trim();
                if pattern.is_empty() {
                    return format_background_task_argument_error("pattern must not be empty");
                }
                if pattern.chars().count() > 512 {
                    return format_background_task_argument_error(
                        "pattern must be at most 512 characters",
                    );
                }
                if pattern.contains(['\r', '\n']) {
                    return format_background_task_argument_error("pattern must be a single line");
                }
                Some(pattern.to_string())
            }
            Some(_) => {
                return format_background_task_argument_error("pattern must be a string");
            }
        };
        if pattern.is_some() && (block || requested_offset.is_some()) {
            return format_background_task_argument_error(
                "pattern cannot be combined with block or offset",
            );
        }
        let read_mode = if requested_offset.is_some() {
            BgTaskOutputReadMode::Historical
        } else {
            BgTaskOutputReadMode::Current
        };
        let max_bytes = args
            .get("max_bytes")
            .and_then(Value::as_u64)
            .unwrap_or(8_192)
            .clamp(1, 65_536) as usize;
        let timeout_ms = astra_tools::tool_engine::task_output_timeout_ms(args);
        let context_lines = args
            .get("context_lines")
            .and_then(Value::as_u64)
            .unwrap_or(3)
            .min(20) as usize;

        if pattern.is_none() {
            if let Some(output) = self
                .fanout_group_task_output_response(
                    &task_id,
                    requested_offset.unwrap_or(0),
                    max_bytes,
                    read_mode,
                    tool_result_fields,
                    None,
                )
                .await
            {
                if wake_on_output {
                    *tool_result_fields = None;
                    return format_background_task_argument_error(
                        "wake_on_output is available only for shell tasks",
                    );
                }
                return output;
            }
        }

        if wake_on_output && self.background_tasks.get(&task_id).is_none() {
            return match request_background_task_output_snapshot(self, &task_id, 0, 1, false).await
            {
                Ok(_) => format_background_task_argument_error(
                    "wake_on_output is available only for shell tasks",
                ),
                Err(error) => error,
            };
        }

        let bg_commands = self;

        if requested_offset.is_some()
            && self
                .background_tasks
                .get(&task_id)
                .is_some_and(|task| !task.status().is_terminal())
        {
            return format_background_task_argument_error(
                "Live shell output is a current snapshot; use offset after the task ends.",
            );
        }

        if let Some(pattern) = pattern.as_deref() {
            return match request_background_task_output_search(
                bg_commands,
                &task_id,
                pattern,
                context_lines,
                max_bytes,
            )
            .await
            {
                Ok(snapshot) => {
                    *tool_result_fields = Some(background_task_output_search_result_fields(
                        &task_id, pattern, &snapshot,
                    ));
                    format_background_task_output_search(
                        &task_id,
                        pattern,
                        context_lines,
                        &snapshot,
                    )
                }
                Err(error) => error,
            };
        }
        if !block {
            return match background_task_output_view(
                bg_commands,
                &task_id,
                requested_offset,
                max_bytes,
            )
            .await
            {
                Ok((offset, snapshot)) => {
                    *tool_result_fields = Some(background_task_output_result_fields(
                        &task_id, &snapshot, read_mode, false,
                    ));
                    format_background_task_output(&task_id, offset, &snapshot, read_mode)
                }
                Err(error) => error,
            };
        }

        let timeout = Duration::from_millis(timeout_ms);
        let deadline =
            observation_deadline.unwrap_or_else(|| tokio::time::Instant::now() + timeout);
        let mut interrupted = self
            .foreground_wait_control
            .begin_wait_from(foreground_wait_epoch);
        let mut initial_snapshot = None;
        let reason = if let Ok(mut task) = self.background_tasks.subscription(&task_id) {
            let mut activity = wake_on_output
                .then(|| self.background_tasks.output_activity(&task_id))
                .flatten();
            if let Some(activity) = activity.as_mut() {
                activity.borrow_and_update();
            }
            // Subscribe before observing: a write racing with this snapshot
            // remains visible to `changed`, without polling or a new task state.
            if wake_on_output {
                let initial =
                    match background_task_output_view(self, &task_id, requested_offset, max_bytes)
                        .await
                    {
                        Ok(initial) => initial,
                        Err(error) => return error,
                    };
                let newer_output = match (after_output_revision, initial.1.output_revision) {
                    (_, _) if initial.1.status.is_terminal() => true,
                    (Some(previous), Some(current)) if previous > current => {
                        return format_background_task_argument_error(
                            "after_output_revision is newer than this task's output",
                        );
                    }
                    (Some(previous), Some(current)) => current > previous,
                    (Some(_), None) => {
                        return format_background_task_error(&BackgroundTaskError::StaleHandle {
                            task_id,
                        });
                    }
                    (None, _) => !initial.1.output.is_empty(),
                };
                if newer_output {
                    let reason = if initial.1.status.is_terminal() {
                        "terminal"
                    } else {
                        "output"
                    };
                    *tool_result_fields = Some(background_task_output_result_fields(
                        &task_id, &initial.1, read_mode, true,
                    ));
                    tool_result_fields
                        .as_mut()
                        .expect("output fields")
                        .insert("wait_result".into(), json!(reason));
                    return format_background_task_output(
                        &task_id, initial.0, &initial.1, read_mode,
                    );
                }
                initial_snapshot = Some(initial);
            }
            tokio::select! {
                biased;
                result = task.wait() => {
                    if let Err(error) = result { return format_background_task_error(&error); }
                    "terminal"
                },
                _ = async {
                    if let Some(activity) = activity.as_mut() {
                        if activity.changed().await.is_ok() { return; }
                    }
                    std::future::pending::<()>().await
                } => "output",
                _ = interrupted.released() => "released",
                _ = tokio::time::sleep_until(deadline) => "timeout",
            }
        } else if let Some(handle) = self.background_tasks.get(&task_id) {
            if handle.status().is_terminal() {
                "terminal"
            } else {
                return format_background_task_error(&BackgroundTaskError::StaleHandle { task_id });
            }
        } else if let Some(ctx) = &self.spawn_context
            && ctx
                .spawner
                .child_status_snapshot(&ctx.agent_id)
                .await
                .iter()
                .any(|state| state.agent_id == task_id)
        {
            tokio::select! {
                outcome = ctx.spawner.wait_for_agent_outcome(
                    &task_id,
                    deadline.saturating_duration_since(tokio::time::Instant::now()),
                ) => match outcome {
                    astra_runtime::orchestration::WaitForAgentOutcome::Status(_) => "terminal",
                    astra_runtime::orchestration::WaitForAgentOutcome::TimedOut => "timeout",
                    astra_runtime::orchestration::WaitForAgentOutcome::Unknown => {
                        return format_background_task_error(&BackgroundTaskError::not_found(&task_id));
                    }
                },
                _ = interrupted.released() => "released",
                _ = tokio::time::sleep_until(deadline) => "timeout",
            }
        } else {
            return format_background_task_error(&BackgroundTaskError::not_found(&task_id));
        };
        let observed = if reason == "timeout" {
            if let Some(initial) = initial_snapshot {
                Ok(initial)
            } else {
                tool_result_fields
                    .get_or_insert_default()
                    .insert("wait_result".into(), json!("timeout"));
                return "Observation deadline reached. The task was not stopped; use task_output without block to inspect its current state.".into();
            }
        } else {
            background_task_output_view(self, &task_id, requested_offset, max_bytes).await
        };
        match observed {
            Ok((offset, snapshot)) => {
                *tool_result_fields = Some(background_task_output_result_fields(
                    &task_id, &snapshot, read_mode, true,
                ));
                let terminal = snapshot.status.requires_attention_or_terminal_wake();
                tool_result_fields.as_mut().expect("output fields").insert(
                    "wait_result".into(),
                    json!(if terminal { "terminal" } else { reason }),
                );
                if terminal || reason != "timeout" {
                    format_background_task_output(&task_id, offset, &snapshot, read_mode)
                } else {
                    format_background_task_output_wait_timeout(&task_id, offset, &snapshot)
                }
            }
            Err(error) => error,
        }
    }

    async fn fanout_group_task_output_response(
        &self,
        task_id: &str,
        offset: u64,
        max_bytes: usize,
        read_mode: BgTaskOutputReadMode,
        tool_result_fields: &mut Option<serde_json::Map<String, Value>>,
        miss_reason: Option<&str>,
    ) -> Option<String> {
        match self
            .fanout_group_task_output_snapshot(task_id, offset, max_bytes)
            .await
            .or_else(|| self.journal_fanout_task_output_snapshot(task_id, offset, max_bytes))
        {
            Some(projection) => {
                let observation_mode = match read_mode {
                    BgTaskOutputReadMode::Current => WorkUnitObservationMode::Current,
                    BgTaskOutputReadMode::Historical => WorkUnitObservationMode::Historical,
                };
                let observation = WorkUnitObservation::new(
                    &projection.group_id,
                    "agent_fanout",
                    projection.snapshot.status,
                    projection.revision,
                    observation_mode,
                )
                .expect("fanout task projections have canonical identities and revisions")
                .with_wake_policy(WorkUnitWakePolicy::OnAttentionOrTerminal);
                let mut fields = background_task_output_result_fields(
                    &projection.group_id,
                    &projection.snapshot,
                    read_mode,
                    false,
                );
                observation.insert_into(&mut fields);
                fields.insert(
                    "requested_task_output_id".to_string(),
                    Value::String(task_id.to_string()),
                );
                *tool_result_fields = Some(fields);
                Some(format_background_task_output(
                    &projection.group_id,
                    offset,
                    &projection.snapshot,
                    read_mode,
                ))
            }
            None => {
                if let Some(reason) = miss_reason {
                    tracing::debug!(
                        task_id,
                        reason,
                        "fanout group snapshot fallback did not match task_output id"
                    );
                }
                None
            }
        }
    }

    async fn fanout_group_task_output_snapshot(
        &self,
        task_id: &str,
        offset: u64,
        max_bytes: usize,
    ) -> Option<FanoutTaskOutputProjection> {
        let ctx = self.spawn_context.as_ref()?;
        let group = ctx
            .spawner
            .list_fanout_groups()
            .await
            .into_iter()
            .find(|group| {
                group.group_id == task_id
                    || group.slots.iter().any(|slot| {
                        slot.agent_id.as_deref() == Some(task_id)
                            || slot.run_id.as_deref() == Some(task_id)
                    })
            })?;
        let summary = group.summary();
        let status = group.work_unit_status();
        // Estimate ~150 bytes per slot JSON entry. Cap serialized slots to avoid
        // allocating hundreds of KB for large fanout groups when the caller only
        // needs a small window.
        const BYTES_PER_SLOT: usize = 150;
        let overhead = 512; // fixed JSON overhead (keys, summary, hint, etc.)
        let max_slots = if max_bytes > overhead {
            ((max_bytes - overhead) / BYTES_PER_SLOT).max(1)
        } else {
            1
        };
        let total_slots = group.slots.len();
        let truncated = total_slots > max_slots;
        let slots_json: Vec<_> = group
            .slots
            .iter()
            .take(max_slots)
            .map(|slot| {
                json!({
                    "slot_index": slot.slot_index,
                    "id": &slot.slot_id,
                    "agent_id": &slot.agent_id,
                    "status": slot.status.as_str(),
                    "result_collected": slot.result_collected,
                    "terminal_reason": &slot.terminal_reason,
                })
            })
            .collect();
        let mut output = json!({
            "type": "agent_fanout_group",
            "group_id": &group.group_id,
            "title": &group.title,
            "status": status.as_str(),
            "summary": group.summary_sentence(),
            "target_count": summary.target_count,
            "accepted": summary.accepted,
            "active": summary.active,
            "terminal": summary.terminal,
            "completed": summary.completed,
            "failed": summary.failed,
            "cancelled_by_user": summary.cancelled_by_user,
            "cancelled_by_runtime": summary.cancelled_by_runtime,
            "timed_out": summary.timed_out,
            "spawn_rejected": summary.spawn_rejected,
            "collected": summary.collected,
            "uncollected": summary.uncollected,
            "slots": slots_json,
            "slots_truncated": if truncated { Some(total_slots) } else { None },
            "recovery": {
                "result_ref": format!("agent_fanout:{}", group.group_id),
                "task_output_id": &group.group_id,
                "get_results_call": format!("agent_fanout(action='get_results', group_id='{}')", group.group_id),
                "task_output_call": format!("task_output(task_id='{}')", group.group_id),
                "active_task_list_empty_does_not_mean_results_missing": true,
                "do_not_rerun_when_user_asks_for_results": true,
            },
            "hint": "This id belongs to a recoverable agent_fanout group, not a shell background task. Use agent_fanout(action='get_results', group_id=...) for full slot results.",
        });
        // This JSON is embedded as a string in the task_output envelope.
        // Redact its fields before quotes are escaped by serialization.
        astra_text_utils::credential_redaction::redact_credentials_in_json(&mut output);
        let output = output.to_string();
        let (chunk, end, total_bytes, total_lines) =
            astra_text_utils::credential_redaction::redacted_output_window(
                &output,
                offset as usize,
                max_bytes,
            );
        let group_id = group.group_id.clone();
        let revision = group.revision;
        Some(FanoutTaskOutputProjection {
            group_id,
            revision,
            snapshot: BgTaskOutputSnapshot {
                kind: "agent fanout".to_string(),
                title: Some(group.title),
                output: chunk,
                end_offset: end as u64,
                total_bytes: total_bytes as u64,
                total_lines: total_lines as u64,
                status,
                output_ref: format!("agent_fanout:{}", group.group_id),
                output_revision: None,
                output_complete: None,
            },
        })
    }

    /// Recover a settled fanout after a new root turn no longer has the old
    /// in-memory spawner binding. The journal is the durable producer record:
    /// it contains immutable slot identity, terminal state, and any child
    /// transcript evidence. This path is read-only and deliberately never
    /// recreates a group or claims a live control handle.
    fn journal_fanout_task_output_snapshot(
        &self,
        task_id: &str,
        offset: u64,
        max_bytes: usize,
    ) -> Option<FanoutTaskOutputProjection> {
        let session_id = self.active_session_id()?.trim().to_string();
        let events = astra_services::session_journal::read_journal(&session_id).ok()?;
        let mut recovered = Vec::new();
        let mut group_id = None;
        let mut target_count = 0usize;
        for event in &events {
            if event.event_type != astra_services::session_journal::JournalEventType::AgentSpawned {
                continue;
            }
            let Some(metadata) = event.metadata.as_ref() else {
                continue;
            };
            let Some(fanout_slot) = metadata.get("fanout_slot") else {
                continue;
            };
            let Ok(slot) = serde_json::from_value::<
                astra_turn_core::orchestration_fanout_group::AgentFanoutSlotIdentity,
            >(fanout_slot.clone()) else {
                continue;
            };
            let Some(agent_id) = metadata.get("agent_id").and_then(Value::as_str) else {
                continue;
            };
            let Some(run_id) = metadata.get("run_id").and_then(Value::as_str) else {
                continue;
            };
            if slot.group_id != task_id && agent_id != task_id && run_id != task_id {
                continue;
            }
            group_id = Some(slot.group_id.clone());
            target_count = target_count.max(slot.target_count);
            let terminal = events.iter().rev().find_map(|candidate| {
                (candidate.event_type
                    == astra_services::session_journal::JournalEventType::AgentTerminated)
                    .then_some(candidate.metadata.as_ref())
                    .flatten()
                    .filter(|meta| meta.get("run_id").and_then(Value::as_str) == Some(run_id))
            });
            let result = events.iter().rev().find_map(|candidate| {
                let item = candidate.transcript_item.as_ref()?;
                (item.run_id == run_id
                    && item.message.get("role").and_then(Value::as_str) == Some("assistant"))
                .then(|| item.message.get("content").and_then(Value::as_str))
                .flatten()
                .filter(|content| !content.trim().is_empty())
            });
            recovered.push(json!({
                "slot_index": slot.slot_index,
                "id": slot.slot_id,
                "agent_id": agent_id,
                "run_id": run_id,
                "status": terminal.and_then(|meta| meta.get("status")).and_then(Value::as_str).unwrap_or("unknown_after_resume"),
                "terminal_reason": terminal.and_then(|meta| meta.get("finish_reason")).and_then(Value::as_str),
                "metrics_completeness": terminal.and_then(|meta| meta.get("metrics_completeness")).and_then(Value::as_str).unwrap_or("recorded"),
                "result": result,
            }));
        }
        let group_id = group_id?;
        recovered.sort_by_key(|slot| {
            slot.get("slot_index")
                .and_then(Value::as_u64)
                .unwrap_or(u64::MAX)
        });
        let all_terminal = recovered.iter().all(|slot| {
            matches!(
                slot.get("status").and_then(Value::as_str),
                Some("completed" | "failed" | "cancelled" | "interrupted")
            )
        });
        let all_completed = recovered
            .iter()
            .all(|slot| slot.get("status").and_then(Value::as_str) == Some("completed"));
        let status = if all_terminal && all_completed {
            WorkUnitStatus::Completed
        } else {
            WorkUnitStatus::CompletedWithIssues
        };
        let mut output = json!({
            "type": "agent_fanout_group",
            "group_id": group_id,
            "title": group_id,
            "status": status.as_str(),
            "target_count": target_count,
            "recovered_slots": recovered,
            "recovery": {
                "source": "session_journal",
                "runtime_binding_required": false,
                "task_output_call": format!("task_output(task_id='{group_id}')"),
                "do_not_rerun_when_user_asks_for_results": true,
            },
            "hint": "Recovered from the durable session journal; this is a settled historical observation, not a live fanout control handle.",
        });
        astra_text_utils::credential_redaction::redact_credentials_in_json(&mut output);
        let output = output.to_string();
        let (chunk, end, total_bytes, total_lines) =
            astra_text_utils::credential_redaction::redacted_output_window(
                &output,
                offset as usize,
                max_bytes,
            );
        Some(FanoutTaskOutputProjection {
            group_id: group_id.clone(),
            revision: 1,
            snapshot: BgTaskOutputSnapshot {
                kind: "agent fanout".into(),
                title: Some(group_id.clone()),
                output: chunk,
                end_offset: end as u64,
                total_bytes: total_bytes as u64,
                total_lines: total_lines as u64,
                status,
                output_ref: format!("agent_fanout:{group_id}"),
                output_revision: None,
                output_complete: None,
            },
        })
    }

    async fn task_kill_bg(&self, args: &Value) -> String {
        let task_id = match background_task_id_arg(args) {
            Ok(Some(id)) => id,
            Err(error) => return format_background_task_argument_error(error),
            Ok(None) => return format_background_task_argument_error("task_id is required"),
        };
        let mut tasks = self.background_tasks.clone();
        let result = if tasks.get(&task_id).is_some() {
            tasks.kill(&task_id)
        } else if let Some(ctx) = &self.spawn_context
            && ctx
                .spawner
                .child_status_snapshot(&ctx.agent_id)
                .await
                .iter()
                .any(|state| state.agent_id == task_id)
        {
            crate::tui::bg_task_rendering::stop_background_task_with_agents(
                &mut tasks,
                Some(&ctx.spawner),
                &[],
                &task_id,
            )
            .await
            .map(|_| ())
        } else {
            Err(BackgroundTaskError::not_found(&task_id))
        };
        match result {
            Ok(()) => serde_json::json!({ "ok": true, "kind": "background_task", "task_id": task_id, "status": "stop_requested", "terminal": false,
                "message": "Cancellation accepted; observe the task for confirmed exit." }).to_string(),
            Err(error) => format_background_task_stop_error(&error),
        }
    }

    /// Sleep for a specified duration without holding a shell process.
    async fn sleep_tool(&self, args: &Value) -> String {
        const MAX_SLEEP_MS: u64 = 300_000; // 5 minutes max

        let duration_ms = match args.get("duration_ms").and_then(Value::as_u64) {
            Some(ms) if ms > 0 => ms.min(MAX_SLEEP_MS),
            Some(_) => return "Error: duration_ms must be positive".to_string(),
            None => return "Error: 'duration_ms' is required".to_string(),
        };

        let reason = args
            .get("reason")
            .and_then(Value::as_str)
            .unwrap_or("waiting");

        eprintln!(
            "  {}",
            format!("💤 Sleeping for {}ms ({})", duration_ms, reason).dim()
        );

        tokio::time::sleep(std::time::Duration::from_millis(duration_ms)).await;

        serde_json::json!({
            "success": true,
            "slept_ms": duration_ms,
            "reason": reason
        })
        .to_string()
    }

    // ── Env tool: environment variable management ─────────────────────────────

    fn handle_introspect(&self, args: &Value) -> String {
        if args.get("explain").is_some() {
            return "Error: Explain selectors require the server capacity; use an existing local artifact handle for CLI/Edge snapshots".to_string();
        }
        if args.get("artifact").is_some() {
            let request = astra_turn_core::introspect::IntrospectRequest::from_args(args);
            if !request.source_policy.allows_edge_local_artifacts() {
                return format!(
                    "Error: source_policy={} does not allow CLI/Edge-local artifact recovery",
                    request.source_policy.as_str()
                );
            }
            let Some(session_id) = self.active_session_id().filter(|id| !id.is_empty()) else {
                return "Error: introspect artifact recovery requires an active session"
                    .to_string();
            };
            let store = astra_services::local_session_artifact_store();
            let session_dir = match store.session_dir(&session_id) {
                Ok(session_dir) => session_dir,
                Err(error) => {
                    return format!(
                        "Error: could not resolve the active session for artifact recovery: {error}"
                    );
                }
            };
            if let Some(result) =
                crate::explain_analyze_artifact::resolve_request(&session_dir, args)
            {
                return result.unwrap_or_else(|error| format!("Error: {error}"));
            }
            return astra_turn_core::tool_result_storage::resolve_session_tool_result_artifact_request(
                &session_dir,
                args,
            )
            .unwrap_or_else(|| {
                Err("introspect artifact recovery request was not recognized".to_string())
            })
            .unwrap_or_else(|error| format!("Error: {error}"));
        }
        let request = astra_turn_core::introspect::IntrospectRequest::from_args(args);

        if !request.format.is_json() && request.source_policy.allows_edge_local_artifacts() {
            match request.facet {
                astra_core::ObservationFacet::Cache => return self.handle_introspect_cache(),
                astra_core::ObservationFacet::SessionMemory => {
                    return format!(
                        "Remote session-memory snapshot: unknown (local evidence only)\n\n{}",
                        Self::render_session_memory_introspect(self.active_session_id().as_deref())
                    );
                }
                _ => {}
            }
        }

        let snapshot = self
            .introspect_snapshot
            .read()
            .unwrap_or_else(|poisoned| {
                astra_core::agent_warn!("introspect", "recovering from poisoned RwLock");
                poisoned.into_inner()
            })
            .clone();

        // Fall back to a zero-state snapshot on the first turn (before the
        // host has had a chance to populate one) so the model always gets
        // structured output instead of an opaque "first turn" string.
        let mut snap = match snapshot {
            Some(mut snapshot) => {
                astra_turn_core::introspect::mark_snapshot_age(
                    &mut snapshot,
                    self.journal_turn_index
                        .load(std::sync::atomic::Ordering::Acquire),
                );
                snapshot
            }
            None => astra_turn_core::introspect::IntrospectSnapshot::default(),
        };

        // Read only for requested local-capable judgment facets. These facts
        // are historical source-qualified observations, not live authority.
        if request.source_policy.allows_edge_local_artifacts()
            && astra_services::semantic_judgment_observation::semantic_judgment_facet_enabled(
                request.facet,
            )
            && let Some(session_id) = self.active_session_id().filter(|sid| !sid.is_empty())
        {
            if snap.semantic_judgments.is_none()
                || request.source_policy == astra_core::SourcePolicy::LocalOnly
            {
                let window =
                    crate::cli::journal_digest::read_attached_observation_window(&session_id, None);
                let mut view = match window {
                    Ok(window) => window.semantic_judgments(&session_id, request.depth),
                    Err(_) => astra_services::semantic_judgment_observation::SemanticJudgmentView::unavailable(astra_services::semantic_judgment_observation::SemanticJudgmentCoverage::SourceUnavailable),
                };
                view.scope = astra_services::semantic_judgment_observation::SemanticJudgmentScope::LocalJournalAtRead;
                snap.semantic_judgments = Some(view);
            }
            if snap.judgment_usage.is_none()
                || request.source_policy == astra_core::SourcePolicy::LocalOnly
            {
                let captured = crate::explain_analyze_artifact::local_judgment_usage(&session_id);
                let mut usage =
                    astra_turn_core::introspect::JudgmentUsageSnapshot::from_ledger(captured.facts);
                usage.scope = captured.scope;
                usage.capture_incomplete = true;
                usage.input_complete = false;
                usage.output_complete = false;
                for group in &mut usage.groups {
                    group.input_complete = false;
                    group.output_complete = false;
                }
                if usage.coverage
                    == astra_turn_core::introspect::JudgmentUsageCoverage::LedgerUnavailable
                {
                    usage.coverage =
                        astra_turn_core::introspect::JudgmentUsageCoverage::LocalCaptureUnavailable;
                }
                snap.judgment_usage = Some(usage);
            }
        }

        // Overlay session-scoped injection freshness. The per-turn
        // snapshot lives on `AgenticLoopState` (not session) so the
        // runtime leaves this empty; we fill it here from the
        // session-scoped history maintained via `observe_bridge_injections`.
        // Subtopic-agnostic: `render_all` and `noise` both need it.
        if let Some(obs) = self.observability_session.as_ref()
            && let Ok(s) = obs.read()
        {
            snap.injection_freshness = astra_turn_core::injection_tracking::freshness_report(
                &s.injection_history,
                s.turn_number,
            );
            snap.current_round = s.turn_number;
            for advisory in astra_turn_core::injection_tracking::stale_channel_advisories(
                &snap.injection_freshness,
            ) {
                if !snap.alerts.iter().any(|existing| existing == &advisory) {
                    snap.alerts.push(advisory);
                }
            }
        }

        let rendered = astra_turn_core::introspect::render_introspect_request(&snap, &request);
        if request.format.is_json()
            || !matches!(
                request.facet,
                astra_core::ObservationFacet::Session | astra_core::ObservationFacet::Overview
            )
        {
            return rendered;
        }
        if !request.source_policy.allows_edge_local_artifacts() {
            return rendered;
        }
        let Some(session_id) = self.active_session_id().filter(|sid| !sid.is_empty()) else {
            return rendered;
        };
        let store = astra_services::local_session_artifact_store();
        let Ok(session_dir) = store.session_dir(&session_id) else {
            return rendered;
        };
        match crate::explain_analyze_artifact::latest_notice(&session_dir) {
            Ok(Some(notice)) => format!("{rendered}\n\n{notice}"),
            Ok(None) => rendered,
            Err(error) => {
                format!("{rendered}\n\nExplain Analyze artifact status unavailable: {error}")
            }
        }
    }

    async fn handle_introspect_with_remote(&self, args: &Value) -> String {
        let request = astra_turn_core::introspect::IntrospectRequest::from_args(args);
        if args.get("explain").is_some()
            || args.get("artifact").is_some()
            || request.facet != astra_core::ObservationFacet::SessionMemory
            || matches!(
                request.source_policy,
                astra_core::SourcePolicy::LocalOnly | astra_core::SourcePolicy::LiveOnly
            )
        {
            return self.handle_introspect(args);
        }

        let session = self.active_session_id();
        let local =
            if request.format.is_json() || !request.source_policy.allows_edge_local_artifacts() {
                self.handle_introspect(args)
            } else {
                Self::render_session_memory_introspect(session.as_deref())
            };
        let remote = match (session, self.cloud_base.as_deref(), self.cloud_token()) {
            (Some(session), Some(base), Some(token)) if !session.is_empty() => {
                match astra_thin_client::ThinClient::new(base, None) {
                    Ok(api) => crate::cli::slash::slash_memory::load_remote_session_memory(
                        &api, &token, &session,
                    )
                    .await
                    .map(|record| {
                        if record.is_some() {
                            "present"
                        } else {
                            "not returned"
                        }
                        .to_owned()
                    }),
                    Err(error) => Err(error.to_string()),
                }
            }
            _ => Err("no active session or authenticated server connection".into()),
        };
        let (availability, detail) = match remote {
            Ok(status) => ("available", status),
            Err(error) => ("unavailable", Self::safe_session_memory_detail(&error, 512)),
        };
        let status = if availability == "available" {
            detail.clone()
        } else {
            format!("unknown ({detail})")
        };
        if request.format.is_json() {
            let Ok(mut report) = serde_json::from_str::<Value>(&local) else {
                return local;
            };
            let provider = json!({"status": availability, "reason": detail});
            report["data_coverage"]["providers"]["remote_session_memory"] = provider;
            if availability == "available" {
                report["data_coverage"]["overall"] = json!("partial");
            }
            let cloud_only = request.source_policy == astra_core::SourcePolicy::CloudOnly;
            if cloud_only {
                if let Some(providers) = report["data_coverage"]["providers"].as_object_mut() {
                    providers.remove("local_journal");
                }
                if let Some(warnings) = report["data_coverage"]["warnings"].as_array_mut() {
                    warnings.retain(|warning| {
                        warning
                            .as_str()
                            .is_none_or(|text| !text.contains("CLI/Edge-local"))
                    });
                }
                if let Some(observations) = report["observations"].as_array_mut() {
                    observations
                        .retain(|observation| observation["kind"] != "data_surface_unavailable");
                }
            } else if let Some(observations) = report["observations"].as_array_mut() {
                for observation in observations {
                    if observation["kind"] == "data_surface_unavailable" {
                        observation["summary"] =
                            json!("Local session-memory extraction events are unavailable.");
                    }
                }
            }
            report["data_coverage"]["source"] = json!("remote_session_memory");
            report["summary"] = json!(format!(
                "Remote session-memory snapshot: {status}. Extraction-event details are unavailable."
            ));
            report["view"]["data_coverage"] = report["data_coverage"].clone();
            return serde_json::to_string(&report).unwrap_or(local);
        }
        if request.source_policy == astra_core::SourcePolicy::CloudOnly {
            return format!("Remote session-memory snapshot: {status}");
        }
        format!("Remote session-memory snapshot: {status}\n\n{local}")
    }

    /// Local journal evidence is not an authoritative Server snapshot.
    fn render_session_memory_introspect(session_id: Option<&str>) -> String {
        let Some(session_id) = session_id.filter(|sid| !sid.is_empty()) else {
            return "# session-memory diagnostics\n\nNo active session journal.".to_string();
        };
        let window = match astra_services::session_journal::read_journal_observation_window(
            &astra_services::OwnerScope::local_user(),
            session_id,
        ) {
            Ok(window) => window,
            Err(error) => {
                return format!(
                    "# session-memory diagnostics\n\njournal unavailable: failed to read session journal for {session_id}: {error}"
                );
            }
        };
        let mut body = Self::render_session_memory_journal_fallback(session_id, &window.events)
            .unwrap_or_else(|| "# session-memory diagnostics\n\nsource: local_journal (bounded observation window)\nNo local session-memory events or context-assembly traces observed; Server evidence may exist.".to_string());
        if !window.available {
            body.push_str("\n\nNo local journal is available on this machine.");
        }
        if window.truncated {
            body.push_str("\n\nLocal journal observation was truncated.");
        }
        if window.malformed_records > 0 {
            body.push_str(&format!(
                "\nMalformed records in local window: {}",
                window.malformed_records
            ));
        }
        body
    }

    fn render_session_memory_journal_fallback(
        session_id: &str,
        events: &[astra_services::session_journal::JournalEvent],
    ) -> Option<String> {
        use std::fmt::Write as _;

        if events.is_empty() {
            return None;
        }
        let safe_text = |text: &str| Self::safe_session_memory_detail(text, 512);

        let extractions: Vec<_> = events
            .iter()
            .filter(|event| {
                event.event_type
                    == astra_services::session_journal::JournalEventType::SessionMemoryExtraction
            })
            .collect();
        let session_end = events.iter().any(|event| {
            event.event_type == astra_services::session_journal::JournalEventType::SessionEnd
        });
        let last_turn_error = events.iter().rev().find(|event| {
            event.event_type == astra_services::session_journal::JournalEventType::TurnError
        });
        let last_cache_break = events.iter().rev().find(|event| {
            event.event_type == astra_services::session_journal::JournalEventType::PipelineAlert
                && event
                    .metadata
                    .as_ref()
                    .and_then(|meta| meta.get("alert_rule"))
                    .and_then(serde_json::Value::as_str)
                    == Some("prompt_cache_break")
        });

        let mut out = String::from("# session-memory diagnostics\n\n");
        writeln!(out, "source: local_journal (bounded observation window)").ok();
        writeln!(out, "session_id: {session_id}").ok();
        writeln!(
            out,
            "session_end: {}",
            if session_end {
                "present"
            } else {
                "not observed in local window"
            }
        )
        .ok();

        if extractions.is_empty() {
            out.push_str("\n## extraction journal\n(none observed in local window)\n");
        } else {
            let extracted = extractions
                .iter()
                .filter(|event| {
                    event
                        .metadata
                        .as_ref()
                        .and_then(|m| m.get("outcome"))
                        .and_then(serde_json::Value::as_str)
                        == Some("extracted")
                })
                .count();
            let skipped = extractions
                .iter()
                .filter(|event| {
                    event
                        .metadata
                        .as_ref()
                        .and_then(|m| m.get("outcome"))
                        .and_then(serde_json::Value::as_str)
                        == Some("skipped")
                })
                .count();
            let errored = extractions
                .iter()
                .filter(|event| {
                    event
                        .metadata
                        .as_ref()
                        .and_then(|m| m.get("outcome"))
                        .and_then(serde_json::Value::as_str)
                        == Some("errored")
                })
                .count();
            writeln!(
                out,
                "\nextractions_journal: {}  extracted={} skipped={} errored={}",
                extractions.len(),
                extracted,
                skipped,
                errored
            )
            .ok();
            out.push_str("\n## extraction journal (newest last)\n");
            for event in extractions
                .iter()
                .rev()
                .take(8)
                .collect::<Vec<_>>()
                .into_iter()
                .rev()
            {
                let meta = event.metadata.as_ref();
                let outcome = meta
                    .and_then(|m| m.get("outcome"))
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("?");
                let reason = meta
                    .and_then(|m| m.get("reason"))
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("-");
                let source = meta
                    .and_then(|m| m.get("source"))
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("-");
                let model = meta
                    .and_then(|m| m.get("selector_model"))
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("-");
                let llm_reason = meta
                    .and_then(|m| m.get("llm_reason"))
                    .and_then(serde_json::Value::as_str);
                let llm_detail = meta
                    .and_then(|m| m.get("llm_detail"))
                    .and_then(serde_json::Value::as_str);
                let messages = meta
                    .and_then(|m| m.get("messages_count"))
                    .and_then(serde_json::Value::as_u64)
                    .unwrap_or(0);
                let mut line = format!("- t{} {}", event.turn.unwrap_or(0), safe_text(outcome));
                if source != "-" {
                    line.push_str(&format!(" source={}", safe_text(source)));
                }
                if reason != "-" {
                    line.push_str(&format!(" reason={}", safe_text(reason)));
                }
                if let Some(llm_reason) = llm_reason {
                    line.push_str(&format!(" llm_reason={}", safe_text(llm_reason)));
                }
                if let Some(llm_detail) = llm_detail {
                    line.push_str(&format!(" llm_detail={}", safe_text(llm_detail)));
                }
                line.push_str(&format!(" model={} messages={messages}", safe_text(model)));
                writeln!(out, "{line}").ok();
            }
            if extractions.len() > 8 {
                writeln!(out, "… ({} older records elided)", extractions.len() - 8).ok();
            }
        }

        if let Some(event) = last_turn_error {
            let error = event.error.as_deref().unwrap_or("-");
            writeln!(
                out,
                "\nlast_turn_error: t{} {}",
                event.turn.unwrap_or(0),
                safe_text(error)
            )
            .ok();
        }
        if let Some(event) = last_cache_break {
            let msg = event
                .metadata
                .as_ref()
                .and_then(|m| m.get("alert_message"))
                .and_then(serde_json::Value::as_str)
                .unwrap_or("prompt cache break");
            writeln!(out, "last_cache_alert: {}", safe_text(msg)).ok();
        }
        if let Some(pipeline) = Self::render_session_memory_pipeline_traces(&events) {
            writeln!(out, "\n{pipeline}").ok();
        }
        Some(out)
    }

    fn render_session_memory_pipeline_traces(
        events: &[astra_services::session_journal::JournalEvent],
    ) -> Option<String> {
        use std::fmt::Write as _;

        let traces: Vec<_> = events
            .iter()
            .filter(|event| {
                event.event_type
                    == astra_services::session_journal::JournalEventType::ContextAssemblyRecorded
            })
            .filter_map(Self::render_session_memory_pipeline_trace_line)
            .collect();
        if traces.is_empty() {
            return None;
        }

        let mut out = String::from("## turn-pipeline session memory (newest last)\n");
        let tail = traces.iter().rev().take(6).collect::<Vec<_>>();
        for line in tail.into_iter().rev() {
            writeln!(out, "{line}").ok();
        }
        if traces.len() > 6 {
            writeln!(out, "… ({} older records elided)", traces.len() - 6).ok();
        }
        Some(out)
    }

    fn render_session_memory_pipeline_trace_line(
        event: &astra_services::session_journal::JournalEvent,
    ) -> Option<String> {
        let trace = event.context_assembly_trace.as_ref()?;
        let system_prompt = trace.get("system_prompt")?;
        let session_memory = system_prompt.get("session_memory_injected");
        let selected = trace
            .get("memory")
            .and_then(|memory| memory.get("memories_selected"))
            .and_then(serde_json::Value::as_array)
            .map(|entries| entries.len())
            .unwrap_or(0);
        let turn = event.turn.unwrap_or(0);

        let Some(session_memory) = session_memory.filter(|value| !value.is_null()) else {
            return Some(format!(
                "- t{turn} session_memory=absent retrieved_memories={selected}"
            ));
        };

        let source = session_memory
            .get("memory_type")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("-");
        let source = Self::safe_session_memory_detail(source, 80);
        let tokens = session_memory
            .get("tokens")
            .and_then(serde_json::Value::as_u64)
            .unwrap_or(0);
        let preview = session_memory
            .get("content_preview")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("");
        let preview = Self::safe_session_memory_detail(preview, 80);

        Some(format!(
            "- t{turn} session_memory=present source={source} tokens={tokens} retrieved_memories={selected} preview=\"{preview}\""
        ))
    }

    fn safe_session_memory_detail(text: &str, max_chars: usize) -> String {
        astra_text_utils::credential_redaction::redact_credentials_for_display_streaming(
            text,
            256 * 1024,
        )
        .map(|(redacted, _)| {
            let single_line = redacted.replace(['\r', '\n'], " ⏎ ");
            astra_text_utils::str_preview::truncate_str(&single_line, max_chars)
        })
        .unwrap_or_else(|_| "[detail exceeds safe display limit]".to_string())
    }

    /// `introspect(facet="cache")` — prefer recent `llm_capture_*.json`
    /// files for full cache-diagnosis rules, then fall back to the live
    /// in-memory recent-round ring for per-round token/cache trend.
    ///
    /// Full cache-control marker diagnosis requires `full_llm_capture=true`.
    /// The lightweight fallback is still useful for identifying prompt/cache
    /// growth, cache-hit collapse, and cache-creation churn without disk I/O.
    fn handle_introspect_cache(&self) -> String {
        use astra_turn_core::introspect::cache_diagnosis;
        let live_snapshot = self
            .introspect_snapshot
            .read()
            .unwrap_or_else(|poisoned| {
                astra_core::agent_warn!("introspect", "recovering from poisoned RwLock");
                poisoned.into_inner()
            })
            .clone();

        let session_id = match self.active_session_id() {
            Some(s) if !s.trim().is_empty() => s,
            _ => {
                if let Some(snapshot) = live_snapshot.as_ref()
                    && !snapshot.recent_rounds.is_empty()
                {
                    return cache_diagnosis::render_recent_round_history_markdown(
                        &snapshot.recent_rounds,
                    );
                }
                return cache_diagnosis::render_findings_markdown(&[], &[]);
            }
        };
        let session_dir =
            match astra_services::local_session_artifact_store().session_dir(&session_id) {
                Ok(path) => path,
                Err(error) => {
                    astra_core::agent_warn!(
                        "introspect",
                        "cache diagnosis: invalid session artifact path for {session_id}: {error}",
                    );
                    return cache_diagnosis::render_findings_markdown(&[], &[]);
                }
            };
        let rounds = match cache_diagnosis::load_session_captures(&session_dir) {
            Ok(rs) => rs,
            Err(e) => {
                astra_core::agent_warn!(
                    "introspect",
                    "cache diagnosis: failed to read session dir {}: {e}",
                    session_dir.display(),
                );
                Vec::new()
            }
        };
        if rounds.is_empty()
            && let Some(snapshot) = live_snapshot.as_ref()
            && !snapshot.recent_rounds.is_empty()
        {
            return cache_diagnosis::render_recent_round_history_markdown(&snapshot.recent_rounds);
        }
        let findings = cache_diagnosis::evaluate_all(&rounds);
        cache_diagnosis::render_findings_markdown(&rounds, &findings)
    }

    pub fn update_introspect_snapshot(
        &self,
        snapshot: astra_turn_core::introspect::IntrospectSnapshot,
    ) {
        if let Ok(mut guard) = self.introspect_snapshot.write() {
            *guard = Some(snapshot);
        }
    }

    /// Check if a variable name suggests it contains sensitive data.
    fn is_sensitive_var(name: &str) -> bool {
        env_tools::is_sensitive_var(name)
    }

    /// Expand the sandbox boundary to include an additional directory.
    /// Called when the user approves access to a path outside the project.
    ///
    /// Validates the path before mutating the policy. Rejects:
    /// - non-absolute paths ([`SandboxExpansionError::NotAbsolute`])
    /// - the filesystem root `/` ([`SandboxExpansionError::RootPath`])
    /// - parent-dir (`..`) traversal escapes ([`SandboxExpansionError::TraversalEscape`])
    /// - system-sensitive directories and credential paths
    ///   ([`SandboxExpansionError::SystemSensitivePath`])
    ///
    /// This is defense-in-depth: most call paths pre-validate via
    /// `sandbox_retry::checked_expand_path`, but this gate ensures
    /// user-supplied inputs (e.g. `--add-dir`, `ASTRA_CLI_ADD_DIRS`)
    /// cannot open `/` or `/etc`.
    pub fn expand_sandbox_path(&self, dir: PathBuf) -> Result<PathBuf, SandboxExpansionError> {
        Self::validate_sandbox_expansion(&dir)?;
        let dir = astra_sandbox::canonicalize_parent_and_append(&dir)
            .map_err(|_| SandboxExpansionError::UnresolvedPath)?;
        self.commit_sandbox_expansion(dir, None)
    }

    pub(crate) fn expand_approved_sandbox_scope(
        &self,
        scope: &astra_sandbox::SandboxApprovalScope,
    ) -> Result<PathBuf, SandboxExpansionError> {
        self.commit_sandbox_expansion(scope.path().to_path_buf(), Some(scope))
    }

    fn validate_sandbox_expansion(dir: &Path) -> Result<(), SandboxExpansionError> {
        if !dir.is_absolute() {
            return Err(SandboxExpansionError::NotAbsolute);
        }
        if dir == Path::new("/") {
            return Err(SandboxExpansionError::RootPath);
        }
        if dir
            .components()
            .any(|c| matches!(c, std::path::Component::ParentDir))
        {
            return Err(SandboxExpansionError::TraversalEscape);
        }
        if astra_sandbox::is_never_readable_path(dir) {
            return Err(SandboxExpansionError::SystemSensitivePath);
        }
        Ok(())
    }

    fn commit_sandbox_expansion(
        &self,
        dir: PathBuf,
        scope: Option<&astra_sandbox::SandboxApprovalScope>,
    ) -> Result<PathBuf, SandboxExpansionError> {
        Self::validate_sandbox_expansion(&dir)?;
        let mut basis = astra_core::sync_poison::recover_mutex_lock(&self.permission_sandbox_basis);
        let mut guard = self
            .sandbox_policy
            .write()
            .map_err(|_| SandboxExpansionError::PolicyLockPoisoned)?;
        let policy = guard
            .as_mut()
            .ok_or(SandboxExpansionError::NoSandboxPolicy)?;
        if let Some(scope) = scope {
            policy
                .add_approved_scope(scope)
                .map_err(|_| SandboxExpansionError::UnresolvedPath)?;
        } else {
            policy
                .add_canonical_allowed_path(dir.clone())
                .map_err(|_| SandboxExpansionError::UnresolvedPath)?;
        }
        if let Some(basis) = basis.as_mut() {
            if basis.skill_policy.is_some() {
                basis.skill_policy = Some(policy.clone());
            } else {
                basis.baseline = Some(policy.clone());
            }
        }
        Ok(dir)
    }

    /// Set per-turn budget pressure before executing a batch of tool calls.
    /// 0.0 = normal, 0.3 = trimming, 0.6 = compact, 0.9 = aggressive.
    pub fn set_budget_pressure(&self, pressure: f64) {
        if let Ok(mut p) = self.budget_pressure.lock() {
            *p = pressure.clamp(0.0, 1.0);
        }
    }

    /// Read current budget pressure. Returns 0.0 if mutex is poisoned.
    pub fn get_budget_pressure(&self) -> f64 {
        self.budget_pressure.lock().map(|p| *p).unwrap_or(0.0)
    }

    /// Output limit scaled by the currently supplied context pressure.
    fn scaled_output_limit(&self) -> usize {
        self.scaled_output_limit_for("")
    }

    /// Per-tool variant: applies per-tool cap as the base *before* pressure
    /// scaling. This makes per-tool caps absolute upper bounds — even at zero
    /// pressure, grep can never exceed 10KB. Previous inline `.min(N)` calls
    /// applied after scaling, so caps only kicked in when `scaled > N`.
    fn scaled_output_limit_for(&self, tool_name: &str) -> usize {
        let base = per_tool_output_limit(tool_name);
        let pressure = self.get_budget_pressure();
        let token_scale = 1.0 - (pressure * 0.75); // 0.0→1.0, 0.9→0.325

        let limit = (base as f64 * token_scale.max(0.25)) as usize;
        limit.max(1024)
    }

    fn finalize_tool_output(&self, output: String, name: &str) -> String {
        // This executor has neither a session owner nor a tool-call id. It
        // must therefore preserve the evidence exactly; the session-aware
        // recording pipeline is the sole boundary allowed to turn oversized
        // output into a recoverable artifact handle.
        let (output, _) =
            astra_text_utils::credential_redaction::redact_credentials_for_display(&output);
        normalize_empty_output(output, name)
    }

    pub async fn execute_with_metadata_cancelable(
        &self,
        name: &str,
        args: &Value,
        cancel_token: Option<&tokio_util::sync::CancellationToken>,
    ) -> ToolExecutionOutcome {
        self.execute_with_invocation_metadata_cancelable(
            name,
            args,
            astra_tools::tool_engine::ToolInvocationMetadata::default(),
            cancel_token,
        )
        .await
    }

    pub async fn execute_with_invocation_metadata_cancelable(
        &self,
        name: &str,
        args: &Value,
        invocation: astra_tools::tool_engine::ToolInvocationMetadata<'_>,
        cancel_token: Option<&tokio_util::sync::CancellationToken>,
    ) -> ToolExecutionOutcome {
        self.execute_run_with_cancel(name, args, invocation, cancel_token)
            .await
            .into_outcome()
    }

    /// Synchronous core for Windows `powershell` execution. Returns
    /// `Some(outcome)` when `name` matches a cancel-aware shell tool, allowing
    /// the caller to invoke this directly inside `tokio::task::spawn_blocking`
    /// without re-entering the runtime via `Handle::block_on`. Returns `None`
    /// for any other tool, signaling that the caller should fall back to the
    /// generic async path.
    pub fn execute_blocking_shell_tool(
        &self,
        name: &str,
        args: &Value,
        invocation: astra_tools::tool_engine::ToolInvocationMetadata<'_>,
        cancel_token: Option<&tokio_util::sync::CancellationToken>,
    ) -> Option<ToolExecutionOutcome> {
        #[cfg(windows)]
        if name == "powershell" {
            let mut outcome = self.powershell_with_cancel(args, cancel_token, invocation);
            outcome.output = self.finalize_tool_output(outcome.output, name);
            return Some(outcome);
        }
        let _ = invocation; // PowerShell does not consume invocation metadata.
        #[cfg(not(windows))]
        let _ = (name, args, cancel_token);
        None
    }

    pub async fn execute_with_metadata(&self, name: &str, args: &Value) -> ToolExecutionOutcome {
        self.execute_with_invocation_metadata(
            name,
            args,
            astra_tools::tool_engine::ToolInvocationMetadata::default(),
        )
        .await
    }

    pub async fn execute_with_invocation_metadata(
        &self,
        name: &str,
        args: &Value,
        invocation: astra_tools::tool_engine::ToolInvocationMetadata<'_>,
    ) -> ToolExecutionOutcome {
        self.execute_run_with_cancel(name, args, invocation, None)
            .await
            .into_outcome()
    }

    /// Test convenience; production entrypoints preserve structured outcomes.
    #[cfg(test)]
    pub async fn execute(&self, name: &str, args: &Value) -> String {
        self.execute_with_metadata(name, args).await.output
    }

    async fn execute_run_with_cancel(
        &self,
        name: &str,
        args: &Value,
        invocation: astra_tools::tool_engine::ToolInvocationMetadata<'_>,
        cancel_token: Option<&tokio_util::sync::CancellationToken>,
    ) -> EdgeToolRun {
        self.execute_run_with_native_interaction(
            name,
            args,
            invocation,
            cancel_token,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .await
    }

    /// Selected-provider entrypoint. Its per-invocation gate must route the
    /// exact authenticated callback identity/generation to the existing
    /// DurableRunUserPromptGate. Never store a mutable global question gate:
    /// foreground and child invocations may share this edge executor.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn execute_native_provider_invocation(
        &self,
        protocol: astra_turn_core::provider_resolution::NativeCollaboratorProtocol,
        tool_name: &str,
        args: &Value,
        invocation: astra_tools::tool_engine::ToolInvocationMetadata<'_>,
        cancel_token: Option<&tokio_util::sync::CancellationToken>,
        gate: &dyn astra_tools::ProviderInteractionGate,
        execution_ceiling: &astra_server_types::edge_ws_protocol::EdgeExecutionCeiling,
        runtime_approval: Option<&ApprovedNativeRuntime>,
        input_rx: tokio::sync::mpsc::Receiver<astra_edge::EdgeInvocationInput>,
        validate_dispatch: &(dyn Fn() -> Result<(), astra_tools::ToolResult> + Send + Sync),
    ) -> ToolExecutionOutcome {
        self.execute_run_with_native_interaction(
            tool_name,
            args,
            invocation,
            cancel_token,
            Some(gate),
            Some(execution_ceiling),
            Some(protocol),
            runtime_approval,
            Some(input_rx),
            Some(validate_dispatch),
            None,
        )
        .await
        .into_outcome()
    }

    // Independent invocation controls are checked together, not inferred from tool arguments.
    #[allow(clippy::too_many_arguments)]
    async fn execute_run_with_native_interaction(
        &self,
        name: &str,
        args: &Value,
        invocation: astra_tools::tool_engine::ToolInvocationMetadata<'_>,
        cancel_token: Option<&tokio_util::sync::CancellationToken>,
        native_gate: Option<&dyn astra_tools::ProviderInteractionGate>,
        execution_ceiling: Option<&astra_server_types::edge_ws_protocol::EdgeExecutionCeiling>,
        native_protocol: Option<astra_turn_core::provider_resolution::NativeCollaboratorProtocol>,
        runtime_approval: Option<&ApprovedNativeRuntime>,
        input_rx: Option<tokio::sync::mpsc::Receiver<astra_edge::EdgeInvocationInput>>,
        validate_dispatch: Option<&(dyn Fn() -> Result<(), astra_tools::ToolResult> + Send + Sync)>,
        workspace_transition: Option<&tokio::sync::RwLockWriteGuard<'_, ()>>,
    ) -> EdgeToolRun {
        let canonical_native = runtime_approval.filter(|approval| {
            native_protocol.is_none_or(|protocol| protocol == approval.protocol)
        });
        if runtime_approval.is_some() && canonical_native.is_none() {
            return EdgeToolRun::failure_evidence(
                "native collaborator protocol and admission receipt do not match".into(),
                astra_core::ToolFailureEvidence::from_error_kind(
                    astra_core::ErrorKind::ToolBinding,
                ),
            );
        }
        let argument_validation = if let Some(approved) = canonical_native {
            let declaration = &approved.snapshot.tool_declarations[0];
            astra_tools::schemas::validate_tool_arguments_against_schema(
                name,
                args,
                &json!({"type": "function", "function": {
                    "name": declaration.native_tool_name,
                    "parameters": declaration.input_schema,
                }}),
            )
        } else if runtime_env_builtin_registry().get(name).is_none() {
            rwlock_read_project_or_default(
                &self.cli_local_provider_schemas,
                "provider_owned_schema_argument_validation",
                |schemas| {
                    schemas
                        .iter()
                        .find(|schema| {
                            astra_turn_core::tool::schema::tool_schema_name(schema) == Some(name)
                        })
                        .cloned()
                },
            )
            .or_else(|| {
                rwlock_read_project_or_default(
                    &self.mcp_runtime,
                    "mcp_runtime_schema_snapshot",
                    |runtime| {
                        runtime
                            .schemas
                            .iter()
                            .find(|schema| {
                                astra_turn_core::tool::schema::tool_schema_name(schema)
                                    == Some(name)
                            })
                            .cloned()
                    },
                )
            })
            .map(|schema| {
                astra_tools::schemas::validate_tool_arguments_against_schema(name, args, &schema)
            })
            .unwrap_or(Ok(()))
        } else {
            astra_tools::schemas::validate_tool_arguments(name, args)
        };
        if let Err(error) = argument_validation {
            return EdgeToolRun::from_tool_result(error.into_tool_result());
        }
        // Executor-only native capacity is admitted by the authenticated
        // delivery grant plus its local frozen approval, not model visibility.
        // Ordinary/root dispatch cannot supply this receipt.
        if canonical_native.is_none() {
            if let Some(error) = self.tool_admission_denial(name, args) {
                return error;
            }
        }
        // Check authoring policy before dispatching controls or acquiring a
        // workspace lease. Sending child input can cause real side effects.
        if is_plan_mode_blocked_tool(name, args) && self.plan_mode_authoring_active().await {
            return EdgeToolRun::from_tool_result(
                astra_tools::ToolResult::error(format!(
                    "Tool '{name}' is blocked while plan mode is active. Finish investigation, then call exit_plan_mode with the plan; execution follows the user's current permissions."
                )).with_execution_not_started(),
            );
        }
        if matches!(
            name,
            "task_output" | "task_stop" | "task_list" | "task_input"
        ) {
            let task_id = background_task_id_arg(args).ok().flatten();
            if cancel_token.is_some_and(tokio_util::sync::CancellationToken::is_cancelled) {
                return EdgeToolRun::from_tool_result(astra_tools::cancelled_tool_result(
                    name, false,
                ));
            }
            if name == "task_input" {
                let mut outcome = self.background_tasks.input(args, cancel_token).await;
                if let Some(id) = task_id.as_deref()
                    && let Some(context) = self.background_tasks.model_context(id)
                {
                    outcome
                        .tool_result_fields
                        .get_or_insert_default()
                        .insert("task".into(), context);
                }
                return EdgeToolRun::from_tool_result(control_tool_result(outcome, None));
            }
            // The same capture owner stays alive through the asynchronous read
            // and result assembly, including concurrent retention pruning.
            let _output_owner = (name == "task_output")
                .then_some(task_id.as_deref())
                .flatten()
                .and_then(|id| self.background_tasks.get(id));
            let mut fields = None;
            let output = match name {
                "task_output" => {
                    let now = std::time::Instant::now();
                    if invocation
                        .observation_deadline
                        .is_some_and(|deadline| deadline <= now)
                    {
                        let mut result = astra_tools::ToolResult::error(
                            "Task observation deadline expired before it started. The task was not stopped.".into(),
                        ).with_failure_evidence(astra_core::ToolFailureEvidence::from_error_kind(
                            astra_core::ErrorKind::ToolTimeout,
                        )).with_execution_not_started();
                        let fields = result.metadata.get_or_insert_default();
                        fields.insert("stage".into(), json!("observation"));
                        return EdgeToolRun::from_tool_result(result);
                    }
                    let timeout_ms = astra_tools::tool_engine::task_output_timeout_ms(args)
                        .min(invocation.command_timeout_cap_ms.unwrap_or(u64::MAX));
                    let requested_deadline = now + std::time::Duration::from_millis(timeout_ms);
                    let deadline = tokio::time::Instant::from_std(
                        invocation
                            .observation_deadline
                            .map_or(requested_deadline, |cutoff| cutoff.min(requested_deadline)),
                    );
                    tokio::select! {
                        biased;
                        result = self.task_output_with_fields(args, &mut fields, Some(deadline), invocation.foreground_wait_epoch) => result,
                        _ = async { match cancel_token { Some(cancel) => cancel.cancelled().await, None => std::future::pending().await } } => {
                            let mut result = astra_tools::cancelled_tool_result(name, true);
                            let fields = result.metadata.get_or_insert_default();
                            astra_tools::execution_outcome::insert_started_execution_fact(fields);
                            fields.insert("stage".into(), json!("observation"));
                            fields.insert("side_effects_maybe".into(), json!(false));
                            fields.insert("retryable".into(), json!(true));
                            if let Some(id) = task_id.as_deref() {
                                fields.insert("task_id".into(), json!(id));
                            }
                            let mut output = fields.clone();
                            output.insert("error".into(), json!("Task observation was interrupted. The task was not stopped; inspect its status before continuing."));
                            result.output = Value::Object(output).to_string();
                            return EdgeToolRun::from_tool_result(result);
                        },
                        _ = tokio::time::sleep_until(deadline) => {
                            let mut outcome = ToolExecutionOutcome::error_with_evidence(
                                "Task observation timed out. The task was not stopped; check its status or retry the observation.".into(),
                                astra_core::ToolFailureEvidence::from_error_kind(astra_core::ErrorKind::ToolTimeout),
                            );
                            let fields = outcome.tool_result_fields.get_or_insert_default();
                            astra_tools::execution_outcome::insert_started_execution_fact(fields);
                            fields.insert("stage".into(), json!("observation"));
                            fields.insert("side_effects_maybe".into(), json!(false));
                            fields.insert("retryable".into(), json!(true));
                            if let Some(id) = task_id.as_deref() {
                                fields.insert("task_id".into(), json!(id));
                            }
                            return EdgeToolRun::from_tool_result(control_tool_result(outcome, None));
                        }
                    }
                }
                "task_stop" => self.task_kill_bg(args).await,
                _ => self.task_list_bg().await,
            };
            let mut outcome = tool_execution_outcome_from_output(output);
            let mut snapshot = (name == "task_output")
                .then(|| serde_json::from_str::<Value>(&outcome.output).ok())
                .flatten()
                .and_then(|value| match value {
                    Value::Object(object) => Some(object),
                    _ => None,
                });
            if let Some(fields) = fields {
                if let Some(result) = snapshot.as_mut()
                    && let Some(wait_result) = fields.get("wait_result")
                {
                    result.insert("wait_result".into(), wait_result.clone());
                }
                outcome
                    .tool_result_fields
                    .get_or_insert_default()
                    .extend(fields);
            }
            let read_failed = snapshot.as_ref().is_some_and(|result| {
                matches!(
                    result.get("status").and_then(Value::as_str),
                    Some("output_missing" | "output_unavailable")
                )
            });
            if let Some(id) = task_id.as_deref()
                && let Some(mut context) = self.background_tasks.model_context(id)
                && (name != "task_output" || read_failed || {
                    let observed = snapshot
                        .as_ref()
                        .and_then(|result| result.get("status"))
                        .or_else(|| {
                            outcome
                                .tool_result_fields
                                .as_ref()
                                .and_then(|fields| fields.get("background_task_observation"))
                                .and_then(|observation| observation.get("status"))
                        })
                        .and_then(Value::as_str);
                    let current = context.get("status").and_then(Value::as_str);
                    observed.is_some()
                        && (observed == current
                            || (observed == Some("cancelled") && current == Some("killed")))
                })
            {
                if name == "task_output" {
                    // `killed` is the shell owner's spelling of the canonical
                    // work-unit status `cancelled`.
                    if !read_failed
                        && let Some(status) = snapshot
                            .as_ref()
                            .and_then(|value| value.get("status"))
                            .or_else(|| {
                                outcome
                                    .tool_result_fields
                                    .as_ref()
                                    .and_then(|fields| fields.get("background_task_observation"))
                                    .and_then(|observation| observation.get("status"))
                            })
                    {
                        context["status"] = status.clone();
                    }
                    let unknown = ["execution_fact", "outcome_certainty"].iter().any(|key| {
                        context
                            .get("execution")
                            .and_then(|facts| facts.get(*key))
                            .and_then(Value::as_str)
                            == Some("unknown")
                    });
                    let cleanup_unconfirmed = context
                        .get("execution")
                        .and_then(|facts| facts.get("cleanup_unconfirmed"))
                        .and_then(Value::as_bool)
                        == Some(true);
                    if let Some(result) = snapshot.as_mut() {
                        if read_failed {
                            // The read error and the owner's current state are
                            // distinct facts; neither replaces the other.
                            if self.background_tasks.get(id).is_some_and(|task| {
                                task.live_control
                                    == background_tasks::BgTaskLiveControl::StaleHandle
                                    && task.status().is_terminal()
                            }) {
                                context["restored_output_unavailable"] = json!(true);
                                result.insert("output_notice".into(), json!("The original output is unavailable; only the retained task status and reason can be shown."));
                            }
                            result.insert("task".into(), context.clone());
                        }
                        if let Some(controls) = context.get("controls") {
                            result.insert("controls".into(), controls.clone());
                        }
                        if let Some(execution) =
                            context.get("execution").filter(|value| !value.is_null())
                        {
                            result.insert("execution".into(), execution.clone());
                        }
                        if unknown {
                            result.insert("execution_notice".into(), json!("The execution outcome is unknown and may have side effects. Inspect the resulting state before deciding whether to retry."));
                        }
                        if cleanup_unconfirmed {
                            result.insert(
                                "cleanup_notice".into(),
                                json!("Process cleanup is unconfirmed."),
                            );
                        }
                    } else {
                        if unknown {
                            outcome.output.push_str("\nThe execution outcome is unknown and may have side effects. Inspect the resulting state before deciding whether to retry.");
                        }
                        if cleanup_unconfirmed {
                            outcome.output.push_str("\nProcess cleanup is unconfirmed.");
                        }
                    }
                }
                outcome
                    .tool_result_fields
                    .get_or_insert_default()
                    .insert("task".into(), context);
            }
            return EdgeToolRun::from_tool_result(control_tool_result(outcome, snapshot));
        }
        if let Some(error) = self.worktree_recovery_error(name, args) {
            return EdgeToolRun::from_tool_result(
                astra_tools::ToolResult::error(error).with_execution_not_started(),
            );
        }
        // Edge-owned typed writers share the same per-workspace lease as the
        // Bash pre/post observer. Bash acquires it inside its shell boundary;
        // excluding Bash here avoids a nested-lock deadlock.
        let nested_run_script_callback = astra_tools::rpc_bridge::is_run_script_rpc_dispatch();
        if name == "run_script" && nested_run_script_callback {
            return EdgeToolRun::error(
                "run_script cannot recursively start another opaque script writer".to_string(),
            );
        }
        if name == "worktree" && nested_run_script_callback {
            return EdgeToolRun::from_tool_result(
                astra_tools::ToolResult::error(
                    "A running script cannot change the session workspace".to_string(),
                )
                .with_execution_not_started(),
            );
        }
        // A session transition must not race another operation resolving the
        // effective root. Nested script callbacks inherit their parent's guard.
        let _transition = if name == "worktree" && workspace_transition.is_none() {
            if cancel_token.is_some_and(tokio_util::sync::CancellationToken::is_cancelled) {
                return EdgeToolRun::from_tool_result(astra_tools::cancelled_tool_result(
                    name, false,
                ));
            }
            match self.worktree_transition.try_write() {
                Ok(guard) => Some(guard),
                Err(_) => {
                    let mut rejected = EdgeToolRun::classified_error(
                        "The workspace is still in use. Finish or stop its running work before switching worktrees; no switch was made.".to_string(),
                        astra_core::ErrorKind::ToolUnavailable,
                    );
                    astra_tools::execution_outcome::insert_not_executed_fact(
                        rejected
                            .tool_result_fields
                            .get_or_insert_with(serde_json::Map::new),
                    );
                    return rejected;
                }
            }
        } else {
            None
        };
        // A chain owns the workspace guard across its steps itself so it can
        // release it before an exclusive rollback.
        let chain_owns_workspace = name == "agent"
            && matches!(
                astra_tools::agent_tool_contract::agent_action_from_args(args),
                Ok(astra_tools::agent_tool_contract::AgentAction::RunChain)
            );
        let _workspace = if name != "worktree"
            && !chain_owns_workspace
            && (name != "bash" || native_protocol.is_some())
            && !nested_run_script_callback
        {
            Some(if let Some(cancel) = cancel_token {
                tokio::select! {
                    guard = self.worktree_transition.read() => guard,
                    _ = cancel.cancelled() => return EdgeToolRun::from_tool_result(astra_tools::cancelled_tool_result(name, false)),
                }
            } else {
                self.worktree_transition.read().await
            })
        } else {
            None
        };
        if cancel_token.is_some_and(tokio_util::sync::CancellationToken::is_cancelled) {
            return EdgeToolRun::from_tool_result(astra_tools::cancelled_tool_result(name, false));
        }
        if name == "worktree"
            && args.get("action").and_then(Value::as_str) == Some("exit")
            && args
                .get("exit_action")
                .and_then(Value::as_str)
                .unwrap_or("keep")
                == "keep"
            && self.workspace_selection_is_unknown()
        {
            if !self.confirm_current_workspace_in_tui(cancel_token).await {
                return EdgeToolRun::from_tool_result(astra_tools::ToolResult::error(
                    "The workspace is unknown. Resume this session interactively and confirm the directory before running local tools.".into(),
                ).with_execution_not_started());
            }
            return match self.accept_current_workspace() {
                Ok(message) => {
                    EdgeToolRun::from_tool_result(astra_tools::ToolResult::text(message))
                }
                Err(error) => EdgeToolRun::from_tool_result(
                    astra_tools::ToolResult::error(error).with_execution_not_started(),
                ),
            };
        }
        let convergence_authority = invocation
            .run_id
            .filter(|identity| !identity.trim().is_empty())
            .zip(
                invocation
                    .turn_chain_id
                    .filter(|identity| !identity.trim().is_empty()),
            )
            .map(|(run_id, turn_chain_id)| {
                format!("{run_id}:{turn_chain_id}:{}", self.convergence_authority)
            });
        // The worktree lifecycle mutates the original repository and may
        // remove the selected checkout; its coordination root must survive
        // the operation itself.
        let execution_root = if name == "worktree" {
            self.session_project_root()
        } else {
            self.effective_project_root()
        };
        let targeted_observer = convergence_authority.as_deref().is_some_and(|authority| {
            self.convergence_tracker
                .requires_snapshot_lease(authority, name, args, &execution_root)
        });
        let mcp_prepared = if astra_runtime_env::is_mcp_namespaced_tool_name(name) {
            match self.prepare_mcp_tool_call(name).await {
                Ok(prepared) => Some(prepared),
                Err(outcome) => {
                    return EdgeToolRun::error(outcome.output)
                        .with_tool_result_fields(outcome.tool_result_fields);
                }
            }
        } else {
            None
        };
        let mcp_workspace_effect = mcp_prepared
            .as_ref()
            .map(|(_, prepared)| prepared.policy().effect);
        // Freeze the native write ceiling before choosing workspace ownership.
        // Read-only native work reads the live root; it is not a snapshot.
        let native_read_only = native_protocol.is_some()
            && (execution_ceiling.is_none_or(|ceiling| !ceiling.workspace_write_allowed)
                || self.read_only_execution
                || self.plan_mode_authoring_active().await);
        if matches!(
            mcp_workspace_effect,
            Some(astra_turn_types::ResolvedToolEffect::Unknown)
        ) {
            return EdgeToolRun::from_tool_result(
                astra_tools::mcp_workspace_effect_undeclared_tool_result(name),
            );
        }
        // Exiting while keeping a checkout only changes session state, which
        // is already protected by the transition guard; do not wait for Git.
        let keeping_worktree = name == "worktree"
            && args.get("action").and_then(Value::as_str) == Some("exit")
            && (cfg!(target_os = "macos")
                || args.get("exit_action").and_then(Value::as_str) != Some("remove"));
        let _workspace_mutation_lease = if name != "bash"
            && name != "run_script"
            && !keeping_worktree
            // MCP effects are resolved once from the discovered provider
            // declaration; typed tools use the shared built-in predicate.
            && ((native_protocol.is_some() && !native_read_only)
                || mcp_workspace_effect == Some(astra_turn_types::ResolvedToolEffect::Mutating)
                || astra_tools::executor::requires_workspace_serialization(name, args)
                || targeted_observer)
            && !nested_run_script_callback
        {
            // Worktree operations acquire checkout leases below. File
            // rollback acquires its target scopes separately after admission.
            let mut additional_roots = if matches!(name, "worktree" | "rollback_file_edits") {
                Vec::new()
            } else {
                self.additional_workspace_paths()
            };
            // A single-file operation only needs the extra roots containing
            // its actual target. Opaque or multi-file operations retain the
            // conservative all-root admission.
            if matches!(
                name,
                "write_file" | "str_replace" | "multi_edit" | "delete_file"
            ) && let Some(target) = args
                .get("path")
                .and_then(Value::as_str)
                .and_then(|path| self.resolve_checked(path).ok())
                .and_then(|path| self.bind_file_mutation_target(&path).ok())
            {
                additional_roots.retain(|root| {
                    target.starts_with(root.canonicalize().unwrap_or_else(|_| root.clone()))
                });
            }
            match self
                .acquire_local_workspace_lease(
                    &execution_root,
                    &additional_roots,
                    cancel_token,
                    invocation
                        .admission_deadline
                        .map(|deadline| {
                            deadline.saturating_duration_since(std::time::Instant::now())
                        })
                        .unwrap_or(std::time::Duration::from_secs(120))
                        .min(std::time::Duration::from_secs(120)),
                    invocation.admission_deadline,
                )
                .await
            {
                Ok(guard) => Some(guard),
                Err(failure) => {
                    if cancel_token.is_some_and(tokio_util::sync::CancellationToken::is_cancelled) {
                        if let Some(authority) = convergence_authority.as_deref() {
                            self.convergence_tracker.clear_authority(authority);
                        }
                        return cancelled_edge_tool_run(name, false);
                    }
                    return EdgeToolRun::from_tool_result(local_workspace_lease_failure(
                        name,
                        failure,
                        &self.unsettled_workspace_root(&execution_root, &additional_roots),
                    ));
                }
            }
        } else {
            None
        };
        // Removing a linked checkout affects both the parent repository and
        // the checkout itself. An independent executor can own the latter,
        // so hold its existing cross-process lease until removal completes.
        let _checkout_lease = if name == "worktree"
            && !keeping_worktree
            && args.get("action").and_then(Value::as_str) == Some("exit")
            && args.get("exit_action").and_then(Value::as_str) == Some("remove")
            && let Some(session) = self.get_worktree_session()
        {
            let checkout_lease = if let Some(parent) = _workspace_mutation_lease.as_ref() {
                astra_tools::workspace_observation::acquire_workspace_mutation_lease_with_parent(
                    &session.worktree_path,
                    parent,
                    cancel_token,
                    invocation
                        .admission_deadline
                        .map(|deadline| {
                            deadline.saturating_duration_since(std::time::Instant::now())
                        })
                        .unwrap_or(std::time::Duration::from_secs(120))
                        .min(std::time::Duration::from_secs(120)),
                )
                .await
            } else {
                Err(astra_tools::workspace_observation::WorkspaceLeaseFailure::BindingUnavailable)
            };
            match checkout_lease {
                Ok(guard) => Some(guard),
                Err(failure) => {
                    if cancel_token.is_some_and(tokio_util::sync::CancellationToken::is_cancelled) {
                        return cancelled_edge_tool_run(name, false);
                    }
                    return EdgeToolRun::from_tool_result(local_workspace_lease_failure(
                        name,
                        failure,
                        &session.worktree_path,
                    ));
                }
            }
        } else {
            None
        };
        if let Some(validate) = validate_dispatch
            && let Err(result) = validate()
        {
            return EdgeToolRun::from_tool_result(result);
        }
        if cancel_token.is_some_and(tokio_util::sync::CancellationToken::is_cancelled) {
            if let Some(authority) = convergence_authority.as_deref() {
                self.convergence_tracker.clear_authority(authority);
            }
            return cancelled_edge_tool_run(name, false);
        }
        let _recursive_writer_epoch = if name == "run_script" {
            let additional_roots = self.additional_workspace_paths();
            match self.acquire_local_workspace_lease(
                &execution_root,
                &additional_roots,
                cancel_token,
                std::time::Duration::from_secs(120),
                invocation.admission_deadline,
            ).await {
                Ok(lease) => match astra_tools::workspace_observation::begin_workspace_writer_after_lease(
                    &execution_root,
                    lease,
                ) {
                    Some(guard) => Some(guard),
                    None => return EdgeToolRun::from_tool_result(local_workspace_lease_failure(
                        name,
                        astra_tools::workspace_observation::WorkspaceLeaseFailure::BindingUnavailable,
                        &execution_root,
                    )),
                },
                Err(failure) => {
                    return EdgeToolRun::from_tool_result(local_workspace_lease_failure(
                        name,
                        failure,
                        &self.unsettled_workspace_root(&execution_root, &additional_roots),
                    ));
                }
            }
        } else {
            None
        };
        // Admission can wait for a prior command or a user's confirmation.
        // Recheck the selected checkout after that wait, before dispatch.
        if (_workspace_mutation_lease.is_some() || _recursive_writer_epoch.is_some())
            && let Some(error) = self.worktree_recovery_error(name, args)
        {
            return EdgeToolRun::from_tool_result(
                astra_tools::ToolResult::error(error).with_execution_not_started(),
            );
        }
        let mut facts = ToolExecutionFacts::default();
        let mut output = self
            .execute_raw(
                name,
                args,
                invocation,
                cancel_token,
                &mut facts,
                mcp_prepared,
                &execution_root,
                native_gate,
                execution_ceiling,
                native_protocol,
                native_read_only,
                runtime_approval,
                input_rx,
            )
            .await;
        let ToolExecutionFacts {
            fields: mut tool_result_fields,
            is_error: source_is_error,
            sandbox_approval_scope,
        } = facts;
        let coordination_integrity_valid = _workspace_mutation_lease.as_ref().is_none_or(
            astra_tools::workspace_observation::WorkspaceObservationLease::coordination_integrity_valid,
        ) && _recursive_writer_epoch
            .as_ref()
            .is_none_or(astra_tools::workspace_observation::WorkspaceWriterGuard::coordination_integrity_valid);
        let receipt_authority_valid = coordination_integrity_valid
            && _workspace_mutation_lease.as_ref().is_none_or(
                astra_tools::workspace_observation::WorkspaceObservationLease::receipt_authority_valid,
            )
            && _recursive_writer_epoch.as_ref().is_none_or(
                astra_tools::workspace_observation::WorkspaceWriterGuard::receipt_authority_valid,
            );
        if nested_run_script_callback && let Some(fields) = tool_result_fields.as_mut() {
            fields.remove("workspace_mutation_applied");
            astra_tools::workspace_observation::discard_workspace_desired_state_convergence_marker(
                fields,
            );
            fields.remove(astra_tools::workspace_observation::OBSERVED_FIELD);
            fields.remove(astra_tools::workspace_observation::SCOPE_FIELD);
            fields.remove(astra_tools::workspace_observation::RECEIPT_FIELD);
        }
        if !coordination_integrity_valid {
            if let Some(lease) = &_workspace_mutation_lease {
                lease.mark_unsettled();
            } else if let Some(writer) = &_recursive_writer_epoch {
                writer.mark_unsettled();
            } else {
                astra_tools::workspace_observation::mark_workspace_observation_unsettled(
                    &execution_root,
                );
            }
            if let Some(fields) = tool_result_fields.as_mut() {
                fields.remove("workspace_mutation_applied");
                astra_tools::workspace_observation::discard_workspace_desired_state_convergence_marker(fields);
                fields.remove(astra_tools::workspace_observation::OBSERVED_FIELD);
                fields.remove(astra_tools::workspace_observation::SCOPE_FIELD);
                fields.remove(astra_tools::workspace_observation::RECEIPT_FIELD);
            }
            output.push_str(
                "\n\nError: workspace binding or coordination generation changed during execution; the mutation may have applied, but no durable mutation receipt was issued. Re-bind and inspect the workspace before continuing.",
            );
            let fields = tool_result_fields.get_or_insert_with(Default::default);
            astra_tools::execution_outcome::insert_unknown_execution_fact(fields);
        }
        let direct_writer_applied = coordination_integrity_valid
            && !nested_run_script_callback
            && tool_result_fields
                .as_ref()
                .and_then(|fields| fields.get("workspace_mutation_applied"))
                .and_then(Value::as_bool)
                == Some(true);
        // Redact before constructing EdgeToolRun.  This is deliberately
        // before status classification, event emission, callback posting, and
        // cache insertion: tool_call_end and the Edge→server transport must
        // never become an earlier/raw persistence lane than headless record.
        let mut output = if matches!(name, "agent" | "agent_fanout") {
            match serde_json::from_str::<Value>(&output) {
                Ok(mut value) => {
                    astra_text_utils::credential_redaction::redact_credentials_in_json(&mut value);
                    value.to_string()
                }
                Err(_) => {
                    astra_text_utils::credential_redaction::redact_credentials_for_display(&output)
                        .0
                }
            }
        } else {
            astra_text_utils::credential_redaction::redact_credentials_for_display(&output).0
        };
        if let Some(fields) = tool_result_fields.as_mut() {
            for (key, value) in fields {
                astra_text_utils::credential_redaction::redact_credentials_in_json_field(
                    value, key,
                );
            }
        }
        let embedded_work_observation = embedded_work_unit_observation(&output);
        // Only control-handler output is a producer-owned execution fact;
        // file contents and process stdout cannot certify non-execution.
        if matches!(name, "agent" | "agent_fanout")
            && let Ok(parsed) = serde_json::from_str::<Value>(&output)
        {
            astra_tools::execution_outcome::insert_producer_execution_fact(
                Some(&parsed),
                tool_result_fields.get_or_insert_with(Default::default),
            );
        }
        // Source status wins over result prose. Unmigrated String handlers
        // retain their status adapter, but cannot invent an error category.
        let mut is_error = source_is_error.unwrap_or_else(|| cli_tool_output_is_error(&output))
            || !coordination_integrity_valid;
        // Only the writer can report that it applied a change. A whole-tree
        // snapshot cannot attribute concurrent edits to this invocation.
        let writer_applied = receipt_authority_valid && direct_writer_applied;
        // Execution failure does not erase the producer's execution facts.
        // In particular, timeout and partial mutation remain independently
        // observable. Do not reconstruct a second metadata schema here.
        if let Some(observation) = embedded_work_observation {
            observation.insert_into(tool_result_fields.get_or_insert_with(Default::default));
        }
        if writer_applied {
            tool_result_fields
                .get_or_insert_with(Default::default)
                .insert("workspace_mutation_applied".to_string(), Value::Bool(true));
        }
        let desired_state = match astra_tools::workspace_observation::consume_workspace_desired_state_convergence_marker(
            &mut tool_result_fields,
            args,
            &execution_root,
        ) {
            Ok(desired_state) => desired_state,
            Err(error) => {
                is_error = true;
                output.push_str(&format!("\n\nError: {error}; no convergence authority was issued."));
                None
            }
        };
        if !receipt_authority_valid
            && astra_tools::workspace_observation::typed_workspace_tool_applied_bound(
                name,
                args,
                &execution_root,
                is_error,
                direct_writer_applied,
            )
        {
            tool_result_fields
                .get_or_insert_with(Default::default)
                .insert(
                    astra_tools::workspace_observation::WRITER_APPLIED_BOUND_FIELD.to_string(),
                    Value::Bool(true),
                );
        }
        // Structured workspace writers have already been checked by this
        // Edge executor against its bound workspace. Preserve that typed
        // owner fact across the Edge→server ledger; the server may not stat
        // the Edge path on its own filesystem. The runtime still requires a
        // fresh post-mutation observation before accepting terminal text.
        if let Some(receipt) =
            astra_tools::workspace_observation::typed_workspace_tool_receipt_for_applied(
                name,
                args,
                &execution_root,
                is_error,
                writer_applied,
            )
        {
            tool_result_fields
                .get_or_insert_with(Default::default)
                .extend(receipt);
        }
        match astra_tools::workspace_observation::project_typed_workspace_convergence(
            &self.convergence_tracker,
            convergence_authority.as_deref(),
            name,
            args,
            &execution_root,
            is_error,
            desired_state.as_ref(),
            receipt_authority_valid && !nested_run_script_callback,
            targeted_observer,
            receipt_authority_valid && _workspace_mutation_lease.is_some(),
        ) {
            Ok(projection) => {
                if let Some(receipt) = projection.convergence_receipt {
                    tool_result_fields
                        .get_or_insert_with(Default::default)
                        .extend(receipt);
                }
                if let Some(receipt) = projection.observation_receipt {
                    tool_result_fields
                        .get_or_insert_with(Default::default)
                        .extend(receipt);
                }
            }
            Err(error) => {
                is_error = true;
                output.push_str(&format!(
                    "\n\nError: {error}; no completion receipt was issued. Retry inside the active turn after cancelling or finishing abandoned work."
                ));
            }
        }
        if is_error {
            EdgeToolRun::error(output)
        } else {
            EdgeToolRun::ok(output)
        }
        .with_tool_result_fields(tool_result_fields)
        .with_sandbox_approval_scope(sandbox_approval_scope)
    }

    // This execution boundary receives prepared capability and authority facts explicitly.
    #[allow(clippy::too_many_arguments)]
    async fn execute_raw(
        &self,
        name: &str,
        args: &Value,
        invocation: astra_tools::tool_engine::ToolInvocationMetadata<'_>,
        cancel_token: Option<&tokio_util::sync::CancellationToken>,
        facts: &mut ToolExecutionFacts,
        mcp_prepared: Option<(
            std::sync::Arc<tokio::sync::RwLock<crate::mcp_client::McpClientManager>>,
            astra_mcp::PreparedMcpToolCall,
        )>,
        execution_root: &Path,
        native_gate: Option<&dyn astra_tools::ProviderInteractionGate>,
        execution_ceiling: Option<&astra_server_types::edge_ws_protocol::EdgeExecutionCeiling>,
        native_protocol: Option<astra_turn_core::provider_resolution::NativeCollaboratorProtocol>,
        native_read_only: bool,
        runtime_approval: Option<&ApprovedNativeRuntime>,
        input_rx: Option<tokio::sync::mpsc::Receiver<astra_edge::EdgeInvocationInput>>,
    ) -> String {
        let ToolExecutionFacts {
            fields: tool_result_fields,
            is_error: source_is_error,
            sandbox_approval_scope,
        } = facts;
        let output = if let Some(protocol) = native_protocol {
            let result = match protocol {
                astra_turn_core::provider_resolution::NativeCollaboratorProtocol::CodexAppServer => {
                    self.execute_native_codex(
                        args,
                        invocation,
                        cancel_token,
                        execution_root,
                        native_gate,
                        execution_ceiling,
                        native_read_only,
                        runtime_approval,
                        input_rx,
                    )
                    .await
                }
            };
            *source_is_error = Some(result.is_error);
            *tool_result_fields = result.metadata;
            result.output
        } else if let Some(tool) = fs_tools::NativePathTool::from_name(name) {
            use fs_tools::NativePathTool::*;

            match tool {
                ReadFile => facts.absorb_tool_result(self.read_file_with_metadata(args)),
                WriteFile => {
                    // delete=true routes to delete_file handler
                    let (output, applied, already_desired) =
                        if args.get("delete").and_then(Value::as_bool).unwrap_or(false) {
                            let (output, applied) = self.delete_file_with_applied(args);
                            (output, applied, false)
                        } else {
                            self.write_file_with_applied(args)
                        };
                    let mut output = output;
                    if applied {
                        tool_result_fields
                            .get_or_insert_with(Default::default)
                            .insert("workspace_mutation_applied".to_string(), Value::Bool(true));
                    }
                    if already_desired {
                        let content = args
                            .get("content")
                            .and_then(Value::as_str)
                            .unwrap_or_default();
                        let requested_state =
                            astra_tools::workspace_observation::workspace_file_state_identity(
                                content.as_bytes(),
                            );
                        if let Some(desired_state) =
                            astra_tools::fs_ops::write_file_desired_state_identity(
                                execution_root,
                                args,
                            )
                        {
                            tool_result_fields
                                .get_or_insert_with(Default::default)
                                .insert(
                                    astra_tools::workspace_observation::DESIRED_STATE_CONVERGED_FIELD
                                        .to_string(),
                                    astra_tools::workspace_observation::workspace_desired_state_convergence_marker(
                                        &requested_state,
                                        &desired_state,
                                    ),
                                );
                        } else {
                            // A successful no-op writer must always have a
                            // typed desired state. Do not mint a weaker
                            // marker from display/request text when the
                            // canonical state function cannot bind the call.
                            *source_is_error = Some(true);
                            output.push_str(
                                "\n\nError: write_file no-op did not produce a typed desired state; no convergence authority was issued.",
                            );
                        }
                    }
                    output
                }
                StrReplace => {
                    let args =
                        match astra_tools::fs_ops::normalize_str_replace_invocation_args(args) {
                            Ok(args) => args,
                            Err(result) => {
                                *source_is_error = Some(result.is_error);
                                *tool_result_fields = result.metadata;
                                return result.output;
                            }
                        };
                    // edits array routes through the str_replace batch
                    // wrapper so both same-file and per-edit path batches
                    // share one contract.
                    if args.get("edits").and_then(Value::as_array).is_some() {
                        facts.absorb_tool_result(self.str_replace_batch_result(&args))
                    } else {
                        let (result, applied) = self.str_replace_with_applied(&args);
                        *source_is_error = Some(result.is_error);
                        *tool_result_fields = result.metadata;
                        if applied {
                            tool_result_fields
                                .get_or_insert_with(Default::default)
                                .insert(
                                    "workspace_mutation_applied".to_string(),
                                    Value::Bool(true),
                                );
                        }
                        result.output
                    }
                }
                ListDir => facts.absorb_tool_result(self.list_dir(args)),
                Grep => facts.absorb_tool_result(self.grep(args, cancel_token).await),
                FindDefinition => self.find_definition(args),
                FindReferences => self.find_references(args),
                CallGraph => self.call_graph(args),
                RenameSymbol => self.rename_symbol(args),
                DeadCode => self.dead_code(args),
                Symbols => self.symbols(args),
                DisplaySixel => {
                    let mut resolved = args.clone();
                    if let Some(path) = args.get("path").and_then(Value::as_str) {
                        match self.resolve_checked_result(path) {
                            Ok(path) => {
                                resolved["path"] =
                                    Value::String(path.to_string_lossy().into_owned())
                            }
                            Err(error) => {
                                let result = error.into_tool_result().with_execution_not_started();
                                *source_is_error = Some(result.is_error);
                                *tool_result_fields = result.metadata;
                                return result.output;
                            }
                        }
                    }
                    let result =
                        astra_tools::ToolExecutor::execute(&self.default_executor, name, &resolved)
                            .await;
                    *source_is_error = Some(result.is_error);
                    result.output
                }
            }
        } else {
            match name {
                "bash" => {
                    let outcome = self
                        .bash_outcome_with_cancel_async(args, invocation, cancel_token)
                        .await;
                    *tool_result_fields = outcome.tool_result_fields.clone();
                    *source_is_error = Some(outcome.is_error);
                    *sandbox_approval_scope = outcome.sandbox_approval_scope;
                    outcome.output
                }
                #[cfg(windows)]
                "powershell" => {
                    let outcome = self.powershell_with_cancel(args, cancel_token, invocation);
                    *source_is_error = Some(outcome.is_error);
                    *tool_result_fields = outcome.tool_result_fields;
                    outcome.output
                }
                // Activation primitive for the deferred tool layer.
                // Uses the local CLI catalog plus plugin-installed schemas,
                // so `select:NAME` matches the tools this surface actually
                // exposes while still resolving MCP/skill-backed tools.
                "tool_search" => {
                    let result = self.tool_search(args);
                    *source_is_error = Some(result.is_error);
                    *tool_result_fields = result.metadata;
                    result.output
                }
                "rollback_database_snapshots"
                | "rollback_file_edits"
                | "rollback_session_state" => {
                    let result = match name {
                        "rollback_database_snapshots" => self.rollback_database_snapshots(args),
                        "rollback_file_edits" => self.rollback_file_edits(args).await,
                        _ => self.rollback_session_state(args).await,
                    };
                    if let Some(success) = serde_json::from_str::<Value>(&result)
                        .ok()
                        .and_then(|value| value.get("success").and_then(Value::as_bool))
                    {
                        *source_is_error = Some(!success);
                    }
                    result
                }
                // Glob is owned by the shared executor so CLI-local,
                // CLI+Server edge callbacks, and pure Server runs have one
                // traversal, ignore, pagination, and failure contract.
                "glob" => {
                    let mut context = self.default_executor.context().clone();
                    context.project_root = execution_root.to_path_buf();
                    context.workspace_root = execution_root.to_path_buf();
                    context.sandbox.project_root = execution_root.to_path_buf();
                    context.cancel_token =
                        cancel_token.map(|token| std::sync::Arc::new(token.clone()));
                    let result = astra_tools::shell_ops::glob(&context, args).await;
                    *source_is_error = Some(result.is_error);
                    *tool_result_fields = result.metadata.clone();
                    result.output
                }
                "worktree" => {
                    let outcome = self.worktree_with_metadata(args);
                    *source_is_error = Some(outcome.is_error);
                    *tool_result_fields = outcome.tool_result_fields;
                    outcome.output
                }

                "extract_members" => self.extract_members(args),
                "type_hierarchy" => self.type_hierarchy(args),
                "hover_info" => self.hover_info(args),
                "symbol_search" => self.symbol_search(args),
                "mo_query" => {
                    let outcome = self.mo_query_with_metadata(args, cancel_token).await;
                    *source_is_error = Some(outcome.is_error);
                    *tool_result_fields = outcome.tool_result_fields;
                    outcome.output
                }

                "web_fetch" => {
                    let cache_scope = self
                        .active_session_id
                        .lock()
                        .ok()
                        .and_then(|guard| guard.clone())
                        .unwrap_or_else(|| self.project_root.to_string_lossy().to_string());
                    let result = astra_tools::web_fetch::fetch_with_cache_scope(
                        args,
                        &cache_scope,
                        self.default_executor.fetch_network(),
                    )
                    .await;
                    *source_is_error = Some(result.is_error);
                    *tool_result_fields = result.metadata;
                    result.output
                }
                "run_script" => {
                    #[cfg(unix)]
                    {
                        let config = astra_tools::run_script::RunScriptConfig {
                            session_cwd: Some(self.effective_project_root()),
                            ..Default::default()
                        };
                        let result = astra_tools::run_script::handle_run_script(
                            args,
                            self,
                            config,
                            cancel_token,
                        )
                        .await;
                        *source_is_error = Some(result.is_error);
                        *tool_result_fields = result.metadata;
                        result.output
                    }
                    #[cfg(not(unix))]
                    {
                        "Error: run_script is not available on this platform (requires Unix domain sockets)"
                            .to_string()
                    }
                }
                "memory" => {
                    let action =
                        match astra_tools::memory_tool_contract::memory_action_from_args(args) {
                            Ok(action) => action,
                            Err(error) => return format!("Error: {error}"),
                        };
                    if action == astra_tools::memory_tool_contract::MemoryAction::SessionAudit {
                        let Some(session_id) = self.active_session_id().filter(|id| !id.is_empty())
                        else {
                            return "Error: memory session_audit requires an active session_id"
                                .to_string();
                        };
                        let mut inventory = match astra_services::session_memory_inventory::load_local_session_memory_inventory(
                            &session_id,
                        ) {
                            Ok(inventory) => inventory,
                            Err(error) => {
                                return format!(
                                    "Error: session memory extraction audit failed: {error}"
                                );
                            }
                        };
                        if let Some(base) = self.cloud_base.as_deref() {
                            let Some(token) = self.cloud_token() else {
                                return "Error: session memory status requires an authenticated server connection".to_string();
                            };
                            let result = async {
                                let api = astra_thin_client::ThinClient::new(base, None)
                                    .map_err(|error| error.to_string())?;
                                api.get_bearer_path_query_json::<Value>(
                                    &token,
                                    &astra_thin_client::paths::session_memory_status(&session_id),
                                    &[],
                                )
                                .await
                                .map_err(|error| error.to_string())
                            };
                            let status = match tokio::time::timeout(
                                std::time::Duration::from_secs(5),
                                result,
                            )
                            .await
                            {
                                Ok(Ok(status)) => status,
                                Ok(Err(error)) => {
                                    return format!(
                                        "Error: session memory status unavailable: {}",
                                        Self::safe_session_memory_detail(&error, 512)
                                    );
                                }
                                Err(_) => {
                                    return "Error: session memory status timed out".to_string();
                                }
                            };
                            if status.get("session_id").and_then(Value::as_str)
                                != Some(session_id.as_str())
                                || !status.get("requested").is_some_and(Value::is_boolean)
                            {
                                return "Error: session memory status response has an invalid session or shape".to_string();
                            }
                            inventory.lifecycle = Some(status);
                        }
                        return serde_json::to_string(&inventory).unwrap_or_else(|error| {
                            format!("Error: serialize session memory extraction audit: {error}")
                        });
                    }
                    let clean_args = self.memory_args_with_context(args);
                    self.memoria_call(action.as_str(), &clean_args).await
                }
                "enter_plan_mode" => self.enter_plan_mode_remote(args).await,
                "exit_plan_mode" => self.exit_plan_mode_remote(args).await,
                "adjust_config" => self.adjust_config(args, tool_result_fields),
                "compress_context" => self.compress_context(args),
                "get_agent_info" => self.get_agent_info(args).await,
                "reflect" => {
                    let topic = args
                        .get("topic")
                        .and_then(|v| v.as_str())
                        .map(str::trim)
                        .filter(|value| !value.is_empty());
                    let facet = args
                        .get("facet")
                        .and_then(|v| v.as_str())
                        .map(str::trim)
                        .filter(|value| !value.is_empty());
                    let depth = args
                        .get("depth")
                        .and_then(|v| v.as_str())
                        .map(str::trim)
                        .filter(|value| !value.is_empty());
                    let horizon = args
                        .get("horizon")
                        .and_then(|v| v.as_str())
                        .map(str::trim)
                        .filter(|value| !value.is_empty());
                    let source_policy = args
                        .get("source_policy")
                        .and_then(|v| v.as_str())
                        .map(str::trim)
                        .filter(|value| !value.is_empty());
                    let include_context = args
                        .get("include_context")
                        .and_then(|v| v.as_bool())
                        .unwrap_or(false);
                    let question = args.get("question").and_then(|v| v.as_str()).unwrap_or("");
                    let last_n = args
                        .get("last_n")
                        .and_then(|v| v.as_i64())
                        .unwrap_or(20)
                        .clamp(1, 100) as i32;
                    let request =
                        astra_services::reflect::ReflectRequest::from_observation_params_with_source(
                            topic,
                            facet,
                            depth,
                            horizon,
                            source_policy,
                            include_context,
                            last_n,
                            question,
                        );
                    if let Some(session_id) = self.active_session_id().filter(|id| !id.is_empty()) {
                        let limit = usize::try_from(request.last_n).unwrap_or(20);
                        match crate::cli::self_command::render_reflect_surface_for_session_with_profile(
                            &session_id,
                            limit,
                            request.clone(),
                            None,
                        )
                        .await
                        {
                            Ok(surface) => surface,
                            Err(error) => serde_json::json!({
                                "status": "reflect_unavailable",
                                "topic": request.topic,
                                "facet": request.facet,
                                "depth": request.depth,
                                "horizon": request.horizon,
                                "source_policy": request.source_policy,
                                "include_context": request.include_context,
                                "question": request.question,
                                "last_n": request.last_n,
                                "error": error,
                            })
                            .to_string(),
                        }
                    } else {
                        serde_json::json!({
                        "status": "reflect_requires_session",
                        "topic": request.topic,
                        "facet": request.facet,
                        "depth": request.depth,
                        "horizon": request.horizon,
                        "source_policy": request.source_policy,
                        "include_context": request.include_context,
                        "question": request.question,
                        "last_n": request.last_n,
                        "note": "Reflect data comes from the server API. Use /reflect command for direct access."
                    }).to_string()
                    }
                }
                // ── Consolidated agent tool ──────────────────────────────────
                "agent" => {
                    let action = match astra_tools::agent_tool_contract::agent_action_from_args(
                        args,
                    ) {
                        Ok(action) => action,
                        Err(error) => {
                            return astra_turn_core::orchestration::agent_result_wire::render_agent_tool_admission_error_with_kind(
                                    &error,
                                    Some(astra_core::ErrorKind::ToolInvalidArgs),
                                );
                        }
                    };
                    match action {
                        astra_tools::agent_tool_contract::AgentAction::RunChain => {
                            if args.get("rollback_on_failure").is_some() {
                                *source_is_error = Some(true);
                                astra_tools::execution_outcome::insert_not_executed_fact(
                                    tool_result_fields.get_or_insert_with(Default::default),
                                );
                                return "Error: run_chain does not support automatic rollback; completed steps remain in the workspace if a later step fails.".to_string();
                            }
                            match serde_json::from_value::<
                                astra_turn_core::tool_registry_chain::ToolChain,
                            >(args.clone())
                            {
                                Ok(chain) => {
                                    let known: Vec<&str> =
                                        astra_turn_core::tool_registry_meta::TOOL_CATALOG
                                            .iter()
                                            .map(|t| t.name)
                                            .collect();
                                    if let Err(errors) = chain.validate(&known) {
                                        return format!(
                                            "Error: Invalid chain: {}",
                                            errors.join("; ")
                                        );
                                    }
                                    let input = args
                                        .get("input")
                                        .cloned()
                                        .unwrap_or_else(|| serde_json::json!({}));
                                    let outcome = self
                                        .execute_chain_outcome(&chain, input, cancel_token)
                                        .await;
                                    *source_is_error = Some(outcome.is_error);
                                    if let Some(fields) = outcome.tool_result_fields {
                                        tool_result_fields
                                            .get_or_insert_with(Default::default)
                                            .extend(fields);
                                    }
                                    outcome.output
                                }
                                Err(e) => format!("Error: Invalid chain format: {e}"),
                            }
                        }
                        astra_tools::agent_tool_contract::AgentAction::Spawn => {
                            if self.delegation_requires_admission {
                                *source_is_error = Some(true);
                                return astra_turn_core::orchestration::agent_result_wire::render_agent_tool_admission_error("inherited model requirements cannot be bound to a CLI child delegation");
                            }
                            let context = self.spawn_context_for_admission();
                            agent_spawning::handle_agent_spawn_action(args, context.as_ref()).await
                        }
                        astra_tools::agent_tool_contract::AgentAction::Wait => {
                            let mut correlated = args.clone();
                            if let Some(fields) = correlated.as_object_mut() {
                                fields.remove("_tool_call_id");
                                if let Some(id) = invocation.tool_call_id {
                                    fields.insert("_tool_call_id".into(), Value::String(id.into()));
                                }
                            }
                            astra_runtime::orchestration::handle_agent_tool(
                                &correlated,
                                self.spawn_context.as_ref(),
                            )
                            .await
                        }
                        astra_tools::agent_tool_contract::AgentAction::GetResult => {
                            agent_spawning::handle_agent_get_result_action(
                                args,
                                self.spawn_context.as_ref(),
                            )
                            .await
                        }
                        astra_tools::agent_tool_contract::AgentAction::List => {
                            agent_spawning::handle_agent_list_action(
                                args,
                                self.spawn_context.as_ref(),
                            )
                            .await
                        }
                        astra_tools::agent_tool_contract::AgentAction::SendMessage => {
                            astra_runtime::orchestration::handle_agent_tool(
                                args,
                                self.spawn_context.as_ref(),
                            )
                            .await
                        }
                    }
                }
                "agent_fanout" => {
                    if self.delegation_requires_admission
                        && args.get("action").and_then(Value::as_str) == Some("start")
                    {
                        *source_is_error = Some(true);
                        return astra_turn_core::orchestration::agent_result_wire::render_agent_tool_admission_error("inherited model requirements cannot be bound to a CLI child delegation");
                    }
                    if self.spawn_context.is_none()
                        && args.get("action").and_then(Value::as_str) == Some("get_results")
                        && let Some(group_id) = args.get("group_id").and_then(Value::as_str)
                        && let Some(projection) =
                            self.journal_fanout_task_output_snapshot(group_id, 0, 65_536)
                    {
                        projection.snapshot.output
                    } else {
                        let context = self.spawn_context_for_admission();
                        agent_spawning::handle_agent_fanout_tool(args, context.as_ref()).await
                    }
                }
                // ── Consolidated session tool ──────────────────────────────
                "session" => {
                    let action =
                        match astra_tools::session_tool_contract::session_action_from_args(args) {
                            Ok(action) => action,
                            Err(error) => return format!("Error: {error}"),
                        };
                    match action {
                        astra_tools::session_tool_contract::SessionAction::Config => {
                            self.adjust_config(args, tool_result_fields)
                        }
                        astra_tools::session_tool_contract::SessionAction::Sleep => {
                            self.sleep_tool(args).await
                        }
                    }
                }
                "web_search" => {
                    let cache_scope = self
                        .active_session_id
                        .lock()
                        .ok()
                        .and_then(|guard| guard.clone())
                        .unwrap_or_else(|| self.project_root.to_string_lossy().to_string());
                    let result = astra_tools::web_search::perform_web_search(
                        args,
                        &cache_scope,
                        self.default_executor.fetch_network(),
                    )
                    .await;
                    *source_is_error = Some(result.is_error);
                    *tool_result_fields = result.metadata;
                    result.output
                }
                "ask_user" => "Error: ask_user requires an interactive TUI prompt sink".to_string(),
                "notify" => {
                    const MAX_NOTIFY_MSG: usize = 4096;
                    let message = args.get("message").and_then(Value::as_str).unwrap_or("");
                    let raw_type = args
                        .get("notification_type")
                        .and_then(Value::as_str)
                        .unwrap_or("normal");
                    // Enforce the schema enum — reject anything outside the
                    // declared set rather than silently passing through.
                    let notification_type = match raw_type {
                        "normal" | "proactive" => raw_type,
                        other => {
                            return format!(
                                "Error: 'notification_type' must be 'normal' or 'proactive' (got '{}')",
                                other
                            );
                        }
                    };
                    if message.is_empty() {
                        "Error: 'message' is required".to_string()
                    } else if message.len() > MAX_NOTIFY_MSG {
                        format!(
                            "Error: 'message' exceeds {} bytes ({}). Notifications should be short.",
                            MAX_NOTIFY_MSG,
                            message.len()
                        )
                    } else {
                        serde_json::json!({
                            "delivered": true,
                            "notification_type": notification_type,
                            "message": message,
                        })
                        .to_string()
                    }
                }
                "introspect" => self.handle_introspect_with_remote(args).await,
                "model_catalog" => {
                    use astra_turn_core::model_catalog::{
                        CatalogError, ModelCatalogRequest, unavailable_page,
                    };
                    *source_is_error = Some(true);
                    let error = ModelCatalogRequest::from_args(args)
                        .err()
                        .unwrap_or(CatalogError::Unsupported);
                    unavailable_page(error, "unbound").to_json()
                }
                "lsp" => self.lsp_with_facts(args, facts),
                "env" => facts.absorb_tool_result(env_tools::env_tool(args)),
                _ if astra_runtime_env::is_mcp_namespaced_tool_name(name) => {
                    let outcome = if let Some((manager, prepared)) = mcp_prepared.as_ref() {
                        self.execute_prepared_mcp_tool(manager, name, prepared, args)
                            .await
                    } else {
                        self.execute_mcp_tool(name, args).await
                    };
                    *source_is_error = Some(outcome.is_error);
                    *tool_result_fields = outcome.tool_result_fields.clone();
                    outcome.output
                }
                _ => format!("Error: Tool '{name}' is not implemented by the CLI executor"),
            }
        };
        // Normalize empty output, then apply global safety net
        self.finalize_tool_output(output, name)
    }

    #[cfg(test)]
    pub fn execute_chain(
        &self,
        chain: &astra_turn_core::tool_registry_chain::ToolChain,
        input: Value,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = String> + Send + '_>> {
        let outcome = self.execute_chain_outcome(chain, input, None);
        Box::pin(async move { outcome.await.output })
    }

    /// Execute a multi-step ToolChain, preserving each executor's outcome.
    ///
    /// Returns a JSON summary with per-step outputs and the final result.
    /// Execution stops on the first error unless the step has a skip condition.
    fn execute_chain_outcome<'a>(
        &'a self,
        chain: &astra_turn_core::tool_registry_chain::ToolChain,
        input: Value,
        cancel_token: Option<&'a tokio_util::sync::CancellationToken>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ToolExecutionOutcome> + Send + 'a>>
    {
        use astra_turn_core::tool_registry_chain::{ChainContext, resolve_args};

        if let Err(error) = crate::tool_safety_guard::ToolSafetyGuard::check_chain(chain) {
            let chain_name = chain.name.clone();
            let steps_total = chain.steps.len();
            return Box::pin(async move {
                ToolExecutionOutcome::error(
                    serde_json::json!({
                        "chain": chain_name,
                        "steps_executed": 0,
                        "steps_total": steps_total,
                        "final_output": error,
                        "steps": [],
                    })
                    .to_string(),
                )
            });
        }

        let chain_name = chain.name.clone();
        let steps = chain.steps.clone();

        Box::pin(async move {
            let mut workspace = Some(if let Some(cancel) = cancel_token {
                tokio::select! {
                    guard = self.worktree_transition.read() => guard,
                    _ = cancel.cancelled() => return cancelled_tool_execution_outcome("agent", false),
                }
            } else {
                self.worktree_transition.read().await
            });
            let mut ctx = ChainContext::new(input);
            let mut step_results = Vec::new();
            let mut failed = false;
            let mut unknown_tasks = Vec::<String>::new();

            for (idx, step) in steps.iter().enumerate() {
                if cancel_token.is_some_and(tokio_util::sync::CancellationToken::is_cancelled) {
                    failed = true;
                    ctx.prev_output = "Chain cancelled; remaining steps were not run.".into();
                    break;
                }
                if ctx.should_skip(step) {
                    step_results.push(serde_json::json!({
                        "step": idx,
                        "tool": step.tool,
                        "skipped": true,
                    }));
                    continue;
                }

                let resolved = resolve_args(&step.args, &ctx);
                let outcome = if step.tool == "worktree" {
                    drop(workspace.take());
                    match self.worktree_transition.try_write() {
                        Ok(transition) => {
                            let outcome = self
                                .execute_run_with_native_interaction(
                                    &step.tool,
                                    &resolved,
                                    astra_tools::tool_engine::ToolInvocationMetadata::default(),
                                    cancel_token,
                                    None,
                                    None,
                                    None,
                                    None,
                                    None,
                                    None,
                                    Some(&transition),
                                )
                                .await
                                .into_outcome();
                            workspace = Some(tokio::sync::RwLockWriteGuard::downgrade(transition));
                            outcome
                        }
                        Err(_) => {
                            let mut rejected = EdgeToolRun::classified_error(
                                "The workspace is still in use; no switch was made.".to_string(),
                                astra_core::ErrorKind::ToolUnavailable,
                            );
                            astra_tools::execution_outcome::insert_not_executed_fact(
                                rejected
                                    .tool_result_fields
                                    .get_or_insert_with(Default::default),
                            );
                            rejected.into_outcome()
                        }
                    }
                } else {
                    self.execute_with_metadata_cancelable(&step.tool, &resolved, cancel_token)
                        .await
                };
                for id in unknown_shell_tasks(&step.tool, outcome.tool_result_fields.as_ref()) {
                    if !unknown_tasks.iter().any(|known| known == id) {
                        unknown_tasks.push(id.to_owned());
                    }
                }
                let is_err = outcome.is_error;
                let output = outcome.output;

                ctx.record_step(
                    idx,
                    &step.tool,
                    output.clone(),
                    step.output_key.as_deref(),
                    !is_err,
                );

                step_results.push(serde_json::json!({
                    "step": idx,
                    "tool": step.tool,
                    "output": truncate_output(output.clone(), 4096),
                    "success": !is_err,
                }));

                if is_err {
                    // Completed steps can contain useful work. Undoing them here
                    // could also overwrite edits made since those steps ran.
                    failed = true;
                    break;
                }
            }

            let mut result = serde_json::Map::from_iter([
                ("chain".to_string(), serde_json::json!(chain_name)),
                (
                    "steps_executed".to_string(),
                    serde_json::json!(step_results.len()),
                ),
                ("steps_total".to_string(), serde_json::json!(steps.len())),
                (
                    "final_output".to_string(),
                    serde_json::json!(truncate_output(ctx.prev_output, 8192)),
                ),
                ("steps".to_string(), serde_json::json!(step_results)),
            ]);
            let fields = if unknown_tasks.is_empty() {
                None
            } else {
                result.insert("unknown_shell_tasks".into(), json!(unknown_tasks));
                result.insert("execution_notice".into(), json!(
                    "Some shell outcomes are unknown and may have side effects; inspect their tasks before retrying."
                ));
                Some(serde_json::Map::from_iter([
                    ("execution_fact".into(), json!("unknown")),
                    ("side_effects_maybe".into(), json!(true)),
                    ("retryable".into(), json!(false)),
                    ("nested_unknown_shell_tasks".into(), json!(unknown_tasks)),
                ]))
            };
            let mut result = Value::Object(result);
            astra_text_utils::credential_redaction::redact_credentials_in_json(&mut result);
            ToolExecutionOutcome {
                sandbox_approval_scope: None,
                output: result.to_string(),
                tool_result_fields: fields,
                is_error: failed,
            }
        })
    }

    fn provider_visible_tool_schemas(&self) -> Vec<Value> {
        let mut tools = self.runtime_bound_provider_owned_schemas_excluding(&HashSet::new());
        if tools.is_empty() {
            tools = self.runtime_bound_tool_schemas(local_tool_schemas());
        }
        tools
    }

    fn tool_names(&self) -> Vec<String> {
        let mut names: Vec<String> = self
            .provider_visible_tool_schemas()
            .iter()
            .filter_map(|s| {
                s.get("function")
                    .and_then(|f| f.get("name"))
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string())
            })
            .collect();
        names.sort();
        names
    }

    fn tool_count(&self) -> usize {
        self.tool_names().len()
    }

    async fn get_agent_info(&self, args: &Value) -> String {
        let dimension = args
            .get("dimension")
            .and_then(|v| v.as_str())
            .unwrap_or("all");

        if let Some(session_id) = self.active_session_id()
            && let Some(surface) = crate::cli::self_command::agent_info_surface_alias(dimension)
        {
            return crate::cli::surface::self_surface::render_surface_for_session_with_profile(
                &session_id,
                surface,
                20,
                None,
            )
            .await
            .unwrap_or_else(|error| serde_json::json!({ "error": error }).to_string());
        }

        let self_model = self.build_self_model_snapshot();
        let current_model = self.current_model();
        match dimension {
            "capability" => self.capability_info_json().to_string(),
            "state" => {
                if let Some(ref model) = self_model {
                    serde_json::json!({
                        "current_model": current_model,
                        "turn": model.state.turn_number,
                        "token_budget": model.state.token_budget,
                        "scenario": model.state.scenario,
                        "session_elapsed_secs": model.state.session_elapsed_secs,
                        "correction_count": model.state.correction_count,
                        "compression_count": model.state.compression_count,
                        "recent_signals": model.recent_signals,
                    })
                    .to_string()
                } else {
                    serde_json::json!({
                        "current_model": current_model,
                        "note": "No observability session available."
                    })
                    .to_string()
                }
            }
            "context_snapshot" | "context_trend" => {
                if let Some(ref model) = self_model {
                    serde_json::json!({
                        "token_budget": model.state.token_budget,
                        "compression_count": model.state.compression_count,
                    })
                    .to_string()
                } else {
                    serde_json::json!({
                        "note": "Context window data not available. Use /explain for token breakdown."
                    })
                    .to_string()
                }
            }
            "identity" => serde_json::json!({
                "name": "astra",
                "version": env!("CARGO_PKG_VERSION"),
                "runtime": "Rust edge CLI",
                "current_model": current_model,
            })
            .to_string(),
            _ => {
                if let Some(ref model) = self_model {
                    let mut text = model.to_detailed_text();
                    if let Some(current_model) = current_model {
                        text.push_str("\nCurrent model: ");
                        text.push_str(&current_model);
                    }
                    text
                } else {
                    serde_json::json!({
                        "current_model": current_model,
                        "tools_available": self.tool_names(),
                        "tool_count": self.tool_count(),
                        "runtime": "astra Rust CLI",
                        "version": env!("CARGO_PKG_VERSION"),
                    })
                    .to_string()
                }
            }
        }
    }

    fn capability_info_json(&self) -> Value {
        let caps = self.cli_capability_view();
        let current_model = self.current_model();
        if let Some(ref model) = self.build_self_model_snapshot() {
            json!({
                "surface": "CliLocal",
                "current_model": current_model,
                "capabilities_active": caps.active_names,
                "capabilities_inactive": caps.inactive_names,
                "shell_task_controls": self.shell_task_controls_available(),
                "tools_visible": model.capabilities.tool_names,
                "tools_dropped_by_capability": caps.dropped_by_capability,
                "tools_dropped_by_surface": caps.dropped_by_surface,
                "tools_pass_through_mcp": caps.mcp_pass_through,
                "capacity_provider_coverage": caps.capacity_provider_coverage,
                "tool_count": model.capabilities.total_tools,
                "retry_cautioned_tools": model.capabilities.retry_cautioned_tools,
                "skills": model.capabilities.skills,
                "tool_health": model.capabilities.tool_health.iter().map(|t| {
                    json!({
                        "name": t.name,
                        "total_calls": t.total_calls,
                        "success_rate": t.success_rate,
                        "retry_cautioned": t.retry_cautioned,
                    })
                }).collect::<Vec<_>>(),
            })
        } else {
            let tool_count = caps.visible_names.len();
            json!({
                "surface": "CliLocal",
                "current_model": current_model,
                "capabilities_active": caps.active_names,
                "capabilities_inactive": caps.inactive_names,
                "shell_task_controls": self.shell_task_controls_available(),
                "tools_visible": caps.visible_names,
                "tools_dropped_by_capability": caps.dropped_by_capability,
                "tools_dropped_by_surface": caps.dropped_by_surface,
                "tools_pass_through_mcp": caps.mcp_pass_through,
                "capacity_provider_coverage": caps.capacity_provider_coverage,
                "tool_count": tool_count,
            })
        }
    }

    fn cli_capability_view(&self) -> CliCapabilityView {
        use astra_turn_core::capability::Capability;

        let caps = cli_default_capabilities(
            self.spawn_context.is_some(),
            !self.read_only_execution
                && (self.background_tasks_shared || self.spawn_context.is_some()),
        );
        let mut active_names = Vec::new();
        let mut inactive_names = Vec::new();
        for capability in [
            Capability::AgentSpawner,
            Capability::MemoryService,
            Capability::Database,
            Capability::SkillsCatalog,
            Capability::LSPServer,
            Capability::PlanLifecycle,
            Capability::LocalBackgroundTasks,
        ] {
            if caps.has(capability) {
                active_names.push(format!("{capability:?}"));
            } else {
                inactive_names.push(format!("{capability:?}"));
            }
        }

        let mut pool = full_tool_schemas();
        pool.extend(self.provider_owned_schemas_snapshot("provider_owned_schemas_capability_view"));

        let outcome = astra_turn_core::tool_surface::resolve_with_diagnostics(
            astra_turn_core::tool_surface::Surface::CliLocal,
            &caps,
            &pool,
        );
        let mut visible_names_vec: Vec<String> = outcome
            .schemas
            .iter()
            .filter_map(|schema| {
                schema
                    .get("function")
                    .and_then(|function| function.get("name"))
                    .and_then(Value::as_str)
                    .map(str::to_string)
            })
            .collect();
        visible_names_vec.sort();
        let visible_names: std::collections::HashSet<String> = outcome
            .schemas
            .iter()
            .filter_map(|schema| {
                schema
                    .get("function")
                    .and_then(|function| function.get("name"))
                    .and_then(Value::as_str)
                    .map(str::to_string)
            })
            .collect();

        let mut dropped_by_capability = Vec::new();
        for meta in astra_turn_core::tool_registry_meta::TOOL_CATALOG {
            if visible_names.contains(meta.name) {
                continue;
            }
            let missing: Vec<String> = meta
                .requires
                .iter()
                .filter(|capability| !caps.has(**capability))
                .map(|capability| format!("{capability:?}"))
                .collect();
            if !missing.is_empty() {
                dropped_by_capability.push(json!({
                    "name": meta.name,
                    "missing": missing,
                }));
            }
        }

        let mcp_pass_through = visible_names
            .into_iter()
            .filter(|name| {
                !astra_turn_core::tool_registry_meta::TOOL_CATALOG
                    .iter()
                    .any(|meta| meta.name == name.as_str())
            })
            .filter(|name| astra_runtime_env::is_mcp_namespaced_tool_name(name))
            .collect();
        let dropped_by_surface = outcome
            .dropped_by_surface
            .into_iter()
            .map(str::to_string)
            .collect();

        CliCapabilityView {
            active_names,
            inactive_names,
            visible_names: visible_names_vec,
            dropped_by_capability,
            dropped_by_surface,
            mcp_pass_through,
            capacity_provider_coverage: self.cli_capacity_provider_coverage(),
        }
    }

    fn cli_capacity_provider_coverage(
        &self,
    ) -> Vec<astra_turn_core::introspect::CapacityProviderCoverageEntry> {
        vec![
            self.cli_local_provider_coverage(),
            self.cli_control_plane_provider_coverage(),
            self.cli_mcp_provider_coverage(),
        ]
    }

    fn cli_local_provider_coverage(
        &self,
    ) -> astra_turn_core::introspect::CapacityProviderCoverageEntry {
        astra_runtime_env::CapacityProviderCoverageEntry::ready(
            astra_runtime_env::CapacityProviderType::CliLocal,
            "local-cli",
            astra_runtime_env::read_write_workspace_capabilities(),
        )
    }

    fn cli_control_plane_provider_coverage(
        &self,
    ) -> astra_turn_core::introspect::CapacityProviderCoverageEntry {
        let mut extra = vec![
            astra_runtime_env::CAP_INTROSPECT,
            astra_runtime_env::CAP_REFLECT,
        ];
        if self.spawn_context.is_some() {
            extra.push(astra_runtime_env::CAP_MULTI_AGENT);
        }
        if self.capability_has_runtime_binding(
            astra_turn_core::capability::Capability::LocalBackgroundTasks,
        ) {
            extra.push(astra_runtime_env::CAP_LOCAL_BACKGROUND_TASKS);
        }
        astra_runtime_env::CapacityProviderCoverageEntry::ready(
            astra_runtime_env::CapacityProviderType::ControlPlane,
            "cli-control-plane",
            astra_runtime_env::control_plane_capabilities(extra),
        )
    }

    fn cli_mcp_provider_coverage(
        &self,
    ) -> astra_turn_core::introspect::CapacityProviderCoverageEntry {
        let schemas = self.mcp_runtime_snapshot("cli_mcp_coverage").schemas;
        let mut ready_names = schemas
            .iter()
            .filter_map(astra_turn_core::tool::schema::tool_schema_name)
            .filter(|name| self.mcp_tool_has_runtime_binding(name))
            .map(str::to_string)
            .collect::<Vec<_>>();
        ready_names.sort();
        ready_names.dedup();
        if !ready_names.is_empty() {
            return astra_runtime_env::CapacityProviderCoverageEntry::ready(
                astra_runtime_env::CapacityProviderType::McpProvider,
                "cli-mcp",
                ready_names,
            );
        }

        let reason = if schemas.is_empty() {
            "no_cli_mcp_provider_bound"
        } else {
            "no_cli_mcp_runtime_binding"
        };
        astra_runtime_env::CapacityProviderCoverageEntry::unavailable(
            astra_runtime_env::CapacityProviderType::McpProvider,
            "cli-mcp",
            astra_runtime_env::CapacityProviderStatus::Unbound,
            reason,
        )
    }

    /// Build a SelfModel snapshot from available observability session data.
    pub fn build_self_model_snapshot(&self) -> Option<astra_runtime::self_model::SelfModel> {
        let obs_session = self.observability_session.as_ref()?;
        let session = obs_session.read().ok()?;

        let visible_tools: Vec<String> = session
            .context_traces
            .last()
            .map(|trace| {
                trace
                    .tools
                    .visible_tools
                    .iter()
                    .map(|tool| tool.tool_name.clone())
                    .collect()
            })
            .unwrap_or_default();
        let tool_name_strs = if visible_tools.is_empty() {
            self.tool_names()
        } else {
            visible_tools
        };
        let tool_name_refs: Vec<&str> = tool_name_strs.iter().map(|s| s.as_str()).collect();

        let elapsed = session.started_at.elapsed().as_secs();

        // Latest token budget from context traces.
        let latest_budget = session.context_traces.last().map(|ct| &ct.token_budget);

        let skills_slice: &[String] = &session.cached_skill_names;
        let tool_health_tracker = if session.last_tool_health_export.is_empty() {
            None
        } else {
            Some(
                astra_turn_core::tool_health::ToolHealthTracker::from_entries(
                    &session.last_tool_health_export,
                ),
            )
        };
        let scenario_opt = session.active_scenario.as_ref();
        let signals_slice: &[_] = &session.last_feedback_signals;
        let injection_freshness = astra_turn_core::injection_tracking::freshness_report(
            &session.injection_history,
            session.turn_number,
        );
        let stale_runtime_signals =
            astra_turn_core::injection_tracking::stale_channel_advisories(&injection_freshness);

        let mut snapshot = astra_runtime::self_model::SelfModel::snapshot(
            &tool_name_refs,
            skills_slice,
            tool_health_tracker.as_ref(),
            session.turn_number,
            latest_budget,
            scenario_opt,
            elapsed,
            session.user_corrections.len(),
            session.compressed_turns.len(),
            None,
            signals_slice,
            &session.config,
        );
        if let Some(dp) = session.last_denial_pressure {
            snapshot = snapshot.with_denial_pressure(dp);
        }
        if !session.recent_rejections.is_empty() {
            snapshot = snapshot.with_recent_rejections(session.recent_rejections.clone());
        }
        if !session.recent_correction_excerpts.is_empty() {
            snapshot = snapshot
                .with_recent_correction_excerpts(session.recent_correction_excerpts.clone());
        }

        if !stale_runtime_signals.is_empty() {
            snapshot = snapshot.with_stale_runtime_signals(stale_runtime_signals);
        }

        Some(snapshot)
    }
}

#[async_trait::async_trait]
impl astra_tools::ToolExecutor for ToolExecutor {
    async fn execute(&self, name: &str, args: &Value) -> astra_tools::ToolResult {
        let outcome = ToolExecutor::execute_with_metadata(self, name, args).await;
        if !astra_tools::rpc_bridge::is_run_script_rpc_dispatch() {
            self.acknowledge_delivered_task_result(name, outcome.tool_result_fields.as_ref());
        }
        tool_result_from_cli_outcome(outcome)
    }

    async fn execute_with_cancel(
        &self,
        name: &str,
        args: &Value,
        cancel_token: Option<&tokio_util::sync::CancellationToken>,
    ) -> astra_tools::ToolResult {
        // RPC calls made from run_script must use the same native
        // cancellation-aware edge dispatch as top-level calls. The trait
        // default only races the future against cancellation and can drop a
        // child/lease owner before its post-execution cleanup runs.
        let outcome = self
            .execute_with_invocation_metadata_cancelable(
                name,
                args,
                astra_tools::tool_engine::ToolInvocationMetadata::default(),
                cancel_token,
            )
            .await;
        if !astra_tools::rpc_bridge::is_run_script_rpc_dispatch() {
            self.acknowledge_delivered_task_result(name, outcome.tool_result_fields.as_ref());
        }
        tool_result_from_cli_outcome(outcome)
    }

    fn tool_schemas(&self) -> Vec<Value> {
        self.runtime_available_tool_schemas()
    }

    fn project_root(&self) -> &Path {
        &self.project_root
    }

    fn workspace_root(&self) -> PathBuf {
        self.effective_project_root()
    }

    async fn execute_with_metadata(&self, name: &str, args: &Value) -> astra_tools::ToolResult {
        let outcome = ToolExecutor::execute_with_metadata(self, name, args).await;
        if !astra_tools::rpc_bridge::is_run_script_rpc_dispatch() {
            self.acknowledge_delivered_task_result(name, outcome.tool_result_fields.as_ref());
        }
        tool_result_from_cli_outcome(outcome)
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use serde_json::{Value, json};

    #[tokio::test]
    async fn typed_write_ignores_unrelated_unsettled_directory() {
        let (workspace, executor) = temp_executor();
        let additional = tempfile::tempdir_in("/var/tmp").unwrap();
        let root = additional.path().canonicalize().unwrap();
        executor.expand_sandbox_path(root.clone()).unwrap();
        assert!(astra_tools::workspace_observation::mark_workspace_observation_unsettled(&root));

        let local = executor
            .execute_with_metadata(
                "write_file",
                &json!({"path":"local.txt", "content":"local"}),
            )
            .await;
        let blocked = executor
            .execute_with_metadata(
                "write_file",
                &json!({"path":root.join("shared.txt"), "content":"shared"}),
            )
            .await;
        astra_tools::workspace_observation::begin_workspace_recovery(&root)
            .await
            .unwrap()
            .confirm()
            .await
            .unwrap();
        assert!(!local.is_error, "{local:?}");
        assert_eq!(
            std::fs::read_to_string(workspace.path().join("local.txt")).unwrap(),
            "local\n"
        );
        assert!(blocked.is_error, "{blocked:?}");
        assert!(!root.join("shared.txt").exists());
    }
    #[tokio::test]
    async fn sandbox_path_refusals_preserve_non_execution_through_dispatch() {
        let (directory, executor) = temp_executor();
        executor.set_current_visible_tool_schemas(&all_tool_schemas());
        std::fs::write(directory.path().join("visible.txt"), "evidence").unwrap();
        for tool in ["list_dir", "grep"] {
            let allowed = executor
                .execute_with_metadata(tool, &serde_json::json!({"path":".", "pattern":"evidence"}))
                .await;
            assert!(!allowed.is_error, "{tool}: {allowed:?}");
            let rejected = executor
                .execute_with_metadata(
                    tool,
                    &serde_json::json!({"path":"/etc", "pattern":"evidence"}),
                )
                .await;
            assert!(rejected.is_error, "{tool}: {rejected:?}");
            let fields = rejected.tool_result_fields.unwrap();
            assert_eq!(fields["execution_started"], false);
            assert_eq!(fields["disposition"], "rejected");
        }
    }

    #[tokio::test]
    async fn removed_repository_tools_are_not_executable_or_discoverable() {
        let dir = tempfile::tempdir().unwrap();
        let executor = ToolExecutor::new(dir.path());
        for name in ["git", "github"] {
            assert!(
                !super::local_tool_schemas()
                    .iter()
                    .any(|s| s["function"]["name"] == name)
            );
            let result = executor
                .execute_with_metadata(name, &json!({"action":"commit", "message":"must not run"}))
                .await;
            assert!(result.is_error, "{name}: {result:?}");
            let search = executor
                .execute("tool_search", &json!({"query":format!("select:{name}")}))
                .await;
            let parsed: Value = serde_json::from_str(&search).unwrap();
            assert!(
                parsed["missing"].as_array().unwrap().contains(&json!(name)),
                "{search}"
            );
        }
        assert!(!dir.path().join(".git").exists());
    }

    use super::{
        BgTaskOutputReadMode, BgTaskOutputSnapshot, BgTaskOutputStatus, ToolExecutor,
        WorkUnitObservation, WorkUnitStatus, all_tool_schemas,
        background_task_output_result_fields, cli_tool_output_is_error,
        embedded_work_unit_observation, file_checkpoint_dir_for, format_background_task_error,
        format_background_task_output, format_background_task_output_wait_timeout,
        format_background_task_stop_error, utf16_col_to_char_idx,
    };
    use crate::background_task_error::BackgroundTaskError;
    use crate::lock_recovery::LockRecovery;
    use std::collections::HashSet;
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::time::Duration;

    fn feedback_frame(
        session_turn: u32,
        rounds: u32,
        remaining: u32,
    ) -> astra_turn_core::context_feedback::RuntimeFeedbackFrame {
        use astra_turn_core::context_feedback::{
            RuntimeContextFeedback, RuntimeFeedbackFrame, RuntimeFeedbackIdentity,
            RuntimeFeedbackProgress,
        };
        RuntimeFeedbackFrame {
            schema_version: RuntimeFeedbackFrame::SCHEMA_VERSION,
            identity: RuntimeFeedbackIdentity {
                session_id: "session-1".into(),
                run_id: "run-1".into(),
                agent_id: "agent-1".into(),
                model_id: "deepseek-v4-flash".into(),
                topology: astra_services::ModelRequestTopology::ServerOnly,
                request: None,
            },
            progress: RuntimeFeedbackProgress {
                session_turn,
                agentic_round_index: rounds.saturating_sub(1),
                llm_rounds_completed: rounds,
                slice_round_limit: rounds.saturating_add(remaining),
                slice_rounds_remaining: remaining,
                absolute_round_ceiling: None,
            },
            context: RuntimeContextFeedback {
                prompt_cache_identity: None,
                model_context_window_tokens: Some(1_000_000),
                effective_input_limit_tokens: Some(800_000),
                estimated_input_tokens: Some(12_345),
                estimated_cache_eligible_tokens: None,
                token_pressure: Some(12_345.0 / 800_000.0),
                compaction_tier: astra_turn_core::compaction_types::CompactionTier::Normal,
            },
            request_usage: Some(
                astra_turn_core::token_accounting::TokenAccounting::from_fields(12_345, 0, 0, 678),
            ),
            run_usage: Some(
                astra_turn_core::token_accounting::TokenAccounting::from_fields(12_345, 0, 0, 678),
            ),
            was_truncated: false,
            cache_break_detected: None,
            policy_feedback: Default::default(),
        }
    }

    fn parse_control_result(output: &str) -> serde_json::Value {
        serde_json::from_str(output)
            .unwrap_or_else(|error| panic!("expected structured control result: {error}: {output}"))
    }

    fn assert_tool_error_kind(result: &astra_tools::ToolResult, kind: astra_core::ErrorKind) {
        assert!(result.is_error, "{result:?}");
        assert_eq!(
            result
                .metadata
                .as_ref()
                .and_then(|metadata| metadata.get("error_kind"))
                .and_then(serde_json::Value::as_str),
            Some(kind.as_str()),
            "{result:?}"
        );
    }

    fn assert_tool_invalid_args(result: &astra_tools::ToolResult) {
        assert_tool_error_kind(result, astra_core::ErrorKind::ToolInvalidArgs);
    }

    #[test]
    fn local_background_tools_require_a_retained_session_owner() {
        use astra_turn_core::capability::Capability;
        let dir = tempfile::tempdir().unwrap();
        let executor = ToolExecutor::new(dir.path());
        assert!(!executor.capability_has_runtime_binding(Capability::LocalBackgroundTasks));
        let has_shell_fields = |executor: &ToolExecutor| {
            executor
                .bound_local_tool_schemas()
                .into_iter()
                .find(|schema| {
                    schema.pointer("/function/name").and_then(Value::as_str) == Some("bash")
                })
                .and_then(|schema| {
                    schema
                        .pointer("/function/parameters/properties/stdin")
                        .cloned()
                })
                .is_some()
        };
        assert!(!has_shell_fields(&executor));
        assert!(
            !astra_tools::ToolExecutor::tool_schemas(&executor)
                .iter()
                .any(|schema| {
                    schema.pointer("/function/name").and_then(Value::as_str) == Some("bash")
                        && schema
                            .pointer("/function/parameters/properties/stdin")
                            .is_some()
                })
        );
        let mut executor = executor.with_background_tasks(
            super::background_tasks::BackgroundTaskRegistry::new(dir.path().join("tasks")),
        );
        assert!(executor.capability_has_runtime_binding(Capability::LocalBackgroundTasks));
        assert_eq!(executor.capability_info_json()["shell_task_controls"], true);
        assert!(has_shell_fields(&executor));
        assert!(
            astra_tools::ToolExecutor::tool_schemas(&executor)
                .iter()
                .any(|schema| {
                    schema.pointer("/function/name").and_then(Value::as_str) == Some("bash")
                        && schema
                            .pointer("/function/parameters/properties/stdin")
                            .is_some()
                })
        );
        executor.set_read_only_execution();
        assert!(!executor.capability_has_runtime_binding(Capability::LocalBackgroundTasks));
        assert!(!has_shell_fields(&executor));
    }

    #[test]
    fn shell_tool_search_uses_the_selected_owners_schema() {
        let dir = tempfile::tempdir().unwrap();
        let without_owner = ToolExecutor::new(dir.path());
        let with_owner = ToolExecutor::new(dir.path()).with_background_tasks(
            super::background_tasks::BackgroundTaskRegistry::new(dir.path().join("tasks")),
        );
        for (executor, expected) in [(without_owner, false), (with_owner, true)] {
            executor.set_current_tool_surface(&[], HashSet::from(["bash".to_string()]));
            let result = executor.tool_search(&json!({"query":"select:bash"}));
            assert!(!result.is_error, "{result:?}");
            let selected: Value = serde_json::from_str(&result.output).unwrap();
            for name in ["stdin", "yield_time_ms"] {
                assert_eq!(
                    selected["matches"][0]["parameters"]["properties"]
                        .get(name)
                        .is_some(),
                    expected
                );
            }
            if expected {
                let properties = &selected["matches"][0]["parameters"]["properties"];
                assert!(
                    properties["stdin"]["description"]
                        .as_str()
                        .unwrap()
                        .contains("not a PTY")
                );
                assert!(
                    properties["yield_time_ms"]["description"]
                        .as_str()
                        .unwrap()
                        .contains("not a process timeout")
                );
            }
        }
    }

    #[tokio::test]
    async fn agent_controls_do_not_imply_detachable_shell_controls() {
        use astra_turn_core::capability::Capability;
        let dir = tempfile::tempdir().unwrap();
        let executor =
            ToolExecutor::new(dir.path()).with_spawn_context(fanout_test_context(test_spawner()));
        assert!(executor.capability_has_runtime_binding(Capability::LocalBackgroundTasks));
        assert_eq!(
            executor.capability_info_json()["shell_task_controls"],
            false
        );
        assert!(!executor.bound_local_tool_schemas().iter().any(|schema| {
            schema.pointer("/function/name").and_then(Value::as_str) == Some("bash")
                && schema
                    .pointer("/function/parameters/properties/yield_time_ms")
                    .is_some()
        }));
        let outcome = executor
            .execute_with_metadata(
                "bash",
                &json!({"command":"printf finished","yield_time_ms":0}),
            )
            .await;
        assert!(outcome.is_error, "{outcome:?}");
        let rejected = executor
            .execute_with_metadata("bash", &json!({"command":"touch unintended","stdin":true}))
            .await;
        assert!(rejected.is_error);
        assert!(!dir.path().join("unintended").exists());
    }

    #[test]
    fn structured_tool_output_lifts_the_shared_work_observation() {
        let observation = embedded_work_unit_observation(
            &serde_json::json!({
                "status": "completed",
                "work_unit_observation": {
                    "id": "fanout-group-1",
                    "kind": "agent_fanout",
                    "status": "completed",
                    "revision": 4,
                    "mode": "current",
                    "wake_policy": "on_terminal"
                }
            })
            .to_string(),
        )
        .expect("valid shared observation");

        assert_eq!(observation.id, "fanout-group-1");
        assert_eq!(observation.kind, "agent_fanout");
        assert_eq!(observation.status, WorkUnitStatus::Completed);
    }

    struct ImmediateSpawnExecutor;

    struct GatedSpawnExecutor {
        release: Arc<tokio::sync::Semaphore>,
    }

    struct NoopDelegationLookup;

    #[async_trait::async_trait]
    impl astra_messaging::DelegationLookup for NoopDelegationLookup {
        async fn get_parent(&self, _run_id: &str) -> Option<String> {
            None
        }

        async fn get_agent_id(&self, _run_id: &str) -> Option<String> {
            None
        }

        async fn get_depth(&self, _run_id: &str) -> Option<u32> {
            None
        }

        async fn record_sub_run(&self, _info: astra_messaging::SubRunInfo) {}
    }

    #[async_trait::async_trait]
    impl astra_runtime::orchestration::SpawnAgentExecutor for ImmediateSpawnExecutor {
        async fn cancel_spawned_run_durably(
            &self,
            run: &str,
            binding: Option<&str>,
            user: Option<&str>,
            reason: &str,
            origin: astra_runtime::orchestration::CancellationOrigin,
        ) -> Result<astra_runtime::orchestration::SpawnRunCancellationDurability, String> {
            let _ = (run, binding, user, reason, origin);
            Ok(astra_runtime::orchestration::SpawnRunCancellationDurability::LocalExecution)
        }

        async fn execute(
            &self,
            config: astra_runtime::orchestration::SpawnRunConfig,
        ) -> Result<astra_runtime::orchestration::SpawnRunResult, String> {
            Ok(astra_runtime::orchestration::SpawnRunResult {
                agent_id: config.agent_id,
                run_id: config.run_id,
                committed_frontier: None,
                applied_user_intents: Vec::new(),
                status: "completed".into(),
                finish_reason: "normal".into(),
                cancellation_origin: astra_runtime::orchestration::CancellationOrigin::Unverified,
                output: Some("child result".into()),
                error: None,
                prompt_tokens: 0,
                completion_tokens: 0,
                tool_calls: 0,
                turns_completed: 0,
                permission_summary: None,
                permission_requests: 0,
                permission_requests_approved: 0,
                tools_blocked: 0,
            })
        }
    }

    #[async_trait::async_trait]
    impl astra_runtime::orchestration::SpawnAgentExecutor for GatedSpawnExecutor {
        async fn cancel_spawned_run_durably(
            &self,
            run: &str,
            binding: Option<&str>,
            user: Option<&str>,
            reason: &str,
            origin: astra_runtime::orchestration::CancellationOrigin,
        ) -> Result<astra_runtime::orchestration::SpawnRunCancellationDurability, String> {
            let _ = (run, binding, user, reason, origin);
            Ok(astra_runtime::orchestration::SpawnRunCancellationDurability::LocalExecution)
        }

        async fn execute(
            &self,
            config: astra_runtime::orchestration::SpawnRunConfig,
        ) -> Result<astra_runtime::orchestration::SpawnRunResult, String> {
            self.release
                .acquire()
                .await
                .map_err(|_| "test spawn gate closed".to_string())?
                .forget();
            Ok(astra_runtime::orchestration::SpawnRunResult {
                agent_id: config.agent_id,
                run_id: config.run_id,
                committed_frontier: None,
                applied_user_intents: Vec::new(),
                status: "completed".into(),
                finish_reason: "normal".into(),
                cancellation_origin: astra_runtime::orchestration::CancellationOrigin::Unverified,
                output: Some("child result".into()),
                error: None,
                prompt_tokens: 0,
                completion_tokens: 0,
                tool_calls: 0,
                turns_completed: 0,
                permission_summary: None,
                permission_requests: 0,
                permission_requests_approved: 0,
                tools_blocked: 0,
            })
        }
    }

    fn fanout_test_context(
        spawner: Arc<astra_runtime::orchestration::DynamicAgentSpawner>,
    ) -> astra_runtime::orchestration::AgentToolContext {
        astra_runtime::orchestration::AgentToolContext {
            parent_delegation_authority: astra_runtime::orchestration::DelegationAuthority::Allowed,
            fanout_admission: spawner.fanout_parent("run-parent"),
            question_correlations: Arc::new(Default::default()),
            run_id: "run-parent".into(),
            agent_id: "root-agent".into(),
            delegation_chain: Vec::new(),
            current_model: None,
            current_model_selection: None,
            delegation_model_admission: None,
            parent_model_reasoning: None,
            recursion_depth: 0,
            is_fork_child: false,
            working_dir: PathBuf::from("."),
            spawner,
            inherited_permissions: astra_runtime::orchestration::InheritedPermissions::auto_approve(
            ),
            enabled_tools: None,
            active_skills: Vec::new(),
            live_event_sink: None,
            client_tool_delivery_tx: None,
            trace_context: None,
            execution_metadata: None,
            execution_deadline: None,
            workspace_mutation: astra_runtime::orchestration::WorkspaceMutationAuthority::default(),
            transcript_location:
                astra_runtime::orchestration::AgentTranscriptLocation::LocalJournal,
        }
    }

    #[test]
    fn spawn_admission_snapshots_effective_parent_reasoning() {
        use astra_turn_core::thinking_config::ThinkingConfig;
        let executor = ToolExecutor::new(std::path::Path::new("."))
            .with_spawn_context(fanout_test_context(test_spawner()));
        executor.publish_parent_model_reasoning(
            Some("offer-a"),
            Some("model-a"),
            ThinkingConfig::Enabled {
                budget_tokens: 8192,
            },
        );
        let admitted = executor.spawn_context_for_admission().unwrap();
        executor.publish_parent_model_reasoning(
            Some("offer-b"),
            Some("model-b"),
            ThinkingConfig::Off,
        );
        let updated = executor.spawn_context_for_admission().unwrap();
        let admitted = admitted.parent_model_reasoning.unwrap();
        assert_eq!(admitted.selection.offering_id, "offer-a");
        assert_eq!(
            admitted.thinking,
            ThinkingConfig::Enabled {
                budget_tokens: 8192
            }
        );
        let updated = updated.parent_model_reasoning.unwrap();
        assert_eq!(updated.selection.offering_id, "offer-b");
        assert_eq!(updated.thinking, ThinkingConfig::Off);
        executor.publish_parent_model_reasoning(None, None, ThinkingConfig::Off);
        assert!(
            executor
                .spawn_context_for_admission()
                .unwrap()
                .parent_model_reasoning
                .is_none()
        );
    }

    #[tokio::test]
    async fn cli_agent_admission_rejection_preserves_non_execution_metadata() {
        let executor = test_executor()
            .with_spawn_context(fanout_test_context(test_spawner()))
            .require_delegation_admission(true);
        executor.set_current_visible_tool_schemas(&[
            function_schema("agent"),
            function_schema("agent_fanout"),
        ]);
        for (name, args) in [
            (
                "agent",
                serde_json::json!({"action": "spawn", "description": "review", "prompt": "review"}),
            ),
            (
                "agent_fanout",
                serde_json::json!({"action": "start", "target_count": 1, "slots": [{"description":"review", "prompt":"review"}]}),
            ),
        ] {
            let result = executor.execute_with_metadata(name, &args).await;
            assert!(result.is_error, "{result:?}");
            let fields = result.tool_result_fields.unwrap();
            assert_eq!(
                fields.get("execution_started"),
                Some(&Value::Bool(false)),
                "{name}: {} {fields:?}",
                result.output
            );
            assert_eq!(fields["disposition"], "rejected");
        }
    }

    #[tokio::test]
    async fn constrained_cli_child_cannot_start_unbound_nested_delegation() {
        let spawner = test_spawner();
        let executor = test_executor()
            .with_spawn_context(fanout_test_context(spawner.clone()))
            .require_delegation_admission(true);
        let spawn = executor
            .execute(
                "agent",
                &serde_json::json!({
                    "action":"spawn","description":"Review","prompt":"Review the diff"
                }),
            )
            .await;
        assert!(spawn.contains("inherited model requirements cannot be bound"));
        let fanout = executor
            .execute(
                "agent_fanout",
                &serde_json::json!({
                    "action":"start","target_count":1,
                    "slots":[{"id":"review","description":"Review","prompt":"Review the diff"}]
                }),
            )
            .await;
        assert!(fanout.contains("inherited model requirements cannot be bound"));
        assert!(spawner.list_all_agents().await.is_empty());
        assert!(spawner.list_fanout_groups().await.is_empty());

        let result_lookup = executor
            .execute(
                "agent",
                &serde_json::json!({"action":"get_result","agent_id":"unknown"}),
            )
            .await;
        assert!(!result_lookup.contains("inherited model requirements cannot be bound"));

        let unconstrained_spawner = test_spawner();
        let unconstrained =
            test_executor().with_spawn_context(fanout_test_context(unconstrained_spawner.clone()));
        let allowed = unconstrained
            .execute(
                "agent",
                &serde_json::json!({
                    "action":"spawn","description":"Review","prompt":"Review the diff"
                }),
            )
            .await;
        assert!(!allowed.contains("inherited model requirements cannot be bound"));
        let launched: serde_json::Value = serde_json::from_str(&allowed).unwrap();
        assert_eq!(launched["status"], "launched", "{allowed}");
        let status = unconstrained_spawner
            .wait_for_agent(
                launched["agent_id"].as_str().unwrap(),
                std::time::Duration::from_secs(2),
            )
            .await
            .expect("the admitted child must complete");
        assert!(
            matches!(status, astra_runtime::orchestration::AgentStatus::Completed { result, .. } if result == "child result")
        );
    }

    fn test_spawner() -> Arc<astra_runtime::orchestration::DynamicAgentSpawner> {
        let transport = Arc::new(astra_messaging::InProcessTransport::new());
        let tracker = Arc::new(NoopDelegationLookup);
        let router = Arc::new(astra_messaging::AgentMailboxRouter::new(transport, tracker));
        Arc::new(
            astra_runtime::orchestration::DynamicAgentSpawner::new(router)
                .with_executor(Arc::new(ImmediateSpawnExecutor)),
        )
    }

    fn gated_test_spawner(
        release: Arc<tokio::sync::Semaphore>,
    ) -> Arc<astra_runtime::orchestration::DynamicAgentSpawner> {
        let transport = Arc::new(astra_messaging::InProcessTransport::new());
        let tracker = Arc::new(NoopDelegationLookup);
        let router = Arc::new(astra_messaging::AgentMailboxRouter::new(transport, tracker));
        Arc::new(
            astra_runtime::orchestration::DynamicAgentSpawner::new(router)
                .with_executor(Arc::new(GatedSpawnExecutor { release })),
        )
    }

    pub(super) fn test_executor() -> ToolExecutor {
        ToolExecutor::new(std::env::temp_dir())
    }

    /// Create a ToolExecutor rooted in a fresh temp directory.
    /// Returns both the TempDir (to keep it alive) and the executor.
    pub(super) fn temp_executor() -> (tempfile::TempDir, ToolExecutor) {
        let dir = tempfile::tempdir().unwrap();
        let executor = ToolExecutor::new(dir.path());
        (dir, executor)
    }

    fn function_schema(name: &str) -> serde_json::Value {
        serde_json::json!({
            "type": "function",
            "function": {
                "name": name,
                "description": format!("{name} test schema"),
                "parameters": {"type": "object", "properties": {}}
            }
        })
    }

    #[tokio::test]
    async fn cli_pure_edit_rejection_preserves_source_execution_facts() {
        let (directory, executor) = temp_executor();
        executor.set_current_visible_tool_schemas(&all_tool_schemas());
        *executor.sandbox_policy.write().unwrap() =
            Some(super::SandboxPolicy::permissive(directory.path()));
        let path = directory.path().join("f.txt");
        std::fs::write(&path, "before\n").unwrap();
        for args in [
            serde_json::json!({"old_str":"before", "new_str":"after"}),
            serde_json::json!({"path":"f.txt", "old_str":"same", "new_str":"same"}),
            serde_json::json!({"path":"f.txt", "old_str":"before", "new_str":"after", "edits":[]}),
        ] {
            let outcome = executor.execute_with_metadata("str_replace", &args).await;
            assert!(outcome.is_error, "{outcome:?}");
            let fields = outcome.tool_result_fields.unwrap();
            assert_eq!(fields["execution_started"], false);
            assert_eq!(fields["execution_fact"], "not_executed");
            assert_eq!(fields["disposition"], "rejected");
            assert_eq!(
                fields["error_kind"],
                astra_core::ErrorKind::ToolInvalidArgs.as_str()
            );
            assert_eq!(std::fs::read_to_string(&path).unwrap(), "before\n");
        }
        let unreadable = executor
            .execute_with_metadata(
                "str_replace",
                &serde_json::json!({"path":"missing.txt", "old_str":"before", "new_str":"after"}),
            )
            .await;
        assert!(unreadable.is_error);
        assert_ne!(
            unreadable
                .tool_result_fields
                .as_ref()
                .and_then(|m| m.get("execution_fact")),
            Some(&serde_json::json!("not_executed"))
        );
        let read = executor
            .execute_with_metadata("read_file", &serde_json::json!({"path":"f.txt"}))
            .await;
        assert!(!read.is_error, "{read:?}");
        let missing = executor
            .execute_with_metadata(
                "str_replace",
                &serde_json::json!({"path":"f.txt", "old_str":"absent", "new_str":"after"}),
            )
            .await;
        assert!(missing.is_error);
        assert_ne!(
            missing
                .tool_result_fields
                .as_ref()
                .and_then(|m| m.get("execution_fact")),
            Some(&serde_json::json!("not_executed"))
        );
        let changed = executor
            .execute_with_metadata(
                "str_replace",
                &serde_json::json!({"path":"f.txt", "old_str":"before", "new_str":"after"}),
            )
            .await;
        assert!(!changed.is_error, "{changed:?}");
        assert_eq!(std::fs::read_to_string(path).unwrap(), "after\n");
    }

    #[tokio::test]
    async fn cli_executor_implements_shared_tool_executor_contract() {
        let (_dir, executor) = temp_executor();
        let result = astra_tools::ToolExecutor::execute_with_metadata(
            &executor,
            "list_dir",
            &serde_json::json!({"path": "."}),
        )
        .await;

        assert!(
            !result.is_error,
            "shared trait execution failed: {result:?}"
        );
        assert!(
            result.output.contains("Directory")
                || result.output.contains("No entries")
                || result.output.contains("empty"),
            "shared trait must return the CLI tool output, got: {}",
            result.output
        );
    }

    #[tokio::test]
    async fn read_file_dispatch_preserves_source_success_for_error_prefixed_content() {
        let (dir, executor) = temp_executor();
        std::fs::write(
            dir.path().join("message.txt"),
            "Error: literal file content\n",
        )
        .unwrap();

        let outcome = executor
            .execute_with_metadata("read_file", &serde_json::json!({"path": "message.txt"}))
            .await;

        assert!(!outcome.is_error, "source status must win over body prose");
        assert!(outcome.output.contains("Error: literal file content"));
    }

    #[tokio::test]
    async fn read_file_dispatch_preserves_source_io_failure() {
        use astra_core::{ErrorKind, ToolFailureCause, ToolFailureEvidence, ToolRecoveryAction};
        use serde_json::Value;
        let (_dir, executor) = temp_executor();

        let outcome = executor
            .execute_with_metadata("read_file", &serde_json::json!({"path": "missing.txt"}))
            .await;

        assert!(outcome.is_error);
        assert!(outcome.output.starts_with("Error:"));
        let fields = outcome
            .tool_result_fields
            .as_ref()
            .expect("dispatch must retain the source I/O facts");
        assert_ne!(
            fields.get("disposition").and_then(Value::as_str),
            Some("rejected"),
            "an attempted read's I/O failure is not an admission rejection"
        );
        assert_eq!(
            fields.get("error_kind").and_then(Value::as_str),
            Some(ErrorKind::ToolNotFound.as_str()),
            "dispatch must preserve the OS-derived failure kind"
        );
        let evidence: ToolFailureEvidence =
            serde_json::from_value(fields["recovery_evidence"].clone()).unwrap();
        assert_eq!(evidence.kind, ErrorKind::ToolNotFound);
        assert_eq!(evidence.cause, ToolFailureCause::ResourceMissing);
        assert_eq!(
            evidence.recovery_actions,
            [ToolRecoveryAction::VerifyResource]
        );
        assert!(!evidence.retryable);
    }

    fn assert_typed_workspace_mutation_receipt(outcome: &super::ToolExecutionOutcome) {
        assert!(!outcome.is_error, "writer failed: {outcome:?}");
        let fields = outcome
            .tool_result_fields
            .as_ref()
            .expect("successful structured writer must retain owner metadata");
        assert_eq!(
            fields
                .get(astra_tools::workspace_observation::OBSERVED_FIELD)
                .and_then(serde_json::Value::as_bool),
            Some(true)
        );
        assert_eq!(
            fields
                .get(astra_tools::workspace_observation::SCOPE_FIELD)
                .and_then(serde_json::Value::as_str),
            Some(astra_tools::workspace_observation::BOUND_WORKSPACE_SCOPE)
        );
        assert!(
            fields
                .get(astra_tools::workspace_observation::RECEIPT_FIELD)
                .is_some_and(astra_tools::workspace_observation::is_typed_workspace_tool_receipt),
            "missing typed mutation receipt: {fields:?}"
        );
    }

    #[tokio::test]
    async fn weak_workspace_attribution_does_not_erase_direct_writer_applied_fact() {
        let (dir, executor) = temp_executor();
        std::fs::write(dir.path().join("target.txt"), "before\n").unwrap();
        assert!(
            astra_tools::workspace_observation::quarantine_after_weak_receipt(
                dir.path(),
                Some(astra_tools::workspace_observation::FOREGROUND_PROCESS_GROUP_OWNERSHIP),
            )
        );

        let outcome = executor
            .execute_with_metadata(
                "str_replace",
                &serde_json::json!({
                    "path": "target.txt", "old_str": "before", "new_str": "after"
                }),
            )
            .await;
        assert!(
            !outcome.is_error,
            "direct writer should still run: {outcome:?}"
        );
        assert_eq!(
            std::fs::read_to_string(dir.path().join("target.txt")).unwrap(),
            "after\n"
        );
        let fields = outcome.tool_result_fields.as_ref().unwrap();
        assert_eq!(fields["workspace_mutation_applied"], true);
        assert_eq!(
            fields[astra_tools::workspace_observation::WRITER_APPLIED_BOUND_FIELD],
            true
        );
        let mut without_applied = fields.clone();
        without_applied.remove(astra_tools::workspace_observation::WRITER_APPLIED_BOUND_FIELD);
        assert_eq!(
            serde_json::to_vec(fields).unwrap().len()
                - serde_json::to_vec(&without_applied).unwrap().len(),
            38,
            "weak writer adds one bounded metadata fact"
        );
        assert!(
            fields
                .get(astra_tools::workspace_observation::RECEIPT_FIELD)
                .is_none()
        );
    }

    #[tokio::test]
    async fn structured_writer_receipts_do_not_depend_on_full_workspace_fingerprints() {
        fn invocation(tool_call_id: &str) -> astra_tools::tool_engine::ToolInvocationMetadata<'_> {
            astra_tools::tool_engine::ToolInvocationMetadata {
                admission_deadline: None,
                observation_deadline: None,
                foreground_wait_epoch: None,
                run_id: Some("run-convergence"),
                turn_chain_id: Some("turn-convergence"),
                tool_call_id: Some(tool_call_id),
                admission_source: None,
                expected_control_epoch: None,
                command_timeout_cap_ms: None,
                delegation_model_admission: None,
            }
        }

        let (dir, executor) = temp_executor();
        let oversized = std::fs::File::create(dir.path().join("large.sqlite")).unwrap();
        oversized.set_len(33 * 1024 * 1024).unwrap();
        assert!(
            astra_tools::workspace_observation::WorkspaceFingerprint::capture(dir.path()).is_none(),
            "setup must exceed the bounded non-Git workspace fingerprint"
        );

        let write = executor
            .execute_with_metadata(
                "write_file",
                &serde_json::json!({"path": "answer.txt", "content": "before\n"}),
            )
            .await;
        assert_typed_workspace_mutation_receipt(&write);
        let journal_checkpoint = executor.file_journal_checkpoint();
        let target_mtime = std::fs::metadata(dir.path().join("answer.txt"))
            .expect("target metadata")
            .modified()
            .expect("mtime");
        let no_op = executor
            .execute_with_invocation_metadata(
                "write_file",
                &serde_json::json!({"path": "answer.txt", "content": "before\n"}),
                invocation("write-answer-noop"),
            )
            .await;
        assert!(
            !no_op.is_error,
            "idempotent write should succeed: {no_op:?}"
        );
        let no_op_receipt = no_op
            .tool_result_fields
            .as_ref()
            .and_then(|fields| fields.get(astra_tools::workspace_observation::RECEIPT_FIELD))
            .expect("owner-bound convergence receipt");
        assert!(
            astra_tools::workspace_observation::is_typed_workspace_desired_state_convergence_receipt(
                no_op_receipt,
            ),
            "an idempotent write must emit only typed convergence evidence: {no_op:?}"
        );
        assert!(
            !astra_tools::workspace_observation::is_typed_workspace_tool_receipt(no_op_receipt),
            "an idempotent write must not satisfy a changed-receipt contract: {no_op:?}"
        );
        assert_eq!(
            executor.file_journal_checkpoint(),
            journal_checkpoint,
            "an idempotent write must not add an undo journal entry"
        );
        assert_eq!(
            std::fs::metadata(dir.path().join("answer.txt"))
                .expect("target metadata")
                .modified()
                .expect("mtime"),
            target_mtime,
            "an idempotent write must not rewrite the target"
        );

        // Simulate an opaque Bash/user process creating the exact desired
        // file: write_file must compare under its owner lease before requiring
        // a prior typed read, then only a later same-authority full read may
        // produce the strong snapshot.
        std::fs::write(dir.path().join("opaque.txt"), "already\n").expect("opaque target");
        let opaque_noop = executor
            .execute_with_invocation_metadata(
                "write_file",
                &serde_json::json!({"path": "opaque.txt", "content": "already\n"}),
                invocation("write-opaque"),
            )
            .await;
        let opaque_receipt = opaque_noop
            .tool_result_fields
            .as_ref()
            .and_then(|fields| fields.get(astra_tools::workspace_observation::RECEIPT_FIELD))
            .expect("opaque-created exact target convergence receipt");
        assert!(
            astra_tools::workspace_observation::is_typed_workspace_desired_state_convergence_receipt(
                opaque_receipt
            )
        );
        let partial = executor
            .execute_with_invocation_metadata(
                "read_file",
                &serde_json::json!({"path": "opaque.txt", "start_line": 1, "end_line": 1}),
                invocation("partial-opaque"),
            )
            .await;
        assert!(
            partial
                .tool_result_fields
                .as_ref()
                .and_then(|fields| fields
                    .get(astra_tools::workspace_observation::OBSERVATION_RECEIPT_FIELD))
                .and_then(astra_tools::workspace_observation::typed_workspace_observation_evidence)
                .is_none()
        );
        let full = executor
            .execute_with_invocation_metadata(
                "read_file",
                &serde_json::json!({"path": "opaque.txt"}),
                invocation("read-opaque"),
            )
            .await;
        assert!(
            full.tool_result_fields
                .as_ref()
                .and_then(|fields| fields
                    .get(astra_tools::workspace_observation::OBSERVATION_RECEIPT_FIELD))
                .and_then(astra_tools::workspace_observation::typed_workspace_observation_evidence)
                .is_some(),
            "same-authority full read must carry strong snapshot: {full:?}"
        );

        std::fs::write(dir.path().join("anonymous.txt"), "anonymous\n").expect("anonymous target");
        let anonymous = executor
            .execute_with_metadata(
                "write_file",
                &serde_json::json!({"path": "anonymous.txt", "content": "anonymous\n"}),
            )
            .await;
        assert!(
            anonymous.is_error,
            "missing invocation identity must fail closed"
        );
        assert!(
            anonymous
                .tool_result_fields
                .as_ref()
                .and_then(|fields| fields.get(astra_tools::workspace_observation::RECEIPT_FIELD))
                .is_none(),
            "an anonymous no-op must not publish unobservable convergence authority"
        );
        assert!(
            anonymous
                .output
                .contains("no completion receipt was issued")
        );

        let replace = executor
            .execute_with_metadata(
                "str_replace",
                &serde_json::json!({
                    "path": "answer.txt",
                    "old_str": "before",
                    "new_str": "after"
                }),
            )
            .await;
        assert_typed_workspace_mutation_receipt(&replace);

        let delete = executor
            .execute_with_metadata(
                "write_file",
                &serde_json::json!({"path": "answer.txt", "delete": true}),
            )
            .await;
        assert_typed_workspace_mutation_receipt(&delete);
        assert!(!dir.path().join("answer.txt").exists());
    }

    #[tokio::test]
    async fn allowed_absolute_noop_write_does_not_recheck_with_workspace_only_resolver() {
        let (project, executor) = temp_executor();
        let external = tempfile::tempdir_in("/var/tmp").expect("allowed external directory");
        let target = external.path().join("post-receive");
        let content = "#!/bin/sh\nexit 0\n";
        std::fs::write(&target, content).expect("target");

        let result = executor
            .execute_with_invocation_metadata(
                "write_file",
                &serde_json::json!({
                    "path": target.to_string_lossy(),
                    "content": content,
                }),
                astra_tools::tool_engine::ToolInvocationMetadata {
                    admission_deadline: None,
                    observation_deadline: None,
                    foreground_wait_epoch: None,
                    run_id: Some("run-external-noop"),
                    turn_chain_id: Some("turn-external-noop"),
                    tool_call_id: Some("call-external-noop"),
                    admission_source: None,
                    expected_control_epoch: None,
                    command_timeout_cap_ms: None,
                    delegation_model_admission: None,
                },
            )
            .await;

        assert!(
            !result.is_error,
            "an explicitly allowed absolute no-op must not fail its typed writer check: {result:?}"
        );
        assert!(
            result.output.contains("already_desired"),
            "the owner should report the idempotent outcome: {result:?}"
        );
        assert!(project.path().exists());
    }

    #[tokio::test]
    async fn structured_writer_failure_cannot_mint_a_mutation_receipt() {
        let (dir, executor) = temp_executor();
        let outcome = executor
            .execute_with_metadata("write_file", &serde_json::json!({"path": "answer.txt"}))
            .await;

        assert!(outcome.is_error, "invalid writer must fail: {outcome:?}");
        assert!(
            outcome
                .tool_result_fields
                .as_ref()
                .and_then(|fields| {
                    fields.get(astra_tools::workspace_observation::RECEIPT_FIELD)
                })
                .is_none(),
            "a rejected writer must not carry mutation authority: {outcome:?}"
        );
        assert!(!dir.path().join("answer.txt").exists());
    }

    #[tokio::test]
    async fn same_file_batch_replace_keeps_owner_side_mutation_receipt() {
        let (dir, executor) = temp_executor();
        std::fs::write(dir.path().join("answer.txt"), "alpha\nbeta\n").unwrap();
        let read = executor
            .execute_with_metadata("read_file", &serde_json::json!({"path": "answer.txt"}))
            .await;
        assert!(!read.is_error, "precondition read failed: {read:?}");

        let outcome = executor
            .execute_with_metadata(
                "str_replace",
                &serde_json::json!({
                    "path": "answer.txt",
                    "edits": [
                        {"old_str": "alpha", "new_str": "first"},
                        {"old_str": "beta", "new_str": "second"}
                    ]
                }),
            )
            .await;

        assert_typed_workspace_mutation_receipt(&outcome);
        assert_eq!(
            std::fs::read_to_string(dir.path().join("answer.txt")).unwrap(),
            "first\nsecond\n"
        );
    }

    #[tokio::test]
    async fn same_file_batch_preview_and_rejection_cannot_mint_mutation_receipt() {
        let (dir, executor) = temp_executor();
        std::fs::write(dir.path().join("answer.txt"), "alpha\nbeta\n").unwrap();
        let read = executor
            .execute_with_metadata("read_file", &serde_json::json!({"path": "answer.txt"}))
            .await;
        assert!(!read.is_error, "precondition read failed: {read:?}");

        for args in [
            serde_json::json!({
                "path": "answer.txt",
                "dry_run": true,
                "edits": [{"old_str": "alpha", "new_str": "first"}]
            }),
            serde_json::json!({
                "path": "answer.txt",
                "edits": [
                    {"old_str": "alpha", "new_str": "first"},
                    {"old_str": "missing", "new_str": "second"}
                ]
            }),
        ] {
            let outcome = executor.execute_with_metadata("str_replace", &args).await;
            assert!(
                outcome
                    .tool_result_fields
                    .as_ref()
                    .and_then(|fields| {
                        fields.get(astra_tools::workspace_observation::RECEIPT_FIELD)
                    })
                    .is_none(),
                "preview/rejection cannot carry mutation authority: {outcome:?}"
            );
            assert_eq!(
                std::fs::read_to_string(dir.path().join("answer.txt")).unwrap(),
                "alpha\nbeta\n",
                "same-file batches are atomic and previews are non-mutating"
            );
        }
    }

    #[tokio::test]
    async fn cli_executor_redacts_before_result_transport_and_keeps_edit_capability() {
        let (dir, executor) = temp_executor();
        let path = dir.path().join("settings.txt");
        let raw = "AWS_ACCESS_KEY_ID=AKIAIOSFODNN7EXAMPLE\n";
        std::fs::write(&path, raw).unwrap();

        let read = executor
            .execute("read_file", &serde_json::json!({"path": "settings.txt"}))
            .await;
        assert!(
            !read.contains("AKIAIOSFODNN7EXAMPLE"),
            "raw credential leaked: {read}"
        );
        let marker = read
            .split_once('=')
            .and_then(|(_, value)| value.lines().next())
            .expect("executor should return an edit-capable marker");

        let edit = executor
            .execute(
                "str_replace",
                &serde_json::json!({
                    "path": "settings.txt",
                    "old_str": marker,
                    "new_str": "[configured-access-key]"
                }),
            )
            .await;
        assert!(edit.contains("Replaced successfully"), "{edit}");
        assert_eq!(
            std::fs::read_to_string(path).unwrap(),
            "AWS_ACCESS_KEY_ID=[configured-access-key]\n"
        );
    }

    #[tokio::test]
    async fn cli_executor_redacts_indexed_assignments_and_token_arguments() {
        let (dir, executor) = temp_executor();
        let path = dir.path().join("tool-config.txt");
        let raw = concat!(
            "os.environ[\"AWS_SECRET_ACCESS_KEY\"] = \"D4w8z9wKN1aVeT3BpQj6kIuN7wH8X0M9KfV5OqzF\"\n",
            "tool --token hf_abcdefghijklmnopqrstuvwxyz123456\n",
        );
        std::fs::write(&path, raw).unwrap();

        let read = executor
            .execute("read_file", &serde_json::json!({"path": "tool-config.txt"}))
            .await;
        assert!(!read.contains("D4w8z9wKN1aVeT3BpQj6kIuN7wH8X0M9KfV5OqzF"));
        assert!(!read.contains("hf_abcdefghijklmnopqrstuvwxyz123456"));

        let marker = read
            .find("[REDACTED:C2:")
            .and_then(|start| {
                read[start..]
                    .find(']')
                    .map(|end| &read[start..start + end + 1])
            })
            .expect("indexed secret should have an edit-capable marker")
            .to_string();
        let edit = executor
            .execute(
                "str_replace",
                &serde_json::json!({
                    "path": "tool-config.txt",
                    "old_str": marker,
                    "new_str": "[\"AWS_SECRET_ACCESS_KEY\"] = \"[configured-secret]\""
                }),
            )
            .await;
        assert!(edit.contains("Replaced successfully"), "{edit}");
        let token_marker = read
            .find("[REDACTED:C7:")
            .and_then(|start| {
                read[start..]
                    .find(']')
                    .map(|end| &read[start..start + end + 1])
            })
            .expect("token argument should have an edit-capable marker")
            .to_string();
        let token_edit = executor
            .execute(
                "str_replace",
                &serde_json::json!({
                    "path": "tool-config.txt",
                    "old_str": token_marker,
                    "new_str": "--token [configured-token]"
                }),
            )
            .await;
        assert!(token_edit.contains("Replaced successfully"), "{token_edit}");
        let updated = std::fs::read_to_string(path).unwrap();
        assert!(updated.contains("[configured-secret]"));
        assert!(!updated.contains("D4w8z9wKN1aVeT3BpQj6kIuN7wH8X0M9KfV5OqzF"));
        assert!(!updated.contains("hf_abcdefghijklmnopqrstuvwxyz123456"));
    }

    #[tokio::test]
    async fn cli_grep_retains_current_path_authority() {
        let (root, executor) = temp_executor();
        assert!(
            std::process::Command::new("git")
                .args(["init", "-q"])
                .current_dir(root.path())
                .status()
                .unwrap()
                .success()
        );
        let external = tempfile::tempdir().unwrap();
        std::fs::write(
            external.path().join("evidence.txt"),
            "approved-external-evidence",
        )
        .unwrap();
        let args = serde_json::json!({"path":external.path(), "pattern":"approved-external"});
        let mut restricted = super::SandboxPolicy::for_project(root.path());
        restricted.clear_allowed_paths();
        *executor.sandbox_policy.write().unwrap() = Some(restricted.clone());
        let denied = executor.execute_with_metadata("grep", &args).await;
        let denial = denied.tool_result_fields.as_ref().expect("denial facts");
        assert!(denied.is_error, "{denied:?}");
        assert!(crate::sandbox_retry::is_sandbox_denied_result(
            &denied.output,
            Some(denial)
        ));
        assert_eq!(
            denial["error_kind"],
            crate::sandbox_retry::SANDBOX_DENIED_ERROR_KIND
        );
        assert_eq!(denial["execution_fact"], "not_executed");
        assert_eq!(denial["execution_started"], false);
        executor
            .expand_sandbox_path(external.path().canonicalize().unwrap())
            .unwrap();
        let approved = executor.execute_with_metadata("grep", &args).await;
        assert!(
            !approved.is_error && approved.output.contains("approved-external-evidence"),
            "{approved:?}"
        );
        assert!(approved.tool_result_fields.as_ref().is_none_or(|fields| {
            !fields.contains_key(astra_tools::workspace_observation::OBSERVED_FIELD)
        }));
        *executor.sandbox_policy.write().unwrap() = Some(restricted);
        assert!(executor.execute_with_metadata("grep", &args).await.is_error);
        *executor.sandbox_policy.write().unwrap() = None;
        assert!(!executor.execute_with_metadata("grep", &args).await.is_error);
        assert_eq!(executor.default_executor.workspace_root(), root.path());

        let sensitive = root.path().join(".ssh/id_rsa");
        std::fs::create_dir_all(sensitive.parent().unwrap()).unwrap();
        std::fs::write(&sensitive, "never-readable-evidence").unwrap();
        *executor.sandbox_policy.write().unwrap() =
            Some(super::SandboxPolicy::permissive(root.path()));
        let denied = executor
            .execute_with_metadata(
                "grep",
                &serde_json::json!({"path":sensitive, "pattern":"evidence"}),
            )
            .await;
        assert!(
            denied.is_error && !denied.output.contains("never-readable-evidence"),
            "{denied:?}"
        );
    }

    #[tokio::test]
    async fn cli_grep_uses_shared_options_and_terminal_facts() {
        let (root, executor) = temp_executor();
        std::fs::write(
            root.path().join("sample.rs"),
            "a.b:first\naXb:wrong\na.b:second\na.b:third\n",
        )
        .unwrap();
        let result = executor.execute_with_metadata("grep", &serde_json::json!({"pattern":"a.b", "fixed_strings":true, "include":"*.rs", "offset":1, "head_limit":1})).await;
        assert!(
            !result.is_error && result.output.contains("a.b:second"),
            "{result:?}"
        );
        assert!(!result.output.contains("aXb:wrong") && !result.output.contains("a.b:third"));
        assert_eq!(
            result.tool_result_fields.unwrap()["exit_semantics"],
            "success"
        );
        let empty = executor
            .execute_with_metadata("grep", &serde_json::json!({"pattern":"absent"}))
            .await;
        assert!(!empty.is_error, "{empty:?}");
        assert_eq!(
            empty.tool_result_fields.unwrap()["exit_semantics"],
            "empty_result"
        );
        let token = tokio_util::sync::CancellationToken::new();
        token.cancel();
        let cancelled = executor
            .execute_with_metadata_cancelable(
                "grep",
                &serde_json::json!({"pattern":"a.b"}),
                Some(&token),
            )
            .await;
        assert!(cancelled.is_error, "{cancelled:?}");
        assert_eq!(cancelled.tool_result_fields.unwrap()["cancelled"], true);
    }

    #[cfg(unix)]
    #[tokio::test]
    #[ignore = "requires working rg: FIFO targets are not regular-file fallback candidates"]
    async fn cli_grep_cancels_after_the_backend_opens_its_target() {
        use std::os::unix::fs::OpenOptionsExt;
        let (root, executor) = temp_executor();
        let fifo = root.path().join("input");
        assert!(
            std::process::Command::new("mkfifo")
                .arg(&fifo)
                .status()
                .unwrap()
                .success()
        );
        let token = tokio_util::sync::CancellationToken::new();
        let caller = token.clone();
        let running = tokio::spawn(async move {
            executor
                .execute_with_metadata_cancelable(
                    "grep",
                    &serde_json::json!({"pattern":"needle", "path":"input"}),
                    Some(&caller),
                )
                .await
        });
        let reader_opened = tokio::time::timeout(std::time::Duration::from_secs(3), async {
            loop {
                match std::fs::OpenOptions::new()
                    .write(true)
                    .custom_flags(libc::O_NONBLOCK)
                    .open(&fifo)
                {
                    Ok(writer) => break writer,
                    Err(error) if error.raw_os_error() == Some(libc::ENXIO) => {
                        tokio::time::sleep(std::time::Duration::from_millis(10)).await
                    }
                    Err(error) => panic!("cannot open test FIFO: {error}"),
                }
            }
        })
        .await;
        // Keep the writer alive: only cancellation can release the blocked search.
        token.cancel();
        let result = tokio::time::timeout(std::time::Duration::from_secs(3), running)
            .await
            .unwrap()
            .unwrap();
        assert!(reader_opened.is_ok(), "the search never opened its target");
        assert!(result.is_error, "{result:?}");
        assert_eq!(
            result.tool_result_fields.unwrap()["exit_semantics"],
            "cancelled"
        );
    }

    #[tokio::test]
    async fn cli_grep_retains_pressure_scaled_output_budget() {
        let (root, executor) = temp_executor();
        let content = (0..200)
            .map(|index| format!("needle:{index}:abcdefghijklmnopqrstuvwxyz0123456789\n"))
            .collect::<String>();
        std::fs::write(root.path().join("evidence.txt"), content).unwrap();
        executor.set_budget_pressure(1.0);
        let result = executor
            .execute_with_metadata(
                "grep",
                &serde_json::json!({"pattern":"needle", "head_limit":0}),
            )
            .await;
        assert!(!result.is_error, "{result:?}");
        assert!(result.output.len() < 4000, "pressure budget ignored");
        assert!(result.output.contains("truncated"));
    }

    #[tokio::test]
    async fn cli_glob_uses_shared_complete_match_authority() {
        let (dir, executor) = temp_executor();
        std::fs::write(dir.path().join("Makefile"), "test:\n").unwrap();
        let unrelated = dir.path().join(".fixtures");
        std::fs::create_dir(&unrelated).unwrap();
        for index in 0..1_100 {
            std::fs::write(unrelated.join(format!("candidate-{index:04}.txt")), "").unwrap();
        }

        for pattern in ["Makefile", "**/Makefile*", "{Makefile,README*.md}"] {
            let result = astra_tools::ToolExecutor::execute_with_metadata(
                &executor,
                "glob",
                &serde_json::json!({"path": ".", "pattern": pattern}),
            )
            .await;
            assert!(!result.is_error, "pattern={pattern}: {result:?}");
            assert!(
                result.output.lines().any(|line| line == "Makefile"),
                "pattern={pattern}: {}",
                result.output
            );
        }
    }

    #[tokio::test]
    async fn cli_boundary_preserves_invalid_argument_failure_evidence() {
        let (_dir, executor) = temp_executor();
        let result = astra_tools::ToolExecutor::execute_with_metadata(
            &executor,
            "memory",
            &serde_json::json!({"action": "forget", "memory_id": "m1"}),
        )
        .await;

        assert!(result.is_error);
        assert_eq!(
            result
                .metadata
                .as_ref()
                .and_then(|metadata| metadata.get("error_kind"))
                .and_then(serde_json::Value::as_str),
            Some(astra_core::ErrorKind::ToolInvalidArgs.as_str())
        );
    }

    #[test]
    fn cli_unstructured_failure_boundary_emits_typed_recovery_contract() {
        let outcome = super::EdgeToolRun::classified_error(
            "Error: web provider is not available".to_string(),
            astra_core::ErrorKind::ToolUnavailable,
        )
        .with_tool_result_fields(Some(serde_json::Map::from_iter([(
            "work_state".to_string(),
            serde_json::json!("unchanged"),
        )])))
        .into_outcome();

        assert!(outcome.is_error);
        let fields = outcome
            .tool_result_fields
            .expect("unstructured failures must carry typed metadata");
        assert_eq!(fields["error_kind"], "tool_unavailable");
        assert_eq!(
            fields["recovery_evidence"]["cause"],
            "capability_unavailable"
        );
        assert_eq!(fields["recovery_evidence"]["retryable"], false);
        assert_eq!(fields["work_state"], "unchanged");
    }

    #[test]
    fn typed_edge_success_keeps_error_shaped_content_as_content() {
        for content in [
            "Error: this is a line read from a file".to_string(),
            r#"{"status":"failed","error":"quoted log record"}"#.to_string(),
            "SANDBOX_DENIED: this prefix came from file content".to_string(),
        ] {
            let outcome = super::EdgeToolRun::ok(content).into_outcome();
            assert!(!outcome.is_error, "content was reclassified: {outcome:?}");
        }
    }

    #[tokio::test]
    async fn cli_env_dispatch_keeps_producer_execution_facts() {
        let executor = test_executor();
        let invalid = executor
            .execute_with_metadata("env", &json!({"operation":"get"}))
            .await;
        assert!(invalid.is_error);
        assert_eq!(
            invalid.tool_result_fields.unwrap()["execution_fact"],
            "not_executed"
        );
        let absent = format!("ASTRA_1260_ABSENT_{}", uuid::Uuid::new_v4().simple());
        let missing = executor
            .execute_with_metadata("env", &json!({"operation":"get", "name":absent}))
            .await;
        assert!(!missing.is_error, "{}", missing.output);
        assert_eq!(
            serde_json::from_str::<Value>(&missing.output).unwrap()["exists"],
            false
        );
    }

    #[tokio::test]
    async fn unrelated_tool_success_keeps_selection_without_automatic_feedback() {
        let server = wiremock::MockServer::start().await;
        let session_id = format!("memory-feedback-{}", uuid::Uuid::new_v4());
        astra_tools::memoria::MemoriaToolGateway::record_recall_for_producer(
            &session_id,
            None,
            "run-1",
            1,
            vec!["memory-1".into()],
        );
        let selection_id = astra_tools::memoria::MemoriaToolGateway::latest_recall(&session_id)
            .unwrap()
            .selection_id();
        let executor = test_executor()
            .with_cloud(server.uri(), "test-token")
            .with_active_session_id(&session_id)
            .with_memory_attribution_id("run-1");
        let result = executor
            .execute_with_metadata("env", &json!({"operation":"list"}))
            .await;
        assert!(!result.is_error);
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(server.received_requests().await.unwrap().is_empty());
        assert_eq!(
            astra_tools::memoria::MemoriaToolGateway::latest_recall(&session_id)
                .unwrap()
                .selection_id(),
            selection_id
        );
        astra_tools::memoria::MemoriaToolGateway::reset_session_process_state(&session_id);
    }

    #[test]
    fn failed_edge_execution_preserves_source_facts_without_reclassifying_them() {
        use serde_json::json;
        let fields = serde_json::Map::from_iter([
            ("exit_code".into(), json!(124)),
            ("exit_semantics".into(), json!("timed_out")),
            ("disposition".into(), json!("executed")),
            ("execution_started".into(), json!(true)),
            ("workspace_mutation_partial".into(), json!(true)),
        ]);
        let outcome = super::EdgeToolRun::error(
            "SANDBOX_DENIED: quoted subprocess failure, not a policy decision".into(),
        )
        .with_tool_result_fields(Some(fields.clone()))
        .into_outcome();
        assert!(outcome.is_error);
        assert_eq!(outcome.tool_result_fields, Some(fields));
    }

    #[test]
    fn cli_shared_tool_schemas_are_runtime_bound_stable_and_deduped() {
        let executor = test_executor();
        let duplicate_schema = function_schema("read_file");
        executor.set_cli_local_provider_schemas(vec![duplicate_schema]);

        let first = astra_tools::ToolExecutor::tool_schemas(&executor);
        let second = astra_tools::ToolExecutor::tool_schemas(&executor);
        assert_eq!(first, second, "shared schema surface must be byte-stable");

        let names = astra_turn_core::tool::schema::tool_names_from_schemas(&first);
        assert!(
            names.contains("read_file"),
            "runtime-bound CLI surface must include core local tools"
        );
        assert_eq!(
            names.contains("run_script"),
            astra_sandbox::process_scope_available(),
            "run_script visibility follows the available process scope"
        );
        assert!(!names.contains("task_board"));
        assert_eq!(
            names
                .iter()
                .filter(|name| name.as_str() == "read_file")
                .count(),
            1,
            "duplicate provider schemas must not create duplicate prompt tools"
        );
    }

    #[cfg(unix)]
    #[test]
    fn cli_edge_bash_exposes_managed_background_contract() {
        let schemas = super::tool_schemas_with_background(true);
        let bash = schemas
            .iter()
            .find(|schema| {
                schema
                    .pointer("/function/name")
                    .and_then(serde_json::Value::as_str)
                    == Some("bash")
            })
            .expect("CLI edge bash schema");
        let properties = bash
            .pointer("/function/parameters/properties")
            .and_then(serde_json::Value::as_object)
            .expect("bash properties");
        for field in ["run_in_background", "ready_check", "background_ttl"] {
            assert_eq!(
                properties.contains_key(field),
                astra_tools::schemas::managed_background_bash_supported()
            );
        }
    }

    #[test]
    fn cli_edge_bash_hides_unsupported_managed_background_contract() {
        let schemas = super::tool_schemas_with_background(false);
        let bash = schemas
            .iter()
            .find(|schema| {
                schema
                    .pointer("/function/name")
                    .and_then(serde_json::Value::as_str)
                    == Some("bash")
            })
            .expect("CLI edge bash schema");
        let properties = bash
            .pointer("/function/parameters/properties")
            .and_then(serde_json::Value::as_object)
            .expect("bash properties");
        assert!(!properties.contains_key("run_in_background"));
        assert!(!properties.contains_key("ready_check"));
        assert!(!properties.contains_key("background_ttl"));
    }

    #[tokio::test]
    async fn cli_executor_rejects_provider_tool_without_explicit_handler() {
        let executor = test_executor();
        let schema = function_schema("custom_provider_probe");
        executor.set_cli_local_provider_schemas(vec![schema.clone()]);
        executor.set_current_visible_tool_schemas(&[schema]);

        let output = executor
            .execute("custom_provider_probe", &serde_json::json!({}))
            .await;

        assert!(
            output.contains("not implemented by the CLI executor"),
            "provider-owned tools without a CLI handler must fail closed: {output}"
        );
        assert!(
            !output.contains("DefaultToolExecutor"),
            "unknown CLI tools must not leak through the shared default executor: {output}"
        );
    }

    #[tokio::test]
    async fn cli_dynamic_provider_schema_rejects_invalid_arguments_before_dispatch() {
        let executor = test_executor();
        let schema = serde_json::json!({
            "type": "function",
            "function": {
                "name": "custom_weather",
                "description": "Get a forecast.",
                "parameters": {
                    "type": "object",
                    "additionalProperties": false,
                    "properties": {"city": {"type": "string"}},
                    "required": ["city"]
                }
            }
        });
        executor.set_cli_local_provider_schemas(vec![schema.clone()]);
        executor.set_current_visible_tool_schemas(std::slice::from_ref(&schema));

        for args in [
            serde_json::json!({}),
            serde_json::json!({"city": 42}),
            serde_json::json!({"city": "Shanghai", "extra": true}),
        ] {
            let expected = astra_tools::schemas::validate_tool_arguments_against_schema(
                "custom_weather",
                &args,
                &schema,
            )
            .unwrap_err()
            .into_tool_result();
            let outcome = executor
                .execute_with_metadata("custom_weather", &args)
                .await;
            assert!(outcome.is_error);
            assert_eq!(outcome.output, expected.output);
            let fields = outcome
                .tool_result_fields
                .expect("schema rejection metadata");
            assert_eq!(fields["execution_fact"], "not_executed");
            assert_eq!(fields["side_effects_maybe"], false);
            assert_eq!(fields["error_kind"], "tool_invalid_args");
        }

        let valid = executor
            .execute("custom_weather", &serde_json::json!({"city": "Shanghai"}))
            .await;
        assert!(
            valid.contains("not implemented by the CLI executor"),
            "only a schema-valid call may reach provider handler dispatch: {valid}"
        );
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn cli_run_script_is_explicit_shared_tool_delegate() {
        if !astra_tools::run_script::python3_available()
            || !astra_sandbox::process_scope_available()
        {
            return;
        }
        let executor = test_executor();
        let output = executor
            .execute(
                "run_script",
                &serde_json::json!({"script": "print('shared-delegate-ok')"}),
            )
            .await;

        assert!(
            output.contains("shared-delegate-ok"),
            "run_script must be handled by its shared contract, got: {output}"
        );
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn run_script_nested_bash_stays_out_of_detach_lane() {
        if !astra_tools::run_script::python3_available()
            || !astra_sandbox::process_scope_available()
        {
            return;
        }
        let (dir, executor) = temp_executor();
        let control = astra_tools::detach::ForegroundWaitControl::default();
        let executor = executor.with_foreground_wait_control(control.clone());
        let future = tokio::spawn(async move {
            executor
                .execute(
                    "run_script",
                    &serde_json::json!({
                        "script": "from astra_tools import bash\nprint(bash('sleep 0.25'))"
                    }),
                )
                .await
        });

        // A nested RPC call must never acquire the top-level live-child
        // handle. If it did, the listener would become active before the
        // script finishes, even without a Ctrl+B signal.
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert!(
            !control.is_active(),
            "run_script RPC Bash must remain foreground-only"
        );
        let result = tokio::time::timeout(std::time::Duration::from_secs(8), future)
            .await
            .expect("nested run_script timeout")
            .expect("nested run_script task");
        assert!(!result.contains("bash_detached"), "{result}");
        assert!(dir.path().exists());
    }

    #[test]
    fn edge_preserves_large_output_until_call_id_aware_persistence() {
        let executor = test_executor();
        let output = "evidence\n".repeat(100_000);

        let rendered = executor.finalize_tool_output(output.clone(), "bash");

        assert_eq!(
            rendered, output,
            "the edge must not replace output before the runtime can bind it to a session and tool call id"
        );
        assert!(
            !rendered.contains("<persisted-output>"),
            "only the call-id-aware runtime persistence layer may emit an artifact handle"
        );
    }

    #[test]
    fn runtime_bound_tool_schemas_fail_closed_for_malformed_and_unbound_tools() {
        let executor = test_executor();
        let plugin_schema =
            serde_json::json!({"type": "function", "function": {"name": "plugin_registered"}});
        let candidate_schemas = || {
            vec![
                serde_json::json!({"type": "function", "function": {"name": "tool_search"}}),
                serde_json::json!({"type": "function", "function": {"name": "ask_user"}}),
                serde_json::json!({"type": "function", "function": {"name": "agent_fanout"}}),
                serde_json::json!({"type": "function", "function": {"name": "not_registered"}}),
                plugin_schema.clone(),
                serde_json::json!({"function": {"name": "missing_type"}}),
                serde_json::json!({"type": "custom", "function": {"name": "custom_shape"}}),
                serde_json::json!({"bad": "schema"}),
            ]
        };

        let filtered = executor.runtime_bound_tool_schemas(candidate_schemas());

        let names = astra_turn_core::tool::schema::tool_names_from_schemas(&filtered);
        assert_eq!(
            names,
            HashSet::from(["tool_search".to_string(), "ask_user".to_string()])
        );

        executor.set_cli_local_provider_schemas(vec![plugin_schema.clone()]);
        let filtered = executor.runtime_bound_tool_schemas(candidate_schemas());
        let names = astra_turn_core::tool::schema::tool_names_from_schemas(&filtered);
        assert_eq!(
            names,
            HashSet::from([
                "tool_search".to_string(),
                "ask_user".to_string(),
                "plugin_registered".to_string()
            ])
        );
    }

    #[test]
    fn runtime_bound_tool_schemas_hide_internal_builtin_helpers() {
        let executor = test_executor();
        let filtered = executor.runtime_bound_tool_schemas(vec![
            function_schema("read_file"),
            function_schema("delete_file"),
            function_schema("multi_edit"),
            function_schema("background_shell"),
            function_schema("git_clone"),
            function_schema("find_definition"),
            function_schema("find_references"),
        ]);

        assert_eq!(
            astra_turn_core::tool::schema::tool_names_from_schemas(&filtered),
            HashSet::from(["read_file".to_string()]),
            "internal helper schemas must not be prompt-visible even when the local runtime can execute their underlying capability"
        );
    }

    #[test]
    fn current_tool_surface_filters_internal_helpers_before_admission() {
        let executor = test_executor();

        executor.set_current_activatable_tool_names(HashSet::from([
            "read_file".to_string(),
            "delete_file".to_string(),
            "multi_edit".to_string(),
        ]));
        assert_eq!(
            executor.current_activatable_tool_names_snapshot(),
            HashSet::from(["read_file".to_string()]),
            "deferred activation must mirror public provider-owned schemas, not internal helper executability"
        );

        executor.set_current_tool_surface(
            &[
                function_schema("read_file"),
                function_schema("delete_file"),
                function_schema("multi_edit"),
            ],
            HashSet::from(["background_shell".to_string()]),
        );
        let surface = executor.current_tool_surface_snapshot("test_visible_surface");
        assert_eq!(
            surface.visible().cloned().unwrap_or_default(),
            HashSet::from(["read_file".to_string()]),
            "manual visible-surface installation must not admit internal helper schemas"
        );
        assert_eq!(
            executor.current_visible_tool_schemas_snapshot(),
            vec![function_schema("read_file")],
            "the executor must retain the exact runtime-bound schema snapshot"
        );
        assert!(
            surface
                .activatable()
                .cloned()
                .unwrap_or_default()
                .is_empty(),
            "manual activatable surface must not retain internal helper names"
        );
    }

    #[test]
    fn cli_runtime_env_admission_allows_local_workspace_tools() {
        let (_dir, executor) = temp_executor();

        for (tool, args) in [
            ("read_file", serde_json::json!({"path": "README.md"})),
            ("bash", serde_json::json!({"command": "pwd"})),
            (
                "git",
                serde_json::json!({"action": "commit", "message": "local change"}),
            ),
        ] {
            assert!(
                executor
                    .runtime_environment_tool_denial(tool, &args)
                    .is_none(),
                "{tool} should be allowed by the CLI local provider runtime-env binding"
            );
        }
    }

    #[test]
    fn cli_runtime_env_admission_requires_mcp_executor() {
        let executor = test_executor();

        let denial = executor
            .runtime_environment_tool_denial("mcp__weather", &serde_json::json!({"city": "NYC"}))
            .expect("MCP tool without runtime binding must be denied");

        assert_eq!(
            denial,
            astra_runtime_env::ToolUnavailableReason::ExecutorUnavailable(
                "mcp_executor_required".to_string()
            )
        );
        assert!(
            !executor.tool_has_runtime_binding("mcp__weather"),
            "MCP schema must stay invisible without MCP provider ownership"
        );
    }

    fn parse_tool_search_output(output: &str) -> serde_json::Value {
        serde_json::from_str(output)
            .unwrap_or_else(|error| panic!("tool_search must return JSON, got {error}: {output}"))
    }

    fn tool_search_match_names(parsed: &serde_json::Value) -> Vec<String> {
        parsed["matches"]
            .as_array()
            .unwrap_or_else(|| panic!("matches must be an array in {parsed}"))
            .iter()
            .map(|entry| {
                entry["name"]
                    .as_str()
                    .unwrap_or_else(|| panic!("match entry must have a string name in {entry}"))
                    .to_string()
            })
            .collect()
    }

    fn tool_search_string_array(parsed: &serde_json::Value, field: &str) -> Vec<String> {
        parsed[field]
            .as_array()
            .unwrap_or_else(|| panic!("{field} must be an array in {parsed}"))
            .iter()
            .map(|entry| {
                entry
                    .as_str()
                    .unwrap_or_else(|| panic!("{field} entries must be strings in {parsed}"))
                    .to_string()
            })
            .collect()
    }

    #[tokio::test]
    async fn enter_plan_mode_without_goal_uses_default_label() {
        let (_dir, executor) = temp_executor();
        let output = executor
            .execute("enter_plan_mode", &serde_json::json!({}))
            .await;
        assert!(
            !output.contains("missing required parameter"),
            "goal is optional in the public schema and must not fail empty-args calls: {output}"
        );
        assert!(
            output.contains("Entered plan mode") && output.contains("(pending)"),
            "missing goal should enter local plan mode with the default label: {output}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn bash_execute_does_not_block_runtime_worker() {
        let (_dir, executor) = temp_executor();
        let start = std::time::Instant::now();

        let args = serde_json::json!({
            "command": "sleep 0.2; echo done",
            "timeout": 1.0
        });
        let bash = executor.execute("bash", &args);
        let spinner_tick = async {
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            std::time::Instant::now()
        };

        let (output, ticked_at) = tokio::join!(bash, spinner_tick);
        let tick_latency = ticked_at.duration_since(start);
        assert!(
            tick_latency < std::time::Duration::from_millis(100),
            "bash execution blocked the runtime worker for {tick_latency:?}"
        );
        assert!(output.contains("done"), "unexpected bash output: {output}");
    }

    // ── tool_search dispatch: CLI must route to its local catalog ──────
    //
    // Before this fix: `execute()` had no `"tool_search"` arm, so
    // `default_executor.execute("tool_search")` was called. That uses
    // the default executor's built-in dispatch instead of the CLI's
    // local-tool catalog + plugin schemas. That broke deferred activation
    // for plugin tools on CLI.

    #[tokio::test]
    async fn task_output_projects_fanout_group_when_registry_does_not_answer() {
        let spawner = test_spawner();
        let ctx = fanout_test_context(spawner.clone());
        let parent = ctx.fanout_admission.clone();
        let executor = test_executor().with_spawn_context(ctx);

        let completed = executor
            .execute(
                "agent_fanout",
                &serde_json::json!({
                    "action": "start",
                    "group_id": "review-fanout",
                    "title": "Review --token \"fanout-test-secret-987654321\"",
                    "target_count": 1,
                    "slots": [{
                        "id": "review",
                        "description": "Review one area",
                        "prompt": "Return a short result."
                    }]
                }),
            )
            .await;
        let completed_value: serde_json::Value = serde_json::from_str(&completed).unwrap();
        assert!(!completed.contains("fanout-test-secret-987654321"));
        assert_eq!(completed_value["status"], "started", "{completed}");
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            spawner.wait_for_direct_children(&parent),
        )
        .await
        .expect("fanout children must settle before reading terminal output");
        let group = spawner
            .fanout_group_for_parent_run_and_id("run-parent", "review-fanout")
            .await
            .expect("parent-owned fanout");
        assert_eq!(group.summary().completed, 1);
        assert_eq!(group.summary().active, 0);

        let mut result_fields = None;
        let result = executor
            .task_output_with_fields(
                &serde_json::json!({
                    "task_id": "review-fanout",
                    "timeout_ms": 5
                }),
                &mut result_fields,
                None,
                None,
            )
            .await;

        let projected: Value = serde_json::from_str(&result).unwrap();
        assert_eq!(projected["kind"], "agent fanout");
        assert_eq!(projected["task_id"], "review-fanout");
        let public_output = executor
            .execute(
                "task_output",
                &serde_json::json!({"task_id": "review-fanout"}),
            )
            .await;
        assert!(
            !public_output.contains("fanout-test-secret-987654321"),
            "quoted credentials must be redacted before both JSON encodings: {public_output}"
        );
        assert!(result.contains("agent_fanout_group"), "{result}");
        assert!(
            result.contains("agent_fanout(action='get_results'"),
            "{result}"
        );
        assert!(
            !result.contains("Background task registry did not respond"),
            "{result}"
        );
        let observation = result_fields
            .as_ref()
            .and_then(WorkUnitObservation::from_fields)
            .expect("fanout task_output must feed the canonical work tracker");
        assert_eq!(observation.id, "review-fanout");
        assert_eq!(observation.kind, "agent_fanout");
        assert_eq!(observation.status, WorkUnitStatus::Completed);

        let group = executor
            .spawn_context
            .as_ref()
            .unwrap()
            .spawner
            .list_fanout_groups()
            .await
            .into_iter()
            .find(|group| group.group_id == "review-fanout")
            .unwrap();
        let child_id = group.slots[0]
            .agent_id
            .as_deref()
            .expect("accepted fanout slot has an agent id");
        let mut alias_fields = None;
        let alias_result = executor
            .task_output_with_fields(
                &serde_json::json!({ "task_id": child_id }),
                &mut alias_fields,
                None,
                None,
            )
            .await;
        let alias_projected: Value = serde_json::from_str(&alias_result).unwrap();
        assert_eq!(alias_projected["kind"], "agent fanout");
        assert_eq!(alias_projected["task_id"], "review-fanout");
        let alias_observation = alias_fields
            .as_ref()
            .and_then(WorkUnitObservation::from_fields)
            .expect("child aliases must resolve to the parent fanout observation");
        assert_eq!(alias_observation.id, "review-fanout");
        assert_eq!(
            alias_fields.as_ref().unwrap()["requested_task_output_id"],
            child_id
        );
    }

    #[tokio::test]
    async fn task_output_recovers_terminal_fanout_from_journal_without_runtime_binding() {
        let tmp = tempfile::TempDir::new().unwrap();
        let _guard = astra_services::session_journal::JournalDirGuard::new(tmp.path());
        let session_id = "journal-fanout-recovery";
        let writer = astra_services::session_journal::JournalWriter::new(session_id).unwrap();
        let fanout_slot = serde_json::json!({
            "group_id": "review-fanout",
            "target_count": 1,
            "slot_index": 0,
            "slot_id": "review"
        });
        writer
            .append(
                &astra_services::session_journal::JournalEvent::agent_spawned_with_fanout(
                    Some(session_id),
                    "reviewer",
                    "child-run",
                    "parent-run",
                    "general-purpose",
                    "Review the change",
                    None,
                    false,
                    Some(&fanout_slot),
                    None,
                ),
            )
            .unwrap();
        writer
            .append(
                &astra_services::session_journal::JournalEvent::agent_terminated(
                    Some(session_id),
                    "reviewer",
                    "child-run",
                    "general-purpose",
                    "cancelled",
                    Some("user requested stop"),
                    None,
                    0,
                    0,
                    0,
                    10,
                    None,
                ),
            )
            .unwrap();

        let executor = test_executor().with_active_session_id(session_id);
        let output = executor
            .task_output(&serde_json::json!({"task_id": "review-fanout"}))
            .await;
        assert!(output.contains("session_journal"), "{output}");
        assert!(output.contains("review-fanout"), "{output}");
        assert!(output.contains("cancelled"), "{output}");
        assert!(
            !output.contains("Background task unavailable"),
            "a durable group must not pretend it needs the vanished runtime binding: {output}"
        );

        let recovered = executor
            .execute(
                "agent_fanout",
                &serde_json::json!({"action": "get_results", "group_id": "review-fanout"}),
            )
            .await;
        assert!(recovered.contains("session_journal"), "{recovered}");
        assert!(
            !recovered.contains("multi-agent runtime is not connected"),
            "durable get_results must not be rejected after the parent turn: {recovered}"
        );
    }

    #[tokio::test]
    async fn repeated_live_child_reads_resolve_to_the_running_fanout_group() {
        let release = Arc::new(tokio::sync::Semaphore::new(0));
        let spawner = gated_test_spawner(release.clone());
        let executor =
            Arc::new(test_executor().with_spawn_context(fanout_test_context(spawner.clone())));
        let launch_executor = executor.clone();
        let launch = tokio::spawn(async move {
            launch_executor
                .execute(
                    "agent_fanout",
                    &serde_json::json!({
                        "action": "start",
                        "group_id": "live-review-fanout",
                        "target_count": 3,
                        "slots": [
                            {"id": "one", "description": "Review one", "prompt": "one"},
                            {"id": "two", "description": "Review two", "prompt": "two"},
                            {"id": "three", "description": "Review three", "prompt": "three"}
                        ]
                    }),
                )
                .await
        });

        let launched = tokio::time::timeout(std::time::Duration::from_secs(2), launch)
            .await
            .expect("fanout admission must return without waiting for child completion")
            .expect("fanout launch task");
        let launched: serde_json::Value =
            serde_json::from_str(&launched).expect("fanout launch JSON");
        assert_eq!(launched["status"], "started", "{launched}");
        let group = spawner
            .fanout_group_for_parent_run_and_id("run-parent", "live-review-fanout")
            .await
            .expect("launch must publish the parent-owned fanout");
        assert_eq!(group.summary().active, 3);
        let child_id = group
            .slots
            .iter()
            .find_map(|slot| slot.agent_id.clone())
            .expect("launch must publish a live child identity");

        for _ in 0..2 {
            let mut fields = None;
            let output = executor
                .task_output_with_fields(
                    &serde_json::json!({"task_id": &child_id}),
                    &mut fields,
                    None,
                    None,
                )
                .await;
            let snapshot: serde_json::Value = serde_json::from_str(&output)
                .expect("a live child must return a structured fanout snapshot");
            assert_eq!(snapshot["ok"], true, "{snapshot}");
            assert_eq!(snapshot["kind"], "agent fanout", "{snapshot}");
            assert_eq!(snapshot["task_id"], "live-review-fanout", "{snapshot}");
            assert_eq!(snapshot["status"], "running", "{snapshot}");
            let observation = fields
                .as_ref()
                .and_then(WorkUnitObservation::from_fields)
                .expect("live child alias must publish canonical group truth");
            assert_eq!(observation.id, "live-review-fanout");
            assert_eq!(observation.status, WorkUnitStatus::Running);
        }

        let unsupported = executor
            .execute(
                "task_output",
                &serde_json::json!({"task_id":"live-review-fanout","block":true,"wake_on_output":true}),
            )
            .await;
        assert!(unsupported.contains("invalid_argument"), "{unsupported}");

        release.add_permits(3);
        let parent = spawner.fanout_parent("run-parent");
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            spawner.wait_for_direct_children(&parent),
        )
        .await
        .expect("released children must actually complete");
        let group = spawner
            .fanout_group_for_parent_run_and_id("run-parent", "live-review-fanout")
            .await
            .expect("parent-owned fanout");
        assert_eq!(group.summary().completed, 3);
        assert_eq!(group.summary().active, 0);
    }

    #[tokio::test]
    async fn bound_agent_spawn_executes_through_runtime_context() {
        let spawner = test_spawner();
        let ctx = fanout_test_context(spawner.clone());
        let executor = test_executor().with_spawn_context(ctx);

        let result = executor
            .execute(
                "agent",
                &serde_json::json!({
                    "action": "spawn",
                    "description": "Review one area",
                    "prompt": "Return a short result.",
                    "agent_type": "general-purpose"
                }),
            )
            .await;
        let parsed: serde_json::Value =
            serde_json::from_str(&result).expect("agent spawn result must be structured JSON");

        assert_eq!(parsed["status"], "launched", "{result}");
        assert!(
            parsed["run_id"]
                .as_str()
                .is_some_and(|run_id| !run_id.is_empty()),
            "{result}"
        );
        assert!(
            parsed["agent_id"]
                .as_str()
                .is_some_and(|agent_id| !agent_id.is_empty()),
            "{result}"
        );
        assert!(
            !result.contains("multi-agent runtime is not connected"),
            "bound spawn context must not be treated as missing: {result}"
        );
        let status = spawner
            .wait_for_agent(
                parsed["agent_id"].as_str().unwrap(),
                std::time::Duration::from_secs(2),
            )
            .await
            .expect("launched child must complete");
        assert!(
            matches!(status, astra_runtime::orchestration::AgentStatus::Completed { result, .. } if result == "child result")
        );
    }

    #[tokio::test]
    async fn task_output_waits_for_the_actual_local_agent_outcome() {
        let release = Arc::new(tokio::sync::Semaphore::new(0));
        let spawner = gated_test_spawner(release.clone());
        let executor =
            Arc::new(test_executor().with_spawn_context(fanout_test_context(spawner.clone())));
        let launched = executor
            .execute(
                "agent",
                &serde_json::json!({"action":"spawn", "description":"Review", "prompt":"Review"}),
            )
            .await;
        let launched: serde_json::Value = serde_json::from_str(&launched).unwrap();
        let id = launched["agent_id"].as_str().unwrap();
        let timed_out = executor
            .execute_with_metadata(
                "task_output",
                &serde_json::json!({"task_id":id,"block":true,"timeout_ms":10}),
            )
            .await;
        assert_eq!(
            timed_out
                .tool_result_fields
                .as_ref()
                .and_then(|fields| fields.get("wait_result"))
                .and_then(Value::as_str),
            Some("timeout"),
            "{}",
            timed_out.output,
        );
        assert!(
            matches!(
                spawner.wait_for_agent_outcome(id, Duration::ZERO).await,
                astra_runtime::orchestration::WaitForAgentOutcome::TimedOut
            ),
            "an observation timeout must leave the held child available"
        );

        let wait_args = serde_json::json!({"task_id":id,"block":true,"timeout_ms":2000});
        let wait = executor.execute("task_output", &wait_args);
        tokio::pin!(wait);
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                assert!(
                    futures_util::poll!(wait.as_mut()).is_pending(),
                    "the held child has no outcome yet"
                );
                if executor.foreground_wait_control.is_active() {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the observer registers before releasing the child");
        release.add_permits(1);
        let completed = wait.await;
        assert!(completed.contains("child result"), "{completed}");
        assert!(!completed.contains("Wait timed out"), "{completed}");
        let already_done = executor
            .execute(
                "task_output",
                &serde_json::json!({"task_id":id,"block":true,"timeout_ms":2000}),
            )
            .await;
        assert!(already_done.contains("child result"), "{already_done}");

        let unknown = executor
            .execute(
                "task_output",
                &serde_json::json!({"task_id":"unknown-task","block":true,"timeout_ms":2000}),
            )
            .await;
        assert!(unknown.contains("not_found"), "{unknown}");
    }

    #[tokio::test]
    async fn task_list_bg_surfaces_recoverable_fanout_results_without_background_runner() {
        let spawner = test_spawner();
        let ctx = fanout_test_context(spawner.clone());
        let parent = ctx.fanout_admission.clone();
        let executor = test_executor().with_spawn_context(ctx);

        let completed = executor
            .execute(
                "agent_fanout",
                &serde_json::json!({
                    "action": "start",
                    "group_id": "review-fanout",
                    "title": "Review --token \"fanout-test-secret-987654321\"",
                    "target_count": 1,
                    "slots": [{
                        "id": "review",
                        "description": "Review one area",
                        "prompt": "Return a short result."
                    }]
                }),
            )
            .await;
        let completed_value: serde_json::Value = serde_json::from_str(&completed).unwrap();
        assert_eq!(completed_value["status"], "started", "{completed}");
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            spawner.wait_for_direct_children(&parent),
        )
        .await
        .expect("fanout children must settle before listing recoverable results");
        let group = spawner
            .fanout_group_for_parent_run_and_id("run-parent", "review-fanout")
            .await
            .expect("parent-owned fanout");
        assert_eq!(group.summary().completed, 1);
        assert_eq!(group.summary().active, 0);

        let result = executor.task_list_bg().await;
        assert!(!result.contains("fanout-test-secret-987654321"));

        assert!(result.contains("<background_tasks count=\"1\""), "{result}");
        assert!(result.contains("<agent_fanouts count=\"1\""), "{result}");
        assert!(result.contains("id=\"review-fanout\""), "{result}");
        assert!(
            result.contains(
                "agent_fanout(action=&apos;get_results&apos;, group_id=&apos;review-fanout&apos;)"
            ),
            "{result}"
        );
        assert!(
            result.contains("task_output(task_id=&apos;review-fanout&apos;)"),
            "{result}"
        );
        assert!(
            result.contains("Do not rerun solely because background_tasks count is zero."),
            "{result}"
        );
        assert!(
            !result.contains("Background task unavailable"),
            "recoverable fanout results are a valid task_list surface even without a shell background runner: {result}"
        );
    }

    #[tokio::test]
    async fn task_output_pattern_rejects_cursor_or_wait_combinations() {
        let executor = test_executor();
        for args in [
            serde_json::json!({
                "task_id": "bg-shell-1",
                "pattern": "failure",
                "offset": 0
            }),
            serde_json::json!({
                "task_id": "bg-shell-1",
                "pattern": "failure",
                "block": true
            }),
        ] {
            let output = executor.task_output(&args).await;
            let result = parse_control_result(&output);
            assert_eq!(result["status"], "invalid_argument", "{output}");
            assert_eq!(
                result["error"], "pattern cannot be combined with block or offset",
                "{output}"
            );
        }
    }

    #[tokio::test]
    async fn task_output_pattern_rejects_multiline_literal() {
        let executor = test_executor();
        let output = executor
            .task_output(&serde_json::json!({
                "task_id": "bg-shell-1",
                "pattern": "failure\npanic"
            }))
            .await;
        let result = parse_control_result(&output);
        assert_eq!(result["status"], "invalid_argument", "{output}");
        assert_eq!(result["error"], "pattern must be a single line", "{output}");
    }

    #[tokio::test]
    async fn task_output_empty_id_names_required_task_id() {
        let executor = test_executor();
        let output = executor
            .task_output(&serde_json::json!({"task_id": "   ", "block": false}))
            .await;
        let result = parse_control_result(&output);
        assert_eq!(result["status"], "invalid_argument", "{output}");
        assert_eq!(result["error"], "Task id is required", "{output}");
        assert!(cli_tool_output_is_error(&output), "{output}");
    }

    #[tokio::test]
    async fn task_stop_empty_id_names_required_task_id() {
        let executor = test_executor();
        let output = executor
            .task_kill_bg(&serde_json::json!({"task_id": "   "}))
            .await;
        let result = parse_control_result(&output);
        assert_eq!(result["status"], "invalid_argument", "{output}");
        assert_eq!(result["error"], "Task id is required", "{output}");
        assert!(cli_tool_output_is_error(&output), "{output}");
    }

    #[tokio::test]
    async fn task_output_non_string_id_names_expected_shape() {
        let executor = test_executor();
        let output = executor
            .task_output(&serde_json::json!({"task_id": 123, "block": false}))
            .await;
        let result = parse_control_result(&output);
        assert_eq!(result["status"], "invalid_argument", "{output}");
        assert_eq!(result["error"], "task_id must be a non-empty string");
    }

    #[tokio::test]
    async fn task_stop_non_string_id_names_expected_shape() {
        let executor = test_executor();
        let output = executor
            .task_kill_bg(&serde_json::json!({"task_id": 123}))
            .await;
        let result = parse_control_result(&output);
        assert_eq!(result["status"], "invalid_argument", "{output}");
        assert_eq!(result["error"], "task_id must be a non-empty string");
    }

    fn bg_snapshot(
        end_offset: u64,
        total_bytes: u64,
        total_lines: u64,
        status: &str,
        output: &str,
    ) -> BgTaskOutputSnapshot {
        BgTaskOutputSnapshot {
            kind: "shell".to_string(),
            title: Some("cargo test".to_string()),
            output: output.to_string(),
            end_offset,
            total_bytes,
            total_lines,
            status: BgTaskOutputStatus::parse(status).expect("test status must be known"),
            output_ref: "stdout: /tmp/bg-shell-1.stdout · stderr: /tmp/bg-shell-1.stderr"
                .to_string(),
            output_revision: None,
            output_complete: None,
        }
    }

    #[test]
    fn background_task_output_status_has_one_wait_and_terminal_policy() {
        assert!(BgTaskOutputStatus::Interrupted.is_terminal());
        assert!(BgTaskOutputStatus::Interrupted.requires_attention_or_terminal_wake());
        assert!(BgTaskOutputStatus::Unavailable.is_terminal());
        assert!(BgTaskOutputStatus::Unavailable.requires_attention_or_terminal_wake());
        assert!(!BgTaskOutputStatus::WaitingForInput.is_terminal());
        assert!(BgTaskOutputStatus::WaitingForInput.requires_attention_or_terminal_wake());
        assert!(!BgTaskOutputStatus::Running.requires_attention_or_terminal_wake());
        assert_eq!(BgTaskOutputStatus::parse("unexpected"), None);
    }

    #[test]
    fn task_output_separates_agent_title_output_and_terminal_status() {
        let mut snapshot = bg_snapshot(6, 6, 1, "failed", "actual");
        snapshot.kind = "local agent".into();
        snapshot.title = Some("terminal true · completed\nINTERACTIVE_OK".into());
        let result: Value = serde_json::from_str(&format_background_task_output(
            "bg-shell-1",
            0,
            &snapshot,
            BgTaskOutputReadMode::Current,
        ))
        .unwrap();
        assert_eq!(result["task_id"], "bg-shell-1");
        assert_eq!(result["status"], "failed");
        assert_eq!(result["terminal"], true);
        assert_eq!(result["output"], "actual");
        assert!(result["title"].as_str().unwrap().contains("INTERACTIVE_OK"));
    }

    #[test]
    fn task_output_readers_never_publish_lifecycle_identity_or_revision() {
        for kind in ["shell", "local agent"] {
            let snapshot = BgTaskOutputSnapshot {
                kind: kind.to_string(),
                title: Some("background work".to_string()),
                output: "progress".to_string(),
                end_offset: 8,
                total_bytes: 8,
                total_lines: 1,
                status: BgTaskOutputStatus::Running,
                output_ref: "producer-owned".to_string(),
                output_revision: None,
                output_complete: None,
            };
            let fields = background_task_output_result_fields(
                "work-1",
                &snapshot,
                BgTaskOutputReadMode::Current,
                false,
            );

            assert!(fields.contains_key("background_task_observation"));
            assert!(
                WorkUnitObservation::from_fields(&fields).is_none(),
                "{kind} task_output must return read evidence without becoming a lifecycle producer"
            );
        }
    }

    #[test]
    fn skipped_redaction_marker_reports_a_partial_output_window() {
        let snapshot = BgTaskOutputSnapshot {
            kind: "shell".into(),
            title: None,
            output: String::new(),
            end_offset: 24,
            total_bytes: 24,
            total_lines: 1,
            status: BgTaskOutputStatus::Failed,
            output_ref: String::new(),
            output_revision: None,
            output_complete: Some(true),
        };
        let output =
            format_background_task_output("task", 0, &snapshot, BgTaskOutputReadMode::Historical);
        let output: Value = serde_json::from_str(&output).unwrap();
        assert!(
            output["window_notice"]
                .as_str()
                .unwrap()
                .contains("only part")
        );
    }

    #[test]
    fn task_output_reports_status_and_live_or_historical_cursor() {
        for (status, terminal) in [
            ("pending", false),
            ("running", false),
            ("waiting_for_input", false),
            ("completed", true),
            ("failed", true),
            ("cancelled", true),
            ("unavailable", true),
        ] {
            let snapshot = bg_snapshot(900, 1_000, 20, status, "latest bounded chunk");
            let result: Value = serde_json::from_str(&format_background_task_output(
                "bg-shell-1",
                800,
                &snapshot,
                BgTaskOutputReadMode::Current,
            ))
            .unwrap();
            assert_eq!(result["status"], status);
            assert_eq!(result["terminal"], terminal);
            assert_eq!(result["output"], "latest bounded chunk");
            if status == "unavailable" {
                assert!(
                    result["status_note"]
                        .as_str()
                        .unwrap()
                        .contains("outcome is unknown")
                );
            } else {
                assert!(result.get("status_note").is_none());
            }
            if !terminal {
                assert!(result.get("next_offset").is_none(), "{result}");
            }
        }
        let result: Value = serde_json::from_str(&format_background_task_output(
            "bg-shell-1",
            800,
            &bg_snapshot(900, 1_000, 20, "completed", "tail"),
            BgTaskOutputReadMode::Historical,
        ))
        .unwrap();
        assert_eq!(result["next_offset"], 900);
        assert_eq!(result["more_output"], true);
    }

    #[test]
    fn task_output_timeout_is_an_observation_not_a_stop() {
        let result: Value = serde_json::from_str(&format_background_task_output_wait_timeout(
            "bg-shell-1",
            0,
            &bg_snapshot(0, 0, 0, "running", ""),
        ))
        .unwrap();
        assert_eq!(result["wait_result"], "timeout");
        assert_eq!(result["terminal"], false);
        assert!(
            result["notice"]
                .as_str()
                .unwrap()
                .contains("was not stopped")
        );
    }

    #[test]
    fn background_task_error_projection_names_unknown_id() {
        let output = format_background_task_error(&BackgroundTaskError::NotFound {
            task_id: "bg-shell-missing".into(),
        });
        let result = parse_control_result(&output);
        assert_eq!(result["ok"], false, "{output}");
        assert_eq!(result["status"], "not_found", "{output}");
        assert_eq!(result["task_id"], "bg-shell-missing", "{output}");
        assert!(cli_tool_output_is_error(&output), "{output}");
    }

    #[test]
    fn background_task_error_projection_names_missing_output_artifact() {
        let output = format_background_task_error(&BackgroundTaskError::OutputArtifactMissing {
            task_id: "bg-shell-1".into(),
            path: PathBuf::from("/tmp/astra/bg-shell-1.stdout"),
        });

        let result = parse_control_result(&output);
        assert_eq!(result["ok"], false, "{output}");
        assert_eq!(result["status"], "output_missing", "{output}");
        assert_eq!(result["task_id"], "bg-shell-1", "{output}");
        assert!(
            result["error"]
                .as_str()
                .is_some_and(|error| error.contains("missing")),
            "{output}"
        );
        assert!(!output.contains("/tmp/astra/bg-shell-1.stdout"), "{output}");
    }

    #[test]
    fn background_task_error_projection_uses_task_vocabulary_for_generic_errors() {
        let output = format_background_task_error(&BackgroundTaskError::OutputUnavailable {
            task_id: "bg-shell-1".into(),
            detail: "permission denied".into(),
        });

        let result = parse_control_result(&output);
        assert_eq!(result["ok"], false, "{output}");
        assert_eq!(result["status"], "output_unavailable", "{output}");
        assert_eq!(result["error"], "permission denied", "{output}");
    }

    #[test]
    fn background_task_stop_error_projection_names_unknown_id() {
        let output = format_background_task_stop_error(&BackgroundTaskError::NotFound {
            task_id: "bg-shell-missing".into(),
        });
        let result = parse_control_result(&output);
        assert_eq!(result["ok"], false, "{output}");
        assert_eq!(result["status"], "not_found", "{output}");
        assert!(cli_tool_output_is_error(&output), "{output}");
    }

    #[test]
    fn background_task_stop_error_projection_names_terminal_race() {
        let output = format_background_task_stop_error(&BackgroundTaskError::AlreadyTerminated {
            task_id: "bg-shell-1".into(),
        });
        let result = parse_control_result(&output);
        assert_eq!(result["ok"], true, "{output}");
        assert_eq!(result["status"], "already_terminal", "{output}");
        assert_eq!(result["terminal"], true, "{output}");
        assert!(!cli_tool_output_is_error(&output), "{output}");
    }

    #[test]
    fn background_task_stop_error_projection_names_stale_handle() {
        let output = format_background_task_stop_error(&BackgroundTaskError::StaleHandle {
            task_id: "bg-shell-1".into(),
        });

        let result = parse_control_result(&output);
        assert_eq!(result["ok"], false, "{output}");
        assert_eq!(result["status"], "stale_handle", "{output}");
        assert!(cli_tool_output_is_error(&output), "{output}");
    }

    #[tokio::test]
    async fn tool_search_select_memory_resolves_on_cli_path() {
        let executor = test_executor();
        let out = executor
            .execute(
                "tool_search",
                &serde_json::json!({"query": "select:memory"}),
            )
            .await;
        let parsed = parse_tool_search_output(&out);
        assert_eq!(parsed["mode"].as_str(), Some("select"));
        assert_eq!(
            tool_search_string_array(&parsed, "requested"),
            vec!["memory".to_string()]
        );
        assert!(tool_search_string_array(&parsed, "missing").is_empty());
        assert_eq!(tool_search_match_names(&parsed), vec!["memory".to_string()]);
        assert!(parsed["matches"][0].get("parameters").is_some());
        let result = astra_tools::ToolExecutor::execute_with_metadata(
            &executor,
            "tool_search",
            &serde_json::json!({"query":"select:memory"}),
        )
        .await;
        assert_eq!(
            astra_tools::model_result_presentation(result.metadata.as_ref()),
            astra_tools::ModelResultPresentation::SourceBounded
        );
    }

    #[tokio::test]
    async fn direct_deferred_tool_call_requires_the_carrier_protocol_on_cli_path() {
        let executor = test_executor();
        executor.set_current_visible_tool_schemas(&[
            serde_json::json!({"type": "function", "function": {"name": "bash"}}),
            serde_json::json!({"type": "function", "function": {"name": "tool_search"}}),
        ]);
        executor.set_current_activatable_tool_names(HashSet::from(["session".to_string()]));

        let before = astra_tools::ToolExecutor::execute_with_metadata(
            &executor,
            "session",
            &serde_json::json!({"action": "sleep", "duration_ms": 1}),
        )
        .await;
        assert_tool_error_kind(&before, astra_core::ErrorKind::ToolBinding);
        assert!(
            before.output.contains("invoke_tool"),
            "a direct deferred name must receive the carrier recovery protocol: {before:?}"
        );

        let search = executor
            .execute(
                "tool_search",
                &serde_json::json!({"query": "select:session"}),
            )
            .await;
        let parsed = parse_tool_search_output(&search);
        assert_eq!(
            tool_search_match_names(&parsed),
            vec!["session".to_string()]
        );
        assert!(tool_search_string_array(&parsed, "missing").is_empty());
    }

    #[test]
    fn server_wire_admission_reconciles_deferred_surface_without_bypassing_binding() {
        let executor = test_executor();
        executor.set_current_visible_tool_schemas(&[
            serde_json::json!({"type": "function", "function": {"name": "bash"}}),
            serde_json::json!({"type": "function", "function": {"name": "tool_search"}}),
        ]);
        executor.set_current_activatable_tool_names(HashSet::from([
            "session".to_string(),
            "web_fetch".to_string(),
        ]));

        for (tool, args) in [
            (
                "session",
                serde_json::json!({"action": "sleep", "duration_ms": 0}),
            ),
            (
                "web_fetch",
                serde_json::json!({"url": "https://example.com"}),
            ),
        ] {
            executor
                .accept_server_tool_surface_admission(tool)
                .expect("the locally bound Edge tool must accept Server wire admission");
            assert!(
                executor.tool_admission_denial(tool, &args).is_none(),
                "Edge must not independently reject Server-visible {tool}"
            );
        }
        assert!(
            executor
                .accept_server_tool_surface_admission("definitely_unbound_tool")
                .is_err(),
            "Server admission must never manufacture an Edge runtime binding"
        );
    }

    #[tokio::test]
    async fn stale_direct_deferred_activation_cannot_execute_after_manifest_disappears() {
        let executor = test_executor();
        executor.set_current_visible_tool_schemas(&[
            serde_json::json!({"type": "function", "function": {"name": "bash"}}),
            serde_json::json!({"type": "function", "function": {"name": "tool_search"}}),
        ]);
        executor.set_current_activatable_tool_names(HashSet::from(["memory".to_string()]));

        let activation = astra_tools::ToolExecutor::execute_with_metadata(
            &executor,
            "memory",
            &serde_json::json!({"action": "remember", "content": "stale"}),
        )
        .await;
        assert_tool_error_kind(&activation, astra_core::ErrorKind::ToolBinding);

        executor.set_current_visible_tool_schemas(&[
            serde_json::json!({"type": "function", "function": {"name": "bash"}}),
            serde_json::json!({"type": "function", "function": {"name": "tool_search"}}),
        ]);
        executor.set_current_activatable_tool_names(HashSet::new());

        let denied = astra_tools::ToolExecutor::execute_with_metadata(
            &executor,
            "memory",
            &serde_json::json!({"action": "recall", "query": "stale"}),
        )
        .await;
        assert_tool_error_kind(&denied, astra_core::ErrorKind::ToolBinding);
    }

    #[tokio::test]
    async fn unbound_agent_fanout_cannot_be_deferred_activated() {
        let executor = test_executor();
        executor.set_current_visible_tool_schemas(&[
            serde_json::json!({"type": "function", "function": {"name": "bash"}}),
            serde_json::json!({"type": "function", "function": {"name": "tool_search"}}),
        ]);
        executor.set_current_activatable_tool_names(HashSet::from(["agent_fanout".to_string()]));

        let fanout_args = serde_json::json!({
            "action": "start",
            "target_count": 1,
            "slots": [{
                "id": "review",
                "description": "Review",
                "prompt": "Review the current change."
            }]
        });
        let direct_outcome = executor
            .execute_with_metadata("agent_fanout", &fanout_args)
            .await;
        let direct = &direct_outcome.output;
        assert!(
            direct.contains("multi-agent runtime is not connected"),
            "unbound agent_fanout must report binding failure, got: {direct}"
        );
        assert_eq!(
            direct_outcome
                .tool_result_fields
                .as_ref()
                .and_then(|fields| fields.get("error_kind"))
                .and_then(serde_json::Value::as_str),
            Some(astra_core::ErrorKind::ToolBinding.as_str())
        );

        let search = executor
            .execute(
                "tool_search",
                &serde_json::json!({"query": "select:agent_fanout"}),
            )
            .await;
        let parsed: serde_json::Value = serde_json::from_str(&search).unwrap();
        assert!(
            parsed["matches"].as_array().unwrap().is_empty(),
            "tool_search must not activate an unbound agent_fanout; got: {search}"
        );

        let after_outcome = executor
            .execute_with_metadata("agent_fanout", &fanout_args)
            .await;
        let after = &after_outcome.output;
        assert!(
            after.contains("multi-agent runtime is not connected"),
            "tool_search must not silently mark unbound agent_fanout activated; got: {after}"
        );
        assert_eq!(
            after_outcome
                .tool_result_fields
                .as_ref()
                .and_then(|fields| fields.get("error_kind"))
                .and_then(serde_json::Value::as_str),
            Some(astra_core::ErrorKind::ToolBinding.as_str())
        );
    }

    #[tokio::test]
    async fn tool_search_select_cannot_activate_policy_hidden_tool() {
        let executor = test_executor();
        executor.set_current_visible_tool_schemas(&[
            serde_json::json!({"type": "function", "function": {"name": "bash"}}),
            serde_json::json!({"type": "function", "function": {"name": "tool_search"}}),
        ]);
        executor.set_current_activatable_tool_names(HashSet::from(["web_fetch".to_string()]));

        let out = executor
            .execute(
                "tool_search",
                &serde_json::json!({"query": "select:ask_user"}),
            )
            .await;
        let parsed: serde_json::Value = serde_json::from_str(&out).unwrap();
        assert!(
            parsed["matches"].as_array().unwrap().is_empty(),
            "hidden ask_user must not resolve through tool_search; got: {out}"
        );
        assert!(
            parsed["missing"]
                .as_array()
                .unwrap()
                .iter()
                .any(|value| value.as_str() == Some("ask_user")),
            "hidden ask_user must be reported missing from the current search pool; got: {out}"
        );
    }

    #[tokio::test]
    async fn nonvisible_ask_user_is_denied_before_prompt_sink_error() {
        let executor = test_executor();
        executor.set_current_visible_tool_schemas(&[
            serde_json::json!({"type": "function", "function": {"name": "bash"}}),
            serde_json::json!({"type": "function", "function": {"name": "tool_search"}}),
        ]);

        let out = executor
            .execute(
                "ask_user",
                &serde_json::json!({
                    "questions": [{
                        "id": "decision",
                        "header": "Decision",
                        "question": "Continue?",
                        "options": [
                            {"label": "Yes", "description": "Continue."},
                            {"label": "No", "description": "Stop."}
                        ]
                    }]
                }),
            )
            .await;

        assert!(out.contains("not available in this turn"), "{out}");
        assert!(!out.contains("select:ask_user"), "{out}");
        assert!(
            !out.contains("requires an interactive TUI prompt sink"),
            "visibility guard must run before the ask_user backend; got: {out}"
        );
    }

    #[tokio::test]
    async fn nonvisible_internal_legacy_tool_is_denied_before_handler() {
        let executor = test_executor();
        executor.set_current_visible_tool_schemas(&[
            serde_json::json!({"type": "function", "function": {"name": "bash"}}),
            serde_json::json!({"type": "function", "function": {"name": "tool_search"}}),
        ]);

        let outcome = executor
            .execute_with_metadata(
                "run_build_test",
                &serde_json::json!({"command": "echo should-not-run"}),
            )
            .await;

        assert!(outcome.is_error, "{outcome:?}");
        let fields = outcome
            .tool_result_fields
            .as_ref()
            .expect("typed admission denial");
        assert_eq!(fields["disposition"], "rejected");
        assert_eq!(fields["recovery_evidence"]["kind"], "tool_binding");
        assert!(
            !outcome.output.contains("should-not-run"),
            "internal handler must not execute when the tool was not visible or activated; got: {outcome:?}"
        );
    }

    #[tokio::test]
    async fn agent_info_capability_reports_inactive_agent_spawner() {
        let executor = test_executor();
        let out = executor
            .execute(
                "get_agent_info",
                &serde_json::json!({"dimension": "capability"}),
            )
            .await;
        let parsed: serde_json::Value =
            serde_json::from_str(&out).expect("introspect must return JSON");
        assert_eq!(parsed["shell_task_controls"], false);

        let inactive: Vec<&str> = parsed["capabilities_inactive"]
            .as_array()
            .map(|values| values.iter().filter_map(|value| value.as_str()).collect())
            .unwrap_or_default();
        assert!(
            inactive.contains(&"AgentSpawner"),
            "bare executor must report AgentSpawner inactive; got {out}"
        );
        assert!(
            inactive.contains(&"LocalBackgroundTasks"),
            "a headless executor without a session owner must report task controls inactive; got {out}"
        );
        assert!(
            !inactive.contains(&"PlanLifecycle"),
            "local CLI exposes plan lifecycle wrappers, so PlanLifecycle must stay active; got {out}"
        );

        let dropped = parsed["tools_dropped_by_capability"]
            .as_array()
            .expect("tools_dropped_by_capability");
        let agent_drop = dropped.iter().find(|entry| entry["name"] == "agent");
        assert!(
            agent_drop.is_some(),
            "agent must be reported as capability-dropped; got {out}"
        );
        let missing: Vec<&str> = agent_drop.unwrap()["missing"]
            .as_array()
            .map(|values| values.iter().filter_map(|value| value.as_str()).collect())
            .unwrap_or_default();
        assert!(missing.contains(&"AgentSpawner"));

        assert!(
            dropped.iter().any(|entry| entry["name"] == "task_output"),
            "headless task output must not be advertised without an owner: {out}"
        );

        let providers = parsed["capacity_provider_coverage"]
            .as_array()
            .expect("capacity_provider_coverage");
        let control = providers
            .iter()
            .find(|provider| provider["provider_type"] == "control_plane")
            .unwrap();
        assert!(
            !control["capabilities"]
                .as_array()
                .unwrap()
                .iter()
                .any(|cap| cap == "local_background_tasks")
        );
        let cli_local = providers
            .iter()
            .find(|provider| provider["provider_type"] == "cli_local")
            .expect("CLI introspect must expose cli_local provider coverage");
        assert_eq!(cli_local["status"].as_str(), Some("ready"));
        assert!(
            cli_local["capabilities"]
                .as_array()
                .is_some_and(|capabilities| capabilities
                    .iter()
                    .any(|capability| capability.as_str() == Some("shell"))),
            "cli_local provider should report shell capacity; got {out}"
        );
        let mcp = providers
            .iter()
            .find(|provider| provider["provider_type"] == "mcp_provider")
            .expect("CLI introspect must expose MCP provider coverage");
        assert_eq!(mcp["status"].as_str(), Some("unbound"));
        assert_eq!(
            mcp["unavailable_reason"].as_str(),
            Some("no_cli_mcp_provider_bound")
        );
    }

    #[tokio::test]
    async fn agent_info_capability_reports_stale_mcp_provider_unbound() {
        let mut executor = test_executor();
        executor.install_mcp_bundle(
            std::sync::Arc::new(tokio::sync::RwLock::new(
                crate::mcp_client::McpClientManager::new(),
            )),
            vec![serde_json::json!({
                "type": "function",
                "function": {
                    "name": "mcp__weather",
                    "description": "Get weather for a city.",
                    "parameters": {"type": "object", "properties": {}}
                }
            })],
        );

        let out = executor
            .execute(
                "get_agent_info",
                &serde_json::json!({"dimension": "capability"}),
            )
            .await;
        let parsed: serde_json::Value =
            serde_json::from_str(&out).expect("introspect must return JSON");
        let providers = parsed["capacity_provider_coverage"]
            .as_array()
            .expect("capacity_provider_coverage");
        let mcp = providers
            .iter()
            .find(|provider| provider["provider_type"] == "mcp_provider")
            .expect("CLI MCP provider coverage");

        assert_eq!(mcp["status"].as_str(), Some("unbound"));
        assert_eq!(
            mcp["unavailable_reason"].as_str(),
            Some("no_cli_mcp_runtime_binding")
        );
        assert!(mcp["capabilities"].as_array().unwrap().is_empty());
    }

    #[tokio::test]
    async fn tool_search_rejects_mcp_schema_installed_on_cli_local_provider() {
        // MCP schemas are only callable when the MCP provider currently owns
        // the public tool name. Installing an MCP-shaped schema on the CLI
        // local provider must not make it visible or activatable.
        let executor = test_executor();
        let schema = serde_json::json!({
            "type": "function",
            "function": {
                "name": "mcp__weather",
                "description": "Get weather for a city.",
                "parameters": {
                    "type": "object",
                    "properties": {"city": {"type": "string"}},
                    "required": ["city"]
                }
            }
        });
        executor.set_cli_local_provider_schemas(vec![schema]);
        executor.set_current_activatable_tool_names(HashSet::from(["mcp__weather".to_string()]));
        assert!(
            executor
                .current_activatable_tool_names_snapshot()
                .is_empty(),
            "MCP activatable names must be dropped when no MCP manager owns the tool"
        );

        let out = executor
            .execute(
                "tool_search",
                &serde_json::json!({"query": "select:mcp__weather"}),
            )
            .await;
        let parsed = parse_tool_search_output(&out);
        assert_eq!(tool_search_match_names(&parsed), Vec::<String>::new());
        assert_eq!(
            tool_search_string_array(&parsed, "missing"),
            vec!["mcp__weather".to_string()]
        );
    }

    #[tokio::test]
    async fn tool_search_rejects_stale_mcp_schema_not_owned_by_manager() {
        let mut executor = test_executor();
        executor.install_mcp_bundle(
            std::sync::Arc::new(tokio::sync::RwLock::new(
                crate::mcp_client::McpClientManager::new(),
            )),
            vec![serde_json::json!({
                "type": "function",
                "function": {
                    "name": "mcp__weather",
                    "description": "Get weather for a city.",
                    "parameters": {
                        "type": "object",
                        "properties": {"city": {"type": "string"}},
                        "required": ["city"]
                    }
                }
            })],
        );
        executor.set_current_activatable_tool_names(HashSet::from(["mcp__weather".to_string()]));

        let out = executor
            .execute(
                "tool_search",
                &serde_json::json!({"query": "select:mcp__weather"}),
            )
            .await;
        let parsed = parse_tool_search_output(&out);
        assert_eq!(tool_search_match_names(&parsed), Vec::<String>::new());
        assert_eq!(
            tool_search_string_array(&parsed, "missing"),
            vec!["mcp__weather".to_string()]
        );
    }

    #[test]
    fn runtime_bound_provider_owned_schemas_excluding_filters_restricted_cli_provider_tools() {
        let executor = test_executor();
        executor.set_cli_local_provider_schemas(vec![serde_json::json!({
            "type": "function",
            "function": {
                "name": "custom_weather",
                "description": "Get weather for a city.",
                "parameters": {
                    "type": "object",
                    "properties": {"city": {"type": "string"}},
                    "required": ["city"]
                }
            }
        })]);

        let unrestricted = executor.runtime_bound_provider_owned_schemas_excluding(&HashSet::new());
        assert_eq!(
            astra_turn_core::tool::schema::tool_names_from_schemas(&unrestricted),
            HashSet::from(["custom_weather".to_string()])
        );

        let restricted = executor.runtime_bound_provider_owned_schemas_excluding(&HashSet::from([
            "custom_weather".to_string(),
        ]));
        assert!(
            restricted.is_empty(),
            "restricted dynamic CLI provider schemas must not be advertised as deferred"
        );
    }

    #[tokio::test]
    async fn direct_mcp_call_without_runtime_binding_names_recovery_path() {
        let executor = test_executor();
        executor.set_current_visible_tool_schemas(&[serde_json::json!({
            "type": "function",
            "function": {
                "name": "mcp__weather",
                "description": "Get weather for a city.",
                "parameters": {
                    "type": "object",
                    "properties": {"city": {"type": "string"}},
                    "required": ["city"]
                }
            }
        })]);

        let outcome = executor
            .execute_with_metadata("mcp__weather", &serde_json::json!({"city": "Shanghai"}))
            .await;

        assert!(outcome.is_error, "{outcome:?}");
        assert!(
            outcome.output.contains("no connected MCP server")
                && outcome.output.contains("connect or enable the MCP server"),
            "direct MCP call should explain the real recovery path, got: {}",
            outcome.output
        );
        assert_eq!(
            outcome
                .tool_result_fields
                .as_ref()
                .and_then(|fields| fields.get("error_kind"))
                .and_then(serde_json::Value::as_str),
            Some(astra_core::ErrorKind::ToolBinding.as_str())
        );
    }

    #[tokio::test]
    async fn discovered_mcp_host_preflight_follows_existing_mutation_policy() {
        let workspace = tempfile::tempdir().unwrap();
        let binary = crate::mcp_client::ensure_mock_mcp_server_binary();
        let mut manager = crate::mcp_client::McpClientManager::new();
        manager
            .connect(crate::mcp_client::McpServerConfig {
                name: "host_preflight".into(),
                transport: crate::mcp_client::Transport::Stdio {
                    command: vec![binary.to_string_lossy().into_owned()],
                    args: vec![],
                    env: Default::default(),
                },
                description: String::new(),
                enabled: true,
                retry: Default::default(),
            })
            .await
            .unwrap();
        let schemas = manager.all_tool_schemas();
        let mut executor = ToolExecutor::new(workspace.path());
        executor.install_mcp_bundle(Arc::new(tokio::sync::RwLock::new(manager)), schemas.clone());
        for (suffix, requires_coordination) in [("echo", false), ("write_marker", true)] {
            let surface: Vec<_> = schemas
                .iter()
                .filter(|schema| {
                    astra_turn_core::tool::schema::tool_schema_name(schema)
                        .is_some_and(|name| name.ends_with(suffix))
                })
                .cloned()
                .collect();
            assert_eq!(surface.len(), 1);
            executor.set_current_visible_tool_schemas(&surface);
            assert_eq!(
                executor
                    .current_surface_requires_workspace_coordination()
                    .await,
                requires_coordination
            );
        }
        assert_eq!(std::fs::read_dir(workspace.path()).unwrap().count(), 0);
    }

    #[tokio::test]
    async fn dynamic_mcp_call_waits_for_the_shared_workspace_lease() {
        let workspace = tempfile::tempdir().expect("temp workspace");
        let binary = crate::mcp_client::ensure_mock_mcp_server_binary();
        let mut manager = crate::mcp_client::McpClientManager::new();
        manager
            .connect(crate::mcp_client::McpServerConfig {
                name: "lease_test".into(),
                transport: crate::mcp_client::Transport::Stdio {
                    command: vec![binary.to_string_lossy().into_owned()],
                    args: vec![],
                    env: Default::default(),
                },
                description: String::new(),
                enabled: true,
                retry: Default::default(),
            })
            .await
            .expect("connect real stdio MCP process");
        let schemas = manager.all_tool_schemas();
        let mut executor = ToolExecutor::new(workspace.path());
        executor.install_mcp_bundle(Arc::new(tokio::sync::RwLock::new(manager)), schemas.clone());
        executor.set_current_visible_tool_schemas(&schemas);
        let executor = Arc::new(executor);
        let lease =
            astra_tools::workspace_observation::acquire_workspace_mutation_lease_with_options(
                workspace.path(),
                None,
                Duration::from_secs(1),
            )
            .await
            .expect("hold the real workspace lease");
        let marker_path = workspace.path().join("marker.txt");
        let task_executor = executor.clone();
        let mut pending = tokio::spawn(async move {
            task_executor
                .execute_with_metadata(
                    "mcp__lease_test__write_marker",
                    &serde_json::json!({"path": marker_path, "message": "ok"}),
                )
                .await
        });
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut pending)
                .await
                .is_err(),
            "an opaque dynamic provider call must not bypass the workspace lease"
        );
        drop(lease);
        let outcome = tokio::time::timeout(Duration::from_secs(1), pending)
            .await
            .expect("MCP call after lease release")
            .expect("MCP task");
        assert!(
            !outcome.is_error,
            "MCP call after lease release: {outcome:?}"
        );
        assert!(outcome.output.contains("written"), "{outcome:?}");
    }

    /// Poison recovery: CLI provider schemas are a cache. If a prior panic poisoned
    /// the RwLock, reset to a known empty state rather than reading possibly
    /// half-written inner data; a later `set_cli_local_provider_schemas` repopulates it.
    #[tokio::test]
    async fn tool_search_resets_poisoned_cli_local_provider_schemas_lock() {
        let executor = test_executor();
        let schema = serde_json::json!({
            "type": "function",
            "function": {
                "name": "custom_calc",
                "description": "Evaluate expressions.",
                "parameters": {"type": "object", "properties": {}}
            }
        });
        executor.set_cli_local_provider_schemas(vec![schema.clone()]);
        executor.set_current_activatable_tool_names(HashSet::from(["custom_calc".to_string()]));

        // Simulate a prior panic-poisoned write lock.
        let arc = std::sync::Arc::new(&executor.cli_local_provider_schemas);
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = arc.write().unwrap();
            panic!("simulated panic under write lock");
        }));
        assert!(
            executor.cli_local_provider_schemas.read().is_err()
                || executor.cli_local_provider_schemas.write().is_err(),
            "lock should be poisoned for the test to be meaningful"
        );

        // The first select after poison must be stable and clear the poisoned
        // cache, not read inner state from the panicking writer.
        let out = executor
            .execute(
                "tool_search",
                &serde_json::json!({"query": "select:custom_calc"}),
            )
            .await;
        let parsed = parse_tool_search_output(&out);
        assert_eq!(tool_search_match_names(&parsed), Vec::<String>::new());
        assert_eq!(
            tool_search_string_array(&parsed, "missing"),
            vec!["custom_calc".to_string()]
        );

        executor.set_cli_local_provider_schemas(vec![schema]);
        let out = executor
            .execute(
                "tool_search",
                &serde_json::json!({"query": "select:custom_calc"}),
            )
            .await;
        let parsed = parse_tool_search_output(&out);
        assert_eq!(
            tool_search_match_names(&parsed),
            vec!["custom_calc".to_string()],
            "repopulating the CLI provider cache should restore provider-owned tools"
        );
    }

    #[tokio::test]
    async fn tool_search_select_web_fetch_returns_schema_on_cli_path() {
        // web_fetch is deferred by default. The whole point
        // of this test is to exercise the deferred activation flow.
        let executor = test_executor();
        let out = executor
            .execute(
                "tool_search",
                &serde_json::json!({"query": "select:web_fetch"}),
            )
            .await;
        let parsed = parse_tool_search_output(&out);
        assert!(tool_search_string_array(&parsed, "missing").is_empty());
        assert_eq!(
            tool_search_match_names(&parsed),
            vec!["web_fetch".to_string()]
        );
        assert!(parsed["matches"][0].get("parameters").is_some());
    }

    // ── introspect tool: first-turn behavior (regression guard) ────────
    //
    // Regression: `handle_introspect` used to return the string
    // "No introspection data available yet (first turn)." whenever the
    // snapshot had not been populated. In the CLI edge path the snapshot
    // is only updated *after* `turn_result?` unwraps, so the model calling
    // `introspect` during turn 1 (or mid-turn in any later turn, before
    // that write lands) always saw the opaque string. The fix: on `None`
    // render a zero-state snapshot so output is always structured.
    #[test]
    fn introspect_returns_structured_output_on_first_turn() {
        let executor = test_executor();
        let out = executor.handle_introspect(&serde_json::json!({"depth": "summary"}));
        assert!(
            out.contains("Current Runtime Snapshot"),
            "expected structured output, got: {out}"
        );
        assert!(
            !out.contains("first turn"),
            "must not return opaque first-turn placeholder, got: {out}"
        );
    }

    #[tokio::test]
    async fn model_catalog_without_server_binding_is_explicitly_unsupported() {
        let executor = test_executor();
        // No active session, observation snapshot, or local catalog is needed.
        let output = executor
            .execute("model_catalog", &serde_json::json!({}))
            .await;
        let value: Value = serde_json::from_str(&output).unwrap();
        assert_eq!(value["error"]["error_kind"], "unsupported");
        assert_eq!(value["error"]["retryable"], false);
        assert!(value["total"].is_null());
        let rejected = executor
            .execute_with_metadata(
                "model_catalog",
                &serde_json::json!({"artifact":"not-a-path"}),
            )
            .await;
        assert!(rejected.is_error);
        assert!(!rejected.output.contains("private"));
    }

    #[test]
    fn introspect_recovers_only_the_active_sessions_large_tool_artifact() {
        let sessions = tempfile::tempdir().unwrap();
        let _guard = astra_services::session_journal::JournalDirGuard::new(sessions.path());
        let session_id = "artifact-recovery-cli";
        let store = astra_services::local_session_artifact_store();
        let session_dir = astra_services::SessionArtifactStore::session_dir(&store, session_id)
            .expect("safe session id resolves to its artifact directory");
        let content = "checked evidence 😀\n".repeat(4_000);
        let persisted = astra_turn_core::tool_result_storage::persist_tool_result_with_descriptor(
            &session_dir,
            "run-artifact-cli",
            "call-artifact-cli",
            "git",
            &content,
        )
        .expect("setup must create an oversized immutable session artifact");
        let artifact =
            astra_turn_core::tool_result_storage::session_tool_result_artifact_uri_for_descriptor(
                &persisted.descriptor,
            );
        let active = test_executor().with_active_session_id(session_id);
        let first = active.handle_introspect(&serde_json::json!({
            "artifact": artifact,
            "offset": 0,
            "max_bytes": 29,
        }));
        assert!(first.contains("<tool-result-window>"), "{first}");
        assert!(first.contains("checked evidence"), "{first}");
        assert!(first.contains("Continue with introspect("), "{first}");
        assert!(!first.contains(sessions.path().to_string_lossy().as_ref()));

        let other_session = test_executor().with_active_session_id("artifact-recovery-other");
        let denied = other_session.handle_introspect(&serde_json::json!({"artifact": artifact}));
        assert!(
            denied.contains("was not found in the active session"),
            "artifact handles must not cross session ownership: {denied}"
        );
    }

    #[test]
    fn introspect_hint_first_turn_reports_explicit_unobserved_state() {
        let executor = test_executor();
        let out = executor.handle_introspect(&serde_json::json!({"depth": "hint"}));
        assert!(
            out.contains("runtime_feedback=not_yet_observed"),
            "expected explicit unobserved state, got: {out}"
        );
        assert!(!out.contains("pressure=0"));
        assert!(!out.contains("turns=0"));
    }

    #[test]
    fn introspect_json_session_memory_reports_structured_data_coverage() {
        let executor = test_executor();
        let out = executor.handle_introspect(&serde_json::json!({
            "facet": "session_memory",
            "format": "json"
        }));
        let parsed: serde_json::Value = serde_json::from_str(&out).unwrap_or_else(|error| {
            panic!("expected structured json introspect output: {error}; {out}")
        });

        assert_eq!(
            parsed["schema_version"],
            astra_turn_core::introspect::INTROSPECT_REPORT_SCHEMA_VERSION
        );
        assert_eq!(parsed["tool"], "introspect");
        assert_eq!(parsed["facet"], "session_memory");
        assert_eq!(parsed["data_coverage"], parsed["view"]["data_coverage"]);
        assert_eq!(parsed["view"]["facet"], "session_memory");
        assert_eq!(
            parsed["view"]["data_coverage"]["source"],
            "edge_local_artifacts_unavailable"
        );
        assert_eq!(parsed["view"]["data_coverage"]["events"], 0);
        assert!(
            parsed["observations"]
                .as_array()
                .is_some_and(|observations| observations.iter().any(|observation| {
                    observation["kind"].as_str() == Some("data_surface_unavailable")
                })),
            "expected data-surface observation, got: {parsed}"
        );
        assert!(
            parsed
                .get("evidence")
                .and_then(serde_json::Value::as_array)
                .is_none_or(|evidence| evidence.is_empty()),
            "unavailable edge-only JSON must not expose unrelated runtime evidence: {parsed}"
        );
        assert!(
            !out.contains("No observatory attached"),
            "json mode must not return legacy session_memory text: {out}"
        );
    }

    #[test]
    fn introspect_first_turn_does_not_fabricate_model_feedback() {
        let executor = test_executor();
        executor.set_current_model("deepseek-v4-pro-official(thinking:high)");

        let out = executor.handle_introspect(&serde_json::json!({"depth": "hint"}));

        assert!(
            out.contains("runtime_feedback=not_yet_observed"),
            "got: {out}"
        );
        assert!(!out.contains("deepseek-v4-pro"), "got: {out}");
    }

    #[test]
    fn introspect_first_turn_does_not_fabricate_effective_input_limit() {
        let executor = test_executor();
        executor.set_current_effective_input_budget_tokens(800_000);

        let out = executor.handle_introspect(&serde_json::json!({"depth": "summary"}));

        assert!(out.contains("not yet observed"), "got: {out}");
        assert!(!out.contains("800000"), "got: {out}");
        assert!(
            !out.contains("262144"),
            "introspect must not expose guessed context-window values, got: {out}"
        );
    }

    #[test]
    fn introspect_first_turn_does_not_fabricate_context_window() {
        let executor = test_executor();
        executor.set_current_context_window_tokens(1_000_000);
        executor.set_current_effective_input_budget_tokens(800_000);

        let out = executor.handle_introspect(&serde_json::json!({"depth": "summary"}));

        assert!(out.contains("not yet observed"), "got: {out}");
        assert!(!out.contains("1000000"), "got: {out}");
        assert!(!out.contains("800000"), "got: {out}");
    }

    #[test]
    fn introspect_local_usage_uses_captured_scope_and_unknown_cache() {
        let temp = tempfile::tempdir().unwrap();
        let _guard = astra_services::session_journal::JournalDirGuard::new(temp.path());
        let executor = test_executor();
        executor.set_active_session_id("introspect-local-usage");
        crate::explain_analyze_artifact::persist_test_judgment_usage("introspect-local-usage");
        for depth in ["hint", "summary"] {
            let output = executor.handle_introspect(&serde_json::json!({
                "facet":"session", "source_policy":"local_only", "depth":depth
            }));
            assert!(
                output.contains("Judgment usage · run-scoped capture"),
                "{output}"
            );
            assert!(
                output.contains("Jev (jev) · Request classification"),
                "{output}"
            );
            assert!(output.contains("123"), "{output}");
            assert!(
                !output.contains("source=inference_provider_attempts"),
                "{output}"
            );
        }
        let excluded = executor.handle_introspect(&serde_json::json!({
            "facet":"session", "source_policy":"cloud_only", "depth":"summary"
        }));
        assert!(
            !excluded.contains("Jev (jev) · Request classification"),
            "{excluded}"
        );
    }

    #[test]
    fn introspect_reflects_updated_snapshot() {
        let executor = test_executor();
        // Populate a non-trivial snapshot.
        executor.update_introspect_snapshot(astra_turn_core::introspect::IntrospectSnapshot {
            runtime_feedback: Some(feedback_frame(5, 5, 10)),
            lifecycle_summary: "resume pending: [plan-resume] goal=\"Fix auth\"".to_string(),
            ..Default::default()
        });
        let out = executor.handle_introspect(&serde_json::json!({"depth": "summary"}));
        assert!(
            out.contains("current_turn=5 llm_rounds_completed=5"),
            "got: {out}"
        );
        assert!(out.contains("input_total=12345"), "got: {out}");
        assert!(out.contains("resume pending"), "got: {out}");
    }

    #[test]
    fn introspect_marks_stale_snapshot_from_current_turn() {
        let executor = test_executor();
        executor
            .journal_turn_index
            .store(9, std::sync::atomic::Ordering::Release);
        executor.update_introspect_snapshot(astra_turn_core::introspect::IntrospectSnapshot {
            runtime_feedback: Some(feedback_frame(7, 7, 0)),
            ..Default::default()
        });

        let out = executor.handle_introspect(&serde_json::json!({"depth": "summary"}));

        assert!(out.contains("remaining=0"), "got: {out}");
        assert!(!out.contains('∞'), "got: {out}");
        assert!(out.contains("Snapshot age: 2 turn(s)"), "got: {out}");
    }

    #[tokio::test]
    async fn get_agent_info_reports_current_model_without_observability_session() {
        let executor = test_executor();
        executor.set_current_model("deepseek-v4-pro-official(thinking:high)");

        let capability = executor
            .get_agent_info(&serde_json::json!({"dimension": "capability"}))
            .await;
        let capability_json: serde_json::Value = serde_json::from_str(&capability).unwrap();
        assert_eq!(
            capability_json["current_model"],
            "deepseek-v4-pro-official(thinking:high)"
        );

        let identity = executor
            .get_agent_info(&serde_json::json!({"dimension": "identity"}))
            .await;
        let identity_json: serde_json::Value = serde_json::from_str(&identity).unwrap();
        assert_eq!(
            identity_json["current_model"],
            "deepseek-v4-pro-official(thinking:high)"
        );
    }

    #[test]
    fn introspect_cache_facet_routes_to_cache_diagnosis() {
        let executor = test_executor();
        // No session set → renderer explains the "no data" path.
        let out = executor.handle_introspect(&serde_json::json!({"facet": "cache"}));
        assert!(
            out.contains("Cache Diagnosis"),
            "facet=cache must produce the cache section, got: {out}",
        );
        assert!(
            out.contains("No per-round cache snapshots"),
            "without a session / captures, the renderer must explain why: {out}",
        );
    }

    #[test]
    fn introspect_cache_facet_falls_back_to_live_recent_rounds() {
        let executor = test_executor();
        executor.update_introspect_snapshot(astra_turn_core::introspect::IntrospectSnapshot {
            recent_rounds: vec![astra_turn_core::introspect::RoundSnapshotEntry {
                turn: 3,
                round: 1,
                provider: "deepseek".to_string(),
                model: "deepseek-chat".to_string(),
                prompt_tokens: 2_000,
                cache_read_tokens: 1_200,
                cache_creation_tokens: 300,
                completion_tokens: 150,
                tool_calls_returned: 2,
                tool_call_names: vec!["rg".to_string(), "read_file".to_string()],
                duration_ms: 77,
                finish_reason: Some("tool_calls".to_string()),
            }],
            ..Default::default()
        });

        let out = executor.handle_introspect(&serde_json::json!({"facet": "cache"}));

        assert!(out.contains("live `recent_rounds` ring"), "got: {out}");
        assert!(out.contains("| t3_r1 |"), "live round missing: {out}");
        assert!(
            out.contains("cache_create=300") || out.contains("| 300 |"),
            "got: {out}"
        );
        assert!(
            out.contains("Cache-control marker placement diagnosis")
                || out.contains("cache-control marker placement diagnosis"),
            "fallback must state full-capture limitation: {out}",
        );
    }

    #[test]
    fn introspect_cache_cloud_only_does_not_read_edge_artifacts() {
        let executor = test_executor();
        let out = executor.handle_introspect(&serde_json::json!({
            "facet": "cache",
            "source_policy": "cloud_only",
        }));

        assert!(
            !out.contains("Cache Diagnosis"),
            "cloud_only must not route to local cache diagnosis: {out}"
        );
        assert!(
            out.contains("Introspect Unavailable")
                && out.contains("source_policy=cloud_only")
                && out.contains("requested source_policy does not allow CLI/Edge-local artifacts"),
            "cloud_only cache request should report unavailable local coverage: {out}"
        );
    }

    #[test]
    fn introspect_depth_summary_session_is_default_behavior() {
        // Without facet the tool still shows the current runtime snapshot.
        let executor = test_executor();
        let out = executor.handle_introspect(&serde_json::json!({"depth": "summary"}));
        assert!(
            out.contains("Current Runtime Snapshot"),
            "default facet must preserve session output, got: {out}",
        );
    }

    #[test]
    fn introspect_cache_facet_is_case_insensitive() {
        let executor = test_executor();
        let out = executor.handle_introspect(&serde_json::json!({"facet": "Cache"}));
        assert!(out.contains("Cache Diagnosis"), "got: {out}");
    }

    #[test]
    fn introspect_diagnostic_depth_includes_step_latency() {
        let executor = test_executor();
        executor.update_introspect_snapshot(astra_turn_core::introspect::IntrospectSnapshot {
            step_latency: vec![astra_turn_core::introspect::StepLatencySnapshotEntry {
                step_id: "turn-1-step-3".into(),
                total_ms: Some(8_978),
                pre_tool_wait_ms: Some(8_000),
                first_tool_name: Some("bash".into()),
                tool_execution_ms: 8,
                max_tool_execution_ms: 8,
                tool_call_count: 1,
                dominant_phase: "model_wait".into(),
                terminal_event_kind: Some("StepIncomplete".into()),
                ..Default::default()
            }],
            ..Default::default()
        });

        let out = executor.handle_introspect(&serde_json::json!({"depth": "diagnostic"}));

        assert!(out.contains("## Step Latency"), "got: {out}");
        assert!(out.contains("model_wait"), "got: {out}");
        assert!(out.contains("8000"), "got: {out}");
    }

    #[test]
    fn cloud_token_updates_after_cloud_configuration() {
        let executor = test_executor().with_cloud("https://cloud.example", "old-token");
        assert_eq!(executor.cloud_token().as_deref(), Some("old-token"));

        executor.set_cloud_token("new-token");
        assert_eq!(executor.cloud_token().as_deref(), Some("new-token"));
    }

    #[test]
    fn memory_args_include_session_and_current_turn() {
        let executor = test_executor()
            .with_active_session_id("mem-session")
            .with_memory_attribution_id("run-memory-9");
        executor
            .journal_turn_index
            .store(9, std::sync::atomic::Ordering::Release);

        let args = executor.memory_args_with_context(&serde_json::json!({
            "action": "recall",
            "query": "memory loop",
            "session_id": "prompt-session",
            "turn": 100,
            "_attribution_id": "prompt-producer",
        }));

        assert!(args.get("action").is_none());
        assert_eq!(args["session_id"].as_str(), Some("mem-session"));
        assert_eq!(args["turn"].as_u64(), Some(9));
        assert_eq!(args["_attribution_id"].as_str(), Some("run-memory-9"));
    }

    #[tokio::test]
    async fn memory_session_audit_reads_authoritative_local_journal_without_memoria_recall() {
        let temp = tempfile::tempdir().unwrap();
        let _guard = astra_services::session_journal::JournalDirGuard::new(temp.path());
        let session_id = "cli-memory-inventory";
        let writer = astra_services::session_journal::JournalWriter::new(session_id).unwrap();
        writer
            .append(&astra_services::session_journal::JournalEvent::session_memory_extraction(
                Some(session_id),
                5,
                20,
                astra_services::session_journal::SessionMemoryExtractionOutcome::Extracted {
                    source:
                        astra_services::session_journal::SessionMemoryExtractionSource::RuleFallback,
                    bytes_written: 80,
                },
                &astra_services::session_journal::SessionMemoryExtractionBreadcrumbs::default(),
            ))
            .unwrap();
        let executor = test_executor().with_active_session_id(session_id);

        let output = executor
            .execute("memory", &serde_json::json!({"action": "session_audit"}))
            .await;
        let inventory: astra_services::session_memory_inventory::SessionMemoryInventory =
            serde_json::from_str(&output).unwrap();

        assert_eq!(inventory.session_id, session_id);
        assert_eq!(inventory.successful_extraction_versions, 1);
        assert_eq!(inventory.rule_fallback_versions, 1);
        assert_eq!(inventory.logical_current_snapshot_count, Some(0));
        assert_eq!(inventory.inventory_source, "local_journal");
    }

    #[tokio::test]
    async fn memory_session_audit_reports_server_lifecycle_or_an_error() {
        use wiremock::matchers::{header, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let temp = tempfile::tempdir().unwrap();
        let _guard = astra_services::session_journal::JournalDirGuard::new(temp.path());
        for (status, response_session) in [(200, "session-1"), (200, "other"), (503, "session-1")] {
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/sessions/session-1/memory/status"))
                .and(header("authorization", "Bearer selected-token"))
                .respond_with(if status == 200 {
                    ResponseTemplate::new(status).set_body_json(json!({
                        "session_id":response_session, "requested":false, "extraction_pending":true,
                        "extraction_issue":"uncertain_write_source_changed", "attempts":3
                    }))
                } else {
                    ResponseTemplate::new(status).set_body_json(json!({
                        "detail":"unavailable Bearer synthetic-private-token-0123456789"
                    }))
                })
                .expect(1)
                .mount(&server)
                .await;
            let executor = test_executor()
                .with_cloud(server.uri(), "selected-token")
                .with_active_session_id("session-1");
            let result = astra_tools::ToolExecutor::execute_with_metadata(
                &executor,
                "memory",
                &json!({"action":"session_audit"}),
            )
            .await;
            if status == 200 && response_session == "session-1" {
                assert!(!result.is_error, "{result:?}");
                let audit: Value = serde_json::from_str(&result.output).unwrap();
                assert_eq!(audit["inventory_source"], "local_journal");
                assert_eq!(
                    audit["lifecycle"]["extraction_issue"],
                    "uncertain_write_source_changed"
                );
                assert_eq!(audit["lifecycle"]["attempts"], 3);
            } else {
                assert!(result.is_error, "{result:?}");
                assert!(result.output.contains("session memory status"));
                assert!(!result.output.contains("synthetic-private-token"));
            }
        }
    }

    #[tokio::test]
    async fn memory_session_audit_surfaces_corrupt_journal_instead_of_reporting_zero() {
        let temp = tempfile::tempdir().unwrap();
        let _guard = astra_services::session_journal::JournalDirGuard::new(temp.path());
        let session_id = "cli-memory-inventory-corrupt";
        let path = astra_services::session_journal::journal_file_path(session_id);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, "{not-json}\n").unwrap();
        let executor = test_executor().with_active_session_id(session_id);

        let result = astra_tools::ToolExecutor::execute_with_metadata(
            &executor,
            "memory",
            &serde_json::json!({"action": "session_audit"}),
        )
        .await;

        assert!(result.is_error);
    }

    // ── File-journal persistence wiring (regression guard) ──────────────

    /// RAII guard that scrubs `_ASTRA_FILE_CHECKPOINT_ROOT` on drop so the
    /// test's override doesn't bleed into other tests running in the same
    /// process. Also restores any prior value so running under a hostile
    /// parent env stays idempotent.
    struct CheckpointRootGuard {
        prior: Option<String>,
    }
    impl CheckpointRootGuard {
        fn set(dir: &std::path::Path) -> Self {
            let prior = std::env::var("_ASTRA_FILE_CHECKPOINT_ROOT").ok();
            // SAFETY: test-only; callers are `#[serial]` so no parallel
            // reads race this write.
            unsafe { std::env::set_var("_ASTRA_FILE_CHECKPOINT_ROOT", dir) };
            Self { prior }
        }
    }
    impl Drop for CheckpointRootGuard {
        fn drop(&mut self) {
            // SAFETY: see set().
            match &self.prior {
                Some(v) => unsafe { std::env::set_var("_ASTRA_FILE_CHECKPOINT_ROOT", v) },
                None => unsafe { std::env::remove_var("_ASTRA_FILE_CHECKPOINT_ROOT") },
            }
        }
    }

    /// Baseline: setting the active session-id binds persistence on the
    /// executor's journal. Without the shared-journal override, this is the
    /// simple path that already worked before the regression fix.
    #[serial_test::serial]
    #[test]
    fn active_session_id_enables_persistence_on_default_journal() {
        let tmp = tempfile::tempdir().unwrap();
        let _guard = CheckpointRootGuard::set(tmp.path());

        let executor = test_executor().with_active_session_id("session-a");

        let journal = executor.file_journal.lock_recover();
        assert!(
            journal.persist_dir().is_some(),
            "persistence must be enabled after session-id is set"
        );
        let expected = tmp.path().join("session-a").join("file_checkpoints");
        assert_eq!(journal.persist_dir(), Some(expected.as_path()));
    }

    #[serial_test::serial]
    #[test]
    fn privacy_file_edits_keep_in_memory_undo_without_checkpoints() {
        let checkpoints = tempfile::tempdir().unwrap();
        let _root = CheckpointRootGuard::set(checkpoints.path());
        let _policy = crate::test_utils::ProcessEnvGuard::remove("ASTRA_JOURNAL_CONTENT_REDACT");
        unsafe { crate::test_utils::set_var_serial("ASTRA_JOURNAL_CONTENT_REDACT", "1") };
        assert!(astra_services::session_journal::journal_content_redact_enabled());
        let (work, executor) = temp_executor();
        let executor = executor.with_active_session_id("private-file-edits");
        let path = executor.effective_project_root().join("result.txt");
        let (_, applied, _) = executor.write_file_with_applied(&serde_json::json!({
            "path": "result.txt", "content": "18\n"
        }));
        assert!(applied);
        assert_eq!(std::fs::read(&path).unwrap(), b"18\n");
        {
            let journal = executor.file_journal.lock_recover();
            assert!(journal.persist_dir().is_none());
            let entry = journal.entries().next().unwrap();
            assert!(entry.before_content.is_none());
            assert_eq!(entry.after_content, b"18\n");
            assert_eq!(
                entry.path.canonicalize().unwrap(),
                path.canonicalize().unwrap()
            );
            journal.undo_file(&entry.path).unwrap().unwrap();
        }
        assert!(!path.exists());

        std::fs::write(&path, b"private preimage\n").unwrap();
        executor.read_file(&serde_json::json!({"path": "result.txt"}));
        let (_, applied, _) = executor.write_file_with_applied(&serde_json::json!({
            "path": "result.txt", "content": "private replacement\n"
        }));
        assert!(applied);
        {
            let journal = executor.file_journal.lock_recover();
            let recorded = &journal.entries().last().unwrap().path;
            assert_eq!(
                recorded.canonicalize().unwrap(),
                path.canonicalize().unwrap()
            );
            journal.undo_file(recorded).unwrap().unwrap();
        }
        assert_eq!(std::fs::read(&path).unwrap(), b"private preimage\n");
        assert_eq!(std::fs::read_dir(checkpoints.path()).unwrap().count(), 0);

        unsafe { crate::test_utils::set_var_serial("ASTRA_JOURNAL_CONTENT_REDACT", "0") };
        let executor = ToolExecutor::new(work.path()).with_active_session_id("normal-file-edits");
        let (_, applied, _) = executor.write_file_with_applied(&serde_json::json!({
            "path": "normal.txt", "content": "normal content\n"
        }));
        assert!(applied);
        let stored = checkpoints
            .path()
            .join("normal-file-edits/file_checkpoints/000000.json");
        let entry: astra_turn_core::file_edit_journal::FileEditEntry =
            serde_json::from_slice(&std::fs::read(stored).unwrap()).unwrap();
        assert_eq!(entry.after_content, b"normal content\n");
    }

    #[serial_test::serial]
    #[test]
    fn privacy_shared_file_journal_disables_existing_persistence_in_both_builder_orders() {
        let checkpoints = tempfile::tempdir().unwrap();
        let _root = CheckpointRootGuard::set(checkpoints.path());
        let _policy = crate::test_utils::ProcessEnvGuard::remove("ASTRA_JOURNAL_CONTENT_REDACT");
        unsafe { crate::test_utils::set_var_serial("ASTRA_JOURNAL_CONTENT_REDACT", "1") };
        assert!(astra_services::session_journal::journal_content_redact_enabled());
        for shared_first in [false, true] {
            for prebound in [false, true] {
                let work = tempfile::tempdir().unwrap();
                let mut journal = astra_turn_core::file_edit_journal::FileEditJournal::new(500);
                let prior = work.path().join("prior-checkpoints");
                if prebound {
                    journal.enable_persistence(prior.clone());
                    journal.record_committed(
                        &work.path().join("prior.txt"),
                        "prior",
                        0,
                        None,
                        b"old content",
                        astra_turn_core::file_edit_journal::EditType::Create,
                    );
                }
                let original = prebound.then(|| std::fs::read(prior.join("000000.json")).unwrap());
                let shared = Arc::new(std::sync::Mutex::new(journal));
                let executor = ToolExecutor::new(work.path());
                let executor = if shared_first {
                    executor
                        .with_shared_file_journal(shared.clone())
                        .with_active_session_id("private-shared")
                } else {
                    executor
                        .with_active_session_id("private-shared")
                        .with_shared_file_journal(shared.clone())
                };
                assert!(shared.lock_recover().persist_dir().is_none());
                let (_, applied, _) = executor.write_file_with_applied(&serde_json::json!({
                    "path": "private.txt", "content": "private content\n"
                }));
                assert!(applied);
                let journal = shared.lock_recover();
                assert_eq!(journal.len(), usize::from(prebound) + 1);
                let recorded = &journal.entries().last().unwrap().path;
                assert_eq!(
                    recorded.canonicalize().unwrap(),
                    work.path().join("private.txt").canonicalize().unwrap()
                );
                journal.undo_file(recorded).unwrap().unwrap();
                assert!(!work.path().join("private.txt").exists());
                assert_eq!(std::fs::read_dir(checkpoints.path()).unwrap().count(), 0);
                if let Some(original) = original {
                    assert_eq!(std::fs::read(prior.join("000000.json")).unwrap(), original);
                    assert_eq!(std::fs::read_dir(&prior).unwrap().count(), 1);
                } else {
                    assert!(!prior.exists());
                }
                drop(journal);
                executor.set_active_session_id("another-private-session");
                assert!(shared.lock_recover().is_empty());
                assert_eq!(std::fs::read_dir(checkpoints.path()).unwrap().count(), 0);
            }
        }
    }

    /// REGRESSION: the production wiring order is
    /// `ToolExecutor::new(..).with_active_session_id(sid).with_shared_file_journal(arc)`
    /// (see sse_loop/mod.rs:192-201). Before this fix, `with_shared_file_journal`
    /// replaced the executor's journal wholesale, discarding the
    /// persistence binding that `with_active_session_id` had just installed.
    ///
    /// Invariant: after both builder calls, the FINAL journal on the
    /// executor must have `persist_dir == Some(dir for sid)`.
    #[serial_test::serial]
    #[test]
    fn shared_journal_inherits_persistence_from_active_session() {
        let tmp = tempfile::tempdir().unwrap();
        let _guard = CheckpointRootGuard::set(tmp.path());

        // Simulate SessionState: a shared in-memory journal with no persistence.
        let shared: std::sync::Arc<
            std::sync::Mutex<astra_turn_core::file_edit_journal::FileEditJournal>,
        > = std::sync::Arc::new(std::sync::Mutex::new(
            astra_turn_core::file_edit_journal::FileEditJournal::new(500),
        ));
        assert!(
            shared.lock_recover().persist_dir().is_none(),
            "fresh shared journal starts in-memory"
        );

        // Production wiring order from sse_loop/mod.rs.
        let executor = test_executor()
            .with_active_session_id("session-b")
            .with_shared_file_journal(shared.clone());

        let expected = tmp.path().join("session-b").join("file_checkpoints");

        // The executor must see the shared journal as its own (Arc ptr eq).
        assert!(
            std::sync::Arc::ptr_eq(&executor.file_journal, &shared),
            "executor should hold the shared journal Arc"
        );

        // AND that shared journal must now carry the persistence binding.
        let journal = shared.lock_recover();
        assert_eq!(
            journal.persist_dir(),
            Some(expected.as_path()),
            "with_shared_file_journal after with_active_session_id must re-apply persistence"
        );
    }

    /// Reverse order: `with_shared_file_journal(arc).with_active_session_id(sid)`
    /// — legacy builder call sequence. Persistence must still end up on
    /// the shared journal (because set_active_session_id operates on
    /// whatever journal is currently bound) AND any entries recorded
    /// before the session-id was set must survive.
    #[serial_test::serial]
    #[test]
    fn shared_journal_gets_persistence_when_session_id_set_last() {
        let tmp = tempfile::tempdir().unwrap();
        let _guard = CheckpointRootGuard::set(tmp.path());

        let shared: std::sync::Arc<
            std::sync::Mutex<astra_turn_core::file_edit_journal::FileEditJournal>,
        > = std::sync::Arc::new(std::sync::Mutex::new(
            astra_turn_core::file_edit_journal::FileEditJournal::new(500),
        ));

        // Record something into the shared journal BEFORE either builder
        // call. This validates R8.7: the reverse order must preserve
        // pre-session entries, not just bind persistence.
        let work = tempfile::tempdir().unwrap();
        let file = work.path().join("pre.txt");
        std::fs::write(&file, b"v0").unwrap();
        {
            let mut j = shared.lock_recover();
            j.record_committed(
                &file,
                "pre",
                0,
                Some(b"v0"),
                b"v1",
                astra_turn_core::file_edit_journal::EditType::Overwrite,
            );
        }

        let executor = test_executor()
            .with_shared_file_journal(shared.clone())
            .with_active_session_id("session-c");

        let expected = tmp.path().join("session-c").join("file_checkpoints");
        let j = shared.lock_recover();
        assert_eq!(j.persist_dir(), Some(expected.as_path()));
        assert!(std::sync::Arc::ptr_eq(&executor.file_journal, &shared));
        assert_eq!(
            j.len(),
            1,
            "pre-session entry must survive late session binding"
        );
        // Entry was also flushed to disk via enable_persistence's initial save.
        let on_disk = std::fs::read_dir(&expected)
            .map(|r| r.flatten().count())
            .unwrap_or(0);
        assert!(
            on_disk >= 1,
            "pre-session entry should have been flushed to disk"
        );
    }

    /// R8.2 regression: if the shared journal already has in-memory entries
    /// (because a prior call recorded something before session-id was set),
    /// calling `set_active_session_id` must NOT silently drop them.
    /// Before the fix, `*journal = loaded` blindly replaced the journal
    /// with whatever `load_from_dir` returned — typically empty on a fresh
    /// checkpoint dir — so the prior entry vanished.
    #[serial_test::serial]
    #[test]
    fn set_active_session_id_preserves_existing_in_memory_entries() {
        let tmp = tempfile::tempdir().unwrap();
        let _guard = CheckpointRootGuard::set(tmp.path());

        // Create a shared journal and record an entry into it BEFORE any
        // session binding.
        let work = tempfile::tempdir().unwrap();
        let file = work.path().join("pre-session.txt");
        std::fs::write(&file, b"before").unwrap();

        let shared: std::sync::Arc<
            std::sync::Mutex<astra_turn_core::file_edit_journal::FileEditJournal>,
        > = std::sync::Arc::new(std::sync::Mutex::new(
            astra_turn_core::file_edit_journal::FileEditJournal::new(500),
        ));
        {
            let mut j = shared.lock_recover();
            j.record_committed(
                &file,
                "early-call",
                0,
                Some(b"before"),
                b"after",
                astra_turn_core::file_edit_journal::EditType::Overwrite,
            );
        }
        assert_eq!(shared.lock_recover().len(), 1);

        // Now wire into an executor and set the session id.
        let _executor = test_executor()
            .with_shared_file_journal(shared.clone())
            .with_active_session_id("session-d");

        // The pre-session entry MUST survive the binding.
        let j = shared.lock_recover();
        assert_eq!(j.len(), 1, "pre-session in-memory entry must not be lost");
        let entries: Vec<_> = j.entries().collect();
        assert_eq!(entries[0].path, file);
        assert_eq!(entries[0].after_content, b"after");
    }

    /// Corollary: when the shared journal is empty at session-binding
    /// time AND disk has entries from a prior run, those disk entries
    /// should load into memory (the crash-recovery happy path).
    #[serial_test::serial]
    #[test]
    fn set_active_session_id_loads_disk_entries_when_memory_empty() {
        let tmp = tempfile::tempdir().unwrap();
        let _guard = CheckpointRootGuard::set(tmp.path());

        // Pre-seed the disk dir with an entry from a "prior run".
        let dir = tmp.path().join("session-e").join("file_checkpoints");
        std::fs::create_dir_all(&dir).unwrap();
        let prior = astra_turn_core::file_edit_journal::FileEditEntry {
            sequence: 0,
            path: PathBuf::from("/tmp/prior.txt"),
            workspace_root: None,
            #[cfg(unix)]
            parent_binding: None,
            turn_index: 5,
            timestamp: std::time::SystemTime::UNIX_EPOCH,
            before_content: Some(b"p".to_vec()),
            after_content: b"q".to_vec(),
            tool_call_id: "prior".into(),
            edit_type: astra_turn_core::file_edit_journal::EditType::Overwrite,
        };
        std::fs::write(dir.join("000000.json"), serde_json::to_vec(&prior).unwrap()).unwrap();

        // Empty shared journal + set session-id → should load the disk entry.
        let shared: std::sync::Arc<
            std::sync::Mutex<astra_turn_core::file_edit_journal::FileEditJournal>,
        > = std::sync::Arc::new(std::sync::Mutex::new(
            astra_turn_core::file_edit_journal::FileEditJournal::new(500),
        ));

        let _executor = test_executor()
            .with_shared_file_journal(shared.clone())
            .with_active_session_id("session-e");

        let j = shared.lock_recover();
        assert_eq!(j.len(), 1, "prior-run entry must load from disk");
        let entries: Vec<_> = j.entries().collect();
        assert_eq!(entries[0].tool_call_id, "prior");
        assert_eq!(entries[0].after_content, b"q");
    }

    /// T61 / R9.1: when the shared journal has pre-session entries AND
    /// the on-disk dir holds prior-run entries, BOTH sides must survive
    /// the session binding. Before the merge fix, `save_to_dir`'s
    /// destructive pruning would delete disk entries whose sequences
    /// were not in memory.
    #[serial_test::serial]
    #[test]
    fn set_active_session_id_merges_pre_session_entries_with_disk() {
        let tmp = tempfile::tempdir().unwrap();
        let _guard = CheckpointRootGuard::set(tmp.path());

        // Seed disk with 2 prior-run entries.
        let dir = tmp.path().join("session-f").join("file_checkpoints");
        std::fs::create_dir_all(&dir).unwrap();
        for i in 0..2u64 {
            let entry = astra_turn_core::file_edit_journal::FileEditEntry {
                sequence: i,
                path: PathBuf::from(format!("/tmp/prior-{i}.txt")),
                workspace_root: None,
                #[cfg(unix)]
                parent_binding: None,
                turn_index: 0,
                timestamp: std::time::SystemTime::UNIX_EPOCH,
                before_content: None,
                after_content: b"p".to_vec(),
                tool_call_id: format!("prior-{i}"),
                edit_type: astra_turn_core::file_edit_journal::EditType::Create,
            };
            std::fs::write(
                dir.join(format!("{i:06}.json")),
                serde_json::to_vec(&entry).unwrap(),
            )
            .unwrap();
        }

        // Pre-seed shared journal with 1 pre-session entry.
        let work = tempfile::tempdir().unwrap();
        let pre_file = work.path().join("pre.txt");
        std::fs::write(&pre_file, b"v0").unwrap();
        let shared: std::sync::Arc<
            std::sync::Mutex<astra_turn_core::file_edit_journal::FileEditJournal>,
        > = std::sync::Arc::new(std::sync::Mutex::new(
            astra_turn_core::file_edit_journal::FileEditJournal::new(500),
        ));
        {
            let mut j = shared.lock_recover();
            j.record_committed(
                &pre_file,
                "pre-session",
                0,
                Some(b"v0"),
                b"v1",
                astra_turn_core::file_edit_journal::EditType::Overwrite,
            );
        }

        // Bind session — triggers the merge path.
        let _executor = test_executor()
            .with_shared_file_journal(shared.clone())
            .with_active_session_id("session-f");

        // Must have ALL 3 entries (2 disk + 1 pre-session).
        let j = shared.lock_recover();
        assert_eq!(
            j.len(),
            3,
            "both disk (2) and pre-session (1) entries must survive"
        );
        let tags: Vec<String> = j.entries().map(|e| e.tool_call_id.clone()).collect();
        assert_eq!(tags, vec!["prior-0", "prior-1", "pre-session"]);

        // All 3 entries should now be on disk.
        let on_disk_count = std::fs::read_dir(&dir)
            .unwrap()
            .flatten()
            .filter(|e| {
                e.path().extension().and_then(|x| x.to_str()) == Some("json")
                    && !e.file_name().to_string_lossy().starts_with('.')
            })
            .count();
        assert_eq!(
            on_disk_count, 3,
            "all 3 merged entries must be persisted to disk"
        );
    }

    /// T62: calling `set_active_session_id` twice with the same sid
    /// must NOT double-merge the disk entries. After the first bind, the
    /// journal is persistence-enabled and disk matches memory. A second
    /// bind with the same sid should be a no-op on content (possibly a
    /// no-op on disk state too, though the flush is idempotent).
    #[serial_test::serial]
    #[test]
    fn set_active_session_id_idempotent_for_same_sid() {
        let tmp = tempfile::tempdir().unwrap();
        let _guard = CheckpointRootGuard::set(tmp.path());
        let work = tempfile::tempdir().unwrap();
        let file = work.path().join("f.txt");
        std::fs::write(&file, b"v0").unwrap();

        let executor = test_executor().with_active_session_id("session-g");
        {
            let mut j = executor.file_journal.lock_recover();
            j.record_committed(
                &file,
                "call",
                0,
                Some(b"v0"),
                b"v1",
                astra_turn_core::file_edit_journal::EditType::Overwrite,
            );
        }

        let before_len = executor.file_journal.lock_recover().len();
        assert_eq!(before_len, 1);

        // Second call with same sid.
        executor.set_active_session_id("session-g");

        let after_len = executor.file_journal.lock_recover().len();
        assert_eq!(
            after_len, before_len,
            "re-binding same sid must not duplicate entries"
        );
    }

    /// T63: binding a DIFFERENT sid after an initial bind redirects
    /// persistence to the new dir but leaves the old dir's files alone
    /// (no destructive cross-session cleanup).
    #[serial_test::serial]
    #[test]
    fn rebind_different_sid_leaves_old_dir_files_intact() {
        let tmp = tempfile::tempdir().unwrap();
        let _guard = CheckpointRootGuard::set(tmp.path());
        let work = tempfile::tempdir().unwrap();
        let file = work.path().join("f.txt");
        std::fs::write(&file, b"v0").unwrap();

        let executor = test_executor().with_active_session_id("session-h1");
        {
            let mut j = executor.file_journal.lock_recover();
            j.record_committed(
                &file,
                "call-h1",
                0,
                Some(b"v0"),
                b"v1",
                astra_turn_core::file_edit_journal::EditType::Overwrite,
            );
        }
        let h1_dir = tmp.path().join("session-h1").join("file_checkpoints");
        let h1_count_before = std::fs::read_dir(&h1_dir).unwrap().count();
        assert!(h1_count_before >= 1, "h1 dir should have entries");

        executor.set_active_session_id("session-h2");
        let h2_dir = tmp.path().join("session-h2").join("file_checkpoints");
        assert_eq!(
            executor.file_journal.lock_recover().persist_dir(),
            Some(h2_dir.as_path()),
            "persist_dir must redirect to the new session"
        );

        // h1's dir must NOT have been pruned by the rebind.
        let h1_count_after = std::fs::read_dir(&h1_dir).unwrap().count();
        assert_eq!(
            h1_count_before, h1_count_after,
            "rebinding must not touch the old session's dir"
        );
    }

    /// R10.1: rebinding to a different session starts that new session
    /// with a **clean slate** — the old session's in-memory entries
    /// do NOT carry forward into the new session's disk dir.
    ///
    /// Rationale: sessions are isolation boundaries. An entry recorded
    /// under sid1 is logically part of sid1's history. If a user
    /// rebinds to sid2 (e.g. switching working contexts mid-process),
    /// sid2 should not inherit ghost entries that were never part of
    /// its own edit history.
    ///
    /// Before this policy, rebind carried memory forward and
    /// `enable_persistence`'s initial flush wrote those carryover
    /// entries into sid2's dir.
    #[serial_test::serial]
    #[test]
    fn rebind_different_sid_does_not_leak_entries_into_new_dir() {
        let tmp = tempfile::tempdir().unwrap();
        let _guard = CheckpointRootGuard::set(tmp.path());
        let work = tempfile::tempdir().unwrap();
        let file = work.path().join("f.txt");
        std::fs::write(&file, b"v0").unwrap();

        let executor = test_executor().with_active_session_id("session-i1");
        {
            let mut j = executor.file_journal.lock_recover();
            j.record_committed(
                &file,
                "call-i1",
                0,
                Some(b"v0"),
                b"v1",
                astra_turn_core::file_edit_journal::EditType::Overwrite,
            );
        }
        // Confirm sid1 has an entry in memory.
        assert_eq!(executor.file_journal.lock_recover().len(), 1);

        // Rebind to a fresh session.
        executor.set_active_session_id("session-i2");
        let i2_dir = tmp.path().join("session-i2").join("file_checkpoints");

        // In-memory journal starts clean under the new session.
        assert_eq!(
            executor.file_journal.lock_recover().len(),
            0,
            "memory must be cleared on rebind-to-different-sid"
        );
        // sid2's dir must NOT contain sid1's entry.
        let i2_count = std::fs::read_dir(&i2_dir)
            .map(|r| {
                r.flatten()
                    .filter(|e| {
                        e.path().extension().and_then(|x| x.to_str()) == Some("json")
                            && !e.file_name().to_string_lossy().starts_with('.')
                    })
                    .count()
            })
            .unwrap_or(0);
        assert_eq!(
            i2_count, 0,
            "sid2 dir must be empty — sid1 entries must not leak"
        );
    }

    /// T64: `file_checkpoint_dir_for` rejects empty / whitespace session
    /// ids — persistence stays off. We pin this at the function level
    /// rather than through `set_active_session_id`, because an upstream
    /// validator in `session_workspace::workspace_dir` panics on
    /// invalid ids before our code runs (pre-existing defensive panic,
    /// out of scope to redesign here).
    #[test]
    fn file_checkpoint_dir_for_rejects_empty_and_whitespace() {
        assert!(file_checkpoint_dir_for("").is_none());
        assert!(file_checkpoint_dir_for("   ").is_none());
        assert!(file_checkpoint_dir_for("\t\n").is_none());
    }

    /// T65: with the test-only override set, `file_checkpoint_dir_for`
    /// honors it regardless of `HOME` state. We pin this at the function
    /// level rather than through the executor; the executor path goes
    /// through `read_workspace` and other HOME-touching code we can't
    /// isolate cleanly.
    ///
    /// The "HOME fully unset → None" case is not portable: `dirs::home_dir()`
    /// has platform-specific passwd-file fallbacks. Document the
    /// degradation contract by exercising the override path instead.
    #[serial_test::serial]
    #[test]
    fn file_checkpoint_dir_for_override_wins_regardless_of_home() {
        let tmp = tempfile::tempdir().unwrap();
        // SAFETY: test-only; #[serial]; env is serialised.
        let prior = std::env::var("_ASTRA_FILE_CHECKPOINT_ROOT").ok();
        unsafe { std::env::set_var("_ASTRA_FILE_CHECKPOINT_ROOT", tmp.path()) };

        let dir = file_checkpoint_dir_for("test-session");
        let expected = tmp.path().join("test-session").join("file_checkpoints");
        assert_eq!(dir, Some(expected));

        // Restore.
        unsafe {
            match prior {
                Some(v) => std::env::set_var("_ASTRA_FILE_CHECKPOINT_ROOT", v),
                None => std::env::remove_var("_ASTRA_FILE_CHECKPOINT_ROOT"),
            }
        }
    }

    mod aggregate_tests;
    mod build_test_tests;
    mod chain_tests;
    mod code_intel_api_tests;
    mod code_intel_enhancement_tests;
    mod code_intel_integration_tests;
    mod code_intel_tests;
    mod cross_file_caller_tests;
    mod env_tests;
    mod executor_core_tests;
    mod task_execution_tests;

    mod lsp_tests;
    mod read_file_range_tests;
    mod sandbox_tests;
    mod schema_tests;
    mod self_mod_tests;
    mod sleep_tests;
    mod tool_search_tests;
    mod utf16_tests;
    pub(crate) mod worktree_tests;

    #[test]
    fn introspect_rejects_server_explain_selectors_locally() {
        let executor = test_executor();
        for selector in [
            serde_json::json!({"target": "previous"}),
            serde_json::json!({"target": "run", "run_id": "/etc/passwd"}),
        ] {
            let result = executor.handle_introspect(&serde_json::json!({"explain": selector}));
            assert!(
                result.starts_with("Error: Explain selectors require the server capacity"),
                "{result}"
            );
        }
    }

    // ── introspect facet=session_memory (unhappy first) ───────────────

    #[tokio::test]
    async fn introspect_session_memory_uses_authenticated_remote_source() {
        use astra_services::SessionArtifactStore;
        use wiremock::matchers::{body_partial_json, header, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let tmp = tempfile::tempdir().unwrap();
        let _guard = astra_services::session_journal::JournalDirGuard::new(tmp.path());
        let stale = astra_services::local_session_artifact_store()
            .session_path("session-1", "session-memory.md")
            .unwrap();
        std::fs::create_dir_all(stale.parent().unwrap()).unwrap();
        std::fs::write(stale, "stale local state must not be reported").unwrap();
        for (status, present) in [(200, true), (200, false), (503, false)] {
            let server = MockServer::start().await;
            let memory = json!({
                "memory_id":"current", "memory_type":"working", "session_id":"session-1",
                "content":astra_runtime::session_memory::runner::encode_session_memory_entry(
                    "session-1", "## Active Goals\n- Continue review\n")
            });
            let payload = json!({"memories": if present { vec![memory] } else { vec![] }});
            Mock::given(method("POST"))
                .and(path("/memory/retrieve"))
                .and(header("authorization", "Bearer selected-token"))
                .and(body_partial_json(
                    json!({"session_id":"session-1","session_scope":"only"}),
                ))
                .respond_with(if status == 200 {
                    ResponseTemplate::new(status).set_body_json(payload)
                } else {
                    ResponseTemplate::new(status).set_body_json(
                        json!({"detail":"unavailable Bearer synthetic-private-token-0123456789"}),
                    )
                })
                .expect(4)
                .mount(&server)
                .await;
            let executor = test_executor()
                .with_cloud(server.uri(), "selected-token")
                .with_active_session_id("session-1");
            let output = executor
                .execute("introspect", &json!({"facet":"session_memory"}))
                .await;
            assert!(!output.contains("stale local state"), "{output}");
            if status == 200 {
                assert!(
                    output.contains(if present {
                        "Remote session-memory snapshot: present"
                    } else {
                        "Remote session-memory snapshot: not returned"
                    }),
                    "{output}"
                );
            } else {
                assert!(
                    output.contains("Remote session-memory snapshot: unknown"),
                    "{output}"
                );
                assert!(output.contains("unavailable"), "{output}");
                assert!(!output.contains("synthetic-private-token"), "{output}");
            }
            let output = executor
                .execute(
                    "introspect",
                    &json!({"facet":"session_memory", "format":"json"}),
                )
                .await;
            let report: Value = serde_json::from_str(&output).unwrap();
            let _: astra_turn_core::introspect::IntrospectReport =
                serde_json::from_value(report.clone()).unwrap();
            let remote = &report["data_coverage"]["providers"]["remote_session_memory"];
            assert_eq!(
                remote["status"],
                if status == 200 {
                    "available"
                } else {
                    "unavailable"
                }
            );
            if status == 200 {
                assert_eq!(
                    remote["reason"],
                    if present { "present" } else { "not returned" }
                );
                assert_eq!(report["data_coverage"]["overall"], "partial");
            } else {
                assert!(!output.contains("synthetic-private-token"), "{output}");
            }
            assert_eq!(report["data_coverage"], report["view"]["data_coverage"]);
            assert!(
                report["summary"]
                    .as_str()
                    .unwrap()
                    .contains("Remote session-memory snapshot:")
            );
            assert!(
                !report["summary"]
                    .as_str()
                    .unwrap()
                    .contains("Introspect unavailable")
            );
            let cloud = executor
                .execute(
                    "introspect",
                    &json!({"facet":"session_memory", "source_policy":"cloud_only"}),
                )
                .await;
            assert!(cloud.contains("Remote session-memory snapshot:"), "{cloud}");
            assert!(!cloud.contains("local evidence"), "{cloud}");
            let cloud_json = executor
                .execute("introspect", &json!({"facet":"session_memory", "source_policy":"cloud_only", "format":"json"}))
                .await;
            let cloud_json: Value = serde_json::from_str(&cloud_json).unwrap();
            assert!(
                cloud_json["summary"]
                    .as_str()
                    .unwrap()
                    .contains("Remote session-memory snapshot:")
            );
            assert!(
                cloud_json["data_coverage"]["providers"]
                    .get("local_journal")
                    .is_none()
            );
            assert_eq!(
                cloud_json["data_coverage"],
                cloud_json["view"]["data_coverage"]
            );
            let local = executor
                .execute(
                    "introspect",
                    &json!({"facet":"session_memory","source_policy":"local_only"}),
                )
                .await;
            assert!(local.contains("unknown (local evidence only)"), "{local}");
            let local_json = executor
                .execute(
                    "introspect",
                    &json!({"facet":"session_memory","source_policy":"local_only","format":"json"}),
                )
                .await;
            let local_json: Value = serde_json::from_str(&local_json).unwrap();
            assert!(
                local_json["data_coverage"]["providers"]
                    .get("remote_session_memory")
                    .is_none()
            );
            let _ = executor
                .execute(
                    "introspect",
                    &json!({"facet":"session_memory", "source_policy":"live_only"}),
                )
                .await;
            server.verify().await;
        }
    }

    #[test]
    fn introspect_session_memory_missing_observatory_falls_back_to_journal() {
        let tmp = tempfile::tempdir().unwrap();
        let _guard = astra_services::session_journal::JournalDirGuard::new(tmp.path());
        let session_id = "sess-introspect-memory";
        let writer = astra_services::session_journal::JournalWriter::new(session_id).unwrap();
        let breadcrumbs = astra_services::session_journal::SessionMemoryExtractionBreadcrumbs {
            messages_count: Some(13),
            selector_model: Some("haiku".to_string()),
            attempt: Some(1),
            llm_reason: None,
            llm_detail: None,
            persist_detail: None,
        };
        writer
            .append(&astra_services::session_journal::JournalEvent::session_memory_extraction(
                Some(session_id),
                2,
                120,
                astra_services::session_journal::SessionMemoryExtractionOutcome::Errored {
                    reason: astra_services::session_journal::SessionMemoryExtractionErrorReason::LlmError,
                },
                &breadcrumbs,
            ))
            .unwrap();
        let turn_error = astra_services::session_journal::JournalEvent::turn_error(
            Some(session_id),
            2,
            Some("deepseek-v4-pro-anthropic"),
            "continue",
            "[cancelled] user_interrupted",
            0,
        );
        writer.append(&turn_error).unwrap();

        let executor = test_executor().with_active_session_id(session_id);
        let out = executor.handle_introspect(&serde_json::json!({"facet": "session_memory"}));
        assert!(out.contains("source: local_journal"), "{out}");
        assert!(
            out.contains("session_end: not observed in local window"),
            "{out}"
        );
        assert!(out.contains("errored reason=llm_error"), "{out}");
        assert!(
            out.contains("last_turn_error: t2 [cancelled] user_interrupted"),
            "{out}"
        );
    }

    #[test]
    fn introspect_session_memory_bounds_local_history() {
        let tmp = tempfile::tempdir().unwrap();
        let _guard = astra_services::session_journal::JournalDirGuard::new(tmp.path());
        let session_id = "sess-introspect-bounded";
        let writer = astra_services::session_journal::JournalWriter::new(session_id).unwrap();
        let breadcrumbs = astra_services::session_journal::SessionMemoryExtractionBreadcrumbs {
            llm_detail: Some("x".repeat(300_000)),
            ..Default::default()
        };
        writer.append(&astra_services::session_journal::JournalEvent::session_memory_extraction(
            Some(session_id), 1, 1,
            astra_services::session_journal::SessionMemoryExtractionOutcome::Errored {
                reason: astra_services::session_journal::SessionMemoryExtractionErrorReason::LlmError,
            },
            &breadcrumbs,
        )).unwrap();
        let error = format!(
            "Bearer synthetic-private-token-0123456789 {}",
            "x".repeat(4_000)
        );
        writer
            .append(&astra_services::session_journal::JournalEvent::turn_error(
                Some(session_id),
                2,
                None,
                "continue",
                &error,
                0,
            ))
            .unwrap();
        let executor = test_executor().with_active_session_id(session_id);
        let out = executor.handle_introspect(&json!({"facet":"session_memory"}));
        assert!(
            out.contains("source: local_journal (bounded observation window)"),
            "{out}"
        );
        assert!(out.contains("none observed in local window"), "{out}");
        assert!(
            out.contains("Local journal observation was truncated"),
            "{out}"
        );
        assert!(!out.contains("errored reason=llm_error"), "{out}");
        assert!(!out.contains("synthetic-private-token"), "{out}");
        assert!(out.chars().count() < 2_000, "{}", out.chars().count());
    }

    #[test]
    fn introspect_session_memory_journal_shows_fallback_recovery_chain() {
        let tmp = tempfile::tempdir().unwrap();
        let _guard = astra_services::session_journal::JournalDirGuard::new(tmp.path());
        let session_id = "sess-introspect-fallback";
        let writer = astra_services::session_journal::JournalWriter::new(session_id).unwrap();
        let breadcrumbs = astra_services::session_journal::SessionMemoryExtractionBreadcrumbs {
            messages_count: Some(7),
            selector_model: Some("haiku".to_string()),
            attempt: Some(1),
            llm_reason: Some(
                astra_services::session_journal::SessionMemoryExtractionErrorReason::LlmError,
            ),
            llm_detail: Some("http 502: upstream model gateway timed out".to_string()),
            persist_detail: None,
        };
        writer
            .append(&astra_services::session_journal::JournalEvent::session_memory_extraction(
                Some(session_id),
                3,
                180,
                astra_services::session_journal::SessionMemoryExtractionOutcome::Extracted {
                    source: astra_services::session_journal::SessionMemoryExtractionSource::RuleFallback,
                    bytes_written: 42,
                },
                &breadcrumbs,
            ))
            .unwrap();

        let executor = test_executor().with_active_session_id(session_id);
        let out = executor.handle_introspect(&serde_json::json!({"facet": "session_memory"}));
        assert!(out.contains("extracted source=rule_fallback"), "{out}");
        assert!(out.contains("llm_reason=llm_error"), "{out}");
        assert!(
            out.contains("llm_detail=http 502: upstream model gateway timed out"),
            "{out}"
        );
        assert!(out.contains("model=haiku"), "{out}");
    }

    #[test]
    fn introspect_session_memory_journal_surfaces_turn_pipeline_injection() {
        let tmp = tempfile::tempdir().unwrap();
        let _guard = astra_services::session_journal::JournalDirGuard::new(tmp.path());
        let session_id = "sess-introspect-pipeline";
        let writer = astra_services::session_journal::JournalWriter::new(session_id).unwrap();
        writer
            .append(
                &astra_services::session_journal::JournalEvent::context_assembly_recorded(
                    Some(session_id),
                    4,
                    serde_json::json!({
                        "system_prompt": {
                            "session_memory_injected": {
                                "memory_id": "session-memory",
                                "memory_type": "session_memory_llm",
                                "tokens": 27,
                                "relevance_score": 1.0,
                                "content_preview": "Session memory injected into current turn"
                            }
                        },
                        "memory": {
                            "memories_selected": [
                                {"memory_id": "old-1"},
                                {"memory_id": "old-2"}
                            ]
                        }
                    }),
                ),
            )
            .unwrap();

        let executor = test_executor().with_active_session_id(session_id);
        let out = executor.handle_introspect(&serde_json::json!({"facet": "session_memory"}));
        assert!(out.contains("## turn-pipeline session memory"), "{out}");
        assert!(
            out.contains(
                "t4 session_memory=present source=session_memory_llm tokens=27 retrieved_memories=2"
            ),
            "{out}"
        );
    }

    #[test]
    fn introspect_session_memory_unreadable_journal_surfaces_error() {
        let tmp = tempfile::tempdir().unwrap();
        let _guard = astra_services::session_journal::JournalDirGuard::new(tmp.path());
        let session_id = "sess-introspect-unreadable";
        std::fs::create_dir_all(astra_services::session_journal::journal_file_path(
            session_id,
        ))
        .unwrap();

        let executor = test_executor().with_active_session_id(session_id);
        let out = executor.handle_introspect(&serde_json::json!({"facet": "session_memory"}));
        assert!(out.contains("journal unavailable:"), "{out}");
        assert!(
            out.contains("failed to read session journal for sess-introspect-unreadable"),
            "{out}"
        );
        assert!(out.contains("# session-memory diagnostics"), "{out}");
    }
}
