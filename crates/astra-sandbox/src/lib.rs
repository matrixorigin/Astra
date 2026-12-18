//! # Tool Sandbox
//!
//! Security boundary enforcement for agent tool execution.
//!
//! ## Layers
//!
//! 1. **Path validation** — canonicalize and check against project boundary
//! 2. **Command sandboxing** — env filtering, resource limits, restricted bash
//! 3. **Policy engine** — configurable per-session security rules

mod bash_ast;
mod bash_path_words;
mod command;
mod git_safety;
mod grep_options;
pub use grep_options::{GrepFlagValue, grep_option, is_gnu_grep};
mod path;
mod policy;
mod process_isolation;
mod shell_hardening;

// Re-export TrustTier from astra-skills
pub use astra_skills::manifest::TrustTier;

pub use bash_ast::{
    BashLiteralPaths, BashSafetyFinding, BashSafetyReport, bash_has_stable_working_directory,
    bash_is_single_redirected_command, bash_path_syntax, bash_safety_findings,
    check_workspace_removal, first_bash_command_named, has_literal_bash_write_redirect,
    literal_bash_command_name, literal_shell_script, parse_bash_commands_for_path_analysis,
    parse_bash_literal_paths, parse_plain_bash_commands, strip_benign_bash_redirects,
};
pub use bash_path_words::{
    BashPathFormError, BashPathScan, BashPathToken, BashPathWord, bash_home_suffix,
    bash_path_tokens, decode_bash_path_word, mark_literal_bash_path_word, resolve_bash_path_word,
    trim_bash_control_punctuation,
};
pub use command::{
    BashCommandPathOperands, CommandRisk, SandboxCommandError, analyze_command_risks,
    analyze_command_risks_and_findings, analyze_command_risks_in_workspace,
    analyze_command_risks_in_workspace_from, analyze_prepared_command,
    bash_command_backup_write_paths, bash_command_path_operands, filter_environment,
    is_rm_catastrophic_rm_path, sandbox_command, wrap_command_with_limits,
};
pub use git_safety::{
    GitSafetyViolation, is_bare_git_repo, is_soft_violation, validate_git_command,
};
pub use path::{SandboxPathError, canonicalize_parent_and_append, normalize_path, validate_path};
pub use policy::{
    IsolationLevel, SandboxPolicy, SensitivePathRules, is_never_readable_path,
    is_sensitive_directory, is_sensitive_path, is_sensitive_system_dir, sensitive_path_rules,
};
pub use process_isolation::{
    BashInvocationOwner, CgroupGuard, InvocationSupervisor, IsolatedOutput, IsolationConfig,
    OwnedProcess, ProcessEnd, ProcessInput, ProcessInputError, ProcessIoLimits, ProcessOutcome,
    ProcessOutput, ScopeOwnership, ScopeSettlement, apply_cgroup, apply_process_scope,
    execute_isolated, execute_isolated_with_cancel, invocation_supervisor_is_requested,
    process_scope_available, run_invocation_supervisor_if_requested,
};
pub use shell_hardening::{
    DANGEROUS_FILE_PATHS, InternalPathKind, SENSITIVE_ENV_VARS, ShellHardeningConfig,
    build_hardened_command, extract_local_workspace_path_mentions, is_dangerous_file_path,
    is_shell_home_path, is_windows_drive_path, scrub_secrets_from_env,
};

mod workspace_inspection;
#[cfg(unix)]
pub use workspace_inspection::{
    OpenedWorkspaceFile, PinnedWorkspaceInspection, open_directory_beneath, open_filesystem_root,
};

mod sync_process;
pub use sync_process::{
    SyncProcessError, SyncProcessOutput, run_sync_process, run_sync_process_with_cancel,
    run_sync_process_with_stdout,
};

pub use policy::SandboxApprovalScope;
