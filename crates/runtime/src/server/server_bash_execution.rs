use std::collections::HashMap;
use std::path::Path;
use std::time::Duration;

use astra_tools::exit_semantics::{classify_command_result, classify_exit};
use serde_json::Value;

use super::tool_execution_binding::WorkspaceBinding;
use super::tool_execution_result::{
    pre_dispatch_rejection_tool_result, tool_timeout_tool_result,
    workspace_path_mismatch_tool_result,
};
use super::tool_workspace_path_guard::server_sandbox_local_path_mismatch;
use crate::tool_sandbox::{
    IsolatedOutput, IsolationConfig, IsolationLevel, SandboxPolicy, filter_environment,
    wrap_command_with_limits,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ServerBashExecutionMode {
    SandboxedProcess,
    IsolatedProcess,
}

/// Maximum allowed length for a bash command string (100 KB).
pub(crate) use astra_core::MAX_SHELL_COMMAND_BYTES as MAX_COMMAND_LENGTH;

pub(crate) fn server_bash_execution_mode(policy: &SandboxPolicy) -> ServerBashExecutionMode {
    match policy.isolation {
        IsolationLevel::Permissive | IsolationLevel::Standard => {
            ServerBashExecutionMode::SandboxedProcess
        }
        IsolationLevel::Strict => ServerBashExecutionMode::IsolatedProcess,
    }
}

pub(crate) async fn execute_server_bash(
    sandbox_policy: &SandboxPolicy,
    workspace_root: &Path,
    workspace_binding: &WorkspaceBinding,
    source_scope: Option<&str>,
    args: &Value,
    cancel_token: Option<&tokio_util::sync::CancellationToken>,
) -> astra_tools::ToolResult {
    if args.get("stdin").is_some() || args.get("yield_time_ms").is_some() {
        return pre_dispatch_rejection_tool_result(
            "Error: interactive shell controls require a session-owned shell; no command was run",
        )
        .with_failure_evidence(astra_core::ToolFailureEvidence::from_error_kind(
            astra_core::ErrorKind::ToolUnavailable,
        ));
    }
    if args.get("run_in_background").is_some()
        || args.get("ready_check").is_some()
        || args.get("background_ttl").is_some()
    {
        return pre_dispatch_rejection_tool_result(
            "Error: managed background fields are unavailable on this server Bash executor; no command was run"
                .to_string(),
        );
    }
    let command = match args.get("command").and_then(|value| value.as_str()) {
        Some(command) => command,
        None => {
            return pre_dispatch_rejection_tool_result("Error: Missing 'command' parameter");
        }
    };
    let workdir = match astra_tools::shell_ops::resolve_bash_workdir(workspace_root, args, None) {
        Ok(workdir) => workdir,
        Err(error) => return pre_dispatch_rejection_tool_result(error.to_string()),
    };
    if let Err(rejection) = astra_tools::shell_ops::validate_prepared_bash_command(
        command,
        &workdir,
        workspace_root,
        args,
        astra_turn_core::permission::path_sensitivity::bash_path_preflight,
    ) {
        return rejection;
    }
    if command.len() > MAX_COMMAND_LENGTH {
        return pre_dispatch_rejection_tool_result(format!(
            "Error: command exceeds maximum length of {} bytes",
            MAX_COMMAND_LENGTH
        ));
    }
    if let Some(reason) =
        server_sandbox_local_path_mismatch(command, workspace_root, workspace_binding)
    {
        return workspace_path_mismatch_tool_result(reason);
    }

    let timeout_secs = args
        .get("timeout")
        .and_then(|value| value.as_f64())
        .unwrap_or(30.0)
        .min(sandbox_policy.max_execution_secs);
    // The authenticated run_script RPC bridge is the sole re-entrant writer
    // route. Its top-level script guard owns this whole callback, including
    // any direct Python writes concurrent with nested Bash, so the callback
    // must neither reacquire that exclusive generation nor mint its own
    // fingerprint receipt.
    let nested_run_script_callback = astra_tools::rpc_bridge::is_run_script_rpc_dispatch();
    let observation_lease = if !command.trim().is_empty() && !nested_run_script_callback {
        match astra_tools::workspace_observation::acquire_workspace_observation_lease_with_options(
            workspace_root,
            cancel_token,
            Duration::from_secs_f64(timeout_secs.max(0.1)),
        )
        .await
        {
            Ok(guard) => Some(guard),
            Err(failure) => {
                if cancel_token.is_some_and(tokio_util::sync::CancellationToken::is_cancelled) {
                    return astra_tools::cancelled_tool_result("bash", false);
                }
                return astra_tools::workspace_lease_failure_tool_result("bash", failure);
            }
        }
    } else {
        None
    };
    if cancel_token.is_some_and(tokio_util::sync::CancellationToken::is_cancelled) {
        return astra_tools::cancelled_tool_result("bash", false);
    }
    // The preimage and the command must share the same ownership interval;
    // otherwise an intervening writer could be undone by a later restore.
    let explicit_source_artifacts = args
        .get(astra_tools::source_preimage::SOURCE_ARTIFACTS_FIELD)
        .is_some();
    let mut source_preimages = match astra_tools::source_preimage::prepare_with_inspection(
        workspace_root,
        args,
        source_scope.unwrap_or_default(),
        #[cfg(unix)]
        workdir.inspection(),
    ) {
        Ok(plan) => plan,
        Err(reason) => return pre_dispatch_rejection_tool_result(format!("Error: {reason}")),
    };
    if source_preimages.is_none() && !explicit_source_artifacts {
        // Inference is advisory; only an explicit declaration is fail-closed.
        if let Some(scope) = source_scope {
            let allow_sources = |paths: &[String]| {
                astra_turn_core::permission::path_sensitivity::bash_path_preflight(
                    astra_tools::shell_ops::BashPreflightRequest::SourceArtifacts {
                        workspace_root,
                        paths,
                    },
                )
                .is_none()
            };
            #[cfg(unix)]
            {
                source_preimages = astra_tools::source_preimage::prepare_inferred_with_inspection(
                    workspace_root,
                    workdir.inspection(),
                    command,
                    scope,
                    &allow_sources,
                )
                .unwrap_or(None);
            }
            #[cfg(not(unix))]
            {
                source_preimages = astra_tools::source_preimage::prepare_inferred(
                    workspace_root,
                    workdir.path(),
                    command,
                    scope,
                    &allow_sources,
                )
                .unwrap_or(None);
            }
        }
    }
    let wrapped_command = wrap_command_with_limits(sandbox_policy, command);

    let mode = server_bash_execution_mode(sandbox_policy);
    let mut config = match mode {
        ServerBashExecutionMode::IsolatedProcess => {
            let mut config = IsolationConfig::strict(workspace_root.to_path_buf());
            config.net_namespace = !sandbox_policy.network_allowed;
            config
        }
        ServerBashExecutionMode::SandboxedProcess => {
            IsolationConfig::sandboxed(workspace_root.to_path_buf())
        }
    };
    workdir.install_on_isolation_config(&mut config);
    apply_policy_limits_to_isolation_config(&mut config, sandbox_policy, timeout_secs);
    let env = server_process_environment(sandbox_policy, workspace_root);
    let output = crate::tool_sandbox::execute_isolated_with_cancel(
        &wrapped_command,
        &env,
        &config,
        cancel_token,
    )
    .await;
    let execution_started = output.execution_started;
    let scope_ownership = output.scope_ownership;
    let result = if output.cancelled {
        let partial = format_server_bash_output(&output, timeout_secs);
        let mut result = astra_tools::cancelled_tool_result("bash", execution_started);
        if execution_started {
            result.output.push_str("\n\nThe command was interrupted; earlier effects may remain. Inspect the current state before retrying.");
        }
        if !partial.is_empty() {
            let safe =
                astra_text_utils::credential_redaction::redact_credentials_for_display(&partial).0;
            result
                .output
                .push_str(&format!("\n\nOutput before interruption:\n{safe}"));
        }
        result
    } else {
        tool_result_from_server_bash_output(output, timeout_secs)
    };
    let mut result = result;
    let fields = result.metadata.get_or_insert_with(Default::default);
    if execution_started {
        astra_tools::execution_outcome::insert_started_execution_fact(fields);
    } else {
        astra_tools::execution_outcome::insert_not_executed_fact(fields);
        fields.insert("side_effects_maybe".into(), Value::Bool(false));
    }
    let coordination_integrity_valid = observation_lease.as_ref().is_none_or(
        astra_tools::workspace_observation::WorkspaceObservationLease::coordination_integrity_valid,
    );
    let mut result = finish_bash_ownership(
        result,
        workspace_root,
        execution_started,
        scope_ownership,
        coordination_integrity_valid,
    );
    astra_tools::shell_ops::attach_bash_workdir_evidence(
        &mut result,
        workspace_root,
        &workdir,
        args,
    );
    attach_source_preimage(result, source_preimages)
}

fn finish_bash_ownership(
    mut result: astra_tools::ToolResult,
    workspace_root: &Path,
    execution_started: bool,
    scope_ownership: Option<astra_sandbox::ScopeOwnership>,
    coordination_integrity_valid: bool,
) -> astra_tools::ToolResult {
    if !coordination_integrity_valid {
        astra_tools::workspace_observation::mark_workspace_observation_unsettled(workspace_root);
        result.is_error = true;
        result.output.push_str("\n\nWorkspace binding changed during Bash execution; inspect its effects before retrying.");
        return result.with_execution_outcome_unknown();
    }
    if execution_started && scope_ownership.is_none() {
        result.is_error = true;
        result.output.push_str("\n\nBash execution started but its final outcome could not be confirmed. Child processes may still be running; inspect the current state before retrying.");
        return result.with_execution_outcome_unknown();
    }
    result
}

fn attach_source_preimage(
    mut result: astra_tools::ToolResult,
    plan: Option<astra_tools::source_preimage::PreparedSourcePreimages>,
) -> astra_tools::ToolResult {
    if let Some(mut plan) = plan {
        let finished = plan.finish();
        if let Some(advisory) = astra_tools::source_preimage::advisory_text(&finished) {
            if !result.output.is_empty() {
                result.output.push_str("\n\n");
            }
            result.output.push_str(&advisory);
        }
        result
            .metadata
            .get_or_insert_with(Default::default)
            .extend(finished);
    }
    result
}

fn server_process_environment(
    sandbox_policy: &SandboxPolicy,
    workspace_root: &Path,
) -> HashMap<String, String> {
    let mut environment = filter_environment(sandbox_policy);
    harden_server_process_environment(&mut environment, workspace_root);
    environment
}

fn harden_server_process_environment(
    environment: &mut HashMap<String, String>,
    workspace_root: &Path,
) {
    // A multi-tenant Server process never lends its host login, SSH agent, or
    // credential-helper configuration to workspace commands. Owner-scoped
    // credentials must arrive through a separately bound provider.
    for key in [
        "SSH_AUTH_SOCK",
        "SSH_AGENT_PID",
        "SSH_ASKPASS",
        "GIT_ASKPASS",
        "GIT_SSH",
        "GIT_SSH_COMMAND",
        "GH_CONFIG_DIR",
        "GNUPGHOME",
        "GPG_AGENT_INFO",
        "DBUS_SESSION_BUS_ADDRESS",
        "XDG_RUNTIME_DIR",
        "XDG_CONFIG_HOME",
        "XDG_DATA_HOME",
        "XDG_STATE_HOME",
    ] {
        environment.remove(key);
    }
    environment.retain(|key, _| {
        key != "GIT_CONFIG_COUNT"
            && !key.starts_with("GIT_CONFIG_KEY_")
            && !key.starts_with("GIT_CONFIG_VALUE_")
    });

    let isolated_home = workspace_root.join(".astra-server-home");
    environment.insert("HOME".to_string(), isolated_home.display().to_string());
    environment.insert(
        "XDG_CONFIG_HOME".to_string(),
        isolated_home.join(".config").display().to_string(),
    );
    environment.insert("GIT_CONFIG_GLOBAL".to_string(), "/dev/null".to_string());
    environment.insert("GIT_CONFIG_NOSYSTEM".to_string(), "1".to_string());
    environment.insert("GIT_TERMINAL_PROMPT".to_string(), "0".to_string());
    environment.insert("GCM_INTERACTIVE".to_string(), "never".to_string());
    environment.insert("GH_PROMPT_DISABLED".to_string(), "true".to_string());
    environment.insert(
        "GIT_SSH_COMMAND".to_string(),
        "ssh -o BatchMode=yes -o IdentityAgent=none -o IdentitiesOnly=yes".to_string(),
    );
}

fn apply_policy_limits_to_isolation_config(
    config: &mut IsolationConfig,
    sandbox_policy: &SandboxPolicy,
    timeout_secs: f64,
) {
    config.timeout = Duration::from_secs_f64(timeout_secs);
    config.max_output_bytes = sandbox_policy.max_output_bytes;
}

pub(crate) fn tool_result_from_server_bash_output(
    output: IsolatedOutput,
    timeout_secs: f64,
) -> astra_tools::ToolResult {
    let descendants_terminated = output.descendants_terminated;
    let mut body = format_server_bash_output(&output, timeout_secs);
    if descendants_terminated {
        if !body.is_empty() && !body.ends_with('\n') {
            body.push('\n');
        }
        body.push_str(
            "\n⚠ Live processes observed in this Bash execution scope were terminated when the call ended. \
             Processes that escaped the scope may still run. This executor provides no process-persistence guarantee.",
        );
    }
    if output.timed_out {
        let result = tool_timeout_tool_result(format!("Error: {body}"));
        return if output.execution_started {
            result.with_failure_evidence(astra_tools::exit_semantics::command_failed_evidence(
                astra_core::ErrorKind::ToolTimeout,
            ))
        } else {
            result
        };
    }
    if output.execution_started && output.exit_code.is_none() {
        return astra_tools::ToolResult::error(format!(
            "Error: the Bash exit status could not be determined. {body}"
        ))
        .with_execution_outcome_unknown();
    }
    if !output.cancelled
        && let Some(hint) = output
            .exit_code
            .and_then(astra_tools::exit_semantics::shell_exit_hint)
    {
        body.push('\n');
        body.push_str(hint);
    }
    let semantics = output.exit_code.map(classify_exit);
    let result_class = classify_command_result(output.exit_code);
    let command_failed = output.exit_code.is_some_and(|code| code != 0)
        || output.exit_code.is_none() && output.stdout.is_empty() && !output.stderr.is_empty();
    let mut result = if command_failed {
        if output.exit_code.is_none() {
            body.insert_str(0, "Error: ");
        }
        astra_tools::ToolResult::error(body)
    } else {
        astra_tools::ToolResult::text(body)
    };
    if command_failed {
        let evidence = if output.cancelled {
            astra_tools::exit_semantics::command_failed_evidence(astra_core::ErrorKind::Cancelled)
        } else {
            astra_tools::exit_semantics::command_exit_failure_evidence(output.exit_code)
        };
        result = result.with_failure_evidence(evidence);
    }
    if let Some(semantics) = semantics {
        result = result.with_exit_semantics(semantics);
    }
    result = result.with_result_class(result_class);
    if let Some(exit_code) = output.exit_code {
        result = result.with_exit_code(exit_code);
        if !output.cancelled && !output.timed_out {
            astra_tools::exit_semantics::insert_stderr_diagnostic(
                result.metadata.get_or_insert_default(),
                &output.stderr,
                &result.output,
            );
        }
    }
    if descendants_terminated {
        let metadata = result.metadata.get_or_insert_with(serde_json::Map::new);
        metadata.insert("background_children_reaped".to_string(), Value::Bool(true));
    }
    result
}

pub(crate) fn format_server_bash_output(output: &IsolatedOutput, timeout_secs: f64) -> String {
    let mut body = String::new();
    if !output.stdout.is_empty() {
        body.push_str(&output.stdout);
    }
    if !output.stderr.is_empty() {
        if !body.is_empty() {
            body.push('\n');
        }
        body.push_str("stderr:\n");
        body.push_str(&output.stderr);
    }
    if let Some(code) = output.exit_code.filter(|&code| code != 0) {
        if !body.is_empty() && !body.ends_with('\n') {
            body.push('\n');
        }
        body.push_str(&astra_tools::exit_semantics::process_exit_status(code));
    }
    if output.stdout_capped || output.stderr_capped {
        if !body.is_empty() && !body.ends_with('\n') {
            body.push('\n');
        }
        body.push_str(&format!(
            "[output capped: {} limit reached]",
            capped_streams_label(output.stdout_capped, output.stderr_capped)
        ));
    }

    if output.timed_out {
        if !body.is_empty() && !body.ends_with('\n') {
            body.push('\n');
        }
        body.push_str(&format!(
            "[bash timed out after {}; partial output shown; earlier effects may remain]",
            format_timeout_seconds(timeout_secs)
        ));
    }

    body
}

fn capped_streams_label(stdout_capped: bool, stderr_capped: bool) -> &'static str {
    match (stdout_capped, stderr_capped) {
        (true, true) => "stdout, stderr",
        (true, false) => "stdout",
        (false, true) => "stderr",
        (false, false) => "output",
    }
}

fn format_timeout_seconds(timeout_secs: f64) -> String {
    let mut text = format!("{timeout_secs:.3}");
    while text.contains('.') && text.ends_with('0') {
        text.pop();
    }
    if text.ends_with('.') {
        text.pop();
    }
    format!("{text}s")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::tool_transport_metadata::TOOL_ERROR_KIND_TOOL_TIMEOUT;

    #[test]
    fn server_bash_execution_mode_is_explicit_from_policy_isolation() {
        assert_eq!(
            server_bash_execution_mode(&SandboxPolicy::permissive("/workspace")),
            ServerBashExecutionMode::SandboxedProcess
        );
        assert_eq!(
            server_bash_execution_mode(&SandboxPolicy::for_project("/workspace")),
            ServerBashExecutionMode::SandboxedProcess
        );
        assert_eq!(
            server_bash_execution_mode(&SandboxPolicy::strict("/workspace")),
            ServerBashExecutionMode::IsolatedProcess
        );
    }

    #[tokio::test]
    async fn server_bash_rejects_unadvertised_managed_background_fields() {
        let workspace = tempfile::tempdir().expect("workspace");
        let policy = SandboxPolicy::permissive(workspace.path());
        let binding = WorkspaceBinding::server_sandbox(workspace.path());
        let result = execute_server_bash(
            &policy,
            workspace.path(),
            &binding,
            None,
            &serde_json::json!({
                "command": "printf should-not-run",
                "run_in_background": true,
                "ready_check": "true"
            }),
            None,
        )
        .await;
        assert!(result.is_error);
        assert!(result.output.contains("unavailable"));
        assert!(!result.output.contains("should-not-run"));
        let metadata = result.metadata.expect("typed pre-dispatch rejection");
        assert_eq!(metadata["disposition"], "rejected");
        assert_eq!(metadata["execution_started"], false);
        assert_eq!(metadata["execution_fact"], "not_executed");
    }

    #[tokio::test]
    async fn server_bash_rejects_unowned_interactive_controls_before_execution() {
        let workspace = tempfile::tempdir().unwrap();
        let policy = SandboxPolicy::permissive(workspace.path());
        let binding = WorkspaceBinding::server_sandbox(workspace.path());
        for args in [
            serde_json::json!({"command":"touch marker","stdin":true}),
            serde_json::json!({"command":"touch marker","yield_time_ms":0}),
        ] {
            let result =
                execute_server_bash(&policy, workspace.path(), &binding, None, &args, None).await;
            assert!(result.is_error, "{result:?}");
            let metadata = result.metadata.unwrap();
            assert_eq!(metadata["execution_fact"], "not_executed");
            assert_eq!(metadata["error_kind"], "tool_unavailable");
            assert!(!workspace.path().join("marker").exists());
        }
    }

    #[tokio::test]
    async fn server_bash_reports_real_nonzero_status_and_partial_output() {
        let workspace = tempfile::tempdir().unwrap();
        let policy = SandboxPolicy::permissive(workspace.path());
        let binding = WorkspaceBinding::server_sandbox(workspace.path());
        for (command, code) in [
            ("cd missing-dir && grep absent /dev/null", 1),
            (
                "yes match | head -1 && cat missing-input > followup-ran",
                141,
            ),
        ] {
            let result = execute_server_bash(
                &policy,
                workspace.path(),
                &binding,
                None,
                &serde_json::json!({"command": command}),
                None,
            )
            .await;
            assert!(result.is_error, "{command}: {result:?}");
            assert_eq!(result.metadata.as_ref().unwrap()["exit_code"], code);
            if code == 141 {
                assert!(result.output.contains("match"), "{result:?}");
                assert!(result.output.contains("may not have run"), "{result:?}");
            } else {
                assert!(result.output.contains("missing-dir"), "{result:?}");
            }
        }
        assert!(!workspace.path().join("followup-ran").exists());
    }

    #[tokio::test]
    async fn server_bash_preserves_admitted_writes_and_rejects_sensitive_reads() {
        let workspace = tempfile::tempdir().unwrap();
        std::fs::create_dir(workspace.path().join(".claude")).unwrap();
        std::fs::write(workspace.path().join(".env"), "synthetic").unwrap();
        let policy = SandboxPolicy::permissive(workspace.path());
        let binding = WorkspaceBinding::server_sandbox(workspace.path());
        for (command, denied) in [
            ("printf admitted > .claude/settings.json", false),
            ("awk 'BEGIN { print \"/etc/example\" }'", false),
            ("cat .env", true),
        ] {
            let result = execute_server_bash(
                &policy,
                workspace.path(),
                &binding,
                None,
                &serde_json::json!({"command":command}),
                None,
            )
            .await;
            assert_eq!(result.is_error, denied, "{command}: {result:?}");
            if denied {
                assert!(
                    result.output.contains("blocked the read operand"),
                    "{result:?}"
                );
            }
        }
        assert_eq!(
            std::fs::read_to_string(workspace.path().join(".claude/settings.json")).unwrap(),
            "admitted"
        );
    }

    #[tokio::test]
    async fn server_bash_policy_rejection_is_not_recorded_as_execution_failure() {
        let workspace = tempfile::tempdir().expect("workspace");
        let policy = SandboxPolicy::permissive(workspace.path());
        let binding = WorkspaceBinding::server_sandbox(workspace.path());
        let result = execute_server_bash(
            &policy,
            workspace.path(),
            &binding,
            None,
            &serde_json::json!({"command": "rm -rf should-not-run"}),
            None,
        )
        .await;

        assert!(result.is_error);
        let metadata = result.metadata.expect("typed policy rejection");
        assert_eq!(metadata["disposition"], "rejected");
        assert_eq!(metadata["execution_started"], false);
        assert_eq!(metadata["execution_fact"], "not_executed");
    }

    #[tokio::test]
    async fn server_bash_honors_call_scoped_workdir() {
        let workspace = tempfile::tempdir().expect("workspace");
        std::fs::create_dir(workspace.path().join("nested")).unwrap();
        let policy = SandboxPolicy::permissive(workspace.path());
        let binding = WorkspaceBinding::server_sandbox(workspace.path());

        let result = execute_server_bash(
            &policy,
            workspace.path(),
            &binding,
            None,
            &serde_json::json!({"command": "pwd", "workdir": "nested"}),
            None,
        )
        .await;

        assert!(!result.is_error, "{result:?}");
        assert_eq!(
            result.metadata.as_ref().unwrap()["bash_workdir"],
            serde_json::json!({
                "requested": "nested",
                "resolved_workspace_relative": "nested"
            })
        );
        assert_eq!(
            result.output.trim(),
            workspace
                .path()
                .join("nested")
                .canonicalize()
                .unwrap()
                .display()
                .to_string()
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn server_bash_cancellation_keeps_safe_partial_output() {
        let workspace = tempfile::tempdir().expect("workspace");
        let root = workspace.path().to_path_buf();
        let policy = SandboxPolicy::permissive(&root);
        let binding = WorkspaceBinding::server_sandbox(&root);
        let cancel = tokio_util::sync::CancellationToken::new();
        let run_cancel = cancel.clone();
        let run_root = root.clone();
        let run = tokio::spawn(async move {
            execute_server_bash(&policy, &run_root, &binding, None,
                &serde_json::json!({"command":"printf 'checkpoint\\n'; printf 'ghp_abcdefghijklmnopqrst'; printf ready > started; sleep 5", "timeout": 5}),
                Some(&run_cancel)).await
        });
        tokio::time::timeout(Duration::from_secs(5), async {
            while !root.join("started").exists() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("command started");
        cancel.cancel();
        let result = tokio::time::timeout(Duration::from_secs(8), run)
            .await
            .unwrap()
            .unwrap();
        assert!(result.is_error);
        assert!(result.output.contains("checkpoint"), "{}", result.output);
        assert!(!result.output.contains("ghp_"));
        assert!(result.output.contains("effects may remain"));
        assert_eq!(result.metadata.unwrap()["cancelled"], true);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn isolated_bash_signal_is_reported_as_failure() {
        let workspace = tempfile::tempdir().expect("workspace");
        // Test the process owner directly; the public tool policy correctly
        // rejects an explicit process-control command before execution.
        let config = IsolationConfig::sandboxed(workspace.path().to_path_buf());
        let output = crate::tool_sandbox::execute_isolated_with_cancel(
            "printf 'started\\n'; kill -9 $$",
            &HashMap::new(),
            &config,
            None,
        )
        .await;
        let result = tool_result_from_server_bash_output(output, 5.0);
        assert!(result.is_error, "{result:?}");
        assert!(result.output.contains("started"), "{}", result.output);
        assert_eq!(result.metadata.unwrap()["exit_code"], 137);
    }

    #[cfg(unix)]
    #[tokio::test]
    #[serial_test::serial(source_preimage_env)]
    async fn server_source_receipt_captures_after_workspace_admission() {
        let workspace = tempfile::tempdir().unwrap();
        let store = tempfile::tempdir().unwrap();
        let old_store = std::env::var_os("_ASTRA_SOURCE_PREIMAGE_ROOT");
        unsafe { std::env::set_var("_ASTRA_SOURCE_PREIMAGE_ROOT", store.path()) };
        let path = workspace.path().join("input.txt");
        std::fs::write(&path, "old").unwrap();
        let lease =
            astra_tools::workspace_observation::acquire_workspace_mutation_lease_with_options(
                workspace.path(),
                None,
                Duration::from_secs(1),
            )
            .await
            .unwrap();
        let policy = SandboxPolicy::permissive(workspace.path());
        let binding = WorkspaceBinding::server_sandbox(workspace.path());
        let args = serde_json::json!({"command":"printf after > input.txt", "source_artifacts":["input.txt"]});
        let mut request = Box::pin(execute_server_bash(
            &policy,
            workspace.path(),
            &binding,
            Some("test:source-admission"),
            &args,
            None,
        ));
        let first_poll = std::future::poll_fn(|cx| {
            std::task::Poll::Ready(std::future::Future::poll(request.as_mut(), cx))
        })
        .await;
        assert!(first_poll.is_pending());
        std::fs::write(&path, "intervening").unwrap();
        drop(lease);
        let result = request.await;
        assert!(!result.is_error, "{result:?}");
        let receipt_id = result.metadata.as_ref().unwrap()["source_preimage"]["receipt_id"]
            .as_str()
            .unwrap();
        astra_tools::source_preimage::prepare_receipt_restore(
            workspace.path(),
            "test:source-admission",
            receipt_id,
        )
        .unwrap()
        .restore()
        .unwrap();
        assert_eq!(std::fs::read_to_string(path).unwrap(), "intervening");
        unsafe {
            if let Some(value) = old_store {
                std::env::set_var("_ASTRA_SOURCE_PREIMAGE_ROOT", value);
            } else {
                std::env::remove_var("_ASTRA_SOURCE_PREIMAGE_ROOT");
            }
        }
    }

    #[tokio::test]
    async fn unavailable_optional_observation_preserves_server_execution_facts() {
        let workspace = tempfile::tempdir().unwrap();
        std::fs::File::create(workspace.path().join("large-output.bin"))
            .unwrap()
            .set_len(64 * 1024 * 1024)
            .unwrap();
        let policy = SandboxPolicy::permissive(workspace.path());
        let binding = WorkspaceBinding::server_sandbox(workspace.path());
        for (command, failed, code) in [
            ("printf ready", false, 0),
            ("printf partial > marker; exit 7", true, 7),
        ] {
            let result = execute_server_bash(
                &policy,
                workspace.path(),
                &binding,
                None,
                &serde_json::json!({"command": command}),
                None,
            )
            .await;
            assert_eq!(result.is_error, failed, "{result:?}");
            let fields = result.metadata.as_ref().unwrap();
            assert_eq!(fields["disposition"], "executed");
            assert_eq!(fields["execution_started"], true);
            assert_eq!(fields["exit_code"], code);
            if !failed {
                assert_eq!(result.output.trim(), "ready");
            }
        }
        assert_eq!(
            std::fs::read_to_string(workspace.path().join("marker")).unwrap(),
            "partial"
        );
    }

    #[test]
    fn server_process_environment_never_inherits_host_vcs_identity() {
        let mut environment = HashMap::from([
            ("HOME".to_string(), "/home/server".to_string()),
            ("SSH_AUTH_SOCK".to_string(), "/run/host-agent".to_string()),
            ("SSH_AGENT_PID".to_string(), "41".to_string()),
            ("GIT_ASKPASS".to_string(), "/opt/host-askpass".to_string()),
            (
                "GH_CONFIG_DIR".to_string(),
                "/home/server/.config/gh".to_string(),
            ),
            ("GIT_CONFIG_COUNT".to_string(), "1".to_string()),
            (
                "GIT_CONFIG_KEY_0".to_string(),
                "credential.helper".to_string(),
            ),
            (
                "GIT_CONFIG_VALUE_0".to_string(),
                "host-keychain".to_string(),
            ),
            ("PATH".to_string(), "/usr/bin".to_string()),
        ]);

        harden_server_process_environment(&mut environment, Path::new("/work/owner-session"));

        assert_eq!(environment["PATH"], "/usr/bin");
        assert_eq!(
            environment["HOME"],
            "/work/owner-session/.astra-server-home"
        );
        for key in [
            "SSH_AUTH_SOCK",
            "SSH_AGENT_PID",
            "GIT_ASKPASS",
            "GH_CONFIG_DIR",
            "GIT_CONFIG_COUNT",
            "GIT_CONFIG_KEY_0",
            "GIT_CONFIG_VALUE_0",
        ] {
            assert!(
                !environment.contains_key(key),
                "{key} must not cross tenants"
            );
        }
        assert_eq!(environment["GIT_CONFIG_GLOBAL"], "/dev/null");
        assert_eq!(environment["GIT_CONFIG_NOSYSTEM"], "1");
        assert_eq!(environment["GIT_TERMINAL_PROMPT"], "0");
        assert!(environment["GIT_SSH_COMMAND"].contains("IdentityAgent=none"));
    }

    #[test]
    fn weak_process_group_does_not_claim_a_workspace_receipt() {
        let workspace = tempfile::tempdir().expect("workspace");
        let delayed_root = workspace.path().to_path_buf();
        let delayed_writer = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(20));
            std::fs::write(delayed_root.join("escaped-late.txt"), "late mutation")
                .expect("delayed escaped writer");
        });

        let result = finish_bash_ownership(
            astra_tools::ToolResult::text(
                "foreground command returned before escaped writer".into(),
            ),
            workspace.path(),
            true,
            Some(astra_sandbox::ScopeOwnership::ForegroundProcessGroup),
            true,
        );

        assert!(
            result
                .metadata
                .as_ref()
                .and_then(|fields| fields.get(astra_tools::workspace_observation::RECEIPT_FIELD))
                .is_none(),
            "an unchanged current chain must not invent a mutation receipt"
        );
        assert_eq!(
            astra_tools::workspace_observation::workspace_observation_is_quarantined(
                workspace.path(),
            ),
            Some(false),
            "weak process ownership alone must not block later work"
        );
        delayed_writer.join().expect("delayed writer thread");
        assert!(workspace.path().join("escaped-late.txt").is_file());
        assert!(
            astra_tools::workspace_observation::WorkspaceFingerprint::capture(workspace.path())
                .is_some(),
            "later work can inspect the current workspace despite the escaped writer"
        );
    }

    #[test]
    fn started_server_bash_without_settled_ownership_reports_unknown() {
        let workspace = tempfile::tempdir().expect("workspace");
        let delayed_root = workspace.path().to_path_buf();
        let delayed_daemon = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(20));
            std::fs::write(delayed_root.join("server-daemon-late.txt"), "late")
                .expect("delayed daemon write");
        });

        let result = finish_bash_ownership(
            astra_tools::ToolResult::text("supervisor disappeared after spawn".into()),
            workspace.path(),
            true,
            None,
            true,
        );

        assert!(
            result
                .metadata
                .as_ref()
                .and_then(|fields| fields.get(astra_tools::workspace_observation::RECEIPT_FIELD))
                .is_none(),
            "unsettled ownership cannot mint a current receipt"
        );
        assert_eq!(
            astra_tools::workspace_observation::workspace_ownership_is_unsettled(workspace.path()),
            Some(false),
            "unknown execution should not permanently block later work"
        );
        assert_eq!(
            result.metadata.as_ref().unwrap()["execution_fact"],
            "unknown"
        );
        delayed_daemon.join().expect("delayed daemon");
        assert!(
            astra_tools::workspace_observation::WorkspaceFingerprint::capture(workspace.path())
                .is_some(),
            "later work can inspect the current workspace"
        );
    }

    #[test]
    fn pre_spawn_server_bash_refusal_does_not_quarantine_workspace() {
        let workspace = tempfile::tempdir().expect("workspace");
        let result = finish_bash_ownership(
            astra_tools::ToolResult::error("sandbox preflight refused execution".into()),
            workspace.path(),
            false,
            None,
            true,
        );

        assert!(result.is_error);
        assert_eq!(
            astra_tools::workspace_observation::workspace_ownership_is_unsettled(workspace.path()),
            Some(false),
            "the executor-owned started bit must distinguish a safe pre-spawn refusal"
        );
    }

    #[test]
    fn bash_isolation_config_consumes_policy_limits() {
        let mut policy = SandboxPolicy::strict("/workspace");
        policy.max_execution_secs = 2.5;
        policy.max_output_bytes = 1234;
        let requested_timeout = 10.0_f64.min(policy.max_execution_secs);
        let mut config = IsolationConfig::strict(std::path::PathBuf::from("/workspace"));

        apply_policy_limits_to_isolation_config(&mut config, &policy, requested_timeout);

        assert_eq!(config.timeout, Duration::from_secs_f64(2.5));
        assert_eq!(config.max_output_bytes, 1234);
    }

    #[test]
    fn bash_timeout_returns_partial_output() {
        let output = IsolatedOutput {
            stdout: "start\n".into(),
            stderr: String::new(),
            exit_code: None,
            timed_out: true,
            cancelled: false,
            execution_started: true,
            stdout_capped: false,
            stderr_capped: false,
            namespace_active: false,
            cgroup_active: false,
            scope_settled: false,
            scope_ownership: None,
            descendants_terminated: false,
        };
        let result = format_server_bash_output(&output, 0.2);
        assert!(result.contains("start"), "got: {result}");
        assert!(result.contains("timed out after 0.2s"), "got: {result}");
        assert!(!result.contains("done"), "got: {result}");
    }

    #[test]
    fn bash_timeout_sets_error_metadata() {
        for started in [false, true] {
            let output = IsolatedOutput {
                stdout: if started {
                    "start\n".into()
                } else {
                    String::new()
                },
                stderr: String::new(),
                exit_code: None,
                timed_out: true,
                cancelled: false,
                execution_started: started,
                stdout_capped: false,
                stderr_capped: false,
                namespace_active: false,
                cgroup_active: false,
                scope_settled: false,
                scope_ownership: None,
                descendants_terminated: false,
            };
            let result = tool_result_from_server_bash_output(output, 0.2);
            assert!(result.is_error, "got: {}", result.output);
            assert_eq!(
                result.output.contains("start"),
                started,
                "{}",
                result.output
            );
            assert!(result.output.contains("timed out after 0.2s"));
            let metadata = result.metadata.expect("tool timeout metadata");
            assert_eq!(metadata["error_kind"], TOOL_ERROR_KIND_TOOL_TIMEOUT);
            assert_eq!(metadata["reason"], TOOL_ERROR_KIND_TOOL_TIMEOUT);
            if started {
                assert_eq!(metadata["recovery_evidence"]["retryable"], false);
            } else {
                assert!(!metadata.contains_key("recovery_evidence"));
            }
            assert!(metadata.get("blocked").is_none(), "{metadata:?}");
        }
    }

    #[test]
    fn bash_nonzero_exit_preserves_status_without_guessing_the_cause() {
        let output = IsolatedOutput {
            stdout: String::new(),
            stderr: String::new(),
            exit_code: Some(1),
            timed_out: false,
            cancelled: false,
            execution_started: true,
            stdout_capped: false,
            stderr_capped: false,
            namespace_active: false,
            cgroup_active: false,
            scope_settled: false,
            scope_ownership: None,
            descendants_terminated: false,
        };
        let result = tool_result_from_server_bash_output(output, 0.2);
        assert!(result.is_error, "{result:?}");
        assert_eq!(
            result.exit_semantics,
            Some(astra_tools::exit_semantics::ExitSemantics::ExecutionError)
        );
        assert_eq!(
            result
                .metadata
                .as_ref()
                .and_then(|metadata| metadata.get("exit_code"))
                .and_then(serde_json::Value::as_i64),
            Some(1)
        );
        assert!(result.output.contains("[exit code: 1]"), "{result:?}");
    }

    #[test]
    fn bash_command_failure_preserves_typed_recovery_evidence() {
        let output = IsolatedOutput {
            stdout: "partial output\nstderr:\nmisleading".into(),
            stderr: "invalid argument".into(),
            exit_code: Some(2),
            timed_out: false,
            cancelled: false,
            execution_started: true,
            stdout_capped: false,
            stderr_capped: false,
            namespace_active: false,
            cgroup_active: false,
            scope_settled: false,
            scope_ownership: None,
            descendants_terminated: false,
        };
        let result = tool_result_from_server_bash_output(output, 0.2);
        assert!(result.is_error, "{result:?}");
        let metadata = result.metadata.expect("command failure metadata");
        assert_eq!(metadata["stderr_diagnostic"], "invalid argument");
        assert_eq!(metadata["error_kind"], "unknown");
        assert_eq!(metadata["recovery_evidence"]["cause"], "command_failed");
        assert_eq!(metadata["exit_semantics"], "execution_error");
    }

    #[test]
    fn server_bash_surfaces_executor_observed_descendant_reaping() {
        let output = IsolatedOutput {
            stdout: "ready\n".into(),
            stderr: String::new(),
            exit_code: Some(0),
            timed_out: false,
            cancelled: false,
            execution_started: true,
            stdout_capped: false,
            stderr_capped: false,
            namespace_active: false,
            cgroup_active: false,
            scope_settled: true,
            scope_ownership: Some(astra_sandbox::ScopeOwnership::ForegroundProcessGroup),
            descendants_terminated: true,
        };
        let result = tool_result_from_server_bash_output(output, 1.0);
        assert!(!result.is_error, "{result:?}");
        assert!(result.output.contains("no process-persistence guarantee"));
        let metadata = result.metadata.expect("typed descendant settlement");
        assert_eq!(metadata["background_children_reaped"], true);
        assert!(!metadata.contains_key("descendant_persistence"));
    }

    #[test]
    fn command_length_exceeds_limit_returns_error() {
        let command = "x".repeat(MAX_COMMAND_LENGTH + 1);
        assert!(command.len() > MAX_COMMAND_LENGTH);
        assert_eq!(MAX_COMMAND_LENGTH, 100 * 1024);
    }

    #[test]
    fn workspace_observation_does_not_attribute_a_partial_failure() {
        let workspace = tempfile::tempdir().expect("workspace");
        std::fs::write(workspace.path().join("generated.txt"), "partial").unwrap();

        let result = finish_bash_ownership(
            astra_tools::ToolResult::error("writer failed after partial output".into()),
            workspace.path(),
            true,
            Some(astra_sandbox::ScopeOwnership::InvocationCgroup),
            true,
        );
        assert!(result.is_error);
        assert!(result.metadata.as_ref().is_none_or(|fields| {
            !fields.contains_key(astra_tools::workspace_observation::RECEIPT_FIELD)
        }));
    }
}
