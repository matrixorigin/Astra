//! Pure plan-mode tool policy.
//!
//! Plan mode is a permission overlay, not a separate capability provider:
//! the model should keep a stable tool surface for exploration, while
//! implementation side effects are denied at execution/admission time.

use astra_turn_types::agent_tool_contract::{
    AgentAction, AgentFanoutAction, agent_action_from_args, agent_fanout_action_from_args,
};
use serde_json::Value;

/// Whether `tool_name` is a plan-control tool that must always remain callable.
pub fn is_plan_control_tool(tool_name: &str) -> bool {
    crate::tool::schema::prune::PLAN_MODE_REQUIRED_TOOLS.contains(&tool_name)
}

/// Whether this invocation is plan-authoring/session-local state, not external
/// implementation execution.
fn is_plan_internal_authoring_tool(tool_name: &str, args: &Value) -> bool {
    if is_plan_control_tool(tool_name) {
        return true;
    }

    match tool_name {
        // Result collection can acknowledge an existing delivery. Keep the
        // normal inbox and ownership gates, without permitting new work.
        "agent" => matches!(agent_action_from_args(args), Ok(AgentAction::GetResult)),
        "agent_fanout" => matches!(
            agent_fanout_action_from_args(args),
            Ok(AgentFanoutAction::GetResults)
        ),
        "memory" => matches!(
            args.get("action").and_then(Value::as_str),
            Some("recall" | "expand" | "profile" | "remember" | "update")
        ),
        "task_output" | "task_list" | "start_work" | "propose_work_plan" => true,
        _ => false,
    }
}

/// Tools whose successful call creates runtime/process side effects even when
/// their command text appears read-only.
fn is_persistent_execution_surface(tool_name: &str) -> bool {
    matches!(tool_name, "background_shell")
}

fn is_plan_read_only_bash(args: &Value) -> bool {
    let Some(command) = args.get("command").and_then(Value::as_str) else {
        return false;
    };
    // Preserve the shared policy's harmless fd forwarding, but leave file
    // redirects and all other shell syntax for the strict parser to reject.
    let command = crate::cloud_approval_policy::strip_benign_fd_redirects(command);
    astra_sandbox::parse_plain_bash_commands(&command).is_some_and(|commands| {
        commands
            .iter()
            .all(|words| is_plan_bash_argv_allowed(words))
    })
}

fn is_plan_bash_argv_allowed(words: &[String]) -> bool {
    // These exact validation commands are a historical Plan-mode exception.
    // They can execute project code, so do not extend the exception to flags
    // or additional targets that can change what runs or where it writes.
    match words {
        [tool, action]
            if (tool == "cargo" && matches!(action.as_str(), "check" | "test"))
                || (tool == "make" && matches!(action.as_str(), "check" | "test")) =>
        {
            true
        }
        [tool, ..]
            if matches!(
                tool.as_str(),
                "ls" | "pwd"
                    | "grep"
                    | "find"
                    | "rg"
                    | "cat"
                    | "head"
                    | "tail"
                    | "wc"
                    | "cd"
                    | "git"
            ) =>
        {
            crate::cloud_approval_policy::bash_argv_approval_reason(words).is_none()
        }
        _ => false,
    }
}

/// Returns true when a tool invocation must be blocked while plan authoring is
/// active.
///
/// This is args-aware. For example, `bash {"command":"git status"}` is an
/// observation and stays allowed; `bash {"command":"touch x"}` is execution
/// and is blocked.
pub fn is_plan_mode_blocked_tool(tool_name: &str, args: &Value) -> bool {
    if is_plan_internal_authoring_tool(tool_name, args) {
        return false;
    }
    if is_persistent_execution_surface(tool_name) {
        return true;
    }
    if tool_name == "bash" {
        return !is_plan_read_only_bash(args);
    }
    crate::tool::categories::classify(tool_name, Some(args))
        .category
        .is_mutating()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn plan_mode_uses_args_aware_shell_policy() {
        for command in [
            "git status --short",
            "ls crates",
            "cargo check 2>&1 | head -50",
        ] {
            assert!(
                !is_plan_mode_blocked_tool("bash", &json!({"command": command})),
                "read-only bash command must remain available in plan mode: {command}"
            );
        }

        for command in [
            "touch plan.txt",
            "git push origin main",
            "rm -rf /tmp/stale",
        ] {
            assert!(
                is_plan_mode_blocked_tool("bash", &json!({"command": command})),
                "mutating bash command must be blocked in plan mode: {command}"
            );
        }
    }

    #[test]
    fn plan_mode_rejects_mutating_compound_segments() {
        for command in [
            "ls .; git -C . status; touch plan-write.txt",
            "ls .; git status --short; touch plan-write.txt",
            "ls . && touch plan-write.txt",
            "ls . || touch plan-write.txt",
            "ls . | touch plan-write.txt",
            "ls .\ntouch plan-write.txt",
            "cd . && ls .; touch plan-write.txt",
            "cargo check 2>&1 | head -50; touch plan-write.txt",
            "touch plan-write.txt; ls .",
        ] {
            assert!(
                is_plan_mode_blocked_tool("bash", &json!({"command": command})),
                "mutating compound command must be blocked: {command}"
            );
        }
    }

    #[test]
    fn plan_mode_checks_command_arguments_in_every_segment() {
        for command in [
            "ls .; find . -delete",
            "find . -exec touch plan-write.txt '{}' '+'",
            "ls . && rg --pre touch pattern",
            "git diff --output=plan-write.txt",
            "git -C . diff --output=plan-write.txt",
            "git blame --output=plan-write.txt file.rs",
            "cargo check --config 'build.rustc-wrapper=\"touch\"'",
            "cargo test -- --logfile plan-write.txt",
            "make check -f alternate.mk",
            "make test other-target",
            "cargo checkmate",
            "make testing",
            "git status-malicious",
        ] {
            assert!(
                is_plan_mode_blocked_tool("bash", &json!({"command": command})),
                "unsafe command arguments must be blocked: {command}"
            );
        }
    }

    #[test]
    fn plan_mode_fails_closed_for_unclassified_legacy_forms() {
        for command in [
            "git -C . status",
            "git blame file.rs",
            "cargo check --locked",
            "cargo test -p astra-turn-core",
            "make check -j2",
            "env",
            "ps",
            "sleep 1",
            "echo hello",
        ] {
            assert!(
                is_plan_mode_blocked_tool("bash", &json!({"command": command})),
                "unclassified legacy form must be blocked: {command}"
            );
        }
    }

    #[test]
    fn plan_mode_rejects_redirects_substitutions_and_unverifiable_syntax() {
        for command in [
            "ls > plan-write.txt",
            "ls >> plan-write.txt",
            "ls 2>&1 > plan-write.txt",
            "ls 2>/dev/null; touch plan-write.txt",
            "cat < input.txt",
            "ls $(touch plan-write.txt)",
            "ls `touch plan-write.txt`",
            "ls <(touch plan-write.txt)",
            "ls $HOME",
            "ls & touch plan-write.txt",
            "ls; (touch plan-write.txt)",
            "ls &&",
        ] {
            assert!(
                is_plan_mode_blocked_tool("bash", &json!({"command": command})),
                "unverifiable shell syntax must be blocked: {command}"
            );
        }
        assert!(is_plan_mode_blocked_tool("bash", &json!({})));
        assert!(is_plan_mode_blocked_tool("bash", &json!({"command": ""})));
        assert!(is_plan_mode_blocked_tool("bash", &json!({"command": 5})));
    }

    #[test]
    fn plan_mode_allows_safe_compounds_and_existing_validation_commands() {
        for command in [
            "cd . && ls .; git status --short",
            "git --no-pager diff | head -50",
            "find . -name '*.rs' | head -50",
            "grep '$(touch plan-write.txt)' file.txt",
            "ls 'literal; touch plan-write.txt'",
            "cargo check 2>&1 | head -50",
            "cargo check 2>/dev/null | head -50",
            "cargo test",
            "make check",
            "make test",
        ] {
            assert!(
                !is_plan_mode_blocked_tool("bash", &json!({"command": command})),
                "safe exploration or existing validation must remain available: {command}"
            );
        }
    }

    #[test]
    fn plan_mode_blocks_external_mutations_but_allows_plan_internal_authoring() {
        for (tool, args) in [
            ("agent", json!({"action":"spawn"})),
            ("agent", json!({"action":"send_message"})),
            ("agent_fanout", json!({"action":"stop_group"})),
            ("write_file", json!({"path": "plan.txt", "content": "x"})),
            (
                "str_replace",
                json!({"path": "plan.txt", "old": "a", "new": "b"}),
            ),
            ("multi_edit", json!({"path": "plan.txt", "edits": []})),
            ("delete_file", json!({"path": "plan.txt"})),
            ("rollback_file_edits", json!({"scope": "current_turn"})),
            ("rollback_session_state", json!({"scope": "last_turn"})),
            ("adjust_config", json!({"key": "model", "value": "fast"})),
            ("compress_context", json!({"target_tokens": 1000})),
            ("run_script", json!({"script": "touch plan.txt"})),
            ("rollback_database_snapshots", json!({})),
            ("background_shell", json!({"command": "ls rust"})),
        ] {
            assert!(
                is_plan_mode_blocked_tool(tool, &args),
                "{tool} must be blocked during plan authoring"
            );
        }

        for (tool, args) in [
            ("agent", json!({"action":"list"})),
            ("agent", json!({"action":"get_result", "agent_id":"child"})),
            (
                "agent_fanout",
                json!({"action":"get_results","group_id":"group"}),
            ),
            ("read_file", json!({"path": "src/lib.rs"})),
            ("grep", json!({"pattern": "needle", "path": "src"})),
            ("glob", json!({"pattern": "**/*.rs"})),
            ("list_dir", json!({"path": "src"})),
            ("enter_plan_mode", json!({})),
            ("exit_plan_mode", json!({"plan": "1. inspect"})),
            (
                "propose_work_plan",
                json!({
                    "context_id": "work-plan-context:basis",
                    "additions": [{
                        "item_id": "task-1",
                        "kind": "task",
                        "objective": "Draft the implementation",
                        "expected_result": "The draft is testable"
                    }],
                    "dependencies": []
                }),
            ),
            (
                "memory",
                json!({"action": "remember", "content": "plan context"}),
            ),
            (
                "memory",
                json!({"action": "recall", "query": "plan context"}),
            ),
        ] {
            assert!(
                !is_plan_mode_blocked_tool(tool, &args),
                "{tool} with args {args} should remain available during plan authoring"
            );
        }
    }

    #[test]
    fn plan_mode_blocks_task_control() {
        assert!(is_plan_mode_blocked_tool(
            "task_stop",
            &json!({"task_id": "bg-shell-1"})
        ));
    }
}
