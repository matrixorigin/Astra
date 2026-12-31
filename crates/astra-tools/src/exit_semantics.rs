//! Facts about command execution. A shell's aggregate status does not identify
//! which part of a script ran or explain why it returned a non-zero status.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExitSemantics {
    Success,
    /// A dedicated tool completed normally and found no matching results.
    EmptyResult,
    /// A dedicated tool completed normally with a negative domain answer.
    DomainNegative,
    /// The process owner observed a timeout.
    TimedOut,
    /// The process owner observed cancellation.
    Cancelled,
    /// The process owner observed termination by a signal.
    Signaled,
    /// A command returned a non-zero status or could not be executed.
    ExecutionError,
}

impl ExitSemantics {
    #[must_use]
    pub fn is_tool_error(self) -> bool {
        matches!(
            self,
            Self::TimedOut | Self::Cancelled | Self::Signaled | Self::ExecutionError
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CommandResultClass {
    Success,
    EmptyResult,
    DomainNegative,
    TestFailure,
    EnvFailure,
    ExecutionError,
    Inconclusive,
}

impl CommandResultClass {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::EmptyResult => "empty_result",
            Self::DomainNegative => "domain_negative",
            Self::TestFailure => "test_failure",
            Self::EnvFailure => "env_failure",
            Self::ExecutionError => "execution_error",
            Self::Inconclusive => "inconclusive",
        }
    }

    #[must_use]
    pub fn is_tool_error(self) -> bool {
        matches!(self, Self::EnvFailure | Self::ExecutionError)
    }
}

/// Source-authored evidence for a command that did not complete successfully.
#[must_use]
pub fn command_failed_evidence(kind: astra_core::ErrorKind) -> astra_core::ToolFailureEvidence {
    astra_core::ToolFailureEvidence::new(
        kind,
        astra_core::ToolFailureCause::CommandFailed,
        false,
        vec![astra_core::ToolRecoveryAction::InspectStructuredFailure],
    )
}

/// Preserve a failed command's status evidence only when the executor has
/// an observed nonzero status. An absent status cannot certify an exit.
pub fn command_exit_failure_evidence(exit_code: Option<i32>) -> astra_core::ToolFailureEvidence {
    let kind = if exit_code.is_some_and(|code| code > 0) {
        astra_core::ErrorKind::Unknown
    } else {
        astra_core::ErrorKind::ToolUnavailable
    };
    command_failed_evidence(kind)
}

/// A shell status alone cannot identify the command or cause behind a failure.
#[must_use]
pub fn classify_exit(exit_code: i32) -> ExitSemantics {
    if exit_code == 0 {
        ExitSemantics::Success
    } else {
        ExitSemantics::ExecutionError
    }
}

#[must_use]
pub fn classify_command_result(exit_code: Option<i32>) -> CommandResultClass {
    match exit_code {
        Some(0) => CommandResultClass::Success,
        Some(_) => CommandResultClass::ExecutionError,
        None => CommandResultClass::Inconclusive,
    }
}

/// A command exit is a process observation even if the command failed.
pub fn process_exit_status(exit_code: i32) -> String {
    format!("[exit code: {exit_code}]")
}

/// A drained pipe can end with a partial credential if its producer was
/// interrupted. Use this conservative check only for display redaction.
pub fn shell_output_tail_may_be_partial(exit_code: i32) -> bool {
    exit_code == 23 || (128..256).contains(&exit_code)
}

/// A timeout or an unsettled execution can also carry a process status.
/// Its original diagnostic takes precedence over a shell exit hint.
#[must_use]
pub fn observed_failure_code(
    fields: Option<&serde_json::Map<String, serde_json::Value>>,
) -> Option<i32> {
    let fields = fields?;
    if crate::execution_outcome::outcome_is_unknown(Some(fields))
        || ["cancelled", "timed_out"]
            .iter()
            .any(|key| fields.get(*key).is_some_and(|v| v == true))
    {
        return None;
    }
    let code = i32::try_from(fields.get("exit_code")?.as_i64()?).ok()?;
    (code > 0).then_some(code)
}

/// Only the producer knows which bytes came from stderr. Quote a bounded
/// line already visible in the rendered result. Never copy hidden output
/// into a second channel or interpret a stdout label as a stream boundary.
pub fn insert_stderr_diagnostic(
    fields: &mut serde_json::Map<String, serde_json::Value>,
    stderr: &str,
    rendered: &str,
) {
    if observed_failure_code(Some(fields)).is_none() {
        return;
    }
    // The exit status is authoritative. Quote the end of stderr as evidence,
    // without ranking a shell startup warning or an English keyword as a cause.
    let Some(line) = stderr
        .lines()
        .rev()
        .take(64)
        .map(str::trim)
        .find(|line| !line.is_empty() && line.len() <= 4096)
    else {
        return;
    };
    let (safe, _) = astra_text_utils::credential_redaction::redact_credentials_for_display(line);
    let diagnostic: String = safe
        .chars()
        .take_while(|c| !c.is_control())
        .take(150)
        .collect();
    if !diagnostic.is_empty() && rendered.contains(&diagnostic) {
        fields.insert("stderr_diagnostic".into(), diagnostic.into());
    }
}

/// Context for an observed shell status, without guessing which process failed.
#[must_use]
pub fn shell_exit_hint(exit_code: i32) -> Option<&'static str> {
    match exit_code {
        127 => Some(
            "Exit 127 can mean a command was unavailable. Check the executable or use an available tool.",
        ),
        141 => Some(
            "Exit 141 can indicate SIGPIPE when a pipe closes early. Dependent commands may not have run. Inspect the output and effects before retrying.",
        ),
        _ => None,
    }
}

/// Optional advice must never displace a diagnostic or force a page.
pub fn append_shell_exit_hint(output: &mut String, exit_code: i32, limit: usize) {
    if let Some(hint) = shell_exit_hint(exit_code)
        && output.len() + hint.len() < limit
    {
        output.push('\n');
        output.push_str(hint);
    }
}

#[cfg(test)]
mod tests {
    use super::{CommandResultClass, ExitSemantics, classify_command_result, classify_exit};

    #[test]
    fn stderr_excerpt_must_be_visible_and_belong_to_a_confirmed_failure() {
        let stderr = "error: startup warning\n连接超时\n\n";
        for (code, visible, expected) in [
            (2, stderr, Some("连接超时")),
            (2, "error: startup warning", None),
            (0, stderr, None),
        ] {
            let mut fields = serde_json::Map::from_iter([("exit_code".into(), code.into())]);
            super::insert_stderr_diagnostic(&mut fields, stderr, visible);
            assert_eq!(
                fields
                    .get("stderr_diagnostic")
                    .and_then(serde_json::Value::as_str),
                expected
            );
        }
    }

    #[test]
    fn only_confirmed_failures_supply_exit_advice() {
        use serde_json::json;
        let code = |row: serde_json::Value| super::observed_failure_code(row.as_object());
        assert_eq!(code(json!({"exit_code":127})), Some(127));
        for fields in [
            json!({"exit_code":127,"execution_fact":"unknown"}),
            json!({"exit_code":141,"timed_out":true}),
            json!({"exit_code":141,"cancelled":true}),
            json!({"exit_code":-1}),
            json!({"exit_code":0}),
        ] {
            assert_eq!(code(fields), None);
        }
    }

    #[test]
    fn shell_status_does_not_infer_cause_or_success_from_command_text() {
        for code in [1, 23, 124, 126, 127, 128, 141, 143] {
            assert_eq!(classify_exit(code), ExitSemantics::ExecutionError, "{code}");
            assert_eq!(
                classify_command_result(Some(code)),
                CommandResultClass::ExecutionError,
                "{code}"
            );
        }
        assert_eq!(classify_exit(0), ExitSemantics::Success);
        assert_eq!(
            classify_command_result(Some(0)),
            CommandResultClass::Success
        );
        assert_eq!(
            classify_command_result(None),
            CommandResultClass::Inconclusive
        );
    }
}
