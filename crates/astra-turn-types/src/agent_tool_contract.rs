use serde_json::Value;

/// Shared model-facing scope contract, composed at compile time into schemas
/// and receipts so compact projections cannot silently lose the same rule.
#[macro_export]
macro_rules! agent_parent_scope_guidance {
    () => {
        "Do not duplicate delegated work; continue independent user-requested work."
    };
}

pub const AGENT_RUNTIME_TOOL_NAMES: &[&str] = &["agent", "agent_fanout"];
pub const AGENT_ACTIONS: &[&str] = &[
    "spawn",
    "list",
    "get_result",
    "wait",
    "run_chain",
    "send_message",
];
pub const AGENT_ACTIONS_DISPLAY: &str = "spawn, list, get_result, wait, run_chain, send_message";

pub const AGENT_SPAWN_FIELDS: &[&str] = &[
    "action",
    "description",
    "prompt",
    "attach_result",
    "agent_type",
    "requested_model_policy",
    "reasoning",
    "name",
    "initial_turns",
    "max_output_tokens",
    "complexity",
    "isolated",
    "allowed_tools",
    "inherit_prefix",
    "work_item",
    "execution",
    "collaborator_id",
];

pub const AGENT_WAIT_DEFAULT_MS: u64 = 30_000;
pub const AGENT_WAIT_MAX_MS: u64 = 300_000;

/// The producer distinguishes acceptance of a control action from evidence
/// about a child's work. A control receipt never proves task completion.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AgentToolResultFamily {
    ControlReceipt,
    ChildResult,
}

/// Successful control outcomes, each bound to exactly one action. Producers
/// and readers share this contract; these are not child completion statuses.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum AgentControlOutcome {
    #[serde(rename = "launched")]
    SpawnLaunched,
    #[serde(rename = "wait_admitted")]
    WaitAdmitted,
    #[serde(rename = "queued")]
    MessageQueued,
    #[serde(rename = "ok")]
    ListObserved,
    #[serde(rename = "tool_outcomes_observed")]
    ToolOutcomesObserved,
    #[serde(rename = "tool_outcomes_unavailable")]
    ToolOutcomesUnavailable,
}

impl AgentControlOutcome {
    pub fn action(self) -> AgentAction {
        match self {
            Self::SpawnLaunched => AgentAction::Spawn,
            Self::WaitAdmitted => AgentAction::Wait,
            Self::MessageQueued => AgentAction::SendMessage,
            Self::ListObserved => AgentAction::List,
            Self::ToolOutcomesObserved | Self::ToolOutcomesUnavailable => AgentAction::GetResult,
        }
    }
}

/// Accepted current-invocation yield, not evidence that any child completed.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentWaitReceipt {
    pub parent_run_id: String,
    pub tool_call_id: String,
    pub timeout_ms: u64,
}

pub const AGENT_FANOUT_ACTIONS: &[&str] = &["start", "get_results", "stop_slot", "stop_group"];
pub const AGENT_FANOUT_ACTIONS_DISPLAY: &str = "start, get_results, stop_slot, stop_group";
/// Maximum number of fixed fanout slots admitted by the runtime.
///
/// This is part of the runtime contract rather than a UI-only limit: runtime
/// admission and recovered slot identity validation use the same bound so a
/// caller cannot request an unbounded group through another surface. The
/// serialized tool schema remains structurally stable so this safety fix does
/// not churn the prompt-cache prefix.
pub const AGENT_FANOUT_MAX_TARGET_COUNT: u64 = crate::MAX_MODEL_ADMISSION_SLOTS as u64;
pub const AGENT_FANOUT_SLOT_DESCRIPTION_MAX_CHARS: u64 = 256;
pub const AGENT_FANOUT_SLOT_PROMPT_MAX_CHARS: u64 = 4096;

pub fn is_agent_runtime_tool(name: &str) -> bool {
    AGENT_RUNTIME_TOOL_NAMES.contains(&name)
}

/// A provider delivered a tool call whose argument envelope could not be
/// decoded. This is deliberately distinct from a valid object that fails the
/// tool schema: the runtime must not infer executable intent from corrupted
/// text.
pub fn has_malformed_tool_args(args: &Value) -> bool {
    args.get("_parse_error").is_some()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AgentAction {
    Spawn,
    List,
    GetResult,
    Wait,
    RunChain,
    SendMessage,
}

impl AgentAction {
    /// Observes the in-memory child snapshot without consuming deliveries,
    /// collecting outcomes or changing lifecycle state.
    pub fn is_run_observation(self) -> bool {
        matches!(self, Self::List)
    }

    pub fn requires_receive_inbox(self) -> bool {
        !self.is_run_observation()
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Spawn => "spawn",
            Self::List => "list",
            Self::GetResult => "get_result",
            Self::Wait => "wait",
            Self::RunChain => "run_chain",
            Self::SendMessage => "send_message",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AgentFanoutAction {
    Start,
    GetResults,
    StopSlot,
    StopGroup,
}

impl AgentFanoutAction {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Start => "start",
            Self::GetResults => "get_results",
            Self::StopSlot => "stop_slot",
            Self::StopGroup => "stop_group",
        }
    }
}

pub fn agent_missing_action_message() -> String {
    format!(
        "missing required parameter `action` for `agent`. Provide a JSON object with `action` set to one of {AGENT_ACTIONS_DISPLAY}. For a child agent use {{\"action\":\"spawn\",\"description\":\"…\",\"prompt\":\"…\"}}; do not wrap arguments under `spawn` or pass `agents:[...]`."
    )
}

pub fn agent_action_type_message() -> &'static str {
    "field `action` for `agent` must be a string"
}

pub fn agent_unknown_action_message(action: &str) -> String {
    format!("unknown `agent` action '{action}'. Use one of: {AGENT_ACTIONS_DISPLAY}.")
}

pub fn invalid_agent_spawn_wrapper_message() -> &'static str {
    "invalid agent call shape. Use a top-level `action='spawn'` JSON field, not a `spawn` wrapper key. For example: {\"action\":\"spawn\",\"description\":\"…\",\"prompt\":\"…\"}. For parallel fan-out, use the `agent_fanout` JSON schema; do not pass `agents:[...]`."
}

pub fn invalid_agent_agents_payload_message() -> &'static str {
    "unsupported `agents` batch payload for `agent`. Each `agent` call launches exactly one child. Use the `agent_fanout` JSON schema for atomic parallel fan-out."
}

pub fn agent_action_from_args(args: &Value) -> Result<AgentAction, String> {
    reject_malformed_tool_args("agent", args)?;
    match args.get("action") {
        Some(Value::String(action)) if !action.trim().is_empty() => match action.as_str() {
            "spawn" => Ok(AgentAction::Spawn),
            "list" => Ok(AgentAction::List),
            "get_result" => Ok(AgentAction::GetResult),
            "wait" => Ok(AgentAction::Wait),
            "run_chain" => Ok(AgentAction::RunChain),
            "send_message" => Ok(AgentAction::SendMessage),
            other => Err(agent_unknown_action_message(other)),
        },
        Some(Value::String(_)) | None if args.get("spawn").is_some() => {
            Err(invalid_agent_spawn_wrapper_message().to_string())
        }
        Some(Value::String(_)) | None if args.get("agents").is_some() => {
            Err(invalid_agent_agents_payload_message().to_string())
        }
        Some(Value::String(_)) | None => Err(agent_missing_action_message()),
        Some(_) => Err(agent_action_type_message().to_string()),
    }
}

pub fn agent_fanout_missing_action_message() -> String {
    format!(
        "missing required parameter `action` for `agent_fanout`. Provide one JSON object with `action` set to one of {AGENT_FANOUT_ACTIONS_DISPLAY}; follow the advertised schema exactly."
    )
}

pub fn agent_fanout_action_type_message() -> &'static str {
    "field `action` for `agent_fanout` must be a string"
}

pub fn agent_fanout_unknown_action_message(action: &str) -> String {
    format!("unknown `agent_fanout` action '{action}'. Use one of: {AGENT_FANOUT_ACTIONS_DISPLAY}.")
}

pub fn agent_fanout_action_from_args(args: &Value) -> Result<AgentFanoutAction, String> {
    reject_malformed_tool_args("agent_fanout", args)?;
    match args.get("action") {
        Some(Value::String(action)) if !action.trim().is_empty() => match action.as_str() {
            "start" => Ok(AgentFanoutAction::Start),
            "get_results" => Ok(AgentFanoutAction::GetResults),
            "stop_slot" => Ok(AgentFanoutAction::StopSlot),
            "stop_group" => Ok(AgentFanoutAction::StopGroup),
            other => Err(agent_fanout_unknown_action_message(other)),
        },
        Some(Value::String(_)) | None => Err(agent_fanout_missing_action_message()),
        Some(_) => Err(agent_fanout_action_type_message().to_string()),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AgentInvocationSemantics {
    pub run_observation: bool,
    pub receive_inbox: bool,
}

pub fn agent_invocation_semantics(
    name: &str,
    args: &Value,
) -> Result<Option<AgentInvocationSemantics>, String> {
    Ok(match name {
        "agent" => {
            let action = agent_action_from_args(args)?;
            Some(AgentInvocationSemantics {
                run_observation: action.is_run_observation(),
                receive_inbox: action.requires_receive_inbox(),
            })
        }
        "agent_fanout" => {
            agent_fanout_action_from_args(args)?;
            Some(AgentInvocationSemantics {
                run_observation: false,
                receive_inbox: true,
            })
        }
        _ => None,
    })
}

fn reject_malformed_tool_args(tool_name: &str, args: &Value) -> Result<(), String> {
    if !has_malformed_tool_args(args) {
        return Ok(());
    }
    Err(format!(
        "`{tool_name}` arguments were not valid JSON, so the call was not executed. Emit one complete JSON object matching the tool schema; do not serialize arguments as text or include markup."
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn agent_action_contract_matches_schema_order() {
        let parsed_actions = AGENT_ACTIONS
            .iter()
            .copied()
            .map(|action| {
                agent_action_from_args(&json!({"action": action}))
                    .expect("schema action must parse")
                    .as_str()
            })
            .collect::<Vec<_>>();
        assert_eq!(parsed_actions, AGENT_ACTIONS);
    }

    #[test]
    fn agent_fanout_parse_error_is_not_reported_as_missing_action() {
        let raw_payload = "{\"action\":\"start\"";
        let err = agent_fanout_action_from_args(&json!({
            "_parse_error": {"kind": "invalid_json", "executed": false}
        }))
        .unwrap_err();
        assert!(err.contains("agent_fanout"));
        assert!(!err.contains(raw_payload));
    }

    #[test]
    fn agent_runtime_tool_names_are_explicit_contract() {
        assert_eq!(AGENT_RUNTIME_TOOL_NAMES, &["agent", "agent_fanout"]);
        assert!(is_agent_runtime_tool("agent"));
        assert!(is_agent_runtime_tool("agent_fanout"));
        assert!(!is_agent_runtime_tool("task_board"));
    }

    #[test]
    fn agent_fanout_action_contract_matches_schema_order() {
        let parsed_actions = AGENT_FANOUT_ACTIONS
            .iter()
            .copied()
            .map(|action| {
                agent_fanout_action_from_args(&json!({"action": action}))
                    .expect("schema action must parse")
                    .as_str()
            })
            .collect::<Vec<_>>();
        assert_eq!(parsed_actions, AGENT_FANOUT_ACTIONS);
    }

    #[test]
    fn agent_parser_rejects_missing_wrong_type_unknown_and_legacy_shapes() {
        let missing = agent_action_from_args(&json!({})).expect_err("missing action must fail");
        assert!(missing.contains("missing required parameter `action`"));
        assert!(missing.contains(AGENT_ACTIONS_DISPLAY));

        let wrong_type =
            agent_action_from_args(&json!({"action": 7})).expect_err("wrong type must fail");
        assert_eq!(wrong_type, agent_action_type_message());

        let unknown =
            agent_action_from_args(&json!({"action": "batch"})).expect_err("unknown must fail");
        assert!(unknown.contains("unknown `agent` action 'batch'"));

        let wrapper = agent_action_from_args(&json!({"spawn": {"prompt": "x"}}))
            .expect_err("wrapper shape must fail");
        assert!(wrapper.contains("top-level `action='spawn'`"));

        let agents =
            agent_action_from_args(&json!({"agents": []})).expect_err("agents payload must fail");
        assert!(agents.contains("unsupported `agents` batch payload"));
    }

    #[test]
    fn agent_fanout_parser_rejects_missing_wrong_type_and_unknown() {
        let missing =
            agent_fanout_action_from_args(&json!({})).expect_err("missing action must fail");
        assert!(missing.contains("missing required parameter `action`"));
        assert!(missing.contains(AGENT_FANOUT_ACTIONS_DISPLAY));

        let wrong_type =
            agent_fanout_action_from_args(&json!({"action": 7})).expect_err("wrong type must fail");
        assert_eq!(wrong_type, agent_fanout_action_type_message());

        let unknown = agent_fanout_action_from_args(&json!({"action": "spawn"}))
            .expect_err("unknown must fail");
        assert!(unknown.contains("unknown `agent_fanout` action 'spawn'"));
    }
}
