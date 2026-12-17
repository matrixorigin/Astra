use serde_json::Value;

/// Public actions exposed by the model-facing `memory` schema.
pub const MEMORY_ACTIONS: &[&str] = &[
    "remember", "recall", "expand", "forget", "update", "reflect", "profile", "feedback",
];

pub const MEMORY_ACTIONS_DISPLAY: &str =
    "remember, recall, expand, forget, update, reflect, profile, feedback";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemoryAction {
    Remember,
    Recall,
    Expand,
    Forget,
    Update,
    Reflect,
    Profile,
    Feedback,
}

impl MemoryAction {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Remember => "remember",
            Self::Recall => "recall",
            Self::Expand => "expand",
            Self::Forget => "forget",
            Self::Update => "update",
            Self::Reflect => "reflect",
            Self::Profile => "profile",
            Self::Feedback => "feedback",
        }
    }
}

pub fn memory_missing_action_message() -> String {
    format!(
        "missing required parameter `action` for `memory`. Retry the same `memory` tool with action set to one of: {MEMORY_ACTIONS_DISPLAY}."
    )
}

pub fn memory_action_type_message() -> &'static str {
    "field `action` for `memory` must be a string"
}

pub fn memory_unknown_action_message(action: &str) -> String {
    format!("unknown `memory` action '{action}'. Use one of: {MEMORY_ACTIONS_DISPLAY}.")
}

pub fn memory_action_from_args(args: &Value) -> Result<MemoryAction, String> {
    match args.get("action") {
        Some(Value::String(action)) if !action.trim().is_empty() => match action.as_str() {
            "remember" => Ok(MemoryAction::Remember),
            "recall" => Ok(MemoryAction::Recall),
            "expand" => Ok(MemoryAction::Expand),
            "forget" => Ok(MemoryAction::Forget),
            "update" => Ok(MemoryAction::Update),
            "reflect" => Ok(MemoryAction::Reflect),
            "profile" => Ok(MemoryAction::Profile),
            "feedback" => Ok(MemoryAction::Feedback),
            other => Err(memory_unknown_action_message(other)),
        },
        Some(Value::String(_)) | None => Err(memory_missing_action_message()),
        Some(_) => Err(memory_action_type_message().to_string()),
    }
}

/// The model must identify the note before writing. Only the explicit HTTP
/// query route may ask Memoria to choose a match.
pub fn correction_target(args: &Value) -> Result<&str, &'static str> {
    let id = args["memory_id"]
        .as_str()
        .ok_or("Update requires the exact memory_id returned by recall.")?;
    validate_correction_request(args, Some(id))?;
    Ok(id)
}

pub fn validate_correction_request(args: &Value, target: Option<&str>) -> Result<(), &'static str> {
    let has = |field: &str| args.get(field).is_some();
    if ["memory_type", "trust_tier", "tags", "importance", "project"]
        .into_iter()
        .any(has)
    {
        return Err("Update changes content only. Omit memory_type, project and other metadata");
    }
    let mixed = ["memory_ids", "selection_id", "scope", "topic"]
        .into_iter()
        .any(has);
    let valid = match target {
        Some(id) => {
            astra_memoria::validate_memory_id(id).is_ok()
                && args.get("memory_id").is_none_or(|value| value == id)
                && !["query", "session_scope", "subject_id", "memory_types"]
                    .into_iter()
                    .any(has)
        }
        None => {
            args.get("memory_id").is_none()
                && args["query"].as_str().is_some_and(|q| !q.trim().is_empty())
        }
    };
    if mixed || !valid {
        return Err(
            "Use one exact memory_id for update. Recall first, then omit query, selection and scope.",
        );
    }
    Ok(())
}

/// A tool call has exactly one selector. Resolve selection receipts before
/// transport. Only explicit IDs can be used as cleanup evidence.
#[derive(Debug)]
pub enum ForgetTarget<'a> {
    Ids(Vec<String>),
    Selection(&'a str),
}

pub fn forget_target(args: &Value) -> Result<ForgetTarget<'_>, &'static str> {
    const INVALID: &str =
        "memory(action=forget) requires exactly one of memory_id, memory_ids or selection_id";
    if args.get("query").is_some() || args.get("scope").is_some() {
        return Err(
            "Forget requires exact IDs or a selection. Recall first and omit query and scope.",
        );
    }
    let values = match (
        args.get("memory_id"),
        args.get("memory_ids"),
        args.get("selection_id"),
        args.get("topic"),
    ) {
        (Some(id), None, None, None) => std::slice::from_ref(id),
        (None, Some(Value::Array(ids)), None, None) if !ids.is_empty() => ids.as_slice(),
        (None, None, Some(Value::String(id)), None) if !id.trim().is_empty() => {
            return Ok(ForgetTarget::Selection(id.trim()));
        }
        _ => return Err(INVALID),
    };
    let mut ids = Vec::new();
    for value in values {
        let id = value.as_str().ok_or(INVALID)?;
        if astra_memoria::validate_memory_id(id).is_err() {
            return Err("memory(action=forget) requires valid, nonempty memory IDs");
        }
        if !ids.iter().any(|existing| existing == id) {
            if ids.len() == astra_memoria::MAX_EXACT_PURGE_IDS {
                return Err("memory purge accepts at most 64 distinct memory_ids");
            }
            ids.push(id.to_owned());
        }
    }
    Ok(ForgetTarget::Ids(ids))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn action_contract_matches_schema_order() {
        let parsed_actions = MEMORY_ACTIONS
            .iter()
            .copied()
            .map(|action| {
                memory_action_from_args(&json!({"action": action}))
                    .expect("schema action must parse")
                    .as_str()
            })
            .collect::<Vec<_>>();
        assert_eq!(parsed_actions, MEMORY_ACTIONS);
    }

    #[test]
    fn action_parser_rejects_missing_blank_wrong_type_and_unknown() {
        let missing = memory_action_from_args(&json!({})).expect_err("missing action must fail");
        assert!(missing.contains("missing required parameter `action`"));
        assert!(missing.contains(MEMORY_ACTIONS_DISPLAY));

        let blank =
            memory_action_from_args(&json!({"action": ""})).expect_err("blank action must fail");
        assert_eq!(blank, missing);

        let wrong_type =
            memory_action_from_args(&json!({"action": 7})).expect_err("wrong type must fail");
        assert_eq!(wrong_type, memory_action_type_message());

        let unknown =
            memory_action_from_args(&json!({"action": "store"})).expect_err("unknown must fail");
        assert!(unknown.contains("unknown `memory` action 'store'"));

        for action in ["focus", "session_audit"] {
            let removed = memory_action_from_args(&json!({"action": action}))
                .expect_err("an action without a backend contract must not remain callable");
            assert!(removed.contains(&format!("unknown `memory` action '{action}'")));
            assert!(!MEMORY_ACTIONS.contains(&action));
        }
    }
}
