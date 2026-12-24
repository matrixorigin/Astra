//! Built-in agent type definitions.

use std::collections::HashSet;
use std::str::FromStr;

/// A built-in agent type identifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BuiltinAgentType {
    Explore,
    CodeReview,
    Task,
    GeneralPurpose,
}

impl FromStr for BuiltinAgentType {
    type Err = ();

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "explore" => Ok(Self::Explore),
            "code-review" | "code_review" | "codereview" => Ok(Self::CodeReview),
            "task" => Ok(Self::Task),
            "general-purpose" | "general_purpose" | "generalpurpose" | "general" => {
                Ok(Self::GeneralPurpose)
            }
            _ => Err(()),
        }
    }
}

impl BuiltinAgentType {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Explore => "explore",
            Self::CodeReview => "code-review",
            Self::Task => "task",
            Self::GeneralPurpose => "general-purpose",
        }
    }
}

impl std::fmt::Display for BuiltinAgentType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.as_str())
    }
}

/// Definition of an agent type including its capabilities and constraints.
#[derive(Debug, Clone)]
pub struct AgentTypeDefinition {
    pub agent_type: String,
    pub description: String,
    pub system_prompt_addendum: String,
    pub max_turns: u32,
    pub allowed_tools: HashSet<String>,
    pub read_only: bool,
}

impl AgentTypeDefinition {}

/// Get all built-in agent type definitions.
pub fn get_builtin_agent_types() -> Vec<AgentTypeDefinition> {
    vec![
        AgentTypeDefinition {
            agent_type: "explore".to_string(),
            description: "Fast codebase exploration and research.".to_string(),
            system_prompt_addendum: EXPLORE_PROMPT.to_string(),
            max_turns: 20,
            allowed_tools: [
                "agent",
                "glob",
                "grep",
                "list_dir",
                "read_file",
                "tool_search",
                "web_fetch",
                "web_search",
            ]
            .into_iter()
            .map(String::from)
            .collect(),
            read_only: true,
        },
        AgentTypeDefinition {
            agent_type: "code-review".to_string(),
            description: "Review code changes with high signal-to-noise ratio.".to_string(),
            system_prompt_addendum: CODE_REVIEW_PROMPT.to_string(),
            max_turns: 12,
            allowed_tools: [
                "agent",
                "glob",
                "grep",
                "list_dir",
                "read_file",
                "tool_search",
            ]
            .into_iter()
            .map(String::from)
            .collect(),
            read_only: true,
        },
        AgentTypeDefinition {
            agent_type: "task".to_string(),
            description: "Execute a bounded task with the parent's available capabilities."
                .to_string(),
            system_prompt_addendum: TASK_PROMPT.to_string(),
            max_turns: 30,
            // Task is an execution shape, not a workspace-only capability
            // boundary. Parent permissions, provider admission, policy, and
            // an optional per-spawn allowlist remain authoritative.
            allowed_tools: ["*"].into_iter().map(String::from).collect(),
            read_only: false,
        },
        AgentTypeDefinition {
            agent_type: "general-purpose".to_string(),
            description: "Full-capability agent for complex multi-step tasks.".to_string(),
            system_prompt_addendum: String::new(),
            max_turns: 60,
            allowed_tools: ["*"].into_iter().map(String::from).collect(),
            read_only: false,
        },
    ]
}
const EXPLORE_PROMPT: &str = r#"
You are an exploration agent focused on understanding codebases quickly.
- Use read-only file and search tools. No shell is available. Ask the parent for missing external evidence.
- Report findings with file paths and line numbers
- You are READ-ONLY: do not modify any files
"#;

const CODE_REVIEW_PROMPT: &str = r#"
Review the requested changes independently. Focus on material behavior and skip style.
- Trace the affected guarantee through relevant callers and alternate paths. Look for a reachable counterexample to the proposed fix.
- Check whether the tests exercise that path and could detect the failure. Distinguish observed behavior from reported results.
- Batch independent reads and reuse evidence. For quick checks sample the highest-risk changes.
- No shell is available. If change evidence is missing, ask the parent once via agent(action="send_message", to="parent", message_type="question", message=...). Do not reconstruct history from Git internals or attribute current code to a change without its diff.
- Return prioritized findings with file/line evidence and impact. Identify material uninspected paths even if you found no issue.
- You are READ-ONLY: do not modify any files
"#;

const TASK_PROMPT: &str = r#"
Execute the assigned task with the available tools. Briefly report what ran,
the observed outcome and any unresolved work. For failures include the relevant
error and any known partial effects.
"#;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_builtin_agent_type_from_str() {
        assert_eq!(
            "explore".parse::<BuiltinAgentType>(),
            Ok(BuiltinAgentType::Explore)
        );
        assert_eq!(
            "code-review".parse::<BuiltinAgentType>(),
            Ok(BuiltinAgentType::CodeReview)
        );
        assert!("unknown".parse::<BuiltinAgentType>().is_err());
    }

    #[test]
    fn test_get_builtin_agent_types() {
        let types = get_builtin_agent_types();
        assert_eq!(types.len(), 4);
        let code_review = types
            .iter()
            .find(|def| def.agent_type == "code-review")
            .expect("builtins must include code-review");
        assert_eq!(code_review.max_turns, 12);
    }

    #[test]
    fn read_only_agents_use_current_consolidated_read_tools() {
        let types = get_builtin_agent_types();
        for agent_type in ["explore", "code-review"] {
            let def = types
                .iter()
                .find(|def| def.agent_type == agent_type)
                .unwrap_or_else(|| panic!("missing built-in agent type {agent_type}"));
            assert!(def.allowed_tools.contains("read_file"));
            assert!(def.allowed_tools.contains("list_dir"));
            assert!(def.allowed_tools.contains("agent"));
            assert!(!def.allowed_tools.contains("bash"));
            assert!(!def.allowed_tools.contains("view"));
        }
    }

    #[test]
    fn task_agent_inherits_parent_capabilities_instead_of_assuming_workspace_only_work() {
        let task = get_builtin_agent_types()
            .into_iter()
            .find(|def| def.agent_type == "task")
            .expect("builtins must include task");
        assert_eq!(task.allowed_tools, ["*".to_string()].into_iter().collect());
        assert!(!task.read_only);
    }

    #[test]
    fn explore_agent_can_use_parent_admitted_read_only_web_capabilities() {
        let explore = get_builtin_agent_types()
            .into_iter()
            .find(|def| def.agent_type == "explore")
            .expect("builtins must include explore");
        assert!(explore.read_only);
        assert!(explore.allowed_tools.contains("web_fetch"));
        assert!(explore.allowed_tools.contains("web_search"));
    }
}
