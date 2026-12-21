//! Isolated (fork) skill executor — runs skills in a separate sub-agent loop.
//!
//! Skills with `context: fork` or `isolated: true` are executed in their own
//! context window with a separate token budget and tool set.
//! Only the summarized result returns to the parent conversation.
//!
//! The actual sub-run execution is delegated to a [`SkillSubRunExecutor`] which
//! is implemented by the Server-owned execution boundary.

use async_trait::async_trait;
use std::sync::Arc;

use crate::manifest::{ExecutionContext, LoadedSkill};
use crate::traits::{SkillError, SkillExecutionContext, SkillExecutionResult, SkillExecutor};

/// Trait for executing isolated skill sub-runs.
///
/// The production implementation is the Server's `ServerSkillSubRunExecutor`.
#[async_trait]
#[allow(clippy::too_many_arguments)]
pub trait SkillSubRunExecutor: Send + Sync {
    /// Run a skill in an isolated sub-agent loop.
    /// Return the child receipt for a known outcome. After dispatch, use
    /// `SkillError::OutcomeUnknown` if no receipt can be confirmed.
    async fn execute_skill_subrun(
        &self,
        skill_name: &str,
        instructions: &str,
        task_context: &str,
        max_tokens: Option<u32>,
        allowed_tools: &[String],
        parent_recursion_depth: u8,
        effort: Option<&str>,
        agent_type: Option<&str>,
        invocation_id: Option<&str>,
        expected_control_epoch: Option<i64>,
        parent_turn_chain_id: Option<&str>,
    ) -> Result<SubRunResult, SkillError>;
}

/// Typed terminal outcome of an isolated skill sub-run.
///
/// This is deliberately separate from the textual output.  A child may have
/// useful partial output while still being interrupted, cancelled, or failed;
/// callers must not infer completion by inspecting that text.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SubRunOutcome {
    /// The child produced its terminal deliverable.
    Completed,
    /// The child stopped at a resumable or otherwise incomplete boundary.
    Interrupted { finish_reason: String },
    /// The child was cancelled before producing a terminal deliverable.
    Cancelled { reason: String },
    /// The child ran but failed before producing a terminal deliverable.
    Failed { error: String },
}

impl SubRunOutcome {
    #[must_use]
    pub fn is_completed(&self) -> bool {
        matches!(self, Self::Completed)
    }

    #[must_use]
    pub fn label(&self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::Interrupted { .. } => "interrupted",
            Self::Cancelled { .. } => "cancelled",
            Self::Failed { .. } => "failed",
        }
    }

    #[must_use]
    pub fn detail(&self) -> Option<&str> {
        match self {
            Self::Completed => None,
            Self::Interrupted { finish_reason } => Some(finish_reason),
            Self::Cancelled { reason } => Some(reason),
            Self::Failed { error } => Some(error),
        }
    }
}

/// Result from a sub-run execution.
#[derive(Clone, Debug)]
pub struct SubRunResult {
    /// Final text output.
    pub output: String,
    /// Tokens consumed by the sub-run.
    pub tokens_used: u32,
    /// Number of agentic loop turns.
    pub turns: u32,
    /// Authoritative terminal outcome.  `output` may be partial for every
    /// non-completed variant.
    pub outcome: SubRunOutcome,
}

/// Executes skills in an isolated sub-agent loop via a [`SkillSubRunExecutor`].
pub struct IsolatedSkillExecutor {
    sub_run_executor: Arc<dyn SkillSubRunExecutor>,
}

impl IsolatedSkillExecutor {
    pub fn new(sub_run_executor: Arc<dyn SkillSubRunExecutor>) -> Self {
        Self { sub_run_executor }
    }
}

#[async_trait]
impl SkillExecutor for IsolatedSkillExecutor {
    async fn execute(
        &self,
        skill: &LoadedSkill,
        context: &SkillExecutionContext,
    ) -> Result<SkillExecutionResult, SkillError> {
        let start = std::time::Instant::now();

        let result = self
            .sub_run_executor
            .execute_skill_subrun(
                &skill.manifest.name,
                &skill.instructions,
                &context.task,
                skill.manifest.max_tokens,
                &skill.manifest.allowed_tools,
                context.recursion_depth,
                skill
                    .manifest
                    .effort
                    .as_ref()
                    .map(|e| e.to_string())
                    .as_deref(),
                skill.manifest.agent_type.as_deref(),
                context
                    .arguments
                    .get("__astra_invocation_id")
                    .map(String::as_str),
                context
                    .arguments
                    .get("__astra_expected_control_epoch")
                    .and_then(|value| value.parse::<i64>().ok()),
                context
                    .arguments
                    .get("__astra_parent_turn_chain_id")
                    .map(String::as_str),
            )
            .await?;

        let duration_ms = start.elapsed().as_millis() as u64;

        let outcome_note = result.outcome.detail().map_or_else(String::new, |detail| {
            format!(
                "\n\n---\n**Sub-run outcome:** `{}` — {}",
                result.outcome.label(),
                detail
            )
        });
        let success = result.outcome.is_completed();
        let error_category = match result.outcome {
            SubRunOutcome::Completed => None,
            SubRunOutcome::Interrupted { .. } => {
                Some(super::super::manifest::SkillErrorKind::Interrupted)
            }
            SubRunOutcome::Cancelled { .. } => {
                Some(super::super::manifest::SkillErrorKind::Cancelled)
            }
            SubRunOutcome::Failed { .. } => {
                Some(super::super::manifest::SkillErrorKind::ExecutionFailed)
            }
        };

        let formatted_output = format!(
            "## Skill Result: {}\n\n{}{}\n\n---\n\
             *Executed in isolated sub-run: {} turns, {} tokens*",
            skill.manifest.name, result.output, outcome_note, result.turns, result.tokens_used,
        );

        Ok(SkillExecutionResult {
            output: formatted_output,
            tokens_used: result.tokens_used,
            turns: result.turns,
            duration_ms,
            success,
            verification_results: Vec::new(),
            error_category,
        })
    }

    fn supports(&self, context: &ExecutionContext) -> bool {
        *context == ExecutionContext::Fork
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::manifest::SkillManifest;
    use std::collections::HashMap;

    struct MockSubRunExecutor;

    #[async_trait]
    impl SkillSubRunExecutor for MockSubRunExecutor {
        async fn execute_skill_subrun(
            &self,
            skill_name: &str,
            _instructions: &str,
            task_context: &str,
            _max_tokens: Option<u32>,
            _allowed_tools: &[String],
            _parent_recursion_depth: u8,
            _effort: Option<&str>,
            _agent_type: Option<&str>,
            _invocation_id: Option<&str>,
            _expected_control_epoch: Option<i64>,
            _parent_turn_chain_id: Option<&str>,
        ) -> Result<SubRunResult, SkillError> {
            Ok(SubRunResult {
                output: format!("Result from {skill_name}: processed '{task_context}'"),
                tokens_used: 500,
                turns: 3,
                outcome: SubRunOutcome::Completed,
            })
        }
    }

    struct InterruptedSubRunExecutor;

    #[async_trait]
    impl SkillSubRunExecutor for InterruptedSubRunExecutor {
        async fn execute_skill_subrun(
            &self,
            _skill_name: &str,
            _instructions: &str,
            _task_context: &str,
            _max_tokens: Option<u32>,
            _allowed_tools: &[String],
            _parent_recursion_depth: u8,
            _effort: Option<&str>,
            _agent_type: Option<&str>,
            _invocation_id: Option<&str>,
            _expected_control_epoch: Option<i64>,
            _parent_turn_chain_id: Option<&str>,
        ) -> Result<SubRunResult, SkillError> {
            Ok(SubRunResult {
                output: "partial review".to_string(),
                tokens_used: 240,
                turns: 2,
                outcome: SubRunOutcome::Interrupted {
                    finish_reason: "budget_exhausted".to_string(),
                },
            })
        }
    }

    #[tokio::test]
    async fn isolated_executor_formats_output() {
        let executor = IsolatedSkillExecutor::new(Arc::new(MockSubRunExecutor));
        let skill = LoadedSkill {
            manifest: SkillManifest {
                name: "deep-review".into(),
                execution_context: ExecutionContext::Fork,
                ..Default::default()
            },
            instructions: "Review everything.".into(),
            instruction_tokens: 10,
            resources: None,
            skill_dir: None,
        };

        let context = SkillExecutionContext {
            task: "Review auth module".into(),
            arguments: HashMap::new(),
            recursion_depth: 0,
        };

        let result = executor.execute(&skill, &context).await.unwrap();
        assert!(result.output.contains("## Skill Result: deep-review"));
        assert!(result.output.contains("3 turns, 500 tokens"));
        assert_eq!(result.turns, 3);
        assert_eq!(result.tokens_used, 500);
    }

    #[tokio::test]
    async fn interrupted_subrun_preserves_partial_output_without_claiming_success() {
        let executor = IsolatedSkillExecutor::new(Arc::new(InterruptedSubRunExecutor));
        let skill = LoadedSkill {
            manifest: SkillManifest {
                name: "deep-review".into(),
                execution_context: ExecutionContext::Fork,
                ..Default::default()
            },
            instructions: "Review everything.".into(),
            instruction_tokens: 10,
            resources: None,
            skill_dir: None,
        };
        let context = SkillExecutionContext {
            task: "Review auth module".into(),
            arguments: HashMap::new(),
            recursion_depth: 0,
        };

        let result = executor.execute(&skill, &context).await.unwrap();

        assert!(!result.success);
        assert_eq!(
            result.error_category,
            Some(crate::manifest::SkillErrorKind::Interrupted)
        );
        assert!(result.output.contains("partial review"));
    }

    // ── Additional executor edge case tests ──────────────────────────────

    struct FailingSubRunExecutor;

    #[async_trait]
    impl SkillSubRunExecutor for FailingSubRunExecutor {
        async fn execute_skill_subrun(
            &self,
            _skill_name: &str,
            _instructions: &str,
            _task_context: &str,
            _max_tokens: Option<u32>,
            _allowed_tools: &[String],
            _parent_recursion_depth: u8,
            _effort: Option<&str>,
            _agent_type: Option<&str>,
            _invocation_id: Option<&str>,
            _expected_control_epoch: Option<i64>,
            _parent_turn_chain_id: Option<&str>,
        ) -> Result<SubRunResult, SkillError> {
            Err(SkillError::OutcomeUnknown("no receipt".into()))
        }
    }

    #[tokio::test]
    async fn isolated_executor_propagates_subrun_error() {
        let executor = IsolatedSkillExecutor::new(Arc::new(FailingSubRunExecutor));
        let skill = LoadedSkill {
            manifest: SkillManifest {
                name: "will-fail".into(),
                execution_context: ExecutionContext::Fork,
                ..Default::default()
            },
            instructions: "Try to do something.".into(),
            instruction_tokens: 10,
            resources: None,
            skill_dir: None,
        };

        let context = SkillExecutionContext {
            task: "test".into(),
            arguments: HashMap::new(),
            recursion_depth: 0,
        };

        let err = executor.execute(&skill, &context).await.unwrap_err();
        assert!(matches!(err, SkillError::OutcomeUnknown(_)));
    }

    #[test]
    fn isolated_executor_supports_fork_only() {
        let executor = IsolatedSkillExecutor::new(Arc::new(MockSubRunExecutor));
        assert!(executor.supports(&ExecutionContext::Fork));
        assert!(!executor.supports(&ExecutionContext::Inline));
    }

    // ── Effort/agent_type threading test ─────────────────────────────────

    /// Mock that captures the effort and agent_type passed to it.
    struct CapturingSubRunExecutor {
        captured_effort: std::sync::Mutex<Option<String>>,
        captured_agent_type: std::sync::Mutex<Option<String>>,
        captured_recursion_depth: std::sync::Mutex<Option<u8>>,
    }

    impl CapturingSubRunExecutor {
        fn new() -> Self {
            Self {
                captured_effort: std::sync::Mutex::new(None),
                captured_agent_type: std::sync::Mutex::new(None),
                captured_recursion_depth: std::sync::Mutex::new(None),
            }
        }
    }

    #[async_trait]
    impl SkillSubRunExecutor for CapturingSubRunExecutor {
        async fn execute_skill_subrun(
            &self,
            _skill_name: &str,
            _instructions: &str,
            _task_context: &str,
            _max_tokens: Option<u32>,
            _allowed_tools: &[String],
            parent_recursion_depth: u8,
            effort: Option<&str>,
            agent_type: Option<&str>,
            _invocation_id: Option<&str>,
            _expected_control_epoch: Option<i64>,
            _parent_turn_chain_id: Option<&str>,
        ) -> Result<SubRunResult, SkillError> {
            *self
                .captured_effort
                .lock()
                .unwrap_or_else(|e| e.into_inner()) = effort.map(String::from);
            *self
                .captured_agent_type
                .lock()
                .unwrap_or_else(|e| e.into_inner()) = agent_type.map(String::from);
            *self
                .captured_recursion_depth
                .lock()
                .unwrap_or_else(|e| e.into_inner()) = Some(parent_recursion_depth);
            Ok(SubRunResult {
                output: "done".into(),
                tokens_used: 100,
                turns: 1,
                outcome: SubRunOutcome::Completed,
            })
        }
    }

    #[tokio::test]
    async fn isolated_executor_threads_effort_and_agent_type() {
        use crate::manifest::EffortLevel;

        let executor_inner = Arc::new(CapturingSubRunExecutor::new());
        let executor = IsolatedSkillExecutor::new(executor_inner.clone());
        let skill = LoadedSkill {
            manifest: SkillManifest {
                name: "threaded".into(),
                execution_context: ExecutionContext::Fork,
                effort: Some(EffortLevel::High),
                agent_type: Some("coder".into()),
                ..Default::default()
            },
            instructions: "Thread test.".into(),
            instruction_tokens: 5,
            resources: None,
            skill_dir: None,
        };

        let context = SkillExecutionContext {
            task: "test effort threading".into(),
            arguments: HashMap::new(),
            recursion_depth: 2,
        };

        let _result = executor.execute(&skill, &context).await.unwrap();

        assert_eq!(
            *executor_inner
                .captured_effort
                .lock()
                .unwrap_or_else(|e| e.into_inner()),
            Some("high".to_string()),
            "effort should be threaded through to SubRunExecutor"
        );
        assert_eq!(
            *executor_inner
                .captured_agent_type
                .lock()
                .unwrap_or_else(|e| e.into_inner()),
            Some("coder".to_string()),
            "agent_type should be threaded through to SubRunExecutor"
        );
        assert_eq!(
            *executor_inner
                .captured_recursion_depth
                .lock()
                .unwrap_or_else(|e| e.into_inner()),
            Some(2),
            "recursion depth should be threaded through to SubRunExecutor"
        );
    }

    #[tokio::test]
    async fn isolated_executor_threads_none_effort() {
        let executor_inner = Arc::new(CapturingSubRunExecutor::new());
        let executor = IsolatedSkillExecutor::new(executor_inner.clone());
        let skill = LoadedSkill {
            manifest: SkillManifest {
                name: "no-effort".into(),
                execution_context: ExecutionContext::Fork,
                effort: None,
                agent_type: None,
                ..Default::default()
            },
            instructions: "No effort.".into(),
            instruction_tokens: 5,
            resources: None,
            skill_dir: None,
        };

        let context = SkillExecutionContext {
            task: "test".into(),
            arguments: HashMap::new(),
            recursion_depth: 0,
        };

        let _result = executor.execute(&skill, &context).await.unwrap();
        assert_eq!(
            *executor_inner
                .captured_effort
                .lock()
                .unwrap_or_else(|e| e.into_inner()),
            None
        );
        assert_eq!(
            *executor_inner
                .captured_agent_type
                .lock()
                .unwrap_or_else(|e| e.into_inner()),
            None
        );
        assert_eq!(
            *executor_inner
                .captured_recursion_depth
                .lock()
                .unwrap_or_else(|e| e.into_inner()),
            Some(0)
        );
    }
}
