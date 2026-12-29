#![allow(unstable_name_collisions)]
//! # astra-tools
//!
//! Extracted tool execution library for Astra. This crate contains the
//! pure tool logic (file I/O, shell, git, code intelligence, etc.) decoupled
//! from CLI-specific concerns (terminal rendering, MCP dispatch, passive LSP).
//!
//! Both the CLI (`CliToolExecutor`) and the server (`ServerToolExecutor`) depend
//! on this crate and compose its `DefaultToolExecutor` with their own wrappers.

pub mod agent_tool_contract;
pub use astra_turn_types::agent_parent_scope_guidance;
pub mod char_boundary;
pub use char_boundary::CharBoundaryExt;

pub mod ask_user;
pub mod display_sixel;
pub mod memoria;
pub mod schemas;
pub mod session_tool_contract;
pub mod web_fetch;
pub mod web_search;

// run_script is the programmatic tool-calling / code execution RPC bridge.
// It uses Unix domain sockets for the script↔host RPC channel. Windows
// would need named pipes — deferred. Gate the modules so the crate still
// builds cross-platform.
pub mod code_intel;
pub mod config_tool;
pub mod detach;
pub mod env_tools;
pub mod execution_outcome;
pub mod executor;
pub mod exit_semantics;
pub mod fs_ops;
pub mod fuzzy_replacer;
pub mod git_gix;
pub mod internal_artifacts;
pub mod memory_tool_contract;
pub mod relevance_score;
#[cfg(unix)]
pub mod rpc_bridge;
#[cfg(not(unix))]
#[path = "rpc_bridge_non_unix.rs"]
pub mod rpc_bridge;
#[cfg(unix)]
pub mod rtk;
#[cfg(unix)]
pub mod run_script;
pub mod shell_ops;
pub mod shell_output_capture;
pub mod source_preimage;
pub mod tool_engine;
pub mod tool_result_status;
pub mod tool_search;
pub mod workspace_observation;

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Map, Value, json};
use tokio_util::sync::CancellationToken;

pub use ask_user::{
    AskUserAnnotation, AskUserAnswers, AskUserChoice, AskUserPrompt, AskUserQuestion,
    AskUserQuestionAnswer, build_ask_user_prompt_telemetry, build_ask_user_tool_call_audit,
    normalize_ask_user_answers, parse_ask_user_prompt, summarize_ask_user_tool_call,
};

// ─── Core trait ─────────────────────────────────────────────────────────────

/// Result of a single tool execution.
#[derive(Debug, Clone, Default)]
pub struct ToolResult {
    /// Primary text output (shown to LLM and user).
    pub output: String,
    /// Optional structured metadata fields (e.g., for tool_call_end events).
    pub metadata: Option<serde_json::Map<String, Value>>,
    /// Whether this result represents an error condition.
    pub is_error: bool,
    /// Source-authored process outcome. Dedicated tools can identify domain
    /// answers; a generic shell status alone cannot establish their cause.
    pub exit_semantics: Option<exit_semantics::ExitSemantics>,
}

/// Metadata field through which an execution capture owner supplies a stable
/// SHA-256 observation digest computed over the rendered outcome BEFORE
/// attaching a presentation-only retrieval handle (such as a `bg-shell`
/// `task_id` notice). Consumed at the runtime boundary and removed before
/// forwarding metadata to the model.
pub const STABLE_OBSERVATION_DIGEST_FIELD: &str = "stable_observation_digest";

#[must_use]
pub fn compute_stable_observation_digest(rendered_without_handle: &str) -> String {
    use sha2::{Digest, Sha256};
    let mut hash = Sha256::new();
    hash.update(b"astra.stable_observation_digest.v1\0");
    hash.update(rendered_without_handle.as_bytes());
    format!("sha256:{:x}", hash.finalize())
}

#[must_use]
pub fn stable_observation_digest(
    metadata: Option<&serde_json::Map<String, Value>>,
) -> Option<&str> {
    metadata
        .and_then(|fields| fields.get(STABLE_OBSERVATION_DIGEST_FIELD))
        .and_then(Value::as_str)
        .filter(|digest| {
            digest
                .strip_prefix("sha256:")
                .is_some_and(|hex| hex.len() == 64 && hex.bytes().all(|b| b.is_ascii_hexdigit()))
        })
}

/// Metadata field through which a tool producer declares how its output may
/// cross the next model boundary.  This is runtime-owned structured metadata;
/// output text can never opt itself into a presentation policy.
pub const MODEL_RESULT_PRESENTATION_FIELD: &str = "model_result_presentation";
const MODEL_RESULT_PRESENTATION_SCHEMA_VERSION: u64 = 1;
const SOURCE_BOUNDED_MODEL_PROJECTION_KIND: &str = "source_bounded";
const NATIVE_RECOVERY_MODEL_PROJECTION_KIND: &str = "native_recovery";
const SNAPSHOT_MODEL_PROJECTION_KIND: &str = "snapshot";

/// Authority for choosing the model-facing form of a tool result.
///
/// `SourceBounded` means the producer already enforced its own byte/window
/// contract and, when incomplete, emitted a typed continuation.  The generic
/// persistence layer may still retain the full evidence, but must not replace
/// this projection with a second pagination protocol.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ModelResultPresentation {
    #[default]
    Generic,
    /// Use the generic bounded inline projection, but keep recovery with the
    /// source tool instead of substituting a generic artifact protocol.
    NativeRecovery,
    /// Preserve a bounded view and identify the exact retained snapshot when
    /// the view omits evidence. The handle itself grants no read authority.
    Snapshot,
    SourceBounded,
}

#[must_use]
pub fn model_result_presentation(
    metadata: Option<&serde_json::Map<String, Value>>,
) -> ModelResultPresentation {
    let Some(contract) = metadata.and_then(|fields| fields.get(MODEL_RESULT_PRESENTATION_FIELD))
    else {
        return ModelResultPresentation::Generic;
    };
    if contract.get("schema_version").and_then(Value::as_u64)
        != Some(MODEL_RESULT_PRESENTATION_SCHEMA_VERSION)
    {
        return ModelResultPresentation::Generic;
    }
    match contract.get("kind").and_then(Value::as_str) {
        Some(SOURCE_BOUNDED_MODEL_PROJECTION_KIND) => ModelResultPresentation::SourceBounded,
        Some(NATIVE_RECOVERY_MODEL_PROJECTION_KIND) => ModelResultPresentation::NativeRecovery,
        Some(SNAPSHOT_MODEL_PROJECTION_KIND) => ModelResultPresentation::Snapshot,
        _ => ModelResultPresentation::Generic,
    }
}

impl ToolResult {
    /// Convenience constructor for a plain text result.
    pub fn text(output: String) -> Self {
        Self {
            output,
            metadata: None,
            is_error: false,
            exit_semantics: None,
        }
    }

    /// Convenience constructor for an error result.
    pub fn error(message: String) -> Self {
        Self {
            output: message,
            metadata: None,
            is_error: true,
            exit_semantics: None,
        }
    }

    /// Declare that this successful output is already a bounded model
    /// projection with source-owned continuation semantics.
    #[must_use]
    pub fn with_source_bounded_model_projection(mut self) -> Self {
        if self.is_error {
            return self;
        }
        self.metadata
            .get_or_insert_with(serde_json::Map::new)
            .insert(
                MODEL_RESULT_PRESENTATION_FIELD.to_string(),
                json!({
                    "schema_version": MODEL_RESULT_PRESENTATION_SCHEMA_VERSION,
                    "kind": SOURCE_BOUNDED_MODEL_PROJECTION_KIND,
                }),
            );
        self
    }

    /// Keep the generic bounded inline view while delegating any follow-up
    /// windowing to the producer's native API.
    #[must_use]
    pub fn with_native_recovery_model_projection(mut self) -> Self {
        if self.is_error {
            return self;
        }
        self.metadata
            .get_or_insert_with(serde_json::Map::new)
            .insert(
                MODEL_RESULT_PRESENTATION_FIELD.to_string(),
                json!({
                    "schema_version": MODEL_RESULT_PRESENTATION_SCHEMA_VERSION,
                    "kind": NATIVE_RECOVERY_MODEL_PROJECTION_KIND,
                }),
            );
        self
    }

    /// Preserve a bounded snapshot together with its immutable recovery identity.
    #[must_use]
    pub fn with_snapshot_model_projection(mut self) -> Self {
        if !self.is_error {
            self.metadata
                .get_or_insert_with(serde_json::Map::new)
                .insert(
                    MODEL_RESULT_PRESENTATION_FIELD.to_string(),
                    json!({
                        "schema_version": MODEL_RESULT_PRESENTATION_SCHEMA_VERSION,
                        "kind": SNAPSHOT_MODEL_PROJECTION_KIND,
                    }),
                );
        }
        self
    }

    /// Attach source-authored structured recovery evidence. Consumers surface
    /// this to the model as advisory context; it does not authorize retries or
    /// tool-surface mutation.
    pub fn with_failure_evidence(mut self, evidence: astra_core::ToolFailureEvidence) -> Self {
        self.is_error = true;
        let metadata = self.metadata.get_or_insert_with(serde_json::Map::new);
        metadata.insert(
            "error_kind".to_string(),
            Value::String(evidence.kind.as_str().to_string()),
        );
        if let Ok(value) = serde_json::to_value(evidence) {
            metadata.insert("recovery_evidence".to_string(), value);
        }
        self
    }

    /// Reject an invocation only when its owner proves execution never began.
    /// A failed or unchanged workspace alone does not establish this fact.
    #[must_use]
    pub fn with_execution_not_started(mut self) -> Self {
        execution_outcome::insert_not_executed_fact(self.metadata.get_or_insert_with(Map::new));
        self
    }

    /// The caller lost the result after dispatch; effects may have occurred.
    #[must_use]
    pub fn with_execution_outcome_unknown(mut self) -> Self {
        self.is_error = true;
        self.exit_semantics = Some(exit_semantics::ExitSemantics::ExecutionError);
        let fields = self.metadata.get_or_insert_with(Map::new);
        execution_outcome::insert_unknown_execution_fact(fields);
        fields.insert("exit_semantics".into(), json!("execution_error"));
        fields.insert("result_class".into(), json!("execution_error"));
        self
    }

    /// Attach exit-code semantics while preserving the existing output/error shape.
    pub fn with_exit_semantics(mut self, semantics: exit_semantics::ExitSemantics) -> Self {
        self.exit_semantics = Some(semantics);
        let metadata = self.metadata.get_or_insert_with(serde_json::Map::new);
        metadata.insert(
            "exit_semantics".to_string(),
            Value::String(
                serde_json::to_value(semantics)
                    .ok()
                    .and_then(|v| v.as_str().map(ToString::to_string))
                    .unwrap_or_else(|| format!("{semantics:?}").to_ascii_lowercase()),
            ),
        );
        self
    }

    /// Mark a structured writer result only after its owner has committed
    /// different bytes. This is an execution fact, not a success-message
    /// heuristic; consumers still require fresh post-mutation verification.
    pub fn with_workspace_mutation_applied(mut self) -> Self {
        self.metadata
            .get_or_insert_with(Map::new)
            .insert("workspace_mutation_applied".to_string(), Value::Bool(true));
        self
    }

    /// Mark a failed structured-writer result only when its owner knows the
    /// invocation made no workspace mutation. Absence remains unknown; it is
    /// not equivalent to `false`.
    pub fn with_workspace_mutation_not_applied(mut self) -> Self {
        self.metadata
            .get_or_insert_with(Map::new)
            .insert("workspace_mutation_applied".to_string(), Value::Bool(false));
        self
    }

    /// Mark the owner-side result of a complete-state writer whose exact
    /// requested target was already present.  This marker is intentionally
    /// local to the executor; the workspace-owning boundary must bind it to a
    /// normalized target before it becomes a portable live receipt.
    pub fn with_workspace_desired_state_converged(
        mut self,
        requested_state: workspace_observation::WorkspaceFileStateIdentity,
        desired_state: workspace_observation::WorkspaceFileStateIdentity,
    ) -> Self {
        self.metadata.get_or_insert_with(Map::new).insert(
            workspace_observation::DESIRED_STATE_CONVERGED_FIELD.to_string(),
            workspace_observation::workspace_desired_state_convergence_marker(
                &requested_state,
                &desired_state,
            ),
        );
        self
    }

    /// Report that a multi-target mutation committed some targets before a
    /// later target failed. This is deliberately distinct from `applied`:
    /// callers must quarantine/re-observe the workspace rather than treating
    /// the failed result as a completed write.
    pub fn with_workspace_mutation_partial(mut self, paths: Vec<String>) -> Self {
        let metadata = self.metadata.get_or_insert_with(Map::new);
        metadata.insert("workspace_mutation_partial".to_string(), Value::Bool(true));
        metadata.insert(
            "workspace_mutation_partial_paths".to_string(),
            Value::Array(paths.iter().cloned().map(Value::String).collect()),
        );
        // A partial commit is a quarantine fact only when it came from the
        // owner-side typed multi-path writer.  Keep the provenance beside the
        // legacy boolean so remote/runtime consumers can reject lookalike
        // metadata from MCP or arbitrary tools.
        metadata.insert(
            workspace_observation::OBSERVED_FIELD.to_string(),
            Value::Bool(true),
        );
        metadata.insert(
            workspace_observation::SCOPE_FIELD.to_string(),
            Value::String(workspace_observation::BOUND_WORKSPACE_SCOPE.to_string()),
        );
        metadata.insert(
            workspace_observation::RECEIPT_FIELD.to_string(),
            serde_json::json!({
                "schema": "workspace_mutation_partial_receipt.v1",
                "source": "typed_multi_path_writer",
                "scope": workspace_observation::BOUND_WORKSPACE_SCOPE,
                "changed": true,
                "ownership": "typed_multi_path_writer",
                "paths": paths,
            }),
        );
        self
    }

    /// Attach output-aware command result classification for downstream trace/harness use.
    pub fn with_result_class(mut self, result_class: exit_semantics::CommandResultClass) -> Self {
        let metadata = self.metadata.get_or_insert_with(serde_json::Map::new);
        metadata.insert(
            "result_class".to_string(),
            Value::String(result_class.as_str().to_string()),
        );
        self
    }

    /// Attach a process exit code as structured metadata.
    pub fn with_exit_code(mut self, exit_code: i32) -> Self {
        let metadata = self.metadata.get_or_insert_with(serde_json::Map::new);
        metadata.insert(
            "exit_code".to_string(),
            Value::Number(serde_json::Number::from(exit_code)),
        );
        self
    }
}

/// Stable model-facing result for cooperative tool cancellation.
///
/// Cancellation is a terminal control outcome, not an unclassified tool
/// failure. Keep the envelope in the shared tools crate so CLI, edge, and
/// server-local executors cannot drift into different plain-text contracts.
pub const TOOL_ERROR_KIND_CANCELLED: &str = "cancelled";
pub const TOOL_ERROR_KIND_WORKSPACE_UNAVAILABLE: &str = "workspace_unavailable";
pub const TOOL_ERROR_KIND_WORKSPACE_OWNERSHIP_UNSETTLED: &str = "workspace_ownership_unsettled";
pub const TOOL_ERROR_KIND_WORKSPACE_BINDING_UNAVAILABLE: &str = "workspace_binding_unavailable";
pub const TOOL_ERROR_KIND_WORKSPACE_HOST_UNSUPPORTED: &str = "workspace_host_unsupported";
pub const TOOL_ERROR_KIND_WORKSPACE_EFFECT_UNSETTLED: &str = "workspace_effect_unsettled";
pub const TOOL_ERROR_KIND_WORKSPACE_EFFECT_UNDECLARED: &str = "workspace_effect_undeclared";

/// Fence the next physical dispatch using a caller-selected monotonic cutoff.
/// An acknowledged interaction is not a terminal result: if a prior call
/// started, retain uncertainty instead of claiming the whole invocation never ran.
pub fn dispatch_deadline_result(
    deadline: Option<std::time::Instant>,
    execution_started: bool,
) -> Option<ToolResult> {
    deadline.filter(|deadline| tokio::time::Instant::now().into_std() >= *deadline)?;
    let mut fields = Map::from_iter([
        (
            "error_kind".into(),
            json!(astra_core::ErrorKind::BudgetExhausted.as_str()),
        ),
        ("execution_started".into(), json!(execution_started)),
        ("side_effects_maybe".into(), json!(execution_started)),
        ("retryable".into(), json!(false)),
    ]);
    let message = if execution_started {
        fields.insert("executed".into(), Value::Null);
        fields.insert("execution_fact".into(), json!("unknown"));
        "The run admission deadline expired before a continuation. An earlier call started; its outcome remains unresolved and no further call was dispatched."
    } else {
        fields.insert("executed".into(), json!(false));
        fields.insert(
            "rejection_code".into(),
            json!("execution_time_budget_exhausted"),
        );
        "The run admission deadline expired before dispatch; the tool was not executed."
    };
    let mut output = fields.clone();
    output.insert("error".into(), json!(message));
    Some(ToolResult {
        output: Value::Object(output).to_string(),
        metadata: Some(fields),
        is_error: true,
        exit_semantics: None,
    })
}

pub fn cancelled_tool_result(name: &str, execution_started: bool) -> ToolResult {
    let message = if execution_started {
        format!("Tool '{name}' cancelled before completion")
    } else {
        format!("Tool '{name}' not executed: run was cancelled")
    };
    ToolResult {
        output: json!({
            "status": "cancelled",
            "error_kind": TOOL_ERROR_KIND_CANCELLED,
            "error": message,
            "retryable": false,
            "next_action": "stop_or_resume_parent_turn",
        })
        .to_string(),
        metadata: Some(cancelled_tool_result_fields(execution_started)),
        is_error: true,
        exit_semantics: Some(exit_semantics::ExitSemantics::ExecutionError),
    }
}

/// Cancellation with no terminal receipt leaves execution unresolved.
pub fn cancelled_tool_result_without_receipt(
    message: String,
    side_effects_maybe: bool,
) -> ToolResult {
    let next_action = if side_effects_maybe {
        "inspect_effects_before_retry"
    } else {
        "stop_or_resume_parent_turn"
    };
    let mut result = ToolResult {
        output: json!({
            "status": "cancelled",
            "error_kind": TOOL_ERROR_KIND_CANCELLED,
            "error": message,
            "executed": null,
            "execution_fact": "unknown",
            "side_effects_maybe": side_effects_maybe,
            "retryable": false,
            "next_action": next_action,
        })
        .to_string(),
        metadata: Some(cancellation_fields()),
        is_error: true,
        exit_semantics: None,
    }
    .with_execution_outcome_unknown();
    let fields = result.metadata.get_or_insert_default();
    fields.insert("side_effects_maybe".into(), Value::Bool(side_effects_maybe));
    fields.insert("next_action".into(), json!(next_action));
    result
}

fn cancellation_fields() -> Map<String, Value> {
    Map::from_iter([
        ("status".to_string(), json!(TOOL_ERROR_KIND_CANCELLED)),
        ("error_kind".to_string(), json!(TOOL_ERROR_KIND_CANCELLED)),
        ("reason".to_string(), json!(TOOL_ERROR_KIND_CANCELLED)),
        ("cancelled".to_string(), Value::Bool(true)),
        ("retryable".to_string(), Value::Bool(false)),
    ])
}

pub(crate) fn cancelled_tool_result_fields(execution_started: bool) -> Map<String, Value> {
    let mut fields = cancellation_fields();
    if execution_started {
        execution_outcome::insert_started_execution_fact(&mut fields);
    } else {
        execution_outcome::insert_not_executed_fact(&mut fields);
        fields.insert("side_effects_maybe".into(), Value::Bool(false));
    }
    fields
}

/// A workspace lease admission failure is a fact about scheduling, not a
/// failed tool invocation.  Keep it structured so the invocation ledger can
/// record “not executed, retryable” without every transport inventing its own
/// prose-only variant.
pub fn workspace_lease_unavailable_tool_result(name: &str) -> ToolResult {
    workspace_lease_result(
        TOOL_ERROR_KIND_WORKSPACE_UNAVAILABLE,
        format!(
            "Tool '{name}' was not executed because its workspace is temporarily unavailable; retry after the active workspace operation finishes"
        ),
        true,
    )
}

/// Preserve the reason for a failed workspace admission. Contention is safe
/// to retry; an unsettled owner or a missing binding is not. This keeps the
/// model-facing contract typed without making every lease caller duplicate
/// the classification logic.
pub fn workspace_lease_unavailable_tool_result_for_workspace(
    name: &str,
    workspace_root: &Path,
) -> ToolResult {
    workspace_lease_failure_tool_result(
        name,
        workspace_observation::classify_workspace_lease_failure(workspace_root),
    )
}

/// Project the failure observed by admission, without inferring it from later
/// workspace state. Process-wide watcher capacity is distinct from contention.
pub fn workspace_lease_failure_tool_result(
    name: &str,
    failure: workspace_observation::WorkspaceLeaseFailure,
) -> ToolResult {
    match failure {
        workspace_observation::WorkspaceLeaseFailure::OwnershipUnsettled => workspace_lease_result(
            TOOL_ERROR_KIND_WORKSPACE_OWNERSHIP_UNSETTLED,
            format!(
                "Tool '{name}' was not executed because earlier work may still be using this workspace. Stop that work and confirm workspace recovery before continuing."
            ),
            false,
        ),
        workspace_observation::WorkspaceLeaseFailure::CoordinationHostUnsupported => {
            workspace_lease_result(
                TOOL_ERROR_KIND_WORKSPACE_HOST_UNSUPPORTED,
                format!("Tool '{name}' was not executed. {failure}"),
                false,
            )
        }
        workspace_observation::WorkspaceLeaseFailure::BindingUnavailable => workspace_lease_result(
            TOOL_ERROR_KIND_WORKSPACE_BINDING_UNAVAILABLE,
            format!(
                "Tool '{name}' was not executed because its workspace binding is unavailable; repair or re-bind the workspace before continuing"
            ),
            false,
        ),
        workspace_observation::WorkspaceLeaseFailure::Contended => {
            workspace_lease_unavailable_tool_result(name)
        }
        workspace_observation::WorkspaceLeaseFailure::Cancelled => {
            cancelled_tool_result(name, false)
        }
        workspace_observation::WorkspaceLeaseFailure::WatcherUnavailable => workspace_lease_result(
            TOOL_ERROR_KIND_WORKSPACE_BINDING_UNAVAILABLE,
            format!(
                "Tool '{name}' was not executed because its workspace tamper watcher could not be armed; inspect watcher resources and the workspace binding before continuing"
            ),
            false,
        ),
        workspace_observation::WorkspaceLeaseFailure::WatcherCapacity {
            active,
            requested,
            limit,
        } => {
            let retryable = limit > 0 && requested <= limit;
            let message = if retryable {
                format!(
                    "Tool '{name}' was not executed because its admission wait expired after a process-wide workspace watcher descriptor capacity refusal; wait for other workspace leases to finish before retrying"
                )
            } else {
                format!(
                    "Tool '{name}' was not executed because this workspace watcher cannot fit the process descriptor budget; increase the process file descriptor limit or reduce watched path depth before continuing"
                )
            };
            let mut result = workspace_lease_result(
                TOOL_ERROR_KIND_WORKSPACE_UNAVAILABLE,
                message.clone(),
                retryable,
            );
            let fields = result.metadata.as_mut().expect("workspace lease fields");
            fields.insert("reason".into(), json!("watcher_capacity"));
            fields.insert(
                "watcher_descriptors".into(),
                json!({"active": active, "requested": requested, "limit": limit}),
            );
            fields.insert(
                "next_action".into(),
                json!(if retryable {
                    "wait_for_process_watcher_capacity"
                } else {
                    "repair_process_watcher_capacity"
                }),
            );
            let mut output = fields.clone();
            output.insert("status".into(), json!("rejected"));
            output.insert("error".into(), json!(message));
            result.output = Value::Object(output).to_string();
            result
        }
    }
}

fn workspace_lease_result(error_kind: &str, message: String, retryable: bool) -> ToolResult {
    ToolResult {
        output: json!({
            "status": "rejected",
            "error_kind": error_kind,
            "error": &message,
            "execution_started": false,
            "disposition": "rejected",
            "execution_fact": "not_executed",
            "retryable": retryable,
        })
        .to_string(),
        metadata: Some(Map::from_iter([
            (
                "error_kind".to_string(),
                Value::String(error_kind.to_string()),
            ),
            ("execution_started".to_string(), Value::Bool(false)),
            (
                "disposition".to_string(),
                Value::String("rejected".to_string()),
            ),
            (
                "execution_fact".to_string(),
                Value::String("not_executed".to_string()),
            ),
            ("retryable".to_string(), Value::Bool(retryable)),
        ])),
        is_error: true,
        exit_semantics: Some(exit_semantics::ExitSemantics::ExecutionError),
    }
}

pub fn mcp_workspace_effect_undeclared_tool_result(name: &str) -> ToolResult {
    let message = format!(
        "MCP tool '{name}' was not executed because its workspace effect was not declared; the provider must declare readOnlyHint=true or return the workspace settlement contract"
    );
    ToolResult {
        output: json!({
            "status": "rejected",
            "error_kind": TOOL_ERROR_KIND_WORKSPACE_EFFECT_UNDECLARED,
            "error": message,
            "execution_started": false,
            "disposition": "rejected",
            "execution_fact": "not_executed",
            "retryable": false,
        })
        .to_string(),
        metadata: Some(Map::from_iter([
            (
                "error_kind".to_string(),
                Value::String(TOOL_ERROR_KIND_WORKSPACE_EFFECT_UNDECLARED.to_string()),
            ),
            ("execution_started".to_string(), Value::Bool(false)),
            (
                "disposition".to_string(),
                Value::String("rejected".to_string()),
            ),
            (
                "execution_fact".to_string(),
                Value::String("not_executed".to_string()),
            ),
            ("retryable".to_string(), Value::Bool(false)),
        ])),
        is_error: true,
        exit_semantics: Some(exit_semantics::ExitSemantics::ExecutionError),
    }
}

/// A workspace-capable provider call returned without proving that its
/// physical effects have settled.  The caller must quarantine the workspace;
/// this result is deliberately non-retryable because replay could duplicate
/// an effect that is still in flight.
pub fn workspace_effect_unsettled_tool_result(name: &str, mut result: ToolResult) -> ToolResult {
    let message = format!(
        "Tool '{name}' returned before its workspace effects were proven settled; the workspace was quarantined and the call must not be replayed"
    );
    result.output = if result.output.is_empty() {
        message.clone()
    } else {
        format!("{}\n\nError: {message}", result.output)
    };
    result.is_error = true;
    let metadata = result.metadata.get_or_insert_with(Map::new);
    // Quarantine is an additional workspace fact, not a replacement for a
    // provider's unknown outcome. Keep that typed cause so every consumer
    // retains the non-replay/reconciliation guidance.
    let outcome_unknown = metadata
        .get("error_kind")
        .and_then(Value::as_str)
        .and_then(astra_core::ErrorKind::parse_tag)
        == Some(astra_core::ErrorKind::ToolOutcomeUnknown);
    metadata.extend(Map::from_iter([
        (
            "error_kind".to_string(),
            Value::String(
                if outcome_unknown {
                    astra_core::ErrorKind::ToolOutcomeUnknown.as_str()
                } else {
                    TOOL_ERROR_KIND_WORKSPACE_EFFECT_UNSETTLED
                }
                .to_string(),
            ),
        ),
        ("execution_started".to_string(), Value::Bool(true)),
        ("execution_fact".to_string(), json!("unknown")),
        ("side_effects_maybe".to_string(), Value::Bool(true)),
        ("retryable".to_string(), Value::Bool(false)),
        ("workspace_effect_settled".to_string(), Value::Bool(false)),
    ]));
    result
}

/// Trait for executing tools. Implementations provide the actual tool logic
/// while allowing different execution contexts (CLI, server, test).
#[async_trait]
pub trait ToolExecutor: Send + Sync {
    /// Execute a tool by name with the given JSON arguments.
    async fn execute(&self, name: &str, args: &Value) -> ToolResult;

    /// Execute one invocation under a caller-owned cancellation boundary.
    /// Implementations with stronger native cancellation may override this;
    /// the default never waits for a cancelled future to finish and preserves
    /// the ordinary `execute` contract for existing providers.
    async fn execute_with_cancel(
        &self,
        name: &str,
        args: &Value,
        cancel_token: Option<&tokio_util::sync::CancellationToken>,
    ) -> ToolResult {
        let Some(cancel_token) = cancel_token else {
            return self.execute(name, args).await;
        };
        tokio::select! {
            _ = cancel_token.cancelled() => {
                cancelled_tool_result(name, true).with_execution_outcome_unknown()
            }
            result = self.execute(name, args) => result,
        }
    }

    /// Return the JSON schemas for all available tools (OpenAI function-calling format).
    fn tool_schemas(&self) -> Vec<Value>;

    /// The root directory for file operations and path resolution.
    fn project_root(&self) -> &Path;

    /// The workspace root whose mutations belong to the current invocation.
    /// Most executors use the project root, but a server/edge binding may
    /// expose a project container while executing inside a narrower session
    /// workspace.  Observation and completion receipts must use the latter.
    fn workspace_root(&self) -> PathBuf {
        self.project_root().to_path_buf()
    }

    /// Execute a tool and return extended metadata (e.g., rollback journal entries).
    /// Default implementation delegates to `execute()`.
    async fn execute_with_metadata(&self, name: &str, args: &Value) -> ToolResult {
        self.execute(name, args).await
    }
}

pub use astra_sandbox::IsolationLevel;

// ─── Sandbox configuration ──────────────────────────────────────────────────

/// Sandbox configuration for tool execution.
#[derive(Debug, Clone)]
pub struct SandboxConfig {
    /// Primary project directory.
    pub project_root: PathBuf,
    /// Additional allowed path prefixes.
    pub allowed_paths: Vec<PathBuf>,
    /// Sandbox enforcement level.
    pub mode: IsolationLevel,
    /// Maximum output size in bytes before truncation.
    pub max_output_bytes: usize,
    /// Maximum command execution time.
    pub command_timeout: Duration,
    /// Whether to allow network access from bash commands.
    pub network_allowed: bool,
}

fn push_unique_path(paths: &mut Vec<PathBuf>, path: PathBuf) {
    if !paths.iter().any(|existing| existing == &path) {
        paths.push(path);
    }
}

fn default_temp_allowed_paths() -> Vec<PathBuf> {
    let mut paths = vec![PathBuf::from("/tmp")];
    push_unique_path(&mut paths, std::env::temp_dir());
    paths
}

impl SandboxConfig {
    /// Create a standard sandbox config for a project directory.
    pub fn standard(project_root: impl Into<PathBuf>) -> Self {
        let root = project_root.into();
        let mut allowed_paths = default_temp_allowed_paths();
        push_unique_path(
            &mut allowed_paths,
            dirs::home_dir()
                .unwrap_or_else(|| PathBuf::from("/root"))
                .join(".config"),
        );
        Self {
            project_root: root,
            allowed_paths,
            mode: IsolationLevel::Standard,
            max_output_bytes: 200_000,
            command_timeout: Duration::from_secs(120),
            network_allowed: true,
        }
    }

    /// Create a strict sandbox for server-side execution.
    pub fn strict(project_root: impl Into<PathBuf>) -> Self {
        let root = project_root.into();
        Self {
            project_root: root,
            allowed_paths: default_temp_allowed_paths(),
            mode: IsolationLevel::Strict,
            max_output_bytes: 200_000,
            command_timeout: Duration::from_secs(120),
            network_allowed: false,
        }
    }
}

// ─── Tool context ───────────────────────────────────────────────────────────

/// Unified execution context passed to all tool modules.
///
/// Replaces ad-hoc parameter passing with a single struct that carries
/// the paths, identity, sandbox rules, and cancellation needed for execution.
#[derive(Clone)]
pub struct ToolContext {
    /// Primary project directory (git root).
    pub project_root: PathBuf,
    /// Workspace root for this session (may differ from project_root in server mode).
    pub workspace_root: PathBuf,
    /// Authenticated user running the tools.
    pub user_id: String,
    /// Session identifier for multi-tenant isolation.
    pub session_id: String,
    /// Sandbox enforcement rules.
    pub sandbox: SandboxConfig,
    /// Optional cooperative cancellation for long-running async tools.
    pub cancel_token: Option<Arc<CancellationToken>>,
}

impl ToolContext {
    /// Create a minimal context for unit tests.
    pub fn test(project_root: impl Into<PathBuf>) -> Self {
        let root = project_root.into();
        Self {
            workspace_root: root.clone(),
            sandbox: SandboxConfig::standard(&root),
            project_root: root,
            user_id: "test-user".into(),
            session_id: "test-session".into(),
            cancel_token: None,
        }
    }
}

impl std::fmt::Debug for ToolContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ToolContext")
            .field("project_root", &self.project_root)
            .field("workspace_root", &self.workspace_root)
            .field("user_id", &self.user_id)
            .field("session_id", &self.session_id)
            .field("sandbox_mode", &self.sandbox.mode)
            .finish()
    }
}

// ─── Tool approval gate ─────────────────────────────────────────────────────

/// Decision from the approval gate.
#[derive(Debug, Clone)]
pub enum ApprovalDecision {
    /// Tool execution approved.
    Approved,
    /// Tool execution denied with optional reason.
    Denied { reason: Option<String> },
    /// Approval timed out.
    Timeout,
}

/// Trait for gating tool execution behind user approval (e.g., over WebSocket).
///
/// Implementations send a request to the frontend and wait for the user's
/// decision. The gate is optional — when no gate is configured, all tools
/// execute immediately.
#[async_trait]
pub trait ToolApprovalGate: Send + Sync {
    /// Whether authoring must wait for human review under the current user
    /// policy. A model may request review, never waive a required review.
    async fn plan_review_required(&self) -> bool {
        true
    }

    /// Request approval for a tool invocation. The implementation should send
    /// the request to the UI and block until the user responds or timeout.
    async fn request_approval(
        &self,
        request_id: &str,
        tool_name: &str,
        args: &Value,
    ) -> ApprovalDecision;

    /// Request an explicit one-time decision for a Runner-local protected write.
    /// Generic tool approvals cannot authorize this narrower boundary.
    async fn request_protected_bash_write(
        &self,
        _args: &Value,
        _scope: &mut astra_turn_types::ApprovedBashWrite,
    ) -> ApprovalDecision {
        ApprovalDecision::Denied {
            reason: Some("Protected writes require an explicit one-time approval".into()),
        }
    }

    /// Returns `true` if this tool requires approval before execution.
    fn requires_approval(&self, tool_name: &str) -> bool;

    /// Returns `true` if this invocation requires approval before execution.
    ///
    /// # Contract for implementers
    ///
    /// The default combines the gate's tool policy with the canonical built-in
    /// approval requirements. Overrides must preserve both checks.
    fn requires_approval_for(&self, tool_name: &str, args: &Value) -> bool {
        self.requires_approval(tool_name) || tool_requires_approval(tool_name, args)
    }
}

// ─── ask_user gate ────────────────────────────────────────────────────────────

/// Result from an ask_user gate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AskUserDecision {
    /// User submitted the questionnaire.
    Submitted(AskUserAnswers),
    /// User explicitly cancelled the questionnaire.
    Cancelled,
    /// The prompt timed out before the user responded.
    Timeout,
    /// The prompt could not be delivered or decoded.
    Error(String),
}

/// Trait for routing ask_user prompts through an interactive frontend.
#[async_trait]
pub trait AskUserGate: Send + Sync {
    /// Ask the user a questionnaire and wait for their response.
    async fn request_questionnaire(
        &self,
        request_id: &str,
        prompt: &AskUserPrompt,
    ) -> AskUserDecision;
}

// ─── Provider interaction gate ───────────────────────────────────────────────

/// Evidence available from the answer POST when no terminal outcome was observed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InteractionAnswerReceipt {
    Unconfirmed,
    Accepted,
}

/// A public diagnostic. The reason is a fixed label, never an upstream error or response body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InteractionDeliveryFailure {
    pub reason: &'static str,
    pub http_status: Option<u16>,
    pub answer_receipt: Option<InteractionAnswerReceipt>,
}

impl std::fmt::Display for InteractionDeliveryFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "native interaction {}", self.reason)?;
        if let Some(status) = self.http_status {
            write!(f, " (HTTP {status})")?;
        }
        match self.answer_receipt {
            Some(InteractionAnswerReceipt::Unconfirmed) => f.write_str(". The original answer may already have been recorded."),
            Some(InteractionAnswerReceipt::Accepted) => f.write_str(". The server accepted the answer, but the final interaction result is unavailable."),
            None => Ok(()),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum ProviderInteractionDecision {
    Submitted(Value),
    Cancelled,
    Timeout,
    DeliveryFailed(InteractionDeliveryFailure),
    Error(String),
}

#[async_trait]
pub trait ProviderInteractionGate: Send + Sync {
    async fn request_interaction(
        &self,
        request: &astra_turn_types::ProviderInteractionRequest,
    ) -> ProviderInteractionDecision;
}

// ─── Tool progress callback ─────────────────────────────────────────────────

/// Callback for streaming tool execution progress to the frontend.
///
/// Implementations forward events over WebSocket or SSE so the UI can show
/// real-time tool output (e.g., bash streaming, file diff preview).
#[async_trait]
pub trait ToolProgressCallback: Send + Sync {
    /// Tool execution is about to start.
    async fn tool_started(&self, call_id: &str, tool_name: &str, args: &Value);

    /// Incremental output from the tool (e.g., bash stdout line).
    async fn tool_output_delta(&self, call_id: &str, delta: &str);

    /// Tool execution completed.
    async fn tool_completed(&self, call_id: &str, result: &str, success: bool);

    /// ask_user resolved for a specific prompt request.
    async fn ask_user_resolved(
        &self,
        _request_id: &str,
        _outcome: &str,
        _answers: &[String],
        _was_custom: Option<bool>,
        _error: Option<&str>,
    ) {
    }
}

/// Tools that require user approval in server-side execution by default.
pub const APPROVAL_REQUIRED_TOOLS: &[&str] = &[
    "bash",
    "write_file",
    "str_replace",
    "multi_edit",
    "delete_file",
    "rollback_file_edits",
    "rollback_database_snapshots",
];

/// Returns `true` if this exact tool invocation requires user approval.
pub fn tool_requires_approval(tool_name: &str, _args: &Value) -> bool {
    APPROVAL_REQUIRED_TOOLS.contains(&tool_name)
}

// ─── Output management utilities ────────────────────────────────────────────

/// Global output size limit. Override with `ASTRA_GLOBAL_OUTPUT_LIMIT` env var.
pub fn global_output_limit() -> usize {
    astra_core::RuntimeLimits::global().global_output_limit
}

/// Per-tool default output limit. Override with `ASTRA_TOOL_OUTPUT_LIMIT` env var.
pub fn tool_output_limit() -> usize {
    astra_core::RuntimeLimits::global().tool_output_limit
}

/// Per-tool output size caps (bytes).
pub fn per_tool_output_limit(tool_name: &str) -> usize {
    let base = tool_output_limit();
    match tool_name {
        "grep" | "glob" => base.min(astra_core::runtime_limits::SEARCH_PAGE_BYTES),
        "find_definition" | "find_references" => base.min(15_000),
        _ => base,
    }
}

/// Per-turn aggregate output budget (bytes).
pub const AGGREGATE_OUTPUT_BUDGET: usize = 200_000;

/// Soft threshold for aggregate-aware gating.
pub const AGGREGATE_SOFT_LIMIT: usize = 120_000;

/// Hint threshold: when aggregate bytes exceed this while a file filter is set,
/// suggest narrowing further before hitting the hard soft-limit.
pub const AGGREGATE_HINT_THRESHOLD: usize = AGGREGATE_SOFT_LIMIT / 2;

/// Truncate tool output to `max_bytes`, cutting at a newline boundary when
/// possible to avoid mid-line cuts that confuse the LLM.
pub fn truncate_output(output: String, max_bytes: usize) -> String {
    // This is the generic tool-output boundary used by search/git helpers.
    // They do not prove ownership of a source file, so they may preserve an
    // existing owner-issued marker but must not mint a new edit capability.
    let output = astra_text_utils::credential_redaction::redact_credentials_for_display(&output).0;
    astra_text_utils::credential_redaction::truncate_redacted_output(output, max_bytes)
}

/// Normalize empty/whitespace-only tool output to a short marker.
pub fn normalize_empty_output(output: String, tool_name: &str) -> String {
    if output.trim().is_empty() {
        format!("({tool_name} completed with no output)")
    } else {
        output
    }
}

// ─── Shared utility functions ───────────────────────────────────────────────

/// Convert UTF-16 column position to char index (for LSP protocol compatibility).
pub fn utf16_col_to_char_idx(line: &str, col_utf16: usize) -> usize {
    let mut utf16_offset = 0;
    for (char_idx, c) in line.chars().enumerate() {
        if utf16_offset + c.len_utf16() > col_utf16 {
            return char_idx;
        }
        utf16_offset += c.len_utf16();
    }
    line.chars().count()
}

/// Parse a grep output line to extract the file path and line number.
pub fn parse_grep_file_line(line: &str) -> Option<(&str, usize)> {
    let first_colon = line.find(':')?;
    let file = &line[..first_colon];
    let rest = &line[first_colon + 1..];
    let second_colon = rest.find(':')?;
    let line_str = &rest[..second_colon];
    let line_num: usize = line_str.parse().ok()?;
    Some((file, line_num))
}

/// Categorize a grep reference line as definition, import, call, or usage.
pub fn categorize_reference(line: &str, _symbol: &str) -> &'static str {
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

    if lower.starts_with("use ")
        || lower.starts_with("pub use ")
        || lower.starts_with("import ")
        || lower.starts_with("from ")
        || lower.contains("require(")
        || lower.starts_with("#include")
    {
        return "import";
    }

    if lower.starts_with("fn ")
        || lower.starts_with("pub fn ")
        || lower.starts_with("pub(crate) fn ")
        || lower.starts_with("async fn ")
        || lower.starts_with("pub async fn ")
        || lower.starts_with("def ")
        || lower.starts_with("class ")
        || lower.starts_with("struct ")
        || lower.starts_with("enum ")
        || lower.starts_with("trait ")
        || lower.starts_with("type ")
        || lower.starts_with("interface ")
        || lower.starts_with("const ")
        || lower.starts_with("pub const ")
        || lower.starts_with("static ")
        || lower.starts_with("pub static ")
        || lower.starts_with("let ")
        || lower.starts_with("pub let ")
        || lower.starts_with("var ")
        || lower.starts_with("function ")
        || lower.starts_with("export function ")
        || lower.starts_with("export default ")
        || lower.starts_with("export class ")
        || lower.starts_with("export const ")
    {
        return "definition";
    }

    "usage"
}

/// Git porcelain status codes for git status --porcelain output parsing.
pub mod porcelain_status_codes {
    pub const MODIFIED: char = 'M';
    pub const ADDED: char = 'A';
    pub const DELETED: char = 'D';
    pub const RENAMED: char = 'R';
    pub const UNTRACKED_PREFIX: &str = "??";
}

#[cfg(test)]
mod tests {
    #[test]
    fn unsupported_host_result_is_terminal_and_actionable() {
        let result = super::workspace_lease_failure_tool_result(
            "write_file",
            super::workspace_observation::WorkspaceLeaseFailure::CoordinationHostUnsupported,
        );
        let fields = result.metadata.unwrap();
        assert_eq!(
            fields["error_kind"],
            super::TOOL_ERROR_KIND_WORKSPACE_HOST_UNSUPPORTED
        );
        assert_eq!(fields["retryable"], false);
        assert_eq!(fields["execution_started"], false);
        assert_eq!(fields["execution_fact"], "not_executed");
        assert!(result.output.contains("administrator"));
        assert!(result.output.contains("root-owned"));
        assert!(!result.output.contains("repair or re-bind"));
    }

    #[test]
    fn watcher_capacity_result_preserves_process_scope_and_terminal_limits() {
        use super::*;
        use workspace_observation::WorkspaceLeaseFailure;
        for (active, requested, limit, retryable) in
            [(64, 23, 64, true), (0, 23, 0, false), (0, 65, 64, false)]
        {
            let result = workspace_lease_failure_tool_result(
                "write_file",
                WorkspaceLeaseFailure::WatcherCapacity {
                    active,
                    requested,
                    limit,
                },
            );
            let output: serde_json::Value = serde_json::from_str(&result.output).unwrap();
            let fields = result.metadata.unwrap();
            for data in [&output, &serde_json::Value::Object(fields)] {
                assert_eq!(data["reason"], "watcher_capacity");
                assert_eq!(
                    data["watcher_descriptors"],
                    json!({"active": active, "requested": requested, "limit": limit})
                );
                assert_eq!(data["retryable"], retryable);
                assert_eq!(data["execution_started"], false);
                assert_eq!(data["execution_fact"], "not_executed");
            }
            assert!(
                !output["error"]
                    .as_str()
                    .unwrap()
                    .contains("active workspace operation")
            );
        }
    }
    use super::*;

    // ── ToolResult ─────────────────────────────────────────────────────

    #[test]
    fn tool_result_text() {
        let r = ToolResult::text("hello".into());
        assert_eq!(r.output, "hello");
        assert!(!r.is_error);
        assert!(r.metadata.is_none());
    }

    #[test]
    fn tool_result_error() {
        let r = ToolResult::error("boom".into());
        assert_eq!(r.output, "boom");
        assert!(r.is_error);
    }

    #[test]
    fn tool_result_default_is_empty() {
        let r = ToolResult::default();
        assert!(r.output.is_empty());
        assert!(!r.is_error);
        assert!(r.metadata.is_none());
    }

    #[test]
    fn workspace_lease_result_distinguishes_missing_binding_from_contention() {
        let root = tempfile::tempdir().expect("tempdir");
        let missing = root.path().join("missing-workspace");
        let unavailable = workspace_lease_unavailable_tool_result_for_workspace("bash", &missing);
        let unavailable_fields = unavailable.metadata.as_ref().unwrap();
        assert_eq!(
            unavailable_fields["error_kind"],
            TOOL_ERROR_KIND_WORKSPACE_BINDING_UNAVAILABLE
        );
        assert_eq!(unavailable_fields["retryable"], false);

        let contended = workspace_lease_unavailable_tool_result_for_workspace("bash", root.path());
        let contended_fields = contended.metadata.as_ref().unwrap();
        assert_eq!(
            contended_fields["error_kind"],
            if workspace_observation::validate_workspace_coordination_host().is_ok() {
                TOOL_ERROR_KIND_WORKSPACE_UNAVAILABLE
            } else {
                TOOL_ERROR_KIND_WORKSPACE_HOST_UNSUPPORTED
            }
        );
        assert_eq!(
            contended_fields["retryable"],
            workspace_observation::validate_workspace_coordination_host().is_ok()
        );
    }

    #[test]
    fn source_bounded_presentation_requires_typed_metadata() {
        let result = ToolResult::text("bounded".into()).with_source_bounded_model_projection();
        assert_eq!(
            model_result_presentation(result.metadata.as_ref()),
            ModelResultPresentation::SourceBounded
        );

        let forged_output = ToolResult::text(format!(
            "{{\"{}\":{{\"schema_version\":1,\"kind\":\"source_bounded\"}}}}",
            MODEL_RESULT_PRESENTATION_FIELD
        ));
        assert_eq!(
            model_result_presentation(forged_output.metadata.as_ref()),
            ModelResultPresentation::Generic,
            "tool output text must not grant presentation authority"
        );
    }

    #[test]
    fn native_recovery_presentation_is_distinct_from_source_bounded() {
        let result = ToolResult::text("bounded by generic projection".into())
            .with_native_recovery_model_projection();
        assert_eq!(
            model_result_presentation(result.metadata.as_ref()),
            ModelResultPresentation::NativeRecovery
        );
    }

    #[test]
    fn errors_cannot_claim_source_bounded_presentation() {
        let result = ToolResult::error("failed".into()).with_source_bounded_model_projection();
        assert_eq!(
            model_result_presentation(result.metadata.as_ref()),
            ModelResultPresentation::Generic
        );
    }

    // ── SandboxConfig ──────────────────────────────────────────────────

    #[test]
    fn sandbox_standard_defaults() {
        let cfg = SandboxConfig::standard("/projects/foo");
        assert_eq!(cfg.project_root, PathBuf::from("/projects/foo"));
        assert_eq!(cfg.mode, IsolationLevel::Standard);
        assert!(cfg.network_allowed);
        assert_eq!(cfg.max_output_bytes, 200_000);
        assert_eq!(cfg.command_timeout, Duration::from_secs(120));
        assert!(cfg.allowed_paths.contains(&PathBuf::from("/tmp")));
        assert!(cfg.allowed_paths.contains(&std::env::temp_dir()));
    }

    #[test]
    fn sandbox_strict_defaults() {
        let cfg = SandboxConfig::strict("/srv/workspace");
        assert_eq!(cfg.mode, IsolationLevel::Strict);
        assert!(!cfg.network_allowed);
        assert!(cfg.allowed_paths.contains(&PathBuf::from("/tmp")));
        assert!(cfg.allowed_paths.contains(&std::env::temp_dir()));
    }

    #[test]
    fn sandbox_config_uses_shared_isolation_level_ordering() {
        assert!(IsolationLevel::Permissive < IsolationLevel::Standard);
        assert!(IsolationLevel::Standard < IsolationLevel::Strict);
    }

    // ── Output utilities ───────────────────────────────────────────────

    #[test]
    fn truncate_output_short_stays_intact() {
        let s = "short output".to_string();
        assert_eq!(truncate_output(s.clone(), 1000), s);
    }

    #[test]
    fn truncate_output_long_gets_cut() {
        let s = "a\n".repeat(5000); // 10000 chars
        let result = truncate_output(s, 100);
        assert!(result.len() < 200);
        assert!(result.ends_with("[truncated]"));
    }

    #[test]
    fn truncate_output_prefers_newline_boundary() {
        let s = "line one\nline two\nline three that is quite long\n".to_string();
        let result = truncate_output(s, 30);
        // Should cut at a newline
        assert!(result.ends_with("[truncated]"));
        assert!(!result.contains("line three"));
    }

    // ── UTF-8 char boundary regression ───────────────────────────────────
    // The bug: `end byte index 2000 is not a char boundary; it is inside '─'`
    // `floor_char_boundary` must be used before slicing to avoid panics on
    // multi-byte UTF-8 characters like '─' (3 bytes), '🔥' (4 bytes), etc.

    #[test]
    fn truncate_output_multibyte_at_boundary() {
        // Build a string where a multi-byte char straddles the max_bytes boundary
        let prefix = "x".repeat(97); // 97 ASCII bytes
        let mb = "─".repeat(10); // '─' is 3 bytes each, total 30
        let suffix = "y".repeat(200);
        let s = format!("{prefix}{mb}{suffix}");
        // max_bytes=100 falls inside the first '─' (bytes 97..99, char at 97..100)
        let result = truncate_output(s, 100);
        assert!(result.ends_with("[truncated]"));
        // Must not panic — if floor_char_boundary is missing, this panics
    }

    #[test]
    fn truncate_output_4byte_emoji_at_boundary() {
        let prefix = "a".repeat(98);
        let emoji = "🔥🔥🔥"; // 4 bytes each
        let suffix = "z".repeat(200);
        let s = format!("{prefix}{emoji}{suffix}");
        // max_bytes=100 falls inside the first 🔥 (bytes 98..101, char at 98..102)
        let result = truncate_output(s, 100);
        assert!(result.ends_with("[truncated]"));
    }

    #[test]
    fn truncate_output_exact_multibyte_start() {
        // max_bytes is exactly at a multi-byte char start — should work fine
        let prefix = "x".repeat(99); // 99 ASCII bytes
        let mb = "─".repeat(5);
        let suffix = "y".repeat(100);
        let s = format!("{prefix}{mb}{suffix}");
        let result = truncate_output(s, 99); // exactly at char boundary
        assert!(result.ends_with("[truncated]"));
    }

    #[test]
    fn truncate_output_all_multibyte() {
        // Entirely multi-byte string, boundary falls inside a char
        let s = "─".repeat(100); // 300 bytes
        let result = truncate_output(s, 100); // 100 is not a multiple of 3
        assert!(result.ends_with("[truncated]"));
    }

    #[test]
    fn normalize_empty_output_replaces_blank() {
        let result = normalize_empty_output("".into(), "bash");
        assert_eq!(result, "(bash completed with no output)");
    }

    #[test]
    fn normalize_empty_output_replaces_whitespace() {
        let result = normalize_empty_output("   \n\t  ".into(), "grep");
        assert_eq!(result, "(grep completed with no output)");
    }

    #[test]
    fn normalize_empty_output_keeps_real_content() {
        let result = normalize_empty_output("hello".into(), "bash");
        assert_eq!(result, "hello");
    }

    #[test]
    fn per_tool_output_limit_grep_is_capped() {
        let base = tool_output_limit();
        let grep_limit = per_tool_output_limit("grep");
        assert!(grep_limit <= 10_000);
        assert!(grep_limit <= base);
    }

    #[test]
    fn per_tool_output_limit_bash_uses_base() {
        let base = tool_output_limit();
        assert_eq!(per_tool_output_limit("bash"), base);
    }

    // ── Utility functions ──────────────────────────────────────────────

    #[test]
    fn utf16_col_ascii() {
        assert_eq!(utf16_col_to_char_idx("hello world", 5), 5);
    }

    #[test]
    fn utf16_col_beyond_line_end() {
        let idx = utf16_col_to_char_idx("hi", 999);
        assert_eq!(idx, 2); // line.chars().count()
    }

    #[test]
    fn parse_grep_file_line_valid() {
        let (file, line) = parse_grep_file_line("src/main.rs:42:fn main()").unwrap();
        assert_eq!(file, "src/main.rs");
        assert_eq!(line, 42);
    }

    #[test]
    fn parse_grep_file_line_invalid() {
        assert!(parse_grep_file_line("no colons here").is_none());
        assert!(parse_grep_file_line("file:notanum:text").is_none());
    }

    #[test]
    fn categorize_reference_import() {
        assert_eq!(categorize_reference("f.rs:1:use std::io;", "io"), "import");
        assert_eq!(
            categorize_reference("f.rs:1:import React from 'react';", "React"),
            "import"
        );
        assert_eq!(
            categorize_reference("f.rs:1:from os import path", "path"),
            "import"
        );
    }

    #[test]
    fn categorize_reference_definition() {
        assert_eq!(
            categorize_reference("f.rs:1:fn my_func() {}", "my_func"),
            "definition"
        );
        assert_eq!(
            categorize_reference("f.rs:1:pub fn my_func() {}", "my_func"),
            "definition"
        );
        assert_eq!(
            categorize_reference("f.rs:1:struct Foo {}", "Foo"),
            "definition"
        );
        assert_eq!(
            categorize_reference("f.rs:1:class MyClass:", "MyClass"),
            "definition"
        );
    }

    #[test]
    fn categorize_reference_usage() {
        assert_eq!(
            categorize_reference("f.rs:1:    my_func();", "my_func"),
            "usage"
        );
        assert_eq!(
            categorize_reference("f.rs:1:    x = foo.bar();", "bar"),
            "usage"
        );
        // Note: "let x = ..." is categorized as "definition" by design (it starts with "let ")
        assert_eq!(
            categorize_reference("f.rs:1:let x = foo.bar();", "bar"),
            "definition"
        );
    }

    // ── Approval policy ────────────────────────────────────────────────

    #[test]
    fn approval_required_tools_includes_dangerous_ops() {
        assert!(APPROVAL_REQUIRED_TOOLS.contains(&"bash"));
        assert!(APPROVAL_REQUIRED_TOOLS.contains(&"write_file"));
        assert!(APPROVAL_REQUIRED_TOOLS.contains(&"multi_edit"));
        assert!(APPROVAL_REQUIRED_TOOLS.contains(&"delete_file"));
        assert!(APPROVAL_REQUIRED_TOOLS.contains(&"rollback_file_edits"));
        assert!(APPROVAL_REQUIRED_TOOLS.contains(&"rollback_database_snapshots"));
        assert!(!APPROVAL_REQUIRED_TOOLS.contains(&"read_file"));
        assert!(!APPROVAL_REQUIRED_TOOLS.contains(&"grep"));
    }

    #[test]
    fn approval_required_tools_does_not_keep_helper_style_names() {
        let git_actions = ["commit", "revert_commit", "stash"];
        let github_actions = ["create_issue"];
        for name in git_actions
            .into_iter()
            .map(|action| format!("git_{action}"))
            .chain(
                github_actions
                    .into_iter()
                    .map(|action| format!("github_{action}")),
            )
        {
            assert!(!APPROVAL_REQUIRED_TOOLS.contains(&name.as_str()));
        }
    }

    // ── ApprovalDecision ───────────────────────────────────────────────

    #[test]
    fn approval_decision_variants_debug() {
        let _ = format!("{:?}", ApprovalDecision::Approved);
        let _ = format!(
            "{:?}",
            ApprovalDecision::Denied {
                reason: Some("nope".into())
            }
        );
        let _ = format!("{:?}", ApprovalDecision::Timeout);
    }

    // ── Schemas ────────────────────────────────────────────────────────

    #[test]
    fn all_tool_schemas_has_expected_tools() {
        let schemas = schemas::all_tool_schemas();
        let names: Vec<String> = schemas
            .iter()
            .filter_map(|s| {
                s.get("function")
                    .and_then(|f| f.get("name"))
                    .and_then(|n| n.as_str())
                    .map(String::from)
            })
            .collect();
        // Core tools that must be present
        assert!(names.contains(&"bash".into()));
        assert!(names.contains(&"read_file".into()));
        assert!(names.contains(&"write_file".into()));
        assert!(names.contains(&"str_replace".into()));
        assert!(names.contains(&"grep".into()));
        assert!(names.contains(&"glob".into()));
        assert!(names.contains(&"memory".into()));
        assert!(names.contains(&"session".into()));
        assert!(names.contains(&"ask_user".into()));
        assert!(
            !names.contains(&"memory_search".into()),
            "memory_search remains a memory action, not a top-level tool"
        );
    }

    #[test]
    fn consolidated_agent_schema_is_registered() {
        let schemas = schemas::all_tool_schemas();
        let names: Vec<String> = schemas
            .iter()
            .filter_map(|s| {
                s.get("function")
                    .and_then(|f| f.get("name"))
                    .and_then(|n| n.as_str())
                    .map(String::from)
            })
            .collect();
        assert!(
            names.contains(&"agent".into()),
            "the consolidated `agent` schema must stay registered"
        );
    }

    #[test]
    fn all_tool_schemas_valid_structure() {
        let schemas = schemas::all_tool_schemas();
        assert!(!schemas.is_empty());
        for schema in &schemas {
            // Each schema must have type: "function" and function.name
            assert_eq!(
                schema.get("type").and_then(|v| v.as_str()),
                Some("function")
            );
            let func = schema.get("function").expect("missing 'function' key");
            assert!(func.get("name").and_then(|n| n.as_str()).is_some());
            assert!(func.get("description").and_then(|d| d.as_str()).is_some());
        }
    }

    // ── porcelain_status_codes ─────────────────────────────────────────

    #[test]
    fn porcelain_status_codes_constants() {
        assert_eq!(porcelain_status_codes::MODIFIED, 'M');
        assert_eq!(porcelain_status_codes::ADDED, 'A');
        assert_eq!(porcelain_status_codes::DELETED, 'D');
        assert_eq!(porcelain_status_codes::RENAMED, 'R');
        assert_eq!(porcelain_status_codes::UNTRACKED_PREFIX, "??");
    }
}
