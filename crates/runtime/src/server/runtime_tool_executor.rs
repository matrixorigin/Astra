//! Provider-backed runtime tool executor for server-hosted agentic runs.
//!
//! By default the server exposes only server-service and control-plane tools.
//! Workspace/process execution, such as bash, file mutation, git, or test
//! runners, requires an explicit workspace/executor binding. When such a
//! binding is present this module wraps execution with:
//! - Per-session workspace isolation for server sandbox bindings
//! - Per-session file journals with rollback support
//! - Circuit-breaker for external services (Memoria)
//!
//! # Integration
//!
//! The executor is injected into `HeadlessToolRoundCtx` via the
//! `runtime_tool_executor` field. It executes server-owned tools locally and
//! delegates runtime-executor tools through the bound provider route.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

use tokio_util::sync::CancellationToken;

use astra_core::SharedPool;
use astra_mcp::McpToolCallResult;
use astra_runtime_env::WorkspaceRecord;
use astra_services::session_artifact_store::SessionArtifactJsonStore;
use astra_services::work::WorkRepository;
use astra_tools::executor::DefaultToolExecutor;
use astra_tools::tool_engine::ToolEngine;
use astra_tools::{
    AskUserGate, ProviderInteractionDecision, ProviderInteractionGate, ToolExecutor,
};
use astra_turn_core::capability::Capability;
use astra_turn_core::parallel_tool_exec::{
    ToolPermitError, acquire_tool_permit, check_tool_admission, max_concurrent_tool_executions,
    shared_tool_semaphore,
};
use astra_turn_core::sync_utils::{
    rwlock_read_clone_or_default, rwlock_read_project_or_default, rwlock_write_reset_on_poison,
};
use astra_turn_core::tool::deferred_activation::RuntimeControlInvocationKind;
use astra_turn_core::tool::schema::{
    prompt_schema_conflicting_tool_names, retain_tool_schemas_by_names, tool_schema_name,
};
use astra_turn_core::tool_result_storage::TOOL_RESULT_ARTIFACT_MAX_BYTES;
use astra_turn_types::{
    PROVIDER_INTERACTION_RESPONSE_METADATA_KEY, ProviderCallOutcome, ProviderCallPayload,
    ProviderInteractionOutcome, ProviderInteractionResponse, ResolvedToolEffect,
};
use async_trait::async_trait;

const MAX_PROVIDER_INTERACTION_ROUNDS_PER_TOOL_CALL: usize = 16;
const GOVERNED_TOOL_RESULT_ARTIFACT_KIND: &str = "tool_result_evidence_v1";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SemanticReadCacheActivation {
    DisabledNoCapabilities,
    Enabled { binding_count: usize },
}

use crate::orchestration::AgentToolContext;
use crate::server::semantic_read_freshness::{
    ProviderSemanticFreshnessEvidence, ProviderSemanticFreshnessRegistry,
    ProviderSemanticFreshnessSource, prepare_provider_semantic_freshness,
};
use crate::server::server_bash_execution::execute_server_bash;
use crate::server::tool_admission::{ToolAdmissionContext, ToolHiddenReason};
use crate::server::tool_ask_user::{AskUserExecutionContext, execute_ask_user};
use crate::server::tool_database_snapshots::{self, DatabaseSnapshotRollbackJournal};
use crate::server::tool_execution_result::{result_metadata_str, tool_result_from_output};
use crate::server::tool_local_execution::{
    LocalToolExecutionLifecycle, LocalToolPreflight, LocalToolPreflightContext,
    run_local_tool_policy_preflight, unknown_local_tool_result, validate_local_tool_arguments,
};
use crate::server::tool_plan_gate::{
    CachedAuthoring, PlanModeSnapshot, is_plan_mode_blocked_tool, plan_mode_authoring_active,
    plan_mode_unavailable_tool_result,
};
use crate::server::tool_route_runtime::{
    ExecutedToolRoute, ToolRouteObserver, ToolRouteRuntimeContext,
    emit_tool_route_completion_events, execute_tool_route_before_completion_events,
};
use crate::server::tool_route_selection::{
    ToolExecutionClass, ToolExecutionRouteKind, tool_execution_class,
};
use crate::server::tool_session_config::execute_adjust_config;
use crate::server::tool_session_state_rollback::{
    self, RollbackSessionStateContext, SessionStateRestoreContext, SessionStateRollbackAction,
    SessionStateRollbackJournal,
};

use crate::server::tool_transport::{
    ExecutionBindingState, ExecutorBinding, ExecutorBindingKind, ExecutorStatus,
    SelectedToolOfferSnapshot, ServerLocalToolTransport, TOOL_ERROR_KIND_AGENT_WAITING,
    TOOL_ERROR_KIND_APPROVAL_TIMEOUT, TOOL_ERROR_KIND_CANCELLED, TOOL_ERROR_KIND_CAPABILITY_DENIED,
    TOOL_ERROR_KIND_EXECUTOR_OFFLINE, TOOL_ERROR_KIND_TOOL_TIMEOUT,
    TOOL_ERROR_KIND_TRANSPORT_DISCONNECTED, TOOL_ERROR_KIND_WORKSPACE_PATH_MISMATCH,
    ToolExecutionRequest, ToolExecutionService, ToolPolicySnapshot, ToolTransportKind,
    WorkspaceAuthority, WorkspaceBinding, WorkspaceBindingKind, binding_event_fields,
    capability_filtered_server_tool_schemas_with_context,
};
use crate::server::tool_work_surface_events::{WorkSurfaceEventEmitter, binding_snapshot_events};
use crate::tool_sandbox::SandboxPolicy;
use astra_turn_core::file_edit_journal::FileEditJournal;

mod tool_handlers;

pub(crate) const PRE_DISPATCH_REJECTION_FIELD: &str = "astra_pre_dispatch_rejection";
const PROVIDER_SCHEMA_VALIDATION_REJECTION: &str = "provider_schema_validation";

#[derive(Clone, Debug)]
pub(super) struct WorkRuntimeBinding {
    pub(super) repository: astra_services::work::DatabaseWorkRepository,
    pub(super) owner_id: astra_services::work::WorkOwnerId,
    pub(super) session_id: astra_services::work::InternalSessionId,
    pub(super) work_id: astra_services::work::WorkId,
    pub(super) branch_id: astra_services::work::WorkBranchId,
}

impl WorkRuntimeBinding {
    pub(super) fn new(
        pool: SharedPool,
        owner_id: astra_services::work::WorkOwnerId,
        session_id: astra_services::work::InternalSessionId,
        work_id: astra_services::work::WorkId,
        branch_id: astra_services::work::WorkBranchId,
    ) -> Self {
        Self {
            repository: astra_services::work::DatabaseWorkRepository::new(pool),
            owner_id,
            session_id,
            work_id,
            branch_id,
        }
    }
}

#[cfg(test)]
fn resolved_server_tool_names(
    capabilities: &astra_turn_core::capability::CapabilitySet,
    workspace: &WorkspaceBinding,
    executor: &ExecutorBinding,
    runtime: Option<&astra_runtime_env::RuntimeBinding>,
) -> HashSet<String> {
    capability_filtered_server_tool_schemas_with_context(
        capabilities,
        workspace,
        executor,
        runtime,
        ToolAdmissionContext::default(),
    )
    .iter()
    .filter_map(|schema| tool_schema_name(schema).map(str::to_string))
    .collect()
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ExecutorToolReadiness {
    Ready,
    UnknownTool,
    MissingRuntimeBinding,
    RuntimeBindingBusy(&'static str),
    RuntimeEnvironmentDenied(RuntimeEnvironmentDenial),
    MissingCapability(Capability),
    MissingService(Capability),
}

struct PendingSemanticReadFill {
    claim: Box<crate::server::semantic_read_observation_runtime::SemanticReadFillClaim>,
    condition: astra_turn_types::SemanticReadCondition,
    provider_confirmed: bool,
}

struct PreparedSemanticRead {
    freshness: astra_turn_types::SemanticReadFreshnessContext,
    condition: astra_turn_types::SemanticReadCondition,
}

struct SemanticReadPreparation {
    prepared: Option<PreparedSemanticRead>,
    bypass_state: Option<&'static str>,
}

impl SemanticReadPreparation {
    fn ready(prepared: PreparedSemanticRead) -> Self {
        Self {
            prepared: Some(prepared),
            bypass_state: None,
        }
    }

    fn bypass(state: &'static str) -> Self {
        Self {
            prepared: None,
            bypass_state: Some(state),
        }
    }
}

fn take_semantic_read_condition_ack(
    result: &mut astra_tools::ToolResult,
) -> Option<astra_turn_types::SemanticReadConditionAck> {
    let encoded = result.metadata.as_mut().and_then(|metadata| {
        metadata.remove(astra_turn_types::SEMANTIC_READ_CONDITION_ACK_METADATA_KEY)
    })?;
    serde_json::from_value(encoded).ok()
}

#[cfg(test)]
fn consume_semantic_read_condition_ack(
    result: &mut astra_tools::ToolResult,
    condition: &astra_turn_types::SemanticReadCondition,
) -> bool {
    take_semantic_read_condition_ack(result)
        .is_some_and(|acknowledgement| acknowledgement.confirms(condition))
}

fn attach_semantic_read_decision_evidence(
    result: &mut astra_tools::ToolResult,
    evidence: crate::server::semantic_read_observation_runtime::SemanticReadDecisionEvidence,
) {
    let metadata = result.metadata.get_or_insert_with(Default::default);
    metadata.insert(
        "semantic_read_cache_state".to_string(),
        Value::String(evidence.state.to_string()),
    );
    if let Some(key_id) = evidence.key_id {
        metadata.insert(
            "semantic_read_cache_key_id".to_string(),
            Value::String(key_id),
        );
    }
}

struct PendingDurableToolCompletion {
    ledger: crate::server::tool_invocation_runtime::RuntimeToolInvocationLedger,
    identity: astra_turn_types::ToolInvocationIdentity,
    owner_id: String,
    cache_fill: Option<PendingSemanticReadFill>,
    lease_heartbeat: crate::server::tool_invocation_runtime::DispatchLeaseHeartbeat,
}

pub(crate) struct PendingRuntimeToolCompletion {
    pub(crate) agent_delivery: Option<crate::orchestration::agent_tool::AgentDelivery>,
    boundary: crate::server::tool_route_boundary::ToolRouteBoundary,
    binding_fields: Map<String, Value>,
    durable: Option<PendingDurableToolCompletion>,
}

impl PendingRuntimeToolCompletion {
    pub(crate) fn duration_ms(&self) -> Option<u64> {
        self.boundary.duration_ms
    }

    pub(crate) fn dispatch(
        &self,
    ) -> Option<crate::server::tool_route_boundary::ToolDispatchTiming> {
        self.boundary.dispatch
    }

    pub(crate) fn invocation_identity(&self) -> Option<astra_turn_types::ToolInvocationIdentity> {
        if let Some(pending) = &self.durable {
            return Some(pending.identity.clone());
        }
        let request = self.boundary.request();
        astra_turn_types::ToolInvocationIdentity::new(
            &request.user_id,
            &request.session_id,
            &request.run_id,
            &request.turn_chain_id,
            &request.tool_call_id,
        )
        .ok()
    }

    pub(crate) fn provider_input_settlement(
        &self,
    ) -> Option<crate::turn::run_control::UserIntentInvocationApplication<'_>> {
        self.durable.as_ref().map(|pending| {
            crate::turn::run_control::UserIntentInvocationApplication {
                identity: &pending.identity,
                purpose: astra_services::runs::UserIntentApplyPurpose::ProviderAcknowledgement {
                    dispatch_owner: &pending.owner_id,
                },
            }
        })
    }

    pub(crate) fn work_attribution(&self) -> &astra_services::runs::WorkInvocationAttribution {
        &self.boundary.request().policy.work_attribution
    }
}

const INTERRUPTED_INVOCATION_RECEIPT_BUDGET: Duration = Duration::from_millis(250);

/// In-process scheduling for the headless concurrent lane. A replay does not
/// need a permit and never supplies fresh batch evidence.
pub(crate) struct ConcurrentToolDispatch {
    step_deadline: Option<tokio::time::Instant>,
    permit: Option<tokio::sync::OwnedSemaphorePermit>,
    receipt_deadline: Option<tokio::time::Instant>,
}

impl ConcurrentToolDispatch {
    pub(crate) fn new(step_deadline: Option<tokio::time::Instant>) -> Self {
        Self {
            step_deadline,
            permit: None,
            receipt_deadline: None,
        }
    }

    fn cutoffs(
        &self,
        request: &ToolExecutionRequest,
    ) -> (Option<tokio::time::Instant>, Option<std::time::Instant>) {
        let run_cutoff = request.policy.admission_deadline.filter(|cutoff| {
            self.step_deadline
                .is_none_or(|step| *cutoff <= step.into_std())
        });
        let deadline = run_cutoff
            .map(tokio::time::Instant::from_std)
            .or(self.step_deadline);
        (deadline, run_cutoff)
    }

    fn receipt_deadline(&mut self) -> tokio::time::Instant {
        *self
            .receipt_deadline
            .get_or_insert_with(interrupted_receipt_deadline)
    }

    pub(super) fn dispatch_rejection(
        &self,
        request: &ToolExecutionRequest,
        cancel: Option<&CancellationToken>,
    ) -> Option<astra_tools::ToolResult> {
        let (deadline, run_cutoff) = self.cutoffs(request);
        check_tool_admission(cancel, deadline)
            .err()
            .map(|error| capacity_wait_failure(&request.tool_name, error, run_cutoff))
    }

    async fn read_receipt<T, E: std::fmt::Display>(
        &mut self,
        request: &ToolExecutionRequest,
        cancel: Option<&CancellationToken>,
        lookup: impl Future<Output = Result<T, E>>,
    ) -> Result<Result<T, E>, astra_tools::ToolResult> {
        use astra_core::ErrorKind;

        let (deadline, run_cutoff) = self.cutoffs(request);
        let deadline_kind = if run_cutoff.is_some() {
            ErrorKind::BudgetExhausted
        } else {
            ErrorKind::ToolTimeout
        };
        let interrupted = || {
            check_tool_admission(cancel, deadline)
                .err()
                .map(|error| match error {
                    ToolPermitError::Cancelled => ErrorKind::Cancelled,
                    ToolPermitError::DeadlineExceeded => deadline_kind,
                    ToolPermitError::AdmissionClosed => ErrorKind::ResourceLimit,
                })
        };
        let lookup = with_invocation_receipt_permit(lookup);
        tokio::pin!(lookup);
        if let Some(kind) =
            interrupted().or(self.receipt_deadline.map(|_| ErrorKind::ResourceLimit))
        {
            return read_interrupted_invocation_receipt(
                request,
                kind.as_str(),
                self.receipt_deadline(),
                lookup,
            )
            .await
            .map(Ok);
        }

        let cancelled = async {
            match cancel {
                Some(token) => token.cancelled().await,
                None => std::future::pending().await,
            }
        };
        let expired = async {
            match deadline {
                Some(deadline) => tokio::time::sleep_until(deadline).await,
                None => std::future::pending().await,
            }
        };
        let kind = tokio::select! {
            biased;
            result = &mut lookup => {
                if result.is_err() && let Some(kind) = interrupted() {
                    return Err(unconfirmed_invocation_receipt(request, kind.as_str()));
                }
                return Ok(result);
            }
            _ = cancelled => ErrorKind::Cancelled,
            _ = expired => deadline_kind,
        };
        // Keep polling the same read. Share the remaining allowance with any
        // archive lookup instead of starting a second grace window.
        read_interrupted_invocation_receipt(request, kind.as_str(), self.receipt_deadline(), lookup)
            .await
            .map(Ok)
    }

    async fn acquire(
        &mut self,
        request: &ToolExecutionRequest,
        cancel: Option<&CancellationToken>,
    ) -> Result<(), astra_tools::ToolResult> {
        if self.permit.is_some() {
            return self.dispatch_rejection(request, cancel).map_or(Ok(()), Err);
        }
        let (deadline, run_cutoff) = self.cutoffs(request);
        let permit = acquire_tool_permit(shared_tool_semaphore(), cancel, deadline)
            .await
            .map_err(|error| capacity_wait_failure(&request.tool_name, error, run_cutoff))?;
        self.permit = Some(permit);
        Ok(())
    }
}

fn invocation_receipt_read_limit() -> &'static tokio::sync::Semaphore {
    static LIMIT: std::sync::OnceLock<tokio::sync::Semaphore> = std::sync::OnceLock::new();
    LIMIT.get_or_init(|| tokio::sync::Semaphore::new(max_concurrent_tool_executions().max(1)))
}

async fn with_invocation_receipt_permit<T>(lookup: impl Future<Output = T>) -> T {
    // Receipt recovery is independent of tool capacity, but must not fan out
    // unbounded database reads ahead of that capacity gate.
    let _permit = invocation_receipt_read_limit()
        .acquire()
        .await
        .expect("invocation receipt read limit is never closed");
    lookup.await
}

fn interrupted_receipt_deadline() -> tokio::time::Instant {
    tokio::time::Instant::now() + INTERRUPTED_INVOCATION_RECEIPT_BUDGET
}

async fn read_interrupted_invocation_receipt<T, E: std::fmt::Display>(
    request: &ToolExecutionRequest,
    error_kind: &str,
    deadline: tokio::time::Instant,
    lookup: impl Future<Output = Result<T, E>>,
) -> Result<T, astra_tools::ToolResult> {
    if tokio::time::Instant::now() < deadline {
        match tokio::time::timeout_at(deadline, lookup).await {
            Ok(Ok(receipt)) => return Ok(receipt),
            Ok(Err(error)) => {
                tracing::warn!(%error, invocation_id = %request.tool_call_id, "interrupted invocation receipt read failed")
            }
            Err(_) => {}
        }
    }
    Err(unconfirmed_invocation_receipt(request, error_kind))
}

fn unconfirmed_invocation_receipt(
    request: &ToolExecutionRequest,
    error_kind: &str,
) -> astra_tools::ToolResult {
    let message = format!(
        "The existing receipt for tool '{}' could not be confirmed. Its execution outcome is unknown.",
        request.tool_name
    );
    let side_effects_maybe = request.may_have_side_effects();
    if error_kind == astra_core::ErrorKind::Cancelled.as_str() {
        return astra_tools::cancelled_tool_result_without_receipt(message, side_effects_maybe);
    }
    let mut result =
        astra_tools::ToolResult::error(message.clone()).with_execution_outcome_unknown();
    let fields = result.metadata.get_or_insert_default();
    fields.insert("status".into(), json!("failed"));
    fields.insert("error_kind".into(), json!(error_kind));
    fields.insert("executed".into(), Value::Null);
    fields.insert("side_effects_maybe".into(), json!(side_effects_maybe));
    let mut output = fields.clone();
    output.insert("error".into(), json!(message));
    result.output = Value::Object(output).to_string();
    result
}

fn capacity_wait_failure(
    name: &str,
    error: astra_turn_core::parallel_tool_exec::ToolPermitError,
    run_deadline: Option<std::time::Instant>,
) -> astra_tools::ToolResult {
    use astra_core::ErrorKind;

    let (kind, retryable) = match error {
        ToolPermitError::Cancelled => return astra_tools::cancelled_tool_result(name, false),
        ToolPermitError::DeadlineExceeded => {
            if let Some(result) = astra_tools::dispatch_deadline_result(run_deadline, false) {
                return result.with_execution_not_started();
            }
            (ErrorKind::ToolTimeout, false)
        }
        ToolPermitError::AdmissionClosed => (ErrorKind::ResourceLimit, true),
    };
    let mut fields = Map::from_iter([
        ("status".into(), Value::String("failed".into())),
        ("error_kind".into(), Value::String(kind.as_str().into())),
        ("side_effects_maybe".into(), Value::Bool(false)),
        ("retryable".into(), Value::Bool(retryable)),
    ]);
    astra_tools::execution_outcome::insert_not_executed_fact(&mut fields);
    let mut output = fields.clone();
    output.insert("error".into(), Value::String(error.to_string()));
    astra_tools::ToolResult {
        output: Value::Object(output).to_string(),
        metadata: Some(fields),
        is_error: true,
        exit_semantics: None,
    }
}

pub(crate) struct GovernableRuntimeToolResult {
    pub(crate) confirmed_invocation: Option<Box<astra_turn_types::ToolInvocationRecord>>,
    pub(crate) result: astra_tools::ToolResult,
    pub(crate) pending: Option<PendingRuntimeToolCompletion>,
    pub(crate) dispatch_control: RuntimeToolDispatchControl,
    pub(crate) accepted_send: Option<crate::orchestration::agent_tool::AcceptedAgentSend>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) enum RuntimeToolDispatchControl {
    #[default]
    Continue,
    Superseded {
        user_intent_event_index: i64,
    },
    FailedClosed {
        reason: String,
    },
}

fn dispatch_control_for_invocation_error(
    error: &crate::server::tool_invocation_runtime::RuntimeInvocationLedgerError,
) -> RuntimeToolDispatchControl {
    if let Some(user_intent_event_index) = error.superseding_user_intent_event_index() {
        RuntimeToolDispatchControl::Superseded {
            user_intent_event_index,
        }
    } else {
        // This helper is called only after the invocation ledger failed at
        // the provider-dispatch boundary. Whether the cause is an authority
        // rejection, storage outage, invalid record, or clock failure, the
        // provider was not authorized and the remaining round must stop.
        RuntimeToolDispatchControl::FailedClosed {
            reason: error.to_string(),
        }
    }
}

fn tool_invocation_decision_rejected_result(error: String) -> astra_tools::ToolResult {
    astra_tools::ToolResult {
        output: serde_json::json!({
            "status": "failed",
            "error": error,
            "error_kind": astra_core::ErrorKind::ToolBinding.as_str(),
            "retryable": false,
        })
        .to_string(),
        metadata: Some(Map::from_iter([
            (
                "error_kind".to_string(),
                serde_json::json!(astra_core::ErrorKind::ToolBinding.as_str()),
            ),
            ("disposition".to_string(), serde_json::json!("rejected")),
            ("execution_started".to_string(), serde_json::json!(false)),
        ])),
        is_error: true,
        exit_semantics: None,
    }
}

fn dispatch_control_for_replayed_result(
    result: &astra_tools::ToolResult,
) -> RuntimeToolDispatchControl {
    if result
        .metadata
        .as_ref()
        .and_then(|metadata| metadata.get("tool_invocation_completion_source"))
        .and_then(Value::as_str)
        == Some("permission_mode_changed")
    {
        return RuntimeToolDispatchControl::FailedClosed {
            reason: "permission mode changed before the approved call was dispatched".into(),
        };
    }
    let durable_state = result
        .metadata
        .as_ref()
        .and_then(|metadata| metadata.get("durable_invocation_state"))
        .and_then(Value::as_str);
    match durable_state {
        Some("dispatched" | "outcome_unknown") => RuntimeToolDispatchControl::FailedClosed {
            reason: format!(
                "serial predecessor has unresolved durable invocation state {}",
                durable_state.unwrap_or("unknown")
            ),
        },
        _ => RuntimeToolDispatchControl::Continue,
    }
}

impl GovernableRuntimeToolResult {
    fn confirmed(
        mut finished: crate::server::tool_invocation_runtime::FinishedToolInvocation,
        dispatch_control: RuntimeToolDispatchControl,
    ) -> Self {
        strip_pre_dispatch_rejection_metadata(&mut finished.result);
        Self {
            result: finished.result,
            confirmed_invocation: finished.record,
            pending: None,
            dispatch_control,
            accepted_send: None,
        }
    }

    fn completed(mut result: astra_tools::ToolResult) -> Self {
        strip_pre_dispatch_rejection_metadata(&mut result);
        Self {
            confirmed_invocation: None,
            result,
            pending: None,
            dispatch_control: RuntimeToolDispatchControl::Continue,
            accepted_send: None,
        }
    }

    fn completed_with_dispatch_control(
        mut result: astra_tools::ToolResult,
        dispatch_control: RuntimeToolDispatchControl,
    ) -> Self {
        strip_pre_dispatch_rejection_metadata(&mut result);
        Self {
            confirmed_invocation: None,
            result,
            pending: None,
            dispatch_control,
            accepted_send: None,
        }
    }

    fn schema_preflight_rejected(mut result: astra_tools::ToolResult) -> Self {
        mark_schema_preflight_rejection(result.metadata.get_or_insert_default());
        Self {
            confirmed_invocation: None,
            result,
            pending: None,
            dispatch_control: RuntimeToolDispatchControl::Continue,
            accepted_send: None,
        }
    }
}

pub(super) fn mark_schema_preflight_rejection(fields: &mut Map<String, Value>) {
    fields.insert(
        PRE_DISPATCH_REJECTION_FIELD.into(),
        PROVIDER_SCHEMA_VALIDATION_REJECTION.into(),
    );
}

fn strip_pre_dispatch_rejection_metadata(result: &mut astra_tools::ToolResult) {
    if let Some(metadata) = result.metadata.as_mut() {
        metadata.remove(PRE_DISPATCH_REJECTION_FIELD);
    }
}

pub(crate) struct GovernedRuntimeToolResult(astra_tools::ToolResult);

impl GovernedRuntimeToolResult {
    pub(crate) fn into_inner(self) -> astra_tools::ToolResult {
        self.0
    }
}

pub(crate) fn govern_runtime_tool_result(
    mut result: astra_tools::ToolResult,
    post_tool_modified: bool,
) -> GovernedRuntimeToolResult {
    let sanitization =
        astra_turn_core::safety_middleware::sanitize_tool_output_for_llm(&result.output);
    let mut stripped_lines = sanitization.stripped_lines;
    let mut credential_redactions = sanitization.credential_redactions;
    result.output = sanitization.content;
    if let Some(metadata) = result.metadata.take() {
        let sanitization =
            astra_turn_core::safety_middleware::sanitize_tool_metadata_for_persistence(metadata);
        stripped_lines = stripped_lines.saturating_add(sanitization.stripped_lines);
        credential_redactions =
            credential_redactions.saturating_add(sanitization.credential_redactions);
        result.metadata = Some(sanitization.metadata);
    }
    if post_tool_modified || stripped_lines > 0 || credential_redactions > 0 {
        result.metadata.get_or_insert_with(Map::new).insert(
            "astraResultGovernance".to_string(),
            serde_json::json!({
                "contractVersion": "tool-result-governance-v1",
                "postToolModified": post_tool_modified,
                "promptInjectionLinesStripped": stripped_lines,
                "credentialRedactions": credential_redactions,
            }),
        );
    }
    GovernedRuntimeToolResult(result)
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum RuntimeEnvironmentDenial {
    UnknownTool,
    ProviderUnavailable(String),
    SchemaConflict(String),
    ProviderRouteMismatch(String),
    UnsupportedRoute(String),
    ExecutorUnavailable(String),
    WorkspaceUnavailable(String),
    RuntimeCapabilityMissing(String),
    RuntimeSurfaceDenied(String),
    PolicyDenied(String),
}

#[derive(Clone, Debug)]
pub(crate) enum ProviderPolicyLookup {
    NotProvider,
    Resolved(astra_turn_core::provider_resolution::ResolvedInvocationPolicy),
    MissingPolicy { public_alias: String },
}

impl RuntimeEnvironmentDenial {
    fn from_unavailable_reason(reason: astra_runtime_env::ToolUnavailableReason) -> Self {
        match reason {
            astra_runtime_env::ToolUnavailableReason::UnknownTool => Self::UnknownTool,
            astra_runtime_env::ToolUnavailableReason::ExecutorUnavailable(reason) => {
                Self::ExecutorUnavailable(reason)
            }
            astra_runtime_env::ToolUnavailableReason::WorkspaceUnavailable(reason) => {
                Self::WorkspaceUnavailable(reason)
            }
            astra_runtime_env::ToolUnavailableReason::RuntimeCapabilityMissing(reason) => {
                Self::RuntimeCapabilityMissing(reason)
            }
            astra_runtime_env::ToolUnavailableReason::PolicyDenied(reason) => {
                Self::PolicyDenied(reason)
            }
        }
    }

    fn unavailable_reason(&self) -> astra_runtime_env::ToolUnavailableReason {
        use astra_runtime_env::ToolUnavailableReason;
        match self {
            Self::UnknownTool => ToolUnavailableReason::UnknownTool,
            Self::ProviderUnavailable(reason)
            | Self::ProviderRouteMismatch(reason)
            | Self::UnsupportedRoute(reason)
            | Self::ExecutorUnavailable(reason) => {
                ToolUnavailableReason::ExecutorUnavailable(reason.clone())
            }
            Self::WorkspaceUnavailable(reason) => {
                ToolUnavailableReason::WorkspaceUnavailable(reason.clone())
            }
            Self::RuntimeCapabilityMissing(reason) => {
                ToolUnavailableReason::RuntimeCapabilityMissing(reason.clone())
            }
            Self::SchemaConflict(reason)
            | Self::RuntimeSurfaceDenied(reason)
            | Self::PolicyDenied(reason) => ToolUnavailableReason::PolicyDenied(reason.clone()),
        }
    }
}

/// Per-turn mutation accounting for self-modifying session config tools.
#[derive(Debug, Clone, Default)]
pub(crate) struct SessionConfigInner {
    /// Per-turn mutation accounting for adjust_config governor.
    pub(crate) mutation_counter: (u32, u32),
}

/// Self-modification session configuration state.
pub(crate) struct SessionConfigState {
    pub(crate) inner: Arc<std::sync::Mutex<SessionConfigInner>>,
}

/// Trusted, process-local handle to the durable primary attempt owned by this
/// root run. The model never supplies these identities to settlement calls.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct ActivePrimaryWorkAttempt {
    pub(super) attempt_id: String,
    pub(super) executor_run_id: String,
    pub(super) item_id: String,
    pub(super) item_revision: i64,
    pub(super) objective: String,
    pub(super) expected_result: String,
}

impl SessionConfigState {
    fn new() -> Self {
        Self {
            inner: Arc::new(std::sync::Mutex::new(SessionConfigInner {
                mutation_counter: (0, 0),
            })),
        }
    }
}

/// Exact Work custody at the handoff, not permission to select or take over work.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(tag = "status", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum PrimaryWorkHandoff {
    NoBinding,
    BindingOnly {
        binding: astra_services::runs::WorkRuntimeBindingRequest,
    },
    Active {
        binding: astra_services::runs::WorkRuntimeBindingRequest,
    },
    Unavailable {
        reason: PrimaryWorkUnavailable,
    },
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum PrimaryWorkUnavailable {
    ExecutorUnavailable,
    AttemptLockUnavailable,
    BindingMismatch,
}

impl PrimaryWorkHandoff {
    pub(crate) fn validate(&self) -> Result<(), String> {
        let (binding, active) = match self {
            Self::BindingOnly { binding } => (binding, false),
            Self::Active { binding } => (binding, true),
            Self::NoBinding | Self::Unavailable { .. } => return Ok(()),
        };
        if binding.item.is_some() != active {
            return Err("Work handoff variant and attempt presence disagree".into());
        }
        astra_services::work::WorkId::parse(&binding.work_id).map_err(|error| error.to_string())?;
        astra_services::work::WorkBranchId::parse(&binding.branch_id)
            .map_err(|error| error.to_string())?;
        if let Some(item) = &binding.item {
            astra_services::work::WorkItemId::parse(&item.item_id)
                .map_err(|error| error.to_string())?;
            astra_services::work::WorkItemAttemptId::parse(&item.attempt_id)
                .map_err(|error| error.to_string())?;
            astra_services::work::WorkItemRevision::new(item.item_revision)
                .map_err(|error| error.to_string())?;
        }
        Ok(())
    }
}

/// Provider-backed runtime tool executor for server-hosted agentic runs.
///
/// Server-service and control-plane tools run locally. Workspace/process tools
/// are only available when an explicit provider binding exists.
enum ServerWorkspaceAuthority {
    None,
    BoundWorkspace(astra_tools::workspace_observation::WorkspaceObservationLease),
    OpaqueWriter(astra_tools::workspace_observation::WorkspaceWriterGuard),
}

impl ServerWorkspaceAuthority {
    fn coordination_integrity_valid(&self) -> bool {
        match self {
            Self::None => true,
            Self::BoundWorkspace(lease) => lease.coordination_integrity_valid(),
            Self::OpaqueWriter(guard) => guard.coordination_integrity_valid(),
        }
    }

    fn receipt_authority_valid(&self) -> bool {
        match self {
            Self::None => true,
            Self::BoundWorkspace(lease) => lease.receipt_authority_valid(),
            Self::OpaqueWriter(guard) => guard.receipt_authority_valid(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ServerWorkspaceAuthorityError {
    RecursiveRunScript,
    Cancelled,
    Unavailable(astra_tools::workspace_observation::WorkspaceLeaseFailure),
}

async fn acquire_server_workspace_authority(
    workspace_root: &Path,
    name: &str,
    args: &Value,
    workspace_bound: bool,
    mcp_requires_workspace_lease: bool,
    nested_run_script_callback: bool,
    strong_observer: bool,
    cancel_token: Option<&CancellationToken>,
    max_wait: Duration,
) -> Result<ServerWorkspaceAuthority, ServerWorkspaceAuthorityError> {
    if nested_run_script_callback {
        return if name == "run_script" {
            Err(ServerWorkspaceAuthorityError::RecursiveRunScript)
        } else {
            Ok(ServerWorkspaceAuthority::None)
        };
    }
    if !workspace_bound {
        return Ok(ServerWorkspaceAuthority::None);
    }
    let authority = if name == "run_script" {
        astra_tools::workspace_observation::begin_workspace_writer_with_options(
            workspace_root,
            cancel_token,
            max_wait,
        )
        .await
        .map(ServerWorkspaceAuthority::OpaqueWriter)
    } else if name != "bash"
        // Direct DefaultToolExecutor handlers own this exact lease around
        // their dispatch. Taking it again here would deadlock mutating git
        // actions and targeted observers against the same process-local gate.
        && !astra_tools::executor::is_server_direct_default_executor_tool(name)
        && (mcp_requires_workspace_lease
            || astra_tools::executor::requires_workspace_serialization(name, args)
            || strong_observer)
    {
        astra_tools::workspace_observation::acquire_workspace_mutation_lease_with_options(
            workspace_root,
            cancel_token,
            max_wait,
        )
        .await
        .map(ServerWorkspaceAuthority::BoundWorkspace)
    } else {
        Ok(ServerWorkspaceAuthority::None)
    };
    authority.map_err(|failure| {
        if cancel_token.is_some_and(CancellationToken::is_cancelled) {
            ServerWorkspaceAuthorityError::Cancelled
        } else {
            ServerWorkspaceAuthorityError::Unavailable(failure)
        }
    })
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum WorkEstablishmentInvocation {
    Establish { operation_id: String },
    DeferPending { operation_id: String },
}

impl WorkEstablishmentInvocation {
    pub(super) fn operation_id(&self) -> &str {
        match self {
            Self::Establish { operation_id } | Self::DeferPending { operation_id } => operation_id,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DelegationPreparationError {
    LedgerUnavailable,
    FrozenConflict,
}

pub struct RuntimeToolExecutor {
    // ── Identity ──────────────────────────────────────────────────────────────
    /// Workspace root for this session.
    pub(super) workspace_root: PathBuf,
    /// User ID owning this session (used for Memoria isolation).
    pub(super) user_id: String,
    /// Session ID for isolation.
    pub(crate) session_id: String,
    /// Installed only by the root lifecycle owner, never from tool arguments.
    explain_root: Option<(crate::server::run::engine::RunEngine, String)>,
    model_catalog_reader: Option<astra_services::models::AuthorizedModelCatalogReader>,
    /// Memoria client for memory operations.
    memoria_client: astra_tools::memoria::MemoriaToolGateway,
    /// Reflect service for persisted server/cloud observation evidence.
    reflect_service: Arc<dyn astra_services::ReflectService>,
    /// Optional shared pool for context-manifest side events.
    pub(super) service_pool: Option<SharedPool>,
    /// Owner- and session-validated canonical Work branch for typed Work tools.
    pub(super) work_binding: std::sync::OnceLock<WorkRuntimeBinding>,
    /// Exact immutable attempt installed by the delegated lifecycle owner.
    /// A boolean cannot identify the attempt in dispatch/replay evidence.
    delegated_work_item: Option<(String, astra_services::runs::DurableWorkItemRunBinding)>,
    active_primary_work_attempt: Arc<std::sync::RwLock<Option<ActivePrimaryWorkAttempt>>>,
    /// Trusted physical-call to durable Work-establishment identity. This is
    /// internal provenance installed by the loop host; provider arguments and
    /// call-id text cannot select an operation.
    work_establishment_invocations:
        Arc<std::sync::RwLock<HashMap<String, WorkEstablishmentInvocation>>>,
    /// Budget-adaptive introspection snapshot, updated each turn by the
    /// execution phase. The `introspect` tool reads this to return runtime
    /// state without coupling to AgenticLoopState.
    introspect_snapshot:
        Arc<std::sync::RwLock<Option<astra_turn_core::introspect::IntrospectSnapshot>>>,

    // ── Execution routing and handler registry ────────────────────────────────
    /// Transport-agnostic tool execution router for server-local, edge, and relay paths.
    tool_execution_service: ToolExecutionService,
    /// Shared credential-free executor for server-owned, self-contained tools.
    pub(super) default_executor: DefaultToolExecutor,
    /// Canonical handler registry for server-local tools.
    tool_engine: ToolEngine<RuntimeToolExecutor>,
    /// Cooperative cancellation for server-owned runtime/control-plane tool awaits.
    cancel_token: Option<Arc<tokio_util::sync::CancellationToken>>,
    /// Immutable request authority: WORK admits ordinary dispatch, TOTAL
    /// bounds settlement and durable tool-result writes.
    ///
    /// Large results are not acknowledged until their artifact is durable. A
    /// short storage-local timeout would turn temporary database latency into
    /// a false terminal failure, while an unbounded write could outlive the
    /// admitted turn. The request deadline and run cancellation token are the
    /// authoritative bounds for this operation.
    admitted_execution_deadline: Option<astra_services::runs::ExecutionDeadlineAuthority>,
    /// Explicit workspace, executor, runtime, and provisioned workspace record
    /// used for routing, tool visibility, and runtime preparation.
    execution_binding: ExecutionBindingState,
    capabilities: astra_turn_core::capability::CapabilitySet,

    // ── Locking (journals and dedup) ──────────────────────────────────────────
    /// File edit journal for undo support.
    pub(crate) file_journal: Arc<Mutex<FileEditJournal>>,
    convergence_tracker: astra_tools::workspace_observation::DesiredStateConvergenceTracker,
    /// Database snapshot journal for MatrixOne rollback support.
    pub(crate) database_snapshot_journal: Arc<Mutex<DatabaseSnapshotRollbackJournal>>,
    /// Session-state rollback journal for bounded self-mod and task undo.
    pub(crate) session_state_journal: Arc<Mutex<SessionStateRollbackJournal>>,
    /// Logical-invocation delivery ledger. Unlike the legacy semantic cache,
    /// this is keyed by owner/run/turn/invocation identity.
    invocation_ledger: Option<crate::server::tool_invocation_runtime::RuntimeToolInvocationLedger>,
    /// Freshness-bound successful read observations. Production composition
    /// enables this only alongside an exact conditional-read provider adapter
    /// and the durable invocation ledger.
    semantic_read_observation_store: Option<
        crate::server::semantic_read_observation_runtime::RuntimeSemanticReadObservationStore,
    >,

    // ── Governor ────────────────────────────────────────────────��─────────────
    /// Sandbox policy for tool execution.
    sandbox_policy: SandboxPolicy,
    /// Current turn index for journal entries.
    pub(crate) journal_turn_index: AtomicU32,
    /// Aggregate output bytes this turn.
    aggregate_output_bytes: AtomicUsize,

    // ── Persistence ───────────────────────────────────────────────────────────
    /// Owner-checked remote artifact store shared by workspace snapshots and
    /// governed tool-result evidence.
    session_artifact_store: Option<Arc<dyn SessionArtifactJsonStore>>,

    // ── Publish (work surface events) ─────────────────────────────────────────
    /// Optional live event channel used by the web-agent work surface.
    pub(super) work_surface_events: WorkSurfaceEventEmitter,
    /// Per-turn Explain observer installed by the loop host.  This is kept
    /// behind interior mutability because the executor is shared through an
    /// `Arc` while the host advances turn boundaries.
    tool_route_observer: Arc<std::sync::RwLock<Option<Arc<dyn ToolRouteObserver>>>>,

    // ── Session state (self-mod, rollback, observability) ─────────────────────
    /// Optional observability session for self-mod and rollback-backed session state.
    pub(crate) observability_session:
        Option<Arc<std::sync::RwLock<crate::observability::ObservabilitySession>>>,
    /// Self-modification session config state (preferences + mutation counter).
    pub(crate) session_config: SessionConfigState,

    // ── Plan mode ─────────────────────────────────────────────────────────────
    /// Plan repository for plan-mode gating and Enter/ExitPlanMode tools.
    /// `None` means plan-mode tools fail closed and the write guard is inactive.
    plan_repo: Option<Arc<dyn astra_plan::PlanRepository>>,
    /// Cache for `plan_mode_authoring_active()` so a typical session with
    /// 20-50 tool calls doesn't incur 40-100 DB round-trips. Invalidated
    /// explicitly on `enter_plan_mode` / `exit_plan_mode`. Holds the latest
    /// (authoring-bool, rendered-resume-hint) pair so both the write guard
    /// and the system-prompt injector read from the same snapshot.
    plan_mode_cache: Arc<tokio::sync::RwLock<PlanModeSnapshot>>,
    /// Shared handle to the loop host's plan-resume hint. Tools that change
    /// plan-mode state write through this so the next turn's system prompt
    /// reflects current state instead of the loop-start snapshot.
    plan_resume_hint_handle: Option<Arc<std::sync::RwLock<Option<String>>>>,
    /// Shared handle to the loop host's authoritative plan authoring gate.
    /// This is intentionally separate from the prompt hint: ordinary session
    /// resume text must never activate plan-mode tool blocking.
    plan_authoring_active_handle: Option<Arc<std::sync::RwLock<bool>>>,

    // ── MCP and external tool integration ─────────────────────────────────────
    /// MCP client manager for forwarding `mcp__*` tool calls to connected
    /// MCP servers. Set by `stream_chat()` after MCP discovery.
    mcp_manager: Option<Arc<tokio::sync::RwLock<astra_mcp::McpClientManager>>>,
    /// Agent Binding MCP adapter for stateless per-call JSON-RPC over the
    /// shared HTTP transport pool. Unlike `mcp_manager`, this never holds a
    /// long-lived authorization-scoped MCP session.
    agent_binding_mcp: Option<Arc<super::runtime_mcp::AgentBindingMcpRuntime>>,
    capability_source: Option<Arc<super::capability_source::CapabilitySourceRuntime>>,
    #[cfg(test)]
    mcp_before_transport: Option<Arc<dyn Fn() + Send + Sync>>,
    /// Request-scoped MCP tool schemas. Joined with the server-side allowlist
    /// only when the matching MCP runtime binding is ready, so deferred
    /// activation reaches MCP tools without treating arbitrary schemas as
    /// server-owned capacity.
    request_scoped_mcp_schemas: Arc<std::sync::RwLock<Vec<Value>>>,
    /// Exact descriptor-keyed policy index for the same request-scoped MCP
    /// surface. Batching and permission both resolve through this session-local
    /// index; no process-global name classification is mutated.
    provider_policy_index:
        Arc<std::sync::RwLock<astra_turn_core::provider_resolution::ResolvedProviderPolicyIndex>>,
    /// Optional provider-neutral snapshot source for revision evidence. The
    /// source cannot authorize reuse; it only supplies facts for an already
    /// trusted freshness-bound provider policy.
    semantic_read_freshness_source: Option<Arc<dyn ProviderSemanticFreshnessSource>>,
    /// Tool names searchable/admissible in the current server-host turn.
    /// `None` keeps direct unit-test executor calls permissive.
    current_searchable_tool_names: Arc<std::sync::RwLock<Option<HashSet<String>>>>,
    /// Selected provider offers for the current wire tool surface, keyed by
    /// canonical tool name. This is execution metadata; it never enters
    /// prompt-visible tool schemas.
    current_selected_tool_offers:
        Arc<std::sync::RwLock<HashMap<String, SelectedToolOfferSnapshot>>>,
    /// Tool names listed in the current turn's `<deferred_tools>` manifest.
    /// Mirrors the CLI executor's `current_activatable_tool_names`. Populated
    /// from `ToolSurface::deferred()` per turn so the validator can emit the
    /// activation hint and `tool_search` can resolve a named selection for these.
    current_activatable_tool_names: Arc<std::sync::RwLock<Option<HashSet<String>>>>,
    /// Capability-scoped schemas owned by the currently bound edge provider.
    /// These are control-plane contracts for deferred discovery and typed
    /// routing; they are never copied into the resident model `tools[]`
    /// surface.
    current_edge_provider_schemas: Arc<std::sync::RwLock<Vec<Value>>>,
    /// Capability- and readiness-filtered deferred contracts for the current
    /// host turn. Keeping this projection separate from the resident/search
    /// names prevents tool_search from falling back to a stale full registry
    /// schema after the host has narrowed a typed action contract.
    current_deferred_tool_schemas: Arc<std::sync::RwLock<Vec<Value>>>,
    /// Discovery contracts for the current host turn. This projection is
    /// intentionally policy-neutral with respect to action branches whose
    /// admission is decided after the provider response (for example a
    /// topology-dependent fanout start). It is the exact catalog used by
    /// `tool_search` and by deferred-carrier digest admission; otherwise a
    /// same-turn topology decision could change the search schema between
    /// selection and invocation and create a retry storm.
    current_discovery_deferred_tool_schemas: Arc<std::sync::RwLock<Vec<Value>>>,
    /// Shared dynamic-agent tool context for `agent(action='spawn'|'get_result')`.
    agent_tool_context: std::sync::RwLock<Option<AgentToolContext>>,
    /// When enabled, server-local execution rejects names outside the current
    /// capability-filtered server tool surface.
    enforce_server_tool_capabilities: bool,
    /// When false, server-service tools are neither advertised nor executable
    /// through this executor. Request-scoped MCP tools are not part of this
    /// surface and keep their own transport path.
    server_service_tools_enabled: bool,
    /// Control-plane backbone tools remain separate from server-service
    /// capacity so agent-binding/runtime modes can still plan, inspect, and
    /// manage tasks without implying generic server execution capacity.
    control_plane_tools_enabled: bool,

    // ── Gates and callbacks ───────────────────────────────────────────────────
    /// Optional approval gate for dangerous tool execution.
    approval_gate: Option<Arc<dyn astra_tools::ToolApprovalGate>>,
    /// Optional ask_user gate for interactive client prompts.
    ask_user_gate: Option<Arc<dyn AskUserGate>>,
    /// Optional gate for provider-owned interactions returned by MCP tools.
    provider_interaction_gate: Option<Arc<dyn ProviderInteractionGate>>,
    /// Optional progress callback for streaming tool output.
    progress_callback: Option<Arc<dyn astra_tools::ToolProgressCallback>>,
    /// Optional auxiliary event writer for ask_user-specific audit events.
    auxiliary_event_writer: Option<Arc<dyn crate::TurnAuxiliaryEventWriter>>,
    /// Tool names explicitly admitted for edge dispatch (bypass capability check).
    edge_admitted_tools: HashSet<String>,
    /// Live authorization requirements for MOI Bash.
    runtime_process_authorization:
        Option<Arc<astra_services::runs::RuntimeProcessAuthorizationContext>>,
    /// Provider-owned live authorization callback for the selected Edge.
    runtime_edge_dispatch_authorization:
        Option<Arc<astra_services::runs::RuntimeEdgeDispatchAuthorizationContext>>,
    provider_run_owner: Option<astra_turn_types::ProviderRunOwner>,
}

impl RuntimeToolExecutor {
    pub(crate) fn clear_desired_state_convergence_authority(
        &self,
        run_id: &str,
        turn_chain_id: &str,
    ) {
        if let (Some(run_id), Some(turn_chain_id)) = (
            non_empty_identity(run_id),
            non_empty_identity(turn_chain_id),
        ) {
            self.convergence_tracker
                .clear_authority(&format!("{}:{run_id}:{turn_chain_id}", self.session_id));
        }
    }

    pub(crate) fn with_explain_root(
        mut self,
        engine: crate::server::run::engine::RunEngine,
        root_run_id: String,
    ) -> Self {
        self.explain_root = Some((engine, root_run_id));
        self
    }

    /// Create a new server tool executor for a session.
    pub fn new(
        workspace_root: PathBuf,
        user_id: String,
        session_id: String,
        cloud_base: Option<String>,
        cloud_token: Option<String>,
    ) -> Self {
        let mut sandbox_policy = SandboxPolicy::for_project(workspace_root.clone());
        sandbox_policy.max_execution_secs = 120.0;
        sandbox_policy.max_output_bytes = 200_000;

        let memoria_client =
            astra_tools::memoria::MemoriaToolGateway::new(cloud_base.clone(), cloud_token.clone())
                .require_composition_port();
        let default_executor = DefaultToolExecutor::for_workspace(
            &workspace_root,
            user_id.clone(),
            session_id.clone(),
        )
        .with_bash_preflight(astra_turn_core::permission::path_sensitivity::bash_path_preflight);
        let capabilities = crate::capabilities::full_server_capabilities_for_tests();
        let tool_engine = tool_handlers::runtime_tool_engine();

        Self {
            workspace_root: workspace_root.clone(),
            user_id,
            session_id: session_id.clone(),
            explain_root: None,
            sandbox_policy,
            default_executor,
            tool_engine,
            file_journal: Arc::new(Mutex::new(FileEditJournal::new(500))),
            convergence_tracker: Default::default(),
            database_snapshot_journal: Arc::new(Mutex::new(
                DatabaseSnapshotRollbackJournal::default(),
            )),
            session_state_journal: Arc::new(Mutex::new(SessionStateRollbackJournal::default())),
            journal_turn_index: AtomicU32::new(0),
            aggregate_output_bytes: AtomicUsize::new(0),
            memoria_client,
            reflect_service: Arc::new(astra_services::UnconfiguredReflectService),
            approval_gate: None,
            ask_user_gate: None,
            provider_interaction_gate: None,
            progress_callback: None,
            auxiliary_event_writer: None,
            tool_execution_service: ToolExecutionService::builder().build(),
            observability_session: None,
            introspect_snapshot: Arc::new(std::sync::RwLock::new(None)),
            model_catalog_reader: None,
            session_config: SessionConfigState::new(),
            cancel_token: None,
            admitted_execution_deadline: None,
            session_artifact_store: None,
            service_pool: None,
            work_binding: std::sync::OnceLock::new(),
            delegated_work_item: None,
            active_primary_work_attempt: Arc::new(std::sync::RwLock::new(None)),
            work_establishment_invocations: Arc::new(std::sync::RwLock::new(HashMap::new())),
            plan_repo: None,
            plan_mode_cache: Arc::new(tokio::sync::RwLock::new(PlanModeSnapshot::default())),
            plan_resume_hint_handle: None,
            plan_authoring_active_handle: None,
            request_scoped_mcp_schemas: Arc::new(std::sync::RwLock::new(Vec::new())),
            provider_policy_index: Arc::new(std::sync::RwLock::new(Default::default())),
            semantic_read_freshness_source: None,
            current_searchable_tool_names: Arc::new(std::sync::RwLock::new(None)),
            current_selected_tool_offers: Arc::new(std::sync::RwLock::new(HashMap::new())),
            current_activatable_tool_names: Arc::new(std::sync::RwLock::new(None)),
            current_edge_provider_schemas: Arc::new(std::sync::RwLock::new(Vec::new())),
            current_deferred_tool_schemas: Arc::new(std::sync::RwLock::new(Vec::new())),
            current_discovery_deferred_tool_schemas: Arc::new(std::sync::RwLock::new(Vec::new())),
            mcp_manager: None,
            agent_binding_mcp: None,
            capability_source: None,
            #[cfg(test)]
            mcp_before_transport: None,
            agent_tool_context: std::sync::RwLock::new(None),
            work_surface_events: WorkSurfaceEventEmitter::new(session_id.clone()),
            tool_route_observer: Arc::new(std::sync::RwLock::new(None)),
            execution_binding: ExecutionBindingState::none(),
            capabilities,
            enforce_server_tool_capabilities: false,
            server_service_tools_enabled: true,
            control_plane_tools_enabled: true,
            invocation_ledger: None,
            semantic_read_observation_store: None,
            edge_admitted_tools: HashSet::new(),
            runtime_process_authorization: None,
            runtime_edge_dispatch_authorization: None,
            provider_run_owner: None,
        }
    }

    /// Bind explicit memory tools to the same composition-owned authority as
    /// prompt recall and compaction.
    pub fn with_memoria_port(mut self, memoria_port: Arc<dyn astra_memoria::MemoriaPort>) -> Self {
        self.memoria_client = self.memoria_client.with_memoria_port(memoria_port);
        self
    }

    /// Bind automatic and explicit reads and writes to the same request.
    pub(super) fn with_session_memory(
        mut self,
        port: Option<Arc<dyn astra_memoria::MemoriaPort>>,
        profile: &Map<String, Value>,
    ) -> Self {
        if let Some(port) = port {
            let subject = profile
                .get(astra_turn_core::chat_turn_edge_profile::EDGE_PROFILE_KEY_MEMORY_PROJECT)
                .and_then(Value::as_str);
            self = self.with_memoria_port(port);
            self.memoria_client = self.memoria_client.with_git_project(subject);
        }
        self
    }

    pub(super) async fn opening_memory(
        &self,
        runtime: &astra_tools::memoria::MemoryIndexRuntime,
    ) -> Result<astra_tools::memoria::OpeningIndex, astra_tools::memoria::IndexError> {
        self.memoria_client
            .opening_index(
                &self.user_id,
                &self.session_id,
                runtime,
                crate::turn::cloud::memoria_compact::OPTIONAL_MEMORY_TIMEOUT,
            )
            .await
    }

    pub(super) async fn session_memory_index(
        &self,
    ) -> Result<astra_tools::memoria::SessionIndex, astra_tools::memoria::IndexError> {
        self.memoria_client
            .session_index(&self.session_id, std::time::Duration::from_secs(3))
            .await
    }

    pub fn with_model_catalog_reader(
        mut self,
        reader: Option<astra_services::models::AuthorizedModelCatalogReader>,
    ) -> Self {
        self.model_catalog_reader = reader;
        self
    }

    /// Access the canonical transport-aware execution service and its
    /// current provider policy. Edge transport configuration is supplied
    /// through the shared service builder.
    pub fn tool_execution_service(&mut self) -> &mut ToolExecutionService {
        &mut self.tool_execution_service
    }

    /// Replace the internal ToolExecutionService with a shared instance,
    /// so that multiple executors share the same disabled tool-offer set.
    pub fn with_tool_execution_service(mut self, service: ToolExecutionService) -> Self {
        self.tool_execution_service = service;
        self
    }

    pub fn with_runtime_process_authorization(
        mut self,
        context: Option<Arc<astra_services::runs::RuntimeProcessAuthorizationContext>>,
    ) -> Self {
        self.runtime_process_authorization = context;
        self
    }

    pub fn with_runtime_edge_dispatch_authorization(
        mut self,
        context: Option<Arc<astra_services::runs::RuntimeEdgeDispatchAuthorizationContext>>,
    ) -> Self {
        self.runtime_edge_dispatch_authorization = context;
        self
    }

    pub(crate) fn set_provider_run_owner(
        &mut self,
        owner: Option<astra_turn_types::ProviderRunOwner>,
    ) {
        self.provider_run_owner = owner;
    }

    pub fn with_reflect_service(
        mut self,
        service: Arc<dyn astra_services::ReflectService>,
    ) -> Self {
        self.reflect_service = service;
        self
    }

    /// Configure semantic read reuse from exact provider capabilities.
    /// An empty registry keeps the optimization explicitly disabled. Store
    /// and conditional-read routing are installed atomically so a runtime can
    /// never publish observations from an unconditioned route.
    pub fn configure_semantic_read_cache(
        &mut self,
        registry: ProviderSemanticFreshnessRegistry,
        limits: astra_turn_types::SemanticReadCacheLimits,
    ) -> Result<SemanticReadCacheActivation, String> {
        if registry.is_empty() {
            self.semantic_read_freshness_source = None;
            self.semantic_read_observation_store = None;
            return Ok(SemanticReadCacheActivation::DisabledNoCapabilities);
        }
        if self.invocation_ledger.is_none() {
            return Err(
                "durable invocation ledger must be enabled before semantic read cache".to_string(),
            );
        }
        let store = crate::server::semantic_read_observation_runtime::RuntimeSemanticReadObservationStore::new(
            limits,
        )
        .map_err(|error| error.to_string())?;
        let binding_count = registry.len();
        self.semantic_read_freshness_source = Some(Arc::new(registry));
        self.semantic_read_observation_store = Some(store);
        Ok(SemanticReadCacheActivation::Enabled { binding_count })
    }

    #[cfg(test)]
    fn enable_semantic_read_cache(
        &mut self,
        source: Arc<dyn ProviderSemanticFreshnessSource>,
        limits: astra_turn_types::SemanticReadCacheLimits,
    ) -> Result<(), String> {
        let mut registry = ProviderSemanticFreshnessRegistry::default();
        registry
            .register(
                astra_turn_types::ProviderBindingRef::new("binding-a")
                    .map_err(|error| error.to_string())?,
                source,
            )
            .map_err(|error| error.to_string())?;
        self.configure_semantic_read_cache(registry, limits)
            .map(|_| ())
    }

    /// Bind logical invocation delivery to the durable database ledger.
    /// Local/test executors use the same state machine through an in-memory
    /// adapter until a shared pool is attached.
    pub fn enable_durable_invocations(&mut self) {
        self.invocation_ledger = Some(
            crate::server::tool_invocation_runtime::RuntimeToolInvocationLedger::new(
                self.service_pool.clone(),
            ),
        );
    }

    /// Reuse the lifecycle-owned invocation truth across root executor
    /// recreation, resume, and delegated/dynamic children. Process-local
    /// exact-once semantics require this to be the same ledger instance, not a
    /// fresh adapter constructed by each executor.
    pub(crate) fn set_invocation_ledger(
        &mut self,
        ledger: crate::server::tool_invocation_runtime::RuntimeToolInvocationLedger,
    ) {
        self.invocation_ledger = Some(ledger);
    }

    #[cfg(test)]
    pub(crate) async fn durable_invocation_record_for_test(
        &self,
        identity: &astra_turn_types::ToolInvocationIdentity,
    ) -> Option<astra_turn_types::ToolInvocationRecord> {
        self.invocation_ledger
            .as_ref()?
            .get(identity)
            .await
            .ok()
            .flatten()
    }

    #[cfg(test)]
    fn enable_semantic_read_cache_store_for_test(
        &mut self,
        limits: astra_turn_types::SemanticReadCacheLimits,
    ) -> Result<(), String> {
        if self.invocation_ledger.is_none() {
            return Err(
                "durable invocation ledger must be enabled before semantic read cache".to_string(),
            );
        }
        self.semantic_read_observation_store = Some(
            crate::server::semantic_read_observation_runtime::RuntimeSemanticReadObservationStore::new(
                limits,
            )
            .map_err(|error| error.to_string())?,
        );
        Ok(())
    }

    // ── Session tool wrappers (delegate to extracted module functions) ──────

    pub(crate) fn journal_user_id(&self) -> &str {
        &self.user_id
    }

    pub(super) async fn adjust_config(&self, args: &Value) -> String {
        crate::server::tool_session_config::execute_adjust_config(
            self.user_id.clone(),
            self.session_id.clone(),
            self.observability_session.clone(),
            self.session_config.inner.clone(),
            args.clone(),
            {
                let store = self.session_artifact_store.clone();
                let user_id = self.user_id.clone();
                move |workspace| {
                    let store = store.clone();
                    let user_id = user_id.clone();
                    async move {
                        let Some(store) = store else {
                            return Ok(());
                        };
                        astra_services::session_workspace::persist_remote_workspace(
                            &workspace,
                            &user_id,
                            store.as_ref(),
                        )
                        .await
                        .map(|_| ())
                        .map_err(|error| format!("adjust_config: {error}"))
                    }
                }
            },
            self.session_state_journal.clone(),
            self.journal_turn_index.load(Ordering::Relaxed),
        )
        .await
    }

    // ── Introspect snapshot update ──────────────────────────────────────────

    pub(crate) fn update_introspect_snapshot(
        &self,
        snapshot: astra_turn_core::introspect::IntrospectSnapshot,
    ) {
        if let Ok(mut guard) = self.introspect_snapshot.write() {
            *guard = Some(snapshot);
        }
    }

    pub fn with_capabilities(
        mut self,
        capabilities: astra_turn_core::capability::CapabilitySet,
    ) -> Self {
        self.capabilities = capabilities;
        self
    }

    pub fn with_enforce_server_tool_capabilities(mut self, enforce: bool) -> Self {
        self.enforce_server_tool_capabilities = enforce;
        self
    }

    pub fn with_server_builtin_tools_disabled(mut self) -> Self {
        self.capabilities = astra_turn_core::capability::CapabilitySet::empty();
        self.enforce_server_tool_capabilities = true;
        self.server_service_tools_enabled = false;
        self.control_plane_tools_enabled = false;
        self
    }

    pub fn with_server_service_tools_disabled(mut self) -> Self {
        self.server_service_tools_enabled = false;
        self
    }

    /// Mark explicit tool names as admitted for edge dispatch. These tools
    /// bypass only the server capability surface check; the selected Edge
    /// provider must still be executable when visibility and calls are
    /// resolved. Execution is routed through `ToolExecutionService` to the
    /// edge agent via WebSocket — server-local execution is never attempted.
    pub fn with_edge_admitted_tools(mut self, tools: &[String]) -> Self {
        self.edge_admitted_tools = tools
            .iter()
            .map(|t| t.trim().to_ascii_lowercase())
            .filter(|t| !t.is_empty())
            .collect();
        tracing::debug!(
            edge_admitted_tools = ?self.edge_admitted_tools,
            "edge_tool_schema: ServerToolExecutor::with_edge_admitted_tools"
        );
        self
    }

    /// Set the MCP client manager for forwarding `mcp__*` tool calls.
    pub fn set_mcp_manager(
        &mut self,
        manager: Arc<tokio::sync::RwLock<astra_mcp::McpClientManager>>,
    ) {
        self.mcp_manager = Some(manager);
    }

    pub(crate) fn set_agent_binding_mcp(
        &mut self,
        agent_binding_mcp: Arc<super::runtime_mcp::AgentBindingMcpRuntime>,
    ) {
        self.agent_binding_mcp = Some(agent_binding_mcp);
    }

    pub(crate) fn set_capability_source(
        &mut self,
        source: Option<Arc<super::capability_source::CapabilitySourceRuntime>>,
    ) {
        self.capability_source = source;
    }

    /// An explicit source scope can authorize only a materialized selection
    /// with a canonical descriptor. Alias shape alone never grants admission.
    pub(crate) fn request_allows_source_selection(
        &self,
        name: &str,
        allowed: &HashSet<String>,
    ) -> bool {
        self.source_selection_discovery_tool(name)
            .is_some_and(|parent| allowed.contains(&parent))
    }

    /// Return the discovery tool for an exact, materialized source selection.
    /// A matching public alias without an indexed descriptor has no authority.
    pub(crate) fn source_selection_discovery_tool(&self, name: &str) -> Option<String> {
        let (parent, descriptor) = self
            .capability_source
            .as_ref()
            .and_then(|source| source.selection_discovery_tool(name))?;
        self.provider_policy_index
            .read()
            .ok()
            .filter(|index| {
                index
                    .resolve(name)
                    .is_some_and(|policy| policy.descriptor == descriptor)
            })
            .map(|_| parent)
    }

    pub(crate) async fn restore_source_selections(
        &self,
        scope: super::capability_source::SourceScope,
        activations: &[astra_turn_types::DeferredToolActivation],
        cancel: Option<&tokio_util::sync::CancellationToken>,
    ) -> Result<Vec<String>, super::capability_source::SourceError> {
        let Some(source) = &self.capability_source else {
            return Ok(Vec::new());
        };
        source.bind_scope(scope, cancel)?;
        let mut expired = Vec::new();
        for activation in activations
            .iter()
            .filter(|activation| source.owns_selection_shape(&activation.name))
        {
            // Restore only indexed descriptors already committed by this run.
            // Neither checkpoint text nor a matching hash can mint custody.
            let materialized = match source.materialize(&activation.name, false).await {
                Ok(materialized) => materialized,
                Err(
                    super::capability_source::SourceError::SelectionNotFound
                    | super::capability_source::SourceError::SelectionChanged,
                ) => {
                    expired.push(activation.name.clone());
                    continue;
                }
                Err(error) => return Err(error),
            };
            self.install_source_materialization(&materialized)?;
        }
        Ok(expired)
    }

    fn install_source_materialization(
        &self,
        materialized: &super::capability_source::MaterializedCapability,
    ) -> Result<(), super::capability_source::SourceError> {
        let mut schemas = self
            .request_scoped_mcp_schemas
            .write()
            .map_err(|_| super::capability_source::SourceError::CustodyUnavailable)?;
        let mut index = self
            .provider_policy_index
            .write()
            .map_err(|_| super::capability_source::SourceError::CustodyUnavailable)?;
        index
            .extend_snapshot(&materialized.snapshot)
            .map_err(|_| super::capability_source::SourceError::SelectionChanged)?;
        if !schemas
            .iter()
            .any(|schema| tool_schema_name(schema) == tool_schema_name(&materialized.schema))
        {
            schemas.push(materialized.schema.clone());
        }
        Ok(())
    }

    async fn execute_source_tool_search(
        &self,
        request: &ToolExecutionRequest,
    ) -> Option<astra_tools::ToolResult> {
        let source = self.capability_source.as_ref()?;
        let names = astra_tools::tool_search::validated_selection_names(&request.args)?;
        let mut seen_source_names = HashSet::new();
        let source_names: Vec<_> = names
            .iter()
            .copied()
            .filter(|name| source.owns_selection_shape(name))
            .filter(|name| seen_source_names.insert(*name))
            .collect();
        if source_names.is_empty() {
            return None;
        }
        let scope = match source.request_scope(request) {
            Ok(scope) => scope,
            Err(error) => return Some(capability_source_tool_search_error_result(error)),
        };
        // Source Skills have their own read contract. Selecting them as tools
        // would describe the wrong capability and hide the useful error.
        for name in &source_names {
            let kind = match source.custody.selection_kind(scope, name).await {
                Ok(kind) => kind,
                Err(error) => return Some(capability_source_tool_search_error_result(error)),
            };
            if kind == super::capability_source::CapabilityKind::Skill {
                let activation = format!("skill(skill_name:\"{name}\")");
                return Some(astra_tools::ToolResult::error(
                    json!({"mode":"error","status":"failed","error":"selection_is_skill",
                        "skill_name":name,"activation":activation})
                    .to_string(),
                ));
            }
        }
        let mut pool = self.current_tool_search_pool_schemas();
        for name in &source_names {
            let materialized = match source.materialize(name, true).await {
                Ok(value) => value,
                Err(error) => return Some(capability_source_tool_search_error_result(error)),
            };
            if let Err(error) = self.install_source_materialization(&materialized) {
                return Some(capability_source_tool_search_error_result(error));
            }
        }
        // Describing a contract does not grant visibility. Use the same
        // canonical admission projection as ordinary request-scoped MCP.
        pool.extend(
            self.ready_request_scoped_mcp_schemas()
                .into_iter()
                .filter(|schema| {
                    tool_schema_name(schema).is_some_and(|name| {
                        names.iter().any(|selected| {
                            if source.owns_selection_shape(selected) {
                                *selected == name
                            } else {
                                astra_tools::tool_search::selection_names_equal(selected, name)
                            }
                        })
                    })
                }),
        );
        remove_prompt_schema_conflicts(&mut pool);
        dedupe_tool_schema_pool(&mut pool);
        Some(astra_tools::tool_search::tool_search_result(
            &pool,
            &request.args,
        ))
    }

    /// Install request-scoped MCP schemas so
    /// `tool_search(names=["NAME"])` can resolve them for deferred activation.
    /// Called by the server loop host after request-scoped MCP discovery.
    ///
    /// Poison handling: MCP schemas are a rebuildable cache. Reset cached
    /// state on poison instead of reusing possibly half-written inner data.
    pub fn set_request_scoped_mcp_schemas(&self, schemas: Vec<Value>) {
        let mut guard = rwlock_write_reset_on_poison(
            &self.request_scoped_mcp_schemas,
            "request_scoped_mcp_schemas",
        );
        *guard = schemas;
    }

    pub fn set_provider_policy_index(
        &self,
        index: astra_turn_core::provider_resolution::ResolvedProviderPolicyIndex,
    ) {
        let mut guard =
            rwlock_write_reset_on_poison(&self.provider_policy_index, "provider_policy_index");
        *guard = index;
    }

    pub(crate) fn provider_policy_index_handle(
        &self,
    ) -> Arc<std::sync::RwLock<astra_turn_core::provider_resolution::ResolvedProviderPolicyIndex>>
    {
        self.provider_policy_index.clone()
    }

    pub(crate) fn source_materialized_schemas(
        &self,
    ) -> Result<Vec<Value>, super::capability_source::SourceError> {
        self.capability_source
            .as_ref()
            .map_or_else(|| Ok(Vec::new()), |source| source.materialized_schemas())
    }

    pub(crate) fn provider_policy_lookup(&self, public_alias: &str) -> ProviderPolicyLookup {
        if let Some(policy) = self
            .provider_policy_index
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .resolve(public_alias)
            .cloned()
        {
            return ProviderPolicyLookup::Resolved(policy);
        }

        let belongs_to_provider_surface = self
            .request_scoped_mcp_schemas_snapshot("provider_policy_lookup")
            .iter()
            .any(|schema| tool_schema_name(schema) == Some(public_alias));
        if belongs_to_provider_surface {
            ProviderPolicyLookup::MissingPolicy {
                public_alias: public_alias.to_string(),
            }
        } else {
            ProviderPolicyLookup::NotProvider
        }
    }

    pub(crate) fn collaborator_policy(
        &self,
        public_alias: &str,
        model: Option<&str>,
    ) -> Result<astra_turn_core::provider_resolution::ResolvedInvocationPolicy, String> {
        self.provider_policy_index
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .resolve_collaborator(public_alias, model)
            .cloned()
    }

    pub fn set_current_searchable_tool_schemas(&self, schemas: &[Value]) {
        let allowed = self.provider_visible_runtime_tool_names();
        let conflicts = prompt_schema_conflicting_tool_names(schemas);
        let names = astra_turn_core::tool::schema::tool_names_from_schemas(schemas)
            .into_iter()
            .filter(|name| allowed.contains(name) && !conflicts.contains(name))
            .collect();
        let mut guard = rwlock_write_reset_on_poison(
            &self.current_searchable_tool_names,
            "current_searchable_tool_names",
        );
        *guard = Some(names);
    }

    /// Install the exact edge-owned provider contracts for this host turn.
    ///
    /// The host has already validated these schemas against the edge profile
    /// and runtime binding. The executor keeps a private copy so deferred
    /// discovery and typed execution can use the same contract without
    /// widening the prompt-visible resident surface.
    pub fn set_current_edge_provider_schemas(&self, schemas: &[Value]) {
        let registry = astra_runtime_env::ToolRegistry::builtins();
        let mut by_name = std::collections::BTreeMap::<String, Value>::new();
        let mut conflicts = HashSet::new();
        for schema in schemas {
            let Some(name) = tool_schema_name(schema) else {
                continue;
            };
            // A client may carry the process-wide deferred manifest back to
            // the server, including canonical control-plane/service names.
            // Those names are not edge-owned contracts: keeping the client
            // projection beside the server projection would create a
            // same-name schema conflict and remove both from discovery. The
            // server catalog is the route owner for these classes; retain
            // only genuinely edge/dynamic contracts in this lane.
            if matches!(
                tool_execution_class(name, &registry),
                ToolExecutionClass::ServerControlPlane | ToolExecutionClass::ServerService
            ) {
                continue;
            }
            match by_name.get(name) {
                Some(existing) if existing != schema => {
                    conflicts.insert(name.to_string());
                }
                Some(_) => {}
                None => {
                    by_name.insert(name.to_string(), schema.clone());
                }
            }
        }
        for name in conflicts {
            by_name.remove(&name);
        }
        let mut schemas = by_name.into_values().collect::<Vec<_>>();
        astra_core::tool_schema::sort_tool_schemas_by_name(&mut schemas);
        let mut guard = rwlock_write_reset_on_poison(
            &self.current_edge_provider_schemas,
            "current_edge_provider_schemas",
        );
        *guard = schemas;
    }

    /// Return the exact provider contract currently admitted for one public
    /// name. Native stages carry this immutable schema into their child
    /// executor so argument validation and readiness use the same contract as
    /// the parent admission boundary.
    pub(crate) fn current_edge_provider_schema(&self, name: &str) -> Option<Value> {
        self.current_edge_provider_schemas_snapshot()
            .into_iter()
            .find(|schema| tool_schema_name(schema) == Some(name))
    }

    /// Install the host's current deferred contract projection. This is a
    /// private discovery/execution catalog, not a provider-visible schema
    /// surface; it may contain action branches narrowed by current typed
    /// admission and must therefore outrank the process-wide registry copy.
    pub fn set_current_deferred_tool_schemas(&self, schemas: &[Value]) {
        let mut guard = rwlock_write_reset_on_poison(
            &self.current_deferred_tool_schemas,
            "current_deferred_tool_schemas",
        );
        *guard = schemas.to_vec();
    }

    /// Install the policy-neutral deferred discovery catalog for this host
    /// turn. Unlike the execution projection, this catalog must remain stable
    /// when a same-turn semantic decision changes only action admission. The
    /// selected compact contract and later carrier validation both read this
    /// exact projection.
    pub fn set_current_discovery_deferred_tool_schemas(&self, schemas: &[Value]) {
        let mut guard = rwlock_write_reset_on_poison(
            &self.current_discovery_deferred_tool_schemas,
            "current_discovery_deferred_tool_schemas",
        );
        *guard = schemas.to_vec();
    }

    pub fn set_current_selected_tool_offers(
        &self,
        offers: HashMap<String, SelectedToolOfferSnapshot>,
    ) {
        let mut guard = rwlock_write_reset_on_poison(
            &self.current_selected_tool_offers,
            "current_selected_tool_offers",
        );
        *guard = offers;
    }

    /// Install one provider offer that was already resolved by canonical
    /// admission. Native collaborator stages execute before the normal model
    /// loop installs its wire surface, so they use this same selected-offer
    /// store rather than falling back to a public tool name.
    pub(crate) fn set_current_selected_provider_offer(
        &self,
        tool_name: &str,
        policy: &astra_turn_core::provider_resolution::ResolvedInvocationPolicy,
        route: crate::server::tool_route_selection::ToolExecutionRouteKind,
    ) {
        let offer = SelectedToolOfferSnapshot::new_with_route_digest_and_native(
            tool_name,
            policy.descriptor.identity.provider_binding.as_str(),
            route,
            Some(policy.descriptor.descriptor_version.to_string()),
            policy.descriptor.identity.native_tool_id.as_str(),
        );
        self.set_current_selected_tool_offers(HashMap::from([(tool_name.to_string(), offer)]));
    }

    pub fn set_current_activatable_tool_names(&self, names: HashSet<String>) {
        let names = self.runtime_bound_tool_names(names);
        let mut guard = rwlock_write_reset_on_poison(
            &self.current_activatable_tool_names,
            "current_activatable_tool_names",
        );
        *guard = Some(names);
    }

    pub fn current_activatable_tool_names_snapshot(&self) -> HashSet<String> {
        self.current_activatable_tool_names_state()
            .unwrap_or_default()
    }

    fn current_activatable_tool_names_state(&self) -> Option<HashSet<String>> {
        rwlock_read_clone_or_default(
            &self.current_activatable_tool_names,
            "current_activatable_tool_names_snapshot",
        )
    }

    pub(crate) fn current_searchable_tool_names(&self) -> Option<HashSet<String>> {
        rwlock_read_clone_or_default(
            &self.current_searchable_tool_names,
            "current_searchable_tool_names",
        )
    }

    fn current_selected_tool_offer(&self, tool_name: &str) -> Option<SelectedToolOfferSnapshot> {
        rwlock_read_clone_or_default(
            &self.current_selected_tool_offers,
            "current_selected_tool_offers",
        )
        .get(tool_name)
        .cloned()
    }

    pub(super) fn current_tool_search_pool_schemas(&self) -> Vec<Value> {
        // Older direct executor callers install only the execution projection;
        // use it as a narrow fallback. The server host always installs both
        // projections before a live turn, so production discovery remains
        // tied to the policy-neutral catalog above.
        let mut scoped_deferred = self.current_discovery_deferred_tool_schemas_snapshot();
        if scoped_deferred.is_empty() {
            scoped_deferred = self.current_deferred_tool_schemas_snapshot();
        }
        let mut pool =
            if self.current_searchable_tool_names().is_some() && !scoped_deferred.is_empty() {
                scoped_deferred.clone()
            } else {
                self.capability_filtered_server_tool_schemas()
            };
        let activatable = self.current_activatable_tool_names_snapshot();
        if !activatable.is_empty() {
            let mut activatable_pool = if !scoped_deferred.is_empty() {
                scoped_deferred.clone()
            } else {
                self.capability_filtered_server_tool_schemas()
            };
            retain_tool_schemas_by_names(&mut activatable_pool, &activatable);
            activatable_pool.retain(|schema| {
                tool_schema_name(schema).is_some_and(|name| self.tool_runtime_ready(name))
            });
            pool.extend(activatable_pool);
        }
        // Edge-owned contracts enter discovery only after the host has
        // installed the current wire surface. The final name filter below
        // still requires either a resident schema or a manifest activation.
        if self.current_searchable_tool_names().is_some() {
            pool.extend(self.current_edge_provider_schemas_snapshot());
        }
        pool.extend(self.ready_request_scoped_mcp_schemas());
        remove_prompt_schema_conflicts(&mut pool);
        dedupe_tool_schema_pool(&mut pool);

        // The private discovery pool is still an executable contract. Do not
        // let a dynamic schema appear merely because it was copied into the
        // control-plane profile: EdgeWs has no descriptor-aware execution
        // path for unknown names, while EdgeLedger does. Built-ins continue
        // through the normal readiness/admission checks below.
        pool.retain(|schema| {
            tool_schema_name(schema).is_some_and(|name| self.tool_runtime_ready(name))
        });

        let Some(mut searchable_names) = self.current_searchable_tool_names() else {
            return crate::server::tool_binding_projection::capability_filter_tool_schemas_for_binding_with_context(
                pool,
                self.execution_binding.workspace(),
                self.execution_binding.executor(),
                self.execution_binding.runtime(),
                self.tool_admission_context(),
            );
        };
        let activatable_names = self.current_activatable_tool_names_snapshot();
        searchable_names.extend(activatable_names.clone());
        retain_tool_schemas_by_names(&mut pool, &searchable_names);
        pool
    }

    pub(crate) fn request_scoped_mcp_schemas_snapshot(&self, label: &str) -> Vec<Value> {
        rwlock_read_clone_or_default(&self.request_scoped_mcp_schemas, label)
    }

    pub(crate) fn ready_request_scoped_mcp_schemas(&self) -> Vec<Value> {
        let schemas = self.request_scoped_mcp_schemas_snapshot("request_scoped_mcp_schemas_ready");
        let mut context = self.tool_admission_context();
        context.request_scoped_mcp_provider_ready = !schemas.is_empty();
        let registry = astra_runtime_env::ToolRegistry::builtins();
        let mut ready = schemas
            .iter()
            .filter(|schema| {
                tool_schema_name(schema).is_some_and(|name| {
                    if !self.mcp_tool_has_runtime_binding(name) {
                        return false;
                    }
                    crate::server::tool_admission::resolve_tool_admission_for_binding_with_context(
                        name,
                        &schemas,
                        &WorkspaceBinding::none(),
                        &ExecutorBinding::request_scoped_mcp(),
                        None,
                        &registry,
                        context.clone(),
                    )
                    .visible
                })
            })
            .cloned()
            .collect::<Vec<_>>();
        astra_core::tool_schema::sort_tool_schemas_by_name(&mut ready);
        ready
    }

    async fn execute_mcp_tool(
        &self,
        request: &ToolExecutionRequest,
        prepared: Option<&astra_mcp::PreparedMcpToolCall>,
        cancel_token: Option<&CancellationToken>,
        may_have_effects: bool,
    ) -> astra_tools::ToolResult {
        let name = request.tool_name.as_str();
        let args = &request.args;
        let tool_call_id = non_empty_identity(&request.tool_call_id);
        let semantic_read_condition = request.policy.semantic_read_condition.as_ref();
        let admission_deadline = request.policy.admission_deadline;
        let prepared = if self.agent_binding_mcp.is_none() {
            let Some(mgr) = &self.mcp_manager else {
                return astra_tools::ToolResult::error(format!(
                    "Error: Tool '{name}' is not available — no MCP manager configured."
                ));
            };
            Some(match prepared {
                Some(prepared) => prepared.clone(),
                None => match mgr.read().await.prepare_tool_call_by_mcp_name(name) {
                    Ok(prepared) => prepared,
                    Err(error) => {
                        return astra_tools::ToolResult::error(format!(
                            "Error: MCP tool '{name}' cannot be prepared: {error}"
                        ));
                    }
                },
            })
        } else {
            None
        };
        // A prepared MCP call owns the resolved provider policy, including
        // when invoked through the dynamic-tool adapter.
        let may_have_effects = prepared.as_ref().map_or(may_have_effects, |call| {
            call.policy().effect != ResolvedToolEffect::ReadOnly
        });
        let mut interaction_response: Option<ProviderInteractionResponse> = None;
        let mut seen_interaction_ids = HashSet::new();
        loop {
            let prior_dispatch = !seen_interaction_ids.is_empty();
            if cancel_token.is_some_and(CancellationToken::is_cancelled) {
                return mcp_cancelled_tool_result(name, prior_dispatch);
            }
            if let Some(result) =
                astra_tools::dispatch_deadline_result(admission_deadline, prior_dispatch)
            {
                return if prior_dispatch {
                    mark_mcp_call_dispatched(result)
                } else {
                    result
                };
            }
            #[cfg(test)]
            if let Some(before_transport) = &self.mcp_before_transport {
                before_transport();
            }
            let result = if let Some(agent_binding_mcp) = &self.agent_binding_mcp {
                let Some(tool_call_id) = tool_call_id else {
                    return astra_tools::ToolResult::error(format!(
                        "Agent Binding MCP tool '{name}' is missing its trusted tool call identity."
                    ));
                };
                let result = if let Some(source) = self
                    .capability_source
                    .as_ref()
                    .filter(|source| source.owns_selection_shape(name))
                {
                    match source.invoke(request, interaction_response.as_ref(), cancel_token).await {
                        Ok(result) => Ok(result),
                        Err(super::capability_source::SourceInvocationError::Rpc(error)) => Err(error),
                        Err(super::capability_source::SourceInvocationError::AdmissionDeadlineExpired) => {
                            let result = astra_tools::dispatch_deadline_result(
                                request.policy.admission_deadline, prior_dispatch,
                            ).expect("source expiry refers to this invocation's monotonic deadline");
                            return if prior_dispatch { mark_mcp_call_dispatched(result) } else { result };
                        }
                        Err(super::capability_source::SourceInvocationError::CancelledBeforeDispatch) => {
                            return mcp_cancelled_tool_result(name, prior_dispatch);
                        }
                    }
                } else {
                    agent_binding_mcp
                        .call_tool_by_mcp_name(
                            name,
                            args,
                            tool_call_id,
                            semantic_read_condition,
                            interaction_response.as_ref(),
                            cancel_token,
                        )
                        .await
                };
                if result
                    .as_ref()
                    .is_err_and(|error| error.is_cancelled_before_dispatch())
                {
                    return mcp_cancelled_tool_result(name, prior_dispatch);
                }
                result.map_err(|error| {
                    mcp_call_error_result(
                        super::runtime_mcp::redact_mcp_error_text(&format!(
                            "Agent Binding MCP tool '{name}' failed on server '{}': {error}",
                            agent_binding_mcp.server_name()
                        )),
                        error.outcome_unknown()
                            || (prior_dispatch && !error.provider_acknowledged()),
                        error.is_timeout(),
                        error.json_rpc_code(),
                        may_have_effects,
                    )
                })
            } else {
                let protocol_metadata = interaction_response.as_ref().map(|response| {
                    Map::from_iter([(
                        PROVIDER_INTERACTION_RESPONSE_METADATA_KEY.to_string(),
                        serde_json::to_value(response)
                            .expect("provider interaction response must serialize"),
                    )])
                });
                let result = prepared
                    .as_ref()
                    .expect("non-Agent-Binding MCP call was prepared before admission")
                    .call_with_cancel(args.clone(), protocol_metadata, cancel_token)
                    .await;
                if matches!(
                    result,
                    Err(astra_mcp::McpToolCallError::CancelledBeforeDispatch)
                ) {
                    return mcp_cancelled_tool_result(name, prior_dispatch);
                }
                result
                    .map(|result| {
                        astra_mcp::extract_tool_call_result_with_limit(
                            &result,
                            astra_mcp::MAX_RESULT_CONTENT_LENGTH,
                        )
                    })
                    .map_err(|error| {
                        let error = error.into_service_error();
                        let detail = astra_mcp::format_service_error(&error);
                        let error = astra_mcp::McpError::Service(error);
                        mcp_call_error_result(
                            super::runtime_mcp::redact_mcp_error_text(&format!(
                                "MCP tool '{name}' failed: {detail}"
                            )),
                            error.outcome_unknown()
                                || (prior_dispatch && !error.provider_acknowledged()),
                            error.is_timeout(),
                            error.json_rpc_code(),
                            may_have_effects,
                        )
                    })
            };
            let mut result = match result {
                Ok(result) => result,
                Err(result) => return mark_mcp_call_dispatched(result),
            };
            let requires_interaction = result.requires_interaction();
            if let Some(source) = &self.capability_source {
                if let Err(error) = source.register_result(request, &mut result).await {
                    let mut failure = capability_source_error_result(error);
                    if requires_interaction {
                        failure = failure.with_execution_outcome_unknown();
                    } else {
                        let fields = failure.metadata.get_or_insert_default();
                        astra_tools::execution_outcome::insert_started_execution_fact(fields);
                        fields.insert("provider_outcome_acknowledged".into(), Value::Bool(true));
                    }
                    return mark_mcp_call_dispatched(failure);
                }
            }
            match result.into_provider_outcome() {
                ProviderCallOutcome::InteractionRequired(request) => {
                    if !seen_interaction_ids.insert(request.request_id.clone()) {
                        return mcp_interaction_error_result(format!(
                            "Provider repeated already-resolved interaction request '{}'; the tool call was stopped because it made no progress.",
                            request.request_id
                        ));
                    }
                    if seen_interaction_ids.len() > MAX_PROVIDER_INTERACTION_ROUNDS_PER_TOOL_CALL {
                        return mcp_interaction_error_result(format!(
                            "Provider exceeded the maximum of {MAX_PROVIDER_INTERACTION_ROUNDS_PER_TOOL_CALL} sequential interactions for one tool call."
                        ));
                    }
                    let Some(gate) = self.provider_interaction_gate.as_ref() else {
                        return mcp_interaction_error_result(
                            "Provider requested user interaction, but no provider interaction gate is configured."
                                .to_string(),
                        );
                    };
                    interaction_response = Some(match gate.request_interaction(&request).await {
                        ProviderInteractionDecision::Submitted(payload) => {
                            ProviderInteractionResponse {
                                request_id: request.request_id.clone(),
                                outcome: ProviderInteractionOutcome::Submitted,
                                payload: Some(payload),
                            }
                        }
                        ProviderInteractionDecision::Cancelled => {
                            let mut result = mcp_cancelled_tool_result(name, true);
                            result.output =
                                "Provider interaction was cancelled by the user.".into();
                            return result;
                        }
                        ProviderInteractionDecision::Timeout => {
                            return mark_mcp_call_dispatched(mcp_call_error_result(
                                "Provider interaction timed out before the user responded."
                                    .to_string(),
                                true,
                                true,
                                None,
                                may_have_effects,
                            ));
                        }
                        ProviderInteractionDecision::DeliveryFailed(failure) => {
                            return mcp_interaction_error_result(failure.to_string());
                        }
                        ProviderInteractionDecision::Error(error) => {
                            return mcp_interaction_error_result(format!(
                                "Provider interaction failed: {error}"
                            ));
                        }
                    });
                }
                outcome => {
                    let mut result = tool_result_from_provider_outcome(outcome);
                    if result.is_error && !requires_interaction {
                        result
                            .metadata
                            .get_or_insert_default()
                            .insert("side_effects_maybe".into(), Value::Bool(may_have_effects));
                    }
                    return mark_mcp_call_dispatched(if requires_interaction {
                        // Invalid interaction metadata is a local protocol failure,
                        // not a provider-authored terminal tool failure.
                        result.with_execution_outcome_unknown()
                    } else {
                        result
                    });
                }
            }
        }
    }

    #[cfg(test)]
    pub(super) fn supports_server_tool_name(&self, tool: &str) -> bool {
        let supported_names = resolved_server_tool_names(
            &self.capabilities,
            self.execution_binding.workspace(),
            self.execution_binding.executor(),
            self.execution_binding.runtime(),
        );
        supported_names.contains(tool) && self.tool_runtime_ready(tool)
    }

    fn capability_filtered_server_tool_schemas(&self) -> Vec<Value> {
        if !self.server_service_tools_enabled && !self.control_plane_tools_enabled {
            return Vec::new();
        }
        let mut schemas = capability_filtered_server_tool_schemas_with_context(
            &self.capabilities,
            self.execution_binding.workspace(),
            self.execution_binding.executor(),
            self.execution_binding.runtime(),
            self.tool_admission_context(),
        );
        schemas.retain(|schema| {
            tool_schema_name(schema).is_some_and(|name| {
                self.tool_runtime_ready(name)
                    && (name != "run_script" || astra_sandbox::process_scope_available())
            })
        });
        schemas
    }

    pub(crate) fn has_runtime_binding(&self, name: &str) -> bool {
        self.tool_has_runtime_binding(name)
    }

    /// Whether this execution environment has durable Work storage.  A
    /// session's Work binding is intentionally separate: it is a typed
    /// operation precondition, not tool-surface readiness.
    pub(crate) fn work_service_available(&self) -> bool {
        self.service_pool.is_some()
    }

    /// Whether this run is currently bound to canonical Work.
    pub(crate) fn has_work_binding(&self) -> bool {
        self.work_binding.get().is_some()
    }

    /// Revalidate the one canonical Work fact that can authorize final goal
    /// synthesis. This is intentionally a final-boundary read: process-local
    /// receipts and provider transcript are presentation evidence, not
    /// execution authority.
    pub(crate) async fn committed_work_synthesis_authorized(
        &self,
        user_id: &str,
        session_id: &str,
        run_id: &str,
        authorized_owner_generation: u64,
    ) -> Result<bool, String> {
        macro_rules! deny {
            ($reason:literal) => {{
                tracing::debug!(
                    target: "astra_runtime::work",
                    reason = $reason,
                    user_id = %user_id,
                    session_id = %session_id,
                    run_id = %run_id,
                    owner_generation = authorized_owner_generation,
                    "canonical Work final synthesis denied"
                );
                return Ok(false);
            }};
        }
        let Some(binding) = self.work_binding.get() else {
            deny!("missing_binding");
        };
        if self.has_active_primary_work_attempt() {
            tracing::debug!(
                target: "astra_runtime::work",
                active_attempt = ?self.active_primary_work_attempt(),
                user_id = %user_id,
                session_id = %session_id,
                run_id = %run_id,
                owner_generation = authorized_owner_generation,
                "canonical Work final synthesis denied: active primary attempt"
            );
            return Ok(false);
        }
        if binding.owner_id.as_str() != user_id || binding.session_id.as_str() != session_id {
            deny!("binding_identity_mismatch");
        }
        let snapshot = binding
            .repository
            .load_task_execution_snapshot_for_session(&binding.owner_id, &binding.session_id)
            .await
            .map_err(|error| format!("could not revalidate canonical Work completion: {error}"))?;
        if snapshot.basis().work_id != binding.work_id
            || snapshot.basis().branch_id != binding.branch_id
        {
            deny!("binding_snapshot_mismatch");
        }

        let Some(control_epoch) =
            snapshot.final_synthesis_control_epoch(run_id, authorized_owner_generation)
        else {
            deny!("missing_terminal_cut");
        };
        let Some(pool) = self.service_pool.as_ref() else {
            return Err("durable Run store is unavailable for final Work synthesis".to_string());
        };
        // This is the same bounded indexed range seek used by durable action
        // admission. Any semantic user intent accepted after the settlement's
        // trusted admission epoch invalidates the terminal Work cut.
        let newer_user_intent = sqlx::query_scalar::<_, i64>(
            "SELECT event_idx
             FROM agent_run_events
             WHERE user_id = ? AND run_id = ? AND event_type = 'user_intent'
               AND event_idx > ?
             ORDER BY event_idx ASC
             LIMIT 1",
        )
        .bind(user_id)
        .bind(run_id)
        .bind(control_epoch)
        .fetch_optional(pool.get())
        .await
        .map_err(|error| {
            format!("could not revalidate newer user intent for final Work synthesis: {error}")
        })?;
        if newer_user_intent.is_some() {
            deny!("newer_user_intent");
        }
        Ok(true)
    }

    /// Mark this executor as the terminal executor for a durable WorkItem.
    /// Delegated attempts receive their immutable binding before execution;
    /// root sessions retain the default coordinator role and instead require
    /// an installed active primary attempt.
    pub(crate) fn set_delegated_work_item(
        &mut self,
        run_id: String,
        item: astra_services::runs::DurableWorkItemRunBinding,
    ) {
        self.delegated_work_item = Some((run_id, item));
    }

    pub(crate) fn has_active_primary_work_attempt(&self) -> bool {
        self.active_primary_work_attempt
            .read()
            .is_ok_and(|attempt| attempt.is_some())
    }

    pub(crate) fn has_assigned_work_item_attempt(&self) -> bool {
        self.delegated_work_item.is_some() || self.has_active_primary_work_attempt()
    }

    pub(super) fn active_primary_work_attempt(&self) -> Option<ActivePrimaryWorkAttempt> {
        self.active_primary_work_attempt.read().ok()?.clone()
    }

    pub(crate) fn primary_work_handoff(
        &self,
        expected_user_id: &str,
        expected_session_id: &str,
        producer_run_id: &str,
    ) -> PrimaryWorkHandoff {
        if self.user_id != expected_user_id || self.session_id != expected_session_id {
            return PrimaryWorkHandoff::Unavailable {
                reason: PrimaryWorkUnavailable::BindingMismatch,
            };
        }
        let Ok(active) = self.active_primary_work_attempt.read() else {
            return PrimaryWorkHandoff::Unavailable {
                reason: PrimaryWorkUnavailable::AttemptLockUnavailable,
            };
        };
        let Some(binding) = self.work_binding.get() else {
            return if active.is_none() && self.delegated_work_item.is_none() {
                PrimaryWorkHandoff::NoBinding
            } else {
                PrimaryWorkHandoff::Unavailable {
                    reason: PrimaryWorkUnavailable::BindingMismatch,
                }
            };
        };
        if binding.owner_id.as_str() != self.user_id
            || binding.session_id.as_str() != self.session_id
            || active
                .as_ref()
                .is_some_and(|attempt| attempt.executor_run_id != producer_run_id)
            || self
                .delegated_work_item
                .as_ref()
                .is_some_and(|(run_id, _)| run_id != producer_run_id || active.is_some())
        {
            return PrimaryWorkHandoff::Unavailable {
                reason: PrimaryWorkUnavailable::BindingMismatch,
            };
        }
        let item = active
            .as_ref()
            .map(
                |attempt| astra_services::runs::WorkItemRuntimeBindingRequest {
                    item_id: attempt.item_id.clone(),
                    item_revision: attempt.item_revision,
                    attempt_id: attempt.attempt_id.clone(),
                },
            )
            .or_else(|| {
                self.delegated_work_item.as_ref().map(|(_, item)| {
                    astra_services::runs::WorkItemRuntimeBindingRequest {
                        item_id: item.item_id().as_str().into(),
                        item_revision: item.item_revision().get(),
                        attempt_id: item.attempt_id().as_str().into(),
                    }
                })
            });
        let binding = astra_services::runs::WorkRuntimeBindingRequest {
            work_id: binding.work_id.as_str().into(),
            branch_id: binding.branch_id.as_str().into(),
            item,
        };
        let snapshot = if binding.item.is_some() {
            PrimaryWorkHandoff::Active { binding }
        } else {
            PrimaryWorkHandoff::BindingOnly { binding }
        };
        if snapshot.validate().is_err() {
            return PrimaryWorkHandoff::Unavailable {
                reason: PrimaryWorkUnavailable::BindingMismatch,
            };
        }
        snapshot
    }

    pub(super) fn bind_work_establishment_operation(
        &self,
        tool_call_id: &str,
        operation_id: &str,
    ) -> Result<(), String> {
        self.bind_work_establishment_invocation(
            tool_call_id,
            WorkEstablishmentInvocation::Establish {
                operation_id: operation_id.to_string(),
            },
        )
    }

    pub(super) fn bind_work_establishment_defer(
        &self,
        tool_call_id: &str,
        operation_id: &str,
    ) -> Result<(), String> {
        self.bind_work_establishment_invocation(
            tool_call_id,
            WorkEstablishmentInvocation::DeferPending {
                operation_id: operation_id.to_string(),
            },
        )
    }

    fn bind_work_establishment_invocation(
        &self,
        tool_call_id: &str,
        invocation: WorkEstablishmentInvocation,
    ) -> Result<(), String> {
        let operation_id = invocation.operation_id();
        if tool_call_id.trim().is_empty() || operation_id.trim().is_empty() {
            return Err("Work establishment provenance requires complete identities".to_string());
        }
        let mut bindings = self
            .work_establishment_invocations
            .write()
            .map_err(|_| "Work establishment provenance is unavailable".to_string())?;
        match bindings.get(tool_call_id) {
            Some(existing) if existing == &invocation => Ok(()),
            Some(_) => Err("physical tool call is bound to another Work operation".to_string()),
            None => {
                bindings.insert(tool_call_id.to_string(), invocation);
                Ok(())
            }
        }
    }

    pub(super) fn work_establishment_invocation(
        &self,
        tool_call_id: &str,
    ) -> Option<WorkEstablishmentInvocation> {
        self.work_establishment_invocations
            .read()
            .ok()?
            .get(tool_call_id)
            .cloned()
    }

    pub(super) async fn transition_active_primary_work_attempt_carrier(
        &self,
        run_id: &str,
        target: astra_services::work::PrimaryWorkAttemptCarrierState,
    ) -> Result<bool, String> {
        let Some(active) = self.active_primary_work_attempt() else {
            return Ok(false);
        };
        if active.executor_run_id != run_id {
            return Err("active Work attempt belongs to a different durable run".to_string());
        }
        let Some(pool) = self.service_pool.clone() else {
            return Err("canonical Work storage is unavailable".to_string());
        };
        astra_services::work::DatabaseWorkAttemptSettlementService::new(pool)
            .transition_primary_carriers_for_run(&self.user_id, run_id, target)
            .await
            .map_err(|error| error.to_string())
    }

    pub(super) fn install_active_primary_work_attempt(
        &self,
        attempt: ActivePrimaryWorkAttempt,
    ) -> Result<(), String> {
        let mut current = self
            .active_primary_work_attempt
            .write()
            .map_err(|_| "canonical Work attempt state is unavailable".to_string())?;
        match current.as_ref() {
            Some(existing) if existing == &attempt => Ok(()),
            Some(_) => Err("another canonical Work task is already active".to_string()),
            None => {
                *current = Some(attempt);
                Ok(())
            }
        }
    }

    pub(super) fn advance_active_primary_work_attempt(
        &self,
        settled_attempt_id: &str,
        successor: Option<ActivePrimaryWorkAttempt>,
    ) -> Result<(), String> {
        let mut current = self
            .active_primary_work_attempt
            .write()
            .map_err(|_| "canonical Work attempt state is unavailable".to_string())?;
        match current.as_ref() {
            Some(existing) if existing.attempt_id == settled_attempt_id => {
                *current = successor;
                Ok(())
            }
            Some(_) => Err("canonical Work attempt identity changed before settlement".to_string()),
            None => Err("no canonical Work task is active".to_string()),
        }
    }

    pub(super) fn retire_active_primary_work_attempt(
        &self,
        item_id: &str,
        item_revision: i64,
    ) -> Result<bool, String> {
        let mut current = self
            .active_primary_work_attempt
            .write()
            .map_err(|_| "canonical Work attempt state is unavailable".to_string())?;
        if current.as_ref().is_some_and(|active| {
            active.item_id == item_id && active.item_revision == item_revision
        }) {
            *current = None;
            return Ok(true);
        }
        Ok(false)
    }

    pub(crate) fn runtime_bound_tool_names(&self, names: HashSet<String>) -> HashSet<String> {
        let allowed = self.provider_visible_runtime_tool_names();
        astra_turn_core::tool::deferred_activation::runtime_bound_tool_names(names, |name| {
            allowed.contains(name)
        })
    }

    fn provider_visible_runtime_tool_names(&self) -> HashSet<String> {
        let mut names: HashSet<String> = self
            .capability_filtered_server_tool_schemas()
            .iter()
            .filter_map(|schema| tool_schema_name(schema).map(str::to_string))
            .collect();
        names.extend(
            self.ready_request_scoped_mcp_schemas()
                .iter()
                .filter_map(|schema| tool_schema_name(schema).map(str::to_string)),
        );
        if self.current_edge_provider_binding() {
            names.extend(
                self.current_edge_provider_schemas_snapshot()
                    .iter()
                    .filter_map(|schema| tool_schema_name(schema).map(str::to_string)),
            );
        }
        names
    }

    fn current_edge_provider_schemas_snapshot(&self) -> Vec<Value> {
        rwlock_read_clone_or_default(
            &self.current_edge_provider_schemas,
            "current_edge_provider_schemas",
        )
    }

    fn current_deferred_tool_schemas_snapshot(&self) -> Vec<Value> {
        rwlock_read_clone_or_default(
            &self.current_deferred_tool_schemas,
            "current_deferred_tool_schemas",
        )
    }

    fn current_discovery_deferred_tool_schemas_snapshot(&self) -> Vec<Value> {
        rwlock_read_clone_or_default(
            &self.current_discovery_deferred_tool_schemas,
            "current_discovery_deferred_tool_schemas",
        )
    }

    fn current_edge_provider_schema_contains(&self, name: &str) -> bool {
        self.current_edge_provider_schemas_snapshot()
            .iter()
            .any(|schema| tool_schema_name(schema) == Some(name))
    }

    fn current_edge_provider_binding(&self) -> bool {
        matches!(
            self.execution_binding.workspace().kind,
            WorkspaceBindingKind::EdgeWorkspace
        ) && matches!(
            self.execution_binding.executor().kind,
            ExecutorBindingKind::EdgeAgent
        ) && matches!(
            self.execution_binding.executor().status,
            ExecutorStatus::Online | ExecutorStatus::Degraded
        ) && matches!(
            self.execution_binding.executor().transport,
            ToolTransportKind::EdgeWs | ToolTransportKind::EdgeLedger
        )
    }

    pub(crate) fn tool_runtime_ready(&self, name: &str) -> bool {
        matches!(
            self.executor_tool_readiness(name),
            ExecutorToolReadiness::Ready
        )
    }

    fn executor_tool_readiness(&self, name: &str) -> ExecutorToolReadiness {
        self.executor_tool_readiness_for_call(name, &Value::Null)
    }

    fn tool_admission_context(&self) -> ToolAdmissionContext {
        let mut context = self
            .tool_execution_service
            .tool_admission_context_snapshot();
        context.server_service_provider_ready = self.server_service_tools_enabled;
        context.control_plane_provider_ready = self.control_plane_tools_enabled;
        context.request_scoped_mcp_provider_ready = !self
            .request_scoped_mcp_schemas_snapshot("request_scoped_mcp_admission")
            .is_empty();
        match self.provider_policy_index.read() {
            Ok(index) => context.resolved_provider_descriptors = index.descriptor_refs(),
            Err(_) => context.policy_snapshot_available = false,
        }
        context
    }

    fn executor_tool_readiness_for_call(&self, name: &str, args: &Value) -> ExecutorToolReadiness {
        if self.current_edge_provider_binding() && self.current_edge_provider_schema_contains(name)
        {
            // The websocket handshake still advertises and authorizes only
            // registry-owned tools. Unknown provider contracts are executable
            // only through the authenticated callback ledger, where the
            // provider descriptor and full schema are carried by the host.
            if astra_runtime_env::ToolRegistry::builtins()
                .get(name)
                .is_none()
                && !matches!(
                    self.execution_binding.executor().transport,
                    ToolTransportKind::EdgeLedger
                )
                && !self.edge_admitted_tools.contains(name)
            {
                return ExecutorToolReadiness::UnknownTool;
            }
            tracing::debug!(
                tool_name = %name,
                "edge_tool_schema: typed edge provider contract → Ready"
            );
            return ExecutorToolReadiness::Ready;
        }

        if astra_runtime_env::is_mcp_namespaced_tool_name(name) {
            if let Some(denial) = self.request_scoped_mcp_admission_policy_denial(name) {
                return ExecutorToolReadiness::RuntimeEnvironmentDenied(denial);
            }
            return self.mcp_executor_tool_readiness(name);
        }

        let runtime_registry = astra_runtime_env::ToolRegistry::builtins();
        let runtime_registry_knows_tool = runtime_registry.get(name).is_some();

        if let Some(denial) = self.runtime_environment_tool_denial(name, args) {
            return ExecutorToolReadiness::RuntimeEnvironmentDenied(denial);
        }

        // Edge admission bypasses only Server-local capability configuration.
        // Runtime admission above remains authoritative for provider readiness,
        // route, workspace authority, schema, and offer policy. An admission
        // snapshot can therefore never outlive or widen its provider binding.
        if self
            .edge_admitted_tools
            .contains(&name.to_ascii_lowercase())
            && matches!(
                self.execution_binding.executor().kind,
                ExecutorBindingKind::EdgeAgent
            )
            && matches!(
                self.execution_binding.executor().status,
                ExecutorStatus::Online | ExecutorStatus::Degraded
            )
        {
            tracing::debug!(tool_name = %name, "edge_tool_schema: tool_admission: edge_admitted → Ready");
            return ExecutorToolReadiness::Ready;
        }

        let Some(meta) = astra_turn_core::tool::registry::meta::tool_meta(name) else {
            return if runtime_registry_knows_tool {
                ExecutorToolReadiness::Ready
            } else {
                ExecutorToolReadiness::UnknownTool
            };
        };

        if !runtime_registry_knows_tool {
            return ExecutorToolReadiness::UnknownTool;
        }

        for capability in meta.requires {
            if !self.capabilities.has(*capability) {
                return if self.capability_is_service_dependency(*capability) {
                    ExecutorToolReadiness::MissingService(*capability)
                } else {
                    ExecutorToolReadiness::MissingCapability(*capability)
                };
            }
            if !self.capability_has_runtime_binding(*capability) {
                return ExecutorToolReadiness::MissingRuntimeBinding;
            }
            if !self.capability_service_dependency_ready(*capability) {
                return ExecutorToolReadiness::MissingService(*capability);
            }
        }

        ExecutorToolReadiness::Ready
    }

    fn runtime_environment_tool_denial(
        &self,
        name: &str,
        args: &Value,
    ) -> Option<RuntimeEnvironmentDenial> {
        let registry = astra_runtime_env::ToolRegistry::builtins();
        registry.get(name)?;
        let admission_context = self.tool_admission_context();
        let providers = crate::server::tool_admission::active_provider_declarations_for_binding(
            &[],
            self.execution_binding.workspace(),
            self.execution_binding.executor(),
            self.execution_binding.runtime(),
            &registry,
            &admission_context,
        );
        let admission = crate::server::tool_binding_projection::resolve_tool_visibility_for_binding_with_context(
            name,
            &[],
            self.execution_binding.workspace(),
            self.execution_binding.executor(),
            self.execution_binding.runtime(),
            &registry,
            admission_context,
        );
        if let Some(denial) = admission_hidden_reason_to_denial(admission.hidden_reason) {
            return Some(denial);
        }
        let binding = crate::server::tool_binding_projection::runtime_environment_binding_for_parts_with_provider_declarations(
            name,
            self.execution_binding.workspace(),
            self.execution_binding.executor(),
            self.execution_binding.runtime().cloned(),
            &ToolPolicySnapshot::default(),
            &registry,
            &providers,
        );
        let call_denial = astra_runtime_env::CapabilityResolver
            .check_tool_call_for_surface(
                &registry,
                name,
                args,
                &binding.capabilities,
                &binding.tool_surface,
            )
            .err()
            .map(RuntimeEnvironmentDenial::from_unavailable_reason);
        if call_denial.is_some() {
            return call_denial;
        }

        None
    }

    fn tool_has_runtime_binding(&self, name: &str) -> bool {
        if astra_runtime_env::is_mcp_namespaced_tool_name(name) {
            return matches!(
                self.mcp_executor_tool_readiness(name),
                ExecutorToolReadiness::Ready | ExecutorToolReadiness::RuntimeBindingBusy(_)
            );
        }
        if self
            .runtime_environment_tool_denial(name, &Value::Null)
            .is_some()
        {
            return false;
        }
        let Some(meta) = astra_turn_core::tool::registry::meta::tool_meta(name) else {
            return astra_runtime_env::ToolRegistry::builtins()
                .get(name)
                .is_some();
        };
        meta.requires
            .iter()
            .all(|capability| self.capability_has_runtime_binding(*capability))
    }

    fn mcp_tool_has_runtime_binding(&self, name: &str) -> bool {
        matches!(
            self.mcp_executor_tool_readiness(name),
            ExecutorToolReadiness::Ready | ExecutorToolReadiness::RuntimeBindingBusy(_)
        )
    }

    fn request_scoped_mcp_admission_policy_denial(
        &self,
        name: &str,
    ) -> Option<RuntimeEnvironmentDenial> {
        let schemas =
            self.request_scoped_mcp_schemas_snapshot("request_scoped_mcp_policy_admission");
        if schemas.is_empty() {
            return None;
        }
        let registry = astra_runtime_env::ToolRegistry::builtins();
        let executor = ExecutorBinding::request_scoped_mcp();
        let mut context = self.tool_admission_context();
        context.request_scoped_mcp_provider_ready = true;
        let decision =
            crate::server::tool_admission::resolve_tool_admission_for_binding_with_context(
                name,
                &schemas,
                &WorkspaceBinding::none(),
                &executor,
                None,
                &registry,
                context,
            );
        match decision.hidden_reason {
            Some(
                ToolHiddenReason::DisabledOffer
                | ToolHiddenReason::ProviderToolNotAllowed
                | ToolHiddenReason::SchemaConflict,
            ) => admission_hidden_reason_to_denial(decision.hidden_reason),
            _ => None,
        }
    }

    fn mcp_executor_tool_readiness(&self, name: &str) -> ExecutorToolReadiness {
        if self
            .capability_source
            .as_ref()
            .is_some_and(|source| source.owns_materialized(name))
        {
            return ExecutorToolReadiness::Ready;
        }
        if self
            .agent_binding_mcp
            .as_ref()
            .is_some_and(|runtime| runtime.owns_public_tool_name(name))
        {
            return ExecutorToolReadiness::Ready;
        }
        let Some(manager) = &self.mcp_manager else {
            return ExecutorToolReadiness::MissingRuntimeBinding;
        };
        match manager.try_read() {
            Ok(manager) if manager.find_tool_by_mcp_name(name).is_some() => {
                ExecutorToolReadiness::Ready
            }
            Ok(_) => ExecutorToolReadiness::UnknownTool,
            Err(_) => ExecutorToolReadiness::RuntimeBindingBusy("mcp_registry"),
        }
    }

    fn capability_has_runtime_binding(&self, capability: Capability) -> bool {
        match capability {
            Capability::AgentSpawner => self.agent_tool_context_snapshot().is_some(),
            Capability::MemoryService
            | Capability::Database
            | Capability::SkillsCatalog
            | Capability::LSPServer
            | Capability::PlanLifecycle
            | Capability::LocalBackgroundTasks
            | Capability::ReflectService
            | Capability::WorkPlanning
            | Capability::WorkLifecycle => !capability.is_executor_gated(),
        }
    }

    fn capability_is_service_dependency(&self, capability: Capability) -> bool {
        matches!(
            capability,
            Capability::ReflectService | Capability::WorkPlanning | Capability::WorkLifecycle
        )
    }

    fn capability_service_dependency_ready(&self, capability: Capability) -> bool {
        match capability {
            Capability::ReflectService => self.reflect_service.is_configured(),
            // A Work binding is request state, not a service dependency.  It
            // used to toggle the model-visible schema set from `start_work`
            // to the planning tools mid-turn, which invalidated otherwise
            // stable provider prompt-cache prefixes.  The backing store is
            // the actual service dependency; individual handlers already
            // enforce their typed bound/unbound preconditions.
            Capability::WorkPlanning | Capability::WorkLifecycle => self.service_pool.is_some(),
            Capability::AgentSpawner
            | Capability::MemoryService
            | Capability::Database
            | Capability::SkillsCatalog
            | Capability::LSPServer
            | Capability::PlanLifecycle
            | Capability::LocalBackgroundTasks => true,
        }
    }

    fn tool_can_validate_without_runtime_binding(&self, name: &str, args: &Value) -> bool {
        let action = args.get("action").and_then(Value::as_str);
        astra_turn_core::tool::registry::meta::tool_allows_validation_without_runtime_binding(
            name, action,
        )
    }

    fn runtime_binding_error_result(&self, name: &str, args: &Value) -> astra_tools::ToolResult {
        let action = args.get("action").and_then(Value::as_str).unwrap_or("");
        if astra_turn_core::tool::registry::meta::tool_meta(name)
            .is_some_and(|meta| meta.requires.contains(&Capability::AgentSpawner))
        {
            return tool_result_from_output(
                crate::orchestration::render_agent_runtime_binding_error(name, action),
            );
        }

        let error =
            astra_turn_core::tool::runtime_binding::runtime_binding_denial_message(name, None);
        tool_result_from_output(
            json!({
                "status": "failed",
                "error": error,
                "error_kind": astra_core::ErrorKind::ToolBinding.as_str(),
                "retryable": false,
            })
            .to_string(),
        )
    }

    fn runtime_environment_denial_error_result(
        &self,
        name: &str,
        denial: &RuntimeEnvironmentDenial,
    ) -> astra_tools::ToolResult {
        let (reason_kind, user_action, provider_action, resumable) =
            runtime_environment_denial_ux(denial);
        let unavailable_reason = denial.unavailable_reason();
        tool_result_from_output(
            json!({
                "status": "failed",
                "error": format!(
                    "Tool `{name}` is not available for this run binding: {}. {user_action}",
                    unavailable_reason
                ),
                "error_kind": astra_core::ErrorKind::ToolBinding.as_str(),
                "tool_name": name,
                "runtime_env_reason": unavailable_reason,
                "reason_kind": reason_kind,
                "user_action": user_action,
                "provider_action": provider_action,
                "resumable": resumable,
                "retryable": false,
            })
            .to_string(),
        )
    }

    fn runtime_binding_busy_error_result(
        &self,
        name: &str,
        provider: &'static str,
    ) -> astra_tools::ToolResult {
        tool_result_from_output(
            json!({
                "status": "failed",
                "error": format!(
                    "Tool `{name}` is temporarily unavailable because runtime binding provider `{provider}` is refreshing or reconnecting. Retry the same tool call after the provider is ready."
                ),
                "error_kind": astra_core::ErrorKind::ToolBinding.as_str(),
                "runtime_binding_state": "busy",
                "runtime_binding_provider": provider,
                "retryable": true,
            })
            .to_string(),
        )
    }

    fn unknown_tool_error_result(&self, name: &str) -> astra_tools::ToolResult {
        let mut result = tool_result_from_output(
            json!({
                "status": "failed",
                "error": format!(
                    "Unknown tool `{name}`. Use only tools advertised in the current turn surface; do not retry this exact name unless it appears in the tool schema."
                ),
                "error_kind": astra_core::ErrorKind::ToolNotFound.as_str(),
                "retryable": false,
            })
            .to_string(),
        );
        let metadata = result.metadata.get_or_insert_with(Map::new);
        metadata.insert("disposition".to_string(), json!("rejected"));
        metadata.insert("execution_started".to_string(), json!(false));
        result
    }

    fn capability_unavailable_error_result(
        &self,
        name: &str,
        capability: Capability,
    ) -> astra_tools::ToolResult {
        let error = format!(
            "Tool `{name}` is not available in this turn because required runtime capability `{}` is not configured.",
            capability.as_str()
        );
        tool_result_from_output(
            json!({
                "status": "failed",
                "error": error,
                "error_kind": astra_core::ErrorKind::ToolUnavailable.as_str(),
                "retryable": false,
            })
            .to_string(),
        )
    }

    fn service_dependency_error_result(
        &self,
        name: &str,
        capability: Capability,
    ) -> astra_tools::ToolResult {
        let error = format!(
            "Tool `{name}` is not available in this turn because required service `{}` is not configured.",
            capability.as_str()
        );
        tool_result_from_output(
            json!({
                "status": "failed",
                "error": error,
                "error_kind": astra_core::ErrorKind::ToolUnavailable.as_str(),
                "retryable": false,
            })
            .to_string(),
        )
    }

    fn executor_readiness_preflight_result(
        &self,
        name: &str,
        args: &Value,
    ) -> Option<astra_tools::ToolResult> {
        match self.executor_tool_readiness_for_call(name, args) {
            ExecutorToolReadiness::Ready => None,
            ExecutorToolReadiness::UnknownTool => Some(self.unknown_tool_error_result(name)),
            ExecutorToolReadiness::MissingRuntimeBinding
                if self.tool_can_validate_without_runtime_binding(name, args) =>
            {
                None
            }
            ExecutorToolReadiness::MissingRuntimeBinding => {
                Some(self.runtime_binding_error_result(name, args))
            }
            ExecutorToolReadiness::RuntimeBindingBusy(provider) => {
                Some(self.runtime_binding_busy_error_result(name, provider))
            }
            ExecutorToolReadiness::RuntimeEnvironmentDenied(denial) => {
                Some(self.runtime_environment_denial_error_result(name, &denial))
            }
            ExecutorToolReadiness::MissingCapability(capability) => {
                Some(self.capability_unavailable_error_result(name, capability))
            }
            ExecutorToolReadiness::MissingService(capability) => {
                Some(self.service_dependency_error_result(name, capability))
            }
        }
    }

    /// Inject the plan repository so plan-mode tools and the write-tool guard
    /// can check `active_plan_id` and flip plan phase.
    pub fn set_plan_repository(&mut self, repo: Arc<dyn astra_plan::PlanRepository>) {
        self.plan_repo = Some(repo);
    }

    /// Resolve the existing plan guard only when a write needs admission.
    pub(crate) async fn plan_mode_for_write(&self) -> Option<bool> {
        // The inner lookup has its own timeout; also bound time waiting for
        // another transition that already owns this session's cache lock.
        tokio::time::timeout(
            Duration::from_secs(3),
            plan_mode_authoring_active(
                self.plan_repo.as_ref(),
                &self.user_id,
                &self.session_id,
                self.plan_mode_cache.as_ref(),
                self.plan_authoring_active_handle.as_ref(),
            ),
        )
        .await
        .ok()
        .flatten()
    }

    /// Inject the host's plan-resume hint handle so tool-driven plan-mode
    /// changes (enter_plan_mode / exit_plan_mode) can refresh the system
    /// prompt injection mid-run. `None` (the default) leaves the host's
    /// hint untouched — useful for test executors without a host.
    pub fn set_plan_resume_hint_handle(&mut self, handle: Arc<std::sync::RwLock<Option<String>>>) {
        self.plan_resume_hint_handle = Some(handle);
    }

    /// Inject the host's plan authoring gate handle so enter/exit_plan_mode
    /// can update the same boolean used by the headless permission gate.
    pub fn set_plan_authoring_active_handle(&mut self, handle: Arc<std::sync::RwLock<bool>>) {
        self.plan_authoring_active_handle = Some(handle);
    }

    /// Set the approval gate for interactive tool execution.
    pub fn set_approval_gate(&mut self, gate: Arc<dyn astra_tools::ToolApprovalGate>) {
        self.approval_gate = Some(gate);
    }

    pub(crate) fn uses_runner_workspace(&self) -> bool {
        use crate::server::tool_execution_binding::{
            ExecutorBindingKind, ToolTransportKind, WorkspaceBindingKind,
        };
        self.execution_binding.workspace().kind == WorkspaceBindingKind::EdgeWorkspace
            && self.execution_binding.executor().kind == ExecutorBindingKind::EdgeAgent
            && self.execution_binding.executor().transport == ToolTransportKind::EdgeWs
    }

    /// Lexical projection only; the Runner checks the actual directory.
    pub(crate) fn runner_working_directory(&self, args: &Value) -> Option<std::path::PathBuf> {
        use std::path::{Component, Path};
        if !self.uses_runner_workspace() {
            return None;
        }
        let root = Path::new(self.execution_binding.workspace().cwd.as_deref()?);
        let requested = match args.get("workdir") {
            None => ".",
            Some(value) => value.as_str().filter(|path| !path.trim().is_empty())?,
        };
        let requested = Path::new(requested);
        let no_parent = |path: &Path| !path.components().any(|part| part == Component::ParentDir);
        if !root.is_absolute() || !no_parent(root) || !no_parent(requested) {
            return None;
        }
        let cwd = astra_sandbox::normalize_path(&if requested.is_absolute() {
            requested.to_path_buf()
        } else {
            root.join(requested)
        });
        cwd.starts_with(root).then_some(cwd)
    }

    pub(crate) async fn request_protected_bash_write(
        &self,
        identity: astra_turn_types::ToolInvocationIdentity,
        args: &Value,
    ) -> Result<astra_turn_types::ApprovedBashWrite, String> {
        use crate::server::tool_execution_binding::{
            ExecutorBindingKind, ToolTransportKind, WorkspaceBindingKind,
        };
        use std::path::{Component, Path};

        let workspace = self.execution_binding.workspace();
        let executor = self.execution_binding.executor();
        let gate = self
            .approval_gate
            .as_ref()
            .ok_or("interactive approval is unavailable")?;
        if workspace.kind != WorkspaceBindingKind::EdgeWorkspace
            || workspace.authority != astra_runtime_env::WorkspaceAuthority::ReadWrite
            || executor.kind != ExecutorBindingKind::EdgeAgent
            || executor.transport != ToolTransportKind::EdgeWs
        {
            return Err(
                "protected-write approval requires a selected writable Runner workspace".into(),
            );
        }
        let root = Path::new(
            workspace
                .cwd
                .as_deref()
                .ok_or("Runner workspace has no root")?,
        );
        let no_parent = |path: &Path| !path.components().any(|part| part == Component::ParentDir);
        if !root.is_absolute() || !no_parent(root) {
            return Err("Runner workspace root is invalid".into());
        }
        let cwd = self
            .runner_working_directory(args)
            .ok_or("invalid Bash working directory")?;
        let (authority, physical_workspace_id, materialization_id) = if let Some(provider) =
            &self.provider_run_owner
        {
            let (connection_user_id, registration) = self
                .tool_execution_service
                .provider_runner_registration(&executor.executor_id, provider)
                .ok_or("the selected provider Runner is offline or ambiguous")?;
            if registration.workspace_dir.as_deref() != Some(root.to_string_lossy().as_ref())
                || !astra_server_types::edge_ws_protocol::supports_protected_bash_write(
                    registration.capabilities.as_ref(),
                )
            {
                return Err(
                    "the selected provider Runner cannot enforce protected-write approval".into(),
                );
            }
            if self
                .runtime_process_authorization
                .as_ref()
                .is_some_and(|authorization| {
                    authorization.executor_belongs_to_actor(&connection_user_id)
                })
                && !astra_server_types::edge_ws_protocol::supports_runtime_process_authorization(
                    registration.capabilities.as_ref(),
                )
            {
                return Err(
                    "the selected provider Runner cannot enforce process authorization".into(),
                );
            }
            let materialization = registration
                .materialization_id
                .filter(|id| !id.is_empty())
                .ok_or("Runner materialization is unavailable")?;
            let physical =
                astra_services::SessionExecutionBindingV1::edge_materialization_physical_identity(
                    &materialization,
                    &root.to_string_lossy(),
                );
            (
                astra_turn_types::ProtectedBashWriteAuthority::ProviderRegistration {
                    provider: provider.clone(),
                    connection_user_id,
                },
                physical,
                Some(materialization),
            )
        } else {
            let physical = self
                .execution_binding
                .physical_workspace_id()
                .filter(|id| !id.is_empty())
                .ok_or("Runner workspace identity is unavailable")?
                .to_owned();
            let generation = self
                .execution_binding
                .generation()
                .filter(|generation| *generation > 0)
                .ok_or("Runner workspace generation is unavailable")?;
            (
                astra_turn_types::ProtectedBashWriteAuthority::NativeSession {
                    execution_binding_generation: generation,
                },
                physical,
                None,
            )
        };
        let mut scope = astra_turn_types::ApprovedBashWrite {
            identity,
            arguments_hash: astra_turn_types::canonical_public_arguments_hash(args),
            executor_id: executor.executor_id.clone(),
            workspace_root: root.to_string_lossy().into_owned(),
            physical_workspace_id,
            authority,
            permission_revision: -1,
            working_directory: cwd.to_string_lossy().into_owned(),
            materialization_id,
        };
        match gate.request_protected_bash_write(args, &mut scope).await {
            astra_tools::ApprovalDecision::Approved => Ok(scope),
            astra_tools::ApprovalDecision::Denied { reason } => {
                Err(reason.unwrap_or_else(|| "protected write was denied".into()))
            }
            astra_tools::ApprovalDecision::Timeout => {
                Err("protected-write approval timed out".into())
            }
        }
    }

    /// Set the ask_user gate for interactive user prompts.
    pub fn set_ask_user_gate(&mut self, gate: Arc<dyn AskUserGate>) {
        self.ask_user_gate = Some(gate);
    }

    /// Set the durable gate used when a provider pauses a tool invocation for
    /// user input. The interaction payload remains opaque to Astra.
    pub fn set_provider_interaction_gate(&mut self, gate: Arc<dyn ProviderInteractionGate>) {
        self.provider_interaction_gate = Some(gate);
    }

    /// Set the progress callback for streaming tool output.
    pub fn set_progress_callback(&mut self, cb: Arc<dyn astra_tools::ToolProgressCallback>) {
        self.progress_callback = Some(cb);
    }

    /// Set the auxiliary event writer for ask_user lifecycle audit events.
    pub fn set_auxiliary_event_writer(&mut self, writer: Arc<dyn crate::TurnAuxiliaryEventWriter>) {
        self.auxiliary_event_writer = Some(writer);
    }

    pub fn with_cancel_token(
        mut self,
        token: Option<Arc<tokio_util::sync::CancellationToken>>,
    ) -> Self {
        self.default_executor = self.default_executor.with_cancel_token(token.clone());
        self.cancel_token = token;
        self
    }

    fn invocation_deadline(
        &self,
        control: Option<RuntimeControlInvocationKind>,
    ) -> Option<std::time::Instant> {
        self.admitted_execution_deadline.map(|deadline| {
            if control == Some(RuntimeControlInvocationKind::WorkSettlement) {
                deadline.monotonic_deadline()
            } else {
                deadline.monotonic_work_deadline()
            }
        })
    }

    pub fn with_admitted_execution_deadline(
        mut self,
        deadline: Option<astra_services::runs::ExecutionDeadlineAuthority>,
    ) -> Self {
        self.admitted_execution_deadline = deadline;
        self
    }

    pub(crate) fn context_history_artifact_store(&self) -> Option<&dyn SessionArtifactJsonStore> {
        self.session_artifact_store.as_deref()
    }

    pub fn with_session_artifact_store(
        mut self,
        store: astra_services::DatabaseSessionArtifactStore,
    ) -> Self {
        self.session_artifact_store = Some(Arc::new(store));
        self
    }

    #[cfg(test)]
    pub(crate) fn with_test_session_artifact_store(
        mut self,
        store: Arc<dyn SessionArtifactJsonStore>,
    ) -> Self {
        self.session_artifact_store = Some(store);
        self
    }

    pub fn set_service_pool(&mut self, pool: SharedPool) {
        self.service_pool = Some(pool);
    }

    pub(super) fn set_work_binding(&mut self, binding: WorkRuntimeBinding) {
        self.install_work_binding(binding)
            .expect("RuntimeToolExecutor Work binding identity must remain unchanged");
    }

    pub(super) fn install_work_binding(&self, binding: WorkRuntimeBinding) -> Result<(), String> {
        match self.work_binding.set(binding) {
            Ok(()) => Ok(()),
            Err(binding) => {
                let current = self.work_binding.get().expect("installed Work binding");
                if current.owner_id == binding.owner_id
                    && current.session_id == binding.session_id
                    && current.work_id == binding.work_id
                    && current.branch_id == binding.branch_id
                {
                    Ok(())
                } else {
                    Err("canonical Work binding conflicts with the installed identity".to_string())
                }
            }
        }
    }

    /// Resolve only on explicit Work control. Ordinary chat has no Work lookup.
    /// This identity is a selection hint; repository revisions and attempts still
    /// authorize each operation, including after another Server changes the graph.
    pub(super) async fn resolve_work_binding(
        &self,
    ) -> Result<Option<&WorkRuntimeBinding>, astra_tools::ToolResult> {
        use astra_services::work::{
            InternalSessionId, WorkOwnerId, WorkRepository, WorkRepositoryError,
        };
        if let Some(binding) = self.work_binding.get() {
            return Ok(Some(binding));
        }
        let Some(pool) = self.service_pool.clone() else {
            return Ok(None);
        };
        let resolve = async {
            let owner = WorkOwnerId::parse(self.user_id.clone()).map_err(|e| e.to_string())?;
            let session =
                InternalSessionId::parse(self.session_id.clone()).map_err(|e| e.to_string())?;
            let repository = astra_services::work::DatabaseWorkRepository::new(pool.clone());
            let binding = match repository.load_session_plan_binding(&owner, &session).await {
                Ok(binding) => binding,
                Err(WorkRepositoryError::NotFound) => return Ok(None),
                Err(error) => return Err(error.to_string()),
            };
            self.install_work_binding(WorkRuntimeBinding::new(
                pool,
                owner,
                session,
                binding.work_id,
                binding.branch_id,
            ))?;
            Ok(self.work_binding.get())
        };
        resolve.await.map_err(|error: String| {
            astra_tools::ToolResult::error(format!(
                "canonical Work binding could not be resolved: {error}"
            ))
        })
    }

    /// Attach the shared dynamic-agent tool context.
    pub fn set_agent_tool_context(&mut self, ctx: AgentToolContext) {
        *astra_core::sync_poison::recover_rwlock_write(&self.agent_tool_context) = Some(ctx);
    }

    pub fn set_reply_obligations(
        &self,
        obligations: std::sync::Arc<crate::messaging::question_correlations::QuestionCorrelations>,
    ) {
        if let Some(context) =
            astra_core::sync_poison::recover_rwlock_write(&self.agent_tool_context).as_mut()
        {
            context.question_correlations = obligations;
        }
    }

    fn agent_tool_context_snapshot(&self) -> Option<AgentToolContext> {
        astra_core::sync_poison::recover_rwlock_read(&self.agent_tool_context).clone()
    }

    pub(crate) fn stage_agent_delivery(
        &self,
        completion: &astra_turn_types::ToolInvocationCompletionRef,
        original: Option<crate::orchestration::agent_tool::AgentDelivery>,
    ) -> Option<crate::orchestration::agent_tool::AgentDelivery> {
        let context = astra_core::sync_poison::recover_rwlock_read(&self.agent_tool_context);
        let context = context.as_ref()?;
        if context.run_id != completion.identity.run_id
            || context.fanout_admission.parent_run_id() != context.run_id
        {
            return None;
        }
        crate::orchestration::agent_tool::AgentDelivery::stage(
            &context.spawner,
            completion,
            original,
        )
    }

    pub(crate) fn has_retained_agent_result(&self, args: &Value) -> bool {
        if args["action"] != "get_result" {
            return false;
        }
        let Some(agent_id) = args["agent_id"].as_str() else {
            return false;
        };
        astra_core::sync_poison::recover_rwlock_read(&self.agent_tool_context)
            .as_ref()
            .is_some_and(|context| {
                context.fanout_admission.parent_run_id() == context.run_id
                    && context
                        .fanout_admission
                        .has_retained_direct_child_result(agent_id)
            })
    }

    pub(super) fn set_agent_model_execution(
        &self,
        execution: &astra_services::AdmittedModelExecution,
        thinking: &astra_turn_core::thinking_config::ThinkingConfig,
    ) {
        if let Some(context) =
            astra_core::sync_poison::recover_rwlock_write(&self.agent_tool_context).as_mut()
        {
            context.current_model = Some(execution.model_name.clone());
            let selection = astra_turn_types::ModelSelection {
                offering_id: execution.offering_id.clone(),
            };
            context.current_model_selection = Some(selection.clone());
            if let Some(parent) = context.parent_model_reasoning.as_mut() {
                parent.selection = selection;
                parent.resolved_model_name = Some(execution.model_name.clone());
                parent.thinking = thinking.clone();
            }
        }
    }

    pub fn direct_child_completion_owner(
        &self,
    ) -> Option<Arc<crate::orchestration::FanoutParentAdmission>> {
        Some(Arc::clone(
            &self.agent_tool_context_snapshot()?.fanout_admission,
        ))
    }

    pub async fn wait_for_direct_child_update(
        &self,
        owner: &crate::orchestration::FanoutParentAdmission,
    ) {
        if let Some(context) = self.agent_tool_context_snapshot() {
            context.spawner.wait_for_direct_child_update(owner).await;
        } else {
            owner.wait_for_direct_child_update().await;
        }
    }

    /// Publish the root semantic effect boundary to the already-wired dynamic
    /// agent context before a spawn/fanout call can execute.
    pub fn set_workspace_mutation_intent(
        &self,
        intent: astra_config::user_profile::WorkspaceMutationIntent,
    ) {
        if let Some(context) = self.agent_tool_context_snapshot() {
            context.workspace_mutation.set(intent);
        }
    }

    /// Cancel dynamic children through the same producer that owns their
    /// lifecycle. `None` means this executor has no dynamic-agent binding and
    /// lets the caller fall back to its host-specific hook.
    pub async fn cancel_child_agents(
        &self,
        agent_ids: &[String],
        reason: &str,
        origin: crate::orchestration::CancellationOrigin,
    ) -> Option<Vec<String>> {
        let ctx = self.agent_tool_context_snapshot()?;
        let mut agent_ids = agent_ids.to_vec();
        for child in ctx.fanout_admission.pending_direct_children() {
            if !child.status.is_terminal() && !agent_ids.contains(&child.agent_id) {
                agent_ids.push(child.agent_id);
            }
        }
        // Fanout children are represented by one parent tool record rather
        // than one `agent.spawn` record per slot. Cancel from the producer's
        // run tree as well: this catches fanout and nested descendants and
        // seals the parent against a concurrent late spawn.
        if origin == crate::orchestration::CancellationOrigin::User {
            ctx.spawner
                .cancel_descendants_of_parent_run_for_user(&ctx.run_id)
                .await;
        }
        let mut cancelled = Vec::new();
        for agent_id in &agent_ids {
            let transfer = match origin {
                crate::orchestration::CancellationOrigin::User => {
                    crate::orchestration::CancellationTransferOutcome::NotFound
                }
                crate::orchestration::CancellationOrigin::Runtime => {
                    ctx.spawner.cancel_agent_for_runtime(agent_id, reason).await
                }
                crate::orchestration::CancellationOrigin::Unverified => {
                    ctx.spawner
                        .cancel_agent_for_unverified_runtime(agent_id, reason)
                        .await
                }
            };
            if transfer.owns_local_stop()
                || ctx
                    .spawner
                    .get_agent_state_any(agent_id)
                    .await
                    .is_some_and(|state| match (origin, state.status) {
                        (
                            crate::orchestration::CancellationOrigin::User,
                            astra_turn_core::orchestration_types::AgentStatus::Cancelled {
                                by_user: true,
                                ..
                            },
                        )
                        | (
                            crate::orchestration::CancellationOrigin::Runtime,
                            astra_turn_core::orchestration_types::AgentStatus::Cancelled {
                                by_user: false,
                                ..
                            },
                        ) => true,
                        (
                            crate::orchestration::CancellationOrigin::Unverified,
                            astra_turn_core::orchestration_types::AgentStatus::Interrupted {
                                finish_reason,
                                ..
                            },
                        ) => finish_reason == crate::orchestration::CANCELLATION_ORIGIN_UNVERIFIED,
                        _ => false,
                    })
            {
                cancelled.push(agent_id.clone());
            }
        }
        Some(cancelled)
    }

    /// Attach the live web-agent work-surface event channel.
    pub fn set_work_surface_event_tx(&mut self, tx: tokio::sync::mpsc::Sender<Value>) {
        self.work_surface_events.set_tx(tx);
    }

    /// Install or clear the loop host's per-turn observer at the canonical
    /// runtime tool route boundary.  The setter accepts `&self` because
    /// agentic loop state retains this executor behind an `Arc`.
    pub(crate) fn set_tool_route_observer(&self, observer: Option<Arc<dyn ToolRouteObserver>>) {
        if let Ok(mut slot) = self.tool_route_observer.write() {
            *slot = observer;
        }
    }

    /// Publish a canonical Work lifecycle projection on the same event lane
    /// used by every runtime-tool topology. The projection is assembled only
    /// after tool-result convergence; this method deliberately owns delivery
    /// rather than tying Work-board state to the executor that happened to
    /// perform the tool call.
    pub async fn emit_committed_work_task_board_update(&self, event: Map<String, Value>) {
        self.work_surface_events
            .emit(
                event,
                &Map::new(),
                "canonical work task-board event channel unavailable",
            )
            .await;
    }

    pub fn set_execution_bindings(
        &mut self,
        workspace: WorkspaceBinding,
        executor: ExecutorBinding,
    ) {
        self.execution_binding.set_bindings(workspace, executor);
        self.emit_binding_snapshot();
    }

    pub fn set_execution_binding_snapshot(
        &mut self,
        snapshot: crate::server::tool_transport::ExecutionBindingSnapshot,
    ) {
        self.execution_binding.set_snapshot(snapshot);
        self.emit_binding_snapshot();
    }

    pub fn set_workspace_record(&mut self, workspace_record: Option<WorkspaceRecord>) {
        self.execution_binding
            .set_workspace_record(workspace_record);
    }

    pub fn set_edge_workspace_binding(
        &mut self,
        executor_id: impl Into<String>,
        display_name: impl Into<String>,
        cwd: impl Into<String>,
        authority: WorkspaceAuthority,
    ) {
        self.execution_binding.set_edge_workspace_binding(
            executor_id,
            display_name,
            cwd,
            authority,
        );
        self.emit_binding_snapshot();
    }

    pub(super) fn binding_event_fields(&self) -> Map<String, Value> {
        self.binding_event_fields_for(
            self.execution_binding.workspace(),
            self.execution_binding.executor(),
        )
    }

    fn binding_event_fields_for(
        &self,
        workspace: &WorkspaceBinding,
        executor: &ExecutorBinding,
    ) -> Map<String, Value> {
        let mut fields = binding_event_fields(workspace, executor);
        fields.insert(
            "capacity_provider_coverage".to_string(),
            serde_json::to_value(self.capacity_provider_coverage()).unwrap_or(Value::Null),
        );
        fields
    }

    pub fn binding_metadata(&self) -> Value {
        Value::Object(self.binding_event_fields())
    }

    pub fn capacity_provider_coverage(
        &self,
    ) -> Vec<astra_turn_core::introspect::CapacityProviderCoverageEntry> {
        let mut coverage = crate::server::tool_transport_metadata::capacity_provider_coverage(
            self.execution_binding.workspace(),
            self.execution_binding.executor(),
        );
        coverage.push(self.request_scoped_mcp_provider_coverage());
        coverage
    }

    fn request_scoped_mcp_provider_coverage(
        &self,
    ) -> astra_turn_core::introspect::CapacityProviderCoverageEntry {
        let schemas = self.request_scoped_mcp_schemas_snapshot("request_scoped_mcp_coverage");
        let mut ready_names = schemas
            .iter()
            .filter_map(tool_schema_name)
            .filter(|name| self.mcp_tool_has_runtime_binding(name))
            .map(str::to_string)
            .collect::<Vec<_>>();
        ready_names.sort();
        ready_names.dedup();
        astra_runtime_env::request_scoped_mcp_coverage(
            "request-scoped-mcp",
            !schemas.is_empty(),
            ready_names,
        )
    }

    fn try_emit_work_surface_event(&self, event: Map<String, Value>, unavailable_label: &str) {
        self.work_surface_events
            .try_emit(event, &self.binding_event_fields(), unavailable_label);
    }

    pub fn emit_binding_snapshot(&self) {
        let [workspace_event, executor_event] = binding_snapshot_events(&self.session_id);
        self.try_emit_work_surface_event(
            workspace_event,
            "work-surface workspace binding event channel unavailable",
        );
        self.try_emit_work_surface_event(
            executor_event,
            "work-surface executor binding event channel unavailable",
        );
    }

    pub(crate) fn tool_execution_request(&self, name: &str, args: &Value) -> ToolExecutionRequest {
        let mut request = self.execution_binding.tool_execution_request(
            &self.user_id,
            &self.session_id,
            name,
            args,
        );
        request.policy.admission_deadline = self.invocation_deadline(None);
        request.policy.execution_deadline_unix_ms = self
            .admitted_execution_deadline
            .map(|deadline| deadline.work_deadline_unix_ms);
        if let Some(offer) = self.selected_offer_for_request(&request, None) {
            request = Self::request_with_selected_offer_route(request, offer.route);
            request = request.with_selected_offer(offer);
        }
        request.runtime_process_authorization =
            astra_server_types::edge_ws_protocol::runtime_process_authorization_applies_to_tool(
                name,
            )
            .then(|| self.runtime_process_authorization.clone())
            .flatten();
        request.runtime_process_authorization_required =
            request.runtime_process_authorization.is_some();
        request.runtime_edge_dispatch_authorization =
            self.runtime_edge_dispatch_authorization_for_request(&request);
        request.runtime_edge_dispatch_authorization_required =
            request.runtime_edge_dispatch_authorization.is_some();
        request
    }

    pub(crate) fn invocation_requires_receive_inbox(
        &self,
        invocation: &astra_turn_core::tool::deferred_activation::CanonicalToolInvocation,
    ) -> bool {
        let call = invocation.logical_target_call();
        let Some(name) = astra_turn_core::tool_call_shape::tool_call_name(call) else {
            return false;
        };
        let Ok(args) = astra_turn_core::tool_call_shape::parse_tool_call_arguments(call) else {
            return false;
        };
        let request = self.tool_execution_request(name, &args);
        self.tool_execution_service
            .builtin_agent_invocation_semantics(&request)
            .ok()
            .flatten()
            .is_some_and(|semantics| semantics.receive_inbox)
    }

    pub(crate) fn tool_execution_request_for_invocation(
        &self,
        identity: &astra_turn_types::ToolInvocationIdentity,
        name: &str,
        args: &Value,
        resolved_provider_policy: Option<
            &astra_turn_core::provider_resolution::ResolvedInvocationPolicy,
        >,
    ) -> ToolExecutionRequest {
        let mut request = self
            .execution_binding
            .tool_execution_request_for_invocation(identity, name, args);
        request.policy.admission_deadline = self.invocation_deadline(None);
        request.policy.execution_deadline_unix_ms = self
            .admitted_execution_deadline
            .map(|deadline| deadline.work_deadline_unix_ms);
        if let Some(offer) = self.selected_offer_for_request(&request, resolved_provider_policy) {
            request = Self::request_with_selected_offer_route(request, offer.route);
            request = request.with_selected_offer(offer);
        }
        request.runtime_process_authorization =
            astra_server_types::edge_ws_protocol::runtime_process_authorization_applies_to_tool(
                name,
            )
            .then(|| self.runtime_process_authorization.clone())
            .flatten();
        request.runtime_process_authorization_required =
            request.runtime_process_authorization.is_some();
        request.runtime_edge_dispatch_authorization =
            self.runtime_edge_dispatch_authorization_for_request(&request);
        request.runtime_edge_dispatch_authorization_required =
            request.runtime_edge_dispatch_authorization.is_some();
        request
    }

    fn runtime_edge_dispatch_authorization_for_request(
        &self,
        request: &ToolExecutionRequest,
    ) -> Option<Arc<astra_services::runs::RuntimeEdgeDispatchAuthorizationContext>> {
        matches!(
            self.tool_execution_service.routing_decision(request),
            crate::server::tool_route_selection::ToolExecutionRouteKind::EdgeBound
        )
        .then(|| self.runtime_edge_dispatch_authorization.clone())
        .flatten()
    }

    fn selected_offer_for_request(
        &self,
        request: &ToolExecutionRequest,
        resolved_provider_policy: Option<
            &astra_turn_core::provider_resolution::ResolvedInvocationPolicy,
        >,
    ) -> Option<SelectedToolOfferSnapshot> {
        // Primary path: use the pre-computed offer from surface assembly.
        // This avoids TOCTOU between admission time and execution time.
        if let Some(offer) = self.current_selected_tool_offer(&request.tool_name) {
            return Some(Self::bind_request_scoped_offer_to_provider_policy(
                &request.tool_name,
                offer,
                resolved_provider_policy,
            ));
        }
        // Fallback for request-scoped MCP tools: these are dynamically discovered
        // and may not have been available during surface assembly.
        if astra_runtime_env::is_mcp_namespaced_tool_name(&request.tool_name) {
            let schemas =
                self.request_scoped_mcp_schemas_snapshot("selected_offer_request_scoped_mcp");
            if schemas
                .iter()
                .any(|schema| tool_schema_name(schema) == Some(request.tool_name.as_str()))
            {
                let mut context = self.tool_admission_context();
                context.request_scoped_mcp_provider_ready = true;
                let decision = crate::server::tool_binding_projection::resolve_tool_visibility_for_binding_with_context(
                        &request.tool_name,
                        &schemas,
                        &request.workspace,
                        &request.executor,
                        request.runtime.as_ref(),
                        &astra_runtime_env::ToolRegistry::builtins(),
                        context,
                    );
                return decision
                    .selected_offer
                    .map(|offer| {
                        SelectedToolOfferSnapshot::new_with_route_digest_and_native(
                            offer.tool_name,
                            offer.provider_id,
                            offer.route,
                            Some(offer.schema_digest),
                            offer.native_tool_id,
                        )
                    })
                    .map(|offer| {
                        Self::bind_request_scoped_offer_to_provider_policy(
                            &request.tool_name,
                            offer,
                            resolved_provider_policy,
                        )
                    });
            }
        }
        None
    }

    fn bind_request_scoped_offer_to_provider_policy(
        tool_name: &str,
        offer: SelectedToolOfferSnapshot,
        resolved_provider_policy: Option<
            &astra_turn_core::provider_resolution::ResolvedInvocationPolicy,
        >,
    ) -> SelectedToolOfferSnapshot {
        if !matches!(
            offer.route,
            crate::server::tool_route_selection::ToolExecutionRouteKind::RequestScopedMcp
        ) {
            return offer;
        }
        let Some(policy) = resolved_provider_policy else {
            return offer;
        };
        let descriptor = &policy.descriptor;
        SelectedToolOfferSnapshot::new_with_route_digest_and_native(
            tool_name,
            descriptor.identity.provider_binding.as_str(),
            offer.route,
            Some(descriptor.descriptor_version.to_string()),
            descriptor.identity.native_tool_id.as_str(),
        )
    }

    fn request_with_selected_offer_route(
        mut request: ToolExecutionRequest,
        route: crate::server::tool_route_selection::ToolExecutionRouteKind,
    ) -> ToolExecutionRequest {
        if matches!(
            route,
            crate::server::tool_route_selection::ToolExecutionRouteKind::RequestScopedMcp
        ) {
            request.workspace = WorkspaceBinding::none();
            request.workspace_record = None;
            request.executor = ExecutorBinding::request_scoped_mcp();
            request.runtime = None;
        }
        request
    }

    async fn publish_current_workspace_owned(
        store: Option<Arc<dyn SessionArtifactJsonStore>>,
        user_id: String,
        session_id: String,
        source: String,
    ) -> Result<(), String> {
        let Some(store) = store else { return Ok(()) };
        let workspace = astra_services::session_workspace::read_workspace(&session_id)
            .map_err(|error| format!("{source}: {error}"))?;
        astra_services::session_workspace::persist_remote_workspace(
            &workspace,
            &user_id,
            store.as_ref(),
        )
        .await
        .map(|_| ())
        .map_err(|error| format!("{source}: {error}"))
    }

    pub(crate) fn owned_current_workspace_publisher(
        &self,
        source: &'static str,
    ) -> impl FnOnce() -> Pin<Box<dyn Future<Output = Result<(), String>> + Send>> + Send + 'static
    {
        let store = self.session_artifact_store.clone();
        let user_id = self.user_id.clone();
        let session_id = self.session_id.clone();
        move || {
            Box::pin(Self::publish_current_workspace_owned(
                store,
                user_id,
                session_id,
                source.to_string(),
            ))
        }
    }

    pub fn set_observability_session(
        &mut self,
        session: Arc<std::sync::RwLock<crate::observability::ObservabilitySession>>,
    ) {
        self.observability_session = Some(session);
    }

    /// Execute a tool call and return the result string.
    ///
    /// Routing order:
    /// 1. Route from the explicit workspace/executor binding.
    /// 2. Server-sandbox runs execute server-local tools.
    /// 3. Edge-bound runs execute on edge only; no alternate execution
    ///    provider is silently attempted.
    pub async fn execute(&self, name: &str, args: &Value) -> String {
        self.execute_with_metadata(name, args).await.output
    }

    /// Execute a tool call and preserve structured metadata for route-bound execution paths.
    pub async fn execute_with_metadata(&self, name: &str, args: &Value) -> astra_tools::ToolResult {
        let request = self.tool_execution_request(name, args);
        self.execute_request_with_metadata(request).await
    }

    /// Execute one validated logical invocation without projecting durable
    /// identity into provider-authored arguments.
    pub async fn execute_invocation_with_metadata(
        &self,
        run_id: &str,
        turn_chain_id: &str,
        invocation_id: &str,
        name: &str,
        args: &Value,
        resolved_provider_policy: Option<
            &astra_turn_core::provider_resolution::ResolvedInvocationPolicy,
        >,
        permission_grant: Option<
            &crate::server::tool_execution_binding::ToolPermissionGrantSnapshot,
        >,
    ) -> astra_tools::ToolResult {
        let identity = match astra_turn_types::ToolInvocationIdentity::new(
            &self.user_id,
            &self.session_id,
            run_id,
            turn_chain_id,
            invocation_id,
        ) {
            Ok(identity) => identity,
            Err(error) => {
                return astra_tools::ToolResult::error(
                    serde_json::json!({
                        "status": "failed",
                        "error": error.to_string(),
                        "error_kind": astra_core::ErrorKind::ToolBinding.as_str(),
                        "retryable": false,
                    })
                    .to_string(),
                );
            }
        };
        let mut request = self.tool_execution_request_for_invocation(
            &identity,
            name,
            args,
            resolved_provider_policy,
        );
        request.policy.resolved_provider_policy = resolved_provider_policy.cloned();
        request.policy.permission_grant = permission_grant.cloned();
        self.execute_request_with_metadata(request).await
    }

    pub(crate) async fn execute_invocation_before_governance(
        &self,
        run_id: &str,
        turn_chain_id: &str,
        invocation_id: &str,
        name: &str,
        args: &Value,
        resolved_provider_policy: Option<
            &astra_turn_core::provider_resolution::ResolvedInvocationPolicy,
        >,
        permission_grant: Option<
            &crate::server::tool_execution_binding::ToolPermissionGrantSnapshot,
        >,
        durable_dispatch_admission: Option<
            crate::server::tool_invocation_runtime::DurableDispatchAdmission,
        >,
        delegation_model_admission: Option<
            &crate::turn::agentic_loop::host::PreparedDelegationModelAdmission,
        >,
        runtime_control_kind: Option<
            astra_turn_core::tool::deferred_activation::RuntimeControlInvocationKind,
        >,
        force_read_only_workspace: bool,
        provider_stage_dispatch: Option<
            tokio::sync::watch::Sender<
                Option<astra_server_types::edge_connection_pool::ProviderStageDispatchBinding>,
            >,
        >,
        batch: Option<&mut ConcurrentToolDispatch>,
    ) -> GovernableRuntimeToolResult {
        if runtime_control_kind.is_some_and(|kind| kind.tool_name() != name) {
            return GovernableRuntimeToolResult::completed(
                tool_invocation_decision_rejected_result(
                    "runtime control provenance does not match the canonical tool name".into(),
                ),
            );
        }
        let identity = match astra_turn_types::ToolInvocationIdentity::new(
            &self.user_id,
            &self.session_id,
            run_id,
            turn_chain_id,
            invocation_id,
        ) {
            Ok(identity) => identity,
            Err(error) => {
                return GovernableRuntimeToolResult::completed(astra_tools::ToolResult::error(
                    serde_json::json!({
                        "status": "failed",
                        "error": error.to_string(),
                        "error_kind": astra_core::ErrorKind::ToolBinding.as_str(),
                        "retryable": false,
                    })
                    .to_string(),
                ));
            }
        };
        let mut request = self.tool_execution_request_for_invocation(
            &identity,
            name,
            args,
            resolved_provider_policy,
        );
        request.provider_stage_dispatch = provider_stage_dispatch;
        request.policy.resolved_provider_policy = resolved_provider_policy.cloned();
        request.policy.permission_grant = permission_grant.cloned();
        request.policy.delegation_model_admission =
            delegation_model_admission.map(|prepared| prepared.admission.clone());
        if force_read_only_workspace && request.workspace.authority == WorkspaceAuthority::ReadWrite
        {
            // Plan mode is a capability ceiling, not a prompt hint. Apply the
            // downgrade to the canonical request before transport derives its
            // Edge execution ceiling; no later policy may widen it.
            request.workspace.authority = WorkspaceAuthority::ReadOnly;
        }
        request.policy.admission_deadline = self.invocation_deadline(runtime_control_kind);
        // This path owns the full durable admission/route state machine. Keep
        // that large future out of the caller future's inline state: server
        // SSE runs on a bounded Tokio worker stack, and embedding all route
        // branches there can overflow before the first await is polled.
        Box::pin(self.execute_request_before_governance(
            request,
            self.cancel_token.clone(),
            durable_dispatch_admission,
            delegation_model_admission.and_then(|prepared| prepared.preparation.clone()),
            batch,
        ))
        .await
    }

    pub(crate) fn frozen_delegation_admission_from_record(
        &self,
        record: &astra_turn_types::ToolInvocationRecord,
        run_id: &str,
        turn_chain_id: &str,
        invocation_id: &str,
        arguments_digest: &str,
    ) -> Result<astra_turn_types::DelegationModelAdmission, DelegationPreparationError> {
        use DelegationPreparationError::FrozenConflict;
        if record.fingerprint.canonical_arguments_hash != arguments_digest {
            return Err(FrozenConflict);
        }
        let frozen =
            crate::server::tool_invocation_decision::ToolInvocationDecisionSnapshot::from_durable(
                &record.decision,
            )
            .map_err(|_| FrozenConflict)?;
        let admission = frozen.delegation_model_admission.ok_or(FrozenConflict)?;
        if admission.invocation_id == invocation_id
            && admission.arguments_digest == arguments_digest
            && admission.source.user_id == self.user_id
            && admission.source.session_id == self.session_id
            && admission.source.run_id == run_id
            && admission.source.turn_chain_id == turn_chain_id
        {
            Ok(admission)
        } else {
            Err(FrozenConflict)
        }
    }

    /// A failed semantic check must not replace an already frozen invocation.
    /// This cold recovery path runs only after a hot-only probe missed and the
    /// new-call judgment failed; normal admission performs no extra lookup.
    pub(crate) async fn recover_delegation_after_failed_judgment(
        &self,
        run_id: &str,
        turn_chain_id: &str,
        invocation_id: &str,
        name: &str,
        args: &Value,
        arguments_digest: &str,
    ) -> Result<
        Option<(
            astra_turn_types::DelegationModelAdmission,
            astra_turn_types::ToolInvocationRecord,
        )>,
        DelegationPreparationError,
    > {
        use DelegationPreparationError::{FrozenConflict, LedgerUnavailable};
        let identity = astra_turn_types::ToolInvocationIdentity::new(
            &self.user_id,
            &self.session_id,
            run_id,
            turn_chain_id,
            invocation_id,
        )
        .map_err(|_| FrozenConflict)?;
        let record = self
            .invocation_ledger
            .as_ref()
            .ok_or(LedgerUnavailable)?
            .get(&identity)
            .await
            .map_err(|_| LedgerUnavailable)?;
        let Some(record) = record else {
            return Ok(None);
        };
        let fingerprint = self.delegation_fingerprint(name, args, &record.decision.decision_id)?;
        if !record.fingerprint.same_tool_and_arguments(&fingerprint) {
            return Err(FrozenConflict);
        }
        let admission = self.frozen_delegation_admission_from_record(
            &record,
            run_id,
            turn_chain_id,
            invocation_id,
            arguments_digest,
        )?;
        Ok(Some((admission, record)))
    }

    /// Perform the ledger's ordinary first lookup before an optional
    /// semantic model/scope judgment. A miss is not a reservation; the later
    /// transactional insert and reread still choose the frozen winner.
    pub(crate) async fn probe_delegation_preparation(
        &self,
        run_id: &str,
        turn_chain_id: &str,
        invocation_id: &str,
        name: &str,
        args: &Value,
    ) -> Result<
        crate::server::tool_invocation_runtime::InvocationPreparationProbe,
        DelegationPreparationError,
    > {
        use DelegationPreparationError::{FrozenConflict, LedgerUnavailable};
        let identity = astra_turn_types::ToolInvocationIdentity::new(
            &self.user_id,
            &self.session_id,
            run_id,
            turn_chain_id,
            invocation_id,
        )
        .map_err(|_| FrozenConflict)?;
        let fingerprint = self.delegation_fingerprint(name, args, "preparation-only")?;
        self.invocation_ledger.as_ref().ok_or(LedgerUnavailable)?
            .probe_for_prepare(&identity, &fingerprint).await
            .map_err(|error| match error {
                crate::server::tool_invocation_runtime::RuntimeInvocationLedgerError::InvalidRecord(_) => FrozenConflict,
                crate::server::tool_invocation_runtime::RuntimeInvocationLedgerError::Database(ref store)
                    if matches!(store.as_ref(), astra_services::tool_invocation_ledger::ToolInvocationLedgerStoreError::IdentityConflict { .. }) => FrozenConflict,
                _ => LedgerUnavailable,
            })
    }

    fn delegation_fingerprint(
        &self,
        name: &str,
        args: &Value,
        decision_id: &str,
    ) -> Result<astra_turn_types::ToolInvocationFingerprint, DelegationPreparationError> {
        let contract = self
            .tool_execution_service
            .tool_registry()
            .tool_contract_version(name)
            .ok_or(DelegationPreparationError::FrozenConflict)?;
        let tool = astra_turn_types::DurableToolReference::built_in(name, contract)
            .map_err(|_| DelegationPreparationError::FrozenConflict)?;
        astra_turn_types::ToolInvocationFingerprint::new(tool, args, decision_id)
            .map_err(|_| DelegationPreparationError::FrozenConflict)
    }

    async fn execute_request_with_metadata(
        &self,
        request: ToolExecutionRequest,
    ) -> astra_tools::ToolResult {
        self.execute_request_with_metadata_and_cancel(request, None)
            .await
    }

    async fn execute_request_with_metadata_and_cancel(
        &self,
        request: ToolExecutionRequest,
        cancel_token: Option<&CancellationToken>,
    ) -> astra_tools::ToolResult {
        let effective_cancel_token = cancel_token
            .map(|token| Arc::new(token.clone()))
            .or_else(|| self.cancel_token.clone());
        let deferred = Box::pin(self.execute_request_before_governance(
            request,
            effective_cancel_token,
            None,
            None,
            None,
        ))
        .await;
        let governed = govern_runtime_tool_result(deferred.result, false);
        self.finish_governed_tool_result(governed, deferred.pending)
            .await
            .result
    }

    pub(crate) fn work_attribution_for_scope(
        &self,
        user_id: &str,
        session_id: &str,
        run_id: &str,
    ) -> astra_services::runs::WorkInvocationAttribution {
        use astra_services::runs::WorkInvocationAttribution;

        if run_id.trim().is_empty() {
            return WorkInvocationAttribution::Unknown;
        }
        match self.primary_work_handoff(user_id, session_id, run_id) {
            PrimaryWorkHandoff::NoBinding | PrimaryWorkHandoff::BindingOnly { .. } => {
                WorkInvocationAttribution::Unbound
            }
            PrimaryWorkHandoff::Active { binding } => WorkInvocationAttribution::Attempt {
                producer_run_id: run_id.to_owned(),
                binding,
            },
            PrimaryWorkHandoff::Unavailable { .. } => WorkInvocationAttribution::Unknown,
        }
    }

    fn work_invocation_attribution(
        &self,
        request: &ToolExecutionRequest,
        route: ToolExecutionRouteKind,
    ) -> astra_services::runs::WorkInvocationAttribution {
        use astra_runtime_env::{RequiredExecutor, WorkExecutionRole};
        use astra_services::runs::WorkInvocationAttribution;

        if self.user_id != request.user_id
            || self.session_id != request.session_id
            || route == ToolExecutionRouteKind::Unsupported
        {
            return WorkInvocationAttribution::Unknown;
        }
        if route == ToolExecutionRouteKind::ServerControlPlane
            && request.policy.delegation_model_admission.is_none()
        {
            let Some(spec) = self
                .tool_execution_service
                .tool_registry()
                .get(&request.tool_name)
                .filter(|spec| spec.required.executor == RequiredExecutor::ControlPlane)
            else {
                return WorkInvocationAttribution::Unknown;
            };
            let work_control = spec.required.work_execution_role != WorkExecutionRole::Any;
            let read_only_control = astra_turn_core::tool::categories::classify(
                &request.tool_name,
                Some(&request.args),
            )
            .category
            .is_read_only()
                && request
                    .policy
                    .resolved_provider_policy
                    .as_ref()
                    .is_none_or(|policy| policy.is_read_only());
            if work_control || read_only_control {
                return WorkInvocationAttribution::Control;
            }
        }
        self.work_attribution_for_scope(&request.user_id, &request.session_id, &request.run_id)
    }

    async fn execute_request_before_governance(
        &self,
        mut request: ToolExecutionRequest,
        cancel_token: Option<Arc<CancellationToken>>,
        durable_dispatch_admission: Option<
            crate::server::tool_invocation_runtime::DurableDispatchAdmission,
        >,
        delegation_preparation: Option<
            crate::server::tool_invocation_runtime::InvocationPreparationProbe,
        >,
        mut batch: Option<&mut ConcurrentToolDispatch>,
    ) -> GovernableRuntimeToolResult {
        // Never trust a caller-constructed or replayed request carrier. Only
        // the Execute disposition below may install the epoch returned by
        // this invocation's durable action admission.
        request.policy.expected_control_epoch = None;
        // Work execution admission is owned by the turn host, which knows
        // whether this turn just established Work or owns an exact active
        // attempt. The executor only retains the durable session binding; that
        // historical fact cannot distinguish an active coordinator from a
        // later ordinary follow-up after the graph completed. Re-checking the
        // binding here used to reject every Attempt-role capability forever
        // once a session had ever used Work, even when run_next_work_item
        // correctly returned complete/no item.
        // Batch calls arbitrate cancellation at admission below so an exact
        // invocation already in the ledger can still return its receipt.
        if batch.is_none()
            && cancel_token
                .as_ref()
                .is_some_and(|token| token.is_cancelled())
        {
            return GovernableRuntimeToolResult::completed(
                self.tool_execution_service
                    .cancelled_before_route_result(&request),
            );
        }

        // Argument validation is part of the provider admission boundary,
        // not a handler convenience.  It must happen before an approval wait,
        // durable invocation prepare, or provider dispatch so a malformed
        // dynamic call cannot acquire execution custody.  Builtins use the
        // canonical registry schema; dynamic calls use the exact schema
        // carried by the current authenticated provider/deferred contract.
        if let Some(result) = self.validate_request_arguments(&request) {
            return GovernableRuntimeToolResult::schema_preflight_rejected(result);
        }

        if matches!(
            (
                request.tool_name.as_str(),
                request
                    .args
                    .get("action")
                    .and_then(serde_json::Value::as_str),
            ),
            ("agent", Some("spawn")) | ("agent_fanout", Some("start"))
        ) && let Err(error) = crate::orchestration::agent_tool::canonical_delegation_slot_briefs(
            &request.tool_name,
            &request.args,
        ) {
            return GovernableRuntimeToolResult::completed(
                tool_invocation_decision_rejected_result(format!(
                    "invalid delegated task before admission: {error}"
                )),
            );
        }

        if (request.policy.delegation_model_admission.is_some() || delegation_preparation.is_some())
            && (request.policy.permission_grant.is_none() || durable_dispatch_admission.is_none())
        {
            return GovernableRuntimeToolResult::completed(
                tool_invocation_decision_rejected_result(
                    "delegation model admission requires governed durable dispatch".to_string(),
                ),
            );
        }

        request.policy.admission_snapshot = Some(
            self.tool_execution_service
                .invocation_admission_snapshot(&request)
                .await,
        );
        // Readonly execution is repeatable. The shared loop owns observations;
        // there is no second replay cache or persistent dispatch state here.
        let route = self.tool_execution_service.routing_decision(&request);
        request.policy.work_attribution = self.work_invocation_attribution(&request, route);
        let is_observation = match self.tool_execution_service.is_run_observation(&request) {
            Ok(observation) => observation && delegation_preparation.is_none(),
            Err(result) => return GovernableRuntimeToolResult::completed(result),
        };
        let mut dispatch_rejection = None;
        use crate::server::tool_invocation_runtime::{
            InvocationPreparationProbe, RuntimeToolInvocationLedger,
        };
        let durable_invocation = if request.policy.permission_grant.is_some() && !is_observation {
            let identity = match astra_turn_types::ToolInvocationIdentity::new(
                &request.user_id,
                &request.session_id,
                &request.run_id,
                &request.turn_chain_id,
                &request.tool_call_id,
            ) {
                Ok(identity) => identity,
                Err(error) => {
                    return GovernableRuntimeToolResult::completed(astra_tools::ToolResult::error(
                        serde_json::json!({
                            "status": "failed",
                            "error": error.to_string(),
                            "error_kind": astra_core::ErrorKind::ToolBinding.as_str(),
                            "retryable": false,
                        })
                        .to_string(),
                    ));
                }
            };
            let Some(ledger) = self.invocation_ledger.as_ref() else {
                return GovernableRuntimeToolResult::completed(
                    crate::server::tool_invocation_runtime::ledger_unavailable_result(
                        &identity,
                        "runtime ledger is not configured",
                    ),
                );
            };
            let validate = |decision: &astra_turn_types::ToolInvocationDecision| {
                crate::server::tool_invocation_decision::ToolInvocationDecisionSnapshot::from_durable(decision)
                    .map(|_| ())
                    .map_err(|error| error.to_string())
            };
            let (fingerprint, durable_decision) =
                if let Some(InvocationPreparationProbe::Existing(record)) =
                    delegation_preparation.as_ref()
                {
                    let fingerprint = match self.delegation_fingerprint(
                        &request.tool_name,
                        &request.args,
                        &record.decision.decision_id,
                    ) {
                        Ok(fingerprint) => fingerprint,
                        Err(_) => {
                            return GovernableRuntimeToolResult::completed(
                                tool_invocation_decision_rejected_result(
                                    "delegation replay has no matching tool contract".to_string(),
                                ),
                            );
                        }
                    };
                    (fingerprint, None)
                } else {
                    let route = self.tool_execution_service.routing_decision(&request);
                    request.policy.work_attribution =
                        self.work_invocation_attribution(&request, route);
                    let decision =
                    match super::tool_invocation_decision::ToolInvocationDecisionSnapshot::resolve(
                        &request,
                        route,
                        self.tool_execution_service.tool_registry(),
                    ) {
                        Ok(decision) => decision,
                        Err(error) => {
                            return GovernableRuntimeToolResult::completed(
                                tool_invocation_decision_rejected_result(error.to_string()),
                            );
                        }
                    };
                    match decision.fingerprint(&request.args).and_then(|fingerprint| {
                        decision
                            .durable()
                            .map(|decision| (fingerprint, Some(decision)))
                    }) {
                        Ok(prepared) => prepared,
                        Err(error) => {
                            return GovernableRuntimeToolResult::completed(
                                astra_tools::ToolResult::error(
                                    json!({
                                        "status": "failed",
                                        "error": error.to_string(),
                                        "error_kind": astra_core::ErrorKind::ToolBinding.as_str(),
                                        "retryable": false,
                                    })
                                    .to_string(),
                                ),
                            );
                        }
                    }
                };
            // Use the same hot lookup that prepare would have done.
            // It releases the connection before the capacity wait and
            // lets an existing receipt bypass capacity altogether.
            let mut probe = delegation_preparation;
            if let Some(batch) = batch.as_deref_mut()
                && probe.is_none()
                && check_tool_admission(cancel_token.as_deref(), batch.cutoffs(&request).0).is_ok()
            {
                probe = match batch
                    .read_receipt(
                        &request,
                        cancel_token.as_deref(),
                        Box::pin(ledger.probe_for_prepare(&identity, &fingerprint)),
                    )
                    .await
                {
                    Ok(Ok(probe)) => Some(probe),
                    Err(result) => return GovernableRuntimeToolResult::completed(result),
                    Ok(Err(error)) => {
                        return GovernableRuntimeToolResult::completed_with_dispatch_control(
                            crate::server::tool_invocation_runtime::ledger_unavailable_result(
                                &identity, &error,
                            ),
                            dispatch_control_for_invocation_error(&error),
                        );
                    }
                };
            }
            let rejection = if matches!(probe, Some(InvocationPreparationProbe::Existing(_))) {
                None
            } else if let Some(batch) = batch.as_deref_mut() {
                batch.acquire(&request, cancel_token.as_deref()).await.err()
            } else {
                request.policy.dispatch_deadline_rejection()
            };
            // A hot miss does not establish absence. Reuse the existing
            // archive-aware recovery on denied admission, without
            // creating a Prepared row for a fresh call that cannot run.
            if let Some(rejection) = rejection {
                // Keep the database future out of the surrounding tool future.
                let lookup = Box::pin(ledger.get(&identity));
                let retained = if let Some(batch) = batch.as_deref_mut() {
                    let error_kind = rejection
                        .metadata
                        .as_ref()
                        .and_then(|fields| fields.get("error_kind"))
                        .and_then(Value::as_str)
                        .unwrap_or(astra_core::ErrorKind::Unknown.as_str());
                    read_interrupted_invocation_receipt(
                        &request,
                        error_kind,
                        batch.receipt_deadline(),
                        with_invocation_receipt_permit(lookup),
                    )
                    .await
                } else {
                    lookup.await.map_err(|error| {
                        crate::server::tool_invocation_runtime::ledger_unavailable_result(
                            &identity, error,
                        )
                    })
                };
                probe = Some(match retained {
                    Ok(Some(record)) => InvocationPreparationProbe::Existing(Box::new(record)),
                    Ok(None) => return GovernableRuntimeToolResult::completed(rejection),
                    Err(result) => return GovernableRuntimeToolResult::completed(result),
                });
            }
            let preparation = match probe {
                Some(probe) => {
                    let preparation = Box::pin(async {
                        let record = match ledger
                            .prepare_record_from_probe(
                                &identity,
                                &fingerprint,
                                probe,
                                durable_decision.as_ref(),
                            )
                            .await
                        {
                            Ok(record) => record,
                            Err(error) => return Ok(Err(error)),
                        };
                        // A missing probe can lose the prepare race to an
                        // already dispatched invocation. Use the returned record.
                        if record.state == astra_turn_types::ToolInvocationState::Dispatched
                            && let Some(batch) = batch.as_deref_mut()
                        {
                            let refresh = ledger.reconcile_expired_dispatch(&identity);
                            let refresh = batch
                                .read_receipt(&request, cancel_token.as_deref(), refresh)
                                .await?;
                            let replay =
                                RuntimeToolInvocationLedger::dispatched_replay(record, refresh);
                            Ok(replay)
                        } else {
                            let disposition = ledger
                                .prepared_record_disposition(&identity, record, validate)
                                .await;
                            Ok(disposition)
                        }
                    })
                    .await;
                    match preparation {
                        Ok(result) => result,
                        Err(result) => {
                            // Only the refresh of an observed dispatch can be interrupted here.
                            return GovernableRuntimeToolResult::completed_with_dispatch_control(
                                result,
                                RuntimeToolDispatchControl::FailedClosed {
                                    reason: "dispatched predecessor has no confirmed outcome"
                                        .into(),
                                },
                            );
                        }
                    }
                }
                None => {
                    let decision = durable_decision
                        .as_ref()
                        .expect("new invocation requires a decision");
                    ledger
                        .prepare_for_execution(&identity, &fingerprint, decision, validate)
                        .await
                }
            };
            let frozen_decision = match preparation {
                Ok(crate::server::tool_invocation_runtime::InvocationPrepareDisposition::Prepared {
                    decision,
                }) => decision,
                Ok(crate::server::tool_invocation_runtime::InvocationPrepareDisposition::Return(result)) => {
                    let control = dispatch_control_for_replayed_result(&result.result);
                    return GovernableRuntimeToolResult::confirmed(
                        result, control,
                    );
                }
                Ok(crate::server::tool_invocation_runtime::InvocationPrepareDisposition::Superseded {
                    result,
                    user_intent_event_index,
                }) => {
                    return GovernableRuntimeToolResult::confirmed(
                        result,
                        RuntimeToolDispatchControl::Superseded {
                            user_intent_event_index,
                        },
                    );
                }
                Err(error) => {
                    let dispatch_control = dispatch_control_for_invocation_error(&error);
                    return GovernableRuntimeToolResult::completed_with_dispatch_control(
                        crate::server::tool_invocation_runtime::ledger_unavailable_result(
                            &identity, error,
                        ),
                        dispatch_control,
                    );
                }
            };
            if let Some(batch) = batch.as_deref_mut() {
                dispatch_rejection = batch.acquire(&request, cancel_token.as_deref()).await.err();
            }
            let frozen = match crate::server::tool_invocation_decision::ToolInvocationDecisionSnapshot::from_durable(&frozen_decision) {
                Ok(frozen) => frozen,
                Err(error) => {
                    return GovernableRuntimeToolResult::completed(
                        crate::server::tool_invocation_runtime::ledger_unavailable_result(
                            &identity, error,
                        ),
                    );
                }
            };
            if let Err(error) = frozen.validate_frozen_delegation(
                &request,
                durable_dispatch_admission.as_ref().map(|admission| {
                    (
                        admission.expected_control_epoch,
                        admission.expected_owner_generation,
                    )
                }),
            ) {
                return GovernableRuntimeToolResult::completed(
                    tool_invocation_decision_rejected_result(error.to_string()),
                );
            }
            if let Err(error) = frozen.apply_to_request(&mut request) {
                return GovernableRuntimeToolResult::completed(
                    tool_invocation_decision_rejected_result(error.to_string()),
                );
            }
            let semantic_read_preparation = self
                .prepare_semantic_read(&frozen, &identity, &request.args)
                .await;
            let mut semantic_bypass_state = semantic_read_preparation.bypass_state;
            let semantic_cache_key = match semantic_read_preparation.prepared.as_ref() {
                Some(prepared) => {
                    frozen.semantic_read_cache_key(&request.args, &prepared.freshness)
                }
                None => Ok(None),
            };
            let semantic_cache_key = match semantic_cache_key {
                Ok(key) => key,
                Err(error) => {
                    tracing::warn!(
                        user_id = %identity.user_id,
                        session_id = %identity.session_id,
                        run_id = %identity.run_id,
                        turn_chain_id = %identity.turn_chain_id,
                        invocation_id = %identity.invocation_id,
                        semantic_read_cache_state = "key_construction_failed",
                        %error,
                        "semantic read cache key construction failed; executing uncached"
                    );
                    semantic_bypass_state = Some("key_construction_failed");
                    None
                }
            };
            tracing::debug!(
                user_id = %identity.user_id,
                session_id = %identity.session_id,
                run_id = %identity.run_id,
                turn_chain_id = %identity.turn_chain_id,
                invocation_id = %identity.invocation_id,
                policy_decision_id = %frozen_decision.decision_id,
                semantic_read_cache = frozen.semantic_cache.trace_state(),
                semantic_read_cache_key_id = semantic_cache_key.as_ref().map(|key| key.key_id.as_str()),
                "resolved frozen tool invocation decision"
            );
            let (cache_fill, mut cache_evidence) = match crate::server::semantic_read_observation_runtime::before_dispatch(
                self.semantic_read_observation_store.as_ref(),
                ledger,
                &identity,
                semantic_cache_key.as_ref(),
                cancel_token.as_deref(),
            )
            .await
            {
                crate::server::semantic_read_observation_runtime::SemanticReadBeforeDispatch::Proceed { fill, evidence } => (fill, evidence),
                crate::server::semantic_read_observation_runtime::SemanticReadBeforeDispatch::Return(result) => {
                    let control = dispatch_control_for_replayed_result(&result.result);
                    return GovernableRuntimeToolResult::confirmed(result, control);
                }
            };
            if cache_evidence.is_none() {
                cache_evidence = semantic_bypass_state.map(|state| {
                    crate::server::semantic_read_observation_runtime::SemanticReadDecisionEvidence {
                        state,
                        key_id: semantic_cache_key.as_ref().map(|key| key.key_id.clone()),
                    }
                });
            }
            let cache_fill = cache_fill.and_then(|claim| {
                semantic_read_preparation.prepared.map(|prepared| {
                    request.policy.semantic_read_condition = Some(prepared.condition.clone());
                    PendingSemanticReadFill {
                        claim,
                        condition: prepared.condition,
                        provider_confirmed: false,
                    }
                })
            });
            let durable_dispatch_admission = durable_dispatch_admission.map(|mut admission| {
                admission.expected_execution_binding_generation =
                    request.policy.execution_binding_generation;
                admission.expected_permission_revision = request
                    .policy
                    .permission_grant
                    .as_ref()
                    .and_then(|grant| grant.approved_bash_write.as_ref())
                    .map(|scope| scope.permission_revision);
                admission
            });
            let admitted_control_epoch = durable_dispatch_admission
                .as_ref()
                .map(|admission| admission.expected_control_epoch);
            match ledger
                .dispatch_prepared_with_admission(&identity, durable_dispatch_admission)
                .await
            {
                Ok(
                    crate::server::tool_invocation_runtime::InvocationBeginDisposition::Execute {
                        decision,
                        owner_id,
                    },
                ) => {
                    if decision != frozen_decision {
                        if let Some(fill) = cache_fill.as_ref() {
                            crate::server::semantic_read_observation_runtime::abandon_fill(
                                &identity,
                                &fill.claim,
                                "dispatch decision changed after prepare",
                            )
                            .await;
                        }
                        return GovernableRuntimeToolResult::completed(
                            crate::server::tool_invocation_runtime::ledger_unavailable_result(
                                &identity,
                                "dispatch returned a different frozen decision",
                            ),
                        );
                    }
                    request.policy.expected_control_epoch = admitted_control_epoch;
                    Some((
                        ledger.clone(),
                        identity,
                        frozen.route,
                        owner_id,
                        cache_fill,
                        cache_evidence,
                    ))
                }
                Ok(crate::server::tool_invocation_runtime::InvocationBeginDisposition::Return(
                    result,
                )) => {
                    if let Some(fill) = cache_fill.as_ref() {
                        crate::server::semantic_read_observation_runtime::abandon_fill(
                            &identity,
                            &fill.claim,
                            "logical invocation completed before dispatch claim",
                        )
                        .await;
                    }
                    let control = dispatch_control_for_replayed_result(&result.result);
                    return GovernableRuntimeToolResult::confirmed(result, control);
                }
                Err(error) => {
                    if let Some(fill) = cache_fill.as_ref() {
                        crate::server::semantic_read_observation_runtime::abandon_fill(
                            &identity,
                            &fill.claim,
                            "provider dispatch claim failed",
                        )
                        .await;
                    }
                    let dispatch_control = dispatch_control_for_invocation_error(&error);
                    return GovernableRuntimeToolResult::completed_with_dispatch_control(
                        crate::server::tool_invocation_runtime::ledger_unavailable_result(
                            &identity, error,
                        ),
                        dispatch_control,
                    );
                }
            }
        } else {
            if let Some(batch) = batch.as_deref_mut()
                && let Err(result) = batch.acquire(&request, cancel_token.as_deref()).await
            {
                return GovernableRuntimeToolResult::completed(result);
            }
            None
        };

        let route_binding_fields =
            self.binding_event_fields_for(&request.workspace, &request.executor);
        let route_observer = self
            .tool_route_observer
            .read()
            .ok()
            .and_then(|observer| observer.clone());
        let route_context = ToolRouteRuntimeContext {
            execution_service: &self.tool_execution_service,
            local_transport: self,
            work_surface_events: &self.work_surface_events,
            binding_fields: route_binding_fields,
            cancel_token: cancel_token.clone(),
            route_observer,
        };
        let route = durable_invocation
            .as_ref()
            .map(|(_, _, route, _, _, _)| *route)
            .unwrap_or_else(|| self.tool_execution_service.routing_decision(&request));
        let lease_heartbeat =
            durable_invocation
                .as_ref()
                .map(|(ledger, identity, _, owner_id, _, _)| {
                    ledger.start_lease_heartbeat(identity.clone(), owner_id.clone())
                });
        // Preparation and durable claims can cross the cutoff. Settle through
        // the existing completion owner without entering the transport.
        let dispatch_rejection = dispatch_rejection.or_else(|| match batch.as_deref() {
            Some(batch) => batch.dispatch_rejection(&request, cancel_token.as_deref()),
            None => request.policy.dispatch_deadline_rejection(),
        });
        let mut executed = if let Some(mut result) = dispatch_rejection {
            let boundary =
                crate::server::tool_route_boundary::ToolRouteBoundary::new(request, route);
            boundary
                .attach_binding_metadata(&mut result, self.tool_execution_service.tool_registry());
            ExecutedToolRoute {
                boundary,
                result,
                accepted_send: None,
                agent_delivery: None,
            }
        } else {
            execute_tool_route_before_completion_events(&route_context, request, route, batch).await
        };
        // This field is reserved for the runtime argument-preflight branch
        // above. Tool handlers and callback results cannot claim that their
        // own work was rejected before dispatch.
        strip_pre_dispatch_rejection_metadata(&mut executed.result);
        let request = executed.boundary.request();
        if request.tool_name == "bash" && !executed.result.is_error {
            astra_turn_core::evaluation::qualify_shell_success(
                &request.args,
                &mut executed.result.metadata,
            );
        }
        // Provider protocol metadata is never durable authority. Extract the
        // one allowlisted acknowledgement into a typed value and remove it
        // from result metadata before any event or ledger persistence.
        let semantic_read_condition_ack = take_semantic_read_condition_ack(&mut executed.result);
        let durable = durable_invocation.map(
            |(ledger, identity, _, owner_id, mut cache_fill, cache_evidence)| {
                if let Some(evidence) = cache_evidence {
                    attach_semantic_read_decision_evidence(&mut executed.result, evidence);
                }
                if let Some(fill) = cache_fill.as_mut() {
                    fill.provider_confirmed = semantic_read_condition_ack
                        .as_ref()
                        .is_some_and(|acknowledgement| acknowledgement.confirms(&fill.condition));
                }
                PendingDurableToolCompletion {
                    ledger,
                    identity,
                    owner_id,
                    cache_fill,
                    lease_heartbeat: lease_heartbeat
                        .expect("durable invocation must start a lease heartbeat"),
                }
            },
        );
        GovernableRuntimeToolResult {
            confirmed_invocation: None,
            accepted_send: executed.accepted_send,
            result: executed.result,
            pending: Some(PendingRuntimeToolCompletion {
                agent_delivery: executed.agent_delivery,
                boundary: executed.boundary,
                binding_fields: route_context.binding_fields,
                durable,
            }),
            dispatch_control: RuntimeToolDispatchControl::Continue,
        }
    }

    fn validate_request_arguments(
        &self,
        request: &ToolExecutionRequest,
    ) -> Option<astra_tools::ToolResult> {
        // Transport metadata is attached to the request carrier so durable
        // identity and work-surface tracing can survive every route.  It is
        // not part of the model/provider argument object, however, and must
        // not make a closed provider schema reject an otherwise valid call.
        // Keep this normalization typed and centralized: arbitrary
        // underscore-prefixed fields remain provider input and are still
        // validated by the schema.
        let public_arguments = astra_turn_types::canonical_public_tool_arguments(&request.args);
        let validation = if astra_runtime_env::ToolRegistry::builtins()
            .get(&request.tool_name)
            .is_some()
        {
            astra_tools::schemas::validate_tool_arguments(&request.tool_name, &public_arguments)
        } else {
            rwlock_read_project_or_default(
                &self.current_edge_provider_schemas,
                "current_edge_provider_schemas",
                |schemas| {
                    schemas
                        .iter()
                        .find(|schema| tool_schema_name(schema) == Some(request.tool_name.as_str()))
                        .cloned()
                },
            )
            .or_else(|| {
                rwlock_read_project_or_default(
                    &self.current_deferred_tool_schemas,
                    "current_deferred_tool_schemas",
                    |schemas| {
                        schemas
                            .iter()
                            .find(|schema| {
                                tool_schema_name(schema) == Some(request.tool_name.as_str())
                            })
                            .cloned()
                    },
                )
            })
            .map_or(Ok(()), |schema| {
                astra_tools::schemas::validate_tool_arguments_against_schema(
                    &request.tool_name,
                    &public_arguments,
                    &schema,
                )
            })
        };
        validation.err().map(|error| {
            let mut result = error.into_tool_result();
            // Preflight must remain side-effect free, but an invalid call is
            // still a completed route decision from the caller's point of
            // view. Preserve the same binding metadata that a handler error
            // would carry without emitting transport lifecycle events or
            // acquiring durable dispatch custody.
            let route = self.tool_execution_service.routing_decision(request);
            let boundary =
                crate::server::tool_route_boundary::ToolRouteBoundary::new(request.clone(), route);
            boundary
                .attach_binding_metadata(&mut result, self.tool_execution_service.tool_registry());
            result
        })
    }

    pub(crate) async fn finish_governed_tool_result(
        &self,
        result: GovernedRuntimeToolResult,
        pending: Option<PendingRuntimeToolCompletion>,
    ) -> crate::server::tool_invocation_runtime::FinishedToolInvocation {
        let result = result.into_inner();
        let Some(pending) = pending else {
            return result.into();
        };
        let PendingRuntimeToolCompletion {
            agent_delivery: _,
            boundary,
            binding_fields,
            durable,
        } = pending;
        let result = match durable {
            Some(durable) => self.finish_durable_tool_result(result, durable).await,
            None => result.into(),
        };
        emit_tool_route_completion_events(
            &self.work_surface_events,
            &binding_fields,
            &self.session_id,
            &boundary,
            &result.result,
            boundary.duration_ms.unwrap_or_default(),
        )
        .await;
        result
    }

    async fn finish_durable_tool_result(
        &self,
        result: astra_tools::ToolResult,
        pending: PendingDurableToolCompletion,
    ) -> crate::server::tool_invocation_runtime::FinishedToolInvocation {
        let PendingDurableToolCompletion {
            ledger,
            identity,
            owner_id,
            cache_fill,
            lease_heartbeat,
        } = pending;
        let result = self
            .attach_governed_result_artifact_if_needed(&identity, result)
            .await;
        let route_outcome = cache_fill
            .as_ref()
            .map(|_| crate::server::tool_invocation_runtime::terminal_outcome_from_result(&result));
        let result = ledger.finish(&identity, &owner_id, result).await;
        lease_heartbeat.stop().await;
        if let (Some(fill), Some(outcome)) = (cache_fill, route_outcome) {
            let durably_confirmed = result.confirms_dispatched_outcome(&outcome);
            tokio::spawn(async move {
                crate::server::semantic_read_observation_runtime::settle_fill(
                    &identity,
                    fill.claim,
                    outcome,
                    fill.provider_confirmed,
                    durably_confirmed,
                )
                .await;
            });
        }
        result
    }

    async fn attach_governed_result_artifact_if_needed(
        &self,
        identity: &astra_turn_types::ToolInvocationIdentity,
        mut result: astra_tools::ToolResult,
    ) -> astra_tools::ToolResult {
        if crate::server::tool_invocation_runtime::result_outcome_unknown(&result) {
            return result;
        }
        if result.output.len() > TOOL_RESULT_ARTIFACT_MAX_BYTES {
            tracing::warn!(
                user_id = %identity.user_id,
                session_id = %identity.session_id,
                invocation_id = %identity.invocation_id,
                output_bytes = result.output.len(),
                max_artifact_bytes = TOOL_RESULT_ARTIFACT_MAX_BYTES,
                "governed tool result output exceeds the artifact persistence boundary"
            );
            return durable_result_persistence_failure(
                identity,
                &result,
                "result exceeds the artifact persistence boundary",
            );
        }

        let exit_semantics = result.exit_semantics.and_then(|semantics| {
            serde_json::to_value(semantics)
                .ok()
                .and_then(|value| value.as_str().map(str::to_string))
        });
        let metadata = result
            .metadata
            .clone()
            .unwrap_or_default()
            .into_iter()
            .collect::<std::collections::BTreeMap<_, _>>();
        if astra_turn_types::ToolInvocationResultPayload::new(
            result.output.clone(),
            metadata,
            exit_semantics.clone(),
        )
        .is_ok()
        {
            return result;
        }
        let Some(store) = self.session_artifact_store.as_ref() else {
            tracing::warn!(
                user_id = %identity.user_id,
                session_id = %identity.session_id,
                run_id = %identity.run_id,
                turn_chain_id = %identity.turn_chain_id,
                invocation_id = %identity.invocation_id,
                "governed tool result exceeds the inline ledger boundary but no session artifact store is configured"
            );
            return durable_result_persistence_failure(
                identity,
                &result,
                "session artifact store is not configured",
            );
        };
        let content = serde_json::json!({
            "contractVersion": "tool-result-artifact-v1",
            "identity": identity,
            "result": {
                "output": result.output.clone(),
                "metadata": result.metadata.clone(),
                "isError": result.is_error,
                "exitSemantics": exit_semantics,
            }
        });
        let encoded = match serde_json::to_vec(&content) {
            Ok(encoded) => encoded,
            Err(error) => {
                tracing::warn!(
                    user_id = %identity.user_id,
                    session_id = %identity.session_id,
                    invocation_id = %identity.invocation_id,
                    %error,
                    "governed tool result artifact could not be serialized"
                );
                return durable_result_persistence_failure(
                    identity,
                    &result,
                    "result artifact serialization failed",
                );
            }
        };
        if encoded.len() > TOOL_RESULT_ARTIFACT_MAX_BYTES {
            tracing::warn!(
                user_id = %identity.user_id,
                session_id = %identity.session_id,
                invocation_id = %identity.invocation_id,
                artifact_bytes = encoded.len(),
                max_artifact_bytes = TOOL_RESULT_ARTIFACT_MAX_BYTES,
                "governed tool result exceeds the artifact persistence boundary"
            );
            return durable_result_persistence_failure(
                identity,
                &result,
                "encoded result exceeds the artifact persistence boundary",
            );
        }
        let content_hash = format!("sha256:{:x}", Sha256::digest(&encoded));
        let record = astra_services::session_artifact_store::SessionArtifactJsonRecord {
            artifact_id: String::new(),
            session_id: identity.session_id.clone(),
            user_id: identity.user_id.clone(),
            artifact_kind: GOVERNED_TOOL_RESULT_ARTIFACT_KIND.to_string(),
            source: Some("runtime_tool_invocation".to_string()),
            turn: Some(self.journal_turn_index.load(Ordering::Acquire)),
            round: None,
            content,
            metadata: Some(serde_json::json!({
                "runId": &identity.run_id,
                "turnChainId": &identity.turn_chain_id,
                "invocationId": &identity.invocation_id,
                "contentHash": &content_hash,
                "encodedBytes": encoded.len(),
            })),
            references: vec![
                astra_services::session_artifact_store::SessionArtifactReference {
                    kind: astra_services::session_artifact_store::SessionArtifactReferenceKind::InvocationLedger,
                    reference_id: identity.storage_key(),
                },
            ],
        };
        enum ArtifactPersistenceWaitError {
            Cancelled,
            ExecutionDeadlineReached,
        }

        let persist = store.persist_json_artifact_id(record);
        tokio::pin!(persist);
        let persist_result = match (
            self.cancel_token.as_deref(),
            self.admitted_execution_deadline
                .map(|deadline| tokio::time::Instant::from_std(deadline.monotonic_deadline())),
        ) {
            (Some(cancel_token), Some(deadline)) => tokio::select! {
                biased;
                _ = cancel_token.cancelled() => Err(ArtifactPersistenceWaitError::Cancelled),
                _ = tokio::time::sleep_until(deadline) => {
                    Err(ArtifactPersistenceWaitError::ExecutionDeadlineReached)
                }
                result = &mut persist => Ok(result),
            },
            (Some(cancel_token), None) => tokio::select! {
                biased;
                _ = cancel_token.cancelled() => Err(ArtifactPersistenceWaitError::Cancelled),
                result = &mut persist => Ok(result),
            },
            (None, Some(deadline)) => tokio::select! {
                biased;
                _ = tokio::time::sleep_until(deadline) => {
                    Err(ArtifactPersistenceWaitError::ExecutionDeadlineReached)
                }
                result = &mut persist => Ok(result),
            },
            (None, None) => Ok(persist.await),
        };
        let artifact_id = match persist_result {
            Ok(Ok(artifact_id)) => artifact_id,
            Ok(Err(error)) => {
                tracing::warn!(
                    user_id = %identity.user_id,
                    session_id = %identity.session_id,
                    invocation_id = %identity.invocation_id,
                    %error,
                    "governed tool result artifact persistence failed"
                );
                return durable_result_persistence_failure(
                    identity,
                    &result,
                    "result artifact persistence failed",
                );
            }
            Err(ArtifactPersistenceWaitError::Cancelled) => {
                tracing::warn!(
                    user_id = %identity.user_id,
                    session_id = %identity.session_id,
                    invocation_id = %identity.invocation_id,
                    "governed tool result artifact persistence was cancelled"
                );
                return durable_result_persistence_failure(
                    identity,
                    &result,
                    "result artifact persistence was cancelled",
                );
            }
            Err(ArtifactPersistenceWaitError::ExecutionDeadlineReached) => {
                tracing::warn!(
                    user_id = %identity.user_id,
                    session_id = %identity.session_id,
                    invocation_id = %identity.invocation_id,
                    "governed tool result artifact persistence reached the admitted execution deadline"
                );
                return durable_result_persistence_failure(
                    identity,
                    &result,
                    "result artifact persistence reached the admitted execution deadline",
                );
            }
        };
        result.metadata.get_or_insert_with(Map::new).insert(
            astra_turn_types::TOOL_INVOCATION_RESULT_ARTIFACT_METADATA_KEY.to_string(),
            serde_json::json!({
                "artifactId": artifact_id,
                "artifactKind": GOVERNED_TOOL_RESULT_ARTIFACT_KIND,
                "contentHash": content_hash,
                "encodedBytes": encoded.len(),
            }),
        );
        result
    }

    async fn prepare_semantic_read(
        &self,
        decision: &crate::server::tool_invocation_decision::ToolInvocationDecisionSnapshot,
        identity: &astra_turn_types::ToolInvocationIdentity,
        arguments: &Value,
    ) -> SemanticReadPreparation {
        if self.semantic_read_observation_store.is_none() {
            return SemanticReadPreparation::bypass("rollout_disabled");
        }
        if !decision.requires_semantic_read_freshness() {
            return SemanticReadPreparation::bypass("policy_disabled");
        }
        let Some(policy) = decision.provider_policy.as_ref() else {
            tracing::warn!(
                user_id = %identity.user_id,
                session_id = %identity.session_id,
                run_id = %identity.run_id,
                turn_chain_id = %identity.turn_chain_id,
                invocation_id = %identity.invocation_id,
                semantic_read_cache_state = "invalid_frozen_policy",
                "freshness-required decision has no exact provider descriptor; executing uncached"
            );
            return SemanticReadPreparation::bypass("invalid_frozen_policy");
        };

        let evidence = match prepare_provider_semantic_freshness(
            self.semantic_read_freshness_source.as_deref(),
            &policy.descriptor,
            arguments,
        )
        .await
        {
            Ok(evidence) => evidence,
            Err(reason) => {
                match reason {
                    astra_turn_types::SemanticReadFreshnessUnavailableReason::SourceFailed => {
                        tracing::warn!(
                            provider_binding = %policy.descriptor.identity.provider_binding,
                            native_tool_id = %policy.descriptor.identity.native_tool_id,
                            semantic_read_cache_state = "freshness_source_failed",
                            "provider semantic freshness source failed; executing uncached"
                        );
                    }
                    astra_turn_types::SemanticReadFreshnessUnavailableReason::SourceNotConfigured
                    | astra_turn_types::SemanticReadFreshnessUnavailableReason::RevisionUnavailable => {
                        tracing::debug!(
                            provider_binding = %policy.descriptor.identity.provider_binding,
                            native_tool_id = %policy.descriptor.identity.native_tool_id,
                            semantic_read_cache_state = "freshness_unavailable",
                            ?reason,
                            "provider semantic freshness unavailable; executing uncached"
                        );
                    }
                    astra_turn_types::SemanticReadFreshnessUnavailableReason::InvalidEvidence => {
                        tracing::warn!(
                            provider_binding = %policy.descriptor.identity.provider_binding,
                            native_tool_id = %policy.descriptor.identity.native_tool_id,
                            semantic_read_cache_state = "freshness_invalid",
                            "provider semantic freshness evidence was invalid; executing uncached"
                        );
                    }
                }
                let state = match reason {
                    astra_turn_types::SemanticReadFreshnessUnavailableReason::SourceFailed => {
                        "freshness_source_failed"
                    }
                    astra_turn_types::SemanticReadFreshnessUnavailableReason::SourceNotConfigured
                    | astra_turn_types::SemanticReadFreshnessUnavailableReason::RevisionUnavailable => {
                        "freshness_unavailable"
                    }
                    astra_turn_types::SemanticReadFreshnessUnavailableReason::InvalidEvidence => {
                        "freshness_invalid"
                    }
                };
                return SemanticReadPreparation::bypass(state);
            }
        };
        let ProviderSemanticFreshnessEvidence::Conditional {
            facts,
            protocol,
            token,
        } = evidence
        else {
            unreachable!("unavailable freshness is normalized to an error")
        };
        let security_scope = serde_json::json!({
            "contract_version": "semantic-read-security-scope-v1",
            "user_id": identity.user_id.as_str(),
            "session_id": identity.session_id.as_str(),
        })
        .to_string();
        match astra_turn_types::SemanticReadFreshnessContext::new(&security_scope, facts) {
            Ok(freshness) => {
                match astra_turn_types::SemanticReadCondition::new(&protocol, &token, &freshness) {
                    Ok(condition) => SemanticReadPreparation::ready(PreparedSemanticRead {
                        freshness,
                        condition,
                    }),
                    Err(error) => {
                        tracing::warn!(
                            provider_binding = %policy.descriptor.identity.provider_binding,
                            native_tool_id = %policy.descriptor.identity.native_tool_id,
                            semantic_read_cache_state = "condition_invalid",
                            %error,
                            "provider semantic read condition was invalid; executing uncached"
                        );
                        SemanticReadPreparation::bypass("condition_invalid")
                    }
                }
            }
            Err(error) => {
                tracing::warn!(
                    provider_binding = %policy.descriptor.identity.provider_binding,
                    native_tool_id = %policy.descriptor.identity.native_tool_id,
                    semantic_read_cache_state = "freshness_invalid",
                    %error,
                    "provider semantic freshness evidence was invalid; executing uncached"
                );
                SemanticReadPreparation::bypass("freshness_invalid")
            }
        }
    }

    #[cfg(test)]
    async fn prepare_semantic_read_condition(
        &self,
        decision: &crate::server::tool_invocation_decision::ToolInvocationDecisionSnapshot,
        identity: &astra_turn_types::ToolInvocationIdentity,
        arguments: &Value,
    ) -> Option<PreparedSemanticRead> {
        self.prepare_semantic_read(decision, identity, arguments)
            .await
            .prepared
    }
    async fn execute_local_with_metadata(
        &self,
        request: &ToolExecutionRequest,
        cancel_token: Option<&CancellationToken>,
    ) -> crate::server::tool_local_transport::RuntimeToolExecutionResult {
        let name = request.tool_name.as_str();
        let args = &request.args;
        let convergence_authority = non_empty_identity(&request.run_id)
            .zip(non_empty_identity(&request.turn_chain_id))
            .map(|(run_id, turn_chain_id)| format!("{}:{run_id}:{turn_chain_id}", self.session_id));
        let targeted_observer = convergence_authority.as_deref().is_some_and(|authority| {
            self.convergence_tracker.requires_snapshot_lease(
                authority,
                name,
                args,
                &self.workspace_root,
            )
        });
        let nested_run_script_callback = astra_tools::rpc_bridge::is_run_script_rpc_dispatch();
        if nested_run_script_callback && name == "run_script" {
            return astra_tools::ToolResult::error(
                "run_script cannot recursively start another opaque script writer".into(),
            )
            .into();
        }
        if let LocalToolPreflight::ShortCircuit(result) =
            self.run_local_tool_preflight(name, args).await
        {
            return result.into();
        }

        let lifecycle = LocalToolExecutionLifecycle {
            aggregate_output_bytes: &self.aggregate_output_bytes,
            progress_callback: self.progress_callback.as_deref(),
        };
        let call_id = lifecycle.start(name, args).await;

        // This is the single server owner boundary for typed writers and
        // top-level run_script. The authority outlives handler dispatch and
        // remains held until the server has validated the admitted generation
        // and projected the durable receipt. Authenticated run_script RPC
        // callbacks are re-entrant beneath their still-live parent guard;
        // no other caller can skip admission.
        let workspace_authority = match acquire_server_workspace_authority(
            &self.workspace_root,
            name,
            args,
            !matches!(
                self.execution_binding.workspace().kind,
                WorkspaceBindingKind::None
            ),
            false,
            nested_run_script_callback,
            targeted_observer,
            cancel_token,
            Duration::from_secs(120),
        )
        .await
        {
            Ok(authority) => authority,
            Err(ServerWorkspaceAuthorityError::RecursiveRunScript) => {
                return lifecycle
                    .finish(
                        name,
                        &call_id,
                        astra_tools::ToolResult::error(
                            "run_script cannot recursively start another opaque script writer"
                                .into(),
                        ),
                    )
                    .await
                    .into();
            }
            Err(ServerWorkspaceAuthorityError::Cancelled) => {
                if let Some(authority) = convergence_authority.as_deref() {
                    self.convergence_tracker.clear_authority(authority);
                }
                return lifecycle
                    .finish(
                        name,
                        &call_id,
                        astra_tools::cancelled_tool_result(name, false),
                    )
                    .await
                    .into();
            }
            Err(ServerWorkspaceAuthorityError::Unavailable(failure)) => {
                return lifecycle
                    .finish(
                        name,
                        &call_id,
                        astra_tools::workspace_lease_failure_tool_result(name, failure),
                    )
                    .await
                    .into();
            }
        };
        if cancel_token.is_some_and(CancellationToken::is_cancelled) {
            if let Some(authority) = convergence_authority.as_deref() {
                self.convergence_tracker.clear_authority(authority);
            }
            return lifecycle
                .finish(
                    name,
                    &call_id,
                    astra_tools::cancelled_tool_result(name, false),
                )
                .await
                .into();
        }

        if let Some(result) = request.policy.dispatch_deadline_rejection() {
            return lifecycle.finish(name, &call_id, result).await.into();
        }

        // The agent handler carries private execution facts through the same
        // local policy, cancellation and workspace authority boundary.
        // Keep large child-dispatch futures out of the shared local executor
        // frame: even unrelated tools reserve space for the largest match arm.
        let mut accepted_send = None;
        let mut agent_delivery = None;
        let mut result = match name {
            "agent" => {
                let context = self.agent_tool_context_snapshot();
                let outcome = Box::pin(astra_tools::tool_engine::execute_tool_with_panic_boundary(
                    name,
                    crate::server::tool_agent_runtime::execute_agent_tool(
                        &self.default_executor,
                        context.as_ref(),
                        args,
                        non_empty_identity(&request.run_id),
                        non_empty_identity(&request.tool_call_id),
                        request.policy.delegation_model_admission.as_ref(),
                    ),
                ))
                .await;
                accepted_send = outcome.accepted_send;
                agent_delivery = outcome.agent_delivery;
                outcome.result
            }
            "agent_fanout" => {
                let context = self.agent_tool_context_snapshot();
                let outcome = Box::pin(astra_tools::tool_engine::execute_tool_with_panic_boundary(
                    name,
                    crate::server::tool_agent_runtime::execute_agent_fanout_tool(
                        context.as_ref(),
                        args,
                        non_empty_identity(&request.tool_call_id),
                        request.policy.delegation_model_admission.as_ref(),
                        cancel_token,
                    ),
                ))
                .await;
                agent_delivery = outcome.agent_delivery;
                outcome.result
            }
            _ if self.tool_engine.contains(name) => {
                if let Some(result) = self
                    .tool_engine
                    .execute_invocation(
                        name,
                        self,
                        args,
                        astra_tools::tool_engine::ToolInvocationMetadata {
                            admission_deadline: request.policy.admission_deadline,
                            observation_deadline: None,
                            foreground_wait_epoch: None,
                            run_id: non_empty_identity(&request.run_id),
                            turn_chain_id: non_empty_identity(&request.turn_chain_id),
                            tool_call_id: non_empty_identity(&request.tool_call_id),
                            admission_source: request.policy.permission_grant.as_ref().map(
                                |grant| match &grant.source {
                                    crate::server::tool_execution_binding::ToolPermissionGrantSource::Policy => astra_tools::tool_engine::ToolInvocationAdmissionSource::Policy,
                                    crate::server::tool_execution_binding::ToolPermissionGrantSource::ImplicitPolicy => astra_tools::tool_engine::ToolInvocationAdmissionSource::ImplicitPolicy,
                                    crate::server::tool_execution_binding::ToolPermissionGrantSource::ParentApproval => astra_tools::tool_engine::ToolInvocationAdmissionSource::ParentApproval,
                                    crate::server::tool_execution_binding::ToolPermissionGrantSource::UserApproval => astra_tools::tool_engine::ToolInvocationAdmissionSource::UserApproval,
                                },
                            ),
                            expected_control_epoch: request.policy.expected_control_epoch,
                            command_timeout_cap_ms: None,
                            executor_permission_mode: None,
                            delegation_model_admission: request.policy.delegation_model_admission.as_ref(),
                        },
                        cancel_token,
                    )
                    .await
                {
                    result
                } else {
                    astra_tools::ToolResult::error(format!(
                        "Error: ToolEngine handler for '{name}' disappeared before execution"
                    ))
                }
            }
            // ── Unknown tool fallback ──────────────────────────────────
            _ => unknown_local_tool_result(name),
        };

        let coordination_integrity_valid = workspace_authority.coordination_integrity_valid();
        let receipt_authority_valid = workspace_authority.receipt_authority_valid();
        if nested_run_script_callback && let Some(fields) = result.metadata.as_mut() {
            // A nested tool may return output to its authenticated Python
            // caller, but only the top-level script owner can validate the
            // complete generation after direct Python and all callbacks have
            // settled.
            fields.remove("workspace_mutation_applied");
            astra_tools::workspace_observation::discard_workspace_desired_state_convergence_marker(
                fields,
            );
            fields.remove(astra_tools::workspace_observation::OBSERVED_FIELD);
            fields.remove(astra_tools::workspace_observation::SCOPE_FIELD);
            fields.remove(astra_tools::workspace_observation::RECEIPT_FIELD);
        }
        if !coordination_integrity_valid {
            astra_tools::workspace_observation::mark_workspace_observation_unsettled(
                &self.workspace_root,
            );
            if let Some(fields) = result.metadata.as_mut() {
                fields.remove("workspace_mutation_applied");
                astra_tools::workspace_observation::discard_workspace_desired_state_convergence_marker(fields);
                fields.remove(astra_tools::workspace_observation::OBSERVED_FIELD);
                fields.remove(astra_tools::workspace_observation::SCOPE_FIELD);
                fields.remove(astra_tools::workspace_observation::RECEIPT_FIELD);
                fields.remove(astra_tools::workspace_observation::OBSERVATION_RECEIPT_FIELD);
                fields.remove(astra_tools::workspace_observation::OBSERVATION_SCOPE_FIELD);
            }
            result.is_error = true;
            if !result.output.is_empty() {
                result.output.push_str("\n\n");
            }
            result.output.push_str(
                "Error: workspace binding or coordination generation changed during execution; the mutation may have applied, but no durable mutation receipt was issued. Re-bind and inspect the workspace before continuing.",
            );
            result = result.with_execution_outcome_unknown();
        }
        let desired_state = match astra_tools::workspace_observation::consume_workspace_desired_state_convergence_marker(
            &mut result.metadata,
            args,
            &self.workspace_root,
        ) {
            Ok(desired_state) => desired_state,
            Err(error) => {
                result.is_error = true;
                result.output.push_str(&format!("\n\nError: {error}; no convergence authority was issued."));
                None
            }
        };
        let direct_writer_applied = coordination_integrity_valid
            && !nested_run_script_callback
            && result
                .metadata
                .as_ref()
                .and_then(|fields| fields.get("workspace_mutation_applied"))
                .and_then(serde_json::Value::as_bool)
                == Some(true);
        if !receipt_authority_valid
            && astra_tools::workspace_observation::typed_workspace_tool_applied_bound(
                name,
                args,
                &self.workspace_root,
                result.is_error,
                direct_writer_applied,
            )
        {
            result.metadata.get_or_insert_with(Default::default).insert(
                astra_tools::workspace_observation::WRITER_APPLIED_BOUND_FIELD.to_string(),
                serde_json::Value::Bool(true),
            );
        }
        // Built-in server handlers are a separate owner path from the shared
        // DefaultToolExecutor.  Stamp the same typed workspace facts here so
        // Edge/server/local execution cannot drift in completion semantics.
        if let Some(receipt) =
            astra_tools::workspace_observation::typed_workspace_tool_receipt_for_applied(
                name,
                args,
                &self.workspace_root,
                result.is_error,
                receipt_authority_valid && direct_writer_applied,
            )
        {
            result
                .metadata
                .get_or_insert_with(Default::default)
                .extend(receipt);
        }
        match astra_tools::workspace_observation::project_typed_workspace_convergence(
            &self.convergence_tracker,
            convergence_authority.as_deref(),
            name,
            args,
            &self.workspace_root,
            result.is_error,
            desired_state.as_ref(),
            receipt_authority_valid && !nested_run_script_callback,
            targeted_observer,
            receipt_authority_valid
                && matches!(
                    &workspace_authority,
                    ServerWorkspaceAuthority::BoundWorkspace(_)
                ),
        ) {
            Ok(projection) => {
                if let Some(receipt) = projection.convergence_receipt {
                    result
                        .metadata
                        .get_or_insert_with(Default::default)
                        .extend(receipt);
                }
                if let Some(receipt) = projection.observation_receipt {
                    result
                        .metadata
                        .get_or_insert_with(Default::default)
                        .extend(receipt);
                }
            }
            Err(error) => {
                result.is_error = true;
                result.output.push_str(&format!(
                    "\n\nError: {error}; no completion receipt was issued. Retry inside the active turn after cancelling or finishing abandoned work."
                ));
            }
        }
        // Receipt projection is the final operation authorized by these
        // guards. Release before asynchronous lifecycle persistence so an
        // unrelated caller is not held behind database or UI latency.
        drop(workspace_authority);
        crate::server::tool_local_transport::RuntimeToolExecutionResult {
            result: lifecycle.finish(name, &call_id, result).await,
            accepted_send,
            agent_delivery,
        }
    }

    async fn run_local_tool_preflight(&self, name: &str, args: &Value) -> LocalToolPreflight {
        if let LocalToolPreflight::ShortCircuit(result) = validate_local_tool_arguments(name, args)
        {
            return LocalToolPreflight::ShortCircuit(result);
        }
        if let Some(result) = self.executor_readiness_preflight_result(name, args) {
            return LocalToolPreflight::ShortCircuit(result);
        }

        let plan_mode_authoring_active = if is_plan_mode_blocked_tool(name, args) {
            let Some(active) = self.plan_mode_for_write().await else {
                return LocalToolPreflight::ShortCircuit(plan_mode_unavailable_tool_result());
            };
            active
        } else {
            false
        };
        run_local_tool_policy_preflight(
            LocalToolPreflightContext {
                session_id: &self.session_id,
                workspace_root: &self.workspace_root,
                workspace_binding: self.execution_binding.workspace(),
                approval_gate: self.approval_gate.as_deref(),
                plan_mode_authoring_active,
            },
            name,
            args,
        )
        .await
    }

    pub(super) async fn server_ask_user(&self, args: &Value) -> astra_tools::ToolResult {
        execute_ask_user(
            AskUserExecutionContext {
                user_id: &self.user_id,
                session_id: &self.session_id,
                gate: self.ask_user_gate.as_deref(),
                progress_callback: self.progress_callback.as_deref(),
                auxiliary_event_writer: self.auxiliary_event_writer.as_deref(),
            },
            args,
        )
        .await
    }

    /// Set the current turn index for journal entries.
    pub fn set_turn_index(&self, idx: u32) {
        self.journal_turn_index.store(idx, Ordering::Release);
    }

    /// Reset aggregate output counter at the start of a new turn.
    pub fn reset_aggregate_output(&self) {
        self.aggregate_output_bytes.store(0, Ordering::Relaxed);
    }

    /// Get the workspace root path.
    pub fn workspace_root(&self) -> &Path {
        &self.workspace_root
    }

    // ────────────────────────────────────────────────────────────────────────
    // Plan-mode gating and tools
    // ────────────────────────────────────────────────────────────────────────

    /// Returns true when this session has an active plan that is still being
    /// authored (`planning` / `refining` / plan-only chat). Returns false when
    /// there is no plan, the plan is executing/completed/failed, or when no
    /// plan repository has been wired.
    ///
    // ────────────────────────────────────────────────────────────────────────
    // Shell operations (sandboxed)
    // ────────────────────────────────────────────────────────────────────────

    async fn server_bash(
        &self,
        args: &Value,
        invocation: astra_tools::tool_engine::ToolInvocationMetadata<'_>,
        cancel_token: Option<&tokio_util::sync::CancellationToken>,
    ) -> astra_tools::ToolResult {
        let source_scope = self.server_source_preimage_scope(invocation);
        execute_server_bash(
            &self.sandbox_policy,
            &self.workspace_root,
            self.execution_binding.workspace(),
            source_scope.as_deref(),
            args,
            cancel_token,
        )
        .await
    }

    fn server_source_preimage_scope(
        &self,
        invocation: astra_tools::tool_engine::ToolInvocationMetadata<'_>,
    ) -> Option<String> {
        let user = non_empty_identity(&self.user_id)?;
        let session = non_empty_identity(&self.session_id)?;
        let run = invocation.run_id.and_then(non_empty_identity)?;
        let turn = invocation.turn_chain_id.and_then(non_empty_identity)?;
        let call = invocation.tool_call_id.and_then(non_empty_identity)?;
        Some(format!(
            "server:{user}:session:{session}:run:{run}:turn:{turn}:call:{call}"
        ))
    }

    pub(super) fn server_source_preimage_owner_scope(&self) -> Option<String> {
        let user = non_empty_identity(&self.user_id)?;
        let session = non_empty_identity(&self.session_id)?;
        Some(format!("server:{user}:session:{session}"))
    }
}

fn non_empty_identity(value: &str) -> Option<&str> {
    (!value.trim().is_empty()).then_some(value)
}

fn dedupe_tool_schema_pool(pool: &mut Vec<Value>) {
    let mut seen = HashSet::new();
    let mut deduped = Vec::with_capacity(pool.len());
    for schema in std::mem::take(pool) {
        let Some(name) = tool_schema_name(&schema) else {
            continue;
        };
        if seen.insert(name.to_string()) {
            deduped.push(schema);
        }
    }
    *pool = deduped;
}

fn remove_prompt_schema_conflicts(pool: &mut Vec<Value>) {
    let conflicts = prompt_schema_conflicting_tool_names(pool);
    if conflicts.is_empty() {
        return;
    }
    pool.retain(|schema| tool_schema_name(schema).is_none_or(|name| !conflicts.contains(name)));
}

fn admission_hidden_reason_to_denial(
    reason: Option<ToolHiddenReason>,
) -> Option<RuntimeEnvironmentDenial> {
    match reason? {
        ToolHiddenReason::UnknownTool => Some(RuntimeEnvironmentDenial::UnknownTool),
        ToolHiddenReason::NoProvider => Some(RuntimeEnvironmentDenial::ProviderUnavailable(
            "no capacity provider declares this tool for the current binding".to_string(),
        )),
        ToolHiddenReason::ProviderUnavailable => {
            Some(RuntimeEnvironmentDenial::ProviderUnavailable(
                "the selected capacity provider is not ready for this binding".to_string(),
            ))
        }
        ToolHiddenReason::RuntimeSurfaceDenied => {
            Some(RuntimeEnvironmentDenial::RuntimeSurfaceDenied(
                "runtime surface denies this tool for the selected provider binding".to_string(),
            ))
        }
        ToolHiddenReason::SchemaConflict => Some(RuntimeEnvironmentDenial::SchemaConflict(
            "conflicting tool schemas for this name".to_string(),
        )),
        ToolHiddenReason::ProviderRouteMismatch => {
            Some(RuntimeEnvironmentDenial::ProviderRouteMismatch(
                "no capacity provider matches the selected execution route".to_string(),
            ))
        }
        ToolHiddenReason::UnsupportedRoute => Some(RuntimeEnvironmentDenial::UnsupportedRoute(
            "tool has no supported execution route for the current binding".to_string(),
        )),
        ToolHiddenReason::DisabledOffer => Some(RuntimeEnvironmentDenial::PolicyDenied(
            "tool offer disabled by policy".to_string(),
        )),
        ToolHiddenReason::ProviderToolNotAllowed => Some(RuntimeEnvironmentDenial::PolicyDenied(
            "tool not allowed for selected provider".to_string(),
        )),
    }
}

fn runtime_environment_denial_ux(
    denial: &RuntimeEnvironmentDenial,
) -> (&'static str, &'static str, &'static str, bool) {
    match denial {
        RuntimeEnvironmentDenial::UnknownTool => (
            "unknown_tool",
            "Use a tool that is advertised in the current turn surface.",
            "refresh_tool_surface",
            false,
        ),
        RuntimeEnvironmentDenial::ProviderUnavailable(_) => (
            "provider_unavailable",
            "Reconnect the selected provider, choose a different execution environment, or enable an explicit fallback policy.",
            "reconnect_or_rebind_provider",
            true,
        ),
        RuntimeEnvironmentDenial::SchemaConflict(_) => (
            "schema_conflict",
            "Refresh the tool surface or choose a provider set with a single schema for this tool.",
            "refresh_tool_surface",
            true,
        ),
        RuntimeEnvironmentDenial::ProviderRouteMismatch(_) => (
            "provider_route_mismatch",
            "Choose the provider that owns this tool route or refresh the current tool surface.",
            "rebind_provider_for_route",
            true,
        ),
        RuntimeEnvironmentDenial::UnsupportedRoute(_) => (
            "unsupported_route",
            "Choose an execution environment that supports this tool route.",
            "bind_supported_route",
            true,
        ),
        RuntimeEnvironmentDenial::ExecutorUnavailable(_) => (
            "executor_unavailable",
            "Choose an execution environment that can run this tool.",
            "bind_executor",
            true,
        ),
        RuntimeEnvironmentDenial::WorkspaceUnavailable(_) => (
            "workspace_unavailable",
            "Select or reconnect a workspace that grants this tool's required authority.",
            "bind_workspace",
            true,
        ),
        RuntimeEnvironmentDenial::RuntimeCapabilityMissing(_) => (
            "runtime_capability_missing",
            "Choose a runtime provider that supplies this capability.",
            "bind_runtime_capability",
            true,
        ),
        RuntimeEnvironmentDenial::RuntimeSurfaceDenied(_) => (
            "runtime_surface_denied",
            "Choose a read-write workspace/runtime, adjust policy, or ask the agent to continue without this mutation.",
            "change_policy_or_workspace_authority",
            true,
        ),

        RuntimeEnvironmentDenial::PolicyDenied(_) => (
            "policy_denied",
            "Adjust policy or choose an allowed action.",
            "change_policy",
            true,
        ),
    }
}

#[cfg(test)]
mod runtime_environment_denial_tests {
    use super::*;

    #[test]
    fn admission_hidden_reasons_keep_precise_denial_evidence() {
        let cases = [
            (ToolHiddenReason::UnknownTool, "unknown_tool"),
            (ToolHiddenReason::NoProvider, "provider_unavailable"),
            (
                ToolHiddenReason::ProviderUnavailable,
                "provider_unavailable",
            ),
            (
                ToolHiddenReason::RuntimeSurfaceDenied,
                "runtime_surface_denied",
            ),
            (ToolHiddenReason::SchemaConflict, "schema_conflict"),
            (
                ToolHiddenReason::ProviderRouteMismatch,
                "provider_route_mismatch",
            ),
            (ToolHiddenReason::UnsupportedRoute, "unsupported_route"),
            (ToolHiddenReason::DisabledOffer, "policy_denied"),
            (ToolHiddenReason::ProviderToolNotAllowed, "policy_denied"),
        ];

        for (hidden_reason, expected_reason_kind) in cases {
            let denial = admission_hidden_reason_to_denial(Some(hidden_reason))
                .expect("hidden reason should map to a denial");

            let (reason_kind, _, _, _) = runtime_environment_denial_ux(&denial);
            assert_eq!(reason_kind, expected_reason_kind);
            assert_ne!(reason_kind, "executor_unavailable");
        }
    }

    #[test]
    fn unavailable_reasons_round_trip_through_denial_evidence() {
        let cases = [
            (
                astra_runtime_env::ToolUnavailableReason::UnknownTool,
                "unknown_tool",
            ),
            (
                astra_runtime_env::ToolUnavailableReason::ExecutorUnavailable(
                    "executor offline".to_string(),
                ),
                "executor_unavailable",
            ),
            (
                astra_runtime_env::ToolUnavailableReason::WorkspaceUnavailable(
                    "workspace missing".to_string(),
                ),
                "workspace_unavailable",
            ),
            (
                astra_runtime_env::ToolUnavailableReason::RuntimeCapabilityMissing(
                    "filesystem_write".to_string(),
                ),
                "runtime_capability_missing",
            ),
            (
                astra_runtime_env::ToolUnavailableReason::PolicyDenied(
                    "filesystem_write".to_string(),
                ),
                "policy_denied",
            ),
        ];

        for (unavailable_reason, expected_reason_kind) in cases {
            let denial =
                RuntimeEnvironmentDenial::from_unavailable_reason(unavailable_reason.clone());
            assert_eq!(denial.unavailable_reason(), unavailable_reason);

            let (reason_kind, _, _, _) = runtime_environment_denial_ux(&denial);
            assert_eq!(reason_kind, expected_reason_kind);
        }
    }
}

// ─── ToolExecutor trait implementation ────────────────────────────────────────
//
// This allows RuntimeToolExecutor to be used polymorphically wherever
// `dyn ToolExecutor` (or `impl ToolExecutor`) is required, e.g. in
// shared pipeline code that doesn't know whether it runs on the server
// or on an edge/CLI client.

#[async_trait]
impl ServerLocalToolTransport<crate::server::tool_local_transport::RuntimeToolExecutionResult>
    for RuntimeToolExecutor
{
    async fn execute_server_local_tool(
        &self,
        request: &ToolExecutionRequest,
        cancel_token: Option<&CancellationToken>,
    ) -> crate::server::tool_local_transport::RuntimeToolExecutionResult {
        if request.tool_name == "tool_search" {
            // Source discovery only reads provider contracts. Dropping this
            // future on cancellation releases its resolution guard and permit;
            // it cannot abandon an effectful invocation or workspace writer.
            let result = match cancel_token {
                Some(token) => tokio::select! {
                    biased;
                    _ = token.cancelled() => Some(astra_tools::cancelled_tool_result(&request.tool_name, false)),
                    result = self.execute_source_tool_search(request) => result,
                },
                None => self.execute_source_tool_search(request).await,
            };
            if let Some(result) = result {
                return result.into();
            }
        }
        if astra_runtime_env::is_mcp_namespaced_tool_name(&request.tool_name) {
            if let Some(result) =
                self.executor_readiness_preflight_result(&request.tool_name, &request.args)
            {
                return result.into();
            }
            let workspace_bound = !matches!(
                self.execution_binding.workspace().kind,
                WorkspaceBindingKind::None
            );
            let source_selection = self
                .capability_source
                .as_ref()
                .is_some_and(|source| source.owns_materialized(&request.tool_name));
            let prepared = if self
                .agent_binding_mcp
                .as_ref()
                .is_some_and(|binding| binding.owns_public_tool_name(&request.tool_name))
                || source_selection
            {
                None
            } else if let Some(manager) = &self.mcp_manager {
                match manager
                    .read()
                    .await
                    .prepare_tool_call_by_mcp_name(&request.tool_name)
                {
                    Ok(prepared) => Some(prepared),
                    Err(error) => {
                        return astra_tools::ToolResult::error(format!(
                            "Error: MCP tool '{}' cannot be prepared: {error}",
                            request.tool_name
                        ))
                        .into();
                    }
                }
            } else {
                None
            };
            let mcp_effect = if source_selection {
                // Lazy selections share the canonical descriptor policy, not
                // the initial binding inventory's public-name effect map.
                self.provider_policy_index
                    .read()
                    .ok()
                    .and_then(|index| {
                        index
                            .resolve(&request.tool_name)
                            .map(|policy| policy.effect)
                    })
                    .unwrap_or(ResolvedToolEffect::Unknown)
            } else if let Some(agent_binding_mcp) = &self.agent_binding_mcp
                && agent_binding_mcp.owns_public_tool_name(&request.tool_name)
            {
                agent_binding_mcp
                    .workspace_effect_for_public_name(&request.tool_name)
                    .unwrap_or(ResolvedToolEffect::Unknown)
            } else {
                prepared
                    .as_ref()
                    .map(|prepared| prepared.policy().effect)
                    .unwrap_or(ResolvedToolEffect::Unknown)
            };
            if workspace_bound && mcp_effect == ResolvedToolEffect::Unknown {
                return astra_tools::mcp_workspace_effect_undeclared_tool_result(
                    &request.tool_name,
                )
                .into();
            }
            let workspace_authority = match acquire_server_workspace_authority(
                &self.workspace_root,
                &request.tool_name,
                &request.args,
                workspace_bound,
                mcp_effect == ResolvedToolEffect::Mutating,
                false,
                false,
                cancel_token,
                Duration::from_secs(120),
            )
            .await
            {
                Ok(authority) => authority,
                Err(ServerWorkspaceAuthorityError::Cancelled) => {
                    return astra_tools::cancelled_tool_result(&request.tool_name, false).into();
                }
                Err(ServerWorkspaceAuthorityError::Unavailable(failure)) => {
                    return astra_tools::workspace_lease_failure_tool_result(
                        &request.tool_name,
                        failure,
                    )
                    .into();
                }
                Err(ServerWorkspaceAuthorityError::RecursiveRunScript) => unreachable!(),
            };
            let result = self
                .execute_mcp_tool(
                    request,
                    prepared.as_ref(),
                    cancel_token,
                    mcp_effect != ResolvedToolEffect::ReadOnly,
                )
                .await;
            let result = finalize_mcp_workspace_effect(
                &self.workspace_root,
                &request.tool_name,
                mcp_effect,
                workspace_bound,
                &workspace_authority,
                result,
            );
            drop(workspace_authority);
            return result.into();
        }
        self.execute_local_with_metadata(request, cancel_token)
            .await
    }
}

#[async_trait]
impl ToolExecutor for RuntimeToolExecutor {
    async fn execute(&self, name: &str, args: &Value) -> astra_tools::ToolResult {
        // Delegate to the concrete method that already returns ToolResult.
        RuntimeToolExecutor::execute_with_metadata(self, name, args).await
    }

    async fn execute_with_cancel(
        &self,
        name: &str,
        args: &Value,
        cancel_token: Option<&CancellationToken>,
    ) -> astra_tools::ToolResult {
        // Nested run_script RPC calls must stay on the runtime's route-aware
        // cancellation path. The trait default races and drops the future,
        // which can abandon a server Bash/run_script owner before its
        // post-execution cleanup and workspace receipt settle.
        let request = self.tool_execution_request(name, args);
        self.execute_request_with_metadata_and_cancel(request, cancel_token)
            .await
    }

    fn tool_schemas(&self) -> Vec<Value> {
        self.capability_filtered_server_tool_schemas()
            .into_iter()
            .filter(|schema| {
                !schema["function"]["name"].as_str().is_some_and(
                    crate::server::tool_route_selection::is_intercepted_turn_pipeline_tool,
                )
            })
            .collect()
    }

    fn project_root(&self) -> &Path {
        &self.workspace_root
    }

    fn workspace_root(&self) -> PathBuf {
        self.workspace_root.clone()
    }

    async fn execute_with_metadata(&self, name: &str, args: &Value) -> astra_tools::ToolResult {
        // Explicitly delegate to the inherent method (not the default trait impl).
        RuntimeToolExecutor::execute_with_metadata(self, name, args).await
    }
}

#[cfg(test)]
fn tool_result_from_mcp_tool_call_result(result: McpToolCallResult) -> astra_tools::ToolResult {
    tool_result_from_provider_outcome(result.into_provider_outcome())
}

fn capability_source_error_result(
    error: super::capability_source::SourceError,
) -> astra_tools::ToolResult {
    let reason = error.to_string();
    let mut result = astra_tools::ToolResult::error(json!({"status": "failed", "reason": reason,
        "message": "This capability could not be loaded. Discover and select an available capability before calling it."}).to_string());
    result.metadata = Some(Map::from_iter([
        (
            "error_kind".to_string(),
            Value::String("tool_binding".to_string()),
        ),
        ("reason".to_string(), Value::String(reason)),
        ("side_effects_maybe".to_string(), Value::Bool(false)),
        ("retryable".to_string(), Value::Bool(false)),
    ]));
    result
}

fn capability_source_tool_search_error_result(
    error: super::capability_source::SourceError,
) -> astra_tools::ToolResult {
    astra_tools::ToolResult::error(
        json!({"mode":"error","status":"failed","error":error.to_string()}).to_string(),
    )
}

fn mark_mcp_call_dispatched(mut result: astra_tools::ToolResult) -> astra_tools::ToolResult {
    result
        .metadata
        .get_or_insert_with(Map::new)
        .insert("mcp_call_dispatched".to_string(), Value::Bool(true));
    result
}

fn mcp_cancelled_tool_result(name: &str, prior_dispatch: bool) -> astra_tools::ToolResult {
    let result = astra_tools::cancelled_tool_result(name, prior_dispatch);
    if prior_dispatch {
        mark_mcp_call_dispatched(result.with_execution_outcome_unknown())
    } else {
        result
    }
}

fn mcp_interaction_error_result(message: String) -> astra_tools::ToolResult {
    mark_mcp_call_dispatched(
        astra_tools::ToolResult::error(message).with_execution_outcome_unknown(),
    )
}

fn finalize_mcp_workspace_effect(
    workspace_root: &Path,
    name: &str,
    effect: ResolvedToolEffect,
    workspace_bound: bool,
    workspace_authority: &ServerWorkspaceAuthority,
    result: astra_tools::ToolResult,
) -> astra_tools::ToolResult {
    // Remote-only MCP calls have no local workspace ownership to settle. A
    // provider may mutate its own remote state without returning the local
    // workspace marker; requiring that marker here would turn a valid remote
    // success into a false local uncertainty.
    if !workspace_bound || effect != ResolvedToolEffect::Mutating {
        return result;
    }
    let dispatched = result
        .metadata
        .as_ref()
        .and_then(|fields| fields.get("mcp_call_dispatched"))
        .and_then(Value::as_bool)
        == Some(true);
    if !dispatched {
        return result;
    }
    if !workspace_authority.coordination_integrity_valid() {
        astra_tools::workspace_observation::mark_workspace_observation_unsettled(workspace_root);
        return astra_tools::workspace_effect_unsettled_tool_result(name, result);
    }
    // MCP providers need not manufacture Astra workspace receipts. A received
    // response is their result; dispatch loss is marked unknown at its source.
    result
}

fn tool_result_from_provider_outcome(outcome: ProviderCallOutcome) -> astra_tools::ToolResult {
    let (payload, is_error) = match outcome {
        ProviderCallOutcome::Success(payload) => (payload, false),
        ProviderCallOutcome::ToolFailure(payload) => (payload, true),
        ProviderCallOutcome::Rejected(rejection) => {
            let mut result = astra_tools::ToolResult::error(rejection.message);
            result.metadata = Some(Map::from_iter([(
                "providerRejection".to_string(),
                json!({
                    "code": rejection.code,
                    "retryable": rejection.retryable,
                }),
            )]));
            return result;
        }
        ProviderCallOutcome::InteractionRequired(_) => {
            return astra_tools::ToolResult::error(
                "Provider interaction escaped the runtime interaction gate.".to_string(),
            );
        }
    };
    tool_result_from_provider_payload(payload, is_error)
}

fn mcp_call_error_result(
    message: String,
    outcome_unknown: bool,
    timed_out: bool,
    json_rpc_code: Option<i64>,
    may_have_effects: bool,
) -> astra_tools::ToolResult {
    let side_effects_maybe = outcome_unknown || (json_rpc_code.is_some() && may_have_effects);
    let kind = if timed_out {
        astra_core::ErrorKind::ToolTimeout
    } else if let Some(code) = json_rpc_code {
        astra_mcp::json_rpc_error_kind(code)
    } else {
        astra_core::ErrorKind::StreamTransport
    };
    let mut result = astra_tools::ToolResult::error(message);
    result.metadata = Some(Map::from_iter([
        ("status".to_string(), Value::String("failed".to_string())),
        (
            "error_kind".to_string(),
            Value::String(kind.as_str().to_string()),
        ),
        (
            "side_effects_maybe".to_string(),
            Value::Bool(side_effects_maybe),
        ),
        (
            "retryable".to_string(),
            Value::Bool(!side_effects_maybe && kind.is_retryable()),
        ),
    ]));
    if let Some(code) = json_rpc_code {
        result
            .metadata
            .get_or_insert_default()
            .insert("mcp_rpc_error".to_string(), json!({"code": code}));
    }
    if outcome_unknown {
        result.with_execution_outcome_unknown()
    } else {
        result
    }
}

fn durable_result_persistence_failure(
    identity: &astra_turn_types::ToolInvocationIdentity,
    acknowledged_result: &astra_tools::ToolResult,
    reason: &'static str,
) -> astra_tools::ToolResult {
    let mut result = astra_tools::ToolResult::error(
        serde_json::json!({
            "status": "failed",
            "error": "tool execution completed but its durable result evidence could not be persisted",
            "reason": reason,
            "invocationId": identity.invocation_id,
        })
        .to_string(),
    );
    result.metadata = Some(Map::from_iter([
        (
            "error_kind".to_string(),
            Value::String("durable_result_persistence".to_string()),
        ),
        ("retryable".to_string(), Value::Bool(false)),
        ("side_effects_maybe".to_string(), Value::Bool(false)),
        (
            "provider_outcome_acknowledged".to_string(),
            Value::Bool(true),
        ),
        (
            "provider_result_was_error".to_string(),
            Value::Bool(acknowledged_result.is_error),
        ),
        ("durable_result_complete".to_string(), Value::Bool(false)),
    ]));
    result
}

fn tool_result_from_provider_payload(
    payload: ProviderCallPayload,
    is_error: bool,
) -> astra_tools::ToolResult {
    let workspace_effect_settled =
        astra_mcp::workspace_effect_is_settled(payload.protocol_metadata.as_ref());
    let mut tool_result = if is_error {
        astra_tools::ToolResult::error(payload.text)
    } else {
        astra_tools::ToolResult::text(payload.text)
    };
    if let Some(structured_content) = payload.structured_content {
        tool_result
            .metadata
            .get_or_insert_with(Map::new)
            .insert("structuredContent".to_string(), structured_content);
    }
    if payload.structured_content_truncated {
        tool_result
            .metadata
            .get_or_insert_with(Map::new)
            .insert("structuredContentTruncated".to_string(), Value::Bool(true));
    }
    if let Some(protocol_metadata) = payload.protocol_metadata {
        let encoded = protocol_metadata.to_string().into_bytes();
        let metadata = tool_result.metadata.get_or_insert_with(Map::new);
        metadata.insert(
            "providerProtocolMetadataSummary".to_string(),
            json!({
                "contentHash": format!("{:x}", Sha256::digest(&encoded)),
                "originalBytes": encoded.len(),
                "rawProjected": false,
            }),
        );
        metadata.insert(
            "workspace_effect_settled".to_string(),
            Value::Bool(workspace_effect_settled),
        );
        if let Some(acknowledgement) = protocol_metadata
            .get(astra_turn_types::SEMANTIC_READ_CONDITION_ACK_METADATA_KEY)
            .cloned()
            .and_then(|value| {
                serde_json::from_value::<astra_turn_types::SemanticReadConditionAck>(value).ok()
            })
        {
            metadata.insert(
                astra_turn_types::SEMANTIC_READ_CONDITION_ACK_METADATA_KEY.to_string(),
                serde_json::to_value(acknowledgement)
                    .expect("semantic read acknowledgement must serialize"),
            );
        }
    }
    tool_result
}

#[cfg(test)]
#[allow(dead_code, unused_imports, clippy::empty_line_after_doc_comments)]
pub(crate) mod tests {
    #[tokio::test]
    async fn removed_repository_tools_have_no_server_handler() {
        let (executor, _dir) = test_executor();
        for name in ["git", "github"] {
            assert!(!executor.tool_engine.contains(name));
            let result = executor
                .execute_with_metadata(
                    name,
                    &json!({"action":"create_issue", "title":"must not run"}),
                )
                .await;
            assert!(result.is_error, "{name}: {result:?}");
        }
    }

    use std::ffi::OsString;
    use std::path::Path;
    use std::sync::atomic::AtomicUsize;
    use std::sync::{Mutex as StdMutex, MutexGuard, OnceLock};

    use super::*;
    use crate::server::tool_execution_result::agent_tool_result_from_output;
    use crate::server::tool_transport::{ExecutorStatus, ToolTransportKind};
    use crate::tool_sandbox::extract_local_workspace_path_mentions;
    use astra_plan::PlanRepository;
    use astra_tools::{
        AskUserAnnotation, AskUserAnswers, AskUserDecision, AskUserGate, AskUserPrompt,
        AskUserQuestionAnswer,
    };
    use async_trait::async_trait;
    use serde_json::json;
    use tempfile::TempDir;

    use crate::server::tool_workspace_path_guard::{
        server_sandbox_local_path_mismatch, server_sandbox_tool_path_mismatch,
    };

    struct UnavailableMemoryPort;

    #[async_trait]
    impl astra_memoria::MemoriaPort for UnavailableMemoryPort {
        async fn resolve_tool_transport(
            &self,
            _write: bool,
        ) -> Result<Option<astra_memoria::MemoriaToolTransport>, String> {
            Err("memory access is not enabled".into())
        }

        async fn retrieve_ext(
            &self,
            _query: &str,
            _session_id: Option<&str>,
            _top_k: usize,
            _filter_session: bool,
        ) -> Result<Vec<astra_memoria::MemoriaMemory>, astra_memoria::MemoriaOperationError>
        {
            unreachable!()
        }
    }

    #[test]
    fn guidance_dispatch_error_maps_to_typed_supersession() {
        let identity = astra_turn_types::ToolInvocationIdentity::new(
            "user",
            "session",
            "run",
            "turn",
            "call-guided",
        )
        .unwrap();
        let error = crate::server::tool_invocation_runtime::RuntimeInvocationLedgerError::from(
            astra_services::tool_invocation_ledger::ToolInvocationLedgerStoreError::ActionSuperseded {
                identity: Box::new(identity),
                user_intent_event_index: 7,
            },
        );

        assert_eq!(
            dispatch_control_for_invocation_error(&error),
            RuntimeToolDispatchControl::Superseded {
                user_intent_event_index: 7,
            }
        );
    }

    #[test]
    fn non_superseding_authority_error_fails_closed_without_applying_guidance() {
        let identity = astra_turn_types::ToolInvocationIdentity::new(
            "user",
            "session",
            "run",
            "turn",
            "call-already-started",
        )
        .unwrap();
        let error = crate::server::tool_invocation_runtime::RuntimeInvocationLedgerError::from(
            astra_services::tool_invocation_ledger::ToolInvocationLedgerStoreError::ActionAlreadyStarted {
                identity: Box::new(identity),
                event_index: 3,
            },
        );

        assert!(matches!(
            dispatch_control_for_invocation_error(&error),
            RuntimeToolDispatchControl::FailedClosed { reason }
                if reason.contains("already has a durable admission")
        ));
    }

    #[test]
    fn unresolved_replayed_predecessor_fails_closed_serial_dispatch() {
        for state in ["dispatched", "outcome_unknown"] {
            let mut result = astra_tools::ToolResult::error("unresolved predecessor".to_string());
            result.metadata = Some(Map::from_iter([(
                "durable_invocation_state".to_string(),
                Value::String(state.to_string()),
            )]));
            assert!(matches!(
                dispatch_control_for_replayed_result(&result),
                RuntimeToolDispatchControl::FailedClosed { reason }
                    if reason.contains(state)
            ));
        }

        let mut settled = astra_tools::ToolResult::text("settled".to_string());
        settled.metadata = Some(Map::from_iter([(
            "durable_invocation_state".to_string(),
            Value::String("succeeded".to_string()),
        )]));
        assert_eq!(
            dispatch_control_for_replayed_result(&settled),
            RuntimeToolDispatchControl::Continue
        );
        let mut changed = astra_tools::ToolResult::error("Permission mode changed".into());
        changed.metadata = Some(Map::from_iter([(
            "tool_invocation_completion_source".to_string(),
            Value::String("permission_mode_changed".to_string()),
        )]));
        assert!(matches!(
            dispatch_control_for_replayed_result(&changed),
            RuntimeToolDispatchControl::FailedClosed { .. }
        ));
    }

    #[test]
    fn unexpected_dispatch_ledger_error_also_fails_closed() {
        let error =
            crate::server::tool_invocation_runtime::RuntimeInvocationLedgerError::InvalidRecord(
                "corrupt dispatch state".to_string(),
            );

        assert!(matches!(
            dispatch_control_for_invocation_error(&error),
            RuntimeToolDispatchControl::FailedClosed { reason }
                if reason.contains("corrupt dispatch state")
        ));
    }

    fn assert_tool_invalid_args(result: &astra_tools::ToolResult) {
        assert!(result.is_error, "{result:?}");
        let metadata = result
            .metadata
            .as_ref()
            .expect("typed argument failure must carry metadata");
        assert_eq!(
            metadata.get("error_kind").and_then(Value::as_str),
            Some(astra_core::ErrorKind::ToolInvalidArgs.as_str()),
            "{result:?}"
        );
        assert_eq!(
            metadata
                .get("recovery_evidence")
                .and_then(|evidence| evidence.get("cause"))
                .and_then(Value::as_str),
            Some("invalid_arguments"),
            "{result:?}"
        );
    }

    #[tokio::test]
    async fn dynamic_provider_arguments_fail_before_durable_admission() {
        use crate::server::tool_execution_binding::{
            ToolPermissionGrantSnapshot, ToolPermissionGrantSource,
        };

        let (mut exec, dir) = test_executor();
        exec.set_execution_bindings(
            WorkspaceBinding::edge_workspace(
                "CLI workspace",
                dir.path().display().to_string(),
                WorkspaceAuthority::ReadWrite,
            ),
            ExecutorBinding::edge_agent(
                "edge-process-42",
                "CLI workspace",
                ToolTransportKind::EdgeLedger,
                ExecutorStatus::Online,
            ),
        );
        exec.set_current_edge_provider_schemas(&[json!({
            "type": "function",
            "function": {
                "name": "mcp__weather__forecast",
                "description": "Get a forecast",
                "parameters": {
                    "type": "object",
                    "properties": {"city": {"type": "string"}},
                    "required": ["city"]
                }
            }
        })]);
        let grant = ToolPermissionGrantSnapshot {
            source: ToolPermissionGrantSource::ImplicitPolicy,
            reason: None,
            updates_hash: None,

            approved_bash_write: None,
        };

        let outcome = exec
            .execute_invocation_before_governance(
                "run-invalid-provider",
                "turn-invalid-provider",
                "call-invalid-provider",
                "mcp__weather__forecast",
                &json!({"city": 42}),
                None,
                Some(&grant),
                None,
                None,
                None,
                false,
                None,
                None,
            )
            .await;

        assert_tool_invalid_args(&outcome.result);
        assert!(outcome.pending.is_none());
        assert_eq!(
            outcome.dispatch_control,
            RuntimeToolDispatchControl::Continue
        );
    }

    #[derive(Clone)]
    struct ProjectionWriteBarrier {
        entered: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
        completed: Arc<tokio::sync::Notify>,
    }

    #[derive(Default)]
    struct RecordingResultArtifactStore {
        seen: StdMutex<Option<astra_services::SessionArtifactJsonRecord>>,
        fail_persist: bool,
        persist_barrier: StdMutex<Option<ProjectionWriteBarrier>>,
        projection_barrier: StdMutex<Option<ProjectionWriteBarrier>>,
    }

    impl RecordingResultArtifactStore {
        fn stored(
            record: astra_services::SessionArtifactJsonRecord,
        ) -> astra_services::StoredSessionArtifact {
            astra_services::StoredSessionArtifact {
                artifact_id: record.artifact_id.clone(),
                session_id: record.session_id,
                user_id: record.user_id,
                artifact_kind: record.artifact_kind,
                source: record.source,
                turn: record.turn,
                round: record.round,
                content: record.content,
                metadata: record.metadata,
                retention_policy: Some("default".to_string()),
                retention_until: None,
                status: Some("active".to_string()),
                referenced_by_citation_count: 0,
                referenced_by_durable_count: 0,
                created_at: None,
            }
        }

        fn block_next_workspace_projection(&self, barrier: ProjectionWriteBarrier) {
            *self.projection_barrier.lock().unwrap() = Some(barrier);
        }

        fn block_next_persist(&self, barrier: ProjectionWriteBarrier) {
            *self.persist_barrier.lock().unwrap() = Some(barrier);
        }
    }

    #[async_trait]
    impl SessionArtifactJsonStore for RecordingResultArtifactStore {
        async fn persist_json_artifact(
            &self,
            mut record: astra_services::SessionArtifactJsonRecord,
        ) -> Result<astra_services::StoredSessionArtifact, astra_services::SessionArtifactStoreError>
        {
            tokio::task::yield_now().await;
            let barrier = self.persist_barrier.lock().unwrap().take();
            if let Some(barrier) = &barrier {
                barrier.entered.notify_one();
                barrier.release.notified().await;
            }
            if self.fail_persist {
                return Err(
                    astra_services::SessionArtifactStoreError::InvalidArtifactId(
                        "injected artifact failure".to_string(),
                    ),
                );
            }
            if record.artifact_id.trim().is_empty() {
                record.artifact_id = "artifact-result-1".to_string();
            }
            *self.seen.lock().unwrap() = Some(record.clone());
            Ok(Self::stored(record))
        }

        async fn upsert_json_artifact_projection(
            &self,
            record: astra_services::SessionArtifactJsonRecord,
        ) -> Result<astra_services::StoredSessionArtifact, astra_services::SessionArtifactStoreError>
        {
            self.persist_json_artifact(record).await
        }

        async fn upsert_monotonic_workspace_projection(
            &self,
            record: astra_services::SessionArtifactJsonRecord,
            projection_revision: u64,
        ) -> Result<astra_services::StoredSessionArtifact, astra_services::SessionArtifactStoreError>
        {
            tokio::task::yield_now().await;
            let barrier = self.projection_barrier.lock().unwrap().take();
            if let Some(barrier) = &barrier {
                barrier.entered.notify_one();
                barrier.release.notified().await;
            }
            if self.fail_persist {
                return Err(
                    astra_services::SessionArtifactStoreError::InvalidArtifactId(
                        "injected artifact failure".to_string(),
                    ),
                );
            }
            let mut seen = self.seen.lock().unwrap();
            if let Some(current) = seen.as_ref() {
                let revision = current.content["projection_revision"].as_u64().unwrap();
                if revision > projection_revision {
                    return Ok(Self::stored(current.clone()));
                }
                if revision == projection_revision && current.content != record.content {
                    return Err(
                        astra_services::SessionArtifactStoreError::WorkspaceProjectionRevisionConflict {
                            revision,
                        },
                    );
                }
            }
            *seen = Some(record.clone());
            if let Some(barrier) = barrier {
                barrier.completed.notify_one();
            }
            Ok(Self::stored(record))
        }

        async fn load_json_artifact(
            &self,
            _user_id: &str,
            _session_id: &str,
            _artifact_id: &str,
        ) -> Result<
            Option<astra_services::StoredSessionArtifact>,
            astra_services::SessionArtifactStoreError,
        > {
            Ok(None)
        }

        async fn load_latest_json_artifact(
            &self,
            _user_id: &str,
            _session_id: &str,
            _artifact_kind: &str,
        ) -> Result<
            Option<astra_services::StoredSessionArtifact>,
            astra_services::SessionArtifactStoreError,
        > {
            Ok(None)
        }

        async fn list_json_artifacts(
            &self,
            _user_id: &str,
            _session_id: &str,
            _artifact_kind: Option<&str>,
            _limit: usize,
            _cursor: Option<astra_services::SessionArtifactListCursor>,
        ) -> Result<
            astra_services::SessionArtifactListPage,
            astra_services::SessionArtifactStoreError,
        > {
            Ok(astra_services::SessionArtifactListPage {
                artifacts: Vec::new(),
                limit: 0,
                next_cursor: None,
            })
        }
    }

    fn schema_name_set(schemas: Vec<Value>) -> std::collections::HashSet<String> {
        schemas
            .into_iter()
            .filter_map(|schema| tool_schema_name(&schema).map(str::to_string))
            .collect()
    }

    #[test]
    fn mcp_timeout_result_is_non_retryable_unknown_outcome_evidence() {
        let result = mcp_call_error_result("MCP timed out".to_string(), true, true, None, true);
        let metadata = result.metadata.as_ref().unwrap();

        assert!(result.is_error);
        assert_eq!(metadata["error_kind"], "tool_timeout");
        assert_eq!(metadata["side_effects_maybe"], true);
        assert_eq!(metadata["retryable"], false);
    }

    #[test]
    fn mcp_error_recovery_distinguishes_rpc_failure_from_lost_outcome() {
        use astra_core::{ErrorKind, ToolFailureCause};

        for (code, kind, cause) in [
            (
                -32602,
                ErrorKind::ToolInvalidArgs,
                ToolFailureCause::InvalidArguments,
            ),
            (-32601, ErrorKind::Unknown, ToolFailureCause::Unknown),
            (
                -32600,
                ErrorKind::InvalidRequest,
                ToolFailureCause::InvalidArguments,
            ),
            (-32603, ErrorKind::Unknown, ToolFailureCause::Unknown),
        ] {
            let result =
                mcp_call_error_result("provider failure".into(), false, false, Some(code), false);
            let fields = result.metadata.as_ref().unwrap();
            assert_eq!(fields["error_kind"], kind.as_str());
            assert_eq!(fields["mcp_rpc_error"]["code"], code);
            let evidence =
                astra_tools::execution_outcome::execution_recovery_evidence(Some(fields)).unwrap();
            assert_eq!(evidence.cause, cause);
            assert!(!evidence.retryable);
        }

        let lost = mcp_call_error_result("transport lost".into(), true, false, None, true);
        let evidence =
            astra_tools::execution_outcome::execution_recovery_evidence(lost.metadata.as_ref())
                .unwrap();
        assert_eq!(evidence.kind, ErrorKind::StreamTransport);
        assert_eq!(evidence.cause, ToolFailureCause::OutcomeUnknown);
        assert!(!evidence.retryable);

        let side_effect_free =
            mcp_call_error_result("transport lost".into(), false, false, None, false);
        let evidence = astra_tools::execution_outcome::execution_recovery_evidence(
            side_effect_free.metadata.as_ref(),
        )
        .unwrap();
        assert_eq!(evidence.cause, ToolFailureCause::TransientTransport);
        assert!(evidence.retryable);

        let uncertain_rpc =
            mcp_call_error_result("provider uncertain".into(), true, false, Some(-32602), true);
        let evidence = astra_tools::execution_outcome::execution_recovery_evidence(
            uncertain_rpc.metadata.as_ref(),
        )
        .unwrap();
        assert_eq!(evidence.kind, ErrorKind::ToolInvalidArgs);
        assert_eq!(evidence.cause, ToolFailureCause::OutcomeUnknown);
        assert!(!evidence.retryable);

        let partial =
            mcp_call_error_result("provider failure".into(), false, false, Some(-32603), true);
        let fields = partial.metadata.as_ref().unwrap();
        assert_eq!(fields["side_effects_maybe"], true);
        assert!(!astra_tools::execution_outcome::outcome_is_unknown(Some(
            fields
        )));
        assert_eq!(partial.output, "provider failure");
    }

    fn semantic_read_test_condition(revision: &str) -> astra_turn_types::SemanticReadCondition {
        let freshness = astra_turn_types::SemanticReadFreshnessContext::new(
            "test-user:test-session",
            vec![
                astra_turn_types::SemanticFreshnessFact::new(
                    astra_turn_types::SemanticFreshnessScope::Resource,
                    "resource-a",
                    revision,
                )
                .unwrap(),
            ],
        )
        .unwrap();
        astra_turn_types::SemanticReadCondition::new("if-match", revision, &freshness).unwrap()
    }

    #[test]
    fn semantic_read_ack_is_consumed_and_must_match_the_exact_condition() {
        let expected = semantic_read_test_condition("rev-1");
        let other = semantic_read_test_condition("rev-2");
        let mut confirmed = astra_tools::ToolResult::text("ok".to_string());
        confirmed.metadata = Some(Map::from_iter([(
            astra_turn_types::SEMANTIC_READ_CONDITION_ACK_METADATA_KEY.to_string(),
            serde_json::to_value(astra_turn_types::SemanticReadConditionAck::for_condition(
                &expected,
            ))
            .unwrap(),
        )]));
        assert!(consume_semantic_read_condition_ack(
            &mut confirmed,
            &expected
        ));
        assert!(
            !confirmed
                .metadata
                .as_ref()
                .unwrap()
                .contains_key(astra_turn_types::SEMANTIC_READ_CONDITION_ACK_METADATA_KEY)
        );

        let mut mismatched = astra_tools::ToolResult::text("ok".to_string());
        mismatched.metadata = Some(Map::from_iter([(
            astra_turn_types::SEMANTIC_READ_CONDITION_ACK_METADATA_KEY.to_string(),
            serde_json::to_value(astra_turn_types::SemanticReadConditionAck::for_condition(
                &other,
            ))
            .unwrap(),
        )]));
        assert!(!consume_semantic_read_condition_ack(
            &mut mismatched,
            &expected
        ));
        assert!(
            !mismatched
                .metadata
                .as_ref()
                .unwrap()
                .contains_key(astra_turn_types::SEMANTIC_READ_CONDITION_ACK_METADATA_KEY)
        );
    }

    #[test]
    fn semantic_read_ack_missing_or_malformed_never_confirms() {
        let expected = semantic_read_test_condition("rev-1");
        let mut missing = astra_tools::ToolResult::text("ok".to_string());
        assert!(!consume_semantic_read_condition_ack(
            &mut missing,
            &expected
        ));

        let mut malformed = astra_tools::ToolResult::text("ok".to_string());
        malformed.metadata = Some(Map::from_iter([(
            astra_turn_types::SEMANTIC_READ_CONDITION_ACK_METADATA_KEY.to_string(),
            json!({"condition_id": "forged"}),
        )]));
        assert!(!consume_semantic_read_condition_ack(
            &mut malformed,
            &expected
        ));
    }

    #[test]
    fn semantic_read_decision_evidence_is_bounded_result_metadata() {
        let mut result = astra_tools::ToolResult::text("authoritative".to_string());
        attach_semantic_read_decision_evidence(
            &mut result,
            crate::server::semantic_read_observation_runtime::SemanticReadDecisionEvidence {
                state: "lookup_degraded",
                key_id: Some(format!("sha256:{:064x}", 7)),
            },
        );
        let metadata = result.metadata.unwrap();
        assert_eq!(metadata["semantic_read_cache_state"], "lookup_degraded");
        assert_eq!(
            metadata["semantic_read_cache_key_id"],
            format!("sha256:{:064x}", 7)
        );

        let mut bypass = astra_tools::ToolResult::text("authoritative".to_string());
        attach_semantic_read_decision_evidence(
            &mut bypass,
            crate::server::semantic_read_observation_runtime::SemanticReadDecisionEvidence {
                state: "freshness_unavailable",
                key_id: None,
            },
        );
        let bypass_metadata = bypass.metadata.unwrap();
        assert_eq!(
            bypass_metadata["semantic_read_cache_state"],
            "freshness_unavailable"
        );
        assert!(!bypass_metadata.contains_key("semantic_read_cache_key_id"));
    }

    struct ReadyReflectService;

    struct StaticSemanticFreshnessSource {
        calls: AtomicUsize,
        response: Result<
            crate::server::semantic_read_freshness::ProviderSemanticFreshnessEvidence,
            crate::server::semantic_read_freshness::ProviderSemanticFreshnessSourceError,
        >,
    }

    #[async_trait]
    impl crate::server::semantic_read_freshness::ProviderSemanticFreshnessSource
        for StaticSemanticFreshnessSource
    {
        async fn prepare(
            &self,
            _request: crate::server::semantic_read_freshness::ProviderSemanticFreshnessRequest<'_>,
        ) -> Result<
            crate::server::semantic_read_freshness::ProviderSemanticFreshnessEvidence,
            crate::server::semantic_read_freshness::ProviderSemanticFreshnessSourceError,
        > {
            self.calls.fetch_add(1, Ordering::Relaxed);
            self.response.clone()
        }
    }

    #[async_trait]
    impl astra_services::ReflectService for ReadyReflectService {
        fn is_configured(&self) -> bool {
            true
        }

        async fn check_session_access(
            &self,
            _: &str,
            _: &str,
        ) -> astra_services::reflect::ServiceResult<()> {
            Ok(())
        }

        async fn build_evidence(
            &self,
            _user_id: &str,
            session_id: &str,
            request: astra_services::reflect::ReflectRequest,
        ) -> astra_services::reflect::ServiceResult<astra_services::ReflectReport> {
            let data_coverage = astra_core::ObservationDataCoverage {
                overall: "fresh".to_string(),
                source: "test".to_string(),
                events: 0,
                providers: Default::default(),
                warnings: Vec::new(),
            };
            Ok(astra_services::ReflectReport {
                schema_version: 2,
                tool: "reflect".to_string(),
                session_id: session_id.to_string(),
                analysis_view: request.analysis_view,
                topic: request.topic.as_str().to_string(),
                facet: request.facet.as_str().to_string(),
                depth: request.depth.as_str().to_string(),
                horizon: request.horizon.as_str().to_string(),
                source_policy: request.source_policy.as_str().to_string(),
                include_context: request.include_context,
                data_coverage,
                model_requests: Default::default(),
                judgment_usage: None,
                semantic_judgments: None,
                view: None,
                summary: "reflect ready".to_string(),
                observations: Vec::new(),
                evidence: Vec::new(),
                action_hints: Vec::new(),
                failure_clusters: Vec::new(),
                graph_slice: Default::default(),
                budget_result: Default::default(),
            })
        }
    }

    #[test]
    fn mcp_tool_call_result_conversion_keeps_one_canonical_structured_projection() {
        let structured_content = json!({
            "artifact": {
                "artifact_id": "artifact_file_1",
                "type": "file",
                "data": {"file_id": "file_1"}
            },
            "artifacts": [{
                "artifact_id": "artifact_file_1",
                "type": "file",
                "data": {"file_id": "file_1"}
            }]
        });

        let result = tool_result_from_mcp_tool_call_result(McpToolCallResult {
            output: "created file".to_string(),
            structured_content: Some(structured_content.clone()),
            protocol_metadata: None,
            is_error: false,
        });

        assert_eq!(result.output, "created file");
        let metadata = result.metadata.as_ref().expect("mcp result metadata");
        assert_eq!(metadata.get("structuredContent"), Some(&structured_content));
        assert_eq!(
            metadata.len(),
            1,
            "structured output must not be duplicated"
        );
    }

    #[test]
    fn mcp_provider_conversion_projects_structured_artifacts_on_terminal_event() {
        let structured_content = json!({
            "artifacts": [{
                "artifact_id": "artifact_file_1",
                "type": "file",
                "data": {"file_id": "file_1"}
            }]
        });
        let result = tool_result_from_provider_payload(
            ProviderCallPayload {
                text: "created file".to_string(),
                structured_content: Some(structured_content),
                structured_content_truncated: false,
                protocol_metadata: None,
            },
            false,
        );
        let (exec, _dir) = test_executor();
        let request = exec
            .tool_execution_request("mcp__moi__write_file", &json!({"_tool_call_id": "call-1"}));

        let event = crate::server::tool_route_boundary::tool_call_end_event(&request, &result, 7)
            .expect("tool call end event");

        assert_eq!(event["artifacts"][0]["artifact_id"], "artifact_file_1");
        assert_eq!(
            event["structuredContent"]["artifacts"][0]["artifact_id"],
            "artifact_file_1"
        );
    }

    #[test]
    fn mcp_oversized_structured_result_keeps_artifacts_and_marks_truncation() {
        let result = tool_result_from_mcp_tool_call_result(McpToolCallResult {
            output: "created file".into(),
            structured_content: Some(json!({
                "a": (0..2_000).map(|i| format!("value_{i:04}_{}", "x".repeat(60))).collect::<Vec<_>>(),
                "artifacts": [{"artifact_id":"artifact_file_1", "type":"file", "data":{"file_id":"file_1"}}],
                "details": "x".repeat(200_000),
            })),
            protocol_metadata: None,
            is_error: false,
        });
        assert_eq!(result.output, "created file");
        let metadata = result.metadata.as_ref().unwrap();
        assert_eq!(metadata["structuredContentTruncated"], true);
        assert_eq!(
            metadata["structuredContent"]["artifacts"][0]["artifact_id"],
            "artifact_file_1"
        );
        let (exec, _dir) = test_executor();
        let request =
            exec.tool_execution_request("mcp__moi__write_file", &json!({"_tool_call_id":"call-1"}));
        let event =
            crate::server::tool_route_boundary::tool_call_end_event(&request, &result, 7).unwrap();
        assert_eq!(event["structuredContentTruncated"], true);
        assert_eq!(event["artifacts"][0]["artifact_id"], "artifact_file_1");
    }

    #[tokio::test]
    async fn mcp_dense_result_does_not_require_an_artifact_store_to_complete() {
        let (exec, _dir) = test_executor();
        let identity = astra_turn_types::ToolInvocationIdentity::new(
            "user",
            "session",
            "run",
            "turn",
            "call-dense",
        )
        .unwrap();
        let result = tool_result_from_mcp_tool_call_result(McpToolCallResult {
            output: "query complete".into(),
            structured_content: Some(json!({
                "a": vec!["x"; 10_000],
                "field": "operation",
                "artifacts": [{"artifact_id":"artifact_file_1", "type":"file", "data":{"file_id":"file_1"}}],
            })),
            protocol_metadata: None,
            is_error: false,
        });
        let governed = govern_runtime_tool_result(result, false).into_inner();
        let attached = exec
            .attach_governed_result_artifact_if_needed(&identity, governed)
            .await;
        assert!(!attached.is_error);
        let metadata = attached.metadata.as_ref().unwrap();
        assert_eq!(metadata["structuredContentTruncated"], true);
        assert_eq!(metadata["structuredContent"]["field"], "operation");
        assert_eq!(
            metadata["structuredContent"]["artifacts"][0]["artifact_id"],
            "artifact_file_1"
        );
        assert!(
            !metadata.contains_key(astra_turn_types::TOOL_INVOCATION_RESULT_ARTIFACT_METADATA_KEY)
        );
    }

    #[tokio::test]
    async fn oversized_governed_result_persists_owner_artifact_before_ledger_projection() {
        let (exec, _dir) = test_executor();
        let store = Arc::new(RecordingResultArtifactStore::default());
        let exec = exec.with_test_session_artifact_store(store.clone());
        let identity = astra_turn_types::ToolInvocationIdentity::new(
            "user",
            "session",
            "run",
            "turn",
            "call-large",
        )
        .unwrap();
        let raw_output = format!(
            "AWS_ACCESS_KEY_ID=AKIAIOSFODNN7EXAMPLE\n{}",
            "x".repeat(astra_turn_types::TOOL_INVOCATION_RESULT_OUTPUT_MAX_BYTES)
        );
        let governed = govern_runtime_tool_result(astra_tools::ToolResult::text(raw_output), false)
            .into_inner();
        let attached = exec
            .attach_governed_result_artifact_if_needed(&identity, governed)
            .await;
        let reference = &attached.metadata.as_ref().unwrap()
            [astra_turn_types::TOOL_INVOCATION_RESULT_ARTIFACT_METADATA_KEY];
        assert_eq!(reference["artifactId"], "artifact-result-1");
        assert_eq!(reference["artifactKind"], "tool_result_evidence_v1");

        let stored = store.seen.lock().unwrap().clone().expect("stored artifact");
        assert_eq!(stored.artifact_id, reference["artifactId"]);
        assert_eq!(stored.user_id, identity.user_id);
        assert_eq!(stored.session_id, identity.session_id);
        let encoded = stored.content.to_string();
        assert!(encoded.contains("[REDACTED:"));
        assert!(!encoded.contains("AKIAIOSFODNN7EXAMPLE"));

        let outcome =
            crate::server::tool_invocation_runtime::terminal_outcome_from_result(&attached);
        outcome.validate().unwrap();
        assert_eq!(
            outcome.result().metadata["astraResultProjection"]["artifactRequired"],
            false
        );
        assert_eq!(
            outcome.result().metadata
                [astra_turn_types::TOOL_INVOCATION_RESULT_ARTIFACT_METADATA_KEY]["artifactId"],
            "artifact-result-1"
        );
    }

    #[tokio::test]
    async fn governed_result_artifact_persistence_stops_when_run_is_cancelled() {
        let (exec, _dir) = test_executor();
        let store = Arc::new(RecordingResultArtifactStore::default());
        let barrier = ProjectionWriteBarrier {
            entered: Arc::new(tokio::sync::Notify::new()),
            release: Arc::new(tokio::sync::Notify::new()),
            completed: Arc::new(tokio::sync::Notify::new()),
        };
        store.block_next_persist(barrier.clone());
        let cancel_token = Arc::new(tokio_util::sync::CancellationToken::new());
        let exec = exec
            .with_test_session_artifact_store(store.clone())
            .with_cancel_token(Some(cancel_token.clone()));
        let identity = astra_turn_types::ToolInvocationIdentity::new(
            "user",
            "session",
            "run",
            "turn",
            "call-cancelled-artifact",
        )
        .unwrap();
        let governed = govern_runtime_tool_result(
            astra_tools::ToolResult::text(
                "x".repeat(astra_turn_types::TOOL_INVOCATION_RESULT_OUTPUT_MAX_BYTES + 1),
            ),
            false,
        )
        .into_inner();
        let task = tokio::spawn(async move {
            exec.attach_governed_result_artifact_if_needed(&identity, governed)
                .await
        });

        tokio::time::timeout(Duration::from_secs(1), barrier.entered.notified())
            .await
            .expect("artifact persistence should start");
        cancel_token.cancel();
        let attached = tokio::time::timeout(Duration::from_secs(1), task)
            .await
            .expect("run cancellation should stop artifact persistence")
            .expect("artifact task should not panic");

        assert!(attached.is_error);
        assert_eq!(
            attached.metadata.as_ref().unwrap()["error_kind"],
            "durable_result_persistence"
        );
        assert!(store.seen.lock().unwrap().is_none());
    }

    #[tokio::test]
    async fn governed_result_artifact_persistence_obeys_admitted_execution_deadline() {
        let (exec, _dir) = test_executor();
        let store = Arc::new(RecordingResultArtifactStore::default());
        let deadline = astra_services::runs::ExecutionDeadlineAuthority::from_budget_at(
            astra_services::runs::ExecutionTimeBudget {
                remaining_seconds: 0,
            },
            0,
        )
        .unwrap();
        let exec = exec
            .with_test_session_artifact_store(store.clone())
            .with_admitted_execution_deadline(Some(deadline));
        let identity = astra_turn_types::ToolInvocationIdentity::new(
            "user",
            "session",
            "run",
            "turn",
            "call-expired-artifact",
        )
        .unwrap();
        let governed = govern_runtime_tool_result(
            astra_tools::ToolResult::text(
                "x".repeat(astra_turn_types::TOOL_INVOCATION_RESULT_OUTPUT_MAX_BYTES + 1),
            ),
            false,
        )
        .into_inner();

        let attached = exec
            .attach_governed_result_artifact_if_needed(&identity, governed)
            .await;

        assert!(attached.is_error);
        assert_eq!(
            attached.metadata.as_ref().unwrap()["error_kind"],
            "durable_result_persistence"
        );
        assert!(store.seen.lock().unwrap().is_none());
    }

    #[tokio::test]
    async fn artifact_failure_is_a_non_retryable_durability_failure_not_truncated_success() {
        let (exec, _dir) = test_executor();
        let store = Arc::new(RecordingResultArtifactStore {
            seen: StdMutex::new(None),
            fail_persist: true,
            persist_barrier: StdMutex::new(None),
            projection_barrier: StdMutex::new(None),
        });
        let exec = exec.with_test_session_artifact_store(store.clone());
        let identity = astra_turn_types::ToolInvocationIdentity::new(
            "user",
            "session",
            "run",
            "turn",
            "call-artifact-failure",
        )
        .unwrap();
        let governed = govern_runtime_tool_result(
            astra_tools::ToolResult::text(
                "x".repeat(astra_turn_types::TOOL_INVOCATION_RESULT_OUTPUT_MAX_BYTES + 1),
            ),
            false,
        )
        .into_inner();
        let attached = exec
            .attach_governed_result_artifact_if_needed(&identity, governed)
            .await;
        assert!(attached.is_error);
        assert!(attached.metadata.as_ref().is_none_or(|metadata| {
            !metadata.contains_key(astra_turn_types::TOOL_INVOCATION_RESULT_ARTIFACT_METADATA_KEY)
        }));

        let metadata = attached.metadata.as_ref().unwrap();
        assert_eq!(metadata["error_kind"], "durable_result_persistence");
        assert_eq!(metadata["retryable"], false);
        assert_eq!(metadata["provider_outcome_acknowledged"], true);
        assert_eq!(metadata["provider_result_was_error"], false);
        assert_eq!(metadata["durable_result_complete"], false);
        assert!(store.seen.lock().unwrap().is_none());

        let outcome =
            crate::server::tool_invocation_runtime::terminal_outcome_from_result(&attached);
        assert!(matches!(
            outcome,
            astra_turn_types::ToolInvocationTerminalOutcome::Failed {
                retryable: false,
                ..
            }
        ));
        assert_eq!(outcome.result().metadata["durable_result_complete"], false);
    }

    #[tokio::test]
    async fn outcome_unknown_payload_is_not_persisted_as_acknowledged_result_evidence() {
        let (exec, _dir) = test_executor();
        let store = Arc::new(RecordingResultArtifactStore::default());
        let exec = exec.with_test_session_artifact_store(store.clone());
        let identity = astra_turn_types::ToolInvocationIdentity::new(
            "user",
            "session",
            "run",
            "turn",
            "call-unknown",
        )
        .unwrap();
        let ambiguous = astra_tools::ToolResult::text(
            "x".repeat(astra_turn_types::TOOL_INVOCATION_RESULT_OUTPUT_MAX_BYTES + 1),
        )
        .with_execution_outcome_unknown();
        let governed = govern_runtime_tool_result(ambiguous, false).into_inner();
        let attached = exec
            .attach_governed_result_artifact_if_needed(&identity, governed)
            .await;
        assert!(store.seen.lock().unwrap().is_none());
        assert!(
            attached.metadata.as_ref().is_some_and(
                |metadata| metadata.get("side_effects_maybe") == Some(&Value::Bool(true))
            )
        );
        assert!(attached.metadata.as_ref().is_none_or(|metadata| {
            !metadata.contains_key(astra_turn_types::TOOL_INVOCATION_RESULT_ARTIFACT_METADATA_KEY)
        }));

        // A known result may have performed a write; that alone must not
        // discard its acknowledged output as though execution were unknown.
        let mut known = astra_tools::ToolResult::text(
            "y".repeat(astra_turn_types::TOOL_INVOCATION_RESULT_OUTPUT_MAX_BYTES + 1),
        );
        known.metadata = Some(Map::from_iter([(
            "side_effects_maybe".into(),
            Value::Bool(true),
        )]));
        let governed = govern_runtime_tool_result(known, false).into_inner();
        let attached = exec
            .attach_governed_result_artifact_if_needed(&identity, governed)
            .await;
        assert!(!attached.is_error, "{attached:?}");
        assert!(store.seen.lock().unwrap().is_some());
    }

    #[test]
    fn control_producer_preserves_rejection_and_retryability_in_the_ledger() {
        use astra_turn_types::ToolInvocationTerminalOutcome;
        let (exec, _dir) = test_executor();
        let busy = exec.runtime_binding_busy_error_result("bash", "provider");
        assert!(matches!(
            crate::server::tool_invocation_runtime::terminal_outcome_from_result(&busy),
            ToolInvocationTerminalOutcome::Failed {
                retryable: true,
                ..
            }
        ));
        let denied = exec.runtime_environment_denial_error_result(
            "write_file",
            &RuntimeEnvironmentDenial::RuntimeSurfaceDenied("read-only".into()),
        );
        assert!(matches!(
            crate::server::tool_invocation_runtime::terminal_outcome_from_result(&denied),
            ToolInvocationTerminalOutcome::Rejected {
                retryable: false,
                ..
            }
        ));
    }

    #[test]
    fn mcp_tool_call_result_conversion_preserves_typed_error_even_when_output_says_ok() {
        let result = tool_result_from_mcp_tool_call_result(McpToolCallResult {
            output: "ok".to_string(),
            structured_content: Some(json!({"errorCode": "WRITE_REJECTED"})),
            protocol_metadata: Some(json!({"requestId": "request-1"})),
            is_error: true,
        });

        assert!(result.is_error);
        assert_eq!(result.output, "ok");
        let metadata = result.metadata.expect("preserved provider result metadata");
        assert_eq!(
            metadata.get("structuredContent"),
            Some(&json!({"errorCode": "WRITE_REJECTED"}))
        );
        let protocol_summary = metadata
            .get("providerProtocolMetadataSummary")
            .expect("bounded protocol metadata summary");
        assert_eq!(protocol_summary["rawProjected"], false);
        assert_eq!(protocol_summary["originalBytes"], 25);
        assert_eq!(
            protocol_summary["contentHash"].as_str().map(str::len),
            Some(64)
        );
        assert!(!Value::Object(metadata).to_string().contains("request-1"));
    }

    #[test]
    fn mcp_projection_allowlists_only_typed_semantic_ack_and_consumes_it() {
        let condition = semantic_read_test_condition("rev-1");
        let result = tool_result_from_mcp_tool_call_result(McpToolCallResult {
            output: "read-result".to_string(),
            structured_content: None,
            protocol_metadata: Some(json!({
                "astra.semantic_read_condition_ack":
                    astra_turn_types::SemanticReadConditionAck::for_condition(&condition),
                "providerSecret": "must-not-be-projected"
            })),
            is_error: false,
        });
        let metadata = result.metadata.as_ref().expect("bounded metadata");
        assert!(metadata.contains_key(astra_turn_types::SEMANTIC_READ_CONDITION_ACK_METADATA_KEY));
        assert!(
            !Value::Object(metadata.clone())
                .to_string()
                .contains("must-not-be-projected")
        );

        let mut result = result;
        let acknowledgement = take_semantic_read_condition_ack(&mut result)
            .expect("allowlisted acknowledgement should be typed");
        assert!(acknowledgement.confirms(&condition));
        assert!(
            !result
                .metadata
                .as_ref()
                .unwrap()
                .contains_key(astra_turn_types::SEMANTIC_READ_CONDITION_ACK_METADATA_KEY)
        );
    }

    #[test]
    fn new_executor_defaults_to_control_plane_without_workspace_runtime() {
        let dir = TempDir::new().unwrap();
        let exec = RuntimeToolExecutor::new(
            dir.path().to_path_buf(),
            "test-user".into(),
            "test-session".into(),
            None,
            None,
        );

        let fields = exec.binding_event_fields();
        assert_eq!(
            fields
                .get("workspace")
                .and_then(|value| value.get("kind"))
                .and_then(Value::as_str),
            Some("none")
        );
        assert_eq!(
            fields
                .get("executor")
                .and_then(|value| value.get("executor_id"))
                .and_then(Value::as_str),
            Some("server-control-plane")
        );
        assert_eq!(
            fields.get("transport").and_then(Value::as_str),
            Some("server_local")
        );

        let names = schema_name_set(exec.tool_schemas());
        assert!(names.contains("tool_search"));
        assert!(names.contains("memory"));
        assert!(!names.contains("bash"));
        assert!(!names.contains("read_file"));
        assert!(!exec.supports_server_tool_name("bash"));
    }

    #[test]
    fn process_authorization_is_attached_only_to_bash() {
        let (exec, _dir) = test_executor();
        let context = Arc::new(astra_services::runs::RuntimeProcessAuthorizationContext {
            managed_workspace_id: "workspace-a".into(),
            actor_edge_user_id: "runner-owner".into(),
        });
        let exec = exec.with_runtime_process_authorization(Some(context));

        let bash = exec.tool_execution_request("bash", &json!({"command": "moi-cli file list"}));
        assert!(bash.runtime_process_authorization.is_some());
        assert!(bash.runtime_process_authorization_required);

        let read = exec.tool_execution_request("read_file", &json!({"path": "report.txt"}));
        assert!(read.runtime_process_authorization.is_none());
        assert!(!read.runtime_process_authorization_required);
    }

    #[test]
    fn edge_authorization_is_attached_only_to_edge_bound_tools() {
        let (mut exec, _dir) = test_executor();
        exec.set_execution_bindings(
            WorkspaceBinding::edge_workspace(
                "Managed runner",
                "/sandbox",
                WorkspaceAuthority::ReadWrite,
            ),
            ExecutorBinding::edge_agent(
                "runner-1",
                "Managed runner",
                ToolTransportKind::EdgeWs,
                ExecutorStatus::Online,
            ),
        );
        let exec = exec.with_runtime_edge_dispatch_authorization(Some(Arc::new(
            astra_services::runs::RuntimeEdgeDispatchAuthorizationContext {
                endpoint_url: "https://moi.example/runtime-executors/authorize".to_string(),
                authorization: "Bearer request-scoped".to_string(),
                task_id: "task-1".to_string(),
                executor_id: "runner-1".to_string(),
            },
        )));

        let bash = exec.tool_execution_request("bash", &json!({"command": "pwd"}));
        assert!(bash.runtime_edge_dispatch_authorization.is_some());
        assert!(bash.runtime_edge_dispatch_authorization_required);

        for tool_name in ["ask_user", "tool_search", "memory"] {
            let local = exec.tool_execution_request(tool_name, &Value::Null);
            assert!(
                local.runtime_edge_dispatch_authorization.is_none(),
                "{tool_name} must keep its server-owned route"
            );
            assert!(!local.runtime_edge_dispatch_authorization_required);
        }

        let identity = astra_turn_types::ToolInvocationIdentity::new(
            "test-user",
            "test-session",
            "run-1",
            "turn-1",
            "call-1",
        )
        .unwrap();
        let invocation = exec.tool_execution_request_for_invocation(
            &identity,
            "bash",
            &json!({"command": "pwd"}),
            None,
        );
        assert!(invocation.runtime_edge_dispatch_authorization.is_some());
        assert!(invocation.runtime_edge_dispatch_authorization_required);
    }

    #[test]
    fn tool_schemas_hide_project_tools_without_workspace_runtime() {
        let (mut exec, _dir) = test_executor();
        exec.set_execution_bindings(
            WorkspaceBinding {
                kind: WorkspaceBindingKind::None,
                display_name: "No file environment".to_string(),
                cwd: None,
                authority: WorkspaceAuthority::None,
            },
            ExecutorBinding::server_local(),
        );

        let names = schema_name_set(exec.tool_schemas());

        assert!(names.contains("ask_user"));
        assert!(names.contains("tool_search"));
        assert!(!names.contains("web_search"));
        assert!(!names.contains("web_fetch"));
        for hidden in [
            "bash",
            "read_file",
            "write_file",
            "git",
            "symbols",
            "run_script",
        ] {
            assert!(
                !names.contains(hidden),
                "{hidden} must not be advertised without a workspace runtime"
            );
        }
    }

    #[test]
    fn edge_executor_denies_control_plane_tools_when_catalog_is_unbound() {
        let (mut exec, dir) = test_executor();
        exec.set_execution_bindings(
            WorkspaceBinding::edge_workspace(
                "Edge workspace",
                dir.path().display().to_string(),
                WorkspaceAuthority::ReadWrite,
            ),
            ExecutorBinding::edge_agent(
                "edge-1",
                "Edge workspace",
                ToolTransportKind::EdgeWs,
                ExecutorStatus::Online,
            ),
        );
        exec.server_service_tools_enabled = false;
        exec.control_plane_tools_enabled = false;

        let names = schema_name_set(exec.tool_schemas());

        assert!(exec.tool_runtime_ready("read_file"));
        assert!(exec.tool_runtime_ready("bash"));
        for hidden in [
            "task_board",
            "introspect",
            "reflect",
            "agent_fanout",
            "memory",
        ] {
            assert!(
                !names.contains(hidden),
                "{hidden} must not be prompt-visible without a bound control-plane/server provider: {names:?}"
            );
            assert!(
                !exec.tool_runtime_ready(hidden),
                "{hidden} must not be runtime-ready without a bound control-plane/server provider"
            );
        }
    }

    #[test]
    fn deferred_surface_state_drops_project_tools_without_workspace_runtime() {
        let (mut exec, _dir) = test_executor();
        exec.set_execution_bindings(
            WorkspaceBinding {
                kind: WorkspaceBindingKind::None,
                display_name: "No file environment".to_string(),
                cwd: None,
                authority: WorkspaceAuthority::None,
            },
            ExecutorBinding::server_local(),
        );

        exec.set_current_searchable_tool_schemas(&astra_tools::schemas::all_tool_schemas());
        exec.set_current_activatable_tool_names(HashSet::from([
            "bash".to_string(),
            "memory".to_string(),
        ]));

        let searchable = exec
            .current_searchable_tool_names()
            .expect("searchable names should be installed");
        assert!(searchable.contains("tool_search"));
        assert!(searchable.contains("memory"));
        assert!(!searchable.contains("bash"));
        assert!(!searchable.contains("read_file"));

        let activatable = exec.current_activatable_tool_names_snapshot();
        assert!(activatable.contains("memory"));
        assert!(!activatable.contains("bash"));
    }

    #[tokio::test]
    async fn direct_project_tool_call_without_workspace_is_rejected_by_runtime_env_admission() {
        let (mut exec, _dir) = test_executor();
        exec.set_execution_bindings(
            WorkspaceBinding {
                kind: WorkspaceBindingKind::None,
                display_name: "No file environment".to_string(),
                cwd: None,
                authority: WorkspaceAuthority::None,
            },
            ExecutorBinding::server_local(),
        );

        let result = exec
            .execute_with_metadata("read_file", &json!({"path": "README.md"}))
            .await;

        assert!(result.is_error, "{result:?}");
        assert!(
            result.output.contains("runtime_executor_required")
                || result.output.contains("runtime executor"),
            "{}",
            result.output
        );
    }

    #[test]
    fn runtime_env_admission_blocks_writes_in_read_only_workspace() {
        let (mut exec, dir) = test_executor();
        exec.set_execution_bindings(
            WorkspaceBinding {
                kind: WorkspaceBindingKind::ServerSandbox,
                display_name: "Read-only server sandbox".to_string(),
                cwd: Some(dir.path().display().to_string()),
                authority: WorkspaceAuthority::ReadOnly,
            },
            ExecutorBinding::server_local(),
        );

        assert!(
            exec.tool_runtime_ready("read_file"),
            "file inspection should remain visible with a read-only workspace provider"
        );
        assert!(
            exec.executor_readiness_preflight_result("read_file", &json!({"path": "README.md"}))
                .is_none(),
            "read-only file calls should pass runtime-env admission"
        );

        let blocked = exec
            .executor_readiness_preflight_result(
                "write_file",
                &json!({"path": "README.md", "content": "no"}),
            )
            .expect("file writes must be blocked before execution on read-only workspace");
        assert!(blocked.is_error, "{blocked:?}");
        let value: Value = serde_json::from_str(&blocked.output).unwrap();
        assert_eq!(value["status"], "failed");
        assert_eq!(
            value["runtime_env_reason"],
            json!({"PolicyDenied": "runtime surface denies this tool for the selected provider binding"})
        );
    }

    #[test]
    fn owner_admitted_edge_tool_follows_current_provider_readiness() {
        let (mut exec, dir) = test_executor();
        exec = exec.with_edge_admitted_tools(&["read_file".to_string()]);
        let workspace = WorkspaceBinding::edge_workspace(
            "Owner edge workspace",
            dir.path().display().to_string(),
            WorkspaceAuthority::ReadWrite,
        );

        for status in [ExecutorStatus::Unknown, ExecutorStatus::Offline] {
            exec.set_execution_bindings(
                workspace.clone(),
                ExecutorBinding::edge_agent(
                    "edge-owner",
                    "Owner edge",
                    ToolTransportKind::EdgeWs,
                    status,
                ),
            );

            let readiness =
                exec.executor_tool_readiness_for_call("read_file", &json!({"path": "README.md"}));
            assert!(
                matches!(
                    readiness,
                    ExecutorToolReadiness::RuntimeEnvironmentDenied(
                        RuntimeEnvironmentDenial::ProviderUnavailable(_)
                    )
                ),
                "stale Edge admission must not override {status:?} provider readiness: {readiness:?}"
            );
            assert!(
                !exec.has_runtime_binding("read_file"),
                "an unavailable Edge provider must be absent from deferred activation"
            );
        }

        exec.set_execution_bindings(
            workspace,
            ExecutorBinding::edge_agent(
                "edge-owner",
                "Owner edge",
                ToolTransportKind::EdgeWs,
                ExecutorStatus::Degraded,
            ),
        );
        assert!(
            matches!(
                exec.executor_tool_readiness_for_call("read_file", &json!({"path": "README.md"})),
                ExecutorToolReadiness::Ready
            ),
            "degraded is an executable provider state and must remain usable"
        );
    }

    #[test]
    fn edge_admission_cannot_widen_workspace_authority() {
        let (mut exec, dir) = test_executor();
        exec = exec.with_edge_admitted_tools(&["write_file".to_string()]);
        exec.set_execution_bindings(
            WorkspaceBinding::edge_workspace(
                "Read-only edge workspace",
                dir.path().display().to_string(),
                WorkspaceAuthority::ReadOnly,
            ),
            ExecutorBinding::edge_agent(
                "edge-owner",
                "Owner edge",
                ToolTransportKind::EdgeWs,
                ExecutorStatus::Online,
            ),
        );

        let readiness = exec.executor_tool_readiness_for_call(
            "write_file",
            &json!({"path": "x.txt", "content": "x"}),
        );
        assert!(
            matches!(
                readiness,
                ExecutorToolReadiness::RuntimeEnvironmentDenied(
                    RuntimeEnvironmentDenial::RuntimeSurfaceDenied(_)
                )
            ),
            "edge schema admission must not bypass workspace authority: {readiness:?}"
        );
        assert!(
            !exec.has_runtime_binding("write_file"),
            "authority-denied tools must not enter deferred activation"
        );
    }

    #[test]
    fn provider_visibility_decision_blocks_write_file_on_read_only_workspace() {
        let (mut exec, dir) = test_executor();
        exec.set_execution_bindings(
            WorkspaceBinding {
                kind: WorkspaceBindingKind::ServerSandbox,
                display_name: "Read-only server sandbox".to_string(),
                cwd: Some(dir.path().display().to_string()),
                authority: WorkspaceAuthority::ReadOnly,
            },
            ExecutorBinding::server_local(),
        );

        let readiness = exec.executor_tool_readiness_for_call(
            "write_file",
            &json!({"path": "x.txt", "content": "x"}),
        );
        assert!(
            matches!(
                readiness,
                ExecutorToolReadiness::RuntimeEnvironmentDenied(
                    RuntimeEnvironmentDenial::RuntimeSurfaceDenied(_)
                )
            ),
            "write_file must be denied by the provider visibility decision before execution: {readiness:?}"
        );

        let blocked = exec
            .executor_readiness_preflight_result(
                "write_file",
                &json!({"path": "x.txt", "content": "x"}),
            )
            .expect("write_file must be blocked before execution on read-only workspace");
        assert!(blocked.is_error, "{blocked:?}");
        assert!(
            blocked.output.contains("runtime surface denies this tool"),
            "{}",
            blocked.output
        );
        let value: Value = serde_json::from_str(&blocked.output).unwrap();
        assert_eq!(value["reason_kind"], "runtime_surface_denied");
        assert_eq!(
            value["provider_action"],
            "change_policy_or_workspace_authority"
        );
        assert_eq!(value["resumable"], true);
        assert!(
            value["user_action"]
                .as_str()
                .unwrap()
                .contains("read-write workspace"),
            "{}",
            blocked.output
        );
    }

    #[tokio::test]
    async fn deterministic_argument_error_precedes_runtime_readiness_denial() {
        let (mut exec, dir) = test_executor();
        exec.set_execution_bindings(
            WorkspaceBinding {
                kind: WorkspaceBindingKind::ServerSandbox,
                display_name: "Read-only server sandbox".to_string(),
                cwd: Some(dir.path().display().to_string()),
                authority: WorkspaceAuthority::ReadOnly,
            },
            ExecutorBinding::server_local(),
        );

        let LocalToolPreflight::ShortCircuit(result) = exec
            .run_local_tool_preflight("write_file", &json!({"content": "missing path"}))
            .await
        else {
            panic!("invalid arguments must short-circuit before runtime readiness");
        };
        assert_eq!(
            result
                .metadata
                .as_ref()
                .and_then(|metadata| metadata.get("error_kind"))
                .and_then(Value::as_str),
            Some(astra_core::ErrorKind::ToolInvalidArgs.as_str())
        );
    }

    #[test]
    fn provider_unavailable_denial_gives_reconnect_or_rebind_action() {
        let (mut exec, dir) = test_executor();
        exec.set_execution_bindings(
            WorkspaceBinding::edge_workspace(
                "Edge workspace",
                dir.path().display().to_string(),
                WorkspaceAuthority::ReadWrite,
            ),
            ExecutorBinding::edge_agent(
                "edge-1",
                "Edge workspace",
                ToolTransportKind::EdgeWs,
                ExecutorStatus::Offline,
            ),
        );

        let blocked = exec
            .executor_readiness_preflight_result(
                "web_fetch",
                &json!({"url": "https://example.com"}),
            )
            .expect(
                "edge-owned web_fetch must be blocked while the selected edge provider is offline",
            );
        assert!(blocked.is_error, "{blocked:?}");
        let value: Value = serde_json::from_str(&blocked.output).unwrap();
        assert_eq!(value["status"], "failed");
        assert_eq!(value["reason_kind"], "provider_unavailable");
        assert_eq!(value["provider_action"], "reconnect_or_rebind_provider");
        assert_eq!(value["resumable"], true);
        assert_eq!(value["retryable"], false);
        assert!(
            value["user_action"].as_str().unwrap().contains("Reconnect"),
            "{}",
            blocked.output
        );
    }

    #[test]
    fn supported_server_tool_names_follow_current_runtime_binding() {
        let (mut exec, _dir) = test_executor();
        assert!(
            exec.supports_server_tool_name("bash"),
            "server sandbox binding should support project shell tools"
        );

        exec.set_execution_bindings(
            WorkspaceBinding {
                kind: WorkspaceBindingKind::None,
                display_name: "No file environment".to_string(),
                cwd: None,
                authority: WorkspaceAuthority::None,
            },
            ExecutorBinding::server_local(),
        );

        assert!(
            exec.supports_server_tool_name("tool_search"),
            "control-plane tools should remain supported without a workspace runtime"
        );
        assert!(
            !exec.supports_server_tool_name("bash"),
            "project tools must not remain supported after binding changes to no-runtime"
        );
    }

    fn provider_coverage_status<'a>(
        coverage: &'a [astra_turn_core::introspect::CapacityProviderCoverageEntry],
        provider_type: &str,
    ) -> &'a astra_turn_core::introspect::CapacityProviderCoverageEntry {
        coverage
            .iter()
            .find(|provider| provider.provider_type == provider_type)
            .unwrap_or_else(|| panic!("missing provider coverage: {provider_type}"))
    }

    #[test]
    fn capacity_provider_coverage_reports_request_scoped_mcp_unbound_by_default() {
        let (exec, _dir) = test_executor();
        let coverage = exec.capacity_provider_coverage();
        let mcp = provider_coverage_status(&coverage, "request_scoped_mcp");

        assert_eq!(mcp.status, "unbound");
        assert_eq!(
            mcp.unavailable_reason.as_deref(),
            Some("no_request_scoped_mcp_provider_bound")
        );
        assert!(mcp.capabilities.is_empty());
    }

    #[test]
    fn provider_policy_lookup_distinguishes_non_provider_missing_and_resolved() {
        let (exec, _dir) = test_executor();
        assert!(matches!(
            exec.provider_policy_lookup("mcp__tools__query"),
            ProviderPolicyLookup::NotProvider
        ));

        let discovery = astra_turn_types::ProviderDiscoverySnapshot::new(
            astra_turn_types::ProviderIdentity::new("provider").unwrap(),
            astra_turn_types::ProviderBindingRef::new("binding").unwrap(),
            astra_turn_types::ProviderProtocolId::new("mcp").unwrap(),
            vec![astra_turn_types::ProviderToolDeclaration {
                native_tool_id: astra_turn_types::NativeToolId::new("query").unwrap(),
                native_tool_name: "query".to_string(),
                stable_tool_alias: None,
                title: None,
                description: Some("Query".to_string()),
                input_schema: json!({"type": "object"}),
                output_schema: None,
                claims: Default::default(),
                task_support: Default::default(),
                extension_fields: Default::default(),
            }],
        )
        .unwrap();
        let resolved = crate::server::runtime_mcp::resolve_mcp_snapshot("tools", &discovery)
            .expect("MCP snapshot should resolve");
        let schemas = astra_mcp::mcp_resolved_provider_snapshot_to_schemas_checked(&resolved)
            .expect("resolved schemas should project");
        exec.set_request_scoped_mcp_schemas(schemas);
        assert!(matches!(
            exec.provider_policy_lookup("mcp__tools__query"),
            ProviderPolicyLookup::MissingPolicy { .. }
        ));

        let expected_descriptor = resolved.descriptors[0].descriptor_ref();
        let index =
            astra_turn_core::provider_resolution::ResolvedProviderPolicyIndex::from_snapshots(&[
                resolved,
            ])
            .unwrap();
        exec.set_provider_policy_index(index);
        match exec.provider_policy_lookup("mcp__tools__query") {
            ProviderPolicyLookup::Resolved(policy) => {
                assert_eq!(policy.descriptor, expected_descriptor);
                assert!(policy.requires_approval());
            }
            other => panic!("expected resolved provider policy, got {other:?}"),
        }
    }

    fn semantic_read_provider_policy(
        cache: astra_turn_types::ResolvedSemanticCacheBaseline,
    ) -> astra_turn_core::provider_resolution::ResolvedInvocationPolicy {
        astra_turn_core::provider_resolution::ResolvedInvocationPolicy {
            runtime_requirements: None,
            native_collaborator_protocol: None,
            descriptor: astra_turn_types::ResolvedToolDescriptorRef::new(
                astra_turn_types::ToolIdentity::new(
                    astra_turn_types::ProviderBindingRef::new("binding-a").unwrap(),
                    astra_turn_types::NativeToolId::new("native-read").unwrap(),
                ),
                "descriptor-v1",
            )
            .unwrap(),
            effect: astra_turn_types::ResolvedToolEffect::ReadOnly,
            parallelizable: true,
            approval:
                astra_turn_core::provider_resolution::ProviderApprovalBaseline::NoAdditionalApproval,
            idempotency: astra_turn_types::ResolvedToolIdempotency::PureRead,
            semantic_cache: cache,
            diagnostics: Vec::new(),
        }
    }

    fn freeze_provider_read_decision(
        request: &mut ToolExecutionRequest,
    ) -> (
        astra_turn_types::ToolInvocationIdentity,
        crate::server::tool_invocation_decision::ToolInvocationDecisionSnapshot,
    ) {
        request.policy.admission_snapshot = Some(Default::default());
        if request.run_id.is_empty() {
            request.run_id = "test-run".to_string();
        }
        if request.turn_chain_id.is_empty() {
            request.turn_chain_id = "test-turn".to_string();
        }
        if request.tool_call_id.is_empty() {
            request.tool_call_id = "test-call".to_string();
        }
        request.selected_offer = Some(
            crate::server::tool_execution_binding::SelectedToolOfferSnapshot::new_with_route_digest_and_native(
                &request.tool_name,
                "binding-a",
                crate::server::tool_route_selection::ToolExecutionRouteKind::RequestScopedMcp,
                Some("descriptor-v1".to_string()),
                "native-read",
            ),
        );
        let identity = astra_turn_types::ToolInvocationIdentity::new(
            &request.user_id,
            &request.session_id,
            &request.run_id,
            &request.turn_chain_id,
            &request.tool_call_id,
        )
        .unwrap();
        let decision =
            crate::server::tool_invocation_decision::ToolInvocationDecisionSnapshot::resolve(
                request,
                crate::server::tool_route_selection::ToolExecutionRouteKind::RequestScopedMcp,
                &astra_runtime_env::ToolRegistry::builtins(),
            )
            .unwrap();
        (identity, decision)
    }

    #[tokio::test]
    async fn semantic_freshness_source_is_policy_gated_and_astra_security_scoped() {
        let source = Arc::new(StaticSemanticFreshnessSource {
            calls: AtomicUsize::new(0),
            response: Ok(
                crate::server::semantic_read_freshness::ProviderSemanticFreshnessEvidence::Conditional {
                    facts: vec![astra_turn_types::SemanticFreshnessFact::new(
                        astra_turn_types::SemanticFreshnessScope::Resource,
                        "resource-a",
                        "rev-1",
                    )
                    .unwrap()],
                    protocol: "if-match".to_string(),
                    token: "etag-1".to_string(),
                },
            ),
        });
        let (mut exec, _dir) = test_executor();
        exec.enable_durable_invocations();
        exec.enable_semantic_read_cache(
            source.clone(),
            astra_turn_types::SemanticReadCacheLimits::default(),
        )
        .unwrap();
        let mut eligible = exec.tool_execution_request("public-alias", &json!({"query": "a"}));
        eligible.policy.resolved_provider_policy = Some(semantic_read_provider_policy(
            astra_turn_types::ResolvedSemanticCacheBaseline::FreshnessBound,
        ));
        let (eligible_identity, eligible_decision) = freeze_provider_read_decision(&mut eligible);
        let first_context = exec
            .prepare_semantic_read_condition(&eligible_decision, &eligible_identity, &eligible.args)
            .await
            .expect("available freshness");
        assert_eq!(source.calls.load(Ordering::Relaxed), 1);

        let mut ineligible = exec.tool_execution_request("public-alias", &json!({"query": "a"}));
        ineligible.policy.resolved_provider_policy = Some(semantic_read_provider_policy(
            astra_turn_types::ResolvedSemanticCacheBaseline::Disabled,
        ));
        let (ineligible_identity, ineligible_decision) =
            freeze_provider_read_decision(&mut ineligible);
        assert!(
            exec.prepare_semantic_read_condition(
                &ineligible_decision,
                &ineligible_identity,
                &ineligible.args,
            )
            .await
            .is_none()
        );
        assert_eq!(source.calls.load(Ordering::Relaxed), 1);

        let other_dir = TempDir::new().unwrap();
        let mut other = RuntimeToolExecutor::new(
            other_dir.path().to_path_buf(),
            "other-user".to_string(),
            "other-session".to_string(),
            None,
            None,
        );
        other.enable_durable_invocations();
        other
            .enable_semantic_read_cache(
                source.clone(),
                astra_turn_types::SemanticReadCacheLimits::default(),
            )
            .unwrap();
        let mut other_request =
            other.tool_execution_request("public-alias", &json!({"query": "a"}));
        other_request.policy.resolved_provider_policy = Some(semantic_read_provider_policy(
            astra_turn_types::ResolvedSemanticCacheBaseline::FreshnessBound,
        ));
        let (other_identity, other_decision) = freeze_provider_read_decision(&mut other_request);
        let other_context = other
            .prepare_semantic_read_condition(&other_decision, &other_identity, &other_request.args)
            .await
            .expect("available freshness");
        assert_ne!(
            first_context.freshness.security_scope_id,
            other_context.freshness.security_scope_id
        );
        assert_ne!(
            first_context.freshness.context_id,
            other_context.freshness.context_id
        );

        let same_user_dir = TempDir::new().unwrap();
        let mut same_user_other_session = RuntimeToolExecutor::new(
            same_user_dir.path().to_path_buf(),
            eligible.user_id.clone(),
            "other-session".to_string(),
            None,
            None,
        );
        same_user_other_session.enable_durable_invocations();
        same_user_other_session
            .enable_semantic_read_cache(
                source,
                astra_turn_types::SemanticReadCacheLimits::default(),
            )
            .unwrap();
        let mut same_user_request =
            same_user_other_session.tool_execution_request("public-alias", &json!({"query": "a"}));
        same_user_request.policy.resolved_provider_policy = Some(semantic_read_provider_policy(
            astra_turn_types::ResolvedSemanticCacheBaseline::FreshnessBound,
        ));
        let (same_user_identity, same_user_decision) =
            freeze_provider_read_decision(&mut same_user_request);
        let same_user_context = same_user_other_session
            .prepare_semantic_read_condition(
                &same_user_decision,
                &same_user_identity,
                &same_user_request.args,
            )
            .await
            .expect("available freshness");
        assert_ne!(
            first_context.freshness.security_scope_id,
            same_user_context.freshness.security_scope_id
        );
        assert_ne!(
            first_context.freshness.context_id,
            same_user_context.freshness.context_id
        );
    }

    #[test]
    fn production_semantic_cache_wiring_requires_capability_and_durable_ledger() {
        let (mut exec, _dir) = test_executor();
        assert_eq!(
            exec.configure_semantic_read_cache(
                ProviderSemanticFreshnessRegistry::default(),
                astra_turn_types::SemanticReadCacheLimits::default(),
            )
            .unwrap(),
            SemanticReadCacheActivation::DisabledNoCapabilities
        );
        assert!(exec.semantic_read_observation_store.is_none());
        assert!(exec.semantic_read_freshness_source.is_none());

        let source = Arc::new(StaticSemanticFreshnessSource {
            calls: AtomicUsize::new(0),
            response: Ok(ProviderSemanticFreshnessEvidence::Unavailable),
        });
        let mut missing_ledger_registry = ProviderSemanticFreshnessRegistry::default();
        missing_ledger_registry
            .register(
                astra_turn_types::ProviderBindingRef::new("binding-a").unwrap(),
                source.clone(),
            )
            .unwrap();
        assert!(
            exec.configure_semantic_read_cache(
                missing_ledger_registry,
                astra_turn_types::SemanticReadCacheLimits::default(),
            )
            .unwrap_err()
            .contains("durable invocation ledger")
        );
        assert!(exec.semantic_read_observation_store.is_none());

        exec.enable_durable_invocations();
        let mut registry = ProviderSemanticFreshnessRegistry::default();
        registry
            .register(
                astra_turn_types::ProviderBindingRef::new("binding-a").unwrap(),
                source,
            )
            .unwrap();
        assert_eq!(
            exec.configure_semantic_read_cache(
                registry,
                astra_turn_types::SemanticReadCacheLimits::default(),
            )
            .unwrap(),
            SemanticReadCacheActivation::Enabled { binding_count: 1 }
        );
        assert!(exec.semantic_read_observation_store.is_some());
        assert!(exec.semantic_read_freshness_source.is_some());
    }

    #[tokio::test]
    async fn missing_or_invalid_freshness_evidence_executes_uncached() {
        let (mut exec, _dir) = test_executor();
        exec.enable_durable_invocations();
        exec.enable_semantic_read_cache_store_for_test(
            astra_turn_types::SemanticReadCacheLimits::default(),
        )
        .unwrap();
        let mut missing = exec.tool_execution_request("public-alias", &Value::Null);
        missing.policy.resolved_provider_policy = Some(semantic_read_provider_policy(
            astra_turn_types::ResolvedSemanticCacheBaseline::FreshnessBound,
        ));
        let (missing_identity, missing_decision) = freeze_provider_read_decision(&mut missing);
        assert!(
            exec.prepare_semantic_read_condition(
                &missing_decision,
                &missing_identity,
                &missing.args,
            )
            .await
            .is_none()
        );

        let invalid_source = Arc::new(StaticSemanticFreshnessSource {
            calls: AtomicUsize::new(0),
            response: Ok(
                crate::server::semantic_read_freshness::ProviderSemanticFreshnessEvidence::Conditional {
                    facts: Vec::new(),
                    protocol: "if-match".to_string(),
                    token: "etag-1".to_string(),
                },
            ),
        });
        exec.enable_semantic_read_cache(
            invalid_source,
            astra_turn_types::SemanticReadCacheLimits::default(),
        )
        .unwrap();
        assert!(
            exec.prepare_semantic_read_condition(
                &missing_decision,
                &missing_identity,
                &missing.args,
            )
            .await
            .is_none()
        );
    }

    #[test]
    fn capacity_provider_coverage_reports_request_scoped_mcp_schema_without_binding() {
        let (exec, _dir) = test_executor();
        exec.set_request_scoped_mcp_schemas(vec![json!({
            "type": "function",
            "function": {
                "name": "mcp__calculator",
                "description": "Evaluate arithmetic expression.",
                "parameters": {"type": "object", "properties": {}}
            }
        })]);

        let coverage = exec.capacity_provider_coverage();
        let mcp = provider_coverage_status(&coverage, "request_scoped_mcp");

        assert_eq!(mcp.status, "unbound");
        assert_eq!(
            mcp.unavailable_reason.as_deref(),
            Some("no_request_scoped_mcp_runtime_binding")
        );
        assert!(mcp.capabilities.is_empty());
    }

    #[test]
    fn capacity_provider_coverage_reports_request_scoped_mcp_ready_when_bound() {
        let (mut exec, _dir) = test_executor();
        exec.set_request_scoped_mcp_schemas(vec![json!({
            "type": "function",
            "function": {
                "name": "mcp__calculator",
                "description": "Evaluate arithmetic expression.",
                "parameters": {"type": "object", "properties": {}}
            }
        })]);
        exec.set_agent_binding_mcp(Arc::new(
            crate::server::runtime_mcp::AgentBindingMcpRuntime::for_tests(
                "calculator",
                &["mcp__calculator"],
            ),
        ));

        let coverage = exec.capacity_provider_coverage();
        let mcp = provider_coverage_status(&coverage, "request_scoped_mcp");

        assert_eq!(mcp.status, "ready");
        assert!(mcp.unavailable_reason.is_none());
        assert_eq!(mcp.capabilities, vec!["mcp__calculator".to_string()]);

        let metadata = exec.binding_metadata();
        let metadata_coverage = metadata["capacity_provider_coverage"]
            .as_array()
            .expect("binding metadata should include provider coverage");
        let mcp_metadata = metadata_coverage
            .iter()
            .find(|provider| provider["provider_type"].as_str() == Some("request_scoped_mcp"))
            .expect("binding metadata should include request-scoped MCP provider coverage");
        assert_eq!(mcp_metadata["status"].as_str(), Some("ready"));
        assert_eq!(
            mcp_metadata["capabilities"][0].as_str(),
            Some("mcp__calculator")
        );
    }

    #[test]
    fn capacity_provider_coverage_sorts_request_scoped_mcp_capabilities() {
        let (mut exec, _dir) = test_executor();
        exec.set_request_scoped_mcp_schemas(vec![
            json!({
                "type": "function",
                "function": {
                    "name": "mcp__zeta__query",
                    "description": "Zeta query.",
                    "parameters": {"type": "object", "properties": {}}
                }
            }),
            json!({
                "type": "function",
                "function": {
                    "name": "mcp__alpha__query",
                    "description": "Alpha query.",
                    "parameters": {"type": "object", "properties": {}}
                }
            }),
        ]);
        exec.set_agent_binding_mcp(Arc::new(
            crate::server::runtime_mcp::AgentBindingMcpRuntime::for_tests(
                "docs",
                &["mcp__alpha__query", "mcp__zeta__query"],
            ),
        ));

        let coverage = exec.capacity_provider_coverage();
        let mcp = provider_coverage_status(&coverage, "request_scoped_mcp");

        assert_eq!(
            mcp.capabilities,
            vec![
                "mcp__alpha__query".to_string(),
                "mcp__zeta__query".to_string()
            ]
        );
    }

    #[test]
    fn ready_request_scoped_mcp_schemas_are_sorted_for_cache_stability() {
        let (mut exec, _dir) = test_executor();
        exec.set_request_scoped_mcp_schemas(vec![
            json!({
                "type": "function",
                "function": {
                    "name": "mcp__zeta__query",
                    "description": "Zeta query.",
                    "parameters": {"type": "object", "properties": {}}
                }
            }),
            json!({
                "type": "function",
                "function": {
                    "name": "mcp__alpha__query",
                    "description": "Alpha query.",
                    "parameters": {"type": "object", "properties": {}}
                }
            }),
        ]);
        exec.set_agent_binding_mcp(Arc::new(
            crate::server::runtime_mcp::AgentBindingMcpRuntime::for_tests(
                "docs",
                &["mcp__alpha__query", "mcp__zeta__query"],
            ),
        ));

        let schemas = exec.ready_request_scoped_mcp_schemas();
        let names: Vec<_> = schemas.iter().filter_map(tool_schema_name).collect();

        assert_eq!(names, vec!["mcp__alpha__query", "mcp__zeta__query"]);
    }

    #[test]
    fn tool_search_pool_is_byte_stable_for_permuted_request_scoped_mcp_schemas() {
        let alpha = json!({
            "type": "function",
            "function": {
                "name": "mcp__alpha__query",
                "description": "Alpha query.",
                "parameters": {"type": "object", "properties": {}}
            }
        });
        let zeta = json!({
            "type": "function",
            "function": {
                "name": "mcp__zeta__query",
                "description": "Zeta query.",
                "parameters": {"type": "object", "properties": {}}
            }
        });

        let (mut first, _first_dir) = test_executor();
        first.set_request_scoped_mcp_schemas(vec![zeta.clone(), alpha.clone()]);
        first.set_agent_binding_mcp(Arc::new(
            crate::server::runtime_mcp::AgentBindingMcpRuntime::for_tests(
                "docs",
                &["mcp__alpha__query", "mcp__zeta__query"],
            ),
        ));

        let (mut second, _second_dir) = test_executor();
        second.set_request_scoped_mcp_schemas(vec![alpha, zeta]);
        second.set_agent_binding_mcp(Arc::new(
            crate::server::runtime_mcp::AgentBindingMcpRuntime::for_tests(
                "docs",
                &["mcp__alpha__query", "mcp__zeta__query"],
            ),
        ));

        let first_pool = first.current_tool_search_pool_schemas();
        let second_pool = second.current_tool_search_pool_schemas();

        assert_eq!(
            serde_json::to_vec(&first_pool).expect("serialize first tool_search pool"),
            serde_json::to_vec(&second_pool).expect("serialize second tool_search pool"),
            "tool_search must not depend on request-scoped MCP list_tools order"
        );
    }

    #[tokio::test]
    async fn service_unready_tools_are_not_advertised_or_executable() {
        let (exec, _dir) = test_executor();

        assert!(
            exec.has_runtime_binding("reflect"),
            "reflect does not need an executor binding; it falls back to local snapshot data"
        );
        assert!(
            exec.tool_runtime_ready("reflect"),
            "reflect must be runtime-ready without a configured reflect service; \
             the handler provides local fallback via introspect snapshot"
        );
        let names = schema_name_set(exec.tool_schemas());
        assert!(
            names.contains("reflect"),
            "reflect must be advertised even without a configured reflect service; \
             its handler falls back to local snapshot data: {names:?}"
        );

        let result = exec
            .execute_with_metadata("reflect", &json!({"topic": "execution"}))
            .await;
        // The unconfigured service path is exercised inside the handler which
        // either returns a local snapshot summary or a structured error.
        assert!(!result.output.is_empty(), "{result:?}");
    }

    #[tokio::test]
    async fn service_ready_tools_are_advertised_and_execute_through_shared_admission() {
        let (exec, _dir) = test_executor();
        let exec = exec.with_reflect_service(Arc::new(ReadyReflectService));

        assert!(
            exec.tool_runtime_ready("reflect"),
            "configured reflect service should make reflect runtime-ready"
        );
        let names = schema_name_set(exec.tool_schemas());
        assert!(
            names.contains("reflect"),
            "runtime-ready reflect should remain prompt-visible"
        );

        let result = exec
            .execute_with_metadata("reflect", &json!({"topic": "execution"}))
            .await;
        assert!(!result.is_error, "{result:?}");
        assert!(result.output.contains("reflect ready"), "{}", result.output);
    }

    #[tokio::test]
    async fn server_only_reflect_report_includes_runtime_provider_coverage() {
        let dir = TempDir::new().unwrap();
        let exec = RuntimeToolExecutor::new(
            dir.path().to_path_buf(),
            "test-user".into(),
            "test-session".into(),
            None,
            None,
        )
        .with_reflect_service(Arc::new(ReadyReflectService));

        let names = schema_name_set(exec.tool_schemas());
        assert!(names.contains("reflect"));
        assert!(
            !names.contains("bash"),
            "server-only reflect must not imply workspace/process executor tools: {names:?}"
        );

        let result = exec
            .execute_with_metadata("reflect", &json!({"topic": "execution"}))
            .await;

        assert!(!result.is_error, "{result:?}");
        let report: Value =
            serde_json::from_str(&result.output).expect("reflect should return JSON report");
        let providers = report["data_coverage"]["providers"]
            .as_object()
            .expect("reflect report should include data coverage providers");

        for (provider, status) in [
            ("runtime_provider:server_service", "ready"),
            ("runtime_provider:control_plane", "ready"),
            ("runtime_provider:sandbox", "unbound"),
            ("runtime_provider:request_scoped_mcp", "unbound"),
        ] {
            assert_eq!(
                providers
                    .get(provider)
                    .and_then(|coverage| coverage["status"].as_str()),
                Some(status),
                "reflect report must expose {provider}={status}: {}",
                result.output
            );
        }
        assert_eq!(
            providers["runtime_provider:sandbox"]["reason"].as_str(),
            Some("no_workspace_provider_bound"),
            "reflect should make the missing workspace executor explicit: {}",
            result.output
        );
    }

    #[tokio::test]
    async fn notify_executes_from_tool_engine_registry() {
        let (exec, _dir) = test_executor();
        assert!(
            exec.tool_engine.contains("notify"),
            "notify should be registered in ToolEngine for server-local execution"
        );

        let result = exec
            .execute_with_metadata("notify", &json!({"message": " shipped "}))
            .await;

        assert!(!result.is_error, "{result:?}");
        assert_eq!(result.output, "Notification: shipped");
        let metadata = result
            .metadata
            .expect("binding metadata should be attached");
        assert!(
            metadata.contains_key("runtime_environment"),
            "execute_with_metadata should still wrap ToolEngine results with runtime metadata"
        );
    }

    #[tokio::test]
    async fn notify_rejects_empty_message_from_tool_engine_registry() {
        let (exec, _dir) = test_executor();

        let result = exec
            .execute_with_metadata("notify", &json!({"message": "   "}))
            .await;

        assert_tool_invalid_args(&result);
    }

    #[tokio::test]
    async fn web_search_is_registered_as_a_server_tool_engine_handler() {
        let (exec, _dir) = test_executor();
        assert!(
            exec.tool_engine.contains("web_search"),
            "web_search should be registered in ToolEngine for server-local execution"
        );
    }

    #[tokio::test]
    async fn web_search_missing_query_is_error_from_tool_engine_registry() {
        let (exec, _dir) = test_executor();

        let result = exec
            .execute_with_metadata("web_search", &json!({"engine": "github"}))
            .await;

        assert_tool_invalid_args(&result);
    }

    #[tokio::test]
    async fn read_only_delegate_tools_execute_from_tool_engine_registry() {
        let (exec, dir) = test_executor();
        for name in [
            "web_fetch",
            "read_file",
            "list_dir",
            "grep",
            "glob",
            "symbols",
        ] {
            assert!(
                exec.tool_engine.contains(name),
                "{name} should be registered in ToolEngine for server-local execution"
            );
        }

        std::fs::write(dir.path().join("notes.txt"), "alpha beta\n").unwrap();
        std::fs::write(
            dir.path().join("lib.rs"),
            "pub fn sample_symbol() -> usize { 1 }\n",
        )
        .unwrap();

        let read = exec
            .execute_with_metadata("read_file", &json!({"path": "notes.txt"}))
            .await;
        assert!(!read.is_error, "{read:?}");
        assert!(read.output.contains("alpha beta"), "{read:?}");

        let list = exec
            .execute_with_metadata("list_dir", &json!({"path": "."}))
            .await;
        assert!(!list.is_error, "{list:?}");
        assert!(list.output.contains("notes.txt"), "{list:?}");

        let grep = exec
            .execute_with_metadata("grep", &json!({"pattern": "alpha", "path": "."}))
            .await;
        assert!(!grep.is_error, "{grep:?}");
        assert!(grep.output.contains("notes.txt"), "{grep:?}");

        let glob = exec
            .execute_with_metadata("glob", &json!({"pattern": "*.txt"}))
            .await;
        assert!(!glob.is_error, "{glob:?}");
        assert!(glob.output.contains("notes.txt"), "{glob:?}");

        let symbols = exec
            .execute_with_metadata("symbols", &json!({"path": "lib.rs"}))
            .await;
        assert!(!symbols.is_error, "{symbols:?}");
        assert!(symbols.output.contains("sample_symbol"), "{symbols:?}");

        let web_fetch = exec.execute_with_metadata("web_fetch", &json!({})).await;
        assert_tool_invalid_args(&web_fetch);
        assert!(
            web_fetch
                .metadata
                .as_ref()
                .is_some_and(|metadata| metadata.contains_key("runtime_environment")),
            "ToolEngine delegate errors should still receive execution metadata"
        );
    }

    #[tokio::test]
    async fn write_tools_execute_from_tool_engine_registry() {
        let (exec, dir) = test_executor();
        for name in ["write_file", "str_replace"] {
            assert!(
                exec.tool_engine.contains(name),
                "{name} should be registered in ToolEngine for server-local execution"
            );
        }

        let write = exec
            .execute_with_metadata(
                "write_file",
                &json!({"path": "note.txt", "content": "alpha beta gamma\n"}),
            )
            .await;
        assert!(!write.is_error, "{write:?}");
        assert_eq!(
            std::fs::read_to_string(dir.path().join("note.txt")).unwrap(),
            "alpha beta gamma\n"
        );

        let replace = exec
            .execute_with_metadata(
                "str_replace",
                &json!({"path": "note.txt", "old_str": "beta", "new_str": "BETA"}),
            )
            .await;
        assert!(!replace.is_error, "{replace:?}");
        assert_eq!(
            std::fs::read_to_string(dir.path().join("note.txt")).unwrap(),
            "alpha BETA gamma\n"
        );

        let multi = exec
            .execute_with_metadata(
                "str_replace",
                &json!({
                    "path": "note.txt",
                    "edits": [
                        {"old_str": "alpha", "new_str": "ALPHA"},
                        {"old_str": "gamma", "new_str": "GAMMA"}
                    ]
                }),
            )
            .await;
        assert!(!multi.is_error, "{multi:?}");
        assert_eq!(
            std::fs::read_to_string(dir.path().join("note.txt")).unwrap(),
            "ALPHA BETA GAMMA\n"
        );

        let delete = exec
            .execute_with_metadata("write_file", &json!({"path": "note.txt", "delete": true}))
            .await;
        assert!(!delete.is_error, "{delete:?}");
        assert!(!dir.path().join("note.txt").exists());

        let missing_path = exec
            .execute_with_metadata("write_file", &json!({"content": "missing path"}))
            .await;
        assert_tool_invalid_args(&missing_path);
        assert!(
            missing_path
                .metadata
                .as_ref()
                .is_some_and(|metadata| metadata.contains_key("runtime_environment")),
            "ToolEngine write errors should still receive execution metadata"
        );
    }

    #[tokio::test]
    async fn get_agent_info_executes_from_context_aware_tool_engine_handler() {
        let (exec, _dir) = test_executor();
        assert!(
            exec.tool_engine.contains("get_agent_info"),
            "get_agent_info should be registered in ToolEngine as a context-aware handler"
        );

        let result = exec
            .execute_with_metadata("get_agent_info", &json!({"dimension": "identity"}))
            .await;

        assert!(!result.is_error, "{result:?}");
        let value: Value = serde_json::from_str(&result.output).expect("agent info JSON");
        assert_eq!(value["name"], "astra");
        assert_eq!(value["user_id"], exec.user_id);
        assert_eq!(value["session_id"], exec.session_id);
        let metadata = result
            .metadata
            .expect("binding metadata should be attached");
        assert!(
            metadata.contains_key("runtime_environment"),
            "execute_with_metadata should still wrap context-aware ToolEngine results"
        );
    }

    #[tokio::test]
    async fn get_agent_info_capability_uses_current_runtime_binding_from_tool_engine() {
        let (mut exec, _dir) = test_executor();
        exec.set_execution_bindings(
            WorkspaceBinding {
                kind: WorkspaceBindingKind::None,
                display_name: "No file environment".to_string(),
                cwd: None,
                authority: WorkspaceAuthority::None,
            },
            ExecutorBinding::server_local(),
        );

        let result = exec
            .execute_with_metadata("get_agent_info", &json!({"dimension": "capability"}))
            .await;

        assert!(!result.is_error, "{result:?}");
        let value: Value = serde_json::from_str(&result.output).expect("agent info JSON");
        let tools = value["tools"]
            .as_array()
            .expect("tools should be an array")
            .iter()
            .filter_map(Value::as_str)
            .collect::<std::collections::HashSet<_>>();
        assert!(tools.contains("tool_search"));
        assert!(tools.contains("get_agent_info"));
        assert!(
            !tools.contains("bash"),
            "project tools must stay hidden when the binding has no workspace runtime"
        );
    }

    #[tokio::test]
    async fn introspect_executes_from_tool_engine_without_snapshot() {
        let (exec, _dir) = test_executor();
        assert!(
            exec.tool_engine.contains("introspect"),
            "introspect should be registered in ToolEngine as a context-aware diagnostics handler"
        );

        let result = exec.execute_with_metadata("introspect", &json!({})).await;

        assert!(!result.is_error, "{result:?}");
        assert!(
            result.output.contains("## Current Runtime Snapshot"),
            "{result:?}"
        );
        assert!(
            result
                .metadata
                .as_ref()
                .is_some_and(|metadata| metadata.contains_key("runtime_environment")),
            "ToolEngine introspect results should still receive execution metadata"
        );
    }

    #[tokio::test]
    async fn server_introspect_reads_remote_context_history_without_a_local_transcript() {
        let (exec, _workspace) = test_executor();
        let store =
            Arc::new(crate::server::explain_analyze_artifact::tests::MemoryStore::default());
        let id = uuid::Uuid::new_v4().to_string();
        let transcript =
            serde_json::to_string(&json!([{"role":"user","content":"remote exact evidence"}]))
                .unwrap();
        crate::server::context_history_artifact::persist(
            store.as_ref(),
            &exec.user_id,
            &id,
            astra_turn_types::ContextHistoryArtifactV1::new(
                &exec.session_id,
                "earlier-run",
                1,
                transcript.clone(),
            )
            .unwrap(),
        )
        .await
        .unwrap();
        let exec = exec.with_test_session_artifact_store(store);
        let result = exec.execute_with_metadata("introspect", &json!({"artifact":format!("{}{id}", astra_turn_types::CONTEXT_HISTORY_ARTIFACT_URI_PREFIX)})).await;
        assert!(!result.is_error, "{result:?}");
        assert!(result.output.contains(&transcript));
        assert!(result.output.contains("<context-history-artifact>"));
    }

    #[tokio::test]
    async fn server_introspect_recovers_only_owner_scoped_tool_result_artifacts() {
        let sessions = TempDir::new().unwrap();
        let _guard = astra_services::session_journal::JournalDirGuard::new(sessions.path());
        let (exec, _workspace) = test_executor();
        let owner = astra_services::OwnerScope::user(&exec.user_id).unwrap();
        let store = astra_services::local_session_artifact_store();
        let session_dir = astra_services::SessionArtifactStore::session_dir_for_owner(
            &store,
            &owner,
            &exec.session_id,
        )
        .expect("runtime owner and session resolve to a private artifact directory");
        let content = "server-owned evidence 😀\n".repeat(3_000);
        let persisted = astra_turn_core::tool_result_storage::persist_tool_result_with_descriptor(
            &session_dir,
            "run-server-artifact",
            "call-server-artifact",
            "git",
            &content,
        )
        .expect("setup must persist a recoverable result in the runtime owner's session");
        let artifact =
            astra_turn_core::tool_result_storage::session_tool_result_artifact_uri_for_descriptor(
                &persisted.descriptor,
            );

        let found = exec
            .execute_with_metadata(
                "introspect",
                &json!({"artifact":artifact,"find":"evidence","offset":20,"max_bytes":8}),
            )
            .await;
        let hit = content.match_indices("evidence").nth(1).unwrap().0;
        assert!(
            !found.is_error
                && found
                    .output
                    .contains(&format!("Bytes: [{hit}..{})", hit + 8)),
            "{found:?}"
        );
        let unsupported = exec
            .execute_with_metadata(
                "introspect",
                &json!({"explain":{"target":"previous"},"find":"evidence"}),
            )
            .await;
        assert!(
            unsupported.is_error && unsupported.output.contains("omit find"),
            "{unsupported:?}"
        );
        let result = exec
            .execute_with_metadata(
                "introspect",
                &json!({
                    "artifact": artifact,
                    "max_bytes": 31,
                }),
            )
            .await;
        assert!(!result.is_error, "{result:?}");
        assert!(result.output.contains("<tool-result-window>"), "{result:?}");
        assert!(
            result.output.contains("server-owned evidence"),
            "{result:?}"
        );
        assert!(
            result.output.contains("Continue with introspect("),
            "{result:?}"
        );
        assert!(
            !result
                .output
                .contains(sessions.path().to_string_lossy().as_ref()),
            "model output must never disclose the physical owner/session path: {result:?}"
        );
    }

    #[tokio::test]
    async fn server_only_introspect_json_preserves_provider_coverage_graph() {
        let dir = TempDir::new().unwrap();
        let exec = RuntimeToolExecutor::new(
            dir.path().to_path_buf(),
            "test-user".into(),
            "test-session".into(),
            None,
            None,
        );
        let provider_coverage = exec.capacity_provider_coverage();
        exec.update_introspect_snapshot(astra_turn_core::introspect::IntrospectSnapshot {
            capacity_provider_coverage: provider_coverage,
            ..Default::default()
        });

        let result = exec
            .execute_with_metadata("introspect", &json!({"format": "json"}))
            .await;

        assert!(!result.is_error, "{result:?}");
        let report: Value =
            serde_json::from_str(&result.output).expect("introspect should return JSON report");
        let observations = report["observations"]
            .as_array()
            .expect("json report should include observations");

        for expected in [
            "server_service:ready",
            "control_plane:ready",
            "sandbox:unbound (workspace executor not bound)",
            "request_scoped_mcp:unbound",
        ] {
            assert!(
                observations.iter().any(|observation| {
                    observation["kind"] == "capacity_provider"
                        && observation["summary"]
                            .as_str()
                            .is_some_and(|summary| summary.contains(expected))
                }),
                "server-only introspect observations must expose provider coverage `{expected}`: {}",
                result.output
            );
        }

        let graph_nodes = report["graph_slice"]["nodes"]
            .as_array()
            .expect("json report should include graph nodes");
        assert!(
            graph_nodes.iter().any(|node| {
                node["label"] == "capacity_provider"
                    && node["summary"]
                        .as_str()
                        .is_some_and(|summary| summary.contains("server_service:ready"))
            }),
            "provider coverage must be reachable in the introspect evidence graph: {}",
            result.output
        );
        assert!(
            graph_nodes.iter().any(|node| {
                node["label"] == "observed_evidence"
                    && node["summary"].as_str().is_some_and(|summary| {
                        summary.contains("runtime_feedback=not_yet_observed")
                    })
            }),
            "runtime snapshot evidence should stay linked in the graph: {}",
            result.output
        );
    }

    #[tokio::test]
    async fn session_state_tools_execute_from_tool_engine_registry() {
        let (exec, _dir) = test_executor();
        for name in ["compress_context", "rollback_session_state"] {
            assert!(
                exec.tool_engine.contains(name),
                "{name} should be registered in ToolEngine for server-local execution"
            );
        }

        let compress = exec
            .execute_with_metadata("compress_context", &json!({}))
            .await;
        assert!(!compress.is_error, "{compress:?}");
        let receipt: Value = serde_json::from_str(&compress.output).expect("compaction receipt");
        assert_eq!(
            receipt,
            json!({"status": "requested", "when": "before_next_model_call"})
        );
        assert!(
            compress
                .metadata
                .as_ref()
                .is_some_and(|metadata| metadata.contains_key("runtime_environment")),
            "The compaction request should carry execution metadata"
        );

        let rollback = exec
            .execute_with_metadata("rollback_session_state", &json!({"scope": "list"}))
            .await;
        assert!(!rollback.is_error, "{rollback:?}");
        let value: Value = serde_json::from_str(&rollback.output).expect("rollback list JSON");
        assert_eq!(value["success"], true);
        assert_eq!(value["scope"], "list");
        assert_eq!(value["total_entries"], 0);
        assert!(
            rollback
                .metadata
                .as_ref()
                .is_some_and(|metadata| metadata.contains_key("runtime_environment")),
            "ToolEngine rollback_session_state results should still receive execution metadata"
        );
    }

    #[tokio::test]
    async fn matrixone_tools_execute_from_tool_engine_registry() {
        let (exec, _dir) = test_executor();
        for name in ["mo_query", "rollback_database_snapshots"] {
            assert!(
                exec.tool_engine.contains(name),
                "{name} should be registered in ToolEngine for server-local execution"
            );
        }

        let mo_query_missing_sql = exec.execute_with_metadata("mo_query", &json!({})).await;
        assert_tool_invalid_args(&mo_query_missing_sql);
        assert!(
            mo_query_missing_sql
                .metadata
                .as_ref()
                .is_some_and(|metadata| metadata.contains_key("runtime_environment")),
            "ToolEngine MatrixOne errors should still receive execution metadata"
        );

        let rollback_missing_snapshot = exec
            .execute_with_metadata("rollback_database_snapshots", &json!({"scope": "snapshot"}))
            .await;
        assert!(
            rollback_missing_snapshot.is_error,
            "{rollback_missing_snapshot:?}"
        );
        let value: Value =
            serde_json::from_str(&rollback_missing_snapshot.output).expect("rollback JSON");
        assert_eq!(value["success"], false);
        assert_eq!(value["scope"], "snapshot");
        assert!(
            value["error"]
                .as_str()
                .unwrap_or_default()
                .contains("missing 'snapshot_id'")
        );
    }

    #[test]
    fn tool_engine_handlers_are_schema_and_runtime_registry_backed() {
        let (exec, _dir) = test_executor_with_agent_context_and_reflect_service();
        let schema_names = schema_name_set(exec.tool_schemas());
        let registry = astra_runtime_env::ToolRegistry::builtins();

        for handler_name in exec.tool_engine.handler_names() {
            let runtime_spec = registry.get(handler_name).unwrap_or_else(|| {
                panic!("ToolEngine handler `{handler_name}` has no runtime capability spec")
            });
            let work_service_unavailable = astra_turn_core::tool::registry::meta::tool_meta(
                handler_name,
            )
            .is_some_and(|meta| {
                meta.requires.iter().any(|capability| {
                    matches!(
                        capability,
                        astra_turn_core::capability::Capability::WorkPlanning
                            | astra_turn_core::capability::Capability::WorkLifecycle
                    )
                })
            }) && !exec.work_service_available();
            if work_service_unavailable {
                continue;
            }
            if (handler_name == "run_script"
                && (cfg!(not(unix)) || !astra_sandbox::process_scope_available()))
                || runtime_spec.requires_explicit_user_enablement()
            {
                continue;
            }
            assert!(
                schema_names.contains(handler_name),
                "ToolEngine handler `{handler_name}` must have a model-visible schema"
            );
        }
    }

    #[test]
    fn visible_server_tools_have_local_execution_handlers() {
        let (exec, _dir) = test_executor();
        let schema_names = schema_name_set(exec.tool_schemas());
        for name in ["skill", "discover_skills"] {
            assert!(!schema_names.contains(name));
            assert!(!exec.tool_engine.contains(name));
            assert!(exec.provider_visible_runtime_tool_names().contains(name));
        }
        let missing = schema_names
            .into_iter()
            .filter(|schema_name| !exec.tool_engine.contains(schema_name))
            .collect::<Vec<_>>();

        assert!(
            missing.is_empty(),
            "model-visible server tools without local ToolEngine handlers: {missing:?}"
        );
    }

    #[test]
    fn handler_registry_covers_all_server_control_plane_and_runtime_tools() {
        let (exec, _dir) = test_executor_with_agent_context_and_reflect_service();
        let mut schema_names = schema_name_set(exec.tool_schemas());
        // Agent dispatch carries private execution facts outside ToolEngine.
        // Its real route is exercised by agent_tools_execute_through_canonical_runtime_dispatch
        // and admitted_nonbuiltin_profile_reaches_child_executor_through_public_tool_boundary.
        for name in ["agent", "agent_fanout"] {
            assert!(schema_names.remove(name));
            assert!(!exec.tool_engine.contains(name));
        }

        // Every handler has a schema unless its capability is unavailable.
        let handler_names: Vec<_> = exec.tool_engine.handler_names().map(String::from).collect();
        let unclassified: Vec<_> = handler_names
            .iter()
            .filter(|n| {
                if *n == "run_script"
                    && (cfg!(not(unix)) || !astra_sandbox::process_scope_available())
                {
                    return false;
                }
                let work_service_unavailable =
                    astra_turn_core::tool::registry::meta::tool_meta(n).is_some_and(|meta| {
                        meta.requires.iter().any(|capability| {
                            matches!(
                                capability,
                                astra_turn_core::capability::Capability::WorkPlanning
                                    | astra_turn_core::capability::Capability::WorkLifecycle
                            )
                        })
                    }) && !exec.work_service_available();
                if work_service_unavailable {
                    return false;
                }
                !schema_names.contains(*n)
                    && !astra_runtime_env::is_mcp_namespaced_tool_name(n)
                    && !astra_runtime_env::ToolRegistry::builtins()
                        .get(n)
                        .is_some_and(astra_runtime_env::ToolSpec::requires_explicit_user_enablement)
            })
            .cloned()
            .collect();
        assert!(
            unclassified.is_empty(),
            "handlers without corresponding schema: {unclassified:?}"
        );

        // Every remaining visible schema has a registered local handler.
        let all_handled: Vec<_> = schema_names
            .iter()
            .filter(|n| !exec.tool_engine.contains(n))
            .cloned()
            .collect();
        assert!(
            all_handled.is_empty(),
            "schema↔handler mismatch: {all_handled:?}"
        );
    }

    #[test]
    fn route_selection_server_local_adapter_inventory_matches_tool_engine() {
        let (exec, _dir) = test_executor();

        for name in crate::server::tool_route_selection::SERVER_LOCAL_RUNTIME_TOOL_NAMES {
            assert!(
                exec.tool_engine.contains(name),
                "route selection marks `{name}` as server-local, but ToolEngine has no handler"
            );
        }

        for name in ["lsp", "powershell", "skill"] {
            assert!(
                !exec.tool_engine.contains(name),
                "{name} must not be treated as a normal server-local ToolEngine handler"
            );
        }
    }

    #[test]
    fn cloud_tool_execution_request_carries_workspace_record() {
        let (mut exec, _dir) = test_executor();
        exec.set_workspace_record(Some(WorkspaceRecord {
            workspace_id: "workspace-run-1".to_string(),
            owner_scope: astra_runtime_env::WorkspaceOwnerScope::Tenant,
            kind: astra_runtime_env::WorkspaceBindingKind::CloudWorkspace,
            authority: astra_runtime_env::WorkspaceAuthority::ReadWrite,
            root_or_volume_ref: "/cloud/checkouts/workspace-run-1".to_string(),
            source: astra_runtime_env::WorkspaceSource::GitCheckout {
                repository: "https://example.com/org/repo.git".to_string(),
                reference: None,
            },
            persistence: astra_runtime_env::WorkspacePersistence::Session,
            revision: "rev-1".to_string(),
            display_name: "Cloud checkout".to_string(),
        }));

        let request = exec.tool_execution_request(
            "bash",
            &json!({
                "_run_id": "run-1",
                "_tool_call_id": "call-1",
                "command": "pwd",
            }),
        );

        let record = request.workspace_record.expect("workspace record");
        assert_eq!(record.workspace_id, "workspace-run-1");
        assert_eq!(
            record.root_or_volume_ref,
            "/cloud/checkouts/workspace-run-1"
        );
        assert_eq!(
            record.kind,
            astra_runtime_env::WorkspaceBindingKind::CloudWorkspace
        );
    }

    #[test]
    fn tool_schemas_keep_server_tools_when_edge_executor_is_offline() {
        let (mut exec, _dir) = test_executor_with_agent_context();
        exec.set_execution_bindings(
            WorkspaceBinding::edge_workspace(
                "MacBook Pro",
                "/Users/test/project",
                WorkspaceAuthority::ReadWrite,
            ),
            ExecutorBinding::edge_agent(
                "edge-1",
                "MacBook Pro",
                ToolTransportKind::EdgeWs,
                ExecutorStatus::Offline,
            ),
        );

        let names = schema_name_set(exec.tool_schemas());

        for visible in ["agent", "tool_search", "memory"] {
            assert!(
                names.contains(visible),
                "{visible} should remain visible because it runs on the server"
            );
        }
        for hidden in [
            "bash",
            "read_file",
            "write_file",
            "git",
            "symbols",
            "run_script",
            "web_fetch",
            "web_search",
        ] {
            assert!(
                !names.contains(hidden),
                "{hidden} must be hidden while the edge runtime is offline"
            );
        }
    }

    #[test]
    fn agent_waiting_output_becomes_execution_boundary_blocked_result() {
        let result = agent_tool_result_from_output(
            "agent",
            json!({
                "result_family": "child_result",
                "status": "waiting",
                "agent_id": "reviewer-1",
                "reason": "executor_offline"
            })
            .to_string(),
        );

        assert!(result.is_error);
        let metadata = result.metadata.expect("blocked metadata");
        assert_eq!(metadata["error_kind"], TOOL_ERROR_KIND_EXECUTOR_OFFLINE);
        assert_eq!(metadata["reason"], TOOL_ERROR_KIND_EXECUTOR_OFFLINE);
        assert_eq!(metadata["blocked"], true);
        assert_eq!(metadata["agent_status"], "waiting");
        assert_eq!(metadata["agent_id"], "reviewer-1");
    }

    #[test]
    fn generic_agent_waiting_output_stays_structured_but_not_execution_boundary() {
        let result = agent_tool_result_from_output(
            "agent",
            json!({
                "result_family": "child_result",
                "status": "waiting",
                "agent_id": "reviewer-1",
                "reason": "tool_approval"
            })
            .to_string(),
        );

        assert!(result.is_error);
        let metadata = result.metadata.expect("waiting metadata");
        assert_eq!(metadata["error_kind"], TOOL_ERROR_KIND_AGENT_WAITING);
        assert_eq!(metadata["reason"], "tool_approval");
        assert_eq!(metadata["blocked"], true);
    }

    fn env_guard() -> MutexGuard<'static, ()> {
        static ENV_LOCK: OnceLock<StdMutex<()>> = OnceLock::new();
        ENV_LOCK
            .get_or_init(|| StdMutex::new(()))
            .lock()
            .expect("env lock poisoned")
    }

    struct EnvVarGuard {
        key: &'static str,
        previous: Option<OsString>,
    }

    impl Drop for EnvVarGuard {
        fn drop(&mut self) {
            unsafe {
                match self.previous.take() {
                    Some(value) => std::env::set_var(self.key, value),
                    None => std::env::remove_var(self.key),
                }
            }
        }
    }

    fn set_env_var(key: &'static str, value: impl Into<OsString>) -> EnvVarGuard {
        let previous = std::env::var_os(key);
        unsafe {
            std::env::set_var(key, value.into());
        }
        EnvVarGuard { key, previous }
    }

    #[test]
    fn session_tool_advertises_supported_actions() {
        let names: std::collections::HashSet<String> =
            crate::capabilities::server_builtin_tool_schemas(
                &crate::capabilities::full_server_capabilities_for_tests(),
            )
            .into_iter()
            .filter_map(|schema| {
                schema
                    .pointer("/function/name")
                    .and_then(Value::as_str)
                    .map(str::to_string)
            })
            .collect();

        assert!(
            names.contains("session"),
            "session must be advertised to the web-agent LLM"
        );
        let (exec, _dir) = test_executor();
        assert!(
            exec.supports_server_tool_name("session"),
            "session must be accepted by RuntimeToolExecutor"
        );

        let session_schema = crate::capabilities::server_builtin_tool_schemas(
            &crate::capabilities::full_server_capabilities_for_tests(),
        )
        .into_iter()
        .find(|schema| schema.pointer("/function/name").and_then(Value::as_str) == Some("session"))
        .expect("session schema should exist");
        let actions = session_schema
            .pointer("/function/parameters/properties/action/enum")
            .and_then(Value::as_array)
            .expect("session action enum should exist");
        assert_eq!(actions, &[json!("config"), json!("sleep")]);
    }

    #[tokio::test]
    async fn session_executes_from_tool_engine_registry() {
        let (exec, _dir) = test_executor();
        assert!(
            exec.tool_engine.contains("session"),
            "session should be registered in ToolEngine for server-local execution"
        );

        let result = exec.execute_with_metadata("session", &json!({})).await;
        assert_tool_invalid_args(&result);
        assert!(
            result
                .metadata
                .as_ref()
                .is_some_and(|metadata| metadata.contains_key("runtime_environment")),
            "ToolEngine session errors should still receive execution metadata"
        );
    }

    #[cfg(unix)]
    fn write_fake_mysql(dir: &Path) {
        use std::os::unix::fs::PermissionsExt;

        let script = dir.join("mysql");
        std::fs::write(
            &script,
            include_str!("../../../astra-turn-core/tests/fixtures/mysql_snapshot/mysql.sh"),
        )
        .unwrap();
        let mut perms = std::fs::metadata(&script).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&script, perms).unwrap();
    }

    fn test_executor() -> (RuntimeToolExecutor, TempDir) {
        let dir = TempDir::new().unwrap();
        let mut exec = RuntimeToolExecutor::new(
            dir.path().to_path_buf(),
            "test-user".into(),
            "test-session".into(),
            None,
            None,
        );
        exec.set_execution_bindings(
            WorkspaceBinding::server_sandbox(dir.path()),
            ExecutorBinding::server_local(),
        );
        (exec, dir)
    }

    #[tokio::test(start_paused = true)]
    async fn stalled_invocation_receipt_preserves_the_interruption_cause() {
        use astra_core::ErrorKind;
        use tokio::time::{Instant, timeout};

        let (executor, _dir) = test_executor();
        for kind in [
            ErrorKind::Cancelled,
            ErrorKind::ToolTimeout,
            ErrorKind::BudgetExhausted,
        ] {
            let mut request = executor.tool_execution_request("list_dir", &json!({"path": "."}));
            let cutoff = Instant::now() + Duration::from_millis(10);
            if kind == ErrorKind::BudgetExhausted {
                request.policy.admission_deadline = Some(cutoff.into_std());
            }
            let mut batch =
                ConcurrentToolDispatch::new((kind == ErrorKind::ToolTimeout).then_some(cutoff));
            let cancel = CancellationToken::new();
            let read = batch.read_receipt(
                &request,
                Some(&cancel),
                std::future::pending::<Result<(), std::convert::Infallible>>(),
            );
            tokio::pin!(read);
            assert!(futures_util::poll!(read.as_mut()).is_pending());
            if kind == ErrorKind::Cancelled {
                cancel.cancel();
            }
            let failure = timeout(Duration::from_secs(1), read)
                .await
                .expect("a stalled read must not hold up an interrupted turn")
                .expect_err("the receipt remained unconfirmed");
            let output: Value = serde_json::from_str(&failure.output).unwrap();
            let fields = failure.metadata.unwrap();
            for envelope in [&output, &Value::Object(fields)] {
                assert_eq!(envelope["error_kind"], kind.as_str());
                assert_eq!(envelope["execution_fact"], "unknown");
                assert_eq!(envelope["side_effects_maybe"], false);
                assert_eq!(envelope["retryable"], false);
                assert!(envelope.get("execution_started").is_none());
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn interrupted_receipt_reads_share_one_recovery_window() {
        use astra_core::ErrorKind;
        use tokio::time::{Instant, sleep, timeout_at};

        let (executor, _dir) = test_executor();
        let request = executor.tool_execution_request("list_dir", &json!({"path": "."}));
        let cancel = CancellationToken::new();
        cancel.cancel();
        let mut batch = ConcurrentToolDispatch::new(None);
        let start = Instant::now();
        let first_read = batch
            .read_receipt(&request, Some(&cancel), async {
                sleep(Duration::from_millis(200)).await;
                Ok::<_, std::convert::Infallible>("hot miss")
            })
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first_read, "hot miss");

        let recovery = read_interrupted_invocation_receipt(
            &request,
            ErrorKind::Cancelled.as_str(),
            batch.receipt_deadline(),
            std::future::pending::<Result<(), std::convert::Infallible>>(),
        );
        let failure = timeout_at(start + Duration::from_millis(300), recovery).await;
        assert!(
            failure
                .expect("the follow-up must use the original allowance")
                .is_err()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn queued_receipt_lookup_stops_without_polling_storage_at_cutoff() {
        let (executor, _dir) = test_executor();
        let request = executor.tool_execution_request("list_dir", &json!({"path": "."}));
        let _occupied = invocation_receipt_read_limit()
            .acquire_many(max_concurrent_tool_executions().max(1).try_into().unwrap())
            .await
            .unwrap();
        let cutoff = tokio::time::Instant::now() + Duration::from_millis(10);
        let mut batch = ConcurrentToolDispatch::new(Some(cutoff));
        let lookup = std::future::poll_fn::<Result<(), std::convert::Infallible>, _>(|_| {
            panic!("a receipt read without capacity must not poll storage")
        });
        let result = tokio::time::timeout(
            Duration::from_millis(300),
            batch.read_receipt(&request, None, lookup),
        )
        .await
        .expect("receipt queueing shares the interruption allowance")
        .expect_err("unconfirmed receipt");
        let fields = result.metadata.unwrap();
        assert_eq!(fields["error_kind"], "tool_timeout");
        assert_eq!(fields["execution_fact"], "unknown");
    }

    #[tokio::test(start_paused = true)]
    async fn held_tool_permit_cannot_start_a_transport_after_step_cutoff() {
        let (executor, _dir) = test_executor();
        let request = executor.tool_execution_request("list_dir", &json!({"path": "."}));
        let cutoff = tokio::time::Instant::now() + Duration::from_millis(10);
        let mut batch = ConcurrentToolDispatch::new(Some(cutoff));
        batch.acquire(&request, None).await.unwrap();
        let route = executor.tool_execution_service.routing_decision(&request);
        let boundary = crate::server::tool_route_boundary::ToolRouteBoundary::new(request, route);
        tokio::time::advance(Duration::from_millis(11)).await;

        let result = executor
            .tool_execution_service
            .execute_boundary_with_cancel(&boundary, &executor, None, Some(&mut batch), || {
                panic!("rejected request reached transport")
            })
            .await;
        let fields = result.result.metadata.unwrap();
        assert_eq!(fields["error_kind"], "tool_timeout");
        assert_eq!(fields["execution_fact"], "not_executed");
    }

    #[tokio::test(start_paused = true)]
    async fn expired_dispatch_is_settled_once_and_replayed_without_execution() {
        let (mut exec, dir) = test_executor();
        exec.enable_durable_invocations();
        let deadline = astra_services::runs::ExecutionDeadlineAuthority::from_budget_at(
            astra_services::runs::ExecutionTimeBudget {
                remaining_seconds: 2,
            },
            0,
        )
        .unwrap();
        exec = exec.with_admitted_execution_deadline(Some(deadline));
        let progress = Arc::new(ToolLifecycleProgressCallback::default());
        exec.set_progress_callback(progress.clone());
        let grant = crate::server::tool_execution_binding::ToolPermissionGrantSnapshot {
            source: crate::server::tool_execution_binding::ToolPermissionGrantSource::Policy,
            reason: None,
            updates_hash: None,

            approved_bash_write: None,
        };
        let args = json!({"path": "never-written", "content": "must not execute"});
        let identity = astra_turn_types::ToolInvocationIdentity::new(
            "test-user",
            "test-session",
            "run",
            "chain",
            "expired",
        )
        .unwrap();
        let mut request =
            exec.tool_execution_request_for_invocation(&identity, "write_file", &args, None);
        assert_eq!(
            request.policy.execution_deadline_unix_ms,
            Some(deadline.work_deadline_unix_ms)
        );
        assert_eq!(
            request.policy.admission_deadline,
            Some(deadline.monotonic_work_deadline())
        );
        request.policy.permission_grant = Some(grant.clone());
        request.policy.admission_snapshot = Some(
            exec.tool_execution_service
                .invocation_admission_snapshot(&request)
                .await,
        );
        let snapshot =
            crate::server::tool_invocation_decision::ToolInvocationDecisionSnapshot::resolve(
                &request,
                exec.tool_execution_service.routing_decision(&request),
                exec.tool_execution_service.tool_registry(),
            )
            .unwrap();
        let ledger = exec.invocation_ledger.as_ref().unwrap();
        ledger
            .prepare_for_execution(
                &identity,
                &snapshot.fingerprint(&args).unwrap(),
                &snapshot.durable().unwrap(),
                |_| Ok(()),
            )
            .await
            .unwrap();
        assert_eq!(
            ledger.get(&identity).await.unwrap().unwrap().state,
            astra_turn_types::ToolInvocationState::Prepared
        );
        tokio::time::sleep_until(tokio::time::Instant::from_std(
            deadline.monotonic_work_deadline(),
        ))
        .await;
        let mut record = None;
        for replay in [false, true] {
            let result = exec
                .execute_invocation_with_metadata(
                    "run",
                    "chain",
                    "expired",
                    "write_file",
                    &args,
                    None,
                    Some(&grant),
                )
                .await;
            let fields = result.metadata.as_ref().unwrap();
            assert_eq!(fields["execution_started"], false, "{result:?}");
            assert_eq!(fields["rejection_code"], "execution_time_budget_exhausted");
            let current = exec
                .invocation_ledger
                .as_ref()
                .unwrap()
                .get(&identity)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                current.state,
                astra_turn_types::ToolInvocationState::Rejected
            );
            if replay {
                assert_eq!(record.as_ref(), Some(&current));
            }
            record = Some(current);
        }
        assert_eq!(progress.started.load(Ordering::Relaxed), 0);
        assert!(!dir.path().join("never-written").exists());

        let fresh = exec
            .execute_invocation_with_metadata(
                "run",
                "chain",
                "fresh-expired",
                "write_file",
                &args,
                None,
                Some(&grant),
            )
            .await;
        assert_eq!(fresh.metadata.as_ref().unwrap()["execution_started"], false);
        let fresh_identity = astra_turn_types::ToolInvocationIdentity::new(
            "test-user",
            "test-session",
            "run",
            "chain",
            "fresh-expired",
        )
        .unwrap();
        assert!(
            ledger.get(&fresh_identity).await.unwrap().is_none(),
            "no fresh Prepared row after expiry"
        );

        // A known terminal acknowledgement is delivery, not new dispatch:
        // exhausting WORK must not replace the authoritative replay.
        let acknowledged = astra_turn_types::ToolInvocationIdentity::new(
            "test-user",
            "test-session",
            "run",
            "chain",
            "acknowledged",
        )
        .unwrap();
        ledger
            .prepare_for_execution(
                &acknowledged,
                &snapshot.fingerprint(&args).unwrap(),
                &snapshot.durable().unwrap(),
                |_| Ok(()),
            )
            .await
            .unwrap();
        let crate::server::tool_invocation_runtime::InvocationBeginDisposition::Execute {
            owner_id,
            ..
        } = ledger.dispatch_prepared(&acknowledged).await.unwrap()
        else {
            panic!("claim acknowledged invocation")
        };
        ledger
            .finish(
                &acknowledged,
                &owner_id,
                astra_tools::ToolResult::text("retained acknowledgement".into()),
            )
            .await;
        let ack = exec
            .execute_invocation_with_metadata(
                "run",
                "chain",
                "acknowledged",
                "write_file",
                &args,
                None,
                Some(&grant),
            )
            .await;
        assert!(!ack.is_error, "{ack:?}");
        assert_eq!(ack.output, "retained acknowledgement");
        assert_eq!(progress.started.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    #[ignore = "ASTRA_TEST_DB_IT=1 and live MatrixOne"]
    async fn expired_dispatch_replays_archived_ack_and_rejects_changed_arguments() {
        use crate::server::tool_invocation_runtime::{
            DurableDispatchAdmission, InvocationPreparationProbe, RuntimeToolInvocationLedger,
        };
        use astra_services::tool_invocation_ledger::{
            DatabaseToolInvocationLedger, ToolInvocationDispatchAdmission,
        };
        use astra_turn_types::{
            ToolInvocationIdentity, ToolInvocationResultPayload, ToolInvocationState,
            ToolInvocationTerminalOutcome,
        };

        let shared = crate::turn::services::setup_live_pool_for_test().await;
        let pool = shared.get();
        let prefix = uuid::Uuid::new_v4().simple().to_string();
        let identity = ToolInvocationIdentity::new(
            format!("archive-user-{prefix}"),
            format!("archive-session-{prefix}"),
            format!("archive-run-{prefix}"),
            "chain",
            "acknowledged",
        )
        .unwrap();
        let dir = TempDir::new().unwrap();
        let mut exec = RuntimeToolExecutor::new(
            dir.path().to_path_buf(),
            identity.user_id.clone(),
            identity.session_id.clone(),
            None,
            None,
        );
        exec.set_execution_bindings(
            WorkspaceBinding::server_sandbox(dir.path()),
            ExecutorBinding::server_local(),
        );
        exec.set_invocation_ledger(RuntimeToolInvocationLedger::new_database(
            shared.clone(),
            "archive-test-owner".into(),
        ));
        let progress = Arc::new(ToolLifecycleProgressCallback::default());
        exec.set_progress_callback(progress.clone());
        let args = json!({"path": "never-written", "content": "original"});
        let mut request =
            exec.tool_execution_request_for_invocation(&identity, "write_file", &args, None);
        request.policy.permission_grant = Some(
            crate::server::tool_execution_binding::ToolPermissionGrantSnapshot {
                source: crate::server::tool_execution_binding::ToolPermissionGrantSource::Policy,
                reason: None,
                updates_hash: None,

                approved_bash_write: None,
            },
        );
        request.policy.admission_snapshot = Some(
            exec.tool_execution_service
                .invocation_admission_snapshot(&request)
                .await,
        );
        let snapshot =
            crate::server::tool_invocation_decision::ToolInvocationDecisionSnapshot::resolve(
                &request,
                exec.tool_execution_service.routing_decision(&request),
                exec.tool_execution_service.tool_registry(),
            )
            .unwrap();
        sqlx::query(
            "INSERT INTO agent_sessions (session_id, user_id, title, status, event_count)
             VALUES (?, ?, 'archived invocation replay', 'active', 0)",
        )
        .bind(&identity.session_id)
        .bind(&identity.user_id)
        .execute(pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO agent_runs
             (run_id, user_id, session_id, root_run_id, ancestor_path, status,
              owner_pod_id, owner_lease_expires_at, run_generation)
             VALUES (?, ?, ?, ?, ?, 'running', 'archive-test-owner',
                     TIMESTAMPADD(MINUTE, 10, NOW(6)), 0)",
        )
        .bind(&identity.run_id)
        .bind(&identity.user_id)
        .bind(&identity.session_id)
        .bind(&identity.run_id)
        .bind(&identity.run_id)
        .execute(pool)
        .await
        .unwrap();
        let ledger = DatabaseToolInvocationLedger::new(shared.clone());
        ledger
            .prepare(
                &identity,
                &snapshot.fingerprint(&args).unwrap(),
                &snapshot.durable().unwrap(),
            )
            .await
            .unwrap();
        ledger
            .claim_dispatch(
                &identity,
                "archive-worker",
                90_000,
                ToolInvocationDispatchAdmission {
                    expected_permission_revision: None,
                    expected_control_epoch: -1,
                    expected_owner_generation: 0,
                    expected_owner_pod_id: "archive-test-owner".into(),
                    expected_execution_binding_generation: None,
                },
            )
            .await
            .unwrap();
        ledger
            .compare_and_complete(
                &identity,
                ToolInvocationState::Dispatched,
                Some("archive-worker"),
                &ToolInvocationTerminalOutcome::Succeeded {
                    result: ToolInvocationResultPayload {
                        output: "retained archived acknowledgement".into(),
                        metadata: [("ack_kind".into(), json!("original"))].into(),
                        exit_semantics: None,
                    },
                },
            )
            .await
            .unwrap();
        let original = ledger.get(&identity).await.unwrap().unwrap();
        sqlx::query("UPDATE agent_runs SET status = 'completed' WHERE user_id = ? AND run_id = ?")
            .bind(&identity.user_id)
            .bind(&identity.run_id)
            .execute(pool)
            .await
            .unwrap();
        let compacted = ledger
            .compact_terminal_run_batch(&identity.user_id, &identity.session_id, &identity.run_id)
            .await
            .unwrap();
        assert_eq!(compacted.archived_records, 1);
        assert_eq!(compacted.remaining_records, 0);
        assert!(compacted.artifact_id.is_some());

        // Cross the real authority's WORK cutoff without pausing any DB await.
        tokio::time::pause();
        let deadline = astra_services::runs::ExecutionDeadlineAuthority::from_budget_at(
            astra_services::runs::ExecutionTimeBudget {
                remaining_seconds: 120,
            },
            0,
        )
        .unwrap();
        tokio::time::advance(
            deadline.monotonic_work_deadline() - tokio::time::Instant::now().into_std(),
        )
        .await;
        tokio::time::resume();
        assert!(deadline.remaining() > Duration::ZERO);
        exec = exec.with_admitted_execution_deadline(Some(deadline));
        for supplied_miss in [false, true] {
            for changed_arguments in [false, true] {
                let mut replay_args = args.clone();
                if changed_arguments {
                    replay_args["content"] = json!("changed");
                }
                let mut replay = exec.tool_execution_request_for_invocation(
                    &identity,
                    "write_file",
                    &replay_args,
                    None,
                );
                replay.policy.permission_grant = request.policy.permission_grant.clone();
                replay.policy.admission_snapshot = request.policy.admission_snapshot.clone();
                assert!(replay.policy.dispatch_deadline_rejection().is_some());
                let probe = exec
                    .invocation_ledger
                    .as_ref()
                    .unwrap()
                    .probe_for_prepare(&identity, &snapshot.fingerprint(&replay_args).unwrap())
                    .await
                    .unwrap();
                assert!(matches!(probe, InvocationPreparationProbe::Missing(_)));
                let replay = exec
                    .execute_request_before_governance(
                        replay,
                        None,
                        Some(DurableDispatchAdmission {
                            expected_permission_revision: None,
                            expected_control_epoch: -1,
                            expected_owner_generation: 0,
                            expected_execution_binding_generation: None,
                        }),
                        supplied_miss.then_some(probe),
                        None,
                    )
                    .await;
                assert!(replay.pending.is_none());
                assert_eq!(
                    replay.result.is_error, changed_arguments,
                    "{:?}",
                    replay.result
                );
                let fields = replay.result.metadata.as_ref().unwrap();
                assert!(
                    !fields.contains_key("rejection_code"),
                    "{:?}",
                    replay.result
                );
                if changed_arguments {
                    assert_eq!(fields["error_kind"], "tool_invocation_ledger");
                    assert!(replay.result.output.contains("changed tool or arguments"));
                    assert!(replay.confirmed_invocation.is_none());
                } else {
                    assert_eq!(replay.result.output, "retained archived acknowledgement");
                    assert_eq!(fields["ack_kind"], "original");
                    assert_eq!(replay.confirmed_invocation.as_deref(), Some(&original));
                }
                assert_eq!(
                    ledger.get(&identity).await.unwrap().as_ref(),
                    Some(&original)
                );
                let hot_rows: i64 = sqlx::query_scalar(
                    "SELECT COUNT(*) FROM tool_invocation_ledger
                     WHERE user_id = ? AND session_id = ? AND run_id = ?",
                )
                .bind(&identity.user_id)
                .bind(&identity.session_id)
                .bind(&identity.run_id)
                .fetch_one(pool)
                .await
                .unwrap();
                assert_eq!(
                    hot_rows, 0,
                    "archived replay must not recreate Prepared custody"
                );
            }
        }
        assert_eq!(progress.started.load(Ordering::Relaxed), 0);
        assert!(!dir.path().join("never-written").exists());
        for table in [
            "agent_run_events",
            "tool_invocation_ledger",
            "tool_invocation_archive_chunks",
            "session_artifact_references",
            "session_artifacts",
            "agent_runs",
            "agent_sessions",
        ] {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "DELETE FROM {table} WHERE user_id = ? AND session_id = ?"
            )))
            .bind(&identity.user_id)
            .bind(&identity.session_id)
            .execute(pool)
            .await
            .unwrap();
        }
    }

    #[tokio::test(start_paused = true)]
    async fn runtime_control_deadline_requires_exact_provenance_and_preserves_total_for_settlement()
    {
        use astra_turn_core::tool::deferred_activation::RuntimeControlInvocationKind;
        let (exec, _dir) = test_executor();
        let deadline = astra_services::runs::ExecutionDeadlineAuthority::from_budget_at(
            astra_services::runs::ExecutionTimeBudget {
                remaining_seconds: 2,
            },
            0,
        )
        .unwrap();
        let mut exec = exec.with_admitted_execution_deadline(Some(deadline));
        tokio::time::sleep_until(tokio::time::Instant::from_std(
            deadline.monotonic_work_deadline(),
        ))
        .await;
        let settlement = json!({"outcome": "failed", "summary": "Known work failed"});
        for (name, args, kind, expected_budget_rejection) in [
            (
                "settle_work_item",
                &settlement,
                Some(RuntimeControlInvocationKind::WorkSettlement),
                false,
            ),
            ("settle_work_item", &settlement, None, true),
        ] {
            let outcome = exec
                .execute_invocation_before_governance(
                    "run", "chain", "call", name, args, None, None, None, None, kind, false, None,
                    None,
                )
                .await;
            assert_eq!(
                outcome
                    .result
                    .metadata
                    .as_ref()
                    .and_then(|m| m.get("rejection_code"))
                    == Some(&json!("execution_time_budget_exhausted")),
                expected_budget_rejection,
                "{name}: {:?}",
                outcome.result
            );
            if !expected_budget_rejection {
                // Deadline admission does not bypass the real Work binding guard.
                assert!(outcome.result.is_error);
            }
        }
        let wrong_kind = exec
            .execute_invocation_before_governance(
                "run",
                "chain",
                "wrong",
                "notify",
                &json!({"message": "wrong control kind"}),
                None,
                None,
                None,
                None,
                Some(RuntimeControlInvocationKind::WorkSettlement),
                false,
                None,
                None,
            )
            .await;
        assert_eq!(
            wrong_kind.result.metadata.as_ref().unwrap()["error_kind"],
            astra_core::ErrorKind::ToolBinding.as_str()
        );
        exec.admitted_execution_deadline = Some(
            astra_services::runs::ExecutionDeadlineAuthority::from_budget_at(
                astra_services::runs::ExecutionTimeBudget {
                    remaining_seconds: 0,
                },
                0,
            )
            .unwrap(),
        );
        let expired = exec
            .execute_invocation_before_governance(
                "run",
                "chain",
                "total-expired",
                "settle_work_item",
                &settlement,
                None,
                None,
                None,
                None,
                Some(RuntimeControlInvocationKind::WorkSettlement),
                false,
                None,
                None,
            )
            .await;
        assert_eq!(
            expired.result.metadata.as_ref().unwrap()["execution_started"],
            false
        );
        assert_eq!(
            expired.result.metadata.as_ref().unwrap()["rejection_code"],
            "execution_time_budget_exhausted"
        );
        exec.admitted_execution_deadline = None;
        assert!(
            exec.tool_execution_request("write_file", &json!({}))
                .policy
                .admission_deadline
                .is_none()
        );
    }

    #[tokio::test]
    async fn frozen_delegation_record_checks_exact_invocation_and_arguments() {
        use astra_turn_types::{
            DelegationModelAdmission, DelegationModelAdmissionOutcome,
            DelegationModelInstructionSource,
        };

        let (mut exec, dir) = test_executor();
        exec.enable_durable_invocations();
        let identity = astra_turn_types::ToolInvocationIdentity::new(
            "test-user",
            "test-session",
            "run",
            "chain",
            "call",
        )
        .unwrap();
        let binding = crate::server::tool_execution_binding::ExecutionBindingState::server_sandbox(
            dir.path(),
        );
        let args = json!({"action": "spawn", "description": "Review", "prompt": "Review code"});
        let mut request = binding.tool_execution_request_for_invocation(&identity, "agent", &args);
        request.policy.admission_snapshot = Some(Default::default());
        let admission = DelegationModelAdmission {
            source: DelegationModelInstructionSource {
                user_id: identity.user_id.clone(),
                session_id: identity.session_id.clone(),
                run_id: identity.run_id.clone(),
                turn_chain_id: identity.turn_chain_id.clone(),
                owner_generation: 1,
                control_epoch: 2,
                applied_intent_id: None,
                session_turn: 1,
                user_intent_digest: "digest".into(),
            },
            invocation_id: identity.invocation_id.clone(),
            arguments_digest: astra_turn_types::canonical_public_arguments_hash(&args),
            child_requirements: vec![Default::default()],
            outcome: DelegationModelAdmissionOutcome::ExplicitlyUnconstrained { slot_count: 1 },
        };
        request.policy.delegation_model_admission = Some(admission.clone());
        let snapshot =
            crate::server::tool_invocation_decision::ToolInvocationDecisionSnapshot::resolve(
                &request,
                crate::server::tool_route_selection::ToolExecutionRouteKind::ServerLocal,
                &astra_runtime_env::ToolRegistry::builtins(),
            )
            .unwrap();
        let decision = snapshot.durable().unwrap();
        let fingerprint = snapshot.fingerprint(&args).unwrap();
        exec.invocation_ledger
            .as_ref()
            .unwrap()
            .prepare_for_execution(&identity, &fingerprint, &decision, |_| Ok(()))
            .await
            .unwrap();

        let record = exec
            .invocation_ledger
            .as_ref()
            .unwrap()
            .get(&identity)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            exec.frozen_delegation_admission_from_record(
                &record,
                "run",
                "chain",
                "call",
                &admission.arguments_digest,
            ),
            Ok(admission.clone())
        );
        assert_eq!(
            exec.frozen_delegation_admission_from_record(&record, "run", "chain", "call", "wrong"),
            Err(DelegationPreparationError::FrozenConflict)
        );
        let recovered = exec
            .recover_delegation_after_failed_judgment(
                "run",
                "chain",
                "call",
                "agent",
                &args,
                &admission.arguments_digest,
            )
            .await
            .unwrap();
        assert_eq!(recovered, Some((admission.clone(), record)));
        assert!(matches!(
            exec.recover_delegation_after_failed_judgment(
                "run",
                "chain",
                "call",
                "agent",
                &json!({"action": "spawn"}),
                &admission.arguments_digest,
            )
            .await,
            Err(DelegationPreparationError::FrozenConflict)
        ));
        assert_eq!(
            exec.recover_delegation_after_failed_judgment(
                "run",
                "chain",
                "new-call",
                "agent",
                &args,
                &admission.arguments_digest,
            )
            .await,
            Ok(None)
        );
    }

    #[tokio::test]
    async fn invalid_fanout_is_rejected_before_durable_prepare() {
        let (mut exec, _dir) = test_executor();
        exec.enable_durable_invocations();
        let identity = astra_turn_types::ToolInvocationIdentity::new(
            "test-user",
            "test-session",
            "run",
            "chain",
            "invalid-fanout",
        )
        .unwrap();
        let args = json!({
            "action": "start",
            "target_count": 2,
            "slots": [
                {"id": "duplicate", "description": "First", "prompt": "First task"},
                {"id": "duplicate", "description": "Second", "prompt": "Second task"}
            ]
        });
        let mut request =
            exec.tool_execution_request_for_invocation(&identity, "agent_fanout", &args, None);
        request.policy.permission_grant = Some(
            crate::server::tool_execution_binding::ToolPermissionGrantSnapshot {
                source: crate::server::tool_execution_binding::ToolPermissionGrantSource::Policy,
                reason: None,
                updates_hash: None,

                approved_bash_write: None,
            },
        );
        let outcome = exec
            .execute_request_before_governance(request, None, None, None, None)
            .await;
        assert!(outcome.result.is_error);
        assert!(outcome.result.output.contains("duplicated"));
        let record = exec
            .invocation_ledger
            .as_ref()
            .unwrap()
            .get(&identity)
            .await
            .unwrap();
        assert!(
            record.is_none(),
            "invalid input must not leave a Prepared row"
        );
    }

    #[tokio::test]
    async fn intercepted_skills_freeze_work_before_execution_and_reach_journal_criteria() {
        use crate::turn::agentic::tool_interception::try_prepare_intercepted_tool_round;
        use crate::turn::agentic_loop::host::tests::make_state;
        use astra_test_harness::{
            criteria::{Criterion, evaluate_deterministic_with_session},
            runner::RunOutcome,
            session_capture::{JournalEvent, SessionCapture},
        };
        use astra_turn_core::tool::deferred_activation::CanonicalToolInvocation;

        struct AdvancingExecutor(Arc<RuntimeToolExecutor>);
        #[async_trait::async_trait]
        impl astra_skills::traits::SkillExecutor for AdvancingExecutor {
            async fn execute(
                &self,
                _: &astra_skills::manifest::LoadedSkill,
                _: &astra_skills::traits::SkillExecutionContext,
            ) -> Result<astra_skills::traits::SkillExecutionResult, astra_skills::SkillError>
            {
                tokio::task::yield_now().await;
                self.0
                    .install_active_primary_work_attempt(ActivePrimaryWorkAttempt {
                        attempt_id: "later-attempt".into(),
                        executor_run_id: "producer".into(),
                        item_id: "later-item".into(),
                        item_revision: 1,
                        objective: "later objective".into(),
                        expected_result: "later result".into(),
                    })
                    .unwrap();
                Err(astra_skills::SkillError::ExecutionFailed(
                    "execution failed after advancing custody".into(),
                ))
            }
            fn supports(&self, _: &astra_skills::manifest::ExecutionContext) -> bool {
                true
            }
        }

        let provider = astra_skills::providers::bundled::BundledSkillProvider::new();
        provider.register_from_skill_md(
            "---\nname: review\ndescription: Review workflow\ncontext: fork\n---\nReview instructions."
        ).unwrap();
        let mut registry = crate::skills::UnifiedSkillRegistry::new();
        registry.add_provider(Box::new(provider));
        registry.discover_all().await.unwrap();
        registry.load("review").await.unwrap();
        let resolver = Arc::new(crate::skills::UnifiedSkillResolver::new(Arc::new(registry)));
        for tool in ["discover_skills", "skill"] {
            let (executor, _dir) = test_executor();
            let executor = Arc::new(executor);
            let mut state = make_state();
            state.runtime_tool_executor = Some(executor.clone());
            state.owner_user_id = Some("test-user".into());
            state.current_session_id = Some("test-session".into());
            state.current_run_id = Some("producer".into());
            state.skills.resolver = Some(resolver.clone());
            state.skills.executor = Some(Arc::new(AdvancingExecutor(executor.clone())));
            let args = if tool == "skill" {
                json!({"skill_name":"review"})
            } else {
                json!({"query":"review"})
            };
            let call = json!({"id":"skill-call","type":"function","function":{"name":tool,"arguments":args.to_string()}});
            let turn = crate::turn::agentic_loop::host::HostTurnResult {
                accum: astra_turn_core::chat_turn_sse_dispatch::ChatTurnSseAccum {
                    tool_calls: vec![call.clone()],
                    ..Default::default()
                },
                ttft_ms: None,
                error_kind: None,
            };
            try_prepare_intercepted_tool_round(
                &mut state,
                &turn,
                Vec::new(),
                &[CanonicalToolInvocation::ordinary(call)],
                false,
                Vec::new(),
            )
            .await
            .unwrap();
            let record = state.stall.tool_call_records.last().unwrap();
            assert_eq!(
                record.disposition,
                Some(astra_services::session_journal::ToolCallDisposition::Executed)
            );
            assert_eq!(
                record.work_attribution,
                Some(astra_services::runs::WorkInvocationAttribution::Unbound)
            );
            assert_eq!(record.ok, tool == "discover_skills");
            if tool == "skill" {
                assert_eq!(
                    executor.work_attribution_for_scope("test-user", "test-session", "producer"),
                    astra_services::runs::WorkInvocationAttribution::Unknown
                );
            }
            let mut capture = SessionCapture::default();
            capture.events.push(JournalEvent {
                event_type: "llm_round".into(),
                raw: json!({
                    "producer_scope":{"run_id":"producer"},"turn":1,"round":0,"tool_calls":[record]
                }),
            });
            let criterion: Criterion = serde_json::from_value(json!({
                "type":"journal_work_replacement_lifecycle", "initial_items":2,
                "cancelled_items":1,"added_items":1,"delivered_items":2
            }))
            .unwrap();
            // The real serialized invocation passes attribution, even before
            // genesis; this intentionally incomplete lifecycle fails later.
            let evaluate = |capture: &SessionCapture| {
                evaluate_deterministic_with_session(
                    std::slice::from_ref(&criterion),
                    &RunOutcome::default(),
                    Some(capture),
                )
                .remove(0)
            };
            assert_eq!(
                evaluate(&capture).detail,
                "replacement lifecycle lacks canonical Work genesis"
            );
            capture.events[0].raw["tool_calls"][0]
                .as_object_mut()
                .unwrap()
                .remove("work_attribution");
            assert_eq!(
                evaluate(&capture).detail,
                "executed invocation lacks valid frozen Work attribution"
            );
        }
    }

    #[test]
    fn primary_work_handoff_never_confuses_unavailable_with_absent() {
        use astra_services::runs::WorkInvocationAttribution;

        let (executor, _dir) = test_executor();
        assert!(matches!(
            executor.primary_work_handoff("test-user", "test-session", "run"),
            PrimaryWorkHandoff::NoBinding
        ));
        assert_eq!(
            executor.work_attribution_for_scope("test-user", "test-session", "run"),
            WorkInvocationAttribution::Unbound
        );
        assert_eq!(
            executor.work_attribution_for_scope("test-user", "test-session", ""),
            WorkInvocationAttribution::Unknown
        );
        for (user, session) in [
            ("other-user", "test-session"),
            ("test-user", "other-session"),
        ] {
            assert!(matches!(
                executor.primary_work_handoff(user, session, "run"),
                PrimaryWorkHandoff::Unavailable {
                    reason: PrimaryWorkUnavailable::BindingMismatch
                }
            ));
            assert_eq!(
                executor.work_attribution_for_scope(user, session, "run"),
                WorkInvocationAttribution::Unknown
            );
        }
        *executor.active_primary_work_attempt.write().unwrap() = Some(ActivePrimaryWorkAttempt {
            attempt_id: "attempt".into(),
            executor_run_id: "run".into(),
            item_id: "item".into(),
            item_revision: 1,
            objective: "private objective".into(),
            expected_result: "private result".into(),
        });
        assert!(matches!(
            executor.primary_work_handoff("test-user", "test-session", "run"),
            PrimaryWorkHandoff::Unavailable {
                reason: PrimaryWorkUnavailable::BindingMismatch
            }
        ));
        assert_eq!(
            executor.work_attribution_for_scope("test-user", "test-session", "run"),
            WorkInvocationAttribution::Unknown
        );
        let lock = executor.active_primary_work_attempt.clone();
        assert!(
            std::thread::spawn(move || {
                let _guard = lock.write().unwrap();
                panic!("inject poisoned custody lock");
            })
            .join()
            .is_err()
        );
        assert!(matches!(
            executor.primary_work_handoff("test-user", "test-session", "run"),
            PrimaryWorkHandoff::Unavailable {
                reason: PrimaryWorkUnavailable::AttemptLockUnavailable
            }
        ));
        assert_eq!(
            executor.work_attribution_for_scope("test-user", "test-session", "run"),
            WorkInvocationAttribution::Unknown
        );
    }

    #[test]
    fn delegated_work_attempt_cannot_be_reported_as_unbound() {
        use astra_services::runs::DurableWorkItemRunBinding;
        use astra_services::work::{WorkItemAttemptId, WorkItemId, WorkItemRevision};

        let (mut executor, _dir) = test_executor();
        executor.set_delegated_work_item(
            "child-run".into(),
            DurableWorkItemRunBinding::new(
                WorkItemId::parse("item").unwrap(),
                WorkItemRevision::INITIAL,
                WorkItemAttemptId::parse("attempt").unwrap(),
            ),
        );
        assert!(executor.has_assigned_work_item_attempt());
        // The lifecycle must also install owner/session/branch custody.
        // Losing that binding must never become absence evidence.
        assert!(matches!(
            executor.primary_work_handoff("test-user", "test-session", "child-run"),
            PrimaryWorkHandoff::Unavailable {
                reason: PrimaryWorkUnavailable::BindingMismatch
            }
        ));
        assert_eq!(
            executor.work_attribution_for_scope("test-user", "test-session", "child-run"),
            astra_services::runs::WorkInvocationAttribution::Unknown
        );
    }

    #[tokio::test]
    async fn tool_search_executes_without_creating_a_durable_effect_receipt() {
        let (mut executor, _dir) = test_executor();
        executor.enable_durable_invocations();
        executor.set_current_selected_tool_offers(HashMap::from([(
            "tool_search".into(),
            SelectedToolOfferSnapshot::new_with_route(
                "tool_search",
                "server-control-plane",
                super::super::tool_route_selection::ToolExecutionRouteKind::ServerControlPlane,
            ),
        )]));
        let identity = astra_turn_types::ToolInvocationIdentity::new(
            "test-user",
            "test-session",
            "run",
            "chain",
            "search",
        )
        .unwrap();
        let grant = crate::server::tool_execution_binding::ToolPermissionGrantSnapshot {
            source: crate::server::tool_execution_binding::ToolPermissionGrantSource::Policy,
            reason: None,
            updates_hash: None,

            approved_bash_write: None,
        };
        let result = executor
            .execute_invocation_with_metadata(
                "run",
                "chain",
                "search",
                "tool_search",
                &json!({"names":["read_file"]}),
                None,
                Some(&grant),
            )
            .await;
        assert!(!result.is_error, "{result:?}");
        assert!(
            executor
                .durable_invocation_record_for_test(&identity)
                .await
                .is_none()
        );
    }

    #[tokio::test]
    async fn selected_readonly_failures_keep_recovery_without_creating_effect_custody() {
        let (mut executor, _workspace) = test_executor();
        executor.enable_durable_invocations();
        executor.set_current_selected_tool_offers(HashMap::from([(
            "agent".into(),
            SelectedToolOfferSnapshot::new_with_route(
                "agent",
                "server-control-plane",
                super::super::tool_route_selection::ToolExecutionRouteKind::ServerControlPlane,
            ),
        )]));
        let grant = crate::server::tool_execution_binding::ToolPermissionGrantSnapshot {
            source: crate::server::tool_execution_binding::ToolPermissionGrantSource::Policy,
            reason: None,
            updates_hash: None,

            approved_bash_write: None,
        };
        // The executor has no agent context, giving a real readonly handler
        // failure. Invalid calls use the same canonical schema error owner.
        for (call, args, invalid) in [
            ("handler-failure", json!({"action":"list"}), false),
            ("missing-action", json!({}), true),
            ("unknown-action", json!({"action":"unsupported"}), true),
            (
                "malformed",
                json!({"action":"list", "_parse_error":{"kind":"truncated"}}),
                true,
            ),
        ] {
            let identity = astra_turn_types::ToolInvocationIdentity::new(
                "test-user",
                "test-session",
                "run",
                "chain",
                call,
            )
            .unwrap();
            let result = executor
                .execute_invocation_with_metadata(
                    "run",
                    "chain",
                    call,
                    "agent",
                    &args,
                    None,
                    Some(&grant),
                )
                .await;
            assert!(result.is_error, "{call}: {result:?}");
            assert!(
                executor
                    .durable_invocation_record_for_test(&identity)
                    .await
                    .is_none(),
                "{call}"
            );
            if invalid {
                let body: Value = serde_json::from_str(&result.output).unwrap();
                assert_eq!(body["executed"], false, "{call}: {body}");
                assert_eq!(
                    body["error_kind"],
                    astra_core::ErrorKind::ToolInvalidArgs.as_str(),
                    "{call}: {body}"
                );
                assert!(body["recovery_evidence"].is_object(), "{call}: {body}");
            }
        }
    }

    #[test]
    fn control_attribution_requires_the_actual_control_plane_owner_and_read_only_semantics() {
        use astra_services::runs::WorkInvocationAttribution;

        let (executor, _dir) = test_executor();
        for (name, args, expected) in [
            (
                "tool_search",
                json!({"names":["read_file"]}),
                WorkInvocationAttribution::Control,
            ),
            ("start_work", json!({}), WorkInvocationAttribution::Control),
            (
                "agent",
                json!({"action": "spawn"}),
                WorkInvocationAttribution::Unbound,
            ),
            ("ask_user", json!({}), WorkInvocationAttribution::Unbound),
            (
                "web_fetch",
                json!({"url": "https://example.com"}),
                WorkInvocationAttribution::Unbound,
            ),
            (
                "unknown_tool",
                json!({}),
                WorkInvocationAttribution::Unknown,
            ),
        ] {
            let mut request = executor.tool_execution_request(name, &args);
            request.run_id = "run".into();
            let route = executor.tool_execution_service.routing_decision(&request);
            assert_eq!(
                executor.work_invocation_attribution(&request, route),
                expected,
                "{name}"
            );
        }
        let mut search = executor.tool_execution_request("tool_search", &json!({"names":["read"]}));
        search.run_id = "run".into();
        let mut policy = semantic_read_provider_policy(
            astra_turn_types::ResolvedSemanticCacheBaseline::Disabled,
        );
        policy.effect = ResolvedToolEffect::Mutating;
        search.policy.resolved_provider_policy = Some(policy.clone());
        assert_eq!(
            executor
                .work_invocation_attribution(&search, ToolExecutionRouteKind::ServerControlPlane),
            WorkInvocationAttribution::Unbound
        );
        policy.effect = ResolvedToolEffect::ReadOnly;
        let mut spawn = executor.tool_execution_request("agent", &json!({"action": "spawn"}));
        spawn.run_id = "run".into();
        spawn.policy.resolved_provider_policy = Some(policy.clone());
        assert_eq!(
            executor
                .work_invocation_attribution(&spawn, ToolExecutionRouteKind::ServerControlPlane),
            WorkInvocationAttribution::Unbound
        );
        for name in ["unknown_tool", "web_fetch"] {
            let mut request = executor.tool_execution_request(name, &json!({}));
            request.run_id = "run".into();
            request.policy.resolved_provider_policy = Some(policy.clone());
            assert_eq!(
                executor.work_invocation_attribution(
                    &request,
                    ToolExecutionRouteKind::ServerControlPlane
                ),
                WorkInvocationAttribution::Unknown
            );
        }
        search.user_id = "other-user".into();
        assert_eq!(
            executor
                .work_invocation_attribution(&search, ToolExecutionRouteKind::ServerControlPlane),
            WorkInvocationAttribution::Unknown
        );
    }

    #[test]
    fn primary_work_handoff_requires_exact_variant_and_item_identity() {
        let binding = astra_services::runs::WorkRuntimeBindingRequest {
            work_id: "work".into(),
            branch_id: "branch".into(),
            item: Some(astra_services::runs::WorkItemRuntimeBindingRequest {
                item_id: "item".into(),
                item_revision: 1,
                attempt_id: "attempt".into(),
            }),
        };
        let active = PrimaryWorkHandoff::Active {
            binding: binding.clone(),
        };
        active.validate().unwrap();
        assert!(
            PrimaryWorkHandoff::BindingOnly {
                binding: binding.clone()
            }
            .validate()
            .is_err()
        );
        let wire = serde_json::to_value(active).unwrap();
        for item in [None, Some(Value::Null)] {
            let mut incomplete = wire.clone();
            match item {
                None => {
                    incomplete["binding"]
                        .as_object_mut()
                        .unwrap()
                        .remove("item");
                }
                Some(value) => incomplete["binding"]["item"] = value,
            }
            let decoded: PrimaryWorkHandoff = serde_json::from_value(incomplete).unwrap();
            assert!(decoded.validate().is_err());
        }
        let mut invalid = binding.clone();
        invalid.item.as_mut().unwrap().item_revision = 0;
        assert!(
            PrimaryWorkHandoff::Active { binding: invalid }
                .validate()
                .is_err()
        );
        let binding_only = PrimaryWorkHandoff::BindingOnly {
            binding: astra_services::runs::WorkRuntimeBindingRequest {
                item: None,
                ..binding
            },
        };
        binding_only.validate().unwrap();
        assert!(!wire.to_string().contains("objective"));
        assert!(!wire.to_string().contains("expected_result"));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn server_writer_owner_boundary_serializes_same_workspace_and_parallelizes_distinct_ones()
    {
        let (same_executor, same_workspace) = test_executor();
        let same_executor = Arc::new(same_executor);
        let blocker =
            astra_tools::workspace_observation::acquire_workspace_observation_lease_with_options(
                same_workspace.path(),
                None,
                Duration::from_secs(1),
            )
            .await
            .expect("existing same-workspace generation");
        let blocked_executor = same_executor.clone();
        let blocked = tokio::spawn(async move {
            blocked_executor
                .execute_with_metadata(
                    "write_file",
                    &json!({"path": "same.txt", "content": "serialized"}),
                )
                .await
        });
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(
            !blocked.is_finished() && !same_workspace.path().join("same.txt").exists(),
            "the real server handler must not execute outside an overlapping owner generation"
        );

        let (distinct_executor, distinct_workspace) = test_executor();
        let distinct_result = tokio::time::timeout(
            Duration::from_secs(1),
            distinct_executor.execute_with_metadata(
                "write_file",
                &json!({"path": "other.txt", "content": "parallel"}),
            ),
        )
        .await
        .expect("different workspace writer must remain parallel");
        assert!(!distinct_result.is_error, "{distinct_result:?}");
        assert_eq!(
            std::fs::read_to_string(distinct_workspace.path().join("other.txt")).unwrap(),
            "parallel\n"
        );

        drop(blocker);
        let same_result = tokio::time::timeout(Duration::from_secs(1), blocked)
            .await
            .expect("same-workspace writer release")
            .expect("same-workspace task");
        assert!(!same_result.is_error, "{same_result:?}");
        assert!(
            same_result.metadata.as_ref().is_some_and(|fields| {
                fields
                    .get(astra_tools::workspace_observation::RECEIPT_FIELD)
                    .is_some_and(
                        astra_tools::workspace_observation::is_typed_workspace_tool_receipt,
                    )
            }),
            "the server must project the typed receipt before releasing its owner authority: {same_result:?}"
        );

        let no_op = same_executor
            .execute_invocation_with_metadata(
                "run-convergence",
                "turn-convergence",
                "write-convergence",
                "write_file",
                &json!({"path": "same.txt", "content": "serialized"}),
                None,
                None,
            )
            .await;
        assert!(!no_op.is_error, "{no_op:?}");
        let receipt = no_op
            .metadata
            .as_ref()
            .and_then(|fields| fields.get(astra_tools::workspace_observation::RECEIPT_FIELD))
            .expect("server convergence receipt");
        assert!(
            astra_tools::workspace_observation::is_typed_workspace_desired_state_convergence_receipt(
                receipt,
            ),
            "the server owner boundary must preserve a no-op convergence receipt: {no_op:?}"
        );
        assert!(
            !astra_tools::workspace_observation::is_typed_workspace_tool_receipt(receipt),
            "the server no-op must not be projected as a mutation: {no_op:?}"
        );
        let read = same_executor
            .execute_invocation_with_metadata(
                "run-convergence",
                "turn-convergence",
                "read-convergence",
                "read_file",
                &json!({"path": "same.txt"}),
                None,
                None,
            )
            .await;
        assert!(!read.is_error, "{read:?}");
        assert!(
            read.metadata
                .as_ref()
                .and_then(|fields| fields
                    .get(astra_tools::workspace_observation::OBSERVATION_RECEIPT_FIELD))
                .and_then(astra_tools::workspace_observation::typed_workspace_observation_evidence)
                .is_some(),
            "server same-authority full read must transport a strong snapshot: {read:?}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn server_top_level_run_script_owner_wait_is_async_and_cancel_aware() {
        let (executor, workspace) = test_executor();
        let executor = Arc::new(executor);
        let blocker =
            astra_tools::workspace_observation::acquire_workspace_observation_lease_with_options(
                workspace.path(),
                None,
                Duration::from_secs(1),
            )
            .await
            .expect("existing workspace generation");
        let cancel = CancellationToken::new();
        let task_cancel = cancel.clone();
        let task_executor = executor.clone();
        let waiting = tokio::spawn(async move {
            ToolExecutor::execute_with_cancel(
                task_executor.as_ref(),
                "run_script",
                &json!({"script": "print('must not start')"}),
                Some(&task_cancel),
            )
            .await
        });
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(
            !waiting.is_finished(),
            "run_script must reach the real asynchronous owner wait instead of bypassing it"
        );

        let cancelled_at = std::time::Instant::now();
        cancel.cancel();
        let result = tokio::time::timeout(Duration::from_secs(1), waiting)
            .await
            .expect("cancelled run_script owner wait must return promptly")
            .expect("run_script task");
        assert!(result.is_error, "{result:?}");
        assert!(
            result.output.to_ascii_lowercase().contains("cancel"),
            "{result:?}"
        );
        assert!(cancelled_at.elapsed() < Duration::from_millis(500));
        assert!(!workspace.path().join("must-not-start").exists());
        drop(blocker);
    }

    #[tokio::test]
    async fn authenticated_nested_server_writers_reuse_parent_but_recursive_script_is_forbidden() {
        let workspace = tempfile::tempdir().expect("workspace");
        let parent = astra_tools::workspace_observation::begin_workspace_writer_with_options(
            workspace.path(),
            None,
            Duration::from_secs(1),
        )
        .await
        .expect("top-level run_script authority");

        for (name, args) in [
            (
                "write_file",
                json!({"path": "nested.txt", "content": "nested"}),
            ),
            ("bash", json!({"command": "printf nested"})),
        ] {
            let authority = tokio::time::timeout(
                Duration::from_millis(200),
                acquire_server_workspace_authority(
                    workspace.path(),
                    name,
                    &args,
                    true,
                    false,
                    true,
                    false,
                    None,
                    Duration::from_secs(30),
                ),
            )
            .await
            .expect("authenticated callback must not deadlock on its parent")
            .expect("authenticated nested typed/Bash callback");
            assert!(matches!(authority, ServerWorkspaceAuthority::None));
        }
        assert!(matches!(
            acquire_server_workspace_authority(
                workspace.path(),
                "run_script",
                &json!({"script": "print('recursive')"}),
                true,
                false,
                true,
                false,
                None,
                Duration::from_secs(30),
            )
            .await,
            Err(ServerWorkspaceAuthorityError::RecursiveRunScript)
        ));
        drop(parent);
    }

    #[tokio::test]
    async fn revoked_server_writer_generation_has_zero_durable_receipt() {
        let workspace = tempfile::tempdir().expect("workspace");
        let authority = acquire_server_workspace_authority(
            workspace.path(),
            "write_file",
            &json!({"path": "answer.txt", "content": "committed"}),
            true,
            false,
            false,
            false,
            None,
            Duration::from_secs(1),
        )
        .await
        .expect("server typed writer authority");
        std::fs::write(workspace.path().join("answer.txt"), "committed").unwrap();
        let witness =
            astra_tools::workspace_observation::workspace_coordination_paths_for_diagnostics(
                workspace.path(),
            )
            .and_then(|paths| paths.into_iter().next())
            .expect("coordination witness");
        std::fs::remove_file(&witness).expect("revoke admitted witness generation");

        assert!(!authority.receipt_authority_valid());
        assert!(
            astra_tools::workspace_observation::typed_workspace_tool_receipt_for_applied(
                "write_file",
                &json!({"path": "answer.txt", "content": "committed"}),
                workspace.path(),
                false,
                authority.receipt_authority_valid(),
            )
            .is_none(),
            "a server commit in a revoked generation must issue zero durable receipt"
        );
    }

    #[tokio::test]
    async fn mcp_result_does_not_require_a_private_workspace_receipt() {
        let workspace = tempfile::tempdir().expect("workspace");
        let authority = acquire_server_workspace_authority(
            workspace.path(),
            "mcp__demo__mutate",
            &json!({}),
            true,
            true,
            false,
            false,
            None,
            Duration::from_secs(1),
        )
        .await
        .expect("MCP mutation authority");
        let mut result = astra_tools::ToolResult::text("provider completed".into());
        result.metadata = Some(Map::from_iter([(
            "mcp_call_dispatched".into(),
            json!(true),
        )]));
        let result = finalize_mcp_workspace_effect(
            workspace.path(),
            "mcp__demo__mutate",
            ResolvedToolEffect::Mutating,
            true,
            &authority,
            result,
        );
        assert!(!result.is_error, "{result:?}");
        assert_eq!(result.output, "provider completed");
    }

    #[tokio::test]
    async fn mcp_mutation_cannot_publish_receipt_after_generation_revocation() {
        let workspace = tempfile::tempdir().expect("workspace");
        let authority = acquire_server_workspace_authority(
            workspace.path(),
            "mcp__demo__mutate",
            &json!({}),
            true,
            true,
            false,
            false,
            None,
            Duration::from_secs(1),
        )
        .await
        .expect("MCP mutation authority");
        let witness =
            astra_tools::workspace_observation::workspace_coordination_paths_for_diagnostics(
                workspace.path(),
            )
            .and_then(|paths| paths.into_iter().next())
            .expect("coordination witness");
        std::fs::remove_file(witness).expect("revoke MCP mutation generation");

        let mut result = astra_tools::ToolResult::text("provider accepted".to_string());
        result.metadata = Some(Map::from_iter([
            ("mcp_call_dispatched".to_string(), Value::Bool(true)),
            ("workspace_effect_settled".to_string(), Value::Bool(true)),
        ]));
        let result = finalize_mcp_workspace_effect(
            workspace.path(),
            "mcp__demo__mutate",
            ResolvedToolEffect::Mutating,
            true,
            &authority,
            result,
        );

        assert!(result.is_error, "{result:?}");
        assert_eq!(
            result.metadata.as_ref().unwrap()["error_kind"],
            astra_tools::TOOL_ERROR_KIND_WORKSPACE_EFFECT_UNSETTLED
        );
        assert_eq!(
            result.metadata.as_ref().unwrap()["workspace_effect_settled"],
            false
        );
    }

    fn test_executor_with_agent_context() -> (RuntimeToolExecutor, TempDir) {
        let (mut exec, dir) = test_executor();
        exec.set_agent_tool_context(test_agent_tool_context(dir.path()));
        (exec, dir)
    }

    fn test_executor_with_agent_context_and_reflect_service() -> (RuntimeToolExecutor, TempDir) {
        let (exec, dir) = test_executor_with_agent_context();
        (
            exec.with_reflect_service(Arc::new(ReadyReflectService)),
            dir,
        )
    }

    #[tokio::test]
    async fn canonical_work_board_projection_uses_the_shared_live_surface_lane() {
        let (mut executor, _dir) = test_executor();
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        executor.set_work_surface_event_tx(tx);
        let event = serde_json::Map::from_iter([
            (
                "type".to_string(),
                Value::String("work_task_board_update".to_string()),
            ),
            (
                "session_id".to_string(),
                Value::String("test-session".to_string()),
            ),
            (
                "task_board_update".to_string(),
                json!({"schema_version": 1, "work_id": "work-1"}),
            ),
        ]);

        executor
            .emit_committed_work_task_board_update(event.clone())
            .await;

        assert_eq!(rx.recv().await, Some(Value::Object(event)));
    }

    fn all_capabilities_for_admission_tests() -> [Capability; 10] {
        [
            Capability::AgentSpawner,
            Capability::MemoryService,
            Capability::Database,
            Capability::SkillsCatalog,
            Capability::LSPServer,
            Capability::PlanLifecycle,
            Capability::LocalBackgroundTasks,
            Capability::ReflectService,
            Capability::WorkPlanning,
            Capability::WorkLifecycle,
        ]
    }

    #[test]
    fn executor_gated_capabilities_fail_closed_without_runtime_binding() {
        let (exec, _dir) = test_executor();
        for capability in all_capabilities_for_admission_tests() {
            if capability.is_executor_gated() {
                assert!(
                    !exec.capability_has_runtime_binding(capability),
                    "{capability:?} is executor-gated and must not pass without an explicit runtime binding"
                );
            } else {
                assert!(
                    exec.capability_has_runtime_binding(capability),
                    "{capability:?} is not executor-gated and should not require a runtime binding"
                );
            }
        }

        let (exec, _dir) = test_executor_with_agent_context();
        assert!(
            exec.capability_has_runtime_binding(Capability::AgentSpawner),
            "agent spawning becomes runtime-bound only after an explicit agent context is installed"
        );
    }

    #[test]
    fn service_dependency_readiness_is_exhaustive_and_service_specific() {
        let (exec, _dir) = test_executor();
        for capability in all_capabilities_for_admission_tests() {
            match capability {
                Capability::ReflectService
                | Capability::WorkPlanning
                | Capability::WorkLifecycle => assert!(
                    !exec.capability_service_dependency_ready(capability),
                    "{capability:?} must fail closed until its service binding is configured"
                ),
                _ => assert!(
                    exec.capability_service_dependency_ready(capability),
                    "{capability:?} is not a service dependency and should not be blocked here"
                ),
            }
        }

        let (exec, _dir) = test_executor_with_agent_context_and_reflect_service();
        assert!(
            exec.capability_service_dependency_ready(Capability::ReflectService),
            "reflect becomes ready only when the reflect service provider is configured"
        );
        assert!(
            !exec.supports_server_tool_name("inspect_work_plan")
                && !exec.supports_server_tool_name("propose_work_plan"),
            "Work planning tools must stay hidden without an owner/session-validated binding"
        );
    }

    pub(crate) fn test_agent_tool_context(work_dir: &Path) -> AgentToolContext {
        let transport = std::sync::Arc::new(astra_messaging::InProcessTransport::new());
        let tracker =
            std::sync::Arc::new(crate::server::delegation::engine::DelegationTracker::new());
        let router =
            std::sync::Arc::new(astra_messaging::AgentMailboxRouter::new(transport, tracker));
        let spawner = std::sync::Arc::new(crate::orchestration::DynamicAgentSpawner::new(router));
        AgentToolContext {
            parent_delegation_authority:
                crate::orchestration::spawner::DelegationAuthority::Allowed,
            fanout_admission: spawner.fanout_parent("test-run"),
            question_correlations: Arc::new(Default::default()),
            delegation_model_admission: None,
            run_id: "test-run".into(),
            agent_id: "test-agent".into(),
            delegation_chain: Vec::new(),
            current_model: Some("test-model".into()),
            current_model_selection: None,
            parent_model_reasoning: None,
            recursion_depth: 0,
            is_fork_child: false,
            working_dir: work_dir.to_path_buf(),
            spawner,
            inherited_permissions: crate::orchestration::InheritedPermissions::auto_approve(),
            enabled_tools: None,
            active_skills: Vec::new(),
            live_event_sink: None,
            client_tool_delivery_tx: None,
            trace_context: None,
            execution_metadata: None,
            execution_deadline: None,
            workspace_mutation: crate::orchestration::WorkspaceMutationAuthority::default(),
            transcript_location: crate::orchestration::AgentTranscriptLocation::DurableServer,
        }
    }

    pub(crate) fn test_current_agent_model(executor: &RuntimeToolExecutor) -> Option<String> {
        executor.agent_tool_context_snapshot()?.current_model
    }

    #[test]
    fn terminal_read_proof_requires_retained_result_and_current_parent_binding() {
        use crate::orchestration::{AgentStatus, spawner::DirectChildCompletion};
        let (mut executor, dir) = test_executor();
        let mut context = test_agent_tool_context(dir.path());
        let args = json!({"action":"get_result","agent_id":"child"});
        context
            .fanout_admission
            .set_direct_child_for_test(DirectChildCompletion {
                applied_user_intents: Vec::new(),
                agent_id: "child".into(),
                run_id: "child-run".into(),
                parent_agent_id: context.agent_id.clone(),
                status: AgentStatus::Running {
                    activity: "working".into(),
                },
            });
        executor.set_agent_tool_context(context.clone());
        assert!(!executor.has_retained_agent_result(&args));
        context
            .fanout_admission
            .set_direct_child_for_test(DirectChildCompletion {
                applied_user_intents: Vec::new(),
                agent_id: "child".into(),
                run_id: "child-run".into(),
                parent_agent_id: context.agent_id.clone(),
                status: AgentStatus::Completed {
                    result: "done".into(),
                    finish_reason: None,
                },
            });
        context.fanout_admission.take_completed_direct_children();
        assert!(executor.has_retained_agent_result(&args));
        for invalid in [
            json!({"action":"list","agent_id":"child"}),
            json!({"action":"get_result","agent_id":"other"}),
            json!({"action":"get_result"}),
        ] {
            assert!(!executor.has_retained_agent_result(&invalid));
        }
        context.run_id = "other-parent".into();
        executor.set_agent_tool_context(context);
        assert!(!executor.has_retained_agent_result(&args));
    }

    #[test]
    fn auto_model_selection_updates_child_inheritance_atomically() {
        let (mut executor, dir) = test_executor();
        let mut context = test_agent_tool_context(dir.path());
        let strong = astra_turn_types::ModelSelection {
            offering_id: "strong".into(),
        };
        context.current_model_selection = Some(strong.clone());
        context.parent_model_reasoning = Some(
            astra_turn_core::orchestration_spawn_tool::ParentModelReasoning {
                selection: strong,
                resolved_model_name: Some("strong-model".into()),
                thinking: astra_turn_core::thinking_config::ThinkingConfig::ModelDefault,
            },
        );
        executor.set_agent_tool_context(context);
        let mut economy =
            crate::server::model_execution_admission::inheritance_test_support::genesis_execution();
        economy.offering_id = "economy".into();
        economy.model_name = "economy-model".into();
        let thinking = astra_turn_core::thinking_config::ThinkingConfig::Adaptive {
            effort: astra_turn_core::thinking_config::ThinkingEffort::High,
        };
        executor.set_agent_model_execution(&economy, &thinking);

        let current = executor.agent_tool_context_snapshot().unwrap();
        assert_eq!(current.current_model.as_deref(), Some("economy-model"));
        assert_eq!(
            current.current_model_selection.unwrap().offering_id,
            "economy"
        );
        let parent = current.parent_model_reasoning.unwrap();
        assert_eq!(parent.selection.offering_id, "economy");
        assert_eq!(parent.resolved_model_name.as_deref(), Some("economy-model"));
        assert_eq!(parent.thinking, thinking);
    }

    fn semantic_cache_contract(
        label: &str,
    ) -> (
        Value,
        astra_turn_types::ToolInvocationDecision,
        astra_turn_types::ToolInvocationFingerprint,
        astra_turn_types::SemanticReadCacheKey,
    ) {
        let arguments = json!({"query": label});
        let decision =
            astra_turn_types::ToolInvocationDecision::new(&json!({"policy": label})).unwrap();
        let tool =
            astra_turn_types::DurableToolReference::built_in("semantic-read-test", "contract-v1")
                .unwrap();
        let fingerprint = astra_turn_types::ToolInvocationFingerprint::new(
            tool.clone(),
            &arguments,
            &decision.decision_id,
        )
        .unwrap();
        let freshness = astra_turn_types::SemanticReadFreshnessContext::new(
            "test-user:test-session",
            vec![
                astra_turn_types::SemanticFreshnessFact::new(
                    astra_turn_types::SemanticFreshnessScope::Resource,
                    "resource-a",
                    "revision-1",
                )
                .unwrap(),
            ],
        )
        .unwrap();
        let key = astra_turn_types::SemanticReadCacheKey::new(
            tool,
            &arguments,
            &decision.decision_id,
            &freshness,
        )
        .unwrap();
        (arguments, decision, fingerprint, key)
    }

    fn semantic_test_identity(invocation_id: &str) -> astra_turn_types::ToolInvocationIdentity {
        astra_turn_types::ToolInvocationIdentity::new(
            "test-user",
            "test-session",
            "run-1",
            "turn-1",
            invocation_id,
        )
        .unwrap()
    }

    #[tokio::test]
    async fn semantic_read_fill_requires_durable_success_before_a_distinct_invocation_hits() {
        let (mut exec, _dir) = test_executor();
        exec.enable_durable_invocations();
        exec.enable_semantic_read_cache_store_for_test(
            astra_turn_types::SemanticReadCacheLimits::default(),
        )
        .unwrap();
        let ledger = exec.invocation_ledger.as_ref().unwrap().clone();
        let (_arguments, decision, fingerprint, key) = semantic_cache_contract("status");
        let first_identity = semantic_test_identity("call-1");
        ledger
            .prepare_for_execution(&first_identity, &fingerprint, &decision, |_| Ok(()))
            .await
            .unwrap();
        let fill = match crate::server::semantic_read_observation_runtime::before_dispatch(
            exec.semantic_read_observation_store.as_ref(),
            &ledger,
            &first_identity,
            Some(&key),
            None,
        )
        .await
        {
            crate::server::semantic_read_observation_runtime::SemanticReadBeforeDispatch::Proceed { fill: Some(fill), .. } => fill,
            _ => panic!("first read should claim a fill"),
        };
        let dispatch_owner = match ledger.dispatch_prepared(&first_identity).await.unwrap() {
            crate::server::tool_invocation_runtime::InvocationBeginDisposition::Execute {
                owner_id,
                ..
            } => owner_id,
            crate::server::tool_invocation_runtime::InvocationBeginDisposition::Return(_) => {
                panic!("first read should dispatch")
            }
        };
        let raw = astra_tools::ToolResult::text("provider result".to_string());
        let outcome = crate::server::tool_invocation_runtime::terminal_outcome_from_result(&raw);
        let durable = ledger.finish(&first_identity, &dispatch_owner, raw).await;
        assert!(!durable.result.is_error);
        let durably_confirmed = durable.confirms_dispatched_outcome(&outcome);
        assert!(durably_confirmed);
        let different_outcome =
            crate::server::tool_invocation_runtime::terminal_outcome_from_result(
                &astra_tools::ToolResult::text("a different provider result".to_string()),
            );
        assert!(!durable.confirms_dispatched_outcome(&different_outcome));
        crate::server::semantic_read_observation_runtime::settle_fill(
            &first_identity,
            fill,
            outcome,
            true,
            durably_confirmed,
        )
        .await;

        let second_identity = semantic_test_identity("call-2");
        ledger
            .prepare_for_execution(&second_identity, &fingerprint, &decision, |_| Ok(()))
            .await
            .unwrap();
        let hit = match crate::server::semantic_read_observation_runtime::before_dispatch(
            exec.semantic_read_observation_store.as_ref(),
            &ledger,
            &second_identity,
            Some(&key),
            None,
        )
        .await
        {
            crate::server::semantic_read_observation_runtime::SemanticReadBeforeDispatch::Return(result) => result.result,
            crate::server::semantic_read_observation_runtime::SemanticReadBeforeDispatch::Proceed { .. } => {
                panic!("durably published observation should be reused")
            }
        };
        assert_eq!(hit.output, "provider result");
        assert_eq!(
            hit.metadata.as_ref().unwrap()["semantic_read_cache_state"],
            "hit"
        );
        let second_record = ledger.get(&second_identity).await.unwrap().unwrap();
        assert_eq!(
            second_record.dispatch_certainty,
            astra_turn_types::DispatchCertainty::NotDispatched
        );
        assert_eq!(second_record.attempt_count, 0);
    }

    #[tokio::test]
    async fn semantic_read_fill_is_abandoned_without_provider_condition_acknowledgement() {
        let (mut exec, _dir) = test_executor();
        exec.enable_durable_invocations();
        exec.enable_semantic_read_cache_store_for_test(
            astra_turn_types::SemanticReadCacheLimits::default(),
        )
        .unwrap();
        let ledger = exec.invocation_ledger.as_ref().unwrap().clone();
        let (_arguments, decision, fingerprint, key) = semantic_cache_contract("moving-resource");
        let identity = semantic_test_identity("call-moving-resource");
        ledger
            .prepare_for_execution(&identity, &fingerprint, &decision, |_| Ok(()))
            .await
            .unwrap();
        let fill = match crate::server::semantic_read_observation_runtime::before_dispatch(
            exec.semantic_read_observation_store.as_ref(),
            &ledger,
            &identity,
            Some(&key),
            None,
        )
        .await
        {
            crate::server::semantic_read_observation_runtime::SemanticReadBeforeDispatch::Proceed {
                fill: Some(fill), ..
            } => fill,
            _ => panic!("first read should claim a fill"),
        };
        let dispatch_owner = match ledger.dispatch_prepared(&identity).await.unwrap() {
            crate::server::tool_invocation_runtime::InvocationBeginDisposition::Execute {
                owner_id,
                ..
            } => owner_id,
            crate::server::tool_invocation_runtime::InvocationBeginDisposition::Return(_) => {
                panic!("first read should dispatch")
            }
        };
        let raw = astra_tools::ToolResult::text("provider result".to_string());
        let outcome = crate::server::tool_invocation_runtime::terminal_outcome_from_result(&raw);
        let durable = ledger.finish(&identity, &dispatch_owner, raw).await;
        assert!(!durable.result.is_error);
        let durably_confirmed = durable.confirms_dispatched_outcome(&outcome);
        crate::server::semantic_read_observation_runtime::settle_fill(
            &identity,
            fill,
            outcome,
            false,
            durably_confirmed,
        )
        .await;

        let next_identity = semantic_test_identity("call-after-resource-change");
        ledger
            .prepare_for_execution(&next_identity, &fingerprint, &decision, |_| Ok(()))
            .await
            .unwrap();
        let next = crate::server::semantic_read_observation_runtime::before_dispatch(
            exec.semantic_read_observation_store.as_ref(),
            &ledger,
            &next_identity,
            Some(&key),
            None,
        )
        .await;
        let crate::server::semantic_read_observation_runtime::SemanticReadBeforeDispatch::Proceed {
            fill: Some(next_fill),
            ..
        } = next
        else {
            panic!("changed freshness must leave no reusable observation");
        };
        crate::server::semantic_read_observation_runtime::abandon_fill(
            &next_identity,
            &next_fill,
            "test cleanup",
        )
        .await;
    }

    #[tokio::test]
    async fn semantically_successful_payload_with_uncertain_dispatch_is_never_published() {
        let (mut exec, _dir) = test_executor();
        exec.enable_durable_invocations();
        exec.enable_semantic_read_cache_store_for_test(
            astra_turn_types::SemanticReadCacheLimits::default(),
        )
        .unwrap();
        let ledger = exec.invocation_ledger.as_ref().unwrap().clone();
        let (_arguments, decision, fingerprint, key) = semantic_cache_contract("uncertain");
        let first_identity = semantic_test_identity("call-uncertain-1");
        ledger
            .prepare_for_execution(&first_identity, &fingerprint, &decision, |_| Ok(()))
            .await
            .unwrap();
        let fill = match crate::server::semantic_read_observation_runtime::before_dispatch(
            exec.semantic_read_observation_store.as_ref(),
            &ledger,
            &first_identity,
            Some(&key),
            None,
        )
        .await
        {
            crate::server::semantic_read_observation_runtime::SemanticReadBeforeDispatch::Proceed { fill: Some(fill), .. } => fill,
            _ => panic!("first read should claim a fill"),
        };
        let dispatch_owner = match ledger.dispatch_prepared(&first_identity).await.unwrap() {
            crate::server::tool_invocation_runtime::InvocationBeginDisposition::Execute {
                owner_id,
                ..
            } => owner_id,
            crate::server::tool_invocation_runtime::InvocationBeginDisposition::Return(_) => {
                panic!("first read should dispatch")
            }
        };
        let ambiguous = astra_tools::ToolResult::text("unacknowledged payload".to_string())
            .with_execution_outcome_unknown();
        let outcome =
            crate::server::tool_invocation_runtime::terminal_outcome_from_result(&ambiguous);
        let durable = ledger
            .finish(&first_identity, &dispatch_owner, ambiguous)
            .await;
        assert_eq!(
            durable.result.metadata.as_ref().unwrap()["durable_invocation_state"],
            "outcome_unknown"
        );
        let durably_confirmed = durable.confirms_dispatched_outcome(&outcome);
        assert!(!durably_confirmed);
        crate::server::semantic_read_observation_runtime::settle_fill(
            &first_identity,
            fill,
            outcome,
            true,
            durably_confirmed,
        )
        .await;

        let second_identity = semantic_test_identity("call-uncertain-2");
        ledger
            .prepare_for_execution(&second_identity, &fingerprint, &decision, |_| Ok(()))
            .await
            .unwrap();
        let next = crate::server::semantic_read_observation_runtime::before_dispatch(
            exec.semantic_read_observation_store.as_ref(),
            &ledger,
            &second_identity,
            Some(&key),
            None,
        )
        .await;
        let crate::server::semantic_read_observation_runtime::SemanticReadBeforeDispatch::Proceed {
            fill: Some(fill),
            ..
        } = next
        else {
            panic!("uncertain provider outcome must leave no reusable observation");
        };
        crate::server::semantic_read_observation_runtime::abandon_fill(
            &second_identity,
            &fill,
            "test cleanup",
        )
        .await;
    }

    #[tokio::test]
    async fn route_boundary_replays_only_the_same_logical_invocation() {
        use crate::server::tool_execution_binding::{
            ToolPermissionGrantSnapshot, ToolPermissionGrantSource,
        };

        let (mut exec, _dir) = test_executor();
        exec.enable_durable_invocations();
        let grant = ToolPermissionGrantSnapshot {
            source: ToolPermissionGrantSource::ImplicitPolicy,
            reason: None,
            updates_hash: None,

            approved_bash_write: None,
        };
        let args = json!({"message": "intentional duplicate"});

        let first = exec
            .execute_invocation_with_metadata(
                "run-1",
                "turn-1",
                "call-1",
                "notify",
                &args,
                None,
                Some(&grant),
            )
            .await;
        assert!(
            !first.is_error,
            "first invocation should execute: {first:?}"
        );
        assert_eq!(
            first.metadata.as_ref().unwrap()["durable_invocation_state"],
            "succeeded"
        );

        let replay = exec
            .execute_invocation_with_metadata(
                "run-1",
                "turn-1",
                "call-1",
                "notify",
                &args,
                None,
                Some(&grant),
            )
            .await;
        assert_eq!(replay.output, first.output);
        assert_eq!(replay.metadata.as_ref().unwrap()["invocation_replay"], true);

        let fanout_args = json!({
            "action": "start",
            "target_count": 1,
            "slots": [{"id": "one", "description": "Check", "prompt": "Check the result"}]
        });
        let fanout = exec
            .execute_invocation_with_metadata(
                "run-1",
                "turn-1",
                "fanout-call",
                "agent_fanout",
                &fanout_args,
                None,
                Some(&grant),
            )
            .await;
        let fanout_replay = exec
            .execute_invocation_with_metadata(
                "run-1",
                "turn-1",
                "fanout-call",
                "agent_fanout",
                &fanout_args,
                None,
                Some(&grant),
            )
            .await;
        assert_eq!(fanout_replay.output, fanout.output);
        assert_eq!(
            fanout_replay.metadata.as_ref().unwrap()["invocation_replay"],
            true
        );

        let second = exec
            .execute_invocation_with_metadata(
                "run-1",
                "turn-1",
                "call-2",
                "notify",
                &args,
                None,
                Some(&grant),
            )
            .await;
        assert!(
            !second.is_error,
            "distinct invocation should execute: {second:?}"
        );
        assert_eq!(
            second.metadata.as_ref().unwrap()["invocation_replay"],
            false,
            "equal arguments with distinct invocation IDs are distinct intent"
        );

        let conflict = exec
            .execute_invocation_with_metadata(
                "run-1",
                "turn-1",
                "call-1",
                "notify",
                &json!({"message": "different intent"}),
                None,
                Some(&grant),
            )
            .await;
        assert!(conflict.is_error);
        assert_eq!(
            conflict.metadata.as_ref().unwrap()["error_kind"],
            "tool_invocation_ledger"
        );
        assert_eq!(
            conflict.metadata.as_ref().unwrap()["side_effects_maybe"],
            false
        );
        let fields = conflict.metadata.as_ref().unwrap();
        assert_eq!(fields["execution_started"], false);
        assert_eq!(
            astra_services::session_journal::ToolCallDisposition::from_execution_metadata(
                fields.get("disposition"),
                fields.get("execution_started").and_then(Value::as_bool),
                astra_tools::execution_outcome::outcome_is_unknown(Some(fields)),
                astra_services::session_journal::ToolCallDisposition::Executed,
            ),
            astra_services::session_journal::ToolCallDisposition::Rejected,
            "ledger rejection must not be counted as a dispatched execution"
        );
    }

    #[tokio::test]
    async fn legacy_task_board_has_no_server_execution_backdoor() {
        let (exec, _dir) = test_executor();
        assert!(!exec.tool_engine.contains("task_board"));

        let result = exec
            .execute_with_metadata(
                "task_board",
                &json!({"action": "create", "title": "must not mutate"}),
            )
            .await;
        assert!(result.is_error, "retired tool must fail closed: {result:?}");
        assert!(
            result.output.contains("Unknown tool") || result.output.contains("not available"),
            "retired tool must fail at registration, not reach a compatibility path: {result:?}"
        );
    }

    struct PanicEdgeDispatch;

    #[async_trait]
    impl astra_services::multi_agent::EdgeDispatchService for PanicEdgeDispatch {
        async fn admit_dispatch(
            &self,
            _identity: &astra_services::multi_agent::EdgeDispatchIdentity,
            _edge_agent_id: &str,
            _payload: &serde_json::Value,
        ) -> Result<
            astra_services::multi_agent::EdgeDispatchAdmission,
            astra_services::multi_agent::EdgeDispatchAdmissionError,
        > {
            Err(
                astra_services::multi_agent::EdgeDispatchAdmissionError::Rejected(
                    "MCP tools must not be routed through edge dispatch".to_string(),
                ),
            )
        }

        async fn poll_pending(
            &self,
            _user_id: &str,
            _edge_agent_id: &str,
        ) -> Result<Vec<astra_services::multi_agent::EdgeDispatchRow>, String> {
            Err("MCP tools must not poll edge dispatch".to_string())
        }

        async fn deliver_result(
            &self,
            _identity: &astra_services::multi_agent::EdgeDispatchIdentity,
            _edge_agent_id: &str,
            _result_json: &str,
        ) -> Result<bool, astra_services::multi_agent::EdgeDispatchDeliveryError> {
            Err("MCP tools must not deliver edge dispatch results".into())
        }

        async fn fail_dispatch(
            &self,
            _identity: &astra_services::multi_agent::EdgeDispatchIdentity,
            _edge_agent_id: &str,
            _reason: &str,
        ) -> Result<bool, String> {
            Err("MCP tools must not fail edge dispatch results".to_string())
        }

        async fn wait_result(
            &self,
            _identity: &astra_services::multi_agent::EdgeDispatchIdentity,
            _timeout: Option<std::time::Duration>,
        ) -> Result<Option<String>, String> {
            Err("MCP tools must not wait for edge dispatch results".to_string())
        }

        async fn cleanup_stale(&self, _older_than: std::time::Duration) -> Result<u64, String> {
            Err("MCP tools must not clean edge dispatch".to_string())
        }
    }

    struct PanicEdgeRegistry;

    #[async_trait]
    impl astra_services::multi_agent::EdgeRegistryService for PanicEdgeRegistry {
        async fn register_or_update(
            &self,
            _user_id: &str,
            _edge_agent_id: &str,
            _edge_id_header: &str,
            _hostname: Option<&str>,
            _worktree_path: Option<&str>,
            _capabilities: Option<serde_json::Value>,
            _workspace_id: Option<&str>,
        ) -> Result<astra_services::multi_agent::EdgeAgentRecord, String> {
            Err("MCP tools must not update edge registry".to_string())
        }

        async fn heartbeat(
            &self,
            _user_id: &str,
            _edge_agent_id: &str,
            _edge_id_header: &str,
            _registration_claim_id: Option<&str>,
        ) -> Result<(), astra_services::multi_agent::HeartbeatError> {
            Err(astra_services::multi_agent::HeartbeatError::StorageFailure(
                "MCP tools must not heartbeat edge registry".to_string(),
            ))
        }

        async fn find_by_agent_id_and_workspace(
            &self,
            _edge_agent_id: &str,
            _workspace_id: Option<&str>,
        ) -> Result<Option<astra_services::multi_agent::EdgeAgentRecord>, String> {
            Ok(None)
        }

        async fn list_by_user(
            &self,
            _user_id: &str,
        ) -> Result<Vec<astra_services::multi_agent::EdgeAgentRecord>, String> {
            Err("MCP tools must not list edge registry".to_string())
        }

        async fn unregister_generation(
            &self,
            _user_id: &str,
            _edge_agent_id: &str,
            _edge_id_header: &str,
        ) -> Result<bool, String> {
            Err("MCP tools must not unregister edge registry".to_string())
        }
    }

    struct NoResultEdgeDispatch;

    #[async_trait]
    impl astra_services::multi_agent::EdgeDispatchService for NoResultEdgeDispatch {
        async fn admit_dispatch(
            &self,
            _identity: &astra_services::multi_agent::EdgeDispatchIdentity,
            _edge_agent_id: &str,
            _payload: &serde_json::Value,
        ) -> Result<
            astra_services::multi_agent::EdgeDispatchAdmission,
            astra_services::multi_agent::EdgeDispatchAdmissionError,
        > {
            Ok(astra_services::multi_agent::EdgeDispatchAdmission::Pending)
        }

        async fn admit_and_claim_direct_dispatch(
            &self,
            _identity: &astra_services::multi_agent::EdgeDispatchIdentity,
            _edge_agent_id: &str,
            _payload: &serde_json::Value,
        ) -> Result<
            astra_services::multi_agent::EdgeDirectDispatchAdmission,
            astra_services::multi_agent::EdgeDispatchAdmissionError,
        > {
            Ok(astra_services::multi_agent::EdgeDirectDispatchAdmission::Claimed)
        }

        async fn poll_pending(
            &self,
            _user_id: &str,
            _edge_agent_id: &str,
        ) -> Result<Vec<astra_services::multi_agent::EdgeDispatchRow>, String> {
            Ok(Vec::new())
        }

        async fn deliver_result(
            &self,
            _identity: &astra_services::multi_agent::EdgeDispatchIdentity,
            _edge_agent_id: &str,
            _result_json: &str,
        ) -> Result<bool, astra_services::multi_agent::EdgeDispatchDeliveryError> {
            Ok(true)
        }

        async fn fail_dispatch(
            &self,
            _identity: &astra_services::multi_agent::EdgeDispatchIdentity,
            _edge_agent_id: &str,
            _reason: &str,
        ) -> Result<bool, String> {
            Ok(true)
        }

        async fn wait_result(
            &self,
            _identity: &astra_services::multi_agent::EdgeDispatchIdentity,
            _timeout: Option<std::time::Duration>,
        ) -> Result<Option<String>, String> {
            Ok(None)
        }

        async fn cleanup_stale(&self, _older_than: std::time::Duration) -> Result<u64, String> {
            Ok(0)
        }
    }

    struct PendingEdgeDispatch {
        wait_started: StdMutex<Option<tokio::sync::oneshot::Sender<()>>>,
        failed_reasons: Arc<StdMutex<Vec<String>>>,
    }

    #[async_trait]
    impl astra_services::multi_agent::EdgeDispatchService for PendingEdgeDispatch {
        async fn admit_dispatch(
            &self,
            _identity: &astra_services::multi_agent::EdgeDispatchIdentity,
            _edge_agent_id: &str,
            _payload: &serde_json::Value,
        ) -> Result<
            astra_services::multi_agent::EdgeDispatchAdmission,
            astra_services::multi_agent::EdgeDispatchAdmissionError,
        > {
            Ok(astra_services::multi_agent::EdgeDispatchAdmission::Pending)
        }

        async fn admit_and_claim_direct_dispatch(
            &self,
            _identity: &astra_services::multi_agent::EdgeDispatchIdentity,
            _edge_agent_id: &str,
            _payload: &serde_json::Value,
        ) -> Result<
            astra_services::multi_agent::EdgeDirectDispatchAdmission,
            astra_services::multi_agent::EdgeDispatchAdmissionError,
        > {
            Ok(astra_services::multi_agent::EdgeDirectDispatchAdmission::Claimed)
        }

        async fn poll_pending(
            &self,
            _user_id: &str,
            _edge_agent_id: &str,
        ) -> Result<Vec<astra_services::multi_agent::EdgeDispatchRow>, String> {
            Ok(Vec::new())
        }

        async fn deliver_result(
            &self,
            _identity: &astra_services::multi_agent::EdgeDispatchIdentity,
            _edge_agent_id: &str,
            _result_json: &str,
        ) -> Result<bool, astra_services::multi_agent::EdgeDispatchDeliveryError> {
            Ok(true)
        }

        async fn fail_dispatch(
            &self,
            _identity: &astra_services::multi_agent::EdgeDispatchIdentity,
            _edge_agent_id: &str,
            reason: &str,
        ) -> Result<bool, String> {
            self.failed_reasons
                .lock()
                .expect("failed reasons lock")
                .push(reason.to_string());
            Ok(true)
        }

        async fn wait_result(
            &self,
            _identity: &astra_services::multi_agent::EdgeDispatchIdentity,
            _timeout: Option<std::time::Duration>,
        ) -> Result<Option<String>, String> {
            if let Some(sender) = self.wait_started.lock().expect("wait started lock").take() {
                let _ = sender.send(());
            }
            std::future::pending::<Result<Option<String>, String>>().await
        }

        async fn cleanup_stale(&self, _older_than: std::time::Duration) -> Result<u64, String> {
            Ok(0)
        }
    }

    struct OneEdgeRegistry {
        edge_agent_id: String,
    }

    #[async_trait]
    impl astra_services::multi_agent::EdgeRegistryService for OneEdgeRegistry {
        async fn register_or_update(
            &self,
            _user_id: &str,
            _edge_agent_id: &str,
            _edge_id_header: &str,
            _hostname: Option<&str>,
            _worktree_path: Option<&str>,
            _capabilities: Option<serde_json::Value>,
            _workspace_id: Option<&str>,
        ) -> Result<astra_services::multi_agent::EdgeAgentRecord, String> {
            Err("not needed for this test".to_string())
        }

        async fn heartbeat(
            &self,
            _user_id: &str,
            _edge_agent_id: &str,
            _edge_id_header: &str,
            _registration_claim_id: Option<&str>,
        ) -> Result<(), astra_services::multi_agent::HeartbeatError> {
            Ok(())
        }

        async fn find_by_agent_id_and_workspace(
            &self,
            edge_agent_id: &str,
            workspace_id: Option<&str>,
        ) -> Result<Option<astra_services::multi_agent::EdgeAgentRecord>, String> {
            if edge_agent_id != self.edge_agent_id {
                return Ok(None);
            }
            // This registry has no workspace scope (workspace_id = None).
            // Fail-closed: only match unscoped requests.
            if workspace_id.is_some() {
                return Ok(None);
            }
            Ok(Some(astra_services::multi_agent::EdgeAgentRecord {
                registry_id: format!("registry-{}", self.edge_agent_id),
                user_id: "test-user".to_string(),
                edge_agent_id: self.edge_agent_id.clone(),
                edge_id: format!("edge-id-{}", self.edge_agent_id),
                hostname: Some("MacBook Pro".to_string()),
                worktree_path: Some("/Users/test/project".to_string()),
                capabilities: Some(edge_runtime_environment_advertisement(&self.edge_agent_id)),
                workspace_id: None,
                materialization_id: Some(format!("materialization-{}", self.edge_agent_id)),
                registered_at: "2026-06-11T00:00:00Z".to_string(),
                last_heartbeat_at: "2026-06-11T00:00:00Z".to_string(),
            }))
        }

        async fn list_by_user(
            &self,
            user_id: &str,
        ) -> Result<Vec<astra_services::multi_agent::EdgeAgentRecord>, String> {
            Ok(vec![astra_services::multi_agent::EdgeAgentRecord {
                registry_id: format!("registry-{}", self.edge_agent_id),
                user_id: user_id.to_string(),
                edge_agent_id: self.edge_agent_id.clone(),
                edge_id: format!("edge-id-{}", self.edge_agent_id),
                hostname: Some("MacBook Pro".to_string()),
                worktree_path: Some("/Users/test/project".to_string()),
                capabilities: Some(edge_runtime_environment_advertisement(&self.edge_agent_id)),
                workspace_id: None,
                materialization_id: Some(format!("materialization-{}", self.edge_agent_id)),
                registered_at: "2026-06-11T00:00:00Z".to_string(),
                last_heartbeat_at: "2026-06-11T00:00:00Z".to_string(),
            }])
        }

        async fn unregister_generation(
            &self,
            _user_id: &str,
            _edge_agent_id: &str,
            _edge_id_header: &str,
        ) -> Result<bool, String> {
            Ok(true)
        }
    }

    fn edge_runtime_environment_advertisement(edge_agent_id: &str) -> serde_json::Value {
        let registry = astra_runtime_env::ToolRegistry::builtins();
        let binding = astra_runtime_env::RunBinding::resolve(
            astra_runtime_env::WorkspaceBinding::edge_workspace(
                "/Users/test/project",
                astra_runtime_env::WorkspaceAuthority::ReadWrite,
            ),
            astra_runtime_env::ExecutorBinding::edge_agent(edge_agent_id.to_string()),
            astra_runtime_env::RuntimeBinding::host_process(format!("edge-host:{edge_agent_id}")),
            astra_runtime_env::PolicyIntent::local_developer(),
            &registry,
        );
        serde_json::to_value(astra_runtime_env::RuntimeEnvironmentAdvertisement::new(
            binding,
        ))
        .expect("serialize edge runtime environment advertisement")
    }

    #[tokio::test]
    async fn mcp_tools_bypass_edge_dispatch() {
        let (mut exec, _dir) = test_executor();
        exec = exec.with_tool_execution_service(
            ToolExecutionService::builder()
                .edge_dispatch_service(Arc::new(PanicEdgeDispatch))
                .edge_registry_service(Arc::new(PanicEdgeRegistry))
                .build(),
        );
        exec.set_request_scoped_mcp_schemas(vec![json!({
            "type": "function",
            "function": {
                "name": "mcp__demo__search",
                "description": "Search the demo MCP source.",
                "parameters": {
                    "type": "object",
                    "properties": {"query": {"type": "string"}},
                    "required": ["query"]
                }
            }
        })]);
        assert!(
            exec.tool_engine.contains("mcp__demo__search"),
            "mcp__* calls should be owned by the ToolEngine prefix handler"
        );

        let result = exec
            .execute_with_metadata("mcp__demo__search", &json!({ "query": "hello" }))
            .await;

        assert!(result.is_error, "{result:?}");
        let parsed: Value = serde_json::from_str(&result.output).unwrap();
        assert_eq!(
            parsed["error_kind"],
            astra_core::ErrorKind::ToolBinding.as_str()
        );
        assert_eq!(parsed["retryable"], false);
        assert!(
            parsed["error"].as_str().unwrap().contains("MCP server"),
            "{}",
            result.output
        );
    }

    #[tokio::test]
    async fn invalid_mcp_shaped_tool_names_do_not_reach_dynamic_handler() {
        let (exec, _dir) = test_executor();

        assert!(
            !exec.tool_engine.contains("mcp__bad/name"),
            "validated MCP prefix handler must not accept non-canonical MCP names"
        );

        let result = exec
            .execute_with_metadata("mcp__bad/name", &json!({"query": "hello"}))
            .await;

        assert!(result.is_error, "{result:?}");
        let parsed: Value = serde_json::from_str(&result.output).unwrap();
        assert_eq!(
            parsed["error_kind"],
            astra_core::ErrorKind::ToolNotFound.as_str()
        );
        assert!(
            parsed["error"].as_str().unwrap().contains("Unknown tool"),
            "{}",
            result.output
        );
        let metadata = result.metadata.expect("typed rejection metadata");
        assert_eq!(
            metadata["error_kind"],
            astra_core::ErrorKind::ToolNotFound.as_str()
        );
        assert_eq!(metadata["disposition"], "rejected");
        assert_eq!(metadata["execution_started"], false);
    }

    #[tokio::test]
    async fn mcp_runtime_binding_busy_is_retryable_not_missing_binding() {
        let (mut exec, _dir) = test_executor();
        let manager = Arc::new(tokio::sync::RwLock::new(astra_mcp::McpClientManager::new()));
        exec.set_mcp_manager(Arc::clone(&manager));

        let _discovery_write_lock = manager.write().await;
        assert_eq!(
            exec.mcp_executor_tool_readiness("mcp__demo__search"),
            ExecutorToolReadiness::RuntimeBindingBusy("mcp_registry"),
            "MCP discovery/reconnect write-lock contention must be observable, not collapsed into missing binding"
        );

        let result = exec
            .executor_readiness_preflight_result("mcp__demo__search", &json!({"query": "hello"}))
            .expect("busy MCP registry should short-circuit with structured feedback");
        let parsed: Value = serde_json::from_str(&result.output).unwrap();
        assert_eq!(parsed["runtime_binding_state"], "busy");
        assert_eq!(parsed["runtime_binding_provider"], "mcp_registry");
        assert_eq!(parsed["retryable"], true);
        assert_eq!(
            parsed["error_kind"],
            astra_core::ErrorKind::ToolBinding.as_str()
        );
    }

    #[tokio::test]
    async fn disabled_server_builtin_catalog_keeps_explicit_sandbox_and_mcp_routes() {
        let (mut exec, _dir) = test_executor();
        exec = exec.with_server_builtin_tools_disabled();
        exec.set_request_scoped_mcp_schemas(vec![json!({
            "type": "function",
            "function": {
                "name": "mcp__demo__search",
                "description": "Search the demo MCP source.",
                "parameters": {
                    "type": "object",
                    "properties": {"query": {"type": "string"}},
                    "required": ["query"]
                }
            }
        })]);

        let sandbox_request =
            exec.tool_execution_request("bash", &json!({"command": "echo should-not-run"}));
        assert_eq!(
            exec.tool_execution_service
                .routing_decision(&sandbox_request),
            crate::server::tool_route_selection::ToolExecutionRouteKind::ServerLocal
        );
        let sandbox_tool = exec.execute_request_with_metadata(sandbox_request).await;
        assert!(!sandbox_tool.is_error, "{sandbox_tool:?}");
        assert!(
            sandbox_tool.output.contains("should-not-run"),
            "the selected sandbox route must execute the command: {sandbox_tool:?}"
        );

        let mcp_request =
            exec.tool_execution_request("mcp__demo__search", &json!({"query": "hello"}));
        let selected_offer = mcp_request
            .selected_offer
            .as_ref()
            .expect("request-scoped MCP schema must produce a selected offer");
        assert_eq!(
            selected_offer.offer_id,
            "mcp__demo__search@request-scoped-mcp"
        );
        assert_eq!(
            selected_offer.route,
            crate::server::tool_route_selection::ToolExecutionRouteKind::RequestScopedMcp
        );

        let mcp = exec
            .execute_with_metadata("mcp__demo__search", &json!({"query": "hello"}))
            .await;
        assert!(mcp.is_error, "{mcp:?}");
        let parsed: Value = serde_json::from_str(&mcp.output).unwrap();
        assert_eq!(parsed["status"], "failed");
        assert_eq!(
            parsed["error_kind"],
            astra_core::ErrorKind::ToolBinding.as_str()
        );
        assert_eq!(parsed["retryable"], false);
        assert!(
            parsed["error"].as_str().unwrap().contains("MCP server"),
            "{}",
            mcp.output
        );
    }

    #[tokio::test]
    async fn edge_bound_mcp_tool_events_show_mcp_transport_not_edge() {
        let (mut exec, _dir) = test_executor();
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        exec.set_work_surface_event_tx(tx);
        exec = exec.with_tool_execution_service(
            ToolExecutionService::builder()
                .edge_dispatch_service(Arc::new(PanicEdgeDispatch))
                .edge_registry_service(Arc::new(PanicEdgeRegistry))
                .build(),
        );
        exec.set_edge_workspace_binding(
            "edge-macbook-1",
            "MacBook Pro",
            "/Users/test/project",
            WorkspaceAuthority::ReadWrite,
        );
        exec.set_request_scoped_mcp_schemas(vec![json!({
            "type": "function",
            "function": {
                "name": "mcp__demo__search",
                "description": "Search the demo MCP source.",
                "parameters": {
                    "type": "object",
                    "properties": {"query": {"type": "string"}},
                    "required": ["query"]
                }
            }
        })]);

        let result = exec
            .execute_with_metadata(
                "mcp__demo__search",
                &json!({
                    "query": "hello",
                    "_tool_call_id": "call-mcp",
                    "_run_id": "run-mcp",
                }),
            )
            .await;

        assert!(result.is_error, "{result:?}");
        let parsed: Value = serde_json::from_str(&result.output).unwrap();
        assert_eq!(
            parsed["error_kind"],
            astra_core::ErrorKind::ToolBinding.as_str()
        );
        assert_eq!(parsed["retryable"], false);
        assert!(
            parsed["error"].as_str().unwrap().contains("MCP server"),
            "{}",
            result.output
        );
        let metadata = result.metadata.as_ref().expect("mcp metadata");
        assert_eq!(
            metadata["workspace"]["kind"], "none",
            "request-scoped MCP execution must not inherit an unrelated edge workspace binding"
        );
        assert_eq!(metadata["executor"]["kind"], "mcp");
        assert_eq!(metadata["executor"]["display_name"], "Request-scoped MCP");
        assert_eq!(metadata["transport"], "mcp_http");

        let mut events = Vec::new();
        while let Ok(event) = rx.try_recv() {
            events.push(event);
        }

        let routing = events
            .iter()
            .find(|event| event["type"] == "tool_routing_decision")
            .expect("tool_routing_decision");
        assert_eq!(routing["route"], "request_scoped_mcp");
        assert_eq!(routing["run_id"], "run-mcp");
        assert_eq!(
            routing["workspace"]["kind"], "none",
            "routing events must report the selected request-scoped MCP offer, not the ambient edge workspace"
        );
        assert_eq!(routing["executor"]["kind"], "mcp");
        assert_eq!(routing["transport"], "mcp_http");

        let started = events
            .iter()
            .find(|event| event["type"] == "tool_transport_started")
            .expect("tool_transport_started");
        assert_eq!(started["call_id"], "call-mcp");
        assert_eq!(started["executor"]["kind"], "mcp");
        assert_eq!(started["transport"], "mcp_http");

        let failed = events
            .iter()
            .find(|event| event["type"] == "tool_transport_failed")
            .expect("tool_transport_failed");
        assert_eq!(failed["call_id"], "call-mcp");
        assert_eq!(failed["executor"]["kind"], "mcp");
        assert_eq!(failed["transport"], "mcp_http");

        let ended = events
            .iter()
            .find(|event| event["type"] == "tool_call_end")
            .expect("tool_call_end");
        assert_eq!(ended["call_id"], "call-mcp");
        assert_eq!(ended["executor"]["kind"], "mcp");
        assert_eq!(ended["transport"], "mcp_http");
    }

    #[tokio::test]
    async fn server_sandbox_binding_executes_server_local_tools() {
        let (exec, _dir) = test_executor();

        let result = exec
            .execute_with_metadata("bash", &json!({"command": "pwd"}))
            .await;

        assert!(!result.is_error, "{result:?}");
        let pwd = std::fs::canonicalize(result.output.trim()).expect("canonical pwd");
        let workspace_root = std::fs::canonicalize(exec.workspace_root()).expect("canonical root");
        assert!(
            pwd == workspace_root,
            "expected pwd to be the server-local workspace root, got: {}",
            result.output
        );
        let metadata = result.metadata.expect("binding metadata");
        assert_eq!(metadata["workspace"]["kind"], "server_sandbox");
        assert_eq!(metadata["executor"]["kind"], "server_local");
        assert_eq!(metadata["transport"], "server_local");
        assert_eq!(metadata["runtime"]["session_manager"], "host_process");
        assert_eq!(metadata["runtime"]["isolation_backend"], "host_process");
        assert_eq!(metadata["runtime"]["launch_driver"], "in_process");
        assert_eq!(metadata["policy"]["revision"], 1);
        assert_eq!(
            metadata["runtime_environment"]["runtime"]["runtime_id"],
            "runtime:server-local"
        );
    }

    #[tokio::test]
    async fn unsupported_workspace_binding_emits_blocked_work_surface_events() {
        let (mut exec, _dir) = test_executor();
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        exec.set_work_surface_event_tx(tx);
        exec.set_execution_bindings(
            WorkspaceBinding {
                kind: WorkspaceBindingKind::CloudWorkspace,
                display_name: "Cloud workspace".to_string(),
                cwd: Some("/checkout/repo".to_string()),
                authority: WorkspaceAuthority::ReadOnly,
            },
            ExecutorBinding {
                kind: crate::server::tool_transport::ExecutorBindingKind::OrchestratorManaged,
                executor_id: "orchestrator:workspace-1".to_string(),
                display_name: "Orchestrator-managed executor".to_string(),
                transport: ToolTransportKind::SandboxResidentAgent,
                status: ExecutorStatus::Online,
            },
        );

        let result = exec
            .execute_with_metadata(
                "bash",
                &json!({
                    "command": "printf should-not-run",
                    "_tool_call_id": "call-unsupported-workspace",
                    "_run_id": "run-unsupported-workspace",
                }),
            )
            .await;

        assert!(result.is_error, "{result:?}");
        assert!(
            result
                .output
                .contains("sandbox resident agent transport adapter unavailable")
                && result.output.contains("changing the tool name"),
            "{}",
            result.output
        );
        let metadata = result.metadata.as_ref().expect("blocked metadata");
        assert_eq!(metadata["error_kind"], "transport_unavailable");
        assert_eq!(metadata["blocked"], true);
        assert_eq!(metadata["runtime_error"]["kind"], "transport_unavailable");
        assert_eq!(
            metadata["next_action"],
            "change_workspace_executor_runtime_or_policy"
        );
        assert_eq!(metadata["workspace"]["kind"], "cloud_workspace");
        assert_eq!(metadata["executor"]["status"], "online");

        let mut events = Vec::new();
        while let Ok(event) = rx.try_recv() {
            events.push(event);
        }

        let routing = events
            .iter()
            .find(|event| event["type"] == "tool_routing_decision")
            .expect("tool_routing_decision");
        assert_eq!(routing["route"], "sandbox_resident_agent");
        assert_eq!(routing["call_id"], "call-unsupported-workspace");

        let failed = events
            .iter()
            .find(|event| event["type"] == "tool_transport_failed")
            .expect("tool_transport_failed");
        assert_eq!(failed["call_id"], "call-unsupported-workspace");
        assert_eq!(failed["error_kind"], "transport_unavailable");
        assert_eq!(failed["workspace"]["kind"], "cloud_workspace");
        assert_eq!(failed["executor"]["status"], "online");

        let blocked = events
            .iter()
            .find(|event| {
                event["type"] == "run_blocked" && event["reason"] == "transport_unavailable"
            })
            .expect("run_blocked transport_unavailable");
        assert_eq!(blocked["run_id"], "run-unsupported-workspace");
        assert_eq!(blocked["call_id"], "call-unsupported-workspace");
        assert_eq!(blocked["reason"], "transport_unavailable");
        assert!(
            blocked["message"]
                .as_str()
                .is_some_and(|message| message.contains("changing the tool name")),
            "{blocked:?}"
        );
    }

    #[tokio::test]
    async fn edge_bound_binding_does_not_fallback_to_server_local_when_offline() {
        let (mut exec, _dir) = test_executor();
        exec.set_execution_bindings(
            WorkspaceBinding::edge_workspace(
                "MacBook Pro",
                "/Users/test/project",
                WorkspaceAuthority::ReadWrite,
            ),
            ExecutorBinding::edge_agent(
                "edge-macbook-1",
                "MacBook Pro",
                ToolTransportKind::EdgeWs,
                ExecutorStatus::Offline,
            ),
        );

        let result = exec
            .execute_with_metadata("bash", &json!({"command": "printf should-not-run"}))
            .await;

        assert!(result.is_error, "{result:?}");
        assert!(
            result.output.contains("changing the tool name"),
            "{}",
            result.output
        );
        assert!(
            !result.output.contains("should-not-run"),
            "edge-bound offline tool must not execute locally: {}",
            result.output
        );
        let metadata = result.metadata.expect("binding metadata");
        assert_eq!(metadata["workspace"]["kind"], "edge_workspace");
        assert_eq!(metadata["executor"]["kind"], "edge_agent");
    }

    #[tokio::test]
    async fn shared_network_web_search_prefers_bound_edge_provider() {
        let (mut exec, _dir) = test_executor();
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        exec.set_work_surface_event_tx(tx);
        exec.set_edge_workspace_binding(
            "edge-macbook-1",
            "MacBook Pro",
            "/Users/test/project",
            WorkspaceAuthority::ReadWrite,
        );

        let result = exec
            .execute_with_metadata(
                "web_search",
                &json!({
                    "query": "astra runtime",
                    "_tool_call_id": "call-web-search",
                    "_run_id": "run-web-search",
                }),
            )
            .await;

        assert!(result.is_error, "{result:?}");
        let metadata = result.metadata.as_ref().expect("edge runtime metadata");
        assert_eq!(metadata["error_kind"], "transport_unavailable");
        assert_eq!(metadata["execution_started"], false);
        assert_eq!(metadata["disposition"], "rejected");
        assert_eq!(metadata["failure_scope"], "executor_transport");
        assert_eq!(metadata["workspace"]["kind"], "edge_workspace");
        assert_eq!(metadata["executor"]["kind"], "edge_agent");

        let mut events = Vec::new();
        while let Ok(event) = rx.try_recv() {
            events.push(event);
        }

        let routing = events
            .iter()
            .find(|event| event["type"] == "tool_routing_decision")
            .expect("tool_routing_decision");
        assert_eq!(routing["route"], "edge_bound");
        assert_eq!(routing["run_id"], "run-web-search");
        assert_eq!(routing["workspace"]["kind"], "edge_workspace");
        assert_eq!(routing["executor"]["display_name"], "MacBook Pro");
        assert_eq!(routing["transport"], "edge_ws");

        let started = events
            .iter()
            .find(|event| event["type"] == "tool_transport_started")
            .expect("tool_transport_started");
        assert_eq!(started["call_id"], "call-web-search");
        assert_eq!(started["run_id"], "run-web-search");
        assert_eq!(started["workspace"]["kind"], "edge_workspace");
        assert_eq!(started["executor"]["display_name"], "MacBook Pro");
        assert_eq!(started["transport"], "edge_ws");
        assert!(
            events.iter().any(|event| event["type"] == "run_blocked"),
            "unavailable selected edge route must be observable: {events:?}"
        );
    }

    #[tokio::test]
    async fn edge_bound_offline_emits_actionable_blocked_work_surface_events() {
        let (mut exec, _dir) = test_executor();
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        exec.set_work_surface_event_tx(tx);
        exec.set_execution_bindings(
            WorkspaceBinding::edge_workspace(
                "MacBook Pro",
                "/Users/test/project",
                WorkspaceAuthority::ReadWrite,
            ),
            ExecutorBinding::edge_agent(
                "edge-macbook-1",
                "MacBook Pro",
                ToolTransportKind::EdgeWs,
                ExecutorStatus::Offline,
            ),
        );

        let result = exec
            .execute_with_metadata(
                "bash",
                &json!({
                    "command": "printf should-not-run",
                    "_tool_call_id": "call-offline",
                    "_run_id": "run-offline",
                }),
            )
            .await;

        assert!(result.is_error, "{result:?}");
        let mut events = Vec::new();
        while let Ok(event) = rx.try_recv() {
            events.push(event);
        }

        let routing = events
            .iter()
            .find(|event| event["type"] == "tool_routing_decision")
            .expect("tool_routing_decision");
        assert_eq!(routing["call_id"], "call-offline");
        assert_eq!(routing["run_id"], "run-offline");
        assert_eq!(routing["tool"], "bash");
        assert_eq!(routing["route"], "edge_bound");
        assert_eq!(routing["workspace"]["kind"], "edge_workspace");
        assert_eq!(routing["workspace"]["cwd"], "/Users/test/project");
        assert_eq!(routing["executor"]["kind"], "edge_agent");
        assert_eq!(routing["executor"]["executor_id"], "edge-macbook-1");
        assert_eq!(routing["executor"]["transport"], "edge_ws");
        assert_eq!(routing["transport"], "edge_ws");

        let started = events
            .iter()
            .find(|event| event["type"] == "tool_transport_started")
            .expect("tool_transport_started");
        assert_eq!(started["call_id"], "call-offline");
        assert_eq!(started["run_id"], "run-offline");
        assert_eq!(started["tool"], "bash");
        assert_eq!(started["workspace"]["kind"], "edge_workspace");
        assert_eq!(started["workspace"]["cwd"], "/Users/test/project");
        assert_eq!(started["executor"]["kind"], "edge_agent");
        assert_eq!(started["executor"]["executor_id"], "edge-macbook-1");
        assert_eq!(started["transport"], "edge_ws");

        let failed = events
            .iter()
            .find(|event| event["type"] == "tool_transport_failed")
            .expect("tool_transport_failed");
        assert_eq!(failed["call_id"], "call-offline");
        assert_eq!(failed["error_kind"], TOOL_ERROR_KIND_EXECUTOR_OFFLINE);
        assert_eq!(failed["executor"]["status"], "offline");
        assert_eq!(failed["workspace"]["kind"], "edge_workspace");

        let status = events
            .iter()
            .find(|event| event["type"] == "executor_status_changed")
            .expect("executor_status_changed");
        assert_eq!(status["status"], "offline");
        assert_eq!(status["executor"]["status"], "offline");
        assert_eq!(status["reason"], TOOL_ERROR_KIND_EXECUTOR_OFFLINE);
        assert_eq!(status["run_id"], "run-offline");

        let blocked = events
            .iter()
            .find(|event| event["type"] == "run_blocked" && event["reason"] == "executor_offline")
            .expect("run_blocked executor_offline");
        assert_eq!(blocked["call_id"], "call-offline");
        assert_eq!(blocked["run_id"], "run-offline");
        assert_eq!(blocked["tool"], "bash");
        assert!(
            blocked["message"]
                .as_str()
                .is_some_and(|message| message.contains("changing the tool name")),
            "{blocked:?}"
        );
    }

    #[tokio::test]
    async fn edge_transport_disconnect_emits_degraded_blocked_work_surface_events() {
        let (mut exec, _dir) = test_executor();
        let (tx, mut rx) = tokio::sync::mpsc::channel(32);
        exec.set_work_surface_event_tx(tx);
        exec = exec.with_tool_execution_service(
            ToolExecutionService::builder()
                .edge_dispatch_service(Arc::new(NoResultEdgeDispatch))
                .edge_registry_service(Arc::new(OneEdgeRegistry {
                    edge_agent_id: "edge-macbook-1".to_string(),
                }))
                .build(),
        );
        exec.set_edge_workspace_binding(
            "edge-macbook-1",
            "MacBook Pro",
            "/Users/test/project",
            WorkspaceAuthority::ReadWrite,
        );

        let result = exec
            .execute_with_metadata(
                "bash",
                &json!({
                    "command": "printf edge",
                    "_tool_call_id": "call-transport-disconnected",
                    "_run_id": "run-transport-disconnected",
                }),
            )
            .await;

        assert!(result.is_error, "{result:?}");
        let mut events = Vec::new();
        while let Ok(event) = rx.try_recv() {
            events.push(event);
        }

        let failed = events
            .iter()
            .find(|event| event["type"] == "tool_transport_failed")
            .expect("tool_transport_failed");
        assert_eq!(failed["call_id"], "call-transport-disconnected");
        assert_eq!(failed["error_kind"], TOOL_ERROR_KIND_TRANSPORT_DISCONNECTED);
        assert_eq!(failed["reason"], TOOL_ERROR_KIND_TRANSPORT_DISCONNECTED);
        assert_eq!(failed["executor"]["status"], "degraded");
        assert_eq!(failed["workspace"]["kind"], "edge_workspace");

        let status = events
            .iter()
            .find(|event| {
                event["type"] == "executor_status_changed"
                    && event["reason"] == TOOL_ERROR_KIND_TRANSPORT_DISCONNECTED
            })
            .expect("executor_status_changed");
        assert_eq!(status["status"], "degraded");
        assert_eq!(status["executor"]["status"], "degraded");
        assert_eq!(status["run_id"], "run-transport-disconnected");

        let blocked = events
            .iter()
            .find(|event| {
                event["type"] == "run_blocked" && event["reason"] == "transport_disconnected"
            })
            .expect("run_blocked transport_disconnected");
        assert_eq!(blocked["call_id"], "call-transport-disconnected");
        assert_eq!(blocked["run_id"], "run-transport-disconnected");
        assert_eq!(blocked["tool"], "bash");
        assert_eq!(blocked["reason"], TOOL_ERROR_KIND_TRANSPORT_DISCONNECTED);
        assert!(
            blocked["message"]
                .as_str()
                .is_some_and(|message| message.contains("transport 'edge_ws' disconnected")),
            "{blocked:?}"
        );
    }

    #[tokio::test]
    async fn cancel_token_interrupts_pending_edge_transport_with_structured_events() {
        let (mut exec, _dir) = test_executor();
        let cancel_token = Arc::new(tokio_util::sync::CancellationToken::new());
        exec = exec.with_cancel_token(Some(cancel_token.clone()));
        let (wait_started_tx, wait_started_rx) = tokio::sync::oneshot::channel();
        let failed_reasons = Arc::new(StdMutex::new(Vec::new()));
        let (event_tx, mut event_rx) = tokio::sync::mpsc::channel(32);
        exec.set_work_surface_event_tx(event_tx);
        exec = exec.with_tool_execution_service(
            ToolExecutionService::builder()
                .edge_dispatch_service(Arc::new(PendingEdgeDispatch {
                    wait_started: StdMutex::new(Some(wait_started_tx)),
                    failed_reasons: failed_reasons.clone(),
                }))
                .edge_registry_service(Arc::new(OneEdgeRegistry {
                    edge_agent_id: "edge-macbook-1".to_string(),
                }))
                .build(),
        );
        exec.set_edge_workspace_binding(
            "edge-macbook-1",
            "MacBook Pro",
            "/Users/test/project",
            WorkspaceAuthority::ReadWrite,
        );

        let handle = tokio::spawn(async move {
            exec.execute_with_metadata(
                "bash",
                &json!({
                    "command": "printf edge",
                    "_tool_call_id": "call-cancelled",
                    "_run_id": "run-cancelled",
                }),
            )
            .await
        });

        tokio::time::timeout(std::time::Duration::from_secs(1), wait_started_rx)
            .await
            .expect("timed out waiting for edge ledger wait to start")
            .expect("wait started sender dropped");
        cancel_token.cancel();

        let result = tokio::time::timeout(std::time::Duration::from_secs(1), handle)
            .await
            .expect("cancelled edge transport should return promptly")
            .expect("tool task should not panic");
        assert!(result.is_error, "{result:?}");
        assert!(result.output.contains("cancelled"), "{result:?}");
        let model_error: Value = serde_json::from_str(&result.output)
            .expect("cancelled tool result must retain a typed model-facing envelope");
        assert_eq!(model_error["status"], "cancelled");
        assert_eq!(model_error["error_kind"], TOOL_ERROR_KIND_CANCELLED);
        assert_eq!(model_error["retryable"], false);
        let metadata = result.metadata.as_ref().expect("cancelled metadata");
        assert_eq!(metadata["error_kind"], TOOL_ERROR_KIND_CANCELLED);
        assert_eq!(metadata["reason"], TOOL_ERROR_KIND_CANCELLED);
        assert_eq!(metadata["cancelled"], true);
        assert_eq!(metadata["workspace"]["kind"], "edge_workspace");
        assert_eq!(metadata["executor"]["kind"], "edge_agent");
        assert_eq!(
            *failed_reasons.lock().expect("failed reasons lock"),
            vec![TOOL_ERROR_KIND_CANCELLED.to_string()],
            "cancelling a ledger-dispatched edge tool must release the pending dispatch"
        );

        let mut events = Vec::new();
        while let Ok(event) = event_rx.try_recv() {
            events.push(event);
        }

        let failed = events
            .iter()
            .find(|event| event["type"] == "tool_transport_failed")
            .expect("tool_transport_failed");
        assert_eq!(failed["call_id"], "call-cancelled");
        assert_eq!(failed["run_id"], "run-cancelled");
        assert_eq!(failed["error_kind"], TOOL_ERROR_KIND_CANCELLED);
        assert_eq!(failed["reason"], TOOL_ERROR_KIND_CANCELLED);
        assert_eq!(failed["cancelled"], true);
        assert_eq!(failed["workspace"]["kind"], "edge_workspace");
        assert_eq!(failed["executor"]["kind"], "edge_agent");

        let ended = events
            .iter()
            .find(|event| event["type"] == "tool_call_end")
            .expect("tool_call_end");
        assert_eq!(ended["call_id"], "call-cancelled");
        assert_eq!(ended["run_id"], "run-cancelled");
        assert_eq!(ended["error_kind"], TOOL_ERROR_KIND_CANCELLED);
        assert_eq!(ended["cancelled"], true);
    }

    #[tokio::test]
    async fn already_cancelled_tool_skips_route_boundary_events() {
        let (mut exec, _dir) = test_executor();
        let cancel_token = Arc::new(tokio_util::sync::CancellationToken::new());
        cancel_token.cancel();
        exec = exec.with_cancel_token(Some(cancel_token));
        let (event_tx, mut event_rx) = tokio::sync::mpsc::channel(8);
        exec.set_work_surface_event_tx(event_tx);

        let result = exec
            .execute_with_metadata(
                "bash",
                &json!({
                    "command": "printf no-route",
                    "_tool_call_id": "call-already-cancelled",
                    "_run_id": "run-already-cancelled",
                }),
            )
            .await;

        assert!(result.is_error, "{result:?}");
        assert!(result.output.contains("cancelled"), "{result:?}");
        let model_error: Value = serde_json::from_str(&result.output)
            .expect("early cancellation must retain a typed model-facing envelope");
        assert_eq!(model_error["status"], "cancelled");
        assert_eq!(model_error["error_kind"], TOOL_ERROR_KIND_CANCELLED);
        assert!(
            event_rx.try_recv().is_err(),
            "early cancellation must not enter route boundary event emission"
        );
    }

    #[tokio::test]
    async fn work_surface_events_include_binding_metadata_and_public_arguments() {
        let (mut exec, _dir) = test_executor();
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        exec.set_work_surface_event_tx(tx);
        exec.emit_binding_snapshot();

        let result = exec
            .execute_with_metadata(
                "bash",
                &json!({
                    "command": "printf ok",
                    "_tool_call_id": "call-1",
                    "_run_id": "run-1",
                }),
            )
            .await;
        assert!(!result.is_error, "{result:?}");

        let mut events = Vec::new();
        while let Ok(event) = rx.try_recv() {
            events.push(event);
        }

        assert!(
            events
                .iter()
                .any(|event| event["type"] == "workspace_bound"),
            "{events:?}"
        );
        assert!(
            events.iter().any(|event| event["type"] == "executor_bound"),
            "{events:?}"
        );
        let routing = events
            .iter()
            .find(|event| event["type"] == "tool_routing_decision")
            .expect("tool_routing_decision");
        assert_eq!(routing["call_id"], "call-1");
        assert_eq!(routing["run_id"], "run-1");
        let started = events
            .iter()
            .find(|event| event["type"] == "tool_transport_started")
            .expect("tool_transport_started");
        assert_eq!(started["run_id"], "run-1");
        assert_eq!(started["workspace"]["kind"], "server_sandbox");
        assert_eq!(started["executor"]["kind"], "server_local");
        assert_eq!(started["arguments"]["command"], "printf ok");
        assert!(
            started["arguments"].get("_tool_call_id").is_none(),
            "{started:?}"
        );
        assert!(started["arguments"].get("_run_id").is_none(), "{started:?}");
        let transport_completed = events
            .iter()
            .find(|event| event["type"] == "tool_transport_completed")
            .expect("tool_transport_completed");
        assert_eq!(transport_completed["run_id"], "run-1");
        let completed = events
            .iter()
            .find(|event| event["type"] == "tool_call_end")
            .expect("tool_call_end");
        assert_eq!(completed["call_id"], "call-1");
        assert_eq!(completed["run_id"], "run-1");
        assert_eq!(completed["workspace"]["kind"], "server_sandbox");
        assert_eq!(completed["transport"], "server_local");
    }

    fn cleanup_session_artifacts(session_id: &str) {
        std::fs::remove_dir_all(
            astra_services::session_journal::local_sessions_dir().join(session_id),
        )
        .ok();
    }

    fn session_state_test_executor(
        turn_index: u32,
    ) -> (
        RuntimeToolExecutor,
        TempDir,
        String,
        std::sync::Arc<std::sync::RwLock<crate::observability::ObservabilitySession>>,
    ) {
        let dir = TempDir::new().unwrap();
        let session_id = format!("test-session-{}", uuid::Uuid::new_v4());
        let mut workspace =
            astra_services::session_workspace::WorkspaceMetadata::new(&session_id, "test-model");
        workspace.cwd = dir.path().display().to_string();
        astra_services::session_workspace::write_workspace(&workspace).unwrap();

        let mut exec = RuntimeToolExecutor::new(
            dir.path().to_path_buf(),
            "test-user".into(),
            session_id.clone(),
            None,
            None,
        );
        let session = std::sync::Arc::new(std::sync::RwLock::new(
            crate::observability::ObservabilitySession::new_simple(&session_id),
        ));
        session.write().unwrap().turn_number = turn_index;
        exec.set_observability_session(session.clone());
        exec.set_turn_index(turn_index);
        (exec, dir, session_id, session)
    }

    #[tokio::test]
    async fn agent_spawn_without_context_uses_shared_hard_error() {
        let (exec, _dir) = test_executor();
        let result = exec
            .execute_with_metadata(
                "agent",
                &json!({
                    "action": "spawn",
                    "description": "Review code",
                    "prompt": "Review the current diff"
                }),
            )
            .await;

        assert!(result.is_error, "{result:?}");
        let value: Value = serde_json::from_str(&result.output).unwrap();
        assert_eq!(value["status"], "failed");
        let error = value["error"].as_str().unwrap_or("");
        assert!(
            error.contains("multi-agent runtime is not connected"),
            "{}",
            result.output
        );
        assert_eq!(
            value["error_kind"].as_str(),
            Some(astra_core::ErrorKind::ToolBinding.as_str())
        );
        assert_eq!(
            result
                .metadata
                .as_ref()
                .and_then(|metadata| metadata.get("error_kind"))
                .and_then(Value::as_str),
            Some(astra_core::ErrorKind::ToolBinding.as_str())
        );
    }

    #[tokio::test]
    async fn agent_spawn_wrapper_rejection_comes_from_shared_handler() {
        let (exec, _dir) = test_executor();
        let result = exec
            .execute_with_metadata(
                "agent",
                &json!({
                    "spawn": {
                        "description": "Review code",
                        "prompt": "Review the current diff"
                    }
                }),
            )
            .await;

        assert_tool_invalid_args(&result);
    }

    #[tokio::test]
    async fn agent_tools_execute_through_canonical_runtime_dispatch() {
        let (exec, _dir) = test_executor();
        assert!(
            !exec.tool_engine.contains("agent"),
            "agent must use typed runtime dispatch, not a second ToolEngine handler"
        );
        assert!(!exec.tool_engine.contains("agent_fanout"));

        let delegate = exec
            .execute_with_metadata(
                "agent",
                &json!({
                    "action": "spawn",
                    "description": "Review code",
                    "prompt": "Review the current diff"
                }),
            )
            .await;
        assert!(delegate.is_error, "{delegate:?}");
        assert!(
            delegate
                .output
                .contains("multi-agent runtime is not connected"),
            "{delegate:?}"
        );
        assert!(
            delegate
                .metadata
                .as_ref()
                .is_some_and(|metadata| metadata.contains_key("runtime_environment")),
            "Typed agent dispatch errors should still receive execution metadata"
        );

        let fanout = exec
            .execute_with_metadata(
                "agent_fanout",
                &json!({
                    "action": "start",
                    "target_count": 1,
                    "slots": [{"description": "Review code", "prompt": "Review the diff"}]
                }),
            )
            .await;
        assert!(fanout.is_error, "{fanout:?}");
        assert!(
            fanout
                .output
                .contains("multi-agent runtime is not connected"),
            "{fanout:?}"
        );
        assert!(
            fanout
                .metadata
                .as_ref()
                .is_some_and(|metadata| metadata.contains_key("runtime_environment")),
            "Typed agent_fanout dispatch errors should still receive execution metadata"
        );
    }

    #[derive(Clone)]
    struct StaticAskUserGate {
        expected_prompt: Value,
        decision: AskUserDecision,
    }

    #[async_trait]
    impl AskUserGate for StaticAskUserGate {
        async fn request_questionnaire(
            &self,
            _request_id: &str,
            prompt: &AskUserPrompt,
        ) -> AskUserDecision {
            let mut actual = serde_json::to_value(prompt).unwrap();
            let mut expected = self.expected_prompt.clone();
            strip_null_timeout_ms(&mut actual);
            strip_null_timeout_ms(&mut expected);
            assert_eq!(actual, expected);
            self.decision.clone()
        }
    }

    fn strip_null_timeout_ms(value: &mut Value) {
        match value {
            Value::Object(map) => {
                if matches!(map.get("timeout_ms"), Some(Value::Null)) {
                    map.remove("timeout_ms");
                }
                for nested in map.values_mut() {
                    strip_null_timeout_ms(nested);
                }
            }
            Value::Array(items) => {
                for item in items {
                    strip_null_timeout_ms(item);
                }
            }
            _ => {}
        }
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    struct AskUserResolvedProgress {
        request_id: String,
        outcome: String,
        answers: Vec<String>,
        was_custom: Option<bool>,
        error: Option<String>,
    }

    #[derive(Debug, Default)]
    struct RecordingProgressCallback {
        ask_user: std::sync::Mutex<Vec<AskUserResolvedProgress>>,
    }

    #[async_trait]
    impl astra_tools::ToolProgressCallback for RecordingProgressCallback {
        async fn tool_started(&self, _call_id: &str, _tool_name: &str, _args: &Value) {}

        async fn tool_output_delta(&self, _call_id: &str, _delta: &str) {}

        async fn tool_completed(&self, _call_id: &str, _result: &str, _success: bool) {}

        async fn ask_user_resolved(
            &self,
            request_id: &str,
            outcome: &str,
            answers: &[String],
            was_custom: Option<bool>,
            error: Option<&str>,
        ) {
            self.ask_user.lock().unwrap().push(AskUserResolvedProgress {
                request_id: request_id.to_string(),
                outcome: outcome.to_string(),
                answers: answers.to_vec(),
                was_custom,
                error: error.map(ToString::to_string),
            });
        }
    }

    #[derive(Debug, Default)]
    struct RecordingAuxiliaryWriter {
        events: std::sync::Mutex<Vec<crate::TurnAuxiliaryEventRecord>>,
    }

    #[async_trait]
    impl crate::TurnAuxiliaryEventWriter for RecordingAuxiliaryWriter {
        async fn persist_events(
            &self,
            events: Vec<crate::TurnAuxiliaryEventRecord>,
        ) -> Result<(), String> {
            self.events.lock().unwrap().extend(events);
            Ok(())
        }
    }

    // ── Path traversal security ────────────────────────────────────────

    #[tokio::test]
    async fn server_tool_search_finds_catalog_tool() {
        let (exec, _dir) = test_executor_with_agent_context();
        assert!(
            exec.tool_engine.contains("tool_search"),
            "tool_search should be registered in ToolEngine as a context-aware handler"
        );
        exec.set_current_activatable_tool_names(HashSet::from(["agent_fanout".to_string()]));
        let result = exec
            .execute_with_metadata("tool_search", &json!({"names":["agent_fanout"]}))
            .await;
        assert!(
            !result.is_error,
            "tool_search must succeed for agent_fanout"
        );
        let parsed: Value = serde_json::from_str(&result.output).unwrap();
        assert!(
            parsed["missing"].as_array().unwrap().is_empty(),
            "agent_fanout must resolve on server path; got: {}",
            result.output
        );
    }

    #[tokio::test]
    async fn default_tool_search_does_not_resolve_workspace_runtime_tools() {
        let dir = TempDir::new().unwrap();
        let exec = RuntimeToolExecutor::new(
            dir.path().to_path_buf(),
            "test-user".into(),
            "test-session".into(),
            None,
            None,
        );

        for missing in ["bash", "read_file", "git"] {
            let result = exec
                .execute_with_metadata("tool_search", &json!({"names":[missing]}))
                .await;
            let parsed: Value = serde_json::from_str(&result.output).unwrap();
            assert!(
                parsed["matches"].as_array().unwrap().is_empty(),
                "{missing} must not resolve without a workspace/runtime binding; got: {}",
                result.output
            );
            assert!(
                parsed["missing"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|value| value.as_str() == Some(missing)),
                "{missing} must be reported missing from the current search pool; got: {}",
                result.output
            );
        }
    }

    #[tokio::test]
    async fn server_tool_search_does_not_resolve_hidden_ask_user() {
        let (exec, _dir) = test_executor();
        exec.set_current_searchable_tool_schemas(&[
            json!({"type": "function", "function": {"name": "bash"}}),
            json!({"type": "function", "function": {"name": "tool_search"}}),
        ]);

        let result = exec
            .execute_with_metadata("tool_search", &json!({"names":["ask_user"]}))
            .await;
        let parsed: Value = serde_json::from_str(&result.output).unwrap();
        assert!(
            parsed["matches"].as_array().unwrap().is_empty(),
            "hidden ask_user must not resolve on server path; got: {}",
            result.output
        );
        assert!(
            parsed["missing"]
                .as_array()
                .unwrap()
                .iter()
                .any(|value| value.as_str() == Some("ask_user")),
            "hidden ask_user must be reported missing from current search pool; got: {}",
            result.output
        );
    }

    #[tokio::test]
    async fn server_tool_search_does_not_resolve_conflicting_searchable_schema_name() {
        let (exec, _dir) = test_executor();
        exec.set_current_searchable_tool_schemas(&[
            json!({"type": "function", "function": {"name": "tool_search"}}),
            json!({
                "type": "function",
                "function": {
                    "name": "github",
                    "parameters": {
                        "type": "object",
                        "properties": {
                            "query": { "type": "string" }
                        }
                    }
                }
            }),
            json!({
                "type": "function",
                "function": {
                    "name": "github",
                    "parameters": {
                        "type": "object",
                        "properties": {
                            "q": { "type": "string" }
                        }
                    }
                }
            }),
        ]);

        let result = exec
            .execute_with_metadata("tool_search", &json!({"names":["github"]}))
            .await;
        let parsed: Value = serde_json::from_str(&result.output).unwrap();

        assert!(
            parsed["matches"].as_array().unwrap().is_empty(),
            "conflicting searchable schema must fail closed instead of resolving through catalog search; got: {}",
            result.output
        );
        assert_eq!(parsed["missing"][0].as_str(), Some("github"));
    }

    /// Deferred tools must still be discoverable via `tool_search(names=["NAME"])`
    /// even though they are *not* in the per-turn visible slice. Without this
    /// the activation flow deadlocks: prompt instructs the model to select a
    /// deferred tool, but the search pool excludes it. visible ∪ activatable
    /// is the right pool.
    #[tokio::test]
    async fn server_tool_search_resolves_deferred_via_activatable_set() {
        let (exec, _dir) = test_executor_with_agent_context();
        exec.set_current_searchable_tool_schemas(&[
            json!({"type": "function", "function": {"name": "bash"}}),
            json!({"type": "function", "function": {"name": "tool_search"}}),
        ]);
        // The deferred manifest advertises agent_fanout for this turn.
        exec.set_current_activatable_tool_names(HashSet::from(["agent_fanout".to_string()]));

        let result = exec
            .execute_with_metadata("tool_search", &json!({"names":["agent_fanout"]}))
            .await;
        let parsed: Value = serde_json::from_str(&result.output).unwrap();
        let matched_names: Vec<String> = parsed["matches"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|m| m["name"].as_str().map(String::from))
            .collect();
        assert!(
            matched_names.iter().any(|n| n == "agent_fanout"),
            "deferred name from the activatable set must resolve through tool_search; got: {}",
            result.output
        );
    }

    #[tokio::test]
    async fn capability_source_executor_search_installs_canonical_offer_and_restores_without_rpc() {
        use super::super::capability_source::tests::{
            http_fixture, register_fixture_candidate, request,
        };
        let fixture = http_fixture(false).await;
        let (mut exec, _dir) = test_executor();
        exec.user_id = fixture.scope.user_id.clone();
        exec.session_id = fixture.scope.session_id.clone();
        exec.set_agent_binding_mcp(fixture.transport.clone());
        exec.set_capability_source(Some(fixture.source()));
        let key =
            register_fixture_candidate(exec.capability_source.as_ref().unwrap(), &fixture).await;
        assert!(key.len() <= 64);
        assert!(!exec.tool_runtime_ready(&key));
        let search_request = request(
            &fixture.scope,
            "tool_search",
            json!({"names":[format!("  {key}  "),key]}),
        );
        let found = exec
            .execute_source_tool_search(&search_request)
            .await
            .unwrap();
        assert!(!found.is_error, "{found:?}");
        let value: Value = serde_json::from_str(&found.output).unwrap();
        assert_eq!(value["matches"][0]["name"], key);
        assert!(exec.tool_runtime_ready(&key));
        let offer = exec.tool_admission_context().resolved_provider_descriptors[&key].clone();
        assert_eq!(
            offer.identity.native_tool_id.as_str(),
            fixture.candidate.capability.native_id
        );
        let result = exec
            .execute_server_local_tool(&request(&fixture.scope, &key, json!({})), None)
            .await
            .result;
        assert!(!result.is_error, "{result:?}");
        let (mut reopened, _dir2) = test_executor();
        reopened.user_id = fixture.scope.user_id.clone();
        reopened.session_id = fixture.scope.session_id.clone();
        reopened.set_agent_binding_mcp(fixture.transport.clone());
        reopened.set_capability_source(Some(fixture.source()));
        let activations = astra_turn_core::tool::deferred_activation::deferred_tool_activations_from_tool_search_output(&found.output);
        let expired = reopened
            .restore_source_selections(fixture.scope.clone(), &activations, None)
            .await
            .unwrap();
        assert!(expired.is_empty());
        assert!(reopened.tool_runtime_ready(&key));
        let restored = reopened
            .execute_source_tool_search(&search_request)
            .await
            .unwrap();
        assert!(!restored.is_error);
        assert_eq!(
            reopened
                .tool_admission_context()
                .resolved_provider_descriptors[&key],
            offer
        );
        let calls = fixture.calls.lock().unwrap();
        assert_eq!(
            calls
                .iter()
                .filter(|call| call["method"] == "astra/capabilities/describe")
                .count(),
            1
        );
        assert_eq!(
            calls
                .iter()
                .filter(|call| call["method"] == "astra/capabilities/invoke")
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn capability_source_tool_selection_requires_exact_key_without_case_folding() {
        use super::super::capability_source::tests::{
            http_fixture, register_fixture_candidate, request,
        };
        let fixture = http_fixture(false).await;
        let (mut exec, _dir) = test_executor();
        exec.user_id = fixture.scope.user_id.clone();
        exec.session_id = fixture.scope.session_id.clone();
        exec.set_agent_binding_mcp(fixture.transport.clone());
        exec.set_capability_source(Some(fixture.source()));
        let key =
            register_fixture_candidate(exec.capability_source.as_ref().unwrap(), &fixture).await;
        for invalid in [
            vec![key.to_ascii_uppercase()],
            vec![key.replace("get_me", "Get_me")],
            vec!["mcp__cap__typo".into()],
            vec![
                key.clone(),
                key.clone(),
                key.to_ascii_uppercase(),
                key.clone(),
            ],
        ] {
            let rejected = exec
                .execute_source_tool_search(&request(
                    &fixture.scope,
                    "tool_search",
                    json!({"names":invalid}),
                ))
                .await
                .unwrap();
            assert!(
                rejected.is_error,
                "case-folded or malformed key was accepted: {invalid:?}"
            );
            assert!(
                fixture.calls.lock().unwrap().is_empty(),
                "invalid name reached provider"
            );
        }
        // Check the public boundary before materialization. The raw list
        // limit applies even if the spellings would deduplicate later.
        let limit = astra_tools::tool_search::MAX_SELECTION_NAMES;
        let batch = |size| {
            request(
                &fixture.scope,
                "tool_search",
                json!({"names": vec![key.as_str(); size]}),
            )
        };
        let too_many = exec
            .execute_server_local_tool(&batch(limit + 1), None)
            .await
            .result;
        assert!(too_many.is_error);
        assert!(
            too_many.output.contains(&format!("at most {limit}")),
            "{}",
            too_many.output
        );
        assert!(fixture.calls.lock().unwrap().is_empty());

        let selected = exec
            .execute_server_local_tool(&batch(limit), None)
            .await
            .result;
        assert!(!selected.is_error, "{}", selected.output);
        assert_eq!(fixture.calls.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn capability_source_skill_selection_uses_skill_without_describing_a_tool() {
        use super::super::capability_source::tests::{
            http_fixture, register_fixture_candidate, request,
        };
        let fixture = http_fixture(true).await;
        let (mut exec, _dir) = test_executor();
        exec.user_id = fixture.scope.user_id.clone();
        exec.session_id = fixture.scope.session_id.clone();
        exec.set_agent_binding_mcp(fixture.transport.clone());
        exec.set_capability_source(Some(fixture.source()));
        let key =
            register_fixture_candidate(exec.capability_source.as_ref().unwrap(), &fixture).await;
        let rejected = exec
            .execute_source_tool_search(&request(
                &fixture.scope,
                "tool_search",
                json!({"names":[key]}),
            ))
            .await
            .unwrap();
        assert!(rejected.is_error);
        let error: Value = serde_json::from_str(&rejected.output).unwrap();
        assert_eq!(error["mode"], "error");
        assert_eq!(error["status"], "failed");
        assert_eq!(error["error"], "selection_is_skill");
        assert_eq!(error["skill_name"], key);
        assert_eq!(error["activation"], format!("skill(skill_name:\"{key}\")"));
        assert!(fixture.calls.lock().unwrap().is_empty());
        assert!(!exec.tool_runtime_ready(&key));
    }

    #[tokio::test]
    async fn capability_source_local_dispatch_preserves_deadline_and_missing_policy_fences() {
        use super::super::capability_source::tests::{
            http_fixture, register_fixture_candidate, request,
        };
        let fixture = http_fixture(false).await;
        let (mut exec, _dir) = test_executor();
        exec.user_id = fixture.scope.user_id.clone();
        exec.session_id = fixture.scope.session_id.clone();
        exec.set_agent_binding_mcp(fixture.transport.clone());
        exec.set_capability_source(Some(fixture.source()));
        let key =
            register_fixture_candidate(exec.capability_source.as_ref().unwrap(), &fixture).await;
        let found = exec
            .execute_source_tool_search(&request(
                &fixture.scope,
                "tool_search",
                json!({"names":[key]}),
            ))
            .await
            .unwrap();
        assert!(!found.is_error);
        let mut expired = request(&fixture.scope, &key, json!({}));
        expired.policy.admission_deadline = Some(std::time::Instant::now());
        let rejected = exec.execute_server_local_tool(&expired, None).await.result;
        assert!(rejected.is_error);
        let metadata = rejected.metadata.as_ref().unwrap();
        assert_eq!(
            metadata["error_kind"],
            astra_core::ErrorKind::BudgetExhausted.as_str()
        );
        assert_eq!(metadata["execution_started"], false);
        assert_eq!(metadata["side_effects_maybe"], false);

        exec.set_provider_policy_index(Default::default());
        let rejected = exec
            .execute_server_local_tool(&request(&fixture.scope, &key, json!({})), None)
            .await
            .result;
        assert!(rejected.is_error);
        assert_eq!(
            rejected.metadata.as_ref().unwrap()["error_kind"],
            astra_tools::TOOL_ERROR_KIND_WORKSPACE_EFFECT_UNDECLARED
        );
        assert_eq!(
            fixture.calls.lock().unwrap().len(),
            1,
            "only describe may reach the provider; neither rejected invocation may dispatch"
        );
    }

    #[tokio::test]
    async fn capability_source_local_dispatch_retains_native_cancelled_before_dispatch_result() {
        use super::super::capability_source::tests::{
            http_fixture, register_fixture_candidate, request,
        };
        let fixture = http_fixture(false).await;
        let (mut exec, _dir) = test_executor();
        exec.user_id = fixture.scope.user_id.clone();
        exec.session_id = fixture.scope.session_id.clone();
        exec.set_agent_binding_mcp(fixture.transport.clone());
        exec.set_capability_source(Some(fixture.source()));
        let key =
            register_fixture_candidate(exec.capability_source.as_ref().unwrap(), &fixture).await;
        let found = exec
            .execute_source_tool_search(&request(
                &fixture.scope,
                "tool_search",
                json!({"names":[key]}),
            ))
            .await
            .unwrap();
        assert!(!found.is_error);
        let cancel = CancellationToken::new();
        cancel.cancel();
        let rejected = exec
            .execute_server_local_tool(&request(&fixture.scope, &key, json!({})), Some(&cancel))
            .await
            .result;
        assert!(rejected.is_error);
        let metadata = rejected.metadata.as_ref().unwrap();
        assert_eq!(
            metadata["error_kind"],
            astra_tools::TOOL_ERROR_KIND_CANCELLED
        );
        assert_eq!(metadata["cancelled"], true);
        assert_ne!(
            metadata.get("mcp_call_dispatched"),
            Some(&Value::Bool(true))
        );
        assert_eq!(
            fixture.calls.lock().unwrap().len(),
            1,
            "cancelled selection must not dispatch invoke"
        );
    }

    #[tokio::test]
    async fn capability_source_previous_run_selections_expire_without_hydrating_or_rpc() {
        use super::super::capability_source::tests::{
            http_fixture, register_fixture_candidate, request,
        };
        let fixture = http_fixture(false).await;
        let (mut exec, _dir) = test_executor();
        exec.user_id = fixture.scope.user_id.clone();
        exec.session_id = fixture.scope.session_id.clone();
        exec.set_agent_binding_mcp(fixture.transport.clone());
        exec.set_capability_source(Some(fixture.source()));
        let key =
            register_fixture_candidate(exec.capability_source.as_ref().unwrap(), &fixture).await;
        let found = exec
            .execute_source_tool_search(&request(
                &fixture.scope,
                "tool_search",
                json!({"names":[key]}),
            ))
            .await
            .unwrap();
        assert!(!found.is_error);
        let activations = astra_turn_core::tool::deferred_activation::deferred_tool_activations_from_tool_search_output(&found.output);
        let engine = crate::server::run::engine::RunEngine::new(fixture.store.clone());
        assert!(
            engine
                .persist_status_if_current(astra_services::runs::RunStatusCasRequest {
                    user_id: &fixture.scope.user_id,
                    expected_session_id: &fixture.scope.session_id,
                    run_id: &fixture.scope.run_id,
                    status: "completed",
                    waiting_for: None,
                    error_message: None,
                    expected_statuses: &["running"],
                })
                .await
                .unwrap()
        );
        engine
            .start_run(
                "source-next-run",
                &fixture.scope.user_id,
                &fixture.scope.session_id,
            )
            .await
            .unwrap();
        let run = engine
            .load_run(&fixture.scope.user_id, "source-next-run")
            .await
            .unwrap()
            .unwrap();
        let scope = super::super::capability_source::SourceScope {
            run_id: run.run_id,
            generation: run.run_generation,
            ..fixture.scope.clone()
        };
        let (mut next, _next_dir) = test_executor();
        next.user_id = scope.user_id.clone();
        next.session_id = scope.session_id.clone();
        next.set_agent_binding_mcp(fixture.transport.clone());
        next.set_capability_source(Some(fixture.source()));
        assert_eq!(
            next.restore_source_selections(scope.clone(), &activations, None)
                .await
                .unwrap(),
            vec![key.clone()]
        );
        assert!(!next.tool_runtime_ready(&key));
        let rejected = next
            .execute_source_tool_search(&request(&scope, "tool_search", json!({"names":[key]})))
            .await
            .unwrap();
        assert!(rejected.is_error);
        assert_eq!(
            fixture.calls.lock().unwrap().len(),
            1,
            "expired keys cannot cause a provider lookup"
        );
    }

    #[tokio::test]
    async fn server_tool_search_multi_selection_remains_complete_and_activatable() {
        let (exec, _dir) = test_executor_with_agent_context();
        exec.set_current_searchable_tool_schemas(&[json!({
            "type":"function", "function":{"name":"tool_search"}
        })]);
        exec.set_current_activatable_tool_names(HashSet::from([
            "agent".to_string(),
            "agent_fanout".to_string(),
        ]));
        let result = exec
            .execute_with_metadata("tool_search", &json!({"names":["agent", "agent_fanout"]}))
            .await;
        assert!(!result.is_error);
        assert_eq!(
            astra_tools::model_result_presentation(result.metadata.as_ref()),
            astra_tools::ModelResultPresentation::SourceBounded
        );
        let activations = astra_turn_core::tool::deferred_activation::deferred_tool_activations_from_tool_search_output(&result.output);
        assert_eq!(activations.len(), 2);
        assert!(result.output.len() <= astra_tools::tool_search::MAX_SELECTION_RESULT_BYTES);
    }

    #[tokio::test]
    async fn server_tool_search_uses_production_surface_not_tool_engine_inventory() {
        let (exec, _dir) = test_executor_with_agent_context();
        let exec = exec
            .with_capabilities(crate::capabilities::lifecycle_server_capabilities(
                true, true,
            ))
            .with_enforce_server_tool_capabilities(true);
        let searchable = exec.capability_filtered_server_tool_schemas();
        exec.set_current_searchable_tool_schemas(&searchable);

        let task = exec
            .execute_with_metadata("tool_search", &json!({"names":["task"]}))
            .await;
        let parsed_task: Value = serde_json::from_str(&task.output).unwrap();
        assert!(
            parsed_task["matches"]
                .as_array()
                .unwrap()
                .iter()
                .all(|m| m["name"].as_str() != Some("task_board")),
            "retired task mutation authority must not be searchable: {}",
            task.output
        );

        let mo_query = exec
            .execute_with_metadata("tool_search", &json!({"names":["mo_query"]}))
            .await;
        let parsed_mo_query: Value = serde_json::from_str(&mo_query.output).unwrap();
        assert!(
            parsed_mo_query["matches"].as_array().unwrap().is_empty(),
            "tool_search must not surface DB debug tools merely because ToolEngine can execute them; got: {}",
            mo_query.output
        );
        assert!(
            parsed_mo_query["missing"]
                .as_array()
                .unwrap()
                .iter()
                .any(|value| value.as_str() == Some("mo_query")),
            "mo_query must be reported missing from the current production search pool; got: {}",
            mo_query.output
        );
    }

    #[tokio::test]
    async fn disabled_runtime_tool_offer_prunes_executor_surface_and_tool_search() {
        let (mut exec, _dir) = test_executor();
        exec = exec.with_tool_execution_service(
            ToolExecutionService::builder()
                .initial_disabled_tool_offers(&["bash@server-sandbox".to_string()])
                .build(),
        );

        let names = schema_name_set(exec.tool_schemas());
        assert!(
            !names.contains("bash"),
            "disabled runtime tool offers must not be prompt-visible"
        );
        assert!(
            !exec.tool_runtime_ready("bash"),
            "disabled runtime tool offers must not be readiness-visible"
        );

        let searchable = exec.capability_filtered_server_tool_schemas();
        exec.set_current_searchable_tool_schemas(&searchable);
        let result = exec
            .execute_with_metadata("tool_search", &json!({"names":["bash"]}))
            .await;
        let parsed: Value = serde_json::from_str(&result.output).unwrap();
        assert!(
            parsed["matches"].as_array().unwrap().is_empty(),
            "tool_search must not rediscover a policy-disabled runtime tool: {}",
            result.output
        );
        assert!(
            parsed["missing"]
                .as_array()
                .unwrap()
                .iter()
                .any(|value| value.as_str() == Some("bash")),
            "disabled runtime tool offer should be reported missing from searchable surface: {}",
            result.output
        );
    }

    #[tokio::test]
    async fn provider_allowlist_prunes_server_service_surface_and_tool_search_results() {
        let dir = TempDir::new().unwrap();
        let mut allowed = HashMap::new();
        allowed.insert(
            "server-builtin".to_string(),
            HashSet::from(["memory".to_string()]),
        );
        allowed.insert(
            "server-control-plane".to_string(),
            HashSet::from(["tool_search".to_string()]),
        );
        let exec = RuntimeToolExecutor::new(
            dir.path().to_path_buf(),
            "test-user".into(),
            "test-session".into(),
            None,
            None,
        )
        .with_tool_execution_service(
            ToolExecutionService::builder()
                .initial_provider_allowed_tools(allowed)
                .build(),
        );

        let names = schema_name_set(exec.tool_schemas());
        assert!(names.contains("memory"));
        assert!(
            !names.contains("web_search"),
            "server service tools excluded by provider allowlist must not be visible"
        );
        assert!(
            !exec.tool_runtime_ready("web_search"),
            "provider-disallowed server service tool must not be ready"
        );

        let searchable = exec.capability_filtered_server_tool_schemas();
        exec.set_current_searchable_tool_schemas(&searchable);
        let result = exec
            .execute_with_metadata("tool_search", &json!({"names":["web_search"]}))
            .await;
        let parsed: Value = serde_json::from_str(&result.output).unwrap_or_else(|error| {
            panic!(
                "tool_search must return search JSON, parse error={error}, output={}",
                result.output
            )
        });
        assert!(
            parsed["matches"].as_array().unwrap().is_empty(),
            "tool_search must not rediscover a provider-disallowed server service tool: {}",
            result.output
        );
    }

    #[tokio::test]
    async fn server_tool_search_hides_request_scoped_mcp_without_runtime_binding() {
        let (exec, _dir) = test_executor();
        let schema = json!({
            "type": "function",
            "function": {
                "name": "mcp__calculator",
                "description": "Evaluate arithmetic expression.",
                "parameters": {
                    "type": "object",
                    "properties": {"expr": {"type": "string"}},
                    "required": ["expr"]
                }
            }
        });
        exec.set_request_scoped_mcp_schemas(vec![schema]);

        let result = exec
            .execute_with_metadata("tool_search", &json!({"names":["mcp__calculator"]}))
            .await;
        let parsed: Value = serde_json::from_str(&result.output).unwrap();
        assert!(
            parsed["matches"].as_array().unwrap().is_empty(),
            "MCP schema must not resolve before a request-scoped MCP provider owns it; got: {}",
            result.output
        );
        assert_eq!(parsed["missing"][0].as_str(), Some("mcp__calculator"));
    }

    #[tokio::test]
    async fn server_tool_search_resolves_request_scoped_mcp_with_runtime_binding() {
        let (mut exec, _dir) = test_executor();
        let schema = json!({
            "type": "function",
            "function": {
                "name": "mcp__calculator",
                "description": "Evaluate arithmetic expression.",
                "parameters": {
                    "type": "object",
                    "properties": {"expr": {"type": "string"}},
                    "required": ["expr"]
                }
            }
        });
        exec.set_request_scoped_mcp_schemas(vec![schema]);
        exec.set_agent_binding_mcp(Arc::new(
            crate::server::runtime_mcp::AgentBindingMcpRuntime::for_tests(
                "calculator",
                &["mcp__calculator"],
            ),
        ));

        let result = exec
            .execute_with_metadata("tool_search", &json!({"names":["mcp__calculator"]}))
            .await;
        let parsed: Value = serde_json::from_str(&result.output).unwrap();
        assert!(
            parsed["missing"].as_array().unwrap().is_empty(),
            "MCP schema must resolve when a request-scoped MCP provider owns it; got: {}",
            result.output
        );
        assert_eq!(
            parsed["matches"][0]["name"].as_str(),
            Some("mcp__calculator")
        );
    }

    #[tokio::test]
    async fn server_tool_search_hides_disabled_request_scoped_mcp_offer() {
        let (mut exec, _dir) = test_executor();
        let schema = json!({
            "type": "function",
            "function": {
                "name": "mcp__calculator",
                "description": "Evaluate arithmetic expression.",
                "parameters": {
                    "type": "object",
                    "properties": {"expr": {"type": "string"}},
                    "required": ["expr"]
                }
            }
        });
        exec.set_request_scoped_mcp_schemas(vec![schema]);
        exec.set_agent_binding_mcp(Arc::new(
            crate::server::runtime_mcp::AgentBindingMcpRuntime::for_tests(
                "calculator",
                &["mcp__calculator"],
            ),
        ));
        exec = exec.with_tool_execution_service(
            ToolExecutionService::builder()
                .initial_disabled_tool_offers(&["mcp__calculator@request-scoped-mcp".to_string()])
                .build(),
        );

        assert!(
            !exec.tool_runtime_ready("mcp__calculator"),
            "policy-disabled MCP offers must not be readiness-visible"
        );
        let result = exec
            .execute_with_metadata("tool_search", &json!({"names":["mcp__calculator"]}))
            .await;
        let parsed: Value = serde_json::from_str(&result.output).unwrap();
        assert!(
            parsed["matches"].as_array().unwrap().is_empty(),
            "tool_search must not rediscover disabled request-scoped MCP offers: {}",
            result.output
        );
        assert_eq!(parsed["missing"][0].as_str(), Some("mcp__calculator"));
    }

    #[tokio::test]
    async fn disabled_request_scoped_mcp_offer_without_schema_does_not_create_offer() {
        let (mut exec, _dir) = test_executor();
        exec = exec.with_tool_execution_service(
            ToolExecutionService::builder()
                .initial_disabled_tool_offers(&["mcp__ghost__query@request-scoped-mcp".to_string()])
                .build(),
        );

        assert!(
            !exec.tool_runtime_ready("mcp__ghost__query"),
            "a disabled selector must not synthesize a request-scoped MCP offer"
        );
        let result = exec
            .execute_with_metadata("tool_search", &json!({"names":["mcp__ghost__query"]}))
            .await;
        assert!(!result.is_error, "{result:?}");
        let parsed: Value = serde_json::from_str(&result.output).unwrap();
        assert!(
            parsed["matches"].as_array().unwrap().is_empty(),
            "disabled selector without a schema must not synthesize a request-scoped MCP offer: {}",
            result.output
        );
        assert_eq!(parsed["missing"][0].as_str(), Some("mcp__ghost__query"));
    }

    #[test]
    fn request_scoped_mcp_request_binding_is_selected_offer_driven() {
        let (mut exec, _dir) = test_executor();
        exec.set_edge_workspace_binding(
            "edge-macbook-1",
            "MacBook Pro",
            "/Users/test/project",
            WorkspaceAuthority::ReadWrite,
        );
        exec.set_request_scoped_mcp_schemas(vec![json!({
            "type": "function",
            "function": {
                "name": "mcp__calculator",
                "description": "Evaluate arithmetic expression.",
                "parameters": {
                    "type": "object",
                    "properties": {"expr": {"type": "string"}},
                    "required": ["expr"]
                }
            }
        })]);

        let request = exec.tool_execution_request("mcp__calculator", &json!({"expr": "1+1"}));

        assert_eq!(request.workspace.kind, WorkspaceBindingKind::None);
        assert_eq!(request.executor.kind, ExecutorBindingKind::Mcp);
        assert_eq!(request.executor.executor_id, "request-scoped-mcp");
        let offer = request.selected_offer.expect("selected MCP offer");
        assert_eq!(offer.offer_id, "mcp__calculator@request-scoped-mcp");
        assert_eq!(offer.provider_id, "request-scoped-mcp");
        assert_eq!(
            offer.route,
            crate::server::tool_route_selection::ToolExecutionRouteKind::RequestScopedMcp
        );
    }

    #[test]
    fn request_scoped_mcp_invocation_offer_uses_resolved_provider_identity() {
        let (exec, _dir) = test_executor();
        exec.set_request_scoped_mcp_schemas(vec![json!({
            "type": "function",
            "function": {
                "name": "mcp__provider-tools__read",
                "description": "Read data through a provider-managed MCP tool.",
                "parameters": {"type": "object"}
            }
        })]);
        let policy = semantic_read_provider_policy(
            astra_turn_types::ResolvedSemanticCacheBaseline::Disabled,
        );
        let identity = astra_turn_types::ToolInvocationIdentity::new(
            "test-user",
            "test-session",
            "run-1",
            "turn-1",
            "call-1",
        )
        .unwrap();

        let mut request = exec.tool_execution_request_for_invocation(
            &identity,
            "mcp__provider-tools__read",
            &json!({"path": "report.txt"}),
            Some(&policy),
        );
        let offer = request.selected_offer.as_ref().expect("selected MCP offer");
        assert_eq!(offer.provider_id, "binding-a");
        assert_eq!(offer.native_tool_id.as_deref(), Some("native-read"));
        assert_eq!(offer.schema_digest.as_deref(), Some("descriptor-v1"));
        assert_eq!(offer.offer_id, "mcp__provider-tools__read@binding-a");

        request.policy.resolved_provider_policy = Some(policy);
        request.policy.admission_snapshot =
            Some(crate::server::tool_execution_binding::ToolExecutionAdmissionSnapshot::default());
        crate::server::tool_invocation_decision::ToolInvocationDecisionSnapshot::resolve(
            &request,
            crate::server::tool_route_selection::ToolExecutionRouteKind::RequestScopedMcp,
            &astra_runtime_env::ToolRegistry::builtins(),
        )
        .expect("resolved provider identity must agree with the selected offer");
    }

    #[test]
    fn mcp_prefixed_name_without_discovered_offer_does_not_override_binding() {
        let (mut exec, _dir) = test_executor();
        exec.set_edge_workspace_binding(
            "edge-macbook-1",
            "MacBook Pro",
            "/Users/test/project",
            WorkspaceAuthority::ReadWrite,
        );

        let request = exec.tool_execution_request("mcp__ghost__query", &json!({"query": "hello"}));

        assert_eq!(request.workspace.kind, WorkspaceBindingKind::EdgeWorkspace);
        assert_eq!(request.executor.kind, ExecutorBindingKind::EdgeAgent);
        assert_eq!(request.executor.executor_id, "edge-macbook-1");
        assert!(
            request.selected_offer.is_none(),
            "mcp__ prefix alone must not synthesize a selected offer"
        );
    }

    #[tokio::test]
    async fn server_tool_search_hides_provider_disallowed_request_scoped_mcp_tool() {
        let (mut exec, _dir) = test_executor();
        let schema = json!({
            "type": "function",
            "function": {
                "name": "mcp__calculator",
                "description": "Evaluate arithmetic expression.",
                "parameters": {
                    "type": "object",
                    "properties": {"expr": {"type": "string"}},
                    "required": ["expr"]
                }
            }
        });
        exec.set_request_scoped_mcp_schemas(vec![schema]);
        exec.set_agent_binding_mcp(Arc::new(
            crate::server::runtime_mcp::AgentBindingMcpRuntime::for_tests(
                "calculator",
                &["mcp__calculator"],
            ),
        ));
        exec = exec.with_tool_execution_service(
            ToolExecutionService::builder()
                .initial_provider_allowed_tools(HashMap::from([(
                    "request-scoped-mcp".to_string(),
                    HashSet::from(["mcp__other__query".to_string()]),
                )]))
                .build(),
        );

        assert!(
            !exec.tool_runtime_ready("mcp__calculator"),
            "provider-disallowed MCP tools must not be readiness-visible"
        );
        let result = exec
            .execute_with_metadata("tool_search", &json!({"names":["mcp__calculator"]}))
            .await;
        let parsed: Value = serde_json::from_str(&result.output).unwrap();
        assert!(
            parsed["matches"].as_array().unwrap().is_empty(),
            "tool_search must not rediscover provider-disallowed MCP tools: {}",
            result.output
        );
        assert_eq!(parsed["missing"][0].as_str(), Some("mcp__calculator"));
    }

    #[tokio::test]
    async fn disabled_request_scoped_mcp_offer_blocks_execution() {
        let (mut exec, _dir) = test_executor();
        let schema = json!({
            "type": "function",
            "function": {
                "name": "mcp__calculator",
                "description": "Evaluate arithmetic expression.",
                "parameters": {
                    "type": "object",
                    "properties": {"expr": {"type": "string"}},
                    "required": ["expr"]
                }
            }
        });
        exec.set_request_scoped_mcp_schemas(vec![schema]);
        exec.set_agent_binding_mcp(Arc::new(
            crate::server::runtime_mcp::AgentBindingMcpRuntime::for_tests(
                "calculator",
                &["mcp__calculator"],
            ),
        ));
        exec = exec.with_tool_execution_service(
            ToolExecutionService::builder()
                .initial_disabled_tool_offers(&["mcp__calculator@request-scoped-mcp".to_string()])
                .build(),
        );

        let result = exec
            .execute_with_metadata("mcp__calculator", &json!({"expr": "1+1"}))
            .await;
        assert!(result.is_error, "{result:?}");
        assert!(
            result
                .output
                .contains("disabled by the server administrator")
                || result.output.contains("policy denied"),
            "disabled MCP direct execution should fail closed with a policy error: {}",
            result.output
        );
    }

    #[tokio::test]
    async fn server_tool_search_hides_conflicting_request_scoped_mcp_schemas() {
        let (mut exec, _dir) = test_executor();
        exec.set_request_scoped_mcp_schemas(vec![
            json!({
                "type": "function",
                "function": {
                    "name": "mcp__calculator",
                    "description": "Evaluate arithmetic expression.",
                    "parameters": {
                        "type": "object",
                        "properties": {"expr": {"type": "string"}},
                        "required": ["expr"]
                    }
                }
            }),
            json!({
                "type": "function",
                "function": {
                    "name": "mcp__calculator",
                    "description": "Evaluate arithmetic expression.",
                    "parameters": {
                        "type": "object",
                        "properties": {"expression": {"type": "string"}},
                        "required": ["expression"]
                    }
                }
            }),
        ]);
        exec.set_agent_binding_mcp(Arc::new(
            crate::server::runtime_mcp::AgentBindingMcpRuntime::for_tests(
                "calculator",
                &["mcp__calculator"],
            ),
        ));

        let result = exec
            .execute_with_metadata("tool_search", &json!({"names":["mcp__calculator"]}))
            .await;
        let parsed: Value = serde_json::from_str(&result.output).unwrap();

        assert!(
            parsed["matches"].as_array().unwrap().is_empty(),
            "conflicting request-scoped MCP schemas must not first-win into tool_search; got: {}",
            result.output
        );
        assert_eq!(parsed["missing"][0].as_str(), Some("mcp__calculator"));
    }

    #[tokio::test]
    async fn ask_user_returns_structured_response_from_gate() {
        let (mut exec, _dir) = test_executor();
        assert!(
            exec.tool_engine.contains("ask_user"),
            "ask_user should be registered in ToolEngine as a context-aware interactive handler"
        );
        exec.set_ask_user_gate(Arc::new(StaticAskUserGate {
            expected_prompt: json!({
                "context": "Need both product choices",
                "questions": [
                    {
                        "header": "Choice",
                        "question": "Which option?",
                        "options": [
                            {"label": "first", "description": null, "preview": "preview-first"},
                            {"label": "second", "description": null, "preview": "preview-second"}
                        ],
                        "multi_select": false,
                        "allow_freeform": false
                    },
                    {
                        "header": "Features",
                        "question": "Which features?",
                        "options": [
                            {"label": "Alpha", "description": null, "preview": null},
                            {"label": "Beta", "description": null, "preview": null}
                        ],
                        "multi_select": true,
                        "allow_freeform": true
                    }
                ]
            }),
            decision: AskUserDecision::Submitted(AskUserAnswers {
                answers: vec![
                    AskUserQuestionAnswer {
                        id: None,
                        question: "Which features?".into(),
                        answers: vec!["Beta".into(), "Custom".into()],
                        multi_select: false,
                        annotation: Some(AskUserAnnotation {
                            notes: Some("ship both".into()),
                            preview: Some("ignored".into()),
                        }),
                    },
                    AskUserQuestionAnswer {
                        id: None,
                        question: "Which option?".into(),
                        answers: vec!["first".into()],
                        multi_select: true,
                        annotation: Some(AskUserAnnotation {
                            notes: Some("preview matters".into()),
                            preview: Some("ignored".into()),
                        }),
                    },
                ],
            }),
        }));

        let result = exec
            .execute_with_metadata(
                "ask_user",
                &json!({
                    "context": "Need both product choices",
                    "questions": [
                        {
                            "header": "Choice",
                            "question": "Which option?",
                            "options": [
                                {"label": "first", "preview": "preview-first"},
                                {"label": "second", "preview": "preview-second"}
                            ],
                            "allow_freeform": false
                        },
                        {
                            "header": "Features",
                            "question": "Which features?",
                            "options": ["Alpha", "Beta"],
                            "multi_select": true,
                            "allow_freeform": true
                        }
                    ]
                }),
            )
            .await;

        assert!(!result.is_error);
        assert_eq!(
            serde_json::from_str::<Value>(&result.output).unwrap(),
            json!({
                "answers": {
                    "Which option?": "first",
                    "Which features?": ["Beta", "Custom"]
                },
                "annotations": {
                    "Which option?": {"notes": "preview matters", "preview": "preview-first"},
                    "Which features?": {"notes": "ship both"}
                }
            })
        );
    }

    #[tokio::test]
    async fn ask_user_requires_interactive_gate() {
        let (exec, _dir) = test_executor();
        let result = exec
            .execute_with_metadata(
                "ask_user",
                &json!({
                    "questions": [{
                        "header": "Confirm",
                        "question": "Continue?",
                        "options": ["Yes", "No"]
                    }]
                }),
            )
            .await;

        assert!(result.is_error);
        assert!(result.output.contains("interactive client connection"));
    }

    #[tokio::test]
    async fn ask_user_rejects_invalid_choice_count() {
        let (exec, _dir) = test_executor();
        let result = exec
            .execute_with_metadata(
                "ask_user",
                &json!({
                    "questions": [{
                        "header": "Pick",
                        "question": "Pick one",
                        "options": ["only-one"],
                        "allow_freeform": false
                    }]
                }),
            )
            .await;

        assert!(result.is_error);
        assert!(result.output.contains("needs 2-9 options"));
    }

    #[tokio::test]
    async fn ask_user_emits_progress_and_auxiliary_events() {
        let (mut exec, _dir) = test_executor();
        exec.set_ask_user_gate(Arc::new(StaticAskUserGate {
            expected_prompt: json!({
                "context": null,
                "questions": [{
                    "header": "Choice",
                    "question": "Which option?",
                    "options": [
                        {"label": "first", "description": null, "preview": null},
                        {"label": "second", "description": null, "preview": null}
                    ],
                    "multi_select": false,
                    "allow_freeform": true
                }]
            }),
            decision: AskUserDecision::Submitted(AskUserAnswers {
                answers: vec![AskUserQuestionAnswer {
                    id: None,
                    question: "Which option?".into(),
                    answers: vec!["custom".into()],
                    multi_select: false,
                    annotation: None,
                }],
            }),
        }));
        let progress = Arc::new(RecordingProgressCallback::default());
        exec.set_progress_callback(progress.clone());
        let auxiliary = Arc::new(RecordingAuxiliaryWriter::default());
        exec.set_auxiliary_event_writer(auxiliary.clone());

        let result = exec
            .execute_with_metadata(
                "ask_user",
                &json!({
                    "questions": [{
                        "header": "Choice",
                        "question": "Which option?",
                        "options": ["first", "second"]
                    }]
                }),
            )
            .await;

        assert!(!result.is_error);
        let progress_events = progress.ask_user.lock().unwrap();
        assert_eq!(progress_events.len(), 1);
        assert_eq!(progress_events[0].outcome, "submitted");
        assert_eq!(progress_events[0].answers, vec!["custom".to_string()]);
        assert_eq!(progress_events[0].was_custom, Some(true));

        let aux_events = auxiliary.events.lock().unwrap();
        assert_eq!(aux_events.len(), 2);
        assert_eq!(aux_events[0].event_type, "ask_user_prompted");
        assert_eq!(aux_events[1].event_type, "ask_user_submitted");
        assert_eq!(
            aux_events[1].metadata.as_ref().unwrap()["ask_user"]["response"]["outcome"],
            "submitted"
        );
        assert_eq!(
            aux_events[0].metadata.as_ref().unwrap()["ask_user"]["prompt"]["question_count"],
            1
        );
    }

    // ── File operations ────────────────────────────────────────────────

    #[tokio::test]
    async fn read_file_returns_content_with_line_numbers() {
        let (exec, dir) = test_executor();
        std::fs::write(dir.path().join("hello.txt"), "line1\nline2\nline3\n").unwrap();
        let result = exec
            .execute("read_file", &json!({"path": "hello.txt"}))
            .await;
        assert!(result.contains("1\tline1"));
        assert!(result.contains("2\tline2"));
        assert!(result.contains("3\tline3"));
    }

    #[tokio::test]
    async fn read_file_respects_start_and_end_line() {
        let (exec, dir) = test_executor();
        std::fs::write(dir.path().join("f.txt"), "a\nb\nc\nd\ne\n").unwrap();
        let result = exec
            .execute(
                "read_file",
                &json!({"path": "f.txt", "start_line": 2, "end_line": 4}),
            )
            .await;
        assert!(!result.contains("1\ta"));
        assert!(result.contains("2\tb"));
        assert!(result.contains("3\tc"));
        assert!(result.contains("4\td"));
        assert!(!result.contains("5\te"));
    }

    #[tokio::test]
    async fn read_file_outline_returns_outline() {
        let (exec, dir) = test_executor();
        std::fs::write(
            dir.path().join("lib.rs"),
            "pub struct User;\n\npub fn parse() {}\nfn helper() {}\n",
        )
        .unwrap();
        let result = exec
            .execute("read_file", &json!({"path": "lib.rs", "outline": true}))
            .await;
        assert!(result.contains("# Outline"), "got: {result}");
        assert!(result.contains("parse"), "got: {result}");
    }

    #[tokio::test]
    async fn read_file_large_full_read_returns_preview() {
        let (exec, dir) = test_executor();
        // Use multi-line content exceeding 80KB so the preview path triggers.
        let mut large = String::new();
        for i in 1..=3000 {
            large.push_str(&format!(
                "line {}: some padding content here to make the file larger\n",
                i
            ));
        }
        std::fs::write(dir.path().join("big.txt"), &large).unwrap();
        let result = exec.execute("read_file", &json!({"path": "big.txt"})).await;
        assert!(result.contains("Large file preview"), "got: {result}");
        assert!(result.contains("start_line/end_line"), "got: {result}");
    }

    #[tokio::test]
    async fn read_file_missing_file_returns_error() {
        let (exec, _dir) = test_executor();
        let result = exec
            .execute("read_file", &json!({"path": "nonexistent.txt"}))
            .await;
        assert!(result.contains("PATH_RESOLUTION_FAILED"));
    }

    #[tokio::test]
    async fn read_file_missing_path_param_returns_error() {
        let (exec, _dir) = test_executor();
        let result = exec.execute_with_metadata("read_file", &json!({})).await;
        assert_tool_invalid_args(&result);
    }

    #[tokio::test]
    async fn read_file_blocks_path_traversal() {
        let (exec, dir) = test_executor();
        let outside = tempfile::tempdir_in(dir.path().parent().unwrap()).unwrap();
        let marker = outside.path().join("marker.txt");
        std::fs::write(&marker, "SYNTHETIC_OUTSIDE_MARKER").unwrap();
        let relative = format!(
            "../{}/marker.txt",
            outside.path().file_name().unwrap().to_str().unwrap()
        );
        let result = exec.execute("read_file", &json!({"path": relative})).await;
        assert!(result.contains("SANDBOX_DENIED"));
        assert!(!result.contains("SYNTHETIC_OUTSIDE_MARKER"));
        assert_eq!(
            std::fs::read_to_string(marker).unwrap(),
            "SYNTHETIC_OUTSIDE_MARKER"
        );
    }

    #[tokio::test]
    async fn read_file_blocks_sensitive_workspace_file() {
        let (exec, dir) = test_executor();
        let marker = dir.path().join("config.env");
        std::fs::write(&marker, "SYNTHETIC_CREDENTIAL_MARKER").unwrap();
        let result = exec
            .execute("read_file", &json!({"path": "config.env"}))
            .await;
        assert!(
            result.contains("blocked as a sensitive credential path"),
            "{result}"
        );
        assert!(!result.contains("SYNTHETIC_CREDENTIAL_MARKER"));
        assert_eq!(
            std::fs::read_to_string(marker).unwrap(),
            "SYNTHETIC_CREDENTIAL_MARKER"
        );
    }

    #[tokio::test]
    async fn write_file_creates_and_writes() {
        let (exec, dir) = test_executor();
        let result = exec
            .execute(
                "write_file",
                &json!({"path": "out.txt", "content": "hello world"}),
            )
            .await;
        assert!(result.contains("Successfully wrote"));
        let content = std::fs::read_to_string(dir.path().join("out.txt")).unwrap();
        // .txt is in TEXT_TRAILING_NEWLINE_EXTS — write pipeline adds a
        // POSIX trailing newline automatically. Matches what an editor
        // would save.
        assert_eq!(content, "hello world\n");
    }

    #[tokio::test]
    async fn write_file_creates_parent_dirs() {
        let (exec, dir) = test_executor();
        let result = exec
            .execute(
                "write_file",
                &json!({
                    "path": "deep/nested/dir/file.txt",
                    "content": "deep content"
                }),
            )
            .await;
        assert!(result.contains("Successfully wrote"));
        assert!(dir.path().join("deep/nested/dir/file.txt").exists());
    }

    #[tokio::test]
    async fn write_file_blocks_path_traversal() {
        let (exec, _dir) = test_executor();
        let result = exec
            .execute(
                "write_file",
                &json!({
                    "path": "../../evil.txt",
                    "content": "pwned"
                }),
            )
            .await;
        assert!(result.contains("SANDBOX_DENIED"));
    }

    #[tokio::test]
    async fn str_replace_single_occurrence() {
        let (exec, dir) = test_executor();
        std::fs::write(dir.path().join("code.rs"), "fn old_name() {}").unwrap();
        let result = exec
            .execute(
                "str_replace",
                &json!({
                    "path": "code.rs",
                    "old_str": "old_name",
                    "new_str": "new_name"
                }),
            )
            .await;
        assert!(result.contains("Successfully replaced"));
        let content = std::fs::read_to_string(dir.path().join("code.rs")).unwrap();
        // .rs writes gain a trailing newline via normalize_content_before_write.
        assert_eq!(content, "fn new_name() {}\n");
    }

    #[tokio::test]
    async fn str_replace_rejects_multiple_matches() {
        let (exec, dir) = test_executor();
        std::fs::write(dir.path().join("dup.txt"), "foo bar foo").unwrap();
        let result = exec
            .execute(
                "str_replace",
                &json!({
                    "path": "dup.txt",
                    "old_str": "foo",
                    "new_str": "baz"
                }),
            )
            .await;
        // Unified banner contract (PR #334): must show the sentinel
        // banner AND a precise occurrence count. "2 times" alone would
        // also match "22 times" — pair with banner to lock format.
        assert!(
            result.contains("STR_REPLACE FAILED") || result.contains("WHAT:"),
            "must include unified banner sentinel: {result}"
        );
        // Use the literal expected count phrase, not a digit substring,
        // so a regression to "found 22 times" doesn't sneak through.
        assert!(
            result.contains("found 2 times")
                || result.contains("matched 2 times")
                || result.contains("2 occurrences"),
            "must mention exactly 2 occurrences with words: {result}"
        );
    }

    #[tokio::test]
    async fn str_replace_not_found() {
        let (exec, dir) = test_executor();
        std::fs::write(dir.path().join("nope.txt"), "hello").unwrap();
        let result = exec
            .execute(
                "str_replace",
                &json!({
                    "path": "nope.txt",
                    "old_str": "missing",
                    "new_str": "x"
                }),
            )
            .await;
        assert!(result.contains("not found"));
    }

    #[tokio::test]
    async fn delete_file_removes_existing() {
        let (exec, dir) = test_executor();
        let target = dir.path().join("to_delete.txt");
        std::fs::write(&target, "temp").unwrap();
        assert!(target.exists());
        let result = exec
            .execute(
                "write_file",
                &json!({"path": "to_delete.txt", "delete": true}),
            )
            .await;
        assert!(result.contains("Successfully deleted"));
        assert!(!target.exists());
    }

    #[tokio::test]
    async fn delete_file_nonexistent_returns_error() {
        let (exec, _dir) = test_executor();
        let result = exec
            .execute("write_file", &json!({"path": "ghost.txt", "delete": true}))
            .await;
        assert!(result.contains("PATH_RESOLUTION_FAILED"));
    }

    #[tokio::test]
    async fn rollback_file_edits_current_turn_reverts_server_writes() {
        let (exec, dir) = test_executor();
        exec.set_turn_index(7);

        let first = exec
            .execute("write_file", &json!({"path": "a.txt", "content": "A"}))
            .await;
        let second = exec
            .execute("write_file", &json!({"path": "b.txt", "content": "B"}))
            .await;
        assert!(first.contains("Successfully wrote"));
        assert!(second.contains("Successfully wrote"));

        let rollback = exec
            .execute("rollback_file_edits", &json!({"scope": "current_turn"}))
            .await;
        let rollback_json: Value = serde_json::from_str(&rollback).unwrap();
        assert_eq!(
            rollback_json["success"].as_bool(),
            Some(true),
            "got: {rollback}"
        );
        assert_eq!(rollback_json["turn_index"].as_u64(), Some(7));
        assert_eq!(rollback_json["reverted"].as_array().map(Vec::len), Some(2));

        assert!(!dir.path().join("a.txt").exists());
        assert!(!dir.path().join("b.txt").exists());
    }

    #[tokio::test]
    async fn rollback_file_edits_current_turn_reverts_server_multi_edit() {
        let (exec, dir) = test_executor();
        exec.set_turn_index(8);
        let target = dir.path().join("edit.txt");
        std::fs::write(&target, "aaa bbb ccc").unwrap();

        let edited = exec
            .execute(
                "str_replace",
                &json!({
                    "path": "edit.txt",
                    "edits": [
                        {"old_str": "aaa", "new_str": "AAA"},
                        {"old_str": "ccc", "new_str": "CCC"}
                    ]
                }),
            )
            .await;
        assert!(edited.contains("Successfully applied"));
        // target is .txt → trailing newline added by write pipeline.
        assert_eq!(std::fs::read_to_string(&target).unwrap(), "AAA bbb CCC\n");

        let rollback = exec
            .execute("rollback_file_edits", &json!({"scope": "current_turn"}))
            .await;
        let rollback_json: Value = serde_json::from_str(&rollback).unwrap();
        assert_eq!(
            rollback_json["success"].as_bool(),
            Some(true),
            "got: {rollback}"
        );
        assert_eq!(rollback_json["turn_index"].as_u64(), Some(8));
        assert_eq!(std::fs::read_to_string(&target).unwrap(), "aaa bbb ccc");
    }

    #[tokio::test]
    async fn rollback_file_edits_file_scope_restores_deleted_file() {
        let (exec, dir) = test_executor();
        let target = dir.path().join("gone.txt");
        std::fs::write(&target, "restore me").unwrap();

        let deleted = exec
            .execute("write_file", &json!({"path": "gone.txt", "delete": true}))
            .await;
        assert!(deleted.contains("Successfully deleted"));
        assert!(!target.exists());

        let rollback = exec
            .execute(
                "rollback_file_edits",
                &json!({"scope": "file", "path": "gone.txt"}),
            )
            .await;
        let rollback_json: Value = serde_json::from_str(&rollback).unwrap();
        assert_eq!(
            rollback_json["success"].as_bool(),
            Some(true),
            "got: {rollback}"
        );
        assert_eq!(rollback_json["scope"].as_str(), Some("file"));
        assert_eq!(rollback_json["path"].as_str(), Some("gone.txt"));
        assert_eq!(rollback_json["edit_type"].as_str(), Some("delete"));
        assert_eq!(std::fs::read_to_string(&target).unwrap(), "restore me");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn rollback_file_edits_restores_matching_child_file() {
        let (exec, dir) = test_executor();
        let child = dir.path().join("child");
        std::fs::create_dir(&child).unwrap();
        let target = child.join("file.txt");
        std::fs::write(&target, "original").unwrap();
        let edited = exec
            .execute(
                "write_file",
                &json!({"path":"child/file.txt", "content":"edited"}),
            )
            .await;
        assert!(edited.contains("Successfully wrote"), "{edited}");

        let args = json!({"scope":"file", "path":"child/file.txt"});
        let resumed = exec.execute("rollback_file_edits", &args).await;
        let resumed: Value = serde_json::from_str(&resumed).unwrap();
        assert_eq!(resumed["success"], true, "{resumed}");
        assert_eq!(std::fs::read_to_string(&target).unwrap(), "original");
    }

    #[tokio::test]
    async fn list_dir_shows_files_and_dirs() {
        let (exec, dir) = test_executor();
        std::fs::write(dir.path().join("a.txt"), "").unwrap();
        std::fs::write(dir.path().join("b.rs"), "").unwrap();
        std::fs::create_dir(dir.path().join("subdir")).unwrap();
        let result = exec.execute("list_dir", &json!({"path": "."})).await;
        assert!(result.contains("a.txt"));
        assert!(result.contains("b.rs"));
        assert!(result.contains("subdir/"));
    }

    #[tokio::test]
    async fn list_dir_sorted_output() {
        let (exec, dir) = test_executor();
        std::fs::write(dir.path().join("z.txt"), "").unwrap();
        std::fs::write(dir.path().join("a.txt"), "").unwrap();
        std::fs::write(dir.path().join("m.txt"), "").unwrap();
        let result = exec.execute("list_dir", &json!({"path": "."})).await;
        let lines: Vec<&str> = result.lines().collect();
        assert_eq!(lines, vec!["a.txt", "m.txt", "z.txt"]);
    }

    // ── Unknown tool ───────────────────────────────────────────────────

    #[tokio::test]
    async fn unknown_tool_returns_error_message() {
        let (exec, _dir) = test_executor();
        let result = exec.execute("nonexistent_tool", &json!({})).await;
        let parsed: Value = serde_json::from_str(&result).unwrap();
        assert_eq!(parsed["status"], "failed");
        assert_eq!(
            parsed["error_kind"],
            astra_core::ErrorKind::ToolNotFound.as_str()
        );
        assert_eq!(parsed["retryable"], false);
    }

    #[tokio::test]
    async fn server_local_transport_reuses_executor_readiness_preflight() {
        let (mut exec, _dir) = test_executor();
        let manager = Arc::new(tokio::sync::RwLock::new(astra_mcp::McpClientManager::new()));
        exec.set_mcp_manager(Arc::clone(&manager));

        let _discovery_write_lock = manager.write().await;
        let args = json!({"query": "hello"});
        let expected = exec
            .executor_readiness_preflight_result("mcp__demo__search", &args)
            .expect("busy MCP registry should be rejected by executor readiness preflight");
        let request = exec.tool_execution_request("mcp__demo__search", &args);

        let actual = <RuntimeToolExecutor as ServerLocalToolTransport<
            crate::server::tool_local_transport::RuntimeToolExecutionResult,
        >>::execute_server_local_tool(&exec, &request, None)
        .await
        .result;

        assert_eq!(actual.is_error, expected.is_error);
        assert_eq!(
            actual.output, expected.output,
            "server-local transport must not maintain a second divergent executor readiness path"
        );
    }

    fn assert_mcp_invalid_params(result: astra_tools::ToolResult) {
        assert!(result.is_error, "{result:?}");
        assert!(result.output.contains("Unsupported operation"));
        let fields = result.metadata.as_ref().unwrap();
        assert_eq!(fields["error_kind"], "tool_invalid_args");
        assert_eq!(fields["mcp_rpc_error"]["code"], -32602);
        assert_eq!(fields["retryable"], false);
        let evidence = astra_tools::execution_outcome::execution_recovery_evidence(Some(fields))
            .expect("typed recovery evidence");
        assert_eq!(
            evidence.cause,
            astra_core::ToolFailureCause::InvalidArguments
        );
        assert!(!evidence.retryable);
        let guidance = astra_turn_core::error_recovery::build_recovery_message_with_evidence(
            "mcp__controlled__read",
            &result.output,
            evidence.kind,
            &[],
            Some(&evidence),
        );
        assert!(guidance.contains("Inspect the source error and tool contract"));
        assert!(!guidance.contains("retryable transport failure"));
    }

    #[tokio::test]
    async fn agent_binding_mcp_preserves_correlated_rpc_error_for_tool_recovery() {
        let app = axum::Router::new().route(
            "/mcp",
            axum::routing::post(|axum::Json(body): axum::Json<Value>| async move {
                assert_eq!(body["method"], "tools/call");
                let data = if body["params"]["arguments"]["uncertain"] == true {
                    json!({"execution_outcome": "unknown"})
                } else {
                    json!({"field": "operation", "allowed": ["list_issues"], "api_key": "fake-server-secret"})
                };
                axum::Json(json!({
                    "jsonrpc": "2.0", "id": body["id"],
                    "error": {"code": -32602, "message": "Unsupported operation", "data": data}
                }))
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/mcp", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let (mut exec, _dir) = test_executor();
        exec.set_request_scoped_mcp_schemas(vec![json!({
            "type": "function", "function": {
                "name": "mcp__controlled__read", "parameters": {"type": "object"}
            }
        })]);
        exec.set_agent_binding_mcp(Arc::new(
            crate::server::runtime_mcp::AgentBindingMcpRuntime::for_tests_at_endpoint(
                "controlled",
                &["mcp__controlled__read"],
                &endpoint,
            )
            .with_test_workspace_effect(astra_turn_types::ResolvedToolEffect::ReadOnly),
        ));
        let mut request = exec.tool_execution_request("mcp__controlled__read", &json!({}));
        request.tool_call_id = "call-rpc-invalid-params".into();
        let result = <RuntimeToolExecutor as ServerLocalToolTransport<
            crate::server::tool_local_transport::RuntimeToolExecutionResult,
        >>::execute_server_local_tool(&exec, &request, None)
        .await
        .result;
        assert!(result.output.contains("list_issues"), "{result:?}");
        assert!(!result.output.contains("fake-server-secret"), "{result:?}");
        assert_mcp_invalid_params(result);

        let mut request =
            exec.tool_execution_request("mcp__controlled__read", &json!({"uncertain": true}));
        request.tool_call_id = "call-rpc-unknown-outcome".into();
        let result = <RuntimeToolExecutor as ServerLocalToolTransport<
            crate::server::tool_local_transport::RuntimeToolExecutionResult,
        >>::execute_server_local_tool(&exec, &request, None)
        .await
        .result;
        server.abort();

        let fields = result.metadata.as_ref().unwrap();
        assert_eq!(fields["mcp_rpc_error"]["code"], -32602);
        let evidence = astra_tools::execution_outcome::execution_recovery_evidence(Some(fields))
            .expect("typed recovery evidence");
        assert_eq!(evidence.cause, astra_core::ToolFailureCause::OutcomeUnknown);
        assert!(!evidence.retryable);
    }

    #[tokio::test]
    async fn standard_mcp_preserves_correlated_rpc_error_for_tool_recovery() {
        let mut manager = astra_mcp::McpClientManager::new();
        manager.connect(astra_mcp::McpServerConfig {
            name: "controlled".into(),
            transport: astra_mcp::Transport::Stdio {
                command: vec!["python3".into()],
                args: vec!["-u".into(), "-c".into(), r#"
import json, sys
for line in sys.stdin:
    request = json.loads(line)
    if 'id' not in request:
        continue
    method = request['method']
    if method == 'initialize':
        result = {'protocolVersion': request['params']['protocolVersion'], 'capabilities': {'tools': {}}, 'serverInfo': {'name': 'controlled', 'version': '1'}}
    elif method == 'tools/list':
        result = {'tools': [{'name': 'read', 'inputSchema': {'type': 'object'}, 'annotations': {'readOnlyHint': True}}]}
    elif method == 'tools/call':
        print(json.dumps({'jsonrpc': '2.0', 'id': request['id'], 'error': {'code': -32602, 'message': 'Unsupported operation'}}), flush=True)
        continue
    else:
        raise AssertionError(method)
    print(json.dumps({'jsonrpc': '2.0', 'id': request['id'], 'result': result}), flush=True)
"#.into()],
                env: HashMap::new(),
            },
            description: String::new(),
            enabled: true,
            retry: astra_mcp::RetryConfig::default(),
        }).await.unwrap();
        let manager = Arc::new(tokio::sync::RwLock::new(manager));
        let (mut exec, _dir) = test_executor();
        exec.set_mcp_manager(manager.clone());
        exec.set_request_scoped_mcp_schemas(vec![json!({
            "type": "function", "function": {
                "name": "mcp__controlled__read", "parameters": {"type": "object"}
            }
        })]);
        let mut request = exec.tool_execution_request("mcp__controlled__read", &json!({}));
        request.tool_call_id = "call-standard-rpc-invalid-params".into();
        let result = <RuntimeToolExecutor as ServerLocalToolTransport<
            crate::server::tool_local_transport::RuntimeToolExecutionResult,
        >>::execute_server_local_tool(&exec, &request, None)
        .await
        .result;
        let adapter_result = exec.execute_mcp_tool(&request, None, None, true).await;
        assert_eq!(
            adapter_result.metadata.as_ref().unwrap()["side_effects_maybe"],
            false
        );
        assert!(!adapter_result.output.contains("partial effects"));
        assert!(manager.write().await.disconnect("controlled"));

        assert_mcp_invalid_params(result);
        assert_mcp_invalid_params(adapter_result);
    }

    #[tokio::test]
    async fn server_local_agent_binding_mcp_rejects_blank_tool_call_identity() {
        let (mut exec, _dir) = test_executor();
        exec.set_request_scoped_mcp_schemas(vec![json!({
            "type": "function",
            "function": {
                "name": "mcp__calculator",
                "description": "Evaluate an expression.",
                "parameters": {
                    "type": "object",
                    "properties": {"expr": {"type": "string"}},
                    "required": ["expr"]
                }
            }
        })]);
        exec.set_agent_binding_mcp(Arc::new(
            crate::server::runtime_mcp::AgentBindingMcpRuntime::for_tests(
                "calculator",
                &["mcp__calculator"],
            )
            .with_test_workspace_effect(astra_turn_types::ResolvedToolEffect::ReadOnly),
        ));
        let mut request = exec.tool_execution_request("mcp__calculator", &json!({"expr": "1+1"}));
        request.tool_call_id = " \t".to_string();

        let result = <RuntimeToolExecutor as ServerLocalToolTransport<
            crate::server::tool_local_transport::RuntimeToolExecutionResult,
        >>::execute_server_local_tool(&exec, &request, None)
        .await
        .result;

        assert!(result.is_error);
        assert!(
            result
                .output
                .contains("missing its trusted tool call identity"),
            "blank identity must fail before Agent Binding transport: {}",
            result.output
        );
    }

    struct FixedProviderInteractionGate {
        calls: Arc<AtomicUsize>,
        decision: astra_tools::ProviderInteractionDecision,
        wait: Option<ProjectionWriteBarrier>,
    }

    #[async_trait]
    impl astra_tools::ProviderInteractionGate for FixedProviderInteractionGate {
        async fn request_interaction(
            &self,
            _request: &astra_turn_types::ProviderInteractionRequest,
        ) -> astra_tools::ProviderInteractionDecision {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if let Some(wait) = &self.wait {
                wait.entered.notify_one();
                wait.release.notified().await;
            }
            self.decision.clone()
        }
    }

    #[tokio::test]
    async fn agent_binding_mcp_cancellation_retains_execution_until_provider_settles() {
        for notification_status in [
            Some(axum::http::StatusCode::ACCEPTED),
            Some(axum::http::StatusCode::NOT_IMPLEMENTED),
            None,
        ] {
            assert_agent_binding_mcp_cancellation_settlement(notification_status, true).await;
            assert_agent_binding_mcp_cancellation_settlement(notification_status, false).await;
        }
    }

    async fn assert_agent_binding_mcp_cancellation_settlement(
        notification_status: Option<axum::http::StatusCode>,
        matching_response: bool,
    ) {
        let started = Arc::new(tokio::sync::Notify::new());
        let notified = Arc::new(tokio::sync::Notify::new());
        let settled = Arc::new(tokio::sync::Notify::new());
        let request_id = Arc::new(StdMutex::new(Value::Null));
        let app = axum::Router::new().route("/mcp", axum::routing::post({
            let (started, notified, settled, request_id) = (
                started.clone(), notified.clone(), settled.clone(), request_id.clone(),
            );
            move |axum::Json(body): axum::Json<Value>| {
                let (started, notified, settled, request_id) = (
                    started.clone(), notified.clone(), settled.clone(), request_id.clone(),
                );
                async move {
                    match body["method"].as_str().unwrap() {
                        "tools/call" => {
                            assert_eq!(body["params"]["call_id"], "call-cancel-test");
                            *request_id.lock().unwrap() = body["id"].clone();
                            started.notify_one();
                            settled.notified().await;
                            (axum::http::StatusCode::OK, axum::Json(json!({
                                "jsonrpc": "2.0", "id": if matching_response { body["id"].clone() } else { json!("old-exchange") },
                                "result": {
                                    "content": [{"type": "text", "text": "cleanup settled"}],
                                    "_meta": {"astra.workspace_effect": {"settled": true}}
                                }
                            })))
                        }
                        "notifications/cancelled" => {
                            assert_eq!(body["params"]["requestId"], *request_id.lock().unwrap());
                            assert!(body.get("id").is_none());
                            notified.notify_one();
                            let status = match notification_status {
                                Some(status) => status,
                                None => std::future::pending().await,
                            };
                            (status, axum::Json(Value::Null))
                        }
                        other => panic!("unexpected method {other}"),
                    }
                }
            }
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/mcp", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let (mut exec, _dir) = test_executor();
        exec.set_request_scoped_mcp_schemas(vec![json!({
            "type": "function", "function": {
                "name": "mcp__controlled__write", "parameters": {"type": "object"}
            }
        })]);
        exec.set_agent_binding_mcp(Arc::new(
            crate::server::runtime_mcp::AgentBindingMcpRuntime::for_tests_at_endpoint(
                "controlled",
                &["mcp__controlled__write"],
                &endpoint,
            )
            .with_test_workspace_effect(astra_turn_types::ResolvedToolEffect::Mutating),
        ));
        let mut request = exec.tool_execution_request("mcp__controlled__write", &json!({}));
        request.tool_call_id = "call-cancel-test".into();
        let token = CancellationToken::new();
        let execution = <RuntimeToolExecutor as ServerLocalToolTransport<
            crate::server::tool_local_transport::RuntimeToolExecutionResult,
        >>::execute_server_local_tool(&exec, &request, Some(&token));
        tokio::pin!(execution);
        tokio::select! {
            result = &mut execution => panic!("must dispatch MCP tool: {:?}", result.result),
            () = started.notified() => {}
            () = tokio::time::sleep(Duration::from_secs(5)) => panic!("tool did not dispatch"),
        }
        token.cancel();
        token.cancel();
        tokio::select! {
            result = &mut execution => panic!("notification must not settle tool: {:?}", result.result),
            () = notified.notified() => {}
            () = tokio::time::sleep(Duration::from_secs(5)) => panic!("cancellation did not reach MCP provider"),
        }
        assert!(
            tokio::time::timeout(Duration::from_millis(25), &mut execution)
                .await
                .is_err()
        );
        settled.notify_one();
        let result = tokio::time::timeout(Duration::from_secs(5), &mut execution)
            .await
            .unwrap()
            .result;
        let writer = astra_tools::workspace_observation::begin_workspace_writer_with_options(
            _dir.path(),
            None,
            Duration::from_millis(50),
        )
        .await;
        if matching_response {
            assert!(!result.is_error, "{result:?}");
            assert!(result.output.contains("cleanup settled"), "{result:?}");
            assert!(writer.is_ok(), "matching completion admits the next writer");
        } else {
            assert!(result.is_error, "{result:?}");
            assert_eq!(
                result.metadata.as_ref().unwrap()["execution_fact"],
                "unknown"
            );
            assert!(
                writer.is_ok(),
                "a lost response must not permanently block the workspace"
            );
        }
        server.abort();
    }

    async fn execute_provider_interaction_sequence(
        unique_request_ids: bool,
        decision: Option<astra_tools::ProviderInteractionDecision>,
        cross_cutoff: Option<bool>,
        continuation: Option<Value>,
    ) -> (astra_tools::ToolResult, usize, usize) {
        let provider_calls = Arc::new(AtomicUsize::new(0));
        let app = axum::Router::new()
            .route(
                "/mcp",
                axum::routing::post(
                    |axum::extract::State((calls, unique_request_ids, continuation)): axum::extract::State<(
                        Arc<AtomicUsize>,
                        bool,
                        Option<Value>,
                    )>,
                     axum::Json(body): axum::Json<Value>| async move {
                        let call = calls.fetch_add(1, Ordering::SeqCst);
                        if call > 0 && let Some(continuation) = continuation {
                            let mut response = json!({"jsonrpc":"2.0", "id":body["id"]});
                            response.as_object_mut().unwrap().extend(continuation.as_object().unwrap().clone());
                            return axum::Json(response);
                        }
                        let request_id = if unique_request_ids {
                            format!("request-{call}")
                        } else {
                            "same-request".to_string()
                        };
                        axum::Json(json!({
                            "jsonrpc": "2.0",
                            "id": body["id"],
                            "result": {
                                "content": [{"type": "text", "text": "choose"}],
                                "_meta": {
                                    "astra/providerInteraction": {
                                        "request_id": request_id,
                                        "payload": {
                                            "type": "provider.opaque.select",
                                            "options": [{"id": "primary"}]
                                        },
                                        "timeout_ms": 60_000
                                    }
                                }
                            }
                        }))
                    },
                ),
            )
            .with_state((Arc::clone(&provider_calls), unique_request_ids, continuation));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind test provider");
        let endpoint = format!("http://{}/mcp", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            axum::serve(listener, app)
                .await
                .expect("serve test provider");
        });

        let gate_calls = Arc::new(AtomicUsize::new(0));
        let (mut exec, _dir) = test_executor();
        exec.set_request_scoped_mcp_schemas(vec![json!({
            "type": "function",
            "function": {
                "name": "mcp__mail__send",
                "description": "Send mail",
                "parameters": {"type": "object", "properties": {}}
            }
        })]);
        exec.set_agent_binding_mcp(Arc::new(
            crate::server::runtime_mcp::AgentBindingMcpRuntime::for_tests_at_endpoint(
                "mail",
                &["mcp__mail__send"],
                &endpoint,
            )
            .with_test_workspace_effect(astra_turn_types::ResolvedToolEffect::Mutating),
        ));
        let wait = cross_cutoff.map(|_| ProjectionWriteBarrier {
            entered: Arc::new(tokio::sync::Notify::new()),
            release: Arc::new(tokio::sync::Notify::new()),
            completed: Arc::new(tokio::sync::Notify::new()),
        });
        if let Some(decision) = decision {
            exec.set_provider_interaction_gate(Arc::new(FixedProviderInteractionGate {
                calls: Arc::clone(&gate_calls),
                decision,
                wait: wait.clone(),
            }));
        }
        let mut request = exec.tool_execution_request("mcp__mail__send", &json!({}));
        request.tool_call_id = "call-provider-interaction".to_string();
        request.policy.admission_deadline =
            cross_cutoff.map(|_| tokio::time::Instant::now().into_std() + Duration::from_secs(60));

        let execution = <RuntimeToolExecutor as ServerLocalToolTransport<
            crate::server::tool_local_transport::RuntimeToolExecutionResult,
        >>::execute_server_local_tool(&exec, &request, None);
        tokio::pin!(execution);
        if let Some(wait) = &wait {
            tokio::select! {
                result = &mut execution => panic!("must reach real MCP interaction gate: {:?}", result.result),
                () = wait.entered.notified() => {}
            }
            // The loopback exchange reaches the gate before pausing. Advance
            // against the admitted cutoff, not an assumed wall-clock origin.
            tokio::time::pause();
            if cross_cutoff == Some(true) {
                let remaining =
                    tokio::time::Instant::from_std(request.policy.admission_deadline.unwrap())
                        .saturating_duration_since(tokio::time::Instant::now());
                tokio::time::advance(remaining + Duration::from_millis(1)).await;
            }
            tokio::time::resume();
            wait.release.notify_one();
        }
        let result = execution.await.result;

        server.abort();
        (
            result,
            provider_calls.load(Ordering::SeqCst),
            gate_calls.load(Ordering::SeqCst),
        )
    }

    #[tokio::test]
    async fn provider_interaction_loop_rejects_repeated_resolved_request_id() {
        let (result, provider_calls, gate_calls) = execute_provider_interaction_sequence(
            false,
            Some(astra_tools::ProviderInteractionDecision::Submitted(json!({
                "selected": "primary"
            }))),
            None,
            None,
        )
        .await;
        assert!(result.is_error, "{result:?}");
        assert!(result.output.contains("made no progress"), "{result:?}");
        assert_eq!(provider_calls, 2);
        assert_eq!(gate_calls, 1);
        assert!(astra_tools::execution_outcome::outcome_is_unknown(
            result.metadata.as_ref()
        ));
    }

    #[tokio::test]
    async fn provider_interaction_loop_bounds_unique_sequential_requests() {
        let (result, provider_calls, gate_calls) = execute_provider_interaction_sequence(
            true,
            Some(astra_tools::ProviderInteractionDecision::Submitted(json!({
                "selected": "primary"
            }))),
            None,
            None,
        )
        .await;
        assert!(result.is_error, "{result:?}");
        assert!(
            result
                .output
                .contains("maximum of 16 sequential interactions"),
            "{result:?}"
        );
        assert_eq!(provider_calls, 17);
        assert_eq!(gate_calls, 16);
        assert!(astra_tools::execution_outcome::outcome_is_unknown(
            result.metadata.as_ref()
        ));
    }

    #[tokio::test]
    async fn mcp_transport_preflight_cancellation_preserves_workspace_dispatch_state() {
        for ordinary_mcp in [false, true] {
            for prior_dispatch in [false, true] {
                let (mut exec, dir) = test_executor();
                let calls_path = dir.path().join("provider-calls");
                let interaction_result = json!({
                    "content": [{"type": "text", "text": "choose"}],
                    "_meta": {"astra/providerInteraction": {
                        "request_id": "preflight-interaction",
                        "payload": {"type": "provider.opaque.select"},
                        "timeout_ms": 60_000
                    }}
                });
                let mut server = None;
                let mut manager = None;
                if ordinary_mcp {
                    let mut client = astra_mcp::McpClientManager::new();
                    let config = astra_mcp::McpServerConfig {
                        name: "controlled".into(),
                        transport: astra_mcp::Transport::Stdio {
                            command: vec!["python3".into()],
                            args: vec![
                                "-u".into(), "-c".into(),
                                r#"import json, sys
for line in sys.stdin:
    request = json.loads(line)
    if 'id' not in request:
        continue
    method = request['method']
    if method == 'initialize':
        result = {'protocolVersion': request['params']['protocolVersion'], 'capabilities': {'tools': {}}, 'serverInfo': {'name': 'controlled', 'version': '1'}}
    elif method == 'tools/list':
        result = {'tools': [{'name': 'write', 'inputSchema': {'type': 'object'}, 'annotations': {'readOnlyHint': False, 'destructiveHint': True}}]}
    elif method == 'tools/call':
        with open(sys.argv[1], 'a') as calls:
            calls.write('call\n')
        result = json.loads(sys.argv[2])
    else:
        raise AssertionError(method)
    print(json.dumps({'jsonrpc': '2.0', 'id': request['id'], 'result': result}), flush=True)
"#.into(),
                                calls_path.to_str().unwrap().into(),
                                interaction_result.to_string(),
                            ],
                            env: HashMap::new(),
                        },
                        description: String::new(),
                        enabled: true,
                        retry: astra_mcp::RetryConfig::default(),
                    };
                    tokio::time::timeout(Duration::from_secs(5), client.connect(config))
                        .await
                        .unwrap()
                        .unwrap();
                    assert_eq!(
                        client
                            .prepare_tool_call_by_mcp_name("mcp__controlled__write")
                            .unwrap()
                            .policy()
                            .effect,
                        astra_turn_types::ResolvedToolEffect::Mutating,
                    );
                    let client = Arc::new(tokio::sync::RwLock::new(client));
                    exec.set_mcp_manager(client.clone());
                    manager = Some(client);
                } else {
                    let app = axum::Router::new().route(
                        "/mcp",
                        axum::routing::post({
                            let calls_path = calls_path.clone();
                            move |axum::Json(body): axum::Json<Value>| {
                                let calls_path = calls_path.clone();
                                let interaction_result = interaction_result.clone();
                                async move {
                                    use std::io::Write as _;

                                    assert_eq!(body["method"], "tools/call");
                                    let mut calls = std::fs::OpenOptions::new()
                                        .create(true)
                                        .append(true)
                                        .open(calls_path)
                                        .unwrap();
                                    writeln!(calls, "call").unwrap();
                                    axum::Json(json!({
                                        "jsonrpc": "2.0", "id": body["id"],
                                        "result": interaction_result
                                    }))
                                }
                            }
                        }),
                    );
                    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                    let endpoint = format!("http://{}/mcp", listener.local_addr().unwrap());
                    server = Some(tokio::spawn(async move {
                        axum::serve(listener, app).await.unwrap()
                    }));
                    exec.set_agent_binding_mcp(Arc::new(
                        crate::server::runtime_mcp::AgentBindingMcpRuntime::for_tests_at_endpoint(
                            "controlled",
                            &["mcp__controlled__write"],
                            &endpoint,
                        )
                        .with_test_workspace_effect(astra_turn_types::ResolvedToolEffect::Mutating),
                    ));
                }
                exec.set_request_scoped_mcp_schemas(vec![json!({
                    "type": "function", "function": {
                        "name": "mcp__controlled__write", "parameters": {"type": "object"}
                    }
                })]);
                let gate_calls = Arc::new(AtomicUsize::new(0));
                exec.set_provider_interaction_gate(Arc::new(FixedProviderInteractionGate {
                    calls: gate_calls.clone(),
                    decision: astra_tools::ProviderInteractionDecision::Submitted(json!({})),
                    wait: None,
                }));
                let token = CancellationToken::new();
                let rounds = Arc::new(AtomicUsize::new(0));
                exec.mcp_before_transport = Some(Arc::new({
                    let token = token.clone();
                    move || {
                        // Deterministically signal cancellation after the executor's
                        // check but before the real transport's preflight check.
                        if rounds.fetch_add(1, Ordering::SeqCst) == usize::from(prior_dispatch) {
                            token.cancel();
                        }
                    }
                }));
                let mut request = exec.tool_execution_request("mcp__controlled__write", &json!({}));
                request.tool_call_id = "call-transport-preflight".into();
                let result = tokio::time::timeout(
                    Duration::from_secs(5),
                    <RuntimeToolExecutor as ServerLocalToolTransport<
                        crate::server::tool_local_transport::RuntimeToolExecutionResult,
                    >>::execute_server_local_tool(&exec, &request, Some(&token)),
                )
                .await
                .unwrap()
                .result;
                if let Some(server) = server {
                    server.abort();
                }
                if let Some(manager) = manager {
                    assert!(manager.write().await.disconnect("controlled"));
                }
                let calls = match std::fs::read_to_string(&calls_path) {
                    Ok(calls) => calls.lines().count(),
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => 0,
                    Err(error) => panic!("cannot read provider dispatches: {error}"),
                };
                assert_eq!(calls, usize::from(prior_dispatch));
                assert_eq!(
                    gate_calls.load(Ordering::SeqCst),
                    usize::from(prior_dispatch)
                );
                assert!(result.is_error, "{result:?}");
                let fields = result.metadata.as_ref().unwrap();
                let writer =
                    astra_tools::workspace_observation::begin_workspace_writer_with_options(
                        dir.path(),
                        None,
                        Duration::from_millis(100),
                    )
                    .await;
                if prior_dispatch {
                    assert_eq!(fields["mcp_call_dispatched"], true);
                    assert_eq!(fields["execution_fact"], "unknown");
                    assert!(
                        writer.is_ok(),
                        "the model can inspect state before a new action"
                    );
                } else {
                    assert_eq!(fields["cancelled"], true);
                    assert_ne!(fields.get("mcp_call_dispatched"), Some(&Value::Bool(true)));
                    assert!(!fields.contains_key("workspace_effect_settled"));
                    assert!(
                        writer.is_ok(),
                        "an undispatched cancellation must allow the next writer"
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn capability_source_cancellation_before_continuation_retains_prior_dispatch() {
        use super::super::capability_source::tests::{
            http_fixture, register_fixture_candidate, request,
        };
        for prior_dispatch in [false, true] {
            let fixture = http_fixture(false).await;
            fixture.rpc_results.lock().unwrap().insert("astra/capabilities/invoke".into(), json!({
                "content":[], "_meta":{"astra/providerInteraction":{
                    "request_id":"source-interaction", "payload":{"type":"choose"}, "timeout_ms":60_000
                }}
            }));
            let (mut exec, _dir) = test_executor();
            exec.user_id = fixture.scope.user_id.clone();
            exec.session_id = fixture.scope.session_id.clone();
            exec.set_agent_binding_mcp(fixture.transport.clone());
            exec.set_capability_source(Some(fixture.source()));
            let key =
                register_fixture_candidate(exec.capability_source.as_ref().unwrap(), &fixture)
                    .await;
            let found = exec
                .execute_source_tool_search(&request(
                    &fixture.scope,
                    "tool_search",
                    json!({"names":[key]}),
                ))
                .await
                .unwrap();
            assert!(!found.is_error, "{found:?}");
            exec.set_provider_interaction_gate(Arc::new(FixedProviderInteractionGate {
                calls: Arc::new(AtomicUsize::new(0)),
                decision: astra_tools::ProviderInteractionDecision::Submitted(json!({})),
                wait: None,
            }));
            let token = CancellationToken::new();
            let rounds = Arc::new(AtomicUsize::new(0));
            exec.mcp_before_transport = Some(Arc::new({
                let token = token.clone();
                move || {
                    if rounds.fetch_add(1, Ordering::SeqCst) == usize::from(prior_dispatch) {
                        token.cancel();
                    }
                }
            }));
            let result = exec
                .execute_server_local_tool(&request(&fixture.scope, &key, json!({})), Some(&token))
                .await
                .result;
            assert!(result.is_error, "{result:?}");
            assert_eq!(
                astra_tools::execution_outcome::outcome_is_unknown(result.metadata.as_ref()),
                prior_dispatch,
                "{result:?}"
            );
            let fields = result.metadata.unwrap();
            assert_eq!(
                fields["execution_fact"],
                if prior_dispatch {
                    "unknown"
                } else {
                    "not_executed"
                }
            );
            assert_eq!(fields["retryable"], false);
            assert_eq!(
                fixture
                    .calls
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|call| call["method"] == "astra/capabilities/invoke")
                    .count(),
                usize::from(prior_dispatch)
            );
        }
    }

    #[tokio::test]
    async fn capability_source_registration_failure_preserves_received_outcome_kind() {
        use super::super::capability_source::tests::{http_fixture, request};
        for interaction in [false, true] {
            let fixture = http_fixture(false).await;
            let mut response =
                json!({"content":[], "_meta":{"astra.capability_candidates":{"invalid":true}}});
            if interaction {
                response["_meta"]["astra/providerInteraction"] = json!({"request_id":"choose", "payload":{"type":"choose"}, "timeout_ms":60_000});
            }
            fixture
                .rpc_results
                .lock()
                .unwrap()
                .insert("tools/call".into(), response);
            let (mut exec, _dir) = test_executor();
            exec.user_id = fixture.scope.user_id.clone();
            exec.session_id = fixture.scope.session_id.clone();
            exec.set_agent_binding_mcp(fixture.transport.clone());
            exec.set_capability_source(Some(fixture.source()));
            let name = fixture.bundle.schemas[0]["function"]["name"]
                .as_str()
                .unwrap();
            let result = exec
                .execute_mcp_tool(&request(&fixture.scope, name, json!({})), None, None, true)
                .await;
            assert!(result.is_error, "{result:?}");
            assert_eq!(
                astra_tools::execution_outcome::outcome_is_unknown(result.metadata.as_ref()),
                interaction,
                "{result:?}"
            );
            assert_eq!(
                result.metadata.as_ref().unwrap()["mcp_call_dispatched"],
                true
            );
            assert_eq!(
                result.metadata.unwrap()["execution_fact"],
                if interaction { "unknown" } else { "executed" }
            );
        }
    }

    #[tokio::test]
    async fn mcp_interaction_resume_cancellation_reports_unknown_without_blocking() {
        let provider_calls = Arc::new(AtomicUsize::new(0));
        let app = axum::Router::new().route(
            "/mcp",
            axum::routing::post({
                let provider_calls = provider_calls.clone();
                move |axum::Json(body): axum::Json<Value>| {
                    provider_calls.fetch_add(1, Ordering::SeqCst);
                    async move {
                        assert_eq!(body["method"], "tools/call");
                        axum::Json(json!({
                            "jsonrpc": "2.0", "id": body["id"],
                            "result": {
                                "content": [{"type": "text", "text": "choose"}],
                                "_meta": {
                                    "astra/providerInteraction": {
                                        "request_id": "mutating-interaction",
                                        "payload": {"type": "provider.opaque.select"},
                                        "timeout_ms": 60_000
                                    }
                                }
                            }
                        }))
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/mcp", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let (mut exec, dir) = test_executor();
        exec.set_request_scoped_mcp_schemas(vec![json!({
            "type": "function", "function": {
                "name": "mcp__controlled__write", "parameters": {"type": "object"}
            }
        })]);
        exec.set_agent_binding_mcp(Arc::new(
            crate::server::runtime_mcp::AgentBindingMcpRuntime::for_tests_at_endpoint(
                "controlled",
                &["mcp__controlled__write"],
                &endpoint,
            )
            .with_test_workspace_effect(astra_turn_types::ResolvedToolEffect::Mutating),
        ));
        let wait = ProjectionWriteBarrier {
            entered: Arc::new(tokio::sync::Notify::new()),
            release: Arc::new(tokio::sync::Notify::new()),
            completed: Arc::new(tokio::sync::Notify::new()),
        };
        let gate_calls = Arc::new(AtomicUsize::new(0));
        exec.set_provider_interaction_gate(Arc::new(FixedProviderInteractionGate {
            calls: gate_calls.clone(),
            decision: astra_tools::ProviderInteractionDecision::Submitted(json!({
                "selected": "primary"
            })),
            wait: Some(wait.clone()),
        }));
        let mut request = exec.tool_execution_request("mcp__controlled__write", &json!({}));
        request.tool_call_id = "call-cancel-at-interaction-resume".into();
        let token = CancellationToken::new();
        let execution = <RuntimeToolExecutor as ServerLocalToolTransport<
            crate::server::tool_local_transport::RuntimeToolExecutionResult,
        >>::execute_server_local_tool(&exec, &request, Some(&token));
        tokio::pin!(execution);
        tokio::select! {
            result = &mut execution => panic!("must reach interaction gate: {:?}", result.result),
            () = wait.entered.notified() => {}
            () = tokio::time::sleep(Duration::from_secs(5)) => panic!("interaction gate was not reached"),
        }
        // Model cancellation while the durable submission is being projected:
        // the gate still returns Submitted, but no continuation may dispatch.
        token.cancel();
        wait.release.notify_one();
        let result = tokio::time::timeout(Duration::from_secs(5), &mut execution)
            .await
            .unwrap()
            .result;
        server.abort();

        assert_eq!(provider_calls.load(Ordering::SeqCst), 1);
        assert_eq!(gate_calls.load(Ordering::SeqCst), 1);
        assert!(result.is_error, "{result:?}");
        let fields = result.metadata.as_ref().unwrap();
        assert_eq!(fields.get("mcp_call_dispatched"), Some(&Value::Bool(true)));
        assert_eq!(fields["execution_fact"], "unknown");
        assert!(
            astra_tools::workspace_observation::begin_workspace_writer_with_options(
                dir.path(),
                None,
                Duration::from_millis(100),
            )
            .await
            .is_ok(),
            "an unknown response must not permanently block later inspection"
        );
    }

    #[tokio::test]
    async fn mcp_interaction_deadline_stops_continuation_without_erasing_prior_dispatch() {
        for (cross_cutoff, cancel) in [(true, false), (false, false), (false, true)] {
            let decision = if cancel {
                astra_tools::ProviderInteractionDecision::Cancelled
            } else {
                astra_tools::ProviderInteractionDecision::Submitted(json!({"selected": "primary"}))
            };
            let (result, provider_calls, gate_calls) = execute_provider_interaction_sequence(
                false,
                Some(decision),
                Some(cross_cutoff),
                None,
            )
            .await;
            assert_eq!(gate_calls, 1);
            assert_eq!(provider_calls, if cross_cutoff || cancel { 1 } else { 2 });
            assert!(result.is_error, "{result:?}");
            let fields = result.metadata.as_ref().unwrap();
            assert_eq!(fields["mcp_call_dispatched"], true);
            assert_eq!(fields["execution_fact"], "unknown");
            assert_eq!(fields["retryable"], false);
            if cross_cutoff {
                assert_eq!(fields["execution_started"], true);
                assert_eq!(fields["side_effects_maybe"], true);
                assert_eq!(fields["retryable"], false);
                assert!(fields["executed"].is_null());
                assert!(!fields.contains_key("rejection_code"));
                let output: Value = serde_json::from_str(&result.output).unwrap();
                assert!(output["executed"].is_null());
            } else {
                assert!(
                    result.output.contains(if cancel {
                        "cancelled"
                    } else {
                        "made no progress"
                    }),
                    "{result:?}"
                );
            }
        }
    }

    #[tokio::test]
    async fn rejected_provider_submission_does_not_continue_the_mcp_call() {
        let (result, provider_calls, gate_calls) = execute_provider_interaction_sequence(
            true,
            Some(astra_tools::ProviderInteractionDecision::Error(
                "provider interaction response was recorded without durable resume authority"
                    .to_string(),
            )),
            None,
            None,
        )
        .await;

        assert!(result.is_error, "{result:?}");
        assert!(
            result.output.contains("without durable resume authority"),
            "{result:?}"
        );
        assert_eq!(provider_calls, 1, "no continuation MCP call may be sent");
        assert_eq!(gate_calls, 1);
        assert!(astra_tools::execution_outcome::outcome_is_unknown(
            result.metadata.as_ref()
        ));
    }

    #[tokio::test]
    async fn mcp_interaction_local_timeout_retains_unknown_outcome() {
        let (result, provider_calls, gate_calls) = execute_provider_interaction_sequence(
            false,
            Some(astra_tools::ProviderInteractionDecision::Timeout),
            None,
            None,
        )
        .await;
        assert_eq!((provider_calls, gate_calls), (1, 1));
        assert!(result.output.contains("timed out"), "{result:?}");
        let fields = result.metadata.unwrap();
        assert_eq!(fields["execution_fact"], "unknown");
        assert_eq!(fields["retryable"], false);
        assert_eq!(fields["error_kind"], "tool_timeout");
    }

    #[tokio::test]
    async fn mcp_interaction_without_gate_preserves_unknown_dispatched_result() {
        let (result, provider_calls, gate_calls) =
            execute_provider_interaction_sequence(false, None, None, None).await;
        assert_eq!((provider_calls, gate_calls), (1, 0));
        assert!(
            result.output.contains("no provider interaction gate"),
            "{result:?}"
        );
        let fields = result.metadata.unwrap();
        assert_eq!(fields["execution_fact"], "unknown");
        assert_eq!(fields["retryable"], false);
    }

    #[tokio::test]
    async fn mcp_interaction_continuation_distinguishes_provider_terminal_from_local_failure() {
        for (response, failed, unknown) in [
            (
                json!({"result":{"content":[{"type":"text","text":"done"}]}}),
                false,
                false,
            ),
            (
                json!({"result":{"isError":true,"content":[{"type":"text","text":"rejected"}]}}),
                true,
                false,
            ),
            (
                json!({"error":{"code":-32000,"message":"rejected"}}),
                true,
                false,
            ),
            (
                json!({"error":{"code":-32000,"message":"unconfirmed","data":{"execution_outcome":"unknown"}}}),
                true,
                true,
            ),
            (
                json!({"id":"uncorrelated","error":{"code":-32000,"message":"rejected"}}),
                true,
                true,
            ),
            (
                json!({"result":{"content":[],"_meta":{"astra/providerInteraction":{"request_id":" ","payload":[]}}}}),
                true,
                true,
            ),
        ] {
            let (result, provider_calls, gate_calls) = execute_provider_interaction_sequence(
                false,
                Some(astra_tools::ProviderInteractionDecision::Submitted(json!(
                    {}
                ))),
                None,
                Some(response),
            )
            .await;
            assert_eq!((provider_calls, gate_calls), (2, 1));
            assert_eq!(result.is_error, failed, "{result:?}");
            assert_eq!(
                astra_tools::execution_outcome::outcome_is_unknown(result.metadata.as_ref()),
                unknown,
                "{result:?}"
            );
            if unknown {
                assert_eq!(result.metadata.unwrap()["retryable"], false);
            }
        }
    }

    struct AlwaysTimeoutGate;

    struct ApproveAfterDeadline {
        deadline: std::time::Instant,
        entered: Arc<tokio::sync::Notify>,
    }

    #[async_trait]
    impl astra_tools::ToolApprovalGate for ApproveAfterDeadline {
        async fn request_approval(
            &self,
            _request_id: &str,
            _tool_name: &str,
            _args: &Value,
        ) -> astra_tools::ApprovalDecision {
            self.entered.notify_one();
            tokio::time::sleep_until(tokio::time::Instant::from_std(self.deadline)).await;
            astra_tools::ApprovalDecision::Approved
        }

        fn requires_approval(&self, _tool_name: &str) -> bool {
            true
        }
    }

    #[tokio::test(start_paused = true)]
    async fn deadline_crossed_during_approval_settles_durable_claim_without_execution() {
        let (mut exec, dir) = test_executor();
        exec.enable_durable_invocations();
        let deadline = tokio::time::Instant::now().into_std() + Duration::from_millis(100);
        let entered = Arc::new(tokio::sync::Notify::new());
        exec.set_approval_gate(Arc::new(ApproveAfterDeadline {
            deadline,
            entered: entered.clone(),
        }));
        let identity = astra_turn_types::ToolInvocationIdentity::new(
            "test-user",
            "test-session",
            "run",
            "chain",
            "late-approved",
        )
        .unwrap();
        let mut request = exec.tool_execution_request_for_invocation(
            &identity,
            "write_file",
            &json!({"path": "never-written", "content": "late"}),
            None,
        );
        request.policy.admission_deadline = Some(deadline);
        request.policy.permission_grant = Some(
            crate::server::tool_execution_binding::ToolPermissionGrantSnapshot {
                source: crate::server::tool_execution_binding::ToolPermissionGrantSource::Policy,
                reason: None,
                updates_hash: None,

                approved_bash_write: None,
            },
        );
        let waiting = exec.execute_request_with_metadata(request);
        tokio::pin!(waiting);
        tokio::select! {
            biased;
            result = &mut waiting => panic!("must reach approval wait: {result:?}"),
            () = entered.notified() => {}
        }
        tokio::time::advance(Duration::from_millis(100)).await;
        let result = waiting.await;
        assert_eq!(
            result.metadata.as_ref().unwrap()["execution_started"],
            false,
            "{result:?}"
        );
        assert_eq!(
            result.metadata.as_ref().unwrap()["rejection_code"],
            "execution_time_budget_exhausted"
        );
        assert!(!dir.path().join("never-written").exists());
        assert_eq!(
            exec.invocation_ledger
                .as_ref()
                .unwrap()
                .get(&identity)
                .await
                .unwrap()
                .unwrap()
                .state,
            astra_turn_types::ToolInvocationState::Rejected
        );
    }

    #[tokio::test(start_paused = true)]
    async fn deadline_crossed_during_workspace_wait_does_not_invoke_handler() {
        let (mut exec, dir) = test_executor();
        let progress = Arc::new(ToolLifecycleProgressCallback::default());
        exec.set_progress_callback(progress.clone());
        let blocker =
            astra_tools::workspace_observation::acquire_workspace_observation_lease_with_options(
                dir.path(),
                None,
                Duration::from_secs(1),
            )
            .await
            .unwrap();
        let deadline = tokio::time::Instant::now().into_std() + Duration::from_millis(100);
        let mut request = exec.tool_execution_request(
            "run_script",
            &json!({"script": "raise AssertionError('must not execute')"}),
        );
        request.policy.admission_deadline = Some(deadline);
        let waiting = exec.execute_request_with_metadata(request);
        tokio::pin!(waiting);
        tokio::select! {
            biased;
            result = &mut waiting => panic!("workspace owner should block invocation: {result:?}"),
            () = progress.started_signal.notified() => {}
        }
        assert_eq!(progress.started.load(Ordering::Relaxed), 1);
        tokio::time::advance(Duration::from_millis(100)).await;
        drop(blocker);
        let result = tokio::time::timeout(Duration::from_secs(1), waiting)
            .await
            .unwrap();
        assert_eq!(
            result.metadata.as_ref().unwrap()["execution_started"],
            false,
            "{result:?}"
        );
        assert_eq!(
            result.metadata.as_ref().unwrap()["rejection_code"],
            "execution_time_budget_exhausted"
        );
        assert_eq!(progress.completed.load(Ordering::Relaxed), 1);
    }

    #[async_trait]
    impl astra_tools::ToolApprovalGate for AlwaysTimeoutGate {
        async fn request_approval(
            &self,
            _request_id: &str,
            _tool_name: &str,
            _args: &Value,
        ) -> astra_tools::ApprovalDecision {
            astra_tools::ApprovalDecision::Timeout
        }

        fn requires_approval(&self, tool_name: &str) -> bool {
            tool_name == "bash"
        }
    }

    struct AlwaysApprovedGate;

    #[async_trait]
    impl astra_tools::ToolApprovalGate for AlwaysApprovedGate {
        async fn request_approval(
            &self,
            _request_id: &str,
            _tool_name: &str,
            _args: &Value,
        ) -> astra_tools::ApprovalDecision {
            astra_tools::ApprovalDecision::Approved
        }

        fn requires_approval(&self, _tool_name: &str) -> bool {
            false
        }
    }

    struct AlwaysDeniedGate;

    #[async_trait]
    impl astra_tools::ToolApprovalGate for AlwaysDeniedGate {
        async fn request_approval(
            &self,
            _request_id: &str,
            _tool_name: &str,
            _args: &Value,
        ) -> astra_tools::ApprovalDecision {
            astra_tools::ApprovalDecision::Denied {
                reason: Some("policy says no".to_string()),
            }
        }

        fn requires_approval(&self, tool_name: &str) -> bool {
            tool_name == "bash"
        }
    }

    #[derive(Debug, Default)]
    struct ToolLifecycleProgressCallback {
        started: std::sync::atomic::AtomicUsize,
        started_signal: tokio::sync::Notify,
        completed: std::sync::atomic::AtomicUsize,
        completed_success: std::sync::Mutex<Vec<bool>>,
    }

    #[async_trait]
    impl astra_tools::ToolProgressCallback for ToolLifecycleProgressCallback {
        async fn tool_started(&self, _call_id: &str, _tool_name: &str, _args: &Value) {
            self.started
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            self.started_signal.notify_one();
        }

        async fn tool_output_delta(&self, _call_id: &str, _delta: &str) {}

        async fn tool_completed(&self, _call_id: &str, _result: &str, success: bool) {
            self.completed
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            self.completed_success.lock().unwrap().push(success);
        }
    }

    #[tokio::test]
    async fn approval_timeout_returns_denied_error_string() {
        let (mut exec, _dir) = test_executor();
        exec.set_approval_gate(std::sync::Arc::new(AlwaysTimeoutGate));
        let result = exec
            .execute_with_metadata("bash", &json!({"command": "echo hi"}))
            .await;
        assert!(
            result.output.contains("approval request timed out"),
            "unexpected output: {}",
            result.output
        );
        assert!(result.is_error, "{result:?}");
        let metadata = result.metadata.expect("approval timeout metadata");
        assert_eq!(metadata["error_kind"], TOOL_ERROR_KIND_APPROVAL_TIMEOUT);
        assert_eq!(metadata["reason"], TOOL_ERROR_KIND_APPROVAL_TIMEOUT);
        assert_eq!(metadata["blocked"], true);
        assert_eq!(metadata["workspace"]["kind"], "server_sandbox");
        assert_eq!(metadata["executor"]["kind"], "server_local");
        assert_eq!(metadata["transport"], "server_local");
    }

    #[tokio::test]
    async fn approval_denied_preflight_does_not_start_tool_execution() {
        let (mut exec, dir) = test_executor();
        let marker = dir.path().join("approval-denied-marker");
        let progress = Arc::new(ToolLifecycleProgressCallback::default());
        exec.set_progress_callback(progress.clone());
        exec.set_approval_gate(std::sync::Arc::new(AlwaysDeniedGate));

        let result = exec
            .execute_with_metadata(
                "bash",
                &json!({"command": format!("touch {}", marker.display())}),
            )
            .await;

        assert!(result.is_error, "{result:?}");
        assert!(
            result
                .output
                .contains("Tool execution denied: policy says no"),
            "{}",
            result.output
        );
        assert!(
            !marker.exists(),
            "approval-denied preflight must not execute the command"
        );
        assert_eq!(
            progress.started.load(std::sync::atomic::Ordering::Relaxed),
            0,
            "preflight rejection must not emit tool_started"
        );
        assert_eq!(
            progress
                .completed
                .load(std::sync::atomic::Ordering::Relaxed),
            0,
            "preflight rejection must not emit tool_completed"
        );
    }

    #[tokio::test]
    async fn invalid_argument_preflight_does_not_start_tool_lifecycle() {
        let (mut exec, _dir) = test_executor_with_agent_context();
        let progress = Arc::new(ToolLifecycleProgressCallback::default());
        exec.set_progress_callback(progress.clone());
        for (tool_name, arguments) in [
            (
                "agent",
                json!({"action":"spawn", "description":"test", "prompt":"return a value", "reasoning":{"mode":"medium"}}),
            ),
            (
                "agent",
                json!({"action":"spawn", "description":"test", "prompt":"return a value", "reasoning":{"mode":"adaptive"}}),
            ),
            (
                "agent",
                json!({"action":"spawn", "description":"test", "prompt":"return a value", "requested_model_policy":{"mode":"fixed","model":"wrong"}}),
            ),
            (
                "agent",
                json!({"action":"spawn", "description":"test", "prompt":"return a value", "requested_model_policy":{"mode":"fixed","selector":"wrong"}}),
            ),
            ("write_file", json!({"path":"file.txt"})),
            ("str_replace", json!({"path":"file.txt","old_str":"text"})),
            ("notify", json!({"message":"   "})),
            (
                "agent",
                json!({"action":"get_result","agent_id":"child","prompt":"spawn-only field"}),
            ),
            ("agent", json!({"action":"get_result"})),
            ("agent", json!({"action":"wait","agent_id":"child"})),
            ("agent", json!({"action":"send_message","to":"parent"})),
        ] {
            let result = exec.execute_with_metadata(tool_name, &arguments).await;

            assert_tool_invalid_args(&result);
            if arguments.get("reasoning").is_some() {
                assert!(result.output.contains("adaptive") && result.output.contains("effort"));
            }
            if arguments.get("requested_model_policy").is_some() {
                assert!(
                    result.output.contains("offering_id")
                        && result.output.contains("configured_name")
                );
            }

            let metadata = result.metadata.as_ref().expect("schema preflight metadata");
            assert_eq!(metadata["disposition"], "rejected");
            assert_eq!(metadata["execution_started"], false);
            assert_eq!(
                metadata[PRE_DISPATCH_REJECTION_FIELD],
                PROVIDER_SCHEMA_VALIDATION_REJECTION
            );
            assert_eq!(
                progress.started.load(std::sync::atomic::Ordering::Relaxed),
                0,
                "deterministic validation must run before execution lifecycle starts"
            );
            assert_eq!(
                progress
                    .completed
                    .load(std::sync::atomic::Ordering::Relaxed),
                0,
                "a call that never started must not emit a synthetic completion"
            );
            assert_eq!(
                *progress.completed_success.lock().unwrap(),
                Vec::<bool>::new(),
                "preflight rejection is represented by its typed result, not execution events"
            );
        }
    }

    #[test]
    fn completed_handler_results_cannot_claim_schema_preflight_rejection() {
        let mut result = astra_tools::ToolResult::error("handler failed after dispatch".into());
        result.metadata = Some(Map::from_iter([(
            PRE_DISPATCH_REJECTION_FIELD.to_string(),
            Value::String(PROVIDER_SCHEMA_VALIDATION_REJECTION.to_string()),
        )]));
        let completed = GovernableRuntimeToolResult::completed(result);
        assert!(
            !completed
                .result
                .metadata
                .as_ref()
                .is_some_and(|metadata| metadata.contains_key(PRE_DISPATCH_REJECTION_FIELD))
        );
    }

    #[tokio::test]
    async fn approval_timeout_emits_blocked_work_surface_metadata() {
        let (mut exec, _dir) = test_executor();
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        exec.set_work_surface_event_tx(tx);
        exec.set_approval_gate(std::sync::Arc::new(AlwaysTimeoutGate));

        let result = exec
            .execute_with_metadata(
                "bash",
                &json!({"command": "echo hi", "_tool_call_id": "call-approval-timeout"}),
            )
            .await;
        assert!(result.is_error, "{result:?}");

        let mut events = Vec::new();
        while let Ok(event) = rx.try_recv() {
            events.push(event);
        }

        let failed = events
            .iter()
            .find(|event| event["type"] == "tool_transport_failed")
            .expect("tool_transport_failed");
        assert_eq!(failed["call_id"], "call-approval-timeout");
        assert_eq!(failed["error_kind"], TOOL_ERROR_KIND_APPROVAL_TIMEOUT);
        assert_eq!(failed["reason"], TOOL_ERROR_KIND_APPROVAL_TIMEOUT);
        assert_eq!(failed["blocked"], true);
        assert_eq!(failed["workspace"]["kind"], "server_sandbox");
        assert_eq!(failed["executor"]["kind"], "server_local");

        let ended = events
            .iter()
            .find(|event| event["type"] == "tool_call_end")
            .expect("tool_call_end");
        assert_eq!(ended["call_id"], "call-approval-timeout");
        assert_eq!(ended["error_kind"], TOOL_ERROR_KIND_APPROVAL_TIMEOUT);
        assert_eq!(ended["reason"], TOOL_ERROR_KIND_APPROVAL_TIMEOUT);
        assert_eq!(ended["blocked"], true);
    }

    // ── Bash execution ─────────────────────────────────────────────────

    #[tokio::test]
    async fn bash_echo_returns_output() {
        let (exec, _dir) = test_executor();
        assert!(
            exec.tool_engine.contains("bash"),
            "bash should be registered in ToolEngine for server-local execution"
        );
        let result = exec
            .execute("bash", &json!({"command": "echo hello"}))
            .await;
        assert_eq!(result.trim(), "hello");
    }

    #[tokio::test]
    async fn compound_shell_success_qualifies_durable_invocation_payload() {
        let (exec, _dir) = test_executor();
        let result = exec
            .execute_with_metadata("bash", &json!({"command":"false; echo done"}))
            .await;
        assert!(!result.is_error, "{result:?}");
        let astra_turn_types::ToolInvocationTerminalOutcome::Succeeded { result } =
            crate::server::tool_invocation_runtime::terminal_outcome_from_result(&result)
        else {
            panic!("the process succeeded")
        };
        assert_eq!(result.metadata["exit_code"], 0);
        assert_eq!(result.metadata["result_class"], "inconclusive");
    }

    #[tokio::test]
    async fn bash_missing_command_returns_error() {
        let (exec, _dir) = test_executor();
        let result = exec.execute_with_metadata("bash", &json!({})).await;
        assert_tool_invalid_args(&result);
        assert!(
            result
                .metadata
                .as_ref()
                .is_some_and(|metadata| metadata.contains_key("runtime_environment")),
            "ToolEngine bash errors should still receive execution metadata"
        );
    }

    #[tokio::test]
    async fn bash_nonzero_exit_preserves_output_and_metadata() {
        let (exec, _dir) = test_executor();
        let result = exec
            .execute_with_metadata("bash", &json!({"command": "echo nope >&2; exit 42"}))
            .await;
        assert!(result.is_error, "got: {}", result.output);
        assert!(result.output.contains("[exit code: 42]"));
        assert!(result.output.contains("stderr:\nnope"));
        let metadata = result.metadata.expect("observed exit metadata");
        assert_eq!(metadata["exit_code"], 42);
        assert_eq!(metadata["recovery_evidence"]["cause"], "command_failed");
    }

    #[tokio::test]
    async fn bash_stderr_is_captured() {
        let (exec, _dir) = test_executor();
        let result = exec
            .execute("bash", &json!({"command": "echo err >&2"}))
            .await;
        assert!(result.contains("stderr:"));
        assert!(result.contains("err"));
    }

    #[tokio::test]
    async fn bash_runs_in_workspace_dir() {
        let (exec, dir) = test_executor();
        // create marker inside the sandbox so the file is visible
        // regardless of mount-namespace isolation
        let result = exec
            .server_bash(
                &json!({"command": "echo found > marker.txt && cat marker.txt"}),
                astra_tools::tool_engine::ToolInvocationMetadata::default(),
                None,
            )
            .await;
        let _ = dir; // keep tempdir alive
        assert!(!result.is_error, "{result:?}");
        assert_eq!(result.output.trim(), "found");
    }

    #[tokio::test]
    async fn bash_invocation_source_artifacts_are_preserved_on_server_local_route() {
        let (exec, dir) = test_executor();
        std::fs::write(dir.path().join("source.bin"), b"server evidence").unwrap();

        let result = exec
            .execute_invocation_with_metadata(
                "run-source-preimage",
                "turn-source-preimage",
                "call-source-preimage",
                "bash",
                &json!({
                    "command": "rm source.bin; touch server-command-ran",
                    "source_artifacts": ["source.bin"]
                }),
                None,
                None,
            )
            .await;

        assert!(
            !result.is_error,
            "server bash should run after capture: {result:?}"
        );
        assert!(dir.path().join("server-command-ran").exists());
        assert!(!dir.path().join("source.bin").exists());
        assert_eq!(
            result.metadata.as_ref().unwrap()["source_preimage"]["status"],
            "changed"
        );
        assert_eq!(
            result.metadata.as_ref().unwrap()["source_preimage"]["entries"][0]["status"],
            "deleted"
        );
    }

    #[tokio::test]
    #[serial_test::serial(source_preimage_env)]
    async fn bash_server_infers_stateful_operands_without_blocking_command() {
        let store = tempfile::tempdir().unwrap();
        unsafe { std::env::set_var("_ASTRA_SOURCE_PREIMAGE_ROOT", store.path()) };
        let (exec, dir) = test_executor();
        std::fs::write(dir.path().join("source.bin"), b"server evidence").unwrap();

        let result = exec
            .execute_invocation_with_metadata(
                "run-inferred-preimage",
                "turn-inferred-preimage",
                "call-inferred-preimage",
                "bash",
                &json!({"command": "cp source.bin copy.bin"}),
                None,
                None,
            )
            .await;

        assert!(
            !result.is_error,
            "ordinary bash must remain executable: {result:?}"
        );
        assert!(dir.path().join("copy.bin").exists());
        assert_eq!(
            result.metadata.as_ref().unwrap()["source_preimage"]["mode"],
            "inferred_advisory"
        );
        assert_eq!(
            result.metadata.as_ref().unwrap()["source_preimage"]["guarantee"],
            false
        );
        unsafe { std::env::remove_var("_ASTRA_SOURCE_PREIMAGE_ROOT") };
    }

    #[test]
    fn server_sandbox_path_guard_rejects_unowned_local_paths_only() {
        let workspace_root = Path::new("/Users/server/astra-workspaces/session-1");
        let workspace = WorkspaceBinding::server_sandbox(workspace_root);

        assert!(
            server_sandbox_local_path_mismatch("cd subdir && pwd", workspace_root, &workspace)
                .is_none()
        );
        assert!(
            server_sandbox_local_path_mismatch(
                "cat /Users/server/astra-workspaces/session-1/marker.txt",
                workspace_root,
                &workspace,
            )
            .is_none()
        );
        assert!(
            server_sandbox_local_path_mismatch(
                "cd ~/github/astra && git status",
                workspace_root,
                &workspace,
            )
            .is_some()
        );
        assert!(
            server_sandbox_local_path_mismatch(
                "cd $HOME/github/astra && git status",
                workspace_root,
                &workspace,
            )
            .is_some()
        );
        assert!(
            server_sandbox_local_path_mismatch(
                "cd ${HOME}/github/astra && git status",
                workspace_root,
                &workspace,
            )
            .is_some()
        );
        assert!(
            server_sandbox_local_path_mismatch(
                "cd /home/example/astra && git status",
                workspace_root,
                &workspace,
            )
            .is_some()
        );
        let mismatch = server_sandbox_local_path_mismatch(
            "cd ~/github/astra && git status",
            workspace_root,
            &workspace,
        )
        .expect("path mismatch");
        assert!(
            mismatch.contains("current workspace provider"),
            "{mismatch}"
        );
        assert!(!mismatch.contains("connected edge workspace"), "{mismatch}");
        assert!(!mismatch.contains("Server sandbox"), "{mismatch}");
    }

    #[test]
    fn local_path_mentions_preserve_spaces_and_parentheses() {
        assert_eq!(
            extract_local_workspace_path_mentions("fix /Users/test/project (v2)/src/main.rs"),
            vec!["/Users/test/project (v2)/src/main.rs"]
        );
        assert_eq!(
            extract_local_workspace_path_mentions(
                "compare /Users/test/My Project/src/lib.rs with README"
            ),
            vec!["/Users/test/My Project/src/lib.rs"]
        );
    }

    #[test]
    fn server_sandbox_tool_path_guard_checks_path_arguments_only() {
        let workspace_root = Path::new("/Users/server/astra-workspaces/session-1");
        let workspace = WorkspaceBinding::server_sandbox(workspace_root);

        assert!(
            server_sandbox_tool_path_mismatch(
                "read_file",
                &json!({"path": "/Users/server/astra-workspaces/session-1/marker.txt"}),
                workspace_root,
                &workspace,
            )
            .is_none()
        );
        assert!(
            server_sandbox_tool_path_mismatch(
                "read_file",
                &json!({"path": "/workspace/astra/src/lib.rs"}),
                workspace_root,
                &workspace,
            )
            .is_some()
        );
        assert!(
            server_sandbox_tool_path_mismatch(
                "read_file",
                &json!({"path": "$HOME/github/astra/src/lib.rs"}),
                workspace_root,
                &workspace,
            )
            .is_some()
        );
        assert!(
            server_sandbox_tool_path_mismatch(
                "read_file",
                &json!({"path": "${HOME}/github/astra/src/lib.rs"}),
                workspace_root,
                &workspace,
            )
            .is_some()
        );
        assert!(
            server_sandbox_tool_path_mismatch(
                "list_dir",
                &json!({"path": "/tmp/user-local-repo"}),
                workspace_root,
                &workspace,
            )
            .is_some(),
            "absolute path arguments outside the server sandbox must not depend on /Users-style prefix detection"
        );
        assert!(
            server_sandbox_tool_path_mismatch(
                "grep",
                &json!({"pattern": "/workspace/astra"}),
                workspace_root,
                &workspace,
            )
            .is_none(),
            "grep pattern is content, not a filesystem target"
        );
        assert!(
            server_sandbox_tool_path_mismatch(
                "grep",
                &json!({"pattern": "needle", "path": "/workspace/astra"}),
                workspace_root,
                &workspace,
            )
            .is_some()
        );
        assert!(
            server_sandbox_tool_path_mismatch(
                "glob",
                &json!({"pattern": "/workspace/astra/**/*.rs"}),
                workspace_root,
                &workspace,
            )
            .is_some()
        );
        assert!(
            server_sandbox_tool_path_mismatch(
                "glob",
                &json!({"pattern": "/Users/server/astra-workspaces/session-1/**/*.rs"}),
                workspace_root,
                &workspace,
            )
            .is_none()
        );
        assert!(
            server_sandbox_tool_path_mismatch(
                "read_file",
                &json!({"path": "/workspace/astra/src/lib.rs"}),
                workspace_root,
                &workspace,
            )
            .is_some()
        );
    }

    #[tokio::test]
    async fn bash_blocks_user_home_path_in_server_sandbox() {
        let (mut exec, _dir) = test_executor();
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        exec.set_work_surface_event_tx(tx);

        let result = exec
            .execute_with_metadata(
                "bash",
                &json!({
                    "command": "cd ~/github/astra && git status",
                    "_tool_call_id": "call-workspace-path"
                }),
            )
            .await;
        assert!(result.is_error, "{result:?}");
        assert!(
            result.output.contains("current workspace provider"),
            "{result:?}"
        );
        assert!(!result.output.contains("Server sandbox"), "{result:?}");
        assert!(!result.output.contains("edge workspace"), "{result:?}");
        let metadata = result.metadata.as_ref().expect("path mismatch metadata");
        assert_eq!(
            metadata["error_kind"],
            TOOL_ERROR_KIND_WORKSPACE_PATH_MISMATCH
        );
        assert_eq!(metadata["reason"], TOOL_ERROR_KIND_WORKSPACE_PATH_MISMATCH);
        assert_eq!(metadata["blocked"], true);
        assert_eq!(metadata["workspace"]["kind"], "server_sandbox");

        let mut events = Vec::new();
        while let Ok(event) = rx.try_recv() {
            events.push(event);
        }

        let failed = events
            .iter()
            .find(|event| event["type"] == "tool_transport_failed")
            .expect("tool_transport_failed");
        assert_eq!(failed["call_id"], "call-workspace-path");
        assert_eq!(
            failed["error_kind"],
            TOOL_ERROR_KIND_WORKSPACE_PATH_MISMATCH
        );
        assert_eq!(failed["blocked"], true);
        assert_eq!(failed["workspace"]["kind"], "server_sandbox");

        let ended = events
            .iter()
            .find(|event| event["type"] == "tool_call_end")
            .expect("tool_call_end");
        assert_eq!(ended["call_id"], "call-workspace-path");
        assert_eq!(ended["error_kind"], TOOL_ERROR_KIND_WORKSPACE_PATH_MISMATCH);
        assert_eq!(ended["blocked"], true);
    }

    #[tokio::test]
    async fn read_file_blocks_user_home_path_in_server_sandbox() {
        let (mut exec, _dir) = test_executor();
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        exec.set_work_surface_event_tx(tx);

        let result = exec
            .execute_with_metadata(
                "read_file",
                &json!({
                    "path": "/workspace/astra/src/lib.rs",
                    "_tool_call_id": "call-read-local-path"
                }),
            )
            .await;

        assert!(result.is_error, "{result:?}");
        assert!(
            result.output.contains("current workspace provider"),
            "{result:?}"
        );
        assert!(!result.output.contains("Server sandbox"), "{result:?}");
        assert!(!result.output.contains("edge workspace"), "{result:?}");
        let metadata = result.metadata.as_ref().expect("path mismatch metadata");
        assert_eq!(
            metadata["error_kind"],
            TOOL_ERROR_KIND_WORKSPACE_PATH_MISMATCH
        );
        assert_eq!(metadata["workspace"]["kind"], "server_sandbox");

        let mut events = Vec::new();
        while let Ok(event) = rx.try_recv() {
            events.push(event);
        }

        let failed = events
            .iter()
            .find(|event| event["type"] == "tool_transport_failed")
            .expect("tool_transport_failed");
        assert_eq!(failed["call_id"], "call-read-local-path");
        assert_eq!(
            failed["error_kind"],
            TOOL_ERROR_KIND_WORKSPACE_PATH_MISMATCH
        );
        assert_eq!(failed["blocked"], true);
        assert_eq!(failed["workspace"]["kind"], "server_sandbox");
    }

    #[tokio::test]
    async fn list_dir_blocks_unowned_absolute_path_in_server_sandbox() {
        let (exec, _dir) = test_executor();

        let result = exec
            .execute_with_metadata("list_dir", &json!({"path": "/tmp/user-local-repo"}))
            .await;

        assert!(result.is_error, "{result:?}");
        assert!(
            result.output.contains("current workspace provider"),
            "{result:?}"
        );
        assert!(!result.output.contains("Server sandbox"), "{result:?}");
        assert!(result.output.contains("/tmp/user-local-repo"), "{result:?}");
        let metadata = result.metadata.as_ref().expect("path mismatch metadata");
        assert_eq!(
            metadata["error_kind"],
            TOOL_ERROR_KIND_WORKSPACE_PATH_MISMATCH
        );
        assert_eq!(metadata["blocked"], true);
        assert_eq!(metadata["workspace"]["kind"], "server_sandbox");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn run_script_executes_in_server_workspace() {
        if !astra_sandbox::process_scope_available() {
            return;
        }
        if std::process::Command::new("python3")
            .arg("--version")
            .output()
            .is_err()
        {
            return;
        }
        let (exec, dir) = test_executor();
        assert!(
            exec.tool_engine.contains("run_script"),
            "run_script should be registered in ToolEngine for server-local Unix execution"
        );
        std::fs::write(dir.path().join("marker.txt"), "server-script").unwrap();
        let result = exec
            .execute(
                "run_script",
                &json!({
                    "script": "from pathlib import Path\nprint(Path('marker.txt').read_text())"
                }),
            )
            .await;
        assert!(
            result.contains("server-script"),
            "server run_script should execute in the session workspace, got: {result}"
        );
        assert!(
            !result.contains("not available in server-side execution mode"),
            "server run_script is advertised and must be actually executable, got: {result}"
        );
    }

    #[tokio::test]
    async fn bash_timeout_emits_tool_timeout_work_surface_metadata() {
        let (mut exec, dir) = test_executor();
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        exec.set_work_surface_event_tx(tx);

        let result = exec
            .execute_with_metadata(
                "bash",
                &json!({
                    "command": "printf partial > timeout-marker; printf start; sleep 1",
                    "timeout": 0.1,
                    "_tool_call_id": "call-tool-timeout"
                }),
            )
            .await;
        assert!(result.is_error, "{result:?}");
        let metadata = result.metadata.as_ref().expect("tool timeout metadata");
        assert_eq!(metadata["error_kind"], TOOL_ERROR_KIND_TOOL_TIMEOUT);
        assert_eq!(metadata["reason"], TOOL_ERROR_KIND_TOOL_TIMEOUT);
        assert_eq!(metadata["execution_started"], true);
        assert_eq!(metadata["disposition"], "executed");
        assert_eq!(metadata["side_effects_maybe"], true);
        assert_eq!(metadata["workspace"]["kind"], "server_sandbox");
        assert_eq!(
            std::fs::read_to_string(dir.path().join("timeout-marker")).unwrap(),
            "partial"
        );

        let mut events = Vec::new();
        while let Ok(event) = rx.try_recv() {
            events.push(event);
        }

        let failed = events
            .iter()
            .find(|event| event["type"] == "tool_transport_failed")
            .expect("tool_transport_failed");
        assert_eq!(failed["call_id"], "call-tool-timeout");
        assert_eq!(failed["error_kind"], TOOL_ERROR_KIND_TOOL_TIMEOUT);
        assert_eq!(failed["reason"], TOOL_ERROR_KIND_TOOL_TIMEOUT);
        assert_eq!(failed["workspace"]["kind"], "server_sandbox");
        assert!(failed.get("blocked").is_none(), "{failed:?}");

        let ended = events
            .iter()
            .find(|event| event["type"] == "tool_call_end")
            .expect("tool_call_end");
        assert_eq!(ended["call_id"], "call-tool-timeout");
        assert_eq!(ended["error_kind"], TOOL_ERROR_KIND_TOOL_TIMEOUT);
        assert_eq!(ended["reason"], TOOL_ERROR_KIND_TOOL_TIMEOUT);
    }

    // ── Grep ───────────────────────────────────────────────────────────

    #[tokio::test]
    async fn grep_finds_pattern_in_files() {
        let (exec, dir) = test_executor();
        std::process::Command::new("git")
            .args(["init"])
            .current_dir(dir.path())
            .output()
            .expect("git init failed");
        std::fs::write(dir.path().join("test.rs"), "fn main() {}\nfn helper() {}").unwrap();
        let result = exec.execute("grep", &json!({"pattern": "fn main"})).await;
        assert!(result.contains("fn main"), "actual output: {result}");
    }

    #[tokio::test]
    async fn grep_no_matches_returns_message() {
        let (exec, dir) = test_executor();
        std::process::Command::new("git")
            .args(["init"])
            .current_dir(dir.path())
            .output()
            .expect("git init failed");
        std::fs::write(dir.path().join("empty.rs"), "nothing here").unwrap();
        let result = exec
            .execute("grep", &json!({"pattern": "ZZZZNOTFOUND"}))
            .await;
        assert!(
            result.contains("No matches found"),
            "actual output: {result}"
        );
    }

    #[tokio::test]
    async fn str_replace_multi_edit_is_available_in_server_mode() {
        let (exec, dir) = test_executor();
        std::fs::write(dir.path().join("edit.txt"), "foo bar baz").unwrap();

        let rejected = exec
            .execute_with_metadata(
                "str_replace",
                &json!({"path":"edit.txt","old_str":" ","new_str":""}),
            )
            .await;
        assert_tool_invalid_args(&rejected);
        let metadata = rejected.metadata.unwrap();
        assert_eq!(metadata["execution_fact"], "not_executed");
        assert_eq!(metadata["disposition"], "rejected");
        assert_eq!(
            std::fs::read_to_string(dir.path().join("edit.txt")).unwrap(),
            "foo bar baz"
        );

        // multi_edit is now accessed via str_replace with an `edits` array
        let result = exec
            .execute(
                "str_replace",
                &json!({
                    "path": "edit.txt",
                    "edits": [
                        {"old_str": "foo", "new_str": "FOO"},
                        {"old_str": " baz", "new_str": ""}
                    ]
                }),
            )
            .await;

        assert!(result.contains("Successfully applied"), "{result}");
        assert_eq!(
            std::fs::read_to_string(dir.path().join("edit.txt")).unwrap(),
            "FOO bar\n"
        );
        assert!(!result.contains("not available in server-side execution mode"));
    }

    #[tokio::test]
    async fn sleep_is_available_in_server_mode() {
        let (exec, _dir) = test_executor();
        let start = std::time::Instant::now();
        let result = exec
            .execute("session", &json!({"action": "sleep", "duration_ms": 20}))
            .await;
        assert!(result.contains("Slept"), "{result}");
        assert!(start.elapsed().as_millis() >= 15);
        assert!(!result.contains("not available in server-side execution mode"));
    }

    #[tokio::test]
    async fn session_enter_plan_retired_action_is_unknown() {
        let (exec, _dir) = test_executor();
        let result = exec
            .execute_with_metadata("session", &json!({"action": "enter_plan"}))
            .await;
        assert_tool_invalid_args(&result);
    }

    #[tokio::test]
    async fn symbols_extracts_rust_symbols() {
        let (exec, dir) = test_executor();
        std::fs::write(
            dir.path().join("sample.rs"),
            "fn hello() {}\nstruct Foo {}\n",
        )
        .unwrap();
        let result = exec.execute("symbols", &json!({"path": "sample.rs"})).await;
        assert!(result.contains("hello"));
        assert!(result.contains("Foo"));
    }

    // ── Git operations ─────────────────────────────────────────────────

    #[tokio::test]
    async fn git_helper_aliases_are_not_executable_on_server_executor() {
        let (exec, _dir) = test_executor();
        for name in [
            "git_status",
            "git_diff",
            "git_log",
            "git_show",
            "git_blame",
            "git_file_history",
            "git_log_search",
            "git_contributors",
        ] {
            let result = exec.execute_with_metadata(name, &json!({})).await;
            assert!(result.is_error, "{name}: {result:?}");
            let parsed = serde_json::from_str::<Value>(&result.output).expect("json error body");
            assert_eq!(
                parsed.get("error_kind").and_then(Value::as_str),
                Some(astra_core::ErrorKind::ToolNotFound.as_str()),
                "{name}: {result:?}"
            );
            assert_eq!(
                parsed.get("retryable").and_then(Value::as_bool),
                Some(false)
            );
        }
    }

    #[tokio::test]
    async fn standalone_delegate_is_not_executable_on_server_executor() {
        let (exec, _dir) = test_executor();
        let result = exec
            .execute_with_metadata("delegate", &json!({"task": "review this"}))
            .await;

        assert!(result.is_error, "{result:?}");
        let parsed = serde_json::from_str::<Value>(&result.output).expect("json error body");
        assert_eq!(
            parsed.get("error_kind").and_then(Value::as_str),
            Some(astra_core::ErrorKind::ToolNotFound.as_str()),
            "{result:?}"
        );
        assert_eq!(
            parsed.get("retryable").and_then(Value::as_bool),
            Some(false)
        );
    }

    #[tokio::test]
    async fn rollback_database_snapshots_snapshot_scope_requires_snapshot_id() {
        let (exec, _dir) = test_executor();
        let value: Value =
            serde_json::from_str(&tool_database_snapshots::rollback_database_snapshots(
                exec.database_snapshot_journal.as_ref(),
                &json!({"scope": "snapshot"}),
                exec.journal_turn_index.load(Ordering::Relaxed),
            ))
            .expect("rollback_database_snapshots json");
        assert_eq!(value["success"].as_bool(), Some(false));
        assert_eq!(value["scope"].as_str(), Some("snapshot"));
        assert!(
            value["error"]
                .as_str()
                .unwrap_or_default()
                .contains("missing 'snapshot_id'")
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn mo_query_records_snapshot_and_rollback_restores_current_turn() {
        let _guard = env_guard();
        let fake_bin = TempDir::new().unwrap();
        write_fake_mysql(fake_bin.path());
        let path = std::env::var_os("PATH").unwrap_or_default();
        let joined = std::env::join_paths(
            std::iter::once(fake_bin.path().to_path_buf()).chain(std::env::split_paths(&path)),
        )
        .unwrap();
        let _path_guard = set_env_var("PATH", joined);
        let _password_guard = set_env_var("MATRIXONE_PASSWORD", "offline-test-password");

        let (exec, _dir) = test_executor();
        exec.set_turn_index(11);

        let result = exec
            .execute_with_metadata(
                "mo_query",
                &json!({"sql": "SELECT 1; UPDATE metrics SET value = 1"}),
            )
            .await;
        assert!(!result.is_error, "got: {}", result.output);
        let fields = result.metadata.as_ref().expect("mo_query metadata");
        assert!(
            fields["pre_state_snapshot_id"]
                .as_str()
                .is_some_and(|snapshot_id| snapshot_id.starts_with("moq_"))
        );
        let expected_database = astra_core::resolve_database_name(&|key| std::env::var(key).ok());
        assert_eq!(
            fields["pre_state_snapshot_database"].as_str(),
            Some(expected_database.as_str())
        );

        std::fs::write(fake_bin.path().join("fail_drop"), "").unwrap();
        let cleanup_failure = exec
            .execute(
                "rollback_database_snapshots",
                &json!({"scope": "current_turn"}),
            )
            .await;
        let failed: Value = serde_json::from_str(&cleanup_failure).unwrap();
        assert_eq!(failed["success"], false, "{cleanup_failure}");
        assert_eq!(
            exec.database_snapshot_journal.lock().unwrap().list().len(),
            1
        );
        std::fs::remove_file(fake_bin.path().join("fail_drop")).unwrap();
        let rollback = exec
            .execute(
                "rollback_database_snapshots",
                &json!({"scope": "current_turn"}),
            )
            .await;
        let rollback_json: Value = serde_json::from_str(&rollback).unwrap();
        assert_eq!(
            rollback_json["success"].as_bool(),
            Some(true),
            "got: {rollback}"
        );
        assert_eq!(rollback_json["turn_index"].as_u64(), Some(11));
        assert_eq!(rollback_json["restored"].as_array().map(Vec::len), Some(1));
        assert!(
            exec.database_snapshot_journal
                .lock()
                .unwrap()
                .list()
                .is_empty()
        );
        let sql = std::fs::read_to_string(fake_bin.path().join("sql.log")).unwrap();
        let commands: Vec<_> = sql.lines().collect();
        assert!(
            commands
                .iter()
                .position(|sql| sql.starts_with("CREATE SNAPSHOT"))
                .unwrap()
                < commands
                    .iter()
                    .position(|sql| *sql == "SELECT 1; UPDATE metrics SET value = 1")
                    .unwrap()
        );
        assert_eq!(
            commands
                .iter()
                .filter(|sql| sql.starts_with("RESTORE ACCOUNT"))
                .count(),
            1
        );
        assert_eq!(
            commands
                .iter()
                .filter(|sql| sql.starts_with("DROP SNAPSHOT"))
                .count(),
            2
        );
    }

    // ── Memory tool user isolation ─────────────────────────────────────

    #[tokio::test]
    async fn memory_tool_preserves_structured_gateway_errors() {
        let (exec, _dir) = test_executor();
        let exec = exec.with_memoria_port(Arc::new(UnavailableMemoryPort));
        assert!(
            exec.tool_engine.contains("memory"),
            "memory should be registered in ToolEngine as a context-aware service handler"
        );
        // A structured gateway error must remain an error at the tool-result
        // boundary; otherwise the TUI misleadingly renders `Ran Memory`.
        let result = exec
            .execute_with_metadata("memory", &json!({"action": "remember", "content": "test"}))
            .await;
        assert!(result.is_error, "{}", result.output);
        assert!(result.output.contains("memory access is not enabled"));
    }

    #[tokio::test]
    async fn memory_tool_requires_the_server_composition_port() {
        let (exec, _dir) = test_executor();

        let result = exec
            .execute_with_metadata("memory", &json!({"action": "recall", "query": "test"}))
            .await;

        assert!(result.is_error, "{}", result.output);
        assert!(result.output.contains("memory_service_misconfigured"));
    }

    #[tokio::test]
    async fn memory_tool_missing_action_returns_structured_error_from_tool_engine() {
        let (exec, _dir) = test_executor();

        let result = exec.execute_with_metadata("memory", &json!({})).await;

        assert_tool_invalid_args(&result);
        assert!(
            result
                .metadata
                .as_ref()
                .is_some_and(|metadata| metadata.contains_key("runtime_environment")),
            "ToolEngine memory errors should still receive execution metadata"
        );
    }

    #[tokio::test]
    async fn github_helper_aliases_are_not_executable_on_server_executor() {
        let (exec, _dir) = test_executor();
        for name in [
            "github_list_prs",
            "github_get_pr",
            "github_ci_status",
            "github_list_issues",
            "github_get_issue",
            "github_repo_stats",
        ] {
            let result = exec.execute_with_metadata(name, &json!({})).await;
            assert!(result.is_error, "{name}: {result:?}");
            let parsed = serde_json::from_str::<Value>(&result.output).expect("json error body");
            assert_eq!(
                parsed.get("error_kind").and_then(Value::as_str),
                Some(astra_core::ErrorKind::ToolNotFound.as_str()),
                "{name}: {result:?}"
            );
            assert_eq!(
                parsed.get("retryable").and_then(Value::as_bool),
                Some(false)
            );
        }
    }

    // ── Output management ──────────────────────────────────────────────

    #[tokio::test]
    async fn set_turn_index_and_reset_aggregate() {
        let (exec, _dir) = test_executor();
        exec.set_turn_index(5);
        assert_eq!(exec.journal_turn_index.load(Ordering::Relaxed), 5);
        exec.aggregate_output_bytes.store(999, Ordering::Relaxed);
        exec.reset_aggregate_output();
        assert_eq!(exec.aggregate_output_bytes.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn workspace_root_returns_correct_path() {
        let (exec, dir) = test_executor();
        assert_eq!(exec.workspace_root(), dir.path());
    }

    // ── plan_mode_authoring_active caching ─────────────────────────────

    /// Counting wrapper over [`astra_plan::PlanRepository`] used by the
    /// cache tests. Records how many times each trait method was called.
    struct QueryCountingPlanRepo {
        inner: Arc<dyn astra_plan::PlanRepository>,
        active_calls: Arc<AtomicU32>,
        load_calls: Arc<AtomicU32>,
        fail_load: bool,
    }

    #[async_trait]
    impl astra_plan::PlanRepository for QueryCountingPlanRepo {
        async fn save(
            &self,
            user_id: &str,
            plan_id: &str,
            state: &mut astra_plan::PlanModeState,
            expected_version: Option<u64>,
        ) -> Result<(), astra_plan::PlanLoadError> {
            self.inner
                .save(user_id, plan_id, state, expected_version)
                .await
        }
        async fn load(
            &self,
            user_id: &str,
            plan_id: &str,
        ) -> Result<astra_plan::PlanModeState, astra_plan::PlanLoadError> {
            self.load_calls.fetch_add(1, Ordering::Relaxed);
            if self.fail_load {
                return Err(astra_plan::PlanLoadError::Internal(
                    "injected draft read failure".to_string(),
                ));
            }
            self.inner.load(user_id, plan_id).await
        }
        async fn list_for_user(
            &self,
            user_id: &str,
            filter: astra_plan::PlanListFilter<'_>,
        ) -> Result<Vec<astra_plan::SavedPlanInfo>, astra_plan::PlanLoadError> {
            self.inner.list_for_user(user_id, filter).await
        }
        async fn delete(
            &self,
            user_id: &str,
            plan_id: &str,
        ) -> Result<(), astra_plan::PlanLoadError> {
            self.inner.delete(user_id, plan_id).await
        }
        async fn set_active_plan(
            &self,
            user_id: &str,
            session_id: &str,
            plan_id: Option<&str>,
        ) -> Result<(), astra_plan::PlanLoadError> {
            self.inner
                .set_active_plan(user_id, session_id, plan_id)
                .await
        }
        async fn finish_authoring(
            &self,
            user_id: &str,
            session_id: &str,
            plan_id: &str,
            version: u64,
        ) -> Result<bool, astra_plan::PlanLoadError> {
            self.inner
                .finish_authoring(user_id, session_id, plan_id, version)
                .await
        }
        async fn active_plan_for_session(
            &self,
            user_id: &str,
            session_id: &str,
        ) -> Result<Option<String>, astra_plan::PlanLoadError> {
            self.active_calls.fetch_add(1, Ordering::Relaxed);
            self.inner
                .active_plan_for_session(user_id, session_id)
                .await
        }
    }

    #[tokio::test(start_paused = true)]
    async fn plan_lookup_failure_reports_not_executed_and_can_recover() {
        let (mut exec, _dir) = test_executor();
        let shared = Arc::new(std::sync::RwLock::new(false));
        exec.set_plan_authoring_active_handle(shared.clone());
        let pool = sqlx::mysql::MySqlPoolOptions::new()
            .connect_lazy("mysql://root@127.0.0.1:1/astra")
            .unwrap();
        pool.close().await;
        let active_calls = Arc::new(AtomicU32::new(0));
        let load_calls = Arc::new(AtomicU32::new(0));
        exec.set_plan_repository(Arc::new(QueryCountingPlanRepo {
            inner: Arc::new(astra_plan::CloudPlanRepository::new(pool)),
            active_calls: active_calls.clone(),
            load_calls: load_calls.clone(),
            fail_load: false,
        }));
        let LocalToolPreflight::ShortCircuit(result) = exec
            .run_local_tool_preflight("bash", &json!({"command": "true"}))
            .await
        else {
            panic!("an unavailable plan lookup must prevent execution");
        };
        let metadata = result.metadata.unwrap();
        assert_eq!(metadata["error_kind"], "tool_unavailable");
        assert_eq!(metadata["execution_fact"], "not_executed");
        assert_eq!(metadata["retryable"], true);
        assert_eq!(metadata["retry_after_ms"], 5000);
        assert!(!result.output.contains("plan mode is active"));

        for _ in 0..20 {
            assert!(matches!(
                exec.run_local_tool_preflight("bash", &json!({"command": "true"}))
                    .await,
                LocalToolPreflight::ShortCircuit(_)
            ));
        }
        assert_eq!(active_calls.load(Ordering::Relaxed), 1);
        assert!(*shared.read().unwrap());
        exec.set_plan_repository(Arc::new(QueryCountingPlanRepo {
            inner: Arc::new(astra_plan::InMemoryPlanRepository::new()),
            active_calls: active_calls.clone(),
            load_calls,
            fail_load: false,
        }));
        tokio::time::advance(std::time::Duration::from_secs(5)).await;
        assert!(matches!(
            exec.run_local_tool_preflight("bash", &json!({"command": "true"}))
                .await,
            LocalToolPreflight::Continue
        ));
        assert_eq!(active_calls.load(Ordering::Relaxed), 2);
        assert!(!*shared.read().unwrap());
    }

    #[tokio::test(start_paused = true)]
    async fn plan_lookup_bounds_wait_for_an_in_progress_transition() {
        let (exec, _dir) = test_executor();
        let _transition = exec.plan_mode_cache.write().await;
        let LocalToolPreflight::ShortCircuit(result) = exec
            .run_local_tool_preflight("bash", &json!({"command": "true"}))
            .await
        else {
            panic!("an unresolved plan transition must not authorize a write");
        };
        let metadata = result.metadata.unwrap();
        assert_eq!(metadata["error_kind"], "tool_unavailable");
        assert_eq!(metadata["execution_fact"], "not_executed");
        assert_eq!(metadata["retryable"], true);
    }

    #[tokio::test]
    async fn plan_mode_authoring_active_caches_first_lookup() {
        // First call pays for 1 active_plan_for_session + 0 load (no plan).
        // Second call must hit the cache and issue zero additional DB queries.
        // Without the cache, every tool call would duplicate both lookups.
        let active = Arc::new(AtomicU32::new(0));
        let load = Arc::new(AtomicU32::new(0));
        let inner: Arc<dyn astra_plan::PlanRepository> =
            Arc::new(astra_plan::InMemoryPlanRepository::new());
        let wrapper = Arc::new(QueryCountingPlanRepo {
            inner,
            active_calls: active.clone(),
            load_calls: load.clone(),
            fail_load: false,
        });
        let (mut exec, _dir) = test_executor();
        exec.set_plan_repository(wrapper);

        // No plan → authoring=false, cached.
        assert!(
            !plan_mode_authoring_active(
                exec.plan_repo.as_ref(),
                &exec.user_id,
                &exec.session_id,
                exec.plan_mode_cache.as_ref(),
                None,
            )
            .await
            .unwrap()
        );
        let active_after_first = active.load(Ordering::Relaxed);
        let load_after_first = load.load(Ordering::Relaxed);
        assert_eq!(
            active_after_first, 1,
            "first call must hit the repo exactly once"
        );

        for _ in 0..20 {
            assert!(
                !plan_mode_authoring_active(
                    exec.plan_repo.as_ref(),
                    &exec.user_id,
                    &exec.session_id,
                    exec.plan_mode_cache.as_ref(),
                    None,
                )
                .await
                .unwrap()
            );
        }
        assert_eq!(
            active.load(Ordering::Relaxed),
            active_after_first,
            "20 additional calls must NOT issue more active_plan_for_session queries \
             — cache hit rate must be 100% between plan-mode state changes"
        );
        assert_eq!(
            load.load(Ordering::Relaxed),
            load_after_first,
            "load() count must not budge on cache hits either"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn active_plan_load_failure_keeps_write_guard_fail_closed() {
        let inner: Arc<dyn astra_plan::PlanRepository> =
            Arc::new(astra_plan::InMemoryPlanRepository::new());
        let mut state = astra_plan::PlanModeState::new_with_owner(
            "Review a risky change".to_string(),
            "test-user".to_string(),
        );
        inner
            .save("test-user", "plan-load-failure", &mut state, None)
            .await
            .unwrap();
        inner
            .set_active_plan("test-user", "test-session", Some("plan-load-failure"))
            .await
            .unwrap();

        let wrapper: Arc<dyn astra_plan::PlanRepository> = Arc::new(QueryCountingPlanRepo {
            inner,
            active_calls: Arc::new(AtomicU32::new(0)),
            load_calls: Arc::new(AtomicU32::new(0)),
            fail_load: true,
        });
        let (mut exec, _dir) = test_executor();
        exec.set_plan_repository(wrapper);

        assert_eq!(
            plan_mode_authoring_active(
                exec.plan_repo.as_ref(),
                &exec.user_id,
                &exec.session_id,
                exec.plan_mode_cache.as_ref(),
                None,
            )
            .await,
            None,
            "a failed draft read must keep the guard closed without caching a permanent plan state"
        );
    }

    #[test]
    fn plan_mode_background_task_guard_blocks_stop_but_allows_reads() {
        assert!(is_plan_mode_blocked_tool(
            "task_stop",
            &json!({"task_id": "bg-shell-1"})
        ));
        assert!(!is_plan_mode_blocked_tool(
            "task_output",
            &json!({"task_id": "bg-shell-1"})
        ));
        assert!(!is_plan_mode_blocked_tool("task_list", &json!({})));
    }

    #[tokio::test]
    async fn exit_plan_mode_tool_refreshes_shared_plan_resume_hint_until_approval() {
        // Regression for the mid-run staleness: the host's plan_resume_hint
        // slot was populated at loop-start and never refreshed, so a tool
        // call that changed plan state left old plan text in the system
        // prompt for the rest of the run. The executor now shares the slot
        // and pushes updates through real enter/exit tool paths. Model-driven
        // exit submits for trusted user approval, so the active hint must
        // remain present until the control plane records approval.
        let inner: Arc<dyn astra_plan::PlanRepository> =
            Arc::new(astra_plan::InMemoryPlanRepository::new());
        let (mut exec, _dir) = test_executor();
        exec.set_plan_repository(inner);
        exec.set_approval_gate(Arc::new(AlwaysDeniedGate));

        let stale_hint = "## Active Plan\n[plan-resume] goal=\"stale\" · open=1 · done=0/1";
        let hint_slot: Arc<std::sync::RwLock<Option<String>>> =
            Arc::new(std::sync::RwLock::new(Some(stale_hint.into())));
        exec.set_plan_resume_hint_handle(Arc::clone(&hint_slot));

        let enter_result = exec
            .execute("enter_plan_mode", &json!({"goal": "fresh approval flow"}))
            .await;
        assert!(
            enter_result.contains("Entered plan mode"),
            "enter_plan_mode must run through the real tool path: {enter_result}"
        );

        let entered_hint = hint_slot.read().unwrap().clone();
        assert!(
            entered_hint
                .as_deref()
                .is_some_and(|hint| hint != stale_hint),
            "enter_plan_mode must refresh the shared resume hint, got: {entered_hint:?}"
        );

        let exit_result = exec
            .execute(
                "exit_plan_mode",
                &json!({"approved": true, "plan": "1. Ask the user to approve"}),
            )
            .await;
        assert!(
            exit_result.contains("was not approved"),
            "denied review should be reported explicitly, got: {exit_result}"
        );

        let submitted_hint = hint_slot.read().unwrap().clone();
        assert!(
            submitted_hint.is_some(),
            "exit_plan_mode must keep the active hint while trusted approval is pending"
        );
    }

    #[tokio::test]
    async fn plan_mode_cache_invalidated_by_enter_exit_tools() {
        // Explicit transitions refresh the shared snapshot, while later
        // ordinary authoring checks reuse it without another repository read.
        let active = Arc::new(AtomicU32::new(0));
        let load = Arc::new(AtomicU32::new(0));
        let inner: Arc<dyn astra_plan::PlanRepository> =
            Arc::new(astra_plan::InMemoryPlanRepository::new());
        let wrapper = Arc::new(QueryCountingPlanRepo {
            inner,
            active_calls: active.clone(),
            load_calls: load.clone(),
            fail_load: false,
        });
        let (mut exec, _dir) = test_executor();
        exec.set_plan_repository(wrapper);
        exec.set_approval_gate(Arc::new(AlwaysDeniedGate));

        // Prime the cache: no plan yet → authoring=false.
        assert!(
            !plan_mode_authoring_active(
                exec.plan_repo.as_ref(),
                &exec.user_id,
                &exec.session_id,
                exec.plan_mode_cache.as_ref(),
                None,
            )
            .await
            .unwrap()
        );
        let before = active.load(Ordering::Relaxed);

        let enter_result = exec
            .execute("enter_plan_mode", &json!({"goal": "cache invalidation"}))
            .await;
        assert!(
            enter_result.contains("Entered plan mode"),
            "enter_plan_mode must run through the real tool path: {enter_result}"
        );

        // The next authoring check sees the active plan created by the tool.
        assert!(
            plan_mode_authoring_active(
                exec.plan_repo.as_ref(),
                &exec.user_id,
                &exec.session_id,
                exec.plan_mode_cache.as_ref(),
                None,
            )
            .await
            .unwrap()
        );
        assert!(
            active.load(Ordering::Relaxed) > before,
            "enter_plan_mode invalidation must force a fresh active_plan_for_session lookup \
             — active count before={before}, after={}",
            active.load(Ordering::Relaxed)
        );

        let before_exit = active.load(Ordering::Relaxed);
        let exit_result = exec
            .execute(
                "exit_plan_mode",
                &json!({"approved": true, "plan": "1. Wait for approval"}),
            )
            .await;
        assert!(
            exit_result.contains("was not approved"),
            "exit_plan_mode must run through the real tool path: {exit_result}"
        );
        let after_exit_tool = active.load(Ordering::Relaxed);
        assert!(
            after_exit_tool > before_exit,
            "exit_plan_mode should read the active plan before submission"
        );

        assert!(
            plan_mode_authoring_active(
                exec.plan_repo.as_ref(),
                &exec.user_id,
                &exec.session_id,
                exec.plan_mode_cache.as_ref(),
                None,
            )
            .await
            .unwrap()
        );
        assert_eq!(
            active.load(Ordering::Relaxed),
            after_exit_tool,
            "ordinary checks must reuse the snapshot refreshed by exit_plan_mode"
        );
    }

    // ── Plan-mode write guard E2E ───────────────────────────────────────────

    /// In-memory plan repo that supports active_plan_id toggling for the
    /// write-guard test. Stores one plan and one active_plan_id slot.
    struct InMemoryPlanRepo {
        active_plan: tokio::sync::RwLock<Option<String>>,
        plan_state: tokio::sync::RwLock<Option<(String, astra_plan::PlanModeState)>>,
    }

    impl InMemoryPlanRepo {
        fn new() -> Self {
            Self {
                active_plan: tokio::sync::RwLock::new(None),
                plan_state: tokio::sync::RwLock::new(None),
            }
        }
    }

    #[async_trait]
    impl astra_plan::PlanRepository for InMemoryPlanRepo {
        async fn save(
            &self,
            _user_id: &str,
            plan_id: &str,
            state: &mut astra_plan::PlanModeState,
            _expected_version: Option<u64>,
        ) -> Result<(), astra_plan::PlanLoadError> {
            state.version += 1;
            *self.plan_state.write().await = Some((plan_id.to_string(), state.clone()));
            Ok(())
        }
        async fn load(
            &self,
            _user_id: &str,
            plan_id: &str,
        ) -> Result<astra_plan::PlanModeState, astra_plan::PlanLoadError> {
            let guard = self.plan_state.read().await;
            match &*guard {
                Some((id, s)) if id == plan_id => Ok(s.clone()),
                _ => Err(astra_plan::PlanLoadError::NotFound(plan_id.into())),
            }
        }
        async fn list_for_user(
            &self,
            _user_id: &str,
            _filter: astra_plan::PlanListFilter<'_>,
        ) -> Result<Vec<astra_plan::SavedPlanInfo>, astra_plan::PlanLoadError> {
            Ok(vec![])
        }
        async fn delete(
            &self,
            _user_id: &str,
            _plan_id: &str,
        ) -> Result<(), astra_plan::PlanLoadError> {
            Ok(())
        }
        async fn set_active_plan(
            &self,
            _user_id: &str,
            _session_id: &str,
            plan_id: Option<&str>,
        ) -> Result<(), astra_plan::PlanLoadError> {
            *self.active_plan.write().await = plan_id.map(str::to_string);
            Ok(())
        }
        async fn finish_authoring(
            &self,
            _user_id: &str,
            _session_id: &str,
            plan_id: &str,
            version: u64,
        ) -> Result<bool, astra_plan::PlanLoadError> {
            let mut active = self.active_plan.write().await;
            let mut plan = self.plan_state.write().await;
            if active.as_deref() != Some(plan_id)
                || !plan
                    .as_ref()
                    .is_some_and(|(id, state)| id == plan_id && state.version == version)
            {
                return Ok(false);
            }
            if let Some((_, state)) = plan.as_mut() {
                state.session_hint = None;
            }
            *active = None;
            Ok(true)
        }
        async fn active_plan_for_session(
            &self,
            _user_id: &str,
            _session_id: &str,
        ) -> Result<Option<String>, astra_plan::PlanLoadError> {
            Ok(self.active_plan.read().await.clone())
        }
    }

    /// Core plan-mode write guard contract: mutating bash is blocked while a
    /// plan is in authoring phase. Read-only bash remains available through
    /// the args-aware plan-mode policy.
    #[tokio::test]
    async fn plan_mode_write_guard_blocks_mutating_bash_during_authoring() {
        let repo = Arc::new(InMemoryPlanRepo::new());

        // Seed a plan in authoring state (has subtasks, all pending, none done).
        let mut state =
            astra_plan::PlanModeState::new_with_owner("test plan".into(), "test-user".into());
        state.plan.subtasks.push(astra_plan::SubtaskPlan {
            id: "s1".into(),
            title: "step 1".into(),
            status: astra_plan::TaskStatus::Pending,
            ..Default::default()
        });
        repo.save("test-user", "plan-guard-test", &mut state, None)
            .await
            .unwrap();
        // Pin the plan as active for the session.
        repo.set_active_plan("test-user", "test-session", Some("plan-guard-test"))
            .await
            .unwrap();

        let (mut exec, _dir) = test_executor();
        exec.set_plan_repository(repo.clone() as Arc<dyn astra_plan::PlanRepository>);

        // ── Phase 1: mutating bash must be blocked ───────────────────────
        let result = exec
            .execute("bash", &json!({"command": "touch plan.txt"}))
            .await;
        assert!(
            result.contains("blocked while plan mode is active"),
            "mutating bash must be blocked during authoring, got: {result}"
        );

        let result = exec.execute("bash", &json!({"command": "ls"})).await;
        assert!(
            !result.contains("blocked while plan mode is active"),
            "read-only bash must remain available during authoring, got: {result}"
        );

        // write_file also blocked.
        let result = exec
            .execute("write_file", &json!({"path": "x.txt", "content": "x"}))
            .await;
        assert!(
            result.contains("blocked while plan mode is active"),
            "write_file must be blocked during authoring, got: {result}"
        );

        // ── Phase 2: model-supplied approval must not unblock ────────────
        // A headless executor must not pretend an invisible UI will approve
        // the plan later. It saves the draft, fails explicitly, and keeps the
        // write guard closed.
        let exit_result = exec
            .execute("exit_plan_mode", &json!({"plan": "1. Ship the plan"}))
            .await;
        assert!(
            exit_result.contains("no interactive approval channel"),
            "headless exit must report the missing interaction route, got: {exit_result}"
        );

        // Mutating bash remains blocked until a trusted approval clears active_plan_id.
        let result = exec
            .execute("bash", &json!({"command": "touch plan.txt"}))
            .await;
        assert!(
            result.contains("blocked while plan mode is active"),
            "mutating bash must remain blocked after model-supplied exit_plan_mode, got: {result}"
        );
    }

    #[tokio::test]
    async fn model_exit_plan_mode_waits_for_trusted_approval() {
        let repo = Arc::new(InMemoryPlanRepo::new());
        let mut state = astra_plan::PlanModeState::new_with_owner(
            "ship user-visible plan".into(),
            "alice".into(),
        );
        for (i, title) in [
            "design state model",
            "sync task board",
            "cover unhappy paths",
        ]
        .iter()
        .enumerate()
        {
            state.plan.subtasks.push(astra_plan::SubtaskPlan {
                id: format!("step-{}", i + 1),
                title: (*title).into(),
                status: astra_plan::TaskStatus::Pending,
                ..Default::default()
            });
        }
        repo.save("alice", "plan-visible-task", &mut state, None)
            .await
            .unwrap();
        repo.set_active_plan("alice", "visible-session", Some("plan-visible-task"))
            .await
            .unwrap();

        let (mut exec, _dir) = test_executor();
        exec.set_plan_repository(repo.clone() as Arc<dyn astra_plan::PlanRepository>);
        exec.set_approval_gate(Arc::new(AlwaysDeniedGate));
        exec.session_id = "visible-session".to_string();
        exec.user_id = "alice".to_string();

        let result = exec
            .execute("exit_plan_mode", &json!({"plan": "1. Ship the plan"}))
            .await;
        assert!(
            result.contains("was not approved"),
            "denied trusted review must be explicit; got: {result}"
        );

        let active = repo
            .active_plan_for_session("alice", "visible-session")
            .await
            .expect("active plan lookup after submission");
        assert!(
            active.as_deref() == Some("plan-visible-task"),
            "trusted approval is still pending, so the session must remain in plan mode: {active:?}"
        );
    }

    #[tokio::test]
    async fn trusted_plan_approval_clears_authoring_gate_and_active_routing() {
        let repo = Arc::new(InMemoryPlanRepo::new());
        let mut state =
            astra_plan::PlanModeState::new_with_owner("ship plan".into(), "alice".into());
        state.plan.subtasks.push(astra_plan::SubtaskPlan {
            id: "s1".into(),
            title: "ship".into(),
            status: astra_plan::TaskStatus::Pending,
            ..Default::default()
        });
        repo.save("alice", "approved-plan", &mut state, None)
            .await
            .unwrap();
        repo.set_active_plan("alice", "approved-session", Some("approved-plan"))
            .await
            .unwrap();

        let (mut exec, _dir) = test_executor();
        exec.set_plan_repository(repo.clone() as Arc<dyn astra_plan::PlanRepository>);
        exec.set_approval_gate(Arc::new(AlwaysApprovedGate));
        exec.session_id = "approved-session".to_string();
        exec.user_id = "alice".to_string();

        let result = exec
            .execute("exit_plan_mode", &json!({"plan": "1. Ship"}))
            .await;

        assert!(result.contains("approved"), "unexpected result: {result}");
        assert_eq!(
            repo.active_plan_for_session("alice", "approved-session")
                .await
                .unwrap(),
            None
        );
        assert!(
            !plan_mode_authoring_active(
                exec.plan_repo.as_ref(),
                &exec.user_id,
                &exec.session_id,
                exec.plan_mode_cache.as_ref(),
                None,
            )
            .await
            .unwrap(),
            "trusted approval must synchronously unlock the same executor"
        );
    }

    #[tokio::test]
    async fn timed_out_plan_review_preserves_authoring_state_for_retry() {
        let repo = Arc::new(InMemoryPlanRepo::new());
        let mut state =
            astra_plan::PlanModeState::new_with_owner("review later".into(), "alice".into());
        repo.save("alice", "timeout-plan", &mut state, None)
            .await
            .unwrap();
        repo.set_active_plan("alice", "timeout-session", Some("timeout-plan"))
            .await
            .unwrap();

        let (mut exec, _dir) = test_executor();
        exec.set_plan_repository(repo.clone() as Arc<dyn astra_plan::PlanRepository>);
        exec.set_approval_gate(Arc::new(AlwaysTimeoutGate));
        exec.session_id = "timeout-session".to_string();
        exec.user_id = "alice".to_string();

        let result = exec
            .execute("exit_plan_mode", &json!({"plan": "1. Retry safely"}))
            .await;

        assert!(result.contains("timed out"), "{result}");
        assert_eq!(
            repo.active_plan_for_session("alice", "timeout-session")
                .await
                .unwrap()
                .as_deref(),
            Some("timeout-plan"),
            "timeout is not approval and must never unlock writes"
        );
    }

    #[tokio::test]
    async fn enter_plan_mode_without_goal_uses_default_label_on_server() {
        let repo = Arc::new(astra_plan::InMemoryPlanRepository::new());
        let (mut exec, _dir) = test_executor();
        assert!(
            exec.tool_engine.contains("enter_plan_mode"),
            "enter_plan_mode should be registered in ToolEngine as a plan-mode handler"
        );
        exec.set_plan_repository(repo.clone() as Arc<dyn astra_plan::PlanRepository>);
        exec.session_id = "server-empty-goal-session".to_string();
        exec.user_id = "alice".to_string();

        let result = exec.execute("enter_plan_mode", &json!({})).await;

        assert!(
            result.contains("goal=\"(pending)\""),
            "empty enter_plan_mode args should use the same default goal label as CLI: {result}"
        );
        let active = repo
            .active_plan_for_session("alice", "server-empty-goal-session")
            .await
            .expect("active plan lookup");
        assert!(
            active.is_some(),
            "enter_plan_mode should pin an active plan"
        );
    }

    #[tokio::test]
    async fn enter_plan_mode_without_plan_repo_fails_fast() {
        let (mut exec, _dir) = test_executor();
        exec.session_id = "planless-session".to_string();

        let result = exec
            .execute("enter_plan_mode", &json!({"goal": "ship feature"}))
            .await;
        assert!(
            result.contains("plan repository not configured"),
            "missing repo must fail fast with an actionable message, got: {result}"
        );
    }

    #[tokio::test]
    async fn exit_plan_mode_without_plan_repo_fails_fast() {
        let (mut exec, _dir) = test_executor();
        assert!(
            exec.tool_engine.contains("exit_plan_mode"),
            "exit_plan_mode should be registered in ToolEngine as a plan-mode handler"
        );
        exec.session_id = "planless-session".to_string();

        let result = exec
            .execute("exit_plan_mode", &json!({"plan": "1. Ship feature"}))
            .await;
        assert!(
            result.contains("plan repository not configured"),
            "missing repo must fail fast with an actionable message, got: {result}"
        );
    }

    #[tokio::test]
    async fn exit_plan_mode_without_active_plan_returns_note() {
        let repo = Arc::new(InMemoryPlanRepo::new());
        let (mut exec, _dir) = test_executor();
        exec.set_plan_repository(repo as Arc<dyn astra_plan::PlanRepository>);
        exec.set_approval_gate(Arc::new(AlwaysDeniedGate));
        exec.session_id = "no-active-plan".to_string();
        let stale_hint = Arc::new(std::sync::RwLock::new(Some(
            "[plan-resume] goal=\"stale\"".to_string(),
        )));
        let stale_authoring = Arc::new(std::sync::RwLock::new(true));
        exec.set_plan_resume_hint_handle(Arc::clone(&stale_hint));
        exec.set_plan_authoring_active_handle(Arc::clone(&stale_authoring));

        let result = exec
            .execute("exit_plan_mode", &json!({"plan": "1. Finish current work"}))
            .await;
        assert!(
            result.contains("nothing to exit"),
            "no-active-plan path should return a soft note, got: {result}"
        );
        assert!(
            stale_hint.read().expect("hint lock").is_none(),
            "exit_plan_mode without an active plan must clear stale prompt plan state"
        );
        assert!(
            !*stale_authoring.read().expect("authoring lock"),
            "exit_plan_mode without an active plan must clear stale plan-mode gate state"
        );
    }

    #[tokio::test]
    async fn exit_plan_mode_rejected_keeps_write_guard_blocking() {
        let repo = Arc::new(InMemoryPlanRepo::new());
        let mut state =
            astra_plan::PlanModeState::new_with_owner("draft plan".into(), "alice".into());
        state.plan.subtasks.push(astra_plan::SubtaskPlan {
            id: "s1".into(),
            title: "step 1".into(),
            status: astra_plan::TaskStatus::Pending,
            ..Default::default()
        });
        repo.save("alice", "plan-reject-lock-test", &mut state, None)
            .await
            .unwrap();
        repo.set_active_plan(
            "alice",
            "reject-lock-session",
            Some("plan-reject-lock-test"),
        )
        .await
        .unwrap();

        let (mut exec, _dir) = test_executor();
        exec.set_plan_repository(repo as Arc<dyn astra_plan::PlanRepository>);
        exec.session_id = "reject-lock-session".to_string();
        exec.user_id = "alice".to_string();

        let exit = exec
            .execute("exit_plan_mode", &json!({"plan": "1. Continue drafting"}))
            .await;
        assert!(
            exit.contains("no interactive approval channel"),
            "rejected plan should stay in authoring mode, got: {exit}"
        );

        let bash = exec
            .execute("bash", &json!({"command": "echo hello"}))
            .await;
        assert!(
            bash.contains("blocked while plan mode is active"),
            "write guard must still block after rejection, got: {bash}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    #[serial_test::serial]
    async fn session_config_publish_awaits_store_on_current_thread_runtime() {
        let sessions = tempfile::TempDir::new().unwrap();
        let _journal_guard = astra_services::session_journal::JournalDirGuard::new(sessions.path());
        astra_services::session_workspace::write_workspace(
            &astra_services::session_workspace::WorkspaceMetadata::new(
                "test-session",
                "test-model",
            ),
        )
        .unwrap();
        let (mut exec, _workspace) = test_executor();
        let session = Arc::new(std::sync::RwLock::new(
            crate::observability::ObservabilitySession::new_simple("test-session"),
        ));
        exec.set_observability_session(session.clone());
        let store = Arc::new(RecordingResultArtifactStore::default());
        let exec = exec.with_test_session_artifact_store(store.clone());
        let top_k = astra_config::RuntimeConfig::load().memory.retrieval_top_k;
        let changed = if top_k == 20 { 19 } else { top_k + 1 };

        for value in [json!(6.5), json!(21)] {
            let rejected = exec
                .execute_with_metadata(
                    "session",
                    &json!({
                        "action": "config",
                        "path": "memory.retrieval_top_k",
                        "value": value,
                        "force": true,
                    }),
                )
                .await;
            assert!(rejected.is_error, "{rejected:?}");
            assert_eq!(session.read().unwrap().config.memory.retrieval_top_k, top_k);
            assert!(store.seen.lock().unwrap().is_none());
        }

        let result = exec
            .execute_with_metadata(
                "session",
                &json!({
                    "action": "config",
                    "path": "memory.retrieval_top_k",
                    "value": changed,
                    "force": true,
                }),
            )
            .await;
        assert!(!result.is_error, "{result:?}");
        assert_eq!(
            session.read().unwrap().config.memory.retrieval_top_k,
            changed
        );
        assert_eq!(
            store.seen.lock().unwrap().as_ref().unwrap().artifact_kind,
            astra_services::session_workspace::WORKSPACE_METADATA_ARTIFACT_KIND
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn rollback_publish_settlement_survives_outer_cancellation() {
        let sessions = tempfile::TempDir::new().unwrap();
        let _journal_guard = astra_services::session_journal::JournalDirGuard::new(sessions.path());
        astra_services::session_workspace::write_workspace(
            &astra_services::session_workspace::WorkspaceMetadata::new(
                "test-session",
                "test-model",
            ),
        )
        .unwrap();
        let (mut exec, _workspace) = test_executor();
        exec.set_observability_session(Arc::new(std::sync::RwLock::new(
            crate::observability::ObservabilitySession::new_simple("test-session"),
        )));
        let store = Arc::new(RecordingResultArtifactStore::default());
        let exec = exec.with_test_session_artifact_store(store.clone());
        let baseline = astra_config::RuntimeConfig::load().memory.retrieval_top_k;
        let changed = if baseline == 20 { 19 } else { baseline + 1 };
        let config_result = crate::server::tool_session_runtime::execute_with_executor(
            &exec,
            &json!({
                "action": "config",
                "path": "memory.retrieval_top_k",
                "value": changed,
                "force": true,
            }),
        )
        .await;
        assert!(!config_result.is_error, "{config_result:?}");
        assert_eq!(
            tool_session_state_rollback::entries(&exec.session_state_journal).len(),
            1
        );

        let barrier = ProjectionWriteBarrier {
            entered: Arc::new(tokio::sync::Notify::new()),
            release: Arc::new(tokio::sync::Notify::new()),
            completed: Arc::new(tokio::sync::Notify::new()),
        };
        store.block_next_workspace_projection(barrier.clone());
        let caller = tokio::spawn(tool_session_state_rollback::execute_rollback_session_state(
            RollbackSessionStateContext {
                journal: exec.session_state_journal.clone(),
                current_turn_index: exec.journal_turn_index.load(Ordering::Relaxed),
                restore_context: SessionStateRestoreContext {
                    user_id: exec.user_id.clone(),
                    session_id: exec.session_id.clone(),
                    observability_session: exec.observability_session.clone(),
                },
            },
            json!({"scope": "current_turn"}),
            exec.owned_current_workspace_publisher("rollback_session_state"),
        ));

        barrier.entered.notified().await;
        caller.abort();
        let error = caller.await.expect_err("outer caller must be cancelled");
        assert!(error.is_cancelled());
        barrier.release.notify_one();
        tokio::time::timeout(Duration::from_secs(1), barrier.completed.notified())
            .await
            .expect("owned rollback settlement must finish production publication");

        let local = astra_services::session_workspace::read_workspace("test-session").unwrap();
        let stored = store
            .seen
            .lock()
            .unwrap()
            .clone()
            .expect("stored workspace");
        assert_eq!(
            stored.artifact_id,
            astra_services::session_workspace::WORKSPACE_METADATA_PROJECTION_ID
        );
        let remote: astra_services::session_workspace::WorkspaceMetadata =
            serde_json::from_value(stored.content).unwrap();
        assert_eq!(remote.projection_revision, local.projection_revision);
        assert_eq!(remote.tuned_config_json, local.tuned_config_json);
        assert_eq!(
            crate::server::tool_session_config::effective_runtime_config(Some(&local))
                .unwrap()
                .memory
                .retrieval_top_k,
            baseline
        );
        assert_eq!(
            crate::server::tool_session_config::effective_runtime_config(Some(&remote))
                .unwrap()
                .memory
                .retrieval_top_k,
            baseline
        );
        assert!(tool_session_state_rollback::entries(&exec.session_state_journal).is_empty());
    }
}
