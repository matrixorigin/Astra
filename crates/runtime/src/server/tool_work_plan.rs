use astra_services::work::{
    AppliedWorkPlanPatch, NewWorkItem, NewWorkPlanProposal, WorkChangeReason, WorkChangeRef,
    WorkDomainError, WorkItemDeclarationState, WorkItemEdge, WorkItemEdgeKind, WorkItemId,
    WorkItemKind, WorkItemRevision, WorkItemRevisionChange, WorkItemText, WorkObservationQuery,
    WorkObservationReport, WorkPlanProposalViolation, WorkProposalBasisResource, WorkProposalId,
    WorkProposalSourceKind, WorkRepository, WorkRepositoryError,
};
use astra_tools::tool_engine::ToolInvocationMetadata;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use super::runtime_tool_executor::{RuntimeToolExecutor, WorkRuntimeBinding};
use super::tool_work_proposal::invocation_identity;

const INSPECT_WORK_PLAN_ITEM_PAGE_SIZE: usize = 8;
const INSPECT_WORK_PLAN_DEPENDENCY_PAGE_SIZE: usize = 128;
const INSPECT_WORK_PLAN_MAX_OUTPUT_BYTES: usize = 256 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InspectWorkPlanArgs {
    context_id: Option<String>,
    item_offset: Option<usize>,
    dependency_offset: Option<usize>,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ProposeWorkPlanArgs {
    context_id: String,
    reason: String,
    additions: Vec<ProposedWorkItem>,
    revisions: Vec<ProposedWorkItemRevision>,
    dependencies: Vec<ProposedDependency>,
    dependency_removals: Vec<ProposedDependency>,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ProposedWorkItem {
    item_id: String,
    kind: ProposedWorkItemKind,
    objective: String,
    expected_result: String,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ProposedWorkItemRevision {
    item_id: String,
    expected_revision: i64,
    kind: ProposedWorkItemKind,
    objective: String,
    expected_result: String,
    declaration_state: ProposedWorkItemDeclarationState,
}

#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum ProposedWorkItemDeclarationState {
    Active,
    Superseded,
    Cancelled,
}

impl ProposedWorkItemDeclarationState {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Superseded => "superseded",
            Self::Cancelled => "cancelled",
        }
    }
}

#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum ProposedWorkItemKind {
    Milestone,
    Task,
}

impl ProposedWorkItemKind {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Milestone => "milestone",
            Self::Task => "task",
        }
    }
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ProposedDependency {
    predecessor_item_id: String,
    successor_item_id: String,
}

fn cancelled() -> astra_tools::ToolResult {
    work_plan_error(
        "work_plan_cancelled",
        "Work planning was not executed because the run was cancelled",
        true,
    )
}

fn work_plan_error(code: &str, message: &str, retryable: bool) -> astra_tools::ToolResult {
    let output = json!({
        "status": "error",
        "error": {
            "code": code,
            "message": message,
            "retryable": retryable,
        }
    })
    .to_string();
    let mut result = astra_tools::ToolResult::error(output);
    result.metadata = Some(serde_json::Map::from_iter([
        ("error_kind".to_string(), Value::String(code.to_string())),
        ("retryable".to_string(), Value::Bool(retryable)),
    ]));
    result
}

fn work_plan_rejection(code: &str, message: &str, retryable: bool) -> astra_tools::ToolResult {
    let mut result = work_plan_error(code, message, retryable);
    let metadata = result.metadata.as_mut().expect("Work error metadata");
    metadata.insert("rejection_code".into(), Value::String(code.into()));
    metadata.insert("execution_started".into(), Value::Bool(false));
    metadata.insert("side_effects_maybe".into(), Value::Bool(false));
    result
}

/// A stale Work context is an optimistic-precondition rejection: the requested
/// graph mutation was never applied and is safe to retry after refreshing the
/// canonical context. Preserve that execution boundary in the shared ledger so
/// a corrected retry does not leave a false unresolved execution failure.
fn work_plan_context_stale_error(message: &str) -> astra_tools::ToolResult {
    let message = format!(
        "{message}. Refresh with inspect_work_plan using empty arguments (omit context_id and offsets); \
         then use its returned context_id for pagination or a corrected proposal. \
         branch_id and work_id are not context_id."
    );
    work_plan_rejection("work_plan_context_stale", &message, true)
}

fn map_repository_error(error: WorkRepositoryError) -> astra_tools::ToolResult {
    if matches!(
        &error,
        WorkRepositoryError::Persistence { .. }
            | WorkRepositoryError::Corrupt { .. }
            | WorkRepositoryError::ManifestEncoding { .. }
    ) {
        tracing::warn!(error = %error, "canonical Work planning repository degraded");
    }
    match error {
        WorkRepositoryError::InvalidMutation { source } => {
            let message = match source {
                WorkDomainError::InvalidPlanProposal {
                    violation: WorkPlanProposalViolation::ConflictingItemChange,
                } => "Invalid Work plan proposal: the same item_id occurs in both additions and revisions. A new item belongs only in additions; remove its entry from revisions. Renaming it in both lists does not resolve this conflict. Revisions apply only to existing items. If work is replaced, retire the old item with a cancelled or superseded revision and add the replacement under a fresh item_id."
                    .to_string(),
                WorkDomainError::InvalidPlanProposal { violation } => {
                    format!("Invalid Work plan proposal: {violation}")
                }
                other => format!("Invalid Work graph mutation: {other}"),
            };
            work_plan_rejection("work_plan_proposal_invalid", &message, false)
        }
        WorkRepositoryError::InvalidWorkProposalBasis {
            resource:
                WorkProposalBasisResource::DependencyEndpoint
                | WorkProposalBasisResource::NewItemIdentity,
        } => work_plan_rejection(
            "work_plan_proposal_invalid",
            "A proposed new item_id already exists or a dependency endpoint is not present in the resulting graph. Revise an existing item by revision; use a fresh item_id for a replacement addition.",
            false,
        ),
        WorkRepositoryError::InvalidWorkProposalBasis {
            resource: WorkProposalBasisResource::DependencyIdentity,
        } => work_plan_rejection(
            "work_plan_proposal_invalid",
            "Dependency changes must match the inspected graph: remove only existing edges and add only absent edges. Correct the proposal; refreshing an unchanged context will not fix these operations.",
            false,
        ),
        WorkRepositoryError::InvalidWorkProposalBasis {
            resource: WorkProposalBasisResource::BranchIdentity,
        } => work_plan_rejection(
            "work_plan_binding_changed",
            "The session is no longer bound to the validated Work branch",
            false,
        ),
        WorkRepositoryError::InvalidWorkProposalBasis {
            resource: WorkProposalBasisResource::ProposalPayloadHash,
        } => work_plan_rejection(
            "work_plan_invocation_conflict",
            "The tool invocation was already applied with different arguments",
            false,
        ),
        WorkRepositoryError::InvalidWorkProposalBasis { .. } => work_plan_context_stale_error(
            "The Work plan changed; inspect the current context before proposing again",
        ),
        WorkRepositoryError::NotFound | WorkRepositoryError::Archived => work_plan_error(
            "work_plan_binding_not_found",
            "The bound canonical Work branch is no longer available",
            false,
        ),
        WorkRepositoryError::Conflict { .. } => work_plan_error(
            "work_plan_conflict",
            "The plan proposal conflicts with an existing canonical identity",
            false,
        ),
        WorkRepositoryError::Persistence { .. }
        | WorkRepositoryError::Corrupt { .. }
        | WorkRepositoryError::ManifestEncoding { .. } => work_plan_error(
            "work_planning_unavailable",
            "Canonical Work planning is temporarily unavailable",
            true,
        ),
        _ => work_plan_error(
            "work_plan_rejected",
            "The canonical Work repository rejected this plan operation",
            false,
        ),
    }
}

fn validate_context(
    binding: &WorkRuntimeBinding,
    context: &astra_services::work::WorkPlanContext,
) -> Result<(), astra_tools::ToolResult> {
    if context.basis().work_id != binding.work_id || context.basis().branch_id != binding.branch_id
    {
        return Err(work_plan_error(
            "work_plan_binding_changed",
            "The session is no longer bound to the validated Work branch",
            false,
        ));
    }
    Ok(())
}

async fn load_context(
    binding: &WorkRuntimeBinding,
) -> Result<astra_services::work::WorkPlanContext, astra_tools::ToolResult> {
    let context = binding
        .repository
        .load_plan_context_for_session(&binding.owner_id, &binding.session_id)
        .await
        .map_err(map_repository_error)?;
    validate_context(binding, &context)?;
    Ok(context)
}

async fn load_observation(
    binding: &WorkRuntimeBinding,
    context: &astra_services::work::WorkPlanContext,
) -> Result<WorkObservationReport, astra_tools::ToolResult> {
    let report = binding
        .repository
        .observe_declared_work(WorkObservationQuery {
            owner_id: binding.owner_id.clone(),
            work_id: binding.work_id.clone(),
        })
        .await
        .map_err(map_repository_error)?;
    let basis = context.basis();
    let as_of = report.as_of();
    if report.overview().work_id != basis.work_id
        || as_of.work_revision != basis.work_revision
        || as_of.goal_revision != basis.goal_revision
    {
        return Err(work_plan_context_stale_error(
            "The Work observation changed while its plan was being inspected",
        ));
    }
    if report.overview().delivery_branch.branch_id == basis.branch_id
        && (as_of.delivery_branch_revision != basis.branch_revision
            || as_of.graph_revision != basis.graph_revision)
    {
        return Err(work_plan_context_stale_error(
            "The delivery branch changed while its plan was being inspected",
        ));
    }
    Ok(report)
}

pub(super) async fn inspect(
    executor: &RuntimeToolExecutor,
    args: &Value,
    cancel_token: Option<&CancellationToken>,
) -> astra_tools::ToolResult {
    if cancel_token.is_some_and(CancellationToken::is_cancelled) {
        return cancelled();
    }
    let args: InspectWorkPlanArgs = match serde_json::from_value(args.clone()) {
        Ok(args) => args,
        Err(_) => {
            return work_plan_error(
                "work_plan_arguments_invalid",
                "inspect_work_plan requires the exact typed pagination contract",
                false,
            );
        }
    };
    if args
        .context_id
        .as_ref()
        .is_some_and(|context_id| !astra_services::work::WorkPlanContext::is_context_id(context_id))
    {
        return work_plan_rejection(
            "work_plan_arguments_invalid",
            "context_id must be the exact value returned by inspect_work_plan; Work and branch identities are not context identities",
            false,
        );
    }
    let resolved_binding = match executor.resolve_work_binding().await {
        Ok(binding) => binding,
        Err(error) => return error,
    };
    let Some(binding) = resolved_binding else {
        return work_plan_error(
            "work_plan_binding_required",
            "This session has no validated canonical Work binding",
            false,
        );
    };
    let context = match load_context(binding).await {
        Ok(context) => context,
        Err(error) => return error,
    };
    let observation = match load_observation(binding, &context).await {
        Ok(observation) => observation,
        Err(error) => return error,
    };
    if args
        .context_id
        .as_deref()
        .is_some_and(|expected| expected != context.context_id())
    {
        return work_plan_context_stale_error(
            "The Work plan changed; restart inspection from the current context",
        );
    }
    let item_offset = args.item_offset.unwrap_or(0);
    let dependency_offset = args.dependency_offset.unwrap_or(0);
    if item_offset > context.items().len() || dependency_offset > context.dependencies().len() {
        return work_plan_error(
            "work_plan_arguments_invalid",
            "inspect_work_plan pagination offset exceeds the current context",
            false,
        );
    }
    let item_end = item_offset
        .saturating_add(INSPECT_WORK_PLAN_ITEM_PAGE_SIZE)
        .min(context.items().len());
    let dependency_end = dependency_offset
        .saturating_add(INSPECT_WORK_PLAN_DEPENDENCY_PAGE_SIZE)
        .min(context.dependencies().len());
    let output = match serde_json::to_string(&json!({
        "schema_version": 1,
        "context_id": context.context_id(),
        "content_hash": context.content_hash(),
        "observation": {
            "report_id": observation.report_id(),
            "content_hash": observation.content_hash(),
            "scope": observation.scope(),
            "as_of": observation.as_of(),
            "coherence": observation.coherence(),
            "coverage_gaps": observation.coverage_gaps(),
            "finding": observation.finding(),
        },
        "basis": context.basis(),
        "execution_contract": {
            "executable_kind": "task",
            "structural_kind": "milestone",
            "milestones_own_attempts": false,
            "milestones_require_settlement": false,
        },
        "items": {
            "offset": item_offset,
            "entries": &context.items()[item_offset..item_end],
            "next_offset": (item_end < context.items().len()).then_some(item_end),
        },
        "dependencies": {
            "offset": dependency_offset,
            "entries": &context.dependencies()[dependency_offset..dependency_end],
            "next_offset": (dependency_end < context.dependencies().len())
                .then_some(dependency_end),
        },
    })) {
        Ok(output) => output,
        Err(_) => {
            return work_plan_error(
                "work_planning_unavailable",
                "The canonical Work context could not be encoded",
                true,
            );
        }
    };
    if output.len() > INSPECT_WORK_PLAN_MAX_OUTPUT_BYTES {
        tracing::warn!(
            output_bytes = output.len(),
            context_id = context.context_id(),
            "bounded Work planning projection exceeded its invariant"
        );
        return work_plan_error(
            "work_planning_unavailable",
            "The bounded canonical Work context could not be projected",
            true,
        );
    }
    astra_tools::ToolResult::text(output)
}

fn accepted_result(
    proposal_id: &WorkProposalId,
    receipt: &AppliedWorkPlanPatch,
    mutations: Value,
) -> astra_tools::ToolResult {
    astra_tools::ToolResult::text(
        json!({
            "status": "accepted",
            "proposal_id": proposal_id.as_str(),
            "payload_hash": receipt.payload_hash.as_str(),
            "result_branch_revision": receipt.branch_revision.get(),
            "result_graph_revision": receipt.graph_revision.get(),
            "applied_mutations": mutations,
        })
        .to_string(),
    )
}

fn applied_mutations(args: &ProposeWorkPlanArgs) -> Value {
    let added = args
        .additions
        .iter()
        .map(|item| json!({ "item_id": item.item_id, "revision": WorkItemRevision::INITIAL.get() }))
        .collect::<Vec<_>>();
    let revised = args
        .revisions
        .iter()
        .map(|item| {
            json!({
                "item_id": item.item_id,
                "from_revision": item.expected_revision,
                "declaration_state": item.declaration_state.as_str(),
            })
        })
        .collect::<Vec<_>>();
    let dependencies = |edges: &[ProposedDependency]| {
        edges
            .iter()
            .map(|edge| {
                json!({
                    "predecessor_item_id": edge.predecessor_item_id,
                    "successor_item_id": edge.successor_item_id,
                    "kind": "dependency",
                })
            })
            .collect::<Vec<_>>()
    };
    json!({
        "added_items": added,
        "revised_items": revised,
        "dependencies_added": dependencies(&args.dependencies),
        "dependencies_removed": dependencies(&args.dependency_removals),
    })
}

fn canonical_plan_identity_arguments(
    args: &ProposeWorkPlanArgs,
) -> Result<Vec<u8>, serde_json::Error> {
    let mut identity_args = args.clone();
    identity_args.context_id.clear();
    serde_json::to_vec(&identity_args)
}

fn parse_additions(
    additions: Vec<ProposedWorkItem>,
) -> Result<Vec<NewWorkItem>, astra_tools::ToolResult> {
    additions
        .into_iter()
        .map(|item| {
            Ok(NewWorkItem {
                item_id: WorkItemId::parse(item.item_id).map_err(|_| {
                    work_plan_error(
                        "work_plan_arguments_invalid",
                        "A proposed Work item identity is invalid",
                        false,
                    )
                })?,
                kind: match item.kind {
                    ProposedWorkItemKind::Milestone => WorkItemKind::Milestone,
                    ProposedWorkItemKind::Task => WorkItemKind::Task,
                },
                objective: WorkItemText::parse(item.objective).map_err(|_| {
                    work_plan_error(
                        "work_plan_arguments_invalid",
                        "A proposed Work item objective is invalid",
                        false,
                    )
                })?,
                expected_result: WorkItemText::parse(item.expected_result).map_err(|_| {
                    work_plan_error(
                        "work_plan_arguments_invalid",
                        "A proposed Work item expected result is invalid",
                        false,
                    )
                })?,
            })
        })
        .collect()
}

fn parse_dependencies(
    dependencies: Vec<ProposedDependency>,
) -> Result<Vec<WorkItemEdge>, astra_tools::ToolResult> {
    dependencies
        .into_iter()
        .map(|edge| {
            Ok(WorkItemEdge {
                predecessor_item_id: WorkItemId::parse(edge.predecessor_item_id).map_err(|_| {
                    work_plan_error(
                        "work_plan_arguments_invalid",
                        "A dependency predecessor identity is invalid",
                        false,
                    )
                })?,
                successor_item_id: WorkItemId::parse(edge.successor_item_id).map_err(|_| {
                    work_plan_error(
                        "work_plan_arguments_invalid",
                        "A dependency successor identity is invalid",
                        false,
                    )
                })?,
                kind: WorkItemEdgeKind::Dependency,
            })
        })
        .collect()
}

fn parse_revisions(
    revisions: Vec<ProposedWorkItemRevision>,
) -> Result<Vec<WorkItemRevisionChange>, astra_tools::ToolResult> {
    revisions
        .into_iter()
        .map(|item| {
            Ok(WorkItemRevisionChange::new(
                WorkItemId::parse(item.item_id).map_err(|_| {
                    work_plan_error(
                        "work_plan_arguments_invalid",
                        "A revised Work item identity is invalid",
                        false,
                    )
                })?,
                WorkItemRevision::new(item.expected_revision).map_err(|_| {
                    work_plan_error(
                        "work_plan_arguments_invalid",
                        "A revised Work item basis revision is invalid",
                        false,
                    )
                })?,
                match item.kind {
                    ProposedWorkItemKind::Milestone => WorkItemKind::Milestone,
                    ProposedWorkItemKind::Task => WorkItemKind::Task,
                },
                WorkItemText::parse(item.objective).map_err(|_| {
                    work_plan_error(
                        "work_plan_arguments_invalid",
                        "A revised Work item objective is invalid",
                        false,
                    )
                })?,
                WorkItemText::parse(item.expected_result).map_err(|_| {
                    work_plan_error(
                        "work_plan_arguments_invalid",
                        "A revised Work item expected result is invalid",
                        false,
                    )
                })?,
                match item.declaration_state {
                    ProposedWorkItemDeclarationState::Active => WorkItemDeclarationState::Active,
                    ProposedWorkItemDeclarationState::Superseded => {
                        WorkItemDeclarationState::Superseded
                    }
                    ProposedWorkItemDeclarationState::Cancelled => {
                        WorkItemDeclarationState::Cancelled
                    }
                },
            ))
        })
        .collect()
}

pub(super) async fn propose(
    executor: &RuntimeToolExecutor,
    args: &Value,
    invocation: ToolInvocationMetadata<'_>,
    cancel_token: Option<&CancellationToken>,
) -> astra_tools::ToolResult {
    if cancel_token.is_some_and(CancellationToken::is_cancelled) {
        return cancelled();
    }
    let mut args: ProposeWorkPlanArgs = match serde_json::from_value(args.clone()) {
        Ok(args) => args,
        Err(_) => {
            return work_plan_error(
                "work_plan_arguments_invalid",
                "propose_work_plan requires the exact typed argument contract",
                false,
            );
        }
    };
    if args.context_id.is_empty()
        || args.context_id.len() > 96
        || args.reason.trim().is_empty()
        || args.additions.len() + args.revisions.len() > 64
        || args.dependencies.len() + args.dependency_removals.len() > 256
        || (args.additions.is_empty()
            && args.revisions.is_empty()
            && args.dependencies.is_empty()
            && args.dependency_removals.is_empty())
    {
        return work_plan_error(
            "work_plan_arguments_invalid",
            "propose_work_plan arguments exceed the bounded planning contract",
            false,
        );
    }
    args.additions.sort_unstable_by(|left, right| {
        left.item_id
            .cmp(&right.item_id)
            .then_with(|| left.kind.as_str().cmp(right.kind.as_str()))
            .then_with(|| left.objective.cmp(&right.objective))
            .then_with(|| left.expected_result.cmp(&right.expected_result))
    });
    args.revisions.sort_unstable_by(|left, right| {
        left.item_id
            .cmp(&right.item_id)
            .then_with(|| left.expected_revision.cmp(&right.expected_revision))
            .then_with(|| left.kind.as_str().cmp(right.kind.as_str()))
            .then_with(|| left.objective.cmp(&right.objective))
            .then_with(|| left.expected_result.cmp(&right.expected_result))
            .then_with(|| {
                left.declaration_state
                    .as_str()
                    .cmp(right.declaration_state.as_str())
            })
    });
    let revised_bases = args
        .revisions
        .iter()
        .map(|revision| (revision.item_id.clone(), revision.expected_revision))
        .collect::<Vec<_>>();
    args.dependencies.sort_unstable_by(|left, right| {
        left.predecessor_item_id
            .cmp(&right.predecessor_item_id)
            .then_with(|| left.successor_item_id.cmp(&right.successor_item_id))
    });
    args.dependency_removals.sort_unstable_by(|left, right| {
        left.predecessor_item_id
            .cmp(&right.predecessor_item_id)
            .then_with(|| left.successor_item_id.cmp(&right.successor_item_id))
    });
    if invocation.admission_source.is_none() {
        return work_plan_rejection(
            "work_plan_admission_required",
            "Applying a Work plan change requires tool admission",
            false,
        );
    }
    let mutations = applied_mutations(&args);
    // The context is a precondition for the first commit. An exact retry
    // replays the graph revision even after the context has advanced.
    let canonical_arguments = match canonical_plan_identity_arguments(&args) {
        Ok(arguments) => arguments,
        Err(_) => {
            return work_plan_error(
                "work_planning_unavailable",
                "The typed plan proposal could not be encoded",
                true,
            );
        }
    };
    let resolved_binding = match executor.resolve_work_binding().await {
        Ok(binding) => binding,
        Err(error) => return error,
    };
    let Some(binding) = resolved_binding else {
        return work_plan_error(
            "work_plan_binding_required",
            "This session has no validated canonical Work binding",
            false,
        );
    };
    let (proposal_id, source_ref) =
        match invocation_identity(binding, invocation, &canonical_arguments) {
            Ok(identity) => identity,
            Err(()) => {
                return work_plan_error(
                    "work_plan_invocation_identity_required",
                    "propose_work_plan requires a complete trusted run/turn/tool-call identity",
                    false,
                );
            }
        };

    let read_receipt = || {
        binding.repository.load_applied_plan_patch(
            &binding.owner_id,
            &binding.work_id,
            &proposal_id,
            &source_ref,
        )
    };
    let existing = match read_receipt().await {
        Ok(existing) => existing,
        Err(error) => return map_repository_error(error),
    };
    if let Some(existing) = existing {
        let result = accepted_result(&proposal_id, &existing, mutations);
        return reconcile_retired_active_attempt(executor, &revised_bases, result);
    }

    if !astra_services::work::WorkPlanContext::is_context_id(&args.context_id) {
        return work_plan_rejection(
            "work_plan_arguments_invalid",
            "context_id must be the exact value returned by inspect_work_plan. Inspect with empty arguments, then use its context_id; Work and branch identities are not context identities.",
            false,
        );
    }
    let context = match load_context(binding).await {
        Ok(context) => context,
        Err(error) => return error,
    };
    if args.context_id != context.context_id()
        || context.basis().branch_goal_revision != context.basis().goal_revision
    {
        // A concurrent identical invocation can commit between the first
        // receipt read and the context read. Its receipt takes precedence.
        return match read_receipt().await {
            Ok(Some(receipt)) => reconcile_retired_active_attempt(
                executor,
                &revised_bases,
                accepted_result(&proposal_id, &receipt, mutations),
            ),
            Ok(None) => work_plan_context_stale_error(
                "The Work plan changed; inspect the current context before proposing again",
            ),
            Err(error) => map_repository_error(error),
        };
    }
    let additions = match parse_additions(args.additions) {
        Ok(additions) => additions,
        Err(error) => return error,
    };
    let revisions = match parse_revisions(args.revisions) {
        Ok(revisions) => revisions,
        Err(error) => return error,
    };
    let dependencies = match parse_dependencies(args.dependencies) {
        Ok(dependencies) => dependencies,
        Err(error) => return error,
    };
    let dependency_removals = match parse_dependencies(args.dependency_removals) {
        Ok(dependencies) => dependencies,
        Err(error) => return error,
    };
    let reason = match WorkChangeReason::parse(args.reason) {
        Ok(reason) => reason,
        Err(_) => {
            return work_plan_error(
                "work_plan_arguments_invalid",
                "A plan change reason is invalid",
                false,
            );
        }
    };
    let proposal = NewWorkPlanProposal {
        owner_id: binding.owner_id.clone(),
        work_id: binding.work_id.clone(),
        branch_id: binding.branch_id.clone(),
        proposal_id: proposal_id.clone(),
        expected_work_revision: context.basis().work_revision,
        expected_goal_revision: context.basis().goal_revision,
        expected_branch_revision: context.basis().branch_revision,
        expected_graph_revision: context.basis().graph_revision,
        additions,
        revisions,
        dependencies,
        dependency_removals,
        reason,
        source_kind: WorkProposalSourceKind::Model,
        source_ref,
    };
    let result = match binding.repository.apply_plan_patch(proposal).await {
        Ok(receipt) => accepted_result(&proposal_id, &receipt, mutations),
        Err(error) => map_repository_error(error),
    };
    reconcile_retired_active_attempt(executor, &revised_bases, result)
}

fn reconcile_retired_active_attempt(
    executor: &RuntimeToolExecutor,
    revised_bases: &[(String, i64)],
    mut result: astra_tools::ToolResult,
) -> astra_tools::ToolResult {
    let accepted = !result.is_error
        && serde_json::from_str::<Value>(&result.output)
            .ok()
            .and_then(|payload| {
                payload
                    .get("status")
                    .and_then(Value::as_str)
                    .map(str::to_string)
            })
            .as_deref()
            == Some("accepted");
    if !accepted {
        return result;
    }
    for (item_id, revision) in revised_bases {
        if let Err(error) = executor.retire_active_primary_work_attempt(item_id, *revision) {
            tracing::error!(%error, item_id, revision, "accepted Work revision could not retire local attempt projection");
        }
    }
    let active_attempt_present = executor.has_active_primary_work_attempt();
    let next_action = if active_attempt_present {
        "continue_active_work_item"
    } else {
        "call_run_next_work_item"
    };
    if let Ok(mut payload) = serde_json::from_str::<Value>(&result.output)
        && let Some(receipt) = payload.as_object_mut()
    {
        receipt.insert("next_action".into(), Value::String(next_action.into()));
        receipt.insert(
            "active_attempt_present".into(),
            Value::Bool(active_attempt_present),
        );
        result.output = payload.to_string();
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use astra_core::{MatrixOneSettings, SharedPool};
    use astra_services::ensure_core_schema;
    use astra_services::work::{
        InternalSessionId, OriginalIntentRef, WorkBranchId, WorkGenesis, WorkGenesisParts,
        WorkGoal, WorkId, WorkOwnerId,
    };
    use astra_tools::tool_engine::ToolInvocationAdmissionSource;
    use serde_json::json;
    use tempfile::TempDir;
    use uuid::Uuid;

    static TEST_POOL: tokio::sync::OnceCell<SharedPool> = tokio::sync::OnceCell::const_new();

    #[test]
    fn work_plan_basis_rejections_preserve_classification_and_nonexecution() {
        for (resource, expected_code, expected_retryable) in [
            (
                WorkProposalBasisResource::DependencyIdentity,
                "work_plan_proposal_invalid",
                false,
            ),
            (
                WorkProposalBasisResource::GraphRevision,
                "work_plan_context_stale",
                true,
            ),
            (
                WorkProposalBasisResource::BranchIdentity,
                "work_plan_binding_changed",
                false,
            ),
        ] {
            let result =
                map_repository_error(WorkRepositoryError::InvalidWorkProposalBasis { resource });
            assert!(result.is_error);
            let metadata = result.metadata.as_ref().expect("typed rejection metadata");
            assert_eq!(metadata["rejection_code"], expected_code);
            assert_eq!(metadata["execution_started"], false);
            assert_eq!(metadata["side_effects_maybe"], false);
            assert_eq!(metadata["retryable"], expected_retryable);
            assert_eq!(
                astra_services::session_journal::ToolCallDisposition::from_execution_metadata(
                    metadata.get("disposition"),
                    metadata.get("execution_started").and_then(Value::as_bool),
                    astra_tools::execution_outcome::outcome_is_unknown(Some(metadata)),
                    astra_services::session_journal::ToolCallDisposition::Executed,
                ),
                astra_services::session_journal::ToolCallDisposition::Rejected
            );
            assert!(matches!(
                crate::server::tool_invocation_runtime::terminal_outcome_from_result(&result),
                astra_turn_types::ToolInvocationTerminalOutcome::Rejected {
                    rejection_code: Some(code), retryable, ..
                } if code == expected_code && retryable == expected_retryable
            ));
        }
    }

    fn id(prefix: &str) -> String {
        format!("{prefix}-{}", Uuid::new_v4())
    }

    async fn setup_pool() -> SharedPool {
        let _ = dotenvy::dotenv();
        assert_eq!(
            std::env::var("ASTRA_TEST_DB_IT").as_deref(),
            Ok("1"),
            "set ASTRA_TEST_DB_IT=1 for the ignored Work planning integration test"
        );
        TEST_POOL
            .get_or_init(|| async {
                let settings = MatrixOneSettings::from_env();
                let catalog = std::env::var("ASTRA_DATABASE_BOOTSTRAP_CATALOG")
                    .unwrap_or_else(|_| "mysql".to_string());
                ensure_core_schema(&settings, &catalog)
                    .await
                    .expect("ensure canonical schema");
                SharedPool::new(&settings).await.expect("MatrixOne pool")
            })
            .await
            .clone()
    }

    fn invocation<'a>(call_id: &'a str) -> ToolInvocationMetadata<'a> {
        invocation_with_admission(call_id, Some(ToolInvocationAdmissionSource::Policy))
    }

    fn invocation_with_admission<'a>(
        call_id: &'a str,
        admission_source: Option<ToolInvocationAdmissionSource>,
    ) -> ToolInvocationMetadata<'a> {
        ToolInvocationMetadata {
            admission_deadline: None,
            observation_deadline: None,
            foreground_wait_epoch: None,
            run_id: Some("run-1"),
            turn_chain_id: Some("turn-1"),
            tool_call_id: Some(call_id),
            admission_source,
            expected_control_epoch: None,
            command_timeout_cap_ms: None,
            delegation_model_admission: None,
            executor_permission_mode: None,
        }
    }

    fn proposal_args(context_id: &str, item_id: &str) -> Value {
        json!({
            "context_id": context_id,
            "reason": format!("Add {item_id} to the executable plan"),
            "additions": [{
                "item_id": item_id,
                "kind": "task",
                "objective": format!("Implement {item_id}"),
                "expected_result": format!("{item_id} is deterministically verified")
            }],
            "revisions": [],
            "dependencies": [],
            "dependency_removals": []
        })
    }

    #[test]
    fn proposal_identity_excludes_only_the_optimistic_context_precondition() {
        let first: ProposeWorkPlanArgs =
            serde_json::from_value(proposal_args("context-1", "task-1")).expect("typed args");
        let mut advanced: ProposeWorkPlanArgs =
            serde_json::from_value(proposal_args("context-2", "task-1")).expect("typed args");
        assert_eq!(
            canonical_plan_identity_arguments(&first).expect("identity"),
            canonical_plan_identity_arguments(&advanced).expect("identity")
        );
        advanced.additions[0].expected_result = "Different verified result".to_string();
        assert_ne!(
            canonical_plan_identity_arguments(&first).expect("identity"),
            canonical_plan_identity_arguments(&advanced).expect("identity"),
            "typed mutation content remains part of retry identity"
        );
    }

    #[test]
    fn applied_mutation_receipt_reports_each_canonical_graph_change() {
        let item = |id: &str, revision: i64, declaration_state: &str| {
            json!({
                "item_id": id, "expected_revision": revision, "declaration_state": declaration_state,
                "kind": "task", "objective": "Update the task", "expected_result": "A reviewable result",
            })
        };
        let proposal: ProposeWorkPlanArgs = serde_json::from_value(json!({
            "context_id": "context", "reason": "Replace obsolete execution path",
            "additions": [{"item_id": "task-successor", "kind": "task",
                "objective": "Implement the successor", "expected_result": "Successor works"}],
            "revisions": [item("task-live", 1, "active"), item("task-old", 3, "cancelled")],
            "dependencies": [{"predecessor_item_id": "task-old", "successor_item_id": "task-successor"}],
            "dependency_removals": [{"predecessor_item_id": "task-live", "successor_item_id": "task-old"}],
        })).expect("typed patch");

        let expected = json!({
            "added_items": [{"item_id": "task-successor", "revision": 1}],
            "revised_items": [
                {
                    "item_id": "task-live",
                    "from_revision": 1,
                    "declaration_state": "active"
                },
                {
                    "item_id": "task-old",
                    "from_revision": 3,
                    "declaration_state": "cancelled"
                }
            ],
            "dependencies_added": [{
                "predecessor_item_id": "task-old",
                "successor_item_id": "task-successor",
                "kind": "dependency"
            }],
            "dependencies_removed": [{
                "predecessor_item_id": "task-live",
                "successor_item_id": "task-old",
                "kind": "dependency"
            }]
        });
        assert_eq!(applied_mutations(&proposal), expected);
        assert!(
            applied_mutations(&proposal)["revised_items"]
                .as_array()
                .expect("revised item receipt")
                .iter()
                .all(|item| item.get("to_revision").is_none()),
            "the target revision is allocated per shared item identity and is not proposal-local"
        );
    }

    #[test]
    fn repository_validation_preserves_actionable_plan_violation() {
        let result = map_repository_error(WorkRepositoryError::InvalidMutation {
            source: WorkDomainError::InvalidPlanProposal {
                violation: astra_services::work::WorkPlanProposalViolation::ConflictingItemChange,
            },
        });
        let payload: Value = serde_json::from_str(&result.output).unwrap();
        assert_eq!(payload["error"]["code"], "work_plan_proposal_invalid");
        assert_eq!(payload["error"]["retryable"], false);
        assert!(
            payload["error"]["message"]
                .as_str()
                .is_some_and(|message| message.contains("both additions and revisions")
                    && message.contains("remove its entry from revisions")
                    && message.contains("fresh item_id")
                    && message.contains("cancelled or superseded revision")),
            "{}",
            result.output
        );
    }

    #[test]
    fn accepted_revision_retires_matching_local_attempt_only() {
        let temp = TempDir::new().expect("temp workspace");
        let executor = RuntimeToolExecutor::new(
            temp.path().to_path_buf(),
            "owner".to_string(),
            "session".to_string(),
            None,
            None,
        );
        executor
            .install_active_primary_work_attempt(
                super::super::runtime_tool_executor::ActivePrimaryWorkAttempt {
                    attempt_id: "attempt-1".to_string(),
                    executor_run_id: "run-1".to_string(),
                    item_id: "task-2".to_string(),
                    item_revision: 1,
                    objective: "old task".to_string(),
                    expected_result: "old result".to_string(),
                },
            )
            .expect("install active attempt");

        let pending = astra_tools::ToolResult::text(json!({"status": "pending"}).to_string());
        let pending =
            reconcile_retired_active_attempt(&executor, &[("task-2".to_string(), 1)], pending);
        assert!(!pending.is_error);
        assert!(executor.has_active_primary_work_attempt());

        let accepted = astra_tools::ToolResult::text(json!({"status": "accepted"}).to_string());
        let accepted =
            reconcile_retired_active_attempt(&executor, &[("task-2".to_string(), 1)], accepted);
        assert!(!accepted.is_error);
        assert!(!executor.has_active_primary_work_attempt());
        let receipt: Value = serde_json::from_str(&accepted.output).expect("accepted receipt");
        assert_eq!(receipt["active_attempt_present"], false);
        assert_eq!(receipt["next_action"], "call_run_next_work_item");

        let retry = astra_tools::ToolResult::text(json!({"status": "accepted"}).to_string());
        let retry =
            reconcile_retired_active_attempt(&executor, &[("task-2".to_string(), 1)], retry);
        let retry_receipt: Value =
            serde_json::from_str(&retry.output).expect("idempotent retry receipt");
        assert_eq!(retry_receipt["active_attempt_present"], false);
        assert_eq!(retry_receipt["next_action"], "call_run_next_work_item");
    }

    #[test]
    fn accepted_plan_receipt_closes_the_execution_loop_without_guessing() {
        let temp = TempDir::new().expect("temp workspace");
        let executor = RuntimeToolExecutor::new(
            temp.path().to_path_buf(),
            "owner".to_string(),
            "session".to_string(),
            None,
            None,
        );
        executor
            .install_active_primary_work_attempt(
                super::super::runtime_tool_executor::ActivePrimaryWorkAttempt {
                    attempt_id: "attempt-1".to_string(),
                    executor_run_id: "run-1".to_string(),
                    item_id: "task-1".to_string(),
                    item_revision: 1,
                    objective: "current task".to_string(),
                    expected_result: "current result".to_string(),
                },
            )
            .expect("install active attempt");

        let accepted = astra_tools::ToolResult::text(json!({"status": "accepted"}).to_string());
        let accepted = reconcile_retired_active_attempt(&executor, &[], accepted);
        let receipt: Value = serde_json::from_str(&accepted.output).expect("accepted receipt");

        assert_eq!(receipt["active_attempt_present"], true);
        assert_eq!(receipt["next_action"], "continue_active_work_item");
    }

    #[tokio::test]
    async fn cancellation_wins_before_arguments_binding_or_persistence() {
        let temp = TempDir::new().expect("temp workspace");
        let executor = RuntimeToolExecutor::new(
            temp.path().to_path_buf(),
            "owner".to_string(),
            "session".to_string(),
            None,
            None,
        );
        let cancellation = CancellationToken::new();
        cancellation.cancel();

        for result in [
            inspect(&executor, &json!({"unknown": true}), Some(&cancellation)).await,
            propose(
                &executor,
                &Value::Null,
                ToolInvocationMetadata::default(),
                Some(&cancellation),
            )
            .await,
        ] {
            assert!(result.is_error);
            assert_eq!(
                serde_json::from_str::<Value>(&result.output).unwrap()["error"]["code"],
                "work_plan_cancelled"
            );
        }
        for args in [
            Value::Null,
            json!({"context_id":"context", "reason":"invalid empty mutation", "additions":[], "revisions":[], "dependencies":[], "dependency_removals":[]}),
        ] {
            let result = propose(&executor, &args, ToolInvocationMetadata::default(), None).await;
            assert!(result.is_error);
            assert_eq!(
                serde_json::from_str::<Value>(&result.output).unwrap()["error"]["code"],
                "work_plan_arguments_invalid"
            );
            assert!(executor.work_binding.get().is_none());
        }
    }

    #[tokio::test]
    #[ignore = "requires MatrixOne; run with ASTRA_TEST_DB_IT=1"]
    async fn typed_work_plan_tool_is_owner_bound_stale_safe_and_exactly_idempotent() {
        let pool = setup_pool().await;
        let owner = WorkOwnerId::parse(id("owner")).expect("owner");
        let other_owner = WorkOwnerId::parse(id("other-owner")).expect("other owner");
        let work = WorkId::parse(id("work")).expect("work");
        let branch = WorkBranchId::parse(id("branch")).expect("branch");
        let session = InternalSessionId::parse(id("session")).expect("session");
        crate::server::work_test_support::cleanup_work_owner(&pool, owner.as_str()).await;
        crate::server::work_test_support::cleanup_work_owner(&pool, other_owner.as_str()).await;
        let repository = astra_services::work::DatabaseWorkRepository::new(pool.clone());
        repository
            .create_genesis(
                WorkGenesis::new(WorkGenesisParts {
                    owner_id: owner.clone(),
                    work_id: work.clone(),
                    branch_id: branch.clone(),
                    session_id: session.clone(),
                    project_id: None,
                    original_intent_ref: OriginalIntentRef::parse(id("intent")).expect("intent"),
                    goal: WorkGoal::parse("Prove typed root-loop Work planning.").expect("goal"),
                })
                .expect("Work genesis"),
            )
            .await
            .expect("create Work genesis");

        let temp = TempDir::new().expect("temp workspace");
        let mut executor = RuntimeToolExecutor::new(
            temp.path().to_path_buf(),
            owner.as_str().to_string(),
            session.as_str().to_string(),
            None,
            None,
        )
        .with_capabilities(crate::capabilities::lifecycle_server_capabilities(
            true, false,
        ));
        assert!(!executor.supports_server_tool_name("inspect_work_plan"));
        let closed_pool = SharedPool::new(pool.settings())
            .await
            .expect("independent pool");
        closed_pool.close().await;
        executor.set_service_pool(closed_pool);
        for invalid in [
            work.as_str().to_string(),
            branch.as_str().to_string(),
            format!("work-plan-context:{}", "x".repeat(64)),
        ] {
            let result = inspect(&executor, &json!({"context_id":invalid}), None).await;
            assert!(result.is_error);
            assert_eq!(
                serde_json::from_str::<Value>(&result.output).unwrap()["error"]["code"],
                "work_plan_arguments_invalid",
                "invalid identity must not touch the closed store"
            );
            assert_eq!(
                result.metadata.as_ref().unwrap()["execution_started"],
                false
            );
        }

        let rejected = propose(&executor, &json!({"context_id":"context", "reason":"invalid empty mutation", "additions":[], "revisions":[], "dependencies":[], "dependency_removals":[]}), invocation("invalid-arguments"), None).await;
        assert!(rejected.is_error);
        assert_eq!(
            serde_json::from_str::<Value>(&rejected.output).unwrap()["error"]["code"],
            "work_plan_arguments_invalid"
        );
        assert!(
            executor.work_binding.get().is_none(),
            "invalid arguments must not install authority"
        );
        executor.set_service_pool(pool.clone());
        assert!(executor.work_binding.get().is_none());
        // A new executor represents the next turn or another Server. Two
        // concurrent explicit reads must recover the same persisted identity.
        let args = json!({});
        let (inspected, concurrent) = tokio::join!(
            inspect(&executor, &args, None),
            inspect(&executor, &args, None),
        );
        assert!(!concurrent.is_error, "concurrent restore: {concurrent:?}");
        assert!(executor.supports_server_tool_name("inspect_work_plan"));
        assert!(executor.supports_server_tool_name("propose_work_plan"));
        assert!(!inspected.is_error, "inspect failed: {inspected:?}");
        let inspected: Value = serde_json::from_str(&inspected.output).expect("context JSON");
        assert_eq!(inspected["observation"]["coherence"], "coherent");
        assert_eq!(
            inspected["observation"]["finding"]["fact_code"],
            "subject_unavailable"
        );
        assert_eq!(
            inspected["observation"]["as_of"]["work_revision"],
            inspected["basis"]["work_revision"]
        );
        assert!(
            inspected["observation"]["report_id"]
                .as_str()
                .expect("observation report identity")
                .starts_with("work-observation:")
        );
        assert_eq!(inspected["items"]["entries"][0]["item_id"], "root");
        assert_eq!(inspected["items"]["entries"][0]["kind"], "milestone");
        assert_eq!(inspected["execution_contract"]["executable_kind"], "task");
        assert_eq!(
            inspected["execution_contract"]["milestones_own_attempts"],
            false
        );
        assert_eq!(
            inspected["execution_contract"]["milestones_require_settlement"],
            false
        );
        for (index, invalid) in [
            work.as_str().to_string(),
            branch.as_str().to_string(),
            format!("work-plan-context:{}", "x".repeat(64)),
        ]
        .into_iter()
        .enumerate()
        {
            let invalid_context = propose(
                &executor,
                &proposal_args(&invalid, "wrong-context-task"),
                invocation(&format!("wrong-context-{index}")),
                None,
            )
            .await;
            assert!(invalid_context.is_error);
            assert_eq!(
                serde_json::from_str::<Value>(&invalid_context.output).unwrap()["error"]["code"],
                "work_plan_arguments_invalid",
                "a Work identity is not a stale context revision"
            );
            assert_eq!(
                invalid_context.metadata.as_ref().unwrap()["execution_started"],
                false
            );
        }
        let first_context_id = inspected["context_id"].as_str().expect("context id");
        let first_args = proposal_args(first_context_id, "task-first");
        let missing_identity = propose(
            &executor,
            &first_args,
            ToolInvocationMetadata {
                admission_source: Some(ToolInvocationAdmissionSource::Policy),
                ..ToolInvocationMetadata::default()
            },
            None,
        )
        .await;
        assert!(missing_identity.is_error);
        assert_eq!(
            serde_json::from_str::<Value>(&missing_identity.output).unwrap()["error"]["code"],
            "work_plan_invocation_identity_required"
        );
        let mut missing_edge = first_args.clone();
        missing_edge["dependency_removals"] = json!([{
            "predecessor_item_id": "root", "successor_item_id": "task-first"
        }]);
        let invalid = propose(
            &executor,
            &missing_edge,
            invocation("call-missing-edge"),
            None,
        )
        .await;
        assert!(matches!(
            crate::server::tool_invocation_runtime::terminal_outcome_from_result(&invalid),
            astra_turn_types::ToolInvocationTerminalOutcome::Rejected {
                rejection_code: Some(code), retryable: false, ..
            } if code == "work_plan_proposal_invalid"
        ));
        let proposal_count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM work_graph_revisions WHERE owner_id = ? AND work_id = ? AND patch_ref IS NOT NULL",
        )
        .bind(owner.as_str())
        .bind(work.as_str())
        .fetch_one(pool.get())
        .await
        .expect("proposal count before trusted invocation");
        assert_eq!(
            proposal_count, 0,
            "untrusted identity and invalid dependency must leave no residue"
        );
        let first = propose(&executor, &first_args, invocation("call-first"), None).await;
        assert!(!first.is_error, "first proposal failed: {first:?}");
        let first_output: Value = serde_json::from_str(&first.output).expect("accepted proposal");
        assert_eq!(first_output["status"], "accepted");
        let retry = propose(&executor, &first_args, invocation("call-first"), None).await;
        assert_eq!(retry.output, first.output, "exact retry must be stable");

        let advanced = inspect(&executor, &json!({}), None).await;
        let advanced: Value =
            serde_json::from_str(&advanced.output).expect("advanced context JSON");
        let replay_after_commit = propose(
            &executor,
            &proposal_args(
                advanced["context_id"]
                    .as_str()
                    .expect("advanced context id"),
                "task-first",
            ),
            invocation("call-first"),
            None,
        )
        .await;
        assert_eq!(
            replay_after_commit.output, first.output,
            "the graph revision receipt outlives the original context"
        );

        let changed_retry = propose(
            &executor,
            &proposal_args(first_context_id, "task-different"),
            invocation("call-first"),
            None,
        )
        .await;
        assert!(changed_retry.is_error);
        assert_eq!(
            serde_json::from_str::<Value>(&changed_retry.output).unwrap()["error"]["code"],
            "work_plan_invocation_conflict"
        );

        let stale = propose(
            &executor,
            &proposal_args(first_context_id, "task-stale"),
            invocation("call-stale"),
            None,
        )
        .await;
        assert!(stale.is_error);
        assert_eq!(
            serde_json::from_str::<Value>(&stale.output).unwrap()["error"]["code"],
            "work_plan_context_stale"
        );
        let proposal_count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM work_graph_revisions WHERE owner_id = ? AND work_id = ? AND patch_ref IS NOT NULL",
        )
        .bind(owner.as_str())
        .bind(work.as_str())
        .fetch_one(pool.get())
        .await
        .expect("proposal count after stale rejection");
        assert_eq!(
            proposal_count, 1,
            "stale input must leave no proposal residue"
        );

        let current = inspect(&executor, &json!({}), None).await;
        let current: Value = serde_json::from_str(&current.output).expect("current context JSON");
        let current_context_id = current["context_id"].as_str().expect("current context id");
        let needs_review_args = json!({
            "context_id": current_context_id,
            "reason": "Add a newly discovered prerequisite",
            "additions": [{
                "item_id": "task-needs-review",
                "kind": "task",
                "objective": "Insert a prerequisite before accepted work",
                "expected_result": "The accepted task is newly gated"
            }],
            "revisions": [],
            "dependencies": [{
                "predecessor_item_id": "task-needs-review",
                "successor_item_id": "task-first"
            }],
            "dependency_removals": []
        });
        let needs_review = propose(
            &executor,
            &needs_review_args,
            invocation_with_admission("call-needs-review", None),
            None,
        )
        .await;
        assert!(needs_review.is_error);
        let rejected: Value = serde_json::from_str(&needs_review.output).expect("admission error");
        assert_eq!(rejected["error"]["code"], "work_plan_admission_required");
        let unchanged = inspect(&executor, &json!({}), None).await;
        let unchanged: Value =
            serde_json::from_str(&unchanged.output).expect("unchanged context JSON");
        assert_eq!(unchanged["context_id"], current_context_id);

        let approved = propose(
            &executor,
            &needs_review_args,
            invocation_with_admission(
                "call-needs-review",
                Some(ToolInvocationAdmissionSource::ParentApproval),
            ),
            None,
        )
        .await;
        let approved: Value = serde_json::from_str(&approved.output).expect("approved outcome");
        assert_eq!(approved["status"], "accepted");
        let replan_basis = inspect(&executor, &json!({}), None).await;
        let replan_basis: Value = serde_json::from_str(&replan_basis.output).expect("replan basis");
        let replan_context_id = replan_basis["context_id"]
            .as_str()
            .expect("replan context id");
        let obsolete = replan_basis["items"]["entries"]
            .as_array()
            .expect("item entries")
            .iter()
            .find(|item| item["item_id"] == "task-needs-review")
            .expect("accepted prerequisite");
        let replan_args = json!({
            "context_id": replan_context_id,
            "reason": "New evidence makes the prerequisite obsolete",
            "additions": [],
            "revisions": [{
                "item_id": "task-needs-review",
                "expected_revision": obsolete["revision"],
                "kind": obsolete["kind"],
                "objective": obsolete["objective"],
                "expected_result": obsolete["expected_result"],
                "declaration_state": "cancelled"
            }],
            "dependencies": [],
            "dependency_removals": [{
                "predecessor_item_id": "task-needs-review",
                "successor_item_id": "task-first"
            }]
        });
        let unadmitted_replan = propose(
            &executor,
            &replan_args,
            invocation_with_admission("call-replan", None),
            None,
        )
        .await;
        assert!(unadmitted_replan.is_error);
        let rejection: Value =
            serde_json::from_str(&unadmitted_replan.output).expect("admission error");
        assert_eq!(rejection["error"]["code"], "work_plan_admission_required");
        let unchanged_after_replan = inspect(&executor, &json!({}), None).await;
        let unchanged_after_replan: Value = serde_json::from_str(&unchanged_after_replan.output)
            .expect("unchanged context after unadmitted replan");
        assert_eq!(unchanged_after_replan["context_id"], replan_context_id);

        let accepted_replan = propose(
            &executor,
            &replan_args,
            invocation_with_admission(
                "call-replan",
                Some(ToolInvocationAdmissionSource::ParentApproval),
            ),
            None,
        )
        .await;
        let accepted_replan: Value =
            serde_json::from_str(&accepted_replan.output).expect("accepted replan");
        assert_eq!(accepted_replan["status"], "accepted");
        let result_graph_revision = accepted_replan["result_graph_revision"]
            .as_i64()
            .expect("accepted replan graph revision");
        let replanned = inspect(&executor, &json!({}), None).await;
        let replanned: Value = serde_json::from_str(&replanned.output).expect("replanned context");
        assert_eq!(replanned["basis"]["graph_revision"], result_graph_revision);
        let obsolete = replanned["items"]["entries"]
            .as_array()
            .expect("replanned items")
            .iter()
            .find(|item| item["item_id"] == "task-needs-review")
            .expect("revised prerequisite");
        assert_eq!(obsolete["revision"], result_graph_revision);
        assert_eq!(obsolete["declaration_state"], "cancelled");
        assert!(
            replanned["dependencies"]["entries"]
                .as_array()
                .expect("dependencies")
                .iter()
                .all(|edge| edge["predecessor_item_id"] != "task-needs-review")
        );

        let concurrent_basis = inspect(&executor, &json!({}), None).await;
        let concurrent_basis: Value =
            serde_json::from_str(&concurrent_basis.output).expect("concurrent basis");
        let concurrent_context_id = concurrent_basis["context_id"]
            .as_str()
            .expect("concurrent context id");
        let concurrent_args = proposal_args(concurrent_context_id, "task-concurrent");
        let (left, right) = tokio::join!(
            propose(
                &executor,
                &concurrent_args,
                invocation("call-concurrent"),
                None
            ),
            propose(
                &executor,
                &concurrent_args,
                invocation("call-concurrent"),
                None
            )
        );
        assert!(!left.is_error, "left concurrent proposal: {left:?}");
        assert!(!right.is_error, "right concurrent proposal: {right:?}");
        assert_eq!(left.output, right.output);
        let proposal_count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM work_graph_revisions WHERE owner_id = ? AND work_id = ? AND patch_ref IS NOT NULL",
        )
        .bind(owner.as_str())
        .bind(work.as_str())
        .fetch_one(pool.get())
        .await
        .expect("proposal count after concurrent retry");
        assert_eq!(
            proposal_count, 4,
            "each admitted logical invocation commits one graph revision"
        );

        let stale_page = inspect(
            &executor,
            &json!({"context_id": current_context_id, "item_offset": 0}),
            None,
        )
        .await;
        assert!(stale_page.is_error);
        assert_eq!(
            serde_json::from_str::<Value>(&stale_page.output).unwrap()["error"]["code"],
            "work_plan_context_stale"
        );

        let paging_basis = inspect(&executor, &json!({}), None).await;
        let paging_basis: Value = serde_json::from_str(&paging_basis.output).expect("paging basis");
        let paging_context_id = paging_basis["context_id"]
            .as_str()
            .expect("paging context id");
        let page_additions = (0..6)
            .map(|index| {
                json!({
                    "item_id": format!("task-page-{index}"),
                    "kind": "task",
                    "objective": format!("Implement page task {index}"),
                    "expected_result": format!("Page task {index} is verified")
                })
            })
            .collect::<Vec<_>>();
        let page_expansion = propose(
            &executor,
            &json!({
                "context_id": paging_context_id,
                "reason": "Expand the next bounded planning window",
                "additions": page_additions,
                "revisions": [],
                "dependencies": [],
                "dependency_removals": []
            }),
            invocation("call-page-expansion"),
            None,
        )
        .await;
        assert!(
            !page_expansion.is_error,
            "page expansion: {page_expansion:?}"
        );

        let first_page = inspect(&executor, &json!({}), None).await;
        assert!(
            first_page.output.len() <= INSPECT_WORK_PLAN_MAX_OUTPUT_BYTES,
            "model-facing inspection must have a hard payload bound"
        );
        let first_page: Value = serde_json::from_str(&first_page.output).expect("first page");
        assert_eq!(
            first_page["items"]["entries"]
                .as_array()
                .expect("item entries")
                .len(),
            INSPECT_WORK_PLAN_ITEM_PAGE_SIZE
        );
        assert_eq!(first_page["items"]["next_offset"], 8);
        let page_context_id = first_page["context_id"].as_str().expect("page context id");
        let final_page = inspect(
            &executor,
            &json!({"context_id": page_context_id, "item_offset": 8}),
            None,
        )
        .await;
        let final_page: Value = serde_json::from_str(&final_page.output).expect("final page");
        assert_eq!(
            final_page["items"]["entries"]
                .as_array()
                .expect("final item entries")
                .len(),
            2
        );
        assert!(final_page["items"]["next_offset"].is_null());

        // One production owner may have many live conversations. Session
        // identity, not merely owner identity, must select the canonical
        // branch, and concurrent reads must never accept another session's
        // revision token.
        let second_work = WorkId::parse(id("work-second")).expect("second work");
        let second_branch = WorkBranchId::parse(id("branch-second")).expect("second branch");
        let second_session =
            InternalSessionId::parse(id("session-second")).expect("second session");
        repository
            .create_genesis(
                WorkGenesis::new(WorkGenesisParts {
                    owner_id: owner.clone(),
                    work_id: second_work.clone(),
                    branch_id: second_branch.clone(),
                    session_id: second_session.clone(),
                    project_id: None,
                    original_intent_ref: OriginalIntentRef::parse(id("intent-second"))
                        .expect("second intent"),
                    goal: WorkGoal::parse("Keep a second session isolated.").expect("second goal"),
                })
                .expect("second Work genesis"),
            )
            .await
            .expect("create second Work genesis");
        let mut second_executor = RuntimeToolExecutor::new(
            temp.path().to_path_buf(),
            owner.as_str().to_string(),
            second_session.as_str().to_string(),
            None,
            None,
        );
        second_executor.set_service_pool(pool.clone());
        assert!(second_executor.work_binding.get().is_none());
        let first_session_args = json!({});
        let second_session_args = json!({});
        let (first_session_read, second_session_read) = tokio::join!(
            inspect(&executor, &first_session_args, None),
            inspect(&second_executor, &second_session_args, None),
        );
        assert!(!first_session_read.is_error);
        assert!(!second_session_read.is_error);
        let second_session_read: Value =
            serde_json::from_str(&second_session_read.output).expect("second session context");
        assert_ne!(second_session_read["context_id"], page_context_id);
        let cross_session = inspect(
            &second_executor,
            &json!({"context_id": page_context_id}),
            None,
        )
        .await;
        assert!(cross_session.is_error);
        assert_eq!(
            serde_json::from_str::<Value>(&cross_session.output).unwrap()["error"]["code"],
            "work_plan_context_stale"
        );

        let mut wrong_owner_executor = RuntimeToolExecutor::new(
            temp.path().to_path_buf(),
            other_owner.as_str().to_string(),
            session.as_str().to_string(),
            None,
            None,
        );
        wrong_owner_executor.set_work_binding(WorkRuntimeBinding::new(
            pool.clone(),
            other_owner.clone(),
            session,
            work,
            branch,
        ));
        let isolated = inspect(&wrong_owner_executor, &json!({}), None).await;
        assert!(isolated.is_error, "cross-owner context must not be visible");
        assert_eq!(
            serde_json::from_str::<Value>(&isolated.output).unwrap()["error"]["code"],
            "work_plan_binding_not_found"
        );

        crate::server::work_test_support::cleanup_work_owner(&pool, owner.as_str()).await;
        crate::server::work_test_support::cleanup_work_owner(&pool, other_owner.as_str()).await;
    }
}
