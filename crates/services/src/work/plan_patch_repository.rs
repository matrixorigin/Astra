use super::repository::{
    DatabaseWorkRepository, WorkProposalBasisResource, WorkRepositoryError, canonical_json,
    content_hash, invalid_mutation,
};
use super::{
    AppliedWorkPlanPatch, GraphRevision, NewWorkPlanProposal, WorkBranchRevision, WorkChangeRef,
    WorkContentHash, WorkGraphChange, WorkGraphItemChange, WorkId, WorkOwnerId, WorkProposalId,
};
use sqlx::{Executor, MySql, Row, query};
use std::collections::{BTreeMap, BTreeSet};

pub(super) async fn load_applied_plan_patch(
    executor: impl Executor<'_, Database = MySql>,
    owner_id: &WorkOwnerId,
    work_id: &WorkId,
    proposal_id: &WorkProposalId,
    source_ref: &WorkChangeRef,
) -> Result<Option<AppliedWorkPlanPatch>, WorkRepositoryError> {
    let row = query(
        "SELECT revision, result_branch_revision, patch_hash
         FROM work_graph_revisions
         WHERE owner_id = ? AND work_id = ? AND patch_ref = ?
         ORDER BY revision LIMIT 1",
    )
    .bind(owner_id.as_str())
    .bind(work_id.as_str())
    .bind(proposal_id.as_str())
    .fetch_optional(executor)
    .await
    .map_err(|source| WorkRepositoryError::persistence("read applied Work plan patch", source))?;
    let Some(row) = row else {
        return Ok(None);
    };
    let map_row = |source| WorkRepositoryError::corrupt("Work plan receipt", source);
    let patch_hash: String = row.try_get("patch_hash").map_err(map_row)?;
    if patch_hash != content_hash(source_ref.as_str()) {
        return Err(WorkRepositoryError::InvalidWorkProposalBasis {
            resource: WorkProposalBasisResource::ProposalPayloadHash,
        });
    }
    Ok(Some(AppliedWorkPlanPatch {
        graph_revision: GraphRevision::new(row.try_get("revision").map_err(map_row)?)
            .map_err(invalid_mutation)?,
        branch_revision: WorkBranchRevision::new(
            row.try_get("result_branch_revision").map_err(map_row)?,
        )
        .map_err(invalid_mutation)?,
        payload_hash: WorkContentHash::parse(patch_hash).map_err(|message| {
            WorkRepositoryError::corrupt("Work plan receipt", std::io::Error::other(message))
        })?,
    }))
}

async fn lock_work_basis(
    transaction: &mut sqlx::Transaction<'_, MySql>,
    proposal: &NewWorkPlanProposal,
) -> Result<sqlx::mysql::MySqlRow, WorkRepositoryError> {
    query(
        "SELECT w.work_revision, w.current_goal_revision,
                w.last_graph_revision,
                CASE WHEN w.archived_at IS NULL THEN 0 ELSE 1 END AS work_archived
         FROM works w
         WHERE w.owner_id = ? AND w.work_id = ? LIMIT 1 FOR UPDATE",
    )
    .bind(proposal.owner_id.as_str())
    .bind(proposal.work_id.as_str())
    .fetch_optional(&mut **transaction)
    .await
    .map_err(|source| WorkRepositoryError::persistence("lock proposal Work basis", source))?
    .ok_or(WorkRepositoryError::NotFound)
}

fn validate_work_basis(
    row: &sqlx::mysql::MySqlRow,
    proposal: &NewWorkPlanProposal,
) -> Result<GraphRevision, WorkRepositoryError> {
    let integer = |field: &'static str| {
        row.try_get::<i64, _>(field)
            .map_err(|source| WorkRepositoryError::corrupt("plan proposal Work basis", source))
    };
    if integer("work_archived")? != 0 {
        return Err(WorkRepositoryError::Archived);
    }
    for (matches, resource) in [
        (
            integer("work_revision")? == proposal.expected_work_revision.get(),
            WorkProposalBasisResource::WorkRevision,
        ),
        (
            integer("current_goal_revision")? == proposal.expected_goal_revision.get(),
            WorkProposalBasisResource::GoalRevision,
        ),
    ] {
        if !matches {
            return Err(WorkRepositoryError::InvalidWorkProposalBasis { resource });
        }
    }
    let current = GraphRevision::new(integer("last_graph_revision")?)
        .map_err(|source| WorkRepositoryError::corrupt("Work graph revision", source))?;
    current.checked_next().map_err(invalid_mutation)
}

async fn lock_branch_basis(
    transaction: &mut sqlx::Transaction<'_, MySql>,
    proposal: &NewWorkPlanProposal,
) -> Result<sqlx::mysql::MySqlRow, WorkRepositoryError> {
    query(
        "SELECT b.branch_revision, b.goal_revision_ref,
                b.current_graph_revision,
                CASE WHEN b.archived_at IS NULL THEN 0 ELSE 1 END AS branch_archived,
                b.deletion_operation_id,
                gr.item_revision_manifest_json, gr.item_count,
                gr.edge_manifest_json, gr.edge_count, gr.manifest_hash
         FROM work_branches b
         LEFT JOIN work_graph_revisions gr
           ON gr.owner_id = b.owner_id AND gr.work_id = b.work_id
          AND gr.revision = b.current_graph_revision
         WHERE b.owner_id = ? AND b.work_id = ? AND b.branch_id = ? LIMIT 1 FOR UPDATE",
    )
    .bind(proposal.owner_id.as_str())
    .bind(proposal.work_id.as_str())
    .bind(proposal.branch_id.as_str())
    .fetch_optional(&mut **transaction)
    .await
    .map_err(|source| WorkRepositoryError::persistence("lock proposal graph basis", source))?
    .ok_or(WorkRepositoryError::NotFound)
}

fn prepare_graph_change(
    row: &sqlx::mysql::MySqlRow,
    proposal: &NewWorkPlanProposal,
) -> Result<WorkGraphChange, WorkRepositoryError> {
    let integer = |field: &'static str| {
        row.try_get::<i64, _>(field)
            .map_err(|source| WorkRepositoryError::corrupt("plan proposal branch basis", source))
    };
    if integer("branch_archived")? != 0 {
        return Err(WorkRepositoryError::Archived);
    }
    if row
        .try_get::<Option<String>, _>("deletion_operation_id")
        .map_err(|source| WorkRepositoryError::corrupt("Work branch", source))?
        .is_some()
    {
        return Err(WorkRepositoryError::BranchDeleting);
    }
    for (matches, resource) in [
        (
            integer("branch_revision")? == proposal.expected_branch_revision.get(),
            WorkProposalBasisResource::BranchRevision,
        ),
        (
            integer("goal_revision_ref")? == proposal.expected_goal_revision.get(),
            WorkProposalBasisResource::BranchGoalRevision,
        ),
        (
            integer("current_graph_revision")? == proposal.expected_graph_revision.get(),
            WorkProposalBasisResource::GraphRevision,
        ),
    ] {
        if !matches {
            return Err(WorkRepositoryError::InvalidWorkProposalBasis { resource });
        }
    }
    let current = super::graph_repository::decode_persisted_graph(
        &row.try_get::<String, _>("item_revision_manifest_json")
            .map_err(|source| WorkRepositoryError::corrupt("Work graph", source))?,
        row.try_get("item_count")
            .map_err(|source| WorkRepositoryError::corrupt("Work graph", source))?,
        &row.try_get::<String, _>("edge_manifest_json")
            .map_err(|source| WorkRepositoryError::corrupt("Work graph", source))?,
        row.try_get("edge_count")
            .map_err(|source| WorkRepositoryError::corrupt("Work graph", source))?,
    )?;
    super::graph_repository::validate_persisted_graph_hash(
        &current,
        &row.try_get::<String, _>("manifest_hash")
            .map_err(|source| WorkRepositoryError::corrupt("Work graph", source))?,
    )?;
    let mut current_items = current
        .item_refs
        .into_iter()
        .map(|reference| (reference.item_id.clone(), reference))
        .collect::<BTreeMap<_, _>>();
    let mut revised = BTreeMap::new();
    for revision in &proposal.revisions {
        if current_items.get(&revision.item_id) != Some(&revision.expected_ref()) {
            return Err(WorkRepositoryError::InvalidWorkProposalBasis {
                resource: WorkProposalBasisResource::WorkItemRevision,
            });
        }
        current_items.remove(&revision.item_id);
        revised.insert(revision.item_id.clone(), revision.clone());
    }
    let mut items = current_items
        .into_values()
        .map(WorkGraphItemChange::Existing)
        .collect::<Vec<_>>();
    items.extend(revised.into_values().map(WorkGraphItemChange::Revised));
    items.extend(
        proposal
            .additions
            .iter()
            .cloned()
            .map(WorkGraphItemChange::New),
    );
    let mut edges = current.edges.into_iter().collect::<BTreeSet<_>>();
    for removal in &proposal.dependency_removals {
        if !edges.remove(removal) {
            return Err(WorkRepositoryError::InvalidWorkProposalBasis {
                resource: WorkProposalBasisResource::DependencyIdentity,
            });
        }
    }
    for addition in &proposal.dependencies {
        if !edges.insert(addition.clone()) {
            return Err(WorkRepositoryError::InvalidWorkProposalBasis {
                resource: WorkProposalBasisResource::DependencyIdentity,
            });
        }
    }
    Ok(WorkGraphChange {
        owner_id: proposal.owner_id.clone(),
        work_id: proposal.work_id.clone(),
        branch_id: proposal.branch_id.clone(),
        expected_branch_revision: proposal.expected_branch_revision,
        expected_graph_revision: proposal.expected_graph_revision,
        items,
        edges: edges.into_iter().collect(),
        source_ref: WorkChangeRef::parse(proposal.proposal_id.as_str())
            .map_err(invalid_mutation)?,
        reason: Some(proposal.reason.clone()),
    })
}

/// An admitted tool invocation applies its patch and records its exact receipt
/// in the graph revision transaction.
pub(super) async fn apply_plan_patch(
    repository: &DatabaseWorkRepository,
    proposal: NewWorkPlanProposal,
) -> Result<AppliedWorkPlanPatch, WorkRepositoryError> {
    let proposal = proposal.canonicalized().map_err(invalid_mutation)?;
    if canonical_json("Work plan patch", &proposal)?.len() > 1024 * 1024 {
        return Err(invalid_mutation(
            super::WorkDomainError::InvalidPlanProposal {
                violation: super::WorkPlanProposalViolation::PayloadTooLarge,
            },
        ));
    }

    let mut transaction = repository
        .pool
        .get()
        .begin()
        .await
        .map_err(|source| WorkRepositoryError::persistence("begin Work plan patch", source))?;
    let work_basis = lock_work_basis(&mut transaction, &proposal).await?;
    // The Work lock serializes the replay lookup with the graph insert.
    if let Some(receipt) = load_applied_plan_patch(
        &mut *transaction,
        &proposal.owner_id,
        &proposal.work_id,
        &proposal.proposal_id,
        &proposal.source_ref,
    )
    .await?
    {
        transaction.commit().await.map_err(|source| {
            WorkRepositoryError::persistence("release Work plan replay lock", source)
        })?;
        return Ok(receipt);
    }
    let graph_revision = validate_work_basis(&work_basis, &proposal)?;
    let branch_basis = lock_branch_basis(&mut transaction, &proposal).await?;
    let change = prepare_graph_change(&branch_basis, &proposal)?;
    let prepared = super::graph_repository::prepare_graph_change(change, graph_revision)?;
    let patch_hash = content_hash(proposal.source_ref.as_str());
    let branch = super::graph_repository::apply_prepared_graph_change(
        &mut transaction,
        &prepared,
        proposal.source_kind.as_str(),
        proposal.proposal_id.as_str(),
        Some(&patch_hash),
    )
    .await?;
    super::graph_repository::retire_revised_item_attempts(&mut transaction, &prepared).await?;
    transaction
        .commit()
        .await
        .map_err(|source| WorkRepositoryError::persistence("commit Work plan patch", source))?;
    Ok(AppliedWorkPlanPatch {
        graph_revision,
        branch_revision: branch.parts().branch_revision,
        payload_hash: WorkContentHash::parse(patch_hash).expect("generated sha256"),
    })
}
