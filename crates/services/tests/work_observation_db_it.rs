mod common;

use astra_services::work::{
    AcceptanceDecisionId, AcceptanceGapReason, AcceptedCriterionGap, DatabaseWorkRepository,
    GoalRevision, GraphRevision, NewWorkAcceptanceDecision, NewWorkItem, ObservationScope,
    RevisionAlignment, WorkBranchId, WorkBranchRevision, WorkBranchSubjectChange, WorkChangeReason,
    WorkChangeRef, WorkContentHash, WorkDeliveryStatus, WorkGenesis, WorkId, WorkItemAttemptId,
    WorkItemEdge, WorkItemEdgeKind, WorkItemId, WorkItemKind, WorkItemRevision,
    WorkItemRevisionRef, WorkItemText, WorkObservationQuery,
    WorkObservationSatisfactionEvidenceRef, WorkOwnerId, WorkRepository, WorkRepositoryError,
    WorkRetentionState, WorkRevision, WorkSubjectRef,
};

fn hash(byte: char) -> WorkContentHash {
    WorkContentHash::parse(format!("sha256:{}", byte.to_string().repeat(64))).expect("hash")
}

fn genesis(owner_id: &str, work_id: &str, branch_id: &str) -> WorkGenesis {
    common::work_genesis(
        owner_id,
        work_id,
        branch_id,
        &common::id("session"),
        &common::id("intent"),
        "Ship a causally coherent Work observation.",
    )
}

fn observation(owner_id: &str, work_id: &str) -> WorkObservationQuery {
    WorkObservationQuery {
        owner_id: WorkOwnerId::parse(owner_id).expect("owner"),
        work_id: WorkId::parse(work_id).expect("work"),
    }
}

fn new_item(item_id: &str, kind: WorkItemKind) -> NewWorkItem {
    NewWorkItem {
        item_id: WorkItemId::parse(item_id).expect("item"),
        kind,
        objective: WorkItemText::parse(format!("Complete {item_id}")).expect("objective"),
        expected_result: WorkItemText::parse(format!("{item_id} is verified"))
            .expect("expected result"),
    }
}

#[tokio::test]
#[ignore = "requires MatrixOne; run with ASTRA_TEST_DB_IT=1"]
async fn declared_work_observation_is_bounded_content_addressed_and_owner_scoped() {
    let pool = common::setup_pool().await;
    let repository = DatabaseWorkRepository::new(pool.clone());
    let owner_id = common::id("owner");
    let other_owner_id = common::id("other-owner");
    let work_id = common::id("work");
    let branch_id = common::id("branch");
    let first_item = common::id("milestone");
    let second_item = common::id("task");
    repository
        .create_genesis(genesis(&owner_id, &work_id, &branch_id))
        .await
        .expect("genesis");

    let plan = astra_services::work::NewWorkPlanProposal {
        owner_id: WorkOwnerId::parse(&owner_id).expect("owner"),
        work_id: WorkId::parse(&work_id).expect("work"),
        branch_id: WorkBranchId::parse(&branch_id).expect("branch"),
        expected_branch_revision: WorkBranchRevision::INITIAL,
        expected_graph_revision: GraphRevision::INITIAL,
        additions: vec![
            new_item(&second_item, WorkItemKind::Task),
            new_item(&first_item, WorkItemKind::Milestone),
        ],
        dependencies: vec![WorkItemEdge {
            predecessor_item_id: WorkItemId::parse(&first_item).expect("predecessor"),
            successor_item_id: WorkItemId::parse(&second_item).expect("successor"),
            kind: WorkItemEdgeKind::Dependency,
        }],
        expected_work_revision: WorkRevision::INITIAL,
        expected_goal_revision: GoalRevision::INITIAL,
        proposal_id: astra_services::work::WorkProposalId::parse(common::id("graph-proposal"))
            .expect("proposal"),
        source_kind: astra_services::work::WorkProposalSourceKind::Model,
        revisions: Vec::new(),
        dependency_removals: Vec::new(),
        source_ref: WorkChangeRef::parse(common::id("graph-event")).expect("source"),
        reason: WorkChangeReason::parse("Declared the first ready frontier.").expect("reason"),
    };

    repository
        .apply_plan_patch(plan.clone())
        .await
        .expect("accept graph proposal");
    let first = repository
        .observe_declared_work(observation(&owner_id, &work_id))
        .await
        .expect("observe Work");
    let repeated = repository
        .observe_declared_work(observation(&owner_id, &work_id))
        .await
        .expect("repeat observation");
    assert_eq!(
        first, repeated,
        "wall clock must not perturb report identity"
    );
    assert_eq!(first.scope(), ObservationScope::DeclaredWork);
    assert_eq!(first.source_revisions().len(), 5);
    assert!(first.coverage_gaps().is_empty());
    assert_eq!(first.overview().work_revision.get(), 1);
    assert_eq!(first.overview().goal.revision.get(), 1);
    assert_eq!(first.overview().graph.revision.get(), 2);
    assert_eq!(first.overview().graph.item_count, 3);
    assert_eq!(first.overview().graph.edge_count, 1);
    assert_eq!(
        first.overview().delivery_branch.goal_alignment,
        RevisionAlignment::Current
    );
    assert_eq!(
        first.overview().delivery.status,
        WorkDeliveryStatus::SubjectUnavailable
    );
    assert_eq!(first.overview().retention_state, WorkRetentionState::Active);
    let wire = serde_json::to_vec(&first).expect("serialize report");
    assert!(wire.len() < 64 * 1024);
    let value: serde_json::Value = serde_json::from_slice(&wire).expect("report JSON");
    assert!(
        value["overview"]["delivery_branch"]
            .get("session_id")
            .is_none()
    );

    assert!(matches!(
        repository
            .observe_declared_work(observation(&other_owner_id, &work_id))
            .await,
        Err(WorkRepositoryError::NotFound)
    ));

    common::cleanup_work_owner(&pool, &owner_id).await;
    common::cleanup_work_owner(&pool, &other_owner_id).await;
}

#[tokio::test]
#[ignore = "requires MatrixOne; run with ASTRA_TEST_DB_IT=1"]
async fn invalid_goal_fails_closed_instead_of_fabricating_partial_facts() {
    let pool = common::setup_pool().await;
    let repository = DatabaseWorkRepository::new(pool.clone());
    let owner_id = common::id("owner");
    let work_id = common::id("work");
    let branch_id = common::id("branch");
    repository
        .create_genesis(genesis(&owner_id, &work_id, &branch_id))
        .await
        .expect("genesis");
    sqlx::query("UPDATE works SET goal_text = '' WHERE owner_id = ? AND work_id = ?")
        .bind(&owner_id)
        .bind(&work_id)
        .execute(pool.get())
        .await
        .expect("corrupt the Work goal");

    assert!(matches!(
        repository
            .observe_declared_work(observation(&owner_id, &work_id))
            .await,
        Err(WorkRepositoryError::Corrupt { .. })
    ));

    common::cleanup_work_owner(&pool, &owner_id).await;
}
