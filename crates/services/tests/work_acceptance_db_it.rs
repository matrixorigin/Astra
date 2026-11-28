mod common;

use astra_services::work::{
    AcceptanceDecisionId, AcceptanceGapReason, AcceptedCriterionGap, CheckCoverage,
    CheckCoverageGap, CheckEvidenceRef, CheckOutcome, CheckRunId, CheckVerifierKind,
    CriterionCommand, CriterionDefinition, CriterionId, CriterionRevision, CriterionRevisionRef,
    CriterionSetRevision, DatabaseWorkRepository, GoalRevision, GraphRevision,
    NewWorkAcceptanceDecision, NewWorkCheckRun, WorkBranchBasisChange, WorkBranchId,
    WorkBranchRevision, WorkBranchSubjectChange, WorkChangeRef, WorkContentHash, WorkGenesis,
    WorkId, WorkItemAttemptId, WorkItemId, WorkItemRevision, WorkItemRevisionRef, WorkOwnerId,
    WorkRepository, WorkRepositoryError, WorkRevision, WorkSubjectRef,
};
use sqlx::Row;

fn hash(byte: char) -> WorkContentHash {
    WorkContentHash::parse(format!("sha256:{}", byte.to_string().repeat(64))).expect("hash")
}

fn attempt_id(branch_id: &str) -> String {
    format!("run-{branch_id}")
}

fn genesis(owner_id: &str, work_id: &str, branch_id: &str) -> WorkGenesis {
    common::work_genesis(
        owner_id,
        work_id,
        branch_id,
        &common::id("session"),
        &common::id("intent"),
        "Deliver with an explicit evidence-gap decision.",
    )
}

fn criterion_ref(criterion_id: &str) -> CriterionRevisionRef {
    CriterionRevisionRef {
        criterion_id: CriterionId::parse(criterion_id).expect("criterion"),
        revision: CriterionRevision::INITIAL,
    }
}

async fn accept_criteria(
    repository: &DatabaseWorkRepository,
    owner_id: &str,
    work_id: &str,
    branch_id: &str,
    criterion_ids: &[String],
) {
    let proposed = repository
        .propose_criteria(astra_services::work::NewWorkCriteriaProposal {
            owner_id: WorkOwnerId::parse(owner_id).expect("owner"),
            work_id: WorkId::parse(work_id).expect("work"),
            branch_id: WorkBranchId::parse(branch_id).expect("branch"),
            proposal_id: astra_services::work::WorkProposalId::parse(common::id(
                "criteria-proposal",
            ))
            .expect("proposal"),
            expected_goal_revision: GoalRevision::INITIAL,
            expected_branch_revision: WorkBranchRevision::INITIAL,
            expected_graph_revision: GraphRevision::INITIAL,
            expected_work_revision: WorkRevision::INITIAL,
            expected_criteria_set_revision: CriterionSetRevision::INITIAL,
            members: criterion_ids
                .iter()
                .map(
                    |criterion_id| astra_services::work::WorkCriteriaProposalMember::New {
                        criterion_id: CriterionId::parse(criterion_id).expect("criterion"),
                        definition: CriterionDefinition::TestCheck {
                            statement: astra_services::work::CriterionStatement::parse(format!(
                                "Verifier {criterion_id} covers its declared target."
                            ))
                            .expect("statement"),
                            command: CriterionCommand::parse(format!("verify {criterion_id}"))
                                .expect("command"),
                        },
                    },
                )
                .collect(),
            source_ref: WorkChangeRef::parse(common::id("criteria-source")).expect("source"),
            source_kind: astra_services::work::WorkProposalSourceKind::Model,
        })
        .await
        .expect("propose criteria");
    repository
        .accept_criteria_proposal(common::criteria_acceptance(
            &proposed,
            &common::id("accept-criteria"),
        ))
        .await
        .expect("accept criteria");
    repository
        .adopt_branch_basis(WorkBranchBasisChange {
            owner_id: WorkOwnerId::parse(owner_id).expect("owner"),
            work_id: WorkId::parse(work_id).expect("work"),
            branch_id: WorkBranchId::parse(branch_id).expect("branch"),
            expected_work_revision: WorkRevision::new(2).expect("work r2"),
            expected_branch_revision: WorkBranchRevision::INITIAL,
            expected_goal_revision: GoalRevision::INITIAL,
            expected_criteria_set_revision: CriterionSetRevision::INITIAL,
            target_goal_revision: GoalRevision::INITIAL,
            target_criteria_set_revision: CriterionSetRevision::new(2).expect("set r2"),
            source_ref: WorkChangeRef::parse(common::id("basis-source")).expect("source"),
        })
        .await
        .expect("adopt criteria");
}

fn decision(
    owner_id: &str,
    work_id: &str,
    branch_id: &str,
    decision_id: &str,
    criterion_ids: &[String],
) -> NewWorkAcceptanceDecision {
    NewWorkAcceptanceDecision {
        owner_id: WorkOwnerId::parse(owner_id).expect("owner"),
        work_id: WorkId::parse(work_id).expect("work"),
        branch_id: WorkBranchId::parse(branch_id).expect("branch"),
        decision_id: AcceptanceDecisionId::parse(decision_id).expect("decision"),
        work_revision: WorkRevision::new(2).expect("Work r2"),
        goal_revision: GoalRevision::INITIAL,
        branch_revision: WorkBranchRevision::new(3).expect("branch r3"),
        graph_revision: GraphRevision::INITIAL,
        criterion_set_revision: CriterionSetRevision::new(2).expect("criterion set r2"),
        subject_ref: WorkSubjectRef::parse("workspace-1/repository-1/head-1").expect("subject"),
        subject_revision: hash('a'),
        accepted_gaps: criterion_ids
            .iter()
            .map(|criterion_id| AcceptedCriterionGap {
                criterion: criterion_ref(criterion_id),
                reason: AcceptanceGapReason::MissingEvidence,
                check_run_refs: Vec::new(),
            })
            .collect(),
        source_cursor: WorkChangeRef::parse(common::id("decision-cursor")).expect("cursor"),
    }
}

fn partial_check(
    owner_id: &str,
    work_id: &str,
    branch_id: &str,
    criterion_id: &str,
    check_run_id: &str,
) -> NewWorkCheckRun {
    NewWorkCheckRun {
        owner_id: WorkOwnerId::parse(owner_id).expect("owner"),
        work_id: WorkId::parse(work_id).expect("work"),
        branch_id: WorkBranchId::parse(branch_id).expect("branch"),
        check_run_id: CheckRunId::parse(check_run_id).expect("check"),
        graph_revision: GraphRevision::INITIAL,
        item: WorkItemRevisionRef {
            item_id: WorkItemId::root(),
            revision: WorkItemRevision::INITIAL,
        },
        attempt_id: WorkItemAttemptId::parse(attempt_id(branch_id)).expect("attempt"),
        criterion_set_revision: CriterionSetRevision::new(2).expect("criterion set r2"),
        criterion: criterion_ref(criterion_id),
        subject_ref: WorkSubjectRef::parse("workspace-1/repository-1/head-1").expect("subject"),
        subject_revision: hash('a'),
        artifact_digest: None,
        run_ref: WorkChangeRef::parse(attempt_id(branch_id)).expect("run"),
        invocation_ref: WorkChangeRef::parse(common::id("invocation")).expect("invocation"),
        verifier_kind: CheckVerifierKind::Test,
        verifier_fingerprint: hash('b'),
        environment_fingerprint: hash('c'),
        outcome: CheckOutcome::Failed,
        error_kind: None,
        coverage: CheckCoverage::Partial,
        coverage_gaps: vec![CheckCoverageGap::TargetNotObserved],
        evidence_refs: vec![
            CheckEvidenceRef::parse("urn:astra:artifact:cloud:partial-check/result")
                .expect("evidence"),
        ],
        source_cursor: WorkChangeRef::parse(common::id("check-cursor")).expect("cursor"),
        produced_at: "2026-08-01T00:00:00Z".parse().expect("time"),
        expires_at: None,
    }
}

async fn establish_subject(
    pool: &astra_core::SharedPool,
    repository: &DatabaseWorkRepository,
    owner_id: &str,
    work_id: &str,
    branch_id: &str,
) {
    repository
        .set_branch_subject(WorkBranchSubjectChange {
            owner_id: WorkOwnerId::parse(owner_id).expect("owner"),
            work_id: WorkId::parse(work_id).expect("work"),
            branch_id: WorkBranchId::parse(branch_id).expect("branch"),
            expected_branch_revision: WorkBranchRevision::new(2).expect("branch r2"),
            graph_revision: GraphRevision::INITIAL,
            subject_ref: WorkSubjectRef::parse("workspace-1/repository-1/head-1").expect("subject"),
            subject_revision: hash('a'),
            source_ref: WorkChangeRef::parse(common::id("subject-source")).expect("source"),
        })
        .await
        .expect("establish current subject");
    let run_id = attempt_id(branch_id);
    sqlx::query(
        "INSERT INTO agent_runs
         (run_id, user_id, session_id, root_run_id, ancestor_path, depth, status,
          work_id, work_branch_id, work_graph_revision,
          work_item_id, work_item_revision, work_item_attempt_id)
         VALUES (?, ?, ?, ?, ?, 0, 'completed', ?, ?, 1, 'root', 1, ?)",
    )
    .bind(&run_id)
    .bind(owner_id)
    .bind(common::id("run-session"))
    .bind(&run_id)
    .bind(&run_id)
    .bind(work_id)
    .bind(branch_id)
    .bind(&run_id)
    .execute(pool.get())
    .await
    .expect("persist exact root WorkItem attempt");
}

async fn decision_count(pool: &astra_core::SharedPool, owner_id: &str, work_id: &str) -> i64 {
    sqlx::query(
        "SELECT COUNT(*) AS count FROM work_acceptance_decisions
         WHERE owner_id = ? AND work_id = ?",
    )
    .bind(owner_id)
    .bind(work_id)
    .fetch_one(pool.get())
    .await
    .expect("count decisions")
    .try_get("count")
    .expect("count")
}

async fn current_gap_count(pool: &astra_core::SharedPool, owner_id: &str, work_id: &str) -> i64 {
    sqlx::query_scalar(
        "SELECT COUNT(*) FROM work_current_gap_acceptances
         WHERE owner_id = ? AND work_id = ?",
    )
    .bind(owner_id)
    .bind(work_id)
    .fetch_one(pool.get())
    .await
    .expect("count current accepted gaps")
}

#[tokio::test]
#[ignore = "requires MatrixOne; run with ASTRA_TEST_DB_IT=1"]
async fn acceptance_is_canonical_idempotent_and_revision_bound() {
    let pool = common::setup_pool().await;
    let repository = DatabaseWorkRepository::new(pool.clone());
    let owner_id = common::id("owner");
    let work_id = common::id("work");
    let branch_id = common::id("branch");
    let criterion_ids = [common::id("criterion-a"), common::id("criterion-b")];
    let decision_id = common::id("decision");
    repository
        .create_genesis(genesis(&owner_id, &work_id, &branch_id))
        .await
        .expect("genesis");
    accept_criteria(&repository, &owner_id, &work_id, &branch_id, &criterion_ids).await;
    let mut no_subject = decision(
        &owner_id,
        &work_id,
        &branch_id,
        &common::id("no-subject-decision"),
        &criterion_ids,
    );
    no_subject.branch_revision = WorkBranchRevision::new(2).expect("branch r2");
    assert!(matches!(
        repository.accept_gaps(no_subject).await,
        Err(WorkRepositoryError::InvalidAcceptanceBasis {
            resource: astra_services::work::WorkAcceptanceBasisResource::Subject
        })
    ));
    establish_subject(&pool, &repository, &owner_id, &work_id, &branch_id).await;

    let first = decision(
        &owner_id,
        &work_id,
        &branch_id,
        &decision_id,
        &criterion_ids,
    );
    let mut reordered = first.clone();
    reordered.accepted_gaps.reverse();
    let (left, right) = tokio::join!(
        repository.accept_gaps(first),
        repository.accept_gaps(reordered)
    );
    let left = left.expect("first acceptance");
    let right = right.expect("idempotent acceptance");
    assert_eq!(left.payload_hash, right.payload_hash);
    assert_eq!(left.decided_at, right.decided_at);
    assert_eq!(decision_count(&pool, &owner_id, &work_id).await, 1);
    assert_eq!(
        current_gap_count(&pool, &owner_id, &work_id).await,
        2,
        "one bounded current row is retained per accepted criterion"
    );
    let mut conflicting = decision(
        &owner_id,
        &work_id,
        &branch_id,
        &decision_id,
        &criterion_ids,
    );
    conflicting.subject_revision = hash('f');
    assert!(matches!(
        repository.accept_gaps(conflicting).await,
        Err(WorkRepositoryError::Conflict {
            resource: astra_services::work::WorkConflictResource::AcceptanceDecisionIdentity
        })
    ));

    let mut forged_goal = decision(
        &owner_id,
        &work_id,
        &branch_id,
        &common::id("forged-goal-decision"),
        &criterion_ids,
    );
    forged_goal.goal_revision = GoalRevision::new(2).expect("forged Goal r2");
    assert!(matches!(
        repository.accept_gaps(forged_goal).await,
        Err(WorkRepositoryError::InvalidAcceptanceBasis {
            resource: astra_services::work::WorkAcceptanceBasisResource::GoalRevision
        })
    ));
    let basis = repository
        .load(
            &WorkOwnerId::parse(&owner_id).expect("owner"),
            &WorkId::parse(&work_id).expect("work"),
        )
        .await
        .expect("current criteria proposal basis");
    let proposed = repository
        .propose_criteria(astra_services::work::NewWorkCriteriaProposal {
            owner_id: basis.work.parts().owner_id.clone(),
            work_id: basis.work.parts().work_id.clone(),
            branch_id: basis.delivery_branch.parts().branch_id.clone(),
            proposal_id: astra_services::work::WorkProposalId::parse(common::id(
                "criteria-refinement",
            ))
            .expect("proposal"),
            expected_work_revision: basis.work.parts().work_revision,
            expected_goal_revision: basis.work.parts().current_goal_revision,
            expected_criteria_set_revision: basis.work.parts().current_criteria_set_revision,
            expected_branch_revision: basis.delivery_branch.parts().branch_revision,
            expected_graph_revision: basis.delivery_branch.parts().current_graph_revision,
            members: vec![astra_services::work::WorkCriteriaProposalMember::Existing {
                criterion_id: criterion_ref(&criterion_ids[0]).criterion_id,
                revision: CriterionRevision::INITIAL,
            }],
            source_kind: astra_services::work::WorkProposalSourceKind::Model,
            source_ref: WorkChangeRef::parse(common::id("refinement-source")).expect("source"),
        })
        .await
        .expect("refined criteria proposal");
    repository
        .accept_criteria_proposal(common::criteria_acceptance(
            &proposed,
            &common::id("accept-refinement"),
        ))
        .await
        .expect("advance Work acceptance basis");
    let stale = decision(
        &owner_id,
        &work_id,
        &branch_id,
        &common::id("stale-decision"),
        &criterion_ids,
    );
    assert!(matches!(
        repository.accept_gaps(stale).await,
        Err(WorkRepositoryError::InvalidAcceptanceBasis {
            resource: astra_services::work::WorkAcceptanceBasisResource::WorkRevision
        })
    ));
    assert_eq!(decision_count(&pool, &owner_id, &work_id).await, 1);
    assert_eq!(current_gap_count(&pool, &owner_id, &work_id).await, 2);
    let event_rows = sqlx::query(
        "SELECT event_seq, event_kind FROM work_events
         WHERE owner_id = ? AND work_id = ? ORDER BY event_seq",
    )
    .bind(&owner_id)
    .bind(&work_id)
    .fetch_all(pool.get())
    .await
    .expect("Work events");
    assert_eq!(
        event_rows.len(),
        8,
        "rejected acceptance attempts must not produce semantic events"
    );
    let event_kinds = event_rows
        .iter()
        .map(|row| row.try_get::<String, _>("event_kind").expect("kind"))
        .collect::<Vec<_>>();
    assert_eq!(
        event_kinds,
        [
            "work_created",
            "criteria_proposed",
            "criteria_accepted",
            "branch_basis_adopted",
            "subject_changed",
            "gaps_accepted",
            "criteria_proposed",
            "criteria_accepted",
        ]
    );
    for (index, row) in event_rows.iter().enumerate() {
        assert_eq!(
            row.try_get::<i64, _>("event_seq").expect("sequence"),
            i64::try_from(index + 1).expect("sequence")
        );
    }

    common::cleanup_work_owner(&pool, &owner_id).await;
}

#[tokio::test]
#[ignore = "requires MatrixOne; run with ASTRA_TEST_DB_IT=1"]
async fn partial_evidence_must_reference_a_same_criterion_check_run() {
    let pool = common::setup_pool().await;
    let repository = DatabaseWorkRepository::new(pool.clone());
    let owner_id = common::id("owner");
    let work_id = common::id("work");
    let branch_id = common::id("branch");
    let criterion_ids = [common::id("criterion-a"), common::id("criterion-b")];
    let check_run_id = common::id("check");
    repository
        .create_genesis(genesis(&owner_id, &work_id, &branch_id))
        .await
        .expect("genesis");
    accept_criteria(&repository, &owner_id, &work_id, &branch_id, &criterion_ids).await;
    establish_subject(&pool, &repository, &owner_id, &work_id, &branch_id).await;
    repository
        .record_check_run(partial_check(
            &owner_id,
            &work_id,
            &branch_id,
            &criterion_ids[0],
            &check_run_id,
        ))
        .await
        .expect("partial check");

    let mut accepted = decision(
        &owner_id,
        &work_id,
        &branch_id,
        &common::id("accepted-decision"),
        &criterion_ids[..1],
    );
    accepted.accepted_gaps[0].reason = AcceptanceGapReason::PartialCoverage;
    accepted.accepted_gaps[0].check_run_refs =
        vec![CheckRunId::parse(&check_run_id).expect("check")];
    repository
        .accept_gaps(accepted)
        .await
        .expect("accept exact partial evidence");

    let mut falsely_stale = decision(
        &owner_id,
        &work_id,
        &branch_id,
        &common::id("false-stale-decision"),
        &criterion_ids[..1],
    );
    falsely_stale.accepted_gaps[0].reason = AcceptanceGapReason::StaleEvidence;
    falsely_stale.accepted_gaps[0].check_run_refs =
        vec![CheckRunId::parse(&check_run_id).expect("check")];
    assert!(matches!(
        repository.accept_gaps(falsely_stale).await,
        Err(WorkRepositoryError::InvalidAcceptanceBasis {
            resource: astra_services::work::WorkAcceptanceBasisResource::CheckRunApplicability
        })
    ));

    let mut mismatched = decision(
        &owner_id,
        &work_id,
        &branch_id,
        &common::id("mismatched-decision"),
        &criterion_ids[1..],
    );
    mismatched.accepted_gaps[0].reason = AcceptanceGapReason::PartialCoverage;
    mismatched.accepted_gaps[0].check_run_refs =
        vec![CheckRunId::parse(&check_run_id).expect("check")];
    assert!(matches!(
        repository.accept_gaps(mismatched).await,
        Err(WorkRepositoryError::InvalidAcceptanceBasis {
            resource: astra_services::work::WorkAcceptanceBasisResource::CheckRunCriterion
        })
    ));

    repository
        .set_branch_subject(WorkBranchSubjectChange {
            owner_id: WorkOwnerId::parse(&owner_id).expect("owner"),
            work_id: WorkId::parse(&work_id).expect("work"),
            branch_id: WorkBranchId::parse(&branch_id).expect("branch"),
            expected_branch_revision: WorkBranchRevision::new(3).expect("branch r3"),
            graph_revision: GraphRevision::INITIAL,
            subject_ref: WorkSubjectRef::parse("workspace-1/repository-1/head-1").expect("subject"),
            subject_revision: hash('e'),
            source_ref: WorkChangeRef::parse(common::id("new-subject-source")).expect("source"),
        })
        .await
        .expect("advance current subject");
    let mut genuinely_stale = decision(
        &owner_id,
        &work_id,
        &branch_id,
        &common::id("stale-evidence-decision"),
        &criterion_ids[..1],
    );
    genuinely_stale.branch_revision = WorkBranchRevision::new(4).expect("branch r4");
    genuinely_stale.subject_revision = hash('e');
    genuinely_stale.accepted_gaps[0].reason = AcceptanceGapReason::StaleEvidence;
    genuinely_stale.accepted_gaps[0].check_run_refs =
        vec![CheckRunId::parse(&check_run_id).expect("check")];
    repository
        .accept_gaps(genuinely_stale)
        .await
        .expect("stale evidence can be accepted only against the new current subject");

    assert_eq!(decision_count(&pool, &owner_id, &work_id).await, 2);
    assert_eq!(
        current_gap_count(&pool, &owner_id, &work_id).await,
        1,
        "a later exact decision replaces the same criterion projection instead of growing history"
    );
    let current_gap = sqlx::query(
        "SELECT decision_event_seq, subject_revision, gap_reason,
                resolved_check_refs_json
         FROM work_current_gap_acceptances
         WHERE owner_id = ? AND work_id = ? AND branch_id = ? AND criterion_id = ?",
    )
    .bind(&owner_id)
    .bind(&work_id)
    .bind(&branch_id)
    .bind(&criterion_ids[0])
    .fetch_one(pool.get())
    .await
    .expect("current accepted gap");
    assert_eq!(
        current_gap
            .try_get::<i64, _>("decision_event_seq")
            .expect("event sequence"),
        9
    );
    assert_eq!(
        current_gap
            .try_get::<String, _>("subject_revision")
            .expect("subject revision"),
        hash('e').as_str()
    );
    assert_eq!(
        current_gap
            .try_get::<String, _>("gap_reason")
            .expect("gap reason"),
        "stale_evidence"
    );
    let event_rows = sqlx::query(
        "SELECT event_kind FROM work_events
         WHERE owner_id = ? AND work_id = ? ORDER BY event_seq",
    )
    .bind(&owner_id)
    .bind(&work_id)
    .fetch_all(pool.get())
    .await
    .expect("Work events");
    let event_kinds = event_rows
        .iter()
        .map(|row| row.try_get::<String, _>("event_kind").expect("kind"))
        .collect::<Vec<_>>();
    assert_eq!(
        event_kinds,
        [
            "work_created",
            "criteria_proposed",
            "criteria_accepted",
            "branch_basis_adopted",
            "subject_changed",
            "check_recorded",
            "gaps_accepted",
            "subject_changed",
            "gaps_accepted",
        ],
        "invalid acceptance attempts must leave no event"
    );

    common::cleanup_work_owner(&pool, &owner_id).await;
}

#[tokio::test]
#[ignore = "requires MatrixOne; run with ASTRA_TEST_DB_IT=1"]
async fn concurrent_gap_decisions_converge_by_work_event_order() {
    let pool = common::setup_pool().await;
    let repository = DatabaseWorkRepository::new(pool.clone());
    let owner_id = common::id("owner");
    let work_id = common::id("work");
    let branch_id = common::id("branch");
    let criterion_id = common::id("criterion");
    let first_id = common::id("decision-a");
    let second_id = common::id("decision-b");
    repository
        .create_genesis(genesis(&owner_id, &work_id, &branch_id))
        .await
        .expect("genesis");
    accept_criteria(
        &repository,
        &owner_id,
        &work_id,
        &branch_id,
        std::slice::from_ref(&criterion_id),
    )
    .await;
    establish_subject(&pool, &repository, &owner_id, &work_id, &branch_id).await;

    let first = decision(
        &owner_id,
        &work_id,
        &branch_id,
        &first_id,
        std::slice::from_ref(&criterion_id),
    );
    let mut second = decision(
        &owner_id,
        &work_id,
        &branch_id,
        &second_id,
        std::slice::from_ref(&criterion_id),
    );
    second.accepted_gaps[0].reason = AcceptanceGapReason::HumanJudgment;
    let (first_result, second_result) = tokio::join!(
        repository.accept_gaps(first),
        repository.accept_gaps(second)
    );
    first_result.expect("first concurrent decision");
    second_result.expect("second concurrent decision");

    let events = sqlx::query(
        "SELECT event_seq, source_ref FROM work_events
         WHERE owner_id = ? AND work_id = ? AND event_kind = 'gaps_accepted'
         ORDER BY event_seq",
    )
    .bind(&owner_id)
    .bind(&work_id)
    .fetch_all(pool.get())
    .await
    .expect("acceptance events");
    assert_eq!(events.len(), 2);
    let winning_event_seq = events[1]
        .try_get::<i64, _>("event_seq")
        .expect("event sequence");
    let winning_decision_id = events[1]
        .try_get::<String, _>("source_ref")
        .expect("decision source");
    let projection = sqlx::query(
        "SELECT decision_id, decision_event_seq FROM work_current_gap_acceptances
         WHERE owner_id = ? AND work_id = ? AND branch_id = ? AND criterion_id = ?",
    )
    .bind(&owner_id)
    .bind(&work_id)
    .bind(&branch_id)
    .bind(&criterion_id)
    .fetch_one(pool.get())
    .await
    .expect("current acceptance");
    assert_eq!(
        projection
            .try_get::<String, _>("decision_id")
            .expect("decision"),
        winning_decision_id
    );
    assert_eq!(
        projection
            .try_get::<i64, _>("decision_event_seq")
            .expect("event sequence"),
        winning_event_seq,
        "the Work event sequence, not completion time, orders concurrent decisions"
    );
    assert_eq!(current_gap_count(&pool, &owner_id, &work_id).await, 1);

    common::cleanup_work_owner(&pool, &owner_id).await;
}

#[tokio::test]
#[ignore = "requires MatrixOne; run with ASTRA_TEST_DB_IT=1"]
async fn event_retention_prunes_history_without_erasing_current_gap_acceptance() {
    let pool = common::setup_pool().await;
    let repository = DatabaseWorkRepository::new(pool.clone());
    let owner_id = common::id("owner");
    let work_id = common::id("work");
    let branch_id = common::id("branch");
    let criterion_id = common::id("criterion");
    let check_run_id = common::id("accepted-check");
    let decision_id = common::id("decision");
    repository
        .create_genesis(genesis(&owner_id, &work_id, &branch_id))
        .await
        .expect("genesis");
    accept_criteria(
        &repository,
        &owner_id,
        &work_id,
        &branch_id,
        std::slice::from_ref(&criterion_id),
    )
    .await;
    establish_subject(&pool, &repository, &owner_id, &work_id, &branch_id).await;
    let recorded_check = repository
        .record_check_run(partial_check(
            &owner_id,
            &work_id,
            &branch_id,
            &criterion_id,
            &check_run_id,
        ))
        .await
        .expect("partial check");
    let mut accepted = decision(
        &owner_id,
        &work_id,
        &branch_id,
        &decision_id,
        std::slice::from_ref(&criterion_id),
    );
    accepted.accepted_gaps[0].reason = AcceptanceGapReason::PartialCoverage;
    accepted.accepted_gaps[0].check_run_refs =
        vec![CheckRunId::parse(&check_run_id).expect("check")];
    let recorded_acceptance = repository
        .accept_gaps(accepted)
        .await
        .expect("accept partial coverage");

    let projection = sqlx::query(
        "SELECT decision_id, decision_event_seq, resolved_check_refs_json,
                decision_payload_hash, subject_revision
         FROM work_current_gap_acceptances
         WHERE owner_id = ? AND work_id = ? AND branch_id = ? AND criterion_id = ?",
    )
    .bind(&owner_id)
    .bind(&work_id)
    .bind(&branch_id)
    .bind(&criterion_id)
    .fetch_one(pool.get())
    .await
    .expect("current gap projection");
    assert_eq!(
        projection
            .try_get::<String, _>("decision_id")
            .expect("decision"),
        decision_id
    );
    assert_eq!(
        projection
            .try_get::<i64, _>("decision_event_seq")
            .expect("event sequence"),
        7
    );
    let resolved_refs: serde_json::Value = serde_json::from_str(
        &projection
            .try_get::<String, _>("resolved_check_refs_json")
            .expect("resolved refs"),
    )
    .expect("resolved refs JSON");
    assert_eq!(resolved_refs[0]["check_run_id"], check_run_id);
    assert_eq!(
        resolved_refs[0]["payload_hash"],
        recorded_check.payload_hash.as_str()
    );
    assert_ne!(
        projection
            .try_get::<String, _>("decision_payload_hash")
            .expect("resolved acceptance fact hash"),
        recorded_acceptance.payload_hash.as_str(),
        "the canonical current fact hash must include the resolved verifier payload hash"
    );

    // Jump to the fixed retention boundary instead of performing 9,998
    // irrelevant writes. Events 6 and 7 are the check and decision above.
    sqlx::query(
        "UPDATE work_events
         SET last_event_seq = 10005, retained_from_event_seq = 6
         WHERE owner_id = ? AND work_id = ? AND event_seq = 1",
    )
    .bind(&owner_id)
    .bind(&work_id)
    .execute(pool.get())
    .await
    .expect("place sequence at evidence retention boundary");
    for suffix in ["new-check-a", "new-check-b"] {
        repository
            .record_check_run(partial_check(
                &owner_id,
                &work_id,
                &branch_id,
                &criterion_id,
                &common::id(suffix),
            ))
            .await
            .expect("append retained check");
    }

    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM work_check_runs
             WHERE owner_id = ? AND work_id = ? AND check_run_id = ?",
        )
        .bind(&owner_id)
        .bind(&work_id)
        .bind(&check_run_id)
        .fetch_one(pool.get())
        .await
        .expect("expired check count"),
        0,
        "check detail expires with its semantic event"
    );
    assert_eq!(
        decision_count(&pool, &owner_id, &work_id).await,
        0,
        "immutable decision history expires with its semantic event"
    );
    let retained_projection = sqlx::query(
        "SELECT decision_id, decision_event_seq, resolved_check_refs_json
         FROM work_current_gap_acceptances
         WHERE owner_id = ? AND work_id = ? AND branch_id = ? AND criterion_id = ?",
    )
    .bind(&owner_id)
    .bind(&work_id)
    .bind(&branch_id)
    .bind(&criterion_id)
    .fetch_one(pool.get())
    .await
    .expect("retained current acceptance");
    assert_eq!(
        retained_projection
            .try_get::<String, _>("decision_id")
            .expect("decision"),
        decision_id
    );
    assert_eq!(
        retained_projection
            .try_get::<i64, _>("decision_event_seq")
            .expect("event sequence"),
        7,
        "history pruning must not rewrite acceptance causality"
    );
    assert_eq!(
        retained_projection
            .try_get::<String, _>("resolved_check_refs_json")
            .expect("resolved refs"),
        projection
            .try_get::<String, _>("resolved_check_refs_json")
            .expect("original refs"),
        "the exact verifier payload hash survives detail retention"
    );

    common::cleanup_work_owner(&pool, &owner_id).await;
}
