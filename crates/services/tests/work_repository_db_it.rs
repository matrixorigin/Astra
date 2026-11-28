mod common;

use astra_services::work::{
    DatabaseWorkRepository, WorkCatalogPageLimit, WorkCatalogQuery, WorkConflictResource,
    WorkEventCoverage, WorkEventPageLimit, WorkEventQuery, WorkEventSeq, WorkGenesis, WorkId,
    WorkOwnerId, WorkRepository, WorkRepositoryError,
};
use sqlx::Row;

fn genesis(owner_id: &str, work_id: &str, branch_id: &str, session_id: &str) -> WorkGenesis {
    common::work_genesis(
        owner_id,
        work_id,
        branch_id,
        session_id,
        &common::id("intent"),
        "Repair the failing repository invariant.",
    )
}

fn event_proposal(
    owner_id: &str,
    work_id: &str,
    branch_id: &str,
    objective: &str,
) -> astra_services::work::NewWorkPlanProposal {
    use astra_services::work::*;
    NewWorkPlanProposal {
        owner_id: WorkOwnerId::parse(owner_id).expect("owner"),
        work_id: WorkId::parse(work_id).expect("work"),
        branch_id: WorkBranchId::parse(branch_id).expect("branch"),
        proposal_id: WorkProposalId::parse(common::id("proposal")).expect("proposal"),
        expected_work_revision: WorkRevision::INITIAL,
        expected_goal_revision: GoalRevision::INITIAL,
        expected_criteria_set_revision: CriterionSetRevision::INITIAL,
        expected_branch_revision: WorkBranchRevision::INITIAL,
        expected_graph_revision: GraphRevision::INITIAL,
        additions: vec![NewWorkItem {
            item_id: WorkItemId::parse(common::id("task")).expect("task"),
            kind: WorkItemKind::Task,
            objective: WorkItemText::parse(objective).expect("objective"),
            expected_result: WorkItemText::parse("A committed proposal event").expect("result"),
        }],
        revisions: Vec::new(),
        dependencies: Vec::new(),
        dependency_removals: Vec::new(),
        source_kind: WorkProposalSourceKind::Model,
        source_ref: WorkChangeRef::parse(common::id("source")).expect("source"),
        reason: WorkChangeReason::parse("Exercise the semantic event boundary").expect("reason"),
    }
}

async fn count_work_rows(
    pool: &astra_core::SharedPool,
    table: &str,
    owner_id: &str,
    work_id: &str,
) -> i64 {
    let statement =
        format!("SELECT COUNT(*) AS count FROM {table} WHERE owner_id = ? AND work_id = ?");
    sqlx::query(sqlx::AssertSqlSafe(statement))
        .bind(owner_id)
        .bind(work_id)
        .fetch_one(pool.get())
        .await
        .unwrap_or_else(|error| panic!("count {table}: {error}"))
        .try_get("count")
        .expect("count column")
}

#[tokio::test]
#[ignore = "requires MatrixOne; run with ASTRA_TEST_DB_IT=1"]
async fn genesis_is_atomic_owner_scoped_and_materializes_real_roots() {
    let pool = common::setup_pool().await;
    let repository = DatabaseWorkRepository::new(pool.clone());
    let owner_id = common::id("owner");
    let other_owner_id = common::id("owner");
    let work_id = common::id("work");
    let branch_id = common::id("branch");
    let session_id = common::id("session");

    let created = repository
        .create_genesis(genesis(&owner_id, &work_id, &branch_id, &session_id))
        .await
        .expect("create Work genesis");
    assert_eq!(created.work.parts().work_revision.get(), 1);
    assert_eq!(created.work.parts().current_goal_revision.get(), 1);
    assert_eq!(created.work.parts().current_criteria_set_revision.get(), 1);
    assert_eq!(created.delivery_branch.parts().branch_revision.get(), 1);
    assert_eq!(
        created.delivery_branch.parts().current_graph_revision.get(),
        1
    );

    let loaded = repository
        .load(
            &WorkOwnerId::parse(&owner_id).expect("owner"),
            &WorkId::parse(&work_id).expect("work"),
        )
        .await
        .expect("load Work");
    assert_eq!(loaded, created);
    assert!(matches!(
        repository
            .load(
                &WorkOwnerId::parse(&other_owner_id).expect("other owner"),
                &WorkId::parse(&work_id).expect("work"),
            )
            .await,
        Err(WorkRepositoryError::NotFound)
    ));

    let criterion_row = sqlx::query(
        "SELECT CAST(member_manifest_json AS CHAR) AS manifest_json,
                member_manifest_hash, accepted_by_kind, accepted_by_id
         FROM work_criterion_sets
         WHERE owner_id = ? AND work_id = ? AND revision = 1",
    )
    .bind(&owner_id)
    .bind(&work_id)
    .fetch_one(pool.get())
    .await
    .expect("initial criterion set");
    let criterion_manifest: serde_json::Value = serde_json::from_str(
        &criterion_row
            .try_get::<String, _>("manifest_json")
            .expect("criterion manifest"),
    )
    .expect("criterion manifest JSON");
    assert_eq!(criterion_manifest["schema_version"], 1);
    assert_eq!(criterion_manifest["members"], serde_json::json!([]));
    let criterion_hash: String = criterion_row.try_get("member_manifest_hash").expect("hash");
    assert_eq!(criterion_hash.len(), 71);
    assert_eq!(
        criterion_row
            .try_get::<String, _>("accepted_by_kind")
            .expect("criterion set actor kind"),
        "user"
    );
    assert_eq!(
        criterion_row
            .try_get::<String, _>("accepted_by_id")
            .expect("criterion set actor id"),
        owner_id
    );

    let graph_row = sqlx::query(
        "SELECT CAST(item_revision_manifest_json AS CHAR) AS items_json,
                CAST(edge_manifest_json AS CHAR) AS edges_json, manifest_hash, actor_kind, actor_id
         FROM work_graph_revisions
         WHERE owner_id = ? AND work_id = ? AND revision = 1",
    )
    .bind(&owner_id)
    .bind(&work_id)
    .fetch_one(pool.get())
    .await
    .expect("initial graph");
    let item_manifest: serde_json::Value = serde_json::from_str(
        &graph_row
            .try_get::<String, _>("items_json")
            .expect("item manifest"),
    )
    .expect("item manifest JSON");
    assert_eq!(
        item_manifest,
        serde_json::json!([{"item_id": "root", "revision": 1}])
    );
    let edge_manifest: serde_json::Value = serde_json::from_str(
        &graph_row
            .try_get::<String, _>("edges_json")
            .expect("edge manifest"),
    )
    .expect("edge manifest JSON");
    assert_eq!(edge_manifest, serde_json::json!([]));
    assert_eq!(
        graph_row
            .try_get::<String, _>("manifest_hash")
            .expect("graph hash")
            .len(),
        71
    );
    assert_eq!(
        graph_row
            .try_get::<String, _>("actor_kind")
            .expect("graph actor kind"),
        "system"
    );
    assert_eq!(
        graph_row
            .try_get::<String, _>("actor_id")
            .expect("graph actor id"),
        "astra"
    );
    let root = sqlx::query(
        "SELECT r.item_kind, r.objective, r.expected_result, r.declaration_state, r.source_ref
         FROM work_item_revisions r
         WHERE r.owner_id = ? AND r.work_id = ? AND r.item_id = 'root' AND r.revision = 1",
    )
    .bind(&owner_id)
    .bind(&work_id)
    .fetch_one(pool.get())
    .await
    .expect("canonical root item");
    assert_eq!(root.try_get::<String, _>("item_kind").unwrap(), "milestone");
    assert_eq!(
        root.try_get::<String, _>("objective").unwrap(),
        "Repair the failing repository invariant."
    );
    assert_eq!(
        root.try_get::<String, _>("declaration_state").unwrap(),
        "active"
    );
    assert!(
        !root
            .try_get::<String, _>("expected_result")
            .unwrap()
            .is_empty()
    );
    assert!(!root.try_get::<String, _>("source_ref").unwrap().is_empty());

    let session_count: i64 = sqlx::query(
        "SELECT COUNT(*) AS count FROM agent_sessions WHERE user_id = ? AND session_id = ?",
    )
    .bind(&owner_id)
    .bind(&session_id)
    .fetch_one(pool.get())
    .await
    .expect("internal session")
    .try_get("count")
    .expect("count");
    assert_eq!(session_count, 1);

    sqlx::query("DELETE FROM work_branches WHERE owner_id = ? AND work_id = ?")
        .bind(&owner_id)
        .bind(&work_id)
        .execute(pool.get())
        .await
        .expect("simulate a corrupt missing delivery branch");
    assert!(matches!(
        repository
            .load(
                &WorkOwnerId::parse(&owner_id).expect("owner"),
                &WorkId::parse(&work_id).expect("work"),
            )
            .await,
        Err(WorkRepositoryError::Corrupt { .. })
    ));

    common::cleanup_work_owner(&pool, &owner_id).await;
    common::cleanup_work_owner(&pool, &other_owner_id).await;
}

#[tokio::test]
#[ignore = "requires MatrixOne; run with ASTRA_TEST_DB_IT=1"]
async fn session_binding_is_owner_scoped_and_same_owner_conflict_rolls_back_every_row() {
    let pool = common::setup_pool().await;
    let repository = DatabaseWorkRepository::new(pool.clone());
    let first_owner_id = common::id("owner");
    let second_owner_id = common::id("owner");
    let first_work_id = common::id("work");
    let same_owner_work_id = common::id("work");
    let cross_owner_work_id = common::id("work");
    let session_id = common::id("session");

    repository
        .create_genesis(genesis(
            &first_owner_id,
            &first_work_id,
            &common::id("branch"),
            &session_id,
        ))
        .await
        .expect("first Work");

    let same_owner_error = repository
        .create_genesis(genesis(
            &first_owner_id,
            &same_owner_work_id,
            &common::id("branch"),
            &session_id,
        ))
        .await
        .expect_err("one owner cannot reuse an internal session");
    assert!(matches!(
        same_owner_error,
        WorkRepositoryError::Conflict {
            resource: WorkConflictResource::InternalSessionIdentity
        }
    ));

    let cross_owner = repository
        .create_genesis(genesis(
            &second_owner_id,
            &cross_owner_work_id,
            &common::id("branch"),
            &session_id,
        ))
        .await
        .expect("opaque internal session identities are owner scoped");
    assert_eq!(cross_owner.work.parts().owner_id.as_str(), second_owner_id);

    for table in [
        "works",
        "work_criterion_sets",
        "work_item_revisions",
        "work_graph_revisions",
        "work_branches",
        "work_events",
    ] {
        assert_eq!(
            count_work_rows(&pool, table, &first_owner_id, &same_owner_work_id).await,
            0,
            "failed same-owner genesis leaked {table}"
        );
    }

    let cross_owner_session_count: i64 = sqlx::query(
        "SELECT COUNT(*) AS count FROM agent_sessions WHERE user_id = ? AND session_id = ?",
    )
    .bind(&second_owner_id)
    .bind(&session_id)
    .fetch_one(pool.get())
    .await
    .expect("cross-owner session count")
    .try_get("count")
    .expect("count");
    assert_eq!(
        cross_owner_session_count, 1,
        "a different owner has an independent internal session namespace"
    );

    common::cleanup_work_owner(&pool, &first_owner_id).await;
    common::cleanup_work_owner(&pool, &second_owner_id).await;
}

#[tokio::test]
#[ignore = "requires MatrixOne; run with ASTRA_TEST_DB_IT=1"]
async fn event_retention_advances_in_constant_work_at_the_window_boundary() {
    let pool = common::setup_pool().await;
    let repository = DatabaseWorkRepository::new(pool.clone());
    let owner_id = common::id("owner");
    let work_id = common::id("work");
    let branch_id = common::id("branch");
    repository
        .create_genesis(genesis(
            &owner_id,
            &work_id,
            &branch_id,
            &common::id("session"),
        ))
        .await
        .expect("Work genesis");

    sqlx::query(
        "UPDATE work_events
         SET last_event_seq = 10000, retained_from_event_seq = 1
         WHERE owner_id = ? AND work_id = ? AND event_seq = 1",
    )
    .bind(&owner_id)
    .bind(&work_id)
    .execute(pool.get())
    .await
    .expect("place event sequence at the retention boundary");

    sqlx::query(
        "UPDATE work_events SET updated_at = '2000-01-01 00:00:00'
         WHERE owner_id = ? AND work_id = ? AND event_seq = 1",
    )
    .bind(&owner_id)
    .bind(&work_id)
    .execute(pool.get())
    .await
    .expect("set a known catalog activity timestamp");
    let catalog_query = WorkCatalogQuery {
        owner_id: WorkOwnerId::parse(&owner_id).expect("owner"),
        before: None,
        limit: WorkCatalogPageLimit::new(1).expect("limit"),
    };
    let before = repository
        .list_catalog(catalog_query.clone())
        .await
        .expect("catalog before append");

    repository
        .propose_plan(event_proposal(
            &owner_id,
            &work_id,
            &branch_id,
            "Advance retention without scanning session or event history.",
        ))
        .await
        .expect("append boundary event");

    let after = repository
        .list_catalog(catalog_query)
        .await
        .expect("catalog after append");
    assert_eq!(after.entries[0].event_head.get(), 10001);
    assert!(after.entries[0].last_activity_at > before.entries[0].last_activity_at);

    let sequence = sqlx::query(
        "SELECT last_event_seq, retained_from_event_seq
         FROM work_events WHERE owner_id = ? AND work_id = ? AND event_seq = 1",
    )
    .bind(&owner_id)
    .bind(&work_id)
    .fetch_one(pool.get())
    .await
    .expect("event sequence");
    assert_eq!(
        sequence.try_get::<i64, _>("last_event_seq").expect("head"),
        10001
    );
    assert_eq!(
        sequence
            .try_get::<i64, _>("retained_from_event_seq")
            .expect("retained floor"),
        2
    );
    let genesis_row_count = sqlx::query(
        "SELECT COUNT(*) AS count FROM work_events
         WHERE owner_id = ? AND work_id = ? AND event_seq = 1",
    )
    .bind(&owner_id)
    .bind(&work_id)
    .fetch_one(pool.get())
    .await
    .expect("genesis row count")
    .try_get::<i64, _>("count")
    .expect("count");
    assert_eq!(
        genesis_row_count, 1,
        "the journal head stays on genesis while the visible window advances"
    );
    let boundary_event = sqlx::query(
        "SELECT event_kind FROM work_events
         WHERE owner_id = ? AND work_id = ? AND event_seq = 10001",
    )
    .bind(&owner_id)
    .bind(&work_id)
    .fetch_one(pool.get())
    .await
    .expect("new boundary event");
    assert_eq!(
        boundary_event
            .try_get::<String, _>("event_kind")
            .expect("event kind"),
        "plan_proposed"
    );

    common::cleanup_work_owner(&pool, &owner_id).await;
}

#[tokio::test]
#[ignore = "requires MatrixOne; run with ASTRA_TEST_DB_IT=1"]
async fn event_pages_are_bounded_contiguous_owner_scoped_and_retention_explicit() {
    let pool = common::setup_pool().await;
    let repository = DatabaseWorkRepository::new(pool.clone());
    let owner_id = common::id("owner");
    let other_owner_id = common::id("owner");
    let work_id = common::id("work");
    let branch_id = common::id("branch");
    repository
        .create_genesis(genesis(
            &owner_id,
            &work_id,
            &branch_id,
            &common::id("session"),
        ))
        .await
        .expect("Work genesis");
    repository
        .propose_plan(event_proposal(
            &owner_id,
            &work_id,
            &branch_id,
            "Create a second semantic event for cursor pagination.",
        ))
        .await
        .expect("proposal event");

    let event_query = |owner_id: &str, after_event_seq, limit| WorkEventQuery {
        owner_id: WorkOwnerId::parse(owner_id).expect("owner"),
        work_id: WorkId::parse(&work_id).expect("work"),
        after_event_seq,
        limit: WorkEventPageLimit::new(limit).expect("limit"),
    };
    let first = repository
        .list_events(event_query(&owner_id, None, 1))
        .await
        .expect("first event page");
    assert_eq!(first.coverage, WorkEventCoverage::Complete);
    assert_eq!(first.event_head.get(), 2);
    assert_eq!(first.retained_from_event_seq.get(), 1);
    assert!(first.has_more);
    assert_eq!(first.events.len(), 1);
    assert_eq!(first.events[0].event_seq.get(), 1);
    assert_eq!(
        first.events[0].kind,
        astra_services::work::WorkEventKind::WorkCreated
    );

    let second = repository
        .list_events(event_query(&owner_id, first.next_after_event_seq, 1))
        .await
        .expect("second event page");
    assert!(!second.has_more);
    assert_eq!(second.events.len(), 1);
    assert_eq!(second.events[0].event_seq.get(), 2);
    assert_eq!(
        second.events[0].kind,
        astra_services::work::WorkEventKind::PlanProposed
    );
    assert_eq!(second.next_after_event_seq.map(WorkEventSeq::get), Some(2));
    let at_head = repository
        .list_events(event_query(&owner_id, second.next_after_event_seq, 1))
        .await
        .expect("event page already at the observed head");
    assert!(at_head.events.is_empty());
    assert!(!at_head.has_more);
    assert_eq!(at_head.next_after_event_seq, second.next_after_event_seq);
    assert_eq!(at_head.coverage, WorkEventCoverage::Complete);

    assert!(matches!(
        repository
            .list_events(event_query(
                &owner_id,
                Some(WorkEventSeq::new(3).expect("event 3")),
                10,
            ))
            .await,
        Err(WorkRepositoryError::EventCursorAhead {
            through_event_seq: 3,
            event_head: 2
        })
    ));
    assert!(matches!(
        repository
            .list_events(event_query(&other_owner_id, None, 10))
            .await,
        Err(WorkRepositoryError::NotFound)
    ));

    sqlx::query(
        "UPDATE work_events SET retained_from_event_seq = 2
         WHERE owner_id = ? AND work_id = ? AND event_seq = 1",
    )
    .bind(&owner_id)
    .bind(&work_id)
    .execute(pool.get())
    .await
    .expect("advance retained floor");
    let expired = repository
        .list_events(event_query(&owner_id, None, 10))
        .await
        .expect("expired coverage page");
    assert_eq!(expired.coverage, WorkEventCoverage::Expired);
    assert_eq!(expired.retained_from_event_seq.get(), 2);
    assert_eq!(expired.events.len(), 1);
    assert_eq!(expired.events[0].event_seq.get(), 2);

    sqlx::query(
        "DELETE FROM work_events
         WHERE owner_id = ? AND work_id = ? AND event_seq = 2",
    )
    .bind(&owner_id)
    .bind(&work_id)
    .execute(pool.get())
    .await
    .expect("simulate a retained event gap");
    assert!(matches!(
        repository
            .list_events(event_query(&owner_id, None, 10))
            .await,
        Err(WorkRepositoryError::Corrupt {
            entity: "Work event page",
            ..
        })
    ));

    common::cleanup_work_owner(&pool, &owner_id).await;
    common::cleanup_work_owner(&pool, &other_owner_id).await;
}
