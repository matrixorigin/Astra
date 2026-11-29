use super::observation::{
    RevisionAlignment, WorkBranchOverview, WorkContentHash, WorkDeliverySummary, WorkGoalOverview,
    WorkGraphSummary, WorkObservationReport, WorkOverview, WorkRetentionState,
};
use super::repository::{DatabaseWorkRepository, WorkRepositoryError};
use super::{
    ForkCursorRef, GoalRevision, GraphRevision, OriginalIntentRef, ProjectId, WorkBranchId,
    WorkBranchRevision, WorkGoal, WorkObservationQuery, WorkRevision,
};
use sqlx::{Row, query};

const SELECT_DECLARED_WORK_OBSERVATION_SQL: &str = "SELECT
    w.work_id,
    w.work_revision,
    w.project_id,
    w.original_intent_ref,
    w.current_goal_revision,
    w.last_event_seq AS event_head,
    DATE_FORMAT(w.created_at, '%Y-%m-%dT%H:%i:%s.%fZ') AS work_created_at,
    DATE_FORMAT(w.archived_at, '%Y-%m-%dT%H:%i:%s.%fZ') AS work_archived_at,
    w.current_goal_revision AS goal_revision,
    w.goal_text,
    b.work_id AS branch_work_id,
    b.branch_id,
    b.branch_revision,
    b.origin_branch_id,
    b.fork_cursor,
    b.goal_revision_ref,
    b.basis_graph_revision,
    b.current_graph_revision,
    DATE_FORMAT(b.created_at, '%Y-%m-%dT%H:%i:%s.%fZ') AS branch_created_at,
    DATE_FORMAT(b.archived_at, '%Y-%m-%dT%H:%i:%s.%fZ') AS branch_archived_at,
    b.subject_graph_revision,
    b.subject_ref,
    b.subject_revision,
    gr.revision AS graph_revision,
    gr.item_count AS graph_item_count,
    gr.edge_count AS graph_edge_count,
    gr.manifest_hash AS graph_manifest_hash
FROM works w
LEFT JOIN work_branches b
  ON b.owner_id = w.owner_id
 AND b.work_id = w.work_id
 AND b.branch_id = w.delivery_branch_id
LEFT JOIN work_graph_revisions gr
  ON gr.owner_id = b.owner_id
 AND gr.work_id = b.work_id
 AND gr.revision = b.current_graph_revision
WHERE w.owner_id = ? AND w.work_id = ?
LIMIT 1";

fn retention_state(archived: bool) -> WorkRetentionState {
    if archived {
        WorkRetentionState::Archived
    } else {
        WorkRetentionState::Active
    }
}

fn alignment(
    entity: &'static str,
    reference: i64,
    current: i64,
) -> Result<RevisionAlignment, WorkRepositoryError> {
    if reference > current {
        return Err(WorkRepositoryError::corrupt(
            entity,
            std::io::Error::other(format!(
                "branch reference r{reference} is ahead of current Work revision r{current}"
            )),
        ));
    }
    Ok(if reference == current {
        RevisionAlignment::Current
    } else {
        RevisionAlignment::Behind
    })
}

fn bounded_count(
    entity: &'static str,
    value: i32,
    maximum: u16,
) -> Result<u16, WorkRepositoryError> {
    let value =
        u16::try_from(value).map_err(|source| WorkRepositoryError::corrupt(entity, source))?;
    if value > maximum {
        return Err(WorkRepositoryError::corrupt(
            entity,
            std::io::Error::other(format!("count {value} exceeds bound {maximum}")),
        ));
    }
    Ok(value)
}

fn content_hash(
    entity: &'static str,
    value: String,
) -> Result<WorkContentHash, WorkRepositoryError> {
    WorkContentHash::parse(value)
        .map_err(|message| WorkRepositoryError::corrupt(entity, std::io::Error::other(message)))
}

pub(super) async fn observe_declared_work(
    repository: &DatabaseWorkRepository,
    observation: WorkObservationQuery,
) -> Result<WorkObservationReport, WorkRepositoryError> {
    let row = query(SELECT_DECLARED_WORK_OBSERVATION_SQL)
        .bind(observation.owner_id.as_str())
        .bind(observation.work_id.as_str())
        .fetch_optional(repository.pool.get())
        .await
        .map_err(|source| {
            WorkRepositoryError::persistence("load declared Work observation", source)
        })?
        .ok_or(WorkRepositoryError::NotFound)?;
    let string = |field: &'static str| {
        row.try_get::<String, _>(field)
            .map_err(|source| WorkRepositoryError::corrupt("declared Work observation", source))
    };
    let optional_string = |field: &'static str| {
        row.try_get::<Option<String>, _>(field)
            .map_err(|source| WorkRepositoryError::corrupt("declared Work observation", source))
    };
    let integer = |field: &'static str| {
        row.try_get::<i64, _>(field)
            .map_err(|source| WorkRepositoryError::corrupt("declared Work observation", source))
    };
    let optional_integer = |field: &'static str| {
        row.try_get::<Option<i64>, _>(field)
            .map_err(|source| WorkRepositoryError::corrupt("declared Work observation", source))
    };
    let count = |field: &'static str| {
        row.try_get::<i32, _>(field)
            .map_err(|source| WorkRepositoryError::corrupt("declared Work observation", source))
    };

    let work_id = super::WorkId::parse(string("work_id")?)
        .map_err(|source| WorkRepositoryError::corrupt("Work", source))?;
    let work_revision = WorkRevision::new(integer("work_revision")?)
        .map_err(|source| WorkRepositoryError::corrupt("Work", source))?;
    let current_goal_revision = GoalRevision::new(integer("current_goal_revision")?)
        .map_err(|source| WorkRepositoryError::corrupt("Work", source))?;
    let event_head = super::WorkEventSeq::new(integer("event_head")?)
        .map_err(|source| WorkRepositoryError::corrupt("Work event sequence", source))?;
    let goal_revision = GoalRevision::new(integer("goal_revision")?)
        .map_err(|source| WorkRepositoryError::corrupt("Goal revision", source))?;
    if goal_revision != current_goal_revision {
        return Err(WorkRepositoryError::corrupt(
            "Goal revision",
            std::io::Error::other("joined Goal revision does not match the Work pointer"),
        ));
    }
    let branch_work_id = super::WorkId::parse(string("branch_work_id")?)
        .map_err(|source| WorkRepositoryError::corrupt("Work branch", source))?;
    if branch_work_id != work_id {
        return Err(WorkRepositoryError::corrupt(
            "Work branch",
            std::io::Error::other("delivery branch belongs to a different Work"),
        ));
    }
    let branch_goal_revision = GoalRevision::new(integer("goal_revision_ref")?)
        .map_err(|source| WorkRepositoryError::corrupt("Work branch", source))?;
    let current_graph_revision = GraphRevision::new(integer("current_graph_revision")?)
        .map_err(|source| WorkRepositoryError::corrupt("Work branch", source))?;
    let graph_revision = GraphRevision::new(integer("graph_revision")?)
        .map_err(|source| WorkRepositoryError::corrupt("graph revision", source))?;
    if graph_revision != current_graph_revision {
        return Err(WorkRepositoryError::corrupt(
            "graph revision",
            std::io::Error::other("joined graph revision does not match the branch pointer"),
        ));
    }

    let basis_graph_revision = GraphRevision::new(integer("basis_graph_revision")?)
        .map_err(|source| WorkRepositoryError::corrupt("Work branch", source))?;
    if current_graph_revision < basis_graph_revision {
        return Err(WorkRepositoryError::corrupt(
            "Work branch",
            std::io::Error::other("current graph revision precedes the branch basis"),
        ));
    }
    let origin_branch_id = optional_string("origin_branch_id")?
        .map(WorkBranchId::parse)
        .transpose()
        .map_err(|source| WorkRepositoryError::corrupt("Work branch", source))?;
    let fork_cursor = optional_string("fork_cursor")?
        .map(ForkCursorRef::parse)
        .transpose()
        .map_err(|source| WorkRepositoryError::corrupt("Work branch", source))?;
    if origin_branch_id.is_some() != fork_cursor.is_some() {
        return Err(WorkRepositoryError::corrupt(
            "Work branch",
            std::io::Error::other("fork origin and cursor must be present together"),
        ));
    }
    let work_created_at =
        super::repository::decode_timestamp("Work", "created_at", string("work_created_at")?)?;
    let work_archived_at = super::repository::optional_timestamp(
        "Work",
        "archived_at",
        optional_string("work_archived_at")?,
    )?;
    if work_archived_at.is_some_and(|archived_at| archived_at < work_created_at) {
        return Err(WorkRepositoryError::corrupt(
            "Work",
            std::io::Error::other("archive timestamp precedes creation"),
        ));
    }
    let branch_created_at = super::repository::decode_timestamp(
        "Work branch",
        "created_at",
        string("branch_created_at")?,
    )?;
    let branch_archived_at = super::repository::optional_timestamp(
        "Work branch",
        "archived_at",
        optional_string("branch_archived_at")?,
    )?;
    if branch_archived_at.is_some_and(|archived_at| archived_at < branch_created_at) {
        return Err(WorkRepositoryError::corrupt(
            "Work branch",
            std::io::Error::other("archive timestamp precedes creation"),
        ));
    }
    let item_count = bounded_count(
        "graph revision",
        count("graph_item_count")?,
        super::graph::WORK_GRAPH_MAX_ITEMS as u16,
    )?;
    let edge_count = bounded_count(
        "graph revision",
        count("graph_edge_count")?,
        super::graph::WORK_GRAPH_MAX_EDGES as u16,
    )?;
    let maximum_dag_edges = item_count.saturating_mul(item_count.saturating_sub(1)) / 2;
    if edge_count > maximum_dag_edges {
        return Err(WorkRepositoryError::corrupt(
            "graph revision",
            std::io::Error::other("edge count exceeds a simple directed acyclic graph"),
        ));
    }
    let branch_id = WorkBranchId::parse(string("branch_id")?)
        .map_err(|source| WorkRepositoryError::corrupt("Work branch", source))?;
    let branch_revision = WorkBranchRevision::new(integer("branch_revision")?)
        .map_err(|source| WorkRepositoryError::corrupt("Work branch", source))?;
    let goal_alignment = alignment(
        "Work branch Goal basis",
        branch_goal_revision.get(),
        current_goal_revision.get(),
    )?;
    let subject_revision = match (
        optional_integer("subject_graph_revision")?,
        optional_string("subject_ref")?,
        optional_string("subject_revision")?,
    ) {
        (None, None, None) => None,
        (Some(revision), Some(reference), Some(hash)) => {
            let revision = GraphRevision::new(revision)
                .map_err(|source| WorkRepositoryError::corrupt("Work branch subject", source))?;
            if revision > current_graph_revision {
                return Err(WorkRepositoryError::corrupt(
                    "Work branch subject",
                    std::io::Error::other("subject graph revision is ahead of the branch"),
                ));
            }
            super::WorkSubjectRef::parse(reference)
                .map_err(|source| WorkRepositoryError::corrupt("Work branch subject", source))?;
            let hash = content_hash("Work branch subject", hash)?;
            (revision == current_graph_revision).then_some(hash)
        }
        _ => {
            return Err(WorkRepositoryError::corrupt(
                "Work branch subject",
                std::io::Error::other("incomplete branch subject"),
            ));
        }
    };
    let delivery = WorkDeliverySummary::derive(
        goal_alignment == RevisionAlignment::Current,
        subject_revision,
    );
    let overview = WorkOverview {
        work_id: work_id.clone(),
        work_revision,
        project_id: optional_string("project_id")?
            .map(ProjectId::parse)
            .transpose()
            .map_err(|source| WorkRepositoryError::corrupt("Work", source))?,
        original_intent_ref: OriginalIntentRef::parse(string("original_intent_ref")?)
            .map_err(|source| WorkRepositoryError::corrupt("Work", source))?,
        goal: WorkGoalOverview {
            revision: goal_revision,
            goal: WorkGoal::parse(string("goal_text")?)
                .map_err(|source| WorkRepositoryError::corrupt("Goal revision", source))?,
        },
        delivery_branch: WorkBranchOverview {
            work_id: work_id.clone(),
            branch_id,
            branch_revision,
            origin_branch_id,
            fork_cursor,
            goal_revision_ref: branch_goal_revision,
            goal_alignment,
            basis_graph_revision,
            current_graph_revision,
            retention_state: retention_state(branch_archived_at.is_some()),
            created_at: branch_created_at,
            archived_at: branch_archived_at,
        },
        graph: WorkGraphSummary {
            revision: graph_revision,
            item_count,
            edge_count,
            manifest_hash: content_hash("graph revision", string("graph_manifest_hash")?)?,
        },
        delivery,
        event_head,
        retention_state: retention_state(work_archived_at.is_some()),
        created_at: work_created_at,
        archived_at: work_archived_at,
    };
    WorkObservationReport::from_overview(overview)
        .map_err(|source| WorkRepositoryError::corrupt("Work observation report", source))
}
