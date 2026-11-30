use super::{
    AppliedWorkPlanPatch, GoalRevision, GraphRevision, InternalSessionId, NewWorkPlanProposal,
    OriginalIntentRef, ProjectId, WorkBranchId, WorkBranchRecord, WorkBranchRecordParts,
    WorkBranchRevision, WorkBranchSubject, WorkBranchSubjectChange, WorkChangeRef, WorkDomainError,
    WorkEventPage, WorkEventQuery, WorkGoal, WorkId, WorkItemRevisionRef, WorkObservationQuery,
    WorkObservationReport, WorkOwnerId, WorkPlanContext, WorkRecord, WorkRecordParts, WorkRevision,
    WorkSessionPlanBinding, WorkTaskExecutionSnapshot, WorkTaskGraphPage, WorkTaskGraphQuery,
};
use astra_core::SharedPool;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::Serialize;
use sha2::{Digest, Sha256};
use sqlx::{MySql, Row, Transaction, query};
use thiserror::Error;

const GENESIS_MANIFEST_SCHEMA_VERSION: u32 = 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkConflictResource {
    WorkIdentity,
    InternalSessionIdentity,
    BranchSessionBinding,
    GraphRevision,
    WorkItemIdentity,
    WorkItemRevision,
    WorkEventSequence,
    WorkEventIdentity,
    WorkProposalIdentity,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkProposalBasisResource {
    ProposalPayloadHash,
    BranchIdentity,
    WorkRevision,
    GoalRevision,
    BranchGoalRevision,
    BranchRevision,
    GraphRevision,
    WorkItemRevision,
    DependencyEndpoint,
    DependencyIdentity,
    NewItemIdentity,
}

#[derive(Debug, Error)]
pub enum WorkRepositoryError {
    #[error("invalid Work mutation: {source}")]
    InvalidMutation {
        #[source]
        source: WorkDomainError,
    },
    #[error("Work was not found")]
    NotFound,
    #[error("the existing session cannot be bound to a Work")]
    SessionNotBindable,
    #[error("the existing session has an active run")]
    SessionBusy,
    #[error("canonical Work identity conflict: {resource:?}")]
    Conflict { resource: WorkConflictResource },
    #[error("corrupt persisted {entity}: {source}")]
    Corrupt {
        entity: &'static str,
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },
    #[error("Work repository {operation} failed: {source}")]
    Persistence {
        operation: &'static str,
        #[source]
        source: sqlx::Error,
    },
    #[error("failed to encode canonical {entity}: {source}")]
    ManifestEncoding {
        entity: &'static str,
        #[source]
        source: serde_json::Error,
    },
    #[error("Work is archived")]
    Archived,
    #[error("the delivery branch cannot be archived until another branch is selected")]
    DeliveryBranchProtected,
    #[error("an active run still owns the branch session")]
    BranchActive,
    #[error("the Work branch has a durable deletion in progress")]
    BranchDeleting,
    #[error("branch retention has a stale or incoherent {resource:?} basis")]
    StaleBranchRetention {
        resource: super::WorkBranchRetentionBasisResource,
    },
    #[error("delivery branch selection has a stale or incoherent {resource:?} basis")]
    StaleDeliverySelection {
        resource: super::WorkDeliverySelectionBasisResource,
    },
    #[error(
        "stale graph change: expected branch r{expected_branch_revision:?}/graph r{expected_graph_revision:?}, found branch r{actual_branch_revision:?}/graph r{actual_graph_revision:?}"
    )]
    StaleGraphRevision {
        expected_branch_revision: WorkBranchRevision,
        actual_branch_revision: WorkBranchRevision,
        expected_graph_revision: GraphRevision,
        actual_graph_revision: GraphRevision,
    },
    #[error(
        "stale branch subject basis: expected branch r{expected_branch_revision:?}/graph r{expected_graph_revision:?}, found branch r{actual_branch_revision:?}/graph r{actual_graph_revision:?}"
    )]
    StaleSubjectBasis {
        expected_branch_revision: WorkBranchRevision,
        actual_branch_revision: WorkBranchRevision,
        expected_graph_revision: GraphRevision,
        actual_graph_revision: GraphRevision,
    },
    #[error("graph references missing immutable WorkItem revisions: {missing:?}")]
    MissingWorkItemRevisions { missing: Vec<WorkItemRevisionRef> },
    #[error(
        "Work event cursor {through_event_seq} is ahead of the committed event head {event_head}"
    )]
    EventCursorAhead {
        through_event_seq: i64,
        event_head: i64,
    },
    #[error("Work proposal has a stale or incoherent {resource:?} basis")]
    InvalidWorkProposalBasis { resource: WorkProposalBasisResource },
    #[error(
        "Task Graph page is pinned to graph r{expected_graph_revision:?}, branch is at r{actual_graph_revision:?}"
    )]
    StaleTaskGraphRevision {
        expected_graph_revision: GraphRevision,
        actual_graph_revision: GraphRevision,
    },
    #[error(
        "Task Graph cursor is outside the pinned graph: item {item_offset}/{item_count}, dependency {dependency_offset}/{dependency_count}"
    )]
    TaskGraphCursorAhead {
        item_offset: u16,
        item_count: u16,
        dependency_offset: u16,
        dependency_count: u16,
    },
}

impl WorkRepositoryError {
    pub(super) fn persistence(operation: &'static str, source: sqlx::Error) -> Self {
        Self::Persistence { operation, source }
    }

    pub(super) fn insert(
        operation: &'static str,
        resource: WorkConflictResource,
        source: sqlx::Error,
    ) -> Self {
        if source
            .as_database_error()
            .is_some_and(|error| error.is_unique_violation())
        {
            Self::Conflict { resource }
        } else {
            Self::persistence(operation, source)
        }
    }

    pub(super) fn corrupt(
        entity: &'static str,
        source: impl std::error::Error + Send + Sync + 'static,
    ) -> Self {
        Self::Corrupt {
            entity,
            source: Box::new(source),
        }
    }
}

pub(super) fn invalid_mutation(source: WorkDomainError) -> WorkRepositoryError {
    WorkRepositoryError::InvalidMutation { source }
}

pub(super) async fn rollback_transaction(
    transaction: Transaction<'_, MySql>,
    operation: &'static str,
    original_error: WorkRepositoryError,
) -> WorkRepositoryError {
    match transaction.rollback().await {
        Ok(()) => original_error,
        Err(source) => WorkRepositoryError::persistence(operation, source),
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkGenesisParts {
    pub owner_id: WorkOwnerId,
    pub work_id: WorkId,
    pub branch_id: WorkBranchId,
    pub session_id: InternalSessionId,
    pub project_id: Option<ProjectId>,
    pub original_intent_ref: OriginalIntentRef,
    pub goal: WorkGoal,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkGenesis {
    owner_id: WorkOwnerId,
    work_id: WorkId,
    branch_id: WorkBranchId,
    session_id: InternalSessionId,
    project_id: Option<ProjectId>,
    original_intent_ref: OriginalIntentRef,
    goal: WorkGoal,
    root_item: super::NewWorkItem,
}

impl WorkGenesis {
    /// Build the one canonical initial shape for every Work.
    ///
    /// The root milestone is deterministic and minimal. It keeps short Work
    /// representable without inventing model-authored subtasks or allowing an
    /// empty graph to look complete.
    pub fn new(parts: WorkGenesisParts) -> Result<Self, WorkDomainError> {
        let WorkGenesisParts {
            owner_id,
            work_id,
            branch_id,
            session_id,
            project_id,
            original_intent_ref,
            goal,
        } = parts;
        let root_item = super::NewWorkItem {
            item_id: super::WorkItemId::root(),
            kind: super::WorkItemKind::Milestone,
            objective: super::WorkItemText::parse(goal.as_str())?,
            expected_result: super::WorkItemText::parse("The Work goal has a reviewable outcome.")?,
        };
        Ok(Self {
            owner_id,
            work_id,
            branch_id,
            session_id,
            project_id,
            original_intent_ref,
            goal,

            root_item,
        })
    }

    /// Reuse an owner-visible conversation as the Work branch conversation.
    ///
    /// Eligibility and ownership are deliberately enforced by the repository
    /// in the same transaction that creates the Work. This method only changes
    /// the proposed genesis identity; it does not make a session bindable.
    pub fn in_session(mut self, session_id: InternalSessionId) -> Self {
        self.session_id = session_id;
        self
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CreatedWork {
    pub work: WorkRecord,
    pub delivery_branch: WorkBranchRecord,
}

#[async_trait]
pub trait WorkRepository: Send + Sync {
    async fn create_genesis(
        &self,
        genesis: WorkGenesis,
    ) -> Result<CreatedWork, WorkRepositoryError>;

    /// Create canonical Work state around an existing active, idle session.
    /// The owner/session check, execution-slot check, and branch binding are
    /// one transaction so a turn cannot race the promotion boundary.
    async fn create_genesis_in_existing_session(
        &self,
        genesis: WorkGenesis,
    ) -> Result<CreatedWork, WorkRepositoryError>;

    /// Promote the conversation while its exact current run owns the session
    /// execution slot. This is the model-tool path: a different or missing run
    /// identity fails closed, so Work creation cannot race another writer.
    async fn create_genesis_in_running_session(
        &self,
        genesis: WorkGenesis,
        run_id: &str,
    ) -> Result<CreatedWork, WorkRepositoryError>;

    async fn load(
        &self,
        owner_id: &WorkOwnerId,
        work_id: &WorkId,
    ) -> Result<CreatedWork, WorkRepositoryError>;

    async fn list_catalog(
        &self,
        query: super::WorkCatalogQuery,
    ) -> Result<super::WorkCatalogPage, WorkRepositoryError>;

    async fn set_branch_subject(
        &self,
        change: WorkBranchSubjectChange,
    ) -> Result<WorkBranchSubject, WorkRepositoryError>;

    async fn invalidate_branch_subject(
        &self,
        invalidation: super::WorkBranchSubjectInvalidation,
    ) -> Result<WorkBranchRevision, WorkRepositoryError>;

    async fn load_branch_subject(
        &self,
        owner_id: &WorkOwnerId,
        work_id: &WorkId,
        branch_id: &WorkBranchId,
    ) -> Result<Option<WorkBranchSubject>, WorkRepositoryError>;

    async fn apply_plan_patch(
        &self,
        proposal: NewWorkPlanProposal,
    ) -> Result<AppliedWorkPlanPatch, WorkRepositoryError>;

    async fn load_applied_plan_patch(
        &self,
        owner_id: &WorkOwnerId,
        work_id: &WorkId,
        proposal_id: &super::WorkProposalId,
        source_ref: &WorkChangeRef,
    ) -> Result<Option<AppliedWorkPlanPatch>, WorkRepositoryError>;

    async fn load_plan_context_for_session(
        &self,
        owner_id: &WorkOwnerId,
        session_id: &InternalSessionId,
    ) -> Result<WorkPlanContext, WorkRepositoryError>;

    /// Server-internal, coherent full-graph execution view for selecting the
    /// next foreground Work task. This is not a client pagination surface.
    async fn load_task_execution_snapshot_for_session(
        &self,
        owner_id: &WorkOwnerId,
        session_id: &InternalSessionId,
    ) -> Result<WorkTaskExecutionSnapshot, WorkRepositoryError>;

    async fn load_task_graph_page(
        &self,
        query: WorkTaskGraphQuery,
    ) -> Result<WorkTaskGraphPage, WorkRepositoryError>;

    async fn load_session_item_runtime_binding(
        &self,
        owner_id: &WorkOwnerId,
        session_id: &InternalSessionId,
        work_id: &WorkId,
        branch_id: &WorkBranchId,
        item: &super::WorkItemRevisionRef,
    ) -> Result<WorkSessionPlanBinding, WorkRepositoryError>;

    async fn load_session_plan_binding(
        &self,
        owner_id: &WorkOwnerId,
        session_id: &InternalSessionId,
    ) -> Result<WorkSessionPlanBinding, WorkRepositoryError>;

    async fn load_branch_runtime_binding(
        &self,
        owner_id: &WorkOwnerId,
        work_id: &WorkId,
        branch_id: &WorkBranchId,
    ) -> Result<super::WorkBranchRuntimeBinding, WorkRepositoryError>;

    async fn observe_declared_work(
        &self,
        observation: WorkObservationQuery,
    ) -> Result<WorkObservationReport, WorkRepositoryError>;

    async fn select_delivery_branch(
        &self,
        selection: super::WorkDeliverySelection,
    ) -> Result<super::WorkDeliverySelectionReceipt, WorkRepositoryError>;

    async fn change_branch_retention(
        &self,
        change: super::WorkBranchRetentionChange,
    ) -> Result<super::WorkBranchRetentionReceipt, WorkRepositoryError>;

    async fn list_events(
        &self,
        query: WorkEventQuery,
    ) -> Result<WorkEventPage, WorkRepositoryError>;
}

#[derive(Clone, Debug)]
pub struct DatabaseWorkRepository {
    pub(super) pool: SharedPool,
}

impl DatabaseWorkRepository {
    pub fn new(pool: SharedPool) -> Self {
        Self { pool }
    }
}

#[derive(Serialize)]
struct GenesisGraphManifestV1<'a> {
    schema_version: u32,
    item_revisions: &'a [super::WorkItemRevisionRef],
    edges: &'a [super::WorkItemEdge],
}

pub(super) fn canonical_json(
    entity: &'static str,
    value: &impl Serialize,
) -> Result<String, WorkRepositoryError> {
    serde_json::to_string(value)
        .map_err(|source| WorkRepositoryError::ManifestEncoding { entity, source })
}

pub(super) fn content_hash(payload: &str) -> String {
    format!("sha256:{:x}", Sha256::digest(payload.as_bytes()))
}

struct GenesisManifests {
    graph_hash: String,
    item_manifest: String,
    edge_manifest: String,
}

fn genesis_manifests(
    root_item: &super::NewWorkItem,
) -> Result<GenesisManifests, WorkRepositoryError> {
    let item_revisions = [super::WorkItemRevisionRef {
        item_id: root_item.item_id.clone(),
        revision: super::WorkItemRevision::INITIAL,
    }];
    let edges: [super::WorkItemEdge; 0] = [];
    let item_manifest = canonical_json("WorkItem revision manifest", &item_revisions)?;
    let edge_manifest = canonical_json("WorkItem edge manifest", &edges)?;
    let graph_manifest = canonical_json(
        "graph manifest",
        &GenesisGraphManifestV1 {
            schema_version: GENESIS_MANIFEST_SCHEMA_VERSION,
            item_revisions: &item_revisions,
            edges: &edges,
        },
    )?;
    Ok(GenesisManifests {
        graph_hash: content_hash(&graph_manifest),
        item_manifest,
        edge_manifest,
    })
}

async fn insert_genesis_rows(
    transaction: &mut Transaction<'_, MySql>,
    genesis: &WorkGenesis,
    create_session: bool,
) -> Result<(), WorkRepositoryError> {
    let owner_id = genesis.owner_id.as_str();
    let work_id = genesis.work_id.as_str();
    let branch_id = genesis.branch_id.as_str();
    let session_id = genesis.session_id.as_str();
    let project_id = genesis.project_id.as_ref().map(ProjectId::as_str);
    let manifests = genesis_manifests(&genesis.root_item)?;
    let genesis_source = super::WorkChangeRef::parse(genesis.original_intent_ref.as_str())
        .map_err(invalid_mutation)?;

    query(
        "INSERT INTO works
         (owner_id, work_id, work_revision, project_id, original_intent_ref, goal_text,
          current_goal_revision, delivery_branch_id)
         VALUES (?, ?, 1, ?, ?, ?, 1, ?)",
    )
    .bind(owner_id)
    .bind(work_id)
    .bind(project_id)
    .bind(genesis.original_intent_ref.as_str())
    .bind(genesis.goal.as_str())
    .bind(branch_id)
    .execute(&mut **transaction)
    .await
    .map_err(|source| {
        WorkRepositoryError::insert("insert Work", WorkConflictResource::WorkIdentity, source)
    })?;

    if create_session {
        query(
            "INSERT INTO agent_sessions
             (session_id, user_id, agent_id, title, status, event_count, metadata,
              project_id, created_at, updated_at, last_active_at)
             VALUES (?, ?, NULL, NULL, 'active', 0, NULL, ?, NOW(6), NOW(6), NOW(6))",
        )
        .bind(session_id)
        .bind(owner_id)
        .bind(project_id)
        .execute(&mut **transaction)
        .await
        .map_err(|source| {
            WorkRepositoryError::insert(
                "insert internal session",
                WorkConflictResource::InternalSessionIdentity,
                source,
            )
        })?;
    }

    query(
        "INSERT INTO work_item_revisions
         (owner_id, work_id, item_id, revision, parent_revision, item_kind, objective,
          expected_result, declaration_state, source_ref)
         VALUES (?, ?, ?, 1, NULL, ?, ?, ?, 'active', ?)",
    )
    .bind(owner_id)
    .bind(work_id)
    .bind(genesis.root_item.item_id.as_str())
    .bind(genesis.root_item.kind.as_str())
    .bind(genesis.root_item.objective.as_str())
    .bind(genesis.root_item.expected_result.as_str())
    .bind(genesis.original_intent_ref.as_str())
    .execute(&mut **transaction)
    .await
    .map_err(|source| {
        WorkRepositoryError::insert(
            "insert root WorkItem revision",
            WorkConflictResource::WorkItemIdentity,
            source,
        )
    })?;

    query(
        "INSERT INTO work_graph_revisions
         (owner_id, work_id, revision, parent_revision, item_revision_manifest_json,
          edge_manifest_json, manifest_hash, item_count, edge_count, patch_ref, patch_hash,
          actor_kind, actor_id, reason)
         VALUES (?, ?, 1, NULL, ?, ?, ?, 1, 0, NULL, NULL, 'system', 'astra', 'work_genesis')",
    )
    .bind(owner_id)
    .bind(work_id)
    .bind(manifests.item_manifest)
    .bind(manifests.edge_manifest)
    .bind(manifests.graph_hash)
    .execute(&mut **transaction)
    .await
    .map_err(|source| {
        WorkRepositoryError::insert(
            "insert initial graph revision",
            WorkConflictResource::GraphRevision,
            source,
        )
    })?;

    query(
        "INSERT INTO work_branches
         (owner_id, work_id, branch_id, branch_revision, session_id,
          origin_branch_id, fork_cursor, goal_revision_ref,
          basis_graph_revision, current_graph_revision)
         VALUES (?, ?, ?, 1, ?, NULL, NULL, 1, 1, 1)",
    )
    .bind(owner_id)
    .bind(work_id)
    .bind(branch_id)
    .bind(session_id)
    .execute(&mut **transaction)
    .await
    .map_err(|source| {
        WorkRepositoryError::insert(
            "bind initial Work branch",
            WorkConflictResource::BranchSessionBinding,
            source,
        )
    })?;

    super::events_repository::insert_genesis_event(
        transaction,
        &super::events::NewWorkEvent {
            owner_id: genesis.owner_id.clone(),
            work_id: genesis.work_id.clone(),
            branch_id: Some(genesis.branch_id.clone()),
            kind: super::WorkEventKind::WorkCreated,
            work_revision: Some(WorkRevision::INITIAL),
            goal_revision: Some(GoalRevision::INITIAL),
            branch_revision: Some(WorkBranchRevision::INITIAL),
            graph_revision: Some(GraphRevision::INITIAL),
            source_ref: genesis_source,
        },
    )
    .await?;

    Ok(())
}

const SELECT_WORK_WITH_DELIVERY_BRANCH_SQL: &str = "SELECT
    w.owner_id,
    w.work_id,
    w.work_revision,
    w.project_id,
    w.original_intent_ref,
    w.current_goal_revision,
    w.delivery_branch_id,
    DATE_FORMAT(w.created_at, '%Y-%m-%dT%H:%i:%s.%fZ') AS work_created_at,
    DATE_FORMAT(w.archived_at, '%Y-%m-%dT%H:%i:%s.%fZ') AS work_archived_at,
    b.work_id AS branch_work_id,
    b.branch_id,
    b.branch_revision,
    b.session_id,
    b.origin_branch_id,
    b.fork_cursor,
    b.goal_revision_ref,
    b.basis_graph_revision,
    b.current_graph_revision,
    DATE_FORMAT(b.created_at, '%Y-%m-%dT%H:%i:%s.%fZ') AS branch_created_at,
    DATE_FORMAT(b.archived_at, '%Y-%m-%dT%H:%i:%s.%fZ') AS branch_archived_at
    FROM works w
    LEFT JOIN work_branches b
      ON b.owner_id = w.owner_id
     AND b.work_id = w.work_id
     AND b.branch_id = w.delivery_branch_id
    WHERE w.owner_id = ? AND w.work_id = ?
    LIMIT 1";

pub(super) fn decode_timestamp(
    entity: &'static str,
    field: &'static str,
    value: String,
) -> Result<DateTime<Utc>, WorkRepositoryError> {
    DateTime::parse_from_rfc3339(&value)
        .map(|value| value.with_timezone(&Utc))
        .map_err(|source| {
            WorkRepositoryError::corrupt(
                entity,
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("invalid {field} timestamp: {source}"),
                ),
            )
        })
}

pub(super) fn optional_timestamp(
    entity: &'static str,
    field: &'static str,
    value: Option<String>,
) -> Result<Option<DateTime<Utc>>, WorkRepositoryError> {
    value
        .map(|value| decode_timestamp(entity, field, value))
        .transpose()
}

fn decode_work(row: &sqlx::mysql::MySqlRow) -> Result<WorkRecord, WorkRepositoryError> {
    let entity = "Work";
    let get = |field: &'static str| {
        row.try_get::<String, _>(field)
            .map_err(|source| WorkRepositoryError::corrupt(entity, source))
    };
    let get_i64 = |field: &'static str| {
        row.try_get::<i64, _>(field)
            .map_err(|source| WorkRepositoryError::corrupt(entity, source))
    };
    let project_id = row
        .try_get::<Option<String>, _>("project_id")
        .map_err(|source| WorkRepositoryError::corrupt(entity, source))?
        .map(|value| {
            ProjectId::parse(value).map_err(|source| WorkRepositoryError::corrupt(entity, source))
        })
        .transpose()?;
    let archived_at = row
        .try_get::<Option<String>, _>("work_archived_at")
        .map_err(|source| WorkRepositoryError::corrupt(entity, source))?;

    WorkRecord::from_parts(WorkRecordParts {
        work_id: WorkId::parse(get("work_id")?)
            .map_err(|source| WorkRepositoryError::corrupt(entity, source))?,
        owner_id: WorkOwnerId::parse(get("owner_id")?)
            .map_err(|source| WorkRepositoryError::corrupt(entity, source))?,
        work_revision: WorkRevision::new(get_i64("work_revision")?)
            .map_err(|source| WorkRepositoryError::corrupt(entity, source))?,
        project_id,
        original_intent_ref: OriginalIntentRef::parse(get("original_intent_ref")?)
            .map_err(|source| WorkRepositoryError::corrupt(entity, source))?,
        current_goal_revision: GoalRevision::new(get_i64("current_goal_revision")?)
            .map_err(|source| WorkRepositoryError::corrupt(entity, source))?,
        delivery_branch_id: WorkBranchId::parse(get("delivery_branch_id")?)
            .map_err(|source| WorkRepositoryError::corrupt(entity, source))?,
        created_at: decode_timestamp(entity, "created_at", get("work_created_at")?)?,
        archived_at: optional_timestamp(entity, "archived_at", archived_at)?,
    })
    .map_err(|source| WorkRepositoryError::corrupt(entity, source))
}

fn decode_branch(row: &sqlx::mysql::MySqlRow) -> Result<WorkBranchRecord, WorkRepositoryError> {
    let entity = "Work branch";
    let get = |field: &'static str| {
        row.try_get::<String, _>(field)
            .map_err(|source| WorkRepositoryError::corrupt(entity, source))
    };
    let get_optional = |field: &'static str| {
        row.try_get::<Option<String>, _>(field)
            .map_err(|source| WorkRepositoryError::corrupt(entity, source))
    };
    let get_i64 = |field: &'static str| {
        row.try_get::<i64, _>(field)
            .map_err(|source| WorkRepositoryError::corrupt(entity, source))
    };
    let archived_at = get_optional("branch_archived_at")?;

    WorkBranchRecord::from_parts(WorkBranchRecordParts {
        work_id: WorkId::parse(get("branch_work_id")?)
            .map_err(|source| WorkRepositoryError::corrupt(entity, source))?,
        branch_id: WorkBranchId::parse(get("branch_id")?)
            .map_err(|source| WorkRepositoryError::corrupt(entity, source))?,
        branch_revision: WorkBranchRevision::new(get_i64("branch_revision")?)
            .map_err(|source| WorkRepositoryError::corrupt(entity, source))?,
        session_id: InternalSessionId::parse(get("session_id")?)
            .map_err(|source| WorkRepositoryError::corrupt(entity, source))?,
        origin_branch_id: get_optional("origin_branch_id")?
            .map(|value| {
                WorkBranchId::parse(value)
                    .map_err(|source| WorkRepositoryError::corrupt(entity, source))
            })
            .transpose()?,
        fork_cursor: get_optional("fork_cursor")?
            .map(|value| {
                super::ForkCursorRef::parse(value)
                    .map_err(|source| WorkRepositoryError::corrupt(entity, source))
            })
            .transpose()?,
        goal_revision_ref: GoalRevision::new(get_i64("goal_revision_ref")?)
            .map_err(|source| WorkRepositoryError::corrupt(entity, source))?,
        basis_graph_revision: GraphRevision::new(get_i64("basis_graph_revision")?)
            .map_err(|source| WorkRepositoryError::corrupt(entity, source))?,
        current_graph_revision: GraphRevision::new(get_i64("current_graph_revision")?)
            .map_err(|source| WorkRepositoryError::corrupt(entity, source))?,
        created_at: decode_timestamp(entity, "created_at", get("branch_created_at")?)?,
        archived_at: optional_timestamp(entity, "archived_at", archived_at)?,
    })
    .map_err(|source| WorkRepositoryError::corrupt(entity, source))
}

async fn load_with_transaction(
    transaction: &mut Transaction<'_, MySql>,
    owner_id: &WorkOwnerId,
    work_id: &WorkId,
) -> Result<CreatedWork, WorkRepositoryError> {
    let row = query(SELECT_WORK_WITH_DELIVERY_BRANCH_SQL)
        .bind(owner_id.as_str())
        .bind(work_id.as_str())
        .fetch_optional(&mut **transaction)
        .await
        .map_err(|source| WorkRepositoryError::persistence("load created Work", source))?
        .ok_or(WorkRepositoryError::NotFound)?;
    let work = decode_work(&row)?;
    let branch = decode_branch(&row)?;
    super::validate_delivery_branch_binding(&work, &branch)
        .map_err(|source| WorkRepositoryError::corrupt("Work delivery binding", source))?;
    Ok(CreatedWork {
        work,
        delivery_branch: branch,
    })
}

async fn lock_bindable_existing_session(
    transaction: &mut Transaction<'_, MySql>,
    genesis: &mut WorkGenesis,
    expected_active_run_id: Option<&str>,
) -> Result<(), WorkRepositoryError> {
    let session = query(
        "SELECT status, project_id
         FROM agent_sessions
         WHERE user_id = ? AND session_id = ?
         FOR UPDATE",
    )
    .bind(genesis.owner_id.as_str())
    .bind(genesis.session_id.as_str())
    .fetch_optional(&mut **transaction)
    .await
    .map_err(|source| {
        WorkRepositoryError::persistence("lock existing session for Work genesis", source)
    })?
    .ok_or(WorkRepositoryError::SessionNotBindable)?;
    let status: String = session
        .try_get("status")
        .map_err(|source| WorkRepositoryError::corrupt("existing Work session status", source))?;
    if status != "active" {
        return Err(WorkRepositoryError::SessionNotBindable);
    }

    if !crate::storage::session_execution_activity(
        transaction,
        genesis.owner_id.as_str(),
        genesis.session_id.as_str(),
        expected_active_run_id,
    )
    .await
    .map_err(|source| WorkRepositoryError::persistence("check existing session execution", source))?
    .is_idle()
    {
        return Err(WorkRepositoryError::SessionBusy);
    }
    if let Some(expected) = expected_active_run_id {
        let owned_coordinator: Option<i32> = sqlx::query_scalar(
            "SELECT 1 FROM agent_runs WHERE user_id = ? AND session_id = ? AND run_id = ?
             AND status = 'running' AND parent_run_id IS NULL AND retry_of IS NULL
             AND delegation_id IS NULL AND agent_id IS NULL
             AND owner_pod_id IS NOT NULL AND owner_lease_expires_at >= NOW(6) LIMIT 1 FOR UPDATE",
        )
        .bind(genesis.owner_id.as_str())
        .bind(genesis.session_id.as_str())
        .bind(expected)
        .fetch_optional(&mut **transaction)
        .await
        .map_err(|source| WorkRepositoryError::persistence("lock Work coordinator", source))?;
        if owned_coordinator.is_none() {
            return Err(WorkRepositoryError::SessionBusy);
        }
    }

    let session_project = session
        .try_get::<Option<String>, _>("project_id")
        .map_err(|source| WorkRepositoryError::corrupt("existing session project", source))?
        .map(ProjectId::parse)
        .transpose()
        .map_err(|source| WorkRepositoryError::corrupt("existing session project", source))?;
    match (&genesis.project_id, &session_project) {
        (Some(proposed), Some(actual)) if proposed != actual => {
            return Err(WorkRepositoryError::SessionNotBindable);
        }
        (Some(_), None) => return Err(WorkRepositoryError::SessionNotBindable),
        (None, project) => genesis.project_id = project.clone(),
        _ => {}
    }
    Ok(())
}

/// Bind the exact admitted coordinator Run to the Work it just created.
///
/// The run is deliberately not assigned to the root WorkItem: establishing
/// and coordinating a plan is not evidence that the user's root outcome was
/// executed. Concrete item attempts acquire their own revision-pinned binding
/// when the coordinator starts them.
async fn bind_running_session_run(
    transaction: &mut Transaction<'_, MySql>,
    genesis: &WorkGenesis,
    run_id: &str,
) -> Result<(), WorkRepositoryError> {
    let result = query(
        "UPDATE agent_runs
         SET work_id = ?, work_branch_id = ?, work_graph_revision = ?, updated_at = NOW(6)
         WHERE user_id = ? AND session_id = ? AND run_id = ?
           AND status = 'running'
           AND work_id IS NULL AND work_branch_id IS NULL AND work_graph_revision IS NULL
           AND work_item_id IS NULL AND work_item_revision IS NULL
           AND work_item_attempt_id IS NULL",
    )
    .bind(genesis.work_id.as_str())
    .bind(genesis.branch_id.as_str())
    .bind(GraphRevision::INITIAL.get())
    .bind(genesis.owner_id.as_str())
    .bind(genesis.session_id.as_str())
    .bind(run_id)
    .execute(&mut **transaction)
    .await
    .map_err(|source| {
        WorkRepositoryError::persistence("bind running session run to Work genesis", source)
    })?;
    if result.rows_affected() != 1 {
        // Admission establishes the exact live coordinator. Requiring
        // its exact unbound durable row prevents a Work that subsequent child
        // runs cannot inherit and prevents rebinding an existing run lineage.
        return Err(WorkRepositoryError::SessionBusy);
    }
    Ok(())
}

#[async_trait]
impl WorkRepository for DatabaseWorkRepository {
    async fn create_genesis(
        &self,
        genesis: WorkGenesis,
    ) -> Result<CreatedWork, WorkRepositoryError> {
        let mut transaction = self.pool.get().begin().await.map_err(|source| {
            WorkRepositoryError::persistence("begin genesis transaction", source)
        })?;
        if let Err(error) = insert_genesis_rows(&mut transaction, &genesis, true).await {
            return Err(
                rollback_transaction(transaction, "rollback genesis transaction", error).await,
            );
        }
        let created =
            load_with_transaction(&mut transaction, &genesis.owner_id, &genesis.work_id).await?;
        transaction.commit().await.map_err(|source| {
            WorkRepositoryError::persistence("commit genesis transaction", source)
        })?;
        Ok(created)
    }

    async fn create_genesis_in_existing_session(
        &self,
        mut genesis: WorkGenesis,
    ) -> Result<CreatedWork, WorkRepositoryError> {
        let mut transaction = self.pool.get().begin().await.map_err(|source| {
            WorkRepositoryError::persistence("begin existing-session genesis transaction", source)
        })?;
        if let Err(error) =
            lock_bindable_existing_session(&mut transaction, &mut genesis, None).await
        {
            return Err(rollback_transaction(
                transaction,
                "rollback existing-session genesis transaction",
                error,
            )
            .await);
        }
        if let Err(error) = insert_genesis_rows(&mut transaction, &genesis, false).await {
            return Err(rollback_transaction(
                transaction,
                "rollback existing-session genesis transaction",
                error,
            )
            .await);
        }
        let created =
            load_with_transaction(&mut transaction, &genesis.owner_id, &genesis.work_id).await?;
        transaction.commit().await.map_err(|source| {
            WorkRepositoryError::persistence("commit existing-session genesis transaction", source)
        })?;
        Ok(created)
    }

    async fn create_genesis_in_running_session(
        &self,
        mut genesis: WorkGenesis,
        run_id: &str,
    ) -> Result<CreatedWork, WorkRepositoryError> {
        if run_id.trim().is_empty() {
            return Err(WorkRepositoryError::SessionBusy);
        }
        let mut transaction = self.pool.get().begin().await.map_err(|source| {
            WorkRepositoryError::persistence("begin running-session genesis transaction", source)
        })?;
        if let Err(error) =
            lock_bindable_existing_session(&mut transaction, &mut genesis, Some(run_id)).await
        {
            return Err(rollback_transaction(
                transaction,
                "rollback running-session genesis transaction",
                error,
            )
            .await);
        }
        if let Err(error) = insert_genesis_rows(&mut transaction, &genesis, false).await {
            return Err(rollback_transaction(
                transaction,
                "rollback running-session genesis transaction",
                error,
            )
            .await);
        }
        if let Err(error) = bind_running_session_run(&mut transaction, &genesis, run_id).await {
            return Err(rollback_transaction(
                transaction,
                "rollback running-session run binding transaction",
                error,
            )
            .await);
        }
        let created =
            load_with_transaction(&mut transaction, &genesis.owner_id, &genesis.work_id).await?;
        transaction.commit().await.map_err(|source| {
            WorkRepositoryError::persistence("commit running-session genesis transaction", source)
        })?;
        Ok(created)
    }

    async fn load(
        &self,
        owner_id: &WorkOwnerId,
        work_id: &WorkId,
    ) -> Result<CreatedWork, WorkRepositoryError> {
        let row = query(SELECT_WORK_WITH_DELIVERY_BRANCH_SQL)
            .bind(owner_id.as_str())
            .bind(work_id.as_str())
            .fetch_optional(self.pool.get())
            .await
            .map_err(|source| WorkRepositoryError::persistence("load Work", source))?
            .ok_or(WorkRepositoryError::NotFound)?;
        let work = decode_work(&row)?;
        let branch = decode_branch(&row)?;
        super::validate_delivery_branch_binding(&work, &branch)
            .map_err(|source| WorkRepositoryError::corrupt("Work delivery binding", source))?;
        Ok(CreatedWork {
            work,
            delivery_branch: branch,
        })
    }

    async fn list_catalog(
        &self,
        query: super::WorkCatalogQuery,
    ) -> Result<super::WorkCatalogPage, WorkRepositoryError> {
        super::catalog_repository::list_catalog(self, query).await
    }

    async fn set_branch_subject(
        &self,
        change: WorkBranchSubjectChange,
    ) -> Result<WorkBranchSubject, WorkRepositoryError> {
        super::subject_repository::set_branch_subject(self, change).await
    }

    async fn invalidate_branch_subject(
        &self,
        invalidation: super::WorkBranchSubjectInvalidation,
    ) -> Result<WorkBranchRevision, WorkRepositoryError> {
        super::subject_repository::invalidate_branch_subject(self, invalidation).await
    }

    async fn load_branch_subject(
        &self,
        owner_id: &WorkOwnerId,
        work_id: &WorkId,
        branch_id: &WorkBranchId,
    ) -> Result<Option<WorkBranchSubject>, WorkRepositoryError> {
        super::subject_repository::load_branch_subject(self, owner_id, work_id, branch_id).await
    }

    async fn apply_plan_patch(
        &self,
        proposal: NewWorkPlanProposal,
    ) -> Result<AppliedWorkPlanPatch, WorkRepositoryError> {
        super::plan_patch_repository::apply_plan_patch(self, proposal).await
    }

    async fn load_applied_plan_patch(
        &self,
        owner_id: &WorkOwnerId,
        work_id: &WorkId,
        proposal_id: &super::WorkProposalId,
        source_ref: &WorkChangeRef,
    ) -> Result<Option<AppliedWorkPlanPatch>, WorkRepositoryError> {
        super::plan_patch_repository::load_applied_plan_patch(
            self.pool.get(),
            owner_id,
            work_id,
            proposal_id,
            source_ref,
        )
        .await
    }

    async fn load_plan_context_for_session(
        &self,
        owner_id: &WorkOwnerId,
        session_id: &InternalSessionId,
    ) -> Result<WorkPlanContext, WorkRepositoryError> {
        super::plan_context_repository::load_plan_context_for_session(self, owner_id, session_id)
            .await
    }

    async fn load_task_execution_snapshot_for_session(
        &self,
        owner_id: &WorkOwnerId,
        session_id: &InternalSessionId,
    ) -> Result<WorkTaskExecutionSnapshot, WorkRepositoryError> {
        super::plan_context_repository::load_task_execution_snapshot_for_session(
            self, owner_id, session_id,
        )
        .await
    }

    async fn load_task_graph_page(
        &self,
        query: WorkTaskGraphQuery,
    ) -> Result<WorkTaskGraphPage, WorkRepositoryError> {
        super::plan_context_repository::load_task_graph_page(self, query).await
    }

    async fn load_session_item_runtime_binding(
        &self,
        owner_id: &WorkOwnerId,
        session_id: &InternalSessionId,
        work_id: &WorkId,
        branch_id: &WorkBranchId,
        item: &super::WorkItemRevisionRef,
    ) -> Result<WorkSessionPlanBinding, WorkRepositoryError> {
        super::plan_context_repository::load_session_item_runtime_binding(
            self, owner_id, session_id, work_id, branch_id, item,
        )
        .await
    }

    async fn load_session_plan_binding(
        &self,
        owner_id: &WorkOwnerId,
        session_id: &InternalSessionId,
    ) -> Result<WorkSessionPlanBinding, WorkRepositoryError> {
        super::plan_context_repository::load_session_plan_binding(self, owner_id, session_id).await
    }

    async fn load_branch_runtime_binding(
        &self,
        owner_id: &WorkOwnerId,
        work_id: &WorkId,
        branch_id: &WorkBranchId,
    ) -> Result<super::WorkBranchRuntimeBinding, WorkRepositoryError> {
        super::plan_context_repository::load_branch_runtime_binding(
            self, owner_id, work_id, branch_id,
        )
        .await
    }

    async fn observe_declared_work(
        &self,
        observation: WorkObservationQuery,
    ) -> Result<WorkObservationReport, WorkRepositoryError> {
        super::observation_repository::observe_declared_work(self, observation).await
    }

    async fn select_delivery_branch(
        &self,
        selection: super::WorkDeliverySelection,
    ) -> Result<super::WorkDeliverySelectionReceipt, WorkRepositoryError> {
        super::delivery_selection_repository::select_delivery_branch(self, selection).await
    }

    async fn change_branch_retention(
        &self,
        change: super::WorkBranchRetentionChange,
    ) -> Result<super::WorkBranchRetentionReceipt, WorkRepositoryError> {
        super::branch_retention_repository::change_branch_retention(self, change).await
    }

    async fn list_events(
        &self,
        query: WorkEventQuery,
    ) -> Result<WorkEventPage, WorkRepositoryError> {
        super::event_read_repository::list_events(self, query).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn genesis_manifests_are_explicit_versioned_and_content_addressed() {
        let genesis = WorkGenesis::new(WorkGenesisParts {
            owner_id: WorkOwnerId::parse("owner").expect("owner"),
            work_id: WorkId::parse("work").expect("work"),
            branch_id: WorkBranchId::parse("branch").expect("branch"),
            session_id: InternalSessionId::parse("session").expect("session"),
            project_id: None,
            original_intent_ref: OriginalIntentRef::parse("intent").expect("intent"),
            goal: WorkGoal::parse("Ship the canonical Work root.").expect("goal"),
        })
        .expect("genesis");
        let manifests = genesis_manifests(&genesis.root_item).expect("manifests");
        let items: serde_json::Value =
            serde_json::from_str(&manifests.item_manifest).expect("item manifest JSON");

        assert_eq!(manifests.graph_hash.len(), 71);
        assert!(manifests.graph_hash.starts_with("sha256:"));
        assert_eq!(
            items,
            serde_json::json!([{"item_id": "root", "revision": 1}])
        );
        assert_eq!(manifests.edge_manifest, "[]");
    }

    #[test]
    fn genesis_rejects_a_goal_that_cannot_fit_its_canonical_root_item() {
        let result = WorkGenesis::new(WorkGenesisParts {
            owner_id: WorkOwnerId::parse("owner").expect("owner"),
            work_id: WorkId::parse("work").expect("work"),
            branch_id: WorkBranchId::parse("branch").expect("branch"),
            session_id: InternalSessionId::parse("session").expect("session"),
            project_id: None,
            original_intent_ref: OriginalIntentRef::parse("intent").expect("intent"),
            goal: WorkGoal::parse("x".repeat(super::super::WORK_GOAL_MAX_BYTES))
                .expect("valid goal"),
        });
        assert!(matches!(
            result,
            Err(WorkDomainError::InvalidWorkItemText {
                violation: super::super::WorkItemTextViolation::TooLarge { .. }
            })
        ));
    }
}
