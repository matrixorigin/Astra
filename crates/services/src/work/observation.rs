use super::{
    ForkCursorRef, GoalRevision, GraphRevision, OriginalIntentRef, ProjectId, WorkBranchId,
    WorkBranchRevision, WorkEventSeq, WorkGoal, WorkId, WorkOwnerId, WorkRevision,
};
use chrono::{DateTime, Utc};
use serde::Serialize;
use sha2::{Digest, Sha256};

const WORK_OBSERVATION_SCHEMA_VERSION: u16 = 1;

#[derive(Debug, thiserror::Error)]
pub(crate) enum WorkObservationBuildError {
    #[error("Work observation encoding failed")]
    Encoding(#[from] serde_json::Error),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkObservationQuery {
    pub owner_id: WorkOwnerId,
    pub work_id: WorkId,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub struct WorkContentHash(String);

impl WorkContentHash {
    pub fn parse(value: impl Into<String>) -> Result<Self, &'static str> {
        let value = value.into();
        let bytes = value.as_bytes();
        if bytes.len() != 71 || bytes.get(..7) != Some(b"sha256:") {
            return Err("must use the sha256:<64 lowercase hex> format");
        }
        if !bytes[7..]
            .iter()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(byte))
        {
            return Err("must use the sha256:<64 lowercase hex> format");
        }
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkRetentionState {
    Active,
    Archived,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RevisionAlignment {
    Current,
    Behind,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct WorkGoalOverview {
    pub revision: GoalRevision,
    pub goal: WorkGoal,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct WorkGraphSummary {
    pub revision: GraphRevision,
    pub item_count: u16,
    pub edge_count: u16,
    pub manifest_hash: WorkContentHash,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkDeliveryStatus {
    BranchBasisOutOfDate,
    SubjectUnavailable,
    ReadyForReview,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct WorkDeliverySummary {
    pub status: WorkDeliveryStatus,
    pub subject_revision: Option<WorkContentHash>,
}

impl WorkDeliverySummary {
    pub(crate) fn derive(
        branch_basis_current: bool,
        subject_revision: Option<WorkContentHash>,
    ) -> Self {
        let status = if !branch_basis_current {
            WorkDeliveryStatus::BranchBasisOutOfDate
        } else if subject_revision.is_none() {
            WorkDeliveryStatus::SubjectUnavailable
        } else {
            WorkDeliveryStatus::ReadyForReview
        };
        let subject_revision = subject_revision.filter(|_| branch_basis_current);
        Self {
            status,
            subject_revision,
        }
    }
}

/// Public branch projection. Internal session identity is intentionally absent.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct WorkBranchOverview {
    pub work_id: WorkId,
    pub branch_id: WorkBranchId,
    pub branch_revision: WorkBranchRevision,
    pub origin_branch_id: Option<WorkBranchId>,
    pub fork_cursor: Option<ForkCursorRef>,
    pub goal_revision_ref: GoalRevision,
    pub goal_alignment: RevisionAlignment,
    pub basis_graph_revision: GraphRevision,
    pub current_graph_revision: GraphRevision,
    pub retention_state: WorkRetentionState,
    pub created_at: DateTime<Utc>,
    pub archived_at: Option<DateTime<Utc>>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct WorkOverview {
    pub work_id: WorkId,
    pub work_revision: WorkRevision,
    pub project_id: Option<ProjectId>,
    pub original_intent_ref: OriginalIntentRef,
    pub goal: WorkGoalOverview,
    pub delivery_branch: WorkBranchOverview,
    pub graph: WorkGraphSummary,
    pub delivery: WorkDeliverySummary,
    pub event_head: WorkEventSeq,
    pub retention_state: WorkRetentionState,
    pub created_at: DateTime<Utc>,
    pub archived_at: Option<DateTime<Utc>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ObservationSourceKind {
    Work,
    Goal,
    DeliveryBranch,
    Graph,
    WorkEvents,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "source", rename_all = "snake_case")]
pub enum ObservationSourceRevision {
    Work {
        revision: WorkRevision,
    },
    Goal {
        revision: GoalRevision,
    },
    DeliveryBranch {
        revision: WorkBranchRevision,
    },
    Graph {
        revision: GraphRevision,
        content_hash: WorkContentHash,
    },
    WorkEvents {
        event_head: WorkEventSeq,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ObservationScope {
    DeclaredWork,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ObservationGapReason {
    SourceUnavailableAtCausalCut,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ObservationCoverageGap {
    pub source: ObservationSourceKind,
    pub reason: ObservationGapReason,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ObservationCoherence {
    Coherent,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkObservationFactCode {
    BranchBasisOutOfDate,
    SubjectUnavailable,
    ReadyForReview,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkObservationCauseCode {
    BranchBasisStale,
    CurrentSubjectMissing,
    CurrentSubjectAvailable,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct WorkObservationFinding {
    pub fact_code: WorkObservationFactCode,
    pub cause_code: WorkObservationCauseCode,
}

impl WorkObservationFinding {
    fn from_delivery(delivery: &WorkDeliverySummary) -> Self {
        let (fact_code, cause_code) = match delivery.status {
            WorkDeliveryStatus::BranchBasisOutOfDate => (
                WorkObservationFactCode::BranchBasisOutOfDate,
                WorkObservationCauseCode::BranchBasisStale,
            ),
            WorkDeliveryStatus::SubjectUnavailable => (
                WorkObservationFactCode::SubjectUnavailable,
                WorkObservationCauseCode::CurrentSubjectMissing,
            ),
            WorkDeliveryStatus::ReadyForReview => (
                WorkObservationFactCode::ReadyForReview,
                WorkObservationCauseCode::CurrentSubjectAvailable,
            ),
        };
        Self {
            fact_code,
            cause_code,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct WorkObservationCursor {
    pub work_revision: WorkRevision,
    pub goal_revision: GoalRevision,
    pub delivery_branch_revision: WorkBranchRevision,
    pub graph_revision: GraphRevision,
    pub event_head: WorkEventSeq,
}

#[derive(Serialize)]
struct WorkObservationContent<'a> {
    schema_version: u16,
    scope: ObservationScope,
    as_of: &'a WorkObservationCursor,
    source_revisions: &'a [ObservationSourceRevision],
    coherence: ObservationCoherence,
    coverage_gaps: &'a [ObservationCoverageGap],
    finding: &'a WorkObservationFinding,
    overview: &'a WorkOverview,
}

/// Content-addressed snapshot of the current Work and delivery branch.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct WorkObservationReport {
    schema_version: u16,
    report_id: String,
    content_hash: WorkContentHash,
    scope: ObservationScope,
    as_of: WorkObservationCursor,
    source_revisions: Vec<ObservationSourceRevision>,
    coherence: ObservationCoherence,
    coverage_gaps: Vec<ObservationCoverageGap>,
    finding: WorkObservationFinding,
    overview: WorkOverview,
}

impl WorkObservationReport {
    pub(crate) fn from_overview(overview: WorkOverview) -> Result<Self, WorkObservationBuildError> {
        let as_of = WorkObservationCursor {
            work_revision: overview.work_revision,
            goal_revision: overview.goal.revision,
            delivery_branch_revision: overview.delivery_branch.branch_revision,
            graph_revision: overview.graph.revision,
            event_head: overview.event_head,
        };
        let source_revisions = vec![
            ObservationSourceRevision::Work {
                revision: overview.work_revision,
            },
            ObservationSourceRevision::Goal {
                revision: overview.goal.revision,
            },
            ObservationSourceRevision::DeliveryBranch {
                revision: overview.delivery_branch.branch_revision,
            },
            ObservationSourceRevision::Graph {
                revision: overview.graph.revision,
                content_hash: overview.graph.manifest_hash.clone(),
            },
            ObservationSourceRevision::WorkEvents {
                event_head: overview.event_head,
            },
        ];
        let coverage_gaps = Vec::new();
        let coherence = ObservationCoherence::Coherent;
        let finding = WorkObservationFinding::from_delivery(&overview.delivery);
        let scope = ObservationScope::DeclaredWork;
        let canonical = serde_json::to_vec(&WorkObservationContent {
            schema_version: WORK_OBSERVATION_SCHEMA_VERSION,
            scope,
            as_of: &as_of,
            source_revisions: &source_revisions,
            coherence,
            coverage_gaps: &coverage_gaps,
            finding: &finding,
            overview: &overview,
        })?;
        let digest = format!("{:x}", Sha256::digest(canonical));
        Ok(Self {
            schema_version: WORK_OBSERVATION_SCHEMA_VERSION,
            report_id: format!("work-observation:{digest}"),
            content_hash: WorkContentHash(format!("sha256:{digest}")),
            scope,
            as_of,
            source_revisions,
            coherence,
            coverage_gaps,
            finding,
            overview,
        })
    }

    pub fn report_id(&self) -> &str {
        &self.report_id
    }

    pub fn content_hash(&self) -> &WorkContentHash {
        &self.content_hash
    }

    pub fn scope(&self) -> ObservationScope {
        self.scope
    }

    pub fn as_of(&self) -> &WorkObservationCursor {
        &self.as_of
    }

    pub fn source_revisions(&self) -> &[ObservationSourceRevision] {
        &self.source_revisions
    }

    pub fn coherence(&self) -> ObservationCoherence {
        self.coherence
    }

    pub fn coverage_gaps(&self) -> &[ObservationCoverageGap] {
        &self.coverage_gaps
    }

    pub fn finding(&self) -> &WorkObservationFinding {
        &self.finding
    }

    pub fn overview(&self) -> &WorkOverview {
        &self.overview
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    fn hash(byte: char) -> WorkContentHash {
        WorkContentHash::parse(format!("sha256:{}", byte.to_string().repeat(64))).expect("hash")
    }

    fn overview(goal: WorkGoal) -> WorkOverview {
        let created_at = Utc
            .with_ymd_and_hms(2026, 8, 1, 12, 0, 0)
            .single()
            .expect("timestamp");
        WorkOverview {
            work_id: WorkId::parse("work-1").expect("work"),
            work_revision: WorkRevision::INITIAL,
            project_id: None,
            original_intent_ref: OriginalIntentRef::parse("intent-1").expect("intent"),
            goal: WorkGoalOverview {
                revision: GoalRevision::INITIAL,
                goal,
            },
            delivery_branch: WorkBranchOverview {
                work_id: WorkId::parse("work-1").expect("work"),
                branch_id: WorkBranchId::parse("branch-1").expect("branch"),
                branch_revision: WorkBranchRevision::INITIAL,
                origin_branch_id: None,
                fork_cursor: None,
                goal_revision_ref: GoalRevision::INITIAL,
                goal_alignment: RevisionAlignment::Current,
                basis_graph_revision: GraphRevision::INITIAL,
                current_graph_revision: GraphRevision::INITIAL,
                retention_state: WorkRetentionState::Active,
                created_at,
                archived_at: None,
            },
            graph: WorkGraphSummary {
                revision: GraphRevision::INITIAL,
                item_count: 1,
                edge_count: 0,
                manifest_hash: hash('b'),
            },
            delivery: WorkDeliverySummary::derive(true, None),
            event_head: WorkEventSeq::INITIAL,
            retention_state: WorkRetentionState::Active,
            created_at,
            archived_at: None,
        }
    }

    #[test]
    fn report_identity_is_deterministic_and_shell_is_bounded() {
        let overview = overview(
            WorkGoal::parse("x".repeat(super::super::WORK_GOAL_MAX_BYTES)).expect("maximum goal"),
        );
        let first = WorkObservationReport::from_overview(overview.clone()).expect("report");
        let second = WorkObservationReport::from_overview(overview).expect("report");
        assert_eq!(first, second);
        assert_eq!(first.coherence(), ObservationCoherence::Coherent);
        assert!(first.coverage_gaps().is_empty());
        assert_eq!(
            first.finding(),
            &WorkObservationFinding {
                fact_code: WorkObservationFactCode::SubjectUnavailable,
                cause_code: WorkObservationCauseCode::CurrentSubjectMissing,
            }
        );
        assert_eq!(first.source_revisions().len(), 5);
        let wire = serde_json::to_vec(&first).expect("wire");
        assert!(
            wire.len() < 64 * 1024,
            "declared-Work shell was {} bytes",
            wire.len()
        );
        let value: serde_json::Value = serde_json::from_slice(&wire).expect("wire JSON");
        assert!(
            value["overview"]["delivery_branch"]
                .get("session_id")
                .is_none()
        );
    }

    #[test]
    fn content_hash_parser_rejects_ambiguous_encodings() {
        for invalid in [
            "sha256:abc".to_string(),
            format!("SHA256:{}", "a".repeat(64)),
            format!("sha256:{}", "A".repeat(64)),
            format!("sha256:{}", "g".repeat(64)),
        ] {
            assert!(WorkContentHash::parse(invalid).is_err());
        }
    }

    #[test]
    fn review_requires_a_current_subject() {
        let hash = hash('a');
        assert_eq!(
            WorkDeliverySummary::derive(false, Some(hash.clone())).status,
            WorkDeliveryStatus::BranchBasisOutOfDate,
        );
        assert_eq!(
            WorkDeliverySummary::derive(true, Some(hash)).status,
            WorkDeliveryStatus::ReadyForReview,
        );
    }
}
