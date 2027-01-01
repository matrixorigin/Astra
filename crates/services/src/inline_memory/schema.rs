//! Tables owned by inline memory, created with the core schema.

/// Columns a record carries from one version or branch to another.
pub(super) const RECORD_COLUMNS: &str = "memory_id, lineage_id, subject_id, session_id, \
     memory_type, trust_tier, initial_confidence, content, extra_metadata, \
     observed_at, created_at";

const INLINE_MEMORY_RECORDS_CREATE_SQL: &str = "CREATE TABLE IF NOT EXISTS inline_memory_records (
    owner_id VARCHAR(128) NOT NULL,
    branch VARCHAR(100) NOT NULL,
    memory_id VARCHAR(32) NOT NULL,
    valid_from BIGINT NOT NULL,
    valid_to BIGINT NOT NULL,
    created_revision BIGINT NOT NULL,
    lineage_id VARCHAR(32) NOT NULL,
    subject_id VARCHAR(128) NULL,
    session_id VARCHAR(128) NULL,
    memory_type VARCHAR(20) NOT NULL,
    trust_tier VARCHAR(4) NOT NULL,
    initial_confidence DOUBLE NOT NULL,
    content LONGTEXT NOT NULL,
    extra_metadata LONGTEXT NULL,
    observed_at DATETIME(6) NOT NULL,
    created_at DATETIME(6) NOT NULL,
    PRIMARY KEY (owner_id, branch, memory_id, valid_from),
    INDEX idx_inline_memory_session (owner_id, branch, session_id, valid_to)
)";

const INLINE_MEMORY_OWNERS_CREATE_SQL: &str = "CREATE TABLE IF NOT EXISTS inline_memory_owners (
    owner_id VARCHAR(128) NOT NULL PRIMARY KEY,
    active_branch VARCHAR(100) NOT NULL,
    revision BIGINT NOT NULL,
    governed_at DATETIME(6) NULL,
    consolidated_at DATETIME(6) NULL
)";

const INLINE_MEMORY_BRANCHES_CREATE_SQL: &str =
    "CREATE TABLE IF NOT EXISTS inline_memory_branches (
    owner_id VARCHAR(128) NOT NULL,
    name VARCHAR(100) NOT NULL,
    created_revision BIGINT NOT NULL,
    base_revision BIGINT NOT NULL,
    merged_revision BIGINT NOT NULL,
    created_at DATETIME(6) NOT NULL,
    PRIMARY KEY (owner_id, name)
)";

const INLINE_MEMORY_SNAPSHOTS_CREATE_SQL: &str =
    "CREATE TABLE IF NOT EXISTS inline_memory_snapshots (
    owner_id VARCHAR(128) NOT NULL,
    name VARCHAR(40) NOT NULL,
    revision BIGINT NOT NULL,
    memory_count BIGINT NOT NULL,
    created_at DATETIME(6) NOT NULL,
    PRIMARY KEY (owner_id, name)
)";

const INLINE_MEMORY_FEEDBACK_CREATE_SQL: &str =
    "CREATE TABLE IF NOT EXISTS inline_memory_feedback (
    owner_id VARCHAR(128) NOT NULL,
    memory_id VARCHAR(32) NOT NULL,
    feedback_id VARCHAR(32) NOT NULL,
    signal_kind VARCHAR(16) NOT NULL,
    context TEXT NULL,
    created_at DATETIME(6) NOT NULL,
    PRIMARY KEY (owner_id, memory_id, feedback_id)
)";

pub(crate) const INLINE_MEMORY_SCHEMA_TABLES: &[(&str, &str)] = &[
    ("inline_memory_owners", INLINE_MEMORY_OWNERS_CREATE_SQL),
    ("inline_memory_records", INLINE_MEMORY_RECORDS_CREATE_SQL),
    ("inline_memory_branches", INLINE_MEMORY_BRANCHES_CREATE_SQL),
    (
        "inline_memory_snapshots",
        INLINE_MEMORY_SNAPSHOTS_CREATE_SQL,
    ),
    ("inline_memory_feedback", INLINE_MEMORY_FEEDBACK_CREATE_SQL),
];
