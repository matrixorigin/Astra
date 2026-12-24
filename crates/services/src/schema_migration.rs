//! Ordered, forward-only core schema migrations applied to an existing database.
//!
//! The canonical `CREATE TABLE` declarations in [`crate::storage`] define the
//! final shape for a fresh database. Each entry in [`CORE_SCHEMA_MIGRATIONS`]
//! moves a database published at the previous contract version to the next one,
//! so an existing database is upgraded in place instead of being replaced.
//!
//! This module only resolves *what* must run. Execution, the bootstrap lease
//! and the ledger live with the rest of schema bootstrap in `storage`.

use sha2::Digest;

/// The contract version that in-place upgrades start from. Databases published
/// at an older contract predate the migration ledger and are not upgraded.
pub const CORE_SCHEMA_BASELINE_VERSION: &str = "2026-12-16-v141";

/// Migrations after [`CORE_SCHEMA_BASELINE_VERSION`], oldest first. The last
/// entry's version must equal `storage::CORE_SCHEMA_CONTRACT_VERSION`; with no
/// entries the baseline itself is the current contract.
pub static CORE_SCHEMA_MIGRATIONS: &[CoreSchemaMigration] = &[CoreSchemaMigration {
    version: "2026-12-24-v142",
    mode: MigrationMode::Online,
    steps: &[MigrationStep::CreateTable {
        table: "agent_tool_call_details",
        definition: &[
            "`user_id` varchar(128) NOT NULL",
            "`event_id` varchar(128) NOT NULL",
            "`session_id` varchar(64) NOT NULL",
            "`invocation_key` varchar(80) DEFAULT NULL",
            "`provider_tool_call_id` varchar(512) DEFAULT NULL",
            "`disposition` varchar(16) NOT NULL",
            "`execution_ok` bool DEFAULT NULL",
            "`failure_stage` varchar(32) DEFAULT NULL",
            "`error_kind` varchar(64) DEFAULT NULL",
            "`error_message` text DEFAULT NULL",
            "`arguments` text DEFAULT NULL",
            "`arguments_status` varchar(16) NOT NULL",
            "`arguments_bytes` bigint DEFAULT NULL",
            "`result` text DEFAULT NULL",
            "`result_status` varchar(16) NOT NULL",
            "`result_bytes` bigint DEFAULT NULL",
            "`batch_id` varchar(128) DEFAULT NULL",
            "`dispatched_in_parallel` bool DEFAULT NULL",
            "`body_captured_at` datetime(6) DEFAULT NULL",
            "`created_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)",
            "PRIMARY KEY (`user_id`,`event_id`)",
            "KEY `idx_agent_tool_call_details_owner_session` (`user_id`,`session_id`)",
            "KEY `idx_agent_tool_call_details_body_retention` (`body_captured_at`)",
        ],
    }],
}];

/// How a migration may run relative to live Server traffic.
///
/// MatrixOne rewrites the whole table for `ADD COLUMN` and `DROP COLUMN`
/// (COPY ALTER), and a COPY ALTER can fail while other sessions write the
/// table. Such migrations are `Quiesce`: every writer must be stopped first and
/// the operator must opt in before startup will run them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MigrationMode {
    Online,
    Quiesce,
}

impl MigrationMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Online => "online",
            Self::Quiesce => "quiesce",
        }
    }
}

/// One idempotent change. Steps probe the live catalog and skip work that is
/// already present, so a migration interrupted after some steps committed can
/// be retried from the beginning.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MigrationStep {
    /// Columns and constraints in MatrixOne SHOW CREATE TABLE form, one
    /// entry per clause. Freeze the full shape for this version.
    CreateTable {
        table: &'static str,
        definition: &'static [&'static str],
    },
    /// A plain column without a default. Use the catalog type spelling, e.g. VARCHAR(16).
    AddColumn {
        table: &'static str,
        column: &'static str,
        sql_type: &'static str,
        nullable: bool,
    },
    /// Drop `column` when it is present.
    DropColumn {
        table: &'static str,
        column: &'static str,
    },
    /// Add a secondary index over a comma-separated column list when absent.
    AddIndex {
        table: &'static str,
        index: &'static str,
        columns: &'static str,
    },
    /// Drop a retired table when it is present.
    DropTable { table: &'static str },
    /// Assign one bound value to matching rows, skipping rows already at that value.
    Backfill {
        table: &'static str,
        column: &'static str,
        value: &'static str,
        predicate: &'static str,
    },
}

impl MigrationStep {
    fn requires_quiesce(self) -> bool {
        matches!(
            self,
            Self::AddColumn { .. }
                | Self::DropColumn { .. }
                | Self::DropTable { .. }
                | Self::Backfill { .. }
        )
    }

    fn canonical(self) -> String {
        match self {
            Self::CreateTable { table, definition } => {
                format!(
                    "create_table\u{1f}{table}\u{1f}{}",
                    definition.join(",\n  ")
                )
            }
            Self::AddColumn {
                table,
                column,
                sql_type,
                nullable,
            } => format!("add_column\u{1f}{table}\u{1f}{column}\u{1f}{sql_type}\u{1f}{nullable}"),
            Self::DropColumn { table, column } => format!("drop_column\u{1f}{table}\u{1f}{column}"),
            Self::AddIndex {
                table,
                index,
                columns,
            } => format!("add_index\u{1f}{table}\u{1f}{index}\u{1f}{columns}"),
            Self::DropTable { table } => format!("drop_table\u{1f}{table}"),
            Self::Backfill {
                table,
                column,
                value,
                predicate,
            } => format!("backfill\u{1f}{table}\u{1f}{column}\u{1f}{value}\u{1f}{predicate}"),
        }
    }
}

/// A step that a removal in the same migration would break on replay.
fn removal_conflict(steps: &[MigrationStep]) -> Option<String> {
    for removal in steps {
        for step in steps {
            let conflict = match (*removal, *step) {
                (MigrationStep::DropTable { table }, other)
                    if other != *removal && step_table(other) == table =>
                {
                    Some(format!("uses {table} and also drops it"))
                }
                (
                    MigrationStep::DropColumn { table, column },
                    MigrationStep::AddIndex {
                        table: index_table,
                        columns,
                        ..
                    },
                ) if index_table == table
                    && columns.split(',').any(|indexed| indexed.trim() == column) =>
                {
                    Some(format!("indexes {table}.{column} and also drops it"))
                }
                (
                    MigrationStep::DropColumn { table, column },
                    MigrationStep::AddColumn {
                        table: added_table,
                        column: added,
                        ..
                    },
                ) if added_table == table && added == column => {
                    Some(format!("adds {table}.{column} and also drops it"))
                }
                (
                    MigrationStep::DropColumn { table, column },
                    MigrationStep::Backfill {
                        table: filled_table,
                        ..
                    },
                ) if filled_table == table => {
                    Some(format!("backfills {table} and also drops {table}.{column}"))
                }
                _ => None,
            };
            if conflict.is_some() {
                return conflict;
            }
        }
    }
    None
}

/// Planning compares step names with the published manifest and catalog
/// checks compare them with information_schema, both by exact spelling.
/// MatrixOne folds identifiers to lowercase, so only that spelling is valid.
fn is_canonical_identifier(identifier: &str) -> bool {
    identifier
        .bytes()
        .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
}

fn step_identifiers(step: MigrationStep) -> Vec<&'static str> {
    match step {
        MigrationStep::CreateTable { table, .. } | MigrationStep::DropTable { table } => {
            vec![table]
        }
        MigrationStep::AddColumn { table, column, .. }
        | MigrationStep::DropColumn { table, column }
        | MigrationStep::Backfill { table, column, .. } => vec![table, column],
        MigrationStep::AddIndex {
            table,
            index,
            columns,
        } => {
            let mut names = vec![table, index];
            names.extend(columns.split(',').map(str::trim));
            names
        }
    }
}

fn step_table(step: MigrationStep) -> &'static str {
    match step {
        MigrationStep::CreateTable { table, .. }
        | MigrationStep::AddColumn { table, .. }
        | MigrationStep::DropColumn { table, .. }
        | MigrationStep::AddIndex { table, .. }
        | MigrationStep::DropTable { table }
        | MigrationStep::Backfill { table, .. } => table,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CoreSchemaMigration {
    /// The version reached by this migration. Only the final target is published.
    pub version: &'static str,
    pub mode: MigrationMode,
    pub steps: &'static [MigrationStep],
}

impl CoreSchemaMigration {
    /// A stable digest of the migration definition. The ledger stores it so an
    /// edited migration that has already run elsewhere is detected at startup.
    pub fn checksum(&self) -> String {
        let mut canonical = format!("{}\u{1e}{}", self.version, self.mode.as_str());
        for step in self.steps {
            canonical.push('\u{1e}');
            canonical.push_str(&step.canonical());
        }
        format!("{:x}", sha2::Sha256::digest(canonical.as_bytes()))
    }
}

/// The baseline plus the ordered migrations a binary knows.
#[derive(Clone, Copy, Debug)]
pub struct MigrationChain<'a> {
    pub baseline: &'a str,
    pub migrations: &'a [CoreSchemaMigration],
}

/// What startup must do for the persisted contract version.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SchemaPlan<'a> {
    /// No completed contract: run the fresh bootstrap.
    Fresh,
    /// The database already matches this binary.
    Current,
    /// Apply these migrations in order, then complete bootstrap.
    Upgrade(&'a [CoreSchemaMigration]),
}

pub fn core_schema_chain() -> MigrationChain<'static> {
    MigrationChain {
        baseline: CORE_SCHEMA_BASELINE_VERSION,
        migrations: CORE_SCHEMA_MIGRATIONS,
    }
}

impl<'a> MigrationChain<'a> {
    /// The contract version a database reaches after every migration.
    pub fn target(&self) -> &'a str {
        self.migrations
            .last()
            .map_or(self.baseline, |migration| migration.version)
    }

    /// Reject chains that cannot be applied deterministically.
    pub fn validate(&self) -> Result<(), String> {
        let mut seen = std::collections::BTreeSet::from([self.baseline]);
        for migration in self.migrations {
            if !seen.insert(migration.version) {
                return Err(format!(
                    "core schema migration version {} appears more than once",
                    migration.version
                ));
            }
            if migration.steps.is_empty() {
                return Err(format!(
                    "core schema migration {} has no steps",
                    migration.version
                ));
            }
            // Replay starts at step zero. A later ALTER in the same version
            // would invalidate the CREATE postcondition on restart.
            let mut created = std::collections::BTreeSet::new();
            // Replay after a committed removal reruns every earlier step, so
            // no step in the same migration may depend on what it removes.
            // Backfill predicates are opaque SQL and may read any column.
            if let Some(identifier) = migration
                .steps
                .iter()
                .flat_map(|step| step_identifiers(*step))
                // Empty names have their own, step-specific errors.
                .find(|identifier| !identifier.is_empty() && !is_canonical_identifier(identifier))
            {
                return Err(format!(
                    "core schema migration {} names `{identifier}`; use the lowercase catalog spelling",
                    migration.version
                ));
            }
            if let Some(conflict) = removal_conflict(migration.steps) {
                return Err(format!(
                    "core schema migration {} {conflict}; move the removal to a later migration",
                    migration.version
                ));
            }
            for step in migration.steps {
                match step {
                    MigrationStep::Backfill {
                        column, predicate, ..
                    } if column.trim().is_empty() || predicate.trim().is_empty() => {
                        return Err(format!(
                            "empty backfill column or predicate in {}",
                            migration.version
                        ));
                    }
                    MigrationStep::CreateTable { table, definition } => {
                        if definition.is_empty() || !created.insert(*table) {
                            return Err(format!("empty or duplicate CreateTable for {table}"));
                        }
                    }
                    MigrationStep::AddColumn { table, .. }
                    | MigrationStep::DropColumn { table, .. }
                    | MigrationStep::AddIndex { table, .. }
                    | MigrationStep::DropTable { table }
                        if created.contains(table) =>
                    {
                        return Err(format!(
                            "include the complete shape of {table} in CreateTable or alter it in a later migration"
                        ));
                    }
                    _ => {}
                }
            }
            if migration.mode == MigrationMode::Online
                && migration.steps.iter().any(|step| step.requires_quiesce())
            {
                return Err(format!(
                    "core schema migration {} contains a column rewrite, table retirement or backfill and must be declared quiesce",
                    migration.version
                ));
            }
        }
        Ok(())
    }

    /// Resolve the persisted contract version to a plan. Versions outside the
    /// chain are refused: they are either older than the baseline or were
    /// written by a newer binary, and neither can be handled safely here.
    pub fn plan(&self, persisted: Option<&str>) -> Result<SchemaPlan<'a>, String> {
        let Some(persisted) = persisted else {
            return Ok(SchemaPlan::Fresh);
        };
        if persisted == self.target() {
            return Ok(SchemaPlan::Current);
        }
        if persisted == self.baseline {
            return Ok(SchemaPlan::Upgrade(self.migrations));
        }
        if let Some(index) = self
            .migrations
            .iter()
            .position(|migration| migration.version == persisted)
        {
            return Ok(SchemaPlan::Upgrade(&self.migrations[index + 1..]));
        }
        Err(format!(
            "core schema contract {persisted} is not in this binary's migration chain \
             (baseline {}, current {}). The database is older than the in-place upgrade \
             baseline or was upgraded by a newer binary. Keep the database and deploy a \
             binary whose migration chain contains {persisted}.",
            self.baseline,
            self.target()
        ))
    }

    // A fresh install at any version starts with no ledger. Once upgrades
    // begin, their records must be contiguous up to the published version.
    pub(crate) fn verify_published_history(
        &self,
        plan: SchemaPlan<'_>,
        applied: &std::collections::HashSet<String>,
    ) -> Result<(), String> {
        let published = match plan {
            SchemaPlan::Current => self.migrations,
            SchemaPlan::Upgrade(pending) => {
                &self.migrations[..self.migrations.len() - pending.len()]
            }
            SchemaPlan::Fresh if applied.is_empty() => return Ok(()),
            SchemaPlan::Fresh => {
                return Err("migration ledger exists without a published schema".into());
            }
        };
        for migration in published
            .iter()
            .skip_while(|m| !applied.contains(m.version))
        {
            if !applied.contains(migration.version) {
                return Err(format!(
                    "missing published migration {} in core schema ledger",
                    migration.version
                ));
            }
        }
        Ok(())
    }

    /// Check that every migration recorded in the ledger is one this binary
    /// knows, with the definition it ran.
    pub fn verify_ledger(&self, applied: &[(String, String)]) -> Result<(), String> {
        for (version, checksum) in applied {
            let Some(migration) = self
                .migrations
                .iter()
                .find(|migration| migration.version == version.as_str())
            else {
                return Err(format!(
                    "core schema ledger records migration {version}, which this binary does not define"
                ));
            };
            if migration.checksum() != *checksum {
                return Err(format!(
                    "core schema migration {version} was changed after it was applied \
                     (ledger checksum {checksum}, binary checksum {})",
                    migration.checksum()
                ));
            }
        }
        Ok(())
    }
}

/// A completed prefix may be durable even when final publication failed.
pub(crate) fn remaining_migrations<'a>(
    pending: &'a [CoreSchemaMigration],
    applied: &std::collections::HashSet<String>,
) -> Result<&'a [CoreSchemaMigration], String> {
    let completed = pending
        .iter()
        .take_while(|m| applied.contains(m.version))
        .count();
    let pending = &pending[completed..];
    if pending.iter().any(|m| applied.contains(m.version)) {
        return Err("out-of-order core schema migration ledger".into());
    }
    Ok(pending)
}

/// Pending migrations that the operator must opt in to before they run.
pub fn quiesce_versions(pending: &[CoreSchemaMigration]) -> Vec<&'static str> {
    pending
        .iter()
        .filter(|migration| migration.mode == MigrationMode::Quiesce)
        .map(|migration| migration.version)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    const ADD: MigrationStep = MigrationStep::AddColumn {
        table: "agent_sessions",
        column: "example",
        sql_type: "VARCHAR(16)",
        nullable: true,
    };
    const INDEX: MigrationStep = MigrationStep::AddIndex {
        table: "agent_sessions",
        index: "idx_example",
        columns: "user_id, example",
    };
    const M1: CoreSchemaMigration = CoreSchemaMigration {
        version: "m1",
        mode: MigrationMode::Quiesce,
        steps: &[ADD],
    };
    const M2: CoreSchemaMigration = CoreSchemaMigration {
        version: "m2",
        mode: MigrationMode::Online,
        steps: &[INDEX],
    };
    const CHAIN: MigrationChain<'static> = MigrationChain {
        baseline: "base",
        migrations: &[M1, M2],
    };

    #[test]
    fn shipped_chain_is_valid_and_ends_at_the_current_contract() {
        let chain = core_schema_chain();
        chain.validate().unwrap();
        assert_eq!(
            chain.target(),
            crate::storage::CORE_SCHEMA_CONTRACT_VERSION,
            "the last migration must publish CORE_SCHEMA_CONTRACT_VERSION"
        );
    }

    #[test]
    fn plan_resolves_each_persisted_version() {
        assert_eq!(CHAIN.plan(None).unwrap(), SchemaPlan::Fresh);
        assert_eq!(CHAIN.plan(Some("m2")).unwrap(), SchemaPlan::Current);
        assert_eq!(
            CHAIN.plan(Some("base")).unwrap(),
            SchemaPlan::Upgrade(&[M1, M2])
        );
        assert_eq!(CHAIN.plan(Some("m1")).unwrap(), SchemaPlan::Upgrade(&[M2]));
    }

    #[test]
    fn resume_skips_only_a_completed_prefix() {
        let mut applied = std::collections::HashSet::from([String::from("m2")]);
        assert!(remaining_migrations(CHAIN.migrations, &applied).is_err());
        applied.insert("m1".into());
        assert!(
            remaining_migrations(CHAIN.migrations, &applied)
                .unwrap()
                .is_empty()
        );
        applied.remove("m2");
        assert_eq!(
            remaining_migrations(CHAIN.migrations, &applied).unwrap(),
            &[M2]
        );
    }

    #[test]
    fn plan_refuses_versions_outside_the_chain() {
        for unknown in ["older-than-base", "m3-from-newer-binary"] {
            let error = CHAIN.plan(Some(unknown)).unwrap_err();
            assert!(error.contains(unknown), "{error}");
            assert!(error.contains("baseline base"), "{error}");
            assert!(error.contains("current m2"), "{error}");
            assert!(error.contains("Keep the database"), "{error}");
        }
    }

    #[test]
    fn baseline_without_migrations_is_current() {
        let chain = MigrationChain {
            baseline: "base",
            migrations: &[],
        };
        assert_eq!(chain.target(), "base");
        assert_eq!(chain.plan(Some("base")).unwrap(), SchemaPlan::Current);
    }

    #[test]
    fn validate_rejects_duplicates_empty_steps_and_unsafe_online_changes() {
        let duplicate = MigrationChain {
            baseline: "base",
            migrations: &[M1, M1],
        };
        assert!(duplicate.validate().unwrap_err().contains("more than once"));

        let reuses_baseline = MigrationChain {
            baseline: "m1",
            migrations: &[M1],
        };
        assert!(
            reuses_baseline
                .validate()
                .unwrap_err()
                .contains("more than once")
        );

        let empty = MigrationChain {
            baseline: "base",
            migrations: &[CoreSchemaMigration {
                version: "m1",
                mode: MigrationMode::Online,
                steps: &[],
            }],
        };
        assert!(empty.validate().unwrap_err().contains("no steps"));

        for steps in [
            &[ADD][..],
            &[MigrationStep::DropColumn {
                table: "example",
                column: "note",
            }][..],
            &[MigrationStep::DropTable { table: "example" }][..],
            &[MigrationStep::Backfill {
                table: "example",
                column: "note",
                value: "1",
                predicate: "note IS NULL",
            }][..],
        ] {
            let migrations = [CoreSchemaMigration { steps, ..M2 }];
            let online_rewrite = MigrationChain {
                baseline: "base",
                migrations: &migrations,
            };
            assert!(
                online_rewrite
                    .validate()
                    .unwrap_err()
                    .contains("must be declared quiesce")
            );
        }
        CHAIN.validate().unwrap();
    }

    #[test]
    fn a_removal_cannot_share_a_migration_with_steps_that_depend_on_it() {
        const ADD_NEW: MigrationStep = MigrationStep::AddColumn {
            table: "example",
            column: "new_note",
            sql_type: "VARCHAR(16)",
            nullable: true,
        };
        const BACKFILL: MigrationStep = MigrationStep::Backfill {
            table: "example",
            column: "new_note",
            value: "1",
            predicate: "old_note = 'x'",
        };
        const DROP_OLD: MigrationStep = MigrationStep::DropColumn {
            table: "example",
            column: "old_note",
        };
        const INDEX_OLD: MigrationStep = MigrationStep::AddIndex {
            table: "example",
            index: "idx_example_note",
            columns: "user_id, old_note",
        };
        const INDEX_OTHER: MigrationStep = MigrationStep::AddIndex {
            table: "example",
            index: "idx_example_other",
            columns: "user_id, other",
        };
        const DROP_TABLE: MigrationStep = MigrationStep::DropTable { table: "example" };
        const DROP_OTHER: MigrationStep = MigrationStep::DropColumn {
            table: "example",
            column: "other",
        };
        // A crash after the removal commits replays these earlier steps
        // against a column or table that no longer exists.
        for steps in [
            &[ADD_NEW, BACKFILL, DROP_OLD][..],
            &[INDEX_OLD, DROP_OLD][..],
            &[BACKFILL, DROP_TABLE][..],
        ] {
            let migrations = [CoreSchemaMigration { steps, ..M1 }];
            let chain = MigrationChain {
                baseline: "base",
                migrations: &migrations,
            };
            assert!(
                chain
                    .validate()
                    .unwrap_err()
                    .contains("move the removal to a later migration")
            );
        }
        // Independent removals and steps on other columns or tables replay.
        for steps in [
            &[DROP_OLD, DROP_OTHER][..],
            &[ADD, DROP_OLD][..],
            &[INDEX_OTHER, DROP_OLD][..],
        ] {
            let migrations = [CoreSchemaMigration { steps, ..M1 }];
            MigrationChain {
                baseline: "base",
                migrations: &migrations,
            }
            .validate()
            .unwrap();
        }
    }

    #[test]
    fn steps_must_use_the_lowercase_catalog_spelling() {
        for steps in [
            &[MigrationStep::DropColumn {
                table: "user_llm_models",
                column: "LEGACY_NOTE",
            }][..],
            &[MigrationStep::DropTable { table: "Retired" }][..],
            &[MigrationStep::AddIndex {
                table: "example",
                index: "idx_example",
                columns: "user_id, Other",
            }][..],
        ] {
            let migrations = [CoreSchemaMigration { steps, ..M1 }];
            let chain = MigrationChain {
                baseline: "base",
                migrations: &migrations,
            };
            assert!(
                chain
                    .validate()
                    .unwrap_err()
                    .contains("use the lowercase catalog spelling")
            );
        }
    }

    #[test]
    fn backfill_requires_both_column_and_guard_before_execution() {
        for steps in [
            &[MigrationStep::Backfill {
                table: "example",
                column: "note",
                value: "1",
                predicate: " ",
            }][..],
            &[MigrationStep::Backfill {
                table: "example",
                column: "",
                value: "1",
                predicate: "note IS NULL",
            }][..],
        ] {
            let migrations = [CoreSchemaMigration { steps, ..M1 }];
            let chain = MigrationChain {
                baseline: "base",
                migrations: &migrations,
            };
            assert!(chain.validate().unwrap_err().contains("empty backfill"));
        }
    }

    #[test]
    fn create_must_be_replayable_after_the_last_step() {
        let chain = MigrationChain {
            baseline: "base",
            migrations: &[CoreSchemaMigration {
                steps: &[
                    MigrationStep::CreateTable {
                        table: "agent_sessions",
                        definition: &["`id` int NOT NULL"],
                    },
                    INDEX,
                ],
                ..M2
            }],
        };
        assert!(chain.validate().unwrap_err().contains("later migration"));
    }

    #[test]
    fn checksum_tracks_every_part_of_the_definition() {
        let base = M1.checksum();
        assert_eq!(base.len(), 64);
        assert_eq!(base, M1.checksum(), "checksum must be deterministic");
        let changed_version = CoreSchemaMigration {
            version: "m9",
            ..M1
        };
        let changed_mode = CoreSchemaMigration {
            mode: MigrationMode::Online,
            ..M1
        };
        let changed_step = CoreSchemaMigration {
            steps: &[MigrationStep::AddColumn {
                table: "agent_sessions",
                column: "example",
                sql_type: "VARCHAR(32)",
                nullable: true,
            }],
            ..M1
        };
        for changed in [changed_version, changed_mode, changed_step] {
            assert_ne!(changed.checksum(), base, "{changed:?}");
        }
    }

    #[test]
    fn ledger_must_match_known_definitions() {
        CHAIN
            .verify_ledger(&[("m1".into(), M1.checksum())])
            .unwrap();
        let unknown = CHAIN
            .verify_ledger(&[("m7".into(), M1.checksum())])
            .unwrap_err();
        assert!(unknown.contains("does not define"), "{unknown}");
        let edited = CHAIN
            .verify_ledger(&[("m1".into(), "0".repeat(64))])
            .unwrap_err();
        assert!(edited.contains("changed after it was applied"), "{edited}");
    }

    #[test]
    fn ledger_can_start_after_a_fresh_install_but_cannot_skip_a_published_upgrade() {
        let applied = std::collections::HashSet::from(["m1".to_owned()]);
        assert!(
            CHAIN
                .verify_published_history(SchemaPlan::Current, &applied)
                .is_err()
        );
        assert!(
            CHAIN
                .verify_published_history(SchemaPlan::Fresh, &applied)
                .is_err()
        );
        CHAIN
            .verify_published_history(CHAIN.plan(Some("m1")).unwrap(), &applied)
            .unwrap();
        CHAIN
            .verify_published_history(SchemaPlan::Current, &["m2".to_owned()].into())
            .unwrap();
        CHAIN
            .verify_published_history(SchemaPlan::Current, &Default::default())
            .unwrap();
    }

    #[test]
    fn only_quiesce_migrations_need_operator_opt_in() {
        assert_eq!(quiesce_versions(&[M1, M2]), vec!["m1"]);
        assert!(quiesce_versions(&[M2]).is_empty());
    }
}
