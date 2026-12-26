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
pub static CORE_SCHEMA_MIGRATIONS: &[CoreSchemaMigration] = &[];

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

/// Control-plane tables managed directly by schema bootstrap. Migrations may
/// never create, alter, backfill, or drop them.
pub(crate) const RESERVED_CONTROL_TABLES: &[&str] =
    &["astra_schema_contracts", "astra_schema_migrations"];

/// Parsed, canonical column type specification for `MigrationStep::AddColumn`.
/// Used both during pre-execution validation and when verifying MatrixOne's
/// `information_schema.COLUMNS` catalog representation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ExpectedColumnType {
    Varchar(u64),
    Char(u64),
    Decimal { precision: u64, scale: u64 },
    Datetime(u8),
    Timestamp(u8),
    Text(&'static str),
    Bool,
    Integer(&'static str),
    Simple(&'static str),
}

pub(crate) fn parse_add_column_sql_type(sql_type: &str) -> Result<ExpectedColumnType, String> {
    if sql_type.is_empty()
        || sql_type != sql_type.trim()
        || sql_type.bytes().any(|b| b.is_ascii_control() || b == b';')
    {
        return Err(format!(
            "invalid AddColumn sql_type `{sql_type}`: must be non-empty, trimmed, and without `;` or control characters"
        ));
    }
    let upper = sql_type.to_ascii_uppercase();
    if let Some(inner) = upper
        .strip_prefix("VARCHAR(")
        .and_then(|s| s.strip_suffix(')'))
    {
        let width = parse_positive_u64(inner, sql_type)?;
        return Ok(ExpectedColumnType::Varchar(width));
    }
    if let Some(inner) = upper
        .strip_prefix("CHAR(")
        .and_then(|s| s.strip_suffix(')'))
    {
        let width = parse_positive_u64(inner, sql_type)?;
        return Ok(ExpectedColumnType::Char(width));
    }
    if let Some(inner) = upper
        .strip_prefix("DECIMAL(")
        .and_then(|s| s.strip_suffix(')'))
    {
        let mut parts = inner.split(',');
        let precision_raw = parts.next().map(str::trim).unwrap_or("");
        let scale_raw = parts.next().map(str::trim).unwrap_or("");
        if parts.next().is_some() {
            return Err(format!("invalid DECIMAL sql_type `{sql_type}`"));
        }
        let precision = parse_positive_u64(precision_raw, sql_type)?;
        let scale = scale_raw
            .parse::<u64>()
            .map_err(|_| format!("invalid DECIMAL scale in `{sql_type}`"))?;
        if scale > precision {
            return Err(format!("DECIMAL scale exceeds precision in `{sql_type}`"));
        }
        return Ok(ExpectedColumnType::Decimal { precision, scale });
    }
    if upper == "DATETIME" {
        return Ok(ExpectedColumnType::Datetime(0));
    }
    if let Some(inner) = upper
        .strip_prefix("DATETIME(")
        .and_then(|s| s.strip_suffix(')'))
    {
        return Ok(ExpectedColumnType::Datetime(parse_temporal_scale(
            inner, sql_type,
        )?));
    }
    if upper == "TIMESTAMP" {
        return Ok(ExpectedColumnType::Timestamp(0));
    }
    if let Some(inner) = upper
        .strip_prefix("TIMESTAMP(")
        .and_then(|s| s.strip_suffix(')'))
    {
        return Ok(ExpectedColumnType::Timestamp(parse_temporal_scale(
            inner, sql_type,
        )?));
    }
    let normalized_words = upper.split_whitespace().collect::<Vec<_>>().join(" ");
    match normalized_words.as_str() {
        "TEXT" => Ok(ExpectedColumnType::Text("TEXT")),
        "TINYTEXT" => Ok(ExpectedColumnType::Text("TINYTEXT")),
        "MEDIUMTEXT" => Ok(ExpectedColumnType::Text("MEDIUMTEXT")),
        "LONGTEXT" => Ok(ExpectedColumnType::Text("LONGTEXT")),
        "BOOL" | "BOOLEAN" => Ok(ExpectedColumnType::Bool),
        "TINYINT" => Ok(ExpectedColumnType::Integer("TINYINT")),
        "TINYINT UNSIGNED" => Ok(ExpectedColumnType::Integer("TINYINT UNSIGNED")),
        "SMALLINT" => Ok(ExpectedColumnType::Integer("SMALLINT")),
        "SMALLINT UNSIGNED" => Ok(ExpectedColumnType::Integer("SMALLINT UNSIGNED")),
        "INT" | "INTEGER" => Ok(ExpectedColumnType::Integer("INT")),
        "INT UNSIGNED" | "INTEGER UNSIGNED" => Ok(ExpectedColumnType::Integer("INT UNSIGNED")),
        "BIGINT" => Ok(ExpectedColumnType::Integer("BIGINT")),
        "BIGINT UNSIGNED" => Ok(ExpectedColumnType::Integer("BIGINT UNSIGNED")),
        "FLOAT" => Ok(ExpectedColumnType::Simple("FLOAT")),
        "DOUBLE" => Ok(ExpectedColumnType::Simple("DOUBLE")),
        "JSON" => Ok(ExpectedColumnType::Simple("JSON")),
        "BLOB" => Ok(ExpectedColumnType::Simple("BLOB")),
        "MEDIUMBLOB" => Ok(ExpectedColumnType::Simple("MEDIUMBLOB")),
        "LONGBLOB" => Ok(ExpectedColumnType::Simple("LONGBLOB")),
        "DATE" => Ok(ExpectedColumnType::Simple("DATE")),
        "UUID" => Ok(ExpectedColumnType::Simple("UUID")),
        _ => Err(format!(
            "unsupported AddColumn sql_type `{sql_type}`; extend parse_add_column_sql_type before using it"
        )),
    }
}

fn parse_positive_u64(raw: &str, sql_type: &str) -> Result<u64, String> {
    let trimmed = raw.trim();
    let value = trimmed
        .parse::<u64>()
        .map_err(|_| format!("invalid length in sql_type `{sql_type}`"))?;
    if value == 0 {
        return Err(format!("length must be positive in sql_type `{sql_type}`"));
    }
    Ok(value)
}

fn parse_temporal_scale(raw: &str, sql_type: &str) -> Result<u8, String> {
    let scale = raw
        .trim()
        .parse::<u8>()
        .map_err(|_| format!("invalid temporal precision in sql_type `{sql_type}`"))?;
    if scale > 6 {
        return Err(format!(
            "temporal precision must be 0..=6 in sql_type `{sql_type}`"
        ));
    }
    Ok(scale)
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

    fn update_hash(self, hasher: &mut sha2::Sha256) {
        match self {
            Self::CreateTable { table, definition } => {
                hash_str(hasher, "create_table");
                hash_str(hasher, table);
                hash_u64(hasher, definition.len() as u64);
                for clause in definition {
                    hash_str(hasher, clause);
                }
            }
            Self::AddColumn {
                table,
                column,
                sql_type,
                nullable,
            } => {
                hash_str(hasher, "add_column");
                hash_str(hasher, table);
                hash_str(hasher, column);
                hash_str(hasher, sql_type);
                hash_bool(hasher, nullable);
            }
            Self::DropColumn { table, column } => {
                hash_str(hasher, "drop_column");
                hash_str(hasher, table);
                hash_str(hasher, column);
            }
            Self::AddIndex {
                table,
                index,
                columns,
            } => {
                hash_str(hasher, "add_index");
                hash_str(hasher, table);
                hash_str(hasher, index);
                hash_str(hasher, columns);
            }
            Self::DropTable { table } => {
                hash_str(hasher, "drop_table");
                hash_str(hasher, table);
            }
            Self::Backfill {
                table,
                column,
                value,
                predicate,
            } => {
                hash_str(hasher, "backfill");
                hash_str(hasher, table);
                hash_str(hasher, column);
                hash_str(hasher, value);
                hash_str(hasher, predicate);
            }
        }
    }
}

fn hash_u64(hasher: &mut sha2::Sha256, value: u64) {
    hasher.update(value.to_le_bytes());
}

fn hash_bool(hasher: &mut sha2::Sha256, value: bool) {
    hasher.update([u8::from(value)]);
}

fn hash_str(hasher: &mut sha2::Sha256, value: &str) {
    hash_u64(hasher, value.len() as u64);
    hasher.update(value.as_bytes());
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
/// MatrixOne folds identifiers to lowercase, so only non-empty lowercase
/// identifiers within the 64-byte MySQL/MatrixOne limit are valid.
fn is_canonical_identifier(identifier: &str) -> bool {
    !identifier.is_empty()
        && identifier.len() <= 64
        && identifier
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
}

fn is_valid_contract_version(version: &str) -> bool {
    !version.is_empty()
        && version.len() <= 64
        && version == version.trim()
        && !version.bytes().any(|byte| byte.is_ascii_control())
}

fn is_reserved_control_table(table: &str) -> bool {
    RESERVED_CONTROL_TABLES
        .iter()
        .any(|reserved| reserved.eq_ignore_ascii_case(table))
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
        let mut hasher = sha2::Sha256::new();
        hash_str(&mut hasher, "v1");
        hash_str(&mut hasher, self.version);
        hash_str(&mut hasher, self.mode.as_str());
        hash_u64(&mut hasher, self.steps.len() as u64);
        for step in self.steps {
            step.update_hash(&mut hasher);
        }
        format!("{:x}", hasher.finalize())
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
        if !is_valid_contract_version(self.baseline) {
            return Err(format!(
                "invalid core schema baseline version `{}`",
                self.baseline
            ));
        }
        let mut seen = std::collections::BTreeSet::from([self.baseline]);
        for migration in self.migrations {
            if !is_valid_contract_version(migration.version) {
                return Err(format!(
                    "invalid core schema migration version `{}`",
                    migration.version
                ));
            }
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
            for step in migration.steps {
                if let MigrationStep::Backfill {
                    column, predicate, ..
                } = *step
                {
                    if column.trim().is_empty() || predicate.trim().is_empty() {
                        return Err(format!(
                            "empty backfill column or predicate in {}",
                            migration.version
                        ));
                    }
                    if predicate.contains('?')
                        || predicate.contains(';')
                        || predicate.contains("--")
                        || predicate.contains("/*")
                        || predicate.bytes().any(|b| b.is_ascii_control())
                    {
                        return Err(format!(
                            "invalid backfill predicate in {}: predicates must not contain `?`, `;`, SQL comments, or control characters",
                            migration.version
                        ));
                    }
                }
            }
            if let Some(identifier) = migration
                .steps
                .iter()
                .flat_map(|step| step_identifiers(*step))
                .find(|identifier| !is_canonical_identifier(identifier))
            {
                return Err(format!(
                    "core schema migration {} names `{identifier}`; use the lowercase catalog spelling (non-empty, <= 64 bytes)",
                    migration.version
                ));
            }
            if let Some(table) = migration
                .steps
                .iter()
                .map(|step| step_table(*step))
                .find(|table| is_reserved_control_table(table))
            {
                return Err(format!(
                    "core schema migration {} cannot mutate control-plane table {table}",
                    migration.version
                ));
            }
            // Replay after a committed removal reruns every earlier step, so
            // no step in the same migration may depend on what it removes.
            // Backfill predicates are opaque SQL and may read any column.
            if let Some(conflict) = removal_conflict(migration.steps) {
                return Err(format!(
                    "core schema migration {} {conflict}; move the removal to a later migration",
                    migration.version
                ));
            }
            // Replay starts at step zero. Collect all tables created in this
            // migration first so ordering cannot bypass the rule that a table
            // introduced here must not also be altered or dropped here.
            let mut created = std::collections::BTreeSet::new();
            for step in migration.steps {
                if let MigrationStep::CreateTable { table, definition } = *step
                    && (definition.is_empty()
                        || definition.iter().any(|clause| clause.trim().is_empty())
                        || !created.insert(table))
                {
                    return Err(format!("empty or duplicate CreateTable for {table}"));
                }
            }
            let mut added_columns = std::collections::BTreeSet::new();
            let mut added_indexes = std::collections::BTreeSet::new();
            for step in migration.steps {
                match *step {
                    MigrationStep::AddColumn {
                        table,
                        column,
                        sql_type,
                        ..
                    } => {
                        if created.contains(table) {
                            return Err(format!(
                                "include the complete shape of {table} in CreateTable or alter it in a later migration"
                            ));
                        }
                        parse_add_column_sql_type(sql_type)?;
                        if !added_columns.insert((table, column)) {
                            return Err(format!(
                                "duplicate AddColumn for {table}.{column} in {}",
                                migration.version
                            ));
                        }
                    }
                    MigrationStep::AddIndex {
                        table,
                        index,
                        columns,
                    } => {
                        if created.contains(table) {
                            return Err(format!(
                                "include the complete shape of {table} in CreateTable or alter it in a later migration"
                            ));
                        }
                        if !added_indexes.insert((table, index)) {
                            return Err(format!(
                                "duplicate AddIndex for {table}.{index} in {}",
                                migration.version
                            ));
                        }
                        let mut index_cols = std::collections::BTreeSet::new();
                        for col in columns.split(',').map(str::trim) {
                            if !index_cols.insert(col) {
                                return Err(format!(
                                    "duplicate column `{col}` in AddIndex {table}.{index} in {}",
                                    migration.version
                                ));
                            }
                        }
                    }
                    MigrationStep::DropColumn { table, .. }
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

    /// Validate that every step in `pending` operates only on tables owned by
    /// the source contract (or introduced by an earlier step in `pending`),
    /// never mutates control-plane tables, never re-creates an already owned
    /// table, and never retires an active canonical table. Returns the set of
    /// tables legitimately retired by `pending`.
    pub(crate) fn validate_upgrade_ownership(
        pending: &[CoreSchemaMigration],
        source_manifest_tables: &std::collections::BTreeSet<String>,
        active_canonical_tables: &std::collections::BTreeSet<String>,
    ) -> Result<std::collections::BTreeSet<String>, String> {
        let mut owned = source_manifest_tables.clone();
        let mut retired = std::collections::BTreeSet::new();
        for step in pending.iter().flat_map(|migration| migration.steps) {
            let table = step_table(*step);
            if is_reserved_control_table(table) {
                return Err(format!("cannot mutate control-plane table {table}"));
            }
            match *step {
                MigrationStep::CreateTable { table, .. } => {
                    if !owned.insert(table.to_owned()) {
                        return Err(format!("cannot create already owned table {table}"));
                    }
                    retired.remove(table);
                }
                MigrationStep::DropTable { table } => {
                    if active_canonical_tables
                        .iter()
                        .any(|name| name.eq_ignore_ascii_case(table))
                    {
                        return Err(format!("cannot retire active table {table}"));
                    }
                    if !owned.remove(table) {
                        return Err(format!("cannot retire unowned table {table}"));
                    }
                    retired.insert(table.to_owned());
                }
                MigrationStep::AddColumn { table, .. }
                | MigrationStep::DropColumn { table, .. }
                | MigrationStep::AddIndex { table, .. }
                | MigrationStep::Backfill { table, .. } => {
                    if !owned.contains(table) {
                        return Err(format!("cannot change unowned table {table}"));
                    }
                }
            }
        }
        Ok(retired)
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
                let published_len = self
                    .migrations
                    .len()
                    .checked_sub(pending.len())
                    .ok_or_else(|| "upgrade plan exceeds migration chain length".to_owned())?;
                &self.migrations[..published_len]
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

    #[test]
    fn validate_rejects_control_plane_tables_empty_and_overlong_identifiers() {
        const CTRL_CASES: &[&[MigrationStep]] = &[
            &[MigrationStep::CreateTable {
                table: "astra_schema_contracts",
                definition: &["`id` int NOT NULL"],
            }],
            &[MigrationStep::Backfill {
                table: "astra_schema_contracts",
                column: "version",
                value: "x",
                predicate: "version = 'y'",
            }],
            &[MigrationStep::DropTable {
                table: "astra_schema_contracts",
            }],
            &[MigrationStep::CreateTable {
                table: "astra_schema_migrations",
                definition: &["`id` int NOT NULL"],
            }],
            &[MigrationStep::Backfill {
                table: "astra_schema_migrations",
                column: "version",
                value: "x",
                predicate: "version = 'y'",
            }],
            &[MigrationStep::DropTable {
                table: "astra_schema_migrations",
            }],
        ];
        for steps in CTRL_CASES {
            let migrations = [CoreSchemaMigration { steps, ..M1 }];
            let err = MigrationChain {
                baseline: "base",
                migrations: &migrations,
            }
            .validate()
            .unwrap_err();
            assert!(err.contains("control-plane table"), "{err}");
        }

        const OVERLONG: &str = "a_very_long_identifier_name_that_exceeds_sixty_four_bytes_limit_x";
        assert!(OVERLONG.len() > 64);
        for steps in [
            &[MigrationStep::CreateTable {
                table: "",
                definition: &["`id` int NOT NULL"],
            }][..],
            &[MigrationStep::DropTable { table: "" }][..],
            &[MigrationStep::AddColumn {
                table: "example",
                column: "",
                sql_type: "VARCHAR(16)",
                nullable: true,
            }][..],
            &[MigrationStep::DropColumn {
                table: "example",
                column: "",
            }][..],
            &[MigrationStep::AddIndex {
                table: "example",
                index: "idx_x",
                columns: "user_id, ",
            }][..],
            &[MigrationStep::AddColumn {
                table: "example",
                column: OVERLONG,
                sql_type: "VARCHAR(16)",
                nullable: true,
            }][..],
        ] {
            let migrations = [CoreSchemaMigration { steps, ..M1 }];
            let err = MigrationChain {
                baseline: "base",
                migrations: &migrations,
            }
            .validate()
            .unwrap_err();
            assert!(err.contains("lowercase catalog spelling"), "{err}");
        }

        // Empty/overlong contract versions.
        assert!(
            MigrationChain {
                baseline: "",
                migrations: &[],
            }
            .validate()
            .is_err()
        );
        let bad_version = [CoreSchemaMigration {
            version: OVERLONG,
            ..M1
        }];
        assert!(
            MigrationChain {
                baseline: "base",
                migrations: &bad_version,
            }
            .validate()
            .is_err()
        );
    }

    #[test]
    fn validate_rejects_bad_sql_type_predicate_hazards_and_step_ordering_duplicates() {
        // Padded / invalid AddColumn sql_type.
        const BAD_TYPE_STEPS: &[&[MigrationStep]] = &[
            &[MigrationStep::AddColumn {
                table: "example",
                column: "note",
                sql_type: "",
                nullable: true,
            }],
            &[MigrationStep::AddColumn {
                table: "example",
                column: "note",
                sql_type: "VARCHAR(16) ",
                nullable: true,
            }],
            &[MigrationStep::AddColumn {
                table: "example",
                column: "note",
                sql_type: "VARCHAR(0)",
                nullable: true,
            }],
            &[MigrationStep::AddColumn {
                table: "example",
                column: "note",
                sql_type: "DATETIME(9)",
                nullable: true,
            }],
            &[MigrationStep::AddColumn {
                table: "example",
                column: "note",
                sql_type: "UNKNOWN_T",
                nullable: true,
            }],
        ];
        for steps in BAD_TYPE_STEPS {
            let migrations = [CoreSchemaMigration { steps, ..M1 }];
            assert!(
                MigrationChain {
                    baseline: "base",
                    migrations: &migrations,
                }
                .validate()
                .is_err(),
                "expected sql_type in `{steps:?}` to be rejected"
            );
        }

        // Supported MatrixOne types parse cleanly.
        for good_type in [
            "VARCHAR(16)",
            "CHAR(8)",
            "TEXT",
            "LONGTEXT",
            "JSON",
            "BLOB",
            "BOOLEAN",
            "BOOL",
            "TINYINT",
            "SMALLINT",
            "INT",
            "INTEGER",
            "BIGINT",
            "BIGINT UNSIGNED",
            "FLOAT",
            "DOUBLE",
            "DECIMAL(10, 2)",
            "DATETIME",
            "DATETIME(6)",
            "TIMESTAMP(6)",
            "DATE",
        ] {
            parse_add_column_sql_type(good_type)
                .unwrap_or_else(|err| panic!("expected `{good_type}` to parse: {err}"));
        }

        // Backfill predicate hazards.
        const BAD_PRED_STEPS: &[&[MigrationStep]] = &[
            &[MigrationStep::Backfill {
                table: "example",
                column: "note",
                value: "1",
                predicate: "id = ?",
            }],
            &[MigrationStep::Backfill {
                table: "example",
                column: "note",
                value: "1",
                predicate: "1=1; DROP TABLE auth_users",
            }],
            &[MigrationStep::Backfill {
                table: "example",
                column: "note",
                value: "1",
                predicate: "1=1 -- trailing comment",
            }],
            &[MigrationStep::Backfill {
                table: "example",
                column: "note",
                value: "1",
                predicate: "1=1 /* block */",
            }],
        ];
        for steps in BAD_PRED_STEPS {
            let migrations = [CoreSchemaMigration { steps, ..M1 }];
            assert!(
                MigrationChain {
                    baseline: "base",
                    migrations: &migrations,
                }
                .validate()
                .unwrap_err()
                .contains("invalid backfill predicate"),
                "expected predicate in `{steps:?}` to be rejected"
            );
        }

        // Order-independent CreateTable conflict: AddIndex BEFORE CreateTable.
        let reversed = [CoreSchemaMigration {
            steps: &[
                INDEX,
                MigrationStep::CreateTable {
                    table: "agent_sessions",
                    definition: &["`id` int NOT NULL"],
                },
            ],
            ..M2
        }];
        assert!(
            MigrationChain {
                baseline: "base",
                migrations: &reversed,
            }
            .validate()
            .unwrap_err()
            .contains("later migration")
        );

        // Duplicate AddColumn, duplicate AddIndex, duplicate index columns, blank CreateTable clause.
        let dup_col = [CoreSchemaMigration {
            steps: &[ADD, ADD],
            ..M1
        }];
        assert!(
            MigrationChain {
                baseline: "base",
                migrations: &dup_col,
            }
            .validate()
            .unwrap_err()
            .contains("duplicate AddColumn")
        );
        let dup_idx = [CoreSchemaMigration {
            steps: &[INDEX, INDEX],
            ..M2
        }];
        assert!(
            MigrationChain {
                baseline: "base",
                migrations: &dup_idx,
            }
            .validate()
            .unwrap_err()
            .contains("duplicate AddIndex")
        );
        let dup_idx_col = [CoreSchemaMigration {
            steps: &[MigrationStep::AddIndex {
                table: "agent_sessions",
                index: "idx_dup",
                columns: "user_id, user_id",
            }],
            ..M2
        }];
        assert!(
            MigrationChain {
                baseline: "base",
                migrations: &dup_idx_col,
            }
            .validate()
            .unwrap_err()
            .contains("duplicate column")
        );
        let blank_clause = [CoreSchemaMigration {
            steps: &[MigrationStep::CreateTable {
                table: "fresh_tbl",
                definition: &["`id` int NOT NULL", "   "],
            }],
            ..M2
        }];
        assert!(
            MigrationChain {
                baseline: "base",
                migrations: &blank_clause,
            }
            .validate()
            .is_err()
        );
    }

    #[test]
    fn checksum_is_length_prefixed_and_delimiter_collision_free() {
        let a = CoreSchemaMigration {
            version: "m1",
            mode: MigrationMode::Quiesce,
            steps: &[MigrationStep::Backfill {
                table: "t",
                column: "c",
                value: "a\u{1f}b",
                predicate: "c",
            }],
        };
        let b = CoreSchemaMigration {
            version: "m1",
            mode: MigrationMode::Quiesce,
            steps: &[MigrationStep::Backfill {
                table: "t",
                column: "c",
                value: "a",
                predicate: "b\u{1f}c",
            }],
        };
        let c = CoreSchemaMigration {
            version: "m1",
            mode: MigrationMode::Quiesce,
            steps: &[MigrationStep::Backfill {
                table: "t",
                column: "c",
                value: "a",
                predicate: "b\u{1e}drop_table\u{1f}x",
            }],
        };
        let d = CoreSchemaMigration {
            version: "m1",
            mode: MigrationMode::Quiesce,
            steps: &[
                MigrationStep::Backfill {
                    table: "t",
                    column: "c",
                    value: "a",
                    predicate: "b",
                },
                MigrationStep::DropTable { table: "x" },
            ],
        };
        assert_ne!(a.checksum(), b.checksum());
        assert_ne!(c.checksum(), d.checksum());
    }

    #[test]
    fn ownership_validation_tracks_introductions_retirements_and_conflicts() {
        let source =
            std::collections::BTreeSet::from(["existing".to_owned(), "old_tbl".to_owned()]);
        let active =
            std::collections::BTreeSet::from(["existing".to_owned(), "new_tbl".to_owned()]);

        // Creating an already owned table fails.
        let dup_create = [CoreSchemaMigration {
            version: "m1",
            mode: MigrationMode::Online,
            steps: &[MigrationStep::CreateTable {
                table: "existing",
                definition: &["`id` int NOT NULL"],
            }],
        }];
        assert!(
            MigrationChain::validate_upgrade_ownership(&dup_create, &source, &active)
                .unwrap_err()
                .contains("already owned")
        );

        // Mutating a table after an earlier migration retired it fails.
        let use_after_drop = [
            CoreSchemaMigration {
                version: "m1",
                mode: MigrationMode::Quiesce,
                steps: &[MigrationStep::DropTable { table: "old_tbl" }],
            },
            CoreSchemaMigration {
                version: "m2",
                mode: MigrationMode::Quiesce,
                steps: &[MigrationStep::AddColumn {
                    table: "old_tbl",
                    column: "x",
                    sql_type: "BIGINT",
                    nullable: true,
                }],
            },
        ];
        assert!(
            MigrationChain::validate_upgrade_ownership(&use_after_drop, &source, &active)
                .unwrap_err()
                .contains("unowned table old_tbl")
        );

        // Valid introduce + alter + retire succeeds and returns retired tables.
        let valid = [
            CoreSchemaMigration {
                version: "m1",
                mode: MigrationMode::Online,
                steps: &[MigrationStep::CreateTable {
                    table: "new_tbl",
                    definition: &["`id` int NOT NULL"],
                }],
            },
            CoreSchemaMigration {
                version: "m2",
                mode: MigrationMode::Quiesce,
                steps: &[
                    MigrationStep::AddColumn {
                        table: "new_tbl",
                        column: "note",
                        sql_type: "TEXT",
                        nullable: true,
                    },
                    MigrationStep::DropTable { table: "old_tbl" },
                ],
            },
        ];
        let retired = MigrationChain::validate_upgrade_ownership(&valid, &source, &active).unwrap();
        assert_eq!(
            retired,
            std::collections::BTreeSet::from(["old_tbl".to_owned()])
        );
    }
}
