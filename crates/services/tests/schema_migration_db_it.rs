//! In-place core schema upgrades against a live MatrixOne.
//!
//! Each test owns uniquely named databases. "Previous release" databases are
//! produced by the current bootstrap and then moved back to a synthetic
//! baseline contract with the exact change the test migration reverses, so the
//! upgrade can be compared with a fresh database column by column.

mod common;

use astra_core::MatrixOneSettings;
use astra_services::schema_migration::{
    CoreSchemaMigration, MigrationChain, MigrationMode, MigrationStep,
};
use astra_services::storage::{
    CORE_SCHEMA_CONTRACT_VERSION, QUIESCE_MIGRATIONS_ENV, ensure_core_schema,
    ensure_core_schema_with_migrations,
};
use sqlx::Row;

const TEST_BASELINE: &str = "test-baseline-v0";
const TABLE: &str = "user_llm_models";
const COLUMN: &str = "responses_reasoning_history";

const RESTORE_COLUMN: CoreSchemaMigration = CoreSchemaMigration {
    version: CORE_SCHEMA_CONTRACT_VERSION,
    mode: MigrationMode::Quiesce,
    steps: &[MigrationStep::AddColumn {
        table: TABLE,
        column: COLUMN,
        sql_type: "VARCHAR(16)",
        nullable: true,
    }],
};

static RESTORE_CHAIN: [CoreSchemaMigration; 1] = [RESTORE_COLUMN];

fn chain() -> MigrationChain<'static> {
    MigrationChain {
        baseline: TEST_BASELINE,
        migrations: &RESTORE_CHAIN,
    }
}

fn bootstrap_catalog() -> String {
    std::env::var("ASTRA_DATABASE_BOOTSTRAP_CATALOG").unwrap_or_else(|_| "mysql".into())
}

struct TestDatabase {
    settings: MatrixOneSettings,
    pool: sqlx::MySqlPool,
}

async fn fresh_database(label: &str) -> TestDatabase {
    let mut settings = common::require_db_it_env();
    let mut admin_settings = settings.clone();
    admin_settings.database = bootstrap_catalog();
    let admin = sqlx::mysql::MySqlPoolOptions::new()
        .max_connections(1)
        .connect(&admin_settings.database_url_with_password())
        .await
        .expect("connect bootstrap catalog");
    settings.database = format!(
        "astra_migration_it_{label}_{}",
        uuid::Uuid::new_v4().simple()
    );
    settings.db_pool_max_connections = 4;
    settings.db_pool_min_connections = 1;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE DATABASE `{}`",
        settings.database
    )))
    .execute(&admin)
    .await
    .expect("create isolated database");
    ensure_core_schema(&settings, &bootstrap_catalog())
        .await
        .expect("fresh bootstrap");
    let pool = sqlx::mysql::MySqlPoolOptions::new()
        .max_connections(2)
        .connect(&settings.database_url_with_password())
        .await
        .expect("connect isolated database");
    TestDatabase { settings, pool }
}

/// Turn a current database into one published by a release one migration
/// behind: the reversed change plus the older completion marker.
async fn previous_release_database(label: &str, drop_column: bool) -> TestDatabase {
    let db = fresh_database(label).await;
    if drop_column {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "ALTER TABLE `{TABLE}` DROP COLUMN `{COLUMN}`"
        )))
        .execute(&db.pool)
        .await
        .expect("drop column to emulate the previous release");
    }
    set_contract(&db, TEST_BASELINE).await;
    db
}

async fn set_contract(db: &TestDatabase, version: &str) {
    sqlx::query(
        "UPDATE astra_schema_contracts SET contract_version = ? WHERE component = 'astra-core'",
    )
    .bind(version)
    .execute(&db.pool)
    .await
    .expect("set contract version");
}

// Synthetic older releases must publish the table set they actually owned.
async fn edit_manifest(
    db: &TestDatabase,
    edit: impl FnOnce(&mut Vec<astra_services::storage::CoreSchemaTableSpec>),
) {
    let json: String = sqlx::query_scalar(
        "SELECT table_manifest_json FROM astra_schema_contracts WHERE component = 'astra-core'",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let mut tables = serde_json::from_str(&json).unwrap();
    edit(&mut tables);
    sqlx::query(
        "UPDATE astra_schema_contracts SET table_manifest_json = ? WHERE component = 'astra-core'",
    )
    .bind(serde_json::to_string(&tables).unwrap())
    .execute(&db.pool)
    .await
    .unwrap();
}

async fn contract(db: &TestDatabase) -> String {
    sqlx::query_scalar(
        "SELECT contract_version FROM astra_schema_contracts WHERE component = 'astra-core'",
    )
    .fetch_one(&db.pool)
    .await
    .expect("read contract version")
}

async fn has_column(db: &TestDatabase) -> bool {
    sqlx::query(
        "SELECT 1 FROM information_schema.COLUMNS
         WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND COLUMN_NAME = ?",
    )
    .bind(&db.settings.database)
    .bind(TABLE)
    .bind(COLUMN)
    .fetch_optional(&db.pool)
    .await
    .expect("read column catalog")
    .is_some()
}

async fn ledger(db: &TestDatabase) -> Vec<(String, String, String)> {
    sqlx::query(
        "SELECT version, checksum, mode FROM astra_schema_migrations
         WHERE component = 'astra-core' ORDER BY version",
    )
    .fetch_all(&db.pool)
    .await
    .expect("read migration ledger")
    .into_iter()
    .map(|row| {
        (
            row.get::<String, _>("version"),
            row.get::<String, _>("checksum"),
            row.get::<String, _>("mode"),
        )
    })
    .collect()
}

// Compare live catalogs, independently of the generated manifest. AddColumn
// can change physical column order, but index column order is significant.
// MatrixOne exposes UUID-named index backing tables in COLUMNS. Compare their
// logical definitions through STATISTICS instead.
#[derive(Debug, PartialEq)]
struct SchemaShape {
    columns: Vec<(String, String, String, String, Option<String>)>,
    indexes: Vec<(String, String, i64, String)>,
}

async fn schema_shape(db: &TestDatabase) -> SchemaShape {
    let columns = sqlx::query_as(
        "SELECT TABLE_NAME, COLUMN_NAME, COLUMN_TYPE, IS_NULLABLE, COLUMN_DEFAULT
         FROM information_schema.COLUMNS
         WHERE TABLE_SCHEMA = ? AND TABLE_NAME <> 'astra_schema_migrations'
           AND LEFT(TABLE_NAME, 11) <> '__mo_index_'
         ORDER BY TABLE_NAME, COLUMN_NAME",
    )
    .bind(&db.settings.database)
    .fetch_all(&db.pool)
    .await
    .expect("read column shapes");
    let indexes = sqlx::query_as(
        "SELECT TABLE_NAME, INDEX_NAME, NON_UNIQUE, COLUMN_NAME
         FROM information_schema.STATISTICS
         WHERE TABLE_SCHEMA = ? AND TABLE_NAME <> 'astra_schema_migrations'
         ORDER BY TABLE_NAME, INDEX_NAME, SEQ_IN_INDEX",
    )
    .bind(&db.settings.database)
    .fetch_all(&db.pool)
    .await
    .expect("read index shapes");
    SchemaShape { columns, indexes }
}

async fn insert_session(db: &TestDatabase, session_id: &str) {
    sqlx::query(
        "INSERT INTO agent_sessions (session_id, user_id, title, status, event_count)
         VALUES (?, 'migration-owner', 'kept across upgrade', 'active', 7)",
    )
    .bind(session_id)
    .execute(&db.pool)
    .await
    .expect("insert session");
}

async fn session_events(db: &TestDatabase, session_id: &str) -> Option<(String, i64)> {
    sqlx::query("SELECT title, event_count FROM agent_sessions WHERE session_id = ?")
        .bind(session_id)
        .fetch_optional(&db.pool)
        .await
        .expect("read session")
        .map(|row| {
            (
                row.get::<String, _>("title"),
                row.get::<i64, _>("event_count"),
            )
        })
}

async fn drop_database(db: TestDatabase) {
    let database = db.settings.database.clone();
    db.pool.close().await;
    let mut admin_settings = db.settings;
    admin_settings.database = bootstrap_catalog();
    let admin = sqlx::mysql::MySqlPoolOptions::new()
        .max_connections(1)
        .connect(&admin_settings.database_url_with_password())
        .await
        .expect("connect bootstrap catalog");
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP DATABASE `{database}`")))
        .execute(&admin)
        .await
        .expect("drop isolated database");
}

#[tokio::test]
#[ignore = "requires MatrixOne; run with ASTRA_TEST_DB_IT=1"]
async fn current_schema_checks_published_declarations_and_required_columns() {
    let db = fresh_database("current").await;
    let mut original = String::new();
    edit_manifest(&db, |tables| {
        let table = tables.iter_mut().find(|t| t.name == "auth_users").unwrap();
        original = std::mem::replace(&mut table.ddl_sha256, "a".repeat(64));
    })
    .await;
    let error = ensure_core_schema(&db.settings, &bootstrap_catalog())
        .await
        .unwrap_err();
    assert!(error.to_string().contains("auth_users"), "{error}");
    edit_manifest(&db, |tables| {
        tables
            .iter_mut()
            .find(|t| t.name == "auth_users")
            .unwrap()
            .ddl_sha256 = original;
    })
    .await;
    sqlx::query("ALTER TABLE auth_users DROP COLUMN password_hash")
        .execute(&db.pool)
        .await
        .unwrap();
    let error = ensure_core_schema(&db.settings, &bootstrap_catalog())
        .await
        .unwrap_err();
    assert!(error.to_string().contains("password_hash"), "{error}");
    drop_database(db).await;
}

#[tokio::test]
#[ignore = "requires MatrixOne; run with ASTRA_TEST_DB_IT=1"]
async fn upgrade_in_place_keeps_sessions_and_matches_fresh_schema() {
    let fresh = fresh_database("fresh").await;
    let old = previous_release_database("old", true).await;
    let session_id = format!("migration-{}", uuid::Uuid::new_v4().simple());
    insert_session(&old, &session_id).await;

    for (steps, reason) in [
        (
            &[MigrationStep::DropTable {
                table: "agent_sessions",
            }][..],
            "cannot retire active",
        ),
        (
            &[MigrationStep::DropTable {
                table: "AGENT_SESSIONS",
            }][..],
            "lowercase catalog spelling",
        ),
        (
            &[MigrationStep::DropTable { table: "other_app" }][..],
            "cannot retire unowned",
        ),
    ] {
        let migrations = [CoreSchemaMigration {
            steps,
            ..RESTORE_COLUMN
        }];
        let plan = MigrationChain {
            baseline: TEST_BASELINE,
            migrations: &migrations,
        };
        let err =
            ensure_core_schema_with_migrations(&old.settings, &bootstrap_catalog(), plan, true)
                .await
                .unwrap_err();
        assert!(err.to_string().contains(reason), "{err}");
        assert!(session_events(&old, &session_id).await.is_some());
        assert!(!table_present(&old, "astra_schema_migrations").await);
    }
    // Missing published data blocks the upgrade before any column rewrite.
    sqlx::query("ALTER TABLE agent_sessions RENAME TO retained_sessions")
        .execute(&old.pool)
        .await
        .unwrap();
    let err =
        ensure_core_schema_with_migrations(&old.settings, &bootstrap_catalog(), chain(), true)
            .await
            .unwrap_err();
    assert!(err.to_string().contains("agent_sessions"), "{err}");
    assert!(!table_present(&old, "agent_sessions").await);
    assert!(!table_present(&old, "astra_schema_migrations").await);
    assert!(!has_column(&old).await);
    assert_eq!(contract(&old).await, TEST_BASELINE);
    sqlx::query("ALTER TABLE retained_sessions RENAME TO agent_sessions")
        .execute(&old.pool)
        .await
        .unwrap();

    // A quiesce migration never starts without the operator's opt-in.
    let refused =
        ensure_core_schema_with_migrations(&old.settings, &bootstrap_catalog(), chain(), false)
            .await
            .expect_err("quiesce migration must need opt-in")
            .to_string();
    assert!(refused.contains(QUIESCE_MIGRATIONS_ENV), "{refused}");
    assert!(refused.contains(CORE_SCHEMA_CONTRACT_VERSION), "{refused}");
    assert_eq!(contract(&old).await, TEST_BASELINE);
    assert!(!has_column(&old).await);

    ensure_core_schema_with_migrations(&old.settings, &bootstrap_catalog(), chain(), true)
        .await
        .expect("upgrade in place");
    assert_eq!(contract(&old).await, CORE_SCHEMA_CONTRACT_VERSION);
    assert_eq!(
        ledger(&old).await,
        vec![(
            CORE_SCHEMA_CONTRACT_VERSION.to_string(),
            RESTORE_COLUMN.checksum(),
            "quiesce".to_string()
        )]
    );
    assert_eq!(
        session_events(&old, &session_id).await,
        Some(("kept across upgrade".to_string(), 7)),
        "existing sessions survive the upgrade"
    );
    assert_eq!(schema_shape(&old).await, schema_shape(&fresh).await);

    // A fresh install may have no ledger. An upgraded database requires
    // a binary that recognizes its recorded migration, even when current.
    ensure_core_schema_with_migrations(&fresh.settings, &bootstrap_catalog(), chain(), false)
        .await
        .expect("fresh current database needs no ledger");
    ensure_core_schema_with_migrations(&old.settings, &bootstrap_catalog(), chain(), false)
        .await
        .expect("current database needs no opt-in");
    // The synthetic migration reuses the current contract version, which the
    // shipped chain defines with a different definition.
    let unknown = ensure_core_schema(&old.settings, &bootstrap_catalog())
        .await
        .expect_err("shipped chain does not contain the synthetic migration");
    assert!(
        unknown
            .to_string()
            .contains("was changed after it was applied"),
        "{unknown}"
    );
    assert_eq!(ledger(&old).await.len(), 1);

    drop_database(old).await;
    drop_database(fresh).await;
}

#[tokio::test]
#[ignore = "requires MatrixOne; run with ASTRA_TEST_DB_IT=1"]
async fn shipped_chain_upgrades_the_baseline_online_and_matches_fresh_schema() {
    use astra_services::schema_migration::{CORE_SCHEMA_BASELINE_VERSION, core_schema_chain};

    let fresh = fresh_database("ship_new").await;
    let old = fresh_database("ship_old").await;
    sqlx::query("DROP TABLE `agent_tool_call_details`")
        .execute(&old.pool)
        .await
        .expect("drop the table the baseline does not have");
    edit_manifest(&old, |tables| {
        tables.retain(|table| table.name != "agent_tool_call_details")
    })
    .await;
    set_contract(&old, CORE_SCHEMA_BASELINE_VERSION).await;
    let session_id = format!("shipped-{}", uuid::Uuid::new_v4().simple());
    insert_session(&old, &session_id).await;

    // Creating a table is online: no operator opt-in is needed.
    ensure_core_schema(&old.settings, &bootstrap_catalog())
        .await
        .expect("upgrade the baseline with the shipped chain");

    assert_eq!(contract(&old).await, CORE_SCHEMA_CONTRACT_VERSION);
    let shipped = core_schema_chain().migrations;
    assert_eq!(
        ledger(&old).await,
        shipped
            .iter()
            .map(|migration| (
                migration.version.to_string(),
                migration.checksum(),
                migration.mode.as_str().to_string()
            ))
            .collect::<Vec<_>>()
    );
    assert!(table_present(&old, "agent_tool_call_details").await);
    assert_eq!(schema_shape(&old).await, schema_shape(&fresh).await);
    assert_eq!(
        session_events(&old, &session_id).await,
        Some(("kept across upgrade".to_string(), 7)),
    );

    drop_database(old).await;
    drop_database(fresh).await;
}

#[tokio::test]
#[ignore = "requires MatrixOne; run with ASTRA_TEST_DB_IT=1"]
async fn interrupted_upgrade_resumes_after_its_change_committed() {
    // The column change committed but the process stopped before the ledger
    // and contract were written. Retrying must skip the change and finish.
    let db = previous_release_database("resume", false).await;
    assert!(has_column(&db).await);
    ensure_core_schema_with_migrations(&db.settings, &bootstrap_catalog(), chain(), true)
        .await
        .expect("resume interrupted upgrade");
    assert_eq!(contract(&db).await, CORE_SCHEMA_CONTRACT_VERSION);
    assert_eq!(ledger(&db).await.len(), 1);
    drop_database(db).await;
}

#[tokio::test]
#[ignore = "requires MatrixOne; run with ASTRA_TEST_DB_IT=1"]
async fn concurrent_starts_apply_a_migration_once() {
    // Separate processes cannot serialize on CORE_SCHEMA_INIT_LOCK.
    const CHILD_DB: &str = "ASTRA_MIGRATION_CONCURRENCY_TEST_DB";
    if let Ok(database) = std::env::var(CHILD_DB) {
        let mut settings = common::require_db_it_env();
        assert!(database.starts_with("astra_migration_it_concurrent_"));
        settings.database = database;
        ensure_core_schema_with_migrations(&settings, &bootstrap_catalog(), chain(), true)
            .await
            .unwrap();
        return;
    }
    let db = previous_release_database("concurrent", true).await;
    let start = || {
        tokio::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--ignored",
                "--exact",
                "concurrent_starts_apply_a_migration_once",
            ])
            .env(CHILD_DB, &db.settings.database)
            .kill_on_drop(true)
            .spawn()
            .unwrap()
    };
    let mut first = start();
    let mut second = start();
    let (first, second) = tokio::join!(first.wait(), second.wait());
    assert!(first.unwrap().success() && second.unwrap().success());
    assert_eq!(contract(&db).await, CORE_SCHEMA_CONTRACT_VERSION);
    assert_eq!(ledger(&db).await.len(), 1);
    assert!(has_column(&db).await);
    drop_database(db).await;
}

#[tokio::test]
#[ignore = "requires MatrixOne; run with ASTRA_TEST_DB_IT=1"]
async fn startup_refuses_unknown_contracts_and_edited_migrations() {
    let db = previous_release_database("refuse", true).await;
    ensure_core_schema_with_migrations(&db.settings, &bootstrap_catalog(), chain(), true)
        .await
        .expect("upgrade");

    // A database written by a newer binary, or older than the baseline.
    set_contract(&db, "2099-01-01-v999").await;
    let unknown =
        ensure_core_schema_with_migrations(&db.settings, &bootstrap_catalog(), chain(), true)
            .await
            .expect_err("unknown contract")
            .to_string();
    assert!(unknown.contains("2099-01-01-v999"), "{unknown}");
    assert!(unknown.contains("Keep the database"), "{unknown}");
    assert_eq!(
        contract(&db).await,
        "2099-01-01-v999",
        "refusal changes nothing"
    );

    // Verify history on an ordinary restart without forcing another upgrade.
    set_contract(&db, CORE_SCHEMA_CONTRACT_VERSION).await;
    sqlx::query("UPDATE astra_schema_migrations SET checksum = ? WHERE component = 'astra-core'")
        .bind("0".repeat(64))
        .execute(&db.pool)
        .await
        .expect("edit ledger checksum");
    let edited =
        ensure_core_schema_with_migrations(&db.settings, &bootstrap_catalog(), chain(), true)
            .await
            .expect_err("edited migration")
            .to_string();
    assert!(edited.contains("changed after it was applied"), "{edited}");
    assert_eq!(contract(&db).await, CORE_SCHEMA_CONTRACT_VERSION);

    drop_database(db).await;
}

const LEGACY_COLUMN: &str = "legacy_note";
const RESTORED_INDEX: &str = "idx_user_llm_models_default";
const RETIRED_TABLE: &str = "legacy_retired_projection";

/// Reverses a previous release that had an extra column, lacked an index,
/// kept a retired table and left session titles unset.
const EVERY_STEP_KIND: CoreSchemaMigration = CoreSchemaMigration {
    version: CORE_SCHEMA_CONTRACT_VERSION,
    mode: MigrationMode::Quiesce,
    steps: &[
        MigrationStep::DropColumn {
            table: TABLE,
            column: LEGACY_COLUMN,
        },
        MigrationStep::AddIndex {
            table: TABLE,
            index: RESTORED_INDEX,
            columns: "user_id, is_default, is_active",
        },
        MigrationStep::DropTable {
            table: RETIRED_TABLE,
        },
        MigrationStep::Backfill {
            table: "agent_sessions",
            column: "title",
            value: "backfilled",
            predicate: "title IS NULL AND user_id = 'migration-owner'",
        },
    ],
};

static EVERY_STEP_CHAIN: [CoreSchemaMigration; 1] = [EVERY_STEP_KIND];

fn every_step_chain() -> MigrationChain<'static> {
    MigrationChain {
        baseline: TEST_BASELINE,
        migrations: &EVERY_STEP_CHAIN,
    }
}

async fn index_columns(db: &TestDatabase, table: &str, index: &str) -> Vec<String> {
    sqlx::query(
        "SELECT COLUMN_NAME FROM information_schema.STATISTICS
         WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND INDEX_NAME = ?
         ORDER BY SEQ_IN_INDEX",
    )
    .bind(&db.settings.database)
    .bind(table)
    .bind(index)
    .fetch_all(&db.pool)
    .await
    .expect("read index catalog")
    .into_iter()
    .map(|row| row.get::<String, _>("COLUMN_NAME"))
    .collect()
}

async fn table_present(db: &TestDatabase, table: &str) -> bool {
    sqlx::query("SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?")
        .bind(&db.settings.database)
        .bind(table)
        .fetch_optional(&db.pool)
        .await
        .expect("read table catalog")
        .is_some()
}

async fn session_title(db: &TestDatabase, session_id: &str) -> Option<String> {
    sqlx::query_scalar("SELECT title FROM agent_sessions WHERE session_id = ?")
        .bind(session_id)
        .fetch_one(&db.pool)
        .await
        .expect("read session title")
}

#[tokio::test]
#[ignore = "requires MatrixOne; run with ASTRA_TEST_DB_IT=1"]
async fn column_index_retirement_and_backfill_are_repeatable() {
    let fresh = fresh_database("fresh_steps").await;
    let old = previous_release_database("steps", false).await;
    for statement in [
        format!("ALTER TABLE `{TABLE}` ADD COLUMN `{LEGACY_COLUMN}` VARCHAR(32) NULL"),
        format!("ALTER TABLE `{TABLE}` DROP INDEX `{RESTORED_INDEX}`"),
        format!("CREATE TABLE `{RETIRED_TABLE}` (id VARCHAR(16) PRIMARY KEY)"),
    ] {
        sqlx::query(sqlx::AssertSqlSafe(statement))
            .execute(&old.pool)
            .await
            .expect("emulate the previous release");
    }
    let untitled = format!("migration-{}", uuid::Uuid::new_v4().simple());
    let titled = format!("migration-{}", uuid::Uuid::new_v4().simple());
    sqlx::query(
        "INSERT INTO agent_sessions (session_id, user_id, status, event_count)
         VALUES (?, 'migration-owner', 'active', 0)",
    )
    .bind(&untitled)
    .execute(&old.pool)
    .await
    .expect("insert untitled session");
    insert_session(&old, &titled).await;
    assert!(index_columns(&old, TABLE, RESTORED_INDEX).await.is_empty());

    // Run twice from the baseline: the second pass sees every change already
    // applied, as after an interruption between steps and the ledger write.
    for pass in 0..2 {
        if pass == 1 {
            set_contract(&old, TEST_BASELINE).await;
            sqlx::query("DELETE FROM astra_schema_migrations WHERE component = 'astra-core'")
                .execute(&old.pool)
                .await
                .unwrap();
        }
        edit_manifest(&old, |tables| {
            tables.push(astra_services::storage::CoreSchemaTableSpec {
                name: RETIRED_TABLE.into(),
                owner: "storage".into(),
                ddl_sha256: "a".repeat(64),
            })
        })
        .await;
        ensure_core_schema_with_migrations(
            &old.settings,
            &bootstrap_catalog(),
            every_step_chain(),
            true,
        )
        .await
        .expect("apply every step kind");
        assert_eq!(contract(&old).await, CORE_SCHEMA_CONTRACT_VERSION);
        assert_eq!(schema_shape(&old).await, schema_shape(&fresh).await);
        assert!(!table_present(&old, RETIRED_TABLE).await, "DropTable");
        assert_eq!(
            session_title(&old, &untitled).await.as_deref(),
            Some("backfilled")
        );
        assert_eq!(
            session_title(&old, &titled).await.as_deref(),
            Some("kept across upgrade"),
            "the backfill must not overwrite existing values"
        );
    }
    assert_eq!(ledger(&old).await.len(), 1);

    drop_database(old).await;
    drop_database(fresh).await;
}

#[tokio::test]
#[ignore = "requires MatrixOne; run with ASTRA_TEST_DB_IT=1"]
async fn failed_final_validation_resumes_after_ledger_without_publishing_target() {
    let db = previous_release_database("publish", true).await;
    edit_manifest(&db, |tables| tables.retain(|t| t.name != "agent_bindings")).await;
    // Leave a malformed empty table for canonical bootstrap to reject after migration.
    for sql in [
        "DROP TABLE agent_bindings",
        "CREATE TABLE agent_bindings (id INT PRIMARY KEY)",
    ] {
        sqlx::query(sql).execute(&db.pool).await.unwrap();
    }
    let err = ensure_core_schema_with_migrations(&db.settings, &bootstrap_catalog(), chain(), true)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("agent_bindings"), "{err}");
    // Changes and the ledger row have committed; recreating would lose them.
    assert!(
        err.to_string().contains("keep the database")
            && err.to_string().contains("astra_schema_migrations ledger"),
        "{err}"
    );
    assert_eq!(contract(&db).await, TEST_BASELINE);
    assert_eq!(ledger(&db).await.len(), 1);
    sqlx::query("DROP TABLE agent_bindings")
        .execute(&db.pool)
        .await
        .unwrap();
    // No opt-in: the rewrite has already committed. The new table still needs creation.
    ensure_core_schema_with_migrations(&db.settings, &bootstrap_catalog(), chain(), false)
        .await
        .expect("resume canonical bootstrap");
    assert!(table_present(&db, "agent_bindings").await);
    assert_eq!(contract(&db).await, CORE_SCHEMA_CONTRACT_VERSION);
    assert_eq!(ledger(&db).await.len(), 1);
    drop_database(db).await;
}

#[tokio::test]
#[ignore = "requires MatrixOne; run with ASTRA_TEST_DB_IT=1"]
async fn a_plan_that_touches_an_unowned_table_changes_nothing() {
    const FOREIGN: &str = "other_app";
    let db = previous_release_database("unowned", true).await;
    for sql in [
        "CREATE TABLE other_app (id INT PRIMARY KEY, payload VARCHAR(16) NULL)",
        "INSERT INTO other_app VALUES (1, 'kept')",
    ] {
        sqlx::query(sql).execute(&db.pool).await.unwrap();
    }
    // The first step is valid; the second reaches a table outside the
    // source manifest. Neither may run.
    const STEPS: &[MigrationStep] = &[
        MigrationStep::AddColumn {
            table: TABLE,
            column: COLUMN,
            sql_type: "VARCHAR(16)",
            nullable: true,
        },
        MigrationStep::DropColumn {
            table: FOREIGN,
            column: "payload",
        },
    ];
    let migrations = [CoreSchemaMigration {
        steps: STEPS,
        ..RESTORE_COLUMN
    }];
    let plan = MigrationChain {
        baseline: TEST_BASELINE,
        migrations: &migrations,
    };
    let error = ensure_core_schema_with_migrations(&db.settings, &bootstrap_catalog(), plan, true)
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("cannot change unowned table other_app"),
        "{error}"
    );
    let payload: Option<String> = sqlx::query_scalar("SELECT payload FROM other_app WHERE id = 1")
        .fetch_one(&db.pool)
        .await
        .expect("foreign column and row survive");
    assert_eq!(payload.as_deref(), Some("kept"));
    assert!(!has_column(&db).await, "the valid first step did not run");
    assert!(!table_present(&db, "astra_schema_migrations").await);
    assert_eq!(contract(&db).await, TEST_BASELINE);

    // A noncanonical spelling would miss the catalog and certify a drop
    // that never happened; it is refused before any mutation.
    let mixed = [CoreSchemaMigration {
        steps: &[MigrationStep::DropColumn {
            table: TABLE,
            column: "LEGACY_NOTE",
        }],
        ..RESTORE_COLUMN
    }];
    let error = ensure_core_schema_with_migrations(
        &db.settings,
        &bootstrap_catalog(),
        MigrationChain {
            baseline: TEST_BASELINE,
            migrations: &mixed,
        },
        true,
    )
    .await
    .unwrap_err();
    assert!(
        error.to_string().contains("lowercase catalog spelling"),
        "{error}"
    );
    assert!(!table_present(&db, "astra_schema_migrations").await);
    assert_eq!(contract(&db).await, TEST_BASELINE);
    drop_database(db).await;
}

#[tokio::test]
#[ignore = "requires MatrixOne; run with ASTRA_TEST_DB_IT=1"]
async fn lease_takeover_stops_the_next_step_and_ledger_write() {
    const TAKEOVER: MigrationStep = MigrationStep::Backfill {
        table: "astra_schema_contracts",
        column: "bootstrap_holder_id",
        value: "replacement",
        predicate: "component='astra-core'",
    };
    for steps in [
        &[
            TAKEOVER,
            MigrationStep::DropColumn {
                table: TABLE,
                column: COLUMN,
            },
        ][..],
        &[TAKEOVER][..],
    ] {
        let db = previous_release_database("takeover", false).await;
        let migrations = [CoreSchemaMigration {
            steps,
            ..RESTORE_COLUMN
        }];
        let plan = MigrationChain {
            baseline: TEST_BASELINE,
            migrations: &migrations,
        };
        let error =
            ensure_core_schema_with_migrations(&db.settings, &bootstrap_catalog(), plan, true)
                .await
                .unwrap_err();
        assert!(error.to_string().contains("lost its lease"), "{error}");
        assert!(has_column(&db).await);
        assert!(ledger(&db).await.is_empty());
        assert_eq!(contract(&db).await, TEST_BASELINE);
        drop_database(db).await;
    }
}

#[tokio::test]
#[ignore = "requires MatrixOne; run with ASTRA_TEST_DB_IT=1"]
async fn same_name_does_not_certify_column_or_index_shape() {
    let db = previous_release_database("drift", true).await;
    sqlx::query(
        "ALTER TABLE user_llm_models ADD COLUMN responses_reasoning_history VARCHAR(12) NULL",
    )
    .execute(&db.pool)
    .await
    .unwrap();
    let error =
        ensure_core_schema_with_migrations(&db.settings, &bootstrap_catalog(), chain(), true)
            .await
            .unwrap_err();
    assert!(
        error.to_string().contains("incompatible migration column"),
        "{error}"
    );
    let migrations = [CoreSchemaMigration {
        steps: &[MigrationStep::AddIndex {
            table: TABLE,
            index: RESTORED_INDEX,
            columns: "is_active, is_default, user_id",
        }],
        ..RESTORE_COLUMN
    }];
    let plan = MigrationChain {
        baseline: TEST_BASELINE,
        migrations: &migrations,
    };
    let error = ensure_core_schema_with_migrations(&db.settings, &bootstrap_catalog(), plan, true)
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("incompatible migration index"),
        "{error}"
    );
    assert_eq!(contract(&db).await, TEST_BASELINE);
    assert!(ledger(&db).await.is_empty());
    drop_database(db).await;
}

#[tokio::test]
#[ignore = "requires MatrixOne; run with ASTRA_TEST_DB_IT=1"]
async fn same_columns_cannot_hide_an_unexpected_unique_constraint() {
    let db = previous_release_database("unique", false).await;
    for sql in [
        "ALTER TABLE user_llm_models DROP INDEX idx_user_llm_models_default",
        "ALTER TABLE user_llm_models ADD UNIQUE INDEX idx_user_llm_models_default (user_id,is_default,is_active)",
    ] {
        sqlx::query(sql).execute(&db.pool).await.unwrap();
    }
    let migrations = [CoreSchemaMigration {
        steps: &[MigrationStep::AddIndex {
            table: TABLE,
            index: RESTORED_INDEX,
            columns: "user_id,is_default,is_active",
        }],
        ..RESTORE_COLUMN
    }];
    let plan = MigrationChain {
        baseline: TEST_BASELINE,
        migrations: &migrations,
    };
    let error = ensure_core_schema_with_migrations(&db.settings, &bootstrap_catalog(), plan, true)
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("incompatible migration index"),
        "{error}"
    );
    assert!(ledger(&db).await.is_empty());
    assert_eq!(contract(&db).await, TEST_BASELINE);
    drop_database(db).await;
}

#[tokio::test]
#[ignore = "requires MatrixOne; run with ASTRA_TEST_DB_IT=1"]
async fn skipped_release_creates_the_table_before_later_index_migration() {
    const FENCES: &str = "agent_session_lifecycle_fences";
    const INDEX: &str = "idx_agent_session_fences_pending_delete";
    const MIDDLE: &str = "test-middle";
    const CREATE: MigrationStep = MigrationStep::CreateTable {
        table: FENCES,
        definition: &[
            "`session_id` varchar(64) NOT NULL",
            "`user_id` varchar(128) NOT NULL",
            "`delete_requested_at` datetime(6) DEFAULT NULL",
            "`database_deleted_at` datetime(6) DEFAULT NULL",
            "`created_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)",
            "`updated_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)",
            "PRIMARY KEY (`user_id`,`session_id`)",
        ],
    };
    let migrations = [
        CoreSchemaMigration {
            version: MIDDLE,
            mode: MigrationMode::Online,
            steps: &[CREATE],
        },
        CoreSchemaMigration {
            version: CORE_SCHEMA_CONTRACT_VERSION,
            mode: MigrationMode::Online,
            steps: &[MigrationStep::AddIndex {
                table: FENCES,
                index: INDEX,
                columns: "database_deleted_at, delete_requested_at, user_id, session_id",
            }],
        },
    ];
    let plan = MigrationChain {
        baseline: TEST_BASELINE,
        migrations: &migrations,
    };
    let fresh = fresh_database("fresh_fences").await;
    let expected = schema_shape(&fresh).await;
    drop_database(fresh).await;
    // A previous CREATE may have committed before the ledger write. A
    // same-name table with a missing non-indexed column is not that receipt.
    let drift = previous_release_database("drift_fences", false).await;
    for sql in [
        "ALTER TABLE agent_session_lifecycle_fences DROP INDEX idx_agent_session_fences_pending_delete",
        "ALTER TABLE agent_session_lifecycle_fences DROP COLUMN updated_at",
    ] {
        sqlx::query(sql).execute(&drift.pool).await.unwrap();
    }
    let error =
        ensure_core_schema_with_migrations(&drift.settings, &bootstrap_catalog(), plan, false)
            .await
            .unwrap_err();
    assert!(
        error.to_string().contains("incompatible migration table"),
        "{error}"
    );
    assert!(ledger(&drift).await.is_empty());
    assert_eq!(contract(&drift).await, TEST_BASELINE);
    assert!(index_columns(&drift, FENCES, INDEX).await.is_empty());
    drop_database(drift).await;

    for (version, table_exists) in [
        (TEST_BASELINE, false),
        (TEST_BASELINE, true),
        (MIDDLE, true),
    ] {
        let db = previous_release_database("fences", false).await;
        if version == TEST_BASELINE {
            edit_manifest(&db, |tables| tables.retain(|t| t.name != FENCES)).await;
        }
        if !table_exists {
            sqlx::query("DROP TABLE agent_session_lifecycle_fences")
                .execute(&db.pool)
                .await
                .unwrap();
        } else {
            // Independently reconstruct a fresh install of the middle release.
            sqlx::query("ALTER TABLE agent_session_lifecycle_fences DROP INDEX idx_agent_session_fences_pending_delete")
                .execute(&db.pool).await.unwrap();
            set_contract(&db, version).await;
        }
        ensure_core_schema_with_migrations(&db.settings, &bootstrap_catalog(), plan, false)
            .await
            .unwrap();
        assert_eq!(schema_shape(&db).await, expected);
        assert_eq!(
            ledger(&db).await.len(),
            if version == TEST_BASELINE { 2 } else { 1 }
        );
        assert_eq!(contract(&db).await, CORE_SCHEMA_CONTRACT_VERSION);
        if version == MIDDLE {
            // A fresh middle release never executed the first migration.
            // Replay after the second ledger write and restart after publication.
            set_contract(&db, MIDDLE).await;
            for _ in 0..2 {
                ensure_core_schema_with_migrations(&db.settings, &bootstrap_catalog(), plan, false)
                    .await
                    .unwrap();
                assert_eq!(contract(&db).await, CORE_SCHEMA_CONTRACT_VERSION);
                assert_eq!(ledger(&db).await.len(), 1);
            }
        }
        drop_database(db).await;
    }
}
