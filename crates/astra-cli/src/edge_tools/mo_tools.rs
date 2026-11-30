//! MatrixOne SQL query and rollback support.
//!
//! Connection details are read from environment variables:
//!   MATRIXONE_HOST (default: localhost)
//!   MATRIXONE_PORT (default: 6001)
//!   MATRIXONE_USER (default: root)
//!   MATRIXONE_PASSWORD (default: dev-only; set for production!)
//!   ASTRA_DATABASE (default: astra_runtime)
//!   ASTRA_DATABASE_PREFIX (optional; effective DB = prefix + ASTRA_DATABASE)
//!
//! Uses the `mysql` CLI client (MySQL protocol compatible), same pattern as
//! git tools — shell out to native CLI for zero Rust-side connection overhead.

use astra_core::{ErrorKind, ToolFailureEvidence};
use astra_tools::execution_outcome::{insert_not_executed_fact, insert_unknown_execution_fact};
pub(crate) use astra_turn_core::database_snapshots::{
    DatabaseSnapshotRollbackEntry, DatabaseSnapshotRollbackJournal,
};
use astra_turn_core::safety_middleware::sql_requires_pre_state_snapshot as mo_query_requires_pre_state_snapshot;
use std::{process::Command, sync::OnceLock, time::Duration};
use tokio_util::sync::CancellationToken;

use super::{ToolExecutionOutcome, ToolExecutor};
use crate::tool_safety_guard::check_sql_safety;
use serde_json::Value;
use uuid::Uuid;

// ─── MatrixOne connection helper ────────────────────────────────────────────

/// A failed lookup must leave the account eligible for a later retry.
fn mo_current_account() -> Result<&'static str, String> {
    static ACCOUNT: OnceLock<String> = OnceLock::new();
    if let Some(account) = ACCOUNT.get() {
        return Ok(account);
    }
    let result = mo_execute_sql("SELECT current_account_name() AS name", None, None);
    if result.is_error {
        return Err(result.output);
    }
    let account = result
        .output
        .lines()
        .filter_map(|line| line.strip_prefix('|')?.strip_suffix('|'))
        .nth(1)
        .map(str::trim)
        .filter(|account| !account.is_empty())
        .ok_or_else(|| "Error: MatrixOne did not return the current account name.".to_string())?;
    Ok(ACCOUNT.get_or_init(|| account.to_string()))
}

fn mo_database() -> &'static str {
    use std::sync::OnceLock;
    static DB: OnceLock<String> = OnceLock::new();
    DB.get_or_init(|| astra_core::resolve_database_name(&|k| std::env::var(k).ok()))
}

fn resolved_mo_database(database: Option<&str>) -> String {
    database
        .map(str::trim)
        .filter(|database| !database.is_empty())
        .map(ToString::to_string)
        .unwrap_or_else(|| mo_database().to_string())
}

fn mo_create_snapshot_sql(name: &str, database: Option<&str>) -> String {
    astra_services::snapshot_sql::create_snapshot_for_db_sql(name, &resolved_mo_database(database))
}

fn mo_restore_snapshot_sql(name: &str, database: Option<&str>) -> Result<String, String> {
    Ok(
        astra_services::snapshot_sql::restore_database_from_snapshot_sql(
            name,
            mo_current_account()?,
            &resolved_mo_database(database),
        ),
    )
}

fn mo_pre_state_snapshot_name() -> String {
    format!("moq_{}", Uuid::now_v7().simple())
}

fn mo_mysql_cmd(database: Option<&str>) -> Result<Command, String> {
    let settings = astra_core::MatrixOneSettings::from_env_strict()
        .map_err(|e| format!("Error: {e}. Set MATRIXONE_PASSWORD before using MatrixOne tools."))?;
    Ok(settings.mysql_cmd(database))
}

const MYSQL_TIMEOUT: Duration = Duration::from_secs(120);
const MYSQL_PREVIEW_BYTES: usize = 20_000;
const MYSQL_STDERR_LIMIT: usize = 64 * 1024;

fn mysql_result_lost(code: u16) -> bool {
    matches!(code, 2006 | 2013 | 2055)
}

fn mysql_error_identity(stderr: &str) -> Option<(u16, &str, bool)> {
    let mut diagnostics = stderr.lines().filter_map(|line| {
        let (code, tail) = line.strip_prefix("ERROR ")?.split_once(" (")?;
        let (state, message) = tail.split_once(')')?;
        let at_statement = message.starts_with(" at line ");
        if state.len() != 5
            || !state
                .bytes()
                .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit())
            || !(message.starts_with(':') || at_statement)
        {
            return None;
        }
        Some((code.parse().ok()?, state, at_statement))
    });
    let first = diagnostics.next()?;
    // A later connection loss can hide effects regardless of the first error.
    Some(if mysql_result_lost(first.0) {
        first
    } else {
        diagnostics
            .find(|(code, _, _)| mysql_result_lost(*code))
            .unwrap_or(first)
    })
}

fn mo_failure(output: String, kind: ErrorKind, outcome_unknown: bool) -> ToolExecutionOutcome {
    let mut evidence = ToolFailureEvidence::from_error_kind(if outcome_unknown {
        ErrorKind::ToolOutcomeUnknown
    } else {
        kind
    });
    evidence.kind = kind;
    let mut outcome = ToolExecutionOutcome::error_with_evidence(output, evidence);
    if outcome_unknown && let Some(fields) = outcome.tool_result_fields.as_mut() {
        insert_unknown_execution_fact(fields);
    }
    outcome
}

/// Execute one mysql client command with the shared subprocess owner.
fn mo_execute_sql(
    sql: &str,
    database: Option<&str>,
    cancel: Option<&CancellationToken>,
) -> ToolExecutionOutcome {
    let configured = match mo_mysql_cmd(database) {
        Ok(command) => command,
        Err(error) => return mo_failure(error, ErrorKind::ToolBinding, false),
    };
    let mut args = configured
        .get_args()
        .map(|arg| arg.to_string_lossy().into_owned())
        .collect::<Vec<_>>();
    args.extend(["--skip-reconnect".into(), "-e".into(), sql.into()]);

    // Extra bytes let a character crossing the preview boundary decode intact.
    let mut stdout = Vec::new();
    let mut newline_count = 0;
    let mut truncated = false;
    let result = astra_sandbox::run_sync_process_with_stdout(
        "mysql",
        &args,
        MYSQL_TIMEOUT,
        MYSQL_STDERR_LIMIT,
        cancel,
        |command, _| {
            for (key, value) in configured.get_envs() {
                if let Some(value) = value {
                    command.env(key, value);
                }
            }
            Ok(())
        },
        Some(&mut |chunk| {
            newline_count += chunk.iter().filter(|&&byte| byte == b'\n').count();
            let take = chunk.len().min(MYSQL_PREVIEW_BYTES + 3 - stdout.len());
            stdout.extend_from_slice(&chunk[..take]);
            truncated |= take < chunk.len();
        }),
    );
    let output = match result {
        Ok(result) => result.output,
        Err(error) => {
            let kind = match error.phase {
                "cancellation" => {
                    let mut outcome =
                        super::cancelled_tool_execution_outcome("mo_query", error.started);
                    if error.started
                        && let Some(fields) = outcome.tool_result_fields.as_mut()
                    {
                        insert_unknown_execution_fact(fields);
                    }
                    return outcome;
                }
                "timeout" => ErrorKind::ToolTimeout,
                "output limit" => ErrorKind::ResourceLimit,
                "spawn" => ErrorKind::ToolUnavailable,
                _ => ErrorKind::DatabaseError,
            };
            tracing::warn!(
                target: "astra.agent",
                component = "mo_query",
                phase = error.phase,
                process_started = error.started,
                error_kind = kind.as_str(),
                "MatrixOne client stopped without a query result"
            );
            let mut message = format!("Error: mysql {error}");
            if error.phase == "spawn" {
                message.push_str(". Check that mysql or mariadb-client is installed.");
            }
            return mo_failure(message, kind, error.started);
        }
    };

    let stdout = String::from_utf8_lossy(&stdout);
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let detail = if stderr.trim().is_empty() {
            stdout.trim()
        } else {
            stderr.trim()
        };
        let message = format!(
            "Error: {}",
            astra_text_utils::str_preview::truncate_str(detail, MYSQL_PREVIEW_BYTES)
        );
        let identity = mysql_error_identity(&stderr);
        let mysql_code = identity.map(|(code, _, _)| code);
        // A SQL error reported at a statement line is not a connection setup failure.
        let unreachable = matches!(identity, Some((2002 | 2003 | 2005, _, false)));
        // Losing a connection after dispatch can hide effects even without a snapshot.
        let lost = mysql_code.is_some_and(mysql_result_lost);
        let unknown = lost || output.status.code().is_none();
        let kind = match mysql_code {
            _ if unreachable || lost => ErrorKind::Network,
            Some(1045) => ErrorKind::Auth,
            _ => match astra_core::classify_tool_output(&message) {
                ErrorKind::Unknown => ErrorKind::DatabaseError,
                kind => kind,
            },
        };
        let mut failure = mo_failure(message, kind, unknown);
        if let Some((code, state, _)) = identity {
            let fields = failure.tool_result_fields.get_or_insert_default();
            fields.insert("mysql_error_code".into(), Value::from(code));
            fields.insert("mysql_sqlstate".into(), Value::from(state));
            if unreachable && !unknown {
                insert_not_executed_fact(fields);
            }
        }
        tracing::warn!(
            target: "astra.agent",
            component = "mo_query",
            error_kind = kind.as_str(),
            mysql_error_code = mysql_code,
            mysql_sqlstate = identity.map(|(_, state, _)| state),
            outcome_unknown = unknown,
            "MatrixOne client returned a query error"
        );
        return failure;
    }
    if stdout.is_empty() {
        return ToolExecutionOutcome::ok("OK (no results)".to_string());
    }
    let boundary = stdout.floor_char_boundary(MYSQL_PREVIEW_BYTES);
    let preview = &stdout[..boundary];
    let output = if truncated || boundary < stdout.len() {
        format!(
            "{preview}\n[truncated at 20KB: showing ~{} of {} rows. Use LIMIT to narrow results.]",
            preview.matches('\n').count(),
            newline_count,
        )
    } else {
        stdout.into_owned()
    };
    ToolExecutionOutcome::ok(output)
}

// ─── Tool implementations ───────────────────────────────────────────────────

impl ToolExecutor {
    #[cfg(test)]
    fn record_database_snapshot_rollback(
        &self,
        snapshot_id: impl Into<String>,
        database: Option<String>,
    ) {
        let turn_index = self
            .journal_turn_index
            .load(std::sync::atomic::Ordering::Relaxed);
        match self.database_snapshot_journal.lock() {
            Ok(mut journal) => journal.record(snapshot_id, database, turn_index),
            Err(poisoned) => poisoned
                .into_inner()
                .record(snapshot_id, database, turn_index),
        }
    }

    fn execute_snapshot_rollback(
        &self,
        entry: &DatabaseSnapshotRollbackEntry,
        operation: astra_turn_core::database_snapshots::SnapshotRollbackOperation,
    ) -> Result<(), String> {
        use astra_turn_core::database_snapshots::SnapshotRollbackOperation;
        let sql = match operation {
            SnapshotRollbackOperation::Restore => {
                mo_restore_snapshot_sql(&entry.snapshot_id, entry.database.as_deref())?
            }
            SnapshotRollbackOperation::Drop => {
                astra_services::snapshot_sql::drop_snapshot_sql(&entry.snapshot_id)
            }
        };
        let result = mo_execute_sql(&sql, None, None);
        if result.is_error {
            Err(result.output)
        } else {
            Ok(())
        }
    }

    /// `mo_query`: Execute a SQL query against MatrixOne.
    /// Foundation tool for all database operations.
    /// Blocks destructive DDL/DML (DROP, DELETE, TRUNCATE, ALTER, GRANT, REVOKE)
    /// unless the caller explicitly passes `"allow_destructive": true`.
    /// Mutating queries capture a pre-state snapshot before execution so the
    /// runtime can surface a concrete rollback hint on staged mutations.
    pub(crate) async fn mo_query_with_metadata(
        &self,
        args: &Value,
        cancel_token: Option<&tokio_util::sync::CancellationToken>,
    ) -> ToolExecutionOutcome {
        let sql = match args.get("sql").and_then(Value::as_str) {
            Some(s) if !s.trim().is_empty() => s,
            _ => {
                return ToolExecutionOutcome::error(
                    "Error: missing or empty 'sql' parameter".to_string(),
                );
            }
        };

        // Safety gate: block destructive operations unless explicitly allowed
        let allow_destructive = args
            .get("allow_destructive")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        if !allow_destructive && let Some(kind) = check_sql_safety(sql) {
            return ToolExecutionOutcome::error(format!(
                "Error: {kind} statements are blocked by default. \
                     Pass \"allow_destructive\": true to confirm execution."
            ));
        }

        let needs_snapshot = mo_query_requires_pre_state_snapshot(sql, allow_destructive);
        let sql = sql.to_owned();
        let database = args
            .get("database")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let journal = self.database_snapshot_journal.clone();
        let turn = self
            .journal_turn_index
            .load(std::sync::atomic::Ordering::Relaxed);
        let cancel = cancel_token
            .map(CancellationToken::child_token)
            .unwrap_or_default();
        let _cancel_on_drop = cancel.clone().drop_guard();
        match tokio::task::spawn_blocking(move || {
            let database = database.as_deref();
            if !needs_snapshot {
                return mo_execute_sql(&sql, database, Some(&cancel));
            }
            astra_turn_core::database_snapshots::with_journal_mut(
                &journal,
                "execute_mo_query",
                |journal| {
                    let snapshot_id = mo_pre_state_snapshot_name();
                    let resolved_database = resolved_mo_database(database);
                    let mut snapshot = mo_execute_sql(
                        &mo_create_snapshot_sql(&snapshot_id, database), None, Some(&cancel),
                    );
                    if snapshot.is_error {
                        snapshot.output = format!(
                            "Error: failed to capture pre-state snapshot {snapshot_id} before executing query.\n{}",
                            snapshot.output,
                        );
                        return snapshot;
                    }
                    journal.record(snapshot_id.clone(), Some(resolved_database.clone()), turn);
                    let mut outcome = mo_execute_sql(&sql, database, Some(&cancel)).after_prior_execution();
                    let fields = outcome.tool_result_fields.get_or_insert_with(Default::default);
                    fields.insert("pre_state_snapshot_id".into(), Value::String(snapshot_id));
                    fields.insert("pre_state_snapshot_database".into(), Value::String(resolved_database));
                    outcome
                },
            )
        })
        .await
        {
            Ok(outcome) => outcome,
            Err(error) => mo_failure(
                format!("Error: MatrixOne worker did not return an outcome: {error}"),
                ErrorKind::ToolOutcomeUnknown,
                true,
            ),
        }
    }

    pub(crate) fn rollback_database_snapshots(&self, args: &Value) -> String {
        astra_turn_core::database_snapshots::rollback_database_snapshots(
            &self.database_snapshot_journal,
            args,
            self.journal_turn_index
                .load(std::sync::atomic::Ordering::Relaxed),
            &resolved_mo_database(None),
            |entry, operation| self.execute_snapshot_rollback(entry, operation),
        )
    }
}

// ─── Tests ──────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::super::ToolExecutor;
    use super::{
        DatabaseSnapshotRollbackJournal, mo_create_snapshot_sql, mo_execute_sql, mo_mysql_cmd,
        mo_pre_state_snapshot_name, mo_query_requires_pre_state_snapshot,
    };
    use crate::tool_safety_guard::check_sql_safety;
    use astra_turn_core::database_snapshots::is_valid_snapshot_name;
    use serde_json::Value;
    use std::sync::{Mutex, MutexGuard, OnceLock};

    fn env_guard() -> MutexGuard<'static, ()> {
        static ENV_LOCK: OnceLock<Mutex<()>> = OnceLock::new();
        ENV_LOCK
            .get_or_init(|| Mutex::new(()))
            .lock()
            .expect("env lock poisoned")
    }

    // ── Validation ──

    #[test]
    fn valid_snapshot_names() {
        assert!(is_valid_snapshot_name("my_snapshot"));
        assert!(is_valid_snapshot_name("snapshot-123"));
        assert!(is_valid_snapshot_name("br_main"));
        assert!(is_valid_snapshot_name("abc"));
    }

    #[test]
    fn invalid_snapshot_names() {
        assert!(!is_valid_snapshot_name(""));
        assert!(!is_valid_snapshot_name("snap shot")); // space
        assert!(!is_valid_snapshot_name("snap;shot")); // semicolon
        assert!(!is_valid_snapshot_name("snap'shot")); // quote
        assert!(!is_valid_snapshot_name(&"a".repeat(65))); // too long
    }

    #[test]
    fn mo_query_snapshot_guard_only_triggers_for_mutations() {
        assert!(!mo_query_requires_pre_state_snapshot(
            "SELECT * FROM metrics",
            false
        ));
        assert!(!mo_query_requires_pre_state_snapshot("SHOW TABLES", false));
        assert!(mo_query_requires_pre_state_snapshot(
            "UPDATE metrics SET value = 1",
            false
        ));
        assert!(mo_query_requires_pre_state_snapshot(
            "DELETE FROM metrics",
            true
        ));
        // Pure reads never snapshot, even with allow_destructive.
        assert!(!mo_query_requires_pre_state_snapshot("SELECT 1", true));
        assert!(!mo_query_requires_pre_state_snapshot(
            "EXPLAIN SELECT 1",
            true
        ));
        // Unknown keyword covered when destructive ops are permitted.
        assert!(mo_query_requires_pre_state_snapshot("MERGE INTO t", true));
        assert!(!mo_query_requires_pre_state_snapshot("MERGE INTO t", false));
    }

    #[test]
    fn mo_pre_state_snapshot_name_is_valid() {
        let name = mo_pre_state_snapshot_name();
        assert!(name.starts_with("moq_"));
        assert!(is_valid_snapshot_name(&name));
    }

    #[test]
    fn mo_create_snapshot_sql_honors_database_override() {
        assert_eq!(
            mo_create_snapshot_sql("snap_1", Some("analytics")),
            "CREATE SNAPSHOT `snap_1` FOR DATABASE `analytics`"
        );
    }

    #[test]
    fn database_snapshot_journal_turn_plan_uses_earliest_snapshot_per_database() {
        let mut journal = DatabaseSnapshotRollbackJournal::default();
        journal.record("snap_analytics_1", Some("analytics".into()), 7);
        journal.record("snap_analytics_2", Some("analytics".into()), 7);
        journal.record("snap_reporting_1", Some("reporting".into()), 7);
        journal.record("snap_other_turn", Some("analytics".into()), 8);

        let plan = journal.restore_plan_for_turn(7);
        let snapshot_ids: Vec<_> = plan
            .iter()
            .map(|entry| entry.snapshot_id.as_str())
            .collect();
        assert_eq!(snapshot_ids, vec!["snap_analytics_1", "snap_reporting_1"]);
        assert_eq!(plan[0].database.as_deref(), Some("analytics"));
        assert_eq!(plan[1].database.as_deref(), Some("reporting"));
    }

    #[test]
    fn database_snapshot_journal_turn_plan_since_checkpoint_uses_subset() {
        let mut journal = DatabaseSnapshotRollbackJournal::default();
        journal.record("snap_analytics_1", Some("analytics".into()), 7);
        let checkpoint = journal.checkpoint();
        journal.record("snap_analytics_2", Some("analytics".into()), 7);
        journal.record("snap_reporting_1", Some("reporting".into()), 7);

        let plan = journal.restore_plan_for_turn_since(7, checkpoint);
        let snapshot_ids: Vec<_> = plan
            .iter()
            .map(|entry| entry.snapshot_id.as_str())
            .collect();
        assert_eq!(snapshot_ids, vec!["snap_analytics_2", "snap_reporting_1"]);
    }

    #[test]
    fn rollback_database_snapshots_list_reports_recorded_entries() {
        let executor = ToolExecutor::new(std::env::temp_dir());
        executor
            .journal_turn_index
            .store(3, std::sync::atomic::Ordering::Relaxed);
        executor.record_database_snapshot_rollback("snap_1", Some("analytics".into()));
        executor
            .journal_turn_index
            .store(4, std::sync::atomic::Ordering::Relaxed);
        executor.record_database_snapshot_rollback("snap_2", Some("reporting".into()));

        let result = executor.rollback_database_snapshots(&serde_json::json!({"scope": "list"}));
        let value: Value = serde_json::from_str(&result).expect("rollback_database_snapshots json");
        assert_eq!(value["success"], true);
        assert_eq!(value["total_entries"], 2);
        assert_eq!(value["entries"][0]["snapshot_id"], "snap_2");
        assert_eq!(value["entries"][0]["database"], "reporting");
        assert_eq!(value["entries"][1]["snapshot_id"], "snap_1");
        assert_eq!(value["entries"][1]["turn_index"], 3);
    }

    #[cfg(unix)]
    #[test]
    fn snapshot_entry_captures_batch_and_retries_only_cleanup() {
        use std::os::unix::fs::PermissionsExt;
        let _guard = env_guard();
        struct RestoreEnv(Vec<(&'static str, Option<std::ffi::OsString>)>);
        impl Drop for RestoreEnv {
            fn drop(&mut self) {
                for (key, value) in &self.0 {
                    unsafe {
                        match value {
                            Some(value) => std::env::set_var(key, value),
                            None => std::env::remove_var(key),
                        }
                    }
                }
            }
        }
        let _restore = RestoreEnv(
            ["PATH", "MATRIXONE_PASSWORD"]
                .into_iter()
                .map(|key| (key, std::env::var_os(key)))
                .collect(),
        );
        let fixture = tempfile::tempdir().unwrap();
        let mysql = fixture.path().join("mysql");
        std::fs::write(
            &mysql,
            include_str!("../../../astra-turn-core/tests/fixtures/mysql_snapshot/mysql.sh"),
        )
        .unwrap();
        std::fs::set_permissions(&mysql, std::fs::Permissions::from_mode(0o755)).unwrap();
        let path = std::env::var_os("PATH").unwrap_or_default();
        let path = std::env::join_paths(
            std::iter::once(fixture.path().to_path_buf()).chain(std::env::split_paths(&path)),
        )
        .unwrap();
        unsafe {
            std::env::set_var("PATH", path);
            std::env::set_var("MATRIXONE_PASSWORD", "offline-test-password");
        }
        let executor = ToolExecutor::new(fixture.path().to_path_buf());
        executor
            .journal_turn_index
            .store(7, std::sync::atomic::Ordering::Relaxed);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let query = "SELECT 1; UPDATE metrics SET value = 1";
        let result = runtime.block_on(executor.execute_with_metadata(
            "mo_query",
            &serde_json::json!({"sql": query, "database": "test`db"}),
        ));
        assert!(!result.is_error, "{}", result.output);
        assert_eq!(
            result.tool_result_fields.unwrap()["pre_state_snapshot_database"],
            "test`db"
        );
        std::fs::write(fixture.path().join("fail_drop"), "").unwrap();
        let failed: Value = serde_json::from_str(&runtime.block_on(executor.execute(
            "rollback_database_snapshots",
            &serde_json::json!({"scope": "current_turn"}),
        )))
        .unwrap();
        assert_eq!(failed["success"], false);
        assert_eq!(
            executor
                .database_snapshot_journal
                .lock()
                .unwrap()
                .list()
                .len(),
            1
        );
        std::fs::remove_file(fixture.path().join("fail_drop")).unwrap();
        let result: Value = serde_json::from_str(&runtime.block_on(executor.execute(
            "rollback_database_snapshots",
            &serde_json::json!({"scope": "current_turn"}),
        )))
        .unwrap();
        assert_eq!(result["success"], true);
        assert!(
            executor
                .database_snapshot_journal
                .lock()
                .unwrap()
                .list()
                .is_empty()
        );
        let sql = std::fs::read_to_string(fixture.path().join("sql.log")).unwrap();
        let commands: Vec<_> = sql.lines().collect();
        assert!(
            commands
                .iter()
                .position(|sql| sql.starts_with("CREATE SNAPSHOT") && sql.ends_with("`test``db`"))
                .unwrap()
                < commands.iter().position(|sql| *sql == query).unwrap()
        );
        assert_eq!(
            commands
                .iter()
                .filter(|sql| sql.starts_with("RESTORE ACCOUNT"))
                .count(),
            1
        );
        assert_eq!(
            commands
                .iter()
                .filter(|sql| sql.starts_with("DROP SNAPSHOT"))
                .count(),
            2
        );
        std::fs::write(fixture.path().join("fail_capture"), "").unwrap();
        let load = "LOAD DATA INFILE 'rows.csv' INTO TABLE metrics";
        assert!(
            runtime
                .block_on(
                    executor.execute_with_metadata("mo_query", &serde_json::json!({"sql": load}))
                )
                .is_error
        );
        assert!(
            executor
                .database_snapshot_journal
                .lock()
                .unwrap()
                .list()
                .is_empty()
        );
        assert!(
            !std::fs::read_to_string(fixture.path().join("sql.log"))
                .unwrap()
                .lines()
                .any(|sql| sql == load)
        );

        let before_cancel = std::fs::read_to_string(fixture.path().join("sql.log")).unwrap();
        let token = tokio_util::sync::CancellationToken::new();
        let journal_guard = executor.database_snapshot_journal.lock().unwrap();
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        std::thread::scope(|scope| {
            let waiter = scope.spawn(|| {
                started_tx.send(()).unwrap();
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                runtime.block_on(executor.execute_with_metadata_cancelable(
                    "mo_query",
                    &serde_json::json!({"sql": query}),
                    Some(&token),
                ))
            });
            started_rx.recv().unwrap();
            token.cancel();
            drop(journal_guard);
            assert!(waiter.join().unwrap().is_error);
        });
        assert_eq!(
            std::fs::read_to_string(fixture.path().join("sql.log")).unwrap(),
            before_cancel
        );
        assert!(
            executor
                .database_snapshot_journal
                .lock()
                .unwrap()
                .list()
                .is_empty()
        );
        // Recheck cancellation at the process boundary after public preflight.
        assert!(
            runtime
                .block_on(
                    executor
                        .mo_query_with_metadata(&serde_json::json!({"sql": query}), Some(&token),)
                )
                .is_error
        );
        assert_eq!(
            std::fs::read_to_string(fixture.path().join("sql.log")).unwrap(),
            before_cancel
        );
        let large =
            runtime.block_on(executor.execute_with_metadata(
                "mo_query",
                &serde_json::json!({"sql": "SELECT large_utf8"}),
            ));
        assert!(!large.is_error, "{}", large.output);
        assert!(large.output.contains("truncated at 20KB"));
        assert!(!large.output.contains('\u{fffd}'));

        let missing = runtime.block_on(executor.execute_with_metadata(
            "mo_query",
            &serde_json::json!({"sql": "SELECT missing_column FROM metrics"}),
        ));
        assert!(missing.output.contains("column does not exist"));
        let failure = missing.tool_result_fields.unwrap();
        assert_eq!(failure["mysql_error_code"], 1054);
        assert_eq!(failure["mysql_sqlstate"], "42S22");
        let log = std::fs::read_to_string(fixture.path().join("sql.log")).unwrap();
        assert!(
            log.ends_with("SELECT missing_column FROM metrics\n"),
            "{log}"
        );
        let unavailable = runtime.block_on(executor.execute_with_metadata(
            "mo_query",
            &serde_json::json!({"sql": "SELECT connection_unavailable"}),
        ));
        assert!(unavailable.is_error);
        let failure = unavailable.tool_result_fields.unwrap();
        assert_eq!(failure["error_kind"], "network");
        assert_eq!(failure["execution_fact"], "not_executed");
        assert_eq!(failure["mysql_error_code"], 2003);
        assert_eq!(failure["mysql_sqlstate"], "HY000");
        assert_eq!(
            std::fs::read_to_string(fixture.path().join("sql.log")).unwrap(),
            format!("{log}SELECT connection_unavailable\n")
        );

        let cancelled = tokio_util::sync::CancellationToken::new();
        let slow = serde_json::json!({"sql": "SELECT slow_query"});
        let (outcome, ()) = runtime.block_on(async {
            tokio::join!(
                executor.execute_with_metadata_cancelable("mo_query", &slow, Some(&cancelled)),
                async {
                    tokio::time::timeout(std::time::Duration::from_secs(2), async {
                        while !fixture.path().join("query_started").exists() {
                            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                        }
                    })
                    .await
                    .expect("the mysql process must start");
                    cancelled.cancel();
                }
            )
        });
        assert!(outcome.is_error);
        let metadata = outcome.tool_result_fields.unwrap();
        assert_eq!(metadata["error_kind"], "cancelled");
        assert_eq!(metadata["execution_fact"], "unknown");

        std::fs::remove_file(fixture.path().join("fail_capture")).unwrap();
        use astra_services::session_journal::ToolCallDisposition;
        for (statement, needs_snapshot, lost_result) in [
            ("CALL record_count()", false, true),
            ("SELECT multiple_diagnostics", false, true),
            ("UPDATE metrics SET value = 42", true, true),
            ("UPDATE metrics SET value = 43", true, false),
        ] {
            let before = std::fs::read_to_string(fixture.path().join("sql.log")).unwrap();
            let failure = runtime.block_on(executor.execute_with_metadata(
                "mo_query",
                &serde_json::json!({"sql": statement, "allow_destructive": needs_snapshot}),
            ));
            let metadata = failure.tool_result_fields.unwrap();
            assert!(failure.is_error);
            assert_eq!(metadata["error_kind"], "network");
            assert_eq!(
                metadata["mysql_error_code"],
                if lost_result { 2013 } else { 2003 }
            );
            assert_eq!(metadata["mysql_sqlstate"], "HY000");
            assert_eq!(
                metadata["execution_fact"],
                if lost_result { "unknown" } else { "executed" }
            );
            let started = metadata.get("execution_started").and_then(Value::as_bool);
            assert_eq!(started, needs_snapshot.then_some(true));
            let disposition = ToolCallDisposition::from_execution_metadata(
                metadata.get("disposition"),
                started,
                lost_result,
                ToolCallDisposition::Executed,
            );
            assert_eq!(
                disposition,
                if needs_snapshot {
                    ToolCallDisposition::Executed
                } else {
                    ToolCallDisposition::Unknown
                }
            );
            assert_eq!(metadata["retryable"], false);
            assert_eq!(metadata["recovery_evidence"]["retryable"], false);
            assert_eq!(
                metadata["recovery_evidence"]["cause"],
                if lost_result {
                    "outcome_unknown"
                } else {
                    "transient_transport"
                }
            );
            assert_eq!(
                metadata
                    .get("pre_state_snapshot_id")
                    .is_some_and(Value::is_string),
                needs_snapshot
            );
            let log = std::fs::read_to_string(fixture.path().join("sql.log")).unwrap();
            let mut submitted = log.strip_prefix(&before).unwrap().lines();
            if needs_snapshot {
                assert!(submitted.next().unwrap().starts_with("CREATE SNAPSHOT "));
            }
            assert_eq!(submitted.next(), Some(statement));
            assert_eq!(submitted.next(), None);
        }
    }

    // ── Parameter validation ──

    #[tokio::test]
    async fn mo_query_missing_sql() {
        let executor = ToolExecutor::new(std::env::temp_dir());
        let result = executor
            .mo_query_with_metadata(&serde_json::json!({}), None)
            .await
            .output;
        assert!(result.contains("Error"), "should error: {result}");
    }

    #[tokio::test]
    async fn mo_query_empty_sql() {
        let executor = ToolExecutor::new(std::env::temp_dir());
        let result = executor
            .mo_query_with_metadata(&serde_json::json!({"sql": ""}), None)
            .await
            .output;
        assert!(result.contains("Error"), "should error on empty: {result}");
    }

    #[test]
    fn rollback_database_snapshots_snapshot_scope_requires_snapshot_id() {
        let executor = ToolExecutor::new(std::env::temp_dir());
        let result =
            executor.rollback_database_snapshots(&serde_json::json!({"scope": "snapshot"}));
        let value: Value = serde_json::from_str(&result).expect("rollback_database_snapshots json");
        assert_eq!(value["success"], false);
        assert_eq!(value["scope"], "snapshot");
        assert!(
            value["error"]
                .as_str()
                .unwrap_or_default()
                .contains("missing 'snapshot_id'")
        );
    }

    // ── mo_execute_sql tests (mysql client may not be available) ──

    #[test]
    fn mo_execute_sql_returns_graceful_error_if_no_mysql() {
        let _guard = env_guard();
        unsafe {
            std::env::set_var("MATRIXONE_HOST", "nonexistent-host-12345");
            std::env::set_var("MATRIXONE_PORT", "6001");
            std::env::set_var("MATRIXONE_PASSWORD", "test-pw");
        }
        let result = mo_execute_sql("SELECT 1", None, None).output;
        assert!(
            result.contains("Error") || result.contains("error") || result.contains("not found"),
            "should handle missing mysql gracefully: {result}"
        );
        unsafe {
            std::env::remove_var("MATRIXONE_HOST");
            std::env::remove_var("MATRIXONE_PORT");
            std::env::remove_var("MATRIXONE_PASSWORD");
        }
    }

    #[test]
    fn mo_execute_sql_requires_matrixone_password() {
        let _guard = env_guard();
        unsafe {
            std::env::remove_var("MATRIXONE_PASSWORD");
        }
        let result = mo_execute_sql("SELECT 1", None, None);
        assert!(
            result.is_error,
            "should error when MATRIXONE_PASSWORD is unset"
        );
        let msg = result.output;
        assert!(
            msg.contains("MATRIXONE_PASSWORD"),
            "error should mention the missing var: {msg}"
        );
        assert!(
            !msg.contains("111"),
            "should not fall back to hardcoded password: {msg}"
        );
    }

    #[test]
    fn mo_mysql_cmd_requires_matrixone_password() {
        let _guard = env_guard();
        unsafe {
            std::env::remove_var("MATRIXONE_PASSWORD");
        }
        let result = mo_mysql_cmd(None);
        assert!(result.is_err());
    }

    #[test]
    fn mo_mysql_cmd_uses_env_vars() {
        let _guard = env_guard();
        unsafe {
            std::env::set_var("MATRIXONE_HOST", "testhost");
            std::env::set_var("MATRIXONE_PORT", "7001");
            std::env::set_var("MATRIXONE_PASSWORD", "test-pw");
        }
        let cmd = mo_mysql_cmd(Some("testdb")).expect("password set, should be Ok");
        let args: Vec<_> = cmd
            .get_args()
            .map(|a| a.to_string_lossy().to_string())
            .collect();
        assert!(
            args.iter().any(|a| a.contains("testhost")),
            "should use MATRIXONE_HOST"
        );
        assert!(
            args.iter().any(|a| a.contains("7001")),
            "should use MATRIXONE_PORT"
        );
        assert!(
            args.iter().any(|a| a == "testdb"),
            "should use specified database"
        );
        // Password should NOT appear in args (security: hidden from ps)
        assert!(
            !args.iter().any(|a| a.contains("-p")),
            "password should not be in CLI args: {args:?}"
        );
        // Password should be in environment instead
        let envs: Vec<_> = cmd.get_envs().collect();
        assert!(
            envs.iter().any(|(k, _)| *k == "MYSQL_PWD"),
            "password should be in MYSQL_PWD env var"
        );
        unsafe {
            std::env::remove_var("MATRIXONE_HOST");
            std::env::remove_var("MATRIXONE_PORT");
            std::env::remove_var("MATRIXONE_PASSWORD");
        }
    }

    #[test]
    fn mo_mysql_cmd_default_database() {
        let _guard = env_guard();
        unsafe {
            std::env::remove_var("ASTRA_DATABASE");
            std::env::remove_var("ASTRA_DATABASE_PREFIX");
            std::env::set_var("MATRIXONE_PASSWORD", "test-pw");
        }
        let cmd = mo_mysql_cmd(None).expect("password set, should be Ok");
        let args: Vec<_> = cmd
            .get_args()
            .map(|a| a.to_string_lossy().to_string())
            .collect();
        assert!(
            args.iter().any(|a| a == "astra_runtime"),
            "should default to astra_runtime: {:?}",
            args
        );
        unsafe {
            std::env::remove_var("MATRIXONE_PASSWORD");
        }
    }

    #[test]
    fn mo_mysql_cmd_default_database_applies_prefix() {
        let _guard = env_guard();
        unsafe {
            std::env::remove_var("ASTRA_DATABASE_PREFIX");
            std::env::set_var("ASTRA_DATABASE_PREFIX", "it_");
            std::env::set_var("ASTRA_DATABASE", "astra_runtime");
            std::env::set_var("MATRIXONE_PASSWORD", "test-pw");
        }
        let cmd = mo_mysql_cmd(None).expect("password set, should be Ok");
        let args: Vec<_> = cmd
            .get_args()
            .map(|a| a.to_string_lossy().to_string())
            .collect();
        assert!(
            args.iter().any(|a| a == "it_astra_runtime"),
            "should concatenate prefix + base: {:?}",
            args
        );
        unsafe {
            std::env::remove_var("ASTRA_DATABASE_PREFIX");
            std::env::remove_var("ASTRA_DATABASE");
            std::env::remove_var("MATRIXONE_PASSWORD");
        }
    }

    // ── SQL safety validation ──

    #[test]
    fn sql_safety_blocks_destructive_operations() {
        assert_eq!(check_sql_safety("DROP TABLE users"), Some("DROP"));
        assert_eq!(check_sql_safety("delete from users"), Some("DELETE"));
        assert_eq!(check_sql_safety("TRUNCATE TABLE logs"), Some("TRUNCATE"));
        assert_eq!(
            check_sql_safety("ALTER TABLE users ADD col INT"),
            Some("ALTER")
        );
        assert_eq!(
            check_sql_safety("  GRANT ALL ON *.* TO root"),
            Some("GRANT")
        );
        assert_eq!(
            check_sql_safety("REVOKE INSERT ON db.t FROM u"),
            Some("REVOKE")
        );
    }

    #[test]
    fn sql_safety_allows_safe_operations() {
        assert_eq!(check_sql_safety("SELECT * FROM users"), None);
        assert_eq!(check_sql_safety("SHOW TABLES"), None);
        assert_eq!(check_sql_safety("EXPLAIN SELECT 1"), None);
        assert_eq!(check_sql_safety("INSERT INTO logs VALUES (1)"), None);
        assert_eq!(check_sql_safety("UPDATE users SET name='x'"), None);
        assert_eq!(check_sql_safety("CREATE TABLE t (id INT)"), None);
    }

    #[test]
    fn sql_safety_ignores_leading_comments() {
        assert_eq!(
            check_sql_safety("-- comment\nDROP TABLE users"),
            Some("DROP")
        );
        assert_eq!(check_sql_safety("-- safe comment\nSELECT 1"), None);
    }

    #[tokio::test]
    async fn mo_query_blocks_destructive_by_default() {
        let executor = ToolExecutor::new(std::env::temp_dir());
        let result = executor
            .mo_query_with_metadata(&serde_json::json!({"sql": "DROP TABLE users"}), None)
            .await
            .output;
        assert!(result.contains("blocked"), "should block DROP: {result}");
        assert!(
            result.contains("allow_destructive"),
            "should mention opt-in: {result}"
        );
    }

    #[test]
    fn mo_query_allows_destructive_with_opt_in() {
        let _guard = env_guard();
        unsafe {
            std::env::set_var("MATRIXONE_HOST", "127.0.0.1");
            std::env::set_var("MATRIXONE_PORT", "1");
        }
        let executor = ToolExecutor::new(std::env::temp_dir());
        // This will fail at the mysql connection level, but NOT at the safety check
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let result = runtime
            .block_on(executor.mo_query_with_metadata(
                &serde_json::json!({"sql": "DROP TABLE IF EXISTS _test_table", "allow_destructive": true}),
                None,
            ))
            .output;
        // Should NOT contain "blocked" — it should attempt execution
        assert!(
            !result.contains("blocked"),
            "should not block with opt-in: {result}"
        );
        unsafe {
            std::env::remove_var("MATRIXONE_HOST");
            std::env::remove_var("MATRIXONE_PORT");
        }
    }

    // ── SQL safety bypass prevention ──

    #[test]
    fn sql_safety_blocks_block_comments() {
        assert_eq!(
            check_sql_safety("/* harmless */ DROP TABLE users"),
            Some("DROP")
        );
        assert_eq!(check_sql_safety("/**/ DELETE FROM users"), Some("DELETE"));
    }

    #[test]
    fn sql_safety_blocks_multi_statement() {
        assert_eq!(check_sql_safety("SELECT 1; DROP TABLE users"), Some("DROP"));
        assert_eq!(
            check_sql_safety("SHOW TABLES; DELETE FROM logs; SELECT 1"),
            Some("DELETE")
        );
    }

    #[test]
    fn sql_safety_blocks_nested_block_comments() {
        assert_eq!(
            check_sql_safety("/* /* nested */ */ TRUNCATE TABLE t"),
            Some("TRUNCATE")
        );
    }

    #[test]
    fn sql_safety_blocks_mixed_comments_and_semicolons() {
        assert_eq!(
            check_sql_safety("-- safe\nSELECT 1; /* comment */ ALTER TABLE t ADD c INT"),
            Some("ALTER")
        );
    }
}
