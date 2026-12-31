//! Live MatrixOne tests for per-call tool terminal records.
//!
//! A Server tool round reaches `agent_events` plus its 1:1
//! `agent_tool_call_details` row through the turn buffer and the ingestion
//! worker, the same path a Server run uses.
//!
//! ```text
//! ASTRA_TEST_DB_IT=1 cargo test -p astra-services --test tool_call_details_db_it -- --ignored
//! ```

use astra_services::auth::session::{DatabaseSessionService, SessionService};
use astra_services::event_ingestion::{
    EventIngestionWorker, IngestionConfig, TRACE_BODY_MAX_BYTES,
};
use astra_services::session_journal::{
    LlmRoundRecord, ToolCallDisposition, ToolCallRecord, ToolPreDispatchRejection, TurnEventBuffer,
};
use astra_turn_types::InferencePurpose;
use sqlx::Row;
use uuid::Uuid;

mod common;

struct Owner {
    user_id: String,
    session_id: String,
}

impl Owner {
    async fn create(pool: &sqlx::MySqlPool, label: &str) -> Self {
        let owner = Self {
            user_id: format!("{label}-{}", Uuid::new_v4().simple()),
            session_id: Uuid::new_v4().to_string(),
        };
        sqlx::query(
            "INSERT INTO agent_sessions (session_id, user_id, title, status, event_count) \
             VALUES (?, ?, 'tool-call-details-test', 'active', 0)",
        )
        .bind(&owner.session_id)
        .bind(&owner.user_id)
        .execute(pool)
        .await
        .expect("insert session root");
        owner
    }

    /// Record one tool round on a fresh turn buffer and wait for the worker
    /// to drain it.
    async fn ingest_round(
        &self,
        pool: &sqlx::MySqlPool,
        trace_bodies: bool,
        records: Vec<ToolCallRecord>,
    ) {
        // Server keeps content redaction on; bodies have their own switch.
        let config = IngestionConfig {
            trace_bodies,
            flush_interval_secs: 300,
            ..Default::default()
        };
        let (sender, shutdown, _stats, handle) = EventIngestionWorker::spawn(pool.clone(), config);
        let mut buffer = TurnEventBuffer::begin_turn(Some(&self.session_id), 1);
        buffer
            .bind_trace_ingestion(&self.user_id, &self.session_id, 1, sender.clone(), false)
            .expect("bind trace ingestion");
        let mut round = LlmRoundRecord::new(InferencePurpose::PrimaryAgent);
        round.tool_calls_returned = records.len() as u32;
        round.tool_calls = Some(records);
        buffer.record_llm_round(round);
        shutdown.signal();
        sender.shutdown();
        handle.await.expect("drain ingestion worker");
    }

    async fn details(&self, pool: &sqlx::MySqlPool) -> Vec<sqlx::mysql::MySqlRow> {
        sqlx::query(
            "SELECT e.event_type, e.tool_call_id, e.meta_tool_name, e.meta_duration_ms, \
                    d.provider_tool_call_id, d.disposition, d.execution_ok, d.failure_stage, \
                    d.error_kind, d.error_message, d.arguments, d.arguments_status, \
                    d.arguments_bytes, d.result, d.result_status, d.result_bytes, \
                    d.model_result, d.model_result_status, d.model_result_bytes, \
                    d.batch_id, d.dispatched_in_parallel, d.body_captured_at \
             FROM agent_events e \
             JOIN agent_tool_call_details d ON d.user_id = e.user_id AND d.event_id = e.event_id \
             WHERE e.user_id = ? AND e.session_id = ? ORDER BY e.tool_call_id",
        )
        .bind(&self.user_id)
        .bind(&self.session_id)
        .fetch_all(pool)
        .await
        .expect("load tool call details")
    }

    async fn count(&self, pool: &sqlx::MySqlPool, table: &str) -> i64 {
        sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT COUNT(*) FROM {table} WHERE user_id = ? AND session_id = ?"
        )))
        .bind(&self.user_id)
        .bind(&self.session_id)
        .fetch_one(pool)
        .await
        .expect("count owner rows")
    }

    async fn session_event_count(&self, pool: &sqlx::MySqlPool) -> i64 {
        sqlx::query_scalar(
            "SELECT event_count FROM agent_sessions WHERE user_id = ? AND session_id = ?",
        )
        .bind(&self.user_id)
        .bind(&self.session_id)
        .fetch_one(pool)
        .await
        .expect("load session event count")
    }
}

fn call(canonical: &str, provider: &str, name: &str, args: Option<&str>) -> ToolCallRecord {
    ToolCallRecord {
        tool_call_id: Some(canonical.into()),
        provider_tool_call_id: Some(provider.into()),
        name: name.into(),
        args_full: args.map(str::to_owned),
        round: Some(0),
        ..Default::default()
    }
}

fn executed(mut record: ToolCallRecord, ok: bool, ms: u64, result: &str) -> ToolCallRecord {
    record.ok = ok;
    record.ms = ms;
    record.result_full = Some(result.into());
    record.disposition = Some(ToolCallDisposition::Executed);
    record
}

/// One round in completion order: the second search finishes before the
/// first, then an argument rejection, an execution failure with an empty
/// result, and a JSON null result whose arguments were not captured.
fn mixed_round() -> Vec<ToolCallRecord> {
    let mut beta = executed(
        call(
            "canon-b",
            "call_search_2",
            "search",
            Some(r#"{"q":"beta"}"#),
        ),
        true,
        7,
        r#"[{"id":1}]"#,
    );
    let mut alpha = executed(
        call(
            "canon-a",
            "call_search_1",
            "search",
            Some(r#"{"q":"alpha"}"#),
        ),
        true,
        9,
        "[]",
    );
    for record in [&mut beta, &mut alpha] {
        record.batch_id = Some("b-0".into());
        record.parallel = Some(true);
    }
    let mut rejected = call("canon-c", "call_search_3", "search", Some(r#"{"q":1}"#));
    rejected.disposition = Some(ToolCallDisposition::Rejected);
    rejected.pre_dispatch_rejection = Some(ToolPreDispatchRejection::ProviderSchemaValidation);
    rejected.error_kind = Some(astra_core::ErrorKind::ToolInvalidArgs);
    rejected.error = Some("q must be a string".into());
    rejected.result_full = Some("invalid arguments: q must be a string".into());
    let mut failed = executed(
        call("canon-d", "call_fetch_1", "fetch", Some(r#"{"url":"x"}"#)),
        false,
        3,
        "",
    );
    failed.error_kind = Some(astra_core::ErrorKind::ToolTimeout);
    failed.error = Some("timed out".into());
    let null_result = executed(
        call("canon-e", "call_noop_1", "noop", None),
        true,
        1,
        "null",
    );
    vec![beta, alpha, rejected, failed, null_result]
}

#[tokio::test]
#[ignore = "ASTRA_TEST_DB_IT=1 and live MatrixOne"]
async fn each_tool_call_has_one_terminal_with_its_own_arguments_result_and_stage() {
    let shared = common::setup_pool().await;
    let pool = shared.get().clone();
    let owner = Owner::create(&pool, "tool-details").await;

    owner.ingest_round(&pool, true, mixed_round()).await;

    let rows = owner.details(&pool).await;
    let tool_call_ids = rows
        .iter()
        .map(|row| row.get::<String, _>("tool_call_id"))
        .collect::<Vec<_>>();
    assert_eq!(
        tool_call_ids,
        ["canon-a", "canon-b", "canon-c", "canon-d", "canon-e"]
    );

    let alpha = &rows[0];
    assert_eq!(alpha.get::<String, _>("event_type"), "tool_call_completed");
    assert_eq!(alpha.get::<String, _>("meta_tool_name"), "search");
    assert_eq!(alpha.get::<i32, _>("meta_duration_ms"), 9);
    assert_eq!(
        alpha.get::<String, _>("provider_tool_call_id"),
        "call_search_1"
    );
    assert_eq!(alpha.get::<String, _>("arguments"), r#"{"q":"alpha"}"#);
    assert_eq!(alpha.get::<String, _>("result"), "[]");
    assert_eq!(alpha.get::<String, _>("result_status"), "available");
    assert_eq!(alpha.get::<i64, _>("result_bytes"), 2);
    assert_eq!(alpha.get::<Option<bool>, _>("execution_ok"), Some(true));
    assert_eq!(alpha.get::<Option<String>, _>("failure_stage"), None);
    assert_eq!(alpha.get::<String, _>("batch_id"), "b-0");
    assert_eq!(
        alpha.get::<Option<bool>, _>("dispatched_in_parallel"),
        Some(true)
    );

    let beta = &rows[1];
    assert_eq!(
        beta.get::<String, _>("provider_tool_call_id"),
        "call_search_2"
    );
    assert_eq!(beta.get::<String, _>("arguments"), r#"{"q":"beta"}"#);
    assert_eq!(beta.get::<String, _>("result"), r#"[{"id":1}]"#);

    let rejected = &rows[2];
    assert_eq!(
        rejected.get::<String, _>("event_type"),
        "tool_call_rejected"
    );
    assert_eq!(rejected.get::<String, _>("disposition"), "rejected");
    assert_eq!(rejected.get::<Option<bool>, _>("execution_ok"), None);
    assert_eq!(
        rejected.get::<String, _>("failure_stage"),
        "argument_validation"
    );
    assert_eq!(rejected.get::<String, _>("error_kind"), "tool_invalid_args");
    assert_eq!(
        rejected.get::<String, _>("error_message"),
        "q must be a string"
    );
    assert_eq!(rejected.get::<String, _>("arguments"), r#"{"q":1}"#);

    let failed = &rows[3];
    assert_eq!(failed.get::<String, _>("event_type"), "tool_call_failed");
    assert_eq!(failed.get::<String, _>("disposition"), "executed");
    assert_eq!(failed.get::<Option<bool>, _>("execution_ok"), Some(false));
    assert_eq!(failed.get::<String, _>("failure_stage"), "execution");
    assert_eq!(failed.get::<String, _>("error_kind"), "tool_timeout");
    assert_eq!(
        failed.get::<Option<String>, _>("result"),
        Some(String::new())
    );
    assert_eq!(failed.get::<String, _>("result_status"), "available");
    assert_eq!(failed.get::<i64, _>("result_bytes"), 0);

    let null_result = &rows[4];
    assert_eq!(null_result.get::<String, _>("result"), "null");
    assert_eq!(null_result.get::<Option<String>, _>("arguments"), None);
    assert_eq!(
        null_result.get::<String, _>("arguments_status"),
        "not_captured"
    );
    assert_eq!(null_result.get::<Option<i64>, _>("arguments_bytes"), None);
    assert_eq!(null_result.get::<Option<String>, _>("batch_id"), None);

    assert_eq!(owner.session_event_count(&pool).await, 5);
    delete_session(&shared, &owner).await;
}

#[tokio::test]
#[ignore = "ASTRA_TEST_DB_IT=1 and live MatrixOne"]
async fn replaying_a_round_adds_no_terminal_or_detail_rows() {
    let shared = common::setup_pool().await;
    let pool = shared.get().clone();
    let owner = Owner::create(&pool, "tool-details-replay").await;

    owner.ingest_round(&pool, true, mixed_round()).await;
    owner.ingest_round(&pool, true, mixed_round()).await;

    assert_eq!(owner.count(&pool, "agent_events").await, 5);
    assert_eq!(owner.count(&pool, "agent_tool_call_details").await, 5);
    assert_eq!(owner.session_event_count(&pool).await, 5);
    delete_session(&shared, &owner).await;
}

#[tokio::test]
#[ignore = "ASTRA_TEST_DB_IT=1 and live MatrixOne"]
async fn bodies_are_disabled_by_default_but_execution_facts_are_kept() {
    let shared = common::setup_pool().await;
    let pool = shared.get().clone();
    let owner = Owner::create(&pool, "tool-details-disabled").await;
    let mut batch = mixed_round();
    batch[0].runtime_model_result_full = Some("private projection".into());

    owner
        .ingest_round(&pool, IngestionConfig::default().trace_bodies, batch)
        .await;

    let rows = owner.details(&pool).await;
    assert_eq!(rows.len(), 5);
    let beta = &rows[1];
    assert_eq!(beta.get::<Option<String>, _>("arguments"), None);
    assert_eq!(beta.get::<String, _>("arguments_status"), "disabled");
    assert_eq!(beta.get::<i64, _>("arguments_bytes"), 12);
    assert_eq!(beta.get::<Option<String>, _>("result"), None);
    assert_eq!(beta.get::<String, _>("result_status"), "disabled");
    for row in &rows {
        assert_eq!(row.get::<Option<String>, _>("model_result"), None);
        assert_eq!(row.get::<Option<String>, _>("model_result_status"), None);
        assert_eq!(row.get::<Option<i64>, _>("model_result_bytes"), None);
    }
    assert_eq!(
        beta.get::<String, _>("provider_tool_call_id"),
        "call_search_2"
    );
    assert_eq!(beta.get::<Option<bool>, _>("execution_ok"), Some(true));
    let rejected = &rows[2];
    assert_eq!(
        rejected.get::<String, _>("failure_stage"),
        "argument_validation"
    );
    assert_eq!(rejected.get::<String, _>("error_kind"), "tool_invalid_args");
    assert_eq!(rejected.get::<Option<String>, _>("error_message"), None);
    // Nothing is stored, so nothing enters the retention window.
    assert!(rows.iter().all(|row| {
        row.get::<Option<chrono::NaiveDateTime>, _>("body_captured_at")
            .is_none()
    }));
    delete_session(&shared, &owner).await;
}

/// Move this owner's captured bodies back by `days` on the database clock,
/// standing in for elapsed time.
async fn age_bodies(pool: &sqlx::MySqlPool, owner: &Owner, days: u32) {
    sqlx::query(
        "UPDATE agent_tool_call_details \
         SET body_captured_at = DATE_SUB(body_captured_at, INTERVAL ? DAY) \
         WHERE user_id = ? AND session_id = ? AND body_captured_at IS NOT NULL",
    )
    .bind(days)
    .bind(&owner.user_id)
    .bind(&owner.session_id)
    .execute(pool)
    .await
    .expect("age captured bodies");
}

#[tokio::test]
#[ignore = "ASTRA_TEST_DB_IT=1 and live MatrixOne"]
async fn retention_clears_only_bodies_older_than_the_window_and_keeps_facts() {
    let shared = common::setup_pool().await;
    let pool = shared.get().clone();
    let old = Owner::create(&pool, "tool-details-old").await;
    let fresh = Owner::create(&pool, "tool-details-fresh").await;
    old.ingest_round(&pool, true, mixed_round()).await;
    fresh.ingest_round(&pool, true, mixed_round()).await;
    age_bodies(&pool, &old, 16).await;
    age_bodies(&pool, &fresh, 14).await;

    // Other suites share the database; clear every due row, then inspect ours.
    while astra_services::storage::expire_agent_tool_call_detail_bodies(&pool, 15, 1_000)
        .await
        .expect("expire bodies")
        == 1_000
    {}

    let rows = old.details(&pool).await;
    assert_eq!(rows.len(), 5, "execution facts survive retention");
    let alpha = &rows[0];
    assert_eq!(alpha.get::<Option<String>, _>("arguments"), None);
    assert_eq!(alpha.get::<String, _>("arguments_status"), "expired");
    assert_eq!(alpha.get::<i64, _>("arguments_bytes"), 13);
    assert_eq!(alpha.get::<Option<String>, _>("result"), None);
    assert_eq!(alpha.get::<String, _>("result_status"), "expired");
    assert_eq!(
        alpha.get::<String, _>("provider_tool_call_id"),
        "call_search_1"
    );
    assert_eq!(alpha.get::<Option<bool>, _>("execution_ok"), Some(true));
    let rejected = &rows[2];
    assert_eq!(rejected.get::<Option<String>, _>("error_message"), None);
    assert_eq!(
        rejected.get::<String, _>("failure_stage"),
        "argument_validation"
    );
    let null_result = &rows[4];
    assert_eq!(
        null_result.get::<String, _>("arguments_status"),
        "not_captured",
        "a body that was never stored keeps its status"
    );
    assert!(rows.iter().all(|row| {
        row.get::<Option<chrono::NaiveDateTime>, _>("body_captured_at")
            .is_none()
    }));

    let rows = fresh.details(&pool).await;
    assert_eq!(rows[0].get::<String, _>("arguments"), r#"{"q":"alpha"}"#);
    assert_eq!(rows[0].get::<String, _>("result_status"), "available");

    delete_session(&shared, &old).await;
    delete_session(&shared, &fresh).await;
}

#[tokio::test]
#[ignore = "ASTRA_TEST_DB_IT=1 and live MatrixOne"]
async fn deleting_one_tool_terminal_event_removes_its_detail() {
    use astra_services::events::{DatabaseEventService, EventService};
    let shared = common::setup_pool().await;
    let pool = shared.get().clone();
    let owner = Owner::create(&pool, "tool-details-event-delete").await;
    let mut batch = mixed_round();
    let alpha = batch
        .iter_mut()
        .find(|r| r.tool_call_id.as_deref() == Some("canon-a"))
        .unwrap();
    alpha.runtime_model_result_full = Some("no matches".into());
    owner.ingest_round(&pool, true, batch).await;
    let event_id: String = sqlx::query_scalar(
        "SELECT event_id FROM agent_events WHERE user_id = ? AND session_id = ? AND tool_call_id = 'canon-a'",
    )
    .bind(&owner.user_id)
    .bind(&owner.session_id)
    .fetch_one(&pool)
    .await
    .expect("load terminal event id");

    let projected: Option<String> = sqlx::query_scalar(
        "SELECT model_result FROM agent_tool_call_details WHERE user_id=? AND event_id=?",
    )
    .bind(&owner.user_id)
    .bind(&event_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(projected.as_deref(), Some("no matches"));
    DatabaseEventService::new(astra_core::MatrixOneSettings::from_env())
        .with_pool(shared.clone())
        .delete_event(event_id.clone(), owner.user_id.clone())
        .await
        .expect("delete one event");

    let details: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM agent_tool_call_details WHERE user_id = ? AND event_id = ?",
    )
    .bind(&owner.user_id)
    .bind(&event_id)
    .fetch_one(&pool)
    .await
    .expect("count deleted detail");
    assert_eq!(details, 0);
    assert_eq!(owner.count(&pool, "agent_tool_call_details").await, 4);
    delete_session(&shared, &owner).await;
}

#[tokio::test]
#[ignore = "ASTRA_TEST_DB_IT=1 and live MatrixOne"]
async fn retention_distinguishes_a_stored_utf8_prefix_from_withheld_bodies() {
    let shared = common::setup_pool().await;
    let pool = shared.get().clone();
    let owner = Owner::create(&pool, "tool-details-truncated").await;
    // One ASCII byte shifts every two-byte character off the even limit.
    let result = format!("x{}", "é".repeat(TRACE_BODY_MAX_BYTES / 2));

    let prefix = executed(call("a", "call_big", "read", None), true, 1, &result);
    let mut withheld = executed(
        call("b", "call_failed", "read", Some("{}")),
        false,
        1,
        &"\u{1}".repeat(200 * 1024),
    );
    withheld.runtime_model_result_full = Some("excerpt".into());
    withheld.error = Some("delivery failed".into());
    owner
        .ingest_round(&pool, true, vec![prefix, withheld])
        .await;

    let rows = owner.details(&pool).await;
    let stored = rows[0].get::<String, _>("result");
    assert_eq!(rows[0].get::<String, _>("result_status"), "truncated");
    assert_eq!(rows[0].get::<i64, _>("result_bytes"), result.len() as i64);
    assert_eq!(stored.len(), TRACE_BODY_MAX_BYTES - 1);
    assert!(result.starts_with(&stored));
    // Only the error was stored on the second row. Both rows are eligible,
    // but only the first has a truncated prefix to clear.
    assert_eq!(rows[1].get::<String, _>("error_message"), "delivery failed");
    for column in ["arguments", "result", "model_result"] {
        assert_eq!(rows[1].get::<Option<String>, _>(column), None);
    }
    age_bodies(&pool, &owner, 16).await;
    astra_services::storage::expire_agent_tool_call_detail_bodies(&pool, 15, 1000)
        .await
        .unwrap();
    let expired = owner.details(&pool).await;
    assert_eq!(expired[0].get::<String, _>("result_status"), "expired");
    assert_eq!(expired[0].get::<Option<String>, _>("result"), None);
    assert_eq!(expired[1].get::<Option<String>, _>("error_message"), None);
    for column in ["arguments_status", "result_status", "model_result_status"] {
        assert_eq!(expired[1].get::<String, _>(column), "truncated");
    }
    delete_session(&shared, &owner).await;
}

#[tokio::test]
#[ignore = "ASTRA_TEST_DB_IT=1 and live MatrixOne"]
async fn deleting_a_session_removes_its_tool_call_details() {
    let shared = common::setup_pool().await;
    let pool = shared.get().clone();
    let owner = Owner::create(&pool, "tool-details-delete").await;
    let other = Owner::create(&pool, "tool-details-keep").await;
    owner.ingest_round(&pool, true, mixed_round()).await;
    other.ingest_round(&pool, true, mixed_round()).await;

    delete_session(&shared, &owner).await;

    assert_eq!(owner.count(&pool, "agent_tool_call_details").await, 0);
    assert_eq!(owner.count(&pool, "agent_events").await, 0);
    assert_eq!(other.count(&pool, "agent_tool_call_details").await, 5);
    delete_session(&shared, &other).await;
}

async fn delete_session(shared: &astra_core::SharedPool, owner: &Owner) {
    DatabaseSessionService::new(astra_core::MatrixOneSettings::from_env())
        .with_pool(shared.clone())
        .delete_session(owner.session_id.clone(), owner.user_id.clone())
        .await
        .expect("hard delete session");
}

#[tokio::test]
#[ignore = "ASTRA_TEST_DB_IT=1 and live MatrixOne"]
async fn disabled_capture_never_persists_the_error_preview_in_event_metadata() {
    let shared = common::setup_pool().await;
    let pool = shared.get();
    let owner = Owner::create(pool, "facts-error").await;
    let mut failed = call("canonical-error", "request-error", "fetch", None);
    failed.error = Some("synthetic error preview".into());
    failed.error_kind = Some(astra_core::ErrorKind::ToolTimeout);
    owner.ingest_round(pool, false, vec![failed]).await;
    let value: String = sqlx::query_scalar("SELECT CAST(metadata AS CHAR) FROM agent_events WHERE user_id=? AND session_id=? AND tool_call_id='canonical-error'")
        .bind(&owner.user_id).bind(&owner.session_id).fetch_one(pool).await.unwrap();
    let meta: serde_json::Value = serde_json::from_str(&value).unwrap();
    assert_eq!(meta["error_kind"], "tool_timeout");
    assert!(
        meta["error"].is_null(),
        "error text persisted outside the governed body"
    );
    delete_session(&shared, &owner).await;
}

#[tokio::test]
#[ignore = "ASTRA_TEST_DB_IT=1 and live MatrixOne"]
async fn executed_with_unknown_outcome_is_not_a_confirmed_failure() {
    let shared = common::setup_pool().await;
    let pool = shared.get();
    let owner = Owner::create(pool, "started-unknown").await;
    let mut record = call("canonical-unknown", "request-unknown", "write", None);
    record.disposition = Some(ToolCallDisposition::Executed);
    record.error_kind = Some(astra_core::ErrorKind::ToolOutcomeUnknown);
    owner.ingest_round(pool, false, vec![record]).await;
    let rows = owner.details(pool).await;
    let row = &rows[0];
    assert_eq!(row.get::<String, _>("disposition"), "executed");
    assert_eq!(row.get::<Option<bool>, _>("execution_ok"), None);
    assert_eq!(row.get::<String, _>("failure_stage"), "execution");
    assert_eq!(row.get::<String, _>("error_kind"), "tool_outcome_unknown");
    delete_session(&shared, &owner).await;
}

#[tokio::test]
#[ignore = "ASTRA_TEST_DB_IT=1 and live MatrixOne"]
async fn model_visible_result_shares_identical_bytes_and_expires_with_the_tool_row() {
    let shared = common::setup_pool().await;
    let pool = shared.get();
    let owner = Owner::create(pool, "model-results").await;
    let mut original = executed(
        call("a", "p1", "run_next_work_item", None),
        true,
        1,
        "complete board",
    );
    original.runtime_model_result_full = Some("summary".into());
    let mut identical = executed(call("b", "p2", "lookup", None), true, 1, "");
    identical.runtime_model_result_full = Some(String::new());
    // No arguments or inline tool output. The projection is the only expirable body.
    let mut artifact = executed(call("c", "p3", "lookup", None), true, 1, "pointer");
    artifact.result_artifact = Some(
        astra_services::session_journal::ToolResultArtifactDescriptor {
            document_kind: Default::default(),
            version: 1,
            call_id: "c".into(),
            run_id: "run".into(),
            byte_len: 9_000_000,
            content_sha256: "0".repeat(64),
        },
    );
    artifact.runtime_model_result_full = Some("excerpt".into());
    owner
        .ingest_round(pool, true, vec![original, identical, artifact])
        .await;
    let rows = owner.details(pool).await;
    let tool = &rows[0];
    assert_eq!(tool.get::<String, _>("tool_call_id"), "a");
    assert_eq!(tool.get::<String, _>("result"), "complete board");
    assert_eq!(tool.get::<String, _>("model_result"), "summary");
    assert_eq!(tool.get::<String, _>("model_result_status"), "available");
    assert_eq!(tool.get::<i64, _>("model_result_bytes"), 7);
    let same = &rows[1];
    assert_eq!(same.get::<String, _>("tool_call_id"), "b");
    assert_eq!(same.get::<String, _>("result"), "");
    assert_eq!(same.get::<Option<String>, _>("model_result"), None);
    assert_eq!(
        same.get::<String, _>("model_result_status"),
        "same_as_result"
    );
    assert_eq!(same.get::<i64, _>("model_result_bytes"), 0);
    let projection = &rows[2];
    assert_eq!(projection.get::<String, _>("tool_call_id"), "c");
    assert_eq!(projection.get::<Option<String>, _>("arguments"), None);
    assert_eq!(projection.get::<Option<String>, _>("result"), None);
    assert_eq!(projection.get::<String, _>("result_status"), "artifact");
    assert_eq!(projection.get::<String, _>("model_result"), "excerpt");
    assert_eq!(
        projection.get::<String, _>("model_result_status"),
        "available"
    );
    assert!(
        projection
            .get::<Option<chrono::NaiveDateTime>, _>("body_captured_at")
            .is_some()
    );
    age_bodies(pool, &owner, 16).await;
    astra_services::storage::expire_agent_tool_call_detail_bodies(pool, 15, 1000)
        .await
        .unwrap();
    let expired = owner.details(pool).await;
    for (row, id, result_state, state, bytes) in [
        (&expired[0], "a", "expired", "expired", 7_i64),
        (&expired[1], "b", "expired", "same_as_result", 0_i64),
        (&expired[2], "c", "artifact", "expired", 7_i64),
    ] {
        assert_eq!(row.get::<String, _>("tool_call_id"), id);
        assert_eq!(row.get::<Option<String>, _>("result"), None);
        assert_eq!(row.get::<String, _>("result_status"), result_state);
        assert_eq!(row.get::<Option<String>, _>("model_result"), None);
        assert_eq!(row.get::<String, _>("model_result_status"), state);
        assert_eq!(row.get::<i64, _>("model_result_bytes"), bytes);
        assert_eq!(
            row.get::<Option<chrono::NaiveDateTime>, _>("body_captured_at"),
            None
        );
    }
    delete_session(&shared, &owner).await;
    assert!(owner.details(pool).await.is_empty());
    assert_eq!(owner.count(pool, "agent_tool_call_details").await, 0);
}
