//! Live MatrixOne tests for per-invocation model records.
//!
//! A Server model invocation reaches `agent_events`, its 1:1
//! `agent_model_call_details` row and one `agent_model_attempts` row per
//! physical request through the turn buffer and the ingestion worker; the
//! next tool round's terminals link to that invocation.
//!
//! ```text
//! ASTRA_TEST_DB_IT=1 cargo test -p astra-services --test model_call_details_db_it -- --ignored
//! ```

use astra_services::auth::session::{DatabaseSessionService, SessionService};
use astra_services::event_ingestion::{
    EventIngestionWorker, IngestionConfig, IngestionSender, ModelAttemptDetail, ModelCallStatus,
    ModelInvocationRecord, ModelToolCall, ModelUsage, TraceBody,
};
use astra_services::session_journal::{
    LlmRoundRecord, ToolCallDisposition, ToolCallRecord, TurnEventBuffer,
};
use astra_turn_types::InferencePurpose;
use sqlx::Row;
use uuid::Uuid;

mod common;

struct Owner {
    user_id: String,
    session_id: String,
    run_id: String,
}

impl Owner {
    async fn create(pool: &sqlx::MySqlPool, label: &str) -> Self {
        let id = Uuid::new_v4().simple().to_string();
        let owner = Self {
            user_id: format!("{label}-{id}"),
            session_id: format!("session-{id}"),
            run_id: format!("run-{id}"),
        };
        sqlx::query(
            "INSERT INTO agent_sessions (session_id, user_id, title, status, event_count) \
             VALUES (?, ?, 'model-call-details-test', 'active', 0)",
        )
        .bind(&owner.session_id)
        .bind(&owner.user_id)
        .execute(pool)
        .await
        .expect("insert session root");
        sqlx::query(
            "INSERT INTO agent_runs (user_id, session_id, run_id, root_run_id, ancestor_path, status) \
             VALUES (?, ?, ?, ?, ?, 'running')",
        )
        .bind(&owner.user_id)
        .bind(&owner.session_id)
        .bind(&owner.run_id)
        .bind(&owner.run_id)
        .bind(&owner.run_id)
        .execute(pool)
        .await
        .expect("insert run root");
        owner
    }

    async fn completed_child(&self, pool: &sqlx::MySqlPool, suffix: &str, generation: i64) -> Self {
        let child = Self {
            user_id: self.user_id.clone(),
            session_id: self.session_id.clone(),
            run_id: format!("{}-{suffix}", self.run_id),
        };
        sqlx::query(
            "INSERT INTO agent_runs
            (user_id,session_id,run_id,root_run_id,ancestor_path,status,run_generation,terminal_at)
            VALUES (?,?,?,?,?,'completed',?,NOW(6))",
        )
        .bind(&child.user_id)
        .bind(&child.session_id)
        .bind(&child.run_id)
        .bind(&self.run_id)
        .bind(&self.run_id)
        .bind(generation)
        .execute(pool)
        .await
        .unwrap();
        child
    }

    fn buffer(&self, sender: IngestionSender) -> TurnEventBuffer {
        let mut buffer = TurnEventBuffer::begin_turn(Some(&self.session_id), 1);
        buffer
            .bind_trace_ingestion(&self.user_id, &self.session_id, 1, sender, false)
            .unwrap();
        buffer
    }

    async fn model_receipt(&self, pool: &sqlx::MySqlPool) -> (String, i64, i64, i64) {
        sqlx::query_as(
            "SELECT delivery_status, expected_models, rejected, unresolved
             FROM agent_run_trace_coverage WHERE user_id=? AND run_id=?",
        )
        .bind(&self.user_id)
        .bind(&self.run_id)
        .fetch_one(pool)
        .await
        .unwrap()
    }

    async fn complete(&self, pool: &sqlx::MySqlPool) {
        sqlx::query(
            "UPDATE agent_runs SET terminal_at=NOW(6), run_generation=1, status='completed'
             WHERE user_id=? AND run_id=?",
        )
        .bind(&self.user_id)
        .bind(&self.run_id)
        .execute(pool)
        .await
        .unwrap();
    }

    async fn lock_session(&self, conn: &mut sqlx::MySqlConnection) {
        sqlx::query(
            "SELECT session_id FROM agent_sessions WHERE user_id=? AND session_id=? FOR UPDATE",
        )
        .bind(&self.user_id)
        .bind(&self.session_id)
        .fetch_one(conn)
        .await
        .unwrap();
    }

    /// Record invocations, then a tool round, on one buffer bound after the
    /// invocations were recorded, and drain the worker.
    async fn ingest(
        &self,
        pool: &sqlx::MySqlPool,
        trace_bodies: bool,
        invocations: Vec<ModelInvocationRecord>,
        tool_calls: Vec<ToolCallRecord>,
    ) {
        let config = IngestionConfig {
            trace_bodies,
            flush_interval_secs: 300,
            ..Default::default()
        };
        let (sender, shutdown, _stats, handle) = EventIngestionWorker::spawn(pool.clone(), config);
        let mut buffer = TurnEventBuffer::begin_turn(Some(&self.session_id), 1);
        let generation = invocations
            .first()
            .map_or(1, |invocation| invocation.run_generation);
        for invocation in invocations {
            buffer.record_model_invocation(invocation);
        }
        // A late binding still owns invocations recorded before it.
        buffer
            .bind_trace_ingestion(
                &self.user_id,
                &self.session_id,
                generation,
                sender.clone(),
                false,
            )
            .expect("bind trace ingestion");
        if !tool_calls.is_empty() {
            let mut round = LlmRoundRecord::new(InferencePurpose::PrimaryAgent);
            round.run_id = Some(self.run_id.clone());
            round.tool_calls_returned = tool_calls.len() as u32;
            round.tool_calls = Some(tool_calls);
            buffer.record_llm_round(round);
        }
        shutdown.signal();
        sender.shutdown();
        handle.await.expect("drain ingestion worker");
    }

    fn invocation(
        &self,
        logical_attempt: u32,
        attempts: Vec<ModelAttemptDetail>,
    ) -> ModelInvocationRecord {
        ModelInvocationRecord {
            run_generation: 1,
            run_id: Some(self.run_id.clone()),
            turn: Some(1),
            round: 0,
            operation_id: "agent_turn".into(),
            logical_attempt,
            purpose: "primary_agent".into(),
            model: "qwen3".into(),
            provider: "openai".into(),
            status: ModelCallStatus::Succeeded,
            finish_reason: Some("stop".into()),
            effective_finish_reason: None,
            error_kind: None,
            error_message: None,
            usage: ModelUsage {
                measured_input_tokens: None,
                input_tokens: Some(120),
                cache_read_tokens: None,
                cache_creation_tokens: None,
                output_tokens: Some(8),
            },
            provider_response_id: Some("resp-2".into()),
            ttft_ms: Some(40),
            duration_ms: 1_250,
            tool_calls: Vec::new(),
            input: None,
            output: Some(TraceBody::captured("", true)),
            attempts,
            created_at: "2026-12-25T00:00:00Z".into(),
        }
    }

    fn search_invocation(&self, attempts: Vec<ModelAttemptDetail>) -> ModelInvocationRecord {
        ModelInvocationRecord {
            finish_reason: Some("tool_calls".into()),
            tool_calls: vec![ModelToolCall {
                provider_tool_call_id: Some("call_search_1".into()),
                name: "search".into(),
            }],
            ..self.invocation(0, attempts)
        }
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
}

fn attempt(
    index: u32,
    status: &str,
    error_kind: Option<&str>,
    usage: ModelUsage,
) -> ModelAttemptDetail {
    ModelAttemptDetail {
        attempt_index: index,
        http_status: Some(if status == "succeeded" { 200 } else { 429 }),
        upstream_request_id: None,
        request_id: format!("request-{index}"),
        protocol: "openai_compatible".into(),
        request_hash: "0".repeat(64),
        wire_bytes: 2_048,
        dispatch_started: true,
        status: Some(status.into()),
        error_kind: error_kind.map(str::to_owned),
        error_message: error_kind.map(|_| "provider 429".to_owned()),
        usage,
        provider_response_id: (status == "succeeded").then(|| "resp-2".to_owned()),
        started_at: Some(chrono::Utc::now()),
        ended_at: Some(chrono::Utc::now()),
    }
}

/// A rate-limited first request, then a successful one.
fn retried_attempts() -> Vec<ModelAttemptDetail> {
    vec![
        attempt(0, "failed", Some("rate_limit"), ModelUsage::default()),
        attempt(
            1,
            "succeeded",
            None,
            ModelUsage {
                measured_input_tokens: None,
                input_tokens: Some(120),
                cache_read_tokens: None,
                cache_creation_tokens: None,
                output_tokens: Some(8),
            },
        ),
    ]
}

fn tool_call() -> ToolCallRecord {
    ToolCallRecord {
        tool_call_id: Some("canonical-search-1".into()),
        provider_tool_call_id: Some("call_search_1".into()),
        name: "search".into(),
        ok: true,
        disposition: Some(ToolCallDisposition::Executed),
        args_full: Some(r#"{"q":"x"}"#.into()),
        result_full: Some("[]".into()),
        round: Some(0),
        ..Default::default()
    }
}

#[tokio::test]
#[ignore = "ASTRA_TEST_DB_IT=1 and live MatrixOne"]
async fn escaped_bodies_and_provider_widths_preserve_call_facts_and_next_generation() {
    let shared = common::setup_pool().await;
    let pool = shared.get();
    let owner = Owner::create(pool, "bounded").await;
    let mut first = owner.search_invocation(retried_attempts());
    first.model = "界".repeat(256);
    first.finish_reason = Some("s".repeat(65));
    first.effective_finish_reason = Some("t".repeat(65));
    first.provider_response_id = Some("r".repeat(256));
    first.attempts[0].provider_response_id = first.provider_response_id.clone();
    first.output = Some(TraceBody::captured(&"\u{1}".repeat(256 * 1024), true));
    let mut next = owner.search_invocation(retried_attempts());
    next.run_generation = 2;

    let parent = astra_services::event_ingestion::IngestionEvent::model_invocation_event_id(
        &next,
        &owner.session_id,
    );
    let mut tool = tool_call();
    tool.name = "工".repeat(256);
    tool.provider_tool_call_id = Some("界".repeat(513));
    // Reuse the same provider request across generations. Link against the
    // full ID in memory before the terminal drops its over-width SQL field.
    for request in [&mut first, &mut next] {
        request.tool_calls[0].provider_tool_call_id = tool.provider_tool_call_id.clone();
        request.tool_calls[0].name = tool.name.clone();
    }
    tool.batch_id = Some("b".repeat(129));
    tool.args_full = Some("\"".repeat(256 * 1024));
    tool.result_full = Some("\\".repeat(256 * 1024));
    tool.runtime_model_result_full = Some("\n".repeat(256 * 1024));
    owner.ingest(pool, true, vec![first], vec![]).await;
    owner.ingest(pool, true, vec![next], vec![tool]).await;
    let model = sqlx::query(
        "SELECT model, finish_reason, effective_finish_reason, provider_response_id, output_status
         FROM agent_model_call_details WHERE user_id=? AND model<>'qwen3'",
    )
    .bind(&owner.user_id)
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(model.get::<String, _>("model"), "界".repeat(255));
    assert_eq!(model.get::<String, _>("finish_reason"), "s".repeat(64));
    assert_eq!(
        model.get::<String, _>("effective_finish_reason"),
        "t".repeat(64)
    );
    assert!(
        model
            .get::<Option<String>, _>("provider_response_id")
            .is_none()
    );
    assert_eq!(model.get::<String, _>("output_status"), "truncated");
    let row = sqlx::query(
        "SELECT e.parent_event_id, e.skill_name, e.meta_tool_name, d.provider_tool_call_id, d.batch_id, d.arguments_status, d.result_status, d.model_result_status
         FROM agent_tool_call_details d JOIN agent_events e
         ON d.user_id=e.user_id AND d.event_id=e.event_id WHERE e.user_id=?",
    )
    .bind(&owner.user_id)
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(row.get::<String, _>("parent_event_id"), parent);
    for key in ["skill_name", "meta_tool_name"] {
        assert_eq!(row.get::<String, _>(key), "工".repeat(255));
    }
    for key in ["provider_tool_call_id", "batch_id"] {
        assert!(row.get::<Option<String>, _>(key).is_none());
    }
    for key in ["arguments_status", "result_status", "model_result_status"] {
        assert_eq!(row.get::<String, _>(key), "truncated");
    }
    delete_session(&shared, &owner).await;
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
async fn an_invocation_keeps_each_attempt_and_its_tool_calls_link_to_it() {
    let shared = common::setup_pool().await;
    let pool = shared.get().clone();
    let owner = Owner::create(&pool, "model-details").await;

    owner
        .ingest(
            &pool,
            true,
            vec![owner.search_invocation(retried_attempts())],
            vec![tool_call()],
        )
        .await;

    let invocation = sqlx::query(
        "SELECT e.event_id, e.event_type, e.run_id, e.llm_model_used, e.token_input, e.round_index, e.turn_seq, \
                d.status, d.finish_reason, d.usage_status, d.input_tokens, d.output_tokens, \
                d.cache_read_tokens, d.attempt_count, d.failed_attempt_count, \
                d.first_attempt_error_kind, d.last_attempt_error_kind, d.tool_call_count, \
                d.tool_calls, d.output_text, d.output_status, d.output_bytes, d.ttft_ms, \
                d.duration_ms, d.provider_response_id \
         FROM agent_events e JOIN agent_model_call_details d \
           ON d.user_id = e.user_id AND d.session_id = e.session_id AND d.event_id = e.event_id \
         WHERE e.user_id = ? AND e.session_id = ?",
    )
    .bind(&owner.user_id)
    .bind(&owner.session_id)
    .fetch_one(&pool)
    .await
    .expect("one model invocation with its detail");
    let invocation_id: String = invocation.get("event_id");
    assert_eq!(invocation.get::<i64, _>("round_index"), 0);
    assert_eq!(invocation.get::<i64, _>("turn_seq"), 1);
    assert_eq!(
        invocation.get::<String, _>("event_type"),
        "model_invocation"
    );
    assert_eq!(invocation.get::<String, _>("run_id"), owner.run_id);
    assert_eq!(invocation.get::<String, _>("llm_model_used"), "qwen3");
    assert_eq!(
        invocation.get::<Option<i64>, _>("token_input"),
        None,
        "usage lives only in the detail"
    );
    assert_eq!(invocation.get::<String, _>("status"), "succeeded");
    assert_eq!(invocation.get::<String, _>("finish_reason"), "tool_calls");
    assert_eq!(
        invocation.get::<String, _>("usage_status"),
        "provider_partial"
    );
    assert_eq!(invocation.get::<i64, _>("input_tokens"), 120);
    assert_eq!(invocation.get::<i64, _>("output_tokens"), 8);
    assert_eq!(invocation.get::<Option<i64>, _>("cache_read_tokens"), None);
    assert_eq!(invocation.get::<i32, _>("attempt_count"), 2);
    assert_eq!(invocation.get::<i32, _>("failed_attempt_count"), 1);
    assert_eq!(
        invocation.get::<String, _>("first_attempt_error_kind"),
        "rate_limit"
    );
    assert_eq!(
        invocation.get::<String, _>("last_attempt_error_kind"),
        "rate_limit"
    );
    assert_eq!(invocation.get::<i32, _>("tool_call_count"), 1);
    let tool_calls: serde_json::Value =
        serde_json::from_str(&invocation.get::<String, _>("tool_calls")).unwrap();
    assert_eq!(tool_calls[0]["provider_tool_call_id"], "call_search_1");
    assert_eq!(tool_calls[0]["name"], "search");
    // A tool-only response has an empty, but recorded, text.
    assert_eq!(
        invocation.get::<Option<String>, _>("output_text"),
        Some(String::new())
    );
    assert_eq!(invocation.get::<String, _>("output_status"), "available");
    assert_eq!(invocation.get::<i64, _>("output_bytes"), 0);
    assert_eq!(invocation.get::<i64, _>("ttft_ms"), 40);
    assert_eq!(invocation.get::<i64, _>("duration_ms"), 1_250);
    assert_eq!(
        invocation.get::<String, _>("provider_response_id"),
        "resp-2"
    );

    let attempts = sqlx::query(
        "SELECT attempt_index, status, error_kind, error_message, usage_status, input_tokens, \
                provider_response_id, started_at, ended_at, dispatch_started \
         FROM agent_model_attempts WHERE user_id = ? AND invocation_event_id = ? \
         ORDER BY attempt_index",
    )
    .bind(&owner.user_id)
    .bind(&invocation_id)
    .fetch_all(&pool)
    .await
    .expect("load attempts");
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[0].get::<String, _>("status"), "failed");
    assert_eq!(attempts[0].get::<String, _>("error_kind"), "rate_limit");
    assert_eq!(
        attempts[0].get::<String, _>("error_message"),
        "provider 429"
    );
    assert_eq!(attempts[0].get::<String, _>("usage_status"), "unavailable");
    assert_eq!(attempts[0].get::<Option<i64>, _>("input_tokens"), None);
    assert_eq!(attempts[1].get::<String, _>("status"), "succeeded");
    assert_eq!(attempts[1].get::<i64, _>("input_tokens"), 120);
    assert_eq!(
        attempts[1].get::<String, _>("provider_response_id"),
        "resp-2"
    );
    assert!(
        attempts[1]
            .get::<Option<chrono::NaiveDateTime>, _>("started_at")
            .is_some()
    );
    assert!(attempts[1].get::<bool, _>("dispatch_started"));

    let (parent, round, turn): (String, i64, i64) = sqlx::query_as(
        "SELECT parent_event_id, round_index, turn_seq FROM agent_events \
         WHERE user_id = ? AND session_id = ? AND event_type = 'tool_call_completed'",
    )
    .bind(&owner.user_id)
    .bind(&owner.session_id)
    .fetch_one(&pool)
    .await
    .expect("tool terminal parent");
    assert_eq!((round, turn), (0, 1));
    assert_eq!(
        parent, invocation_id,
        "the tool call links to the invocation that requested it"
    );

    delete_session(&shared, &owner).await;
    assert_eq!(owner.count(&pool, "agent_model_call_details").await, 0);
    assert_eq!(owner.count(&pool, "agent_model_attempts").await, 0);
}

#[tokio::test]
#[ignore = "ASTRA_TEST_DB_IT=1 and live MatrixOne"]
async fn a_replayed_invocation_adds_nothing_and_a_new_logical_attempt_is_separate() {
    let shared = common::setup_pool().await;
    let pool = shared.get().clone();
    let owner = Owner::create(&pool, "model-details-replay").await;

    let first = owner.invocation(0, retried_attempts());
    owner
        .ingest(&pool, true, vec![first.clone()], Vec::new())
        .await;
    owner.ingest(&pool, true, vec![first], Vec::new()).await;
    assert_eq!(owner.count(&pool, "agent_model_call_details").await, 1);
    assert_eq!(owner.count(&pool, "agent_model_attempts").await, 2);

    // An output-cap continuation is another logical request in the round.
    owner
        .ingest(
            &pool,
            true,
            vec![owner.invocation(1, retried_attempts())],
            Vec::new(),
        )
        .await;
    assert_eq!(owner.count(&pool, "agent_model_call_details").await, 2);
    assert_eq!(owner.count(&pool, "agent_model_attempts").await, 4);

    // Deleting one logical invocation must remove only its own physical requests.
    use astra_services::events::{DatabaseEventService, EventService};
    let ids: Vec<String> = sqlx::query_scalar(
        "SELECT event_id FROM agent_model_call_details WHERE user_id = ? ORDER BY logical_attempt",
    )
    .bind(&owner.user_id)
    .fetch_all(&pool)
    .await
    .unwrap();
    let [first_id, second_id] = ids.as_slice() else {
        panic!("expected the original invocation and its continuation");
    };
    DatabaseEventService::new(astra_core::MatrixOneSettings::from_env())
        .with_pool(shared.clone())
        .delete_event(first_id.clone(), owner.user_id.clone())
        .await
        .expect("delete the original invocation");
    let remaining: Vec<String> =
        sqlx::query_scalar("SELECT event_id FROM agent_model_call_details WHERE user_id = ?")
            .bind(&owner.user_id)
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(remaining.as_slice(), std::slice::from_ref(second_id));
    let attempts: Vec<(String, String)> = sqlx::query_as(
        "SELECT invocation_event_id, request_id FROM agent_model_attempts
         WHERE user_id = ? ORDER BY attempt_index",
    )
    .bind(&owner.user_id)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        attempts,
        [
            (second_id.clone(), "request-0".into()),
            (second_id.clone(), "request-1".into()),
        ]
    );
    delete_session(&shared, &owner).await;
}

#[tokio::test]
#[ignore = "ASTRA_TEST_DB_IT=1 and live MatrixOne"]
async fn bodies_are_disabled_by_default_and_expire_after_the_window() {
    let shared = common::setup_pool().await;
    let pool = shared.get().clone();
    let disabled = Owner::create(&pool, "model-details-disabled").await;
    let mut failed = disabled.invocation(0, retried_attempts());
    failed.status = ModelCallStatus::Failed;
    failed.error_kind = Some("rate_limit".into());
    failed.error_message = Some("provider 429".into());
    failed.output = Some(TraceBody::captured("partial answer", true));
    disabled
        .ingest(
            &pool,
            IngestionConfig::default().trace_bodies,
            vec![failed],
            Vec::new(),
        )
        .await;
    let row = sqlx::query(
        "SELECT output_text, output_status, output_bytes, error_kind, error_message, body_captured_at \
         FROM agent_model_call_details WHERE user_id = ? AND session_id = ?",
    )
    .bind(&disabled.user_id)
    .bind(&disabled.session_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(row.get::<Option<String>, _>("output_text"), None);
    assert_eq!(row.get::<String, _>("output_status"), "disabled");
    assert_eq!(row.get::<i64, _>("output_bytes"), 14);
    assert_eq!(row.get::<String, _>("error_kind"), "rate_limit");
    assert_eq!(row.get::<Option<String>, _>("error_message"), None);
    assert!(
        row.get::<Option<chrono::NaiveDateTime>, _>("body_captured_at")
            .is_none()
    );
    let attempt_error: Option<String> = sqlx::query_scalar(
        "SELECT error_message FROM agent_model_attempts \
         WHERE user_id = ? AND session_id = ? AND attempt_index = 0",
    )
    .bind(&disabled.user_id)
    .bind(&disabled.session_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(attempt_error, None);

    let old = Owner::create(&pool, "model-details-old").await;
    let mut answered = old.invocation(0, retried_attempts());
    answered.output = Some(TraceBody::captured("final answer", true));
    // Escaping makes the output alone exceed the event budget. The input
    // still fits, so the shared row is eligible for retention.
    let mut withheld = old.invocation(1, Vec::new());
    withheld.input = Some(TraceBody::captured("{}", true));
    let reply = "\u{1}".repeat(200 * 1024);
    withheld.output = Some(TraceBody::captured(&reply, true));
    old.ingest(&pool, true, vec![answered, withheld], Vec::new())
        .await;
    let lookup = "SELECT input_status, output_status, output_text, output_bytes
        FROM agent_model_call_details WHERE user_id=? AND session_id=? AND logical_attempt=1";
    let before = sqlx::query(lookup)
        .bind(&old.user_id)
        .bind(&old.session_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(before.get::<String, _>("input_status"), "available");
    assert_eq!(before.get::<String, _>("output_status"), "truncated");
    assert_eq!(before.get::<Option<String>, _>("output_text"), None);
    for table in ["agent_model_call_details", "agent_model_attempts"] {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {table} SET body_captured_at = DATE_SUB(body_captured_at, INTERVAL 16 DAY) \
             WHERE user_id = ? AND session_id = ? AND body_captured_at IS NOT NULL"
        )))
        .bind(&old.user_id)
        .bind(&old.session_id)
        .execute(&pool)
        .await
        .unwrap();
    }
    // Other suites share the database; clear every due row, then inspect ours.
    loop {
        let (calls, attempts) =
            astra_services::storage::expire_agent_model_call_bodies(&pool, 15, 1_000)
                .await
                .unwrap();
        if calls.max(attempts) < 1_000 {
            break;
        }
    }
    let row = sqlx::query(
        "SELECT output_text, output_status, output_bytes, status, input_tokens \
         FROM agent_model_call_details WHERE user_id = ? AND session_id = ? AND logical_attempt = 0",
    )
    .bind(&old.user_id)
    .bind(&old.session_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(row.get::<Option<String>, _>("output_text"), None);
    assert_eq!(row.get::<String, _>("output_status"), "expired");
    assert_eq!(row.get::<i64, _>("output_bytes"), 12);
    assert_eq!(row.get::<String, _>("status"), "succeeded");
    assert_eq!(row.get::<i64, _>("input_tokens"), 120);
    let attempt_error: Option<String> = sqlx::query_scalar(
        "SELECT error_message FROM agent_model_attempts \
         WHERE user_id = ? AND session_id = ? AND attempt_index = 0",
    )
    .bind(&old.user_id)
    .bind(&old.session_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(attempt_error, None);

    let after = sqlx::query(lookup)
        .bind(&old.user_id)
        .bind(&old.session_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(after.get::<String, _>("input_status"), "expired");
    assert_eq!(after.get::<String, _>("output_status"), "truncated");
    assert_eq!(after.get::<i64, _>("output_bytes"), reply.len() as i64);
    delete_session(&shared, &disabled).await;
    delete_session(&shared, &old).await;
}

#[tokio::test]
#[ignore = "ASTRA_TEST_DB_IT=1 and live MatrixOne"]
async fn trace_coverage_distinguishes_a_committed_retry_from_a_rejected_delivery() {
    let shared = common::setup_pool().await;
    let pool = shared.get();
    for (limit, status, rejected) in [(1024, "incomplete", 1_i64), (65536, "complete", 0)] {
        let owner = Owner::create(pool, "coverage").await;
        let (sender, shutdown, _, handle) = EventIngestionWorker::spawn(
            pool.clone(),
            IngestionConfig {
                trace_bodies: true,
                max_event_bytes: limit,
                ..Default::default()
            },
        );
        let mut buffer = owner.buffer(sender.clone());
        let mut record = owner.invocation(0, retried_attempts());
        record.output = Some(TraceBody::captured(&"x".repeat(1025), true));
        buffer.record_model_invocation(record);
        shutdown.signal();
        sender.shutdown();
        handle.await.unwrap();
        owner.complete(pool).await;
        buffer
            .persist_trace_coverage(pool, &owner.user_id, &owner.session_id, &owner.run_id, 1)
            .await
            .unwrap();
        let receipt = owner.model_receipt(pool).await;
        assert_eq!(receipt, (status.into(), 1, rejected, 0));
        delete_session(&shared, &owner).await;
        assert_eq!(owner.count(pool, "agent_run_trace_coverage").await, 0);
    }
}

#[tokio::test]
#[ignore = "ASTRA_TEST_DB_IT=1 and live MatrixOne"]
async fn oversized_envelope_preserves_reply_and_resets_input_chain() {
    use astra_services::event_ingestion::{IngestionEvent, TraceBodyStatus};
    use serde_json::json;
    let shared = common::setup_pool().await;
    let pool = shared.get();
    let owner = Owner::create(pool, "trace-input").await;
    let (sender, shutdown, _, worker) = EventIngestionWorker::spawn(
        pool.clone(),
        IngestionConfig {
            trace_bodies: true,
            ..Default::default()
        },
    );
    let mut buffer = owner.buffer(sender.clone());
    let mut record = owner.invocation(0, retried_attempts());
    let id = IngestionEvent::model_invocation_event_id(&record, &owner.session_id);
    let mut request =
        json!({"messages":[{"role":"user","content":"\\".repeat(120*1024)}],"tools":[]});
    let input = buffer.capture_model_input(&owner.run_id, &id, request.clone());
    assert_eq!(input.status, TraceBodyStatus::Available);
    record.input = Some(input);
    let reply = "\u{1}".repeat(110 * 1024);
    record.output = Some(TraceBody::captured(&reply, true));
    buffer.record_model_invocation(record);
    request["messages"]
        .as_array_mut()
        .unwrap()
        .push(json!({"role":"assistant","content":"reply"}));
    let next = buffer.capture_model_input(&owner.run_id, "next", request.clone());
    let delta: serde_json::Value = serde_json::from_str(&next.text.unwrap()).unwrap();
    assert!(delta["parent"].is_null());
    assert_eq!(delta["request"]["messages"], request["messages"]);
    shutdown.signal();
    sender.shutdown();
    worker.await.unwrap();
    let (status, input, output):(String,Option<String>,String)=sqlx::query_as("SELECT input_status,input_delta,output_text FROM agent_model_call_details WHERE user_id=? AND event_id=?")
        .bind(&owner.user_id).bind(&id).fetch_one(pool).await.unwrap();
    assert_eq!(status, "truncated");
    assert!(input.is_none());
    assert_eq!(output, reply);
    delete_session(&shared, &owner).await;
}

#[tokio::test]
#[ignore = "ASTRA_TEST_DB_IT=1 and live MatrixOne"]
async fn authorized_input_deltas_round_trip_and_missing_or_expired_ancestors_fail_closed() {
    use astra_services::event_ingestion::{IngestionEvent, TRACE_BODY_MAX_BYTES, TraceBodyStatus};
    use astra_services::session_journal::{ModelInputError, reconstruct_model_input};
    use serde_json::json;
    let shared = common::setup_pool().await;
    let pool = shared.get();
    let owner = Owner::create(pool, "trace-input").await;
    let (sender, shutdown, _, worker) = EventIngestionWorker::spawn(
        pool.clone(),
        IngestionConfig {
            trace_bodies: true,
            ..Default::default()
        },
    );
    let mut buffer = TurnEventBuffer::begin_turn(Some(&owner.session_id), 1);
    let first = json!({
        "messages":[{"role":"system","content":"synthetic rules"},{"role":"user","content":"turn one"}],
        "tools":[{"type":"function","function":{"name":"lookup","parameters":{
            "type":"object","properties":{"reasoning":{"type":"string"},"metadata":{"type":"object"}}
        }}}]
    });
    assert_eq!(
        buffer
            .capture_model_input(&owner.run_id, "off", first.clone())
            .status,
        TraceBodyStatus::Disabled
    );
    buffer
        .bind_trace_ingestion(&owner.user_id, &owner.session_id, 1, sender.clone(), false)
        .unwrap();
    let mut second = first.clone();
    second["messages"]
        .as_array_mut()
        .unwrap()
        .push(json!({"role":"assistant","content":"reply"}));
    let mut ids = Vec::new();
    for (index, request) in [first.clone(), second.clone()].into_iter().enumerate() {
        let mut record = owner.invocation(index as u32, retried_attempts());
        let id = IngestionEvent::model_invocation_event_id(&record, &owner.session_id);
        let input = buffer.capture_model_input(&owner.run_id, &id, request);
        assert_eq!(input.status, TraceBodyStatus::Available);
        if index == 1 {
            let delta: serde_json::Value =
                serde_json::from_str(input.text.as_ref().unwrap()).unwrap();
            assert_eq!(
                delta["request"]["messages"],
                json!([{"role":"assistant","content":"reply"}])
            );
            assert!(delta["request"]["tools"].is_null());
        }
        ids.push(id);
        record.input = Some(input);
        buffer.record_model_invocation(record);
    }
    let private=buffer.capture_model_input(&owner.run_id,"redacted",json!({"messages":[{"role":"assistant","content":"visible","reasoning_content":"withheld"}],"tools":[]}));
    assert_eq!(private.status, TraceBodyStatus::Redacted);
    assert!(private.text.is_none());
    let safe=buffer.capture_model_input(&owner.run_id,"safe",json!({"messages":[{"role":"assistant","content":"visible","_astra_tag":"local"}],"tools":[]}));
    assert_eq!(safe.status, TraceBodyStatus::Available);
    let delta: serde_json::Value = serde_json::from_str(&safe.text.unwrap()).unwrap();
    assert!(delta["parent"].is_null());
    assert_eq!(
        delta["request"]["messages"][0],
        json!({"role":"assistant","content":"visible"})
    );
    let oversized = buffer.capture_model_input(
        &owner.run_id,
        "large",
        json!({"messages":[{"role":"user","content":"x".repeat(TRACE_BODY_MAX_BYTES)}],"tools":[]}),
    );
    assert_eq!(oversized.status, TraceBodyStatus::Truncated);
    assert!(oversized.text.is_none());
    shutdown.signal();
    sender.shutdown();
    worker.await.unwrap();
    let rows:Vec<(String,String)>=sqlx::query_as("SELECT event_id,input_delta FROM agent_model_call_details WHERE user_id=? AND session_id=?")
        .bind(&owner.user_id).bind(&owner.session_id).fetch_all(pool).await.unwrap();
    let mut records = rows
        .into_iter()
        .collect::<std::collections::HashMap<_, _>>();
    assert_eq!(reconstruct_model_input(&ids[0], &records), Ok(first));
    assert_eq!(reconstruct_model_input(&ids[1], &records), Ok(second));
    let original = records.remove(&ids[0]).unwrap();
    for bad in [
        None,
        Some(original.replace("turn one", "different")),
        Some("[]".into()),
    ] {
        if let Some(value) = bad {
            records.insert(ids[0].clone(), value);
        }
        assert_eq!(
            reconstruct_model_input(&ids[1], &records),
            Err(ModelInputError::InvalidReference)
        );
    }
    sqlx::query("UPDATE agent_model_call_details SET body_captured_at=DATE_SUB(NOW(6),INTERVAL 30 DAY) WHERE user_id=?")
        .bind(&owner.user_id).execute(pool).await.unwrap();
    astra_services::storage::expire_agent_model_call_bodies(pool, 15, 100)
        .await
        .unwrap();
    let status:(String,Option<String>)=sqlx::query_as("SELECT input_status,input_delta FROM agent_model_call_details WHERE user_id=? AND event_id=?")
        .bind(&owner.user_id).bind(&ids[0]).fetch_one(pool).await.unwrap();
    assert_eq!(status, ("expired".into(), None));
    delete_session(&shared, &owner).await;
}

#[tokio::test]
#[ignore = "ASTRA_TEST_DB_IT=1 and live MatrixOne"]
async fn queue_pressure_and_write_failure_do_not_turn_success_into_complete_evidence() {
    let shared = common::setup_pool().await;
    let pool = shared.get();
    for fail_write in [false, true] {
        let owner = Owner::create(pool, "trace-loss").await;
        let mut buffer = TurnEventBuffer::begin_turn(Some(&owner.session_id), 1);
        if fail_write {
            // The writer has no connection. The Run owner still has its own
            // healthy pool for terminal settlement.
            let writer = sqlx::mysql::MySqlPoolOptions::new()
                .connect_lazy_with((*pool.connect_options()).clone());
            writer.close().await;
            let (sender, shutdown, stats, worker) = EventIngestionWorker::spawn(
                writer,
                IngestionConfig {
                    batch_size: 1,
                    max_retries: 1,
                    ..Default::default()
                },
            );
            buffer
                .bind_trace_ingestion(&owner.user_id, &owner.session_id, 1, sender.clone(), false)
                .unwrap();
            buffer.record_model_invocation(owner.invocation(0, retried_attempts()));
            sender.shutdown();
            shutdown.signal();
            worker.await.unwrap();
            let snapshot = stats.lock().unwrap().clone();
            assert!(snapshot.errors > 0 || snapshot.events_abandoned_shutdown > 0);
        } else {
            // No consumer can release the first reservation until we drop it.
            let (sender, receiver) = IngestionSender::for_tests(1);
            buffer
                .bind_trace_ingestion(&owner.user_id, &owner.session_id, 1, sender.clone(), false)
                .unwrap();
            for i in 0..3 {
                buffer.record_model_invocation(owner.invocation(i, retried_attempts()));
            }
            assert!(sender.dropped_before_acceptance_count() > 0);
            drop(receiver);
        }
        owner.complete(pool).await;
        buffer
            .persist_trace_coverage(pool, &owner.user_id, &owner.session_id, &owner.run_id, 1)
            .await
            .unwrap();
        let (status,receipt,lost):(String,String,i64)=sqlx::query_as(
            "SELECT r.status,c.delivery_status,c.rejected+c.unresolved
             FROM agent_runs r JOIN agent_run_trace_coverage c ON r.user_id=c.user_id AND r.run_id=c.run_id
             WHERE r.user_id=? AND r.run_id=?")
            .bind(&owner.user_id).bind(&owner.run_id).fetch_one(pool).await.unwrap();
        assert_eq!(status, "completed");
        assert!(matches!(receipt.as_str(), "unknown" | "incomplete"));
        assert!(lost > 0);
        assert_eq!(owner.count(pool, "agent_model_call_details").await, 0);
        delete_session(&shared, &owner).await;
    }
}

// A separate body-size sweep avoids making the normal integration fixtures
// large. Timings cover producer admission and persistence through worker drain.
#[tokio::test]
#[ignore = "explicit ASTRA_TRACE_SAMPLES with disposable MatrixOne"]
async fn measure_large_tool_capture() {
    use astra_services::event_ingestion::TRACE_BODY_MAX_BYTES;
    let Ok(samples) = std::env::var("ASTRA_TRACE_SAMPLES") else {
        return;
    };
    let samples: usize = samples.parse().unwrap();
    assert!(samples > 0);
    let shared = common::setup_pool().await;
    let pool = shared.get();
    for bodies in [false, true] {
        let owner = Owner::create(pool, "large-trace").await;
        let (sender, shutdown, stats, worker) = EventIngestionWorker::spawn(
            pool.clone(),
            IngestionConfig {
                trace_bodies: bodies,
                ..Default::default()
            },
        );
        let mut buffer = owner.buffer(sender.clone());
        let mut latency = Vec::new();
        let start = std::time::Instant::now();
        for i in 0..samples {
            let mut record = tool_call();
            record.tool_call_id = Some(format!("large-{i}"));
            record.provider_tool_call_id = Some(format!("probe-{i}"));
            record.round = Some(i as u32);
            record.result_full = Some("a".repeat(TRACE_BODY_MAX_BYTES + 1));
            let mut round = LlmRoundRecord::new(InferencePurpose::PrimaryAgent);
            round.run_id = Some(owner.run_id.clone());
            round.tool_calls_returned = 1;
            round.tool_calls = Some(vec![record]);
            let clock = std::time::Instant::now();
            buffer.record_llm_round(round);
            latency.push(clock.elapsed().as_micros());
        }
        sender.shutdown();
        shutdown.signal();
        worker.await.unwrap();
        let wall = start.elapsed().as_micros();
        latency.sort_unstable();
        let q = [50, 95, 99].map(|p| latency[(samples * p).div_ceil(100) - 1]);
        let (rows,bytes):(i64,i64)=sqlx::query_as("SELECT COUNT(*),CAST(COALESCE(SUM(LENGTH(result)),0) AS SIGNED) FROM agent_tool_call_details WHERE user_id=? AND session_id=?")
            .bind(&owner.user_id).bind(&owner.session_id).fetch_one(pool).await.unwrap();
        let peak = stats.lock().unwrap().resident_bytes_peak;
        println!(
            "TRACE_LARGE bodies={bodies} samples={samples} rows={rows} admission_us={q:?} wall_us={wall} value_bytes={bytes} peak_queue_bytes={peak}"
        );
        assert_eq!(rows, samples as i64);
        assert_eq!(
            bytes,
            if bodies {
                rows * TRACE_BODY_MAX_BYTES as i64
            } else {
                0
            }
        );
        delete_session(&shared, &owner).await;
    }
}

#[tokio::test]
#[ignore = "ASTRA_TEST_DB_IT=1 and live MatrixOne"]
async fn interleaved_runs_share_the_call_commit_without_sharing_coverage() {
    let shared = common::setup_pool().await;
    let pool = shared.get();
    let parent = Owner::create(pool, "same-session").await;
    parent.complete(pool).await;
    let current = parent.completed_child(pool, "current", 1).await;
    let resumed = parent.completed_child(pool, "resumed", 2).await;
    let (sender, shutdown, stats, worker) =
        EventIngestionWorker::spawn(pool.clone(), IngestionConfig::default());
    let mut root = parent.buffer(sender.clone());
    let mut live = current.buffer(sender.clone());
    let mut old = resumed.buffer(sender.clone());
    // No yield on this single-thread runtime until all producers have sealed.
    // The first producer lost its generation and cannot confirm any peer.
    old.record_model_invocation(resumed.invocation(0, retried_attempts()));
    root.record_model_invocation(parent.invocation(0, retried_attempts()));
    live.record_model_invocation(current.invocation(0, retried_attempts()));
    root.record_model_invocation(parent.invocation(1, retried_attempts()));
    let receipts = [
        (&mut old, &resumed),
        (&mut root, &parent),
        (&mut live, &current),
    ]
    .map(|(buf, owner)| {
        buf.persist_trace_coverage(pool, &owner.user_id, &owner.session_id, &owner.run_id, 1)
    });
    for receipt in receipts {
        receipt.await.unwrap();
    }
    shutdown.signal();
    sender.shutdown();
    worker.await.unwrap();
    assert_eq!(
        parent.model_receipt(pool).await,
        ("complete".into(), 2, 0, 0)
    );
    assert_eq!(
        current.model_receipt(pool).await,
        ("complete".into(), 1, 0, 0)
    );
    assert_eq!(parent.count(pool, "agent_run_trace_coverage").await, 2);
    assert_eq!(parent.count(pool, "agent_model_call_details").await, 4);
    let stats = stats.lock().unwrap().clone();
    assert_eq!(
        (stats.flush_count, stats.coverage_in_batch, stats.errors),
        (1, 2, 0)
    );
    delete_session(&shared, &parent).await;
}

#[tokio::test]
#[ignore = "ASTRA_TEST_DB_IT=1 and live MatrixOne"]
async fn last_batch_confirms_the_backlog_and_distinguishes_replays_from_conflicts() {
    let shared = common::setup_pool().await;
    let pool = shared.get();
    // A current-thread executor keeps every delivery outstanding until we
    // yield, independently of database latency and the worker's flush timer.
    for (distinct, replay_delta_ms, status, rejected) in [
        (300, None, "complete", 0),
        (1, Some(0), "unknown", 0),
        (1, Some(1), "incomplete", 1),
    ] {
        let owner = Owner::create(pool, "batched-receipt").await;
        owner.complete(pool).await;
        let (sender, shutdown, stats, worker) = EventIngestionWorker::spawn(
            pool.clone(),
            IngestionConfig {
                batch_size: 100,
                flush_interval_secs: 300,
                ..Default::default()
            },
        );
        let mut buffer = owner.buffer(sender.clone());
        let mut first = owner.invocation(0, retried_attempts());
        buffer.record_model_invocation(first.clone());
        for i in 1..distinct {
            buffer.record_model_invocation(owner.invocation(i, retried_attempts()));
        }
        if let Some(delta) = replay_delta_ms {
            // Preserve the original attempt timestamps when replaying the same identity.
            first.duration_ms += delta;
            buffer.record_model_invocation(first);
        }
        buffer
            .persist_trace_coverage(pool, &owner.user_id, &owner.session_id, &owner.run_id, 1)
            .await
            .unwrap();
        shutdown.signal();
        sender.shutdown();
        worker.await.unwrap();

        let receipt = owner.model_receipt(pool).await;
        let rows = owner.count(pool, "agent_model_call_details").await;
        delete_session(&shared, &owner).await;
        assert_eq!(rows, i64::from(distinct));
        let submitted = i64::from(distinct) + i64::from(replay_delta_ms.is_some());
        assert_eq!(receipt, (status.into(), submitted, rejected, 0));
        let stats = stats.lock().unwrap();
        assert_eq!(stats.events_dropped_permanent, rejected as u64);
        assert_eq!(
            stats.coverage_in_batch,
            u64::from(replay_delta_ms.is_none())
        );
        if replay_delta_ms.is_none() {
            assert_eq!(stats.max_coverage_write, std::time::Duration::ZERO);
        }
    }
}

#[tokio::test]
#[ignore = "ASTRA_TEST_DB_IT=1 and live MatrixOne"]
async fn sealing_waits_for_private_requests_and_forbids_new_deliveries() {
    let shared = common::setup_pool().await;
    let pool = shared.get();
    let (sender, shutdown, _, worker) = EventIngestionWorker::spawn(
        pool.clone(),
        IngestionConfig {
            trace_bodies: true,
            ..Default::default()
        },
    );
    for interrupted in [false, true] {
        let owner = Owner::create(pool, "private-inference").await;
        let mut buffer = owner.buffer(sender.clone());
        let trace = buffer.auxiliary_trace(&owner.run_id, 0).unwrap();
        buffer.record_model_invocation(owner.search_invocation(retried_attempts()));
        let private = trace.begin().unwrap();
        let mut round = LlmRoundRecord::new(InferencePurpose::PrimaryAgent);
        round.run_id = Some(owner.run_id.clone());
        round.tool_calls = Some(vec![tool_call()]);
        buffer.record_llm_round(round);

        owner.complete(pool).await;
        let receipt = buffer.persist_trace_coverage(
            pool,
            &owner.user_id,
            &owner.session_id,
            &owner.run_id,
            1,
        );
        assert!(trace.begin().is_none(), "already sealed");
        let late = buffer.auxiliary_trace(&owner.run_id, 1).unwrap();
        assert!(
            late.begin().is_none(),
            "the buffer must not reopen a sealed Run"
        );
        if interrupted {
            drop(private);
        } else {
            private.record(|site| ModelInvocationRecord {
                run_id: Some(site.run_id),
                run_generation: site.generation,
                turn: site.turn,
                round: site.round,
                operation_id: "private".into(),
                purpose: "required_compaction".into(),
                input: Some(TraceBody::captured("internal input", true)),
                output: Some(TraceBody::captured("internal output", true)),
                error_message: Some("internal failure".into()),
                ..owner.invocation(0, retried_attempts())
            });
        }
        receipt.await.unwrap();
        let expected = if interrupted {
            ("unknown".into(), 2, 0, 1)
        } else {
            ("complete".into(), 2, 0, 0)
        };
        assert_eq!(owner.model_receipt(pool).await, expected);
        let purposes: Vec<String> = sqlx::query_scalar(
            "SELECT m.purpose FROM agent_events e JOIN agent_model_call_details m
             ON m.user_id=e.user_id AND m.session_id=e.session_id AND m.event_id=e.parent_event_id
             WHERE e.user_id=? AND e.session_id=?",
        )
        .bind(&owner.user_id)
        .bind(&owner.session_id)
        .fetch_all(pool)
        .await
        .unwrap();
        assert_eq!(purposes, ["primary_agent"]);
        let private_rows: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM agent_model_call_details WHERE user_id=? AND operation_id='private'
             AND input_status='disabled' AND output_status='disabled'
             AND input_delta IS NULL AND output_text IS NULL AND error_message IS NULL")
            .bind(&owner.user_id).fetch_one(pool).await.unwrap();
        assert_eq!(private_rows, i64::from(!interrupted));
        delete_session(&shared, &owner).await;
    }
    shutdown.signal();
    sender.shutdown();
    worker.await.unwrap();
}

#[tokio::test]
#[ignore = "ASTRA_TEST_DB_IT=1 and live MatrixOne"]
async fn a_preflushed_call_leaves_the_remaining_budget_for_a_slow_receipt() {
    let shared = common::setup_pool().await;
    let pool = shared.get();
    let owner = Owner::create(pool, "receipt-lock").await;
    owner.complete(pool).await;
    let (sender, shutdown, stats, worker) =
        EventIngestionWorker::spawn(pool.clone(), IngestionConfig::default());
    let mut buffer = owner.buffer(sender.clone());
    buffer.record_model_invocation(owner.invocation(0, retried_attempts()));
    shutdown.signal();
    sender.shutdown();
    worker.await.unwrap();

    let mut lock = pool.begin().await.unwrap();
    owner.lock_session(&mut lock).await;
    let write =
        buffer.persist_trace_coverage(pool, &owner.user_id, &owner.session_id, &owner.run_id, 1);
    tokio::pin!(write);
    // Only the receipt is blocked. Release it after the old per-stage limit.
    tokio::select! {
        biased;
        result = &mut write => panic!("receipt finished under lock: {result:?}"),
        _ = tokio::time::sleep(std::time::Duration::from_millis(3200)) => {}
    }
    lock.rollback().await.unwrap();
    write.await.unwrap();
    let receipt = owner.model_receipt(pool).await;
    delete_session(&shared, &owner).await;
    assert_eq!(receipt, ("complete".into(), 1, 0, 0));
    assert_eq!(stats.lock().unwrap().errors, 0);
}

#[tokio::test]
#[ignore = "ASTRA_TEST_DB_IT=1 and live MatrixOne"]
async fn a_receipt_conflict_cannot_block_delivery_or_overwrite_prior_evidence() {
    let shared = common::setup_pool().await;
    let pool = shared.get();
    let owner = Owner::create(pool, "receipt-conflict").await;
    owner.complete(pool).await;
    sqlx::query(
        "INSERT INTO agent_run_trace_coverage
         (user_id, run_id, session_id, expected_models, expected_tools, rejected, unresolved, delivery_status)
         VALUES (?, ?, ?, 1, 0, 0, 1, 'unknown')",
    )
    .bind(&owner.user_id)
    .bind(&owner.run_id)
    .bind(&owner.session_id)
    .execute(pool)
    .await
    .unwrap();

    let peer = owner.completed_child(pool, "peer", 1).await;
    let (sender, shutdown, stats, worker) =
        EventIngestionWorker::spawn(pool.clone(), IngestionConfig::default());
    let mut buffer = owner.buffer(sender.clone());
    buffer.record_model_invocation(owner.invocation(0, retried_attempts()));
    let mut other = peer.buffer(sender.clone());
    other.record_model_invocation(peer.invocation(0, retried_attempts()));
    // Both receipts are eligible before the worker starts. The conflict
    // rolls back both inserts. Only the peer's fallback may succeed.
    let conflict =
        buffer.persist_trace_coverage(pool, &owner.user_id, &owner.session_id, &owner.run_id, 1);
    let fallback =
        other.persist_trace_coverage(pool, &peer.user_id, &peer.session_id, &peer.run_id, 1);
    let (result, recovered) = tokio::join!(conflict, fallback);
    recovered.unwrap();
    assert_eq!(peer.model_receipt(pool).await, ("complete".into(), 1, 0, 0));
    // Check before shutdown, so a final drain cannot mask a stuck retry.
    let calls = owner.count(pool, "agent_model_call_details").await;
    let receipt = owner.model_receipt(pool).await;
    shutdown.signal();
    sender.shutdown();
    worker.await.unwrap();
    delete_session(&shared, &owner).await;
    assert!(result.is_err());
    let stats = stats.lock().unwrap();
    assert_eq!(stats.errors, 1);
    assert_eq!(
        stats.last_error.as_deref(),
        Some("Run trace coverage write failed")
    );
    assert_eq!(stats.coverage_in_batch, 0);
    assert_eq!(calls, 2);
    assert_eq!(receipt, ("unknown".into(), 1, 0, 1));
}

#[tokio::test]
#[ignore = "ASTRA_TEST_DB_IT=1 and live MatrixOne"]
async fn a_late_call_batch_cannot_publish_coverage_for_a_different_generation_or_deleted_session() {
    let shared = common::setup_pool().await;
    let pool = shared.get();
    for deleted in [false, true] {
        let owner = Owner::create(pool, "late-trace").await;
        owner.complete(pool).await;
        let (sender, shutdown, _, worker) = EventIngestionWorker::spawn(
            pool.clone(),
            IngestionConfig {
                flush_interval_secs: 300,
                ..Default::default()
            },
        );
        let mut buffer = owner.buffer(sender.clone());
        buffer.record_model_invocation(owner.invocation(0, retried_attempts()));
        if deleted {
            delete_session(&shared, &owner).await;
        } else {
            sqlx::query("UPDATE agent_runs SET run_generation=2 WHERE user_id=? AND run_id=?")
                .bind(&owner.user_id)
                .bind(&owner.run_id)
                .execute(pool)
                .await
                .unwrap();
        }
        buffer
            .persist_trace_coverage(pool, &owner.user_id, &owner.session_id, &owner.run_id, 1)
            .await
            .unwrap();
        shutdown.signal();
        sender.shutdown();
        worker.await.unwrap();
        assert_eq!(owner.count(pool, "agent_run_trace_coverage").await, 0);
        assert_eq!(
            owner.count(pool, "agent_model_call_details").await,
            i64::from(!deleted)
        );
        if !deleted {
            delete_session(&shared, &owner).await;
        }
    }
}

#[tokio::test]
#[ignore = "ASTRA_TEST_DB_IT=1 and live MatrixOne"]
async fn a_late_batch_can_confirm_delivery_after_the_owner_stops_waiting() {
    use std::time::Duration;
    let shared = common::setup_pool().await;
    let pool = shared.get();
    let owner = Owner::create(pool, "delayed-receipt").await;
    owner.complete(pool).await;
    let mut lock = pool.begin().await.unwrap();
    owner.lock_session(&mut lock).await;
    let (sender, shutdown, stats, worker) = EventIngestionWorker::spawn(
        pool.clone(),
        IngestionConfig {
            db_attempt_timeout_secs: 30,
            ..Default::default()
        },
    );
    let mut buffer = owner.buffer(sender.clone());
    buffer.record_model_invocation(owner.invocation(0, retried_attempts()));
    let receipt =
        buffer.persist_trace_coverage(pool, &owner.user_id, &owner.session_id, &owner.run_id, 1);
    tokio::pin!(receipt);
    assert!(futures_util::poll!(receipt.as_mut()).is_pending());
    tokio::time::timeout(Duration::from_secs(2), async {
        while stats.lock().unwrap().db_attempts_current == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    // No receipt writer should borrow another connection or freeze an
    // unknown outcome while the only call transaction is still active.
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(4)).await;
    assert!(futures_util::poll!(receipt.as_mut()).is_pending());
    tokio::time::advance(Duration::from_secs(3)).await;
    let outcome = futures_util::poll!(receipt.as_mut());
    tokio::time::resume();
    assert!(
        matches!(outcome, std::task::Poll::Ready(Err(sqlx::Error::Io(e))) if e.kind()==std::io::ErrorKind::TimedOut)
    );
    {
        let stats = stats.lock().unwrap();
        assert_eq!(stats.errors, 1);
        assert_eq!(
            stats.last_error.as_deref(),
            Some("Run trace coverage timed out waiting for call delivery")
        );
        assert_eq!(stats.max_coverage_write, Duration::ZERO);
        assert_eq!(stats.coverage_in_batch, 0);
    }
    assert_eq!(owner.count(pool, "agent_run_trace_coverage").await, 0);
    lock.rollback().await.unwrap();
    shutdown.signal();
    sender.shutdown();
    worker.await.unwrap();
    let result = owner.model_receipt(pool).await;
    delete_session(&shared, &owner).await;
    assert_eq!(result, ("complete".into(), 1, 0, 0));
    let stats = stats.lock().unwrap();
    assert_eq!(stats.coverage_in_batch, 1);
    assert_eq!(stats.errors, 1, "late success does not erase the timeout");
}

#[tokio::test]
#[ignore = "ASTRA_TEST_DB_IT=1 and live MatrixOne"]
async fn settling_a_sparse_run_does_not_flush_an_unrelated_locked_session() {
    let shared = common::setup_pool().await;
    let pool = shared.get();
    let owner = Owner::create(pool, "settle-sparse").await;
    let peer = Owner::create(pool, "locked-peer").await;
    peer.complete(pool).await;
    let mut lock = pool.begin().await.unwrap();
    peer.lock_session(&mut lock).await;
    let (sender, shutdown, stats, worker) = EventIngestionWorker::spawn(
        pool.clone(),
        IngestionConfig {
            // Together the two calls fill a batch. Neither owner's head is full.
            batch_size: 2,
            flush_interval_secs: 300,
            max_concurrent_session_flushes: 1,
            ..Default::default()
        },
    );
    let mut pending = peer.buffer(sender.clone());
    pending.record_model_invocation(peer.invocation(0, retried_attempts()));
    let mut buffer = owner.buffer(sender.clone());
    buffer.record_model_invocation(owner.invocation(0, retried_attempts()));
    owner.complete(pool).await;
    buffer
        .persist_trace_coverage(pool, &owner.user_id, &owner.session_id, &owner.run_id, 1)
        .await
        .unwrap();
    // No shutdown or unrelated traffic should be required for a sparse Run.
    let result: (String,i64,i64) = sqlx::query_as(
        "SELECT delivery_status,expected_models,unresolved FROM agent_run_trace_coverage WHERE user_id=? AND run_id=?")
        .bind(&owner.user_id).bind(&owner.run_id).fetch_one(pool).await.unwrap();
    let model = owner.count(pool, "agent_model_call_details").await;
    assert_eq!(stats.lock().unwrap().db_attempts_current, 0);
    assert_eq!(stats.lock().unwrap().coverage_in_batch, 1);
    assert_eq!(peer.count(pool, "agent_model_call_details").await, 0);
    // Now settle the peer. Its event owns the only write permit until
    // we release the row lock, beyond the former delivery cutoff.
    let receipt =
        pending.persist_trace_coverage(pool, &peer.user_id, &peer.session_id, &peer.run_id, 1);
    tokio::pin!(receipt);
    assert!(futures_util::poll!(receipt.as_mut()).is_pending());
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while stats.lock().unwrap().db_attempts_current == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    tokio::time::pause();
    tokio::time::advance(std::time::Duration::from_millis(3100)).await;
    assert!(futures_util::poll!(receipt.as_mut()).is_pending());
    tokio::time::resume();
    lock.rollback().await.unwrap();
    receipt.await.unwrap();
    let status: String = sqlx::query_scalar(
        "SELECT delivery_status FROM agent_run_trace_coverage WHERE user_id=? AND run_id=?",
    )
    .bind(&peer.user_id)
    .bind(&peer.run_id)
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(status, "complete");
    assert_eq!(stats.lock().unwrap().coverage_in_batch, 2);
    shutdown.signal();
    sender.shutdown();
    worker.await.unwrap();
    assert_eq!(peer.count(pool, "agent_model_call_details").await, 1);
    delete_session(&shared, &peer).await;
    delete_session(&shared, &owner).await;
    assert_eq!(result, ("complete".into(), 1, 0));
    assert_eq!(model, 1);
}

#[tokio::test]
#[ignore = "ASTRA_TEST_DB_IT=1 and live MatrixOne"]
async fn blocked_trace_receipts_leave_a_foreground_connection_free() {
    use std::time::Duration;
    let shared = common::setup_pool().await;
    let admin = shared.get();
    let pool = sqlx::mysql::MySqlPoolOptions::new()
        .min_connections(2)
        .max_connections(2)
        .connect_with((*admin.connect_options()).clone())
        .await
        .unwrap();
    let (sender, shutdown, stats, worker) = EventIngestionWorker::spawn(
        pool.clone(),
        IngestionConfig {
            batch_size: 1,
            ..Default::default()
        },
    );
    let mut cases = Vec::new();
    for _ in 0..2 {
        let owner = Owner::create(admin, "busy-trace").await;
        owner.complete(admin).await;
        let mut buffer = owner.buffer(sender.clone());
        buffer.record_model_invocation(owner.invocation(0, retried_attempts()));
        cases.push((owner, buffer));
    }
    // Wait for the event transactions first. Only receipt writes face the locks.
    tokio::time::timeout(Duration::from_secs(10), async {
        while stats.lock().unwrap().events_flushed != 2 || pool.num_idle() != 2 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let mut lock = admin.begin().await.unwrap();
    for (owner, _) in &cases {
        owner.lock_session(&mut lock).await;
    }
    let writes = futures_util::future::try_join_all(cases.iter_mut().map(|(owner, buffer)| {
        buffer.persist_trace_coverage(&pool, &owner.user_id, &owner.session_id, &owner.run_id, 1)
    }));
    tokio::pin!(writes);
    // Poll both receipts before submitting the unrelated query on the same pool.
    tokio::select! {
        biased;
        result = &mut writes => panic!("receipt writes finished under lock: {result:?}"),
        result = sqlx::query("SELECT 1").fetch_one(&pool) => { result.unwrap(); },
    }
    lock.rollback().await.unwrap();
    writes.await.unwrap();
    shutdown.signal();
    sender.shutdown();
    worker.await.unwrap();
    for (owner, _) in cases {
        assert_eq!(owner.count(admin, "agent_run_trace_coverage").await, 1);
        delete_session(&shared, &owner).await;
    }
}

#[tokio::test]
#[ignore = "ASTRA_TEST_DB_IT=1 and live MatrixOne"]
async fn long_provider_ids_with_a_shared_prefix_do_not_link_unrelated_tools() {
    let shared = common::setup_pool().await;
    let pool = shared.get();
    let owner = Owner::create(pool, "distinct-provider-ids").await;
    let prefix = "界".repeat(512);
    let mut invocation = owner.search_invocation(retried_attempts());
    invocation.tool_calls[0].provider_tool_call_id = Some(format!("{prefix}A"));
    let mut tool = tool_call();
    tool.provider_tool_call_id = Some(format!("{prefix}B"));
    owner.ingest(pool, true, vec![invocation], vec![tool]).await;
    let parent: Option<String> = sqlx::query_scalar(
        "SELECT parent_event_id FROM agent_events WHERE user_id=? AND event_type='tool_call_completed'",
    )
    .bind(&owner.user_id)
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(parent, None);
    delete_session(&shared, &owner).await;
}

#[tokio::test]
#[ignore = "ASTRA_TEST_DB_IT=1 and live MatrixOne"]
async fn host_dispatch_is_not_a_tool_requested_by_the_last_model() {
    let shared = common::setup_pool().await;
    let pool = shared.get();
    let owner = Owner::create(pool, "host-dispatch").await;
    let invocation = owner.invocation(0, retried_attempts());
    let mut record = tool_call();
    record.name = "run_next_work_item".into();
    record.provider_tool_call_id = None;
    record.tool_call_id = Some("system-work-dispatch-1-0".into());
    owner
        .ingest(pool, false, vec![invocation], vec![record])
        .await;
    let parent:Option<String>=sqlx::query_scalar("SELECT parent_event_id FROM agent_events WHERE user_id=? AND event_type='tool_call_completed'")
        .bind(&owner.user_id).fetch_one(pool).await.unwrap();
    assert_eq!(parent, None);
    delete_session(&shared, &owner).await;
}

#[tokio::test]
#[ignore = "ASTRA_TEST_DB_IT=1 and live MatrixOne"]
async fn coverage_write_times_out_when_no_connection_can_be_acquired() {
    let shared = common::setup_pool().await;
    let owner = Owner::create(shared.get(), "busy-receipt").await;
    let busy = sqlx::mysql::MySqlPoolOptions::new()
        .max_connections(1)
        .acquire_timeout(std::time::Duration::from_secs(60))
        .connect_lazy_with((*shared.get().connect_options()).clone());
    let held = busy.acquire().await.unwrap();
    let (sender, rx) = IngestionSender::for_tests(1);
    drop(rx);
    let mut buffer = owner.buffer(sender);
    buffer.record_model_invocation(owner.invocation(0, retried_attempts()));
    tokio::time::pause();
    let write =
        buffer.persist_trace_coverage(&busy, &owner.user_id, &owner.session_id, &owner.run_id, 1);
    tokio::pin!(write);
    assert!(futures_util::poll!(write.as_mut()).is_pending());
    tokio::time::advance(std::time::Duration::from_secs(4)).await;
    let outcome = futures_util::poll!(write.as_mut());
    tokio::time::resume();
    drop(held);
    assert!(
        matches!(outcome,std::task::Poll::Ready(Err(sqlx::Error::Io(e))) if e.kind()==std::io::ErrorKind::TimedOut)
    );
    delete_session(&shared, &owner).await;
}

#[tokio::test]
#[ignore = "ASTRA_TEST_DB_IT=1 and live MatrixOne"]
async fn error_previews_withhold_a_partial_url_authority_at_the_byte_limit() {
    let shared = common::setup_pool().await;
    let pool = shared.get();
    let owner = Owner::create(pool, "preview").await;
    let prefix = " https://synthetic";
    let message = format!(
        "{}{prefix}@example.invalid/path",
        "x".repeat(4096 - prefix.len())
    );
    let mut attempts = retried_attempts();
    attempts[0].error_message = Some(message.clone());
    let mut invocation = owner.search_invocation(attempts);
    invocation.error_message = Some(message.clone());
    let mut tool = tool_call();
    tool.ok = false;
    tool.error = Some(message);
    owner.ingest(pool, true, vec![invocation], vec![tool]).await;
    for table in [
        "agent_model_attempts",
        "agent_model_call_details",
        "agent_tool_call_details",
    ] {
        let safe: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT error_message = '[REDACTED]' FROM {table}
             WHERE user_id=? AND error_message IS NOT NULL"
        )))
        .bind(&owner.user_id)
        .fetch_one(pool)
        .await
        .unwrap();
        assert!(safe, "unredacted partial error in {table}");
    }
    delete_session(&shared, &owner).await;
}

#[tokio::test]
#[ignore = "ASTRA_TEST_DB_IT=1 and live MatrixOne"]
async fn conflicting_attempt_ids_reject_only_the_invalid_invocation() {
    check_incomplete_call_receipt(false).await;
}

#[tokio::test]
#[ignore = "ASTRA_TEST_DB_IT=1 and live MatrixOne"]
async fn missing_tool_name_cannot_produce_a_complete_receipt() {
    check_incomplete_call_receipt(true).await;
}

async fn check_incomplete_call_receipt(missing_name: bool) {
    let shared = common::setup_pool().await;
    let pool = shared.get();
    let owner = Owner::create(pool, "invalid-call").await;
    let (sender, shutdown, _, handle) =
        EventIngestionWorker::spawn(pool.clone(), IngestionConfig::default());
    let mut buffer = owner.buffer(sender.clone());
    let mut attempts = retried_attempts();
    let mut tool = tool_call();
    if missing_name {
        tool.name.clear();
    } else {
        attempts[1].attempt_index = attempts[0].attempt_index;
    }
    buffer.record_model_invocation(owner.search_invocation(attempts));
    let mut round = LlmRoundRecord::new(InferencePurpose::PrimaryAgent);
    round.run_id = Some(owner.run_id.clone());
    round.tool_calls_returned = 1;
    round.tool_calls = Some(vec![tool]);
    buffer.record_llm_round(round);
    shutdown.signal();
    sender.shutdown();
    handle.await.unwrap();
    owner.complete(pool).await;
    buffer
        .persist_trace_coverage(pool, &owner.user_id, &owner.session_id, &owner.run_id, 1)
        .await
        .unwrap();
    let receipt: (String, i64, i64, i64, i64) = sqlx::query_as(
        "SELECT delivery_status, expected_models, expected_tools, rejected, unresolved
         FROM agent_run_trace_coverage WHERE user_id=? AND run_id=?",
    )
    .bind(&owner.user_id)
    .bind(&owner.run_id)
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(receipt, ("incomplete".into(), 1, 1, 1, 0));
    let attempts: Vec<(i32, String)> = sqlx::query_as(
        "SELECT attempt_index, request_id FROM agent_model_attempts
         WHERE user_id=? ORDER BY attempt_index",
    )
    .bind(&owner.user_id)
    .fetch_all(pool)
    .await
    .unwrap();
    let tools: Vec<String> = sqlx::query_scalar(
        "SELECT provider_tool_call_id FROM agent_tool_call_details WHERE user_id=?",
    )
    .bind(&owner.user_id)
    .fetch_all(pool)
    .await
    .unwrap();
    if missing_name {
        assert_eq!(attempts, [(0, "request-0".into()), (1, "request-1".into())]);
        assert!(tools.is_empty());
    } else {
        assert_eq!(owner.count(pool, "agent_model_call_details").await, 0);
        assert!(attempts.is_empty());
        assert_eq!(tools, ["call_search_1"]);
    }
    delete_session(&shared, &owner).await;
}

#[tokio::test]
#[ignore = "ASTRA_TEST_DB_IT=1 and live MatrixOne"]
async fn inclusive_prompt_measurement_survives_without_a_cache_split() {
    let shared = common::setup_pool().await;
    let pool = shared.get();
    let owner = Owner::create(pool, "inclusive-input").await;
    let evidence = astra_turn_types::CanonicalTokenUsage::from_json(&serde_json::json!({
        "measured_input_tokens": 120, "cached_input_tokens": 40, "output_tokens": 8
    }))
    .unwrap();
    let usage = ModelUsage::from_canonical(Some(evidence));
    let mut call = owner.invocation(0, vec![attempt(0, "succeeded", None, usage)]);
    call.usage = usage;
    owner.ingest(pool, false, vec![call], vec![]).await;

    let row = sqlx::query(
        "SELECT d.measured_input_tokens AS prompt, a.measured_input_tokens AS physical_prompt, \
                d.input_tokens, a.cache_creation_tokens, d.cache_read_tokens, d.output_tokens, d.usage_status \
         FROM agent_model_call_details d JOIN agent_model_attempts a \
           ON a.user_id=d.user_id AND a.session_id=d.session_id AND a.invocation_event_id=d.event_id \
         WHERE d.user_id=? AND d.session_id=? AND a.attempt_index=0"
    )
    .bind(&owner.user_id)
    .bind(&owner.session_id)
    .fetch_one(pool)
    .await
    .expect("read measured inclusive input from both records");
    assert_eq!(row.get::<i64, _>("prompt"), 120);
    assert_eq!(row.get::<i64, _>("physical_prompt"), 120);
    assert_eq!(row.get::<Option<i64>, _>("input_tokens"), None);
    assert_eq!(row.get::<Option<i64>, _>("cache_creation_tokens"), None);
    assert_eq!(row.get::<i64, _>("cache_read_tokens"), 40);
    assert_eq!(row.get::<i64, _>("output_tokens"), 8);
    assert_eq!(row.get::<String, _>("usage_status"), "provider_partial");
    delete_session(&shared, &owner).await;
}
