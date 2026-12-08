//! Public chat persistence budget, including work after the response ends.
#![cfg(feature = "e2e-hooks")]

#[allow(dead_code, unused_imports)]
#[path = "system_matrix_http_e2e/harness.rs"]
mod harness;
mod test_support;

use harness::*;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
#[path = "support/sql_capture.rs"]
mod sql_capture;
use sql_capture::{ObservedSql, SqlCapture};
use std::sync::Arc;
use tracing_subscriber::prelude::*;

/// The run drain does not own the detached observer. Its completion counter is
/// published only after the production worker has finished all of its SQL.
async fn wait_for_chat_observers(
    registry: Arc<astra_turn_core::pipeline_metrics::MetricsRegistry>,
    expected_observers: u64,
) {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let metrics = registry.render_prometheus();
            let mut completed = 0;
            let mut scheduled = 0;
            for line in metrics.lines().filter(|line| {
                line.starts_with("astra_turn_observer_runs_total{")
                    || line.starts_with("astra_turn_observer_dispatches_total{")
            }) {
                let (series, value) = line.rsplit_once(' ').unwrap();
                let value: u64 = value.parse().unwrap();
                if value == 0 {
                    continue;
                }
                if series.starts_with("astra_turn_observer_runs_total{") {
                    assert_eq!(
                        series,
                        "astra_turn_observer_runs_total{mode=\"async\",outcome=\"success\"}",
                        "authorized SQL budget requires successful observation, not skipped or failed work: {line}"
                    );
                    completed += value;
                } else {
                    assert_eq!(
                        series,
                        "astra_turn_observer_dispatches_total{mode=\"async\",outcome=\"scheduled\"}",
                        "authorized SQL budget requires scheduled observation: {line}"
                    );
                    scheduled += value;
                }
            }
            assert!(
                scheduled <= expected_observers,
                "unexpected extra scheduled observer"
            );
            assert!(completed <= expected_observers, "unexpected extra observer");
            if scheduled == expected_observers && completed == expected_observers {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("each chat must finish its detached observer before ending SQL capture");
}

fn observer_metrics(
    scheduled: u64,
    successes: u64,
) -> Arc<astra_turn_core::pipeline_metrics::MetricsRegistry> {
    let registry = Arc::new(astra_turn_core::pipeline_metrics::MetricsRegistry::new());
    registry.register_counter("astra_turn_observer_dispatches_total", "observer test");
    registry.register_counter("astra_turn_observer_runs_total", "observer test");
    registry.increment_counter(
        "astra_turn_observer_dispatches_total",
        &[("mode", "async"), ("outcome", "scheduled")],
        scheduled,
    );
    registry.increment_counter(
        "astra_turn_observer_runs_total",
        &[("mode", "async"), ("outcome", "success")],
        successes,
    );
    registry
}

#[tokio::test]
async fn sql_budget_requires_the_expected_successful_observations() {
    wait_for_chat_observers(observer_metrics(2, 2), 2).await;
}

#[tokio::test]
async fn sql_budget_rejects_extra_scheduled_but_pending_observer() {
    let result = tokio::spawn(wait_for_chat_observers(observer_metrics(2, 1), 1)).await;
    assert!(
        result.is_err_and(|error| error.is_panic()),
        "the first success must not end capture while a duplicate scheduled observer can still issue SQL"
    );
}

#[tokio::test]
async fn sql_budget_rejects_skipped_failed_or_dropped_observations() {
    for (metric, outcome) in [
        ("astra_turn_observer_runs_total", "not_configured"),
        ("astra_turn_observer_runs_total", "access_disabled"),
        ("astra_turn_observer_runs_total", "empty"),
        ("astra_turn_observer_runs_total", "error"),
        ("astra_turn_observer_dispatches_total", "capacity_full"),
        ("astra_turn_observer_dispatches_total", "skipped_ineligible"),
    ] {
        for successes in [0, 1] {
            let registry = observer_metrics(1, successes);
            registry.increment_counter(metric, &[("mode", "async"), ("outcome", outcome)], 1);
            let result = tokio::spawn(wait_for_chat_observers(registry, 1)).await;
            assert!(
                result.is_err_and(|error| error.is_panic()),
                "{outcome} must fail the authorized probe, including with {successes} successful observations"
            );
        }
    }
}

/// Measure request SQL on an initialized pool, not timing-dependent SQLx
/// connection setup. Every statement after this boundary still counts.
async fn prime_chat_pool(ctx: &MatrixE2eCtx) {
    let pool = ctx.shared_pool.get();
    // This serial probe needs only a small warm reserve, not the deployment's
    // full connection limit. Additional connections opened during a request
    // remain visible to the raw SQL budget.
    let reserve = pool.options().get_max_connections().min(4);
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        let mut connections = Vec::new();
        for _ in 0..reserve {
            connections.push(pool.acquire().await.unwrap());
        }
        drop(connections);
        while pool.num_idle() < reserve as usize {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("initialize and return the chat-pool reserve before SQL capture");
}

// This ordinary-chat probe owns sequential opening/terminal transactions.
// If a scenario introduces overlapping transactions, report the ambiguity
// instead of attributing concurrent connection events to the wrong owner.
fn transaction_windows(samples: &[ObservedSql]) -> Value {
    let mut active = None;
    let mut windows = Vec::new();
    for (index, sample) in samples.iter().enumerate() {
        let started_at = sample.finished_at - sample.elapsed;
        if sample.sql == "BEGIN" {
            if active.is_some() {
                return json!({"overlapping_transactions":true});
            }
            active = Some((index, started_at, None));
        }
        if let Some((_, _, ref mut lock_start)) = active
            && lock_start.is_none()
            && sample.sql.contains("FOR UPDATE")
        {
            // Includes waiting to acquire the first lock, therefore an
            // upper bound on holding that transaction's first lock.
            *lock_start = Some(started_at);
        }
        if matches!(sample.sql.as_str(), "COMMIT" | "ROLLBACK") {
            let Some((first, tx_start, lock_start)) = active.take() else {
                return json!({"unmatched_transaction_boundary":true});
            };
            let sql_ms = samples[first..=index]
                .iter()
                .map(|sample| sample.elapsed.as_secs_f64() * 1000.0)
                .sum::<f64>();
            let total_ms = sample.finished_at.duration_since(tx_start).as_secs_f64() * 1000.0;
            windows.push(json!({
                "statement_count": index - first + 1,
                "transaction_ms": total_ms,
                "sql_ms": sql_ms,
                "between_statements_ms": (total_ms - sql_ms).max(0.0),
                "lock_wait_and_hold_upper_bound_ms": lock_start.map(|start| sample.finished_at.duration_since(start).as_secs_f64() * 1000.0),
            }));
        }
    }
    json!({"windows":windows,"open_transaction":active.is_some()})
}

const CONTROL_OBSERVATION_SQL: &str = "SELECT requested.ordinal, run_id, session_id, status, waiting_for, parent_run_id, ancestor_path, run_generation, last_event_idx, last_guidance_event_idx, CAST(cancellation_requested_at IS NOT NULL AS SIGNED) AS cancellation_requested, CAST(owner_pod_id IS NOT NULL AND owner_lease_expires_at IS NOT NULL AND owner_lease_expires_at >= NOW(6) AS SIGNED) AS owner_lease_live FROM (VALUES ROW(0,?,?)) requested(ordinal, requested_user_id, requested_run_id) LEFT JOIN agent_runs ON user_id = requested_user_id AND run_id = requested_run_id AND run_id IN (?)";

// The real shared control reader batches concurrently active Runs. Match its
// exact statement for 1..=8 keys, including ordinal and candidate-IN cardinality,
// rather than classifying any SELECT against agent_runs as periodic work.
fn is_control_observation_sql(sql: &str) -> bool {
    if !sql.starts_with("SELECT requested.ordinal, run_id,") {
        return false;
    }
    (1..=8).any(|slots| {
        let rows = (0..slots)
            .map(|i| format!("ROW({i},?,?)"))
            .collect::<Vec<_>>()
            .join(",");
        let candidates = vec!["?"; slots].join(",");
        sql == CONTROL_OBSERVATION_SQL
            .replace("FROM (VALUES ROW(0,?,?))", &format!("FROM (VALUES {rows})"))
            .replace("run_id IN (?)", &format!("run_id IN ({candidates})"))
    })
}

#[test]
fn batched_control_accounting_requires_the_exact_eight_session_contract() {
    assert!(is_control_observation_sql(CONTROL_OBSERVATION_SQL));
    let batch = CONTROL_OBSERVATION_SQL
        .replace("ROW(0,?,?)", "ROW(0,?,?),ROW(1,?,?)")
        .replace("run_id IN (?)", "run_id IN (?,?)");
    assert!(is_control_observation_sql(&batch));
    assert!(!is_control_observation_sql(
        &batch.replace("IN (?,?)", "IN (?)")
    ));
    assert!(!is_control_observation_sql(&format!(
        "{batch} UNION ALL SELECT 1"
    )));
    assert!(!is_control_observation_sql(&batch.replace(
        "last_event_idx, last_guidance_event_idx,",
        "last_event_idx,"
    )));
}

// The production watcher cannot issue another durable control read sooner
// than this interval, regardless of how slowly the provider or CI runs.
const CONTROL_WATCH_INTERVAL: std::time::Duration = std::time::Duration::from_secs(2);

// The account/session snapshot is cached for 30 seconds. A slow fixture can
// cross that boundary independently of readonly tool rounds. Attribute only
// this exact query, at most once per request, while retaining the raw total.
const AUTHENTICATION_SNAPSHOT_SQL: &str = "SELECT u.user_id, u.username, u.email, u.display_name, u.is_active, CAST(UNIX_TIMESTAMP(s.session_expires_at) AS SIGNED) AS session_expires_at_unix, m.provider_id AS memoria_provider_id, m.external_subject AS memoria_subject FROM (SELECT MAX(expires_at) AS session_expires_at FROM auth_refresh_tokens WHERE session_id = ? AND user_id = ? AND is_revoked = 0 AND expires_at > NOW()) s LEFT JOIN auth_users u ON u.user_id = ? LEFT JOIN (SELECT astra_user_id, provider_id, external_subject FROM auth_external_identities WHERE astra_user_id = ? AND provider_id LIKE 'memoria:%' ORDER BY CASE WHEN provider_id = ? THEN 0 ELSE 1 END, updated_at DESC, provider_id ASC LIMIT 1) m ON m.astra_user_id = u.user_id";

fn authentication_snapshot_count(statements: &[String]) -> usize {
    let count = statements
        .iter()
        .filter(|sql| sql.as_str() == AUTHENTICATION_SNAPSHOT_SQL)
        .count();
    assert!(
        count <= 1,
        "a request must not repeat its authentication snapshot"
    );
    count
}

fn answer(message: Value, reason: &str) -> ProviderResponse {
    ProviderResponse::OpenAi(json!({
        "choices": [{"index": 0, "message": message, "finish_reason": reason}],
        "usage": {"prompt_tokens_details":{"cached_tokens":0,"cache_write_tokens":0},"prompt_tokens": 42, "completion_tokens": 7, "total_tokens": 49}
    }))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires MatrixOne DB: run with ASTRA_TEST_DB_IT=1"]
async fn unavailable_sessions_reject_both_chat_entrypoints_before_execution() {
    let b = bootstrap().await;
    let model = format!("mock-{}", b.ctx.suffix);
    b.ctx
        .install_native_provider(
            &b.auth_header,
            vec![ProviderScript::new(
                "no provider request is admitted",
                move |request| request.body["model"] == model,
                Vec::new(),
            )],
        )
        .await;
    let missing = uuid::Uuid::new_v4().to_string();
    let foreign = uuid::Uuid::new_v4().to_string();
    let closed = uuid::Uuid::new_v4().to_string();
    let deleting = uuid::Uuid::new_v4().to_string();
    for (session, owner, status) in [
        (&foreign, "unrelated-owner", "active"),
        (&closed, b.ctx.user_id.as_str(), "closed"),
        (&deleting, b.ctx.user_id.as_str(), "deleting"),
    ] {
        sqlx::query("INSERT INTO agent_sessions (session_id, user_id, status) VALUES (?, ?, ?)")
            .bind(session)
            .bind(owner)
            .bind(status)
            .execute(&b.ctx.pool)
            .await
            .unwrap();
    }
    for session in [&missing, &foreign, &closed, &deleting] {
        let payload = json!({"message":"must not execute", "session_id":session,
            "model_selection":seeded_model_selection(&b.ctx)});
        let (status, error) =
            post_json(&b.ctx.app, "/chat", Some(&b.auth_header), payload.clone()).await;
        assert_eq!(status, axum::http::StatusCode::NOT_FOUND, "{error}");
        assert_eq!(error["error_code"], "session_unavailable", "{error}");
        assert_eq!(error["metadata"]["admission_state"], "rejected", "{error}");
        let request = axum::http::Request::builder()
            .method("POST")
            .uri("/chat/stream")
            .header("authorization", &b.auth_header)
            .header("content-type", "application/json")
            .body(axum::body::Body::from(payload.to_string()))
            .unwrap();
        let (_, body) = collect_full_sse_stream(&b.ctx.app, request, 5).await;
        let events = parse_sse_events(&body);
        let error = events
            .iter()
            .find(|event| event["type"] == "error")
            .expect(&body);
        assert_eq!(error["error_code"], "session_unavailable", "{body}");
        assert_eq!(error["metadata"]["admission_state"], "rejected", "{body}");
        assert!(
            !events.iter().any(|event| event["type"] == "run_started"),
            "{body}"
        );
    }
    assert!(b.ctx.native_provider_requests().await.is_empty());
    let runs: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM agent_runs WHERE user_id = ?")
        .bind(&b.ctx.user_id)
        .fetch_one(&b.ctx.pool)
        .await
        .unwrap();
    assert_eq!(
        runs, 0,
        "rejection must not create an executable or failed Run"
    );
    assert!(
        b.ctx
            .app_state
            .drain_background_runs(std::time::Duration::from_secs(5))
            .await
    );
    b.ctx.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires MatrixOne DB: run with ASTRA_TEST_DB_IT=1"]
async fn attached_chat_checks_expected_head_and_returns_its_committed_successor() {
    use astra_turn_core::chat_turn_edge_profile::{
        EDGE_PROFILE_KEY_RUNTIME_RECONCILIATION_TURN, EDGE_PROFILE_KEY_RUNTIME_REQUIRED_TEXTS,
        RUNTIME_RECONCILIATION_USER_ENVELOPE,
    };

    let b = bootstrap().await;
    let model = format!("mock-{}", b.ctx.suffix);
    let responses = ["first", "second", "third", "first update", "second update"].map(|text| ProviderResponse::Stream {
        content_type: "text/event-stream",
        chunks: vec![format!("data: {}\n\n", json!({
            "id":text, "object":"chat.completion.chunk", "model":model,
            "choices":[{"index":0,"delta":{"role":"assistant","content":text},"finish_reason":"stop"}],
            "usage":{"prompt_tokens":42,"completion_tokens":7,"total_tokens":49}
        })).into_bytes(), b"data: [DONE]\n\n".to_vec()],
        release_before_chunk: None,
    });
    b.ctx
        .install_native_provider(
            &b.auth_header,
            vec![ProviderScript::new(
                "attached prompt",
                move |request| request.body["model"] == model && request.body["stream"] == true,
                Vec::from(responses),
            )],
        )
        .await;
    let (ctx, auth) = (&b.ctx, &b.auth_header);
    let chat = |cursor: Option<Value>, update: Option<&'static str>| async move {
        let mut payload = json!({"message":"continue", "session_id":ctx.session_id,
            "model_selection":seeded_model_selection(ctx)});
        if let Some(cursor) = cursor {
            payload["attached_session_cursor"] = cursor;
        }
        if let Some(update) = update {
            payload["message"] = json!(RUNTIME_RECONCILIATION_USER_ENVELOPE);
            payload["context"] = json!({"edge_profile": {
                (EDGE_PROFILE_KEY_RUNTIME_RECONCILIATION_TURN): true,
                (EDGE_PROFILE_KEY_RUNTIME_REQUIRED_TEXTS): [update],
            }});
        }
        let request = axum::http::Request::builder()
            .method("POST")
            .uri("/chat/stream")
            .header("authorization", auth)
            .header("content-type", "application/json")
            .body(axum::body::Body::from(payload.to_string()))
            .unwrap();
        let (_, body) = collect_full_sse_stream(&ctx.app, request, 30).await;
        parse_sse_events(&body)
    };
    let committed = |events: Vec<Value>| {
        let terminal = events
            .iter()
            .find(|e| e["type"] == "run_finished")
            .expect("root terminal");
        assert_eq!(terminal["status"], "completed", "{events:?}");
        let cursor = terminal["canonical_context_cursor"].clone();
        assert!(cursor["conversation_seq"].as_u64().is_some(), "{terminal}");
        cursor
    };
    let empty = astra_turn_core::active_conversation::ActiveConversation::empty(
        &ctx.user_id,
        &ctx.session_id,
    )
    .unwrap();
    let sessions_before: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM agent_sessions WHERE user_id = ?")
            .bind(&ctx.user_id)
            .fetch_one(&ctx.pool)
            .await
            .unwrap();
    let (status, error) = post_json(
        &ctx.app,
        "/chat",
        Some(auth),
        json!({
            "message":"continue",
            "model_selection":seeded_model_selection(ctx),
            "attached_session_cursor":empty.cursor(),
        }),
    )
    .await;
    assert_eq!(status, axum::http::StatusCode::FORBIDDEN, "{error}");
    assert_eq!(error["error_code"], "session_attachment_mismatch");
    assert_eq!(error["metadata"]["admission_state"], "rejected");
    let sessions_after: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM agent_sessions WHERE user_id = ?")
            .bind(&ctx.user_id)
            .fetch_one(&ctx.pool)
            .await
            .unwrap();
    assert_eq!(
        sessions_after, sessions_before,
        "an invalid attachment cannot create a Session"
    );
    let missing = chat(Some(json!(empty.cursor())), None).await;
    assert!(
        missing
            .iter()
            .any(|e| e["error_code"] == "session_context_needs_repair"
                && e["metadata"]["admission_state"] == "rejected"),
        "{missing:?}"
    );
    assert!(!missing.iter().any(|e| e["type"] == "run_started"));
    let first = committed(chat(None, None).await);
    let second = committed(chat(Some(first.clone()), None).await);
    assert!(second["conversation_seq"].as_u64() > first["conversation_seq"].as_u64());
    let stale = chat(Some(first), None).await;
    assert!(
        stale
            .iter()
            .any(|e| e["error_code"] == "session_continuation_stale"
                && e["metadata"]["admission_state"] == "rejected"
                && e["metadata"]["current_cursor"] == second),
        "{stale:?}"
    );
    assert!(!stale.iter().any(|e| e["type"] == "run_started"));
    let mut foreign = second.clone();
    foreign["owner_id"] = json!("foreign");
    let rejected = chat(Some(foreign), None).await;
    assert!(
        rejected
            .iter()
            .any(|e| e["error_code"] == "session_attachment_mismatch"),
        "{rejected:?}"
    );
    let (status, cancelled) = post_json(
        &ctx.app,
        &format!("/sessions/{}/cancel", ctx.session_id),
        Some(auth),
        json!({}),
    )
    .await;
    assert_eq!(status, axum::http::StatusCode::OK, "{cancelled}");
    assert_eq!(cancelled["status"], "cancelled");
    assert_eq!(cancelled["execution_settled"], true);

    let inactive = chat(Some(second.clone()), None).await;
    assert!(
        inactive
            .iter()
            .any(|event| event["error_code"] == "session_resume_required"
                && event["metadata"]["admission_state"] == "rejected"),
        "{inactive:?}"
    );
    assert!(!inactive.iter().any(|event| event["type"] == "session_info"));

    let (status, resumed) = post_json(
        &ctx.app,
        &format!("/sessions/{}/resume?continuation_only=true", ctx.session_id),
        Some(auth),
        json!({}),
    )
    .await;
    assert_eq!(status, axum::http::StatusCode::OK, "{resumed}");
    let resumed_cursor = resumed["resume_bundle"]["cursor"].clone();
    assert_eq!(resumed_cursor, second);
    let third = committed(chat(Some(resumed_cursor), None).await);
    assert!(third["conversation_seq"].as_u64() > second["conversation_seq"].as_u64());

    let updates = ["background job one finished", "background job two finished"];
    let mut cursor = third;
    for update in updates {
        cursor = committed(chat(Some(cursor), Some(update)).await);
    }
    let (status, resumed) = post_json(
        &ctx.app,
        &format!("/sessions/{}/resume?continuation_only=true", ctx.session_id),
        Some(auth),
        json!({}),
    )
    .await;
    assert_eq!(status, axum::http::StatusCode::OK, "{resumed}");
    assert_eq!(resumed["resume_bundle"]["cursor"], cursor);
    let messages = resumed["resume_bundle"]["conversation_messages"]
        .as_array()
        .unwrap();
    assert_eq!(
        messages
            .iter()
            .filter(|message| astra_turn_types::is_human_user_message(message))
            .map(|message| message["content"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["continue", "continue", "continue"],
    );
    for response in ["first update", "second update"] {
        assert!(
            messages.iter().any(|message| {
                message["role"] == "assistant" && message["content"] == response
            })
        );
    }
    let (status, transcript) = get_json(
        &ctx.app,
        &format!("/sessions/{}/transcript?scope=conversation", ctx.session_id),
        Some(auth),
        &[],
    )
    .await;
    assert_eq!(status, axum::http::StatusCode::OK, "{transcript}");
    assert!(transcript["items"].as_array().unwrap().iter().all(|item| {
        item["content"] != RUNTIME_RECONCILIATION_USER_ENVELOPE
            && (item["kind"] != "opening" || item["content"] != "")
    }));
    let requests = ctx.native_provider_requests().await;
    assert_eq!(requests.len(), 5);
    for ((request, update), previous_answer) in requests[3..]
        .iter()
        .zip(updates)
        .zip(["third", "first update"])
    {
        let messages = request.body["messages"].as_array().unwrap();
        let previous = messages.iter().rposition(|message| {
            message["role"] == "assistant" && message["content"] == previous_answer
        });
        let notification = messages
            .iter()
            .rposition(|message| message["content"].to_string().contains(update));
        assert!(
            previous
                .zip(notification)
                .is_some_and(|(previous, notification)| previous < notification),
            "the update follows the preceding exchange: {messages:?}"
        );
        assert!(
            messages
                .iter()
                .all(|message| message["content"] != RUNTIME_RECONCILIATION_USER_ENVELOPE)
        );
    }

    // Break the stored content without changing the admitted head identity.
    sqlx::query("UPDATE conversation_manifest_nodes SET content_json = '[]' WHERE owner_user_id = ? AND session_id = ?")
        .bind(&ctx.user_id)
        .bind(&ctx.session_id)
        .execute(&ctx.pool)
        .await
        .unwrap();
    let repair = chat(Some(cursor), None).await;
    let opening = repair
        .iter()
        .find(|e| e["type"] == "session_info")
        .expect("the admitted Run is identified");
    let terminal = repair
        .iter()
        .find(|e| e["type"] == "run_finished")
        .expect("the failed Run replays its terminal");
    assert_eq!(terminal["status"], "failed", "{repair:?}");
    assert_eq!(
        terminal["error_code"], "session_context_needs_repair",
        "{repair:?}"
    );
    assert_eq!(terminal["run_id"], opening["run_id"], "{repair:?}");
    assert!(terminal["owner_generation"].is_u64(), "{repair:?}");
    assert!(
        repair.iter().any(|event| event["type"] == "run_error"
            && event["error_code"] == "session_context_needs_repair"),
        "{repair:?}"
    );
    assert_eq!(ctx.native_provider_requests().await.len(), 5);
    let runs: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM agent_runs WHERE user_id = ?")
        .bind(&b.ctx.user_id)
        .fetch_one(&b.ctx.pool)
        .await
        .unwrap();
    assert_eq!(
        runs, 6,
        "only the five successful Runs and the admitted repair failure are durable"
    );
    b.ctx.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires MatrixOne DB: run with ASTRA_TEST_DB_IT=1"]
async fn ordinary_chat_releases_session_locks_before_waiting_for_the_provider() {
    use tokio::sync::Notify;
    let b = bootstrap().await;
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let signal = entered.clone();
    let model = format!("mock-{}", b.ctx.suffix);
    let response = format!("data: {}\n\n", json!({
        "id":"held-provider", "object":"chat.completion.chunk", "model":model,
        "choices":[{"index":0,"delta":{"role":"assistant","content":"Locks were released."},"finish_reason":"stop"}],
        "usage":{"prompt_tokens_details":{"cached_tokens":0,"cache_write_tokens":0},"prompt_tokens":42,"completion_tokens":7,"total_tokens":49}
    })).into_bytes();
    b.ctx
        .install_native_provider(
            &b.auth_header,
            vec![ProviderScript::new(
                "provider wait after committed opening",
                move |request| {
                    let matches = request.body["model"] == model && request.body["stream"] == true;
                    if matches {
                        signal.notify_one();
                    }
                    matches
                },
                vec![ProviderResponse::Stream {
                    content_type: "text/event-stream",
                    chunks: vec![response, b"data: [DONE]\n\n".to_vec()],
                    release_before_chunk: Some((0, release.clone())),
                }],
            )],
        )
        .await;
    let request = axum::http::Request::builder()
        .method("POST")
        .uri("/chat/stream")
        .header("authorization", &b.auth_header)
        .header("content-type", "application/json")
        .body(axum::body::Body::from(
            json!({"message":"hi", "session_id":b.ctx.session_id,
            "model_selection":seeded_model_selection(&b.ctx)})
            .to_string(),
        ))
        .unwrap();
    let app = b.ctx.app.clone();
    let chat = tokio::spawn(async move { collect_full_sse_stream(&app, request, 30).await });
    tokio::time::timeout(std::time::Duration::from_secs(5), entered.notified())
        .await
        .unwrap();
    // An independent connection must be able to lock both admission owners
    // while the provider response is deliberately blocked. Close on drop also
    // makes a failed timeout unable to return a busy connection to the pool.
    let mut connection = b.ctx.pool.acquire().await.unwrap();
    connection.close_on_drop();
    let available = tokio::time::timeout(std::time::Duration::from_secs(2), sqlx::query(
        "SELECT session.status FROM agent_session_lifecycle_fences fence
         JOIN agent_sessions session ON session.user_id = fence.user_id AND session.session_id = fence.session_id
         WHERE fence.user_id = ? AND fence.session_id = ? FOR UPDATE",
    ).bind(&b.ctx.user_id).bind(&b.ctx.session_id).fetch_one(&mut *connection)).await;
    drop(connection);
    release.notify_one();
    let (status, body) = chat.await.unwrap();
    assert!(
        available.is_ok(),
        "a Session transaction spanned the provider wait"
    );
    available.unwrap().unwrap();
    assert_eq!(status, axum::http::StatusCode::OK, "{body}");
    assert!(
        parse_sse_events(&body)
            .iter()
            .any(|event| event["type"] == "run_finished" && event["status"] == "completed"),
        "{body}"
    );
    assert!(body.contains("Locks were released."), "{body}");
    assert!(
        b.ctx
            .app_state
            .drain_background_runs(std::time::Duration::from_secs(5))
            .await
    );
    b.ctx.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated MatrixOne: ASTRA_TEST_DB_IT=1"]
async fn applied_guidance_after_memory_observes_only_the_corrected_turn() {
    assert_guided_observation(
        "I prefer Python.",
        "Actually I prefer Rust, not Python.",
        "Understood, I will use the new preference.",
        Some("first-recall"),
        None,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated MatrixOne: ASTRA_TEST_DB_IT=1"]
async fn additive_guidance_preserves_the_opening_preference() {
    assert_guided_observation(
        "I prefer Rust; implement the task.",
        "Use two workers.",
        "OK, using two workers.",
        None,
        Some("I prefer Rust; implement the task.\n\nUse two workers."),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated MatrixOne: ASTRA_TEST_DB_IT=1"]
async fn corrected_preference_reaches_observer_with_its_original_context() {
    assert_guided_observation(
        "I prefer Python.",
        "Actually, use Rust instead.",
        "Understood.",
        None,
        Some("I prefer Python.\n\nActually, use Rust instead."),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated MatrixOne: ASTRA_TEST_DB_IT=1"]
async fn guidance_answering_an_ordinary_tool_result_requires_standalone_extraction() {
    assert_guided_observation(
        "I prefer Bash. Look up an alternative tool for recalling facts.",
        "Actually, use that tool instead.",
        "Understood.",
        Some("discover-memory"),
        None,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated MatrixOne: ASTRA_TEST_DB_IT=1"]
async fn long_additive_guidance_preserves_both_complete_inputs() {
    let opening = "Document the project requirements. "
        .repeat(9)
        .trim_end()
        .to_owned();
    const CORRECTION: &str = concat!(
        "Correction: use Python as the project language. Keep the requirements, ",
        "the deployment schedule and the team handoff in the release notes. ",
        "Keep this correction with the original request so the next session ",
        "can recover the full context."
    );
    let correction = concat!(
        "Record each verified implementation decision. ",
        "Document its owner and date. "
    );
    let guidance = format!("{CORRECTION} {}", correction.repeat(6))
        .trim_end()
        .to_owned();
    assert!(guidance.chars().count() > 500);
    let expected = format!("{opening}\n\n{guidance}");
    assert!(expected.chars().count() > 500);
    assert_guided_observation(&opening, &guidance, "Understood.", None, Some(&expected)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated MatrixOne: ASTRA_TEST_DB_IT=1"]
async fn standalone_guidance_after_an_ordinary_tool_reaches_extraction() {
    let correction = "Actually I prefer Rust; use Rust for this project.";
    assert_guided_observation(
        "Read the tool catalog.",
        correction,
        "Understood.",
        Some("discover-memory"),
        None,
    )
    .await;
}

async fn assert_guided_observation(
    opening: &str,
    guidance: &str,
    final_answer: &str,
    result_id: Option<&'static str>,
    expected_input: Option<&str>,
) {
    use tokio::sync::Notify;
    let b = bootstrap().await;
    let entered = Arc::new(Notify::new());
    let signal = entered.clone();
    let release = Arc::new(Notify::new());
    let call = |id, name, args: Value| {
        answer(
            json!({"role":"assistant","content":"","tool_calls":[{
                "id":id, "type":"function", "function":{"name":name, "arguments":args.to_string()}
            }]}),
            "tool_calls",
        )
    };
    // Hold inference until the public guidance request commits.
    let seen_result = move |body: &Value| {
        body["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["role"] == "tool" && result_id.is_some_and(|id| m["tool_call_id"] == id))
    };
    let guidance_match = guidance.to_owned();
    let guided = |needle: &str, body: &Value| {
        body["messages"].as_array().unwrap().iter().any(|m| {
            m["role"] == "user"
                && m["content"]
                    .as_str()
                    .is_some_and(|text| text.contains(needle))
        })
    };
    let discovery = call(
        "discover-memory",
        "tool_search",
        json!({"query":"select:memory"}),
    );
    let recall = call(
        "first-recall",
        "invoke_tool",
        json!({
            "name":"memory", "arguments":{"action":"recall","query":"language preference"}
        }),
    );
    let original_response = json!({"choices":[{
        "index":0, "delta":{"content":"Original answer."}, "finish_reason":"stop"
    }]});
    let mut scripts = Vec::new();
    if result_id.is_some() {
        let guidance_match = guidance_match.clone();
        scripts.push(ProviderScript::new(
            "produce the preceding tool result",
            move |r| {
                r.body["stream"] == true
                    && !seen_result(&r.body)
                    && !guided(&guidance_match, &r.body)
            },
            if result_id == Some("first-recall") {
                vec![discovery, recall]
            } else {
                vec![discovery]
            },
        ));
    }
    let wait_guidance = guidance_match.clone();
    scripts.extend([
        ProviderScript::new(
            "await user guidance",
            move |r| {
                let matches = r.body["stream"] == true
                    && (result_id.is_none() || seen_result(&r.body))
                    && !guided(&wait_guidance, &r.body);
                if matches {
                    signal.notify_one();
                }
                matches
            },
            vec![ProviderResponse::Stream {
                content_type: "text/event-stream",
                chunks: vec![
                    format!("data: {original_response}\n\n").into_bytes(),
                    b"data: [DONE]\n\n".to_vec(),
                ],
                release_before_chunk: Some((0, release.clone())),
            }],
        ),
        ProviderScript::new(
            "answer acknowledged guidance",
            move |r| r.body["stream"] == true && guided(&guidance_match, &r.body),
            vec![answer(
                json!({"role":"assistant","content":final_answer}),
                "stop",
            )],
        ),
    ]);
    b.ctx.install_native_provider(&b.auth_header, scripts).await;
    let request = axum::http::Request::post("/chat/stream")
        .header("authorization", &b.auth_header)
        .header("content-type", "application/json")
        .body(axum::body::Body::from(
            json!({"message":opening, "session_id": b.ctx.session_id,
               "model_selection":seeded_model_selection(&b.ctx)})
            .to_string(),
        ))
        .unwrap();
    let app = b.ctx.app.clone();
    let chat = tokio::spawn(async move { collect_full_sse_stream(&app, request, 30).await });
    tokio::time::timeout(std::time::Duration::from_secs(10), entered.notified())
        .await
        .expect("provider reached the controlled guidance boundary");
    if let Some(id) = result_id {
        let provider_requests = b.ctx.native_provider_requests().await;
        let result = provider_requests
            .iter()
            .filter_map(|r| r.body["messages"].as_array())
            .flatten()
            .find(|m| m["role"] == "tool" && m["tool_call_id"] == id)
            .unwrap();
        assert!(
            result["content"]
                .to_string()
                .contains(if id == "first-recall" {
                    "Private recall result"
                } else {
                    "memory"
                }),
            "preceding tool result did not reach the model: {}",
            result["content"]
        );
    }
    let run_id: String = sqlx::query_scalar("SELECT run_id FROM agent_runs WHERE user_id = ? AND session_id = ? AND parent_run_id IS NULL")
        .bind(&b.ctx.user_id).bind(&b.ctx.session_id).fetch_one(&b.ctx.pool).await.unwrap();
    let (status, receipt) = post_json(&b.ctx.app,&format!("/chat/runs/{run_id}/intents"),Some(&b.auth_header),
        json!({"intent_id":"correct-preference","delivery":"guide_current_run","input":{"content":guidance}})).await;
    assert!(status.is_success(), "{receipt}");
    release.notify_one();
    let (status, body) = chat.await.unwrap();
    assert!(
        status.is_success() && body.contains(final_answer),
        "guided run did not finish: {body}"
    );
    wait_for_chat_observers(b.ctx.app_state.metrics_registry(), 1).await;
    let observations = b.ctx.memoria.observations.lock().await;
    assert_eq!(observations.len(), 1);
    let (path, messages) = match expected_input {
        Some(expected) => (
            if expected.chars().count() > 500 {
                "/v1/observe/complete"
            } else {
                "/v1/observe"
            },
            json!([{"role":"user","content":expected},{"role":"assistant","content":final_answer}]),
        ),
        None => (
            "/v1/observe/standalone",
            json!([{"role":"user","content":guidance}]),
        ),
    };
    assert_eq!(observations[0]["fixture_observe_route"], path);
    assert_eq!(observations[0]["messages"], messages);
    drop(observations);
    b.ctx.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated MatrixOne: ASTRA_TEST_DB_IT=1"]
async fn long_exchange_preserves_the_complete_public_answer() {
    let b = bootstrap().await;
    let preference = format!(
        "Choose a programming language for this project. {}",
        "Include supporting documentation. ".repeat(18)
    )
    .trim_end()
    .to_owned();
    assert!(preference.chars().count() > 500);
    let long_answer = format!("The project will use Rust. {}", "界".repeat(501));
    b.ctx
        .install_native_provider(
            &b.auth_header,
            vec![ProviderScript::new(
                "answer user preference",
                |r| r.body["stream"] == true,
                vec![answer(
                    json!({"role":"assistant","content":long_answer}),
                    "stop",
                )],
            )],
        )
        .await;
    let request = axum::http::Request::post("/chat/stream")
        .header("authorization", &b.auth_header)
        .header("content-type", "application/json")
        .body(axum::body::Body::from(
            json!({"message":preference,"session_id": b.ctx.session_id,
            "model_selection":seeded_model_selection(&b.ctx)})
            .to_string(),
        ))
        .unwrap();
    let (status, body) = collect_full_sse_stream(&b.ctx.app, request, 30).await;
    assert!(status.is_success() && body.contains(&long_answer));
    wait_for_chat_observers(b.ctx.app_state.metrics_registry(), 1).await;
    let observations = b.ctx.memoria.observations.lock().await;
    assert_eq!(observations.len(), 1);
    assert_eq!(
        observations[0]["fixture_observe_route"],
        "/v1/observe/complete"
    );
    assert_eq!(
        observations[0]["messages"],
        json!([
            {"role":"user","content":preference},
            {"role":"assistant","content":long_answer}
        ])
    );
    drop(observations);
    b.ctx.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated MatrixOne: ASTRA_TEST_DB_IT=1"]
async fn ordinary_chat_and_readonly_rounds_have_bounded_total_sql() {
    assert_readonly_scenario_budgets(&[
        ("ordinary", 0, false, false, false, false),
        ("discovery", 1, false, false, false, false),
        ("discovery", 3, false, false, false, false),
        ("agent_list", 1, false, false, false, false),
        ("agent_list", 3, false, false, false, false),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated MatrixOne: ASTRA_TEST_DB_IT=1"]
async fn warm_chat_and_readonly_rounds_have_bounded_total_sql() {
    assert_readonly_scenario_budgets(&[
        ("ordinary", 0, true, false, false, true),
        ("agent_list", 3, true, false, false, true),
        ("ordinary", 0, true, false, true, true),
        ("agent_list", 3, true, false, true, true),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated MatrixOne: ASTRA_TEST_DB_IT=1"]
async fn held_chat_and_readonly_rounds_have_bounded_total_sql() {
    assert_readonly_scenario_budgets(&[
        ("ordinary", 0, false, true, false, false),
        ("agent_list", 3, false, true, false, false),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated MatrixOne: ASTRA_TEST_DB_IT=1"]
async fn warm_held_chat_and_readonly_rounds_have_bounded_total_sql() {
    assert_readonly_scenario_budgets(&[
        ("ordinary", 0, true, true, false, true),
        ("agent_list", 3, true, true, false, true),
        ("agent_list", 3, true, true, true, true),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated MatrixOne: ASTRA_TEST_DB_IT=1"]
async fn cold_action_chat_and_readonly_rounds_have_bounded_total_sql() {
    assert_readonly_scenario_budgets(&[
        ("ordinary", 0, false, false, false, false),
        ("agent_list", 3, false, false, false, false),
        ("ordinary", 0, false, false, true, false),
        ("agent_list", 3, false, false, true, false),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated MatrixOne: ASTRA_TEST_DB_IT=1"]
async fn detached_cursor_chat_and_readonly_rounds_have_bounded_total_sql() {
    assert_readonly_scenario_budgets(&[
        ("ordinary", 0, true, false, false, false),
        ("ordinary", 0, true, false, true, false),
    ])
    .await;
}

// Keep each group with its matching control and within the per-test CI timeout.
async fn assert_readonly_scenario_budgets(scenarios: &[(&str, usize, bool, bool, bool, bool)]) {
    const WARM_INPUT: &str = "Remember the first turn.";
    const WARM_REPLY: &str = "Warm context ready.";
    require_system_e2e_env();
    let capture = SqlCapture::default();
    tracing::subscriber::set_global_default(tracing_subscriber::registry().with(capture.clone()))
        .expect("this integration binary owns its SQL subscriber");

    let mut budgets = Vec::new();
    for &(scenario, readonly_rounds, warm_context, held_for_control, with_action, attach_cursor) in
        scenarios
    {
        let executes_agent = scenario == "agent_list";
        let tool_call_count = readonly_rounds + usize::from(executes_agent);
        let b = bootstrap().await;
        let model = format!("mock-{}", b.ctx.suffix);
        // Exercise the non-null deployment branch of the actual UNION query.
        sqlx::query(
            "UPDATE infra_llm_models SET max_completion_tokens = 1024 WHERE model_name = ?",
        )
        .bind(&model)
        .execute(&b.ctx.pool)
        .await
        .unwrap();
        let mut responses = (0..readonly_rounds)
            .map(|round| {
                answer(
                    json!({"role": "assistant", "content": "", "tool_calls": [{
                        "id": format!("discover-{round}"), "type": "function",
                        "function": if executes_agent {
                            json!({"name":"invoke_tool", "arguments":json!({"name":"agent","arguments":{"action":"list"}}).to_string()})
                        } else {
                            json!({"name":"tool_search", "arguments":"{\"query\":\"select:agent\"}"})
                        }
                    }]}),
                    "tool_calls",
                )
            })
            .collect::<Vec<_>>();
        if executes_agent {
            responses.insert(
                0,
                answer(
                    json!({"role":"assistant","content":"", "tool_calls":[{
                        "id":"select-agent", "type":"function",
                        "function":{"name":"tool_search","arguments":"{\"query\":\"select:agent\"}"}
                    }]}),
                    "tool_calls",
                ),
            );
        }
        responses.push(answer(
            json!({"role": "assistant", "content": "Discovery complete."}),
            "stop",
        ));
        if warm_context {
            responses.insert(
                0,
                answer(json!({"role":"assistant", "content":WARM_REPLY}), "stop"),
            );
        }
        let release = Arc::new(tokio::sync::Notify::new());
        if held_for_control {
            let measured_response = usize::from(warm_context);
            let ProviderResponse::OpenAi(first) = responses.remove(measured_response) else {
                panic!("controlled scenario starts with the ordinary provider response");
            };
            let mut delta = first["choices"][0]["message"].clone();
            if let Some(calls) = delta.get_mut("tool_calls").and_then(Value::as_array_mut) {
                for (index, call) in calls.iter_mut().enumerate() {
                    call["index"] = json!(index);
                }
            }
            let chunk = format!(
                "data: {}\n\n",
                json!({
                    "id":"control-observation", "object":"chat.completion.chunk", "model":model,
                    "choices":[{"index":0,"delta":delta,
                        "finish_reason":first["choices"][0]["finish_reason"]}],
                    "usage":first["usage"]
                })
            )
            .into_bytes();
            responses.insert(
                measured_response,
                ProviderResponse::Stream {
                    content_type: "text/event-stream",
                    chunks: vec![chunk, b"data: [DONE]\n\n".to_vec()],
                    release_before_chunk: Some((0, release.clone())),
                },
            );
        }
        b.ctx
            .install_native_provider(
                &b.auth_header,
                vec![ProviderScript::new(
                    "public ordinary conversation and readonly discovery",
                    move |request| request.body["model"] == model && request.body["stream"] == true,
                    responses,
                )],
            )
            .await;
        // Raw history can contain an imported row without a canonical head.
        // It stays visible to history readers, never an alternate prompt source.
        let imported = "Imported transcript is not canonical model context.";
        let mut hash = Sha256::new();
        hash.update(b"assistant\0");
        hash.update(imported.as_bytes());
        hash.update([0]);
        sqlx::query(
            "INSERT INTO session_transcript_items (session_id, item_seq, user_id, role, content, source_event_id, content_hash, created_at) VALUES (?, 1, ?, 'assistant', ?, 'imported-history', ?, NOW(6))",
        ).bind(&b.ctx.session_id).bind(&b.ctx.user_id).bind(imported)
            .bind(format!("{:x}", hash.finalize())).execute(&b.ctx.pool).await.unwrap();
        let attached_cursor = if warm_context {
            let warm_request = axum::http::Request::builder()
                .method("POST")
                .uri("/chat/stream")
                .header("authorization", &b.auth_header)
                .header("content-type", "application/json")
                .body(axum::body::Body::from(
                    json!({
                        "message":WARM_INPUT, "session_id":b.ctx.session_id,
                        "model_selection":seeded_model_selection(&b.ctx)
                    })
                    .to_string(),
                ))
                .unwrap();
            let (status, body) = collect_full_sse_stream(&b.ctx.app, warm_request, 30).await;
            assert_eq!(status, axum::http::StatusCode::OK, "{body}");
            let events = parse_sse_events(&body);
            let terminal = events
                .iter()
                .find(|event| event["type"] == "run_finished" && event["status"] == "completed")
                .expect(&body);
            assert!(body.contains(WARM_REPLY), "{body}");
            // Shutdown drain would reject the measured turn. The complete SSE
            // response settles the warm-up turn; separately await its observer.
            wait_for_chat_observers(b.ctx.app_state.metrics_registry(), 1).await;
            let cursor = terminal["canonical_context_cursor"].clone();
            assert!(cursor.is_object(), "{terminal}");
            attach_cursor.then_some(cursor)
        } else {
            None
        };
        prime_chat_pool(&b.ctx).await;
        let message = if executes_agent {
            "List agent status."
        } else if readonly_rounds == 0 {
            "hi"
        } else {
            "Discover the agent tool without invoking it."
        };
        let execution_started = std::time::Instant::now();
        *capture.0.lock().unwrap() = Some(Vec::new());
        let mut payload = json!({
            "message": message, "session_id": b.ctx.session_id,
            "model_selection": seeded_model_selection(&b.ctx)
        });
        if let Some(cursor) = attached_cursor {
            payload["attached_session_cursor"] = cursor;
        }
        let action_id = with_action.then(uuid::Uuid::new_v4);
        if let Some(action_id) = action_id {
            payload["client_action_id"] = json!(action_id);
        }
        let request = axum::http::Request::builder()
            .method("POST")
            .uri("/chat/stream")
            .header("authorization", &b.auth_header)
            .header("content-type", "application/json")
            .body(axum::body::Body::from(payload.to_string()))
            .unwrap();
        let observe_control = async {
            if held_for_control {
                tokio::time::timeout(std::time::Duration::from_secs(10), async {
                    loop {
                        let observed = capture.0.lock().unwrap().as_ref().is_some_and(|samples| {
                            samples
                                .iter()
                                .any(|sample| is_control_observation_sql(&sample.sql))
                        });
                        if observed {
                            break;
                        }
                        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    }
                })
                .await
                .expect("held provider must observe the real durable control poll");
                release.notify_one();
            }
        };
        let ((status, body), ()) = tokio::join!(
            collect_full_sse_stream(&b.ctx.app, request, 30),
            observe_control,
        );
        assert_eq!(status, axum::http::StatusCode::OK, "{body}");
        let response_finished_at = std::time::Instant::now();
        let events = parse_sse_events(&body);
        assert!(
            events
                .iter()
                .any(|event| event["type"] == "run_finished" && event["status"] == "completed"),
            "{body}"
        );
        assert!(body.contains("Discovery complete."), "{body}");
        assert_eq!(
            events
                .iter()
                .filter(|event| event["type"] == "tool_call_end")
                .count(),
            tool_call_count,
            "tool outcomes must be delivered exactly once: {body}"
        );
        if executes_agent {
            let endings = events
                .iter()
                .filter(|event| event["type"] == "tool_call_end" && event["tool"] == "agent")
                .collect::<Vec<_>>();
            assert_eq!(
                endings.len(),
                readonly_rounds,
                "each real handler call needs its own ending: {body}"
            );
            assert!(
                endings
                    .iter()
                    .all(|event| event["success"] == true || event["status"] == "completed"),
                "every actual readonly call must succeed, not merely be discovered or skipped: {body}"
            );
        }
        assert!(
            !events.iter().any(|event| event["type"] == "error"),
            "{body}"
        );
        assert!(
            b.ctx
                .app_state
                .drain_background_runs(std::time::Duration::from_secs(5))
                .await
        );
        wait_for_chat_observers(
            b.ctx.app_state.metrics_registry(),
            1 + u64::from(warm_context),
        )
        .await;
        let samples = capture.0.lock().unwrap().take().unwrap();
        let execution_elapsed = execution_started.elapsed();
        let execution_ms = execution_elapsed.as_secs_f64() * 1000.0;
        let observations = b.ctx.memoria.observations.lock().await;
        assert_eq!(observations.len(), 1 + usize::from(warm_context));
        let messages = observations.last().unwrap()["messages"].as_array().unwrap();
        let user_evidence = if warm_context {
            json!([
                ["user", WARM_INPUT],
                ["assistant", WARM_REPLY],
                ["user", message]
            ])
            .to_string()
        } else {
            message.to_string()
        };
        assert_eq!(
            messages.as_slice(),
            [
                json!({"role":"user","content":user_evidence}),
                json!({"role":"assistant","content":"Discovery complete."}),
            ]
        );
        drop(observations);
        // Explicit cold-replay verification follows the ordinary request's
        // complete drain and stopped SQL capture; it is not ordinary execution.
        let run_id = events
            .iter()
            .find(|event| event["type"] == "session_info")
            .and_then(|event| event["run_id"].as_str())
            .unwrap();
        if let Some(action_id) = action_id {
            assert_eq!(
                run_id,
                astra_services::runs::RunStartIdempotency::chat_action_run_id(
                    &b.ctx.user_id,
                    &b.ctx.session_id,
                    action_id
                ),
                "the measured request must use the action-aware Run opening",
            );
        }
        let receipt: String = sqlx::query_scalar(
            "SELECT terminal_receipt_json FROM agent_runs WHERE user_id = ? AND run_id = ?",
        )
        .bind(&b.ctx.user_id)
        .bind(run_id)
        .fetch_one(&b.ctx.pool)
        .await
        .unwrap();
        let receipt: astra_services::runs::CommittedRunTerminalReceipt =
            serde_json::from_str(&receipt).unwrap();
        let request = axum::http::Request::builder()
            .method("GET")
            .uri(format!(
                "/chat/runs/{run_id}/stream?last_index=0&replay_only=true"
            ))
            .header("authorization", &b.auth_header)
            .body(axum::body::Body::empty())
            .unwrap();
        let (status, replay) = collect_full_sse_stream(&b.ctx.app, request, 30).await;
        assert_eq!(status, axum::http::StatusCode::OK, "{replay}");
        let replay = parse_sse_events(&replay);
        let mut accumulated = astra_turn_core::chat_turn_sse_dispatch::ChatTurnSseAccum::default();
        for event in &replay {
            astra_turn_core::chat_turn_sse_dispatch::dispatch_chat_turn_sse_event_block(
                &format!("data: {}\n\n", serde_json::to_string(event).unwrap()),
                &mut accumulated,
                &mut Vec::new(),
            );
        }
        assert!(
            replay
                .iter()
                .any(|event| event["type"] == "usage" && event["usage_scope"] == "run_total")
        );
        assert_eq!(accumulated.qualified_usage, receipt.receipt.usage);
        assert!(accumulated.current_request_usage.is_none());

        let control_observation_sql = samples
            .iter()
            .filter(|sample| is_control_observation_sql(&sample.sql))
            .count();
        if held_for_control {
            assert!(control_observation_sql > 0);
        }
        let max_control_polls = execution_elapsed.as_millis() / CONTROL_WATCH_INTERVAL.as_millis();
        assert!(
            control_observation_sql as u128 <= max_control_polls,
            "durable control reads exceeded their production frequency: {control_observation_sql} in {execution_elapsed:?}"
        );

        let transactions = transaction_windows(&samples);
        let after_response_sql = samples
            .iter()
            .filter(|sample| sample.finished_at > response_finished_at)
            .count();
        let statements = samples
            .iter()
            .map(|sample| sample.sql.clone())
            .collect::<Vec<_>>();
        for sql in &statements {
            assert!(
                !sql.starts_with("SELECT requested.payload_json AS requested_payload")
                    && !sql.starts_with("SELECT last_event_idx FROM agent_runs")
                    && !(sql.starts_with("SELECT")
                        && sql.contains("FROM agent_run_events")
                        && sql.contains("UNION ALL")),
                "an unchanged opening control tail must not load permission or input history: {sql}"
            );
            assert!(
                !sql.contains("FROM work_establishment_operations"),
                "ordinary chat must not perform implicit Work recovery: {sql}"
            );
        }
        assert!(
            !statements
                .iter()
                .any(|sql| sql.contains("FROM conversation_log")),
            "ordinary chat must use its admitted canonical history, without legacy CSL probes"
        );
        assert!(
            !statements
                .iter()
                .any(|sql| sql.contains("run_display_projections")),
            "ordinary chat must not maintain a separate display store"
        );
        let diagnostic_rows: (i64,) = sqlx::query_as(
            "SELECT COUNT(*) FROM agent_events WHERE user_id = ? AND session_id = ?",
        )
        .bind(&b.ctx.user_id)
        .bind(&b.ctx.session_id)
        .fetch_one(&b.ctx.pool)
        .await
        .unwrap();
        assert_eq!(
            diagnostic_rows.0, 0,
            "ordinary chat must not persist optional diagnostic copies"
        );
        let (history_status, history) = get_json(
            &b.ctx.app,
            &format!(
                "/sessions/{}/transcript?scope=root_conversation&limit=20",
                b.ctx.session_id
            ),
            Some(b.auth_header.as_str()),
            &[],
        )
        .await;
        assert_eq!(history_status, axum::http::StatusCode::OK, "{history}");
        let items = history["items"]
            .as_array()
            .expect("refreshed history items");
        assert!(
            items
                .iter()
                .any(|item| item["role"] == "user" && item["content"] == message),
            "{history}"
        );
        assert!(items.iter().any(|item| item["role"] == "assistant" && item["content"] == "Discovery complete."), "{history}");
        assert!(
            statements
                .iter()
                .all(|sql| !sql.contains("resource_usage") && !sql.contains("resource_limits")),
            "ordinary Run usage belongs to its canonical terminal, not a synchronous daily quota mirror"
        );
        assert!(
            !statements.is_empty(),
            "the SQL observer must capture real database work"
        );
        let requests = b.ctx.native_provider_requests().await;
        assert!(requests.iter().all(|request| {
            request.body["max_completion_tokens"]
                .as_u64()
                .is_some_and(|limit| limit > 0 && limit <= 1024)
        }));
        assert_eq!(requests[0].body["max_completion_tokens"], 1024);
        assert_eq!(
            requests.len(),
            tool_call_count + 1 + usize::from(warm_context)
        );
        assert!(
            requests
                .iter()
                .all(|request| !request.body.to_string().contains(imported)),
            "raw transcript without canonical Context must not be injected into provider requests"
        );
        if warm_context {
            assert!(
                requests.last().unwrap().body["messages"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|message| message["role"] == "assistant"
                        && message["content"] == "Warm context ready."),
                "next turn must consume the committed canonical history"
            );
        }
        if readonly_rounds > 0 {
            assert!(
                requests.last().unwrap().body["messages"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|message| message["role"] == "tool")
            );
        }
        if scenario == "ordinary" && !warm_context && !held_for_control && !with_action {
            use astra_services::session_restore::SessionRestoreService;
            let restore = SessionRestoreService::new(b.ctx.pool.clone());
            let extra_ids = (0..19)
                .map(|_| uuid::Uuid::new_v4().to_string())
                .collect::<Vec<_>>();
            for expected in [1, 20] {
                if expected == 20 {
                    let mut insert = sqlx::QueryBuilder::<sqlx::MySql>::new(
                        "INSERT INTO agent_sessions (user_id, session_id, status) ",
                    );
                    insert.push_values(&extra_ids, |mut row, id| {
                        row.push_bind(&b.ctx.user_id)
                            .push_bind(id)
                            .push_bind("active");
                    });
                    insert.build().execute(&b.ctx.pool).await.unwrap();
                }
                *capture.0.lock().unwrap() = Some(Vec::new());
                let directory = restore
                    .list_resumable_sessions(&b.ctx.user_id)
                    .await
                    .unwrap();
                let observed = capture.0.lock().unwrap().take().unwrap();
                assert_eq!(directory.len(), expected);
                assert_eq!(
                    observed.len(),
                    1,
                    "directory hydration must not grow with its row count"
                );
                for forbidden in [
                    "agent_events",
                    "session_artifacts",
                    "session_checkpoints",
                    "conversation_manifest_nodes",
                ] {
                    assert!(!observed[0].sql.contains(forbidden), "{}", observed[0].sql);
                }
                eprintln!("resumable_directory rows={expected} sql={}", observed.len());
            }
            let mut cleanup = sqlx::QueryBuilder::<sqlx::MySql>::new(
                "DELETE FROM agent_sessions WHERE user_id = ",
            );
            cleanup
                .push_bind(&b.ctx.user_id)
                .push(" AND session_id IN (");
            let mut ids = cleanup.separated(", ");
            for id in &extra_ids {
                ids.push_bind(id);
            }
            ids.push_unseparated(")");
            cleanup.build().execute(&b.ctx.pool).await.unwrap();
        }
        b.ctx.close().await;
        eprintln!(
            "chat_sql_budget scenario={scenario} warm_context={warm_context} attach_cursor={attach_cursor} with_action={with_action} readonly_rounds={readonly_rounds} tool_calls={tool_call_count} held_for_control={held_for_control} control_polls={control_observation_sql} total_sql={}",
            statements.len()
        );
        if let Some(path) = std::env::var_os("ASTRA_TEST_SQL_BUDGET_REPORT") {
            let statement_timings = samples
                .iter()
                .map(|sample| {
                    json!({
                        "elapsed_ms": sample.elapsed.as_secs_f64() * 1000.0,
                        "sql": sample.sql,
                    })
                })
                .collect::<Vec<_>>();
            let record = json!({"scenario":scenario, "warm_context":warm_context, "attach_cursor":attach_cursor, "with_action":with_action, "readonly_rounds": readonly_rounds, "tool_calls":tool_call_count, "total_sql": statements.len(), "control_observation_sql":control_observation_sql, "held_for_control":held_for_control, "execution_ms":execution_ms, "statements": statements, "statement_timings":statement_timings, "transactions":transactions, "after_response_sql":after_response_sql});
            use std::io::Write as _;
            let mut report = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(path)
                .unwrap();
            writeln!(report, "{record}").unwrap();
        }
        budgets.push((
            scenario,
            readonly_rounds,
            warm_context,
            held_for_control,
            with_action,
            attach_cursor,
            control_observation_sql,
            statements,
        ));
    }
    let execution_query_count = |statements: &[String], polls: usize| {
        statements.len() - polls - authentication_snapshot_count(statements)
    };
    for (scenario, rounds, warm_context, held, with_action, attach_cursor, polls, statements) in
        &budgets
    {
        // Periodic control reads are already bounded by elapsed time above.
        // Their presence must not depend on how quickly this fixture runs.
        assert!(
            statements.len() - *polls <= 20,
            "{scenario} (warm={warm_context}, held={held}, polls={polls}) used {} non-control SQL statements ({} total):\n{}",
            statements.len() - *polls,
            statements.len(),
            statements.join("\n")
        );
        if !with_action && *scenario == "ordinary" {
            continue;
        }
        // Within an action pair compare the same workload. The existing
        // readonly budget still compares against the ordinary chat control.
        let (control_name, control_rounds) = if *with_action {
            (*scenario, *rounds)
        } else {
            ("ordinary", 0)
        };
        let (_, _, _, _, _, _, control_polls, control_sql) = budgets
            .iter()
            .find(
                |(name, rounds, warm, control_held, action, attached, _, _)| {
                    *name == control_name
                        && *rounds == control_rounds
                        && warm == warm_context
                        && control_held == held
                        && attached == attach_cursor
                        && !action
                },
            )
            .expect("matching legacy SQL control");
        // Allow only the measured periodic controls and request-auth cache
        // variation; the independent ordinary total still counts every query.
        assert_eq!(
            execution_query_count(statements, *polls),
            execution_query_count(control_sql, *control_polls),
            "{scenario} {rounds} readonly rounds with_action={with_action} (warm={warm_context}, attach_cursor={attach_cursor}, polls={polls}) changed the execution SQL budget:\n{}",
            statements.join("\n"),
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated MatrixOne: ASTRA_TEST_DB_IT=1; provider is scripted localhost HTTP"]
async fn explicit_explain_keeps_diagnostic_ingestion_after_complete_drain() {
    require_system_e2e_env();
    let b = bootstrap().await;
    let model = format!("mock-{}", b.ctx.suffix);
    b.ctx
        .install_native_provider(
            &b.auth_header,
            vec![ProviderScript::new(
                "explicit diagnostic recording",
                move |request| request.body["model"] == model && request.body["stream"] == true,
                vec![answer(
                    json!({"role": "assistant", "content": "Observed."}),
                    "stop",
                )],
            )],
        )
        .await;
    let request = axum::http::Request::builder()
        .method("POST")
        .uri("/chat/stream")
        .header("authorization", &b.auth_header)
        .header("content-type", "application/json")
        .body(axum::body::Body::from(
            json!({
                "message": "Reply briefly.",
                "session_id": b.ctx.session_id,
                "model_selection": seeded_model_selection(&b.ctx),
                "explain": true
            })
            .to_string(),
        ))
        .unwrap();
    let (status, body) = collect_full_sse_stream(&b.ctx.app, request, 30).await;
    assert_eq!(status, axum::http::StatusCode::OK, "{body}");
    assert!(
        parse_sse_events(&body)
            .iter()
            .any(|event| { event["type"] == "run_finished" && event["status"] == "completed" }),
        "{body}"
    );
    assert!(
        b.ctx
            .app_state
            .drain_background_runs(std::time::Duration::from_secs(5))
            .await
    );
    let recorded: (i64,) = sqlx::query_as(
        "SELECT COUNT(*) FROM agent_events WHERE user_id = ? AND session_id = ? AND event_type IN ('trace_span', 'llm_round')",
    )
    .bind(&b.ctx.user_id)
    .bind(&b.ctx.session_id)
    .fetch_one(&b.ctx.pool)
    .await
    .unwrap();
    assert!(recorded.0 > 0, "explicit diagnostics must remain available");
    assert_eq!(b.ctx.native_provider_requests().await.len(), 1);
    b.ctx.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires MatrixOne DB: run with ASTRA_TEST_DB_IT=1"]
async fn post_provider_context_limit_preserves_answer_usage_and_tool_facts() {
    use astra_services::runs::{
        CanonicalTerminalContext, CanonicalTerminalOutcome, CommittedRunTerminalReceipt,
    };
    use sqlx::Row;

    let b = bootstrap().await;
    let model = format!("mock-{}", b.ctx.suffix);
    // The answer fits the provider stream but exceeds the canonical segment.
    // The live and durable transcript must retain it while model context
    // keeps the preceding tool facts and a bounded placeholder.
    let large_answer = "x".repeat(8 * 1024 * 1024);
    let expected_hash = Sha256::digest(large_answer.as_bytes());
    b.ctx.install_native_provider(&b.auth_header, vec![ProviderScript::new(
        "real readonly tool followed by a large answer and one later turn",
        move |request| request.body["model"] == model && request.body["stream"] == true,
        vec![
            answer(json!({"role":"assistant", "content":"", "tool_calls":[{
                "id":"select-agent", "type":"function",
                "function":{"name":"tool_search", "arguments":"{\"query\":\"select:agent\"}"}
            }]}), "tool_calls"),
            answer(json!({"role":"assistant", "content":"", "tool_calls":[{
                "id":"list-agent", "type":"function",
                "function":{"name":"invoke_tool", "arguments":json!({"name":"agent","arguments":{"action":"list"}}).to_string()}
            }]}), "tool_calls"),
            answer(json!({"role":"assistant", "content":large_answer}), "stop"),
            answer(json!({"role":"assistant", "content":"Next turn succeeds."}), "stop"),
        ],
    )]).await;
    let request = |message: &str| {
        axum::http::Request::builder()
            .method("POST")
            .uri("/chat/stream")
            .header("authorization", &b.auth_header)
            .header("content-type", "application/json")
            .body(axum::body::Body::from(
                json!({
                    "message":message, "session_id":b.ctx.session_id,
                    "model_selection":seeded_model_selection(&b.ctx),
                })
                .to_string(),
            ))
            .unwrap()
    };
    let (status, body) =
        collect_full_sse_stream(&b.ctx.app, request("List agent status, then answer."), 60).await;
    assert_eq!(status, axum::http::StatusCode::OK);
    let events = parse_sse_events(&body);
    let streamed: String = events
        .iter()
        .filter(|e| e["type"] == "text_delta")
        .map(|e| e["content"].as_str().unwrap())
        .collect();
    assert_eq!(streamed.len(), large_answer.len());
    assert_eq!(Sha256::digest(streamed.as_bytes()), expected_hash);
    let finished = events
        .iter()
        .find(|e| e["type"] == "run_finished")
        .expect("durable terminal before EOF");
    assert_eq!(finished["status"], "failed");
    assert!(!events.iter().any(|e| e["type"] == "turn_complete"));
    assert!(
        events
            .iter()
            .any(|e| e["type"] == "run_error" && e["error_code"] == "execution_incomplete")
    );
    let run_id = finished["run_id"].as_str().unwrap();
    let row = sqlx::query(
        "SELECT status, terminal_receipt_json, last_event_idx FROM agent_runs WHERE user_id = ? AND run_id = ?",
    )
    .bind(&b.ctx.user_id)
    .bind(run_id)
    .fetch_one(&b.ctx.pool)
    .await
    .unwrap();
    assert_eq!(row.get::<String, _>("status"), "failed");
    let receipt = CommittedRunTerminalReceipt::decode(
        &row.get::<String, _>("terminal_receipt_json"),
        row.get("last_event_idx"),
    )
    .unwrap()
    .receipt;
    assert_eq!(receipt.outcome, CanonicalTerminalOutcome::Failed);
    assert!(matches!(
        receipt.context,
        CanonicalTerminalContext::Advanced { .. }
    ));
    assert_eq!(receipt.error_code.as_deref(), Some("execution_incomplete"));
    let usage = receipt
        .usage
        .expect("provider accounting survives optional Context failure");
    assert_eq!(usage.input_tokens(), Some(126));
    assert_eq!(usage.output_tokens(), Some(21));
    let ledger = receipt
        .tool_ledger
        .expect("real tool ledger survives optional Context failure");
    assert_eq!(ledger.attempted, 2);
    assert_eq!(ledger.terminal, 2);
    assert_eq!(ledger.unresolved, 0);
    assert_eq!(ledger.result_classes.succeeded, 2);
    let stored_answer: String = sqlx::query_scalar(
        "SELECT content FROM session_transcript_items WHERE user_id = ? AND session_id = ? AND run_id = ? AND role = 'assistant'",
    ).bind(&b.ctx.user_id).bind(&b.ctx.session_id).bind(run_id).fetch_one(&b.ctx.pool).await.unwrap();
    assert_eq!(stored_answer.len(), large_answer.len());
    assert_eq!(Sha256::digest(stored_answer.as_bytes()), expected_hash);
    let context_nodes: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM conversation_manifest_nodes WHERE owner_user_id = ? AND session_id = ?")
        .bind(&b.ctx.user_id).bind(&b.ctx.session_id).fetch_one(&b.ctx.pool).await.unwrap();
    assert!(
        context_nodes > 0,
        "the bounded tool history must be retained"
    );
    assert_eq!(
        b.ctx.native_provider_requests().await.len(),
        3,
        "Context failure must not retry provider or tools"
    );
    let (_, next) = collect_full_sse_stream(&b.ctx.app, request("hi"), 30).await;
    let next_events = parse_sse_events(&next);
    assert!(
        next_events
            .iter()
            .any(|e| e["type"] == "run_finished" && e["status"] == "completed"),
        "{next}"
    );
    assert!(next.contains("Next turn succeeds."));
    let requests = b.ctx.native_provider_requests().await;
    assert_eq!(requests.len(), 4);
    let next_prompt = requests[3].body.to_string();
    assert!(next_prompt.contains("preceding assistant response exceeded the context limit"));
    assert!(!next_prompt.contains(&"x".repeat(1024)));
    assert!(
        b.ctx
            .app_state
            .drain_background_runs(std::time::Duration::from_secs(5))
            .await
    );
    b.ctx.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated MatrixOne: ASTRA_TEST_DB_IT=1; provider is scripted localhost HTTP"]
async fn skill_turns_preserve_results_without_a_selection_projection() {
    require_system_e2e_env();
    let capture = SqlCapture::default();
    tracing::subscriber::set_global_default(tracing_subscriber::registry().with(capture.clone()))
        .expect("this integration process owns its SQL subscriber");
    for present in [true, false] {
        let b = bootstrap().await;
        let skill_name = format!("cleanup-probe-{}", b.ctx.suffix);
        {
            sqlx::query("INSERT INTO skills_registry (skill_id, skill_name, version, skill_definition, created_by) VALUES (?, ?, '1.0.0', CAST(? AS JSON), ?)")
                .bind(uuid::Uuid::new_v4().to_string()).bind(&skill_name)
                .bind(json!({"skill_type":"local", "instructions":"Cleanup probe instructions."}).to_string())
                .bind(&b.ctx.user_id).execute(&b.ctx.pool).await.unwrap();
        }
        let requested_skill = if present {
            skill_name.clone()
        } else {
            format!("missing-{}", b.ctx.suffix)
        };
        let model = format!("mock-{}", b.ctx.suffix);
        b.ctx.install_native_provider(&b.auth_header, vec![ProviderScript::new(
            "selected skill and missing skill retain their real results",
            move |request| request.body["model"] == model && request.body["stream"] == true,
            vec![
                answer(json!({"role":"assistant", "content":"", "tool_calls":[{
                    "id":"selected-skill", "type":"function", "function":{"name":"skill",
                    "arguments":json!({"skill_name":requested_skill}).to_string()}
                }]}), "tool_calls"),
                answer(json!({"role":"assistant", "content":"Skill round complete."}), "stop"),
            ],
        )]).await;
        prime_chat_pool(&b.ctx).await;
        *capture.0.lock().unwrap() = Some(Vec::new());
        let request = axum::http::Request::builder().method("POST").uri("/chat/stream")
            .header("authorization", &b.auth_header).header("content-type", "application/json")
            .body(axum::body::Body::from(json!({"message":"Use the requested skill.",
                "session_id": b.ctx.session_id, "model_selection":seeded_model_selection(&b.ctx),
                "allow_skills":[skill_name],
                "execution_policy":{"turn_intent":"fixed_default", "skill_auto_route":"disabled"}
            }).to_string())).unwrap();
        let (status, body) = collect_full_sse_stream(&b.ctx.app, request, 30).await;
        assert_eq!(status, axum::http::StatusCode::OK, "{body}");
        let events = parse_sse_events(&body);
        assert!(
            events
                .iter()
                .any(|event| event["type"] == "run_finished" && event["status"] == "completed"),
            "{body}"
        );
        assert!(
            b.ctx
                .app_state
                .drain_background_runs(std::time::Duration::from_secs(5))
                .await
        );
        wait_for_chat_observers(b.ctx.app_state.metrics_registry(), 1).await;
        let samples = capture.0.lock().unwrap().take().unwrap();
        assert!(!samples.is_empty());
        assert!(
            samples
                .iter()
                .all(|sample| !sample.sql.contains("skill_selection_events")),
            "neither success nor failure may issue a detached selection write"
        );
        let requests = b.ctx.native_provider_requests().await;
        let result = requests.last().unwrap().body["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|message| {
                message["role"] == "tool" && message["tool_call_id"] == "selected-skill"
            })
            .and_then(|message| message["content"].as_str())
            .unwrap_or_else(|| panic!("skill result missing: {body}"));
        if present {
            assert!(result.contains("Cleanup probe instructions."), "{result}");
            assert!(result.contains("<skill-loaded"), "{result}");
        } else {
            assert!(
                result.contains(&format!("Unknown skill `{requested_skill}`")),
                "{result}"
            );
            assert!(!result.contains("<skill-loaded"), "{result}");
        }
        eprintln!(
            "skill_selection present={present} total_sql={} retired_projection_sql=0",
            samples.len()
        );
        b.ctx.close().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated MatrixOne: ASTRA_TEST_DB_IT=1; this process owns SQL capture"]
async fn concurrent_run_projections_preserve_one_hundred_session_identities() {
    require_system_e2e_env();
    let capture = SqlCapture::default();
    tracing::subscriber::set_global_default(tracing_subscriber::registry().with(capture.clone()))
        .expect("this integration binary owns its SQL subscriber");
    let b = bootstrap().await;
    let prefix = format!("poll-{}-", uuid::Uuid::new_v4());
    let mut tasks = tokio::task::JoinSet::new();
    for index in 0..100_u32 {
        let session_id = format!("{prefix}s{index}");
        let run_id = format!("{prefix}r{index}");
        sqlx::query(
            "INSERT INTO agent_sessions (session_id, user_id, status) VALUES (?, ?, 'active')",
        )
        .bind(&session_id)
        .bind(&b.ctx.user_id)
        .execute(&b.ctx.pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO agent_runs
             (run_id, user_id, session_id, root_run_id, ancestor_path, depth, retry_scope,
              status, execution_mode, owner_pod_id, owner_lease_expires_at,
              run_generation, last_event_idx, total_prompt_tokens, total_completion_tokens,
              total_tool_calls, created_at, updated_at)
             VALUES (?, ?, ?, ?, ?, 0, 'node', 'running', 'web_agent', 'poll-fixture',
                     TIMESTAMPADD(MINUTE, 5, NOW(6)), 0, -1, ?, 0, 0, NOW(6), NOW(6))",
        )
        .bind(&run_id)
        .bind(&b.ctx.user_id)
        .bind(&session_id)
        .bind(&run_id)
        .bind(&run_id)
        .bind(index + 1)
        .execute(&b.ctx.pool)
        .await
        .unwrap();
        sqlx::query("INSERT INTO agent_run_openings (user_id,run_id,session_id) VALUES (?,?,?)")
            .bind(&b.ctx.user_id)
            .bind(&run_id)
            .bind(&session_id)
            .execute(&b.ctx.pool)
            .await
            .unwrap();
    }
    *capture.0.lock().unwrap() = Some(Vec::new());
    for index in 0..100_u32 {
        let app = b.ctx.app.clone();
        let auth = b.auth_header.clone();
        let session_id = format!("{prefix}s{index}");
        let run_id = format!("{prefix}r{index}");
        tasks.spawn(async move {
            let (status, body) = get_json(
                &app,
                &format!("/chat/runs/{run_id}/projection?recent_limit=1"),
                Some(&auth),
                &[],
            )
            .await;
            assert_eq!(status, axum::http::StatusCode::OK, "{body}");
            assert_eq!(body["run_id"], run_id);
            assert_eq!(body["session_id"], session_id);
            assert_eq!(body["status"], "running");
            assert_eq!(body["total_prompt_tokens"], index + 1);
            assert!(body["recent_events"].as_array().unwrap().is_empty());
            assert!(body.get("observability").is_none());
        });
    }
    let mut completed = 0;
    while let Some(result) = tasks.join_next().await {
        result.expect("independent public projection read");
        completed += 1;
    }
    assert_eq!(completed, 100);
    let samples = capture.0.lock().unwrap().take().unwrap();
    assert!(
        !samples.is_empty(),
        "the query observer must cover real database reads"
    );
    assert!(
        samples
            .iter()
            .all(|sample| !sample.sql.contains("prompt_request_records")
                && !sample.sql.contains("prompt_deltas"))
    );
    let (rows, tokens): (i64, i64) = sqlx::query_as(
        "SELECT COUNT(*), CAST(SUM(total_prompt_tokens) AS SIGNED) FROM agent_runs WHERE user_id = ? AND run_id LIKE ?",
    ).bind(&b.ctx.user_id).bind(format!("{prefix}%")).fetch_one(&b.ctx.pool).await.unwrap();
    assert_eq!((rows, tokens), (100, 5050));
    for sql in [
        "DELETE FROM agent_run_openings WHERE user_id = ? AND run_id LIKE ?",
        "DELETE FROM agent_runs WHERE user_id = ? AND run_id LIKE ?",
        "DELETE FROM agent_sessions WHERE user_id = ? AND session_id LIKE ?",
    ] {
        sqlx::query(sql)
            .bind(&b.ctx.user_id)
            .bind(format!("{prefix}%"))
            .execute(&b.ctx.pool)
            .await
            .unwrap();
    }
    b.ctx.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated MatrixOne: ASTRA_TEST_DB_IT=1; scripted localhost provider"]
async fn configured_auto_finishes_without_authoring_or_rollout_queries() {
    require_system_e2e_env();
    let capture = SqlCapture::default();
    tracing::subscriber::set_global_default(tracing_subscriber::registry().with(capture.clone()))
        .unwrap();
    let b = bootstrap().await;
    struct ClearOverlay;
    impl Drop for ClearOverlay {
        fn drop(&mut self) {
            astra_config::runtime_config::set_cli_overlay(None);
        }
    }
    let _clear = ClearOverlay;
    astra_config::runtime_config::set_cli_overlay(Some(
        astra_config::config_overlay::RuntimeConfigLayer::from_json(&json!({
            "model_routing": {"revision": "sql-budget-pair", "strong_offering_id": b.ctx.model_offering_id,
                "economy_offering_id": "unavailable-economy"}
        }).to_string()).unwrap()
    ));
    // No judgment Offering is configured in this fixture. Auto must freeze
    // its strong fallback through the real shared pool before primary dispatch.
    let model = format!("mock-{}", b.ctx.suffix);
    b.ctx
        .install_native_provider(
            &b.auth_header,
            vec![ProviderScript::new(
                "Auto primary",
                move |r| r.body["model"] == model && r.body["stream"] == true,
                vec![answer(
                    json!({"role":"assistant", "content":"Auto completed."}),
                    "stop",
                )],
            )],
        )
        .await;
    prime_chat_pool(&b.ctx).await;
    *capture.0.lock().unwrap() = Some(Vec::new());
    let request = axum::http::Request::builder()
        .method("POST")
        .uri("/chat/stream")
        .header("authorization", &b.auth_header)
        .header("content-type", "application/json")
        .body(axum::body::Body::from(
            json!({"message":"Reply briefly.", "session_id":b.ctx.session_id,
            "execution_policy":{"model_routing":"auto"}})
            .to_string(),
        ))
        .unwrap();
    let (status, body) = collect_full_sse_stream(&b.ctx.app, request, 30).await;
    assert_eq!(status, axum::http::StatusCode::OK, "{body}");
    assert!(
        parse_sse_events(&body)
            .iter()
            .any(|e| e["type"] == "run_finished" && e["status"] == "completed"),
        "{body}"
    );
    assert!(body.contains("Auto completed."), "{body}");
    assert!(
        b.ctx
            .app_state
            .drain_background_runs(std::time::Duration::from_secs(5))
            .await
    );
    wait_for_chat_observers(b.ctx.app_state.metrics_registry(), 1).await;
    assert_eq!(
        b.ctx.native_provider_requests().await.len(),
        1,
        "unconfigured optional judgment must not send an auxiliary provider request"
    );
    let statements = capture.0.lock().unwrap().take().unwrap();
    assert!(!statements.is_empty());
    let sql = statements
        .iter()
        .map(|sample| sample.sql.clone())
        .collect::<Vec<_>>();
    let control_polls = sql
        .iter()
        .filter(|statement| is_control_observation_sql(statement))
        .count();
    let authentication_reads = authentication_snapshot_count(&sql);
    // The measured cold Auto path is 29 statements including transactions and
    // completed observer work. Bound the raw total too; only the existing exact
    // authentication/control reads can explain the two-statement envelope.
    assert!(
        sql.len() <= 31,
        "Auto raw SQL budget: {}\n{}",
        sql.len(),
        sql.join("\n")
    );
    assert!(
        sql.len() - control_polls - authentication_reads <= 29,
        "Auto nonperiodic SQL budget: {}\n{}",
        sql.len(),
        sql.join("\n")
    );
    for sample in &statements {
        for retired in [
            "model_router_deployments",
            "agent_agents",
            "session_state_items",
            "user_skill_sources",
            "user_skill_versions",
        ] {
            assert!(
                !sample.sql.contains(retired),
                "retired query: {}",
                sample.sql
            );
        }
    }
    let saved: String = sqlx::query_scalar("SELECT payload_json FROM agent_run_events WHERE user_id = ? AND session_id = ? AND event_type = 'model_routing_decision'")
        .bind(&b.ctx.user_id).bind(&b.ctx.session_id).fetch_one(&b.ctx.pool).await.unwrap();
    let saved: Value = serde_json::from_str(&saved).unwrap();
    assert_eq!(saved["data"]["policy_version"], "easy-read-only-v1");
    assert_eq!(
        saved["data"]["selected_offering_id"],
        b.ctx.model_offering_id
    );
    assert!(saved["data"].get("rollout").is_none());
    eprintln!(
        "configured_auto total_sql={} control_polls={} authentication_reads={} reason={} retired_query_count=0 complete_drain=true",
        statements.len(),
        control_polls,
        authentication_reads,
        saved["data"]["reason"]
    );
    b.ctx.close().await;
}
