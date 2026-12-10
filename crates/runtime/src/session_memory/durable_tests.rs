//! Real MatrixOne journal plus a strict loopback backend at public HTTP paths.
use super::*;
use crate::isolated_database;
use astra_core::{MatrixOneSettings, SharedPool};
use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    routing::{delete, get, post},
};
use std::{collections::BTreeMap, sync::Mutex};

#[derive(Default)]
struct Backend {
    owner: String,
    session: String,
    snapshot: Value,
    inventory: Option<Vec<Value>>,
    working_active: bool,
    writes: BTreeMap<String, Value>,
    calls: BTreeMap<String, usize>,
    lose_episode_receipt: bool,
    lose_scene_receipt: bool,
    lose_working_receipt: bool,
    fail_working_before_write: bool,
    lose_delete_receipt: bool,
    fail_reflection: bool,
    unsupported_idempotency: bool,
    correct_after_unsupported: bool,
    extraction_prompts: Vec<String>,
    fail_extraction_at: Option<usize>,
    delete_gate: Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>,
}
fn assert_authority(headers: &HeaderMap, backend: &Backend) {
    assert_eq!(
        headers["authorization"],
        "Memoria-Owner fixture-deployment-key"
    );
    assert_eq!(headers["x-user-id"], backend.owner);
}
async fn store_memory(
    State(state): State<Arc<Mutex<Backend>>>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> (StatusCode, Json<Value>) {
    let mut backend = state.lock().unwrap();
    assert_authority(&headers, &backend);
    assert_eq!(body["session_id"], backend.session);
    assert_eq!(body["branch"], "main");
    if backend.unsupported_idempotency {
        if std::mem::take(&mut backend.correct_after_unsupported) {
            backend.unsupported_idempotency = false;
            backend.snapshot["content"] = json!(
                backend.snapshot["content"]
                    .as_str()
                    .unwrap()
                    .replace("Complete the final turn", "Corrected task")
            );
        }
        return (StatusCode::NOT_FOUND, Json(json!({})));
    }
    if backend.fail_working_before_write && body["memory_type"] == "working" {
        return (StatusCode::SERVICE_UNAVAILABLE, Json(json!({})));
    }
    let kind = body["memory_type"].as_str().unwrap().to_string();
    *backend.calls.entry(kind.clone()).or_default() += 1;
    let key = body["idempotency_key"].as_str().unwrap();
    let digest = Sha256::digest(
        serde_json::to_vec(&json!(["memoria.store.v1", backend.owner, "main", key])).unwrap(),
    );
    let id: String = digest[..16]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    let memory = json!({"memory_id":id,"user_id":backend.owner,"session_id":backend.session,"memory_type":kind,"content":body["content"]});
    if let Some(existing) = backend.writes.get(&id) {
        assert_eq!(existing, &memory);
    } else {
        backend.writes.insert(id.clone(), memory.clone());
        if kind == "working"
            && let Some(inventory) = backend.inventory.as_mut()
        {
            inventory.push(memory.clone());
            inventory.sort_by(|a, b| b["memory_id"].as_str().cmp(&a["memory_id"].as_str()));
        }
    }
    if (kind == "episodic" && std::mem::take(&mut backend.lose_episode_receipt))
        || (kind == "semantic" && std::mem::take(&mut backend.lose_scene_receipt))
        || (kind == "working" && std::mem::take(&mut backend.lose_working_receipt))
    {
        return (StatusCode::CREATED, Json(json!({})));
    }
    (StatusCode::CREATED, Json(memory))
}

async fn extract_memory(
    State(state): State<Arc<Mutex<Backend>>>,
    Json(body): Json<Value>,
) -> (StatusCode, Json<Value>) {
    let input = body["messages"].to_string();
    let mut backend = state.lock().unwrap();
    backend.extraction_prompts.push(input.clone());
    if backend.fail_extraction_at == Some(backend.extraction_prompts.len()) {
        return (StatusCode::SERVICE_UNAVAILABLE, Json(json!({})));
    }
    drop(backend);
    let preference = if input.contains("use detailed answers") {
        "For future reviews, use detailed answers."
    } else {
        "For future reviews, prefer concise answers."
    };
    (
        StatusCode::OK,
        Json(json!({"choices":[{"index":0,"message":{"role":"assistant",
        "content":json!({"learnings":[preference]}).to_string()},"finish_reason":"stop"}],
        "usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}})),
    )
}

#[derive(Debug)]
struct TestMemoryInference;

#[async_trait::async_trait]
impl crate::memory_hooks::MemoryInferencePort for TestMemoryInference {
    fn model_name(&self) -> &str {
        "test-memory-model"
    }

    async fn complete(
        &self,
        _request: crate::memory_hooks::MemoryInferenceRequest<'_>,
    ) -> Result<crate::memory_hooks::MemoryInferenceResponse, astra_core::ClassifiedError> {
        Ok(crate::memory_hooks::MemoryInferenceResponse {
            text: r#"{"current_state":["Complete the final turn"]}"#.into(),
            model_used: "test-memory-model".into(),
            judgment_provenance: None,
        })
    }
}

#[derive(Debug)]
struct CorrectedTaskInference;

#[async_trait::async_trait]
impl crate::memory_hooks::MemoryInferencePort for CorrectedTaskInference {
    fn model_name(&self) -> &str {
        "test-memory-model"
    }

    async fn complete(
        &self,
        _request: crate::memory_hooks::MemoryInferenceRequest<'_>,
    ) -> Result<crate::memory_hooks::MemoryInferenceResponse, astra_core::ClassifiedError> {
        Ok(crate::memory_hooks::MemoryInferenceResponse {
            text: r#"{"current_state":["Continue the corrected task"]}"#.into(),
            model_used: "test-memory-model".into(),
            judgment_provenance: None,
        })
    }
}
async fn list_memory(
    State(state): State<Arc<Mutex<Backend>>>,
    Query(query): Query<BTreeMap<String, String>>,
    headers: HeaderMap,
) -> Json<Value> {
    let mut backend = state.lock().unwrap();
    assert_authority(&headers, &backend);
    assert_eq!(query.get("branch").map(String::as_str), Some("main"));
    *backend.calls.entry("list".into()).or_default() += 1;
    if let Some(inventory) = backend.inventory.as_ref() {
        assert_eq!(query["session_id"], backend.session);
        assert_eq!(query["memory_type"], "working");
        let offset = query
            .get("cursor")
            .map(|cursor| {
                inventory
                    .iter()
                    .position(|row| row["memory_id"] == *cursor)
                    .unwrap()
                    + 1
            })
            .unwrap_or(0);
        let limit: usize = query["limit"].parse().unwrap();
        let items: Vec<_> = inventory.iter().skip(offset).take(limit).cloned().collect();
        let next = if offset + items.len() < inventory.len() {
            items.last().unwrap()["memory_id"].clone()
        } else {
            Value::Null
        };
        return Json(json!({"items":items,"next_cursor":next}));
    }
    Json(
        json!({"items":if backend.working_active {vec![backend.snapshot.clone()]} else {vec![]},"next_cursor":null}),
    )
}
async fn delete_memory(
    State(state): State<Arc<Mutex<Backend>>>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Query(query): Query<BTreeMap<String, String>>,
) -> StatusCode {
    let gate = {
        let backend = state.lock().unwrap();
        backend.delete_gate.clone()
    };
    if let Some((started, release)) = gate {
        started.notify_one();
        release.notified().await;
    }
    let mut backend = state.lock().unwrap();
    assert_authority(&headers, &backend);
    assert_eq!(query.get("branch").map(String::as_str), Some("main"));
    *backend.calls.entry("delete".into()).or_default() += 1;
    let removed = if let Some(inventory) = backend.inventory.as_mut() {
        if let Some(position) = inventory
            .iter()
            .position(|memory| memory["memory_id"] == id)
        {
            inventory.remove(position);
            true
        } else {
            false
        }
    } else {
        assert_eq!(id, "working-final");
        std::mem::replace(&mut backend.working_active, false)
    };
    if !removed {
        return StatusCode::NOT_FOUND;
    }
    if std::mem::take(&mut backend.lose_delete_receipt) {
        StatusCode::SERVICE_UNAVAILABLE
    } else {
        StatusCode::NO_CONTENT
    }
}
async fn reflect(
    State(state): State<Arc<Mutex<Backend>>>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> (StatusCode, Json<Value>) {
    let mut backend = state.lock().unwrap();
    assert_authority(&headers, &backend);
    assert_eq!(body["branch"], "main");
    *backend.calls.entry("reflect".into()).or_default() += 1;
    if std::mem::take(&mut backend.fail_reflection) {
        return (StatusCode::SERVICE_UNAVAILABLE, Json(json!({})));
    }
    (
        StatusCode::OK,
        Json(
            json!({"candidates":[{"signal":"pattern","importance":0.8,"memories":[{"memory_id":"source-1","content":"Recurring final-turn evidence"}]}]}),
        ),
    )
}
fn snapshot(owner: &str, session: &str) -> Value {
    snapshot_at_turn(owner, session, 3)
}
fn snapshot_at_turn(owner: &str, session: &str, turn: u32) -> Value {
    let facts = astra_turn_types::session_facts::SessionFacts {
        turn,
        ..Default::default()
    };
    let detail = serde_json::to_string(&crate::session_memory::runner::SessionMemorySnapshot {
        schema_version: 2,
        session_id: session.into(),
        updated_turn: turn,
        facts,
        narrative: crate::session_memory::runner::SessionNarrative {
            task_spec: "Complete the final turn".into(),
            current_state: vec!["Final turn is durable".into()],
            ..Default::default()
        },
    })
    .unwrap();
    let content = astra_prompts::memory_proto::MemoryEntry::new_layered(
        "session",
        "active",
        "Final turn is durable",
        None,
        Some(&detail),
    )
    .encode();
    json!({"memory_id":"working-final","user_id":owner,"session_id":session,"memory_type":"working","content":content})
}

struct Fixture {
    pool: SharedPool,
    store: SessionMemoryLifecycleStore,
    user: String,
    session: String,
    backend: Arc<Mutex<Backend>>,
    inner: Arc<dyn MemoriaPort>,
    server: tokio::task::JoinHandle<()>,
}
impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.abort();
    }
}
async fn fixture() -> Fixture {
    let settings = MatrixOneSettings::from_env();
    isolated_database::require_isolated_database(&settings.database);
    static SCHEMA: tokio::sync::OnceCell<()> = tokio::sync::OnceCell::const_new();
    SCHEMA
        .get_or_init(|| async {
            astra_services::storage::ensure_core_schema(&settings, "mysql")
                .await
                .unwrap();
        })
        .await;
    let pool = SharedPool::new(&settings).await.unwrap();
    let nonce = uuid::Uuid::new_v4().simple().to_string();
    let user = format!("astra-{nonce}");
    let session = format!("session-{nonce}");
    let owner = format!("memoria-{nonce}");
    sqlx::query("INSERT INTO agent_sessions (user_id, session_id, status) VALUES (?, ?, 'active')")
        .bind(&user)
        .bind(&session)
        .execute(pool.get())
        .await
        .unwrap();
    let backend = Arc::new(Mutex::new(Backend {
        owner: owner.clone(),
        session: session.clone(),
        snapshot: snapshot(&owner, &session),
        working_active: true,
        ..Default::default()
    }));
    let app = Router::new()
        .route("/v1/memories/idempotent", post(store_memory))
        .route("/v1/memories", get(list_memory))
        .route("/v1/memories/{id}", delete(delete_memory))
        .route("/v1/reflect", post(reflect))
        .route("/v1/chat/completions", post(extract_memory))
        .with_state(backend.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let inner = Arc::new(HttpMemoriaPort::from_transport(
        astra_memoria::MemoriaToolTransport {
            base_url: base,
            credential: "fixture-deployment-key".into(),
            owner_user_id: owner,
            owner_scoped_master: true,
        },
    )) as Arc<dyn MemoriaPort>;
    let store = SessionMemoryLifecycleStore::new(pool.clone());
    store.publish(&user, &session, json!({"session_facts":astra_turn_types::session_facts::SessionFacts {turn:3,..Default::default()}}), "generation-3".into()).await.unwrap();
    store.request_extraction(&user, &session).await.unwrap();
    let claim = store.claim(&user, &session).await.unwrap().unwrap();
    store.finish_extraction(&claim, true, 3).await.unwrap();
    Fixture {
        pool,
        store,
        user,
        session,
        backend,
        inner,
        server,
    }
}
#[tokio::test]
#[ignore = "requires isolated MatrixOne: ASTRA_TEST_DB_IT=1"]
async fn audit_reports_no_work_for_an_owned_session() {
    let f = fixture().await;
    let session = format!("{}-empty", f.session);
    sqlx::query("INSERT INTO agent_sessions (user_id, session_id, status) VALUES (?, ?, 'active')")
        .bind(&f.user)
        .bind(&session)
        .execute(f.pool.get())
        .await
        .unwrap();
    let audit = astra_services::session_memory_inventory::load_database_session_memory_inventory(
        f.pool.get(),
        &f.user,
        &session,
    )
    .await
    .unwrap();
    assert_eq!(
        audit.lifecycle,
        Some(json!({"session_id":session, "requested":false}))
    );
}

async fn retry_now(f: &Fixture) {
    sqlx::query("UPDATE agent_session_memory_work SET next_attempt_at = NOW(6) WHERE user_id = ? AND session_id = ?").bind(&f.user).bind(&f.session).execute(f.pool.get()).await.unwrap();
}

async fn claim_extraction(f: &Fixture) -> DurableMemoriaPort {
    f.store
        .publish(
            &f.user,
            &f.session,
            json!({"session_facts":{"turn":4},"canonical":{"next_batch":0}}),
            "generation-4".into(),
        )
        .await
        .unwrap();
    f.store
        .request_extraction(&f.user, &f.session)
        .await
        .unwrap();
    DurableMemoriaPort {
        inner: f.inner.clone(),
        store: f.store.clone(),
        claim: f.store.claim(&f.user, &f.session).await.unwrap().unwrap(),
    }
}

#[tokio::test]
#[ignore = "requires isolated MatrixOne: ASTRA_TEST_DB_IT=1"]
async fn extraction_revalidates_deleted_and_corrected_memory() {
    for (delete, checkpoint) in [(true, false), (false, false), (true, true), (false, true)] {
        let f = fixture().await;
        let mut port = claim_extraction(&f).await;
        port.read_extraction_source().await.unwrap();
        if checkpoint {
            port.claim.work = f
                .store
                .advance_extraction_batch(&port.claim, 0, Some("old partial".into()))
                .await
                .unwrap();
        }
        {
            let mut backend = f.backend.lock().unwrap();
            if delete {
                backend.working_active = false;
            } else {
                let content = backend.snapshot["content"].as_str().unwrap();
                backend.snapshot["content"] =
                    json!(content.replace("Complete the final turn", "Corrected task"));
            }
        }
        assert!(
            port.read_extraction_source().await.is_err(),
            "a changed source must invalidate its partial checkpoint"
        );
        let work = f.store.load_claim_work(&port.claim).await.unwrap();
        let source = &work.active_request.unwrap()["canonical"];
        assert_eq!(source["next_batch"], 0);
        assert!(source.get("partial_snapshot").is_none());
        assert!(source.get("source_fingerprint").is_none());
        assert!(f.backend.lock().unwrap().writes.is_empty());
    }
}

#[tokio::test]
#[ignore = "requires isolated MatrixOne: ASTRA_TEST_DB_IT=1"]
async fn prepared_write_is_retried_only_when_its_source_is_unchanged() {
    for change in [
        "unchanged",
        "deleted",
        "corrected",
        "lost_reply",
        "lost_reply_source_deleted",
        "lost_reply_source_corrected",
        "lost_reply_source_superseded",
    ] {
        let f = fixture().await;
        let port = claim_extraction(&f).await;
        port.read_extraction_source().await.unwrap();
        let owner = {
            let mut backend = f.backend.lock().unwrap();
            if change.starts_with("lost_reply") {
                backend.inventory = Some(vec![backend.snapshot.clone()]);
                backend.lose_working_receipt = true;
            } else {
                backend.fail_working_before_write = true;
            }
            backend.owner.clone()
        };
        let prepared_content = snapshot_at_turn(&owner, &f.session, 4)["content"]
            .as_str()
            .unwrap()
            .to_owned();
        assert!(
            port.store(&prepared_content, "working", Some(&f.session), Some("T3"))
                .await
                .is_err()
        );
        f.store
            .finish_extraction(&port.claim, false, 4)
            .await
            .unwrap();
        retry_now(&f).await;
        let claim = f.store.claim(&f.user, &f.session).await.unwrap().unwrap();
        let recovered = DurableMemoriaPort {
            inner: f.inner.clone(),
            store: f.store.clone(),
            claim,
        };
        {
            let mut backend = f.backend.lock().unwrap();
            backend.fail_working_before_write = false;
            if change == "corrected" {
                let content = backend.snapshot["content"].as_str().unwrap();
                backend.snapshot["content"] =
                    json!(content.replace("Complete the final turn", "Corrected task"));
            }
            if change == "lost_reply_source_deleted" {
                backend
                    .inventory
                    .as_mut()
                    .unwrap()
                    .retain(|memory| memory["memory_id"] != "working-final");
            } else if change == "lost_reply_source_corrected" {
                let source = backend
                    .inventory
                    .as_mut()
                    .unwrap()
                    .iter_mut()
                    .find(|memory| memory["memory_id"] == "working-final")
                    .unwrap();
                source["content"] = json!(
                    source["content"]
                        .as_str()
                        .unwrap()
                        .replace("Complete the final turn", "Corrected task")
                );
            } else if change == "lost_reply_source_superseded" {
                let mut replacement = backend.snapshot.clone();
                replacement["memory_id"] = json!("a-replacement");
                replacement["content"] = json!(
                    replacement["content"]
                        .as_str()
                        .unwrap()
                        .replace("Complete the final turn", "Corrected task")
                );
                backend.inventory.as_mut().unwrap().push(replacement);
            }
        }
        if change == "deleted" {
            recovered
                .transport(true)
                .await
                .unwrap()
                .0
                .delete_confirmed_or_absent("working-final")
                .await
                .unwrap();
        }
        let source = recovered.read_extraction_source().await;
        if change == "unchanged" || change == "lost_reply" {
            let (work, _) = source.unwrap();
            let prepared = work.prepared_working.clone().unwrap();
            let mut recovered = recovered;
            recovered.claim.work = work;
            recovered.replay_prepared_working(&prepared).await.unwrap();
            assert_eq!(f.backend.lock().unwrap().writes.len(), 1);
            assert_eq!(f.backend.lock().unwrap().calls.get("working"), Some(&1));
        } else {
            assert!(source.unwrap_err().contains("uncertain outcome"));
            let status = f.store.status(&f.user, &f.session).await.unwrap();
            assert_eq!(status["extraction_issue"], "uncertain_write_source_changed");
            let audit =
                astra_services::session_memory_inventory::load_database_session_memory_inventory(
                    f.pool.get(),
                    &f.user,
                    &f.session,
                )
                .await
                .unwrap();
            assert_eq!(audit.lifecycle, Some(status.clone()));
            assert!(
                astra_services::session_memory_inventory::load_database_session_memory_inventory(
                    f.pool.get(),
                    "other-owner",
                    &f.session,
                )
                .await
                .is_err()
            );
            assert!(
                status["extraction_issue_detail"]
                    .as_str()
                    .unwrap()
                    .contains("may have succeeded")
            );
            assert_eq!(
                f.backend.lock().unwrap().writes.len(),
                usize::from(change.starts_with("lost_reply"))
            );
            assert!(
                f.store
                    .load_claim_work(&recovered.claim)
                    .await
                    .unwrap()
                    .prepared_working
                    .is_some()
            );
        }
    }
}

#[tokio::test]
#[ignore = "requires isolated MatrixOne: ASTRA_TEST_DB_IT=1"]
async fn newer_generation_can_replace_missing_uncertain_write_after_source_change() {
    for (write_visible, source_change) in [
        (false, "corrected"),
        (false, "deleted"),
        (true, "corrected"),
        (true, "different_id"),
        (false, "unchanged"),
    ] {
        let f = fixture().await;
        let port = claim_extraction(&f).await;
        port.read_extraction_source().await.unwrap();
        let content = {
            let mut backend = f.backend.lock().unwrap();
            backend.inventory = Some(vec![backend.snapshot.clone()]);
            backend.fail_working_before_write = !write_visible;
            backend.lose_working_receipt = write_visible;
            snapshot_at_turn(&backend.owner, &f.session, 4)["content"]
                .as_str()
                .unwrap()
                .to_owned()
        };
        assert!(
            port.store(&content, "working", Some(&f.session), Some("T3"))
                .await
                .is_err()
        );
        f.store
            .finish_extraction(&port.claim, false, 4)
            .await
            .unwrap();
        {
            let mut backend = f.backend.lock().unwrap();
            backend.fail_working_before_write = false;
            if source_change == "deleted" {
                backend
                    .inventory
                    .as_mut()
                    .unwrap()
                    .retain(|memory| memory["memory_id"] != "working-final");
            } else if source_change != "unchanged" {
                let original = backend
                    .inventory
                    .as_mut()
                    .unwrap()
                    .iter_mut()
                    .find(|memory| memory["memory_id"] == "working-final")
                    .unwrap();
                original["content"] = json!(
                    original["content"]
                        .as_str()
                        .unwrap()
                        .replace("Complete the final turn", "Corrected task")
                );
            }
            if source_change == "different_id" {
                let written = backend
                    .inventory
                    .as_mut()
                    .unwrap()
                    .iter_mut()
                    .find(|memory| memory["memory_id"] != "working-final")
                    .unwrap();
                written["memory_id"] = json!("00000000000000000000000000000001");
            }
        }
        sqlx::query("INSERT INTO session_context_heads (isolation_domain, owner_user_id, session_id, branch_id, completed_turn) VALUES ('server', ?, ?, 'main', 5)")
            .bind(&f.user).bind(&f.session).execute(f.pool.get()).await.unwrap();
        retry_now(&f).await;
        let mut claim = f.store.claim(&f.user, &f.session).await.unwrap().unwrap();
        claim.work = f
            .store
            .publish_recovery(
                &claim,
                json!({"session_facts":{"turn":5},"canonical":{"next_batch":0}}),
                "generation-5".into(),
                5,
            )
            .await
            .unwrap();
        let port = DurableMemoriaPort {
            inner: f.inner.clone(),
            store: f.store.clone(),
            claim,
        };
        sqlx::query("UPDATE agent_session_memory_work SET attempts = 11 WHERE user_id = ? AND session_id = ?")
            .bind(&f.user).bind(&f.session).execute(f.pool.get()).await.unwrap();
        let result = port.read_extraction_source().await;
        if !write_visible && source_change != "unchanged" {
            let error = result.unwrap_err();
            assert_eq!(
                error,
                astra_services::session_memory_lifecycle::EXTRACTION_SOURCE_RESTART
            );
            let work = f.store.load_claim_work(&port.claim).await.unwrap();
            assert!(work.prepared_working.is_none());
            assert_eq!(work.active_request.unwrap()["session_facts"]["turn"], 5);
            assert_eq!(work.completed_turn, Some(3));
            assert!(f.backend.lock().unwrap().writes.is_empty());
            f.store
                .release(
                    &port.claim,
                    error == astra_services::session_memory_lifecycle::EXTRACTION_SOURCE_RESTART,
                )
                .await
                .unwrap();
            assert_eq!(
                f.store.status(&f.user, &f.session).await.unwrap()["attempts"],
                0
            );
            let claim = f.store.claim(&f.user, &f.session).await.unwrap().unwrap();
            let mut port = DurableMemoriaPort {
                inner: f.inner.clone(),
                store: f.store.clone(),
                claim,
            };
            let (work, snapshot) = port.read_extraction_source().await.unwrap();
            if source_change == "deleted" {
                assert!(snapshot.is_none());
            } else {
                assert_eq!(
                    snapshot.as_ref().unwrap().narrative.task_spec,
                    "Corrected task"
                );
            }
            port.claim.work = work;
            let current = snapshot
                .map(|snapshot| snapshot.to_markdown())
                .unwrap_or_default();
            let scope = astra_turn_types::InferenceInvocationScope::Session {
                session_id: f.session.clone(),
                turn: 5,
                round: 0,
                operation_id: "memory_extraction".into(),
                logical_attempt: 0,
            };
            let facts = astra_turn_types::session_facts::SessionFacts {
                turn: 5,
                ..Default::default()
            };
            let memory = Arc::new(port.clone()) as Arc<dyn MemoriaPort>;
            let outcome = crate::session_memory::runner::run_extraction(
                &memory,
                &scope,
                &[json!({"role":"user","content":"Continue the corrected task"})],
                5,
                &current,
                &facts,
                &[CorrectedTaskInference],
                Duration::from_secs(1),
                1024,
                crate::session_memory::runner::ExtractionTarget::Publish,
            )
            .await;
            assert!(matches!(
                outcome,
                crate::session_memory::runner::ExtractionArtifacts::Persisted { .. }
            ));
            let backend = f.backend.lock().unwrap();
            assert_eq!(backend.writes.len(), 1);
            let written = backend.writes.values().next().unwrap()["content"]
                .as_str()
                .unwrap();
            assert!(!written.contains("Complete the final turn"));
            if source_change == "corrected" {
                assert!(written.contains("Corrected task"));
            }
            assert_ne!(backend.writes.values().next().unwrap()["content"], content);
            drop(backend);
            f.store
                .finish_extraction(&port.claim, true, 5)
                .await
                .unwrap();
            assert_eq!(
                f.store.status(&f.user, &f.session).await.unwrap()["completed_turn"],
                5
            );
        } else {
            if source_change != "unchanged" {
                assert!(result.unwrap_err().contains("uncertain outcome"));
            } else {
                assert!(result.is_ok());
            }
            let work = f.store.load_claim_work(&port.claim).await.unwrap();
            assert!(work.prepared_working.is_some());
            assert_eq!(work.active_request.unwrap()["session_facts"]["turn"], 4);
            assert_eq!(work.pending_request.unwrap()["session_facts"]["turn"], 5);
        }
    }
}

#[tokio::test]
#[ignore = "requires isolated MatrixOne: ASTRA_TEST_DB_IT=1"]
async fn changed_confirmed_snapshot_waits_for_fresh_input() {
    for corrected in [false, true] {
        let f = fixture().await;
        let port = claim_extraction(&f).await;
        port.read_extraction_source().await.unwrap();
        let content = {
            let mut backend = f.backend.lock().unwrap();
            backend.inventory = Some(vec![backend.snapshot.clone()]);
            snapshot_at_turn(&backend.owner, &f.session, 4)["content"]
                .as_str()
                .unwrap()
                .to_owned()
        };
        let receipt = port
            .store(&content, "working", Some(&f.session), Some("T3"))
            .await
            .unwrap();
        f.store
            .finish_extraction(&port.claim, false, 4)
            .await
            .unwrap();
        if corrected {
            let mut backend = f.backend.lock().unwrap();
            let entry = backend
                .inventory
                .as_mut()
                .unwrap()
                .iter_mut()
                .find(|entry| entry["memory_id"] == receipt)
                .unwrap();
            entry["content"] = json!(
                entry["content"]
                    .as_str()
                    .unwrap()
                    .replace("Complete the final turn", "Corrected task")
            );
        } else {
            port.transport(true)
                .await
                .unwrap()
                .0
                .delete_confirmed_or_absent(&receipt)
                .await
                .unwrap();
        }
        sqlx::query("INSERT INTO session_context_heads (isolation_domain, owner_user_id, session_id, branch_id, completed_turn) VALUES ('server', ?, ?, 'main', 4)")
        .bind(&f.user)
        .bind(&f.session)
        .execute(f.pool.get())
        .await
        .unwrap();
        // A second handoff must preserve the receipt until fresh input can replace it.
        f.store
            .request_finalization(&f.user, &f.session)
            .await
            .unwrap();
        let claim = f.store.claim(&f.user, &f.session).await.unwrap().unwrap();
        let recovered = DurableMemoriaPort {
            inner: f.inner.clone(),
            store: f.store.clone(),
            claim,
        };
        assert!(
            recovered
                .read_extraction_source()
                .await
                .unwrap_err()
                .contains("confirmed memory snapshot is no longer current")
        );
        let status = f.store.status(&f.user, &f.session).await.unwrap();
        assert_eq!(status["completed_turn"], 3);
        assert_eq!(status["extraction_pending"], true);
        assert_eq!(status["extraction_issue"], "confirmed_snapshot_changed");
        assert_eq!(
            f.backend
                .lock()
                .unwrap()
                .inventory
                .as_ref()
                .unwrap()
                .iter()
                .any(|memory| memory["memory_id"] == receipt),
            corrected
        );

        // A later canonical generation must not remain behind the changed write.
        f.store
            .finish_extraction(&recovered.claim, false, 4)
            .await
            .unwrap();
        sqlx::query("UPDATE session_context_heads SET completed_turn = 5 WHERE isolation_domain = 'server' AND owner_user_id = ? AND session_id = ? AND branch_id = 'main'")
            .bind(&f.user)
            .bind(&f.session)
            .execute(f.pool.get())
            .await
            .unwrap();
        retry_now(&f).await;
        let mut claim = f.store.claim(&f.user, &f.session).await.unwrap().unwrap();
        claim.work = f
            .store
            .publish_recovery(
                &claim,
                json!({"session_facts":{"turn":5},"canonical":{"next_batch":0}}),
                "generation-5".into(),
                5,
            )
            .await
            .unwrap();
        let port = DurableMemoriaPort {
            inner: f.inner.clone(),
            store: f.store.clone(),
            claim,
        };
        assert!(port.read_extraction_source().await.is_err());
        let work = f.store.load_claim_work(&port.claim).await.unwrap();
        assert_eq!(work.active_request.unwrap()["session_facts"]["turn"], 5);
        assert!(work.prepared_working.is_none());
        assert!(!work.receipts.values().any(|id| id == &receipt));
        f.store
            .finish_extraction(&port.claim, false, 4)
            .await
            .unwrap();
        retry_now(&f).await;
        let claim = f.store.claim(&f.user, &f.session).await.unwrap().unwrap();
        let mut port = DurableMemoriaPort {
            inner: f.inner.clone(),
            store: f.store.clone(),
            claim,
        };
        let (work, snapshot) = port.read_extraction_source().await.unwrap();
        assert_eq!(
            work.active_request.as_ref().unwrap()["session_facts"]["turn"],
            5
        );
        if corrected {
            assert_eq!(
                snapshot.as_ref().unwrap().narrative.task_spec,
                "Corrected task"
            );
        }
        port.claim.work = work;
        let current = snapshot
            .as_ref()
            .map(|snapshot| snapshot.to_markdown())
            .unwrap_or_default();
        let scope = astra_turn_types::InferenceInvocationScope::Session {
            session_id: f.session.clone(),
            turn: 5,
            round: 0,
            operation_id: "memory_extraction".into(),
            logical_attempt: 0,
        };
        let facts = astra_turn_types::session_facts::SessionFacts {
            turn: 5,
            ..Default::default()
        };
        let memory = Arc::new(port.clone()) as Arc<dyn MemoriaPort>;
        let result = crate::session_memory::runner::run_extraction(
            &memory,
            &scope,
            &[json!({"role":"user", "content":"Continue the task"})],
            5,
            &current,
            &facts,
            &[TestMemoryInference],
            Duration::from_secs(1),
            1024,
            crate::session_memory::runner::ExtractionTarget::Publish,
        )
        .await;
        assert!(matches!(
            result,
            crate::session_memory::runner::ExtractionArtifacts::Persisted { .. }
        ));
        let new_receipt = f
            .store
            .load_claim_work(&port.claim)
            .await
            .unwrap()
            .working_memory_id
            .unwrap();
        assert_ne!(new_receipt, receipt);
        if corrected {
            let backend = f.backend.lock().unwrap();
            assert!(backend.inventory.as_ref().unwrap().iter().any(|entry| {
                entry["memory_id"] == new_receipt
                    && entry["content"]
                        .as_str()
                        .unwrap()
                        .contains("Corrected task")
            }));
        }
        f.store
            .finish_extraction(&port.claim, true, 5)
            .await
            .unwrap();
        assert_eq!(
            f.store.status(&f.user, &f.session).await.unwrap()["completed_turn"],
            5
        );
    }
}

#[tokio::test]
#[ignore = "requires isolated MatrixOne: ASTRA_TEST_DB_IT=1"]
async fn rejected_first_write_can_restart_after_source_correction() {
    let f = fixture().await;
    let port = claim_extraction(&f).await;
    port.read_extraction_source().await.unwrap();
    let content = {
        let mut backend = f.backend.lock().unwrap();
        backend.unsupported_idempotency = true;
        snapshot_at_turn(&backend.owner, &f.session, 4)["content"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    assert!(
        port.store(&content, "working", Some(&f.session), Some("T3"))
            .await
            .is_err()
    );
    assert!(
        f.store
            .load_claim_work(&port.claim)
            .await
            .unwrap()
            .prepared_working
            .is_none()
    );
    f.store
        .finish_extraction(&port.claim, false, 4)
        .await
        .unwrap();
    {
        let mut backend = f.backend.lock().unwrap();
        backend.unsupported_idempotency = false;
        let corrected = backend.snapshot["content"]
            .as_str()
            .unwrap()
            .replace("Complete the final turn", "Corrected task");
        backend.snapshot["content"] = json!(corrected);
    }
    retry_now(&f).await;
    let claim = f.store.claim(&f.user, &f.session).await.unwrap().unwrap();
    let port = DurableMemoriaPort {
        inner: f.inner.clone(),
        store: f.store.clone(),
        claim,
    };
    assert!(port.read_extraction_source().await.is_err());
    let (_, snapshot) = port.read_extraction_source().await.unwrap();
    assert!(snapshot.unwrap().to_markdown().contains("Corrected task"));
    let corrected = content.replace("Complete the final turn", "Corrected task");
    port.store(&corrected, "working", Some(&f.session), Some("T3"))
        .await
        .unwrap();
    f.store
        .finish_extraction(&port.claim, true, 4)
        .await
        .unwrap();
    assert_eq!(
        f.store.status(&f.user, &f.session).await.unwrap()["completed_turn"],
        4
    );
}

#[tokio::test]
#[ignore = "requires isolated MatrixOne: ASTRA_TEST_DB_IT=1"]
async fn undispatched_write_can_restart_after_source_correction() {
    let f = fixture().await;
    let port = claim_extraction(&f).await;
    port.read_extraction_source().await.unwrap();
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let address = socket.local_addr().unwrap();
    let mut transport = f.inner.resolve_tool_transport(true).await.unwrap().unwrap();
    transport.base_url = format!("http://{address}");
    let unavailable = DurableMemoriaPort {
        inner: Arc::new(HttpMemoriaPort::from_transport(transport)),
        store: f.store.clone(),
        claim: port.claim.clone(),
    };
    let content = snapshot_at_turn(&f.backend.lock().unwrap().owner, &f.session, 4)["content"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(
        unavailable
            .store(&content, "working", Some(&f.session), Some("T3"))
            .await
            .is_err()
    );
    drop(socket);
    assert!(
        f.store
            .load_claim_work(&port.claim)
            .await
            .unwrap()
            .prepared_working
            .is_none()
    );
    f.store
        .finish_extraction(&port.claim, false, 4)
        .await
        .unwrap();
    {
        let mut backend = f.backend.lock().unwrap();
        backend.snapshot["content"] = json!(
            backend.snapshot["content"]
                .as_str()
                .unwrap()
                .replace("Complete the final turn", "Corrected task")
        );
    }
    retry_now(&f).await;
    let claim = f.store.claim(&f.user, &f.session).await.unwrap().unwrap();
    let port = DurableMemoriaPort {
        inner: f.inner.clone(),
        store: f.store.clone(),
        claim,
    };
    assert!(port.read_extraction_source().await.is_err());
    let (_, snapshot) = port.read_extraction_source().await.unwrap();
    assert!(snapshot.unwrap().to_markdown().contains("Corrected task"));
    let corrected = content.replace("Complete the final turn", "Corrected task");
    port.store(&corrected, "working", Some(&f.session), Some("T3"))
        .await
        .unwrap();
    f.store
        .finish_extraction(&port.claim, true, 4)
        .await
        .unwrap();
    assert_eq!(
        f.store.status(&f.user, &f.session).await.unwrap()["completed_turn"],
        4
    );
}

#[tokio::test]
#[ignore = "requires isolated MatrixOne: ASTRA_TEST_DB_IT=1"]
async fn rejected_write_defers_retry_after_source_correction() {
    use crate::session_memory::runner::{ExtractionArtifacts, ExtractionTarget, run_extraction};
    let f = fixture().await;
    let port = claim_extraction(&f).await;
    port.read_extraction_source().await.unwrap();
    {
        let mut backend = f.backend.lock().unwrap();
        backend.unsupported_idempotency = true;
        backend.correct_after_unsupported = true;
    }
    let scope = astra_turn_types::InferenceInvocationScope::Session {
        session_id: f.session.clone(),
        turn: 4,
        round: 0,
        operation_id: "memory_extraction".into(),
        logical_attempt: 0,
    };
    let memoria = Arc::new(port) as Arc<dyn MemoriaPort>;
    let result = run_extraction(
        &memoria,
        &scope,
        &[json!({"role":"user", "content":"Complete the final turn"})],
        4,
        "",
        &Default::default(),
        &[TestMemoryInference],
        Duration::from_secs(1),
        1024,
        ExtractionTarget::Publish,
    )
    .await;
    assert!(matches!(result, ExtractionArtifacts::PersistFailed { .. }));
    let backend = f.backend.lock().unwrap();
    assert!(backend.writes.is_empty());
    assert!(
        backend.snapshot["content"]
            .as_str()
            .unwrap()
            .contains("Corrected task")
    );
}

#[tokio::test]
#[ignore = "requires isolated MatrixOne: ASTRA_TEST_DB_IT=1"]
async fn unsupported_retry_does_not_clear_an_earlier_uncertain_write() {
    let f = fixture().await;
    let port = claim_extraction(&f).await;
    port.read_extraction_source().await.unwrap();
    let content = {
        let mut backend = f.backend.lock().unwrap();
        backend.fail_working_before_write = true;
        snapshot_at_turn(&backend.owner, &f.session, 4)["content"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    assert!(
        port.store(&content, "working", Some(&f.session), Some("T3"))
            .await
            .is_err()
    );
    f.store
        .finish_extraction(&port.claim, false, 4)
        .await
        .unwrap();
    {
        let mut backend = f.backend.lock().unwrap();
        backend.fail_working_before_write = false;
        backend.unsupported_idempotency = true;
    }
    retry_now(&f).await;
    let claim = f.store.claim(&f.user, &f.session).await.unwrap().unwrap();
    let port = DurableMemoriaPort {
        inner: f.inner.clone(),
        store: f.store.clone(),
        claim,
    };
    assert!(
        port.store(&content, "working", Some(&f.session), Some("T3"))
            .await
            .is_err()
    );
    assert!(
        f.store
            .load_claim_work(&port.claim)
            .await
            .unwrap()
            .prepared_working
            .is_some()
    );
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let address = socket.local_addr().unwrap();
    let mut transport = f.inner.resolve_tool_transport(true).await.unwrap().unwrap();
    transport.base_url = format!("http://{address}");
    let unavailable = DurableMemoriaPort {
        inner: Arc::new(HttpMemoriaPort::from_transport(transport)),
        store: f.store.clone(),
        claim: port.claim.clone(),
    };
    assert!(
        unavailable
            .store(&content, "working", Some(&f.session), Some("T3"))
            .await
            .is_err()
    );
    drop(socket);
    assert!(
        f.store
            .load_claim_work(&port.claim)
            .await
            .unwrap()
            .prepared_working
            .is_some()
    );
}

#[tokio::test]
#[ignore = "requires isolated MatrixOne: ASTRA_TEST_DB_IT=1"]
async fn extraction_source_requires_complete_bounded_inventory() {
    for noise_count in [64, 4096] {
        let f = fixture().await;
        let port = claim_extraction(&f).await;
        {
            let mut backend = f.backend.lock().unwrap();
            let mut rows: Vec<Value> = (0..noise_count).map(|i| json!({
                "memory_id":format!("{:032x}", u128::MAX - i), "user_id":backend.owner,
                "session_id":backend.session, "memory_type":"working", "content":"other working memory"
            })).collect();
            let mut snapshot = backend.snapshot.clone();
            snapshot["memory_id"] = json!("00000000000000000000000000000000");
            rows.push(snapshot);
            backend.inventory = Some(rows);
        }
        let result = port.read_extraction_source().await;
        if noise_count == 64 {
            let (work, snapshot) = result.unwrap();
            assert!(
                snapshot
                    .unwrap()
                    .to_markdown()
                    .contains("Complete the final turn")
            );
            assert!(
                work.active_request.unwrap()["canonical"]["source_fingerprint"]
                    .as_str()
                    .unwrap()
                    .starts_with("00000000000000000000000000000000:")
            );
        } else {
            assert!(result.unwrap_err().contains("bounded inventory"));
            let work = f.store.load_claim_work(&port.claim).await.unwrap();
            assert!(
                work.active_request.unwrap()["canonical"]
                    .get("source_fingerprint")
                    .is_none()
            );
        }
    }
}

#[tokio::test]
#[ignore = "requires isolated MatrixOne: ASTRA_TEST_DB_IT=1"]
async fn empty_snapshot_is_a_valid_incremental_baseline() {
    let f = fixture().await;
    f.backend.lock().unwrap().working_active = false;
    let head = json!({
        "schema_version":1,
        "key":{"schema_version":1,"isolation_domain":"server","owner_user_id":f.user,"session_id":f.session,"branch_id":"main"},
        "cursor":{"schema_version":1,"owner_id":f.user,"session_id":f.session,"branch_id":"main","completed_turn":4,"journal_event_seq":4,"conversation_seq":4,"canonical_root_hash":"root","projection_schema":1,"compaction_generation":0},
        "latest_manifest_root":"manifest","total_canonical_bytes":0,"total_message_count":0,"writer_epoch":1
    });
    f.store
        .publish(
            &f.user,
            &f.session,
            json!({"session_facts":{"turn":4},"canonical":{"head":head,"next_batch":0}}),
            "generation-4".into(),
        )
        .await
        .unwrap();
    f.store
        .request_extraction(&f.user, &f.session)
        .await
        .unwrap();
    let claim = f.store.claim(&f.user, &f.session).await.unwrap().unwrap();
    let port = DurableMemoriaPort {
        inner: f.inner.clone(),
        store: f.store.clone(),
        claim,
    };
    assert!(port.read_extraction_source().await.unwrap().1.is_none());
    f.store
        .finish_extraction(&port.claim, true, 4)
        .await
        .unwrap();
    f.store
        .publish(
            &f.user,
            &f.session,
            json!({"session_facts":{"turn":5},"canonical":{"head":head,"next_batch":0}}),
            "generation-5".into(),
        )
        .await
        .unwrap();
    f.store
        .request_extraction(&f.user, &f.session)
        .await
        .unwrap();
    let claim = f.store.claim(&f.user, &f.session).await.unwrap().unwrap();
    let port = DurableMemoriaPort {
        inner: f.inner.clone(),
        store: f.store.clone(),
        claim,
    };
    let (work, _) = port.read_extraction_source().await.unwrap();
    let baseline = work.completed_source.unwrap();
    assert_eq!(baseline.head.cursor.completed_turn, 4);
    assert_eq!(baseline.snapshot_fingerprint, "");
    assert_eq!(
        work.active_request.unwrap()["canonical"]["source_fingerprint"],
        ""
    );

    // A newly created snapshot invalidates the absent baseline rather than
    // allowing the old head to be skipped.
    f.backend.lock().unwrap().working_active = true;
    assert!(port.read_extraction_source().await.is_err());
    let (work, _) = port.read_extraction_source().await.unwrap();
    assert_ne!(
        work.active_request.unwrap()["canonical"]["source_fingerprint"],
        ""
    );
}

async fn close_session(f: &Fixture) {
    use astra_services::auth::{DatabaseSessionService, SessionService, SessionUpdateRequestData};
    DatabaseSessionService::new(MatrixOneSettings::from_env())
        .with_pool(f.pool.clone())
        .update_session(
            f.session.clone(),
            f.user.clone(),
            SessionUpdateRequestData {
                title: None,
                metadata: None,
                metadata_patch: None,
                status: Some("closed".into()),
            },
        )
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "requires isolated MatrixOne: ASTRA_TEST_DB_IT=1"]
async fn slow_stale_snapshot_delete_does_not_hold_turn_admission() {
    use astra_services::{
        AcquireWriterAndReserveTurnOutcome, DatabaseSessionContextCoordinator,
        SessionContextCoordinator,
    };
    use astra_turn_types::{
        ActorContextV1, ActorKindV1, AuthorityEpochsV1, SessionKeyV1, SessionSurfaceV1,
    };

    let f = fixture().await;
    f.store
        .request_finalization(&f.user, &f.session)
        .await
        .unwrap();
    let claim = f.store.claim(&f.user, &f.session).await.unwrap().unwrap();
    f.store
        .with_fenced_state(&f.user, &f.session, Some(&claim.token), false, |work| {
            Box::pin(async move {
                work.working_memory_id = Some("current".into());
                Ok(())
            })
        })
        .await
        .unwrap();
    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    {
        let mut backend = f.backend.lock().unwrap();
        let mut stale = snapshot_at_turn(&backend.owner, &f.session, 2);
        stale["memory_id"] = json!("stale");
        let mut current = snapshot_at_turn(&backend.owner, &f.session, 3);
        current["memory_id"] = json!("current");
        backend.inventory = Some(vec![stale, current]);
        backend.delete_gate = Some((started.clone(), release.clone()));
    }
    let port = DurableMemoriaPort {
        inner: f.inner.clone(),
        store: f.store.clone(),
        claim,
    };
    let deletion = tokio::spawn(async move { port.delete("stale").await });
    tokio::time::timeout(Duration::from_secs(5), started.notified())
        .await
        .unwrap();

    let coordinator = DatabaseSessionContextCoordinator::new(f.pool.clone());
    let key = SessionKeyV1::owner_session("server", &f.user, &f.session, "main");
    let actor = ActorContextV1::owner_user(
        &f.user,
        "memory-cleanup-test",
        ActorKindV1::Server,
        SessionSurfaceV1::Server,
        None,
        AuthorityEpochsV1::default(),
    );
    let admission = tokio::time::timeout(
        Duration::from_secs(5),
        coordinator.acquire_writer_and_reserve_turn(
            &key,
            None,
            &actor,
            Duration::from_secs(30),
            "writer",
            "turn",
            None,
        ),
    )
    .await
    .unwrap()
    .unwrap();
    release.notify_one();
    assert!(
        deletion.await.unwrap().is_ok(),
        "delete timed out waiting for turn admission"
    );
    let AcquireWriterAndReserveTurnOutcome::Ready { lease, .. } = admission else {
        panic!("follow-up turn was not admitted: {admission:?}");
    };
    coordinator.release_writer(&lease).await.unwrap();
}
async fn attempt(f: &Fixture) -> crate::turn::cloud::session_end_governance::SessionEndReport {
    retry_now(f).await;
    // Each attempt constructs a fresh service and transport to model restart.
    let store = SessionMemoryLifecycleStore::new(f.pool.clone());
    let claim = store.claim(&f.user, &f.session).await.unwrap().unwrap();
    let mut port = DurableMemoriaPort {
        inner: f.inner.clone(),
        store,
        claim,
    };
    let plan = port.prepare_plan().await.unwrap();
    port.claim.work.plan = Some(serde_json::to_value(&plan).unwrap());
    let report = crate::turn::cloud::session_end_governance::run_session_end_governance(
        &plan.facts,
        &f.session,
        &port,
    )
    .await
    .unwrap();
    port.finish_governance(&report).await.unwrap();
    report
}

#[tokio::test]
#[ignore = "requires isolated MatrixOne: ASTRA_TEST_DB_IT=1"]
async fn finalized_discovery_survives_expired_working_snapshot_without_recreating_memory() {
    let f = fixture().await;
    let facts = astra_turn_types::session_facts::SessionFacts {
        turn: 3,
        active_files: vec![astra_turn_types::session_facts::FileEntry {
            path: "src/lib.rs".into(),
            last_action: "write".into(),
            turn: 3,
        }],
        ..Default::default()
    };
    f.store
        .with_fenced_state(&f.user, &f.session, None, true, move |work| {
            Box::pin(async move {
                work.latest_facts = Some(serde_json::to_value(facts).unwrap());
                work.working_memory_id = Some("working-final".into());
                work.finalize_requested = true;
                work.finalize_turn = None;
                Ok(())
            })
        })
        .await
        .unwrap();
    assert!(attempt(&f).await.consolidation_complete());
    assert!(f.backend.lock().unwrap().working_active);
    // The backend may archive or the user may delete this temporary entry.
    f.backend.lock().unwrap().working_active = false;
    close_session(&f).await;
    assert!(attempt(&f).await.consolidation_complete());
    assert_eq!(f.backend.lock().unwrap().calls.get("episodic"), Some(&1));
    assert_eq!(
        f.store.status(&f.user, &f.session).await.unwrap()["pending"],
        false
    );
}

#[tokio::test]
#[ignore = "requires isolated MatrixOne: ASTRA_TEST_DB_IT=1"]
async fn restart_retries_lost_write_and_purge_receipts_without_duplicate_episodes_or_scenes() {
    let f = fixture().await;
    {
        let mut backend = f.backend.lock().unwrap();
        backend.lose_episode_receipt = true;
        backend.lose_delete_receipt = true;
        backend.fail_reflection = true;
        backend.lose_scene_receipt = true;
    }
    close_session(&f).await;
    let first = attempt(&f).await;
    assert!(first.working_retained_due_to_episode_failure);
    assert!(first.reflection_failed);
    assert!(f.backend.lock().unwrap().working_active);
    let second = attempt(&f).await;
    assert!(second.working_purge_failed);
    assert_eq!(second.scene_persist_failures, 1);
    let third = attempt(&f).await;
    assert!(third.consolidation_complete());
    assert_eq!(third.scene_persist_failures, 0);
    let status = f.store.status(&f.user, &f.session).await.unwrap();
    assert_eq!(status["pending"], false);
    assert_eq!(status["consolidation_complete"], true);
    assert_eq!(status["optional_complete"], true);
    let sqlx::types::Json(work): sqlx::types::Json<SessionMemoryWork> = sqlx::query_scalar(
        "SELECT state_json FROM agent_session_memory_work WHERE user_id=? AND session_id=?",
    )
    .bind(&f.user)
    .bind(&f.session)
    .fetch_one(f.pool.get())
    .await
    .unwrap();
    assert!(work.plan.is_none());
    assert!(work.reflection.is_none());
    assert!(work.receipts.is_empty());
    assert!(work.purged_ids.is_empty());
    assert!(work.active_request.is_none());
    assert!(work.pending_request.is_none());
    assert!(work.latest_facts.is_some());
    assert!(work.last_report.is_some());
    // A repeated close/exit must not need the retired inventory or repeat HTTP.
    f.store
        .request_finalization(&f.user, &f.session)
        .await
        .unwrap();
    assert!(f.store.claim(&f.user, &f.session).await.unwrap().is_none());
    let backend = f.backend.lock().unwrap();
    assert_eq!(backend.writes.len(), 2);
    assert_eq!(backend.calls["episodic"], 2);
    assert_eq!(backend.calls["semantic"], 2);
    assert_eq!(backend.calls["delete"], 2);
    assert_eq!(backend.calls["reflect"], 2);
    assert_eq!(backend.calls["list"], 1);
}

#[tokio::test]
#[ignore = "requires isolated MatrixOne: ASTRA_TEST_DB_IT=1"]
async fn optional_retry_preserves_consolidation_and_follow_up_invalidates_old_purge_plan() {
    let f = fixture().await;
    f.backend.lock().unwrap().fail_reflection = true;
    close_session(&f).await;
    let report = attempt(&f).await;
    assert!(report.consolidation_complete());
    assert!(report.reflection_failed);
    let status = f.store.status(&f.user, &f.session).await.unwrap();
    assert_eq!(status["consolidation_complete"], true);
    assert_eq!(status["optional_complete"], false);
    let sqlx::types::Json(work): sqlx::types::Json<SessionMemoryWork> = sqlx::query_scalar(
        "SELECT state_json FROM agent_session_memory_work WHERE user_id=? AND session_id=?",
    )
    .bind(&f.user)
    .bind(&f.session)
    .fetch_one(f.pool.get())
    .await
    .unwrap();
    assert!(
        work.plan.is_some(),
        "optional retry still needs its frozen inputs"
    );
    assert!(!work.receipts.is_empty());
    let report = attempt(&f).await;
    assert!(report.consolidation_complete());
    {
        let backend = f.backend.lock().unwrap();
        assert_eq!(backend.calls["episodic"], 1);
        assert_eq!(backend.calls["delete"], 1);
    }
    let f = fixture().await;
    f.store
        .request_finalization(&f.user, &f.session)
        .await
        .unwrap();
    let claim = f.store.claim(&f.user, &f.session).await.unwrap().unwrap();
    let mut port = DurableMemoriaPort {
        inner: f.inner.clone(),
        store: f.store.clone(),
        claim,
    };
    let plan = port.prepare_plan().await.unwrap();
    port.claim.work.plan = Some(serde_json::to_value(&plan).unwrap());
    f.store
        .publish(
            &f.user,
            &f.session,
            json!({"session_facts":{"turn":4}}),
            "generation-4".into(),
        )
        .await
        .unwrap();
    assert!(port.purge_working(&f.session).await.is_err());
    assert!(f.backend.lock().unwrap().working_active);
    assert!(!f.backend.lock().unwrap().calls.contains_key("delete"));
}

struct Healthy;
#[async_trait::async_trait]
impl crate::HealthChecker for Healthy {
    async fn database_healthy(&self) -> bool {
        true
    }
}

#[tokio::test]
#[ignore = "requires isolated MatrixOne: ASTRA_TEST_DB_IT=1"]
async fn public_exit_close_and_status_routes_preserve_ownership_and_durable_handoff() {
    use astra_services::{
        AuthService, DatabaseAuthService, SessionService,
        auth::{
            AuthLoginRequestData, AuthRegisterRequestData, DatabaseSessionService,
            SessionCreateRequestData,
        },
    };
    use axum::body::{Body, to_bytes};
    use axum::http::Request;
    use tower::ServiceExt;
    let mut f = fixture().await;
    let transport = f.inner.resolve_tool_transport(true).await.unwrap().unwrap();
    let settings = MatrixOneSettings::from_env();
    let auth = Arc::new(
        DatabaseAuthService::new(
            settings.clone(),
            astra_core::JwtSettings {
                secret_key: "fixture-jwt-secret".into(),
                algorithm: "HS256".into(),
                access_token_expire_minutes: 15,
                refresh_token_expire_days: 7,
            },
        )
        .with_pool(f.pool.clone())
        .with_encryptor(
            astra_services::FernetTokenEncryptor::new("fixture-token-encryption").unwrap(),
        )
        .with_memoria_settings(&astra_core::MemoriaSettings {
            base_url: transport.base_url.clone(),
            master_key: Some("fixture-deployment-key".into()),
            self_hosted_master_access: true,
            issuer: None,
            web_url: None,
        })
        .unwrap(),
    );
    let username = format!("user_{}", uuid::Uuid::new_v4().simple());
    let user = auth
        .register(AuthRegisterRequestData {
            username: username.clone(),
            email: format!("{username}@example.test"),
            password: "fixture-passphrase".into(),
            display_name: None,
        })
        .await
        .unwrap();
    let tokens = auth
        .login(AuthLoginRequestData {
            username,
            password: "fixture-passphrase".into(),
        })
        .await
        .unwrap();
    let sessions = Arc::new(DatabaseSessionService::new(settings).with_pool(f.pool.clone()));
    let session = sessions
        .create_session(
            user.user_id.clone(),
            SessionCreateRequestData {
                agent_id: None,
                title: Some("Finalization regression".into()),
                metadata: None,
            },
        )
        .await
        .unwrap();
    f.user = user.user_id.clone();
    f.session = session.session_id.clone();
    {
        let mut backend = f.backend.lock().unwrap();
        backend.owner = f.user.clone();
        backend.session = f.session.clone();
        backend.snapshot = snapshot(&f.user, &f.session);
    }
    f.store.publish(&f.user,&f.session,json!({"session_facts":astra_turn_types::session_facts::SessionFacts {turn:3,..Default::default()}}),"generation-3".into()).await.unwrap();
    f.store
        .request_extraction(&f.user, &f.session)
        .await
        .unwrap();
    let claim = f.store.claim(&f.user, &f.session).await.unwrap().unwrap();
    f.store.finish_extraction(&claim, true, 3).await.unwrap();
    let state = crate::AppState::new(crate::ServiceInfo::default(), Arc::new(Healthy))
        .with_shared_pool(f.pool.clone())
        .with_auth_service(auth)
        .with_session_service(sessions.clone())
        .with_memoria_config(transport.base_url, Some("fixture-deployment-key".into()))
        .with_self_hosted_memoria_fallback(true);
    let app = crate::build_app(state.clone());
    let request = Request::builder()
        .method("POST")
        .uri(format!("/sessions/{}/memory/finalize", f.session))
        .header("authorization", format!("Bearer {}", tokens.access_token))
        .body(Body::empty())
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 4096).await.unwrap()).unwrap();
    assert_eq!(body["accepted"], true);
    tokio::time::timeout(
        std::time::Duration::from_secs(1),
        state.session_memory_wakeup.notified(),
    )
    .await
    .expect("finalize must wake idle recovery after committing");
    assert_eq!(
        sessions
            .get_session(f.session.clone(), f.user.clone())
            .await
            .unwrap()
            .status,
        "active"
    );
    let request = Request::builder()
        .method("POST")
        .uri(format!("/sessions/{}/close", f.session))
        .header("authorization", format!("Bearer {}", tokens.access_token))
        .body(Body::empty())
        .unwrap();
    assert_eq!(
        app.clone().oneshot(request).await.unwrap().status(),
        StatusCode::OK
    );
    assert_eq!(
        sessions
            .get_session(f.session.clone(), f.user.clone())
            .await
            .unwrap()
            .status,
        "closed"
    );
    tokio::time::timeout(
        std::time::Duration::from_secs(1),
        state.session_memory_wakeup.notified(),
    )
    .await
    .expect("close must wake idle recovery after committing");
    crate::server::session_memory_runtime::drive_session_memory_work(
        &state, &f.store, &f.user, &f.session,
    )
    .await
    .unwrap();
    let request = Request::builder()
        .uri(format!("/sessions/{}/memory/status", f.session))
        .header("authorization", format!("Bearer {}", tokens.access_token))
        .body(Body::empty())
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 4096).await.unwrap()).unwrap();
    assert_eq!(body["pending"], false);
    assert_eq!(body["consolidation_complete"], true);
    let request = Request::builder()
        .method("POST")
        .uri(format!("/sessions/{}/memory/finalize", f.session))
        .body(Body::empty())
        .unwrap();
    assert_eq!(
        app.oneshot(request).await.unwrap().status(),
        StatusCode::UNAUTHORIZED
    );
}

#[tokio::test]
#[ignore = "requires isolated MatrixOne: ASTRA_TEST_DB_IT=1"]
async fn new_session_consolidates_recent_open_session_without_closing_it() {
    use astra_services::{
        AcquireWriterAndReserveTurnOutcome, AuthService, DatabaseAuthService,
        DatabaseSessionContextCoordinator, SessionContextCoordinator, SessionService,
        auth::{
            AuthLoginRequestData, AuthRegisterRequestData, DatabaseSessionService,
            SessionCreateRequestData,
        },
    };
    use astra_turn_types::{
        ActorContextV1, ActorKindV1, AuthorityEpochsV1, CANONICAL_TURN_DELTA_SCHEMA_VERSION,
        CanonicalDeltaModeV1, CanonicalTurnDeltaV1, SessionKeyV1, SessionSurfaceV1,
    };
    use axum::{body::Body, http::Request};
    use tower::ServiceExt;

    let f = fixture().await;
    astra_services::resource_governor::DatabaseResourceGovernor::new(f.pool.clone())
        .ensure_tables()
        .await
        .unwrap();
    let transport = f.inner.resolve_tool_transport(true).await.unwrap().unwrap();
    let settings = MatrixOneSettings::from_env();
    let encryptor =
        Arc::new(astra_services::FernetTokenEncryptor::new("fixture-token-encryption").unwrap());
    let model_id = uuid::Uuid::new_v4().to_string();
    sqlx::query("INSERT INTO infra_llm_models (model_id,model_name,provider,base_url,is_active,context_window,api_key_encrypted,input_modalities,output_modalities,supported_parameters,pricing,tags,quirks) VALUES (?, ?, 'openai', ?, 0, 128000, ?, '[\"text\"]', '[\"text\"]', '[]', '{}', '[\"selector\"]', '{}')")
        .bind(&model_id).bind(format!("memory-test-{model_id}"))
        .bind(format!("{}/v1", transport.base_url))
        .bind(encryptor.encrypt("fixture-model-key").unwrap())
        .execute(f.pool.get()).await.unwrap();
    let auth = Arc::new(
        DatabaseAuthService::new(
            settings.clone(),
            astra_core::JwtSettings {
                secret_key: "fixture-jwt-secret".into(),
                algorithm: "HS256".into(),
                access_token_expire_minutes: 15,
                refresh_token_expire_days: 7,
            },
        )
        .with_pool(f.pool.clone())
        .with_encryptor((*encryptor).clone())
        .with_memoria_settings(&astra_core::MemoriaSettings {
            base_url: transport.base_url.clone(),
            master_key: Some("fixture-deployment-key".into()),
            self_hosted_master_access: true,
            issuer: None,
            web_url: None,
        })
        .unwrap(),
    );
    let username = format!("user_{}", uuid::Uuid::new_v4().simple());
    let user = auth
        .register(AuthRegisterRequestData {
            username: username.clone(),
            email: format!("{username}@example.test"),
            password: "fixture-passphrase".into(),
            display_name: None,
        })
        .await
        .unwrap();
    let tokens = auth
        .login(AuthLoginRequestData {
            username,
            password: "fixture-passphrase".into(),
        })
        .await
        .unwrap();
    let sessions = Arc::new(DatabaseSessionService::new(settings).with_pool(f.pool.clone()));
    let source = sessions
        .create_session(
            user.user_id.clone(),
            SessionCreateRequestData {
                agent_id: None,
                title: None,
                metadata: None,
            },
        )
        .await
        .unwrap()
        .session_id;
    {
        let mut backend = f.backend.lock().unwrap();
        backend.owner = user.user_id.clone();
        backend.session = source.clone();
        // A prior same-turn snapshot need not contain every piece of evidence.
        // Recovery must still process the full committed canonical head.
        backend.inventory = Some(vec![snapshot_at_turn(&user.user_id, &source, 1)]);
        backend.working_active = false;
    }
    let coordinator = DatabaseSessionContextCoordinator::new(f.pool.clone());
    let key = SessionKeyV1::owner_session("server", &user.user_id, &source, "main");
    let actor = ActorContextV1::owner_user(
        &user.user_id,
        "memory-test",
        ActorKindV1::Server,
        SessionSurfaceV1::Server,
        None,
        AuthorityEpochsV1::default(),
    );
    let AcquireWriterAndReserveTurnOutcome::Ready { lease, reservation } = coordinator
        .acquire_writer_and_reserve_turn(
            &key,
            None,
            &actor,
            Duration::from_secs(30),
            "writer",
            "turn",
            None,
        )
        .await
        .unwrap()
    else {
        panic!("writer unavailable")
    };
    let mut initial_messages = vec![
        json!({"role":"user", "content":"EARLY-PREFERENCE: Please prefer concise answers for future reviews."}),
    ];
    initial_messages.extend(
        (0..65).map(|index| json!({"role":"user", "content":format!("Continue step {index}")})),
    );
    initial_messages
        .push(json!({"role":"user", "content":format!("Background: {}", "x".repeat(45_000))}));
    coordinator
        .commit_turn(
            &reservation,
            CanonicalTurnDeltaV1 {
                schema_version: CANONICAL_TURN_DELTA_SCHEMA_VERSION,
                completed_turn: 1,
                journal_event_seq: 1,
                conversation_seq: 1,
                compaction_generation: 0,
                config_version_id: None,
                mode: CanonicalDeltaModeV1::Append,
                logical_segments: vec![initial_messages],
            },
            "commit",
        )
        .await
        .unwrap();
    coordinator.release_writer(&lease).await.unwrap();

    // A separate branch must neither become the memory input nor advance the
    // canonical watermark used to admit and settle the main Session.
    sqlx::query("INSERT INTO session_context_heads (isolation_domain, owner_user_id, session_id, branch_id, completed_turn, head_json) SELECT isolation_domain, owner_user_id, session_id, 'other', 100, head_json FROM session_context_heads WHERE isolation_domain = 'server' AND owner_user_id = ? AND session_id = ? AND branch_id = 'main'")
        .bind(&user.user_id)
        .bind(&source)
        .execute(f.pool.get())
        .await
        .unwrap();

    // Completed newer Sessions must not consume the discovery window and
    // permanently hide the older unextracted source.
    let newer: Vec<String> = (0..33).map(|_| uuid::Uuid::new_v4().to_string()).collect();
    let mut sessions_insert = sqlx::QueryBuilder::<sqlx::MySql>::new(
        "INSERT INTO agent_sessions (user_id,session_id,status,last_active_at) ",
    );
    sessions_insert.push_values(&newer, |mut row, id| {
        row.push_bind(&user.user_id)
            .push_bind(id)
            .push_bind("active")
            .push("DATE_ADD(NOW(6), INTERVAL 1 SECOND)");
    });
    sessions_insert.build().execute(f.pool.get()).await.unwrap();
    let mut heads_insert = sqlx::QueryBuilder::<sqlx::MySql>::new(
        "INSERT INTO session_context_heads (isolation_domain,owner_user_id,session_id,branch_id,completed_turn) ",
    );
    heads_insert.push_values(&newer, |mut row, id| {
        row.push_bind("server")
            .push_bind(&user.user_id)
            .push_bind(id)
            .push_bind("main")
            .push_bind(1_i64);
    });
    heads_insert.build().execute(f.pool.get()).await.unwrap();
    let mut work_insert = sqlx::QueryBuilder::<sqlx::MySql>::new(
        "INSERT INTO agent_session_memory_work (user_id,session_id,state_json,complete) ",
    );
    work_insert.push_values(&newer, |mut row, id| {
        row.push_bind(&user.user_id)
            .push_bind(id)
            .push_bind(sqlx::types::Json(json!({"completed_turn":1})))
            .push_bind(true);
    });
    work_insert.build().execute(f.pool.get()).await.unwrap();
    // A valid work record with no completed turn serializes this field as
    // JSON null. MatrixOne must not be asked to cast the text "null".
    sqlx::query(
        "UPDATE agent_session_memory_work SET state_json = ? WHERE user_id = ? AND session_id = ?",
    )
    .bind(sqlx::types::Json(json!({"completed_turn":null})))
    .bind(&user.user_id)
    .bind(newer.last().unwrap())
    .execute(f.pool.get())
    .await
    .unwrap();

    let template = crate::turn::cloud::memoria_compact::UserScopedMemoriaPort::template(
        auth.memoria_credentials().unwrap(),
    )
    .with_self_hosted_fallback(transport.base_url.clone(), "fixture-deployment-key".into());
    let runtime = Arc::new(
        crate::MatrixCloudRuntime::attach(f.pool.clone(), "memory-test").with_encryptor(
            encryptor.clone(),
            Some(Arc::new(template.clone())),
            Arc::new(
                astra_services::DatabaseModelService::new(
                    f.pool.settings().clone(),
                    encryptor.clone(),
                )
                .with_pool(f.pool.clone()),
            ),
        ),
    );
    let journal = tempfile::TempDir::new().unwrap();
    let _guard = astra_services::session_journal::JournalDirGuard::new(journal.path());
    let mut state = crate::AppState::new(crate::ServiceInfo::default(), Arc::new(Healthy))
        .with_shared_pool(f.pool.clone())
        .with_auth_service(auth)
        .with_session_service(sessions.clone())
        .with_memoria_config(transport.base_url, Some("fixture-deployment-key".into()))
        .with_self_hosted_memoria_fallback(true)
        .with_matrix_cloud_runtime(Some(runtime));

    // Rejected provider candidates must not permanently hide the first
    // authorized session on the next discovery page.
    let owner = astra_services::runs::ProviderRunOwner {
        provider_id: "fixture-provider".into(),
        provider_scope_id: "fixture-workspace".into(),
    };
    let provider_metadata = |proof: String| {
        sqlx::types::Json(json!({
            "__astra_provider_scope_owner_v1": owner,
            "__astra_provider_scope_proof_v1": proof,
        }))
    };
    let proof = state.fernet_encryptor.sign_provider_session_scope(
        &user.user_id,
        &source,
        &owner.provider_id,
        &owner.provider_scope_id,
    );
    sqlx::query("UPDATE agent_sessions SET metadata = ? WHERE user_id = ? AND session_id = ?")
        .bind(provider_metadata(proof))
        .bind(&user.user_id)
        .bind(&source)
        .execute(f.pool.get())
        .await
        .unwrap();
    let rejected: Vec<String> = (0..33).map(|_| uuid::Uuid::new_v4().to_string()).collect();
    let mut rejected_sessions = sqlx::QueryBuilder::<sqlx::MySql>::new(
        "INSERT INTO agent_sessions (user_id,session_id,status,last_active_at,metadata) ",
    );
    rejected_sessions.push_values(&rejected, |mut row, id| {
        row.push_bind(&user.user_id)
            .push_bind(id)
            .push_bind("active")
            .push("DATE_SUB(NOW(6), INTERVAL 10 SECOND)")
            .push_bind(provider_metadata("A".repeat(43)));
    });
    rejected_sessions
        .build()
        .execute(f.pool.get())
        .await
        .unwrap();
    let mut rejected_heads = sqlx::QueryBuilder::<sqlx::MySql>::new(
        "INSERT INTO session_context_heads (isolation_domain,owner_user_id,session_id,branch_id,completed_turn) ",
    );
    rejected_heads.push_values(&rejected, |mut row, id| {
        row.push_bind("server")
            .push_bind(&user.user_id)
            .push_bind(id)
            .push_bind("main")
            .push_bind(1_i64);
    });
    rejected_heads.build().execute(f.pool.get()).await.unwrap();
    crate::server::session_memory_runtime::discover_stale_session_extractions(
        &state,
        &user.user_id,
        "another",
        Some(&owner),
    )
    .await
    .unwrap();
    let claim = f.store.claim(&user.user_id, &source).await.unwrap();
    assert!(
        claim.is_some(),
        "rejected candidates hid an authorized session"
    );
    tokio::time::timeout(
        Duration::from_secs(1),
        state.session_memory_wakeup.notified(),
    )
    .await
    .expect("provider discovery should wake the worker");
    sqlx::query("DELETE FROM agent_session_memory_work WHERE user_id = ? AND session_id = ?")
        .bind(&user.user_id)
        .bind(&source)
        .execute(f.pool.get())
        .await
        .unwrap();
    sqlx::query("UPDATE agent_sessions SET status = 'closed' WHERE user_id = ? AND session_id <> ? AND JSON_UNQUOTE(JSON_EXTRACT(metadata, '$.__astra_provider_scope_owner_v1.provider_id')) = 'fixture-provider'")
        .bind(&user.user_id)
        .bind(&source)
        .execute(f.pool.get())
        .await
        .unwrap();
    sqlx::query("UPDATE agent_sessions SET metadata = NULL WHERE user_id = ? AND session_id = ?")
        .bind(&user.user_id)
        .bind(&source)
        .execute(f.pool.get())
        .await
        .unwrap();
    // A temporarily unreadable authority must not discard discovery. The
    // worker must retain the work but refuse inference until authority recovers.
    let resolver = state.auth_service.memoria_credentials().unwrap();
    let token_id = format!(
        "{:x}",
        Sha256::digest(
            format!(
                "memoria-binding\0{}\0{}",
                resolver.provider.provider_id, user.user_id
            )
            .as_bytes()
        )
    );
    sqlx::query("INSERT INTO auth_tokens (token_id,type,provider,encrypted_value,scope_user_id,metadata,is_active) VALUES (?, 'memoria_connection', 'memoria', 'invalid', ?, '{}', 1)")
        .bind(&token_id)
        .bind(&user.user_id)
        .execute(f.pool.get())
        .await
        .unwrap();
    let app = crate::build_app(state.clone());
    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/sessions")
                .header("authorization", format!("Bearer {}", tokens.access_token))
                .header("content-type", "application/json")
                .body(Body::from("{}"))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let response_body = axum::body::to_bytes(response.into_body(), 8192)
        .await
        .unwrap();
    assert_eq!(
        status,
        StatusCode::CREATED,
        "{}",
        String::from_utf8_lossy(&response_body)
    );
    tokio::time::timeout(
        Duration::from_secs(5),
        state.session_memory_wakeup.notified(),
    )
    .await
    .expect("new session should schedule the previous canonical head");
    let denied = crate::server::session_memory_runtime::drive_session_memory_work(
        &state,
        &f.store,
        &user.user_id,
        &source,
    )
    .await;
    assert!(denied.is_err());
    assert!(f.backend.lock().unwrap().extraction_prompts.is_empty());
    sqlx::query("DELETE FROM auth_tokens WHERE token_id = ?")
        .bind(&token_id)
        .execute(f.pool.get())
        .await
        .unwrap();
    sqlx::query("UPDATE agent_session_memory_work SET next_attempt_at=NOW(6) WHERE user_id=? AND session_id=?")
        .bind(&user.user_id).bind(&source).execute(f.pool.get()).await.unwrap();
    crate::server::session_memory_runtime::drive_session_memory_work(
        &state,
        &f.store,
        &user.user_id,
        &source,
    )
    .await
    .unwrap();
    let pending = f.store.status(&user.user_id, &source).await.unwrap();
    assert_eq!(pending["extraction_pending"], true);
    assert!(pending["completed_turn"].is_null());
    assert!(f.backend.lock().unwrap().writes.is_empty());
    sqlx::query("UPDATE infra_llm_models SET is_active=1 WHERE model_id=?")
        .bind(&model_id)
        .execute(f.pool.get())
        .await
        .unwrap();
    sqlx::query("UPDATE agent_session_memory_work SET next_attempt_at=NOW(6) WHERE user_id=? AND session_id=?")
        .bind(&user.user_id).bind(&source).execute(f.pool.get()).await.unwrap();
    f.backend.lock().unwrap().fail_extraction_at = Some(2);
    crate::server::session_memory_runtime::drive_session_memory_work(
        &state,
        &f.store,
        &user.user_id,
        &source,
    )
    .await
    .unwrap();
    let work: sqlx::types::Json<SessionMemoryWork> = sqlx::query_scalar(
        "SELECT state_json FROM agent_session_memory_work WHERE user_id=? AND session_id=?",
    )
    .bind(&user.user_id)
    .bind(&source)
    .fetch_one(f.pool.get())
    .await
    .unwrap();
    assert_eq!(
        work.0.active_request.as_ref().unwrap()["canonical"]["next_batch"],
        1
    );
    assert!(
        work.0.active_request.as_ref().unwrap()["canonical"]["partial_snapshot"]
            .as_str()
            .unwrap()
            .contains("concise answers")
    );
    assert!(
        !f.backend
            .lock()
            .unwrap()
            .writes
            .values()
            .any(|memory| memory["memory_type"] == "working")
    );
    assert!(
        work.0
            .active_request
            .as_ref()
            .unwrap()
            .get("messages")
            .is_none()
    );
    assert!(work.0.completed_turn.is_none());
    // Recover through a fresh process-local coordinator. The durable cursor,
    // not an in-memory gate or a repeated first batch, owns retry progress.
    state.matrix_cloud_runtime = Some(Arc::new(
        crate::MatrixCloudRuntime::attach(f.pool.clone(), "memory-test-restart").with_encryptor(
            encryptor.clone(),
            Some(Arc::new(template)),
            Arc::new(
                astra_services::DatabaseModelService::new(f.pool.settings().clone(), encryptor)
                    .with_pool(f.pool.clone()),
            ),
        ),
    ));
    // A user can delete the old snapshot while a partial extraction is
    // waiting to retry. It must not be restored from the checkpoint.
    let deleted = reqwest::Client::new()
        .delete(format!(
            "{}/v1/memories/working-final",
            state.memoria_base_url
        ))
        .query(&[("branch", "main")])
        .header("authorization", "Memoria-Owner fixture-deployment-key")
        .header("x-user-id", &user.user_id)
        .send()
        .await
        .unwrap();
    assert_eq!(deleted.status(), StatusCode::NO_CONTENT);
    sqlx::query("UPDATE agent_session_memory_work SET next_attempt_at=NOW(6), attempts=11 WHERE user_id=? AND session_id=?")
        .bind(&user.user_id).bind(&source).execute(f.pool.get()).await.unwrap();
    crate::server::session_memory_runtime::drive_session_memory_work(
        &state,
        &f.store,
        &user.user_id,
        &source,
    )
    .await
    .unwrap();
    assert_eq!(
        f.store.status(&user.user_id, &source).await.unwrap()["attempts"],
        0
    );
    let work: sqlx::types::Json<SessionMemoryWork> = sqlx::query_scalar(
        "SELECT state_json FROM agent_session_memory_work WHERE user_id=? AND session_id=?",
    )
    .bind(&user.user_id)
    .bind(&source)
    .fetch_one(f.pool.get())
    .await
    .unwrap();
    let canonical = &work.0.active_request.as_ref().unwrap()["canonical"];
    assert_eq!(canonical["next_batch"], 0);
    assert!(canonical.get("partial_snapshot").is_none());
    assert!(
        !f.backend
            .lock()
            .unwrap()
            .writes
            .values()
            .any(|value| value["memory_type"] == "working")
    );

    crate::server::session_memory_runtime::drive_session_memory_work(
        &state,
        &f.store,
        &user.user_id,
        &source,
    )
    .await
    .unwrap();
    let invocations: Vec<(i64, String, String)> = sqlx::query_as(
        "SELECT round_index, operation_id, status FROM inference_invocations WHERE user_id = ? AND session_id = ? AND purpose = 'memory_extraction' ORDER BY round_index, operation_id",
    )
    .bind(&user.user_id)
    .bind(&source)
    .fetch_all(f.pool.get())
    .await
    .unwrap();
    let backend = f.backend.lock().unwrap();
    let working: Vec<_> = backend
        .writes
        .values()
        .filter(|v| v["memory_type"] == "working")
        .collect();
    assert_eq!(
        working.len(),
        1,
        "only the completed extraction is published"
    );
    assert!(
        working[0]["content"]
            .as_str()
            .unwrap()
            .contains("concise answers")
    );
    assert!(
        !working[0]["content"]
            .as_str()
            .unwrap()
            .contains("Complete the final turn"),
        "the removed source must not be republished from an old checkpoint"
    );
    assert!(
        backend.extraction_prompts.len() >= 4,
        "provider requests: {}, recorded invocations: {invocations:?}",
        backend.extraction_prompts.len()
    );
    assert!(invocations.iter().any(|(round, operation, status)| {
        status == "failed"
            && invocations
                .iter()
                .any(|(other_round, other_operation, other_status)| {
                    round == other_round
                        && operation != other_operation
                        && other_status == "succeeded"
                })
    }));
    assert_eq!(
        backend
            .extraction_prompts
            .iter()
            .filter(|prompt| prompt.contains("EARLY-PREFERENCE"))
            .count(),
        2
    );
    assert!(
        !backend
            .writes
            .values()
            .any(|v| v["memory_type"] == "episodic")
    );
    drop(backend);
    assert_eq!(
        sessions
            .get_session(source.clone(), user.user_id.clone())
            .await
            .unwrap()
            .status,
        "active"
    );
    // Discovery preserves the extracted facts as durable memory before
    // Memoria can expire the temporary working snapshot.
    crate::server::session_memory_runtime::drive_session_memory_work(
        &state,
        &f.store,
        &user.user_id,
        &source,
    )
    .await
    .unwrap();
    assert!(f.backend.lock().unwrap().writes.values().any(|value| {
        value["memory_type"] == "episodic"
            && value["content"]
                .as_str()
                .is_some_and(|content| content.contains("concise answers"))
    }));
    assert!(
        f.backend
            .lock()
            .unwrap()
            .inventory
            .as_ref()
            .unwrap()
            .iter()
            .any(|value| {
                value["memory_type"] == "working"
                    && value["content"].as_str().is_some_and(|content| {
                        crate::session_memory::runner::decode_session_memory_snapshot(
                            content, &source,
                        )
                        .is_some_and(|snapshot| {
                            snapshot
                                .narrative
                                .learnings
                                .iter()
                                .any(|item| item.contains("concise answers"))
                        })
                    })
            }),
        "an open Session must keep its current snapshot after background consolidation"
    );
    assert!(
        f.store
            .claim(&user.user_id, &source)
            .await
            .unwrap()
            .is_none()
    );

    // A repeated handoff must not duplicate the already consolidated episode.
    f.store
        .request_finalization(&user.user_id, &source)
        .await
        .unwrap();
    crate::server::session_memory_runtime::drive_session_memory_work(
        &state,
        &f.store,
        &user.user_id,
        &source,
    )
    .await
    .unwrap();
    let backend = f.backend.lock().unwrap();
    assert!(!backend.inventory.as_ref().unwrap().is_empty());
    assert_eq!(backend.calls.get("episodic"), Some(&1));
    drop(backend);
    assert!(
        f.store
            .claim(&user.user_id, &source)
            .await
            .unwrap()
            .is_none()
    );

    let head = coordinator.load_head(&key).await.unwrap().unwrap();
    let AcquireWriterAndReserveTurnOutcome::Ready { lease, reservation } = coordinator
        .acquire_writer_and_reserve_turn(
            &key,
            Some(&head.cursor),
            &actor,
            Duration::from_secs(30),
            "writer-2",
            "turn-2",
            None,
        )
        .await
        .unwrap()
    else {
        panic!("second writer unavailable")
    };
    coordinator
        .commit_turn(
            &reservation,
            CanonicalTurnDeltaV1 {
                schema_version: CANONICAL_TURN_DELTA_SCHEMA_VERSION,
                completed_turn: 2,
                journal_event_seq: 2,
                conversation_seq: 2,
                compaction_generation: 0,
                config_version_id: None,
                mode: CanonicalDeltaModeV1::Append,
                logical_segments: vec![vec![
                    json!({"role":"user", "content":"For future reviews, use detailed answers instead of concise answers."}),
                ]],
            },
            "commit-2",
        )
        .await
        .unwrap();
    coordinator.release_writer(&lease).await.unwrap();
    let new_head = coordinator.load_head(&key).await.unwrap().unwrap();
    let suffix = coordinator
        .materialize_append_after(&new_head, &head)
        .await
        .unwrap()
        .expect("unchanged canonical history has an append-only suffix");
    assert_eq!(
        suffix,
        vec![
            json!({"role":"user", "content":"For future reviews, use detailed answers instead of concise answers."})
        ]
    );
    let mut divergent = head.clone();
    divergent.latest_manifest_root = "a".repeat(64);
    divergent.cursor.canonical_root_hash = divergent.latest_manifest_root.clone();
    assert!(
        coordinator
            .materialize_append_after(&new_head, &divergent)
            .await
            .unwrap()
            .is_none()
    );
    let mut invalid_totals = head.clone();
    invalid_totals.total_message_count += 1;
    assert!(
        coordinator
            .materialize_append_after(&new_head, &invalid_totals)
            .await
            .is_err()
    );
    let mut different_generation = head.clone();
    different_generation.cursor.compaction_generation += 1;
    assert!(
        coordinator
            .materialize_append_after(&new_head, &different_generation)
            .await
            .unwrap()
            .is_none()
    );
    let response = crate::build_app(state.clone())
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/sessions")
                .header("authorization", format!("Bearer {}", tokens.access_token))
                .header("content-type", "application/json")
                .body(Body::from(r#"{"auto_memory_enabled":false}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CREATED);
    let disabled_body = axum::body::to_bytes(response.into_body(), 8192)
        .await
        .unwrap();
    let disabled_session = serde_json::from_slice::<Value>(&disabled_body).unwrap()["session_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let replace_metadata = Request::builder()
        .method("PUT")
        .uri(format!("/sessions/{disabled_session}"))
        .header("authorization", format!("Bearer {}", tokens.access_token))
        .header("content-type", "application/json")
        .body(Body::from(r#"{"metadata":{}}"#))
        .unwrap();
    assert_eq!(
        crate::build_app(state.clone())
            .oneshot(replace_metadata)
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    sqlx::query("INSERT INTO session_context_heads (isolation_domain, owner_user_id, session_id, branch_id, completed_turn) VALUES ('server', ?, ?, 'main', 1)")
        .bind(&user.user_id)
        .bind(&disabled_session)
        .execute(f.pool.get())
        .await
        .unwrap();
    assert!(
        tokio::time::timeout(
            Duration::from_millis(500),
            state.session_memory_wakeup.notified()
        )
        .await
        .is_err()
    );
    assert!(
        f.store
            .claim(&user.user_id, &source)
            .await
            .unwrap()
            .is_none()
    );
    sqlx::query("INSERT INTO user_preferences (pref_id, user_id, pref_key, pref_value) VALUES (?, ?, 'auto_memory_enabled', 'false')")
        .bind(uuid::Uuid::new_v4().to_string()).bind(&user.user_id).execute(f.pool.get()).await.unwrap();
    crate::server::session_memory_runtime::discover_stale_session_extractions(
        &state,
        &user.user_id,
        "another",
        None,
    )
    .await
    .unwrap();
    assert!(
        f.store
            .claim(&user.user_id, &source)
            .await
            .unwrap()
            .is_none()
    );
    sqlx::query("UPDATE user_preferences SET pref_value = 'true' WHERE user_id = ? AND pref_key = 'auto_memory_enabled'")
        .bind(&user.user_id).execute(f.pool.get()).await.unwrap();
    crate::server::session_memory_runtime::discover_stale_session_extractions(
        &state,
        &user.user_id,
        "another",
        None,
    )
    .await
    .unwrap();
    let disabled_work: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM agent_session_memory_work WHERE user_id = ? AND session_id = ?",
    )
    .bind(&user.user_id)
    .bind(&disabled_session)
    .fetch_one(f.pool.get())
    .await
    .unwrap();
    assert_eq!(
        disabled_work, 0,
        "discovery must respect the source Session opt-out"
    );
    let close = Request::builder()
        .method("POST")
        .uri(format!("/sessions/{disabled_session}/close"))
        .header("authorization", format!("Bearer {}", tokens.access_token))
        .body(Body::empty())
        .unwrap();
    assert_eq!(
        crate::build_app(state.clone())
            .oneshot(close)
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    let disabled_work: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM agent_session_memory_work WHERE user_id = ? AND session_id = ?",
    )
    .bind(&user.user_id)
    .bind(&disabled_session)
    .fetch_one(f.pool.get())
    .await
    .unwrap();
    assert_eq!(
        disabled_work, 0,
        "closing must not enqueue disabled auto memory"
    );
    let claim = f
        .store
        .claim(&user.user_id, &source)
        .await
        .unwrap()
        .expect("new committed turn should be scheduled again");
    assert_eq!(claim.work.completed_turn, Some(1));
    f.store.release(&claim, true).await.unwrap();
    let prompts_before = f.backend.lock().unwrap().extraction_prompts.len();
    crate::server::session_memory_runtime::drive_session_memory_work(
        &state,
        &f.store,
        &user.user_id,
        &source,
    )
    .await
    .unwrap();
    {
        let backend = f.backend.lock().unwrap();
        let added = &backend.extraction_prompts[prompts_before..];
        assert_eq!(
            added.len(),
            1,
            "an unchanged baseline only needs the new turn"
        );
        assert!(added[0].contains("use detailed answers"));
        assert!(!added[0].contains("EARLY-PREFERENCE"));
    }
    // The second extraction must incorporate the correction, not merely
    // advance its turn watermark.
    assert!(f.backend.lock().unwrap().writes.values().any(|value| {
        value["memory_type"] == "working"
            && value["content"].as_str().is_some_and(|content| {
                crate::session_memory::runner::decode_session_memory_snapshot(content, &source)
                    .is_some_and(|snapshot| {
                        snapshot.updated_turn == 2
                            && snapshot
                                .narrative
                                .learnings
                                .iter()
                                .any(|item| item.contains("detailed answers"))
                    })
            })
    }));

    // One discovery must make progress beyond its two-item scheduling slice.
    let backlog: Vec<String> = (0..3).map(|_| uuid::Uuid::new_v4().to_string()).collect();
    let mut sessions_insert = sqlx::QueryBuilder::<sqlx::MySql>::new(
        "INSERT INTO agent_sessions (user_id, session_id, status) ",
    );
    sessions_insert.push_values(&backlog, |mut row, id| {
        row.push_bind(&user.user_id)
            .push_bind(id)
            .push_bind("active");
    });
    sessions_insert.build().execute(f.pool.get()).await.unwrap();
    let mut heads_insert = sqlx::QueryBuilder::<sqlx::MySql>::new(
        "INSERT INTO session_context_heads (isolation_domain, owner_user_id, session_id, branch_id, completed_turn) ",
    );
    heads_insert.push_values(&backlog, |mut row, id| {
        row.push_bind("server")
            .push_bind(&user.user_id)
            .push_bind(id)
            .push_bind("main")
            .push_bind(1_i64);
    });
    heads_insert.build().execute(f.pool.get()).await.unwrap();
    crate::server::session_memory_runtime::discover_stale_session_extractions(
        &state,
        &user.user_id,
        &source,
        None,
    )
    .await
    .unwrap();
    for id in backlog {
        assert!(
            f.store.claim(&user.user_id, &id).await.unwrap().is_some(),
            "unprocessed session {id}"
        );
    }
}

struct ReadGrantPort {
    inner: Arc<dyn MemoriaPort>,
    read_allowed: std::sync::atomic::AtomicBool,
    resolutions: Mutex<Vec<bool>>,
}

#[async_trait::async_trait]
impl MemoriaPort for ReadGrantPort {
    async fn resolve_tool_transport(
        &self,
        write: bool,
    ) -> Result<Option<astra_memoria::MemoriaToolTransport>, String> {
        self.resolutions.lock().unwrap().push(write);
        if !write && !self.read_allowed.load(std::sync::atomic::Ordering::SeqCst) {
            return Err("memory.read is disabled".into());
        }
        self.inner.resolve_tool_transport(write).await
    }

    async fn retrieve_ext(
        &self,
        _: &str,
        _: Option<&str>,
        _: usize,
        _: bool,
    ) -> Result<Vec<MemoriaMemory>, MemoriaOperationError> {
        panic!("finalization reads through the resolved HTTP transport")
    }
    async fn store(
        &self,
        _: &str,
        _: &str,
        _: Option<&str>,
        _: Option<&str>,
    ) -> Result<String, String> {
        panic!("plan preparation must not write memories")
    }
    async fn purge_working(&self, _: &str) -> Result<u64, String> {
        panic!("plan preparation must not purge memories")
    }
}

#[tokio::test]
#[ignore = "requires isolated MatrixOne: ASTRA_TEST_DB_IT=1"]
async fn finalization_snapshot_requires_read_grant_before_inventory_and_cached_plan() {
    use std::sync::atomic::Ordering;
    let f = fixture().await;
    f.store
        .request_finalization(&f.user, &f.session)
        .await
        .unwrap();
    let claim = f.store.claim(&f.user, &f.session).await.unwrap().unwrap();
    let authority = Arc::new(ReadGrantPort {
        inner: f.inner.clone(),
        read_allowed: false.into(),
        resolutions: Mutex::new(Vec::new()),
    });
    // A write-only owner retains its write transport; it cannot use that
    // owner-scoped deployment credential for an implicit snapshot read.
    assert!(
        authority
            .resolve_tool_transport(true)
            .await
            .unwrap()
            .is_some()
    );
    authority.resolutions.lock().unwrap().clear();
    let port = DurableMemoriaPort {
        inner: authority.clone(),
        store: f.store.clone(),
        claim,
    };
    assert!(
        port.prepare_plan().await.is_err(),
        "write-only access cannot read an inventory"
    );
    assert!(f.backend.lock().unwrap().calls.is_empty());
    assert!(
        f.store
            .load_claim_work(&port.claim)
            .await
            .unwrap()
            .plan
            .is_none()
    );
    assert_eq!(*authority.resolutions.lock().unwrap(), vec![false]);

    authority.read_allowed.store(true, Ordering::SeqCst);
    let plan = port.prepare_plan().await.unwrap();
    assert_eq!(plan.memories.len(), 1);
    assert!(
        f.store
            .load_claim_work(&port.claim)
            .await
            .unwrap()
            .plan
            .is_some()
    );
    assert_eq!(f.backend.lock().unwrap().calls.get("list"), Some(&1));

    authority.read_allowed.store(false, Ordering::SeqCst);
    assert!(
        port.prepare_plan().await.is_err(),
        "a frozen plan cannot bypass a revoked read grant"
    );
    assert_eq!(f.backend.lock().unwrap().calls.get("list"), Some(&1));
    assert!(port.reflect_session(&f.session, false).await.is_err());
    assert!(!f.backend.lock().unwrap().calls.contains_key("reflect"));
    assert_eq!(
        *authority.resolutions.lock().unwrap(),
        vec![false, false, false, false]
    );
}

#[tokio::test]
#[ignore = "requires isolated MatrixOne: ASTRA_TEST_DB_IT=1"]
async fn stale_canonical_watermark_and_old_backend_never_authorize_working_cleanup() {
    let f = fixture().await;
    f.store
        .request_finalization(&f.user, &f.session)
        .await
        .unwrap();
    sqlx::query("INSERT INTO session_context_heads (isolation_domain,owner_user_id,session_id,branch_id,completed_turn) VALUES ('server', ?, ?, 'main', 4)")
        .bind(&f.user).bind(&f.session).execute(f.pool.get()).await.unwrap();
    let claim = f.store.claim(&f.user, &f.session).await.unwrap().unwrap();
    let port = DurableMemoriaPort {
        inner: f.inner.clone(),
        store: f.store.clone(),
        claim,
    };
    assert!(port.prepare_plan().await.is_err());
    assert!(f.backend.lock().unwrap().working_active);
    assert!(f.backend.lock().unwrap().writes.is_empty());
    let f = fixture().await;
    f.backend.lock().unwrap().unsupported_idempotency = true;
    f.store
        .request_finalization(&f.user, &f.session)
        .await
        .unwrap();
    let report = attempt(&f).await;
    assert!(report.working_retained_due_to_episode_failure);
    assert!(f.backend.lock().unwrap().working_active);
    assert!(f.backend.lock().unwrap().writes.is_empty());
}

#[tokio::test]
#[ignore = "requires isolated MatrixOne: ASTRA_TEST_DB_IT=1"]
async fn finalization_freezes_all_pages_with_final_receipt_on_either_page() {
    for receipt_index in [0, 500] {
        let f = fixture().await;
        let receipt = {
            let mut backend = f.backend.lock().unwrap();
            let inventory: Vec<_> = (0..501)
                .rev()
                .map(|index| {
                    let mut memory = backend.snapshot.clone();
                    memory["memory_id"] = json!(format!("{index:032x}"));
                    memory
                })
                .collect();
            let receipt = inventory[receipt_index]["memory_id"]
                .as_str()
                .unwrap()
                .to_string();
            backend.inventory = Some(inventory);
            receipt
        };
        f.store
            .with_fenced_state(&f.user, &f.session, None, true, move |work| {
                Box::pin(async move {
                    work.working_memory_id = Some(receipt);
                    Ok(())
                })
            })
            .await
            .unwrap();
        f.store
            .request_finalization(&f.user, &f.session)
            .await
            .unwrap();
        let claim = f.store.claim(&f.user, &f.session).await.unwrap().unwrap();
        let port = DurableMemoriaPort {
            inner: f.inner.clone(),
            store: f.store.clone(),
            claim,
        };
        let plan = port.prepare_plan().await.unwrap();
        assert_eq!(plan.memories.len(), 501);
        let persisted = f.store.load_claim_work(&port.claim).await.unwrap();
        let frozen: FinalizationPlan = serde_json::from_value(persisted.plan.unwrap()).unwrap();
        assert_eq!(frozen.memories.len(), 501);
        assert!(
            frozen
                .memories
                .iter()
                .any(|memory| Some(&memory.memory_id) == persisted.working_memory_id.as_ref())
        );
        assert!(!persisted.consolidation_complete);
        let backend = f.backend.lock().unwrap();
        assert_eq!(backend.calls["list"], 2);
        assert!(!backend.calls.contains_key("delete"));
    }
}

#[tokio::test]
#[ignore = "requires isolated MatrixOne: ASTRA_TEST_DB_IT=1"]
async fn inventory_overflow_keeps_plan_unfrozen_and_working_memory_pending() {
    let f = fixture().await;
    {
        let mut backend = f.backend.lock().unwrap();
        backend.inventory = Some(
            (0..4097)
                .rev()
                .map(|index| {
                    let mut memory = backend.snapshot.clone();
                    memory["memory_id"] = json!(format!("{index:032x}"));
                    memory
                })
                .collect(),
        );
    }
    f.store
        .request_finalization(&f.user, &f.session)
        .await
        .unwrap();
    let claim = f.store.claim(&f.user, &f.session).await.unwrap().unwrap();
    let port = DurableMemoriaPort {
        inner: f.inner.clone(),
        store: f.store.clone(),
        claim,
    };
    let error = port
        .prepare_plan()
        .await
        .err()
        .expect("overflow must retain working memory");
    assert!(error.contains("exceeds bounded inventory"));
    let work = f.store.load_claim_work(&port.claim).await.unwrap();
    assert!(work.plan.is_none());
    assert!(!work.consolidation_complete);
    assert!(work.pending());
    let backend = f.backend.lock().unwrap();
    assert!(backend.working_active);
    assert_eq!(backend.calls["list"], 9);
    assert!(!backend.calls.contains_key("delete"));
    assert!(backend.writes.is_empty());
}

async fn stale_cleanup_preserves_receipt_through_close_and_restart(lose_response: bool) {
    use crate::session_memory::runner::{ExtractionArtifacts, ExtractionTarget, run_extraction};
    use astra_services::auth::{DatabaseSessionService, SessionService, SessionUpdateRequestData};
    let f = fixture().await;
    let stale_receipt = format!("{:032x}", u128::MAX);
    // The failure case fills the cleanup page with stale rows. The happy
    // control needs only one old row and avoids racing the one-second cleanup
    // budget with many database-fenced deletes on a loaded test host.
    let oldest_stale_turn = if lose_response { 1 } else { 16 };
    {
        let mut backend = f.backend.lock().unwrap();
        backend.inventory = Some(
            (oldest_stale_turn..=16)
                .rev()
                .map(|turn| {
                    let mut memory = snapshot_at_turn(&backend.owner, &backend.session, turn);
                    memory["memory_id"] =
                        json!(format!("{:032x}", u128::MAX - u128::from(16 - turn)));
                    memory
                })
                .collect(),
        );
        backend.lose_delete_receipt = lose_response;
    }
    let facts = astra_turn_types::session_facts::SessionFacts {
        turn: 17,
        ..Default::default()
    };
    f.store
        .publish(
            &f.user,
            &f.session,
            json!({"session_facts": facts}),
            "generation-17".into(),
        )
        .await
        .unwrap();
    f.store
        .request_extraction(&f.user, &f.session)
        .await
        .unwrap();
    let claim = f.store.claim(&f.user, &f.session).await.unwrap().unwrap();
    let port = Arc::new(DurableMemoriaPort {
        inner: f.inner.clone(),
        store: f.store.clone(),
        claim,
    });
    f.store
        .with_fenced_state(
            &f.user,
            &f.session,
            Some(&port.claim.token),
            false,
            |work| {
                Box::pin(async move {
                    work.working_memory_id = Some("previous-generation-receipt".into());
                    Ok(())
                })
            },
        )
        .await
        .unwrap();
    // Before this attempt writes, the inventory must replace the previous
    // generation's receipt with the highest-turn observed snapshot.
    port.read_extraction_source().await.unwrap();
    assert_eq!(
        f.store
            .load_claim_work(&port.claim)
            .await
            .unwrap()
            .working_memory_id
            .as_deref(),
        Some(stale_receipt.as_str())
    );
    let memoria = port.clone() as Arc<dyn MemoriaPort>;
    let scope = astra_turn_types::InferenceInvocationScope::Session {
        session_id: f.session.clone(),
        turn: 17,
        round: 0,
        operation_id: "memory_extraction".into(),
        logical_attempt: 0,
    };
    // Exercise the real canonical writer and best-effort cleanup without a
    // paid inference provider.
    let result = run_extraction(
        &memoria,
        &scope,
        &[json!({"role":"user", "content":"Complete the final turn"})],
        17,
        "",
        &facts,
        &[TestMemoryInference],
        Duration::from_secs(1),
        1024,
        ExtractionTarget::Publish,
    )
    .await;
    let ExtractionArtifacts::Persisted {
        cleanup_error_reason,
        ..
    } = result
    else {
        panic!("a confirmed working write remains successful after cleanup failure");
    };
    assert_eq!(
        cleanup_error_reason,
        lose_response.then_some(
            astra_services::session_journal::SessionMemoryExtractionErrorReason::PurgeFailed
        ),
    );
    let actual_receipt = {
        let backend = f.backend.lock().unwrap();
        let id = backend
            .writes
            .values()
            .find(|memory| memory["memory_type"] == "working")
            .unwrap()["memory_id"]
            .as_str()
            .unwrap()
            .to_string();
        assert!(
            id.as_str() < "fffffffffffffffffffffffffffffff0",
            "new receipt lies outside the 16-row cleanup page"
        );
        assert!(
            backend
                .inventory
                .as_ref()
                .unwrap()
                .iter()
                .any(|memory| memory["memory_id"] == id)
        );
        assert!(
            !backend
                .inventory
                .as_ref()
                .unwrap()
                .iter()
                .any(|memory| memory["memory_id"] == stale_receipt)
        );
        assert_eq!(backend.calls["delete"], 1);
        id
    };
    f.store
        .finish_extraction(&port.claim, true, 17)
        .await
        .unwrap();
    let work = f.store.status(&f.user, &f.session).await.unwrap();
    assert_eq!(work["extraction_pending"], false);
    DatabaseSessionService::new(MatrixOneSettings::from_env())
        .with_pool(f.pool.clone())
        .update_session(
            f.session.clone(),
            f.user.clone(),
            SessionUpdateRequestData {
                title: None,
                metadata: None,
                metadata_patch: None,
                status: Some("closed".into()),
            },
        )
        .await
        .unwrap();
    let restarted = SessionMemoryLifecycleStore::new(f.pool.clone());
    for _ in 0..3 {
        let claim = restarted.claim(&f.user, &f.session).await.unwrap().unwrap();
        assert!(claim.work.active_request.is_none());
        assert!(claim.work.prepared_working.is_none());
        assert_eq!(
            claim.work.working_memory_id.as_deref(),
            Some(actual_receipt.as_str())
        );
        let mut recovered = DurableMemoriaPort {
            inner: f.inner.clone(),
            store: restarted.clone(),
            claim,
        };
        let plan = recovered.prepare_plan().await.unwrap();
        assert!(
            plan.memories
                .iter()
                .any(|memory| memory.memory_id == actual_receipt)
        );
        recovered.claim.work.plan = Some(serde_json::to_value(&plan).unwrap());
        // Frozen inventory reads also leave the confirmed receipt unchanged.
        recovered
            .retrieve_scoped_typed("session memory", &f.session, 16, &["working"])
            .await
            .unwrap();
        assert_eq!(
            restarted
                .load_claim_work(&recovered.claim)
                .await
                .unwrap()
                .working_memory_id
                .as_deref(),
            Some(actual_receipt.as_str())
        );
        restarted.release(&recovered.claim, true).await.unwrap();
    }
    let report = attempt(&f).await;
    assert!(report.consolidation_complete());
    assert_eq!(
        f.store.status(&f.user, &f.session).await.unwrap()["pending"],
        false
    );
    assert!(
        f.backend
            .lock()
            .unwrap()
            .inventory
            .as_ref()
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
#[ignore = "requires isolated MatrixOne: ASTRA_TEST_DB_IT=1"]
async fn lost_stale_delete_response_preserves_confirmed_receipt_on_close_and_restart() {
    stale_cleanup_preserves_receipt_through_close_and_restart(true).await;
}

#[tokio::test]
#[ignore = "requires isolated MatrixOne: ASTRA_TEST_DB_IT=1"]
async fn successful_stale_cleanup_preserves_confirmed_receipt_on_close_and_restart() {
    stale_cleanup_preserves_receipt_through_close_and_restart(false).await;
}
