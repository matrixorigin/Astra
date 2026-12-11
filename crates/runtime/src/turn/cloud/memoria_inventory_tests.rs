//! Cursor protocol tests through the real HTTP transport, without a database.
use super::*;
use axum::{
    Json, Router,
    extract::{Query, State},
    http::{HeaderMap, StatusCode},
    routing::get,
};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

#[derive(Clone, Copy)]
enum Fault {
    None,
    MalformedCursor,
    RepeatedCursor,
    DuplicateRow,
    ForeignOwner,
    SecondPageFailure,
    EmptyContinuation,
}

struct Backend {
    rows: Vec<Value>,
    queries: Vec<BTreeMap<String, String>>,
    fault: Fault,
}

async fn list(
    State(state): State<Arc<Mutex<Backend>>>,
    Query(query): Query<BTreeMap<String, String>>,
    headers: HeaderMap,
) -> (StatusCode, Json<Value>) {
    let mut backend = state.lock().unwrap();
    assert_eq!(headers["x-user-id"], "owner-1");
    assert_eq!(query["session_id"], "session-1");
    assert_eq!(query["memory_type"], "working");
    let limit = query["limit"].parse::<usize>().unwrap();
    assert!((1..=500).contains(&limit));
    let offset = query
        .get("cursor")
        .map(|cursor| {
            backend
                .rows
                .iter()
                .position(|row| row["memory_id"] == *cursor)
                .unwrap()
                + 1
        })
        .unwrap_or(0);
    backend.queries.push(query);
    let second = backend.queries.len() > 1;
    if second && matches!(backend.fault, Fault::SecondPageFailure) {
        return (StatusCode::SERVICE_UNAVAILABLE, Json(json!({})));
    }
    let mut rows: Vec<_> = backend
        .rows
        .iter()
        .skip(offset)
        .take(limit)
        .cloned()
        .collect();
    let mut next = if offset + rows.len() < backend.rows.len() {
        rows.last().unwrap()["memory_id"].clone()
    } else {
        Value::Null
    };
    match backend.fault {
        Fault::RepeatedCursor if second => {
            rows = backend.rows[..500].to_vec();
            next = rows.last().unwrap()["memory_id"].clone();
        }
        Fault::DuplicateRow if second => rows[0] = backend.rows[0].clone(),
        Fault::ForeignOwner if second => rows[0]["user_id"] = json!("foreign-owner"),
        Fault::EmptyContinuation => rows.clear(),
        Fault::MalformedCursor => next = json!({"invalid": true}),
        _ => {}
    }
    let body = json!({"items": rows, "next_cursor": next});
    (StatusCode::OK, Json(body))
}

struct Fixture {
    client: HttpMemoriaPort,
    backend: Arc<Mutex<Backend>>,
    server: tokio::task::JoinHandle<()>,
}
impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.abort();
    }
}
async fn fixture(count: usize, fault: Fault) -> Fixture {
    let backend = Arc::new(Mutex::new(Backend {
        rows: (0..count).rev().map(|index| json!({
            "memory_id":format!("{index:032x}"), "user_id":"owner-1", "session_id":"session-1",
            "memory_type":"working", "content":"snapshot",
        })).collect(),
        queries: Vec::new(), fault,
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = HttpMemoriaPort::new(
        format!("http://{}", listener.local_addr().unwrap()),
        "test-key".into(),
    )
    .with_owner_user_id("owner-1");
    let app = Router::new()
        .route("/v1/memories", get(list))
        .with_state(backend.clone());
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    Fixture {
        client,
        backend,
        server,
    }
}

#[tokio::test]
async fn typed_recall_follows_cursor_past_500() {
    let f = fixture(501, Fault::None).await;
    let rows = f
        .client
        .retrieve_scoped_typed("query", "session-1", 4096, &["working"])
        .await
        .unwrap();
    assert_eq!(rows.len(), 501);
    assert_eq!(rows.last().unwrap().memory_id, format!("{:032x}", 0));
    let backend = f.backend.lock().unwrap();
    assert_eq!(backend.queries.len(), 2);
    assert!(!backend.queries[0].contains_key("cursor"));
    assert_eq!(
        backend.queries[1]["cursor"],
        backend.rows[499]["memory_id"].as_str().unwrap()
    );
}

#[tokio::test]
async fn typed_recall_respects_its_bound() {
    for count in [0, 500, 4096] {
        let f = fixture(count, Fault::None).await;
        let rows = f
            .client
            .retrieve_scoped_typed("query", "session-1", 4096, &["working"])
            .await
            .unwrap();
        assert_eq!(rows.len(), count);
        assert!(f.backend.lock().unwrap().queries.len() <= 9);
    }
    let f = fixture(4097, Fault::None).await;
    let rows = f
        .client
        .retrieve_scoped_typed("query", "session-1", 4096, &["working"])
        .await
        .unwrap();
    assert_eq!(rows.len(), 4096);
    assert_eq!(f.backend.lock().unwrap().queries.len(), 9);
}

#[tokio::test]
async fn typed_recall_rejects_untrustworthy_pages() {
    for fault in [
        Fault::MalformedCursor,
        Fault::RepeatedCursor,
        Fault::DuplicateRow,
        Fault::ForeignOwner,
        Fault::SecondPageFailure,
        Fault::EmptyContinuation,
    ] {
        let f = fixture(501, fault).await;
        assert!(
            f.client
                .retrieve_scoped_typed("query", "session-1", 4096, &["working"])
                .await
                .is_err()
        );
        assert!(f.backend.lock().unwrap().queries.len() <= 2);
    }
}

#[tokio::test]
async fn ordinary_typed_recall_preserves_top_k_limit() {
    let f = fixture(501, Fault::None).await;
    let rows = f
        .client
        .retrieve_scoped_typed("query", "session-1", 500, &["working"])
        .await
        .unwrap();
    assert_eq!(rows.len(), 500);
    assert_eq!(f.backend.lock().unwrap().queries.len(), 1);
}

#[tokio::test]
async fn compaction_reports_possible_omission_without_another_list_request() {
    for (count, historical, expect_notice) in [(3, true, true), (3, false, true), (1, false, false)]
    {
        let f = fixture(count, Fault::None).await;
        if historical {
            let mut backend = f.backend.lock().unwrap();
            for row in backend.rows.iter_mut().take(2) {
                row["content"] = json!(
                    crate::session_memory::snapshot::fixture_session_memory_entry(
                        "session-1",
                        "## Current State\n- Historical state"
                    )
                );
            }
            backend.rows[2]["content"] = json!("A model-saved working note on the next page");
        }
        let result = compact_with_memoria(
            &[json!({"role":"user", "content":"Continue the work"})],
            Some("session-1"),
            &MemoriaCompactConfig {
                min_tokens_for_retrieval: 1,
                max_memories: 2,
                max_memory_tokens: 1_000,
            },
            &MemoriaCompactParams {
                budget_chars: 10_000,
                keep_chars: 2_000,
                tier: CompactionTier::TrimSchemas,
                keep_recent_turns: 1,
                current_tokens: 1_000,
            },
            Some(&f.client),
            None,
            None,
        )
        .await;
        assert_eq!(f.backend.lock().unwrap().queries.len(), 1);
        let notice = result
            .retrieved_memory_entries
            .iter()
            .find(|entry| entry.source.as_deref() == Some("memoria.compaction_inventory_notice"));
        assert_eq!(notice.is_some(), expect_notice);
        if let Some(notice) = notice {
            assert!(notice.memory_id.is_none());
            assert!(notice.content.contains("may be missing"));
            assert!(notice.content.contains("memory tool"));
        }
        if historical {
            assert_eq!(result.retrieved_memory_entries.len(), 1);
            assert!(!notice.unwrap().content.contains("Historical state"));
        }
    }
}
