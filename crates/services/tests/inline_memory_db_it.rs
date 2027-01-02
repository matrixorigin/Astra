//! Inline memory against a real MatrixOne, through its public operations.

mod common;

use std::sync::Arc;

use astra_memoria::{InlineMemory, InlineMemoryRequest};
use astra_services::inline_memory::SqlMemory;
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};

struct Client {
    memory: Arc<SqlMemory>,
    pool: astra_core::SharedPool,
    owner: String,
}

impl Client {
    async fn new() -> Self {
        let pool = common::setup_pool().await;
        Self {
            memory: Arc::new(SqlMemory::new(pool.clone())),
            pool,
            owner: format!("inline-{}", uuid::Uuid::new_v4().simple()),
        }
    }

    fn other_owner(&self) -> Self {
        Self {
            memory: self.memory.clone(),
            pool: self.pool.clone(),
            owner: format!("{}-other", self.owner),
        }
    }

    async fn raw(&self, method: Method, path: &str, params: Value) -> (StatusCode, String) {
        let reply = self
            .memory
            .call(
                &self.owner,
                InlineMemoryRequest {
                    method,
                    path: format!("/v1/{path}"),
                    params,
                },
            )
            .await;
        (reply.status, reply.body)
    }

    async fn ok(&self, method: Method, path: &str, params: Value) -> Value {
        let (status, body) = self.raw(method, path, params).await;
        assert!(status.is_success(), "{path}: {status} {body}");
        serde_json::from_str(&body).unwrap_or(Value::Null)
    }

    async fn post(&self, path: &str, params: Value) -> Value {
        self.ok(Method::POST, path, params).await
    }

    async fn store(&self, content: &str, extra: Value) -> String {
        let mut params = json!({"content": content});
        for (key, value) in extra.as_object().unwrap() {
            params[key] = value.clone();
        }
        let stored = self.post("memories", params).await;
        astra_memoria::confirmed_memory_id(&stored).unwrap()
    }

    async fn contents(&self, params: Value) -> Vec<String> {
        let page = self.ok(Method::GET, "memories", params).await;
        contents(&page["items"])
    }

    async fn search(&self, query: &str) -> Vec<String> {
        contents(&self.post("memories/search", json!({"query": query})).await)
    }

    async fn versions(&self) -> i64 {
        sqlx::query_scalar("SELECT COUNT(*) FROM inline_memory_records WHERE owner_id = ?")
            .bind(&self.owner)
            .fetch_one(self.pool.get())
            .await
            .unwrap()
    }

    async fn clean(&self) {
        for table in ["owners", "records", "branches", "snapshots", "feedback"] {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "DELETE FROM inline_memory_{table} WHERE owner_id = ?"
            )))
            .bind(&self.owner)
            .execute(self.pool.get())
            .await
            .unwrap();
        }
    }
}

fn contents(rows: &Value) -> Vec<String> {
    let rows = rows.as_array().unwrap();
    astra_memoria::validate_memory_rows(rows).unwrap();
    rows.iter()
        .map(|row| row["content"].as_str().unwrap().to_owned())
        .collect()
}

#[tokio::test]
#[ignore = "requires MatrixOne; run with ASTRA_TEST_DB_IT=1"]
async fn records_follow_the_v1_contract_and_stay_with_their_owner() {
    let me = Client::new().await;
    let other = me.other_owner();
    me.memory.health().await.unwrap();
    assert_eq!(me.contents(json!({})).await, [""; 0]);

    let note = me
        .store(
            "Deploys use MatrixOne 数据库",
            json!({"memory_type":"profile", "session_id":"s1", "extra_metadata":{"tags":["a"]}}),
        )
        .await;
    let row = me
        .ok(Method::GET, &format!("memories/{note}"), json!({}))
        .await;
    assert_eq!(row["user_id"], json!(me.owner));
    assert_eq!(row["trust_tier"], "T1");
    assert_eq!(row["extra_metadata"], json!({"tags":["a"]}));

    // Another owner can neither see nor change the record.
    let path = format!("memories/{note}");
    assert_eq!(other.ok(Method::GET, &path, json!({})).await, Value::Null);
    assert!(other.search("MatrixOne").await.is_empty());
    assert!(other.contents(json!({})).await.is_empty());
    for (method, path, params) in [
        (Method::DELETE, path.clone(), json!({})),
        (
            Method::PUT,
            format!("{path}/correct"),
            json!({"new_content":"x"}),
        ),
        (
            Method::POST,
            format!("{path}/feedback"),
            json!({"signal":"useful"}),
        ),
    ] {
        assert_eq!(
            other.raw(method, &path, params).await.0,
            StatusCode::NOT_FOUND
        );
    }
    let purge = json!({"memory_ids":[note]});
    assert_eq!(
        other.post("memories/purge", purge.clone()).await["purged"],
        0
    );

    // A correction replaces the record under a new ID and keeps its scope.
    let corrected = me
        .ok(
            Method::PUT,
            &format!("{path}/correct"),
            json!({"new_content":"Deploys use Kubernetes"}),
        )
        .await;
    assert_ne!(corrected["memory_id"], json!(note));
    assert_eq!(corrected["session_id"], "s1");
    assert_eq!(corrected["trust_tier"], "T2");
    assert_eq!(me.contents(json!({})).await, ["Deploys use Kubernetes"]);
    assert_eq!(me.post("memories/purge", purge).await["purged"], 0);

    // The same text again supersedes instead of accumulating.
    me.store("Deploys use Kubernetes", json!({"memory_type":"profile"}))
        .await;
    assert_eq!(me.contents(json!({})).await.len(), 1);
    // Without a snapshot, replaced text does not remain in storage.
    assert_eq!(me.versions().await, 1);

    let last = me
        .post(
            "memories/correct",
            json!({"query":"kubernetes", "new_content":"Deploys use Nomad"}),
        )
        .await;
    let last = last["memory_id"].as_str().unwrap();
    let profile = me.ok(Method::GET, "profiles/me", json!({})).await;
    assert_eq!(profile["profile"], "Deploys use Nomad");
    assert_eq!(profile["stats"]["by_type"], json!({"profile":1}));
    let health = me.ok(Method::GET, "health/analyze", json!({})).await;
    assert_eq!(health["profile"]["total"], 1);
    assert_eq!(health["profile"]["contradiction_rate"], 1.0);
    let (status, body) = me
        .raw(Method::DELETE, &format!("memories/{last}"), json!({}))
        .await;
    assert_eq!((status, body.as_str()), (StatusCode::NO_CONTENT, ""));
    assert_eq!(me.versions().await, 0);
    me.clean().await;
    other.clean().await;
}

#[tokio::test]
#[ignore = "requires MatrixOne; run with ASTRA_TEST_DB_IT=1"]
async fn invalid_requests_change_nothing() {
    let me = Client::new().await;
    for (path, params, status) in [
        ("memories", json!({"content":" "}), 422),
        (
            "memories",
            json!({"content":"x".repeat(32 * 1024 + 1)}),
            422,
        ),
        ("memories", json!({"content":"x","memory_type":"odd"}), 422),
        ("memories", json!({"content":"x","session_id":""}), 422),
        ("memories", json!({"content":"x","branch":"b"}), 422),
        (
            "memories",
            json!({"content":"x","observed_at":"2999-01-01T00:00:00Z"}),
            422,
        ),
        ("memories", json!({"content":"password: hunter2"}), 403),
        (
            "memories/search",
            json!({"query":"x","session_scope":"only"}),
            422,
        ),
        (
            "memories/search",
            json!({"query":"x","memory_types":"working"}),
            422,
        ),
        ("memories/purge", json!({"topic":"everything"}), 422),
        ("snapshots", json!({"name":"Bad Name"}), 422),
        ("branches", json!({"name":"main"}), 409),
        ("branches/none/merge", json!({}), 404),
        ("snapshots/none/rollback", json!({}), 404),
        ("unknown", json!({}), 404),
    ] {
        let (actual, body) = me.raw(Method::POST, path, params).await;
        assert_eq!(actual.as_u16(), status, "{path}: {body}");
        assert!(!body.contains("hunter2"));
    }
    let (_, body) = me
        .raw(Method::POST, "memories", json!({"content":"password: x1"}))
        .await;
    assert!(body.starts_with("Blocked: Memory blocked: contains sensitive content ("));
    me.store("mail a@example.com", json!({})).await;
    assert_eq!(me.contents(json!({})).await, ["mail [email]"]);
    me.clean().await;
}

#[tokio::test]
#[ignore = "requires MatrixOne; run with ASTRA_TEST_DB_IT=1"]
async fn recall_matches_keywords_within_the_requested_scope() {
    let me = Client::new().await;
    for (content, extra) in [
        ("The billing service is written in Rust", json!({})),
        ("The web client is written in TypeScript", json!({})),
        ("报表 使用中文数据库", json!({"subject_id":"project:cn"})),
        (
            "100% coverage_is required",
            json!({"memory_type":"procedural"}),
        ),
        (
            "billing notes",
            json!({"memory_type":"working","session_id":"s1"}),
        ),
        (
            "billing notes",
            json!({"memory_type":"working","session_id":"s2"}),
        ),
    ] {
        me.store(content, extra).await;
    }
    assert_eq!(
        me.search("which service uses RUST?").await[0],
        "The billing service is written in Rust"
    );
    assert_eq!(me.search("数据库").await, ["报表 使用中文数据库"]);
    for nothing in ["%", "_", "' OR 1=1 --x9", "zebra"] {
        let found = me.search(nothing).await;
        assert!(
            found.is_empty() || nothing.contains("OR"),
            "{nothing}: {found:?}"
        );
    }
    let strict = me
        .post(
            "memories/retrieve",
            json!({"query":"billing", "session_id":"s1", "session_scope":"only"}),
        )
        .await;
    let scope = astra_memoria::MemoryScope::new(me.owner.clone(), "s1").unwrap();
    assert_eq!(
        astra_memoria::validate_strict_recall_payload(&strict, &scope)
            .unwrap()
            .len(),
        1
    );
    let typed = me
        .post(
            "memories/search",
            json!({"query":"billing coverage", "memory_types":["procedural"], "explain":true}),
        )
        .await;
    assert_eq!(contents(&typed["results"]), ["100% coverage_is required"]);

    // Feedback changes the order of otherwise equal notes.
    let first = me.store("cache policy alpha", json!({})).await;
    let second = me.store("cache policy beta", json!({})).await;
    assert_eq!(me.search("cache policy").await[0], "cache policy beta");
    me.post(
        &format!("memories/{first}/feedback"),
        json!({"signal":"useful","context":"helped"}),
    )
    .await;
    me.post(
        &format!("memories/{second}/feedback"),
        json!({"signal":"wrong"}),
    )
    .await;
    assert_eq!(me.search("cache policy").await[0], "cache policy alpha");
    me.clean().await;
}

/// MatrixOne can keep the NULL bit of a cached statement's first execution.
#[tokio::test]
#[ignore = "requires MatrixOne; run with ASTRA_TEST_DB_IT=1"]
async fn optional_fields_survive_statement_reuse() {
    let me = Client::new().await;
    for index in 0..30 {
        me.store(&format!("plain {index}"), json!({})).await;
        let id = me
            .store(
                &format!("scoped {index}"),
                json!({"session_id":"s", "subject_id":"p", "extra_metadata":{"n":index}}),
            )
            .await;
        let row = me
            .ok(Method::GET, &format!("memories/{id}"), json!({}))
            .await;
        assert_eq!(row["session_id"], "s");
        assert_eq!(row["subject_id"], "p");
        assert_eq!(row["extra_metadata"], json!({"n":index}));
    }
    me.clean().await;
}

#[tokio::test]
#[ignore = "requires MatrixOne; run with ASTRA_TEST_DB_IT=1"]
async fn large_sets_are_merged_and_purged_completely() {
    let me = Client::new().await;
    me.post("branches", json!({"name":"bulk"})).await;
    me.post("branches/bulk/checkout", json!({})).await;
    for index in 0..120 {
        me.store(&format!("item {index}"), json!({})).await;
    }
    me.post("branches/main/checkout", json!({})).await;
    let merged = me.post("branches/bulk/merge", json!({})).await;
    assert!(merged["result"].as_str().unwrap().contains("120 new"));
    let page = me.ok(Method::GET, "memories", json!({"limit":500})).await;
    let ids: Vec<_> = page["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["memory_id"].clone())
        .collect();
    assert_eq!(ids.len(), 120);
    assert_eq!(
        contents(
            &me.post("memories/search", json!({"query":"item","top_k":100}))
                .await
        )
        .len(),
        100
    );
    let purged = me
        .post("memories/purge", json!({"memory_ids":ids[..100]}))
        .await;
    assert_eq!(purged["purged"], 100);
    assert_eq!(me.contents(json!({"limit":500})).await.len(), 20);
    me.clean().await;
}

#[tokio::test]
#[ignore = "requires MatrixOne; run with ASTRA_TEST_DB_IT=1"]
async fn list_pages_are_complete_and_filtered() {
    let me = Client::new().await;
    for index in 0..5 {
        me.store(&format!("note {index}"), json!({"session_id":"s1"}))
            .await;
    }
    me.store("elsewhere", json!({"session_id":"s2"})).await;
    let (mut cursor, mut seen) = (None::<String>, Vec::new());
    loop {
        let mut query = json!({"session_id":"s1", "limit":"2"});
        if let Some(cursor) = &cursor {
            query["cursor"] = json!(cursor);
        }
        let page = me.ok(Method::GET, "memories", query).await;
        seen.extend(contents(&page["items"]));
        let last = page["items"].as_array().unwrap().last().unwrap()["memory_id"]
            .as_str()
            .map(str::to_owned);
        let Some(next) = page["next_cursor"].as_str() else {
            break;
        };
        assert!(astra_memoria::valid_next_cursor(
            next,
            cursor.as_deref(),
            last.as_deref()
        ));
        cursor = Some(next.to_owned());
    }
    assert_eq!(seen, ["note 4", "note 3", "note 2", "note 1", "note 0"]);
    me.clean().await;
}

#[tokio::test]
#[ignore = "requires MatrixOne; run with ASTRA_TEST_DB_IT=1"]
async fn rollback_restores_one_owner_and_keeps_other_snapshots() {
    let me = Client::new().await;
    let other = me.other_owner();
    let keep = me.store("original fact", json!({})).await;
    me.post("snapshots", json!({"name":"before"})).await;
    me.ok(
        Method::PUT,
        &format!("memories/{keep}/correct"),
        json!({"new_content":"changed fact"}),
    )
    .await;
    me.store("later fact", json!({})).await;
    me.post("snapshots", json!({"name":"after"})).await;
    other.store("untouched", json!({})).await;

    let diff = me.ok(Method::GET, "snapshots/before/diff", json!({})).await;
    assert_eq!(diff["snapshot_count"], 1);
    assert_eq!(diff["current_count"], 2);
    assert_eq!(diff["removed"][0]["content"], "original fact");
    assert_eq!(diff["added"].as_array().unwrap().len(), 2);

    me.post("snapshots/before/rollback", json!({})).await;
    assert_eq!(me.contents(json!({})).await, ["original fact"]);
    assert_eq!(other.contents(json!({})).await, ["untouched"]);
    me.post("snapshots/after/rollback", json!({})).await;
    assert_eq!(me.contents(json!({})).await, ["later fact", "changed fact"]);
    me.post("snapshots/before/rollback", json!({})).await;
    assert_eq!(me.contents(json!({})).await, ["original fact"]);
    assert_eq!(
        me.raw(Method::POST, "snapshots", json!({"name":"before"}))
            .await
            .0,
        StatusCode::CONFLICT
    );
    me.clean().await;
    other.clean().await;
}

#[tokio::test]
#[ignore = "requires MatrixOne; run with ASTRA_TEST_DB_IT=1"]
async fn safety_snapshots_are_bounded_and_release_deleted_text() {
    let me = Client::new().await;
    me.post("snapshots", json!({"name":"mine"})).await;
    for index in 0..25 {
        let id = me.store(&format!("secretless {index}"), json!({})).await;
        me.post("snapshots", json!({"name":format!("pre_forget_{index}")}))
            .await;
        me.post("memories/purge", json!({"memory_ids":[id]})).await;
    }
    let list = me.ok(Method::GET, "snapshots", json!({})).await;
    assert_eq!(list["total"], 20);
    let names: Vec<_> = list["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["name"].as_str().unwrap())
        .collect();
    assert!(names.contains(&"mine") && names.contains(&"pre_forget_24"));
    assert!(!names.contains(&"pre_forget_0"));
    // Each remaining safety snapshot holds exactly the note deleted after it.
    assert_eq!(me.versions().await, 19);
    me.post("snapshots/pre_forget_24/rollback", json!({})).await;
    assert_eq!(me.contents(json!({})).await, ["secretless 24"]);
    me.clean().await;
}

#[tokio::test]
#[ignore = "requires MatrixOne; run with ASTRA_TEST_DB_IT=1"]
async fn branches_isolate_changes_until_merged() {
    let me = Client::new().await;
    let base = me.store("uses black", json!({})).await;
    let doomed = me.store("old advice", json!({})).await;
    me.post("snapshots", json!({"name":"start"})).await;
    me.post("branches", json!({"name":"Try ruff"})).await;
    me.post("branches/Try%20ruff/checkout", json!({})).await;
    assert_eq!(
        me.raw(Method::POST, "snapshots/start/rollback", json!({}))
            .await
            .0,
        StatusCode::CONFLICT
    );
    me.ok(
        Method::PUT,
        &format!("memories/{base}/correct"),
        json!({"new_content":"uses ruff"}),
    )
    .await;
    me.store("branch idea", json!({})).await;
    me.post("branches/main/checkout", json!({})).await;
    assert_eq!(me.contents(json!({})).await, ["old advice", "uses black"]);
    me.post("memories/purge", json!({"memory_ids":[doomed]}))
        .await;

    let diff = me
        .ok(Method::GET, "branches/Try%20ruff/diff", json!({}))
        .await;
    let diff = diff["result"].as_str().unwrap();
    assert!(
        diff.contains("[new]") && diff.contains("branch idea"),
        "{diff}"
    );
    assert!(diff.contains(&format!("[modified] {base} →")), "{diff}");
    assert!(
        diff.contains("[behind]") && diff.contains("old advice"),
        "{diff}"
    );

    // Append never overwrites; replace then applies the skipped correction.
    let append = me
        .post("branches/Try%20ruff/merge", json!({"strategy":"append"}))
        .await;
    assert!(
        append["result"]
            .as_str()
            .unwrap()
            .contains("1 new, 0 replaced, 1 skipped")
    );
    assert_eq!(me.contents(json!({})).await, ["branch idea", "uses black"]);
    let replace = me.post("branches/Try%20ruff/merge", json!({})).await;
    assert!(
        replace["result"]
            .as_str()
            .unwrap()
            .contains("0 new, 1 replaced, 0 skipped")
    );
    assert_eq!(me.contents(json!({})).await, ["branch idea", "uses ruff"]);

    // A record deleted from main after a merge does not return.
    let page = me.ok(Method::GET, "memories", json!({})).await;
    let idea = page["items"][0]["memory_id"].clone();
    me.post("memories/purge", json!({"memory_ids":[idea]}))
        .await;
    me.post("branches/Try%20ruff/merge", json!({})).await;
    assert_eq!(me.contents(json!({})).await, ["uses ruff"]);

    me.post("branches", json!({"name":"past","from_snapshot":"start"}))
        .await;
    me.post("branches/past/checkout", json!({})).await;
    assert_eq!(me.contents(json!({})).await, ["old advice", "uses black"]);
    let list = me.ok(Method::GET, "branches", json!({})).await;
    assert_eq!(list["branches"].as_array().unwrap().len(), 3);
    me.clean().await;
}

#[tokio::test]
#[ignore = "requires MatrixOne; run with ASTRA_TEST_DB_IT=1"]
async fn maintenance_is_recoverable_and_rate_limited() {
    let me = Client::new().await;
    me.store("current", json!({})).await;
    me.store(
        "stale guess",
        json!({"trust_tier":"T4", "observed_at":"2020-01-01T00:00:00Z"}),
    )
    .await;
    let report = me.post("governance", json!({})).await;
    assert_eq!(report["quarantined"], 1);
    assert_eq!(me.contents(json!({})).await, ["current"]);
    assert_eq!(me.post("governance", json!({})).await["skipped"], true);
    let forced = me.post("governance", json!({"force":true})).await;
    assert_eq!(forced["quarantined"], 0);
    let snapshot = report["snapshot_name"].as_str().unwrap();
    me.post(&format!("snapshots/{snapshot}/rollback"), json!({}))
        .await;
    assert_eq!(me.contents(json!({})).await.len(), 2);

    for (content, session) in [
        ("release build uses cargo nextest profile", "s1"),
        ("release build uses cargo nextest runner", "s2"),
        ("release build uses cargo nextest config", "s3"),
    ] {
        me.store(content, json!({"session_id":session})).await;
    }
    let reflect = me.post("reflect", json!({"mode":"candidates"})).await;
    let group = &reflect["candidates"][0]["memories"];
    assert_eq!(group.as_array().unwrap().len(), 3);
    let overlap = me.post("consolidate", json!({})).await;
    assert_eq!(overlap["conflicts_detected"], 3);
    assert_eq!(me.contents(json!({})).await.len(), 5);
    me.clean().await;
}

#[tokio::test]
#[ignore = "requires MatrixOne; run with ASTRA_TEST_DB_IT=1"]
async fn concurrent_first_writes_and_corrections_are_serialized() {
    let me = Client::new().await;
    let writes = (0..8).map(|n| {
        let (memory, owner) = (me.memory.clone(), me.owner.clone());
        tokio::spawn(async move {
            let request = InlineMemoryRequest {
                method: Method::POST,
                path: "/v1/memories".into(),
                params: json!({"content":format!("fact {n}")}),
            };
            memory.call(&owner, request).await.status
        })
    });
    for write in writes.collect::<Vec<_>>() {
        assert_eq!(write.await.unwrap(), StatusCode::CREATED);
    }
    assert_eq!(me.contents(json!({})).await.len(), 8);

    // Only one of two racing corrections of a record can succeed.
    let id = me.store("contested", json!({})).await;
    let path = format!("memories/{id}/correct");
    let (a, b) = tokio::join!(
        me.raw(Method::PUT, &path, json!({"new_content":"left"})),
        me.raw(Method::PUT, &path, json!({"new_content":"right"})),
    );
    let mut statuses = [a.0.as_u16(), b.0.as_u16()];
    statuses.sort_unstable();
    assert_eq!(statuses, [200, 404]);
    assert_eq!(me.contents(json!({})).await.len(), 9);
    me.clean().await;
}
