//! Opt-in contract test against a real Memoria service.
//!
//! This is intentionally ignored by the offline suite. Run with:
//! `ASTRA_MEMORIA_ONLINE=1 cargo test -p astra-tools --test memoria_online_contract -- --ignored`

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use astra_memoria::{MemoriaPort, MemoriaToolTransport};
use astra_tools::memoria::{MemoriaToolGateway, MemoryIndexRuntime};
use serde_json::{Value, json};

fn parse_response(operation: &str, raw: &str) -> Result<Value, String> {
    let value: Value = serde_json::from_str(raw)
        .map_err(|error| format!("{operation} returned non-JSON output: {error}; body={raw}"))?;
    if value.get("error").is_some() {
        return Err(format!("{operation} failed: {value}"));
    }
    Ok(value)
}

/// Use the owner-only service contract used by the self-hosted server.
/// The upstream never receives a real user's identity from this test.
struct TestOwner(MemoriaToolTransport);

#[async_trait::async_trait]
impl MemoriaPort for TestOwner {
    async fn resolve_tool_transport(
        &self,
        _write: bool,
    ) -> Result<Option<MemoriaToolTransport>, String> {
        Ok(Some(self.0.clone()))
    }

    async fn retrieve_ext(
        &self,
        _query: &str,
        _session_id: Option<&str>,
        _top_k: usize,
        _filter_session: bool,
    ) -> Result<Vec<astra_memoria::MemoriaMemory>, astra_memoria::MemoriaOperationError> {
        unreachable!("the opening and organization views use typed list pages")
    }
}

#[tokio::test]
#[ignore = "requires ASTRA_MEMORIA_ONLINE=1 and a real MEMORIA_BASE_URL/MASTER_KEY"]
async fn a_preference_reaches_another_chat_and_expires_on_correction_and_deletion()
-> Result<(), String> {
    assert_eq!(std::env::var("ASTRA_MEMORIA_ONLINE").as_deref(), Ok("1"));
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let owner = format!("astra-profile-{nonce}");
    let source = format!("source-{nonce}");
    let other = format!("reader-{nonce}");
    let port = TestOwner(MemoriaToolTransport {
        base_url: std::env::var("MEMORIA_BASE_URL").unwrap(),
        credential: std::env::var("MEMORIA_MASTER_KEY").unwrap(),
        owner_user_id: owner.clone(),
        owner_scoped_master: true,
        inline: None,
    });
    let gateway = MemoriaToolGateway::new(None, None).with_memoria_port(Arc::new(port));
    let runtime = MemoryIndexRuntime::default();
    let budget = Duration::from_secs(5);
    let open = || async {
        gateway
            .opening_index(&owner, &other, &runtime, budget)
            .await
            .map_err(|e| e.to_string())
    };
    let empty = open().await?;
    assert!(empty.notes.is_empty());
    let initial = "Start status reports with a summary.";
    let corrected = "Start status reports with the impact.";
    let result = gateway
        .call(
            "remember",
            &json!({
                "user_id":owner, "session_id":source, "memory_type":"profile", "content":initial
            }),
        )
        .await;
    let mut id = astra_memoria::confirmed_memory_id(&parse_response("remember", &result)?)?;
    // Keep cleanup outside the assertions so a failed read cannot strand a note.
    let outcome: Result<(), String> = async {
        let current = open().await?;
        let page = gateway
            .session_index(&source, budget)
            .await
            .map_err(|e| e.to_string())?;
        for notes in [&current.notes, &page.notes] {
            if notes.len() != 1 || notes[0].memory_id != id || notes[0].content != initial {
                return Err("stored profile missing from an opening or organization page".into());
            }
        }
        if empty.index.is_current() || !open().await?.reused {
            return Err("the new preference did not replace the empty snapshot".into());
        }
        let result = gateway
            .call(
                "update",
                &json!({
                    "user_id":owner, "session_id":source, "memory_id":id,
                    "content":corrected, "reason":"test a user correction"
                }),
            )
            .await;
        id = astra_memoria::confirmed_memory_id(&parse_response("correct", &result)?)?;
        let fresh = open().await?;
        if current.index.is_current()
            || fresh.notes.len() != 1
            || fresh.notes[0].memory_id != id
            || fresh.notes[0].content != corrected
        {
            return Err("correction did not replace the previous preference".into());
        }
        Ok(())
    }
    .await;
    let cleanup = gateway.call("forget", &json!({
        "user_id":owner,"session_id":source,"memory_id":id,"reason":"online contract cleanup"
    })).await;
    assert_eq!(parse_response("forget", &cleanup)?["status"], "completed");
    assert!(open().await?.notes.is_empty());
    outcome
}

#[tokio::test]
#[ignore = "requires ASTRA_MEMORIA_ONLINE=1 and a real MEMORIA_BASE_URL/MASTER_KEY"]
async fn missing_identity_is_actionable_without_poisoning_live_memory_service_health() {
    assert_eq!(
        std::env::var("ASTRA_MEMORIA_ONLINE").as_deref(),
        Ok("1"),
        "explicitly opt in with ASTRA_MEMORIA_ONLINE=1"
    );
    assert!(
        std::env::var("MEMORIA_MASTER_KEY").is_ok(),
        "MEMORIA_MASTER_KEY is required for the real-service contract"
    );

    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let gateway = MemoriaToolGateway::new(None, None);
    let owner = format!("astra-contract-{nonce}");
    let content = format!("Astra online memory contract nonce {nonce}");
    let stored_raw = gateway
        .call(
            "remember",
            &json!({
                "user_id": owner,
                "tags": ["contract"],
                "importance": 0.75,
                "content": content,
                "memory_type": "semantic",
            }),
        )
        .await;
    let stored = parse_response("remember", &stored_raw).unwrap();
    let mut memory_id = stored
        .get("memory_id")
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .expect("real remember response must return an exact memory_id")
        .to_string();

    let outcome: Result<(), String> = async {
        let recalled = gateway
            .call(
                "recall",
                &json!({"user_id": owner, "query": content, "memory_type": "semantic"}),
            )
            .await;
        let page = parse_response("recall stored note", &recalled)?;
        let rows = astra_memoria::strict_recall_entries(&page)?;
        if !rows
            .iter()
            .any(|row| row["memory_id"] == memory_id && row["memory_type"] == "semantic")
        {
            return Err("typed recall missed the freshly stored note".into());
        }

        for attempt in 1..=2 {
            let missing_id = format!("astra-online-missing-{nonce}-{attempt}");
            let raw = gateway
                .call(
                    "update",
                    &json!({
                        "user_id": owner,
                        "memory_id": missing_id,
                        "content": "must not be created",
                        "reason": "verify missing-identity error contract",
                    }),
                )
                .await;
            let value: Value = serde_json::from_str(&raw)
                .map_err(|error| format!("missing update returned invalid JSON: {error}"))?;
            if value["error"]["code"] != "memory_not_found" {
                return Err(format!(
                    "missing update must return memory_not_found, got: {value}"
                ));
            }
            if gateway.is_circuit_open() {
                return Err("a deterministic 404 poisoned the availability circuit".to_string());
            }
        }

        let corrected = gateway
            .call(
                "update",
                &json!({
                    "user_id": owner,
                    "memory_id": memory_id,
                    "content": format!("{content} corrected"),
                    "reason": "verify a valid call still succeeds after missing identities",
                }),
            )
            .await;
        let receipt = parse_response("valid update after two 404 responses", &corrected)?;
        let replacement = receipt["memory_id"]
            .as_str()
            .ok_or("missing correction ID")?;
        // Corrections supersede the old ID. Clean up the active replacement
        // even when the subsequent metadata check fails.
        memory_id = replacement.to_owned();
        let detail = gateway
            .call("expand", &json!({"user_id":owner,"memory_id":memory_id}))
            .await;
        let note = parse_response("expand correction", &detail)?;
        if note["extra_metadata"]["tags"] != json!(["contract"])
            || note["extra_metadata"]["importance"] != 0.75
        {
            return Err("correction did not preserve tags and importance".into());
        }
        Ok(())
    }
    .await;

    let cleanup = gateway
        .call(
            "forget",
            &json!({
                "memory_id": memory_id,
                "user_id": owner,
                "reason": "online contract cleanup",
            }),
        )
        .await;
    let receipt = parse_response("cleanup", &cleanup).unwrap();
    assert_eq!(receipt["status"], "completed", "{receipt}");
    outcome.unwrap();
}
