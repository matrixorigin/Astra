//! Opt-in contract test against a real Memoria service.
//!
//! This is intentionally ignored by the offline suite. Run with:
//! `ASTRA_MEMORIA_ONLINE=1 cargo test -p astra-tools --test memoria_online_contract -- --ignored`

use std::time::{SystemTime, UNIX_EPOCH};

use astra_tools::memoria::MemoriaToolGateway;
use serde_json::{Value, json};

fn parse_response(operation: &str, raw: &str) -> Result<Value, String> {
    let value: Value = serde_json::from_str(raw)
        .map_err(|error| format!("{operation} returned non-JSON output: {error}; body={raw}"))?;
    if value.get("error").is_some() {
        return Err(format!("{operation} failed: {value}"));
    }
    Ok(value)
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
