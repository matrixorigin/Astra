//! A human message that was already sent must stay in the provider's reusable
//! prefix. Requests are captured by the loopback provider after the production
//! Server loop assembled them.
#![cfg(feature = "e2e-hooks")]

use astra_runtime::server::provider_test_support::{
    ProviderGateway, ProviderObservationsFixture, ProviderResponse, ProviderScript,
    bind_server_workspace, loop_state, server_host_builder,
};
use astra_runtime::server::tool_transport::{
    ExecutionBindingSnapshot, ExecutorBinding, WorkspaceBinding,
};
use astra_runtime::turn::agentic_loop::finalization::run_agentic_loop_with_host;
use serde_json::{Value, json};

const MODEL: &str = "context-order-fixture";

fn reply(read: Option<&str>) -> ProviderResponse {
    let mut message = json!({"role": "assistant", "content": "Done."});
    if let Some(path) = read {
        message = json!({"role": "assistant", "content": "", "tool_calls": [{
            "id": format!("read-{path}"), "type": "function", "function": {
                "name": "read_file", "arguments": json!({"path": path}).to_string()}}]});
    }
    ProviderResponse::OpenAi(json!({
        "id": format!("response-{}", uuid::Uuid::new_v4()), "model": MODEL,
        "choices": [{"index": 0, "message": message,
            "finish_reason": if read.is_some() { "tool_calls" } else { "stop" }}],
        "usage": {"prompt_tokens": 42, "completion_tokens": 7, "total_tokens": 49},
    }))
}

#[tokio::test]
async fn sent_human_message_stays_in_the_reusable_prefix() {
    let gateway = ProviderGateway::start(vec![ProviderScript::new(
        "context order",
        |request| request.body["model"] == MODEL,
        vec![reply(Some("a.txt")), reply(Some("b.txt")), reply(None)],
    )])
    .await;
    let workspace = tempfile::TempDir::new().unwrap();
    for name in ["a.txt", "b.txt"] {
        std::fs::write(workspace.path().join(name), "evidence\n").unwrap();
    }
    let session = format!("order-{}", uuid::Uuid::new_v4());
    let ledger = ProviderObservationsFixture::default();
    // `None`: the model declares no `prompt_cache_capability`.
    let mut host = server_host_builder(&gateway, &ledger, &session, "openai", MODEL, None)
        .with_static_tool_catalog_admissible(true)
        .with_execution_binding_snapshot(ExecutionBindingSnapshot::inferred(
            WorkspaceBinding::server_sandbox(workspace.path()),
            ExecutorBinding::server_local(),
        ))
        .build();
    let human = format!(
        "HUMAN: read the notes. {}",
        "plain note text ".repeat(4_000)
    );
    let mut state = loop_state(&session, Vec::new(), &human);
    bind_server_workspace(&mut state, workspace.path()).await;
    state.skills.request_constraints.allowed_tools =
        Some(["read_file".to_owned()].into_iter().collect());
    run_agentic_loop_with_host(&mut host, &mut state)
        .await
        .unwrap();

    let requests = gateway.requests.lock().await;
    assert_eq!(requests.len(), 3, "the scripted conversation drifted");
    let mut positions = Vec::new();
    let mut reusable_prefixes = Vec::new();
    for (number, request) in requests.iter().enumerate() {
        let messages = request.body["messages"].as_array().unwrap();
        let order = messages
            .iter()
            .map(|message| {
                let text = message["content"].as_str().unwrap_or_default();
                let kind = match message["role"].as_str().unwrap() {
                    "user" if text.contains("active_turn_frame.v1") => "runtime(turn frame)",
                    "user" if text.contains("<astra-runtime-context>") => "runtime",
                    "user" if text.starts_with("HUMAN") => "human",
                    role => role,
                };
                format!("{kind}({})", text.chars().count())
            })
            .collect::<Vec<_>>();
        println!("request {}: {}", number + 1, order.join(" | "));
        let position = messages.iter().position(|message: &Value| {
            message["content"]
                .as_str()
                .is_some_and(|text| text.starts_with("HUMAN"))
        });
        positions.push(position);
        reusable_prefixes.push(messages[..=position.expect("human message missing")].to_vec());
    }
    assert_eq!(
        positions,
        vec![Some(1); requests.len()],
        "the human message must follow only the stable system message"
    );
    assert!(
        reusable_prefixes.windows(2).all(|pair| pair[0] == pair[1]),
        "the provider-final prefix through the sent human message changed"
    );
}
