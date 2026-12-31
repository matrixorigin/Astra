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
use serde_json::json;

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

    gateway.assert_complete();
    ledger.assert_quiescent();
    let requests = gateway.requests.lock().await;
    assert_eq!(requests.len(), 3);
    let first = &requests[0].body["messages"];
    assert_eq!(first[0]["role"], "system");
    assert_eq!(first[1]["role"], "user");
    assert_eq!(first[1]["content"], human);
    for request in &requests[1..] {
        let messages = request.body["messages"].as_array().unwrap();
        assert_eq!(&messages[..2], &first.as_array().unwrap()[..2]);
    }
}
