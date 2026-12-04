use super::*;
use crate::server::run::lifecycle::tests::{
    admitted_provider_file_request, admitted_provider_runner_parent,
    inherited_provider_runner_child,
};
use astra_services::runs::WorkspaceAuthorityRequest;
use astra_tools::ToolExecutor;

fn register(
    pool: &astra_server_types::edge_connection_pool::EdgeConnectionPool,
    owner: &str,
    provider: &str,
    root: &str,
    sender: tokio::sync::mpsc::Sender<astra_server_types::edge_connection_pool::EdgeOutbound>,
) {
    pool.commit_authenticated_reconnect(
        pool.begin_reconnect(owner, "runner-r1"),
        owner,
        "runner-r1",
        None,
        Some(root.into()),
        Some(edge_runtime_environment_advertisement("runner-r1")),
        Some("workspace-1".into()),
        None,
        None,
        None,
        Some(provider.into()),
        sender,
    );
}

async fn authorization_server() -> (String, tokio::task::JoinHandle<()>) {
    let app = axum::Router::new().route(
        "/authorize",
        axum::routing::post(|| async { axum::http::StatusCode::NO_CONTENT }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/authorize", listener.local_addr().unwrap());
    (
        endpoint,
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() }),
    )
}

#[tokio::test]
async fn admitted_provider_runner_writes_diagram_originals_without_cross_provider_delivery() {
    let workspace = tempfile::tempdir().unwrap();
    let root = workspace.path().canonicalize().unwrap();
    let root_text = root.to_str().unwrap();
    let pool = astra_server_types::edge_connection_pool::EdgeConnectionPool::new();
    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    let (other_tx, mut other_rx) = tokio::sync::mpsc::channel(1);
    register(&pool, "edge-owner", "moi", root_text, tx);
    // Same public Runner ID and scope, but a distinct provider owned by the
    // requesting account. Ordinary user/workspace lookup would pick this one.
    register(
        &pool,
        "other-provider-account",
        "other",
        "/private/other",
        other_tx,
    );
    let (endpoint, server) = authorization_server().await;
    for (file, content) in [
        (
            "diagram.drawio",
            "<mxfile><diagram>Start → Done</diagram></mxfile>",
        ),
        (
            "diagram.excalidraw",
            r#"{"type":"excalidraw","version":2,"elements":[]}"#,
        ),
    ] {
        let mut invocation = admitted_provider_file_request(
            pool.clone(),
            &endpoint,
            WorkspaceAuthorityRequest::ReadWrite,
        )
        .await;
        assert_eq!(invocation.workspace.cwd.as_deref(), Some(root_text));
        assert!(invocation.provider_runner_registration_required);
        invocation.args = json!({"path": file, "content": content});
        let dispatch = Arc::new(StaticEdgeDispatch::default());
        let service = ToolExecutionService::builder()
            .edge_connection_pool(pool.clone())
            .edge_dispatch_service(dispatch.clone())
            .build();
        let task = tokio::spawn(async move {
            service
                .execute(invocation, &CountingLocalTransport::new())
                .await
        });
        let message = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .unwrap()
            .unwrap()
            .into_attempted_message();
        let astra_server_types::EdgeServerMessage::ToolRequest {
            request_id,
            delivery_generation,
            tool,
            args,
            ..
        } = message
        else {
            panic!("expected admitted file request")
        };
        assert_eq!(tool, "write_file");
        assert!(other_rx.try_recv().is_err());
        let runner = astra_tools::executor::DefaultToolExecutor::for_workspace(
            &root,
            "edge-owner",
            "runner-session",
        );
        let result = runner.execute(&tool, &args).await;
        assert!(!result.is_error, "{result:?}");
        assert_eq!(std::fs::read(root.join(file)).unwrap(), content.as_bytes());
        assert!(pool.deliver_tool_result(
            "edge-owner",
            "runner-r1",
            &request_id,
            delivery_generation,
            astra_server_types::edge_connection_pool::EdgeToolResult {
                output: result.output,
                is_error: false,
                duration_ms: Some(1),
                tool_result_fields: None
            }
        ));
        assert!(!task.await.unwrap().is_error);
        assert_eq!(
            *dispatch.inserted_edge_agent_ids.lock().unwrap(),
            vec!["runner-r1"]
        );
    }
    server.abort();
}

#[tokio::test]
async fn admitted_provider_runner_read_only_and_lost_registration_fail_before_delivery() {
    let pool = astra_server_types::edge_connection_pool::EdgeConnectionPool::new();
    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    register(&pool, "edge-owner", "moi", "/runner/workspace", tx);
    let (endpoint, server) = authorization_server().await;
    for authority in [
        WorkspaceAuthorityRequest::ReadOnly,
        WorkspaceAuthorityRequest::ReadWrite,
    ] {
        let invocation = admitted_provider_file_request(pool.clone(), &endpoint, authority).await;
        let invocation = if authority == WorkspaceAuthorityRequest::ReadWrite {
            // Live registration is deliberately absent from durable payloads.
            // The required marker must survive replay and prohibit fallback.
            let replay: ToolExecutionRequest =
                serde_json::from_value(serde_json::to_value(&invocation).unwrap()).unwrap();
            assert!(replay.provider_runner_registration_required);
            assert!(replay.provider_runner_registration.is_none());
            replay
        } else {
            invocation
        };
        let local = CountingLocalTransport::new();
        let dispatch = Arc::new(StaticEdgeDispatch::default());
        let service = ToolExecutionService::builder()
            .edge_connection_pool(pool.clone())
            .edge_dispatch_service(dispatch.clone())
            .build();
        let result = service.execute(invocation, &local).await;
        assert!(result.is_error, "{result:?}");
        assert!(rx.try_recv().is_err());
        assert_eq!(local.calls(), 0);
        assert!(dispatch.inserted_edge_agent_ids.lock().unwrap().is_empty());
    }
    server.abort();
}

#[tokio::test]
async fn admitted_provider_runner_reconnect_during_authorization_cannot_receive_write() {
    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let app = axum::Router::new().route(
        "/authorize",
        axum::routing::post({
            let started = started.clone();
            let release = release.clone();
            move || {
                let started = started.clone();
                let release = release.clone();
                async move {
                    started.notify_one();
                    release.notified().await;
                    axum::http::StatusCode::NO_CONTENT
                }
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/authorize", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let pool = astra_server_types::edge_connection_pool::EdgeConnectionPool::new();
    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    register(&pool, "edge-owner", "moi", "/runner/old", tx);
    let invocation = admitted_provider_file_request(
        pool.clone(),
        &endpoint,
        WorkspaceAuthorityRequest::ReadWrite,
    )
    .await;
    let service = ToolExecutionService::builder()
        .edge_connection_pool(pool.clone())
        .edge_dispatch_service(Arc::new(StaticEdgeDispatch::default()))
        .build();
    let task = tokio::spawn(async move {
        service
            .execute(invocation, &CountingLocalTransport::new())
            .await
    });
    tokio::time::timeout(Duration::from_secs(2), started.notified())
        .await
        .unwrap();
    let (replacement, mut replacement_rx) = tokio::sync::mpsc::channel(1);
    register(&pool, "edge-owner", "moi", "/runner/new", replacement);
    release.notify_one();
    let result = task.await.unwrap();
    assert!(result.is_error, "{result:?}");
    assert_eq!(result.metadata.unwrap()["execution_started"], false);
    assert!(rx.try_recv().is_err());
    assert!(replacement_rx.try_recv().is_err());
    server.abort();
}

#[tokio::test]
async fn durable_provider_decision_cannot_rebind_to_reconnected_runner() {
    use crate::server::tool_invocation_decision::ToolInvocationDecisionSnapshot;
    use crate::server::tool_route_selection::ToolExecutionRouteKind;
    let pool = astra_server_types::edge_connection_pool::EdgeConnectionPool::new();
    let (tx, _rx) = tokio::sync::mpsc::channel(1);
    register(&pool, "edge-owner", "moi", "/runner/workspace", tx);
    let (endpoint, server) = authorization_server().await;
    let mut original = admitted_provider_file_request(
        pool.clone(),
        &endpoint,
        WorkspaceAuthorityRequest::ReadWrite,
    )
    .await;
    original.policy.admission_snapshot = Some(Default::default());
    let snapshot = ToolInvocationDecisionSnapshot::resolve(
        &original,
        ToolExecutionRouteKind::EdgeBound,
        &astra_runtime_env::ToolRegistry::builtins(),
    )
    .unwrap();
    let restored =
        ToolInvocationDecisionSnapshot::from_durable(&snapshot.durable().unwrap()).unwrap();
    let mut same_connection = original.clone();
    restored.apply_to_request(&mut same_connection).unwrap();
    assert!(same_connection.provider_runner_registration.is_some());
    let (replacement, mut rx) = tokio::sync::mpsc::channel(1);
    register(&pool, "edge-owner", "moi", "/runner/workspace", replacement);
    let mut replay = admitted_provider_file_request(
        pool.clone(),
        &endpoint,
        WorkspaceAuthorityRequest::ReadWrite,
    )
    .await;
    // Hold the durable invocation identity fixed while its newly admitted
    // runtime would otherwise bring a fresh socket into this old decision.
    replay.run_id = original.run_id;
    restored.apply_to_request(&mut replay).unwrap();
    assert!(replay.provider_runner_registration_required);
    assert!(replay.provider_runner_registration.is_none());
    let dispatch = Arc::new(StaticEdgeDispatch::default());
    let service = ToolExecutionService::builder()
        .edge_connection_pool(pool)
        .edge_dispatch_service(dispatch.clone())
        .build();
    assert!(
        service
            .execute(replay, &CountingLocalTransport::new())
            .await
            .is_error
    );
    assert!(rx.try_recv().is_err());
    assert!(dispatch.inserted_edge_agent_ids.lock().unwrap().is_empty());
    server.abort();
}

#[tokio::test]
async fn inherited_provider_runner_keeps_parent_connection_after_reconnect() {
    for new_root in ["/runner/new", "/runner", "/runner/old"] {
        let pool = astra_server_types::edge_connection_pool::EdgeConnectionPool::new();
        let (original_tx, mut original_rx) = tokio::sync::mpsc::channel(1);
        register(&pool, "edge-owner", "moi", "/runner/old", original_tx);
        let (endpoint, server) = authorization_server().await;
        let (parent, _) = admitted_provider_runner_parent(
            pool.clone(),
            &endpoint,
            WorkspaceAuthorityRequest::ReadWrite,
        )
        .await;
        let parent_request = parent.tool_execution_request(
            "write_file",
            &json!({"path":"diagram.drawio","content":"<mxfile/>"}),
        );
        let (replacement, mut replacement_rx) = tokio::sync::mpsc::channel(1);
        register(&pool, "edge-owner", "moi", new_root, replacement);
        let service = ToolExecutionService::builder()
            .edge_connection_pool(pool)
            .edge_dispatch_service(Arc::new(StaticEdgeDispatch::default()))
            .build();
        let child = inherited_provider_runner_child(&parent, &parent_request, service.clone());
        let invocation = child.tool_execution_request(
            "write_file",
            &json!({
                "_run_id":"child-run", "_turn_chain_id":"child-turn", "_tool_call_id":"child-write",
                "path":"diagram.drawio","content":"<mxfile/>"
            }),
        );
        assert!(invocation.provider_runner_registration_required);
        assert!(invocation.runtime_edge_dispatch_authorization_required);
        assert!(invocation.provider_runner_registration.is_some());
        let result = service
            .execute(invocation, &CountingLocalTransport::new())
            .await;
        assert!(result.is_error, "{new_root}: {result:?}");
        assert!(original_rx.try_recv().is_err());
        assert!(replacement_rx.try_recv().is_err());
        server.abort();
    }
}

#[tokio::test]
async fn inherited_provider_runner_reauthorizes_files_and_retains_bash_process_grant() {
    for (status, tool) in [
        (axum::http::StatusCode::FORBIDDEN, "write_file"),
        (axum::http::StatusCode::NO_CONTENT, "write_file"),
        (axum::http::StatusCode::NO_CONTENT, "bash"),
    ] {
        let calls = Arc::new(AtomicUsize::new(0));
        let app = axum::Router::new().route(
            "/authorize",
            axum::routing::post({
                let calls = calls.clone();
                move || {
                    let calls = calls.clone();
                    async move {
                        calls.fetch_add(1, Ordering::SeqCst);
                        status
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/authorize", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let pool = astra_server_types::edge_connection_pool::EdgeConnectionPool::new();
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        register(&pool, "edge-owner", "moi", "/runner/workspace", tx);
        let (parent, _) = admitted_provider_runner_parent(
            pool.clone(),
            &endpoint,
            WorkspaceAuthorityRequest::ReadWrite,
        )
        .await;
        let parent_request = parent.tool_execution_request(
            "write_file",
            &json!({"path":"diagram.drawio","content":"<mxfile/>"}),
        );
        let service = ToolExecutionService::builder()
            .edge_connection_pool(pool.clone())
            .edge_dispatch_service(Arc::new(StaticEdgeDispatch::default()))
            .build();
        let child = inherited_provider_runner_child(&parent, &parent_request, service.clone());
        let invocation = child.tool_execution_request(
            tool,
            &json!({
                "_run_id":"child-run", "_turn_chain_id":"child-turn", "_tool_call_id":"child-call",
                "path":"diagram.drawio", "content":"<mxfile/>", "command":"true"
            }),
        );
        assert!(invocation.runtime_edge_dispatch_authorization_required);
        assert_eq!(
            invocation.runtime_process_authorization_required,
            tool == "bash"
        );
        let task = tokio::spawn(async move {
            service
                .execute(invocation, &CountingLocalTransport::new())
                .await
        });
        if status == axum::http::StatusCode::FORBIDDEN {
            assert!(task.await.unwrap().is_error);
            assert!(rx.try_recv().is_err());
        } else {
            let message = tokio::time::timeout(Duration::from_secs(2), rx.recv())
                .await
                .unwrap()
                .unwrap()
                .into_attempted_message();
            let astra_server_types::EdgeServerMessage::ToolRequest {
                request_id,
                delivery_generation,
                runtime_process_authorization,
                runtime_process_authorization_required,
                ..
            } = message
            else {
                panic!("expected child tool request")
            };
            assert_eq!(runtime_process_authorization_required, tool == "bash");
            assert_eq!(
                runtime_process_authorization
                    .as_ref()
                    .map(|grant| grant.authorization.as_str()),
                (tool == "bash").then_some("Bearer runtime-grant")
            );
            assert!(pool.deliver_tool_result(
                "edge-owner",
                "runner-r1",
                &request_id,
                delivery_generation,
                astra_server_types::edge_connection_pool::EdgeToolResult {
                    output: "child-result".into(),
                    is_error: false,
                    duration_ms: Some(1),
                    tool_result_fields: None
                }
            ));
            assert!(!task.await.unwrap().is_error);
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        server.abort();
    }
}
