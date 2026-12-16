//! End-to-end integration test for the edge WebSocket agent infrastructure.
//!
//! Verifies:
//! 1. Edge agent connects to `GET /edge/ws` and authenticates
//! 2. Edge appears in the connection pool for the authenticated user
//! 3. Tool request → result roundtrip works via pool + WS
//! 4. After edge disconnects, it disappears from the pool
//! 5. Multiple edges per user tracked correctly

use std::collections::{HashMap, HashSet};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;

use astra_runtime::server::tool_transport::{
    ExecutorBinding, ExecutorStatus, ServerLocalToolTransport, ToolExecutionRequest,
    ToolExecutionService, ToolPolicySnapshot, ToolTransportKind, WorkspaceAuthority,
    WorkspaceBinding,
};
use astra_runtime::{
    AppState, AuthLoginRequestData, AuthRefreshRequestData, AuthRegisterRequestData, AuthService,
    AuthUserRecord, ErrorResponse, HealthChecker, ServiceInfo, build_app,
};
use astra_services::multi_agent::edge_dispatch::{
    EDGE_RELAY_OWNER_LIMIT, PreparedEdgeDispatch, RELAY_PAYLOAD_BUDGET_KIB,
};
use astra_services::multi_agent::{
    EdgeDispatchDelivery, EdgeDispatchDeliveryError, EdgeDispatchIdentity, EdgeDispatchRow,
    EdgeDispatchService,
};
use async_trait::async_trait;
use axum::http::{HeaderMap, StatusCode};
use futures_util::{FutureExt, SinkExt, StreamExt};
use serde_json::json;
use tokio::sync::Notify;
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async,
    tungstenite::{Message, client::IntoClientRequest},
};

fn parse_dispatch_payload(json: &str) -> serde_json::Value {
    serde_json::from_str(json).expect("valid dispatch fixture")
}

fn assert_relay_delivery_payload(request: &serde_json::Value, admitted: &serde_json::Value) {
    let budget_ms = admitted["timeout_secs"].as_u64().unwrap() * 1_000;
    assert!(request["execution_deadline_unix_ms"].as_u64().is_some());
    assert!(
        request["execution_timeout_ms"]
            .as_u64()
            .is_some_and(|ms| ms > 0 && ms <= budget_ms)
    );
    assert_eq!(request["args"].to_string(), admitted["args"].to_string());
    let mut forwarded = request.clone();
    forwarded["execution_deadline_unix_ms"] = admitted["execution_deadline_unix_ms"].clone();
    forwarded["execution_timeout_ms"] = admitted["execution_timeout_ms"].clone();
    assert_eq!(
        &forwarded, admitted,
        "relay may adjust only the execution cutoff"
    );
}

// ── Stubs ────────────────────────────────────────────────────────────

#[derive(Default)]
struct CapacityTestRegistry {
    record: Mutex<Option<astra_services::multi_agent::EdgeAgentRecord>>,
    unavailable: std::sync::atomic::AtomicBool,
    block_unregister: std::sync::atomic::AtomicBool,
    unregister_calls: AtomicUsize,
    unregister_failures: AtomicUsize,
    unregister_started: Notify,
    continue_unregister: Notify,
}

#[async_trait]
impl astra_services::multi_agent::EdgeRegistryService for CapacityTestRegistry {
    async fn register_or_update(
        &self,
        user: &str,
        agent: &str,
        socket: &str,
        hostname: Option<&str>,
        worktree: Option<&str>,
        capabilities: Option<serde_json::Value>,
        workspace: Option<&str>,
    ) -> Result<astra_services::multi_agent::EdgeAgentRecord, String> {
        use astra_services::multi_agent::UnconfiguredEdgeRegistryService;
        let mut record = UnconfiguredEdgeRegistryService
            .register_or_update(
                user,
                agent,
                socket,
                hostname,
                worktree,
                capabilities,
                workspace,
            )
            .await?;
        let mut current = self.record.lock().unwrap();
        if let Some(previous) = current
            .as_ref()
            .filter(|previous| previous.user_id == user && previous.edge_agent_id == agent)
        {
            record.registry_id.clone_from(&previous.registry_id);
        }
        *current = Some(record.clone());
        Ok(record)
    }
    async fn find_by_agent_id_and_workspace(
        &self,
        agent: &str,
        workspace: Option<&str>,
    ) -> Result<Option<astra_services::multi_agent::EdgeAgentRecord>, String> {
        if self.unavailable.load(Ordering::SeqCst) {
            return Err("test registry unavailable".into());
        }
        Ok(self
            .record
            .lock()
            .unwrap()
            .clone()
            .filter(|row| row.edge_agent_id == agent && row.workspace_id.as_deref() == workspace))
    }
    async fn list_by_user(
        &self,
        user: &str,
    ) -> Result<Vec<astra_services::multi_agent::EdgeAgentRecord>, String> {
        if self.unavailable.load(Ordering::SeqCst) {
            return Err("test registry unavailable".into());
        }
        Ok(self
            .record
            .lock()
            .unwrap()
            .clone()
            .filter(|row| row.user_id == user)
            .into_iter()
            .collect())
    }
    async fn heartbeat(
        &self,
        user: &str,
        agent: &str,
        socket: &str,
        _claim: Option<&str>,
    ) -> Result<(), astra_services::multi_agent::HeartbeatError> {
        if self.record.lock().unwrap().as_ref().is_some_and(|row| {
            row.user_id == user && row.edge_agent_id == agent && row.edge_id == socket
        }) {
            Ok(())
        } else {
            Err(astra_services::multi_agent::HeartbeatError::Superseded)
        }
    }
    async fn unregister_generation(
        &self,
        user: &str,
        agent: &str,
        socket: &str,
    ) -> Result<bool, String> {
        self.unregister_calls.fetch_add(1, Ordering::SeqCst);
        if self
            .unregister_failures
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |remaining| {
                remaining.checked_sub(1)
            })
            .is_ok()
        {
            return Err("temporary registry outage".into());
        }
        if self.block_unregister.load(Ordering::SeqCst) {
            self.unregister_started.notify_one();
            self.continue_unregister.notified().await;
        }
        let mut record = self.record.lock().unwrap();
        if record.as_ref().is_some_and(|row| {
            row.user_id == user && row.edge_agent_id == agent && row.edge_id == socket
        }) {
            *record = None;
            Ok(true)
        } else {
            Ok(false)
        }
    }
}

async fn spawn_capacity_node(
    registry: Arc<CapacityTestRegistry>,
    configured_origin: bool,
) -> (std::net::SocketAddr, AppState, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut state = AppState::new(ServiceInfo::default(), Arc::new(StubHealthChecker))
        .with_auth_service(Arc::new(BindingAuthService {
            binding: astra_services::EdgeTokenBinding::Bound {
                edge_agent_id: "capacity-edge".into(),
                workspace_id: "test-workspace".into(),
            },
        }))
        .with_edge_registry_service(registry);
    if configured_origin {
        state = state
            .with_edge_capacity_relay_origin(format!("http://{addr}"))
            .unwrap();
    }
    let app = build_app(state.clone());
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (addr, state, server)
}

#[tokio::test(flavor = "current_thread")]
#[serial_test::serial]
async fn capacity_real_handshake_cross_node_routing_reconnect_and_no_replay() {
    use base64::Engine;
    let previous_key = std::env::var_os("ASTRA_BACKEND_SERVICE_KEY");
    // This is the only service-capacity test in this executable; ordinary
    // Edge tests do not consume this service-only setting.
    unsafe {
        std::env::set_var("ASTRA_BACKEND_SERVICE_KEY", "capacity-test-key");
    }
    let registry = Arc::new(CapacityTestRegistry::default());
    let (node_a, state_a, server_a) = spawn_capacity_node(registry.clone(), true).await;
    let (node_b, state_b, server_b) = spawn_capacity_node(registry.clone(), true).await;
    let public = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode([7; 32]);
    let mut advertisement = edge_capabilities("capacity-edge");
    advertisement["capacity_rpc_v1"] = json!([{"id":"approved", "public_key":public}]);
    advertisement["capacity_relay_v1"] = json!({"origin":"http://attacker.invalid"});
    let auth = json!({"type":"edge_auth", "edge_agent_id":"capacity-edge", "materialization_id":"capacity-device",
        "interaction_api_major":astra_server_types::AGENT_INTERACTION_API_MAJOR, "capabilities":advertisement});
    let (mut edge_a, _) = connect_async(ws_request(node_a, "test-edge-token"))
        .await
        .unwrap();
    edge_a
        .send(Message::Text(auth.to_string().into()))
        .await
        .unwrap();
    let ack: serde_json::Value =
        serde_json::from_str(&edge_a.next().await.unwrap().unwrap().into_text().unwrap()).unwrap();
    assert_eq!(ack["type"], "edge_auth_ok");
    let http = reqwest::Client::builder().no_proxy().build().unwrap();
    let route = json!({"user_id":"test-user-1", "workspace_id":"test-workspace", "edge_id":"capacity-edge", "provider_id":"approved"});
    let endpoint_a = format!("http://{node_a}/service/edges/capacity");
    let endpoint_b = format!("http://{node_b}/service/edges/capacity");
    let info: serde_json::Value = http
        .get(&endpoint_b)
        .bearer_auth("capacity-test-key")
        .query(&route)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(info["provider"]["public_key"], public);
    let first_id = info["generation"].as_str().unwrap().to_owned();
    assert_eq!(
        registry
            .record
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .capabilities
            .as_ref()
            .unwrap()["capacity_relay_v1"]["origin"],
        format!("http://{node_a}")
    );
    let request =
        json!({"route":route, "generation":first_id, "timeout_secs":5, "payload":"c2VhbGVk"});
    let outbound = http
        .post(&endpoint_b)
        .bearer_auth("capacity-test-key")
        .json(&request);
    let call = tokio::spawn(async move { outbound.send().await.unwrap() });
    let frame: serde_json::Value =
        serde_json::from_str(&edge_a.next().await.unwrap().unwrap().into_text().unwrap()).unwrap();
    assert_eq!(frame["type"], "edge_capacity_request");
    assert_eq!(frame["payload"], "c2VhbGVk");
    edge_a
        .send(Message::Text(
            json!({"type":"edge_capacity_result", "request_id":frame["request_id"],
        "connection_generation":frame["connection_generation"], "result":{"Ok":"cmVzdWx0"}})
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let response = call.await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.json::<String>().await.unwrap(), "cmVzdWx0");

    // Node B starts its pool counter at one too. The global socket identity,
    // not that repeated counter, rejects a lease prepared on node A.
    let (mut edge_b, _) = connect_async(ws_request(node_b, "test-edge-token"))
        .await
        .unwrap();
    edge_b
        .send(Message::Text(auth.to_string().into()))
        .await
        .unwrap();
    let ack: serde_json::Value =
        serde_json::from_str(&edge_b.next().await.unwrap().unwrap().into_text().unwrap()).unwrap();
    assert_eq!(ack["type"], "edge_auth_ok");
    assert_eq!(
        state_a
            .edge_connection_pool
            .find_user_edge_by_agent_and_workspace(
                "test-user-1",
                "capacity-edge",
                Some("test-workspace")
            )
            .unwrap()
            .generation,
        state_b
            .edge_connection_pool
            .find_user_edge_by_agent_and_workspace(
                "test-user-1",
                "capacity-edge",
                Some("test-workspace")
            )
            .unwrap()
            .generation
    );
    let stale = http
        .post(&endpoint_a)
        .bearer_auth("capacity-test-key")
        .json(&request)
        .send()
        .await
        .unwrap();
    assert_eq!(stale.status(), StatusCode::CONFLICT);
    assert_eq!(
        stale.json::<serde_json::Value>().await.unwrap()["error_code"],
        "CAPACITY_RPC_BINDING_CHANGED"
    );
    let info: serde_json::Value = http
        .get(&endpoint_a)
        .bearer_auth("capacity-test-key")
        .query(&route)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_ne!(info["generation"], first_id);
    let request = json!({"route":route, "generation":info["generation"], "timeout_secs":5, "payload":"c2VhbGVk"});
    let outbound = http
        .post(&endpoint_a)
        .bearer_auth("capacity-test-key")
        .json(&request);
    let call = tokio::spawn(async move { outbound.send().await.unwrap() });
    let frame: serde_json::Value =
        serde_json::from_str(&edge_b.next().await.unwrap().unwrap().into_text().unwrap()).unwrap();
    assert_eq!(frame["type"], "edge_capacity_request");
    // Disconnect after dispatch is unknown, never another-node replay.
    edge_b.close(None).await.unwrap();
    let response = call.await.unwrap();
    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    assert_eq!(
        response.json::<serde_json::Value>().await.unwrap()["error_code"],
        "CAPACITY_RPC_OUTCOME_UNKNOWN"
    );
    registry.unavailable.store(true, Ordering::SeqCst);
    let unavailable = http
        .get(&endpoint_a)
        .bearer_auth("capacity-test-key")
        .query(&route)
        .send()
        .await
        .unwrap();
    assert_eq!(unavailable.status(), StatusCode::SERVICE_UNAVAILABLE);
    // A configured registry outage cannot select the still-local predecessor.
    registry.unavailable.store(false, Ordering::SeqCst);
    let mut wrong = route.clone();
    wrong["workspace_id"] = json!("other");
    assert_eq!(
        http.get(&endpoint_a)
            .bearer_auth("capacity-test-key")
            .query(&wrong)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(
        http.get(&endpoint_a)
            .bearer_auth("wrong-key")
            .query(&route)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    let (unconfigured, _, unconfigured_server) = spawn_capacity_node(registry, false).await;
    let (mut edge, _) = connect_async(ws_request(unconfigured, "test-edge-token"))
        .await
        .unwrap();
    edge.send(Message::Text(auth.to_string().into()))
        .await
        .unwrap();
    let rejected: serde_json::Value =
        serde_json::from_str(&edge.next().await.unwrap().unwrap().into_text().unwrap()).unwrap();
    assert_eq!(rejected["type"], "edge_auth_error");
    edge_a.close(None).await.ok();
    server_a.abort();
    server_b.abort();
    unconfigured_server.abort();
    unsafe {
        match previous_key {
            Some(key) => std::env::set_var("ASTRA_BACKEND_SERVICE_KEY", key),
            None => std::env::remove_var("ASTRA_BACKEND_SERVICE_KEY"),
        }
    }
}

struct StubHealthChecker;

#[async_trait]
impl HealthChecker for StubHealthChecker {
    async fn database_healthy(&self) -> bool {
        true
    }
}

#[derive(Clone)]
struct StubAuthService;

#[async_trait]
impl AuthService for StubAuthService {
    async fn register(
        &self,
        _req: AuthRegisterRequestData,
    ) -> Result<AuthUserRecord, (StatusCode, axum::Json<ErrorResponse>)> {
        unreachable!()
    }
    async fn login(
        &self,
        _req: AuthLoginRequestData,
    ) -> Result<astra_runtime::AuthTokenRecord, (StatusCode, axum::Json<ErrorResponse>)> {
        unreachable!()
    }
    async fn refresh(
        &self,
        _req: AuthRefreshRequestData,
    ) -> Result<astra_runtime::AuthTokenRecord, (StatusCode, axum::Json<ErrorResponse>)> {
        unreachable!()
    }
    async fn logout(
        &self,
        _req: AuthRefreshRequestData,
    ) -> Result<(), (StatusCode, axum::Json<ErrorResponse>)> {
        unreachable!()
    }
    async fn current_user(
        &self,
        headers: &HeaderMap,
    ) -> Result<AuthUserRecord, (StatusCode, axum::Json<ErrorResponse>)> {
        match headers.get("authorization").and_then(|v| v.to_str().ok()) {
            Some("Bearer test-edge-token") => Ok(AuthUserRecord {
                user_id: "test-user-1".to_string(),
                username: "edgeuser".to_string(),
                email: "edge@test.local".to_string(),
                display_name: None,
            }),
            _ => Err((
                StatusCode::UNAUTHORIZED,
                axum::Json(ErrorResponse::new("bad token".to_string())),
            )),
        }
    }
}

#[derive(Clone, Debug)]
struct TestDispatchRow {
    identity: EdgeDispatchIdentity,
    edge_agent_id: String,
    payload_json: String,
    result_json: Option<String>,
    status: String,
}

struct ResultConnection {
    permit: tokio::sync::Semaphore,
    waiting: Notify,
}

struct TestEdgeDispatch {
    rows: Mutex<HashMap<EdgeDispatchIdentity, TestDispatchRow>>,
    terminal: tokio::sync::Notify,
    wakeups: Mutex<
        HashMap<
            (String, String),
            tokio::sync::watch::Sender<
                astra_services::multi_agent::edge_dispatch::EdgeDispatchWake,
            >,
        >,
    >,
    polls: std::sync::atomic::AtomicUsize,
    reject_subscription: std::sync::atomic::AtomicBool,
    pause_poll_result: std::sync::atomic::AtomicBool,
    poll_started: tokio::sync::Notify,
    release_poll: tokio::sync::Notify,
    limits: astra_services::multi_agent::EdgeDispatchLimits,
    payload_slots: Option<Arc<tokio::sync::Semaphore>>,
    gate_requests: AtomicUsize,
    gate_entered: tokio::sync::Notify,
    block_settlement: std::sync::atomic::AtomicBool,
    settlement_started: tokio::sync::Notify,
    continue_settlement: tokio::sync::Notify,
    settlement_returns_error: std::sync::atomic::AtomicBool,
    settlement_fails_before_write: std::sync::atomic::AtomicBool,
    settlement_pool_times_out: std::sync::atomic::AtomicBool,
    settlement_failure_edges: Mutex<HashSet<String>>,
    settlement_calls: AtomicUsize,
    pending_wait_us: std::sync::atomic::AtomicU64,
    block_result: std::sync::atomic::AtomicBool,
    fail_result_writes: AtomicUsize,
    lose_result_write_response: bool,
    hold_committed_result_reply: Mutex<Option<tokio_util::sync::CancellationToken>>,
    result_observation_delay: Duration,
    result_observations: AtomicUsize,
    hold_capacity_rejections: Option<tokio_util::sync::CancellationToken>,
    result_connection: Option<Arc<ResultConnection>>,
    result_started: tokio::sync::Notify,
    continue_result: tokio::sync::Notify,
}

impl Default for TestEdgeDispatch {
    fn default() -> Self {
        Self {
            rows: Mutex::default(),
            terminal: tokio::sync::Notify::new(),
            wakeups: Mutex::default(),
            polls: AtomicUsize::new(0),
            reject_subscription: std::sync::atomic::AtomicBool::new(false),
            pause_poll_result: std::sync::atomic::AtomicBool::new(false),
            poll_started: tokio::sync::Notify::new(),
            release_poll: tokio::sync::Notify::new(),
            limits: astra_services::multi_agent::EdgeDispatchLimits::new(16),
            payload_slots: None,
            gate_requests: AtomicUsize::new(0),
            gate_entered: tokio::sync::Notify::new(),
            block_settlement: std::sync::atomic::AtomicBool::new(false),
            settlement_started: tokio::sync::Notify::new(),
            continue_settlement: tokio::sync::Notify::new(),
            settlement_returns_error: std::sync::atomic::AtomicBool::new(false),
            settlement_fails_before_write: std::sync::atomic::AtomicBool::new(false),
            settlement_pool_times_out: Default::default(),
            settlement_failure_edges: Mutex::default(),
            settlement_calls: AtomicUsize::new(0),
            pending_wait_us: Default::default(),
            block_result: std::sync::atomic::AtomicBool::new(false),
            fail_result_writes: AtomicUsize::new(0),
            lose_result_write_response: false,
            hold_committed_result_reply: Mutex::default(),
            result_observation_delay: Duration::ZERO,
            result_observations: AtomicUsize::new(0),
            hold_capacity_rejections: None,
            result_connection: None,
            result_started: tokio::sync::Notify::new(),
            continue_result: tokio::sync::Notify::new(),
        }
    }
}

impl TestEdgeDispatch {
    fn wake(&self, user_id: &str, edge_agent_id: &str) {
        if let Some(sender) = self
            .wakeups
            .lock()
            .unwrap()
            .get(&(user_id.to_string(), edge_agent_id.to_string()))
        {
            sender.send_replace(Default::default());
        }
    }

    async fn wait_for_status(
        &self,
        user_id: &str,
        request_id: &str,
        expected: &str,
    ) -> TestDispatchRow {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(3);
        loop {
            let notified = self.terminal.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let rows = self.rows.lock().expect("test edge dispatch rows");
                if let Some(row) = rows.values().find(|row| {
                    row.identity.user_id == user_id && row.identity.request_id == request_id
                }) && row.status == expected
                {
                    return row.clone();
                }
            }
            tokio::select! {
                _ = &mut notified => {}
                _ = tokio::time::sleep_until(deadline) => {
                    let rows = self.rows.lock().expect("test edge dispatch rows");
                    let row = rows.values().find(|row| {
                        row.identity.user_id == user_id && row.identity.request_id == request_id
                    });
                    panic!("timed out waiting for dispatch {request_id} to become {expected}: {row:?}");
                }
            }
        }
    }

    async fn claim_pending(
        &self,
        user_id: &str,
        edge_agent_id: &str,
        limit: usize,
    ) -> Result<Vec<EdgeDispatchRow>, String> {
        self.polls.fetch_add(1, Ordering::Relaxed);
        let mut claimed = {
            let mut rows = self.rows.lock().expect("test edge dispatch rows");
            let mut claimed = Vec::new();
            for row in rows.values_mut() {
                if row.identity.user_id == user_id
                    && row.edge_agent_id == edge_agent_id
                    && row.status == "pending"
                {
                    let payload_capacity = match &self.payload_slots {
                        Some(slots) => match slots.clone().try_acquire_owned() {
                            Ok(slot) => Some(slot),
                            Err(_) => break,
                        },
                        None => None,
                    };
                    row.status = "dispatched".to_string();
                    claimed.push(EdgeDispatchRow {
                        user_id: row.identity.user_id.clone(),
                        session_id: row.identity.session_id.clone(),
                        run_id: row.identity.run_id.clone(),
                        turn_chain_id: row.identity.turn_chain_id.clone(),
                        edge_agent_id: row.edge_agent_id.clone(),
                        request_id: row.identity.request_id.clone(),
                        payload_json: row.payload_json.clone(),
                        payload_capacity,
                        pending_wait_us: self.pending_wait_us.load(Ordering::Relaxed),
                    });
                    if claimed.len() == limit {
                        break;
                    }
                }
            }
            claimed
        };
        claimed.sort_unstable_by(|left, right| left.request_id.cmp(&right.request_id));
        if self.pause_poll_result.swap(false, Ordering::SeqCst) {
            self.poll_started.notify_one();
            self.release_poll.notified().await;
        }
        Ok(claimed)
    }
}

#[async_trait]
impl astra_services::multi_agent::EdgeDispatchService for TestEdgeDispatch {
    fn pending_limits(&self) -> Option<&astra_services::multi_agent::EdgeDispatchLimits> {
        if self.gate_requests.fetch_add(1, Ordering::Relaxed) > 0 {
            self.gate_entered.notify_one();
        }
        Some(&self.limits)
    }

    async fn admit_dispatch(
        &self,
        identity: &EdgeDispatchIdentity,
        edge_agent_id: &str,
        payload_json: &serde_json::Value,
    ) -> Result<
        astra_services::multi_agent::EdgeDispatchAdmission,
        astra_services::multi_agent::EdgeDispatchAdmissionError,
    > {
        self.rows.lock().expect("test edge dispatch rows").insert(
            identity.clone(),
            TestDispatchRow {
                identity: identity.clone(),
                edge_agent_id: edge_agent_id.to_string(),
                payload_json: payload_json.to_string(),
                result_json: None,
                status: "pending".to_string(),
            },
        );
        self.wake(&identity.user_id, edge_agent_id);
        Ok(astra_services::multi_agent::EdgeDispatchAdmission::Pending)
    }

    async fn subscribe_pending_wakeup(
        &self,
        user_id: &str,
        edge_agent_id: &str,
        _connection_id: Option<&str>,
    ) -> Result<
        Option<
            tokio::sync::watch::Receiver<
                astra_services::multi_agent::edge_dispatch::EdgeDispatchWake,
            >,
        >,
        String,
    > {
        if self.reject_subscription.load(Ordering::Relaxed) {
            return Err("injected subscription failure".into());
        }
        let mut wakeups = self.wakeups.lock().unwrap();
        let sender = wakeups
            .entry((user_id.to_string(), edge_agent_id.to_string()))
            .or_insert_with(|| tokio::sync::watch::channel(Default::default()).0);
        Ok(Some(sender.subscribe()))
    }

    async fn poll_pending(
        &self,
        user_id: &str,
        edge_agent_id: &str,
    ) -> Result<Vec<EdgeDispatchRow>, String> {
        self.claim_pending(user_id, edge_agent_id, 50).await
    }

    async fn prepare_poll_pending<'a>(
        &'a self,
        user_id: &'a str,
        edge_agent_id: &'a str,
        _connection_id: Option<&'a str>,
        _observed_pending: Option<usize>,
    ) -> Result<Option<PreparedEdgeDispatch<'a>>, String> {
        let count = self
            .rows
            .lock()
            .unwrap()
            .values()
            .filter(|row| {
                row.identity.user_id == user_id
                    && row.edge_agent_id == edge_agent_id
                    && row.status == "pending"
            })
            .count();
        // The empty-claim race fixture pauses after an empty claim.
        let count = count.max(usize::from(self.pause_poll_result.load(Ordering::SeqCst)));
        Ok(PreparedEdgeDispatch::from_probe(
            count,
            move |capacity, limit| {
                async move {
                    let mut rows = self.claim_pending(user_id, edge_agent_id, limit).await?;
                    if let Some(row) = rows.last_mut()
                        && row.payload_capacity.is_none()
                    {
                        row.payload_capacity = Some(capacity);
                    }
                    Ok(rows)
                }
                .boxed()
            },
        ))
    }

    async fn settle_unsent(
        &self,
        edge_agent_id: &str,
        receipts: &[(EdgeDispatchIdentity, String)],
    ) -> Result<(), astra_services::multi_agent::EdgeDispatchDeliveryError> {
        self.settlement_calls.fetch_add(1, Ordering::SeqCst);
        if self
            .settlement_failure_edges
            .lock()
            .unwrap()
            .contains(edge_agent_id)
        {
            return Err("injected persistent settlement failure".into());
        }
        if self.block_settlement.swap(false, Ordering::SeqCst) {
            self.settlement_started.notify_one();
            self.continue_settlement.notified().await;
        }
        if self.settlement_pool_times_out.swap(false, Ordering::SeqCst) {
            return Err(
                astra_services::multi_agent::EdgeDispatchDeliveryError::Database(
                    sqlx::Error::PoolTimedOut,
                ),
            );
        }
        if self
            .settlement_fails_before_write
            .swap(false, Ordering::SeqCst)
        {
            return Err("injected storage outage before settlement".into());
        }
        let mut rows = self.rows.lock().unwrap();
        for (identity, receipt) in receipts {
            if let Some(row) = rows.get_mut(identity)
                && row.edge_agent_id == edge_agent_id
                && row.status == "dispatched"
            {
                row.status = "completed".to_string();
                row.result_json = Some(receipt.clone());
            }
        }
        drop(rows);
        self.terminal.notify_waiters();
        if self.settlement_returns_error.swap(false, Ordering::SeqCst) {
            return Err("injected lost response after commit".into());
        }
        Ok(())
    }

    async fn admit_and_claim_direct_dispatch(
        &self,
        identity: &EdgeDispatchIdentity,
        edge_agent_id: &str,
        payload_json: &serde_json::Value,
    ) -> Result<
        astra_services::multi_agent::EdgeDirectDispatchAdmission,
        astra_services::multi_agent::EdgeDispatchAdmissionError,
    > {
        self.rows.lock().unwrap().insert(
            identity.clone(),
            TestDispatchRow {
                identity: identity.clone(),
                edge_agent_id: edge_agent_id.to_string(),
                payload_json: payload_json.to_string(),
                result_json: None,
                status: "dispatched".to_string(),
            },
        );
        Ok(astra_services::multi_agent::EdgeDirectDispatchAdmission::Claimed)
    }

    async fn deliver_result(
        &self,
        identity: &EdgeDispatchIdentity,
        edge_agent_id: &str,
        result_json: &str,
    ) -> Result<bool, EdgeDispatchDeliveryError> {
        self.deliver_socket_result(identity, edge_agent_id, result_json)
            .await
            .map(EdgeDispatchDelivery::accepted)
    }

    async fn deliver_socket_result(
        &self,
        identity: &EdgeDispatchIdentity,
        edge_agent_id: &str,
        result_json: &str,
    ) -> Result<EdgeDispatchDelivery, EdgeDispatchDeliveryError> {
        if self
            .fail_result_writes
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |remaining| {
                remaining.checked_sub(1)
            })
            .is_ok()
        {
            return Err(EdgeDispatchDeliveryError::Database(
                sqlx::Error::PoolTimedOut,
            ));
        }
        if let Some(hold) = &self.hold_capacity_rejections
            && result_json.contains("edge_admission_capacity")
        {
            hold.cancelled().await;
        }
        let _connection = if let Some(connection) = &self.result_connection {
            Some(match connection.permit.try_acquire() {
                Ok(permit) => permit,
                Err(_) => {
                    connection.waiting.notify_one();
                    connection.permit.acquire().await.unwrap()
                }
            })
        } else {
            None
        };
        if self.block_result.swap(false, Ordering::SeqCst) {
            self.result_started.notify_one();
            self.continue_result.notified().await;
        }
        {
            let mut rows = self.rows.lock().expect("test edge dispatch rows");
            let Some(row) = rows.get_mut(identity) else {
                return Ok(EdgeDispatchDelivery::Retired);
            };
            if row.edge_agent_id != edge_agent_id {
                return Ok(EdgeDispatchDelivery::Retired);
            }
            if row.status == "completed" {
                let identical = row.result_json.as_deref().is_some_and(|previous| {
                    matches!(
                        (
                            serde_json::from_str::<serde_json::Value>(previous),
                            serde_json::from_str::<serde_json::Value>(result_json),
                        ),
                        (Ok(previous), Ok(current)) if previous == current
                    )
                });
                return if identical {
                    Ok(EdgeDispatchDelivery::Accepted)
                } else {
                    Err(EdgeDispatchDeliveryError::PayloadConflict)
                };
            }
            if row.status == "failed" {
                return Ok(EdgeDispatchDelivery::Retired);
            }
            if !matches!(row.status.as_str(), "pending" | "dispatched") {
                return Ok(EdgeDispatchDelivery::Rejected);
            }
            row.status = "completed".to_string();
            row.result_json = Some(result_json.to_string());
        }
        self.terminal.notify_waiters();
        let hold = self.hold_committed_result_reply.lock().unwrap().take();
        if let Some(hold) = hold {
            hold.cancelled().await;
        }
        if self.lose_result_write_response {
            return Err(EdgeDispatchDeliveryError::Database(sqlx::Error::Io(
                std::io::Error::new(
                    std::io::ErrorKind::ConnectionReset,
                    "injected lost response after durable result write",
                ),
            )));
        }
        Ok(EdgeDispatchDelivery::Accepted)
    }

    async fn fail_dispatch(
        &self,
        identity: &EdgeDispatchIdentity,
        edge_agent_id: &str,
        reason: &str,
    ) -> Result<bool, String> {
        let mut rows = self.rows.lock().expect("test edge dispatch rows");
        let Some(row) = rows.get_mut(identity) else {
            return Ok(false);
        };
        if row.edge_agent_id != edge_agent_id {
            return Ok(false);
        }
        if !matches!(row.status.as_str(), "pending" | "dispatched") {
            return Ok(false);
        }
        row.status = "failed".to_string();
        let output = format!("edge dispatch {reason}");
        row.result_json = Some(
            serde_json::to_string(&astra_thin_client::ToolResultRequest::new_with_hash(
                astra_thin_client::ToolResultRequestParts {
                    session_id: identity.session_id.clone(),
                    run_id: identity.run_id.clone(),
                    turn_chain_id: identity.turn_chain_id.clone(),
                    request_id: identity.request_id.clone(),
                    edge_agent_id: row.edge_agent_id.clone(),
                    status: "failed".to_string(),
                    output,
                    duration_ms: 0,
                    tool_result_fields: None,
                },
            ))
            .map_err(|error| error.to_string())?,
        );
        drop(rows);
        self.terminal.notify_waiters();
        Ok(true)
    }

    async fn wait_result(
        &self,
        identity: &EdgeDispatchIdentity,
        timeout: Option<std::time::Duration>,
    ) -> Result<Option<String>, String> {
        self.result_observations.fetch_add(1, Ordering::Relaxed);
        if !self.result_observation_delay.is_zero() {
            tokio::time::sleep(self.result_observation_delay).await;
        }
        let deadline = timeout.map(|timeout| tokio::time::Instant::now() + timeout);
        loop {
            let terminal = self.terminal.notified();
            tokio::pin!(terminal);
            terminal.as_mut().enable();
            {
                let rows = self.rows.lock().expect("test edge dispatch rows");
                let Some(row) = rows.get(identity) else {
                    return Ok(None);
                };
                if matches!(row.status.as_str(), "completed" | "failed") {
                    return Ok(row.result_json.clone());
                }
            }
            tokio::select! {
                _ = &mut terminal => {}
                _ = async {
                    match deadline {
                        Some(deadline) => tokio::time::sleep_until(deadline).await,
                        None => std::future::pending().await,
                    }
                } => return Ok(None),
            }
        }
    }

    async fn cleanup_stale(&self, _older_than: std::time::Duration) -> Result<u64, String> {
        Ok(0)
    }
}

// ── Helpers ──────────────────────────────────────────────────────────

/// Spawn a minimal server, return address + shared state + handle.
async fn spawn_test_server() -> (std::net::SocketAddr, AppState, tokio::task::JoinHandle<()>) {
    spawn_test_server_with_dispatch(None).await
}

async fn spawn_test_server_with_dispatch(
    dispatch: Option<Arc<dyn astra_services::multi_agent::EdgeDispatchService>>,
) -> (std::net::SocketAddr, AppState, tokio::task::JoinHandle<()>) {
    spawn_test_server_with_services(dispatch, None, None).await
}

async fn spawn_test_server_with_services(
    dispatch: Option<Arc<dyn astra_services::multi_agent::EdgeDispatchService>>,
    registry: Option<Arc<dyn astra_services::multi_agent::EdgeRegistryService>>,
    send_buffer: Option<usize>,
) -> (std::net::SocketAddr, AppState, tokio::task::JoinHandle<()>) {
    let state = AppState::new(
        ServiceInfo::new("edge-e2e-test", "0.0.0-test", ""),
        Arc::new(StubHealthChecker),
    )
    .with_auth_service(Arc::new(StubAuthService));
    let state = if let Some(dispatch) = dispatch {
        state.with_edge_dispatch_service(dispatch)
    } else {
        state
    };
    let state = if let Some(registry) = registry {
        state.with_edge_registry_service(registry)
    } else {
        state
    };

    let state_clone = state.clone();
    let app = build_app(state);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind to ephemeral port");
    let addr = listener.local_addr().unwrap();

    use axum::serve::ListenerExt;
    let listener = listener.tap_io(move |stream| {
        if let Some(size) = send_buffer {
            socket2::SockRef::from(&*stream)
                .set_send_buffer_size(size)
                .unwrap();
        }
    });
    let handle = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    // Give server a moment to start accepting connections
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    (addr, state_clone, handle)
}

/// Perform WS auth and return the authenticated connection.
fn ws_request(
    addr: std::net::SocketAddr,
    token: &str,
) -> tokio_tungstenite::tungstenite::http::Request<()> {
    let mut request = format!("ws://{addr}/edge/ws")
        .into_client_request()
        .expect("edge websocket request");
    request.headers_mut().insert(
        tokio_tungstenite::tungstenite::http::header::AUTHORIZATION,
        tokio_tungstenite::tungstenite::http::HeaderValue::from_str(&format!("Bearer {token}"))
            .expect("edge bearer header"),
    );
    request
}

fn edge_capabilities(edge_agent_id: &str) -> serde_json::Value {
    let registry = astra_runtime_env::ToolRegistry::builtins();
    let binding = astra_runtime_env::RunBinding::resolve(
        astra_runtime_env::WorkspaceBinding::edge_workspace(
            "/home/test/project",
            astra_runtime_env::WorkspaceAuthority::ReadWrite,
        ),
        astra_runtime_env::ExecutorBinding::edge_agent(edge_agent_id),
        astra_runtime_env::RuntimeBinding::host_process(format!("edge-host:{edge_agent_id}")),
        astra_runtime_env::PolicyIntent::local_developer(),
        &registry,
    );
    serde_json::to_value(astra_runtime_env::RuntimeEnvironmentAdvertisement::new(
        binding,
    ))
    .expect("test edge capabilities serialize")
}

async fn ws_auth(
    addr: std::net::SocketAddr,
    edge_id: &str,
    hostname: &str,
) -> tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>> {
    let (mut ws, _) = connect_async(ws_request(addr, "test-edge-token"))
        .await
        .expect("WS connect");

    authenticate_test_edge(&mut ws, edge_id, hostname).await;
    ws
}

async fn authenticate_test_edge(
    ws: &mut tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
    edge_id: &str,
    hostname: &str,
) {
    let auth_msg = json!({
        "type": "edge_auth",
        "edge_agent_id": edge_id,
        "materialization_id": "materialization-test",
        "interaction_api_major": astra_server_types::AGENT_INTERACTION_API_MAJOR,
        "hostname": hostname,
        "workspace_dir": "/home/test/project",
        "capabilities": edge_capabilities(edge_id)
    });
    ws.send(Message::Text(auth_msg.to_string().into()))
        .await
        .unwrap();

    let resp = ws.next().await.unwrap().unwrap();
    let resp_json: serde_json::Value = serde_json::from_str(&resp.into_text().unwrap()).unwrap();
    assert_eq!(
        resp_json["type"], "edge_auth_ok",
        "edge authentication failed: {resp_json}"
    );
    assert_eq!(resp_json["user_id"], "test-user-1");
    assert!(
        resp_json["edge_id"]
            .as_str()
            .is_some_and(|edge_id| edge_id.starts_with("ws-")),
        "successful authentication must return the server-owned registry identity: {resp_json}"
    );
}

async fn assert_socket_eof(
    socket: &tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
) {
    let tokio_tungstenite::MaybeTlsStream::Plain(stream) = socket.get_ref() else {
        panic!("test uses a local plaintext WebSocket");
    };
    tokio::time::timeout(Duration::from_secs(3), async {
        let mut bytes = [0_u8; 1024];
        loop {
            stream.readable().await.unwrap();
            match stream.try_read(&mut bytes) {
                Ok(0) => break,
                Ok(_) => continue,
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => continue,
                Err(error) if error.kind() == std::io::ErrorKind::ConnectionReset => break,
                Err(error) => panic!("socket read failed: {error}"),
            }
        }
    })
    .await
    .expect("the TCP socket must be released even while database work remains owned");
}

async fn spawn_admitted_pool_invocation(
    state: &AppState,
    dispatch: &Arc<TestEdgeDispatch>,
    edge_agent_id: &str,
    tool: &str,
    args: serde_json::Value,
    call_id: &str,
) -> tokio::task::JoinHandle<
    Result<
        astra_runtime::server::edge_connection_pool::EdgeToolResult,
        astra_runtime::server::edge_connection_pool::EdgeInvocationDeliveryError,
    >,
> {
    let identity = astra_turn_types::ToolInvocationIdentity::new(
        "test-user-1",
        "direct-session",
        "direct-run",
        "direct-turn",
        call_id,
    )
    .unwrap();
    let dispatch_identity = EdgeDispatchIdentity::new(
        &identity.user_id,
        &identity.session_id,
        &identity.run_id,
        &identity.turn_chain_id,
        identity.storage_key(),
    );
    assert_eq!(
        dispatch
            .admit_and_claim_direct_dispatch(&dispatch_identity, edge_agent_id, &json!({}))
            .await
            .expect("durable direct dispatch admission"),
        astra_services::multi_agent::EdgeDirectDispatchAdmission::Claimed
    );
    let pool = state.edge_connection_pool.clone();
    let edge_agent_id = edge_agent_id.to_string();
    let tool = tool.to_string();
    tokio::spawn(async move {
        pool.execute_durably_admitted_invocation_with_cancel(
            &identity,
            &edge_agent_id,
            &tool,
            &args,
            None,
        )
        .await
    })
}

// ── Tests ────────────────────────────────────────────────────────────

#[tokio::test]
async fn edge_ws_auth_and_pool_registration() {
    let (addr, state, server) = spawn_test_server().await;

    // Before: no edges
    assert!(!state.edge_connection_pool.has_connected_edge("test-user-1"));

    // Connect and auth
    let ws = ws_auth(addr, "edge-001", "dev-laptop").await;

    // Pool should have 1 edge
    assert!(state.edge_connection_pool.has_connected_edge("test-user-1"));
    let edges = state
        .edge_connection_pool
        .get_user_edges("test-user-1", None);
    assert_eq!(edges.len(), 1);
    assert_eq!(edges[0].edge_agent_id, "edge-001");
    assert_eq!(edges[0].hostname.as_deref(), Some("dev-laptop"));
    assert_eq!(
        edges[0].workspace_dir.as_deref(),
        Some("/home/test/project")
    );

    // Disconnect
    drop(ws);
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;

    // Pool should be empty
    assert!(!state.edge_connection_pool.has_connected_edge("test-user-1"));

    server.abort();
}

#[tokio::test]
async fn edge_ws_bad_token_rejected() {
    let (addr, _state, server) = spawn_test_server().await;

    let error = connect_async(ws_request(addr, "wrong-token"))
        .await
        .expect_err("invalid credentials must reject the HTTP upgrade");
    match error {
        tokio_tungstenite::tungstenite::Error::Http(response) => {
            assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        }
        other => panic!("expected an HTTP authentication rejection, got {other}"),
    }

    server.abort();
}

#[tokio::test]
async fn unavailable_dispatch_subscription_rejects_before_edge_publication() {
    let dispatch = Arc::new(TestEdgeDispatch::default());
    dispatch.reject_subscription.store(true, Ordering::Relaxed);
    let (addr, state, server) = spawn_test_server_with_dispatch(Some(dispatch)).await;
    let (mut socket, _) = connect_async(ws_request(addr, "test-edge-token"))
        .await
        .unwrap();
    socket
        .send(Message::Text(
            json!({
                "type": "edge_auth",
                "edge_agent_id": "edge-no-wakeup",
                "materialization_id": "materialization-test",
                "interaction_api_major": astra_server_types::AGENT_INTERACTION_API_MAJOR,
                "capabilities": edge_capabilities("edge-no-wakeup")
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let response = socket.next().await.unwrap().unwrap();
    let Message::Close(Some(frame)) = response else {
        panic!("subscription failure must be a retryable close");
    };
    assert_eq!(
        frame.code,
        tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode::Again
    );
    assert!(!state.edge_connection_pool.has_connected_edge("test-user-1"));
    server.abort();
}

#[tokio::test]
async fn edge_ws_ping_pong() {
    let (addr, _state, server) = spawn_test_server().await;

    let ws = ws_auth(addr, "edge-pp", "test-host").await;
    let (mut write, mut read) = ws.split();

    // Send ping
    let ping_msg = json!({ "type": "edge_ping" });
    write
        .send(Message::Text(ping_msg.to_string().into()))
        .await
        .unwrap();

    // Should receive edge_pong
    let pong = read.next().await.unwrap().unwrap();
    let pong_json: serde_json::Value = serde_json::from_str(&pong.into_text().unwrap()).unwrap();
    assert_eq!(pong_json["type"], "edge_pong");

    write.close().await.ok();
    server.abort();
}

#[tokio::test]
async fn edge_ws_protocol_ping_receives_pong() {
    let (addr, _state, server) = spawn_test_server().await;
    let mut socket = ws_auth(addr, "edge-raw-ping", "ping-host").await;
    socket
        .send(Message::Ping(b"probe".to_vec().into()))
        .await
        .unwrap();
    let frame = tokio::time::timeout(Duration::from_secs(2), socket.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(frame, Message::Pong(ref data) if data.as_ref() == b"probe"));
    server.abort();
}

fn test_relay_request(index: usize) -> (EdgeDispatchIdentity, String) {
    test_relay_request_in_session(index, "event-session")
}

fn test_relay_request_in_session(index: usize, session_id: &str) -> (EdgeDispatchIdentity, String) {
    let invocation = astra_turn_types::ToolInvocationIdentity::new(
        "test-user-1",
        session_id,
        "event-run",
        "event-turn",
        format!("event-{index}"),
    )
    .unwrap();
    let request_id = invocation.storage_key();
    let identity = EdgeDispatchIdentity::new(
        &invocation.user_id,
        &invocation.session_id,
        &invocation.run_id,
        &invocation.turn_chain_id,
        &request_id,
    );
    let payload = astra_server_types::edge_ws_protocol::EdgeServerMessage::ToolRequest {
        approved_bash_write: None,
        request_id,
        identity: Box::new(invocation),
        delivery_generation: 1,
        tool: "bash".into(),
        args: json!({"command": "true"}),
        execution_ceiling: None,
        runtime_process_authorization: None,
        runtime_process_authorization_required: false,
        timeout_secs: Some(30),
        execution_deadline_unix_ms: None,
        execution_timeout_ms: None,
        command_timeout_cap_ms: None,
        traceparent: None,
        tracestate: None,
    };
    (identity, serde_json::to_string(&payload).unwrap())
}

#[tokio::test]
async fn durable_relay_wakes_without_idle_polling() {
    let dispatch = Arc::new(TestEdgeDispatch::default());
    let (addr, _state, server) = spawn_test_server_with_dispatch(Some(dispatch.clone())).await;
    let edge = "edge-event-driven";
    let mut socket = ws_auth(addr, edge, "event-host").await;
    tokio::time::sleep(std::time::Duration::from_millis(2300)).await;
    assert_eq!(
        dispatch.polls.load(Ordering::Relaxed),
        0,
        "an idle connection must not issue an initial or periodic claim"
    );

    let (identity, payload) = test_relay_request(51);
    let mut payload = parse_dispatch_payload(&payload);
    payload["args"]["fraction"] = json!(51.248178375505404_f64);
    payload["args"]["large"] = json!(8.949943645992772e17_f64);
    payload["args"]["negative_zero"] = json!(-0.0_f64);
    dispatch
        .admit_dispatch(&identity, edge, &payload)
        .await
        .unwrap();
    let frame = tokio::time::timeout(std::time::Duration::from_secs(2), socket.next())
        .await
        .expect("new dispatch must wake the connection")
        .unwrap()
        .unwrap()
        .into_text()
        .unwrap();
    let message: serde_json::Value = serde_json::from_str(&frame).unwrap();
    assert_eq!(message["request_id"], identity.request_id);
    assert_eq!(
        message["args"]["fraction"].as_f64().unwrap().to_bits(),
        payload["args"]["fraction"].as_f64().unwrap().to_bits(),
        "the receiving decoder must preserve the admitted number"
    );
    assert_relay_delivery_payload(&message, &payload);

    // Removing the notification source must close the actual connection,
    // rather than leaving an apparently healthy but undeliverable Edge.
    dispatch
        .wakeups
        .lock()
        .unwrap()
        .remove(&("test-user-1".into(), edge.into()));
    let closed = tokio::time::timeout(std::time::Duration::from_secs(2), socket.next())
        .await
        .expect("closed wake subscription must close the connection");
    assert!(matches!(
        closed,
        None | Some(Err(_)) | Some(Ok(Message::Close(_)))
    ));
    server.abort();
}

#[tokio::test]
async fn durable_relay_keeps_wake_arriving_during_empty_claim() {
    let dispatch = Arc::new(TestEdgeDispatch::default());
    dispatch.pause_poll_result.store(true, Ordering::SeqCst);
    let (addr, _state, server) = spawn_test_server_with_dispatch(Some(dispatch.clone())).await;
    let edge = "edge-wake-race";
    let mut socket = ws_auth(addr, edge, "race-host").await;
    dispatch.wake("test-user-1", edge);
    tokio::time::timeout(
        std::time::Duration::from_secs(2),
        dispatch.poll_started.notified(),
    )
    .await
    .expect("initial empty claim must start");
    let (identity, payload) = test_relay_request(52);
    dispatch
        .admit_dispatch(&identity, edge, &parse_dispatch_payload(&payload))
        .await
        .unwrap();
    dispatch.release_poll.notify_one();
    let frame = tokio::time::timeout(std::time::Duration::from_secs(2), socket.next())
        .await
        .expect("wake during an empty claim must not be lost")
        .unwrap()
        .unwrap()
        .into_text()
        .unwrap();
    let request: serde_json::Value = serde_json::from_str(&frame).unwrap();
    assert_eq!(request["request_id"], identity.request_id);
    server.abort();
}

#[tokio::test]
async fn durable_relay_keeps_wake_arriving_while_waiting_for_payload_capacity() {
    let dispatch = Arc::new(TestEdgeDispatch {
        payload_slots: Some(Arc::new(tokio::sync::Semaphore::new(1))),
        ..TestEdgeDispatch::default()
    });
    let occupied = dispatch
        .limits
        .acquire_relay_payload(RELAY_PAYLOAD_BUDGET_KIB)
        .await
        .unwrap();
    let (addr, _, server) = spawn_test_server_with_dispatch(Some(dispatch.clone())).await;
    let edge = "edge-wake-during-capacity-wait";
    let mut socket = ws_auth(addr, edge, "wait-host").await;

    let mut expected = HashSet::new();
    for id in [53, 54] {
        let (identity, payload) = test_relay_request(id);
        dispatch
            .admit_dispatch(&identity, edge, &parse_dispatch_payload(&payload))
            .await
            .unwrap();
        expected.insert(identity.request_id);
        if id == 53 {
            tokio::time::timeout(Duration::from_secs(2), dispatch.gate_entered.notified())
                .await
                .expect("the first dispatch must reach the capacity wait");
        }
    }
    drop(occupied);

    for _ in 0..2 {
        let frame = tokio::time::timeout(Duration::from_secs(2), socket.next())
            .await
            .expect("both batches must arrive without an observer wake")
            .unwrap()
            .unwrap();
        let request = parse_dispatch_payload(frame.to_text().unwrap());
        assert!(expected.remove(request["request_id"].as_str().unwrap()));
    }
    server.abort();
}

#[tokio::test]
async fn relay_drains_a_probed_batch_split_by_payload_capacity() {
    let dispatch = Arc::new(TestEdgeDispatch::default());
    let pressure = dispatch
        .limits
        .acquire_relay_payload(RELAY_PAYLOAD_BUDGET_KIB - 4 * 1024)
        .await
        .unwrap();
    let (addr, _, server) = spawn_test_server_with_dispatch(Some(dispatch.clone())).await;
    let edge = "edge-split-batch";
    let mut expected = HashSet::new();
    for id in [55, 56] {
        let (identity, payload) = test_relay_request(id);
        dispatch
            .admit_dispatch(&identity, edge, &parse_dispatch_payload(&payload))
            .await
            .unwrap();
        expected.insert(identity.request_id);
    }
    let mut socket = ws_auth(addr, edge, "split-host").await;
    dispatch.wake("test-user-1", edge);
    for _ in 0..2 {
        let frame = tokio::time::timeout(Duration::from_secs(2), socket.next())
            .await
            .expect("one wake must deliver both parts of the observed batch")
            .unwrap()
            .unwrap();
        let request = parse_dispatch_payload(frame.to_text().unwrap());
        assert!(expected.remove(request["request_id"].as_str().unwrap()));
    }
    assert_eq!(dispatch.polls.load(Ordering::Relaxed), 2);
    drop(pressure);
    server.abort();
}

#[tokio::test]
async fn relay_drains_more_than_one_full_batch_on_one_wake() {
    let dispatch = Arc::new(TestEdgeDispatch::default());
    let (addr, _, server) = spawn_test_server_with_dispatch(Some(dispatch.clone())).await;
    let edge = "edge-saturated-batch";
    let mut expected = HashSet::new();
    for id in 1000..1101 {
        let (identity, payload) = test_relay_request(id);
        dispatch
            .admit_dispatch(&identity, edge, &parse_dispatch_payload(&payload))
            .await
            .unwrap();
        expected.insert(identity.request_id);
    }
    let mut socket = ws_auth(addr, edge, "batch-host").await;
    dispatch.wake("test-user-1", edge);
    tokio::time::timeout(Duration::from_secs(2), async {
        while !expected.is_empty() {
            let frame = socket.next().await.unwrap().unwrap();
            let request = parse_dispatch_payload(frame.to_text().unwrap());
            assert!(expected.remove(request["request_id"].as_str().unwrap()));
        }
    })
    .await
    .expect("one wake must drain the backlog");
    assert_eq!(dispatch.polls.load(Ordering::Relaxed), 3);
    server.abort();
}

#[tokio::test]
async fn relay_settles_a_batch_once_without_blocking_the_next_batch() {
    let dispatch = Arc::new(TestEdgeDispatch::default());
    let owners = dispatch
        .limits
        .relay_owners
        .acquire_many((dispatch.limits.relay_owners.available_permits() - 2) as u32)
        .await
        .unwrap();
    dispatch.block_settlement.store(true, Ordering::SeqCst);
    let (addr, _state, server) = spawn_test_server_with_dispatch(Some(dispatch.clone())).await;
    let edge = "edge-batch-budget";
    let mut requests: Vec<_> = (60..64).map(test_relay_request).collect();
    requests.sort_unstable_by(|left, right| left.0.request_id.cmp(&right.0.request_id));
    requests[0].1 = "{}".into();
    let mut expired = parse_dispatch_payload(&requests[2].1);
    expired["execution_deadline_unix_ms"] = json!(1);
    expired["execution_timeout_ms"] = json!(1);
    requests[2].1 = expired.to_string();
    for (identity, payload) in &requests {
        dispatch
            .admit_dispatch(identity, edge, &parse_dispatch_payload(payload))
            .await
            .unwrap();
    }
    let mut socket = ws_auth(addr, edge, "budget-host").await;
    dispatch.wake("test-user-1", edge);
    let sent: serde_json::Value = serde_json::from_str(
        &tokio::time::timeout(Duration::from_secs(2), socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .into_text()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(sent["request_id"], requests[1].0.request_id);
    let sent: serde_json::Value = serde_json::from_str(
        &tokio::time::timeout(Duration::from_secs(2), socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .into_text()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(sent["request_id"], requests[3].0.request_id);
    tokio::time::timeout(
        Duration::from_secs(2),
        dispatch.settlement_started.notified(),
    )
    .await
    .expect("all unsent rows must reach settlement together");
    let (next, payload) = test_relay_request(64);
    dispatch
        .admit_dispatch(&next, edge, &parse_dispatch_payload(&payload))
        .await
        .unwrap();
    let frame = tokio::time::timeout(Duration::from_secs(2), socket.next())
        .await
        .expect("a blocked settlement must not hold up the next batch")
        .unwrap()
        .unwrap()
        .into_text()
        .unwrap();
    assert_eq!(
        parse_dispatch_payload(&frame)["request_id"],
        next.request_id
    );
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(6)).await;
    tokio::time::resume();
    dispatch.continue_settlement.notify_one();
    let unsent = dispatch
        .wait_for_status("test-user-1", &requests[0].0.request_id, "completed")
        .await;
    let receipt: astra_thin_client::ToolResultRequest =
        serde_json::from_str(unsent.result_json.as_ref().unwrap()).unwrap();
    assert_eq!(receipt.status, "rejected");
    assert!(receipt.output.contains("not sent"));
    let fields = receipt.tool_result_fields.unwrap();
    assert_eq!(fields["execution_fact"], "not_executed");
    assert_eq!(fields["retryable"], false);
    assert_eq!(fields["side_effects_maybe"], false);
    let expired = dispatch
        .wait_for_status("test-user-1", &requests[2].0.request_id, "completed")
        .await;
    let receipt: astra_thin_client::ToolResultRequest =
        serde_json::from_str(expired.result_json.as_ref().unwrap()).unwrap();
    let fields = receipt.tool_result_fields.unwrap();
    assert_eq!(fields["dispatch_fact"], "expired_before_send");
    assert_eq!(fields["execution_fact"], "unknown");
    assert_eq!(fields["retryable"], false);
    assert_eq!(fields["side_effects_maybe"], true);
    assert_eq!(dispatch.settlement_calls.load(Ordering::SeqCst), 1);
    drop(owners);
    socket
        .send(Message::Text(
            json!({"type": "edge_ping"}).to_string().into(),
        ))
        .await
        .unwrap();
    let response: serde_json::Value = serde_json::from_str(
        &tokio::time::timeout(Duration::from_secs(2), socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .into_text()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(response["type"], "edge_pong");
    server.abort();
}

#[tokio::test]
async fn disconnected_relay_keeps_claim_owner_until_all_unsent_rows_settle() {
    let dispatch = Arc::new(TestEdgeDispatch::default());
    dispatch.pause_poll_result.store(true, Ordering::SeqCst);
    dispatch.block_settlement.store(true, Ordering::SeqCst);
    let (addr, state, server) = spawn_test_server_with_dispatch(Some(dispatch.clone())).await;
    let edge = "edge-disconnect-during-claim";
    let (first, first_payload) = test_relay_request(53);
    let (second, second_payload) = test_relay_request(54);
    dispatch
        .admit_dispatch(&first, edge, &parse_dispatch_payload(&first_payload))
        .await
        .unwrap();
    dispatch
        .admit_dispatch(&second, edge, &parse_dispatch_payload(&second_payload))
        .await
        .unwrap();
    let mut socket = ws_auth(addr, edge, "disconnect-host").await;
    dispatch.wake("test-user-1", edge);
    tokio::time::timeout(Duration::from_secs(2), dispatch.poll_started.notified())
        .await
        .expect("claim must reach the controlled boundary");
    socket.send(Message::Close(None)).await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        while state.edge_connection_pool.has_connected_edge("test-user-1") {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("disconnect must not wait indefinitely for database work");
    assert_eq!(dispatch.limits.claim.available_permits(), 3);
    let closed = tokio::time::timeout(Duration::from_secs(3), socket.next())
        .await
        .expect("the socket must close while the claim remains blocked");
    assert!(matches!(
        closed,
        None | Some(Err(_)) | Some(Ok(Message::Close(_)))
    ));
    assert_socket_eof(&socket).await;
    dispatch.release_poll.notify_one();
    tokio::time::timeout(
        Duration::from_secs(2),
        dispatch.settlement_started.notified(),
    )
    .await
    .expect("the unsent batch must reach settlement");
    dispatch.continue_settlement.notify_one();
    for identity in [&first, &second] {
        dispatch
            .wait_for_status("test-user-1", &identity.request_id, "completed")
            .await;
    }
    tokio::time::timeout(Duration::from_secs(2), async {
        while dispatch.limits.claim.available_permits() != 4 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("claim permit is released after unsent rows settle");
    server.abort();
}

#[tokio::test]
async fn disconnect_during_unsent_settlement_does_not_keep_socket_open() {
    let dispatch = Arc::new(TestEdgeDispatch::default());
    dispatch.block_settlement.store(true, Ordering::SeqCst);
    let (addr, _state, server) = spawn_test_server_with_dispatch(Some(dispatch.clone())).await;
    let edge = "edge-disconnect-during-settlement";
    let (identity, _) = test_relay_request(92);
    dispatch
        .admit_dispatch(&identity, edge, &parse_dispatch_payload("{}"))
        .await
        .unwrap();
    let mut socket = ws_auth(addr, edge, "settlement-host").await;
    dispatch.wake("test-user-1", edge);
    tokio::time::timeout(
        Duration::from_secs(2),
        dispatch.settlement_started.notified(),
    )
    .await
    .expect("invalid dispatch must reach settlement");
    socket.send(Message::Close(None)).await.unwrap();
    let closed = tokio::time::timeout(Duration::from_secs(3), socket.next())
        .await
        .expect("socket must close before the settlement finishes");
    assert!(matches!(
        closed,
        None | Some(Err(_)) | Some(Ok(Message::Close(_)))
    ));
    assert_socket_eof(&socket).await;
    dispatch.continue_settlement.notify_one();
    dispatch
        .wait_for_status("test-user-1", &identity.request_id, "completed")
        .await;
    server.abort();
}

#[tokio::test]
async fn failed_settlements_do_not_block_other_edges() {
    let dispatch = Arc::new(TestEdgeDispatch::default());
    let (addr, _state, server) = spawn_test_server_with_dispatch(Some(dispatch.clone())).await;
    let mut sockets = Vec::new();
    let mut failed = Vec::new();
    for index in 0..4 {
        let edge = format!("edge-settlement-failure-{index}");
        dispatch
            .settlement_failure_edges
            .lock()
            .unwrap()
            .insert(edge.clone());
        let (identity, _) = test_relay_request(1000 + index);
        dispatch
            .admit_dispatch(&identity, &edge, &parse_dispatch_payload("{}"))
            .await
            .unwrap();
        sockets.push(ws_auth(addr, &edge, "failure-host").await);
        dispatch.wake("test-user-1", &edge);
        failed.push(identity);
    }
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let all_claimed = {
                let rows = dispatch.rows.lock().unwrap();
                failed
                    .iter()
                    .all(|identity| rows[identity].status == "dispatched")
            };
            if all_claimed && dispatch.settlement_calls.load(Ordering::SeqCst) >= 4 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("all four failed batches must attempt settlement");

    let (identity, payload) = test_relay_request(2000);
    dispatch
        .admit_dispatch(&identity, "edge-healthy", &parse_dispatch_payload(&payload))
        .await
        .unwrap();
    let mut healthy = ws_auth(addr, "edge-healthy", "healthy-host").await;
    dispatch.wake("test-user-1", "edge-healthy");
    let request = tokio::time::timeout(Duration::from_secs(2), healthy.next())
        .await
        .expect("healthy Edge must not wait for failed settlements")
        .unwrap()
        .unwrap()
        .into_text()
        .unwrap();
    let request: serde_json::Value = serde_json::from_str(&request).unwrap();
    assert_eq!(request["request_id"], identity.request_id);
    let (other, _) = test_relay_request(2001);
    dispatch
        .admit_dispatch(&other, "edge-other-reject", &parse_dispatch_payload("{}"))
        .await
        .unwrap();
    let _other = ws_auth(addr, "edge-other-reject", "healthy-host").await;
    dispatch.wake("test-user-1", "edge-other-reject");
    let settled = dispatch
        .wait_for_status("test-user-1", &other.request_id, "completed")
        .await;
    let receipt: astra_thin_client::ToolResultRequest =
        serde_json::from_str(settled.result_json.as_deref().unwrap()).unwrap();
    assert_eq!(receipt.status, "rejected");
    tokio::time::sleep(Duration::from_secs(1)).await;
    {
        let rows = dispatch.rows.lock().unwrap();
        for identity in &failed {
            assert_eq!(
                rows[identity].status, "dispatched",
                "unknown outcomes must not become claimable"
            );
        }
    }
    dispatch.settlement_failure_edges.lock().unwrap().clear();
    for identity in &failed {
        dispatch
            .wait_for_status("test-user-1", &identity.request_id, "completed")
            .await;
    }
    tokio::time::timeout(Duration::from_secs(2), async {
        while dispatch.limits.settlement.available_permits() != 4 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("failed settlement retries must release their owners");
    drop(sockets);
    server.abort();
}

#[tokio::test]
async fn saturated_settlement_leaves_work_pending_and_allows_reconnect() {
    let dispatch = Arc::new(TestEdgeDispatch::default());
    let owners = dispatch
        .limits
        .relay_owners
        .acquire_many((dispatch.limits.relay_owners.available_permits() - 1) as u32)
        .await
        .unwrap();
    let queries = dispatch.limits.settlement.acquire_many(4).await.unwrap();
    let (addr, state, server) = spawn_test_server_with_dispatch(Some(dispatch.clone())).await;
    let edge = "edge-saturated";
    let (identity, _) = test_relay_request(2002);
    dispatch
        .admit_dispatch(&identity, edge, &json!({}))
        .await
        .unwrap();
    let socket = ws_auth(addr, edge, "saturated-host").await;
    dispatch.wake("test-user-1", edge);
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let dispatched = dispatch.rows.lock().unwrap()[&identity].status == "dispatched";
            if dispatched && dispatch.limits.claim.available_permits() == 4 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the first batch must claim and release its SQL permit");
    assert_eq!(dispatch.limits.relay_owners.available_permits(), 0);
    drop(socket);
    tokio::time::timeout(Duration::from_secs(2), async {
        while state.edge_connection_pool.has_connected_edge("test-user-1") {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the disconnected generation must unpublish while settlement waits");

    let mut socket = ws_auth(addr, edge, "replacement-host").await;
    let (next, payload) = test_relay_request(2003);
    let polls = dispatch.polls.load(Ordering::SeqCst);
    dispatch
        .admit_dispatch(&next, edge, &parse_dispatch_payload(&payload))
        .await
        .unwrap();
    socket
        .send(Message::Text(
            json!({"type": "edge_ping"}).to_string().into(),
        ))
        .await
        .unwrap();
    let pong = tokio::time::timeout(Duration::from_secs(2), socket.next())
        .await
        .expect("a reconnected Edge must still receive control messages")
        .unwrap()
        .unwrap()
        .into_text()
        .unwrap();
    assert_eq!(parse_dispatch_payload(&pong)["type"], "edge_pong");
    assert!(
        tokio::time::timeout(Duration::from_millis(50), socket.next())
            .await
            .is_err(),
        "no tool frame can be delivered without a relay owner"
    );
    assert_eq!(dispatch.polls.load(Ordering::SeqCst), polls);
    assert_eq!(dispatch.limits.claim.available_permits(), 4);
    assert_eq!(dispatch.rows.lock().unwrap()[&next].status, "pending");
    assert_eq!(dispatch.settlement_calls.load(Ordering::SeqCst), 0);

    drop(owners);
    let followup = tokio::time::timeout(Duration::from_secs(2), socket.next())
        .await
        .expect("the replacement can claim when a relay owner is available")
        .unwrap()
        .unwrap()
        .into_text()
        .unwrap();
    assert_eq!(
        parse_dispatch_payload(&followup)["request_id"],
        next.request_id
    );

    // The disconnected batch owns its receipt while waiting for SQL capacity.
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(31)).await;
    tokio::time::resume();
    assert_eq!(dispatch.settlement_calls.load(Ordering::SeqCst), 0);

    // The first permit can still be followed by a connection pool timeout.
    dispatch.block_settlement.store(true, Ordering::SeqCst);
    dispatch
        .settlement_pool_times_out
        .store(true, Ordering::SeqCst);
    drop(queries);
    tokio::time::timeout(
        Duration::from_secs(3),
        dispatch.settlement_started.notified(),
    )
    .await
    .unwrap();
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(30)).await;
    tokio::time::resume();
    dispatch.continue_settlement.notify_one();
    let receipt = dispatch
        .wait_for_status("test-user-1", &identity.request_id, "completed")
        .await;
    assert!(receipt.result_json.unwrap().contains("was not sent"));
    assert_eq!(dispatch.settlement_calls.load(Ordering::SeqCst), 2);
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn slow_sockets_do_not_block_an_independent_edge() {
    let dispatch = Arc::new(TestEdgeDispatch::default());
    let (addr, _state, server) =
        spawn_test_server_with_services(Some(dispatch.clone()), None, Some(16 * 1024)).await;
    // Leave one owner for each slow relay and the healthy peer.
    let owner_pressure = dispatch
        .limits
        .relay_owners
        .acquire_many((EDGE_RELAY_OWNER_LIMIT - 9) as u32)
        .await
        .unwrap();
    let mut sockets = Vec::new();
    let mut work = Vec::new();
    for index in 0..8 {
        let edge = format!("edge-slow-peer-{index}");
        let socket = ws_auth(addr, &edge, "slow-host").await;
        let tokio_tungstenite::MaybeTlsStream::Plain(connection) = socket.get_ref() else {
            panic!("test uses local plaintext WebSockets");
        };
        socket2::SockRef::from(connection)
            .set_recv_buffer_size(16 * 1024)
            .unwrap();
        sockets.push(socket);
        let (identity, payload) = test_relay_request(3000 + index);
        let mut payload: serde_json::Value = serde_json::from_str(&payload).unwrap();
        payload["args"]["command"] = "x".repeat(3_900_000).into();
        work.push((identity, edge, serde_json::to_string(&payload).unwrap()));
    }
    for (identity, edge, payload) in &work {
        dispatch
            .admit_dispatch(identity, edge, &parse_dispatch_payload(payload))
            .await
            .unwrap();
    }
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let claimed = {
                let rows = dispatch.rows.lock().unwrap();
                work.iter()
                    .all(|(identity, _, _)| rows[identity].status == "dispatched")
            };
            if claimed {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("all slow connections must claim their work");
    for socket in &sockets {
        let tokio_tungstenite::MaybeTlsStream::Plain(connection) = socket.get_ref() else {
            panic!("test uses local plaintext WebSockets");
        };
        tokio::time::timeout(Duration::from_secs(2), connection.readable())
            .await
            .expect("each slow socket must receive the start of a large frame")
            .unwrap();
    }
    assert_eq!(
        dispatch.limits.relay_owners.available_permits(),
        1,
        "the slow frames must retain their owner slots"
    );
    let (identity, payload) = test_relay_request(4000);
    dispatch
        .admit_dispatch(
            &identity,
            "edge-fast-peer",
            &parse_dispatch_payload(&payload),
        )
        .await
        .unwrap();
    let mut healthy = ws_auth(addr, "edge-fast-peer", "healthy-host").await;
    dispatch.wake("test-user-1", "edge-fast-peer");
    let request = tokio::time::timeout(Duration::from_secs(2), healthy.next())
        .await
        .expect("a healthy Edge must not wait for slow socket sends")
        .unwrap()
        .unwrap()
        .into_text()
        .unwrap();
    let request: serde_json::Value = serde_json::from_str(&request).unwrap();
    assert_eq!(request["request_id"], identity.request_id);
    drop(sockets);
    drop(owner_pressure);
    server.abort();
}

#[tokio::test]
async fn relay_returns_known_expiry_while_the_next_frame_is_blocked() {
    use tokio::io::AsyncReadExt;

    let dispatch = Arc::new(TestEdgeDispatch::default());
    let (addr, _, server) =
        spawn_test_server_with_services(Some(dispatch.clone()), None, Some(16 * 1024)).await;
    let edge = "edge-slow-after-expiry";
    let tcp = tokio::net::TcpSocket::new_v4().unwrap();
    tcp.set_recv_buffer_size(16 * 1024).unwrap();
    let (mut socket, _) = tokio_tungstenite::client_async(
        ws_request(addr, "test-edge-token"),
        tokio_tungstenite::MaybeTlsStream::Plain(tcp.connect(addr).await.unwrap()),
    )
    .await
    .unwrap();
    authenticate_test_edge(&mut socket, edge, "slow-host").await;

    let gate = dispatch
        .limits
        .claim
        .acquire_many(dispatch.limits.claim.available_permits() as u32)
        .await
        .unwrap();
    let mut batch = [test_relay_request(4110), test_relay_request(4111)];
    batch.sort_unstable_by(|left, right| left.0.request_id.cmp(&right.0.request_id));
    let [(expired, first), (large, second)] = batch;
    let mut first = parse_dispatch_payload(&first);
    first["execution_deadline_unix_ms"] = json!(1);
    first["execution_timeout_ms"] = json!(1);
    dispatch
        .admit_dispatch(&expired, edge, &first)
        .await
        .unwrap();
    let mut second = parse_dispatch_payload(&second);
    second["args"]["command"] = "x".repeat(3_900_000).into();
    dispatch
        .admit_dispatch(&large, edge, &second)
        .await
        .unwrap();
    drop(gate);

    let mut chunk = vec![0; 128 * 1024];
    tokio::time::timeout(
        Duration::from_secs(5),
        socket.get_mut().read_exact(&mut chunk),
    )
    .await
    .unwrap()
    .unwrap();
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(6)).await;
    tokio::time::resume();

    let row = dispatch
        .wait_for_status("test-user-1", &expired.request_id, "completed")
        .await;
    let receipt: astra_thin_client::ToolResultRequest =
        serde_json::from_str(row.result_json.as_deref().unwrap()).unwrap();
    assert_eq!(
        receipt.tool_result_fields.unwrap()["dispatch_fact"],
        "expired_before_send"
    );
    assert_eq!(dispatch.settlement_calls.load(Ordering::Relaxed), 1);
    tokio::time::timeout(
        Duration::from_secs(3),
        socket.get_mut().read_exact(&mut chunk),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(dispatch.rows.lock().unwrap()[&large].status, "dispatched");
    server.abort();
}

#[tokio::test]
async fn stalled_relay_releases_shared_payload_capacity_before_settling() {
    use astra_server_types::edge_ws_protocol::EdgeServerMessage;
    let slots = Arc::new(tokio::sync::Semaphore::new(2));
    let dispatch = Arc::new(TestEdgeDispatch {
        payload_slots: Some(Arc::clone(&slots)),
        ..TestEdgeDispatch::default()
    });
    let (addr, _state, server) = spawn_test_server_with_dispatch(Some(dispatch.clone())).await;
    let tcp = tokio::net::TcpSocket::new_v4().unwrap();
    tcp.set_recv_buffer_size(16 * 1024).unwrap();
    let stream = tcp.connect(addr).await.unwrap();
    let (mut stalled, _) = tokio_tungstenite::client_async(
        ws_request(addr, "test-edge-token"),
        tokio_tungstenite::MaybeTlsStream::Plain(stream),
    )
    .await
    .unwrap();
    authenticate_test_edge(&mut stalled, "edge-stalled-claimant", "slow-host").await;
    let mut healthy = ws_auth(addr, "edge-healthy-claimant", "healthy-host").await;

    let mut batch = [test_relay_request(4100), test_relay_request(4101)];
    batch.sort_unstable_by(|left, right| left.0.request_id.cmp(&right.0.request_id));
    let [(attempted, payload), (unsent, suffix)] = batch;
    let mut payload = parse_dispatch_payload(&payload);
    payload["args"]["command"] = "x".repeat(3_900_000).into();
    payload["timeout_secs"] = json!(300);
    let claim_gate = dispatch
        .limits
        .claim
        .acquire_many(dispatch.limits.claim.available_permits() as u32)
        .await
        .unwrap();
    dispatch
        .admit_dispatch(&attempted, "edge-stalled-claimant", &payload)
        .await
        .unwrap();
    dispatch
        .admit_dispatch(
            &unsent,
            "edge-stalled-claimant",
            &parse_dispatch_payload(&suffix),
        )
        .await
        .unwrap();
    drop(claim_gate);

    let tokio_tungstenite::MaybeTlsStream::Plain(connection) = stalled.get_ref() else {
        panic!("test uses local plaintext WebSockets");
    };
    let mut opcode = [0];
    let bytes = tokio::time::timeout(Duration::from_secs(5), connection.peek(&mut opcode))
        .await
        .expect("stalled socket must receive the start of the frame")
        .unwrap();
    assert_eq!(bytes, 1);
    assert_eq!(opcode[0] & 0x0f, 1, "expected a text frame");
    assert_eq!(slots.available_permits(), 0);

    let (healthy_request, payload) = test_relay_request(4102);
    let polls = dispatch.polls.load(Ordering::Relaxed);
    dispatch
        .admit_dispatch(
            &healthy_request,
            "edge-healthy-claimant",
            &parse_dispatch_payload(&payload),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        while dispatch.polls.load(Ordering::Relaxed) == polls {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the healthy Edge must try to claim while the budget is full");
    assert_eq!(
        dispatch.rows.lock().unwrap()[&healthy_request].status,
        "pending"
    );

    dispatch.block_settlement.store(true, Ordering::SeqCst);
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(31)).await;
    tokio::time::resume();
    tokio::time::timeout(
        Duration::from_secs(3),
        dispatch.settlement_started.notified(),
    )
    .await
    .expect("the deadline must hand the unsent suffix to settlement");
    assert_eq!(slots.available_permits(), 2);
    dispatch.wake("test-user-1", "edge-healthy-claimant");
    let request_id = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let frame = healthy.next().await.unwrap().unwrap().into_text().unwrap();
            let message = serde_json::from_str::<EdgeServerMessage>(&frame).unwrap();
            if let EdgeServerMessage::ToolRequest { request_id, .. } = message {
                break request_id;
            }
        }
    })
    .await
    .expect("the healthy Edge must receive its pending request");
    assert_eq!(request_id, healthy_request.request_id);
    assert_eq!(
        dispatch.rows.lock().unwrap()[&attempted].status,
        "dispatched"
    );
    dispatch.continue_settlement.notify_one();
    let suffix = dispatch
        .wait_for_status("test-user-1", &unsent.request_id, "completed")
        .await;
    let receipt: astra_thin_client::ToolResultRequest =
        serde_json::from_str(suffix.result_json.as_ref().unwrap()).unwrap();
    assert_eq!(receipt.status, "rejected");
    assert!(receipt.output.contains("not sent"));
    server.abort();
}

#[tokio::test]
async fn real_edge_enforces_the_relay_deadline_for_progressing_and_buffered_frames() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::sync::{mpsc, oneshot};
    use tokio_util::sync::CancellationToken;

    struct RecordInvocation(mpsc::UnboundedSender<(usize, Duration)>);
    impl astra_edge::EdgeInvocationExecutor for RecordInvocation {
        fn execute(
            &self,
            invocation: astra_edge::EdgeInvocation,
            _: CancellationToken,
        ) -> futures_util::future::BoxFuture<'_, astra_tools::ToolResult> {
            Box::pin(async move {
                let remaining = invocation
                    .execution_deadline
                    .unwrap()
                    .saturating_duration_since(std::time::Instant::now());
                self.0
                    .send((
                        invocation.args["command"].as_str().unwrap().len(),
                        remaining,
                    ))
                    .unwrap();
                astra_tools::ToolResult::text("done".into())
            })
        }
    }

    // Bound both TCP hops well below one chunk. Completing a chunk must
    // require the Edge to consume bytes, not just the proxy to buffer them.
    const WINDOW: u32 = 16 * 1024;
    const CHUNKS: usize = 14;
    const CHUNK_BYTES: usize = 256 * 1024;
    let slots = Arc::new(tokio::sync::Semaphore::new(1));
    let dispatch = Arc::new(TestEdgeDispatch {
        payload_slots: Some(slots.clone()),
        ..TestEdgeDispatch::default()
    });
    let (addr, _, server) =
        spawn_test_server_with_services(Some(dispatch.clone()), None, Some(WINDOW as usize)).await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_addr = listener.local_addr().unwrap();
    let (pace, mut pacing) = oneshot::channel();
    let (active, paced) = oneshot::channel();
    let (hold, mut holding) = oneshot::channel();
    let (paused, pause_confirmed) = oneshot::channel();
    let (release, mut released) = oneshot::channel();
    let (credit, mut credits) = mpsc::channel(1);
    let (forwarded, mut chunks) = mpsc::channel(1);
    let proxy = tokio::spawn(async move {
        let (client, _) = listener.accept().await.unwrap();
        socket2::SockRef::from(&client)
            .set_send_buffer_size(WINDOW as usize)
            .unwrap();
        let upstream = tokio::net::TcpSocket::new_v4().unwrap();
        upstream.set_recv_buffer_size(WINDOW).unwrap();
        let upstream = upstream.connect(addr).await.unwrap();
        let (mut from_client, mut to_client) = client.into_split();
        let (mut from_server, mut to_server) = upstream.into_split();
        let upstream = tokio::io::copy(&mut from_client, &mut to_server);
        let downstream = async {
            let mut buffer = vec![0; CHUNK_BYTES];
            let mut paused = Some(paused);
            loop {
                let length = tokio::select! {
                    _ = &mut holding, if paused.is_some() => {
                        paused.take().unwrap().send(()).unwrap();
                        (&mut released).await.unwrap();
                        continue;
                    }
                    _ = &mut pacing => break,
                    result = from_server.read(&mut buffer) => result?,
                };
                if length == 0 {
                    return Ok::<_, std::io::Error>(());
                }
                to_client.write_all(&buffer[..length]).await?;
            }
            active.send(()).unwrap();
            for _ in 0..CHUNKS {
                credits.recv().await.unwrap();
                from_server.read_exact(&mut buffer).await?;
                to_client.write_all(&buffer).await?;
                forwarded.send(()).await.unwrap();
            }
            credits.recv().await.unwrap();
            tokio::io::copy(&mut from_server, &mut to_client).await?;
            Ok(())
        };
        tokio::select! {
            result = upstream => result.map(|_| ()),
            result = downstream => result,
        }
    });

    let tcp = tokio::net::TcpSocket::new_v4().unwrap();
    tcp.set_recv_buffer_size(WINDOW).unwrap();
    let socket = astra_edge::upgrade_edge_socket(
        ws_request(proxy_addr, "test-edge-token"),
        tcp.connect(proxy_addr).await.unwrap(),
    )
    .await
    .unwrap();
    let directory = tempfile::tempdir().unwrap();
    let edge = "edge-progressing";
    let shutdown = CancellationToken::new();
    let (socket, account_id, _) = astra_edge::authenticate_connection(
        socket,
        astra_server_types::edge_ws_protocol::EdgeClientMessage::Auth {
            edge_agent_id: edge.into(),
            materialization_id: "test-materialization".into(),
            interaction_api_major: astra_server_types::AGENT_INTERACTION_API_MAJOR.into(),
            hostname: Some("slow-host".into()),
            workspace_dir: None,
            capabilities: Some(edge_capabilities(edge)),
        },
        None,
        &shutdown,
    )
    .await
    .unwrap();
    let (called, mut executions) = mpsc::unbounded_channel();
    let (ready, installed) = oneshot::channel();
    let client = tokio::spawn(astra_edge::serve_connection(
        socket,
        astra_edge::EdgeConnectionContext {
            account_id,
            edge_agent_id: edge.into(),
            workspace_dir: directory.path().to_owned(),
            journal_path: directory.path().join("journal.json"),
            ready: Some(ready),
            on_detach: None,
        },
        Arc::new(RecordInvocation(called)),
        shutdown.clone(),
    ));
    installed.await.unwrap();

    dispatch
        .pending_wait_us
        .store(170_000_000, Ordering::Relaxed);
    let (queued, payload) = test_relay_request(4006);
    let mut payload = parse_dispatch_payload(&payload);
    payload["timeout_secs"] = json!(300);
    payload["execution_deadline_unix_ms"] =
        json!(chrono::Utc::now().timestamp_millis() + 1_800_000);
    payload["execution_timeout_ms"] = json!(1_800_000);
    dispatch
        .admit_dispatch(&queued, edge, &payload)
        .await
        .unwrap();
    let (_, remaining) = tokio::time::timeout(Duration::from_secs(5), executions.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(
        remaining <= Duration::from_secs(130),
        "the real Edge must inherit the Server's remaining tool budget, got {remaining:?}"
    );
    dispatch
        .wait_for_status("test-user-1", &queued.request_id, "completed")
        .await;
    // The fixture has one payload slot. Wait for the first batch to release
    // it before giving a second admission its only wake notification.
    let slot = tokio::time::timeout(Duration::from_secs(5), slots.acquire())
        .await
        .unwrap()
        .unwrap();
    dispatch.pending_wait_us.store(0, Ordering::Relaxed);
    drop(slot);

    // A small frame can flush into the proxy's TCP buffer before the Edge
    // sees any bytes. Release it only after the real wall-clock cutoff.
    hold.send(()).unwrap();
    pause_confirmed.await.unwrap();
    let (buffered, payload) = test_relay_request(4007);
    let mut payload = parse_dispatch_payload(&payload);
    payload["timeout_secs"] = json!(2);
    dispatch
        .admit_dispatch(&buffered, edge, &payload)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while dispatch.rows.lock().unwrap()[&buffered].status != "dispatched" {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let slot = tokio::time::timeout(Duration::from_secs(3), slots.acquire())
        .await
        .unwrap()
        .unwrap();
    assert!(
        dispatch.rows.lock().unwrap()[&buffered]
            .result_json
            .is_none()
    );
    // A failed write or server-side expiry would settle without Edge delivery.
    // Check the Edge's own receipt after releasing the frame.
    tokio::time::sleep(Duration::from_secs(2)).await;
    drop(slot);
    release.send(()).unwrap();
    let rejected = dispatch
        .wait_for_status("test-user-1", &buffered.request_id, "completed")
        .await;
    let receipt: astra_thin_client::ToolResultRequest =
        serde_json::from_str(rejected.result_json.as_deref().unwrap()).unwrap();
    assert!(receipt.output.contains("deadline expired before dispatch"));
    let fields = receipt.tool_result_fields.unwrap();
    assert_eq!(fields["execution_started"], false);
    assert_eq!(fields["error_kind"], "tool_timeout");
    assert!(executions.try_recv().is_err());

    pace.send(()).unwrap();
    paced.await.unwrap();

    let (identity, payload) = test_relay_request(4001);
    let mut payload = parse_dispatch_payload(&payload);
    let body_bytes = 3_900_000;
    payload["args"]["command"] = "x".repeat(body_bytes).into();
    // The fixture advances Tokio's clock independently of the wall clock.
    payload["timeout_secs"] = json!(300);
    dispatch
        .admit_dispatch(&identity, edge, &payload)
        .await
        .unwrap();
    let started = tokio::time::Instant::now();
    for chunk in 0..CHUNKS {
        credit.send(()).await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), chunks.recv())
            .await
            .expect("timed out forwarding a relay chunk")
            .unwrap_or_else(|| panic!("relay closed before chunk {chunk}"));
        // Keep each step below half the 30s write-idle limit, while the
        // incomplete frame spans more than two receive-idle intervals.
        assert_eq!(slots.available_permits(), 0);
        assert!(!client.is_finished());
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(14)).await;
        tokio::time::resume();
    }
    credit.send(()).await.unwrap();
    assert!(started.elapsed() > Duration::from_secs(180));
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), executions.recv())
            .await
            .unwrap()
            .map(|(bytes, _)| bytes),
        Some(body_bytes)
    );
    dispatch
        .wait_for_status("test-user-1", &identity.request_id, "completed")
        .await;
    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(5), client)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    proxy.abort();
    server.abort();
}

#[tokio::test]
async fn progressing_relays_yield_shared_capacity_at_their_request_deadlines() {
    use tokio::io::AsyncReadExt;

    let dispatch = Arc::new(TestEdgeDispatch::default());
    let (addr, _, server) =
        spawn_test_server_with_services(Some(dispatch.clone()), None, Some(16 * 1024)).await;
    // Leave two 4 MiB reservations for the two fixture sends.
    let occupied = dispatch
        .limits
        .acquire_relay_payload(RELAY_PAYLOAD_BUDGET_KIB - 2 * 4096)
        .await
        .unwrap();
    let mut slow = Vec::new();
    for index in 0..2 {
        let edge = format!("edge-deadline-{index}");
        let tcp = tokio::net::TcpSocket::new_v4().unwrap();
        tcp.set_recv_buffer_size(16 * 1024).unwrap();
        let (mut socket, _) = tokio_tungstenite::client_async(
            ws_request(addr, "test-edge-token"),
            tokio_tungstenite::MaybeTlsStream::Plain(tcp.connect(addr).await.unwrap()),
        )
        .await
        .unwrap();
        authenticate_test_edge(&mut socket, &edge, "slow-host").await;
        let (identity, payload) = test_relay_request(4200 + index);
        let mut payload = parse_dispatch_payload(&payload);
        payload["args"]["command"] = "x".repeat(3_900_000).into();
        payload["timeout_secs"] = json!(220);
        dispatch
            .admit_dispatch(&identity, &edge, &payload)
            .await
            .unwrap();
        slow.push((socket, identity));
    }
    let mut buffer = vec![0; 128 * 1024];
    for step in 0..12 {
        for (socket, _) in &mut slow {
            // The Runner still sends heartbeats while it receives a partial
            // tool frame. Only the downstream transfer is slow in this case.
            socket
                .send(Message::Text(r#"{"type":"edge_ping"}"#.into()))
                .await
                .unwrap();
            tokio::time::timeout(
                Duration::from_secs(5),
                socket.get_mut().read_exact(&mut buffer),
            )
            .await
            .unwrap()
            .unwrap();
        }
        if step < 11 {
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(19)).await;
            tokio::time::resume();
        }
    }
    let mut healthy = ws_auth(addr, "edge-deadline-healthy", "healthy-host").await;
    let (identity, payload) = test_relay_request(4300);
    dispatch
        .admit_dispatch(
            &identity,
            "edge-deadline-healthy",
            &parse_dispatch_payload(&payload),
        )
        .await
        .unwrap();
    assert_eq!(dispatch.rows.lock().unwrap()[&identity].status, "pending");
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(12)).await;
    tokio::time::resume();
    let request = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let frame = healthy.next().await.unwrap().unwrap();
            if let Ok(text) = frame.to_text() {
                let request: serde_json::Value = serde_json::from_str(text).unwrap();
                if request["request_id"] == identity.request_id {
                    break request;
                }
            }
        }
    })
    .await
    .expect(
        "the healthy peer must receive a slot when the slow requests reach their own deadlines",
    );
    let result = json!({
        "type": "edge_tool_result",
        "request_id": identity.request_id,
        "identity": request["identity"],
        "delivery_generation": request["delivery_generation"],
        "output": "healthy work completed",
        "is_error": false,
        "duration_ms": 1
    });
    healthy
        .send(Message::Text(result.to_string().into()))
        .await
        .unwrap();
    dispatch
        .wait_for_status("test-user-1", &identity.request_id, "completed")
        .await;
    for (_, attempted) in slow {
        assert_eq!(
            dispatch.rows.lock().unwrap()[&attempted].status,
            "dispatched"
        );
    }
    drop(occupied);
    server.abort();
}

#[tokio::test]
async fn disconnected_relay_does_not_claim_after_waiting_for_a_permit() {
    let dispatch = Arc::new(TestEdgeDispatch::default());
    let permit = dispatch.limits.claim.acquire_many(4).await.unwrap();
    let (addr, state, server) = spawn_test_server_with_dispatch(Some(dispatch.clone())).await;
    let socket = ws_auth(addr, "edge-waiting-claim", "wait-host").await;
    dispatch.wake("test-user-1", "edge-waiting-claim");
    tokio::time::timeout(Duration::from_secs(2), dispatch.gate_entered.notified())
        .await
        .expect("relay must begin waiting for its claim permit");
    assert!(state.edge_connection_pool.has_connected_edge("test-user-1"));
    drop(socket);
    tokio::time::timeout(Duration::from_secs(2), async {
        while state.edge_connection_pool.has_connected_edge("test-user-1") {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("cancelled permit waiter must exit");
    drop(permit);
    assert_eq!(dispatch.polls.load(Ordering::Relaxed), 0);
    server.abort();
}

#[tokio::test]
async fn disconnected_relay_retries_unconfirmed_settlement_without_redelivery() {
    let dispatch = Arc::new(TestEdgeDispatch::default());
    dispatch.pause_poll_result.store(true, Ordering::SeqCst);
    dispatch.block_settlement.store(true, Ordering::SeqCst);
    dispatch
        .settlement_fails_before_write
        .store(true, Ordering::SeqCst);
    let (addr, state, server) = spawn_test_server_with_dispatch(Some(dispatch.clone())).await;
    let edge = "edge-settlement-outage";
    let (identity, payload) = test_relay_request(58);
    dispatch
        .admit_dispatch(&identity, edge, &parse_dispatch_payload(&payload))
        .await
        .unwrap();
    let socket = ws_auth(addr, edge, "outage-host").await;
    dispatch.wake("test-user-1", edge);
    tokio::time::timeout(Duration::from_secs(2), dispatch.poll_started.notified())
        .await
        .unwrap();
    drop(socket);
    tokio::time::timeout(Duration::from_secs(3), async {
        while state.edge_connection_pool.has_connected_edge("test-user-1") {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    dispatch.release_poll.notify_one();
    tokio::time::timeout(
        Duration::from_secs(2),
        dispatch.settlement_started.notified(),
    )
    .await
    .unwrap();
    dispatch.continue_settlement.notify_one();
    tokio::time::timeout(Duration::from_secs(2), async {
        while dispatch.limits.claim.available_permits() != 4 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let terminal = dispatch
        .wait_for_status("test-user-1", &identity.request_id, "completed")
        .await;
    let receipt: astra_thin_client::ToolResultRequest =
        serde_json::from_str(terminal.result_json.as_ref().unwrap()).unwrap();
    assert_eq!(receipt.status, "rejected");
    assert_eq!(dispatch.settlement_calls.load(Ordering::SeqCst), 2);
    let mut replacement = ws_auth(addr, edge, "outage-host").await;
    dispatch.wake("test-user-1", edge);
    assert!(
        tokio::time::timeout(Duration::from_millis(250), replacement.next())
            .await
            .is_err(),
        "settlement retries must not make claimed work deliverable again"
    );
    server.abort();
}

#[tokio::test]
async fn disconnected_edge_retries_registry_cleanup_after_transient_failure() {
    let registry = Arc::new(CapacityTestRegistry::default());
    registry.unregister_failures.store(1, Ordering::SeqCst);
    let (addr, state, server) =
        spawn_test_server_with_services(None, Some(registry.clone()), None).await;
    let socket = ws_auth(addr, "edge-cleanup-retry", "cleanup-host").await;
    assert!(state.edge_connection_pool.has_connected_edge("test-user-1"));
    drop(socket);
    tokio::time::timeout(Duration::from_secs(3), async {
        while registry.unregister_calls.load(Ordering::SeqCst) < 2
            || registry.record.lock().unwrap().is_some()
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the generation must be removed after the registry recovers");
    assert!(!state.edge_connection_pool.has_connected_edge("test-user-1"));
    assert_eq!(registry.unregister_calls.load(Ordering::SeqCst), 2);
    server.abort();
}

#[tokio::test]
async fn failed_relay_preserves_a_direct_result_already_being_persisted() {
    let dispatch = Arc::new(TestEdgeDispatch::default());
    let (addr, state, server) = spawn_test_server_with_dispatch(Some(dispatch.clone())).await;
    let edge = "edge-inflight-result";
    let mut socket = ws_auth(addr, edge, "inflight-host").await;
    let direct = start_direct_edge_call(&state, dispatch.clone(), edge, "inflight-host").await;
    let request: serde_json::Value =
        serde_json::from_str(&socket.next().await.unwrap().unwrap().into_text().unwrap()).unwrap();
    dispatch.block_result.store(true, Ordering::SeqCst);
    socket
        .send(Message::Text(
            json!({
                "type": "edge_tool_result",
                "request_id": request["request_id"],
                "identity": request["identity"],
                "delivery_generation": request["delivery_generation"],
                "output": "persisted result",
                "is_error": false,
                "duration_ms": 1
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), dispatch.result_started.notified())
        .await
        .unwrap();

    let (identity, payload) = test_relay_request(91);
    let mut payload: serde_json::Value = serde_json::from_str(&payload).unwrap();
    payload["args"]["command"] = "x".repeat(12 * 1024 * 1024).into();
    dispatch
        .admit_dispatch(
            &identity,
            edge,
            &parse_dispatch_payload(&serde_json::to_string(&payload).unwrap()),
        )
        .await
        .unwrap();
    dispatch.wake("test-user-1", edge);
    let tokio_tungstenite::MaybeTlsStream::Plain(connection) = socket.get_ref() else {
        panic!("test uses a local plaintext WebSocket");
    };
    tokio::time::timeout(Duration::from_secs(2), connection.readable())
        .await
        .unwrap()
        .unwrap();
    drop(socket);
    tokio::time::timeout(Duration::from_secs(12), async {
        while state.edge_connection_pool.has_connected_edge("test-user-1") {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("a failed relay must stop new dispatches");
    assert!(
        !direct.is_finished(),
        "the accepted result is still being persisted"
    );

    let rejected = spawn_admitted_pool_invocation(
        &state,
        &dispatch,
        edge,
        "bash",
        json!({"command": "true"}),
        "after-quiesce",
    )
    .await;
    assert!(rejected.await.unwrap().is_err());
    let _replacement = ws_auth(addr, edge, "replacement-host").await;
    dispatch.continue_result.notify_one();
    let result = tokio::time::timeout(Duration::from_secs(3), direct)
        .await
        .expect("the original waiter must receive the committed result")
        .unwrap();
    assert_eq!(result.output, "persisted result");
    assert!(state.edge_connection_pool.has_connected_edge("test-user-1"));
    server.abort();
}

#[tokio::test]
async fn blocked_socket_unpublishes_edge_while_unsent_batch_settles() {
    let dispatch = Arc::new(TestEdgeDispatch::default());
    let registry = Arc::new(CapacityTestRegistry::default());
    registry.block_unregister.store(true, Ordering::SeqCst);
    dispatch.block_settlement.store(true, Ordering::SeqCst);
    dispatch
        .settlement_returns_error
        .store(true, Ordering::SeqCst);
    let reserved = dispatch.limits.claim.acquire_many(3).await.unwrap();
    let (addr, state, server) =
        spawn_test_server_with_services(Some(dispatch.clone()), Some(registry.clone()), None).await;
    let edge = "edge-blocked-socket";
    for index in [55, 56] {
        let (identity, payload) = test_relay_request(index);
        let mut payload: serde_json::Value = serde_json::from_str(&payload).unwrap();
        payload["args"]["command"] = "x".repeat(12 * 1024 * 1024).into();
        dispatch
            .admit_dispatch(
                &identity,
                edge,
                &parse_dispatch_payload(&serde_json::to_string(&payload).unwrap()),
            )
            .await
            .unwrap();
    }
    // Stop reading after auth so a large WebSocket write cannot drain.
    let mut socket = ws_auth(addr, edge, "blocked-host").await;
    dispatch.wake("test-user-1", edge);
    let tokio_tungstenite::MaybeTlsStream::Plain(connection) = socket.get_ref() else {
        panic!("test uses a local plaintext WebSocket");
    };
    tokio::time::timeout(Duration::from_secs(2), connection.readable())
        .await
        .expect("relay must begin sending before the concurrent ping")
        .unwrap();
    socket
        .send(Message::Text(
            json!({"type": "edge_ping"}).to_string().into(),
        ))
        .await
        .unwrap();
    drop(socket);
    tokio::time::timeout(
        Duration::from_secs(15),
        dispatch.settlement_started.notified(),
    )
    .await
    .expect("disconnect must cancel the blocked write and begin unsent-batch cleanup");
    tokio::time::timeout(
        Duration::from_secs(2),
        registry.unregister_started.notified(),
    )
    .await
    .expect("registry unregistration must be blocked independently");
    registry.block_unregister.store(false, Ordering::SeqCst);
    tokio::time::timeout(Duration::from_secs(3), async {
        while state.edge_connection_pool.has_connected_edge("test-user-1") {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("a blocked cleanup must not leave the Edge published");
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(registry.unregister_calls.load(Ordering::SeqCst), 1);
    assert_eq!(dispatch.limits.claim.available_permits(), 1);
    let (other_identity, other_payload) = test_relay_request(57);
    dispatch
        .admit_dispatch(
            &other_identity,
            "edge-fairness",
            &parse_dispatch_payload(&other_payload),
        )
        .await
        .unwrap();
    let mut other = ws_auth(addr, "edge-fairness", "fair-host").await;
    dispatch.wake("test-user-1", "edge-fairness");
    let other_request = tokio::time::timeout(Duration::from_secs(2), other.next())
        .await
        .expect("another Edge must acquire the claim permit")
        .unwrap()
        .unwrap()
        .into_text()
        .unwrap();
    let other_request: serde_json::Value = serde_json::from_str(&other_request).unwrap();
    assert_eq!(other_request["request_id"], other_identity.request_id);
    dispatch.continue_settlement.notify_one();
    registry.continue_unregister.notify_waiters();
    tokio::time::timeout(Duration::from_secs(2), async {
        while dispatch.settlement_calls.load(Ordering::SeqCst) < 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the uncertain settlement must be retried");
    assert_eq!(dispatch.settlement_calls.load(Ordering::SeqCst), 2);
    let attempted = {
        let rows = dispatch.rows.lock().unwrap();
        let settled: Vec<_> = rows
            .values()
            .filter(|row| row.edge_agent_id == edge && row.status == "completed")
            .collect();
        assert_eq!(settled.len(), 1);
        let receipt: astra_thin_client::ToolResultRequest =
            serde_json::from_str(settled[0].result_json.as_ref().unwrap()).unwrap();
        assert_eq!(receipt.status, "rejected");
        assert_eq!(
            receipt.tool_result_fields.unwrap()["execution_fact"],
            "not_executed"
        );
        let attempted: Vec<_> = rows
            .values()
            .filter(|row| row.edge_agent_id == edge && row.status == "dispatched")
            .cloned()
            .collect();
        assert_eq!(
            attempted.len(),
            1,
            "the uncertain send must remain replayable"
        );
        attempted.into_iter().next().unwrap()
    };
    let request: serde_json::Value = serde_json::from_str(&attempted.payload_json).unwrap();
    let mut replacement = ws_auth(addr, edge, "blocked-host").await;
    dispatch.wake("test-user-1", edge);
    replacement
        .send(Message::Text(
            json!({
                "type": "edge_tool_result",
                "request_id": request["request_id"],
                "identity": request["identity"],
                "delivery_generation": request["delivery_generation"],
                "output": "completed before disconnect",
                "is_error": false,
                "duration_ms": 1
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut acknowledged = false;
        while !acknowledged {
            let frame = replacement
                .next()
                .await
                .unwrap()
                .unwrap()
                .into_text()
                .unwrap();
            let message: serde_json::Value = serde_json::from_str(&frame).unwrap();
            match message["type"].as_str() {
                Some("edge_tool_result_ack") => acknowledged = true,
                other => panic!("unexpected Edge message: {other:?}"),
            }
        }
    })
    .await
    .expect("late result must be acknowledged");
    assert!(
        tokio::time::timeout(Duration::from_millis(250), replacement.next())
            .await
            .is_err(),
        "settled unsent work must not be redelivered on reconnect"
    );
    assert_eq!(dispatch.settlement_calls.load(Ordering::SeqCst), 2);
    dispatch
        .wait_for_status("test-user-1", &attempted.identity.request_id, "completed")
        .await;
    drop(reserved);
    server.abort();
}

#[tokio::test]
#[ignore = "requires isolated MatrixOne: ASTRA_TEST_DB_IT=1 and MATRIXONE_* settings"]
async fn matrixone_disconnected_relay_owns_submitted_probe_until_completion() {
    use sqlx::Row;

    assert_eq!(std::env::var("ASTRA_TEST_DB_IT").as_deref(), Ok("1"));
    let mut settings = astra_core::MatrixOneSettings::from_env();
    let admin = astra_core::SharedPool::new(&settings).await.unwrap();
    let database = format!("astra_test_relay_probe_{}", uuid::Uuid::new_v4().simple());
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE `{database}`")))
        .execute(admin.get())
        .await
        .unwrap();
    settings.database = database.clone();
    // One claim slot, and recovery notifications without an observer query.
    settings.db_pool_max_connections = 2;
    settings.db_pool_min_connections = 0;
    let pool = astra_core::SharedPool::new(&settings).await.unwrap();
    sqlx::query(concat!(
        "CREATE VIEW edge_pending_dispatch AS SELECT 'test-user-1' AS user_id, ",
        "'edge-slow-probe' AS edge_agent_id, IF(SLEEP(3) = 0, 'failed', 'error') AS status, ",
        "'session' AS session_id, 'run' AS run_id, 'turn' AS turn_chain_id, ",
        "'request' AS request_id, '{}' AS payload_json, NOW(6) AS created_at"
    ))
    .execute(pool.get())
    .await
    .unwrap();
    let service =
        Arc::new(astra_services::multi_agent::DatabaseEdgeDispatchService::from_shared(&pool));
    let (addr, _, server) = spawn_test_server_with_dispatch(Some(service.clone())).await;
    let edge = "edge-slow-probe";
    let probes = || async {
        sqlx::query("SHOW FULL PROCESSLIST")
            .fetch_all(admin.get())
            .await
            .unwrap()
            .iter()
            .filter(|row| {
                row.try_get::<Option<String>, _>("db")
                    .ok()
                    .flatten()
                    .as_deref()
                    == Some(database.as_str())
                    && row
                        .try_get::<Option<String>, _>("info")
                        .ok()
                        .flatten()
                        .is_some_and(|query| {
                            // MatrixOne gives statement preparation a separate ID.
                            !query.starts_with("prepare ")
                                && query.contains("FROM edge_pending_dispatch")
                        })
            })
            .map(|row| row.get::<String, _>("statement_id"))
            .collect::<Vec<_>>()
    };
    let socket = ws_auth(addr, edge, "slow-host").await;
    let first = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(probe) = probes().await.pop() {
                break probe;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the first real database probe must start");
    drop(socket);
    let replacement = ws_auth(addr, edge, "replacement-host").await;
    assert_eq!(
        service.pending_limits().unwrap().claim.available_permits(),
        0
    );
    assert_eq!(probes().await.as_slice(), std::slice::from_ref(&first));
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            let running = probes().await;
            assert!(running.len() <= 1);
            if running.first().is_some_and(|probe| *probe != first) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("replacement submits only after the old probe completes");
    drop(replacement);
    let _claim = tokio::time::timeout(
        Duration::from_secs(5),
        service.pending_limits().unwrap().claim.acquire(),
    )
    .await
    .unwrap()
    .unwrap();
    server.abort();
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP DATABASE `{database}`")))
        .execute(admin.get())
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "requires isolated MatrixOne: ASTRA_TEST_DB_IT=1 and MATRIXONE_* settings"]
async fn matrixone_relay_settles_expired_suffix_while_head_frame_is_blocked() {
    use astra_services::multi_agent::DatabaseEdgeDispatchService;
    use tokio::io::AsyncReadExt;

    let settings = astra_core::MatrixOneSettings::from_env();
    astra_services::storage::ensure_core_schema(&settings, "mysql")
        .await
        .unwrap();
    let origin_pool = astra_core::SharedPool::new(&settings).await.unwrap();
    let relay_pool = astra_core::SharedPool::new(&settings).await.unwrap();
    let origin = DatabaseEdgeDispatchService::from_shared(&origin_pool);
    let relay = Arc::new(DatabaseEdgeDispatchService::from_shared(&relay_pool));
    let (addr, _, server) =
        spawn_test_server_with_services(Some(relay), None, Some(16 * 1024)).await;
    let edge = "edge-matrixone-expired-suffix";
    let seed = uuid::Uuid::new_v4().as_u128() as usize;
    let [(first, mut first_payload), (short, mut short_payload)] = [
        test_relay_request(seed),
        test_relay_request(seed.wrapping_add(1)),
    ]
    .map(|(id, body)| (id, parse_dispatch_payload(&body)));
    let command = "x".repeat(3_900_000);
    first_payload["args"]["command"] = json!(&command);
    short_payload["args"]["command"] = json!(&command);
    short_payload["timeout_secs"] = json!(1);
    origin
        .admit_dispatch(&first, edge, &first_payload)
        .await
        .unwrap();
    origin
        .admit_dispatch(&short, edge, &short_payload)
        .await
        .unwrap();

    let tcp = tokio::net::TcpSocket::new_v4().unwrap();
    tcp.set_recv_buffer_size(16 * 1024).unwrap();
    let (mut socket, _) = tokio_tungstenite::client_async(
        ws_request(addr, "test-edge-token"),
        tokio_tungstenite::MaybeTlsStream::Plain(tcp.connect(addr).await.unwrap()),
    )
    .await
    .unwrap();
    authenticate_test_edge(&mut socket, edge, "slow-head-host").await;
    let mut bytes = vec![0; 128 * 1024];
    tokio::time::timeout(
        Duration::from_secs(5),
        socket.get_mut().read_exact(&mut bytes),
    )
    .await
    .unwrap()
    .unwrap();

    let body = origin
        .wait_result(&short, Some(Duration::from_secs(8)))
        .await
        .unwrap()
        .expect("an expired suffix settles while the head frame is blocked");
    let receipt: astra_thin_client::ToolResultRequest = serde_json::from_str(&body).unwrap();
    assert_eq!(
        receipt.tool_result_fields.unwrap()["dispatch_fact"],
        "expired_before_send"
    );
    assert!(
        origin
            .wait_result(&first, Some(Duration::ZERO))
            .await
            .unwrap()
            .is_none()
    );
    tokio::time::timeout(
        Duration::from_secs(3),
        socket.get_mut().read_exact(&mut bytes),
    )
    .await
    .unwrap()
    .unwrap();
    server.abort();
}

#[tokio::test]
#[ignore = "requires isolated MatrixOne: ASTRA_TEST_DB_IT=1 and MATRIXONE_* settings"]
async fn matrixone_cross_server_handoff_blocks_new_work_on_open_predecessor() {
    use astra_services::multi_agent::{
        DatabaseEdgeDispatchService, DatabaseEdgeRegistryService, EdgeRegistryService,
    };

    assert_eq!(std::env::var("ASTRA_TEST_DB_IT").as_deref(), Ok("1"));
    let settings = astra_core::MatrixOneSettings::from_env();
    astra_services::storage::ensure_core_schema(&settings, "mysql")
        .await
        .unwrap();
    let pool_a = astra_core::SharedPool::new(&settings).await.unwrap();
    let pool_b = astra_core::SharedPool::new(&settings).await.unwrap();
    let service_a = Arc::new(DatabaseEdgeDispatchService::from_shared(&pool_a));
    let service_b = Arc::new(DatabaseEdgeDispatchService::from_shared(&pool_b));
    let registry_a = Arc::new(DatabaseEdgeRegistryService::from_shared(&pool_a));
    let (addr_a, state_a, server_a) =
        spawn_test_server_with_services(Some(service_a.clone()), Some(registry_a.clone()), None)
            .await;
    let (addr_b, _, server_b) = spawn_test_server_with_services(
        Some(service_b.clone()),
        Some(Arc::new(DatabaseEdgeRegistryService::from_shared(&pool_b))),
        None,
    )
    .await;
    let edge = format!("edge-handoff-{}", uuid::Uuid::new_v4());
    let seed = uuid::Uuid::new_v4().as_u128() as usize;
    let (prior, payload) = test_relay_request(seed);
    let mut predecessor = ws_auth(addr_a, &edge, "host-a").await;
    service_a
        .admit_dispatch(&prior, &edge, &parse_dispatch_payload(&payload))
        .await
        .unwrap();
    let prior_request = next_edge_message(&mut predecessor).await;
    assert_eq!(prior_request["request_id"], prior.request_id);
    let predecessor_id = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(record) = registry_a
                .find_by_user_and_agent(&prior.user_id, &edge)
                .await
                .unwrap()
            {
                break record.edge_id;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the predecessor publishes its lease before the next registration");
    let mut predecessor_wake = service_a
        .subscribe_pending_wakeup(&prior.user_id, &edge, Some(&predecessor_id))
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(
        Duration::from_secs(3),
        predecessor_wake.wait_for(|wake| !wake.may_have_work()),
    )
    .await
    .expect("observer confirms that the predecessor drained its first request")
    .unwrap();

    // The successor can finish auth but cannot race the predecessor for the
    // first claim while its claim budget is held here.
    let claim = &service_b.pending_limits().unwrap().claim;
    let budget = claim
        .acquire_many(claim.available_permits() as u32)
        .await
        .unwrap();
    let mut successor = ws_auth(addr_b, &edge, "host-b").await;
    assert!(
        state_a
            .edge_connection_pool
            .has_connected_edge(&prior.user_id)
    );
    let successor_id = registry_a
        .current_edge_id(&prior.user_id, &edge)
        .await
        .unwrap()
        .unwrap();
    assert_ne!(successor_id, predecessor_id);
    let (next, payload) = test_relay_request(seed.wrapping_add(1));
    service_a
        .admit_dispatch_with_wake_target(
            &next,
            &edge,
            &parse_dispatch_payload(&payload),
            Some(&successor_id),
        )
        .await
        .unwrap();
    tokio::select! {
        frame = predecessor.next() => panic!("predecessor received a frame: {frame:?}"),
        wake = predecessor_wake.wait_for(|wake| wake.may_have_work()) => {
            panic!("the predecessor's Server woke the obsolete socket: {wake:?}")
        }
        _ = tokio::time::sleep(Duration::from_secs(2)) => {}
    }
    drop(budget);
    assert_eq!(
        next_edge_message(&mut successor).await["request_id"],
        next.request_id
    );

    predecessor
        .send(Message::Text(
            json!({
                "type": "edge_tool_result",
                "request_id": prior_request["request_id"],
                "identity": prior_request["identity"],
                "delivery_generation": prior_request["delivery_generation"],
                "output": "finished on the original connection",
                "is_error": false,
                "duration_ms": 1,
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let ack = next_edge_message(&mut predecessor).await;
    assert_eq!(ack["type"], "edge_tool_result_ack");
    assert_eq!(ack["request_id"], prior.request_id);

    server_a.abort();
    server_b.abort();
    sqlx::query("DELETE FROM edge_pending_dispatch WHERE user_id = ? AND edge_agent_id = ?")
        .bind(&prior.user_id)
        .bind(&edge)
        .execute(pool_a.get())
        .await
        .unwrap();
    sqlx::query("DELETE FROM edge_agent_registry WHERE user_id = ? AND edge_agent_id = ?")
        .bind(&prior.user_id)
        .bind(&edge)
        .execute(pool_a.get())
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "requires isolated MatrixOne: ASTRA_TEST_DB_IT=1 and MATRIXONE_* settings"]
async fn matrixone_expired_runner_replays_the_durable_tool_outcome() {
    use astra_services::multi_agent::{
        DatabaseEdgeDispatchService, DatabaseEdgeRegistryService, EdgeRegistryService,
    };

    assert_eq!(std::env::var("ASTRA_TEST_DB_IT").as_deref(), Ok("1"));
    let settings = astra_core::MatrixOneSettings::from_env();
    astra_services::storage::ensure_core_schema(&settings, "mysql")
        .await
        .unwrap();
    let db = astra_core::SharedPool::new(&settings).await.unwrap();
    let registry = Arc::new(DatabaseEdgeRegistryService::from_shared(&db));
    let relay = Arc::new(DatabaseEdgeDispatchService::from_shared(&db));
    let (addr, _, server) =
        spawn_test_server_with_services(Some(relay), Some(registry.clone()), None).await;
    let edge = format!("edge-outcome-{}", uuid::Uuid::new_v4());
    let user = "test-user-1";
    let mut runner = ws_auth(addr, &edge, "outcome-host").await;
    tokio::time::timeout(Duration::from_secs(3), async {
        while registry
            .find_by_user_and_agent(user, &edge)
            .await
            .unwrap()
            .is_none()
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();

    let origin = ToolExecutionService::builder()
        .edge_dispatch_service(Arc::new(DatabaseEdgeDispatchService::from_shared(&db)))
        .edge_registry_service(registry)
        .build();
    let mut completed = edge_call_request(&edge, "outcome-host", ToolPolicySnapshot::default());
    completed.run_id = format!("run-{edge}");
    let submit = |request| {
        let origin = origin.clone();
        tokio::spawn(async move { origin.execute(request, &NoLocalExecution).await })
    };
    let first = submit(completed.clone());
    let frame = next_edge_message(&mut runner).await;
    assert_eq!(frame["type"], "edge_tool_request");
    runner
        .send(Message::Text(
            json!({
                "type": "edge_tool_result",
                "request_id": frame["request_id"],
                "identity": frame["identity"],
                "delivery_generation": frame["delivery_generation"],
                "output": "recorded success",
                "is_error": false,
                "duration_ms": 1,
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    assert_eq!(
        next_edge_message(&mut runner).await["type"],
        "edge_tool_result_ack"
    );
    assert_eq!(first.await.unwrap().output, "recorded success");

    let mut claimed = completed.clone();
    claimed.tool_call_id = "claimed".into();
    let in_flight = submit(claimed.clone());
    assert_eq!(
        next_edge_message(&mut runner).await["type"],
        "edge_tool_request"
    );
    sqlx::query(
        "UPDATE edge_agent_registry SET last_heartbeat_at = DATE_SUB(NOW(6), INTERVAL 91 SECOND) \
         WHERE user_id = ? AND edge_agent_id = ?",
    )
    .bind(user)
    .bind(&edge)
    .execute(db.get())
    .await
    .unwrap();

    let replay = origin.execute(completed, &NoLocalExecution).await;
    assert!(!replay.is_error, "{replay:?}");
    assert_eq!(replay.output, "recorded success");
    let uncertain = origin.execute(claimed.clone(), &NoLocalExecution).await;
    let fields = uncertain.metadata.unwrap();
    assert_eq!(fields["outcome_certainty"], "unknown");
    assert!(fields.get("execution_started").is_none());
    claimed.tool_call_id = "never-admitted".into();
    let unavailable = origin.execute(claimed, &NoLocalExecution).await;
    let fields = unavailable.metadata.unwrap();
    assert_eq!(fields["error_kind"], "transport_unavailable");
    assert_eq!(fields["execution_started"], false);

    in_flight.abort();
    server.abort();
    sqlx::query("DELETE FROM edge_pending_dispatch WHERE user_id = ? AND edge_agent_id = ?")
        .bind(user)
        .bind(&edge)
        .execute(db.get())
        .await
        .unwrap();
    sqlx::query("DELETE FROM edge_agent_registry WHERE user_id = ? AND edge_agent_id = ?")
        .bind(user)
        .bind(&edge)
        .execute(db.get())
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "requires isolated MatrixOne: ASTRA_TEST_DB_IT=1 and MATRIXONE_* settings"]
async fn matrixone_cross_server_relay_delivers_and_acknowledges() {
    assert_eq!(std::env::var("ASTRA_TEST_DB_IT").as_deref(), Ok("1"));
    let settings = astra_core::MatrixOneSettings::from_env();
    astra_services::storage::ensure_core_schema(&settings, "mysql")
        .await
        .expect("bootstrap isolated database");
    let pool_a = astra_core::SharedPool::new(&settings).await.unwrap();
    let pool_b = astra_core::SharedPool::new(&settings).await.unwrap();
    let service_a =
        Arc::new(astra_services::multi_agent::DatabaseEdgeDispatchService::from_shared(&pool_a));
    let service_b =
        Arc::new(astra_services::multi_agent::DatabaseEdgeDispatchService::from_shared(&pool_b));
    let (_addr_a, _state_a, server_a) =
        spawn_test_server_with_dispatch(Some(service_a.clone())).await;
    let (addr_b, _state_b, server_b) = spawn_test_server_with_dispatch(Some(service_b)).await;

    let edge = "edge-matrixone-cross-server";
    let seed = uuid::Uuid::new_v4().as_u128() as usize;
    let mut identities = Vec::new();
    let mut expected_first_payload = serde_json::Value::Null;
    for offset in 0..51 {
        let (identity, payload) = test_relay_request(seed.wrapping_add(offset));
        let mut payload = parse_dispatch_payload(&payload);
        if offset == 0 {
            payload["args"]["fraction"] = json!(51.248178375505404_f64);
            payload["args"]["large"] = json!(8.949943645992772e17_f64);
            payload["args"]["negative_zero"] = json!(-0.0_f64);
            expected_first_payload = payload.clone();
        }
        service_a
            .admit_dispatch(&identity, edge, &payload)
            .await
            .unwrap();
        identities.push(identity);
    }
    let mut socket = ws_auth(addr_b, edge, "matrixone-host").await;
    let mut other = ws_auth(addr_b, "edge-matrixone-other", "other-host").await;
    let identity = &identities[0];
    let mut expected: std::collections::HashSet<_> = identities
        .iter()
        .map(|identity| identity.request_id.clone())
        .collect();
    let mut first_request = None;
    tokio::time::timeout(Duration::from_secs(15), async {
        while !expected.is_empty() {
            let frame = socket.next().await.unwrap().unwrap().into_text().unwrap();
            let request: serde_json::Value = serde_json::from_str(&frame).unwrap();
            assert_eq!(request["type"], "edge_tool_request");
            let request_id = request["request_id"].as_str().unwrap();
            assert!(
                expected.remove(request_id),
                "unexpected or duplicate dispatch"
            );
            if request_id == identity.request_id {
                first_request = Some(request);
            }
        }
    })
    .await
    .expect("other Server must drain durable backlog beyond one claim batch");
    let request = first_request.unwrap();
    assert_relay_delivery_payload(&request, &expected_first_payload);
    // The Edge may complete after its original socket disappears. Replay the
    // result on a replacement connection, including a lost-ACK retry.
    drop(socket);
    let mut socket = ws_auth(addr_b, edge, "matrixone-host").await;
    let result_frame = json!({
        "type": "edge_tool_result",
        "request_id": request["request_id"],
        "identity": request["identity"],
        "delivery_generation": request["delivery_generation"],
        "output": "test result",
        "is_error": false,
        "duration_ms": 1
    });
    for _ in 0..2 {
        socket
            .send(Message::Text(result_frame.to_string().into()))
            .await
            .unwrap();
        let ack = tokio::time::timeout(std::time::Duration::from_secs(10), socket.next())
            .await
            .expect("result must be persisted before acknowledgment")
            .unwrap()
            .unwrap()
            .into_text()
            .unwrap();
        let ack: serde_json::Value = serde_json::from_str(&ack).unwrap();
        assert_eq!(ack["type"], "edge_tool_result_ack");
    }
    let result = service_a
        .wait_result(identity, Some(std::time::Duration::from_secs(10)))
        .await
        .unwrap()
        .expect("originating Server must observe the durable result");
    assert!(result.contains("test result"));
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(300), socket.next())
            .await
            .is_err()
    );
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(300), other.next())
            .await
            .is_err()
    );

    // Simulate losing the final ACK and returning after the terminal row aged out.
    drop(socket);
    sqlx::query(
        "UPDATE edge_pending_dispatch SET completed_at = DATE_SUB(NOW(6), INTERVAL 2 DAY) \
         WHERE user_id = ? AND session_id = ? AND run_id = ? AND turn_chain_id = ? AND request_id = ?",
    )
    .bind(&identity.user_id)
    .bind(&identity.session_id)
    .bind(&identity.run_id)
    .bind(&identity.turn_chain_id)
    .bind(&identity.request_id)
    .execute(pool_a.get())
    .await
    .unwrap();
    service_a
        .cleanup_stale(Duration::from_secs(86_400))
        .await
        .unwrap();
    let mut socket = ws_auth(addr_b, edge, "matrixone-host").await;
    socket
        .send(Message::Text(result_frame.to_string().into()))
        .await
        .unwrap();
    let frame = tokio::time::timeout(Duration::from_secs(5), socket.next())
        .await
        .expect("replay after retention must release the Edge journal entry")
        .unwrap()
        .unwrap();
    let retired = parse_dispatch_payload(frame.to_text().unwrap());
    assert_eq!(retired["type"], "edge_tool_result_retired");
    assert_eq!(retired["request_id"], result_frame["request_id"]);
    assert_eq!(
        retired["delivery_generation"],
        result_frame["delivery_generation"]
    );

    let mut cleanup = sqlx::QueryBuilder::<sqlx::MySql>::new(
        "DELETE FROM edge_pending_dispatch WHERE user_id = ",
    );
    cleanup
        .push_bind(&identity.user_id)
        .push(" AND session_id = ")
        .push_bind(&identity.session_id)
        .push(" AND run_id = ")
        .push_bind(&identity.run_id)
        .push(" AND turn_chain_id = ")
        .push_bind(&identity.turn_chain_id)
        .push(" AND request_id IN (");
    let mut requests = cleanup.separated(", ");
    for identity in &identities {
        requests.push_bind(&identity.request_id);
    }
    cleanup
        .push(")")
        .build()
        .execute(pool_a.get())
        .await
        .unwrap();

    drop(socket);
    drop(other);
    server_a.abort();
    server_b.abort();
}

#[tokio::test]
async fn edge_ws_tool_request_roundtrip() {
    let dispatch = Arc::new(TestEdgeDispatch::default());
    let (addr, state, server) = spawn_test_server_with_dispatch(Some(dispatch.clone())).await;

    let ws = ws_auth(addr, "edge-tool", "tool-host").await;
    let (mut write, mut read) = ws.split();

    // Spawn a task that sends a tool request through the pool and awaits the result
    let tool_task = spawn_admitted_pool_invocation(
        &state,
        &dispatch,
        "edge-tool",
        "bash",
        json!({"command": "echo hello"}),
        "roundtrip-call",
    )
    .await;

    // Edge should receive a tool_request via WS
    let tool_req = read.next().await.unwrap().unwrap();
    let req_json: serde_json::Value = serde_json::from_str(&tool_req.into_text().unwrap()).unwrap();
    assert_eq!(req_json["type"], "edge_tool_request");
    assert_eq!(req_json["tool"], "bash");
    let request_id = req_json["request_id"].as_str().unwrap().to_string();

    // Edge sends back the result
    let result_msg = json!({
        "type": "edge_tool_result",
        "request_id": request_id.clone(),
        "identity": req_json["identity"].clone(),
        "delivery_generation": req_json["delivery_generation"].clone(),
        "output": "hello\n",
        "is_error": false,
        "duration_ms": 42
    });
    write
        .send(Message::Text(result_msg.to_string().into()))
        .await
        .unwrap();

    // The pool task should resolve with the result
    let result = tool_task.await.unwrap();
    let result = result.expect("tool result should arrive");
    assert_eq!(result.output, "hello\n");
    assert!(!result.is_error);
    assert_eq!(result.duration_ms, Some(42));
    let ack = read.next().await.unwrap().unwrap();
    let ack: serde_json::Value = serde_json::from_str(&ack.into_text().unwrap()).unwrap();
    assert_eq!(ack["type"], "edge_tool_result_ack");
    assert_eq!(ack["request_id"], request_id);

    write.close().await.ok();
    server.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn cancellation_skips_unattempted_work_and_follows_forwarded_work() {
    use std::{future::Future, task::Poll};
    let dispatch = Arc::new(TestEdgeDispatch::default());
    let (addr, state, server) = spawn_test_server_with_dispatch(Some(dispatch.clone())).await;
    let mut socket = ws_auth(addr, "edge-order", "tool-host").await;
    let identity = astra_turn_types::ToolInvocationIdentity::new(
        "test-user-1",
        "direct-session",
        "direct-run",
        "direct-turn",
        "queued-cancel",
    )
    .unwrap();
    let durable_identity = EdgeDispatchIdentity::new(
        &identity.user_id,
        &identity.session_id,
        &identity.run_id,
        &identity.turn_chain_id,
        identity.storage_key(),
    );
    assert_eq!(
        dispatch
            .admit_and_claim_direct_dispatch(&durable_identity, "edge-order", &json!({}))
            .await
            .unwrap(),
        astra_services::multi_agent::EdgeDirectDispatchAdmission::Claimed
    );
    let arguments = json!({"command":"echo pending"});
    let mut invocation = Box::pin(
        state
            .edge_connection_pool
            .execute_durably_admitted_invocation_with_cancel(
                &identity,
                "edge-order",
                "bash",
                &arguments,
                None,
            ),
    );
    // Poll queue admission without yielding to the socket forwarder, then
    // cancel its owner. Both request and cancellation are ready together.
    std::future::poll_fn(|cx| {
        assert!(invocation.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    drop(invocation);
    socket
        .send(Message::Text(
            json!({"type":"edge_ping"}).to_string().into(),
        ))
        .await
        .unwrap();
    let frame = tokio::time::timeout(Duration::from_secs(2), socket.next())
        .await
        .expect("the writer must drain the cancelled request")
        .unwrap()
        .unwrap()
        .into_text()
        .unwrap();
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&frame).unwrap()["type"],
        "edge_pong"
    );

    let forwarded = astra_turn_types::ToolInvocationIdentity::new(
        "test-user-1",
        "direct-session",
        "direct-run",
        "direct-turn",
        "forwarded-cancel",
    )
    .unwrap();
    let forwarded_durable = EdgeDispatchIdentity::new(
        &forwarded.user_id,
        &forwarded.session_id,
        &forwarded.run_id,
        &forwarded.turn_chain_id,
        forwarded.storage_key(),
    );
    dispatch
        .admit_and_claim_direct_dispatch(&forwarded_durable, "edge-order", &json!({}))
        .await
        .unwrap();
    let mut invocation = Box::pin(
        state
            .edge_connection_pool
            .execute_durably_admitted_invocation_with_cancel(
                &forwarded,
                "edge-order",
                "bash",
                &arguments,
                None,
            ),
    );
    std::future::poll_fn(|cx| {
        assert!(invocation.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    let request: serde_json::Value = serde_json::from_str(
        &tokio::time::timeout(Duration::from_secs(2), socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .into_text()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(request["type"], "edge_tool_request");
    drop(invocation);
    let cancel: serde_json::Value = serde_json::from_str(
        &tokio::time::timeout(Duration::from_secs(2), socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .into_text()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(cancel["type"], "edge_tool_cancel");
    assert_eq!(request["request_id"], cancel["request_id"]);
    assert_eq!(
        request["delivery_generation"],
        cancel["delivery_generation"]
    );
    socket.close(None).await.unwrap();
    server.abort();
}

async fn queued_direct_request_does_not_outlive_writer(replace: bool) {
    use std::{future::Future, task::Poll};
    let dispatch = Arc::new(TestEdgeDispatch::default());
    let (addr, state, server) = spawn_test_server_with_dispatch(Some(dispatch.clone())).await;
    let edge = "edge-busy-writer-cancel";
    let mut socket = ws_auth(addr, edge, "busy-host").await;
    let (relay, payload) = test_relay_request(4002);
    let mut payload: serde_json::Value = serde_json::from_str(&payload).unwrap();
    payload["args"]["command"] = "x".repeat(12 * 1024 * 1024).into();
    dispatch
        .admit_dispatch(
            &relay,
            edge,
            &parse_dispatch_payload(&serde_json::to_string(&payload).unwrap()),
        )
        .await
        .unwrap();
    dispatch.wake("test-user-1", edge);
    let tokio_tungstenite::MaybeTlsStream::Plain(connection) = socket.get_ref() else {
        panic!("test uses a local plaintext WebSocket");
    };
    tokio::time::timeout(Duration::from_secs(2), connection.readable())
        .await
        .unwrap()
        .unwrap();
    let identity = astra_turn_types::ToolInvocationIdentity::new(
        "test-user-1",
        "direct-session",
        "direct-run",
        "direct-turn",
        "busy-cancel",
    )
    .unwrap();
    let durable = EdgeDispatchIdentity::new(
        &identity.user_id,
        &identity.session_id,
        &identity.run_id,
        &identity.turn_chain_id,
        identity.storage_key(),
    );
    dispatch
        .admit_and_claim_direct_dispatch(&durable, edge, &json!({}))
        .await
        .unwrap();
    let args = json!({"command":"true"});
    let ceiling = astra_server_types::edge_ws_protocol::EdgeExecutionCeiling {
        workspace_root: "/home/test/project".into(),
        workspace_id: None,
        materialization_id: Some("materialization-test".into()),
        execution_binding_generation: 1,
        runtime_read_paths: Vec::new(),
        workspace_write_allowed: false,
        network_allowed: false,
    };
    let mut invocation = Some(Box::pin(
        state
            .edge_connection_pool
            .execute_durably_admitted_invocation_on_connection_with_cancel(
                astra_server_types::edge_connection_pool::DurablyAdmittedEdgeInvocation {
                    expected_connection: None,
                    approved_bash_write: None,
                    provider_stage_dispatch: None,
                    execution_ceiling: Some(&ceiling),
                    connection_user_id: "test-user-1",
                    identity: &identity,
                    edge_agent_id: edge,
                    tool: "bash",
                    args: &args,
                    runtime_process_authorization: None,
                    timeout_secs: None,
                    execution_deadline_unix_ms: None,
                    execution_timeout_ms: None,
                    command_timeout_cap_ms: None,
                    cancel_token: None,
                    traceparent: None,
                    tracestate: None,
                },
            ),
    ));
    std::future::poll_fn(|cx| {
        assert!(invocation.as_mut().unwrap().as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    tokio::task::yield_now().await;
    let mut replacement = if replace {
        Some(ws_auth(addr, edge, "replacement-host").await)
    } else {
        drop(invocation.take());
        None
    };
    let frame: serde_json::Value = serde_json::from_str(
        &tokio::time::timeout(Duration::from_secs(5), socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .into_text()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(frame["request_id"], relay.request_id);
    socket
        .send(Message::Text(
            json!({"type":"edge_ping"}).to_string().into(),
        ))
        .await
        .unwrap();
    let next: serde_json::Value = serde_json::from_str(
        &tokio::time::timeout(Duration::from_secs(2), socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .into_text()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        next["type"], "edge_pong",
        "the cancelled or superseded direct request must not be sent"
    );
    if let Some(socket) = &mut replacement {
        let result = tokio::time::timeout(Duration::from_secs(2), invocation.take().unwrap())
            .await
            .expect("unbudgeted caller must be notified when its queued request is not sent");
        assert!(matches!(
            result,
            Err(astra_server_types::edge_connection_pool::EdgeInvocationDeliveryError::NotSent(_))
        ));
        socket
            .send(Message::Text(
                json!({"type":"edge_ping"}).to_string().into(),
            ))
            .await
            .unwrap();
        let next: serde_json::Value = serde_json::from_str(
            &tokio::time::timeout(Duration::from_secs(2), socket.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .into_text()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(next["type"], "edge_pong", "must not replay direct work");
    }
    server.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn cancellation_while_relay_owns_writer_skips_direct_request() {
    queued_direct_request_does_not_outlive_writer(false).await;
}

#[tokio::test(flavor = "current_thread")]
async fn replacement_while_relay_owns_writer_skips_direct_request() {
    queued_direct_request_does_not_outlive_writer(true).await;
}

#[tokio::test(flavor = "current_thread")]
async fn replacement_after_first_relay_poll_settles_only_the_unsent_suffix() {
    let dispatch = Arc::new(TestEdgeDispatch::default());
    let (addr, _state, server) = spawn_test_server_with_dispatch(Some(dispatch.clone())).await;
    let edge = "edge-relay-replaced";
    let mut requests = [test_relay_request(4003), test_relay_request(4004)];
    requests.sort_unstable_by(|left, right| left.0.request_id.cmp(&right.0.request_id));
    let mut payload: serde_json::Value = serde_json::from_str(&requests[0].1).unwrap();
    payload["args"]["command"] = "x".repeat(12 * 1024 * 1024).into();
    requests[0].1 = serde_json::to_string(&payload).unwrap();
    for (identity, payload) in &requests {
        dispatch
            .admit_dispatch(identity, edge, &parse_dispatch_payload(payload))
            .await
            .unwrap();
    }
    let mut old = ws_auth(addr, edge, "old-host").await;
    dispatch.wake("test-user-1", edge);
    let tokio_tungstenite::MaybeTlsStream::Plain(connection) = old.get_ref() else {
        panic!("test uses a local plaintext WebSocket");
    };
    tokio::time::timeout(Duration::from_secs(2), connection.readable())
        .await
        .unwrap()
        .unwrap();
    let mut replacement = ws_auth(addr, edge, "replacement-host").await;
    let first: serde_json::Value = serde_json::from_str(
        &tokio::time::timeout(Duration::from_secs(5), old.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .into_text()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(first["request_id"], requests[0].0.request_id);
    dispatch
        .wait_for_status("test-user-1", &requests[0].0.request_id, "dispatched")
        .await;
    let unsent = dispatch
        .wait_for_status("test-user-1", &requests[1].0.request_id, "completed")
        .await;
    let receipt: astra_thin_client::ToolResultRequest =
        serde_json::from_str(unsent.result_json.as_ref().unwrap()).unwrap();
    assert_eq!(
        receipt.tool_result_fields.unwrap()["execution_fact"],
        "not_executed"
    );
    replacement
        .send(Message::Text(
            json!({"type":"edge_ping"}).to_string().into(),
        ))
        .await
        .unwrap();
    let next: serde_json::Value = serde_json::from_str(
        &tokio::time::timeout(Duration::from_secs(2), replacement.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .into_text()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(next["type"], "edge_pong", "must not replay unsent work");
    server.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn replacement_claims_new_work_without_polling_the_superseded_socket() {
    let dispatch = Arc::new(TestEdgeDispatch::default());
    let (addr, state, server) = spawn_test_server_with_dispatch(Some(dispatch.clone())).await;
    let edge = "edge-claim-replaced";
    let mut old = ws_auth(addr, edge, "old-host").await;
    let mut replacement = ws_auth(addr, edge, "replacement-host").await;
    tokio::time::timeout(Duration::from_secs(2), async {
        while !state
            .edge_connection_pool
            .get_all_user_edges("test-user-1")
            .iter()
            .any(|connection| connection.hostname.as_deref() == Some("replacement-host"))
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("replacement must be published before new work is admitted");
    let polls_before = dispatch.polls.load(Ordering::SeqCst);
    let (identity, payload) = test_relay_request(4005);
    dispatch
        .admit_dispatch(&identity, edge, &parse_dispatch_payload(&payload))
        .await
        .unwrap();
    let received: serde_json::Value = serde_json::from_str(
        &tokio::time::timeout(Duration::from_secs(2), replacement.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .into_text()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(received["request_id"], identity.request_id);
    let old_result = tokio::time::timeout(Duration::from_secs(2), old.next())
        .await
        .expect("the superseded relay must observe the wake and stop");
    assert!(!matches!(old_result, Some(Ok(Message::Text(_)))));
    assert_eq!(
        dispatch.polls.load(Ordering::SeqCst) - polls_before,
        1,
        "only the current socket may start a new claim after handoff"
    );
    server.abort();
}

#[tokio::test]
async fn workspace_attestation_stays_bound_to_the_selected_connection() {
    let dispatch = Arc::new(TestEdgeDispatch::default());
    let registry = Arc::new(CapacityTestRegistry::default());
    let (addr, state, server) =
        spawn_test_server_with_services(Some(dispatch.clone()), Some(registry), None).await;
    let edge = "edge-attestation-replaced";
    let user = "test-user-1";
    let wait_for_connection = async |host: &str| {
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if let Some(connection) = state
                    .edge_connection_pool
                    .find_user_edge_by_agent_and_workspace(user, edge, None)
                    .filter(|connection| connection.hostname.as_deref() == Some(host))
                {
                    break connection;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("edge connection was not published")
    };

    let _original = ws_auth(addr, edge, "original").await;
    let selected = wait_for_connection("original").await;
    let mut socket = ws_auth(addr, edge, "replacement").await;
    let replacement = wait_for_connection("replacement").await;
    assert_eq!(selected.registry_id, replacement.registry_id);
    assert_eq!(selected.materialization_id, replacement.materialization_id);
    assert_ne!(selected.connection_id, replacement.connection_id);

    for (index, connection) in [(4401, selected), (4402, replacement)] {
        let (identity, payload) = test_relay_request(index);
        let mut payload = parse_dispatch_payload(&payload);
        payload["args"]["__astra_attestation"] = json!({
            "edge_id": connection.connection_id,
            "materialization_id": connection.materialization_id,
        });
        dispatch
            .admit_dispatch(&identity, edge, &payload)
            .await
            .unwrap();
        if index == 4401 {
            let rejected = dispatch
                .wait_for_status(user, &identity.request_id, "completed")
                .await;
            let result = parse_dispatch_payload(&rejected.result_json.unwrap());
            assert_eq!(result["status"], "rejected");
            assert_eq!(result["tool_result_fields"]["side_effects_maybe"], false);
            assert!(
                result["output"]
                    .as_str()
                    .unwrap()
                    .contains("edge_attestation_connection_changed")
            );
        } else {
            let frame = tokio::time::timeout(Duration::from_secs(2), socket.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let delivered = parse_dispatch_payload(frame.to_text().unwrap());
            assert_eq!(delivered["request_id"], identity.request_id);
            assert_eq!(delivered["args"], json!({"command": "true"}));
        }
    }
    server.abort();
}

#[tokio::test]
async fn edge_ws_relay_strips_legacy_boundary_and_preserves_inflight_dispatch() {
    let dispatch = Arc::new(TestEdgeDispatch::default());
    let (addr, _state, server) = spawn_test_server_with_dispatch(Some(dispatch.clone())).await;

    let invocation_id = "dispatch-disconnect-1";
    let tool_identity = astra_turn_types::ToolInvocationIdentity::new(
        "test-user-1",
        "disconnect-session",
        "disconnect-run",
        "disconnect-chain",
        invocation_id,
    )
    .unwrap();
    let request_id = tool_identity.storage_key();
    let identity = EdgeDispatchIdentity::new(
        "test-user-1",
        "disconnect-session",
        "disconnect-run",
        "disconnect-chain",
        &request_id,
    );
    let payload = astra_server_types::edge_ws_protocol::EdgeServerMessage::ToolRequest {
        approved_bash_write: None,
        request_id: request_id.clone(),
        identity: Box::new(tool_identity),
        delivery_generation: 1,
        tool: "bash".to_string(),
        args: json!({"command": "sleep 30"}),
        execution_ceiling: None,
        runtime_process_authorization: None,
        runtime_process_authorization_required: false,
        timeout_secs: Some(30),
        execution_deadline_unix_ms: None,
        execution_timeout_ms: None,
        command_timeout_cap_ms: None,

        traceparent: None,
        tracestate: None,
    };
    dispatch
        .admit_dispatch(
            &identity,
            "edge-disconnect",
            &parse_dispatch_payload(&serde_json::to_string(&payload).expect("payload json")),
        )
        .await
        .expect("insert pending dispatch");

    let mut ws = ws_auth(addr, "edge-disconnect", "disconnect-host").await;
    dispatch.wake("test-user-1", "edge-disconnect");
    let tool_req = tokio::time::timeout(std::time::Duration::from_secs(3), ws.next())
        .await
        .expect("edge should receive dispatch before timeout")
        .expect("edge websocket should remain open")
        .expect("tool request frame");
    let req_json: serde_json::Value = serde_json::from_str(&tool_req.into_text().unwrap()).unwrap();
    assert_eq!(req_json["type"], "edge_tool_request");
    assert_eq!(req_json["request_id"], request_id);
    assert_eq!(req_json["tool"], "bash");

    drop(ws);

    let row = dispatch
        .wait_for_status("test-user-1", &request_id, "dispatched")
        .await;
    assert_eq!(row.status, "dispatched");

    server.abort();
}

#[tokio::test]
#[serial_test::serial(edge_result_retries)]
async fn edge_ws_retries_received_receipts_without_blocking_other_sessions() {
    retry_result_after_transient_storage_failure(false).await;
    retry_result_after_transient_storage_failure(true).await;
}

async fn retry_result_after_transient_storage_failure(direct: bool) {
    let result_connection = (!direct).then(|| {
        Arc::new(ResultConnection {
            permit: tokio::sync::Semaphore::new(1),
            waiting: Notify::new(),
        })
    });
    let dispatch = Arc::new(TestEdgeDispatch {
        result_connection: result_connection.clone(),
        ..Default::default()
    });
    let (addr, state, server) = spawn_test_server_with_dispatch(Some(dispatch.clone())).await;
    let edge = "edge-replay";
    let user = "test-user-1";
    let mut socket = ws_auth(addr, edge, "replay-host").await;
    let caller = if direct {
        Some(start_direct_edge_call(&state, dispatch.clone(), edge, "replay-host").await)
    } else {
        let (identity, payload) = test_relay_request(77);
        dispatch
            .admit_dispatch(&identity, edge, &parse_dispatch_payload(&payload))
            .await
            .unwrap();
        None
    };
    let frame = tokio::time::timeout(Duration::from_secs(3), socket.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let delivered: serde_json::Value = serde_json::from_str(&frame.into_text().unwrap()).unwrap();
    assert_eq!(delivered["type"], "edge_tool_request");
    let identity: astra_turn_types::ToolInvocationIdentity =
        serde_json::from_value(delivered["identity"].clone()).unwrap();
    let request_id = identity.storage_key();
    let dispatch_identity = EdgeDispatchIdentity::new(
        user,
        &identity.session_id,
        &identity.run_id,
        &identity.turn_chain_id,
        &request_id,
    );
    let result = json!({
        "type": "edge_tool_result",
        "request_id": request_id,
        "identity": identity,
        "delivery_generation": delivered["delivery_generation"],
        "output": "Edge admission temporarily saturated",
        "is_error": true,
        "duration_ms": 0,
        "tool_result_fields": {"outcome_certainty": "not_dispatched", "retryable": true}
    });
    let (other_identity, other_payload) = test_relay_request_in_session(78, "unrelated-session");
    dispatch
        .admit_dispatch(
            &other_identity,
            edge,
            &parse_dispatch_payload(&other_payload),
        )
        .await
        .unwrap();
    let other_frame = tokio::time::timeout(Duration::from_secs(3), socket.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let other = parse_dispatch_payload(other_frame.to_text().unwrap());
    assert_eq!(other["type"], "edge_tool_request");
    assert_eq!(other["request_id"], other_identity.request_id);

    let retry_hold = if direct {
        // Prove another session can finish while the retry is waiting for SQL.
        Some(
            dispatch
                .limits
                .settlement
                .acquire_many(dispatch.limits.settlement.available_permits() as u32)
                .await
                .unwrap(),
        )
    } else {
        // Prove the retry continues after the reader waits on the same pool.
        dispatch.block_result.store(true, Ordering::SeqCst);
        None
    };
    dispatch.fail_result_writes.store(1, Ordering::SeqCst);
    socket
        .send(Message::Text(result.to_string().into()))
        .await
        .unwrap();
    if !direct {
        tokio::time::timeout(Duration::from_secs(2), dispatch.result_started.notified())
            .await
            .unwrap();
    }
    let other_result = json!({
        "type": "edge_tool_result",
        "request_id": other["request_id"],
        "identity": other["identity"],
        "delivery_generation": other["delivery_generation"],
        "output": "unrelated-completion",
        "is_error": false,
        "duration_ms": 1
    });
    socket
        .send(Message::Text(other_result.to_string().into()))
        .await
        .unwrap();
    async fn next_ack(
        socket: &mut WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>,
    ) -> serde_json::Value {
        let frame = tokio::time::timeout(Duration::from_secs(2), socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let ack = parse_dispatch_payload(frame.to_text().unwrap());
        assert_eq!(ack["type"], "edge_tool_result_ack");
        ack
    }
    if let Some(connection) = result_connection {
        tokio::time::timeout(Duration::from_secs(2), connection.waiting.notified())
            .await
            .unwrap();
        dispatch.continue_result.notify_one();
    } else {
        assert_eq!(
            next_ack(&mut socket).await["request_id"],
            other_identity.request_id
        );
        assert_eq!(
            dispatch.rows.lock().unwrap()[&dispatch_identity].status,
            "dispatched"
        );
        // Block another write, then let the earlier retry commit. The
        // original caller must receive the receipt independently.
        dispatch.block_result.store(true, Ordering::SeqCst);
        socket
            .send(Message::Text(other_result.to_string().into()))
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(2), dispatch.result_started.notified())
            .await
            .unwrap();
        drop(retry_hold);
        assert_direct_rejection(caller.unwrap()).await;
        dispatch.continue_result.notify_one();
    }
    let first = next_ack(&mut socket).await;
    let second = next_ack(&mut socket).await;
    let ack = if first["request_id"] == other_identity.request_id {
        second
    } else {
        assert_eq!(second["request_id"], other_identity.request_id);
        first
    };
    // The peer has sent each receipt once.
    assert_eq!(ack["request_id"], request_id);
    assert_eq!(ack["delivery_generation"], result["delivery_generation"]);

    socket
        .send(Message::Text(result.to_string().into()))
        .await
        .unwrap();
    assert_eq!(next_ack(&mut socket).await["request_id"], request_id);
    let mut divergent = result;
    divergent["output"] = "conflicting result".into();
    socket
        .send(Message::Text(divergent.to_string().into()))
        .await
        .unwrap();
    socket
        .send(Message::Text(
            json!({"type":"edge_ping"}).to_string().into(),
        ))
        .await
        .unwrap();
    let frame = tokio::time::timeout(Duration::from_secs(2), socket.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        parse_dispatch_payload(frame.to_text().unwrap())["type"],
        "edge_pong"
    );
    let row = dispatch
        .wait_for_status(user, &request_id, "completed")
        .await;
    let receipt = parse_dispatch_payload(&row.result_json.unwrap());
    assert_eq!(
        receipt["tool_result_fields"]["outcome_certainty"],
        "not_dispatched"
    );
    assert_eq!(receipt["tool_result_fields"]["retryable"], true);
    server.abort();
}

async fn start_direct_edge_call(
    state: &AppState,
    dispatch: Arc<TestEdgeDispatch>,
    edge: &str,
    hostname: &str,
) -> tokio::task::JoinHandle<astra_tools::ToolResult> {
    start_direct_edge_call_with_policy(
        state,
        dispatch,
        edge,
        hostname,
        ToolPolicySnapshot::default(),
    )
    .await
}

#[tokio::test]
async fn direct_edge_cancellation_after_delivery_retains_uncertainty_and_reason() {
    let dispatch = Arc::new(TestEdgeDispatch::default());
    let (addr, state, server) = spawn_test_server_with_dispatch(Some(dispatch.clone())).await;
    let edge = "edge-cancel-after-delivery";
    let hostname = "cancel-after-delivery";
    let mut socket = ws_auth(addr, edge, hostname).await;
    tokio::time::timeout(Duration::from_secs(2), async {
        while !state.edge_connection_pool.has_connected_edge("test-user-1") {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    let service = ToolExecutionService::builder()
        .edge_connection_pool(state.edge_connection_pool.clone())
        .edge_dispatch_service(dispatch)
        .build();
    let request = edge_call_request(edge, hostname, ToolPolicySnapshot::default());
    let token = Arc::new(tokio_util::sync::CancellationToken::new());
    let caller = tokio::spawn({
        let token = token.clone();
        async move {
            service
                .execute_with_cancel(request, &NoLocalExecution, Some(token))
                .await
        }
    });
    assert_eq!(
        next_edge_message(&mut socket).await["type"],
        "edge_tool_request"
    );
    token.cancel();
    let result = tokio::time::timeout(Duration::from_secs(2), caller)
        .await
        .unwrap()
        .unwrap();
    assert!(result.is_error, "{result:?}");
    let output = parse_dispatch_payload(&result.output);
    assert_eq!(output["status"], "cancelled");
    assert_eq!(output.get("executed"), Some(&serde_json::Value::Null));
    assert_eq!(output["side_effects_maybe"], false);
    let fields = result.metadata.unwrap();
    assert_eq!(fields["error_kind"], "cancelled");
    assert_eq!(fields["execution_fact"], "unknown");
    assert_eq!(fields["side_effects_maybe"], false);
    assert_eq!(fields["retryable"], false);
    assert!(fields.get("execution_started").is_none());
    server.abort();
}

async fn start_direct_edge_call_with_policy(
    state: &AppState,
    dispatch: Arc<TestEdgeDispatch>,
    edge: &str,
    hostname: &str,
    policy: ToolPolicySnapshot,
) -> tokio::task::JoinHandle<astra_tools::ToolResult> {
    let user = "test-user-1";
    tokio::time::timeout(Duration::from_secs(2), async {
        while state
            .edge_connection_pool
            .find_user_edge_by_agent_and_workspace(user, edge, None)
            .is_none()
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let service = ToolExecutionService::builder()
        .edge_connection_pool(state.edge_connection_pool.clone())
        .edge_dispatch_service(dispatch)
        .build();
    let request = edge_call_request(edge, hostname, policy);
    tokio::spawn(async move { service.execute(request, &NoLocalExecution).await })
}

struct NoLocalExecution;

#[async_trait]
impl ServerLocalToolTransport for NoLocalExecution {
    async fn execute_server_local_tool(
        &self,
        _: &ToolExecutionRequest,
        _: Option<&tokio_util::sync::CancellationToken>,
    ) -> astra_tools::ToolResult {
        panic!("Edge work must never run locally");
    }
}

fn edge_call_request(
    edge: &str,
    hostname: &str,
    policy: ToolPolicySnapshot,
) -> ToolExecutionRequest {
    ToolExecutionRequest {
        user_id: "test-user-1".into(),
        run_id: "replay-run".into(),
        session_id: "replay-session".into(),
        turn_chain_id: "replay-chain".into(),
        tool_call_id: "replay-call".into(),
        tool_name: "bash".into(),
        args: json!({"command":"true","timeout":30}),
        workspace: WorkspaceBinding::edge_workspace(
            hostname,
            "/home/test/project",
            WorkspaceAuthority::ReadWrite,
        ),
        workspace_record: None,
        executor: ExecutorBinding::edge_agent(
            edge,
            hostname,
            ToolTransportKind::EdgeWs,
            ExecutorStatus::Online,
        ),
        runtime: None,
        runtime_process_authorization: None,
        runtime_process_authorization_required: false,
        runtime_edge_dispatch_authorization: None,
        runtime_edge_dispatch_authorization_required: false,
        provider_stage_dispatch: None,
        selected_offer: None,
        policy,
    }
}

// All these tests share the production process-wide retry permits.
type ResultSocket = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

async fn next_edge_message(socket: &mut ResultSocket) -> serde_json::Value {
    let frame = tokio::time::timeout(Duration::from_secs(3), socket.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    parse_dispatch_payload(frame.to_text().unwrap())
}

async fn ping_edge(socket: &mut ResultSocket) {
    socket
        .send(Message::Text(r#"{"type":"edge_ping"}"#.into()))
        .await
        .unwrap();
    assert_eq!(next_edge_message(socket).await["type"], "edge_pong");
}

async fn send_admission_rejection(socket: &mut ResultSocket, request: &serde_json::Value) {
    assert_eq!(request["type"], "edge_tool_request");
    let rejection = json!({
        "type": "edge_tool_result",
        "request_id": request["request_id"],
        "identity": request["identity"],
        "delivery_generation": request["delivery_generation"],
        "output": "Edge admission temporarily saturated",
        "is_error": true,
        "tool_result_fields": {
            "outcome_certainty": "not_dispatched",
            "retryable": true,
            "error_kind": "edge_admission_capacity"
        }
    });
    socket
        .send(Message::Text(rejection.to_string().into()))
        .await
        .unwrap();
}

async fn assert_direct_rejection(caller: tokio::task::JoinHandle<astra_tools::ToolResult>) {
    let result = tokio::time::timeout(Duration::from_secs(3), caller)
        .await
        .expect("the original direct caller must receive the retained rejection")
        .unwrap();
    assert!(result.is_error);
    assert_eq!(result.output, "Edge admission temporarily saturated");
    let fields = result.metadata.unwrap();
    assert_eq!(fields["outcome_certainty"], "not_dispatched");
    assert_eq!(fields["retryable"], true);
}

async fn send_relay_results(
    dispatch: &TestEdgeDispatch,
    socket: &mut ResultSocket,
    edge: &str,
    indices: std::ops::Range<usize>,
    rejection: bool,
) -> Vec<EdgeDispatchIdentity> {
    let mut identities = Vec::new();
    for index in indices {
        let (identity, request) =
            test_relay_request_in_session(index, &format!("retry-session-{index}"));
        dispatch
            .admit_dispatch(&identity, edge, &parse_dispatch_payload(&request))
            .await
            .unwrap();
        identities.push(identity);
    }
    for _ in &identities {
        let request = next_edge_message(socket).await;
        if rejection {
            send_admission_rejection(socket, &request).await;
            continue;
        }
        assert_eq!(request["type"], "edge_tool_request");
        let receipt = json!({
            "type": "edge_tool_result",
            "request_id": request["request_id"],
            "identity": request["identity"],
            "delivery_generation": request["delivery_generation"],
            "output": "tool completed",
            "is_error": false
        });
        socket
            .send(Message::Text(receipt.to_string().into()))
            .await
            .unwrap();
    }
    identities
}

async fn wait_for_result_faults(dispatch: &TestEdgeDispatch) {
    tokio::time::timeout(Duration::from_secs(3), async {
        while dispatch.fail_result_writes.load(Ordering::SeqCst) != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
#[serial_test::serial(edge_result_retries)]
async fn edge_ws_keeps_reading_at_its_result_retry_limit() {
    let dispatch = Arc::new(TestEdgeDispatch::default());
    let (addr, state, server) = spawn_test_server_with_dispatch(Some(dispatch.clone())).await;
    let edge = "edge-socket-retry-limit";
    let hold = dispatch
        .limits
        .settlement
        .acquire_many(dispatch.limits.settlement.available_permits() as u32)
        .await
        .unwrap();
    let mut socket = ws_auth(addr, edge, "retry-host").await;

    dispatch.fail_result_writes.store(8, Ordering::SeqCst);
    let retrying = send_relay_results(&dispatch, &mut socket, edge, 5000..5008, false).await;
    wait_for_result_faults(&dispatch).await;

    let healthy = send_relay_results(&dispatch, &mut socket, edge, 5100..5101, false)
        .await
        .pop()
        .unwrap();
    let ack = tokio::time::timeout(Duration::from_secs(2), socket.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let ack = parse_dispatch_payload(ack.to_text().unwrap());
    assert_eq!(ack["type"], "edge_tool_result_ack");
    assert_eq!(ack["request_id"], healthy.request_id);

    socket
        .send(Message::Text(r#"{"type":"edge_ping"}"#.into()))
        .await
        .unwrap();
    let pong = tokio::time::timeout(Duration::from_secs(2), socket.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        parse_dispatch_payload(pong.to_text().unwrap())["type"],
        "edge_pong"
    );
    socket.close(None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while state
            .edge_connection_pool
            .has_connected_edge(&healthy.user_id)
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    drop(hold);
    for identity in retrying {
        dispatch
            .wait_for_status(&identity.user_id, &identity.request_id, "completed")
            .await;
    }
    server.abort();
}

#[tokio::test]
#[serial_test::serial(edge_result_retries)]
async fn edge_ws_preserves_rejections_and_reaps_completed_retries_after_disconnect() {
    let release_rejections = tokio_util::sync::CancellationToken::new();
    let _release_on_drop = release_rejections.clone().drop_guard();
    let dispatch = Arc::new(TestEdgeDispatch {
        hold_capacity_rejections: Some(release_rejections.clone()),
        ..Default::default()
    });
    let (addr, state, server) = spawn_test_server_with_dispatch(Some(dispatch.clone())).await;
    let hold = dispatch
        .limits
        .settlement
        .acquire_many(dispatch.limits.settlement.available_permits() as u32)
        .await
        .unwrap();
    let mut holders = Vec::new();
    let mut completed = Vec::new();
    dispatch.fail_result_writes.store(64, Ordering::SeqCst);
    for index in 0..8 {
        let edge = format!("edge-retry-holder-{index}");
        let mut socket = ws_auth(addr, &edge, "retry-host").await;
        let start = 5200 + 8 * index;
        completed.extend(
            send_relay_results(&dispatch, &mut socket, &edge, start..start + 8, false).await,
        );
        holders.push((edge, socket));
    }
    wait_for_result_faults(&dispatch).await;
    // Give the first attempts their retry delay so they queue for the SQL
    // permits ahead of the deliberately slow overflow receipts.
    tokio::time::sleep(Duration::from_millis(150)).await;

    async fn receive_disconnect(socket: &mut ResultSocket) {
        let closed = tokio::time::timeout(Duration::from_secs(2), socket.next())
            .await
            .unwrap();
        assert!(matches!(
            closed,
            None | Some(Err(_)) | Some(Ok(Message::Close(_)))
        ));
    }

    let edge = "edge-no-journal-retry";
    let mut socket = ws_auth(addr, edge, "retry-host").await;
    let caller = start_direct_edge_call(&state, dispatch.clone(), edge, "retry-host").await;
    let request = next_edge_message(&mut socket).await;
    let mut replacement = ws_auth(addr, edge, "retry-host").await;
    ping_edge(&mut replacement).await;
    dispatch.fail_result_writes.store(1, Ordering::SeqCst);
    send_admission_rejection(&mut socket, &request).await;
    receive_disconnect(&mut socket).await;

    let mut closing = Vec::new();
    for (index, (edge, socket)) in holders.iter_mut().enumerate() {
        dispatch.fail_result_writes.store(1, Ordering::SeqCst);
        let start = 5500 + index;
        closing.extend(send_relay_results(&dispatch, socket, edge, start..start + 1, true).await);
        receive_disconnect(socket).await;
    }
    drop(hold);
    for identity in completed {
        dispatch
            .wait_for_status(&identity.user_id, &identity.request_id, "completed")
            .await;
    }

    // Closed sockets must return the retry slots for those 64 durable
    // receipts even while their final refusals are still waiting on SQL.
    let edge = "edge-unrelated-retry";
    let mut socket = ws_auth(addr, edge, "retry-host").await;
    dispatch.fail_result_writes.store(1, Ordering::SeqCst);
    let unrelated = send_relay_results(&dispatch, &mut socket, edge, 5600..5601, false)
        .await
        .pop()
        .unwrap();
    socket
        .send(Message::Text(r#"{"type":"edge_ping"}"#.into()))
        .await
        .unwrap();
    let pong = tokio::time::timeout(Duration::from_secs(2), socket.next())
        .await
        .expect("the unrelated socket must continue reading")
        .expect("retry slots should already be reusable")
        .expect("the unrelated socket must stay connected");
    assert_eq!(
        parse_dispatch_payload(pong.to_text().unwrap())["type"],
        "edge_pong"
    );

    release_rejections.cancel();
    for identity in closing {
        dispatch
            .wait_for_status(&identity.user_id, &identity.request_id, "completed")
            .await;
    }
    // The caller inherits no second receipt, and the replacement gets no ACK
    // for a frame received by the old socket.
    assert_direct_rejection(caller).await;
    ping_edge(&mut replacement).await;

    let ack = tokio::time::timeout(Duration::from_secs(2), socket.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let ack = parse_dispatch_payload(ack.to_text().unwrap());
    assert_eq!(ack["type"], "edge_tool_result_ack");
    assert_eq!(ack["request_id"], unrelated.request_id);
    server.abort();
}

async fn seed_edge_result_journal(path: &std::path::Path, record_count: usize) {
    use astra_turn_types::ToolInvocationIdentity;

    let hash = astra_turn_types::canonical_public_arguments_hash(&json!({}));
    let records: serde_json::Map<_, _> = (0..record_count)
        .map(|index| {
            let identity = ToolInvocationIdentity::new(
                "test-user-1",
                "old-session",
                "old-run",
                "old-chain",
                format!("call-{index}"),
            )
            .unwrap();
            (
                identity.storage_key(),
                json!({
                    "identity": identity,
                    "delivery_generation": 1,
                    "execution_generation": 1,
                    "tool": "bash",
                    "canonical_arguments_hash": hash,
                    "state": "completed_awaiting_ack",
                    "result": {"output": "expired result", "is_error": false, "duration_ms": 1},
                }),
            )
        })
        .collect();
    tokio::fs::write(
        path,
        json!({
            "contract_version": "edge-invocation-journal-v3",
            "last_sequence": 0,
            "records": records,
        })
        .to_string(),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn edge_ws_retires_a_full_journal_without_losing_the_connection() {
    use astra_server_types::edge_ws_protocol::EdgeClientMessage;
    use tokio_util::sync::CancellationToken;

    struct Executor;
    impl astra_edge::EdgeInvocationExecutor for Executor {
        fn execute(
            &self,
            _: astra_edge::EdgeInvocation,
            _: CancellationToken,
        ) -> futures_util::future::BoxFuture<'_, astra_tools::ToolResult> {
            Box::pin(async { astra_tools::ToolResult::text("reclaimed capacity".into()) })
        }
    }

    let dispatch = Arc::new(TestEdgeDispatch::default());
    let (addr, _, server) = spawn_test_server_with_dispatch(Some(dispatch.clone())).await;
    let directory = tempfile::tempdir().unwrap();
    let journal_path = directory.path().join("journal.json");
    let user = "test-user-1";
    let edge = "edge-full-journal";
    // A full journal survived a disconnect past the Server's retention window.
    seed_edge_result_journal(&journal_path, 1024).await;

    let shutdown = CancellationToken::new();
    let _shutdown_guard = shutdown.clone().drop_guard();
    let socket = astra_edge::connect_edge_socket(ws_request(addr, "test-edge-token"))
        .await
        .unwrap();
    let (socket, account_id, _) = astra_edge::authenticate_connection(
        socket,
        EdgeClientMessage::Auth {
            edge_agent_id: edge.into(),
            materialization_id: "test-materialization".into(),
            interaction_api_major: astra_server_types::AGENT_INTERACTION_API_MAJOR.into(),
            hostname: Some("test-host".into()),
            workspace_dir: None,
            capabilities: Some(edge_capabilities(edge)),
        },
        None,
        &shutdown,
    )
    .await
    .unwrap();
    let (ready, installed) = tokio::sync::oneshot::channel();
    let client = tokio::spawn(astra_edge::serve_connection(
        socket,
        astra_edge::EdgeConnectionContext {
            account_id,
            edge_agent_id: edge.into(),
            workspace_dir: directory.path().to_owned(),
            journal_path,
            ready: Some(ready),
            on_detach: None,
        },
        Arc::new(Executor),
        shutdown.clone(),
    ));
    tokio::time::timeout(Duration::from_secs(15), installed)
        .await
        .unwrap()
        .unwrap();

    let (fresh, request) = test_relay_request(4711);
    dispatch
        .admit_dispatch(&fresh, edge, &parse_dispatch_payload(&request))
        .await
        .unwrap();
    let row = dispatch
        .wait_for_status(user, &fresh.request_id, "completed")
        .await;
    assert_eq!(
        parse_dispatch_payload(&row.result_json.unwrap())["output"],
        "reclaimed capacity"
    );
    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(5), client)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    server.abort();
}

#[tokio::test]
#[serial_test::serial(edge_result_retries)]
async fn edge_ws_delivers_a_retried_rejection_to_the_original_caller_after_reconnect() {
    let dispatch = Arc::new(TestEdgeDispatch::default());
    let (addr, state, server) = spawn_test_server_with_dispatch(Some(dispatch.clone())).await;
    let edge = "edge-retry-disconnected";
    let mut socket = ws_auth(addr, edge, "retry-host").await;
    let caller = start_direct_edge_call(&state, dispatch.clone(), edge, "retry-host").await;
    let request = next_edge_message(&mut socket).await;

    let retry_hold = dispatch
        .limits
        .settlement
        .acquire_many(dispatch.limits.settlement.available_permits() as u32)
        .await
        .unwrap();
    dispatch
        .fail_result_writes
        .store(usize::MAX, Ordering::SeqCst);
    send_admission_rejection(&mut socket, &request).await;
    ping_edge(&mut socket).await;

    // Publish the replacement while the old connection still owns the retry.
    let mut replacement = ws_auth(addr, edge, "retry-host").await;
    ping_edge(&mut replacement).await;
    socket.close(None).await.unwrap();
    assert_socket_eof(&socket).await;
    drop(retry_hold);
    // A one-second outage outlasts the former retry schedule. The final
    // attempt must remain available when writes recover.
    tokio::time::sleep(Duration::from_secs(1)).await;
    dispatch.fail_result_writes.store(0, Ordering::SeqCst);

    assert_direct_rejection(caller).await;
    ping_edge(&mut replacement).await;
    server.abort();
}

#[tokio::test]
#[serial_test::serial(edge_result_retries)]
async fn edge_ws_recovers_a_committed_receipt_after_the_last_reply_is_lost() {
    let dispatch = Arc::new(TestEdgeDispatch {
        lose_result_write_response: true,
        ..Default::default()
    });
    let (addr, state, server) = spawn_test_server_with_dispatch(Some(dispatch.clone())).await;
    let edge = "edge-lost-result-write-reply";
    let mut socket = ws_auth(addr, edge, "retry-host").await;
    let caller = start_direct_edge_call(&state, dispatch.clone(), edge, "retry-host").await;
    let request = next_edge_message(&mut socket).await;

    let retry_hold = dispatch
        .limits
        .settlement
        .acquire_many(dispatch.limits.settlement.available_permits() as u32)
        .await
        .unwrap();
    // The initial write and the first two retries fail before committing.
    // The final retry commits the result and loses only its reply.
    dispatch.fail_result_writes.store(3, Ordering::SeqCst);
    send_admission_rejection(&mut socket, &request).await;
    ping_edge(&mut socket).await;

    let mut replacement = ws_auth(addr, edge, "retry-host").await;
    ping_edge(&mut replacement).await;
    drop(retry_hold);
    assert_socket_eof(&socket).await;
    ping_edge(&mut replacement).await;

    let stored = dispatch
        .wait_for_status(
            "test-user-1",
            request["request_id"].as_str().unwrap(),
            "completed",
        )
        .await;
    assert_eq!(
        parse_dispatch_payload(&stored.result_json.unwrap())["tool_result_fields"]["outcome_certainty"],
        "not_dispatched",
    );
    assert_direct_rejection(caller).await;
    server.abort();
}

#[tokio::test]
async fn edge_ws_recovers_a_committed_receipt_while_the_write_reply_is_blocked() {
    for release_early in [true, false] {
        let reply = tokio_util::sync::CancellationToken::new();
        let _release_on_drop = reply.clone().drop_guard();
        let dispatch = Arc::new(TestEdgeDispatch {
            hold_committed_result_reply: Mutex::new(Some(reply.clone())),
            ..Default::default()
        });
        let (addr, state, server) = spawn_test_server_with_dispatch(Some(dispatch.clone())).await;
        let edge = "edge-blocked-committed-reply";
        let mut socket = ws_auth(addr, edge, "retry-host").await;
        let caller = start_direct_edge_call_with_policy(
            &state,
            dispatch.clone(),
            edge,
            "retry-host",
            ToolPolicySnapshot {
                admission_deadline: Some(std::time::Instant::now() + Duration::from_secs(5)),
                execution_deadline_unix_ms: Some(
                    chrono::Utc::now().timestamp_millis() as u64 + 5_000,
                ),
                ..Default::default()
            },
        )
        .await;
        let request = next_edge_message(&mut socket).await;
        send_admission_rejection(&mut socket, &request).await;
        dispatch
            .wait_for_status(
                "test-user-1",
                request["request_id"].as_str().unwrap(),
                "completed",
            )
            .await;
        if release_early {
            reply.cancel();
        } else {
            // The write has committed. Only the caller's result clock needs
            // to advance while the storage reply stays blocked.
            tokio::time::pause();
        }

        let result = tokio::time::timeout(Duration::from_secs(20), caller).await;
        if !release_early {
            tokio::time::resume();
        }
        let result = result.unwrap().unwrap();
        assert_eq!(result.output, "Edge admission temporarily saturated");
        let fields = result.metadata.unwrap();
        assert_eq!(fields["outcome_certainty"], "not_dispatched");
        assert_eq!(fields["retryable"], true);
        assert_eq!(
            dispatch.result_observations.load(Ordering::Relaxed),
            usize::from(!release_early),
        );
        reply.cancel();
        server.abort();
    }
}

#[tokio::test]
async fn edge_ws_slow_receipt_keeps_other_results_and_close_live() {
    use astra_server_types::edge_connection_pool::DurablyAdmittedEdgeInvocation;
    use astra_server_types::edge_ws_protocol::EdgeExecutionCeiling;

    let reply = tokio_util::sync::CancellationToken::new();
    let _release_on_drop = reply.clone().drop_guard();
    let dispatch = Arc::new(TestEdgeDispatch {
        hold_committed_result_reply: Mutex::new(Some(reply.clone())),
        ..Default::default()
    });
    let (addr, state, server) = spawn_test_server_with_dispatch(Some(dispatch.clone())).await;
    let user = "test-user-1";
    let edge = "edge-unbudgeted-blocked-reply";
    let mut socket = ws_auth(addr, edge, "review-host").await;
    let identity = astra_turn_types::ToolInvocationIdentity::new(
        user,
        "direct-session",
        "direct-run",
        "direct-turn",
        "unbudgeted-review",
    )
    .unwrap();
    let durable = EdgeDispatchIdentity::new(
        user,
        &identity.session_id,
        &identity.run_id,
        &identity.turn_chain_id,
        identity.storage_key(),
    );
    assert_eq!(
        dispatch
            .admit_and_claim_direct_dispatch(&durable, edge, &json!({}))
            .await
            .unwrap(),
        astra_services::multi_agent::EdgeDirectDispatchAdmission::Claimed,
    );
    let caller = tokio::spawn({
        let pool = state.edge_connection_pool.clone();
        let dispatch = dispatch.clone();
        let durable = durable.clone();
        async move {
            pool.execute_durably_admitted_invocation_with_result_recovery(
                DurablyAdmittedEdgeInvocation {
                    expected_connection: None,
                    approved_bash_write: None,
                    provider_stage_dispatch: None,
                    execution_ceiling: Some(&EdgeExecutionCeiling {
                        workspace_root: "/home/test/project".into(),
                        workspace_id: None,
                        materialization_id: Some("materialization-test".into()),
                        execution_binding_generation: 1,
                        runtime_read_paths: vec![],
                        workspace_write_allowed: false,
                        network_allowed: false,
                    }),
                    connection_user_id: user,
                    identity: &identity,
                    edge_agent_id: edge,
                    tool: "native_codex",
                    args: &json!({"task":"work"}),
                    runtime_process_authorization: None,
                    timeout_secs: None,
                    execution_deadline_unix_ms: None,
                    execution_timeout_ms: None,
                    command_timeout_cap_ms: None,
                    cancel_token: None,
                    traceparent: None,
                    tracestate: None,
                },
                |deadline| async move {
                    let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                    let body = dispatch
                        .wait_result(&durable, Some(remaining))
                        .await
                        .unwrap()?;
                    let body: astra_thin_client::ToolResultRequest =
                        serde_json::from_str(&body).unwrap();
                    Some(astra_server_types::edge_connection_pool::EdgeToolResult {
                        output: body.output,
                        is_error: astra_thin_client::tool_result_status_is_error(&body.status)
                            .unwrap(),
                        duration_ms: Some(body.duration_ms),
                        tool_result_fields: body.tool_result_fields,
                    })
                },
            )
            .await
        }
    });
    let request = next_edge_message(&mut socket).await;
    assert!(request["timeout_secs"].is_null());
    assert!(request["execution_deadline_unix_ms"].is_null());
    send_admission_rejection(&mut socket, &request).await;
    let row = dispatch
        .wait_for_status(user, &durable.request_id, "completed")
        .await;
    assert_eq!(
        parse_dispatch_payload(&row.result_json.unwrap())["tool_result_fields"]["outcome_certainty"],
        "not_dispatched"
    );

    // Both the control traffic and an independent tool result can get
    // through before the blocked write returns.
    ping_edge(&mut socket).await;
    let unrelated = send_relay_results(&dispatch, &mut socket, edge, 8173..8174, false)
        .await
        .pop()
        .unwrap();
    let ack = next_edge_message(&mut socket).await;
    assert_eq!(ack["type"], "edge_tool_result_ack");
    assert_eq!(ack["request_id"], unrelated.request_id);

    // With no execution deadline, recovery starts from the slow receipt.
    tokio::time::pause();
    let result = tokio::time::timeout(Duration::from_secs(4), caller).await;
    tokio::time::resume();
    let result = result.unwrap().unwrap().unwrap();
    assert_eq!(result.output, "Edge admission temporarily saturated");
    assert_eq!(dispatch.result_observations.load(Ordering::Relaxed), 1);

    socket.send(Message::Close(None)).await.unwrap();
    drop(socket);
    tokio::time::timeout(Duration::from_secs(2), async {
        while state.edge_connection_pool.has_connected_edge(user) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the reader should unregister before the write replies");
    reply.cancel();
    server.abort();
}

#[tokio::test]
async fn edge_ws_result_grace_allows_a_batched_read_after_backoff() {
    let dispatch = Arc::new(TestEdgeDispatch {
        result_observation_delay: Duration::from_secs(2),
        ..Default::default()
    });
    let (addr, state, server) = spawn_test_server_with_dispatch(Some(dispatch.clone())).await;
    let edge = "edge-observer-backoff";
    let mut socket = ws_auth(addr, edge, "review-host").await;
    let caller = start_direct_edge_call_with_policy(
        &state,
        dispatch.clone(),
        edge,
        "review-host",
        ToolPolicySnapshot {
            admission_deadline: Some(std::time::Instant::now() + Duration::from_secs(5)),
            execution_deadline_unix_ms: Some(chrono::Utc::now().timestamp_millis() as u64 + 5_000),
            ..Default::default()
        },
    )
    .await;
    let frame = next_edge_message(&mut socket).await;
    let identity = EdgeDispatchIdentity::new(
        "test-user-1",
        frame["identity"]["session_id"].as_str().unwrap(),
        frame["identity"]["run_id"].as_str().unwrap(),
        frame["identity"]["turn_chain_id"].as_str().unwrap(),
        frame["request_id"].as_str().unwrap(),
    );
    let result = astra_thin_client::ToolResultRequest::new_with_hash(
        astra_thin_client::ToolResultRequestParts {
            session_id: identity.session_id.clone(),
            run_id: identity.run_id.clone(),
            turn_chain_id: identity.turn_chain_id.clone(),
            request_id: identity.request_id.clone(),
            edge_agent_id: edge.into(),
            output: "committed by another connection".into(),
            status: "completed".into(),
            duration_ms: 1,
            tool_result_fields: None,
        },
    );
    // A different connection committed the result without delivering this
    // socket's callback. Keep the socket live and delay the batched read.
    assert_eq!(
        dispatch
            .deliver_socket_result(&identity, edge, &serde_json::to_string(&result).unwrap())
            .await
            .unwrap(),
        EdgeDispatchDelivery::Accepted,
    );
    tokio::time::pause();
    let result = tokio::time::timeout(Duration::from_secs(20), caller).await;
    tokio::time::resume();
    let result = result.unwrap().unwrap();
    assert_eq!(result.output, "committed by another connection");
    assert_eq!(dispatch.result_observations.load(Ordering::Relaxed), 1);
    server.abort();
}

#[tokio::test]
async fn edge_keeps_timeout_evidence_with_a_full_journal() {
    use tokio_util::sync::CancellationToken;

    struct NeverExecute;
    impl astra_edge::EdgeInvocationExecutor for NeverExecute {
        fn execute(
            &self,
            _: astra_edge::EdgeInvocation,
            _: CancellationToken,
        ) -> futures_util::future::BoxFuture<'_, astra_tools::ToolResult> {
            panic!("request has expired before reaching the executor")
        }
    }

    for record_count in [0, 1024] {
        let directory = tempfile::tempdir().unwrap();
        let journal_path = directory.path().join("journal.json");
        seed_edge_result_journal(&journal_path, record_count).await;

        let shutdown = CancellationToken::new();
        let _shutdown_guard = shutdown.clone().drop_guard();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let edge = tokio::spawn({
            let shutdown = shutdown.clone();
            let workspace_dir = directory.path().to_owned();
            async move {
                let socket = astra_edge::connect_edge_socket(format!("ws://{addr}"))
                    .await
                    .unwrap();
                astra_edge::serve_connection(
                    socket,
                    astra_edge::EdgeConnectionContext {
                        account_id: "test-user-1".into(),
                        edge_agent_id: "deadline-test".into(),
                        workspace_dir,
                        journal_path,
                        ready: None,
                        on_detach: None,
                    },
                    Arc::new(NeverExecute),
                    shutdown,
                )
                .await
                .unwrap();
            }
        });
        let (peer, _) = listener.accept().await.unwrap();
        let mut peer = tokio_tungstenite::accept_async(peer).await.unwrap();
        let (identity, request) = test_relay_request(8120);
        let mut expired = parse_dispatch_payload(&request);
        expired["execution_deadline_unix_ms"] = 1.into();
        expired["execution_timeout_ms"] = 30_000.into();
        peer.send(Message::Text(expired.to_string().into()))
            .await
            .unwrap();
        let result = tokio::time::timeout(Duration::from_secs(4), async {
            loop {
                if let Message::Text(text) = peer.next().await.unwrap().unwrap() {
                    let result = parse_dispatch_payload(&text);
                    if result["request_id"] == identity.request_id {
                        break result;
                    }
                }
            }
        })
        .await
        .unwrap();
        shutdown.cancel();
        edge.await.unwrap();
        let fields = &result["tool_result_fields"];
        assert_eq!(
            fields["error_kind"], "tool_timeout",
            "journal size {record_count}: {result}"
        );
        assert_eq!(fields["execution_started"], false);
        if record_count > 0 {
            assert_eq!(fields["edgeJournal"]["records"], record_count);
        }
    }
}

#[tokio::test]
async fn edge_ws_multiple_edges_per_user() {
    let (addr, state, server) = spawn_test_server().await;

    // Connect two edges
    let ws1 = ws_auth(addr, "edge-a", "host-a").await;
    let ws2 = ws_auth(addr, "edge-b", "host-b").await;

    // Pool should show 2
    let edges = state
        .edge_connection_pool
        .get_user_edges("test-user-1", None);
    assert_eq!(edges.len(), 2);

    // Disconnect first
    drop(ws1);
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;

    // Should have 1 left
    let edges = state
        .edge_connection_pool
        .get_user_edges("test-user-1", None);
    assert_eq!(edges.len(), 1);
    assert_eq!(edges[0].edge_agent_id, "edge-b");

    drop(ws2);
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert!(!state.edge_connection_pool.has_connected_edge("test-user-1"));

    server.abort();
}

#[tokio::test]
async fn edge_rest_can_preserve_but_cannot_publish_websocket_work_attestation() {
    use astra_services::multi_agent::edge_registry::WORK_ATTESTATION_CAPABILITY;

    let (addr, state, server) = spawn_test_server().await;
    let _socket = ws_auth(addr, "work-edge", "work-host").await;
    let websocket_capabilities = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if let Some(connection) = state
                .edge_connection_pool
                .find_user_edge_by_agent_and_workspace("test-user-1", "work-edge", None)
            {
                break connection.capabilities.unwrap();
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        websocket_capabilities["protocol_capabilities"][WORK_ATTESTATION_CAPABILITY],
        true
    );

    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    for (agent_id, expected) in [("rest-only", None), ("work-edge", Some(true))] {
        let mut capabilities = websocket_capabilities.clone();
        capabilities["binding"]["executor"]["executor_id"] = agent_id.into();
        let registered: serde_json::Value = client
            .post(format!("http://{addr}/agents/edge"))
            .bearer_auth("test-edge-token")
            .json(&json!({
                "edge_agent_id": agent_id,
                "worktree_path": "/home/test/project",
                "materialization_id": "materialization-test",
                "capabilities": capabilities
            }))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(
            registered["record"]["capabilities"]["protocol_capabilities"]
                [WORK_ATTESTATION_CAPABILITY]
                .as_bool(),
            expected
        );
    }
    server.abort();
}

#[tokio::test]
async fn stale_socket_cleanup_cannot_unregister_its_replacement() {
    let (addr, state, server) = spawn_test_server().await;
    let old = ws_auth(addr, "edge-replaced", "old-host").await;
    let replacement = ws_auth(addr, "edge-replaced", "new-host").await;
    let edges = state
        .edge_connection_pool
        .get_user_edges("test-user-1", None);
    assert_eq!(edges.len(), 1);
    assert_eq!(edges[0].hostname.as_deref(), Some("new-host"));

    drop(old);
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    let edges = state
        .edge_connection_pool
        .get_user_edges("test-user-1", None);
    assert_eq!(edges.len(), 1);
    assert_eq!(edges[0].hostname.as_deref(), Some("new-host"));

    drop(replacement);
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert!(!state.edge_connection_pool.has_connected_edge("test-user-1"));
    server.abort();
}

#[tokio::test]
async fn edge_tool_error_result_propagated() {
    let dispatch = Arc::new(TestEdgeDispatch::default());
    let (addr, state, server) = spawn_test_server_with_dispatch(Some(dispatch.clone())).await;

    let ws = ws_auth(addr, "edge-err", "err-host").await;
    let (mut write, mut read) = ws.split();

    let tool_task = spawn_admitted_pool_invocation(
        &state,
        &dispatch,
        "edge-err",
        "bash",
        json!({"command": "fail-cmd"}),
        "error-call",
    )
    .await;

    // Receive the tool request
    let req = read.next().await.unwrap().unwrap();
    let req_json: serde_json::Value = serde_json::from_str(&req.into_text().unwrap()).unwrap();
    let request_id = req_json["request_id"].as_str().unwrap().to_string();

    // Edge reports an error result
    let result_msg = json!({
        "type": "edge_tool_result",
        "request_id": request_id,
        "identity": req_json["identity"].clone(),
        "delivery_generation": req_json["delivery_generation"].clone(),
        "output": "command not found: fail-cmd",
        "is_error": true,
        "duration_ms": 5
    });
    write
        .send(Message::Text(result_msg.to_string().into()))
        .await
        .unwrap();

    let result = tool_task.await.unwrap().expect("should get error result");
    assert!(result.is_error);
    assert_eq!(result.output, "command not found: fail-cmd");

    write.close().await.ok();
    server.abort();
}

#[tokio::test]
async fn edge_tool_disconnect_during_request_returns_none() {
    let dispatch = Arc::new(TestEdgeDispatch::default());
    let (addr, state, server) = spawn_test_server_with_dispatch(Some(dispatch.clone())).await;

    let ws = ws_auth(addr, "edge-slow", "slow-host").await;
    let (write, mut read) = ws.split();

    let tool_task = spawn_admitted_pool_invocation(
        &state,
        &dispatch,
        "edge-slow",
        "bash",
        json!({"command": "slow"}),
        "disconnect-call",
    )
    .await;

    // Wait for the tool request to arrive at the edge
    let req = read.next().await.unwrap().unwrap();
    let req_json: serde_json::Value = serde_json::from_str(&req.into_text().unwrap()).unwrap();
    assert_eq!(req_json["type"], "edge_tool_request");

    // Drop both halves — this closes the WS, triggering server cleanup
    drop(write);
    drop(read);

    // The tool_task should resolve with None after the server detects
    // the disconnect and unregisters the edge (drops pending oneshots)
    let result = tokio::time::timeout(std::time::Duration::from_secs(10), tool_task)
        .await
        .expect("task should complete within 10s")
        .expect("task should not panic");

    assert!(
        result.is_err(),
        "disconnected edge must not claim a completion"
    );

    server.abort();
}

#[tokio::test]
async fn edge_reconnect_after_disconnect() {
    let dispatch = Arc::new(TestEdgeDispatch::default());
    let (addr, state, server) = spawn_test_server_with_dispatch(Some(dispatch.clone())).await;

    // First connection
    let ws1 = ws_auth(addr, "edge-rc", "rc-host").await;
    assert!(state.edge_connection_pool.has_connected_edge("test-user-1"));

    // Disconnect
    drop(ws1);
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert!(!state.edge_connection_pool.has_connected_edge("test-user-1"));

    // Reconnect with same edge_agent_id
    let ws2 = ws_auth(addr, "edge-rc", "rc-host").await;
    assert!(state.edge_connection_pool.has_connected_edge("test-user-1"));
    let edges = state
        .edge_connection_pool
        .get_user_edges("test-user-1", None);
    assert_eq!(edges.len(), 1);
    assert_eq!(edges[0].edge_agent_id, "edge-rc");

    // Tool request should work on the new connection
    let (mut write, mut read) = ws2.split();

    let tool_task = spawn_admitted_pool_invocation(
        &state,
        &dispatch,
        "edge-rc",
        "list_dir",
        json!({"path": "."}),
        "reconnect-call",
    )
    .await;

    let req = read.next().await.unwrap().unwrap();
    let req_json: serde_json::Value = serde_json::from_str(&req.into_text().unwrap()).unwrap();
    assert_eq!(req_json["tool"], "list_dir");
    let request_id = req_json["request_id"].as_str().unwrap().to_string();

    let result_msg = json!({
        "type": "edge_tool_result",
        "request_id": request_id,
        "identity": req_json["identity"].clone(),
        "delivery_generation": req_json["delivery_generation"].clone(),
        "output": "file1.txt\nfile2.txt",
        "is_error": false
    });
    write
        .send(Message::Text(result_msg.to_string().into()))
        .await
        .unwrap();

    let result = tool_task.await.unwrap().expect("should get result");
    assert_eq!(result.output, "file1.txt\nfile2.txt");
    assert!(!result.is_error);

    write.close().await.ok();
    server.abort();
}

#[tokio::test]
async fn edge_invalid_first_message_rejected() {
    let (addr, _state, server) = spawn_test_server().await;

    let (mut ws, _) = connect_async(ws_request(addr, "test-edge-token"))
        .await
        .expect("WS connect");

    // Send a non-auth message first
    let bad_msg = json!({ "type": "edge_ping" });
    ws.send(Message::Text(bad_msg.to_string().into()))
        .await
        .unwrap();

    let resp = ws.next().await.unwrap().unwrap();
    let resp_json: serde_json::Value = serde_json::from_str(&resp.into_text().unwrap()).unwrap();
    assert_eq!(resp_json["type"], "edge_auth_error");
    assert!(
        resp_json["message"]
            .as_str()
            .unwrap()
            .contains("first message must be edge_auth")
    );

    server.abort();
}

#[tokio::test]
async fn edge_malformed_json_handled_gracefully() {
    let (addr, state, server) = spawn_test_server().await;

    let ws = ws_auth(addr, "edge-mal", "mal-host").await;
    let (mut write, mut read) = ws.split();

    // Send malformed JSON — should not crash the server
    write
        .send(Message::Text("not valid json {{{".into()))
        .await
        .unwrap();

    // Connection should still work — try a ping
    let ping = json!({ "type": "edge_ping" });
    write
        .send(Message::Text(ping.to_string().into()))
        .await
        .unwrap();

    let pong = read.next().await.unwrap().unwrap();
    let pong_json: serde_json::Value = serde_json::from_str(&pong.into_text().unwrap()).unwrap();
    assert_eq!(pong_json["type"], "edge_pong");

    // Edge is still in pool
    assert!(state.edge_connection_pool.has_connected_edge("test-user-1"));

    write.close().await.ok();
    server.abort();
}

#[tokio::test]
async fn edge_deliver_result_for_unknown_request_returns_false() {
    let (addr, state, server) = spawn_test_server().await;

    let _ws = ws_auth(addr, "edge-unk", "unk-host").await;

    // Try to deliver a result for a request that doesn't exist
    use astra_runtime::server::edge_connection_pool::EdgeToolResult;
    let delivered = state.edge_connection_pool.deliver_tool_result(
        "test-user-1",
        "edge-unk",
        "nonexistent-request-id",
        1,
        EdgeToolResult {
            output: "orphaned".into(),
            is_error: false,
            duration_ms: None,
            tool_result_fields: None,
        },
    );
    assert!(!delivered);

    server.abort();
}

// ── Edge agent id binding enforcement ────────────────────────────────

/// Auth service that authenticates the token and reports a configurable edge
/// binding, exercising the edge WS handler's self-reported-id verification.
///
/// It deliberately does NOT override `current_principal` (so it returns an
/// Internal origin), forcing the handler down its `edge_registration_binding`
/// fallback path.
#[derive(Clone)]
struct BindingAuthService {
    binding: astra_services::EdgeTokenBinding,
}

#[async_trait]
impl AuthService for BindingAuthService {
    async fn register(
        &self,
        _req: AuthRegisterRequestData,
    ) -> Result<AuthUserRecord, (StatusCode, axum::Json<ErrorResponse>)> {
        unreachable!()
    }
    async fn login(
        &self,
        _req: AuthLoginRequestData,
    ) -> Result<astra_runtime::AuthTokenRecord, (StatusCode, axum::Json<ErrorResponse>)> {
        unreachable!()
    }
    async fn refresh(
        &self,
        _req: AuthRefreshRequestData,
    ) -> Result<astra_runtime::AuthTokenRecord, (StatusCode, axum::Json<ErrorResponse>)> {
        unreachable!()
    }
    async fn logout(
        &self,
        _req: AuthRefreshRequestData,
    ) -> Result<(), (StatusCode, axum::Json<ErrorResponse>)> {
        unreachable!()
    }
    async fn current_user(
        &self,
        _headers: &HeaderMap,
    ) -> Result<AuthUserRecord, (StatusCode, axum::Json<ErrorResponse>)> {
        Ok(AuthUserRecord {
            user_id: "test-user-1".to_string(),
            username: "edgeuser".to_string(),
            email: "edge@test.local".to_string(),
            display_name: None,
        })
    }
    async fn edge_registration_binding(
        &self,
        _token: &str,
    ) -> Result<astra_services::EdgeTokenBinding, (StatusCode, axum::Json<ErrorResponse>)> {
        Ok(self.binding.clone())
    }
}

async fn spawn_binding_server(
    bound_edge_agent_id: &str,
) -> (std::net::SocketAddr, AppState, tokio::task::JoinHandle<()>) {
    spawn_binding_server_with(astra_services::EdgeTokenBinding::Bound {
        edge_agent_id: bound_edge_agent_id.to_string(),
        workspace_id: "test-workspace".to_string(),
    })
    .await
}

async fn spawn_binding_server_with(
    binding: astra_services::EdgeTokenBinding,
) -> (std::net::SocketAddr, AppState, tokio::task::JoinHandle<()>) {
    let state = AppState::new(
        ServiceInfo::new("edge-bind-test", "0.0.0-test", ""),
        Arc::new(StubHealthChecker),
    )
    .with_auth_service(Arc::new(BindingAuthService { binding }));
    let state_clone = state.clone();
    let app = build_app(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind to ephemeral port");
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    (addr, state_clone, handle)
}

async fn edge_auth_result(addr: std::net::SocketAddr, edge_id: &str) -> serde_json::Value {
    let (mut ws, _) = connect_async(ws_request(addr, "moi-user-token-v1.payload.sig"))
        .await
        .expect("WS connect");
    let auth_msg = json!({
        "type": "edge_auth",
        "edge_agent_id": edge_id,
        "materialization_id": "materialization-test",
        "interaction_api_major": astra_server_types::AGENT_INTERACTION_API_MAJOR,
        "hostname": "host",
        "workspace_dir": "/home/test/project",
        "capabilities": edge_capabilities(edge_id)
    });
    ws.send(Message::Text(auth_msg.to_string().into()))
        .await
        .unwrap();
    let resp = ws.next().await.unwrap().unwrap();
    serde_json::from_str(&resp.into_text().unwrap()).unwrap()
}

#[tokio::test]
async fn edge_ws_rejects_mismatched_edge_agent_id() {
    let (addr, state, server) = spawn_binding_server("runner-bound").await;

    // Self-reported id differs from the token binding → must be rejected.
    let resp = edge_auth_result(addr, "runner-impersonated").await;
    assert_eq!(resp["type"], "edge_auth_error");
    assert!(!state.edge_connection_pool.has_connected_edge("test-user-1"));

    server.abort();
}

#[tokio::test]
async fn edge_ws_accepts_matching_edge_agent_id() {
    let (addr, state, server) = spawn_binding_server("runner-bound").await;

    // Self-reported id matches the token binding → accepted and registered.
    let resp = edge_auth_result(addr, "runner-bound").await;
    assert_eq!(resp["type"], "edge_auth_ok");
    assert!(state.edge_connection_pool.has_connected_edge("test-user-1"));

    server.abort();
}

#[tokio::test]
async fn edge_ws_rejects_runtime_token_without_binding() {
    // A recognized provider token that carries no edge_agent_id binding
    // (MissingBinding, e.g. a runtime server-to-server token) must be rejected
    // on the WS path — it must not fall through and be accepted with an
    // unverified self-reported edge_agent_id.
    let (addr, state, server) =
        spawn_binding_server_with(astra_services::EdgeTokenBinding::MissingBinding).await;

    let resp = edge_auth_result(addr, "anything").await;
    assert_eq!(
        resp["type"], "edge_auth_error",
        "runtime token without binding must be rejected: {resp}"
    );
    assert!(!state.edge_connection_pool.has_connected_edge("test-user-1"));

    server.abort();
}

// ── B2: DB registration failure rejects WS connection ────────────────

struct BlockingLeaseEdgeRegistry {
    finalization_outcome: Result<bool, String>,
    registration_started: Notify,
    release_registration: Notify,
    claim_release_started: Notify,
    claim_release_dropped: Notify,
    claim_release_gate: Notify,
    rollback_count: AtomicUsize,
    release_attempts: AtomicUsize,
    release_outcomes: std::sync::Mutex<std::collections::VecDeque<Result<bool, String>>>,
    block_first_release: bool,
    block_every_release: bool,
    active_releases: AtomicUsize,
    database_connection: tokio::sync::Semaphore,
    live_pool: Option<sqlx::MySqlPool>,
    heartbeat_completed: Notify,
    heartbeat_started: Notify,
    unregister_completed: Notify,
}

struct ReleaseDropSentinel<'a>(&'a AtomicUsize, &'a Notify);

impl Drop for ReleaseDropSentinel<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
        self.1.notify_one();
    }
}

impl BlockingLeaseEdgeRegistry {
    fn new() -> Self {
        Self::with_release_outcomes([Ok(true)], true)
    }

    fn with_claim_loss() -> Self {
        Self::with_release_outcomes([Ok(false)], true)
    }

    fn with_release_recovery() -> Self {
        Self::with_release_outcomes(
            [
                Err("simulated release outcome unknown".to_string()),
                Ok(true),
            ],
            false,
        )
    }

    fn with_release_outcomes(
        outcomes: impl IntoIterator<Item = Result<bool, String>>,
        block_first_release: bool,
    ) -> Self {
        Self {
            finalization_outcome: Ok(true),
            registration_started: Notify::new(),
            release_registration: Notify::new(),
            claim_release_started: Notify::new(),
            claim_release_dropped: Notify::new(),
            claim_release_gate: Notify::new(),
            rollback_count: AtomicUsize::new(0),
            release_attempts: AtomicUsize::new(0),
            release_outcomes: std::sync::Mutex::new(outcomes.into_iter().collect()),
            block_first_release,
            block_every_release: false,
            active_releases: AtomicUsize::new(0),
            database_connection: tokio::sync::Semaphore::new(1),
            live_pool: None,
            heartbeat_completed: Notify::new(),
            heartbeat_started: Notify::new(),
            unregister_completed: Notify::new(),
        }
    }
}

#[async_trait]
impl astra_services::multi_agent::EdgeRegistryService for BlockingLeaseEdgeRegistry {
    async fn register_or_update(
        &self,
        _user_id: &str,
        _edge_agent_id: &str,
        _edge_id_header: &str,
        _hostname: Option<&str>,
        _worktree_path: Option<&str>,
        _capabilities: Option<serde_json::Value>,
        _workspace_id: Option<&str>,
    ) -> Result<astra_services::multi_agent::EdgeAgentRecord, String> {
        Err("test must use registration leases".to_string())
    }

    async fn register_or_update_with_lease(
        &self,
        user_id: &str,
        edge_agent_id: &str,
        edge_id_header: &str,
        hostname: Option<&str>,
        worktree_path: Option<&str>,
        capabilities: Option<serde_json::Value>,
        workspace_id: Option<&str>,
    ) -> Result<astra_services::multi_agent::EdgeRegistrationLease, String> {
        self.registration_started.notify_one();
        self.release_registration.notified().await;
        let current = astra_services::multi_agent::EdgeAgentRecord {
            registry_id: "registry-blocked".to_string(),
            user_id: user_id.to_string(),
            edge_agent_id: edge_agent_id.to_string(),
            edge_id: edge_id_header.to_string(),
            hostname: hostname.map(ToString::to_string),
            worktree_path: worktree_path.map(ToString::to_string),
            capabilities,
            workspace_id: workspace_id.map(ToString::to_string),
            materialization_id: Some("materialization-test".to_string()),
            registered_at: "2026-07-17 00:00:00.000000".to_string(),
            last_heartbeat_at: "2026-07-17 00:00:00.000000".to_string(),
        };
        Ok(astra_services::multi_agent::EdgeRegistrationLease {
            current,
            previous: None,
            claim_id: Some("blocked-test-claim".to_string()),
        })
    }

    async fn rollback_registration(
        &self,
        _lease: &astra_services::multi_agent::EdgeRegistrationLease,
    ) -> Result<bool, String> {
        self.rollback_count.fetch_add(1, Ordering::SeqCst);
        Ok(true)
    }

    async fn finalize_registration(
        &self,
        _lease: &astra_services::multi_agent::EdgeRegistrationLease,
    ) -> Result<bool, String> {
        self.finalization_outcome.clone()
    }

    async fn release_registration(
        &self,
        _lease: &astra_services::multi_agent::EdgeRegistrationLease,
    ) -> Result<bool, String> {
        let attempt = self.release_attempts.fetch_add(1, Ordering::SeqCst);
        let _connection = self.database_connection.acquire().await.unwrap();
        let _transaction = match &self.live_pool {
            Some(pool) => Some(pool.begin().await.expect("publication transaction")),
            None => None,
        };
        self.active_releases.fetch_add(1, Ordering::SeqCst);
        let _sentinel = ReleaseDropSentinel(&self.active_releases, &self.claim_release_dropped);
        self.claim_release_started.notify_one();
        if self.block_every_release || (self.block_first_release && attempt == 0) {
            self.claim_release_gate.notified().await;
        }
        self.release_outcomes
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or(Ok(true))
    }

    async fn heartbeat(
        &self,
        _user_id: &str,
        _edge_agent_id: &str,
        _edge_id_header: &str,
        _registration_claim_id: Option<&str>,
    ) -> Result<(), astra_services::multi_agent::HeartbeatError> {
        if self.block_every_release {
            // A one-connection pool makes heartbeat wait for the pending
            // publication attempt to time out and drop its resource.
            assert_eq!(self.active_releases.load(Ordering::SeqCst), 1);
            self.heartbeat_started.notify_one();
            let _connection = self.database_connection.acquire().await.unwrap();
            self.heartbeat_completed.notify_one();
        }
        Ok(())
    }

    async fn find_by_agent_id_and_workspace(
        &self,
        _edge_agent_id: &str,
        _workspace_id: Option<&str>,
    ) -> Result<Option<astra_services::multi_agent::EdgeAgentRecord>, String> {
        Ok(None)
    }

    async fn list_by_user(
        &self,
        _user_id: &str,
    ) -> Result<Vec<astra_services::multi_agent::EdgeAgentRecord>, String> {
        Ok(Vec::new())
    }

    async fn unregister_generation(
        &self,
        _user_id: &str,
        _edge_agent_id: &str,
        _edge_id_header: &str,
    ) -> Result<bool, String> {
        assert_eq!(
            self.active_releases.load(Ordering::SeqCst),
            0,
            "release must be dropped before durable unregister starts"
        );
        let _connection = self.database_connection.acquire().await.unwrap();
        if let Some(pool) = &self.live_pool {
            sqlx::query("SELECT 1")
                .execute(pool)
                .await
                .expect("unregister can acquire the released database connection");
        }
        self.unregister_completed.notify_one();
        Ok(true)
    }
}

#[tokio::test]
async fn edge_ws_close_during_registration_rolls_back_without_pool_commit() {
    let registry = Arc::new(BlockingLeaseEdgeRegistry::new());
    let state = AppState::new(
        ServiceInfo::new("edge-registration-close-test", "0.0.0-test", ""),
        Arc::new(StubHealthChecker),
    )
    .with_auth_service(Arc::new(StubAuthService))
    .with_edge_registry_service(registry.clone());
    let state_clone = state.clone();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, astra_runtime::build_app(state))
            .await
            .unwrap()
    });

    let (mut ws, _) = connect_async(ws_request(addr, "test-edge-token"))
        .await
        .expect("WS connect");
    ws.send(Message::Text(
        json!({
            "type": "edge_auth",
            "edge_agent_id": "edge-registration-close",
            "materialization_id": "materialization-test",
            "interaction_api_major": astra_server_types::AGENT_INTERACTION_API_MAJOR,
            "hostname": "host",
            "workspace_dir": "/workspace",
            "capabilities": edge_capabilities("edge-registration-close")
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    tokio::time::timeout(
        std::time::Duration::from_secs(2),
        registry.registration_started.notified(),
    )
    .await
    .expect("registration started");

    ws.send(Message::Ping(b"setup-ping".to_vec().into()))
        .await
        .expect("ping during registration");
    let pong = tokio::time::timeout(std::time::Duration::from_secs(2), ws.next())
        .await
        .expect("pong timeout")
        .expect("pong frame")
        .expect("valid pong");
    assert!(matches!(pong, Message::Pong(_)));

    ws.send(Message::Close(None))
        .await
        .expect("close during registration");
    // Keep the mocked DB write blocked until the server-side setup loop has
    // consumed the Close frame. The real regression is specifically the
    // registration-await window, not a close that races after DB completion.
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    registry.release_registration.notify_one();
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while registry.rollback_count.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("registration rollback");

    assert!(
        !state_clone
            .edge_connection_pool
            .has_connected_edge("test-user-1")
    );
    assert_eq!(registry.rollback_count.load(Ordering::SeqCst), 1);
    server.abort();
}

#[tokio::test]
async fn pending_claim_release_does_not_block_websocket_messages_or_disconnect() {
    pending_release_disconnect(false, None).await;
}

#[tokio::test]
async fn pending_claim_release_deadline_runs_while_heartbeat_waits_for_its_resource() {
    pending_release_disconnect(true, None).await;
}

#[tokio::test]
#[ignore = "requires live MatrixOne: ASTRA_TEST_DB_IT=1 and MATRIXONE_* settings"]
async fn pending_claim_release_disconnect_returns_live_database_connection() {
    assert_eq!(std::env::var("ASTRA_TEST_DB_IT").as_deref(), Ok("1"));
    let settings = astra_core::MatrixOneSettings::from_env();
    let pool = sqlx::mysql::MySqlPoolOptions::new()
        .max_connections(1)
        .acquire_timeout(std::time::Duration::from_secs(2))
        .connect_with(
            sqlx::mysql::MySqlConnectOptions::new()
                .host(&settings.host)
                .port(settings.port)
                .username(&settings.user)
                .password(&settings.password)
                .database(&settings.database),
        )
        .await
        .unwrap();
    pending_release_disconnect(false, Some(pool.clone())).await;
    pool.close().await;
}

async fn pending_release_disconnect(wait_for_heartbeat: bool, live_pool: Option<sqlx::MySqlPool>) {
    let mut registry = BlockingLeaseEdgeRegistry::new();
    registry.block_every_release = wait_for_heartbeat;
    registry.live_pool = live_pool;
    let registry = Arc::new(registry);
    let state = AppState::new(
        ServiceInfo::new("edge-auth-order-test", "0.0.0-test", ""),
        Arc::new(StubHealthChecker),
    )
    .with_auth_service(Arc::new(StubAuthService))
    .with_edge_registry_service(registry.clone());
    let observed_state = state.clone();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, astra_runtime::build_app(state))
            .await
            .unwrap()
    });

    let (mut ws, _) = connect_async(ws_request(addr, "test-edge-token"))
        .await
        .expect("WS connect");
    ws.send(Message::Text(
        json!({
            "type": "edge_auth",
            "edge_agent_id": "edge-auth-order",
            "materialization_id": "materialization-test",
            "interaction_api_major": astra_server_types::AGENT_INTERACTION_API_MAJOR,
            "hostname": "host",
            "workspace_dir": "/workspace",
            "capabilities": edge_capabilities("edge-auth-order")
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    tokio::time::timeout(
        std::time::Duration::from_secs(2),
        registry.registration_started.notified(),
    )
    .await
    .expect("registration started");
    registry.release_registration.notify_one();
    tokio::time::timeout(
        std::time::Duration::from_secs(2),
        registry.claim_release_started.notified(),
    )
    .await
    .expect("claim release started");

    let first = tokio::time::timeout(std::time::Duration::from_secs(2), ws.next())
        .await
        .expect("auth response timeout")
        .expect("auth response frame")
        .expect("valid auth response");
    let Message::Text(first) = first else {
        panic!("first server application frame must be auth_ok");
    };
    let first: serde_json::Value = serde_json::from_str(&first).unwrap();
    assert_eq!(first["type"], "edge_auth_ok");

    // Keep release_registration permanently pending. The application data
    // plane must remain responsive while durable publication is reconciling.
    ws.send(Message::Text(
        json!({ "type": "edge_ping" }).to_string().into(),
    ))
    .await
    .expect("send ping while release is pending");
    let pong = tokio::time::timeout(std::time::Duration::from_secs(2), ws.next())
        .await
        .expect("pong timeout while release is pending")
        .expect("pong frame while release is pending")
        .expect("valid pong while release is pending");
    let pong: serde_json::Value = serde_json::from_str(&pong.into_text().unwrap()).unwrap();
    assert_eq!(pong["type"], "edge_pong");

    if wait_for_heartbeat {
        // Establish the socket with real time, then deterministically start a
        // fresh pending publication attempt just before heartbeat is due.
        tokio::time::pause();
        tokio::time::advance(std::time::Duration::from_secs(5)).await;
        // Advancing the clock only wakes timers; one yield does not guarantee
        // that the publication task has processed its timeout. Observe its
        // drop before jumping again, or the retry delay can start at t=29 and
        // race the heartbeat instead of holding the resource ahead of it.
        tokio::time::timeout(
            std::time::Duration::from_millis(100),
            registry.claim_release_dropped.notified(),
        )
        .await
        .expect("first publication attempt timed out before advancing to retry");
        tokio::time::advance(std::time::Duration::from_secs(24)).await;
        tokio::time::timeout(
            std::time::Duration::from_millis(100),
            registry.claim_release_started.notified(),
        )
        .await
        .expect("retry acquired the connection before heartbeat");
        tokio::time::advance(std::time::Duration::from_secs(1)).await;
        tokio::time::timeout(
            std::time::Duration::from_millis(100),
            registry.heartbeat_started.notified(),
        )
        .await
        .expect("heartbeat started while publication holds the connection");
        tokio::time::advance(std::time::Duration::from_secs(5)).await;
        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            registry.heartbeat_completed.notified(),
        )
        .await
        .expect("heartbeat must acquire the resource released by publication timeout");
        tokio::time::resume();
    }
    ws.close(None).await.expect("close websocket");
    tokio::time::timeout(
        std::time::Duration::from_secs(2),
        registry.unregister_completed.notified(),
    )
    .await
    .expect("durable unregister must complete after release cancellation");
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while observed_state
            .edge_connection_pool
            .has_connected_edge("test-user-1")
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("pending release future must be cancelled during disconnect cleanup");
    server.abort();
}

#[tokio::test]
async fn claim_loss_after_pool_commit_removes_the_unpublished_connection() {
    let registry = Arc::new(BlockingLeaseEdgeRegistry::with_claim_loss());
    let state = AppState::new(
        ServiceInfo::new("edge-claim-loss-test", "0.0.0-test", ""),
        Arc::new(StubHealthChecker),
    )
    .with_auth_service(Arc::new(StubAuthService))
    .with_edge_registry_service(registry.clone());
    let observed_state = state.clone();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, astra_runtime::build_app(state))
            .await
            .unwrap()
    });

    let (mut ws, _) = connect_async(ws_request(addr, "test-edge-token"))
        .await
        .expect("WS connect");
    ws.send(Message::Text(
        json!({
            "type": "edge_auth",
            "edge_agent_id": "edge-claim-loss",
            "materialization_id": "materialization-test",
            "interaction_api_major": astra_server_types::AGENT_INTERACTION_API_MAJOR,
            "hostname": "host",
            "workspace_dir": "/workspace",
            "capabilities": edge_capabilities("edge-claim-loss")
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    registry.registration_started.notified().await;
    registry.release_registration.notify_one();
    registry.claim_release_started.notified().await;

    assert!(
        observed_state
            .edge_connection_pool
            .has_connected_edge("test-user-1"),
        "the test must observe the post-pool-commit release window"
    );
    registry.claim_release_gate.notify_one();

    let first = ws.next().await.unwrap().unwrap();
    let first: astra_server_types::edge_ws_protocol::EdgeServerMessage =
        serde_json::from_str(&first.into_text().unwrap()).unwrap();
    assert!(matches!(
        first,
        astra_server_types::edge_ws_protocol::EdgeServerMessage::AuthOk { .. }
    ));
    let second = ws.next().await.unwrap().unwrap();
    let second: astra_server_types::edge_ws_protocol::EdgeServerMessage =
        serde_json::from_str(&second.into_text().unwrap()).unwrap();
    assert!(matches!(
        second,
        astra_server_types::edge_ws_protocol::EdgeServerMessage::Closing { .. }
    ));
    assert!(
        !observed_state
            .edge_connection_pool
            .has_connected_edge("test-user-1")
    );
    server.abort();
}

struct FailingEdgeRegistry;

#[async_trait]
impl astra_services::multi_agent::EdgeRegistryService for FailingEdgeRegistry {
    async fn register_or_update(
        &self,
        _user_id: &str,
        _edge_agent_id: &str,
        _edge_id_header: &str,
        _hostname: Option<&str>,
        _worktree_path: Option<&str>,
        _capabilities: Option<serde_json::Value>,
        _workspace_id: Option<&str>,
    ) -> Result<astra_services::multi_agent::EdgeAgentRecord, String> {
        Err("simulated DB failure".to_string())
    }

    async fn heartbeat(
        &self,
        _user_id: &str,
        _edge_agent_id: &str,
        _edge_id_header: &str,
        _registration_claim_id: Option<&str>,
    ) -> Result<(), astra_services::multi_agent::HeartbeatError> {
        Ok(())
    }

    async fn find_by_agent_id_and_workspace(
        &self,
        _edge_agent_id: &str,
        _workspace_id: Option<&str>,
    ) -> Result<Option<astra_services::multi_agent::EdgeAgentRecord>, String> {
        Ok(None)
    }

    async fn list_by_user(
        &self,
        _user_id: &str,
    ) -> Result<Vec<astra_services::multi_agent::EdgeAgentRecord>, String> {
        Ok(Vec::new())
    }

    async fn unregister_generation(
        &self,
        _user_id: &str,
        _edge_agent_id: &str,
        _edge_id_header: &str,
    ) -> Result<bool, String> {
        Ok(true)
    }
}

#[tokio::test]
async fn edge_ws_closes_unavailable_when_db_registration_fails() {
    let state = AppState::new(
        ServiceInfo::new("edge-b2-test", "0.0.0-test", ""),
        Arc::new(StubHealthChecker),
    )
    .with_auth_service(Arc::new(StubAuthService))
    .with_edge_registry_service(Arc::new(FailingEdgeRegistry));
    let state_clone = state.clone();
    let app = astra_runtime::build_app(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let (mut ws, _) = connect_async(ws_request(addr, "test-edge-token"))
        .await
        .expect("WS connect");
    ws.send(Message::Text(
        json!({
            "type": "edge_auth",
            "edge_agent_id": "edge-b2",
            "materialization_id": "materialization-test",
            "interaction_api_major": astra_server_types::AGENT_INTERACTION_API_MAJOR,
            "hostname": "host",
            "workspace_dir": "/workspace",
            "capabilities": edge_capabilities("edge-b2")
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();

    let response = ws.next().await.unwrap().unwrap();
    let Message::Close(Some(close)) = response else {
        panic!(
            "DB unavailability must close without permanently rejecting credentials: {response:?}"
        );
    };
    assert_eq!(
        close.code,
        tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode::Again
    );
    assert_eq!(close.reason, "edge registry unavailable");
    assert!(
        !state_clone
            .edge_connection_pool
            .has_connected_edge("test-user-1")
    );

    server.abort();
}

#[tokio::test]
async fn edge_ws_closes_unavailable_and_rolls_back_failed_finalization() {
    for outcome in [Err("private storage failure".to_string()), Ok(false)] {
        let mut registry = BlockingLeaseEdgeRegistry::new();
        registry.finalization_outcome = outcome;
        let registry = Arc::new(registry);
        let state = AppState::new(
            ServiceInfo::new("edge-finalize-failure", "0.0.0-test", ""),
            Arc::new(StubHealthChecker),
        )
        .with_auth_service(Arc::new(StubAuthService))
        .with_edge_registry_service(registry.clone());
        let observed = state.clone();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, astra_runtime::build_app(state))
                .await
                .unwrap()
        });
        let (mut ws, _) = connect_async(ws_request(addr, "test-edge-token"))
            .await
            .unwrap();
        ws.send(Message::Text(
            json!({
                "type": "edge_auth",
                "edge_agent_id": "edge-finalize-failure",
                "materialization_id": "materialization-test",
                "interaction_api_major": astra_server_types::AGENT_INTERACTION_API_MAJOR,
                "capabilities": edge_capabilities("edge-finalize-failure")
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
        registry.registration_started.notified().await;
        registry.release_registration.notify_one();
        let response = ws.next().await.unwrap().unwrap();
        let Message::Close(Some(close)) = response else {
            panic!("setup failure must close without a credential rejection: {response:?}");
        };
        assert_eq!(
            close.code,
            tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode::Again
        );
        assert_eq!(close.reason, "edge registry unavailable");
        assert_eq!(registry.rollback_count.load(Ordering::SeqCst), 1);
        assert!(
            !observed
                .edge_connection_pool
                .has_connected_edge("test-user-1")
        );
        server.abort();
    }
}

#[tokio::test(flavor = "current_thread")]
async fn release_outcome_unknown_is_reconciled_while_the_connection_is_alive() {
    let registry = Arc::new(BlockingLeaseEdgeRegistry::with_release_recovery());
    let state = AppState::new(
        ServiceInfo::new("edge-release-recovery-test", "0.0.0-test", ""),
        Arc::new(StubHealthChecker),
    )
    .with_auth_service(Arc::new(StubAuthService))
    .with_edge_registry_service(registry.clone());
    let observed_state = state.clone();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, astra_runtime::build_app(state))
            .await
            .unwrap()
    });

    let (mut ws, _) = connect_async(ws_request(addr, "test-edge-token"))
        .await
        .expect("WS connect");
    ws.send(Message::Text(
        json!({
            "type": "edge_auth",
            "edge_agent_id": "edge-release-recovery",
            "materialization_id": "materialization-test",
            "interaction_api_major": astra_server_types::AGENT_INTERACTION_API_MAJOR,
            "hostname": "host",
            "workspace_dir": "/workspace",
            "capabilities": edge_capabilities("edge-release-recovery")
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    registry.registration_started.notified().await;
    registry.release_registration.notify_one();

    let auth = ws.next().await.unwrap().unwrap();
    let auth: astra_server_types::edge_ws_protocol::EdgeServerMessage =
        serde_json::from_str(&auth.into_text().unwrap()).unwrap();
    assert!(matches!(
        auth,
        astra_server_types::edge_ws_protocol::EdgeServerMessage::AuthOk { .. }
    ));

    ws.send(Message::Text(
        json!({ "type": "edge_ping" }).to_string().into(),
    ))
    .await
    .expect("send readiness ping");
    let pong = ws
        .next()
        .await
        .expect("readiness pong frame")
        .expect("pong");
    let pong: astra_server_types::edge_ws_protocol::EdgeServerMessage =
        serde_json::from_str(&pong.into_text().unwrap()).unwrap();
    assert!(matches!(
        pong,
        astra_server_types::edge_ws_protocol::EdgeServerMessage::Pong { .. }
    ));

    tokio::time::pause();
    tokio::time::advance(std::time::Duration::from_secs(2)).await;
    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        while registry.release_attempts.load(Ordering::SeqCst) < 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("durable publication retry");
    tokio::time::resume();

    assert_eq!(registry.release_attempts.load(Ordering::SeqCst), 2);
    assert!(
        observed_state
            .edge_connection_pool
            .has_connected_edge("test-user-1"),
        "a transient release failure must converge without discarding the healthy socket"
    );
    ws.close(None).await.ok();
    server.abort();
}

// ── B3: heartbeat tick updates DB registry ────────────────────────────

#[derive(Default)]
struct RecordingEdgeRegistry {
    heartbeats: std::sync::Mutex<Vec<(String, String, String)>>,
    notify: tokio::sync::Notify,
    fail_heartbeats: bool,
    stalled_heartbeat_dropped: Option<tokio_util::sync::CancellationToken>,
}

#[async_trait]
impl astra_services::multi_agent::EdgeRegistryService for RecordingEdgeRegistry {
    async fn register_or_update(
        &self,
        user_id: &str,
        edge_agent_id: &str,
        edge_id_header: &str,
        hostname: Option<&str>,
        _worktree_path: Option<&str>,
        _capabilities: Option<serde_json::Value>,
        _workspace_id: Option<&str>,
    ) -> Result<astra_services::multi_agent::EdgeAgentRecord, String> {
        Ok(astra_services::multi_agent::EdgeAgentRecord {
            registry_id: "test-registry-id".to_string(),
            user_id: user_id.to_string(),
            edge_agent_id: edge_agent_id.to_string(),
            edge_id: edge_id_header.to_string(),
            hostname: hostname.map(str::to_string),
            worktree_path: None,
            capabilities: None,
            workspace_id: None,
            materialization_id: None,
            registered_at: "2024-01-01T00:00:00".to_string(),
            last_heartbeat_at: "2024-01-01T00:00:00".to_string(),
        })
    }

    async fn heartbeat(
        &self,
        user_id: &str,
        edge_agent_id: &str,
        edge_id_header: &str,
        _registration_claim_id: Option<&str>,
    ) -> Result<(), astra_services::multi_agent::HeartbeatError> {
        self.heartbeats.lock().unwrap().push((
            user_id.to_string(),
            edge_agent_id.to_string(),
            edge_id_header.to_string(),
        ));
        // Keep one completion permit when the heartbeat races ahead of the
        // assertion. `notify_waiters` would lose that signal when no waiter is
        // currently registered, turning this behavior test into a scheduler
        // timing test.
        self.notify.notify_one();
        if let Some(dropped) = &self.stalled_heartbeat_dropped {
            let _signal_on_drop = dropped.clone().drop_guard();
            std::future::pending().await
        } else if self.fail_heartbeats {
            Err(astra_services::multi_agent::HeartbeatError::StorageFailure(
                "persistent test failure".to_string(),
            ))
        } else {
            Ok(())
        }
    }

    async fn find_by_agent_id_and_workspace(
        &self,
        _edge_agent_id: &str,
        _workspace_id: Option<&str>,
    ) -> Result<Option<astra_services::multi_agent::EdgeAgentRecord>, String> {
        Ok(None)
    }

    async fn list_by_user(
        &self,
        _user_id: &str,
    ) -> Result<Vec<astra_services::multi_agent::EdgeAgentRecord>, String> {
        Ok(Vec::new())
    }

    async fn unregister_generation(
        &self,
        _user_id: &str,
        _edge_agent_id: &str,
        _edge_id_header: &str,
    ) -> Result<bool, String> {
        Ok(true)
    }
}

#[tokio::test]
async fn stalled_heartbeat_does_not_block_receipts_or_disconnect() {
    let dropped = tokio_util::sync::CancellationToken::new();
    let registry = Arc::new(RecordingEdgeRegistry {
        stalled_heartbeat_dropped: Some(dropped.clone()),
        ..Default::default()
    });
    let dispatch = Arc::new(TestEdgeDispatch::default());
    let (addr, state, server) =
        spawn_test_server_with_services(Some(dispatch.clone()), Some(registry.clone()), None).await;
    let edge = "edge-stalled-heartbeat";
    let mut socket = ws_auth(addr, edge, "host").await;
    ping_edge(&mut socket).await;
    let caller = start_direct_edge_call(&state, dispatch, edge, "host").await;
    let request = next_edge_message(&mut socket).await;

    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(31)).await;
    tokio::time::timeout(Duration::from_secs(1), registry.notify.notified())
        .await
        .expect("heartbeat started");
    tokio::time::resume();

    ping_edge(&mut socket).await;
    send_admission_rejection(&mut socket, &request).await;
    let ack = next_edge_message(&mut socket).await;
    assert_eq!(ack["type"], "edge_tool_result_ack");
    assert_eq!(ack["request_id"], request["request_id"]);
    assert_direct_rejection(caller).await;
    assert!(!dropped.is_cancelled(), "heartbeat must still be pending");

    socket.close(None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        dropped.cancelled().await;
        while state.edge_connection_pool.has_connected_edge("test-user-1") {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("disconnect must cancel the heartbeat and unpublish the generation");

    let mut replacement = ws_auth(addr, edge, "host").await;
    ping_edge(&mut replacement).await;
    replacement.close(None).await.unwrap();
    server.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn silent_edge_stops_renewing_while_a_healthy_runner_stays_online() {
    let registry = Arc::new(RecordingEdgeRegistry::default());
    let (addr, state, server) =
        spawn_test_server_with_services(None, Some(registry.clone()), None).await;
    let mut silent = ws_auth(addr, "silent", "host").await;
    let mut healthy = ws_auth(addr, "healthy", "host").await;
    ping_edge(&mut healthy).await;

    // Keep the silent socket open without sending anything after authentication.
    // Only advance virtual time between real I/O barriers.
    for _ in 0..4 {
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(31)).await;
        tokio::task::yield_now().await;
        tokio::time::resume();
        ping_edge(&mut healthy).await;
    }
    let closing = next_edge_message(&mut silent).await;
    assert_eq!(closing["type"], "edge_closing");
    assert_eq!(closing["reason"], "edge receive idle timeout");
    tokio::time::timeout(Duration::from_secs(1), async {
        while state
            .edge_connection_pool
            .find_user_edge_by_agent_and_workspace("test-user-1", "silent", None)
            .is_some()
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the silent socket must be unpublished");
    {
        let beats = registry.heartbeats.lock().unwrap();
        assert!(
            !beats.iter().any(|(_, agent, _)| agent == "silent"),
            "authentication bytes must not trigger a second lease write"
        );
        assert!(
            beats
                .iter()
                .filter(|(_, agent, _)| agent == "healthy")
                .count()
                >= 3
        );
    }
    let mut replacement = ws_auth(addr, "silent", "replacement").await;
    ping_edge(&mut replacement).await;
    server.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn persistent_heartbeat_storage_failure_opens_circuit_and_closes_connection() {
    let registry = Arc::new(RecordingEdgeRegistry {
        fail_heartbeats: true,
        ..Default::default()
    });
    let state = AppState::new(
        ServiceInfo::new("edge-heartbeat-budget-test", "0.0.0-test", ""),
        Arc::new(StubHealthChecker),
    )
    .with_auth_service(Arc::new(StubAuthService))
    .with_edge_registry_service(registry.clone());
    let app = astra_runtime::build_app(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let mut ws = ws_auth(addr, "edge-heartbeat-budget", "host").await;

    ws.send(Message::Text(
        json!({ "type": "edge_ping" }).to_string().into(),
    ))
    .await
    .unwrap();
    let _ = ws.next().await.expect("readiness frame").expect("pong");

    for attempt in 0..3 {
        tokio::time::pause();
        tokio::time::advance(std::time::Duration::from_secs(31)).await;
        tokio::time::timeout(Duration::from_secs(1), registry.notify.notified())
            .await
            .expect("live peer still attempts the heartbeat");
        tokio::time::resume();
        if attempt < 2 {
            ping_edge(&mut ws).await;
        }
    }

    let closing = tokio::time::timeout(std::time::Duration::from_secs(1), async {
        loop {
            let frame = ws.next().await.expect("server closes explicitly")?;
            if let Message::Text(text) = frame
                && let astra_server_types::edge_ws_protocol::EdgeServerMessage::Closing { reason } =
                    serde_json::from_str(&text).expect("typed edge server message")
            {
                break Ok::<_, tokio_tungstenite::tungstenite::Error>(reason);
            }
        }
    })
    .await
    .expect("heartbeat circuit breaker response")
    .expect("valid closing frame");
    assert_eq!(closing, "edge registry heartbeat unavailable");
    assert_eq!(registry.heartbeats.lock().unwrap().len(), 3);
    server.abort();
}

// ── F5: workspace_id from binding is stored in edge connection pool ───

#[tokio::test]
async fn edge_ws_stores_workspace_id_in_connection_pool() {
    let (addr, state, server) = spawn_binding_server("ws-edge-agent").await;

    // BindingAuthService returns workspace_id = "test-workspace".
    let resp = edge_auth_result(addr, "ws-edge-agent").await;
    assert_eq!(resp["type"], "edge_auth_ok", "auth must succeed: {resp}");

    // Pool must record the workspace_id from the binding so workspace-scoped
    // dispatch can route to this edge.
    let found = state
        .edge_connection_pool
        .find_edge_by_agent_id("ws-edge-agent", Some("test-workspace"));
    assert!(
        found.is_some(),
        "edge must be findable by workspace_id 'test-workspace'"
    );

    // A different workspace_id must not match (workspace authorization guard).
    let wrong_ws = state
        .edge_connection_pool
        .find_edge_by_agent_id("ws-edge-agent", Some("other-workspace"));
    assert!(
        wrong_ws.is_none(),
        "edge must not be accessible from a different workspace"
    );

    server.abort();
}
