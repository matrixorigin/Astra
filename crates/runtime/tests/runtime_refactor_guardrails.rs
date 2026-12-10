mod test_support;

use std::sync::Arc;

use astra_runtime::{AppState, HealthChecker, ServiceInfo, build_app, build_test_router};
use async_trait::async_trait;
use axum::{
    Router,
    body::Body,
    http::{Request, StatusCode},
};
use tower::util::ServiceExt;

#[derive(Clone)]
struct AlwaysHealthy;

#[async_trait]
impl HealthChecker for AlwaysHealthy {
    async fn database_healthy(&self) -> bool {
        true
    }
}

fn build_guardrail_state() -> AppState {
    AppState::new(ServiceInfo::default(), Arc::new(AlwaysHealthy))
        .with_auth_service(Arc::new(astra_services::auth::StubAuthService))
}

async fn request_status(router: Router, request: Request<Body>) -> StatusCode {
    router.oneshot(request).await.unwrap().status()
}

fn request(method: &str, path: &str, headers: &[(&str, &str)], body: Body) -> Request<Body> {
    let mut builder = Request::builder().method(method).uri(path);
    for (name, value) in headers {
        builder = builder.header(*name, *value);
    }
    builder.body(body).unwrap()
}

#[tokio::test]
async fn build_app_keeps_core_http_and_websocket_surfaces_registered() {
    let app = build_app(build_guardrail_state());

    let root = request_status(app.clone(), request("GET", "/", &[], Body::empty())).await;
    assert_eq!(root, StatusCode::OK);

    let health = request_status(app.clone(), request("GET", "/health", &[], Body::empty())).await;
    assert_eq!(health, StatusCode::OK);

    let metrics = request_status(app.clone(), request("GET", "/metrics", &[], Body::empty())).await;
    assert_eq!(metrics, StatusCode::OK);

    let chat_ws = request_status(app.clone(), request("GET", "/chat/ws", &[], Body::empty())).await;
    assert_ne!(chat_ws, StatusCode::NOT_FOUND);

    let edge_ws = request_status(app.clone(), request("GET", "/edge/ws", &[], Body::empty())).await;
    assert_ne!(edge_ws, StatusCode::NOT_FOUND);

    let chat_stream = request_status(
        app.clone(),
        request(
            "POST",
            "/chat/stream",
            &[
                ("authorization", "Bearer test-token"),
                ("content-type", "application/json"),
            ],
            Body::from("{}"),
        ),
    )
    .await;
    assert_ne!(chat_stream, StatusCode::NOT_FOUND);

    let chat_turn = request_status(
        app,
        request(
            "POST",
            "/chat/turn",
            &[
                ("authorization", "Bearer test-token"),
                ("content-type", "application/json"),
                ("x-astra-e2e-test-secret", "guardrail-secret"),
            ],
            Body::from("{}"),
        ),
    )
    .await;
    assert_eq!(
        chat_turn,
        StatusCode::NOT_FOUND,
        "the removed client-owned turn adapter must not remain routable"
    );

    let local_publish = request_status(
        build_app(build_guardrail_state()),
        request(
            "POST",
            "/sessions/guardrail-session/publish",
            &[
                ("authorization", "Bearer test-token"),
                ("content-type", "application/json"),
            ],
            Body::from("{}"),
        ),
    )
    .await;
    assert_eq!(
        local_publish,
        StatusCode::NOT_FOUND,
        "local journal publication must not reintroduce a second conversation authority"
    );

    let segment_upload = request_status(
        build_app(build_guardrail_state()),
        request(
            "POST",
            "/sessions/guardrail-session/context/segments:upload",
            &[
                ("authorization", "Bearer test-token"),
                ("content-type", "application/json"),
            ],
            Body::from("{}"),
        ),
    )
    .await;
    assert_eq!(
        segment_upload,
        StatusCode::NOT_FOUND,
        "Context content is committed with its manifest; standalone staging is retired"
    );

    let delegate = request_status(
        build_app(build_guardrail_state()),
        request(
            "POST",
            "/chat/runs/guardrail-run/delegate",
            &[
                ("authorization", "Bearer test-token"),
                ("content-type", "application/json"),
            ],
            Body::from("{}"),
        ),
    )
    .await;
    assert_ne!(delegate, StatusCode::NOT_FOUND);

    let chat_body_limit = astra_services::image_input::max_chat_body_bytes()
        .expect("default image configuration produces a valid chat body limit");
    let oversized_chat_stream = request_status(
        build_app(build_guardrail_state()),
        request(
            "POST",
            "/chat/stream",
            &[
                ("authorization", "Bearer test-token"),
                ("content-type", "application/json"),
            ],
            Body::from(vec![b'a'; chat_body_limit + 1]),
        ),
    )
    .await;
    assert_eq!(
        oversized_chat_stream,
        StatusCode::PAYLOAD_TOO_LARGE,
        "build_app must reject bodies above the configured request limit on /chat/stream"
    );

    let oversized_unrelated_route = request_status(
        build_app(build_guardrail_state()),
        request(
            "POST",
            "/agent-bindings",
            &[
                ("authorization", "Bearer test-token"),
                ("content-type", "application/json"),
            ],
            Body::from(vec![b'a'; 4 * 1024 * 1024 + 1]),
        ),
    )
    .await;
    assert_eq!(
        oversized_unrelated_route,
        StatusCode::PAYLOAD_TOO_LARGE,
        "unrelated routes must retain the global 4 MiB request body limit"
    );
}

#[tokio::test]
async fn build_test_router_keeps_core_routes_reachable_for_oneshot_tests() {
    let app = build_test_router(build_guardrail_state());

    let root = request_status(app.clone(), request("GET", "/", &[], Body::empty())).await;
    assert_eq!(root, StatusCode::OK);

    let health = request_status(app.clone(), request("GET", "/health", &[], Body::empty())).await;
    assert_eq!(health, StatusCode::OK);

    let chat_ws = request_status(app.clone(), request("GET", "/chat/ws", &[], Body::empty())).await;
    assert_ne!(chat_ws, StatusCode::NOT_FOUND);

    let edge_ws = request_status(app, request("GET", "/edge/ws", &[], Body::empty())).await;
    assert_ne!(edge_ws, StatusCode::NOT_FOUND);

    let runners = request_status(
        build_test_router(build_guardrail_state()),
        request(
            "GET",
            "/runners",
            &[("authorization", "Bearer test-token")],
            Body::empty(),
        ),
    )
    .await;
    assert_eq!(runners, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn build_test_router_keeps_representative_domain_routes_registered() {
    let app = build_test_router(build_guardrail_state());
    let auth_headers = &[("authorization", "Bearer test-token")];

    let admin_init = request_status(
        app.clone(),
        request("POST", "/admin/init", auth_headers, Body::empty()),
    )
    .await;
    assert_ne!(admin_init, StatusCode::NOT_FOUND);

    let skills = request_status(
        app.clone(),
        request("GET", "/skills", auth_headers, Body::empty()),
    )
    .await;
    assert_ne!(skills, StatusCode::NOT_FOUND);

    let evaluation = request_status(
        app.clone(),
        request("GET", "/evaluation/drift", auth_headers, Body::empty()),
    )
    .await;
    assert_eq!(evaluation, StatusCode::NOT_FOUND);

    let introspection = request_status(
        app.clone(),
        request("GET", "/introspection/skills", auth_headers, Body::empty()),
    )
    .await;
    assert_ne!(introspection, StatusCode::NOT_FOUND);

    let marketplace = request_status(
        app.clone(),
        request("GET", "/marketplace/installed", auth_headers, Body::empty()),
    )
    .await;
    assert_ne!(marketplace, StatusCode::NOT_FOUND);

    for (method, path, body) in [
        ("GET", "/preferences", ""),
        ("PUT", "/preferences/explain_mode", r#"{"value":"true"}"#),
    ] {
        for (headers, expected) in [
            (
                vec![("content-type", "application/json")],
                StatusCode::UNAUTHORIZED,
            ),
            (
                vec![
                    ("content-type", "application/json"),
                    ("authorization", "Bearer test-token"),
                ],
                StatusCode::SERVICE_UNAVAILABLE,
            ),
        ] {
            assert_eq!(
                request_status(
                    app.clone(),
                    request(method, path, &headers, Body::from(body))
                )
                .await,
                expected,
                "preference storage requires authentication and a configured pool"
            );
        }
    }
}

#[tokio::test]
async fn legacy_task_plan_and_todo_surfaces_are_not_routable() {
    let app = build_test_router(build_guardrail_state());
    let auth_headers = &[("authorization", "Bearer test-token")];
    for (method, path) in [
        ("GET", "/tasks"),
        ("POST", "/tasks"),
        ("POST", "/tasks:rpc"),
        ("GET", "/tasks/task-1/lease"),
        ("POST", "/tasks/task-1/lease/claim"),
        ("POST", "/tasks/task-1/lease/release"),
        ("POST", "/tasks/task-1/lease/renew"),
        // Retired lifecycle paths must not become runtime capabilities.
        ("GET", "/agent-jobs"),
        ("POST", "/agent-jobs/task-1/lease/claim"),
        ("GET", "/plans"),
        ("POST", "/plans"),
        ("POST", "/plans/plan-1/execute"),
        ("GET", "/sessions/session-1/todos"),
        ("POST", "/sessions/session-1/todos:execute"),
        ("GET", "/users/me/todos"),
    ] {
        let status = request_status(
            app.clone(),
            request(method, path, auth_headers, Body::empty()),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{method} {path}");
    }

    // `/skills/{skill_id}` is a live GET route, so the legacy client's POST
    // path is rejected by method routing rather than falling through to 404.
    let skills_test = request_status(
        app,
        request("POST", "/skills/test", auth_headers, Body::empty()),
    )
    .await;
    assert_eq!(skills_test, StatusCode::METHOD_NOT_ALLOWED);
}

#[tokio::test]
async fn retired_metadata_routes_are_not_registered() {
    let app = build_test_router(build_guardrail_state());
    let headers = &[
        ("authorization", "Bearer test-token"),
        ("content-type", "application/json"),
    ];
    for (method, path) in [
        ("POST", "/sandbox"),
        ("GET", "/sandbox"),
        ("GET", "/sandbox/example"),
        ("DELETE", "/sandbox/example"),
        ("POST", "/data-versioning/sandbox/example/checkpoint"),
        ("POST", "/marketplace/quality-report"),
        ("GET", "/marketplace/stats/example"),
        ("GET", "/marketplace/search"),
    ] {
        assert_eq!(
            request_status(
                app.clone(),
                request(method, path, headers, Body::from("{}"))
            )
            .await,
            StatusCode::NOT_FOUND,
            "{method} {path}"
        );
    }
    assert_ne!(
        request_status(app, request("GET", "/events", headers, Body::empty())).await,
        StatusCode::NOT_FOUND
    );
}
