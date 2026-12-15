use axum::routing::{delete, put};

use super::*;

async fn limit_chat_upload(
    axum::extract::State((permits, chat_body_limit)): axum::extract::State<(
        std::sync::Arc<tokio::sync::Semaphore>,
        usize,
    )>,
    mut request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    use axum::response::IntoResponse as _;
    let bytes = request
        .headers()
        .get(axum::http::header::CONTENT_LENGTH)
        .and_then(|len| len.to_str().ok()?.parse::<usize>().ok())
        .unwrap_or(chat_body_limit);
    if bytes > chat_body_limit {
        return chat_upload_too_large().into_response();
    }
    let weight = (2 * bytes.div_ceil(1024)).max(1) as u32;
    let Ok(_permit) = permits.try_acquire_many_owned(weight) else {
        return rejected_chat_attempt(crate::error_response_coded(
            axum::http::StatusCode::TOO_MANY_REQUESTS,
            "Too many chat uploads are in progress. Try again shortly.",
            "chat_ingress_busy",
        ))
        .into_response();
    };
    axum::extract::DefaultBodyLimit::max(bytes).apply(&mut request);
    next.run(request).await
}

pub(super) fn add_routes(router: Router<AppState>) -> Router<AppState> {
    let chat_body_limit = astra_services::image_input::max_chat_body_bytes()
        .unwrap_or_else(|error| panic!("invalid image body limit configuration: {error}"));
    // Both endpoints collect Bytes before normal run admission. Reserve body
    // space first, and apply the same limit to chunked and sized bodies.
    let permits = std::sync::Arc::new(tokio::sync::Semaphore::new(128 * 1024));
    let chat_ingress =
        axum::middleware::from_fn_with_state((permits, chat_body_limit), limit_chat_upload);
    router
        .route("/", get(meta_handlers::root_handler))
        .route("/live", get(meta_handlers::live_handler))
        .route("/ready", get(meta_handlers::ready_handler))
        .route("/health", get(meta_handlers::health_handler))
        .route("/metrics", get(meta_handlers::metrics_handler))
        .route("/auth/register", post(auth_handlers::auth_register_handler))
        .route("/auth/login", post(auth_handlers::auth_login_handler))
        .route("/auth/methods", get(auth_handlers::auth_methods_handler))
        .route(
            "/auth/uc/bootstrap",
            post(auth_handlers::auth_uc_bootstrap_handler),
        )
        .route(
            "/auth/memoria",
            post(auth_handlers::auth_memoria_handler)
                .delete(auth_handlers::auth_memoria_disconnect_handler),
        )
        .route(
            "/auth/browser-sessions",
            post(auth_handlers::auth_browser_session_handler),
        )
        .route("/auth/refresh", post(auth_handlers::auth_refresh_handler))
        .route("/auth/logout", post(auth_handlers::auth_logout_handler))
        .route(
            "/auth/reauthenticate",
            post(auth_handlers::auth_reauthenticate_handler)
                .get(auth_handlers::auth_reauthentication_options_handler),
        )
        .route("/auth/me", get(auth_handlers::auth_me_handler))
        .route(
            "/memory/store",
            post(auth_handlers::memory_proxy_store_handler),
        )
        .route(
            "/memory/retrieve",
            post(auth_handlers::memory_proxy_retrieve_handler),
        )
        .route(
            "/memory/list",
            get(auth_handlers::memory_proxy_list_handler),
        )
        .route(
            "/memory/search",
            post(auth_handlers::memory_proxy_search_handler),
        )
        .route(
            "/memory/purge",
            post(auth_handlers::memory_proxy_purge_handler),
        )
        .route(
            "/memory/expand/{memory_id}",
            get(auth_handlers::memory_proxy_expand_handler),
        )
        .route(
            "/memory/correct",
            post(auth_handlers::memory_proxy_correct_handler),
        )
        .route(
            "/memory/correct/{memory_id}",
            put(auth_handlers::memory_proxy_correct_by_id_handler),
        )
        .route(
            "/memory/feedback/{memory_id}",
            post(auth_handlers::memory_proxy_feedback_handler),
        )
        .route(
            "/memory/{memory_id}",
            delete(auth_handlers::memory_proxy_delete_by_id_handler),
        )
        .route(
            "/memory/profile",
            get(auth_handlers::memory_proxy_profile_handler),
        )
        .route(
            "/memory/reflect",
            post(auth_handlers::memory_proxy_reflect_handler),
        )
        .route(
            "/memory/snapshots",
            get(auth_handlers::memoria_proxy_snapshots_list_handler)
                .post(auth_handlers::memoria_proxy_snapshot_create_handler),
        )
        .route(
            "/memory/snapshots/{name}/rollback",
            post(auth_handlers::memoria_proxy_snapshot_rollback_handler),
        )
        .route(
            "/memory/snapshots/{name}/diff",
            get(auth_handlers::memoria_proxy_snapshot_diff_handler),
        )
        .route(
            "/memory/branches",
            get(auth_handlers::memoria_proxy_branches_list_handler)
                .post(auth_handlers::memoria_proxy_branch_create_handler),
        )
        .route(
            "/memory/branches/{name}/checkout",
            post(auth_handlers::memoria_proxy_branch_checkout_handler),
        )
        .route(
            "/memory/branches/{name}/merge",
            post(auth_handlers::memoria_proxy_branch_merge_handler),
        )
        .route(
            "/memory/branches/{name}/diff",
            get(auth_handlers::memoria_proxy_branch_diff_handler),
        )
        .route(
            "/memory/health",
            get(auth_handlers::memoria_proxy_health_handler),
        )
        .route(
            "/memory/governance",
            post(auth_handlers::memoria_proxy_governance_handler),
        )
        .route(
            "/memory/consolidate",
            post(auth_handlers::memoria_proxy_consolidate_handler),
        )
        .route(
            "/chat",
            post(chat_handlers::chat_handler).layer(chat_ingress.clone()),
        )
        .route(
            "/chat/stream",
            post(chat_handlers::chat_stream_handler).layer(chat_ingress),
        )
        .route(
            "/runtime/capabilities",
            get(capability_handlers::runtime_capabilities_handler),
        )
        .route(
            "/agent-bindings",
            post(agent_binding_handlers::create_agent_binding_handler),
        )
        .route(
            "/agent-bindings/{id}",
            get(agent_binding_handlers::get_agent_binding_handler),
        )
        .route(
            "/agent-bindings/{id}/disable",
            post(agent_binding_handlers::disable_agent_binding_handler),
        )
        .route(
            "/api/v1/mcp/register-or-update",
            post(mcp_handlers::register_or_update_handler),
        )
        .route(
            "/v1/chat/completions",
            post(completions::completions_handler),
        )
        .route(
            "/tools/result",
            post(edge::edge_callback_handlers::post_tool_result_handler),
        )
        .route(
            "/approval/respond",
            post(edge::edge_callback_handlers::post_approval_respond_authenticated_handler),
        )
        .route(
            "/user-prompts/respond",
            post(edge::edge_callback_handlers::post_user_prompt_respond_handler),
        )
        .route(
            "/provider-interactions/respond",
            post(edge::edge_callback_handlers::post_provider_interaction_respond_handler),
        )
        .route(
            "/tools/interactions/request",
            post(edge::edge_callback_handlers::post_tool_interaction_request_handler),
        )
        .route("/chat/ws", get(ws_handler::ws_chat_handler))
        .route("/edge/ws", get(edge::edge_ws_handler::edge_ws_handler))
        .route(
            "/edges/status",
            get(edge::edge_status_handler::edge_status_handler),
        )
        .route(
            "/service/edges/status",
            get(edge::edge_service_status_handler::edge_service_status_handler),
        )
        .route(
            "/service/edges/inference/preview",
            post(edge::runner_preview::serve)
                .layer(axum::extract::DefaultBodyLimit::max(16 * 1024)),
        )
        .route(
            "/service/edges/capacity",
            get(edge::edge_capacity_handler::describe_capacity)
                .post(edge::edge_capacity_handler::call_capacity)
                .layer(axum::extract::DefaultBodyLimit::max(
                    astra_server_types::edge_ws_protocol::MAX_EDGE_MESSAGE_BYTES,
                )),
        )
        .route(
            "/chat/actions/{action_id}",
            delete(crate::server::run::handlers::stop_chat_action_handler),
        )
        .route(
            "/chat/runs/{run_id}",
            get(crate::server::run::handlers::get_run_status_handler)
                .delete(crate::server::run::handlers::delete_run_handler),
        )
        .route(
            "/chat/runs/{run_id}/projection",
            get(crate::server::run::handlers::get_run_projection_handler),
        )
        .route(
            "/chat/runs/{run_id}/approval",
            get(crate::server::run::handlers::get_run_approval_handler),
        )
        .route(
            "/chat/runs/{run_id}/approvals",
            get(crate::server::run::handlers::get_root_approvals_handler),
        )
        .route(
            "/chat/runs/{run_id}/stream",
            get(crate::server::run::handlers::stream_run_handler),
        )
        .route(
            "/chat/runs/{run_id}/pause",
            post(crate::server::run::handlers::pause_run_handler),
        )
        .route(
            "/chat/runs/{run_id}/resume",
            post(crate::server::run::handlers::resume_run_handler),
        )
        .route(
            "/chat/runs/{run_id}/cancel",
            post(crate::server::run::handlers::cancel_run_handler)
                .get(crate::server::run::handlers::get_run_execution_settlement_handler),
        )
        .route(
            "/chat/runs/{run_id}/permission-mode",
            post(crate::server::run::handlers::request_permission_mode_handler)
                .get(crate::server::run::handlers::permission_mode_snapshot_handler),
        )
        .route(
            "/chat/runs/{run_id}/model",
            post(crate::server::run::handlers::request_run_model_handler)
                .get(crate::server::run::handlers::run_model_snapshot_handler),
        )
        .route(
            "/chat/runs/{run_id}/intents",
            post(crate::server::run::handlers::submit_run_user_intent_handler),
        )
        .route(
            "/chat/runs/{run_id}/intents/{intent_id}",
            get(crate::server::run::handlers::run_user_intent_status_handler),
        )
        .route(
            "/chat/runs/{run_id}/delegate",
            post(crate::server::delegation::handlers::delegate_run_handler),
        )
        .route(
            "/chat/runs/{run_id}/delegations",
            get(crate::server::delegation::handlers::list_delegations_handler),
        )
        .route(
            "/chat/runs/{run_id}/delegations/pause",
            post(crate::server::delegation::handlers::pause_delegations_handler),
        )
        .route(
            "/chat/runs/{run_id}/delegations/resume",
            post(crate::server::delegation::handlers::resume_delegations_handler),
        )
        .route(
            "/chat/session/{session_id}/reflect",
            get(reflect_handlers::reflect_session_handler),
        )
        .route(
            "/chat/session/{session_id}/decision-trace",
            get(reflect_handlers::decision_trace_handler),
        )
        .route(
            "/agents/edge/heartbeat",
            post(edge::edge_callback_handlers::post_agents_edge_heartbeat_handler),
        )
        .route(
            "/agents/edge",
            post(edge::edge_callback_handlers::post_agents_edge_register_handler),
        )
}

#[cfg(test)]
mod image_ingress_tests {
    use super::limit_chat_upload;
    use crate::server::chat_handlers::ChatBody;
    use axum::{
        Router,
        body::Body,
        http::{Request, StatusCode},
        middleware::from_fn_with_state,
        routing::post,
    };
    use std::sync::Arc;
    use tokio::sync::Semaphore;
    use tower::ServiceExt as _;

    async fn assert_rejected(response: axum::response::Response, status: StatusCode, code: &str) {
        assert_eq!(response.status(), status);
        let bytes = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .unwrap();
        let error: astra_core::ErrorResponse = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(error.error_code.as_deref(), Some(code));
        assert_eq!(
            error.metadata.unwrap()["attempt_admission_state"],
            "rejected"
        );
    }

    #[tokio::test]
    async fn image_ingress_reserves_before_collection_and_releases_afterwards() {
        let permits = Arc::new(Semaphore::new(2));
        let layer = from_fn_with_state((permits.clone(), 1024usize), limit_chat_upload);
        let app = Router::new()
            .route(
                "/chat",
                post(|_: ChatBody| async { StatusCode::OK }).layer(layer.clone()),
            )
            .route(
                "/chat/stream",
                post(|_: ChatBody| async { StatusCode::OK }).layer(layer),
            );
        let call = |path, bytes| {
            Request::post(path)
                .header("content-length", bytes)
                .body(Body::from("x"))
                .unwrap()
        };
        let busy = permits.acquire().await.unwrap();
        assert_rejected(
            app.clone().oneshot(call("/chat", "1")).await.unwrap(),
            StatusCode::TOO_MANY_REQUESTS,
            "chat_ingress_busy",
        )
        .await;
        drop(busy);
        assert_eq!(
            app.clone()
                .oneshot(call("/chat", "1"))
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        assert_eq!(
            app.clone()
                .oneshot(call("/chat/stream", "1"))
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        let chunked = Request::post("/chat/stream")
            .body(Body::from(vec![0; 1025]))
            .unwrap();
        assert_rejected(
            app.clone().oneshot(chunked).await.unwrap(),
            StatusCode::PAYLOAD_TOO_LARGE,
            "chat_request_too_large",
        )
        .await;
        assert_rejected(
            app.oneshot(call("/chat/stream", "1025")).await.unwrap(),
            StatusCode::PAYLOAD_TOO_LARGE,
            "chat_request_too_large",
        )
        .await;
    }
}
