//! `GET /service/edges/status?user_id=xxx` — service-to-service edge status.
//!
//! Allows trusted backend services (moi-backend) to query live edge connection
//! status for any user without needing a user session token. Auth is a static
//! shared secret configured via ASTRA_BACKEND_SERVICE_KEY environment variable.

use super::*;

pub(super) const SERVICE_KEY_ENV: &str = "ASTRA_BACKEND_SERVICE_KEY";

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    // Use a boolean inequality so the length mismatch contributes exactly 0 or 1
    // to diff — XOR-then-cast would truncate to 0 for lengths differing by 256.
    let mut diff: u8 = (a.len() != b.len()) as u8;
    let max = a.len().max(b.len());
    for i in 0..max {
        let av = *a.get(i).unwrap_or(&0);
        let bv = *b.get(i).unwrap_or(&0);
        diff |= av ^ bv;
    }
    diff == 0
}

pub(crate) fn backend_service_key() -> Option<String> {
    std::env::var(SERVICE_KEY_ENV)
        .ok()
        .filter(|key| !key.is_empty())
}

pub(super) fn check_service_auth(
    headers: &HeaderMap,
) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
    let expected = match backend_service_key() {
        Some(key) => key,
        None => {
            return Err(error_response(
                StatusCode::FORBIDDEN,
                "service endpoint not configured (ASTRA_BACKEND_SERVICE_KEY not set)",
            ));
        }
    };
    let provided = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .unwrap_or("");
    if !constant_time_eq(provided.as_bytes(), expected.as_bytes()) {
        return Err(error_response(
            StatusCode::UNAUTHORIZED,
            "invalid service key",
        ));
    }
    Ok(())
}

#[derive(serde::Deserialize)]
pub(crate) struct ServiceEdgeStatusQuery {
    pub user_id: String,
}

pub(crate) async fn edge_service_status_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<ServiceEdgeStatusQuery>,
) -> Result<Json<edge_status_handler::EdgeStatusResponse>, (StatusCode, Json<ErrorResponse>)> {
    check_service_auth(&headers)?;

    if query.user_id.trim().is_empty() {
        return Err(error_response(StatusCode::BAD_REQUEST, "user_id required"));
    }

    let records = state
        .execution
        .edge_registry_service
        .list_connected_by_user(&query.user_id)
        .await
        .map_err(|error| {
            tracing::warn!(
                target: "astra_runtime::edge_service_status",
                user_id = %query.user_id,
                %error,
                "edge registry unavailable"
            );
            error_response(StatusCode::SERVICE_UNAVAILABLE, "edge registry unavailable")
        })?;

    let edges = match records {
        Some(records) => records
            .into_iter()
            .map(|record| {
                let connected_secs = state
                    .edge_connection_pool
                    .connected_at_for_registry_generation(
                        &query.user_id,
                        &record.edge_agent_id,
                        &record.edge_id,
                    )
                    .map_or(0, |connected| connected.elapsed().as_secs());
                edge_status_handler::EdgeInfo {
                    connected_secs,
                    capabilities: record.capabilities,
                    edge_agent_id: record.edge_agent_id,
                    hostname: record.hostname,
                    workspace_dir: record.worktree_path,
                }
            })
            .collect(),
        None => state
            .edge_connection_pool
            .get_all_user_edges(&query.user_id)
            .into_iter()
            .map(|info| edge_status_handler::EdgeInfo {
                connected_secs: info.connected_at.elapsed().as_secs(),
                capabilities: info.capabilities,
                edge_agent_id: info.edge_agent_id,
                hostname: info.hostname,
                workspace_dir: info.workspace_dir,
            })
            .collect(),
    };
    Ok(Json(edge_status_handler::EdgeStatusResponse { edges }))
}
