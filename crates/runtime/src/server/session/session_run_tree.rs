use crate::server::run::lifecycle::run_state::{
    RunControlAction, RunStatus, durable_run_occupies_session, durable_run_owner_lease_is_live,
};
use crate::server::*;
use astra_server_types::{
    SESSION_RUN_TREE_SCHEMA_VERSION, SessionRunAction, SessionRunLifecycleStatus, SessionRunNode,
    SessionRunRuntimeFacts, SessionRunTreeSnapshot,
};
use astra_services::runs::{DurableRunRecord, validate_run_list_limit};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};

const DEFAULT_SESSION_RUN_NODE_LIMIT: u32 = 200;

#[derive(Debug, Deserialize)]
pub(crate) struct SessionRunTreeQuery {
    #[serde(default = "default_session_run_node_limit")]
    pub limit: u32,
}

fn default_session_run_node_limit() -> u32 {
    DEFAULT_SESSION_RUN_NODE_LIMIT
}

pub(crate) async fn get_session_run_tree_handler(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
    headers: HeaderMap,
    Query(query): Query<SessionRunTreeQuery>,
) -> Result<Json<SessionRunTreeSnapshot>, (StatusCode, Json<ErrorResponse>)> {
    let user = state.auth_service.current_user(&headers).await?;
    let session_id = state
        .session_service
        .resolve_owned_session_id(session_id, user.user_id.clone())
        .await?;
    let page = state
        .execution
        .run_lifecycle_service
        .list_session_runs(
            user.user_id,
            session_id.clone(),
            validate_run_list_limit(query.limit),
        )
        .await?;
    Ok(Json(build_session_run_tree_snapshot(session_id, page)?))
}

fn build_session_run_tree_snapshot(
    session_id: String,
    page: astra_services::runs::DurableSessionRunPage,
) -> Result<SessionRunTreeSnapshot, (StatusCode, Json<ErrorResponse>)> {
    let cancellation_requested = page
        .cancellation_requested_run_ids
        .into_iter()
        .collect::<HashSet<_>>();
    let mut durable_runs = page.runs;
    durable_runs.sort_by(|a, b| {
        a.depth
            .cmp(&b.depth)
            .then_with(|| a.created_at.cmp(&b.created_at))
            .then_with(|| a.run_id.cmp(&b.run_id))
    });
    let runs_by_id = durable_runs
        .iter()
        .map(|run| (run.run_id.as_str(), run))
        .collect::<HashMap<_, _>>();
    let run_execution_active = if durable_runs.iter().any(durable_run_occupies_session) {
        Some(true)
    } else if page.truncated {
        None
    } else {
        Some(false)
    };
    let mut effective_statuses = HashMap::new();
    let mut runs = Vec::with_capacity(durable_runs.len());
    for run in &durable_runs {
        let (status, inherited_control, _) = effective_run_status(
            run,
            &runs_by_id,
            &cancellation_requested,
            &mut effective_statuses,
            &mut HashSet::new(),
        )?;
        runs.push(project_run_node_with_status(run, status, inherited_control));
    }
    let revision_payload = serde_json::json!({
        "schema_version": SESSION_RUN_TREE_SCHEMA_VERSION,
        "session_id": &session_id,
        "node_limit": page.limit,
        "truncated": page.truncated,
        "run_execution_active": run_execution_active,
        "runs": &runs,
    });
    let canonical = astra_core::canonical_json_string(&revision_payload);
    let digest = Sha256::digest(canonical.as_bytes());

    Ok(SessionRunTreeSnapshot {
        schema_version: SESSION_RUN_TREE_SCHEMA_VERSION,
        session_id,
        snapshot_revision: format!("sha256:{digest:x}"),
        observed_at: chrono::Utc::now().to_rfc3339(),
        node_limit: page.limit,
        truncated: page.truncated,
        run_execution_active,
        runs,
    })
}

/// Hierarchical controls are declarations, not replicated mutable child state.
/// A root pause/cancel therefore projects to every visible descendant even
/// before any child has reached its next execution boundary. Terminal child
/// facts remain terminal and are never visually rewritten by later ancestor
/// controls.
fn effective_run_status(
    run: &DurableRunRecord,
    runs_by_id: &HashMap<&str, &DurableRunRecord>,
    cancellation_requested: &HashSet<String>,
    cache: &mut HashMap<String, (RunStatus, bool, bool)>,
    visiting: &mut HashSet<String>,
) -> Result<(RunStatus, bool, bool), (StatusCode, Json<ErrorResponse>)> {
    if let Some(status) = cache.get(&run.run_id) {
        return Ok(*status);
    }
    let local_status = RunStatus::from_durable_status(&run.status).ok_or_else(|| {
        error_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!(
                "durable run {} has unsupported lifecycle status {:?}",
                run.run_id, run.status
            ),
        )
    })?;
    let mut effective = (local_status, false);
    let mut cancellation_in_path = cancellation_requested.contains(&run.run_id);
    if let Some(parent_run_id) = run.parent_run_id.as_deref()
        && let Some(parent) = runs_by_id.get(parent_run_id)
    {
        if !visiting.insert(run.run_id.clone()) {
            return Err(error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!(
                    "durable run tree contains a lineage cycle at {}",
                    run.run_id
                ),
            ));
        }
        let (parent_status, parent_inherited_control, parent_cancelled) =
            effective_run_status(parent, runs_by_id, cancellation_requested, cache, visiting)?;
        visiting.remove(&run.run_id);
        cancellation_in_path |= parent_cancelled;
        if !local_status.is_terminal() {
            effective = if parent_cancelled {
                (RunStatus::Cancelled, true)
            } else if parent_status == RunStatus::Paused
                && (parent_inherited_control || parent.waiting_for.is_some())
            {
                (RunStatus::Paused, true)
            } else {
                effective
            };
        }
    }
    let result = (effective.0, effective.1, cancellation_in_path);
    cache.insert(run.run_id.clone(), result);
    Ok(result)
}

fn project_run_node_with_status(
    run: &DurableRunRecord,
    lifecycle_status: RunStatus,
    inherited_control: bool,
) -> SessionRunNode {
    let partial_interruption = lifecycle_status == RunStatus::Failed
        && astra_services::coordination::durable_agent_result_is_partial(run.error_code.as_deref());
    let status = match lifecycle_status {
        RunStatus::Running => SessionRunLifecycleStatus::Running,
        RunStatus::Waiting => SessionRunLifecycleStatus::Waiting,
        RunStatus::Paused => SessionRunLifecycleStatus::Paused,
        RunStatus::Completed => SessionRunLifecycleStatus::Completed,
        RunStatus::Delegated => SessionRunLifecycleStatus::Delegated,
        RunStatus::Failed if partial_interruption => SessionRunLifecycleStatus::Interrupted,
        RunStatus::Failed => SessionRunLifecycleStatus::Failed,
        RunStatus::Cancelled => SessionRunLifecycleStatus::Cancelled,
    };
    let available_actions = if inherited_control {
        matches!(lifecycle_status, RunStatus::Paused)
            .then_some(SessionRunAction::Cancel)
            .into_iter()
            .collect()
    } else if lifecycle_status == RunStatus::Paused && !durable_run_owner_lease_is_live(run) {
        vec![SessionRunAction::ContinueSession, SessionRunAction::Cancel]
    } else {
        lifecycle_status
            .available_control_actions()
            .map(|action| match action {
                RunControlAction::Pause => SessionRunAction::Pause,
                RunControlAction::Resume => SessionRunAction::Resume,
                RunControlAction::Cancel => SessionRunAction::Cancel,
            })
            .collect()
    };
    SessionRunNode {
        run_id: run.run_id.clone(),
        parent_run_id: run.parent_run_id.clone(),
        root_run_id: run.root_run_id.clone(),
        depth: run.depth,
        agent_id: run.agent_id.clone(),
        agent_name: run.agent_binding_name.clone(),
        status,
        waiting_for: (inherited_control && lifecycle_status == RunStatus::Paused)
            .then(|| "ancestor_paused".to_string())
            .or_else(|| run.waiting_for.clone()),
        error_code: run.error_code.clone(),
        error_message: if partial_interruption {
            astra_services::coordination::durable_agent_partial_reason(
                run.error_code.as_deref(),
                run.error_message.as_deref(),
            )
            .map(ToString::to_string)
        } else {
            run.error_message.clone()
        },
        run_event_high_watermark: run.last_event_idx,
        total_tool_calls: run.total_tool_calls,
        runtime: SessionRunRuntimeFacts {
            runtime_profile: run.runtime_profile.clone(),
            offering_id: run.model_offering_id.clone(),
            model_name: run.resolved_model_name.clone(),
            agent_binding_id: run.agent_binding_id.clone(),
            agent_binding_name: run.agent_binding_name.clone(),
            agent_binding_schema_version: run.agent_binding_schema_version.clone(),
            background: None,
            permission: None,
        },
        available_actions,
        created_at: run.created_at.clone(),
        updated_at: run.updated_at.clone(),
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use astra_core::{STATUS_CANCELLED, STATUS_COMPLETED, STATUS_DELEGATED, STATUS_PAUSED};
    use astra_services::auth::{
        SessionActivityCursor, SessionActivityRecord, SessionCreateRequestData, SessionListFilter,
        SessionListRecord, SessionRecord, SessionService, SessionUpdateRequestData,
    };
    use async_trait::async_trait;
    use axum::body::{self, Body};
    use axum::http::Request;
    use std::collections::HashMap;
    use std::sync::Arc;
    use tokio::sync::Mutex as TokioMutex;
    use tower::util::ServiceExt;

    fn run(run_id: &str, status: &str, depth: u32) -> DurableRunRecord {
        DurableRunRecord {
            opening: Default::default(),
            opening_hash: None,
            context_admission_hash: None,
            terminal_receipt_json: None,
            terminal_at: None,
            run_id: run_id.into(),
            user_id: "user-1".into(),
            session_id: "session-1".into(),
            parent_run_id: (depth > 0).then(|| "root".into()),
            root_run_id: Some("root".into()),
            ancestor_path: None,
            depth,
            delegation_id: None,
            agent_id: (depth > 0).then(|| "reviewer".into()),
            retry_of: None,
            retry_scope: None,
            status: status.into(),
            waiting_for: (status == STATUS_PAUSED).then(|| "user_resume".into()),
            owner_pod_id: None,
            owner_lease_expires_at: None,
            run_generation: 0,
            last_event_idx: 4,
            last_guidance_event_idx: -1,
            current_checkpoint: None,
            error_code: None,
            error_message: None,

            total_prompt_tokens: 0,
            total_completion_tokens: 0,
            total_tool_calls: depth,
            agent_binding_id: (depth > 0).then(|| "reviewer-v2".into()),
            agent_binding_name: (depth > 0).then(|| "Reviewer".into()),
            agent_binding_schema_version: (depth > 0).then(|| "2".into()),
            model_offering_id: (depth > 0).then(|| "offer-gpt-5".into()),
            resolved_model_name: (depth > 0).then(|| "gpt-5".into()),
            runtime_profile: Some("server".into()),
            start_request_fingerprint: None,
            work_binding: None,
            events: Vec::new(),
            created_at: format!("2026-07-11T00:00:0{depth}Z"),
            updated_at: format!("2026-07-11T00:01:0{depth}Z"),
        }
    }

    #[derive(Clone)]
    struct AlwaysHealthy;

    #[async_trait]
    impl HealthChecker for AlwaysHealthy {
        async fn database_healthy(&self) -> bool {
            true
        }
    }

    pub(in crate::server::session) struct OwnedSessionService {
        pub(in crate::server::session) allow: bool,
    }

    #[async_trait]
    impl SessionService for OwnedSessionService {
        async fn create_session(
            &self,
            _user_id: String,
            _request: SessionCreateRequestData,
        ) -> Result<SessionRecord, (StatusCode, Json<ErrorResponse>)> {
            unreachable!()
        }

        async fn list_sessions(
            &self,
            _filter: SessionListFilter,
        ) -> Result<SessionListRecord, (StatusCode, Json<ErrorResponse>)> {
            unreachable!()
        }

        async fn get_session(
            &self,
            session_id: String,
            user_id: String,
        ) -> Result<SessionRecord, (StatusCode, Json<ErrorResponse>)> {
            if !self.allow || user_id != "test-user" {
                return Err(error_response(
                    StatusCode::FORBIDDEN,
                    "session access denied",
                ));
            }
            Ok(SessionRecord {
                session_id,
                user_id,
                agent_id: None,
                title: None,
                metadata: serde_json::Map::new(),
                status: "active".into(),
                event_count: 0,
                created_at: "2026-07-11T00:00:00Z".into(),
                updated_at: None,
                ended_at: None,
            })
        }

        async fn update_session(
            &self,
            _session_id: String,
            _user_id: String,
            _request: SessionUpdateRequestData,
        ) -> Result<SessionRecord, (StatusCode, Json<ErrorResponse>)> {
            unreachable!()
        }

        async fn delete_session(
            &self,
            _session_id: String,
            _user_id: String,
        ) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
            unreachable!()
        }

        async fn get_session_activity(
            &self,
            _session_id: String,
            _user_id: String,
            _limit: u32,
            _cursor: Option<SessionActivityCursor>,
        ) -> Result<SessionActivityRecord, (StatusCode, Json<ErrorResponse>)> {
            unreachable!()
        }
    }

    async fn session_run_tree_test_app(allow_session: bool) -> axum::Router {
        let engine = crate::server::run::engine::RunEngine::new(Arc::new(
            astra_services::runs::InMemoryRunStateStore::new(),
        ));
        engine
            .start_run("root-run", "test-user", "session-1")
            .await
            .unwrap();
        engine
            .start_run_ext(
                "child-run",
                "test-user",
                "session-1",
                Some("root-run"),
                Some("delegation-1"),
                Some("reviewer"),
                None,
            )
            .await
            .unwrap();
        let lifecycle = crate::server::run::lifecycle::AgenticRunLifecycleService::new(
            astra_core::MatrixOneSettings::mock(),
            Arc::new(crate::FernetTokenEncryptor::new("0123456789abcdef").expect("test encryptor")),
            Arc::new(TokioMutex::new(HashMap::new())),
            engine,
        );
        let state = AppState::new(ServiceInfo::default(), Arc::new(AlwaysHealthy))
            .with_auth_service(Arc::new(astra_services::auth::StubAuthService))
            .with_session_service(Arc::new(OwnedSessionService {
                allow: allow_session,
            }))
            .with_run_lifecycle_service(Arc::new(lifecycle));
        crate::server::build_test_router(state)
    }

    #[test]
    fn run_occupancy_follows_durable_execution_not_display_status() {
        let mut root = run("root", STATUS_COMPLETED, 0);
        root.owner_pod_id = Some("pod".into());
        root.owner_lease_expires_at =
            Some((chrono::Utc::now() + chrono::Duration::minutes(1)).to_rfc3339());
        let mut page = astra_services::runs::DurableSessionRunPage {
            runs: vec![root],
            limit: 200,
            truncated: false,
            cancellation_requested_run_ids: Vec::new(),
            recovery_cancellation_run_ids: Vec::new(),
            recovery_next_cursor: None,
        };
        let leased = build_session_run_tree_snapshot("session-1".into(), page.clone()).unwrap();
        assert_eq!(leased.runs[0].status, SessionRunLifecycleStatus::Completed);
        assert_eq!(leased.run_execution_active, Some(true));

        // Lease release does not necessarily update the Run timestamp. The
        // observation revision must still change so the client can continue.
        page.runs[0].owner_pod_id = None;
        let released = build_session_run_tree_snapshot("session-1".into(), page.clone()).unwrap();
        assert_eq!(released.run_execution_active, Some(false));
        assert_ne!(leased.snapshot_revision, released.snapshot_revision);

        // A truncated page cannot prove that no unseen Run occupies the slot.
        page.truncated = true;
        let partial = build_session_run_tree_snapshot("session-1".into(), page.clone()).unwrap();
        assert_eq!(partial.run_execution_active, None);

        // An ancestor's cancellation changes the visible child status but
        // cannot make its still-running executor disappear from the fence.
        page.truncated = false;
        page.cancellation_requested_run_ids.push("root".into());
        page.runs.push(run("child", astra_core::STATUS_RUNNING, 1));
        let cancelled = build_session_run_tree_snapshot("session-1".into(), page).unwrap();
        assert_eq!(
            cancelled.runs[1].status,
            SessionRunLifecycleStatus::Cancelled
        );
        assert_eq!(cancelled.run_execution_active, Some(true));
    }

    #[test]
    fn projection_is_hierarchical_typed_and_revision_ignores_observation_time() {
        let page = astra_services::runs::DurableSessionRunPage {
            runs: vec![
                run("child", STATUS_PAUSED, 1),
                run("root", STATUS_COMPLETED, 0),
            ],
            limit: 200,
            truncated: false,
            cancellation_requested_run_ids: Vec::new(),
            recovery_cancellation_run_ids: Vec::new(),
            recovery_next_cursor: None,
        };
        let first = build_session_run_tree_snapshot("session-1".into(), page.clone()).unwrap();
        let second = build_session_run_tree_snapshot("session-1".into(), page).unwrap();

        assert_eq!(first.snapshot_revision, second.snapshot_revision);
        assert_eq!(first.runs[0].run_id, "root");
        assert_eq!(first.runs[1].parent_run_id.as_deref(), Some("root"));
        assert_eq!(first.runs[1].status, SessionRunLifecycleStatus::Paused);
        assert_eq!(
            first.runs[1].available_actions,
            vec![SessionRunAction::ContinueSession, SessionRunAction::Cancel]
        );
        let runtime = &first.runs[1].runtime;
        assert_eq!(runtime.runtime_profile.as_deref(), Some("server"));
        assert_eq!(runtime.offering_id.as_deref(), Some("offer-gpt-5"));
        assert_eq!(runtime.model_name.as_deref(), Some("gpt-5"));
        assert_eq!(runtime.agent_binding_id.as_deref(), Some("reviewer-v2"));
        assert_eq!(runtime.agent_binding_schema_version.as_deref(), Some("2"));
        assert!(runtime.permission.is_none());
    }

    #[test]
    fn delegated_projection_preserves_terminal_handoff_semantics() {
        let page = astra_services::runs::DurableSessionRunPage {
            runs: vec![run("delegated", STATUS_DELEGATED, 0)],
            limit: 200,
            truncated: false,
            cancellation_requested_run_ids: Vec::new(),
            recovery_cancellation_run_ids: Vec::new(),
            recovery_next_cursor: None,
        };

        let snapshot = build_session_run_tree_snapshot("session-1".into(), page).unwrap();
        assert_eq!(
            snapshot.runs[0].status,
            SessionRunLifecycleStatus::Delegated
        );
        assert!(snapshot.runs[0].available_actions.is_empty());
        assert!(snapshot.runs[0].status.is_terminal());
        assert_eq!(snapshot.runs[0].total_tool_calls, 0);
    }

    #[test]
    fn delegated_descendant_is_not_reopened_by_ancestor_control() {
        for ancestor_status in [STATUS_PAUSED, STATUS_CANCELLED] {
            let ancestor = run("root", ancestor_status, 0);
            let descendant = run("child", STATUS_DELEGATED, 1);
            let page = astra_services::runs::DurableSessionRunPage {
                runs: vec![descendant, ancestor],
                limit: 200,
                truncated: false,
                cancellation_requested_run_ids: Vec::new(),
                recovery_cancellation_run_ids: Vec::new(),
                recovery_next_cursor: None,
            };

            let snapshot = build_session_run_tree_snapshot("session-1".into(), page).unwrap();
            let descendant = snapshot
                .runs
                .iter()
                .find(|run| run.run_id == "child")
                .unwrap();
            assert_eq!(descendant.status, SessionRunLifecycleStatus::Delegated);
            assert!(descendant.available_actions.is_empty());
        }
    }

    #[test]
    fn projection_derives_parent_control_for_every_visible_descendant() {
        let mut root = run("root", STATUS_PAUSED, 0);
        root.waiting_for = Some("user_resume".into());
        let child = run("child", "running", 1);
        let mut grandchild = run("grandchild", "running", 2);
        grandchild.parent_run_id = Some("child".into());
        let page = astra_services::runs::DurableSessionRunPage {
            runs: vec![grandchild, child, root],
            limit: 200,
            truncated: false,
            cancellation_requested_run_ids: Vec::new(),
            recovery_cancellation_run_ids: Vec::new(),
            recovery_next_cursor: None,
        };

        let snapshot = build_session_run_tree_snapshot("session-1".into(), page).unwrap();
        assert_eq!(snapshot.runs[0].status, SessionRunLifecycleStatus::Paused);
        for node in &snapshot.runs[1..] {
            assert_eq!(node.status, SessionRunLifecycleStatus::Paused);
            assert_eq!(node.waiting_for.as_deref(), Some("ancestor_paused"));
            assert_eq!(node.available_actions, vec![SessionRunAction::Cancel]);
        }
    }

    #[test]
    fn projection_does_not_spread_nonblocking_parent_pause_to_descendants() {
        let mut root = run("root", STATUS_PAUSED, 0);
        root.waiting_for = None;
        let child = run("child", "running", 1);
        let page = astra_services::runs::DurableSessionRunPage {
            runs: vec![child, root],
            limit: 200,
            truncated: false,
            cancellation_requested_run_ids: Vec::new(),
            recovery_cancellation_run_ids: Vec::new(),
            recovery_next_cursor: None,
        };

        let snapshot = build_session_run_tree_snapshot("session-1".into(), page).unwrap();
        let root = snapshot
            .runs
            .iter()
            .find(|run| run.run_id == "root")
            .unwrap();
        let child = snapshot
            .runs
            .iter()
            .find(|run| run.run_id == "child")
            .unwrap();
        assert_eq!(root.status, SessionRunLifecycleStatus::Paused);
        assert_eq!(child.status, SessionRunLifecycleStatus::Running);
        assert!(
            child.waiting_for.is_none(),
            "a resumable parent checkpoint is not a pause command for its children"
        );
    }

    #[test]
    fn projection_propagates_only_requested_cancellation_to_live_children() {
        for requested in [false, true] {
            let root = run("root", STATUS_CANCELLED, 0);
            let mut child = run("child", "waiting", 1);
            child.waiting_for = Some("tool_approval".into());
            let page = astra_services::runs::DurableSessionRunPage {
                runs: vec![child, root],
                limit: 200,
                truncated: false,
                cancellation_requested_run_ids: if requested {
                    vec!["root".into()]
                } else {
                    Vec::new()
                },
                recovery_cancellation_run_ids: Vec::new(),
                recovery_next_cursor: None,
            };
            let snapshot = build_session_run_tree_snapshot("session-1".into(), page).unwrap();
            let child = snapshot
                .runs
                .iter()
                .find(|run| run.run_id == "child")
                .unwrap();
            assert_eq!(
                child.status,
                if requested {
                    SessionRunLifecycleStatus::Cancelled
                } else {
                    SessionRunLifecycleStatus::Waiting
                }
            );
        }
    }

    #[test]
    fn user_cancellation_crosses_a_terminal_intermediate_run() {
        for status in [STATUS_COMPLETED, STATUS_CANCELLED] {
            let root = run("root", STATUS_CANCELLED, 0);
            let parent = run("parent", status, 1);
            let mut child = run("child", "waiting", 2);
            child.parent_run_id = Some("parent".into());
            let page = astra_services::runs::DurableSessionRunPage {
                runs: vec![child, parent, root],
                limit: 200,
                truncated: false,
                cancellation_requested_run_ids: vec!["root".into()],
                recovery_cancellation_run_ids: Vec::new(),
                recovery_next_cursor: None,
            };
            let snapshot = build_session_run_tree_snapshot("session-1".into(), page).unwrap();
            let child = snapshot
                .runs
                .iter()
                .find(|run| run.run_id == "child")
                .unwrap();
            assert_eq!(child.status, SessionRunLifecycleStatus::Cancelled);
        }
    }

    #[test]
    fn projection_recovers_terminal_partial_child_as_interrupted() {
        let mut child = run("child", STATUS_FAILED, 1);
        child.error_code =
            Some(astra_services::coordination::AGENT_RESULT_PARTIAL_DURABLE_ERROR_CODE.to_string());
        child.error_message =
            Some("budget_exhausted: adaptive hard turn limit reached".to_string());
        let page = astra_services::runs::DurableSessionRunPage {
            runs: vec![child],
            limit: 200,
            truncated: false,
            cancellation_requested_run_ids: Vec::new(),
            recovery_cancellation_run_ids: Vec::new(),
            recovery_next_cursor: None,
        };

        let snapshot = build_session_run_tree_snapshot("session-1".into(), page).unwrap();
        assert_eq!(
            snapshot.runs[0].status,
            SessionRunLifecycleStatus::Interrupted
        );
        assert!(snapshot.runs[0].available_actions.is_empty());
        assert_eq!(
            snapshot.runs[0].error_message.as_deref(),
            Some("budget_exhausted: adaptive hard turn limit reached")
        );
    }

    #[test]
    fn invalid_durable_status_is_not_downgraded_to_a_display_guess() {
        let page = astra_services::runs::DurableSessionRunPage {
            runs: vec![run("broken", "mystery", 1)],
            limit: 200,
            truncated: false,
            cancellation_requested_run_ids: Vec::new(),
            recovery_cancellation_run_ids: Vec::new(),
            recovery_next_cursor: None,
        };
        let error = build_session_run_tree_snapshot("session-1".into(), page).unwrap_err();
        assert_eq!(error.0, StatusCode::INTERNAL_SERVER_ERROR);
    }

    #[tokio::test]
    async fn session_run_tree_route_returns_owned_typed_hierarchy() {
        let response = session_run_tree_test_app(true)
            .await
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/sessions/session-1/runs?limit=50")
                    .header("authorization", "Bearer test-token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = body::to_bytes(response.into_body(), 1024 * 1024)
            .await
            .unwrap();
        let snapshot: SessionRunTreeSnapshot = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(snapshot.session_id, "session-1");
        assert_eq!(snapshot.runs.len(), 2);
        let wire: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert!(
            wire["runs"].as_array().unwrap().iter().all(|run| run
                .get("total_tool_calls")
                .is_some_and(serde_json::Value::is_number)),
            "the V5 numeric field stays readable by existing clients"
        );
        #[derive(serde::Deserialize)]
        struct LegacyV5Snapshot {
            schema_version: u32,
            runs: Vec<LegacyV5Node>,
        }
        #[derive(serde::Deserialize)]
        struct LegacyV5Node {
            total_tool_calls: u32,
        }
        let legacy: LegacyV5Snapshot = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(legacy.schema_version, 5);
        assert!(legacy.runs.iter().all(|run| run.total_tool_calls == 0));
        assert_eq!(snapshot.runs[0].run_id, "root-run");
        assert_eq!(snapshot.runs[1].parent_run_id.as_deref(), Some("root-run"));
        assert_eq!(
            snapshot.runs[1].available_actions,
            vec![SessionRunAction::Pause, SessionRunAction::Cancel]
        );
    }

    #[tokio::test]
    async fn session_run_tree_route_rejects_cross_session_access_before_listing_runs() {
        let response = session_run_tree_test_app(false)
            .await
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/sessions/session-1/runs")
                    .header("authorization", "Bearer test-token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
    }
}
