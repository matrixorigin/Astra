use super::*;

pub(crate) async fn inject_effective_runtime_context(
    state: &AppState,
    principal: &AuthPrincipal,
    request: &mut astra_services::runs::ChatRequestData,
) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
    request.execution_authentication = principal.execution_authentication_provenance();
    request.model_catalog_reader = Some(
        astra_services::models::AuthorizedModelCatalogReader::with_cache(
            state.model_service.clone(),
            state.auth_service.clone(),
            principal.clone(),
            state.model_catalog_cache.clone(),
        ),
    );
    if principal.is_provider_authorized_request() {
        request.provider_runtime_authorized = true;
        if let AuthPrincipalOrigin::ProviderAuthorizedRequest(ctx) = &principal.origin {
            request.provider_run_owner = Some(astra_services::runs::ProviderRunOwner {
                provider_id: ctx.provider_id.clone(),
                provider_scope_id: ctx.provider_scope_id.clone(),
            });
        }
        if principal.is_runner_terminal() {
            restrict_runner_terminal(request)?;
        }
        if principal.is_edge_registration() || principal.is_runner_terminal() {
            hydrate_external_runtime_context(state, principal, request).await?;
        }
        return apply_provider_supplied_runtime_context(request);
    }
    reject_unauthorized_capability_descriptors(request)
}

/// The terminal selects a model, never a workspace, executor, or agent.
fn restrict_runner_terminal(
    request: &mut astra_services::runs::ChatRequestData,
) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
    use astra_services::runs::{
        ExecutionPolicyRequest, SkillAutoRouteExecutionPolicy, TurnIntentExecutionPolicy,
    };
    if request.executor_binding.is_some()
        || request.workspace_binding.is_some()
        || request.edge_executor_id.is_some()
    {
        return Err(error_response_coded(
            StatusCode::FORBIDDEN,
            "Runner terminal requests cannot select a workspace or executor",
            "runner_terminal_executor_forbidden",
        ));
    }
    if request.agent_id.is_some()
        || request.agent_binding.is_some()
        || !request.agent_bindings.is_empty()
    {
        return Err(error_response_coded(
            StatusCode::FORBIDDEN,
            "Runner terminal sessions are limited to standalone Astra",
            "runner_terminal_agent_forbidden",
        ));
    }
    request.allow_tools = Some(Vec::new());
    request.allow_skills = Some(Vec::new());
    request.enabled_tools = None;
    request.execution_policy = ExecutionPolicyRequest {
        turn_intent: TurnIntentExecutionPolicy::FixedDefault,
        skill_auto_route: SkillAutoRouteExecutionPolicy::Disabled,
        ..Default::default()
    };
    Ok(())
}

async fn hydrate_external_runtime_context(
    state: &AppState,
    principal: &AuthPrincipal,
    request: &mut astra_services::runs::ChatRequestData,
) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
    let requested_model_id = request
        .model_selection
        .as_ref()
        .map(|selection| selection.offering_id.clone())
        .ok_or_else(|| {
            error_response_coded(
                StatusCode::BAD_REQUEST,
                "model_selection.offering_id is required",
                "model_selection_missing",
            )
        })?;
    let mut context = state
        .auth_service
        .external_runtime_context_by_scope(
            principal,
            astra_services::ExternalRuntimeContextRequestData {
                requested_model_id,
                requested_tool_ids: request.allow_tools.clone().unwrap_or_default(),
                requested_skill_ids: request.allow_skills.clone().unwrap_or_default(),
                requested_knowledge_base_ids: Vec::new(),
            },
        )
        .await?;
    if let Some(requested) = request.allow_tools.as_deref() {
        request.allow_tools = Some(effective_allowed_tool_ids(
            requested,
            context
                .runtime_scope
                .allowed_tools
                .iter()
                .map(|tool| tool.id.as_str()),
        ));
    }
    if principal.is_runner_terminal() {
        // The provider can return workspace-wide capabilities. Keep only
        // the selected model gateway before projecting any runtime bindings.
        context.capability_descriptors =
            astra_services::auth::external::ExternalRuntimeCapabilityDescriptors {
                model_gateway: context.capability_descriptors.model_gateway,
                ..Default::default()
            };
    } else if request.executor_binding.as_ref().is_some_and(|binding| {
        binding.kind == astra_services::runs::ExecutorBindingRequestKind::EdgeAgent
            && binding.transport == Some(astra_services::runs::ToolTransportKindRequest::EdgeLedger)
    }) {
        // Optional WS capacity is not authority for the selected CLI lane.
        context.capability_descriptors.edge_agent = None;
    }
    let authorization = context.runtime_auth.authorization.clone();
    request.model_selection = Some(context.selected_model.to_model_selection());
    request.resolved_model_selection = Some(context.selected_model.to_resolved_model_selection());
    request.admitted_model_execution = None;
    request.runtime_auth = Some(context.runtime_auth.to_runtime_auth_request());
    request.capability_descriptors = Some(context.capability_descriptors.to_request_descriptors());
    request.runtime_system_prompt = context.runtime_system_prompt;
    request.runtime_profile = None;
    request.runtime_mcp_bindings.clear();
    request.runtime_skill_binding = None;
    if let Some(mcp) = context.capability_descriptors.mcp {
        request.runtime_profile =
            Some(astra_services::runs::RuntimeProfileRequest::RequestScopedRuntimeMcp);
        request.runtime_mcp_bindings = vec![mcp.into_runtime_mcp_binding(authorization.clone())];
    }
    if !request
        .allow_skills
        .as_deref()
        .unwrap_or_default()
        .is_empty()
        && let Some(skills) = context.capability_descriptors.skills
    {
        request.runtime_skill_binding = Some(skills.into_runtime_skill_binding(authorization));
    }
    Ok(())
}

#[cfg(test)]
async fn inject_edge_registration_runtime_context_body(
    state: &AppState,
    principal: &AuthPrincipal,
    body: Bytes,
) -> Result<Bytes, (StatusCode, Json<ErrorResponse>)> {
    let mut value: serde_json::Value = serde_json::from_slice(&body).map_err(|error| {
        error_response(
            StatusCode::BAD_REQUEST,
            format!("chat turn request body must be JSON for edge runtime context: {error}"),
        )
    })?;
    let object = value.as_object_mut().ok_or_else(|| {
        error_response(
            StatusCode::BAD_REQUEST,
            "chat turn request body must be a JSON object for edge runtime context",
        )
    })?;
    // Strip any caller-supplied runtime context fields. Edge-registration tokens
    // are not allowed to provide runtime auth, capability descriptors, or
    // runtime bindings directly; the provider issues all of these below.
    object.remove("runtime_auth");
    object.remove("capability_descriptors");
    object.remove("runtime_profile");
    object.remove("runtime_mcp_bindings");
    object.remove("runtime_skill_binding");
    object.remove("stable_runtime_system_prompt");
    object.remove("runtime_system_prompt");

    let requested_model_id = match object
        .get("model_selection")
        .and_then(|selection| selection.get("offering_id"))
        .and_then(serde_json::Value::as_str)
        .map(str::to_string)
    {
        Some(id) => id,
        None => {
            return Err(error_response(
                StatusCode::BAD_REQUEST,
                "edge chat turn request must specify model_selection.offering_id",
            ));
        }
    };
    // Replace caller-supplied selection wholesale with the provider-issued,
    // authenticated effective Offering below.
    object.remove("model_selection");
    object.remove("resolved_model_selection");
    let requested_tool_ids = string_array_field(object, "allow_tools")?;
    let requested_skill_ids = string_array_field(object, "allow_skills")?;
    let t0 = std::time::Instant::now();
    tracing::info!("astra_timing: issue_runtime_context started (edge-jwt path)");
    let context = state
        .auth_service
        .external_runtime_context_by_scope(
            principal,
            astra_services::ExternalRuntimeContextRequestData {
                requested_model_id,
                requested_tool_ids: requested_tool_ids.clone(),
                requested_skill_ids: requested_skill_ids.clone(),
                requested_knowledge_base_ids: Vec::new(),
            },
        )
        .await?;
    tracing::info!(
        elapsed_ms = t0.elapsed().as_millis(),
        "astra_timing: issue_runtime_context completed (edge-jwt path)"
    );
    let authorization = context.runtime_auth.authorization.clone();
    let model_selection = context.selected_model.to_model_selection();
    let resolved_model_selection = context.selected_model.to_resolved_model_selection();
    let runtime_auth = context.runtime_auth.to_runtime_auth_request();
    let allowed_tool_ids = effective_allowed_tool_ids(
        &requested_tool_ids,
        context
            .runtime_scope
            .allowed_tools
            .iter()
            .map(|tool| tool.id.as_str()),
    );
    // The provider grant may narrow the caller's request but must never broaden
    // it. Persist the effective intersection into the request consumed by the
    // rest of Astra's tool admission pipeline.
    object.insert(
        "allow_tools".to_string(),
        serde_json::to_value(allowed_tool_ids).map_err(internal_error)?,
    );
    if let Some(runtime_system_prompt) = context.runtime_system_prompt {
        object.insert(
            "runtime_system_prompt".to_string(),
            serde_json::Value::String(runtime_system_prompt),
        );
    }
    object.insert(
        "model_selection".to_string(),
        serde_json::to_value(&model_selection).map_err(internal_error)?,
    );
    object.insert(
        "resolved_model_selection".to_string(),
        serde_json::to_value(&resolved_model_selection).map_err(internal_error)?,
    );
    object.insert(
        "runtime_auth".to_string(),
        serde_json::to_value(&runtime_auth).map_err(internal_error)?,
    );
    object.insert(
        "capability_descriptors".to_string(),
        serde_json::to_value(context.capability_descriptors.to_request_descriptors())
            .map_err(internal_error)?,
    );
    if let Some(mcp) = context.capability_descriptors.mcp {
        object.insert(
            "runtime_profile".to_string(),
            serde_json::Value::String("request_scoped_runtime_mcp".to_string()),
        );
        object.insert(
            "runtime_mcp_bindings".to_string(),
            serde_json::to_value(vec![mcp.into_runtime_mcp_binding(authorization.clone())])
                .map_err(internal_error)?,
        );
    }
    if !requested_skill_ids.is_empty() {
        if let Some(skills) = context.capability_descriptors.skills {
            object.insert(
                "runtime_skill_binding".to_string(),
                serde_json::json!({
                    "id": skills.id,
                    "url": skills.endpoint_url,
                    "authorization": authorization,
                }),
            );
        }
    }
    serde_json::to_vec(&value)
        .map(Bytes::from)
        .map_err(internal_error)
}

fn effective_allowed_tool_ids<'a>(
    requested_tool_ids: &[String],
    provider_allowed_tool_ids: impl IntoIterator<Item = &'a str>,
) -> Vec<String> {
    use crate::server::run::lifecycle::normalize_allowlist_entry;
    let provider_allowed_tool_ids = provider_allowed_tool_ids
        .into_iter()
        .filter_map(|id| normalize_allowlist_entry(id, "allow_tools").ok())
        .collect::<std::collections::HashSet<_>>();
    requested_tool_ids
        .iter()
        .filter(
            |tool_id| match normalize_allowlist_entry(tool_id, "allow_tools") {
                Ok(id) => provider_allowed_tool_ids.contains(&id),
                // Preserve malformed input for canonical validation; do not erase
                // its original error by silently turning it into an empty grant.
                Err(_) => true,
            },
        )
        .cloned()
        .collect()
}

#[cfg(test)]
fn string_array_field(
    object: &serde_json::Map<String, serde_json::Value>,
    field: &str,
) -> Result<Vec<String>, (StatusCode, Json<ErrorResponse>)> {
    let Some(value) = object.get(field) else {
        return Ok(Vec::new());
    };
    if value.is_null() {
        return Ok(Vec::new());
    }
    let array = value.as_array().ok_or_else(|| {
        error_response(
            StatusCode::BAD_REQUEST,
            format!("{field} must be an array of string ids"),
        )
    })?;
    array
        .iter()
        .map(|item| {
            item.as_str().map(ToOwned::to_owned).ok_or_else(|| {
                error_response(
                    StatusCode::BAD_REQUEST,
                    format!("{field} must contain only string ids"),
                )
            })
        })
        .collect()
}

fn apply_provider_supplied_runtime_context(
    request: &mut astra_services::runs::ChatRequestData,
) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
    let Some(descriptors) = request.capability_descriptors.as_ref() else {
        if request.runtime_auth.is_some() {
            return Err(error_response_coded(
                StatusCode::BAD_REQUEST,
                "provider-authorized runtime_auth requires capability_descriptors",
                "provider_runtime_context_required",
            ));
        }
        return Ok(());
    };
    let authorization = request
        .runtime_auth
        .as_ref()
        .map(|runtime_auth| runtime_auth.authorization.clone())
        .ok_or_else(|| {
            error_response_coded(
                StatusCode::BAD_REQUEST,
                "runtime_auth.authorization is required with capability_descriptors",
                "agent_binding_runtime_auth_missing",
            )
        })?;
    let agent_binding_mode = request.has_agent_binding_runtime();
    if let Some(mcp) = descriptors.mcp.as_ref() {
        astra_services::auth::provider_request::validate_runtime_capability_descriptor(mcp, "mcp")?;
        if !agent_binding_mode {
            request.runtime_profile =
                Some(astra_services::runs::RuntimeProfileRequest::RequestScopedRuntimeMcp);
            request.runtime_mcp_bindings = vec![astra_services::runs::RuntimeMcpBindingRequest {
                id: mcp.id.clone(),
                transport: mcp.transport.clone(),
                url: mcp.endpoint_url.clone(),
                auth_token: Some(authorization.clone()),
                headers: std::collections::HashMap::new(),
            }];
        }
    }
    if let Some(skills) = descriptors.skills.as_ref() {
        astra_services::auth::provider_request::validate_runtime_capability_descriptor(
            skills, "skills",
        )?;
        if !agent_binding_mode {
            request
                .forward_headers
                .insert("authorization".to_string(), authorization.clone());
            request.runtime_skill_binding =
                Some(astra_services::runs::RuntimeSkillBindingRequest {
                    id: skills.id.clone(),
                    url: skills.endpoint_url.clone(),
                    authorization,
                });
        }
    }
    if let Some(model_gateway) = descriptors.model_gateway.as_ref() {
        astra_services::auth::provider_request::validate_runtime_capability_descriptor(
            model_gateway,
            "model_gateway",
        )?;
    }
    Ok(())
}

fn reject_unauthorized_capability_descriptors(
    request: &astra_services::runs::ChatRequestData,
) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
    // The legacy singular agent_binding field remains on its existing auth
    // path during the protocol migration. The new Binding Set and stable
    // runtime policy are provider-owned inputs and require provider auth.
    if request.capability_descriptors.is_some()
        || request.stable_runtime_system_prompt.is_some()
        || !request.agent_bindings.is_empty()
    {
        return Err(provider_runtime_authorization_required());
    }
    Ok(())
}

fn provider_runtime_authorization_required() -> (StatusCode, Json<ErrorResponse>) {
    error_response_coded(
        StatusCode::BAD_REQUEST,
        "capability_descriptors require provider request authentication",
        "provider_runtime_context_required",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use astra_services::auth::{AuthPrincipalOrigin, AuthProviderAuthorizedRequestContext};
    use axum::http::StatusCode;

    struct AlwaysHealthy;
    #[async_trait::async_trait]
    impl HealthChecker for AlwaysHealthy {
        async fn database_healthy(&self) -> bool {
            true
        }
    }

    struct StubEdgeAuth;
    #[async_trait::async_trait]
    impl AuthService for StubEdgeAuth {
        async fn register(
            &self,
            _req: AuthRegisterRequestData,
        ) -> Result<AuthUserRecord, (StatusCode, axum::Json<ErrorResponse>)> {
            unreachable!()
        }
        async fn login(
            &self,
            _req: AuthLoginRequestData,
        ) -> Result<AuthTokenRecord, (StatusCode, axum::Json<ErrorResponse>)> {
            unreachable!()
        }
        async fn refresh(
            &self,
            _req: AuthRefreshRequestData,
        ) -> Result<AuthTokenRecord, (StatusCode, axum::Json<ErrorResponse>)> {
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
            _headers: &axum::http::HeaderMap,
        ) -> Result<AuthUserRecord, (StatusCode, axum::Json<ErrorResponse>)> {
            unreachable!()
        }

        async fn external_runtime_context_by_scope(
            &self,
            _principal: &AuthPrincipal,
            request: astra_services::ExternalRuntimeContextRequestData,
        ) -> Result<
            astra_services::ExternalRuntimeContextResponse,
            (StatusCode, axum::Json<ErrorResponse>),
        > {
            use astra_services::auth::external::{
                ExternalCatalogTool, ExternalRuntimeAuthResponse,
                ExternalRuntimeCapabilityDescriptor, ExternalRuntimeCapabilityDescriptors,
                ExternalRuntimeScopeResponse, ExternalSelectedModelResponse,
            };

            assert_eq!(request.requested_model_id, "model-requested");
            assert_eq!(request.requested_tool_ids, ["bash", "read_file"]);
            Ok(astra_services::ExternalRuntimeContextResponse {
                selected_model: ExternalSelectedModelResponse {
                    id: "model-requested".to_string(),
                    model: "provider-model".to_string(),
                    source_identity: None,
                },
                runtime_auth: ExternalRuntimeAuthResponse {
                    auth_type: "moi_runtime_grant".to_string(),
                    authorization: "Bearer runtime-grant".to_string(),
                    expires_at: "2026-07-21T00:00:00Z".to_string(),
                },
                capability_descriptors: ExternalRuntimeCapabilityDescriptors {
                    model_gateway: Some(ExternalRuntimeCapabilityDescriptor {
                        id: "model-gateway".into(),
                        descriptor_type: "model_gateway".into(),
                        transport: "http".into(),
                        endpoint_url: "http://127.0.0.1:9/v1/chat/completions".into(),
                        protocol: "openai_chat_completions".into(),
                        semantic_read: None,
                        model_context_window: Some(128_000),
                        metadata: Default::default(),
                    }),
                    edge_agent: Some(ExternalRuntimeCapabilityDescriptor {
                        id: "edge-test".to_string(),
                        descriptor_type: "edge_agent".to_string(),
                        transport: "edge_ws".to_string(),
                        endpoint_url: "https://moi.example/agent-executors/authorize-dispatch"
                            .to_string(),
                        protocol: "moi_edge_dispatch_authorization_v1".to_string(),
                        semantic_read: None,
                        model_context_window: None,
                        metadata: serde_json::Map::from_iter([
                            ("contract_version".to_string(), serde_json::json!(1)),
                            ("task_id".to_string(), serde_json::json!("task-1")),
                            ("executor_id".to_string(), serde_json::json!("edge-test")),
                        ]),
                    }),
                    ..Default::default()
                },
                runtime_scope: ExternalRuntimeScopeResponse {
                    allowed_model_id: "model-requested".to_string(),
                    allowed_tools: vec![ExternalCatalogTool {
                        id: "read_file".to_string(),
                        name: "Read file".to_string(),
                        kind: "tool".to_string(),
                        description: None,
                        side_effect_class: "read".to_string(),
                        input_schema: serde_json::Map::new(),
                        output_schema: serde_json::Map::new(),
                        metadata: serde_json::Map::new(),
                    }],
                    allowed_skills: Vec::new(),
                    allowed_knowledge_bases: Vec::new(),
                },
                runtime_system_prompt: None,
                task_id: "task-1".to_string(),
                manifest_id: "manifest-1".to_string(),
                provider_scope_id: "ws-1".to_string(),
            })
        }
    }

    fn edge_principal() -> AuthPrincipal {
        AuthPrincipal {
            user: AuthUserRecord {
                user_id: "u1".to_string(),
                username: "edge".to_string(),
                email: "edge@test".to_string(),
                display_name: None,
            },
            session_id: None,
            execution_continuation: None,
            origin: AuthPrincipalOrigin::ProviderAuthorizedRequest(
                AuthProviderAuthorizedRequestContext {
                    provider_id: "p1".to_string(),
                    external_subject: "s1".to_string(),
                    provider_scope_id: "ws-1".to_string(),
                    request_authorization_id: "r1".to_string(),
                    edge_agent_id: Some("edge-test".to_string()),
                    runner_terminal: None,
                },
            ),
        }
    }

    fn provider_principal() -> AuthPrincipal {
        let mut principal = edge_principal();
        let AuthPrincipalOrigin::ProviderAuthorizedRequest(context) = &mut principal.origin else {
            unreachable!("edge principal must use provider authorization");
        };
        context.edge_agent_id = None;
        principal
    }

    fn test_state() -> AppState {
        AppState::new(
            ServiceInfo::new("prc-test", "0.0.0-test", ""),
            std::sync::Arc::new(AlwaysHealthy),
        )
        .with_auth_service(std::sync::Arc::new(StubEdgeAuth))
    }

    #[test]
    fn runner_terminal_is_model_only_even_without_cli_defaults() {
        let wire = serde_json::from_value(serde_json::json!({
            "message":"hello", "model_selection":{"offering_id":"model-requested"},
            "allow_tools":["read_file"], "allow_skills":["example"], "enabled_tools":["read_file"]
        }))
        .unwrap();
        let mut request = astra_server_types::chat_request_into_data(wire);
        restrict_runner_terminal(&mut request).unwrap();
        assert_eq!(request.allow_tools, Some(vec![]));
        assert_eq!(request.allow_skills, Some(vec![]));
        assert!(request.enabled_tools.is_none());
        assert_eq!(
            request.execution_policy.turn_intent,
            astra_services::runs::TurnIntentExecutionPolicy::FixedDefault
        );
        assert_eq!(
            request.execution_policy.skill_auto_route,
            astra_services::runs::SkillAutoRouteExecutionPolicy::Disabled
        );
        request.agent_id = Some("agent".into());
        assert_eq!(
            restrict_runner_terminal(&mut request).unwrap_err().0,
            StatusCode::FORBIDDEN
        );
    }

    #[tokio::test]
    async fn missing_offering_id_returns_400() {
        let state = test_state();
        let principal = edge_principal();
        let body = Bytes::from_static(b"{}");

        let err = inject_edge_registration_runtime_context_body(&state, &principal, body)
            .await
            .unwrap_err();
        assert_eq!(err.0, StatusCode::BAD_REQUEST);
        assert!(
            err.1.0.detail.contains("model_selection.offering_id"),
            "error message must mention model_selection.offering_id: {:?}",
            err.1.0.detail
        );
    }

    #[tokio::test]
    async fn injected_runtime_auth_and_capability_descriptors_are_stripped_before_model_id_check() {
        let state = test_state();
        let principal = edge_principal();
        // Attacker injects both reserved fields but omits the Offering ID.
        // The handler must strip the injected fields without error and then
        // fail on the missing model id — not on unexpected field presence.
        let body = Bytes::from(
            serde_json::json!({
                "runtime_auth": {"authorization": "attacker-token"},
                "capability_descriptors": {"mcp": {"id": "evil"}},
                "model_selection": {}
            })
            .to_string(),
        );

        let err = inject_edge_registration_runtime_context_body(&state, &principal, body)
            .await
            .unwrap_err();
        assert_eq!(err.0, StatusCode::BAD_REQUEST);
        assert!(
            err.1.0.detail.contains("model_selection.offering_id"),
            "must fail on missing Offering ID, not on injected fields: {:?}",
            err.1.0.detail
        );
    }

    #[tokio::test]
    async fn injected_body_uses_intersection_of_requested_and_provider_allowed_tools() {
        let state = test_state();
        let principal = edge_principal();
        let body = Bytes::from(
            serde_json::json!({
                "model_selection": {"offering_id": "model-requested"},
                "allow_tools": ["bash", "read_file"]
            })
            .to_string(),
        );

        let body = inject_edge_registration_runtime_context_body(&state, &principal, body)
            .await
            .expect("provider runtime context should be injected");
        let value: serde_json::Value = serde_json::from_slice(&body).expect("valid JSON body");

        assert_eq!(value["allow_tools"], serde_json::json!(["read_file"]));
        assert_eq!(
            value["model_selection"],
            serde_json::json!({"offering_id": "model-requested"})
        );
        assert_eq!(
            value["resolved_model_selection"],
            serde_json::json!({
                "offering_id": "model-requested",
                "model_name": "provider-model"
            })
        );
        assert_eq!(
            value["runtime_auth"]["authorization"],
            "Bearer runtime-grant"
        );
        assert_eq!(
            value["capability_descriptors"]["edge_agent"],
            serde_json::json!({
                "id": "edge-test",
                "type": "edge_agent",
                "transport": "edge_ws",
                "endpoint_url": "https://moi.example/agent-executors/authorize-dispatch",
                "protocol": "moi_edge_dispatch_authorization_v1",
                "metadata": {
                    "contract_version": 1,
                    "task_id": "task-1",
                    "executor_id": "edge-test"
                }
            })
        );
    }

    #[tokio::test]
    async fn provider_authorized_chat_wire_preserves_trusted_model_resolution() {
        let state = test_state();
        let principal = provider_principal();
        let request: astra_server_types::ChatRequest = serde_json::from_value(serde_json::json!({
            "message": "hello",
            "model_selection": {"offering_id": "model-requested"},
            "resolved_model_selection": {
                "offering_id": "model-requested",
                "model_name": "provider-model"
            },
            "runtime_auth": {"authorization": "Bearer runtime-grant"},
            "capability_descriptors": {
                "model_gateway": {
                    "id": "moi-model-gateway",
                    "type": "model_gateway",
                    "transport": "http",
                    "endpoint_url": "http://127.0.0.1/model-gateway",
                    "protocol": "openai_chat_completions",
                    "model_context_window": 128000
                }
            }
        }))
        .expect("provider chat wire should parse");
        let mut request = astra_server_types::chat_request_into_data(request);

        inject_effective_runtime_context(&state, &principal, &mut request)
            .await
            .expect("provider authorization should accept the supplied runtime context");

        assert!(request.provider_runtime_authorized);
        assert_eq!(
            serde_json::to_value(request.execution_authentication.as_ref().unwrap()).unwrap(),
            serde_json::json!({
                "kind": "provider_request", "user_id": "u1", "provider_id": "p1",
                "external_subject": "s1", "provider_scope_id": "ws-1",
                "request_authorization_id": "r1"
            })
        );
        let reader = request
            .model_catalog_reader
            .as_ref()
            .expect("authenticated reader binding");
        assert_eq!(reader.user_id(), principal.user.user_id);
        assert_eq!(
            reader.scope(),
            if principal.is_edge_registration() {
                "edge_registration"
            } else if principal.is_provider_authorized_request() {
                "provider_scope"
            } else {
                "user"
            }
        );
        assert_eq!(
            request.provider_run_owner,
            Some(astra_services::runs::ProviderRunOwner {
                provider_id: "p1".to_string(),
                provider_scope_id: "ws-1".to_string(),
            })
        );
        let resolved = request
            .resolved_model_selection
            .as_ref()
            .expect("trusted resolution must survive wire mapping and provider injection");
        assert_eq!(resolved.offering_id, "model-requested");
        assert_eq!(resolved.model_name, "provider-model");
    }
    #[test]
    fn issue_1275_grant_projection_keeps_normalized_ids_and_invalid_input() {
        let requested = vec![" READ_FILE ".into(), "BASH".into(), " ".into()];
        assert_eq!(
            effective_allowed_tool_ids(&requested, ["read_file"]),
            vec![" READ_FILE ", " "]
        );
        assert!(effective_allowed_tool_ids(&[], ["read_file"]).is_empty());
    }

    #[tokio::test]
    async fn issue_1275_hydrated_cli_ledger_preserves_grant_and_selected_transport() {
        for transport in ["edge_ledger", "edge_ws_authorized"] {
            let wire: astra_server_types::ChatRequest = serde_json::from_value(serde_json::json!({
                "message":"hello", "model_selection":{"offering_id":"model-requested"},
                "allow_tools":["bash","read_file"],
                "workspace_binding":{"kind":"edge_workspace","root":"/workspace","authority":"read_write"},
                "executor_binding":{"kind":"edge_agent","executor_id":"edge-test","transport":transport,"status":"online"}
            })).unwrap();
            let mut request = astra_server_types::chat_request_into_data(wire);
            inject_effective_runtime_context(&test_state(), &edge_principal(), &mut request)
                .await
                .unwrap();
            assert_eq!(
                request.allow_tools.as_deref(),
                Some(["read_file".to_string()].as_slice())
            );
            assert_eq!(
                request.runtime_auth.as_ref().unwrap().authorization,
                "Bearer runtime-grant"
            );
            assert_eq!(
                request
                    .capability_descriptors
                    .as_ref()
                    .unwrap()
                    .edge_agent
                    .is_some(),
                transport != "edge_ledger"
            );
            if transport == "edge_ledger" {
                let service = crate::server::run::lifecycle::tests::test_service();
                let error = service
                    .stream_chat_with_session(
                        "u1".into(),
                        request,
                        Box::pin(async {
                            Err(error_response_coded(
                                StatusCode::SERVICE_UNAVAILABLE,
                                "controlled Session owner",
                                "test_session_owner_reached",
                            ))
                        }),
                    )
                    .await
                    .unwrap_err();
                assert_eq!(
                    error.1.0.error_code.as_deref(),
                    Some("test_session_owner_reached"),
                    "{error:?}"
                );
            }
        }
    }
}
