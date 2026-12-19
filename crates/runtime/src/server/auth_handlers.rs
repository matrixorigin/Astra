use astra_tools::memory_tool_contract::MemoryAction;
use axum::extract::Extension;
use serde_json::Value;

use super::*;

#[cfg(test)]
fn memory_access_for_scopes(scopes: &[String]) -> Option<&'static str> {
    astra_services::auth::memoria::memory_access_for_scopes(scopes).map(|v| v.as_str())
}

pub(super) async fn auth_methods_handler(State(state): State<AppState>) -> Json<Value> {
    let provider = state.auth_service.memoria_credentials().map(|r| r.provider);
    Json(serde_json::json!({
        "password": true,
        "uc": state.auth_service.uc_discovery(),
        "memoria": provider.and_then(|p| p.web_url.map(|url| serde_json::json!({
            "issuer": p.issuer, "authorization_url": url
        })))
    }))
}

pub(super) async fn auth_uc_bootstrap_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<Value>, (StatusCode, Json<ErrorResponse>)> {
    let discovery = state.auth_service.uc_discovery().ok_or_else(|| {
        astra_core::error_response_coded(
            StatusCode::NOT_FOUND,
            "UC native login is not configured",
            "uc_not_configured",
        )
    })?;
    let principal = state.auth_service.current_principal(&headers).await?;
    let astra_services::AuthPrincipalOrigin::VerifiedProvider {
        provider_id,
        external_subject,
    } = &principal.origin
    else {
        return Err(astra_core::error_response_coded(
            StatusCode::UNAUTHORIZED,
            "UC native session required",
            "uc_session_required",
        ));
    };
    if provider_id != &format!("uc:{}", discovery.issuer) {
        return Err(astra_core::error_response_coded(
            StatusCode::UNAUTHORIZED,
            "UC native session required",
            "uc_session_required",
        ));
    }
    let catalog = state
        .model_service
        .user_model_catalog(principal.user.user_id.clone())
        .await?;
    let default = catalog
        .default_offering_id
        .filter(|id| {
            catalog.items.iter().any(|item| {
                &item.offering_id == id
                    && item.is_active
                    && astra_core::model_wire::purpose::ModelRequestPurpose::Chat
                        .supported_by(&item.provider)
            })
        })
        .ok_or_else(|| {
            astra_core::error_response_coded(
                StatusCode::SERVICE_UNAVAILABLE,
                "Genesis default model is not ready",
                "genesis_not_ready",
            )
        })?;
    // Catalog preparation resolves the user's server-owned credential once,
    // without a paid call or balance check. Execution revalidates separately.
    Ok(Json(
        serde_json::json!({"issuer": discovery.issuer, "subject": external_subject,
        "user_id": principal.user.user_id, "session_id": principal.session_id, "default_offering_id": default}),
    ))
}

// A connection change supersedes every outstanding index and recall selection
// for this account. A broken local cache must never prevent disconnect.
fn invalidate_memory_binding(user_id: &str) -> Option<impl Drop + '_> {
    astra_memoria::memoria_runtime_state()
        .begin_mutation(Some(user_id), &[], None)
        .inspect_err(|_| tracing::warn!(target: "astra::memory", "could not retire the previous memory binding"))
        .ok()
}

pub(super) async fn auth_memoria_disconnect_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<StatusCode, (StatusCode, Json<ErrorResponse>)> {
    let user = state.auth_service.current_user(&headers).await?;
    let _invalidate = invalidate_memory_binding(&user.user_id);
    state.auth_service.disconnect_memoria(&user.user_id).await?;
    Ok(StatusCode::NO_CONTENT)
}

pub(super) async fn auth_register_handler(
    Extension(trace): Extension<RequestTrace>,
    State(state): State<AppState>,
    Json(request): Json<AuthRegisterRequest>,
) -> Result<(StatusCode, Json<AuthRegisterResponse>), (StatusCode, Json<ErrorResponse>)> {
    let username = request.username.clone();
    let password = request.password.clone();
    let user = state
        .auth_service
        .register(AuthRegisterRequestData {
            username: request.username,
            email: request.email,
            password: request.password,
            display_name: request.display_name,
        })
        .await?;
    let tokens = state
        .auth_service
        .login(AuthLoginRequestData { username, password })
        .await?;
    let mut auth_headers = HeaderMap::new();
    if let Ok(value) = HeaderValue::from_str(&format!("Bearer {}", tokens.access_token)) {
        auth_headers.insert("authorization", value);
    }
    let is_admin = state
        .admin
        .authorizer
        .require_admin(&auth_headers)
        .await
        .is_ok();
    let mut roles = vec!["astra_user".to_string()];
    if is_admin {
        roles.push("astra_admin".to_string());
    }
    tracing::info!(
        target: "astra_runtime::auth",
        request_id = %trace.log_id(),
        user_id = %user.user_id,
        is_admin,
        "user registered"
    );
    Ok((
        StatusCode::CREATED,
        Json(AuthRegisterResponse {
            user_id: user.user_id,
            username: user.username,
            email: user.email,
            display_name: user.display_name,
            roles,
            is_admin,
            access_token: tokens.access_token,
            refresh_token: tokens.refresh_token,
            token_type: tokens.token_type,
            expires_in: tokens.expires_in,
        }),
    ))
}

pub(super) async fn auth_login_handler(
    Extension(trace): Extension<RequestTrace>,
    State(state): State<AppState>,
    Json(request): Json<AuthLoginRequest>,
) -> Result<Json<AuthTokenResponse>, (StatusCode, Json<ErrorResponse>)> {
    let tokens = state
        .auth_service
        .login(AuthLoginRequestData {
            username: request.username,
            password: request.password,
        })
        .await?;
    // Intentionally omit username: avoid PII in application logs (correlate via request_id / JWT).
    tracing::info!(
        target: "astra_runtime::auth",
        request_id = %trace.log_id(),
        "login succeeded"
    );
    Ok(Json(AuthTokenResponse::from(tokens)))
}

pub(super) async fn auth_memoria_handler(
    Extension(trace): Extension<RequestTrace>,
    State(state): State<AppState>,
    Json(request): Json<AuthMemoriaRequest>,
) -> Result<Json<AuthMemoriaResponse>, (StatusCode, Json<ErrorResponse>)> {
    let login = state
        .auth_service
        .login_memoria(request.connection_key.trim())
        .await?;
    // Login can replace the credential or reduce its scopes.
    drop(invalidate_memory_binding(&login.tokens.user_id));
    tracing::info!(target: "astra_runtime::auth", request_id = %trace.log_id(), "Memoria login succeeded");
    Ok(Json(AuthMemoriaResponse {
        user_id: login.tokens.user_id,
        access_token: login.tokens.access_token,
        refresh_token: login.tokens.refresh_token,
        token_type: login.tokens.token_type,
        expires_in: login.tokens.expires_in,
        memory_access: login.memory_access.as_str().to_string(),
        granted_scopes: login.granted_scopes,
    }))
}

pub(super) async fn auth_browser_session_handler(
    State(state): State<AppState>,
    Json(request): Json<BrowserSessionRequest>,
) -> Result<impl axum::response::IntoResponse, (StatusCode, Json<ErrorResponse>)> {
    let created = state.auth_service.create_browser_session(request).await?;
    Ok((
        [(axum::http::header::CACHE_CONTROL, "no-store")],
        Json(created),
    ))
}

pub(super) async fn auth_refresh_handler(
    Extension(trace): Extension<RequestTrace>,
    State(state): State<AppState>,
    Json(request): Json<AuthRefreshRequest>,
) -> Result<impl axum::response::IntoResponse, (StatusCode, Json<ErrorResponse>)> {
    let tokens = state
        .auth_service
        .refresh(AuthRefreshRequestData {
            refresh_token: request.refresh_token,
        })
        .await?;
    tracing::info!(
        target: "astra_runtime::auth",
        request_id = %trace.log_id(),
        "access token refreshed"
    );
    Ok((
        [(axum::http::header::CACHE_CONTROL, "no-store")],
        Json(AuthTokenResponse::from(tokens)),
    ))
}

pub(super) async fn auth_logout_handler(
    Extension(trace): Extension<RequestTrace>,
    State(state): State<AppState>,
    Json(request): Json<AuthRefreshRequest>,
) -> Result<Json<AuthLogoutResponse>, (StatusCode, Json<ErrorResponse>)> {
    state
        .auth_service
        .logout(AuthRefreshRequestData {
            refresh_token: request.refresh_token,
        })
        .await?;
    tracing::info!(
        target: "astra_runtime::auth",
        request_id = %trace.log_id(),
        "logout"
    );
    Ok(Json(AuthLogoutResponse {
        message: "Logged out successfully".to_string(),
    }))
}

pub(super) async fn auth_reauthenticate_handler(
    Extension(trace): Extension<RequestTrace>,
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(request): Json<AuthReauthenticateRequest>,
) -> Result<axum::response::Response, (StatusCode, Json<ErrorResponse>)> {
    let user = state.auth_service.current_user(&headers).await?;
    let proof = state
        .auth_service
        .reauthenticate(&user.user_id, request.into())
        .await?;
    tracing::info!(
        target: "astra_runtime::auth",
        request_id = %trace.log_id(),
        user_id = %user.user_id,
        purpose = proof.purpose.as_str(),
        "reauthentication proof issued"
    );
    Ok(axum::response::IntoResponse::into_response((
        [(axum::http::header::CACHE_CONTROL, "no-store")],
        Json(AuthReauthenticateResponse::from(proof)),
    )))
}

pub(super) async fn auth_reauthentication_options_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<axum::response::Response, (StatusCode, Json<ErrorResponse>)> {
    let user = state.auth_service.current_user(&headers).await?;
    Ok(axum::response::IntoResponse::into_response((
        [(axum::http::header::CACHE_CONTROL, "no-store")],
        Json(
            state
                .auth_service
                .reauthentication_options(&user.user_id)
                .await?,
        ),
    )))
}

pub(super) async fn auth_me_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<AuthUserResponse>, (StatusCode, Json<ErrorResponse>)> {
    let user = state.auth_service.current_user(&headers).await?;
    Ok(Json(AuthUserResponse::from(user)))
}

async fn memory_proxy_call(
    state: &AppState,
    headers: &HeaderMap,
    operation: MemoryAction,
    method: reqwest::Method,
    endpoint: &str,
    body: serde_json::Value,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<ErrorResponse>)> {
    let principal = state.auth_service.current_principal(headers).await?;
    memory_proxy_call_for_user(state, &principal, operation, method, endpoint, body, &[]).await
}

async fn memory_proxy_call_for_user(
    state: &AppState,
    principal: &astra_services::AuthPrincipal,
    operation: MemoryAction,
    method: reqwest::Method,
    endpoint: &str,
    body: serde_json::Value,
    mutation_ids: &[String],
) -> Result<Json<serde_json::Value>, (StatusCode, Json<ErrorResponse>)> {
    let user_id = &principal.user.user_id;
    if operation == MemoryAction::Update {
        astra_tools::memory_tool_contract::validate_correction_request(
            &body,
            mutation_ids.first().map(String::as_str),
        )
        .map_err(|error| error_response(StatusCode::BAD_REQUEST, error))?;
    }
    if operation == MemoryAction::Recall {
        astra_memoria::validate_recall_filters(&body)
            .map_err(|error| error_response(StatusCode::BAD_REQUEST, error))?;
    }
    // The authenticated route owns the operation. Record IDs are opaque.
    let requires_write = astra_tools::memoria::memory_operation_requires_write(operation.as_str());
    let requires_read = !requires_write || operation == MemoryAction::Reflect;
    let requested_scope = memory_proxy_scope(&body, user_id)?;
    let moi = matches!(
        &principal.origin,
        astra_services::AuthPrincipalOrigin::ProviderAuthorizedRequest(context)
            if context.provider_id == "moi"
    );
    if moi
        && requested_scope.is_none()
        && matches!(endpoint, "/v1/memories" | "/v1/memories/retrieve")
    {
        return Err(error_response(
            StatusCode::BAD_REQUEST,
            "MOI memory store and retrieve require a workspace-bound session_id",
        ));
    }
    if !moi && let Some(scope) = requested_scope.as_ref() {
        ensure_memory_proxy_session_owner(state, scope).await?;
    }
    let strict_recall_scope = if is_strict_session_recall(endpoint, &body) {
        Some(requested_scope.clone().ok_or_else(|| {
            error_response(
                StatusCode::BAD_REQUEST,
                "strict session memory recall requires an owned session_id",
            )
        })?)
    } else {
        None
    };
    let authority = resolve_memoria_user_authority(
        state,
        principal,
        requested_scope
            .as_ref()
            .map(|scope| scope.session_id.as_str()),
        requires_read,
        requires_write,
    )
    .await
    .map_err(map_memoria_forward_error)?;
    let strict_validation_scope = match strict_recall_scope.as_ref() {
        Some(scope) => Some((
            astra_memoria::MemoryScope::new(authority.owner(), &scope.session_id)
                .map_err(|error| error_response(StatusCode::INTERNAL_SERVER_ERROR, error))?,
            body["subject_id"].as_str().map(str::to_owned),
            body["memory_types"].as_array().cloned().unwrap_or_default(),
        )),
        None => None,
    };
    let body = apply_memory_proxy_identity(body, user_id, endpoint)
        .map_err(|error| error_response(StatusCode::BAD_REQUEST, error))?;
    let strict_recall_list = strict_recall_scope
        .as_ref()
        .and_then(|scope| strict_working_list_request(&body, user_id, &scope.session_id));

    let write_only = authority.write_only();
    let single_delete = method == reqwest::Method::DELETE;
    // Only the authenticated owner and route-resolved IDs define the mutation.
    let _mutation = if astra_tools::memoria::changes_memory_records(operation.as_str()) {
        Some(
            astra_memoria::memoria_runtime_state()
                .begin_mutation(Some(user_id), mutation_ids, None)
                .map_err(|error| error_response(StatusCode::SERVICE_UNAVAILABLE, error))?,
        )
    } else {
        None
    };
    let (status, mut response) =
        forward_memoria_with_authority(state, &authority, method, endpoint, body)
            .await
            .map_err(|error| {
                if requires_write
                    && let Some(rejection) = memory_write_rejection(&error, write_only)
                {
                    return rejection;
                }
                tracing::warn!(
                    target: "astra_runtime::auth",
                    endpoint = endpoint,
                    error = %error,
                    "memory proxy forward failed"
                );
                map_memoria_forward_error(MemoriaForwardError::Backend(error))
            })?;
    // Preserve the expand contract without forwarding retired content.
    if operation == MemoryAction::Expand
        && status == StatusCode::OK
        && response["is_active"] == false
        && response["error"].is_null()
    {
        return Ok(Json(Value::Null));
    }
    if requires_write {
        require_memory_write_status(status)?;
        if matches!(operation, MemoryAction::Remember | MemoryAction::Update)
            && response.get("memory_id").is_some()
            && astra_memoria::confirmed_memory_id(&response).is_err()
        {
            return Err(error_response(
                StatusCode::BAD_GATEWAY,
                "Memory service returned an invalid record receipt",
            ));
        }
    } else {
        require_completed_memory_read(status, &response)?;
    }
    if write_only || (requires_write && status == StatusCode::ACCEPTED) {
        // DELETE /{id} has no count. POST /purge always requires one.
        if single_delete && status == StatusCode::NO_CONTENT {
            return Ok(Json(serde_json::json!({"status":"completed"})));
        }
        let receipt = astra_tools::memoria::memory_write_receipt(
            operation.as_str(),
            mutation_ids,
            status,
            response,
        );
        if receipt.get("error").is_some() {
            return Err(error_response(
                StatusCode::BAD_GATEWAY,
                "Memory service did not confirm the write",
            ));
        }
        return Ok(Json(receipt));
    }

    if let Some((scope, subject, types)) = strict_validation_scope.as_ref() {
        let validate_page = |page: &Value| {
            let rows = astra_memoria::validate_strict_recall_payload(page, scope)?;
            astra_memoria::validate_recall_result_filters(rows, subject.as_deref(), types)
        };
        if let Err(error) = validate_page(&response) {
            tracing::error!(
                target: "astra_runtime::auth",
                user_id = %scope.user_id,
                session_id = %scope.session_id,
                endpoint,
                error = %error,
                "Memoria recall failed scope or filter validation"
            );
            return Err(error_response(
                StatusCode::BAD_GATEWAY,
                "Memory service did not confirm the requested session or filters. No results were selected.",
            ));
        }

        // Refresh indexed working rows from the validated owner/session list
        // and append additional working rows within the caller's result bound.
        // A full ranked result may still omit a newly written row.
        if let Some((limit, list_request)) = strict_recall_list {
            match forward_memoria_with_authority(
                state,
                &authority,
                reqwest::Method::GET,
                "/v1/memories",
                list_request,
            )
            .await
            {
                Ok((status, working)) => {
                    if require_completed_memory_read(status, &working).is_err() {
                        astra_memoria::note_strict_recall_working_unavailable(&mut response);
                    } else if let Err(error) = validate_page(&working) {
                        tracing::error!(
                            target: "astra_runtime::auth",
                            user_id = %scope.user_id,
                            session_id = %scope.session_id,
                            error = %error,
                            "Memoria working-memory reconciliation failed scope or filter validation"
                        );
                        astra_memoria::note_strict_recall_working_unavailable(&mut response);
                    } else {
                        astra_memoria::merge_strict_recall_working_memory(
                            &mut response,
                            &working,
                            limit,
                        );
                    }
                }
                Err(error) => {
                    // A degraded list path must not turn a valid semantic
                    // response into a hard failure.  The caller still gets
                    // the original scoped result and an explicit diagnostic.
                    tracing::debug!(
                        target: "astra_runtime::auth",
                        user_id = %scope.user_id,
                        session_id = %scope.session_id,
                        error = %error,
                        "Memoria working-memory reconciliation unavailable"
                    );
                    astra_memoria::note_strict_recall_working_unavailable(&mut response);
                }
            }
        }

        astra_memoria::attest_strict_recall_payload(&mut response, user_id, scope).map_err(
            |error| {
                tracing::error!(
                    target: "astra_runtime::auth",
                    user_id = %scope.user_id,
                    session_id = %scope.session_id,
                    endpoint,
                    error = %error,
                    "Memoria returned content outside the authenticated session scope"
                );
                error_response(
                    StatusCode::BAD_GATEWAY,
                    "memory backend violated the requested session scope",
                )
            },
        )?;
    }

    Ok(Json(response))
}

enum MemoriaUserAuthority {
    Override {
        owner: String,
    },
    Scoped {
        base_url: String,
        key: String,
        owner: String,
        owner_scoped_master: bool,
        access: astra_services::auth::memoria::MemoryAccess,
    },
    SelfHosted {
        owner: String,
    },
}

impl MemoriaUserAuthority {
    fn write_only(&self) -> bool {
        matches!(
            self,
            Self::Scoped {
                access: astra_services::auth::memoria::MemoryAccess::WriteOnly,
                ..
            }
        )
    }

    fn owner(&self) -> &str {
        match self {
            Self::Override { owner } | Self::Scoped { owner, .. } | Self::SelfHosted { owner } => {
                owner
            }
        }
    }
}

#[derive(Debug)]
enum MemoriaForwardError {
    ConsentDenied(String),
    SelfHostedAccessDisabled,
    AccessDisabled,
    Unconfigured,
    Backend(String),
}

impl std::fmt::Display for MemoriaForwardError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ConsentDenied(message) | Self::Backend(message) => f.write_str(message),
            Self::SelfHostedAccessDisabled | Self::AccessDisabled => {
                f.write_str("memory access is not enabled for this Astra account")
            }
            Self::Unconfigured => f.write_str("Memoria credential resolver is not configured"),
        }
    }
}

fn require_memoria_consent(
    access: astra_services::auth::memoria::MemoryAccess,
    requires_write: bool,
    owner_scoped_master: bool,
) -> Result<(), MemoriaForwardError> {
    match access.runtime_denial_message(requires_write, owner_scoped_master) {
        Some(message) => Err(MemoriaForwardError::ConsentDenied(message.into())),
        None => Ok(()),
    }
}

// This classifies an already-denied request for presentation only. Never use
// this classification to grant fallback authority or bypass scoped consent.
fn disabled_memoria_authority_error<T>(
    resolution: &astra_services::auth::memoria::MemoriaCredentialResolution<T>,
    has_login_website: bool,
) -> MemoriaForwardError {
    if !has_login_website
        && matches!(
            resolution,
            astra_services::auth::memoria::MemoriaCredentialResolution::UnboundLocal
        )
    {
        MemoriaForwardError::SelfHostedAccessDisabled
    } else {
        MemoriaForwardError::AccessDisabled
    }
}

async fn resolve_memoria_user_authority(
    state: &AppState,
    principal: &astra_services::AuthPrincipal,
    session_id: Option<&str>,
    requires_read: bool,
    requires_write: bool,
) -> Result<MemoriaUserAuthority, MemoriaForwardError> {
    let user_id = &principal.user.user_id;
    if state.memoria_forwarder_is_override
        && !user_id.starts_with("external_authorized:moi:")
        && !user_id.starts_with("provider_authorized:moi:")
    {
        return Ok(MemoriaUserAuthority::Override {
            owner: user_id.to_string(),
        });
    }
    let resolver = state
        .auth_service
        .memoria_credentials()
        .ok_or(MemoriaForwardError::Unconfigured)?;
    let resolution = resolver
        .resolve_runtime_for_proxy(principal, session_id)
        .await
        .map_err(MemoriaForwardError::Backend)?;
    let disabled_error =
        disabled_memoria_authority_error(&resolution, resolver.provider.web_url.is_some());
    match crate::turn::cloud::memoria_compact::select_memoria_authority(
        resolution,
        state.memoria_self_hosted_fallback_enabled,
    ) {
        crate::turn::cloud::memoria_compact::MemoriaAuthoritySelection::Scoped(credential) => {
            if requires_read {
                require_memoria_consent(credential.access, false, credential.owner_scoped_master)?;
            }
            if requires_write {
                require_memoria_consent(credential.access, true, credential.owner_scoped_master)?;
            }
            Ok(MemoriaUserAuthority::Scoped {
                base_url: resolver.provider.base_url,
                key: credential.key,
                owner: credential.owner,
                owner_scoped_master: credential.owner_scoped_master,
                access: credential.access,
            })
        }
        crate::turn::cloud::memoria_compact::MemoriaAuthoritySelection::SelfHosted => {
            Ok(MemoriaUserAuthority::SelfHosted {
                owner: user_id.to_string(),
            })
        }
        crate::turn::cloud::memoria_compact::MemoriaAuthoritySelection::Disabled => {
            Err(disabled_error)
        }
    }
}

async fn forward_memoria_with_authority(
    state: &AppState,
    authority: &MemoriaUserAuthority,
    method: reqwest::Method,
    endpoint: &str,
    mut body: serde_json::Value,
) -> Result<(StatusCode, serde_json::Value), String> {
    if matches!(
        authority,
        MemoriaUserAuthority::Override { .. } | MemoriaUserAuthority::SelfHosted { .. }
    ) {
        let object = body
            .as_object_mut()
            .ok_or("Memoria owner-scoped request requires a JSON object body")?;
        object.insert(
            "user_id".to_string(),
            serde_json::Value::String(authority.owner().to_string()),
        );
        return state
            .memoria_forwarder
            .forward_with_status(method, endpoint, body)
            .await;
    }
    let MemoriaUserAuthority::Scoped {
        base_url,
        key,
        owner,
        owner_scoped_master,
        ..
    } = authority
    else {
        unreachable!("non-scoped authorities return through the configured forwarder")
    };
    if let Some(object) = body.as_object_mut() {
        object.remove("user_id");
    }
    let url = format!("{}{}", base_url.trim_end_matches('/'), endpoint);
    let mut request = astra_core::net::client_builder_for_target(&url)
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(|_| "Memoria HTTP client unavailable")?
        .request(method.clone(), url)
        .header(
            "Authorization",
            format!(
                "{} {key}",
                if *owner_scoped_master {
                    "Memoria-Owner"
                } else {
                    "Bearer"
                }
            ),
        )
        .header("X-Memoria-Tool", "astra")
        .timeout(std::time::Duration::from_secs(30));
    if *owner_scoped_master {
        request = request.header("X-User-Id", owner);
    }
    let response = if method == reqwest::Method::GET {
        request.query(&body)
    } else {
        request.json(&body)
    }
    .send()
    .await
    .map_err(|error| format!("Memoria request failed: {error}"))?;
    let status = response.status();
    let text = crate::app_state::read_memoria_response(response, &method, endpoint).await?;
    if !status.is_success() {
        let bounded: String = text.chars().take(4096).collect();
        return Err(format!("Memoria error {status}: {bounded}"));
    }
    if text.trim().is_empty() {
        return Ok((status, serde_json::json!({})));
    }
    serde_json::from_str(&text)
        .map(|body| (status, body))
        .map_err(|error| format!("Memoria parse error: {error}"))
}

/// Redact every write-only failure and every forbidden mutation. Use only
/// known backend categories when communicating the reason to the caller.
fn memory_write_rejection(
    error: &str,
    write_only: bool,
) -> Option<(StatusCode, Json<ErrorResponse>)> {
    let status = parse_memoria_forward_status(error).unwrap_or(StatusCode::BAD_GATEWAY);
    if !write_only && status != StatusCode::FORBIDDEN {
        return None;
    }
    let mut response = ErrorResponse::new("Memory service rejected the write");
    if status == StatusCode::FORBIDDEN
        && let Some((_, body)) = error.split_once(": ")
        && let Some(code) = astra_tools::memoria::memory_forbidden_code(body)
    {
        response = response.with_error_code(code);
    }
    tracing::warn!(target: "astra_runtime::auth", status = status.as_u16(), "memory write proxy request failed");
    Some((status, Json(response)))
}

fn map_memoria_forward_error(error: MemoriaForwardError) -> (StatusCode, Json<ErrorResponse>) {
    let error = match error {
        MemoriaForwardError::ConsentDenied(_)
        | MemoriaForwardError::SelfHostedAccessDisabled
        | MemoriaForwardError::AccessDisabled => {
            let code = match &error {
                MemoriaForwardError::ConsentDenied(_) => "memory_consent_denied",
                MemoriaForwardError::SelfHostedAccessDisabled => {
                    "memory_self_hosted_access_disabled"
                }
                _ => "memory_access_disabled",
            };
            return (
                StatusCode::FORBIDDEN,
                Json(ErrorResponse::new(error.to_string()).with_error_code(code)),
            );
        }
        MemoriaForwardError::Unconfigured => {
            return error_response(StatusCode::SERVICE_UNAVAILABLE, error.to_string());
        }
        MemoriaForwardError::Backend(message) => message,
    };
    if error.contains("not configured") {
        error_response(StatusCode::SERVICE_UNAVAILABLE, &error)
    } else if let Some(status) = parse_memoria_forward_status(&error) {
        error_response(status, &error)
    } else {
        internal_error(&error)
    }
}

fn strict_session_recall_limit(body: &serde_json::Value) -> usize {
    body.get("top_k")
        .and_then(serde_json::Value::as_i64)
        .unwrap_or(5)
        .clamp(1, astra_memoria::MAX_STRICT_RECALL_RESULTS as i64) as usize
}

fn is_strict_session_recall(endpoint: &str, body: &serde_json::Value) -> bool {
    endpoint.ends_with("/retrieve")
        && body
            .get("session_scope")
            .and_then(serde_json::Value::as_str)
            == Some("only")
}

fn strict_working_list_request(
    body: &Value,
    user_id: &str,
    session_id: &str,
) -> Option<(usize, Value)> {
    // An explain response describes the semantic results. Appending or
    // replacing rows would make that explanation describe a different set.
    if body.get("explain").is_some_and(|value| {
        !value.is_null() && value != false && value != "none" && value != "false"
    }) {
        return None;
    }
    if let Some(types) = body.get("memory_types").filter(|types| !types.is_null()) {
        let types = types.as_array()?;
        let mut has_type = false;
        let mut has_working = false;
        for kind in types {
            let kind = kind.as_str()?.trim();
            has_type |= !kind.is_empty();
            has_working |= kind == "working";
        }
        if has_type && !has_working {
            return None;
        }
    }
    let limit = strict_session_recall_limit(body);
    let mut request = serde_json::json!({
        "user_id": user_id,
        "session_id": session_id,
        "memory_type": "working",
        "limit": limit.min(astra_memoria::MAX_STRICT_RECALL_WORKING_ITEMS),
    });
    for key in ["subject_id", "branch"] {
        if let Some(value) = body.get(key).filter(|value| !value.is_null()) {
            request[key] = Value::String(value.as_str()?.to_owned());
        }
    }
    Some((limit, request))
}

fn memory_proxy_scope(
    body: &serde_json::Value,
    user_id: &str,
) -> Result<Option<astra_memoria::MemoryScope>, (StatusCode, Json<ErrorResponse>)> {
    let Some(session_id_value) = body.get("session_id") else {
        return Ok(None);
    };
    let Some(session_id) = session_id_value.as_str() else {
        return Err(error_response(
            StatusCode::BAD_REQUEST,
            "memory session_id must be an exact string",
        ));
    };
    astra_memoria::MemoryScope::new(user_id, session_id)
        .map(Some)
        .map_err(|error| error_response(StatusCode::BAD_REQUEST, error))
}

async fn ensure_memory_proxy_session_owner(
    state: &AppState,
    scope: &astra_memoria::MemoryScope,
) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
    let Some(shared_pool) = state.shared_pool.as_ref() else {
        return Err(error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            "session ownership storage is unavailable for scoped memory operations",
        ));
    };
    let owned = astra_services::storage::agent_session_exists_for_user(
        shared_pool.get(),
        &scope.session_id,
        &scope.user_id,
    )
    .await
    .map_err(|error| internal_error(format!("memory session ownership check failed: {error}")))?;
    if !owned {
        return Err(error_response(
            StatusCode::NOT_FOUND,
            "memory session was not found for the authenticated user",
        ));
    }
    Ok(())
}

fn exact_memory_ids_for_user_purge(body: &serde_json::Value) -> Result<Vec<String>, &'static str> {
    use astra_tools::memory_tool_contract::{ForgetTarget, forget_target};
    if body.get("memory_ids").is_some()
        && let ForgetTarget::Ids(ids) = forget_target(body)?
    {
        return Ok(ids);
    }
    Err("memory purge requires a non-empty memory_ids array")
}

fn normalize_exact_memory_purge_receipt(
    response: serde_json::Value,
    memory_ids: &[String],
) -> Result<serde_json::Value, &'static str> {
    if matches!(
        response.get("status").and_then(serde_json::Value::as_str),
        Some("accepted" | "pending" | "queued")
    ) {
        let receipt = astra_tools::memoria::memory_write_receipt(
            "forget",
            memory_ids,
            StatusCode::OK,
            response,
        );
        return if receipt.get("error").is_none() {
            Ok(receipt)
        } else {
            Err("memory backend returned an invalid pending purge receipt")
        };
    }
    let outcome = astra_memoria::exact_purge_outcome(&response, memory_ids)?;
    let astra_memoria::ExactPurgeOutcome {
        requested_count,
        deleted_count,
        unresolved_count,
        status,
        ..
    } = outcome;
    let message = match status {
        "completed" => format!(
            "memory_purge: backend confirmed all {deleted_count} exact entries were removed"
        ),
        "not_found" => {
            format!("memory_purge: none of the {requested_count} exact entries matched; 0 removed")
        }
        _ => format!(
            "memory_purge: backend confirmed {deleted_count}/{requested_count} exact entries removed; {unresolved_count} remain unresolved"
        ),
    };
    let mut receipt = serde_json::json!(outcome);
    receipt["requested_memory_ids"] = serde_json::json!(memory_ids);
    receipt["receipt_source"] = "memoria_purge".into();
    receipt["message"] = message.into();
    if let Some(warning) = astra_tools::memoria::purge_warning(&response) {
        receipt["warning"] = warning.into();
    }
    Ok(receipt)
}

fn parse_memoria_forward_status(error: &str) -> Option<StatusCode> {
    let suffix = error.strip_prefix("Memoria error ")?;
    let code = suffix.split_whitespace().next()?.parse::<u16>().ok()?;
    StatusCode::from_u16(code).ok()
}

fn encode_memoria_memory_id(memory_id: &str) -> String {
    use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
    utf8_percent_encode(memory_id, NON_ALPHANUMERIC).to_string()
}

fn apply_memory_proxy_identity(
    mut body: serde_json::Value,
    user_id: &str,
    endpoint: &str,
) -> Result<serde_json::Value, &'static str> {
    let obj = body
        .as_object_mut()
        .ok_or("memory request body must be a JSON object")?;
    // Authentication owns `user_id`; the durable session id remains a
    // separate, caller-selected identity that was authorized against the
    // session store before this function runs.
    obj.insert(
        "user_id".to_string(),
        serde_json::Value::String(user_id.to_string()),
    );

    // An exact-ID purge and a session purge are mutually exclusive selectors.
    // Keep the authenticated user identity: the HTTP forwarder projects it to
    // Memoria's X-User-Id scope header before serializing the request body.
    if endpoint.ends_with("/purge")
        && let Some(obj) = body.as_object_mut()
    {
        obj.remove("session_id");
    }

    Ok(body)
}

pub(super) async fn memory_proxy_store_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<serde_json::Value>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<ErrorResponse>)> {
    memory_proxy_call(
        &state,
        &headers,
        MemoryAction::Remember,
        reqwest::Method::POST,
        "/v1/memories",
        body,
    )
    .await
}

pub(super) async fn memory_proxy_retrieve_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<serde_json::Value>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<ErrorResponse>)> {
    memory_proxy_call(
        &state,
        &headers,
        MemoryAction::Recall,
        reqwest::Method::POST,
        "/v1/memories/retrieve",
        body,
    )
    .await
}

#[derive(serde::Deserialize)]
pub(super) struct MemoryListQuery {
    limit: u32,
    memory_type: Option<String>,
    cursor: Option<String>,
}

pub(super) async fn memory_proxy_list_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    axum::extract::Query(query): axum::extract::Query<MemoryListQuery>,
) -> Result<Json<Value>, (StatusCode, Json<ErrorResponse>)> {
    if !(1..=500).contains(&query.limit) {
        return Err(error_response(
            StatusCode::BAD_REQUEST,
            "memory list limit must be between 1 and 500",
        ));
    }
    let mut request = serde_json::json!({"limit": query.limit});
    if let Some(memory_type) = query.memory_type {
        request["memory_type"] = Value::String(memory_type);
    }
    if let Some(cursor) = query.cursor {
        // Memoria ignores malformed cursors, which would silently repeat page one.
        if !astra_memoria::valid_list_cursor(&cursor) {
            return Err(error_response(
                StatusCode::BAD_REQUEST,
                "memory list cursor must be a 32-character hexadecimal memory ID",
            ));
        }
        request["cursor"] = Value::String(cursor);
    }
    memoria_management_proxy_call(
        &state,
        &headers,
        reqwest::Method::GET,
        "/v1/memories",
        Some(request),
    )
    .await
}

pub(super) async fn memory_proxy_search_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<serde_json::Value>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<ErrorResponse>)> {
    memory_proxy_call(
        &state,
        &headers,
        MemoryAction::Recall,
        reqwest::Method::POST,
        "/v1/memories/search",
        body,
    )
    .await
}

pub(super) async fn memory_proxy_purge_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<serde_json::Value>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<ErrorResponse>)> {
    let principal = state.auth_service.current_principal(&headers).await?;
    let memory_ids = exact_memory_ids_for_user_purge(&body)
        .map_err(|error| error_response(StatusCode::BAD_REQUEST, error))?;
    let reason = body
        .get("reason")
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|reason| !reason.is_empty())
        .ok_or_else(|| {
            error_response(
                StatusCode::BAD_REQUEST,
                "memory purge requires a non-empty reason",
            )
        })?;
    let mut request = serde_json::json!({ "memory_ids": memory_ids, "reason": reason });
    if let Some(session_id) = body.get("session_id") {
        request["session_id"] = session_id.clone();
    }
    let response = memory_proxy_call_for_user(
        &state,
        &principal,
        MemoryAction::Forget,
        reqwest::Method::POST,
        "/v1/memories/purge",
        request,
        &memory_ids,
    )
    .await?
    .0;
    let receipt = normalize_exact_memory_purge_receipt(response, &memory_ids)
        .map_err(|error| error_response(StatusCode::BAD_GATEWAY, error))?;
    Ok(Json(receipt))
}

pub(super) async fn memory_proxy_expand_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(memory_id): Path<String>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<ErrorResponse>)> {
    let memory_id = encode_memoria_memory_id(&memory_id);
    memory_proxy_call(
        &state,
        &headers,
        MemoryAction::Expand,
        reqwest::Method::GET,
        &format!("/v1/memories/{memory_id}"),
        serde_json::json!({}),
    )
    .await
}

pub(super) async fn memory_proxy_correct_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<serde_json::Value>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<ErrorResponse>)> {
    memory_proxy_call(
        &state,
        &headers,
        MemoryAction::Update,
        reqwest::Method::POST,
        "/v1/memories/correct",
        body,
    )
    .await
}

pub(super) async fn memory_proxy_correct_by_id_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(memory_id): Path<String>,
    Json(body): Json<serde_json::Value>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<ErrorResponse>)> {
    let principal = state.auth_service.current_principal(&headers).await?;
    let encoded = encode_memoria_memory_id(&memory_id);
    memory_proxy_call_for_user(
        &state,
        &principal,
        MemoryAction::Update,
        reqwest::Method::PUT,
        &format!("/v1/memories/{encoded}/correct"),
        body,
        std::slice::from_ref(&memory_id),
    )
    .await
}

pub(super) async fn memory_proxy_feedback_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(memory_id): Path<String>,
    Json(body): Json<serde_json::Value>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<ErrorResponse>)> {
    let memory_id = encode_memoria_memory_id(&memory_id);
    memory_proxy_call(
        &state,
        &headers,
        MemoryAction::Feedback,
        reqwest::Method::POST,
        &format!("/v1/memories/{memory_id}/feedback"),
        body,
    )
    .await
}

pub(super) async fn memory_proxy_delete_by_id_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(memory_id): Path<String>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<ErrorResponse>)> {
    let principal = state.auth_service.current_principal(&headers).await?;
    let encoded = encode_memoria_memory_id(&memory_id);
    memory_proxy_call_for_user(
        &state,
        &principal,
        MemoryAction::Forget,
        reqwest::Method::DELETE,
        &format!("/v1/memories/{encoded}"),
        serde_json::json!({}),
        std::slice::from_ref(&memory_id),
    )
    .await
}

pub(super) async fn memory_proxy_profile_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<ErrorResponse>)> {
    memory_proxy_call(
        &state,
        &headers,
        MemoryAction::Profile,
        reqwest::Method::GET,
        "/v1/profiles/me",
        serde_json::json!({}),
    )
    .await
}

pub(super) async fn memory_proxy_reflect_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<serde_json::Value>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<ErrorResponse>)> {
    memory_proxy_call(
        &state,
        &headers,
        MemoryAction::Reflect,
        reqwest::Method::POST,
        "/v1/reflect",
        body,
    )
    .await
}

fn require_memory_write_status(
    status: StatusCode,
) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
    if !astra_tools::memoria::valid_memory_write_status(status) {
        return Err(error_response(
            StatusCode::BAD_GATEWAY,
            "Memory service did not confirm the write",
        ));
    }
    Ok(())
}

// The proxy returns JSON with HTTP 200. Do not erase a pending or partial
// upstream status, or let a typed client discard a negative envelope.
fn require_completed_memory_read(
    status: StatusCode,
    response: &Value,
) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
    if status != StatusCode::OK || !astra_memoria::usable_read(response) {
        return Err(error_response(
            StatusCode::BAD_GATEWAY,
            "Memory service did not return a completed read",
        ));
    }
    Ok(())
}

async fn memoria_management_proxy_call(
    state: &AppState,
    headers: &HeaderMap,
    method: reqwest::Method,
    endpoint: &str,
    body: Option<serde_json::Value>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<ErrorResponse>)> {
    let principal = state.auth_service.current_principal(headers).await?;
    let requires_write = method != reqwest::Method::GET;
    let authority =
        resolve_memoria_user_authority(state, &principal, None, !requires_write, requires_write)
            .await
            .map_err(map_memoria_forward_error)?;
    // Rollbacks, branch changes and governance can replace records without
    // naming them. Creating the pre-write snapshot must preserve the selection.
    let _mutation = if requires_write && endpoint != "/v1/snapshots" {
        Some(
            astra_memoria::memoria_runtime_state()
                .begin_mutation(Some(&principal.user.user_id), &[], None)
                .map_err(|error| error_response(StatusCode::SERVICE_UNAVAILABLE, error))?,
        )
    } else {
        None
    };
    let (status, response) = forward_memoria_with_authority(
        state,
        &authority,
        method,
        endpoint,
        body.unwrap_or_else(|| serde_json::json!({})),
    )
    .await
    .map_err(|error| {
        if requires_write
            && let Some(rejection) = memory_write_rejection(&error, authority.write_only())
        {
            return rejection;
        }
        tracing::warn!(
            target: "astra_runtime::auth",
            endpoint = endpoint,
            error = %error,
            "memoria management proxy forward failed"
        );
        map_memoria_forward_error(MemoriaForwardError::Backend(error))
    })?;
    if requires_write {
        require_memory_write_status(status)?;
    } else if endpoint == "/v1/memories" {
        require_completed_memory_read(status, &response)?;
    }
    Ok(Json(if authority.write_only() {
        astra_tools::memoria::memory_management_receipt(status, &response)
            .map_err(|error| error_response(StatusCode::BAD_GATEWAY, error))?
    } else {
        response
    }))
}

pub(super) async fn memoria_proxy_snapshot_create_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<serde_json::Value>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<ErrorResponse>)> {
    let name = body.get("name").and_then(Value::as_str).unwrap_or_default();
    astra_memoria::validate_snapshot_name(name)
        .map_err(|error| error_response(StatusCode::BAD_REQUEST, error))?;
    memoria_management_proxy_call(
        &state,
        &headers,
        reqwest::Method::POST,
        "/v1/snapshots",
        Some(body),
    )
    .await
}

pub(super) async fn memoria_proxy_snapshots_list_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<ErrorResponse>)> {
    memoria_management_proxy_call(
        &state,
        &headers,
        reqwest::Method::GET,
        "/v1/snapshots",
        None,
    )
    .await
}

pub(super) async fn memoria_proxy_snapshot_rollback_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(name): Path<String>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<ErrorResponse>)> {
    let name = encode_memoria_memory_id(&name);
    memoria_management_proxy_call(
        &state,
        &headers,
        reqwest::Method::POST,
        &format!("/v1/snapshots/{name}/rollback"),
        None,
    )
    .await
}

pub(super) async fn memoria_proxy_snapshot_diff_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(name): Path<String>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<ErrorResponse>)> {
    let name = encode_memoria_memory_id(&name);
    memoria_management_proxy_call(
        &state,
        &headers,
        reqwest::Method::GET,
        &format!("/v1/snapshots/{name}/diff"),
        None,
    )
    .await
}

pub(super) async fn memoria_proxy_branch_create_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<serde_json::Value>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<ErrorResponse>)> {
    memoria_management_proxy_call(
        &state,
        &headers,
        reqwest::Method::POST,
        "/v1/branches",
        Some(body),
    )
    .await
}

pub(super) async fn memoria_proxy_branches_list_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<ErrorResponse>)> {
    memoria_management_proxy_call(&state, &headers, reqwest::Method::GET, "/v1/branches", None)
        .await
}

pub(super) async fn memoria_proxy_branch_checkout_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(name): Path<String>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<ErrorResponse>)> {
    let name = encode_memoria_memory_id(&name);
    memoria_management_proxy_call(
        &state,
        &headers,
        reqwest::Method::POST,
        &format!("/v1/branches/{name}/checkout"),
        None,
    )
    .await
}

pub(super) async fn memoria_proxy_branch_merge_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(name): Path<String>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<ErrorResponse>)> {
    let name = encode_memoria_memory_id(&name);
    memoria_management_proxy_call(
        &state,
        &headers,
        reqwest::Method::POST,
        &format!("/v1/branches/{name}/merge"),
        None,
    )
    .await
}

pub(super) async fn memoria_proxy_branch_diff_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(name): Path<String>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<ErrorResponse>)> {
    let name = encode_memoria_memory_id(&name);
    memoria_management_proxy_call(
        &state,
        &headers,
        reqwest::Method::GET,
        &format!("/v1/branches/{name}/diff"),
        None,
    )
    .await
}

pub(super) async fn memoria_proxy_health_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<ErrorResponse>)> {
    memoria_management_proxy_call(
        &state,
        &headers,
        reqwest::Method::GET,
        "/v1/health/analyze",
        None,
    )
    .await
}

pub(super) async fn memoria_proxy_governance_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<serde_json::Value>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<ErrorResponse>)> {
    memoria_management_proxy_call(
        &state,
        &headers,
        reqwest::Method::POST,
        "/v1/governance",
        Some(body),
    )
    .await
}

pub(super) async fn memoria_proxy_consolidate_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<serde_json::Value>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<ErrorResponse>)> {
    memoria_management_proxy_call(
        &state,
        &headers,
        reqwest::Method::POST,
        "/v1/consolidate",
        Some(body),
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::{MemoriaForwardError, map_memoria_forward_error, require_memoria_consent};
    use super::{
        apply_memory_proxy_identity, encode_memoria_memory_id, exact_memory_ids_for_user_purge,
        is_strict_session_recall, memory_access_for_scopes, memory_proxy_scope,
        normalize_exact_memory_purge_receipt, parse_memoria_forward_status,
        require_completed_memory_read,
    };
    use axum::http::StatusCode;
    use serde_json::json;

    #[test]
    fn memoria_consent_denials_map_to_forbidden_independently_of_guidance() {
        use astra_services::auth::memoria::MemoryAccess;
        for (access, write) in [
            (MemoryAccess::None, false),
            (MemoryAccess::None, true),
            (MemoryAccess::ReadOnly, true),
        ] {
            let error = require_memoria_consent(access, write, false).unwrap_err();
            let (status, body) = map_memoria_forward_error(error);
            assert_eq!(status, StatusCode::FORBIDDEN);
            assert_eq!(body.detail, access.denial_message(write).unwrap());
            assert_eq!(body.error_code.as_deref(), Some("memory_consent_denied"));
        }
        let (status, body) = map_memoria_forward_error(MemoriaForwardError::ConsentDenied(
            "A completely different localized message".into(),
        ));
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert_eq!(body.detail, "A completely different localized message");
        assert_eq!(body.error_code.as_deref(), Some("memory_consent_denied"));
        assert!(require_memoria_consent(MemoryAccess::ReadOnly, false, false).is_ok());
        assert!(require_memoria_consent(MemoryAccess::ReadWrite, true, false).is_ok());
    }

    #[test]
    fn memoria_disabled_codes_preserve_local_hosted_and_revoked_distinctions() {
        use astra_services::auth::memoria::MemoriaCredentialResolution;
        for (resolution, has_website, code) in [
            (
                MemoriaCredentialResolution::<()>::UnboundLocal,
                false,
                "memory_self_hosted_access_disabled",
            ),
            (
                MemoriaCredentialResolution::UnboundLocal,
                true,
                "memory_access_disabled",
            ),
            (
                MemoriaCredentialResolution::Denied,
                false,
                "memory_access_disabled",
            ),
            (
                MemoriaCredentialResolution::Denied,
                true,
                "memory_access_disabled",
            ),
        ] {
            let error = super::disabled_memoria_authority_error(&resolution, has_website);
            let (status, body) = map_memoria_forward_error(error);
            assert_eq!(status, StatusCode::FORBIDDEN);
            assert_eq!(body.error_code.as_deref(), Some(code));
            assert_eq!(
                body.detail,
                "memory access is not enabled for this Astra account"
            );
        }
    }

    #[test]
    fn memoria_forward_mapping_preserves_configuration_and_backend_statuses() {
        assert_eq!(
            map_memoria_forward_error(MemoriaForwardError::Unconfigured).0,
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(
            map_memoria_forward_error(MemoriaForwardError::Backend(
                "Memoria error 401 Unauthorized: revoked".into()
            ))
            .0,
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            map_memoria_forward_error(MemoriaForwardError::Backend(
                "unexpected backend failure".into()
            ))
            .0,
            StatusCode::INTERNAL_SERVER_ERROR
        );
    }

    #[test]
    fn memoria_scope_sets_map_only_to_supported_access_modes() {
        let strings = |values: &[&str]| {
            values
                .iter()
                .map(|value| value.to_string())
                .collect::<Vec<_>>()
        };
        assert_eq!(
            memory_access_for_scopes(&strings(&["identity:read"])),
            Some("none")
        );
        assert_eq!(
            memory_access_for_scopes(&strings(&["memory:read", "identity:read"])),
            Some("read_only")
        );
        assert_eq!(
            memory_access_for_scopes(&strings(&["memory:write", "identity:read", "memory:read",])),
            Some("read_write")
        );
        assert_eq!(memory_access_for_scopes(&strings(&["memory:read"])), None);
        assert_eq!(
            memory_access_for_scopes(&strings(&["identity:read", "admin"])),
            None
        );
    }

    #[test]
    fn apply_memory_proxy_identity_overwrites_user_but_preserves_authorized_session() {
        let body = json!({
            "content": "probe",
            "memory_type": "semantic",
            "user_id": "spoofed-user",
            "session_id": "spoofed-session"
        });

        let out = apply_memory_proxy_identity(body, "real-user", "/v1/memories").unwrap();

        assert_eq!(out["user_id"].as_str(), Some("real-user"));
        assert_eq!(out["session_id"].as_str(), Some("spoofed-session"));
    }

    #[test]
    fn apply_memory_proxy_identity_keeps_authenticated_owner_for_purge() {
        let body = json!({
            "memory_ids": ["m1"],
            "user_id": "spoofed-user",
            "session_id": "spoofed-session"
        });

        let out = apply_memory_proxy_identity(body, "real-user", "/v1/memories/purge").unwrap();

        assert_eq!(out["user_id"], "real-user");
        assert!(out.get("session_id").is_none());
        assert_eq!(out["memory_ids"], json!(["m1"]));
    }

    #[test]
    fn apply_memory_proxy_identity_rejects_non_object_body() {
        assert_eq!(
            apply_memory_proxy_identity(json!([]), "real-user", "/v1/memories").unwrap_err(),
            "memory request body must be a JSON object"
        );
    }

    #[test]
    fn memory_proxy_scope_keeps_authenticated_owner_and_durable_session_distinct() {
        let scope = memory_proxy_scope(
            &json!({"session_id": "session-7", "user_id": "spoofed"}),
            "user-3",
        )
        .unwrap()
        .unwrap();
        assert_eq!(scope.user_id, "user-3");
        assert_eq!(scope.session_id, "session-7");
        assert!(memory_proxy_scope(&json!({"session_id": 7}), "user-3").is_err());
        assert!(memory_proxy_scope(&json!({"session_id": " session-7"}), "user-3").is_err());
    }

    #[test]
    fn only_retrieve_is_a_strict_session_response_contract() {
        assert!(is_strict_session_recall(
            "/v1/memories/retrieve",
            &json!({"session_id": "session-7", "session_scope": "only"})
        ));
        assert!(!is_strict_session_recall(
            "/v1/memories/retrieve",
            &json!({"session_id": "session-7"})
        ));
        assert!(!is_strict_session_recall(
            "/v1/memories",
            &json!({"session_id": "session-7", "session_scope": "only"})
        ));
    }

    #[test]
    fn strict_recall_reconciliation_preserves_filters() {
        let mut request = json!({
            "query": "[@session/active]", "top_k": 3, "memory_types": ["working"],
            "subject_id": "subject-a", "branch": "draft"
        });
        let (limit, list) =
            super::strict_working_list_request(&request, "owner", "session-7").unwrap();
        assert_eq!(limit, 3);
        assert_eq!(list["subject_id"], "subject-a");
        assert_eq!(list["branch"], "draft");
        request["memory_types"] = json!(["semantic"]);
        assert!(super::strict_working_list_request(&request, "owner", "session-7").is_none());
        request["memory_types"] = json!([" working "]);
        request["top_k"] = json!(100);
        let (limit, list) =
            super::strict_working_list_request(&request, "owner", "session-7").unwrap();
        assert_eq!(limit, 100);
        assert_eq!(list["limit"], 50);
        let mut ranked = json!({"items": (0..80).map(|id| json!({"memory_id":format!("ranked-{id}"),"content":"ranked fact"})).collect::<Vec<_>>()});
        let working = json!({"items":[{"memory_id":"new-working", "memory_type":"working", "content":"new fact"}]});
        assert!(astra_memoria::merge_strict_recall_working_memory(
            &mut ranked,
            &working,
            limit
        ));
        assert_eq!(ranked["items"].as_array().unwrap().len(), 81);
        request["explain"] = json!("basic");
        assert!(super::strict_working_list_request(&request, "owner", "session-7").is_none());
    }

    #[test]
    fn strict_recall_reconciliation_appends_only_bounded_working_items() {
        let mut response = json!({
            "items": [{
                "memory_id": "existing",
                "content": "existing fact",
                "memory_type": "episodic",
                "user_id": "user-3",
                "session_id": "session-7"
            }]
        });
        let working = json!({
            "items": [
                {"memory_id": "existing", "memory_type": "working", "content":"existing", "user_id": "user-3", "session_id": "session-7"},
                {"memory_id": "working-1", "memory_type": "working", "content":"first", "user_id": "user-3", "session_id": "session-7"},
                {"memory_id": "working-2", "memory_type": "working", "content":"second", "user_id": "user-3", "session_id": "session-7"}
            ]
        });

        assert!(astra_memoria::merge_strict_recall_working_memory(
            &mut response,
            &working,
            3
        ));
        let items = response["items"].as_array().unwrap();
        assert_eq!(items.len(), 3);
        assert_eq!(items[0]["memory_id"], "existing");
        assert_eq!(items[0]["memory_type"], "working");
        assert_eq!(items[1]["memory_id"], "working-1");
        assert_eq!(items[2]["memory_id"], "working-2");
        assert!(!items.iter().any(|item| item["memory_id"] == "not-working"));
    }

    #[test]
    fn memory_id_is_encoded_as_one_upstream_path_segment() {
        assert_eq!(encode_memoria_memory_id("a/b ?"), "a%2Fb%20%3F");
    }

    #[test]
    fn user_purge_accepts_only_bounded_exact_ids() {
        assert_eq!(
            exact_memory_ids_for_user_purge(&json!({
                "memory_ids": ["m1", "m1", "m2"]
            }))
            .unwrap(),
            vec!["m1".to_string(), "m2".to_string()]
        );
        assert!(exact_memory_ids_for_user_purge(&json!({"topic": "shared"})).is_err());
        assert!(exact_memory_ids_for_user_purge(&json!({"memory_ids": []})).is_err());
        assert!(exact_memory_ids_for_user_purge(&json!({"memory_ids": ["m1", 2]})).is_err());
        let too_many = (0..65).map(|index| format!("m{index}")).collect::<Vec<_>>();
        assert!(exact_memory_ids_for_user_purge(&json!({"memory_ids": too_many})).is_err());
    }

    #[test]
    fn exact_purge_receipt_uses_backend_count_instead_of_requested_count() {
        let ids = vec!["m1".to_string(), "m2".to_string(), "m3".to_string()];
        let receipt = normalize_exact_memory_purge_receipt(json!({"purged": 2}), &ids).unwrap();

        assert_eq!(receipt["status"], "partial");
        assert_eq!(receipt["requested_count"], 3);
        assert_eq!(receipt["deleted_count"], 2);
        assert_eq!(receipt["unresolved_count"], 1);
        assert_eq!(receipt["identity_resolution"], "aggregate_count_only");
        assert_eq!(receipt["requested_memory_ids"], json!(ids));
        assert!(receipt.get("memory_ids").is_none());
        assert_eq!(receipt["receipt_source"], "memoria_purge");
    }

    #[test]
    fn exact_purge_receipt_never_fabricates_success_for_noop_or_ambiguous_response() {
        let ids = vec!["missing".to_string()];
        let noop = normalize_exact_memory_purge_receipt(json!({"deleted_count": 0}), &ids).unwrap();
        assert_eq!(noop["status"], "not_found");
        assert_eq!(noop["deleted_count"], 0);
        assert_eq!(noop["identity_resolution"], "none_requested_confirmed");

        assert!(normalize_exact_memory_purge_receipt(json!({}), &ids).is_err());
        for invalid in [
            json!({"purged": 2}),
            json!({"purged":1,"skipped":true}),
            json!({"purged":1,"skipped":"yes"}),
            json!({"purged":1,"requested_memory_ids":["other"]}),
        ] {
            assert!(normalize_exact_memory_purge_receipt(invalid, &ids).is_err());
        }
        let receipt = normalize_exact_memory_purge_receipt(
            json!({"purged":1,"skipped":false,"warning":"private backend detail"}),
            &ids,
        )
        .unwrap();
        assert_eq!(receipt["status"], "completed");
        assert!(receipt["warning"].is_string());
        assert!(!receipt.to_string().contains("private backend detail"));
    }

    #[test]
    fn correction_receipts_use_only_the_route_target() {
        use astra_tools::memory_tool_contract::validate_correction_request;
        let ids = ["note-1".to_owned()];
        let row = json!({"memory_id":"new","content":"private"});
        for (targets, body, previous) in [
            (&ids[..], json!({"new_content":"corrected"}), Some("note-1")),
            (
                &[][..],
                json!({"query":"style","new_content":"corrected"}),
                None,
            ),
        ] {
            validate_correction_request(&body, targets.first().map(String::as_str)).unwrap();
            let receipt = astra_tools::memoria::memory_write_receipt(
                "update",
                targets,
                StatusCode::OK,
                row.clone(),
            );
            assert_eq!(receipt["replaces_memory_id"].as_str(), previous);
            assert_eq!(receipt["memory_id"], "new");
            assert!(receipt.get("content").is_none());
        }
        assert!(
            validate_correction_request(&json!({"memory_id":"note-2"}), Some("note-1")).is_err()
        );
        assert!(
            validate_correction_request(&json!({"memory_id":"note-2","query":"style"}), None)
                .is_err()
        );
    }

    #[test]
    fn memory_proxy_does_not_turn_incomplete_responses_into_success() {
        assert!(super::require_memory_write_status(StatusCode::PARTIAL_CONTENT).is_err());
        assert!(super::require_memory_write_status(StatusCode::CREATED).is_ok());
        let page = json!({"items":[], "next_cursor":null});
        assert!(require_completed_memory_read(StatusCode::OK, &page).is_ok());
        for status in [StatusCode::ACCEPTED, StatusCode::PARTIAL_CONTENT] {
            assert!(require_completed_memory_read(status, &page).is_err());
        }
        assert!(
            require_completed_memory_read(StatusCode::OK, &json!({"skipped":true,"items":[]}))
                .is_err()
        );
    }

    #[test]
    fn pending_exact_purge_does_not_claim_or_confirm_removal() {
        let ids = vec!["m1".to_string(), "m2".to_string()];
        for status in ["accepted", "queued", "pending"] {
            let receipt =
                normalize_exact_memory_purge_receipt(json!({"status":status,"purged":2}), &ids)
                    .unwrap();
            assert_eq!(receipt, json!({"status":status}));
        }
        assert!(
            normalize_exact_memory_purge_receipt(
                json!({"status":"pending","error":"not actually queued"}),
                &ids
            )
            .is_err()
        );
    }

    #[tokio::test]
    async fn cloud_gateway_projects_actual_server_purge_receipts() {
        use astra_tools::memoria::MemoriaToolGateway;
        use axum::{Json, Router, routing::post};
        use serde_json::Value;

        let app = Router::new()
            .route("/memory/snapshots", post(|| async { StatusCode::CREATED }))
            .route(
                "/memory/purge",
                post(|Json(body): Json<Value>| async move {
                    let ids = exact_memory_ids_for_user_purge(&body).unwrap();
                    let matched = ids.iter().filter(|id| id.starts_with("found")).count();
                    Json(
                        normalize_exact_memory_purge_receipt(json!({"purged":matched}), &ids)
                            .unwrap(),
                    )
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let gateway = MemoriaToolGateway::new(
            Some(format!("http://{}", listener.local_addr().unwrap())),
            Some("test".into()),
        );
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        for (ids, status, deleted, resolution) in [
            (
                ["absent1", "absent2"],
                "not_found",
                0,
                "none_requested_confirmed",
            ),
            (["found1", "absent2"], "partial", 1, "aggregate_count_only"),
            (
                ["found1", "found2"],
                "completed",
                2,
                "all_requested_confirmed",
            ),
        ] {
            let session = format!("server-purge-projection-{status}");
            MemoriaToolGateway::record_recall_for_producer(
                &session,
                None,
                "test",
                1,
                ids.map(str::to_owned).to_vec(),
            );
            let result = gateway
                .call(
                    "forget",
                    &json!({"session_id":session,"memory_ids":ids,"reason":"test exact removal"}),
                )
                .await;
            assert_eq!(
                serde_json::from_str::<Value>(&result).unwrap(),
                json!({
                    "status":status, "requested_count":2, "deleted_count":deleted,
                    "unresolved_count":2-deleted, "identity_resolution":resolution
                })
            );
            // Even partial or absent matches make the original selection stale.
            assert!(MemoriaToolGateway::latest_recall(&session).is_none());
            MemoriaToolGateway::reset_session_process_state(&session);
        }
        server.abort();
    }

    #[test]
    fn parse_memoria_forward_status_extracts_downstream_http_code() {
        assert_eq!(
            parse_memoria_forward_status(
                "Memoria error 422 Unprocessable Entity: Invalid memory type: session_memory"
            ),
            Some(StatusCode::UNPROCESSABLE_ENTITY)
        );
        assert_eq!(
            parse_memoria_forward_status("Memoria error 500 Internal Server Error: boom"),
            Some(StatusCode::INTERNAL_SERVER_ERROR)
        );
        assert_eq!(parse_memoria_forward_status("random error"), None);
    }
}
