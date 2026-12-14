use crate::storage::database_user_from_row;
use astra_core::{
    EdgeTokenAuthConfig, ErrorResponse, JwtSettings, MatrixOneSettings, ProviderRequestAuthConfig,
    SharedPool, bearer_token, error_response, error_response_coded,
    identity::{USER_ID_MAX_LEN, USERNAME_MAX_LEN},
    internal_error, is_duplicate_key_error,
};
use async_trait::async_trait;
use axum::{
    Json,
    http::{HeaderMap, StatusCode},
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use bcrypt::{hash as bcrypt_hash, verify as bcrypt_verify};
use futures_util::FutureExt as _;
use hmac::{Hmac, Mac};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

const MOI_USER_TOKEN_PREFIX: &str = "moi-user-token-v1";
pub const MOI_RUNNER_TERMINAL_PREFIX: &str = "moi-runner-terminal-v1.";
pub(crate) const RUNNER_TERMINAL_OWNER_PREFIX: &str = "external_authorized:moi-terminal:";

/// Stable cursor owner for one terminal credential. This is a storage key,
/// never proof of authorization. MOI must approve each request independently.
pub fn runner_terminal_owner_id(token: &str) -> String {
    use sha2::Digest;
    let mut digest = Sha256::new();
    digest.update(b"astra.moi-runner-terminal.v1\0");
    digest.update(token.as_bytes());
    format!("{RUNNER_TERMINAL_OWNER_PREFIX}{:x}", digest.finalize())
}

/// Resolve bcrypt cost from `ASTRA_BCRYPT_COST`, falling back to `bcrypt::DEFAULT_COST` (12).
/// Tests set a low cost (e.g. `4`) to avoid multi-hundred-millisecond hashing in debug builds;
/// production leaves the env var unset. Cached after first read via OnceLock.
fn bcrypt_cost_from_env() -> u32 {
    static COST: std::sync::OnceLock<u32> = std::sync::OnceLock::new();
    *COST.get_or_init(|| {
        std::env::var("ASTRA_BCRYPT_COST")
            .ok()
            .and_then(|v| v.trim().parse::<u32>().ok())
            .filter(|c| (4..=bcrypt::DEFAULT_COST).contains(c))
            .unwrap_or(bcrypt::DEFAULT_COST)
    })
}
use chrono::{Duration as ChronoDuration, Utc};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use sqlx::{MySql, Row, query};
use tracing::warn;
use uuid::Uuid;

mod admin;
mod browser;
mod cache;
mod encryption;
pub mod external;
mod jwt;
pub mod memoria;
pub mod provider_request;
mod refresh;
pub mod session;
pub mod uc;
mod validation;
mod verified;

pub use admin::{
    DatabaseAdminAuditReader, DatabaseAdminAuthorizer, DatabaseAdminInitializer,
    DatabaseAdminTokenReader, DatabaseAdminTokenWriter, DatabaseAdminUserRoleManager,
};
pub use admin::{
    UnconfiguredAdminAuditReader, UnconfiguredAdminAuthorizer, UnconfiguredAdminInitializer,
    UnconfiguredAdminTokenReader, UnconfiguredAdminTokenWriter, UnconfiguredAdminUserRoleManager,
};
pub use browser::{BrowserSessionCreated, BrowserSessionRequest};
pub use encryption::FernetTokenEncryptor;
use encryption::sha256_hex;
use external::validate_provider_runtime_context;
pub use external::{
    ExternalAuthProviderConfig, ExternalAuthorizeRequestData, ExternalAuthorizedRequest,
    ExternalCatalogResponse, ExternalMemoryIdentity, ExternalProviderClient,
    ExternalRequestDescriptor, ExternalRuntimeContextRequestData, ExternalRuntimeContextResponse,
    HttpExternalProviderClient,
};
use jwt::{JwtTokenClaims, create_jwt_token, decode_jwt_claims, decode_jwt_claims_with_detail};
pub use provider_request::{ProviderAuthorizedRequest, ProviderRequestDescriptor};
pub use session::UnconfiguredSessionService;
pub use session::{
    DatabaseSessionService, ExecutionContinuationGrant, ProviderSessionCreationIdentity,
    SessionActivityCursor, SessionActivityRecord, SessionCreateRequestData, SessionCreationResult,
    SessionListCursor, SessionListFilter, SessionListRecord, SessionRecord, SessionService,
    SessionUpdateRequestData,
};
use validation::validate_register_request;

type AuthHttpError = (StatusCode, Json<ErrorResponse>);
type EdgeRevocationResult = Result<(), AuthHttpError>;
type EdgeRevocationFlight =
    futures_util::future::Shared<futures_util::future::BoxFuture<'static, EdgeRevocationResult>>;
type ExternalRequestAuthHeaders = Option<(String, String, String)>;
type ParsedTokenSession = (String, String, Option<String>);
type HmacSha256 = Hmac<Sha256>;
const PROVIDER_REQUEST_TOKEN_PREFIX: &str = "moi-provider-v1";
const PROVIDER_REQUEST_MAX_TTL_SECONDS: i64 = 300;
const PROVIDER_REQUEST_CLOCK_SKEW_SECONDS: i64 = 60;
const REAUTHENTICATION_PROOF_TTL_SECONDS: i64 = 300;
const AUTH_PASSWORD_MAX_BYTES: usize = 72;
const USER_TOKEN_PURPOSE_EDGE_REGISTRATION: &str = "edge_registration";

fn moi_edge_user_id(subject: &str) -> String {
    format!("external_authorized:moi:{subject}")
}

/// Claims carried by a `moi-user-token-v1` token minted by moi-core /
/// moi-backend (`UserTokenSigner`). Field semantics mirror the Go struct.
#[derive(Debug, Deserialize)]
struct UserTokenClaims {
    sub: String,
    workspace_id: String,
    #[serde(default)]
    iss: String,
    #[serde(default)]
    #[allow(dead_code)]
    iat: i64,
    exp: i64,
    #[serde(default)]
    edge_agent_id: String,
    #[serde(default)]
    jti: String,
    /// Empty means "runtime" (server-to-server).
    #[serde(default)]
    purpose: String,
}

/// Verify a `moi-user-token-v1.<claims>.<sig>` token locally with the shared
/// HMAC key, mirroring moi-core's `UserTokenSigner.Verify` semantics.
fn verify_user_token(key: &str, token: &str) -> Result<UserTokenClaims, AuthHttpError> {
    if key.is_empty() {
        return Err(edge_token_auth_error(
            "Edge token verification key is not configured",
        ));
    }
    let mut parts = token.split('.');
    let (Some(prefix), Some(encoded_claims), Some(encoded_signature), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err(edge_token_auth_error("Edge token is malformed"));
    };
    if prefix != MOI_USER_TOKEN_PREFIX {
        return Err(edge_token_auth_error("Edge token is malformed"));
    }
    if !verify_provider_request_signature(key.as_bytes(), encoded_claims, encoded_signature) {
        return Err(edge_token_auth_error("Edge token signature is invalid"));
    }
    let claims_bytes = URL_SAFE_NO_PAD
        .decode(encoded_claims)
        .map_err(|_| edge_token_auth_error("Edge token claims are malformed"))?;
    let claims: UserTokenClaims = serde_json::from_slice(&claims_bytes)
        .map_err(|_| edge_token_auth_error("Edge token claims are malformed"))?;
    // `>` (not `>=`): the token is accepted through the exp second, matching
    // the Go verifiers (moi-backend edgetoken, moi-core astraauth).
    if claims.exp <= 0 || Utc::now().timestamp() > claims.exp {
        return Err(edge_token_auth_error("Edge token has expired"));
    }
    if claims.sub.is_empty() {
        return Err(edge_token_auth_error("Edge token subject is missing"));
    }
    if claims.workspace_id.is_empty() {
        return Err(edge_token_auth_error("Edge token workspace_id is missing"));
    }
    // moi-backend only mints edge-registration tokens for astra; fail closed
    // on any other purpose claiming that issuer.
    if claims.iss == "moi-backend" && claims.purpose != USER_TOKEN_PURPOSE_EDGE_REGISTRATION {
        return Err(edge_token_auth_error(
            "Edge token issuer moi-backend requires edge_registration purpose",
        ));
    }
    if claims.purpose == USER_TOKEN_PURPOSE_EDGE_REGISTRATION
        && (claims.edge_agent_id.is_empty() || claims.jti.is_empty())
    {
        return Err(edge_token_auth_error(
            "Edge registration token requires edge_agent_id and jti",
        ));
    }
    Ok(claims)
}

fn edge_token_auth_error(message: impl Into<String>) -> AuthHttpError {
    error_response_coded(
        StatusCode::UNAUTHORIZED,
        message.into(),
        "edge_token_auth_invalid",
    )
}

#[derive(Debug, Deserialize)]
struct ProviderRequestClaims {
    sub: String,
    scope: String,
    provider: String,
    method: String,
    path: String,
    route: String,
    request_id: String,
    body_digest: String,
    nonce: String,
    iat: i64,
    exp: i64,
}

fn verify_provider_request_hmac_token(
    expected_provider: &str,
    key: &str,
    bearer_token: &str,
    request: &ProviderRequestDescriptor,
) -> Result<ProviderAuthorizedRequest, AuthHttpError> {
    if key.is_empty() || key.trim() != key {
        return Err(provider_request_auth_error(
            "Provider request HMAC key is not configured",
        ));
    }
    let token = bearer_token.strip_prefix("Bearer ").ok_or_else(|| {
        error_response_coded(
            StatusCode::UNAUTHORIZED,
            "Provider request token must use Bearer authorization",
            "provider_request_auth_invalid",
        )
    })?;
    if token.is_empty() || token.trim() != token {
        return Err(provider_request_auth_error(
            "Provider request token must not be empty or padded",
        ));
    }
    let mut parts = token.split('.');
    let Some(prefix) = parts.next() else {
        return Err(provider_request_auth_error(
            "Provider request token is malformed",
        ));
    };
    let Some(encoded_claims) = parts.next() else {
        return Err(provider_request_auth_error(
            "Provider request token is malformed",
        ));
    };
    let Some(encoded_signature) = parts.next() else {
        return Err(provider_request_auth_error(
            "Provider request token is malformed",
        ));
    };
    if parts.next().is_some() || prefix != PROVIDER_REQUEST_TOKEN_PREFIX {
        return Err(provider_request_auth_error(
            "Provider request token is malformed",
        ));
    }
    if !verify_provider_request_signature(key.as_bytes(), encoded_claims, encoded_signature) {
        return Err(provider_request_auth_error(
            "Provider request token signature is invalid",
        ));
    }
    let claims_bytes = URL_SAFE_NO_PAD
        .decode(encoded_claims)
        .map_err(|_| provider_request_auth_error("Provider request token claims are malformed"))?;
    let claims: ProviderRequestClaims = serde_json::from_slice(&claims_bytes)
        .map_err(|_| provider_request_auth_error("Provider request token claims are malformed"))?;
    validate_provider_request_claims(expected_provider, &claims, request)?;
    Ok(ProviderAuthorizedRequest {
        provider_id: expected_provider.to_string(),
        external_subject: claims.sub,
        provider_scope_id: claims.scope,
        request_authorization_id: format!(
            "{PROVIDER_REQUEST_TOKEN_PREFIX}:{}:{}:{}",
            claims.provider, claims.request_id, claims.nonce
        ),
        expires_at_unix: claims.exp,
    })
}

fn validate_provider_request_claims(
    expected_provider: &str,
    claims: &ProviderRequestClaims,
    request: &ProviderRequestDescriptor,
) -> Result<(), AuthHttpError> {
    for (field, value) in [
        ("sub", claims.sub.as_str()),
        ("scope", claims.scope.as_str()),
        ("provider", claims.provider.as_str()),
        ("method", claims.method.as_str()),
        ("path", claims.path.as_str()),
        ("route", claims.route.as_str()),
        ("request_id", claims.request_id.as_str()),
        ("body_digest", claims.body_digest.as_str()),
        ("nonce", claims.nonce.as_str()),
    ] {
        if value.is_empty() || value.trim() != value {
            return Err(provider_request_auth_error(format!(
                "Provider request claim {field} must not be empty or padded"
            )));
        }
    }
    if claims.provider != expected_provider {
        return Err(provider_request_auth_error(
            "Provider request token provider does not match request provider",
        ));
    }
    if claims.method != request.method {
        return Err(provider_request_auth_error(
            "Provider request token method does not match request method",
        ));
    }
    if claims.path != request.path {
        return Err(provider_request_auth_error(
            "Provider request token path does not match request path",
        ));
    }
    if request
        .route
        .as_deref()
        .is_none_or(|route| route != claims.route)
    {
        return Err(provider_request_auth_error(
            "Provider request token route does not match request descriptor",
        ));
    }
    if request
        .request_id
        .as_deref()
        .is_none_or(|request_id| request_id != claims.request_id)
    {
        return Err(provider_request_auth_error(
            "Provider request token request_id does not match request descriptor",
        ));
    }
    if request
        .body_digest
        .as_deref()
        .is_none_or(|body_digest| body_digest != claims.body_digest)
    {
        return Err(provider_request_auth_error(
            "Provider request token body_digest does not match request body",
        ));
    }
    if claims.iat <= 0 || claims.exp <= 0 || claims.exp <= claims.iat {
        return Err(provider_request_auth_error(
            "Provider request token time claims are invalid",
        ));
    }
    if claims.exp - claims.iat > PROVIDER_REQUEST_MAX_TTL_SECONDS {
        return Err(provider_request_auth_error(
            "Provider request token TTL exceeds the maximum allowed window",
        ));
    }
    let now = Utc::now().timestamp();
    if claims.iat > now + PROVIDER_REQUEST_CLOCK_SKEW_SECONDS {
        return Err(provider_request_auth_error(
            "Provider request token was issued in the future",
        ));
    }
    if now >= claims.exp {
        return Err(provider_request_auth_error(
            "Provider request token has expired",
        ));
    }
    Ok(())
}

fn provider_request_auth_error(message: impl Into<String>) -> AuthHttpError {
    error_response_coded(
        StatusCode::UNAUTHORIZED,
        message.into(),
        "provider_request_auth_invalid",
    )
}

fn execution_continuation_denied() -> AuthHttpError {
    error_response_coded(
        StatusCode::FORBIDDEN,
        "Execution continuation is not authorized",
        "execution_continuation_denied",
    )
}

fn execution_continuation_unavailable() -> AuthHttpError {
    error_response_coded(
        StatusCode::SERVICE_UNAVAILABLE,
        "Execution continuation authorization is temporarily unavailable",
        "execution_continuation_unavailable",
    )
}

fn execution_continuation_db_error(_error: sqlx::Error, operation: &'static str) -> AuthHttpError {
    warn!(
        target: "astra_services::auth",
        operation,
        "execution continuation authorization database check unavailable"
    );
    execution_continuation_unavailable()
}

fn execution_continuation_provider_error(error: AuthHttpError) -> AuthHttpError {
    match error.0 {
        StatusCode::FORBIDDEN | StatusCode::UNAUTHORIZED | StatusCode::NOT_FOUND => {
            execution_continuation_denied()
        }
        StatusCode::SERVICE_UNAVAILABLE | StatusCode::INTERNAL_SERVER_ERROR => {
            execution_continuation_unavailable()
        }
        _ => execution_continuation_unavailable(),
    }
}

#[cfg(test)]
fn provider_request_signature(key: &[u8], encoded_claims: &str) -> String {
    let mut mac = HmacSha256::new_from_slice(key).expect("HMAC-SHA256 accepts keys of any length");
    mac.update(encoded_claims.as_bytes());
    URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes())
}

fn verify_provider_request_signature(
    key: &[u8],
    encoded_claims: &str,
    encoded_signature: &str,
) -> bool {
    let Ok(signature) = URL_SAFE_NO_PAD.decode(encoded_signature) else {
        return false;
    };
    let Ok(mut mac) = HmacSha256::new_from_slice(key) else {
        return false;
    };
    mac.update(encoded_claims.as_bytes());
    mac.verify_slice(&signature).is_ok()
}

/// Outcome of resolving the edge-registration binding for a credential.
///
/// Distinguishing "not an edge token" from "edge token with no agent binding"
/// matters on the edge WebSocket path: the former is a first-party credential
/// accepted with no binding, the latter is a runtime (server-to-server) token
/// that must be rejected. Collapsing both into `None` would let a runtime token
/// through with an unverified, self-reported `edge_agent_id`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EdgeTokenBinding {
    /// Not an edge-registration token (internal/first-party credential, or a
    /// backend without external-provider edge support). Accept with no binding.
    NotEdgeToken,
    /// An edge-registration token bound to a specific agent and workspace.
    Bound {
        edge_agent_id: String,
        /// Owning workspace (`provider_scope_id` from the external auth response).
        workspace_id: String,
    },
    /// A recognized provider token that carries no `edge_agent_id` binding (e.g.
    /// a runtime server-to-server token). Must be rejected on the edge WS path.
    MissingBinding,
}

/// Authentication mechanism established by the verifier for this request.
/// Provider identity alone cannot distinguish existing user tokens from the
/// request-bound HMAC mechanism.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RequestAuthMechanism {
    /// Successfully verified through the existing current-user credential path.
    KnownLegacy,
    /// Successfully verified against this request's method, path, body and nonce.
    RequestBoundHmac,
    /// An existing custom verifier supplied no explicit mechanism evidence.
    Unspecified,
}

#[derive(Clone, Debug)]
pub struct RequestAuthResult {
    pub principal: AuthPrincipal,
    pub mechanism: RequestAuthMechanism,
}

#[async_trait]
pub trait AuthService: Send + Sync {
    async fn reauthentication_options(
        &self,
        _user_id: &str,
    ) -> Result<serde_json::Value, AuthHttpError> {
        Ok(serde_json::json!({"method":"password"}))
    }
    async fn register(
        &self,
        request: AuthRegisterRequestData,
    ) -> Result<AuthUserRecord, (StatusCode, Json<ErrorResponse>)>;

    async fn login(
        &self,
        request: AuthLoginRequestData,
    ) -> Result<AuthTokenRecord, (StatusCode, Json<ErrorResponse>)>;

    /// The authentication service owns verification, identity, session and binding.
    async fn login_memoria(
        &self,
        _connection_key: &str,
    ) -> Result<memoria::MemoriaLogin, (StatusCode, Json<ErrorResponse>)> {
        Err(error_response(
            StatusCode::NOT_IMPLEMENTED,
            "Verified identity login is not configured",
        ))
    }

    fn memoria_credentials(&self) -> Option<memoria::MemoriaCredentialResolver> {
        None
    }

    fn uc_discovery(&self) -> Option<uc::UcDiscovery> {
        None
    }

    async fn disconnect_memoria(
        &self,
        _user_id: &str,
    ) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
        Err(error_response(
            StatusCode::NOT_IMPLEMENTED,
            "Memoria connection is not configured",
        ))
    }

    async fn create_browser_session(
        &self,
        _request: BrowserSessionRequest,
    ) -> Result<BrowserSessionCreated, AuthHttpError> {
        Err(error_response(
            StatusCode::NOT_IMPLEMENTED,
            "Browser sessions are not configured",
        ))
    }

    async fn refresh(
        &self,
        request: AuthRefreshRequestData,
    ) -> Result<AuthTokenRecord, (StatusCode, Json<ErrorResponse>)>;

    async fn logout(
        &self,
        request: AuthRefreshRequestData,
    ) -> Result<(), (StatusCode, Json<ErrorResponse>)>;

    async fn current_user(
        &self,
        headers: &HeaderMap,
    ) -> Result<AuthUserRecord, (StatusCode, Json<ErrorResponse>)>;

    async fn reauthenticate(
        &self,
        _user_id: &str,
        _request: ReauthenticationRequestData,
    ) -> Result<ReauthenticationProofRecord, (StatusCode, Json<ErrorResponse>)> {
        Err(error_response(
            StatusCode::NOT_IMPLEMENTED,
            "Reauthentication is not configured",
        ))
    }

    async fn consume_reauthentication_proof(
        &self,
        _user_id: &str,
        _purpose: ReauthenticationPurpose,
        _proof: &str,
    ) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
        Err(error_response(
            StatusCode::NOT_IMPLEMENTED,
            "Reauthentication is not configured",
        ))
    }

    async fn current_principal(
        &self,
        headers: &HeaderMap,
    ) -> Result<AuthPrincipal, (StatusCode, Json<ErrorResponse>)> {
        self.current_user(headers)
            .await
            .map(AuthPrincipal::internal)
    }

    async fn current_principal_for_request(
        &self,
        headers: &HeaderMap,
        _request: ProviderRequestDescriptor,
    ) -> Result<AuthPrincipal, (StatusCode, Json<ErrorResponse>)> {
        self.current_principal(headers).await
    }

    /// Existing custom request verifiers remain authoritative. Their successful
    /// result is deliberately unspecified: consumers must not infer legacy
    /// admission from a provider principal or retry another verifier.
    async fn current_principal_for_request_with_provenance(
        &self,
        headers: &HeaderMap,
        request: ProviderRequestDescriptor,
    ) -> Result<RequestAuthResult, (StatusCode, Json<ErrorResponse>)> {
        self.current_principal_for_request(headers, request)
            .await
            .map(|principal| RequestAuthResult {
                principal,
                mechanism: RequestAuthMechanism::Unspecified,
            })
    }

    /// Fresh authorization from a store-created canonical admission before
    /// claiming execution. Serialized provenance alone cannot grant a principal.
    async fn reauthorize_execution_handoff(
        &self,
        _admission: &crate::runs::StoredRunAdmission,
    ) -> Result<AuthPrincipal, AuthHttpError> {
        Err(execution_continuation_unavailable())
    }

    /// Resolve the edge binding for the presented credential.
    ///
    /// Returns [`EdgeTokenBinding::Bound`] for an edge-registration token bound
    /// to an agent + workspace, [`EdgeTokenBinding::MissingBinding`] for a
    /// recognized provider token with no agent binding (a runtime token, which
    /// the edge WS path must reject), [`EdgeTokenBinding::NotEdgeToken`] for a
    /// first-party credential (accepted with no binding), and `Err` when the
    /// credential is rejected (revoked or invalid).
    ///
    /// The default returns [`EdgeTokenBinding::NotEdgeToken`] so backends and
    /// test stubs that do not support edge registration impose no binding.
    async fn edge_registration_binding(
        &self,
        _token: &str,
    ) -> Result<EdgeTokenBinding, (StatusCode, Json<ErrorResponse>)> {
        Ok(EdgeTokenBinding::NotEdgeToken)
    }

    /// Validate a replacement credential locally for the same authenticated
    /// managed socket. MOI rechecks revocation and current registration before
    /// releasing an invocation's Product credential.
    fn matches_managed_registration_renewal(
        &self,
        _token: &str,
        _subject: &str,
        _workspace_id: &str,
        _edge_agent_id: &str,
    ) -> bool {
        false
    }

    /// Provider callbacks carrying Edge registration credentials must use the
    /// MOI control-plane gateway configured to verify those registrations.
    fn is_trusted_moi_executor_dispatch_endpoint(&self, _endpoint: &str) -> bool {
        false
    }

    /// List catalog for an authorized-request principal (edge-JWT) using scope and subject
    /// directly, without a session handle.
    async fn external_catalog_by_scope(
        &self,
        _principal: &AuthPrincipal,
    ) -> Result<ExternalCatalogResponse, (StatusCode, Json<ErrorResponse>)> {
        Err(error_response(
            StatusCode::NOT_IMPLEMENTED,
            "External runtime catalog (by scope) is not configured",
        ))
    }

    /// Issue runtime context for an authorized-request principal (edge-JWT) using scope and
    /// subject directly, without a session handle.
    async fn external_runtime_context_by_scope(
        &self,
        _principal: &AuthPrincipal,
        _request: ExternalRuntimeContextRequestData,
    ) -> Result<ExternalRuntimeContextResponse, (StatusCode, Json<ErrorResponse>)> {
        Err(error_response(
            StatusCode::NOT_IMPLEMENTED,
            "External runtime context (by scope) is not configured",
        ))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AuthRegisterRequestData {
    pub username: String,
    pub email: String,
    pub password: String,
    pub display_name: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AuthLoginRequestData {
    pub username: String,
    pub password: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AuthRefreshRequestData {
    pub refresh_token: String,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ReauthenticationPurpose {
    DeviceTrust,
    DeviceReenroll,
    SessionForcedTakeover,
}

impl ReauthenticationPurpose {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::DeviceTrust => "device_trust",
            Self::DeviceReenroll => "device_reenroll",
            Self::SessionForcedTakeover => "session_forced_takeover",
        }
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct ReauthenticationRequestData {
    pub password: String,
    pub memoria_proof: Option<String>,
    pub purpose: ReauthenticationPurpose,
}

#[derive(Clone, PartialEq, Eq)]
pub struct ReauthenticationProofRecord {
    pub proof: String,
    pub purpose: ReauthenticationPurpose,
    pub expires_in: u32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AuthUserRecord {
    pub user_id: String,
    pub username: String,
    pub email: String,
    pub display_name: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AuthPrincipal {
    pub user: AuthUserRecord,
    pub session_id: Option<String>,
    pub execution_continuation: Option<ExecutionContinuationGrant>,
    pub origin: AuthPrincipalOrigin,
}

/// Original authenticated identity references, never retained credentials or
/// permission to resume execution. Only AuthService may reauthorize a stored
/// Run admission; a fresh login by the same user is not the original session.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ExecutionAuthenticationProvenance {
    LocalSession {
        user_id: String,
        session_id: String,
        execution_continuation: Option<ExecutionContinuationGrant>,
    },
    VerifiedProviderSession {
        user_id: String,
        session_id: String,
        provider_id: String,
        external_subject: String,
        execution_continuation: Option<ExecutionContinuationGrant>,
    },
    ProviderRequest {
        user_id: String,
        provider_id: String,
        external_subject: String,
        provider_scope_id: String,
        request_authorization_id: String,
    },
}

impl ExecutionAuthenticationProvenance {
    /// The MOI service can supply its own signed run and capability descriptors.
    /// MOI Edge registrations and locally verified runtime tokens cannot do so.
    pub fn moi_service_workspace_and_edge_user(&self) -> Option<(&str, String)> {
        match self {
            Self::ProviderRequest {
                provider_id,
                external_subject,
                provider_scope_id,
                request_authorization_id,
                ..
            } if provider_id == "moi"
                && request_authorization_id
                    .strip_prefix(PROVIDER_REQUEST_TOKEN_PREFIX)
                    .is_some_and(|suffix| suffix.starts_with(":moi:")) =>
            {
                Some((provider_scope_id, moi_edge_user_id(external_subject)))
            }
            _ => None,
        }
    }

    pub fn user_id(&self) -> &str {
        match self {
            Self::LocalSession { user_id, .. }
            | Self::VerifiedProviderSession { user_id, .. }
            | Self::ProviderRequest { user_id, .. } => user_id,
        }
    }
}

impl AuthPrincipal {
    pub fn execution_authentication_provenance(&self) -> Option<ExecutionAuthenticationProvenance> {
        let user_id = self.user.user_id.clone();
        Some(match &self.origin {
            AuthPrincipalOrigin::Internal => ExecutionAuthenticationProvenance::LocalSession {
                user_id,
                session_id: self.session_id.clone()?,
                execution_continuation: self.execution_continuation.clone(),
            },
            AuthPrincipalOrigin::VerifiedProvider {
                provider_id,
                external_subject,
            } => ExecutionAuthenticationProvenance::VerifiedProviderSession {
                user_id,
                session_id: self.session_id.clone()?,
                provider_id: provider_id.clone(),
                external_subject: external_subject.clone(),
                execution_continuation: self.execution_continuation.clone(),
            },
            AuthPrincipalOrigin::ProviderAuthorizedRequest(context) => {
                ExecutionAuthenticationProvenance::ProviderRequest {
                    user_id,
                    provider_id: context.provider_id.clone(),
                    external_subject: context.external_subject.clone(),
                    provider_scope_id: context.provider_scope_id.clone(),
                    request_authorization_id: context.request_authorization_id.clone(),
                }
            }
        })
    }

    pub fn is_provider_authorized_request(&self) -> bool {
        matches!(
            self.origin,
            AuthPrincipalOrigin::ProviderAuthorizedRequest(_)
        )
    }

    /// Returns true when the principal was authenticated via an edge-registration
    /// token (i.e. a long-lived token bound to a specific edge_agent_id, issued
    /// by moi-backend). False for runtime tokens (short-lived, server-to-server).
    pub fn is_edge_registration(&self) -> bool {
        matches!(
            &self.origin,
            AuthPrincipalOrigin::ProviderAuthorizedRequest(ctx) if ctx.edge_agent_id.is_some()
        )
    }

    pub fn is_runner_terminal(&self) -> bool {
        matches!(
            &self.origin,
            AuthPrincipalOrigin::ProviderAuthorizedRequest(context) if context.runner_terminal.is_some()
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AuthPrincipalOrigin {
    Internal,
    VerifiedProvider {
        provider_id: String,
        external_subject: String,
    },
    ProviderAuthorizedRequest(AuthProviderAuthorizedRequestContext),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AuthProviderAuthorizedRequestContext {
    pub provider_id: String,
    pub external_subject: String,
    /// Opaque scope key returned by the external provider in `authorize_request`.
    ///
    /// **Mapping assumption (MOI provider only):** the MOI provider maps its
    /// workspace identity 1:1 onto this field, so callers that need a workspace
    /// identity (e.g. edge pool workspace isolation) read it as `workspace_id`.
    /// This assumption lives in the auth service (`principal_from_edge_token`
    /// and `edge_ws_handler`) and must be revisited if a different provider
    /// uses a non-identity scope mapping.
    pub provider_scope_id: String,
    pub request_authorization_id: String,
    /// Present when the token is an edge-registration token; the bound edge
    /// agent id resolved from the provider during Phase 1 (`current_principal`).
    /// Phase 1.5 in `edge_ws_handler` reads this directly — no second provider
    /// call is needed. `None` for runtime tokens (matrixflow server-to-server).
    pub edge_agent_id: Option<String>,
    pub runner_terminal: Option<RunnerTerminalCredential>,
}

#[derive(Clone, PartialEq, Eq)]
pub struct RunnerTerminalCredential(String);

impl std::fmt::Debug for RunnerTerminalCredential {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RunnerTerminalCredential(<redacted>)")
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AuthTokenRecord {
    pub user_id: String,
    pub access_token: String,
    pub refresh_token: String,
    pub token_type: String,
    pub expires_in: u32,
}

#[derive(Clone)]
pub struct DatabaseAuthService {
    matrixone: MatrixOneSettings,
    pool: Option<SharedPool>,
    /// Optional control-plane pool reserved for authentication. Keeping
    /// authentication off the long-running work pool prevents a burst of
    /// agent/session persistence from starving login, registration, refresh,
    /// and logout for every user.
    control_pool: Option<SharedPool>,
    jwt: JwtSettings,
    authentication_cache: Arc<cache::AuthenticationCache>,
    encryptor: Option<FernetTokenEncryptor>,
    memoria_provider: Option<memoria::MemoriaProvider>,
    uc_provider: Option<uc::UcNativeProvider>,
    ext_providers: Vec<ExternalAuthProviderConfig>,
    external_client: std::sync::Arc<dyn ExternalProviderClient>,
    provider_request_auth: Vec<ProviderRequestAuthConfig>,
    provider_request_replay_cache: Arc<Mutex<HashMap<String, i64>>>,
    edge_token_auth: Option<EdgeTokenAuthConfig>,
    /// Short-TTL cache of jtis that passed the moi-core revocation check, so
    /// per-request revocation on the HTTP surface stays cheap. Only positive
    /// results are cached; denied/unavailable always fail closed uncached.
    edge_revocation_ok_cache: Arc<Mutex<HashMap<String, std::time::Instant>>>,
    /// Per-JTI shared checks. Weak entries avoid retaining attacker- or
    /// issuer-controlled JTIs after the last waiter receives the result.
    edge_revocation_inflight: Arc<Mutex<HashMap<String, std::sync::Weak<EdgeRevocationFlight>>>>,
}

#[derive(Clone, Debug)]
pub struct DatabaseUserRecord {
    pub user_id: String,
    pub username: String,
    pub email: String,
    pub password_hash: String,
    pub display_name: Option<String>,
    pub is_active: bool,
}

use std::fmt;

impl fmt::Debug for DatabaseAuthService {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DatabaseAuthService")
            .field("matrixone", &self.matrixone)
            .field("pool_configured", &self.pool.is_some())
            .field("control_pool_configured", &self.control_pool.is_some())
            .field("jwt", &self.jwt)
            .field("encryptor_configured", &self.encryptor.is_some())
            .field(
                "provider_request_auth_count",
                &self.provider_request_auth.len(),
            )
            .finish()
    }
}

impl DatabaseAuthService {
    pub fn new(matrixone: MatrixOneSettings, jwt: JwtSettings) -> Self {
        Self {
            matrixone,
            jwt,
            authentication_cache: Arc::default(),
            pool: None,
            control_pool: None,
            encryptor: None,
            memoria_provider: None,
            uc_provider: None,
            ext_providers: Vec::new(),
            external_client: HttpExternalProviderClient::shared(),
            provider_request_auth: Vec::new(),
            provider_request_replay_cache: Arc::new(Mutex::new(HashMap::new())),
            edge_revocation_ok_cache: Arc::new(Mutex::new(HashMap::new())),
            edge_revocation_inflight: Arc::new(Mutex::new(HashMap::new())),
            edge_token_auth: None,
        }
    }

    async fn fetch_user_by_username(
        &self,
        executor: impl sqlx::Executor<'_, Database = MySql>,
        username: &str,
    ) -> Result<Option<DatabaseUserRecord>, sqlx::Error> {
        query(
            "SELECT user_id, username, email, password_hash, display_name, is_active \
             FROM auth_users WHERE username = ? LIMIT 1",
        )
        .bind(username)
        .fetch_optional(executor)
        .await
        .and_then(|row| row.map(database_user_from_row).transpose())
    }

    async fn fetch_user_by_email(
        &self,
        executor: impl sqlx::Executor<'_, Database = MySql>,
        email: &str,
    ) -> Result<Option<DatabaseUserRecord>, sqlx::Error> {
        query(
            "SELECT user_id, username, email, password_hash, display_name, is_active \
             FROM auth_users WHERE email = ? LIMIT 1",
        )
        .bind(email)
        .fetch_optional(executor)
        .await
        .and_then(|row| row.map(database_user_from_row).transpose())
    }

    async fn fetch_user_by_id_or_username(
        &self,
        executor: impl sqlx::Executor<'_, Database = MySql>,
        user_id: &str,
        username: Option<&str>,
    ) -> Result<Option<DatabaseUserRecord>, sqlx::Error> {
        if let Some(username) = username {
            query(
                "SELECT user_id, username, email, password_hash, display_name, is_active \
                 FROM auth_users WHERE user_id = ? OR username = ? LIMIT 1",
            )
            .bind(user_id)
            .bind(username)
            .fetch_optional(executor)
            .await
            .and_then(|row| row.map(database_user_from_row).transpose())
        } else {
            query(
                "SELECT user_id, username, email, password_hash, display_name, is_active \
                 FROM auth_users WHERE user_id = ? LIMIT 1",
            )
            .bind(user_id)
            .fetch_optional(executor)
            .await
            .and_then(|row| row.map(database_user_from_row).transpose())
        }
    }

    fn create_access_token(
        &self,
        user_id: &str,
        username: &str,
        session_id: &str,
        origin: &str,
    ) -> Result<String, String> {
        create_jwt_token(
            &self.jwt,
            JwtTokenClaims {
                sub: user_id.to_string(),
                username: Some(username.to_string()),
                token_type: "access".to_string(),
                sid: Some(session_id.to_string()),
                origin: Some(origin.to_string()),
                exp: 0,
                iat: 0,
                jti: String::new(),
            },
            ChronoDuration::seconds(i64::from(
                if origin == "memoria" || origin.starts_with("verified:memoria:") {
                    self.access_token_expires_in_seconds()
                        .min(memoria::ACCESS_TTL_SECONDS)
                } else {
                    self.access_token_expires_in_seconds()
                },
            )),
        )
    }

    fn create_refresh_token(
        &self,
        user_id: &str,
        session_id: &str,
        origin: &str,
    ) -> Result<String, String> {
        create_jwt_token(
            &self.jwt,
            JwtTokenClaims {
                sub: user_id.to_string(),
                username: None,
                token_type: "refresh".to_string(),
                sid: Some(session_id.to_string()),
                origin: Some(origin.to_string()),
                exp: 0,
                iat: 0,
                jti: String::new(),
            },
            ChronoDuration::days(i64::from(self.jwt.refresh_token_expire_days)),
        )
    }

    fn access_token_expires_in_seconds(&self) -> u32 {
        self.jwt.access_token_expire_minutes.saturating_mul(60)
    }

    fn refresh_token_expires_at_string(&self, now: chrono::DateTime<Utc>) -> String {
        (now + ChronoDuration::days(i64::from(self.jwt.refresh_token_expire_days)))
            .format("%Y-%m-%d %H:%M:%S")
            .to_string()
    }

    pub fn with_pool(mut self, pool: SharedPool) -> Self {
        self.authentication_cache = Arc::default();
        self.pool = Some(pool);
        self
    }

    /// Route authentication queries through a bounded control-plane pool.
    /// The regular pool remains the fallback for tests and deployments that
    /// do not configure a separate reservation.
    pub fn with_control_pool(mut self, pool: SharedPool) -> Self {
        self.authentication_cache = Arc::default();
        self.control_pool = Some(pool);
        self
    }

    pub fn with_encryptor(mut self, encryptor: FernetTokenEncryptor) -> Self {
        self.authentication_cache = Arc::default();
        self.encryptor = Some(encryptor);
        self
    }

    pub fn with_external_providers(mut self, providers: Vec<ExternalAuthProviderConfig>) -> Self {
        self.ext_providers = providers;
        self
    }

    fn external_provider_config(
        &self,
        provider_id: &str,
    ) -> Result<&ExternalAuthProviderConfig, (StatusCode, Json<ErrorResponse>)> {
        self.ext_providers
            .iter()
            .find(|p| p.id == provider_id)
            .ok_or_else(|| {
                error_response(
                    StatusCode::NOT_FOUND,
                    format!("External provider '{provider_id}' not configured"),
                )
            })
    }

    pub fn with_provider_request_auth(mut self, auth: Vec<ProviderRequestAuthConfig>) -> Self {
        self.provider_request_auth = auth;
        self
    }

    pub fn with_edge_token_auth(mut self, cfg: EdgeTokenAuthConfig) -> Self {
        if !cfg.key.is_empty() {
            if cfg.check_endpoint.is_empty() {
                tracing::warn!(
                    target: "astra_services::auth",
                    "edge token revocation check endpoint not configured — edge-registration \
                     tokens will be refused at verification (fail closed)"
                );
            }
            self.edge_token_auth = Some(cfg);
        }
        self
    }

    /// Once-per-connection revocation check for an edge-registration token
    /// against moi-core's check endpoint. Fail-closed: a revoked token or an
    /// unavailable endpoint both deny the request.
    /// Cached revocation check: a jti that recently passed is trusted for
    /// EDGE_REVOCATION_OK_TTL, bounding staleness after an out-of-band revoke
    /// to that window. Tokens without a jti are never cached.
    async fn check_edge_token_revoked_cached(
        &self,
        check_endpoint: &str,
        token: &str,
        jti: &str,
    ) -> Result<(), AuthHttpError> {
        const EDGE_REVOCATION_OK_TTL: std::time::Duration = std::time::Duration::from_secs(30);
        if !jti.is_empty()
            && let Ok(cache) = self.edge_revocation_ok_cache.lock()
            && let Some(checked_at) = cache.get(jti)
            && checked_at.elapsed() < EDGE_REVOCATION_OK_TTL
        {
            return Ok(());
        }

        if jti.is_empty() {
            return self.check_edge_token_revoked(check_endpoint, token).await;
        }

        let flight = {
            let mut inflight = self
                .edge_revocation_inflight
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            inflight.retain(|_, flight| flight.strong_count() > 0);
            match inflight.get(jti).and_then(std::sync::Weak::upgrade) {
                Some(flight) => flight,
                None => {
                    let service = self.clone();
                    let check_endpoint = check_endpoint.to_string();
                    let token = token.to_string();
                    let jti_owned = jti.to_string();
                    let flight = Arc::new(
                        async move {
                            let result = service
                                .check_edge_token_revoked(&check_endpoint, &token)
                                .await;
                            if result.is_ok()
                                && let Ok(mut cache) = service.edge_revocation_ok_cache.lock()
                            {
                                let now = std::time::Instant::now();
                                cache.retain(|_, at| at.elapsed() < EDGE_REVOCATION_OK_TTL);
                                cache.insert(jti_owned, now);
                            }
                            result
                        }
                        .boxed()
                        .shared(),
                    );
                    inflight.insert(jti.to_string(), Arc::downgrade(&flight));
                    flight
                }
            }
        };
        flight.as_ref().clone().await
    }

    async fn check_edge_token_revoked(
        &self,
        check_endpoint: &str,
        token: &str,
    ) -> Result<(), AuthHttpError> {
        match external::check_edge_token_revocation(check_endpoint, token).await {
            Ok(()) => Ok(()),
            Err(external::EdgeTokenRevocationCheckError::Denied(detail)) => {
                warn!(
                    target: "astra_services::auth",
                    detail = %detail,
                    "edge token revocation check: token revoked"
                );
                Err(edge_token_auth_error("Edge token is revoked"))
            }
            Err(external::EdgeTokenRevocationCheckError::Unavailable(detail)) => {
                warn!(
                    target: "astra_services::auth",
                    detail = %detail,
                    "edge token revocation check unavailable; failing closed"
                );
                Err(error_response_coded(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "Edge token revocation check unavailable",
                    "edge_token_revocation_unavailable",
                ))
            }
        }
    }

    async fn get_pool(&self) -> Result<sqlx::Pool<sqlx::MySql>, sqlx::Error> {
        crate::require_shared_pool(
            self.control_pool.as_ref().or(self.pool.as_ref()),
            "DatabaseAuthService",
            &self.matrixone,
        )
    }

    fn provider_config(
        &self,
        provider_id: &str,
    ) -> Result<&ProviderRequestAuthConfig, (StatusCode, Json<ErrorResponse>)> {
        self.provider_request_auth
            .iter()
            .find(|provider| provider.provider == provider_id)
            .ok_or_else(|| {
                error_response_coded(
                    StatusCode::BAD_REQUEST,
                    format!("Unknown provider id '{provider_id}'"),
                    "provider_unknown",
                )
            })
    }

    async fn record_provider_request_authorization(
        &self,
        authorized: &ProviderAuthorizedRequest,
        request_id: &str,
    ) -> Result<(), AuthHttpError> {
        if let Some(pool) = self.control_pool.as_ref().or(self.pool.as_ref()) {
            return self
                .record_provider_request_authorization_durable(pool, authorized, request_id)
                .await;
        }
        self.record_provider_request_authorization_in_memory(
            &authorized.request_authorization_id,
            authorized.expires_at_unix,
        )
    }

    async fn record_provider_request_authorization_durable(
        &self,
        pool: &SharedPool,
        authorized: &ProviderAuthorizedRequest,
        request_id: &str,
    ) -> Result<(), AuthHttpError> {
        let result = query(
            "INSERT INTO auth_provider_request_replay \
             (provider, request_authorization_id, external_subject, request_id, expires_at_unix) \
             VALUES (?, ?, ?, ?, ?)",
        )
        .bind(&authorized.provider_id)
        .bind(&authorized.request_authorization_id)
        .bind(&authorized.external_subject)
        .bind(request_id)
        .bind(authorized.expires_at_unix)
        .execute(pool.get())
        .await;
        match result {
            Ok(_) => Ok(()),
            Err(error) if is_duplicate_key_error(&error) => Err(provider_request_auth_error(
                "Provider request token has already been used",
            )),
            Err(error) => {
                warn!(
                    error = %error,
                    provider = %authorized.provider_id,
                    "provider request replay guard failed closed"
                );
                Err(provider_request_auth_error(
                    "Provider request replay guard is unavailable",
                ))
            }
        }
    }

    fn record_provider_request_authorization_in_memory(
        &self,
        authorization_id: &str,
        expires_at_unix: i64,
    ) -> Result<(), AuthHttpError> {
        let now = Utc::now().timestamp();
        let mut guard = self.provider_request_replay_cache.lock().map_err(|_| {
            provider_request_auth_error("Provider request replay cache is unavailable")
        })?;
        guard.retain(|_, expiry| *expiry > now);
        if guard.contains_key(authorization_id) {
            return Err(provider_request_auth_error(
                "Provider request token has already been used",
            ));
        }
        guard.insert(authorization_id.to_string(), expires_at_unix);
        Ok(())
    }

    async fn verify_request_principal(
        &self,
        headers: &HeaderMap,
        request: ProviderRequestDescriptor,
    ) -> Result<RequestAuthResult, (StatusCode, Json<ErrorResponse>)> {
        let Some((provider_id, _action, token)) = Self::external_request_auth_headers(headers)?
        else {
            let token = bearer_token(headers)?;
            let principal = if token.starts_with(MOI_RUNNER_TERMINAL_PREFIX) {
                self.principal_from_runner_terminal(token, request).await?
            } else if token.starts_with(MOI_USER_TOKEN_PREFIX) {
                self.principal_from_edge_token(token, request).await?
            } else {
                self.current_principal(headers).await?
            };
            return Ok(RequestAuthResult {
                principal,
                mechanism: RequestAuthMechanism::KnownLegacy,
            });
        };
        let provider = self.provider_config(&provider_id)?.clone();
        if provider.auth_type != "hmac" {
            return Err(provider_request_auth_error(
                "Provider request auth configuration is unsupported",
            ));
        }
        let authorized = verify_provider_request_hmac_token(
            &provider.provider,
            &provider.key,
            &token,
            &request,
        )?;
        let request_id = request.request_id.as_deref().unwrap_or_default();
        self.record_provider_request_authorization(&authorized, request_id)
            .await?;
        let user_id = format!(
            "provider_authorized:{}:{}",
            authorized.provider_id, authorized.external_subject
        );
        let username_len = authorized.external_subject.chars().count();
        if username_len > USERNAME_MAX_LEN {
            return Err(provider_request_auth_error(
                "Provider request external subject exceeds the Astra username limit",
            ));
        }
        if user_id.chars().count() > USER_ID_MAX_LEN {
            return Err(provider_request_auth_error(
                "Provider-authorized user principal exceeds the Astra user_id limit",
            ));
        }
        let principal = AuthPrincipal::from_provider_request(
            AuthUserRecord {
                user_id,
                username: authorized.external_subject.clone(),
                email: String::new(),
                display_name: None,
            },
            AuthProviderAuthorizedRequestContext {
                provider_id: authorized.provider_id,
                external_subject: authorized.external_subject,
                provider_scope_id: authorized.provider_scope_id,
                request_authorization_id: authorized.request_authorization_id,
                // Provider-request (HMAC server-to-server) calls carry no edge binding.
                edge_agent_id: None,
                runner_terminal: None,
            },
        );
        Ok(RequestAuthResult {
            principal,
            mechanism: RequestAuthMechanism::RequestBoundHmac,
        })
    }

    fn external_request_auth_headers(
        headers: &HeaderMap,
    ) -> Result<ExternalRequestAuthHeaders, AuthHttpError> {
        let provider = header_exact(headers, "x-astra-provider")?;
        let action = header_exact(headers, "x-astra-provider-action")?;
        match (provider, action) {
            (None, None) => Ok(None),
            (Some(provider), Some(action)) => {
                if action != "authorize_request" {
                    return Err(error_response_coded(
                        StatusCode::BAD_REQUEST,
                        "X-Astra-Provider-Action must be authorize_request",
                        "provider_action_invalid",
                    ));
                }
                let token = bearer_token(headers)?;
                Ok(Some((provider, action, format!("Bearer {token}"))))
            }
            _ => Err(error_response_coded(
                StatusCode::BAD_REQUEST,
                "X-Astra-Provider and X-Astra-Provider-Action must be sent together",
                "provider_request_auth_invalid",
            )),
        }
    }

    async fn principal_from_runner_terminal(
        &self,
        token: &str,
        request: ProviderRequestDescriptor,
    ) -> Result<AuthPrincipal, AuthHttpError> {
        let provider = self.external_provider_config("moi")?.clone();
        let authorized = self
            .external_client
            .authorize_request(
                &provider,
                ExternalAuthorizeRequestData {
                    provider_id: "moi".to_string(),
                    token: token.to_string(),
                    request: ExternalRequestDescriptor {
                        method: request.method,
                        path: request.path,
                        route: request.route,
                        request_id: request.request_id,
                        body_digest: request.body_digest,
                    },
                },
            )
            .await?;
        if authorized.external_subject.is_empty()
            || authorized.provider_scope_id.is_empty()
            || authorized.edge_agent_id.is_some()
            || authorized.request_authorization_id.len() != 32
            || !authorized
                .request_authorization_id
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit())
        {
            return Err(provider_request_auth_error(
                "Invalid Runner terminal authorization",
            ));
        }
        // A request authorization belongs to this call, not to the conversation.
        let user_id = runner_terminal_owner_id(token);
        Ok(AuthPrincipal::from_provider_request(
            AuthUserRecord {
                user_id,
                username: authorized.external_subject.clone(),
                email: String::new(),
                display_name: None,
            },
            AuthProviderAuthorizedRequestContext {
                provider_id: authorized.provider_id,
                external_subject: authorized.external_subject,
                provider_scope_id: authorized.provider_scope_id,
                request_authorization_id: authorized.request_authorization_id,
                edge_agent_id: None,
                runner_terminal: Some(RunnerTerminalCredential(token.to_string())),
            },
        ))
    }

    async fn refresh_session_is_active(
        &self,
        pool: &sqlx::Pool<MySql>,
        user_id: &str,
        session_id: &str,
    ) -> Result<Option<i64>, sqlx::Error> {
        let row = query(
            "SELECT CAST(UNIX_TIMESTAMP(MAX(expires_at)) AS SIGNED) AS max_expires_at_unix \
             FROM auth_refresh_tokens \
             WHERE session_id = ? AND user_id = ? AND is_revoked = 0 AND expires_at > NOW()",
        )
        .bind(session_id)
        .bind(user_id)
        .fetch_one(pool)
        .await?;
        row.try_get::<Option<i64>, _>("max_expires_at_unix")
    }

    fn parse_token_session(
        &self,
        claims: &jwt::JwtClaims,
    ) -> Result<ParsedTokenSession, AuthHttpError> {
        let session_id = claims
            .sid
            .clone()
            .ok_or_else(|| error_response(StatusCode::UNAUTHORIZED, "Invalid token session"))?;
        let origin = claims
            .origin
            .clone()
            .ok_or_else(|| error_response(StatusCode::UNAUTHORIZED, "Invalid token origin"))?;
        match origin.as_str() {
            "internal" | "memoria" => Ok((session_id, origin, None)),
            value if value.starts_with("verified:memoria:") => Ok((session_id, origin, None)),
            _ => Err(error_response(
                StatusCode::UNAUTHORIZED,
                "Invalid token origin",
            )),
        }
    }

    /// Resolve an [`AuthPrincipal`] from a moi-issued edge-registration token
    /// (`moi-user-token-v1.*`) by verifying it locally with the shared HMAC
    /// key (`auth.edge_token_auth.key`).
    ///
    /// A revocation check against moi-core's check endpoint is performed on
    /// every surface (fail-closed), with a short positive cache (see
    /// `check_edge_token_revoked_cached`).
    async fn principal_from_edge_token(
        &self,
        token: &str,
        _request: ProviderRequestDescriptor,
    ) -> Result<AuthPrincipal, (StatusCode, Json<ErrorResponse>)> {
        let cfg = self.edge_token_auth.as_ref().ok_or_else(|| {
            edge_token_auth_error(
                "Edge token verification is not configured (auth.edge_token_auth.key)",
            )
        })?;
        let claims = verify_user_token(&cfg.key, token)?;
        let is_edge_registration = claims.purpose == USER_TOKEN_PURPOSE_EDGE_REGISTRATION;
        // Revocation is checked on EVERY surface (WS connect and HTTP), not
        // just /edge/ws: a revoked 30-day token must not keep working over
        // the chat/model HTTP endpoints. A short positive cache keeps the
        // per-request cost bounded; deny/unavailable are never cached.
        //
        // Fail closed: config validation already requires check_endpoint
        // whenever the HMAC key is set, but if an edge-registration token ever
        // reaches here without a revocation endpoint we must deny — never
        // accept a long-lived credential we cannot revoke.
        if is_edge_registration {
            if cfg.check_endpoint.is_empty() {
                return Err(edge_token_auth_error(
                    "Edge token revocation endpoint is not configured; refusing edge-registration token (fail closed)",
                ));
            }
            self.check_edge_token_revoked_cached(&cfg.check_endpoint, token, &claims.jti)
                .await?;
        }
        tracing::debug!(
            target: "astra_services::auth",
            external_subject = %claims.sub,
            workspace_id = %claims.workspace_id,
            "principal_from_edge_token: edge token verified locally"
        );
        let request_authorization_id = if claims.jti.is_empty() {
            format!("{MOI_USER_TOKEN_PREFIX}:{}:{}", claims.sub, claims.exp)
        } else {
            format!("{MOI_USER_TOKEN_PREFIX}:jti:{}", claims.jti)
        };
        let user_id = moi_edge_user_id(&claims.sub);
        Ok(AuthPrincipal::from_provider_request(
            AuthUserRecord {
                user_id,
                username: claims.sub.clone(),
                email: String::new(),
                display_name: None,
            },
            AuthProviderAuthorizedRequestContext {
                provider_id: "moi".to_string(),
                external_subject: claims.sub,
                provider_scope_id: claims.workspace_id,
                request_authorization_id,
                edge_agent_id: is_edge_registration.then(|| claims.edge_agent_id.clone()),
                runner_terminal: None,
            },
        ))
    }
}

fn header_exact(
    headers: &HeaderMap,
    name: &'static str,
) -> Result<Option<String>, (StatusCode, Json<ErrorResponse>)> {
    let Some(value) = headers.get(name) else {
        return Ok(None);
    };
    let value = value.to_str().map_err(|_| {
        error_response_coded(
            StatusCode::BAD_REQUEST,
            format!("{name} must be visible ASCII"),
            "provider_request_auth_invalid",
        )
    })?;
    if value.is_empty() || value.trim() != value || value.chars().any(char::is_control) {
        return Err(error_response_coded(
            StatusCode::BAD_REQUEST,
            format!("{name} must be a non-empty exact string"),
            "provider_request_auth_invalid",
        ));
    }
    Ok(Some(value.to_string()))
}

/// Map SQLx failures to stable auth DB errors; pool exhaustion is retryable.
fn map_auth_sqlx(
    err: sqlx::Error,
    operation: &'static str,
    pool: Option<&sqlx::Pool<MySql>>,
) -> (StatusCode, Json<ErrorResponse>) {
    if matches!(&err, sqlx::Error::PoolTimedOut) {
        match pool {
            Some(p) => {
                warn!(
                    target: "astra_services::auth",
                    operation,
                    pool_size = p.size(),
                    pool_idle = p.num_idle(),
                    "auth database pool acquire timed out"
                );
            }
            None => {
                warn!(
                    target: "astra_services::auth",
                    operation,
                    "auth database pool acquire timed out (no pool handle for size/idle)"
                );
            }
        }
        return error_response_coded(
            StatusCode::SERVICE_UNAVAILABLE,
            "pool timed out while waiting for an open connection",
            "database_error",
        );
    }
    error_response_coded(
        StatusCode::INTERNAL_SERVER_ERROR,
        err.to_string(),
        "database_error",
    )
}

#[async_trait]
impl AuthService for DatabaseAuthService {
    async fn reauthentication_options(
        &self,
        user_id: &str,
    ) -> Result<serde_json::Value, AuthHttpError> {
        let pool = self.get_pool().await.map_err(internal_error)?;
        if self.memoria_owner(&pool, user_id).await?.is_some() {
            let web = self
                .memoria_provider
                .as_ref()
                .and_then(|p| p.web_url.as_ref())
                .ok_or_else(|| {
                    error_response(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "Account reauthentication website is not configured",
                    )
                })?;
            Ok(
                serde_json::json!({"method":"memoria","verification_url":format!("{web}/astra/reauthenticate")}),
            )
        } else {
            Ok(serde_json::json!({"method":"password"}))
        }
    }
    async fn register(
        &self,
        request: AuthRegisterRequestData,
    ) -> Result<AuthUserRecord, (StatusCode, Json<ErrorResponse>)> {
        validate_register_request(&request)?;
        let pool = self
            .get_pool()
            .await
            .map_err(|e| map_auth_sqlx(e, "auth.get_pool", None))?;
        if self
            .fetch_user_by_username(&pool, &request.username)
            .await
            .map_err(|e| map_auth_sqlx(e, "register.fetch_user_by_username", Some(&pool)))?
            .is_some()
        {
            return Err(error_response(
                StatusCode::BAD_REQUEST,
                "Username already exists",
            ));
        }
        if self
            .fetch_user_by_email(&pool, &request.email)
            .await
            .map_err(|e| map_auth_sqlx(e, "register.fetch_user_by_email", Some(&pool)))?
            .is_some()
        {
            return Err(error_response(
                StatusCode::BAD_REQUEST,
                "Email already exists",
            ));
        }

        let password_hash = bcrypt_hash(request.password.as_str(), bcrypt_cost_from_env())
            .map_err(internal_error)?;
        let user_id = Uuid::new_v4().to_string();
        let display_name = request.display_name.clone();

        let insert_result = query(
            "INSERT INTO auth_users (user_id, username, email, password_hash, display_name, is_active, has_user_role) \
             VALUES (?, ?, ?, ?, ?, 1, 1)",
        )
        .bind(&user_id)
        .bind(&request.username)
        .bind(&request.email)
        .bind(&password_hash)
        .bind(&display_name)
        .execute(&pool)
        .await;

        if let Err(error) = insert_result {
            if is_duplicate_key_error(&error) {
                if self
                    .fetch_user_by_username(&pool, &request.username)
                    .await
                    .map_err(|e| {
                        map_auth_sqlx(e, "register.fetch_user_by_username_dup", Some(&pool))
                    })?
                    .is_some()
                {
                    return Err(error_response(
                        StatusCode::BAD_REQUEST,
                        "Username already exists",
                    ));
                }
                if self
                    .fetch_user_by_email(&pool, &request.email)
                    .await
                    .map_err(|e| map_auth_sqlx(e, "register.fetch_user_by_email_dup", Some(&pool)))?
                    .is_some()
                {
                    return Err(error_response(
                        StatusCode::BAD_REQUEST,
                        "Email already exists",
                    ));
                }
            }
            return Err(map_auth_sqlx(
                error,
                "register.insert_auth_users",
                Some(&pool),
            ));
        }

        Ok(AuthUserRecord {
            user_id,
            username: request.username,
            email: request.email,
            display_name,
        })
    }

    async fn login(
        &self,
        request: AuthLoginRequestData,
    ) -> Result<AuthTokenRecord, (StatusCode, Json<ErrorResponse>)> {
        let pool = self
            .get_pool()
            .await
            .map_err(|e| map_auth_sqlx(e, "auth.get_pool", None))?;
        let user = self
            .fetch_user_by_username(&pool, &request.username)
            .await
            .map_err(|e| map_auth_sqlx(e, "login.fetch_user_by_username", Some(&pool)))?
            .ok_or_else(|| {
                error_response(StatusCode::UNAUTHORIZED, "Invalid username or password")
            })?;

        if !bcrypt_verify(request.password.as_str(), &user.password_hash).unwrap_or(false) {
            return Err(error_response(
                StatusCode::UNAUTHORIZED,
                "Invalid username or password",
            ));
        }
        if !user.is_active {
            return Err(error_response(StatusCode::FORBIDDEN, "User is inactive"));
        }

        let session_id = Uuid::new_v4().to_string();
        let access_token = self
            .create_access_token(&user.user_id, &user.username, &session_id, "internal")
            .map_err(internal_error)?;
        let refresh_token = self
            .create_refresh_token(&user.user_id, &session_id, "internal")
            .map_err(internal_error)?;
        let refresh_token_hash = sha256_hex(&refresh_token);
        let expires_at = self.refresh_token_expires_at_string(Utc::now());

        let mut tx = pool
            .begin()
            .await
            .map_err(|e| map_auth_sqlx(e, "login.begin_tx", Some(&pool)))?;
        query("UPDATE auth_users SET last_login_at = NOW() WHERE user_id = ?")
            .bind(&user.user_id)
            .execute(&mut *tx)
            .await
            .map_err(|e| map_auth_sqlx(e, "login.update_last_login_at", Some(&pool)))?;
        query(
            "INSERT INTO auth_refresh_tokens (session_id, user_id, token_hash, expires_at, is_revoked) \
             VALUES (?, ?, ?, ?, 0)",
        )
        .bind(&session_id)
        .bind(&user.user_id)
        .bind(&refresh_token_hash)
        .bind(expires_at)
        .execute(&mut *tx)
        .await
        .map_err(|e| map_auth_sqlx(e, "login.insert_refresh_token", Some(&pool)))?;
        tx.commit()
            .await
            .map_err(|e| map_auth_sqlx(e, "login.commit_tx", Some(&pool)))?;

        Ok(AuthTokenRecord {
            user_id: user.user_id,
            access_token,
            refresh_token,
            token_type: "bearer".to_string(),
            expires_in: self.access_token_expires_in_seconds(),
        })
    }

    async fn login_memoria(&self, key: &str) -> Result<memoria::MemoriaLogin, AuthHttpError> {
        self.memoria_login(key).await
    }

    fn memoria_credentials(&self) -> Option<memoria::MemoriaCredentialResolver> {
        self.credential_resolver()
    }

    fn uc_discovery(&self) -> Option<uc::UcDiscovery> {
        self.uc_provider
            .as_ref()
            .map(uc::UcNativeProvider::discovery)
    }

    async fn disconnect_memoria(&self, user_id: &str) -> Result<(), AuthHttpError> {
        let _invalidation = self.authentication_cache.mutation();
        self.memoria_disconnect(user_id).await
    }

    async fn create_browser_session(
        &self,
        request: BrowserSessionRequest,
    ) -> Result<BrowserSessionCreated, AuthHttpError> {
        self.adopt_browser_session(request).await
    }

    async fn refresh(
        &self,
        request: AuthRefreshRequestData,
    ) -> Result<AuthTokenRecord, AuthHttpError> {
        if request.refresh_token.starts_with(browser::HANDLE_PREFIX) {
            return self.resolve_browser_session(&request.refresh_token).await;
        }
        let pool = self
            .get_pool()
            .await
            .map_err(|error| map_auth_sqlx(error, "auth.get_pool", None))?;
        for _ in 0..3 {
            let rotation = self.prepare_refresh(&pool, &request.refresh_token).await?;
            let mut tx = pool
                .begin()
                .await
                .map_err(|error| map_auth_sqlx(error, "refresh.begin", Some(&pool)))?;
            self.lock_refresh_account(&mut tx, &rotation.user_id)
                .await?;
            match self.commit_refresh(&mut tx, &rotation, None).await {
                Ok(()) => {}
                Err(refresh::CommitRefreshError::BindingChanged) => {
                    tx.rollback()
                        .await
                        .map_err(|error| map_auth_sqlx(error, "refresh.rollback", Some(&pool)))?;
                    continue;
                }
                Err(refresh::CommitRefreshError::Auth(error)) => return Err(error),
            }
            tx.commit()
                .await
                .map_err(|error| map_auth_sqlx(error, "refresh.commit", Some(&pool)))?;
            return Ok(rotation.tokens);
        }
        Err(error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            "Session binding changed; retry",
        ))
    }

    async fn logout(
        &self,
        request: AuthRefreshRequestData,
    ) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
        if request.refresh_token.starts_with(browser::HANDLE_PREFIX) {
            return self.logout_browser_session(&request.refresh_token).await;
        }
        let claims =
            decode_jwt_claims_with_detail(&request.refresh_token, &self.jwt, "Invalid token")?;
        if claims.token_type.as_deref() != Some("refresh") {
            return Err(error_response(
                StatusCode::UNAUTHORIZED,
                "Invalid token type",
            ));
        }
        let user_id = claims
            .sub
            .clone()
            .ok_or_else(|| error_response(StatusCode::UNAUTHORIZED, "Invalid token"))?;
        let (session_id, _, _) = self.parse_token_session(&claims)?;
        // JWT validation allows clock-skew leeway; logout proofs do not.
        if claims.exp <= Utc::now().timestamp() {
            return Err(error_response(
                StatusCode::UNAUTHORIZED,
                "Token expired or revoked",
            ));
        }

        let pool = self
            .get_pool()
            .await
            .map_err(|e| map_auth_sqlx(e, "auth.get_pool", None))?;
        let _invalidation = self
            .authentication_cache
            .session_mutation(&user_id, &session_id);
        let mut tx = pool
            .begin()
            .await
            .map_err(|e| map_auth_sqlx(e, "logout.begin_tx", Some(&pool)))?;
        let account = query("SELECT user_id FROM auth_users WHERE user_id = ? FOR UPDATE")
            .bind(&user_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| map_auth_sqlx(e, "logout.lock_user", Some(&pool)))?;
        if account.is_none() {
            return Err(error_response(
                StatusCode::UNAUTHORIZED,
                "Token expired or revoked",
            ));
        }
        // Recheck after waiting for the lock. The signed session claim is the
        // proof even when a consumed token's old hash has been replaced.
        if claims.exp <= Utc::now().timestamp() {
            return Err(error_response(
                StatusCode::UNAUTHORIZED,
                "Token expired or revoked",
            ));
        }
        query("UPDATE auth_refresh_tokens SET is_revoked = 1, expires_at = LEAST(expires_at, UTC_TIMESTAMP(6)), browser_handle_hash = NULL, browser_ciphertext = NULL WHERE session_id = ? AND user_id = ? AND is_revoked = 0")
            .bind(&session_id)
            .bind(&user_id)
            .execute(&mut *tx)
            .await
            .map_err(|e| map_auth_sqlx(e, "logout.revoke_session", Some(&pool)))?;

        tx.commit()
            .await
            .map_err(|e| map_auth_sqlx(e, "logout.commit_tx", Some(&pool)))?;

        Ok(())
    }

    async fn reauthenticate(
        &self,
        user_id: &str,
        request: ReauthenticationRequestData,
    ) -> Result<ReauthenticationProofRecord, (StatusCode, Json<ErrorResponse>)> {
        let pool = self
            .get_pool()
            .await
            .map_err(|e| map_auth_sqlx(e, "auth.get_pool", None))?;
        let user = self
            .fetch_user_by_id_or_username(&pool, user_id, None)
            .await
            .map_err(|e| map_auth_sqlx(e, "reauthenticate.fetch_user", Some(&pool)))?
            .ok_or_else(|| error_response(StatusCode::UNAUTHORIZED, "Reauthentication failed"))?;
        if !user.is_active {
            return Err(error_response(
                StatusCode::UNAUTHORIZED,
                "Reauthentication failed",
            ));
        }
        let binding = self.reauthentication_binding(&pool, user_id).await?;
        if let Some(binding) = &binding {
            if !request.password.is_empty() {
                return Err(error_response(
                    StatusCode::BAD_REQUEST,
                    "Choose one reauthentication method",
                ));
            }
            self.verify_memoria_step_up(
                binding,
                request.memoria_proof.as_deref().unwrap_or(""),
                request.purpose,
            )
            .await?;
            // Disconnect/rotation while the provider was verifying must fail closed.
            if self
                .reauthentication_binding(&pool, user_id)
                .await?
                .as_ref()
                != Some(binding)
            {
                return Err(error_response(
                    StatusCode::UNAUTHORIZED,
                    "Reauthentication binding changed",
                ));
            }
        } else if request.memoria_proof.is_some()
            || request.password.is_empty()
            || request.password.len() > AUTH_PASSWORD_MAX_BYTES
            || !bcrypt_verify(request.password.as_str(), &user.password_hash).unwrap_or(false)
        {
            return Err(error_response(
                StatusCode::UNAUTHORIZED,
                "Reauthentication failed",
            ));
        }

        let proof = format!("rp_{}_{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());
        let proof_hash = memoria::reauthentication_proof_hash(&proof, binding.as_ref());
        let expires_at = Utc::now() + ChronoDuration::seconds(REAUTHENTICATION_PROOF_TTL_SECONDS);
        query(
            "INSERT INTO auth_reauthentication_proofs
             (proof_id, user_id, purpose, proof_hash, expires_at, created_at)
             VALUES (?, ?, ?, ?, ?, NOW(6))",
        )
        .bind(Uuid::new_v4().to_string())
        .bind(user_id)
        .bind(request.purpose.as_str())
        .bind(proof_hash)
        .bind(expires_at.naive_utc())
        .execute(&pool)
        .await
        .map_err(|e| map_auth_sqlx(e, "reauthenticate.insert_proof", Some(&pool)))?;

        Ok(ReauthenticationProofRecord {
            proof,
            purpose: request.purpose,
            expires_in: REAUTHENTICATION_PROOF_TTL_SECONDS as u32,
        })
    }

    async fn consume_reauthentication_proof(
        &self,
        user_id: &str,
        purpose: ReauthenticationPurpose,
        proof: &str,
    ) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
        if proof.is_empty() || proof.trim() != proof || proof.len() > 160 {
            return Err(error_response(
                StatusCode::FORBIDDEN,
                "Reauthentication proof is invalid or expired",
            ));
        }
        let pool = self
            .get_pool()
            .await
            .map_err(|e| map_auth_sqlx(e, "auth.get_pool", None))?;
        let binding = self.reauthentication_binding(&pool, user_id).await?;
        let result = query(
            "UPDATE auth_reauthentication_proofs
             SET consumed_at = NOW(6)
             WHERE user_id = ? AND purpose = ? AND proof_hash = ?
               AND consumed_at IS NULL AND expires_at > NOW(6)",
        )
        .bind(user_id)
        .bind(purpose.as_str())
        .bind(memoria::reauthentication_proof_hash(
            proof,
            binding.as_ref(),
        ))
        .execute(&pool)
        .await
        .map_err(|e| map_auth_sqlx(e, "reauthenticate.consume_proof", Some(&pool)))?;
        if result.rows_affected() != 1 {
            return Err(error_response(
                StatusCode::FORBIDDEN,
                "Reauthentication proof is invalid or expired",
            ));
        }
        Ok(())
    }

    async fn reauthorize_execution_handoff(
        &self,
        admission: &crate::runs::StoredRunAdmission,
    ) -> Result<AuthPrincipal, AuthHttpError> {
        let run = admission.run();

        let provenance = run
            .execution_authentication()
            .map_err(|_| execution_continuation_denied())?
            .ok_or_else(execution_continuation_denied)?;
        let (user_id, session_id, execution_continuation, provider) = match provenance {
            ExecutionAuthenticationProvenance::LocalSession {
                user_id,
                session_id,
                execution_continuation: Some(grant),
            } => (user_id, session_id, grant, None),
            ExecutionAuthenticationProvenance::VerifiedProviderSession {
                user_id,
                session_id,
                provider_id,
                external_subject,
                execution_continuation: Some(grant),
            } => (
                user_id,
                session_id,
                grant,
                Some((provider_id, external_subject)),
            ),
            // UC, provider-request, edge, and historical records without the
            // explicit local grant have no continuation authority.
            _ => return Err(execution_continuation_denied()),
        };
        // The authentication session is not the agent conversation session.
        if run.user_id != user_id || !execution_continuation.belongs_to(&user_id, &session_id) {
            return Err(execution_continuation_denied());
        }
        let now = Utc::now().timestamp();
        if execution_continuation.expires_at_unix <= now {
            return Err(execution_continuation_denied());
        }

        let pool = self
            .get_pool()
            .await
            .map_err(|error| execution_continuation_db_error(error, "reauthorize.get_pool"))?;
        let current_session_expiry = self
            .refresh_session_is_active(&pool, &user_id, &session_id)
            .await
            .map_err(|error| {
                execution_continuation_db_error(error, "reauthorize.refresh_session")
            })?;
        // Refresh may extend this session's current lifetime, but must never
        // extend the original run's frozen continuation ceiling.
        if !current_session_expiry.is_some_and(|expiry| expiry > now) {
            return Err(execution_continuation_denied());
        }

        let database_user = self
            .fetch_user_by_id_or_username(&pool, &user_id, None)
            .await
            .map_err(|error| execution_continuation_db_error(error, "reauthorize.fetch_user"))?
            .ok_or_else(execution_continuation_denied)?;
        if !database_user.is_active {
            return Err(execution_continuation_denied());
        }
        let user = AuthUserRecord {
            user_id: database_user.user_id,
            username: database_user.username,
            email: database_user.email,
            display_name: database_user.display_name,
        };

        let current_owner = self
            .memoria_owner(&pool, &user_id)
            .await
            .map_err(execution_continuation_provider_error)?;

        let Some((provider_id, external_subject)) = provider else {
            if current_owner.is_some()
                || execution_continuation.expires_at_unix <= Utc::now().timestamp()
                || !current_session_expiry.is_some_and(|expiry| expiry > Utc::now().timestamp())
            {
                return Err(execution_continuation_denied());
            }
            return Ok(AuthPrincipal::from_local_jwt(
                user,
                session_id,
                execution_continuation,
            ));
        };

        let Some(memoria_provider) = self.memoria_provider.as_ref() else {
            return Err(execution_continuation_unavailable());
        };
        if memoria_provider.provider_id != provider_id {
            return Err(execution_continuation_denied());
        }
        let current_owner = current_owner.ok_or_else(execution_continuation_denied)?;
        if current_owner != external_subject {
            return Err(execution_continuation_denied());
        }
        self.revalidate_memoria_connection(&pool, &user_id, &current_owner)
            .await
            .map_err(execution_continuation_provider_error)?;

        let now = Utc::now().timestamp();
        if execution_continuation.expires_at_unix <= now
            || !current_session_expiry.is_some_and(|expiry| expiry > now)
        {
            return Err(execution_continuation_denied());
        }

        Ok(AuthPrincipal::from_verified_provider_session(
            user,
            session_id,
            provider_id,
            external_subject,
            Some(execution_continuation),
        ))
    }

    async fn current_user(
        &self,
        headers: &HeaderMap,
    ) -> Result<AuthUserRecord, (StatusCode, Json<ErrorResponse>)> {
        self.current_principal(headers)
            .await
            .map(|principal| principal.user)
    }

    async fn current_principal(
        &self,
        headers: &HeaderMap,
    ) -> Result<AuthPrincipal, (StatusCode, Json<ErrorResponse>)> {
        let token = bearer_token(headers)?;
        if let Some(provider) = &self.uc_provider
            && provider.recognizes(token)
        {
            return self.principal_from_uc(headers, token, provider).await;
        }
        // Edge-registration tokens are verified locally (shared HMAC key) with
        // a fail-closed revocation check — no request descriptor needed since
        // the retired authorize_request callback was replaced by local
        // verification. This is what lets edge CLIs call plain read surfaces
        // such as GET /models (external catalog branch).
        if token.starts_with(MOI_USER_TOKEN_PREFIX) {
            return self
                .principal_from_edge_token(
                    token,
                    ProviderRequestDescriptor {
                        method: String::new(),
                        path: String::new(),
                        route: None,
                        request_id: None,
                        body_digest: None,
                    },
                )
                .await;
        }
        let claims = decode_jwt_claims(token, &self.jwt)?;

        if claims.token_type.as_deref() != Some("access") {
            return Err(error_response(
                StatusCode::UNAUTHORIZED,
                "Invalid token type",
            ));
        }

        let user_id = claims
            .sub
            .clone()
            .ok_or_else(|| error_response(StatusCode::UNAUTHORIZED, "Invalid token"))?;
        let (session_id, token_origin, _) = self.parse_token_session(&claims)?;
        if claims.exp <= Utc::now().timestamp() {
            return Err(error_response(
                StatusCode::UNAUTHORIZED,
                "Access token expired",
            ));
        }
        let key = cache::AuthenticationCache::key(token);
        let (cached, generation) = self.authentication_cache.lookup(&key);
        if let Some(principal) = cached {
            return Ok(principal);
        }
        let checked_at = std::time::Instant::now();
        let pool = self
            .get_pool()
            .await
            .map_err(|e| map_auth_sqlx(e, "auth.get_pool", None))?;
        // A single statement observes account, session, and issuer binding.
        // The aggregate anchors one row even if the account/session is missing,
        // retaining session-denial precedence without fetching password hashes.
        let row = query(
            "SELECT u.user_id, u.username, u.email, u.display_name, u.is_active,
                    CAST(UNIX_TIMESTAMP(s.session_expires_at) AS SIGNED) AS session_expires_at_unix,
                    m.provider_id AS memoria_provider_id, m.external_subject AS memoria_subject
             FROM (SELECT MAX(expires_at) AS session_expires_at
                   FROM auth_refresh_tokens WHERE session_id = ? AND user_id = ?
                     AND is_revoked = 0 AND expires_at > NOW()) s
             LEFT JOIN auth_users u ON u.user_id = ?
             LEFT JOIN (SELECT astra_user_id, provider_id, external_subject
                        FROM auth_external_identities
                        WHERE astra_user_id = ? AND provider_id LIKE 'memoria:%'
                        ORDER BY CASE WHEN provider_id = ? THEN 0 ELSE 1 END,
                                 updated_at DESC, provider_id ASC LIMIT 1) m
               ON m.astra_user_id = u.user_id",
        )
        .bind(&session_id)
        .bind(&user_id)
        .bind(&user_id)
        .bind(&user_id)
        .bind(
            self.memoria_provider
                .as_ref()
                .map_or("", |p| p.provider_id.as_str()),
        )
        .fetch_one(&pool)
        .await
        .map_err(|e| map_auth_sqlx(e, "current_principal.snapshot", Some(&pool)))?;
        let session_expires_at_unix = row
            .try_get::<Option<i64>, _>("session_expires_at_unix")
            .map_err(internal_error)?
            .filter(|expires_at| *expires_at > Utc::now().timestamp())
            .ok_or_else(|| {
                error_response(StatusCode::UNAUTHORIZED, "Session expired or revoked")
            })?;
        let provider_id: Option<String> =
            row.try_get("memoria_provider_id").map_err(internal_error)?;
        let memoria_owner = match provider_id {
            Some(provider) => {
                let subject = row.try_get("memoria_subject").map_err(internal_error)?;
                self.validate_memoria_identity(Some((provider, subject)))?
            }
            None => None,
        };
        // Bound legacy Memoria tokens too: earlier builds issued them with
        // `internal` origin and the self-hosted deployment's longer TTL.
        if (token_origin == "memoria" || token_origin.starts_with("verified:memoria:"))
            && memoria_owner.is_none()
        {
            return Err(error_response(
                StatusCode::UNAUTHORIZED,
                "Memoria identity binding is missing",
            ));
        }
        if memoria_owner.is_some()
            && !claims.iat.is_some_and(|iat| {
                Utc::now().timestamp() - iat < i64::from(memoria::ACCESS_TTL_SECONDS)
            })
        {
            return Err(error_response(
                StatusCode::UNAUTHORIZED,
                "Memoria access token expired; refresh required",
            ));
        }

        let resolved_user_id: Option<String> = row.try_get("user_id").map_err(internal_error)?;
        let resolved_user_id = resolved_user_id
            .ok_or_else(|| error_response(StatusCode::UNAUTHORIZED, "User not found"))?;
        if row.try_get::<i16, _>("is_active").map_err(internal_error)? == 0 {
            return Err(error_response(StatusCode::UNAUTHORIZED, "User is inactive"));
        }
        let user = AuthUserRecord {
            user_id: resolved_user_id,
            username: row.try_get("username").map_err(internal_error)?,
            email: row.try_get("email").map_err(internal_error)?,
            display_name: row.try_get("display_name").map_err(internal_error)?,
        };
        let mut expires_at_unix = claims.exp.min(session_expires_at_unix);
        if memoria_owner.is_some() {
            expires_at_unix = expires_at_unix.min(
                claims
                    .iat
                    .unwrap_or_default()
                    .saturating_add(i64::from(memoria::ACCESS_TTL_SECONDS)),
            );
        }
        let principal = if let Some(subject) = memoria_owner {
            let resolver = self
                .credential_resolver()
                .ok_or_else(|| internal_error("Memoria provider unavailable"))?;
            if resolver
                .resolve(&user_id)
                .await
                .map_err(internal_error)?
                .is_none()
            {
                return Err(error_response(
                    StatusCode::UNAUTHORIZED,
                    "Memoria connection disconnected",
                ));
            }
            AuthPrincipal::from_verified_provider_session(
                user,
                session_id.clone(),
                resolver.provider.provider_id.clone(),
                subject,
                Some(ExecutionContinuationGrant::from_active_session(
                    user_id.clone(),
                    session_id.clone(),
                    session_expires_at_unix,
                )),
            )
        } else {
            let execution_continuation = ExecutionContinuationGrant::from_active_session(
                user.user_id.clone(),
                session_id.clone(),
                session_expires_at_unix,
            );
            AuthPrincipal::from_local_jwt(user, session_id, execution_continuation)
        };
        // The successful database snapshot authenticates this overlapping
        // request. An unrelated cache invalidation only prevents retaining it.
        // All awaited checks are complete; absolute expiry still applies now.
        if Utc::now().timestamp() >= expires_at_unix {
            return Err(error_response(
                StatusCode::UNAUTHORIZED,
                "Authentication expired",
            ));
        }
        self.authentication_cache
            .publish(key, generation, checked_at, expires_at_unix, &principal);
        Ok(principal)
    }

    async fn current_principal_for_request(
        &self,
        headers: &HeaderMap,
        request: ProviderRequestDescriptor,
    ) -> Result<AuthPrincipal, (StatusCode, Json<ErrorResponse>)> {
        self.verify_request_principal(headers, request)
            .await
            .map(|result| result.principal)
    }

    async fn current_principal_for_request_with_provenance(
        &self,
        headers: &HeaderMap,
        request: ProviderRequestDescriptor,
    ) -> Result<RequestAuthResult, (StatusCode, Json<ErrorResponse>)> {
        self.verify_request_principal(headers, request).await
    }

    async fn edge_registration_binding(
        &self,
        token: &str,
    ) -> Result<EdgeTokenBinding, (StatusCode, Json<ErrorResponse>)> {
        // Only moi-issued tokens carry an edge_agent_id binding. Anything else
        // (e.g. an Astra JWT used by a managed sandbox) imposes no binding and
        // keeps its existing identity resolution untouched.
        if !token.starts_with(MOI_USER_TOKEN_PREFIX) {
            return Ok(EdgeTokenBinding::NotEdgeToken);
        }
        // An edge-token-shaped credential cannot be downgraded to an unbound
        // first-party token when its verifier is unavailable; that would turn
        // configuration loss into authorization (upstream #582 fail-closed).
        let Some(cfg) = self.edge_token_auth.as_ref() else {
            tracing::error!(
                target: "astra_services::auth",
                "edge_registration_binding: edge token verification not configured; cannot verify edge binding"
            );
            return Err(error_response(
                StatusCode::UNAUTHORIZED,
                "Edge token verification is not configured (auth.edge_token_auth.key)",
            ));
        };
        // Local verification covers signature, expiry, and the
        // edge-registration claim invariants (edge_agent_id + jti present).
        let claims = match verify_user_token(&cfg.key, token) {
            Ok(claims) => claims,
            Err((status, err)) => {
                tracing::warn!(
                    target: "astra_services::auth",
                    status = %status,
                    error = ?err,
                    "edge_registration_binding: edge token rejected (invalid/expired)"
                );
                return Err((status, err));
            }
        };
        if claims.purpose != USER_TOKEN_PURPOSE_EDGE_REGISTRATION {
            // A verified moi token without the edge_registration purpose is a
            // runtime (server-to-server) token, not an edge-registration token.
            return Ok(EdgeTokenBinding::MissingBinding);
        }
        // Once-per-connection jti revocation check against moi-core
        // (fail-closed on denial or unavailability). Fail closed when no
        // revocation endpoint is configured — consistent with
        // principal_from_edge_token(); never accept a long-lived
        // edge-registration credential we cannot revoke.
        if cfg.check_endpoint.is_empty() {
            return Err(error_response(
                StatusCode::UNAUTHORIZED,
                "Edge token revocation endpoint is not configured; refusing edge-registration token (fail closed)"
                    .to_string(),
            ));
        }
        self.check_edge_token_revoked(&cfg.check_endpoint, token)
            .await?;
        tracing::debug!(
            target: "astra_services::auth",
            edge_agent_id = %claims.edge_agent_id,
            workspace_id = %claims.workspace_id,
            "edge_registration_binding: edge token verified locally"
        );
        Ok(EdgeTokenBinding::Bound {
            edge_agent_id: claims.edge_agent_id,
            workspace_id: claims.workspace_id,
        })
    }

    fn matches_managed_registration_renewal(
        &self,
        token: &str,
        subject: &str,
        workspace_id: &str,
        edge_agent_id: &str,
    ) -> bool {
        self.edge_token_auth.as_ref().is_some_and(|configuration| {
            verify_user_token(&configuration.key, token).is_ok_and(|claims| {
                claims.purpose == USER_TOKEN_PURPOSE_EDGE_REGISTRATION
                    && claims.sub == subject
                    && claims.workspace_id == workspace_id
                    && claims.edge_agent_id == edge_agent_id
            })
        })
    }

    fn is_trusted_moi_executor_dispatch_endpoint(&self, endpoint: &str) -> bool {
        const EDGE_TOKEN_CHECK_PATH: &str = "/api/v1/astra/edge-tokens/check";
        const EXECUTOR_DISPATCH_PATH: &str = "/api/v1/runtime-executors/authorize";

        let Some(configuration) = self.edge_token_auth.as_ref() else {
            return false;
        };
        let (Ok(check), Ok(dispatch)) = (
            reqwest::Url::parse(&configuration.check_endpoint),
            reqwest::Url::parse(endpoint),
        ) else {
            return false;
        };
        let Some(prefix) = check.path().strip_suffix(EDGE_TOKEN_CHECK_PATH) else {
            return false;
        };
        matches!(dispatch.scheme(), "http" | "https")
            && dispatch.origin() == check.origin()
            && dispatch.path().strip_suffix(EXECUTOR_DISPATCH_PATH) == Some(prefix)
            && dispatch.username().is_empty()
            && dispatch.password().is_none()
            && dispatch.fragment().is_none()
    }

    async fn external_catalog_by_scope(
        &self,
        principal: &AuthPrincipal,
    ) -> Result<ExternalCatalogResponse, (StatusCode, Json<ErrorResponse>)> {
        let AuthPrincipalOrigin::ProviderAuthorizedRequest(context) = &principal.origin else {
            return Err(error_response(
                StatusCode::BAD_REQUEST,
                "ExternalAuthorizedRequest principal is required for catalog by scope",
            ));
        };
        let provider = self.external_provider_config(&context.provider_id)?.clone();
        self.external_client
            .list_catalog_by_scope(
                &provider,
                context.provider_scope_id.clone(),
                context.external_subject.clone(),
                context
                    .runner_terminal
                    .as_ref()
                    .map(|proof| proof.0.as_str()),
            )
            .await
    }

    async fn external_runtime_context_by_scope(
        &self,
        principal: &AuthPrincipal,
        request: ExternalRuntimeContextRequestData,
    ) -> Result<ExternalRuntimeContextResponse, (StatusCode, Json<ErrorResponse>)> {
        let AuthPrincipalOrigin::ProviderAuthorizedRequest(context) = &principal.origin else {
            return Err(error_response(
                StatusCode::BAD_REQUEST,
                "ExternalAuthorizedRequest principal is required for runtime context by scope",
            ));
        };
        let provider = self.external_provider_config(&context.provider_id)?.clone();
        let requested_model_id = request.requested_model_id.clone();
        let runtime_context = self
            .external_client
            .issue_runtime_context_by_scope(
                &provider,
                context.provider_scope_id.clone(),
                context.external_subject.clone(),
                context
                    .runner_terminal
                    .as_ref()
                    .map(|proof| proof.0.as_str()),
                request,
            )
            .await?;
        validate_provider_runtime_context(
            &provider,
            &requested_model_id,
            &context.provider_scope_id,
            &runtime_context,
        )?;
        Ok(runtime_context)
    }
}

#[derive(Clone, Debug)]
pub struct UnconfiguredAuthService;

#[async_trait]
impl AuthService for UnconfiguredAuthService {
    async fn register(
        &self,
        _request: AuthRegisterRequestData,
    ) -> Result<AuthUserRecord, (StatusCode, Json<ErrorResponse>)> {
        Err(error_response(
            StatusCode::NOT_IMPLEMENTED,
            "Auth service not configured",
        ))
    }

    async fn login(
        &self,
        _request: AuthLoginRequestData,
    ) -> Result<AuthTokenRecord, (StatusCode, Json<ErrorResponse>)> {
        Err(error_response(
            StatusCode::NOT_IMPLEMENTED,
            "Auth service not configured",
        ))
    }

    async fn refresh(
        &self,
        _request: AuthRefreshRequestData,
    ) -> Result<AuthTokenRecord, (StatusCode, Json<ErrorResponse>)> {
        Err(error_response(
            StatusCode::NOT_IMPLEMENTED,
            "Auth service not configured",
        ))
    }

    async fn logout(
        &self,
        _request: AuthRefreshRequestData,
    ) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
        Err(error_response(
            StatusCode::NOT_IMPLEMENTED,
            "Auth service not configured",
        ))
    }

    async fn current_user(
        &self,
        _headers: &HeaderMap,
    ) -> Result<AuthUserRecord, (StatusCode, Json<ErrorResponse>)> {
        Err(error_response(
            StatusCode::NOT_IMPLEMENTED,
            "Auth service not configured",
        ))
    }
}

/// Stub auth service that accepts any Bearer token and returns a fixed test user.
/// Intended for integration/contract tests where JWT validation is not under test.
pub struct StubAuthService;

#[async_trait]
impl AuthService for StubAuthService {
    async fn register(
        &self,
        _request: AuthRegisterRequestData,
    ) -> Result<AuthUserRecord, (StatusCode, Json<ErrorResponse>)> {
        Err(error_response(StatusCode::NOT_IMPLEMENTED, "stub"))
    }

    async fn login(
        &self,
        _request: AuthLoginRequestData,
    ) -> Result<AuthTokenRecord, (StatusCode, Json<ErrorResponse>)> {
        Err(error_response(StatusCode::NOT_IMPLEMENTED, "stub"))
    }

    async fn refresh(
        &self,
        _request: AuthRefreshRequestData,
    ) -> Result<AuthTokenRecord, (StatusCode, Json<ErrorResponse>)> {
        Err(error_response(StatusCode::NOT_IMPLEMENTED, "stub"))
    }

    async fn logout(
        &self,
        _request: AuthRefreshRequestData,
    ) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
        Err(error_response(StatusCode::NOT_IMPLEMENTED, "stub"))
    }

    async fn current_user(
        &self,
        headers: &HeaderMap,
    ) -> Result<AuthUserRecord, (StatusCode, Json<ErrorResponse>)> {
        let _token = bearer_token(headers)?;
        Ok(AuthUserRecord {
            user_id: "test-user".into(),
            username: "test-user".into(),
            email: "test@test.com".into(),
            display_name: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use astra_core::ProviderRequestAuthConfig;
    use chrono::Utc;
    use serde_json::json;

    const TEST_PROVIDER_HMAC_KEY: &str = "test-provider-hmac-key";
    const GOLDEN_PROVIDER_HMAC_KEY: &str = "WrE2irtwGEq1Ih2stZUtgFfLFNv2gVhOAwsBD999QLI";
    const GOLDEN_PROVIDER_TOKEN: &str = "moi-provider-v1.eyJzdWIiOiJ1c2VyXzEiLCJzY29wZSI6IndvcmtzcGFjZV8xIiwicHJvdmlkZXIiOiJtb2kiLCJpYXQiOjQxMDI0NDQ1MDAsImV4cCI6NDEwMjQ0NDgwMH0.wZS9mRKasIEmreqhzGheguYYPbq1URTYkJoSK3nfW3M";

    const TEST_EDGE_TOKEN_HMAC_KEY: &str = "test-edge-token-hmac-key";

    // spawn_revocation_ok_server starts a minimal HTTP endpoint that always
    // reports "not revoked" ({"code":0,"data":{"ok":true}}). Edge-registration
    // tokens now fail closed without a revocation endpoint, so acceptance tests
    // must point check_endpoint at a live "not revoked" responder.
    async fn spawn_revocation_ok_server() -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind revocation mock");
        let addr = listener.local_addr().expect("mock addr");
        let app = axum::Router::new().route(
            "/check",
            axum::routing::post(|| async {
                axum::Json(serde_json::json!({"code": 0, "data": {"ok": true}}))
            }),
        );
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        format!("http://{addr}/check")
    }

    async fn spawn_counted_revocation_server(
        response: serde_json::Value,
    ) -> (String, Arc<std::sync::atomic::AtomicUsize>) {
        use std::sync::atomic::Ordering;

        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let handler_calls = Arc::clone(&calls);
        let response = Arc::new(response);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind counted revocation mock");
        let addr = listener.local_addr().expect("counted mock addr");
        let app = axum::Router::new().route(
            "/check",
            axum::routing::post(move || {
                let handler_calls = Arc::clone(&handler_calls);
                let response = Arc::clone(&response);
                async move {
                    handler_calls.fetch_add(1, Ordering::SeqCst);
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                    axum::Json((*response).clone())
                }
            }),
        );
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (format!("http://{addr}/check"), calls)
    }

    fn mint_user_token(key: &str, claims: &serde_json::Value) -> String {
        let encoded_claims =
            URL_SAFE_NO_PAD.encode(serde_json::to_vec(claims).expect("claims json"));
        let signature = provider_request_signature(key.as_bytes(), &encoded_claims);
        format!("{MOI_USER_TOKEN_PREFIX}.{encoded_claims}.{signature}")
    }

    fn edge_registration_claims(now: i64) -> serde_json::Value {
        json!({
            "sub": "moi-user-1",
            "workspace_id": "workspace-1",
            "iss": "moi-backend",
            "iat": now,
            "exp": now + 3600,
            "edge_agent_id": "edge-1",
            "jti": "jti-1",
            "purpose": "edge_registration",
        })
    }

    fn edge_registration_token() -> String {
        mint_user_token(
            TEST_EDGE_TOKEN_HMAC_KEY,
            &edge_registration_claims(Utc::now().timestamp()),
        )
    }

    fn hmac_provider_token(
        subject: &str,
        scope: &str,
        provider: &str,
        request: &ProviderRequestDescriptor,
        nonce: &str,
        iat: i64,
        exp: i64,
    ) -> String {
        let claims = json!({
            "sub": subject,
            "scope": scope,
            "provider": provider,
            "method": request.method.as_str(),
            "path": request.path.as_str(),
            "route": request.route.as_deref().expect("route"),
            "request_id": request.request_id.as_deref().expect("request_id"),
            "body_digest": request.body_digest.as_deref().expect("body_digest"),
            "nonce": nonce,
            "iat": iat,
            "exp": exp,
        });
        let encoded_claims =
            URL_SAFE_NO_PAD.encode(serde_json::to_vec(&claims).expect("claims json"));
        let signature =
            provider_request_signature(TEST_PROVIDER_HMAC_KEY.as_bytes(), &encoded_claims);
        format!("{PROVIDER_REQUEST_TOKEN_PREFIX}.{encoded_claims}.{signature}")
    }

    #[tokio::test]
    async fn runner_terminal_authorization_is_scoped_and_separate_from_edge() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/external-auth", listener.local_addr().unwrap());
        let app = axum::Router::new().route(
            "/external-auth",
            axum::routing::post(|Json(value): Json<serde_json::Value>| async move {
                if value["action"] != "authorize_request"
                    || value["token"] != "moi-runner-terminal-v1.synthetic"
                    || value["request"]["route"] != "/sessions"
                {
                    return (
                        StatusCode::FORBIDDEN,
                        Json(json!({"error":{"code":"denied","message":"denied"}})),
                    );
                }
                (
                    StatusCode::OK,
                    Json(json!({"code":0,"data":{
                        "ok":true,"external_subject":"user-1","provider_scope_id":"workspace-1",
                        "request_authorization_id":"00000000000000000000000000000001"
                    }})),
                )
            }),
        );
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let service =
            hmac_provider_service().with_external_providers(vec![ExternalAuthProviderConfig {
                id: "moi".into(),
                display_name: "MOI".into(),
                external_auth_endpoint: endpoint,
                auth_key: "test-callback-key".into(),
            }]);
        let mut headers = HeaderMap::new();
        headers.insert(
            "authorization",
            axum::http::HeaderValue::from_static("Bearer moi-runner-terminal-v1.synthetic"),
        );
        let request = |route: &str| ProviderRequestDescriptor {
            method: "POST".into(),
            path: route.into(),
            route: Some(route.into()),
            request_id: None,
            body_digest: None,
        };
        let auth = service
            .current_principal_for_request(&headers, request("/sessions"))
            .await
            .unwrap();
        assert!(auth.is_runner_terminal());
        assert!(!auth.is_edge_registration());
        assert_eq!(
            auth.user.user_id,
            super::runner_terminal_owner_id("moi-runner-terminal-v1.synthetic")
        );
        assert_ne!(
            auth.user.user_id,
            super::runner_terminal_owner_id("moi-runner-terminal-v1.other")
        );
        assert!(!format!("{auth:?}").contains("moi-runner-terminal-v1.synthetic"));
        assert!(
            service
                .current_principal_for_request(&headers, request("/agent-bindings"))
                .await
                .is_err()
        );
        server.abort();
    }

    fn hmac_provider_service() -> DatabaseAuthService {
        DatabaseAuthService::new(
            astra_core::MatrixOneSettings::mock(),
            JwtSettings {
                secret_key: "test-secret-key-for-unit-tests".into(),
                algorithm: "HS256".into(),
                access_token_expire_minutes: 60,
                refresh_token_expire_days: 7,
            },
        )
        .with_provider_request_auth(vec![ProviderRequestAuthConfig {
            provider: "moi".to_string(),
            auth_type: "hmac".to_string(),
            key: TEST_PROVIDER_HMAC_KEY.to_string(),
        }])
    }

    fn edge_provider_service() -> DatabaseAuthService {
        DatabaseAuthService::new(
            astra_core::MatrixOneSettings::mock(),
            JwtSettings {
                secret_key: "test-secret-key-for-unit-tests".into(),
                algorithm: "HS256".into(),
                access_token_expire_minutes: 60,
                refresh_token_expire_days: 7,
            },
        )
        .with_edge_token_auth(EdgeTokenAuthConfig {
            key: TEST_EDGE_TOKEN_HMAC_KEY.to_string(),
            check_endpoint: String::new(),
        })
    }

    // edge_provider_service_with_revocation configures a live revocation
    // endpoint, required for accepting edge-registration tokens (fail closed).
    fn edge_provider_service_with_revocation(check_endpoint: String) -> DatabaseAuthService {
        DatabaseAuthService::new(
            astra_core::MatrixOneSettings::mock(),
            JwtSettings {
                secret_key: "test-secret-key-for-unit-tests".into(),
                algorithm: "HS256".into(),
                access_token_expire_minutes: 60,
                refresh_token_expire_days: 7,
            },
        )
        .with_edge_token_auth(EdgeTokenAuthConfig {
            key: TEST_EDGE_TOKEN_HMAC_KEY.to_string(),
            check_endpoint,
        })
    }

    fn edge_headers(token: &str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(
            "authorization",
            format!("Bearer {token}")
                .parse()
                .expect("authorization header"),
        );
        headers
    }

    #[test]
    fn provider_request_hmac_golden_vector_uses_encoded_key_bytes() {
        let mut parts = GOLDEN_PROVIDER_TOKEN.split('.');
        assert_eq!(parts.next(), Some(PROVIDER_REQUEST_TOKEN_PREFIX));
        let encoded_claims = parts.next().expect("encoded claims");
        let encoded_signature = parts.next().expect("encoded signature");
        assert!(parts.next().is_none());

        assert!(verify_provider_request_signature(
            GOLDEN_PROVIDER_HMAC_KEY.as_bytes(),
            encoded_claims,
            encoded_signature,
        ));
        let decoded_key = URL_SAFE_NO_PAD
            .decode(GOLDEN_PROVIDER_HMAC_KEY)
            .expect("golden key should be base64url decodable");
        assert!(!verify_provider_request_signature(
            &decoded_key,
            encoded_claims,
            encoded_signature,
        ));
    }

    fn provider_headers(token: &str, provider: &str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(
            "authorization",
            format!("Bearer {token}")
                .parse()
                .expect("authorization header"),
        );
        headers.insert(
            "x-astra-provider",
            provider.parse().expect("provider header"),
        );
        headers.insert(
            "x-astra-provider-action",
            "authorize_request".parse().expect("action header"),
        );
        headers
    }

    fn chat_stream_descriptor() -> ProviderRequestDescriptor {
        ProviderRequestDescriptor {
            method: "POST".to_string(),
            path: "/chat/stream".to_string(),
            route: Some("/chat/stream".to_string()),
            request_id: Some("request-1".to_string()),
            body_digest: Some("sha256-body".to_string()),
        }
    }

    #[tokio::test]
    async fn edge_token_local_verification_resolves_principal() {
        let token = edge_registration_token();
        let check_endpoint = spawn_revocation_ok_server().await;
        let principal = edge_provider_service_with_revocation(check_endpoint)
            .current_principal_for_request(&edge_headers(&token), chat_stream_descriptor())
            .await
            .expect("edge token should verify locally for the described request");

        assert_eq!(principal.user.user_id, "external_authorized:moi:moi-user-1");
        assert_eq!(principal.user.username, "moi-user-1");
        let AuthPrincipalOrigin::ProviderAuthorizedRequest(context) = principal.origin else {
            panic!("expected provider-authorized principal");
        };
        assert_eq!(context.provider_id, "moi");
        assert_eq!(context.external_subject, "moi-user-1");
        assert_eq!(context.provider_scope_id, "workspace-1");
        assert_eq!(context.edge_agent_id.as_deref(), Some("edge-1"));
        assert_eq!(
            context.request_authorization_id,
            "moi-user-token-v1:jti:jti-1"
        );
    }

    #[tokio::test]
    async fn concurrent_revocation_cache_misses_are_singleflight_per_jti() {
        use std::sync::atomic::Ordering;

        let (check_endpoint, calls) =
            spawn_counted_revocation_server(serde_json::json!({"code": 0, "data": {"ok": true}}))
                .await;
        let service = Arc::new(edge_provider_service_with_revocation(
            check_endpoint.clone(),
        ));
        let mut requests = tokio::task::JoinSet::new();
        for _ in 0..16 {
            let service = Arc::clone(&service);
            let check_endpoint = check_endpoint.clone();
            requests.spawn(async move {
                service
                    .check_edge_token_revoked_cached(&check_endpoint, "same-token", "same-jti")
                    .await
            });
        }
        while let Some(result) = requests.join_next().await {
            result
                .expect("revocation check task")
                .expect("revocation check");
        }

        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "concurrent misses for one jti must share one remote check"
        );
    }

    #[tokio::test]
    async fn concurrent_revocation_denials_share_the_same_inflight_result() {
        use std::sync::atomic::Ordering;

        let (check_endpoint, calls) =
            spawn_counted_revocation_server(serde_json::json!({"code": 1, "data": {"ok": false}}))
                .await;
        let service = Arc::new(edge_provider_service_with_revocation(
            check_endpoint.clone(),
        ));
        let mut requests = tokio::task::JoinSet::new();
        for _ in 0..16 {
            let service = Arc::clone(&service);
            let check_endpoint = check_endpoint.clone();
            requests.spawn(async move {
                service
                    .check_edge_token_revoked_cached(&check_endpoint, "same-token", "same-jti")
                    .await
            });
        }
        while let Some(result) = requests.join_next().await {
            assert!(
                result.expect("revocation check task").is_err(),
                "all waiters must receive the shared denial"
            );
        }

        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "concurrent denials for one jti must share one remote check"
        );
    }

    #[tokio::test]
    async fn edge_token_is_accepted_by_context_free_auth_via_local_verification() {
        // current_principal verifies edge tokens locally (shared HMAC key) so
        // edge CLIs can call plain read surfaces such as GET /models; the old
        // request-descriptor requirement died with the authorize_request
        // callback. Revocation is enforced inside principal_from_edge_token
        // whenever a check endpoint is configured (none in this fixture).
        let token = edge_registration_token();
        let check_endpoint = spawn_revocation_ok_server().await;
        let principal = edge_provider_service_with_revocation(check_endpoint)
            .current_principal(&edge_headers(&token))
            .await
            .expect("edge token should verify locally without a request descriptor");

        assert!(principal.is_edge_registration());
        let AuthPrincipalOrigin::ProviderAuthorizedRequest(context) = principal.origin else {
            panic!("expected provider-authorized principal");
        };
        assert_eq!(context.provider_scope_id, "workspace-1");
        assert_eq!(context.edge_agent_id.as_deref(), Some("edge-1"));
    }

    #[test]
    fn managed_registration_renewal_matches_the_original_socket_scope() {
        let service = edge_provider_service_with_revocation("http://127.0.0.1:1/check".into());
        let token = edge_registration_token();
        assert!(service.matches_managed_registration_renewal(
            &token,
            "moi-user-1",
            "workspace-1",
            "edge-1"
        ));
        assert!(!service.matches_managed_registration_renewal(
            &token,
            "moi-user-2",
            "workspace-1",
            "edge-1"
        ));
        assert!(!service.matches_managed_registration_renewal(
            &token,
            "moi-user-1",
            "workspace-2",
            "edge-1"
        ));
        assert!(!service.matches_managed_registration_renewal(
            &token,
            "moi-user-1",
            "workspace-1",
            "edge-2"
        ));
        let expired = mint_user_token(
            TEST_EDGE_TOKEN_HMAC_KEY,
            &edge_registration_claims(Utc::now().timestamp() - 7200),
        );
        assert!(!service.matches_managed_registration_renewal(
            &expired,
            "moi-user-1",
            "workspace-1",
            "edge-1"
        ));
    }

    #[tokio::test]
    async fn edge_registration_binding_returns_bound_for_valid_token() {
        let token = edge_registration_token();
        // Fail-closed: binding now requires a revocation endpoint.
        let check_endpoint = spawn_revocation_ok_server().await;
        let binding = edge_provider_service_with_revocation(check_endpoint)
            .edge_registration_binding(&token)
            .await
            .expect("valid edge registration token should bind");
        assert_eq!(
            binding,
            EdgeTokenBinding::Bound {
                edge_agent_id: "edge-1".to_string(),
                workspace_id: "workspace-1".to_string(),
            }
        );
    }

    #[tokio::test]
    async fn edge_registration_binding_runtime_purpose_is_missing_binding() {
        let now = Utc::now().timestamp();
        let token = mint_user_token(
            TEST_EDGE_TOKEN_HMAC_KEY,
            &json!({
                "sub": "moi-user-1",
                "workspace_id": "workspace-1",
                "iss": "moi-catalog",
                "iat": now,
                "exp": now + 3600,
                "purpose": "runtime",
            }),
        );
        let binding = edge_provider_service()
            .edge_registration_binding(&token)
            .await
            .expect("runtime token should verify but carry no binding");
        assert_eq!(binding, EdgeTokenBinding::MissingBinding);
    }

    #[tokio::test]
    async fn edge_registration_binding_rejects_wrong_key_signature() {
        let token = mint_user_token(
            "wrong-key",
            &edge_registration_claims(Utc::now().timestamp()),
        );
        let err = edge_provider_service()
            .edge_registration_binding(&token)
            .await
            .expect_err("wrong-key signature must be rejected");
        assert_eq!(err.0, StatusCode::UNAUTHORIZED);
        assert_eq!(err.1.error_code.as_deref(), Some("edge_token_auth_invalid"));
    }

    #[tokio::test]
    async fn edge_registration_binding_rejects_expired_token() {
        let now = Utc::now().timestamp();
        let mut claims = edge_registration_claims(now - 7200);
        claims["exp"] = json!(now - 3600);
        let token = mint_user_token(TEST_EDGE_TOKEN_HMAC_KEY, &claims);
        let err = edge_provider_service()
            .edge_registration_binding(&token)
            .await
            .expect_err("expired token must be rejected");
        assert_eq!(err.0, StatusCode::UNAUTHORIZED);
        assert_eq!(err.1.error_code.as_deref(), Some("edge_token_auth_invalid"));
    }

    #[tokio::test]
    async fn edge_registration_binding_accepts_token_at_exp_second() {
        // Parity with the Go verifiers: the token is accepted through the exp
        // second (`now > exp` rejects, `now == exp` does not).
        let now = Utc::now().timestamp();
        let mut claims = edge_registration_claims(now);
        claims["exp"] = json!(now + 1);
        let token = mint_user_token(TEST_EDGE_TOKEN_HMAC_KEY, &claims);
        // Fail-closed: binding now requires a revocation endpoint.
        let check_endpoint = spawn_revocation_ok_server().await;
        edge_provider_service_with_revocation(check_endpoint)
            .edge_registration_binding(&token)
            .await
            .expect("token at/before exp second must be accepted");
    }

    #[tokio::test]
    async fn edge_registration_binding_fails_closed_without_revocation_endpoint() {
        // A valid edge token whose HMAC key is configured but with no revocation
        // endpoint must be refused (fail-closed) — consistent with
        // principal_from_edge_token; never accept a long-lived credential we
        // cannot revoke.
        let token = edge_registration_token();
        let err = edge_provider_service() // empty check_endpoint
            .edge_registration_binding(&token)
            .await
            .expect_err("edge token without a revocation endpoint must be rejected");
        assert_eq!(err.0, StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn edge_registration_binding_rejects_missing_jti() {
        let now = Utc::now().timestamp();
        let mut claims = edge_registration_claims(now);
        claims.as_object_mut().expect("claims object").remove("jti");
        let token = mint_user_token(TEST_EDGE_TOKEN_HMAC_KEY, &claims);
        let err = edge_provider_service()
            .edge_registration_binding(&token)
            .await
            .expect_err("edge_registration token without jti must be rejected");
        assert_eq!(err.0, StatusCode::UNAUTHORIZED);
        assert_eq!(err.1.error_code.as_deref(), Some("edge_token_auth_invalid"));
    }

    #[tokio::test]
    async fn edge_registration_binding_rejects_moi_backend_runtime_purpose() {
        let now = Utc::now().timestamp();
        let token = mint_user_token(
            TEST_EDGE_TOKEN_HMAC_KEY,
            &json!({
                "sub": "moi-user-1",
                "workspace_id": "workspace-1",
                "iss": "moi-backend",
                "iat": now,
                "exp": now + 3600,
                "purpose": "runtime",
            }),
        );
        let err = edge_provider_service()
            .edge_registration_binding(&token)
            .await
            .expect_err("moi-backend issuer with runtime purpose must be rejected");
        assert_eq!(err.0, StatusCode::UNAUTHORIZED);
        assert_eq!(err.1.error_code.as_deref(), Some("edge_token_auth_invalid"));
    }

    #[tokio::test]
    async fn edge_token_runtime_purpose_principal_has_no_edge_binding() {
        let now = Utc::now().timestamp();
        let token = mint_user_token(
            TEST_EDGE_TOKEN_HMAC_KEY,
            &json!({
                "sub": "moi-user-2",
                "workspace_id": "workspace-2",
                "iss": "moi-catalog",
                "iat": now,
                "exp": now + 3600,
            }),
        );
        let principal = edge_provider_service()
            .current_principal_for_request(&edge_headers(&token), chat_stream_descriptor())
            .await
            .expect("runtime token should resolve a principal");
        let AuthPrincipalOrigin::ProviderAuthorizedRequest(context) = principal.origin else {
            panic!("expected provider-authorized principal");
        };
        assert_eq!(context.provider_scope_id, "workspace-2");
        assert_eq!(context.edge_agent_id, None);
        assert_eq!(
            context.request_authorization_id,
            format!("moi-user-token-v1:moi-user-2:{}", now + 3600)
        );
    }

    #[tokio::test]
    async fn edge_registration_binding_fails_closed_without_edge_token_auth() {
        let service = DatabaseAuthService::new(
            astra_core::MatrixOneSettings::mock(),
            JwtSettings {
                secret_key: "test-secret-key-for-unit-tests".into(),
                algorithm: "HS256".into(),
                access_token_expire_minutes: 60,
                refresh_token_expire_days: 7,
            },
        );

        let error = service
            .edge_registration_binding("moi-user-token-v1.payload.signature")
            .await
            .expect_err("an unverifiable edge token must be rejected");
        assert_eq!(error.0, StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn current_principal_for_request_verifies_provider_hmac_token() {
        let now = Utc::now().timestamp();
        let descriptor = chat_stream_descriptor();
        let token = hmac_provider_token(
            "user_1",
            "workspace_1",
            "moi",
            &descriptor,
            "nonce-1",
            now,
            now + 300,
        );
        let principal = hmac_provider_service()
            .current_principal_for_request(&provider_headers(&token, "moi"), descriptor)
            .await
            .expect("hmac provider request should resolve");

        assert_eq!(principal.user.user_id, "provider_authorized:moi:user_1");
        assert_eq!(principal.user.username, "user_1");
        match principal.origin {
            AuthPrincipalOrigin::ProviderAuthorizedRequest(context) => {
                assert_eq!(context.provider_id, "moi");
                assert_eq!(context.external_subject, "user_1");
                assert_eq!(context.provider_scope_id, "workspace_1");
                assert!(
                    context
                        .request_authorization_id
                        .starts_with(PROVIDER_REQUEST_TOKEN_PREFIX)
                );
            }
            other => panic!("expected provider-authorized request, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn current_principal_for_request_preserves_hmac_subjects_per_user() {
        let now = Utc::now().timestamp();
        let service = hmac_provider_service();
        let descriptor = chat_stream_descriptor();
        let first = hmac_provider_token(
            "user_1",
            "workspace_1",
            "moi",
            &descriptor,
            "nonce-1",
            now,
            now + 300,
        );
        let second = hmac_provider_token(
            "user_2",
            "workspace_1",
            "moi",
            &descriptor,
            "nonce-2",
            now,
            now + 300,
        );

        let first_principal = service
            .current_principal_for_request(&provider_headers(&first, "moi"), descriptor.clone())
            .await
            .expect("first hmac provider request should resolve");
        let second_principal = service
            .current_principal_for_request(&provider_headers(&second, "moi"), descriptor)
            .await
            .expect("second hmac provider request should resolve");

        assert_eq!(
            first_principal.user.user_id,
            "provider_authorized:moi:user_1"
        );
        assert_eq!(
            second_principal.user.user_id,
            "provider_authorized:moi:user_2"
        );
        assert_ne!(first_principal.user.user_id, second_principal.user.user_id);
    }

    #[tokio::test]
    async fn current_principal_for_request_accepts_maximum_provider_principal() {
        let now = Utc::now().timestamp();
        let prefix_len = "provider_authorized:moi:".chars().count();
        let subject = "u".repeat(USER_ID_MAX_LEN - prefix_len);
        let descriptor = chat_stream_descriptor();
        let token = hmac_provider_token(
            &subject,
            "workspace_1",
            "moi",
            &descriptor,
            "nonce-max-principal",
            now,
            now + 300,
        );
        let principal = hmac_provider_service()
            .current_principal_for_request(&provider_headers(&token, "moi"), descriptor)
            .await
            .expect("maximum-length provider principal should resolve");

        assert_eq!(principal.user.user_id.chars().count(), USER_ID_MAX_LEN);
        assert_eq!(principal.user.username, subject);
    }

    #[tokio::test]
    async fn current_principal_for_request_rejects_oversized_provider_principal() {
        let now = Utc::now().timestamp();
        let prefix_len = "provider_authorized:moi:".chars().count();
        let subject = "u".repeat(USER_ID_MAX_LEN - prefix_len + 1);
        let descriptor = chat_stream_descriptor();
        let token = hmac_provider_token(
            &subject,
            "workspace_1",
            "moi",
            &descriptor,
            "nonce-oversized-principal",
            now,
            now + 300,
        );
        let (status, body) = hmac_provider_service()
            .current_principal_for_request(&provider_headers(&token, "moi"), descriptor)
            .await
            .expect_err("oversized provider principal must be rejected before persistence");

        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert!(
            body.0
                .detail
                .contains("user principal exceeds the Astra user_id limit")
        );
    }

    #[tokio::test]
    async fn current_principal_for_request_rejects_expired_hmac_token() {
        let now = Utc::now().timestamp();
        let descriptor = chat_stream_descriptor();
        let token = hmac_provider_token(
            "user_1",
            "workspace_1",
            "moi",
            &descriptor,
            "nonce-1",
            now - 600,
            now - 300,
        );
        let (status, body) = hmac_provider_service()
            .current_principal_for_request(&provider_headers(&token, "moi"), descriptor)
            .await
            .expect_err("expired hmac provider request should be rejected");

        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert_eq!(
            body.0.error_code.as_deref(),
            Some("provider_request_auth_invalid")
        );
        assert!(body.0.detail.contains("expired"));
    }

    #[tokio::test]
    async fn current_principal_for_request_rejects_bad_hmac_signature() {
        let now = Utc::now().timestamp();
        let descriptor = chat_stream_descriptor();
        let token = hmac_provider_token(
            "user_1",
            "workspace_1",
            "moi",
            &descriptor,
            "nonce-1",
            now,
            now + 300,
        );
        let replacement = if token.ends_with('x') { "y" } else { "x" };
        let tampered = format!("{}{}", &token[..token.len() - 1], replacement);
        let (status, body) = hmac_provider_service()
            .current_principal_for_request(&provider_headers(&tampered, "moi"), descriptor)
            .await
            .expect_err("tampered hmac provider request should be rejected");

        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert_eq!(
            body.0.error_code.as_deref(),
            Some("provider_request_auth_invalid")
        );
        assert!(body.0.detail.contains("signature"));
    }

    #[tokio::test]
    async fn current_principal_for_request_rejects_provider_mismatch() {
        let now = Utc::now().timestamp();
        let descriptor = chat_stream_descriptor();
        let token = hmac_provider_token(
            "user_1",
            "workspace_1",
            "other",
            &descriptor,
            "nonce-1",
            now,
            now + 300,
        );
        let (status, body) = hmac_provider_service()
            .current_principal_for_request(&provider_headers(&token, "moi"), descriptor)
            .await
            .expect_err("mismatched hmac provider request should be rejected");

        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert_eq!(
            body.0.error_code.as_deref(),
            Some("provider_request_auth_invalid")
        );
        assert!(body.0.detail.contains("provider"));
    }

    #[tokio::test]
    async fn current_principal_for_request_rejects_body_digest_mismatch() {
        let now = Utc::now().timestamp();
        let descriptor = chat_stream_descriptor();
        let token = hmac_provider_token(
            "user_1",
            "workspace_1",
            "moi",
            &descriptor,
            "nonce-1",
            now,
            now + 300,
        );
        let mut tampered_descriptor = descriptor;
        tampered_descriptor.body_digest = Some("sha256:tampered".to_string());

        let (status, body) = hmac_provider_service()
            .current_principal_for_request(&provider_headers(&token, "moi"), tampered_descriptor)
            .await
            .expect_err("token must be bound to the body digest");

        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert!(body.0.detail.contains("body_digest"));
    }

    #[tokio::test]
    async fn current_principal_for_request_rejects_replayed_hmac_token() {
        let now = Utc::now().timestamp();
        let descriptor = chat_stream_descriptor();
        let token = hmac_provider_token(
            "user_1",
            "workspace_1",
            "moi",
            &descriptor,
            "nonce-1",
            now,
            now + 300,
        );
        let service = hmac_provider_service();

        service
            .current_principal_for_request(&provider_headers(&token, "moi"), descriptor.clone())
            .await
            .expect("first use should succeed");
        let (status, body) = service
            .current_principal_for_request(&provider_headers(&token, "moi"), descriptor)
            .await
            .expect_err("second use of same request token must be rejected");

        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert!(body.0.detail.contains("already been used"));
    }

    #[tokio::test]
    async fn current_principal_for_request_rejects_hmac_token_ttl_above_maximum() {
        let now = Utc::now().timestamp();
        let descriptor = chat_stream_descriptor();
        let token = hmac_provider_token(
            "user_1",
            "workspace_1",
            "moi",
            &descriptor,
            "nonce-1",
            now,
            now + PROVIDER_REQUEST_MAX_TTL_SECONDS + 1,
        );

        let (status, body) = hmac_provider_service()
            .current_principal_for_request(&provider_headers(&token, "moi"), descriptor)
            .await
            .expect_err("long-lived provider request token must be rejected");

        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert!(body.0.detail.contains("TTL"));
    }

    #[test]
    fn map_auth_sqlx_pool_timeout_is_retryable_database_error() {
        let (status, body) =
            map_auth_sqlx(sqlx::Error::PoolTimedOut, "auth.test_pool_timeout", None);

        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body.0.error_code.as_deref(), Some("database_error"));
        assert!(body.0.detail.contains("pool timed out"));
    }

    #[test]
    fn map_auth_sqlx_other_sqlx_error_is_database_error() {
        let (status, body) = map_auth_sqlx(
            sqlx::Error::Protocol("database connection closed".into()),
            "auth.test_protocol",
            None,
        );

        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(body.0.error_code.as_deref(), Some("database_error"));
        assert!(body.0.detail.contains("database connection closed"));
    }

    #[test]
    fn database_auth_service_expires_in_uses_configured_access_ttl() {
        let service = DatabaseAuthService::new(
            astra_core::MatrixOneSettings::mock(),
            JwtSettings {
                secret_key: "test-secret-key-for-unit-tests".into(),
                algorithm: "HS256".into(),
                access_token_expire_minutes: 90,
                refresh_token_expire_days: 21,
            },
        );

        assert_eq!(service.access_token_expires_in_seconds(), 5_400);
    }

    #[test]
    fn database_auth_service_refresh_expiry_uses_configured_days() {
        use chrono::TimeZone;

        let service = DatabaseAuthService::new(
            astra_core::MatrixOneSettings::mock(),
            JwtSettings {
                secret_key: "test-secret-key-for-unit-tests".into(),
                algorithm: "HS256".into(),
                access_token_expire_minutes: 60,
                refresh_token_expire_days: 12,
            },
        );
        let now = Utc.with_ymd_and_hms(2026, 5, 14, 10, 0, 0).unwrap();

        assert_eq!(
            service.refresh_token_expires_at_string(now),
            "2026-05-26 10:00:00"
        );
    }
}
