//! Application-scoped Memoria verification and credential lifecycle.
use super::{AuthHttpError, AuthTokenRecord, DatabaseAuthService, sha256_hex};
use crate::FernetTokenEncryptor;
use astra_core::{MemoriaSettings, SharedPool, error_response, internal_error};
use axum::http::StatusCode;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::Row;
pub const ACCESS_TTL_SECONDS: u32 = 900;

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum MemoryAccess {
    None,
    ReadOnly,
    WriteOnly,
    ReadWrite,
}
impl MemoryAccess {
    /// User-facing remediation shared by explicit tools and HTTP memory routes.
    pub fn denial_message(self, write: bool) -> Option<&'static str> {
        match (self, write) {
            (Self::None, _) => Some(
                "Memory sharing with Astra is disabled. Open Memoria Settings → Connected apps → Astra Cloud → Memory sharing settings and choose read-only or read/write access. Signing in to Astra does not enable memory sharing automatically.",
            ),
            (Self::ReadOnly, true) => Some(
                "Memory sharing is read-only. Reading memories is allowed, but saving or modifying them requires read/write access. Open Memoria Settings → Connected apps → Astra Cloud → Memory sharing settings to change access.",
            ),
            (Self::WriteOnly, false) => Some(
                "Memory access is write-only. Reading memories requires a separate memory read grant.",
            ),
            _ => None,
        }
    }
    pub fn runtime_denial_message(
        self,
        write: bool,
        owner_scoped_master: bool,
    ) -> Option<&'static str> {
        let message = self.denial_message(write)?;
        // Built-in grants belong to the hosting product's workspace.
        Some(match (owner_scoped_master, write) {
            (true, true) => {
                "Memory access is read-only. Ask your workspace memory administrator to grant memory.write before saving or modifying memories."
            }
            (true, false) => {
                "Memory read access is not enabled. Ask your workspace memory administrator to grant memory.read."
            }
            _ => message,
        })
    }

    pub fn allows(self, write: bool) -> bool {
        self == Self::ReadWrite
            || (!write && self == Self::ReadOnly)
            || (write && self == Self::WriteOnly)
    }
    pub fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::ReadOnly => "read_only",
            Self::WriteOnly => "write_only",
            Self::ReadWrite => "read_write",
        }
    }
}
pub fn memory_access_for_scopes(scopes: &[String]) -> Option<MemoryAccess> {
    let mut scopes: Vec<&str> = scopes.iter().map(String::as_str).collect();
    scopes.sort_unstable();
    scopes.dedup();
    match scopes.as_slice() {
        ["identity:read"] => Some(MemoryAccess::None),
        ["identity:read", "memory:read"] => Some(MemoryAccess::ReadOnly),
        ["identity:read", "memory:read", "memory:write"] => Some(MemoryAccess::ReadWrite),
        _ => None,
    }
}

#[derive(Clone)]
pub struct MemoriaProvider {
    pub base_url: String,
    pub issuer: String,
    pub provider_id: String,
    pub web_url: Option<String>,
    // Never exposed by discovery or Debug. Only the explicit UC product policy
    // may select this credential; it does not change scoped login or fallback.
    deployment_key: Option<String>,
    /// Set only in inline-memory mode. Login with Memoria still uses the URLs
    /// above, but no memory operation leaves this process.
    inline: Option<std::sync::Arc<dyn astra_memoria::InlineMemory>>,
}

impl std::fmt::Debug for MemoriaProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemoriaProvider")
            .field("issuer", &self.issuer)
            .field("provider_id", &self.provider_id)
            .finish_non_exhaustive()
    }
}
fn normalize_url(value: &str) -> Result<String, String> {
    let url = reqwest::Url::parse(value).map_err(|_| "Memoria URL must be absolute".to_string())?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err("Memoria URL must be HTTP(S), without credentials, query or fragment".into());
    }
    Ok(url.to_string().trim_end_matches('/').to_string())
}

fn is_loopback_url(value: &str) -> bool {
    let Ok(url) = reqwest::Url::parse(value) else {
        return false;
    };
    let Some(host) = url.host_str() else {
        return false;
    };
    host.eq_ignore_ascii_case("localhost")
        || host
            .trim_matches(['[', ']'])
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
}

impl MemoriaProvider {
    pub fn new(settings: &MemoriaSettings) -> Result<Self, String> {
        let base_url = normalize_url(&settings.base_url)?;
        let issuer = normalize_url(settings.issuer.as_deref().unwrap_or(&base_url))?;
        let web_url = settings.web_url.as_deref().map(normalize_url).transpose()?;
        if let Some(web) = &web_url {
            let url = reqwest::Url::parse(web).map_err(|e| e.to_string())?;
            if url.scheme() != "https" && !is_loopback_url(web) {
                return Err("MEMORIA_WEB_URL requires HTTPS except on loopback".into());
            }
        }
        Ok(Self {
            deployment_key: settings.master_key.clone().filter(|key| !key.is_empty()),
            inline: None,
            provider_id: format!("memoria:{}", sha256_hex(&issuer)),
            base_url,
            issuer,
            web_url,
        })
    }

    pub fn inline_memory(&self) -> Option<&std::sync::Arc<dyn astra_memoria::InlineMemory>> {
        self.inline.as_ref()
    }

    /// Bind one resolved credential to the delivery this deployment selected.
    pub fn transport(&self, credential: MemoriaCredential) -> astra_memoria::MemoriaToolTransport {
        match &self.inline {
            Some(backend) => {
                astra_memoria::MemoriaToolTransport::in_process(credential.owner, backend.clone())
            }
            None => astra_memoria::MemoriaToolTransport {
                base_url: self.base_url.clone(),
                credential: credential.key,
                owner_user_id: credential.owner,
                owner_scoped_master: credential.owner_scoped_master,
                inline: None,
            },
        }
    }

    async fn verify(&self, key: &str) -> Result<VerifiedMemoriaIdentity, AuthHttpError> {
        if key.trim().is_empty() || key.len() > 4096 {
            return Err(error_response(
                StatusCode::BAD_REQUEST,
                "Invalid Memoria connection key",
            ));
        }
        let mut client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(std::time::Duration::from_secs(10));
        // A local development/test endpoint must not be sent through a
        // process-wide HTTP proxy. Keep proxy support for real remote
        // deployments, where the operator may require an egress proxy.
        if is_loopback_url(&self.base_url) {
            client = client.no_proxy();
        }
        let response = client
            .build()
            .map_err(|_| unavailable())?
            .get(format!("{}/auth/whoami", self.base_url))
            .bearer_auth(key)
            .send()
            .await
            .map_err(|_| unavailable())?;
        if matches!(response.status().as_u16(), 401 | 403) {
            return Err(reconnect());
        }
        if !response.status().is_success() {
            return Err(unavailable());
        }
        let value: Value = response.json().await.map_err(|_| unavailable())?;
        let user_id = value["user_id"]
            .as_str()
            .filter(|s| !s.trim().is_empty() && s.len() <= 128)
            .ok_or_else(reconnect)?;
        let key_id = value["key_id"]
            .as_str()
            .filter(|s| !s.is_empty() && s.len() <= 128)
            .ok_or_else(reconnect)?;
        let scopes: Vec<String> =
            serde_json::from_value(value["granted_scopes"].clone()).map_err(|_| reconnect())?;
        let access = memory_access_for_scopes(&scopes).ok_or_else(reconnect)?;
        if value["is_active"] != true
            || value["is_master"] != false
            || value["scope"]["type"] != "personal"
            || value["scope"]["id"] != user_id
            || value["api_version"] != "1"
            || !value["capabilities"].as_array().is_some_and(|c| {
                c.iter().any(|v| v == "api_key_scopes")
                    && c.iter().any(|v| v == "memory_filters_v1")
            })
        {
            return Err(reconnect());
        }
        Ok(VerifiedMemoriaIdentity {
            memoria_user_id: user_id.to_string(),
            key_id: key_id.to_string(),
            memory_access: access,
            granted_scopes: scopes,
            issuer: self.issuer.clone(),
            connection_generation: None,
        })
    }
}
#[derive(Clone, Deserialize, Serialize)]
struct VerifiedMemoriaIdentity {
    memoria_user_id: String,
    key_id: String,
    memory_access: MemoryAccess,
    granted_scopes: Vec<String>,
    issuer: String,
    /// Astra-owned lifecycle nonce, never supplied by the upstream verifier.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    connection_generation: Option<String>,
}
pub struct MemoriaLogin {
    pub tokens: AuthTokenRecord,
    pub memory_access: MemoryAccess,
    pub granted_scopes: Vec<String>,
}
/// Deliberately not Debug/Serialize: plaintext credentials must not be logged.
pub struct MemoriaCredential {
    pub key: String,
    pub owner: String,
    pub generation: String,
    pub access: MemoryAccess,
    pub owner_scoped_master: bool,
    connection_generation: Option<String>,
}

/// Current runtime authority for one Astra account.
///
/// `UnboundLocal` is deliberately narrower than an absent credential: only an
/// active password account with no retained Memoria identity may receive the
/// explicitly enabled self-hosted fallback. Disconnect and account lifecycle
/// changes therefore cannot turn a previously scoped runtime into a new
/// deployment-master grant.
pub enum MemoriaCredentialResolution<T> {
    Scoped(T),
    UnboundLocal,
    Denied,
}

#[derive(PartialEq, Eq)]
pub(super) struct ReauthenticationBinding {
    provider_id: String,
    owner: String,
    generation: String,
    connection_generation: Option<String>,
}

pub(super) fn reauthentication_proof_hash(
    proof: &str,
    binding: Option<&ReauthenticationBinding>,
) -> String {
    match binding {
        Some(binding) => sha256_hex(
            &serde_json::json!([
                proof,
                binding.provider_id,
                binding.owner,
                binding.generation,
                binding.connection_generation
            ])
            .to_string(),
        ),
        None => sha256_hex(proof),
    }
}
#[derive(Clone)]
pub struct MemoriaCredentialResolver {
    pub provider: MemoriaProvider,
    pool: SharedPool,
    encryptor: FernetTokenEncryptor,
    uc_provider: Option<super::uc::UcNativeProvider>,
    external_providers: Vec<super::ExternalAuthProviderConfig>,
    external_client: std::sync::Arc<dyn super::ExternalProviderClient>,
}

// One statement snapshot; never cached or reused as an operation grant.
struct MemoriaAuthoritySnapshot {
    current_token: Option<String>,
    ciphertext: Option<String>,
    metadata: Option<String>,
    local_password: bool,
    retained_binding: bool,
    uc_subject_count: i64,
    uc_subject: Option<String>,
}

impl MemoriaCredentialResolver {
    async fn load_authority_snapshot(
        &self,
        user: &str,
    ) -> Result<Option<MemoriaAuthoritySnapshot>, String> {
        let uc_provider = self
            .uc_provider
            .as_ref()
            .filter(|uc| uc.settings.builtin_memory)
            .map(|uc| format!("uc:{}", uc.settings.issuer));
        // Bind each retained set explicitly: MatrixOne does not always push
        // the outer account predicate through correlated EXISTS joins.
        let row = sqlx::query(
                "SELECT current_token.token_id, current_token.encrypted_value,
                        CAST(current_token.metadata AS CHAR),
                        CAST(u.password_hash <> '' AS SIGNED),
                        CAST((EXISTS (SELECT 1 FROM auth_tokens retained
                              WHERE retained.scope_user_id = u.user_id AND retained.scope_user_id = ?
                                AND retained.type = 'memoria_connection' AND retained.provider = 'memoria')
                          OR EXISTS (SELECT 1 FROM auth_external_identities retained
                              WHERE retained.astra_user_id = u.user_id AND retained.astra_user_id = ?
                                AND retained.provider_id LIKE 'memoria:%')) AS SIGNED),
                        CAST(COALESCE(uc.subject_count, 0) AS SIGNED), uc.subject
                 FROM auth_users u
                 LEFT JOIN auth_tokens current_token
                   ON current_token.token_id = ? AND current_token.scope_user_id = u.user_id
                  AND current_token.type = 'memoria_connection' AND current_token.provider = 'memoria'
                  AND current_token.is_active = 1
                 LEFT JOIN (
                     SELECT astra_user_id, COUNT(*) AS subject_count, MIN(external_subject) AS subject
                     FROM auth_external_identities WHERE astra_user_id = ? AND provider_id = ?
                     GROUP BY astra_user_id
                 ) uc ON uc.astra_user_id = u.user_id
                 WHERE u.user_id = ? AND u.is_active = 1",
            )
            .bind(user).bind(user).bind(self.token_id(user)).bind(user).bind(uc_provider).bind(user)
            .fetch_optional(self.pool.get()).await
            .map_err(|_| "Memoria authority lookup failed".to_string())?;
        row.map(|row| {
            Ok::<_, sqlx::Error>(MemoriaAuthoritySnapshot {
                current_token: row.try_get(0)?,
                ciphertext: row.try_get(1)?,
                metadata: row.try_get(2)?,
                local_password: row.try_get::<i64, _>(3)? != 0,
                retained_binding: row.try_get::<i64, _>(4)? != 0,
                uc_subject_count: row.try_get(5)?,
                uc_subject: row.try_get(6)?,
            })
        })
        .transpose()
        .map_err(|_| "Memoria authority lookup failed".to_string())
    }

    fn scoped_credential(
        &self,
        snapshot: &MemoriaAuthoritySnapshot,
    ) -> Result<Option<MemoriaCredential>, String> {
        // Presence is not inferred from nullable ciphertext: a malformed active
        // binding must error, never silently select deployment authority.
        snapshot
            .current_token
            .as_ref()
            .map(|_| {
                self.decode_credential(snapshot.ciphertext.as_deref(), snapshot.metadata.as_deref())
            })
            .transpose()
    }

    async fn resolve_uc_builtin(
        &self,
        snapshot: &MemoriaAuthoritySnapshot,
    ) -> Result<Option<MemoriaCredentialResolution<MemoriaCredential>>, String> {
        let Some(uc) = self
            .uc_provider
            .as_ref()
            .filter(|uc| uc.settings.builtin_memory)
        else {
            return Ok(None);
        };
        // Retained Memoria identities and disconnected credentials must never
        // turn into a new deployment grant. Email and untrusted request fields
        // are not identity evidence. Resolve only the configured UC issuer.
        let subject = match (snapshot.uc_subject_count, snapshot.uc_subject.as_deref()) {
            (0, _) => return Ok(None),
            (1, Some(subject)) if !subject.is_empty() => subject,
            _ => return Err("UC memory identity is ambiguous".into()),
        };
        Self::uc_builtin_credential(&self.provider, uc, subject, MemoryAccess::ReadWrite)
            .await
            .map(Some)
    }

    async fn uc_builtin_credential(
        memoria: &MemoriaProvider,
        uc: &super::uc::UcNativeProvider,
        subject: &str,
        access: MemoryAccess,
    ) -> Result<MemoriaCredentialResolution<MemoriaCredential>, String> {
        if access == MemoryAccess::None {
            return Ok(MemoriaCredentialResolution::Denied);
        }
        if memoria.web_url.is_some() {
            return Err("UC built-in memory cannot use a Memoria login website".into());
        }
        let key = match (&memoria.inline, &memoria.deployment_key) {
            (Some(_), _) => String::new(),
            (None, Some(key)) => key.clone(),
            (None, None) => return Err("UC built-in memory is not configured".into()),
        };
        if !uc.memory_account_active(subject).await? {
            return Ok(MemoriaCredentialResolution::Denied);
        }
        Ok(MemoriaCredentialResolution::Scoped(MemoriaCredential {
            key,
            owner: uc.memory_owner(subject),
            generation: format!("uc:{}", uc.settings.issuer),
            access,
            owner_scoped_master: true,
            connection_generation: None,
        }))
    }

    pub fn new(
        provider: MemoriaProvider,
        pool: SharedPool,
        encryptor: FernetTokenEncryptor,
    ) -> Self {
        Self {
            provider,
            pool,
            encryptor,
            uc_provider: None,
            external_providers: Vec::new(),
            external_client: super::HttpExternalProviderClient::shared(),
        }
    }
    fn token_id(&self, user: &str) -> String {
        sha256_hex(&format!(
            "memoria-binding\0{}\0{user}",
            self.provider.provider_id
        ))
    }
    fn decode_credential(
        &self,
        ciphertext: Option<&str>,
        metadata: Option<&str>,
    ) -> Result<MemoriaCredential, String> {
        let identity: VerifiedMemoriaIdentity = serde_json::from_str(metadata.unwrap_or(""))
            .map_err(|_| "Invalid Memoria binding metadata".to_string())?;
        if identity.issuer != self.provider.issuer {
            return Err("Memoria binding issuer mismatch".into());
        }
        let key = self
            .encryptor
            .decrypt(ciphertext.ok_or("Missing Memoria credential")?)
            .map_err(|_| "Memoria credential decryption failed".to_string())?;
        Ok(MemoriaCredential {
            key,
            owner: identity.memoria_user_id,
            generation: identity.key_id,
            access: identity.memory_access,
            owner_scoped_master: false,
            connection_generation: identity.connection_generation,
        })
    }
    pub async fn resolve(&self, user: &str) -> Result<Option<MemoriaCredential>, String> {
        let Some(snapshot) = self.load_authority_snapshot(user).await? else {
            return Ok(None);
        };
        self.scoped_credential(&snapshot)
    }

    async fn resolve_moi_builtin(
        memoria: &MemoriaProvider,
        uc: Option<&super::uc::UcNativeProvider>,
        external_providers: &[super::ExternalAuthProviderConfig],
        external_client: &dyn super::ExternalProviderClient,
        subject: &str,
        workspace: &str,
    ) -> Result<MemoriaCredentialResolution<MemoriaCredential>, String> {
        let Some(uc) = uc.filter(|uc| uc.settings.builtin_memory) else {
            return Ok(MemoriaCredentialResolution::Denied);
        };
        if memoria.web_url.is_some() {
            return Err("UC built-in memory cannot use a Memoria login website".into());
        }
        let provider = external_providers
            .iter()
            .find(|p| p.id == "moi")
            .filter(|p| !p.auth_key.is_empty())
            .ok_or("MOI memory identity service is not configured")?;
        let identity = match external_client
            .resolve_memory_identity(provider, workspace, subject)
            .await
        {
            Ok(identity) => identity,
            Err((status, error))
                if status == StatusCode::FORBIDDEN
                    && error.error_code.as_deref() == Some("moi_memory_identity_denied") =>
            {
                return Ok(MemoriaCredentialResolution::Denied);
            }
            Err((status, error)) => {
                // Use only locally allowlisted categories. Provider text, URLs,
                // subjects and credentials must never reach tool errors or logs.
                let kind = match (status, error.error_code.as_deref()) {
                    (StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN, _) => "service_credentials",
                    (_, Some("external_provider_request_timeout")) => "timeout",
                    (_, Some("external_provider_response_invalid")) => "invalid_response",
                    (_, Some("external_provider_request_failed")) => "transport",
                    (StatusCode::SERVICE_UNAVAILABLE | StatusCode::GATEWAY_TIMEOUT, _) => {
                        "unavailable"
                    }
                    _ => "upstream_rejected",
                };
                tracing::warn!(
                    phase = "moi_memory_identity",
                    error_kind = kind,
                    status = status.as_u16(),
                    "memory authority lookup failed"
                );
                return Err(format!("MOI memory identity lookup failed: {kind}"));
            }
        };
        if identity.external_subject != subject
            || identity.provider_scope_id != workspace
            || identity.issuer != uc.settings.issuer
            || identity.uc_subject.is_empty()
            || identity.uc_subject.len() > 128
            || identity.uc_subject.trim() != identity.uc_subject
            || identity.uc_subject.chars().any(char::is_control)
        {
            return Err("MOI memory identity mismatch".into());
        }
        let mut resolution =
            Self::uc_builtin_credential(memoria, uc, &identity.uc_subject, identity.memory_access)
                .await?;
        if let MemoriaCredentialResolution::Scoped(credential) = &mut resolution {
            credential.owner =
                uc.workspace_memory_owner(&provider.id, workspace, &identity.uc_subject);
            credential.generation = format!("moi-workspace:{}", credential.owner);
        }
        Ok(resolution)
    }

    /// Resolve both the current credential and whether an absent credential
    /// represents an active, genuinely local account that is eligible for the
    /// opt-in self-hosted fallback.
    pub async fn resolve_runtime(
        &self,
        user: &str,
    ) -> Result<MemoriaCredentialResolution<MemoriaCredential>, String> {
        self.resolve_runtime_for_session(user, None).await
    }

    /// Authenticate the workspace of a user-token memory proxy call. An
    /// explicit Session must also have a retained proof for that workspace.
    pub async fn resolve_runtime_for_proxy(
        &self,
        principal: &super::AuthPrincipal,
        session_id: Option<&str>,
    ) -> Result<MemoriaCredentialResolution<MemoriaCredential>, String> {
        let user = &principal.user.user_id;
        let Some(subject) = moi_request_subject(user) else {
            return self.resolve_runtime(user).await;
        };
        let super::AuthPrincipalOrigin::ProviderAuthorizedRequest(context) = &principal.origin
        else {
            return Ok(MemoriaCredentialResolution::Denied);
        };
        if context.provider_id != "moi"
            || context.external_subject != subject
            || context.provider_scope_id.is_empty()
        {
            return Ok(MemoriaCredentialResolution::Denied);
        }
        let workspace = &context.provider_scope_id;
        if let Some(session) = session_id {
            let bound = match crate::session_fork_coordinator::retained_provider_session_owner(
                self.pool.get(),
                user,
                session,
                &self.encryptor,
            )
            .await
            {
                Ok(bound) => bound,
                Err(crate::SessionForkCoordinatorError::Forbidden) => {
                    return Ok(MemoriaCredentialResolution::Denied);
                }
                Err(_) => return Err("MOI memory workspace binding cannot be verified".into()),
            };
            if !bound.is_some_and(|scope| {
                scope.provider_id == context.provider_id && scope.provider_scope_id == *workspace
            }) {
                return Ok(MemoriaCredentialResolution::Denied);
            }
        }
        Self::resolve_moi_builtin(
            &self.provider,
            self.uc_provider.as_ref(),
            &self.external_providers,
            self.external_client.as_ref(),
            subject,
            workspace,
        )
        .await
    }

    pub async fn resolve_runtime_for_session(
        &self,
        user: &str,
        session_id: Option<&str>,
    ) -> Result<MemoriaCredentialResolution<MemoriaCredential>, String> {
        // MOI request principals have no local account row. Resolve through the
        // pinned provider's authenticated identity service, never by guessing UC IDs.
        if let Some(subject) = moi_request_subject(user) {
            if self
                .uc_provider
                .as_ref()
                .is_none_or(|uc| !uc.settings.builtin_memory)
            {
                return Ok(MemoriaCredentialResolution::Denied);
            }
            let Some(session) = session_id.filter(|id| !id.is_empty()) else {
                return Ok(MemoriaCredentialResolution::Denied);
            };
            let Some(scope) = crate::session_fork_coordinator::retained_provider_session_owner(
                self.pool.get(),
                user,
                session,
                &self.encryptor,
            )
            .await
            .map_err(|_| "MOI memory workspace binding cannot be verified")?
            else {
                return Ok(MemoriaCredentialResolution::Denied);
            };
            if scope.provider_id != "moi" || scope.provider_scope_id.is_empty() {
                return Ok(MemoriaCredentialResolution::Denied);
            }
            return Self::resolve_moi_builtin(
                &self.provider,
                self.uc_provider.as_ref(),
                &self.external_providers,
                self.external_client.as_ref(),
                subject,
                &scope.provider_scope_id,
            )
            .await;
        }
        let Some(snapshot) = self.load_authority_snapshot(user).await? else {
            return Ok(MemoriaCredentialResolution::Denied);
        };
        if self.provider.inline.is_some() {
            // A Memoria binding grants access to records in Memoria. Here the
            // active Astra account owns its records in Astra's own database.
            if let Some(resolution) = self.resolve_uc_builtin(&snapshot).await? {
                return Ok(resolution);
            }
            return Ok(MemoriaCredentialResolution::Scoped(MemoriaCredential {
                key: String::new(),
                owner: user.to_string(),
                generation: "inline-memory".into(),
                access: MemoryAccess::ReadWrite,
                owner_scoped_master: false,
                connection_generation: None,
            }));
        }
        if let Some(credential) = self.scoped_credential(&snapshot)? {
            return Ok(MemoriaCredentialResolution::Scoped(credential));
        }
        if snapshot.retained_binding {
            return Ok(MemoriaCredentialResolution::Denied);
        }
        if let Some(resolution) = self.resolve_uc_builtin(&snapshot).await? {
            return Ok(resolution);
        }
        Ok(if snapshot.local_password {
            MemoriaCredentialResolution::UnboundLocal
        } else {
            MemoriaCredentialResolution::Denied
        })
    }
}
/// The binding verified outside a transaction. Compare under the account lock
/// before issuing a successor, including disconnect/reconnect with the same key.
pub(super) struct MemoriaRefreshBinding {
    token_id: String,
    ciphertext: String,
    metadata: String,
}

impl MemoriaRefreshBinding {
    pub(super) async fn check(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::MySql>,
        user: &str,
    ) -> Result<bool, AuthHttpError> {
        let current: Option<(String, String)> = sqlx::query_as(
            "SELECT encrypted_value, CAST(metadata AS CHAR) FROM auth_tokens
             WHERE token_id = ? AND scope_user_id = ? AND type = 'memoria_connection'
               AND provider = 'memoria' AND is_active = 1 FOR UPDATE",
        )
        .bind(&self.token_id)
        .bind(user)
        .fetch_optional(&mut **tx)
        .await
        .map_err(internal_error)?;
        Ok(current.as_ref().is_some_and(|(ciphertext, metadata)| {
            ciphertext == &self.ciphertext && metadata == &self.metadata
        }))
    }
}

impl DatabaseAuthService {
    pub(super) async fn reauthentication_binding(
        &self,
        pool: &sqlx::MySqlPool,
        user: &str,
    ) -> Result<Option<ReauthenticationBinding>, AuthHttpError> {
        let Some(owner) = self.memoria_owner(pool, user).await? else {
            return Ok(None);
        };
        let resolver = self.credential_resolver().ok_or_else(reconnect)?;
        let credential = resolver
            .resolve(user)
            .await
            .map_err(|_| unavailable())?
            .ok_or_else(reconnect)?;
        let verified = resolver.provider.verify(&credential.key).await?;
        if verified.memoria_user_id != owner
            || credential.owner != owner
            || verified.key_id != credential.generation
        {
            return Err(reconnect());
        }
        Ok(Some(ReauthenticationBinding {
            provider_id: resolver.provider.provider_id,
            owner,
            generation: credential.generation,
            connection_generation: credential.connection_generation,
        }))
    }

    pub(super) async fn verify_memoria_step_up(
        &self,
        binding: &ReauthenticationBinding,
        proof: &str,
        purpose: super::ReauthenticationPurpose,
    ) -> Result<(), AuthHttpError> {
        if !proof.starts_with("msu_")
            || proof.len() != 68
            || !proof[4..].bytes().all(|b| b.is_ascii_hexdigit())
        {
            return Err(error_response(
                StatusCode::UNAUTHORIZED,
                "Fresh account verification is required",
            ));
        }
        let provider = self.memoria_provider.as_ref().ok_or_else(reconnect)?;
        let web = provider.web_url.as_ref().ok_or_else(|| {
            error_response(
                StatusCode::SERVICE_UNAVAILABLE,
                "Account reauthentication website is not configured",
            )
        })?;
        // Only the composition-time trusted website may attest fresh authentication.
        // A caller cannot supply a verifier URL or a different identity authority.
        let mut client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(std::time::Duration::from_secs(10));
        if is_loopback_url(web) {
            client = client.no_proxy();
        }
        let mut response = client
            .build()
            .map_err(|_| unavailable())?
            .post(format!("{web}/api/auth/astra/reauthentication/consume"))
            .json(&serde_json::json!({"proof":proof,"subject":binding.owner,"key_id":binding.generation,"purpose":purpose}))
            .send().await.map_err(|_| unavailable())?;
        if matches!(response.status().as_u16(), 400 | 401 | 403 | 409) {
            return Err(error_response(
                StatusCode::UNAUTHORIZED,
                "Account verification is invalid, expired or already used",
            ));
        }
        if !response.status().is_success() {
            return Err(unavailable());
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|_| unavailable())? {
            if bytes.len() + chunk.len() > 4096 {
                return Err(unavailable());
            }
            bytes.extend_from_slice(&chunk);
        }
        let value: Value = serde_json::from_slice(&bytes).map_err(|_| unavailable())?;
        let now = chrono::Utc::now().timestamp();
        let authenticated_at = value["authenticated_at"].as_i64().ok_or_else(reconnect)?;
        let expires_at = value["expires_at"].as_i64().ok_or_else(reconnect)?;
        if value["subject"] != binding.owner
            || value["key_id"] != binding.generation
            || value["purpose"] != purpose.as_str()
            || authenticated_at > now + 5
            || now - authenticated_at > 120
            || expires_at <= now
            || expires_at > authenticated_at + 120
        {
            return Err(reconnect());
        }
        Ok(())
    }

    pub fn with_memoria_settings(mut self, settings: &MemoriaSettings) -> Result<Self, String> {
        if self
            .uc_provider
            .as_ref()
            .is_some_and(|p| p.settings.builtin_memory)
            && (settings.web_url.is_some()
                || (!settings.is_inline()
                    && (!settings.is_configured() || settings.base_url.is_empty())))
        {
            return Err("UC built-in memory requires MEMORIA_BASE_URL and MEMORIA_MASTER_KEY, without MEMORIA_WEB_URL".into());
        }
        self.authentication_cache = std::sync::Arc::default();
        let mut provider = MemoriaProvider::new(settings)?;
        if settings.is_inline() {
            let pool = self
                .pool
                .clone()
                .ok_or("Inline memory requires the Astra database pool")?;
            provider.inline = Some(std::sync::Arc::new(crate::inline_memory::SqlMemory::new(
                pool,
            )));
        }
        self.memoria_provider = Some(provider);
        Ok(self)
    }
    pub fn with_memoria_base_url(self, base_url: String) -> Self {
        self.with_memoria_settings(&MemoriaSettings {
            base_url,
            ..Default::default()
        })
        .expect("valid Memoria URL")
    }
    pub(super) fn credential_resolver(&self) -> Option<MemoriaCredentialResolver> {
        let mut resolver = MemoriaCredentialResolver::new(
            self.memoria_provider.clone()?,
            self.pool.clone()?,
            self.encryptor.as_ref()?.clone(),
        );
        resolver.uc_provider = self.uc_provider.clone();
        resolver.external_providers = self.ext_providers.clone();
        resolver.external_client = self.external_client.clone();
        Some(resolver)
    }
    pub(super) async fn memoria_owner(
        &self,
        executor: impl sqlx::Executor<'_, Database = sqlx::MySql>,
        user: &str,
    ) -> Result<Option<String>, AuthHttpError> {
        let current_provider_id = self
            .memoria_provider
            .as_ref()
            .map(|provider| provider.provider_id.as_str())
            .unwrap_or("");
        let identity: Option<(String, String)> = sqlx::query_as(
            "SELECT provider_id, external_subject
             FROM auth_external_identities FORCE INDEX (idx_external_identity_user)
             WHERE astra_user_id = ? AND provider_id LIKE 'memoria:%'
             ORDER BY CASE WHEN provider_id = ? THEN 0 ELSE 1 END,
                      updated_at DESC, provider_id ASC
             LIMIT 1",
        )
        .bind(user)
        .bind(current_provider_id)
        .fetch_optional(executor)
        .await
        .map_err(internal_error)?;
        self.validate_memoria_identity(identity)
    }

    pub(super) fn validate_memoria_identity(
        &self,
        identity: Option<(String, String)>,
    ) -> Result<Option<String>, AuthHttpError> {
        if let Some((provider, subject)) = identity {
            if self
                .memoria_provider
                .as_ref()
                .is_none_or(|p| p.provider_id != provider)
            {
                return Err(reconnect());
            }
            return Ok(Some(subject));
        }
        Ok(None)
    }
    pub(super) async fn revalidate_memoria_connection(
        &self,
        _pool: &sqlx::MySqlPool,
        user: &str,
        owner: &str,
    ) -> Result<MemoriaRefreshBinding, AuthHttpError> {
        let resolver = self.credential_resolver().ok_or_else(unavailable)?;
        for _ in 0..3 {
            let snapshot = resolver
                .load_authority_snapshot(user)
                .await
                .map_err(|_| unavailable())?
                .ok_or_else(reconnect)?;
            let credential = resolver
                .scoped_credential(&snapshot)
                .map_err(|_| unavailable())?
                .ok_or_else(reconnect)?;
            let verified = resolver
                .provider
                .verify(&credential.key)
                .await
                .and_then(|identity| {
                    if identity.memoria_user_id == owner && identity.key_id == credential.generation
                    {
                        Ok(())
                    } else {
                        Err(reconnect())
                    }
                });
            if let Err(error) = verified {
                if error.0 == StatusCode::UNAUTHORIZED {
                    let current = resolver
                        .load_authority_snapshot(user)
                        .await
                        .map_err(|_| unavailable())?;
                    if current.is_some_and(|current| {
                        current.current_token != snapshot.current_token
                            || current.ciphertext != snapshot.ciphertext
                            || current.metadata != snapshot.metadata
                    }) {
                        continue;
                    }
                }
                return Err(error);
            }
            return Ok(MemoriaRefreshBinding {
                token_id: resolver.token_id(user),
                ciphertext: snapshot.ciphertext.ok_or_else(reconnect)?,
                metadata: snapshot.metadata.ok_or_else(reconnect)?,
            });
        }
        Err(unavailable())
    }
    pub(super) async fn memoria_login(&self, key: &str) -> Result<MemoriaLogin, AuthHttpError> {
        let resolver = self.credential_resolver().ok_or_else(unavailable)?;
        let identity = resolver.provider.verify(key).await?;
        let ciphertext = resolver.encryptor.encrypt(key).map_err(internal_error)?;
        let pool = self.get_pool().await.map_err(internal_error)?;
        // Retry aborted identity insert / serialization transactions, never only
        // the credential phase. No durable session exists on a failed attempt.
        for attempt in 0..3 {
            match self
                .persist_memoria_login(&pool, &resolver, &identity, &ciphertext, key)
                .await
            {
                Ok(tokens) => {
                    return Ok(MemoriaLogin {
                        tokens,
                        memory_access: identity.memory_access,
                        granted_scopes: identity.granted_scopes,
                    });
                }
                Err(error) if attempt < 2 && error.0 == StatusCode::INTERNAL_SERVER_ERROR => {
                    continue;
                }
                Err(error) => return Err(error),
            }
        }
        unreachable!()
    }
    async fn persist_memoria_login(
        &self,
        pool: &sqlx::MySqlPool,
        resolver: &MemoriaCredentialResolver,
        identity: &VerifiedMemoriaIdentity,
        ciphertext: &str,
        key: &str,
    ) -> Result<AuthTokenRecord, AuthHttpError> {
        // Initial upstream verification already succeeded. Clear observations
        // around the transaction, including uncertain commit/cancellation.
        let _invalidation = self.authentication_cache.mutation();
        let mut tx = pool.begin().await.map_err(internal_error)?;
        let user = self
            .resolve_verified_provider_identity(
                &mut tx,
                &resolver.provider.provider_id,
                &identity.memoria_user_id,
            )
            .await?;
        // Reject credentials revoked while waiting on a concurrent link/unlink.
        let fresh = resolver.provider.verify(key).await?;
        if fresh.memoria_user_id != identity.memoria_user_id
            || fresh.key_id != identity.key_id
            || fresh.memory_access != identity.memory_access
        {
            return Err(reconnect());
        }
        // The canonical account lock serializes login with disconnect. Preserve
        // the lifecycle only for an uninterrupted binding to the same key.
        // Upstream key IDs can be reused after disconnect; this nonce cannot.
        let previous: Option<String> = sqlx::query_scalar("SELECT CAST(metadata AS CHAR) FROM auth_tokens WHERE token_id = ? AND type = 'memoria_connection' AND provider = 'memoria' AND scope_user_id = ? AND is_active = 1")
            .bind(resolver.token_id(&user.user_id)).bind(&user.user_id)
            .fetch_optional(&mut *tx).await.map_err(internal_error)?;
        let previous =
            previous.and_then(|value| serde_json::from_str::<VerifiedMemoriaIdentity>(&value).ok());
        let mut stored_identity = identity.clone();
        stored_identity.connection_generation = Some(
            previous
                .filter(|old| {
                    old.issuer == identity.issuer
                        && old.memoria_user_id == identity.memoria_user_id
                        && old.key_id == identity.key_id
                })
                .and_then(|old| old.connection_generation)
                .unwrap_or_else(|| uuid::Uuid::new_v4().to_string()),
        );
        sqlx::query("DELETE FROM auth_tokens WHERE type = 'memoria_connection' AND provider = 'memoria' AND scope_user_id = ?")
            .bind(&user.user_id).execute(&mut *tx).await.map_err(internal_error)?;
        sqlx::query("INSERT INTO auth_tokens (token_id,type,provider,encrypted_value,is_active,scope_user_id,metadata) VALUES (?, 'memoria_connection', 'memoria', ?, 1, ?, ?)")
            .bind(resolver.token_id(&user.user_id)).bind(ciphertext).bind(&user.user_id)
            .bind(serde_json::to_string(&stored_identity).map_err(internal_error)?).execute(&mut *tx).await.map_err(internal_error)?;
        let session = uuid::Uuid::new_v4().to_string();
        let origin = format!("verified:{}", resolver.provider.provider_id);
        let access_token = self
            .create_access_token(&user.user_id, &user.username, &session, &origin)
            .map_err(internal_error)?;
        let refresh_token = self
            .create_refresh_token(&user.user_id, &session, &origin)
            .map_err(internal_error)?;
        sqlx::query("INSERT INTO auth_refresh_tokens (session_id,user_id,token_hash,expires_at,is_revoked) VALUES (?, ?, ?, ?, 0)")
            .bind(&session).bind(&user.user_id).bind(sha256_hex(&refresh_token))
            .bind(self.refresh_token_expires_at_string(chrono::Utc::now())).execute(&mut *tx).await.map_err(internal_error)?;
        tx.commit().await.map_err(internal_error)?;
        Ok(AuthTokenRecord {
            user_id: user.user_id,
            access_token,
            refresh_token,
            token_type: "bearer".into(),
            expires_in: self
                .access_token_expires_in_seconds()
                .min(ACCESS_TTL_SECONDS),
        })
    }
    pub(super) async fn memoria_disconnect(&self, user: &str) -> Result<(), AuthHttpError> {
        let pool = self.get_pool().await.map_err(internal_error)?;
        let mut tx = pool.begin().await.map_err(internal_error)?;
        sqlx::query("SELECT user_id FROM auth_users WHERE user_id = ? FOR UPDATE")
            .bind(user)
            .fetch_one(&mut *tx)
            .await
            .map_err(internal_error)?;
        sqlx::query("DELETE FROM auth_tokens WHERE type = 'memoria_connection' AND provider = 'memoria' AND scope_user_id = ?")
            .bind(user).execute(&mut *tx).await.map_err(internal_error)?;
        sqlx::query("UPDATE auth_refresh_tokens SET is_revoked = 1, expires_at = LEAST(expires_at, UTC_TIMESTAMP(6)), browser_handle_hash = NULL, browser_ciphertext = NULL WHERE user_id = ?")
            .bind(user)
            .execute(&mut *tx)
            .await
            .map_err(internal_error)?;
        sqlx::query("DELETE FROM auth_reauthentication_proofs WHERE user_id = ?")
            .bind(user)
            .execute(&mut *tx)
            .await
            .map_err(internal_error)?;
        tx.commit().await.map_err(internal_error)?;
        Ok(())
    }
}
fn reconnect() -> AuthHttpError {
    error_response(
        StatusCode::UNAUTHORIZED,
        "Memoria connection expired or revoked; sign in again",
    )
}
fn unavailable() -> AuthHttpError {
    error_response(
        StatusCode::SERVICE_UNAVAILABLE,
        "Memoria identity verification is unavailable; retry later",
    )
}

#[cfg(test)]
async fn verify_connection(
    base_url: &str,
    key: &str,
    owner: &str,
    key_id: &str,
) -> Result<(), AuthHttpError> {
    let provider = MemoriaProvider::new(&MemoriaSettings {
        mode: Default::default(),
        base_url: base_url.into(),
        master_key: None,
        self_hosted_master_access: false,
        issuer: None,
        web_url: None,
    })
    .unwrap();
    let identity = provider.verify(key).await?;
    if identity.memoria_user_id != owner || identity.key_id != key_id {
        return Err(reconnect());
    }
    Ok(())
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn consent_remediation_preserves_sign_in_and_memory_sharing_separation() {
        for write in [false, true] {
            let message = MemoryAccess::None.denial_message(write).unwrap();
            assert!(message.contains("Memory sharing with Astra is disabled"));
            assert!(message.contains("Memory sharing settings"));
            assert!(!message.contains("/login"));
            assert!(!message.contains("MEMORIA_MASTER_KEY"));
            assert!(MemoryAccess::ReadWrite.denial_message(write).is_none());
        }
        assert!(MemoryAccess::ReadOnly.denial_message(false).is_none());
        let message = MemoryAccess::ReadOnly.denial_message(true).unwrap();
        assert!(message.contains("read-only"));
        assert!(message.contains("requires read/write access"));
    }
    #[test]
    fn step_up_proof_hash_binds_issuer_subject_and_generation_without_ambiguous_fields() {
        let binding = ReauthenticationBinding {
            provider_id: "memoria:one".into(),
            owner: "owner".into(),
            generation: "key".into(),
            connection_generation: Some("lifecycle-1".into()),
        };
        let expected = reauthentication_proof_hash("rp_test", Some(&binding));
        for other in [
            ReauthenticationBinding {
                provider_id: "memoria:two".into(),
                owner: "owner".into(),
                generation: "key".into(),
                connection_generation: Some("lifecycle-1".into()),
            },
            ReauthenticationBinding {
                provider_id: "memoria:one".into(),
                owner: "other".into(),
                generation: "key".into(),
                connection_generation: Some("lifecycle-1".into()),
            },
            ReauthenticationBinding {
                provider_id: "memoria:one".into(),
                owner: "owner".into(),
                generation: "rotated".into(),
                connection_generation: Some("lifecycle-1".into()),
            },
            ReauthenticationBinding {
                provider_id: "memoria:one".into(),
                owner: "owner".into(),
                generation: "key".into(),
                connection_generation: Some("lifecycle-2".into()),
            },
            ReauthenticationBinding {
                provider_id: "memoria:one".into(),
                owner: "owner".into(),
                generation: "key".into(),
                connection_generation: None,
            },
        ] {
            assert_ne!(
                expected,
                reauthentication_proof_hash("rp_test", Some(&other))
            );
        }
        assert_ne!(expected, reauthentication_proof_hash("rp_test", None));
        let left = ReauthenticationBinding {
            provider_id: "p".into(),
            owner: "x\0y".into(),
            generation: "z".into(),
            connection_generation: None,
        };
        let right = ReauthenticationBinding {
            provider_id: "p".into(),
            owner: "x".into(),
            generation: "y\0z".into(),
            connection_generation: None,
        };
        assert_ne!(
            reauthentication_proof_hash("rp_test", Some(&left)),
            reauthentication_proof_hash("rp_test", Some(&right))
        );
    }
    use axum::{Json, Router, routing::get};
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    use std::time::{Duration, Instant};

    async fn wait_for_fixture(url: &str) {
        let client = reqwest::Client::builder()
            .no_proxy()
            .build()
            .expect("fixture HTTP client");
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            if client
                .get(format!("{url}/auth/whoami"))
                .send()
                .await
                .is_ok()
            {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "local Memoria HTTP fixture did not become ready"
            );
            tokio::task::yield_now().await;
        }
    }

    #[tokio::test]
    async fn refresh_identity_rechecks_revocation_owner_and_outages() {
        let revoked = Arc::new(AtomicBool::new(false));
        let flag = revoked.clone();
        let app = Router::new().route("/auth/whoami", get(move || {
            let flag = flag.clone();
            async move {
                (if flag.load(Ordering::SeqCst) { StatusCode::UNAUTHORIZED } else { StatusCode::OK }, Json(serde_json::json!({
                    "user_id":"owner", "key_id":"key", "is_active":true, "is_master":false,
                    "scope":{"type":"personal","id":"owner"}, "api_version":"1",
                    "capabilities":["api_key_scopes","memory_filters_v1"], "granted_scopes":["identity:read"]
                })))
            }
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        wait_for_fixture(&url).await;
        let verified = verify_connection(&url, "secret", "owner", "key").await;
        assert!(
            verified.is_ok(),
            "fixture verification failed: {verified:?}"
        );
        assert_eq!(
            verify_connection(&url, "secret", "other-owner", "key")
                .await
                .unwrap_err()
                .0,
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            verify_connection(&url, "secret", "owner", "other-key")
                .await
                .unwrap_err()
                .0,
            StatusCode::UNAUTHORIZED
        );
        revoked.store(true, Ordering::SeqCst);
        assert_eq!(
            verify_connection(&url, "secret", "owner", "key")
                .await
                .unwrap_err()
                .0,
            StatusCode::UNAUTHORIZED
        );
        task.abort();
        let error = verify_connection(&url, "secret", "owner", "key")
            .await
            .unwrap_err();
        assert_eq!(error.0, StatusCode::SERVICE_UNAVAILABLE);
        assert!(!error.1.detail.contains("secret"));
    }
}

#[cfg(test)]
mod provider_contract_tests {
    use super::*;
    fn settings(base: &str, web: Option<&str>) -> MemoriaSettings {
        MemoriaSettings {
            mode: Default::default(),
            base_url: base.into(),
            master_key: None,
            self_hosted_master_access: false,
            issuer: None,
            web_url: web.map(str::to_string),
        }
    }
    #[test]
    fn provider_identity_is_canonical_and_namespaced() {
        let a = MemoriaProvider::new(&settings("https://A.example:443/", None)).unwrap();
        let same = MemoriaProvider::new(&settings("https://a.example", None)).unwrap();
        let other = MemoriaProvider::new(&settings("https://b.example", None)).unwrap();
        assert_eq!(a.provider_id, same.provider_id);
        assert_ne!(a.provider_id, other.provider_id);
        assert!(a.web_url.is_none());
    }
    #[test]
    fn web_login_rejects_plaintext_remote_and_ambiguous_urls() {
        for bad in [
            "http://cloud.example",
            "https://user:pass@cloud.example",
            "https://cloud.example/?x=1",
            "file:///tmp/login",
        ] {
            assert!(
                MemoriaProvider::new(&settings("http://memoria:8100", Some(bad))).is_err(),
                "{bad}"
            );
        }
        for good in [
            "https://thememoria.ai",
            "http://localhost",
            "http://127.0.0.1:3000",
            "http://[::1]:3000",
        ] {
            assert!(
                MemoriaProvider::new(&settings("http://memoria:8100", Some(good))).is_ok(),
                "{good}"
            );
        }
    }
    #[test]
    fn scoped_access_is_typed_and_fail_closed() {
        assert!(!MemoryAccess::None.allows(false));
        assert!(!MemoryAccess::None.allows(true));
        assert!(MemoryAccess::ReadOnly.allows(false));
        assert!(!MemoryAccess::ReadOnly.allows(true));
        assert!(!MemoryAccess::WriteOnly.allows(false));
        assert!(MemoryAccess::WriteOnly.allows(true));
        assert!(MemoryAccess::ReadWrite.allows(true));
        for scopes in [
            vec![],
            vec!["identity:read", "keys:manage"],
            vec!["identity:read", "memory:write"],
        ] {
            assert!(
                memory_access_for_scopes(
                    &scopes.into_iter().map(str::to_string).collect::<Vec<_>>()
                )
                .is_none()
            );
        }
    }
}

// Only server-generated MOI request namespaces enter the product-owned UC path.
// The trusted provider still resolves and echoes the complete external subject.
fn moi_request_subject(user: &str) -> Option<&str> {
    ["provider_authorized:moi:", "external_authorized:moi:"]
        .iter()
        .find_map(|prefix| user.strip_prefix(prefix))
        .filter(|subject| {
            !subject.is_empty()
                && subject.len() <= 128
                && subject.trim() == *subject
                && !subject.chars().any(char::is_control)
        })
}

#[cfg(test)]
mod moi_memory_tests {
    use super::*;
    use axum::{
        Json, Router,
        extract::Path,
        http::HeaderMap,
        routing::{get, post},
    };
    use std::sync::{
        Arc,
        atomic::{AtomicBool, AtomicU8, Ordering},
    };

    #[test]
    fn only_moi_request_namespaces_select_builtin_identity() {
        for id in [
            "provider_authorized:moi:iam-1",
            "external_authorized:moi:iam-1",
        ] {
            assert_eq!(moi_request_subject(id), Some("iam-1"));
        }
        for id in [
            "local-user",
            "provider_authorized:other:iam-1",
            "external_authorized:moi:",
            "provider_authorized:moi: iam-1",
        ] {
            assert_eq!(moi_request_subject(id), None);
        }
    }

    #[tokio::test]
    async fn moi_memory_identity_http_contract() {
        let mode = Arc::new(AtomicU8::new(0));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let issuer = format!("{origin}/realm");
        let callback_mode = mode.clone();
        let callback_issuer = issuer.clone();
        let status_mode = mode.clone();
        let status_called = Arc::new(AtomicBool::new(false));
        let status_observed = status_called.clone();
        let app = Router::new()
            .route("/callback", post(move |headers: HeaderMap, Json(body): Json<Value>| {
                let mode = callback_mode.load(Ordering::SeqCst);
                let issuer = callback_issuer.clone();
                async move {
                    if mode == 21 { tokio::time::sleep(std::time::Duration::from_secs(3)).await; }
                    assert_eq!(headers["authorization"], "Bearer test-callback-key");
                    assert_eq!(body, serde_json::json!({"action":"resolve_memory_identity", "provider_id":"moi", "provider_scope_id":"ws-1", "external_subject":"iam-1"}));
                    let status = match mode {
                        4 => StatusCode::SERVICE_UNAVAILABLE,
                        6 | 7 => StatusCode::FORBIDDEN,
                        8 => StatusCode::UNAUTHORIZED,
                        _ => StatusCode::OK,
                    };
                    let mut body = match mode {
                        6 | 10 => serde_json::json!({"error":{"code":"moi_memory_identity_denied","message":"identity access denied"}}),
                        7 => serde_json::json!({"code":403,"message":"unclassified upstream rejection"}),
                        8 => serde_json::json!({"code":401,"message":"invalid service credential"}),
                        9 => serde_json::json!({"code":0,"data":null}),
                        _ => serde_json::json!({"code":0,"data":{
                            "provider_scope_id": if mode == 22 { "ws-other" } else { "ws-1" },
                            "memory_access": match mode { 17 => "read_only", 18 => "none", 19 => "invalid", 24 => "write_only", _ => "read_write" },
                            "external_subject": if mode == 3 { "another-user" } else { "iam-1" },
                            "issuer": match mode {
                                2 => "https://wrong.example/realm".to_string(),
                                11 => format!("{issuer}/"),
                                _ => issuer,
                            },
                            "uc_subject": match mode {
                                12 => String::new(),
                                13 => " uc-1".to_string(),
                                14 => "uc-1\n".to_string(),
                                15 => "u".repeat(129),
                                16 => "uc-2".to_string(),
                                _ => "uc-1".to_string(),
                            }
                        }}),
                    };
                    if mode == 23 { body["data"].as_object_mut().unwrap().remove("provider_scope_id"); }
                    if mode == 20 {
                        body["data"].as_object_mut().unwrap().remove("memory_access");
                    }
                    (status, Json(body))
                }
            }))
            .route("/realm/protocol/openid-connect/token", post(|| async {
                Json(serde_json::json!({"access_token":"test-uc-service", "expires_in":300, "token_type":"Bearer"}))
            }))
            .route("/api/v1/uc/internal/users/{subject}/status", get(move |Path(subject): Path<String>, headers: HeaderMap| {
                let mode = status_mode.load(Ordering::SeqCst);
                status_observed.store(true, Ordering::SeqCst);
                async move {
                    assert_eq!(headers["authorization"], "Bearer test-uc-service");
                    (if mode == 5 {StatusCode::SERVICE_UNAVAILABLE} else {StatusCode::OK}, Json(serde_json::json!({"code":"OK","data":{
                        "uc_sub":subject, "status": if mode == 1 {"disabled"} else {"active"}
                    }})))
                }
            }));
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let mut uc =
            super::super::uc::UcNativeProvider::new(astra_core::config::UcNativeSettings {
                genesis_catalog_timeouts: Default::default(),
                genesis_usage_signing_key: None,
                issuer,
                adapter_url: origin.clone(),
                moi_api_url: origin.clone(),
                genesis_url: origin.clone(),
                client_secret: "test-uc-secret".into(),
                builtin_memory: true,
            })
            .unwrap();
        let memoria = MemoriaProvider::new(&MemoriaSettings {
            mode: Default::default(),
            base_url: "https://memory.example.test".into(),
            master_key: Some("test-deployment-key".into()),
            self_hosted_master_access: false,
            issuer: None,
            web_url: None,
        })
        .unwrap();
        let client = super::super::HttpExternalProviderClient::default();
        let providers = vec![super::super::ExternalAuthProviderConfig {
            id: "moi".into(),
            display_name: "MOI".into(),
            external_auth_endpoint: format!("{origin}/callback"),
            auth_key: "test-callback-key".into(),
        }];
        for id in [
            "provider_authorized:moi:iam-1",
            "external_authorized:moi:iam-1",
        ] {
            let resolved = MemoriaCredentialResolver::resolve_moi_builtin(
                &memoria,
                Some(&uc),
                &providers,
                &client,
                moi_request_subject(id).unwrap(),
                "ws-1",
            )
            .await
            .unwrap();
            let MemoriaCredentialResolution::Scoped(credential) = resolved else {
                panic!("expected scoped credential")
            };
            assert_eq!(
                credential.owner,
                uc.workspace_memory_owner("moi", "ws-1", "uc-1")
            );
            assert_eq!(credential.access, MemoryAccess::ReadWrite);
            assert!(credential.owner_scoped_master);
        }
        mode.store(16, Ordering::SeqCst);
        let MemoriaCredentialResolution::Scoped(other) =
            MemoriaCredentialResolver::resolve_moi_builtin(
                &memoria,
                Some(&uc),
                &providers,
                &client,
                "iam-1",
                "ws-1",
            )
            .await
            .unwrap()
        else {
            panic!("expected scoped credential for the changed UC mapping")
        };
        assert_eq!(
            other.owner,
            uc.workspace_memory_owner("moi", "ws-1", "uc-2")
        );
        assert_ne!(
            other.owner,
            uc.workspace_memory_owner("moi", "ws-1", "uc-1")
        );
        mode.store(17, Ordering::SeqCst);
        let MemoriaCredentialResolution::Scoped(read_only) =
            MemoriaCredentialResolver::resolve_moi_builtin(
                &memoria,
                Some(&uc),
                &providers,
                &client,
                "iam-1",
                "ws-1",
            )
            .await
            .unwrap()
        else {
            panic!("expected an explicit read-only grant")
        };
        assert_eq!(read_only.access, MemoryAccess::ReadOnly);
        assert_eq!(
            read_only.owner,
            uc.workspace_memory_owner("moi", "ws-1", "uc-1")
        );
        mode.store(24, Ordering::SeqCst);
        let MemoriaCredentialResolution::Scoped(write_only) =
            MemoriaCredentialResolver::resolve_moi_builtin(
                &memoria,
                Some(&uc),
                &providers,
                &client,
                "iam-1",
                "ws-1",
            )
            .await
            .unwrap()
        else {
            panic!("expected explicit write-only access")
        };
        assert!(!write_only.access.allows(false));
        assert!(write_only.access.allows(true));
        assert_eq!(write_only.owner, read_only.owner);
        mode.store(18, Ordering::SeqCst);
        status_called.store(false, Ordering::SeqCst);
        assert!(matches!(
            MemoriaCredentialResolver::resolve_moi_builtin(
                &memoria,
                Some(&uc),
                &providers,
                &client,
                "iam-1",
                "ws-1",
            )
            .await
            .unwrap(),
            MemoriaCredentialResolution::Denied
        ));
        assert!(!status_called.load(Ordering::SeqCst));
        mode.store(1, Ordering::SeqCst);
        assert!(matches!(
            MemoriaCredentialResolver::resolve_moi_builtin(
                &memoria,
                Some(&uc),
                &providers,
                &client,
                "iam-1",
                "ws-1",
            )
            .await
            .unwrap(),
            MemoriaCredentialResolution::Denied
        ));
        // The MOI identity owner explicitly denies unknown/inactive accounts.
        // A service-auth failure or an unclassified 403 is not that contract.
        mode.store(6, Ordering::SeqCst);
        status_called.store(false, Ordering::SeqCst);
        assert!(matches!(
            MemoriaCredentialResolver::resolve_moi_builtin(
                &memoria,
                Some(&uc),
                &providers,
                &client,
                "iam-1",
                "ws-1",
            )
            .await
            .unwrap(),
            MemoriaCredentialResolution::Denied
        ));
        assert!(
            !status_called.load(Ordering::SeqCst),
            "explicit MOI denial must stop before UC access"
        );
        for invalid in [2, 3, 4, 5, 7, 8, 9, 10, 11, 12, 13, 14, 15, 19, 20, 22, 23] {
            mode.store(invalid, Ordering::SeqCst);
            status_called.store(false, Ordering::SeqCst);
            assert!(
                MemoriaCredentialResolver::resolve_moi_builtin(
                    &memoria,
                    Some(&uc),
                    &providers,
                    &client,
                    "iam-1",
                    "ws-1",
                )
                .await
                .is_err(),
                "invalid callback/status mode {invalid} must fail closed"
            );
            if invalid != 5 {
                assert!(
                    !status_called.load(Ordering::SeqCst),
                    "invalid identity mode {invalid} must stop before UC access"
                );
            }
        }
        for (mode_value, category) in [
            (8, "service_credentials"),
            (4, "unavailable"),
            (9, "invalid_response"),
            (20, "invalid_response"),
            (21, "timeout"),
        ] {
            mode.store(mode_value, Ordering::SeqCst);
            let error = MemoriaCredentialResolver::resolve_moi_builtin(
                &memoria,
                Some(&uc),
                &providers,
                &client,
                "iam-1",
                "ws-1",
            )
            .await
            .err()
            .expect("authority failure");
            assert_eq!(
                error,
                format!("MOI memory identity lookup failed: {category}")
            );
            assert!(!error.contains(&origin));
            assert!(!error.contains("test-callback-key"));
        }
        let closed = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let closed_endpoint = format!("http://{}/callback", closed.local_addr().unwrap());
        drop(closed);
        let mut unavailable_providers = providers.clone();
        unavailable_providers[0].external_auth_endpoint = closed_endpoint;
        let error = MemoriaCredentialResolver::resolve_moi_builtin(
            &memoria,
            Some(&uc),
            &unavailable_providers,
            &client,
            "iam-1",
            "ws-1",
        )
        .await
        .err()
        .expect("closed endpoint must not grant access");
        assert_eq!(error, "MOI memory identity lookup failed: transport");
        assert!(
            MemoriaCredentialResolver::resolve_moi_builtin(
                &memoria,
                Some(&uc),
                &[],
                &client,
                "iam-1",
                "ws-1",
            )
            .await
            .is_err(),
            "missing MOI provider configuration must not grant fallback access"
        );
        assert!(matches!(
            MemoriaCredentialResolver::resolve_moi_builtin(
                &memoria, None, &providers, &client, "iam-1", "ws-1",
            )
            .await
            .unwrap(),
            MemoriaCredentialResolution::Denied
        ));
        uc.settings.builtin_memory = false;
        assert!(matches!(
            MemoriaCredentialResolver::resolve_moi_builtin(
                &memoria,
                Some(&uc),
                &[],
                &client,
                "iam-1",
                "ws-1",
            )
            .await
            .unwrap(),
            MemoriaCredentialResolution::Denied
        ));
        server.abort();
    }
}
