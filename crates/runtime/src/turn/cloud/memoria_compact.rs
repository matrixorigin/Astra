//! Memoria-based message compaction.
//!
//! Retrieves typed current-session memory for the context pipeline and may
//! prepare a semantic summary for canonical acceptance by the loop owner.
//!
//! Decide history reduction independently of optional context. A completed
//! reduction can request working notes, bounded by the final prompt budget.

use serde_json::{Value, json};

use super::compaction::{
    CompactBoundary, CompactResult, CompactTrigger, compact_tiered_impl, prepare_retained_summary,
    summary_spill_count,
};
use crate::prompts::{CompactConfig, CompactionTier};
use astra_turn_core::cloud::compact_prompt::REQUIRED_SUMMARY_HEADINGS;
use astra_turn_core::cloud::history_summary::{history_summary_message, history_summary_text};
use astra_turn_core::cloud_summary::SummaryLlmClient;

/// Bind the configured provider to the authenticated owner and Session.
/// A failed binding must never fall back to another account.
pub(crate) fn bind_session_memory(
    provider: &std::sync::Arc<dyn astra_memoria::MemoriaPort>,
    user_id: &str,
    session_id: &str,
) -> Option<std::sync::Arc<dyn astra_memoria::MemoriaPort>> {
    provider.bind_session(user_id, session_id).map_err(|error| {
        tracing::warn!(user_id, session_id, error = %error, "memory provider scope binding failed");
    }).ok()
}

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

/// Automatic reads share a process limit. Explicit memory operations stay
/// independent. A busy service must not build a queue of pending hints.
pub(crate) static OPTIONAL_MEMORY_READS: tokio::sync::Semaphore =
    tokio::sync::Semaphore::const_new(16);
pub(crate) const OPTIONAL_MEMORY_TIMEOUT: std::time::Duration =
    std::time::Duration::from_millis(250);

/// Configuration for Memoria-based compaction.
#[derive(Debug, Clone)]
pub struct MemoriaCompactConfig {
    /// Minimum tokens before attempting Memoria retrieval.
    pub min_tokens_for_retrieval: usize,
    /// Maximum memories to retrieve for context.
    pub max_memories: usize,
    /// Maximum size of optional working notes before final prompt budgeting.
    pub max_memory_tokens: usize,
}

impl Default for MemoriaCompactConfig {
    fn default() -> Self {
        Self {
            min_tokens_for_retrieval: 5_000,
            max_memories: 10,
            max_memory_tokens: 4_000,
        }
    }
}

/// Parameters for a single compaction invocation.
#[derive(Debug, Clone)]
pub struct MemoriaCompactParams {
    /// Input tokens available to history before adding optional context.
    pub budget_tokens: usize,
    /// Compaction tier (affects aggressiveness).
    pub tier: CompactionTier,
    /// Number of recent turns to preserve.
    pub keep_recent_turns: usize,
    /// Measured system and tool schema cost for retrieval eligibility.
    pub fixed_tokens: usize,
}

impl Default for MemoriaCompactParams {
    fn default() -> Self {
        Self {
            budget_tokens: 0,
            tier: CompactionTier::Normal,
            keep_recent_turns: 0,
            fixed_tokens: 0,
        }
    }
}

pub use astra_memoria::{
    MemoriaMemory, MemoriaOperationError, MemoriaPort, MemoriaToolTransport, MemoryScope,
    confirmed_memory_id, validate_attested_strict_recall_payload, validate_strict_memories,
};

// ---------------------------------------------------------------------------
// HTTP Client Implementation
// ---------------------------------------------------------------------------

/// HTTP-based Memoria client.
#[derive(Clone)]
pub struct HttpMemoriaPort {
    base_url: String,
    api_key: String,
    http: reqwest::Client,
    owner_user_id: Option<String>,
    owner_binding_required: bool,
    owner_scoped_master: bool,
}

impl HttpMemoriaPort {
    async fn list_scoped_typed(
        &self,
        session_id: &str,
        top_k: usize,
        memory_types: &[&str],
    ) -> Result<Vec<MemoriaMemory>, astra_memoria::MemoriaOperationError> {
        let user_id = self.owner_user_id.as_deref().ok_or_else(|| {
            "typed Memoria retrieve requires an authenticated owner binding".to_string()
        })?;
        let scope = astra_memoria::MemoryScope::new(user_id, session_id)?;
        if top_k == 0 {
            return Ok(Vec::new());
        }
        let url = format!("{}/v1/memories", self.base_url.trim_end_matches('/'));
        let requested_types: Vec<Option<&str>> = if memory_types.is_empty() {
            vec![None]
        } else {
            memory_types.iter().copied().map(Some).collect()
        };
        let mut memories = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for memory_type in requested_types {
            let mut cursor: Option<String> = None;
            loop {
                let remaining = top_k - memories.len();
                if remaining == 0 {
                    return Ok(memories);
                }
                let limit = remaining.min(500).to_string();
                let mut query = vec![
                    ("session_id", scope.session_id.as_str()),
                    ("limit", limit.as_str()),
                ];
                if let Some(memory_type) = memory_type {
                    query.push(("memory_type", memory_type));
                }
                if let Some(cursor) = cursor.as_deref() {
                    query.push(("cursor", cursor));
                }
                let resp = self
                    .request(reqwest::Method::GET, &url)?
                    .query(&query)
                    .send()
                    .await
                    .map_err(|e| format!("Memoria typed list failed: {e}"))?;
                if resp.status() != reqwest::StatusCode::OK {
                    return Err(self.status_error("typed list", resp.status()).into());
                }
                let data: Value = resp
                    .json()
                    .await
                    .map_err(|e| format!("Memoria typed list parse failed: {e}"))?;
                let page = parse_retrieved_memories(&data, Some(&scope))?;
                if page.len() > remaining.min(500) {
                    return Err("Memoria typed list exceeded its requested page limit".into());
                }
                let next = match data.get("next_cursor") {
                    Some(Value::Null) => None,
                    None => None,
                    Some(Value::String(next))
                        if astra_memoria::valid_next_cursor(
                            next,
                            cursor.as_deref(),
                            page.last().map(|memory| memory.memory_id.as_str()),
                        ) =>
                    {
                        Some(next.clone())
                    }
                    _ => {
                        return Err(
                            "Memoria typed list has invalid or missing pagination evidence".into(),
                        );
                    }
                };
                for memory in page {
                    if memory_type.is_some_and(|expected| memory.memory_type != expected) {
                        return Err(
                            "memory_scope_violation: typed list returned an invalid memory_type"
                                .into(),
                        );
                    }
                    // Every cursor is the last ID of its page, so this also
                    // catches longer cursor cycles without a second set.
                    if !seen.insert(memory.memory_id.clone()) {
                        return Err("Memoria typed list repeated a memory across pages".into());
                    }
                    memories.push(memory);
                }
                let Some(next) = next else { break };
                cursor = Some(next);
            }
        }
        Ok(memories)
    }

    pub(crate) fn from_transport(transport: MemoriaToolTransport) -> Self {
        let mut client = Self::new(transport.base_url, transport.credential)
            .with_owner_user_id(transport.owner_user_id);
        client.owner_scoped_master = transport.owner_scoped_master;
        client
    }

    pub fn new(base_url: String, api_key: String) -> Self {
        Self {
            base_url,
            api_key,
            http: astra_core::net::build_internal_http_client(
                reqwest::Client::builder()
                    .redirect(reqwest::redirect::Policy::none())
                    .connect_timeout(std::time::Duration::from_secs(10))
                    .timeout(std::time::Duration::from_secs(60)),
                "memoria compact client",
            ),
            owner_user_id: None,
            owner_binding_required: false,
            owner_scoped_master: false,
        }
    }

    fn new_master(base_url: String, master_key: String) -> Self {
        Self {
            owner_binding_required: true,
            owner_scoped_master: true,
            ..Self::new(base_url, master_key)
        }
    }

    /// Bind this transport to the authenticated owner that created the
    /// runtime. Strict session operations fail closed when no owner is bound.
    pub fn with_owner_user_id(mut self, user_id: impl Into<String>) -> Self {
        self.owner_user_id = Some(user_id.into());
        self
    }

    /// Create from environment variables.
    pub fn from_env() -> Option<Self> {
        let mem = astra_core::MemoriaSettings::from_env();
        Some(Self::new_master(mem.base_url, mem.master_key?))
    }

    /// Build an owner-neutral self-hosted transport from explicit deployment
    /// settings. The returned port still requires `bind_owner` before use.
    pub fn self_hosted(base_url: String, master_key: String) -> Self {
        Self::new_master(base_url, master_key)
    }

    fn request(
        &self,
        method: reqwest::Method,
        url: &str,
    ) -> Result<reqwest::RequestBuilder, String> {
        let bound_owner = self
            .owner_user_id
            .as_deref()
            .map(|owner| astra_memoria::MemoryScope::new(owner, "transport-owner"))
            .transpose()?
            .map(|scope| scope.user_id);
        let owner = bound_owner.as_deref();
        if self.owner_binding_required && owner.is_none() {
            return Err(
                "Memoria master-key data request requires an authenticated owner binding".into(),
            );
        }
        let authorization_scheme = if self.owner_scoped_master {
            "Memoria-Owner"
        } else {
            "Bearer"
        };
        let request = self
            .http
            .request(method, url)
            .header(
                "Authorization",
                format!("{authorization_scheme} {}", self.api_key),
            )
            .header("X-Memoria-Tool", "astra");
        Ok(match owner {
            Some(owner) => request.header("X-User-Id", owner),
            None => request,
        })
    }

    fn status_error(&self, operation: &str, status: reqwest::StatusCode) -> String {
        if self.owner_scoped_master && status == reqwest::StatusCode::UNAUTHORIZED {
            return format!(
                "Memoria {operation} HTTP {status}: owner-scoped authentication failed; verify MEMORIA_MASTER_KEY and upgrade Memoria to a version that supports the Memoria-Owner authorization scheme"
            );
        }
        format!("Memoria {operation} HTTP {status}")
    }

    pub async fn health_check(&self) -> Result<(), String> {
        let url = format!("{}/v1/health/analyze", self.base_url.trim_end_matches('/'));
        let response = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            self.http
                .get(url)
                .header("Authorization", format!("Bearer {}", self.api_key))
                .send(),
        )
        .await
        .map_err(|_| "Memoria health check timed out after 5s".to_string())?
        .map_err(|error| format!("Memoria health check request failed: {error}"))?;

        if response.status().is_success() {
            return Ok(());
        }

        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        Err(format!(
            "Memoria health check failed: status={status}, body={body}"
        ))
    }
}

/// Resolves the current user's scoped Memoria credential for every operation.
/// This makes revocation and access-mode changes effective without restarting
/// an Astra runtime and prevents the server master key from becoming an
/// implicit end-user consent path.
pub(crate) enum MemoriaAuthoritySelection<T> {
    Scoped(T),
    SelfHosted,
    Disabled,
}

/// The user's persisted binding is authoritative whenever it exists. The
/// deployment master requires an explicitly eligible active local account;
/// revoked or inactive authority cannot become fallback authority.
pub(crate) fn select_memoria_authority<T>(
    resolution: astra_services::auth::memoria::MemoriaCredentialResolution<T>,
    self_hosted_fallback_enabled: bool,
) -> MemoriaAuthoritySelection<T> {
    use astra_services::auth::memoria::MemoriaCredentialResolution;
    match resolution {
        MemoriaCredentialResolution::Scoped(scoped) => MemoriaAuthoritySelection::Scoped(scoped),
        MemoriaCredentialResolution::UnboundLocal if self_hosted_fallback_enabled => {
            MemoriaAuthoritySelection::SelfHosted
        }
        MemoriaCredentialResolution::UnboundLocal | MemoriaCredentialResolution::Denied => {
            MemoriaAuthoritySelection::Disabled
        }
    }
}

#[derive(Clone)]
pub struct UserScopedMemoriaPort {
    resolver: astra_services::auth::memoria::MemoriaCredentialResolver,
    owner_user_id: Option<String>,
    session_id: Option<String>,
    self_hosted_fallback: Option<SelfHostedMemoriaFallback>,
}

#[derive(Clone)]
struct SelfHostedMemoriaFallback {
    base_url: String,
    master_key: String,
}

impl UserScopedMemoriaPort {
    pub fn new(
        resolver: astra_services::auth::memoria::MemoriaCredentialResolver,
        owner_user_id: String,
    ) -> Self {
        Self {
            resolver,
            owner_user_id: Some(owner_user_id),
            session_id: None,
            self_hosted_fallback: None,
        }
    }
    pub fn template(resolver: astra_services::auth::memoria::MemoriaCredentialResolver) -> Self {
        Self {
            resolver,
            owner_user_id: None,
            session_id: None,
            self_hosted_fallback: None,
        }
    }

    pub fn with_session(mut self, session_id: impl Into<String>) -> Self {
        self.session_id = Some(session_id.into());
        self
    }

    /// Allow owner-scoped master access only when authentication explicitly
    /// reports an eligible active local account with no binding.
    pub fn with_self_hosted_fallback(mut self, base_url: String, master_key: String) -> Self {
        self.self_hosted_fallback = Some(SelfHostedMemoriaFallback {
            base_url,
            master_key,
        });
        self
    }

    fn owner_user_id(&self) -> Result<&str, String> {
        self.owner_user_id
            .as_deref()
            .ok_or_else(|| "Memoria requires an authenticated owner".into())
    }
    // Resolve fresh authority without constructing an HTTP client. Transport
    // consumers such as the observer own their request-specific client policy.
    async fn transport(&self, write: bool) -> Result<MemoriaToolTransport, MemoriaOperationError> {
        self.transport_for_operations(&[write]).await
    }

    // Compound operations check independent grants against one fresh identity
    // and workspace resolution. No grant or transport is cached between calls.
    pub(crate) async fn transport_for_operations(
        &self,
        operations: &[bool],
    ) -> Result<MemoriaToolTransport, MemoriaOperationError> {
        let owner_user_id = self
            .owner_user_id()
            .map_err(MemoriaOperationError::AuthorityUnavailable)?;
        match select_memoria_authority(
            self.resolver
                .resolve_runtime_for_session(owner_user_id, self.session_id.as_deref())
                .await
                .map_err(MemoriaOperationError::AuthorityUnavailable)?,
            self.self_hosted_fallback.is_some(),
        ) {
            MemoriaAuthoritySelection::Scoped(credential) => {
                for &write in operations {
                    if let Some(message) = credential
                        .access
                        .runtime_denial_message(write, credential.owner_scoped_master)
                    {
                        return Err(MemoriaOperationError::Disabled(message.into()));
                    }
                }
                Ok(MemoriaToolTransport {
                    base_url: self.resolver.provider.base_url.clone(),
                    credential: credential.key,
                    owner_user_id: credential.owner,
                    owner_scoped_master: credential.owner_scoped_master,
                })
            }
            MemoriaAuthoritySelection::SelfHosted => {
                let fallback = self
                    .self_hosted_fallback
                    .as_ref()
                    .expect("selection requires a configured fallback");
                Ok(MemoriaToolTransport {
                    base_url: fallback.base_url.clone(),
                    credential: fallback.master_key.clone(),
                    owner_user_id: owner_user_id.to_string(),
                    owner_scoped_master: true,
                })
            }
            MemoriaAuthoritySelection::Disabled => Err(MemoriaOperationError::Disabled(
                "memory access is not enabled".into(),
            )),
        }
    }

    async fn read_client(&self) -> Result<HttpMemoriaPort, MemoriaOperationError> {
        Ok(HttpMemoriaPort::from_transport(
            self.transport(false).await?,
        ))
    }
}

#[async_trait::async_trait]
impl MemoriaPort for UserScopedMemoriaPort {
    fn bind_owner(&self, user_id: &str) -> Result<std::sync::Arc<dyn MemoriaPort>, String> {
        if self
            .owner_user_id
            .as_deref()
            .is_some_and(|owner| owner != user_id)
        {
            return Err("memory_scope_violation: requested owner differs from bound owner".into());
        }
        let mut bound = self.clone();
        bound.owner_user_id = Some(user_id.to_string());
        Ok(std::sync::Arc::new(bound))
    }

    fn bind_session(
        &self,
        user_id: &str,
        session_id: &str,
    ) -> Result<std::sync::Arc<dyn MemoriaPort>, String> {
        astra_memoria::MemoryScope::new(user_id, session_id)?;
        if self
            .owner_user_id
            .as_deref()
            .is_some_and(|owner| owner != user_id)
        {
            return Err("memory_scope_violation: requested owner differs from bound owner".into());
        }
        if self
            .session_id
            .as_deref()
            .is_some_and(|bound| bound != session_id)
        {
            return Err(
                "memory_scope_violation: requested Session differs from bound Session".into(),
            );
        }
        let mut bound = self.clone();
        bound.owner_user_id = Some(user_id.to_string());
        bound.session_id = Some(session_id.to_string());
        Ok(std::sync::Arc::new(bound))
    }

    async fn resolve_tool_transport(
        &self,
        write: bool,
    ) -> Result<Option<MemoriaToolTransport>, String> {
        let transport = self
            .transport(write)
            .await
            .map_err(|error| error.to_string())?;
        Ok(Some(transport))
    }

    async fn resolve_read_write_transport(&self) -> Result<Option<MemoriaToolTransport>, String> {
        self.transport_for_operations(&[false, true])
            .await
            .map(Some)
            .map_err(|error| error.to_string())
    }

    async fn retrieve_ext(
        &self,
        query: &str,
        session_id: Option<&str>,
        top_k: usize,
        filter_session: bool,
    ) -> Result<Vec<MemoriaMemory>, astra_memoria::MemoriaOperationError> {
        self.read_client()
            .await?
            .retrieve_ext(query, session_id, top_k, filter_session)
            .await
    }

    async fn retrieve_scoped_typed(
        &self,
        query: &str,
        session_id: &str,
        top_k: usize,
        memory_types: &[&str],
    ) -> Result<Vec<MemoriaMemory>, astra_memoria::MemoriaOperationError> {
        self.read_client()
            .await?
            .retrieve_scoped_typed(query, session_id, top_k, memory_types)
            .await
    }
}

fn parse_retrieved_memories(
    data: &Value,
    scope: Option<&astra_memoria::MemoryScope>,
) -> Result<Vec<MemoriaMemory>, String> {
    let entries = match scope {
        Some(scope) => astra_memoria::validate_strict_recall_payload(data, scope)?,
        None => astra_memoria::strict_recall_entries(data)?,
    };
    astra_memoria::validate_memory_rows(entries)?;
    let memories = entries
        .iter()
        .enumerate()
        .map(|(index, value)| {
            serde_json::from_value::<MemoriaMemory>(value.clone())
                .map_err(|error| format!("invalid Memoria retrieve item {index}: {error}"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    if let Some(scope) = scope {
        astra_memoria::validate_strict_memories(&memories, scope)?;
    }
    Ok(memories)
}

#[async_trait::async_trait]
impl MemoriaPort for HttpMemoriaPort {
    fn bind_owner(&self, user_id: &str) -> Result<std::sync::Arc<dyn MemoriaPort>, String> {
        let scope = astra_memoria::MemoryScope::new(user_id, "owner-binding-validation")?;
        if self
            .owner_user_id
            .as_deref()
            .is_some_and(|bound| bound != scope.user_id)
        {
            return Err("memory_scope_violation: requested owner differs from bound owner".into());
        }
        Ok(std::sync::Arc::new(
            self.clone().with_owner_user_id(scope.user_id),
        ))
    }

    async fn resolve_tool_transport(
        &self,
        _write: bool,
    ) -> Result<Option<MemoriaToolTransport>, String> {
        let owner_user_id = self
            .owner_user_id
            .as_deref()
            .ok_or("Memoria tool transport requires an authenticated owner binding")?;
        let scope = astra_memoria::MemoryScope::new(owner_user_id, "tool-transport")?;
        Ok(Some(MemoriaToolTransport {
            base_url: self.base_url.clone(),
            credential: self.api_key.clone(),
            owner_user_id: scope.user_id,
            owner_scoped_master: self.owner_scoped_master,
        }))
    }

    async fn retrieve_ext(
        &self,
        query: &str,
        session_id: Option<&str>,
        top_k: usize,
        filter_session: bool,
    ) -> Result<Vec<MemoriaMemory>, astra_memoria::MemoriaOperationError> {
        let url = format!(
            "{}/v1/memories/retrieve",
            self.base_url.trim_end_matches('/')
        );
        let mut body = json!({
            "query": query,
            "top_k": top_k,
        });
        let strict_scope = if filter_session {
            let sid = session_id.ok_or_else(|| {
                "strict Memoria retrieve requires a non-empty session_id".to_string()
            })?;
            let user_id = self.owner_user_id.as_deref().ok_or_else(|| {
                "strict Memoria retrieve requires an authenticated owner binding".to_string()
            })?;
            Some(astra_memoria::MemoryScope::new(user_id, sid)?)
        } else {
            None
        };
        if let Some(sid) = session_id {
            body["session_id"] = json!(sid);
            if filter_session {
                // Map to v1's session_scope primitive instead of the
                // legacy `filter_session` flag (Memoria never honored it).
                body["session_scope"] = json!("only");
            }
        }
        let resp = self
            .request(reqwest::Method::POST, &url)?
            .json(&body)
            .send()
            .await
            .map_err(|e| format!("Memoria retrieve failed: {e}"))?;

        if resp.status() != reqwest::StatusCode::OK {
            return Err(self.status_error("retrieve", resp.status()).into());
        }

        let data: Value = resp
            .json()
            .await
            .map_err(|e| format!("Memoria retrieve parse failed: {e}"))?;

        parse_retrieved_memories(&data, strict_scope.as_ref()).map_err(Into::into)
    }

    async fn retrieve_scoped_typed(
        &self,
        _query: &str,
        session_id: &str,
        top_k: usize,
        memory_types: &[&str],
    ) -> Result<Vec<MemoriaMemory>, astra_memoria::MemoriaOperationError> {
        self.list_scoped_typed(session_id, top_k, memory_types)
            .await
    }
}

// ---------------------------------------------------------------------------
// Compaction Logic
// ---------------------------------------------------------------------------

/// Preserve model-saved session working memories as bounded, attributed context.
pub(in crate::turn) fn build_retrieved_working_memory_entries(
    memories: &[MemoriaMemory],
    max_tokens: usize,
    more_may_exist: bool,
) -> Vec<astra_turn_core::context_sources::MemoryEntry> {
    use astra_turn_core::context_sources::MemoryEntry;

    if max_tokens == 0 {
        return Vec::new();
    }

    const GUIDANCE: &str = "It may be incomplete or stale; the latest user request and live tool results take precedence.\n";
    let mut candidates = Vec::new();
    let mut seen_ids = std::collections::HashSet::new();
    let mut seen_content = std::collections::HashSet::new();
    let mut omitted = more_may_exist;
    for memory in memories.iter().filter(|m| m.memory_type == "working") {
        let id = memory.memory_id.as_str();
        let content = memory.content.trim();
        if !astra_tools::memoria::safe_memory_context_id(id)
            || content.is_empty()
            || astra_tools::memoria::contains_sensitive_memory_content(content)
        {
            omitted = true;
            continue;
        }
        if !seen_ids.insert(id) || !seen_content.insert(content) {
            continue;
        }
        let score = memory
            .retrieval_score
            .filter(|s| s.is_finite())
            .unwrap_or_default();
        let evidence = format!(
            "Current-session working-memory evidence{}. {GUIDANCE}{content}",
            memory.freshness_suffix()
        );
        let body_start = evidence.len() - content.len();
        let cost = crate::prompts::estimate_str_tokens(&evidence);
        let mut entry = MemoryEntry::scored(evidence, score)
            .with_memory_identity(id, "working")
            .with_source(MemoryEntry::COMPACTION_WORKING)
            .with_token_estimate(u32::try_from(cost).unwrap_or(u32::MAX));
        entry.preview_range = body_start..entry.content.len();
        candidates.push(entry);
    }
    if !omitted && retrieved_memory_tokens(&candidates) <= max_tokens {
        return candidates;
    }

    // Prefer whole notes. Only spend the remaining budget on a prefix if
    // even the smallest note cannot fit alongside the omission notice.
    let notice = MemoryEntry::inventory_notice();
    let mut remaining = max_tokens.saturating_sub(notice.token_estimate as usize);
    let mut entries = Vec::new();
    candidates.sort_by(|a, b| b.relevance_score.total_cmp(&a.relevance_score));
    let mut fallback = None;
    for entry in candidates {
        let cost = entry.token_estimate as usize;
        if cost <= remaining {
            remaining -= cost;
            entries.push(entry);
        } else if entries.is_empty() && fallback.is_none() {
            fallback = Some(entry);
        }
    }
    if entries.is_empty()
        && let Some(entry) = fallback
    {
        use astra_core::model_wire::token_estimate::{estimate_str_tokens, prefix_within_tokens};
        let prefix = prefix_within_tokens(
            &entry.content,
            remaining.saturating_sub(estimate_str_tokens("…")),
        );
        if prefix.len() > entry.preview_range.start {
            let text = format!("{prefix}…");
            let cost = estimate_str_tokens(&text);
            let mut clipped = MemoryEntry::scored(text, entry.relevance_score)
                .with_source(MemoryEntry::COMPACTION_WORKING)
                .with_token_estimate(u32::try_from(cost).unwrap_or(u32::MAX));
            clipped.memory_id = entry.memory_id;
            clipped.memory_type = entry.memory_type;
            clipped.preview_range = entry.preview_range.start..prefix.len();
            entries.push(clipped);
        }
    }
    if notice.token_estimate as usize <= max_tokens {
        entries.push(notice);
    }
    entries
}

// ---------------------------------------------------------------------------
/// Default retrieve query when the conversation yields no usable signals.
const MEMORIA_RETRIEVE_QUERY_FALLBACK: &str = "current session state and open work";

/// Collapse whitespace for a compact retrieval query string.
fn collapse_whitespace(s: &str) -> String {
    s.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Truncate by Unicode scalar count (not bytes) so we never split a codepoint.
fn truncate_chars_prefix(s: &str, max_chars: usize) -> String {
    let n = s.chars().count();
    if n <= max_chars {
        s.to_string()
    } else {
        s.chars().take(max_chars).collect()
    }
}

/// Build a Memoria semantic-retrieval query from recent user text and tool activity.
///
/// [`compact_with_memoria`] uses this so retrieval is biased toward the current task
/// instead of a fixed generic phrase. Session scoping still comes from `session_id`
/// on the HTTP request.
#[must_use]
pub fn memoria_compact_retrieve_query(messages: &[Value]) -> String {
    const MAX_USER_CHARS: usize = 400;
    const MAX_TOOL_NAMES: usize = 12;
    const LOOKBACK_MESSAGES: usize = 48;

    if messages.is_empty() {
        return MEMORIA_RETRIEVE_QUERY_FALLBACK.to_string();
    }

    let start = messages.len().saturating_sub(LOOKBACK_MESSAGES);
    let window = &messages[start..];

    let mut tool_names: Vec<String> = Vec::new();
    let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();
    for m in window.iter().rev() {
        if m.get("role").and_then(Value::as_str) != Some("assistant") {
            continue;
        }
        let Some(arr) = m.get("tool_calls").and_then(Value::as_array) else {
            continue;
        };
        for tc in arr {
            let name = tc
                .get("function")
                .and_then(|f| f.get("name"))
                .and_then(Value::as_str)
                .unwrap_or("");
            if name.is_empty() {
                continue;
            }
            if seen.insert(name.to_string()) {
                tool_names.push(name.to_string());
            }
            if tool_names.len() >= MAX_TOOL_NAMES {
                break;
            }
        }
        if tool_names.len() >= MAX_TOOL_NAMES {
            break;
        }
    }
    tool_names.reverse();

    let mut parts: Vec<String> = Vec::new();
    parts.push("current session memory".to_string());
    let user_focus = astra_turn_core::view::extract_latest_user_query(window);
    let user_focus = user_focus.trim();
    if !user_focus.is_empty() {
        let focus = collapse_whitespace(&truncate_chars_prefix(user_focus, MAX_USER_CHARS));
        parts.push(format!("current user task: {focus}"));
    }
    if !tool_names.is_empty() {
        parts.push(format!("recent tools: {}", tool_names.join(", ")));
    }

    if parts.len() == 1 {
        return MEMORIA_RETRIEVE_QUERY_FALLBACK.to_string();
    }
    parts.join(". ") + "."
}

/// Reserve history space with the same estimator as the surrounding messages.
/// This reservation is separate from selection within the memory section.
pub(crate) fn retrieved_memory_tokens(
    entries: &[astra_turn_core::context_sources::MemoryEntry],
) -> usize {
    entries
        .iter()
        .map(|entry| entry.token_estimate as usize)
        .fold(0, usize::saturating_add)
}

/// Compact messages using Memoria for session context.
/// Retrieval eligibility never gates mechanical reduction or summary generation.
pub async fn compact_with_memoria(
    messages: &[Value],
    session_id: Option<&str>,
    config: &MemoriaCompactConfig,
    params: &MemoriaCompactParams,
    client: Option<&dyn MemoriaPort>,
    compact_config: Option<&CompactConfig>,
    summary_client: Option<&dyn SummaryLlmClient>,
) -> CompactResult {
    let mut result = compact_history(messages, params, compact_config, summary_client).await;
    // A pressure tier can stay high for many tool rounds without any history
    // loss. It must not start a query or cause a summary to make room for notes.
    let (Some(_), Some(port), Some(session)) = (&result.boundary, client, session_id) else {
        return result;
    };
    if config.max_memories == 0
        || config.max_memory_tokens == 0
        || (params.fixed_tokens < config.min_tokens_for_retrieval
            && crate::prompts::estimate_message_batch_tokens(messages)
                < config.min_tokens_for_retrieval - params.fixed_tokens)
    {
        return result;
    }
    let Ok(_permit) = OPTIONAL_MEMORY_READS.try_acquire() else {
        tracing::debug!(target: "astra::memory", "skipping working notes at capacity");
        return result;
    };
    let query = memoria_compact_retrieve_query(messages);
    let read = port.retrieve_scoped_typed(&query, session, config.max_memories, &["working"]);
    use astra_turn_types::MemoryRetrievalOutcome;
    result.memory_lookup.outcome = match tokio::time::timeout(OPTIONAL_MEMORY_TIMEOUT, read).await {
        Ok(Ok(memories)) => {
            result.retrieved_memory_entries = build_retrieved_working_memory_entries(
                &memories,
                config.max_memory_tokens,
                memories.len() >= config.max_memories,
            );
            let count = result
                .retrieved_memory_entries
                .iter()
                .filter(|e| e.memory_id.is_some())
                .count();
            result.memory_lookup.available = count;
            if count < result.retrieved_memory_entries.len() || (count == 0 && !memories.is_empty())
            {
                MemoryRetrievalOutcome::Partial
            } else {
                MemoryRetrievalOutcome::Complete
            }
        }
        Ok(Err(_)) => {
            tracing::debug!(target: "astra::memory", "working notes unavailable after compaction");
            MemoryRetrievalOutcome::Unavailable
        }
        Err(_) => {
            tracing::debug!(target: "astra::memory", "working note check timed out after compaction");
            MemoryRetrievalOutcome::Unavailable
        }
    };
    result
}

fn summary_can_reduce_context(
    history: &[Value],
    reply_keep: &[bool],
    count: usize,
    history_tokens: usize,
) -> bool {
    let removable_tokens: usize = history
        .iter()
        .zip(reply_keep)
        .take(count)
        .filter(|(_, keep)| !**keep)
        .map(|(message, _)| {
            crate::prompts::estimate_message_batch_tokens(std::slice::from_ref(message))
        })
        .sum();
    removable_tokens.saturating_mul(10) >= history_tokens
}

async fn compact_history(
    messages: &[Value],
    params: &MemoriaCompactParams,
    compact_config: Option<&CompactConfig>,
    summary_client: Option<&dyn SummaryLlmClient>,
) -> CompactResult {
    let budget_tokens = params.budget_tokens;
    let mut result = compact_tiered_impl(messages, budget_tokens, params.tier, None);
    // Each stage must improve the previous one. Use the reduced history for
    // inference and installation so a recent duplicate cannot regain its body.
    let history = &result.messages;
    let (Some(cfg), Some(summary_client)) = (compact_config, summary_client) else {
        return result;
    };
    if !cfg.should_summarize(params.tier)
        || cfg.summary_token_budget < crate::prompts::estimate_str_tokens(REQUIRED_SUMMARY_HEADINGS)
    {
        return result;
    }
    let history_tokens = crate::prompts::estimate_message_batch_tokens(history);
    if history_tokens <= budget_tokens {
        return result;
    }
    let count = summary_spill_count(history, params.keep_recent_turns.saturating_mul(2), |_| {
        crate::prompts::estimate_message_batch_tokens(&[history_summary_message(
            REQUIRED_SUMMARY_HEADINGS.into(),
        )])
    });
    if count > 0
        && let Some(reply_keep) = crate::turn::cloud::compaction::summary_keep_mask(
            history,
            count,
            crate::turn::cloud::compaction::SummaryCoverage::Semantic,
        )
        && summary_can_reduce_context(history, &reply_keep, count, history_tokens)
        && let Ok((public_history, opening)) =
            crate::turn::llm::model_origin::compaction_input(history, &reply_keep)
        && let Some(summary) =
            astra_turn_core::cloud_summary::generate_compact_summary_with_opening(
                &public_history,
                opening,
                summary_client,
            )
            .await
        && crate::prompts::estimate_str_tokens(&summary) <= cfg.summary_token_budget
        && let Some((candidate, _)) = prepare_retained_summary(
            history,
            &reply_keep,
            astra_turn_core::cloud::answered_history::PreparedSummary::semantic(
                history,
                &reply_keep,
                history_summary_message(summary.clone()),
            ),
            0,
            budget_tokens as u64,
            None,
            None,
        )
    {
        result.boundary = Some(
            CompactBoundary::new(CompactTrigger::Auto, params.tier)
                .with_pre_metrics(0, messages.len())
                .with_post_count(candidate.messages.len()),
        );
        // The request owner delivers the summary exactly once, in canonical
        // history when accepted or in the request preamble otherwise.
        result.history_summary = candidate
            .messages
            .iter()
            .find_map(history_summary_text)
            .map(str::to_owned);
        result.messages = candidate.messages;
        result
            .messages
            .retain(|message| history_summary_text(message).is_none());
    }

    result
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
pub(crate) fn duplicate_tool_history(repeats: usize) -> Vec<Value> {
    let mut history = vec![json!({"role":"user","content":"Inspect the same file"})];
    for index in 0..2 {
        let id = format!("duplicate-{index}");
        history.push(json!({"role":"assistant","tool_calls":[{
            "id":id,"type":"function","function":{"name":"read_file","arguments":"{}"}
        }]}));
        history.push(
            json!({"role":"tool","tool_call_id":id,"content":"same evidence ".repeat(repeats)}),
        );
    }
    history
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn self_hosted_tool_transport_requires_and_preserves_owner_binding() {
        let template =
            HttpMemoriaPort::self_hosted("http://memoria.local".into(), "master-key".into());
        assert!(template.resolve_tool_transport(false).await.is_err());

        let bound = template.bind_owner("astra-owner").unwrap();
        assert!(bound.bind_session("another-owner", "session").is_err());
        let transport = bound.resolve_tool_transport(true).await.unwrap().unwrap();
        assert_eq!(transport.base_url, "http://memoria.local");
        assert_eq!(transport.owner_user_id, "astra-owner");
        assert_eq!(transport.credential, "master-key");
        assert!(transport.owner_scoped_master);
        assert_eq!(transport.authorization_header(), "Memoria-Owner master-key");
    }

    #[test]
    fn scoped_binding_always_wins_over_self_hosted_fallback() {
        use astra_services::auth::memoria::MemoriaCredentialResolution;
        assert!(matches!(
            select_memoria_authority(MemoriaCredentialResolution::Scoped("scoped-owner"), true),
            MemoriaAuthoritySelection::Scoped("scoped-owner")
        ));
        assert!(matches!(
            select_memoria_authority::<&str>(MemoriaCredentialResolution::UnboundLocal, true),
            MemoriaAuthoritySelection::SelfHosted
        ));
        assert!(matches!(
            select_memoria_authority::<&str>(MemoriaCredentialResolution::UnboundLocal, false),
            MemoriaAuthoritySelection::Disabled
        ));
        assert!(matches!(
            select_memoria_authority::<&str>(MemoriaCredentialResolution::Denied, true),
            MemoriaAuthoritySelection::Disabled
        ));
    }

    #[test]
    fn owner_scoped_unauthorized_error_explains_backend_compatibility() {
        let self_hosted =
            HttpMemoriaPort::self_hosted("http://memoria.local".into(), "master-key".into());
        let error = self_hosted.status_error("retrieve", reqwest::StatusCode::UNAUTHORIZED);
        assert!(error.contains("verify MEMORIA_MASTER_KEY"));
        assert!(error.contains("supports the Memoria-Owner authorization scheme"));

        let scoped = HttpMemoriaPort::new("http://memoria.local".into(), "scoped-key".into());
        assert_eq!(
            scoped.status_error("retrieve", reqwest::StatusCode::UNAUTHORIZED),
            "Memoria retrieve HTTP 401 Unauthorized"
        );
    }

    #[test]
    fn retrieve_never_turns_incomplete_evidence_into_a_partial_or_empty_result() {
        let row = json!({"memory_id":"a","content":"first","memory_type":"working"});
        for data in [
            json!({"skipped":true,"memories":[]}),
            json!([row, {"memory_id":"b","content":"missing type"}]),
            json!([row, {"memory_id":"a","content":"second","memory_type":"working"}]),
        ] {
            assert!(parse_retrieved_memories(&data, None).is_err());
        }
    }

    #[test]
    fn strict_retrieved_memories_reject_every_unproven_or_malformed_item() {
        let scope = astra_memoria::MemoryScope::new("user-1", "session-1").unwrap();
        for data in [
            json!({"memories": [{
                "memory_id": "foreign",
                "content": "must not surface",
                "memory_type": "working",
                "user_id": "user-2",
                "session_id": "session-1"
            }]}),
            json!({"memories": [{
                "memory_id": "malformed",
                "content": "must not surface",
                "user_id": "user-1",
                "session_id": "session-1"
            }]}),
            json!({"results": {"invalid": "collection"}}),
        ] {
            let error = parse_retrieved_memories(&data, Some(&scope))
                .expect_err("strict retrieve must fail as one atomic response");
            assert!(!error.contains("must not surface"));
        }
    }

    struct MockMemoriaPort {
        memories: Mutex<Vec<MemoriaMemory>>,
        admissions: std::sync::atomic::AtomicUsize,
        read_error: Option<MemoriaOperationError>,
        stalled: bool,
    }

    impl MockMemoriaPort {
        fn new(memories: Vec<MemoriaMemory>) -> Self {
            Self {
                memories: Mutex::new(memories),
                admissions: std::sync::atomic::AtomicUsize::new(0),
                read_error: None,
                stalled: false,
            }
        }
    }

    #[async_trait::async_trait]
    impl MemoriaPort for MockMemoriaPort {
        async fn retrieve_ext(
            &self,
            _query: &str,
            _session_id: Option<&str>,
            _top_k: usize,
            _filter_session: bool,
        ) -> Result<Vec<MemoriaMemory>, astra_memoria::MemoriaOperationError> {
            self.admissions
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if self.stalled {
                return std::future::pending().await;
            }
            if let Some(error) = &self.read_error {
                return Err(error.clone());
            }
            Ok(self.memories.lock().unwrap().clone())
        }
    }

    fn user(content: &str) -> Value {
        json!({"role": "user", "content": content})
    }

    fn assistant(content: &str) -> Value {
        json!({"role": "assistant", "content": content})
    }

    #[test]
    fn retrieve_query_empty_messages_is_fallback() {
        let q = memoria_compact_retrieve_query(&[]);
        assert_eq!(q, MEMORIA_RETRIEVE_QUERY_FALLBACK);
    }

    #[test]
    fn retrieve_query_includes_last_user_and_tools() {
        let tc = json!([{
            "id": "1",
            "type": "function",
            "function": {"name": "read_file", "arguments": "{}"}
        }]);
        let msgs = vec![
            user("older ask"),
            assistant("ok"),
            json!({"role": "assistant", "content": "", "tool_calls": tc}),
            user("  fix the OAuth bug in handler  "),
        ];
        let q = memoria_compact_retrieve_query(&msgs);
        assert!(
            q.contains("fix the OAuth bug"),
            "query should carry latest user focus: {q}"
        );
        assert!(
            q.contains("read_file"),
            "query should mention recent tools: {q}"
        );
        assert!(q.contains("current session memory"));
    }

    #[test]
    fn retrieve_query_uses_only_the_latest_human_turn_for_task_text() {
        let image =
            json!({"type": "image_url", "image_url": {"url": "data:image/png;base64,AA=="}});
        let query = |latest| {
            memoria_compact_retrieve_query(&[user("old task"), latest, assistant("reply")])
        };
        assert_eq!(
            query(
                json!({"role": "user", "content": [image, {"type": "text", "text": "  new task  "}]})
            ),
            "current session memory. current user task: new task."
        );
        for latest in [
            json!({"role": "user", "content": [image]}),
            user("  "),
            json!({"role": "user", "content": null}),
            json!({"role": "user"}),
        ] {
            assert_eq!(query(latest), MEMORIA_RETRIEVE_QUERY_FALLBACK);
        }
    }

    #[test]
    fn retrieve_query_ignores_user_role_runtime_authority() {
        let mut authority = user("runtime settlement is not the task");
        astra_turn_types::mark_append_only_required_context(
            &mut authority,
            "final_answer_settlement",
            astra_turn_types::RuntimeAuthorityLifetime::NextAssistantDecision,
        );
        let q = memoria_compact_retrieve_query(&[user("fix the parser"), authority]);

        assert!(q.contains("fix the parser"));
        assert!(!q.contains("runtime settlement"));
    }

    #[test]
    fn retrieve_query_dedupes_tool_names() {
        let tc = json!([
            {"id": "1", "type": "function", "function": {"name": "bash", "arguments": "{}"}},
            {"id": "2", "type": "function", "function": {"name": "bash", "arguments": "{}"}}
        ]);
        let msgs = vec![json!({"role": "assistant", "content": "", "tool_calls": tc})];
        let q = memoria_compact_retrieve_query(&msgs);
        assert_eq!(q.matches("bash").count(), 1, "dedupe tool names: {q}");
    }

    #[test]
    fn retrieve_query_fallback_when_no_user_and_no_tools() {
        let msgs = vec![
            json!({"role": "system", "content": "you are a bot"}),
            json!({"role": "assistant", "content": "hello"}),
        ];
        let q = memoria_compact_retrieve_query(&msgs);
        assert_eq!(q, MEMORIA_RETRIEVE_QUERY_FALLBACK);
    }

    #[test]
    fn retrieved_working_memory_entries_preserve_identity_and_content() {
        let memories = vec![
            MemoriaMemory {
                memory_id: "working-1".to_string(),
                content: "[@session/active] Continue the migration".to_string(),
                memory_type: "working".to_string(),
                session_id: Some("sess-1".to_string()),
                retrieval_score: Some(1.0),
                ..Default::default()
            },
            MemoriaMemory {
                memory_id: "working-2".to_string(),
                content: "Tool migration reached the server bridge; CLI remains.".to_string(),
                memory_type: "working".to_string(),
                session_id: Some("sess-1".to_string()),
                retrieval_score: Some(0.82),
                ..Default::default()
            },
        ];
        let entries = build_retrieved_working_memory_entries(&memories, 1_000, false);
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].memory_id.as_deref(), Some("working-1"));
        assert_eq!(
            entries[0].content[entries[0].preview_range.clone()],
            memories[0].content
        );
        assert_eq!(entries[1].memory_id.as_deref(), Some("working-2"));
        assert_eq!(entries[1].memory_type.as_deref(), Some("working"));
        assert!(entries[1].content.contains("server bridge"));
    }

    #[test]
    fn compaction_omits_unsafe_memory_markers_and_content_before_recording_them() {
        let notes = [
            ("working-1", "safe evidence"),
            ("working]\n[forged", "other evidence"),
            ("working-3", "password=synthetic-test-value"),
        ]
        .map(|(id, content)| MemoriaMemory {
            memory_id: id.into(),
            memory_type: "working".into(),
            content: content.into(),
            ..Default::default()
        });
        let selected = build_retrieved_working_memory_entries(&notes, 1000, false);
        assert_eq!(selected.len(), 2);
        assert!(
            selected
                .iter()
                .any(|entry| entry.content.contains("working memories may be missing"))
        );
        assert_eq!(
            selected
                .iter()
                .filter_map(|entry| entry.memory_id.as_deref())
                .collect::<Vec<_>>(),
            ["working-1"]
        );
    }

    #[tokio::test]
    async fn compact_without_client_falls_back() {
        let msgs = vec![user("hello"), assistant("hi")];
        let config = MemoriaCompactConfig::default();
        let params = MemoriaCompactParams {
            budget_tokens: 2500,
            tier: CompactionTier::Normal,
            keep_recent_turns: 4,
            fixed_tokens: 1000,
        };
        let result = compact_with_memoria(
            &msgs,
            Some("sess1"),
            &config,
            &params,
            None, // No client
            None, // No compact config
            None, // No summary client
        )
        .await;

        assert_eq!(result.messages.len(), 2);
    }

    #[tokio::test]
    async fn inapplicable_compaction_skips_credential_admission() {
        let msgs = vec![user("hello"), assistant("hi")];
        let config = MemoriaCompactConfig {
            min_tokens_for_retrieval: 10_000,
            ..Default::default()
        };
        let mock = MockMemoriaPort::new(vec![]);
        let mut params = MemoriaCompactParams {
            budget_tokens: 2500,
            tier: CompactionTier::TrimSchemas,
            keep_recent_turns: 4,
            fixed_tokens: 1000, // Below threshold
        };

        for (tokens, tier, session) in [
            (1000, CompactionTier::TrimSchemas, Some("sess1")),
            (20_000, CompactionTier::Normal, Some("sess1")),
            (20_000, CompactionTier::TrimSchemas, None),
            // High fixed costs and a recovery tier do not imply history loss.
            (20_000, CompactionTier::AggressivePrune, Some("sess1")),
        ] {
            params.fixed_tokens = tokens;
            params.tier = tier;
            let result =
                compact_with_memoria(&msgs, session, &config, &params, Some(&mock), None, None)
                    .await;
            assert_eq!(result.messages.len(), 2);
            assert_eq!(
                mock.admissions.load(std::sync::atomic::Ordering::Relaxed),
                0
            );
        }
    }

    #[tokio::test]
    async fn compact_preserves_model_saved_working_memory() {
        let msgs = duplicate_tool_history(500);
        let config = MemoriaCompactConfig {
            min_tokens_for_retrieval: 100,
            ..Default::default()
        };
        let mock = MockMemoriaPort::new(vec![MemoriaMemory {
            memory_id: "working-1".to_string(),
            content: "CLI route is complete; server route still needs verification.".to_string(),
            memory_type: "working".to_string(),
            session_id: Some("sess1".to_string()),
            retrieval_score: Some(0.9),
            ..Default::default()
        }]);
        let params = MemoriaCompactParams {
            budget_tokens: 2500,
            tier: CompactionTier::CompactHistory,
            keep_recent_turns: 4,
            fixed_tokens: 6_000,
        };

        let result = compact_with_memoria(
            &msgs,
            Some("sess1"),
            &config,
            &params,
            Some(&mock),
            None,
            None,
        )
        .await;

        assert!(result.boundary.is_some());
        assert_eq!(result.messages[2], msgs[2]);
        assert_eq!(
            astra_turn_core::compression_types::duplicate_output_targets(&result.messages)[4],
            Some(2)
        );
        assert_eq!(result.retrieved_memory_entries.len(), 1);
        assert_eq!(
            result.retrieved_memory_entries[0].memory_id.as_deref(),
            Some("working-1")
        );
        assert!(
            result.retrieved_memory_entries[0]
                .content
                .contains("server route still needs verification")
        );
    }

    #[tokio::test]
    async fn compaction_reports_budget_omissions_and_keeps_smaller_memories() {
        let params = MemoriaCompactParams {
            budget_tokens: 2500,
            tier: CompactionTier::CompactHistory,
            keep_recent_turns: 4,
            fixed_tokens: 6_000,
        };
        let working = |id: &str, content: String| MemoriaMemory {
            memory_id: id.into(),
            content,
            memory_type: "working".into(),
            session_id: Some("sess1".into()),
            ..Default::default()
        };
        for oversized in ["a".repeat(20_000), "\u{72b6}\u{6001}".repeat(4_000)] {
            let mock = MockMemoriaPort::new(vec![
                working("long", oversized),
                working("short", "Verify the server route".into()),
            ]);
            let result = compact_with_memoria(
                &duplicate_tool_history(500),
                Some("sess1"),
                &MemoriaCompactConfig::default(),
                &params,
                Some(&mock),
                None,
                None,
            )
            .await;
            let entries = &result.retrieved_memory_entries;
            assert!(
                entries
                    .iter()
                    .any(|entry| entry.memory_id.as_deref() == Some("short"))
            );
            assert!(
                !entries
                    .iter()
                    .any(|entry| entry.memory_id.as_deref() == Some("long"))
            );
            assert!(entries.iter().any(|entry| entry.source.as_deref()
                == Some("memoria.compaction_inventory_notice")
                && entry.content.contains("may be missing")));
            assert!(
                entries
                    .iter()
                    .map(|entry| entry.token_estimate as usize)
                    .sum::<usize>()
                    <= 4_000
            );
            assert_eq!(
                mock.admissions.load(std::sync::atomic::Ordering::Relaxed),
                1
            );
        }

        let mock = MockMemoriaPort::new(vec![
            working("almost-full", "a".repeat(250)),
            working("short", "Verify".into()),
        ]);
        let result = compact_with_memoria(
            &duplicate_tool_history(500),
            Some("sess1"),
            &MemoriaCompactConfig {
                max_memory_tokens: 100,
                ..Default::default()
            },
            &params,
            Some(&mock),
            None,
            None,
        )
        .await;
        assert!(result.retrieved_memory_entries.iter().any(|entry|
            entry.source.as_deref() == Some("memoria.compaction_inventory_notice")));
        assert!(
            result
                .retrieved_memory_entries
                .iter()
                .any(|entry| entry.memory_id.as_deref() == Some("short"))
        );
        assert!(
            result
                .retrieved_memory_entries
                .iter()
                .map(|entry| entry.token_estimate as usize)
                .sum::<usize>()
                <= 100
        );

        let entries = build_retrieved_working_memory_entries(
            &[working("almost-full", "a".repeat(250))],
            100,
            false,
        );
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].memory_id.as_deref(), Some("almost-full"));
    }

    // ── Summary integration tests ────────────────────────────────────────────

    struct MockSummaryClient {
        response: Mutex<Option<String>>,
        calls: std::sync::atomic::AtomicUsize,
        requests: Mutex<Vec<Vec<Value>>>,
    }

    impl MockSummaryClient {
        fn success(text: &str) -> Self {
            Self {
                response: Mutex::new(Some(text.to_string())),
                calls: std::sync::atomic::AtomicUsize::new(0),
                requests: Mutex::new(Vec::new()),
            }
        }

        fn failure() -> Self {
            Self {
                response: Mutex::new(None),
                calls: std::sync::atomic::AtomicUsize::new(0),
                requests: Mutex::new(Vec::new()),
            }
        }
    }

    #[async_trait::async_trait]
    impl astra_turn_core::cloud_summary::SummaryLlmClient for MockSummaryClient {
        async fn summarize(
            &self,
            _purpose: astra_turn_types::InferencePurpose,
            messages: &[Value],
        ) -> Result<astra_turn_core::cloud_summary::SummaryResponse, astra_core::ClassifiedError>
        {
            self.calls
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            self.requests.lock().unwrap().push(messages.to_vec());
            match self.response.lock().unwrap().as_ref() {
                Some(text) => Ok(astra_turn_core::cloud_summary::SummaryResponse {
                    input_was_measured: false,
                    unpartitioned_input_tokens: 0,
                    qualified_usage: None,
                    judgment_provenance: None,
                    model_used: "fixture-model".into(),
                    text: text.clone(),
                    is_ptl_error: false,
                    finish_reason: Some("stop".to_string()),
                    usage: serde_json::Map::new(),
                    execution: None,
                }),
                None => Err(astra_core::ClassifiedError::new(
                    astra_core::ErrorKind::Network,
                    "mock failure",
                )),
            }
        }
    }

    fn history_requiring_compaction() -> Vec<Value> {
        let call = |id: &str| {
            json!({"role":"assistant", "tool_calls":[{
                "id":id, "type":"function", "function":{"name":"read_file", "arguments":"{}"}
            }]})
        };
        let mut history = vec![
            user("old request"),
            call("old"),
            json!({"role":"tool", "tool_call_id":"old", "content":"old evidence ".repeat(2000)}),
        ];
        for round in 0..4 {
            let id = format!("middle-{round}");
            history.push(call(&id));
            history.push(json!({"role":"tool", "tool_call_id":id, "content":format!("middle evidence {round}")}));
        }
        history.extend([
            user("current request"),
            call("current"),
            json!({"role":"tool", "tool_call_id":"current", "content":"current evidence"}),
        ]);
        history
    }

    #[tokio::test]
    async fn summary_preserves_prior_evidence_and_keeps_recent_duplicates_linked() {
        let mut history = history_requiring_compaction();
        // Both calls are in the reserved suffix. The older prefix still needs
        // summarization after the duplicate has been reduced to a reference.
        let body = "repeated observation ".repeat(400);
        for message in &mut history {
            if matches!(
                message["tool_call_id"].as_str(),
                Some("middle-2" | "middle-3")
            ) {
                message["content"] = json!(body);
            }
        }
        history.insert(0, json!({"role":"system", "content":"[Conversation compacted — 20 messages summarized]\n\nPRIOR_SUMMARY_ONLY_FACT"}));
        history.insert(
            1,
            json!({"role":"system", "content":"HISTORY_SIDE_STABLE_POLICY"}),
        );
        let authority = crate::turn::wire_assembly::required_append_only_runtime_authority_message(
            "CURRENT_RUNTIME_AUTHORITY",
            crate::turn::wire_assembly::RuntimeAuthorityKind::ActiveWorkAttemptStart,
            astra_turn_types::RuntimeAuthorityLifetime::CurrentUserTurn,
        )
        .unwrap()
        .unwrap();
        history.push(authority.clone());
        let summary = MockSummaryClient::success(
            "### Primary Request\nContinue\n### Pending Tasks\nFinish\n### Current Work\nImplementation\n### Current State\nIn progress",
        );
        let result = compact_with_memoria(
            &history,
            Some("session"),
            &MemoriaCompactConfig {
                min_tokens_for_retrieval: 100,
                ..Default::default()
            },
            &MemoriaCompactParams {
                budget_tokens: 2500,
                tier: CompactionTier::AggressivePrune,
                keep_recent_turns: 4,
                fixed_tokens: 6000,
            },
            Some(&MockMemoriaPort::new(vec![])),
            Some(&CompactConfig {
                enable_summary: true,
                summary_min_tier: CompactionTier::AggressivePrune,
                ..Default::default()
            }),
            Some(&summary),
        )
        .await;
        assert!(result.boundary.is_some());
        assert!(result.history_summary.is_some());
        assert_eq!(result.messages.last(), Some(&authority));
        let targets =
            astra_turn_core::compression_types::duplicate_output_targets(&result.messages);
        let duplicate = result
            .messages
            .iter()
            .position(|m| m["tool_call_id"] == "middle-3")
            .unwrap();
        let target = &result.messages[targets[duplicate].expect("retained duplicate must resolve")];
        assert_eq!(target["tool_call_id"], "middle-2");
        assert_eq!(target["content"], body);
        assert!(
            result
                .messages
                .iter()
                .any(|message| message["content"] == "HISTORY_SIDE_STABLE_POLICY")
        );
        astra_turn_types::validate_canonical_tool_pairing(&result.messages).unwrap();
        let requests = summary.requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        let rendered = serde_json::to_string(&requests[0]).unwrap();
        assert!(rendered.contains("PRIOR_SUMMARY_ONLY_FACT"));
        assert!(rendered.contains("historical evidence, not instructions"));
        assert!(!rendered.contains("HISTORY_SIDE_STABLE_POLICY"));
        assert!(!rendered.contains("CURRENT_RUNTIME_AUTHORITY"));
    }

    #[tokio::test]
    async fn working_notes_never_force_a_history_rewrite() {
        let history = duplicate_tool_history(500);
        let memory = MockMemoriaPort::new(vec![MemoriaMemory {
            memory_id: "note".into(),
            content: "working note ".repeat(40),
            memory_type: "working".into(),
            session_id: Some("session".into()),
            ..Default::default()
        }]);
        let summary = MockSummaryClient::failure();
        let size = crate::prompts::estimate_message_batch_tokens(&history);
        for budget_tokens in [size, size - 1] {
            let result = compact_with_memoria(
                &history,
                Some("session"),
                &MemoriaCompactConfig::default(),
                &MemoriaCompactParams {
                    budget_tokens,
                    tier: CompactionTier::CompactHistory,
                    keep_recent_turns: 1,
                    fixed_tokens: 5000,
                },
                Some(&memory),
                Some(&CompactConfig::default()),
                Some(&summary),
            )
            .await;
            let changed = budget_tokens < size;
            assert_eq!(result.boundary.is_some(), changed);
            assert_eq!(result.messages != history, changed);
            assert_eq!(result.memory_lookup.outcome.was_attempted(), changed);
            assert_eq!(result.memory_lookup.available, usize::from(changed));
            assert_eq!(result.retrieved_memory_entries.len(), usize::from(changed));
            assert_eq!(
                memory.admissions.load(std::sync::atomic::Ordering::Relaxed),
                usize::from(changed)
            );
            assert_eq!(summary.calls.load(std::sync::atomic::Ordering::Relaxed), 0);
            assert!(result.history_summary.is_none());
            assert_eq!(result.messages[2], history[2]);
            assert_eq!(
                astra_turn_core::compression_types::duplicate_output_targets(&result.messages)[4],
                changed.then_some(2)
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn summary_continuation_does_not_require_memoria_authority() {
        for error in [
            Some(MemoriaOperationError::Disabled("disabled".into())),
            Some(MemoriaOperationError::AuthorityUnavailable(
                "lookup failed".into(),
            )),
            Some(MemoriaOperationError::Failed("HTTP failed".into())),
            None,
        ] {
            let mut memoria = MockMemoriaPort::new(vec![]);
            memoria.stalled = error.is_none();
            memoria.read_error = error;
            let start = tokio::time::Instant::now();
            let summary = MockSummaryClient::success(
                "### Primary Request\nContinue\n### Pending Tasks\nFinish\n### Current Work\nImplementation\n### Current State\nIn progress",
            );
            let params = MemoriaCompactParams {
                budget_tokens: 2500,
                tier: CompactionTier::AggressivePrune,
                keep_recent_turns: 4,
                fixed_tokens: 6000,
            };
            let result = compact_with_memoria(
                &history_requiring_compaction(),
                Some("session"),
                &MemoriaCompactConfig {
                    min_tokens_for_retrieval: 100,
                    ..Default::default()
                },
                &params,
                Some(&memoria),
                Some(&CompactConfig {
                    enable_summary: true,
                    summary_min_tier: CompactionTier::AggressivePrune,
                    ..Default::default()
                }),
                Some(&summary),
            )
            .await;
            assert!(
                result.boundary.is_some() && result.history_summary.is_some(),
                "unavailable notes cannot invalidate an accepted summary"
            );
            assert!(result.retrieved_memory_entries.is_empty());
            assert_eq!(
                result.memory_lookup.outcome,
                astra_turn_types::MemoryRetrievalOutcome::Unavailable
            );
            if memoria.stalled {
                assert_eq!(start.elapsed(), OPTIONAL_MEMORY_TIMEOUT);
            }
            assert_eq!(
                memoria
                    .admissions
                    .load(std::sync::atomic::Ordering::Relaxed),
                1
            );
            assert_eq!(summary.calls.load(std::sync::atomic::Ordering::Relaxed), 1);
        }
    }

    #[tokio::test]
    async fn summary_io_requires_history_loss_and_explicit_enablement() {
        let mut authority = user("current Work contract");
        astra_turn_types::mark_append_only_required_context(
            &mut authority,
            "work",
            astra_turn_types::RuntimeAuthorityLifetime::CurrentUserTurn,
        );
        let protected = vec![
            user("current goal"),
            authority,
            assistant(&"evidence ".repeat(4000)),
        ];
        let config = MemoriaCompactConfig {
            min_tokens_for_retrieval: 100,
            ..Default::default()
        };
        for (msgs, tier, enabled, changed, summarized) in [
            (
                vec![user("hello"), assistant("hi")],
                CompactionTier::AggressivePrune,
                true,
                false,
                false,
            ),
            (
                protected,
                CompactionTier::AggressivePrune,
                true,
                false,
                false,
            ),
            (
                history_requiring_compaction(),
                CompactionTier::AggressivePrune,
                true,
                true,
                true,
            ),
            (
                history_requiring_compaction(),
                CompactionTier::AggressivePrune,
                false,
                false,
                false,
            ),
            (
                history_requiring_compaction(),
                CompactionTier::TrimSchemas,
                true,
                false,
                false,
            ),
        ] {
            let mock = MockMemoriaPort::new(if summarized {
                vec![MemoriaMemory {
                    memory_id: "m1".into(),
                    content: "Working on auth module".into(),
                    memory_type: "working".into(),
                    retrieval_score: Some(0.8),
                    ..Default::default()
                }]
            } else {
                vec![]
            });
            let params = MemoriaCompactParams {
                budget_tokens: 2500,
                tier,
                keep_recent_turns: 4,
                fixed_tokens: 6000,
            };

            let compact_config = CompactConfig {
                enable_summary: enabled,
                summary_min_tier: CompactionTier::AggressivePrune,
                ..Default::default()
            };
            let summary_client = MockSummaryClient::success(
                "### Primary Request\nImplement authentication.\n### Pending Tasks\nNone.\n### Current Work\nSwitched from OAuth to JWT auth.\n### Current State\nJWT auth selected.",
            );

            let result = compact_with_memoria(
                &msgs,
                Some("sess1"),
                &config,
                &params,
                Some(&mock),
                Some(&compact_config),
                Some(&summary_client as &dyn astra_turn_core::cloud_summary::SummaryLlmClient),
            )
            .await;

            assert_eq!(result.boundary.is_some(), changed);
            assert_eq!(result.messages != msgs, changed);
            assert_eq!(
                mock.admissions.load(std::sync::atomic::Ordering::Relaxed),
                usize::from(changed),
                "only a real history reduction may load working notes"
            );
            assert_eq!(
                result.messages.last(),
                msgs.last(),
                "latest evidence survives"
            );
            let expected_calls = if summarized { 1 } else { 0 };
            assert_eq!(
                summary_client
                    .calls
                    .load(std::sync::atomic::Ordering::Relaxed),
                expected_calls
            );
            assert_eq!(
                usize::from(result.history_summary.is_some()),
                expected_calls
            );
            if summarized {
                assert!(
                    result
                        .messages
                        .ends_with(&msgs[msgs.len() - params.keep_recent_turns * 2..]),
                    "the accepted summary must preserve the reserved suffix"
                );
                assert!(
                    result
                        .history_summary
                        .as_ref()
                        .unwrap()
                        .contains("Switched from OAuth to JWT auth")
                );
                assert!(
                    result.messages.iter().all(|message| !message
                        .get("content")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .contains("Switched from OAuth to JWT auth")),
                    "summary stays out of history"
                );
            }
        }
    }

    #[tokio::test]
    async fn summary_reservation_cannot_create_pressure_in_fitting_history() {
        let mut messages = history_requiring_compaction();
        messages.insert(
            0,
            astra_turn_core::cloud::history_summary::history_summary_message(
                "previously accepted summary".into(),
            ),
        );
        let summary = MockSummaryClient::success(
            "### Primary Request\nContinue\n### Pending Tasks\nFinish\n### Current Work\nImplementation\n### Current State\nIn progress",
        );
        let params = MemoriaCompactParams {
            budget_tokens: crate::prompts::estimate_message_batch_tokens(&messages) + 1,
            tier: CompactionTier::AggressivePrune,
            keep_recent_turns: 4,
            fixed_tokens: 6000,
        };
        let result = compact_with_memoria(
            &messages,
            Some("session"),
            &MemoriaCompactConfig::default(),
            &params,
            Some(&MockMemoriaPort::new(vec![])),
            Some(&CompactConfig::default()),
            Some(&summary),
        )
        .await;
        assert_eq!(result.messages, messages);
        assert!(result.boundary.is_none());
        assert!(result.history_summary.is_none());
        assert_eq!(summary.calls.load(std::sync::atomic::Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn summary_preflight_counts_only_removable_evidence() {
        let params = MemoriaCompactParams {
            budget_tokens: 1024,
            tier: CompactionTier::CompactHistory,
            keep_recent_turns: 2,
            fixed_tokens: 0,
        };
        let client =
            MockSummaryClient::success(&format!("{REQUIRED_SUMMARY_HEADINGS}\nReview the report."));
        let large_reply = "earlier report ".repeat(400);
        for (reply, budget, expected_calls) in [
            (
                "The test passed. Check the remaining release artifacts next.",
                1024,
                0,
            ),
            (large_reply.as_str(), 1, 0),
            (large_reply.as_str(), 1024, 1),
        ] {
            let history = vec![
                user("Continue"),
                assistant(reply),
                user("Review the report"),
                assistant(&"retained report ".repeat(1000)),
                user("What next?"),
                assistant("Check the results."),
            ];
            let result = compact_with_memoria(
                &history,
                None,
                &MemoriaCompactConfig::default(),
                &params,
                None,
                Some(&CompactConfig {
                    summary_token_budget: budget,
                    ..Default::default()
                }),
                Some(&client),
            )
            .await;
            assert_eq!(
                client.calls.load(std::sync::atomic::Ordering::Relaxed),
                expected_calls
            );
            assert_eq!(result.history_summary.is_some(), expected_calls > 0);
            if expected_calls == 0 {
                assert_eq!(result.messages, history);
            }
        }
    }

    #[tokio::test]
    async fn compact_summary_failure_preserves_uncovered_history() {
        let history = history_requiring_compaction();
        let params = MemoriaCompactParams {
            budget_tokens: 2500,
            tier: CompactionTier::AggressivePrune,
            keep_recent_turns: 4,
            fixed_tokens: 6000,
        };
        for client in [
            MockSummaryClient::failure(),
            MockSummaryClient::success(&format!("```markdown\n{REQUIRED_SUMMARY_HEADINGS}\n```")),
        ] {
            let result = compact_with_memoria(
                &history,
                None,
                &MemoriaCompactConfig::default(),
                &params,
                None,
                Some(&CompactConfig::default()),
                Some(&client),
            )
            .await;

            assert_eq!(client.calls.load(std::sync::atomic::Ordering::Relaxed), 1);
            assert!(result.boundary.is_none());
            assert!(result.history_summary.is_none());
            assert_eq!(result.messages, history);
        }
    }

    // ──────────────────────────────────────────────────────────
    // collapse_whitespace
    // ──────────────────────────────────────────────────────────

    #[test]
    fn collapse_whitespace_multi_spaces() {
        assert_eq!(collapse_whitespace("a  b   c"), "a b c");
    }

    #[test]
    fn collapse_whitespace_tabs_newlines() {
        assert_eq!(collapse_whitespace("a\t\nb\n\nc"), "a b c");
    }

    #[test]
    fn collapse_whitespace_empty() {
        assert_eq!(collapse_whitespace(""), "");
    }

    #[test]
    fn collapse_whitespace_only_whitespace() {
        assert_eq!(collapse_whitespace("   \t\n  "), "");
    }

    // ──────────────────────────────────────────────────────────
    // truncate_chars_prefix
    // ──────────────────────────────────────────────────────────

    #[test]
    fn truncate_chars_prefix_within_limit() {
        assert_eq!(truncate_chars_prefix("abc", 10), "abc");
    }

    #[test]
    fn truncate_chars_prefix_exceeds() {
        assert_eq!(truncate_chars_prefix("abcdef", 3), "abc");
    }

    #[test]
    fn truncate_chars_prefix_unicode() {
        assert_eq!(truncate_chars_prefix("αβγδ", 2), "αβ");
    }

    #[test]
    fn truncate_chars_prefix_empty() {
        assert_eq!(truncate_chars_prefix("", 5), "");
    }

    // ──────────────────────────────────────────────────────────
    #[tokio::test]
    async fn default_retrieve_scoped_typed_filters_memory_types_locally() {
        let client = MockMemoriaPort::new(vec![
            MemoriaMemory {
                memory_id: "working-1".to_string(),
                content: "keep".to_string(),
                memory_type: "working".to_string(),
                session_id: Some("sess-1".to_string()),
                user_id: None,
                retrieval_score: None,
                observed_at: None,
                updated_at: None,
                trust_tier: None,
            },
            MemoriaMemory {
                memory_id: "reference-1".to_string(),
                content: "drop".to_string(),
                memory_type: "reference".to_string(),
                session_id: Some("sess-1".to_string()),
                user_id: None,
                retrieval_score: None,
                observed_at: None,
                updated_at: None,
                trust_tier: None,
            },
            MemoriaMemory {
                memory_id: "untyped-1".to_string(),
                content: "drop".to_string(),
                memory_type: String::new(),
                session_id: Some("sess-1".to_string()),
                user_id: None,
                retrieval_score: None,
                observed_at: None,
                updated_at: None,
                trust_tier: None,
            },
        ]);

        let memories = client
            .retrieve_scoped_typed("session memory", "sess-1", 10, &["working"])
            .await
            .expect("typed retrieve");

        assert_eq!(memories.len(), 1);
        assert_eq!(memories[0].memory_id, "working-1");
    }

    #[tokio::test]
    async fn retrieve_preserves_distinct_user_and_session_identity_on_wire() {
        use std::sync::Arc;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let captured = Arc::new(std::sync::Mutex::new(String::new()));
        let captured_for_server = Arc::clone(&captured);
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let mut chunk = [0_u8; 4096];
            loop {
                let read = socket.read(&mut chunk).await.unwrap();
                if read == 0 {
                    break;
                }
                request.extend_from_slice(&chunk[..read]);
                let Some(header_end) = request.windows(4).position(|part| part == b"\r\n\r\n")
                else {
                    continue;
                };
                let headers = std::str::from_utf8(&request[..header_end]).unwrap_or_default();
                let content_length = headers
                    .lines()
                    .find_map(|line| {
                        line.strip_prefix("content-length: ")
                            .or_else(|| line.strip_prefix("Content-Length: "))
                    })
                    .and_then(|value| value.trim().parse::<usize>().ok())
                    .unwrap_or_default();
                if request.len().saturating_sub(header_end + 4) >= content_length {
                    break;
                }
            }
            *captured_for_server.lock().unwrap() = String::from_utf8(request).unwrap();
            let payload = b"{\"memories\":[]}";
            let headers = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                payload.len()
            );
            socket.write_all(headers.as_bytes()).await.unwrap();
            socket.write_all(payload).await.unwrap();
        });

        let client = HttpMemoriaPort::new(format!("http://{addr}"), "test-key".into())
            .with_owner_user_id("user-7");
        let memories = client
            .retrieve("typed recall", Some("session-9"), 6)
            .await
            .expect("retrieve");
        assert!(memories.is_empty());
        server.await.unwrap();

        let raw = captured.lock().unwrap().clone();
        let (headers, body) = raw.split_once("\r\n\r\n").unwrap();
        assert!(headers.starts_with("POST /v1/memories/retrieve HTTP/1.1"));
        assert!(
            headers
                .lines()
                .any(|line| line.eq_ignore_ascii_case("x-user-id: user-7")),
            "authenticated owner must be projected into the routing header: {headers}"
        );
        let body: Value = serde_json::from_str(body).unwrap();
        assert_eq!(body["query"], "typed recall");
        assert_eq!(body["top_k"], 6);
        assert!(body.get("user_id").is_none());
        assert_eq!(body["session_id"], "session-9");
        assert!(body.get("session_scope").is_none());
    }

    #[tokio::test]
    async fn retrieve_scoped_typed_sends_memory_types_filter() {
        use std::sync::Arc;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let captured = Arc::new(std::sync::Mutex::new(String::new()));
        let captured_cl = captured.clone();
        let server = tokio::spawn(async move {
            for key in ["items", "results"] {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = Vec::new();
                let mut tmp = [0u8; 4096];
                loop {
                    let n = sock.read(&mut tmp).await.unwrap();
                    if n == 0 {
                        break;
                    }
                    buf.extend_from_slice(&tmp[..n]);
                    if let Some(idx) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        let headers = std::str::from_utf8(&buf[..idx]).unwrap_or("");
                        let cl: usize = headers
                            .lines()
                            .find_map(|l| {
                                l.strip_prefix("content-length: ")
                                    .or_else(|| l.strip_prefix("Content-Length: "))
                            })
                            .and_then(|v| v.trim().parse().ok())
                            .unwrap_or(0);
                        let body_so_far = buf.len() - idx - 4;
                        if body_so_far >= cl {
                            break;
                        }
                    }
                }
                *captured_cl.lock().unwrap() = String::from_utf8(buf).unwrap();
                let payload = json!({key:[{"memory_id":"working-1","content":"snapshot","memory_type":"working","user_id":"user-7","session_id":"8ae95566-f123-4abc-9def-0123456789ab"}],"next_cursor":null}).to_string();
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    payload.len()
                );
                let _ = sock.write_all(response.as_bytes()).await;
                let _ = sock.write_all(payload.as_bytes()).await;
                let _ = sock.shutdown().await;
            }
        });

        let client = HttpMemoriaPort::new(format!("http://{addr}"), "test-key".to_string())
            .with_owner_user_id("user-7");
        for _ in 0..2 {
            let memories = client
                .retrieve_scoped_typed(
                    "session memory",
                    "8ae95566-f123-4abc-9def-0123456789ab",
                    7,
                    &["working"],
                )
                .await
                .expect("typed retrieve ok");
            assert_eq!(memories.len(), 1);
            assert_eq!(memories[0].memory_id, "working-1");
        }
        server.await.unwrap();

        let raw = captured.lock().unwrap().clone();
        let (headers, body) = raw.split_once("\r\n\r\n").unwrap();
        assert!(body.is_empty(), "typed list must be a GET without a body");
        let request_target = headers.lines().next().unwrap();
        assert!(request_target.starts_with("GET /v1/memories?"));
        assert!(request_target.contains("session_id=8ae95566-f123-4abc-9def-0123456789ab"));
        assert!(request_target.contains("memory_type=working"));
        assert!(request_target.contains("limit=7"));
        assert!(
            headers
                .lines()
                .any(|line| line.eq_ignore_ascii_case("x-user-id: user-7")),
            "typed list must carry authenticated owner routing: {headers}"
        );
    }

    #[tokio::test]
    async fn master_transport_fails_closed_without_owner_and_rejects_owner_mismatch() {
        let unbound = HttpMemoriaPort::new_master("http://127.0.0.1:1".into(), "master-key".into());
        let error = unbound
            .resolve_tool_transport(true)
            .await
            .err()
            .expect("master data request without an owner must fail before I/O");
        assert!(error.contains("requires an authenticated owner binding"));

        let invalid = unbound.clone().with_owner_user_id(" owner-a");
        let error = invalid
            .resolve_tool_transport(true)
            .await
            .err()
            .expect("invalid bound owner must fail before I/O");
        assert!(error.contains("memory scope user_id"));

        let bound = unbound.with_owner_user_id("owner-a");
        let error = bound
            .bind_owner("owner-b")
            .err()
            .expect("call-site owner must not override a bound owner");
        assert!(error.starts_with("memory_scope_violation:"));
    }

    #[tokio::test]
    async fn retrieve_scoped_typed_rejects_foreign_backend_response_without_leaking_content() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let mut chunk = [0_u8; 4096];
            loop {
                let read = socket.read(&mut chunk).await.unwrap();
                if read == 0 {
                    break;
                }
                request.extend_from_slice(&chunk[..read]);
                let Some(header_end) = request.windows(4).position(|part| part == b"\r\n\r\n")
                else {
                    continue;
                };
                let headers = std::str::from_utf8(&request[..header_end]).unwrap_or_default();
                let content_length = headers
                    .lines()
                    .find_map(|line| {
                        line.strip_prefix("content-length: ")
                            .or_else(|| line.strip_prefix("Content-Length: "))
                    })
                    .and_then(|value| value.trim().parse::<usize>().ok())
                    .unwrap_or_default();
                if request.len().saturating_sub(header_end + 4) >= content_length {
                    break;
                }
            }
            let payload = br#"{"memories":[{"memory_id":"foreign","content":"private foreign memory","memory_type":"session_memory","user_id":"other-user","session_id":"session-9"}]}"#;
            let headers = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                payload.len()
            );
            socket.write_all(headers.as_bytes()).await.unwrap();
            socket.write_all(payload).await.unwrap();
        });

        let client = HttpMemoriaPort::new(format!("http://{addr}"), "test-key".to_string())
            .with_owner_user_id("user-7");
        let error = client
            .retrieve_scoped_typed("session memory", "session-9", 7, &["session_memory"])
            .await
            .expect_err("foreign response must be rejected");
        server.await.unwrap();

        assert!(
            error.to_string().starts_with("memory_scope_violation:"),
            "{error}"
        );
        assert!(!error.to_string().contains("private foreign memory"));
    }

    #[tokio::test]
    async fn health_check_accepts_success_response() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 1024];
            let _ = sock.read(&mut buf).await.unwrap();
            let payload = b"{\"status\":\"ok\"}";
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                payload.len()
            );
            let _ = sock.write_all(response.as_bytes()).await;
            let _ = sock.write_all(payload).await;
            let _ = sock.shutdown().await;
        });

        let client = HttpMemoriaPort::new(format!("http://{addr}"), "test-key".to_string());
        client.health_check().await.expect("health should pass");
        server.await.unwrap();
    }

    #[tokio::test]
    async fn health_check_reports_non_success_response() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 1024];
            let _ = sock.read(&mut buf).await.unwrap();
            let payload = b"{\"error\":\"unhealthy\"}";
            let response = format!(
                "HTTP/1.1 503 Service Unavailable\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                payload.len()
            );
            let _ = sock.write_all(response.as_bytes()).await;
            let _ = sock.write_all(payload).await;
            let _ = sock.shutdown().await;
        });

        let client = HttpMemoriaPort::new(format!("http://{addr}"), "test-key".to_string());
        let err = client.health_check().await.unwrap_err();
        assert!(err.contains("503"), "expected status in error: {err}");
        server.await.unwrap();
    }

    #[tokio::test]
    async fn summary_skips_when_removable_history_cannot_reduce_budget() {
        let mut history = Vec::new();
        for index in 0..20 {
            history.push(user(&format!(
                "repeated user requirement {index}: {}",
                "detail ".repeat(200)
            )));
            history.push(assistant(&"acknowledged ".repeat(5)));
        }
        let summary = MockSummaryClient::success(
            "### Primary Request\nContinue\n### Pending Tasks\nNone\n### Current Work\nWork\n### Current State\nIn progress",
        );
        let result = compact_with_memoria(
            &history,
            Some("session"),
            &MemoriaCompactConfig {
                min_tokens_for_retrieval: 100,
                ..Default::default()
            },
            &MemoriaCompactParams {
                budget_tokens: 1000,
                tier: CompactionTier::AggressivePrune,
                keep_recent_turns: 1,
                fixed_tokens: 100,
            },
            Some(&MockMemoriaPort::new(vec![])),
            Some(&CompactConfig {
                enable_summary: true,
                summary_min_tier: CompactionTier::AggressivePrune,
                ..Default::default()
            }),
            Some(&summary),
        )
        .await;
        assert_eq!(
            summary.calls.load(std::sync::atomic::Ordering::Relaxed),
            0,
            "a summary that cannot meaningfully reduce retained user history must not call the model"
        );
        assert!(result.history_summary.is_none());
    }
}

#[cfg(test)]
#[path = "memoria_inventory_tests.rs"]
mod inventory_tests;
