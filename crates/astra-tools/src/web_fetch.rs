//! Web content retrieval with intelligent extraction.
//!
//! Fetches URLs and transforms raw HTML into model-friendly Markdown with
//! metadata extraction, link discovery, and content-aware routing.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use ipnet::Ipv6Net;
use reqwest::header;
use serde::Serialize;
use serde_json::Value;
use tokio::sync::Mutex;

use crate::ToolResult;

mod fake_ip;

pub use fake_ip::{FakeIpPolicy, configured_fake_ip_policy};

/// Selected by the execution owner, never by tool arguments. A user-owned
/// proxy is a trusted network boundary and may resolve destinations itself;
/// Server traffic must retain direct, pinned connections instead.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FetchTransport {
    #[default]
    DirectPinned,
    LocalEnvironment,
}

/// The network authority a fetch runs under. Only the user-owned local
/// environment can carry the user's fake-IP opt-in; Server transports are
/// constructed without one and cannot acquire it.
#[derive(Debug, Clone)]
pub struct FetchNetwork {
    transport: FetchTransport,
    fake_ip: Result<Option<Arc<FakeIpPolicy>>, String>,
}

impl Default for FetchNetwork {
    fn default() -> Self {
        Self {
            transport: FetchTransport::DirectPinned,
            fake_ip: Ok(None),
        }
    }
}

impl FetchNetwork {
    pub fn direct_pinned() -> Self {
        Self::default()
    }

    pub fn local_environment(fake_ip: Result<Option<Arc<FakeIpPolicy>>, String>) -> Self {
        Self {
            transport: FetchTransport::LocalEnvironment,
            fake_ip,
        }
    }

    pub fn transport(&self) -> FetchTransport {
        self.transport
    }
}

pub use convert::{to_markdown, to_text};
pub use extract::{ExtractedLink, PageMetadata, extract_links, extract_metadata};

// ─── Public Types ────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OutputFormat {
    Markdown,
    Text,
}

impl OutputFormat {
    fn parse(s: Option<&str>) -> Result<Self, String> {
        match s {
            None | Some("markdown") => Ok(Self::Markdown),
            Some("text") => Ok(Self::Text),
            Some(other) => Err(format!(
                "Unknown format '{other}'. Use 'markdown' or 'text'."
            )),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct FetchResult {
    pub url: String,
    pub final_url: Option<String>,
    pub status: u16,
    pub content_type: String,
    pub metadata: extract::PageMetadata,
    pub content: String,
    pub links: Vec<extract::ExtractedLink>,
    pub content_length: usize,
    pub truncated: bool,
    pub cached: bool,
    pub elapsed_ms: u64,
}

#[derive(Debug, thiserror::Error)]
pub enum FetchError {
    #[error("{0}")]
    Validation(String),
    #[error("{0}")]
    Network(String),
    #[error("{0}")]
    Timeout(String),
    #[error("{0}")]
    SsrfBlocked(Box<SsrfBlock>),
}

impl FetchError {
    fn ssrf(host: &str, addrs: Vec<IpAddr>, reason: SsrfBlockReason) -> Self {
        Self::SsrfBlocked(Box::new(SsrfBlock {
            host: host.to_string(),
            addrs,
            reason,
        }))
    }
}

#[derive(Debug)]
pub struct SsrfBlock {
    host: String,
    addrs: Vec<IpAddr>,
    reason: SsrfBlockReason,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum SsrfBlockReason {
    PrivateAddress,
    /// Every address is in the fake-IP range and the user has not opted in.
    FakeIpNotEnabled,
    LocalVpnNotAuthorized,
    LocalVpnRequiresHttps,
    FakeIpInvalidConfiguration(String),
    /// The answer looks like fake-IP DNS but is not purely IPv4 fake
    /// addresses (an IPv6 fake range, or fake mixed with real addresses).
    FakeIpUnsupportedAnswer,
    FakeIpDohUnavailable(String),
    FakeIpNoDohAnswer,
    FakeIpRealAddressPrivate(Vec<IpAddr>),
}

/// The message is read by the model first, so each case says what is known
/// and who may act. The opt-in is the user's; the model must not enable it.
impl std::fmt::Display for SsrfBlock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let host = &self.host;
        let addrs = join_ips(&self.addrs);
        match &self.reason {
            SsrfBlockReason::PrivateAddress if self.addrs.is_empty() => {
                write!(f, "SSRF blocked: {host} is a private/internal address")
            }
            SsrfBlockReason::PrivateAddress => write!(
                f,
                "SSRF blocked: {host} resolves to a private/internal address ({addrs})"
            ),
            SsrfBlockReason::FakeIpNotEnabled => write!(
                f,
                "SSRF blocked: {host} resolves to {addrs}, inside {range}. Local VPN/proxy \
                 tools with fake-IP DNS (Clash/mihomo, Surge, sing-box) answer from this \
                 range and choose the real destination themselves, so Astra cannot check \
                 it. The user can choose to relax private-network protection for such \
                 answers in their user-level runtime.toml (~/.astra/config/runtime.toml); \
                 a DNS-over-HTTPS lookup then screens out hosts whose public address is \
                 private, but cannot confirm where the VPN connects:\n\n[web_fetch]\n\
                 fake_ip = \"allow_doh_screened\"\n\
                 doh_resolvers = [\"https://<reachable DoH endpoint>/dns-query\"]\n\n\
                 See docs/reference/configuration.md. Tell the user about this option; \
                 do not change their configuration on their behalf.",
                range = fake_ip::FAKE_IP_RANGE,
            ),
            SsrfBlockReason::LocalVpnNotAuthorized => write!(
                f,
                "SSRF blocked: trust_local_vpn is configured for {host} but only applies to a local CLI DangerFullAccess invocation. Do not change permissions on the user's behalf."
            ),
            SsrfBlockReason::LocalVpnRequiresHttps => write!(
                f,
                "SSRF blocked: trust_local_vpn requires HTTPS on port 443 for {host}."
            ),
            SsrfBlockReason::FakeIpInvalidConfiguration(detail) => write!(
                f,
                "SSRF blocked: {host} resolves to fake-IP address {addrs}, but the local \
                 [web_fetch] configuration is invalid: {detail}"
            ),
            SsrfBlockReason::FakeIpUnsupportedAnswer => write!(
                f,
                "SSRF blocked: {host} resolves to {addrs}, which looks like fake-IP DNS from \
                 a local VPN/proxy. Only answers made entirely of IPv4 fake addresses in {v4} \
                 can be allowed; IPv6 fake-IP ranges such as {v6} and answers mixing fake \
                 and real addresses are not supported. Tell the user; do not change their \
                 configuration on their behalf.",
                v4 = fake_ip::FAKE_IP_RANGE,
                v6 = fake_ip::FAKE_IPV6_RANGE,
            ),
            SsrfBlockReason::FakeIpDohUnavailable(detail) => write!(
                f,
                "SSRF blocked: {host} resolves to fake-IP address {addrs}, and no configured \
                 DoH resolver returned a usable response ({detail}), so the host could not be screened. The user can configure a reachable endpoint in [web_fetch] \
                 doh_resolvers of their user-level runtime.toml."
            ),
            SsrfBlockReason::FakeIpNoDohAnswer => write!(
                f,
                "SSRF blocked: {host} resolves to fake-IP address {addrs}, but DoH returned \
                 no address for it, so the host could not be screened."
            ),
            SsrfBlockReason::FakeIpRealAddressPrivate(real) => write!(
                f,
                "SSRF blocked: {host} resolves to fake-IP address {addrs}, and the DoH response \
                 contains a private/internal address ({real})",
                real = join_ips(real),
            ),
        }
    }
}

fn join_ips(addrs: &[IpAddr]) -> String {
    addrs
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(", ")
}

// ─── Configuration ───────────────────────────────────────────────────────────

#[derive(Debug, Clone)]
pub struct FetchConfig {
    pub format: OutputFormat,
    pub max_content: usize,
    pub timeout: Duration,
    pub max_links: usize,
    /// When true, skip HTTP→HTTPS upgrade (for known HTTP-only origins).
    pub allow_http: bool,
}

impl Default for FetchConfig {
    fn default() -> Self {
        Self {
            format: OutputFormat::Markdown,
            max_content: DEFAULT_CONTENT_BYTES,
            timeout: Duration::from_secs(30),
            max_links: 25,
            allow_http: false,
        }
    }
}

impl FetchConfig {
    fn from_args(args: &Value) -> Result<(String, Self), FetchError> {
        let url = args
            .get("url")
            .and_then(Value::as_str)
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| FetchError::Validation("Missing 'url' parameter".into()))?;

        let format = OutputFormat::parse(args.get("format").and_then(Value::as_str))
            .map_err(FetchError::Validation)?;

        let max_content = args
            .get("max_content")
            .or_else(|| args.get("max_bytes"))
            .and_then(Value::as_u64)
            .unwrap_or(DEFAULT_CONTENT_BYTES as u64)
            .min(MAX_CONTENT_BYTES as u64) as usize;

        let timeout_secs = args.get("timeout").and_then(Value::as_u64).unwrap_or(30);

        let max_links = args.get("max_links").and_then(Value::as_u64).unwrap_or(25) as usize;

        let allow_http = args
            .get("allow_http")
            .and_then(Value::as_bool)
            .unwrap_or(false);

        Ok((
            url,
            Self {
                format,
                max_content,
                timeout: Duration::from_secs(timeout_secs),
                max_links,
                allow_http,
            },
        ))
    }
}

// ─── Cache ───────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Hash, PartialEq, Eq)]
struct CacheKey {
    scope: String,
    transport: FetchTransport,
    url: String,
    format: OutputFormat,
    max_links: usize,
}

struct CacheEntry {
    result: Arc<FetchResult>,
    /// Number of content bytes retained before the serialized truncation
    /// marker. This lets callers project one bounded cached result into
    /// smaller limits without parsing presentation text.
    content_limit: usize,
    inserted_at: Instant,
}

struct Cache {
    entries: Vec<(CacheKey, CacheEntry)>,
    max_entries: usize,
    ttl: Duration,
}

impl Cache {
    fn new(max_entries: usize, ttl: Duration) -> Self {
        Self {
            entries: Vec::with_capacity(max_entries),
            max_entries,
            ttl,
        }
    }

    fn get_with_limit(&mut self, key: &CacheKey) -> Option<(Arc<FetchResult>, usize)> {
        let now = Instant::now();
        self.entries
            .retain(|(_, e)| now.duration_since(e.inserted_at) < self.ttl);
        self.entries
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, e)| (Arc::clone(&e.result), e.content_limit))
    }

    #[cfg(test)]
    fn get(&mut self, key: &CacheKey) -> Option<Arc<FetchResult>> {
        self.get_with_limit(key).map(|(result, _)| result)
    }

    #[cfg(test)]
    fn put(&mut self, key: CacheKey, result: Arc<FetchResult>) {
        self.put_with_limit(key, result, usize::MAX);
    }

    fn put_with_limit(&mut self, key: CacheKey, result: Arc<FetchResult>, content_limit: usize) {
        if self.entries.len() >= self.max_entries {
            self.entries.remove(0);
        }
        self.entries.push((
            key,
            CacheEntry {
                result,
                content_limit,
                inserted_at: Instant::now(),
            },
        ));
    }
}

static CACHE: OnceLock<Arc<Mutex<Cache>>> = OnceLock::new();

fn shared_cache() -> &'static Arc<Mutex<Cache>> {
    CACHE.get_or_init(|| Arc::new(Mutex::new(Cache::new(64, Duration::from_secs(15 * 60)))))
}

// ─── Constants ───────────────────────────────────────────────────────────────

/// A fetched page is evidence for the model, not an archive. Keep one
/// bounded representation in the process cache and cap caller-controlled
/// output so a single page cannot inflate every later model round.
/// The default is intentionally below the runtime's persisted-tool-result
/// boundary; callers that need a long document can opt into a larger window.
const DEFAULT_CONTENT_BYTES: usize = 24 * 1024;
const CACHE_CONTENT_BYTES: usize = 128 * 1024;
const MAX_CONTENT_BYTES: usize = CACHE_CONTENT_BYTES;
const MAX_DOWNLOAD_BYTES: usize = 2 * 1024 * 1024;
const MAX_REDIRECTS: usize = 5;
const MAX_URL_LENGTH: usize = 4096;
const USER_AGENT: &str = "astra/1.0 (web-fetch)";
const MAX_WALK_DEPTH: usize = 256;

// ─── Entry Point ─────────────────────────────────────────────────────────────

/// One result contract for CLI, Server, User Runner and search. The total
/// deadline covers DNS, redirects and body reads, not just individual sends.
pub async fn fetch_with_cache_scope(
    args: &Value,
    cache_scope: &str,
    network: &FetchNetwork,
) -> ToolResult {
    let timeout = Duration::from_secs(args.get("timeout").and_then(Value::as_u64).unwrap_or(30));
    let result = tokio::time::timeout(timeout, fetch_inner(args, cache_scope, network))
        .await
        .unwrap_or_else(|_| Err(FetchError::Timeout("Total fetch deadline exceeded".into())));
    render_fetch_result(result, network)
}

fn render_fetch_result(
    mut result: Result<Arc<FetchResult>, FetchError>,
    network: &FetchNetwork,
) -> ToolResult {
    if let Err(FetchError::SsrfBlocked(block)) = &mut result {
        if network.transport == FetchTransport::DirectPinned
            && matches!(
                block.reason,
                SsrfBlockReason::FakeIpNotEnabled | SsrfBlockReason::FakeIpUnsupportedAnswer
            )
        {
            block.reason = SsrfBlockReason::PrivateAddress;
        } else if block.reason == SsrfBlockReason::FakeIpNotEnabled
            && let Err(detail) = &network.fake_ip
        {
            block.reason = SsrfBlockReason::FakeIpInvalidConfiguration(detail.clone());
        }
    }
    let transport = network.transport();
    use astra_core::{ErrorKind, ToolFailureEvidence};
    let (kind, detail, response) = match result {
        Ok(result) if result.status < 400 => {
            return ToolResult::text(
                serde_json::to_string(&*result).expect("serializable fetch result"),
            );
        }
        Ok(result) => {
            let kind = match result.status {
                401 => ErrorKind::Auth,
                // A forbidden response can represent permission, throttling,
                // or another policy at the origin. Status alone cannot tell.
                403 => ErrorKind::Unknown,
                404 | 410 => ErrorKind::ToolNotFound,
                429 => ErrorKind::RateLimit,
                500..=599 => ErrorKind::ServerError,
                _ => ErrorKind::InvalidRequest,
            };
            (
                kind,
                format!("HTTP {}", result.status),
                serde_json::to_value(&*result).ok(),
            )
        }
        Err(error) => {
            let kind = match &error {
                FetchError::Validation(_) => ErrorKind::ToolInvalidArgs,
                FetchError::Network(_) => ErrorKind::Network,
                FetchError::Timeout(_) => ErrorKind::ToolTimeout,
                FetchError::SsrfBlocked(_) => ErrorKind::PolicyDenied,
            };
            (kind, error.to_string(), None)
        }
    };
    ToolResult::error(
        serde_json::json!({
            "error": detail, "error_kind": kind.as_str(),
            "transport": transport, "response": response,
        })
        .to_string(),
    )
    .with_failure_evidence(ToolFailureEvidence::from_error_kind(kind))
}

async fn fetch_inner(
    args: &Value,
    cache_scope: &str,
    network: &FetchNetwork,
) -> Result<Arc<FetchResult>, FetchError> {
    let transport = network.transport();
    let fake_ip = network.fake_ip.as_ref().ok().and_then(Option::as_deref);
    // A public URL can redirect to a VPN-selected destination. Never reuse
    // that body in another permission mode, even after a network change.
    let cacheable = !cache_scope.is_empty() && !fake_ip.is_some_and(FakeIpPolicy::trusts_vpn);
    let (raw_url, config) = FetchConfig::from_args(args)?;
    let url = if config.allow_http {
        raw_url.clone()
    } else {
        upgrade_scheme(&raw_url)
    };
    validate_url(&url)?;
    // Validate before the cache lookup so a cached body is never served for a
    // host that is now blocked. A cache miss pins the first hop to these
    // addresses; redirects are resolved and validated per hop.
    let first_hop = resolve_and_validate_host(&url, fake_ip).await?;

    let cache_key = CacheKey {
        scope: cache_scope.to_string(),
        transport,
        url: url.clone(),
        format: config.format,
        max_links: config.max_links,
    };

    if cacheable {
        let mut cache = shared_cache().lock().await;
        if let Some((cached, content_limit)) = cache.get_with_limit(&cache_key)
            && let Some(projected) =
                project_cached_result(&cached, content_limit, config.max_content, true)
        {
            return Ok(Arc::new(projected));
        }
    }

    let start = Instant::now();
    let (status, final_url, content_type, body) =
        fetch_reqwest(&url, first_hop, config.timeout, transport, fake_ip).await?;
    // Store one bounded representation independent of the caller's requested
    // slice. A later model round asking for 8k after an initial 3k read can
    // reuse the same network response; only the returned projection changes.
    let cache_config = FetchConfig {
        max_content: CACHE_CONTENT_BYTES,
        ..config.clone()
    };
    let result = transform(
        &url,
        final_url.as_deref(),
        status,
        &content_type,
        &body,
        &cache_config,
        start.elapsed(),
    );

    if status < 400 && cacheable {
        let mut for_cache = result.clone();
        for_cache.cached = true;
        let cache_arc = Arc::new(for_cache);
        let mut cache = shared_cache().lock().await;
        cache.put_with_limit(cache_key, cache_arc, CACHE_CONTENT_BYTES);
    }

    let projected = project_cached_result(&result, CACHE_CONTENT_BYTES, config.max_content, false)
        .expect("fresh result is always projectable within the bounded content limit");
    Ok(Arc::new(projected))
}

/// Project the bounded cache representation into the caller's requested
/// content window. The cache keeps structured metadata and the retained byte
/// limit, so this never needs to inspect or match a presentation marker.
fn project_cached_result(
    cached: &FetchResult,
    content_limit: usize,
    requested_max_content: usize,
    cache_hit: bool,
) -> Option<FetchResult> {
    let available = floor_char_boundary(&cached.content, cached.content.len().min(content_limit));
    let requested = floor_char_boundary(&cached.content[..available], requested_max_content);
    let complete = !cached.truncated && cached.content_length <= requested;
    let truncated = !complete;
    let content = if truncated {
        format!(
            "{}\n\n[…truncated — showing {} of {} chars]",
            &cached.content[..requested],
            requested,
            cached.content_length
        )
    } else {
        cached.content[..requested].to_string()
    };
    let mut projected = cached.clone();
    projected.content = content;
    projected.truncated = truncated;
    projected.cached = cache_hit;
    projected.elapsed_ms = if cache_hit { 0 } else { cached.elapsed_ms };
    Some(projected)
}

fn floor_char_boundary(value: &str, max_bytes: usize) -> usize {
    if max_bytes >= value.len() {
        return value.len();
    }
    value
        .char_indices()
        .take_while(|(index, _)| *index <= max_bytes)
        .last()
        .map(|(index, _)| index)
        .unwrap_or(0)
}

// ─── URL Validation ──────────────────────────────────────────────────────────

/// Upgrade http:// to https://. Preserves non-standard ports.
fn upgrade_scheme(url: &str) -> String {
    let Ok(mut parsed) = url::Url::parse(url) else {
        return url.to_string();
    };
    if parsed.scheme() == "http" {
        let _ = parsed.set_scheme("https");
        // If port was explicitly 80 (default for http), remove it for https
        if parsed.port() == Some(80) {
            let _ = parsed.set_port(None);
        }
    }
    parsed.to_string()
}

fn validate_url(url: &str) -> Result<(), FetchError> {
    if url.len() > MAX_URL_LENGTH {
        return Err(FetchError::Validation(format!(
            "URL exceeds {MAX_URL_LENGTH} chars"
        )));
    }

    let parsed =
        url::Url::parse(url).map_err(|e| FetchError::Validation(format!("Invalid URL: {e}")))?;

    match parsed.scheme() {
        "http" | "https" => {}
        s => return Err(FetchError::Validation(format!("Unsupported scheme '{s}'"))),
    }

    // Reject URLs with userinfo (e.g. https://evil.com@internal-host/)
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(FetchError::Validation(
            "URLs with userinfo (user:pass@) are not allowed".into(),
        ));
    }

    let host = parsed
        .host_str()
        .ok_or_else(|| FetchError::Validation("URL has no host".into()))?;

    if is_private_host(host) {
        return Err(FetchError::ssrf(
            host,
            Vec::new(),
            SsrfBlockReason::PrivateAddress,
        ));
    }

    Ok(())
}

/// Resolve DNS and validate ALL returned addresses are public.
/// Returns the validated addresses so callers can pin them for the connection,
/// preventing DNS rebinding (where a second resolution returns a different IP).
async fn resolve_and_validate_host(
    url: &str,
    fake_ip: Option<&FakeIpPolicy>,
) -> Result<Vec<SocketAddr>, FetchError> {
    let parsed =
        url::Url::parse(url).map_err(|e| FetchError::Validation(format!("Invalid URL: {e}")))?;
    let host = parsed
        .host_str()
        .ok_or_else(|| FetchError::Validation("URL has no host".into()))?;

    let port = parsed
        .port_or_known_default()
        .ok_or_else(|| FetchError::Validation("URL has no port for scheme".into()))?;

    // If host is already an IP literal, validate directly. A literal fake-IP
    // address has no hostname to verify, so it is never admitted.
    if let Ok(ip) = host.parse::<IpAddr>() {
        if is_private_ip(ip) {
            return Err(FetchError::ssrf(
                host,
                Vec::new(),
                SsrfBlockReason::PrivateAddress,
            ));
        }
        return Ok(vec![SocketAddr::new(ip, port)]);
    }

    let addrs: Vec<SocketAddr> = tokio::net::lookup_host((host, port))
        .await
        .map_err(|e| FetchError::Network(format!("DNS lookup failed for {host}: {e}")))?
        .collect();

    if addrs.is_empty() {
        return Err(FetchError::Network(format!(
            "DNS lookup returned no addresses for {host}"
        )));
    }

    validate_resolved_target(host, addrs, fake_ip, parsed.scheme()).await
}

/// Admit public answers. Private answers are blocked unless every one lies in
/// the user's IPv4 fake-IP range, the user relaxed the boundary for such
/// answers, and the selected policy admits them. The pinned connection uses the fake
/// addresses, so the local VPN, not this check, picks the real destination.
async fn validate_resolved_target(
    host: &str,
    addrs: Vec<SocketAddr>,
    fake_ip: Option<&FakeIpPolicy>,
    scheme: &str,
) -> Result<Vec<SocketAddr>, FetchError> {
    let ips: Vec<IpAddr> = addrs.iter().map(SocketAddr::ip).collect();
    if !ips.iter().copied().any(is_private_ip) {
        return Ok(addrs);
    }
    let ipv4_fake = |ip: &IpAddr| match (ip, fake_ip) {
        (IpAddr::V4(_), Some(policy)) => policy.contains(*ip),
        (IpAddr::V4(v4), None) => fake_ip::FAKE_IP_RANGE.contains(v4),
        (IpAddr::V6(_), _) => false,
    };
    let reason = if ips.iter().all(ipv4_fake) {
        match fake_ip {
            Some(policy)
                if policy.trusts_vpn()
                    && (!host.trim_end_matches('.').contains('.')
                        || is_private_host(host.trim_end_matches('.'))) =>
            {
                SsrfBlockReason::PrivateAddress
            }
            Some(policy)
                if policy.trusts_vpn()
                    && (scheme != "https" || addrs.iter().any(|addr| addr.port() != 443)) =>
            {
                SsrfBlockReason::LocalVpnRequiresHttps
            }
            Some(policy) => match policy.screen(host).await {
                Ok(()) => return Ok(addrs),
                Err(reason) => reason,
            },
            None => SsrfBlockReason::FakeIpNotEnabled,
        }
    } else if ips
        .iter()
        .all(|ip| ipv4_fake(ip) || fake_ip::is_ipv6_fake_candidate(*ip) || !is_private_ip(*ip))
    {
        SsrfBlockReason::FakeIpUnsupportedAnswer
    } else {
        SsrfBlockReason::PrivateAddress
    };
    Err(FetchError::ssrf(host, ips, reason))
}

fn is_private_host(host: &str) -> bool {
    let host_clean = host.trim_start_matches('[').trim_end_matches(']');

    // Reject percent-encoded hosts (possible bypass)
    if host_clean.contains('%') {
        return true;
    }

    if let Ok(ip) = host_clean.parse::<IpAddr>() {
        return is_private_ip(ip);
    }

    let lower = host_clean.to_ascii_lowercase();
    matches!(
        lower.as_str(),
        "localhost"
            | "localhost.localdomain"
            | "metadata.google.internal"
            | "metadata"
            | "instance-data"
    ) || lower.ends_with(".localhost")
        || lower.ends_with(".local")
        || lower.ends_with(".internal")
        || lower.ends_with(".metadata")
}

fn is_private_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_private_ipv4(v4),
        IpAddr::V6(v6) => {
            v6.is_loopback()
                || v6.is_unspecified()
                || v6.is_multicast()
                // ULA fc00::/7
                || matches!(v6.segments()[0] & 0xfe00, 0xfc00)
                // Link-local fe80::/10
                || matches!(v6.segments()[0] & 0xffc0, 0xfe80)
                // IPv4-mapped ::ffff:x.x.x.x
                || v6.to_ipv4_mapped().is_some_and(is_private_ipv4)
                // NAT64 well-known prefix 64:ff9b::/96
                || (v6.segments()[0] == 0x0064
                    && v6.segments()[1] == 0xff9b
                    && v6.segments()[2] == 0
                    && v6.segments()[3] == 0
                    && v6.segments()[4] == 0
                    && v6.segments()[5] == 0
                    && is_private_ipv4(Ipv4Addr::new(
                        (v6.segments()[6] >> 8) as u8,
                        v6.segments()[6] as u8,
                        (v6.segments()[7] >> 8) as u8,
                        v6.segments()[7] as u8,
                    )))
                || NOT_GLOBALLY_REACHABLE_IPV6
                    .iter()
                    .any(|range| range.contains(&v6))
        }
    }
}

/// IANA IPv6 special-purpose blocks marked not globally reachable that the
/// checks above do not already cover. `2001:2::/48` is also the IPv6 fake-IP
/// range in sing-box's documented configuration.
const NOT_GLOBALLY_REACHABLE_IPV6: [Ipv6Net; 8] = [
    Ipv6Net::new_assert(Ipv6Addr::new(0x0064, 0xff9b, 1, 0, 0, 0, 0, 0), 48), // local-use NAT64 (RFC 8215)
    Ipv6Net::new_assert(Ipv6Addr::new(0x0100, 0, 0, 0, 0, 0, 0, 0), 64), // discard-only (RFC 6666)
    Ipv6Net::new_assert(Ipv6Addr::new(0x0100, 0, 0, 1, 0, 0, 0, 0), 64), // dummy prefix (RFC 9780)
    fake_ip::FAKE_IPV6_RANGE,                                            // benchmarking (RFC 5180)
    Ipv6Net::new_assert(Ipv6Addr::new(0x2001, 0x0db8, 0, 0, 0, 0, 0, 0), 32), // documentation (RFC 3849)
    Ipv6Net::new_assert(Ipv6Addr::new(0x3fff, 0, 0, 0, 0, 0, 0, 0), 20), // documentation (RFC 9637)
    Ipv6Net::new_assert(Ipv6Addr::new(0x5f00, 0, 0, 0, 0, 0, 0, 0), 16), // SRv6 SIDs (RFC 9602)
    Ipv6Net::new_assert(Ipv6Addr::new(0xfec0, 0, 0, 0, 0, 0, 0, 0), 10), // deprecated site-local (RFC 3879)
];

fn is_private_ipv4(v4: Ipv4Addr) -> bool {
    let octets = v4.octets();
    v4.is_loopback()
        || v4.is_private()
        || v4.is_link_local()
        || octets[0] == 0 // This network (RFC 1122), including 0.0.0.0.
        || v4.is_broadcast()
        || v4.is_multicast()
        // CGNAT / Shared Address Space (RFC 6598)
        || (octets[0] == 100 && (octets[1] & 0xC0) == 64) // 100.64.0.0/10
        // Protocol assignments (RFC 6890)
        || (octets[0] == 192 && octets[1] == 0 && octets[2] == 0) // 192.0.0.0/24
        // Documentation TEST-NET-1 (RFC 5737)
        || (octets[0] == 192 && octets[1] == 0 && octets[2] == 2) // 192.0.2.0/24
        // Benchmarking (RFC 2544)
        || (octets[0] == 198 && (octets[1] & 0xFE) == 18) // 198.18.0.0/15
        // Documentation TEST-NET-2 (RFC 5737)
        || (octets[0] == 198 && octets[1] == 51 && octets[2] == 100) // 198.51.100.0/24
        // Documentation TEST-NET-3 (RFC 5737)
        || (octets[0] == 203 && octets[1] == 0 && octets[2] == 113) // 203.0.113.0/24
        // Reserved for future use (RFC 1112)
        || (octets[0] & 0xF0) == 240 // 240.0.0.0/4
}

// ─── HTTP Fetch ──────────────────────────────────────────────────────────────

/// `first_hop` is the validated address set for `url`; every redirect hop is
/// resolved and validated again.
async fn fetch_reqwest(
    url: &str,
    first_hop: Vec<SocketAddr>,
    timeout: Duration,
    transport: FetchTransport,
    fake_ip: Option<&FakeIpPolicy>,
) -> Result<(u16, Option<String>, String, String), FetchError> {
    let mut current = url.to_string();
    let mut final_url = None;
    let mut first_hop = Some(first_hop);

    for redirect_count in 0..=MAX_REDIRECTS {
        validate_url(&current)?;
        // Resolve DNS and validate ALL IPs are public; pin them for the connection.
        let resolved = match first_hop.take() {
            Some(resolved) => resolved,
            None => resolve_and_validate_host(&current, fake_ip).await?,
        };
        let parsed = url::Url::parse(&current)
            .map_err(|e| FetchError::Validation(format!("Invalid URL: {e}")))?;
        let host = parsed.host_str().unwrap_or_default().to_string();

        // Build a per-hop client that pins the DNS resolution to prevent rebinding.
        // reqwest's `resolve()` overrides its internal DNS for this host.
        let builder = match transport {
            FetchTransport::DirectPinned => reqwest::Client::builder().no_proxy(),
            FetchTransport::LocalEnvironment => {
                astra_core::net::client_builder_for_target(&current)
            }
        };
        let mut builder = builder
            .timeout(timeout)
            .connect_timeout(Duration::from_secs(10))
            .redirect(reqwest::redirect::Policy::none())
            .user_agent(USER_AGENT);

        // Pin the complete validated address set in one override. Calling
        // `resolve()` repeatedly would replace the previous override, leaving
        // only the final DNS answer (often an unreachable IPv6 address on an
        // otherwise IPv4-capable host).
        builder = builder.resolve_to_addrs(&host, &resolved);

        let pinned_client = builder
            .build()
            .map_err(|e| FetchError::Network(format!("HTTP client init failed: {e}")))?;

        let mut resp = tokio::time::timeout(timeout, async {
            pinned_client
                .get(&current)
                .header(
                    "Accept",
                    "text/html,application/xhtml+xml,application/json,text/plain;q=0.9,*/*;q=0.8",
                )
                .send()
                .await
        })
        .await
        .map_err(|_| FetchError::Timeout(format!("Request timed out after {timeout:?}")))?
        .map_err(|e| transport_error(e, "HTTP request"))?;

        let status = resp.status();
        if status.is_redirection()
            && let Some(location) = resp.headers().get(header::LOCATION)
        {
            if redirect_count >= MAX_REDIRECTS {
                return Err(FetchError::Network(format!(
                    "Too many redirects (>{MAX_REDIRECTS})"
                )));
            }
            let location = location.to_str().map_err(|e| {
                FetchError::Network(format!("Invalid redirect Location header: {e}"))
            })?;
            let next = resolve_url(&current, location).ok_or_else(|| {
                FetchError::Network(format!("Invalid redirect Location: {location}"))
            })?;
            validate_url(&next)?;
            final_url = Some(next.clone());
            current = next;
            continue;
        }

        let content_type = resp
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("text/html")
            .to_string();

        let body = if is_binary_content_type(&content_type.to_lowercase()) {
            String::new()
        } else {
            read_limited_body(&mut resp).await?
        };

        return Ok((status.as_u16(), final_url, content_type, body));
    }

    Err(FetchError::Network(format!(
        "Too many redirects (>{MAX_REDIRECTS})"
    )))
}

fn transport_error(error: reqwest::Error, stage: &str) -> FetchError {
    if error.is_timeout() {
        FetchError::Timeout(format!("{stage} timed out"))
    } else {
        // Preserve typed cause without retaining query-bearing error URLs.
        FetchError::Network(format!("{stage} failed: {}", error.without_url()))
    }
}

async fn read_limited_body(resp: &mut reqwest::Response) -> Result<String, FetchError> {
    let mut bytes = Vec::new();
    while let Some(chunk) = resp
        .chunk()
        .await
        .map_err(|e| transport_error(e, "HTTP body read"))?
    {
        let remaining = MAX_DOWNLOAD_BYTES.saturating_sub(bytes.len());
        if remaining == 0 {
            break;
        }
        if chunk.len() > remaining {
            bytes.extend_from_slice(&chunk[..remaining]);
            break;
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(String::from_utf8_lossy(&bytes).into_owned())
}

// ─── Content Transformation ──────────────────────────────────────────────────

fn transform(
    url: &str,
    final_url: Option<&str>,
    status: u16,
    content_type: &str,
    body: &str,
    config: &FetchConfig,
    elapsed: Duration,
) -> FetchResult {
    let ct = content_type.to_lowercase();

    let base = FetchResult {
        url: url.to_string(),
        final_url: final_url.map(String::from),
        status,
        content_type: content_type.to_string(),
        metadata: PageMetadata::default(),
        content: String::new(),
        links: vec![],
        content_length: 0,
        truncated: false,
        cached: false,
        elapsed_ms: elapsed.as_millis().min(u64::MAX as u128) as u64,
    };

    if is_binary_content_type(&ct) {
        return FetchResult {
            content: format!("[Binary content: {content_type}]"),
            ..base
        };
    }

    if ct.contains("application/json") || ct.contains("application/ld+json") {
        let (content, truncated) = truncate(body, config.max_content);
        return FetchResult {
            content,
            content_length: body.len(),
            truncated,
            ..base
        };
    }

    if ct.contains("text/html") || ct.contains("application/xhtml") {
        let doc = scraper::Html::parse_document(body);
        let effective_base = final_url.unwrap_or(url);
        let metadata = extract_metadata(&doc, effective_base);
        let links = extract_links(&doc, effective_base, config.max_links);
        let extracted = match config.format {
            OutputFormat::Markdown => to_markdown(&doc, effective_base),
            OutputFormat::Text => to_text(&doc),
        };
        let (content, truncated) = truncate(&extracted, config.max_content);
        return FetchResult {
            metadata,
            content,
            links,
            content_length: extracted.len(),
            truncated,
            ..base
        };
    }

    // Plain text fallback
    let (content, truncated) = truncate(body, config.max_content);
    FetchResult {
        content,
        content_length: body.len(),
        truncated,
        ..base
    }
}

fn is_binary_content_type(ct: &str) -> bool {
    ct.starts_with("image/")
        || ct.starts_with("audio/")
        || ct.starts_with("video/")
        || ct.contains("application/pdf")
        || ct.contains("application/zip")
        || ct.contains("application/octet-stream")
        || ct.contains("application/gzip")
}

fn truncate(content: &str, max: usize) -> (String, bool) {
    if content.len() <= max {
        return (content.to_string(), false);
    }
    let end = content.floor_char_boundary(max);
    (
        format!(
            "{}\n\n[…truncated — showing {} of {} chars]",
            &content[..end],
            end,
            content.len()
        ),
        true,
    )
}

// ─── Submodules (inline for single-file simplicity) ──────────────────────────

mod convert {
    use super::MAX_WALK_DEPTH;
    use scraper::Selector;

    pub fn to_markdown(doc: &scraper::Html, base_url: &str) -> String {
        let root = doc.root_element();
        let content_root = find_content_element(&root).unwrap_or(root);
        let mut out = String::new();
        walk_md(&content_root, base_url, &mut out, &MdState::default(), 0);
        normalize_blank_lines(&out)
    }

    pub fn to_text(doc: &scraper::Html) -> String {
        let root = doc.root_element();
        let mut out = String::new();
        walk_text(&root, &mut out, 0);
        normalize_blank_lines(&out)
    }

    #[derive(Default, Clone)]
    struct MdState {
        in_pre: bool,
        list_depth: usize,
        ordered_counter: usize,
        is_ordered: bool,
    }

    fn walk_text(el: &scraper::ElementRef, out: &mut String, depth: usize) {
        if depth > MAX_WALK_DEPTH {
            return;
        }
        use scraper::node::Node;
        for child in el.children() {
            match child.value() {
                Node::Text(t) => {
                    let s = t.text.trim();
                    if !s.is_empty() {
                        if !out.is_empty() && !out.ends_with('\n') && !out.ends_with(' ') {
                            out.push(' ');
                        }
                        out.push_str(s);
                    }
                }
                Node::Element(e) => {
                    let tag = e.name();
                    if is_non_content(tag) {
                        continue;
                    }
                    let block = is_block(tag);
                    if block && !out.is_empty() && !out.ends_with('\n') {
                        out.push('\n');
                    }
                    if tag == "li" {
                        out.push_str("- ");
                    }
                    if let Some(child_el) = scraper::ElementRef::wrap(child) {
                        walk_text(&child_el, out, depth + 1);
                    }
                    if block {
                        out.push('\n');
                    }
                }
                _ => {}
            }
        }
    }

    fn walk_md(
        el: &scraper::ElementRef,
        base_url: &str,
        out: &mut String,
        state: &MdState,
        depth: usize,
    ) {
        if depth > MAX_WALK_DEPTH {
            return;
        }
        use scraper::node::Node;

        let mut li_counter: usize = state.ordered_counter;

        for child in el.children() {
            match child.value() {
                Node::Text(t) => {
                    if state.in_pre {
                        out.push_str(t.text.as_ref());
                    } else {
                        let s = t.text.trim();
                        if !s.is_empty() {
                            if !out.is_empty() && !out.ends_with('\n') && !out.ends_with(' ') {
                                out.push(' ');
                            }
                            out.push_str(s);
                        }
                    }
                }
                Node::Element(e) => {
                    let tag = e.name();
                    if is_non_content(tag) {
                        continue;
                    }
                    let child_el = match scraper::ElementRef::wrap(child) {
                        Some(r) => r,
                        None => continue,
                    };

                    match tag {
                        "h1" | "h2" | "h3" | "h4" | "h5" | "h6" => {
                            let level = tag[1..].parse::<usize>().unwrap_or(1);
                            ensure_blank_line(out);
                            out.push_str(&"#".repeat(level));
                            out.push(' ');
                            walk_md(&child_el, base_url, out, state, depth + 1);
                            out.push_str("\n\n");
                        }
                        "p" => {
                            ensure_blank_line(out);
                            walk_md(&child_el, base_url, out, state, depth + 1);
                            out.push_str("\n\n");
                        }
                        "a" => {
                            let href = e.attr("href").unwrap_or("");
                            if let Some(resolved) = super::resolve_visible_url(base_url, href) {
                                out.push('[');
                                let mark = out.len();
                                walk_md(&child_el, base_url, out, state, depth + 1);
                                trim_leading_space(out, mark);
                                out.push_str("](");
                                out.push_str(&resolved);
                                out.push(')');
                            } else {
                                walk_md(&child_el, base_url, out, state, depth + 1);
                            }
                        }
                        "strong" | "b" => {
                            out.push_str("**");
                            let mark = out.len();
                            walk_md(&child_el, base_url, out, state, depth + 1);
                            trim_leading_space(out, mark);
                            out.push_str("**");
                        }
                        "em" | "i" => {
                            out.push('*');
                            let mark = out.len();
                            walk_md(&child_el, base_url, out, state, depth + 1);
                            trim_leading_space(out, mark);
                            out.push('*');
                        }
                        "code" if !state.in_pre => {
                            out.push('`');
                            let mark = out.len();
                            walk_md(&child_el, base_url, out, state, depth + 1);
                            trim_leading_space(out, mark);
                            out.push('`');
                        }
                        "pre" => {
                            ensure_blank_line(out);
                            let lang = detect_lang(&child_el);
                            out.push_str("```");
                            out.push_str(lang);
                            out.push('\n');
                            let pre_state = MdState {
                                in_pre: true,
                                ..state.clone()
                            };
                            walk_md(&child_el, base_url, out, &pre_state, depth + 1);
                            if !out.ends_with('\n') {
                                out.push('\n');
                            }
                            out.push_str("```\n\n");
                        }
                        "blockquote" => {
                            ensure_blank_line(out);
                            let mut inner = String::new();
                            walk_md(&child_el, base_url, &mut inner, state, depth + 1);
                            for line in inner.trim().lines() {
                                out.push_str("> ");
                                out.push_str(line);
                                out.push('\n');
                            }
                            out.push('\n');
                        }
                        "ul" => {
                            ensure_newline(out);
                            let child_state = MdState {
                                list_depth: state.list_depth + 1,
                                is_ordered: false,
                                ordered_counter: 0,
                                ..state.clone()
                            };
                            walk_md(&child_el, base_url, out, &child_state, depth + 1);
                            out.push('\n');
                        }
                        "ol" => {
                            ensure_newline(out);
                            let child_state = MdState {
                                list_depth: state.list_depth + 1,
                                is_ordered: true,
                                ordered_counter: 0,
                                ..state.clone()
                            };
                            walk_md(&child_el, base_url, out, &child_state, depth + 1);
                            out.push('\n');
                        }
                        "li" => {
                            let indent = "  ".repeat(state.list_depth.saturating_sub(1));
                            out.push_str(&indent);
                            if state.is_ordered {
                                li_counter += 1;
                                out.push_str(&format!("{li_counter}. "));
                            } else {
                                out.push_str("- ");
                            }
                            walk_md(&child_el, base_url, out, state, depth + 1);
                            ensure_newline(out);
                        }
                        "table" => {
                            ensure_blank_line(out);
                            render_table(&child_el, base_url, out, state, depth);
                            out.push('\n');
                        }
                        "br" => out.push('\n'),
                        "hr" => {
                            ensure_blank_line(out);
                            out.push_str("---\n\n");
                        }
                        "img" => {
                            let alt = e.attr("alt").unwrap_or("");
                            if let Some(src) = e.attr("src").filter(|s| !s.is_empty())
                                && let Some(resolved) = super::resolve_visible_url(base_url, src)
                            {
                                out.push_str(&format!("![{alt}]({resolved})"));
                            } else {
                                out.push_str(alt);
                            }
                        }
                        _ => walk_md(&child_el, base_url, out, state, depth + 1),
                    }
                }
                _ => {}
            }
        }
    }

    fn detect_lang<'a>(pre: &'a scraper::ElementRef<'a>) -> &'a str {
        Selector::parse("code")
            .ok()
            .and_then(|sel| pre.select(&sel).next())
            .and_then(|code| code.value().attr("class"))
            .and_then(|cls| {
                cls.split_whitespace().find(|c| {
                    c.starts_with("language-")
                        || c.starts_with("lang-")
                        || c.starts_with("highlight-")
                })
            })
            .map(|c| {
                c.trim_start_matches("language-")
                    .trim_start_matches("lang-")
                    .trim_start_matches("highlight-")
            })
            .unwrap_or("")
    }

    fn render_table(
        table: &scraper::ElementRef,
        base_url: &str,
        out: &mut String,
        state: &MdState,
        depth: usize,
    ) {
        let row_sel = match Selector::parse("tr") {
            Ok(s) => s,
            Err(_) => return,
        };
        let cell_sel = match Selector::parse("th, td") {
            Ok(s) => s,
            Err(_) => return,
        };

        let mut rows: Vec<Vec<String>> = Vec::new();
        for row in table.select(&row_sel) {
            let cells: Vec<String> = row
                .select(&cell_sel)
                .map(|cell| {
                    let mut s = String::new();
                    walk_md(&cell, base_url, &mut s, state, depth + 1);
                    s.trim().replace('|', "\\|").to_string()
                })
                .collect();
            if !cells.is_empty() {
                rows.push(cells);
            }
        }
        if rows.is_empty() {
            return;
        }

        let cols = rows.iter().map(|r| r.len()).max().unwrap_or(0);
        for row in &mut rows {
            row.resize(cols, String::new());
        }

        out.push_str("| ");
        out.push_str(&rows[0].join(" | "));
        out.push_str(" |\n|");
        for _ in 0..cols {
            out.push_str(" --- |");
        }
        out.push('\n');
        for row in rows.iter().skip(1) {
            out.push_str("| ");
            out.push_str(&row.join(" | "));
            out.push_str(" |\n");
        }
    }

    fn find_content_element<'a>(
        root: &'a scraper::ElementRef<'a>,
    ) -> Option<scraper::ElementRef<'a>> {
        for sel_str in ["main", "article", r#"[role="main"]"#] {
            if let Ok(sel) = Selector::parse(sel_str)
                && let Some(el) = root.select(&sel).next()
            {
                return Some(el);
            }
        }
        Selector::parse("body")
            .ok()
            .and_then(|sel| root.select(&sel).next())
    }

    fn is_non_content(tag: &str) -> bool {
        matches!(
            tag,
            "script" | "style" | "noscript" | "svg" | "nav" | "footer" | "aside" | "iframe"
        )
    }

    fn is_block(tag: &str) -> bool {
        matches!(
            tag,
            "p" | "div"
                | "h1"
                | "h2"
                | "h3"
                | "h4"
                | "h5"
                | "h6"
                | "li"
                | "tr"
                | "br"
                | "hr"
                | "blockquote"
                | "pre"
                | "section"
                | "article"
                | "main"
                | "ul"
                | "ol"
                | "table"
        )
    }

    fn ensure_newline(out: &mut String) {
        if !out.is_empty() && !out.ends_with('\n') {
            out.push('\n');
        }
    }

    fn ensure_blank_line(out: &mut String) {
        if out.is_empty() {
            return;
        }
        if !out.ends_with('\n') {
            out.push_str("\n\n");
        } else if !out.ends_with("\n\n") {
            out.push('\n');
        }
    }

    fn trim_leading_space(out: &mut String, mark: usize) {
        if out.len() > mark && out.as_bytes()[mark] == b' ' {
            out.remove(mark);
        }
    }

    pub(super) fn normalize_blank_lines(s: &str) -> String {
        let mut out = String::with_capacity(s.len());
        let mut consecutive = 0u8;
        for line in s.lines() {
            if line.trim().is_empty() {
                consecutive += 1;
                if consecutive <= 2 {
                    out.push('\n');
                }
            } else {
                consecutive = 0;
                out.push_str(line);
                out.push('\n');
            }
        }
        out.trim_end().to_string()
    }
}

mod extract {
    use scraper::Selector;
    use serde::Serialize;
    use std::collections::HashSet;

    #[derive(Debug, Clone, Default, Serialize)]
    pub struct PageMetadata {
        #[serde(skip_serializing_if = "Option::is_none")]
        pub title: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        pub description: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        pub canonical_url: Option<String>,
    }

    #[derive(Debug, Clone, Serialize)]
    pub struct ExtractedLink {
        pub href: String,
        pub text: String,
    }

    pub fn extract_metadata(doc: &scraper::Html, base_url: &str) -> PageMetadata {
        let title = select_text(doc, "title");
        let description = meta_attr(doc, "name", "description")
            .or_else(|| meta_attr(doc, "property", "og:description"));
        let canonical_url = Selector::parse(r#"link[rel="canonical"]"#)
            .ok()
            .and_then(|sel| doc.select(&sel).next())
            .and_then(|el| el.value().attr("href"))
            .and_then(|href| super::resolve_visible_url(base_url, href));

        PageMetadata {
            title,
            description,
            canonical_url,
        }
    }

    pub fn extract_links(doc: &scraper::Html, base_url: &str, max: usize) -> Vec<ExtractedLink> {
        if max == 0 {
            return Vec::new();
        }
        let sel = match Selector::parse("a[href]") {
            Ok(s) => s,
            Err(_) => return vec![],
        };
        let mut semantic_links = Vec::new();
        let mut content_links = Vec::new();
        let mut chrome_links = Vec::new();
        let mut semantic_seen = HashSet::new();
        let mut content_seen = HashSet::new();
        let mut chrome_seen = HashSet::new();

        // One bounded DOM pass keeps extraction cheap for large pages while
        // making the ordering structural: semantic content first, then links
        // outside navigation chrome, then the remaining document links. No
        // domain names, URL patterns, or prompt text are inspected.
        for el in doc.select(&sel) {
            let navigation = is_navigation_link(el);
            let semantic = !navigation && is_semantic_content_link(el);
            let (target, target_seen) = if semantic {
                (&mut semantic_links, &mut semantic_seen)
            } else if navigation {
                (&mut chrome_links, &mut chrome_seen)
            } else {
                (&mut content_links, &mut content_seen)
            };
            if target.len() < max {
                append_link(target, target_seen, el, base_url);
            }
        }

        let mut seen = HashSet::new();
        let mut links = Vec::with_capacity(
            max.min(
                semantic_links
                    .len()
                    .saturating_add(content_links.len())
                    .saturating_add(chrome_links.len()),
            ),
        );
        for bucket in [&semantic_links, &content_links, &chrome_links] {
            for link in bucket {
                if links.len() >= max {
                    return links;
                }
                if seen.insert(link.href.clone()) {
                    links.push(link.clone());
                }
            }
        }
        links
    }

    fn is_semantic_content_link(el: scraper::ElementRef<'_>) -> bool {
        el.ancestors().any(|ancestor| {
            ancestor.value().as_element().is_some_and(|element| {
                element.name() == "main"
                    || element.name() == "article"
                    || element.attr("role") == Some("main")
            })
        })
    }

    fn is_navigation_link(el: scraper::ElementRef<'_>) -> bool {
        el.ancestors().any(|ancestor| {
            ancestor.value().as_element().is_some_and(|element| {
                matches!(element.name(), "header" | "nav" | "footer" | "aside")
            })
        })
    }

    fn append_link(
        links: &mut Vec<ExtractedLink>,
        seen: &mut HashSet<String>,
        el: scraper::ElementRef<'_>,
        base_url: &str,
    ) {
        let href = match el.value().attr("href") {
            Some(h) => h.trim(),
            None => return,
        };
        if href.is_empty() || href == "#" {
            return;
        }
        let resolved = match super::resolve_visible_url(base_url, href) {
            Some(u) => u,
            None => return,
        };
        if should_skip(&resolved) {
            return;
        }
        if !seen.insert(resolved.clone()) {
            return;
        }
        let text: String = el
            .text()
            .collect::<String>()
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        if text.is_empty() || text.len() > 200 {
            return;
        }
        links.push(ExtractedLink {
            href: resolved,
            text,
        });
    }

    fn select_text(doc: &scraper::Html, selector: &str) -> Option<String> {
        Selector::parse(selector)
            .ok()
            .and_then(|sel| doc.select(&sel).next())
            .map(|el| el.text().collect::<String>().trim().to_string())
            .filter(|s| !s.is_empty())
    }

    fn meta_attr(doc: &scraper::Html, attr_name: &str, attr_value: &str) -> Option<String> {
        let sel_str = format!(r#"meta[{attr_name}="{attr_value}"]"#);
        Selector::parse(&sel_str)
            .ok()
            .and_then(|sel| doc.select(&sel).next())
            .and_then(|el| el.value().attr("content"))
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
    }

    fn should_skip(href: &str) -> bool {
        href.starts_with("javascript:") || href.starts_with("mailto:") || href.starts_with("tel:")
    }
}

fn resolve_url(base: &str, href: &str) -> Option<String> {
    if href.starts_with("http://") || href.starts_with("https://") {
        return Some(href.to_string());
    }
    url::Url::parse(base)
        .ok()
        .and_then(|b| b.join(href).ok())
        .map(|u| u.to_string())
}

/// Inline data URLs are payloads rather than navigable links for text consumers.
fn resolve_visible_url(base: &str, href: &str) -> Option<String> {
    if href
        .trim_start()
        .get(..5)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("data:"))
    {
        return None;
    }
    let resolved = resolve_url(base, href)?;
    (!resolved.starts_with("data:")).then_some(resolved)
}

// ─── Tests ───────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn server_fake_ip_denial_does_not_suggest_a_local_opt_in() {
        for reason in [
            SsrfBlockReason::FakeIpNotEnabled,
            SsrfBlockReason::FakeIpUnsupportedAnswer,
        ] {
            let blocked =
                FetchError::ssrf("example.com", vec!["198.18.0.1".parse().unwrap()], reason);
            let result = render_fetch_result(Err(blocked), &FetchNetwork::direct_pinned());
            assert!(result.is_error);
            assert!(result.output.contains("private/internal"));
            assert!(!result.output.contains("allow_doh_screened"));
            assert!(!result.output.contains("can be allowed"));
        }
    }

    // ── SSRF Protection ───────────────────────────────────────────────

    #[test]
    fn blocks_localhost() {
        assert!(validate_url("http://localhost/secret").is_err());
        assert!(validate_url("http://127.0.0.1/admin").is_err());
        assert!(validate_url("http://[::1]/internal").is_err());
    }

    #[test]
    fn blocks_private_ips() {
        assert!(validate_url("http://10.0.0.1/api").is_err());
        assert!(validate_url("http://172.16.0.1/").is_err());
        assert!(validate_url("http://192.168.1.1/").is_err());
        assert!(validate_url("http://169.254.169.254/metadata").is_err());
    }

    #[test]
    fn blocks_private_ipv6_ranges() {
        assert!(validate_url("http://[fc00::1]/").is_err());
        assert!(validate_url("http://[fd12:3456::1]/").is_err());
        assert!(validate_url("http://[fe80::1]/").is_err());
        assert!(validate_url("http://[::ffff:127.0.0.1]/").is_err());
        assert!(validate_url("http://[::ffff:10.0.0.1]/").is_err());
    }

    #[test]
    fn blocks_internal_domains() {
        assert!(validate_url("http://service.local/api").is_err());
        assert!(validate_url("http://db.internal/query").is_err());
    }

    // ── P3-1: explicit SSRF regression guards ─────────────────────────────
    //
    // The review flagged that SSRF behavior was correct in code but not
    // covered by *explicit* regression tests matching the attack names
    // ("cloud metadata endpoint", "DNS rebinding target"). Add named
    // tests so future refactors can't accidentally regress.

    #[test]
    fn blocks_aws_metadata_endpoint() {
        // Classic cloud-metadata SSRF target.
        assert!(
            validate_url("http://169.254.169.254/latest/meta-data/iam/security-credentials/")
                .is_err()
        );
    }

    #[test]
    fn blocks_gcp_metadata_endpoint() {
        assert!(validate_url("http://metadata.google.internal/computeMetadata/v1/").is_err());
    }

    #[test]
    fn blocks_azure_metadata_endpoint() {
        // Azure IMDS also lives on 169.254.169.254.
        assert!(
            validate_url("http://169.254.169.254/metadata/instance?api-version=2021-02-01")
                .is_err()
        );
    }

    #[test]
    fn blocks_host_that_dns_would_resolve_to_private_ip() {
        // validate_url's synchronous guard catches the literal-IP form;
        // DNS rebinding (hostname → private IP) is caught asynchronously
        // in resolve_and_validate_host which pins the resolved IPs for
        // the actual connection. Assert the literal-IP form here.
        assert!(
            validate_url("http://127.0.0.1.nip.io/").is_ok(),
            "nip.io resolves 127.0.0.1.nip.io → 127.0.0.1; validate_url only inspects literal host, so this passes synchronously. DNS rebinding blocked at resolve_and_validate_host + pinned connection."
        );
        // Meanwhile a literal private IP is blocked immediately:
        assert!(validate_url("http://127.0.0.1/").is_err());
    }

    #[test]
    fn blocks_cgnat_and_reserved_ranges() {
        assert!(validate_url("http://0.0.0.1/").is_err());
        assert!(validate_url("http://0.255.255.255/").is_err());
        // CGNAT (RFC 6598)
        assert!(validate_url("http://100.64.0.1/").is_err());
        assert!(validate_url("http://100.127.255.254/").is_err());
        // Benchmarking (RFC 2544)
        assert!(validate_url("http://198.18.0.1/").is_err());
        assert!(validate_url("http://198.19.255.255/").is_err());
        // Documentation TEST-NET-2
        assert!(validate_url("http://198.51.100.1/").is_err());
        // Documentation TEST-NET-3
        assert!(validate_url("http://203.0.113.1/").is_err());
        // Future use 240.0.0.0/4
        assert!(validate_url("http://240.0.0.1/").is_err());
        assert!(validate_url("http://255.255.255.254/").is_err());
    }

    #[test]
    fn blocks_nat64_mapped_private_ipv6() {
        // NAT64 well-known prefix wrapping a private IPv4
        assert!(validate_url("http://[64:ff9b::127.0.0.1]/").is_err());
        assert!(validate_url("http://[64:ff9b::10.0.0.1]/").is_err());
        assert!(validate_url("http://[64:ff9b::0.0.0.1]/").is_err());
        assert!(validate_url("http://[::ffff:0.0.0.1]/").is_err());
        // NAT64 wrapping a public IP should pass
        assert!(validate_url("http://[64:ff9b::93.184.216.34]/").is_ok());
    }

    #[test]
    fn blocks_ipv6_special_purpose_ranges_that_are_not_globally_reachable() {
        for literal in [
            "64:ff9b:1::1",
            "100::1",
            "100:0:0:1::1",
            "2001:2::1",
            "2001:db8::1",
            "3fff::1",
            "5f00::1",
            "fec0::1",
        ] {
            assert!(
                validate_url(&format!("http://[{literal}]/")).is_err(),
                "{literal}"
            );
        }
        // Neighbouring globally reachable blocks stay allowed.
        for literal in ["2001:3::1", "2001:4860::8888", "2606:4700::1111"] {
            assert!(
                validate_url(&format!("http://[{literal}]/")).is_ok(),
                "{literal}"
            );
        }
    }

    #[tokio::test]
    async fn first_hop_reuses_validated_addresses_and_redirects_are_revalidated() {
        use wiremock::matchers::path;
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(path("/page"))
            .respond_with(ResponseTemplate::new(200).set_body_string("first hop"))
            .mount(&server)
            .await;
        Mock::given(path("/redirect"))
            .respond_with(
                ResponseTemplate::new(302)
                    .insert_header("location", format!("{}/page", server.uri())),
            )
            .mount(&server)
            .await;
        // `.example` never resolves to this server: the request can only reach
        // it through the pinned first-hop addresses, without another lookup.
        let pinned = vec![*server.address()];
        let (status, _, _, body) = fetch_reqwest(
            "http://first-hop.example/page",
            pinned.clone(),
            Duration::from_secs(5),
            FetchTransport::DirectPinned,
            None,
        )
        .await
        .unwrap();
        assert_eq!((status, body.as_str()), (200, "first hop"));

        // The redirect target is a new hop and goes through validation again.
        let error = fetch_reqwest(
            "http://first-hop.example/redirect",
            pinned,
            Duration::from_secs(5),
            FetchTransport::DirectPinned,
            None,
        )
        .await
        .unwrap_err();
        assert!(matches!(error, FetchError::SsrfBlocked(_)), "{error}");
    }

    #[test]
    fn blocks_userinfo_in_url() {
        assert!(validate_url("https://evil.com@internal.example.com/").is_err());
        assert!(validate_url("https://user:pass@example.com/").is_err());
    }

    #[test]
    fn blocks_percent_encoded_host() {
        assert!(validate_url("http://localhost%00.evil.com/").is_err());
    }

    #[test]
    fn allows_public_urls() {
        assert!(validate_url("https://example.com").is_ok());
        assert!(validate_url("https://docs.rs/scraper").is_ok());
        assert!(validate_url("http://93.184.216.34/").is_ok());
    }

    // ── URL Validation ────────────────────────────────────────────────

    #[test]
    fn rejects_bad_schemes() {
        assert!(validate_url("ftp://example.com").is_err());
        assert!(validate_url("file:///etc/passwd").is_err());
    }

    #[test]
    fn rejects_too_long_url() {
        let long = format!("https://x.com/{}", "a".repeat(5000));
        assert!(validate_url(&long).is_err());
    }

    #[test]
    fn rejects_malformed_urls() {
        assert!(validate_url("not a url").is_err());
        assert!(validate_url("").is_err());
    }

    // ── Format Parsing ────────────────────────────────────────────────

    #[test]
    fn format_valid() {
        assert_eq!(OutputFormat::parse(None).unwrap(), OutputFormat::Markdown);
        assert_eq!(
            OutputFormat::parse(Some("markdown")).unwrap(),
            OutputFormat::Markdown
        );
        assert_eq!(
            OutputFormat::parse(Some("text")).unwrap(),
            OutputFormat::Text
        );
    }

    #[test]
    fn format_invalid_returns_error() {
        assert!(OutputFormat::parse(Some("raw")).is_err());
        assert!(OutputFormat::parse(Some("markdwon")).is_err());
    }

    #[test]
    fn default_content_window_stays_below_persisted_tool_result_boundary() {
        let config = FetchConfig::from_args(&serde_json::json!({
            "url": "https://example.com"
        }))
        .expect("default fetch arguments");
        assert_eq!(config.1.max_content, DEFAULT_CONTENT_BYTES);
        assert!(
            std::hint::black_box(DEFAULT_CONTENT_BYTES) < 30_000,
            "default web evidence should stay inline; callers can opt into a larger window"
        );
    }

    // ── Ordered List Fix ──────────────────────────────────────────────

    #[test]
    fn ordered_list_numbers_correctly() {
        let doc = scraper::Html::parse_document(
            "<html><body><ol><li>A</li><li>B</li><li>C</li></ol></body></html>",
        );
        let md = to_markdown(&doc, "https://x.com");
        assert!(md.contains("1. A"), "got: {md}");
        assert!(md.contains("2. B"), "got: {md}");
        assert!(md.contains("3. C"), "got: {md}");
    }

    #[test]
    fn nested_lists() {
        let doc = scraper::Html::parse_document(
            "<html><body><ul><li>Top<ul><li>Nested</li></ul></li></ul></body></html>",
        );
        let md = to_markdown(&doc, "https://x.com");
        assert!(md.contains("- Top"), "got: {md}");
        assert!(md.contains("  - Nested"), "got: {md}");
    }

    // ── Depth Guard ───────────────────────────────────────────────────

    #[test]
    fn deeply_nested_html_does_not_stack_overflow() {
        let open: String = (0..1000).map(|_| "<div>").collect();
        let close: String = (0..1000).map(|_| "</div>").collect();
        let html = format!("<html><body>{open}deep{close}</body></html>");
        let doc = scraper::Html::parse_document(&html);
        let md = to_markdown(&doc, "https://x.com");
        // Should not panic — depth guard truncates
        assert!(
            md.len() < 1024,
            "depth guard should keep deeply nested output bounded, got {} bytes",
            md.len()
        );
    }

    // ── Cache ─────────────────────────────────────────────────────────

    fn cache_key(scope: &str, url: &str, format: OutputFormat) -> CacheKey {
        CacheKey {
            scope: scope.into(),
            transport: FetchTransport::DirectPinned,
            url: url.into(),
            format,
            max_links: 25,
        }
    }

    #[test]
    fn cache_key_includes_format() {
        let mut cache = Cache::new(10, Duration::from_secs(60));
        let result = Arc::new(FetchResult {
            url: "https://x.com".into(),
            final_url: None,
            status: 200,
            content_type: "text/html".into(),
            metadata: PageMetadata::default(),
            content: "md content".into(),
            links: vec![],
            content_length: 10,
            truncated: false,
            cached: false,
            elapsed_ms: 0,
        });
        let key_md = cache_key("s1", "https://x.com", OutputFormat::Markdown);
        let key_txt = cache_key("s1", "https://x.com", OutputFormat::Text);
        cache.put(key_md.clone(), Arc::clone(&result));

        assert!(cache.get(&key_md).is_some());
        assert!(cache.get(&key_txt).is_none());
    }

    #[test]
    fn cache_key_isolates_scope_and_link_limits() {
        let key_a = cache_key("session-a", "https://x.com", OutputFormat::Markdown);
        let mut key_b = cache_key("session-b", "https://x.com", OutputFormat::Markdown);
        assert_ne!(key_a, key_b);

        key_b.scope = key_a.scope.clone();
        key_b.max_links = 5;
        assert_ne!(key_a, key_b);
    }

    #[test]
    fn cached_result_projects_different_content_limits_without_re_fetching() {
        let result = FetchResult {
            url: "https://x.com".into(),
            final_url: None,
            status: 200,
            content_type: "text/html".into(),
            metadata: PageMetadata::default(),
            content: "0123456789".into(),
            links: vec![],
            content_length: 10,
            truncated: false,
            cached: true,
            elapsed_ms: 99,
        };

        let projected = project_cached_result(&result, 10, 4, true).expect("projectable");
        assert_eq!(
            projected.content,
            "0123\n\n[…truncated — showing 4 of 10 chars]"
        );
        assert!(projected.truncated);
        assert!(projected.cached);
        assert_eq!(projected.elapsed_ms, 0);
    }

    // ── R3-P0-#3: cache hit must be Arc::clone, not deep clone ────────────
    //
    // Previous impl did `(*cached).clone()` then mutated `cached = true`,
    // copying the full FetchResult (potentially MBs of content+markdown).
    // Cache hit should be zero-copy via Arc — the FetchResult sitting in
    // the cache is immutable from our side.

    #[test]
    fn cache_hit_returns_arc_clone_not_deep_copy() {
        let mut cache = Cache::new(10, Duration::from_secs(60));
        let result = Arc::new(FetchResult {
            url: "https://x.com".into(),
            final_url: None,
            status: 200,
            content_type: "text/html".into(),
            metadata: PageMetadata::default(),
            content: "X".repeat(100_000), // 100KB payload
            links: vec![],
            content_length: 100_000,
            truncated: false,
            cached: true,
            elapsed_ms: 0,
        });
        let key = cache_key("s1", "https://x.com", OutputFormat::Markdown);
        cache.put(key.clone(), Arc::clone(&result));

        // After put, the cache and `result` share the same Arc => strong_count == 2.
        assert_eq!(Arc::strong_count(&result), 2);

        let hit = cache.get(&key).unwrap();
        // Hit must clone the Arc, NOT deep-clone the FetchResult.
        // Proof: the returned Arc points at the same allocation.
        assert!(
            Arc::ptr_eq(&result, &hit),
            "cache hit must return an Arc to the same allocation — got \
             different pointers (full FetchResult was cloned)"
        );
        // And the content buffer is the very same String, not a copy.
        assert_eq!(hit.content.as_ptr(), result.content.as_ptr());
    }

    #[test]
    fn cache_stores_with_cached_flag_preset() {
        // When a caller put()s a FetchResult, the cached flag stays as
        // written. Readers must decide whether to set cached=true BEFORE
        // put, or accept the stored flag as-is. Production callers set
        // it via `stash_with_cached_flag` helper.
        let mut cache = Cache::new(10, Duration::from_secs(60));
        let result = Arc::new(FetchResult {
            url: "https://x.com".into(),
            final_url: None,
            status: 200,
            content_type: "text/html".into(),
            metadata: PageMetadata::default(),
            content: "c".into(),
            links: vec![],
            content_length: 1,
            truncated: false,
            cached: true, // pre-flagged
            elapsed_ms: 0,
        });
        let key = cache_key("s1", "https://x.com", OutputFormat::Markdown);
        cache.put(key.clone(), result);
        let hit = cache.get(&key).unwrap();
        assert!(hit.cached, "stored flag must survive round-trip");
    }

    #[test]
    fn cache_evicts_oldest() {
        let mut cache = Cache::new(2, Duration::from_secs(60));
        for i in 0..3 {
            let result = Arc::new(FetchResult {
                url: format!("https://x.com/{i}"),
                final_url: None,
                status: 200,
                content_type: "text/html".into(),
                metadata: PageMetadata::default(),
                content: format!("c{i}"),
                links: vec![],
                content_length: 2,
                truncated: false,
                cached: false,
                elapsed_ms: 0,
            });
            cache.put(
                cache_key("s1", &format!("https://x.com/{i}"), OutputFormat::Markdown),
                result,
            );
        }
        assert_eq!(cache.entries.len(), 2);
        // First entry should be evicted
        let key0 = cache_key("s1", "https://x.com/0", OutputFormat::Markdown);
        assert!(cache.get(&key0).is_none());
    }

    #[test]
    fn cache_expires() {
        let mut cache = Cache::new(10, Duration::from_millis(1));
        let result = Arc::new(FetchResult {
            url: "https://x.com".into(),
            final_url: None,
            status: 200,
            content_type: "text/html".into(),
            metadata: PageMetadata::default(),
            content: "old".into(),
            links: vec![],
            content_length: 3,
            truncated: false,
            cached: false,
            elapsed_ms: 0,
        });
        cache.put(
            cache_key("s1", "https://x.com", OutputFormat::Markdown),
            result,
        );
        std::thread::sleep(Duration::from_millis(5));
        let key = cache_key("s1", "https://x.com", OutputFormat::Markdown);
        assert!(cache.get(&key).is_none());
    }

    // ── Metadata ──────────────────────────────────────────────────────

    #[test]
    fn extracts_title_and_description() {
        let doc = scraper::Html::parse_document(
            r#"<html><head><title>T</title><meta name="description" content="D"></head><body></body></html>"#,
        );
        let meta = extract_metadata(&doc, "https://x.com");
        assert_eq!(meta.title.as_deref(), Some("T"));
        assert_eq!(meta.description.as_deref(), Some("D"));
    }

    #[test]
    fn canonical_url_resolved() {
        let doc = scraper::Html::parse_document(
            r#"<html><head><link rel="canonical" href="/p"></head><body></body></html>"#,
        );
        let meta = extract_metadata(&doc, "https://x.com/other");
        assert_eq!(meta.canonical_url.as_deref(), Some("https://x.com/p"));
    }

    // ── Links ─────────────────────────────────────────────────────────

    #[test]
    fn links_resolved_and_filtered() {
        let html = concat!(
            r#"<html><body>"#,
            r#"<a href="/page">Page</a>"#,
            r#"<a href="javascript:void(0)">JS</a>"#,
            r#"<a href="https://ext.com">Ext</a>"#,
            r#"</body></html>"#,
        );
        let doc = scraper::Html::parse_document(html);
        let links = extract_links(&doc, "https://x.com", 10);
        assert_eq!(links.len(), 2);
        assert_eq!(links[0].href, "https://x.com/page");
        assert_eq!(links[1].href, "https://ext.com");
    }

    #[test]
    fn links_deduplicated_and_capped() {
        let html: String = (0..50)
            .map(|i| format!(r#"<a href="/p{i}">L{i}</a>"#))
            .collect();
        let html = format!("<html><body>{html}<a href=\"/p0\">dup</a></body></html>");
        let doc = scraper::Html::parse_document(&html);
        let links = extract_links(&doc, "https://x.com", 5);
        assert_eq!(links.len(), 5);
    }

    #[test]
    fn semantic_content_links_are_prioritized_over_document_navigation() {
        let html = r#"
            <header><a href="/home">Home</a></header>
            <nav><a href="/nav">Navigation</a></nav>
            <main>
                <nav><a href="/inner-nav">Inner navigation</a></nav>
                <article><a href="/story">Current story</a></article>
            </main>
        "#;
        let doc = scraper::Html::parse_document(html);
        let links = extract_links(&doc, "https://x.com", 1);
        assert_eq!(links.len(), 1);
        assert_eq!(links[0].href, "https://x.com/story");
        assert_eq!(links[0].text, "Current story");
    }

    #[test]
    fn nonsemantic_content_links_are_prioritized_over_structural_chrome() {
        let html = r#"
            <header><a href="/home">Home</a></header>
            <nav><a href="/nav">Navigation</a></nav>
            <div class="content"><a href="/story">Current story</a></div>
            <footer><a href="/legal">Legal</a></footer>
        "#;
        let doc = scraper::Html::parse_document(html);
        let links = extract_links(&doc, "https://x.com", 1);
        assert_eq!(links.len(), 1);
        assert_eq!(links[0].href, "https://x.com/story");
    }

    // ── HTML → Text ───────────────────────────────────────────────────

    #[test]
    fn text_strips_non_content() {
        let doc = scraper::Html::parse_document(
            "<html><body><script>x</script><nav>N</nav><p>V</p><footer>F</footer></body></html>",
        );
        let text = to_text(&doc);
        assert!(text.contains('V'));
        assert!(!text.contains('x'));
        assert!(!text.contains('N'));
        assert!(!text.contains('F'));
    }

    // ── HTML → Markdown ───────────────────────────────────────────────

    #[test]
    fn md_headings() {
        let doc = scraper::Html::parse_document("<html><body><h1>A</h1><h2>B</h2></body></html>");
        let md = to_markdown(&doc, "https://x.com");
        assert!(md.contains("# A"), "got: {md}");
        assert!(md.contains("## B"), "got: {md}");
    }

    #[test]
    fn md_links() {
        let doc = scraper::Html::parse_document(
            r#"<html><body><p><a href="/d">docs</a></p></body></html>"#,
        );
        let md = to_markdown(&doc, "https://x.com");
        assert!(md.contains("[docs](https://x.com/d)"), "got: {md}");
    }

    #[test]
    fn text_extraction_omits_inline_data_but_keeps_descriptions_and_web_links() {
        let doc = scraper::Html::parse_document(
            r#"<html><head><link rel="canonical" href="DATA:text/plain;base64,YWJj"></head><body><p><img alt="chart" src="Da&#x09;Ta:image/png;base64,YWJj"><a href="DATA:text/plain;base64,YWJj">download</a><a href="/docs">docs</a></p></body></html>"#,
        );
        let md = to_markdown(&doc, "https://example.com");
        assert!(md.contains("chart"), "{md}");
        assert!(md.contains("download"), "{md}");
        assert!(md.contains("[docs](https://example.com/docs)"), "{md}");
        assert!(!md.to_ascii_lowercase().contains("data:"), "{md}");
        let links = extract_links(&doc, "https://example.com", 10);
        assert_eq!(links.len(), 1);
        assert_eq!(links[0].href, "https://example.com/docs");
        assert!(
            extract_metadata(&doc, "https://example.com")
                .canonical_url
                .is_none()
        );
    }

    #[test]
    fn md_code_block() {
        let doc = scraper::Html::parse_document(
            r#"<html><body><pre><code class="language-rs">fn f(){}</code></pre></body></html>"#,
        );
        let md = to_markdown(&doc, "https://x.com");
        assert!(md.contains("```rs"), "got: {md}");
        assert!(md.contains("fn f(){}"), "got: {md}");
    }

    #[test]
    fn md_inline_formatting() {
        let doc = scraper::Html::parse_document(
            "<html><body><p><strong>b</strong> <em>i</em> <code>c</code></p></body></html>",
        );
        let md = to_markdown(&doc, "https://x.com");
        assert!(md.contains("**b**"), "got: {md}");
        assert!(md.contains("*i*"), "got: {md}");
        assert!(md.contains("`c`"), "got: {md}");
    }

    #[test]
    fn md_table() {
        let doc = scraper::Html::parse_document(
            r#"<html><body><table><tr><th>H</th></tr><tr><td>D</td></tr></table></body></html>"#,
        );
        let md = to_markdown(&doc, "https://x.com");
        assert!(md.contains("| H |"), "got: {md}");
        assert!(md.contains("| D |"), "got: {md}");
    }

    #[test]
    fn md_blockquote() {
        let doc = scraper::Html::parse_document(
            "<html><body><blockquote><p>Q</p></blockquote></body></html>",
        );
        let md = to_markdown(&doc, "https://x.com");
        assert!(md.contains("> Q"), "got: {md}");
    }

    #[test]
    fn md_content_root_preference() {
        let doc = scraper::Html::parse_document(
            "<html><body><div>X</div><main><p>M</p></main></body></html>",
        );
        let md = to_markdown(&doc, "https://x.com");
        assert!(md.contains('M'), "got: {md}");
        assert!(!md.contains('X'), "got: {md}");
    }

    // ── Content-Type Routing ──────────────────────────────────────────

    #[test]
    fn json_passthrough() {
        let config = FetchConfig::default();
        let r = transform(
            "https://x.com",
            None,
            200,
            "application/json",
            r#"{"a":1}"#,
            &config,
            Duration::ZERO,
        );
        assert!(r.content.contains(r#""a":1"#));
    }

    #[test]
    fn binary_rejection() {
        let config = FetchConfig::default();
        let r = transform(
            "https://x.com",
            None,
            200,
            "image/png",
            "",
            &config,
            Duration::ZERO,
        );
        assert!(r.content.contains("Binary content"));
    }

    // ── Truncation ────────────────────────────────────────────────────

    #[test]
    fn truncation_works() {
        let (content, trunc) = truncate(&"x".repeat(1000), 100);
        assert!(trunc);
        assert!(content.len() < 200);
        assert!(content.contains("truncated"));
    }

    // ── Integration ───────────────────────────────────────────────────

    #[tokio::test]
    async fn error_on_missing_url() {
        let r = fetch_with_cache_scope(&serde_json::json!({}), "", &FetchNetwork::direct_pinned())
            .await;
        assert!(r.is_error);
        assert!(r.output.contains("Missing 'url'"));
        assert_eq!(r.metadata.unwrap()["error_kind"], "tool_invalid_args");
    }

    #[tokio::test]
    async fn error_on_private_ip() {
        for network in [
            FetchNetwork::direct_pinned(),
            FetchNetwork::local_environment(Ok(None)),
        ] {
            let r = fetch_with_cache_scope(
                &serde_json::json!({"url": "http://127.0.0.1/admin"}),
                "",
                &network,
            )
            .await;
            assert!(r.is_error);
            assert!(r.output.contains("SSRF"));
            assert_eq!(r.metadata.unwrap()["error_kind"], "policy_denied");
        }
    }

    #[tokio::test]
    async fn error_on_bad_format() {
        let r = fetch_with_cache_scope(
            &serde_json::json!({"url": "https://x.com", "format": "raw"}),
            "",
            &FetchNetwork::direct_pinned(),
        )
        .await;
        assert!(r.is_error);
    }

    // ── Performance ───────────────────────────────────────────────────

    #[test]
    fn extraction_under_50ms() {
        let para = format!("<p>{}</p>\n", "word ".repeat(100));
        let html = format!("<html><body>{}</body></html>", para.repeat(400));
        let doc = scraper::Html::parse_document(&html);
        let start = Instant::now();
        let _ = to_markdown(&doc, "https://x.com");
        assert!(
            start.elapsed().as_millis() < 50,
            "took {:?}",
            start.elapsed()
        );
    }

    // ── HTTP Error Signaling ──────────────────────────────────────────

    #[test]
    fn transform_404_returns_content_normally() {
        let config = FetchConfig::default();
        let r = transform(
            "https://x.com/missing",
            None,
            404,
            "text/html",
            "<html><body><p>Not Found</p></body></html>",
            &config,
            Duration::ZERO,
        );
        assert_eq!(r.status, 404);
        assert!(r.content.contains("Not Found"), "got: {}", r.content);
    }

    #[test]
    fn http_4xx_preserves_response_and_typed_failure() {
        let config = FetchConfig::default();
        let result = transform(
            "https://x.com/gone",
            None,
            410,
            "text/html",
            "<html><body><p>Gone</p></body></html>",
            &config,
            Duration::ZERO,
        );
        assert_eq!(result.status, 410);
        let result = render_fetch_result(Ok(Arc::new(result)), &FetchNetwork::direct_pinned());
        assert!(result.is_error);
        assert_eq!(result.metadata.unwrap()["error_kind"], "tool_not_found");
        let output: Value = serde_json::from_str(&result.output).unwrap();
        assert_eq!(output["response"]["status"], 410);
        assert_eq!(output["response"]["content"], "Gone");
    }

    #[test]
    fn http_status_classification_does_not_guess_ambiguous_forbidden_cause() {
        for (status, expected_kind) in [
            (401, "auth"),
            (403, "unknown"),
            (404, "tool_not_found"),
            (429, "rate_limit"),
            (503, "server_error"),
        ] {
            let response = transform(
                "https://example.com/resource",
                None,
                status,
                "application/json",
                r#"{"message":"origin explanation"}"#,
                &FetchConfig::default(),
                Duration::ZERO,
            );
            let result =
                render_fetch_result(Ok(Arc::new(response)), &FetchNetwork::direct_pinned());
            assert!(result.is_error);
            assert_eq!(result.metadata.unwrap()["error_kind"], expected_kind);
            let output: Value = serde_json::from_str(&result.output).unwrap();
            assert_eq!(output["response"]["status"], status);
            assert!(
                output["response"]["content"]
                    .as_str()
                    .unwrap()
                    .contains("origin explanation")
            );
        }
    }

    // ── Empty Body Handling ───────────────────────────────────────────

    #[test]
    fn empty_html_body_returns_empty_content() {
        let config = FetchConfig::default();
        let r = transform(
            "https://x.com",
            None,
            200,
            "text/html",
            "<html><head><title>Empty</title></head><body></body></html>",
            &config,
            Duration::ZERO,
        );
        assert_eq!(r.status, 200);
        assert_eq!(r.metadata.title.as_deref(), Some("Empty"));
        // Content may be empty or just whitespace
        assert!(r.content.trim().is_empty(), "got: {:?}", r.content);
    }

    #[test]
    fn completely_empty_body_text() {
        let config = FetchConfig::default();
        let r = transform(
            "https://x.com",
            None,
            200,
            "text/plain",
            "",
            &config,
            Duration::ZERO,
        );
        assert_eq!(r.content, "");
        assert_eq!(r.content_length, 0);
        assert!(!r.truncated);
    }

    // ── HTTP→HTTPS Upgrade ────────────────────────────────────────────

    #[test]
    fn upgrades_http_to_https() {
        assert_eq!(
            upgrade_scheme("http://example.com/page"),
            "https://example.com/page"
        );
        assert_eq!(
            upgrade_scheme("http://example.com:80/p?q=1"),
            "https://example.com/p?q=1"
        );
    }

    #[test]
    fn does_not_modify_https() {
        assert_eq!(
            upgrade_scheme("https://example.com/page"),
            "https://example.com/page"
        );
    }

    #[test]
    fn preserves_explicit_non_standard_port() {
        assert_eq!(
            upgrade_scheme("http://example.com:8080/p"),
            "https://example.com:8080/p"
        );
    }

    // ── Relative URL resolution ───────────────────────────────────────

    #[test]
    fn resolves_protocol_relative_urls() {
        assert_eq!(
            resolve_url("https://example.com/page", "//cdn.example.com/img.png"),
            Some("https://cdn.example.com/img.png".into())
        );
    }

    // ── Selector static compilation (regression guard) ────────────────

    #[test]
    fn selectors_compile() {
        use scraper::Selector;
        assert!(Selector::parse("a[href]").is_ok());
        assert!(Selector::parse("main").is_ok());
        assert!(Selector::parse(r#"link[rel="canonical"]"#).is_ok());
        assert!(Selector::parse(r#"meta[name="description"]"#).is_ok());
        assert!(Selector::parse(r#"meta[property="og:description"]"#).is_ok());
    }

    // ── Edge cases in Markdown conversion ─────────────────────────────

    #[test]
    fn md_handles_empty_links_gracefully() {
        let doc = scraper::Html::parse_document(
            r#"<html><body><a href="">empty</a><a href="/ok">ok</a></body></html>"#,
        );
        let md = to_markdown(&doc, "https://x.com");
        assert!(md.contains("[ok](https://x.com/ok)"), "got: {md}");
    }

    #[test]
    fn md_nested_inline_formatting() {
        let doc = scraper::Html::parse_document(
            "<html><body><p><strong><em>bold italic</em></strong></p></body></html>",
        );
        let md = to_markdown(&doc, "https://x.com");
        assert!(
            md.contains("***bold italic***")
                || md.contains("**_bold italic_**")
                || md.contains("***bold italic***"),
            "got: {md}"
        );
    }

    #[test]
    fn md_preserves_code_block_content_verbatim() {
        let doc = scraper::Html::parse_document(
            r#"<html><body><pre><code>fn &lt;T&gt;(x: &amp;T) { }</code></pre></body></html>"#,
        );
        let md = to_markdown(&doc, "https://x.com");
        // HTML entities should be decoded by the parser
        assert!(md.contains("fn <T>(x: &T) { }"), "got: {md}");
    }

    #[test]
    fn text_collapses_excessive_whitespace() {
        let doc = scraper::Html::parse_document(
            "<html><body><p>  lots   of   spaces  </p></body></html>",
        );
        let text = to_text(&doc);
        assert!(
            text.contains("lots of spaces") || text.contains("lots   of   spaces"),
            "got: {text}"
        );
    }

    // ── Binary content types ──────────────────────────────────────────

    #[test]
    fn detects_all_binary_types() {
        let config = FetchConfig::default();
        for ct in [
            "image/png",
            "audio/mpeg",
            "video/mp4",
            "application/pdf",
            "application/zip",
            "application/octet-stream",
            "application/gzip",
        ] {
            let r = transform(
                "https://x.com/f",
                None,
                200,
                ct,
                "",
                &config,
                Duration::ZERO,
            );
            assert!(
                r.content.contains("Binary content"),
                "failed for {ct}: {}",
                r.content
            );
        }
    }

    #[test]
    fn non_binary_types_not_rejected() {
        let config = FetchConfig::default();
        for ct in [
            "text/html",
            "text/plain",
            "application/json",
            "text/xml",
            "text/csv",
        ] {
            let r = transform(
                "https://x.com/f",
                None,
                200,
                ct,
                "data",
                &config,
                Duration::ZERO,
            );
            assert!(
                !r.content.contains("Binary content"),
                "incorrectly rejected {ct}"
            );
        }
    }
}
