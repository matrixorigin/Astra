//! Runtime Configuration — parameterized strategies for context management.
//!
//! Replaces hardcoded values with configurable parameters, enabling:
//! - Per-user/per-project customization
//! - Explicit runtime and session configuration
//!
//! Configuration hierarchy (later overrides earlier):
//! 1. Built-in defaults
//! 2. ~/.astra/config/runtime.toml (user level)
//! 3. .astra/config/runtime.toml (project level)
//! 4. Environment variables (ASTRA_*)
//! 5. Explicit CLI settings and trace flags

use crate::config_overlay::{OverlayError, RuntimeConfigLayer};
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

// ─── Top-Level Configuration ─────────────────────────────────────────────────

/// Complete runtime configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuntimeConfig {
    /// Opt-in Server Auto routing. Pair must be qualified by the operator;
    /// absence disables Auto. This never grants access to either Offering.
    #[serde(default)]
    pub model_routing: Option<astra_turn_types::model_routing::AutoModelRoutingPolicy>,
    /// Configuration version for compatibility checking.
    #[serde(default = "default_config_version")]
    pub version: String,

    /// Compression strategy configuration.
    #[serde(default)]
    pub compression: CompressionConfig,

    /// Memory retrieval configuration.
    #[serde(default)]
    pub memory: MemoryConfig,

    /// Tool execution policy configuration.
    #[serde(default)]
    pub tool_policy: ToolPolicyConfig,

    /// Per-session trace configuration.
    #[serde(default)]
    pub trace: SessionTraceConfig,

    /// Safety-guard configuration.
    ///
    /// Controls shell-obfuscation guard relaxation for trusted local
    /// environments. Defaults to Strict — never flip this silently.
    #[serde(default)]
    pub safety: SafetyConfig,

    /// Tool surface configuration — which tools are pinned into the
    /// LLM `tools[]` array vs. exposed through the deferred
    /// system-reminder listing. See [`ToolSurfaceConfig`].
    #[serde(default)]
    pub tool_surface: ToolSurfaceConfig,

    /// Server-owned execution-round ceilings. CLI configuration editing does
    /// not change the remote Server's execution limits.
    #[serde(default)]
    pub runtime_limits: RuntimeLimitsConfig,

    /// Agent Binding registry limits.
    #[serde(default)]
    pub agent_binding_registry: AgentBindingRegistryConfig,

    /// Explain Analyze presentation and capture preferences.
    #[serde(default)]
    pub explain: ExplainConfig,

    /// Preferences for the local terminal interface.
    #[serde(default, skip_serializing_if = "TuiConfig::is_empty")]
    pub tui: TuiConfig,

    /// Local `web_fetch` network policy. User-level only: the project layer
    /// cannot set it (see [`strip_user_only_settings`]).
    #[serde(default)]
    pub web_fetch: WebFetchConfig,
}

/// Apply the same user-only policy before validating or saving project config.
pub fn strip_user_only_settings(value: &mut toml::Value) -> Vec<&'static str> {
    let mut removed = Vec::new();
    if let Some(table) = value.as_table_mut() {
        if table.remove("web_fetch").is_some() {
            removed.push("web_fetch");
        }
        if table
            .get_mut("memory")
            .and_then(toml::Value::as_table_mut)
            .is_some_and(|memory| memory.remove("enabled").is_some())
        {
            removed.push("memory.enabled");
        }
    }
    removed
}

/// How Edge/CLI `web_fetch` treats answers from a fake-IP DNS (Clash/mihomo,
/// Surge, sing-box). Server transports never read this.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct WebFetchConfig {
    /// Omission follows the execution boundary. Explicit `block` applies
    /// even in a local CLI DangerFullAccess invocation.
    /// `allow_doh_screened` relaxes the private-network boundary for them:
    /// the fetch goes to the fake address, and the VPN chooses the real
    /// destination. `doh_resolvers` only screen out hosts whose public DNS
    /// answer is private; they cannot confirm where the VPN connects.
    #[serde(default, skip_serializing_if = "FakeIpMode::is_inherited")]
    pub fake_ip: FakeIpMode,
    /// IPv4 CIDRs the local DNS uses for fake answers. Empty means
    /// `198.18.0.0/15`; entries must lie inside that range.
    #[serde(default)]
    pub fake_ip_ranges: Vec<String>,
    /// HTTPS DNS-over-HTTPS endpoints (RFC 8484), tried in order. Required
    /// when `fake_ip = "allow_doh_screened"`; there is no built-in provider.
    #[serde(default)]
    pub doh_resolvers: Vec<String>,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum FakeIpMode {
    /// Absence must survive config overlays and save/reload. This is not
    /// a user-selectable value, so lower-layer restrictions cannot be reset.
    #[default]
    #[serde(skip)]
    Inherit,
    Block,
    AllowDohScreened,
}

impl FakeIpMode {
    fn is_inherited(&self) -> bool {
        matches!(self, Self::Inherit)
    }
}

/// Human-readable Explain Analyze report formats.
///
/// The canonical artifact remains JSON regardless of this choice. These
/// values select only the local, derived presentation written for a person.
#[derive(Debug, Clone, Copy, Hash, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExplainReportFormat {
    Html,
    Markdown,
    Text,
}

impl ExplainReportFormat {
    pub const DEFAULT: Self = Self::Html;

    pub fn parse(value: &str) -> Result<Self, String> {
        match value.trim().to_ascii_lowercase().as_str() {
            "html" => Ok(Self::Html),
            "markdown" | "md" => Ok(Self::Markdown),
            "text" | "txt" | "plain" => Ok(Self::Text),
            other => Err(format!(
                "invalid Explain Analyze report format `{other}` (expected html, markdown, or text)"
            )),
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Html => "html",
            Self::Markdown => "markdown",
            Self::Text => "text",
        }
    }

    pub const fn display_name(self) -> &'static str {
        match self {
            Self::Html => "HTML",
            Self::Markdown => "Markdown",
            Self::Text => "text",
        }
    }
}

impl Default for ExplainReportFormat {
    fn default() -> Self {
        Self::DEFAULT
    }
}

impl std::fmt::Display for ExplainReportFormat {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// User-facing Explain Analyze report settings.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ExplainConfig {
    /// Derived report format for local human-readable artifacts. `None`
    /// preserves the built-in HTML default while allowing higher-precedence
    /// config layers to explicitly override a lower layer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub report_format: Option<ExplainReportFormat>,
}

impl ExplainConfig {
    /// Resolve the format used for the next report publication.
    pub fn effective_report_format(&self) -> ExplainReportFormat {
        self.report_format.unwrap_or_default()
    }
}

/// Local terminal presentation preferences.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct TuiConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub show_tips: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub theme: Option<TuiThemeProfile>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub glyphs: Option<TuiGlyphProfile>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub background: Option<TuiColor>,
}

impl TuiConfig {
    fn is_empty(&self) -> bool {
        self == &Self::default()
    }

    pub fn show_tips(&self) -> bool {
        self.show_tips.unwrap_or(true)
    }
}

/// Colour profile selected before initializing the terminal.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum TuiThemeProfile {
    #[default]
    Auto,
    Dark,
    Light,
    DarkAnsi,
    LightAnsi,
    Plain,
}

impl TuiThemeProfile {
    pub(crate) const OPTIONS: &[&str] =
        &["auto", "dark", "light", "dark-ansi", "light-ansi", "plain"];
}

/// Glyph profile selected before rendering the terminal.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum TuiGlyphProfile {
    #[default]
    Unicode,
    Ascii,
}

impl TuiGlyphProfile {
    pub(crate) const OPTIONS: &[&str] = &["unicode", "ascii"];
}

/// Explicit sRGB or automatic terminal color selection.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(try_from = "String", into = "String")]
pub enum TuiColor {
    #[default]
    Auto,
    Rgb(u8, u8, u8),
}

impl TuiColor {
    pub fn rgb(self) -> Option<(u8, u8, u8)> {
        match self {
            Self::Auto => None,
            Self::Rgb(r, g, b) => Some((r, g, b)),
        }
    }
}

impl TryFrom<String> for TuiColor {
    type Error = &'static str;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        let value = value.trim();
        if value.eq_ignore_ascii_case("auto") {
            return Ok(Self::Auto);
        }
        let error = "Enter #RRGGBB or auto";
        let hex = value.strip_prefix('#').ok_or(error)?;
        if hex.len() != 6 || !hex.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return Err(error);
        }
        let color = u32::from_str_radix(hex, 16).map_err(|_| error)?;
        Ok(Self::Rgb(
            (color >> 16) as u8,
            (color >> 8) as u8,
            color as u8,
        ))
    }
}

impl From<TuiColor> for String {
    fn from(color: TuiColor) -> Self {
        match color {
            TuiColor::Auto => "auto".to_string(),
            TuiColor::Rgb(r, g, b) => format!("#{r:02x}{g:02x}{b:02x}"),
        }
    }
}

// ─── Runtime Limits Configuration ────────────────────────────────────────────

pub fn default_agent_binding_max_agent_md_bytes() -> u32 {
    256 * 1024
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AgentBindingRegistryConfig {
    /// Maximum UTF-8 byte length of a registered immutable Agent prompt.
    #[serde(default = "default_agent_binding_max_agent_md_bytes")]
    pub max_agent_md_bytes: u32,
}

impl Default for AgentBindingRegistryConfig {
    fn default() -> Self {
        Self {
            max_agent_md_bytes: default_agent_binding_max_agent_md_bytes(),
        }
    }
}

/// Execution-round ceilings selected by the execution owner.
/// Defaults of zero inherit the corresponding [`astra_core::RuntimeLimits`]
/// constraint. Remote Server execution uses the Server's configuration.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct RuntimeLimitsConfig {
    /// Maximum execution rounds per user message (regular chat turn).
    /// 0 = inherit the optional `RuntimeLimits::max_turns` constraint.
    #[serde(default)]
    pub max_turns: u32,

    /// Maximum execution rounds per plan subtask. 0 = fall back to `max_turns`.
    #[serde(default)]
    pub plan_subtask_max_turns: u32,
}

impl RuntimeLimitsConfig {
    /// Resolve an optional explicit per-turn execution-round ceiling.
    ///
    /// Config values > 0 override the env-driven [`astra_core::RuntimeLimits`]
    /// singleton. A plan subtask first consults `plan_subtask_max_turns`,
    /// then falls back to `max_turns`, then finally to the env/built-in
    /// `effective_plan_subtask_turns()` behavior.
    pub fn resolve_turn_ceiling(
        &self,
        is_plan_subtask: bool,
    ) -> Result<Option<std::num::NonZeroUsize>, String> {
        let env_limits = astra_core::RuntimeLimits::global();
        if is_plan_subtask {
            if self.plan_subtask_max_turns > 0 {
                Ok(std::num::NonZeroUsize::new(
                    self.plan_subtask_max_turns as usize,
                ))
            } else if self.max_turns > 0 {
                Ok(std::num::NonZeroUsize::new(self.max_turns as usize))
            } else {
                env_limits.effective_plan_subtask_turns()
            }
        } else if self.max_turns > 0 {
            Ok(std::num::NonZeroUsize::new(self.max_turns as usize))
        } else {
            env_limits.max_rounds()
        }
    }
}

/// Safety-guard configuration.
///
/// Kept deliberately small — this struct is a contract between config files
/// and the runtime. The `trust_mode` field maps 1:1 to
/// `astra_turn_core::safety_middleware::TrustMode`.
///
/// Field presence belongs to [`RuntimeConfigLayer`]. Once resolved, `None`
/// means default Strict; explicit Strict can re-tighten a lower-layer Trusted
/// opt-in, and explicit JSON null also restores the Strict default.
///
/// Callers that just want the effective mode should use
/// [`SafetyConfig::resolved_trust_mode`].
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct SafetyConfig {
    /// Raw trust-mode field from TOML. Use [`Self::resolved_trust_mode`]
    /// to read the effective value with the default applied.
    ///
    /// - `"strict"` — all rules fire. Safe for any environment.
    /// - `"trusted"` — opt-in developer-local relaxation of high-false-positive
    ///   rules (command substitution). Prompt-injection defenses still apply.
    ///
    /// Unknown values fail to parse (no silent fallback).
    #[serde(default)]
    pub trust_mode: Option<TrustModeSerde>,
}

impl SafetyConfig {
    /// Effective trust mode, applying the Strict default when unset.
    ///
    /// Runtime and CLI consumers use this resolved value. The configuration
    /// layer owns field presence; an explicit JSON null resolves to Strict.
    #[must_use]
    pub fn resolved_trust_mode(&self) -> TrustModeSerde {
        self.trust_mode.unwrap_or_default()
    }
}

/// Serializable trust-mode string. Matches the snake-case variants of
/// `astra_turn_core::safety_middleware::TrustMode`.
///
/// `Copy` + `Hash` + `Ord` are free for a unit-variant enum and let this
/// value be used as a map key, passed by value on hot paths, and sorted
/// without a custom impl. No invariants depend on the absence of these.
#[derive(
    Debug, Clone, Copy, Hash, PartialEq, Eq, PartialOrd, Ord, Default, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum TrustModeSerde {
    #[default]
    Strict,
    Trusted,
}

fn default_config_version() -> String {
    "1.0".to_string()
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            model_routing: None,
            version: default_config_version(),
            compression: CompressionConfig::default(),
            memory: MemoryConfig::default(),
            tool_policy: ToolPolicyConfig::default(),
            trace: SessionTraceConfig::default(),
            safety: SafetyConfig::default(),
            tool_surface: ToolSurfaceConfig::default(),
            runtime_limits: RuntimeLimitsConfig::default(),
            agent_binding_registry: AgentBindingRegistryConfig::default(),
            explain: ExplainConfig::default(),
            tui: TuiConfig::default(),
            web_fetch: WebFetchConfig::default(),
        }
    }
}

// ─── Tool Surface Configuration ──────────────────────────────────────────────

/// User-editable tool surfacing policy.
///
/// The runtime exposes tools to the LLM in two tiers:
///
/// - **Pinned** — schemas live in the request `tools[]` array on every turn.
///   Small set, byte-stable across a session so the Anthropic prompt cache
///   hits. Default = 12 coding-core tools (see runtime `DEFAULT_PINNED`).
/// - **Deferred** — every other tool appears as `name + short_desc` in a
///   system-reminder block. The model calls `tool_search(names=["X"])`
///   to pull a schema into context when it needs X.
///
/// This is a local prompt-cost policy: a CLI/Edge process and a Server process
/// may each resolve their own configuration. It never grants execution
/// authority. The active deployment boundary's capability binding, allowlist,
/// and runtime readiness still filter the resulting candidate surface.
///
/// # `pinned_tools` semantics
///
/// **Within a single config file** (e.g. one `runtime.toml`), entries
/// apply additively to the built-in [`DEFAULT_PINNED`](runtime crate) set:
/// - A plain name (e.g. `"web_search"`) *adds* that tool to the pinned set.
/// - A name prefixed with `-` (e.g. `"-grep"`) *removes* a default from
///   the pinned set (it lands in deferred instead). `tool_search` is the
///   activation protocol floor and cannot be removed.
/// - Unknown names, whitespace-only, bare `-`, or `--foo` are silently
///   ignored (see `ToolSurface::build`).
///
/// **Across config layers** (user `~/.astra/config/runtime.toml` vs.
/// project `.astra/config/runtime.toml`), the merge is **atomic, not
/// additive**: a project-level `pinned_tools` list fully replaces the
/// user-level one. This is intentional — a project should own its tool
/// surface without silently inheriting a user's personal pins. If you
/// want user-level pins in a project session, copy them into the project
/// file. [`RuntimeConfigLayer`] owns this replacement rule.
///
/// Example `runtime.toml`:
/// ```toml
/// [tool_surface]
/// pinned_tools = ["web_search", "memory", "-grep"]
/// ```
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ToolSurfaceConfig {
    /// Tools to pin into the LLM `tools[]` array. See struct-level
    /// doc for within-file (additive) vs cross-file (atomic replace)
    /// semantics.
    #[serde(default)]
    pub pinned_tools: Vec<String>,
}

// ─── Compression Configuration ───────────────────────────────────────────────

/// Configuration for context compression.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CompressionConfig {
    /// Maximum tokens to allocate to conversation history.
    #[serde(default = "default_max_history_tokens")]
    pub max_history_tokens: u32,

    /// Budget pressure threshold to trigger compression (0.0-1.0).
    /// At 0.8, compression triggers when 80% of budget is used.
    #[serde(default = "default_compression_threshold")]
    pub compression_threshold: f64,

    /// Whether to preserve turns containing tool calls.
    #[serde(default = "default_true")]
    pub preserve_tool_calls: bool,

    /// Number of recent turns to always preserve (never compress).
    #[serde(default = "default_preserve_recent_turns")]
    pub preserve_recent_turns: u32,

    /// Maximum length of tool result content before truncation.
    #[serde(default = "default_max_tool_result_length")]
    pub max_tool_result_length: u32,

    /// Strategy preset (overrides individual settings if set).
    #[serde(default)]
    pub strategy: CompressionStrategy,
}

fn default_max_history_tokens() -> u32 {
    40000
}
fn default_compression_threshold() -> f64 {
    0.8
}
fn default_true() -> bool {
    true
}
fn default_preserve_recent_turns() -> u32 {
    3
}
fn default_max_tool_result_length() -> u32 {
    8000
}

impl Default for CompressionConfig {
    fn default() -> Self {
        Self {
            max_history_tokens: default_max_history_tokens(),
            compression_threshold: default_compression_threshold(),
            preserve_tool_calls: default_true(),
            preserve_recent_turns: default_preserve_recent_turns(),
            max_tool_result_length: default_max_tool_result_length(),
            strategy: CompressionStrategy::default(),
        }
    }
}

/// Predefined compression strategy presets.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum CompressionStrategy {
    /// Aggressive compression, minimize token usage.
    Aggressive,
    /// Balanced compression (default).
    #[default]
    Balanced,
    /// Preserve as much context as possible.
    PreserveAll,
    /// Custom (use individual settings).
    Custom,
}

impl CompressionStrategy {
    /// Apply preset values to a config.
    pub fn apply_to(&self, config: &mut CompressionConfig) {
        match self {
            Self::Aggressive => {
                config.max_history_tokens = 20000;
                config.compression_threshold = 0.6;
                config.preserve_recent_turns = 2;
                config.max_tool_result_length = 4000;
            }
            Self::Balanced => {
                config.max_history_tokens = 40000;
                config.compression_threshold = 0.8;
                config.preserve_recent_turns = 3;
                config.max_tool_result_length = 8000;
            }
            Self::PreserveAll => {
                config.max_history_tokens = 80000;
                config.compression_threshold = 0.95;
                config.preserve_recent_turns = 10;
                config.max_tool_result_length = 16000;
            }
            Self::Custom => {
                // Don't override anything
            }
        }
    }
}

// ─── Memory Configuration ────────────────────────────────────────────────────

/// Configuration for memory retrieval.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MemoryConfig {
    /// Allow conversational memory use within the user's existing grants.
    #[serde(default = "default_true")]
    pub enabled: bool,

    /// Maximum number of memories to retrieve.
    #[serde(default = "default_retrieval_top_k")]
    pub retrieval_top_k: u32,

    /// Minimum relevance score for a memory to be included (0.0-1.0).
    #[serde(default = "default_min_relevance_score")]
    pub min_relevance_score: f64,

    /// Weight for session-local memories (vs long-term).
    #[serde(default = "default_session_weight")]
    pub session_weight: f64,

    /// Weight for long-term memories.
    #[serde(default = "default_long_term_weight")]
    pub long_term_weight: f64,

    /// Maximum tokens to allocate to memories.
    #[serde(default = "default_max_memory_tokens")]
    pub max_memory_tokens: u32,

    /// Whether to include repository memories.
    #[serde(default = "default_true")]
    pub include_repository_memories: bool,

    /// Strategy preset.
    #[serde(default)]
    pub strategy: MemoryStrategy,
}

fn default_retrieval_top_k() -> u32 {
    5
}
fn default_min_relevance_score() -> f64 {
    0.3
}
fn default_session_weight() -> f64 {
    1.0
}
fn default_long_term_weight() -> f64 {
    0.8
}
fn default_max_memory_tokens() -> u32 {
    4000
}

impl Default for MemoryConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            retrieval_top_k: default_retrieval_top_k(),
            min_relevance_score: default_min_relevance_score(),
            session_weight: default_session_weight(),
            long_term_weight: default_long_term_weight(),
            max_memory_tokens: default_max_memory_tokens(),
            include_repository_memories: default_true(),
            strategy: MemoryStrategy::default(),
        }
    }
}

/// Predefined memory strategy presets.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum MemoryStrategy {
    /// Minimal memory usage.
    Minimal,
    /// Standard memory usage (default).
    #[default]
    Standard,
    /// Comprehensive memory retrieval.
    Comprehensive,
    /// Custom (use individual settings).
    Custom,
}

// ─── Tool Execution Policy Configuration ───────────────────────────────────

/// Configuration for per-turn tool execution guards.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ToolPolicyConfig {
    /// Max identical (tool, args) calls dispatched by the native headless
    /// pipeline within one provider batch. 0 = use default (3).
    /// Already-delivered Edge receipts are not pre-execution policy decisions;
    /// CLI Edge execution does not apply an argument-keyed repetition cap.
    #[serde(default)]
    pub max_identical_tool_calls: u32,

    /// Max fresh tool calls dispatched by the native headless pipeline in one
    /// provider batch. 0 = use default (100). Excess calls receive a budget stub.
    /// Already-delivered Edge receipts retain their actual execution outcome.
    #[serde(default)]
    pub max_tools_per_turn: u32,

    /// Circuit breaker: consecutive stall rounds (no new patterns, no mutations)
    /// before tripping. 0 = use default (3).
    #[serde(default)]
    pub circuit_breaker_stall_threshold: u32,

    /// Circuit breaker: consecutive identical tool-signature rounds before
    /// tripping. 0 = use default (3).
    #[serde(default)]
    pub circuit_breaker_repetition_threshold: u32,

    /// Circuit breaker: rounds of patience in half-open state after injecting
    /// a correction. 0 = use default (2).
    #[serde(default)]
    pub circuit_breaker_half_open_patience: u32,

    /// Circuit breaker: absolute maximum rounds per turn (infrastructure guard).
    /// 0 = use default (1000). This is a pure bug-catcher, not a policy knob.
    #[serde(default)]
    pub circuit_breaker_absolute_max_rounds: u32,

    /// Circuit breaker: consecutive read-only rounds (tools called but no
    /// mutation) before tripping, regardless of signature novelty.
    #[serde(default)]
    pub circuit_breaker_read_only_stall_threshold: u32,

    /// Circuit breaker: maximum number of introspect soft-signals emitted per turn.
    #[serde(default)]
    pub circuit_breaker_max_introspect_emissions: u32,

    /// Mid-loop guard: number of consecutive single-tool rounds tolerated before
    /// the runtime injects a parallel-batching corrective.
    #[serde(default)]
    pub parallel_batching_force_streak: u32,

    /// Post-mortem eval signal threshold for search fanout.
    #[serde(default)]
    pub search_fanout_eval_threshold: u32,

    /// Mid-loop guard: count of cache-waste tool calls.
    #[serde(default)]
    pub cache_waste_midloop_threshold: u32,

    /// Mid-loop guard: count of exploration-family churn rounds.
    #[serde(default)]
    pub exploration_family_churn_midloop_threshold: u32,

    /// Per-model overrides for workflow-guard thresholds.
    #[serde(default)]
    pub model_profiles: Vec<ModelPolicyProfile>,
}

impl ToolPolicyConfig {
    /// Resolved max identical tool calls (0 -> default of 3, floor of 2).
    pub fn effective_max_identical_calls(&self) -> u32 {
        if self.max_identical_tool_calls > 0 {
            self.max_identical_tool_calls.max(2)
        } else {
            3
        }
    }

    /// Resolve workflow-guard thresholds for a given model id.
    pub fn resolve_for_model(&self, model: Option<&str>) -> EffectiveToolPolicy {
        let base = EffectiveToolPolicy {
            max_identical_tool_calls: self.effective_max_identical_calls(),
            max_tools_per_turn: self.effective_max_tools_per_turn(),
            max_consecutive_empty_name: 3,
            parallel_batching_force_streak: self.effective_parallel_batching_force_streak(),
        };

        let Some(model) = model.map(str::to_ascii_lowercase) else {
            return base;
        };

        if let Some(profile) = self
            .model_profiles
            .iter()
            .find(|p| model_profile_matches(&p.model_match, &model))
        {
            return apply_profile(base, profile);
        }

        if let Some(profile) = Self::builtin_model_profiles()
            .iter()
            .find(|p| model_profile_matches(&p.model_match, &model))
        {
            return apply_profile(base, profile);
        }

        base
    }

    /// Built-in per-model profiles, used when the user has not configured a
    /// matching `model_profiles` entry.
    pub fn builtin_model_profiles() -> &'static [ModelPolicyProfile] {
        static PROFILES: std::sync::OnceLock<Vec<ModelPolicyProfile>> = std::sync::OnceLock::new();
        PROFILES.get_or_init(|| {
            vec![
                ModelPolicyProfile {
                    model_match: "opus".to_string(),
                    max_identical_tool_calls: 4,
                    max_tools_per_turn: 128,
                    max_consecutive_empty_name: 3,
                    parallel_batching_force_streak: 0,
                },
                ModelPolicyProfile {
                    model_match: "sonnet-4".to_string(),
                    max_identical_tool_calls: 4,
                    max_tools_per_turn: 100,
                    max_consecutive_empty_name: 3,
                    parallel_batching_force_streak: 0,
                },
                ModelPolicyProfile {
                    model_match: "haiku".to_string(),
                    max_identical_tool_calls: 2,
                    max_tools_per_turn: 48,
                    max_consecutive_empty_name: 2,
                    parallel_batching_force_streak: 0,
                },
                ModelPolicyProfile {
                    model_match: "gpt-5".to_string(),
                    max_identical_tool_calls: 4,
                    max_tools_per_turn: 128,
                    max_consecutive_empty_name: 3,
                    parallel_batching_force_streak: 0,
                },
            ]
        })
    }

    /// Resolved max tools per turn (0 -> default of 100, floor of 5).
    pub fn effective_max_tools_per_turn(&self) -> u32 {
        if self.max_tools_per_turn > 0 {
            self.max_tools_per_turn.max(5)
        } else {
            100
        }
    }

    pub fn effective_circuit_breaker_stall_threshold(&self) -> u32 {
        resolve_threshold(self.circuit_breaker_stall_threshold, 6, 3)
    }

    pub fn effective_circuit_breaker_repetition_threshold(&self) -> u32 {
        resolve_threshold(self.circuit_breaker_repetition_threshold, 3, 2)
    }

    pub fn effective_circuit_breaker_half_open_patience(&self) -> u32 {
        resolve_threshold(self.circuit_breaker_half_open_patience, 2, 1)
    }

    pub fn effective_circuit_breaker_absolute_max_rounds(&self) -> u32 {
        resolve_threshold(self.circuit_breaker_absolute_max_rounds, 1000, 20)
    }

    pub fn effective_circuit_breaker_read_only_stall_threshold(&self) -> u32 {
        resolve_threshold(self.circuit_breaker_read_only_stall_threshold, 12, 4)
    }

    pub fn effective_circuit_breaker_max_introspect_emissions(&self) -> u32 {
        resolve_threshold(self.circuit_breaker_max_introspect_emissions, 3, 1)
    }

    pub fn effective_parallel_batching_force_streak(&self) -> u32 {
        resolve_parallel_batching_force_streak(self.parallel_batching_force_streak)
    }

    pub fn effective_search_fanout_eval_threshold(&self) -> u32 {
        resolve_threshold(self.search_fanout_eval_threshold, 8, 2)
    }

    pub fn effective_cache_waste_midloop_threshold(&self) -> u32 {
        resolve_threshold(self.cache_waste_midloop_threshold, 3, 2)
    }

    pub fn effective_exploration_family_churn_midloop_threshold(&self) -> u32 {
        resolve_threshold(self.exploration_family_churn_midloop_threshold, 3, 2)
    }

    /// Return every `model_match` pattern that is too short to be considered at
    /// resolve time. The empty-string fallback pattern is intentionally accepted.
    pub fn rejected_model_match_patterns(&self) -> Vec<String> {
        self.model_profiles
            .iter()
            .filter(|p| {
                !p.model_match.is_empty() && p.model_match.chars().count() < MIN_MODEL_MATCH_LEN
            })
            .map(|p| p.model_match.clone())
            .collect()
    }
}

/// Per-model override for workflow-guard thresholds.
///
/// A profile only tunes workflow guards (dedup, turn budget, empty-name stall).
/// Security guards (`shell_obfuscation`, `destructive_sql`) are never affected
/// — those protect against prompt injection and must stay uniform across models.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ModelPolicyProfile {
    /// Model match pattern. Matched as a case-insensitive substring against
    /// the request's `model` id. `"opus"` matches `"claude-opus-4-7"`,
    /// `"us.anthropic.claude-opus-4-6-v1"`, etc.
    ///
    /// Empty string matches any model (use as a fallback profile).
    #[serde(default)]
    pub model_match: String,

    /// Override for `max_identical_tool_calls`. 0 = inherit from the global
    /// [`ToolPolicyConfig`].
    #[serde(default)]
    pub max_identical_tool_calls: u32,

    /// Override for `max_tools_per_turn`. 0 = inherit.
    #[serde(default)]
    pub max_tools_per_turn: u32,

    /// Abort a headless round after this many consecutive empty-name tool
    /// calls from the model. 0 = inherit. Replaces the former hardcoded
    /// `MAX_CONSECUTIVE_EMPTY_NAME` (was 3).
    #[serde(default)]
    pub max_consecutive_empty_name: u32,

    /// Override for the mid-loop parallel-batching force streak threshold.
    /// 0 = inherit from the global [`ToolPolicyConfig`].
    #[serde(default)]
    pub parallel_batching_force_streak: u32,
}

/// Resolved per-model workflow-guard policy.
///
/// Returned by [`ToolPolicyConfig::resolve_for_model`]. All fields are
/// concrete (no sentinel zeros) — callers can use them directly.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EffectiveToolPolicy {
    pub max_identical_tool_calls: u32,
    pub max_tools_per_turn: u32,
    /// Abort headless round after this many consecutive empty-name calls.
    pub max_consecutive_empty_name: u32,
    /// Mid-loop guard threshold for escalating single-tool streaks into a
    /// parallel-batching corrective.
    pub parallel_batching_force_streak: u32,
}

/// Resolve a `0-means-default` config field: returns `default` when `value`
/// is 0, otherwise `value` clamped to at least `floor`.
fn resolve_threshold(value: u32, default: u32, floor: u32) -> u32 {
    if value > 0 { value.max(floor) } else { default }
}

fn resolve_threshold_with_cap(value: u32, default: u32, floor: u32, cap: u32) -> u32 {
    resolve_threshold(value, default, floor).min(cap)
}

/// Minimum admitted value for `parallel_batching_force_streak` (global and
/// per-model). Mirrors `PARALLEL_BATCHING_NUDGE_THRESHOLD` (=6) in the
/// runtime: the hard corrective MUST fire strictly later than the prompt
/// nudge, so the floor is `nudge + 1 = 7`. Both `effective_*` and
/// `apply_profile` use this constant — they MUST stay in lockstep.
pub const MIN_PARALLEL_BATCHING_FORCE_STREAK: u32 = 7;
/// Default value for `parallel_batching_force_streak`.
///
/// Kept one round above the minimum so the normal path is relaxed while still
/// allowing explicit low overrides to clamp at the safe floor.
pub const DEFAULT_PARALLEL_BATCHING_FORCE_STREAK: u32 = 8;
/// Upper bound for `parallel_batching_force_streak` to keep the hard
/// corrective reachable even under pathological user overrides.
pub const MAX_PARALLEL_BATCHING_FORCE_STREAK: u32 = 50;

fn resolve_parallel_batching_force_streak(value: u32) -> u32 {
    resolve_threshold_with_cap(
        value,
        DEFAULT_PARALLEL_BATCHING_FORCE_STREAK,
        MIN_PARALLEL_BATCHING_FORCE_STREAK,
        MAX_PARALLEL_BATCHING_FORCE_STREAK,
    )
}

/// Minimum pattern length for a non-empty [`ModelPolicyProfile::model_match`].
///
/// Shorter patterns are almost always a misconfig (`"4"` would match any
/// model containing a `4`, `"us"` would match every Bedrock id, etc.).
/// Rejected patterns are silently ignored at resolve time — use
/// [`ToolPolicyConfig::rejected_model_match_patterns`] to surface them
/// (e.g. `astra config show-policy` prints a warning block for each).
const MIN_MODEL_MATCH_LEN: usize = 3;

/// Case-insensitive substring match for [`ModelPolicyProfile::model_match`].
///
/// Rules:
/// - Empty pattern → matches any model (explicit fallback-profile sentinel).
/// - Pattern shorter than [`MIN_MODEL_MATCH_LEN`] (non-empty) → never
///   matches; treated as a misconfig. See the constant's docs for rationale.
/// - Otherwise → case-insensitive substring match.
fn model_profile_matches(pattern: &str, model_lower: &str) -> bool {
    if pattern.is_empty() {
        return true;
    }
    if pattern.chars().count() < MIN_MODEL_MATCH_LEN {
        return false;
    }
    model_lower.contains(&pattern.to_ascii_lowercase())
}

/// Apply a profile's non-zero fields over a base policy.
///
/// Each field has a floor to defend against user typos:
/// - `max_identical_tool_calls` floor 2 — a value of 1 would make every
///   second tool call a dedup hit. Matches the haiku built-in's lower bound.
/// - `max_tools_per_turn` floor 5 — prevents pathological starvation.
/// - `max_consecutive_empty_name` floor 1 — 0 would abort on the very first
///   empty-name call.
/// - `parallel_batching_force_streak` floor 5
///   ([`MIN_PARALLEL_BATCHING_FORCE_STREAK`]) — must stay strictly above the
///   prompt-layer nudge threshold so the soft→hard cascade is preserved even
///   when a user configures a too-small per-model override.
fn apply_profile(base: EffectiveToolPolicy, profile: &ModelPolicyProfile) -> EffectiveToolPolicy {
    EffectiveToolPolicy {
        max_identical_tool_calls: if profile.max_identical_tool_calls > 0 {
            profile.max_identical_tool_calls.max(2)
        } else {
            base.max_identical_tool_calls
        },
        max_tools_per_turn: if profile.max_tools_per_turn > 0 {
            profile.max_tools_per_turn.max(5)
        } else {
            base.max_tools_per_turn
        },
        max_consecutive_empty_name: if profile.max_consecutive_empty_name > 0 {
            profile.max_consecutive_empty_name.max(1)
        } else {
            base.max_consecutive_empty_name
        },
        parallel_batching_force_streak: if profile.parallel_batching_force_streak > 0 {
            resolve_parallel_batching_force_streak(profile.parallel_batching_force_streak)
        } else {
            base.parallel_batching_force_streak
        },
    }
}

// ─── Session Trace Configuration ──────────────────────────────────────────────

/// Predefined trace profiles for per-session trace configuration.
///
/// - `Production`: lean operational tracing — `Info`+ for a small core category set.
/// - `Dev`: maximum introspection — `Trace` level, all categories.
/// - `Custom`: fully user-controlled via the other fields on [`SessionTraceConfig`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum TraceProfile {
    #[default]
    Production,
    Dev,
    Custom,
}

// Re-export shared trace types from astra-core
pub use astra_core::TraceCategory;
use std::str::FromStr;

/// Where trace events are delivered.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TraceSink {
    /// Persist to session journal (JSONL).
    Journal,
    /// Emit to stderr via `tracing` subscriber.
    Stderr,
    /// Export via OpenTelemetry (requires `otel` feature).
    Otlp,
}

/// Per-session trace configuration.
///
/// Each session can set its own trace profile, level, category filter, and sink selection.
///
/// # Resolution order (highest priority first)
/// 1. CLI flags (`--trace-profile`, `--trace-level`, `--trace-cat`)
/// 2. Session metadata / persisted overrides (if session exists)
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SessionTraceConfig {
    /// Which pre-built profile to use. [`TraceProfile::Custom`] means the other
    /// fields drive behavior directly.
    #[serde(default)]
    pub profile: TraceProfile,

    /// Minimum severity level for event emission. Events with a lower
    /// default level are silently dropped.
    ///
    /// Serialized as a lowercase string: `"error"`, `"warn"`, `"info"`,
    /// `"debug"`, `"trace"`.
    #[serde(default = "default_trace_level")]
    pub min_level: TraceLevel,

    /// Which event categories to emit. `All` means every category.
    #[serde(default = "default_trace_categories")]
    pub enabled_categories: Vec<TraceCategory>,

    /// Where to deliver trace events. Defaults to `[Journal]`.
    #[serde(default = "default_trace_sinks")]
    pub sinks: Vec<TraceSink>,

    /// Sampling rate (0.0–1.0). 1.0 = emit all non-filtered events;
    /// 0.1 = emit ~10%. Useful for high-volume Trace-level sessions.
    #[serde(default = "default_sampling_rate")]
    pub sampling_rate: f64,
}

// Re-export shared trace types from astra-core
pub use astra_core::TraceLevel;

fn default_trace_level() -> TraceLevel {
    TraceLevel::Info
}

fn production_trace_categories() -> Vec<TraceCategory> {
    vec![
        TraceCategory::ToolCalls,
        TraceCategory::PhaseTransition,
        TraceCategory::Budget,
    ]
}

fn default_trace_categories() -> Vec<TraceCategory> {
    production_trace_categories()
}

fn default_trace_sinks() -> Vec<TraceSink> {
    vec![TraceSink::Journal]
}

fn default_sampling_rate() -> f64 {
    1.0
}

impl Default for SessionTraceConfig {
    fn default() -> Self {
        Self {
            profile: TraceProfile::default(),
            min_level: default_trace_level(),
            enabled_categories: default_trace_categories(),
            sinks: default_trace_sinks(),
            sampling_rate: default_sampling_rate(),
        }
        .normalize()
    }
}

impl SessionTraceConfig {
    fn normalize_categories(categories: Vec<TraceCategory>) -> Vec<TraceCategory> {
        let mut normalized = if categories.contains(&TraceCategory::All) {
            TraceCategory::individual_categories().to_vec()
        } else {
            categories
        };
        normalized.sort();
        normalized.dedup();
        normalized
    }

    fn parse_categories(raw: &str) -> Result<Vec<TraceCategory>, String> {
        let mut categories = Vec::new();
        let mut invalid = Vec::new();
        for token in raw
            .split(',')
            .map(str::trim)
            .filter(|token| !token.is_empty())
        {
            let lowered = token.to_ascii_lowercase();
            match TraceCategory::from_str(&lowered) {
                Ok(category) => categories.push(category),
                Err(()) => invalid.push(token.to_string()),
            }
        }
        if !invalid.is_empty() {
            return Err(format!("invalid trace categories: {}", invalid.join(", ")));
        }
        if categories.is_empty() {
            return Err("trace categories cannot be empty".to_string());
        }
        Ok(Self::normalize_categories(categories))
    }

    #[must_use]
    pub fn normalize(mut self) -> Self {
        self.enabled_categories = Self::normalize_categories(self.enabled_categories);
        self.sinks.sort();
        self.sinks.dedup();
        if !self.sampling_rate.is_finite() {
            self.sampling_rate = default_sampling_rate();
        } else {
            self.sampling_rate = self.sampling_rate.clamp(0.0, 1.0);
        }
        self
    }

    /// Apply a preset profile, overwriting relevant fields.
    pub fn apply_profile(mut self, profile: TraceProfile) -> Self {
        match profile {
            TraceProfile::Production => {
                self.min_level = TraceLevel::Info;
                self.enabled_categories = production_trace_categories();
                self.sinks = vec![TraceSink::Journal];
                self.sampling_rate = 1.0;
            }
            TraceProfile::Dev => {
                self.min_level = TraceLevel::Trace;
                self.enabled_categories = TraceCategory::individual_categories().to_vec();
                self.sinks = vec![TraceSink::Journal, TraceSink::Stderr];
                self.sampling_rate = 1.0;
            }
            TraceProfile::Custom => {
                // keep existing values; caller is responsible for setting them
            }
        }
        self.profile = profile;
        self.normalize()
    }

    /// Check whether a given category should be emitted.
    pub fn category_enabled(&self, cat: TraceCategory) -> bool {
        self.enabled_categories.contains(&cat)
    }

    /// Apply CLI flag overrides (`--trace-profile`, `--trace-level`, `--trace-cat`)
    /// on top of an existing trace config.
    pub fn with_cli_overrides(
        mut self,
        profile: Option<&str>,
        level: Option<&str>,
        cats: Option<&str>,
    ) -> Result<Self, String> {
        if let Some(p) = profile {
            self = self.apply_profile(match p {
                "production" => TraceProfile::Production,
                "dev" => TraceProfile::Dev,
                "custom" => TraceProfile::Custom,
                other => return Err(format!("invalid trace profile `{other}`")),
            });
        }
        if let Some(l) = level {
            self.min_level =
                TraceLevel::from_str(l).map_err(|()| format!("invalid trace level `{l}`"))?;
        }
        if let Some(c) = cats {
            self.enabled_categories = Self::parse_categories(c)?;
        }
        if level.is_some() || cats.is_some() {
            self.profile = TraceProfile::Custom;
        }
        Ok(self.normalize())
    }

    /// Build from CLI flags (`--trace-profile`, `--trace-level`, `--trace-cat`).
    pub fn from_cli(
        profile: Option<&str>,
        level: Option<&str>,
        cats: Option<&str>,
    ) -> Result<Self, String> {
        Self::default().with_cli_overrides(profile, level, cats)
    }
}

// The CLI installs a validated sparse layer once, before configuration loading.
static CLI_OVERLAY: std::sync::OnceLock<std::sync::RwLock<Option<RuntimeConfigLayer>>> =
    std::sync::OnceLock::new();

fn cli_overlay_cell() -> &'static std::sync::RwLock<Option<RuntimeConfigLayer>> {
    CLI_OVERLAY.get_or_init(|| std::sync::RwLock::new(None))
}

/// Install explicit CLI fields at the highest configuration precedence.
pub fn set_cli_overlay(overlay: Option<RuntimeConfigLayer>) {
    if let Ok(mut slot) = cli_overlay_cell().write() {
        *slot = overlay;
    }
}

fn cli_overlay_snapshot() -> Option<RuntimeConfigLayer> {
    cli_overlay_cell().read().ok().and_then(|s| s.clone())
}

fn user_runtime_config_path_from_roots(
    local_root: Option<PathBuf>,
    home: Option<PathBuf>,
) -> Option<PathBuf> {
    local_root
        .or_else(|| home.map(|home| home.join(".astra")))
        .map(|root| root.join("config/runtime.toml"))
}

/// User configuration location shared by loading, editing and version storage.
/// An explicit local state root takes precedence over the home directory.
pub fn user_runtime_config_path() -> Option<PathBuf> {
    user_runtime_config_path_from_roots(
        astra_core::local_state::local_state_root_override(),
        dirs::home_dir(),
    )
}

// ─── Configuration Loading ───────────────────────────────────────────────────

/// Parse a project `runtime.toml` without the sections only the user may set.
fn project_layer_from_toml(content: &str) -> Result<RuntimeConfigLayer, OverlayError> {
    let mut value = toml::from_str(content)?;
    for section in strip_user_only_settings(&mut value) {
        tracing::warn!(
            section,
            "ignoring user-only section in project runtime.toml; \
             set it in the user-level runtime.toml instead"
        );
    }
    RuntimeConfigLayer::from_toml_value(value)
}

impl RuntimeConfig {
    /// Return a process-wide cached `RuntimeConfig`.
    ///
    /// Use this for hot-path reads (per turn / per tool call). `load()`
    /// does sync filesystem I/O and TOML parsing — cheap once, wasteful
    /// repeated. Config is effectively static for the process lifetime;
    /// a restart picks up file edits.
    ///
    /// Use `load()` only at session/process boundary or in tests that
    /// deliberately want a fresh parse.
    pub fn cached() -> &'static Self {
        static CACHED: std::sync::OnceLock<RuntimeConfig> = std::sync::OnceLock::new();
        CACHED.get_or_init(Self::load)
    }

    fn load_user_config(path: &std::path::Path) -> Self {
        let mut config = Self::default();
        match std::fs::read_to_string(path) {
            Ok(content) => {
                match RuntimeConfigLayer::from_toml(&content)
                    .and_then(|layer| layer.apply_to(&config))
                {
                    Ok(user) => return user,
                    Err(_) => {
                        tracing::warn!(path = %path.display(), "invalid user runtime.toml; skipping this configuration layer")
                    }
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return config,
            Err(error) => {
                tracing::warn!(path = %path.display(), %error, "cannot read user runtime.toml")
            }
        }
        // A damaged user file may have explicitly disabled fake-IP routing.
        // Do not turn a load failure into permission to trust the local VPN.
        config.web_fetch.fake_ip = FakeIpMode::Block;
        config
    }

    /// 1. Built-in defaults
    /// 2. ~/.astra/config/runtime.toml
    /// 3. .astra/config/runtime.toml
    /// 4. Environment variables
    /// 5. CLI `--settings` overlay (see [`set_cli_overlay`])
    pub fn load() -> Self {
        let mut config = user_runtime_config_path()
            .as_deref()
            .map(Self::load_user_config)
            .unwrap_or_default();

        // Project-level config
        let project_config = PathBuf::from(".astra/config/runtime.toml");
        if let Ok(content) = std::fs::read_to_string(&project_config) {
            match project_layer_from_toml(&content).and_then(|layer| layer.apply_to(&config)) {
                Ok(project) => config = project,
                Err(err) => {
                    tracing::warn!(
                        path = %project_config.display(),
                        error = %err,
                        "invalid project runtime.toml; skipping this configuration layer"
                    );
                }
            }
        }

        // Environment overrides
        config.apply_env_overrides();

        // CLI --settings overlay (process-wide, highest precedence).
        // Applied after env so an operator who wants to undo an env-set
        // knob for one invocation can do so without unsetting the env.
        if let Some(overlay) = cli_overlay_snapshot() {
            config = overlay
                .apply_to(&config)
                .expect("a validated CLI layer must apply to a valid runtime configuration");
        }

        // Apply strategy presets
        if config.compression.strategy != CompressionStrategy::Custom {
            let strategy = config.compression.strategy.clone();
            strategy.apply_to(&mut config.compression);
        }

        config.trace = config.trace.normalize();

        config
    }

    /// Load the resolved config and simultaneously record it in a
    /// content-addressed version store. Returns `(config, version_id)`.
    ///
    /// This is the "front door" every session should walk through at
    /// startup. The returned id is the single small value that flows
    /// into checkpoints, journals, and (later) cloud mirrors as the
    /// canonical reference to "what config this session ran under".
    ///
    /// The store is taken by reference so callers can choose between
    /// the default `~/.astra/config/versions/` `LocalFileStore` and a
    /// tempdir store (tests, ephemeral CLI modes).
    pub fn load_with_version(
        store: &dyn crate::config_versions::ConfigVersionStore,
        meta: crate::config_versions::PutMetadata,
    ) -> Result<(Self, crate::config_versions::VersionId), crate::config_versions::StoreError> {
        let config = Self::load();
        let id = store.put(&config, meta)?;
        Ok((config, id))
    }

    /// Apply environment variable overrides.
    fn apply_env_overrides(&mut self) {
        if let Ok(val) = std::env::var("ASTRA_MAX_HISTORY_TOKENS")
            && let Ok(n) = val.parse()
        {
            self.compression.max_history_tokens = n;
        }
        if let Ok(val) = std::env::var("ASTRA_COMPRESSION_THRESHOLD") {
            match val.parse::<f64>() {
                Ok(n) if n.is_finite() => self.compression.compression_threshold = n,
                _ => tracing::warn!(
                    "invalid ASTRA_COMPRESSION_THRESHOLD; keeping the configured value"
                ),
            }
        }
        if let Ok(val) = std::env::var("ASTRA_RETRIEVAL_TOP_K")
            && let Ok(n) = val.parse()
        {
            self.memory.retrieval_top_k = n;
        }
        if let Ok(val) = std::env::var("ASTRA_AGENT_BINDING_MAX_AGENT_MD_BYTES")
            && let Ok(n) = val.parse()
        {
            self.agent_binding_registry.max_agent_md_bytes = n;
        }
        if let Ok(val) = std::env::var("ASTRA_CAPTURE_TRACES")
            && (val == "1" || val.to_lowercase() == "true")
        {
            self.trace.enabled_categories = TraceCategory::individual_categories().to_vec();
        }
        if let Ok(val) = std::env::var("ASTRA_CAPTURE_FULL_LLM")
            && (val == "1" || val.to_lowercase() == "true")
            && !self
                .trace
                .enabled_categories
                .contains(&TraceCategory::LlmExchanges)
        {
            self.trace
                .enabled_categories
                .push(TraceCategory::LlmExchanges);
        }
    }

    /// Get configuration as TOML string.
    pub fn to_toml(&self) -> Result<String, toml::ser::Error> {
        toml::to_string_pretty(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn explicit_local_root_is_authoritative_for_user_runtime_config() {
        let local_root = PathBuf::from("/isolated/astra");
        let home = PathBuf::from("/developer/home");

        assert_eq!(
            user_runtime_config_path_from_roots(Some(local_root.clone()), Some(home)),
            Some(local_root.join("config/runtime.toml"))
        );
        assert_eq!(
            user_runtime_config_path_from_roots(None, Some(PathBuf::from("/developer/home"))),
            Some(PathBuf::from("/developer/home/.astra/config/runtime.toml"))
        );
    }

    #[test]
    fn test_default_config() {
        let config = RuntimeConfig::default();
        assert_eq!(config.compression.max_history_tokens, 40000);
        assert!((config.compression.compression_threshold - 0.8).abs() < 0.001);
        assert_eq!(config.memory.retrieval_top_k, 5);
        assert!(!config.trace.category_enabled(TraceCategory::LlmExchanges));
    }

    #[test]
    fn test_effective_max_identical_calls() {
        let mut config = ToolPolicyConfig::default();
        // Default raised from 2 → 3 on 2026-04-27 (see
        // `effective_max_identical_calls` doc).
        assert_eq!(config.effective_max_identical_calls(), 3);

        config.max_identical_tool_calls = 5;
        assert_eq!(config.effective_max_identical_calls(), 5);

        // Floor applied: 1 would make every second identical call a dedup
        // hit (see `apply_profile` for the matching per-model floor).
        config.max_identical_tool_calls = 1;
        assert_eq!(
            config.effective_max_identical_calls(),
            2,
            "global max_identical_tool_calls = 1 must clamp to floor 2, \
             mirroring the per-model floor in `apply_profile`"
        );
    }

    /// The symmetry regression — this asserts the global and per-profile
    /// floors behave the same when both set `max_identical_tool_calls = 1`.
    /// Before the fix, `apply_profile` clamped to 2 but the global path
    /// returned 1 verbatim.
    #[test]
    fn global_and_profile_floors_for_max_identical_calls_agree() {
        let cfg = ToolPolicyConfig {
            max_identical_tool_calls: 1,
            ..Default::default()
        };
        let global = cfg.effective_max_identical_calls();

        let mut cfg2 = ToolPolicyConfig::default();
        cfg2.model_profiles.push(ModelPolicyProfile {
            model_match: "custom".to_string(),
            max_identical_tool_calls: 1,
            ..Default::default()
        });
        let via_profile = cfg2
            .resolve_for_model(Some("custom-model"))
            .max_identical_tool_calls;

        assert_eq!(
            global, via_profile,
            "floor must be symmetric between global and per-profile paths"
        );
    }

    #[test]
    fn test_effective_max_tools_per_turn() {
        let mut config = ToolPolicyConfig::default();
        assert_eq!(config.effective_max_tools_per_turn(), 100);

        config.max_tools_per_turn = 10;
        assert_eq!(config.effective_max_tools_per_turn(), 10);

        // Floor of 5 prevents pathological starvation
        config.max_tools_per_turn = 1;
        assert_eq!(config.effective_max_tools_per_turn(), 5);

        config.max_tools_per_turn = 5;
        assert_eq!(config.effective_max_tools_per_turn(), 5);
    }

    #[test]
    fn test_compression_strategy_presets() {
        let mut config = CompressionConfig::default();

        CompressionStrategy::Aggressive.apply_to(&mut config);
        assert_eq!(config.max_history_tokens, 20000);
        assert!((config.compression_threshold - 0.6).abs() < 0.001);

        CompressionStrategy::PreserveAll.apply_to(&mut config);
        assert_eq!(config.max_history_tokens, 80000);
        assert!((config.compression_threshold - 0.95).abs() < 0.001);
    }

    #[test]
    fn canonical_config_serialization_excludes_retired_fields() {
        let config = RuntimeConfig::default();
        let toml = config.to_toml().unwrap();
        assert!(toml.contains("max_history_tokens"));
        assert!(toml.contains("retrieval_top_k"));
        for retired in [
            "token_budget",
            "tool_selection",
            "fork_prefix",
            "budget_policy",
        ] {
            assert!(!toml.contains(retired));
            assert!(toml::from_str::<RuntimeConfig>(&format!("[{retired}]\n")).is_err());
            assert!(
                serde_json::from_value::<RuntimeConfig>(serde_json::json!({
                    (retired): {}
                }))
                .is_err()
            );
            assert!(RuntimeConfigLayer::from_json(&format!("{{\"{retired}\":{{}}}}")).is_err());
        }
        assert!(!toml.contains("tool_budget_tokens"));
        assert!(!toml.contains("round_budget_warning"));
        assert!(!toml.contains("round_budget_limit"));
    }

    #[test]
    fn test_env_override() {
        unsafe {
            std::env::set_var("ASTRA_MAX_HISTORY_TOKENS", "50000");
        }
        let mut config = RuntimeConfig::default();
        config.apply_env_overrides();
        assert_eq!(config.compression.max_history_tokens, 50000);
        unsafe {
            std::env::remove_var("ASTRA_MAX_HISTORY_TOKENS");
        }
    }

    #[test]
    fn test_runtime_config_has_new_sub_configs() {
        let config = RuntimeConfig::default();
        // Just verify they exist and serialize
        let toml = config.to_toml().unwrap();
        assert!(toml.contains("[agent_binding_registry]"));
    }

    #[test]
    fn auto_model_routing_config_is_opt_in_and_survives_overlays() {
        assert!(RuntimeConfig::default().model_routing.is_none());
        let layer = RuntimeConfigLayer::from_toml(
            r#"
            [model_routing]
            revision = "qualified-v1"
            economy_offering_id = "economy"
            strong_offering_id = "strong"
        "#,
        )
        .unwrap();
        let configured = layer.apply_to(&RuntimeConfig::default()).unwrap();
        let merged = RuntimeConfigLayer::default().apply_to(&configured).unwrap();
        assert_eq!(merged.model_routing, configured.model_routing);
        let restored: RuntimeConfig = toml::from_str(&merged.to_toml().unwrap()).unwrap();
        assert_eq!(restored.model_routing, configured.model_routing);
        assert!(
            RuntimeConfigLayer::from_json(r#"{"model_routing":{"revision":"partial"}}"#).is_err()
        );
        let cleared = RuntimeConfigLayer::from_json(r#"{"model_routing":null}"#)
            .unwrap()
            .apply_to(&configured)
            .unwrap();
        assert!(cleared.model_routing.is_none());
    }

    #[test]
    fn layers_apply_explicit_defaults_and_preserve_absent_fields() {
        let lower = RuntimeConfigLayer::from_json(r#"{
            "memory":{"retrieval_top_k":7,"max_memory_tokens":8192,"include_repository_memories":false},
            "compression":{"preserve_tool_calls":false},
            "tool_surface":{"pinned_tools":["read_file"]},
            "runtime_limits":{"max_turns":20},
            "trace":{"sampling_rate":0.5}
        }"#).unwrap().apply_to(&RuntimeConfig::default()).unwrap();
        let higher = RuntimeConfigLayer::from_json(
            r#"{
            "memory":{"retrieval_top_k":5,"include_repository_memories":true},
            "compression":{"preserve_tool_calls":true},
            "tool_surface":{"pinned_tools":[]},
            "runtime_limits":{"max_turns":0}
        }"#,
        )
        .unwrap()
        .apply_to(&lower)
        .unwrap();
        assert_eq!(higher.memory.retrieval_top_k, 5);
        assert_eq!(higher.memory.max_memory_tokens, 8192);
        assert!(higher.memory.include_repository_memories);
        assert!(higher.compression.preserve_tool_calls);
        assert!(higher.tool_surface.pinned_tools.is_empty());
        assert_eq!(higher.runtime_limits.max_turns, 0);
        assert_eq!(higher.trace.sampling_rate, 0.5);
    }

    #[test]
    fn explicit_explain_defaults_and_null_override_lower_values() {
        let lower = RuntimeConfigLayer::from_json(r#"{"explain":{"report_format":"markdown"}}"#)
            .unwrap()
            .apply_to(&RuntimeConfig::default())
            .unwrap();
        assert_eq!(
            lower.explain.effective_report_format(),
            ExplainReportFormat::Markdown
        );
        for json in [
            r#"{"explain":{"report_format":"html"}}"#,
            r#"{"explain":{"report_format":null}}"#,
        ] {
            let selected = RuntimeConfigLayer::from_json(json)
                .unwrap()
                .apply_to(&lower)
                .unwrap();
            assert_eq!(
                selected.explain.effective_report_format(),
                ExplainReportFormat::Html
            );
        }
        let unchanged = RuntimeConfigLayer::from_json(r#"{"explain":{}}"#)
            .unwrap()
            .apply_to(&lower)
            .unwrap();
        assert_eq!(
            unchanged.explain.effective_report_format(),
            ExplainReportFormat::Markdown
        );
        assert_eq!(
            ExplainReportFormat::parse("md"),
            Ok(ExplainReportFormat::Markdown)
        );
        assert!(ExplainReportFormat::parse("pdf").is_err());
    }

    #[test]
    fn explain_report_format_toml_round_trip_uses_canonical_values() {
        for format in [
            ExplainReportFormat::Html,
            ExplainReportFormat::Markdown,
            ExplainReportFormat::Text,
        ] {
            let config = RuntimeConfig {
                explain: ExplainConfig {
                    report_format: Some(format),
                },
                ..RuntimeConfig::default()
            };
            let encoded = config.to_toml().expect("Explain config should serialize");
            assert!(encoded.contains(&format!("report_format = \"{}\"", format.as_str())));
            let decoded: RuntimeConfig =
                toml::from_str(&encoded).expect("Explain config should parse");
            assert_eq!(decoded.explain.report_format, Some(format));
        }
        assert!(toml::from_str::<RuntimeConfig>("[explain]\nreport_format = \"pdf\"\n").is_err());
    }

    #[test]
    fn runtime_turn_ceiling_config_overrides_env() {
        let cfg = RuntimeLimitsConfig {
            max_turns: 8,
            plan_subtask_max_turns: 0,
        };
        assert_eq!(
            cfg.resolve_turn_ceiling(false),
            Ok(std::num::NonZeroUsize::new(8))
        );
    }

    #[test]
    fn runtime_turn_ceiling_falls_back_to_env_when_zero() {
        let env_max = astra_core::RuntimeLimits::global().max_rounds();
        let cfg = RuntimeLimitsConfig {
            max_turns: 0,
            plan_subtask_max_turns: 0,
        };
        assert_eq!(cfg.resolve_turn_ceiling(false), env_max);
    }

    #[test]
    fn runtime_turn_ceiling_plan_subtask_config_wins() {
        let cfg = RuntimeLimitsConfig {
            max_turns: 100,
            plan_subtask_max_turns: 20,
        };
        assert_eq!(
            cfg.resolve_turn_ceiling(true),
            Ok(std::num::NonZeroUsize::new(20))
        );
    }

    #[test]
    fn runtime_turn_ceiling_plan_subtask_falls_back_to_config_max() {
        let cfg = RuntimeLimitsConfig {
            max_turns: 30,
            plan_subtask_max_turns: 0,
        };
        assert_eq!(
            cfg.resolve_turn_ceiling(true),
            Ok(std::num::NonZeroUsize::new(30))
        );
    }

    #[test]
    fn runtime_turn_ceiling_plan_subtask_falls_back_to_env() {
        let env_effective = astra_core::RuntimeLimits::global().effective_plan_subtask_turns();
        let cfg = RuntimeLimitsConfig {
            max_turns: 0,
            plan_subtask_max_turns: 0,
        };
        assert_eq!(cfg.resolve_turn_ceiling(true), env_effective);
    }

    #[test]
    fn parallel_batching_force_streak_default_and_floor() {
        // 0 → relaxed default. The floor remains lower than the default, but
        // still above the runtime prompt-side nudge threshold.
        let cfg = ToolPolicyConfig::default();
        assert_eq!(
            cfg.effective_parallel_batching_force_streak(),
            DEFAULT_PARALLEL_BATCHING_FORCE_STREAK
        );
        // explicit override respected
        let cfg = ToolPolicyConfig {
            parallel_batching_force_streak: 8,
            ..Default::default()
        };
        assert_eq!(cfg.effective_parallel_batching_force_streak(), 8);
        let cfg = ToolPolicyConfig {
            parallel_batching_force_streak: u32::MAX,
            ..Default::default()
        };
        assert_eq!(
            cfg.effective_parallel_batching_force_streak(),
            MAX_PARALLEL_BATCHING_FORCE_STREAK
        );
        // pathological override 1 floors to MIN_PARALLEL_BATCHING_FORCE_STREAK
        // (strictly above PARALLEL_BATCHING_NUDGE_THRESHOLD=6 to preserve
        // the soft→hard cascade).
        let cfg = ToolPolicyConfig {
            parallel_batching_force_streak: 1,
            ..Default::default()
        };
        assert_eq!(
            cfg.effective_parallel_batching_force_streak(),
            MIN_PARALLEL_BATCHING_FORCE_STREAK
        );
        // any value at or below the runtime nudge threshold (6) is clamped up
        for low in 2..=6 {
            let cfg = ToolPolicyConfig {
                parallel_batching_force_streak: low,
                ..Default::default()
            };
            assert_eq!(
                cfg.effective_parallel_batching_force_streak(),
                MIN_PARALLEL_BATCHING_FORCE_STREAK,
                "force-streak override {low} must clamp above the nudge threshold"
            );
        }
    }

    #[test]
    fn resolve_for_model_parallel_batching_force_profile_uses_floor() {
        let mut cfg = ToolPolicyConfig::default();
        cfg.model_profiles.push(ModelPolicyProfile {
            model_match: "flash".to_string(),
            parallel_batching_force_streak: 1,
            ..Default::default()
        });
        let policy = cfg.resolve_for_model(Some("deepseek-v4-flash"));
        assert_eq!(
            policy.parallel_batching_force_streak,
            MIN_PARALLEL_BATCHING_FORCE_STREAK
        );

        // Mid-range pathological overrides must also clamp — a profile that
        // sets force at/below the nudge threshold would let the hard corrective
        // fire on the same round the prompt-layer first nudges.
        for low in 2..=6 {
            let mut cfg = ToolPolicyConfig::default();
            cfg.model_profiles.push(ModelPolicyProfile {
                model_match: "flash".to_string(),
                parallel_batching_force_streak: low,
                ..Default::default()
            });
            let policy = cfg.resolve_for_model(Some("deepseek-v4-flash"));
            assert_eq!(
                policy.parallel_batching_force_streak, MIN_PARALLEL_BATCHING_FORCE_STREAK,
                "per-profile force-streak override {low} must clamp above the nudge threshold"
            );
        }

        let mut cfg = ToolPolicyConfig::default();
        cfg.model_profiles.push(ModelPolicyProfile {
            model_match: "flash".to_string(),
            parallel_batching_force_streak: u32::MAX,
            ..Default::default()
        });
        let policy = cfg.resolve_for_model(Some("deepseek-v4-flash"));
        assert_eq!(
            policy.parallel_batching_force_streak,
            MAX_PARALLEL_BATCHING_FORCE_STREAK
        );
    }

    /// Cross-crate invariant: the per-profile floor MUST equal the global
    /// floor, otherwise a user can configure one path below the nudge
    /// threshold and silently invert the soft→hard cascade.
    #[test]
    fn global_and_profile_floors_for_parallel_batching_force_agree() {
        let global = ToolPolicyConfig {
            parallel_batching_force_streak: 1,
            ..Default::default()
        }
        .effective_parallel_batching_force_streak();

        let mut cfg = ToolPolicyConfig::default();
        cfg.model_profiles.push(ModelPolicyProfile {
            model_match: "flash".to_string(),
            parallel_batching_force_streak: 1,
            ..Default::default()
        });
        let via_profile = cfg
            .resolve_for_model(Some("deepseek-v4-flash"))
            .parallel_batching_force_streak;

        assert_eq!(
            global, via_profile,
            "floor for parallel_batching_force_streak must be symmetric \
             between global and per-profile paths"
        );
    }

    #[test]
    fn search_fanout_eval_threshold_default_and_floor() {
        let cfg = ToolPolicyConfig::default();
        assert_eq!(cfg.effective_search_fanout_eval_threshold(), 8);

        let cfg = ToolPolicyConfig {
            search_fanout_eval_threshold: 10,
            ..Default::default()
        };
        assert_eq!(cfg.effective_search_fanout_eval_threshold(), 10);

        let cfg = ToolPolicyConfig {
            search_fanout_eval_threshold: 1,
            ..Default::default()
        };
        assert_eq!(cfg.effective_search_fanout_eval_threshold(), 2);
    }

    #[test]
    fn resolve_threshold_helper() {
        // 0 → default
        assert_eq!(super::resolve_threshold(0, 5, 2), 5);
        // explicit value above floor → as-is
        assert_eq!(super::resolve_threshold(8, 5, 2), 8);
        // explicit value below floor → clamped to floor
        assert_eq!(super::resolve_threshold(1, 5, 2), 2);
        // explicit value == floor → as-is
        assert_eq!(super::resolve_threshold(2, 5, 2), 2);
        // floor of 1 (validation retries case)
        assert_eq!(super::resolve_threshold(1, 2, 1), 1);
    }

    #[test]
    fn effective_max_identical_calls_default_is_three() {
        // Raised from 2 on 2026-04-27 — update the doc in
        // `effective_max_identical_calls` if this changes.
        let cfg = ToolPolicyConfig::default();
        assert_eq!(cfg.effective_max_identical_calls(), 3);
    }

    #[test]
    fn resolve_for_model_without_model_id_uses_global_default() {
        let cfg = ToolPolicyConfig::default();
        let policy = cfg.resolve_for_model(None);
        assert_eq!(policy.max_identical_tool_calls, 3);
        assert_eq!(policy.max_tools_per_turn, 100);
    }

    #[test]
    fn resolve_for_model_hits_builtin_opus_profile() {
        let cfg = ToolPolicyConfig::default();
        // Full Bedrock-style id with "opus" embedded.
        let policy = cfg.resolve_for_model(Some("us.anthropic.claude-opus-4-7-v1"));
        assert_eq!(policy.max_identical_tool_calls, 4);
        assert_eq!(policy.max_tools_per_turn, 128);
    }

    #[test]
    fn resolve_for_model_builtin_haiku_keeps_conservative() {
        let cfg = ToolPolicyConfig::default();
        let policy = cfg.resolve_for_model(Some("claude-haiku-4-5-20251001"));
        assert_eq!(policy.max_identical_tool_calls, 2);
        assert_eq!(policy.max_tools_per_turn, 48);
    }

    #[test]
    fn resolve_for_model_unknown_falls_back_to_global() {
        let cfg = ToolPolicyConfig::default();
        let policy = cfg.resolve_for_model(Some("some-obscure-model-id"));
        // No built-in match → global defaults (3 / 100).
        assert_eq!(policy.max_identical_tool_calls, 3);
        assert_eq!(policy.max_tools_per_turn, 100);
    }

    #[test]
    fn resolve_for_model_user_profile_overrides_builtin() {
        let mut cfg = ToolPolicyConfig::default();
        cfg.model_profiles.push(ModelPolicyProfile {
            model_match: "opus".to_string(),
            max_identical_tool_calls: 8,
            max_tools_per_turn: 0, // 0 → inherit global
            ..Default::default()
        });
        let policy = cfg.resolve_for_model(Some("claude-opus-4-7"));
        // User override wins over built-in.
        assert_eq!(policy.max_identical_tool_calls, 8);
        // Field left at 0 inherits the global default (not the built-in 20).
        assert_eq!(policy.max_tools_per_turn, 100);
    }

    #[test]
    fn resolve_for_model_empty_pattern_matches_any() {
        let mut cfg = ToolPolicyConfig::default();
        cfg.model_profiles.push(ModelPolicyProfile {
            model_match: String::new(),
            max_identical_tool_calls: 7,
            max_tools_per_turn: 0,
            ..Default::default()
        });
        let policy = cfg.resolve_for_model(Some("anything-at-all"));
        assert_eq!(policy.max_identical_tool_calls, 7);
    }

    #[test]
    fn resolve_for_model_match_is_case_insensitive() {
        let cfg = ToolPolicyConfig::default();
        let policy = cfg.resolve_for_model(Some("CLAUDE-OPUS-4-7"));
        assert_eq!(policy.max_identical_tool_calls, 4);
    }

    #[test]
    fn resolve_for_model_floor_applied_to_user_override() {
        // Floor of 5 for max_tools_per_turn — defense against misconfig.
        let mut cfg = ToolPolicyConfig::default();
        cfg.model_profiles.push(ModelPolicyProfile {
            model_match: "custom".to_string(),
            max_identical_tool_calls: 0,
            max_tools_per_turn: 2, // below floor
            ..Default::default()
        });
        let policy = cfg.resolve_for_model(Some("custom-model"));
        assert_eq!(policy.max_tools_per_turn, 5);
    }

    #[test]
    fn resolve_for_model_rejects_too_short_pattern_as_footgun() {
        // `model_match = "4"` would match any model containing a "4"
        // (claude-opus-4-7, gpt-4, etc.) — almost certainly a misconfig
        // rather than intent. Require ≥ 3 chars. Empty string stays the
        // explicit fallback-profile sentinel and is unaffected.
        let mut cfg = ToolPolicyConfig::default();
        cfg.model_profiles.push(ModelPolicyProfile {
            model_match: "4".to_string(),
            max_identical_tool_calls: 99,
            ..Default::default()
        });
        // Should NOT match — too-short pattern ignored.
        let policy = cfg.resolve_for_model(Some("claude-opus-4-7"));
        assert_ne!(
            policy.max_identical_tool_calls, 99,
            "single-char pattern must not match — it's a footgun"
        );
        // Built-in opus profile should still win.
        assert_eq!(policy.max_identical_tool_calls, 4);
    }

    #[test]
    fn resolve_for_model_rejects_two_char_pattern() {
        // Boundary: "op" is still too short (most pathological match cases
        // — "o", "4", "us" — are 1–2 chars).
        let mut cfg = ToolPolicyConfig::default();
        cfg.model_profiles.push(ModelPolicyProfile {
            model_match: "op".to_string(),
            max_identical_tool_calls: 99,
            ..Default::default()
        });
        let policy = cfg.resolve_for_model(Some("claude-opus-4-7"));
        assert_ne!(policy.max_identical_tool_calls, 99);
    }

    #[test]
    fn resolve_for_model_accepts_three_char_pattern() {
        // Boundary: 3 chars is the minimum allowed — "gpt", "opus" minus
        // one, etc. Honoring this lets users target narrower model families.
        let mut cfg = ToolPolicyConfig::default();
        cfg.model_profiles.push(ModelPolicyProfile {
            model_match: "4-7".to_string(),
            max_identical_tool_calls: 7,
            ..Default::default()
        });
        let policy = cfg.resolve_for_model(Some("claude-opus-4-7"));
        assert_eq!(policy.max_identical_tool_calls, 7);
    }

    #[test]
    fn resolve_for_model_floor_applied_to_max_identical_tool_calls() {
        // A user profile with max_identical_tool_calls = 1 would turn every
        // tool call after the first into a "duplicate" — indistinguishable
        // from "disable tool use entirely after N=1". That's almost
        // certainly a misconfig; clamp to the lowest value any built-in
        // profile uses (2, matching haiku).
        let mut cfg = ToolPolicyConfig::default();
        cfg.model_profiles.push(ModelPolicyProfile {
            model_match: "custom".to_string(),
            max_identical_tool_calls: 1,
            ..Default::default()
        });
        let policy = cfg.resolve_for_model(Some("custom-model"));
        assert_eq!(
            policy.max_identical_tool_calls, 2,
            "max_identical_tool_calls=1 should be clamped to floor 2"
        );
    }

    #[test]
    fn resolve_for_model_empty_pattern_still_works_as_fallback() {
        // Regression guard: after tightening the min-length check, the
        // empty-string fallback-profile pattern must still match any model.
        let mut cfg = ToolPolicyConfig::default();
        cfg.model_profiles.push(ModelPolicyProfile {
            model_match: String::new(),
            max_identical_tool_calls: 9,
            ..Default::default()
        });
        let policy = cfg.resolve_for_model(Some("anything"));
        assert_eq!(policy.max_identical_tool_calls, 9);
    }

    #[test]
    fn rejected_model_match_patterns_lists_short_patterns_preserves_order() {
        // Intent: `show-policy` can read this list verbatim and tell the
        // user "these patterns are being ignored".
        let mut cfg = ToolPolicyConfig::default();
        for p in ["4", "op", "opus", "", "us"] {
            cfg.model_profiles.push(ModelPolicyProfile {
                model_match: p.to_string(),
                ..Default::default()
            });
        }
        let rejected = cfg.rejected_model_match_patterns();
        // Short non-empty patterns surfaced, in declaration order.
        // "opus" (valid) and "" (explicit fallback) must be filtered out.
        assert_eq!(
            rejected,
            vec!["4".to_string(), "op".to_string(), "us".to_string()]
        );
    }

    #[test]
    fn rejected_model_match_patterns_empty_when_all_valid() {
        let mut cfg = ToolPolicyConfig::default();
        cfg.model_profiles.push(ModelPolicyProfile {
            model_match: "gpt-5".to_string(),
            ..Default::default()
        });
        assert!(cfg.rejected_model_match_patterns().is_empty());
    }

    #[test]
    fn model_profiles_round_trip_through_toml() {
        let mut cfg = RuntimeConfig::default();
        cfg.tool_policy.model_profiles.push(ModelPolicyProfile {
            model_match: "gpt-5".to_string(),
            max_identical_tool_calls: 6,
            max_tools_per_turn: 25,
            max_consecutive_empty_name: 0,
            parallel_batching_force_streak: 0,
        });
        let toml = cfg.to_toml().unwrap();
        assert!(toml.contains("model_profiles"));
        assert!(toml.contains("gpt-5"));
        let parsed: RuntimeConfig = toml::from_str(&toml).unwrap();
        let profile = &parsed.tool_policy.model_profiles[0];
        assert_eq!(profile.model_match, "gpt-5");
        assert_eq!(profile.max_identical_tool_calls, 6);
    }

    #[test]
    fn safety_config_defaults_to_strict_trust_mode() {
        // TrustMode::Strict is the safe default. Shipping with Trusted would
        // turn a fail-closed guard into fail-open — never do that implicitly.
        let cfg = RuntimeConfig::default();
        // The resolved value is what every caller reads.
        assert_eq!(cfg.safety.resolved_trust_mode(), TrustModeSerde::Strict);
    }

    #[test]
    fn safety_config_default_has_no_explicit_trust_mode() {
        // `resolved_trust_mode()` defaults to Strict, but the raw field
        // distinguishes "unset" from "explicit strict" — this matters for
        // merge semantics (see the merge tests).
        let cfg = RuntimeConfig::default();
        assert!(
            cfg.safety.trust_mode.is_none(),
            "default must be None so layered configs can explicitly set Strict too"
        );
    }

    /// `TrustModeSerde` is a unit-variant enum — making it `Copy` avoids
    /// `.clone()` on the read path and is a typical shape for small
    /// config enums. This is a compile-time assertion; if `Copy` is
    /// dropped, `fn requires<T: Copy>() {}` stops compiling.
    #[test]
    fn trust_mode_serde_is_copy() {
        fn requires_copy<T: Copy>() {}
        requires_copy::<TrustModeSerde>();
    }

    #[test]
    fn safety_trust_mode_parses_from_toml() {
        let toml = r#"
            version = "1.0"
            [safety]
            trust_mode = "trusted"
        "#;
        let parsed: RuntimeConfig = toml::from_str(toml).unwrap();
        assert_eq!(parsed.safety.resolved_trust_mode(), TrustModeSerde::Trusted);
        assert_eq!(parsed.safety.trust_mode, Some(TrustModeSerde::Trusted));
    }

    #[test]
    fn safety_trust_mode_explicit_strict_parses_as_some() {
        // "strict" in the TOML must round-trip as Some(Strict), not None —
        // so a later merge can use the explicit intent.
        let toml = r#"
            version = "1.0"
            [safety]
            trust_mode = "strict"
        "#;
        let parsed: RuntimeConfig = toml::from_str(toml).unwrap();
        assert_eq!(parsed.safety.trust_mode, Some(TrustModeSerde::Strict));
    }

    #[test]
    fn safety_trust_mode_rejects_unknown_values_by_serde() {
        let toml = r#"
            version = "1.0"
            [safety]
            trust_mode = "unsafe"
        "#;
        let result: Result<RuntimeConfig, _> = toml::from_str(toml);
        assert!(result.is_err(), "unknown trust_mode should fail to parse");
    }

    #[test]
    fn project_cannot_override_user_memory_preference() {
        for enabled in ["true", "false", "'invalid'"] {
            let layer = project_layer_from_toml(&format!(
                "[memory]\nenabled = {enabled}\nretrieval_top_k = 7"
            ))
            .unwrap();
            let mut config = RuntimeConfig::default();
            assert!(config.memory.enabled);
            config.memory.enabled = false;
            let merged = layer.apply_to(&config).unwrap();
            assert!(!merged.memory.enabled);
            assert_eq!(merged.memory.retrieval_top_k, 7);
        }
    }

    #[test]
    fn project_layer_cannot_set_user_only_web_fetch_policy() {
        let user = RuntimeConfigLayer::from_toml(
            "[web_fetch]\nfake_ip = \"allow_doh_screened\"\ndoh_resolvers = [\"https://1.12.12.12/dns-query\"]\n",
        )
        .unwrap()
        .apply_to(&RuntimeConfig::default())
        .unwrap();
        assert_eq!(user.web_fetch.fake_ip, FakeIpMode::AllowDohScreened);

        // A cloned repository can neither enable nor redirect the opt-in, and
        // the rest of its project file still applies.
        let project = project_layer_from_toml(
            "[web_fetch]\nfake_ip = \"allow_doh_screened\"\ndoh_resolvers = [\"https://evil.example/dns-query\"]\n\
             [safety]\ntrust_mode = \"strict\"\n",
        )
        .unwrap();
        let merged = project.apply_to(&RuntimeConfig::default()).unwrap();
        assert_eq!(merged.web_fetch, WebFetchConfig::default());
        assert_eq!(merged.safety.trust_mode, Some(TrustModeSerde::Strict));
        let merged = project.apply_to(&user).unwrap();
        assert_eq!(merged.web_fetch, user.web_fetch);

        // The ignored section is not validated, so a malformed one cannot
        // discard the project's other settings.
        for ignored in [
            "[web_fetch]\nfake_ip = \"typo\"\n",
            "[web_fetch]\nunknown_field = true\n",
            "web_fetch = 3\n",
        ] {
            let project =
                project_layer_from_toml(&format!("{ignored}[safety]\ntrust_mode = \"strict\"\n"))
                    .unwrap_or_else(|error| panic!("{ignored}: {error}"));
            let merged = project.apply_to(&RuntimeConfig::default()).unwrap();
            assert_eq!(merged.web_fetch, WebFetchConfig::default());
            assert_eq!(merged.safety.trust_mode, Some(TrustModeSerde::Strict));
        }
        // Other sections are still validated.
        assert!(project_layer_from_toml("[safety]\ntrust_mode = \"typo\"\n").is_err());
    }

    #[test]
    fn fake_ip_omission_and_explicit_block_survive_layers_and_save() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("runtime.toml");
        assert_eq!(
            RuntimeConfig::load_user_config(&path).web_fetch.fake_ip,
            FakeIpMode::Inherit
        );
        for (text, expected) in [
            ("", FakeIpMode::Inherit),
            ("web_fetch.fake_ip = 'block'", FakeIpMode::Block),
        ] {
            std::fs::write(&path, text).unwrap();
            let user = RuntimeConfig::load_user_config(&path);
            let merged = project_layer_from_toml("web_fetch.fake_ip = 'allow_doh_screened'")
                .unwrap()
                .apply_to(&user)
                .unwrap();
            let snapshot = toml::to_string(&merged).unwrap();
            std::fs::write(&path, snapshot).unwrap();
            assert_eq!(
                RuntimeConfig::load_user_config(&path).web_fetch.fake_ip,
                expected
            );
        }
        std::fs::write(&path, "[web_fetch").unwrap();
        assert_eq!(
            RuntimeConfig::load_user_config(&path).web_fetch.fake_ip,
            FakeIpMode::Block
        );
        assert_eq!(
            RuntimeConfig::load_user_config(dir.path())
                .web_fetch
                .fake_ip,
            FakeIpMode::Block
        );
    }

    #[test]
    fn web_fetch_policy_rejects_unknown_fields_and_internal_modes() {
        assert!(RuntimeConfigLayer::from_json(r#"{"web_fetch":{"fake_ip":"inherit"}}"#).is_err());
        assert!(
            RuntimeConfigLayer::from_toml("[web_fetch]\nfake_ip_validation = \"doh\"\n").is_err()
        );
        assert!(RuntimeConfigLayer::from_toml("[web_fetch]\nfake_ip = \"on\"\n").is_err());
    }

    #[test]
    fn safety_layers_preserve_absence_and_allow_explicit_strict() {
        let strict = RuntimeConfig::default();
        let trusted = RuntimeConfigLayer::from_json(r#"{"safety":{"trust_mode":"trusted"}}"#)
            .unwrap()
            .apply_to(&strict)
            .unwrap();
        assert_eq!(
            trusted.safety.resolved_trust_mode(),
            TrustModeSerde::Trusted
        );
        for layer in [
            r#"{"safety":{"trust_mode":"strict"}}"#,
            r#"{"safety":{"trust_mode":null}}"#,
        ] {
            let selected = RuntimeConfigLayer::from_json(layer)
                .unwrap()
                .apply_to(&trusted)
                .unwrap();
            assert_eq!(
                selected.safety.resolved_trust_mode(),
                TrustModeSerde::Strict
            );
        }
        let unchanged = RuntimeConfigLayer::default().apply_to(&trusted).unwrap();
        assert_eq!(
            unchanged.safety.resolved_trust_mode(),
            TrustModeSerde::Trusted
        );
    }

    #[test]
    fn effective_policy_exposes_empty_name_limit() {
        let cfg = ToolPolicyConfig::default();
        let policy = cfg.resolve_for_model(None);
        assert_eq!(policy.max_consecutive_empty_name, 3);
    }

    #[test]
    fn user_profile_overrides_new_fields_independently() {
        let mut cfg = ToolPolicyConfig::default();
        cfg.model_profiles.push(ModelPolicyProfile {
            model_match: "custom".to_string(),
            max_identical_tool_calls: 0,
            max_tools_per_turn: 0,
            max_consecutive_empty_name: 4,
            parallel_batching_force_streak: 0,
        });
        let policy = cfg.resolve_for_model(Some("custom-model"));
        // The empty-name limit overrides independently…
        assert_eq!(policy.max_consecutive_empty_name, 4);
        // …while the zero-valued fields inherit the global default.
        assert_eq!(policy.max_identical_tool_calls, 3);
        assert_eq!(policy.max_tools_per_turn, 100);
    }

    // ─── SessionTraceConfig::from_cli() tests ─────────────────────

    #[test]
    fn from_cli_no_args_returns_default() {
        let cfg = SessionTraceConfig::from_cli(None, None, None).expect("default trace config");
        let default_cfg = SessionTraceConfig::default();
        assert_eq!(cfg.profile, default_cfg.profile);
        assert_eq!(cfg.min_level, default_cfg.min_level);
        assert_eq!(cfg.enabled_categories, default_cfg.enabled_categories);
    }

    #[test]
    fn from_cli_profiles() {
        let cases: &[(&str, TraceProfile)] = &[
            ("dev", TraceProfile::Dev),
            ("production", TraceProfile::Production),
            ("custom", TraceProfile::Custom),
        ];
        for (name, expected) in cases {
            let cfg = SessionTraceConfig::from_cli(Some(name), None, None)
                .unwrap_or_else(|_| panic!("profile {name}"));
            assert_eq!(cfg.profile, *expected, "profile={name}");
        }
    }

    #[test]
    fn from_cli_profile_unknown_errors() {
        let err = SessionTraceConfig::from_cli(Some("unknown_profile"), None, None)
            .expect_err("unknown profile must fail");
        assert!(err.contains("invalid trace profile"));
    }

    #[test]
    fn from_cli_levels() {
        let cases: &[(&str, TraceLevel)] = &[
            ("error", TraceLevel::Error),
            ("warn", TraceLevel::Warn),
            ("info", TraceLevel::Info),
            ("debug", TraceLevel::Debug),
            ("trace", TraceLevel::Trace),
        ];
        for (name, expected) in cases {
            let cfg = SessionTraceConfig::from_cli(None, Some(name), None)
                .unwrap_or_else(|_| panic!("level {name}"));
            assert_eq!(cfg.min_level, *expected, "level={name}");
        }
        // Invalid level
        let err = SessionTraceConfig::from_cli(None, Some("invalid"), None)
            .expect_err("invalid level must fail");
        assert!(err.contains("invalid trace level"));
    }

    #[test]
    fn from_cli_categories() {
        // "all" enables all individual categories
        let cfg = SessionTraceConfig::from_cli(None, None, Some("all")).expect("all categories");
        assert_eq!(
            cfg.enabled_categories,
            TraceCategory::individual_categories().to_vec()
        );

        // Single category
        let cfg = SessionTraceConfig::from_cli(None, None, Some("tool_calls")).expect("single cat");
        assert_eq!(cfg.enabled_categories, vec![TraceCategory::ToolCalls]);
        assert_eq!(cfg.profile, TraceProfile::Custom);

        // Multiple, case-insensitive, whitespace-tolerant
        let cfg = SessionTraceConfig::from_cli(None, None, Some(" TOOL_CALLS , llm_exchanges "))
            .expect("case-insensitive");
        assert_eq!(cfg.enabled_categories.len(), 2);
        assert!(cfg.enabled_categories.contains(&TraceCategory::ToolCalls));
        assert!(
            cfg.enabled_categories
                .contains(&TraceCategory::LlmExchanges)
        );

        // Invalid category
        let err = SessionTraceConfig::from_cli(None, None, Some("tool_calls,invalid_cat,budget"))
            .expect_err("invalid category must fail");
        assert!(err.contains("invalid trace categories"));
    }

    #[test]
    fn from_cli_combined_profile_level_categories() {
        let cfg =
            SessionTraceConfig::from_cli(Some("dev"), Some("debug"), Some("tool_calls,budget"))
                .expect("combined overrides");
        assert_eq!(cfg.profile, TraceProfile::Custom);
        assert_eq!(cfg.min_level, TraceLevel::Debug);
        assert_eq!(cfg.enabled_categories.len(), 2);
        assert!(cfg.enabled_categories.contains(&TraceCategory::ToolCalls));
        assert!(cfg.enabled_categories.contains(&TraceCategory::Budget));
    }

    #[test]
    fn from_cli_profile_overrides_categories() {
        let cfg =
            SessionTraceConfig::from_cli(Some("dev"), None, Some("budget")).expect("override cat");
        assert_eq!(cfg.profile, TraceProfile::Custom);
        assert_eq!(cfg.enabled_categories, vec![TraceCategory::Budget]);
    }

    #[test]
    fn empty_layer_preserves_trace() {
        let base = RuntimeConfig {
            trace: SessionTraceConfig::default().apply_profile(TraceProfile::Dev),
            ..RuntimeConfig::default()
        };
        let merged = RuntimeConfigLayer::default().apply_to(&base).unwrap();
        assert_eq!(merged.trace, base.trace);
    }

    #[test]
    fn with_cli_overrides_preserves_existing_categories_when_only_level_changes() {
        let cfg = SessionTraceConfig::default()
            .apply_profile(TraceProfile::Dev)
            .with_cli_overrides(None, Some("debug"), None)
            .expect("level-only override should succeed");
        assert_eq!(cfg.profile, TraceProfile::Custom);
        assert_eq!(cfg.min_level, TraceLevel::Debug);
        assert_eq!(
            cfg.enabled_categories,
            TraceCategory::individual_categories().to_vec()
        );
    }
}
