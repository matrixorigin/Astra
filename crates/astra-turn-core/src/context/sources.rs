//! Structured data source catalog for the context pipeline.
//!
//! `ContextSources` is the "information_schema" — the pipeline's typed view
//! of all data that can flow into an LLM context. It replaces the flat
//! `AgenticLoopState` as the pipeline's interface.
//!
//! 8 tiers ordered by volatility (most stable first). The Plan phase reads
//! only what it needs; the Bind phase fetches from all tiers Plan selected.

use serde_json::Value;

use crate::microcompact::ProviderCacheStrategy;
use crate::pipeline_config::ProviderCachePolicy;
use crate::pipeline_stats::PipelineStats;
use crate::recovery_state::RecoveryState;
use crate::section_types::{CacheScope, PromptSection, PromptTokenBucket, estimate_text_tokens};
use crate::session_latches::SessionLatches;
use crate::token_accounting::TokenAccounting;
use crate::working_memory::WorkingMemoryState;

// ── ContextChannelProvider: framework+policy trait for prompt-section injection ──

/// A typed context channel that produces prompt sections for LLM injection.
///
/// Replaces the ad-hoc `edge_profile` string-key pattern with a trait-based
/// framework, modelled after the [`SkillProvider`] trait in `astra-skills`.
/// Each channel (lessons, feedback rules, memoria insights, etc.) implements
/// this trait; the [`ChannelAssembler`] collects from all registered providers
/// and routes output according to each provider's cache scope.
///
/// This makes channel collection explicit and auditable: the assembler walks
/// the registered provider vector in registration order, and policy filtering
/// is applied before any provider output is accepted.
pub trait ContextChannelProvider: Send + Sync {
    /// Unique channel identifier for policy filtering and observability.
    fn channel_id(&self) -> &'static str;

    /// Cache scope for this channel's output.
    /// - `Session` → routed to `extra_stable_sections` (cached prefix). The
    ///   provider still rebuilds the section every turn; if its versioned
    ///   source changes, different bytes naturally invalidate that prefix.
    /// - `None`   → routed to `extra_dynamic_sections` (per-turn volatile)
    fn cache_scope(&self) -> CacheScope;

    /// Optional token bucket override. Defaults to `Environment`.
    fn token_bucket(&self) -> PromptTokenBucket {
        PromptTokenBucket::Environment
    }

    /// Produce the prompt section for this turn.
    /// Returns `None` when this channel has nothing to contribute.
    fn provide(&self, turn_index: u32) -> Option<PromptSection>;
}

/// Policy controlling which context channels are active.
///
/// Analogous to `SkillSurfacingPolicy` — filters channels by id and
/// enforces activation conditions (e.g. minimum turn index).
#[derive(Clone, Debug, Default)]
pub struct ContextChannelPolicy {
    /// Channels to suppress even if they produce content.
    pub suppressed: std::collections::HashSet<&'static str>,
    /// Minimum turn index before any channel activates (global gate).
    pub min_turn: Option<u32>,
}

impl ContextChannelPolicy {
    #[must_use]
    pub fn allows(&self, channel_id: &str, turn_index: u32) -> bool {
        if self.suppressed.contains(channel_id) {
            return false;
        }
        if let Some(min_turn) = self.min_turn {
            if turn_index < min_turn {
                return false;
            }
        }
        true
    }
}

/// Assembles prompt sections from registered [`ContextChannelProvider`]s,
/// respecting the [`ContextChannelPolicy`].
///
/// This is the single extraction point — analogous to `PolicyScopedSkillResolver`
/// in the skill framework. Callers register providers and call `assemble()`
/// to collect all active channel outputs.
pub struct ChannelAssembler {
    providers: Vec<Box<dyn ContextChannelProvider>>,
    policy: ContextChannelPolicy,
}

impl ChannelAssembler {
    #[must_use]
    pub fn new(
        providers: Vec<Box<dyn ContextChannelProvider>>,
        policy: ContextChannelPolicy,
    ) -> Self {
        Self { providers, policy }
    }

    /// Collect sections from all allowed providers.
    ///
    /// Returns `(stable_sections, dynamic_sections)` partitioned by cache scope.
    #[must_use]
    pub fn assemble(&self, turn_index: u32) -> (Vec<PromptSection>, Vec<PromptSection>) {
        let mut stable = Vec::new();
        let mut dynamic = Vec::new();
        for provider in &self.providers {
            if !self.policy.allows(provider.channel_id(), turn_index) {
                continue;
            }
            if let Some(mut section) = provider.provide(turn_index) {
                // Read each provider decision once for an emitted section. A
                // provider is expected to be pure, but evaluating the
                // decision once keeps routing and metadata assignment
                // coherent if a future implementation derives it from
                // mutable configuration, without doing work for `None`.
                let scope = provider.cache_scope();
                let token_bucket = provider.token_bucket();
                // Provider declares scope; override section's scope + bucket
                section.scope = scope;
                section.token_bucket = token_bucket;
                match scope {
                    CacheScope::Global | CacheScope::Session => stable.push(section),
                    CacheScope::None => dynamic.push(section),
                }
            }
        }
        (stable, dynamic)
    }
}

/// A structured memory item retrieved before entering the pure core pipeline.
///
/// Core still performs no Memoria I/O; this metadata gives Plan/Bind enough
/// catalog information to rank, deduplicate, and budget memory content instead
/// of treating recall as one opaque text blob.
#[derive(Debug, Clone, PartialEq)]
pub struct MemoryEntry {
    /// Stable backend identity. Prompt-facing runtime recall must preserve it
    /// across process boundaries for traceability and deduplication.
    pub memory_id: Option<String>,
    /// Backend memory classification (`semantic`, `episodic`, `profile`, ...).
    pub memory_type: Option<String>,
    /// Byte range of the note in the trimmed body, excluding prompt-only guidance.
    pub preview_range: std::ops::Range<usize>,
    /// The final preference on an opening page with more records available.
    pub profile_cursor: bool,
    pub content: String,
    pub relevance_score: f64,
    pub source: Option<String>,
    pub token_estimate: u32,
    pub freshness_turn: Option<u32>,
    pub content_hash: u64,
}

impl MemoryEntry {
    pub const PROFILE: &str = "memoria.profile";
    pub const PROJECT: &str = "memoria.project";
    pub const TOPIC: &str = "memoria.topic";
    pub const COMPACTION_WORKING: &str = "memoria.compaction_working";
    const INVENTORY_NOTICE: &str = "memoria.compaction_inventory_notice";

    /// An omission notice describes the whole result set, not a scored record.
    #[must_use]
    pub fn inventory_notice() -> Self {
        Self::new(concat!(
            "Some session working memories may be missing from this context; ",
            "use the memory tool to recall them if relevant."
        ))
        .with_source(Self::INVENTORY_NOTICE)
    }

    pub(crate) fn index_layer(&self) -> Option<u8> {
        match self.source.as_deref() {
            Some(Self::PROFILE) => Some(1),
            Some(Self::PROJECT) => Some(2),
            Some(Self::TOPIC) => Some(3),
            _ => None,
        }
    }

    pub(crate) fn is_inventory_notice(&self) -> bool {
        self.source.as_deref() == Some(Self::INVENTORY_NOTICE)
    }

    #[must_use]
    pub fn new(content: impl Into<String>) -> Self {
        Self::scored(content, 0.0)
    }

    #[must_use]
    pub fn scored(content: impl Into<String>, relevance_score: f64) -> Self {
        let content = content.into();
        let token_estimate = crate::section_types::estimate_text_tokens(&content);
        let content_hash = stable_content_hash(&content);
        Self {
            memory_id: None,
            memory_type: None,
            preview_range: 0..content.trim().len(),
            profile_cursor: false,
            content,
            relevance_score,
            source: None,
            token_estimate,
            freshness_turn: None,
            content_hash,
        }
    }

    #[must_use]
    pub fn with_source(mut self, source: impl Into<String>) -> Self {
        self.source = Some(source.into());
        self
    }

    #[must_use]
    pub fn with_memory_identity(
        mut self,
        memory_id: impl Into<String>,
        memory_type: impl Into<String>,
    ) -> Self {
        self.memory_id = Some(memory_id.into());
        self.memory_type = Some(memory_type.into());
        self
    }

    #[must_use]
    pub fn with_freshness_turn(mut self, turn: u32) -> Self {
        self.freshness_turn = Some(turn);
        self
    }

    #[must_use]
    pub fn with_token_estimate(mut self, token_estimate: u32) -> Self {
        self.token_estimate = token_estimate;
        self
    }
}

fn stable_content_hash(content: &str) -> u64 {
    const FNV_OFFSET: u64 = 0xcbf29ce484222325;
    const FNV_PRIME: u64 = 0x00000100000001b3;

    content.as_bytes().iter().fold(FNV_OFFSET, |hash, byte| {
        (hash ^ u64::from(*byte)).wrapping_mul(FNV_PRIME)
    })
}

/// The catalog that the pipeline queries during Plan and Bind.
///
/// All references are immutable — the pipeline never mutates its sources.
/// The loop orchestrator owns the mutable state and constructs this view
/// before each pipeline invocation.
pub struct ContextSources<'a> {
    pub statics: &'a StaticSections,
    pub agent: &'a AgentContext,
    pub latches: &'a SessionLatches,
    pub session: &'a SessionContext,
    pub turn: &'a TurnState,
    pub external: &'a ExternalSources,
    pub working_memory: Option<&'a WorkingMemoryState>,
    pub stats: &'a PipelineStats,
}

/// Pre-compiled static text sections. Immutable after build.
#[derive(Debug, Clone)]
pub struct StaticSections {
    pub core_rules: PromptSection,
    pub safety: PromptSection,
    pub planning_protocol: PromptSection,
    pub coding_discipline: PromptSection,
    pub turn_discipline: PromptSection,
    pub plan_execution: PromptSection,
    pub output_format: PromptSection,
    pub tool_error_recovery: PromptSection,
}

/// Agent-level context. Set at init, stable for agent lifetime.
#[derive(Debug, Clone, Default)]
pub struct AgentContext {
    pub agent_id: String,
    pub persona: String,
    pub tool_schemas: Vec<Value>,
    pub skill_names: Vec<String>,
    pub delegation_targets: Vec<String>,
}

/// Session-level context. Most fields are stable within a session; the
/// deferred-tool block is stable for the current admitted capability epoch.
/// When runtime admission changes the discoverable surface, the changed bytes
/// deliberately establish a new cache epoch rather than being treated as
/// ordinary per-turn prose.
#[derive(Debug, Clone, Default)]
pub struct SessionContext {
    pub session_id: String,
    pub run_id: String,
    pub model_id: String,
    pub provider_name: String,
    /// Output capacity already excluded from `model_limit` by the runtime's
    /// resolved context-window policy. The planner applies only predicted
    /// output growth beyond this guarantee.
    pub pre_reserved_output_tokens: u32,
    /// Prompt-side capacity presented to the planner. Runtime paths resolve
    /// this after static output/summary/protocol reserves; legacy callers
    /// with no pre-reserve retain the shared-window behavior.
    pub model_limit: u32,
    pub provider_policy: ProviderCachePolicy,
    pub provider_strategy: ProviderCacheStrategy,
    /// Exact resolved cache protocol for this request, independent of the
    /// older provider policy that conflates uncached and prefix strategies.
    pub cache_protocol: crate::cache_placement::CacheProtocol,
    pub project_context: String,
    pub edge_profile: EdgeProfile,
    pub self_model: Option<String>,
    /// Pre-rendered `<deferred-tools>` system block. The planner keeps this
    /// field in Session scope for the current runtime admission epoch. Empty
    /// when no tools are deferred.
    pub deferred_tools_block: String,
    /// Pre-rendered `<available_skills>` system block. Session-scoped.
    /// Empty when no skills are loaded.
    pub skill_listing_block: String,
    /// Session-creation date (YYYY-MM-DD). Historical metadata only.
    /// The runtime supplies the current turn's clock outside the cached prefix.
    pub current_date: String,
    /// Authenticated user identity. Session-stable; injected into
    /// RuntimeIdentity so the model knows who it is talking to.
    pub user_id: Option<String>,
}

/// Edge profile — workspace and runtime environment info.
#[derive(Debug, Clone, Default)]
pub struct EdgeProfile {
    pub cwd: Option<String>,
    pub git_branch: Option<String>,
    pub os: Option<String>,
    pub shell: Option<String>,
    pub agent_id: Option<String>,
    pub edge_executor_id: Option<String>,
}

/// Per-turn mutable state — the "working set."
///
/// This is a typed view over the relevant subset of `AgenticLoopState`.
/// The ~125 execution-machinery fields stay in the loop orchestrator.
#[derive(Debug)]
pub struct TurnState {
    pub messages: Vec<Value>,
    pub tool_results: Vec<Value>,
    pub tokens: TokenAccounting,
    pub active_skills: Vec<String>,
    pub turn_index: u32,
    pub recovery: RecoveryState,
    /// The user's latest message text (for memory retrieval queries).
    pub last_user_message: String,
}

/// External data sources — fetched on demand, not owned by the pipeline.
///
/// Each field is a pre-computed prompt fragment from the runtime. The pipeline
/// includes non-empty fields in the RuntimeIdentity section (per-turn dynamic).
/// This keeps all runtime-specific logic in the runtime crate while the pipeline
/// owns structure, ordering, and cache optimization.
#[derive(Default)]
pub struct ExternalSources {
    /// Memory entries already retrieved by the runtime before entering the
    /// pure core pipeline. Core does not perform Memoria I/O.
    pub memory_entries: Vec<MemoryEntry>,
    /// Delegation system override (injected by orchestrator).
    pub system_override: Option<String>,
    /// Plan-in-progress reminder ("You are executing step 3 of 5...").
    pub plan_context: Option<String>,
    /// Tool round guidance (budget warning, batching nudge, etc.).
    pub tool_guidance: Option<String>,
    /// Skill effort/agent_type hint ("effort: high", "agent: reviewer").
    pub effort_hint: Option<String>,

    /// **Session-stable** pre-built sections — bridge-composed content
    /// that persists across turns (skill hint, accumulated feedback rules,
    /// self-awareness hint, any caller-composed static snippet).
    ///
    /// Bound into the `RuntimeIdentity` section (Session scope), so they
    /// sit BEFORE the Session→None cache marker and participate in
    /// Anthropic's per-session prompt cache. Empty by default; callers
    /// opt-in per fragment.
    ///
    /// Split from the legacy single `extra_dynamic_sections` field after
    /// observing that the bridge was shoving session-stable content into
    /// the volatile lane, losing ~6kB of cacheable tokens per turn.
    pub extra_stable_sections: Vec<PromptSection>,

    /// **Turn-volatile** pre-built sections — bridge-composed content
    /// that can change every turn (session anchor, memoria insights that
    /// rotate, recent-arg hints, per-turn tool round guidance).
    ///
    /// Bound into the `RuntimeVolatile` section (None scope), so they sit
    /// AFTER the Session→None cache marker and can churn freely without
    /// invalidating the cached session prefix.
    pub extra_dynamic_sections: Vec<PromptSection>,
}

impl StaticSections {
    /// Collect all static sections into a Vec for iteration.
    pub fn as_vec(&self) -> Vec<&PromptSection> {
        vec![
            &self.core_rules,
            &self.safety,
            &self.planning_protocol,
            &self.coding_discipline,
            &self.turn_discipline,
            &self.plan_execution,
            &self.output_format,
            &self.tool_error_recovery,
        ]
    }

    /// Total estimated tokens across all static sections.
    pub fn total_tokens_estimate(&self) -> u32 {
        self.as_vec()
            .iter()
            .map(|s| estimate_text_tokens(&s.text))
            .sum()
    }
}

impl StaticSections {
    /// Build a minimal StaticSections for testing.
    /// Available in tests (both unit and integration).
    pub fn test_default() -> Self {
        use crate::context_assembly_trace::PromptTraceSignals;
        use crate::section_types::CacheScope;
        Self {
            core_rules: PromptSection {
                text: "You are an expert.".into(),
                scope: CacheScope::Global,
                token_bucket: crate::section_types::PromptTokenBucket::BasePersona,
                trace_signals: PromptTraceSignals::default(),
            },
            safety: PromptSection::stable("Refuse harmful requests.", CacheScope::Global),
            planning_protocol: PromptSection::stable("Plan carefully.", CacheScope::Global),
            coding_discipline: PromptSection::stable("Read before write.", CacheScope::Global),
            turn_discipline: PromptSection::stable("Announce actions.", CacheScope::Global),
            plan_execution: PromptSection::stable(
                "Execute plan subtasks faithfully.",
                CacheScope::Global,
            ),
            output_format: PromptSection::stable("Be concise.", CacheScope::Global),
            tool_error_recovery: PromptSection::stable("Retry on error.", CacheScope::Global),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct CountingProvider {
        scope_calls: Arc<AtomicUsize>,
        bucket_calls: Arc<AtomicUsize>,
    }

    impl ContextChannelProvider for CountingProvider {
        fn channel_id(&self) -> &'static str {
            "counting"
        }

        fn cache_scope(&self) -> CacheScope {
            self.scope_calls.fetch_add(1, Ordering::Relaxed);
            CacheScope::Session
        }

        fn token_bucket(&self) -> PromptTokenBucket {
            self.bucket_calls.fetch_add(1, Ordering::Relaxed);
            PromptTokenBucket::Environment
        }

        fn provide(&self, _turn_index: u32) -> Option<PromptSection> {
            Some(PromptSection::dynamic(
                "counted",
                PromptTokenBucket::Environment,
            ))
        }
    }

    #[test]
    fn static_sections_as_vec_has_8_entries() {
        let s = StaticSections::test_default();
        assert_eq!(s.as_vec().len(), 8);
    }

    #[test]
    fn static_sections_total_tokens_nonzero() {
        let s = StaticSections::test_default();
        assert!(s.total_tokens_estimate() > 0);
    }

    #[test]
    fn static_sections_total_tokens_uses_shared_unicode_estimator() {
        let mut s = StaticSections::test_default();
        s.core_rules.text = "你好世界".into();
        s.safety.text.clear();
        s.planning_protocol.text.clear();
        s.coding_discipline.text.clear();
        s.turn_discipline.text.clear();
        s.plan_execution.text.clear();
        s.output_format.text.clear();
        s.tool_error_recovery.text.clear();

        assert_eq!(
            s.total_tokens_estimate(),
            crate::section_types::estimate_text_tokens("你好世界")
        );
    }

    #[test]
    fn edge_profile_default_is_empty() {
        let e = EdgeProfile::default();
        assert!(e.cwd.is_none());
        assert!(e.git_branch.is_none());
    }

    #[test]
    fn channel_assembler_evaluates_provider_routing_once() {
        let provider = CountingProvider {
            scope_calls: Arc::new(AtomicUsize::new(0)),
            bucket_calls: Arc::new(AtomicUsize::new(0)),
        };
        let scope_calls = Arc::clone(&provider.scope_calls);
        let bucket_calls = Arc::clone(&provider.bucket_calls);
        let assembler =
            ChannelAssembler::new(vec![Box::new(provider)], ContextChannelPolicy::default());

        let (stable, dynamic) = assembler.assemble(0);

        assert_eq!(stable.len(), 1);
        assert!(dynamic.is_empty());
        assert_eq!(scope_calls.load(Ordering::Relaxed), 1);
        assert_eq!(bucket_calls.load(Ordering::Relaxed), 1);
        assert_eq!(stable[0].scope, CacheScope::Session);
        assert_eq!(stable[0].token_bucket, PromptTokenBucket::Environment);
    }
}
