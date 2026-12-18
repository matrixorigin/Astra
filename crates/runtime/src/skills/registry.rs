//! Unified skill registry — aggregates skills from multiple providers.
//!
//! Skills are merged from all providers with priority-ordered resolution:
//! local > bundled > database > mcp > plugin.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, RwLock};

use astra_skills::providers::mcp::McpSkillProvider;
use astra_turn_core::section_types::estimate_text_tokens;

use super::activation::ConditionalSkillTracker;
use super::manifest::{LoadedSkill, SkillManifest, SkillSourceKind};
use super::traits::{ResolvedSkill, SkillError, SkillProvider, SkillToolInfo};

// ── Cached skill entry ───────────────────────────────────────────────────────

struct CachedSkill {
    manifest: SkillManifest,
    provider: Arc<dyn SkillProvider>,
    loaded: tokio::sync::OnceCell<LoadedSkill>,
}

// Local discovery reads the full front matter. A cold load may pick up
// edited prose, but must not silently change what the caller authorized.
// Hosted directories only advertise names and resolve the contract on use.
fn matches_discovery(before: &SkillManifest, after: &SkillManifest) -> bool {
    before.name == after.name
        && before.source == after.source
        && before.user_invocable == after.user_invocable
        && (before.source != SkillSourceKind::Local
            || (before.paths == after.paths
                && before
                    .aliases
                    .iter()
                    .all(|alias| after.aliases.contains(alias))
                && before.arguments == after.arguments
                && before.required_capabilities == after.required_capabilities
                && before.dependencies == after.dependencies
                && before.execution_context == after.execution_context
                && before.execution_topology() == after.execution_topology()
                && before.allowed_tools == after.allowed_tools
                && before.max_tokens == after.max_tokens
                && before.hooks == after.hooks
                && before.trust_tier == after.trust_tier
                && before.composition == after.composition
                && before.input_schema == after.input_schema
                && before.output_schema == after.output_schema
                && before.success_criteria == after.success_criteria
                && before.remote_url == after.remote_url
                && before.forward_headers == after.forward_headers
                && before.required_headers == after.required_headers
                && before.agent_type == after.agent_type
                && before.effort == after.effort))
}

/// One provider that could not participate in a discovery pass.
///
/// Discovery is intentionally partial: a remote catalog outage must not erase
/// working local skills or prevent the CLI from becoming interactive.  The
/// caller decides how to surface these typed failures for its product surface.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SkillDiscoveryFailure {
    pub source: SkillSourceKind,
    pub message: String,
}

/// Stable result of a discovery pass, including partial provider failures.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SkillDiscoveryReport {
    pub registered: Vec<String>,
    pub failures: Vec<SkillDiscoveryFailure>,
}

// ── UnifiedSkillRegistry ─────────────────────────────────────────────────────

/// Default metadata-token budget for skill registration.
const DEFAULT_METADATA_BUDGET: u32 = 10_000;

/// Read the metadata budget from `ASTRA_SKILL_METADATA_BUDGET`.
///
/// When unset, returns `DEFAULT_METADATA_BUDGET` (10_000 tokens — roughly
/// 100 skills at 100 tokens each). Setting the value to `0` disables the
/// cap entirely (useful for benchmarking large skill catalogs).
fn default_metadata_budget() -> u32 {
    match std::env::var("ASTRA_SKILL_METADATA_BUDGET") {
        Ok(raw) => match raw.trim().parse::<u32>() {
            Ok(0) => u32::MAX,
            Ok(n) => n,
            Err(_) => DEFAULT_METADATA_BUDGET,
        },
        Err(_) => DEFAULT_METADATA_BUDGET,
    }
}

/// Aggregates skills from multiple providers with priority-ordered resolution.
pub struct UnifiedSkillRegistry {
    providers: Vec<Arc<dyn SkillProvider>>,
    cache: RwLock<HashMap<String, Arc<CachedSkill>>>,
    conditional_skills: RwLock<Vec<SkillManifest>>,
    conditional_tracker: RwLock<ConditionalSkillTracker>,
    /// Token budget for metadata.
    metadata_budget: u32,
    /// Shared MCP provider for dynamic skill registration from MCP connections.
    mcp_provider: Arc<McpSkillProvider>,
}

impl UnifiedSkillRegistry {
    pub fn new() -> Self {
        let mcp = Arc::new(McpSkillProvider::new());
        Self {
            providers: vec![mcp.clone()],
            cache: RwLock::new(HashMap::new()),
            conditional_skills: RwLock::new(Vec::new()),
            conditional_tracker: RwLock::new(ConditionalSkillTracker::new()),
            metadata_budget: default_metadata_budget(),
            mcp_provider: mcp,
        }
    }

    pub fn with_budget(mut self, budget: u32) -> Self {
        self.metadata_budget = budget;
        self
    }

    /// Add a skill provider.
    pub fn add_provider(&mut self, provider: Box<dyn SkillProvider>) {
        self.providers.push(provider.into());
    }

    /// Priority order for source kinds (lower = higher priority).
    fn source_priority(kind: &SkillSourceKind) -> u8 {
        match kind {
            SkillSourceKind::Local => 0,
            SkillSourceKind::Bundled => 1,
            SkillSourceKind::Database => 2,
            SkillSourceKind::Mcp => 3,
            SkillSourceKind::Plugin => 4,
        }
    }

    /// Discover only sources guaranteed to be process-local.
    ///
    /// This is the startup baseline for interactive clients. Database, MCP and
    /// plugin providers are deliberately deferred so network or subprocess
    /// latency can never delay the first usable frame.
    pub async fn discover_local_bootstrap(&self) -> Result<SkillDiscoveryReport, SkillError> {
        self.discover_report(false).await
    }

    /// Discover every provider and preserve partial failures as typed data.
    pub async fn discover_all_report(&self) -> Result<SkillDiscoveryReport, SkillError> {
        self.discover_report(true).await
    }

    /// Compatibility-free convenience for runtime callers that only consume
    /// the registered names. Provider failures are logged structurally instead
    /// of writing directly into an application's terminal surface.
    pub async fn discover_all(&self) -> Result<Vec<String>, SkillError> {
        let report = self.discover_all_report().await?;
        for failure in &report.failures {
            tracing::warn!(
                source = failure.source.as_str(),
                error = %failure.message,
                "skill provider discovery unavailable"
            );
        }
        Ok(report.registered)
    }

    async fn discover_report(
        &self,
        include_external: bool,
    ) -> Result<SkillDiscoveryReport, SkillError> {
        let mut all_manifests = Vec::new();
        let mut failures = Vec::new();

        for provider in &self.providers {
            let source = provider.source_kind();
            if !include_external
                && !matches!(source, SkillSourceKind::Local | SkillSourceKind::Bundled)
            {
                continue;
            }
            // Keep the instance that built the index alive with its entries.
            // A later refresh may still be waiting on another provider.
            let provider = provider.for_discovery().unwrap_or_else(|| provider.clone());
            match provider.discover().await {
                Ok(manifests) => all_manifests.extend(
                    manifests
                        .into_iter()
                        .map(|manifest| (manifest, provider.clone())),
                ),
                Err(error) => failures.push(SkillDiscoveryFailure {
                    source,
                    message: error.to_string(),
                }),
            }
        }

        // Stable source priority determines collision resolution and budget order.
        all_manifests.sort_by_key(|(manifest, _)| Self::source_priority(&manifest.source));

        let mut cache = self
            .cache
            .write()
            .map_err(|e| SkillError::Internal(format!("cache lock poisoned: {e}")))?;
        let mut conditional = self
            .conditional_skills
            .write()
            .map_err(|e| SkillError::Internal(format!("conditional lock poisoned: {e}")))?;

        // Clear stale state before re-populating.
        cache.clear();
        conditional.clear();

        // Reset conditional activation tracker so deleted/renamed skills
        // don't linger as "activated" after re-discovery.
        if let Ok(mut tracker) = self.conditional_tracker.write() {
            tracker.reset();
        }

        let mut registered = Vec::new();
        let mut total_tokens: u32 = 0;
        // Resolve canonical names before aliases, including names from later
        // providers. An alias must never shadow another advertised identity.
        let mut names = HashSet::new();
        let mut selected = Vec::new();
        for (manifest, provider) in all_manifests {
            let tokens = manifest.metadata_tokens();
            if tokens > self.metadata_budget - total_tokens {
                continue;
            }
            if names.insert(manifest.name.to_ascii_lowercase()) {
                total_tokens += tokens;
                selected.push((manifest, provider));
            }
        }
        for (mut manifest, provider) in selected {
            manifest.aliases.retain(|alias| {
                !alias.trim().is_empty() && names.insert(alias.trim().to_ascii_lowercase())
            });
            if manifest.is_conditional() {
                conditional.push(manifest.clone());
            }
            registered.push(manifest.name.clone());
            cache.insert(
                manifest.name.to_ascii_lowercase(),
                Arc::new(CachedSkill {
                    manifest,
                    provider,
                    loaded: tokio::sync::OnceCell::new(),
                }),
            );
        }

        Ok(SkillDiscoveryReport {
            registered,
            failures,
        })
    }

    fn lookup(&self, name: &str) -> Option<Arc<CachedSkill>> {
        let name = name.trim();
        let cache = self.cache.read().ok()?;
        cache
            .get(&name.to_ascii_lowercase())
            .or_else(|| {
                cache.values().find(|entry| {
                    entry
                        .manifest
                        .aliases
                        .iter()
                        .any(|alias| alias.trim().eq_ignore_ascii_case(name))
                })
            })
            .cloned()
    }

    /// Resolve through the same provider that won discovery. A failed load is
    /// retryable. Rediscovery replaces the entry, so an in-flight load cannot
    /// repopulate a removed skill or overwrite a new provider's instructions.
    pub async fn load(&self, name: &str) -> Result<LoadedSkill, SkillError> {
        let entry = self
            .lookup(name)
            .ok_or_else(|| SkillError::NotFound(format!("unknown skill: {name}")))?;
        let loaded = entry
            .loaded
            .get_or_try_init(|| async {
                let mut skill = entry.provider.load(&entry.manifest.name).await?;
                if !matches_discovery(&entry.manifest, &skill.manifest) {
                    return Err(SkillError::LoadFailed(format!(
                        "Skill '{}' changed since discovery. Refresh the catalog.",
                        entry.manifest.name
                    )));
                }
                skill.manifest.aliases.clone_from(&entry.manifest.aliases);
                Ok(skill)
            })
            .await?;
        Ok(loaded.clone())
    }

    pub fn get_manifest(&self, name: &str) -> Option<SkillManifest> {
        Some(self.lookup(name)?.manifest.clone())
    }

    pub fn get_loaded_skill(&self, name: &str) -> Option<LoadedSkill> {
        self.lookup(name)?.loaded.get().cloned()
    }

    /// List all available skill manifests.
    pub fn all_manifests(&self) -> Vec<SkillManifest> {
        self.cache
            .read()
            .map(|c| c.values().map(|e| e.manifest.clone()).collect())
            .unwrap_or_default()
    }

    /// List all skill names.
    pub fn skill_names(&self) -> Vec<String> {
        self.cache
            .read()
            .map(|c| c.values().map(|e| e.manifest.name.clone()).collect())
            .unwrap_or_default()
    }

    /// Number of registered skills.
    pub fn len(&self) -> usize {
        self.cache.read().map(|c| c.len()).unwrap_or(0)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Record a file path for conditional skill activation.
    /// Returns newly activated skill names.
    pub fn record_file_path(&self, file_path: &str) -> Vec<String> {
        let conditional = match self.conditional_skills.read() {
            Ok(c) => c,
            Err(e) => {
                eprintln!("  ⚠ conditional_skills lock poisoned: {e}");
                return Vec::new();
            }
        };
        if conditional.is_empty() {
            return Vec::new();
        }

        let mut tracker = match self.conditional_tracker.write() {
            Ok(t) => t,
            Err(e) => {
                eprintln!("  ⚠ conditional_tracker lock poisoned: {e}");
                return Vec::new();
            }
        };

        tracker.record_path(file_path, &conditional)
    }

    /// Check if a conditional skill has been activated.
    pub fn is_skill_activated(&self, name: &str) -> bool {
        let Some(entry) = self.lookup(name) else {
            return false;
        };
        if !entry.manifest.is_conditional() {
            return true;
        }
        let tracker = match self.conditional_tracker.read() {
            Ok(t) => t,
            Err(_) => return false,
        };
        tracker.is_activated(&entry.manifest.name)
    }

    // ── MCP skill lifecycle ──────────────────────────────────────────────

    /// Register a skill from an MCP server connection.
    ///
    /// Call this when an MCP server advertises skill resources. Triggers
    /// re-discovery so the new skill appears in the registry cache.
    pub async fn register_mcp_skill(
        &self,
        server_name: &str,
        skill_md_content: &str,
    ) -> Result<String, SkillError> {
        let name = self
            .mcp_provider
            .register_mcp_skill(server_name, skill_md_content)?;
        self.discover_all().await?;
        Ok(name)
    }

    /// Remove all skills belonging to a disconnected MCP server.
    ///
    /// Triggers re-discovery so removed skills are purged from the cache.
    pub async fn remove_mcp_server_skills(&self, server_name: &str) -> Result<(), SkillError> {
        self.mcp_provider.remove_server_skills(server_name);
        self.discover_all().await?;
        Ok(())
    }

    /// Get a reference to the shared MCP provider (for direct inspection).
    pub fn mcp_provider(&self) -> &Arc<McpSkillProvider> {
        &self.mcp_provider
    }

    /// Refresh all providers — clears stale state and re-discovers.
    pub async fn refresh(&self) -> Result<(), SkillError> {
        for provider in &self.providers {
            provider.refresh().await?;
        }
        // discover_all already clears cache, conditional_skills, and tracker.
        self.discover_all().await?;
        Ok(())
    }
}

impl Default for UnifiedSkillRegistry {
    fn default() -> Self {
        Self::new()
    }
}

// ── UnifiedSkillResolver ─────────────────────────────────────────────────────

/// Adapter that implements the `turn::skill_tool::SkillResolver` trait
/// using the `UnifiedSkillRegistry`.
///
/// This bridges the new framework with the existing agentic loop.
pub struct UnifiedSkillResolver {
    registry: Arc<UnifiedSkillRegistry>,
}

impl UnifiedSkillResolver {
    pub fn new(registry: Arc<UnifiedSkillRegistry>) -> Self {
        Self { registry }
    }

    fn loaded_to_resolved(loaded: &LoadedSkill) -> ResolvedSkill {
        ResolvedSkill {
            name: loaded.manifest.name.clone(),
            instructions: loaded.instructions.clone(),
            max_tokens: loaded.manifest.max_tokens,
            allowed_tools: loaded.manifest.allowed_tools.clone(),
            execution_context: loaded.manifest.execution_context.clone(),
            hooks: loaded.manifest.hooks.clone().unwrap_or_default(),
            skill_dir: loaded.skill_dir.as_ref().map(|p| p.display().to_string()),
            source: loaded.manifest.source.clone(),
            success_criteria: loaded.manifest.success_criteria.clone(),
            composition: loaded.manifest.composition.clone(),
            input_schema: loaded.manifest.input_schema.clone(),
            output_schema: loaded.manifest.output_schema.clone(),
            remote_url: loaded.manifest.remote_url.clone(),
            forward_headers: loaded.manifest.forward_headers.clone(),
            required_headers: loaded.manifest.required_headers.clone(),
            aliases: loaded.manifest.aliases.clone(),
            effort: loaded.manifest.effort.clone(),
            agent_type: loaded.manifest.agent_type.clone(),
            trust_tier: loaded.manifest.trust_tier.clone(),
        }
    }
}

#[async_trait::async_trait]
impl super::traits::SkillResolver for UnifiedSkillResolver {
    fn resolve(&self, name: &str) -> Result<ResolvedSkill, SkillError> {
        if let Some(loaded) = self.registry.get_loaded_skill(name) {
            return Ok(Self::loaded_to_resolved(&loaded));
        }

        // Synchronous callers share the same lazy load as model execution.
        let handle = tokio::runtime::Handle::try_current()
            .map_err(|_| SkillError::Internal("skill loading requires an async runtime".into()))?;
        let load = || handle.block_on(self.resolve_for_execution(name));
        match handle.runtime_flavor() {
            tokio::runtime::RuntimeFlavor::MultiThread => tokio::task::block_in_place(load),
            _ => std::thread::scope(|scope| {
                scope
                    .spawn(load)
                    .join()
                    .map_err(|_| SkillError::Internal("provider load thread panicked".into()))?
            }),
        }
    }

    async fn resolve_for_execution(&self, name: &str) -> Result<ResolvedSkill, SkillError> {
        self.registry
            .load(name)
            .await
            .map(|skill| Self::loaded_to_resolved(&skill))
    }

    fn available_skills(&self) -> Vec<SkillToolInfo> {
        // Sort by name for deterministic ordering — the skill registry's cache is a
        // HashMap whose iteration order changes per call. Any byte drift in the
        // rendered tool schema (skill enum, <available_skills> listing) breaks
        // Bedrock/Anthropic prompt cache hits.
        let mut out: Vec<SkillToolInfo> = self
            .registry
            .all_manifests()
            .into_iter()
            .filter(|m| m.user_invocable)
            .filter(|m| {
                if m.is_conditional() {
                    self.registry.is_skill_activated(&m.name)
                } else {
                    true
                }
            })
            .map(|m| SkillToolInfo {
                name: m.name,
                description: m.description,
                when_to_use: m.when_to_use,
                source: m.source,
                aliases: m.aliases,
                category: m.category,
                tags: m.tags,
            })
            .collect();
        out.sort_by(|a, b| a.name.cmp(&b.name));
        out
    }

    fn catalog_is_authoritative(&self) -> bool {
        true
    }

    fn execution_catalog_contains(&self, name: &str) -> bool {
        self.registry.is_skill_activated(name)
    }

    fn execution_topology(
        &self,
        name: &str,
    ) -> Option<astra_skills::manifest::SkillExecutionTopology> {
        self.registry.lookup(name)?.manifest.execution_topology()
    }
}

/// Thread-safe shared registry.
pub type SharedSkillRegistry = Arc<UnifiedSkillRegistry>;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::skills::traits::SkillResolver as _;
    use astra_skills::manifest::SkillComposition;
    use async_trait::async_trait;

    struct StubProvider {
        skills: Vec<(SkillManifest, String)>,
    }

    #[async_trait]
    impl SkillProvider for StubProvider {
        fn source_kind(&self) -> SkillSourceKind {
            SkillSourceKind::Bundled
        }

        async fn discover(&self) -> Result<Vec<SkillManifest>, SkillError> {
            Ok(self.skills.iter().map(|(m, _)| m.clone()).collect())
        }

        async fn load(&self, name: &str) -> Result<LoadedSkill, SkillError> {
            self.skills
                .iter()
                .find(|(m, _)| m.name == name)
                .map(|(m, instr)| LoadedSkill {
                    manifest: m.clone(),
                    instructions: instr.clone(),
                    instruction_tokens: estimate_text_tokens(instr),
                    resources: None,
                    skill_dir: None,
                })
                .ok_or_else(|| SkillError::NotFound(format!("not found: {name}")))
        }

        async fn refresh(&self) -> Result<(), SkillError> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn registry_discover_and_load() {
        let mut registry = UnifiedSkillRegistry::new();
        registry.add_provider(Box::new(StubProvider {
            skills: vec![(
                SkillManifest {
                    name: "test-skill".into(),
                    description: "A test skill".into(),
                    source: SkillSourceKind::Bundled,
                    ..Default::default()
                },
                "Do the thing.".into(),
            )],
        }));

        let registered = registry.discover_all().await.unwrap();
        assert_eq!(registered, vec!["test-skill"]);
        assert_eq!(registry.len(), 1);

        let loaded = registry.load("test-skill").await.unwrap();
        assert_eq!(loaded.instructions, "Do the thing.");
    }

    #[tokio::test]
    async fn registry_priority_resolution() {
        let mut registry = UnifiedSkillRegistry::new();

        // Local provider (higher priority)
        registry.add_provider(Box::new(StubProvider {
            skills: vec![(
                SkillManifest {
                    name: "shared".into(),
                    description: "Local version".into(),
                    source: SkillSourceKind::Local,
                    ..Default::default()
                },
                "Local instructions.".into(),
            )],
        }));

        // Database provider (lower priority)
        registry.add_provider(Box::new(StubProvider {
            skills: vec![(
                SkillManifest {
                    name: "shared".into(),
                    description: "DB version".into(),
                    source: SkillSourceKind::Database,
                    ..Default::default()
                },
                "DB instructions.".into(),
            )],
        }));

        registry.discover_all().await.unwrap();

        // Local version should win
        let manifest = registry.get_manifest("shared").unwrap();
        assert_eq!(manifest.description, "Local version");
    }

    #[tokio::test]
    async fn registry_conditional_skills() {
        let mut registry = UnifiedSkillRegistry::new();
        registry.add_provider(Box::new(StubProvider {
            skills: vec![(
                SkillManifest {
                    name: "rust-lint".into(),
                    description: "Rust linter".into(),
                    paths: vec!["src/**/*.rs".into()],
                    source: SkillSourceKind::Local,
                    ..Default::default()
                },
                "Lint Rust code.".into(),
            )],
        }));

        registry.discover_all().await.unwrap();

        // Not activated yet
        assert!(!registry.is_skill_activated("rust-lint"));

        // Activate by touching a matching file
        let activated = registry.record_file_path("src/main.rs");
        assert_eq!(activated, vec!["rust-lint"]);
        assert!(registry.is_skill_activated("rust-lint"));
    }

    #[tokio::test]
    async fn resolver_adapter_works() {
        let mut registry = UnifiedSkillRegistry::new();
        registry.add_provider(Box::new(StubProvider {
            skills: vec![(
                SkillManifest {
                    name: "test".into(),
                    description: "Test skill".into(),
                    source: SkillSourceKind::Bundled,
                    ..Default::default()
                },
                "Instructions here.".into(),
            )],
        }));
        registry.discover_all().await.unwrap();
        // Pre-load so the synchronous resolver can find it
        registry.load("test").await.unwrap();

        let resolver = UnifiedSkillResolver::new(Arc::new(registry));
        let skills = resolver.available_skills();
        assert_eq!(skills.len(), 1);
        assert_eq!(skills[0].name, "test");

        let resolved = resolver.resolve("test").unwrap();
        assert_eq!(resolved.instructions, "Instructions here.");
    }

    #[tokio::test]
    async fn resolver_execution_catalog_includes_hidden_composable_steps() {
        let mut registry = UnifiedSkillRegistry::new();
        registry.add_provider(Box::new(StubProvider {
            skills: vec![(
                SkillManifest {
                    name: "internal-review-step".into(),
                    description: "Pipeline-only review step".into(),
                    source: SkillSourceKind::Bundled,
                    user_invocable: false,
                    composition: Some(SkillComposition {
                        composable: true,
                        idempotent: true,
                        side_effects: Vec::new(),
                        max_duration_sec: None,
                        max_depth: None,
                        steps: Vec::new(),
                    }),
                    ..Default::default()
                },
                "Review the pipeline input.".into(),
            )],
        }));
        registry.discover_all().await.unwrap();

        let resolver = UnifiedSkillResolver::new(Arc::new(registry));
        assert!(resolver.available_skills().is_empty());
        assert!(resolver.execution_catalog_contains("internal-review-step"));
        assert!(!resolver.execution_catalog_contains("invented-step"));
    }

    #[tokio::test]
    async fn resolver_loads_uncached_skill_from_provider() {
        let mut registry = UnifiedSkillRegistry::new();
        registry.add_provider(Box::new(StubProvider {
            skills: vec![(
                SkillManifest {
                    name: "uncached".into(),
                    description: "Not pre-loaded".into(),
                    source: SkillSourceKind::Bundled,
                    ..Default::default()
                },
                "Lazy instructions.".into(),
            )],
        }));
        // A synchronous caller can also be the first to request this skill.
        registry.discover_all().await.unwrap();

        let resolver = UnifiedSkillResolver::new(Arc::new(registry));
        let resolved = resolver.resolve("uncached").unwrap();
        assert_eq!(resolved.instructions, "Lazy instructions.");
    }

    #[tokio::test]
    async fn concurrent_aliases_share_a_cold_load_and_failures_remain_retryable() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        struct Provider(StubProvider, Arc<AtomicUsize>);
        #[async_trait]
        impl SkillProvider for Provider {
            fn source_kind(&self) -> SkillSourceKind {
                SkillSourceKind::Database
            }
            async fn discover(&self) -> Result<Vec<SkillManifest>, SkillError> {
                self.0.discover().await
            }
            async fn load(&self, name: &str) -> Result<LoadedSkill, SkillError> {
                let count = self.1.fetch_add(1, Ordering::Relaxed);
                tokio::task::yield_now().await;
                if count == 0 {
                    return Err(SkillError::LoadFailed("temporarily unavailable".into()));
                }
                self.0.load(name).await
            }
            async fn refresh(&self) -> Result<(), SkillError> {
                Ok(())
            }
        }
        let mut registry = UnifiedSkillRegistry::new();
        let mut skill = mk_skill("async-skill", &[], SkillSourceKind::Database);
        skill.aliases = vec!["remote".into()];
        let loads = Arc::new(AtomicUsize::new(0));
        registry.add_provider(Box::new(Provider(
            StubProvider {
                skills: vec![(skill, "Async instructions.".into())],
            },
            loads.clone(),
        )));
        registry.discover_all().await.unwrap();

        let resolver = UnifiedSkillResolver::new(Arc::new(registry));
        assert!(matches!(
            resolver.resolve_for_execution("remote").await,
            Err(SkillError::LoadFailed(_))
        ));
        let (direct, alias) = tokio::join!(
            resolver.resolve_for_execution("async-skill"),
            resolver.resolve_for_execution("REMOTE"),
        );
        assert_eq!(direct.unwrap().instructions, "Async instructions.");
        assert_eq!(alias.unwrap().name, "async-skill");
        assert_eq!(loads.load(Ordering::Relaxed), 2);
    }

    // ── Error path and edge case tests ───────────────────────────────────

    #[tokio::test]
    async fn load_unknown_skill_returns_not_found() {
        let registry = UnifiedSkillRegistry::new();
        let err = registry.load("nonexistent").await.unwrap_err();
        assert!(matches!(err, SkillError::NotFound(_)));
    }

    #[tokio::test]
    async fn empty_registry_has_no_skills() {
        let registry = UnifiedSkillRegistry::new();
        assert!(registry.is_empty());
        assert_eq!(registry.len(), 0);
        assert!(registry.all_manifests().is_empty());
        assert!(registry.skill_names().is_empty());
        assert!(registry.get_manifest("anything").is_none());
    }

    #[tokio::test]
    async fn discover_all_on_empty_registry_returns_empty() {
        let registry = UnifiedSkillRegistry::new();
        let registered = registry.discover_all().await.unwrap();
        assert!(registered.is_empty());
    }

    #[tokio::test]
    async fn metadata_budget_skips_over_budget_skills() {
        // "small S []" → ~10 chars → 2 tokens; "big <long desc> []" → many tokens.
        // Budget of 5 fits "small" but not both.
        let mut registry = UnifiedSkillRegistry::new().with_budget(5);
        registry.add_provider(Box::new(StubProvider {
            skills: vec![
                (
                    SkillManifest {
                        name: "small".into(),
                        description: "S".into(),
                        source: SkillSourceKind::Local,
                        ..Default::default()
                    },
                    "small instructions".into(),
                ),
                (
                    SkillManifest {
                        name: "big".into(),
                        description: "This is a very big description that uses many many tokens and should exceed budget".into(),
                        source: SkillSourceKind::Local,
                        ..Default::default()
                    },
                    "big instructions".into(),
                ),
            ],
        }));

        let registered = registry.discover_all().await.unwrap();
        assert_eq!(registered.len(), 1);
        assert_eq!(registered[0], "small");
        assert!(registry.get_manifest("big").is_none());
    }

    #[tokio::test]
    async fn get_manifest_for_unknown_returns_none() {
        let mut registry = UnifiedSkillRegistry::new();
        registry.add_provider(Box::new(StubProvider {
            skills: vec![(
                SkillManifest {
                    name: "exists".into(),
                    description: "Yes".into(),
                    source: SkillSourceKind::Local,
                    ..Default::default()
                },
                "inst".into(),
            )],
        }));
        registry.discover_all().await.unwrap();

        assert!(registry.get_manifest("exists").is_some());
        assert!(registry.get_manifest("nope").is_none());
    }

    #[tokio::test]
    async fn load_caches_result_for_subsequent_calls() {
        let mut registry = UnifiedSkillRegistry::new();
        registry.add_provider(Box::new(StubProvider {
            skills: vec![(
                SkillManifest {
                    name: "cached".into(),
                    description: "D".into(),
                    source: SkillSourceKind::Local,
                    ..Default::default()
                },
                "original instructions".into(),
            )],
        }));
        registry.discover_all().await.unwrap();

        let first = registry.load("cached").await.unwrap();
        let second = registry.load("cached").await.unwrap();
        assert_eq!(first.instructions, second.instructions);
    }

    #[tokio::test]
    async fn record_file_path_no_conditional_skills_noop() {
        let mut registry = UnifiedSkillRegistry::new();
        registry.add_provider(Box::new(StubProvider {
            skills: vec![(
                SkillManifest {
                    name: "unconditional".into(),
                    description: "Always active".into(),
                    source: SkillSourceKind::Local,
                    ..Default::default()
                },
                "inst".into(),
            )],
        }));
        registry.discover_all().await.unwrap();

        // Unconditional skills are always activated
        assert!(registry.is_skill_activated("unconditional"));
        // Recording a path returns nothing new
        let activated = registry.record_file_path("any/file.rs");
        assert!(activated.is_empty());
    }

    #[tokio::test]
    async fn conditional_skill_not_activated_by_non_matching_path() {
        let mut registry = UnifiedSkillRegistry::new();
        registry.add_provider(Box::new(StubProvider {
            skills: vec![(
                SkillManifest {
                    name: "ts-lint".into(),
                    description: "TypeScript linter".into(),
                    paths: vec!["**/*.ts".into()],
                    source: SkillSourceKind::Local,
                    ..Default::default()
                },
                "Lint TS.".into(),
            )],
        }));
        registry.discover_all().await.unwrap();

        let activated = registry.record_file_path("src/main.rs");
        assert!(activated.is_empty());
        assert!(!registry.is_skill_activated("ts-lint"));
    }

    #[tokio::test]
    async fn is_skill_activated_unknown_skill_returns_false() {
        let registry = UnifiedSkillRegistry::new();
        assert!(!registry.is_skill_activated("unknown-skill"));
    }

    struct FailingProvider;

    #[async_trait]
    impl SkillProvider for FailingProvider {
        fn source_kind(&self) -> SkillSourceKind {
            SkillSourceKind::Plugin
        }
        async fn discover(&self) -> Result<Vec<SkillManifest>, SkillError> {
            Err(SkillError::Internal("provider crashed".into()))
        }
        async fn load(&self, name: &str) -> Result<LoadedSkill, SkillError> {
            Err(SkillError::Internal(format!("load failed: {name}")))
        }
        async fn refresh(&self) -> Result<(), SkillError> {
            Err(SkillError::Internal("refresh failed".into()))
        }
    }

    #[tokio::test]
    async fn discover_continues_when_provider_fails() {
        let mut registry = UnifiedSkillRegistry::new();
        registry.add_provider(Box::new(FailingProvider));
        registry.add_provider(Box::new(StubProvider {
            skills: vec![(
                SkillManifest {
                    name: "from-good-provider".into(),
                    description: "Works".into(),
                    source: SkillSourceKind::Local,
                    ..Default::default()
                },
                "inst".into(),
            )],
        }));

        let registered = registry.discover_all().await.unwrap();
        assert_eq!(registered, vec!["from-good-provider"]);
    }

    #[tokio::test]
    async fn cold_load_cannot_use_stale_public_visibility() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("review");
        std::fs::create_dir(&dir).unwrap();
        let write = |settings: &str| {
            std::fs::write(dir.join("SKILL.md"),
                format!("---\nname: review\n{settings}\ncomposition:\n  composable: true\n---\nReview body."),
            ).unwrap()
        };
        write("description: Original");
        let mut registry = UnifiedSkillRegistry::new();
        registry.add_provider(Box::new(
            astra_skills::providers::local::LocalSkillProvider::with_paths(vec![
                root.path().into(),
            ]),
        ));
        registry.discover_all().await.unwrap();
        for settings in [
            "context: fork",
            "paths: ['src/**']",
            "max_tokens: 100",
            "allowed_tools: [bash]",
            "user_invocable: false",
        ] {
            write(settings);
            assert!(registry.load("review").await.is_err(), "{settings}");
            assert!(registry.get_loaded_skill("review").is_none());
        }
        write("description: Updated");
        assert_eq!(
            registry.load("review").await.unwrap().manifest.description,
            "Updated"
        );
        write("user_invocable: false");
        registry.discover_all().await.unwrap();
        let resolver = UnifiedSkillResolver::new(Arc::new(registry));
        use crate::turn::skill_tool::SkillResolver;
        assert!(resolver.available_skills().is_empty());
        assert!(
            resolver
                .resolve_for_execution("review")
                .await
                .unwrap()
                .composition
                .unwrap()
                .composable
        );
    }

    #[tokio::test]
    async fn refresh_publishes_the_local_file_and_manifest_together() {
        use astra_skills::providers::local::LocalSkillProvider;
        use tokio::sync::Barrier;

        struct SlowCatalog(Arc<Barrier>);
        #[async_trait]
        impl SkillProvider for SlowCatalog {
            fn source_kind(&self) -> SkillSourceKind {
                SkillSourceKind::Database
            }
            async fn discover(&self) -> Result<Vec<SkillManifest>, SkillError> {
                self.0.wait().await;
                self.0.wait().await;
                Ok(Vec::new())
            }
            async fn load(&self, _: &str) -> Result<LoadedSkill, SkillError> {
                unreachable!()
            }
            async fn refresh(&self) -> Result<(), SkillError> {
                Ok(())
            }
        }
        let root = tempfile::tempdir().unwrap();
        let write = |folder: &str| {
            let dir = root.path().join(folder);
            std::fs::create_dir(&dir).unwrap();
            std::fs::write(
                dir.join("SKILL.md"),
                format!("---\nname: shared\ndescription: {folder}\n---\n{folder}"),
            )
            .unwrap();
        };
        let gate = Arc::new(Barrier::new(2));
        let mut registry = UnifiedSkillRegistry::new();
        registry.add_provider(Box::new(LocalSkillProvider::with_paths(vec![
            root.path().into(),
        ])));
        registry.add_provider(Box::new(SlowCatalog(gate.clone())));
        write("original");
        registry.discover_local_bootstrap().await.unwrap();
        // The new candidate wins discovery, but the external catalog has
        // not returned yet. Cold execution still belongs to the old catalog.
        write("earlier");
        let (refresh, ()) = tokio::join!(registry.refresh(), async {
            gate.wait().await;
            assert_eq!(
                registry.get_manifest("shared").unwrap().description,
                "original"
            );
            assert_eq!(
                registry.load("shared").await.unwrap().instructions,
                "original"
            );
            gate.wait().await;
        });
        refresh.unwrap();
        assert_eq!(
            registry.get_manifest("shared").unwrap().description,
            "earlier"
        );
        assert_eq!(
            registry.load("shared").await.unwrap().instructions,
            "earlier"
        );
    }

    #[tokio::test]
    async fn local_bootstrap_is_usable_before_external_discovery_converges() {
        let mut registry = UnifiedSkillRegistry::new();
        registry.add_provider(Box::new(FailingProvider));
        registry.add_provider(Box::new(StubProvider {
            skills: vec![(
                SkillManifest {
                    name: "local-baseline".into(),
                    description: "Ready without external I/O".into(),
                    source: SkillSourceKind::Bundled,
                    ..Default::default()
                },
                "inst".into(),
            )],
        }));

        let bootstrap = registry.discover_local_bootstrap().await.unwrap();
        assert_eq!(bootstrap.registered, vec!["local-baseline"]);
        assert!(bootstrap.failures.is_empty());
        assert!(registry.get_manifest("local-baseline").is_some());

        let converged = registry.discover_all_report().await.unwrap();
        assert_eq!(converged.registered, vec!["local-baseline"]);
        assert_eq!(converged.failures.len(), 1);
        assert_eq!(converged.failures[0].source, SkillSourceKind::Plugin);
        assert!(registry.get_manifest("local-baseline").is_some());
    }

    #[tokio::test]
    async fn undiscovered_names_never_fall_through_to_a_different_provider() {
        let mut registry = UnifiedSkillRegistry::new();
        registry.add_provider(Box::new(FailingProvider));
        registry.discover_all().await.unwrap();
        assert!(matches!(
            registry.load("anything").await,
            Err(SkillError::NotFound(_))
        ));
    }

    #[tokio::test]
    async fn resolver_unknown_skill_returns_not_found() {
        let registry = Arc::new(UnifiedSkillRegistry::new());
        let resolver = UnifiedSkillResolver::new(registry);

        let err = resolver.resolve("nonexistent").unwrap_err();
        assert!(matches!(err, SkillError::NotFound(_)));
    }

    #[tokio::test]
    async fn resolver_excludes_non_invocable_skills() {
        let mut registry = UnifiedSkillRegistry::new();
        registry.add_provider(Box::new(StubProvider {
            skills: vec![
                (
                    SkillManifest {
                        name: "invocable".into(),
                        description: "User can call".into(),
                        user_invocable: true,
                        source: SkillSourceKind::Bundled,
                        ..Default::default()
                    },
                    "inst".into(),
                ),
                (
                    SkillManifest {
                        name: "hidden".into(),
                        description: "Internal only".into(),
                        user_invocable: false,
                        source: SkillSourceKind::Bundled,
                        ..Default::default()
                    },
                    "inst".into(),
                ),
            ],
        }));
        registry.discover_all().await.unwrap();

        let resolver = UnifiedSkillResolver::new(Arc::new(registry));
        let skills = resolver.available_skills();
        assert_eq!(skills.len(), 1);
        assert_eq!(skills[0].name, "invocable");
    }

    #[tokio::test]
    async fn resolver_excludes_unactivated_conditional_skills() {
        let mut registry = UnifiedSkillRegistry::new();
        registry.add_provider(Box::new(StubProvider {
            skills: vec![(
                SkillManifest {
                    name: "conditional".into(),
                    description: "Path-gated".into(),
                    paths: vec!["**/*.py".into()],
                    source: SkillSourceKind::Local,
                    ..Default::default()
                },
                "inst".into(),
            )],
        }));
        registry.discover_all().await.unwrap();

        let resolver = UnifiedSkillResolver::new(Arc::new(registry));
        let skills = resolver.available_skills();
        // Conditional skill not yet activated → excluded
        assert!(skills.is_empty());
    }

    #[tokio::test]
    async fn unified_resolver_delegates_correctly() {
        let mut registry = UnifiedSkillRegistry::new();
        registry.add_provider(Box::new(StubProvider {
            skills: vec![(
                SkillManifest {
                    name: "adapt-me".into(),
                    description: "Adaptation test".into(),
                    source: SkillSourceKind::Bundled,
                    ..Default::default()
                },
                "Adapted instructions.".into(),
            )],
        }));
        registry.discover_all().await.unwrap();
        registry.load("adapt-me").await.unwrap();

        let resolver = UnifiedSkillResolver::new(Arc::new(registry));

        use crate::turn::skill_tool::SkillResolver;
        let resolved = resolver.resolve("adapt-me").unwrap();
        assert_eq!(resolved.instructions, "Adapted instructions.");

        let skills = resolver.available_skills();
        assert_eq!(skills.len(), 1);
    }

    #[tokio::test]
    async fn unified_resolver_maps_error_correctly() {
        let registry = Arc::new(UnifiedSkillRegistry::new());
        let resolver = UnifiedSkillResolver::new(registry);

        use crate::turn::skill_tool::SkillResolver;
        let err = resolver.resolve("missing").unwrap_err();
        assert!(err.to_string().contains("unknown skill"));
    }

    #[tokio::test]
    async fn refresh_re_discovers_skills() {
        let mut registry = UnifiedSkillRegistry::new();
        registry.add_provider(Box::new(StubProvider {
            skills: vec![(
                SkillManifest {
                    name: "refreshable".into(),
                    description: "D".into(),
                    source: SkillSourceKind::Local,
                    ..Default::default()
                },
                "inst".into(),
            )],
        }));

        // Calling refresh should discover skills
        registry.refresh().await.unwrap();
        assert_eq!(registry.len(), 1);
    }

    #[tokio::test]
    async fn refresh_propagates_provider_error() {
        let mut registry = UnifiedSkillRegistry::new();
        registry.add_provider(Box::new(FailingProvider));

        let err = registry.refresh().await.unwrap_err();
        assert!(matches!(err, SkillError::Internal(_)));
    }

    #[tokio::test]
    async fn multiple_providers_deduplicate_by_priority() {
        let mut registry = UnifiedSkillRegistry::new();

        // Plugin (lowest priority)
        registry.add_provider(Box::new(StubProvider {
            skills: vec![(
                SkillManifest {
                    name: "dupe".into(),
                    description: "Plugin".into(),
                    source: SkillSourceKind::Plugin,
                    ..Default::default()
                },
                "plugin".into(),
            )],
        }));

        // Bundled (mid priority)
        registry.add_provider(Box::new(StubProvider {
            skills: vec![(
                SkillManifest {
                    name: "dupe".into(),
                    description: "Bundled".into(),
                    source: SkillSourceKind::Bundled,
                    ..Default::default()
                },
                "bundled".into(),
            )],
        }));

        let registered = registry.discover_all().await.unwrap();
        assert_eq!(registered.len(), 1);
        // Bundled (priority 1) beats Plugin (priority 4)
        let manifest = registry.get_manifest("dupe").unwrap();
        assert_eq!(manifest.description, "Bundled");
        let resolver = UnifiedSkillResolver::new(Arc::new(registry));
        let executed = resolver.resolve_for_execution("DUPE").await.unwrap();
        assert_eq!(executed.instructions, "bundled");
    }

    #[tokio::test]
    async fn discover_all_clears_stale_cache() {
        let mut registry = UnifiedSkillRegistry::new();
        registry.add_provider(Box::new(StubProvider {
            skills: vec![(
                SkillManifest {
                    name: "skill-a".into(),
                    description: "A".into(),
                    source: SkillSourceKind::Bundled,
                    ..Default::default()
                },
                "A".into(),
            )],
        }));

        registry.discover_all().await.unwrap();
        assert_eq!(registry.len(), 1);
        assert!(registry.get_manifest("skill-a").is_some());

        // Manually inject a stale entry into cache
        {
            let mut cache = registry.cache.write().unwrap();
            cache.insert(
                "stale-skill".into(),
                Arc::new(CachedSkill {
                    provider: registry.providers[0].clone(),
                    manifest: SkillManifest {
                        name: "stale-skill".into(),
                        description: "Stale".into(),
                        source: SkillSourceKind::Local,
                        ..Default::default()
                    },
                    loaded: tokio::sync::OnceCell::new(),
                }),
            );
        }
        assert_eq!(registry.len(), 2);

        // Re-discover should clear the stale entry
        registry.discover_all().await.unwrap();
        assert_eq!(registry.len(), 1);
        assert!(registry.get_manifest("skill-a").is_some());
        assert!(registry.get_manifest("stale-skill").is_none());
    }

    #[tokio::test]
    async fn refresh_resets_conditional_tracker() {
        let mut registry = UnifiedSkillRegistry::new();
        registry.add_provider(Box::new(StubProvider {
            skills: vec![(
                SkillManifest {
                    name: "cond-skill".into(),
                    description: "Conditional".into(),
                    source: SkillSourceKind::Local,
                    paths: vec!["*.rs".into()],
                    ..Default::default()
                },
                "RS".into(),
            )],
        }));

        registry.discover_all().await.unwrap();
        let activated = registry.record_file_path("main.rs");
        assert_eq!(activated, vec!["cond-skill"]);
        assert!(registry.is_skill_activated("cond-skill"));

        // Refresh should reset the conditional tracker
        registry.refresh().await.unwrap();

        // After refresh, the tracker was reset so re-recording the path
        // should re-activate the skill (it's a new activation)
        let tracker = registry.conditional_tracker.read().unwrap();
        assert!(!tracker.is_activated("cond-skill"));
    }

    #[tokio::test]
    async fn discovered_mcp_skill_resolves_on_first_execution_and_by_alias() {
        let registry = Arc::new(UnifiedSkillRegistry::new());

        let skill_md = r#"---
name: mcp-test
aliases: [inspect-delta]
description: "MCP test skill"
---
MCP test instructions.
"#;

        let name = registry
            .register_mcp_skill("server-1", skill_md)
            .await
            .unwrap();
        assert_eq!(name, "mcp-test");
        assert!(registry.get_manifest("mcp-test").is_some());

        let resolver = UnifiedSkillResolver::new(registry.clone());
        let first = resolver.resolve_for_execution("mcp-test").await.unwrap();
        assert_eq!(first.source, SkillSourceKind::Mcp);
        assert_eq!(resolver.resolve("INSPECT-DELTA").unwrap().name, first.name);
        let loaded = registry.load("mcp-test").await.unwrap();
        assert!(loaded.instructions.contains("MCP test instructions"));
        assert_eq!(loaded.manifest.source, SkillSourceKind::Mcp);
    }

    #[tokio::test]
    async fn remove_mcp_server_skills_clears_from_cache() {
        let registry = UnifiedSkillRegistry::new();

        let skill_md = r#"---
name: mcp-remove
description: "Will be removed"
---
Removable.
"#;

        registry
            .register_mcp_skill("server-x", skill_md)
            .await
            .unwrap();
        assert!(registry.get_manifest("mcp-remove").is_some());

        registry.remove_mcp_server_skills("server-x").await.unwrap();
        assert!(registry.get_manifest("mcp-remove").is_none());
    }

    #[tokio::test]
    async fn mcp_provider_shared_with_registry() {
        let registry = UnifiedSkillRegistry::new();
        let provider = registry.mcp_provider();

        let skill_md = r#"---
name: shared-mcp
description: "Shared"
---
Shared MCP.
"#;
        provider.register_mcp_skill("srv", skill_md).unwrap();

        // Manually trigger discover so the cache picks it up
        registry.discover_all().await.unwrap();
        assert!(registry.get_manifest("shared-mcp").is_some());
    }

    // ── Alias resolution tests ──────────────────────────────────────────

    #[tokio::test]
    async fn resolver_finds_skill_by_alias() {
        let mut registry = UnifiedSkillRegistry::new();
        registry.add_provider(Box::new(StubProvider {
            skills: vec![(
                SkillManifest {
                    name: "code-review".into(),
                    description: "Review code".into(),
                    aliases: vec!["cr".into(), "review".into()],
                    ..Default::default()
                },
                "Review instructions.".into(),
            )],
        }));
        registry.discover_all().await.unwrap();
        // Pre-load so entry.loaded is Some
        registry.load("code-review").await.unwrap();

        let resolver = UnifiedSkillResolver::new(Arc::new(registry));
        // Resolve by alias
        let resolved = resolver.resolve("cr").unwrap();
        assert_eq!(resolved.name, "code-review");
        assert_eq!(resolved.aliases, vec!["cr", "review"]);

        // Also works with second alias
        let resolved2 = resolver.resolve("review").unwrap();
        assert_eq!(resolved2.name, "code-review");
    }

    #[tokio::test]
    async fn resolver_alias_miss_returns_not_found() {
        let mut registry = UnifiedSkillRegistry::new();
        registry.add_provider(Box::new(StubProvider {
            skills: vec![(
                SkillManifest {
                    name: "some-skill".into(),
                    description: "A skill".into(),
                    aliases: vec!["alias-a".into()],
                    ..Default::default()
                },
                "Instructions.".into(),
            )],
        }));
        registry.discover_all().await.unwrap();
        registry.load("some-skill").await.unwrap();

        let resolver = UnifiedSkillResolver::new(Arc::new(registry));
        let result = resolver.resolve("nonexistent-alias");
        assert!(result.is_err());
    }

    /// Regression test: prompt cache hits require `available_skills()` output
    /// to be byte-stable across calls. The underlying cache is a HashMap, so
    /// without an explicit sort the iteration order varies between calls,
    /// which invalidates the `skill` tool schema's `enum` and the
    /// `<available_skills>` system block, breaking Bedrock/Anthropic cache hits.
    #[tokio::test]
    async fn available_skills_is_deterministic_across_calls() {
        let mut registry = UnifiedSkillRegistry::new();
        registry.add_provider(Box::new(StubProvider {
            skills: vec![
                (
                    SkillManifest {
                        name: "zeta".into(),
                        description: "z".into(),
                        ..Default::default()
                    },
                    "".into(),
                ),
                (
                    SkillManifest {
                        name: "alpha".into(),
                        description: "a".into(),
                        ..Default::default()
                    },
                    "".into(),
                ),
                (
                    SkillManifest {
                        name: "middle".into(),
                        description: "m".into(),
                        ..Default::default()
                    },
                    "".into(),
                ),
            ],
        }));
        registry.discover_all().await.unwrap();

        let resolver = UnifiedSkillResolver::new(Arc::new(registry));
        let first: Vec<String> = resolver
            .available_skills()
            .into_iter()
            .map(|s| s.name)
            .collect();
        assert_eq!(first, vec!["alpha", "middle", "zeta"]);

        // Every subsequent call must produce the identical order, regardless of
        // HashMap iteration variance.
        for _ in 0..50 {
            let names: Vec<String> = resolver
                .available_skills()
                .into_iter()
                .map(|s| s.name)
                .collect();
            assert_eq!(names, first);
        }
    }

    #[tokio::test]
    async fn available_skills_includes_aliases() {
        let mut registry = UnifiedSkillRegistry::new();
        registry.add_provider(Box::new(StubProvider {
            skills: vec![(
                SkillManifest {
                    name: "my-skill".into(),
                    description: "Skill with aliases".into(),
                    aliases: vec!["ms".into(), "mine".into()],
                    ..Default::default()
                },
                "Do things.".into(),
            )],
        }));
        registry.discover_all().await.unwrap();

        let resolver = UnifiedSkillResolver::new(Arc::new(registry));
        let skills = resolver.available_skills();
        assert_eq!(skills.len(), 1);
        assert_eq!(skills[0].name, "my-skill");
        assert_eq!(skills[0].aliases, vec!["ms", "mine"]);
    }

    #[tokio::test]
    async fn canonical_names_win_before_aliases_and_collisions_have_one_owner() {
        let mut alpha = mk_skill("alpha", &[], SkillSourceKind::Bundled);
        alpha.aliases = vec!["BETA".into(), "shared".into()];
        let mut beta = mk_skill("beta", &[], SkillSourceKind::Bundled);
        beta.aliases = vec![" SHARED ".into()];
        let mut registry = UnifiedSkillRegistry::new();
        registry.add_provider(Box::new(StubProvider {
            skills: vec![(alpha, "A".into()), (beta, "B".into())],
        }));
        registry.discover_all().await.unwrap();

        assert_eq!(registry.get_manifest("alpha").unwrap().aliases, ["shared"]);
        assert!(registry.get_manifest("beta").unwrap().aliases.is_empty());
        assert_eq!(registry.load("BETA").await.unwrap().instructions, "B");
        let selected = registry.load(" Shared ").await.unwrap();
        assert_eq!(selected.instructions, "A");
        assert_eq!(selected.manifest.aliases, ["shared"]);
    }

    // Stable discovery ordering.

    fn mk_skill(name: &str, tools: &[&str], source: SkillSourceKind) -> SkillManifest {
        SkillManifest {
            name: name.into(),
            description: format!("desc for {name}"),
            source,
            allowed_tools: tools.iter().map(|s| s.to_string()).collect(),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn equal_source_priority_preserves_provider_order() {
        let mut registry = UnifiedSkillRegistry::new();
        registry.add_provider(Box::new(StubProvider {
            skills: vec![
                (
                    mk_skill("alpha", &["flaky"], SkillSourceKind::Bundled),
                    "a".into(),
                ),
                (
                    mk_skill("beta", &["stable"], SkillSourceKind::Bundled),
                    "b".into(),
                ),
            ],
        }));
        let registered = registry.discover_all().await.unwrap();
        assert_eq!(registered, vec!["alpha".to_string(), "beta".to_string()]);
    }
}
