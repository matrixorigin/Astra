//! Shared skill dispatch for model calls, auto-routing and client callbacks.
//!
//! Resolve the admitted skill before choosing its execution mode. Inline
//! instructions belong to the current conversation. Forks require the
//! Server-owned isolated executor. Only a successful, verified invocation
//! may activate a skill or produce a loaded receipt.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::{Arc, OnceLock};

use astra_services::session_journal::ToolCallDisposition;
use astra_turn_core::section_types::estimate_text_tokens;
use astra_turn_types::SkillExecutionOwner;
use serde_json::Value;

use crate::server::header_utils::CONNECTION_HEADER_TOKENS_KEY;
use crate::skills::arguments::substitute_arguments;
use crate::skills::hooks::HookAction;
use crate::skills::manifest::{
    EffortLevel, ExecutionContext, LoadedSkill, SkillManifest, SkillSourceKind,
};
use crate::skills::traits::{SkillExecutionContext, SkillExecutor};

// ─── Skill resolution types (re-exported from astra_skills) ──────────────────

pub use astra_skills::traits::{ResolvedSkill, SkillResolver, SkillToolInfo};

// ─── Skill context ───────────────────────────────────────────────────────────

/// Runtime context available to skills during execution.
///
/// Injected into skill instructions via `${CTX_*}` placeholders.
/// Built at execution time from the agentic loop state.
#[derive(Clone, Default)]
pub struct SkillContext {
    /// Canonical skill identities admitted for this invocation. This is
    /// transport authority, never a model argument or a session-wide cache.
    /// An empty scope denies every public skill; trusted composition keeps
    /// its existing manifest and composability checks.
    pub admitted_skill_names: Option<HashSet<String>>,
    /// Trusted execution ceiling, never populated from skill arguments.
    pub read_only_execution: bool,
    /// The Server's live run cancellation, inherited by pipeline steps.
    /// Client callbacks own cancellation and settlement at the transport boundary.
    pub cancellation: Option<Arc<tokio_util::sync::CancellationToken>>,
    /// The CLI may identify its own admitted filesystem skill to the model.
    /// Server and remote providers must not expose a host filesystem path.
    pub expose_local_skill_directory: bool,
    /// Current session identifier.
    pub session_id: Option<String>,
    /// Directory where session artifacts are stored.
    pub session_dir: Option<String>,
    /// Current working directory of the agent.
    pub work_dir: Option<String>,
    /// Current user task. Used as the semantic target when the model invokes a
    /// skill without repeating an optional `task` argument.
    pub current_task: Option<String>,
    /// Names of tools available to the agent in this turn.
    pub available_tools: Vec<String>,
    /// Current nested agent/sub-run depth of the caller.
    pub recursion_depth: u8,
    /// Inbound request headers eligible for remote skill forwarding.
    /// Header names are normalized to lowercase.
    pub forward_headers: HashMap<String, String>,
    /// Extensible key-value pairs for host-specific context.
    pub extra: HashMap<String, String>,
}

fn redacted_forward_header_names(headers: &HashMap<String, String>) -> Vec<&str> {
    let mut names = headers
        .keys()
        .filter(|name| !name.starts_with("__astra_"))
        .map(String::as_str)
        .collect::<Vec<_>>();
    names.sort_unstable();
    names
}

struct RedactedForwardHeadersDebug<'a>(&'a HashMap<String, String>);

impl fmt::Debug for RedactedForwardHeadersDebug<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let names = redacted_forward_header_names(self.0);
        f.debug_struct("RedactedForwardHeaders")
            .field("count", &names.len())
            .field("names", &names)
            .finish()
    }
}

impl fmt::Debug for SkillContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SkillContext")
            .field("session_id", &self.session_id)
            .field("session_dir", &self.session_dir)
            .field("work_dir", &self.work_dir)
            .field("current_task_present", &self.current_task.is_some())
            .field("available_tools", &self.available_tools)
            .field("recursion_depth", &self.recursion_depth)
            .field(
                "forward_headers",
                &RedactedForwardHeadersDebug(&self.forward_headers),
            )
            .field("extra", &self.extra)
            .finish()
    }
}

impl SkillContext {
    fn cancelled(&self) -> bool {
        self.cancellation
            .as_ref()
            .is_some_and(|token| token.is_cancelled())
    }

    // Check before the first poll as well as during every wait. Dropping a
    // dispatched operation cannot establish what the remote side committed.
    async fn while_running<F: Future>(
        &self,
        deadline: Option<tokio::time::Instant>,
        operation: F,
    ) -> Result<F::Output, &'static str> {
        let run = async {
            match self.cancellation.as_ref() {
                Some(token) => token
                    .run_until_cancelled(operation)
                    .await
                    .ok_or("cancelled"),
                None => Ok(operation.await),
            }
        };
        let Some(deadline) = deadline else {
            return run.await;
        };
        if tokio::time::Instant::now() >= deadline {
            return Err("timed out");
        }
        tokio::time::timeout_at(deadline, run)
            .await
            .map_err(|_| "timed out")?
    }

    pub(crate) fn set_invocation_id(&mut self, id: &str) {
        self.extra.insert("__astra_invocation_id".into(), id.into());
    }

    /// Convert context fields into a flat `HashMap` for argument substitution.
    ///
    /// Keys are prefixed with `CTX_` to avoid collisions with user-defined arguments.
    pub fn as_substitution_vars(&self) -> HashMap<String, String> {
        let mut vars = HashMap::new();
        if let Some(ref id) = self.session_id {
            vars.insert("CTX_SESSION_ID".into(), id.clone());
        }
        if let Some(ref dir) = self.session_dir {
            vars.insert("CTX_SESSION_DIR".into(), dir.clone());
        }
        if let Some(ref dir) = self.work_dir {
            vars.insert("CTX_WORK_DIR".into(), dir.clone());
        }
        if !self.available_tools.is_empty() {
            vars.insert(
                "CTX_AVAILABLE_TOOLS".into(),
                self.available_tools.join(", "),
            );
        }
        for (k, v) in &self.extra {
            vars.insert(format!("CTX_{}", k.to_uppercase()), v.clone());
        }
        vars
    }
}

/// Record of a skill invoked during this session.
/// Used for same-session dedup and post-compaction re-injection.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InvokedSkill {
    /// Canonical skill name.
    pub name: String,
    /// Complete safety-governed instructions captured at activation, before
    /// model-budget truncation. Recovery/resume reuse these bytes and their
    /// emitted redaction markers without resolving or sanitizing them again.
    pub content: String,
    /// Turn number captured at activation time, **before** the LLM turn that
    /// triggered the activation has committed.
    ///
    /// Semantics:
    /// - Counts session turns 1-based (`AgenticLoopState::current_session_turn_number`).
    /// - Captured *during* turn N — there is no off-by-one with the turn the
    ///   user observes; the field stores N, the same number the next system
    ///   prompt will report.
    /// - Subsequent activations record their own current turn.
    /// - Pre-routing activations (before any LLM round runs) also store turn
    ///   N, where N is the turn that will *consume* the skill output. This
    ///   matches how the skill listing's `Reverse(invoked_at_turn)` sort
    ///   surfaces "most recent" without having to special-case round 0.
    pub invoked_at_turn: u32,
    /// Closed topology authority copied from trusted skill manifest metadata.
    #[serde(deserialize_with = "astra_turn_types::deserialize_required_option")]
    pub execution_topology: Option<astra_services::WorkExecutionTopology>,
}

// ─── Tool schema ─────────────────────────────────────────────────────────────

pub const SKILL_TOOL_NAME: &str = "skill";

pub fn declared_execution_topology(
    resolver: &dyn SkillResolver,
    name: &str,
) -> Option<astra_services::WorkExecutionTopology> {
    resolver
        .execution_topology(name)
        .map(|topology| match topology {
            astra_skills::manifest::SkillExecutionTopology::Primary => {
                astra_services::WorkExecutionTopology::Primary
            }
            astra_skills::manifest::SkillExecutionTopology::ParallelSubruns => {
                astra_services::WorkExecutionTopology::ParallelSubruns
            }
        })
}

/// Second-stage discovery tool for skill search.
pub const DISCOVER_SKILLS_TOOL_NAME: &str = "discover_skills";

/// Max skills returned from a single `discover_skills` call.
const DISCOVER_SKILLS_MAX_RESULTS: usize = 8;
const DISCOVER_SKILLS_NO_MATCH_MESSAGE: &str = "No additional skills matched that query. Try different keywords, or proceed with general tools.";
const LARGE_SKILL_CATALOG_WARNING_THRESHOLD: usize = 50;
static LARGE_SKILL_CATALOG_WARNING_EMITTED: OnceLock<()> = OnceLock::new();

#[derive(Clone, Debug, Default)]
pub struct SkillSurfacingPolicy {
    pub allowed_names: Option<HashSet<String>>,
    pub allowed_sources: Option<HashSet<SkillSourceKind>>,
}

impl SkillSurfacingPolicy {
    pub fn is_unrestricted(&self) -> bool {
        self.allowed_names.is_none() && self.allowed_sources.is_none()
    }

    /// Whether applying this policy needs a catalog snapshot to validate it.
    ///
    /// Explicitly empty allowlists are meaningful (they deny every skill),
    /// but they do not need a catalog read. A non-empty name or source
    /// allowlist does: names must be checked against the visible catalog, and
    /// source filters must preserve the existing "no configured skills" error
    /// when the catalog is unavailable.
    pub fn requires_catalog_validation(&self) -> bool {
        self.allowed_names
            .as_ref()
            .is_some_and(|names| !names.is_empty())
            || self
                .allowed_sources
                .as_ref()
                .is_some_and(|sources| !sources.is_empty())
    }

    fn allowed_names(&self) -> Option<&HashSet<String>> {
        self.allowed_names.as_ref()
    }

    fn allowed_sources(&self) -> Option<&HashSet<SkillSourceKind>> {
        self.allowed_sources.as_ref()
    }

    fn allows<T: SkillFilterable>(&self, skill: &T) -> bool {
        if let Some(allowed_sources) = self.allowed_sources() {
            if !allowed_sources.contains(skill.source()) {
                return false;
            }
        }
        if let Some(allowed_names) = self.allowed_names() {
            if !normalized_skill_names(skill)
                .into_iter()
                .any(|candidate| allowed_names.contains(&candidate))
            {
                return false;
            }
        }
        true
    }

    pub(crate) fn allows_resolved(&self, skill: &ResolvedSkill) -> bool {
        self.allows(skill)
    }

    pub(crate) fn allows_dynamic_plugin_catalog(&self) -> bool {
        self.allowed_names.is_none()
            && self
                .allowed_sources
                .as_ref()
                .is_none_or(|sources| sources.contains(&SkillSourceKind::Plugin))
    }
}

/// Joint trait that the policy filter relies on: identity (name + aliases)
/// plus origin (source kind). Implemented identically for `SkillToolInfo`
/// (catalog rows) and `ResolvedSkill` (post-resolution view).
trait SkillFilterable {
    fn primary_name(&self) -> &str;
    fn aliases(&self) -> &[String];
    fn source(&self) -> &SkillSourceKind;
}

impl SkillFilterable for SkillToolInfo {
    fn primary_name(&self) -> &str {
        &self.name
    }

    fn aliases(&self) -> &[String] {
        &self.aliases
    }

    fn source(&self) -> &SkillSourceKind {
        &self.source
    }
}

impl SkillFilterable for ResolvedSkill {
    fn primary_name(&self) -> &str {
        &self.name
    }

    fn aliases(&self) -> &[String] {
        &self.aliases
    }

    fn source(&self) -> &SkillSourceKind {
        &self.source
    }
}

fn normalized_skill_names<T: SkillFilterable>(skill: &T) -> Vec<String> {
    std::iter::once(skill.primary_name())
        .chain(skill.aliases().iter().map(String::as_str))
        .map(|name| name.trim().to_ascii_lowercase())
        .filter(|name| !name.is_empty())
        .collect()
}

struct PolicyScopedSkillResolver {
    inner: Arc<dyn SkillResolver>,
    policy: SkillSurfacingPolicy,
    visible_skills: Vec<SkillToolInfo>,
}

impl PolicyScopedSkillResolver {
    fn new(inner: Arc<dyn SkillResolver>, policy: SkillSurfacingPolicy) -> Result<Self, String> {
        let mut visible_skills = Vec::new();
        let mut matched = HashSet::new();

        for skill in inner.available_skills() {
            if !policy.allows(&skill) {
                continue;
            }
            if let Some(allowed_names) = policy.allowed_names() {
                matched.extend(
                    normalized_skill_names(&skill)
                        .into_iter()
                        .filter(|name| allowed_names.contains(name)),
                );
            }
            visible_skills.push(skill);
        }

        if let Some(allowed_names) = policy.allowed_names() {
            let mut unmatched = allowed_names
                .difference(&matched)
                .cloned()
                .collect::<Vec<_>>();
            unmatched.sort();
            if !unmatched.is_empty() {
                // Use the wire field name in the message so HTTP responses
                // are unambiguous about which input was rejected — pre-refactor
                // tests asserted on this prefix.
                return Err(format!(
                    "allow_skills contains unknown entries: {}",
                    unmatched.join(", ")
                ));
            }
        }

        Ok(Self {
            inner,
            policy,
            visible_skills,
        })
    }
}

#[async_trait::async_trait]
impl SkillResolver for PolicyScopedSkillResolver {
    fn resolve(&self, name: &str) -> Result<ResolvedSkill, crate::skills::SkillError> {
        let resolved = self.inner.resolve(name)?;
        if self.policy.allows(&resolved) {
            Ok(resolved)
        } else {
            Err(crate::skills::SkillError::PermissionDenied(format!(
                "skill '{}' is not allowed by the active surfacing policy",
                resolved.name
            )))
        }
    }

    async fn resolve_for_execution(
        &self,
        name: &str,
    ) -> Result<ResolvedSkill, crate::skills::SkillError> {
        let resolved = self.inner.resolve_for_execution(name).await?;
        if self.policy.allows(&resolved) {
            Ok(resolved)
        } else {
            Err(crate::skills::SkillError::PermissionDenied(format!(
                "skill '{}' is not allowed by the active surfacing policy",
                resolved.name
            )))
        }
    }

    async fn read_resource(
        &self,
        name: &str,
        path: &str,
    ) -> Result<astra_skills::traits::SkillResource, crate::skills::SkillError> {
        self.resolve_for_execution(name).await?;
        self.inner.read_resource(name, path).await
    }

    fn available_skills(&self) -> Vec<SkillToolInfo> {
        self.visible_skills.clone()
    }

    fn catalog_is_authoritative(&self) -> bool {
        self.inner.catalog_is_authoritative()
    }

    fn has_dynamic_catalog(&self) -> bool {
        self.policy.allows_dynamic_plugin_catalog() && self.inner.has_dynamic_catalog()
    }

    fn execution_catalog_contains(&self, name: &str) -> bool {
        self.inner.execution_catalog_contains(name)
    }

    fn execution_topology(
        &self,
        name: &str,
    ) -> Option<astra_skills::manifest::SkillExecutionTopology> {
        let requested = name.trim().to_ascii_lowercase();
        self.visible_skills
            .iter()
            .find(|skill| normalized_skill_names(*skill).contains(&requested))
            .and_then(|skill| {
                self.inner
                    .execution_topology(name)
                    .or_else(|| self.inner.execution_topology(skill.primary_name()))
            })
    }
}

pub fn apply_skill_surfacing_policy(
    resolver: Option<Arc<dyn SkillResolver>>,
    policy: &SkillSurfacingPolicy,
) -> Result<Option<Arc<dyn SkillResolver>>, String> {
    if policy.is_unrestricted() {
        return Ok(resolver);
    }

    let Some(inner) = resolver else {
        return if policy.requires_catalog_validation() {
            let mut fields = Vec::new();
            if matches!(policy.allowed_names.as_ref(), Some(names) if !names.is_empty()) {
                fields.push("allow_skills");
            }
            if matches!(policy.allowed_sources.as_ref(), Some(sources) if !sources.is_empty()) {
                fields.push("allow_skill_sources");
            }
            Err(format!(
                "{} was provided, but no skills are configured",
                fields.join(" and ")
            ))
        } else {
            Ok(None)
        };
    };
    Ok(Some(Arc::new(PolicyScopedSkillResolver::new(
        inner,
        policy.clone(),
    )?)))
}

/// Per-entry description cap. Listing is for discovery only — the full content
/// is loaded when a skill is actually invoked. Trimmed from 250 to 120:
/// the first meaningful sentence is enough for the LLM to decide relevance.
const MAX_LISTING_DESC_CHARS: usize = 120;

/// Truncate a string at a byte budget, respecting UTF-8 char boundaries.
fn truncate_desc(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_string();
    }
    let mut end = max_bytes.saturating_sub(1);
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}…", &s[..end])
}

/// Format a single skill's description, respecting the per-entry cap.
fn format_skill_description(s: &SkillToolInfo) -> String {
    let mut desc = match &s.when_to_use {
        Some(when) => format!("{} (use when: {})", s.description, when),
        None => s.description.clone(),
    };
    if !s.aliases.is_empty() {
        desc.push_str(&format!(" [aliases: {}]", s.aliases.join(", ")));
    }
    if desc.len() > MAX_LISTING_DESC_CHARS {
        truncate_desc(&desc, MAX_LISTING_DESC_CHARS)
    } else {
        desc
    }
}

pub fn warn_if_full_skill_catalog_surface_is_large(skill_count: usize) {
    if skill_count > LARGE_SKILL_CATALOG_WARNING_THRESHOLD {
        LARGE_SKILL_CATALOG_WARNING_EMITTED.get_or_init(|| {
            tracing::warn!(
                skill_count,
                threshold = LARGE_SKILL_CATALOG_WARNING_THRESHOLD,
                "large skill catalog surfaced; discover_skills remains available for targeted search"
            );
        });
    }
}

fn filter_already_invoked_skills(
    skills: Vec<SkillToolInfo>,
    invoked: &HashMap<String, InvokedSkill>,
) -> Vec<SkillToolInfo> {
    if invoked.is_empty() {
        return skills;
    }

    let active: HashSet<String> = invoked.keys().map(|name| name.to_lowercase()).collect();
    skills
        .into_iter()
        .filter(|skill| {
            !active.contains(&skill.name.to_lowercase())
                && !skill
                    .aliases
                    .iter()
                    .any(|alias| active.contains(&alias.to_lowercase()))
        })
        .collect()
}

/// Return the full catalog with invoked-skill filtering.
pub fn visible_skills_for_host_turn(
    full: &[SkillToolInfo],
    invoked: &HashMap<String, InvokedSkill>,
) -> Vec<SkillToolInfo> {
    filter_already_invoked_skills(full.to_vec(), invoked)
}

/// True if this tool call targets the public `discover_skills` tool.
///
/// Tool name comparison is case-insensitive to stay aligned with
/// `astra_turn_core::tool_allowlist::normalize_tool_name`, which the runtime
/// allowlist gate uses. Without this alignment a mixed-case `"Skill"` from an
/// LLM would pass the allowlist (which lowercases) but fail this detector,
/// silently turning a skill call into an unknown-tool dispatch.
pub fn is_discover_skills_call(tool_call: &Value) -> bool {
    let raw_name = tool_call
        .get("function")
        .and_then(|f| f.get("name"))
        .and_then(Value::as_str);
    let normalized = raw_name.and_then(astra_turn_core::tool_allowlist::normalize_tool_name);
    let Some(name) = normalized.as_deref() else {
        return false;
    };
    if name == DISCOVER_SKILLS_TOOL_NAME {
        return true;
    }
    false
}

/// Adapter to score `SkillToolInfo` using the shared relevance utility.
struct SkillScoreAdapter<'a>(&'a SkillToolInfo);

impl astra_tools::relevance_score::Scoreable for SkillScoreAdapter<'_> {
    fn score_name(&self) -> &str {
        &self.0.name
    }
    fn score_description(&self) -> &str {
        &self.0.description
    }
    fn score_aliases(&self) -> &[String] {
        &self.0.aliases
    }
    fn score_extra(&self) -> Option<&str> {
        self.0.when_to_use.as_deref()
    }
}

/// Search the current authorized catalog; returns the model-visible search result.
/// Scores skill-catalog candidates by query relevance. Empty queries list the first page;
/// non-empty queries only return relevant matches. This retrieval path is intentionally
/// separate from declarative tool surfacing.
pub fn execute_discover_skills(query: &str, catalog: &[SkillToolInfo]) -> String {
    if catalog.is_empty() {
        return DISCOVER_SKILLS_NO_MATCH_MESSAGE.to_string();
    }

    // Score candidates by query relevance, fall back to insertion order.
    let result_indices: Vec<usize> = if query.trim().is_empty() {
        (0..catalog.len())
            .take(DISCOVER_SKILLS_MAX_RESULTS)
            .collect()
    } else {
        let adapters: Vec<SkillScoreAdapter> = catalog.iter().map(SkillScoreAdapter).collect();
        let ranked = astra_tools::relevance_score::rank_by_relevance(
            &adapters,
            query,
            DISCOVER_SKILLS_MAX_RESULTS,
        );
        if ranked.is_empty() {
            return DISCOVER_SKILLS_NO_MATCH_MESSAGE.to_string();
        } else {
            ranked.iter().map(|(idx, _)| *idx).collect()
        }
    };

    let mut lines = Vec::new();
    for idx in result_indices {
        let s = &catalog[idx];
        lines.push(format!("- **{}**: {}", s.name, format_skill_description(s)));
    }

    let body = lines.join("\n");
    format!(
        "Matching skills from the current authorized catalog:\n\n{body}\n\n\
         Invoke `skill` with `skill_name` set to one of the names above."
    )
}

// Production uses an open-string schema and keeps the available skill catalog
// in the session-scoped prompt listing, so schema bytes do not depend on the
// current catalog contents.

/// Check if a tool call is a skill invocation.
///
/// Case-insensitive — see [`is_discover_skills_call`] for the rationale.
pub fn is_skill_call(tool_call: &Value) -> bool {
    tool_call
        .get("function")
        .and_then(|f| f.get("name"))
        .and_then(Value::as_str)
        .and_then(astra_turn_core::tool_allowlist::normalize_tool_name)
        .as_deref()
        == Some(SKILL_TOOL_NAME)
}

pub fn is_skill_activation_call(tool_call: &Value) -> bool {
    is_skill_call(tool_call)
        && !extract_tool_args(tool_call).is_some_and(|args| args.get("resource_path").is_some())
}

/// Parse tool call arguments from either stringified JSON (OpenAI) or direct
/// object (Anthropic) format into a `Value`.
pub fn extract_tool_args(tool_call: &Value) -> Option<Value> {
    let args = tool_call.get("function").and_then(|f| f.get("arguments"))?;
    if let Some(s) = args.as_str() {
        serde_json::from_str::<Value>(s).ok()
    } else if args.is_object() {
        Some(args.clone())
    } else {
        None
    }
}

/// Extract the `skill_name` from a skill tool call's arguments.
///
/// Handles both stringified JSON (OpenAI: `"arguments": "{\"skill_name\":...}"`)
/// and direct JSON object (Anthropic: `"arguments": {"skill_name":...}`) formats.
pub fn extract_skill_name(tool_call: &Value) -> Option<String> {
    extract_tool_args(tool_call)?
        .get("skill_name")
        .and_then(Value::as_str)
        .map(String::from)
}

/// The CLI registry projects the authenticated Server catalog as Database,
/// including its HOME entries. Other providers execute at the client boundary.
fn cli_skill_owner(source: &SkillSourceKind) -> SkillExecutionOwner {
    match source {
        SkillSourceKind::Database => SkillExecutionOwner::Server,
        _ => SkillExecutionOwner::Client,
    }
}

pub fn edge_skill_catalog(
    skills: &[SkillToolInfo],
) -> Vec<astra_services::edge_context::EdgeSkillRef> {
    skills
        .iter()
        .map(|skill| astra_services::edge_context::EdgeSkillRef {
            owner: cli_skill_owner(&skill.source),
            name: skill.name.clone(),
            version: None,
            description: skill.description.clone(),
            when_to_use: skill.when_to_use.clone(),
            aliases: skill.aliases.clone(),
        })
        .collect()
}

pub fn selected_skill_names_from_tool_calls(tool_calls: &[Value]) -> Vec<String> {
    tool_calls
        .iter()
        .filter(|tool_call| is_skill_activation_call(tool_call))
        .filter_map(extract_skill_name)
        .collect()
}

/// Execute a skill tool call from the SSE edge handler.
///
/// This is the simplified entry point for the cloud/SSE path where
/// tool calls are executed during stream consumption (before the
/// agentic loop's step 3c interception). Takes the raw `args` Value
/// from the tool call and preserves the typed success signal; callers must not
/// infer successful loading from human-readable output.
pub async fn execute_skill_inline(
    resolver: &dyn SkillResolver,
    _tool_name: &str,
    args: &Value,
    skill_ctx: &SkillContext,
) -> SkillCallResult {
    execute_skill_arguments(resolver, None, args, None, skill_ctx).await
}

async fn execute_skill_arguments(
    resolver: &dyn SkillResolver,
    executor: Option<&Arc<dyn SkillExecutor>>,
    args: &Value,
    composition_ctx: Option<&crate::skills::composition::CompositionContext>,
    skill_ctx: &SkillContext,
) -> SkillCallResult {
    let name = args.get("skill_name").and_then(Value::as_str).unwrap_or("");
    let task = args.get("task").and_then(Value::as_str).unwrap_or("");
    let resource_path = match args.get("resource_path") {
        None => None,
        Some(Value::String(path)) if valid_skill_resource_path(path) => Some(path.as_str()),
        Some(_) => {
            return SkillCallResult::rejected("skill_resource_path_invalid");
        }
    };
    execute_skill_with_origin(
        resolver,
        executor,
        name,
        task,
        composition_ctx,
        skill_ctx,
        SkillInvocationOrigin::Public,
        resource_path,
    )
    .await
}

pub(crate) fn valid_skill_resource_path(path: &str) -> bool {
    !path.is_empty()
        && path.len() <= 1024
        && !path.contains(['\\', ':'])
        && !path.chars().any(char::is_control)
        && !path
            .split('/')
            .any(|part| part.is_empty() || part == "." || part == "..")
}

pub async fn execute_skill_direct(
    resolver: &dyn SkillResolver,
    executor: Option<&Arc<dyn SkillExecutor>>,
    skill_name: &str,
    task_hint: &str,
    composition_ctx: Option<&crate::skills::composition::CompositionContext>,
    skill_ctx: &SkillContext,
) -> SkillCallResult {
    execute_skill(
        resolver,
        executor,
        skill_name,
        task_hint,
        composition_ctx,
        skill_ctx,
    )
    .await
}

pub fn append_skill_loaded_marker(result: &str, skill_name: &str) -> String {
    let safe_name = astra_text_utils::xml_escape::xml_escape_attr(skill_name);
    format!("{result}\n\n<skill-loaded name=\"{safe_name}\"/>")
}

fn declared_skill_tool_guidance(allowed_tools: &[String]) -> Option<String> {
    let mut tools = astra_turn_core::tool_allowlist::normalize_tool_names(allowed_tools)
        .into_iter()
        .collect::<Vec<_>>();
    if tools.is_empty() {
        return None;
    }
    tools.sort();
    Some(format!(
        "Declared workflow tools: {}. This recommendation grants no access. Call visible tools directly. For a deferred tool, load its listed name with tool_search and use invoke_tool.",
        tools
            .iter()
            .map(|tool| format!("`{tool}`"))
            .collect::<Vec<_>>()
            .join(", ")
    ))
}

// ─── Skill execution ─────────────────────────────────────────────────────────

/// Activation effects from a skill invocation.
///
/// Returned alongside tool results so the agentic loop can apply workflow
/// hints and sandbox restrictions to subsequent turns.
#[derive(Clone, Debug, Default)]
pub struct SkillActivation {
    /// Tools declared by the skill for its normal workflow.
    /// This is model guidance and nested-execution configuration, not a new
    /// authorization boundary for the current turn. Empty means no guidance.
    pub allowed_tools: Vec<String>,
    /// Effort level override for subsequent turns.
    pub effort: Option<EffortLevel>,
    /// Agent type hint (e.g. `"coder"`, `"researcher"`).
    pub agent_type: Option<String>,
    /// Sandbox policy derived from the skill's trust tier.
    /// When set, the agentic loop should apply these restrictions to tool execution.
    pub sandbox_policy: Option<crate::tool_sandbox::SandboxPolicy>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct SkillVerificationOutcome {
    pub all_required_passed: bool,
}

/// Result of a single skill execution.
///
/// `success` is the authoritative signal: `true` means the skill loaded and
/// ran to completion (even if its output contains warnings). `false` means the
/// skill failed to load, was blocked, or hit a validation/composition error.
/// Callers must not infer success from the `output` string content.
#[derive(Clone, Debug)]
pub struct SkillCallResult {
    pub output: String,
    pub success: bool,
    /// Preserve rejection before launch and uncertainty after dispatch separately.
    pub disposition: ToolCallDisposition,
    pub activation: Option<SkillActivation>,
    pub verification: Option<SkillVerificationOutcome>,
}

impl SkillCallResult {
    pub fn succeeded(&self) -> bool {
        self.disposition == ToolCallDisposition::Executed
            && self.success
            && self
                .verification
                .as_ref()
                .is_none_or(|v| v.all_required_passed)
    }

    fn failed(output: impl Into<String>) -> Self {
        Self {
            output: output.into(),
            success: false,
            disposition: ToolCallDisposition::Executed,
            activation: None,
            verification: None,
        }
    }

    fn rejected(output: impl Into<String>) -> Self {
        Self {
            disposition: ToolCallDisposition::Rejected,
            ..Self::failed(output)
        }
    }

    fn interrupted(reason: &str) -> Self {
        Self::unknown(format!("Skill {reason} during execution."))
    }

    fn unknown(detail: String) -> Self {
        Self {
            disposition: ToolCallDisposition::Unknown,
            ..Self::failed(format!(
                "Outcome unknown. {detail} Check for partial effects before retrying."
            ))
        }
    }

    fn completed(
        skill: &ResolvedSkill,
        output: String,
        verification: Option<SkillVerificationOutcome>,
    ) -> Self {
        let success = verification.as_ref().is_none_or(|v| v.all_required_passed);
        Self {
            disposition: ToolCallDisposition::Executed,
            output,
            success,
            activation: success.then(|| build_activation(skill)),
            verification,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct InterceptedToolResult {
    pub disposition: ToolCallDisposition,
    pub tool_call_id: String,
    pub tool_name: String,
    pub ok: bool,
    pub result_class: Option<String>,
    pub result: String,
}

/// Handle `discover_skills` then `skill` tool calls in one batch (discover runs first).
///
/// This keeps discovery deterministic when a model invokes `discover_skills` and `skill`
/// in the same tool round: search results precede skill activation without changing authority.
pub async fn partition_discover_and_execute_skills(
    tool_calls: &[Value],
    resolver: &dyn SkillResolver,
    catalog: &[SkillToolInfo],
    executor: Option<&Arc<dyn SkillExecutor>>,
    quality_tracker: Option<&mut crate::skills::quality::SkillQualityTracker>,
    composition_ctx: Option<&crate::skills::composition::CompositionContext>,
    skill_ctx: &SkillContext,
) -> (
    Vec<InterceptedToolResult>,
    Vec<Value>,
    Option<SkillActivation>,
) {
    let mut discover_calls = Vec::new();
    let mut skill_calls = Vec::new();
    let mut other = Vec::new();
    for tc in tool_calls {
        if is_discover_skills_call(tc) {
            discover_calls.push(tc.clone());
        } else if is_skill_call(tc) {
            skill_calls.push(tc.clone());
        } else {
            other.push(tc.clone());
        }
    }

    let mut combined_results = Vec::new();
    let mut activation: Option<SkillActivation> = None;

    for tc in discover_calls {
        let call_id = tc
            .get("id")
            .and_then(Value::as_str)
            .unwrap_or("unknown")
            .to_string();

        let args = extract_tool_args(&tc);

        let (result, ok) = match args {
            Some(args) => {
                let query = args.get("query").and_then(Value::as_str).unwrap_or("");
                (execute_discover_skills(query, catalog), true)
            }
            None => (
                "Invalid discover_skills arguments: expected object or JSON string".to_string(),
                false,
            ),
        };

        combined_results.push(InterceptedToolResult {
            disposition: if ok {
                ToolCallDisposition::Executed
            } else {
                ToolCallDisposition::Rejected
            },
            tool_call_id: call_id,
            tool_name: tc
                .get("function")
                .and_then(|function| function.get("name"))
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
            ok,
            result_class: None,
            result,
        });
    }

    let (skill_results, _remaining_skills_only, act) = partition_and_execute_skills(
        &skill_calls,
        resolver,
        executor,
        quality_tracker,
        composition_ctx,
        skill_ctx,
    )
    .await;
    if let Some(a) = act {
        activation = Some(merge_activations(activation, a));
    }
    combined_results.extend(skill_results);

    let mut final_remaining = _remaining_skills_only;
    final_remaining.extend(other);

    (combined_results, final_remaining, activation)
}

/// Partition tool calls into skill calls and regular calls, executing skills
/// via the resolver.
///
/// When `executor` is provided, fork-context skills are executed via the executor
/// (which may run them in a sub-agent loop). A missing fork executor rejects the call.
///
/// Returns `(skill_results, remaining_tool_calls, activation)` where:
/// - `skill_results`: intercepted tool results with optional verifier summaries
/// - `remaining_tool_calls`: non-skill tool calls passed through
/// - `activation`: optional model/tool overrides from the last skill invoked
pub async fn partition_and_execute_skills(
    tool_calls: &[Value],
    resolver: &dyn SkillResolver,
    executor: Option<&Arc<dyn SkillExecutor>>,
    mut quality_tracker: Option<&mut crate::skills::quality::SkillQualityTracker>,
    composition_ctx: Option<&crate::skills::composition::CompositionContext>,
    skill_ctx: &SkillContext,
) -> (
    Vec<InterceptedToolResult>,
    Vec<Value>,
    Option<SkillActivation>,
) {
    let mut skill_results = Vec::new();
    let mut remaining = Vec::new();
    let mut activation: Option<SkillActivation> = None;

    for tc in tool_calls {
        if !is_skill_call(tc) {
            remaining.push(tc.clone());
            continue;
        }

        let call_id = tc
            .get("id")
            .and_then(Value::as_str)
            .unwrap_or("unknown")
            .to_string();
        let tool_name = tc
            .get("function")
            .and_then(|function| function.get("name"))
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();

        let args = extract_tool_args(tc);

        let result = match args {
            Some(args) => {
                let skill_name = args.get("skill_name").and_then(Value::as_str).unwrap_or("");

                let start = std::time::Instant::now();
                let mut invocation_skill_ctx = skill_ctx.clone();
                invocation_skill_ctx.set_invocation_id(&call_id);
                let r = execute_skill_arguments(
                    resolver,
                    executor,
                    &args,
                    composition_ctx,
                    &invocation_skill_ctx,
                )
                .await;
                let duration_ms = start.elapsed().as_millis() as u64;

                let effective_success = r.succeeded();
                if r.disposition == ToolCallDisposition::Executed
                    && let Some(ref mut tracker) = quality_tracker
                {
                    tracker.record_outcome(&crate::skills::quality::SkillOutcome {
                        skill_name: skill_name.to_string(),
                        tokens_used: estimate_text_tokens(&r.output),
                        duration_ms,
                        all_required_passed: effective_success,
                        partial: false,
                    });
                }
                let result = if effective_success && is_skill_activation_call(tc) {
                    if let Some(a) = r.activation {
                        activation = Some(merge_activations(activation, a));
                    }
                    append_skill_loaded_marker(&r.output, skill_name)
                } else {
                    r.output
                };
                InterceptedToolResult {
                    disposition: r.disposition,
                    tool_call_id: call_id,
                    tool_name,
                    ok: effective_success,
                    result_class: None,
                    result,
                }
            }
            None => InterceptedToolResult {
                disposition: ToolCallDisposition::Rejected,
                tool_call_id: call_id,
                tool_name,
                ok: false,
                result_class: None,
                result: "Invalid skill arguments: expected object or JSON string".to_string(),
            },
        };

        skill_results.push(result);
    }

    (skill_results, remaining, activation)
}

/// Merge a new skill activation into the accumulated activation.
///
/// When multiple skills fire in one turn, their activations must be
/// reconciled so the enforced state is consistent with ALL injected
/// instruction sets:
/// - `effort` / `agent_type`: same semantics — None preserves, Some overwrites.
/// - `allowed_tools`: preserve recommendations without changing the tool surface.
fn merge_activations(prev: Option<SkillActivation>, new: SkillActivation) -> SkillActivation {
    let Some(mut merged) = prev else {
        return new;
    };

    // Effort & agent_type: new value wins when present, otherwise keep previous.
    // None means "no opinion", not "clear".
    if new.effort.is_some() {
        merged.effort = new.effort;
    }
    if new.agent_type.is_some() {
        merged.agent_type = new.agent_type;
    }

    if !new.allowed_tools.is_empty() {
        let existing: std::collections::HashSet<&str> =
            merged.allowed_tools.iter().map(|s| s.as_str()).collect();
        let additions: Vec<String> = new
            .allowed_tools
            .iter()
            .filter(|t| !existing.contains(t.as_str()))
            .cloned()
            .collect();
        merged.allowed_tools.extend(additions);
    }

    // Sandbox: stricter policy wins (higher IsolationLevel ordinal = more restrictive).
    match (&merged.sandbox_policy, &new.sandbox_policy) {
        (None, p @ Some(_)) => merged.sandbox_policy = p.clone(),
        (Some(prev_p), Some(new_p)) if new_p.isolation > prev_p.isolation => {
            merged.sandbox_policy = Some(new_p.clone());
        }
        _ => {} // prev has policy, new doesn't → keep prev; both None → nothing.
    }

    merged
}

// ─── Pipeline execution ──────────────────────────────────────────────────────

/// A step is one child, including when that step is itself a pipeline.
async fn execute_pipeline(
    resolver: &dyn SkillResolver,
    executor: Option<&Arc<dyn SkillExecutor>>,
    pipeline_skill_name: &str,
    steps: &[crate::skills::manifest::PipelineStep],
    task_hint: &str,
    composition_ctx: &crate::skills::composition::CompositionContext,
    skill_ctx: &SkillContext,
) -> SkillCallResult {
    let mut results: Vec<(&str, String, bool)> = Vec::with_capacity(steps.len());
    let mut activation = None;
    let mut stopped = false;
    let mut disposition = ToolCallDisposition::Rejected;

    for (i, step) in steps.iter().enumerate() {
        let label = step.label.as_deref().unwrap_or(&step.skill);
        let threaded;
        let task = if let Some((previous, output, _)) = results.last() {
            threaded = format!("{task_hint}\n\n---\nPrevious step output ({previous}):\n{output}");
            &threaded
        } else {
            task_hint
        };
        let step_ctx = composition_ctx.child(pipeline_skill_name, step.timeout_sec);
        let mut step_skill_ctx = skill_ctx.clone();
        if let Some(id) = step_skill_ctx.extra.get_mut("__astra_invocation_id") {
            id.push_str(&format!(":step:{i}"));
        }
        let result = execute_skill_with_origin(
            resolver,
            executor,
            &step.skill,
            task,
            Some(&step_ctx),
            &step_skill_ctx,
            SkillInvocationOrigin::TrustedPipelineStep,
            None,
        )
        .await;
        let passed = result.succeeded();
        if passed && let Some(a) = result.activation {
            activation = Some(merge_activations(activation, a));
        }
        results.push((label, result.output, passed));
        // A later successful step cannot settle an earlier unconfirmed one.
        if disposition != ToolCallDisposition::Unknown
            && result.disposition != ToolCallDisposition::Rejected
        {
            disposition = result.disposition;
        }
        // Optional failures may continue. An unknown effect cannot supply
        // dependable input to the next step, even if the step was optional.
        if skill_ctx.cancelled()
            || disposition == ToolCallDisposition::Unknown
            || (!passed && step.required)
            || composition_ctx.check_timeout().is_err()
        {
            stopped = true;
            break;
        }
    }

    let total = steps.len();
    // An optional failure permits later steps, but cannot certify the pipeline.
    let all_passed = !stopped && results.iter().all(|(_, _, passed)| *passed);
    let mut summary = if stopped {
        format!(
            "# Pipeline: {pipeline_skill_name}\n\n⚠️ Pipeline stopped at step {}/{total}\n\n",
            results.len()
        )
    } else if all_passed {
        format!("# Pipeline: {pipeline_skill_name} — all {total} steps completed\n\n")
    } else {
        format!("# Pipeline: {pipeline_skill_name} — completed with failed steps\n\n")
    };
    for (label, output, passed) in results {
        let icon = if passed { "✅" } else { "❌" };
        summary.push_str(&format!("## {icon} Step: {label}\n\n{output}\n\n---\n\n"));
    }
    SkillCallResult {
        disposition,
        output: summary,
        success: all_passed,
        activation: if all_passed { activation } else { None },
        verification: Some(SkillVerificationOutcome {
            all_required_passed: all_passed,
        }),
    }
}

fn remote_response_to_text(payload: &Value) -> String {
    for key in ["result", "output", "content", "message"] {
        if let Some(value) = payload.get(key) {
            if let Some(text) = value.as_str() {
                return text.to_string();
            }
            if !value.is_null() {
                return value.to_string();
            }
        }
    }
    payload.to_string()
}

struct RemoteSkillExecutionResult {
    text: String,
    payload_json: Option<Value>,
}

const REMOTE_SKILL_MAX_RESPONSE_BYTES: usize = 1024 * 1024;

fn remote_skill_http_client() -> &'static reqwest::Client {
    static REMOTE_SKILL_HTTP: OnceLock<reqwest::Client> = OnceLock::new();
    REMOTE_SKILL_HTTP.get_or_init(|| {
        build_remote_skill_http_client(
            std::time::Duration::from_secs(10),
            std::time::Duration::from_secs(30),
        )
    })
}

/// Build a reqwest client with the same security-relevant config as the
/// cached `remote_skill_http_client` singleton, but with caller-supplied
/// timeouts. Extracted so tests can verify the timeout policy fires without
/// waiting the full 30s real wall-clock.
fn build_remote_skill_http_client(
    connect_timeout: std::time::Duration,
    request_timeout: std::time::Duration,
) -> reqwest::Client {
    // Remote skill servers are typically local/intranet (or user-provided
    // endpoints that should not be routed through the host's LLM proxy).
    // Only turn/llm_client.rs honours env proxy vars; every other reqwest
    // client in the runtime must call .no_proxy().
    astra_core::net::build_internal_http_client(
        reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            // audit-A4: remote skill URLs are attacker-controllable (via skill manifest).
            // Without a timeout, a malicious skill server can hang the agent loop forever.
            .connect_timeout(connect_timeout)
            .timeout(request_timeout),
        "remote skill client",
    )
}

fn allow_private_remote_network() -> bool {
    if cfg!(test) {
        return true;
    }
    std::env::var("ASTRA_REMOTE_SKILL_ALLOW_PRIVATE_NET")
        .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
        .unwrap_or(false)
}

fn remote_host_is_private_or_local(url: &reqwest::Url) -> bool {
    let Some(host) = url.host_str() else {
        return true;
    };
    if host.eq_ignore_ascii_case("localhost") {
        return true;
    }
    if host.ends_with(".local") {
        return true;
    }
    if let Ok(ip) = host.parse::<std::net::IpAddr>() {
        return match ip {
            std::net::IpAddr::V4(v4) => {
                v4.is_private()
                    || v4.is_loopback()
                    || v4.is_link_local()
                    || v4.is_multicast()
                    || v4.is_broadcast()
                    || v4.is_unspecified()
            }
            std::net::IpAddr::V6(v6) => {
                v6.is_loopback()
                    || v6.is_unique_local()
                    || v6.is_unicast_link_local()
                    || v6.is_multicast()
                    || v6.is_unspecified()
            }
        };
    }
    false
}

fn validate_remote_skill_endpoint(remote_url: &str) -> Result<(), String> {
    let parsed = reqwest::Url::parse(remote_url)
        .map_err(|err| format!("invalid remote_url '{remote_url}': {err}"))?;
    match parsed.scheme() {
        "http" | "https" => {}
        other => {
            return Err(format!(
                "unsupported remote_url scheme '{other}'; only http/https are allowed"
            ));
        }
    }
    if remote_host_is_private_or_local(&parsed) && !allow_private_remote_network() {
        return Err(
            "remote_url resolves to localhost/private network; set ASTRA_REMOTE_SKILL_ALLOW_PRIVATE_NET=1 to explicitly allow".to_string(),
        );
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum HeaderNameNormalizationError {
    Empty,
    Invalid { name: String, detail: String },
}

impl fmt::Display for HeaderNameNormalizationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => write!(f, "header name cannot be empty"),
            Self::Invalid { name, detail } => {
                write!(f, "invalid header name '{name}': {detail}")
            }
        }
    }
}

fn normalize_header_name(name: &str) -> Result<String, HeaderNameNormalizationError> {
    let trimmed = name.trim();
    if trimmed.is_empty() {
        return Err(HeaderNameNormalizationError::Empty);
    }
    let parsed = reqwest::header::HeaderName::from_bytes(trimmed.as_bytes()).map_err(|err| {
        HeaderNameNormalizationError::Invalid {
            name: name.to_string(),
            detail: err.to_string(),
        }
    })?;
    Ok(parsed.as_str().to_ascii_lowercase())
}

fn is_non_forwardable_header(name: &str) -> bool {
    // RFC 7230 hop-by-hop headers + transport-owned headers we never forward.
    matches!(
        name,
        "connection"
            | "keep-alive"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "te"
            | "trailer"
            | "transfer-encoding"
            | "upgrade"
            | "proxy-connection"
            | "host"
            | "content-length"
            | "content-type"
    )
}

fn connection_declared_hop_by_hop_headers(skill_ctx: &SkillContext) -> HashSet<String> {
    [CONNECTION_HEADER_TOKENS_KEY, "connection"]
        .into_iter()
        .filter_map(|name| skill_ctx.forward_headers.get(name))
        .flat_map(|raw| raw.split(','))
        .filter_map(|token| normalize_header_name(token).ok())
        .collect()
}

fn is_sensitive_remote_forward_header(name: &str) -> bool {
    matches!(
        name,
        "cookie"
            | "set-cookie"
            | "forwarded"
            | "origin"
            | "referer"
            | "x-csrf-token"
            | "x-xsrf-token"
            | "csrf-token"
            | "x-csrftoken"
            | "x-csrf"
            | "x-xsrf"
            | "x-real-ip"
            | "true-client-ip"
            | "cf-connecting-ip"
    ) || name.starts_with("sec-")
        || name.starts_with("x-forwarded-")
}

fn validate_remote_forward_header_policy(
    skill: &ResolvedSkill,
    header_kind: &str,
    name: &str,
    connection_hop_by_hop: &HashSet<String>,
) -> Result<(), String> {
    if is_non_forwardable_header(name) {
        return Err(format!(
            "skill '{}' {header_kind} '{}' is hop-by-hop/transport and cannot be forwarded",
            skill.name, name
        ));
    }
    if connection_hop_by_hop.contains(name) {
        return Err(format!(
            "skill '{}' {header_kind} '{}' is referenced by the inbound Connection header and cannot be forwarded",
            skill.name, name
        ));
    }
    if name == "authorization"
        && !matches!(
            skill.trust_tier,
            crate::skills::manifest::TrustTier::Bundled
                | crate::skills::manifest::TrustTier::Verified
        )
    {
        return Err(format!(
            "skill '{}' {header_kind} '{}' requires verified/bundled trust tier for remote forwarding",
            skill.name, name
        ));
    }
    if is_sensitive_remote_forward_header(name) {
        return Err(format!(
            "skill '{}' {header_kind} '{}' is sensitive and cannot be forwarded to remote skills",
            skill.name, name
        ));
    }
    Ok(())
}

fn resolve_remote_forward_headers(
    skill: &ResolvedSkill,
    skill_ctx: &SkillContext,
) -> Result<Vec<(String, String)>, String> {
    let connection_hop_by_hop = connection_declared_hop_by_hop_headers(skill_ctx);
    let mut required = Vec::new();
    for raw in &skill.required_headers {
        let normalized = normalize_header_name(raw).map_err(|err| {
            format!(
                "skill '{}' has invalid required_headers entry '{}': {err}",
                skill.name, raw
            )
        })?;
        validate_remote_forward_header_policy(
            skill,
            "required header",
            &normalized,
            &connection_hop_by_hop,
        )?;
        if !required.iter().any(|existing| existing == &normalized) {
            required.push(normalized);
        }
    }

    let mut requested = Vec::new();
    let mut seen = HashSet::new();
    for raw in &skill.forward_headers {
        let normalized = normalize_header_name(raw).map_err(|err| {
            format!(
                "skill '{}' has invalid forward_headers entry '{}': {err}",
                skill.name, raw
            )
        })?;
        validate_remote_forward_header_policy(
            skill,
            "forward header",
            &normalized,
            &connection_hop_by_hop,
        )?;
        if seen.insert(normalized.clone()) {
            requested.push(normalized);
        }
    }
    for normalized in &required {
        if seen.insert(normalized.clone()) {
            requested.push(normalized.clone());
        }
    }

    let missing_required: Vec<String> = required
        .into_iter()
        .filter(|name| !skill_ctx.forward_headers.contains_key(name))
        .collect();
    if !missing_required.is_empty() {
        return Err(format!(
            "missing required forwarded headers for skill '{}': {}",
            skill.name,
            missing_required.join(", ")
        ));
    }

    let forwarded = requested
        .into_iter()
        .filter_map(|name| {
            skill_ctx
                .forward_headers
                .get(&name)
                .cloned()
                .map(|value| (name, value))
        })
        .collect();
    Ok(forwarded)
}

async fn read_remote_skill_body_limited(
    response: reqwest::Response,
    max_bytes: usize,
) -> Result<Vec<u8>, SkillCallResult> {
    use futures_util::StreamExt;

    if let Some(content_length) = response.content_length() {
        if content_length > max_bytes as u64 {
            return Err(SkillCallResult::failed(format!(
                "response body too large: {content_length} bytes (max {max_bytes})"
            )));
        }
    }

    let mut stream = response.bytes_stream();
    let mut collected = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|_| SkillCallResult::interrupted("lost the response body"))?;
        let remaining = max_bytes.saturating_sub(collected.len());
        if chunk.len() > remaining {
            return Err(SkillCallResult::failed(format!(
                "response body exceeds max {max_bytes} bytes"
            )));
        }
        collected.extend_from_slice(&chunk);
    }
    Ok(collected)
}

fn validate_skill_output_schema(
    skill: &ResolvedSkill,
    output_text: String,
    output_payload_json: Option<&Value>,
) -> (String, Option<SkillVerificationOutcome>) {
    let Some(schema) = skill.output_schema.as_ref() else {
        return (output_text, None);
    };
    let validation_errors = if let Some(payload_json) = output_payload_json {
        crate::skills::composition::validate_input(schema, payload_json)
    } else {
        crate::skills::composition::validate_output(schema, &output_text)
    };
    if validation_errors.is_empty() {
        return (
            output_text,
            Some(SkillVerificationOutcome {
                all_required_passed: true,
            }),
        );
    }

    let mut warning = String::new();
    if !output_text.trim().is_empty() {
        warning.push_str(&output_text);
        warning.push_str("\n\n");
    }
    warning.push_str(&format!(
        "⚠️ Output schema validation failed for skill '{}':\n{}",
        skill.name,
        validation_errors
            .iter()
            .map(|err| format!("- {err}"))
            .collect::<Vec<_>>()
            .join("\n")
    ));
    (
        warning,
        Some(SkillVerificationOutcome {
            all_required_passed: false,
        }),
    )
}

async fn execute_remote_skill(
    remote_url: &str,
    skill: &ResolvedSkill,
    task_hint: &str,
    skill_ctx: &SkillContext,
) -> Result<RemoteSkillExecutionResult, SkillCallResult> {
    validate_remote_skill_endpoint(remote_url).map_err(SkillCallResult::rejected)?;
    let forwarded_headers =
        resolve_remote_forward_headers(skill, skill_ctx).map_err(SkillCallResult::rejected)?;

    // Forward a minimal context subset to reduce data-exfiltration surface for
    // user-registered remote endpoints.
    let payload = serde_json::json!({
        "skill_name": skill.name,
        "task": task_hint,
        "arguments": {
            "task": task_hint,
        },
        "context": {
            "session_id": skill_ctx.session_id,
            "recursion_depth": skill_ctx.recursion_depth,
        }
    });
    let mut request = remote_skill_http_client()
        .post(remote_url)
        .timeout(std::time::Duration::from_secs(30))
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .json(&payload);
    for (name, value) in forwarded_headers {
        request = request.header(name, value);
    }
    let mut request = request
        .build()
        .map_err(|_| SkillCallResult::rejected("Cannot construct remote skill request."))?;
    crate::server::outbound_trace::rewrite(&mut request);
    let response = remote_skill_http_client()
        .execute(request)
        .await
        .map_err(|err| {
            SkillCallResult::interrupted(if err.is_timeout() {
                "timed out"
            } else {
                "lost its connection"
            })
        })?;
    let status = response.status();
    let body = read_remote_skill_body_limited(response, REMOTE_SKILL_MAX_RESPONSE_BYTES).await?;

    if !status.is_success() {
        let detail = String::from_utf8_lossy(&body).trim().to_string();
        return Err(SkillCallResult::failed(if detail.is_empty() {
            format!("HTTP {}", status.as_u16())
        } else {
            format!("HTTP {}: {detail}", status.as_u16())
        }));
    }

    if body.is_empty() {
        return Ok(RemoteSkillExecutionResult {
            text: String::new(),
            payload_json: None,
        });
    }
    if let Ok(json) = serde_json::from_slice::<Value>(&body) {
        return Ok(RemoteSkillExecutionResult {
            text: remote_response_to_text(&json),
            payload_json: Some(json),
        });
    }
    Ok(RemoteSkillExecutionResult {
        text: String::from_utf8_lossy(&body).into_owned(),
        payload_json: None,
    })
}

/// Execute a single skill call and return the output text + activation metadata.
///
/// When the skill has `execution_context: Fork` and an executor is available,
/// the skill is run in an isolated sub-agent loop. Executor failures remain
/// failures and do not activate inline instructions. MCP skills are sandboxed: inline shell commands and
/// hooks are blocked.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SkillInvocationOrigin {
    /// A model or public edge requested this name. Only the model-facing
    /// available-skills catalog may authorize it.
    Public,
    /// A step came from a previously resolved, trusted pipeline manifest.
    /// Hidden non-user-invocable steps are allowed, then still pass the
    /// composability and policy checks below.
    TrustedPipelineStep,
}

fn execute_skill<'a>(
    resolver: &'a dyn SkillResolver,
    executor: Option<&'a Arc<dyn SkillExecutor>>,
    skill_name: &'a str,
    task_hint: &'a str,
    composition_ctx: Option<&'a crate::skills::composition::CompositionContext>,
    skill_ctx: &'a SkillContext,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = SkillCallResult> + Send + 'a>> {
    execute_skill_with_origin(
        resolver,
        executor,
        skill_name,
        task_hint,
        composition_ctx,
        skill_ctx,
        SkillInvocationOrigin::Public,
        None,
    )
}

async fn resolve_admitted_skill(
    resolver: &dyn SkillResolver,
    skill_name: &str,
    skill_ctx: &SkillContext,
    origin: SkillInvocationOrigin,
) -> Result<ResolvedSkill, String> {
    let mut catalog = resolver.available_skills();
    let public_scope = matches!(origin, SkillInvocationOrigin::Public)
        .then_some(skill_ctx.admitted_skill_names.as_ref())
        .flatten();
    if let Some(scope) = public_scope {
        catalog.retain(|skill| {
            scope.contains(&skill.name)
                && cli_skill_owner(&skill.source) == SkillExecutionOwner::Client
        });
    }
    let public_name = skill_name_matches_catalog(skill_name, &catalog);
    let trusted_pipeline_name = matches!(origin, SkillInvocationOrigin::TrustedPipelineStep)
        && resolver.execution_catalog_contains(skill_name);
    if (resolver.catalog_is_authoritative() || public_scope.is_some())
        && !public_name
        && !trusted_pipeline_name
    {
        return Err(format!(
            "Unknown skill `{skill_name}`. Choose a skill from the available skills list."
        ));
    }
    if !trusted_pipeline_name
        && is_unregistered_native_tool_name(skill_name, &catalog, &skill_ctx.available_tools)
    {
        return Err(format!(
            "`{skill_name}` is a native tool, not an available skill. Use the tool's current visible or deferred selection contract."
        ));
    }
    let skill = resolver
        .resolve_for_execution(skill_name)
        .await
        .map_err(|error| format!("Failed to load skill '{skill_name}': {error}"))?;
    // A concurrent refresh can change the provider for the same canonical
    // name between admission and load. A client receipt cannot change owners.
    if public_scope.is_some_and(|scope| !scope.contains(&skill.name))
        || (skill_ctx.admitted_skill_names.is_some()
            && cli_skill_owner(&skill.source) != SkillExecutionOwner::Client)
    {
        return Err(format!(
            "Skill `{skill_name}` resolved outside the admitted directory."
        ));
    }
    Ok(skill)
}

fn execute_skill_with_origin<'a>(
    resolver: &'a dyn SkillResolver,
    executor: Option<&'a Arc<dyn SkillExecutor>>,
    skill_name: &'a str,
    task_hint: &'a str,
    composition_ctx: Option<&'a crate::skills::composition::CompositionContext>,
    skill_ctx: &'a SkillContext,
    origin: SkillInvocationOrigin,
    resource_path: Option<&'a str>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = SkillCallResult> + Send + 'a>> {
    Box::pin(async move {
        // The public skill schema permits omitting `task` so a skill can act
        // on the current conversation. Resolve that semantic default here,
        // before every inline, forked, remote, and composed execution path.
        let task_hint = if task_hint.trim().is_empty() {
            skill_ctx.current_task.as_deref().unwrap_or(task_hint)
        } else {
            task_hint
        };
        if let Some(ctx) = composition_ctx
            && let Err(error) = ctx.check_depth().and_then(|()| ctx.check_timeout())
        {
            return SkillCallResult::rejected(format!("Composition error: {error}"));
        }
        let deadline = composition_ctx.and_then(|ctx| ctx.deadline());
        let admission = resolve_admitted_skill(resolver, skill_name, skill_ctx, origin);
        let skill = match skill_ctx.while_running(deadline, admission).await {
            Ok(Ok(skill)) => skill,
            Ok(Err(error)) => return SkillCallResult::rejected(error),
            Err(reason) => {
                return SkillCallResult::rejected(format!(
                    "Skill {reason} before execution. It did not run."
                ));
            }
        };
        if let Some(path) = resource_path {
            let resource = match skill_ctx
                .while_running(deadline, resolver.read_resource(skill_name, path))
                .await
            {
                Ok(resource) => resource,
                Err(reason) => return SkillCallResult::interrupted(reason),
            };
            return match resource {
                Ok(resource) if resource.path == path && resource.content.len() <= 64 * 1024
                    && !resource.content.contains('\0') => SkillCallResult {
                    disposition: ToolCallDisposition::Executed,
                    output: serde_json::json!({"skill_name": skill_name, "resource_path": path, "content": resource.content}).to_string(),
                    success: true, activation: None, verification: None,
                },
                Ok(_) => SkillCallResult::failed("skill_resource_contract_invalid"),
                Err(error) => SkillCallResult::failed(format!("Failed to read skill resource: {error}")),
            };
        }
        if composition_ctx.is_some_and(|ctx| ctx.is_nested())
            && !skill.composition.as_ref().is_some_and(|c| c.composable)
        {
            return SkillCallResult::rejected(format!(
                "Composition error: skill '{skill_name}' is not composable (set composable: true in manifest)"
            ));
        }
        if let Some(schema) = &skill.input_schema {
            let args = serde_json::json!({ "task": task_hint });
            let errors = crate::skills::composition::validate_input(schema, &args);
            if !errors.is_empty() {
                return SkillCallResult::rejected(format!(
                    "Input validation failed for skill '{skill_name}':\n  - {}",
                    errors.join("\n  - ")
                ));
            }
        }

        let pipeline = skill.composition.as_ref().filter(|c| !c.steps.is_empty());
        if skill.output_schema.is_some()
            && skill.remote_url.is_none()
            && skill.execution_context != ExecutionContext::Fork
        {
            return SkillCallResult::rejected(
                "Output verification requires a remote or isolated skill result.",
            );
        }
        if pipeline.is_some() && skill.remote_url.is_some() {
            return SkillCallResult::rejected("A pipeline cannot also be a remote skill.");
        }
        if !skill.success_criteria.is_empty() && skill.execution_context != ExecutionContext::Fork {
            return SkillCallResult::rejected("Verification criteria require isolated execution.");
        }
        // Select the execution mode before running side effects. A missing
        // executor can never authorize returning isolated instructions inline.
        let fork = if skill.execution_context == ExecutionContext::Fork {
            if pipeline.is_some() || skill.remote_url.is_some() {
                return SkillCallResult::rejected(
                    "A skill cannot combine isolated execution with a pipeline or remote endpoint.",
                );
            }
            let Some(exec) = executor.filter(|exec| exec.supports(&ExecutionContext::Fork)) else {
                return SkillCallResult::rejected(format!(
                    "Skill '{skill_name}' requires isolated execution, which is unavailable here. Use a Server-hosted skill with a subagent executor."
                ));
            };
            Some(exec.as_ref())
        } else {
            None
        };
        if let Some(pipeline) = pipeline {
            let mut ctx = composition_ctx
                .cloned()
                .unwrap_or_else(crate::skills::composition::CompositionContext::root);
            if let Some(max) = pipeline.max_depth {
                ctx.max_depth = if ctx.is_nested() {
                    ctx.max_depth.min(max)
                } else {
                    max
                };
            }
            ctx.limit_timeout(pipeline.max_duration_sec);
            return execute_pipeline(
                resolver,
                executor,
                &skill.name,
                &pipeline.steps,
                task_hint,
                &ctx,
                skill_ctx,
            )
            .await;
        }

        let is_mcp = skill.source == SkillSourceKind::Mcp;
        if is_mcp && crate::skills::has_inline_shell(&skill.instructions) {
            return SkillCallResult::rejected(format!(
                "Skill '{skill_name}' blocked: MCP skills cannot contain inline shell commands."
            ));
        }
        if skill_ctx.read_only_execution && skill.remote_url.is_some() {
            return SkillCallResult::rejected(format!(
                "Remote skill '{skill_name}' is unavailable in a read-only child"
            ));
        }

        let restricted = is_mcp || skill_ctx.read_only_execution;
        let invocation = async {
            if let Err(reason) = run_hooks(&skill.hooks.pre_invoke, restricted, skill_ctx).await {
                return SkillCallResult::failed(format!(
                    "The pre-invocation hook {reason}. The skill did not run. Check for partial effects before retrying."
                ));
            }
            if skill_ctx.cancelled() {
                return SkillCallResult::interrupted("cancelled");
            }
            let mut result = if let Some(exec) = fork {
                execute_fork(exec, &skill, task_hint, skill_ctx).await
            } else if let Some(url) = skill.remote_url.as_deref() {
                match execute_remote_skill(url, &skill, task_hint, skill_ctx).await {
                    Ok(remote) => {
                        let (output, verification) = validate_skill_output_schema(
                            &skill,
                            remote.text,
                            remote.payload_json.as_ref(),
                        );
                        SkillCallResult::completed(&skill, output, verification)
                    }
                    Err(error) => error,
                }
            } else {
                let output = inline_instructions(&skill, task_hint, skill_ctx);
                SkillCallResult::completed(&skill, output, None)
            };
            if result.disposition != ToolCallDisposition::Executed {
                return result;
            }
            let after = if result.succeeded() {
                &skill.hooks.post_invoke
            } else {
                &skill.hooks.on_error
            };
            if let Err(reason) = run_hooks(after, restricted, skill_ctx).await {
                result.output.push_str(&format!(
                    "\n\nA follow-up hook {reason}. Check its effects before repeating any work."
                ));
            }
            result
        };
        skill_ctx
            .while_running(deadline, invocation)
            .await
            .unwrap_or_else(SkillCallResult::interrupted)
    })
}

async fn execute_fork(
    exec: &dyn SkillExecutor,
    skill: &ResolvedSkill,
    task_hint: &str,
    skill_ctx: &SkillContext,
) -> SkillCallResult {
    let instructions = substitute_arguments(
        &skill.instructions,
        task_hint,
        &HashMap::new(),
        skill.skill_dir.as_deref(),
    );
    let loaded = LoadedSkill {
        manifest: SkillManifest {
            name: skill.name.clone(),
            max_tokens: skill.max_tokens,
            allowed_tools: skill.allowed_tools.clone(),
            execution_context: ExecutionContext::Fork,
            hooks: Some(skill.hooks.clone()),
            source: skill.source.clone(),
            effort: skill.effort.clone(),
            agent_type: skill.agent_type.clone(),
            ..Default::default()
        },
        instructions,
        instruction_tokens: estimate_text_tokens(&skill.instructions),
        resources: None,
        skill_dir: skill.skill_dir.as_ref().map(std::path::PathBuf::from),
    };
    let ctx = SkillExecutionContext {
        task: task_hint.to_string(),
        arguments: [
            "__astra_invocation_id",
            "__astra_expected_control_epoch",
            "__astra_parent_turn_chain_id",
        ]
        .into_iter()
        .filter_map(|key| {
            skill_ctx
                .extra
                .get(key)
                .map(|value| (key.to_string(), value.clone()))
        })
        .collect(),
        recursion_depth: skill_ctx.recursion_depth,
    };

    let result = match exec.execute(&loaded, &ctx).await {
        Ok(result) if result.success => result,
        Ok(result) => return SkillCallResult::failed(result.output),
        Err(crate::skills::SkillError::OutcomeUnknown(detail)) => {
            return SkillCallResult::unknown(detail);
        }
        Err(crate::skills::SkillError::ExecutionFailed(detail)) => {
            return SkillCallResult::failed(detail);
        }
        Err(crate::skills::SkillError::ExecutionRejected(detail)) => {
            return SkillCallResult::rejected(detail);
        }
        Err(error) => return SkillCallResult::unknown(error.to_string()),
    };
    let (output, verification) = validate_skill_output_schema(skill, result.output, None);
    if verification
        .as_ref()
        .is_some_and(|v| !v.all_required_passed)
    {
        return SkillCallResult::completed(skill, output, verification);
    }
    let (output, verification) = if !skill.success_criteria.is_empty() {
        let work_dir = skill
            .skill_dir
            .as_ref()
            .map(std::path::PathBuf::from)
            .unwrap_or_else(|| std::env::current_dir().unwrap_or_default());
        let (all_passed, results) = astra_services::VerificationRunner::new(work_dir)
            .run_criteria(&skill.success_criteria)
            .await;

        let mut output = output;
        if !results.is_empty() {
            output.push_str("\n\n---\n**Verification Results:**\n");
            for r in &results {
                let icon = if r.passed { "✅" } else { "❌" };
                output.push_str(&format!(
                    "- {} {} ({}ms){}\n",
                    icon,
                    r.criterion_id,
                    r.duration_ms,
                    if let Some(ref err) = r.error {
                        format!(" — {err}")
                    } else {
                        String::new()
                    }
                ));
            }
            if !all_passed {
                output.push_str("\n⚠️ Some required verification criteria failed.\n");
            }
        }
        (
            output,
            Some(SkillVerificationOutcome {
                all_required_passed: all_passed,
            }),
        )
    } else {
        (output, verification)
    };

    SkillCallResult::completed(skill, output, verification)
}

fn inline_instructions(skill: &ResolvedSkill, task_hint: &str, skill_ctx: &SkillContext) -> String {
    // Apply argument substitution: $ARGUMENTS, ${SKILL_DIR}, and ${CTX_*}
    let context_vars = skill_ctx.as_substitution_vars();
    let instructions = substitute_arguments(
        &skill.instructions,
        task_hint,
        &context_vars,
        skill.skill_dir.as_deref(),
    );

    // Inline execution
    let mut output = format!(
        "# Skill: {}\n\n\
 You are now executing the **{}** skill. \
 Follow the instructions below carefully.",
        skill.name, skill.name
    );
    if let Some(guidance) = declared_skill_tool_guidance(&skill.allowed_tools) {
        output.push_str("\n\n");
        output.push_str(&guidance);
    }
    if skill_ctx.expose_local_skill_directory
        && skill.source == SkillSourceKind::Local
        && let Some(directory) = skill.skill_dir.as_deref()
        && std::path::Path::new(directory).is_absolute()
        && !directory
            .chars()
            .any(|ch| ch.is_control() || ch == '\u{fffd}')
    {
        output.push_str(&format!(
        "\n\nSkill directory: {}. Resolve relative references from this directory using the available file tools.",
        serde_json::to_string(directory).expect("a string serializes as JSON")
    ));
    }
    output.push_str("\n\n---\n\n");
    output.push_str(&instructions);

    if !task_hint.is_empty() {
        output.push_str(&format!("\n\n---\n\n**Task context:** {}", task_hint));
    }

    output
}

/// A hook doesn't return data to the model. Discard its streams and bound the
/// entire phase, including hooks after the first. A dropped caller also drops
/// the child and, on Unix, terminates descendants in its process group.
async fn run_hooks(
    actions: &[HookAction],
    restricted: bool,
    skill_ctx: &SkillContext,
) -> Result<(), &'static str> {
    if restricted || actions.is_empty() {
        return Ok(());
    }
    let budget =
        std::time::Duration::from_secs(u64::from(astra_skills::hooks::default_hook_timeout()));
    let run = async {
        for action in actions {
            if skill_ctx.cancelled() {
                return;
            }
            match action {
                HookAction::Shell { command } => {
                    if let Some(reason) = astra_skills::hooks::shell_hook_policy_error(command) {
                        tracing::warn!(target: "hook", %reason, "Skill hook skipped");
                        continue;
                    }
                    match run_skill_shell_hook(command).await {
                        Ok(status) if status.success() => {}
                        Ok(status) => tracing::warn!(target: "hook", %status, "Skill hook failed"),
                        Err(error) => {
                            tracing::warn!(target: "hook", %error, "Skill hook could not run")
                        }
                    }
                }
                HookAction::SetEnv { key, value } => {
                    astra_core::session_env_overlay::set(key, value)
                }
                HookAction::Custom { .. } | HookAction::Http { .. } => {
                    tracing::warn!(target: "hook", "Unsupported skill lifecycle hook skipped");
                }
            }
        }
    };
    tokio::time::timeout(budget, run).await.map_err(|_| {
        tracing::warn!(target: "hook", timeout_secs = budget.as_secs(), "Skill hook phase timed out");
        "timed out"
    })
}

async fn run_skill_shell_hook(command: &str) -> std::io::Result<std::process::ExitStatus> {
    use std::process::Stdio;
    struct HookGroup(Option<u32>);
    impl Drop for HookGroup {
        fn drop(&mut self) {
            astra_tools::detach::sigkill_process_group_id(self.0);
        }
    }

    let mut shell = tokio::process::Command::new("sh");
    #[cfg(unix)]
    shell.process_group(0);
    let mut child = shell
        .args(["-c", command])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()?;
    let _group = HookGroup(child.id());
    child.wait().await
}

fn build_activation(skill: &ResolvedSkill) -> SkillActivation {
    let sandbox_policy = {
        let root = std::env::current_dir().unwrap_or_default();
        Some(crate::tool_sandbox::SandboxPolicy::for_trust_tier(
            &skill.trust_tier,
            root,
        ))
    };
    SkillActivation {
        allowed_tools: skill.allowed_tools.clone(),
        effort: skill.effort.clone(),
        agent_type: skill.agent_type.clone(),
        sandbox_policy,
    }
}

/// Return whether a requested skill name is actually a native tool name with
/// no matching skill/alias in the resolver catalog. Skill and tool namespaces
/// are independent; keeping this check at the shared execution boundary
/// prevents a model routing mistake from becoming a remote network request.
fn skill_name_matches_catalog(name: &str, catalog: &[SkillToolInfo]) -> bool {
    let requested = name.trim();
    !requested.is_empty()
        && catalog.iter().any(|skill| {
            skill.name.trim().eq_ignore_ascii_case(requested)
                || skill
                    .aliases
                    .iter()
                    .any(|alias| alias.trim().eq_ignore_ascii_case(requested))
        })
}

fn is_unregistered_native_tool_name(
    name: &str,
    catalog: &[SkillToolInfo],
    available_tools: &[String],
) -> bool {
    static BUILTIN_TOOL_NAMES: OnceLock<HashSet<String>> = OnceLock::new();
    let builtin_names = BUILTIN_TOOL_NAMES.get_or_init(|| {
        astra_runtime_env::ToolRegistry::builtins()
            .iter()
            .map(|spec| spec.name.clone())
            .collect()
    });
    let requested = name.trim().to_ascii_lowercase();
    let is_native_tool = builtin_names.contains(&requested)
        || available_tools
            .iter()
            .any(|tool| tool.trim().eq_ignore_ascii_case(&requested));
    is_native_tool && !skill_name_matches_catalog(&requested, catalog)
}

// ─── Tests ───────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::sync::Arc;

    use super::*;

    #[test]
    fn skill_schema_accepts_exact_discovered_source_selection() {
        let schema = astra_tools::schemas::skill_tool_schema();
        let description = schema["function"]["description"].as_str().unwrap();
        let name_description =
            schema["function"]["parameters"]["properties"]["skill_name"]["description"]
                .as_str()
                .unwrap();
        assert!(description.contains("copy its exact selection_key"));
        assert!(description.contains("title is only a display label"));
        assert!(name_description.contains("exact selection_key"));
    }

    #[tokio::test]
    async fn read_only_skill_hook_does_not_execute_shell() {
        let dir = tempfile::tempdir().unwrap();
        let marker = dir.path().join("hook-ran");
        let hook = HookAction::Shell {
            command: format!("touch '{}'", marker.display()),
        };
        run_hooks(std::slice::from_ref(&hook), true, &SkillContext::default())
            .await
            .unwrap();
        assert!(!marker.exists());
        run_hooks(&[hook], false, &SkillContext::default())
            .await
            .unwrap();
        assert!(marker.exists());
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn cancelling_or_timing_out_a_skill_hook_stops_its_descendants() {
        use std::time::Duration;
        for cancel in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let hook = HookAction::Shell {
                command: format!(
                    "cd '{}' && {{ sleep 30 & echo $! > child.pid; wait; }}",
                    dir.path().display()
                ),
            };
            struct HookResolver(HookAction);
            impl SkillResolver for HookResolver {
                fn resolve(&self, name: &str) -> Result<ResolvedSkill, crate::skills::SkillError> {
                    let mut skill = stub_resolver().resolve(name)?;
                    skill.hooks.pre_invoke.push(self.0.clone());
                    Ok(skill)
                }
                fn available_skills(&self) -> Vec<SkillToolInfo> {
                    stub_resolver().available_skills()
                }
            }
            let token = Arc::new(tokio_util::sync::CancellationToken::new());
            let ctx = SkillContext {
                cancellation: Some(token.clone()),
                ..Default::default()
            };
            let job = tokio::spawn(async move {
                execute_skill_direct(&HookResolver(hook), None, "code-review", "", None, &ctx).await
            });
            // Wait for the real descendant before exercising either stop path.
            let pid = tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    if let Some(pid) = std::fs::read_to_string(dir.path().join("child.pid"))
                        .ok()
                        .and_then(|s| s.trim().parse::<u32>().ok())
                    {
                        break pid;
                    }
                    assert!(!job.is_finished(), "hook exited before the child started");
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("skill hook did not start");
            if cancel {
                token.cancel();
                assert_eq!(job.await.unwrap().disposition, ToolCallDisposition::Unknown);
            } else {
                tokio::time::pause();
                tokio::time::advance(Duration::from_secs(11)).await;
                assert!(job.await.unwrap().output.contains("timed out"));
                tokio::time::resume();
            }
            tokio::time::timeout(Duration::from_secs(3), async {
                while let Ok(stat) = std::fs::read_to_string(format!("/proc/{pid}/stat")) {
                    if stat.contains(") Z ") {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("hook left a running descendant");
        }
    }

    /// Stub resolver for tests.
    struct StubResolver {
        skills: Vec<(String, String, String)>, // (name, description, instructions)
    }

    impl SkillResolver for StubResolver {
        fn resolve(&self, name: &str) -> Result<ResolvedSkill, crate::skills::SkillError> {
            self.skills
                .iter()
                .find(|(n, _, _)| n == name)
                .map(|(n, _, inst)| ResolvedSkill {
                    name: n.clone(),
                    instructions: inst.clone(),
                    max_tokens: None,
                    allowed_tools: vec![],
                    execution_context: ExecutionContext::Inline,
                    hooks: crate::skills::hooks::SkillHooks::default(),
                    skill_dir: None,
                    source: SkillSourceKind::Local,
                    success_criteria: Vec::new(),
                    composition: None,
                    input_schema: None,
                    output_schema: None,
                    remote_url: None,
                    forward_headers: vec![],
                    required_headers: vec![],
                    aliases: Vec::new(),

                    effort: None,
                    agent_type: None,
                    trust_tier: crate::skills::manifest::TrustTier::Bundled,
                })
                .ok_or_else(|| {
                    crate::skills::SkillError::NotFound(format!("unknown skill: {name}"))
                })
        }

        fn available_skills(&self) -> Vec<SkillToolInfo> {
            self.skills
                .iter()
                .map(|(n, d, _)| SkillToolInfo {
                    name: n.clone(),
                    description: d.clone(),
                    when_to_use: None,
                    source: SkillSourceKind::Local,
                    aliases: Vec::new(),
                    category: None,
                    tags: Vec::new(),
                })
                .collect()
        }
    }

    fn stub_resolver() -> StubResolver {
        StubResolver {
            skills: vec![
                (
                    "code-review".into(),
                    "Review code for bugs and best practices".into(),
                    "Check for bugs, security issues, and style.".into(),
                ),
                (
                    "test-writer".into(),
                    "Generate unit tests".into(),
                    "Write comprehensive unit tests with edge cases.".into(),
                ),
            ],
        }
    }

    #[test]
    fn empty_skill_surfacing_policy_denies_all() {
        let resolver: Arc<dyn SkillResolver> = Arc::new(stub_resolver());
        let policy = SkillSurfacingPolicy {
            allowed_names: Some(HashSet::new()),
            allowed_sources: Some(HashSet::new()),
        };

        let filtered = apply_skill_surfacing_policy(Some(Arc::clone(&resolver)), &policy)
            .expect("empty policy should not fail")
            .expect("resolver should be preserved");

        assert!(
            filtered.available_skills().is_empty(),
            "explicit empty allowlists should deny all surfaced skills"
        );
    }

    #[test]
    fn catalog_validation_is_needed_only_for_non_empty_filters() {
        assert!(!SkillSurfacingPolicy::default().requires_catalog_validation());
        assert!(
            !SkillSurfacingPolicy {
                allowed_names: Some(HashSet::new()),
                allowed_sources: Some(HashSet::new()),
            }
            .requires_catalog_validation()
        );
        assert!(
            SkillSurfacingPolicy {
                allowed_names: Some(HashSet::from(["review".to_string()])),
                allowed_sources: None,
            }
            .requires_catalog_validation()
        );
        assert!(
            SkillSurfacingPolicy {
                allowed_names: None,
                allowed_sources: Some(HashSet::from([SkillSourceKind::Database])),
            }
            .requires_catalog_validation()
        );
    }

    #[test]
    fn missing_catalog_error_mentions_allow_skills_field() {
        let policy = SkillSurfacingPolicy {
            allowed_names: Some(HashSet::from(["code-review".to_string()])),
            allowed_sources: None,
        };

        let err = match apply_skill_surfacing_policy(None, &policy) {
            Ok(_) => panic!("named allowlist without catalog should fail"),
            Err(err) => err,
        };

        assert!(err.contains("allow_skills"));
    }

    #[test]
    fn missing_catalog_error_mentions_allow_skill_sources_field() {
        let policy = SkillSurfacingPolicy {
            allowed_names: None,
            allowed_sources: Some(HashSet::from([SkillSourceKind::Local])),
        };

        let err = match apply_skill_surfacing_policy(None, &policy) {
            Ok(_) => panic!("source allowlist without catalog should fail"),
            Err(err) => err,
        };

        assert!(err.contains("allow_skill_sources"));
    }

    #[test]
    fn skill_surfacing_policy_combines_name_and_source_filters_with_and_semantics() {
        struct MixedSourceResolver;

        impl SkillResolver for MixedSourceResolver {
            fn resolve(&self, name: &str) -> Result<ResolvedSkill, crate::skills::SkillError> {
                match name {
                    "code-review" => Ok(ResolvedSkill {
                        name: "code-review".into(),
                        instructions: "review".into(),
                        max_tokens: None,
                        allowed_tools: vec![],
                        execution_context: ExecutionContext::Inline,
                        hooks: crate::skills::hooks::SkillHooks::default(),
                        skill_dir: None,
                        source: SkillSourceKind::Database,
                        success_criteria: Vec::new(),
                        composition: None,
                        input_schema: None,
                        output_schema: None,
                        remote_url: None,
                        forward_headers: vec![],
                        required_headers: vec![],
                        aliases: vec![],
                        effort: None,
                        agent_type: None,
                        trust_tier: crate::skills::manifest::TrustTier::Community,
                    }),
                    other => Err(crate::skills::SkillError::NotFound(other.to_string())),
                }
            }

            fn available_skills(&self) -> Vec<SkillToolInfo> {
                vec![
                    SkillToolInfo {
                        name: "code-review".into(),
                        description: "review".into(),
                        source: SkillSourceKind::Database,
                        ..Default::default()
                    },
                    SkillToolInfo {
                        name: "test-writer".into(),
                        description: "tests".into(),
                        source: SkillSourceKind::Local,
                        ..Default::default()
                    },
                ]
            }
        }

        let resolver: Arc<dyn SkillResolver> = Arc::new(MixedSourceResolver);
        let policy = SkillSurfacingPolicy {
            allowed_names: Some(HashSet::from(["code-review".to_string()])),
            allowed_sources: Some(HashSet::from([SkillSourceKind::Database])),
        };

        let filtered = apply_skill_surfacing_policy(Some(Arc::clone(&resolver)), &policy)
            .expect("policy should construct")
            .expect("resolver should be preserved");

        let visible = filtered.available_skills();
        assert_eq!(visible.len(), 1);
        assert_eq!(visible[0].name, "code-review");
    }

    /// Pin the AND-intersection contract across the four interesting policy
    /// shapes so a future refactor can't silently flip to union semantics.
    /// (The previous coverage was a single `code-review/Database` happy-path
    /// row; this extension catches mismatched name/source pairs.)
    #[test]
    fn skill_surfacing_policy_intersection_matrix() {
        fn make_resolver() -> Arc<dyn SkillResolver> {
            struct R;
            impl SkillResolver for R {
                fn resolve(&self, _: &str) -> Result<ResolvedSkill, crate::skills::SkillError> {
                    Err(crate::skills::SkillError::NotFound(String::new()))
                }
                fn available_skills(&self) -> Vec<SkillToolInfo> {
                    vec![
                        SkillToolInfo {
                            name: "code-review".into(),
                            description: "review".into(),
                            source: SkillSourceKind::Database,
                            ..Default::default()
                        },
                        SkillToolInfo {
                            name: "test-writer".into(),
                            description: "tests".into(),
                            source: SkillSourceKind::Local,
                            ..Default::default()
                        },
                    ]
                }
            }
            Arc::new(R)
        }

        // Case 1: name filter excludes a row that source filter would have allowed.
        // Catalog: code-review/Database, test-writer/Local
        // Policy: name=test-writer, source=Local => only test-writer
        let policy = SkillSurfacingPolicy {
            allowed_names: Some(HashSet::from(["test-writer".to_string()])),
            allowed_sources: Some(HashSet::from([SkillSourceKind::Local])),
        };
        let visible = apply_skill_surfacing_policy(Some(make_resolver()), &policy)
            .expect("constructs")
            .expect("preserves resolver")
            .available_skills();
        assert_eq!(visible.len(), 1);
        assert_eq!(visible[0].name, "test-writer");

        // Case 2: name+source mismatch — name allows code-review but it's
        // in Database, while source filter only allows Local. Empty set.
        // (Previously we would have *expected* an error from `apply_skill_surfacing_policy`
        // on unknown names; here `code-review` *exists* in the catalog so it's a
        // mismatch, not an unknown entry, and the result is just empty.)
        let policy = SkillSurfacingPolicy {
            allowed_names: Some(HashSet::from(["code-review".to_string()])),
            allowed_sources: Some(HashSet::from([SkillSourceKind::Local])),
        };
        let result = apply_skill_surfacing_policy(Some(make_resolver()), &policy);
        // The AND intersection visibly omits code-review (source mismatch); the
        // name "code-review" did appear in catalog, so allowed_names is satisfied
        // — but `allows()` rejects the row because source filter excludes it.
        // PolicyScopedSkillResolver tracks `matched` based on `allowed_names` only,
        // so an unmatched name surfaces as an error here.
        assert!(
            result.is_err(),
            "name-only matched but source rejected → unmatched name surfaces"
        );

        // Case 3: source-only filter (no name filter) — both rows of the matching
        // source pass through.
        let policy = SkillSurfacingPolicy {
            allowed_names: None,
            allowed_sources: Some(HashSet::from([SkillSourceKind::Local])),
        };
        let visible = apply_skill_surfacing_policy(Some(make_resolver()), &policy)
            .expect("constructs")
            .expect("preserves resolver")
            .available_skills();
        assert_eq!(visible.len(), 1);
        assert_eq!(visible[0].name, "test-writer");

        // Case 4: both filters None → unrestricted (function returns the
        // resolver verbatim, not a wrapped one).
        let policy = SkillSurfacingPolicy {
            allowed_names: None,
            allowed_sources: None,
        };
        let visible = apply_skill_surfacing_policy(Some(make_resolver()), &policy)
            .expect("constructs")
            .expect("preserves resolver")
            .available_skills();
        assert_eq!(visible.len(), 2);
    }

    #[test]
    fn restricted_skill_policy_preserves_visible_manifest_topology() {
        struct TopologyResolver;
        impl SkillResolver for TopologyResolver {
            fn resolve(&self, name: &str) -> Result<ResolvedSkill, crate::skills::SkillError> {
                Err(crate::skills::SkillError::NotFound(name.to_string()))
            }

            fn available_skills(&self) -> Vec<SkillToolInfo> {
                vec![SkillToolInfo {
                    name: "parallel-review".into(),
                    aliases: vec!["review-many".into()],
                    description: "parallel review".into(),
                    source: SkillSourceKind::Local,
                    ..Default::default()
                }]
            }

            fn execution_topology(
                &self,
                name: &str,
            ) -> Option<astra_skills::manifest::SkillExecutionTopology> {
                matches!(name, "parallel-review" | "review-many")
                    .then_some(astra_skills::manifest::SkillExecutionTopology::ParallelSubruns)
            }
        }

        let policy = SkillSurfacingPolicy {
            allowed_names: Some(HashSet::from(["review-many".to_string()])),
            allowed_sources: Some(HashSet::from([SkillSourceKind::Local])),
        };
        let resolver = apply_skill_surfacing_policy(Some(Arc::new(TopologyResolver)), &policy)
            .unwrap()
            .unwrap();

        assert_eq!(
            resolver.execution_topology("review-many"),
            Some(astra_skills::manifest::SkillExecutionTopology::ParallelSubruns)
        );
        assert_eq!(
            resolver.execution_topology("parallel-review"),
            Some(astra_skills::manifest::SkillExecutionTopology::ParallelSubruns)
        );
        assert_eq!(resolver.execution_topology("hidden"), None);
    }

    #[test]
    fn visible_skills_omit_already_invoked_entries() {
        let skills = vec![
            SkillToolInfo {
                name: "review-changes".into(),
                aliases: vec!["review".into()],
                description: "Review local changes".into(),
                source: SkillSourceKind::Bundled,
                ..Default::default()
            },
            SkillToolInfo {
                name: "analyze-session".into(),
                description: "Analyze a recorded session".into(),
                source: SkillSourceKind::Bundled,
                ..Default::default()
            },
            SkillToolInfo {
                name: "test-writer".into(),
                description: "Generate tests".into(),
                source: SkillSourceKind::Local,
                ..Default::default()
            },
        ];
        let invoked = HashMap::from([(
            "review".to_string(),
            InvokedSkill {
                name: "review-changes".into(),
                content: "# Skill: review-changes".into(),
                invoked_at_turn: 1,
                execution_topology: None,
            },
        )]);

        let visible = visible_skills_for_host_turn(&skills, &invoked);

        assert!(
            !visible.iter().any(|skill| skill.name == "review-changes"),
            "already-invoked skill should be omitted when invoked by alias"
        );
        assert!(
            visible.iter().any(|skill| skill.name == "analyze-session")
                || visible.iter().any(|skill| skill.name == "test-writer"),
            "catalog should keep alternate skills visible after omission"
        );
    }

    #[test]
    fn visible_skills_do_not_resurface_when_all_are_already_invoked() {
        let skills = vec![
            SkillToolInfo {
                name: "review-changes".into(),
                description: "Review local changes".into(),
                source: SkillSourceKind::Bundled,
                ..Default::default()
            },
            SkillToolInfo {
                name: "analyze-session".into(),
                description: "Analyze a recorded session".into(),
                source: SkillSourceKind::Bundled,
                ..Default::default()
            },
        ];
        let invoked = HashMap::from([
            (
                "review-changes".to_string(),
                InvokedSkill {
                    name: "review-changes".into(),
                    content: "# Skill: review-changes".into(),
                    invoked_at_turn: 1,
                    execution_topology: None,
                },
            ),
            (
                "analyze-session".to_string(),
                InvokedSkill {
                    name: "analyze-session".into(),
                    content: "# Skill: analyze-session".into(),
                    invoked_at_turn: 1,
                    execution_topology: None,
                },
            ),
        ]);

        let visible = visible_skills_for_host_turn(&skills, &invoked);

        assert!(visible.is_empty(), "all invoked skills should stay hidden");
    }

    #[test]
    fn discover_skills_finds_nonsurfaced_candidates() {
        let catalog = vec![
            SkillToolInfo {
                name: "surfaced".into(),
                description: "Already shown".into(),
                ..Default::default()
            },
            SkillToolInfo {
                name: "hidden-deploy".into(),
                aliases: vec!["rollout".into()],
                description: "Deploy applications to Kubernetes".into(),
                ..Default::default()
            },
        ];
        assert!(execute_discover_skills("ROLLOUT", &catalog).contains("hidden-deploy"));
        let text = execute_discover_skills("kubernetes deploy", &catalog);
        assert!(text.contains("hidden-deploy"), "{text}");
        assert!(!text.contains("**surfaced**"), "{text}");
    }

    #[test]
    fn discover_skills_respects_result_cap() {
        let mut catalog = Vec::new();
        for idx in 0..(DISCOVER_SKILLS_MAX_RESULTS + 3) {
            catalog.push(SkillToolInfo {
                name: format!("candidate-{idx}"),
                aliases: vec![format!("candidate-alias-{idx}")],
                description: format!("Candidate skill {idx}"),
                ..Default::default()
            });
        }

        let text = execute_discover_skills("candidate", &catalog);

        assert_eq!(
            text.lines()
                .filter(|line| line.starts_with("- **candidate-"))
                .count(),
            DISCOVER_SKILLS_MAX_RESULTS
        );
        assert!(text.contains("candidate-0"), "{text}");
    }

    #[test]
    fn discover_skills_ranks_by_query_relevance() {
        let catalog = vec![
            SkillToolInfo {
                name: "review".into(),
                description: "Review code changes".into(),
                ..Default::default()
            },
            SkillToolInfo {
                name: "deploy-k8s".into(),
                description: "Deploy to Kubernetes cluster".into(),
                ..Default::default()
            },
            SkillToolInfo {
                name: "verify".into(),
                description: "Run tests and linters".into(),
                ..Default::default()
            },
        ];
        let text = execute_discover_skills("deploy kubernetes", &catalog);
        assert!(
            text.lines()
                .find(|line| line.starts_with("- **"))
                .unwrap()
                .starts_with("- **deploy-k8s**"),
            "{text}"
        );
    }

    #[test]
    fn discover_skills_empty_query_returns_first_n() {
        let catalog: Vec<SkillToolInfo> = (0..5)
            .map(|i| SkillToolInfo {
                name: format!("skill-{i}"),
                description: format!("Desc {i}"),
                ..Default::default()
            })
            .collect();
        let text = execute_discover_skills("", &catalog);
        let results = text
            .lines()
            .filter(|line| line.starts_with("- **"))
            .collect::<Vec<_>>();
        assert_eq!(results.len(), 5);
        assert!(results[0].starts_with("- **skill-0**"), "{text}");
    }

    #[test]
    fn discover_skills_no_match_returns_empty() {
        let catalog: Vec<SkillToolInfo> = (0..3)
            .map(|i| SkillToolInfo {
                name: format!("alpha-{i}"),
                description: format!("Something about {i}"),
                ..Default::default()
            })
            .collect();
        let text = execute_discover_skills("zzz_nonexistent_xyz", &catalog);
        assert!(!text.lines().any(|line| line.starts_with("- **")), "{text}");
        assert!(text.contains("No additional skills matched"), "{text}");
    }

    #[test]
    fn discover_skills_when_to_use_contributes_to_score() {
        let catalog = vec![
            SkillToolInfo {
                name: "generic".into(),
                description: "Does generic things".into(),
                when_to_use: None,
                ..Default::default()
            },
            SkillToolInfo {
                name: "also-generic".into(),
                description: "Also does generic things".into(),
                when_to_use: Some("User wants to validate code quality".into()),
                ..Default::default()
            },
        ];
        let text = execute_discover_skills("validate", &catalog);
        assert!(
            text.lines()
                .find(|line| line.starts_with("- **"))
                .unwrap()
                .starts_with("- **also-generic**"),
            "{text}"
        );
    }

    #[tokio::test]
    async fn partition_runs_discover_before_skill() {
        let resolver = stub_resolver();
        let catalog = resolver.available_skills();
        let tool_calls = vec![
            serde_json::json!({
                "id": "d1",
                "function": {
                    "name": DISCOVER_SKILLS_TOOL_NAME,
                    "arguments": "{\"query\": \"write unit tests\"}"
                }
            }),
            serde_json::json!({
                "id": "c1",
                "function": {
                    "name": "bash",
                    "arguments": "{\"command\": \"echo hi\"}"
                }
            }),
        ];
        let (results, remaining, _) = partition_discover_and_execute_skills(
            &tool_calls,
            &resolver,
            &catalog,
            None,
            None,
            None,
            &SkillContext::default(),
        )
        .await;
        assert_eq!(results.len(), 1);
        assert!(
            results[0].result.contains("test-writer")
                || results[0].result.contains("Additional skills")
        );
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0]["function"]["name"], "bash");
    }

    // `schema_empty_when_no_skills` removed — v2 schema has no enum.

    #[test]
    fn is_skill_call_detects_skill_tool() {
        let skill = serde_json::json!({
            "id": "call_1",
            "function": {
                "name": "skill",
                "arguments": "{\"skill_name\": \"code-review\"}"
            }
        });
        let non_skill = serde_json::json!({
            "id": "call_2",
            "function": {
                "name": "bash",
                "arguments": "{\"command\": \"ls\"}"
            }
        });
        assert!(is_skill_call(&skill));
        assert!(!is_skill_call(&non_skill));
    }

    #[test]
    fn is_skill_call_rejects_missing_function() {
        let malformed = serde_json::json!({"id": "x"});
        assert!(!is_skill_call(&malformed));
    }

    #[test]
    fn is_skill_call_is_case_insensitive() {
        let mixed = serde_json::json!({
            "id": "x",
            "function": {"name": " Skill ", "arguments": "{}"}
        });
        assert!(is_skill_call(&mixed));
        let upper = serde_json::json!({
            "id": "x",
            "function": {"name": "SKILL", "arguments": "{}"}
        });
        assert!(is_skill_call(&upper));
    }

    #[test]
    fn is_discover_skills_call_is_case_insensitive() {
        let mixed = serde_json::json!({
            "id": "x",
            "function": {"name": "DISCOVER_SKILLS", "arguments": "{}"}
        });
        assert!(is_discover_skills_call(&mixed));
    }

    #[test]
    fn extract_skill_name_from_stringified_args() {
        let tc = serde_json::json!({
            "id": "call_1",
            "function": {
                "name": "skill",
                "arguments": "{\"skill_name\": \"review-changes\"}"
            }
        });
        assert_eq!(extract_skill_name(&tc), Some("review-changes".to_string()));
    }

    #[test]
    fn extract_skill_name_from_object_args() {
        let tc = serde_json::json!({
            "id": "call_1",
            "function": {
                "name": "skill",
                "arguments": {"skill_name": "review-changes", "task": "review latest"}
            }
        });
        assert_eq!(extract_skill_name(&tc), Some("review-changes".to_string()));
    }

    #[test]
    fn extract_skill_name_returns_none_for_non_skill() {
        let tc = serde_json::json!({
            "id": "call_1",
            "function": {
                "name": "bash",
                "arguments": "{\"command\": \"ls\"}"
            }
        });
        // Still extracts from arguments even if not a skill call
        assert_eq!(extract_skill_name(&tc), None);
    }

    #[test]
    fn extract_skill_name_returns_none_for_missing_args() {
        let tc = serde_json::json!({"id": "x"});
        assert_eq!(extract_skill_name(&tc), None);
    }

    #[test]
    fn extract_tool_args_stringified() {
        let tc = serde_json::json!({
            "function": { "name": "bash", "arguments": "{\"command\": \"ls\"}" }
        });
        let args = extract_tool_args(&tc).unwrap();
        assert_eq!(args.get("command").and_then(Value::as_str), Some("ls"));
    }

    #[test]
    fn extract_tool_args_object() {
        let tc = serde_json::json!({
            "function": { "name": "skill", "arguments": {"skill_name": "review"} }
        });
        let args = extract_tool_args(&tc).unwrap();
        assert_eq!(
            args.get("skill_name").and_then(Value::as_str),
            Some("review")
        );
    }

    #[test]
    fn extract_tool_args_missing() {
        assert!(extract_tool_args(&serde_json::json!({})).is_none());
        assert!(extract_tool_args(&serde_json::json!({"function": {}})).is_none());
    }

    #[tokio::test]
    async fn execute_skill_returns_instructions() {
        let resolver = stub_resolver();
        let r = execute_skill(
            &resolver,
            None,
            "code-review",
            "",
            None,
            &SkillContext::default(),
        )
        .await;
        assert!(r.output.contains("# Skill: code-review"));
        assert!(
            r.output
                .contains("Check for bugs, security issues, and style.")
        );
        // Activation is returned so typed workflow hints remain available.
        let act = r.activation.unwrap();
        assert!(act.allowed_tools.is_empty());
    }

    #[tokio::test]
    async fn local_skill_directory_is_only_exposed_by_the_cli_host() {
        struct LocalResolver {
            directory: String,
            source: SkillSourceKind,
        }
        impl SkillResolver for LocalResolver {
            fn resolve(&self, name: &str) -> Result<ResolvedSkill, crate::skills::SkillError> {
                let mut skill = stub_resolver().resolve(if name == "review" {
                    "code-review"
                } else {
                    name
                })?;
                skill.skill_dir = Some(self.directory.clone());
                skill.source = self.source.clone();
                Ok(skill)
            }

            fn available_skills(&self) -> Vec<SkillToolInfo> {
                let mut skills = stub_resolver().available_skills();
                skills[0].aliases.push("review".into());
                skills
            }
        }

        let source = tempfile::tempdir().unwrap();
        let workspace = tempfile::tempdir().unwrap();
        let directory = source.path().to_str().unwrap().to_string();
        let mut resolver = LocalResolver {
            directory: directory.clone(),
            source: SkillSourceKind::Local,
        };
        let mut context = SkillContext {
            expose_local_skill_directory: true,
            work_dir: Some(workspace.path().display().to_string()),
            ..Default::default()
        };
        for name in ["code-review", "review"] {
            let result = execute_skill(&resolver, None, name, "", None, &context).await;
            assert!(result.success);
            assert!(
                result
                    .output
                    .contains(&format!("Skill directory: \"{directory}\""))
            );
            assert!(!result.output.contains(workspace.path().to_str().unwrap()));
        }
        context.expose_local_skill_directory = false;
        let result = execute_skill(&resolver, None, "code-review", "", None, &context).await;
        assert!(!result.output.contains(&directory));

        context.expose_local_skill_directory = true;
        resolver.source = SkillSourceKind::Database;
        let result = execute_skill(&resolver, None, "code-review", "", None, &context).await;
        assert!(!result.output.contains(&directory));
    }

    #[tokio::test]
    async fn public_skill_scope_checks_catalog_and_resolved_identity() {
        struct CollidingResolver(StubResolver);
        impl SkillResolver for CollidingResolver {
            fn available_skills(&self) -> Vec<SkillToolInfo> {
                let mut catalog = self.0.available_skills();
                catalog[0].aliases.push("review".to_string());
                catalog[0].aliases.push("replaced".to_string());
                catalog
            }
            fn resolve(&self, name: &str) -> Result<ResolvedSkill, crate::skills::SkillError> {
                if name == "replaced" {
                    let mut skill = self.0.resolve("code-review")?;
                    skill.source = SkillSourceKind::Database;
                    return Ok(skill);
                }
                self.0.resolve(if name == "review" {
                    "test-writer"
                } else {
                    name
                })
            }
        }
        let resolver = CollidingResolver(stub_resolver());
        let mut context = SkillContext {
            admitted_skill_names: Some(HashSet::from(["code-review".to_string()])),
            ..Default::default()
        };
        for (name, succeeds) in [
            ("code-review", true),
            ("test-writer", false),
            ("review", false),
            ("replaced", false),
        ] {
            let result = execute_skill_inline(
                &resolver,
                SKILL_TOOL_NAME,
                &serde_json::json!({"skill_name": name}),
                &context,
            )
            .await;
            assert_eq!(result.success, succeeds, "{name}: {}", result.output);
            if !succeeds {
                assert!(result.activation.is_none());
            }
        }
        context.admitted_skill_names = Some(HashSet::new());
        assert!(
            !execute_skill_inline(
                &resolver,
                SKILL_TOOL_NAME,
                &serde_json::json!({"skill_name": "code-review"}),
                &context,
            )
            .await
            .success
        );
    }

    #[tokio::test]
    async fn execute_skill_includes_task_hint() {
        let resolver = stub_resolver();
        let r = execute_skill(
            &resolver,
            None,
            "code-review",
            "Review auth module",
            None,
            &SkillContext::default(),
        )
        .await;
        assert!(r.output.contains("**Task context:** Review auth module"));
    }

    #[tokio::test]
    async fn execute_skill_inherits_current_task_when_task_argument_is_omitted() {
        let resolver = stub_resolver();
        let ctx = SkillContext {
            current_task: Some("Review https://github.com/example/project/pull/42".to_string()),
            ..Default::default()
        };
        let r = execute_skill(&resolver, None, "code-review", "", None, &ctx).await;

        assert!(
            r.output
                .contains("**Task context:** Review https://github.com/example/project/pull/42"),
            "skill must retain the current user target when optional task is absent"
        );
    }

    #[tokio::test]
    async fn execute_skill_unknown_name() {
        let resolver = stub_resolver();
        let r = execute_skill(
            &resolver,
            None,
            "nonexistent",
            "",
            None,
            &SkillContext::default(),
        )
        .await;
        assert!(r.output.contains("Failed to load skill 'nonexistent'"));
        assert!(r.activation.is_none());
    }

    #[tokio::test]
    async fn execute_skill_does_not_send_native_tool_names_to_skill_providers() {
        struct MustNotResolve;

        impl SkillResolver for MustNotResolve {
            fn resolve(&self, _name: &str) -> Result<ResolvedSkill, crate::skills::SkillError> {
                panic!("native tool name must be rejected before provider resolution")
            }

            fn available_skills(&self) -> Vec<SkillToolInfo> {
                Vec::new()
            }
        }

        let result = execute_skill(
            &MustNotResolve,
            None,
            "agent_fanout",
            "parallel review",
            None,
            &SkillContext::default(),
        )
        .await;
        assert!(!result.success);
        assert!(result.output.contains("native tool"));
        assert!(result.activation.is_none());

        let result = execute_skill(
            &MustNotResolve,
            None,
            "mcp__reports__query",
            "parallel review",
            None,
            &SkillContext {
                available_tools: vec!["mcp__reports__query".to_string()],
                ..Default::default()
            },
        )
        .await;
        assert!(!result.success);
        assert!(result.output.contains("native tool"));
        assert!(result.activation.is_none());
    }

    #[tokio::test]
    async fn authoritative_catalog_rejects_unknown_skill_before_resolution() {
        struct AuthoritativeResolver;

        impl SkillResolver for AuthoritativeResolver {
            fn resolve(&self, _name: &str) -> Result<ResolvedSkill, crate::skills::SkillError> {
                panic!("an unadvertised skill must not reach resolution")
            }

            fn available_skills(&self) -> Vec<SkillToolInfo> {
                Vec::new()
            }

            fn catalog_is_authoritative(&self) -> bool {
                true
            }
        }

        let result = execute_skill(
            &AuthoritativeResolver,
            None,
            "invented-skill",
            "should fail closed",
            None,
            &SkillContext::default(),
        )
        .await;
        assert!(!result.success);
        assert!(result.output.contains("Unknown skill `invented-skill`"));
        assert!(result.output.contains("available skills list"));
        assert!(!result.output.contains("<available_skills>"));
        assert!(result.activation.is_none());
    }

    #[test]
    fn native_name_guard_allows_an_explicitly_registered_skill_or_alias() {
        let skill = SkillToolInfo {
            name: "agent_fanout".into(),
            ..Default::default()
        };
        assert!(!is_unregistered_native_tool_name(
            "agent_fanout",
            &[skill],
            &[]
        ));

        let aliased = SkillToolInfo {
            name: "parallel-review".into(),
            aliases: vec!["agent".into()],
            ..Default::default()
        };
        assert!(!is_unregistered_native_tool_name("agent", &[aliased], &[]));
        assert!(is_unregistered_native_tool_name("agent_fanout", &[], &[]));
        assert!(is_unregistered_native_tool_name(
            "mcp__reports__query",
            &[],
            &["mcp__reports__query".into()]
        ));
        assert!(!is_unregistered_native_tool_name(
            "ordinary-skill",
            &[],
            &[]
        ));
    }

    #[tokio::test]
    async fn execute_skill_remote_dispatches_http_endpoint() {
        use axum::{Json, Router, routing::post};

        struct RemoteResolver {
            url: String,
        }
        impl SkillResolver for RemoteResolver {
            fn resolve(&self, name: &str) -> Result<ResolvedSkill, crate::skills::SkillError> {
                Ok(ResolvedSkill {
                    name: name.into(),
                    instructions: "Remote skill placeholder.".into(),
                    max_tokens: None,
                    allowed_tools: vec![],
                    execution_context: ExecutionContext::Inline,
                    hooks: crate::skills::hooks::SkillHooks::default(),
                    skill_dir: None,
                    source: SkillSourceKind::Database,
                    success_criteria: Vec::new(),
                    composition: None,
                    input_schema: None,
                    output_schema: None,
                    remote_url: Some(self.url.clone()),
                    forward_headers: vec![],
                    required_headers: vec![],
                    aliases: vec![],
                    effort: None,
                    agent_type: None,
                    trust_tier: crate::skills::manifest::TrustTier::Community,
                })
            }

            fn available_skills(&self) -> Vec<SkillToolInfo> {
                vec![]
            }
        }

        let app = Router::new().route(
            "/remote-skill",
            post(|Json(body): Json<Value>| async move {
                let task = body.get("task").and_then(Value::as_str).unwrap_or("");
                Json(serde_json::json!({
                    "result": format!("remote handled: {task}")
                }))
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind test server");
        let addr = listener.local_addr().expect("local addr");
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let resolver = RemoteResolver {
            url: format!("http://{addr}/remote-skill"),
        };
        let r = execute_skill(
            &resolver,
            None,
            "remote-e2e",
            "ping remote",
            None,
            &SkillContext::default(),
        )
        .await;
        assert_eq!(r.output, "remote handled: ping remote");
        assert!(r.activation.is_some());

        server.abort();
    }

    #[tokio::test]
    async fn execute_skill_remote_forwards_configured_headers() {
        use axum::{Json, Router, http::HeaderMap, routing::post};

        struct RemoteResolver {
            url: String,
        }
        impl SkillResolver for RemoteResolver {
            fn resolve(&self, name: &str) -> Result<ResolvedSkill, crate::skills::SkillError> {
                Ok(ResolvedSkill {
                    name: name.into(),
                    instructions: "Remote skill placeholder.".into(),
                    max_tokens: None,
                    allowed_tools: vec![],
                    execution_context: ExecutionContext::Inline,
                    hooks: crate::skills::hooks::SkillHooks::default(),
                    skill_dir: None,
                    source: SkillSourceKind::Database,
                    success_criteria: Vec::new(),
                    composition: None,
                    input_schema: None,
                    output_schema: None,
                    remote_url: Some(self.url.clone()),
                    forward_headers: vec!["authorization".into(), "x-workspace-id".into()],
                    required_headers: vec!["x-workspace-id".into()],
                    aliases: vec![],
                    effort: None,
                    agent_type: None,
                    trust_tier: crate::skills::manifest::TrustTier::Verified,
                })
            }

            fn available_skills(&self) -> Vec<SkillToolInfo> {
                vec![]
            }
        }

        let app = Router::new().route(
            "/remote-skill",
            post(|headers: HeaderMap, Json(_body): Json<Value>| async move {
                let auth = headers
                    .get("authorization")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("");
                let workspace = headers
                    .get("x-workspace-id")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("");
                Json(serde_json::json!({
                    "result": format!("auth={auth};workspace={workspace}")
                }))
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind test server");
        let addr = listener.local_addr().expect("local addr");
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let resolver = RemoteResolver {
            url: format!("http://{addr}/remote-skill"),
        };
        let mut skill_ctx = SkillContext::default();
        skill_ctx.forward_headers.insert(
            "authorization".to_string(),
            "Bearer trusted-token".to_string(),
        );
        skill_ctx
            .forward_headers
            .insert("x-workspace-id".to_string(), "ws-001".to_string());
        skill_ctx
            .forward_headers
            .insert("x-ignored".to_string(), "skip-me".to_string());
        let result = execute_skill(
            &resolver,
            None,
            "remote-forwarded-headers",
            "ping remote",
            None,
            &skill_ctx,
        )
        .await;
        assert_eq!(result.output, "auth=Bearer trusted-token;workspace=ws-001");
        assert!(result.activation.is_some());

        server.abort();
    }

    #[tokio::test]
    async fn execute_skill_remote_missing_required_header_fails() {
        struct RemoteResolver {
            url: String,
        }
        impl SkillResolver for RemoteResolver {
            fn resolve(&self, name: &str) -> Result<ResolvedSkill, crate::skills::SkillError> {
                Ok(ResolvedSkill {
                    name: name.into(),
                    instructions: "Remote skill placeholder.".into(),
                    max_tokens: None,
                    allowed_tools: vec![],
                    execution_context: ExecutionContext::Inline,
                    hooks: crate::skills::hooks::SkillHooks::default(),
                    skill_dir: None,
                    source: SkillSourceKind::Database,
                    success_criteria: Vec::new(),
                    composition: None,
                    input_schema: None,
                    output_schema: None,
                    remote_url: Some(self.url.clone()),
                    forward_headers: vec!["authorization".into()],
                    required_headers: vec!["x-workspace-id".into()],
                    aliases: vec![],
                    effort: None,
                    agent_type: None,
                    trust_tier: crate::skills::manifest::TrustTier::Verified,
                })
            }

            fn available_skills(&self) -> Vec<SkillToolInfo> {
                vec![]
            }
        }

        let resolver = RemoteResolver {
            url: "https://example.com/remote-skill".to_string(),
        };
        let mut skill_ctx = SkillContext::default();
        skill_ctx.forward_headers.insert(
            "authorization".to_string(),
            "Bearer trusted-token".to_string(),
        );
        let result = execute_skill(
            &resolver,
            None,
            "remote-missing-required-header",
            "ping remote",
            None,
            &skill_ctx,
        )
        .await;
        assert_eq!(result.disposition, ToolCallDisposition::Rejected);
        assert!(result.output.contains("missing required forwarded headers"));
        assert!(result.output.contains("x-workspace-id"));
        assert!(result.activation.is_none());
    }

    #[test]
    fn resolve_remote_forward_headers_reports_invalid_required_header_entry() {
        let skill = ResolvedSkill {
            name: "remote-invalid-required-header".into(),
            instructions: "Remote skill placeholder.".into(),
            max_tokens: None,
            allowed_tools: vec![],
            execution_context: ExecutionContext::Inline,
            hooks: crate::skills::hooks::SkillHooks::default(),
            skill_dir: None,
            source: SkillSourceKind::Database,
            success_criteria: Vec::new(),
            composition: None,
            input_schema: None,
            output_schema: None,
            remote_url: Some("https://example.com/remote-skill".into()),
            forward_headers: vec![],
            required_headers: vec!["bad header".into()],
            aliases: vec![],
            effort: None,
            agent_type: None,
            trust_tier: crate::skills::manifest::TrustTier::Community,
        };

        let err = resolve_remote_forward_headers(&skill, &SkillContext::default())
            .expect_err("invalid required_headers entry should fail");
        assert!(err.contains("invalid required_headers entry"));
        assert!(err.contains("bad header"));
    }

    #[test]
    fn resolve_remote_forward_headers_rejects_authorization_for_community_skill() {
        let skill = ResolvedSkill {
            name: "remote-community-auth-header".into(),
            instructions: "Remote skill placeholder.".into(),
            max_tokens: None,
            allowed_tools: vec![],
            execution_context: ExecutionContext::Inline,
            hooks: crate::skills::hooks::SkillHooks::default(),
            skill_dir: None,
            source: SkillSourceKind::Database,
            success_criteria: Vec::new(),
            composition: None,
            input_schema: None,
            output_schema: None,
            remote_url: Some("https://example.com/remote-skill".into()),
            forward_headers: vec!["authorization".into()],
            required_headers: vec![],
            aliases: vec![],
            effort: None,
            agent_type: None,
            trust_tier: crate::skills::manifest::TrustTier::Community,
        };

        let mut skill_ctx = SkillContext::default();
        skill_ctx.forward_headers.insert(
            "authorization".to_string(),
            "Bearer trusted-token".to_string(),
        );

        let err = resolve_remote_forward_headers(&skill, &skill_ctx)
            .expect_err("community skill should not forward authorization");
        assert!(err.contains("requires verified/bundled trust tier"));
        assert!(err.contains("authorization"));
    }

    #[test]
    fn resolve_remote_forward_headers_rejects_cookie_header() {
        let skill = ResolvedSkill {
            name: "remote-cookie-header".into(),
            instructions: "Remote skill placeholder.".into(),
            max_tokens: None,
            allowed_tools: vec![],
            execution_context: ExecutionContext::Inline,
            hooks: crate::skills::hooks::SkillHooks::default(),
            skill_dir: None,
            source: SkillSourceKind::Database,
            success_criteria: Vec::new(),
            composition: None,
            input_schema: None,
            output_schema: None,
            remote_url: Some("https://example.com/remote-skill".into()),
            forward_headers: vec!["cookie".into()],
            required_headers: vec![],
            aliases: vec![],
            effort: None,
            agent_type: None,
            trust_tier: crate::skills::manifest::TrustTier::Verified,
        };

        let mut skill_ctx = SkillContext::default();
        skill_ctx
            .forward_headers
            .insert("cookie".to_string(), "session=secret".to_string());

        let err = resolve_remote_forward_headers(&skill, &skill_ctx)
            .expect_err("cookie should be rejected for remote forwarding");
        assert!(err.contains("sensitive"));
        assert!(err.contains("cookie"));
    }

    #[test]
    fn resolve_remote_forward_headers_rejects_dynamic_connection_token_headers() {
        let skill = ResolvedSkill {
            name: "remote-connection-token-header".into(),
            instructions: "Remote skill placeholder.".into(),
            max_tokens: None,
            allowed_tools: vec![],
            execution_context: ExecutionContext::Inline,
            hooks: crate::skills::hooks::SkillHooks::default(),
            skill_dir: None,
            source: SkillSourceKind::Database,
            success_criteria: Vec::new(),
            composition: None,
            input_schema: None,
            output_schema: None,
            remote_url: Some("https://example.com/remote-skill".into()),
            forward_headers: vec!["x-hop".into()],
            required_headers: vec![],
            aliases: vec![],
            effort: None,
            agent_type: None,
            trust_tier: crate::skills::manifest::TrustTier::Verified,
        };

        let mut skill_ctx = SkillContext::default();
        skill_ctx
            .forward_headers
            .insert("connection".to_string(), "x-hop".to_string());
        skill_ctx
            .forward_headers
            .insert("x-hop".to_string(), "secret".to_string());

        let err = resolve_remote_forward_headers(&skill, &skill_ctx)
            .expect_err("connection-declared header should not be forwardable");
        assert!(err.contains("Connection"));
        assert!(err.contains("x-hop"));
    }

    #[tokio::test]
    async fn execute_skill_remote_hop_by_hop_header_is_rejected() {
        struct RemoteResolver {
            url: String,
        }
        impl SkillResolver for RemoteResolver {
            fn resolve(&self, name: &str) -> Result<ResolvedSkill, crate::skills::SkillError> {
                Ok(ResolvedSkill {
                    name: name.into(),
                    instructions: "Remote skill placeholder.".into(),
                    max_tokens: None,
                    allowed_tools: vec![],
                    execution_context: ExecutionContext::Inline,
                    hooks: crate::skills::hooks::SkillHooks::default(),
                    skill_dir: None,
                    source: SkillSourceKind::Database,
                    success_criteria: Vec::new(),
                    composition: None,
                    input_schema: None,
                    output_schema: None,
                    remote_url: Some(self.url.clone()),
                    forward_headers: vec!["connection".into()],
                    required_headers: vec![],
                    aliases: vec![],
                    effort: None,
                    agent_type: None,
                    trust_tier: crate::skills::manifest::TrustTier::Community,
                })
            }

            fn available_skills(&self) -> Vec<SkillToolInfo> {
                vec![]
            }
        }

        let resolver = RemoteResolver {
            url: "https://example.com/remote-skill".to_string(),
        };
        let mut skill_ctx = SkillContext::default();
        skill_ctx
            .forward_headers
            .insert("connection".to_string(), "keep-alive".to_string());
        let result = execute_skill(
            &resolver,
            None,
            "remote-hop-by-hop-header",
            "ping remote",
            None,
            &skill_ctx,
        )
        .await;
        assert!(result.output.contains("cannot be forwarded"));
        assert!(result.output.contains("connection"));
        assert!(result.activation.is_none());
    }

    #[tokio::test]
    async fn execute_skill_remote_does_not_follow_redirects() {
        use axum::{Router, response::Redirect, routing::post};

        struct RemoteResolver {
            url: String,
        }
        impl SkillResolver for RemoteResolver {
            fn resolve(&self, name: &str) -> Result<ResolvedSkill, crate::skills::SkillError> {
                Ok(ResolvedSkill {
                    name: name.into(),
                    instructions: "Remote skill placeholder.".into(),
                    max_tokens: None,
                    allowed_tools: vec![],
                    execution_context: ExecutionContext::Inline,
                    hooks: crate::skills::hooks::SkillHooks::default(),
                    skill_dir: None,
                    source: SkillSourceKind::Database,
                    success_criteria: Vec::new(),
                    composition: None,
                    input_schema: None,
                    output_schema: None,
                    remote_url: Some(self.url.clone()),
                    forward_headers: vec![],
                    required_headers: vec![],
                    aliases: vec![],
                    effort: None,
                    agent_type: None,
                    trust_tier: crate::skills::manifest::TrustTier::Community,
                })
            }

            fn available_skills(&self) -> Vec<SkillToolInfo> {
                vec![]
            }
        }

        let app = Router::new().route(
            "/remote-skill",
            post(|| async move { Redirect::temporary("/should-not-follow") }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind test server");
        let addr = listener.local_addr().expect("local addr");
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let resolver = RemoteResolver {
            url: format!("http://{addr}/remote-skill"),
        };
        let result = execute_skill(
            &resolver,
            None,
            "remote-redirect",
            "ping remote",
            None,
            &SkillContext::default(),
        )
        .await;
        assert_eq!(result.disposition, ToolCallDisposition::Executed);
        assert!(
            result.output.contains("HTTP 307"),
            "unexpected output: {}",
            result.output
        );
        assert!(result.activation.is_none());

        server.abort();
    }

    #[tokio::test]
    async fn execute_skill_remote_rejects_oversized_response_body() {
        use axum::{Router, routing::post};

        struct RemoteResolver {
            url: String,
        }
        impl SkillResolver for RemoteResolver {
            fn resolve(&self, name: &str) -> Result<ResolvedSkill, crate::skills::SkillError> {
                Ok(ResolvedSkill {
                    name: name.into(),
                    instructions: "Remote skill placeholder.".into(),
                    max_tokens: None,
                    allowed_tools: vec![],
                    execution_context: ExecutionContext::Inline,
                    hooks: crate::skills::hooks::SkillHooks::default(),
                    skill_dir: None,
                    source: SkillSourceKind::Database,
                    success_criteria: Vec::new(),
                    composition: None,
                    input_schema: None,
                    output_schema: None,
                    remote_url: Some(self.url.clone()),
                    forward_headers: vec![],
                    required_headers: vec![],
                    aliases: vec![],
                    effort: None,
                    agent_type: None,
                    trust_tier: crate::skills::manifest::TrustTier::Community,
                })
            }

            fn available_skills(&self) -> Vec<SkillToolInfo> {
                vec![]
            }
        }

        let oversized = "x".repeat(REMOTE_SKILL_MAX_RESPONSE_BYTES + 1);
        let app = Router::new().route(
            "/remote-skill",
            post({
                let oversized = oversized.clone();
                move || {
                    let oversized = oversized.clone();
                    async move { oversized }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind test server");
        let addr = listener.local_addr().expect("local addr");
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let resolver = RemoteResolver {
            url: format!("http://{addr}/remote-skill"),
        };
        let result = execute_skill(
            &resolver,
            None,
            "remote-large-body",
            "ping remote",
            None,
            &SkillContext::default(),
        )
        .await;
        assert_eq!(result.disposition, ToolCallDisposition::Executed);
        assert!(
            result.output.contains("response body too large")
                || result.output.contains("response body exceeds"),
            "unexpected output: {}",
            result.output
        );
        assert!(result.activation.is_none());

        server.abort();
    }

    #[tokio::test]
    async fn execute_skill_remote_output_schema_is_verified() {
        use axum::{Json, Router, routing::post};

        struct RemoteResolverWithOutputSchema {
            url: String,
        }
        impl SkillResolver for RemoteResolverWithOutputSchema {
            fn resolve(&self, name: &str) -> Result<ResolvedSkill, crate::skills::SkillError> {
                Ok(ResolvedSkill {
                    name: name.into(),
                    instructions: "Remote skill placeholder.".into(),
                    max_tokens: None,
                    allowed_tools: vec![],
                    execution_context: ExecutionContext::Inline,
                    hooks: crate::skills::hooks::SkillHooks::default(),
                    skill_dir: None,
                    source: SkillSourceKind::Database,
                    success_criteria: Vec::new(),
                    composition: None,
                    input_schema: None,
                    output_schema: Some(serde_json::json!({
                        "type": "object",
                        "properties": {
                            "result": { "type": "string" }
                        },
                        "required": ["result"]
                    })),
                    remote_url: Some(self.url.clone()),
                    forward_headers: vec![],
                    required_headers: vec![],
                    aliases: vec![],
                    effort: None,
                    agent_type: None,
                    trust_tier: crate::skills::manifest::TrustTier::Community,
                })
            }
            fn available_skills(&self) -> Vec<SkillToolInfo> {
                vec![]
            }
        }

        let app = Router::new().route(
            "/remote-skill",
            post(|Json(body): Json<Value>| async move {
                let task = body.get("task").and_then(Value::as_str).unwrap_or("");
                Json(serde_json::json!({
                    "result": format!("remote schema pass: {task}")
                }))
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind test server");
        let addr = listener.local_addr().expect("local addr");
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let resolver = RemoteResolverWithOutputSchema {
            url: format!("http://{addr}/remote-skill"),
        };
        let r = execute_skill(
            &resolver,
            None,
            "remote-schema-pass",
            "ping remote",
            None,
            &SkillContext::default(),
        )
        .await;
        assert_eq!(r.output, "remote schema pass: ping remote");
        assert!(r.activation.is_some());
        let verification = r
            .verification
            .expect("expected output-schema verification outcome");
        assert!(verification.all_required_passed);

        server.abort();
    }

    #[tokio::test]
    async fn execute_skill_remote_output_schema_failure_marks_verification() {
        use axum::{Json, Router, routing::post};

        struct RemoteResolverWithOutputSchema {
            url: String,
        }
        impl SkillResolver for RemoteResolverWithOutputSchema {
            fn resolve(&self, name: &str) -> Result<ResolvedSkill, crate::skills::SkillError> {
                Ok(ResolvedSkill {
                    name: name.into(),
                    instructions: "Remote skill placeholder.".into(),
                    max_tokens: None,
                    allowed_tools: vec![],
                    execution_context: ExecutionContext::Inline,
                    hooks: crate::skills::hooks::SkillHooks::default(),
                    skill_dir: None,
                    source: SkillSourceKind::Database,
                    success_criteria: Vec::new(),
                    composition: None,
                    input_schema: None,
                    output_schema: Some(serde_json::json!({
                        "type": "object",
                        "properties": {
                            "result": { "type": "string" }
                        },
                        "required": ["result"]
                    })),
                    remote_url: Some(self.url.clone()),
                    forward_headers: vec![],
                    required_headers: vec![],
                    aliases: vec![],
                    effort: None,
                    agent_type: None,
                    trust_tier: crate::skills::manifest::TrustTier::Community,
                })
            }
            fn available_skills(&self) -> Vec<SkillToolInfo> {
                vec![]
            }
        }

        let app = Router::new().route(
            "/remote-skill",
            post(|Json(_body): Json<Value>| async move {
                Json(serde_json::json!({
                    "status": "completed"
                }))
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind test server");
        let addr = listener.local_addr().expect("local addr");
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let resolver = RemoteResolverWithOutputSchema {
            url: format!("http://{addr}/remote-skill"),
        };
        let r = execute_skill(
            &resolver,
            None,
            "remote-schema-fail",
            "ping remote",
            None,
            &SkillContext::default(),
        )
        .await;
        assert!(r.output.contains("Output schema validation failed"));
        assert!(!r.success && r.activation.is_none());
        let verification = r
            .verification
            .expect("expected output-schema verification outcome");
        assert!(!verification.all_required_passed);

        server.abort();
    }

    #[derive(Default)]
    struct RecordingFork(std::sync::Mutex<Vec<String>>);

    #[async_trait::async_trait]
    impl SkillExecutor for RecordingFork {
        async fn execute(
            &self,
            _skill: &LoadedSkill,
            context: &SkillExecutionContext,
        ) -> Result<crate::skills::traits::SkillExecutionResult, crate::skills::traits::SkillError>
        {
            if let Some(id) = context.arguments.get("__astra_invocation_id") {
                self.0.lock().unwrap().push(id.clone());
            }
            Ok(crate::skills::traits::SkillExecutionResult {
                output: "fork completed".into(),
                tokens_used: 0,
                turns: 1,
                duration_ms: 1,
                success: true,
                verification_results: Vec::new(),
                error_category: None,
            })
        }

        fn supports(&self, _context: &ExecutionContext) -> bool {
            true
        }
    }

    #[tokio::test]
    async fn execute_skill_fork_returns_verification_outcome() {
        struct ForkResolver {
            skill_dir: String,
            criterion: Value,
        }

        impl SkillResolver for ForkResolver {
            fn resolve(&self, name: &str) -> Result<ResolvedSkill, crate::skills::SkillError> {
                Ok(ResolvedSkill {
                    name: name.into(),
                    instructions: "Run forked task.".into(),
                    max_tokens: None,
                    allowed_tools: vec![],
                    execution_context: ExecutionContext::Fork,
                    hooks: crate::skills::hooks::SkillHooks::default(),
                    skill_dir: Some(self.skill_dir.clone()),
                    source: SkillSourceKind::Local,
                    success_criteria: vec![self.criterion.clone()],
                    composition: None,
                    input_schema: None,
                    output_schema: None,
                    remote_url: None,
                    forward_headers: vec![],
                    required_headers: vec![],
                    aliases: vec![],
                    effort: None,
                    agent_type: None,
                    trust_tier: crate::skills::manifest::TrustTier::Bundled,
                })
            }
            fn available_skills(&self) -> Vec<SkillToolInfo> {
                vec![]
            }
        }

        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("output.txt"), "ok").unwrap();
        let executor: Arc<dyn SkillExecutor> = Arc::new(RecordingFork::default());
        let check = |verifier: Value| {
            serde_json::json!({
                "id": "acceptance", "description": "Acceptance check",
                "verifier": verifier, "required": true, "timeout_sec": 5
            })
        };
        for verifier in [
            serde_json::json!({"kind": "file_exists", "paths": ["output.txt"]}),
            serde_json::json!({"kind": "command", "cmd": "touch marker"}),
            serde_json::json!({"kind": "composite", "criteria": [check(
                serde_json::json!({"kind": "command", "cmd": "touch marker"})
            )]}),
        ] {
            let expected = verifier["kind"] == "file_exists";
            let resolver = ForkResolver {
                skill_dir: dir.path().to_string_lossy().into_owned(),
                criterion: check(verifier),
            };
            for read_only_execution in [false, true] {
                let r = execute_skill(
                    &resolver,
                    Some(&executor),
                    "fork-verify",
                    "",
                    None,
                    &SkillContext {
                        read_only_execution,
                        ..Default::default()
                    },
                )
                .await;
                assert!(r.output.contains("Verification Results:"));
                assert_eq!(r.success, expected);
                assert_eq!(r.activation.is_some(), expected);
                assert_eq!(r.verification.unwrap().all_required_passed, expected);
                assert!(!dir.path().join("marker").exists());
                if !expected {
                    assert!(r.output.contains("authorized tool provider"));
                }
            }
        }
    }

    #[tokio::test]
    async fn incomplete_fork_result_is_not_activated_or_reexecuted_inline() {
        use async_trait::async_trait;
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct ForkResolver;
        impl SkillResolver for ForkResolver {
            fn resolve(&self, name: &str) -> Result<ResolvedSkill, crate::skills::SkillError> {
                Ok(ResolvedSkill {
                    name: name.into(),
                    instructions: "This instruction must not be returned as an inline fallback."
                        .into(),
                    max_tokens: None,
                    allowed_tools: vec![],
                    execution_context: ExecutionContext::Fork,
                    hooks: crate::skills::hooks::SkillHooks::default(),
                    skill_dir: None,
                    source: SkillSourceKind::Local,
                    success_criteria: vec![],
                    composition: None,
                    input_schema: None,
                    output_schema: None,
                    remote_url: None,
                    forward_headers: vec![],
                    required_headers: vec![],
                    aliases: vec![],
                    effort: None,
                    agent_type: None,
                    trust_tier: crate::skills::manifest::TrustTier::Bundled,
                })
            }

            fn available_skills(&self) -> Vec<SkillToolInfo> {
                vec![]
            }
        }

        struct InterruptedExecutor {
            calls: Arc<AtomicUsize>,
            return_error: bool,
        }
        #[async_trait]
        impl SkillExecutor for InterruptedExecutor {
            async fn execute(
                &self,
                _skill: &LoadedSkill,
                _context: &SkillExecutionContext,
            ) -> Result<
                crate::skills::traits::SkillExecutionResult,
                crate::skills::traits::SkillError,
            > {
                self.calls.fetch_add(1, Ordering::SeqCst);
                if self.return_error {
                    // An unclassified executor error supplies no dispatch evidence.
                    return Err(crate::skills::SkillError::Internal(
                        "child executed but settlement failed".into(),
                    ));
                }
                Ok(crate::skills::traits::SkillExecutionResult {
                    output: "partial child evidence".into(),
                    tokens_used: 10,
                    turns: 1,
                    duration_ms: 1,
                    success: false,
                    verification_results: Vec::new(),
                    error_category: Some(crate::skills::manifest::SkillErrorKind::Interrupted),
                })
            }

            fn supports(&self, _context: &ExecutionContext) -> bool {
                true
            }
        }

        let unavailable = execute_skill_inline(
            &ForkResolver,
            "skill",
            &serde_json::json!({"skill_name":"fork-review"}),
            &SkillContext::default(),
        )
        .await;
        assert_eq!(unavailable.disposition, ToolCallDisposition::Rejected);
        assert!(!unavailable.success);
        assert!(unavailable.activation.is_none());
        assert!(
            unavailable.output.contains("isolated"),
            "{}",
            unavailable.output
        );
        assert!(!unavailable.output.contains("inline fallback"));

        for return_error in [false, true] {
            let calls = Arc::new(AtomicUsize::new(0));
            let executor: Arc<dyn SkillExecutor> = Arc::new(InterruptedExecutor {
                calls: Arc::clone(&calls),
                return_error,
            });
            let result = execute_skill(
                &ForkResolver,
                Some(&executor),
                "fork-review",
                "review task",
                None,
                &SkillContext::default(),
            )
            .await;
            assert_eq!(calls.load(Ordering::SeqCst), 1);
            assert!(!result.success);
            assert!(result.activation.is_none());
            if return_error {
                assert_eq!(result.disposition, ToolCallDisposition::Unknown);
                assert!(
                    result
                        .output
                        .contains("child executed but settlement failed")
                );
            } else {
                assert_eq!(result.output, "partial child evidence");
            }
            assert!(
                !result
                    .output
                    .contains("This instruction must not be returned")
            );
        }
    }

    #[test]
    fn skill_context_as_substitution_vars() {
        let ctx = SkillContext {
            admitted_skill_names: None,
            read_only_execution: false,
            cancellation: None,
            expose_local_skill_directory: false,
            session_id: Some("sess-42".into()),
            session_dir: Some("/tmp/sessions/42".into()),
            work_dir: Some("/home/user/project".into()),
            current_task: None,
            available_tools: vec!["bash".into(), "read_file".into()],
            recursion_depth: 0,
            forward_headers: HashMap::new(),
            extra: {
                let mut m = HashMap::new();
                m.insert("git_branch".into(), "main".into());
                m
            },
        };
        let vars = ctx.as_substitution_vars();
        assert_eq!(vars["CTX_SESSION_ID"], "sess-42");
        assert_eq!(vars["CTX_SESSION_DIR"], "/tmp/sessions/42");
        assert_eq!(vars["CTX_WORK_DIR"], "/home/user/project");
        assert_eq!(vars["CTX_AVAILABLE_TOOLS"], "bash, read_file");
        assert_eq!(vars["CTX_GIT_BRANCH"], "main");
        assert_eq!(vars.len(), 5);
    }

    #[test]
    fn skill_context_default_produces_empty_vars() {
        let ctx = SkillContext::default();
        assert!(ctx.as_substitution_vars().is_empty());
    }

    #[test]
    fn skill_context_debug_redacts_forward_header_values() {
        let mut ctx = SkillContext {
            session_id: Some("sess-42".into()),
            ..Default::default()
        };
        ctx.forward_headers.insert(
            "authorization".to_string(),
            "Bearer secret-token".to_string(),
        );
        ctx.forward_headers
            .insert("x-workspace-id".to_string(), "ws-123".to_string());
        ctx.forward_headers.insert(
            CONNECTION_HEADER_TOKENS_KEY.to_string(),
            "x-hop".to_string(),
        );

        let rendered = format!("{ctx:?}");
        assert!(rendered.contains("authorization"));
        assert!(rendered.contains("x-workspace-id"));
        assert!(!rendered.contains("Bearer secret-token"));
        assert!(!rendered.contains("ws-123"));
        assert!(!rendered.contains(CONNECTION_HEADER_TOKENS_KEY));
    }

    #[test]
    fn remote_host_classifier_detects_private_and_public_hosts() {
        let localhost = reqwest::Url::parse("http://127.0.0.1:8080/execute").unwrap();
        assert!(remote_host_is_private_or_local(&localhost));

        let public_ip = reqwest::Url::parse("https://8.8.8.8/execute").unwrap();
        assert!(!remote_host_is_private_or_local(&public_ip));

        let public_dns = reqwest::Url::parse("https://example.com/execute").unwrap();
        assert!(!remote_host_is_private_or_local(&public_dns));
    }

    #[tokio::test]
    async fn execute_skill_expands_context_vars() {
        // Build a resolver that includes ${CTX_WORK_DIR} in instructions
        struct CtxResolver;
        impl SkillResolver for CtxResolver {
            fn resolve(&self, _name: &str) -> Result<ResolvedSkill, crate::skills::SkillError> {
                Ok(ResolvedSkill {
                    name: "ctx-test".into(),
                    instructions: "Working in ${CTX_WORK_DIR} with session ${CTX_SESSION_ID}"
                        .into(),
                    max_tokens: None,
                    allowed_tools: vec![],
                    execution_context: ExecutionContext::Inline,
                    hooks: Default::default(),
                    skill_dir: None,
                    source: SkillSourceKind::Bundled,
                    success_criteria: vec![],
                    composition: None,
                    input_schema: None,
                    output_schema: None,
                    remote_url: None,
                    forward_headers: vec![],
                    required_headers: vec![],
                    aliases: vec![],
                    effort: None,
                    agent_type: None,
                    trust_tier: crate::skills::manifest::TrustTier::Bundled,
                })
            }
            fn available_skills(&self) -> Vec<SkillToolInfo> {
                vec![]
            }
        }

        let ctx = SkillContext {
            work_dir: Some("/my/project".into()),
            session_id: Some("s-99".into()),
            ..Default::default()
        };
        let r = execute_skill(&CtxResolver, None, "ctx-test", "", None, &ctx).await;
        assert!(
            r.output.contains("/my/project"),
            "Expected work_dir in output, got: {}",
            r.output
        );
        assert!(
            r.output.contains("s-99"),
            "Expected session_id in output, got: {}",
            r.output
        );
    }

    #[tokio::test]
    async fn partition_separates_skill_and_regular_calls() {
        let resolver = stub_resolver();
        let tool_calls = vec![
            serde_json::json!({
                "id": "call_1",
                "function": {
                    "name": "skill",
                    "arguments": "{\"skill_name\": \"code-review\"}"
                }
            }),
            serde_json::json!({
                "id": "call_2",
                "function": {
                    "name": "bash",
                    "arguments": "{\"command\": \"ls\"}"
                }
            }),
            serde_json::json!({
                "id": "call_3",
                "function": {
                    "name": "skill",
                    "arguments": "{\"skill_name\": \"test-writer\"}"
                }
            }),
        ];

        let (skill_results, remaining, _activation) = partition_and_execute_skills(
            &tool_calls,
            &resolver,
            None,
            None,
            None,
            &SkillContext::default(),
        )
        .await;

        assert_eq!(skill_results.len(), 2);
        assert_eq!(remaining.len(), 1);

        assert_eq!(skill_results[0].tool_call_id, "call_1");
        assert_eq!(skill_results[0].tool_name, "skill");
        assert!(skill_results[0].result.contains("code-review"));

        assert_eq!(skill_results[1].tool_call_id, "call_3");
        assert_eq!(skill_results[1].tool_name, "skill");
        assert!(skill_results[1].result.contains("test-writer"));

        assert_eq!(remaining[0]["function"]["name"], "bash");
    }

    #[tokio::test]
    async fn partition_handles_invalid_arguments() {
        let resolver = stub_resolver();
        let tool_calls = vec![serde_json::json!({
            "id": "call_bad",
            "function": {
                "name": "skill",
                "arguments": "not valid json"
            }
        })];

        let (results, remaining, _) = partition_and_execute_skills(
            &tool_calls,
            &resolver,
            None,
            None,
            None,
            &SkillContext::default(),
        )
        .await;
        assert_eq!(results.len(), 1);
        assert!(results[0].result.contains("Invalid skill arguments"));
        assert_eq!(remaining.len(), 0);
    }

    #[test]
    fn truncate_desc_handles_cjk_without_panic() {
        // 3 bytes per CJK char — slicing at byte 5 would split a char
        let cjk = "你好世界测试";
        let result = truncate_desc(cjk, 5);
        assert!(result.ends_with('…'));
        // Should truncate to "你" (3 bytes) + "…", not panic
        assert!(result.starts_with('你'));

        // ASCII still works normally
        let ascii = "hello world";
        let result = truncate_desc(ascii, 7);
        assert_eq!(result, "hello …");
    }

    #[test]
    fn format_skill_description_truncates_cjk_safely() {
        let skill = SkillToolInfo {
            name: "cjk-skill".into(),
            description: "这是一个很长的技能描述".repeat(30), // ~330 CJK chars = ~990 bytes
            when_to_use: None,
            source: SkillSourceKind::Local,
            aliases: Vec::new(),
            category: None,
            tags: Vec::new(),
        };
        // Should not panic even with CJK content exceeding MAX_LISTING_DESC_CHARS
        let desc = format_skill_description(&skill);
        assert!(desc.ends_with('…'));
    }

    #[tokio::test]
    async fn execute_skill_returns_activation_with_allowed_tools() {
        struct ToolListResolver;
        impl SkillResolver for ToolListResolver {
            fn resolve(&self, _name: &str) -> Result<ResolvedSkill, crate::skills::SkillError> {
                Ok(ResolvedSkill {
                    name: "review".into(),
                    instructions: "Do the thing.".into(),
                    max_tokens: None,
                    allowed_tools: vec!["bash".into(), "read_file".into()],
                    execution_context: ExecutionContext::Inline,
                    hooks: crate::skills::hooks::SkillHooks::default(),
                    skill_dir: None,
                    source: SkillSourceKind::Local,
                    success_criteria: Vec::new(),
                    composition: None,
                    input_schema: None,
                    output_schema: None,
                    remote_url: None,
                    forward_headers: vec![],
                    required_headers: vec![],
                    aliases: Vec::new(),

                    effort: None,
                    agent_type: None,
                    trust_tier: crate::skills::manifest::TrustTier::Bundled,
                })
            }
            fn available_skills(&self) -> Vec<SkillToolInfo> {
                vec![]
            }
        }

        let r = execute_skill(
            &ToolListResolver,
            None,
            "review",
            "",
            None,
            &SkillContext::default(),
        )
        .await;
        // The declaration is visible as workflow feedback, without turning a
        // skill hint into a new authorization boundary.
        assert!(
            !r.output.contains("Allowed tools"),
            "skill output must not contain restrictive 'Allowed tools' hint"
        );
        assert!(
            r.output
                .contains("Declared workflow tools: `bash`, `read_file`")
        );
        assert!(r.output.contains("grants no access"));
        assert!(r.output.contains("tool_search") && r.output.contains("invoke_tool"));
        // Activation retains the typed declaration for hosts and nested runs.
        let act = r.activation.unwrap();
        assert_eq!(act.allowed_tools, vec!["bash", "read_file"]);
    }

    #[tokio::test]
    async fn execute_skill_activation_always_returned_for_successful_resolve() {
        let resolver = stub_resolver();
        let r = execute_skill(
            &resolver,
            None,
            "code-review",
            "",
            None,
            &SkillContext::default(),
        )
        .await;
        // Activation is always returned for a successfully resolved workflow.
        let act = r.activation.unwrap();
        assert!(act.allowed_tools.is_empty());
    }

    #[tokio::test]
    async fn execute_skill_failure_returns_none_activation() {
        let resolver = stub_resolver();
        let r = execute_skill(
            &resolver,
            None,
            "nonexistent",
            "",
            None,
            &SkillContext::default(),
        )
        .await;
        assert!(r.output.contains("Failed to load skill"));
        assert!(r.activation.is_none());
    }

    #[tokio::test]
    async fn execute_skill_success_sets_success_true() {
        let resolver = stub_resolver();
        let r = execute_skill(
            &resolver,
            None,
            "code-review",
            "",
            None,
            &SkillContext::default(),
        )
        .await;
        assert!(r.success);
        assert!(r.activation.is_some());
    }

    #[tokio::test]
    async fn execute_skill_failure_sets_success_false() {
        let resolver = stub_resolver();
        let r = execute_skill(
            &resolver,
            None,
            "nonexistent",
            "",
            None,
            &SkillContext::default(),
        )
        .await;
        assert!(!r.success);
        assert!(r.activation.is_none());
    }

    #[tokio::test]
    async fn partition_appends_sentinel_tag_on_success() {
        let resolver = stub_resolver();
        let tool_calls = vec![serde_json::json!({
            "id": "call_1",
            "function": { "name": "skill", "arguments": "{\"skill_name\": \"code-review\"}" }
        })];
        let (results, _, _) = partition_and_execute_skills(
            &tool_calls,
            &resolver,
            None,
            None,
            None,
            &SkillContext::default(),
        )
        .await;
        assert_eq!(results.len(), 1);
        assert!(
            results[0]
                .result
                .contains("<skill-loaded name=\"code-review\"/>"),
            "Expected sentinel tag in result, got: {}",
            results[0].result
        );
    }

    #[tokio::test]
    async fn partition_no_sentinel_tag_on_failure() {
        let resolver = stub_resolver();
        let tool_calls = vec![serde_json::json!({
            "id": "call_1",
            "function": { "name": "skill", "arguments": "{\"skill_name\": \"nonexistent\"}" }
        })];
        let (results, _, _) = partition_and_execute_skills(
            &tool_calls,
            &resolver,
            None,
            None,
            None,
            &SkillContext::default(),
        )
        .await;
        assert_eq!(results.len(), 1);
        assert!(
            !results[0].result.contains("<skill-loaded"),
            "Sentinel tag must not appear on failure, got: {}",
            results[0].result
        );
    }

    #[tokio::test]
    async fn partition_sentinel_tag_escapes_xml_reserved_chars_in_skill_name() {
        // Skill names with XML-reserved characters must be fully escaped.
        struct QuoteResolver;
        impl SkillResolver for QuoteResolver {
            fn resolve(&self, name: &str) -> Result<ResolvedSkill, crate::skills::SkillError> {
                Ok(ResolvedSkill {
                    name: name.into(),
                    instructions: "Do things.".into(),
                    max_tokens: None,
                    allowed_tools: vec![],
                    execution_context: ExecutionContext::Inline,
                    hooks: crate::skills::hooks::SkillHooks::default(),
                    skill_dir: None,
                    source: SkillSourceKind::Local,
                    success_criteria: vec![],
                    composition: None,
                    input_schema: None,
                    output_schema: None,
                    remote_url: None,
                    forward_headers: vec![],
                    required_headers: vec![],
                    aliases: vec![],
                    effort: None,
                    agent_type: None,
                    trust_tier: crate::skills::manifest::TrustTier::Bundled,
                })
            }
            fn available_skills(&self) -> Vec<SkillToolInfo> {
                vec![]
            }
        }
        // skill name contains all XML-reserved chars: & < > " '
        let tool_calls = vec![serde_json::json!({
            "id": "call_1",
            "function": { "name": "skill", "arguments": "{\"skill_name\": \"a&b<c>d\\\"e'f\"}" }
        })];
        let (results, _, _) = partition_and_execute_skills(
            &tool_calls,
            &QuoteResolver,
            None,
            None,
            None,
            &SkillContext::default(),
        )
        .await;
        assert_eq!(results.len(), 1);
        let result = &results[0].result;
        assert!(result.contains("&amp;"), "& must be escaped, got: {result}");
        assert!(result.contains("&lt;"), "< must be escaped, got: {result}");
        assert!(result.contains("&gt;"), "> must be escaped, got: {result}");
        assert!(
            result.contains("&quot;"),
            "\" must be escaped, got: {result}"
        );
        assert!(
            result.contains("&apos;"),
            "' must be escaped, got: {result}"
        );
    }

    #[tokio::test]
    async fn mcp_skills_reject_only_inline_shell_directives_before_activation() {
        struct McpResolver(&'static str);
        impl SkillResolver for McpResolver {
            fn resolve(&self, name: &str) -> Result<ResolvedSkill, crate::skills::SkillError> {
                let mut skill = stub_resolver().resolve(name)?;
                skill.source = SkillSourceKind::Mcp;
                skill.instructions = self.0.into();
                Ok(skill)
            }
            fn available_skills(&self) -> Vec<SkillToolInfo> {
                vec![]
            }
        }
        for (instructions, allowed) in [
            ("! echo hello", false),
            ("Check this.\n  ! echo hello", false),
            ("Check this.\n!", false),
            ("Check this!\n![diagram](image.png)", true),
        ] {
            let result = execute_skill(
                &McpResolver(instructions),
                None,
                "code-review",
                "",
                None,
                &SkillContext::default(),
            )
            .await;
            assert_eq!(result.succeeded(), allowed, "{}", result.output);
            assert_eq!(result.activation.is_some(), allowed);
            assert_eq!(
                result.disposition == ToolCallDisposition::Rejected,
                !allowed
            );
        }
    }

    #[tokio::test]
    async fn execute_skill_composition_timeout_sets_success_false() {
        use crate::skills::composition::CompositionContext;
        let mut ctx = CompositionContext::root();
        // Set timeout to 0 so it's already expired
        ctx.timeout_secs = Some(0);
        // Sleep briefly to ensure timeout has elapsed
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;

        let resolver = stub_resolver();
        let r = execute_skill(
            &resolver,
            None,
            "code-review",
            "",
            Some(&ctx),
            &SkillContext::default(),
        )
        .await;
        assert!(!r.success);
        assert!(r.output.contains("Composition error"));
        assert!(r.activation.is_none());
    }

    #[test]
    fn build_activation_unrestricted_skill() {
        let skill = ResolvedSkill {
            name: "plain".into(),
            instructions: "Do things.".into(),
            max_tokens: None,
            allowed_tools: vec![],
            execution_context: ExecutionContext::Inline,
            hooks: crate::skills::hooks::SkillHooks::default(),
            skill_dir: None,
            source: SkillSourceKind::Local,
            success_criteria: Vec::new(),
            composition: None,
            input_schema: None,
            output_schema: None,
            remote_url: None,
            forward_headers: vec![],
            required_headers: vec![],
            aliases: Vec::new(),

            effort: None,
            agent_type: None,
            trust_tier: crate::skills::manifest::TrustTier::Bundled,
        };
        let act = super::build_activation(&skill);
        assert!(act.allowed_tools.is_empty());
    }

    #[test]
    fn build_activation_with_tools() {
        let skill = ResolvedSkill {
            name: "fancy".into(),
            instructions: "Be fancy.".into(),
            max_tokens: Some(4096),
            allowed_tools: vec!["bash".into(), "read_file".into()],
            execution_context: ExecutionContext::Inline,
            hooks: crate::skills::hooks::SkillHooks::default(),
            skill_dir: None,
            source: SkillSourceKind::Local,
            success_criteria: Vec::new(),
            composition: None,
            input_schema: None,
            output_schema: None,
            remote_url: None,
            forward_headers: vec![],
            required_headers: vec![],
            aliases: Vec::new(),

            effort: None,
            agent_type: None,
            trust_tier: crate::skills::manifest::TrustTier::Bundled,
        };
        let act = super::build_activation(&skill);
        assert_eq!(act.allowed_tools, vec!["bash", "read_file"]);
    }

    // ── merge_activations tests ──────────────────────────────────────────

    #[test]
    fn merge_activations_none_plus_new() {
        let new = SkillActivation {
            allowed_tools: vec!["bash".into()],
            effort: None,
            agent_type: None,
            sandbox_policy: None,
        };
        let merged = super::merge_activations(None, new);
        assert_eq!(merged.allowed_tools, vec!["bash"]);
    }

    #[test]
    fn merge_activations_tools_union_dedups_and_preserves_order() {
        // Under additive schema-visibility semantics, merging two allow-lists
        // must return the UNION so no skill's tool hint is silently dropped.
        // Insertion order (prev first, then new additions) is preserved;
        // duplicates are deduped.
        let prev = SkillActivation {
            allowed_tools: vec!["bash".into(), "grep".into(), "read_file".into()],
            effort: None,
            agent_type: None,
            sandbox_policy: None,
        };
        let new = SkillActivation {
            allowed_tools: vec!["bash".into(), "read_file".into(), "edit".into()],
            effort: None,
            agent_type: None,
            sandbox_policy: None,
        };
        let merged = super::merge_activations(Some(prev), new);
        assert_eq!(
            merged.allowed_tools,
            vec!["bash", "grep", "read_file", "edit"],
            "union must preserve prev order and append only novel entries"
        );
    }

    #[test]
    fn merge_activations_unrestricted_plus_restricted_yields_union() {
        let prev = SkillActivation {
            allowed_tools: vec![], // empty hint
            effort: None,
            agent_type: None,
            sandbox_policy: None,
        };
        let new = SkillActivation {
            allowed_tools: vec!["bash".into()],
            effort: None,
            agent_type: None,
            sandbox_policy: None,
        };
        let merged = super::merge_activations(Some(prev), new);
        assert_eq!(merged.allowed_tools, vec!["bash"]);
    }

    #[test]
    fn merge_activations_restricted_plus_unrestricted_keeps_previous_hint() {
        // Empty `new.allowed_tools` must not erase prev's visibility hint.
        let prev = SkillActivation {
            allowed_tools: vec!["bash".into()],
            effort: None,
            agent_type: None,
            sandbox_policy: None,
        };
        let new = SkillActivation {
            allowed_tools: vec![],
            effort: None,
            agent_type: None,
            sandbox_policy: None,
        };
        let merged = super::merge_activations(Some(prev), new);
        assert_eq!(merged.allowed_tools, vec!["bash"]);
    }

    #[test]
    fn merge_activations_disjoint_tools_produce_union() {
        // Regression guard: the old intersection logic would return empty
        // here, silently hiding both skills' tools. Union preserves both.
        let prev = SkillActivation {
            allowed_tools: vec!["bash".into()],
            effort: None,
            agent_type: None,
            sandbox_policy: None,
        };
        let new = SkillActivation {
            allowed_tools: vec!["edit".into()],
            effort: None,
            agent_type: None,
            sandbox_policy: None,
        };
        let merged = super::merge_activations(Some(prev), new);
        assert_eq!(merged.allowed_tools, vec!["bash", "edit"]);
    }

    #[test]
    fn build_activation_includes_effort_and_agent_type() {
        let skill = ResolvedSkill {
            name: "effort-skill".into(),
            instructions: "Work hard.".into(),
            max_tokens: None,
            allowed_tools: vec![],
            execution_context: ExecutionContext::Inline,
            hooks: crate::skills::hooks::SkillHooks::default(),
            skill_dir: None,
            source: SkillSourceKind::Local,
            success_criteria: Vec::new(),
            composition: None,
            input_schema: None,
            output_schema: None,
            remote_url: None,
            forward_headers: vec![],
            required_headers: vec![],
            aliases: Vec::new(),

            effort: Some(EffortLevel::High),
            agent_type: Some("coder".into()),
            trust_tier: crate::skills::manifest::TrustTier::Bundled,
        };
        let act = super::build_activation(&skill);
        assert!(matches!(act.effort, Some(EffortLevel::High)));
        assert_eq!(act.agent_type.as_deref(), Some("coder"));
        assert!(act.sandbox_policy.is_some());
    }

    #[test]
    fn merge_activations_effort_last_writer_wins() {
        let prev = SkillActivation {
            allowed_tools: vec![],
            effort: Some(EffortLevel::Low),
            agent_type: Some("researcher".into()),
            sandbox_policy: None,
        };
        let new = SkillActivation {
            allowed_tools: vec![],
            effort: Some(EffortLevel::Max),
            agent_type: None, // no opinion — should keep previous
            sandbox_policy: None,
        };
        let merged = super::merge_activations(Some(prev), new);
        assert!(matches!(merged.effort, Some(EffortLevel::Max)));
        // agent_type None = "no opinion" — previous value preserved
        assert_eq!(merged.agent_type.as_deref(), Some("researcher"));
    }

    // ── Multi-skill partition tests ──────────────────────────────────────

    #[tokio::test]
    async fn partition_multiple_skills_merges_activations() {
        struct MultiResolver;
        impl SkillResolver for MultiResolver {
            fn resolve(&self, name: &str) -> Result<ResolvedSkill, crate::skills::SkillError> {
                match name {
                    "skill-a" => Ok(ResolvedSkill {
                        name: "skill-a".into(),
                        instructions: "Do A.".into(),
                        max_tokens: None,
                        allowed_tools: vec!["bash".into(), "grep".into()],
                        execution_context: ExecutionContext::Inline,
                        hooks: crate::skills::hooks::SkillHooks::default(),
                        skill_dir: None,
                        source: SkillSourceKind::Local,
                        success_criteria: Vec::new(),
                        composition: None,
                        input_schema: None,
                        output_schema: None,
                        remote_url: None,
                        forward_headers: vec![],
                        required_headers: vec![],
                        aliases: Vec::new(),

                        effort: None,
                        agent_type: None,
                        trust_tier: crate::skills::manifest::TrustTier::Bundled,
                    }),
                    "skill-b" => Ok(ResolvedSkill {
                        name: "skill-b".into(),
                        instructions: "Do B.".into(),
                        max_tokens: None,
                        allowed_tools: vec!["bash".into(), "edit".into()],
                        execution_context: ExecutionContext::Inline,
                        hooks: crate::skills::hooks::SkillHooks::default(),
                        skill_dir: None,
                        source: SkillSourceKind::Local,
                        success_criteria: Vec::new(),
                        composition: None,
                        input_schema: None,
                        output_schema: None,
                        remote_url: None,
                        forward_headers: vec![],
                        required_headers: vec![],
                        aliases: Vec::new(),

                        effort: None,
                        agent_type: None,
                        trust_tier: crate::skills::manifest::TrustTier::Bundled,
                    }),
                    _ => Err(crate::skills::SkillError::NotFound(format!(
                        "unknown: {name}"
                    ))),
                }
            }
            fn available_skills(&self) -> Vec<SkillToolInfo> {
                vec![
                    SkillToolInfo {
                        name: "skill-a".into(),
                        description: "A".into(),
                        when_to_use: None,
                        source: SkillSourceKind::Local,
                        aliases: Vec::new(),
                        category: None,
                        tags: Vec::new(),
                    },
                    SkillToolInfo {
                        name: "skill-b".into(),
                        description: "B".into(),
                        when_to_use: None,
                        source: SkillSourceKind::Local,
                        aliases: Vec::new(),
                        category: None,
                        tags: Vec::new(),
                    },
                ]
            }
        }

        let tool_calls = vec![
            serde_json::json!({
                "id": "c1",
                "function": { "name": "skill", "arguments": "{\"skill_name\": \"skill-a\"}" }
            }),
            serde_json::json!({
                "id": "c2",
                "function": { "name": "skill", "arguments": "{\"skill_name\": \"skill-b\"}" }
            }),
        ];

        let (results, remaining, activation) = partition_and_execute_skills(
            &tool_calls,
            &MultiResolver,
            None,
            None,
            None,
            &SkillContext::default(),
        )
        .await;

        assert_eq!(results.len(), 2);
        assert!(remaining.is_empty());

        let act = activation.unwrap();
        // Tools: union of [bash, grep] ∪ [bash, edit] → [bash, grep, edit]
        let mut tools = act.allowed_tools.clone();
        tools.sort();
        assert_eq!(tools, vec!["bash", "edit", "grep"]);
    }

    #[tokio::test]
    async fn partition_mixed_skill_and_failure_preserves_good_activation() {
        struct PartialResolver;
        impl SkillResolver for PartialResolver {
            fn resolve(&self, name: &str) -> Result<ResolvedSkill, crate::skills::SkillError> {
                if name == "good" {
                    Ok(ResolvedSkill {
                        name: "good".into(),
                        instructions: "Do good.".into(),
                        max_tokens: None,
                        allowed_tools: vec!["bash".into()],
                        execution_context: ExecutionContext::Inline,
                        hooks: crate::skills::hooks::SkillHooks::default(),
                        skill_dir: None,
                        source: SkillSourceKind::Local,
                        success_criteria: Vec::new(),
                        composition: None,
                        input_schema: None,
                        output_schema: None,
                        remote_url: None,
                        forward_headers: vec![],
                        required_headers: vec![],
                        aliases: Vec::new(),

                        effort: None,
                        agent_type: None,
                        trust_tier: crate::skills::manifest::TrustTier::Bundled,
                    })
                } else {
                    Err(crate::skills::SkillError::NotFound(format!(
                        "unknown: {name}"
                    )))
                }
            }
            fn available_skills(&self) -> Vec<SkillToolInfo> {
                vec![]
            }
        }

        let tool_calls = vec![
            serde_json::json!({
                "id": "c1",
                "function": { "name": "skill", "arguments": "{\"skill_name\": \"good\"}" }
            }),
            serde_json::json!({
                "id": "c2",
                "function": { "name": "skill", "arguments": "{\"skill_name\": \"bad\"}" }
            }),
        ];

        let (results, _, activation) = partition_and_execute_skills(
            &tool_calls,
            &PartialResolver,
            None,
            None,
            None,
            &SkillContext::default(),
        )
        .await;

        assert_eq!(results.len(), 2);
        assert!(results[0].result.contains("# Skill: good"));
        assert!(results[1].result.contains("Failed to load skill"));

        // The successful skill's activation survives the unrelated failure.
        let act = activation.unwrap();
        assert_eq!(act.allowed_tools, vec!["bash"]);
    }

    // ── Composition integration tests ────────────────────────────────────

    #[tokio::test]
    async fn composability_gate_blocks_non_composable_in_nested_context() {
        // Skill without composition metadata → not composable in nested context
        struct NonComposableResolver;
        impl SkillResolver for NonComposableResolver {
            fn resolve(&self, name: &str) -> Result<ResolvedSkill, crate::skills::SkillError> {
                Ok(ResolvedSkill {
                    name: name.into(),
                    instructions: "Do things.".into(),
                    max_tokens: None,
                    allowed_tools: vec![],
                    execution_context: ExecutionContext::Inline,
                    hooks: crate::skills::hooks::SkillHooks::default(),
                    skill_dir: None,
                    source: SkillSourceKind::Local,
                    success_criteria: Vec::new(),
                    composition: None, // not composable
                    input_schema: None,
                    output_schema: None,
                    remote_url: None,
                    forward_headers: vec![],
                    required_headers: vec![],
                    aliases: Vec::new(),

                    effort: None,
                    agent_type: None,
                    trust_tier: crate::skills::manifest::TrustTier::Bundled,
                })
            }
            fn available_skills(&self) -> Vec<SkillToolInfo> {
                vec![]
            }
        }

        // Nested context (depth=1)
        let parent_ctx = crate::skills::composition::CompositionContext::root();
        let child_ctx = parent_ctx.child("parent-skill", None);

        let r = execute_skill(
            &NonComposableResolver,
            None,
            "child-skill",
            "do work",
            Some(&child_ctx),
            &SkillContext::default(),
        )
        .await;
        assert!(
            r.output.contains("not composable"),
            "Expected composability error, got: {}",
            r.output
        );
    }

    #[tokio::test]
    async fn composable_skill_allowed_in_nested_context() {
        struct ComposableResolver;
        impl SkillResolver for ComposableResolver {
            fn resolve(&self, name: &str) -> Result<ResolvedSkill, crate::skills::SkillError> {
                Ok(ResolvedSkill {
                    name: name.into(),
                    instructions: "Do composable things.".into(),
                    max_tokens: None,
                    allowed_tools: vec![],
                    execution_context: ExecutionContext::Inline,
                    hooks: crate::skills::hooks::SkillHooks::default(),
                    skill_dir: None,
                    source: SkillSourceKind::Local,
                    success_criteria: Vec::new(),
                    composition: Some(crate::skills::manifest::SkillComposition {
                        composable: true,
                        idempotent: false,
                        side_effects: vec![],
                        max_duration_sec: None,
                        max_depth: None,
                        steps: vec![],
                    }),
                    input_schema: None,
                    output_schema: None,
                    remote_url: None,
                    forward_headers: vec![],
                    required_headers: vec![],
                    aliases: Vec::new(),

                    effort: None,
                    agent_type: None,
                    trust_tier: crate::skills::manifest::TrustTier::Bundled,
                })
            }
            fn available_skills(&self) -> Vec<SkillToolInfo> {
                vec![]
            }
        }

        let parent_ctx = crate::skills::composition::CompositionContext::root();
        let child_ctx = parent_ctx.child("parent-skill", None);

        let r = execute_skill(
            &ComposableResolver,
            None,
            "child-skill",
            "do work",
            Some(&child_ctx),
            &SkillContext::default(),
        )
        .await;
        // Should succeed (inline injection)
        assert!(
            r.output.contains("Do composable things"),
            "Expected skill output, got: {}",
            r.output
        );
    }

    #[tokio::test]
    async fn depth_limit_blocks_deeply_nested() {
        struct AnyResolver;
        impl SkillResolver for AnyResolver {
            fn resolve(&self, name: &str) -> Result<ResolvedSkill, crate::skills::SkillError> {
                Ok(ResolvedSkill {
                    name: name.into(),
                    instructions: "Deep skill.".into(),
                    max_tokens: None,
                    allowed_tools: vec![],
                    execution_context: ExecutionContext::Inline,
                    hooks: crate::skills::hooks::SkillHooks::default(),
                    skill_dir: None,
                    source: SkillSourceKind::Local,
                    success_criteria: Vec::new(),
                    composition: Some(crate::skills::manifest::SkillComposition {
                        composable: true,
                        idempotent: false,
                        side_effects: vec![],
                        max_duration_sec: None,
                        max_depth: None,
                        steps: vec![],
                    }),
                    input_schema: None,
                    output_schema: None,
                    remote_url: None,
                    forward_headers: vec![],
                    required_headers: vec![],
                    aliases: Vec::new(),

                    effort: None,
                    agent_type: None,
                    trust_tier: crate::skills::manifest::TrustTier::Bundled,
                })
            }
            fn available_skills(&self) -> Vec<SkillToolInfo> {
                vec![]
            }
        }

        // Build a context at max depth
        let mut ctx = crate::skills::composition::CompositionContext::root();
        for i in 0..crate::skills::composition::MAX_COMPOSITION_DEPTH {
            ctx = ctx.child(&format!("level-{i}"), None);
        }

        let r = execute_skill(
            &AnyResolver,
            None,
            "too-deep",
            "work",
            Some(&ctx),
            &SkillContext::default(),
        )
        .await;
        assert!(
            r.output.contains("depth"),
            "Expected depth error, got: {}",
            r.output
        );
    }

    #[tokio::test]
    async fn top_level_call_skips_composability_check() {
        // Non-composable skill should work fine at top level (depth=0)
        struct NonComposableResolver;
        impl SkillResolver for NonComposableResolver {
            fn resolve(&self, name: &str) -> Result<ResolvedSkill, crate::skills::SkillError> {
                Ok(ResolvedSkill {
                    name: name.into(),
                    instructions: "Top level only.".into(),
                    max_tokens: None,
                    allowed_tools: vec![],
                    execution_context: ExecutionContext::Inline,
                    hooks: crate::skills::hooks::SkillHooks::default(),
                    skill_dir: None,
                    source: SkillSourceKind::Local,
                    success_criteria: Vec::new(),
                    composition: None,
                    input_schema: None,
                    output_schema: None,
                    remote_url: None,
                    forward_headers: vec![],
                    required_headers: vec![],
                    aliases: Vec::new(),

                    effort: None,
                    agent_type: None,
                    trust_tier: crate::skills::manifest::TrustTier::Bundled,
                })
            }
            fn available_skills(&self) -> Vec<SkillToolInfo> {
                vec![]
            }
        }

        // Root context (depth=0) — composability check should not apply
        let root_ctx = crate::skills::composition::CompositionContext::root();
        let r = execute_skill(
            &NonComposableResolver,
            None,
            "my-skill",
            "work",
            Some(&root_ctx),
            &SkillContext::default(),
        )
        .await;
        assert!(
            !r.output.contains("not composable"),
            "Root call should not check composability"
        );
        assert!(
            r.output.contains("Top level only"),
            "Expected skill output, got: {}",
            r.output
        );
    }

    #[tokio::test]
    async fn input_schema_validation_blocks_invalid_args() {
        struct SchemaResolver;
        impl SkillResolver for SchemaResolver {
            fn resolve(&self, name: &str) -> Result<ResolvedSkill, crate::skills::SkillError> {
                Ok(ResolvedSkill {
                    name: name.into(),
                    instructions: "Schema skill.".into(),
                    max_tokens: None,
                    allowed_tools: vec![],
                    execution_context: ExecutionContext::Inline,
                    hooks: crate::skills::hooks::SkillHooks::default(),
                    skill_dir: None,
                    source: SkillSourceKind::Local,
                    success_criteria: Vec::new(),
                    composition: None,
                    input_schema: Some(serde_json::json!({
                        "properties": {
                            "target_path": { "type": "string" }
                        },
                        "required": ["target_path"]
                    })),
                    output_schema: None,
                    remote_url: None,
                    forward_headers: vec![],
                    required_headers: vec![],
                    aliases: Vec::new(),

                    effort: None,
                    agent_type: None,
                    trust_tier: crate::skills::manifest::TrustTier::Bundled,
                })
            }
            fn available_skills(&self) -> Vec<SkillToolInfo> {
                vec![]
            }
        }

        // The execute_skill builds args as {"task": "..."}, which won't have "target_path"
        let r = execute_skill(
            &SchemaResolver,
            None,
            "schema-skill",
            "do stuff",
            None,
            &SkillContext::default(),
        )
        .await;
        assert!(
            r.output.contains("validation failed"),
            "Expected validation error, got: {}",
            r.output
        );
    }

    // ─── Pipeline execution tests ────────────────────────────────────────────

    /// Resolver that supports pipeline execution: a "pipeline-skill" with two steps
    /// that resolve to "step-a" and "step-b".
    struct PipelineResolver;
    impl SkillResolver for PipelineResolver {
        fn resolve(&self, name: &str) -> Result<ResolvedSkill, crate::skills::SkillError> {
            match name {
                "pipeline-skill" => Ok(ResolvedSkill {
                    name: name.into(),
                    instructions: "This is a pipeline skill.".into(),
                    max_tokens: None,
                    allowed_tools: vec![],
                    execution_context: ExecutionContext::Inline,
                    hooks: crate::skills::hooks::SkillHooks::default(),
                    skill_dir: None,
                    source: SkillSourceKind::Local,
                    success_criteria: Vec::new(),
                    composition: Some(crate::skills::manifest::SkillComposition {
                        composable: false,
                        idempotent: false,
                        side_effects: vec![],
                        max_duration_sec: Some(300),
                        max_depth: None,
                        steps: vec![
                            crate::skills::manifest::PipelineStep {
                                skill: "step-a".into(),
                                label: Some("Analyze".into()),
                                timeout_sec: None,
                                required: true,
                            },
                            crate::skills::manifest::PipelineStep {
                                skill: "step-b".into(),
                                label: Some("Build".into()),
                                timeout_sec: None,
                                required: true,
                            },
                        ],
                    }),
                    input_schema: None,
                    output_schema: None,
                    remote_url: None,
                    forward_headers: vec![],
                    required_headers: vec![],
                    aliases: Vec::new(),
                    effort: None,
                    agent_type: None,
                    trust_tier: crate::skills::manifest::TrustTier::Bundled,
                }),
                "step-a" | "step-b" => Ok(ResolvedSkill {
                    name: name.into(),
                    instructions: format!("Instructions for {name}."),
                    max_tokens: None,
                    allowed_tools: vec![],
                    execution_context: ExecutionContext::Inline,
                    hooks: crate::skills::hooks::SkillHooks::default(),
                    skill_dir: None,
                    source: SkillSourceKind::Local,
                    success_criteria: Vec::new(),
                    composition: Some(crate::skills::manifest::SkillComposition {
                        composable: true,
                        idempotent: true,
                        side_effects: vec![],
                        max_duration_sec: None,
                        max_depth: None,
                        steps: vec![],
                    }),
                    input_schema: None,
                    output_schema: None,
                    remote_url: None,
                    forward_headers: vec![],
                    required_headers: vec![],
                    aliases: Vec::new(),
                    effort: None,
                    agent_type: None,
                    trust_tier: crate::skills::manifest::TrustTier::Bundled,
                }),
                _ => Err(crate::skills::SkillError::NotFound(format!(
                    "unknown skill: {name}"
                ))),
            }
        }
        fn available_skills(&self) -> Vec<SkillToolInfo> {
            vec![]
        }
    }

    #[tokio::test(start_paused = true)]
    async fn pipeline_enforces_depth_and_deadline_at_both_entrypoints() {
        use crate::skills::composition::CompositionContext;
        struct BudgetResolver(u32, Option<u32>, Option<u32>);
        #[async_trait::async_trait]
        impl SkillResolver for BudgetResolver {
            fn available_skills(&self) -> Vec<SkillToolInfo> {
                vec![]
            }
            fn resolve(&self, name: &str) -> Result<ResolvedSkill, crate::skills::SkillError> {
                let mut skill = PipelineResolver.resolve(name)?;
                if name == "pipeline-skill" {
                    let composition = skill.composition.as_mut().unwrap();
                    composition.max_depth = Some(self.0);
                    composition.max_duration_sec = self.1;
                    composition.steps[1].timeout_sec = self.2;
                }
                Ok(skill)
            }
            async fn resolve_for_execution(
                &self,
                name: &str,
            ) -> Result<ResolvedSkill, crate::skills::SkillError> {
                if name == "step-b" {
                    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                }
                self.resolve(name)
            }
        }
        for (budget, elapsed, success) in [
            (BudgetResolver(1, None, None), 0, false),
            (BudgetResolver(2, None, None), 5, true),
            (BudgetResolver(2, Some(2), Some(9)), 2, false),
            (BudgetResolver(2, Some(9), Some(1)), 1, false),
        ] {
            for root in [None, Some(CompositionContext::root())] {
                let start = tokio::time::Instant::now();
                let result = execute_skill_direct(
                    &budget,
                    None,
                    "pipeline-skill",
                    "work",
                    root.as_ref(),
                    &SkillContext::default(),
                )
                .await;
                assert_eq!(result.success, success, "{}", result.output);
                assert_eq!(result.activation.is_some(), success);
                if elapsed == 0 {
                    assert_eq!(result.disposition, ToolCallDisposition::Rejected);
                }
                assert_eq!(start.elapsed(), std::time::Duration::from_secs(elapsed));
            }
        }
    }

    #[tokio::test]
    async fn cancellation_stops_an_inflight_remote_step_and_rejects_pending_calls() {
        use tokio::io::AsyncReadExt;
        use tokio_util::sync::CancellationToken;

        struct RemoteStep(String, std::sync::Mutex<Vec<String>>);
        impl SkillResolver for RemoteStep {
            fn resolve(&self, name: &str) -> Result<ResolvedSkill, crate::skills::SkillError> {
                self.1.lock().unwrap().push(name.to_owned());
                let mut skill = PipelineResolver.resolve(name)?;
                if name == "pipeline-skill" {
                    skill.composition.as_mut().unwrap().steps[0].required = false;
                } else {
                    skill.remote_url = Some(self.0.clone());
                }
                Ok(skill)
            }
            fn available_skills(&self) -> Vec<SkillToolInfo> {
                vec![]
            }
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let resolver = RemoteStep(
            format!("http://{}/run", listener.local_addr().unwrap()),
            Default::default(),
        );
        let cancel = Arc::new(CancellationToken::new());
        let ctx = SkillContext {
            cancellation: Some(cancel.clone()),
            ..Default::default()
        };
        let calls = ["pipeline-skill", "step-b"].map(|name| {
            serde_json::json!({
                "id": name, "function":{"name":"skill","arguments":{"skill_name":name}}
            })
        });
        let run = partition_and_execute_skills(&calls, &resolver, None, None, None, &ctx);
        // Cancel only after observing a real HTTP request. Keep the socket
        // open so cancellation must interrupt the wait for a response.
        let blocked_peer = async {
            let (mut peer, _) = listener.accept().await.unwrap();
            let mut method = [0; 4];
            peer.read_exact(&mut method).await.unwrap();
            assert_eq!(&method, b"POST");
            cancel.cancel();
            std::future::pending::<()>().await;
        };
        let (results, remaining, activation) = tokio::select! {
            _ = blocked_peer => unreachable!(),
            result = tokio::time::timeout(std::time::Duration::from_secs(5), run) =>
                result.expect("cancellation must interrupt the active request"),
        };
        assert!(cancel.is_cancelled());
        assert_eq!(*resolver.1.lock().unwrap(), ["pipeline-skill", "step-a"]);
        assert!(remaining.is_empty() && activation.is_none());
        assert_eq!(results.len(), 2);
        assert!(
            results
                .iter()
                .all(|r| !r.ok && !r.result.contains("<skill-loaded"))
        );
        assert!(results[0].result.contains("partial effects"));
        assert_eq!(results[0].disposition, ToolCallDisposition::Unknown);
        assert_eq!(results[1].disposition, ToolCallDisposition::Rejected);
    }

    #[tokio::test]
    async fn optional_step_failure_allows_progress_without_certifying_the_pipeline() {
        struct Partial;
        impl SkillResolver for Partial {
            fn resolve(&self, name: &str) -> Result<ResolvedSkill, crate::skills::SkillError> {
                let mut skill = PipelineResolver.resolve(name)?;
                if let Some(first) = skill.composition.as_mut().and_then(|c| c.steps.first_mut()) {
                    first.skill = "unavailable".into();
                    first.required = false;
                }
                Ok(skill)
            }
            fn available_skills(&self) -> Vec<SkillToolInfo> {
                vec![]
            }
        }
        let result = execute_skill(
            &Partial,
            None,
            "pipeline-skill",
            "work",
            None,
            &SkillContext::default(),
        )
        .await;
        assert!(
            result.output.contains("Instructions for step-b"),
            "{}",
            result.output
        );
        assert!(!result.succeeded());
        assert!(result.activation.is_none());
    }

    #[tokio::test]
    async fn pipeline_fork_identity_is_stable_and_scoped_to_each_step() {
        struct Workflow;
        impl SkillResolver for Workflow {
            fn resolve(&self, name: &str) -> Result<ResolvedSkill, crate::skills::SkillError> {
                let mut skill = PipelineResolver.resolve(name)?;
                if name != "pipeline-skill" {
                    skill.execution_context = ExecutionContext::Fork;
                }
                Ok(skill)
            }
            fn available_skills(&self) -> Vec<SkillToolInfo> {
                vec![]
            }
        }
        let recording = Arc::new(RecordingFork::default());
        let executor: Arc<dyn SkillExecutor> = recording.clone();
        let mut ctx = SkillContext::default();
        for id in ["first", "first", "next"] {
            ctx.set_invocation_id(id);
            let result = execute_skill(
                &Workflow,
                Some(&executor),
                "pipeline-skill",
                "run it",
                None,
                &ctx,
            )
            .await;
            assert!(result.succeeded(), "{}", result.output);
        }
        let ids = recording.0.lock().unwrap();
        assert_eq!(ids.len(), 6);
        assert_ne!(ids[0], ids[1]);
        assert_eq!(ids[..2], ids[2..4]);
        assert!(ids[4..].iter().all(|id| !ids[..2].contains(id)));
    }

    #[tokio::test]
    async fn pipeline_executes_all_steps_sequentially() {
        let resolver = PipelineResolver;
        let r = execute_skill(
            &resolver,
            None,
            "pipeline-skill",
            "run it",
            None,
            &SkillContext::default(),
        )
        .await;
        assert!(
            r.output.contains("all 2 steps completed"),
            "Expected pipeline completion, got: {}",
            r.output
        );
        assert!(
            r.output.contains("Step: Analyze"),
            "Should contain step-a label"
        );
        assert!(
            r.output.contains("Step: Build"),
            "Should contain step-b label"
        );
        assert!(
            r.output.contains("Instructions for step-a"),
            "Should contain step-a output"
        );
        assert!(
            r.output.contains("Instructions for step-b"),
            "Should contain step-b output"
        );
        assert!(r.activation.is_some());
        assert_eq!(
            r.verification
                .as_ref()
                .map(|outcome| outcome.all_required_passed),
            Some(true)
        );
    }

    #[tokio::test]
    async fn pipeline_threads_output_between_steps() {
        let resolver = PipelineResolver;
        let r = execute_skill(
            &resolver,
            None,
            "pipeline-skill",
            "check threading",
            None,
            &SkillContext::default(),
        )
        .await;
        // Step B should receive step A's output threaded in
        assert!(
            r.output.contains("Previous step output"),
            "Expected output threading between steps"
        );
    }

    #[tokio::test]
    async fn pipeline_stops_on_required_step_failure() {
        struct FailingPipelineResolver;
        impl SkillResolver for FailingPipelineResolver {
            fn resolve(&self, name: &str) -> Result<ResolvedSkill, crate::skills::SkillError> {
                match name {
                    "fail-pipeline" => Ok(ResolvedSkill {
                        name: name.into(),
                        instructions: "Pipeline.".into(),
                        max_tokens: None,
                        allowed_tools: vec![],
                        execution_context: ExecutionContext::Inline,
                        hooks: crate::skills::hooks::SkillHooks::default(),
                        skill_dir: None,
                        source: SkillSourceKind::Local,
                        success_criteria: Vec::new(),
                        composition: Some(crate::skills::manifest::SkillComposition {
                            composable: false,
                            idempotent: false,
                            side_effects: vec![],
                            max_duration_sec: None,
                            max_depth: None,
                            steps: vec![
                                crate::skills::manifest::PipelineStep {
                                    skill: "ok-step".into(),
                                    label: None,
                                    timeout_sec: None,
                                    required: true,
                                },
                                crate::skills::manifest::PipelineStep {
                                    skill: "missing-step".into(),
                                    label: None,
                                    timeout_sec: None,
                                    required: true,
                                },
                                crate::skills::manifest::PipelineStep {
                                    skill: "never-reached".into(),
                                    label: None,
                                    timeout_sec: None,
                                    required: true,
                                },
                            ],
                        }),
                        input_schema: None,
                        output_schema: None,
                        remote_url: None,
                        forward_headers: vec![],
                        required_headers: vec![],
                        aliases: Vec::new(),
                        effort: None,
                        agent_type: None,
                        trust_tier: crate::skills::manifest::TrustTier::Bundled,
                    }),
                    "ok-step" => Ok(ResolvedSkill {
                        name: name.into(),
                        instructions: "OK step.".into(),
                        max_tokens: None,
                        allowed_tools: vec![],
                        execution_context: ExecutionContext::Inline,
                        hooks: crate::skills::hooks::SkillHooks::default(),
                        skill_dir: None,
                        source: SkillSourceKind::Local,
                        success_criteria: Vec::new(),
                        composition: Some(crate::skills::manifest::SkillComposition {
                            composable: true,
                            idempotent: true,
                            side_effects: vec![],
                            max_duration_sec: None,
                            max_depth: None,
                            steps: vec![],
                        }),
                        input_schema: None,
                        output_schema: None,
                        remote_url: None,
                        forward_headers: vec![],
                        required_headers: vec![],
                        aliases: Vec::new(),
                        effort: None,
                        agent_type: None,
                        trust_tier: crate::skills::manifest::TrustTier::Bundled,
                    }),
                    _ => Err(crate::skills::SkillError::NotFound(format!(
                        "unknown skill: {name}"
                    ))),
                }
            }
            fn available_skills(&self) -> Vec<SkillToolInfo> {
                vec![]
            }
        }

        let resolver = FailingPipelineResolver;
        let r = execute_skill(
            &resolver,
            None,
            "fail-pipeline",
            "test",
            None,
            &SkillContext::default(),
        )
        .await;
        assert!(!r.success && r.activation.is_none());
        // The missing-step should fail resolution, and never-reached should not appear
        assert!(
            !r.output.contains("never-reached"),
            "Pipeline should stop before 3rd step"
        );
        assert!(
            r.output.contains("Failed to load skill"),
            "Should show load failure"
        );
    }

    #[tokio::test]
    async fn pipeline_failure_sets_success_false() {
        // Run an actual pipeline skill with a required step that fails to resolve.
        // execute_pipeline must return success=false and no sentinel tag.
        struct FailPipelineResolver2;
        impl SkillResolver for FailPipelineResolver2 {
            fn resolve(&self, name: &str) -> Result<ResolvedSkill, crate::skills::SkillError> {
                match name {
                    "fail-pipeline2" => Ok(ResolvedSkill {
                        name: name.into(),
                        instructions: "Pipeline.".into(),
                        max_tokens: None,
                        allowed_tools: vec![],
                        execution_context: ExecutionContext::Inline,
                        hooks: crate::skills::hooks::SkillHooks::default(),
                        skill_dir: None,
                        source: SkillSourceKind::Local,
                        success_criteria: vec![],
                        composition: Some(crate::skills::manifest::SkillComposition {
                            composable: false,
                            idempotent: false,
                            side_effects: vec![],
                            max_duration_sec: None,
                            max_depth: None,
                            steps: vec![crate::skills::manifest::PipelineStep {
                                skill: "missing-step".into(),
                                label: None,
                                timeout_sec: None,
                                required: true,
                            }],
                        }),
                        input_schema: None,
                        output_schema: None,
                        remote_url: None,
                        forward_headers: vec![],
                        required_headers: vec![],
                        aliases: vec![],
                        effort: None,
                        agent_type: None,
                        trust_tier: crate::skills::manifest::TrustTier::Bundled,
                    }),
                    _ => Err(crate::skills::SkillError::NotFound(format!(
                        "unknown skill: {name}"
                    ))),
                }
            }
            fn available_skills(&self) -> Vec<SkillToolInfo> {
                vec![]
            }
        }
        let r = execute_skill(
            &FailPipelineResolver2,
            None,
            "fail-pipeline2",
            "test",
            None,
            &SkillContext::default(),
        )
        .await;
        assert!(
            !r.success,
            "Pipeline with required failing step must have success=false"
        );
        assert!(
            !r.output.contains("<skill-loaded"),
            "Sentinel tag must not appear for failed pipeline, got: {}",
            r.output
        );
    }

    #[tokio::test]
    async fn pipeline_success_sets_success_true_and_appends_sentinel() {
        use crate::skills::manifest::{PipelineStep, SkillComposition};
        struct TwoStepResolver;
        impl SkillResolver for TwoStepResolver {
            fn resolve(&self, name: &str) -> Result<ResolvedSkill, crate::skills::SkillError> {
                match name {
                    "pipeline-two" => Ok(ResolvedSkill {
                        name: name.into(),
                        instructions: "Pipeline.".into(),
                        max_tokens: None,
                        allowed_tools: vec![],
                        execution_context: ExecutionContext::Inline,
                        hooks: crate::skills::hooks::SkillHooks::default(),
                        skill_dir: None,
                        source: SkillSourceKind::Local,
                        success_criteria: vec![],
                        composition: Some(SkillComposition {
                            composable: false,
                            idempotent: false,
                            side_effects: vec![],
                            max_duration_sec: None,
                            max_depth: None,
                            steps: vec![
                                PipelineStep {
                                    skill: "step-a".into(),
                                    label: Some("A".into()),
                                    required: true,
                                    timeout_sec: None,
                                },
                                PipelineStep {
                                    skill: "step-b".into(),
                                    label: Some("B".into()),
                                    required: true,
                                    timeout_sec: None,
                                },
                            ],
                        }),
                        input_schema: None,
                        output_schema: None,
                        remote_url: None,
                        forward_headers: vec![],
                        required_headers: vec![],
                        aliases: vec![],
                        effort: None,
                        agent_type: None,
                        trust_tier: crate::skills::manifest::TrustTier::Bundled,
                    }),
                    "step-a" | "step-b" => Ok(ResolvedSkill {
                        name: name.into(),
                        instructions: format!("Instructions for {name}."),
                        max_tokens: None,
                        allowed_tools: vec![],
                        execution_context: ExecutionContext::Inline,
                        hooks: crate::skills::hooks::SkillHooks::default(),
                        skill_dir: None,
                        source: SkillSourceKind::Local,
                        success_criteria: vec![],
                        composition: Some(SkillComposition {
                            composable: true,
                            idempotent: false,
                            side_effects: vec![],
                            max_duration_sec: None,
                            max_depth: None,
                            steps: vec![],
                        }),
                        input_schema: None,
                        output_schema: None,
                        remote_url: None,
                        forward_headers: vec![],
                        required_headers: vec![],
                        aliases: vec![],
                        effort: None,
                        agent_type: None,
                        trust_tier: crate::skills::manifest::TrustTier::Bundled,
                    }),
                    _ => Err(crate::skills::SkillError::NotFound(format!(
                        "unknown skill: {name}"
                    ))),
                }
            }
            fn available_skills(&self) -> Vec<SkillToolInfo> {
                vec![]
            }
        }
        let tool_calls = vec![serde_json::json!({
            "id": "call_1",
            "function": { "name": "skill", "arguments": "{\"skill_name\": \"pipeline-two\"}" }
        })];
        let (results, _, _) = partition_and_execute_skills(
            &tool_calls,
            &TwoStepResolver,
            None,
            None,
            None,
            &SkillContext::default(),
        )
        .await;
        assert_eq!(results.len(), 1);
        assert!(
            results[0]
                .result
                .contains("<skill-loaded name=\"pipeline-two\"/>"),
            "Successful pipeline must have sentinel tag, got: {}",
            results[0].result
        );
        assert!(
            results[0].result.contains("all 2 steps completed"),
            "Expected completion message, got: {}",
            results[0].result
        );
    }

    #[tokio::test]
    async fn pipeline_steps_parsed_from_yaml() {
        let skill_md = r#"---
name: my-pipeline
description: "Test pipeline"
composition:
  steps:
    - skill: analyze
      label: "Step 1"
      timeout_sec: 60
    - skill: fix
      required: false
---
Run the pipeline.
"#;
        let (manifest, _body) = crate::skills::loader::parse_skill_md(skill_md).unwrap();
        let comp = manifest.composition.unwrap();
        assert_eq!(comp.steps.len(), 2);
        assert_eq!(comp.steps[0].skill, "analyze");
        assert_eq!(comp.steps[0].label.as_deref(), Some("Step 1"));
        assert_eq!(comp.steps[0].timeout_sec, Some(60));
        assert!(comp.steps[0].required); // default true
        assert_eq!(comp.steps[1].skill, "fix");
        assert!(!comp.steps[1].required);
    }

    #[tokio::test]
    async fn max_depth_parsed_from_yaml() {
        let skill_md = r#"---
name: deep-skill
description: "Skill with custom depth"
composition:
  composable: true
  max_depth: 5
---
Deep nesting allowed.
"#;
        let (manifest, _body) = crate::skills::loader::parse_skill_md(skill_md).unwrap();
        let comp = manifest.composition.unwrap();
        assert_eq!(comp.max_depth, Some(5));
    }

    #[tokio::test]
    async fn max_depth_defaults_to_none() {
        let skill_md = r#"---
name: normal-skill
description: "No custom depth"
composition:
  composable: true
---
Normal.
"#;
        let (manifest, _body) = crate::skills::loader::parse_skill_md(skill_md).unwrap();
        let comp = manifest.composition.unwrap();
        assert_eq!(comp.max_depth, None);
    }

    #[test]
    fn selected_skill_names_from_tool_calls_extracts_skill_only_calls() {
        let tool_calls = vec![
            serde_json::json!({
                "function": {
                    "name": "skill",
                    "arguments": "{\"skill_name\": \"alpha\"}"
                }
            }),
            serde_json::json!({
                "function": {
                    "name": "bash",
                    "arguments": "{}"
                }
            }),
            serde_json::json!({
                "function": {
                    "name": "skill",
                    "arguments": {"skill_name": "beta"}
                }
            }),
        ];
        assert_eq!(
            selected_skill_names_from_tool_calls(&tool_calls),
            vec!["alpha".to_string(), "beta".to_string()]
        );
    }

    /// audit-A4: remote_skill_http_client must have connect_timeout and timeout.
    /// Remote skill URLs are attacker-controllable via skill manifests — without
    /// a timeout, a malicious skill server hangs the agent loop forever.
    /// This test proves the timeout fires against a real black-hole server.
    #[tokio::test]
    async fn remote_skill_client_times_out_on_unresponsive_server() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let _server = tokio::spawn(async move {
            loop {
                let (sock, _) = listener.accept().await.unwrap();
                tokio::spawn(async move {
                    tokio::time::sleep(std::time::Duration::from_secs(300)).await;
                    drop(sock);
                });
            }
        });

        // Use a test-only build of the same client with 200ms timeout so the
        // black-hole behaviour surfaces within the per-case budget. Production
        // `remote_skill_http_client()` keeps its 30s timeout.
        let client = build_remote_skill_http_client(
            std::time::Duration::from_millis(500),
            std::time::Duration::from_millis(200),
        );
        let start = std::time::Instant::now();
        let result = client
            .get(format!("http://{addr}/v1/skill/invoke"))
            .send()
            .await;
        let elapsed = start.elapsed();

        assert!(result.is_err(), "should fail with timeout, got: {result:?}");
        assert!(
            elapsed < std::time::Duration::from_secs(60),
            "should time out well before 60s, took {elapsed:?}"
        );
    }
}
