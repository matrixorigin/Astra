//! Context pipeline Bind phase — resolve planned sections into concrete content.
//!
//! Each `bind_*` function takes a `PlannedSection` + relevant source data
//! and returns a `BoundSection`. The runtime pre-fetches external data before
//! entering core, so binding is a pure in-memory transform.

use std::cmp::Ordering;
use std::collections::HashSet;
use std::time::Instant;

use serde_json::Value;

use crate::context_assembly_trace::MemoryInjection;
use crate::context_planner::ContextPlan;
use crate::context_sources::{ContextSources, MemoryEntry};
use crate::section_types::{
    BYTES_PER_TOKEN_ESTIMATE, BoundSection, PlannedSection, SectionArtifact, SectionKind,
    estimate_text_tokens, text_token_units,
};
use crate::working_memory::WorkingMemoryState;

const PROFILE_CURSOR_HINT: &str =
    "\nMore preferences available. Use this ID as the profile cursor if needed.";
const MEMORY_SECTION_HEADER: &str = "## User Memories\n";
/// Includes IDs, labels and the cursor hint. Working notes share the outer
/// section budget but never enlarge the optional session index.
const SESSION_INDEX_TOKENS: usize = 768;
const INDEX_BODY_UNITS: usize =
    SESSION_INDEX_TOKENS * BYTES_PER_TOKEN_ESTIMATE - MEMORY_SECTION_HEADER.len();

/// Result of the Bind phase.
#[derive(Debug)]
pub struct ContextBound {
    pub sections: Vec<BoundSection>,
    pub messages: Vec<Value>,
    pub tool_schemas: Vec<Value>,
}

/// Execute the full Bind phase: resolve all planned sections into concrete content.
pub fn bind_all(plan: &ContextPlan, sources: &ContextSources<'_>) -> ContextBound {
    let (sections, _) = bind_sections(plan, sources);

    // Messages come from TurnState
    astra_core::history_work::record_serialized_value(
        astra_core::history_work::HistoryWorkSite::ContextBinding,
        &sources.turn.messages,
    );
    let messages = sources.turn.messages.clone();

    // Tool schemas from AgentContext
    astra_core::history_work::record_serialized_value(
        astra_core::history_work::HistoryWorkSite::ContextBinding,
        &sources.agent.tool_schemas,
    );
    let tool_schemas = sources.agent.tool_schemas.clone();

    ContextBound {
        sections,
        messages,
        tool_schemas,
    }
}

/// Bind only planned sections without cloning the conversation or tool
/// working sets. Used by bind-aware planning to measure a candidate before
/// the final wire view is materialized.
pub(crate) fn bind_sections(
    plan: &ContextPlan,
    sources: &ContextSources<'_>,
) -> (Vec<BoundSection>, Vec<MemoryInjection>) {
    let mut memories = Vec::new();
    let sections = plan
        .sections
        .iter()
        .map(|planned| bind_section(planned, sources, &mut memories))
        .collect();
    (sections, memories)
}

/// Bind a single section based on its kind.
fn bind_section(
    planned: &PlannedSection,
    sources: &ContextSources<'_>,
    memories: &mut Vec<MemoryInjection>,
) -> BoundSection {
    let start = Instant::now();
    let content = match planned.kind {
        SectionKind::Identity => bind_identity(sources),
        SectionKind::Constraints => bind_constraints(sources),
        SectionKind::SelfModel => bind_self_model(sources),
        SectionKind::ProjectContext => bind_project_context(sources),
        SectionKind::DeferredTools => bind_deferred_tools(sources),
        SectionKind::AvailableSkills => bind_available_skills(sources),
        SectionKind::Skills => bind_skills(sources),
        SectionKind::Memory => {
            let (text, selected) = bind_memory(planned, sources);
            *memories = selected;
            text
        }
        SectionKind::WorkingMemory => bind_working_memory(sources),
        // Conversation history is serialized as provider messages, not as a
        // separate text section.
        SectionKind::History => String::new(),
        SectionKind::RuntimeIdentity => bind_runtime_identity(sources),
        SectionKind::RuntimeVolatile => bind_runtime_volatile(sources),
    };
    let actual_tokens = estimate_tokens(&content);
    let latency = start.elapsed();

    BoundSection {
        plan: planned.clone(),
        artifact: SectionArtifact::from_text(planned.kind, content),
        actual_tokens,
        bind_latency: latency,
    }
}

/// Bind identity section from static sections (Global scope).
fn bind_identity(sources: &ContextSources<'_>) -> String {
    let mut text = String::new();
    text.push_str(&sources.statics.core_rules.text);
    text.push('\n');
    text.push_str(&sources.statics.safety.text);
    text.push('\n');
    text.push_str(&sources.statics.planning_protocol.text);
    text.push('\n');
    text.push_str(&sources.statics.coding_discipline.text);
    text.push('\n');
    text.push_str(&sources.statics.turn_discipline.text);
    text.push('\n');
    text.push_str(&sources.statics.plan_execution.text);
    text
}

/// Bind constraints section (Global scope).
fn bind_constraints(sources: &ContextSources<'_>) -> String {
    let mut text = String::new();
    text.push_str(&sources.statics.output_format.text);
    text.push('\n');
    text.push_str(&sources.statics.tool_error_recovery.text);
    text
}

/// Bind self-model from session context.
fn bind_self_model(sources: &ContextSources<'_>) -> String {
    sources.session.self_model.clone().unwrap_or_default()
}

/// Bind project-level session context — cross-session project summaries.
fn bind_project_context(sources: &ContextSources<'_>) -> String {
    let ctx = &sources.session.project_context;

    if ctx.is_empty() {
        return String::new();
    }
    format!(
        "## Cross-Session Project Context\n\
         Below are summaries of recent sessions in this project. \
         Use them for continuity — avoid re-asking questions already answered.\n\n\
         {ctx}"
    )
}

/// Bind the current deferred-tools discovery block. The planner places this
/// section in the admitted capability epoch; a changed admission surface
/// naturally changes the stable prefix and starts a new cache epoch.
fn bind_deferred_tools(sources: &ContextSources<'_>) -> String {
    sources.session.deferred_tools_block.clone()
}

/// Bind the session-stable available-skills catalog block.
fn bind_available_skills(sources: &ContextSources<'_>) -> String {
    sources.session.skill_listing_block.clone()
}

/// Bind active skills.
fn bind_skills(sources: &ContextSources<'_>) -> String {
    if sources.turn.active_skills.is_empty() {
        return String::new();
    }
    format!("Active skills: {}", sources.turn.active_skills.join(", "))
}

/// Bind memory entries that the runtime retrieved before entering core.
fn bind_memory(
    planned: &PlannedSection,
    sources: &ContextSources<'_>,
) -> (String, Vec<MemoryInjection>) {
    // The estimator rounds down once for the entire rendered section.
    let budget = (planned.estimated_tokens as usize)
        .saturating_mul(BYTES_PER_TOKEN_ESTIMATE)
        .saturating_add(BYTES_PER_TOKEN_ESTIMATE - 1)
        .saturating_sub(MEMORY_SECTION_HEADER.len());
    if budget == 0 || sources.external.memory_entries.is_empty() {
        return Default::default();
    }

    // Sort borrowed entries rather than cloning every memory payload. The
    // planner already bounds what can reach the prompt; cloning the complete
    // candidate set here made each long-session bind pay an avoidable
    // history-sized allocation before that budget was applied.
    let mut entries = sources.external.memory_entries.iter().collect::<Vec<_>>();
    // The final section may be smaller than the retrieval budget. Preserve
    // the omission notice before ranking records, regardless of their score.
    entries.sort_by(|a, b| {
        b.is_inventory_notice()
            .cmp(&a.is_inventory_notice())
            .then_with(|| {
                // Keep the small index in page order even when compaction
                // contributes higher-scored results from another retrieval.
                match (a.index_layer(), b.index_layer()) {
                    (Some(a), Some(b)) => a.cmp(&b),
                    (Some(_), None) => Ordering::Less,
                    (None, Some(_)) => Ordering::Greater,
                    (None, None) => compare_score_desc(a.relevance_score, b.relevance_score)
                        .then_with(|| b.freshness_turn.cmp(&a.freshness_turn))
                        .then_with(|| a.content_hash.cmp(&b.content_hash)),
                }
            })
    });

    // Keep the highest-ranked copy of each saved ID. Only anonymous entries
    // use the text hash: distinct notes can have identical excerpts.
    let mut saved = HashSet::new();
    let mut anonymous = HashSet::new();
    entries.retain(|entry| {
        !entry.content.trim().is_empty()
            && match entry.memory_id.as_deref() {
                Some(id) => saved.insert(id),
                None => anonymous.insert(entry.content_hash),
            }
    });

    let (section, memories, omitted) = render_memory(&entries, budget, None);
    if omitted
        && !entries
            .first()
            .is_some_and(|entry| entry.is_inventory_notice())
    {
        // Only the final bound knows the cost of markers and separators. If
        // it causes the first omission, give the notice the same priority
        // as a retrieval notice and trace only the final selection.
        let notice = MemoryEntry::inventory_notice();
        let (section, memories, _) = render_memory(&entries, budget, Some(&notice));
        return (section, memories);
    }
    (section, memories)
}

fn memory_marker(entry: &MemoryEntry) -> String {
    memory_identity(entry).map_or_else(String::new, |(id, kind)| {
        format!("[Memory evidence id={id} type={kind}]\n")
    })
}

fn text_units(text: &str) -> usize {
    text.chars().map(text_token_units).sum()
}

fn index_weight(entry: &MemoryEntry) -> usize {
    if entry.source.as_deref() == Some(MemoryEntry::TOPIC) {
        1
    } else {
        2
    }
}

/// A character cap alone can spend the whole index on the first few CJK
/// records. Reserve the actual IDs and labels, then share the rest between
/// the bodies. A detailed note gets two shares, a topic gets one. Short
/// records return their unused space to entries that would be clipped.
fn index_body_limit(entries: &[&MemoryEntry], budget: usize, first: bool) -> usize {
    let mut fixed = 0;
    let mut bodies = Vec::new();
    let mut shares = 0;
    for entry in entries.iter().filter(|entry| entry.index_layer().is_some()) {
        let text = entry.content.trim();
        let Some(body) = text.get(entry.preview_range.start..) else {
            continue;
        };
        fixed += text_units(&memory_marker(entry)) + text_units(&text[..entry.preview_range.start]);
        if !first || !bodies.is_empty() {
            fixed += 2;
        }
        // A smaller outer section prioritizes readable bodies. In that
        // case the optional cursor only uses spare room after rendering.
        if entry.profile_cursor && budget == INDEX_BODY_UNITS {
            fixed += text_units(PROFILE_CURSOR_HINT);
        }
        let weight = index_weight(entry);
        shares += weight;
        bodies.push((text_units(body), weight));
    }
    let mut room = budget.saturating_sub(fixed);
    bodies.sort_unstable_by_key(|(size, weight)| size.div_ceil(*weight));
    for (size, weight) in bodies {
        let share = room / shares;
        if size > share * weight {
            // Pathological labels can leave no readable text. The normal
            // priority-based fit is preferable to a page of empty markers.
            return if share >= 2 * text_token_units('…') {
                share
            } else {
                usize::MAX
            };
        }
        room -= size;
        shares -= weight;
    }
    usize::MAX
}

fn render_memory<'a>(
    entries: &[&'a MemoryEntry],
    mut remaining: usize,
    notice: Option<&'a MemoryEntry>,
) -> (String, Vec<MemoryInjection>, bool) {
    let mut section = String::new();
    let mut memories = Vec::new();
    let mut omitted = false;
    let mut has_working = false;
    let mut fallback = None;
    let mut cursor_offset = None;
    let mut profiles = 0;
    let mut index_remaining = INDEX_BODY_UNITS;
    let mut index_limit = None;
    for entry in notice.into_iter().chain(entries.iter().copied()) {
        profiles += usize::from(entry.memory_type.as_deref() == Some("profile"));
        let working = entry.source.as_deref() == Some(MemoryEntry::COMPACTION_WORKING);
        let first = section.is_empty();
        let separator = if first { "" } else { "\n\n" };
        if remaining == 0 {
            omitted |= working;
            continue;
        }
        let marker = memory_marker(entry);
        let marker_units = text_units(&marker);
        let is_index = entry.index_layer().is_some();
        let mut budget = if is_index {
            remaining.min(index_remaining)
        } else {
            remaining
        };
        let content = entry.content.trim();
        let mut shared = false;
        if is_index && let Some(label) = content.get(..entry.preview_range.start) {
            // Calculate once, after the actual omission notice (if any) has
            // spent its share. No upstream page-wide character budget.
            let limit =
                *index_limit.get_or_insert_with(|| index_body_limit(entries, budget, first));
            if limit != usize::MAX {
                let share = separator.len()
                    + marker_units
                    + text_units(label)
                    + limit * index_weight(entry);
                shared = share <= budget;
                budget = budget.min(share);
            }
        }
        let available = budget.saturating_sub(separator.len() + marker_units);
        let (admitted, units) = memory_prefix(content, available);
        let clipped = admitted.len() < content.len();
        omitted |= working && clipped;
        if working && clipped {
            // Prefer a whole working note. Other sources may spend part of
            // this budget but cannot satisfy the working-note fallback.
            if !has_working && fallback.is_none() && admitted.len() > entry.preview_range.start {
                fallback = Some((entry, marker, marker_units));
            }
            continue;
        }
        if clipped && !shared && (!first || entry.is_inventory_notice()) {
            continue;
        }
        // A labelled but incomplete record must not look like the full note.
        // Reserve the ellipsis inside the same budget, outside the source text.
        let mark_partial = clipped && !marker.is_empty();
        let admitted = if mark_partial {
            let mut free = available - units;
            let mut chars = admitted.chars();
            while free < text_token_units('…')
                && let Some(ch) = chars.next_back()
            {
                free += text_token_units(ch);
            }
            chars.as_str()
        } else {
            admitted
        };
        if admitted.len() <= entry.preview_range.start {
            continue;
        }
        has_working |= working;
        append_memory(&mut section, &mut memories, entry, &marker, admitted);
        if mark_partial {
            section.push('…');
        }
        if entry.profile_cursor && (!mark_partial || shared) {
            cursor_offset = Some(section.len());
        }
        let spent = if clipped {
            budget
        } else {
            separator.len() + marker_units + units
        };
        remaining = remaining.saturating_sub(spent);
        if is_index {
            index_remaining = index_remaining.saturating_sub(spent);
        }
    }
    if !has_working && let Some((entry, marker, marker_units)) = fallback {
        let separator = if section.is_empty() { 0 } else { "\n\n".len() };
        let available = remaining.saturating_sub(separator + marker_units + text_token_units('…'));
        let (prefix, used) = memory_prefix(entry.content.trim(), available);
        if prefix.len() > entry.preview_range.start {
            append_memory(&mut section, &mut memories, entry, &marker, prefix);
            section.push('…');
            remaining = available - used;
        }
    }
    // Ranking can place the last profile on the page before an omitted one.
    // Its exclusive cursor would skip that unseen preference.
    if let Some(offset) = cursor_offset
        && memories
            .iter()
            .filter(|m| m.memory_type == "profile")
            .count()
            == profiles
        && text_units(PROFILE_CURSOR_HINT) <= remaining.min(index_remaining)
    {
        section.insert_str(offset, PROFILE_CURSOR_HINT);
    }
    (section, memories, omitted)
}

fn append_memory(
    section: &mut String,
    memories: &mut Vec<MemoryInjection>,
    entry: &MemoryEntry,
    marker: &str,
    admitted: &str,
) {
    section.push_str(if section.is_empty() {
        MEMORY_SECTION_HEADER
    } else {
        "\n\n"
    });
    section.push_str(marker);
    section.push_str(admitted);
    let preview = &entry.preview_range;
    if let Some((id, kind)) = memory_identity(entry)
        && let Some(body) = admitted
            .get(preview.start..preview.end.min(admitted.len()))
            .filter(|body| !body.is_empty())
    {
        let mut note = MemoryInjection::from_excerpt(id, kind, body, entry.relevance_score);
        note.is_topic = entry.source.as_deref() == Some(MemoryEntry::TOPIC);
        memories.push(note);
    }
}

fn memory_identity(entry: &MemoryEntry) -> Option<(&str, &str)> {
    entry
        .memory_id
        .as_deref()
        .zip(entry.memory_type.as_deref())
        .filter(|(id, kind)| !id.trim().is_empty() && !kind.trim().is_empty())
}

fn compare_score_desc(a: f64, b: f64) -> Ordering {
    let a = if a.is_finite() { a } else { f64::NEG_INFINITY };
    let b = if b.is_finite() { b } else { f64::NEG_INFINITY };
    b.partial_cmp(&a).unwrap_or(Ordering::Equal)
}

fn memory_prefix(content: &str, budget: usize) -> (&str, usize) {
    let mut used = 0;
    for (offset, ch) in content.char_indices() {
        let cost = text_token_units(ch);
        if cost > budget - used {
            return (&content[..offset], used);
        }
        used += cost;
    }
    (content, used)
}

/// Bind first-class working memory: goal, decisions, blockers, next action.
fn bind_working_memory(sources: &ContextSources<'_>) -> String {
    sources
        .working_memory
        .map(WorkingMemoryState::render_prompt_section)
        .unwrap_or_default()
}

/// Bind the **session-stable** runtime identity fragments.
///
/// Includes typed CWD/Branch header plus fragments that only
/// change at session boundaries: `system_override` and opt-in
/// `extra_stable_sections` (environment_static from the bridge / adapter
/// edge_profile). Runtime facts whose placement depends on
/// provider cache semantics, including model identity, are injected by the
/// runtime entrypoint before binding. Turn-volatile content —
/// self-awareness, tool-dependent guidance, memoria insights — routes
/// through `RuntimeVolatile` (`bind_runtime_volatile`) so it sits after
/// the Session→None cache marker and doesn't invalidate the prefix.
/// These stable pieces sit in `CacheScope::Session` so Anthropic's
/// per-session cache captures them behind the 2nd cache marker.
///
/// NOTE: `session_id` is deliberately emitted in the **volatile** section
/// (`bind_runtime_volatile`) rather than here. Placing a per-session UUID
/// in the Session-scoped (cacheable) block breaks cross-session prefix
/// sharing — every new session would invalidate the cached prefix even
/// though the cwd/branch/tools are identical.
fn bind_runtime_identity(sources: &ContextSources<'_>) -> String {
    let ep = &sources.session.edge_profile;
    let ext = &sources.external;
    let mut parts = Vec::new();

    // Agent version: compile-time constant, truly session-stable.
    parts.push(format!("Astra v{}", env!("CARGO_PKG_VERSION")));

    // Put the caller-composed stable guidance before session-specific identity
    // facts. OpenAI-compatible providers with automatic prefix caching can
    // reuse a common prefix across sessions only until the first differing
    // byte. CWD, branch, and user are intentionally session-specific;
    // emitting them before the large capability/deferred guidance block used
    // to cap that reusable prefix at roughly 2.3K tokens. The guidance still
    // remains in the same RuntimeIdentity section and therefore keeps the
    // exact Session cache scope and model-visible semantics.
    for section in &ext.extra_stable_sections {
        if !section.text.is_empty() {
            parts.push(section.text.clone());
        }
    }

    // Authenticated user (session-stable: set once at session creation)
    if let Some(ref uid) = sources.session.user_id {
        parts.push(format!("User: {uid}"));
    }

    if let Some(cwd) = &ep.cwd {
        parts.push(format!("CWD: {cwd}"));
    }
    if let Some(branch) = &ep.git_branch {
        parts.push(format!("Branch: {branch}"));
    }

    // A caller override is deliberately last: it remains after canonical
    // runtime facts and stable capability guidance, so an explicit override
    // can still refine them without moving the shared cache prefix behind a
    // session-specific value.
    if let Some(ref text) = ext.system_override {
        parts.push(text.clone());
    }

    // The bridge stable escape hatch is emitted above, before session-varying
    // identity, to keep common guidance reusable across sessions.

    parts.join("\n")
}

/// Bind the **turn-volatile** runtime identity fragments.
///
/// Includes pieces that can change every turn: `effort_hint` (depends on
/// the active skill), `plan_context` (resume hint), `tool_guidance` (uses
/// current conversation length), and `extra_dynamic_sections` (bridge
/// escape hatch — session anchor, feedback rules, memoria insights that
/// update each turn). These sit in `CacheScope::None` so turn-to-turn
/// drift does not invalidate the cached session prefix.
fn bind_runtime_volatile(sources: &ContextSources<'_>) -> String {
    let ext = &sources.external;
    let mut parts = Vec::new();

    // Session UUID is *not* emitted to the prompt. It used to ride the
    // volatile lane ("Session: <uuid>\n" = ~45c/turn) so it wouldn't
    // invalidate the cached session prefix, but no prompt fragment
    // instructs the model to read or cite the UUID — it was pure
    // operator decoration for LLM-side logs. We already journal
    // session_id at the transport layer; paying ~45c every turn for a
    // value the model never references is net loss. If a downstream
    // audit mechanism ever needs it visible to the model, reintroduce
    // here (keep volatile-only, never stable).
    if let Some(ref text) = ext.effort_hint {
        parts.push(text.clone());
    }
    if let Some(ref text) = ext.plan_context {
        parts.push(text.clone());
    }
    if let Some(ref text) = ext.tool_guidance {
        parts.push(text.clone());
    }
    // Bridge escape hatch: pre-built per-turn dynamic sections (session
    // anchor, feedback rules, memoria insights, etc.). Appended verbatim
    // in caller order so the bridge's legacy composition can be replicated
    // without adding 10 more typed fields.
    for section in &ext.extra_dynamic_sections {
        if !section.text.is_empty() {
            parts.push(section.text.clone());
        }
    }

    parts.join("\n")
}

/// Rough token estimate: ~4 bytes per token.
fn estimate_tokens(s: &str) -> u32 {
    estimate_text_tokens(s)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::context_planner::plan_turn;
    use crate::context_sources::*;
    use crate::microcompact::ProviderCacheStrategy;
    use crate::pipeline_config::ProviderCachePolicy;
    use crate::pipeline_stats::PipelineStats;
    use crate::recovery_state::RecoveryState;
    use crate::section_types::{CacheScope, PromptSection};
    use crate::session_latches::SessionLatches;
    use crate::token_accounting::TokenAccounting;
    use crate::working_memory::WorkingMemoryState;

    struct TestSources {
        statics: StaticSections,
        agent: AgentContext,
        latches: SessionLatches,
        session: SessionContext,
        turn: TurnState,
        external: ExternalSources,
        working_memory: WorkingMemoryState,
        stats: PipelineStats,
    }

    impl TestSources {
        fn context(&self) -> ContextSources<'_> {
            ContextSources {
                statics: &self.statics,
                agent: &self.agent,
                latches: &self.latches,
                session: &self.session,
                turn: &self.turn,
                external: &self.external,
                working_memory: Some(&self.working_memory),
                stats: &self.stats,
            }
        }
    }

    fn test_sources() -> TestSources {
        TestSources {
            statics: StaticSections::test_default(),
            agent: AgentContext::default(),
            latches: SessionLatches::default(),
            session: SessionContext {
                session_id: "test-session".into(),
                run_id: "test-run".into(),
                model_id: "test-model".into(),
                provider_name: "anthropic".into(),
                pre_reserved_output_tokens: 0,
                model_limit: 100_000,
                provider_policy: ProviderCachePolicy::default(),
                provider_strategy: ProviderCacheStrategy::default(),
                cache_protocol: Default::default(),
                project_context: "Rust project".into(),
                edge_profile: EdgeProfile {
                    cwd: Some("/home/user/project".into()),
                    git_branch: Some("main".into()),
                    ..Default::default()
                },
                self_model: Some("Expert coder.".into()),
                deferred_tools_block: String::new(),
                skill_listing_block: String::new(),
                current_date: chrono::Utc::now().format("%Y-%m-%d").to_string(),
                user_id: None,
            },
            turn: TurnState {
                messages: vec![serde_json::json!({"role": "user", "content": "hello"})],
                tool_results: vec![],
                tokens: TokenAccounting::default(),
                active_skills: vec!["code_review".into()],
                turn_index: 1,
                recovery: RecoveryState::default(),
                last_user_message: "hello".into(),
            },
            external: ExternalSources {
                memory_entries: vec![MemoryEntry::new("Remember: prefer pipeline-first design.")],
                ..Default::default()
            },
            working_memory: WorkingMemoryState::default(),
            stats: PipelineStats::default(),
        }
    }

    #[test]
    fn bind_identity_produces_global_scope_content() {
        let fixture = test_sources();
        let sources = fixture.context();
        let content = bind_identity(&sources);
        assert!(
            content.contains("expert"),
            "identity should contain core rules"
        );
        assert!(
            content.contains("Plan carefully"),
            "identity should contain planning"
        );
    }

    /// Project context from prior sessions must be rendered with the
    /// "Cross-Session Project Context" header wrapper so the wire payload
    /// matches the legacy runtime-injected version (pre-Phase-4 this was
    /// pushed as a raw `role: system` message with the same header from
    /// `agentic_loop/lifecycle.rs`).
    #[test]
    fn bind_project_context_wraps_in_cross_session_header() {
        let mut fixture = test_sources();
        fixture.session.project_context = "1. [active] (2026-05-06, 22 turns)".to_string();
        let sources = fixture.context();
        let content = bind_project_context(&sources);

        assert!(
            content.starts_with("## Cross-Session Project Context"),
            "bound content must lead with the stable header: {content}"
        );
        assert!(
            content.contains("Use them for continuity"),
            "bound content must include the guidance blurb so the LLM knows what the block is"
        );
        assert!(
            content.contains("22 turns"),
            "bound content must include the caller-provided summaries"
        );
    }

    #[test]
    fn bind_project_context_empty_when_no_summaries() {
        // No prior sessions → no section emitted → serializer drops the
        // empty block so no wasted bytes on the wire.
        let mut fixture = test_sources();
        fixture.session.project_context = String::new();
        let sources = fixture.context();
        let content = bind_project_context(&sources);
        assert!(
            content.is_empty(),
            "empty project_context must NOT render a bare header: {content}"
        );
    }

    #[test]
    fn bind_deferred_tools_returns_manifest_without_project_context_coupling() {
        let mut fixture = test_sources();
        fixture.session.project_context = "prior-session-summary-stub".to_string();
        fixture.session.deferred_tools_block =
            "<deferred-tools>\nweb_fetch\n</deferred-tools>".to_string();
        let sources = fixture.context();
        let project_context = bind_project_context(&sources);
        let content = bind_deferred_tools(&sources);

        assert!(
            !project_context.contains("<deferred-tools>"),
            "ProjectContext must not mix tool discovery into the same cache section"
        );
        assert!(
            content.contains("<deferred-tools>"),
            "deferred_tools section must preserve the manifest block; got:\n{content}"
        );
        assert!(
            content.contains("\nweb_fetch\n"),
            "entries from the block must be preserved verbatim"
        );
        assert!(
            !content.contains("<tool>")
                && !content.contains("<name>")
                && !content.contains("<description>"),
            "deferred tools must stay as a plain name list: {content}"
        );
    }

    #[test]
    fn bind_available_skills_returns_catalog_without_project_context_coupling() {
        let mut fixture = test_sources();
        fixture.session.project_context = "prior-session-summary-stub".to_string();
        fixture.session.skill_listing_block =
            "<available_skills>\n  <skill>\n    <name>markdown</name>\n    <description>Output Format</description>\n  </skill>\n</available_skills>".to_string();
        let sources = fixture.context();
        let project_context = bind_project_context(&sources);
        let content = bind_available_skills(&sources);

        assert!(
            !project_context.contains("<available_skills>"),
            "ProjectContext must not mix skill discovery into the same cache section"
        );
        assert!(
            content.contains("<available_skills>"),
            "available-skills section must preserve the catalog block; got:\n{content}"
        );
    }

    #[test]
    fn bind_all_keeps_project_deferred_and_skill_catalog_as_ordered_sections() {
        let mut fixture = test_sources();
        fixture.session.project_context = "prior-session-summary-stub".to_string();
        fixture.session.deferred_tools_block = "<deferred-tools>x</deferred-tools>".to_string();
        fixture.session.skill_listing_block = "<available_skills>y</available_skills>".to_string();
        let sources = fixture.context();
        let plan_input = crate::context_planner::PlanInput {
            tokens: &sources.turn.tokens,
            model_limit: 100_000,
            pre_reserved_output_tokens: 0,
            recovery: &sources.turn.recovery,
            latches: sources.latches,
            stats: sources.stats,
            provider_policy: &sources.session.provider_policy,
            has_memory: false,
            model_id: &sources.session.model_id,
            query_source: "repl",
        };
        let mut plan = plan_turn(&plan_input);
        plan.sections.retain(|section| {
            matches!(
                section.kind,
                SectionKind::ProjectContext
                    | SectionKind::DeferredTools
                    | SectionKind::AvailableSkills
            )
        });
        let bound = bind_all(&plan, &sources);

        let kinds: Vec<SectionKind> = bound
            .sections
            .iter()
            .map(|section| section.plan.kind)
            .collect();
        assert_eq!(
            kinds,
            vec![
                SectionKind::ProjectContext,
                SectionKind::AvailableSkills,
                SectionKind::DeferredTools,
            ],
            "discovery blocks must remain independently traceable and ordered"
        );
        assert_eq!(
            bound.sections[0].artifact.text().unwrap(),
            "## Cross-Session Project Context\nBelow are summaries of recent sessions in this project. Use them for continuity — avoid re-asking questions already answered.\n\nprior-session-summary-stub"
        );
        assert_eq!(
            bound.sections[1].artifact.text().unwrap(),
            "<available_skills>y</available_skills>"
        );
        assert_eq!(
            bound.sections[2].artifact.text().unwrap(),
            "<deferred-tools>x</deferred-tools>"
        );
    }

    #[test]
    fn bind_constraints_produces_global_scope_content() {
        let fixture = test_sources();
        let sources = fixture.context();
        let content = bind_constraints(&sources);
        assert!(
            content.contains("concise"),
            "constraints should contain output format"
        );
        assert!(
            content.contains("Retry"),
            "constraints should contain error recovery"
        );
    }

    #[test]
    fn bind_runtime_identity_leaves_model_identity_to_runtime_policy() {
        let fixture = test_sources();
        let sources = fixture.context();
        let content = bind_runtime_identity(&sources);
        assert!(
            !content.contains("Model: test-model"),
            "core binder must not decide model identity cache placement: {content}"
        );
        assert!(content.contains("main")); // git branch
    }

    #[test]
    fn bind_runtime_identity_puts_shared_stable_guidance_before_session_facts() {
        let mut fixture = test_sources();
        fixture.external.extra_stable_sections = vec![PromptSection::stable(
            "## Tool Availability Protocol\nvisible capability contract",
            CacheScope::Session,
        )];
        fixture.session.current_date = "2026-09-08".to_string();
        fixture.session.edge_profile.cwd = Some("/workspace/session-a".to_string());
        fixture.session.edge_profile.git_branch = Some("main".to_string());

        let sources = fixture.context();
        let content = bind_runtime_identity(&sources);
        let guidance = content
            .find("## Tool Availability Protocol")
            .expect("stable guidance should be emitted");
        assert!(
            !content.contains("2026-09-08"),
            "session creation must not set today's date"
        );
        let cwd = content
            .find("CWD: /workspace/session-a")
            .expect("cwd should be emitted");

        assert!(
            guidance < cwd,
            "shared stable guidance must precede session-specific facts for prefix reuse: {content}"
        );
    }

    #[test]
    fn bind_runtime_volatile_leaves_model_identity_to_runtime_policy() {
        let fixture = test_sources();
        let sources = fixture.context();
        let content = bind_runtime_volatile(&sources);
        assert!(
            !content.contains("Model: test-model"),
            "runtime entrypoints inject model identity with provider-aware cache placement: {content}"
        );
    }

    /// HTTP bridge escape hatch: `extra_dynamic_sections` gives callers a
    /// way to feed pre-built sections (session anchor, feedback rules,
    /// memoria insights, etc.) through the pipeline without each one
    /// needing a dedicated typed field. Post-split these land in the
    /// volatile section (they can vary turn-to-turn — session anchors
    /// update, feedback rules grow, memoria insights rotate) and stay
    /// OUT of the session-cached prefix.
    #[test]
    fn bind_runtime_volatile_includes_extra_dynamic_sections() {
        use crate::section_types::PromptSection;
        use crate::section_types::PromptTokenBucket;

        let mut fixture = test_sources();
        fixture.external.extra_dynamic_sections = vec![
            PromptSection::dynamic(
                "\n\n## Session Anchor\nOriginal task: build a CLI.".to_string(),
                PromptTokenBucket::Environment,
            ),
            PromptSection::dynamic(
                "\n\n[Learned Feedback Rules]\n- No mocks in integration tests.".to_string(),
                PromptTokenBucket::Environment,
            ),
        ];

        let sources = fixture.context();
        let content = bind_runtime_volatile(&sources);

        assert!(
            content.contains("Session Anchor"),
            "first extra section must appear in runtime volatile: {content}"
        );
        assert!(
            content.contains("Learned Feedback Rules"),
            "second extra section must also appear: {content}"
        );
        // Order preserved — anchor before feedback rules
        let anchor_pos = content.find("Session Anchor").unwrap();
        let rules_pos = content.find("Learned Feedback Rules").unwrap();
        assert!(
            anchor_pos < rules_pos,
            "extra_dynamic_sections must append in caller-specified order"
        );

        // The session-stable RuntimeIdentity must NOT leak the extras —
        // otherwise the cached prefix would drift with bridge escape-hatch
        // churn.
        let stable = bind_runtime_identity(&sources);
        assert!(
            !stable.contains("Session Anchor"),
            "extras must stay out of session-stable identity — would break cache"
        );
    }

    /// The session UUID must NOT appear anywhere in either scope — it
    /// used to lead the volatile block ("Session: <uuid>") and cost
    /// ~45c every turn with no prompt fragment ever instructing the
    /// model to read or cite it. If this test fails because someone
    /// re-added it, confirm there is an actual prompt rule that
    /// references the UUID before reverting.
    #[test]
    fn bind_runtime_volatile_does_not_emit_session_id() {
        let fixture = test_sources();
        let sources = fixture.context();
        let volatile = bind_runtime_volatile(&sources);
        let stable = bind_runtime_identity(&sources);
        assert!(
            !volatile.contains(sources.session.session_id.as_str()),
            "session UUID must not appear in volatile prompt: {volatile}"
        );
        assert!(
            !stable.contains(sources.session.session_id.as_str()),
            "session UUID must not appear in stable prompt either: {stable}"
        );
        assert!(
            !volatile.starts_with("Session:"),
            "legacy 'Session: ...' line must be gone from volatile: {volatile}"
        );
    }

    #[test]
    fn bind_runtime_identity_empty_extras_behaves_like_before() {
        // Backward-compat: empty `extra_dynamic_sections` (the default)
        // must not change the session-stable output versus pre-refactor.
        let fixture = test_sources();
        let sources = fixture.context();
        let content = bind_runtime_identity(&sources);
        // Core identity still intact; no spurious trailing content.
        assert!(content.contains("main"));
        assert!(
            !content.ends_with("\n\n"),
            "no orphan blank lines from empty extras"
        );
    }

    #[test]
    fn bind_memory_keeps_unattributed_guidance_out_of_saved_excerpts() {
        let fixture = test_sources();
        let sources = fixture.context();
        let planned = planned_memory(1024);
        let (content, trace) = bind_memory(&planned, &sources);
        assert!(content.contains("pipeline-first"));
        assert!(
            trace.is_empty(),
            "unattributed guidance is not a saved note"
        );
    }

    #[test]
    fn bind_memory_never_clips_an_inventory_notice() {
        let mut fixture = test_sources();
        fixture.external.memory_entries = vec![
            MemoryEntry::scored("short", 2.0),
            MemoryEntry::inventory_notice(),
        ];
        let sources = fixture.context();
        let (small, _) = bind_memory(&planned_memory(8), &sources);
        assert_eq!(small, "## User Memories\nshort");
        let (large, _) = bind_memory(&planned_memory(64), &sources);
        assert_eq!(
            large,
            format!(
                "## User Memories\n{}\n\nshort",
                MemoryEntry::inventory_notice().content
            )
        );
    }

    #[test]
    fn final_budget_notifies_only_for_distinct_omitted_working_memories() {
        let mut fixture = test_sources();
        let note = MemoryEntry::scored("a".repeat(180), 1.0)
            .with_source(MemoryEntry::COMPACTION_WORKING)
            .with_memory_identity("first", "working");
        fixture.external.memory_entries = vec![note.clone(), note];
        let budget = planned_memory(64);
        let (full, notes) = bind_memory(&budget, &fixture.context());
        assert_eq!(notes.len(), 1);
        assert!(!full.contains("may be missing"));

        fixture.external.memory_entries.push(
            MemoryEntry::new("short")
                .with_source(MemoryEntry::COMPACTION_WORKING)
                .with_memory_identity("second", "working"),
        );
        let (limited, notes) = bind_memory(&budget, &fixture.context());
        assert!(estimate_text_tokens(&limited) <= 64);
        assert!(limited.contains("may be missing"));
        assert!(!limited.contains("id=first"));
        assert_eq!(notes.len(), 1);
        assert_eq!(notes[0].memory_id, "second");
    }

    #[test]
    fn fallback_skips_guidance_only_prefixes_and_keeps_the_highest_ranked_excerpt() {
        let mut fixture = test_sources();
        let working = |id: &str, score, prefix: &str| {
            let mut note = MemoryEntry::scored(format!("{prefix}{}", id.repeat(300)), score)
                .with_source(MemoryEntry::COMPACTION_WORKING)
                .with_memory_identity(id, "working");
            note.preview_range.start = prefix.len();
            note
        };
        fixture.external.memory_entries = vec![
            MemoryEntry::inventory_notice(),
            working("hidden", 3.0, &"guidance".repeat(40)),
            working("best", 2.0, "Note: "),
            working("last", 1.0, ""),
        ];
        let (text, notes) = bind_memory(&planned_memory(80), &fixture.context());
        assert_eq!(text.matches("may be missing").count(), 1);
        assert!(!text.contains("guidance"));
        assert!(text.contains("Note: best"));
        assert_eq!(notes.len(), 1);
        assert_eq!(notes[0].memory_id, "best");
    }

    #[test]
    fn a_long_working_note_can_grow_out_of_the_adaptive_budget_floor() {
        use crate::compaction_types::CompactionTier;
        use crate::context_budget::TokenBudget;

        let mut fixture = test_sources();
        let body = "猫".repeat(270);
        let mut note = MemoryEntry::new(format!("Evidence: {body}"))
            .with_source(MemoryEntry::COMPACTION_WORKING)
            .with_memory_identity("first", "working");
        note.preview_range.start = "Evidence: ".len();
        fixture.external.memory_entries = vec![note];
        let kind = SectionKind::Memory;
        fixture.stats.record_section_usage(&[(kind, 80)].into());
        for _ in 0..8 {
            let budget = TokenBudget::allocate(
                100_000,
                CompactionTier::Normal,
                &fixture.stats.section_token_history(),
            )
            .budget_for(kind);
            let (section, notes) = bind_memory(&planned_memory(budget), &fixture.context());
            let used = estimate_text_tokens(&section);
            assert!(used <= budget);
            assert_eq!(notes.len(), 1);
            let (_, excerpt) = section.split_once("Evidence: ").unwrap();
            let excerpt = excerpt.strip_suffix('…').unwrap_or(excerpt);
            assert!(body.starts_with(excerpt));
            assert_eq!(notes[0].tokens, estimate_text_tokens(excerpt));
            assert_eq!(section.contains("may be missing"), excerpt != body);
            if excerpt == body {
                return;
            }
            fixture.stats.record_section_usage(&[(kind, used)].into());
        }
        panic!("the notice starved the working note of adaptive budget");
    }

    #[test]
    fn bind_memory_exposes_typed_identity_for_correction_and_feedback() {
        let mut fixture = test_sources();
        fixture.external.memory_entries = vec![
            MemoryEntry::scored("[@pref/active] Prefer the server-side execution path", 0.9)
                .with_memory_identity("mem-42", "profile"),
        ];
        let sources = fixture.context();

        let (content, trace) = bind_memory(&planned_memory(128), &sources);
        assert_eq!(trace[0].memory_id, "mem-42");

        assert!(content.contains("[Memory evidence id=mem-42 type=profile]"));
        assert!(content.contains("[@pref/active] Prefer the server-side execution path"));
    }

    #[test]
    fn session_index_caps_rendered_tokens_and_keeps_profile_order_through_compaction() {
        let mut fixture = test_sources();
        let mut entries = vec![
            MemoryEntry::new("Project context")
                .with_source(MemoryEntry::PROJECT)
                .with_memory_identity("project", "semantic"),
        ];
        for id in ["z", "a", "b", "c", "last"] {
            entries.push(
                MemoryEntry::new(format!("偏好 {id} {}", "中".repeat(100)))
                    .with_source(MemoryEntry::PROFILE)
                    .with_memory_identity(id, "profile"),
            );
        }
        entries.last_mut().unwrap().profile_cursor = true;
        for id in ["long", "longer"] {
            entries.push(
                MemoryEntry::new("文".repeat(150))
                    .with_source(MemoryEntry::PROJECT)
                    .with_memory_identity(id, "semantic"),
            );
        }
        fixture.external.memory_entries = entries;
        let (index, notes) = bind_memory(&planned_memory(20_000), &fixture.context());
        let units = index.chars().map(text_token_units).sum::<usize>();
        let limit = SESSION_INDEX_TOKENS * BYTES_PER_TOKEN_ESTIMATE;
        assert!(units <= limit);
        // Fair clipping keeps both long project topics alongside preferences.
        assert!(limit - units < 150 * text_token_units('文'));
        assert_eq!(
            notes
                .iter()
                .map(|m| m.memory_id.as_str())
                .collect::<Vec<_>>(),
            ["z", "a", "b", "c", "last", "project", "long", "longer"]
        );
        assert!(index.contains(PROFILE_CURSOR_HINT));
        fixture.external.memory_entries.insert(
            0,
            MemoryEntry::scored("work".repeat(400), 1.)
                .with_source(MemoryEntry::COMPACTION_WORKING)
                .with_memory_identity("work", "working"),
        );
        let (combined, notes) = bind_memory(&planned_memory(2000), &fixture.context());
        assert!(combined.starts_with(&index));
        assert_eq!(notes.last().unwrap().memory_id, "work");
        let (tight, notes) = bind_memory(&planned_memory(200), &fixture.context());
        assert!(estimate_text_tokens(&tight) <= 200);
        assert_eq!(notes.first().unwrap().memory_id, "z");
        assert!(tight.contains("working memories may be missing"));
        assert!(!tight.contains(PROFILE_CURSOR_HINT));
    }

    #[test]
    fn index_shares_the_actual_outer_budget_after_inventory_notice() {
        let mut fixture = test_sources();
        fixture.external.memory_entries = vec![MemoryEntry::inventory_notice()];
        for id in ["first", "next", "last"] {
            fixture.external.memory_entries.push(
                MemoryEntry::new("文".repeat(280))
                    .with_source(MemoryEntry::PROFILE)
                    .with_memory_identity(id, "profile"),
            );
        }
        let (text, notes) = bind_memory(&planned_memory(160), &fixture.context());
        assert!(estimate_text_tokens(&text) <= 160);
        assert!(text.contains("working memories may be missing"));
        assert_eq!(notes.len(), 3);
        assert!(
            notes
                .iter()
                .all(|note| note.tokens == notes[0].tokens && note.tokens > 0)
        );
        assert_eq!(text.matches('…').count(), 3);
    }

    #[test]
    fn session_index_caps_full_pages_with_realistic_ids_and_multilingual_topics() {
        let mut fixture = test_sources();
        fixture.external.memory_entries.clear();
        for i in 0..16 {
            let profile = i < 5 || (8..13).contains(&i);
            let (source, prefix, width) = match (i < 8, profile) {
                (true, true) => (MemoryEntry::PROFILE, "Saved preference excerpt: ", 280),
                (true, false) => (
                    MemoryEntry::PROJECT,
                    "Saved project excerpt (Juniper): ",
                    280,
                ),
                (false, true) => (MemoryEntry::TOPIC, "Preference topic: ", 32),
                (false, false) => (MemoryEntry::TOPIC, "Project topic: ", 32),
            };
            let mut note = MemoryEntry::new(format!("{prefix}{}…", "会".repeat(width)))
                .with_memory_identity(
                    format!("{i:032x}"),
                    if profile { "profile" } else { "semantic" },
                )
                .with_source(source);
            note.preview_range.start = prefix.len();
            note.profile_cursor = i == 12;
            fixture.external.memory_entries.push(note);
        }
        let (text, notes) = bind_memory(&planned_memory(2000), &fixture.context());
        assert!(text_units(&text) <= SESSION_INDEX_TOKENS * BYTES_PER_TOKEN_ESTIMATE);
        assert!(text.contains(PROFILE_CURSOR_HINT));
        assert_eq!(notes.len(), 16);
        assert!(notes[0].tokens > notes[8].tokens);
        for (i, note) in notes.iter().enumerate() {
            assert_eq!(note.is_topic, i >= 8);
            assert_eq!(text.matches(&note.memory_id).count(), 1);
            assert!(note.content_preview.starts_with("会会会会"));
            assert!(text.contains(&note.content_preview));
        }
    }

    #[test]
    fn bind_memory_ranks_deduplicates_and_respects_budget() {
        let mut fixture = test_sources();
        fixture.external.memory_entries = vec![
            MemoryEntry::scored("low relevance memory that should be dropped", 0.1),
            MemoryEntry::scored("high relevance memory", 0.9).with_freshness_turn(1),
            MemoryEntry::scored("high relevance memory", 0.9).with_freshness_turn(9),
            MemoryEntry::scored("medium relevance memory", 0.5),
        ];
        let planned = planned_memory(12);
        let sources = fixture.context();

        let (content, _) = bind_memory(&planned, &sources);

        assert!(
            content.starts_with("## User Memories\nhigh relevance memory"),
            "highest-scored memory should lead: {content}"
        );
        assert_eq!(
            content.matches("high relevance memory").count(),
            1,
            "duplicate memory content must be hash-deduped: {content}"
        );
        assert!(
            !content.contains("low relevance"),
            "low-score memory should be dropped first under budget: {content}"
        );
    }

    #[test]
    fn bind_memory_treats_nan_relevance_as_lowest() {
        let mut fixture = test_sources();
        fixture.external.memory_entries = vec![
            MemoryEntry::scored("nan relevance memory", f64::NAN),
            MemoryEntry::scored("finite relevance memory", 0.1),
        ];
        let planned = planned_memory(32);
        let sources = fixture.context();

        let (content, _) = bind_memory(&planned, &sources);

        assert!(
            content.starts_with("## User Memories\nfinite relevance memory"),
            "finite relevance should outrank NaN: {content}"
        );
    }

    #[test]
    fn bind_memory_zero_budget_is_empty_by_contract() {
        let fixture = test_sources();
        let sources = fixture.context();
        let (content, _) = bind_memory(&planned_memory(0), &sources);
        assert!(
            content.is_empty(),
            "planner must allocate non-zero memory budget when has_memory=true"
        );
    }

    #[test]
    fn bind_memory_truncates_single_oversized_entry_on_utf8_boundary() {
        let mut fixture = test_sources();
        fixture.external.memory_entries = vec![
            MemoryEntry::scored("éééé", 1.0)
                .with_memory_identity("m", "profile")
                .with_token_estimate(100),
        ];
        let sources = fixture.context();

        let header = "[Memory evidence id=m type=profile]\n";
        let budget = estimate_text_tokens(&format!("{MEMORY_SECTION_HEADER}{header}éé…"));
        let (content, trace) = bind_memory(&planned_memory(budget), &sources);
        assert_eq!(trace[0].content_preview, "éé");
        assert_eq!(trace[0].tokens, 2);

        assert_eq!(content, format!("{MEMORY_SECTION_HEADER}{header}éé…"));
        fixture.external.memory_entries[0].preview_range = 2..8;
        let (_, trace) = bind_memory(&planned_memory(budget), &fixture.context());
        assert_eq!(trace[0].content_preview, "é");
        fixture.external.memory_entries[0].preview_range = 4..8;
        fixture
            .external
            .memory_entries
            .push(MemoryEntry::new("usable note"));
        let (section, trace) = bind_memory(&planned_memory(budget), &fixture.context());
        assert_eq!(section, format!("{MEMORY_SECTION_HEADER}usable note"));
        assert!(trace.is_empty());
    }

    #[test]
    fn profile_cursor_only_follows_a_complete_page_and_never_displaces_notes() {
        let mut fixture = test_sources();
        let body = "Prefer concise answers.";
        let hint = PROFILE_CURSOR_HINT;
        // The last record in page order ranks first in the final prompt.
        let mut last = MemoryEntry::scored(body, 1.0).with_memory_identity("last", "profile");
        last.profile_cursor = true;
        // Different saved notes can have the same bounded opening excerpt.
        let excerpt = MemoryEntry::new(format!("{}…", "a".repeat(96)));
        let first = excerpt.clone().with_memory_identity("first", "profile");
        let second = excerpt.with_memory_identity("second", "profile");
        let older =
            MemoryEntry::scored("Old preview", -1.0).with_memory_identity("first", "profile");
        fixture.external.memory_entries = vec![older, first, second, last];
        let bind = |tokens| bind_memory(&planned_memory(tokens), &fixture.context());
        let (full, notes) = bind(256);
        assert!(full.contains(&format!("{body}{hint}")));
        assert!(!full.contains("Old preview"));
        assert_eq!(notes[0].content_preview, body);
        assert_eq!(notes.len(), 3);
        for id in ["first", "second"] {
            assert!(notes.iter().any(|note| note.memory_id == id));
            assert_eq!(full.matches(&format!("id={id} ")).count(), 1);
        }

        let without_hint = full.replace(hint, "");
        let (tight, notes) = bind(estimate_text_tokens(&without_hint));
        assert_eq!(tight, without_hint);
        assert_eq!(notes.len(), 3);

        let first_only = full.split_once("\n\n").unwrap().0;
        let (partial, notes) = bind(estimate_text_tokens(first_only));
        assert_eq!(partial, first_only.trim_end_matches(hint));
        assert_eq!(notes.len(), 1);
    }

    #[test]
    fn bind_memory_budgets_the_rendered_section_and_reports_only_admitted_note_text() {
        let mut fixture = test_sources();
        let budget = 256;
        for unit in ["abc", "猫", "é", "a🚀猫"] {
            let prefix = "Saved preference excerpt: ";
            let body = unit.repeat(800);
            let mut entry =
                MemoryEntry::new(format!("{prefix}{body}")).with_memory_identity("m", "profile");
            entry.preview_range = prefix.len()..entry.content.len();
            fixture.external.memory_entries = vec![entry];
            let (section, notes) = bind_memory(&planned_memory(budget), &fixture.context());
            let (_, admitted) = section.split_once(prefix).unwrap();
            let admitted = admitted.strip_suffix('…').expect("visible truncation");
            assert!(body.starts_with(admitted));
            assert!(estimate_text_tokens(&section) <= budget, "{unit}");
            assert_eq!(notes[0].tokens, estimate_text_tokens(admitted));
            assert_eq!(
                notes[0].excerpt_sha256,
                MemoryInjection::from_excerpt("m", "profile", admitted, 0.0).excerpt_sha256
            );
            assert_ne!(
                notes[0].excerpt_sha256,
                MemoryInjection::from_excerpt("m", "profile", &body, 0.0).excerpt_sha256
            );
            assert_eq!(
                notes[0].content_preview,
                crate::context_assembly_trace::preview_snippet(admitted, 100)
            );
        }
    }

    #[test]
    fn bind_memory_counts_separators_and_skips_oversized_followers() {
        let mut fixture = test_sources();
        fixture.external.memory_entries = vec![
            MemoryEntry::scored("abcdefg", 3.0),
            MemoryEntry::scored("hijklmn", 2.0),
            MemoryEntry::scored("xy", 1.0),
        ];
        let (section, _) = bind_memory(&planned_memory(7), &fixture.context());
        assert_eq!(section, "## User Memories\nabcdefg\n\nxy");
    }

    #[test]
    fn bind_memory_skips_empty_entries_before_budgeting() {
        let mut fixture = test_sources();
        fixture.external.memory_entries = vec![
            MemoryEntry::scored("   ", 10.0),
            MemoryEntry::scored("usable memory", 1.0),
        ];
        let sources = fixture.context();

        let (content, _) = bind_memory(&planned_memory(32), &sources);

        assert_eq!(content, "## User Memories\nusable memory");
    }

    #[test]
    fn bind_memory_uses_freshness_then_hash_tiebreaks() {
        let older = MemoryEntry::scored("older memory", 1.0).with_freshness_turn(1);
        let newer = MemoryEntry::scored("newer memory", 1.0).with_freshness_turn(9);
        assert_ne!(older.content_hash, newer.content_hash);

        let mut fixture = test_sources();
        fixture.external.memory_entries = vec![older, newer];
        let sources = fixture.context();
        let (content, _) = bind_memory(&planned_memory(64), &sources);

        assert!(
            content.starts_with("## User Memories\nnewer memory"),
            "freshness must sort descending before hash tiebreak: {content}"
        );

        let alpha = MemoryEntry::scored("alpha", 1.0);
        let beta = MemoryEntry::scored("beta", 1.0);
        let expected_first = if alpha.content_hash < beta.content_hash {
            "alpha"
        } else {
            "beta"
        };
        fixture.external.memory_entries = vec![beta, alpha];
        let sources = fixture.context();
        let (content, _) = bind_memory(&planned_memory(64), &sources);
        assert!(
            content.starts_with(&format!("## User Memories\n{expected_first}")),
            "content_hash tiebreak should be deterministic ascending: {content}"
        );
    }

    fn planned_memory(estimated_tokens: u32) -> PlannedSection {
        PlannedSection {
            kind: SectionKind::Memory,
            scope: crate::section_types::CacheScope::None,
            estimated_tokens,
            priority: crate::section_types::CompressionPriority::Normal,
            source: crate::section_types::SectionSource::Memory,
        }
    }

    #[test]
    fn bind_skills_lists_active_skills() {
        let fixture = test_sources();
        let sources = fixture.context();
        let content = bind_skills(&sources);
        assert!(content.contains("code_review"));
    }

    #[test]
    fn bind_all_produces_sections_matching_plan() {
        let fixture = test_sources();
        let sources = fixture.context();

        let plan_input = crate::context_planner::PlanInput {
            tokens: &sources.turn.tokens,
            model_limit: 100_000,
            pre_reserved_output_tokens: 0,
            recovery: &sources.turn.recovery,
            latches: sources.latches,
            stats: sources.stats,
            provider_policy: &sources.session.provider_policy,
            has_memory: !sources.external.memory_entries.is_empty(),
            model_id: &sources.session.model_id,
            query_source: "repl",
        };
        let plan = plan_turn(&plan_input);
        let bound = bind_all(&plan, &sources);

        assert_eq!(bound.sections.len(), plan.sections.len());
        assert!(!bound.messages.is_empty());
    }
}
