//! Outbound `/chat/stream` payload preparation + fetch + SSE consume.
//!
//! `fetch_chat_turn_sse` performs the single Server-owned execution exchange.
//! Local tools return exact callbacks within that stream; the CLI does not
//! schedule further model rounds.

use std::collections::HashSet;
use std::io::IsTerminal;
use std::ops::Deref;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use astra_pipeline::step_recorder::StepRecorder;
use astra_runtime::{
    prompts,
    tool_registry::{self, ToolRegistry},
    turn::agentic_loop::host::{TurnInteractionMode, TurnInteractionPolicy, VolatileInjection},
    turn::agentic_prepare_payload::attach_filtered_edge_tools_to_payload,
    turn::agentic_turn_telemetry::{
        capture_first_surface_report_if_empty, record_first_latency_ms_since,
    },
    turn::chat_turn_api_error::{
        CHAT_TURN_POST_MAX_RETRIES, chat_turn_http_error_with_compact_body,
    },
    turn::chat_turn_budget_pressure::budget_pressure_for_chat_turn_with_input_budget,
    turn::chat_turn_edge_profile::{
        EDGE_PROFILE_KEY_ALWAYS_LOAD_TOOL_NAMES, EDGE_PROFILE_KEY_DEFERRED_TOOL_NAMES,
        EDGE_PROFILE_KEY_DEFERRED_TOOL_OMITTED_NAMES, EDGE_PROFILE_KEY_DEFERRED_TOOL_SCHEMAS,
        EDGE_PROFILE_KEY_DEFERRED_TOOLS_CONTEXT_WINDOW, EDGE_PROFILE_KEY_DEFERRED_TOOLS_TEXT,
        deferred_provider_schemas_for_names, read_git_context,
    },
    turn::chat_turn_explain_wire::{AgenticChatExplainFlags, AgenticExplainUiMode},
    turn::chat_turn_payload::merge_edge_profile_extensions,
    turn::chat_turn_step_plan::record_agentic_step_plan_after_payload_prep,
    turn::prepare_turn_explain_text::restricted_tools_explain_text,
    turn::tool_health::ToolHealthTracker,
};
use astra_turn_core::thinking_config::{ThinkingConfig, resolve_model_thinking_request};
use astra_turn_core::tool::schema::tool_schema_name;
use astra_turn_core::tool_registry_report::ToolSelectionReport;
use crossterm::style::Stylize;
use serde_json::{Value, json};

use crate::{
    ExplainMode,
    cli::cli_config::cli_utils::compact_or_raw,
    cli::permission_manager::PermissionManager,
    cli::stream::stream_render::{
        ChatPrepPhaseLabel, ChatTurnPrepLineGuard, EdgeSseContext, RenderPolicy, TurnResult,
        consume_turn_sse,
    },
    edge_tools::ToolExecutor,
};

use crate::cli::chat_stream::edge_executor::try_edge_executor_instance_id_classified;

/// Plan-mode escape hatches must remain callable while that policy overlay is
/// active. Outside plan mode they remain deferred behind `tool_search`: making
/// rare control transitions part of every coding request turns a workflow
/// convenience into a fixed provider cost and expands the cacheable prefix.
///
/// Context compression is deliberately not included. It is pressure-triggered
/// recovery, not an operation required to leave an active policy state.
const PLAN_MODE_ESCAPE_HATCHES: &[&str] = &["exit_plan_mode"];

fn append_deferred_tool_invocation_carrier(
    turn_schemas: &mut Vec<Value>,
    inject_tools: bool,
    restricted_tools: &HashSet<String>,
) {
    if inject_tools
        && !restricted_tools.contains(crate::cli::cli_config::cli_context::NO_TOOLS_POLICY_MARKER)
    {
        turn_schemas.push(
            astra_turn_core::tool::deferred_activation::deferred_tool_invocation_carrier_schema(),
        );
    }
}

/// Per-phase stderr timings for `/chat/stream`. Disabled — use `RUST_LOG=debug` instead.
pub(crate) fn chat_turn_timing_stderr_enabled() -> bool {
    false
}

fn log_chat_turn_timing_phase(timing: bool, label: &str, mark: &mut Instant) {
    if !timing {
        return;
    }
    let ms = mark.elapsed().as_millis();
    eprintln!("{}", format!("  [chat-turn timing] {label}: {ms}ms").dim());
    *mark = Instant::now();
}

/// Updates the live stderr prep line (`Ns  Phase… ⠿`, braille animates at end) for normal chat.
fn touch_prep_ui_phase(phase: &Option<ChatPrepPhaseLabel>, label: &str) {
    if let Some(a) = phase
        && let Ok(mut w) = a.write()
    {
        *w = label.to_string();
    }
}

fn trace_token_count_u32(value: u64, field: &'static str) -> u32 {
    match u32::try_from(value) {
        Ok(value) => value,
        Err(_) => {
            tracing::warn!(
                target: "astra_cli::turn_trace",
                field,
                value,
                max = u32::MAX,
                "token trace value exceeded u32 range; saturating"
            );
            u32::MAX
        }
    }
}

fn msg_content(m: &Value) -> String {
    match m.get("content") {
        Some(v) if v.is_string() => v.as_str().unwrap_or("").to_string(),
        Some(v) if v.is_array() => v
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|b| b.get("text").and_then(|t| t.as_str()))
            .collect::<Vec<_>>()
            .join(""),
        _ => String::new(),
    }
}

fn message_has_tool_calls(m: &Value) -> bool {
    m.get("tool_calls")
        .and_then(Value::as_array)
        .is_some_and(|calls| !calls.is_empty())
}

fn retained_history_messages(messages: &[Value]) -> &[Value] {
    match messages.split_last() {
        Some((last, history)) if astra_turn_types::is_human_user_message(last) => history,
        _ => messages,
    }
}

fn build_retained_history_turns(
    messages: &[Value],
) -> Vec<astra_turn_core::context_assembly_trace::TurnRetention> {
    let mut turns: Vec<astra_turn_core::context_assembly_trace::TurnRetention> = Vec::new();

    for message in messages {
        let content = msg_content(message);
        let role = message
            .get("role")
            .and_then(Value::as_str)
            .unwrap_or("unknown")
            .to_string();
        let tokens = prompts::estimate_str_tokens(&content) as u32;
        let has_tool_calls = message_has_tool_calls(message);
        if astra_turn_types::is_runtime_owned_message(message) {
            // Provider occupancy still includes append-only authority, but
            // user-facing history previews and semantic role summaries must
            // never expose or attribute runtime control payloads to a human.
            if let Some(turn) = turns.last_mut() {
                turn.tokens = turn.tokens.saturating_add(tokens);
                turn.has_tool_calls |= has_tool_calls;
            } else {
                turns.push(astra_turn_core::context_assembly_trace::TurnRetention {
                    turn_index: 0,
                    role: "runtime".to_string(),
                    tokens,
                    has_tool_calls,
                    content_preview: String::new(),
                });
            }
            continue;
        }
        let preview = retained_history_preview(&role, &content);

        if turns.is_empty() || astra_turn_types::is_human_user_message(message) {
            turns.push(astra_turn_core::context_assembly_trace::TurnRetention {
                turn_index: turns.len() as u32,
                role,
                tokens,
                has_tool_calls,
                content_preview: preview,
            });
            continue;
        }

        if let Some(turn) = turns.last_mut() {
            turn.tokens = turn.tokens.saturating_add(tokens);
            turn.has_tool_calls |= has_tool_calls;
            if retained_turn_role_priority(&role) > retained_turn_role_priority(&turn.role) {
                turn.role = role;
            }
            if !preview.is_empty() {
                const MAX_GROUP_PREVIEW_CHARS: usize = 320;
                let joined = if turn.content_preview.is_empty() {
                    preview
                } else {
                    format!("{} · {preview}", turn.content_preview)
                };
                turn.content_preview = astra_turn_core::context_assembly_trace::preview_snippet(
                    &joined,
                    MAX_GROUP_PREVIEW_CHARS,
                );
            }
        }
    }

    turns
}

/// Bounded human evidence for the exact message group accounted for by the
/// context trace. This is observability data, not prompt input and not a UI
/// transcript join key.
fn retained_history_preview(role: &str, content: &str) -> String {
    let snippet = astra_turn_core::context_assembly_trace::preview_snippet(content, 180);
    if snippet.is_empty() {
        String::new()
    } else {
        format!("{role}: {snippet}")
    }
}

fn retained_turn_role_priority(role: &str) -> u8 {
    match role {
        "assistant" => 3,
        "user" => 2,
        "system" => 1,
        _ => 0,
    }
}

// ─── Outbound `/chat` JSON body (was `prepare_turn_request.rs`) ───────────────

/// First-turn / cross-turn counters updated while building the payload.
pub(crate) struct PrepareTurnTelemetry<'a> {
    pub first_selection_report: &'a mut Option<ToolSelectionReport>,
    pub first_budget_pressure: &'a mut f64,
    pub first_context_assembly_ms: &'a mut Option<u64>,
    pub all_selected_skills: &'a mut Vec<String>,
    /// Optional trace collector for observability (M1).
    pub trace_collector: Option<&'a astra_runtime::turn::turn_trace_collector::TurnTraceCollector>,
}

struct PrepareChatTurnRequest<'a> {
    completion_checks: Option<&'a astra_turn_types::CompletionCheckDeclarations>,
    tool_surface_config: &'a astra_config::runtime_config::ToolSurfaceConfig,
    messages: &'a [Value],
    runtime_required_texts: &'a [String],
    runtime_volatile_texts: &'a [String],
    runtime_volatile_injections: &'a [VolatileInjection],
    ephemeral_prefix: Option<&'a Value>,
    current_session_id: Option<&'a str>,
    offering_id: Option<&'a str>,
    model: Option<&'a str>,
    cli_context: Option<&'a crate::cli::cli_config::cli_context::CliContext>,
    context_window_tokens: u32,
    effective_input_budget_tokens: u64,
    explain: AgenticChatExplainFlags,
    project_root: &'a Path,
    message: &'a str,
    parts: &'a [Value],
    user_intent: &'a str,
    semantic_query_override: Option<&'a str>,
    history: &'a [(String, String)],
    recent_tools: &'a [String],
    executor: Arc<ToolExecutor>,

    registry: &'a ToolRegistry,
    all_schemas: &'a [Value],
    valid_tool_names: &'a mut HashSet<String>,
    tool_health: &'a ToolHealthTracker,
    restricted_tools: &'a mut HashSet<String>,
    step_recorder: &'a mut StepRecorder,
    assembly_start: Instant,
    telem: PrepareTurnTelemetry<'a>,
    is_plan_subtask: bool,
    plan_subtask_id: Option<&'a str>,
    /// When true, emit `[chat-turn timing] …` lines to stderr (see `chat_turn_timing_stderr_enabled`).
    timing_phases: bool,
    /// Normal chat: human-readable step shown after the elapsed second count on stderr.
    prep_ui_phase: Option<ChatPrepPhaseLabel>,
    interaction_mode: TurnInteractionMode,
    turn_policy: &'a mut TurnInteractionPolicy,
    /// Authoritative visible-turn number from the outer loop.
    session_turn: u32,
    /// Stable bridge turn-chain id reused across retries within the same visible turn.
    /// Snapshot of session-wide denial pressure (current, max_total) taken at
    /// call time. Published to the observability session so SelfModel can
    /// render it in the system prompt.
    denial_pressure: (u32, u32),
    /// Snapshot of session-wide recent `(tool, reason)` rejections for
    /// SelfModel Gap 3 surface.
    recent_rejections: Vec<(String, String)>,
    /// Optional shared observability hub, forwarded from the SSE fetch request
    /// so the per-turn SelfModel ingest can read recent feedback signals.
    observability_hub: Option<&'a Arc<astra_runtime::observability::ObservabilityHub>>,
    append_system_prompt: Option<&'a str>,
    /// Whether the current permission mode is `Plan`. When true the schema-
    /// preparation step adds every mutating tool to `restricted_tools` so the
    /// model only sees read-only + plan-control tools (`exit_plan_mode` etc.).
    plan_mode_active: bool,
}

pub(crate) fn turn_policy_from_payload_edge_tools(
    payload: &Value,
    interaction_mode: TurnInteractionMode,
) -> TurnInteractionPolicy {
    let schemas = final_visible_tool_schemas_from_payload(payload);
    let mut policy = TurnInteractionPolicy::from_tool_schemas(interaction_mode, &schemas);
    // Pause capability can come from the approval transport even when the
    // caller has no ask_user channel and has restricted that tool.
    policy.allow_ask_user &= policy
        .visible_tool_names
        .iter()
        .any(|name| name == astra_turn_core::interaction_types::ASK_USER_TOOL_NAME);
    policy
}

pub(crate) fn final_visible_tool_schemas_from_payload(payload: &Value) -> Vec<Value> {
    payload
        .get("edge_tools")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default()
}

fn enabled_optional_tool_names_from_schemas<'a>(
    schemas: impl IntoIterator<Item = &'a Value>,
) -> Vec<String> {
    let registry = astra_runtime_env::ToolRegistry::builtins();
    let mut names = schemas
        .into_iter()
        .filter_map(tool_schema_name)
        .filter(|name| {
            registry
                .get(name)
                .is_some_and(astra_runtime_env::ToolSpec::requires_explicit_user_enablement)
        })
        .map(str::to_string)
        .collect::<Vec<_>>();
    names.sort();
    names.dedup();
    names
}

fn surface_report_from_visible_schemas(
    schemas: &[Value],
    schema_budget_used: u32,
    schema_budget_total: u32,
) -> ToolSelectionReport {
    let visible_tools: Vec<String> = schemas
        .iter()
        .filter_map(|schema| tool_schema_name(schema).map(str::to_string))
        .collect();
    ToolSelectionReport {
        visible_count: visible_tools.len() as u32,
        visible_tools,
        schema_budget_used,
        schema_budget_total,
    }
}

fn runtime_filter_turn_schemas_and_report(
    executor: &crate::edge_tools::ToolExecutor,
    turn_schemas: &mut Vec<Value>,
    surface_report: &mut ToolSelectionReport,
) -> bool {
    let had_tools_before =
        !turn_schemas.is_empty() || surface_report_has_visible_tools(surface_report);
    *turn_schemas = executor.runtime_bound_tool_schemas(std::mem::take(turn_schemas));
    let runtime_bound_turn_names =
        astra_turn_core::tool::schema::tool_names_from_schemas(turn_schemas.as_slice());
    surface_report
        .visible_tools
        .retain(|name| runtime_bound_turn_names.contains(name));
    surface_report.visible_count = surface_report.visible_tools.len() as u32;
    had_tools_before
}

fn surface_report_has_visible_tools(report: &ToolSelectionReport) -> bool {
    !report.visible_tools.is_empty() || report.visible_count > 0
}

/// Priority-ordered check chain: first true signal wins. Returns
/// `(should_inject_tools, reason)` where `reason` is for `tracing::trace!`
/// observability only — never branched on by downstream code.
fn tool_surface_should_inject(
    turn_schemas: &[Value],
    surface_report: &ToolSelectionReport,
    had_tools_before_runtime_filter: bool,
    has_recent_tools: bool,
    plan_mode_active: bool,
) -> (bool, &'static str) {
    if !turn_schemas.is_empty() {
        return (true, "visible_tool_candidates");
    }
    if surface_report_has_visible_tools(surface_report) {
        return (true, "surface_report_names");
    }
    if had_tools_before_runtime_filter {
        return (true, "had_tools_before_runtime_filter");
    }
    if has_recent_tools {
        return (true, "recent_tool_context");
    }
    if plan_mode_active {
        return (true, "plan_mode_active");
    }
    if surface_report.schema_budget_total == 0 {
        return (true, "budget_starved_surface");
    }
    (false, "")
}

fn chat_turn_budget_pressure(
    messages: &[Value],
    registry: &ToolRegistry,
    effective_input_budget_tokens: u64,
) -> f64 {
    let schema_tokens = registry.total_always_load_token_cost();
    budget_pressure_for_chat_turn_with_input_budget(
        messages,
        schema_tokens as usize,
        effective_input_budget_tokens,
    )
}

struct PreparedChatTurnPayload {
    payload: Value,
    context_window_estimate: astra_turn_types::ContextWindowUsage,
}

impl std::fmt::Display for PreparedChatTurnPayload {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.payload.fmt(f)
    }
}

impl Deref for PreparedChatTurnPayload {
    type Target = Value;

    fn deref(&self) -> &Self::Target {
        &self.payload
    }
}

/// Project CLI-owned capability facts into the sole Server-loop admission
/// contract. Conversation history, model rounds, tool results, and canonical
/// turn identity deliberately do not cross this boundary: the Server restores
/// and advances those authorities itself.
pub(crate) fn server_loop_admission_payload_with_execution_time_budget(
    mut prepared: Value,
    message: &str,
    explain: bool,
    execution_time_budget: Option<astra_services::runs::ExecutionTimeBudget>,
) -> Result<Value, &'static str> {
    let source = prepared
        .as_object_mut()
        .ok_or("client admission facts must be an object")?;
    let model_selection = source
        .remove("model_selection")
        .ok_or("client admission facts are missing a required field")?;
    let capabilities = source
        .remove("capabilities")
        .ok_or("client admission facts are missing a required field")?;

    // The active CLI transport explicitly binds the workspace and executor.
    // Only the selected Edge boundary has access to the local filesystem.
    let edge_executor_id = source
        .get("edge_executor_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or("client admission facts have no executable edge identity")?
        .to_string();
    let edge_profile = source
        .get("edge_profile")
        .and_then(Value::as_object)
        .ok_or("client admission facts have no edge workspace profile")?;
    let workspace_root = edge_profile
        .get("cwd")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or("client admission facts have no edge workspace root")?
        .to_string();
    let workspace_display_name = edge_profile
        .get("display_name")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or("CLI workspace")
        .to_string();
    let workspace_authority = match edge_profile.get("authority") {
        None => "read_write",
        Some(Value::String(authority)) if authority == "read_only" => "read_only",
        Some(Value::String(authority)) if authority == "read_write" => "read_write",
        Some(Value::String(authority)) if authority == "none" => "none",
        Some(_) => return Err("client admission facts have invalid workspace authority"),
    }
    .to_string();
    let mut context = serde_json::Map::new();
    for field in ["edge_tools", "edge_profile", "edge_skills", "thinking"] {
        if let Some(value) = source.remove(field) {
            context.insert(field.to_string(), value);
        }
    }
    if let Some(mut extra) = source.remove("context")
        && let Some(extra) = extra.as_object_mut()
    {
        for key in [
            astra_turn_types::EXECUTOR_PERMISSION_MODE_CONTEXT_KEY,
            astra_turn_types::DELEGATED_MODEL_REQUIREMENTS_CONTEXT_KEY,
        ] {
            if let Some(value) = extra.remove(key) {
                context.insert(key.to_string(), value);
            }
        }
    }

    let mut request = serde_json::Map::from_iter([
        ("message".to_string(), Value::String(message.to_string())),
        ("model_selection".to_string(), model_selection),
        (
            "edge_executor_id".to_string(),
            Value::String(edge_executor_id.clone()),
        ),
        (
            "workspace_binding".to_string(),
            serde_json::json!({
                "kind": "edge_workspace",
                "display_name": workspace_display_name,
                "root": workspace_root,
                "source": {"kind": "edge_path", "path": workspace_root},
                "authority": workspace_authority,
            }),
        ),
        (
            "executor_binding".to_string(),
            serde_json::json!({
                "kind": "edge_agent",
                "executor_id": edge_executor_id,
                "display_name": workspace_display_name,
                "transport": "edge_ledger",
                "status": "online",
            }),
        ),
        ("capabilities".to_string(), capabilities),
        ("explain".to_string(), Value::Bool(explain)),
        ("interactive_client".to_string(), Value::Bool(true)),
        (
            "execution_policy".to_string(),
            // Use one typed semantic admission at the start of an unbound
            // conversation. The server skips it once Work is bound, so later
            // rounds do not pay a second model request or churn the cache.
            // The primary model already sees the skill catalog. Leave skill
            // selection to it without a serial preflight judge.
            serde_json::json!({"turn_intent": "auto", "skill_auto_route": "disabled"}),
        ),
    ]);
    for field in [
        "user_intent",
        "parts",
        "runtime_system_prompt",
        "session_id",
        "agent_id",
        "interaction_mode",
        "enabled_tools",
        "plan_subtask_id",
        "is_plan_subtask",
        "requested_model_policy",
        "completion_checks",
    ] {
        if let Some(value) = source.remove(field) {
            request.insert(field.to_string(), value);
        }
    }
    if let Some(execution_time_budget) = execution_time_budget {
        request.insert(
            "execution_time_budget".to_string(),
            serde_json::to_value(execution_time_budget)
                .expect("ExecutionTimeBudget must remain JSON serializable"),
        );
    }
    if message == astra_prompts::memory_types::ORGANIZE_MEMORY_REQUEST {
        // This command already has one explicit job. It needs neither a Work
        // decision nor skill routing. Keep normal server tool authorization.
        request.insert("allow_tools".into(), json!(["memory"]));
        request.insert("allow_skills".into(), json!([]));
        request.insert(
            "execution_policy".into(),
            json!({
                "turn_intent": "fixed_default", "skill_auto_route": "disabled"
            }),
        );
        context
            .get_mut("edge_profile")
            .and_then(Value::as_object_mut)
            .ok_or("memory organization needs an edge profile")?
            .insert(
                astra_turn_core::chat_turn_edge_profile::EDGE_PROFILE_KEY_MEMORY_ORGANIZATION
                    .into(),
                Value::Bool(true),
            );
    }
    request.insert("context".into(), Value::Object(context));
    Ok(Value::Object(request))
}

fn requested_thinking(model: Option<&str>) -> ThinkingConfig {
    astra_core::model_override::normalize_model_override(model)
        .map(|selector| resolve_model_thinking_request(selector).1)
        .unwrap_or(ThinkingConfig::ModelDefault)
}

/// A browser terminal bearer admits model calls without dispatching tools to
/// the Runner's separately authenticated Edge service.
fn runner_terminal_admission_payload(
    offering_id: Option<&str>,
    session_id: Option<&str>,
    message: &str,
    parts: &[Value],
    model: Option<&str>,
    explain: bool,
    execution_time_budget: Option<astra_services::runs::ExecutionTimeBudget>,
) -> Result<Value, &'static str> {
    let offering_id = offering_id
        .filter(|id| !id.trim().is_empty())
        .ok_or("Select a model with /model before sending a Runner terminal message")?;
    let mut request = json!({
        "message": message,
        "parts": parts,
        "model_selection": {"offering_id": offering_id},
        "context": {"thinking": requested_thinking(model).to_payload_value()},
        "explain": explain,
        "allow_tools": [],
        "allow_skills": [],
    });
    if let Some(id) = session_id {
        request["session_id"] = json!(id);
    }
    if let Some(budget) = execution_time_budget {
        request["execution_time_budget"] = json!(budget);
    }
    Ok(request)
}

fn attach_typed_edge_skill_catalog(payload: &mut Value, listing: Option<&Value>) {
    let Some(edge_skills) = listing
        .and_then(|listing| listing.get("edge_skills"))
        .and_then(Value::as_array)
        .filter(|skills| !skills.is_empty())
    else {
        return;
    };
    payload["edge_skills"] = Value::Array(edge_skills.clone());
}

fn active_workspace_notice(
    executor: &crate::edge_tools::ToolExecutor,
    project_root: &Path,
) -> Option<String> {
    if let Some(session) = executor.get_worktree_session()
        && let Some(error) = session.recovery_error
    {
        return Some(format!(
            "At the start of this turn the selected local workspace could not be restored: {error}. Consult the worktree tool's current result before using local paths; later worktree results supersede this snapshot."
        ));
    }
    let active = executor.effective_project_root();
    (active.as_path() != project_root).then(|| format!(
        "At the start of this turn the selected local workspace was `{}`. Local paths and Bash workdir use the selected workspace; subsequent worktree tool results supersede this snapshot. To use the original checkout, explicitly leave the selected worktree first.",
        active.display()
    ))
}

pub(super) fn is_runtime_reconciliation_turn(
    message: &str,
    semantic_query_override: Option<&str>,
    runtime_required_texts: &[String],
) -> bool {
    message == astra_turn_core::chat_turn_edge_profile::RUNTIME_RECONCILIATION_USER_ENVELOPE
        && semantic_query_override.is_some()
        && runtime_required_texts
            .iter()
            .any(|text| !text.trim().is_empty())
}

fn attach_root_executor_permission_mode(
    payload: &mut Value,
    current_mode: crate::cli::permission_manager::PermissionMode,
    danger_full_access_opt_in: bool,
) {
    if current_mode == crate::cli::permission_manager::PermissionMode::DangerFullAccess
        && danger_full_access_opt_in
    {
        payload["context"][astra_turn_types::EXECUTOR_PERMISSION_MODE_CONTEXT_KEY] =
            json!("danger_full_access");
    }
}

#[cfg(test)]
mod root_executor_permission_mode_tests {
    use super::*;

    #[test]
    fn fresh_root_danger_survives_admission_only_with_local_opt_in() {
        let workspace = tempfile::tempdir().unwrap();
        let payload = || {
            json!({
                "model_selection": {"offering_id": "test-model"},
                "capabilities": [],
                "edge_executor_id": "edge-test",
                "edge_profile": {
                    "cwd": workspace.path().to_string_lossy(),
                    "display_name": "test"
                },
                "interaction_mode": "auto"
            })
        };

        let mut without_opt_in = payload();
        attach_root_executor_permission_mode(
            &mut without_opt_in,
            crate::cli::permission_manager::PermissionMode::DangerFullAccess,
            false,
        );
        let without_opt_in = server_loop_admission_payload_with_execution_time_budget(
            without_opt_in,
            "run the local skill",
            false,
            None,
        )
        .unwrap();
        assert!(
            without_opt_in["context"][astra_turn_types::EXECUTOR_PERMISSION_MODE_CONTEXT_KEY]
                .is_null()
        );

        let mut with_opt_in = payload();
        attach_root_executor_permission_mode(
            &mut with_opt_in,
            crate::cli::permission_manager::PermissionMode::DangerFullAccess,
            true,
        );
        let with_opt_in = server_loop_admission_payload_with_execution_time_budget(
            with_opt_in,
            "run the local skill",
            false,
            None,
        )
        .unwrap();
        assert_eq!(
            with_opt_in["context"][astra_turn_types::EXECUTOR_PERMISSION_MODE_CONTEXT_KEY],
            "danger_full_access"
        );

        // The launch-time opt-in is process-lifetime authority, not the
        // current mode. Switching to a restricted mode must stop advertising
        // Danger on subsequent fresh root admissions.
        for current_mode in [
            crate::cli::permission_manager::PermissionMode::Prompt,
            crate::cli::permission_manager::PermissionMode::Plan,
        ] {
            let mut restricted = payload();
            attach_root_executor_permission_mode(&mut restricted, current_mode, true);
            let restricted = server_loop_admission_payload_with_execution_time_budget(
                restricted,
                "run the local skill",
                false,
                None,
            )
            .unwrap();
            assert!(
                restricted["context"][astra_turn_types::EXECUTOR_PERMISSION_MODE_CONTEXT_KEY]
                    .is_null(),
                "{current_mode:?} inherited the Danger launch opt-in"
            );
        }
    }
}

async fn prepare_chat_turn_payload(
    ctx: PrepareChatTurnRequest<'_>,
    edge_executor_id: &str,
) -> Result<PreparedChatTurnPayload, String> {
    let timing = ctx.timing_phases;
    let mut mark = Instant::now();
    let prep_wall = mark;

    touch_prep_ui_phase(&ctx.prep_ui_phase, "Starting…");

    let normalized_prompt =
        astra_turn_core::runtime_scaffolding::normalize_prompt_facing_runtime_messages(
            crate::cli::history_work::clone_json_history(
                astra_core::history_work::HistoryWorkSite::CliPromptNormalizationClone,
                ctx.messages,
            ),
        );
    let prompt_messages = normalized_prompt.messages;
    let mut runtime_required_texts = Vec::new();
    for text in normalized_prompt
        .required_runtime_texts
        .iter()
        .chain(ctx.runtime_required_texts.iter())
        .map(|text| text.trim())
        .filter(|text| !text.is_empty())
    {
        if !runtime_required_texts
            .iter()
            .any(|existing| existing == text)
        {
            runtime_required_texts.push(text.to_string());
        }
    }

    // The TUI polls this future alongside keyboard events. Keep all blocking
    // workspace discovery (including git status, diffs and log) off that task.
    let root = ctx.project_root.to_owned();
    let (edge_profile, memory_project) = tokio::task::spawn_blocking(move || {
        let (git_branch, memory_project) = read_git_context(&root)
            .map(|(branch, project)| (Some(branch), project))
            .unwrap_or_default();
        let profile = astra_turn_core::chat_turn_edge_profile::build_base_edge_profile_value(
            root.to_string_lossy().as_ref(),
            git_branch,
            astra_turn_core::edge_prompt_context::detect_workspace_context(&root),
        );
        (profile, memory_project)
    })
    .await
    .map_err(|error| format!("Workspace probe failed before dispatch: {error}"))?;
    let requested_model_policy = ctx
        .cli_context
        .and_then(|context| context.requested_model_policy.as_ref())
        .cloned()
        .unwrap_or(astra_turn_types::RequestedModelPolicy::Inherit);
    // The resolver already selected this Offering. Preserve the caller's
    // choice without a second lookup; a resolved default is never Fixed.
    let requested_model_policy = match (&requested_model_policy, ctx.offering_id) {
        (
            astra_turn_types::RequestedModelPolicy::Fixed {
                selector:
                    astra_turn_types::ModelSelector::ConfiguredName {
                        model_name,
                        source: None,
                    },
            },
            Some(offering_id),
        ) if ctx.model.is_some_and(|model| {
            astra_turn_core::thinking_config::resolve_model_thinking_request(model).0 == model_name
        }) =>
        {
            astra_turn_types::RequestedModelPolicy::Fixed {
                selector: astra_turn_types::ModelSelector::OfferingId {
                    offering_id: offering_id.to_string(),
                },
            }
        }
        _ => requested_model_policy,
    };
    let thinking_config = requested_thinking(ctx.model);
    crate::cli::history_work::record_json_history(
        astra_core::history_work::HistoryWorkSite::CliPromptPayloadClone,
        &prompt_messages,
    );
    // Prepare only client-owned admission facts. Model messages and turn
    // identities are restored and advanced by the Server.
    let mut payload = json!({
        "user_intent": ctx.user_intent,
        "parts": ctx.parts,
        "session_id": ctx.current_session_id,
        "agent_id": "astra-cli",
        "interaction_mode": ctx.interaction_mode.label(),
        "edge_executor_id": edge_executor_id,
        "capabilities": astra_thin_client::builtin_capability_preset(),
        "edge_profile": edge_profile,
        "thinking": thinking_config.to_payload_value(),
    });
    // The current permission mode is attached by the admission caller, which
    // owns the live PermissionManager. Payload preparation itself has no
    // permission-state authority.
    // Later explicit saves and recalls must match the fresh opening read.
    if !ctx.restricted_tools.contains("memory")
        && let Some(subject) = memory_project
    {
        payload["edge_profile"]
            [astra_turn_core::chat_turn_edge_profile::EDGE_PROFILE_KEY_MEMORY_PROJECT] =
            json!(subject);
    }
    payload["edge_profile"]
        [astra_turn_core::chat_turn_edge_profile::EDGE_PROFILE_KEY_RUNTIME_STABLE_TEXTS] =
        json!([crate::cli::mcp_config::MCP_SETUP_GUIDANCE]);
    if let Some(offering_id) = ctx.offering_id {
        payload["model_selection"] = json!({"offering_id": offering_id});
    }
    payload["requested_model_policy"] =
        serde_json::to_value(requested_model_policy).expect("model policy serializes");

    if let Some(checks) = ctx.completion_checks {
        payload["completion_checks"] = serde_json::to_value(checks)
            .expect("completion declarations must remain JSON serializable");
    }

    // Carry only typed routing metadata across the trust boundary. Full skill
    // instructions remain client-owned and are returned only after the model
    // selects one through the `skill` tool. The server renders this catalog
    // with its canonical escaping/budget rules; raw client prompt fragments
    // are not treated as catalog authority.
    attach_typed_edge_skill_catalog(&mut payload, ctx.ephemeral_prefix);

    if is_runtime_reconciliation_turn(
        ctx.message,
        ctx.semantic_query_override,
        ctx.runtime_required_texts,
    ) && let Some(edge_profile) = payload
        .get_mut("edge_profile")
        .and_then(Value::as_object_mut)
    {
        edge_profile.insert(
            astra_turn_core::chat_turn_edge_profile::EDGE_PROFILE_KEY_RUNTIME_RECONCILIATION_TURN
                .to_string(),
            Value::Bool(true),
        );
    }

    if !runtime_required_texts.is_empty()
        && let Some(root) = payload.as_object_mut()
        && let Some(ep) = root.get_mut("edge_profile")
        && let Some(ep_obj) = ep.as_object_mut()
    {
        ep_obj.insert(
            astra_turn_core::chat_turn_edge_profile::EDGE_PROFILE_KEY_RUNTIME_REQUIRED_TEXTS
                .to_string(),
            json!(runtime_required_texts),
        );
    }

    // A selected worktree is owned by the local executor. Keep its changing
    // path in the existing volatile lane so ordinary turns retain the cached
    // stable prefix and the model sees the root used by subsequent tools.
    if !ctx.runtime_volatile_texts.is_empty()
        && let Some(root) = payload.as_object_mut()
        && let Some(ep) = root.get_mut("edge_profile")
        && let Some(ep_obj) = ep.as_object_mut()
    {
        ep_obj.insert(
            astra_turn_core::chat_turn_edge_profile::EDGE_PROFILE_KEY_RUNTIME_VOLATILE_TEXTS
                .to_string(),
            json!(ctx.runtime_volatile_texts),
        );
    }

    let mut injections =
        astra_runtime::turn::agentic_loop::host::runtime_volatile_injections_edge_profile_value(
            ctx.runtime_volatile_injections,
        )
        .and_then(|value| value.as_array().cloned())
        .unwrap_or_default();
    if let Some(notice) = active_workspace_notice(&ctx.executor, ctx.project_root) {
        injections.push(json!(
            astra_turn_core::chat_turn_edge_profile::RuntimeVolatileInjection {
                kind: "active_workspace".into(),
                delivery_class:
                    astra_turn_core::chat_turn_edge_profile::VolatileDeliveryClass::RequiredContext,
                payload: json!(notice),
                round_index: 0,
                authority_lifetime: Some(
                    astra_turn_types::RuntimeAuthorityLifetime::CurrentUserTurn
                ),
            }
        ));
    }
    if !injections.is_empty()
        && let Some(root) = payload.as_object_mut()
        && let Some(ep) = root.get_mut("edge_profile")
        && let Some(ep_obj) = ep.as_object_mut()
    {
        ep_obj.insert(
            astra_turn_core::chat_turn_edge_profile::EDGE_PROFILE_KEY_RUNTIME_VOLATILE_INJECTIONS
                .to_string(),
            json!(injections),
        );
    }

    // The rendered `ephemeral_prefix.content` remains local adapter state. It
    // is intentionally not copied into the request; only its typed catalog
    // projection above crosses the trust boundary.

    let budget_pressure = chat_turn_budget_pressure(
        &prompt_messages,
        ctx.registry,
        ctx.effective_input_budget_tokens,
    );
    let memory_retrieval_decision =
        astra_turn_core::retrieval::decide_cross_session_memory_retrieval(
            ctx.message,
            ctx.semantic_query_override,
            !ctx.history.is_empty(),
        );
    let semantic_query_str = memory_retrieval_decision.query();

    touch_prep_ui_phase(&ctx.prep_ui_phase, "Preparing tools…");

    ctx.step_recorder
        .record_perceive(semantic_query_str, &[], &[]);

    // Skill activation is handled exclusively by the `skill` tool in the agentic loop
    // (see turn/skill_tool.rs + partition_and_execute_skills). The model decides when
    // to invoke skills by calling the tool, rather than having skills pre-injected by
    // the tool surface builder.

    let (turn_schemas, surface_report, surface_latency_ms) = {
        let sel_start = Instant::now();
        touch_prep_ui_phase(&ctx.prep_ui_phase, "Loading schemas…");
        let budget = ctx.registry.default_schema_budget();
        let (schemas, report) = ctx.registry.build_turn_surface_with_report(None, budget);
        let sel_latency_ms = sel_start.elapsed().as_millis() as u64;
        (schemas, report, sel_latency_ms)
    };
    log_chat_turn_timing_phase(timing, "registry_load_schemas", &mut mark);

    let mut turn_schemas = turn_schemas;
    let mut surface_report = surface_report;
    if let Some(required) = ctx.executor.take_pending_round_tool_boost() {
        let required_refs: Vec<&str> = required.iter().map(String::as_str).collect();
        astra_turn_core::tool_schema_prune::inject_required_tool_names(
            &mut turn_schemas,
            &mut surface_report,
            &required_refs,
            ctx.all_schemas,
        );
    }
    let had_tools_before_runtime_filter = runtime_filter_turn_schemas_and_report(
        ctx.executor.as_ref(),
        &mut turn_schemas,
        &mut surface_report,
    );
    // NOTE: `schema_budget_used` is intentionally NOT recomputed here. The
    // `surface_report_from_visible_schemas` call below is the single source
    // of truth for the final report's budget; any value set on the
    // intermediate `surface_report.schema_budget_used` would be overwritten and
    // never consumed. See test
    // `surface_report_from_visible_schemas_is_single_source_for_budget`.

    let (inject_tools, surface_reason) = tool_surface_should_inject(
        &turn_schemas,
        &surface_report,
        had_tools_before_runtime_filter,
        !ctx.recent_tools.is_empty(),
        ctx.plan_mode_active,
    );
    tracing::trace!(
        target: "astra.tool_surface",
        reason = surface_reason,
        inject_tools,
        "chat turn tool surface decision"
    );
    // A plan-mode turn must be able to leave its active policy overlay without
    // an additional discovery round trip. Keep this independent from the
    // general tool-surface injection decision: the exit invariant is a policy
    // requirement, not an incidental consequence of prior tool context.
    // Ordinary turns keep these rare transitions deferred behind `tool_search`.
    if ctx.plan_mode_active {
        astra_turn_core::tool_schema_prune::inject_required_tool_names(
            &mut turn_schemas,
            &mut surface_report,
            PLAN_MODE_ESCAPE_HATCHES,
            ctx.all_schemas,
        );
    }
    if inject_tools {
        let has_tool_search = turn_schemas
            .iter()
            .filter_map(tool_schema_name)
            .any(|name| name == "tool_search");
        if !has_tool_search {
            // Deferred discovery must never be stranded behind its own
            // deferred surface. Once the structural decision says this is a
            // tool-bearing turn, the activation primitive must be visible or
            // the model has no recovery path.
            astra_turn_core::tool_schema_prune::inject_required_tool_names(
                &mut turn_schemas,
                &mut surface_report,
                &["tool_search"],
                ctx.all_schemas,
            );
        }
    }

    // Runtime-filter after tool injection to keep schemas consistent with
    // executor capabilities. The return value is intentionally discarded: this
    // second pass only cleans up the tool surface, it does not feed the
    // had_tools_before snapshot.
    let _had_tools_before = runtime_filter_turn_schemas_and_report(
        ctx.executor.as_ref(),
        &mut turn_schemas,
        &mut surface_report,
    );

    // `invoke_tool` is a runtime protocol, not an executor capability, so it
    // is deliberately appended after capability filtering.  Its logical
    // target is re-admitted by the shared carrier resolver before policy and
    // execution.  Keeping this one small schema stable replaces the old
    // selected-full-schema injection that churned `tools[]` across rounds.
    append_deferred_tool_invocation_carrier(&mut turn_schemas, inject_tools, ctx.restricted_tools);
    let no_tools = ctx
        .restricted_tools
        .contains(crate::cli::cli_config::cli_context::NO_TOOLS_POLICY_MARKER);
    if no_tools {
        turn_schemas.clear();
    }

    // Plan mode is enforced at permission/tool preflight time, not by
    // mutating `restricted_tools` here. Keeping schema filtering out of
    // payload assembly avoids plan/default prompt-cache churn and prevents
    // stale hard restrictions from leaking into later turns.

    ctx.executor.set_budget_pressure(budget_pressure);

    let eligible_surface_schemas: Vec<Value> = ctx
        .registry
        .all_tool_schemas()
        .iter()
        .filter(|schema| {
            !no_tools
                && tool_schema_name(schema)
                    .map(|name| !ctx.restricted_tools.contains(name))
                    .unwrap_or(true)
        })
        .cloned()
        .collect();
    let eligible_surface_schemas = ctx
        .executor
        .runtime_bound_tool_schemas(eligible_surface_schemas);
    let eligible_provider_schemas = if no_tools {
        Vec::new()
    } else {
        ctx.executor
            .runtime_bound_provider_owned_schemas_excluding(ctx.restricted_tools)
    };
    // The CLI callback executor dispatches its public names directly; its MCP
    // manager owns the subsequent mapping to the actual MCP server/tool.
    // Publish this adapter identity explicitly alongside the full contracts.
    let native_ids: std::collections::BTreeMap<String, String> = eligible_provider_schemas
        .iter()
        .filter_map(tool_schema_name)
        .map(|name| (name.to_string(), name.to_string()))
        .collect();
    let mut restricted_tool_names = ctx.restricted_tools.iter().collect::<Vec<_>>();
    restricted_tool_names.sort();
    merge_edge_profile_extensions(
        &mut payload,
        &json!({
            astra_turn_core::chat_turn_edge_profile::EDGE_PROFILE_KEY_TOOL_NATIVE_IDS: native_ids,
            // Server also owns builtin schemas. Carry the deny set so it
            // cannot reintroduce a tool whose client channel is unavailable.
            astra_turn_core::chat_turn_edge_profile::EDGE_PROFILE_KEY_RESTRICTED_TOOL_NAMES: restricted_tool_names,
        }),
    );
    attach_filtered_edge_tools_to_payload(&mut payload, turn_schemas, ctx.restricted_tools);
    // Sync the executor guard from the final payload, after capability
    // restrictions and interaction-mode filtering have all been applied. The
    // guard must mirror what the model actually saw.
    let final_visible_schemas = final_visible_tool_schemas_from_payload(&payload);
    let final_visible_tool_names =
        astra_turn_core::tool::schema::tool_names_from_schemas(&final_visible_schemas);
    // `enabled_tools` describes product capabilities already present on this
    // request's executable edge/provider surface. It is not inferred from
    // user prose and it does not approve an invocation: domain/effect
    // permissions still run at the tool boundary. Publishing this fact keeps
    // root, Work-item, and delegated child admission on one authority chain.
    let enabled_optional_tools = enabled_optional_tool_names_from_schemas(
        eligible_surface_schemas
            .iter()
            .chain(eligible_provider_schemas.iter()),
    );
    if let Some(root) = payload.as_object_mut() {
        root.insert("enabled_tools".to_string(), json!(enabled_optional_tools));
    }
    let tool_surface = tool_registry::surface::ToolSurface::build_excluding_visible(
        eligible_surface_schemas,
        ctx.tool_surface_config,
        &eligible_provider_schemas,
        &final_visible_tool_names,
    );
    let mut activatable_tool_names = HashSet::new();
    let mut omitted_deferred_tool_names: Vec<String> = Vec::new();
    // Always send always_load tool names so the server can place cache_control
    // markers at the correct always_load/dynamic boundary. User TOML can add
    // tools to the declaration defaults, so this must be the resolved runtime
    // set — not a compile-time constant.
    let always_load_names = ctx.registry.always_load_tool_names_sorted();
    if !final_visible_tool_names.is_empty() && !always_load_names.is_empty() {
        merge_edge_profile_extensions(
            &mut payload,
            &json!({
                EDGE_PROFILE_KEY_ALWAYS_LOAD_TOOL_NAMES: always_load_names,
            }),
        );
    }
    if !final_visible_tool_names.is_empty()
        && final_visible_tool_names.contains("tool_search")
        && let Some(manifest) =
            tool_surface.deferred_manifest_with_context_window(Some(ctx.context_window_tokens))
    {
        omitted_deferred_tool_names = manifest.omitted_names.clone();
        activatable_tool_names = manifest.names.iter().cloned().collect();
        // Keep the full contract in the edge→server control-plane lane for
        // provider-owned deferred tools. The model only receives the compact
        // manifest and the stable carrier schema; these full values are used
        // later for typed admission/digest resolution and never enter
        // `tools[]`.
        let deferred_provider_names: HashSet<&str> =
            manifest.names.iter().map(String::as_str).collect();
        let deferred_provider_schemas = deferred_provider_schemas_for_names(
            &eligible_provider_schemas,
            &deferred_provider_names
                .iter()
                .map(|name| (*name).to_string())
                .collect(),
        );
        merge_edge_profile_extensions(
            &mut payload,
            &json!({
                EDGE_PROFILE_KEY_DEFERRED_TOOLS_TEXT: manifest.text,
                EDGE_PROFILE_KEY_DEFERRED_TOOLS_CONTEXT_WINDOW: manifest.context_window,
                EDGE_PROFILE_KEY_DEFERRED_TOOL_NAMES: manifest.names,
                EDGE_PROFILE_KEY_DEFERRED_TOOL_OMITTED_NAMES: manifest.omitted_names,
                EDGE_PROFILE_KEY_DEFERRED_TOOL_SCHEMAS: deferred_provider_schemas,
            }),
        );
    }
    let deferred_available = activatable_tool_names.len().min(u32::MAX as usize) as u32;
    ctx.executor
        .set_current_tool_surface(&final_visible_schemas, activatable_tool_names);
    // Telemetry truth: recompute token cost from the actual final visible
    // schemas. The intermediate report may include recommendation hints later
    // stripped by capability/interaction-mode filtering.
    // Final persisted reports must keep `visible_count`, `visible_tools`,
    // and `schema_budget_used` on the same full-visible-surface basis.
    let visible_tool_costs: Vec<(String, u32)> = final_visible_schemas
        .iter()
        .filter_map(|schema| {
            tool_schema_name(schema).map(|name| (name.to_string(), ctx.registry.token_cost(name)))
        })
        .collect();
    let visible_tool_tokens_total_u64: u64 = visible_tool_costs
        .iter()
        .map(|(_, cost)| u64::from(*cost))
        .sum();
    let visible_tool_tokens_total =
        trace_token_count_u32(visible_tool_tokens_total_u64, "visible_tool_tokens_total");
    let final_surface_report = surface_report_from_visible_schemas(
        &final_visible_schemas,
        visible_tool_tokens_total,
        surface_report.schema_budget_total,
    );
    // `first_selection_report` is turn-level telemetry and intentionally
    // remains immutable after round zero. Step telemetry is round-level and
    // must use this round's actual final surface.
    let current_surface_report = final_surface_report.clone();
    *ctx.valid_tool_names = final_visible_tool_names;

    if let Some(collector) = ctx.telem.trace_collector {
        collector.record_tool_surface_with_deferred(
            astra_runtime::turn::turn_trace_collector::ToolSurfaceDeferredInput {
                visible_tools: &final_surface_report.visible_tools,
                per_tool_costs: &visible_tool_costs,
                tools_available: final_visible_schemas.len() as u32,
                latency_ms: surface_latency_ms,
                // Selected targets are retained as typed activation evidence,
                // not as additional provider schemas.
                deferred_active_tools: &[],
                deferred_available,
                deferred_omitted_tools: &omitted_deferred_tool_names,
            },
        );
    }

    capture_first_surface_report_if_empty(
        ctx.telem.first_selection_report,
        ctx.telem.first_budget_pressure,
        final_surface_report,
        budget_pressure,
    );
    *ctx.turn_policy = turn_policy_from_payload_edge_tools(&payload, ctx.interaction_mode);
    log_chat_turn_timing_phase(timing, "skill_merge_attach_edge_tools", &mut mark);

    touch_prep_ui_phase(&ctx.prep_ui_phase, "Finishing up…");

    if ctx.explain.explain_stderr {
        if let Some(restricted_line) = restricted_tools_explain_text(ctx.restricted_tools) {
            eprintln!("{}", restricted_line.as_str().dim());
        }
    }

    record_agentic_step_plan_after_payload_prep(
        ctx.step_recorder,
        Some(&current_surface_report),
        budget_pressure,
    );

    record_first_latency_ms_since(ctx.telem.first_context_assembly_ms, ctx.assembly_start);

    inject_runtime_turn_overrides(&mut payload, ctx.is_plan_subtask, ctx.plan_subtask_id);
    // ─── SelfModel: inject self-awareness text into edge_profile ───
    // Publish current denial pressure and rejection reasons to SelfModel.
    {
        let (current, max_total) = ctx.denial_pressure;
        if let Some(session_lock) = &ctx.executor.observability_session
            && let Ok(mut session) = session_lock.write()
        {
            session.last_denial_pressure = Some(astra_runtime::self_model::DenialPressureView {
                total_denials: current,
                max_total,
            });
            session.recent_rejections = ctx
                .recent_rejections
                .iter()
                .map(
                    |(tool, reason)| astra_runtime::self_model::RejectionSummary {
                        tool: tool.clone(),
                        reason: reason.clone(),
                    },
                )
                .collect();

            // Publish the four SelfModel inputs that were previously hard-coded
            // to empty at `build_self_model_snapshot`.
            // TODO: surface real skill names once the active-skill registry is
            // reachable here; for now we mirror `all_selected_skills` which
            // tracks skills actually chosen this session.
            let skills = ctx.telem.all_selected_skills.clone();
            let tool_health_entries = ctx.tool_health.export();
            let scenario = session.current_scenario();
            let recent_signals = ctx
                .observability_hub
                .as_ref()
                .map(|hub| hub.recent_feedback_signals())
                .unwrap_or_default();
            session.ingest_self_model_inputs(skills, tool_health_entries, scenario, recent_signals);

            // Injection-freshness observation is deferred to after the
            // turn's SSE stream finishes (see `post_turn_observe_injections`
            // in `server_admission_host.rs`). Observing here would fire before
            // the bridge has actually composed its bridge-generated
            // channels (memoria_prefetch, tool_round_guidance, volatile) and leave
            // them permanently `Untracked` in introspect's freshness
            // report.
        }
    }
    if let Some(self_model) = ctx.executor.build_self_model_snapshot() {
        // Gate on signal content, not raw length. A bare `Turn: N\nTokens: …`
        // header easily passes a length threshold but carries no actionable
        // signal for the LLM — emitting it every turn wastes ~500 tokens
        // (and the tokens are in the volatile lane, so they never cache).
        if self_model.has_meaningful_self_awareness() {
            let text = self_model.to_system_prompt_section();
            if !text.trim().is_empty()
                && let Some(root) = payload.as_object_mut()
                && let Some(ep) = root.get_mut("edge_profile")
                && let Some(ep_obj) = ep.as_object_mut()
            {
                ep_obj.insert("self_awareness_text".to_string(), json!(text));
            }
        }
    }
    // ─── Recent-argument hints (gap #5): surface just-used paths + commands ───
    if let Some(hints_text) =
        astra_runtime::recent_arg_hints::prompt_block_from_messages(&prompt_messages)
        && let Some(root) = payload.as_object_mut()
        && let Some(ep) = root.get_mut("edge_profile")
        && let Some(ep_obj) = ep.as_object_mut()
    {
        ep_obj.insert("recent_arg_hints_text".to_string(), json!(hints_text));
    }
    // ─── Runtime context: keep it on the typed Server admission lane ───
    if let Some(extra) = ctx.append_system_prompt {
        if let Some(root) = payload.as_object_mut() {
            root.insert("runtime_system_prompt".to_string(), json!(extra));
        }
    }
    log_chat_turn_timing_phase(timing, "self_awareness_inject", &mut mark);

    // Injection-freshness observation happens AFTER the bridge's SSE
    // stream completes (see `post_turn_observe_injections` in
    // `server_admission_host.rs`), so we can merge the 5 bridge-generated
    // channels (captured via the `injection_freshness` SSE event into
    // `ChatTurnSseAccum.injection_fingerprints`) with the CLI-owned
    // self-awareness snapshot.

    // ─── Context-window estimate / trace collection ───────────────────────
    // The runtime owns the final system prompt, so this starts without it and
    // is amended by the `context_meta` SSE event before the model responds.
    let schema_tokens = trace_token_count_u32(visible_tool_tokens_total_u64, "tool_schema_tokens");
    let max_tokens = trace_token_count_u32(ctx.effective_input_budget_tokens, "max_tokens");
    let history_messages = retained_history_messages(&prompt_messages);
    let history_tokens_u64: u64 = history_messages
        .iter()
        .map(|m| prompts::estimate_str_tokens(&msg_content(m)) as u64)
        .sum();
    let history_tokens = trace_token_count_u32(history_tokens_u64, "history_tokens");
    let user_message_tokens_u64 = prompts::estimate_str_tokens(ctx.message) as u64;
    let user_message_tokens = trace_token_count_u32(user_message_tokens_u64, "user_message_tokens");
    let memory_tokens_u64 = 0u64;
    let memory_tokens = trace_token_count_u32(memory_tokens_u64, "memory_tokens");
    let estimated_total = trace_token_count_u32(
        history_tokens_u64
            + memory_tokens_u64
            + visible_tool_tokens_total_u64
            + user_message_tokens_u64,
        "estimated_total",
    );

    if let Some(collector) = ctx.telem.trace_collector {
        let turns_retained = build_retained_history_turns(history_messages);
        collector.set_history_retained(&turns_retained);

        collector.record_token_budget_estimate(
            0,
            history_tokens,
            memory_tokens,
            schema_tokens,
            user_message_tokens,
            estimated_total,
            max_tokens,
            budget_pressure,
        );
    }

    log_chat_turn_timing_phase(timing, "finalize_payload_records", &mut mark);
    if timing {
        eprintln!(
            "{}",
            format!(
                "  [chat-turn timing] prepare_payload_wall_total: {}ms",
                prep_wall.elapsed().as_millis()
            )
            .dim()
        );
    }

    ctx.executor
        .publish_parent_model_reasoning(ctx.offering_id, ctx.model, thinking_config);
    Ok(PreparedChatTurnPayload {
        payload,
        context_window_estimate: astra_turn_types::ContextWindowUsage::estimated(
            u64::from(estimated_total),
            u64::from(max_tokens),
        ),
    })
}

fn inject_runtime_turn_overrides(
    payload: &mut Value,
    is_plan_subtask: bool,
    plan_subtask_id: Option<&str>,
) {
    let Some(root) = payload.as_object_mut() else {
        return;
    };

    if is_plan_subtask {
        root.insert("is_plan_subtask".into(), json!(true));
    }
    if let Some(id) = plan_subtask_id.map(str::trim).filter(|s| !s.is_empty()) {
        root.insert("plan_subtask_id".into(), json!(id));
    }
}

// Skill activation goes through the `skill` tool in the agentic loop, not
// hidden payload injection.

// ─── Fetch: payload → POST → consume_turn_sse ─────────────────────────────────

pub(crate) struct ChatTurnSseFetchRequest<'a> {
    pub(crate) client_action_id: Option<uuid::Uuid>,
    pub(crate) chat_action_admitted: &'a mut bool,
    pub(crate) attached_session_cursor: Option<(
        &'a astra_turn_types::SessionCursorV1,
        &'a crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot,
    )>,
    pub server_admission_dispatched: &'a mut bool,
    pub prior_admission_ambiguous: &'a mut bool,
    pub completion_checks: Option<&'a astra_turn_types::CompletionCheckDeclarations>,
    pub tool_surface_config: &'a astra_config::runtime_config::ToolSurfaceConfig,
    pub api: &'a astra_thin_client::ThinClient,
    pub token: &'a str,
    pub auth_owner: Option<crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot>,
    pub offering_id: Option<&'a str>,
    pub model: Option<&'a str>,
    pub cli_context: Option<&'a crate::cli::cli_config::cli_context::CliContext>,
    pub context_window_tokens: u32,
    pub effective_input_budget_tokens: u64,
    pub explain: ExplainMode,
    pub render_md: bool,
    pub term_width: usize,
    pub render_policy: RenderPolicy,
    pub message: &'a str,
    pub parts: &'a [Value],
    pub user_intent: &'a str,
    pub semantic_query_override: Option<&'a str>,
    pub history: &'a [(String, String)],
    pub recent_tools: &'a [String],
    pub project_root: &'a Path,
    pub executor: Arc<ToolExecutor>,
    pub registry: &'a ToolRegistry,
    pub messages: &'a [Value],
    /// Runtime-owned per-turn control context that must reach the current model
    /// call but must stay out of user content and persisted prompt-facing
    /// history.
    pub runtime_required_texts: &'a [String],
    /// Dynamic text from external/session sources. This remains distinct from
    /// runtime-owned typed injections below.
    pub runtime_volatile_texts: &'a [String],
    pub runtime_volatile_injections: &'a [VolatileInjection],
    /// Ephemeral system message prepended to messages for this turn only
    /// (e.g., skill listing). Not stored in conversation history.
    pub ephemeral_prefix: Option<&'a Value>,
    pub current_session_id: Option<&'a str>,
    pub all_schemas: &'a [Value],
    /// Tool names admitted by the headless validator for the current LLM
    /// round. This is overwritten during payload preparation from the final
    /// `edge_tools` actually sent to the model.
    pub valid_tool_names: &'a mut HashSet<String>,
    pub tool_health: &'a astra_turn_core::tool_health::ToolHealthTracker,
    pub restricted_tools: &'a mut HashSet<String>,
    pub step_recorder: &'a mut StepRecorder,
    pub assembly_start: Instant,
    pub telem: PrepareTurnTelemetry<'a>,
    pub perm_manager: &'a mut PermissionManager,
    /// Lines from the previous headless tool round that must be cleared
    /// before the next SSE stream starts rendering.
    pub pre_clear_lines: usize,
    pub is_plan_subtask: bool,
    pub plan_subtask_id: Option<&'a str>,
    /// Optional cancellation token for interrupting SSE streaming.
    pub cancel_token: Option<&'a tokio_util::sync::CancellationToken>,
    /// Plan-only: release the payload-phase stderr line before SSE consumes the body.
    pub plan_assemble_line_release: Option<Arc<AtomicBool>>,
    /// Optional channel for forwarding fine-grained stream events.
    pub stream_event_tx: Option<crate::cli::chat_stream::StreamEventTx>,
    /// Strict machine observation stream for one-shot `stream-json`.
    pub stream_json_emitter:
        Option<std::sync::Arc<crate::cli::stream::stream_json::StreamJsonEmitter>>,
    /// Optional channel for async tool approval requests during plan execution.
    pub approval_request_tx: Option<crate::cli::chat_stream::ApprovalRequestTx>,
    /// Optional channel for native TUI ask_user prompts.
    pub ask_user_request_tx: Option<crate::cli::chat_stream::AskUserRequestTx>,
    /// Skill resolver for intercepting "skill" tool calls.
    pub skill_resolver: Option<std::sync::Arc<dyn astra_runtime::turn::skill_tool::SkillResolver>>,
    pub interaction_mode: TurnInteractionMode,
    pub turn_policy: &'a mut TurnInteractionPolicy,
    pub session_turn: u32,
    /// Optional shared observability hub for reading recent feedback signals
    /// window when publishing SelfModel inputs. Threaded through so the
    /// per-turn ingest can attach `recent_signals` to the session without
    /// needing a global singleton.
    pub observability_hub: Option<&'a Arc<astra_runtime::observability::ObservabilityHub>>,
    pub incremental_state: Option<Arc<astra_turn_core::turn_event_sink::IncrementalTurnState>>,
    pub request_session_execution_lease:
        Option<Arc<crate::cli::session::session_execution_lease::RequestSessionExecutionLease>>,
    pub append_system_prompt: Option<&'a str>,
    pub execution_time_budget: Option<&'a crate::cli::chat_stream::ExecutionTimeBudgetClock>,
}
struct ChatTurnSseFetchUi {
    timing: bool,
    show_prep_line: bool,
    prep_ui_phase: Option<ChatPrepPhaseLabel>,
}

fn chat_turn_sse_fetch_ui(
    render_policy: RenderPolicy,
    plan_assemble_line_release: Option<&Arc<AtomicBool>>,
) -> ChatTurnSseFetchUi {
    let timing = chat_turn_timing_stderr_enabled();
    if timing {
        eprintln!(
            "{}",
            "  [chat-turn timing] starting prepare_chat_turn_payload…".dim()
        );
    }

    // Normal chat: one stderr status line during payload + HTTP (plan mode uses the outer
    // `PlanAssembleLineSpinner` + `plan_assemble_line_release` instead). Disabled with timing
    // stderr lines to avoid `\r` / `eprintln!` fighting.
    let show_prep_line = !render_policy.suppress_text()
        && std::io::stderr().is_terminal()
        && !timing
        && plan_assemble_line_release.is_none();

    let prep_ui_phase = if show_prep_line {
        Some(Arc::new(std::sync::RwLock::new("Starting…".to_string())))
    } else {
        None
    };

    ChatTurnSseFetchUi {
        timing,
        show_prep_line,
        prep_ui_phase,
    }
}

/// Build a Server-loop admission (with optional prep line), POST `/chat/stream`,
/// and return the response plus prep guard.
///
/// The caller must drop [`ChatTurnPrepLineGuard`] when entering SSE consume (`consume_turn_sse`)
/// or on early error after reading the body, so the stderr status line stays through TTFB.
struct ChatTurnPostPayloadRequest<'a> {
    client_action_id: Option<uuid::Uuid>,
    auth_owner: Option<&'a crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot>,
    pub(crate) attached_session_cursor: Option<(
        &'a astra_turn_types::SessionCursorV1,
        &'a crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot,
    )>,
    server_admission_dispatched: &'a mut bool,
    prior_admission_ambiguous: &'a mut bool,
    api: &'a astra_thin_client::ThinClient,
    token: &'a str,
    quiet: bool,
    ui: &'a ChatTurnSseFetchUi,
    stream_event_tx: Option<&'a crate::cli::chat_stream::StreamEventTx>,
    stream_json_emitter:
        Option<&'a std::sync::Arc<crate::cli::stream::stream_json::StreamJsonEmitter>>,
    execution_time_budget_clock: Option<&'a crate::cli::chat_stream::ExecutionTimeBudgetClock>,
    cancel_token: Option<&'a tokio_util::sync::CancellationToken>,
    current_permission_mode: crate::cli::permission_manager::PermissionMode,
    danger_full_access_opt_in: bool,
    prepare: PrepareChatTurnRequest<'a>,
}

#[cfg(test)]
tokio::task_local! {
    pub(crate) static WORKSPACE_HOST_VALIDATION_FOR_TEST: Result<(), astra_tools::workspace_observation::WorkspaceLeaseFailure>;
}

fn validate_workspace_coordination_host()
-> Result<(), astra_tools::workspace_observation::WorkspaceLeaseFailure> {
    #[cfg(test)]
    if let Ok(result) = WORKSPACE_HOST_VALIDATION_FOR_TEST.try_with(|result| *result) {
        return result;
    }
    astra_tools::workspace_observation::validate_workspace_coordination_host()
}

// Use the resolved, locally bound surface, including activatable tools. A
// text-only turn or a surface with only read-only tools needs no writer host.
async fn validate_local_workspace_host_for_tool_surface(
    executor: &ToolExecutor,
) -> Result<(), astra_core::ClassifiedError> {
    if executor
        .current_surface_requires_workspace_coordination()
        .await
    {
        validate_workspace_coordination_host().map_err(|error| {
            use astra_tools::workspace_observation::WorkspaceLeaseFailure;
            match error {
                WorkspaceLeaseFailure::CoordinationHostUnsupported => {
                    astra_core::ClassifiedError::new(
                        astra_core::ErrorKind::ToolUnavailable,
                        error.to_string(),
                    )
                    .with_details_json(
                        serde_json::json!({
                            "code": astra_tools::TOOL_ERROR_KIND_WORKSPACE_HOST_UNSUPPORTED,
                            "retryable": false,
                        })
                        .to_string(),
                    )
                }
                other => astra_core::ClassifiedError::from(other.to_string()),
            }
        })?;
    }
    Ok(())
}

async fn chat_turn_post_payload_after_prepare(
    request: ChatTurnPostPayloadRequest<'_>,
) -> Result<
    (
        astra_thin_client::HttpResponse,
        ChatTurnPrepLineGuard,
        Option<crate::cli::stream::stream_json::StreamJsonExchange>,
    ),
    astra_core::ClassifiedError,
> {
    let ChatTurnPostPayloadRequest {
        client_action_id,
        auth_owner,
        attached_session_cursor,
        server_admission_dispatched,
        prior_admission_ambiguous,
        api,
        token,
        quiet,
        ui,
        stream_event_tx,
        stream_json_emitter,
        execution_time_budget_clock,
        cancel_token,
        current_permission_mode,
        danger_full_access_opt_in,
        prepare,
    } = request;
    let prep_line = ChatTurnPrepLineGuard::maybe_start(ui.show_prep_line, ui.prep_ui_phase.clone());
    let (current_session_id, session_turn) = (prepare.current_session_id, prepare.session_turn);
    let server_message = prepare.message;
    let server_explain = prepare.explain.explain_on || prepare.explain.explain_verbose;
    let budget = || execution_time_budget_clock.map(|clock| clock.remaining());
    let no_tools = prepare.cli_context.is_some_and(|ctx| {
        ctx.disallowed_tools
            .iter()
            .any(|name| name == crate::cli::cli_config::cli_context::NO_TOOLS_POLICY_MARKER)
    });
    let external = prepare.cli_context.and_then(|ctx| ctx.external.as_ref());
    let mut server_payload = if external.is_some_and(|grant| grant.tools.is_none()) {
        Ok(
            json!({"session_id":current_session_id,"message":server_message,"parts":prepare.parts,
            "execution_time_budget":budget()}),
        )
    } else if crate::cli::runner_terminal_auth::is_terminal_token(token) {
        // No workspace probes, local tool catalog, or Edge materialization for model-only turns.
        runner_terminal_admission_payload(
            prepare.offering_id,
            current_session_id,
            server_message,
            prepare.parts,
            prepare.model,
            server_explain,
            budget(),
        )
    } else {
        let edge_executor_id = try_edge_executor_instance_id_classified().await?;
        let executor = Arc::clone(&prepare.executor);
        let mut prepared = prepare_chat_turn_payload(prepare, edge_executor_id).await?;
        attach_root_executor_permission_mode(
            &mut prepared.payload,
            current_permission_mode,
            danger_full_access_opt_in,
        );
        validate_local_workspace_host_for_tool_surface(&executor).await?;
        if let Some(tx) = stream_event_tx {
            let _ = tx.try_send(
                crate::cli::chat_stream::StreamEvent::ContextWindowEstimated(
                    prepared.context_window_estimate,
                ),
            );
        }
        server_loop_admission_payload_with_execution_time_budget(
            prepared.payload,
            server_message,
            server_explain,
            budget(),
        )
    }
    .map_err(str::to_string)?;
    if let Some(grant) = external {
        grant.apply(&mut server_payload)?;
    }
    if no_tools {
        server_payload["allow_tools"] = json!([]);
        server_payload["enabled_tools"] = json!([]);
        server_payload["allow_skills"] = json!([]);
        server_payload["allow_skill_sources"] = json!([]);
    }
    if let Some(action_id) = client_action_id {
        server_payload["client_action_id"] = json!(action_id);
    }
    if let Some((cursor, _)) = attached_session_cursor {
        server_payload["attached_session_cursor"] =
            serde_json::to_value(cursor).map_err(|error| error.to_string())?;
    }

    touch_prep_ui_phase(&ui.prep_ui_phase, "Sending…");
    // `exchange_started` is the logical Server-loop request boundary. The
    // thin client may perform internal 429 transport retries, which are not
    // exposed as separate exchanges. If the request fails or returns a
    // non-success status, this observer is dropped without an
    // `exchange_finished`; only a protocol `[DONE]` can close it.
    let stream_json_exchange = match stream_json_emitter {
        Some(emitter) => Some(emitter.start_exchange(current_session_id, session_turn, 0)?),
        None => None,
    };
    let http_mark = Instant::now();
    let admission = api.post_developer_loop_retry_429_with_payload(
        token,
        CHAT_TURN_POST_MAX_RETRIES,
        quiet,
        prior_admission_ambiguous,
        || {
            // The thin client invokes this after asynchronous credential
            // preparation, immediately before sending. Retain an already-issued
            // response for recovery, but never start a new attempt after Stop.
            if cancel_token.is_some_and(|token| token.is_cancelled()) {
                return Err(astra_thin_client::ThinClientError::InvalidInput(
                    "turn cancelled before Server admission dispatch".into(),
                ));
            }
            if auth_owner.is_some_and(|owner| !owner.is_current())
                || attached_session_cursor.is_some_and(|(_, owner)| !owner.is_current())
                || client_action_id.is_some() && auth_owner.is_none()
            {
                return Err(astra_thin_client::ThinClientError::InvalidInput(
                    "Account or session attachment changed before dispatch; message was not sent"
                        .into(),
                ));
            }
            let mut payload = server_payload.clone();
            if let Some(clock) = execution_time_budget_clock {
                let remaining_seconds = clock.remaining().remaining_seconds;
                if tokio::time::Instant::now() >= clock.admission_deadline()
                    || remaining_seconds == 0
                {
                    return Err(astra_thin_client::ThinClientError::AdmissionDeadlineExpired);
                }
                payload["execution_time_budget"]["remaining_seconds"] =
                    serde_json::Value::from(remaining_seconds);
            }
            // From here a transport error is ambiguous. A later cancelled
            // retry must not turn that original attempt back into "not sent".
            *server_admission_dispatched = true;
            Ok(payload)
        },
    );
    let resp = if let Some(clock) = execution_time_budget_clock {
        tokio::time::timeout_at(clock.admission_deadline(), admission)
            .await
            .map_err(|_| {
                astra_core::ClassifiedError::new(
                    astra_core::ErrorKind::BudgetExhausted,
                    "execution time budget expired during Server admission",
                )
                .to_string()
            })?
    } else {
        admission.await
    }
    .map_err(|e| match e {
        astra_thin_client::ThinClientError::AdmissionDeadlineExpired => {
            astra_core::ClassifiedError::new(
                astra_core::ErrorKind::BudgetExhausted,
                "execution time budget expired before Server admission",
            )
            .to_string()
        }
        other => other.to_string(),
    })?;
    if ui.timing {
        eprintln!(
            "{}",
            format!(
                "  [chat-turn timing] http_post_until_response_object: {}ms",
                http_mark.elapsed().as_millis()
            )
            .dim()
        );
    }
    Ok((resp, prep_line, stream_json_exchange))
}

pub(crate) async fn fetch_chat_turn_sse(
    ctx: ChatTurnSseFetchRequest<'_>,
) -> Result<TurnResult, astra_core::ClassifiedError> {
    let ChatTurnSseFetchRequest {
        client_action_id,
        chat_action_admitted,
        attached_session_cursor,
        server_admission_dispatched,
        prior_admission_ambiguous,
        completion_checks,
        tool_surface_config,
        api,
        token,
        auth_owner,
        offering_id,
        model,
        cli_context,
        context_window_tokens,
        effective_input_budget_tokens,
        explain,
        render_md,
        term_width,
        render_policy,
        message,
        parts,
        user_intent,
        history,
        recent_tools,
        project_root,
        executor,
        registry,
        messages,
        runtime_required_texts,
        runtime_volatile_texts,
        runtime_volatile_injections,
        ephemeral_prefix,
        current_session_id,
        all_schemas,
        valid_tool_names,
        tool_health,
        restricted_tools,
        step_recorder,
        assembly_start,
        telem,
        perm_manager,
        pre_clear_lines,
        is_plan_subtask,
        plan_subtask_id,
        cancel_token,
        plan_assemble_line_release,
        stream_event_tx,
        stream_json_emitter,
        approval_request_tx,
        ask_user_request_tx,
        skill_resolver,
        interaction_mode,
        turn_policy,
        session_turn,
        observability_hub,
        incremental_state,
        request_session_execution_lease,
        append_system_prompt,
        execution_time_budget,
        semantic_query_override,
        ..
    } = ctx;

    let ui = chat_turn_sse_fetch_ui(render_policy, plan_assemble_line_release.as_ref());

    *chat_action_admitted = false;
    let ambiguous_before_post = *prior_admission_ambiguous;
    let (resp, prep_line, stream_json_exchange) =
        chat_turn_post_payload_after_prepare(ChatTurnPostPayloadRequest {
            client_action_id,
            auth_owner: auth_owner.as_ref(),
            attached_session_cursor,
            server_admission_dispatched,
            prior_admission_ambiguous,
            api,
            token,
            quiet: render_policy.is_silent(),
            ui: &ui,
            stream_event_tx: stream_event_tx.as_ref(),
            stream_json_emitter: stream_json_emitter.as_ref(),
            execution_time_budget_clock: execution_time_budget,
            cancel_token,
            current_permission_mode: perm_manager.mode(),
            danger_full_access_opt_in: perm_manager.danger_full_access_opt_in(),
            prepare: PrepareChatTurnRequest {
                completion_checks,
                tool_surface_config,
                messages,
                runtime_required_texts,
                runtime_volatile_texts,
                runtime_volatile_injections,
                ephemeral_prefix,
                current_session_id,
                offering_id,
                model,
                cli_context,
                context_window_tokens,
                effective_input_budget_tokens,
                explain: AgenticChatExplainFlags::from_explain_ui_mode(match explain {
                    ExplainMode::Off => AgenticExplainUiMode::Off,
                    ExplainMode::On => AgenticExplainUiMode::On,
                    ExplainMode::Verbose => AgenticExplainUiMode::Verbose,
                }),
                project_root,
                message,
                parts,
                user_intent,
                semantic_query_override,
                history,
                recent_tools,
                executor: Arc::clone(&executor),
                registry,
                all_schemas,
                valid_tool_names,
                tool_health,
                restricted_tools,
                step_recorder,
                assembly_start,
                telem,
                is_plan_subtask,
                plan_subtask_id,
                timing_phases: ui.timing,
                prep_ui_phase: ui.prep_ui_phase.clone(),
                interaction_mode,
                turn_policy,
                session_turn,
                denial_pressure: perm_manager.denial_pressure(),
                recent_rejections: perm_manager.recent_rejections(),
                observability_hub,
                append_system_prompt,
                plan_mode_active: perm_manager.mode()
                    == crate::cli::permission_manager::PermissionMode::Plan,
            },
        })
        .await?;

    let status = resp.status();
    if !status.is_success() {
        drop(prep_line);
        let body = resp.text().await.map_err(|e| e.to_string())?;
        // Upload limits can reject a request before the SSE handler runs.
        // Only explicit Server evidence settles this POST, never an HTTP status.
        if let Ok(astra_core::ErrorResponse {
            detail,
            error_code,
            metadata: Some(mut metadata),
            ..
        }) = serde_json::from_str(&body)
            && metadata["attempt_admission_state"] == "rejected"
        {
            *prior_admission_ambiguous = ambiguous_before_post;
            if let Some(code) = error_code {
                metadata["code"] = Value::String(code);
            }
            let error = astra_core::ClassifiedError::from(chat_turn_http_error_with_compact_body(
                status.as_u16(),
                &detail,
                str::to_owned,
            ));
            return Err(error.with_details_json(metadata.to_string()));
        }
        return Err(chat_turn_http_error_with_compact_body(
            status.as_u16(),
            body.as_str(),
            compact_or_raw,
        )
        .into());
    }

    *chat_action_admitted = client_action_id.is_some_and(|action_id| {
        resp.headers()
            .get(astra_server_types::CHAT_ACTION_HEADER)
            .and_then(|header| header.to_str().ok())
            == Some(action_id.to_string().as_str())
    });
    if *chat_action_admitted && let Some(tx) = stream_event_tx.as_ref() {
        let _ = tx.try_send(crate::cli::chat_stream::StreamEvent::ChatActionAdmitted);
    }

    // Paired with `Acquire` load in `PlanAssembleLineSpinner`: publish "HTTP response ready"
    // so the spinner thread always sees POST completion before SSE consumes the body (UI only).
    if let Some(flag) = plan_assemble_line_release.as_ref() {
        flag.store(true, Ordering::Release);
    }

    let edge_ctx = EdgeSseContext {
        api,
        token,
        // Retain the stream observer and session lease with no callback target.
        executor_id: if cli_context
            .and_then(|ctx| ctx.external.as_ref())
            .is_some_and(|grant| grant.tools.is_none())
            || crate::cli::runner_terminal_auth::is_terminal_token(token)
        {
            ""
        } else {
            try_edge_executor_instance_id_classified().await?
        },
        executor,
        render_policy,
        perm_manager: Some(perm_manager),
        cancel_token,
        stream_event_tx,
        stream_event_sink: None,
        approval_request_tx,
        ask_user_request_tx,
        skill_resolver,
        compensate_non_file_on_failure: is_plan_subtask,
        incremental_state: incremental_state.clone(),
        request_session_execution_lease,
    };

    let sse_mark = Instant::now();
    let turn = consume_turn_sse(
        prep_line,
        resp,
        *chat_action_admitted,
        render_md,
        term_width,
        render_policy,
        explain != crate::ExplainMode::Off,
        Some(edge_ctx),
        pre_clear_lines,
        auth_owner,
        cancel_token,
        stream_json_exchange,
    )
    .await;
    // Headers alone cannot identify a durable Run. Settle dispatch evidence
    // only from the canonical stream identity or an explicit rejection proof.
    if turn
        .core
        .run_id
        .as_deref()
        .is_some_and(|id| !id.trim().is_empty())
    {
        *prior_admission_ambiguous = false;
    } else if super::server_admission_host::is_pre_admission_rejection(
        turn.core.error_metadata.as_ref(),
        turn.core.run_id.as_deref(),
    ) {
        *prior_admission_ambiguous = ambiguous_before_post;
    }
    if ui.timing {
        eprintln!(
            "{}",
            format!(
                "  [chat-turn timing] sse_consume_total: {}ms  ttft_ms: {:?}",
                sse_mark.elapsed().as_millis(),
                turn.ttft_ms
            )
            .dim()
        );
    }

    Ok(turn)
}

// ─── Tests ───────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::{
        PrepareChatTurnRequest, PrepareTurnTelemetry, append_deferred_tool_invocation_carrier,
        attach_typed_edge_skill_catalog, build_retained_history_turns, chat_turn_budget_pressure,
        inject_runtime_turn_overrides, msg_content, retained_history_messages,
        runtime_filter_turn_schemas_and_report,
        server_loop_admission_payload_with_execution_time_budget,
        surface_report_from_visible_schemas,
    };
    use astra_runtime::turn::agentic_loop::host::{
        ASK_USER_TOOL_NAME, TurnInteractionMode, VolatileInjection,
    };
    use astra_turn_core::chat_history_openai::merge_skill_names_track;
    use astra_turn_core::chat_turn_edge_profile::{
        EDGE_PROFILE_KEY_ALWAYS_LOAD_TOOL_NAMES, EDGE_PROFILE_KEY_DEFERRED_TOOL_NAMES,
        EDGE_PROFILE_KEY_DEFERRED_TOOL_SCHEMAS, EDGE_PROFILE_KEY_RUNTIME_REQUIRED_TEXTS,
        EDGE_PROFILE_KEY_RUNTIME_VOLATILE_INJECTIONS, EDGE_PROFILE_KEY_RUNTIME_VOLATILE_TEXTS,
    };

    async fn prepare_chat_turn_payload(
        ctx: PrepareChatTurnRequest<'_>,
    ) -> super::PreparedChatTurnPayload {
        super::prepare_chat_turn_payload(ctx, "edge-fixture")
            .await
            .unwrap()
    }

    #[test]
    fn no_tools_policy_omits_the_deferred_invocation_carrier() {
        let mut schemas = Vec::new();
        let restricted = std::collections::HashSet::from([String::from(
            crate::cli::cli_config::cli_context::NO_TOOLS_POLICY_MARKER,
        )]);

        append_deferred_tool_invocation_carrier(&mut schemas, true, &restricted);

        assert!(schemas.is_empty());
    }

    #[tokio::test]
    async fn host_preflight_uses_only_the_resolved_writer_surface() {
        use super::{
            WORKSPACE_HOST_VALIDATION_FOR_TEST, validate_local_workspace_host_for_tool_surface,
        };
        use astra_tools::workspace_observation::WorkspaceLeaseFailure;
        use std::collections::HashSet;
        let root = tempfile::tempdir().unwrap();
        let executor = crate::edge_tools::ToolExecutor::new(root.path());
        // Test executors install the full default tool surface. Model an
        // explicitly resolved no-tool turn before checking its host needs.
        executor.set_current_tool_surface(&[], HashSet::new());
        let schema = |name| json!({"type": "function", "function": {"name": name}});
        WORKSPACE_HOST_VALIDATION_FOR_TEST
            .scope(
                Err(WorkspaceLeaseFailure::CoordinationHostUnsupported),
                async {
                    assert!(
                        validate_local_workspace_host_for_tool_surface(&executor)
                            .await
                            .is_ok()
                    );
                    executor.set_current_visible_tool_schemas(&[schema("read_file")]);
                    assert!(
                        validate_local_workspace_host_for_tool_surface(&executor)
                            .await
                            .is_ok()
                    );
                    executor.set_current_visible_tool_schemas(&[schema("write_file")]);
                    assert!(
                        validate_local_workspace_host_for_tool_surface(&executor)
                            .await
                            .is_err()
                    );
                    executor.set_current_visible_tool_schemas(&[schema("lsp")]);
                    assert!(
                        validate_local_workspace_host_for_tool_surface(&executor)
                            .await
                            .is_err()
                    );
                    executor.set_current_visible_tool_schemas(&[]);
                    executor
                        .set_current_activatable_tool_names(HashSet::from(["bash".to_string()]));
                    assert!(
                        validate_local_workspace_host_for_tool_surface(&executor)
                            .await
                            .is_err()
                    );
                },
            )
            .await;
        WORKSPACE_HOST_VALIDATION_FOR_TEST
            .scope(Ok(()), async {
                assert!(
                    validate_local_workspace_host_for_tool_surface(&executor)
                        .await
                        .is_ok()
                );
            })
            .await;
    }

    #[test]
    fn typed_edge_skill_catalog_crosses_without_raw_listing_content() {
        let listing = json!({
            "role": "system",
            "content": "raw listing must stay client-local",
            "edge_skills": [{
                "name": "project-review",
                "description": "Review project changes",
                "aliases": ["review"]
            }]
        });
        let mut payload = json!({"edge_profile": {}});

        attach_typed_edge_skill_catalog(&mut payload, Some(&listing));

        assert_eq!(payload["edge_skills"][0]["name"], "project-review");
        assert!(
            payload.to_string().contains("project-review")
                && !payload
                    .to_string()
                    .contains("raw listing must stay client-local")
        );
    }

    #[test]
    fn server_loop_admission_excludes_client_owned_conversation_authority() {
        let prepared = json!({
            "conversation_authority": {"execution_grant": "client-owned-capability"},
            "completion_checks": {
                "stop": [{"label": "root", "command": "make check", "working_dir": null,
                    "depends_on": [], "timeout_secs": null, "authoritative": true}],
                "task_completed": [{"label": "child", "command": "make test", "working_dir": null,
                    "depends_on": [], "timeout_secs": null, "authoritative": true}]
            },
            "messages": [{"role": "user", "content": "stale client history"}],
            "tool_results": [{"request_id": "call-1", "output": "already applied"}],
            "session_turn": 9,
            "turn_chain_id": "client-chain",
            "user_query_event_id": "client-event",
            "root_turn_journal_owned": true,
            "session_id": "session-1",
            "agent_id": "astra-cli",
            "user_intent": "implement the change",
            "parts": [{"type": "image_url", "image_url": {"url": "data:image/png;base64,AQID"}}],
            "model_selection": {"offering_id": "deepseek-flash"},
            "interaction_mode": "interactive",
            "edge_executor_id": "edge-1",
            "capabilities": ["bash"],
            "enabled_tools": ["web_fetch"],
            "edge_tools": [{"type": "function", "function": {"name": "bash"}}],
            "edge_profile": {"cwd": "/workspace", "git_branch": "review"},
            "edge_skills": [{
                "name": "review-workspace",
                "description": "Review the current workspace",
                "aliases": ["review"]
            }],
            "thinking": {"type": "enabled", "budget_tokens": 1024},
        });

        let admitted = server_loop_admission_payload_with_execution_time_budget(
            prepared.clone(),
            "current request",
            true,
            None,
        )
        .expect("Server loop admission");
        assert_eq!(admitted["message"], "current request");
        assert_eq!(admitted["parts"], prepared["parts"]);
        assert_eq!(admitted["completion_checks"], prepared["completion_checks"]);
        assert_eq!(
            admitted["context"]["edge_tools"][0]["function"]["name"],
            "bash"
        );
        assert_eq!(admitted["context"]["edge_profile"]["cwd"], "/workspace");
        assert_eq!(
            admitted["context"]["edge_profile"]["git_branch"],
            prepared["edge_profile"]["git_branch"]
        );
        assert_eq!(
            admitted["context"]["edge_skills"][0]["name"],
            "review-workspace"
        );
        assert_eq!(admitted["workspace_binding"]["kind"], "edge_workspace");
        assert_eq!(admitted["workspace_binding"]["root"], "/workspace");
        assert_eq!(admitted["workspace_binding"]["authority"], "read_write");
        assert_eq!(admitted["executor_binding"]["kind"], "edge_agent");
        assert_eq!(admitted["executor_binding"]["executor_id"], "edge-1");
        assert_eq!(admitted["executor_binding"]["transport"], "edge_ledger");
        assert_eq!(admitted["executor_binding"]["status"], "online");
        assert_eq!(admitted["enabled_tools"], json!(["web_fetch"]));
        assert_eq!(admitted["explain"], true);
        assert_eq!(admitted["execution_policy"]["turn_intent"], "auto");
        assert_eq!(admitted["execution_policy"]["skill_auto_route"], "disabled");
        assert!(
            admitted.get("execution_time_budget").is_none(),
            "an absent wall budget must not fabricate execution authority"
        );
        for forbidden in [
            "messages",
            "tool_results",
            "session_turn",
            "turn_chain_id",
            "user_query_event_id",
            "root_turn_journal_owned",
            "conversation_authority",
        ] {
            assert!(
                admitted.get(forbidden).is_none(),
                "{forbidden} must remain Server-owned"
            );
        }
    }

    #[test]
    fn server_loop_admission_carries_typed_time_budget_outside_prompt_context() {
        let prepared = json!({
            "model_selection": {"offering_id": "generic-offering"},
            "requested_model_policy": {
                "mode": "fixed",
                "selector": {"kind": "offering_id", "offering_id": "selected-offering"}
            },
            "edge_executor_id": "edge-1",
            "capabilities": [],
            "edge_profile": {
                "cwd": "/workspace",
                "system_prompt_override": "stable operator context"
            },
            "runtime_system_prompt": "stable runtime prompt"
        });

        let admitted = server_loop_admission_payload_with_execution_time_budget(
            prepared.clone(),
            "request",
            false,
            Some(astra_services::runs::ExecutionTimeBudget {
                remaining_seconds: 37,
            }),
        )
        .expect("typed time budget admission");

        assert_eq!(admitted["execution_time_budget"]["remaining_seconds"], 37);
        assert_eq!(
            admitted["requested_model_policy"]["selector"]["offering_id"],
            "selected-offering"
        );
        assert!(admitted["context"].get("requested_model_policy").is_none());
        assert_eq!(admitted["runtime_system_prompt"], "stable runtime prompt");
        assert!(
            admitted["context"]["edge_profile"]
                .get("execution_time_budget")
                .is_none(),
            "dynamic time must not enter the cache-stable edge profile"
        );
    }

    #[test]
    fn server_loop_admission_carries_typed_delegated_model_handoff() {
        let source = astra_turn_types::DelegationUserRequirementSource {
            user_id: "user-1".into(),
            session_id: "session-1".into(),
            session_turn: 3,
            applied_intent_id: None,
            command_intent_id: Some("6bca9f9c-6d18-4579-bce1-2b45f573a098".into()),
            user_intent_digest: "sha256:task".into(),
        };
        let handoff = serde_json::to_value(
            astra_turn_types::DelegationIntentRequirements::Unconstrained { source },
        )
        .expect("typed handoff serializes");
        let mut context = serde_json::Map::new();
        context.insert(
            astra_turn_types::DELEGATED_MODEL_REQUIREMENTS_CONTEXT_KEY.to_string(),
            handoff,
        );
        let prepared = json!({
            "model_selection": {"offering_id": "child-offering"},
            "edge_executor_id": "edge-1",
            "capabilities": [],
            "edge_profile": {"cwd": "/workspace"},
            "context": context
        });

        let admitted = server_loop_admission_payload_with_execution_time_budget(
            prepared.clone(),
            "child request",
            false,
            None,
        )
        .expect("Server loop admission");
        assert_eq!(
            admitted["context"][astra_turn_types::DELEGATED_MODEL_REQUIREMENTS_CONTEXT_KEY]["state"],
            "unconstrained"
        );
        assert_eq!(
            admitted["context"][astra_turn_types::DELEGATED_MODEL_REQUIREMENTS_CONTEXT_KEY]["source"]
                ["session_id"],
            "session-1"
        );
    }

    #[test]
    fn runner_terminal_requires_a_model_selection() {
        assert!(
            super::runner_terminal_admission_payload(None, None, "hi", &[], None, false, None)
                .is_err()
        );
    }

    #[test]
    fn runner_terminal_preserves_default_and_disabled_thinking_for_the_same_offering() {
        for (model, expected) in [
            ("model-a", super::ThinkingConfig::ModelDefault),
            ("model-a(thinking:off)", super::ThinkingConfig::Off),
        ] {
            let request = super::runner_terminal_admission_payload(
                Some("offer-a"),
                None,
                "hi",
                &[],
                Some(model),
                false,
                None,
            )
            .unwrap();
            assert_eq!(request["model_selection"]["offering_id"], "offer-a");
            assert_eq!(
                super::ThinkingConfig::from_payload_value(&request["context"]["thinking"]).unwrap(),
                expected
            );
        }
    }

    #[test]
    fn server_loop_admission_fails_closed_without_execution_binding() {
        let error = server_loop_admission_payload_with_execution_time_budget(
            json!({
                "model_selection": {"offering_id": "deepseek-flash"},
                "capabilities": []
            }),
            "request",
            false,
            None,
        )
        .expect_err("missing edge executor must fail before transport");
        assert_eq!(
            error,
            "client admission facts have no executable edge identity"
        );
    }

    #[test]
    fn server_loop_admission_rejects_identity_without_workspace() {
        let error = server_loop_admission_payload_with_execution_time_budget(
            json!({
                "model_selection": {"offering_id": "deepseek-flash"},
                "edge_executor_id": "edge-1",
                "capabilities": [],
                "edge_profile": {}
            }),
            "request",
            false,
            None,
        )
        .expect_err("an executor identity without an executable workspace must fail closed");

        assert_eq!(error, "client admission facts have no edge workspace root");
    }

    #[test]
    fn server_loop_admission_never_widens_invalid_workspace_authority() {
        let error = server_loop_admission_payload_with_execution_time_budget(
            json!({
                "model_selection": {"offering_id": "deepseek-flash"},
                "edge_executor_id": "edge-1",
                "capabilities": [],
                "edge_profile": {"cwd": "/workspace", "authority": "owner"}
            }),
            "request",
            false,
            None,
        )
        .expect_err("unknown authority must not silently become read-write");

        assert_eq!(
            error,
            "client admission facts have invalid workspace authority"
        );
    }
    use serde_json::{Value, json};

    #[test]
    fn model_selector_parse_preserves_absence_and_explicit_effort() {
        use astra_turn_core::thinking_config::ThinkingConfig;

        let (_, plain) =
            astra_turn_core::thinking_config::resolve_model_thinking_request("model-a");
        assert_eq!(plain, ThinkingConfig::ModelDefault);
        let selector = "model-a(thinking:high)";
        let (_, effort) =
            astra_turn_core::thinking_config::resolve_model_thinking_request(selector);
        assert_eq!(
            effort,
            ThinkingConfig::Adaptive {
                effort: astra_turn_core::thinking_config::ThinkingEffort::High,
            }
        );
    }

    fn schema(name: &str) -> serde_json::Value {
        json!({
            "type": "function",
            "function": {
                "name": name,
                "description": format!("{name} tool"),
                "parameters": { "type": "object", "properties": {} }
            }
        })
    }

    fn schema_with_description(name: &str, description: &str) -> serde_json::Value {
        json!({
            "type": "function",
            "function": {
                "name": name,
                "description": description,
                "parameters": { "type": "object", "properties": {} }
            }
        })
    }

    async fn prepare_payload_for_runtime_lane_test(
        runtime_required_texts: &[String],
        runtime_volatile_texts: &[String],
    ) -> Value {
        prepare_payload_with_messages_for_runtime_lane_test(
            vec![json!({"role": "user", "content": "continue"})],
            runtime_required_texts,
            runtime_volatile_texts,
            "continue",
            None,
        )
        .await
    }

    async fn prepare_payload_with_messages_for_runtime_lane_test(
        messages: Vec<Value>,
        runtime_required_texts: &[String],
        runtime_volatile_texts: &[String],
        message: &str,
        semantic_query_override: Option<&str>,
    ) -> Value {
        prepare_payload_with_reasoning_for_test(
            messages,
            runtime_required_texts,
            runtime_volatile_texts,
            message,
            semantic_query_override,
            None,
        )
        .await
        .0
    }

    async fn prepare_payload_with_reasoning_for_test(
        messages: Vec<Value>,
        runtime_required_texts: &[String],
        runtime_volatile_texts: &[String],
        message: &str,
        semantic_query_override: Option<&str>,
        reasoning: Option<(
            &str,
            &str,
            Option<&crate::cli::cli_config::cli_context::CliContext>,
        )>,
    ) -> (
        Value,
        Option<astra_turn_core::orchestration_spawn_tool::ParentModelReasoning>,
    ) {
        use crate::edge_tools::ToolExecutor;
        use astra_pipeline::step_recorder::StepRecorder;
        use astra_runtime::{
            tool_registry::ToolRegistry,
            turn::chat_turn_explain_wire::{AgenticChatExplainFlags, AgenticExplainUiMode},
        };
        use astra_turn_core::{
            interaction_types::TurnInteractionPolicy, tool_health::ToolHealthTracker,
        };
        use std::{collections::HashSet, sync::Arc, time::Instant};

        let temp_dir = tempfile::tempdir().unwrap();
        let all_schemas: Vec<Value> = Vec::new();
        let registry = ToolRegistry::new(all_schemas.clone()).with_schema_budget(100);
        let executor = Arc::new(ToolExecutor::new(temp_dir.path()));
        let history: Vec<(String, String)> = Vec::new();
        let recent_tools: Vec<String> = Vec::new();
        let mut restricted_tools = HashSet::new();
        let mut valid_tool_names = HashSet::new();
        let mut step_recorder = StepRecorder::new("test-user", "session-1", "task-1");
        let tool_health = ToolHealthTracker::default();
        let mut turn_policy = TurnInteractionPolicy::default();
        let mut first_selection_report = None;
        let mut first_budget_pressure = 0.0;
        let mut first_context_assembly_ms = None;
        let mut all_selected_skills = Vec::new();

        let prepared = prepare_chat_turn_payload(PrepareChatTurnRequest {
            completion_checks: None,
            cli_context: reasoning.and_then(|(_, _, context)| context),
            tool_surface_config: &Default::default(),
            messages: &messages,
            runtime_required_texts,
            runtime_volatile_texts,
            runtime_volatile_injections: &[],
            ephemeral_prefix: None,
            current_session_id: Some("session-1"),
            offering_id: reasoning.map(|(offering, _, _)| offering),
            model: reasoning.map(|(_, model, _)| model),
            context_window_tokens: 200_000,
            effective_input_budget_tokens: 200_000,
            explain: AgenticChatExplainFlags::from_explain_ui_mode(AgenticExplainUiMode::Off),
            project_root: temp_dir.path(),
            message,
            parts: &[],
            user_intent: semantic_query_override.unwrap_or(message),
            semantic_query_override,
            history: &history,
            recent_tools: &recent_tools,
            executor: executor.clone(),
            registry: &registry,
            all_schemas: &all_schemas,
            valid_tool_names: &mut valid_tool_names,
            tool_health: &tool_health,
            restricted_tools: &mut restricted_tools,
            step_recorder: &mut step_recorder,
            assembly_start: Instant::now(),
            telem: PrepareTurnTelemetry {
                first_selection_report: &mut first_selection_report,
                first_budget_pressure: &mut first_budget_pressure,
                first_context_assembly_ms: &mut first_context_assembly_ms,
                all_selected_skills: &mut all_selected_skills,
                trace_collector: None,
            },
            is_plan_subtask: false,
            plan_subtask_id: None,
            timing_phases: false,
            prep_ui_phase: None,
            interaction_mode: TurnInteractionMode::NonInteractive,
            turn_policy: &mut turn_policy,
            session_turn: 1,
            denial_pressure: (0, 0),
            recent_rejections: Vec::new(),
            observability_hub: None,
            append_system_prompt: None,
            plan_mode_active: false,
        })
        .await;
        (prepared.payload, executor.parent_model_reasoning_snapshot())
    }

    #[tokio::test]
    async fn prepare_chat_turn_payload_publishes_effective_parent_reasoning() {
        use astra_turn_core::thinking_config::{ThinkingConfig, ThinkingEffort};
        let (payload, parent) = prepare_payload_with_reasoning_for_test(
            vec![json!({"role":"user", "content":"Explain this."})],
            &[],
            &[],
            "Explain this.",
            None,
            Some(("offer-parent", "model-a(thinking:high)", None)),
        )
        .await;
        let parent = parent.unwrap();
        assert_eq!(parent.selection.offering_id, "offer-parent");
        assert_eq!(
            parent.thinking,
            ThinkingConfig::Adaptive {
                effort: ThinkingEffort::High
            }
        );
        assert_eq!(
            payload["thinking"],
            serde_json::to_value(parent.thinking).unwrap()
        );

        let (_, parent) = prepare_payload_with_reasoning_for_test(
            vec![json!({"role":"user", "content":"Explain this."})],
            &[],
            &[],
            "Explain this.",
            None,
            None,
        )
        .await;
        assert!(
            parent.is_none(),
            "no Offering means no trusted inheritance identity"
        );

        // Exercise the actual preparation + Server projection, not a manually
        // assembled policy JSON. The same resolved model can be a default or
        // an explicit choice, including explicitly disabled thinking.
        for (explicit, expected_thinking) in [
            (
                None,
                ThinkingConfig::Adaptive {
                    effort: ThinkingEffort::High,
                },
            ),
            (
                Some("model-a(thinking:high)"),
                ThinkingConfig::Adaptive {
                    effort: ThinkingEffort::High,
                },
            ),
            (Some("model-a(thinking:off)"), ThinkingConfig::Off),
        ] {
            let mut context = crate::cli::cli_config::cli_context::CliContext::default();
            context.select_model(explicit);
            let (payload, _) = prepare_payload_with_reasoning_for_test(
                vec![json!({"role":"user", "content":"Explain this."})],
                &[],
                &[],
                "Explain this.",
                None,
                Some((
                    "offer-parent",
                    explicit.unwrap_or("model-a(thinking:high)"),
                    Some(&context),
                )),
            )
            .await;
            let admitted = server_loop_admission_payload_with_execution_time_budget(
                payload.clone(),
                "Explain this.",
                false,
                None,
            )
            .unwrap();
            assert_eq!(admitted["model_selection"]["offering_id"], "offer-parent");
            assert_eq!(
                admitted["requested_model_policy"],
                if explicit.is_some() {
                    json!({"mode":"fixed", "selector":{"kind":"offering_id", "offering_id":"offer-parent"}})
                } else {
                    json!({"mode":"inherit"})
                }
            );
            assert_eq!(
                admitted["context"]["thinking"],
                expected_thinking.to_payload_value()
            );
        }
    }

    #[tokio::test]
    async fn prepare_chat_turn_payload_routes_runtime_context_through_edge_profile_lanes() {
        let required = vec!["Resume the interrupted turn before answering.".to_string()];
        let volatile = vec!["Background task completed.".to_string()];

        let payload = prepare_payload_for_runtime_lane_test(&required, &volatile).await;

        assert_eq!(
            payload["edge_profile"][EDGE_PROFILE_KEY_RUNTIME_REQUIRED_TEXTS],
            json!(required)
        );
        assert_eq!(
            payload["edge_profile"][EDGE_PROFILE_KEY_RUNTIME_VOLATILE_TEXTS],
            json!(volatile)
        );
        assert!(
            payload["edge_profile"]
                .get(
                    astra_turn_core::chat_turn_edge_profile::EDGE_PROFILE_KEY_RUNTIME_RECONCILIATION_TURN
                )
                .is_none(),
            "ordinary user turns with runtime context must remain user turns"
        );
        assert!(payload.get("messages").is_none());
    }

    #[tokio::test]
    async fn workspace_notice_tracks_worktree_entry_and_exit() {
        use super::active_workspace_notice;
        let temp = tempfile::tempdir().unwrap();
        let repo = temp.path().join("repo");
        std::fs::create_dir(&repo).unwrap();
        for args in [
            vec!["init"],
            vec!["config", "user.name", "Test"],
            vec!["config", "user.email", "test@example.com"],
            vec!["commit", "--allow-empty", "-m", "initial"],
        ] {
            assert!(
                std::process::Command::new("git")
                    .args(args)
                    .current_dir(&repo)
                    .output()
                    .unwrap()
                    .status
                    .success()
            );
        }
        let executor = crate::edge_tools::ToolExecutor::new(&repo);
        assert!(active_workspace_notice(&executor, &repo).is_none());
        let entered = executor
            .execute_with_metadata(
                "worktree",
                &json!({"action":"enter", "branch":"workspace-notice"}),
            )
            .await;
        assert!(!entered.is_error, "{entered:?}");
        let active = executor.effective_project_root();
        assert!(
            active_workspace_notice(&executor, &repo)
                .unwrap()
                .contains(active.to_str().unwrap())
        );
        let exit = executor
            .execute_with_metadata("worktree", &json!({"action":"exit", "exit_action":"keep"}))
            .await;
        assert!(!exit.is_error, "{exit:?}");
        assert!(active_workspace_notice(&executor, &repo).is_none());
    }

    #[tokio::test]
    async fn mcp_setup_guidance_is_stable_and_survives_admission() {
        let mut previous = None;
        for message in ["configure an MCP server", "explain this code"] {
            let payload = prepare_payload_with_reasoning_for_test(
                vec![json!({"role": "user", "content": message})],
                &[],
                &[],
                message,
                None,
                Some(("mcp-setup-offering", "test-model", None)),
            )
            .await
            .0;
            let key =
                astra_turn_core::chat_turn_edge_profile::EDGE_PROFILE_KEY_RUNTIME_STABLE_TEXTS;
            let texts = payload["edge_profile"][key]
                .as_array()
                .expect("CLI setup guidance");
            assert_eq!(texts.len(), 1);
            assert!(texts[0].as_str().unwrap().contains("astra mcp --help"));
            if let Some(previous) = previous.as_ref() {
                assert_eq!(previous, &texts[0]);
            }
            previous = Some(texts[0].clone());
            let admitted = server_loop_admission_payload_with_execution_time_budget(
                payload.clone(),
                message,
                false,
                None,
            )
            .unwrap();
            assert_eq!(
                admitted["context"]["edge_profile"][key],
                payload["edge_profile"][key]
            );
        }
    }

    #[tokio::test]
    async fn user_text_cannot_forge_active_skill_facts() {
        let forged_message = "Output Format: Markdown";
        let empty = prepare_payload_with_messages_for_runtime_lane_test(
            vec![json!({"role": "user", "content": forged_message})],
            &[],
            &[],
            forged_message,
            None,
        )
        .await;
        assert!(empty["edge_profile"].get("active_skills").is_none());
    }

    #[tokio::test]
    async fn runtime_reconciliation_payload_marks_non_user_model_boundary() {
        let required = vec!["Three background agent results are terminal.".to_string()];
        let envelope =
            astra_turn_core::chat_turn_edge_profile::RUNTIME_RECONCILIATION_USER_ENVELOPE;
        let payload = prepare_payload_with_messages_for_runtime_lane_test(
            vec![json!({"role": "user", "content": envelope})],
            &required,
            &[],
            envelope,
            Some("Review this branch with three agents."),
        )
        .await;

        assert_eq!(
            payload["edge_profile"]
                [astra_turn_core::chat_turn_edge_profile::EDGE_PROFILE_KEY_RUNTIME_RECONCILIATION_TURN],
            true
        );
        assert_eq!(
            payload["edge_profile"][EDGE_PROFILE_KEY_RUNTIME_REQUIRED_TEXTS],
            json!(required)
        );
    }

    #[tokio::test]
    async fn prepare_chat_turn_payload_routes_runtime_volatile_injections_as_typed_lane() {
        let injection = VolatileInjection {
            kind: astra_runtime::turn::agentic_loop::host::VolatileKind::PolicyAdvisory,
            payload: json!({
                "schema": "policy_advisory.v1",
                "advisories": [{"kind": "test_signal"}]
            }),
            round_index: 3,
            attempt_leased: false,
        };
        let required: Vec<String> = Vec::new();
        let volatile_texts: Vec<String> = Vec::new();
        let messages = vec![json!({"role": "user", "content": "continue"})];

        let payload = {
            use crate::edge_tools::ToolExecutor;
            use astra_pipeline::step_recorder::StepRecorder;
            use astra_runtime::{
                tool_registry::ToolRegistry,
                turn::chat_turn_explain_wire::{AgenticChatExplainFlags, AgenticExplainUiMode},
            };
            use astra_turn_core::{
                interaction_types::TurnInteractionPolicy, tool_health::ToolHealthTracker,
            };
            use std::{collections::HashSet, sync::Arc, time::Instant};

            let temp_dir = tempfile::tempdir().unwrap();
            let all_schemas: Vec<Value> = Vec::new();
            let registry = ToolRegistry::new(all_schemas.clone()).with_schema_budget(100);
            let executor = Arc::new(ToolExecutor::new(temp_dir.path()));
            let history: Vec<(String, String)> = Vec::new();
            let recent_tools: Vec<String> = Vec::new();
            let mut restricted_tools = HashSet::new();
            let mut valid_tool_names = HashSet::new();
            let mut step_recorder = StepRecorder::new("test-user", "session-1", "task-1");
            let tool_health = ToolHealthTracker::default();
            let mut turn_policy = TurnInteractionPolicy::default();
            let mut first_selection_report = None;
            let mut first_budget_pressure = 0.0;
            let mut first_context_assembly_ms = None;
            let mut all_selected_skills = Vec::new();

            prepare_chat_turn_payload(PrepareChatTurnRequest {
                completion_checks: None,
                cli_context: None,
                tool_surface_config: &Default::default(),
                messages: &messages,
                runtime_required_texts: &required,
                runtime_volatile_texts: &volatile_texts,
                runtime_volatile_injections: &[injection],
                ephemeral_prefix: None,
                current_session_id: Some("session-1"),
                offering_id: None,
                model: None,
                context_window_tokens: 200_000,
                effective_input_budget_tokens: 200_000,
                explain: AgenticChatExplainFlags::from_explain_ui_mode(AgenticExplainUiMode::Off),
                project_root: temp_dir.path(),
                message: "continue",
                parts: &[],
                user_intent: "continue",
                semantic_query_override: None,
                history: &history,
                recent_tools: &recent_tools,
                executor,
                registry: &registry,
                all_schemas: &all_schemas,
                valid_tool_names: &mut valid_tool_names,
                tool_health: &tool_health,
                restricted_tools: &mut restricted_tools,
                step_recorder: &mut step_recorder,
                assembly_start: Instant::now(),
                telem: PrepareTurnTelemetry {
                    first_selection_report: &mut first_selection_report,
                    first_budget_pressure: &mut first_budget_pressure,
                    first_context_assembly_ms: &mut first_context_assembly_ms,
                    all_selected_skills: &mut all_selected_skills,
                    trace_collector: None,
                },
                is_plan_subtask: false,
                plan_subtask_id: None,
                timing_phases: false,
                prep_ui_phase: None,
                interaction_mode: TurnInteractionMode::NonInteractive,
                turn_policy: &mut turn_policy,
                session_turn: 1,
                denial_pressure: (0, 0),
                recent_rejections: Vec::new(),
                observability_hub: None,
                append_system_prompt: None,
                plan_mode_active: false,
            })
            .await
        };

        let lane = &payload["edge_profile"][EDGE_PROFILE_KEY_RUNTIME_VOLATILE_INJECTIONS];
        assert_eq!(lane[0]["kind"], json!("policy_advisory"));
        assert_eq!(lane[0]["delivery_class"], json!("decision_feedback"));
        assert_eq!(lane[0]["round_index"], json!(3));
        assert_eq!(lane[0]["payload"]["schema"], "policy_advisory.v1");
        assert_eq!(lane[0]["payload"]["advisories"][0]["kind"], "test_signal");
        assert!(
            payload["edge_profile"]
                .get(EDGE_PROFILE_KEY_RUNTIME_VOLATILE_TEXTS)
                .is_none(),
            "internal runtime injections must not be flattened into the legacy text lane"
        );
    }

    #[tokio::test]
    async fn prepare_chat_turn_payload_normalizes_cli_server_prompt_boundary() {
        let messages = vec![
            json!({"role": "user", "content": "我说过的所有话"}),
            astra_turn_types::runtime_owned_message(
                "user",
                "Hydrated previous session context",
                astra_turn_types::RuntimeMessageDelivery::RequiredContext,
            ),
            json!({
                "role": "assistant",
                "content": null,
                "tool_calls": [{
                    "id": "skill-auto-route-analyze-session",
                    "type": "function",
                    "function": {"name": "skill", "arguments": "{}"}
                }]
            }),
            json!({"role": "tool", "tool_call_id": "skill-auto-route-analyze-session", "content": "<skill-loaded name=\"analyze-session\"/>"}),
            json!({"role": "assistant", "content": "你问过我总结这段会话。"}),
            json!({"role": "user", "content": "继续"}),
        ];
        let structured = vec!["structured resume lane".to_string()];

        let payload = prepare_payload_with_messages_for_runtime_lane_test(
            messages,
            &structured,
            &[],
            "continue",
            None,
        )
        .await;
        assert!(payload.get("messages").is_none());
        assert_eq!(
            payload["edge_profile"][EDGE_PROFILE_KEY_RUNTIME_REQUIRED_TEXTS],
            json!([
                "Hydrated previous session context",
                "structured resume lane"
            ])
        );
    }

    #[test]
    fn merge_skill_names_track_dedupes() {
        let mut v = vec!["a".into()];
        merge_skill_names_track(&mut v, &["b".into(), "a".into()]);
        assert_eq!(v, vec!["a", "b"]);
    }

    #[test]
    fn inject_runtime_turn_overrides_adds_plan_fields() {
        let mut payload = json!({});
        inject_runtime_turn_overrides(&mut payload, true, Some("sub-1"));

        assert!(payload.get("skill_search").is_none());
        assert_eq!(payload["is_plan_subtask"], json!(true));
        assert!(payload.get("rollback_on_failure").is_none());
        assert!(payload.get("rollback_boundary").is_none());
        assert_eq!(payload["plan_subtask_id"], json!("sub-1"));
    }

    #[test]
    fn chat_turn_budget_pressure_uses_effective_input_budget_for_large_context_models() {
        use astra_runtime::{
            tool_registry::ToolRegistry,
            turn::chat_turn_budget_pressure::budget_pressure_for_chat_turn_with_context_window,
        };

        let mut registry = ToolRegistry::new(Vec::new());
        let large_description = "x".repeat(360_000);
        registry.inject_schema_always_load(
            schema_with_description("large_always_load", &large_description),
            true,
        );
        let messages: Vec<Value> = Vec::new();
        let schema_tokens = registry.total_always_load_token_cost() as usize;

        let effective_budget_pressure = chat_turn_budget_pressure(&messages, &registry, 100_000);
        let raw_context_window_pressure =
            budget_pressure_for_chat_turn_with_context_window(&messages, schema_tokens, 800_000);

        assert!(
            effective_budget_pressure >= 0.6,
            "100K effective input budget should see {schema_tokens} schema tokens as compact pressure, got {effective_budget_pressure}"
        );
        assert!(
            raw_context_window_pressure < 0.3,
            "raw 800K context-window pressure would hide the same schema load, got {raw_context_window_pressure}"
        );
        assert!(
            effective_budget_pressure > raw_context_window_pressure,
            "turn preparation must be governed by effective input budget, not raw context window"
        );
    }

    #[test]
    fn msg_content_extracts_string_and_array_formats() {
        // String content (OpenAI format)
        let str_msg = json!({"role": "user", "content": "hello world"});
        assert!(!msg_content(&str_msg).is_empty());

        // Array content (Anthropic format)
        let arr_msg = json!({"role": "user", "content": [
            {"type": "text", "text": "hello "},
            {"type": "text", "text": "world"}
        ]});
        assert_eq!(msg_content(&arr_msg), "hello world");

        // Null/missing content
        let null_msg = json!({"role": "assistant", "content": null});
        assert!(msg_content(&null_msg).is_empty());
    }

    #[test]
    fn retained_history_excludes_current_user_and_groups_messages_by_turn() {
        let messages = vec![
            json!({"role": "user", "content": "first"}),
            json!({"role": "assistant", "content": "reply one"}),
            json!({"role": "user", "content": "second"}),
            json!({"role": "assistant", "content": "calling tool", "tool_calls": [{"id": "call-1"}]}),
            json!({"role": "tool", "content": "tool output"}),
            json!({"role": "assistant", "content": "final answer"}),
            json!({"role": "user", "content": "current"}),
        ];

        let history_messages = retained_history_messages(&messages);
        assert_eq!(history_messages.len(), 6);

        let turns = build_retained_history_turns(history_messages);
        assert_eq!(turns.len(), 2);
        assert_eq!(turns[0].turn_index, 0);
        assert_eq!(turns[0].role, "assistant");
        assert!(!turns[0].has_tool_calls);
        assert_eq!(
            turns[0].content_preview,
            "user: first · assistant: reply one"
        );
        assert_eq!(turns[1].turn_index, 1);
        assert_eq!(turns[1].role, "assistant");
        assert!(turns[1].has_tool_calls);
        assert_eq!(
            turns[1].content_preview,
            "user: second · assistant: calling tool · tool: tool output · assistant: final answer"
        );
        let collector =
            astra_turn_core::turn_trace_collector::TurnTraceCollector::new("input", "session");
        collector.set_history_retained(&turns);
        let history = collector.finalize().history.unwrap();
        assert_eq!(
            history.total_tokens,
            turns.iter().map(|turn| turn.tokens).sum::<u32>()
        );
        assert_eq!(
            history.turns_retained[1].content_preview,
            turns[1].content_preview
        );
    }

    #[test]
    fn retained_history_trailing_system_message_does_not_override_assistant_turn() {
        let messages = vec![
            json!({"role": "user", "content": "review latest commit"}),
            json!({"role": "assistant", "content": "", "tool_calls": [{"id": "call-1"}]}),
            json!({"role": "tool", "content": "# Skill: review-changes\n..."}),
            json!({"role": "system", "content": "## Already Fetched (do NOT re-read/re-grep these)\nshell.rs"}),
        ];

        let turns = build_retained_history_turns(&messages);
        assert_eq!(turns.len(), 1);
        assert_eq!(turns[0].role, "assistant");
        assert!(turns[0].has_tool_calls);
    }

    #[test]
    fn retained_history_accounts_runtime_tokens_without_exposing_control_preview() {
        use astra_runtime::prompts;

        let mut authority = json!({
            "role": "user",
            "content": "<runtime-authority-frame>\ninternal Work settlement\n</runtime-authority-frame>"
        });
        astra_turn_types::mark_append_only_required_context(
            &mut authority,
            "final_work_synthesis",
            astra_turn_types::RuntimeAuthorityLifetime::CurrentUserTurn,
        );
        let messages = vec![
            json!({"role": "user", "content": "real request"}),
            authority,
            json!({"role": "assistant", "content": "visible answer"}),
        ];
        let expected_tokens = messages
            .iter()
            .map(|message| prompts::estimate_str_tokens(&msg_content(message)) as u32)
            .fold(0_u32, u32::saturating_add);

        let turns = build_retained_history_turns(&messages);

        assert_eq!(turns.len(), 1);
        assert_eq!(turns[0].tokens, expected_tokens);
        assert_eq!(turns[0].role, "assistant");
        assert!(turns[0].content_preview.contains("real request"));
        assert!(turns[0].content_preview.contains("visible answer"));
        assert!(!turns[0].content_preview.contains("runtime-authority-frame"));
        assert!(
            !turns[0]
                .content_preview
                .contains("internal Work settlement")
        );
    }

    #[test]
    fn retained_history_keeps_system_role_for_system_only_history() {
        let messages = vec![json!({"role": "system", "content": "system note"})];

        let turns = build_retained_history_turns(&messages);
        assert_eq!(turns.len(), 1);
        assert_eq!(turns[0].role, "system");
        assert!(!turns[0].has_tool_calls);
    }

    #[test]
    fn context_meta_sse_event_sets_system_prompt_tokens() {
        use astra_turn_core::chat_turn_sse_dispatch::{
            ChatTurnSseAccum, dispatch_chat_turn_sse_event_block,
        };
        let mut accum = ChatTurnSseAccum::default();
        let sse = "data: {\"type\":\"context_meta\",\"system_prompt_tokens\":5432}\n\n";
        dispatch_chat_turn_sse_event_block(sse, &mut accum, &mut vec![]);
        assert_eq!(accum.system_prompt_tokens, Some(5432));
    }

    #[test]
    fn context_meta_sse_event_parses_full_breakdown() {
        use astra_turn_core::chat_turn_sse_dispatch::{
            ChatTurnSseAccum, dispatch_chat_turn_sse_event_block,
        };
        use astra_turn_core::context_assembly_trace::SystemPromptBreakdown;

        let mut accum = ChatTurnSseAccum::default();
        let sse = concat!(
            "data: {\"type\":\"context_meta\",\"system_prompt_tokens\":8000,",
            "\"system_prompt_breakdown\":{",
            "\"base_persona_tokens\":6000,\"environment_tokens\":500,",
            "\"user_preferences_tokens\":200,",
            "\"skills_injected\":[{\"skill_name\":\"concise\",\"tokens\":100,",
            "\"selection_reason\":\"active_output_skill\"}],",
            "\"repository_memories\":[{\"memory_id\":\"prefetch-0\",",
            "\"memory_type\":\"hybrid_retrieval\",\"tokens\":80,",
            "\"relevance_score\":0.9,\"content_preview\":\"user likes rust\"}],",
            "\"total_tokens\":8000}}\n\n"
        );
        dispatch_chat_turn_sse_event_block(sse, &mut accum, &mut vec![]);
        assert_eq!(accum.system_prompt_tokens, Some(8000));

        let bd: SystemPromptBreakdown =
            serde_json::from_value(accum.system_prompt_breakdown.unwrap()).unwrap();
        assert_eq!(bd.base_persona_tokens, 6000);
        assert_eq!(bd.environment_tokens, 500);
        assert_eq!(bd.user_preferences_tokens, 200);
        assert_eq!(bd.skills_injected.len(), 1);
        assert_eq!(bd.skills_injected[0].skill_name, "concise");
        assert_eq!(bd.skills_injected[0].tokens, 100);
        assert!(
            bd.admitted_memories().is_none(),
            "legacy candidates are not prompt evidence"
        );
        assert_eq!(bd.repository_memories.len(), 1);
        assert_eq!(bd.repository_memories[0].memory_id, "prefetch-0");
        assert_eq!(bd.repository_memories[0].tokens, 80);
        assert_eq!(bd.total_tokens, 8000);
    }

    #[test]
    fn turn_policy_from_payload_edge_tools_tracks_final_payload_tools() {
        let payload = json!({
            "edge_tools": [schema("mo_query"), schema(ASK_USER_TOOL_NAME)]
        });

        let policy =
            super::turn_policy_from_payload_edge_tools(&payload, TurnInteractionMode::Prompt);

        assert_eq!(
            policy.visible_tool_names,
            vec!["mo_query".to_string(), ASK_USER_TOOL_NAME.to_string()]
        );
        assert_eq!(policy.observation_tool_names, vec!["mo_query".to_string()]);
        assert!(policy.allow_ask_user);
    }

    #[test]
    fn approval_pause_does_not_enable_an_unavailable_question_tool() {
        let policy = super::turn_policy_from_payload_edge_tools(
            &json!({"edge_tools": [schema("write_file")]}),
            TurnInteractionMode::Prompt,
        );
        assert!(policy.can_pause_for_user);
        assert!(!policy.allow_ask_user);
    }

    #[test]
    fn turn_policy_from_payload_edge_tools_defaults_empty_when_missing() {
        let policy =
            super::turn_policy_from_payload_edge_tools(&json!({}), TurnInteractionMode::Auto);

        assert!(policy.visible_tool_names.is_empty());
        assert!(policy.observation_tool_names.is_empty());
        assert!(!policy.allow_ask_user);
    }

    #[test]
    fn final_visible_tool_schemas_from_payload_uses_only_payload_edge_tools() {
        let payload = json!({
            "edge_tools": [schema("read_file")],
            "candidate_tools_before_filter": [schema(ASK_USER_TOOL_NAME)]
        });

        let schemas = super::final_visible_tool_schemas_from_payload(&payload);
        let names: Vec<&str> = schemas
            .iter()
            .filter_map(|schema| schema["function"]["name"].as_str())
            .collect();

        assert_eq!(names, vec!["read_file"]);
    }

    /// Regression: the final ToolSelectionReport's `schema_budget_used` must be derived
    /// entirely from the explicit `schema_budget_used` argument, NOT from any stale
    /// `schema_budget_used` field on a pre-existing report. This contract is what
    /// permits removing stale intermediate recomputation at the call site (the value
    /// set on `surface_report.schema_budget_used` was overwritten by
    /// the final visible-schema token total and never consumed).
    #[test]
    fn surface_report_from_visible_schemas_is_single_source_for_budget() {
        let schemas = vec![schema("grep"), schema("read_file")];

        let report = super::surface_report_from_visible_schemas(
            &schemas, 42,  // schema_budget_used — arbitrary, must pass through verbatim
            100, // schema_budget_total
        );

        assert_eq!(
            report.visible_tools,
            vec!["grep".to_string(), "read_file".to_string()]
        );
        assert_eq!(report.visible_count, 2);
        assert_eq!(report.schema_budget_used, 42);
        assert_eq!(report.schema_budget_total, 100);
    }

    // ── Tool surface decision: structural signals, not text-based ────────
    //
    // The decision is driven by the tool pipeline state (visible schemas,
    // surface report, context signals) — never by NLP inference on the
    // user message text. This keeps the tool surface deterministic and
    // prompt-cache-friendly.

    /// Helper: empty report with the given schema_budget_total.
    fn empty_report(
        schema_budget_total: u32,
    ) -> astra_turn_core::tool_registry_report::ToolSelectionReport {
        astra_turn_core::tool_registry_report::ToolSelectionReport {
            visible_tools: Vec::new(),
            visible_count: 0,
            schema_budget_used: 0,
            schema_budget_total,
        }
    }

    #[test]
    fn tool_surface_decision_signals_and_priority() {
        // Table-driven: each row tests one signal in isolation, then the
        // priority chain verifies that higher signals beat lower ones when
        // multiple are simultaneously true.

        // ── Individual signals (only one true, others false) ──
        assert_eq!(
            super::tool_surface_should_inject(&[], &empty_report(100), false, false, false),
            (false, ""),
            "no signals → tool-free"
        );
        assert_eq!(
            super::tool_surface_should_inject(
                &[schema("bash")],
                &empty_report(100),
                false,
                false,
                false
            ),
            (true, "visible_tool_candidates"),
        );
        {
            let mut r = empty_report(100);
            r.visible_tools = vec!["git".into()];
            r.visible_count = 1;
            assert_eq!(
                super::tool_surface_should_inject(&[], &r, false, false, false),
                (true, "surface_report_names"),
            );
        }
        assert_eq!(
            super::tool_surface_should_inject(&[], &empty_report(100), true, false, false),
            (true, "had_tools_before_runtime_filter"),
        );
        assert_eq!(
            super::tool_surface_should_inject(&[], &empty_report(100), false, true, false),
            (true, "recent_tool_context"),
        );

        assert_eq!(
            super::tool_surface_should_inject(&[], &empty_report(100), false, false, true),
            (true, "plan_mode_active"),
        );
        assert_eq!(
            super::tool_surface_should_inject(&[], &empty_report(0), false, false, false),
            (true, "budget_starved_surface"),
            "schema_budget_total == 0 with no prior candidates → structurally starved"
        );

        // ── Priority: higher signals beat lower when multiple are true ──
        let report_with_tools = {
            let mut r = empty_report(0);
            r.visible_tools = vec!["git".into()];
            r.visible_count = 1;
            r
        };
        struct PriorityCase {
            schemas: Vec<Value>,
            report: astra_turn_core::tool_registry_report::ToolSelectionReport,
            had_tools_before_runtime_filter: bool,
            recent_tool_context: bool,
            plan_mode_active: bool,
            expected_reason: &'static str,
            desc: &'static str,
        }

        let cases = [
            PriorityCase {
                schemas: vec![schema("bash")],
                report: report_with_tools.clone(),
                had_tools_before_runtime_filter: true,
                recent_tool_context: true,
                plan_mode_active: true,
                expected_reason: "visible_tool_candidates",
                desc: "turn_schemas beats all",
            },
            PriorityCase {
                schemas: Vec::new(),
                report: report_with_tools,
                had_tools_before_runtime_filter: true,
                recent_tool_context: true,
                plan_mode_active: true,
                expected_reason: "surface_report_names",
                desc: "surface report beats signals below",
            },
            PriorityCase {
                schemas: Vec::new(),
                report: empty_report(0),
                had_tools_before_runtime_filter: true,
                recent_tool_context: true,
                plan_mode_active: true,
                expected_reason: "had_tools_before_runtime_filter",
                desc: "pre-filter snapshot beats context signals",
            },
            PriorityCase {
                schemas: Vec::new(),
                report: empty_report(0),
                had_tools_before_runtime_filter: false,
                recent_tool_context: true,
                plan_mode_active: true,
                expected_reason: "recent_tool_context",
                desc: "recent tools beats plan mode",
            },
            PriorityCase {
                schemas: Vec::new(),
                report: empty_report(0),
                had_tools_before_runtime_filter: false,
                recent_tool_context: false,
                plan_mode_active: true,
                expected_reason: "plan_mode_active",
                desc: "plan mode beats budget starved",
            },
        ];
        for case in cases {
            assert_eq!(
                super::tool_surface_should_inject(
                    &case.schemas,
                    &case.report,
                    case.had_tools_before_runtime_filter,
                    case.recent_tool_context,
                    case.plan_mode_active
                ),
                (true, case.expected_reason),
                "{}",
                case.desc
            );
        }
    }

    #[test]
    fn tool_surface_decision_edge_cases() {
        // visible_count > 0 with empty vecs
        let count_only = astra_turn_core::tool_registry_report::ToolSelectionReport {
            visible_count: 3,
            schema_budget_total: 100,
            ..empty_report(100)
        };
        assert_eq!(
            super::tool_surface_should_inject(&[], &count_only, false, false, false),
            (true, "surface_report_names"),
        );

        // schema_budget_total == 0 but HadToolsBeforeRuntimeFilter is already set →
        // the pre-filter signal wins (priority), not BudgetStarved
        assert_eq!(
            super::tool_surface_should_inject(&[], &empty_report(0), true, false, false),
            (true, "had_tools_before_runtime_filter"),
            "pre-filter snapshot beats budget starved in priority order"
        );
    }

    // ── Regression: skill allowed_tools not force-included (session c3dea07a) ──
    //
    // When a skill declares allowed_tools (e.g. review-changes allows grep, glob),
    // the surface builder may not include them. The skill instructions reference
    // these tools, so they must be present in the final selection.

    #[test]
    fn enabled_optional_tools_are_derived_from_executable_schema_facts() {
        let schemas = astra_tools::schemas::all_tool_schemas();
        let enabled = super::enabled_optional_tool_names_from_schemas(schemas.iter());

        assert!(enabled.contains(&"web_fetch".to_string()), "{enabled:?}");
        assert!(enabled.contains(&"web_search".to_string()), "{enabled:?}");
        assert!(!enabled.contains(&"read_file".to_string()), "{enabled:?}");
        assert!(!enabled.contains(&"bash".to_string()), "{enabled:?}");
    }

    #[test]
    fn enabled_optional_tools_do_not_reintroduce_absent_schemas() {
        let filtered_surface = [schema("read_file"), schema("web_fetch")];
        let enabled = super::enabled_optional_tool_names_from_schemas(filtered_surface.iter());

        assert_eq!(enabled, vec!["web_fetch"]);
    }

    #[tokio::test]
    async fn prepare_chat_turn_payload_includes_plan_mode_escape_hatches() {
        use crate::edge_tools::ToolExecutor;
        use astra_pipeline::step_recorder::StepRecorder;
        use astra_runtime::{
            tool_registry::ToolRegistry,
            turn::chat_turn_explain_wire::{AgenticChatExplainFlags, AgenticExplainUiMode},
        };
        use astra_turn_core::{
            interaction_types::TurnInteractionPolicy, tool_health::ToolHealthTracker,
        };
        use std::{collections::HashSet, sync::Arc, time::Instant};

        let temp_dir = tempfile::tempdir().unwrap();
        let all_schemas = vec![
            schema("read_file"),
            schema("write_file"),
            schema("enter_plan_mode"),
            schema("exit_plan_mode"),
        ];
        let registry = ToolRegistry::new(all_schemas.clone()).with_schema_budget(100);
        let executor = Arc::new(ToolExecutor::new(temp_dir.path()));
        let messages = vec![json!({"role": "user", "content": "inspect the repo state"})];
        let history: Vec<(String, String)> = Vec::new();
        let recent_tools: Vec<String> = Vec::new();
        let mut restricted_tools = HashSet::new();
        let mut valid_tool_names = HashSet::new();
        let mut step_recorder = StepRecorder::new("test-user", "session-1", "task-1");
        let tool_health = ToolHealthTracker::default();
        let mut turn_policy = TurnInteractionPolicy::default();
        let mut first_selection_report = None;
        let mut first_budget_pressure = 0.0;
        let mut first_context_assembly_ms = None;
        let mut all_selected_skills = Vec::new();

        let payload = prepare_chat_turn_payload(PrepareChatTurnRequest {
            completion_checks: None,
            cli_context: None,
            tool_surface_config: &Default::default(),
            messages: &messages,
            runtime_required_texts: &[],
            runtime_volatile_texts: &[],
            runtime_volatile_injections: &[],
            ephemeral_prefix: None,
            current_session_id: Some("session-1"),
            offering_id: Some("offer-qwen"),
            model: Some("qwen3.7-max"),
            context_window_tokens: 200_000,
            effective_input_budget_tokens: 200_000,
            explain: AgenticChatExplainFlags::from_explain_ui_mode(AgenticExplainUiMode::Off),
            project_root: temp_dir.path(),
            message: "inspect the repo state",
            parts: &[],
            user_intent: "inspect the repo state",
            semantic_query_override: None,
            history: &history,
            recent_tools: &recent_tools,
            executor,
            registry: &registry,
            all_schemas: &all_schemas,
            valid_tool_names: &mut valid_tool_names,
            tool_health: &tool_health,
            restricted_tools: &mut restricted_tools,
            step_recorder: &mut step_recorder,
            assembly_start: Instant::now(),
            telem: PrepareTurnTelemetry {
                first_selection_report: &mut first_selection_report,
                first_budget_pressure: &mut first_budget_pressure,
                first_context_assembly_ms: &mut first_context_assembly_ms,
                all_selected_skills: &mut all_selected_skills,
                trace_collector: None,
            },
            is_plan_subtask: false,
            plan_subtask_id: None,
            timing_phases: false,
            prep_ui_phase: None,
            interaction_mode: TurnInteractionMode::NonInteractive,
            turn_policy: &mut turn_policy,
            session_turn: 1,
            denial_pressure: (0, 0),
            recent_rejections: Vec::new(),
            observability_hub: None,
            append_system_prompt: None,
            plan_mode_active: true,
        })
        .await;

        let edge_tool_names: Vec<&str> = payload["edge_tools"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|schema| schema["function"]["name"].as_str())
            .collect();
        assert_eq!(payload["model_selection"]["offering_id"], "offer-qwen");
        let edge_tool_name_set: HashSet<String> = edge_tool_names
            .iter()
            .map(|name| (*name).to_string())
            .collect();
        let always_load_names: Vec<String> = payload["edge_profile"]
            [EDGE_PROFILE_KEY_ALWAYS_LOAD_TOOL_NAMES]
            .as_array()
            .expect("edge_profile must carry resolved always_load tool names on tool turns")
            .iter()
            .filter_map(Value::as_str)
            .map(ToString::to_string)
            .collect();
        assert_eq!(
            always_load_names,
            registry.always_load_tool_names_sorted(),
            "CLI must send the resolved always_load set so runtime cache boundaries follow tool_surface config"
        );
        assert_eq!(
            valid_tool_names, edge_tool_name_set,
            "headless validator must admit exactly the tools sent in edge_tools"
        );
        assert_eq!(
            first_selection_report
                .as_ref()
                .map(|report| report.visible_tools.clone())
                .unwrap_or_default(),
            edge_tool_names
                .iter()
                .map(|name| (*name).to_string())
                .collect::<Vec<_>>(),
            "surface telemetry must describe the final visible tools, not raw surface candidates"
        );
        let expected_visible_schema_tokens: u32 = edge_tool_names
            .iter()
            .map(|name| registry.token_cost(name))
            .sum();
        assert_eq!(
            first_selection_report
                .as_ref()
                .map(|report| report.schema_budget_used),
            Some(expected_visible_schema_tokens),
            "final surface telemetry schema_budget_used must use the same full visible-tool surface as visible_count"
        );
        // An active overlay needs only the exit transition; re-entering the
        // current mode is redundant schema surface.
        assert!(!edge_tool_names.contains(&"enter_plan_mode"));
        assert!(edge_tool_names.contains(&"exit_plan_mode"));
        assert_eq!(
            edge_tool_names
                .iter()
                .filter(|name| **name == "exit_plan_mode")
                .count(),
            1
        );
        let deferred_tool_names: HashSet<String> = payload["edge_profile"]
            [EDGE_PROFILE_KEY_DEFERRED_TOOL_NAMES]
            .as_array()
            .map(|values| {
                values
                    .iter()
                    .filter_map(Value::as_str)
                    .map(ToString::to_string)
                    .collect()
            })
            .unwrap_or_default();
        assert!(
            edge_tool_name_set.is_disjoint(&deferred_tool_names),
            "a tool cannot be both visible in edge_tools and advertised as deferred; visible={edge_tool_name_set:?} deferred={deferred_tool_names:?}"
        );
    }

    #[tokio::test]
    async fn prepare_chat_turn_payload_defers_plan_tools_when_plan_mode_inactive() {
        use crate::edge_tools::ToolExecutor;
        use astra_pipeline::step_recorder::StepRecorder;
        use astra_runtime::{
            tool_registry::ToolRegistry,
            turn::chat_turn_explain_wire::{AgenticChatExplainFlags, AgenticExplainUiMode},
        };
        use astra_turn_core::{
            interaction_types::TurnInteractionPolicy, tool_health::ToolHealthTracker,
        };
        use std::{collections::HashSet, sync::Arc, time::Instant};

        let temp_dir = tempfile::tempdir().unwrap();
        let all_schemas = vec![
            schema("read_file"),
            schema("write_file"),
            schema("tool_search"),
            schema("enter_plan_mode"),
            schema("exit_plan_mode"),
            schema("compress_context"),
        ];
        // Plan-control tools are available through the deferred manifest on
        // ordinary turns; only an active plan overlay gets escape hatches.
        let registry = ToolRegistry::new(all_schemas.clone()).with_schema_budget(2);
        let executor = Arc::new(ToolExecutor::new(temp_dir.path()));
        let messages = vec![json!({"role": "user", "content": "inspect the repo state"})];
        let history: Vec<(String, String)> = Vec::new();
        let recent_tools: Vec<String> = Vec::new();
        let mut restricted_tools = HashSet::new();
        let mut valid_tool_names = HashSet::new();
        let mut step_recorder = StepRecorder::new("test-user", "session-1", "task-1");
        let tool_health = ToolHealthTracker::default();
        let mut turn_policy = TurnInteractionPolicy::default();
        let mut first_selection_report = None;
        let mut first_budget_pressure = 0.0;
        let mut first_context_assembly_ms = None;
        let mut all_selected_skills = Vec::new();

        let payload = prepare_chat_turn_payload(PrepareChatTurnRequest {
            completion_checks: None,
            cli_context: None,
            tool_surface_config: &Default::default(),
            messages: &messages,
            runtime_required_texts: &[],
            runtime_volatile_texts: &[],
            runtime_volatile_injections: &[],
            ephemeral_prefix: None,
            current_session_id: Some("session-1"),
            offering_id: None,
            model: None,
            context_window_tokens: 200_000,
            effective_input_budget_tokens: 200_000,
            explain: AgenticChatExplainFlags::from_explain_ui_mode(AgenticExplainUiMode::Off),
            project_root: temp_dir.path(),
            message: "inspect the repo state",
            parts: &[],
            user_intent: "inspect the repo state",
            semantic_query_override: None,
            history: &history,
            recent_tools: &recent_tools,
            executor,
            registry: &registry,
            all_schemas: &all_schemas,
            valid_tool_names: &mut valid_tool_names,
            tool_health: &tool_health,
            restricted_tools: &mut restricted_tools,
            step_recorder: &mut step_recorder,
            assembly_start: Instant::now(),
            telem: PrepareTurnTelemetry {
                first_selection_report: &mut first_selection_report,
                first_budget_pressure: &mut first_budget_pressure,
                first_context_assembly_ms: &mut first_context_assembly_ms,
                all_selected_skills: &mut all_selected_skills,
                trace_collector: None,
            },
            is_plan_subtask: false,
            plan_subtask_id: None,
            timing_phases: false,
            prep_ui_phase: None,
            interaction_mode: TurnInteractionMode::NonInteractive,
            turn_policy: &mut turn_policy,
            session_turn: 1,
            denial_pressure: (0, 0),
            recent_rejections: Vec::new(),
            observability_hub: None,
            append_system_prompt: None,
            plan_mode_active: false,
        })
        .await;

        let edge_tool_names: Vec<&str> = payload["edge_tools"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|schema| schema["function"]["name"].as_str())
            .collect();
        assert!(
            !edge_tool_names.contains(&"enter_plan_mode"),
            "ordinary turns must not pay for an inactive plan-mode transition"
        );
        assert!(
            !edge_tool_names.contains(&"exit_plan_mode"),
            "ordinary turns must not pay for an inactive plan-mode transition"
        );
        assert!(
            !edge_tool_names.contains(&"compress_context"),
            "ordinary turns must not pay for pressure-only context recovery"
        );
        let deferred_tool_names: HashSet<String> = payload["edge_profile"]
            [EDGE_PROFILE_KEY_DEFERRED_TOOL_NAMES]
            .as_array()
            .expect("tool-bearing turns must advertise deferred recovery tools")
            .iter()
            .filter_map(Value::as_str)
            .map(ToString::to_string)
            .collect();
        for name in ["enter_plan_mode", "exit_plan_mode", "compress_context"] {
            assert!(
                deferred_tool_names.contains(name),
                "ordinary-turn recovery tool {name} must remain discoverable"
            );
        }
        assert_eq!(
            payload["edge_profile"][EDGE_PROFILE_KEY_DEFERRED_TOOL_SCHEMAS],
            json!([]),
            "the control-plane schema lane is explicit even when this fixture has no provider-owned deferred tools"
        );
        assert_eq!(
            first_selection_report
                .as_ref()
                .map(|report| report.visible_tools.clone())
                .unwrap_or_default(),
            edge_tool_names
                .iter()
                .map(|name| (*name).to_string())
                .collect::<Vec<_>>(),
            "surface telemetry must stay in lockstep with final payload edge_tools"
        );
    }

    #[tokio::test]
    async fn prepare_chat_turn_payload_exposes_task_output_only_with_a_session_owner() {
        for bound in [false, true] {
            check_background_tool_visibility(bound).await;
        }
    }

    async fn check_background_tool_visibility(bound: bool) {
        use crate::edge_tools::ToolExecutor;
        use astra_pipeline::step_recorder::StepRecorder;
        use astra_runtime::{
            tool_registry::ToolRegistry,
            turn::chat_turn_explain_wire::{AgenticChatExplainFlags, AgenticExplainUiMode},
        };
        use astra_turn_core::{
            interaction_types::TurnInteractionPolicy, tool_health::ToolHealthTracker,
        };
        use std::{collections::HashSet, sync::Arc, time::Instant};

        let temp_dir = tempfile::tempdir().unwrap();
        let all_schemas = vec![
            schema("bash"),
            schema("task_output"),
            schema("task_input"),
            schema("task_list"),
            schema("task_stop"),
            schema("read_file"),
        ];
        let registry = ToolRegistry::new(all_schemas.clone()).with_schema_budget(1);
        let mut executor = ToolExecutor::new(temp_dir.path());
        if bound {
            executor = executor.with_background_tasks(
                crate::edge_tools::background_tasks::BackgroundTaskRegistry::new(
                    temp_dir.path().join("tasks"),
                ),
            );
        }
        let executor = Arc::new(executor);
        let messages = vec![json!({"role": "user", "content": "run make check"})];
        let history: Vec<(String, String)> = Vec::new();
        let recent_tools: Vec<String> = Vec::new();
        let mut restricted_tools = HashSet::new();
        let mut valid_tool_names = HashSet::new();
        let mut step_recorder = StepRecorder::new("test-user", "session-1", "task-1");
        let tool_health = ToolHealthTracker::default();
        let mut turn_policy = TurnInteractionPolicy::default();
        let mut first_selection_report = None;
        let mut first_budget_pressure = 0.0;
        let mut first_context_assembly_ms = None;
        let mut all_selected_skills = Vec::new();

        let payload = prepare_chat_turn_payload(PrepareChatTurnRequest {
            completion_checks: None,
            cli_context: None,
            tool_surface_config: &Default::default(),
            messages: &messages,
            runtime_required_texts: &[],
            runtime_volatile_texts: &[],
            runtime_volatile_injections: &[],
            ephemeral_prefix: None,
            current_session_id: Some("session-1"),
            offering_id: None,
            model: None,
            context_window_tokens: 200_000,
            effective_input_budget_tokens: 200_000,
            explain: AgenticChatExplainFlags::from_explain_ui_mode(AgenticExplainUiMode::Off),
            project_root: temp_dir.path(),
            message: "run make check",
            parts: &[],
            user_intent: "run make check",
            semantic_query_override: None,
            history: &history,
            recent_tools: &recent_tools,
            executor,
            registry: &registry,
            all_schemas: &all_schemas,
            valid_tool_names: &mut valid_tool_names,
            tool_health: &tool_health,
            restricted_tools: &mut restricted_tools,
            step_recorder: &mut step_recorder,
            assembly_start: Instant::now(),
            telem: PrepareTurnTelemetry {
                first_selection_report: &mut first_selection_report,
                first_budget_pressure: &mut first_budget_pressure,
                first_context_assembly_ms: &mut first_context_assembly_ms,
                all_selected_skills: &mut all_selected_skills,
                trace_collector: None,
            },
            is_plan_subtask: false,
            plan_subtask_id: None,
            timing_phases: false,
            prep_ui_phase: None,
            interaction_mode: TurnInteractionMode::NonInteractive,
            turn_policy: &mut turn_policy,
            session_turn: 1,
            denial_pressure: (0, 0),
            recent_rejections: Vec::new(),
            observability_hub: None,
            append_system_prompt: None,
            plan_mode_active: false,
        })
        .await;

        let edge_tool_names: Vec<&str> = payload["edge_tools"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|schema| schema["function"]["name"].as_str())
            .collect();
        assert!(
            edge_tool_names.contains(&"bash"),
            "test requires bash to be selected: {edge_tool_names:?}"
        );
        assert_eq!(edge_tool_names.contains(&"task_output"), bound);
        assert_eq!(valid_tool_names.contains("task_output"), bound);
        for name in ["task_input", "task_list", "task_stop"] {
            assert!(
                !edge_tool_names.contains(&name),
                "Selecting bash must not advertise inactive background control {name}: {edge_tool_names:?}"
            );
        }
    }

    #[test]
    fn runtime_filter_requires_a_session_owner_for_shell_controls() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut schemas = vec![
            schema("bash"),
            schema("task_output"),
            schema("task_list"),
            schema("task_stop"),
        ];
        let mut report = surface_report_from_visible_schemas(&schemas, 4, 4);
        let executor = crate::edge_tools::ToolExecutor::new(temp_dir.path());

        assert!(runtime_filter_turn_schemas_and_report(
            &executor,
            &mut schemas,
            &mut report,
        ));
        assert_eq!(
            astra_turn_core::tool::schema::tool_names_from_schemas(&schemas),
            std::collections::HashSet::from(["bash".to_string()])
        );
        assert_eq!(report.visible_count, 1);

        let mut schemas = vec![
            schema("bash"),
            schema("task_output"),
            schema("task_list"),
            schema("task_stop"),
        ];
        let mut report = surface_report_from_visible_schemas(&schemas, 4, 4);
        let executor = crate::edge_tools::ToolExecutor::new(temp_dir.path()).with_background_tasks(
            crate::edge_tools::background_tasks::BackgroundTaskRegistry::new(
                temp_dir.path().join("tasks"),
            ),
        );
        assert!(runtime_filter_turn_schemas_and_report(
            &executor,
            &mut schemas,
            &mut report
        ));
        assert_eq!(
            astra_turn_core::tool::schema::tool_names_from_schemas(&schemas),
            std::collections::HashSet::from(
                ["bash", "task_output", "task_list", "task_stop"].map(str::to_string)
            )
        );
        assert_eq!(report.visible_count, 4);
    }

    #[tokio::test]
    async fn prepare_chat_turn_payload_prefers_structured_attachment_override() {
        use crate::edge_tools::ToolExecutor;
        use astra_pipeline::step_recorder::StepRecorder;
        use astra_runtime::{
            tool_registry::ToolRegistry,
            turn::chat_turn_explain_wire::{AgenticChatExplainFlags, AgenticExplainUiMode},
            turn::turn_trace_collector::TurnTraceCollector,
        };
        use astra_turn_core::{
            interaction_types::TurnInteractionPolicy, tool_health::ToolHealthTracker,
        };
        use std::{collections::HashSet, sync::Arc, time::Instant};

        let temp_dir = tempfile::tempdir().unwrap();
        let all_schemas = vec![schema("read_file"), schema("write_file")];
        let registry = ToolRegistry::new(all_schemas.clone()).with_schema_budget(2);
        let executor = Arc::new(ToolExecutor::new(temp_dir.path()));
        let message = "修复 timeout handling";
        let user_intent = "review timeout handling and propose a fix";
        let messages = vec![json!({"role": "user", "content": message})];
        let history = vec![(
            "review timeout handling".to_string(),
            "Need a fix.".to_string(),
        )];
        let recent_tools: Vec<String> = Vec::new();
        let mut restricted_tools = HashSet::new();
        let mut valid_tool_names = HashSet::new();
        let mut step_recorder = StepRecorder::new("test-user", "session-1", "task-1");
        let tool_health = ToolHealthTracker::default();
        let mut turn_policy = TurnInteractionPolicy::default();
        let mut first_selection_report =
            Some(astra_turn_core::tool_registry_report::ToolSelectionReport {
                visible_tools: vec!["stale_first_round_tool".to_string()],
                visible_count: 1,
                schema_budget_used: 1,
                schema_budget_total: 2,
            });
        let mut first_budget_pressure = 0.99;
        let mut first_context_assembly_ms = None;
        let mut all_selected_skills = Vec::new();
        let trace_collector = TurnTraceCollector::new("turn-1", "session-1");
        let semantic_query_override =
            "Task: review timeout handling\nAssistant summary: Need a fix.\nFollow-up: 修复?";

        let payload = prepare_chat_turn_payload(PrepareChatTurnRequest {
            completion_checks: None,
            cli_context: None,
            tool_surface_config: &Default::default(),
            messages: &messages,
            runtime_required_texts: &[],
            runtime_volatile_texts: &[],
            runtime_volatile_injections: &[],
            ephemeral_prefix: None,
            current_session_id: Some("session-1"),
            offering_id: Some("test-offering"),
            model: None,
            context_window_tokens: 200_000,
            effective_input_budget_tokens: 200_000,
            explain: AgenticChatExplainFlags::from_explain_ui_mode(AgenticExplainUiMode::Off),
            project_root: temp_dir.path(),
            message,
            parts: &[],
            user_intent,
            semantic_query_override: Some(semantic_query_override),
            history: &history,
            recent_tools: &recent_tools,
            executor,
            registry: &registry,
            all_schemas: &all_schemas,
            valid_tool_names: &mut valid_tool_names,
            tool_health: &tool_health,
            restricted_tools: &mut restricted_tools,
            step_recorder: &mut step_recorder,
            assembly_start: Instant::now(),
            telem: PrepareTurnTelemetry {
                first_selection_report: &mut first_selection_report,
                first_budget_pressure: &mut first_budget_pressure,
                first_context_assembly_ms: &mut first_context_assembly_ms,
                all_selected_skills: &mut all_selected_skills,
                trace_collector: Some(&trace_collector),
            },
            is_plan_subtask: false,
            plan_subtask_id: None,
            timing_phases: false,
            prep_ui_phase: None,
            interaction_mode: TurnInteractionMode::NonInteractive,
            turn_policy: &mut turn_policy,
            session_turn: 1,
            denial_pressure: (0, 0),
            recent_rejections: Vec::new(),
            observability_hub: None,
            append_system_prompt: None,
            plan_mode_active: false,
        })
        .await;

        let trace = trace_collector.finalize();
        assert_eq!(
            payload["user_intent"].as_str(),
            Some(user_intent),
            "edge payload must preserve structured user_intent separately from prompt-facing message"
        );
        let admission = server_loop_admission_payload_with_execution_time_budget(
            payload.clone(),
            message,
            false,
            None,
        )
        .expect("prepared request must project into the production admission contract");
        assert_eq!(
            admission["message"].as_str(),
            Some(message),
            "outbound request must preserve the raw prompt while client memory retrieval is absent"
        );
        let edge_tool_names: Vec<String> = payload["edge_tools"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|schema| schema["function"]["name"].as_str())
            .map(str::to_string)
            .collect();
        assert_eq!(
            trace
                .tools
                .visible_tools
                .iter()
                .map(|tool| tool.tool_name.clone())
                .collect::<Vec<_>>(),
            edge_tool_names,
            "context assembly trace must report final visible edge_tools"
        );
        assert_eq!(
            trace.tools.tools_available as usize,
            payload["edge_tools"].as_array().unwrap().len(),
            "context assembly trace tools_available must be the final visible count"
        );
        let plan_event = step_recorder
            .events()
            .iter()
            .rev()
            .find(|event| {
                matches!(
                    event.event_type,
                    astra_pipeline::step_protocol::StepEventType::StepPlanPrepared
                )
            })
            .expect("round plan event");
        assert_eq!(
            plan_event.payload.as_ref().unwrap()["visible_tools"],
            json!(edge_tool_names),
            "round-level step telemetry must describe the current final tool surface, not the immutable first-round report"
        );
        assert_eq!(
            first_selection_report
                .as_ref()
                .map(|report| report.visible_tools.as_slice()),
            Some(["stale_first_round_tool".to_string()].as_slice()),
            "turn-level first-surface telemetry must remain immutable"
        );
    }

    #[tokio::test]
    async fn prepare_chat_turn_payload_applies_pending_round_tool_boost() {
        use crate::edge_tools::ToolExecutor;
        use astra_pipeline::step_recorder::StepRecorder;
        use astra_runtime::{
            tool_registry::ToolRegistry,
            turn::chat_turn_explain_wire::{AgenticChatExplainFlags, AgenticExplainUiMode},
        };
        use astra_turn_core::{
            interaction_types::TurnInteractionPolicy, tool_health::ToolHealthTracker,
        };
        use std::{collections::HashSet, sync::Arc, time::Instant};

        let temp_dir = tempfile::tempdir().unwrap();
        let all_schemas = vec![
            schema("read_file"),
            schema("write_file"),
            schema("bash"),
            schema("str_replace"),
        ];
        let registry = ToolRegistry::new(all_schemas.clone()).with_schema_budget(1);
        let executor = Arc::new(ToolExecutor::new(temp_dir.path()));
        executor.debug_stage_pending_round_tool_boost_for_test(&[
            "bash",
            "read_file",
            "write_file",
            "str_replace",
        ]);
        let messages = vec![json!({"role": "user", "content": "implement the approved plan"})];
        let history: Vec<(String, String)> = Vec::new();
        let recent_tools: Vec<String> = Vec::new();
        let mut restricted_tools = HashSet::new();
        let mut valid_tool_names = HashSet::new();
        let mut step_recorder = StepRecorder::new("test-user", "session-1", "task-1");
        let tool_health = ToolHealthTracker::default();
        let mut turn_policy = TurnInteractionPolicy::default();
        let mut first_selection_report = None;
        let mut first_budget_pressure = 0.0;
        let mut first_context_assembly_ms = None;
        let mut all_selected_skills = Vec::new();

        let payload = prepare_chat_turn_payload(PrepareChatTurnRequest {
            completion_checks: None,
            cli_context: None,
            tool_surface_config: &Default::default(),
            messages: &messages,
            runtime_required_texts: &[],
            runtime_volatile_texts: &[],
            runtime_volatile_injections: &[],
            ephemeral_prefix: None,
            current_session_id: Some("session-1"),
            offering_id: None,
            model: None,
            context_window_tokens: 200_000,
            effective_input_budget_tokens: 200_000,
            explain: AgenticChatExplainFlags::from_explain_ui_mode(AgenticExplainUiMode::Off),
            project_root: temp_dir.path(),
            message: "implement the approved plan",
            parts: &[],
            user_intent: "implement the approved plan",
            semantic_query_override: None,
            history: &history,
            recent_tools: &recent_tools,
            executor: executor.clone(),
            registry: &registry,
            all_schemas: &all_schemas,
            valid_tool_names: &mut valid_tool_names,
            tool_health: &tool_health,
            restricted_tools: &mut restricted_tools,
            step_recorder: &mut step_recorder,
            assembly_start: Instant::now(),
            telem: PrepareTurnTelemetry {
                first_selection_report: &mut first_selection_report,
                first_budget_pressure: &mut first_budget_pressure,
                first_context_assembly_ms: &mut first_context_assembly_ms,
                all_selected_skills: &mut all_selected_skills,
                trace_collector: None,
            },
            is_plan_subtask: false,
            plan_subtask_id: None,
            timing_phases: false,
            prep_ui_phase: None,
            interaction_mode: TurnInteractionMode::NonInteractive,
            turn_policy: &mut turn_policy,
            session_turn: 1,
            denial_pressure: (0, 0),
            recent_rejections: Vec::new(),
            observability_hub: None,
            append_system_prompt: None,
            plan_mode_active: false,
        })
        .await;

        let edge_tool_names: Vec<&str> = payload["edge_tools"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|schema| schema["function"]["name"].as_str())
            .collect();
        assert!(edge_tool_names.contains(&"bash"));
        assert!(edge_tool_names.contains(&"read_file"));
        assert!(edge_tool_names.contains(&"write_file"));
        assert!(edge_tool_names.contains(&"str_replace"));

        assert!(executor.take_pending_round_tool_boost().is_none());
    }

    #[tokio::test]
    async fn prepare_chat_turn_payload_keeps_deferred_selection_off_the_wire_surface() {
        use crate::edge_tools::ToolExecutor;
        use astra_pipeline::step_recorder::StepRecorder;
        use astra_runtime::{
            tool_registry::ToolRegistry,
            turn::chat_turn_explain_wire::{AgenticChatExplainFlags, AgenticExplainUiMode},
        };
        use astra_turn_core::{
            interaction_types::TurnInteractionPolicy, tool_health::ToolHealthTracker,
        };
        use std::{collections::HashSet, sync::Arc, time::Instant};

        let temp_dir = tempfile::tempdir().unwrap();
        let all_schemas = vec![
            schema("read_file"),
            schema("tool_search"),
            schema("web_fetch"),
        ];
        let registry = ToolRegistry::new(all_schemas.clone()).with_schema_budget(1);
        let executor = Arc::new(ToolExecutor::new(temp_dir.path()));
        executor.set_current_visible_tool_schemas(&[schema("tool_search")]);
        executor.set_current_activatable_tool_names(HashSet::from(["web_fetch".to_string()]));
        let search = executor
            .execute("tool_search", &json!({"names":["web_fetch"]}))
            .await;
        let search_json: Value = serde_json::from_str(&search)
            .unwrap_or_else(|error| panic!("tool_search must return JSON, got {error}: {search}"));
        let search_match_names: Vec<&str> = search_json["matches"]
            .as_array()
            .expect("tool_search matches must be an array")
            .iter()
            .filter_map(|entry| entry["name"].as_str())
            .collect();
        assert_eq!(search_match_names, vec!["web_fetch"]);
        assert!(
            search_json["matches"][0].get("parameters").is_some(),
            "tool_search select must return callable parameter shape: {search_json}"
        );

        let messages = vec![json!({"role": "user", "content": "remember this"})];
        let history: Vec<(String, String)> = Vec::new();
        let recent_tools: Vec<String> = Vec::new();
        let mut restricted_tools = HashSet::new();
        let mut valid_tool_names = HashSet::new();
        let mut step_recorder = StepRecorder::new("test-user", "session-1", "task-1");
        let tool_health = ToolHealthTracker::default();
        let mut turn_policy = TurnInteractionPolicy::default();
        let mut first_selection_report = None;
        let mut first_budget_pressure = 0.0;
        let mut first_context_assembly_ms = None;
        let mut all_selected_skills = Vec::new();

        let payload = prepare_chat_turn_payload(PrepareChatTurnRequest {
            completion_checks: None,
            cli_context: None,
            tool_surface_config: &Default::default(),
            messages: &messages,
            runtime_required_texts: &[],
            runtime_volatile_texts: &[],
            runtime_volatile_injections: &[],
            ephemeral_prefix: None,
            current_session_id: Some("session-1"),
            offering_id: None,
            model: None,
            context_window_tokens: 200_000,
            effective_input_budget_tokens: 200_000,
            explain: AgenticChatExplainFlags::from_explain_ui_mode(AgenticExplainUiMode::Off),
            project_root: temp_dir.path(),
            message: "remember this",
            parts: &[],
            user_intent: "remember this",
            semantic_query_override: None,
            history: &history,
            recent_tools: &recent_tools,
            executor: executor.clone(),
            registry: &registry,
            all_schemas: &all_schemas,
            valid_tool_names: &mut valid_tool_names,
            tool_health: &tool_health,
            restricted_tools: &mut restricted_tools,
            step_recorder: &mut step_recorder,
            assembly_start: Instant::now(),
            telem: PrepareTurnTelemetry {
                first_selection_report: &mut first_selection_report,
                first_budget_pressure: &mut first_budget_pressure,
                first_context_assembly_ms: &mut first_context_assembly_ms,
                all_selected_skills: &mut all_selected_skills,
                trace_collector: None,
            },
            is_plan_subtask: false,
            plan_subtask_id: None,
            timing_phases: false,
            prep_ui_phase: None,
            interaction_mode: TurnInteractionMode::NonInteractive,
            turn_policy: &mut turn_policy,
            session_turn: 1,
            denial_pressure: (0, 0),
            recent_rejections: Vec::new(),
            observability_hub: None,
            append_system_prompt: None,
            plan_mode_active: true,
        })
        .await;

        let edge_tool_names: HashSet<String> = payload["edge_tools"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|schema| schema["function"]["name"].as_str())
            .map(ToString::to_string)
            .collect();
        assert!(
            !edge_tool_names.contains("web_fetch"),
            "selection evidence must not reinsert the full deferred schema: {edge_tool_names:?}"
        );
        assert!(
            edge_tool_names.contains("invoke_tool"),
            "the stable carrier remains available for a selected deferred target: {edge_tool_names:?}"
        );
        let expected_pinned_tokens: u64 = edge_tool_names
            .iter()
            .map(|name| u64::from(registry.token_cost(name)))
            .sum();
        assert_eq!(
            u64::from(first_selection_report.as_ref().unwrap().schema_budget_used),
            expected_pinned_tokens,
            "surface telemetry must account only for schemas actually materialized in the payload"
        );
        assert!(
            !valid_tool_names.contains("web_fetch"),
            "direct deferred calls remain absent; the carrier is the only callable wire tool"
        );
        assert_eq!(valid_tool_names, edge_tool_names);
    }

    #[tokio::test]
    async fn prepare_chat_turn_payload_clears_stale_activatable_when_no_deferred_manifest() {
        use crate::edge_tools::ToolExecutor;
        use astra_pipeline::step_recorder::StepRecorder;
        use astra_runtime::{
            tool_registry::ToolRegistry,
            turn::chat_turn_explain_wire::{AgenticChatExplainFlags, AgenticExplainUiMode},
        };
        use astra_turn_core::{
            interaction_types::TurnInteractionPolicy, tool_health::ToolHealthTracker,
        };
        use std::{collections::HashSet, sync::Arc, time::Instant};

        let temp_dir = tempfile::tempdir().unwrap();
        let all_schemas = vec![schema("tool_search")];
        let registry = ToolRegistry::new(all_schemas.clone()).with_schema_budget(1);
        let executor = Arc::new(ToolExecutor::new(temp_dir.path()));
        executor.set_current_visible_tool_schemas(&[schema("tool_search")]);
        executor.set_current_activatable_tool_names(HashSet::from(["memory".to_string()]));

        let messages = vec![json!({"role": "user", "content": "no deferred tools"})];
        let history: Vec<(String, String)> = Vec::new();
        let recent_tools: Vec<String> = Vec::new();
        let mut restricted_tools = HashSet::new();
        let mut valid_tool_names = HashSet::new();
        let mut step_recorder = StepRecorder::new("test-user", "session-1", "task-1");
        let tool_health = ToolHealthTracker::default();
        let mut turn_policy = TurnInteractionPolicy::default();
        let mut first_selection_report = None;
        let mut first_budget_pressure = 0.0;
        let mut first_context_assembly_ms = None;
        let mut all_selected_skills = Vec::new();

        let payload = prepare_chat_turn_payload(PrepareChatTurnRequest {
            completion_checks: None,
            cli_context: None,
            tool_surface_config: &Default::default(),
            messages: &messages,
            runtime_required_texts: &[],
            runtime_volatile_texts: &[],
            runtime_volatile_injections: &[],
            ephemeral_prefix: None,
            current_session_id: Some("session-1"),
            offering_id: None,
            model: None,
            context_window_tokens: 200_000,
            effective_input_budget_tokens: 200_000,
            explain: AgenticChatExplainFlags::from_explain_ui_mode(AgenticExplainUiMode::Off),
            project_root: temp_dir.path(),
            message: "no deferred tools",
            parts: &[],
            user_intent: "no deferred tools",
            semantic_query_override: None,
            history: &history,
            recent_tools: &recent_tools,
            executor: executor.clone(),
            registry: &registry,
            all_schemas: &all_schemas,
            valid_tool_names: &mut valid_tool_names,
            tool_health: &tool_health,
            restricted_tools: &mut restricted_tools,
            step_recorder: &mut step_recorder,
            assembly_start: Instant::now(),
            telem: PrepareTurnTelemetry {
                first_selection_report: &mut first_selection_report,
                first_budget_pressure: &mut first_budget_pressure,
                first_context_assembly_ms: &mut first_context_assembly_ms,
                all_selected_skills: &mut all_selected_skills,
                trace_collector: None,
            },
            is_plan_subtask: false,
            plan_subtask_id: None,
            timing_phases: false,
            prep_ui_phase: None,
            interaction_mode: TurnInteractionMode::NonInteractive,
            turn_policy: &mut turn_policy,
            session_turn: 1,
            denial_pressure: (0, 0),
            recent_rejections: Vec::new(),
            observability_hub: None,
            append_system_prompt: None,
            plan_mode_active: false,
        })
        .await;

        assert!(
            payload["edge_profile"][EDGE_PROFILE_KEY_DEFERRED_TOOL_NAMES]
                .as_array()
                .is_none_or(|names| names.is_empty()),
            "payload without a deferred prompt block must not carry deferred names: {payload}"
        );
        assert!(
            executor
                .current_activatable_tool_names_snapshot()
                .is_empty(),
            "stale activatable names must be cleared when no deferred manifest is rendered"
        );
    }

    #[tokio::test]
    async fn prepare_chat_turn_payload_does_not_advertise_unbound_deferred_runtime_tool() {
        use crate::edge_tools::ToolExecutor;
        use astra_pipeline::step_recorder::StepRecorder;
        use astra_runtime::{
            tool_registry::ToolRegistry,
            turn::chat_turn_explain_wire::{AgenticChatExplainFlags, AgenticExplainUiMode},
        };
        use astra_turn_core::{
            interaction_types::TurnInteractionPolicy, tool_health::ToolHealthTracker,
        };
        use std::{collections::HashSet, sync::Arc, time::Instant};

        let temp_dir = tempfile::tempdir().unwrap();
        let all_schemas = vec![schema("tool_search"), schema("agent_fanout")];
        let registry = ToolRegistry::new(all_schemas.clone()).with_schema_budget(1);
        let executor = Arc::new(ToolExecutor::new(temp_dir.path()));

        let messages =
            vec![json!({"role": "user", "content": "delegate review with parallel agents"})];
        let history: Vec<(String, String)> = Vec::new();
        let recent_tools: Vec<String> = Vec::new();
        let mut restricted_tools = HashSet::new();
        let mut valid_tool_names = HashSet::new();
        let mut step_recorder = StepRecorder::new("test-user", "session-1", "task-1");
        let tool_health = ToolHealthTracker::default();
        let mut turn_policy = TurnInteractionPolicy::default();
        let mut first_selection_report = None;
        let mut first_budget_pressure = 0.0;
        let mut first_context_assembly_ms = None;
        let mut all_selected_skills = Vec::new();

        let payload = prepare_chat_turn_payload(PrepareChatTurnRequest {
            completion_checks: None,
            cli_context: None,
            tool_surface_config: &Default::default(),
            messages: &messages,
            runtime_required_texts: &[],
            runtime_volatile_texts: &[],
            runtime_volatile_injections: &[],
            ephemeral_prefix: None,
            current_session_id: Some("session-1"),
            offering_id: None,
            model: None,
            context_window_tokens: 200_000,
            effective_input_budget_tokens: 200_000,
            explain: AgenticChatExplainFlags::from_explain_ui_mode(AgenticExplainUiMode::Off),
            project_root: temp_dir.path(),
            message: "delegate review with parallel agents",
            parts: &[],
            user_intent: "delegate review with parallel agents",
            semantic_query_override: None,
            history: &history,
            recent_tools: &recent_tools,
            executor: executor.clone(),
            registry: &registry,
            all_schemas: &all_schemas,
            valid_tool_names: &mut valid_tool_names,
            tool_health: &tool_health,
            restricted_tools: &mut restricted_tools,
            step_recorder: &mut step_recorder,
            assembly_start: Instant::now(),
            telem: PrepareTurnTelemetry {
                first_selection_report: &mut first_selection_report,
                first_budget_pressure: &mut first_budget_pressure,
                first_context_assembly_ms: &mut first_context_assembly_ms,
                all_selected_skills: &mut all_selected_skills,
                trace_collector: None,
            },
            is_plan_subtask: false,
            plan_subtask_id: None,
            timing_phases: false,
            prep_ui_phase: None,
            interaction_mode: TurnInteractionMode::NonInteractive,
            turn_policy: &mut turn_policy,
            session_turn: 1,
            denial_pressure: (0, 0),
            recent_rejections: Vec::new(),
            observability_hub: None,
            append_system_prompt: None,
            plan_mode_active: false,
        })
        .await;

        assert!(
            payload["edge_profile"][EDGE_PROFILE_KEY_DEFERRED_TOOL_NAMES]
                .as_array()
                .is_none_or(|names| names.is_empty()),
            "payload must not advertise a deferred runtime tool that local tool_search cannot activate: {payload}"
        );
        assert!(
            executor
                .current_activatable_tool_names_snapshot()
                .is_empty(),
            "executor activatable set must agree with the payload deferred manifest"
        );
        let search = executor
            .execute("tool_search", &json!({"names":["agent_fanout"]}))
            .await;
        let search_json: Value = serde_json::from_str(&search).unwrap();
        assert!(
            search_json["matches"].as_array().unwrap().is_empty(),
            "tool_search must not resolve unbound agent_fanout: {search_json}"
        );
    }

    #[tokio::test]
    async fn prepare_chat_turn_payload_does_not_put_unbound_runtime_tool_in_tools_array() {
        use crate::edge_tools::ToolExecutor;
        use astra_pipeline::step_recorder::StepRecorder;
        use astra_runtime::{
            tool_registry::ToolRegistry,
            turn::chat_turn_explain_wire::{AgenticChatExplainFlags, AgenticExplainUiMode},
        };
        use astra_turn_core::{
            interaction_types::TurnInteractionPolicy, tool_health::ToolHealthTracker,
        };
        use std::{collections::HashSet, sync::Arc, time::Instant};

        let temp_dir = tempfile::tempdir().unwrap();
        let all_schemas = vec![schema("tool_search"), schema("agent_fanout")];
        let registry = ToolRegistry::new(all_schemas.clone()).with_schema_budget(1);
        let executor = Arc::new(ToolExecutor::new(temp_dir.path()));
        executor.debug_stage_pending_round_tool_boost_for_test(&["agent_fanout"]);

        let messages = vec![json!({"role": "user", "content": "fan out this work"})];
        let history: Vec<(String, String)> = Vec::new();
        let recent_tools: Vec<String> = Vec::new();
        let mut restricted_tools = HashSet::new();
        let mut valid_tool_names = HashSet::new();
        let mut step_recorder = StepRecorder::new("test-user", "session-1", "task-1");
        let tool_health = ToolHealthTracker::default();
        let mut turn_policy = TurnInteractionPolicy::default();
        let mut first_selection_report = None;
        let mut first_budget_pressure = 0.0;
        let mut first_context_assembly_ms = None;
        let mut all_selected_skills = Vec::new();

        let payload = prepare_chat_turn_payload(PrepareChatTurnRequest {
            completion_checks: None,
            cli_context: None,
            tool_surface_config: &Default::default(),
            messages: &messages,
            runtime_required_texts: &[],
            runtime_volatile_texts: &[],
            runtime_volatile_injections: &[],
            ephemeral_prefix: None,
            current_session_id: Some("session-1"),
            offering_id: None,
            model: None,
            context_window_tokens: 200_000,
            effective_input_budget_tokens: 200_000,
            explain: AgenticChatExplainFlags::from_explain_ui_mode(AgenticExplainUiMode::Off),
            project_root: temp_dir.path(),
            message: "fan out this work",
            parts: &[],
            user_intent: "fan out this work",
            semantic_query_override: None,
            history: &history,
            recent_tools: &recent_tools,
            executor: executor.clone(),
            registry: &registry,
            all_schemas: &all_schemas,
            valid_tool_names: &mut valid_tool_names,
            tool_health: &tool_health,
            restricted_tools: &mut restricted_tools,
            step_recorder: &mut step_recorder,
            assembly_start: Instant::now(),
            telem: PrepareTurnTelemetry {
                first_selection_report: &mut first_selection_report,
                first_budget_pressure: &mut first_budget_pressure,
                first_context_assembly_ms: &mut first_context_assembly_ms,
                all_selected_skills: &mut all_selected_skills,
                trace_collector: None,
            },
            is_plan_subtask: false,
            plan_subtask_id: None,
            timing_phases: false,
            prep_ui_phase: None,
            interaction_mode: TurnInteractionMode::NonInteractive,
            turn_policy: &mut turn_policy,
            session_turn: 1,
            denial_pressure: (0, 0),
            recent_rejections: Vec::new(),
            observability_hub: None,
            append_system_prompt: None,
            plan_mode_active: false,
        })
        .await;

        let edge_tool_names: HashSet<String> = payload["edge_tools"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|schema| schema["function"]["name"].as_str())
            .map(ToString::to_string)
            .collect();
        assert!(
            !edge_tool_names.contains("agent_fanout"),
            "tools[] must not advertise a runtime-gated tool without a connected runtime: {payload}"
        );
        assert!(
            !valid_tool_names.contains("agent_fanout"),
            "validator must mirror the filtered tools[] surface"
        );
    }

    #[tokio::test]
    async fn prepare_chat_turn_payload_excludes_legacy_task_context() {
        use crate::edge_tools::ToolExecutor;
        use astra_pipeline::step_recorder::StepRecorder;
        use astra_runtime::{
            tool_registry::ToolRegistry,
            turn::chat_turn_explain_wire::{AgenticChatExplainFlags, AgenticExplainUiMode},
        };
        use astra_turn_core::{
            interaction_types::TurnInteractionPolicy, tool_health::ToolHealthTracker,
        };
        use std::{collections::HashSet, sync::Arc, time::Instant};

        let temp_dir = tempfile::tempdir().unwrap();
        let all_schemas = vec![schema("bash")];
        let registry = ToolRegistry::new(all_schemas.clone()).with_schema_budget(100);
        let executor = Arc::new(ToolExecutor::new(temp_dir.path()));
        let messages = vec![json!({"role": "user", "content": "fix the bug"})];
        let history: Vec<(String, String)> = Vec::new();
        let recent_tools: Vec<String> = Vec::new();
        let mut restricted_tools = HashSet::new();
        let mut valid_tool_names = HashSet::new();
        let mut step_recorder = StepRecorder::new("test-user", "session-1", "task-1");
        let tool_health = ToolHealthTracker::default();
        let mut turn_policy = TurnInteractionPolicy::default();
        let mut first_selection_report = None;
        let mut first_budget_pressure = 0.0;
        let mut first_context_assembly_ms = None;
        let mut all_selected_skills = Vec::new();

        let payload = prepare_chat_turn_payload(PrepareChatTurnRequest {
            completion_checks: None,
            cli_context: None,
            tool_surface_config: &Default::default(),
            messages: &messages,
            runtime_required_texts: &[],
            runtime_volatile_texts: &[],
            runtime_volatile_injections: &[],
            ephemeral_prefix: None,
            current_session_id: Some("session-1"),
            offering_id: None,
            model: None,
            context_window_tokens: 200_000,
            effective_input_budget_tokens: 200_000,
            explain: AgenticChatExplainFlags::from_explain_ui_mode(AgenticExplainUiMode::Off),
            project_root: temp_dir.path(),
            message: "fix the bug",
            parts: &[],
            user_intent: "fix the bug",
            semantic_query_override: None,
            history: &history,
            recent_tools: &recent_tools,
            executor,
            registry: &registry,
            all_schemas: &all_schemas,
            valid_tool_names: &mut valid_tool_names,
            tool_health: &tool_health,
            restricted_tools: &mut restricted_tools,
            step_recorder: &mut step_recorder,
            assembly_start: Instant::now(),
            telem: PrepareTurnTelemetry {
                first_selection_report: &mut first_selection_report,
                first_budget_pressure: &mut first_budget_pressure,
                first_context_assembly_ms: &mut first_context_assembly_ms,
                all_selected_skills: &mut all_selected_skills,
                trace_collector: None,
            },
            is_plan_subtask: false,
            plan_subtask_id: None,
            timing_phases: false,
            prep_ui_phase: None,
            interaction_mode: TurnInteractionMode::NonInteractive,
            turn_policy: &mut turn_policy,
            session_turn: 1,
            denial_pressure: (0, 0),
            recent_rejections: Vec::new(),
            observability_hub: None,
            append_system_prompt: None,
            plan_mode_active: false,
        })
        .await;

        assert!(payload["edge_profile"].get("task_context_text").is_none());
    }
}

// Note: Environment variable parsing tests for `chat_turn_timing_stderr_enabled` were removed
// because unsafe `std::env::set_var` is unsound in multi-threaded programs. The function's
// logic is trivial (pattern matching on env var values) and not worth testing with unsafe code.
