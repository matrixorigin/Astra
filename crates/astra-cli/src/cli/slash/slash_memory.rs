use crate::cli::surface::health_status_surface::health_status_icon;
use crate::cli::{cli_config::cli_utils::map_thin_err, session::session_runtime};
use astra_runtime::prompts;
use astra_services::session_artifact_store::SessionArtifactStore;
use crossterm::style::Stylize;

pub(crate) const MEMORY_BROWSE_QUERY: &str = "memory knowledge fact preference plan task note";
pub(crate) const MEMORY_BROWSE_TOP_K: usize = 50;
pub(crate) const MEMORY_STATS_TOP_K: usize = 200;
const SESSION_MEMORY_STATUS_TAIL_LIMIT: usize = 128;

const SECTION_DISPLAY_NAMES: &[(&str, &str)] = &[
    ("Active Goals", "🎯 Active Goals"),
    ("Pending Todos", "📌 Pending Todos"),
    ("Completed", "✅ Completed"),
    ("L0 Critical", "🔒 Critical (L0)"),
    ("L1 Important", "📝 Important (L1)"),
    ("Learnings", "💡 Learnings"),
    ("L2 Contextual", "📋 Context (L2)"),
];

/// When the primary `SECTION_DISPLAY_NAMES` yield at least one populated
/// section, these are skipped — fallback sections only appear when the body
/// has *no* primary-section content at all. This keeps the compact TUI view
/// focused on actionable state while still showing context when that's the
/// only available information.
const FALLBACK_SECTION_DISPLAY_NAMES: &[(&str, &str)] = &[
    ("Task Specification", "🧭 Task Specification"),
    ("Current State", "📍 Current State"),
    ("Workflow", "🛠 Workflow"),
    ("Files and Functions", "📂 Files & Functions"),
    ("Errors & Corrections", "⚠ Errors & Corrections"),
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SessionMemoryRecord {
    pub(crate) memory_id: String,
    pub(crate) summary: Option<String>,
    pub(crate) body: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SessionMemoryStatusHint {
    pub(crate) summary: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SessionMemorySurfaceStatus {
    pub(crate) snapshot: String,
    pub(crate) snapshot_provenance: Option<String>,
    pub(crate) extraction: Option<String>,
    pub(crate) prompt_injection: Option<String>,
    pub(crate) repository_prompt_memories: Option<String>,
    pub(crate) user_preferences: Option<String>,
    pub(crate) remote_sync: Option<String>,
    pub(crate) last_local_refresh_at: Option<String>,
    pub(crate) stable_memory_epoch: Option<u32>,
}

fn confirmed_memory_purge_notice(body: &str, memory_id: &str) -> Result<String, String> {
    let receipt: serde_json::Value = serde_json::from_str(body)
        .map_err(|error| format!("Purge returned an invalid receipt: {error}"))?;
    let status = receipt
        .get("status")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("unknown");
    let deleted = receipt
        .get("deleted_count")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(0);
    let unresolved = receipt
        .get("unresolved_count")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(1);
    if status == "completed" && deleted == 1 && unresolved == 0 {
        return Ok(format!("Forgot memory {memory_id}"));
    }
    let message = receipt
        .get("message")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("the backend did not confirm this deletion");
    Err(format!("Memory was not confirmed deleted: {message}"))
}

/// Execute typed, one-shot commands without rebuilding shell-like arguments.
pub(crate) async fn execute_memory_command(
    api: &astra_thin_client::ThinClient,
    token: &str,
    command: Option<crate::cli::cli_config::cli_args::MemorySubcommand>,
) -> Result<(), String> {
    use crate::cli::cli_config::cli_args::{
        DEFAULT_MEMORY_LIST_LIMIT, MemoryListArgs, MemorySubcommand,
    };
    match command.unwrap_or(MemorySubcommand::List(MemoryListArgs {
        memory_type: None,
        limit: DEFAULT_MEMORY_LIST_LIMIT,
        cursor: None,
    })) {
        MemorySubcommand::List(args) => {
            #[derive(serde::Deserialize)]
            struct MemoryPage {
                items: Vec<serde_json::Value>,
                next_cursor: Option<String>,
            }
            let body = api
                .get_memory_list_text(
                    token,
                    args.limit,
                    args.memory_type.as_deref(),
                    args.cursor.as_deref(),
                )
                .await
                .map_err(|e| format!("Memory list failed: {}", map_thin_err(e)))?;
            let page: MemoryPage = serde_json::from_str(&body)
                .map_err(|e| format!("Invalid memory list response: {e}"))?;
            eprintln!(
                "{}",
                format_visible_memories(&page.items, "No memories found.")?
            );
            if let Some(cursor) = page.next_cursor {
                eprintln!(
                    "  More memories: rerun `astra memory list` with --cursor {cursor} and the same filters."
                );
            }
        }
        MemorySubcommand::Show(args) => {
            let path = astra_thin_client::paths::memory_expand(&args.memory_id)
                .ok_or("Invalid memory ID")?;
            let body = api
                .get_authed_path_text(token, &path)
                .await
                .map_err(|e| format!("Memory show failed: {}", map_thin_err(e)))?;
            let memory = parse_memory_detail(&body)?;
            if memory_result_id(&memory) != Some(args.memory_id.as_str()) {
                return Err("Memory details do not match the requested ID.".into());
            }
            print_memory_detail_value(&memory);
        }
        MemorySubcommand::Forget(args) => {
            let reason = args
                .reason
                .as_deref()
                .map(str::trim)
                .filter(|reason| !reason.is_empty())
                .unwrap_or("user requested astra memory forget");
            let payload = serde_json::json!({"memory_ids": [&args.memory_id], "reason": reason});
            let response = api
                .post_memory_purge_json(token, &payload)
                .await
                .map_err(|e| format!("Purge failed: {}", map_thin_err(e)))?;
            let status = response.status();
            let body = response
                .text()
                .await
                .map_err(|e| format!("Purge receipt read failed: {e}"))?;
            if !status.is_success() {
                return Err(format!(
                    "Purge failed: {}",
                    crate::cli::cli_config::cli_utils::read_api_error(status.as_u16(), &body)
                ));
            }
            if status == reqwest::StatusCode::ACCEPTED {
                return Err("Memory was not confirmed deleted: purge request accepted.".into());
            }
            eprintln!("{}", confirmed_memory_purge_notice(&body, &args.memory_id)?);
        }
        MemorySubcommand::Search(args) => {
            let top_k = astra_config::runtime_config::RuntimeConfig::load()
                .memory
                .retrieval_top_k;
            search_memories(api, token, &args.query.join(" "), top_k).await?;
        }
    }
    Ok(())
}

pub(crate) fn format_session_memory_response(
    summary: Option<&str>,
    body: &str,
    session_id: Option<&str>,
    status_hint: Option<&str>,
    surface_status: Option<&SessionMemorySurfaceStatus>,
) -> String {
    let mut out = String::new();
    let headline = summary
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .or_else(|| session_memory_headline_from_body(body))
        .unwrap_or_else(|| "Session memory".to_string());
    out.push_str(&headline);

    if let Some(sid) = session_id.filter(|sid| !sid.trim().is_empty()) {
        out.push_str(&format!("\nsession: {sid}"));
    }

    if let Some(status) = surface_status {
        let block = render_session_memory_surface_status(status);
        if !block.is_empty() {
            out.push_str("\n\n");
            out.push_str(&block);
        }
    }

    if body.trim().is_empty() {
        if let Some(hint) = status_hint.filter(|hint| !hint.trim().is_empty()) {
            out.push_str(&format!("\n\n{hint}"));
        } else {
            out.push_str("\n\nNo session memory yet.");
        }
        return out;
    }

    out.push('\n');
    append_section_block(&mut out, body, SECTION_DISPLAY_NAMES, 8);
    if !has_any_section(body, SECTION_DISPLAY_NAMES) {
        append_section_block(&mut out, body, FALLBACK_SECTION_DISPLAY_NAMES, 8);
    }
    out
}

pub(crate) fn render_session_memory_surface_status(status: &SessionMemorySurfaceStatus) -> String {
    let mut lines = vec![
        "Memory Status".to_string(),
        format!("- Current Session Snapshot: {}", status.snapshot),
    ];
    if let Some(provenance) = status.snapshot_provenance.as_deref() {
        lines.push(format!("- Snapshot Provenance: {provenance}"));
    }
    if let Some(ts) = status.last_local_refresh_at.as_deref() {
        lines.push(format!("- Last Local Refresh: {ts}"));
    }
    if let Some(extraction) = status.extraction.as_deref() {
        lines.push(format!("- Extraction Status: {extraction}"));
    }
    if let Some(injection) = status.prompt_injection.as_deref() {
        lines.push(format!("- Current Session Snapshot Injection: {injection}"));
    }
    if let Some(repo) = status.repository_prompt_memories.as_deref() {
        lines.push(format!("- Repository Memory Injection: {repo}"));
    }
    if let Some(preferences) = status.user_preferences.as_deref() {
        lines.push(format!("- User Preferences: {preferences}"));
    }
    if let Some(sync) = status.remote_sync.as_deref() {
        lines.push(format!("- Remote Sync: {sync}"));
    }
    if let Some(epoch) = status.stable_memory_epoch {
        lines.push(format!("- Stable Memory Epoch: {epoch}"));
    }
    lines.join("\n")
}

pub(crate) fn session_memory_surface_status(
    session_id: &str,
    record: Option<&SessionMemoryRecord>,
) -> SessionMemorySurfaceStatus {
    let metadata =
        astra_runtime::session_memory::runner::load_local_session_memory_metadata(session_id);
    let snapshot = match record {
        Some(record) if record.memory_id == "local-session-memory" => {
            "local current-session artifact".to_string()
        }
        Some(_) => "remote Memoria session memory".to_string(),
        None => metadata
            .as_ref()
            .and_then(|meta| meta.current_snapshot_source.as_deref())
            .map(|source| format!("not loaded (last writer: {source})"))
            .unwrap_or_else(|| "not available".to_string()),
    };
    let extraction = latest_session_memory_status_hint(session_id).map(|hint| hint.summary);
    let snapshot_provenance = metadata.as_ref().and_then(render_snapshot_provenance);
    let prompt_trace = latest_prompt_memory_trace(session_id);
    let prompt_injection = prompt_trace.as_ref().map(|trace| {
        let status = if trace.session_memory_present {
            "present"
        } else {
            "absent"
        };
        format!(
            "{status} on turn {}; {} tokens",
            trace.turn, trace.session_memory_tokens
        )
    });
    let repository_prompt_memories = prompt_trace.as_ref().map(|trace| {
        format!(
            "{} repository {} on turn {}",
            trace.repository_memory_count,
            if trace.repository_memory_count == 1 {
                "memory"
            } else {
                "memories"
            },
            trace.turn
        )
    });
    let user_preferences = prompt_trace.as_ref().and_then(|trace| {
        if trace.user_preferences_tokens == 0 {
            None
        } else {
            Some(format!(
                "{} prompt tokens on turn {}",
                trace.user_preferences_tokens, trace.turn
            ))
        }
    });
    let remote_sync = metadata
        .as_ref()
        .and_then(render_remote_sync_status)
        .or_else(|| {
            record
                .filter(|record| record.memory_id != "local-session-memory")
                .map(|_| "using remote Memoria snapshot".to_string())
        });
    SessionMemorySurfaceStatus {
        snapshot,
        snapshot_provenance,
        extraction,
        prompt_injection,
        repository_prompt_memories,
        user_preferences,
        remote_sync,
        last_local_refresh_at: metadata
            .as_ref()
            .and_then(|meta| meta.last_local_refresh_at.clone()),
        stable_memory_epoch: metadata
            .as_ref()
            .map(|meta| meta.stable_memory_epoch)
            .filter(|epoch| *epoch > 0),
    }
}

fn render_snapshot_provenance(
    metadata: &astra_runtime::session_memory::runner::SessionMemoryArtifactMetadata,
) -> Option<String> {
    let mut parts = Vec::new();
    if let Some(turn) = metadata.last_extracted_turn {
        parts.push(format!("turn {turn}"));
    }
    if let Some(source) = metadata
        .last_extraction_source
        .as_deref()
        .filter(|source| !source.trim().is_empty())
    {
        parts.push(format!("source {}", source.replace('_', " ")));
    }
    if let Some(writer) = metadata
        .current_snapshot_source
        .as_deref()
        .filter(|writer| !writer.trim().is_empty())
    {
        parts.push(format!("writer {}", writer.replace('_', " ")));
    }
    if let Some(model) = metadata
        .last_selector_model
        .as_deref()
        .filter(|model| !model.trim().is_empty())
    {
        parts.push(format!("selector {model}"));
    }
    if parts.is_empty() {
        None
    } else {
        Some(parts.join(" · "))
    }
}

fn render_remote_sync_status(
    metadata: &astra_runtime::session_memory::runner::SessionMemoryArtifactMetadata,
) -> Option<String> {
    let status = match metadata.last_remote_sync_status.as_deref()? {
        "memoria_pending" => "pending remote Memoria sync",
        "memoria_synced" => "Memoria sync complete",
        "memoria_failed" => "Memoria sync failed",
        other => other,
    };
    let when = metadata
        .last_remote_sync_at
        .as_deref()
        .map(|ts| format!(" at {ts}"))
        .unwrap_or_default();
    let detail = metadata
        .last_remote_sync_detail
        .as_deref()
        .filter(|detail| !detail.trim().is_empty())
        .map(|detail| format!(" ({detail})"))
        .unwrap_or_default();
    Some(format!("{status}{when}{detail}"))
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct PromptMemoryTraceStatus {
    turn: u32,
    session_memory_present: bool,
    session_memory_tokens: u64,
    repository_memory_count: usize,
    user_preferences_tokens: u64,
}

fn latest_prompt_memory_trace(session_id: &str) -> Option<PromptMemoryTraceStatus> {
    let events = astra_services::session_journal::read_journal_tail(
        session_id,
        SESSION_MEMORY_STATUS_TAIL_LIMIT,
    )
    .ok()?;
    events.iter().rev().find_map(|event| {
        if event.event_type
            != astra_services::session_journal::JournalEventType::ContextAssemblyRecorded
        {
            return None;
        }
        let trace = event.context_assembly_trace.as_ref()?;
        let system_prompt = trace.get("system_prompt")?;
        let session_memory = system_prompt.get("session_memory_injected");
        let repository_memory_count = system_prompt
            .get("repository_memories")
            .and_then(serde_json::Value::as_array)
            .map(|entries| entries.len())
            .unwrap_or(0);
        let user_preferences_tokens = system_prompt
            .get("user_preferences_tokens")
            .and_then(serde_json::Value::as_u64)
            .unwrap_or(0);
        Some(PromptMemoryTraceStatus {
            turn: event.turn.unwrap_or(0),
            session_memory_present: session_memory.is_some_and(|value| !value.is_null()),
            session_memory_tokens: session_memory
                .and_then(|value| value.get("tokens"))
                .and_then(serde_json::Value::as_u64)
                .unwrap_or(0),
            repository_memory_count,
            user_preferences_tokens,
        })
    })
}

fn select_session_memory_record(
    payload: &serde_json::Value,
    session_id: &str,
) -> Option<SessionMemoryRecord> {
    payload
        .get("memories")
        .and_then(serde_json::Value::as_array)
        .or_else(|| payload.as_array())
        .into_iter()
        .flatten()
        .filter_map(|entry| {
            serde_json::from_value::<astra_runtime::turn::cloud::memoria_compact::MemoriaMemory>(
                entry.clone(),
            )
            .ok()
        })
        .find_map(|memory| {
            let summary = prompts::memory_proto::MemoryEntry::parse(&memory.content)
                .map(|entry| entry.compact_view().trim().to_string())
                .filter(|summary| !summary.is_empty());
            astra_runtime::session_memory::runner::decode_session_memory_entry(
                &memory.content,
                session_id,
            )
            .map(|body| SessionMemoryRecord {
                memory_id: memory.memory_id,
                summary,
                body,
            })
        })
}

fn parse_session_memory_status_hint_from_journal_text(
    journal_text: &str,
) -> Option<SessionMemoryStatusHint> {
    let mut latest: Option<SessionMemoryStatusHint> = None;

    for line in journal_text.lines() {
        let Ok(event) = serde_json::from_str::<serde_json::Value>(line) else {
            continue;
        };
        if event.get("type").and_then(serde_json::Value::as_str)
            != Some("session_memory_extraction")
        {
            continue;
        }
        let Some(metadata) = event.get("metadata").and_then(serde_json::Value::as_object) else {
            continue;
        };
        let Some(outcome) = metadata.get("outcome").and_then(serde_json::Value::as_str) else {
            continue;
        };
        let turn = event
            .get("turn")
            .and_then(serde_json::Value::as_u64)
            .map(|turn| format!("turn {turn}"))
            .unwrap_or_else(|| "recent turn".to_string());
        match outcome {
            "extracted" => {
                let source = metadata
                    .get("source")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("background");
                latest = Some(SessionMemoryStatusHint {
                    summary: format!(
                        "Latest extraction completed on {turn} via {}. If this view is still empty, the snapshot may still be loading.",
                        humanize_session_memory_source(source)
                    ),
                });
            }
            "errored" => {
                let reason = metadata
                    .get("reason")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("unknown_error");
                let detail = metadata
                    .get("persist_detail")
                    .or_else(|| metadata.get("llm_detail"))
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("");
                latest = Some(SessionMemoryStatusHint {
                    summary: humanize_session_memory_error(turn.as_str(), reason, detail),
                });
            }
            "skipped" => {
                let reason = metadata
                    .get("reason")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("unknown_skip");
                latest = Some(SessionMemoryStatusHint {
                    summary: humanize_session_memory_skip(turn.as_str(), reason),
                });
            }
            _ => {}
        }
    }

    latest
}

fn humanize_session_memory_source(source: &str) -> &'static str {
    match source {
        "llm" => "the background extractor",
        "rule_fallback" => "the fallback extractor",
        _ => "the extractor",
    }
}

fn humanize_session_memory_error(turn: &str, reason: &str, detail: &str) -> String {
    let reason_text = match reason {
        "llm_timeout" => "timed out while generating session memory",
        "llm_error" => "hit a model error while generating session memory",
        "empty_response" => "returned an empty session-memory update",
        "purge_failed" => "could not replace the previous session-memory snapshot",
        "write_failed" => "could not store the new session-memory snapshot",
        _ => "failed while updating session memory",
    };
    if detail.is_empty() {
        format!("Latest extraction on {turn} {reason_text}.")
    } else {
        format!("Latest extraction on {turn} {reason_text}: {detail}.")
    }
}

fn humanize_session_memory_skip(turn: &str, reason: &str) -> String {
    match reason {
        "in_flight" => format!(
            "Session memory extraction was already running before {turn}, so this turn did not start a duplicate run."
        ),
        "no_growth" => format!(
            "Session memory was not refreshed on {turn} because the conversation had not changed enough since the last snapshot."
        ),
        "already_current" => format!(
            "Session memory already contains a durable snapshot through {turn}, so a duplicate extraction was not started."
        ),
        "selector_cooldown" => format!(
            "Session memory was not refreshed on {turn} because the extractor model is cooling down after a recent failure."
        ),
        "memoria_unhealthy" => format!(
            "Session memory was not refreshed on {turn} because the memory backend is temporarily unhealthy."
        ),
        "no_session_id" => {
            format!("Session memory could not start on {turn} because no session id was available.")
        }
        _ => format!("Session memory was skipped on {turn}."),
    }
}

pub(crate) fn latest_session_memory_status_hint(
    session_id: &str,
) -> Option<SessionMemoryStatusHint> {
    let events = astra_services::session_journal::read_journal_tail(
        session_id,
        SESSION_MEMORY_STATUS_TAIL_LIMIT,
    )
    .ok()?;
    let journal = events
        .into_iter()
        .filter_map(|event| serde_json::to_string(&event).ok())
        .collect::<Vec<_>>()
        .join("\n");
    parse_session_memory_status_hint_from_journal_text(&journal)
}

pub(crate) async fn load_current_session_memory(
    api: &astra_thin_client::ThinClient,
    token: &str,
    session_id: &str,
) -> Result<Option<SessionMemoryRecord>, String> {
    if let Some(record) = load_local_session_memory(session_id) {
        return Ok(Some(record));
    }

    match load_remote_session_memory(api, token, session_id).await {
        Ok(record) => Ok(record.or_else(|| load_local_session_memory(session_id))),
        Err(error) => load_local_session_memory(session_id).map(Some).ok_or(error),
    }
}

/// Load only the remote session snapshot. Callers that can use a local
/// artifact without authentication should check it before entering this
/// network path; the CLI wrapper above still reconciles a concurrent local
/// write after a remote attempt.
pub(crate) async fn load_remote_session_memory(
    api: &astra_thin_client::ThinClient,
    token: &str,
    session_id: &str,
) -> Result<Option<SessionMemoryRecord>, String> {
    const SESSION_MEMORY_TOP_K: usize = 64;
    let typed_payload = serde_json::json!({
        "query": astra_runtime::session_memory::runner::SESSION_MEMORY_PREFIX,
        "top_k": SESSION_MEMORY_TOP_K,
        "session_id": session_id,
        "session_scope": "only",
        "memory_types": [astra_runtime::session_memory::runner::SESSION_MEMORY_MEMORIA_TYPE],
    });
    if let Ok(response) = api.post_memory_retrieve_json(token, &typed_payload).await {
        let status = response.status();
        if status.is_success() {
            let payload: serde_json::Value = response
                .json()
                .await
                .map_err(|error| format!("memory retrieve parse failed: {error}"))?;
            if let Some(record) = select_session_memory_record(&payload, session_id) {
                return Ok(Some(record));
            }
        }
    }
    let fallback_payload = serde_json::json!({
        "query": astra_runtime::session_memory::runner::SESSION_MEMORY_PREFIX,
        "top_k": SESSION_MEMORY_TOP_K,
        "session_id": session_id,
        "session_scope": "only",
    });
    let response = match api
        .post_memory_retrieve_json(token, &fallback_payload)
        .await
    {
        Ok(response) => response,
        Err(error) => return Err(format!("memory retrieve failed: {error}")),
    };
    let status = response.status();
    let payload: serde_json::Value = response
        .json()
        .await
        .map_err(|error| format!("memory retrieve parse failed: {error}"))?;
    if !status.is_success() {
        return Err(format!("memory retrieve failed ({status})"));
    }
    Ok(select_session_memory_record(&payload, session_id))
}

pub(crate) fn load_local_session_memory(session_id: &str) -> Option<SessionMemoryRecord> {
    let path = astra_services::local_session_artifact_store()
        .session_path(session_id, "session-memory.md")
        .ok()?;
    let body = std::fs::read_to_string(path).ok()?;
    let trimmed = body.trim();
    if trimmed.is_empty() {
        return None;
    }
    Some(SessionMemoryRecord {
        memory_id: "local-session-memory".to_string(),
        summary: session_memory_headline_from_body(trimmed),
        body: trimmed.to_string(),
    })
}

fn session_memory_headline_from_body(body: &str) -> Option<String> {
    [
        "Current State",
        "Active Goals",
        "Task Specification",
        "Session Title",
    ]
    .into_iter()
    .find_map(|section| {
        extract_md_section(body, section).and_then(|content| {
            content
                .lines()
                .map(str::trim)
                .find(|line| !line.is_empty())
                .map(str::to_string)
        })
    })
}

fn has_any_section(body: &str, sections: &[(&str, &str)]) -> bool {
    sections.iter().any(|(section_name, _)| {
        extract_md_section(body, section_name)
            .map(|content| !content.trim().is_empty())
            .unwrap_or(false)
    })
}

fn append_section_block(
    out: &mut String,
    body: &str,
    sections: &[(&str, &str)],
    per_section_limit: usize,
) {
    for (section_name, label) in sections {
        if let Some(content) = extract_md_section(body, section_name) {
            let trimmed = content.trim();
            if trimmed.is_empty() {
                continue;
            }
            out.push_str(&format!("\n\n{label}"));
            let lines: Vec<&str> = trimmed.lines().collect();
            for line in lines.iter().take(per_section_limit) {
                out.push_str(&format!("\n{line}"));
            }
            if lines.len() > per_section_limit {
                out.push_str(&format!(
                    "\n… {} more lines",
                    lines.len() - per_section_limit
                ));
            }
        }
    }
}

pub(crate) async fn load_current_session_memory_body_with_profile(
    api: &astra_thin_client::ThinClient,
    profile: Option<&str>,
    session_id: &str,
) -> Option<String> {
    let token = session_runtime::fresh_access_token(api, profile).await?;
    load_current_session_memory(api, &token, session_id)
        .await
        .ok()
        .flatten()
        .map(|record| record.body)
}

/// Extract a `## SectionName` block from a markdown string.
/// Returns content between the header and the next `##` header (exclusive).
fn extract_md_section(md: &str, section_name: &str) -> Option<String> {
    let (content_start, section_end) = find_md_section_bounds(md, section_name)?;
    sanitize_md_section_content(&md[content_start..section_end])
}

fn sanitize_md_section_content(content: &str) -> Option<String> {
    let section_body = content.trim();
    if section_body.is_empty()
        || (section_body.starts_with("<!--")
            && section_body.ends_with("-->")
            && section_body.matches("-->").count() == 1)
    {
        return None;
    }
    let stripped = if section_body.starts_with("<!--") {
        match section_body.find("-->") {
            Some(after_comment) => section_body[after_comment + 3..].trim(),
            None => section_body,
        }
    } else {
        section_body
    };
    (!stripped.is_empty()).then(|| stripped.to_string())
}

fn find_md_section_bounds(md: &str, section_name: &str) -> Option<(usize, usize)> {
    let mut offset = 0usize;
    let mut content_start = None;
    let mut active_fence: Option<&'static str> = None;

    for line in md.split_inclusive('\n') {
        let trimmed = line.trim_end_matches(['\r', '\n']);
        let heading = if active_fence.is_none() {
            markdown_h2_heading(trimmed)
        } else {
            None
        };

        if let Some(start) = content_start {
            if heading.is_some() {
                return Some((start, offset));
            }
        } else if heading == Some(section_name) {
            content_start = Some(offset + line.len());
        }

        update_fenced_code_block_state(trimmed, &mut active_fence);
        offset += line.len();
    }

    content_start.map(|start| (start, md.len()))
}

fn markdown_h2_heading(line: &str) -> Option<&str> {
    line.strip_prefix("## ").map(str::trim)
}

fn update_fenced_code_block_state(line: &str, active_fence: &mut Option<&'static str>) {
    let trimmed = line.trim_start();
    for fence in ["```", "~~~"] {
        if trimmed.starts_with(fence) {
            match *active_fence {
                Some(active) if active == fence => *active_fence = None,
                None => *active_fence = Some(fence),
                _ => {}
            }
            break;
        }
    }
}

// ──────────────────────────────────────────────────────────────────────────────
// Memory display helpers
// ──────────────────────────────────────────────────────────────────────────────

/// Returns true if the memory content is an internal session-snapshot entry
/// that should be hidden from general list/search output.
pub(crate) fn is_session_proto(content: &str) -> bool {
    let trimmed = content.trim_start();
    trimmed.starts_with("[@session/memory]") || trimmed.starts_with("[@session/active]")
}

pub(crate) fn memory_result_id(m: &serde_json::Value) -> Option<&str> {
    m.get("id")
        .or_else(|| m.get("memory_id"))
        .and_then(|v| v.as_str())
        .filter(|id| !id.trim().is_empty())
}

/// Build a short one-line display string for a raw memory JSON object.
pub(crate) fn format_memory_entry_line(m: &serde_json::Value) -> String {
    let content = m.get("content").and_then(|v| v.as_str()).unwrap_or("?");
    if let Some(entry) = prompts::memory_proto::MemoryEntry::parse(content) {
        entry.display_line()
    } else {
        let mtype = m.get("memory_type").and_then(|v| v.as_str()).unwrap_or("?");
        let preview: String = content
            .lines()
            .next()
            .unwrap_or("")
            .chars()
            .take(80)
            .collect();
        format!("[{mtype}] {preview}")
    }
}

async fn search_memories(
    api: &astra_thin_client::ThinClient,
    token: &str,
    query: &str,
    top_k: u32,
) -> Result<(), String> {
    let query = query.trim();
    if query.is_empty() {
        return Err("Memory search requires a non-empty query.".into());
    }
    let body = api
        .post_bearer_path_json_text(
            token,
            astra_thin_client::paths::MEMORY_SEARCH,
            &serde_json::json!({"query":query,"top_k":top_k}),
        )
        .await
        .map_err(|e| format!("Memory search failed: {}", map_thin_err(e)))?;
    let items: Vec<serde_json::Value> =
        serde_json::from_str(&body).map_err(|e| format!("Invalid memory search response: {e}"))?;
    eprintln!(
        "{}",
        format_visible_memories(&items, &format!("No results for {query:?}"))?
    );
    Ok(())
}

fn format_visible_memories(
    items: &[serde_json::Value],
    empty_message: &str,
) -> Result<String, String> {
    let mut lines = Vec::new();
    for item in items {
        if is_session_proto(item.get("content").and_then(|v| v.as_str()).unwrap_or("")) {
            continue;
        }
        let id = memory_result_id(item).ok_or("Memory service returned a record without an ID")?;
        lines.push(format!(
            "  {}. {}  {id}",
            lines.len() + 1,
            format_memory_entry_line(item)
        ));
    }
    let hidden = items.len() - lines.len();
    if items.is_empty() {
        lines.push(format!("  {empty_message}"));
    }
    if hidden > 0 {
        lines.push(format!("  ({hidden} session entries hidden)"));
    }
    Ok(lines.join("\n"))
}

fn parse_memory_detail(body: &str) -> Result<serde_json::Value, String> {
    let memory: serde_json::Value =
        serde_json::from_str(body).map_err(|e| format!("Invalid memory details: {e}"))?;
    if memory.is_null() {
        return Err("Memory not found.".into());
    }
    if memory_result_id(&memory).is_none() {
        return Err("Memory details are missing an ID.".into());
    }
    if !memory
        .get("content")
        .is_some_and(|content| content.is_string())
    {
        return Err("Memory details are missing content.".into());
    }
    Ok(memory)
}

fn print_memory_detail_value(m: &serde_json::Value) {
    let id = memory_result_id(m).unwrap_or("?");
    let mtype = m.get("memory_type").and_then(|v| v.as_str()).unwrap_or("?");
    let content = m.get("content").and_then(|v| v.as_str()).unwrap_or("?");
    let created = m.get("created_at").and_then(|v| v.as_str()).unwrap_or("");
    let tags: Vec<&str> = m
        .get("tags")
        .and_then(|v| v.as_array())
        .map(|a| a.iter().filter_map(|t| t.as_str()).collect())
        .unwrap_or_default();

    eprintln!("\n  Memory  {}", id.magenta());
    eprintln!("  {}", "─".repeat(50).dim());
    eprintln!("  {:<12}  {mtype}", "type".dim());
    if !created.is_empty() {
        eprintln!("  {:<12}  {created}", "created".dim());
    }
    if !tags.is_empty() {
        eprintln!("  {:<12}  {}", "tags".dim(), tags.join(", "));
    }
    eprintln!("  {}", "─".repeat(50).dim());
    for line in content.lines() {
        eprintln!("  {line}");
    }
    eprintln!();
}

pub(crate) fn memory_health_lines(body: &str) -> Vec<String> {
    if body.trim().is_empty() {
        return vec!["  Memory health returned an empty response.".to_string()];
    }
    match serde_json::from_str::<serde_json::Value>(body) {
        Ok(v) => {
            let mut lines = vec![
                String::new(),
                "  Memory Health".to_string(),
                format!("  {}", "─".repeat(50)),
            ];
            let status = v.get("status").and_then(|v| v.as_str()).unwrap_or("ok");
            let icon = health_status_icon(status);
            lines.push(format!("  {icon} {status}"));
            if let Some(total) = v
                .get("total_memories")
                .or_else(|| v.get("total"))
                .and_then(|v| v.as_u64())
            {
                lines.push(format!("  total memories:        {total}"));
            }
            if let Some(gc) = v
                .get("last_gc")
                .or_else(|| v.get("last_consolidation"))
                .and_then(|v| v.as_str())
            {
                lines.push(format!("  last consolidation:    {gc}"));
            }
            if let Some(q) = v.get("quarantined").and_then(|v| v.as_u64()) {
                if q > 0 {
                    lines.push(format!("  quarantined:           {q}"));
                }
            }
            lines.push(String::new());
            lines
        }
        Err(_) => vec![format!("  {}", body.trim())],
    }
}

pub(crate) fn memory_stats_lines(arr: &[serde_json::Value]) -> Vec<String> {
    const TYPE_ORDER: &[(&str, &str)] = &[
        ("semantic", "Semantic"),
        ("profile", "Profile"),
        ("procedural", "Procedural"),
        ("episodic", "Episodic"),
        ("working", "Working"),
    ];
    let mut session_count = 0usize;
    let mut counts = [0usize; 5];
    for m in arr {
        let content = m.get("content").and_then(|v| v.as_str()).unwrap_or("");
        if is_session_proto(content) {
            session_count += 1;
            continue;
        }
        let mtype = m
            .get("memory_type")
            .and_then(|v| v.as_str())
            .unwrap_or("semantic");
        let idx = TYPE_ORDER
            .iter()
            .position(|(k, _)| *k == mtype)
            .unwrap_or(0);
        counts[idx] += 1;
    }
    let total: usize = counts.iter().sum();
    let mut lines = vec![
        String::new(),
        "  Memory Stats".to_string(),
        format!("  {}", "─".repeat(30)),
    ];
    for (i, (_, label)) in TYPE_ORDER.iter().enumerate() {
        if counts[i] > 0 {
            lines.push(format!("  {label:<16}  {}", counts[i]));
        }
    }
    if session_count > 0 {
        lines.push(format!("  {:<16}  {} (hidden)", "Session:", session_count));
    }
    lines.push(format!("  {}", "─".repeat(30)));
    lines.push(format!("  {:<16}  {}", "Total:", total));
    lines.push(String::new());
    lines
}

#[cfg(test)]
mod tests {
    use super::{
        SessionMemorySurfaceStatus, confirmed_memory_purge_notice, extract_md_section,
        format_session_memory_response, is_session_proto, load_current_session_memory,
        load_local_session_memory, memory_health_lines, memory_result_id,
        parse_session_memory_status_hint_from_journal_text, sanitize_md_section_content,
        select_session_memory_record, session_memory_headline_from_body,
    };
    use astra_services::SessionArtifactStore;

    #[test]
    fn visible_memory_output_hides_session_records_and_preserves_full_ids() {
        use serde_json::json;
        let items = [
            json!({"content":"[@session/memory] internal snapshot"}),
            json!({"content":"[@session/active] internal state"}),
            json!({"memory_id":"0123456789abcdef","memory_type":"semantic","content":"visible"}),
        ];
        assert_eq!(
            super::format_visible_memories(&items, "Empty").unwrap(),
            "  1. [semantic] visible  0123456789abcdef\n  (2 session entries hidden)"
        );
        assert_eq!(
            super::format_visible_memories(&items[..2], "Empty").unwrap(),
            "  (2 session entries hidden)"
        );
        assert!(super::format_visible_memories(&[json!({"content":"no id"})], "Empty").is_err());
    }

    #[test]
    fn memory_health_lines_uses_shared_health_icon_semantics() {
        let lines = memory_health_lines(r#"{"status":"healthy","total_memories":3}"#);
        let rendered = lines.join("\n");
        assert!(rendered.contains("✓ healthy"), "{rendered}");

        let degraded = memory_health_lines(r#"{"status":"degraded","total_memories":3}"#);
        let rendered = degraded.join("\n");
        assert!(rendered.contains("⚠ degraded"), "{rendered}");
    }

    #[test]
    fn session_memory_response_preserves_populated_sections_and_hides_templates() {
        let cases = [
            ("", vec!["No session memory yet."], vec![]),
            (
                "## L0 Critical\n- Goal: fix auth module\n",
                vec!["fix auth module"],
                vec!["📝 Important (L1)", "📋 Context (L2)"],
            ),
            (
                "## Active Goals\n- Refactor memory\n\n## Pending Todos\n- Write tests\n\n## Completed\n- Scaffold done\n",
                vec!["Refactor memory", "Write tests", "Scaffold done"],
                vec![],
            ),
            (
                "## Active Goals\n<!-- Current goals explicitly stated by the user or assistant. Do NOT invent goals. -->\n\n## Pending Todos\n- real todo\n",
                vec!["📌 Pending Todos", "real todo"],
                vec!["Current goals explicitly stated", "🎯 Active Goals"],
            ),
            (
                "## Active Goals\n- None remaining; task completed.\n\n## Completed\n- Finished work\n",
                vec![
                    "🎯 Active Goals",
                    "None remaining; task completed.",
                    "✅ Completed",
                    "Finished work",
                ],
                vec![],
            ),
            (
                "## Task Specification\nClean up /memory subcommands\n\n## Current State\nSession memory extracted after cleanup.\n\n## Workflow\n- Reviewed routing\n",
                vec![
                    "🧭 Task Specification",
                    "Clean up /memory subcommands",
                    "📍 Current State",
                    "🛠 Workflow",
                    "Reviewed routing",
                ],
                vec![],
            ),
        ];
        for (body, present, absent) in cases {
            let result = format_session_memory_response(None, body, None, None, None);
            for text in present {
                assert!(result.contains(text), "missing {text:?}: {result:?}");
            }
            for text in absent {
                assert!(!result.contains(text), "unexpected {text:?}: {result:?}");
            }
        }
    }

    #[test]
    fn format_session_memory_response_uses_summary_first() {
        let body =
            "## Active Goals\n- Ship the fix\n\n## Completed\n- Root-caused the regression\n";
        let result =
            format_session_memory_response(Some("Task complete"), body, Some("sess-1"), None, None);
        assert!(result.starts_with("Task complete"));
        assert!(result.contains("session: sess-1"));
        assert!(result.contains("🎯 Active Goals"));
        assert!(result.contains("✅ Completed"));
    }

    #[test]
    fn session_memory_headline_preserves_current_state_without_text_classification() {
        let body = "## Session Title\nReview uncommitted changes in the session memory feature.\n\n## Current State\nThe user's request is complete. No issues remain. The session is idle.\n\n## Completed\n- Ran tests\n";
        let headline = session_memory_headline_from_body(body).expect("headline");
        assert_eq!(
            headline,
            "The user's request is complete. No issues remain. The session is idle."
        );
    }

    #[test]
    fn sanitize_current_state_preserves_nonempty_text() {
        let result = sanitize_md_section_content(
            "The user's request is complete. No issues remain. The session is idle.",
        );
        assert_eq!(
            result.as_deref(),
            Some("The user's request is complete. No issues remain. The session is idle.")
        );
    }

    #[test]
    fn format_session_memory_response_uses_hint_when_body_empty() {
        let result = format_session_memory_response(
            None,
            "",
            Some("sess-1"),
            Some("Latest extraction on turn 3 could not store the new session-memory snapshot."),
            None,
        );
        assert!(result.contains("Session memory"));
        assert!(result.contains("session: sess-1"));
        assert!(!result.contains("No session memory extracted yet."));
        assert!(result.contains("could not store the new session-memory snapshot"));
    }

    #[test]
    fn format_session_memory_response_renders_surface_status_block() {
        let status = SessionMemorySurfaceStatus {
            snapshot: "local current-session artifact".to_string(),
            snapshot_provenance: Some(
                "turn 9 · source llm · writer background extraction · selector mini-judge"
                    .to_string(),
            ),
            extraction: Some(
                "Latest extraction completed on turn 9 via the background extractor.".to_string(),
            ),
            prompt_injection: Some("present on turn 10; 27 tokens".to_string()),
            repository_prompt_memories: Some("2 repository memories on turn 10".to_string()),
            user_preferences: Some("200 prompt tokens on turn 10".to_string()),
            remote_sync: Some("Memoria sync complete at 2026-05-25T10:00:00+08:00".to_string()),
            last_local_refresh_at: Some("2026-05-25T10:00:00+08:00".to_string()),
            stable_memory_epoch: Some(1),
        };
        let result = format_session_memory_response(
            Some("Task complete"),
            "## Active Goals\n- Ship it\n",
            Some("sess-1"),
            None,
            Some(&status),
        );
        assert!(result.contains("Memory Status"));
        assert!(result.contains("Current Session Snapshot: local current-session artifact"));
        assert!(
            result.contains(
                "Snapshot Provenance: turn 9 · source llm · writer background extraction · selector mini-judge"
            )
        );
        assert!(
            result.contains("Current Session Snapshot Injection: present on turn 10; 27 tokens")
        );
        assert!(result.contains("Repository Memory Injection: 2 repository memories on turn 10"));
        assert!(result.contains("User Preferences: 200 prompt tokens on turn 10"));
        assert!(result.contains("Stable Memory Epoch: 1"));
    }

    #[test]
    fn select_session_memory_record_decodes_protocol_entry() {
        let payload = serde_json::json!({
            "memories": [
                {
                    "memory_id": "mem-1",
                    "content": astra_runtime::session_memory::runner::encode_session_memory_entry(
                        "sess-1",
                        "## Active Goals\n- Fix memory\n"
                    ),
                    "memory_type": "working",
                    "session_id": "sess-1"
                },
                {
                    "memory_id": "mem-2",
                    "content": "unrelated",
                    "memory_type": "working",
                    "session_id": "sess-1"
                }
            ]
        });
        let record = select_session_memory_record(&payload, "sess-1").expect("session memory");
        assert_eq!(record.memory_id, "mem-1");
        assert!(
            record
                .summary
                .as_deref()
                .is_some_and(|summary| summary.contains("Fix memory"))
        );
        assert!(record.body.contains("Fix memory"));
    }

    #[test]
    fn parse_session_memory_status_hint_prefers_error_detail() {
        let journal = r#"
{"type":"session_memory_extraction","turn":7,"metadata":{"outcome":"skipped","reason":"in_flight"}}
{"type":"session_memory_extraction","turn":15,"metadata":{"outcome":"errored","reason":"write_failed","persist_detail":"memory store HTTP 500 Internal Server Error"}}
"#;
        let hint =
            parse_session_memory_status_hint_from_journal_text(journal).expect("status hint");
        assert!(hint.summary.contains("turn 15"));
        assert!(
            hint.summary
                .contains("could not store the new session-memory snapshot")
        );
        assert!(hint.summary.contains("500 Internal Server Error"));
    }

    #[test]
    fn parse_session_memory_status_hint_humanizes_in_flight_skip() {
        let journal = r#"
{"type":"session_memory_extraction","turn":8,"metadata":{"outcome":"skipped","reason":"in_flight"}}
"#;
        let hint =
            parse_session_memory_status_hint_from_journal_text(journal).expect("status hint");
        assert!(hint.summary.contains("already running before turn 8"));
        assert!(hint.summary.contains("did not start a duplicate run"));
        assert!(!hint.summary.contains("in_flight"));
    }

    #[test]
    fn parse_session_memory_status_hint_uses_latest_success_over_earlier_skip() {
        let journal = r#"
{"type":"session_memory_extraction","turn":8,"metadata":{"outcome":"skipped","reason":"in_flight"}}
{"type":"session_memory_extraction","turn":8,"metadata":{"outcome":"extracted","source":"llm","bytes_written":1769}}
"#;
        let hint =
            parse_session_memory_status_hint_from_journal_text(journal).expect("status hint");
        assert!(
            hint.summary
                .contains("Latest extraction completed on turn 8")
        );
        assert!(hint.summary.contains("background extractor"));
        assert!(!hint.summary.contains("duplicate run"));
    }

    #[test]
    fn load_local_session_memory_reads_session_memory_md() {
        let session_id = format!(
            "sess-local-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        );
        let path = astra_services::local_session_artifact_store()
            .session_path(&session_id, "session-memory.md")
            .expect("session path");
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).expect("create session dir");
        }
        std::fs::write(
            &path,
            "# Session Memory\n\n## Current State\nSummarized locally before remote persistence.\n",
        )
        .expect("write session memory");

        let record = load_local_session_memory(&session_id).expect("local session memory");
        assert_eq!(record.memory_id, "local-session-memory");
        assert!(record.summary.as_deref().is_some_and(|summary| {
            summary.contains("Summarized locally before remote persistence.")
        }));
        assert!(record.body.contains("# Session Memory"));

        std::fs::remove_file(&path).expect("remove session memory");
    }

    #[tokio::test]
    async fn load_current_session_memory_prefers_local_artifact() {
        let session_id = format!(
            "sess-local-first-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        );
        let path = astra_services::local_session_artifact_store()
            .session_path(&session_id, "session-memory.md")
            .expect("session path");
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).expect("create session dir");
        }
        std::fs::write(
            &path,
            "# Session Memory\n\n## Current State\nPrefer the local session-memory artifact for the current session.\n",
        )
        .expect("write session memory");

        let api =
            astra_thin_client::ThinClient::new("http://127.0.0.1:9", None).expect("thin client");
        let record = load_current_session_memory(&api, "", &session_id)
            .await
            .expect("load session memory")
            .expect("record");
        assert_eq!(record.memory_id, "local-session-memory");
        assert!(
            record
                .body
                .contains("Prefer the local session-memory artifact")
        );

        std::fs::remove_file(&path).expect("remove session memory");
    }

    // ── /memory subcommand contracts ──

    #[test]
    fn session_proto_detection_covers_legacy_and_active_entries() {
        assert!(is_session_proto("[@session/memory] session_id=sess-1"));
        assert!(is_session_proto("[@session/active] Active session state"));
        assert!(!is_session_proto("[@fact/semantic] user prefers rust"));
    }

    #[test]
    fn memory_result_id_accepts_id_and_memory_id_shapes() {
        assert_eq!(
            memory_result_id(&serde_json::json!({"id": "mem-1"})),
            Some("mem-1")
        );
        assert_eq!(
            memory_result_id(&serde_json::json!({"memory_id": "mem-2"})),
            Some("mem-2")
        );
        assert_eq!(memory_result_id(&serde_json::json!({"id": ""})), None);
    }

    #[test]
    fn memory_forget_ui_requires_a_confirmed_complete_receipt() {
        assert!(
            confirmed_memory_purge_notice(
                r#"{"status":"completed","deleted_count":1,"unresolved_count":0}"#,
                "mem-1"
            )
            .is_ok()
        );
        assert!(
            confirmed_memory_purge_notice(
                r#"{"status":"not_found","deleted_count":0,"unresolved_count":1,"message":"0 removed"}"#,
                "mem-1"
            )
            .is_err()
        );
        assert!(confirmed_memory_purge_notice(r#"{"memory_id":"generic"}"#, "mem-1").is_err());
    }

    // ── Session-memory section parsing ────────────────────────────────

    #[test]
    fn extract_md_section_returns_exact_named_section() {
        let body = "## Active Goals\n- old goal\n\n## Pending Todos\n- do stuff\n";
        let result = extract_md_section(body, "Active Goals").expect("section exists");
        assert_eq!(result, "- old goal");
    }

    #[test]
    fn extract_md_section_ignores_fenced_code_block_headers() {
        let body = "## Active Goals\n```md\n## Pending Todos\n- fake header\n```\n- keep this\n\n## Pending Todos\n- real todo\n";
        let result = extract_md_section(body, "Active Goals").expect("section exists");
        assert!(
            result.contains("## Pending Todos\n- fake header"),
            "fenced header should stay inside section: {result:?}"
        );
        assert!(
            result.contains("- keep this"),
            "real content missing: {result:?}"
        );
        assert!(
            !result.ends_with("## Pending Todos\n- real todo\n"),
            "next real section should not leak into extracted section: {result:?}"
        );
    }

    #[test]
    fn extract_md_section_treats_single_comment_placeholder_as_empty() {
        let body = "## Active Goals\n<!-- Current goals explicitly stated by the user or assistant. Do NOT invent goals. -->\n\n## Pending Todos\n- real todo\n";
        assert!(extract_md_section(body, "Active Goals").is_none());
    }

    #[test]
    fn extract_md_section_strips_leading_comment_placeholder() {
        let body = "## Active Goals\n<!-- Current goals explicitly stated by the user or assistant. Do NOT invent goals. -->\n- real goal\n\n## Pending Todos\n- real todo\n";
        let result = extract_md_section(body, "Active Goals").expect("section exists");
        assert_eq!(result, "- real goal");
    }

    #[test]
    fn extract_md_section_preserves_nonempty_active_goal_wording() {
        let body =
            "## Active Goals\n- None remaining; task completed.\n\n## Completed\n- Finished work\n";
        assert_eq!(
            extract_md_section(body, "Active Goals").as_deref(),
            Some("- None remaining; task completed.")
        );
    }
}
