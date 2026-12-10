use crate::cli::{cli_config::cli_utils::map_thin_err, session::session_runtime};
use astra_runtime::prompts;
use astra_services::session_artifact_store::SessionArtifactStore;
use crossterm::style::Stylize;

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

impl SessionMemorySurfaceStatus {
    pub(crate) fn remote(record: Option<&SessionMemoryRecord>) -> Self {
        Self {
            snapshot: if record.is_some() {
                "remote Memoria session memory"
            } else {
                "not available"
            }
            .into(),
            snapshot_provenance: None,
            extraction: None,
            prompt_injection: None,
            repository_prompt_memories: None,
            user_preferences: None,
            remote_sync: None,
            last_local_refresh_at: None,
            stable_memory_epoch: None,
        }
    }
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
    use crate::cli::cli_config::cli_args::{MemoryListArgs, MemorySubcommand};
    match command.unwrap_or(MemorySubcommand::List(MemoryListArgs::default())) {
        MemorySubcommand::List(args) => {
            let page = load_memory_list(api, token, &args).await?;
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
            let memory = load_memory_detail(api, token, &args.memory_id).await?;
            print_memory_detail_value(&memory);
        }
        MemorySubcommand::Forget(args) => {
            eprintln!(
                "{}",
                forget_memory(api, token, &args.memory_id, args.reason.as_deref()).await?
            );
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

pub(crate) async fn load_memory_detail(
    api: &astra_thin_client::ThinClient,
    token: &str,
    memory_id: &str,
) -> Result<serde_json::Value, String> {
    let path = astra_thin_client::paths::memory_expand(memory_id).ok_or("Invalid memory ID")?;
    let body = api
        .get_authed_path_text(token, &path)
        .await
        .map_err(|e| format!("Memory show failed: {}", map_thin_err(e)))?;
    let memory = parse_memory_detail(&body)?;
    if memory_result_id(&memory) != Some(memory_id) {
        return Err("Memory details do not match the requested ID.".into());
    }
    Ok(memory)
}

pub(crate) async fn load_memory_health(
    api: &astra_thin_client::ThinClient,
    auth: &session_runtime::AdmittedAuth,
) -> Result<String, String> {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        let token = auth
            .access_token(api, None)
            .await
            .ok_or("The selected Server account is no longer available.")?;
        api.get_authed_path_text(&token, "/memory/health")
            .await
            .map_err(map_thin_err)
    })
    .await
    .map_err(|_| "Memory overview timed out.".to_string())?
}

pub(crate) async fn forget_memory(
    api: &astra_thin_client::ThinClient,
    token: &str,
    memory_id: &str,
    reason: Option<&str>,
) -> Result<String, String> {
    let reason = reason
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("user requested memory deletion");
    let payload = serde_json::json!({"memory_ids": [memory_id], "reason": reason});
    let response = api
        .post_memory_purge_json(token, &payload)
        .await
        .map_err(|e| format!("Memory deletion was not confirmed: {}", map_thin_err(e)))?;
    let status = response.status();
    let body = response
        .text()
        .await
        .map_err(|e| format!("Memory deletion was not confirmed: could not read receipt: {e}"))?;
    if !status.is_success() {
        return Err(format!(
            "Memory deletion was not confirmed: {}",
            crate::cli::cli_config::cli_utils::read_api_error(status.as_u16(), &body)
        ));
    }
    if status == reqwest::StatusCode::ACCEPTED {
        return Err("Memory deletion was not confirmed: purge request accepted.".into());
    }
    confirmed_memory_purge_notice(&body, memory_id)
}

pub(crate) async fn load_memory_list(
    api: &astra_thin_client::ThinClient,
    token: &str,
    args: &crate::cli::cli_config::cli_args::MemoryListArgs,
) -> Result<astra_thin_client::MemoryListPage, String> {
    api.get_memory_list(
        token,
        args.limit,
        args.memory_type.as_deref(),
        args.cursor.as_deref(),
    )
    .await
    .map_err(|error| match error {
        astra_thin_client::ThinClientError::ResponseTooLarge { .. } => {
            astra_server_types::MEMORY_LIST_TOO_LARGE.to_string()
        }
        error => format!("Memory list failed: {}", map_thin_err(error)),
    })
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
            out.push_str("\n\nNo current-session snapshot is available. It may not have been created or may have been cleaned up; use /memory search to find saved memories.");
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
    let memories = payload
        .get("memories")
        .and_then(serde_json::Value::as_array)
        .or_else(|| payload.get("items").and_then(serde_json::Value::as_array))
        .or_else(|| payload.as_array())
        .into_iter()
        .flatten()
        .filter_map(|entry| {
            serde_json::from_value::<astra_runtime::turn::cloud::memoria_compact::MemoriaMemory>(
                entry.clone(),
            )
            .ok()
        })
        .collect::<Vec<_>>();
    let (memory, snapshot) =
        astra_runtime::session_memory::runner::select_latest_session_memory_snapshot(
            &memories, session_id,
        )?;
    let summary = prompts::memory_proto::MemoryEntry::parse(&memory.content)
        .map(|entry| entry.compact_view().trim().to_string())
        .filter(|summary| !summary.is_empty());
    Some(SessionMemoryRecord {
        memory_id: memory.memory_id.clone(),
        summary,
        body: snapshot.to_markdown(),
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
        "snapshot_read_failed" => "could not read the previous session-memory snapshot",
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

/// Load the selected account's authoritative remote Session snapshot.
pub(crate) async fn load_remote_session_memory(
    api: &astra_thin_client::ThinClient,
    token: &str,
    session_id: &str,
) -> Result<Option<SessionMemoryRecord>, String> {
    const SESSION_MEMORY_TOP_K: usize = 64;
    const MAX_RESPONSE_BYTES: usize = 4 * 1024 * 1024;
    let typed_payload = serde_json::json!({
        "query": astra_runtime::session_memory::runner::SESSION_MEMORY_PREFIX,
        "top_k": SESSION_MEMORY_TOP_K,
        "session_id": session_id,
        "session_scope": "only",
        "memory_types": [astra_runtime::session_memory::runner::SESSION_MEMORY_MEMORIA_TYPE],
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        let mut response = api
            .post_memory_retrieve_json(token, &typed_payload)
            .await
            .map_err(|error| format!("memory retrieve failed: {}", map_thin_err(error)))?;
        let status = response.status();
        let mut bytes = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|error| format!("memory retrieve read failed: {error}"))?
        {
            if bytes.len().saturating_add(chunk.len()) > MAX_RESPONSE_BYTES {
                return Err("Session memory response exceeds 4 MiB.".into());
            }
            bytes.extend_from_slice(&chunk);
        }
        if !status.is_success() {
            return Err(format!(
                "memory retrieve failed: {}",
                crate::cli::cli_config::cli_utils::read_api_error(
                    status.as_u16(),
                    &String::from_utf8_lossy(&bytes),
                )
            ));
        }
        let payload = serde_json::from_slice(&bytes)
            .map_err(|error| format!("memory retrieve parse failed: {error}"))?;
        Ok(select_session_memory_record(&payload, session_id))
    })
    .await
    .map_err(|_| "Session memory retrieval timed out.".to_string())?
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
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        let token = session_runtime::fresh_access_token(api, profile).await?;
        load_remote_session_memory(api, &token, session_id)
            .await
            .ok()
            .flatten()
            .map(|record| record.body)
    })
    .await
    .ok()
    .flatten()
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

/// Session snapshots are transient working state, shown by `/memory session`.
pub(crate) fn is_session_proto(content: &str) -> bool {
    prompts::memory_proto::is_session_namespace_memory(content)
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

pub(crate) fn memory_display_content(content: &str) -> String {
    if let Some(entry) = prompts::memory_proto::MemoryEntry::parse(content)
        && entry.ns == prompts::memory_proto::NS_SESSION
    {
        return format!(
            "Session snapshot (may be refreshed from its conversation)\n\n{}",
            entry.overview_view()
        );
    }
    content.to_string()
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
    for line in memory_display_content(content).lines() {
        eprintln!("  {line}");
    }
    eprintln!();
}

/// Render the backend's per-type inventory without inventing a health status.
/// The aggregate includes inactive and superseded rows, not only searchable
/// memories. This is an explicit user request, never a per-turn lookup.
pub(crate) fn memory_health_lines(body: &str) -> Result<Vec<String>, String> {
    let value: serde_json::Value = serde_json::from_str(body)
        .map_err(|_| "Memory overview returned invalid JSON.".to_string())?;
    let by_type = value
        .as_object()
        .ok_or("Memory overview returned an invalid response.")?;
    let mut lines = vec![
        String::new(),
        "  Memory overview".into(),
        format!("  {}", "─".repeat(50)),
    ];
    let mut total = 0u64;
    for (kind, stats) in by_type {
        let count = stats
            .get("total")
            .and_then(serde_json::Value::as_u64)
            .ok_or("Memory overview is missing a valid record count.")?;
        total = total
            .checked_add(count)
            .ok_or("Memory overview count overflowed.")?;
        let kind: String = kind.chars().filter(|c| !c.is_control()).take(64).collect();
        lines.push(format!("  {kind}: {count}"));
        if let Some(confidence) = stats
            .get("avg_confidence")
            .and_then(serde_json::Value::as_f64)
        {
            lines.push(format!("    average confidence: {confidence:.2}"));
        }
        // Memoria names this field contradiction_rate, but its source query
        // counts superseded records, not independently detected contradictions.
        if let Some(superseded) = stats
            .get("contradiction_rate")
            .and_then(serde_json::Value::as_f64)
        {
            lines.push(format!(
                "    superseded records: {:.1}%",
                superseded * 100.0
            ));
        }
        if let Some(hours) = stats
            .get("avg_staleness_hours")
            .and_then(serde_json::Value::as_f64)
        {
            lines.push(format!("    average age: {hours:.1} hours"));
        }
    }
    lines.push(format!("  Total records: {total}"));
    lines.push("  Includes inactive and superseded records.".into());
    lines.push("  Automatic extraction status is not available in this view.".into());
    lines.push(String::new());
    Ok(lines)
}

#[cfg(test)]
mod tests {
    use super::{
        SessionMemorySurfaceStatus, confirmed_memory_purge_notice, extract_md_section,
        format_session_memory_response, load_local_session_memory, memory_health_lines,
        memory_result_id, parse_session_memory_status_hint_from_journal_text,
        sanitize_md_section_content, select_session_memory_record,
        session_memory_headline_from_body,
    };
    use astra_services::SessionArtifactStore;

    #[tokio::test]
    async fn memory_health_uses_the_selected_endpoint_and_token() {
        use wiremock::matchers::{header, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let selected = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/memory/health"))
            .and(header("authorization", "Bearer selected-token"))
            .respond_with(ResponseTemplate::new(200).set_body_string("selected"))
            .expect(1)
            .mount(&selected)
            .await;
        let api = astra_thin_client::ThinClient::new(&selected.uri(), None).unwrap();
        let auth = crate::cli::session::session_runtime::AdmittedAuth::new("selected-token", None);
        assert_eq!(
            super::load_memory_health(&api, &auth).await.unwrap(),
            "selected"
        );
    }

    #[tokio::test]
    async fn remote_session_memory_does_not_retry_empty_or_failed_typed_queries() {
        use wiremock::matchers::{body_partial_json, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        for status in [200, 503] {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/memory/retrieve"))
                .and(body_partial_json(serde_json::json!({
                    "session_id": "session-1", "session_scope": "only", "memory_types": ["working"]
                })))
                .respond_with(if status == 200 {
                    ResponseTemplate::new(status).set_body_json(serde_json::json!({"memories": []}))
                } else {
                    ResponseTemplate::new(status)
                        .set_body_json(serde_json::json!({"detail": "unavailable"}))
                })
                .expect(1)
                .mount(&server)
                .await;
            let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
            let result = super::load_remote_session_memory(&api, "token", "session-1").await;
            if status == 200 {
                assert!(result.unwrap().is_none());
            } else {
                assert!(result.unwrap_err().contains("unavailable"));
            }
            server.verify().await;
        }
    }

    #[tokio::test]
    async fn remote_session_memory_rejects_oversized_response() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/memory/retrieve"))
            .respond_with(
                ResponseTemplate::new(200).set_body_bytes(vec![b'x'; 4 * 1024 * 1024 + 1]),
            )
            .expect(1)
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let error = super::load_remote_session_memory(&api, "token", "session")
            .await
            .unwrap_err();
        assert!(error.contains("exceeds 4 MiB"));
    }

    #[test]
    fn visible_memory_output_hides_session_records_and_preserves_full_ids() {
        use serde_json::json;
        let items = [
            json!({"memory_id":"s1","content":"[@session/memory] previous work"}),
            json!({"memory_id":"s2","content":"[@session/active] active work"}),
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
    fn memory_overview_uses_backend_aggregates_and_rejects_unknown_responses() {
        let lines = memory_health_lines(r#"{"profile":{"total":3,"avg_confidence":0.9,"contradiction_rate":0.25,"avg_staleness_hours":24.0},"semantic":{"total":2}}"#).unwrap().join("\n");
        assert!(lines.contains("profile: 3"), "{lines}");
        assert!(lines.contains("Total records: 5"), "{lines}");
        assert!(lines.contains("superseded records: 25.0%"), "{lines}");
        assert!(
            lines.contains("Includes inactive and superseded"),
            "{lines}"
        );
        assert!(!lines.contains("healthy"), "{lines}");
        assert!(
            memory_health_lines("{}")
                .unwrap()
                .join("\n")
                .contains("Total records: 0")
        );
        assert!(memory_health_lines("not JSON").is_err());
        assert!(memory_health_lines(r#"{"profile":{}}"#).is_err());
    }

    #[test]
    fn session_memory_response_preserves_populated_sections_and_hides_templates() {
        let cases = [
            (
                "",
                vec!["No current-session snapshot is available."],
                vec![],
            ),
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
        for response in [
            payload.clone(),
            serde_json::json!({"items":payload["memories"]}),
            payload["memories"].clone(),
        ] {
            let record = select_session_memory_record(&response, "sess-1").expect("session memory");
            assert_eq!(record.memory_id, "mem-1");
            assert!(
                record
                    .summary
                    .as_deref()
                    .is_some_and(|summary| summary.contains("Fix memory"))
            );
            assert!(record.body.contains("Fix memory"));
        }
    }

    #[test]
    fn session_memory_selects_newest_matching_snapshot_regardless_of_order() {
        use astra_runtime::session_memory::runner::{SessionMemorySnapshot, SessionNarrative};
        let memory = |id: &str, row_session: &str, turn: u32, state: &str| {
            let snapshot = SessionMemorySnapshot {
                schema_version: 2,
                session_id: "sess-1".into(),
                updated_turn: turn,
                facts: Default::default(),
                narrative: SessionNarrative {
                    current_state: vec![state.into()],
                    ..Default::default()
                },
            };
            let detail = serde_json::to_string(&snapshot).unwrap();
            serde_json::json!({
                "memory_id": id,
                "memory_type": "working",
                "session_id": row_session,
                "content": astra_prompts::memory_proto::MemoryEntry::new_layered(
                    "session", "active", state, None, Some(&detail)
                ).encode(),
            })
        };
        let payload = serde_json::json!({"memories":[
            memory("older", "sess-1", 2, "old state"),
            memory("foreign", "sess-other", 99, "wrong session"),
            memory("latest", "sess-1", 3, "current state")
        ]});
        let record = select_session_memory_record(&payload, "sess-1").unwrap();
        assert_eq!(record.memory_id, "latest");
        assert!(record.body.contains("current state"));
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
        let artifact_path = astra_services::local_session_artifact_store()
            .session_path(&session_id, "session-memory.md")
            .expect("session path");
        if let Some(parent) = artifact_path.parent() {
            std::fs::create_dir_all(parent).expect("create session dir");
        }
        std::fs::write(
            &artifact_path,
            "# Session Memory\n\n## Current State\nSummarized locally before remote persistence.\n",
        )
        .expect("write session memory");

        let record = load_local_session_memory(&session_id).expect("local session memory");
        assert_eq!(record.memory_id, "local-session-memory");
        assert!(record.summary.as_deref().is_some_and(|summary| {
            summary.contains("Summarized locally before remote persistence.")
        }));
        assert!(record.body.contains("# Session Memory"));

        std::fs::remove_file(&artifact_path).expect("remove session memory");
    }

    #[tokio::test]
    async fn remote_session_memory_ignores_a_stale_local_artifact() {
        use wiremock::matchers::{header, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let session_id = format!(
            "sess-local-first-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        );
        let artifact_path = astra_services::local_session_artifact_store()
            .session_path(&session_id, "session-memory.md")
            .expect("session path");
        if let Some(parent) = artifact_path.parent() {
            std::fs::create_dir_all(parent).expect("create session dir");
        }
        std::fs::write(
            &artifact_path,
            "# Session Memory\n\n## Current State\nOld local state.\n",
        )
        .expect("write session memory");

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/memory/retrieve"))
            .and(header("authorization", "Bearer selected-token"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "memories": [{
                    "memory_id": "remote-current",
                    "memory_type": "working",
                    "session_id": session_id,
                    "content": astra_runtime::session_memory::runner::encode_session_memory_entry(
                        &session_id, "## Current State\n- Current remote state\n"
                    )
                }]
            })))
            .expect(1)
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let record = super::load_remote_session_memory(&api, "selected-token", &session_id)
            .await
            .expect("load session memory")
            .expect("record");
        assert_eq!(record.memory_id, "remote-current");
        assert!(record.body.contains("Current remote state"));
        assert!(!record.body.contains("Old local state"));

        std::fs::remove_file(&artifact_path).expect("remove session memory");
    }

    // ── /memory subcommand contracts ──

    #[test]
    fn session_snapshot_detail_shows_readable_overview() {
        let content = "[@session/active] A review\n\nLearnings: use concise answers\n<!--layer:detail-->\n{\"internal\":true}";
        let shown = super::memory_display_content(content);
        assert!(shown.contains("use concise answers"));
        assert!(shown.contains("may be refreshed"));
        assert!(!shown.contains("internal"));
        let failed = super::parse_session_memory_status_hint_from_journal_text(
            r#"{"type":"session_memory_extraction","turn":4,"metadata":{"outcome":"errored","reason":"snapshot_read_failed"}}"#,
        ).unwrap();
        assert!(
            failed
                .summary
                .contains("could not read the previous session-memory snapshot")
        );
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

    #[tokio::test]
    async fn memory_management_uses_exact_ids_and_reports_unconfirmed_deletion() {
        use wiremock::matchers::{body_json, header, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        Mock::given(method("GET"))
            .and(path("/memory/expand/record-1"))
            .and(header("authorization", "Bearer owner-token"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "memory_id": "record-1", "content": "durable preference"
            })))
            .expect(1)
            .mount(&server)
            .await;
        let detail = super::load_memory_detail(&api, "owner-token", "record-1")
            .await
            .unwrap();
        assert_eq!(detail["content"], "durable preference");
        assert!(
            super::load_memory_detail(&api, "owner-token", "../invalid")
                .await
                .is_err()
        );
        Mock::given(method("POST"))
            .and(path("/memory/purge"))
            .and(header("authorization", "Bearer owner-token"))
            .and(body_json(
                serde_json::json!({"memory_ids":["record-1"],"reason":"outdated"}),
            ))
            .respond_with(
                ResponseTemplate::new(202).set_body_json(serde_json::json!({"status":"accepted"})),
            )
            .expect(1)
            .mount(&server)
            .await;
        let error = super::forget_memory(&api, "owner-token", "record-1", Some("outdated"))
            .await
            .unwrap_err();
        assert!(error.contains("not confirmed"), "{error}");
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
