use crate::cli::{cli_config::cli_utils::map_thin_err, session::session_runtime};
use astra_runtime::prompts;

fn confirmed_memory_purge_notice(body: &str, memory_id: &str) -> Result<String, String> {
    let receipt: serde_json::Value = serde_json::from_str(body)
        .map_err(|error| format!("Purge returned an invalid receipt: {error}"))?;
    // The proxy must confirm the exact ID count and return a settled receipt.
    let confirmed = receipt["status"] == "completed"
        && receipt["deleted_count"] == 1
        && receipt["unresolved_count"] == 0
        && astra_memoria::exact_purge_outcome(&receipt, &[memory_id]).is_ok();
    let mut notice = if confirmed {
        format!("Forgot memory {memory_id}")
    } else {
        let message = receipt["message"]
            .as_str()
            .unwrap_or("the backend did not confirm this deletion");
        format!("Memory was not confirmed deleted: {message}")
    };
    if let Some(warning) = astra_tools::memoria::purge_warning(&receipt) {
        notice.push(' ');
        notice.push_str(warning);
    }
    if confirmed { Ok(notice) } else { Err(notice) }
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
            eprintln!("{}", forget_memory(api, token, &args).await?);
        }
        MemorySubcommand::Search(args) => {
            let top_k = astra_config::runtime_config::RuntimeConfig::load()
                .memory
                .retrieval_top_k;
            let query = args.query.join(" ");
            let items =
                load_memory_search(api, token, &query, args.memory_type.as_deref(), top_k).await?;
            eprintln!(
                "{}",
                format_visible_memories(&items, &format!("No results for {query:?}"))?
            );
        }
    }
    Ok(())
}

pub(crate) async fn load_memory_detail(
    api: &astra_thin_client::ThinClient,
    token: &str,
    memory_id: &str,
) -> Result<serde_json::Value, String> {
    let memory = api
        .get_memory_detail(token, memory_id)
        .await
        .map_err(|e| format!("Memory show failed: {}", map_thin_err(e)))?;
    if memory.is_null() || memory["is_active"] == false {
        return Err("Memory not found.".into());
    }
    astra_memoria::validate_memory_rows(std::slice::from_ref(&memory))?;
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
    args: &crate::cli::cli_config::cli_args::MemoryForgetArgs,
) -> Result<String, String> {
    if let Some(session) = &args.if_session_id {
        let record = load_memory_detail(api, token, &args.memory_id).await?;
        if session.trim().is_empty() || record["session_id"].as_str() != Some(session) {
            return Err("Memory session does not match. Nothing was deleted.".into());
        }
    }
    let memory_id = &args.memory_id;
    let reason = args
        .reason
        .as_deref()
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
    if status != reqwest::StatusCode::OK {
        return Err(format!("Memory deletion was not confirmed: {status}."));
    }
    confirmed_memory_purge_notice(&body, memory_id)
}

pub(crate) async fn load_memory_list(
    api: &astra_thin_client::ThinClient,
    token: &str,
    args: &crate::cli::cli_config::cli_args::MemoryListArgs,
) -> Result<astra_thin_client::MemoryListPage, String> {
    let page = api
        .get_memory_list(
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
        })?;
    if !astra_memoria::usable_read(&page.metadata) {
        return Err("Memory list was not confirmed. Refresh before continuing.".into());
    }
    if page.items.len() > args.limit as usize
        || page.next_cursor.as_deref().is_some_and(|next| {
            !astra_memoria::valid_next_cursor(
                next,
                args.cursor.as_deref(),
                page.items.last().and_then(memory_result_id),
            )
        })
    {
        return Err("Memory list returned an inconsistent page. Run /memory to refresh.".into());
    }
    validate_memory_rows(&page.items, args.memory_type.as_deref())?;
    Ok(page)
}

// ──────────────────────────────────────────────────────────────────────────────
// Memory display helpers
// ──────────────────────────────────────────────────────────────────────────────

pub(crate) use astra_memoria::memory_result_id;

/// Keep the omission marker inside the preview budget. The full ID and
/// the detail view are rendered separately and must never be shortened.
fn memory_title(m: &serde_json::Value, limit: usize) -> (String, Option<String>) {
    let content = m["content"].as_str().unwrap_or("?");
    let entry = prompts::memory_proto::MemoryEntry::parse(content);
    let body = entry.as_ref().map_or_else(|| content.trim(), |e| e.body);
    let line = body.lines().next().unwrap_or("—").trim_end();
    let mut title: String = line.chars().take(limit).collect();
    if title.len() < body.len() {
        if title.chars().count() == limit {
            title.pop();
        }
        title.push('…');
    }
    let label = entry.map(|e| format!("{}/{}", e.ns, e.status).replace(char::is_control, ""));
    (title.replace(char::is_control, " "), label)
}

fn format_memory_entry_line(m: &serde_json::Value) -> String {
    let (title, label) = memory_title(m, 80);
    let kind = label.unwrap_or_else(|| {
        m["memory_type"]
            .as_str()
            .unwrap_or("?")
            .replace(char::is_control, "")
    });
    let summary = format!("[{kind}] {title}");
    match astra_tools::memoria::memory_project(m) {
        Some(project) => format!("{project} · {summary}"),
        None => summary,
    }
}

pub(crate) async fn load_memory_search(
    api: &astra_thin_client::ThinClient,
    token: &str,
    query: &str,
    memory_type: Option<&str>,
    top_k: u32,
) -> Result<Vec<serde_json::Value>, String> {
    let query = query.trim();
    if query.is_empty() {
        return Err("Memory search requires a non-empty query.".into());
    }
    let mut request = serde_json::json!({"query":query,"top_k":top_k});
    if let Some(kind) = memory_type {
        request["memory_types"] = serde_json::json!([kind]);
    }
    let items = api
        .search_memories(token, &request)
        .await
        .map_err(|e| match e {
            astra_thin_client::ThinClientError::Json(error) => {
                format!("Invalid memory search response: {error}")
            }
            other => format!("Memory search failed: {}", map_thin_err(other)),
        })?;
    validate_memory_rows(&items, memory_type)?;
    Ok(items)
}

fn validate_memory_rows(
    items: &[serde_json::Value],
    memory_type: Option<&str>,
) -> Result<(), String> {
    if let Some(kind) = memory_type
        && items.iter().any(|item| item["memory_type"] != kind)
    {
        return Err(format!(
            "Memory service returned an unexpected type. Expected {kind} memories."
        ));
    }
    astra_memoria::validate_memory_rows(items).map_err(str::to_owned)
}

fn format_visible_memories(
    items: &[serde_json::Value],
    empty_message: &str,
) -> Result<String, String> {
    let mut lines = Vec::new();
    for item in items {
        let id = memory_result_id(item).ok_or("Memory service returned a record without an ID")?;
        lines.push(format!(
            "  {}. {}  {id}",
            lines.len() + 1,
            format_memory_entry_line(item)
        ));
    }
    if items.is_empty() {
        lines.push(format!("  {empty_message}"));
    }
    Ok(lines.join("\n"))
}

fn print_memory_detail_value(m: &serde_json::Value) {
    eprintln!("\n  Memory");
    for (label, value) in memory_metadata(m) {
        eprintln!("  {label}: {value}");
    }
    eprintln!();
    for line in memory_body(m) {
        eprintln!("  {line}");
    }
    eprintln!();
}

pub(crate) fn memory_metadata(m: &serde_json::Value) -> Vec<(&'static str, String)> {
    let mut lines = vec![("id", memory_result_id(m).unwrap_or("?").to_owned())];
    if let Some(project) = astra_tools::memoria::memory_project(m) {
        lines.push(("project", project.to_owned()));
    }
    for (label, field) in [("type", "memory_type"), ("created", "created_at")] {
        if let Some(value) = m[field].as_str().filter(|s| !s.is_empty()) {
            lines.push((label, value.replace(char::is_control, "")));
        }
    }
    let metadata = &m["extra_metadata"];
    if let Some(importance) = metadata["importance"].as_f64() {
        lines.push(("importance", importance.to_string()));
    }
    if let Some(tags) = metadata["tags"].as_array() {
        let tags = tags
            .iter()
            .filter_map(|v| v.as_str())
            .collect::<Vec<_>>()
            .join(", ");
        if !tags.is_empty() {
            lines.push(("tags", tags.replace(char::is_control, "")));
        }
    }
    lines
}

pub(crate) fn memory_body(m: &serde_json::Value) -> impl Iterator<Item = String> + '_ {
    m["content"]
        .as_str()
        .unwrap_or("?")
        .lines()
        .map(|line| line.replace(char::is_control, " "))
}

pub(crate) fn memory_preview(m: &serde_json::Value) -> (String, String) {
    let (title, label) = memory_title(m, 240);
    let mut info: Vec<_> = label.into_iter().collect();
    for (key, value) in memory_metadata(m) {
        match key {
            "type" | "project" => info.push(value),
            "created" => info.push(
                value
                    .split_once('T')
                    .map_or(value.as_str(), |(date, _)| date)
                    .to_owned(),
            ),
            "tags" => info.push(value),
            _ => {}
        }
    }
    (title, info.join("  ·  "))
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
    lines.push(String::new());
    Ok(lines)
}

#[cfg(test)]
mod tests {
    use super::{confirmed_memory_purge_notice, memory_health_lines, memory_result_id};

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

    #[test]
    fn memory_output_preserves_full_ids() {
        use serde_json::json;
        let items = [
            json!({"memory_id":"working-1","memory_type":"working","content":"continue the review"}),
            json!({"memory_id":"0123456789abcdef","memory_type":"semantic","subject_id":"project:Juniper","content":"visible"}),
        ];
        let output = super::format_visible_memories(&items, "Empty").unwrap();
        assert!(
            output.contains("[working] continue the review  working-1"),
            "{output}"
        );
        assert!(
            output.contains("Juniper · [semantic] visible  0123456789abcdef"),
            "{output}"
        );
        assert!(super::memory_preview(&items[1]).1.contains("Juniper"));
        assert!(super::memory_metadata(&items[1]).contains(&("project", "Juniper".into())));
        assert_eq!(
            super::format_visible_memories(&[], "Empty").unwrap(),
            "  Empty"
        );
        assert!(super::format_visible_memories(&[json!({"content":"no id"})], "Empty").is_err());
    }

    #[test]
    fn memory_previews_mark_omissions_without_changing_the_detail() {
        let prefix = "记".repeat(79);
        let mut note = serde_json::json!({
            "memory_id": "full-id", "memory_type": "semantic", "content": format!("{prefix}1")
        });
        let line = |note: &serde_json::Value| {
            super::format_visible_memories(std::slice::from_ref(note), "Empty").unwrap()
        };
        assert_eq!(line(&note), format!("  1. [semantic] {prefix}1  full-id"));
        note["content"] = format!("{prefix}123").into();
        assert_eq!(line(&note), format!("  1. [semantic] {prefix}…  full-id"));
        assert_eq!(super::memory_preview(&note).0, format!("{prefix}123"));
        assert_eq!(
            super::memory_body(&note).next().unwrap(),
            format!("{prefix}123")
        );

        note["content"] = "[@session/active] 项目摘要\n\n补充详情".into();
        assert_eq!(line(&note), "  1. [session/active] 项目摘要…  full-id");
        assert_eq!(super::memory_preview(&note).0, "项目摘要…");
        note["content"] = "字".repeat(241).into();
        assert_eq!(
            super::memory_preview(&note).0,
            format!("{}…", "字".repeat(239))
        );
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
    fn memory_result_id_accepts_id_and_memory_id_shapes() {
        assert_eq!(
            memory_result_id(&serde_json::json!({"id": "mem-1"})),
            Some("mem-1")
        );
        assert_eq!(
            memory_result_id(&serde_json::json!({"memory_id": "mem-2"})),
            Some("mem-2")
        );
        for record in [
            serde_json::json!({"id": ""}),
            serde_json::json!({"memory_id": " a "}),
            serde_json::json!({"memory_id": "a", "id": "b"}),
            serde_json::json!({"memory_id": "a\nb"}),
        ] {
            assert_eq!(memory_result_id(&record), None);
        }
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
        for invalid in [
            r#"{"memory_id":"generic"}"#,
            r#"{"status":"completed","deleted_count":1,"unresolved_count":0,"requested_memory_ids":["other"]}"#,
            r#"{"status":"completed","deleted_count":1,"unresolved_count":0,"skipped":true}"#,
            r#"{"status":"completed","deleted_count":1,"unresolved_count":0,"requested_count":2}"#,
        ] {
            assert!(confirmed_memory_purge_notice(invalid, "mem-1").is_err());
        }
    }

    #[tokio::test]
    async fn guarded_forget_never_purges_unverified_or_deduplicated_records() {
        use crate::cli::cli_config::cli_args::{MemoryForgetArgs, MemorySubcommand};
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        Mock::given(method("POST"))
            .and(path("/memory/purge"))
            .respond_with(ResponseTemplate::new(200).set_body_json(
                serde_json::json!({"status":"completed","deleted_count":1,"unresolved_count":0}),
            ))
            .expect(1)
            .mount(&server)
            .await;
        for (status, session, active, ok) in [
            (403, "case", true, false),
            (202, "case", true, false),
            (200, "other", true, false),
            (200, "case", false, false),
            (200, "case", true, true),
        ] {
            let _read = Mock::given(method("GET"))
                .and(path("/memory/expand/record"))
                .respond_with(
                    ResponseTemplate::new(status).set_body_json(serde_json::json!({
                        "memory_id":"record","session_id":session,"content":"fixture","is_active":active
                    })),
                )
                .expect(1)
                .mount_as_scoped(&server)
                .await;
            let args = MemoryForgetArgs {
                memory_id: "record".into(),
                reason: None,
                if_session_id: Some("case".into()),
            };
            let result =
                super::execute_memory_command(&api, "token", Some(MemorySubcommand::Forget(args)))
                    .await;
            assert_eq!(result.is_ok(), ok, "{result:?}");
        }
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
        let error = super::forget_memory(
            &api,
            "owner-token",
            &crate::cli::cli_config::cli_args::MemoryForgetArgs {
                memory_id: "record-1".into(),
                reason: Some("outdated".into()),
                if_session_id: None,
            },
        )
        .await
        .unwrap_err();
        assert!(error.contains("not confirmed"), "{error}");
    }
}
