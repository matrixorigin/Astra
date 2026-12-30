use std::time::Duration;

use astra_services::{SessionArtifactStore, session_journal::ToolCallDisposition};
use serde_json::json;

use super::super::agentic::headless_round::HeadlessStderrStyle;
use super::execute::execution_error_kind;
use super::*;
use astra_turn_core::edge_prompt_context::make_args_preview;
use astra_turn_core::headless_tool_assembly::{
    READ_ONLY_TOOLS, openai_tool_roundtrip_values_with_result_fields,
};
use astra_turn_core::headless_tool_body_preview::emit_headless_tool_body_preview;
use astra_turn_core::headless_tool_journal::journal_record_executed_tool_call;
use astra_turn_core::headless_tool_postprocess::{
    HeadlessCacheableRecordCtx, format_headless_tool_duration,
    record_headless_cacheable_success_and_semantic_hint_if_ok,
};
use astra_turn_core::headless_tool_status_display::{
    tool_call_detail, tool_error_summary, tool_result_summary,
};
use astra_turn_core::headless_tool_stderr_lines::{
    headless_stderr_error_preview_line, headless_stderr_tool_error_detail_line,
    headless_stderr_tool_error_line, headless_stderr_tool_ok_line,
};
use astra_turn_core::tool_result_sanitize::{
    model_result_byte_budget, tool_result_content_for_model_unbounded,
    truncate_tool_result_for_model,
};
use astra_turn_core::tool_result_storage::{
    TOOL_RESULT_ARTIFACT_MAX_BYTES, ToolResultPersistenceError, check_tool_document_size,
};

/// Internal, non-model metadata carrying the lossless Work-board projection.
///
/// Work receipts intentionally use a compact model-facing projection so a
/// long Work run does not replay every task's objective/expected result on
/// every round.  The live board, however, is a deterministic protocol
/// boundary and must be built from the complete typed update.  Keep that
/// boundary in the private tool-result lane rather than making the model
/// projection authoritative.
pub(crate) const CANONICAL_WORK_TASK_BOARD_UPDATE_FIELD: &str =
    "_astra_canonical_work_task_board_update";

/// Tool discovery is an authority-bearing round trip: a sanitized, hooked,
/// or oversized selection is not the contract the producer issued. Fail the
/// tool call instead of letting a partial model message authorize a carrier.
fn tool_search_presentation_is_intact(
    produced: &str,
    presented: &str,
    is_error: bool,
    post_tool_modified: bool,
    metadata: Option<&serde_json::Map<String, Value>>,
) -> bool {
    let budget = if astra_tools::model_result_presentation(metadata)
        == astra_tools::ModelResultPresentation::SourceBounded
    {
        astra_tools::tool_search::MAX_SELECTION_RESULT_BYTES
    } else {
        astra_turn_core::tool_result_sanitize::MAX_TOOL_RESULT_CHARS
    };
    if produced != presented || post_tool_modified || presented.len() > budget {
        return false;
    }
    let Ok(value) = serde_json::from_str::<Value>(presented) else {
        return false;
    };
    if is_error {
        value["mode"] == "error" && value["status"] == "failed"
    } else {
        value["mode"] == "select"
            && value["status"] == "completed"
            && presented.len() <= astra_tools::tool_search::selection_result_budget(&value)
    }
}

/// These borrowed facts never cross a governance boundary. In particular, no
/// raw child body or copy of its identity needs to survive the initial check.
#[derive(PartialEq)]
struct FanoutPageFacts<'a> {
    group_id: &'a str,
    result_read: Option<&'a Value>,
    rows: Vec<FanoutPageRowFacts<'a>>,
}

#[derive(PartialEq)]
struct FanoutPageRowFacts<'a> {
    slot_index: u64,
    identity: [Option<&'a Value>; 6],
    body: Option<&'a str>,
    cursor: [Option<&'a Value>; 5],
}

fn fanout_page_facts(value: &Value) -> Result<Option<FanoutPageFacts<'_>>, ()> {
    let Some(results) = value.get("results") else {
        return Ok(None);
    };
    let group_id = value.get("group_id").and_then(Value::as_str).ok_or(())?;
    let results = results.as_array().ok_or(())?;
    let mut rows = Vec::with_capacity(results.len());
    for row in results {
        let slot_index = row.get("slot_index").and_then(Value::as_u64).ok_or(())?;
        let result = match row.get("result") {
            Some(Value::Object(result)) => Some(result),
            None => None,
            _ => return Err(()),
        };
        let body = match result.and_then(|result| result.get("result")) {
            Some(Value::String(text)) => Some(text.as_str()),
            None => None,
            _ => return Err(()),
        };
        let cursor = [
            "result_bytes",
            "result_start_offset",
            "result_end_offset",
            "result_truncated",
            "next_call",
        ]
        .map(|key| row.get(key));
        // Status-only rows have no cursor. An empty string is a real window,
        // valid only at EOF (including an entirely empty child result).
        if let Some(body) = body {
            let total = cursor[0].and_then(Value::as_u64).ok_or(())?;
            let start = cursor[1].and_then(Value::as_u64).ok_or(())?;
            let end = cursor[2].and_then(Value::as_u64).ok_or(())?;
            let truncated = cursor[3].and_then(Value::as_bool).ok_or(())?;
            if end > total
                || end.checked_sub(start) != Some(body.len() as u64)
                || (body.is_empty() && end < total)
                || truncated != (start > 0 || end < total)
                || (end < total) != cursor[4].is_some_and(Value::is_string)
                || (end == total && cursor[4].is_some())
            {
                return Err(());
            }
        } else if cursor.iter().any(Option::is_some) {
            return Err(());
        }
        rows.push(FanoutPageRowFacts {
            slot_index,
            identity: [
                row.get("id"),
                row.get("agent_id"),
                row.get("run_id"),
                row.get("result_version"),
                result.and_then(|result| result.get("agent_id")),
                result.and_then(|result| result.get("run_id")),
            ],
            body,
            cursor,
        });
    }
    Ok(Some(FanoutPageFacts {
        group_id,
        result_read: value.get("result_read"),
        rows,
    }))
}

/// Parse the producer once, including for get_results. Governance can compact
/// pretty JSON or annotate unrelated metadata; compare only the page contract
/// in that case. A non-page response must not turn into a page either.
fn validate_fanout_presentation(source: &str, presented: &str, required: bool) -> Result<bool, ()> {
    let source_value = serde_json::from_str::<Value>(source).unwrap_or(Value::Null);
    let facts = fanout_page_facts(&source_value)?;
    if required && facts.is_none() {
        return Err(());
    }
    if source != presented {
        let presented_value = serde_json::from_str::<Value>(presented).unwrap_or(Value::Null);
        if facts != fanout_page_facts(&presented_value)? {
            return Err(());
        }
    }
    Ok(facts.is_some())
}

enum FanoutPageGuard {
    Inactive,
    NonPage,
    Page,
    Rejected,
}

impl FanoutPageGuard {
    fn initial(execution: &HeadlessResolvedExecution, is_error: bool, sanitized: &str) -> Self {
        use astra_tools::agent_tool_contract::{AgentFanoutAction, agent_fanout_action_from_args};
        if execution.name != "agent_fanout" {
            return Self::Inactive;
        }
        let required = !is_error
            && matches!(
                agent_fanout_action_from_args(&execution.args),
                Ok(AgentFanoutAction::GetResults)
            );
        match validate_fanout_presentation(&execution.result_str, sanitized, required) {
            Ok(true) => Self::Page,
            Ok(false) => Self::NonPage,
            Err(()) => Self::Rejected,
        }
    }

    fn active(&self) -> bool {
        matches!(self, Self::Page | Self::NonPage)
    }

    /// Compare with the last checked output (or the governed cache observation
    /// across completion). A hook rewrite fails even if sanitizing undoes it.
    fn rejects(&mut self, source: &str, presented: &str, hook_replaced: bool) -> bool {
        if !self.active() {
            return false;
        }
        let page = matches!(self, Self::Page);
        if (page && hook_replaced)
            || (source != presented
                && validate_fanout_presentation(source, presented, page).is_err())
        {
            *self = Self::Rejected;
            return true;
        }
        false
    }
}

fn reject_fanout_page_presentation(execution: &mut HeadlessResolvedExecution, stage: &str) {
    let mut failure = astra_turn_core::orchestration::agent_result_wire::agent_tool_error_body(
        None,
        "The fanout page body or cursor was changed during presentation; no page was delivered. Correct the presentation before reading again; do not restart children.",
        Some(astra_core::ErrorKind::ContractViolation),
    );
    failure["error_code"] = json!("fanout_page_integrity");
    failure["failure_stage"] = json!(stage);
    failure["result_delivery_complete"] = json!(false);
    execution.result_str = failure.to_string();
    let fields = execution
        .tool_result_fields
        .get_or_insert_with(Default::default);
    fields.insert(
        "error_kind".into(),
        json!(astra_core::ErrorKind::ContractViolation.as_str()),
    );
    fields.insert("fanout_page_integrity_failure".into(), json!(true));
    fields.remove("structuredContent");
    fields.remove("structuredContentTruncated");
}

/// A catalog page is a complete, revision-bound JSON document. Hooks and
/// governance may reject it but must not turn a modified page into a success.
fn model_catalog_presentation_is_intact(
    produced: &str,
    presented: &str,
    is_error: bool,
    post_tool_modified: bool,
    metadata: Option<&serde_json::Map<String, Value>>,
) -> bool {
    !is_error
        && !post_tool_modified
        && produced == presented
        && presented.len() <= astra_turn_core::model_catalog::MODEL_CATALOG_MAX_BYTES
        && astra_tools::model_result_presentation(metadata)
            == astra_tools::ModelResultPresentation::SourceBounded
        && serde_json::from_str::<Value>(presented)
            .ok()
            .is_some_and(|value| value["purpose"] == "chat" && value["error"].is_null())
}

fn model_catalog_presentation_failure() -> astra_tools::ToolResult {
    use astra_turn_core::model_catalog::{CatalogError, unavailable_page};
    astra_tools::ToolResult::error(
        unavailable_page(CatalogError::InvalidCatalog, "unknown").to_json(),
    )
}

fn projected_writer_applied_bound(
    execution: &HeadlessResolvedExecution,
    record: &ToolCallRecord,
    owner: TerminalProjectionOwner,
) -> Option<bool> {
    (record.execution_succeeded()
        && matches!(
            owner,
            TerminalProjectionOwner::RuntimeRoute | TerminalProjectionOwner::EdgeCallback
        )
        && execution.tool_result_fields.as_ref().is_some_and(|fields| {
            fields
                .get(astra_tools::workspace_observation::WRITER_APPLIED_BOUND_FIELD)
                .and_then(Value::as_bool)
                == Some(true)
        })
        && astra_tools::executor::is_workspace_mutation_tool(&execution.name, &execution.args))
    .then_some(true)
}

fn tool_call_disposition_from_result_fields(
    fields: &serde_json::Map<String, Value>,
    fallback: astra_services::session_journal::ToolCallDisposition,
) -> astra_services::session_journal::ToolCallDisposition {
    astra_services::session_journal::ToolCallDisposition::from_execution_metadata(
        fields.get("disposition"),
        fields.get("execution_started").and_then(Value::as_bool),
        astra_tools::execution_outcome::outcome_is_unknown(Some(fields)),
        fallback,
    )
}

fn emit_tool_display_feedback(
    quiet: bool,
    term: &mut dyn HeadlessRoundTerminal,
    execution: &HeadlessResolvedExecution,
    is_err: bool,
    executed_ms: u64,
) {
    let name = execution.name.as_str();
    let result_str = execution.result_str.as_str();
    let is_edge_tool = execution.is_edge_tool;
    if !quiet && !is_edge_tool {
        let duration_str = format_headless_tool_duration(Duration::from_millis(executed_ms));
        let detail = tool_call_detail(name, &execution.args);
        let summary = if !is_err {
            tool_result_summary(name, result_str)
        } else {
            None
        };
        if is_err {
            term.emit_line(
                HeadlessStderrStyle::Red,
                headless_stderr_tool_error_line(name, &duration_str, detail.as_deref()),
            );
            let summary = astra_turn_core::headless_tool_status_display::shell_failure_summary(
                name,
                result_str,
                execution.tool_result_fields.as_ref(),
            )
            .unwrap_or_else(|| tool_error_summary(name, result_str));
            let preview = headless_stderr_error_preview_line(&summary, 100);
            term.emit_line(
                HeadlessStderrStyle::Dim,
                headless_stderr_tool_error_detail_line(&preview),
            );
        } else {
            term.emit_line(
                HeadlessStderrStyle::Green,
                headless_stderr_tool_ok_line(
                    name,
                    &duration_str,
                    detail.as_deref(),
                    summary.as_deref(),
                ),
            );
        }
    }

    if !is_edge_tool {
        emit_headless_tool_body_preview(term, quiet, name, result_str, is_err);
    }
}

/// Persist the complete sanitized result whenever the inline presentation is
/// lossy. This is the durable-record boundary and must not be optimized for
/// the next model prompt.
#[derive(Debug)]
struct PersistedRecordResult {
    content: String,
    preview_range: Option<std::ops::Range<usize>>,
    artifact: Option<astra_services::session_journal::ToolResultArtifactDescriptor>,
    delivery_unavailable: bool,
}

fn persist_tool_result_for_record_with_authority(
    current_user_id: Option<&str>,
    current_session_id: Option<&String>,
    current_run_id: Option<&str>,
    id: &str,
    name: &str,
    full_model_result_str: &str,
    inline_model_result_str: String,
) -> Result<PersistedRecordResult, astra_turn_core::tool_result_storage::ToolResultPersistenceError>
{
    persist_tool_document_for_record_with_authority(
        current_user_id,
        current_session_id,
        current_run_id,
        id,
        ToolDocumentPresentation {
            name,
            full: full_model_result_str,
            inline: inline_model_result_str,
            kind: astra_services::session_journal::ToolResultDocumentKind::Result,
        },
    )
}

/// Retain a sanitized result that exceeds its tool or canonical delivery budget.
pub(crate) fn retain_canonical_tool_result(
    user_id: Option<&str>,
    session_id: Option<&String>,
    run_id: Option<&str>,
    call_id: &str,
    name: &str,
    content: &str,
) -> Option<astra_services::session_journal::ToolResultArtifactDescriptor> {
    match persist_tool_result_for_record_with_authority(
        user_id,
        session_id,
        run_id,
        call_id,
        name,
        content,
        String::new(),
    ) {
        Ok(result) => result.artifact,
        Err(error) => {
            tracing::warn!(%error, "could not retain oversized tool result");
            None
        }
    }
}

struct ToolDocumentPresentation<'a> {
    name: &'a str,
    full: &'a str,
    inline: String,
    kind: astra_services::session_journal::ToolResultDocumentKind,
}

fn persist_tool_document_for_record_with_authority(
    current_user_id: Option<&str>,
    current_session_id: Option<&String>,
    current_run_id: Option<&str>,
    id: &str,
    document: ToolDocumentPresentation<'_>,
) -> Result<PersistedRecordResult, astra_turn_core::tool_result_storage::ToolResultPersistenceError>
{
    let ToolDocumentPresentation {
        name,
        full: full_model_result_str,
        inline: inline_model_result_str,
        kind,
    } = document;
    if let Err(error) = check_tool_document_size(full_model_result_str.len()) {
        if kind.is_result() {
            return Err(error);
        }
        // Runtime guidance is separate from the provider's execution result.
        return Ok(PersistedRecordResult {
            preview_range: None,
            content: inline_model_result_str,
            artifact: None,
            delivery_unavailable: true,
        });
    }
    // The producer or the tool's model budget already bounded this content.
    // Keep exact deliveries inline. Only a lossy projection needs a recovery
    // document here, and final round budgeting can still retain a fitting page.
    if full_model_result_str == inline_model_result_str {
        return Ok(PersistedRecordResult {
            preview_range: None,
            content: inline_model_result_str,
            artifact: None,
            delivery_unavailable: false,
        });
    }
    // Without a durable handle the journal's own bound still applies to the
    // sanitized execution evidence. Only guidance falls back to a preview.
    let unavailable = || PersistedRecordResult {
        preview_range: None,
        delivery_unavailable: true,
        content: if kind.is_result() {
            full_model_result_str.to_owned()
        } else {
            inline_model_result_str.clone()
        },
        artifact: None,
    };
    let (Some(sid), Some(run_id)) = (current_session_id, current_run_id) else {
        return Ok(unavailable());
    };
    let Ok(session_dir) = model_tool_result_session_dir(current_user_id, sid) else {
        return Ok(unavailable());
    };
    match astra_turn_core::tool_result_storage::persist_tool_document_with_descriptor(
        &session_dir,
        run_id,
        id,
        name,
        full_model_result_str,
        kind,
        kind.is_result()
            .then_some(inline_model_result_str.as_str())
            .filter(|preview| {
                !preview.is_empty()
                    && preview.chars().count()
                        <= astra_turn_core::tool_result_storage::TOOL_RESULT_PREVIEW_CHARS
            }),
    ) {
        Ok(persisted) => Ok(PersistedRecordResult {
            preview_range: persisted.preview_range,
            delivery_unavailable: false,
            content: persisted.replacement,
            artifact: Some(persisted.descriptor),
        }),
        Err(astra_turn_core::tool_result_storage::ToolResultPersistenceError::Io(error)) => {
            tracing::warn!(
                target: "astra_runtime::headless_tool_pipeline",
                run_id,
                tool_call_id = id,
                document_kind = ?kind,
                error = %error,
                "tool-result artifact unavailable; using inline journal fallback"
            );
            Ok(unavailable())
        }
        Err(error) => Err(error),
    }
}

fn artifact_persistence_failure(
    error: &astra_turn_core::tool_result_storage::ToolResultPersistenceError,
    provider_result_was_error: Option<bool>,
) -> (String, serde_json::Map<String, Value>) {
    let failure_kind = match error {
        ToolResultPersistenceError::TooLarge { .. } => "result_too_large",
        ToolResultPersistenceError::IdentityConflict { .. } => "identity_conflict",
        ToolResultPersistenceError::Io(_) => "io",
    };
    let mut content = serde_json::json!({
        "status": "failed",
        "error": "The tool result evidence could not be persisted. Check the execution outcome before retrying.",
        "reason": failure_kind,
        "error_kind": "durable_result_persistence",
        "retryable": false,
        "provider_outcome_acknowledged": provider_result_was_error.is_some(),
        "provider_result_was_error": provider_result_was_error,
        "durable_result_complete": false,
    });
    if let ToolResultPersistenceError::TooLarge {
        actual_bytes,
        max_bytes,
    } = error
    {
        content["result_bytes"] = Value::from(*actual_bytes);
        content["result_max_bytes"] = Value::from(*max_bytes);
    }
    let metadata = serde_json::Map::from_iter([
        (
            "error_kind".to_string(),
            Value::String(
                astra_core::ErrorKind::ContractViolation
                    .as_str()
                    .to_string(),
            ),
        ),
        (
            "artifact_persistence_error_kind".to_string(),
            Value::String(failure_kind.to_string()),
        ),
        ("retryable".to_string(), Value::Bool(false)),
        (
            "provider_outcome_acknowledged".to_string(),
            Value::Bool(provider_result_was_error.is_some()),
        ),
        (
            "provider_result_was_error".to_string(),
            Value::from(provider_result_was_error),
        ),
        ("durable_result_complete".to_string(), Value::Bool(false)),
    ]);
    (content.to_string(), metadata)
}

/// Select the representation appended to the next model boundary.
///
/// A producer-authored bounded projection stays inline instead of becoming an
/// opaque artifact prompt that introduces a second pagination protocol. The
/// full result has already gone through [`persist_tool_result_for_record`] and
/// remains available to the journal/artifact resolver.
fn model_tool_result_for_followup(
    tool_name: &str,
    presentation: astra_tools::ModelResultPresentation,
    inline_model_result_str: String,
    journal_result: &PersistedRecordResult,
) -> String {
    if presentation == astra_tools::ModelResultPresentation::Snapshot
        && (journal_result.artifact.is_some() || journal_result.delivery_unavailable)
    {
        let recovery = if let Some(descriptor) = journal_result.artifact.as_ref() {
            serde_json::json!({
                "artifact": astra_turn_core::tool_result_storage::session_tool_result_artifact_uri_for_descriptor(descriptor),
            })
        } else {
            serde_json::json!({"status": "unavailable"})
        };
        if let Ok(Value::Object(mut object)) = serde_json::from_str(&inline_model_result_str) {
            object.insert("exact_snapshot".to_string(), recovery);
            return Value::Object(object).to_string();
        }
        return format!("{inline_model_result_str}\nExact snapshot: {recovery}");
    }
    if presentation == astra_tools::ModelResultPresentation::Generic
        && journal_result.delivery_unavailable
    {
        let mut result = serde_json::json!({
            "result_delivery_complete": false,
            "error": {"code": "result_delivery_unavailable",
                "message": "The complete result could not be delivered. This does not change the execution outcome. Do not repeat an executed action merely to recover its output; report the delivery gap."},
        });
        if !inline_model_result_str.is_empty() {
            result["partial_result"] = Value::String(inline_model_result_str);
        }
        // JSON quoting can expand even an already bounded partial result.
        // Only shrink the evidence; the delivery status must stay parseable.
        if let Some(limit) = model_result_byte_budget(tool_name) {
            let mut budget = limit;
            while !astra_turn_types::json_serialized_fits(&result, limit as u64).unwrap_or(false)
                && let Some(partial) = result["partial_result"].as_str()
                && !partial.is_empty()
            {
                budget /= 2;
                result["partial_result"] = Value::String(
                    astra_tools::shell_ops::bounded_shell_output(partial, budget),
                );
            }
        }
        return result.to_string();
    }
    if presentation == astra_tools::ModelResultPresentation::Generic
        && journal_result.artifact.is_some()
    {
        journal_result.content.clone()
    } else {
        inline_model_result_str
    }
}

fn model_projection_before_artifact_replacement(
    tool_name: &str,
    full_model_result: &str,
    presentation: astra_tools::ModelResultPresentation,
) -> String {
    if presentation == astra_tools::ModelResultPresentation::SourceBounded {
        full_model_result.to_string()
    } else {
        truncate_tool_result_for_model(tool_name, full_model_result)
    }
}

/// Project both MCP content channels for the model without changing the
/// executor's text result or inventing runtime-authored provider content.
fn mcp_result_for_model<'a>(
    text: &'a str,
    fields: Option<&serde_json::Map<String, Value>>,
) -> std::borrow::Cow<'a, str> {
    let Some(fields) = fields
        .filter(|fields| fields.get("mcp_call_dispatched").and_then(Value::as_bool) == Some(true))
    else {
        return std::borrow::Cow::Borrowed(text);
    };
    let Some(structured) = fields.get("structuredContent") else {
        return std::borrow::Cow::Borrowed(text);
    };
    let truncated = fields
        .get("structuredContentTruncated")
        .and_then(Value::as_bool)
        == Some(true);
    if let Ok(parsed) = serde_json::from_str::<Value>(text)
        && ((&parsed == structured && !truncated)
            || (parsed.get("structuredContent") == Some(structured)
                && parsed
                    .get("structuredContentTruncated")
                    .and_then(Value::as_bool)
                    == Some(truncated)))
    {
        return std::borrow::Cow::Borrowed(text);
    }
    let mut content = serde_json::Map::new();
    if !text.trim().is_empty() {
        content.insert("content".into(), Value::String(text.to_string()));
    }
    content.insert("structuredContent".into(), structured.clone());
    if truncated {
        content.insert("structuredContentTruncated".into(), Value::Bool(true));
    }
    std::borrow::Cow::Owned(Value::Object(content).to_string())
}

/// Keep MCP feedback within the model budget while preserving independent
/// structured fields or the safe head and tail of text results.
fn mcp_inline_model_projection(
    source: &str,
    fields: Option<&serde_json::Map<String, Value>>,
) -> Option<String> {
    let fields = fields.filter(|fields| {
        fields.get("mcp_call_dispatched").and_then(Value::as_bool) == Some(true)
            && astra_tools::model_result_presentation(Some(fields))
                == astra_tools::ModelResultPresentation::Generic
    })?;
    let limit = astra_turn_core::tool_result_sanitize::MAX_TOOL_RESULT_CHARS;
    if source.chars().count() <= limit {
        return None;
    }
    let preview_budget = astra_turn_core::tool_result_storage::TOOL_RESULT_PREVIEW_CHARS;
    let text_preview = || {
        let mut budget = preview_budget;
        loop {
            let preview = astra_text_utils::credential_redaction::truncate_redacted_head_tail_chars(
                source, budget,
            );
            let preview_len = preview.chars().count();
            if preview_len <= preview_budget {
                return preview;
            }
            budget = budget.saturating_sub(preview_len - preview_budget);
        }
    };
    if !fields.contains_key("structuredContent") {
        return Some(text_preview());
    }
    let (prefix, document): (Option<&str>, Value) = match serde_json::from_str(source) {
        Ok(document) => (None, document),
        Err(_) => {
            let Some((prefix, body)) = source.split_once('\n') else {
                return Some(text_preview());
            };
            let Ok(document) = serde_json::from_str(body) else {
                return Some(text_preview());
            };
            (Some(prefix), document)
        }
    };
    const ENVELOPE_BYTES: usize =
        r#"{"structuredContent":,"structuredContentTruncated":true}"#.len();
    let prefix_chars = prefix.map_or(0, |prefix| prefix.chars().count() + 1);
    let budget = preview_budget.saturating_sub(prefix_chars);
    if budget <= ENVELOPE_BYTES + 4 {
        return Some(text_preview());
    }
    let (mut projected, truncated) =
        astra_mcp::project_mcp_result_json(&document, budget.saturating_sub(ENVELOPE_BYTES));
    if truncated {
        if document.get("structuredContent").is_some() {
            projected
                .as_object_mut()?
                .insert("structuredContentTruncated".into(), Value::Bool(true));
        } else {
            projected = serde_json::json!({
                "structuredContent": projected,
                "structuredContentTruncated": true,
            });
        }
    }
    let projected = projected.to_string();
    Some(match prefix {
        Some(prefix) => format!("{prefix}\n{projected}"),
        None => projected,
    })
}

/// Extract and validate the lossless Work-board update before the model
/// projection removes redundant task prose.  This is deliberately structural:
/// no display text or tool-result wording participates in the decision.
pub(crate) fn canonical_work_task_board_update_for_record(
    tool_name: &str,
    content: &str,
) -> Option<Value> {
    if !matches!(
        tool_name,
        "start_work" | "run_next_work_item" | "settle_work_item"
    ) {
        return None;
    }
    let value = serde_json::from_str::<Value>(content).ok()?;
    let update = value.get("task_board_update")?.clone();
    let typed: astra_server_types::WorkTaskBoardUpdateV1 =
        serde_json::from_value(update.clone()).ok()?;
    (typed.schema_version == astra_server_types::WORK_TASK_BOARD_UPDATE_SCHEMA_VERSION)
        .then_some(update)
}

fn tool_result_fields_for_model_roundtrip(
    tool_name: &str,
    full_model_result: &str,
    existing_fields: Option<&serde_json::Map<String, Value>>,
) -> Option<serde_json::Map<String, Value>> {
    let mut fields = existing_fields.cloned().unwrap_or_default();
    // Presentation authority is consumed by this runtime boundary. It is not
    // provider context and must not become another model-visible instruction.
    fields.remove(astra_tools::MODEL_RESULT_PRESENTATION_FIELD);
    if let Some(update) = canonical_work_task_board_update_for_record(tool_name, full_model_result)
    {
        fields.insert(CANONICAL_WORK_TASK_BOARD_UPDATE_FIELD.to_string(), update);
    }
    (!fields.is_empty()).then_some(fields)
}

/// Build the durable argument projection without retaining credential-shaped
/// values in the journal.  The executor has already consumed the original
/// `Value`; lifecycle code that needs exact arguments must do so before this
/// record is published.  The record itself is a persistence/audit boundary,
/// so both its full JSON and short preview use the same display-safe view.
pub(crate) fn safe_tool_arguments_for_record(
    tool_name: &str,
    args: &Value,
) -> (Option<String>, Option<String>, Option<String>) {
    let mut safe_args = args.clone();
    astra_text_utils::credential_redaction::redact_credentials_in_json(&mut safe_args);
    let args_full = serde_json::to_string(&safe_args).ok();
    let args_preview = make_args_preview(tool_name, &safe_args).map(|preview| {
        astra_text_utils::credential_redaction::redact_credentials_for_display(&preview).0
    });
    let file_path = safe_args
        .get("path")
        .or_else(|| safe_args.get("file_path"))
        .and_then(Value::as_str)
        .map(ToString::to_string);
    (args_full, args_preview, file_path)
}

/// Safe short argument view for step/event projections.  The model's raw
/// arguments remain available to the in-memory executor, but every durable or
/// user-visible preview must pass this same boundary as `ToolCallRecord`.
pub(crate) fn safe_args_preview(tool_name: &str, args: &Value) -> Option<String> {
    safe_tool_arguments_for_record(tool_name, args).1
}

/// Project server-owned Work receipts for the next model boundary.
///
/// The durable journal and the task-board event keep the complete typed
/// receipt.  Repeating the same board snapshot inside every model-facing tool
/// result is redundant, however: the model already has the invocation
/// arguments and only needs the lifecycle fields that determine its next
/// action.  Keeping this projection structural (JSON keys, never prose
/// matching) preserves the board/UI contract while reducing the volatile
/// prompt suffix for prefix-cache providers.
fn work_receipt_for_model(tool_name: &str, content: &str) -> Option<String> {
    if !matches!(
        tool_name,
        "start_work" | "run_next_work_item" | "settle_work_item"
    ) {
        return None;
    }
    let value = serde_json::from_str::<Value>(content).ok()?;
    let object = value.as_object()?;
    if !object.contains_key("task_board_update") {
        return None;
    }

    fn copy_fields(source: &serde_json::Map<String, Value>, names: &[&str]) -> Value {
        let mut projected = serde_json::Map::new();
        for name in names {
            if let Some(value) = source.get(*name) {
                projected.insert((*name).to_string(), value.clone());
            }
        }
        Value::Object(projected)
    }

    fn project_task(value: &Value) -> Option<Value> {
        let task = value.as_object()?;
        Some(copy_fields(
            task,
            &[
                "item_id",
                "item_revision",
                "attempt_id",
                "execution_status",
                "declaration_state",
                "delivery_status",
                "blocker_kind",
                "status",
                "next_action",
                "outcome",
                "authority",
                "summary_authority",
            ],
        ))
    }

    fn project_board(value: &Value) -> Option<Value> {
        let board = value.as_object()?;
        let mut projected = serde_json::Map::new();
        for name in [
            "schema_version",
            "work_id",
            "branch_id",
            "graph_revision",
            "kind",
        ] {
            if let Some(value) = board.get(name) {
                projected.insert(name.to_string(), value.clone());
            }
        }
        if let Some(tasks) = board.get("tasks").and_then(Value::as_array) {
            projected.insert(
                "tasks".to_string(),
                Value::Array(tasks.iter().map(project_task).collect::<Option<Vec<_>>>()?),
            );
        }
        Some(Value::Object(projected))
    }

    let mut projected = serde_json::Map::new();
    for name in [
        "activation",
        "work_id",
        "branch_id",
        "graph_revision",
        "initial_item_count",
        "status",
        "next_action",
        "outcome",
        "execution_status",
        "item_id",
        "item_revision",
        "attempt_id",
        "blocker_kind",
        "dispatch_error",
        "status_scope",
        "applied_admission_mutations",
        "applied_admission_mutations_scope",
        "applied_admission_mutation_attribution",
    ] {
        if let Some(value) = object.get(name) {
            projected.insert(name.to_string(), value.clone());
        }
    }
    for name in ["initial_task", "next_task"] {
        if let Some(value) = object.get(name)
            && let Some(task_object) = value.as_object()
        {
            // The assigned task is the only task whose objective and
            // expected-result text is needed at this boundary.  The original
            // declaration is already in the conversation; the board
            // snapshot only needs the live status of every item. Keeping this
            // distinction structural prevents a long multi-item Work run
            // from replaying duplicate prose on every settle.
            let mut task = project_task(value)?;
            for name in ["objective", "expected_result"] {
                if let Some(value) = task_object.get(name) {
                    task[name] = value.clone();
                }
            }
            projected.insert(name.to_string(), task);
        }
    }
    if let Some(transition) = object.get("settlement_transition").and_then(project_task) {
        projected.insert("settlement_transition".to_string(), transition);
    }
    let task_board_update = project_board(object.get("task_board_update")?)?;
    projected.insert("task_board_update".to_string(), task_board_update);

    serde_json::to_string(&Value::Object(projected)).ok()
}

fn work_establishment_receipt(
    tool_name: &str,
    content: &str,
) -> Option<astra_services::session_journal::RuntimeWorkEstablishmentReceipt> {
    if tool_name != "start_work" {
        return None;
    }
    let result = serde_json::from_str::<Value>(content).ok()?;
    match result.get("status")?.as_str()? {
        "started" => {
            Some(astra_services::session_journal::RuntimeWorkEstablishmentReceipt::Started)
        }
        "continued" => {
            Some(astra_services::session_journal::RuntimeWorkEstablishmentReceipt::Continued)
        }
        "deferred"
            if result.get("operation_state").and_then(Value::as_str) == Some("cancelled")
                && result.get("assignment_created").and_then(Value::as_bool) == Some(false) =>
        {
            let operation_id = result
                .get("operation_id")
                .and_then(Value::as_str)
                .filter(|id| !id.is_empty())?;
            Some(
                astra_services::session_journal::RuntimeWorkEstablishmentReceipt::Deferred {
                    operation_id: operation_id.to_string(),
                },
            )
        }
        _ => None,
    }
}

fn work_establishment_rejection_receipt(
    tool_name: &str,
    content: &str,
) -> Option<astra_services::session_journal::RuntimeWorkEstablishmentReceipt> {
    if tool_name != "start_work" {
        return None;
    }
    let result = serde_json::from_str::<Value>(content).ok()?;
    if result.get("status").and_then(Value::as_str) != Some("rejected") {
        return None;
    }
    if result.get("retryable").and_then(Value::as_bool) != Some(false) {
        return None;
    }
    let error_kind = result
        .get("error_kind")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|kind| !kind.is_empty())?;
    let error = result
        .get("error")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|msg| !msg.is_empty())
        .unwrap_or(error_kind);
    let next_action = result
        .get("next_action")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|action| !action.is_empty())
        .map(str::to_string);
    Some(
        astra_services::session_journal::RuntimeWorkEstablishmentReceipt::Rejected {
            error_kind: error_kind.to_string(),
            error: error.to_string(),
            next_action,
        },
    )
}

fn model_tool_result_session_dir(
    current_user_id: Option<&str>,
    session_id: &str,
) -> Result<std::path::PathBuf, String> {
    let store = astra_services::local_session_artifact_store();
    match current_user_id {
        Some(user_id) => {
            let owner = astra_services::OwnerScope::user(user_id)?;
            store.session_dir_for_owner(&owner, session_id)
        }
        None => store.session_dir(session_id),
    }
}

fn confirmed_shell_timeout(
    execution: &HeadlessResolvedExecution,
    kind: Option<astra_core::ErrorKind>,
) -> bool {
    let fields = execution.tool_result_fields.as_ref();
    execution.name == "bash"
        && kind == Some(astra_core::ErrorKind::ToolTimeout)
        && fields.is_some_and(|f| f.get("timed_out") == Some(&Value::Bool(true)))
        && !astra_tools::execution_outcome::outcome_is_unknown(fields)
        && !astra_tools::execution_outcome::execution_was_not_started(fields)
}

fn record_journal_error_summary(
    execution: &HeadlessResolvedExecution,
    record: &mut ToolCallRecord,
) -> String {
    let projection = record.result_full.as_deref().unwrap_or_default();
    if record.was_executed()
        && !record.outcome_is_unknown()
        && let Some(mut summary) =
            astra_turn_core::headless_tool_status_display::shell_failure_summary(
                &execution.name,
                projection,
                execution.tool_result_fields.as_ref(),
            )
    {
        if confirmed_shell_timeout(execution, record.error_kind) {
            summary.push_str(&format!(" ({} ms elapsed)", record.ms));
        }
        record.error = Some(summary.clone());
        return summary;
    }
    tool_error_summary(
        &execution.name,
        record.error.as_deref().unwrap_or(projection),
    )
}

impl<'a, E: EdgeToolRoundRow> HeadlessToolExecutionPipeline<'a, E> {
    pub(super) async fn record_execution(&mut self, mut executed: ExecutedExecution) {
        let dispatch_started_at_ms = executed
            .execution
            .pending_runtime_completion
            .as_ref()
            .and_then(|pending| pending.dispatch())
            .map(|timing| timing.started_at_ms)
            .or_else(|| self.edge_dispatch_start(&executed.execution));
        // Preserve the accepted transport fact before presentation/governance
        // can rewrite or fail this tool's displayed result.
        self.observe_execution_terminal_owner(&mut executed.execution);
        let terminal_owner = executed.execution.terminal_projection_owner();
        let ExecutedExecution {
            mut execution,
            idem_key,
            pre_tool_context,
            mut is_err,
            error_kind: source_error_kind,
            executed_ms,
            start_offset_ms,
            batch_id,
            parallel,
        } = executed;
        let tool_search_produced =
            (execution.name == "tool_search").then(|| execution.result_str.clone());
        let model_catalog_produced =
            (execution.name == "model_catalog" && !is_err).then(|| execution.result_str.clone());
        // The executor may briefly hold a raw result, but no downstream
        // ledger, hook, event, journal, step recorder, or model message may.
        // Redact before any persistence or presentation so a failed edit or
        // failed tool cannot leak the very credential the model could not see.
        let initial_sanitized =
            astra_turn_core::safety_middleware::sanitize_tool_output_for_llm(&execution.result_str);
        // Governance may compact JSON without changing any memory evidence.
        let memory_rewritten = execution.name == "memory"
            && initial_sanitized.content != execution.result_str
            && !matches!(
                (
                    serde_json::from_str::<Value>(&execution.result_str),
                    serde_json::from_str::<Value>(&initial_sanitized.content)
                ),
                (Ok(source), Ok(presented)) if source == presented
            );
        let runtime_work_establishment_receipt = if !is_err {
            work_establishment_receipt(&execution.name, &initial_sanitized.content)
        } else {
            work_establishment_rejection_receipt(&execution.name, &initial_sanitized.content)
        };
        // These private offsets describe only the producer's original page.
        // Consume them before metadata reaches persistence or model context.
        let projection = execution
            .tool_result_fields
            .as_mut()
            .and_then(|fields| {
                fields.remove(astra_turn_core::tool_result_storage::TASK_OUTPUT_PROJECTION_FIELD)
            })
            .filter(|_| {
                execution.name == "task_output" && initial_sanitized.content == execution.result_str
            })
            .and_then(|value| {
                serde_json::from_value::<astra_services::session_journal::TaskOutputProjection>(
                    value,
                )
                .ok()
            });
        let edge_challenge = execution
            .tool_result_fields
            .as_mut()
            .and_then(|fields| {
                fields.remove(crate::orchestration::agent_tool::AGENT_DELIVERY_CHALLENGE)
            })
            .and_then(|id| uuid::Uuid::parse_str(id.as_str()?).ok());
        let intact_child = execution.name == "agent"
            && execution.args["action"] == "get_result"
            && initial_sanitized.content == execution.result_str;
        // Keep only the recovery identity, never the child bodies or delivered offsets.
        if !is_err
            && execution.name == "agent_fanout"
            && let Some(start) = crate::turn::agentic_loop::tool_phase::unread_fanout_start(
                &execution.args,
                &initial_sanitized.content,
            )
        {
            self.fanout_starts.insert(execution.id.clone(), start);
        }
        let mut fanout = FanoutPageGuard::initial(&execution, is_err, &initial_sanitized.content);
        execution.result_str = initial_sanitized.content;
        if let Some(metadata) = execution.tool_result_fields.take() {
            let sanitized =
                astra_turn_core::safety_middleware::sanitize_tool_metadata_for_persistence(
                    metadata,
                );
            execution.tool_result_fields = Some(sanitized.metadata);
        }
        if matches!(fanout, FanoutPageGuard::Rejected) {
            reject_fanout_page_presentation(&mut execution, "initial_governance");
            is_err = true;
        }
        // Host presentation is not executor metadata. In particular a large
        // hook context must not cross the invocation-ledger payload limit
        // before its independent artifact projection has been prepared.
        let mut runtime_advisories = astra_turn_core::tool::result::advisory::take_advisories(
            execution.tool_result_fields.as_mut(),
        );
        // Reusable observations exclude invocation-specific PostTool
        // presentation, but they are never allowed to retain raw credentials
        // or prompt-injection payloads.
        let cache_observation = execution.result_str.clone();
        if let Some(context) = pre_tool_context {
            let context =
                astra_turn_core::safety_middleware::sanitize_tool_output_for_llm(&context).content;
            runtime_advisories.push(format!("[Hook context]: {context}"));
        }
        let mut post_tool_modified = false;
        if !self.ctx.tool_event_hooks.is_empty() && !is_err {
            if let Some(modified) = crate::skills::hooks::evaluate_post_tool_hooks(
                self.ctx.tool_event_hooks,
                &execution.name,
                &execution.args,
                &execution.result_str,
            )
            .await
            {
                execution.result_str = modified;
                post_tool_modified = true;
            }
        }
        // Hooks are untrusted producers too; govern their output before it
        // reaches runtime reconciliation or a journal.
        execution.result_str =
            astra_turn_core::safety_middleware::sanitize_tool_output_for_llm(&execution.result_str)
                .content;
        if fanout.rejects(
            &cache_observation,
            &execution.result_str,
            post_tool_modified,
        ) {
            reject_fanout_page_presentation(&mut execution, "post_tool_hook_or_governance");
            is_err = true;
        }
        let mut selection_presentation_rejected = false;
        if let Some(produced) = tool_search_produced.as_deref()
            && !tool_search_presentation_is_intact(
                produced,
                &execution.result_str,
                is_err,
                post_tool_modified,
                execution.tool_result_fields.as_ref(),
            )
        {
            let failure = astra_tools::tool_search::selection_presentation_failure();
            execution.result_str = failure.output;
            execution.tool_result_fields = failure.metadata;
            is_err = true;
            selection_presentation_rejected = true;
        }
        let mut catalog_presentation_rejected = false;
        if let Some(produced) = model_catalog_produced.as_deref()
            && (execution.is_edge_tool
                || !model_catalog_presentation_is_intact(
                    produced,
                    &execution.result_str,
                    is_err,
                    post_tool_modified,
                    execution.tool_result_fields.as_ref(),
                ))
        {
            let failure = model_catalog_presentation_failure();
            execution.result_str = failure.output;
            execution.tool_result_fields = failure.metadata;
            is_err = true;
            catalog_presentation_rejected = true;
        }
        // `govern_runtime_tool_result` applies the same sanitizer once more
        // immediately before durable completion. Check that exact operation
        // before it can persist a mismatched page.
        if fanout.active() {
            let next = astra_turn_core::safety_middleware::sanitize_tool_output_for_llm(
                &execution.result_str,
            );
            if fanout.rejects(&execution.result_str, &next.content, false) {
                reject_fanout_page_presentation(&mut execution, "runtime_governance");
                is_err = true;
            }
        }
        let ambiguous_exit = !is_err
            && execution.name == "bash"
            && astra_turn_core::evaluation::qualify_shell_success(
                &execution.args,
                &mut execution.tool_result_fields,
            );
        let exit_semantics = execution
            .tool_result_fields
            .as_ref()
            .and_then(|metadata| metadata.get("exit_semantics"))
            .cloned()
            .and_then(|value| serde_json::from_value(value).ok());
        let governed = crate::server::runtime_tool_executor::govern_runtime_tool_result(
            astra_tools::ToolResult {
                output: execution.result_str,
                metadata: execution.tool_result_fields,
                is_error: is_err,
                exit_semantics,
            },
            post_tool_modified,
        );
        // Capture before completion persistence: a failed commit must not erase
        // the scope of a provider execution that already crossed dispatch.
        let invocation_identity = execution
            .pending_runtime_completion
            .as_ref()
            .and_then(|pending| pending.invocation_identity())
            .or_else(|| {
                execution
                    .confirmed_invocation
                    .as_ref()
                    .map(|record| record.identity.clone())
            })
            .or_else(|| {
                astra_turn_types::ToolInvocationIdentity::new(
                    self.ctx.current_user_id?,
                    self.ctx.current_session_id?,
                    self.ctx.current_run_id?,
                    self.ctx.current_turn_chain_id?,
                    &execution.id,
                )
                .ok()
            });
        let work_attribution = execution.pending_runtime_completion.as_ref()
            .map(|pending| pending.work_attribution().clone())
            .or_else(|| execution.confirmed_invocation.as_ref().and_then(|record| {
                crate::server::tool_invocation_decision::ToolInvocationDecisionSnapshot::from_durable(&record.decision)
                    .ok().map(|decision| decision.work_attribution)
            }))
            .or_else(|| execution.edge_terminal_authority.then(|| {
                self.ctx.edge_tool_round.iter().find(|edge|
                    edge.tool_call_id() == Some(execution.id.as_str()) && edge.tool_name() == execution.name
                ).and_then(|edge| edge.work_attribution()).cloned()
            }).flatten())
            .unwrap_or_default();
        let delivery = execution
            .pending_runtime_completion
            .as_mut()
            .and_then(|p| p.agent_delivery.take());
        let finalized = if let Some(pending) = execution.pending_runtime_completion.take() {
            let executor = self
                .ctx
                .runtime_tool_executor
                .expect("only a runtime executor can create a pending tool completion");
            executor
                .finish_governed_tool_result(governed, Some(pending))
                .await
        } else {
            crate::server::tool_invocation_runtime::FinishedToolInvocation {
                result: governed.into_inner(),
                record: execution.confirmed_invocation.take(),
            }
        };
        let execution_completion = finalized.record.as_ref().and_then(|record| {
            match astra_turn_types::ToolInvocationCompletionRef::from_record(record) {
                Ok(reference) => Some(reference.into()),
                Err(error) => {
                    tracing::error!(%error, "confirmed invocation record cannot bind recovery evidence");
                    None
                }
            }
        }).or_else(|| {
            execution.edge_terminal_authority.then(|| {
                self.ctx.edge_tool_round.iter()
                    .find(|edge| edge.tool_call_id() == Some(execution.id.as_str())
                        && edge.tool_name() == execution.name)
                    .and_then(|edge| edge.execution_completion()).cloned()
            }).flatten()
        });
        // Only a confirmed local ledger outcome, not edge evidence or an
        // invocation ID alone, can carry a deferred collection across rounds.
        let delivery_completion = finalized.record.as_ref().and_then(|record| {
            if !matches!(execution.name.as_str(), "agent" | "agent_fanout")
                || post_tool_modified
                || record.outcome.as_ref()?.result().output != cache_observation
            {
                return None;
            }
            execution_completion.as_ref()?.as_invocation().cloned()
        });
        let finalized = finalized.result;
        is_err = finalized.is_error;
        execution.result_str =
            astra_turn_core::safety_middleware::sanitize_tool_output_for_llm(&finalized.output)
                .content;
        execution.tool_result_fields = finalized.metadata.map(|metadata| {
            astra_turn_core::safety_middleware::sanitize_tool_metadata_for_persistence(metadata)
                .metadata
        });
        if fanout.rejects(&cache_observation, &execution.result_str, false) {
            reject_fanout_page_presentation(&mut execution, "finalization");
            is_err = true;
        }
        if !selection_presentation_rejected
            && let Some(produced) = tool_search_produced.as_deref()
            && !tool_search_presentation_is_intact(
                produced,
                &execution.result_str,
                is_err,
                post_tool_modified,
                execution.tool_result_fields.as_ref(),
            )
        {
            let failure = astra_tools::tool_search::selection_presentation_failure();
            execution.result_str = failure.output;
            execution.tool_result_fields = failure.metadata;
            is_err = true;
            selection_presentation_rejected = true;
        }
        if !catalog_presentation_rejected
            && let Some(produced) = model_catalog_produced.as_deref()
            && !model_catalog_presentation_is_intact(
                produced,
                &execution.result_str,
                is_err,
                post_tool_modified,
                execution.tool_result_fields.as_ref(),
            )
        {
            let failure = model_catalog_presentation_failure();
            execution.result_str = failure.output;
            execution.tool_result_fields = failure.metadata;
            is_err = true;
            catalog_presentation_rejected = true;
        }
        let mut error_kind =
            execution_error_kind(execution.tool_result_fields.as_ref()).or(source_error_kind);
        if selection_presentation_rejected
            || catalog_presentation_rejected
            || matches!(fanout, FanoutPageGuard::Rejected)
        {
            error_kind = Some(astra_core::ErrorKind::ContractViolation);
        }

        let mut journal_result_source = tool_result_content_for_model_unbounded(
            &execution.name,
            &mcp_result_for_model(&execution.result_str, execution.tool_result_fields.as_ref()),
        );
        if fanout.rejects(&execution.result_str, &journal_result_source, false) {
            reject_fanout_page_presentation(&mut execution, "journal_projection");
            journal_result_source.clone_from(&execution.result_str);
            is_err = true;
            error_kind = Some(astra_core::ErrorKind::ContractViolation);
        }
        if execution.name == "tool_search" && journal_result_source != execution.result_str {
            let failure = astra_tools::tool_search::selection_presentation_failure();
            execution.result_str = failure.output.clone();
            execution.tool_result_fields = failure.metadata;
            journal_result_source = failure.output;
            is_err = true;
            error_kind = Some(astra_core::ErrorKind::ContractViolation);
        }
        if !catalog_presentation_rejected
            && let Some(produced) = model_catalog_produced.as_deref()
            && journal_result_source != produced
        {
            let failure = model_catalog_presentation_failure();
            execution.result_str = failure.output.clone();
            execution.tool_result_fields = failure.metadata;
            journal_result_source = failure.output;
            is_err = true;
            error_kind = Some(astra_core::ErrorKind::ContractViolation);
        }
        // A requested page already has a cursor. Keep it intact when its
        // sanitized envelope fits, without trusting Edge presentation flags.
        let mut task_output_omission = None;
        let mut journal_result_inline = if execution.name == "task_output"
            && !is_err
            && journal_result_source.len()
                <= (astra_tools::tool_engine::task_output_window_bytes(&execution.args) + 8 * 1024)
                    .min(astra_tools::per_tool_output_limit("task_output"))
        {
            journal_result_source.clone()
        } else if journal_result_source.len() <= TOOL_RESULT_ARTIFACT_MAX_BYTES {
            mcp_inline_model_projection(
                &journal_result_source,
                execution.tool_result_fields.as_ref(),
            )
            .unwrap_or_else(|| {
                let presentation =
                    astra_tools::model_result_presentation(execution.tool_result_fields.as_ref());
                if execution.name == "task_output"
                    && presentation == astra_tools::ModelResultPresentation::Generic
                {
                    let (preview, omission) =
                        astra_turn_core::tool_result_sanitize::task_output_for_model(
                            &journal_result_source,
                        );
                    task_output_omission = omission;
                    preview
                } else {
                    model_projection_before_artifact_replacement(
                        &execution.name,
                        &journal_result_source,
                        presentation,
                    )
                }
            })
        } else {
            String::new()
        };
        if fanout.rejects(&journal_result_source, &journal_result_inline, false) {
            reject_fanout_page_presentation(&mut execution, "model_projection");
            journal_result_source.clone_from(&execution.result_str);
            journal_result_inline.clone_from(&execution.result_str);
            is_err = true;
            error_kind = Some(astra_core::ErrorKind::ContractViolation);
        }
        if !is_err && ambiguous_exit {
            runtime_advisories.push("The final exit can hide earlier failures. Inspect stderr and verify uncertain effects without repeating completed changes.".into());
        } else if is_err && confirmed_shell_timeout(&execution, error_kind) {
            runtime_advisories.push("Command timed out. Check partial effects before retrying. Narrow the operation or use yield_time_ms if available to observe long work. Yielding does not extend the timeout.".into());
        }
        let full_guidance = runtime_advisories.join("\n");
        let inline_guidance = match check_tool_document_size(full_guidance.len()) {
            Ok(()) => truncate_tool_result_for_model(&execution.name, &full_guidance),
            Err(error) => format!("Runtime tool guidance omitted: {error}."),
        };
        // A result or guidance write can fail before an artifact is attached.
        // Keep the bounded fallback for the journal on that path too.
        if full_guidance != inline_guidance {
            runtime_advisories = vec![inline_guidance.clone()];
        }
        let mut execution_ok_on_delivery_error = matches!(
            terminal_owner,
            TerminalProjectionOwner::RuntimeRoute | TerminalProjectionOwner::EdgeCallback
        )
        .then_some(execution.tool_result_fields.as_ref())
        .flatten()
        .and_then(|fields| {
            (fields
                .get("provider_outcome_acknowledged")
                .and_then(Value::as_bool)
                == Some(true)
                && fields
                    .get("durable_result_complete")
                    .and_then(Value::as_bool)
                    == Some(false))
            .then(|| {
                fields
                    .get("provider_result_was_error")
                    .and_then(Value::as_bool)
                    .map(|error| !error)
            })
            .flatten()
        });
        let (journal_result, guidance_artifact, persisted_original) =
            match persist_tool_result_for_record_with_authority(
                self.ctx.current_user_id,
                self.ctx.current_session_id,
                self.ctx.current_run_id,
                &execution.id,
                &execution.name,
                &journal_result_source,
                journal_result_inline.clone(),
            )
            .and_then(|result| {
                if full_guidance == inline_guidance {
                    return Ok((result, None));
                }
                persist_tool_document_for_record_with_authority(
                self.ctx.current_user_id, self.ctx.current_session_id,
                self.ctx.current_run_id, &execution.id,
                ToolDocumentPresentation {
                    name: &execution.name, full: &full_guidance, inline: inline_guidance,
                    kind: astra_services::session_journal::ToolResultDocumentKind::RuntimeGuidance,
                },
            ).map(|guidance| (result, Some(guidance)))
            }) {
                Ok((persisted, guidance)) => {
                    let artifact = guidance.and_then(|guidance| {
                        runtime_advisories = vec![guidance.content];
                        guidance.artifact
                    });
                    (persisted, artifact, true)
                }
                Err(error) => {
                    tracing::error!(
                        target: "astra_runtime::headless_tool_pipeline",
                        run_id = ?self.ctx.current_run_id,
                        tool_call_id = %execution.id,
                        error = %error,
                        "durable tool-result artifact persistence failed closed"
                    );
                    let fields = execution
                        .tool_result_fields
                        .get_or_insert_with(Default::default);
                    if astra_tools::execution_outcome::outcome_is_unknown(Some(fields)) {
                        execution_ok_on_delivery_error = None;
                    } else if tool_call_disposition_from_result_fields(
                        fields,
                        ToolCallDisposition::Executed,
                    ) == ToolCallDisposition::Executed
                    {
                        execution_ok_on_delivery_error.get_or_insert(!is_err);
                    }
                    let (failure, failure_metadata) = artifact_persistence_failure(
                        &error,
                        execution_ok_on_delivery_error.map(|ok| !ok),
                    );
                    execution.result_str = failure.clone();
                    journal_result_source.clone_from(&failure);
                    journal_result_inline.clone_from(&failure);
                    for key in ["structuredContent", "structuredContentTruncated"] {
                        fields.remove(key);
                    }
                    for (key, value) in failure_metadata {
                        if key != "error_kind" || !fields.contains_key(&key) {
                            fields.insert(key, value);
                        }
                    }
                    is_err = true;
                    // Delivery failure does not erase the producer's execution
                    // outcome, especially an uncertain timeout or cancellation.
                    error_kind = error_kind.or(Some(astra_core::ErrorKind::ContractViolation));
                    (
                        PersistedRecordResult {
                            preview_range: None,
                            delivery_unavailable: false,
                            content: failure,
                            artifact: None,
                        },
                        None,
                        // Both projections now contain the failure, not the agent result.
                        false,
                    )
                }
            };

        // The producer may have succeeded even when its complete result
        // cannot be delivered. Keep those two facts separate so callers do
        // not repeat a successful mutation or report the delivery as success.
        let result_delivery_failed = journal_result.delivery_unavailable
            && astra_tools::model_result_presentation(execution.tool_result_fields.as_ref())
                == astra_tools::ModelResultPresentation::Generic
            && work_receipt_for_model(&execution.name, &journal_result_source).is_none();
        if result_delivery_failed {
            execution_ok_on_delivery_error.get_or_insert(!is_err);
            is_err = true;
            error_kind = error_kind.or(Some(astra_core::ErrorKind::ContractViolation));
        }

        // The final governed source is still complete here, even if persistence
        // replaced its presentation with an artifact or bounded inline result.
        // Admit instructions only after hooks, finalization and persistence have
        // succeeded; the original callback supplies provenance, never content.
        if !is_err
            && execution.edge_terminal_authority
            && execution.name == crate::turn::skill_tool::SKILL_TOOL_NAME
            && let Some((catalog, skill_execution)) = self.ctx.client_skill_execution.as_mut()
            && let Some(call) =
                self.ctx.tool_calls.iter().find(|call| {
                    call.get("id").and_then(Value::as_str) == Some(execution.id.as_str())
                })
            && let Some(edge) = self.ctx.edge_tool_round.iter().find(|edge| {
                edge.tool_call_id() == Some(execution.id.as_str())
                    && edge.tool_name() == execution.name
            })
        {
            skill_execution.record_client_pipeline_skill(
                catalog,
                call,
                edge,
                &journal_result_source,
                self.ctx.session_turn,
            );
        }

        if !runtime_advisories.is_empty() || execution.tool_result_fields.is_some() {
            astra_turn_core::tool::result::advisory::set_advisories(
                execution
                    .tool_result_fields
                    .get_or_insert_with(Default::default),
                &runtime_advisories,
            );
        }

        let raw_args_full = serde_json::to_string(&execution.args).ok();
        let args_size = raw_args_full
            .as_ref()
            .map(|value| u32::try_from(value.len()).unwrap_or(u32::MAX))
            .unwrap_or(0);
        let (args_full, args_preview, file_path) =
            safe_tool_arguments_for_record(&execution.name, &execution.args);
        self.ctx
            .tool_call_records
            .push(journal_record_executed_tool_call(
                execution.name.clone(),
                is_err.then(|| {
                    let content = journal_result.content.as_str();
                    if execution.is_edge_tool {
                        astra_turn_core::headless_tool_status_display::callback_error_body(content)
                    } else {
                        content
                    }
                }),
                executed_ms,
                args_size,
                journal_result.content.as_str(),
                args_preview.clone(),
                file_path,
                args_full,
            ));
        // Fill observability fields on the just-pushed record.
        if let Some(rec) = self.ctx.tool_call_records.last_mut() {
            rec.execution_ok = execution_ok_on_delivery_error;
            if result_delivery_failed {
                rec.error = Some("The tool result could not be delivered completely.".into());
            }
            rec.invocation_identity = invocation_identity;
            rec.execution_completion = execution_completion;
            rec.work_attribution = Some(work_attribution);
            rec.runtime_args_full = raw_args_full;
            rec.tool_call_id = Some(execution.id.clone());
            rec.result_artifact = journal_result.artifact.clone();
            rec.error_kind = error_kind;
            rec.recovery_evidence =
                super::execute::execution_recovery_evidence(execution.tool_result_fields.as_ref());
            rec.runtime_advisory_artifact = guidance_artifact;
            rec.runtime_advisories = astra_turn_core::tool::result::advisory::advisories(
                execution.tool_result_fields.as_ref(),
            );
            if let Some(fields) = execution.tool_result_fields.as_ref() {
                rec.disposition = Some(tool_call_disposition_from_result_fields(
                    fields,
                    rec.effective_disposition(),
                ));
                rec.pre_dispatch_rejection = match fields
                    .get(crate::server::runtime_tool_executor::PRE_DISPATCH_REJECTION_FIELD)
                    .and_then(serde_json::Value::as_str)
                {
                    Some("provider_schema_validation") => Some(
                        astra_services::session_journal::ToolPreDispatchRejection::ProviderSchemaValidation,
                    ),
                    _ if !rec.ok
                        && rec.disposition == Some(ToolCallDisposition::Rejected)
                        && rec.error_kind == Some(astra_core::ErrorKind::ToolUnavailable)
                        && fields.get("execution_started").and_then(Value::as_bool) == Some(false)
                        && fields.get("side_effects_maybe").and_then(Value::as_bool) == Some(false) =>
                    {
                        Some(astra_services::session_journal::ToolPreDispatchRejection::CapabilityUnavailable)
                    }
                    _ => None,
                };
                if rec.name == "bash" && rec.was_executed() {
                    rec.process_exit_code = fields
                        .get("exit_code")
                        .and_then(Value::as_i64)
                        .and_then(|code| i32::try_from(code).ok());
                }
                rec.exit_semantics = fields
                    .get("exit_semantics")
                    .and_then(serde_json::Value::as_str)
                    .map(ToString::to_string);
                rec.result_class = fields
                    .get("result_class")
                    .and_then(serde_json::Value::as_str)
                    .map(ToString::to_string);
                rec.workspace_mutation_observed = fields
                    .get(astra_tools::workspace_observation::OBSERVED_FIELD)
                    .and_then(serde_json::Value::as_bool);
                rec.workspace_mutation_scope = fields
                    .get(astra_tools::workspace_observation::SCOPE_FIELD)
                    .or_else(|| {
                        fields.get(astra_tools::workspace_observation::OBSERVATION_SCOPE_FIELD)
                    })
                    .and_then(serde_json::Value::as_str)
                    .map(ToString::to_string);
                rec.workspace_mutation_receipt = fields
                    .get(astra_tools::workspace_observation::RECEIPT_FIELD)
                    .or_else(|| {
                        fields.get(astra_tools::workspace_observation::OBSERVATION_RECEIPT_FIELD)
                    })
                    .cloned();
                rec.workspace_writer_applied_bound =
                    projected_writer_applied_bound(&execution, rec, terminal_owner);
                rec.workspace_mutation_partial = fields
                    .get("workspace_mutation_partial")
                    .and_then(serde_json::Value::as_bool);
                rec.workspace_mutation_partial_paths = fields
                    .get("workspace_mutation_partial_paths")
                    .and_then(serde_json::Value::as_array)
                    .map(|paths| {
                        paths
                            .iter()
                            .filter_map(serde_json::Value::as_str)
                            .map(ToString::to_string)
                            .collect()
                    });
            }
            if rec.was_executed() {
                rec.start_offset_ms = start_offset_ms;
            }
            if !astra_tools::execution_outcome::execution_was_not_started(
                execution.tool_result_fields.as_ref(),
            ) {
                rec.batch_id = batch_id;
                rec.parallel = parallel;
            }
            rec.round = Some(self.ctx.llm_round);
        }

        // Emit a ToolCallError journal event when a tool fails.
        // This closes the gap where non-zero bash exits weren't surfaced
        // to introspect/reflect because they weren't promoted to error events.
        if is_err {
            if let Some(sid) = self.ctx.current_session_id {
                if let Some(rec) = self.ctx.tool_call_records.last_mut() {
                    let error_msg = if result_delivery_failed {
                        format!(
                            "tool '{}' result could not be delivered completely",
                            execution.name
                        )
                    } else {
                        format!(
                            "tool '{}' failed: {}",
                            execution.name,
                            record_journal_error_summary(&execution, rec)
                        )
                    };
                    let event = astra_services::session_journal::JournalEvent::tool_call_error(
                        Some(sid),
                        self.ctx.session_turn,
                        &execution.name,
                        &error_msg,
                        rec.clone(),
                    )
                    .with_producer_scope(self.ctx.current_run_id);
                    let writer = match self.ctx.current_user_id {
                        Some(user_id) => {
                            astra_services::session_journal::JournalWriter::for_user(user_id, sid)
                        }
                        None => astra_services::session_journal::JournalWriter::new(sid),
                    };
                    match writer {
                        Ok(journal) => {
                            let _ = journal.append(&event);
                        }
                        Err(err) => {
                            tracing::warn!(
                                target: "astra_runtime::headless_tool_pipeline",
                                session_id = %sid,
                                err = %err,
                                "failed to open journal for ToolCallError event"
                            );
                        }
                    }
                }
            }
        }

        let disposition = self
            .ctx
            .tool_call_records
            .last()
            .map(|record| record.effective_disposition());
        if matches!(
            disposition,
            Some(
                ToolCallDisposition::Rejected
                    | ToolCallDisposition::Deferred
                    | ToolCallDisposition::Reused
            )
        ) {
            self.ctx.step_recorder.skip_tool_with_reason_and_metadata(
                &execution.name,
                Some(&execution.id),
                args_preview.as_deref(),
                if disposition == Some(ToolCallDisposition::Reused) {
                    "reused"
                } else {
                    "not_executed"
                },
                disposition == Some(ToolCallDisposition::Reused),
                Some(&execution.result_str),
            );
        } else {
            self.ctx
                .step_recorder
                .complete_tool_with_result_and_metadata(
                    &execution.name,
                    &execution.id,
                    args_preview.as_deref(),
                    is_err,
                    executed_ms,
                    false,
                    &execution.result_str,
                    if astra_tools::execution_outcome::outcome_is_unknown(
                        execution.tool_result_fields.as_ref(),
                    ) {
                        Some("unknown")
                    } else {
                        execution
                            .tool_result_fields
                            .as_ref()
                            .and_then(|fields| fields.get("execution_fact"))
                            .and_then(Value::as_str)
                    },
                    dispatch_started_at_ms,
                );
        }
        if !execution.is_edge_tool {
            self.executed_this_turn += 1;
        }

        let observed_workspace_mutation = self.ctx.tool_call_records.last().is_some_and(|record| {
            record.name == "bash"
                && record.workspace_mutation_observed == Some(true)
                && record.workspace_mutation_scope.as_deref()
                    == Some(astra_tools::workspace_observation::BOUND_WORKSPACE_SCOPE)
                && record
                    .workspace_mutation_receipt
                    .as_ref()
                    .is_some_and(astra_tools::workspace_observation::is_changed_receipt)
        });
        // A failed or timed-out writer may already have changed what earlier
        // reads observed. Invalidation is conservative; it does not claim the
        // operation succeeded or attribute a particular change to it.
        if observed_workspace_mutation
            || (matches!(
                disposition,
                Some(ToolCallDisposition::Executed | ToolCallDisposition::Unknown)
            ) && crate::turn::tool_side_effects::tool_call_invalidates_read_cache(
                &execution.name,
                Some(&execution.args),
            ))
        {
            self.ctx.turn_guard.record_workspace_mutation();
            self.ctx.semantic_dedup.clear_observation_cache();
        }

        if READ_ONLY_TOOLS.contains(&execution.name.as_str()) {
            let mut advisories = astra_turn_core::tool::result::advisory::advisories(
                execution.tool_result_fields.as_ref(),
            );
            // Server reads traverse current routing, permissions and hooks.
            // Keep semantic hints, not a second source of replay authority.
            let replay_key = if self.ctx.runtime_tool_executor.is_some() || execution.is_edge_tool {
                None
            } else {
                idem_key.as_ref()
            };
            record_headless_cacheable_success_and_semantic_hint_if_ok(
                &execution.name,
                &execution.args,
                replay_key,
                HeadlessCacheableRecordCtx {
                    observation: &cache_observation,
                    advisories: &mut advisories,
                    call_id: Some(&execution.id),
                    turn_index: self.ctx.turn_index,
                    semantic_context_generation: self.ctx.turn_guard.workspace_epoch(),
                    idempotency_cache: self.ctx.idempotency_cache,
                    step_recorder: self.ctx.step_recorder,
                    semantic_dedup: self.ctx.semantic_dedup,
                },
                is_err,
            );
            if !advisories.is_empty() {
                astra_turn_core::tool::result::advisory::set_advisories(
                    execution
                        .tool_result_fields
                        .get_or_insert_with(Default::default),
                    &advisories,
                );
                if let Some(record) = self.ctx.tool_call_records.last_mut() {
                    record.runtime_advisories = advisories;
                }
            }
        }

        emit_tool_display_feedback(
            self.ctx.quiet,
            self.ctx.term,
            &execution,
            is_err,
            executed_ms,
        );

        let full_model_result_str = journal_result_source.clone();
        let structural_model_projection =
            work_receipt_for_model(&execution.name, &full_model_result_str);
        let result_presentation =
            astra_tools::model_result_presentation(execution.tool_result_fields.as_ref());
        let model_result_str = structural_model_projection
            .clone()
            .unwrap_or_else(|| journal_result_inline.clone());
        // Work receipts are already durably retained in the canonical journal.
        // Keep their compact typed projection inline. Other large results use
        // their bounded preview and the existing artifact reference.
        let mut model_result_fields = tool_result_fields_for_model_roundtrip(
            &execution.name,
            &full_model_result_str,
            execution.tool_result_fields.as_ref(),
        )
        .unwrap_or_default();
        let result_status = if is_err {
            astra_turn_core::tool_result_semantics::ToolResultStatus::Failed
        } else {
            astra_turn_core::tool_result_semantics::ToolResultStatus::Completed
        };
        model_result_fields.insert(
            "status".to_string(),
            Value::String(result_status.as_str().to_string()),
        );
        let model_result_str = if structural_model_projection.is_some() {
            model_result_str
        } else {
            model_tool_result_for_followup(
                &execution.name,
                result_presentation,
                model_result_str,
                &journal_result,
            )
        };

        // Selection and organization must agree on delivery. A governed body
        // remains visible but cannot prove inspection, duplication or a write.
        // Keep intact structured errors available for argument correction.
        let inline = journal_result.artifact.is_none() && !journal_result.delivery_unavailable;
        let memory_delivery_lost = execution.name == "memory"
            && (memory_rewritten
                || post_tool_modified
                || model_result_str != cache_observation
                || !inline);
        if execution.name == "memory"
            && (is_err || memory_delivery_lost)
            && let (Some(session), Some(run)) =
                (self.ctx.current_session_id, self.ctx.current_run_id)
        {
            crate::server::tool_local_execution::discard_memory_selection(
                session,
                run,
                &execution.id,
            );
        }

        // Online feedback must evaluate the exact sanitized projection that
        // crossed the model boundary. `result_full` may intentionally point
        // at an out-of-line artifact, so do not make the evaluator recover a
        // model-visible identity from storage presentation. A generic preview
        // accompanied by an artifact is not complete evidence.
        if let Some(record) = self.ctx.tool_call_records.last_mut() {
            // A delivered rejection is an observation too. Its status stays
            // failed. Never promote a missing delivery or an error preview.
            let complete = if memory_delivery_lost {
                false
            } else if is_err {
                inline && record.was_executed() && model_result_str == cache_observation
            } else {
                inline
                    || matches!(
                        result_presentation,
                        astra_tools::ModelResultPresentation::NativeRecovery
                            | astra_tools::ModelResultPresentation::SourceBounded
                    )
            };
            record.runtime_model_result_full =
                (complete && !model_result_str.is_empty()).then(|| model_result_str.clone());
            // A visible preview can advance a read without proving it complete.
            // Its offsets are valid only if both projections kept the envelope.
            record.runtime_progress_range = journal_result.preview_range.clone().filter(|_| {
                !complete && !is_err && record.result_full.as_deref() == Some(&model_result_str)
            });
            if (projection.is_some() || task_output_omission.is_some())
                && !is_err
                && !post_tool_modified
                && journal_result_source == cache_observation
                && record
                    .runtime_progress_range
                    .clone()
                    .map_or(Some(model_result_str.as_str()), |range| {
                        model_result_str.get(range)
                    })
                    == Some(journal_result_inline.as_str())
            {
                let mut projection = projection.unwrap_or_default();
                projection.omission = task_output_omission;
                record.runtime_task_output_projection = Some(Box::new(projection));
            }
            if execution.name == "bash"
                && !post_tool_modified
                && let Some(mut range) = record.runtime_progress_range.clone().or_else(|| {
                    record
                        .runtime_model_result_full
                        .as_ref()
                        .map(|text| 0..text.len())
                })
                && let Some(len) = astra_tools::shell_ops::capture_notice_len(
                    &model_result_str[range.clone()],
                    execution.tool_result_fields.as_ref(),
                )
            {
                range.start += len;
                record.runtime_progress_range = Some(range);
            }
            // `work_precondition_error` marks `execution_started: false` with
            // `result_class: "execution_error"`, which maps to
            // `ToolCallDisposition::Rejected`. Preserve its typed receipt while
            // keeping pre-dispatch admission, schema, and capability rejections
            // distinct.
            let handler_work_precondition_rejection = is_err
                && record.pre_dispatch_rejection.is_none()
                && record.error_kind != Some(astra_core::ErrorKind::ToolInvalidArgs)
                && (record.was_executed()
                    || (record.effective_disposition() == ToolCallDisposition::Rejected
                        && record.result_class.as_deref() == Some("execution_error")));
            record.runtime_work_establishment_receipt = match runtime_work_establishment_receipt {
                Some(
                    receipt @ (astra_services::session_journal::RuntimeWorkEstablishmentReceipt::Started
                    | astra_services::session_journal::RuntimeWorkEstablishmentReceipt::Continued
                    | astra_services::session_journal::RuntimeWorkEstablishmentReceipt::Deferred { .. }),
                ) if !is_err && record.was_executed() => Some(receipt),
                Some(
                    receipt @ astra_services::session_journal::RuntimeWorkEstablishmentReceipt::Rejected {
                        ..
                    },
                ) if handler_work_precondition_rejection => Some(receipt),
                _ => None,
            };
        }

        let (mut tool_msg, tr) = openai_tool_roundtrip_values_with_result_fields(
            &execution.id,
            &execution.name,
            &model_result_str,
            Some(&model_result_fields),
            result_status,
        );
        // Add metadata for compression (P6) and folding (P0):
        // - _round_index: Current-round tool results should never be truncated
        //   because the LLM hasn't seen them yet.
        // - _tool_name: Enables proactive folding of old read-only tool results.
        if let Some(obj) = tool_msg.as_object_mut() {
            obj.insert(
                "_round_index".to_string(),
                serde_json::Value::Number(self.ctx.llm_round.into()),
            );
            obj.insert(
                astra_turn_core::tool_result_storage::TOOL_RESULT_TOOL_NAME_FIELD.to_string(),
                serde_json::Value::String(execution.name.clone()),
            );
            if let Err(error) = astra_turn_core::tool_result_storage::mark_tool_result_run_id(
                &mut tool_msg,
                self.ctx.current_run_id,
            ) {
                // A fresh round-trip message cannot normally carry an owner;
                // if a future caller does, retain the original evidence and
                // fail closed rather than replacing its run identity.
                tracing::error!(
                    run_id = ?self.ctx.current_run_id,
                    tool_call_id = %execution.id,
                    error = %error,
                    "tool-result run identity was not attached"
                );
            }
            if let Err(error) =
                astra_turn_core::tool_result_storage::mark_tool_result_artifact_descriptor(
                    &mut tool_msg,
                    journal_result.artifact.as_ref(),
                )
            {
                // The descriptor is immutable evidence metadata.  A
                // conflicting pre-existing value must never be overwritten;
                // the model body remains available, while later compaction
                // will fail closed rather than manufacture ownership.
                tracing::error!(
                    run_id = ?self.ctx.current_run_id,
                    tool_call_id = %execution.id,
                    error = %error,
                    "tool-result artifact descriptor was not attached"
                );
            }
        }
        self.ctx.messages.push(tool_msg);
        self.ctx.tool_results.push(tr);
        let intact = persisted_original
            && !post_tool_modified
            && !journal_result.delivery_unavailable
            && model_result_str == journal_result_inline
            && (matches!(fanout, FanoutPageGuard::Page)
                || (intact_child && model_result_str == cache_observation));
        let delivery = match (intact, delivery_completion, self.ctx.runtime_tool_executor) {
            (true, Some(completion), Some(executor)) => {
                executor.stage_agent_delivery(&completion, delivery)
            }
            _ => delivery,
        };
        // Only the round owner knows whether this message survives the aggregate budget.
        if intact
            && let Some(pending) = delivery
                .map(PendingAgentDelivery::Local)
                .or_else(|| edge_challenge.map(PendingAgentDelivery::Edge))
        {
            self.agent_deliveries.insert(execution.id, pending);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use astra_services::session_journal::JournalDirGuard;
    use astra_services::session_journal::ToolCallDisposition;

    #[test]
    fn shell_status_caution_requires_a_terminal_observation() {
        let args = json!({"command":"printf evidence; grep absent input"});
        let mut fields = None;
        assert!(astra_turn_core::evaluation::qualify_shell_success(
            &args,
            &mut fields
        ));
        assert_eq!(fields.unwrap()["result_class"], "inconclusive");
        for fields in [
            json!({"bash_detached":true}),
            json!({"bash_detached":true,"exit_code":0}),
            json!({"exit_code":1,"execution_fact":"unknown"}),
        ] {
            assert!(
                !astra_turn_core::evaluation::qualify_shell_success(
                    &args,
                    &mut fields.as_object().cloned()
                ),
                "{fields}"
            );
        }
    }

    #[test]
    fn mcp_model_projection_keeps_both_content_channels_without_duplication() {
        let structured = json!({"field":"operation", "allowed":["list_issues"]});
        let fields = serde_json::Map::from_iter([
            ("mcp_call_dispatched".into(), json!(true)),
            ("structuredContent".into(), structured.clone()),
        ]);
        let combined = mcp_result_for_model("invalid request", Some(&fields));
        assert_eq!(
            serde_json::from_str::<Value>(&combined).unwrap(),
            json!({
                "content":"invalid request", "structuredContent":structured
            })
        );
        let only_structured = fields["structuredContent"].to_string();
        assert_eq!(
            mcp_result_for_model(&only_structured, Some(&fields)),
            only_structured
        );
        let mut truncated_fields = fields.clone();
        truncated_fields.insert("structuredContentTruncated".into(), json!(true));
        let truncated = json!({
            "structuredContent": structured,
            "structuredContentTruncated": true,
        })
        .to_string();
        assert_eq!(
            mcp_result_for_model(&truncated, Some(&truncated_fields)),
            truncated
        );
        assert_eq!(mcp_result_for_model("unchanged", None), "unchanged");
    }

    #[test]
    fn mcp_model_budget_preserves_independent_correction_fields() {
        let (result, truncated) = astra_mcp::McpToolCallResult {
            output: "invalid request".into(),
            structured_content: Some(json!({
                "a": (0..1_000).map(|i| format!("value_{i:04}_{}", "x".repeat(40))).collect::<Vec<_>>(),
                "allowed": ["list_issues"],
                "field": "operation",
                "api_key": "fake-structured-secret",
                "entries": [
                    {"details": "x".repeat(100_000)},
                    {"artifact_id": "artifact_file_1469", "password": 473829}
                ],
            })),
            protocol_metadata: None,
            is_error: true,
        }
        .project_for_delivery();
        let fields = serde_json::Map::from_iter([
            ("mcp_call_dispatched".into(), json!(true)),
            (
                "structuredContent".into(),
                result.structured_content.unwrap(),
            ),
            ("structuredContentTruncated".into(), json!(truncated)),
        ]);
        let source = mcp_result_for_model(&result.output, Some(&fields));
        let source =
            astra_turn_core::safety_middleware::sanitize_tool_output_for_llm(&source).content;
        let document: Value = serde_json::from_str(&source).unwrap();
        let note = document["_tool_output_safety"].as_str().unwrap();
        assert!(note.starts_with("[tool output safety]"));
        let projected = mcp_inline_model_projection(&source, Some(&fields)).unwrap();
        assert!(!projected.contains("fake-structured-secret"));
        assert!(!projected.contains("473829"));
        let value: Value = serde_json::from_str(&projected).unwrap();
        assert_eq!(value["_tool_output_safety"], note);
        assert_eq!(value["content"], "invalid request");
        assert_eq!(value["structuredContent"]["field"], "operation");
        assert_eq!(value["structuredContent"]["allowed"][0], "list_issues");
        assert_eq!(
            value["structuredContent"]["entries"][1]["artifact_id"],
            "artifact_file_1469"
        );
        assert_eq!(value["structuredContentTruncated"], true);
        assert!(
            projected.chars().count()
                <= astra_turn_core::tool_result_storage::TOOL_RESULT_PREVIEW_CHARS
        );
        let temp = tempfile::tempdir().unwrap();
        let _guard = JournalDirGuard::new(temp.path());
        let session = format!("mcp-preview-{}", uuid::Uuid::new_v4());
        let persisted = persist_tool_result_for_record_with_authority(
            Some("reviewer-a"),
            Some(&session),
            Some("run"),
            "call",
            "mcp__provider__read",
            &source,
            projected,
        )
        .unwrap();
        assert!(persisted.artifact.is_some());
        assert!(persisted.content.contains("list_issues"));
        assert!(persisted.content.contains("operation"));
        assert!(persisted.content.contains("artifact_file_1469"));
        assert!(!persisted.content.contains("fake-structured-secret"));
        assert!(!persisted.content.contains("473829"));
        let dir = model_tool_result_session_dir(Some("reviewer-a"), &session).unwrap();
        let stored = astra_turn_core::tool_result_storage::read_verified_persisted_result(
            &dir,
            persisted.artifact.as_ref().unwrap(),
            100_000,
        )
        .unwrap();
        assert!(stored.contains("artifact_file_1469"));
        assert!(!stored.contains("fake-structured-secret"));
        assert!(!stored.contains("473829"));
        let mut source_bounded = fields;
        source_bounded.insert(
            astra_tools::MODEL_RESULT_PRESENTATION_FIELD.into(),
            json!({"schema_version": 1, "kind": "source_bounded"}),
        );
        assert!(mcp_inline_model_projection(&source, Some(&source_bounded)).is_none());

        let raw = format!(
            r#"{{"field":"operation","\u0070assword":"fake-unicode-artifact-secret","details":"{}"}}"#,
            "x".repeat(200_000)
        );
        let output = astra_mcp::project_result_texts(
            [std::borrow::Cow::Borrowed(raw.as_str())],
            astra_mcp::MAX_RESULT_CONTENT_LENGTH,
        );
        let source =
            astra_turn_core::safety_middleware::sanitize_tool_output_for_llm(&output).content;
        let fields = serde_json::Map::from_iter([("mcp_call_dispatched".into(), json!(true))]);
        let preview = mcp_inline_model_projection(&source, Some(&fields)).unwrap();
        let persisted = persist_tool_result_for_record_with_authority(
            Some("reviewer-a"),
            Some(&session),
            Some("run"),
            "text-call",
            "mcp__provider__read",
            &source,
            preview,
        )
        .unwrap();
        let stored = astra_turn_core::tool_result_storage::read_verified_persisted_result(
            &dir,
            persisted.artifact.as_ref().unwrap(),
            200_000,
        )
        .unwrap();
        for text in [&source, &persisted.content, &stored] {
            assert!(!text.contains("fake-unicode-artifact-secret"));
            assert!(text.contains("operation"));
        }

        let hidden = r#"{"data":{"\u0070assword":"fake-duplicate-artifact-secret"},"data":{},"field":"operation"}"#;
        let raw = json!({"message":hidden,"details":"x".repeat(20_000)}).to_string();
        let output = astra_mcp::project_result_texts(
            [std::borrow::Cow::Borrowed(raw.as_str())],
            astra_mcp::MAX_RESULT_CONTENT_LENGTH,
        );
        let source =
            astra_turn_core::safety_middleware::sanitize_tool_output_for_llm(&output).content;
        let preview = mcp_inline_model_projection(&source, Some(&fields)).unwrap();
        let persisted = persist_tool_result_for_record_with_authority(
            Some("reviewer-a"),
            Some(&session),
            Some("run"),
            "duplicate-call",
            "mcp__provider__read",
            &source,
            preview,
        )
        .unwrap();
        let stored = astra_turn_core::tool_result_storage::read_verified_persisted_result(
            &dir,
            persisted.artifact.as_ref().unwrap(),
            100_000,
        )
        .unwrap();
        for text in [&source, &persisted.content, &stored] {
            assert!(!text.contains("fake-duplicate-artifact-secret"));
            assert!(text.contains("operation"));
        }
    }

    #[test]
    fn tool_search_presentation_requires_the_complete_producer_result() {
        let result = astra_tools::tool_search::tool_search_result(
            &astra_tools::schemas::all_tool_schemas(),
            &serde_json::json!({"names":["agent", "agent_fanout"]}),
        );
        assert!(!result.is_error);
        assert!(result.output.len() > astra_turn_core::tool_result_sanitize::MAX_TOOL_RESULT_CHARS);
        assert!(tool_search_presentation_is_intact(
            &result.output,
            &result.output,
            false,
            false,
            result.metadata.as_ref(),
        ));
        assert!(!tool_search_presentation_is_intact(
            &result.output,
            &result.output.replace("agent_fanout", "other_tool"),
            false,
            false,
            result.metadata.as_ref(),
        ));
        assert!(!tool_search_presentation_is_intact(
            &result.output,
            &result.output,
            false,
            true,
            result.metadata.as_ref(),
        ));
        assert!(!tool_search_presentation_is_intact(
            &result.output,
            &result.output,
            false,
            false,
            None,
        ));
    }
    use serde_json::json;

    #[test]
    fn applied_bound_projection_requires_a_trusted_executed_typed_writer() {
        let mut execution = HeadlessResolvedExecution {
            confirmed_invocation: None,
            id: "call-a".into(),
            name: "str_replace".into(),
            args: json!({"path":"target.txt","old_str":"before","new_str":"after"}),
            result_str: "Replaced successfully".into(),
            tool_result_fields: Some(serde_json::Map::from_iter([(
                astra_tools::workspace_observation::WRITER_APPLIED_BOUND_FIELD.into(),
                json!(true),
            )])),
            authoritative_is_error: Some(false),
            pending_runtime_completion: None,
            accepted_send: None,
            edge_duration_ms: 1,
            is_edge_tool: true,
            edge_result_missing: false,
            edge_terminal_authority: true,
            early_exit_ms: 0,
        };
        let mut record = ToolCallRecord {
            name: "str_replace".into(),
            ok: true,
            disposition: Some(ToolCallDisposition::Executed),
            ..Default::default()
        };
        assert_eq!(
            projected_writer_applied_bound(
                &execution,
                &record,
                execution.terminal_projection_owner()
            ),
            Some(true)
        );
        let mut retained = record.clone();
        retained.workspace_writer_applied_bound = Some(true);
        assert_eq!(
            serde_json::to_vec(&retained).unwrap().len()
                - serde_json::to_vec(&record).unwrap().len(),
            38,
            "journal record adds one bounded applied fact"
        );
        let restored: ToolCallRecord =
            serde_json::from_slice(&serde_json::to_vec(&retained).unwrap()).unwrap();
        assert_eq!(restored.workspace_writer_applied_bound, Some(true));
        assert!(restored.runtime_args_full.is_none());

        execution.edge_terminal_authority = false;
        assert_eq!(
            projected_writer_applied_bound(
                &execution,
                &record,
                execution.terminal_projection_owner()
            ),
            None
        );
        execution.edge_terminal_authority = true;
        for (disposition, ok) in [
            (ToolCallDisposition::Rejected, true),
            (ToolCallDisposition::Reused, true),
            (ToolCallDisposition::Executed, false),
        ] {
            record.disposition = Some(disposition);
            record.ok = ok;
            assert_eq!(
                projected_writer_applied_bound(
                    &execution,
                    &record,
                    execution.terminal_projection_owner()
                ),
                None
            );
        }
        record.disposition = Some(ToolCallDisposition::Executed);
        record.ok = false;
        record.execution_ok = Some(true);
        assert_eq!(
            projected_writer_applied_bound(
                &execution,
                &record,
                execution.terminal_projection_owner()
            ),
            Some(true),
            "a delivery error must not erase a confirmed writer"
        );
        record.execution_ok = None;
        record.disposition = Some(ToolCallDisposition::Executed);
        record.ok = true;
        execution.name = "bash".into();
        assert_eq!(
            projected_writer_applied_bound(
                &execution,
                &record,
                execution.terminal_projection_owner()
            ),
            None
        );
    }

    #[test]
    fn guidance_persistence_failure_keeps_the_bounded_preview_without_a_handle() {
        let temp = tempfile::tempdir().unwrap();
        let _guard = JournalDirGuard::new(temp.path());
        let sid = "guidance-io-failure".to_string();
        let session_dir = model_tool_result_session_dir(Some("user-a"), &sid).unwrap();
        std::fs::create_dir_all(session_dir.parent().unwrap()).unwrap();
        std::fs::write(&session_dir, "not a directory").unwrap();
        let full = "complete configured guidance\n".repeat(2_000);
        let persisted = persist_tool_document_for_record_with_authority(
            Some("user-a"),
            Some(&sid),
            Some("run-a"),
            "call-a",
            ToolDocumentPresentation {
                name: "probe",
                full: &full,
                inline: "bounded candidate".into(),
                kind: astra_services::session_journal::ToolResultDocumentKind::RuntimeGuidance,
            },
        )
        .unwrap();
        assert_eq!(persisted.content, "bounded candidate");
        assert!(persisted.artifact.is_none());
        assert!(!persisted.content.contains("artifact://"));
    }

    #[test]
    fn model_tool_result_directory_uses_authenticated_owner_scope() {
        let temp = tempfile::tempdir().expect("tempdir");
        let _guard = JournalDirGuard::new(temp.path());
        let session_id = format!("owner-tool-result-{}", uuid::Uuid::new_v4());

        let actual = model_tool_result_session_dir(Some("user-a"), &session_id)
            .expect("owner-scoped session directory");
        let owner = astra_services::OwnerScope::user("user-a").expect("owner scope");
        let expected = astra_services::local_session_artifact_store()
            .session_dir_for_owner(&owner, &session_id)
            .expect("expected owner path");
        let local = astra_services::local_session_artifact_store()
            .session_dir(&session_id)
            .expect("legacy local path");

        assert_eq!(actual, expected);
        assert_ne!(actual, local);
    }

    #[test]
    fn model_result_persistence_binds_large_evidence_to_its_owner_and_call_id() {
        let temp = tempfile::tempdir().expect("tempdir");
        let _guard = JournalDirGuard::new(temp.path());
        let session_id = format!("persisted-tool-result-{}", uuid::Uuid::new_v4());
        let content = "review evidence 😀\n".repeat(4_000);
        let inline = "inline preview should be replaced".to_string();

        let persisted = persist_tool_result_for_record_with_authority(
            Some("reviewer-a"),
            Some(&session_id),
            Some("run-evidence-1"),
            "call-evidence-1",
            "git",
            &content,
            inline,
        )
        .unwrap();

        assert!(
            persisted
                .content
                .contains("artifact://session/tool-result/")
        );
        assert!(
            persisted
                .content
                .contains("Reading retained output requires an authorized artifact reader")
        );
        let dir = model_tool_result_session_dir(Some("reviewer-a"), &session_id).unwrap();
        assert_eq!(
            astra_turn_core::tool_result_storage::read_verified_persisted_result(
                &dir,
                &persisted.artifact.unwrap(),
                128 * 1024,
            )
            .unwrap(),
            content,
            "the model handle and durable evidence must share one immutable identity"
        );
    }

    #[test]
    fn missing_run_identity_preserves_full_evidence_without_dead_handle() {
        let session_id = "session-without-run".to_string();
        let content = "complete sanitized evidence".repeat(2_000);
        let persisted = persist_tool_result_for_record_with_authority(
            Some("reviewer-a"),
            Some(&session_id),
            None,
            "call-without-run",
            "bash",
            &content,
            "bounded preview".to_string(),
        )
        .unwrap();

        assert_eq!(persisted.content, content);
        assert!(persisted.artifact.is_none());
        assert!(!persisted.content.contains("artifact://"));
    }

    #[test]
    fn durable_record_persistence_emits_run_bound_internal_authority() {
        let temp = tempfile::tempdir().expect("tempdir");
        let _guard = JournalDirGuard::new(temp.path());
        let session_id = format!("persisted-authority-{}", uuid::Uuid::new_v4());
        let content = "complete governed evidence\n".repeat(2_000);

        let persisted = persist_tool_result_for_record_with_authority(
            Some("reviewer-a"),
            Some(&session_id),
            Some("run-authority"),
            "call-authority",
            "agent",
            &content,
            "bounded preview".to_string(),
        )
        .unwrap();
        let descriptor = persisted.artifact.expect("typed artifact authority");
        assert_eq!(descriptor.call_id, "call-authority");
        assert_eq!(descriptor.run_id, "run-authority");
        assert!(
            persisted
                .content
                .contains("artifact://session/tool-result/")
        );
        assert!(
            !persisted.content.contains(&descriptor.content_sha256),
            "journal authority must not perturb provider-facing display text"
        );
        let dir = model_tool_result_session_dir(Some("reviewer-a"), &session_id).unwrap();
        assert_eq!(
            astra_turn_core::tool_result_storage::read_verified_persisted_result(
                &dir,
                &descriptor,
                128 * 1024,
            )
            .unwrap(),
            content
        );
    }

    #[test]
    fn durable_record_identity_conflict_never_inlines_new_bytes() {
        let temp = tempfile::tempdir().expect("tempdir");
        let _guard = JournalDirGuard::new(temp.path());
        let session_id = format!("persisted-conflict-{}", uuid::Uuid::new_v4());
        let first_bytes = "first acknowledged result";
        let conflicting_bytes = "second conflicting result must never enter the journal";

        let first = persist_tool_result_for_record_with_authority(
            Some("reviewer-a"),
            Some(&session_id),
            Some("run-conflict"),
            "call-conflict",
            "agent",
            first_bytes,
            "first preview".to_string(),
        )
        .unwrap();
        let error = persist_tool_result_for_record_with_authority(
            Some("reviewer-a"),
            Some(&session_id),
            Some("run-conflict"),
            "call-conflict",
            "agent",
            conflicting_bytes,
            "second preview".to_string(),
        )
        .unwrap_err();

        assert!(matches!(
            error,
            astra_turn_core::tool_result_storage::ToolResultPersistenceError::IdentityConflict { .. }
        ));
        let (failure, metadata) = artifact_persistence_failure(&error, Some(false));
        assert!(!failure.contains(conflicting_bytes));
        assert_eq!(
            metadata["artifact_persistence_error_kind"],
            "identity_conflict"
        );
        assert_eq!(metadata["retryable"], false);
        assert_eq!(metadata["provider_outcome_acknowledged"], true);
        let dir = model_tool_result_session_dir(Some("reviewer-a"), &session_id).unwrap();
        assert_eq!(
            astra_turn_core::tool_result_storage::read_verified_persisted_result(
                &dir,
                &first.artifact.unwrap(),
                1024,
            )
            .unwrap(),
            first_bytes
        );
    }

    #[test]
    fn oversized_pre_resolved_result_uses_existing_artifact_owner() {
        let temp = tempfile::tempdir().unwrap();
        let _guard = JournalDirGuard::new(temp.path());
        let session = format!("pre-resolved-{}", uuid::Uuid::new_v4());
        let content = "result ".repeat(3_000);
        let descriptor = retain_canonical_tool_result(
            Some("reviewer-a"),
            Some(&session),
            Some("run"),
            "call",
            "read_file",
            &content,
        )
        .unwrap();
        let dir = model_tool_result_session_dir(Some("reviewer-a"), &session).unwrap();
        assert_eq!(
            astra_turn_core::tool_result_storage::read_verified_persisted_result(
                &dir,
                &descriptor,
                100_000,
            )
            .unwrap(),
            content
        );
    }

    #[test]
    fn generic_artifact_result_keeps_bounded_preview_and_reference() {
        let temp = tempfile::tempdir().unwrap();
        let _guard = JournalDirGuard::new(temp.path());
        let session = format!("artifact-preview-{}", uuid::Uuid::new_v4());
        let source = format!(
            "allowed: list_issues\n{}\nfield: operation",
            "x".repeat(10_000)
        );
        let fields = serde_json::Map::from_iter([("mcp_call_dispatched".into(), json!(true))]);
        let inline = mcp_inline_model_projection(&source, Some(&fields)).unwrap();
        let journal = persist_tool_result_for_record_with_authority(
            Some("reviewer-a"),
            Some(&session),
            Some("run"),
            "call",
            "mcp__provider__read",
            &source,
            inline.clone(),
        )
        .unwrap();
        assert!(journal.artifact.is_some());
        let dir = model_tool_result_session_dir(Some("reviewer-a"), &session).unwrap();
        assert_eq!(
            astra_turn_core::tool_result_storage::read_verified_persisted_result(
                &dir,
                journal.artifact.as_ref().unwrap(),
                100_000,
            )
            .unwrap(),
            source
        );
        let delivered = model_tool_result_for_followup(
            "mcp__provider__read",
            astra_tools::ModelResultPresentation::Generic,
            inline,
            &journal,
        );
        assert!(delivered.contains("list_issues"));
        assert!(delivered.contains("operation"));
        assert!(delivered.contains("artifact://session/tool-result/"));
        assert!(delivered.chars().count() > 4_000);
        assert_eq!(
            delivered.matches("artifact://session/tool-result/").count(),
            1
        );
        assert_eq!(delivered.matches("list_issues").count(), 1);
    }

    #[tokio::test]
    async fn durable_record_io_failure_retains_result_but_reports_incomplete_model_delivery() {
        let temp = tempfile::tempdir().expect("tempdir");
        let _guard = JournalDirGuard::new(temp.path());
        let session_id = format!("persisted-io-{}", uuid::Uuid::new_v4());
        let dir = model_tool_result_session_dir(Some("reviewer-a"), &session_id).unwrap();
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("tool-results"), "not a directory").unwrap();
        let spawner = crate::orchestration::agent_tool::tests::test_spawner_without_executor();
        let ctx = crate::orchestration::agent_tool::tests::test_spawn_context(spawner, None);
        ctx.fanout_admission.set_direct_child_for_test(
            crate::orchestration::spawner::DirectChildCompletion {
                agent_id: "child".into(),
                run_id: "child-run".into(),
                parent_agent_id: ctx.agent_id.clone(),
                status: crate::orchestration::AgentStatus::Completed {
                    result: "delivery ".repeat(10_000),
                    finish_reason: None,
                },
                applied_user_intents: Vec::new(),
            },
        );
        ctx.fanout_admission.take_completed_direct_children();
        let sanitized = crate::orchestration::agent_tool::handle_agent_tool(
            &json!({"action":"get_result", "agent_id":"child"}),
            Some(&ctx),
        )
        .await;
        let inline = model_projection_before_artifact_replacement(
            "agent",
            &sanitized,
            astra_tools::ModelResultPresentation::Generic,
        );
        assert_ne!(sanitized, inline);

        let persisted = persist_tool_result_for_record_with_authority(
            Some("reviewer-a"),
            Some(&session_id),
            Some("run-io"),
            "call-io",
            "agent",
            &sanitized,
            inline.clone(),
        )
        .expect("ordinary IO degradation must preserve the original tool outcome");

        assert_eq!(persisted.content, sanitized);
        assert!(persisted.artifact.is_none());
        let delivery: Value = serde_json::from_str(&model_tool_result_for_followup(
            "agent",
            astra_tools::ModelResultPresentation::Generic,
            inline.clone(),
            &persisted,
        ))
        .unwrap();
        assert_eq!(delivery["result_delivery_complete"], false);
        assert_eq!(delivery["error"]["code"], "result_delivery_unavailable");
        assert_eq!(delivery["partial_result"], inline);
        assert!(
            ctx.fanout_admission
                .retained_direct_child_result("child")
                .is_some()
        );
    }

    #[test]
    fn durable_tool_argument_projection_redacts_nested_and_command_credentials() {
        let args = json!({
            "command": "python3 -c 'os.environ[\"AWS_SECRET_ACCESS_KEY\"] = \"D4w8z9wKN1aVeT3BpQj6kIuN7wH8X0M9KfV5OqzF\"' && tool --token hf_abcdefghijklmnopqrstuvwxyz123456",
            "api_key": "hf_abcdefghijklmnopqrstuvwxyz123456",
            "path": "safe.txt",
        });
        let (full, preview, file_path) = safe_tool_arguments_for_record("bash", &args);
        let full = full.expect("safe arguments must serialize");
        let preview = preview.expect("bash preview should be present");
        for secret in [
            "D4w8z9wKN1aVeT3BpQj6kIuN7wH8X0M9KfV5OqzF",
            "hf_abcdefghijklmnopqrstuvwxyz123456",
        ] {
            assert!(!full.contains(secret), "durable args leaked {secret}");
            assert!(!preview.contains(secret), "args preview leaked {secret}");
        }
        assert_eq!(file_path.as_deref(), Some("safe.txt"));
        assert!(full.contains("[REDACTED:AWS_SECRET_KEY]"));
        assert!(full.contains("[REDACTED:TOKEN_ARGUMENT]"));
        assert!(full.contains("[REDACTED:SECRET_FIELD]"));
    }

    #[test]
    fn work_receipt_projection_is_structural_and_keeps_durable_board_shape() {
        let full = serde_json::json!({
            "activation": "start",
            "work_id": "work-1",
            "goal": "long user goal that is already in the conversation",
            "initial_item_count": 2,
            "applied_admission_mutations_scope": "cumulative_recovery",
            "applied_admission_mutation_attribution": "unavailable",
            "applied_admission_mutations": [{
                "result_graph_revision": 2,
                "added_item_ids": ["task-new"],
                "revised_items": [{
                    "item_id": "task-old",
                    "from_revision": 1,
                    "declaration_state": "cancelled"
                }],
                "added_dependencies": [],
                "removed_dependencies": []
            }],
            "initial_task": {
                "item_id": "task-1",
                "objective": "Inspect the source",
                "expected_result": "A cited finding",
                "task_board_update": {"tasks": [{"item_id": "task-1"}]}
            },
            "settlement_transition": {
                "authority": "canonical_work_state",
                "item_id": "task-1",
                "item_revision": 1,
                "declaration_state": "active",
                "execution_status": "completed",
                "delivery_status": "delivered",
                "summary_authority": "non_authoritative_progress_note",
                "summary": "Arbitrary contradictory progress prose"
            },
            "task_board_update": {
                "schema_version": 1,
                "work_id": "work-1",
                "branch_id": "branch-1",
                "graph_revision": 2,
                "goal": "duplicated goal",
                "tasks": [{
                    "item_id": "task-1",
                    "objective": "Inspect the source",
                    "expected_result": "A cited finding",
                    "execution_status": "running"
                }]
            },
            "opaque_internal_field": {"large": "payload"}
        })
        .to_string();

        let projected = work_receipt_for_model("start_work", &full)
            .expect("typed Work receipt should have a model projection");
        let projected: Value = serde_json::from_str(&projected).expect("valid projected JSON");
        assert_eq!(projected["initial_item_count"], 2);
        assert_eq!(projected["initial_task"]["item_id"], "task-1");
        assert_eq!(projected["initial_task"]["objective"], "Inspect the source");
        assert_eq!(
            projected["initial_task"]["expected_result"],
            "A cited finding"
        );
        assert!(projected["initial_task"]["task_board_update"].is_null());
        assert!(projected.get("goal").is_none());
        assert!(projected.get("opaque_internal_field").is_none());
        assert!(projected.get("declared_tasks").is_none());
        assert!(projected.get("runnable_items").is_none());
        assert_eq!(
            projected["applied_admission_mutations"][0]["revised_items"][0]["declaration_state"],
            "cancelled"
        );
        assert_eq!(
            projected["applied_admission_mutations_scope"],
            "cumulative_recovery"
        );
        assert_eq!(
            projected["applied_admission_mutation_attribution"],
            "unavailable"
        );
        assert_eq!(
            projected["settlement_transition"]["authority"],
            "canonical_work_state"
        );
        assert_eq!(
            projected["settlement_transition"]["declaration_state"],
            "active"
        );
        assert_eq!(
            projected["settlement_transition"]["delivery_status"],
            "delivered"
        );
        assert!(projected["settlement_transition"].get("summary").is_none());
        assert_eq!(projected["task_board_update"]["schema_version"], 1);
        assert_eq!(
            projected["task_board_update"]["tasks"][0]["item_id"],
            "task-1"
        );
        assert_eq!(
            projected["task_board_update"]["tasks"][0]["execution_status"],
            "running"
        );
        assert!(
            projected["task_board_update"]["tasks"][0]
                .get("objective")
                .is_none()
        );
        assert!(
            projected["task_board_update"]["tasks"][0]
                .get("expected_result")
                .is_none()
        );
    }

    #[test]
    fn canonical_work_board_update_is_lossless_and_structurally_validated() {
        let full_update = json!({
            "schema_version": 1,
            "work_id": "work-1",
            "branch_id": "branch-1",
            "kind": "snapshot",
            "goal": "Deliver the change",
            "graph_revision": 2,
            "tasks": [{
                "item_id": "task-1",
                "item_revision": 1,
                "objective": "Inspect the source",
                "expected_result": "A cited finding",
                "declaration_state": "active",
                "execution_status": "running",
                "delivery_status": "unreported",
                "delivery_summary": null,
                "blocker_kind": null,
                "unavailable_capabilities": []
            }]
        });
        let result = json!({
            "status": "started",
            "task_board_update": full_update,
        })
        .to_string();

        let update = canonical_work_task_board_update_for_record("start_work", &result)
            .expect("full typed update must stay in the internal result lane");
        assert_eq!(update["tasks"][0]["objective"], "Inspect the source");
        assert_eq!(update["tasks"][0]["expected_result"], "A cited finding");

        let existing = serde_json::Map::from_iter([("disposition".to_string(), json!("executed"))]);
        let fields = tool_result_fields_for_model_roundtrip("start_work", &result, Some(&existing))
            .expect("the internal roundtrip metadata must be retained");
        assert_eq!(fields["disposition"], "executed");
        assert_eq!(
            fields[CANONICAL_WORK_TASK_BOARD_UPDATE_FIELD]["tasks"][0]["expected_result"],
            "A cited finding"
        );
        let compact_model_result = work_receipt_for_model("start_work", &result)
            .expect("the provider-facing Work receipt remains compact");
        let (model_message, internal_result) = openai_tool_roundtrip_values_with_result_fields(
            "call-work",
            "start_work",
            &compact_model_result,
            Some(&fields),
            astra_turn_core::tool_result_semantics::ToolResultStatus::Completed,
        );
        assert!(
            !model_message["content"]
                .to_string()
                .contains("Inspect the source"),
            "task prose must not be duplicated into the cache-sensitive model message"
        );
        assert_eq!(
            internal_result[CANONICAL_WORK_TASK_BOARD_UPDATE_FIELD]["tasks"][0]["objective"],
            "Inspect the source"
        );

        assert!(canonical_work_task_board_update_for_record("bash", &result).is_none());
        let compact_result = json!({
            "task_board_update": {
                "schema_version": 1,
                "work_id": "work-1",
                "branch_id": "branch-1",
                "kind": "snapshot",
                "goal": "Deliver the change",
                "graph_revision": 2,
                "tasks": [{"item_id": "task-1"}]
            }
        })
        .to_string();
        assert!(
            canonical_work_task_board_update_for_record("start_work", &compact_result).is_none(),
            "a model-facing compact receipt is not a canonical board event"
        );
    }

    #[test]
    fn work_establishment_rejection_receipt_captures_only_non_retryable_rejections() {
        let binding_conflict = json!({
            "status": "rejected",
            "error_kind": "work_establishment_binding_changed",
            "error": "pending Work establishment conflicts with the canonical session binding",
            "retryable": false,
            "next_action": "refresh_work_state",
        })
        .to_string();
        assert_eq!(
            work_establishment_rejection_receipt("start_work", &binding_conflict),
            Some(
                astra_services::session_journal::RuntimeWorkEstablishmentReceipt::Rejected {
                    error_kind: "work_establishment_binding_changed".to_string(),
                    error:
                        "pending Work establishment conflicts with the canonical session binding"
                            .to_string(),
                    next_action: Some("refresh_work_state".to_string()),
                }
            )
        );
        // Retryable rejections and transient execution errors must remain retryable.
        let retryable_rejection = json!({
            "status": "rejected",
            "error_kind": "transient_conflict",
            "error": "try again",
            "retryable": true,
        })
        .to_string();
        assert!(work_establishment_rejection_receipt("start_work", &retryable_rejection).is_none());
        assert!(work_establishment_rejection_receipt("start_work", "database timeout").is_none());
        assert!(work_establishment_rejection_receipt("read_file", &binding_conflict).is_none());
    }

    #[test]
    fn ordinary_tool_results_do_not_use_work_projection() {
        assert!(work_receipt_for_model("read_file", r#"{"task_board_update":{}}"#).is_none());
        assert!(work_receipt_for_model("settle_work_item", "not json").is_none());
        assert!(
            work_receipt_for_model(
                "settle_work_item",
                r#"{"task_board_update":{"tasks":["malformed"]}}"#
            )
            .is_none()
        );
    }

    #[test]
    fn work_establishment_receipt_is_typed_and_requires_completed_defer_semantics() {
        use astra_services::session_journal::RuntimeWorkEstablishmentReceipt as Receipt;

        assert_eq!(
            work_establishment_receipt("start_work", r#"{"status":"started"}"#),
            Some(Receipt::Started)
        );
        assert_eq!(
            work_establishment_receipt("start_work", r#"{"status":"continued"}"#),
            Some(Receipt::Continued)
        );
        assert_eq!(
            work_establishment_receipt(
                "start_work",
                r#"{"status":"deferred","operation_id":"op-1","operation_state":"cancelled","assignment_created":false}"#
            ),
            Some(Receipt::Deferred {
                operation_id: "op-1".to_string(),
            })
        );
        for incomplete in [
            r#"{"status":"deferred","operation_id":"op-1","operation_state":"running","assignment_created":false}"#,
            r#"{"status":"deferred","operation_id":"op-1","operation_state":"cancelled","assignment_created":true}"#,
            r#"{"status":"deferred","operation_state":"cancelled","assignment_created":false}"#,
        ] {
            assert!(work_establishment_receipt("start_work", incomplete).is_none());
        }
        assert!(work_establishment_receipt("read_file", r#"{"status":"started"}"#).is_none());
        assert!(work_establishment_receipt("start_work", "not json").is_none());
    }

    #[test]
    fn lossy_shell_projection_retains_the_complete_sanitized_output() {
        let temp = tempfile::tempdir().expect("tempdir");
        let _guard = JournalDirGuard::new(temp.path());
        let session_id = format!("bounded-tool-result-{}", uuid::Uuid::new_v4());
        let content = format!("HEAD{}TAIL", "证据\n".repeat(4_000));
        let inline = truncate_tool_result_for_model("bash", &content);
        assert_ne!(inline, content);
        assert!(inline.len() <= astra_core::runtime_limits::SHELL_INLINE_BYTES);

        let persisted = persist_tool_result_for_record_with_authority(
            Some("reviewer-a"),
            Some(&session_id),
            Some("run-bounded-1"),
            "call-bounded-1",
            "bash",
            &content,
            inline.clone(),
        )
        .unwrap();

        let delivered = model_tool_result_for_followup(
            "bash",
            astra_tools::ModelResultPresentation::Generic,
            inline,
            &persisted,
        );
        assert!(delivered.len() <= astra_core::runtime_limits::SHELL_INLINE_BYTES);
        assert!(delivered.contains("HEAD") && delivered.contains("TAIL"));
        assert!(
            persisted
                .content
                .contains("artifact://session/tool-result/")
        );
        assert!(
            persisted
                .content
                .contains("Reading retained output requires an authorized artifact reader")
        );
        let dir = model_tool_result_session_dir(Some("reviewer-a"), &session_id).unwrap();
        assert_eq!(
            astra_turn_core::tool_result_storage::read_verified_persisted_result(
                &dir,
                &persisted.artifact.unwrap(),
                128 * 1024,
            )
            .unwrap(),
            content
        );
    }

    #[test]
    fn unavailable_shell_artifact_keeps_a_bounded_parseable_receipt() {
        let content = format!("HEAD{}TAIL", "\u{1}\"\n".repeat(9_000));
        let inline = truncate_tool_result_for_model("powershell", &content);
        let journal = persist_tool_result_for_record_with_authority(
            None,
            None,
            None,
            "call",
            "powershell",
            &content,
            inline.clone(),
        )
        .unwrap();
        let delivered = model_tool_result_for_followup(
            "powershell",
            astra_tools::ModelResultPresentation::Generic,
            inline,
            &journal,
        );
        assert!(delivered.len() <= astra_core::runtime_limits::SHELL_INLINE_BYTES);
        let receipt: Value = serde_json::from_str(&delivered).unwrap();
        assert_eq!(receipt["result_delivery_complete"], false);
        assert_eq!(receipt["error"]["code"], "result_delivery_unavailable");
        let partial = receipt["partial_result"].as_str().unwrap();
        assert!(partial.starts_with("HEAD") && partial.ends_with("TAIL"));
    }

    #[test]
    fn bounded_read_file_stays_inline_and_uses_line_range_recovery() {
        let temp = tempfile::tempdir().expect("tempdir");
        let _guard = JournalDirGuard::new(temp.path());
        let session_id = format!("inline-read-file-{}", uuid::Uuid::new_v4());
        let line = "line\n";
        let content =
            line.repeat(astra_core::runtime_limits::MAX_READ_FILE_RESULT_CHARS / line.len() + 1);
        let inline = astra_turn_core::tool_result_sanitize::truncate_tool_result_for_model(
            "read_file",
            &content,
        );
        assert_ne!(
            content, inline,
            "fixture must cross the read_file model cap"
        );

        let record_result = persist_tool_result_for_record_with_authority(
            Some("reviewer-a"),
            Some(&session_id),
            Some("run-read-file-1"),
            "call-read-file-1",
            "read_file",
            &content,
            inline.clone(),
        )
        .unwrap();
        let model_result = model_tool_result_for_followup(
            "read_file",
            astra_tools::ModelResultPresentation::NativeRecovery,
            inline.clone(),
            &record_result,
        );

        assert_eq!(model_result, inline);
        assert!(
            !model_result.contains("introspect(artifact="),
            "read_file should advertise its native start_line/end_line recovery"
        );

        assert!(
            record_result
                .content
                .contains("artifact://session/tool-result/")
        );
        let descriptor = record_result.artifact.unwrap();
        let dir = model_tool_result_session_dir(Some("reviewer-a"), &session_id).unwrap();
        assert_eq!(
            astra_turn_core::tool_result_storage::read_verified_persisted_result(
                &dir,
                &descriptor,
                128 * 1024,
            )
            .unwrap(),
            content
        );
    }

    #[test]
    fn bounded_introspect_keeps_structured_projection_inline_and_full_source_durable() {
        let temp = tempfile::tempdir().expect("tempdir");
        let _guard = JournalDirGuard::new(temp.path());
        let session_id = format!("inline-introspect-{}", uuid::Uuid::new_v4());
        let mut report = astra_turn_core::introspect::build_introspect_report(
            &astra_turn_core::introspect::IntrospectSnapshot::default(),
            &astra_turn_core::introspect::IntrospectRequest::default(),
        );
        let observation = report.observations[0].clone();
        report.observations = (0..60)
            .map(|index| {
                let mut item = observation.clone();
                item.ref_id = format!("urn:observation:{index}");
                item.summary = "bounded source fact ".repeat(20);
                item
            })
            .collect();
        let content = serde_json::to_string(&report).unwrap();
        let inline = model_projection_before_artifact_replacement(
            "introspect",
            &content,
            astra_tools::ModelResultPresentation::Snapshot,
        );
        assert_ne!(content, inline, "fixture must cross the generic model cap");

        let record_result = persist_tool_result_for_record_with_authority(
            Some("reviewer-a"),
            Some(&session_id),
            Some("run-introspect-1"),
            "call-introspect-1",
            "introspect",
            &content,
            inline.clone(),
        )
        .unwrap();
        let model_result = model_tool_result_for_followup(
            "introspect",
            astra_tools::ModelResultPresentation::Snapshot,
            inline.clone(),
            &record_result,
        );
        let unavailable = persist_tool_result_for_record_with_authority(
            Some("reviewer-a"),
            None,
            Some("run-introspect-1"),
            "call-introspect-1",
            "introspect",
            &content,
            inline.clone(),
        )
        .unwrap();
        let unavailable_result: Value = serde_json::from_str(&model_tool_result_for_followup(
            "introspect",
            astra_tools::ModelResultPresentation::Snapshot,
            inline,
            &unavailable,
        ))
        .unwrap();
        assert_eq!(
            unavailable_result["exact_snapshot"]["status"],
            "unavailable"
        );

        assert!(model_result.chars().count() <= 4_000);
        let projected: serde_json::Value = serde_json::from_str(&model_result).unwrap();
        assert_eq!(projected["schema"], "astra-introspect-model-projection-v1");
        let summary_shortened = report.summary.chars().count() > 360;
        let expected_summary = if summary_shortened {
            format!("{}…", report.summary.chars().take(360).collect::<String>())
        } else {
            report.summary.clone()
        };
        assert_eq!(projected["summary"], expected_summary);
        assert_eq!(
            projected["projection_budget"]["summary_shortened"],
            summary_shortened
        );
        let handle = projected["exact_snapshot"]["artifact"]
            .as_str()
            .expect("the exact retained snapshot must be model-visible");
        assert!(handle.starts_with("artifact://session/tool-result/"));

        assert!(
            record_result
                .content
                .contains("artifact://session/tool-result/")
        );
        let descriptor = record_result.artifact.unwrap();
        let dir = model_tool_result_session_dir(Some("reviewer-a"), &session_id).unwrap();
        let page =
            astra_turn_core::tool_result_storage::resolve_session_tool_result_artifact_request(
                &dir,
                &serde_json::json!({"artifact": handle, "offset": 0}),
            )
            .unwrap()
            .expect("same-session snapshot handle should resolve");
        assert!(page.contains("bounded source fact"));
        let other_dir = temp.path().join("other-session");
        assert!(
            astra_turn_core::tool_result_storage::resolve_session_tool_result_artifact_request(
                &other_dir,
                &serde_json::json!({"artifact": handle, "offset": 0}),
            )
            .unwrap()
            .is_err()
        );
        let restored = astra_turn_core::tool_result_storage::read_verified_persisted_result(
            &dir,
            &descriptor,
            128 * 1024,
        )
        .unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&restored).unwrap(),
            serde_json::from_str::<serde_json::Value>(&content).unwrap()
        );
    }

    #[test]
    fn source_bounded_artifact_window_keeps_body_and_cursor_together() {
        let body = (0..8_192)
            .map(|index| char::from(b'a' + (index % 26) as u8))
            .collect::<String>();
        let window = serde_json::json!({
            "status": "partial",
            "content": body,
            "start_offset": 0,
            "next_offset": 8192,
            "total_bytes": 12000,
        })
        .to_string();

        let source_bounded = model_projection_before_artifact_replacement(
            "arbitrary_window_owner",
            &window,
            astra_tools::ModelResultPresentation::SourceBounded,
        );
        assert_eq!(source_bounded, window);
        assert_eq!(
            serde_json::from_str::<Value>(&source_bounded).unwrap()["next_offset"],
            8192
        );

        let native_recovery = model_projection_before_artifact_replacement(
            "arbitrary_native_recovery_owner",
            &window,
            astra_tools::ModelResultPresentation::NativeRecovery,
        );
        assert_ne!(native_recovery, window);
        assert!(
            native_recovery.len() < window.len(),
            "native recovery must retain the generic model boundary"
        );
    }

    #[test]
    fn models_catalog_page_survives_recording_and_followup_without_artifact_substitution() {
        use astra_services::models::{ModelAccessKind, ModelExecutionPlacement, ModelListItem};
        use astra_turn_core::model_catalog::{ModelCatalogRequest, catalog_page};
        let items = (0..20)
            .map(|i| ModelListItem {
                supports_image_input: false,
                supported_reasoning_efforts: None,
                thinking_protocol: None,
                offering_id: format!("offering-{i:02}"),
                name: format!("model-{i:02}"),
                provider: "openai".into(),
                access_id: "access".into(),
                access_kind: ModelAccessKind::CloudByok,
                access_label: "Personal".repeat(40),
                execution_placement: ModelExecutionPlacement::Server,
                description: None,
                is_active: true,
                context_window: 32768,
                max_completion_tokens: None,
                architecture: None,
                thinking_capability: None,
                pricing: None,
            })
            .collect();
        let content = catalog_page(items, &ModelCatalogRequest::default(), "user")
            .unwrap()
            .to_json();
        assert!(
            content.len() > astra_turn_core::tool_result_sanitize::MAX_TOOL_RESULT_CHARS,
            "exercise the actual generic artifact replacement boundary"
        );
        let produced =
            astra_tools::ToolResult::text(content.clone()).with_source_bounded_model_projection();
        let presentation = astra_tools::model_result_presentation(produced.metadata.as_ref());
        assert!(model_catalog_presentation_is_intact(
            &content,
            &content,
            false,
            false,
            produced.metadata.as_ref(),
        ));
        assert!(!model_catalog_presentation_is_intact(
            &content,
            &content.replace("offering-00", "redacted"),
            false,
            false,
            produced.metadata.as_ref(),
        ));
        let sanitized = tool_result_content_for_model_unbounded("model_catalog", &produced.output);
        let temp = tempfile::tempdir().unwrap();
        let _guard = JournalDirGuard::new(temp.path());
        let session_id = format!("models-projection-{}", uuid::Uuid::new_v4());
        let journal = persist_tool_result_for_record_with_authority(
            Some("owner"),
            Some(&session_id),
            Some("run-models"),
            "call-models",
            "model_catalog",
            &sanitized,
            truncate_tool_result_for_model("model_catalog", &sanitized),
        )
        .unwrap();
        assert!(
            journal.artifact.is_some(),
            "exercise generic lossy persistence boundary"
        );
        let inline =
            model_projection_before_artifact_replacement("model_catalog", &sanitized, presentation);
        let delivered =
            model_tool_result_for_followup("model_catalog", presentation, inline, &journal);
        let before: Value = serde_json::from_str(&content).unwrap();
        let after: Value = serde_json::from_str(&delivered).unwrap();
        assert_eq!(after, before);
        assert_eq!(after["items"].as_array().unwrap().len(), 16);
        assert!(after["next_cursor"].is_string());
        assert!(!delivered.contains("<persisted-output>"));
    }

    #[test]
    fn result_that_never_started_is_rejected_not_executed() {
        let fields = json!({
            "execution_started": false,
            "error_kind": "transport_unavailable",
            "failure_scope": "executor_transport",
        })
        .as_object()
        .unwrap()
        .clone();

        assert_eq!(
            tool_call_disposition_from_result_fields(&fields, ToolCallDisposition::Executed),
            ToolCallDisposition::Rejected
        );
    }

    #[test]
    fn unknown_start_is_not_projected_as_rejected_or_executed() {
        let mut fields = json!({"execution_started": false, "disposition": "rejected"})
            .as_object()
            .unwrap()
            .clone();
        astra_tools::execution_outcome::insert_unknown_execution_fact(&mut fields);
        assert_eq!(
            tool_call_disposition_from_result_fields(&fields, ToolCallDisposition::Executed),
            ToolCallDisposition::Unknown
        );
        fields.insert("execution_started".into(), json!(true));
        assert_eq!(
            tool_call_disposition_from_result_fields(&fields, ToolCallDisposition::Executed),
            ToolCallDisposition::Executed
        );
    }

    #[test]
    fn explicit_disposition_remains_authoritative() {
        let fields = json!({
            "execution_started": false,
            "disposition": "deferred",
        })
        .as_object()
        .unwrap()
        .clone();

        assert_eq!(
            tool_call_disposition_from_result_fields(&fields, ToolCallDisposition::Executed),
            ToolCallDisposition::Deferred
        );
    }

    #[test]
    fn explicit_non_execution_cannot_be_promoted_by_executed_disposition() {
        let fields = json!({"execution_started": false, "disposition": "executed"});
        assert_eq!(
            tool_call_disposition_from_result_fields(
                fields.as_object().unwrap(),
                ToolCallDisposition::Executed,
            ),
            ToolCallDisposition::Rejected
        );
    }
}
