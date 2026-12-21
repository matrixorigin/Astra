//! Final turn reporting, status lines, and summary rendering.

use std::time::{Duration, Instant};

use crate::cli::session::session_state::SessionState;
use crate::cli::stream::streaming_types::{StreamResult, UsageAttribution};
use astra_services::session_journal;
use crossterm::style::Stylize;

/// Build a compact tool-call summary for cross-turn context continuity.
///
/// Appended to the assistant text in history so the next turn's prompt
/// contains file paths and tool outcomes from the previous turn — without
/// storing the full tool_call / tool_result messages.
pub(crate) fn build_turn_tool_summary(records: &[session_journal::ToolCallRecord]) -> String {
    if records.is_empty() {
        return String::new();
    }

    let mut files = Vec::new();
    let mut failed = Vec::new();
    let mut unknown = Vec::new();
    let mut missing_reads = Vec::new();
    for record in records {
        if record.outcome_is_unknown() {
            let args = record
                .authoritative_args_full()
                .and_then(|raw| serde_json::from_str(raw).ok());
            let names = if astra_turn_core::tool::categories::registry()
                .is_read_only_for_recovery(&record.name, args.as_ref())
            {
                &mut missing_reads
            } else {
                &mut unknown
            };
            if !names.contains(&record.name.as_str()) {
                names.push(record.name.as_str());
            }
        }
        if !record.was_executed() {
            continue;
        }
        if record.ok
            && let Some(file_path) = record.file_path.as_deref()
            && !files.contains(&file_path)
        {
            files.push(file_path);
        }
        if !record.ok && !record.outcome_is_unknown() && !failed.contains(&record.name.as_str()) {
            failed.push(record.name.as_str());
        }
    }

    let mut parts = Vec::new();
    if !files.is_empty() {
        if files.len() <= 15 {
            parts.push(format!("files: {}", files.join(", ")));
        } else {
            parts.push(format!(
                "files: {} (+{} more)",
                files[..15].join(", "),
                files.len() - 15
            ));
        }
    }
    if !failed.is_empty() {
        parts.push(format!("failed: {}", failed.join(", ")));
    }
    // A name can cover both read and write invocations (for example, bash).
    missing_reads.retain(|name| !unknown.contains(name));
    if !missing_reads.is_empty() {
        parts.push(format!(
            "read result unavailable: {}",
            missing_reads.join(", ")
        ));
    }
    if !unknown.is_empty() {
        parts.push(format!(
            "outcome unknown (inspect before retry): {}",
            unknown.join(", ")
        ));
    }
    parts.push(format!(
        "confirmed executed tool calls: {}",
        records
            .iter()
            .filter(|record| record.was_executed())
            .count()
    ));

    format!("\n\n[Turn context: {}]", parts.join(" | "))
}

/// Build the text stored in history: assistant response + optional tool summary.
pub(crate) fn build_history_text(
    full_text: &str,
    records: &[session_journal::ToolCallRecord],
) -> String {
    let summary = build_turn_tool_summary(records);
    if summary.is_empty() {
        return full_text.to_string();
    }
    format!("{full_text}{summary}")
}

pub(crate) fn print_turn_status_line(
    state: &SessionState,
    result: &StreamResult,
    turn_start: Instant,
) {
    if state.tui_render_policy.is_some() {
        return;
    }
    let parts = compact_completion_parts(state, result, turn_start.elapsed());
    eprintln!("{}", format!("  ─ {} ─", parts.join(" · ")).dim());
    if let Some(error) = state
        .session_persistence_error
        .as_deref()
        .map(str::trim)
        .filter(|error| !error.is_empty())
    {
        eprintln!(
            "{}",
            format!("  ⚠ Session persistence degraded: {error}").yellow()
        );
    }

    if let Some(notice) = interruption_status_notice(result) {
        eprintln!("{}", format!("  ⚠ {notice}").yellow());
    }
    if let Some(warning) = context_window_warning(result) {
        eprintln!("{}", warning.yellow());
    }

    let width = crossterm::terminal::size()
        .map(|(columns, _)| columns as usize)
        .unwrap_or(80);
    eprintln!("{}", "─".repeat(width.min(72)).dim());
}

fn compact_completion_parts(
    _state: &SessionState,
    result: &StreamResult,
    elapsed: Duration,
) -> Vec<String> {
    let elapsed_str = if elapsed.as_secs() >= 60 {
        format!("{}m{:.0}s", elapsed.as_secs() / 60, elapsed.as_secs() % 60)
    } else {
        format!("{:.1}s", elapsed.as_secs_f64())
    };

    let mut parts = vec![format!("{elapsed_str} total")];
    if let Some(ttft_ms) = result.ttft_ms.filter(|ttft_ms| *ttft_ms > 0) {
        parts.push(format!("ttft {}", format_duration_ms(ttft_ms)));
    }
    if let Some(usage) = primary_usage_summary(result) {
        parts.push(usage);
    }
    if result.tool_calls_count > 0 {
        parts.push(format!(
            "{} tool{}",
            result.tool_calls_count,
            if result.tool_calls_count == 1 {
                ""
            } else {
                "s"
            }
        ));
    }
    parts
}

/// A complete inclusive input is enough to show cache reuse. Incomplete
/// evidence stays a lower bound, even when the observed subtotal is nonzero.
pub(crate) fn format_cache_usage_summary(
    cache_read: Option<u64>,
    measured_input: Option<u64>,
) -> Option<String> {
    let read = cache_read?;
    if let Some(input) = measured_input.filter(|&total| total >= read) {
        return Some(
            match (u128::from(read) * 100).checked_div(u128::from(input)) {
                Some(percent) => format!("{percent}% cached"),
                None => "0 cached".to_owned(),
            },
        );
    }
    (read > 0).then(|| format!("{} cached", format_usage_count(read, false)))
}

/// Partial sums are lower bounds. Truncate their compact decimal so rounding
/// cannot advertise a larger lower bound than the provider actually reported.
pub(crate) fn format_usage_count(tokens: u64, complete: bool) -> String {
    if complete {
        return format_token_count(tokens);
    }
    let count = if tokens >= 1_000_000 {
        format!(
            "{}.{:01}M",
            tokens / 1_000_000,
            tokens % 1_000_000 / 100_000
        )
    } else if tokens >= 1_000 {
        format!("{}.{:01}k", tokens / 1_000, tokens % 1_000 / 100)
    } else {
        tokens.to_string()
    };
    format!("≥{count}")
}

/// The only usage facts eligible for the compact primary-model summary. Raw
/// counters without attribution remain observable, but are deliberately not
/// presented as belonging to the selected model.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct PrimaryUsageProjection {
    pub fresh_input_tokens: Option<u64>,
    pub cache_read_tokens: Option<u64>,
    pub cache_creation_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
    pub observed: bool,
    pub complete: bool,
    pub measured_input_tokens: Option<u64>,
}

impl PrimaryUsageProjection {
    pub(crate) fn total_tokens(&self) -> Option<u64> {
        let lanes = [
            self.fresh_input_tokens,
            self.cache_read_tokens,
            self.cache_creation_tokens,
        ];
        let input = self
            .measured_input_tokens
            .or_else(|| lanes.into_iter().flatten().reduce(u64::saturating_add));
        match (input, self.output_tokens) {
            (Some(input), Some(output)) => Some(input.saturating_add(output)),
            _ => input.or(self.output_tokens),
        }
    }

    pub(crate) fn summary(&self) -> Option<String> {
        let Some(total) = self.total_tokens() else {
            return self.observed.then(|| "main usage unavailable".to_string());
        };
        let mut summary = format!("{} tokens", format_usage_count(total, self.complete));
        if let Some(cache) =
            format_cache_usage_summary(self.cache_read_tokens, self.measured_input_tokens)
        {
            summary.push_str(&format!(" · {cache}"));
        }
        Some(summary)
    }
}

pub(crate) fn project_primary_usage(
    attribution: &UsageAttribution,
    raw_usage_observed: bool,
) -> PrimaryUsageProjection {
    let primary = attribution.primary;
    PrimaryUsageProjection {
        fresh_input_tokens: primary.and_then(|usage| usage.fresh_input_tokens),
        cache_read_tokens: primary.and_then(|usage| usage.cache_read_tokens),
        cache_creation_tokens: primary.and_then(|usage| usage.cache_creation_tokens),
        output_tokens: primary.and_then(|usage| usage.output_tokens),
        observed: attribution.has_observed_state() || raw_usage_observed,
        complete: primary.is_some() && attribution.primary_complete,
        measured_input_tokens: primary.and(attribution.primary_input_tokens),
    }
}

/// Turn-level usage for the scrollback footer.
///
/// The canonical Explain Analyze attribution owns the number whenever it
/// exists: it is the only source that can prove which physical attempts belong
/// to the selected model. Some topologies deliver no provider-attempt facts at
/// all, and the footer must still report the turn it just ran. The turn's
/// accounted usage carries the same normalized disjoint lanes the runtime
/// bills, so it is used as a lower bound instead of dropping the segment.
///
/// An inclusive input measurement can prove the denominator even when the
/// provider omitted the write split. Otherwise show only known subtotals.
pub(crate) fn project_turn_usage(
    attribution: &UsageAttribution,
    raw_usage_observed: bool,
    accounted: Option<astra_turn_types::CanonicalTokenUsage>,
) -> PrimaryUsageProjection {
    if attribution.primary.is_some() {
        return project_primary_usage(attribution, raw_usage_observed);
    }
    let observed_elsewhere = attribution.has_observed_state() || raw_usage_observed;
    let Some(accounted) = accounted else {
        return PrimaryUsageProjection {
            observed: observed_elsewhere,
            ..PrimaryUsageProjection::default()
        };
    };
    let fresh_input_tokens = accounted.input_tokens();
    let cache_read_tokens = accounted.cached_input_tokens();
    let cache_creation_tokens = accounted.cache_creation_tokens();
    let output_tokens = accounted.output_tokens();
    let measured_input_tokens = accounted.measured_input_tokens();
    PrimaryUsageProjection {
        fresh_input_tokens,
        cache_read_tokens,
        cache_creation_tokens,
        output_tokens,
        observed: measured_input_tokens.is_some()
            || fresh_input_tokens.is_some()
            || cache_read_tokens.is_some()
            || cache_creation_tokens.is_some()
            || output_tokens.is_some()
            || observed_elsewhere,
        complete: measured_input_tokens.is_some() && output_tokens.is_some(),
        measured_input_tokens,
    }
}

fn primary_usage_summary(result: &StreamResult) -> Option<String> {
    let attribution = &result.usage_attribution;
    let raw_has_values = result.prompt_tokens > 0
        || result.completion_tokens > 0
        || result.cache_read_tokens > 0
        || result.cache_creation_tokens > 0;
    let capture_observed =
        result.token_usage_coverage.attempts > 0 || result.token_usage_coverage.unavailable > 0;
    project_primary_usage(attribution, raw_has_values || capture_observed).summary()
}

fn format_duration_ms(ms: u64) -> String {
    if ms >= 60_000 {
        format!("{}m {}s", ms / 60_000, (ms % 60_000) / 1_000)
    } else {
        format!("{:.1}s", ms as f64 / 1_000.0)
    }
}

fn format_token_count(tokens: u64) -> String {
    if tokens >= 1_000_000 {
        format!("{:.1}M", tokens as f64 / 1_000_000.0)
    } else if tokens >= 1_000 {
        format!("{:.1}k", tokens as f64 / 1_000.0)
    } else {
        tokens.to_string()
    }
}

/// A typed terminal result owns the user-visible completion state.  The raw
/// tool ledger remains useful evidence, but it must not reopen a completed
/// assessment after runtime reconciliation has already accepted it.  When a
/// turn is interrupted or explicitly marked unverified, use the semantic
/// record-aware evaluator to explain the remaining obligation.
pub(crate) fn interruption_status_notice(result: &StreamResult) -> Option<String> {
    let interruption = result.interruption.as_ref()?;
    if let Some(user_message) = interruption
        .get("user_message")
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|message| !message.is_empty())
    {
        return Some(user_message.to_string());
    }

    let kind = result
        .interruption_kind
        .as_deref()
        .or_else(|| interruption.get("kind").and_then(serde_json::Value::as_str))?;
    let resumable = interruption
        .get("resumable")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false);
    let suffix = if resumable {
        " You can continue in the next message."
    } else {
        ""
    };
    Some(format!("[{kind}] Turn interrupted.{suffix}"))
}

/// Surface selection may deliberately throttle a large prompt far below the
/// model limit. Only the latest request can tell the user how much room remains.
fn context_window_warning(result: &StreamResult) -> Option<String> {
    use astra_turn_core::context_assembly_trace::TokenBudgetTrace;
    use astra_turn_types::{ContextWindowUsage, ContextWindowUsageSource};
    use serde::Deserialize;

    let window = result
        .observed_run_terminal
        .as_deref()
        .and_then(|terminal| terminal.last_request_context.as_ref())
        .map(|context| context.window)
        .or_else(|| {
            let (_, trace) = result.pending_context_assembly_trace.as_ref()?;
            let budget = TokenBudgetTrace::deserialize(trace.get("token_budget")?).ok()?;
            Some(ContextWindowUsage {
                used_tokens: budget.total_used.into(),
                limit_tokens: budget.max_tokens.into(),
                source: budget.usage_source,
            })
        })?;
    if window.limit_tokens == 0 {
        return None;
    }
    let used = window.used_tokens as f64 / window.limit_tokens as f64;
    let advice = if used >= 0.85 {
        "Use /compact in the TUI to reduce session history."
    } else if used >= 0.70 {
        "Use /context in the TUI for details."
    } else {
        return None;
    };
    let qualifier = if window.source == ContextWindowUsageSource::ProviderReported {
        ""
    } else {
        "about "
    };
    Some(format!(
        "  Context window {qualifier}{:.0}% used on the last request. {advice}",
        used * 100.0
    ))
}

#[cfg(test)]
mod tests {
    use super::{
        build_history_text, build_turn_tool_summary, compact_completion_parts,
        interruption_status_notice, project_turn_usage,
    };
    use astra_services::session_journal;
    use std::time::Duration;

    #[test]
    fn context_warning_uses_the_last_request_instead_of_the_tool_pressure_peak() {
        use astra_turn_core::context_assembly_trace::TokenBudgetTrace;
        let mut result = crate::tests::stub_stream_result("");
        result.budget_pressure = 0.9;
        assert!(super::context_window_warning(&result).is_none());
        for (total_used, expected) in [
            (320_000, None),
            (750_000, Some("about 75%")),
            (910_000, Some("/compact")),
        ] {
            let budget = TokenBudgetTrace {
                total_used,
                max_tokens: 1_000_000,
                ..Default::default()
            };
            result.pending_context_assembly_trace =
                Some((1, serde_json::json!({"token_budget":budget})));
            let warning = super::context_window_warning(&result);
            match expected {
                None => assert!(warning.is_none()),
                Some(text) => assert!(warning.unwrap().contains(text)),
            }
        }
    }

    fn make_record(
        name: &str,
        ok: bool,
        file_path: Option<&str>,
    ) -> session_journal::ToolCallRecord {
        session_journal::ToolCallRecord {
            name: name.into(),
            ok,
            file_path: file_path.map(|path| path.into()),
            ..Default::default()
        }
    }

    #[test]
    fn interruption_status_notice_prefers_user_message() {
        let mut result = crate::tests::stub_stream_result("");
        result.interruption = Some(serde_json::json!({
            "kind": "budget_exhausted",
            "resumable": true,
            "user_message": "[budget_exhausted] 2 tool call(s) completed. Continue next turn."
        }));
        assert_eq!(
            interruption_status_notice(&result).as_deref(),
            Some("[budget_exhausted] 2 tool call(s) completed. Continue next turn.")
        );
    }

    #[test]
    fn interruption_status_notice_falls_back_to_kind_and_resumable_hint() {
        let mut result = crate::tests::stub_stream_result("");
        result.interruption_kind = Some("context_budget".into());
        result.interruption = Some(serde_json::json!({
            "kind": "context_budget",
            "resumable": true
        }));
        assert_eq!(
            interruption_status_notice(&result).as_deref(),
            Some("[context_budget] Turn interrupted. You can continue in the next message.")
        );
    }

    #[test]
    fn interruption_status_notice_labels_answer_separately_from_unverified_execution() {
        let mut result = crate::tests::stub_stream_result("partial answer");
        result.interruption_kind = Some("execution_incomplete".into());
        result.interruption = Some(serde_json::json!({
            "kind": "execution_incomplete",
            "resumable": true,
            "user_message": "Execution did not reach a verified terminal state. Review the available execution evidence, then continue to reconcile the unfinished work."
        }));

        let notice = interruption_status_notice(&result).expect("notice");
        assert!(!notice.starts_with("Partial answer shown."));
        assert!(notice.contains("verified terminal state"));
        assert_eq!(result.full_text, "partial answer");
    }

    #[test]
    fn unclassified_overall_is_not_presented_as_primary_usage() {
        let mut state = crate::cli::session::session_state::SessionState::default();
        state.model = Some("deepseek-flash".into());
        let mut result = crate::tests::stub_stream_result("answer");
        result.prompt_tokens = 87_900;
        result.cache_read_tokens = 75_000;
        result.completion_tokens = 9;
        result.tool_calls_count = 1;

        assert_eq!(
            compact_completion_parts(&state, &result, Duration::from_millis(8_500)),
            vec![
                "8.5s total".to_string(),
                "main usage unavailable".to_string(),
                "1 tool".to_string()
            ]
        );
    }

    #[test]
    fn complete_primary_metrics_show_cache_rate_but_not_auxiliary_details() {
        let mut state = crate::cli::session::session_state::SessionState::default();
        state.model = Some("deepseek-flash".into());
        let mut result = crate::tests::stub_stream_result("answer");
        result.ttft_ms = Some(1_250);
        result.usage_attribution.primary =
            Some(crate::cli::stream::streaming_types::AttributedTokenUsage {
                fresh_input_tokens: Some(100),
                cache_read_tokens: Some(900),
                cache_creation_tokens: Some(0),
                output_tokens: Some(9),
            });
        result.usage_attribution.primary_complete = true;
        result.usage_attribution.primary_input_tokens = Some(1000);
        result.usage_attribution.primary_model = Some("deepseek-flash".into());

        assert_eq!(
            compact_completion_parts(&state, &result, Duration::from_millis(5_200)),
            vec![
                "5.2s total".to_string(),
                "ttft 1.2s".to_string(),
                "1.0k tokens · 90% cached".to_string(),
            ]
        );
    }

    #[test]
    fn incomplete_primary_metrics_do_not_claim_a_cache_rate() {
        let state = crate::cli::session::session_state::SessionState::default();
        let mut result = crate::tests::stub_stream_result("answer");
        result.usage_attribution.primary =
            Some(crate::cli::stream::streaming_types::AttributedTokenUsage {
                fresh_input_tokens: Some(100),
                cache_read_tokens: Some(900),
                cache_creation_tokens: Some(0),
                output_tokens: Some(20),
            });
        result.usage_attribution.primary_complete = false;

        let parts = compact_completion_parts(&state, &result, Duration::from_millis(5_200));
        assert!(parts.contains(&"≥1.0k tokens · ≥900 cached".to_string()));
    }

    #[test]
    fn observed_partial_usage_keeps_cache_count_without_rate() {
        assert_eq!(
            super::PrimaryUsageProjection {
                fresh_input_tokens: Some(10_392),
                output_tokens: Some(926),
                cache_read_tokens: Some(34_944),
                cache_creation_tokens: Some(0),
                observed: true,
                complete: false,
                measured_input_tokens: None
            }
            .summary()
            .as_deref(),
            Some("≥46.2k tokens · ≥34.9k cached")
        );
    }

    #[test]
    fn primary_attempt_without_usage_is_not_presented_as_zero() {
        let mut state = crate::cli::session::session_state::SessionState::default();
        state.model = Some("deepseek-flash".into());
        let mut result = crate::tests::stub_stream_result("answer");
        result.usage_attribution.primary_attempts = 1;
        result.usage_attribution.primary_model = Some("deepseek-flash".into());

        assert!(
            compact_completion_parts(&state, &result, Duration::from_millis(900))
                .contains(&"main usage unavailable".to_string())
        );
        assert!(
            !compact_completion_parts(&state, &result, Duration::from_millis(900))
                .iter()
                .any(|part| part.contains("tokens"))
        );
    }

    #[test]
    fn explicit_zero_cache_lane_renders_zero_percent() {
        assert_eq!(
            super::PrimaryUsageProjection {
                fresh_input_tokens: Some(100),
                output_tokens: Some(9),
                cache_read_tokens: Some(0),
                cache_creation_tokens: Some(0),
                observed: true,
                complete: true,
                measured_input_tokens: Some(100)
            }
            .summary()
            .as_deref(),
            Some("109 tokens · 0% cached")
        );
    }

    #[test]
    fn complete_input_keeps_cache_rate_when_output_is_unknown() {
        assert_eq!(
            super::PrimaryUsageProjection {
                fresh_input_tokens: Some(100),
                output_tokens: None,
                cache_read_tokens: Some(900),
                cache_creation_tokens: Some(0),
                observed: true,
                complete: false,
                measured_input_tokens: Some(1_000)
            }
            .summary()
            .as_deref(),
            Some("≥1.0k tokens · 90% cached")
        );
    }

    #[test]
    fn cache_summary_distinguishes_unknown_zero_partial_and_complete() {
        assert_eq!(super::format_usage_count(19_999, false), "≥19.9k");
        assert_eq!(super::format_usage_count(1_999_999, false), "≥1.9M");
        assert_eq!(super::format_usage_count(19_999, true), "20.0k");
        for (read, measured, expected) in [
            (None, Some(100), None),
            (Some(0), None, None),
            (Some(900), None, Some("≥900 cached")),
            (Some(900), Some(899), Some("≥900 cached")),
            (Some(900), Some(2000), Some("45% cached")),
            (Some(0), Some(0), Some("0 cached")),
            (Some(u64::MAX / 2 + 1), Some(u64::MAX), Some("50% cached")),
        ] {
            assert_eq!(
                super::format_cache_usage_summary(read, measured).as_deref(),
                expected
            );
        }
    }

    #[test]
    fn tool_summary_empty_when_no_tools() {
        let summary = build_turn_tool_summary(&[]);
        assert!(summary.is_empty());
    }

    #[test]
    fn tool_summary_lists_successful_files_touched() {
        let records = vec![
            make_record("read_file", true, Some("src/main.rs")),
            make_record("str_replace", true, Some("src/lib.rs")),
            make_record("read_file", true, Some("src/main.rs")),
        ];

        let summary = build_turn_tool_summary(&records);
        assert!(summary.contains("files: src/main.rs, src/lib.rs"));
        assert!(summary.contains("confirmed executed tool calls: 3"));
        assert!(!summary.contains("failed:"));
    }

    #[test]
    fn tool_summary_includes_failures_without_failed_paths() {
        let records = vec![
            make_record("read_file", false, Some("rust/astra/src/bridge/mod.rs")),
            make_record(
                "str_replace",
                true,
                Some("crates/runtime/src/bridge/mod.rs"),
            ),
        ];

        let summary = build_turn_tool_summary(&records);
        assert!(summary.contains("files: crates/runtime/src/bridge/mod.rs"));
        assert!(summary.contains("failed: read_file"));
        assert!(
            !summary.contains("rust/astra"),
            "failed file paths must not be persisted into prompt-facing history: {summary}"
        );
    }

    #[test]
    fn interrupted_reads_and_possible_mutations_have_distinct_history_guidance() {
        let mut records = Vec::new();
        for name in ["list_dir", "write_file", "external_tool"] {
            let mut record = make_record(name, false, None);
            record.disposition = Some(session_journal::ToolCallDisposition::Unknown);
            records.push(record);
        }
        let summary = build_turn_tool_summary(&records);
        assert!(summary.contains("read result unavailable: list_dir"));
        assert!(summary.contains("inspect before retry): write_file, external_tool"));
        assert!(summary.contains("confirmed executed tool calls: 0"));
    }

    #[test]
    fn tool_summary_preserves_unknown_start_without_claiming_execution() {
        let mut unknown = make_record("write_file", false, Some("src/main.rs"));
        unknown.disposition = Some(session_journal::ToolCallDisposition::Unknown);
        let summary = build_turn_tool_summary(&[unknown]);
        assert!(summary.contains("outcome unknown (inspect before retry): write_file"));
        assert!(summary.contains("confirmed executed tool calls: 0"));
        assert!(!summary.contains("failed:"));
        assert!(!summary.contains("src/main.rs"));
    }

    #[test]
    fn tool_summary_caps_successful_files() {
        let mut records = Vec::new();
        for idx in 0..18 {
            records.push(make_record(
                "read_file",
                true,
                Some(&format!("src/file_{idx}.rs")),
            ));
        }
        records.push(make_record("edit", false, Some("rust/old/path.rs")));

        let summary = build_turn_tool_summary(&records);
        assert!(summary.contains("failed: edit"));
        assert!(summary.contains("(+3 more)"));
        assert!(!summary.contains("rust/old/path.rs"));
    }

    #[test]
    fn tool_summary_stays_compact_under_heavy_load() {
        let mut records = Vec::new();
        for idx in 0..50 {
            let file = format!("src/module_{}/file_{}.rs", idx / 5, idx % 5);
            records.push(make_record(
                if idx % 3 == 0 {
                    "read_file"
                } else {
                    "str_replace"
                },
                idx % 7 != 0,
                Some(&file),
            ));
        }

        let summary = build_turn_tool_summary(&records);
        assert!(
            summary.len() < 2048,
            "summary should be compact, got {} bytes: {summary}",
            summary.len()
        );
        assert!(summary.contains("src/module_0/file_1.rs"));
        assert!(
            !summary.contains("src/module_0/file_0.rs"),
            "failed file paths must not be retained: {summary}"
        );
        assert!(
            summary.contains("more)"),
            "should truncate beyond 15 files: {summary}"
        );
    }

    #[test]
    fn history_text_appends_tool_summary() {
        let full_text = "Updated three files.";
        let records = vec![
            make_record("read_file", true, Some("src/main.rs")),
            make_record("edit", false, Some("src/lib.rs")),
        ];
        let history_text = build_history_text(full_text, &records);
        assert!(history_text.starts_with(full_text));
        assert!(history_text.contains("[Turn context:"));
        assert!(history_text.contains("failed: edit"));
    }

    #[test]
    fn history_text_noop_without_tool_summary() {
        let full_text = "No tools used.";
        assert_eq!(build_history_text(full_text, &[]), full_text);
    }

    fn accounted(
        fresh: Option<u64>,
        read: Option<u64>,
        creation: Option<u64>,
        output: Option<u64>,
    ) -> astra_turn_types::CanonicalTokenUsage {
        astra_turn_types::CanonicalTokenUsage::new(fresh, read, creation, output).unwrap()
    }

    #[test]
    fn turn_usage_falls_back_to_accounted_lanes_without_explain_attribution() {
        use crate::cli::stream::streaming_types::UsageAttribution;
        // A topology that delivered no provider-attempt facts still measured
        // this turn: the footer must report it as a lower bound, not drop it.
        let projection = project_turn_usage(
            &UsageAttribution::default(),
            true,
            Some(accounted(Some(10_000), Some(90_000), Some(0), Some(20))),
        );
        assert_eq!(projection.fresh_input_tokens, Some(10_000));
        assert_eq!(projection.cache_read_tokens, Some(90_000));
        assert_eq!(projection.cache_creation_tokens, Some(0));
        assert_eq!(projection.output_tokens, Some(20));
        assert!(projection.observed);
        assert!(projection.complete);
        assert!(projection.measured_input_tokens.is_some());
    }

    #[test]
    fn turn_usage_fallback_keeps_unknown_write_lane_partial() {
        use crate::cli::stream::streaming_types::UsageAttribution;
        let projection = project_turn_usage(
            &UsageAttribution::default(),
            true,
            Some(accounted(Some(10_000), Some(90_000), None, Some(20))),
        );
        assert!(projection.observed);
        // An unknown write bucket cannot prove the cache-rate denominator.
        assert!(!projection.complete);
        assert_eq!(projection.measured_input_tokens, None);
        assert_eq!(projection.cache_read_tokens, Some(90_000));
    }

    #[test]
    fn turn_usage_without_explain_uses_measured_input_without_inventing_a_write_split() {
        let accounted = serde_json::from_value(serde_json::json!({
            "measured_input_tokens": 8508, "cached_input_tokens": 1024, "output_tokens": 33
        }))
        .unwrap();
        let projection = project_turn_usage(&Default::default(), true, Some(accounted));
        assert_eq!(projection.total_tokens(), Some(8541));
        assert_eq!(projection.cache_creation_tokens, None);
        assert_eq!(projection.fresh_input_tokens, None);
        assert!(projection.complete);
        assert_eq!(
            projection.summary().as_deref(),
            Some("8.5k tokens · 12% cached")
        );
    }

    #[test]
    fn turn_usage_prefers_explain_attribution_over_accounted_fallback() {
        use crate::cli::stream::streaming_types::{AttributedTokenUsage, UsageAttribution};
        let attribution = UsageAttribution {
            primary: Some(AttributedTokenUsage {
                fresh_input_tokens: Some(100),
                cache_read_tokens: Some(900),
                cache_creation_tokens: Some(0),
                output_tokens: Some(5),
            }),
            primary_complete: true,
            primary_input_tokens: Some(1000),
            ..UsageAttribution::default()
        };
        let projection = project_turn_usage(
            &attribution,
            true,
            Some(accounted(Some(1), Some(2), Some(3), Some(4))),
        );
        assert_eq!(projection.fresh_input_tokens, Some(100));
        assert_eq!(projection.cache_read_tokens, Some(900));
        assert!(projection.complete);
        assert!(projection.measured_input_tokens.is_some());
    }

    #[test]
    fn turn_usage_without_any_measurement_stays_empty() {
        use crate::cli::stream::streaming_types::UsageAttribution;
        let projection = project_turn_usage(&UsageAttribution::default(), false, None);
        assert!(!projection.observed);
        assert!(!projection.complete);
        assert_eq!(projection.fresh_input_tokens, None);
        assert_eq!(projection.cache_read_tokens, None);
    }
}
