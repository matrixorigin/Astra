//! Tool-invocation history cell — the live `Running Bash (42ms)` and
//! terminal `● Ran Bash · 42ms` blocks.
//!
//! Three visual states:
//! - **Running** — shimmer title, elapsed from construction `Instant`, and an
//!   optional compact activity row for real stream counters/backgrounding.
//!   The outer live gutter already owns the running marker. Not persisted
//!   until the final `complete()` call.
//! - **Success** — green `●`, `Ran <name> · Xms` title, optional
//!   description (`│ <cmd>`) + output summary (`└ <first 5 lines>`).
//! - **Failed** — red bullet, `Failed <name> · Xms`, otherwise identical to success.
//! - **Rejected** — warning bullet, `Did not run <name> · Xms`; the
//!   runtime rejected the request before execution began
//!
//! Diff-looking output summaries (lines starting with `+` or `-`)
//! get routed through `diff_render` so +/- lines light up green/red
//! with gutters and line numbers. Plain text falls back to a
//! truncated preview.
//!
//! Persists as [`TurnEvent::Tool`] — but **only after completion**.
//! A still-running cell's `to_persist()` returns `None` because
//! the on-disk transcript is the record of committed turns, not a
//! live log.

use std::any::Any;
use std::borrow::Cow;
use std::time::Instant;

use super::HistoryCell;
use super::truncate_by_width;
use crate::cli::cli_config::cli_formatting::{
    DiffLineKind, DiffSource, RTK_DESCRIPTION_PREFIX, diff_lines, extract_cli_diff_block,
    friendly_tool_display_name,
};
use crate::cli::tool_result_status::tool_result_status_is_success;
use crate::tui::render::line_utils::sanitize_terminal_text;
use crate::tui::turn_event::{ToolStatus as PersistStatus, TurnEvent};
use crate::tui::wrapping::{RtOptions, word_wrap_lines};
use ratatui::style::{Color, Style};
use ratatui::text::{Line, Span};
use unicode_width::UnicodeWidthStr;

const MAX_TOOL_PREVIEW_BYTES: usize = 1024;
const MAX_TOOL_PREVIEW_ROWS: usize = 8;

/// Live status. `Running` is intentionally separate from the
/// persisted `TurnEvent::Tool.status` enum — a still-running tool
/// never reaches disk, so the schema only carries terminal states.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ToolStatus {
    Running,
    Success,
    /// The execution receipt is incomplete while independent structured
    /// evidence proves that work is present. It must remain distinguishable
    /// from both a successful tool call and a failed one after persistence.
    Uncertain,
    Failed,
    /// The runtime rejected the request before the executor began work.
    /// This is terminal but differs from a tool failure, which happened after
    /// the tool was admitted and attempted.
    Rejected,
}

#[derive(Debug, Clone)]
pub(crate) struct ToolCell {
    pub name: String,
    pub description: String,
    pub status: ToolStatus,
    pub started_at: Instant,
    pub duration_ms: Option<u64>,
    pub output_summary: Option<String>,
    pub output: Option<String>,
    pub ts: Option<String>,
    /// Cumulative lines observed in the tool's stdout stream (bash
    /// only today — other tools don't emit `ToolOutput` events, so
    /// these stay at 0 and no synthetic percentage is shown).
    pub progress_lines: u64,
    pub progress_bytes: u64,
    /// Whether the live bash row should advertise Ctrl+B promotion.
    /// This is a UI capability bit supplied by the TUI event loop,
    /// not inferred from the tool name: non-interactive render paths
    /// and edge-less sessions must not promise a shortcut that cannot
    /// work.
    pub ctrl_b_background_hint: bool,
}

impl ToolCell {
    pub fn new_running(name: impl Into<String>, description: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            description: description.into(),
            status: ToolStatus::Running,
            started_at: Instant::now(),
            duration_ms: None,
            output_summary: None,
            output: None,
            ts: None,
            progress_lines: 0,
            progress_bytes: 0,
            ctrl_b_background_hint: false,
        }
    }

    pub fn set_ctrl_b_background_hint(&mut self, enabled: bool) {
        self.ctrl_b_background_hint = enabled;
    }

    /// Update mid-flight progress counters from a `ToolOutput`
    /// event. Monotonic by contract — callers pass cumulative
    /// values, so we clamp against regressions that could otherwise
    /// reset the on-screen display (e.g. out-of-order delivery).
    pub fn set_progress(&mut self, lines: u64, bytes: u64) {
        if lines >= self.progress_lines {
            self.progress_lines = lines;
        }
        if bytes >= self.progress_bytes {
            self.progress_bytes = bytes;
        }
    }

    /// Transition a Running cell to a terminal state. Idempotent
    /// on re-call (last write wins) — tests + replay paths rely on
    /// this to normalise duplicate completion events.
    pub fn complete(
        &mut self,
        status_str: &str,
        duration_ms: impl Into<Option<u64>>,
        description: String,
        output_summary: Option<String>,
        output: Option<String>,
    ) {
        self.status = match status_str {
            "uncertain" => ToolStatus::Uncertain,
            "rejected" => ToolStatus::Rejected,
            _ if tool_result_status_is_success(status_str) => ToolStatus::Success,
            _ => ToolStatus::Failed,
        };
        self.duration_ms = duration_ms.into();
        if !description.is_empty() {
            self.description = description;
        }
        self.output_summary = non_empty_tool_text(output_summary);
        self.output = non_empty_tool_text(output);
        self.ensure_incomplete_terminal_details();
    }

    /// Resume constructor. Duration is restored verbatim; the
    /// `started_at` Instant is meaningless on reload (we can't
    /// reconstruct a past wall clock) so we pin it to `now() -
    /// duration` so any `elapsed()` call still lines up with the
    /// persisted string.
    pub fn from_persist(ev: TurnEvent) -> Option<Self> {
        let TurnEvent::Tool {
            ts,
            name,
            description,
            status,
            duration_ms,
            output_summary,
            output,
        } = ev
        else {
            return None;
        };
        let status = match status {
            PersistStatus::Success => ToolStatus::Success,
            PersistStatus::Uncertain => ToolStatus::Uncertain,
            PersistStatus::Failed => ToolStatus::Failed,
            PersistStatus::Rejected => ToolStatus::Rejected,
        };
        let started_at = Instant::now()
            .checked_sub(std::time::Duration::from_millis(duration_ms))
            .unwrap_or_else(Instant::now);
        let mut cell = Self {
            name,
            description,
            status,
            started_at,
            duration_ms: Some(duration_ms),
            output_summary: non_empty_tool_text(output_summary),
            output: non_empty_tool_text(output),
            ts,
            progress_lines: 0,
            progress_bytes: 0,
            ctrl_b_background_hint: false,
        };
        cell.ensure_incomplete_terminal_details();
        Some(cell)
    }

    fn ensure_incomplete_terminal_details(&mut self) {
        if !matches!(self.status, ToolStatus::Uncertain | ToolStatus::Failed) {
            return;
        }
        if self
            .output_summary
            .as_deref()
            .is_some_and(|text| !text.trim().is_empty())
            || self
                .output
                .as_deref()
                .is_some_and(|text| !text.trim().is_empty())
        {
            return;
        }
        let fallback =
            incomplete_terminal_detail_fallback(self.status, &self.name, &self.description);
        self.output_summary = Some(fallback.clone());
        self.output = Some(fallback);
    }

    fn bullet(&self) -> Span<'static> {
        let theme = crate::tui::theme::current();

        match self.status {
            // Live cells already have a two-column `█ ` gutter. Keeping this
            // span empty aligns the live title with the frozen title after
            // the latter gains its `● ` terminal marker.
            ToolStatus::Running => Span::raw(""),
            ToolStatus::Success => Span::styled("● ", Style::default().fg(theme.success).bold()),
            ToolStatus::Uncertain => Span::styled("● ", Style::default().fg(theme.warn).bold()),
            ToolStatus::Failed => Span::styled("● ", Style::default().fg(theme.error).bold()),
            ToolStatus::Rejected => Span::styled("● ", Style::default().fg(theme.warn).bold()),
        }
    }

    fn elapsed_str(&self) -> String {
        let ms = match self.duration_ms {
            Some(ms) => ms,
            None if self.status == ToolStatus::Running => {
                self.started_at.elapsed().as_millis() as u64
            }
            None => return "—".to_owned(),
        };
        if ms < 1000 {
            format!("{ms}ms")
        } else {
            format!("{:.1}s", ms as f64 / 1000.0)
        }
    }

    fn display_name(&self) -> String {
        friendly_tool_display_name(&self.name)
    }

    fn preview_text(&self) -> Option<Cow<'_, str>> {
        if self.name == "task_list"
            && let Some(preview) = self
                .output_summary
                .as_deref()
                .or(self.output.as_deref())
                .and_then(background_task_list_preview)
        {
            return Some(Cow::Owned(preview));
        }
        match (self.output_summary.as_deref(), self.output.as_deref()) {
            (Some(summary), Some(output))
                if !output.trim().is_empty() && is_placeholder_capture_summary(summary) =>
            {
                Some(Cow::Borrowed(output))
            }
            (Some(summary), _) => Some(Cow::Borrowed(summary)),
            (None, Some(output)) => Some(Cow::Borrowed(output)),
            (None, None) => None,
        }
    }

    fn edited_diff_preview(&self) -> Option<EditedDiffPreview<'_>> {
        if !matches!(
            self.name.as_str(),
            "write_file" | "str_replace" | "multi_edit"
        ) {
            return None;
        }

        let (diff, source) = self
            .output
            .as_deref()
            .and_then(extract_cli_diff_block)
            .map(|diff| (diff, DiffSource::SingleFileEdit))
            .or_else(|| {
                self.preview_text().and_then(|text| {
                    let has_diff = text.lines().any(|line| {
                        line.starts_with("@@")
                            || line.starts_with("--- ")
                            || line.starts_with("+++ ")
                            || line.starts_with('+')
                            || line.starts_with('-')
                    });
                    has_diff.then_some((text, DiffSource::Preview))
                })
            })?;

        let mut additions = 0;
        let mut deletions = 0;
        let mut files = Vec::new();
        for (line, kind) in diff_lines(&diff, source) {
            match kind {
                DiffLineKind::Addition => additions += 1,
                DiffLineKind::Deletion => deletions += 1,
                DiffLineKind::FileHeader => {
                    if let Some(path) = line.strip_prefix("+++ b/")
                        && !path.is_empty()
                        && path != "/dev/null"
                    {
                        files.push(path);
                    }
                }
                DiffLineKind::Hunk(..) | DiffLineKind::Other => {}
            }
        }
        let label = if files.len() == 1 {
            files[0].to_string()
        } else if files.len() > 1 {
            format!("{} files", files.len())
        } else if !self.description.trim().is_empty() {
            self.description.trim().to_string()
        } else {
            self.display_name()
        };

        Some(EditedDiffPreview {
            label,
            additions,
            deletions,
            source,
            diff,
        })
    }

    /// Compact sub-line for tools that have real stream counters or expose a
    /// backgrounding action. Indeterminate progress needs no second animation:
    /// the shimmer title and outer live gutter already communicate activity.
    fn progress_line(&self, elapsed_ms: u64) -> Option<Line<'static>> {
        const FRAMES: [&str; 10] = ["⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"];
        let frame_idx = ((elapsed_ms / 80) % FRAMES.len() as u64) as usize;
        let theme = crate::tui::theme::current();
        let dim = Style::default().fg(crate::tui::theme::current().dim);
        let spinner = Span::styled(
            FRAMES[frame_idx].to_string(),
            Style::default().fg(theme.accent),
        );

        // Signal mode: show real counters when the tool actually
        // streamed something.
        let background_hint = if self.name == "bash" && self.ctrl_b_background_hint {
            " · Ctrl+B background"
        } else {
            ""
        };
        if self.progress_lines > 0 || self.progress_bytes > 0 {
            let body = format!(
                " streaming · {} {} · {}{}",
                self.progress_lines,
                if self.progress_lines == 1 {
                    "line"
                } else {
                    "lines"
                },
                format_bytes(self.progress_bytes),
                background_hint,
            );
            return Some(Line::from(vec![
                Span::styled("    ", dim),
                spinner,
                Span::styled(body, dim),
            ]));
        }

        if background_hint.is_empty() {
            return None;
        }
        Some(Line::from(vec![
            Span::styled("    ", dim),
            spinner,
            Span::styled("  Ctrl+B background", dim),
        ]))
    }
}

/// Human-readable byte count (1024-base). Three significant digits
/// up through GB — matches what `ls -h` feels like.
fn format_bytes(bytes: u64) -> String {
    const KB: u64 = 1024;
    const MB: u64 = 1024 * KB;
    const GB: u64 = 1024 * MB;
    if bytes < KB {
        format!("{bytes} B")
    } else if bytes < MB {
        format!("{:.1} KB", bytes as f64 / KB as f64)
    } else if bytes < GB {
        format!("{:.1} MB", bytes as f64 / MB as f64)
    } else {
        format!("{:.2} GB", bytes as f64 / GB as f64)
    }
}

impl ToolCell {
    /// True when the compact tool row omits arguments or result content that
    /// the transcript can reveal. This is based on semantic payloads rather
    /// than rendered error-message matching.
    pub(crate) fn has_transcript_details(&self, width: u16) -> bool {
        if self.description.lines().count() > 2 {
            return true;
        }
        if self
            .edited_diff_preview()
            .is_some_and(|edited| edited.diff.lines().count() > 12)
        {
            return true;
        }

        let preview = self.preview_text().filter(|text| !text.trim().is_empty());
        if let Some(preview) = &preview {
            if preview.len() > MAX_TOOL_PREVIEW_BYTES {
                return true;
            }
            if !looks_like_unified_diff_preview(preview) {
                let content_width = usize::from(width.saturating_sub(4).max(1));
                let mut remaining = MAX_TOOL_PREVIEW_ROWS;
                for line in preview.split('\n').take(6) {
                    let (rows, truncated) =
                        crate::tui::wrapping::wrap_data_line(line, content_width, remaining);
                    if truncated {
                        return true;
                    }
                    remaining = remaining.saturating_sub(rows.len());
                    if remaining == 0 {
                        return true;
                    }
                }
            }
        }
        let detail = self
            .output
            .as_deref()
            .filter(|text| !text.trim().is_empty())
            .or_else(|| {
                self.output_summary
                    .as_deref()
                    .filter(|text| !text.trim().is_empty())
            });
        match (preview.as_deref(), detail) {
            (_, Some(detail))
                if detail.split('\n').count()
                    > if looks_like_unified_diff_preview(detail) {
                        10
                    } else {
                        5
                    } =>
            {
                true
            }
            (Some(preview), Some(detail)) => preview != detail,
            (None, Some(_)) => true,
            _ => false,
        }
    }

    /// Whether the runtime supplied a typed receipt proving that execution
    /// never began. Tool failures normally represent attempted execution, but
    /// malformed provider arguments fail before that boundary and must not be
    /// described as `Ran ...`.
    fn execution_was_rejected(&self) -> bool {
        if self.status == ToolStatus::Rejected {
            return true;
        }
        [self.output_summary.as_deref(), self.output.as_deref()]
            .into_iter()
            .flatten()
            .any(|text| {
                structured_tool_result(text).is_some_and(|value| {
                    value
                        .pointer("/advisory/executed")
                        .and_then(serde_json::Value::as_bool)
                        == Some(false)
                }) || is_deferred_admission_rejection(text)
            })
    }

    /// Transcript-only projection with optional full arguments/result. The
    /// canonical Tool event remains unchanged.
    pub(crate) fn transcript_lines(&self, width: u16, expanded: bool) -> Vec<Line<'static>> {
        let has_details = self.has_transcript_details(width);
        let mut lines = self.display_lines_with_details(width, expanded && has_details);
        if let Some(header) = lines.first_mut() {
            if has_details && let Some(status_marker) = header.spans.first_mut() {
                status_marker.content = Cow::Borrowed(if expanded { "▼ " } else { "▶ " });
            }
            crate::tui::style::append_local_time(header, self.ts.as_deref(), width);
        }
        lines
    }

    fn detailed_text(&self) -> Option<&str> {
        self.output
            .as_deref()
            .filter(|text| !text.trim().is_empty())
            .or_else(|| {
                self.output_summary
                    .as_deref()
                    .filter(|text| !text.trim().is_empty())
            })
    }

    /// Plain expanded output uses the whitespace-preserving data wrapper.
    /// Diff cards have a separate projection and must keep their own search.
    pub(crate) fn plain_transcript_output(&self) -> Option<&str> {
        if self.edited_diff_preview().is_some() {
            return None;
        }
        let text = self.detailed_text()?;
        (!looks_like_unified_diff_preview(&sanitize_terminal_text(text))).then_some(text)
    }

    /// Export the projected tool record independently of terminal width and
    /// visual tree prefixes. Keep the summary when it carries separate receipt
    /// or advisory information alongside a full result.
    pub(crate) fn transcript_detail_text(&self) -> String {
        let action = if self.status != ToolStatus::Running && self.execution_was_rejected() {
            "Did not run"
        } else {
            match self.status {
                ToolStatus::Running => "Running",
                ToolStatus::Success => "Ran",
                ToolStatus::Uncertain => "Could not confirm",
                ToolStatus::Failed => "Failed",
                ToolStatus::Rejected => "Did not run",
            }
        };
        let mut text = format!("{action} {}", self.display_name());
        if !self.description.is_empty() {
            text.push('\n');
            text.push_str(&self.description);
        }
        if let Some(summary) = &self.output_summary
            && !self.output.as_deref().is_some_and(|output| {
                output == summary || output.lines().next() == Some(summary.as_str())
            })
        {
            text.push('\n');
            text.push_str(summary);
        }
        if let Some(output) = &self.output {
            text.push('\n');
            text.push_str(output);
        }
        text
    }

    fn display_lines_with_details(&self, width: u16, expanded: bool) -> Vec<Line<'static>> {
        let dim = Style::default().dim();
        let w = width as usize;

        let label = self.display_name();
        let theme = crate::tui::theme::current();
        let meta_style = Style::default().fg(theme.dim);
        let edited_diff = if self.status == ToolStatus::Running {
            None
        } else {
            self.edited_diff_preview()
        };
        let preview_text = if expanded {
            self.detailed_text().map(Cow::Borrowed)
        } else {
            self.preview_text()
        }
        .filter(|text| !text.trim().is_empty());
        let header = if let Some(edited) = edited_diff.as_ref() {
            let mut spans = vec![
                self.bullet(),
                Span::styled("Edited ", Style::default().bold()),
            ];
            // Use path styling for file paths — directory dim, filename bright.
            if edited.label.contains('/') || edited.label.contains('\\') {
                let truncated = truncate_by_width(&edited.label, w.saturating_sub(24).max(12));
                spans.extend(crate::tui::path_style::style_file_path_flat(
                    &truncated,
                    Style::default(),
                ));
            } else {
                spans.push(Span::styled(
                    truncate_by_width(&edited.label, w.saturating_sub(24).max(12)),
                    Style::default(),
                ));
            }
            if edited.additions > 0 || edited.deletions > 0 {
                spans.push(Span::styled(" · ", meta_style));
                spans.push(Span::styled(
                    format!("+{}", edited.additions),
                    Style::default().fg(theme.success),
                ));
                spans.push(Span::styled(" ", meta_style));
                spans.push(Span::styled(
                    format!("-{}", edited.deletions),
                    Style::default().fg(theme.error),
                ));
            }
            Line::from(spans)
        } else if self.status == ToolStatus::Running {
            let text = if let Some(task_header) = background_task_tool_header(&self.name) {
                format!("{task_header} ({})", self.elapsed_str())
            } else {
                format!("Running {label} ({})", self.elapsed_str())
            };
            let style = crate::tui::style::status_style(crate::tui::style::StatusKind::Running);
            Line::from(vec![self.bullet(), Span::styled(text, style)])
        } else {
            let title = if self.execution_was_rejected() {
                format!("Did not run {label}")
            } else if self.status == ToolStatus::Failed {
                format!("Failed {label}")
            } else if self.status == ToolStatus::Uncertain {
                format!("Could not confirm {label}")
            } else if let Some(task_header) = background_task_tool_header(&self.name) {
                task_header.to_string()
            } else {
                format!("Ran {label}")
            };
            let spans = vec![
                self.bullet(),
                Span::styled(title, Style::default().bold()),
                Span::styled(" · ", meta_style),
                Span::styled(self.elapsed_str(), meta_style),
            ];
            Line::from(spans)
        };

        let mut lines = vec![header];

        let missing_failure_details =
            self.status == ToolStatus::Failed && edited_diff.is_none() && preview_text.is_none();
        let has_preview_block = edited_diff.is_some() || preview_text.is_some();
        let description_has_children = missing_failure_details || has_preview_block;

        // One compact activity row for real counters or a background action.
        if self.status == ToolStatus::Running {
            let elapsed = self.started_at.elapsed().as_millis() as u64;
            if elapsed >= 3_000
                && let Some(progress) = self.progress_line(elapsed)
            {
                lines.push(progress);
            }
        }

        // Command/path line with a light structural guide.
        if edited_diff.is_none() && !self.description.is_empty() {
            let description = sanitize_terminal_text(&self.description);
            let theme = crate::tui::theme::current();
            let command_style = theme.command_style();
            let desc_prefix = if description_has_children {
                "  ├ "
            } else {
                "  └ "
            };
            let desc_indent = if description_has_children {
                "  │ "
            } else {
                "    "
            };
            let description_limit = if expanded { usize::MAX } else { 2 };
            for dl in description.lines().take(description_limit) {
                let mut spans = vec![Span::styled(desc_prefix, dim)];
                if self.name == "bash" {
                    let dl = if let Some(command) = dl.strip_prefix(RTK_DESCRIPTION_PREFIX) {
                        spans.push(Span::styled(RTK_DESCRIPTION_PREFIX, dim));
                        command
                    } else {
                        dl
                    };
                    if let Some(cmd) = dl.strip_prefix("$ ") {
                        spans.push(Span::styled("$ ".to_string(), dim));
                        // Split command name (bold + colour) from arguments (dim).
                        if let Some((first, rest)) = cmd.split_once(' ') {
                            spans.push(Span::styled(first.to_string(), command_style.bold()));
                            spans.push(Span::styled(format!(" {rest}"), command_style));
                        } else {
                            spans.push(Span::styled(cmd.to_string(), command_style.bold()));
                        }
                    } else {
                        spans.push(Span::styled(dl.to_string(), command_style));
                    }
                } else {
                    spans.push(Span::raw(dl.to_string()));
                }
                lines.extend(wrap_prefixed_line(
                    Line::from(spans),
                    width,
                    Line::from(vec![Span::styled(desc_indent, dim)]),
                ));
            }
        }

        // Output summary — diff renderer for +/- content,
        // plain truncated preview otherwise.
        if missing_failure_details {
            let fallback =
                incomplete_terminal_detail_fallback(self.status, &self.name, &self.description);
            let detail = sanitize_terminal_text(&fallback);
            let detail_lines: Vec<&str> = detail.lines().collect();
            for (i, detail_line) in detail_lines.iter().enumerate() {
                let is_last = i + 1 == detail_lines.len();
                let gutter = if is_last { "  └ " } else { "  ├ " };
                lines.extend(wrap_prefixed_line(
                    Line::from(vec![
                        Span::styled(gutter.to_string(), dim),
                        Span::styled((*detail_line).to_string(), Style::default().fg(theme.error)),
                    ]),
                    width,
                    Line::from(vec![Span::styled(
                        if is_last { "    " } else { "  │ " },
                        dim,
                    )]),
                ));
            }
        }

        if let Some(edited) = edited_diff {
            let diff_limit = if expanded {
                edited.diff.lines().count().max(1)
            } else {
                12
            };
            let diff_lines = crate::tui::diff_render::render_diff_lines_from(
                &edited.diff,
                diff_limit,
                edited.source,
            );
            for (i, dl) in diff_lines.into_iter().enumerate() {
                let prefix = if i == 0 { "  └ " } else { "    " };
                let prefixed = prefix_tool_output_line(prefix, dl, dim);
                lines.extend(
                    wrap_prefixed_diff_line(prefixed, width)
                        .into_iter()
                        .map(mark_full_row_background),
                );
            }
        } else if let Some(summary) = preview_text {
            let mut end = if expanded {
                summary.len()
            } else {
                summary.len().min(MAX_TOOL_PREVIEW_BYTES)
            };
            while !summary.is_char_boundary(end) {
                end -= 1;
            }
            let bytes_omitted = end < summary.len();
            let summary = sanitize_terminal_text(&summary[..end]);
            let has_diff = looks_like_unified_diff_preview(&summary);
            if has_diff {
                let diff_limit = if expanded {
                    summary.lines().count().max(1)
                } else {
                    10
                };
                let diff_lines = crate::tui::diff_render::render_diff_lines(&summary, diff_limit);
                for (i, dl) in diff_lines.into_iter().enumerate() {
                    let prefix = if i == 0 { "  └ " } else { "    " };
                    let prefixed = prefix_tool_output_line(prefix, dl, dim);
                    lines.extend(
                        wrap_prefixed_diff_line(prefixed, width)
                            .into_iter()
                            .map(mark_full_row_background),
                    );
                }
                if bytes_omitted {
                    lines.push(Line::from(vec![
                        Span::styled("    ", dim),
                        Span::styled("… more output (Ctrl+O to view transcript)", dim),
                    ]));
                }
            } else {
                let output_limit = if expanded { usize::MAX } else { 5 };
                let line_count = summary.split('\n').count();
                let out_lines: Vec<&str> = summary.split('\n').take(output_limit).collect();
                let has_more = !expanded && (line_count > 5 || bytes_omitted);
                let visible_count = out_lines.len();
                let mut remaining_rows = if expanded {
                    usize::MAX
                } else {
                    MAX_TOOL_PREVIEW_ROWS
                };
                let mut wrapped_omitted = false;
                for (i, ol) in out_lines.iter().enumerate() {
                    if remaining_rows == 0 {
                        wrapped_omitted = true;
                        break;
                    }
                    let is_last_visible = i + 1 == visible_count;
                    let (mut wrapped, truncated) = wrap_plain_output_line(
                        ol,
                        width,
                        is_last_visible && !has_more,
                        dim,
                        remaining_rows,
                    );
                    if truncated && is_last_visible && !has_more && width > 4 {
                        for (row, line) in wrapped.iter_mut().enumerate() {
                            line.spans[0] =
                                Span::styled(if row == 0 { "  ├ " } else { "  │ " }, dim);
                        }
                    }
                    remaining_rows = remaining_rows.saturating_sub(wrapped.len());
                    lines.extend(wrapped);
                    if truncated {
                        wrapped_omitted = true;
                        break;
                    }
                }
                if has_more || wrapped_omitted {
                    let remaining = line_count.saturating_sub(5);
                    let message = if remaining > 0 && !bytes_omitted && !wrapped_omitted {
                        format!("… +{remaining} lines (Ctrl+O to view transcript)")
                    } else {
                        "… more output (Ctrl+O to view transcript)".to_string()
                    };
                    lines.push(Line::from(vec![
                        Span::styled("  └ ".to_string(), dim),
                        Span::styled(message, dim),
                    ]));
                }
            }
        }

        lines
    }
}

impl HistoryCell for ToolCell {
    fn display_lines(&self, width: u16) -> Vec<Line<'static>> {
        self.display_lines_with_details(width, false)
    }

    fn as_any_ref(&self) -> &dyn Any {
        self
    }
    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }

    fn is_live(&self) -> bool {
        self.status == ToolStatus::Running
    }

    fn finalize(&mut self) {
        // `complete()` is the canonical terminal transition. If only a start
        // was observed, the execution outcome is unknown: a turn/transport
        // boundary is not evidence that the tool itself failed.
        if self.status == ToolStatus::Running {
            self.status = ToolStatus::Uncertain;
            if self.duration_ms.is_none() {
                self.duration_ms = Some(self.started_at.elapsed().as_millis() as u64);
            }
        }
        self.output_summary = non_empty_tool_text(self.output_summary.take());
        self.output = non_empty_tool_text(self.output.take());
        self.ensure_incomplete_terminal_details();
    }

    fn to_persist(&self) -> Option<TurnEvent> {
        // Running cells never hit disk — the journal records
        // committed turns only. `finalize()` / `complete()` must
        // run first.
        let status = match self.status {
            ToolStatus::Success => PersistStatus::Success,
            ToolStatus::Uncertain => PersistStatus::Uncertain,
            ToolStatus::Failed => PersistStatus::Failed,
            ToolStatus::Rejected => PersistStatus::Rejected,
            ToolStatus::Running => return None,
        };
        Some(TurnEvent::Tool {
            ts: self.ts.clone(),
            name: self.name.clone(),
            description: self.description.clone(),
            status,
            duration_ms: self.duration_ms.unwrap_or(0),
            output_summary: self.output_summary.clone(),
            output: self.output.clone(),
        })
    }
}

/// Backwards-compatible recognition for journals written before the stream
/// carried the typed `rejected` status. This is a protocol message, not a
/// tool-name exception: it applies to every deferred capability.
fn is_deferred_admission_rejection(text: &str) -> bool {
    text.starts_with("Error: Tool '")
        && text.contains("' is not available in this turn yet.")
        && text.contains("<deferred-tools>")
}

fn prefix_tool_output_line(prefix: &str, line: Line<'static>, fallback: Style) -> Line<'static> {
    let bg = line
        .spans
        .iter()
        .find_map(|span| span.style.bg)
        .unwrap_or(Color::Reset);
    let mut spans = vec![Span::styled(prefix.to_string(), fallback.bg(bg))];
    spans.extend(line.spans);
    Line::from(spans)
}

fn wrap_prefixed_line(
    line: Line<'static>,
    width: u16,
    subsequent_indent: Line<'static>,
) -> Vec<Line<'static>> {
    wrap_prefixed_line_hard(line, width, subsequent_indent)
}

/// Tool output is data: keep its whitespace and wrap by display cells rather
/// than letting prose wrapping discard spaces at a line boundary. Tabs expand
/// only in this visual projection; the underlying result remains unchanged.
fn wrap_plain_output_line(
    text: &str,
    width: u16,
    last: bool,
    gutter_style: Style,
    max_rows: usize,
) -> (Vec<Line<'static>>, bool) {
    if width == 0 {
        return (Vec::new(), !text.is_empty());
    }
    let show_gutter = width > 4;
    let first = if !show_gutter {
        ""
    } else if last {
        "  └ "
    } else {
        "  ├ "
    };
    let continuation = if !show_gutter {
        ""
    } else if last {
        "    "
    } else {
        "  │ "
    };
    let capacity = usize::from(width).saturating_sub(first.width()).max(1);
    let (rows, truncated) = crate::tui::wrapping::wrap_data_line(text, capacity, max_rows);
    let rows = rows
        .into_iter()
        .enumerate()
        .map(|(index, content)| {
            let prefix = if index == 0 { first } else { continuation };
            Line::from(vec![Span::styled(prefix, gutter_style), Span::raw(content)])
        })
        .collect();
    (rows, truncated)
}

fn wrap_prefixed_diff_line(line: Line<'static>, width: u16) -> Vec<Line<'static>> {
    if line.width() <= usize::from(width) {
        return vec![line];
    }
    let indent = if line.spans.len() >= 3 {
        Line::from(vec![
            blank_span_like(&line.spans[0]),
            blank_span_like(&line.spans[1]),
            blank_span_like(&line.spans[2]),
        ])
    } else if let Some(first) = line.spans.first() {
        Line::from(vec![blank_span_like(first)])
    } else {
        Line::from("    ")
    };
    wrap_prefixed_line_hard(line, width, indent)
}

fn wrap_prefixed_line_hard(
    line: Line<'static>,
    width: u16,
    subsequent_indent: Line<'static>,
) -> Vec<Line<'static>> {
    word_wrap_lines(
        [line],
        RtOptions::new(width as usize)
            .subsequent_indent(subsequent_indent)
            .word_separator(textwrap::WordSeparator::AsciiSpace)
            .word_splitter(textwrap::WordSplitter::Custom(split_every_char))
            .break_words(false),
    )
}

fn split_every_char(word: &str) -> Vec<usize> {
    word.char_indices().skip(1).map(|(idx, _)| idx).collect()
}

fn blank_span_like(span: &Span<'_>) -> Span<'static> {
    Span::styled(
        " ".repeat(UnicodeWidthStr::width(span.content.as_ref())),
        span.style,
    )
}

fn mark_full_row_background(mut line: Line<'static>) -> Line<'static> {
    let Some(bg) = line.spans.iter().find_map(|span| span.style.bg) else {
        return line;
    };
    // Full-row colour is presentation metadata, not content. Padding a line
    // with spaces to the terminal width leaves a real terminal in auto-wrap
    // pending state; the next CRLF can then create a phantom blank row. Each
    // renderer owns the physical surface (FullRowParagraph for buffers,
    // erase-to-end-of-line for scrollback), while wrapping continues to see
    // only content.
    line.style = line.style.bg(bg);
    line
}

fn is_placeholder_capture_summary(summary: &str) -> bool {
    let normalized = summary.trim().to_ascii_lowercase();
    let Some((count, description)) = normalized.split_once(' ') else {
        return false;
    };
    count.parse::<u64>().is_ok()
        && matches!(
            description,
            "line captured"
                | "lines captured"
                | "output line captured"
                | "output lines captured"
                | "file line read"
                | "file lines read"
        )
}

fn looks_like_unified_diff_preview(text: &str) -> bool {
    let mut saw_hunk = false;
    let mut saw_file_headers = false;
    let mut saw_change = false;
    let mut saw_inline_headers_only = true;

    for (line, kind) in diff_lines(text, DiffSource::Preview) {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        if matches!(kind, DiffLineKind::Hunk(..)) {
            saw_hunk = true;
            continue;
        }
        if kind == DiffLineKind::FileHeader {
            saw_file_headers = true;
            continue;
        }
        if matches!(kind, DiffLineKind::Addition | DiffLineKind::Deletion) {
            saw_change = true;
            continue;
        }
        if line.starts_with("… +") && line.contains("more changed lines") {
            continue;
        }
        if !looks_like_inline_diff_header(trimmed) {
            saw_inline_headers_only = false;
        }
    }

    saw_change && (saw_hunk || saw_file_headers || saw_inline_headers_only)
}

fn looks_like_inline_diff_header(line: &str) -> bool {
    !line.contains(char::is_whitespace)
        && !line.contains(':')
        && (line.contains('.') || line.contains('/') || line.contains('\\'))
}

fn non_empty_tool_text(value: Option<String>) -> Option<String> {
    value.filter(|text| !text.trim().is_empty())
}

fn structured_tool_result(text: &str) -> Option<serde_json::Value> {
    serde_json::from_str(text).ok().or_else(|| {
        // The model-facing recovery hint may follow the canonical JSON receipt
        // on a separate line. Parse only the complete first record; never
        // infer lifecycle state from human-readable recovery prose.
        serde_json::from_str(text.lines().next()?).ok()
    })
}

fn incomplete_terminal_detail_fallback(
    status: ToolStatus,
    name: &str,
    description: &str,
) -> String {
    let label = friendly_tool_display_name(name);
    if name == "agent_fanout" {
        return if status == ToolStatus::Uncertain {
            "Fanout did not return a usable launch receipt.\nThe launch outcome is unconfirmed; Shift+↓ inspects any observed background work.".into()
        } else {
            "Fanout reported failure without a usable launch receipt.\nNo diagnostic details were provided; Shift+↓ inspects any observed background work.".into()
        };
    }
    let description = description.trim();
    if status == ToolStatus::Uncertain {
        if description.is_empty() {
            format!(
                "{label} ended without a result payload.\n\
                 The execution outcome could not be confirmed."
            )
        } else {
            format!(
                "{label} ended without a result payload: {description}.\n\
                 The execution outcome could not be confirmed."
            )
        }
    } else if description.is_empty() {
        format!(
            "{label} reported failure without an error payload.\n\
             The failure was confirmed, but diagnostic details were not provided."
        )
    } else {
        format!(
            "{label} reported failure without an error payload: {description}.\n\
             The failure was confirmed, but diagnostic details were not provided."
        )
    }
}

fn background_task_tool_header(name: &str) -> Option<&'static str> {
    match name {
        "task_output" => Some("Read background task output"),
        "task_stop" => Some("Stop background task"),
        "task_list" => Some("List background tasks"),
        _ => None,
    }
}

fn background_task_list_preview(xml: &str) -> Option<String> {
    let text = xml.trim();
    if !text.starts_with("<background_tasks") {
        return None;
    }
    let count = xml_attr(text, "count")
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(0);
    if count == 0 {
        return Some("No background tasks.".to_string());
    }

    let mut lines = vec![format!(
        "{} background {}",
        count,
        if count == 1 { "task" } else { "tasks" }
    )];
    for task in text.match_indices("<task ").take(4).map(|(idx, _)| {
        let rest = &text[idx..];
        rest.split_once("/>").map(|(tag, _)| tag).unwrap_or(rest)
    }) {
        let id = xml_attr(task, "id").unwrap_or_else(|| "?".to_string());
        let kind = xml_attr(task, "kind").unwrap_or_else(|| "task".to_string());
        let status = xml_attr(task, "status").unwrap_or_else(|| "unknown".to_string());
        let elapsed = xml_attr(task, "elapsed_ms")
            .and_then(|ms| ms.parse::<u64>().ok())
            .map(format_elapsed_ms_compact)
            .unwrap_or_else(|| "-".to_string());
        let command = xml_attr(task, "command").unwrap_or_default();
        let command = if command.is_empty() {
            String::new()
        } else {
            format!("  {command}")
        };
        lines.push(format!("{id}  {kind}  {status}  {elapsed}{command}"));
    }
    if count > 4 {
        lines.push(format!("… +{} more", count - 4));
    }
    Some(lines.join("\n"))
}

fn xml_attr(tag: &str, name: &str) -> Option<String> {
    let needle = format!("{name}=\"");
    let start = tag.find(&needle)? + needle.len();
    let rest = &tag[start..];
    let end = rest.find('"')?;
    Some(xml_unescape(&rest[..end]))
}

fn xml_unescape(value: &str) -> String {
    value
        .replace("&quot;", "\"")
        .replace("&apos;", "'")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&amp;", "&")
}

fn format_elapsed_ms_compact(ms: u64) -> String {
    if ms < 1000 {
        format!("{ms}ms")
    } else if ms < 60_000 {
        format!("{:.1}s", ms as f64 / 1000.0)
    } else {
        let mins = ms / 60_000;
        let secs = (ms % 60_000) / 1000;
        format!("{mins}m{secs}s")
    }
}

struct EditedDiffPreview<'a> {
    label: String,
    additions: usize,
    deletions: usize,
    source: DiffSource,
    diff: Cow<'a, str>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tui::render::line_utils::sanitize_lines_for_buffer;
    use crate::tui::testing::render::{buffer_to_string, draw_widget};

    fn render(cell: &ToolCell, width: u16, height: u16) -> String {
        let lines = sanitize_lines_for_buffer(cell.display_lines(width));
        let p =
            ratatui::widgets::Paragraph::new(lines).wrap(ratatui::widgets::Wrap { trim: false });
        buffer_to_string(&draw_widget(p, width, height))
    }

    fn assert_diff_row(rendered: &str, line_number: usize, marker: char, content: &str) {
        let body = format!("│ {marker} {content}");
        let row = rendered
            .lines()
            .find(|row| row.contains(&body))
            .unwrap_or_else(|| panic!("missing diff row `{body}` in:\n{rendered}"));
        let gutter = row.split_once('│').expect("diff row has a gutter").0;
        assert!(
            gutter
                .split_whitespace()
                .any(|field| field == line_number.to_string()),
            "diff row has no line number {line_number}: {row}"
        );
    }

    fn ok_tool(name: &str, desc: &str, dur: u64) -> ToolCell {
        let mut t = ToolCell::new_running(name, desc);
        t.status = ToolStatus::Success;
        t.duration_ms = Some(dur);
        t
    }

    fn err_tool(name: &str, desc: &str, dur: u64) -> ToolCell {
        let mut t = ToolCell::new_running(name, desc);
        t.status = ToolStatus::Failed;
        t.duration_ms = Some(dur);
        t
    }

    // ── Live state ───────────────────────────────────────────────

    #[test]
    fn running_is_live_completed_is_not() {
        let running = ToolCell::new_running("bash", "");
        assert!(running.is_live(), "running cell must be live");

        let done = ok_tool("bash", "", 42);
        assert!(!done.is_live());
    }

    #[test]
    fn complete_transitions_out_of_running() {
        let mut t = ToolCell::new_running("bash", "ls");
        t.complete(
            "completed",
            42,
            String::new(),
            Some("3 entries".into()),
            None,
        );
        assert_eq!(t.status, ToolStatus::Success);
        assert_eq!(t.duration_ms, Some(42));
        assert_eq!(t.output_summary.as_deref(), Some("3 entries"));
    }

    #[test]
    fn settled_tool_without_a_recorded_duration_shows_unknown() {
        let mut tool = ToolCell::new_running("bash", "ls");
        tool.complete("completed", None, String::new(), None, None);
        assert_eq!(tool.elapsed_str(), "—");
    }

    #[test]
    fn complete_accepts_success_aliases_from_tool_output() {
        let mut t = ToolCell::new_running("bash", "ls");
        t.complete("ok", 42, String::new(), Some("3 entries".into()), None);
        assert_eq!(t.status, ToolStatus::Success);
    }

    #[test]
    fn uncertain_tool_outcome_survives_persistence_roundtrip() {
        let mut live = ToolCell::new_running("agent_fanout", "review in parallel");
        live.complete(
            "uncertain",
            42,
            String::new(),
            Some("a canonical run is visible".into()),
            None,
        );

        let persisted = live.to_persist().expect("settled tool persists");
        let restored = ToolCell::from_persist(persisted).expect("persisted tool restores");
        assert_eq!(restored.status, ToolStatus::Uncertain);
        assert_eq!(
            restored.output_summary.as_deref(),
            Some("a canonical run is visible")
        );
    }

    #[test]
    fn finalize_marks_stuck_running_as_uncertain() {
        // If a turn aborts mid-tool, retain the row without inventing a tool
        // failure that no terminal receipt established.
        let mut t = ToolCell::new_running("bash", "slow op");
        t.finalize();
        assert_eq!(t.status, ToolStatus::Uncertain);
        assert!(t.duration_ms.is_some(), "duration snapshotted on finalize");
        assert_eq!(
            t.output_summary.as_deref(),
            Some(
                "Bash ended without a result payload: slow op.\nThe execution outcome could not be confirmed."
            )
        );
        assert_eq!(t.output.as_deref(), t.output_summary.as_deref());
        assert!(!t.is_live());
    }

    // ── Persistence ──────────────────────────────────────────────

    #[test]
    fn running_does_not_persist() {
        let t = ToolCell::new_running("bash", "sleep 10");
        assert!(t.to_persist().is_none(), "live cells must stay off disk");
    }

    #[test]
    fn persist_roundtrip_success_and_failure() {
        for base in [
            ok_tool("bash", "ls /tmp", 42),
            err_tool("read", "missing.rs", 120),
        ] {
            let persisted = base.to_persist().expect("must persist");
            let back = ToolCell::from_persist(persisted).expect("from_persist");
            assert_eq!(back.status, base.status);
            assert_eq!(back.name, base.name);
            assert_eq!(back.description, base.description);
            assert_eq!(back.duration_ms, base.duration_ms);
        }
    }

    #[test]
    fn from_persist_rejects_wrong_variant() {
        let wrong = TurnEvent::User {
            image_count: 0,
            ts: None,
            text: "x".into(),
        };
        assert!(ToolCell::from_persist(wrong).is_none());
    }

    // ── Render ───────────────────────────────────────────────────

    #[test]
    fn success_header_uses_compact_title_and_meta() {
        let t = ok_tool("bash", "ls /tmp", 42);
        let out = render(&t, 80, 3);
        assert!(
            out.contains("● Ran Bash · 42ms"),
            "unexpected header: {out}"
        );
        assert!(out.contains("└ ls /tmp"));
    }

    #[test]
    fn running_header_uses_present_tense_lifecycle() {
        let t = ToolCell::new_running("agent_fanout", "agent_fanout");
        let out = render(&t, 80, 3);
        assert!(out.contains("Running Agent Fanout"), "{out}");
        assert!(!out.contains("Ran Agent Fanout"), "{out}");
        assert!(
            !out.contains("● Running") && !out.contains("• Running"),
            "{out}"
        );
    }

    #[test]
    fn live_and_frozen_tool_titles_share_the_same_text_column() {
        let mut tool = ToolCell::new_running("bash", "$ cargo test");
        let live = tool.display_lines(80);
        assert_eq!(live[0].spans[0].content.as_ref(), "");

        tool.complete("success", 42, "$ cargo test".into(), None, None);
        let frozen = tool.display_lines(80);
        let marker = &frozen[0].spans[0];
        assert_eq!(marker.content.as_ref(), "● ");
        assert_eq!(marker.content.width(), 2);
        assert_eq!(marker.style.fg, Some(crate::tui::theme::current().success));
    }

    #[test]
    fn failed_header_names_the_failure_instead_of_reporting_successful_execution() {
        let t = err_tool("bash", "false", 10);
        let out = render(&t, 80, 3);
        assert!(out.contains("● Failed Bash · 10ms"), "{out}");
        assert!(!out.contains("● Ran Bash"), "{out}");
        let lines = t.display_lines(80);
        assert_eq!(lines[0].spans[0].content.as_ref(), "● ");
        assert_eq!(
            lines[0].spans[0].style.fg,
            Some(crate::tui::theme::current().error)
        );
    }

    #[test]
    fn pre_execution_rejection_is_not_rendered_as_ran() {
        let mut t = err_tool("agent_fanout", "agent_fanout", 10);
        t.output = Some(
            serde_json::json!({
                "status": "failed",
                "error_kind": "tool_invalid_args",
                "advisory": {"executed": false}
            })
            .to_string(),
        );
        let out = render(&t, 100, 4);
        assert!(out.contains("Did not run Agent Fanout · 10ms"), "{out}");
        assert!(!out.contains("Ran Agent Fanout"), "{out}");
    }

    #[test]
    fn uncertain_execution_is_not_rendered_as_ran() {
        let mut cell = ToolCell::new_running("agent_fanout", "agent_fanout");
        cell.complete(
            "uncertain",
            1,
            String::new(),
            Some("Launch confirmation is delayed".to_string()),
            None,
        );
        let output = render(&cell, 100, 4);
        assert!(
            output.contains("Could not confirm Agent Fanout · 1ms"),
            "{output}"
        );
        assert!(!output.contains("Ran Agent Fanout"), "{output}");
    }

    #[test]
    fn bash_rejection_remains_not_run_after_journal_restore() {
        let mut live = ToolCell::new_running("bash", "$ git diff --name-only");
        live.complete(
            "rejected",
            8,
            String::new(),
            Some("Error: workdir is not authorized; no command was run".into()),
            None,
        );
        let persisted = live.to_persist().unwrap();
        let serialized = serde_json::to_string(&persisted).unwrap();
        let restored = ToolCell::from_persist(serde_json::from_str(&serialized).unwrap()).unwrap();
        for cell in [&live, &restored] {
            let output = render(cell, 120, 5);
            assert!(output.contains("Did not run Bash"), "{output}");
            assert!(!output.contains("Failed Bash"), "{output}");
            assert!(output.contains("no command was run"), "{output}");
        }
    }

    #[test]
    fn typed_rejection_is_rendered_and_legacy_replay_preserves_its_meaning() {
        let legacy_output = "Error: Tool 'remote_catalog' is not available in this turn yet. It appears in <deferred-tools>.";
        let mut live = ToolCell::new_running("remote_catalog", "list entries");
        live.complete(
            "rejected",
            1,
            String::new(),
            Some(legacy_output.to_string()),
            None,
        );
        assert_eq!(live.status, ToolStatus::Rejected);
        let live_output = render(&live, 100, 4);
        assert!(
            live_output.contains("Did not run Remote Catalog · 1ms"),
            "{live_output}"
        );

        let replay = ToolCell::from_persist(
            live.to_persist()
                .expect("terminal rejected cell must remain journaled"),
        )
        .expect("persisted tool cell");
        let replay_output = render(&replay, 100, 4);
        assert!(
            replay_output.contains("Did not run Remote Catalog · 1ms"),
            "{replay_output}"
        );
        assert!(
            !replay_output.contains("Ran Remote Catalog"),
            "{replay_output}"
        );
    }

    #[test]
    fn bash_description_promotes_command_text() {
        let t = ok_tool("bash", "$ git diff --stat", 42);
        let lines = t.display_lines(80);
        let desc = &lines[1];
        assert_eq!(desc.spans[1].content.as_ref(), "$ ");
        assert_eq!(
            desc.spans[2].style.fg,
            Some(crate::tui::theme::current().command)
        );
    }

    #[test]
    fn bash_rtk_badge_preserves_command_highlighting() {
        let mut t = ToolCell::new_running("bash", "$ cargo test");
        t.complete("completed", 42, "[RTK] $ cargo test".into(), None, None);
        let lines = t.display_lines(80);
        assert!(lines[1].to_string().contains("[RTK] $ cargo test"));
        let cargo = lines[1]
            .spans
            .iter()
            .find(|span| span.content == "cargo")
            .unwrap();
        assert_eq!(cargo.style.fg, Some(crate::tui::theme::current().command));
        assert!(
            cargo
                .style
                .add_modifier
                .contains(ratatui::style::Modifier::BOLD)
        );
    }

    #[test]
    fn failed_tool_without_summary_falls_back_to_output_preview() {
        let mut t = err_tool("bash", "cat missing.txt", 10);
        t.output = Some("cat: missing.txt: No such file or directory".into());
        let out = render(&t, 80, 5);
        assert!(!out.contains("Details in transcript"), "{out}");
        assert!(out.contains("No such file or directory"), "{out}");
        assert!(!out.contains("Ctrl+O transcript"), "{out}");
    }

    #[test]
    fn failed_tool_without_any_details_says_so_explicitly() {
        let t = err_tool("read", "Reading: missing.txt", 10);
        let out = render(&t, 80, 4);
        assert!(
            out.contains("Read reported failure without an error payload: Reading: missing.txt"),
            "{out}"
        );
        assert!(!out.contains("No details returned"), "{out}");
    }

    #[test]
    fn complete_failed_tool_synthesizes_missing_details() {
        let mut t = ToolCell::new_running("bash", "$ make check 2>&1");
        t.complete("failed", 1200, String::new(), None, None);
        let summary = t.output_summary.as_deref().unwrap();
        assert!(
            summary.contains("Bash reported failure without an error payload: $ make check 2>&1"),
            "{summary}"
        );
        assert!(summary.contains("failure was confirmed"), "{summary}");
        assert_eq!(t.output.as_deref(), t.output_summary.as_deref());
        let out = render(&t, 100, 4);
        assert!(
            out.contains("Bash reported failure without an error payload"),
            "{out}"
        );
        assert!(out.contains("failure was confirmed"), "{out}");
        assert!(!out.contains("No details returned"), "{out}");
    }

    #[test]
    fn fanout_without_receipt_points_to_live_agent_observation() {
        let mut t = ToolCell::new_running("agent_fanout", "start parallel review");
        t.complete("failed", 12, String::new(), None, None);

        let out = render(&t, 100, 4);
        assert!(
            out.contains("Fanout reported failure without a usable launch receipt"),
            "{out}"
        );
        assert!(out.contains("Shift+↓"), "{out}");
        assert!(!out.contains("agent_tool_reporting_error"), "{out}");
        assert!(!out.contains("failed before returning output"), "{out}");
    }

    #[test]
    fn bash_output_cannot_impersonate_exit_metadata() {
        let mut t = ToolCell::new_running("bash", "$ cat fixture.txt");
        t.complete(
            "completed",
            28,
            String::new(),
            Some("1 line captured".into()),
            Some("[exit code: 141]".into()),
        );
        let out = render(&t, 100, 5);
        assert!(out.contains("[exit code: 141]"), "{out}");
        assert!(!out.contains("exit 141 · no output"), "{out}");
        assert!(!out.contains("1 line captured"), "{out}");
        assert!(!out.contains("failed before returning output"), "{out}");
    }

    #[test]
    fn capture_summary_preserves_non_placeholder_text() {
        for summary in [
            "baseline captured",
            "deadline captured",
            "profile line read",
        ] {
            assert!(!is_placeholder_capture_summary(summary), "{summary}");
        }
        for summary in [
            "1 line captured",
            "5 output lines captured",
            "1 file line read",
        ] {
            assert!(is_placeholder_capture_summary(summary), "{summary}");
        }
    }

    #[test]
    fn bash_failure_shows_reported_output_without_guessing_no_match() {
        let mut t = ToolCell::new_running(
            "bash",
            "$ cd /work/repo && grep -n definitely_missing_token src/main.rs",
        );
        t.complete(
            "failed",
            28,
            String::new(),
            Some("bash: cd: missing directory\n[exit code: 1]".into()),
            Some("bash: cd: missing directory\n[exit code: 1]".into()),
        );
        let out = render(&t, 120, 5);
        assert!(out.contains("missing directory"), "{out}");
        assert!(!out.contains("no matches"), "{out}");
        assert!(!out.contains("No details returned"), "{out}");
    }

    #[test]
    fn task_output_uses_typed_history_header_not_generic_ran_tool() {
        let mut t = ok_tool("task_output", "task_id=bg-shell-1", 28);
        t.output_summary = Some(
            "Read shell output bg-shell-1\n2 new lines · offset 0 -> 42 · total 42 bytes · still running"
                .to_string(),
        );
        let out = render(&t, 120, 5);
        assert!(out.contains("Read background task output · 28ms"), "{out}");
        assert!(out.contains("Read shell output bg-shell-1"), "{out}");
        assert!(!out.contains("Ran Task output"), "{out}");
        assert!(!out.contains("Ran Read background task output"), "{out}");
    }

    #[test]
    fn task_stop_uses_typed_history_header_not_generic_ran_tool() {
        let mut t = ok_tool("task_stop", "task_id=bg-shell-2", 31);
        t.output_summary = Some("Background task bg-shell-2 stopped.".to_string());
        let out = render(&t, 120, 4);
        assert!(out.contains("Stop background task · 31ms"), "{out}");
        assert!(out.contains("Background task bg-shell-2 stopped."), "{out}");
        assert!(!out.contains("Ran Task stop"), "{out}");
    }

    #[test]
    fn task_list_uses_typed_history_header_not_generic_ran_tool() {
        let mut t = ok_tool("task_list", "", 19);
        t.output_summary = Some(
            "<background_tasks count=\"1\">\n<task id=\"bg-shell-1\" kind=\"shell\" status=\"running\" live_control=\"available\" elapsed_ms=\"1200\" command=\"cargo test &amp;&amp; echo ok\" output_ref=\"stdout: /tmp/bg-shell-1.stdout\" output_offset=\"0\" total_output_bytes=\"12\" total_output_lines=\"1\" preview=\"ok\" />\n</background_tasks>"
                .to_string(),
        );
        let out = render(&t, 140, 5);
        assert!(out.contains("List background tasks · 19ms"), "{out}");
        assert!(out.contains("1 background task"), "{out}");
        assert!(out.contains("bg-shell-1  shell  running  1.2s"), "{out}");
        assert!(out.contains("cargo test && echo ok"), "{out}");
        assert!(!out.contains("<background_tasks"), "{out}");
        assert!(!out.contains("live_control"), "{out}");
        assert!(!out.contains("output_ref"), "{out}");
        assert!(!out.contains("Ran Task list"), "{out}");
    }

    #[test]
    fn task_list_empty_xml_renders_explicit_empty_state() {
        let mut t = ok_tool("task_list", "", 12);
        t.output_summary = Some("<background_tasks count=\"0\" />".to_string());
        let out = render(&t, 100, 4);
        assert!(out.contains("List background tasks · 12ms"), "{out}");
        assert!(out.contains("No background tasks."), "{out}");
        assert!(!out.contains("<background_tasks"), "{out}");
    }

    #[test]
    fn complete_failed_tool_treats_blank_output_as_missing_details() {
        let mut t = ToolCell::new_running("read_file", "Reading: src/main.rs");
        t.complete(
            "failed",
            19,
            String::new(),
            Some(" \n ".into()),
            Some("\t".into()),
        );
        let summary = t.output_summary.as_deref().unwrap();
        assert!(
            summary
                .contains("Read reported failure without an error payload: Reading: src/main.rs"),
            "{summary}"
        );
        assert!(summary.contains("failure was confirmed"), "{summary}");
        assert_eq!(t.output.as_deref(), t.output_summary.as_deref());
    }

    #[test]
    fn seconds_formatting_kicks_in_above_1s() {
        let t = ok_tool("build", "cargo build", 2500);
        let out = render(&t, 80, 2);
        assert!(out.contains("· 2.5s"), "sub-second boundary wrong: {out}");
    }

    #[test]
    fn output_summary_truncates_at_5_lines_with_marker() {
        let mut t = ok_tool("ls", "ls -la", 8);
        t.output_summary = Some(
            (1..=8)
                .map(|i| format!("file-{i}"))
                .collect::<Vec<_>>()
                .join("\n"),
        );
        let out = render(&t, 80, 8);
        assert!(out.contains("file-1"));
        assert!(out.contains("file-5"));
        assert!(!out.contains("file-6"), "row 6 should have been trimmed");
        assert!(out.contains("… +3 lines"));
        assert!(out.contains("(Ctrl+O to view transcript)"));
    }

    #[test]
    fn render_strips_unsafe_terminal_control_bytes_from_tool_text() {
        let mut t = ok_tool("bash\x1b[31m", "printf '\x1b[31mboom\r\tok'", 8);
        t.output_summary = Some("line-1\x1b[2J\nline-2\u{009b}1m".into());

        let out = render(&t, 100, 6);
        assert!(out.contains("Bash"));
        let boom = out
            .find("boom")
            .expect("sanitized command keeps visible stdout");
        let ok = out
            .find("ok")
            .expect("sanitized command keeps text after tab");
        assert!(
            boom < ok,
            "sanitized command should preserve visible text order: {out}"
        );
        assert!(out.contains("line-1"));
        assert!(out.contains("line-2"));
        assert!(!out.contains("[2J"));
        assert!(!out.contains("[31m"));
        assert!(!out.contains("1m"));
        assert!(!out.contains('\x1b'));
        assert!(!out.contains('\r'));
        assert!(!out.contains('\u{9b}'));
    }

    #[test]
    fn ansi_wrapped_diff_summary_still_uses_diff_renderer() {
        let mut t = ok_tool("write_file", "/tmp/hello.py", 7);
        t.output_summary = Some(
            "\x1b[2mhello.py\x1b[0m\n\x1b[38;5;10m+\x1b[39m\x1b[38;5;10m#!/usr/bin/env python3\x1b[0m\n\x1b[38;5;10m+\x1b[39mprint(\"hello\")".into(),
        );

        let out = render(&t, 100, 8);
        assert!(out.contains("hello.py"));
        assert_diff_row(&out, 1, '+', "#!/usr/bin/env python3");
        assert_diff_row(&out, 2, '+', "print(\"hello\")");
        assert!(!out.contains("[38;5;10m"));
        assert!(!out.contains("[2m"));
    }

    #[test]
    fn raw_diff_preview_preserves_folded_change_count() {
        let mut t = ok_tool("str_replace", "src/hello.py", 7);
        t.output_summary = Some(
            "\
--- a/src/hello.py\n\
+++ b/src/hello.py\n\
@@ -1,2 +1,7 @@\n\
-print(\"old\")\n\
+print(\"new1\")\n\
+print(\"new2\")\n\
+print(\"new3\")\n\
+print(\"new4\")\n\
+print(\"new5\")\n\
… +1 more changed lines"
                .into(),
        );

        let out = render(&t, 100, 12);
        assert_diff_row(&out, 1, '-', "print(\"old\")");
        assert_diff_row(&out, 1, '+', "print(\"new1\")");
        assert_diff_row(&out, 5, '+', "print(\"new5\")");
        assert!(out.contains("… +1 more changed lines"), "{out}");
        assert!(out.contains("(Ctrl+O to view transcript)"), "{out}");
    }

    #[test]
    fn diff_preview_prefix_uses_same_background_as_changed_line() {
        let mut t = ok_tool("str_replace", "src/main.rs", 120);
        t.output_summary = Some("@@ -1,1 +1,1 @@\n-fn old_name() {}\n+fn new_name() {}".into());

        let lines = t.display_lines(80);
        let diff_line = lines
            .iter()
            .find(|line| {
                let rendered: String = line
                    .spans
                    .iter()
                    .map(|span| span.content.as_ref())
                    .collect();
                rendered.contains("old_name")
            })
            .expect("expected diff line");

        let prefix_bg = diff_line.spans[0].style.bg;
        let number_bg = diff_line.spans[1].style.bg;
        assert_eq!(prefix_bg, number_bg);
        assert!(prefix_bg.is_some());
    }

    #[test]
    fn placeholder_capture_summary_prefers_real_output_preview() {
        let mut t = ok_tool("bash", "$ head -300 /tmp/review.code.diff", 54);
        t.output_summary = Some("286 lines captured".into());
        t.output = Some("line 1\nline 2\nline 3\nline 4\nline 5\nline 6".into());
        let out = render(&t, 80, 9);
        assert!(out.contains("line 1"), "{out}");
        assert!(out.contains("line 5"), "{out}");
        assert!(!out.contains("286 lines captured"), "{out}");
        assert!(out.contains("(Ctrl+O to view transcript)"), "{out}");
    }

    #[test]
    fn long_plain_output_wraps_with_hanging_indent() {
        let mut t = ok_tool("bash", "$ head -300 /tmp/review.code.diff", 54);
        t.output = Some("crates/astra-cli/src/tui/bottom_pane/snapshots/astra__tui__bottom_pane__queue_preview_tests__bottom_surface_active_42.snap:6: trailing whitespace.".into());
        let out = render(&t, 56, 6);
        let rows: Vec<&str> = out.lines().filter(|line| !line.trim().is_empty()).collect();
        assert!(rows.len() >= 3, "{out}");
        assert!(
            rows.iter().skip(3).any(|row| row.starts_with("    ")),
            "the last output branch should continue under its content: {rows:?}"
        );
    }

    #[test]
    fn expanded_output_preserves_indentation_pipes_tabs_and_empty_lines() {
        let mut tool = ok_tool("read_file", "file.rs", 1);
        tool.output = Some("1\t中a\n2\t  b\n    A|B\n\nend".into());
        let rows: Vec<String> = tool
            .display_lines_with_details(24, true)
            .iter()
            .map(|line| {
                line.spans
                    .iter()
                    .map(|span| span.content.as_ref())
                    .collect()
            })
            .collect();
        assert!(rows.iter().any(|row| row == "  ├ 1       中a"), "{rows:?}");
        assert!(rows.iter().any(|row| row == "  ├ 2         b"), "{rows:?}");
        assert!(rows.iter().any(|row| row == "  ├     A|B"), "{rows:?}");
        assert!(rows.iter().any(|row| row == "  ├ "), "{rows:?}");
        assert!(rows.iter().any(|row| row == "  └ end"), "{rows:?}");

        let (last, truncated) =
            wrap_plain_output_line("abcdefghijklm", 12, true, Style::default(), usize::MAX);
        let rows: Vec<String> = last
            .iter()
            .map(|line| {
                line.spans
                    .iter()
                    .map(|span| span.content.as_ref())
                    .collect()
            })
            .collect();
        assert!(!truncated);
        assert_eq!(rows, ["  └ abcdefgh", "    ijklm"]);
    }

    #[test]
    fn compact_single_line_output_has_bounded_rows_and_remains_expandable() {
        let mut tool = ok_tool("bash", "$ cat file", 1);
        let output = "x".repeat(10_000);
        tool.output = Some(output.clone());
        let compact = tool.transcript_lines(12, false);
        assert!(tool.has_transcript_details(12));
        assert!(compact.len() <= 12, "{} rows", compact.len());
        assert!(
            compact
                .iter()
                .any(|line| line.to_string().contains("more output"))
        );
        let expanded = tool.transcript_lines(12, true);
        assert!(expanded.len() > 100);
        assert_eq!(tool.output.as_deref(), Some(output.as_str()));

        tool.output = Some("x".repeat(200));
        assert!(
            tool.has_transcript_details(12),
            "physical truncation must be expandable"
        );
    }

    #[test]
    fn omitted_empty_lines_and_boundary_whitespace_are_expandable() {
        let mut tool = ok_tool("bash", "$ cat file", 1);
        tool.output = Some("one\ntwo\nthree\nfour\nfive\n".into());
        assert!(tool.has_transcript_details(80));
        let collapsed = tool.transcript_lines(80, false);
        assert!(
            collapsed
                .iter()
                .any(|line| line.to_string().contains("+1 lines"))
        );
        let expanded = tool.transcript_lines(80, true);
        assert!(expanded.iter().any(|line| line.to_string() == "  └ "));

        tool.output_summary = Some("body".into());
        tool.output = Some("body ".into());
        assert!(tool.has_transcript_details(80));
    }

    #[test]
    fn export_retains_rejected_execution_semantics_and_raw_receipt() {
        let mut tool = err_tool("read_file", "file.rs", 1);
        let receipt = r#"{"advisory":{"executed":false}}"#;
        tool.output_summary = Some(receipt.into());
        let exported = tool.transcript_detail_text();
        assert!(exported.starts_with("Did not run Read\n"), "{exported}");
        assert!(exported.contains(receipt));
    }

    #[test]
    fn export_omits_only_exact_first_line_previews() {
        let mut tool = ok_tool("read_file", "file.rs", 1);
        tool.output = Some("first\r\nsecond\n".into());
        tool.output_summary = Some("first".into());
        let text = tool.transcript_detail_text();
        assert_eq!(text.matches("first").count(), 1, "{text:?}");
        assert!(text.ends_with("first\r\nsecond\n"));

        tool.output_summary = Some("first line is a separate advisory".into());
        let text = tool.transcript_detail_text();
        assert!(
            text.contains("first line is a separate advisory\nfirst\r\nsecond"),
            "{text:?}"
        );
        tool.output_summary = Some("fir".into());
        assert!(tool.transcript_detail_text().contains("\nfir\nfirst\r\n"));
    }

    #[test]
    fn long_diff_rows_wrap_without_losing_diff_indent() {
        let mut t = ok_tool("str_replace", "src/main.rs", 120);
        t.output_summary = Some(
            "@@ -1,1 +1,1 @@\n-fn old_name_with_a_very_long_signature(argument_one: usize, argument_two: usize) {}\n+fn new_name_with_a_very_long_signature(argument_one: usize, argument_two: usize) {}"
                .into(),
        );
        let out = render(&t, 72, 8);
        let rows: Vec<&str> = out.lines().filter(|line| !line.trim().is_empty()).collect();
        assert!(rows.len() >= 4, "{out}");
        assert!(
            rows.iter()
                .skip(3)
                .any(|row| row.starts_with("           ")),
            "wrapped diff continuation should stay indented under the diff gutter: {rows:?}"
        );
    }

    #[test]
    fn edit_tools_render_as_edited_cards_with_counts() {
        let mut t = ok_tool("write_file", "src/main.rs", 120);
        t.output = Some(
            r#"{"success":true,"_cli_unified_diff":"--- a/src/main.rs\n+++ b/src/main.rs\n@@ -1 +1,2 @@\n-fn old_name() {}\n+fn new_name() {}\n+fn helper() {}\n"}"#
                .into(),
        );

        let out = render(&t, 100, 10);
        assert!(out.contains("● Edited src/main.rs · +2 -1"), "{out}");
        assert!(!out.contains("Ran Write file"), "{out}");
        assert_diff_row(&out, 1, '-', "fn old_name() {}");
        assert_diff_row(&out, 2, '+', "fn helper() {}");
    }

    #[test]
    fn header_like_edits_render_in_full_and_compact_tool_cards() {
        use crate::cli::cli_config::cli_formatting::compact_unified_diff_preview;

        let raw =
            "--- a/notes.txt\n+++ b/notes.txt\n@@ -41,2 +99,2 @@\n--- a/old\n+++ b/new\n same\n";
        let mut edit = ok_tool("write_file", "notes.txt", 7);
        edit.output = Some(serde_json::json!({"success":true,"_cli_unified_diff":raw}).to_string());
        let full = render(&edit, 100, 12);
        assert!(full.contains("Edited notes.txt · +1 -1"), "{full}");
        assert!(full.contains("42  100 │   same"), "{full}");

        let mut bash = ok_tool("bash", "git diff", 7);
        bash.output_summary = Some(compact_unified_diff_preview(raw, 5));
        for out in [full, render(&bash, 100, 12)] {
            assert_diff_row(&out, 41, '-', "-- a/old");
            assert_diff_row(&out, 99, '+', "++ b/new");
        }
    }

    #[test]
    fn compact_edit_card_counts_real_files_and_header_like_changes() {
        use crate::cli::cli_config::cli_formatting::compact_unified_diff_preview;

        let raw = concat!(
            "--- a/one\n+++ b/one\n@@ -1,3 +1,3 @@\n before\n-old\n+new\n after\n",
            "--- a/two\n+++ b/two\n@@ -5 +7 @@\n--- a/old\n+++ b/new\n",
        );
        let mut edit = ok_tool("multi_edit", "two paths", 7);
        edit.output_summary = Some(compact_unified_diff_preview(raw, 5));
        let out = render(&edit, 100, 14);
        assert!(out.contains("Edited 2 files · +2 -2"), "{out}");
        assert_diff_row(&out, 5, '-', "-- a/old");
        assert_diff_row(&out, 7, '+', "++ b/new");
    }

    #[test]
    fn compact_card_keeps_coordinates_across_skipped_context() {
        use crate::cli::cli_config::cli_formatting::compact_unified_diff_preview;

        let raw = concat!(
            "--- a/one\n+++ b/one\n@@ -1,4 +6,4 @@ method - name\n",
            " before\n--- a/old\n+++ b/new\n between\n-x\n+y\n",
        );
        let mut edit = ok_tool("str_replace", "one", 7);
        let summary = compact_unified_diff_preview(raw, 5);
        assert!(summary.contains("@@ -2 +7 @@ method - name"), "{summary}");
        assert!(summary.contains("@@ -4 +9 @@ method - name"), "{summary}");
        edit.output_summary = Some(summary);
        let out = render(&edit, 100, 14);
        assert_diff_row(&out, 2, '-', "-- a/old");
        assert_diff_row(&out, 7, '+', "++ b/new");
        assert_diff_row(&out, 4, '-', "x");
        assert_diff_row(&out, 9, '+', "y");
    }

    #[test]
    fn compact_card_does_not_turn_changes_before_context_into_another_file() {
        use crate::cli::cli_config::cli_formatting::compact_unified_diff_preview;

        let raw =
            "--- a/one\n+++ b/one\n@@ -1,4 +1,3 @@\n-gone\n--- a/old\n+++ b/new\n same\n-x\n+y\n";
        let mut edit = ok_tool("str_replace", "one", 7);
        edit.output_summary = Some(compact_unified_diff_preview(raw, 5));
        let out = render(&edit, 100, 14);
        assert!(out.contains("Edited one · +2 -3"), "{out}");
        assert_diff_row(&out, 2, '-', "-- a/old");
        assert_diff_row(&out, 1, '+', "++ b/new");
        assert_diff_row(&out, 4, '-', "x");
        assert_diff_row(&out, 3, '+', "y");
    }

    #[test]
    fn single_file_receipt_preserves_header_like_changes_before_another_hunk() {
        let raw = concat!(
            "--- a/one\n+++ b/one\n@@ -1,3 +1,2 @@\n same\n-gone\n--- a/old\n+++ b/new\n",
            "@@ -8 +7 @@\n-x\n+y\n",
        );
        let mut edit = ok_tool("str_replace", "one", 7);
        edit.output = Some(format!(
            "<<<ASTRA_UNIFIED_DIFF>>>\n{raw}<<<END_ASTRA_UNIFIED_DIFF>>>"
        ));
        let out = render(&edit, 100, 14);
        assert!(out.contains("Edited one · +2 -3"), "{out}");
        assert_diff_row(&out, 3, '-', "-- a/old");
        assert_diff_row(&out, 2, '+', "++ b/new");
    }

    #[test]
    fn bash_capture_needs_a_real_hunk_to_reclassify_file_headers() {
        let mut bash = ok_tool("bash", "git diff", 7);
        bash.output_summary = Some("3 lines captured".into());
        bash.output = Some("@@ -2 +4 @@\n--- old\n+++ new".into());
        let out = render(&bash, 100, 8);
        assert_diff_row(&out, 2, '-', "-- old");
        assert_diff_row(&out, 4, '+', "++ new");

        bash.output = Some("@@ notes\n--- old\n+++ new".into());
        let plain = render(&bash, 100, 8);
        assert!(
            plain.contains("--- old") && plain.contains("+++ new"),
            "{plain}"
        );
        assert!(!plain.contains("│ - -- old"), "{plain}");
    }

    #[test]
    fn diff_check_style_output_stays_plain_text() {
        let mut t = ok_tool("bash", "git diff --check", 173);
        t.output = Some(
            "crates/astra-cli/src/tui/bottom_pane/snapshots/astra__tui__bottom_pane__queue_preview_tests__bottom_surface_active_42.snap:6: trailing whitespace.\n+\ncrates/astra-cli/src/tui/bottom_pane/snapshots/astra__tui__bottom_pane__queue_preview_tests__bottom_surface_active_42.snap:8: trailing whitespace.\n+"
                .into(),
        );

        let lines = t.display_lines(56);
        assert!(lines.iter().any(|line| {
            let rendered: String = line
                .spans
                .iter()
                .map(|span| span.content.as_ref())
                .collect();
            rendered.starts_with("  ├ ")
        }));
        assert!(lines.iter().any(|line| {
            let rendered: String = line
                .spans
                .iter()
                .map(|span| span.content.as_ref())
                .collect();
            rendered.contains("espace.")
        }));
        assert!(
            !lines.iter().any(|line| {
                let rendered: String = line
                    .spans
                    .iter()
                    .map(|span| span.content.as_ref())
                    .collect();
                rendered.contains("   1 + ")
            }),
            "diff-check output should not be rendered as a unified diff"
        );
    }

    #[test]
    fn diff_rows_carry_full_surface_without_viewport_padding() {
        let mut t = ok_tool("str_replace", "src/main.rs", 120);
        t.output_summary = Some("@@ -1,1 +1,1 @@\n-fn old_name() {}\n+fn new_name() {}".into());

        let lines = t.display_lines(80);
        let diff_line = lines
            .iter()
            .find(|line| {
                let rendered: String = line
                    .spans
                    .iter()
                    .map(|span| span.content.as_ref())
                    .collect();
                rendered.contains("new_name")
            })
            .expect("expected added diff line");

        assert_eq!(diff_line.style.bg, diff_line.spans[1].style.bg);
        assert!(
            diff_line.width() < 80,
            "full-row background is semantic metadata; spaces must not encode viewport width: {:?}",
            diff_line.spans
        );
    }

    #[test]
    fn diff_rows_paint_the_entire_rendered_terminal_row() {
        let mut t = ok_tool("str_replace", "src/main.rs", 120);
        t.output_summary = Some("@@ -1,1 +1,1 @@\n-fn old_name() {}\n+fn new_name() {}".into());

        let width = 80;
        let lines = sanitize_lines_for_buffer(t.display_lines(width));
        let paragraph = crate::tui::render::line_utils::FullRowParagraph::new(lines)
            .wrap(ratatui::widgets::Wrap { trim: false });
        let buffer = draw_widget(paragraph, width, 12);
        let added_row = (0..12)
            .find(|&y| {
                (0..width)
                    .map(|x| buffer[(x, y)].symbol())
                    .collect::<String>()
                    .contains("new_name")
            })
            .expect("rendered added diff row");
        let expected_bg = crate::tui::theme::current()
            .diff_add_style()
            .bg
            .expect("diff add style always defines a row background");

        assert!(
            (0..width).all(|x| buffer[(x, added_row)].bg == expected_bg),
            "an added edit row must retain its semantic background through the terminal edge"
        );
    }

    #[test]
    fn bash_unified_diff_uses_the_same_full_row_surface_as_edit() {
        let mut t = ok_tool("bash", "$ git diff -- pkg/txn.go", 42);
        t.output = Some("@@ -40,0 +40,2 @@\n+func sealAndRunWhenDrained() {}\n+\n".into());

        let width = 96;
        let lines = sanitize_lines_for_buffer(t.display_lines(width));
        let paragraph = crate::tui::render::line_utils::FullRowParagraph::new(lines)
            .wrap(ratatui::widgets::Wrap { trim: false });
        let buffer = draw_widget(paragraph, width, 10);
        let added_row = (0..10)
            .find(|&y| {
                (0..width)
                    .map(|x| buffer[(x, y)].symbol())
                    .collect::<String>()
                    .contains("sealAndRunWhenDrained")
            })
            .expect("rendered added bash diff row");
        let expected_bg = crate::tui::theme::current()
            .diff_add_style()
            .bg
            .expect("diff add style always defines a row background");
        assert!(
            (0..width).all(|x| buffer[(x, added_row)].bg == expected_bg),
            "a bash diff row must use the same full-width semantic surface as edit"
        );
    }

    #[test]
    fn blank_changed_lines_are_single_semantic_rows_not_visual_spacers() {
        let mut t = ok_tool("bash", "$ git diff -- src/main.rs", 42);
        t.output =
            Some("@@ -10,0 +10,3 @@\n+fn before_blank() {}\n+\n+fn after_blank() {}\n".into());

        let width = 72;
        let lines = sanitize_lines_for_buffer(t.display_lines(width));
        let rendered_line = |line: &ratatui::text::Line<'_>| {
            line.spans
                .iter()
                .map(|span| span.content.as_ref())
                .collect::<String>()
        };
        let before = lines
            .iter()
            .position(|line| rendered_line(line).contains("before_blank"))
            .expect("first changed line");
        let after = lines
            .iter()
            .position(|line| rendered_line(line).contains("after_blank"))
            .expect("last changed line");
        assert_eq!(after, before + 2, "blank source line must occupy one row");
        let blank = &lines[before + 1];
        assert!(
            rendered_line(blank).contains("+ "),
            "blank source line must retain its diff identity: {blank:?}"
        );
        assert_eq!(blank.style.bg, lines[before].style.bg);
        assert_eq!(blank.style.bg, lines[after].style.bg);

        let paragraph =
            ratatui::widgets::Paragraph::new(lines).wrap(ratatui::widgets::Wrap { trim: false });
        let buffer = draw_widget(paragraph, width, 10);
        let find_row = |needle: &str| {
            (0..10)
                .find(|&y| {
                    (0..width)
                        .map(|x| buffer[(x, y)].symbol())
                        .collect::<String>()
                        .contains(needle)
                })
                .expect("changed line is visible")
        };
        let before_row = find_row("before_blank");
        let after_row = find_row("after_blank");
        assert_eq!(
            after_row,
            before_row + 2,
            "the blank added source line must retain the edit surface without inserting a spacer"
        );
    }

    #[test]
    fn wrapped_diff_rows_keep_gutter_structure_and_background() {
        let mut t = ok_tool("str_replace", "src/main.rs", 120);
        t.output_summary = Some(
            "@@ -1 +1 @@\n-println!(\"old\");\n+println!(\"this_is_a_very_long_replacement_line_without_spaces_to_force_wrapping\");".into(),
        );

        let lines = t.display_lines(48);
        let first_idx = lines
            .iter()
            .position(|line| {
                line.spans.len() >= 3
                    && line.spans[2].content.as_ref() == "+ "
                    && line
                        .spans
                        .iter()
                        .skip(3)
                        .any(|span| span.content.as_ref().contains("println!("))
            })
            .expect("expected first added diff row");
        let continuation = &lines[first_idx + 1];
        let first = &lines[first_idx];
        for index in 0..3 {
            assert!(
                continuation.spans[index]
                    .content
                    .chars()
                    .all(char::is_whitespace),
                "continuation structural columns must be blank: {continuation:?}"
            );
            assert_eq!(
                UnicodeWidthStr::width(continuation.spans[index].content.as_ref()),
                UnicodeWidthStr::width(first.spans[index].content.as_ref()),
                "continuation must preserve the source row's column grid"
            );
        }
        let bg = continuation.spans[1].style.bg;
        assert!(bg.is_some(), "expected wrapped diff background");
        assert_eq!(continuation.spans[0].style.bg, bg);
        assert_eq!(continuation.spans[2].style.bg, bg);
    }

    // ── Progress signals ─────────────────────────────────────────

    #[test]
    fn set_progress_is_monotonic() {
        let mut t = ToolCell::new_running("bash", "long");
        t.set_progress(10, 512);
        t.set_progress(25, 2_048);
        assert_eq!(t.progress_lines, 25);
        assert_eq!(t.progress_bytes, 2_048);

        // A regression (out-of-order or clobbering update) must not
        // roll counters back.
        t.set_progress(5, 100);
        assert_eq!(t.progress_lines, 25);
        assert_eq!(t.progress_bytes, 2_048);
    }

    #[test]
    fn long_running_bash_row_advertises_ctrl_b_when_enabled() {
        let mut t = ToolCell::new_running("bash", "$ cargo test");
        t.set_ctrl_b_background_hint(true);
        t.started_at = Instant::now() - std::time::Duration::from_secs(4);
        let out = render(&t, 100, 4);
        assert!(out.contains("Ctrl+B background"), "{out}");
        assert!(!out.contains('░') && !out.contains('▓'), "{out}");
    }

    #[test]
    fn long_running_bash_row_does_not_advertise_ctrl_b_by_default() {
        let mut t = ToolCell::new_running("bash", "$ cargo test");
        t.started_at = Instant::now() - std::time::Duration::from_secs(4);
        let out = render(&t, 100, 4);
        assert!(!out.contains("Ctrl+B"), "{out}");
        assert!(!out.contains('░') && !out.contains('▓'), "{out}");
    }

    #[test]
    fn real_stream_progress_keeps_compact_monotonic_counters() {
        let mut t = ToolCell::new_running("bash", "$ cargo test");
        t.started_at = Instant::now() - std::time::Duration::from_secs(4);
        t.set_progress(12, 2_048);
        let out = render(&t, 100, 4);
        assert!(out.contains("streaming · 12 lines · 2.0 KB"), "{out}");
        assert!(!out.contains('░') && !out.contains('▓'), "{out}");
    }

    #[test]
    fn long_running_non_shell_row_does_not_advertise_ctrl_b() {
        let mut t = ToolCell::new_running("read_file", "Reading: src/main.rs");
        t.set_ctrl_b_background_hint(true);
        t.started_at = Instant::now() - std::time::Duration::from_secs(4);
        let out = render(&t, 100, 4);
        assert!(!out.contains("Ctrl+B"), "{out}");
    }

    #[test]
    fn format_bytes_picks_compact_unit() {
        assert_eq!(format_bytes(0), "0 B");
        assert_eq!(format_bytes(512), "512 B");
        assert_eq!(format_bytes(2_048), "2.0 KB");
        assert_eq!(format_bytes(5 * 1024 * 1024), "5.0 MB");
    }

    // ── Snapshots ────────────────────────────────────────────────

    #[test]
    fn snapshot_ok_no_output_80() {
        crate::tui::testing::assert_tui_snapshot!(
            "tool_ok_no_output_80",
            render(&ok_tool("bash", "ls /tmp", 42), 80, 3)
        );
    }

    #[test]
    fn snapshot_ok_with_summary_80() {
        let mut t = ok_tool("read", "Cargo.toml", 120);
        t.output_summary = Some("[package]\nname = \"demo\"".into());
        crate::tui::testing::assert_tui_snapshot!("tool_ok_with_summary_80", render(&t, 80, 5));
    }

    #[test]
    fn snapshot_err_80() {
        crate::tui::testing::assert_tui_snapshot!(
            "tool_err_80",
            render(&err_tool("bash", "false", 10), 80, 3)
        );
    }
}
