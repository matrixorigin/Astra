//! Reasoning / thinking history cell — the model's internal
//! monologue, when the provider exposes it.
//!
//! While streaming: a fixed-height scrolling preview window so the
//! composer stays visible. After completion: collapses to a one-line
//! header (`✓ Thought · Xs · N lines · N tokens`) — not a framed window or
//! expanding pill. A reasoning cell is just another cell in the
//! scrollback; toggle visibility lives in ChatWidget, not here.
//!
//! Duration is captured at `finalize()` and rendered in the
//! header (`· 3s`). Persists as [`TurnEvent::Thinking`].

use std::any::Any;
use std::time::{Duration, Instant};

use ratatui::style::{Modifier, Style};
use ratatui::text::{Line, Span};

use super::HistoryCell;
use crate::tui::turn_event::TurnEvent;

#[derive(Debug, Clone)]
pub(crate) struct ReasoningCell {
    pub(crate) model_item_id: Option<String>,
    text: String,
    terminal_controls: crate::tui::render::line_utils::TerminalControlTracker,
    chars: usize,
    newlines: usize,
    has_content: bool,
    live: bool,
    /// When the cell was created. Used to compute duration on
    /// finalize. Not persisted — we only keep the final
    /// `duration_ms`.
    started_at: Option<Instant>,
    duration: Option<Duration>,
    ts: Option<String>,
}

impl ReasoningCell {
    pub fn new_streaming() -> Self {
        Self {
            model_item_id: None,
            text: String::new(),
            terminal_controls: crate::tui::render::line_utils::TerminalControlTracker::default(),
            chars: 0,
            newlines: 0,
            has_content: false,
            live: true,
            started_at: Some(Instant::now()),
            duration: None,
            ts: None,
        }
    }

    /// Answer deltas can continue between thought fragments, so wall time
    /// cannot measure the duration of this reasoning.
    pub fn for_interleaved_answer(model_item_id: &str) -> Self {
        Self {
            model_item_id: Some(model_item_id.to_owned()),
            started_at: None,
            ..Self::new_streaming()
        }
    }

    /// Build from a complete reasoning blob (replay path).
    pub fn from_text(text: impl Into<String>, duration_ms: Option<u64>) -> Self {
        let text = text.into();
        let (chars, newlines, has_content) = reasoning_text_stats(&text);
        Self {
            model_item_id: None,
            chars,
            newlines,
            has_content,
            terminal_controls: crate::tui::render::line_utils::TerminalControlTracker::new(&text),
            text,
            live: false,
            started_at: None,
            duration: duration_ms.map(Duration::from_millis),
            ts: None,
        }
    }

    pub fn from_persist(ev: TurnEvent) -> Option<Self> {
        match ev {
            TurnEvent::Thinking {
                ts,
                text,
                duration_ms,
            } => {
                let mut cell = Self::from_text(text, duration_ms);
                cell.ts = ts;
                Some(cell)
            }
            _ => None,
        }
    }

    pub fn push_delta(&mut self, delta: &str) {
        debug_assert!(self.live, "push_delta on finalised ReasoningCell");
        let (chars, newlines, has_content) = reasoning_text_stats(delta);
        self.chars += chars;
        self.newlines += newlines;
        self.has_content |= has_content;
        self.text.push_str(delta);
        self.terminal_controls.push_delta(delta);
    }

    pub fn text(&self) -> &str {
        &self.text
    }

    fn duration_label(&self) -> Option<String> {
        let d = self
            .duration
            .or_else(|| self.started_at.map(|t| t.elapsed()))?;
        let secs = d.as_secs();
        if secs == 0 {
            Some("<1s".into())
        } else {
            Some(format!("{secs}s"))
        }
    }

    /// Whether the transcript projection has content hidden behind the
    /// compact representation at this width. Settled reasoning always hides
    /// its body; a live cell is expandable only after its bounded preview has
    /// actually omitted rows.
    pub(crate) fn has_transcript_details(&self, width: u16) -> bool {
        if !self.has_content {
            return false;
        }
        if !self.live {
            return true;
        }
        let (tail, truncated) = live_preview_source(self);
        truncated || wrapped_body_rows(tail, width).len() > LIVE_PREVIEW_MAX_ROWS
    }

    /// Render the transcript-specific projection. Expansion is deliberately
    /// UI-local: it changes neither the canonical event nor the prompt-facing
    /// conversation.
    pub(crate) fn transcript_lines(&self, width: u16, expanded: bool) -> Vec<Line<'static>> {
        self.display_lines_with_mode(width, expanded, true)
    }

    fn display_lines_with_mode(
        &self,
        width: u16,
        expanded: bool,
        transcript: bool,
    ) -> Vec<Line<'static>> {
        // Empty + still live -> nothing to show yet. The widget's
        // StatusIndicator handles the "thinking but no content" case.
        if self.text.is_empty() {
            return Vec::new();
        }

        let theme = crate::tui::theme::current();
        let stat = Style::default().fg(theme.dim);
        let dim = Style::default().fg(theme.dim).add_modifier(Modifier::DIM);
        let body = Style::default().fg(theme.dim);
        let line_count = self.newlines + usize::from(!self.text.ends_with('\n'));
        let token_count = approx_tokens(self.chars as u64);
        let line_label = if line_count == 1 {
            "1 line".to_string()
        } else {
            format!("{line_count} lines")
        };
        let tok_label = if token_count == 1 {
            "1 token".to_string()
        } else {
            format!("{token_count} tokens")
        };
        let stat_text = self
            .duration_label()
            .map(|d| format!(" · {d} · {line_label} · {tok_label}"))
            .unwrap_or_else(|| format!(" · {line_label} · {tok_label}"));
        // The live viewport already owns the two-column activity gutter.
        // Frozen cells use the shared outcome marker; transcript disclosure
        // arrows remain an interaction affordance, not a status signal.
        let marker = if transcript && self.has_transcript_details(width) {
            Span::styled(if expanded { "▼ " } else { "▶ " }, dim)
        } else if !self.live {
            crate::tui::style::status_marker(crate::tui::style::StatusKind::Success)
        } else {
            Span::raw("")
        };
        let thought_style = if self.live {
            crate::tui::style::status_style(crate::tui::style::StatusKind::Running)
        } else {
            Style::default().fg(theme.dim).bold()
        };
        let header_line = Line::from(vec![
            marker,
            Span::styled("Thought", thought_style),
            Span::styled(stat_text, stat),
        ]);
        let mut lines = vec![header_line];
        if expanded {
            for row in wrapped_body_rows(&self.text, width) {
                lines.push(Line::from(vec![Span::raw("  "), Span::styled(row, body)]));
            }
        } else if self.live {
            let (tail, truncated) = live_preview_source(self);
            let body_rows = wrapped_body_rows(tail, width);
            let total = body_rows.len();
            let visible = if truncated || total > LIVE_PREVIEW_MAX_ROWS {
                let tail = LIVE_PREVIEW_MAX_ROWS - 1;
                let hidden = total.saturating_sub(tail);
                lines.push(Line::from(vec![
                    Span::raw("  "),
                    Span::styled(
                        if truncated {
                            "… earlier lines".to_string()
                        } else {
                            format!("… {hidden} earlier lines")
                        },
                        dim,
                    ),
                ]));
                total.saturating_sub(tail)
            } else {
                0
            };
            for row in body_rows.into_iter().skip(visible) {
                lines.push(Line::from(vec![Span::raw("  "), Span::styled(row, body)]));
            }
        }

        lines
    }
}

/// Max body rows shown beneath the `💭 Thinking` header while the
/// cell is still streaming. Once the window fills up, new rows
/// replace the oldest (fake scrolling) so the viewport stays at a
/// fixed height — Cursor's reasoning-preview behaviour, rather
/// than unbounded growth that pushes the composer off-screen on
/// a 20-second think. On `finalize()` the whole body collapses
/// away and only the header remains.
const LIVE_PREVIEW_MAX_ROWS: usize = 4;

fn reasoning_text_stats(text: &str) -> (usize, usize, bool) {
    text.chars()
        .fold((0, 0, false), |(chars, lines, content), ch| {
            (
                chars + 1,
                lines + usize::from(ch == '\n'),
                content || !ch.is_whitespace(),
            )
        })
}

/// A bounded suffix keeps streaming redraw independent of accumulated text.
/// Full reasoning remains available for explicit expansion, search and export.
fn live_preview_source(cell: &ReasoningCell) -> (&str, bool) {
    const MAX_BYTES: usize = 8192;
    let (tail, truncated, _) = cell.terminal_controls.tail_window(&cell.text, 0, MAX_BYTES);
    (tail, truncated)
}

impl HistoryCell for ReasoningCell {
    fn model_item_id(&self) -> Option<&str> {
        self.model_item_id.as_deref()
    }
    fn display_lines(&self, width: u16) -> Vec<Line<'static>> {
        self.display_lines_with_mode(width, false, false)
    }

    fn as_any_ref(&self) -> &dyn Any {
        self
    }
    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }

    fn is_live(&self) -> bool {
        self.live
    }

    fn finalize(&mut self) {
        if self.live {
            self.live = false;
            if self.duration.is_none()
                && let Some(t) = self.started_at
            {
                self.duration = Some(t.elapsed());
            }
        }
    }

    fn to_persist(&self) -> Option<TurnEvent> {
        Some(TurnEvent::Thinking {
            ts: self.ts.clone(),
            text: self.text.clone(),
            duration_ms: self.duration.map(|d| d.as_millis() as u64),
        })
    }
}

fn wrapped_body_rows(text: &str, width: u16) -> Vec<String> {
    // Sanitize before wrapping so a control sequence can never be split into
    // printable fragments that later row-local cleanup fails to recognize.
    let text = crate::tui::render::line_utils::sanitize_terminal_text(text);
    let inner_w = (width as usize).saturating_sub(2).max(20);
    text.lines()
        .flat_map(|logical| soft_wrap(logical, inner_w))
        .collect()
}

/// Break a logical line into visual rows at `width` display cells.
/// Splits on whitespace when possible, hard-breaks very long words.
fn soft_wrap(input: &str, width: usize) -> Vec<String> {
    use unicode_width::UnicodeWidthChar;
    if width == 0 {
        return vec![input.to_string()];
    }
    let mut out = Vec::new();
    let mut current = String::new();
    let mut current_w = 0usize;
    for ch in input.chars() {
        let cw = ch.width().unwrap_or(0);
        if current_w + cw > width && !current.is_empty() {
            out.push(std::mem::take(&mut current));
            current_w = 0;
        }
        current.push(ch);
        current_w += cw;
    }
    if !current.is_empty() {
        out.push(current);
    }
    if out.is_empty() {
        out.push(String::new());
    }
    out
}

/// Approximate token count from characters: chars / 4, ceiling.
/// Mirrors [`crate::tui::status_indicator::approx_tokens`].
fn approx_tokens(chars: u64) -> u64 {
    chars.div_ceil(4)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tui::testing::render::{buffer_to_string, draw_widget};

    fn render(cell: &ReasoningCell, width: u16, height: u16) -> String {
        let lines = cell.display_lines(width);
        let p =
            ratatui::widgets::Paragraph::new(lines).wrap(ratatui::widgets::Wrap { trim: false });
        buffer_to_string(&draw_widget(p, width, height))
    }

    // ── Lifecycle ────────────────────────────────────────────────

    #[test]
    fn new_streaming_is_live_and_empty() {
        let c = ReasoningCell::new_streaming();
        assert!(c.is_live());
        assert_eq!(c.text(), "");
    }

    #[test]
    fn push_delta_appends_text() {
        let mut c = ReasoningCell::new_streaming();
        c.push_delta("user wants X, ");
        c.push_delta("so do Y");
        assert_eq!(c.text(), "user wants X, so do Y");
    }

    #[test]
    fn streaming_preview_does_not_leak_long_control_payloads() {
        for length in [400, 4096, 12_000, 20_000] {
            let mut cell = ReasoningCell::new_streaming();
            cell.push_delta("\x1b");
            cell.push_delta("]52;c;");
            cell.push_delta(&"X".repeat(length));
            cell.push_delta("\x07\nlatest");
            let rendered = render(&cell, 80, 8);
            assert!(!rendered.contains('X'), "length={length}: {rendered}");
            assert!(rendered.contains("latest"), "{rendered}");
            let transcript = cell
                .transcript_lines(80, false)
                .iter()
                .flat_map(|line| line.spans.iter())
                .map(|span| span.content.as_ref())
                .collect::<String>();
            assert!(!transcript.contains('X'), "length={length}: {transcript}");
            assert!(transcript.contains("latest"), "{transcript}");
        }
    }

    #[test]
    fn streaming_statistics_and_preview_preserve_full_unicode_text() {
        let mut cell = ReasoningCell::new_streaming();
        for chunk in ["first\r", "\n", "界😺\n", &"long ".repeat(3_000), "\nlast"] {
            cell.push_delta(chunk);
            assert_eq!(cell.chars, cell.text.chars().count());
            assert_eq!(
                cell.newlines + usize::from(!cell.text.ends_with('\n')),
                cell.text.lines().count()
            );
        }
        let preview = cell.transcript_lines(80, false);
        let preview = preview
            .iter()
            .flat_map(|line| &line.spans)
            .map(|span| span.content.as_ref())
            .collect::<String>();
        assert!(preview.contains("earlier lines"));
        assert!(preview.contains("last"));
        assert!(!preview.contains("first"));
        let expanded = cell.transcript_lines(80, true);
        let expanded = expanded
            .iter()
            .flat_map(|line| &line.spans)
            .map(|span| span.content.as_ref())
            .collect::<String>();
        assert!(expanded.contains("first"));
        assert!(expanded.contains("界😺"));
        assert!(expanded.contains("last"));
    }

    #[test]
    fn finalize_flips_live_and_snapshots_duration() {
        let mut c = ReasoningCell::new_streaming();
        c.push_delta("some thought");
        // Back-date the start so `elapsed()` has something to report.
        c.started_at = Some(Instant::now() - Duration::from_secs(2));
        c.finalize();
        assert!(!c.is_live());
        assert!(c.duration.is_some(), "duration captured");
    }

    // ── Render ───────────────────────────────────────────────────

    #[test]
    fn live_header_shows_thought_with_time_lines_tokens() {
        let mut c = ReasoningCell::new_streaming();
        c.push_delta("draft");
        let out = render(&c, 60, 3);
        assert!(out.contains("Thought"), "missing Thought header: {out}");
        assert!(out.contains("1 line"), "missing line count: {out}");
        assert!(out.contains("token"), "missing token count: {out}");
    }

    #[test]
    fn finalised_header_shows_thought_with_time_lines_tokens() {
        let mut c = ReasoningCell::new_streaming();
        c.push_delta("analysis");
        c.started_at = Some(Instant::now() - Duration::from_secs(3));
        c.finalize();
        let out = render(&c, 60, 3);
        assert!(out.contains("Thought"), "missing header: {out}");
        assert!(out.contains("3s"), "missing duration: {out}");
        assert!(out.contains("1 line"), "missing line count: {out}");
        assert!(out.contains("token"), "missing token count: {out}");
    }

    #[test]
    fn empty_cell_renders_nothing() {
        let c = ReasoningCell::new_streaming();
        let out = render(&c, 60, 2).trim().to_string();
        assert!(
            out.is_empty() || out.chars().all(char::is_whitespace),
            "empty cell should yield nothing: {out:?}"
        );
    }

    #[test]
    fn live_body_rows_are_indented_under_header() {
        // Live cells render their body so the user sees progress
        // during long thinks. Each body row is indented under the
        // header for visual alignment. Finalised cells collapse
        // and have no body rows at all — see `finalised_cell_hides_body`.
        let mut c = ReasoningCell::new_streaming();
        c.push_delta("first thought\nsecond thought");
        let out = render(&c, 60, 4);
        let body_rows: Vec<&str> = out
            .lines()
            .filter(|l| !l.contains("Thought") && !l.trim().is_empty())
            .collect();
        assert!(!body_rows.is_empty(), "live cell must render body: {out}");
        for row in &body_rows {
            assert!(row.starts_with("  "), "body row must indent: {row:?}");
            assert!(
                !row.starts_with("    "),
                "body row is over-indented: {row:?}"
            );
        }
    }

    #[test]
    fn live_header_has_no_inner_marker_and_frozen_header_has_terminal_marker() {
        let mut c = ReasoningCell::new_streaming();
        c.push_delta("analysis");
        let live = render(&c, 60, 3);
        let header = live.lines().next().unwrap_or_default();
        assert!(
            header.starts_with("Thought"),
            "live gutter owns the marker: {header:?}"
        );
        assert!(!header.contains("✓ Thought"));

        c.finalize();
        let frozen = render(&c, 60, 3);
        assert!(
            frozen
                .lines()
                .next()
                .unwrap_or_default()
                .starts_with("✓ Thought"),
            "frozen row needs its terminal marker: {frozen:?}"
        );
    }

    #[test]
    fn live_body_caps_at_preview_window_showing_tail_and_counter() {
        // Growing thinking must not push the composer off-screen.
        // Once more than `LIVE_PREVIEW_MAX_ROWS` rows have arrived
        // the first slot is reserved for a `⋯ +N more` counter and
        // the remaining slots show the most recent rows (tail).
        let mut c = ReasoningCell::new_streaming();
        let total_rows = LIVE_PREVIEW_MAX_ROWS + 5;
        let padding: Vec<String> = (1..=total_rows).map(|i| format!("row {i}")).collect();
        c.push_delta(&padding.join("\n"));

        let lines = c.display_lines(60);
        // Header + counter + (LIVE_PREVIEW_MAX_ROWS - 1) body rows.
        assert_eq!(
            lines.len(),
            1 + LIVE_PREVIEW_MAX_ROWS,
            "live body must clamp to header + {LIVE_PREVIEW_MAX_ROWS} slots"
        );

        let rendered: String = lines
            .iter()
            .flat_map(|l| l.spans.iter().map(|s| s.content.as_ref()))
            .collect::<Vec<_>>()
            .join(" ");
        let hidden = total_rows - (LIVE_PREVIEW_MAX_ROWS - 1);
        assert!(
            rendered.contains(&format!("… {hidden} earlier lines")),
            "overflow counter must show hidden-row count: {rendered}"
        );
        assert!(
            !rendered.contains("row 1 "),
            "oldest row must have scrolled off: {rendered}"
        );
        let last = format!("row {total_rows}");
        assert!(
            rendered.contains(&last),
            "most recent row must be visible: {rendered}"
        );
    }

    #[test]
    fn live_body_no_counter_when_under_window() {
        // Below the cap there's no overflow — no counter line, just
        // header + all rows.
        let mut c = ReasoningCell::new_streaming();
        c.push_delta("alpha\nbeta\ngamma");
        let rendered: String = c
            .display_lines(60)
            .iter()
            .flat_map(|l| l.spans.iter().map(|s| s.content.as_ref()))
            .collect::<Vec<_>>()
            .join(" ");
        assert!(
            !rendered.contains("⋯"),
            "no counter when rows fit in window: {rendered}"
        );
    }

    #[test]
    fn live_body_under_window_shows_every_row() {
        // With fewer body rows than the window, everything should
        // still be visible — the cap kicks in only after overflow.
        let mut c = ReasoningCell::new_streaming();
        c.push_delta("alpha\nbeta\ngamma");
        let out = render(&c, 60, 5);
        assert!(
            out.contains("alpha"),
            "early row must show under cap: {out}"
        );
        assert!(out.contains("beta"), "middle row must show: {out}");
        assert!(out.contains("gamma"), "latest row must show: {out}");
    }

    #[test]
    fn finalised_cell_hides_body_and_shows_line_and_token_count() {
        // Once thinking is done, scrollback shows only the compact
        // header `✓ Thought · Xs · N lines · N tokens` — not the 20-40 row
        // dim wall. The count cues the user that there's
        // substance behind the header without dumping it on-screen.
        // (The full text stays in the JSONL transcript for later.)
        let mut c = ReasoningCell::new_streaming();
        c.push_delta("line one\nline two\nline three");
        c.started_at = Some(Instant::now() - Duration::from_secs(3));
        c.finalize();
        let out = render(&c, 60, 4);
        assert!(out.contains("Thought"), "header missing: {out}");
        assert!(out.contains("3 lines"), "line count missing: {out}");
        assert!(out.contains("token"), "token count missing: {out}");
        assert!(
            !out.contains("line one"),
            "body must be hidden once finalised: {out}"
        );
        assert!(
            !out.contains("line two"),
            "body must be hidden once finalised: {out}"
        );
    }

    #[test]
    fn single_line_thought_uses_singular_label() {
        let mut c = ReasoningCell::new_streaming();
        c.push_delta("just one");
        c.started_at = Some(Instant::now() - Duration::from_secs(1));
        c.finalize();
        let out = render(&c, 60, 2);
        assert!(
            out.contains("1 line"),
            "singular form for single-line thought: {out}"
        );
    }

    // ── Persistence ──────────────────────────────────────────────

    #[test]
    fn persist_roundtrip_keeps_text_and_duration() {
        let c = ReasoningCell::from_text("some reasoning", Some(3120));
        let ev = c.to_persist().unwrap();
        let back = ReasoningCell::from_persist(ev).unwrap();
        assert_eq!(back.text(), "some reasoning");
        assert_eq!(back.duration, Some(Duration::from_millis(3120)));
        assert!(!back.is_live());
    }

    #[test]
    fn persist_without_duration_survives() {
        // Providers that send one big blob without a "start" event
        // won't have a duration; cell must persist with `None`.
        let c = ReasoningCell::from_text("single blob", None);
        let ev = c.to_persist().unwrap();
        match ev {
            TurnEvent::Thinking { duration_ms, .. } => {
                assert!(duration_ms.is_none());
            }
            _ => panic!("wrong variant"),
        }
    }

    #[test]
    fn from_persist_rejects_wrong_variant() {
        let wrong = TurnEvent::User {
            image_count: 0,
            ts: None,
            text: "x".into(),
        };
        assert!(ReasoningCell::from_persist(wrong).is_none());
    }

    // ── soft_wrap ────────────────────────────────────────────────

    #[test]
    fn soft_wrap_splits_at_width() {
        let rows = soft_wrap("a".repeat(25).as_str(), 10);
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0].chars().count(), 10);
        assert_eq!(rows[1].chars().count(), 10);
        assert_eq!(rows[2].chars().count(), 5);
    }

    #[test]
    fn soft_wrap_empty_input_produces_one_empty_row() {
        let rows = soft_wrap("", 10);
        assert_eq!(rows, vec![String::new()]);
    }

    // ── Snapshots ────────────────────────────────────────────────

    #[test]
    fn snapshot_finalised_reasoning_60() {
        let c = ReasoningCell::from_text("The user wants X.\nPlan: do Y, then Z.", Some(3000));
        crate::tui::testing::assert_tui_snapshot!("reasoning_finalised_60", render(&c, 60, 4));
    }
}
