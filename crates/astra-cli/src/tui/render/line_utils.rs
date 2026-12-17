use std::borrow::Cow;
use std::iter::Peekable;
use std::str::Chars;

use ratatui::{
    buffer::Buffer,
    layout::Rect,
    style::Style,
    text::{Line, Span},
    widgets::{Paragraph, Widget, Wrap},
};

const STRING_ESCAPE_LOOKBEHIND_CHARS: usize = 256;

fn is_unsafe_terminal_control(ch: char) -> bool {
    ch.is_control() && ch != '\n' && ch != '\t'
}

fn skip_csi(chars: &mut Peekable<Chars<'_>>) {
    for ch in chars.by_ref() {
        if ('@'..='~').contains(&ch) {
            break;
        }
    }
}

fn skip_string_escape(chars: &mut Peekable<Chars<'_>>, allow_bel: bool) -> Option<char> {
    while let Some(ch) = chars.next() {
        if allow_bel && ch == '\x07' {
            return None;
        }
        if ch == '\u{009c}' {
            return None;
        }
        if ch == '\x1b' && matches!(chars.peek(), Some('\\')) {
            chars.next();
            return None;
        }
        if ch == '\n' {
            return Some('\n');
        }
    }
    None
}

#[derive(Debug, Clone, Copy)]
enum TerminalControlState {
    Escape,
    Csi,
    String { allow_bel: bool, st_escape: bool },
}

#[derive(Debug, Clone, Copy)]
struct OpenTerminalControl {
    start: usize,
    state: TerminalControlState,
}

/// Incremental terminal-control parser state for growing model output.
/// Complete ranges are ordered and non-overlapping, so suffix lookup stays
/// logarithmic even when a long sequence is followed by later short ones.
#[derive(Debug, Clone, Default)]
pub(crate) struct TerminalControlTracker {
    processed: usize,
    open: Option<OpenTerminalControl>,
    complete: Vec<std::ops::Range<usize>>,
}

impl TerminalControlTracker {
    pub(crate) fn new(text: &str) -> Self {
        let mut tracker = Self::default();
        tracker.push_delta(text);
        tracker
    }

    pub(crate) fn push_delta(&mut self, delta: &str) {
        let base = self.processed;
        for (offset, ch) in delta.char_indices() {
            let start = base + offset;
            self.advance(ch, start, start + ch.len_utf8());
        }
        self.processed += delta.len();
    }

    /// Return a bounded UTF-8 suffix without starting inside a known control
    /// sequence. `source_offset` maps a subslice back to the tracked stream.
    /// The third result distinguishes a control-boundary start from raw clipping.
    pub(crate) fn tail_window<'a>(
        &self,
        source: &'a str,
        source_offset: usize,
        maximum_bytes: usize,
    ) -> (&'a str, bool, bool) {
        if source.len() <= maximum_bytes {
            return (source, false, false);
        }
        let mut start = source.len().saturating_sub(maximum_bytes);
        while !source.is_char_boundary(start) {
            start += 1;
        }
        let position = source_offset.saturating_add(start);
        let complete_index = self.complete.partition_point(|range| range.end <= position);
        let crossing = self
            .complete
            .get(complete_index)
            .filter(|range| range.start <= position)
            .cloned()
            .or_else(|| {
                self.open.and_then(|open| {
                    let range = open.start..self.processed;
                    range.contains(&position).then_some(range)
                })
            });
        let skipped_control = crossing.is_some();
        if let Some(range) = crossing {
            // Skip the hidden payload instead of scanning it again. The suffix
            // can be shorter than the byte budget; the preview notice already
            // explains that earlier content was omitted.
            start = range.end.saturating_sub(source_offset).min(source.len());
            while start < source.len() && !source.is_char_boundary(start) {
                start += 1;
            }
        }
        (&source[start..], true, skipped_control)
    }

    fn advance(&mut self, ch: char, start: usize, end: usize) {
        let Some(open) = self.open else {
            self.start_control(ch, start);
            return;
        };
        match open.state {
            TerminalControlState::Escape => match ch {
                '[' => self.set_open(open.start, TerminalControlState::Csi),
                ']' => self.set_open(
                    open.start,
                    TerminalControlState::String {
                        allow_bel: true,
                        st_escape: false,
                    },
                ),
                'P' | 'X' | '^' | '_' => self.set_open(
                    open.start,
                    TerminalControlState::String {
                        allow_bel: false,
                        st_escape: false,
                    },
                ),
                '@'..='_' => self.complete(open.start, end),
                _ => {
                    self.open = None;
                    self.start_control(ch, start);
                }
            },
            TerminalControlState::Csi => {
                if ('@'..='~').contains(&ch) {
                    self.complete(open.start, end);
                }
            }
            TerminalControlState::String {
                allow_bel,
                st_escape,
            } => {
                if (st_escape && ch == '\\') || (allow_bel && ch == '\x07') || ch == '\u{009c}' {
                    self.complete(open.start, end);
                } else if ch == '\n' {
                    // Newline is visible and ends our defensive string scan.
                    self.complete(open.start, start);
                } else {
                    self.set_open(
                        open.start,
                        TerminalControlState::String {
                            allow_bel,
                            st_escape: ch == '\x1b',
                        },
                    );
                }
            }
        }
    }

    fn start_control(&mut self, ch: char, start: usize) {
        let state = match ch {
            '\x1b' => TerminalControlState::Escape,
            '\u{009b}' => TerminalControlState::Csi,
            '\u{009d}' => TerminalControlState::String {
                allow_bel: true,
                st_escape: false,
            },
            '\u{0090}' | '\u{0098}' | '\u{009e}' | '\u{009f}' => TerminalControlState::String {
                allow_bel: false,
                st_escape: false,
            },
            _ => return,
        };
        self.set_open(start, state);
    }

    fn set_open(&mut self, start: usize, state: TerminalControlState) {
        self.open = Some(OpenTerminalControl { start, state });
    }

    fn complete(&mut self, start: usize, end: usize) {
        self.complete.push(start..end);
        self.open = None;
    }
}

pub(crate) fn sanitize_terminal_text(text: &str) -> Cow<'_, str> {
    let sanitized = sanitize_terminal_controls(text);
    if !crate::cli::terminal_hyperlinks::contains_link_marker(sanitized.as_ref()) {
        return sanitized;
    }
    Cow::Owned(
        crate::cli::terminal_hyperlinks::strip_untrusted_link_markers(sanitized.as_ref())
            .into_owned(),
    )
}

/// Sanitize only a bounded tail of an untrusted, potentially large stream.
/// The lookbehind covers ordinary string escapes plus an encoded link marker.
/// Once an escape introducer is included, its complete payload is consumed even
/// when it extends beyond this window or the visible tail.
pub(crate) fn sanitize_terminal_text_tail(text: &str, maximum_bytes: usize) -> (String, bool) {
    const LOOKBEHIND_BYTES: usize = STRING_ESCAPE_LOOKBEHIND_CHARS * 4 + 64;

    if maximum_bytes == 0 {
        return (String::new(), !text.is_empty());
    }
    if text.len() <= maximum_bytes {
        return (sanitize_terminal_text(text).into_owned(), false);
    }
    let mut scan_start = text
        .len()
        .saturating_sub(maximum_bytes.saturating_add(LOOKBEHIND_BYTES));
    while !text.is_char_boundary(scan_start) {
        scan_start += 1;
    }
    let sanitized = sanitize_terminal_text(&text[scan_start..]);
    let mut visible_start = sanitized.len().saturating_sub(maximum_bytes);
    while !sanitized.is_char_boundary(visible_start) {
        visible_start += 1;
    }
    (sanitized[visible_start..].to_string(), true)
}

fn sanitize_terminal_controls(text: &str) -> Cow<'_, str> {
    if !text.chars().any(|ch| {
        is_unsafe_terminal_control(ch)
            || matches!(
                ch,
                '\x1b'
                    | '\u{0090}'
                    | '\u{0098}'
                    | '\u{009b}'
                    | '\u{009c}'
                    | '\u{009d}'
                    | '\u{009e}'
                    | '\u{009f}'
            )
    }) {
        return Cow::Borrowed(text);
    }

    Cow::Owned(sanitize_terminal_text_inner(text))
}

fn sanitize_terminal_text_inner(text: &str) -> String {
    let mut sanitized = String::with_capacity(text.len());
    let mut chars = text.chars().peekable();
    while let Some(ch) = chars.next() {
        match ch {
            '\x1b' => match chars.peek() {
                Some('[') => {
                    chars.next();
                    skip_csi(&mut chars);
                }
                Some(']') => {
                    chars.next();
                    if let Some(ch) = skip_string_escape(&mut chars, true) {
                        sanitized.push(ch);
                    }
                }
                Some('P' | 'X' | '^' | '_') => {
                    chars.next();
                    if let Some(ch) = skip_string_escape(&mut chars, false) {
                        sanitized.push(ch);
                    }
                }
                Some(next) if ('@'..='_').contains(next) => {
                    chars.next();
                }
                _ => {}
            },
            '\u{009b}' => skip_csi(&mut chars),
            '\u{009d}' => {
                if let Some(ch) = skip_string_escape(&mut chars, true) {
                    sanitized.push(ch);
                }
            }
            '\u{0090}' | '\u{0098}' | '\u{009e}' | '\u{009f}' => {
                if let Some(ch) = skip_string_escape(&mut chars, false) {
                    sanitized.push(ch);
                }
            }
            '\u{009c}' => {}
            _ if !is_unsafe_terminal_control(ch) => sanitized.push(ch),
            _ => {}
        }
    }
    sanitized
}

pub(crate) fn sanitize_line_for_terminal(line: &Line<'_>) -> Line<'static> {
    let mut out = Line::from(
        line.spans
            .iter()
            .map(|span| {
                Span::styled(
                    sanitize_terminal_text(&span.content).into_owned(),
                    span.style,
                )
            })
            .collect::<Vec<_>>(),
    );
    out.style = line.style;
    out.alignment = line.alignment;
    out
}

pub(crate) fn sanitize_lines_for_terminal(lines: Vec<Line<'static>>) -> Vec<Line<'static>> {
    lines
        .into_iter()
        .map(|line| sanitize_line_for_terminal(&line))
        .collect()
}

/// Sanitize text before handing it to a ratatui [`Buffer`]. Buffer cells are
/// Unicode graphemes, not a byte stream: they discard the ESC bytes from an
/// OSC8 sequence but keep the printable payload (`]8;;…`), which would leak
/// terminal control syntax into the panel. Keep the visible label and remove
/// the control sequence entirely for in-frame rendering. Structured links are
/// represented by zero-width, process-local markers and are handled by the
/// custom terminal boundary; arbitrary text never becomes a hyperlink here.
pub(crate) fn sanitize_terminal_text_for_buffer(text: &str) -> Cow<'_, str> {
    let sanitized = sanitize_terminal_controls(text);
    if !crate::cli::terminal_hyperlinks::contains_link_marker(sanitized.as_ref()) {
        return sanitized;
    }
    Cow::Owned(
        crate::cli::terminal_hyperlinks::strip_untrusted_link_markers(sanitized.as_ref())
            .into_owned(),
    )
}

/// Sanitize a line that was produced by a structured UI cell. Raw terminal
/// controls are still removed, while the cell-owned link markers are retained
/// until the custom terminal boundary can turn them into OSC 8.
pub(crate) fn sanitize_terminal_text_for_buffer_with_links(text: &str) -> Cow<'_, str> {
    let sanitized = sanitize_terminal_controls(text);
    if !crate::cli::terminal_hyperlinks::contains_link_marker(sanitized.as_ref()) {
        return sanitized;
    }
    Cow::Owned(
        crate::cli::terminal_hyperlinks::strip_unregistered_link_markers(sanitized.as_ref())
            .into_owned(),
    )
}

pub(crate) fn sanitize_terminal_text_for_terminal_with_links(text: &str) -> Cow<'_, str> {
    let sanitized = sanitize_terminal_controls(text);
    if !crate::cli::terminal_hyperlinks::contains_link_marker(sanitized.as_ref()) {
        return sanitized;
    }
    Cow::Owned(
        crate::cli::terminal_hyperlinks::strip_unregistered_link_markers(sanitized.as_ref())
            .into_owned(),
    )
}

pub(crate) fn sanitize_line_for_terminal_with_links(line: &Line<'_>) -> Line<'static> {
    let mut out = Line::from(
        line.spans
            .iter()
            .map(|span| {
                Span::styled(
                    sanitize_terminal_text_for_terminal_with_links(&span.content).into_owned(),
                    span.style,
                )
            })
            .collect::<Vec<_>>(),
    );
    out.style = line.style;
    out.alignment = line.alignment;
    out
}

pub(crate) fn sanitize_line_for_buffer_with_links(line: &Line<'_>) -> Line<'static> {
    let mut out = Line::from(
        line.spans
            .iter()
            .map(|span| {
                Span::styled(
                    sanitize_terminal_text_for_buffer_with_links(&span.content).into_owned(),
                    span.style,
                )
            })
            .collect::<Vec<_>>(),
    );
    out.style = line.style;
    out.alignment = line.alignment;
    out
}

pub(crate) fn sanitize_lines_for_terminal_with_links(
    lines: Vec<Line<'static>>,
) -> Vec<Line<'static>> {
    lines
        .into_iter()
        .map(|line| sanitize_line_for_terminal_with_links(&line))
        .collect()
}

pub(crate) fn sanitize_lines_for_buffer_with_links(
    lines: Vec<Line<'static>>,
) -> Vec<Line<'static>> {
    lines
        .into_iter()
        .map(|line| sanitize_line_for_buffer_with_links(&line))
        .collect()
}

pub(crate) fn history_cell_lines_for_buffer(
    cell: &dyn crate::tui::history_cell::HistoryCell,
    width: u16,
) -> Vec<Line<'static>> {
    if let Some(system) = cell
        .as_any_ref()
        .downcast_ref::<crate::tui::history_cell::system::SystemCell>()
    {
        sanitize_lines_for_buffer_with_links(system.display_lines_with_links(width))
    } else if cell
        .as_any_ref()
        .is::<crate::tui::history_cell::assistant::AssistantCell>()
    {
        // Assistant Markdown registers its own links and retains their leases
        // in the cell's layout cache. Raw model markers still fail registration.
        sanitize_lines_for_buffer_with_links(cell.display_lines(width))
    } else {
        sanitize_lines_for_buffer(cell.display_lines(width))
    }
}

pub(crate) fn history_cell_rows_for_terminal(
    cell: &dyn crate::tui::history_cell::HistoryCell,
    width: u16,
) -> Vec<crate::tui::markdown_render::MarkdownRow> {
    let user = cell
        .as_any_ref()
        .downcast_ref::<crate::tui::history_cell::user::UserCell>();
    let lines = if let Some(system) = cell
        .as_any_ref()
        .downcast_ref::<crate::tui::history_cell::system::SystemCell>()
    {
        sanitize_lines_for_terminal_with_links(system.display_lines_with_links(width))
    } else if let Some(user) = user {
        user.terminal_lines(width)
    } else {
        sanitize_lines_for_terminal(cell.display_lines(width))
    };
    lines
        .into_iter()
        .map(|line| crate::tui::markdown_render::MarkdownRow::new(line, user.is_some()))
        .collect()
}

pub(crate) fn sanitize_line_for_buffer(line: &Line<'_>) -> Line<'static> {
    let mut out = Line::from(
        line.spans
            .iter()
            .map(|span| {
                Span::styled(
                    sanitize_terminal_text_for_buffer(&span.content).into_owned(),
                    span.style,
                )
            })
            .collect::<Vec<_>>(),
    );
    out.style = line.style;
    out.alignment = line.alignment;
    out
}

pub(crate) fn sanitize_lines_for_buffer(lines: Vec<Line<'static>>) -> Vec<Line<'static>> {
    lines
        .into_iter()
        .map(|line| sanitize_line_for_buffer(&line))
        .collect()
}

pub(crate) fn line_to_static(line: &Line<'_>) -> Line<'static> {
    sanitize_line_for_terminal(line)
}

pub(crate) fn push_owned_lines(src: &[Line<'_>], out: &mut Vec<Line<'static>>) {
    for line in src {
        out.push(line_to_static(line));
    }
}

/// A [`Paragraph`] that treats `Line.style.bg` as semantic ownership of the
/// complete physical row.
///
/// Ratatui applies a line style only to cells occupied by text. That is the
/// right default for ordinary prose, but not for user-message and diff
/// surfaces: their background denotes the whole row, including the terminal
/// tail after the final glyph. Painting the buffer first preserves that
/// contract without padding content to the viewport width, which would arm a
/// real terminal's auto-wrap state at the right edge.
pub(crate) struct FullRowParagraph<'a> {
    lines: Vec<Line<'a>>,
    wrap: Option<Wrap>,
}

impl<'a> FullRowParagraph<'a> {
    pub(crate) fn new(lines: Vec<Line<'a>>) -> Self {
        Self { lines, wrap: None }
    }

    pub(crate) fn wrap(mut self, wrap: Wrap) -> Self {
        self.wrap = Some(wrap);
        self
    }
}

impl Widget for FullRowParagraph<'_> {
    fn render(self, area: Rect, buf: &mut Buffer) {
        if area.width == 0 || area.height == 0 {
            return;
        }

        let mut y = area.y;
        for line in &self.lines {
            if y >= area.bottom() {
                break;
            }
            let physical_rows = self.wrap.map_or(1, |wrap| {
                Paragraph::new(line.clone())
                    .wrap(wrap)
                    .line_count(area.width)
                    .max(1) as u16
            });
            if let Some(background) = line.style.bg {
                let row_area = Rect::new(
                    area.x,
                    y,
                    area.width,
                    physical_rows.min(area.bottom().saturating_sub(y)),
                );
                buf.set_style(row_area, Style::default().bg(background));
            }
            y = y.saturating_add(physical_rows);
        }

        let mut paragraph = Paragraph::new(self.lines);
        if let Some(wrap) = self.wrap {
            paragraph = paragraph.wrap(wrap);
        }
        paragraph.render(area, buf);
    }
}

#[cfg(test)]
mod tests {
    use super::{
        FullRowParagraph, sanitize_line_for_terminal, sanitize_terminal_text,
        sanitize_terminal_text_for_buffer, sanitize_terminal_text_for_buffer_with_links,
        sanitize_terminal_text_for_terminal_with_links,
    };
    use crate::cli::terminal_hyperlinks::{mark_link_label, register_link, render_link_markers};
    use ratatui::buffer::Buffer;
    use ratatui::layout::Alignment;
    use ratatui::layout::Rect;
    use ratatui::style::{Color, Style};
    use ratatui::text::{Line, Span};
    use ratatui::widgets::{Widget, Wrap};

    #[test]
    fn sanitize_terminal_text_strips_control_sequences_but_keeps_newlines_and_tabs() {
        let text = "ok\x1b[31m\tstill\nfine\r\u{009b}1m\x1b]0;title\x07";
        assert_eq!(sanitize_terminal_text(text), "ok\tstill\nfine");
    }

    #[test]
    fn sanitize_line_for_terminal_preserves_style_and_alignment() {
        let mut line = Line::from(vec![
            Span::styled("safe\x1b[31m", Style::default().fg(Color::Green)),
            Span::raw("\tb\t"),
        ]);
        line.style = Style::default().bg(Color::Black);
        line.alignment = Some(Alignment::Center);

        let sanitized = sanitize_line_for_terminal(&line);
        assert_eq!(sanitized.spans.len(), 2);
        assert_eq!(sanitized.spans[0].content.as_ref(), "safe");
        assert_eq!(sanitized.spans[1].content.as_ref(), "\tb\t");
        assert_eq!(sanitized.spans[0].style, Style::default().fg(Color::Green));
        assert_eq!(sanitized.style, Style::default().bg(Color::Black));
        assert_eq!(sanitized.alignment, Some(Alignment::Center));
    }

    #[test]
    fn sanitize_terminal_text_removes_long_string_escape_payloads() {
        for length in [8, 400, 4096] {
            let payload = "p".repeat(length);
            for terminator in ["\x07", "\x1b\\"] {
                let text = format!("before\x1b]52;c;{payload}{terminator}after");
                assert_eq!(sanitize_terminal_text(&text), "beforeafter");
            }
        }
    }

    #[test]
    fn sanitize_terminal_text_discards_unterminated_string_escape_to_end() {
        let text = format!("prefix\x1b]0;{}tail", "x".repeat(300));
        assert_eq!(sanitize_terminal_text(&text), "prefix");
    }

    #[test]
    fn sanitize_terminal_text_preserves_newline_after_unterminated_string_escape() {
        let text = format!("prefix\x1b]0;{}\nvisible", "x".repeat(400));
        assert_eq!(sanitize_terminal_text(&text), "prefix\nvisible");
    }

    #[test]
    fn sanitize_terminal_text_strips_osc8_from_untrusted_text() {
        let text =
            "open \x1b]8;;file:///tmp/report%20with%20spaces.md\x1b\\Open report\x1b]8;;\x1b\\ now";
        assert_eq!(sanitize_terminal_text(text), "open Open report now");
    }

    #[test]
    fn sanitize_terminal_text_for_buffer_removes_osc8_control_syntax() {
        let text =
            "open \x1b]8;;file:///tmp/report%20with%20spaces.md\x1b\\Open report\x1b]8;;\x1b\\ now";
        assert_eq!(
            sanitize_terminal_text_for_buffer(text),
            "open Open report now"
        );
    }

    #[test]
    fn sanitize_terminal_text_strips_safe_looking_osc8_from_tool_text() {
        let text = "before \x1b]8;;https://example.com\x1b\\spoof\x1b]8;;\x1b\\ after";
        assert_eq!(sanitize_terminal_text(text), "before spoof after");
    }

    #[test]
    fn untrusted_sanitization_removes_a_registered_marker_before_rendering() {
        let lease = register_link("file:///tmp/report.md").expect("test link should fit registry");
        let text = mark_link_label(lease.token(), "Open report");
        let sanitized = sanitize_terminal_text(&text);
        assert_eq!(sanitized, "Open report");
        assert_eq!(render_link_markers(sanitized.as_ref()), "Open report");
    }

    #[test]
    fn trusted_sanitization_drops_markers_after_their_lease_expires() {
        let text = {
            let lease =
                register_link("file:///tmp/report.md").expect("test link should fit registry");
            mark_link_label(lease.token(), "Open report")
        };

        assert_eq!(
            sanitize_terminal_text_for_buffer_with_links(&text),
            "Open report"
        );
        assert_eq!(
            sanitize_terminal_text_for_terminal_with_links(&text),
            "Open report"
        );
    }

    #[test]
    fn assistant_markdown_link_survives_viewport_sanitization() {
        let _osc8 = crate::cli::terminal_hyperlinks::terminal_hyperlinks_for_test(true);
        let cell = crate::tui::history_cell::assistant::AssistantCell::from_markdown(
            "[Astra](https://example.com)",
        );
        let lines = super::history_cell_lines_for_buffer(&cell, 80);
        let linked = lines
            .iter()
            .flat_map(|line| line.spans.iter())
            .map(|span| render_link_markers(&span.content))
            .collect::<String>();
        assert!(
            linked.contains("\x1b]8;;https://example.com\x1b\\Astra\x1b]8;;\x1b\\"),
            "viewport sanitization must preserve the cell-owned link: {linked:?}"
        );
        let visible = lines
            .iter()
            .flat_map(|line| line.spans.iter())
            .map(|span| crate::cli::terminal_hyperlinks::strip_link_markers(&span.content))
            .collect::<String>();
        assert_eq!(visible, "  Astra  Astra");
        assert!(!visible.contains("https://example.com"));
    }

    #[test]
    fn bounded_terminal_text_tail_cleans_payloads_crossing_the_visible_start() {
        const LOOKBEHIND: usize = 256 * 4 + 64;

        let maximum = 8192;
        let lease = register_link("file:///tmp/thought.md").expect("test link should fit registry");
        let marked = mark_link_label(lease.token(), "Astra");
        for (payload, expected_visible) in
            [("\x1b]52;c;dGVzdA==\x07", ""), (marked.as_str(), "Astra")]
        {
            // The payload ends ten bytes after the visible 8192-byte cut. A
            // wrong implementation that clipped before sanitizing would start
            // inside its control/marker payload and leak printable bytes.
            let mut suffix = "界".repeat((maximum - 10) / 3);
            while suffix.len() < maximum - 10 {
                suffix.push('x');
            }
            let mut source = format!("{}{}", "x".repeat(1024 * 1024), "界".repeat(2048));
            let payload_start = source.len();
            source.push_str(payload);
            source.push_str(&suffix);
            let visible_start = source.len() - maximum;
            assert!(visible_start > payload_start);
            assert!(visible_start < payload_start + payload.len());
            let scan_start = source.len() - maximum - LOOKBEHIND;
            assert!(scan_start < payload_start);
            if expected_visible.is_empty() {
                assert!(!source.is_char_boundary(scan_start));
            }

            let (tail, truncated) = super::sanitize_terminal_text_tail(&source, maximum);
            assert!(truncated);
            assert!(tail.ends_with(&suffix));
            assert!(tail.len() <= maximum && maximum - tail.len() < 3);
            assert!(tail.contains(expected_visible));
            assert!(!tail.contains("]52;") && !tail.contains("dGVzdA=="));
            assert!(!tail.contains('\x1b'));
            assert!(!tail.contains('\u{034f}') && !tail.contains('\u{fe00}'));
            assert!(!tail.contains('\u{fffd}'));
        }
    }

    #[test]
    fn bounded_terminal_text_tail_removes_a_long_osc_crossing_the_visible_start() {
        const LOOKBEHIND: usize = 256 * 4 + 64;

        let maximum = 8192;
        let payload = format!("\x1b]52;c;{}\x07", "p".repeat(400));
        let suffix = "y".repeat(maximum - 10);
        let mut source = "x".repeat(1024 * 1024);
        let payload_start = source.len();
        source.push_str(&payload);
        source.push_str(&suffix);
        let visible_start = source.len() - maximum;
        assert!(visible_start > payload_start);
        assert!(visible_start < payload_start + payload.len());
        assert!(source.len() - maximum - LOOKBEHIND < payload_start);

        let (tail, truncated) = super::sanitize_terminal_text_tail(&source, maximum);
        assert!(truncated);
        assert!(tail.ends_with(&suffix));
        assert_eq!(tail.len(), maximum);
        assert!(!tail.contains('p'));
    }

    #[test]
    fn terminal_control_tracker_skips_a_long_sequence_split_across_deltas() {
        let source = format!("before\x1b]52;c;{}\x1b\\after", "X".repeat(20_000));
        let mut tracker = super::TerminalControlTracker::default();
        for chunk in source.as_bytes().chunks(7) {
            tracker.push_delta(std::str::from_utf8(chunk).expect("ASCII chunks"));
        }
        let (tail, truncated, skipped_control) = tracker.tail_window(&source, 0, 8192);
        assert!(skipped_control);
        assert!(truncated);
        assert_eq!(tail, "after");
        assert_eq!(sanitize_terminal_text(tail), "after");
    }

    #[test]
    fn full_row_paragraph_paints_wrapped_rows_without_leaking_into_the_next_line() {
        let area = Rect::new(0, 0, 8, 4);
        let mut buffer = Buffer::empty(area);
        let lines = vec![
            Line::from("123456789").style(Style::default().bg(Color::Red)),
            Line::from("next").style(Style::default().bg(Color::Blue)),
            Line::from("plain"),
        ];

        FullRowParagraph::new(lines)
            .wrap(Wrap { trim: false })
            .render(area, &mut buffer);

        assert!((0..8).all(|x| buffer[(x, 0)].bg == Color::Red));
        assert!((0..8).all(|x| buffer[(x, 1)].bg == Color::Red));
        assert!((0..8).all(|x| buffer[(x, 2)].bg == Color::Blue));
        assert!((0..8).all(|x| buffer[(x, 3)].bg == Color::Reset));
    }
}
