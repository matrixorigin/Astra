//! Assistant-reply history cell — the final model answer.
//!
//! Owns the **raw markdown source** for the whole reply. Growing
//! the reply during a stream is `push_delta`; finalising freezes
//! the source. `display_lines` caches the exact source+width Markdown
//! layout, invalidating it on mutation. Width changes still re-render
//! correctly without reparsing an unchanged reply on every frame.
//!
//! This supersedes the four-way split that the old TUI used
//! (`AssistantChatCell` + `StreamController` + `AgentMessageCell` +
//! thinking window). One source of truth, one render path. See
//! `docs/design/tui-refactor.md` §3.3.
//!
//! Settled reply bodies indent every rendered row with the same two-column
//! plain-space gutter the tool and summary cells use, and carry no glyph marker.
//! Fenced code keeps its source line boundaries and indentation after that
//! prefix; the native-scrollback rows themselves include the two gutter spaces.
//! Live cells still use the active-slot wrapper for structure.
//! An active response is kept visually distinct by the surrounding status line;
//! its content itself stays free of transient transport counters.
//!
//! ## Inline thinking handling
//!
//! Some providers bundle the model's chain-of-thought into the
//! main token stream as `<think>…</think>` or `<thinking>…</thinking>` rather than using the
//! separate thinking protocol (which would build a `ReasoningCell`
//! instead). This cell detects a leading `<think>` block in its
//! source and renders:
//!
//! - **Live, pre-`</think>`** — partial thinking content shown dim
//!   so the user knows the model isn't frozen. Session 881fc081
//!   demonstrated the failure mode without this: 60-second-long
//!   thinks would show as raw `<think>The user is asking…` text.
//! - **After `</think>`** — collapsed to a one-line
//!   `Thought · N lines · N tokens` dim header; the body markdown starts
//!   immediately under it.
//!
//! Thinking content stays in `source` and is persisted unchanged
//! so resume + future `/think toggle` can surface it.

use std::any::Any;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use pulldown_cmark::{Event, Parser};
use ratatui::style::{Modifier, Style};
use ratatui::text::{Line, Span};

use super::HistoryCell;
#[cfg(test)]
use crate::tui::markdown_render::render_markdown_text_with_width;
use crate::tui::markdown_render::{MarkdownRow, render_markdown_rows_with_width};
use crate::tui::turn_event::TurnEvent;

/// Rows of a bounded live reply, with its display-only heading kept separate.
/// Keeping rows instead of bare lines makes the preview own the structured-link
/// leases even after the source cell replaces its live Markdown cache.
#[derive(Debug, Clone)]
pub(crate) struct AssistantReplyPreview {
    heading: Option<Line<'static>>,
    pub(crate) body: Vec<MarkdownRow>,
}

impl AssistantReplyPreview {
    pub(crate) fn into_lines(self) -> Vec<Line<'static>> {
        let Self { heading, body } = self;
        let mut lines = Vec::with_capacity(body.len() + usize::from(heading.is_some()));
        if let Some(heading) = heading {
            lines.push(heading);
        }
        lines.extend(body.into_iter().map(|row| row.line));
        lines
    }
}

/// The expensive, width-sensitive part of an assistant reply. The renderer
/// receives one final draw at the same inner width used while streaming, so a
/// completed reply can reuse its last live layout instead of reparsing a long
/// markdown document on the input/event-loop path.
#[derive(Debug)]
struct MarkdownLayoutCache {
    revision: u64,
    width: usize,
    /// `source` is sometimes the reply body after a closed `<think>` block,
    /// not always `self.source`. A pointer + length distinguishes those views
    /// without retaining a second full copy merely for cache matching.
    source_ptr: usize,
    source_len: usize,
    rows: Vec<MarkdownRow>,
    // Only needed when the logical suffix contains overwide code.
    preview: Option<Vec<MarkdownRow>>,
}

/// Bounded live Markdown projection. It intentionally lags a burst by a
/// fraction of a second rather than ever falling back to raw Markdown, while
/// keeping per-frame work bounded for long answers.
#[derive(Debug)]
struct LiveMarkdownLayoutCache {
    revision: u64,
    width: usize,
    refreshed_at: Instant,
    /// Keep the omission fact with the frame it describes, even when token
    /// bursts advance the source past the byte limit before the next refresh.
    source_truncated: bool,
    rows: Vec<MarkdownRow>,
}

const THINK_TAGS: [(&str, &str); 2] = [("<think>", "</think>"), ("<thinking>", "</thinking>")];

/// Offsets into `source`, maintained as it grows. The cursor overlaps the
/// possible split closing tag so streaming never rescans an entire thought.
#[derive(Debug, Clone)]
enum ThinkEnvelope {
    Prefix {
        whitespace_end: usize,
    },
    Plain,
    Tagged {
        inner_start: usize,
        close_tag: &'static str,
        search_from: usize,
        close_start: Option<usize>,
    },
}

impl ThinkEnvelope {
    fn new(source: &str) -> Self {
        let mut envelope = Self::Prefix { whitespace_end: 0 };
        envelope.advance(source);
        envelope
    }

    fn advance(&mut self, source: &str) {
        if let Self::Prefix { whitespace_end } = self {
            let remaining = &source[*whitespace_end..];
            let trimmed = remaining.trim_start();
            *whitespace_end += remaining.len() - trimmed.len();
            if trimmed.is_empty() {
                return;
            }
            if let Some((open, close)) = THINK_TAGS
                .iter()
                .find(|(open, _)| trimmed.starts_with(open))
            {
                let inner_start = *whitespace_end + open.len();
                *self = Self::Tagged {
                    inner_start,
                    close_tag: close,
                    search_from: inner_start,
                    close_start: None,
                };
            } else if THINK_TAGS
                .iter()
                .all(|(open, _)| !open.starts_with(trimmed))
            {
                *self = Self::Plain;
            } else {
                return;
            }
        }
        if let Self::Tagged {
            inner_start,
            close_tag,
            search_from,
            close_start,
        } = self
            && close_start.is_none()
        {
            if let Some(relative) = source[*search_from..].find(*close_tag) {
                *close_start = Some(*search_from + relative);
            } else {
                let mut next = source
                    .len()
                    .saturating_sub(close_tag.len() - 1)
                    .max(*inner_start);
                while !source.is_char_boundary(next) {
                    next += 1;
                }
                *search_from = next;
            }
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct AssistantCell {
    pub(crate) model_item_id: Option<String>,
    /// Raw markdown. Growing during stream via `push_delta`.
    source: String,
    think_envelope: ThinkEnvelope,
    terminal_controls: crate::tui::render::line_utils::TerminalControlTracker,
    /// `true` while tokens can still arrive. Flipped to false by
    /// `finalize()`.
    live: bool,
    ts: Option<String>,
    /// Monotonic source revision. Cache matching by revision avoids an
    /// O(reply-size) string comparison on every redraw of a long reply.
    render_revision: u64,
    /// One exact source+width layout is enough for the active reply. Sharing
    /// it across view snapshots is safe because rendered lines are immutable;
    /// a source mutation invalidates it before the next draw.
    render_cache: Arc<Mutex<Option<MarkdownLayoutCache>>>,
    /// Latest bounded rich projection while a reply is streaming. Unlike the
    /// final layout cache it is deliberately retained across token deltas for
    /// a short refresh interval, preventing an O(n²) reparse without showing
    /// users raw Markdown between formatted frames.
    live_render_cache: Arc<Mutex<Option<LiveMarkdownLayoutCache>>>,
}

impl AssistantCell {
    pub fn new_streaming() -> Self {
        Self {
            model_item_id: None,
            source: String::new(),
            think_envelope: ThinkEnvelope::new(""),
            terminal_controls: crate::tui::render::line_utils::TerminalControlTracker::default(),
            live: true,
            ts: None,
            render_revision: 0,
            render_cache: Arc::new(Mutex::new(None)),
            live_render_cache: Arc::new(Mutex::new(None)),
        }
    }

    /// Construct from a complete markdown blob — e.g. replay on
    /// resume, or a non-streaming model reply. Not live.
    pub fn from_markdown(markdown: impl Into<String>) -> Self {
        let source = markdown.into();
        Self {
            model_item_id: None,
            think_envelope: ThinkEnvelope::new(&source),
            terminal_controls: crate::tui::render::line_utils::TerminalControlTracker::new(&source),
            source,
            live: false,
            ts: None,
            render_revision: 0,
            render_cache: Arc::new(Mutex::new(None)),
            live_render_cache: Arc::new(Mutex::new(None)),
        }
    }

    /// Resume constructor.
    pub fn from_persist(ev: TurnEvent) -> Option<Self> {
        match ev {
            TurnEvent::Assistant { ts, markdown } => Some(Self {
                model_item_id: None,
                think_envelope: ThinkEnvelope::new(&markdown),
                terminal_controls: crate::tui::render::line_utils::TerminalControlTracker::new(
                    &markdown,
                ),
                source: markdown,
                live: false,
                ts,
                render_revision: 0,
                render_cache: Arc::new(Mutex::new(None)),
                live_render_cache: Arc::new(Mutex::new(None)),
            }),
            _ => None,
        }
    }

    pub(crate) fn with_timestamp(mut self, timestamp: String) -> Self {
        self.ts = Some(timestamp);
        self
    }

    pub(crate) fn with_model_item(
        mut self,
        id: Option<&str>,
        fallback: impl FnOnce() -> String,
    ) -> Self {
        self.model_item_id = id.map(str::to_owned);
        self.with_timestamp(crate::tui::style::assistant_timestamp(id, fallback))
    }

    /// Append streamed content. Deliberately takes `&str` (not
    /// char-by-char) so callers can buffer per-token or per-SSE
    /// event; the render pipeline wraps internally.
    pub fn push_delta(&mut self, delta: &str) {
        debug_assert!(self.live, "push_delta on finalised AssistantCell");
        self.source.push_str(delta);
        self.terminal_controls.push_delta(delta);
        self.think_envelope.advance(&self.source);
        self.render_revision = self.render_revision.wrapping_add(1);
        *astra_core::sync_poison::recover_mutex_lock(&self.render_cache) = None;
    }

    pub(crate) fn reconcile_text(&mut self, text: &str) {
        if text != self.source {
            self.source.clear();
            self.think_envelope = ThinkEnvelope::new("");
            self.terminal_controls =
                crate::tui::render::line_utils::TerminalControlTracker::default();
            self.push_delta(text);
            self.refresh_live_viewport();
        }
    }

    pub fn source(&self) -> &str {
        &self.source
    }

    fn terminal_tail_window<'a>(
        &self,
        text: &'a str,
        maximum_bytes: usize,
    ) -> (&'a str, bool, bool) {
        let offset = (text.as_ptr() as usize)
            .checked_sub(self.source.as_ptr() as usize)
            .filter(|offset| offset.saturating_add(text.len()) <= self.source.len())
            .expect("live preview text must be a subslice of the assistant source");
        self.terminal_controls
            .tail_window(text, offset, maximum_bytes)
    }

    /// While streaming, an inline thought can still be missing its closing
    /// tag. Keep literal examples inside Markdown code and escaped prose.
    pub(crate) fn clipboard_body(&self) -> String {
        let body = self.split_think().2;
        if !body.contains('<') {
            return body.to_owned();
        }
        let mut output = String::new();
        let mut start = 0;
        for (event, range) in Parser::new(body).into_offset_iter() {
            // Markdown emits a bare '<' for names containing underscores,
            // e.g. inner_monologue. Code and escaped spans stay intact.
            let delimiter = matches!(event, Event::Html(_) | Event::InlineHtml(_))
                || matches!(event, Event::Text(ref text) if text.as_ref() == "<");
            if range.start < start || !delimiter {
                continue;
            }
            let remaining = &body[range.start..];
            if let Some(tag) = crate::cli::stream::streaming_md::suppressed_tag_at_start(remaining)
            {
                let close = format!("</{tag}>");
                output.push_str(&body[start..range.start]);
                let Some(end) = remaining.find(&close) else {
                    return output;
                };
                start = range.start + end + close.len();
            }
        }
        output.push_str(&body[start..]);
        output
    }

    pub(crate) fn refresh_live_viewport(&self) {
        *astra_core::sync_poison::recover_mutex_lock(&self.live_render_cache) = None;
    }

    /// Plain, complete transcript details, without exposing thinking tags as
    /// assistant prose. The ordinary live preview remains compact.
    pub(crate) fn transcript_detail_text(&self) -> std::borrow::Cow<'_, str> {
        let (thought, closed, body) = self.split_think();
        let Some(thought) = thought else {
            return std::borrow::Cow::Borrowed(&self.source);
        };
        let mut text = String::from("Thought\n");
        text.push_str(thought);
        if closed && !body.is_empty() {
            if !thought.ends_with('\n') && !body.starts_with('\n') {
                text.push('\n');
            }
            text.push_str(body);
        }
        std::borrow::Cow::Owned(text)
    }

    /// Split the raw source into optional thinking content and
    /// the reply body. Returns `(think_inner, think_closed, body)`:
    ///
    /// - `think_inner`: the aggregated thinking content (may come
    ///   from an explicit `<think>` tag OR from prose that precedes
    ///   a bare terminal `</think>` — see below). `None` iff the
    ///   source has no thinking markers we recognise.
    /// - `think_closed`: `true` once `</think>` has arrived.
    /// - `body`: visible text outside the thinking block.
    ///
    /// The tricky case: MiniMax / DeepSeek / GLM strip the opening
    /// `<think>` before the edge sees it (the server routes the
    /// reasoning content via the separate thinking channel), but
    /// the prose body still carries a bare `</think>` to close the
    /// window. Cases handled:
    ///
    /// 1. A leading `<think>` or `<thinking>` block leaves the reply
    ///    body after its closing tag.
    /// 2. A trailing thinking block leaves the reply body before its
    ///    opening tag. A bare trailing close denotes leaked thinking.
    ///    Escaped markup and code keep their ordinary Markdown rendering.
    /// 3. Source has `<think>` without a matching close: streaming
    ///    think.
    /// 4. Source has `</think>` but doesn't end with it: treated as
    ///    plain prose (the tag is a reference, not a terminator).
    /// 5. No tags: plain prose.
    ///
    /// Real-world MiniMax emits thinking-only cells that either
    /// contain just `</think>` or end with `</think>` — the body
    /// always lands in a later cell. So "ends with close" captures
    /// every legitimate leaked-thinking pattern without mangling
    /// prose that mentions the tag.
    fn split_think(&self) -> (Option<&str>, bool, &str) {
        let source = self.source.as_str();
        if let ThinkEnvelope::Tagged {
            inner_start,
            close_tag,
            close_start,
            ..
        } = self.think_envelope
        {
            return match close_start {
                Some(end) => (
                    Some(&source[inner_start..end]),
                    true,
                    &source[end + close_tag.len()..],
                ),
                None => (Some(&source[inner_start..]), false, ""),
            };
        }

        let trimmed_end = source.trim_end();
        if let Some((open_tag, before_close)) = THINK_TAGS
            .into_iter()
            .find_map(|(open, close)| trimmed_end.strip_suffix(close).map(|before| (open, before)))
        {
            let paired = before_close.rsplit_once(open_tag);
            // Markdown already distinguishes real tags from escaped text and
            // code. Only actual delimiters count toward the collapsed block.
            let mut tags =
                Parser::new(trimmed_end)
                    .into_offset_iter()
                    .filter_map(|(event, range)| {
                        matches!(event, Event::Html(_) | Event::InlineHtml(_))
                            .then_some(range.start)
                    });
            if paired.is_none_or(|(body, _)| tags.by_ref().any(|offset| offset == body.len()))
                && tags.any(|offset| offset == before_close.len())
            {
                let (body, thought) = paired.unwrap_or(("", before_close.trim()));
                return (Some(thought), true, body);
            }
        }

        // Cases 4 & 5: `</think>` mid-body is prose, NOT metadata.
        // Don't collapse — the reply includes prose references to
        // the tag (e.g. a code review discussing this function).
        (None, false, source)
    }

    fn layout_matches(
        cache: &MarkdownLayoutCache,
        source: &str,
        width: usize,
        revision: u64,
    ) -> bool {
        cache.width == width
            && cache.revision == revision
            && cache.source_ptr == source.as_ptr() as usize
            && cache.source_len == source.len()
    }

    pub(crate) const PREVIEW_ROWS: usize = 48;

    // Build the physical code suffix once alongside the full scrollback layout.
    // One extra row records omission without retaining the discarded prefix.
    fn prepared_code_tail(rows: &[MarkdownRow], width: usize) -> Option<Vec<MarkdownRow>> {
        let limit = Self::PREVIEW_ROWS + 1;
        let suffix = &rows[rows.len().saturating_sub(limit)..];
        if !suffix
            .iter()
            .any(|r| r.verbatim && r.line.width() + 2 > width)
        {
            return None;
        }
        let mut tail = Vec::new();
        for row in suffix.iter().rev() {
            if row.verbatim && row.line.width() + 2 > width {
                let mut line =
                    crate::tui::render::line_utils::sanitize_line_for_buffer_with_links(&row.line);
                line.spans.insert(0, Span::raw("  "));
                let wrapped =
                    crate::tui::wrapping::wrap_code_tail(&line, width, limit - tail.len());
                tail.extend(
                    wrapped
                        .into_iter()
                        .rev()
                        .map(|line| MarkdownRow::new(line, true)),
                );
            } else {
                tail.push(prefix_settled_row(row.clone()));
            }
            if tail.len() == limit {
                break;
            }
        }
        tail.reverse();
        Some(tail)
    }

    /// Prepare the full semantic Markdown layout exactly once. This is called
    /// by the background scrollback worker for completed replies; live display
    /// deliberately uses a bounded plain-text tail instead.
    fn ensure_markdown_layout(&self, source: &str, width: usize) {
        let mut cache = astra_core::sync_poison::recover_mutex_lock(&self.render_cache);
        if cache
            .as_ref()
            .is_some_and(|cache| Self::layout_matches(cache, source, width, self.render_revision))
        {
            return;
        }

        let rows = render_markdown_rows_with_width(source, Some(width));
        let preview = Self::prepared_code_tail(&rows, width + 2);
        *cache = Some(MarkdownLayoutCache {
            preview,
            revision: self.render_revision,
            width,
            source_ptr: source.as_ptr() as usize,
            source_len: source.len(),
            rows,
        });
    }

    fn markdown_layout_window(
        &self,
        source: &str,
        width: usize,
        start: usize,
        maximum: usize,
    ) -> (Vec<MarkdownRow>, usize) {
        self.ensure_markdown_layout(source, width);
        let cache = astra_core::sync_poison::recover_mutex_lock(&self.render_cache);
        let cache = cache
            .as_ref()
            .expect("markdown layout is installed before it is read");
        debug_assert!(Self::layout_matches(
            cache,
            source,
            width,
            self.render_revision
        ));
        let total = cache.rows.len();
        let start = start.min(total);
        let end = start.saturating_add(maximum).min(total);
        (cache.rows[start..end].to_vec(), total)
    }

    fn markdown_layout(&self, source: &str, width: usize) -> Vec<MarkdownRow> {
        self.markdown_layout_window(source, width, 0, usize::MAX).0
    }

    fn scrollback_body_rows(
        &self,
        source: &str,
        width: u16,
        start: usize,
        maximum: usize,
    ) -> (Vec<MarkdownRow>, usize) {
        if source.is_empty() {
            return (Vec::new(), 0);
        }
        let inner_width = (width as usize).saturating_sub(2).max(20);
        let (rendered, total) = self.markdown_layout_window(source, inner_width, start, maximum);
        let lines = rendered.into_iter().map(prefix_settled_row).collect();
        (lines, total)
    }

    fn scrollback_body_source(&self) -> &str {
        let (think_inner, think_closed, body) = self.split_think();
        if think_inner.is_some() && think_closed {
            body.trim_start_matches('\n')
        } else {
            self.source.as_str()
        }
    }

    /// Whether final scrollback can read its full Markdown layout without work
    /// on the caller's thread.
    pub(crate) fn has_scrollback_layout(&self, width: u16) -> bool {
        let source = self.scrollback_body_source();
        if source.is_empty() {
            return true;
        }
        let inner_width = (width as usize).saturating_sub(2).max(20);
        self.render_cache.try_lock().is_ok_and(|cache| {
            cache.as_ref().is_some_and(|cache| {
                Self::layout_matches(cache, source, inner_width, self.render_revision)
            })
        })
    }

    /// Perform the expensive final Markdown layout. `TerminalGuard` invokes
    /// this from `spawn_blocking` after the cell has finalized, never from the
    /// keyboard/render event loop.
    pub(crate) fn prepare_scrollback_layout(&self, width: u16) {
        let source = self.scrollback_body_source();
        if source.is_empty() {
            return;
        }
        let inner_width = (width as usize).saturating_sub(2).max(20);
        self.ensure_markdown_layout(source, inner_width);
    }

    /// Cheap live projection for the finite terminal viewport. Rendering a
    /// growing Markdown document from byte zero on every token made long
    /// replies O(n²) on the UI thread. While a reply is mutable we instead
    /// show its newest visible text window; the canonical final Markdown is
    /// prepared asynchronously after `finalize()`.
    pub(crate) fn live_viewport_lines(&self, width: u16, maximum: usize) -> Vec<Line<'static>> {
        self.live_viewport_rows(width, maximum)
            .into_iter()
            .map(|row| row.line)
            .collect()
    }

    fn live_viewport_rows(&self, width: u16, maximum: usize) -> Vec<MarkdownRow> {
        debug_assert!(self.live, "only mutable replies use the live projection");
        if maximum == 0 {
            return Vec::new();
        }

        let (think_inner, think_closed, body) = self.split_think();
        if let Some(think) = think_inner
            && !think_closed
        {
            return render_live_thinking(self, think, width)
                .into_iter()
                .map(MarkdownRow::from)
                .rev()
                .take(maximum)
                .collect::<Vec<_>>()
                .into_iter()
                .rev()
                .collect();
        }

        let mut out = if let Some(think) = think_inner {
            if think.len() <= MAX_LIVE_THINK_BYTES {
                thought_header_lines(
                    think.trim().lines().count().max(1),
                    approx_tokens(think.chars().count() as u64),
                )
                .into_iter()
                .map(MarkdownRow::from)
                .collect()
            } else {
                let theme = crate::tui::theme::current();
                vec![MarkdownRow::from(Line::from(vec![
                    Span::styled("● ", Style::default().fg(theme.dim)),
                    thought_gradient("Thought", theme),
                ]))]
            }
        } else {
            Vec::new()
        };
        let body_budget = maximum.saturating_sub(out.len()).max(1);
        let source = if think_inner.is_some() && think_closed {
            body.trim_start_matches('\n')
        } else {
            self.source.as_str()
        };
        out.extend(self.live_markdown_tail_rows(source, width as usize, body_budget));
        if out.len() > maximum {
            out.drain(..out.len() - maximum);
        }
        out
    }

    fn reply_preview(
        &self,
        width: u16,
        maximum: usize,
        timestamp: Option<&str>,
    ) -> AssistantReplyPreview {
        let body = self.live_viewport_rows(width, maximum);
        let heading = body
            .iter()
            .any(|row| !row.line.spans.is_empty())
            .then(|| Self::speaker_line(width, timestamp));
        AssistantReplyPreview { heading, body }
    }

    pub(crate) fn live_reply_lines(&self, width: u16, maximum: usize) -> Vec<Line<'static>> {
        self.reply_preview(width, maximum, self.ts.as_deref())
            .into_lines()
    }

    pub(crate) fn live_transcript_preview(&self, width: u16) -> AssistantReplyPreview {
        self.reply_preview(width.saturating_sub(2), 47, self.ts.as_deref())
    }

    /// Render a bounded rich Markdown suffix for a mutable reply. The cache
    /// refreshes at most once per short interval during token bursts, so the
    /// live view never exposes raw Markdown and never reparses an unbounded
    /// growing document on every frame.
    fn live_markdown_tail_rows(
        &self,
        source: &str,
        width: usize,
        maximum: usize,
    ) -> Vec<MarkdownRow> {
        const MAX_LIVE_SOURCE_BYTES: usize = 16 * 1024;
        const LIVE_MARKDOWN_REFRESH: std::time::Duration = std::time::Duration::from_millis(80);

        if source.is_empty() || maximum == 0 {
            return Vec::new();
        }
        let (tail, truncated, skipped_control) =
            self.terminal_tail_window(source, MAX_LIVE_SOURCE_BYTES);
        // A raw tail can begin in the middle of a line. Discard that fragment so
        // partial Markdown syntax cannot corrupt the visible projection. When
        // the tracker skipped a complete control sequence, however, the suffix
        // is already the first valid visible text and must not lose another line.
        let markdown_tail = if truncated && !skipped_control {
            tail.split_once('\n').map(|(_, rest)| rest).unwrap_or(tail)
        } else {
            tail
        };
        let notice_width = width;
        let width = width.max(20);
        let now = Instant::now();
        let mut cache = astra_core::sync_poison::recover_mutex_lock(&self.live_render_cache);
        // Reuse the formatted frame while tokens stream in. Only copy rows
        // that actually fit in the live viewport.
        if !cache.as_ref().is_some_and(|layout| {
            layout.width == width
                && (layout.revision == self.render_revision
                    || now.duration_since(layout.refreshed_at) < LIVE_MARKDOWN_REFRESH)
        }) {
            let rows = crate::tui::markdown_render::render_live_markdown_rows(markdown_tail, width);
            *cache = Some(LiveMarkdownLayoutCache {
                revision: self.render_revision,
                width,
                refreshed_at: now,
                source_truncated: truncated,
                rows,
            });
        }
        let layout = cache.as_ref().expect("live layout populated above");
        let rows = &layout.rows;
        let omitted = layout.source_truncated || rows.len() > maximum;
        // The notice consumes a row from the same budget. Prefixing an
        // already-full body row could wrap and hide the newest output.
        let body_budget = maximum.saturating_sub(usize::from(omitted));
        let visible_start = rows.len().saturating_sub(body_budget);
        let mut out = Vec::new();
        if omitted {
            use unicode_width::UnicodeWidthStr;

            let notice = if self.live {
                [
                    // A mutable preview must not read like a completed transcript.
                    "… live preview · earlier text hidden",
                    "… live preview · earlier hidden",
                    "… live · text hidden",
                    "… live preview",
                    "…",
                ]
            } else {
                [
                    "… earlier text hidden",
                    "… earlier hidden",
                    "… text hidden",
                    "… earlier",
                    "…",
                ]
            }
            .into_iter()
            .find(|notice| notice.width() <= notice_width)
            .unwrap_or("");
            out.push(MarkdownRow::from(Line::from(Span::styled(
                notice,
                Style::default().fg(crate::tui::theme::current().dim),
            ))));
        }
        out.extend(rows[visible_start..].iter().cloned());
        if out.is_empty() {
            out.push(MarkdownRow::from(Line::default()));
        }
        out
    }

    /// Bounded settled-history preview for the compact alternate viewport.
    /// A prepared scrollback layout is read in place and only its tail is
    /// copied. Otherwise use the independent bounded live-layout cache rather
    /// than preparing or replacing the full scrollback layout on the UI thread.
    /// Returns the visible lines and whether prepared rows were omitted.
    pub(crate) fn compact_history_rows(
        &self,
        width: u16,
        maximum: usize,
    ) -> (Vec<MarkdownRow>, bool) {
        debug_assert!(!self.live, "settled history previews are immutable");
        if maximum == 0 {
            return (Vec::new(), false);
        }

        let (think_inner, think_closed, body) = self.split_think();
        let body_source = if think_inner.is_some() && think_closed {
            body.trim_start_matches('\n')
        } else {
            self.source.as_str()
        };
        let mut lines = match (think_inner, think_closed) {
            (Some(think), true) => thought_header_lines(
                think.trim().lines().count().max(1),
                approx_tokens(think.chars().count() as u64),
            ),
            _ => Vec::new(),
        };
        if !body_source.trim().is_empty() {
            lines.push(self.settled_speaker_line(width));
        }
        // Probe and copy under the same nonblocking guard. The layout worker
        // can be rendering a different width while a resize is in progress.
        let inner_width = usize::from(width).saturating_sub(2).max(20);
        if let Ok(cache) = self.render_cache.try_lock()
            && let Some(layout) = cache.as_ref().filter(|layout| {
                Self::layout_matches(layout, body_source, inner_width, self.render_revision)
            })
        {
            let body = layout.preview.as_deref().unwrap_or(&layout.rows);
            let total = lines.len() + body.len();
            let start = total.saturating_sub(maximum);
            let body_start = start.saturating_sub(lines.len());
            let mut rows: Vec<_> = lines
                .into_iter()
                .skip(start)
                .map(MarkdownRow::from)
                .collect();
            if layout.preview.is_some() {
                rows.extend_from_slice(&body[body_start..]);
            } else {
                rows.extend(body[body_start..].iter().cloned().map(prefix_settled_row));
            }
            return (rows, total > maximum);
        }

        // A cold or busy full layout must not stall input.
        let mut lines: Vec<_> = lines.into_iter().map(MarkdownRow::from).collect();
        let remaining = maximum.saturating_sub(lines.len());
        let rows = self.live_markdown_tail_rows(
            body_source,
            usize::from(width.saturating_sub(2)),
            remaining,
        );
        lines.extend(rows.into_iter().map(prefix_settled_row));
        lines.truncate(maximum);
        // The lightweight renderer already includes its own omission notice.
        (lines, false)
    }

    /// Materialize only a bounded portion of a final reply for native
    /// scrollback. Long final messages are inserted over several frames so
    /// the event loop can continue accepting composer input between chunks.
    pub(crate) fn scrollback_rows_chunk(
        &self,
        width: u16,
        start: usize,
        maximum: usize,
    ) -> (Vec<MarkdownRow>, usize, bool) {
        debug_assert!(!self.live, "live assistant cells stay in the viewport");
        if maximum == 0 {
            return (Vec::new(), start, false);
        }

        let (think_inner, think_closed, body) = self.split_think();
        let mut headers = match (think_inner, think_closed) {
            (Some(think), true) => thought_header_lines(
                think.trim().lines().count().max(1),
                approx_tokens(think.chars().count() as u64),
            ),
            _ => Vec::new(),
        };
        let body_source = if think_inner.is_some() && think_closed {
            body.trim_start_matches('\n')
        } else {
            self.source.as_str()
        };
        if !body_source.trim().is_empty() {
            headers.push(self.settled_speaker_line(width));
        }

        let mut lines = headers
            .iter()
            .skip(start)
            .take(maximum)
            .cloned()
            .map(MarkdownRow::from)
            .collect::<Vec<_>>();
        let body_start = start.saturating_sub(headers.len());
        let remaining = maximum.saturating_sub(lines.len());
        let (body_lines, body_total) =
            self.scrollback_body_rows(body_source, width, body_start, remaining);
        lines.extend(body_lines);
        let next = start.saturating_add(lines.len());
        let total = headers.len().saturating_add(body_total);
        (lines, next, next >= total)
    }

    fn render_body_with_gutter(&self, source: &str, width: u16, live: bool) -> Vec<Line<'static>> {
        if source.trim().is_empty() {
            return Vec::new();
        }
        // Settled cells prepend a 2-col prefix to every line, so wrap text
        // at `width - 2` to avoid terminal hard-wrap overflow. Live cells
        // already receive `width - 2` from `active_viewport` (the
        // `LiveFramedCell` wrapper paints its own gutter column). This means
        // the final scrollback render uses the same markdown width as the
        // last active draw and can reuse the cached layout.
        let prepend_gutter = !live;
        let inner_w = if prepend_gutter {
            (width as usize).saturating_sub(2).max(20)
        } else {
            (width as usize).max(20)
        };
        let rendered = self.markdown_layout(source, inner_w);

        if rendered.is_empty() {
            return Vec::new();
        }

        if !prepend_gutter {
            return rendered.into_iter().map(|row| row.line).collect();
        }
        std::iter::once(self.settled_speaker_line(width))
            .chain(rendered.into_iter().map(|row| prefix_settled_row(row).line))
            .collect()
    }

    fn settled_speaker_line(&self, width: u16) -> Line<'static> {
        prefix_settled_row(Self::speaker_line(width.saturating_sub(2), self.ts.as_deref()).into())
            .line
    }

    fn speaker_line(width: u16, timestamp: Option<&str>) -> Line<'static> {
        let mut heading = Line::styled(
            "Astra",
            Style::default().fg(crate::tui::theme::current().fg).bold(),
        );
        crate::tui::style::append_local_time(&mut heading, timestamp, width);
        heading
    }
}

/// Add the plain two-column gutter to every settled row, including fenced code.
/// Keep `verbatim` attached so code rows retain their source line boundaries.
fn prefix_settled_row(mut row: MarkdownRow) -> MarkdownRow {
    row.line.spans.insert(0, Span::raw("  "));
    row
}

impl HistoryCell for AssistantCell {
    fn model_item_id(&self) -> Option<&str> {
        self.model_item_id.as_deref()
    }
    fn display_lines(&self, width: u16) -> Vec<Line<'static>> {
        let (think_inner, think_closed, body) = self.split_think();

        // Branch 1: no <think> block. Original render path.
        let Some(think) = think_inner else {
            return self.render_body_with_gutter(&self.source, width, self.live);
        };

        // Branch 2: <think> still open (streaming). Show a dim
        // thinking header + the partial think content so the user
        // sees progress instead of a frozen screen. No body yet.
        if !think_closed {
            return render_live_thinking(self, think, width);
        }

        // Branch 3: <think> closed. Collapse to a one-line
        // `Thought · N lines · N tokens` header, then render the body.
        let think_lines = think.trim().lines().count().max(1);
        let think_tokens = approx_tokens(think.chars().count() as u64);
        let mut out = thought_header_lines(think_lines, think_tokens);
        out.extend(self.render_body_with_gutter(body.trim_start_matches('\n'), width, self.live));
        out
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
        self.live = false;
    }

    fn to_persist(&self) -> Option<TurnEvent> {
        // Persist even live cells so that a crash mid-stream still
        // leaves a partial transcript record. The live/finalised
        // distinction is an in-memory-render concern; the disk
        // format just stores the current markdown.
        Some(TurnEvent::Assistant {
            ts: self.ts.clone(),
            markdown: self.source.clone(),
        })
    }
}

/// Collapsed one-line header shown in place of a `<think>` block
/// once the closing tag has arrived.
///
/// Example: `● Thought · 12 lines · 50 tokens`
fn thought_header_lines(line_count: usize, token_count: u64) -> Vec<Line<'static>> {
    let theme = crate::tui::theme::current();
    let dim = Style::default().fg(theme.dim);
    let stat = dim; // stat labels in dim — secondary but readable
    let label = if line_count == 1 {
        "1 line".to_string()
    } else {
        format!("{line_count} lines")
    };
    let tok_label = if token_count == 1 {
        "1 token".to_string()
    } else {
        format!("{token_count} tokens")
    };
    vec![Line::from(vec![
        Span::styled("● ", dim),
        thought_gradient("Thought", theme),
        Span::styled(" · ", stat),
        Span::styled(label, stat),
        Span::styled(" · ", stat),
        Span::styled(tok_label, stat),
    ])]
}

/// Build the compact Thought heading from the semantic accent.
///
/// `theme.fg` is deliberately `Reset` for terminal compatibility, so blending
/// an accent toward it produced an implementation-dependent gray title on
/// several terminals. Thinking is secondary information, but it still needs
/// a reliable visual anchor next to its dim statistics.
pub(super) fn thought_gradient(word: &str, theme: &crate::tui::theme::Theme) -> Span<'static> {
    Span::styled(
        word.to_string(),
        Style::default()
            .fg(theme.accent)
            .add_modifier(Modifier::BOLD),
    )
}

/// Max body rows shown beneath the `Thinking` header while the
/// `<think>` block is open. Mirrors `ReasoningCell::LIVE_PREVIEW_MAX_ROWS`:
/// once the window fills, the oldest row scrolls off and a
/// `⋯ +N more` counter takes the top slot, so the preview stays
/// fixed-height instead of pushing the composer off-screen on a
/// long internal monologue.
const LIVE_THINK_PREVIEW_MAX_ROWS: usize = 4;
const MAX_LIVE_THINK_BYTES: usize = 8192;

/// While `<think>` is open and the model is still streaming, show a
/// calm `Thought · N lines · N tokens` header plus a fixed-height scrolling
/// preview of the latest thinking content. Matches `ReasoningCell`'s
/// live-preview grammar so the two paths (inline `<think>` vs.
/// provider reasoning channel) feel consistent to the user. Full
/// thinking body stays hidden — once `</think>` arrives this whole
/// block collapses to a one-line `Thought · N lines · N tokens` header.
fn render_live_thinking(
    cell: &AssistantCell,
    think_partial: &str,
    width: u16,
) -> Vec<Line<'static>> {
    let theme = crate::tui::theme::current();
    let dim = Style::default().fg(theme.dim);
    let stat = dim; // stat labels in dim but without DIM modifier
    // Body preview text: fg dim only — readable but visually subordinate.
    let preview_text = Style::default().fg(theme.dim);

    // The incremental tracker prevents a byte-window cut from starting inside
    // an arbitrarily long control sequence. Only the safe suffix is sanitized.
    let (tail, truncated, _) = cell.terminal_tail_window(think_partial, MAX_LIVE_THINK_BYTES + 64);
    let (preview, sanitized_truncated) =
        crate::tui::render::line_utils::sanitize_terminal_text_tail(tail, MAX_LIVE_THINK_BYTES);
    let truncated = truncated || sanitized_truncated;
    let preview = preview.as_str();

    // The outer live gutter owns the activity marker. Keeping the inner
    // header marker-free makes its title align with `● Thought` after the
    // thinking segment freezes.
    let mut header = vec![thought_gradient("Thought", theme)];
    if !truncated {
        let line_count = preview.trim().lines().count().max(1);
        let token_count = approx_tokens(preview.chars().count() as u64);
        header.push(Span::styled(
            format!(
                " · {line_count} line{} · {token_count} token{}",
                if line_count == 1 { "" } else { "s" },
                if token_count == 1 { "" } else { "s" }
            ),
            stat,
        ));
    }
    let mut out = vec![Line::from(header)];

    // Soft-wrap the partial thinking content, then render the most
    // recent N rows, with a `⋯ +M more` counter in the first slot
    // once overflow starts. Rendered at width-6 because we prefix
    // each body row with "    " (4 cols of indent) and the outer
    // frame already reserves 2 cols for its border — total 6.
    let inner_w = (width as usize).saturating_sub(6).max(10);
    let mut body_rows: Vec<String> = Vec::new();
    for logical in preview.lines() {
        if logical.trim().is_empty() {
            continue;
        }
        for row in soft_wrap_preview(logical, inner_w) {
            body_rows.push(row);
        }
    }

    let total = body_rows.len();
    let visible_start = if truncated || total > LIVE_THINK_PREVIEW_MAX_ROWS {
        // Row 0 of the body shows the overflow counter; the window
        // displays the last `LIVE_THINK_PREVIEW_MAX_ROWS - 1` rows.
        let tail = LIVE_THINK_PREVIEW_MAX_ROWS - 1;
        let hidden = total.saturating_sub(tail);
        out.push(Line::from(vec![
            Span::raw("    "),
            Span::styled(
                if truncated {
                    "⋯ earlier thinking".to_string()
                } else {
                    format!("⋯ +{hidden} more")
                },
                stat,
            ),
        ]));
        total.saturating_sub(tail)
    } else {
        0
    };
    for row in body_rows.into_iter().skip(visible_start) {
        out.push(Line::from(vec![
            Span::raw("    "),
            Span::styled(row, preview_text),
        ]));
    }
    out
}

/// Break a logical line into visual rows at `width` display cells —
/// same behaviour as `ReasoningCell::soft_wrap`, duplicated here so
/// the assistant cell can preview leaked-`<think>` content without
/// pulling in the reasoning module.
fn soft_wrap_preview(input: &str, width: usize) -> Vec<String> {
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

    fn render(cell: &AssistantCell, width: u16, height: u16) -> String {
        let lines = cell.display_lines(width);
        let p =
            ratatui::widgets::Paragraph::new(lines).wrap(ratatui::widgets::Wrap { trim: false });
        buffer_to_string(&draw_widget(p, width, height))
    }

    // ── Streaming lifecycle ──────────────────────────────────────

    #[test]
    fn new_streaming_is_live() {
        let c = AssistantCell::new_streaming();
        assert!(c.is_live());
        assert_eq!(c.source(), "");
    }

    #[test]
    fn push_delta_appends_to_source() {
        let mut c = AssistantCell::new_streaming();
        c.push_delta("Hello ");
        c.push_delta("world");
        assert_eq!(c.source(), "Hello world");
    }

    #[test]
    fn streamed_thinking_tags_survive_every_utf8_chunk_boundary() {
        for (source, thought, closed, body) in [
            (
                " \u{2003}<think>推理</think>\n答案",
                Some("推理"),
                true,
                "\n答案",
            ),
            (
                "<thinking>thinking</thinking>answer",
                Some("thinking"),
                true,
                "answer",
            ),
            ("<think>still thinking", Some("still thinking"), false, ""),
            (
                "A reference to </think> inside prose",
                None,
                false,
                "A reference to </think> inside prose",
            ),
            (
                " leaked thought </think>\n",
                Some("leaked thought"),
                true,
                "",
            ),
        ] {
            let expected = (thought, closed, body);
            assert_eq!(AssistantCell::from_markdown(source).split_think(), expected);
            for split in source
                .char_indices()
                .map(|(index, _)| index)
                .chain([source.len()])
            {
                let mut cell = AssistantCell::new_streaming();
                cell.push_delta(&source[..split]);
                cell.push_delta(&source[split..]);
                assert_eq!(
                    cell.split_think(),
                    expected,
                    "split at byte {split}: {source:?}"
                );
            }
        }
    }

    #[test]
    fn long_streaming_thought_only_scans_the_new_suffix() {
        let mut cell = AssistantCell::new_streaming();
        cell.push_delta("<think>");
        cell.push_delta(&"中文".repeat(32_768));
        for _ in 0..64 {
            cell.push_delta("x");
            match cell.think_envelope {
                ThinkEnvelope::Tagged {
                    search_from,
                    close_start: None,
                    ..
                } => {
                    assert!(cell.source.len() - search_from <= "</think>".len());
                }
                _ => panic!("thought should remain open"),
            }
        }
        cell.push_delta("</th");
        cell.push_delta("ink>answer");
        assert_eq!(cell.split_think().2, "answer");
        let before = cell.think_envelope.clone();
        cell.push_delta(" continues");
        match (before, cell.think_envelope) {
            (
                ThinkEnvelope::Tagged {
                    close_start: Some(a),
                    search_from: x,
                    ..
                },
                ThinkEnvelope::Tagged {
                    close_start: Some(b),
                    search_from: y,
                    ..
                },
            ) => assert_eq!((a, x), (b, y)),
            _ => panic!("the closed thought should retain its offsets"),
        }
    }

    #[test]
    fn live_viewport_keeps_only_the_bounded_tail_of_a_long_reply() {
        let mut c = AssistantCell::new_streaming();
        c.push_delta(
            &(0..2_000)
                .map(|index| format!("line-{index}\n"))
                .collect::<String>(),
        );

        let lines = c.live_viewport_lines(80, 3);
        let text = lines
            .iter()
            .flat_map(|line| line.spans.iter())
            .map(|span| span.content.as_ref())
            .collect::<String>();
        assert!(lines.len() <= 3, "live frame must stay bounded");
        assert!(
            text.contains("line-1999"),
            "latest text stays visible: {text}"
        );
        assert!(
            !text.contains("line-0\n"),
            "old text stays out of the live frame"
        );
    }

    #[test]
    fn live_markdown_link_keeps_its_registered_osc8_target() {
        let _osc8 = crate::cli::terminal_hyperlinks::terminal_hyperlinks_for_test(true);
        let mut cell = AssistantCell::new_streaming();
        cell.push_delta("[Astra](https://example.com)");
        let lines = cell.live_viewport_lines(80, 3);
        let linked = lines
            .iter()
            .flat_map(|line| line.spans.iter())
            .map(|span| crate::cli::terminal_hyperlinks::render_link_markers(&span.content))
            .collect::<String>();
        assert!(
            linked.contains("\x1b]8;;https://example.com\x1b\\Astra\x1b]8;;\x1b\\"),
            "the live cache must keep the short label registered: {linked:?}"
        );
        let visible = lines
            .iter()
            .flat_map(|line| line.spans.iter())
            .map(|span| crate::cli::terminal_hyperlinks::strip_link_markers(&span.content))
            .collect::<String>();
        assert_eq!(visible, "Astra");
    }

    fn line_text(lines: &[Line<'_>]) -> String {
        lines
            .iter()
            .map(|line| {
                line.spans
                    .iter()
                    .map(|span| span.content.as_ref())
                    .collect::<String>()
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    #[test]
    fn live_tail_notice_snapshot() {
        let mut c = AssistantCell::new_streaming();
        c.push_delta("BEGIN\n\nmiddle\n\nEND");
        assert_eq!(
            line_text(&c.live_viewport_lines(80, 3)),
            "… live preview · earlier text hidden\n\nEND"
        );
    }

    #[test]
    fn live_tail_notice_covers_line_clipping_and_wrapped_paragraphs() {
        for source in [
            (0..100)
                .map(|i| format!("line-{i}  \n"))
                .collect::<String>(),
            format!("{}LATEST", "wrapped words ".repeat(100)),
            format!("# Result\n\n```rust\n{}\n```", "let x = 1;\n".repeat(30)),
        ] {
            assert!(source.len() < 16 * 1024, "exercise line-only clipping");
            let mut c = AssistantCell::new_streaming();
            c.push_delta(&source);
            for width in [20, 80] {
                let full = render_markdown_text_with_width(&source, Some(width)).lines;
                assert!(full.len() > 4);
                let live = c.live_viewport_lines(width as u16, 4);
                assert_eq!(live.len(), 4, "the notice consumes one of the four rows");
                assert!(line_text(&live[..1]).contains("hidden"), "{live:?}");
                assert_eq!(&live[1..], &full[full.len() - 3..]);
                assert_eq!(c.source(), source, "preview clipping cannot edit source");
            }
        }
    }

    #[test]
    fn live_tail_notice_covers_byte_clipping_with_few_rendered_lines() {
        for prefix in ["a", "中文🦀e\u{301}"] {
            for padding in 0..4 {
                let source = format!(
                    "{}{}\n\n**LATEST中文🦀**",
                    prefix.repeat(16 * 1024),
                    "x".repeat(padding),
                );
                let mut c = AssistantCell::new_streaming();
                c.push_delta(&source);
                let live = c.live_viewport_lines(80, 8);
                assert!(live.len() < 8, "only the byte window clipped this source");
                assert!(line_text(&live[..1]).contains("hidden"), "{live:?}");
                assert!(line_text(&live).contains("LATEST中文🦀"));
                assert!(!line_text(&live).contains('�'));
                assert!(!line_text(&live).contains("**"));
                assert_eq!(c.source(), source);
            }
        }
    }

    #[test]
    fn live_previews_do_not_leak_long_control_payloads_across_tail_boundaries() {
        for length in [12_000, 20_000] {
            let payload = "X".repeat(length);
            let mut reply = AssistantCell::new_streaming();
            reply.push_delta("\x1b");
            reply.push_delta("]52;c;");
            reply.push_delta(&payload);
            reply.push_delta("\x07\x1b]0;title\x07\n\nLATEST");
            let rendered = line_text(&reply.live_viewport_lines(80, 8));
            assert!(!rendered.contains('X'), "reply length={length}: {rendered}");
            assert!(rendered.contains("LATEST"), "{rendered}");

            let mut thinking = AssistantCell::new_streaming();
            thinking.push_delta("<think>\x1b");
            thinking.push_delta("]52;c;");
            thinking.push_delta(&payload);
            thinking.push_delta("\x07\nvisible");
            let rendered = line_text(&thinking.live_viewport_lines(80, 8));
            assert!(
                !rendered.contains('X'),
                "thinking length={length}: {rendered}"
            );
            assert!(rendered.contains("visible"), "{rendered}");
        }
    }

    #[test]
    fn live_reply_preserves_text_after_a_control_sequence_boundary() {
        for suffix in ["hello\nworld", "hello\n"] {
            let mut cell = AssistantCell::new_streaming();
            cell.push_delta("\x1b]0;");
            cell.push_delta(&"X".repeat(20_000));
            cell.push_delta("\x07");
            cell.push_delta(suffix);
            let rendered = line_text(&cell.live_viewport_lines(80, 8));
            assert!(rendered.contains("hello"), "suffix={suffix:?}: {rendered}");
            assert!(!rendered.contains('X'), "{rendered}");
            if suffix == "hello\nworld" {
                assert!(rendered.contains("world"), "{rendered}");
            }
        }
    }

    #[test]
    fn live_tail_notice_respects_tiny_budgets_and_narrow_widths() {
        let mut c = AssistantCell::new_streaming();
        c.push_delta(&"a line\n".repeat(100));
        for width in [0, 1, 2, 8, 20, 21, 40, 80] {
            assert!(c.live_viewport_lines(width, 0).is_empty());
            for maximum in [1, 2, 3] {
                let live = c.live_viewport_lines(width, maximum);
                assert_eq!(live.len(), maximum);
                assert!(live[0].width() <= usize::from(width));
                if width > 0 {
                    assert!(line_text(&live[..1]).starts_with('…'), "{live:?}");
                    // The notice must occupy exactly one physical row even
                    // when the surrounding Paragraph wraps at a narrow width.
                    let rendered = buffer_to_string(&draw_widget(
                        ratatui::widgets::Paragraph::new(vec![live[0].clone(), Line::raw("Z")])
                            .wrap(ratatui::widgets::Wrap { trim: false }),
                        width,
                        2,
                    ));
                    assert_eq!(rendered.lines().nth(1).unwrap().trim(), "Z");
                }
            }
        }
    }

    #[test]
    fn live_tail_notice_shares_the_budget_with_closed_thinking() {
        let mut c = AssistantCell::new_streaming();
        c.push_delta(&format!(
            "<think>reasoning</think>\n{}END",
            "body  \n".repeat(20)
        ));
        let live = c.live_viewport_lines(80, 3);
        assert_eq!(live.len(), 3);
        assert!(line_text(&live[..1]).contains("Thought"));
        assert!(line_text(&live[1..2]).contains("hidden"));
        assert_eq!(line_text(&live[2..]), "END");
    }

    #[test]
    fn live_tail_notice_is_absent_when_all_rendered_text_fits() {
        for source in [
            "",
            "short 中文🦀",
            "# Heading\n\n**bold** and `code`",
            "```rust\nlet x = 1;\n```",
        ] {
            let mut c = AssistantCell::new_streaming();
            c.push_delta(source);
            let full = render_markdown_text_with_width(source, Some(80)).lines;
            for maximum in [full.len(), full.len() + 1] {
                assert_eq!(c.live_viewport_lines(80, maximum), full);
            }
        }

        // Exactly the byte budget, with one visible Markdown row. The next
        // byte must cross the limit without relying on rendered-line clipping.
        let mut c = AssistantCell::new_streaming();
        let source = "a".repeat(16 * 1024);
        c.push_delta(&source);
        assert!(!line_text(&c.live_viewport_lines(u16::MAX, 8)).contains("hidden"));
        c.push_delta("!");
        // A width change forces a fresh frame rather than the throttled cache.
        assert!(line_text(&c.live_viewport_lines(u16::MAX - 1, 8)).contains("hidden"));
    }

    #[test]
    fn live_tail_notice_tracks_the_cached_frame_across_stream_updates() {
        let mut c = AssistantCell::new_streaming();
        c.push_delta("short reply");
        let initial = c.live_viewport_lines(80, 3);
        // Keep this test deterministic without sleeps or depending on host
        // speed: the retained frame is fresh until we explicitly age it.
        astra_core::sync_poison::recover_mutex_lock(&c.live_render_cache)
            .as_mut()
            .unwrap()
            .refreshed_at = Instant::now() + std::time::Duration::from_secs(60);
        c.push_delta(&format!("\n{}\nLATEST", "中文🦀 row\n".repeat(2_000)));
        assert_eq!(c.live_viewport_lines(80, 3), initial);
        astra_core::sync_poison::recover_mutex_lock(&c.live_render_cache)
            .as_mut()
            .unwrap()
            .refreshed_at = Instant::now() - std::time::Duration::from_secs(1);
        let updated = c.live_viewport_lines(80, 3);
        assert_eq!(updated.len(), 3);
        assert!(line_text(&updated[..1]).contains("hidden"));
        assert!(line_text(&updated).contains("LATEST"));
        // A viewport-height change uses the same rich layout, with its own
        // row budget. It must not put the preview notice into that cache.
        let resized = c.live_viewport_lines(80, 2);
        assert_eq!(resized.len(), 2);
        assert!(line_text(&resized).contains("LATEST"));
        assert!(astra_core::sync_poison::recover_mutex_lock(&c.render_cache).is_none());
    }

    #[test]
    fn live_tail_notice_never_enters_final_markdown_or_persisted_source() {
        let source = format!(
            "# BEGIN\n\n```text\n{}END中文🦀\n```",
            "row\n".repeat(5_000)
        );
        let mut c = AssistantCell::new_streaming().with_timestamp("2026-06-26T12:00:00Z".into());
        c.push_delta(&source);
        assert!(line_text(&c.live_viewport_lines(80, 3)).contains("hidden"));
        assert!(
            matches!(c.to_persist(), Some(TurnEvent::Assistant { markdown, .. }) if markdown == source)
        );
        c.finalize();
        c.prepare_scrollback_layout(80);
        let expected = AssistantCell::from_markdown(source.clone())
            .with_timestamp(c.ts.clone().expect("new reply timestamp"))
            .display_lines(80);
        let mut actual = Vec::new();
        let mut start = 0;
        loop {
            let (chunk, next, complete) = c.scrollback_rows_chunk(80, start, 8);
            assert!(chunk.len() <= 8);
            actual.extend(chunk.into_iter().map(|row| row.line));
            if complete {
                break;
            }
            assert!(next > start);
            start = next;
        }
        assert_eq!(actual, expected, "every final row is emitted exactly once");
        assert!(line_text(&actual).contains("BEGIN"));
        assert!(line_text(&actual).contains("END中文🦀"));
        assert!(!line_text(&actual).contains("hidden"));
        assert_eq!(c.source(), source);
    }

    #[test]
    fn reply_timestamp_survives_settlement_and_replay() {
        let id = "019a93c5-d340-7000-8000-000000000001";
        let mut cell = AssistantCell::new_streaming()
            .with_model_item(Some(id), || panic!("use the model clock"));
        cell.push_delta("First text");
        let heading = line_text(&cell.live_reply_lines(40, 3)[..1]);
        assert_eq!(
            line_text(&cell.live_transcript_preview(40).into_lines()[..1]),
            heading
        );
        let time = heading.strip_prefix("Astra  ").expect("Astra reply time");
        chrono::NaiveTime::parse_from_str(time, "%H:%M:%S").expect("readable local time");
        cell.push_delta(" and more");
        assert_eq!(line_text(&cell.live_reply_lines(40, 3)[..1]), heading);

        cell.finalize();
        let expected = format!("  {heading}");
        assert_eq!(line_text(&cell.display_lines(40)[..1]), expected);
        let replayed = AssistantCell::from_persist(cell.to_persist().unwrap()).unwrap();
        assert_eq!(line_text(&replayed.display_lines(40)[..1]), expected);
        assert_eq!(line_text(&replayed.display_lines(12)[..1]), "  Astra");
    }

    #[test]
    fn finalize_flips_is_live() {
        let mut c = AssistantCell::new_streaming();
        c.push_delta("done");
        assert!(c.is_live());
        c.finalize();
        assert!(!c.is_live());
    }

    #[test]
    fn settled_single_line_command_reply_uses_spaces_not_glyphs() {
        for source in ["`git status`", "git status"] {
            let c = AssistantCell::from_markdown(source);
            let (scrollback, _, complete) = c.scrollback_rows_chunk(80, 0, usize::MAX);
            assert!(complete);
            for lines in [
                c.display_lines(80),
                scrollback.into_iter().map(|row| row.line).collect(),
            ] {
                assert_eq!(line_text(&lines), "  Astra\n  git status", "{source:?}");
            }
        }
    }

    #[test]
    fn settled_prose_and_fenced_code_share_the_plain_transcript_gutter() {
        // Every settled row, including code, gets the two plain-space columns.
        // Source indentation and code-row boundaries remain after that gutter.
        let source = "Result:\n\n```sh\ncat <<'EOF'\n  indented\nEOF\n```\n\nDone.";
        let c = AssistantCell::from_markdown(source);
        let (scrollback, _, complete) = c.scrollback_rows_chunk(80, 0, usize::MAX);
        assert!(complete);
        for lines in [
            c.display_lines(80),
            scrollback.into_iter().map(|row| row.line).collect(),
        ] {
            let text = line_text(&lines);
            assert!(text.starts_with("  Astra\n  Result:"), "{text:?}");
            assert!(
                text.contains("\n  cat <<'EOF'\n    indented\n  EOF\n"),
                "{text:?}"
            );
            assert!(text.ends_with("  Done."), "{text:?}");
        }
    }

    #[test]
    fn settled_code_blocks_keep_source_after_the_plain_gutter() {
        // Rendered scrollback includes the two-column gutter on each code row.
        // After that prefix, source text, indentation, and row boundaries remain
        // unchanged, including the heredoc terminator.
        let block = "cat <<'EOF'\n  indented\nEOF\ngit status";
        let guttered_block = block
            .lines()
            .map(|line| format!("  {line}"))
            .collect::<Vec<_>>()
            .join("\n");
        for source in [
            format!("Run these:\n\n```\n{block}\n```\n\nThen `make lint`."),
            format!("```\n{block}\n```"),
        ] {
            let c = AssistantCell::from_markdown(source.clone());
            let (scrollback, _, complete) = c.scrollback_rows_chunk(80, 0, usize::MAX);
            assert!(complete);
            for lines in [
                c.display_lines(80),
                scrollback.into_iter().map(|row| row.line).collect(),
            ] {
                let text = line_text(&lines);
                assert!(
                    text.contains(&format!("\n{guttered_block}\n"))
                        || text.ends_with(&format!("\n{guttered_block}")),
                    "{source:?} rendered {text:?}"
                );
                assert!(!text.contains('●'), "{text}");
                assert!(!text.contains('█'), "{text}");
            }
        }
    }

    #[test]
    fn final_scrollback_reuses_the_last_live_markdown_layout() {
        let mut c = AssistantCell::new_streaming().with_timestamp("2026-06-26T12:00:00Z".into());
        c.push_delta("# Result\n\n- one\n- two\n\n`cargo test`");

        // `active_viewport` gives a live assistant the terminal width minus
        // its frame gutter. The committed cell adds that gutter itself, so
        // its scrollback width resolves to the same cached markdown layout.
        let live = c.display_lines(78);
        assert!(!live.is_empty());
        {
            let cache = astra_core::sync_poison::recover_mutex_lock(&c.render_cache);
            assert!(matches!(
                cache.as_ref(),
                Some(MarkdownLayoutCache { width: 78, .. })
            ));
        }

        c.finalize();
        let settled = c.display_lines(80);
        let text = line_text(&settled);
        assert!(text.starts_with("  Astra  "), "{text:?}");
        assert!(
            text.lines()
                .nth(1)
                .is_some_and(|line| line.starts_with("  Result")),
            "{text:?}"
        );
        assert!(settled.iter().all(|line| !line.spans.is_empty()));
        let cache = astra_core::sync_poison::recover_mutex_lock(&c.render_cache);
        assert!(matches!(
            cache.as_ref(),
            Some(MarkdownLayoutCache { width: 78, .. })
        ));
    }

    #[test]
    fn final_scrollback_materializes_only_the_requested_line_window() {
        let c = AssistantCell::from_markdown(
            (0..32)
                .map(|index| format!("paragraph {index}"))
                .collect::<Vec<_>>()
                .join("\n\n"),
        );

        let (first, next, complete) = c.scrollback_rows_chunk(80, 0, 3);
        assert_eq!(first.len(), 3);
        assert_eq!(next, 3);
        assert!(!complete);

        let (second, next, complete) = c.scrollback_rows_chunk(80, next, 3);
        assert_eq!(second.len(), 3);
        assert_eq!(next, 6);
        assert!(!complete);
        assert!(
            first
                .iter()
                .chain(&second)
                .all(|row| row.line.spans[0].content.as_ref() == "  "),
            "every chunk indents prose rows with plain spaces"
        );
    }

    #[test]
    fn prepared_final_layout_is_reused_by_scrollback_chunks() {
        let c = AssistantCell::from_markdown("# Result\n\n- first\n- second");
        assert!(!c.has_scrollback_layout(80));

        c.prepare_scrollback_layout(80);

        assert!(c.has_scrollback_layout(80));
        let (lines, _, complete) = c.scrollback_rows_chunk(80, 0, 8);
        assert!(complete);
        assert!(lines.iter().any(|row| {
            row.line
                .spans
                .iter()
                .any(|span| span.content.contains("Result"))
        }));
    }

    #[test]
    fn from_markdown_is_not_live() {
        let c = AssistantCell::from_markdown("# Complete");
        assert!(!c.is_live());
    }

    // ── Render ───────────────────────────────────────────────────

    #[test]
    fn settled_replies_render_as_plain_body_text() {
        let c = AssistantCell::from_markdown("first\n\nsecond");
        let out = render(&c, 60, 4);
        for row in out.lines().filter(|l| !l.is_empty()) {
            assert!(
                !row.starts_with('│'),
                "settled reply rows should read as plain body text: {row:?}"
            );
        }
    }

    #[test]
    fn live_reply_content_has_no_transport_progress_suffix() {
        let mut c = AssistantCell::new_streaming();
        c.push_delta("answer");
        let lines = c.display_lines(60);
        assert_eq!(lines.len(), 1);
        assert_eq!(lines[0].spans.len(), 1);
        assert_eq!(lines[0].spans[0].content, "answer");
    }

    #[test]
    fn empty_cell_renders_nothing() {
        let c = AssistantCell::new_streaming();
        let out = render(&c, 60, 2).trim().to_string();
        assert!(
            out.is_empty() || out.chars().all(char::is_whitespace),
            "empty source should produce nothing: {out:?}"
        );
    }

    #[test]
    fn inline_code_backticks_are_stripped() {
        // Guards the fix ported from d1cfb0f3a — `Event::Code`
        // renders the inner text, not backticks-around-it.
        let c = AssistantCell::from_markdown("use `foo()` here");
        let out = render(&c, 60, 2);
        assert!(out.contains("foo()"));
        assert!(
            !out.contains("`foo()`"),
            "inline code should not keep backticks: {out}"
        );
    }

    // ── Persistence ──────────────────────────────────────────────

    #[test]
    fn persist_roundtrip_preserves_markdown() {
        let orig = AssistantCell::from_markdown("# Plan\n\n- a\n- b");
        let ev = orig.to_persist().unwrap();
        let back = AssistantCell::from_persist(ev).unwrap();
        assert_eq!(back.source(), orig.source());
        assert!(!back.is_live(), "reloaded cell must not be live");
    }

    #[test]
    fn live_cell_still_persists_in_flight_markdown() {
        // A crash mid-stream should leave SOMETHING in the journal
        // — half a reply is more useful than nothing. Persistence
        // is therefore not gated on `live == false`.
        let mut c = AssistantCell::new_streaming();
        c.push_delta("partial");
        match c.to_persist() {
            Some(TurnEvent::Assistant { markdown, .. }) => {
                assert_eq!(markdown, "partial");
            }
            other => panic!("expected Assistant, got {other:?}"),
        }
    }

    #[test]
    fn from_persist_rejects_wrong_variant() {
        let wrong = TurnEvent::User {
            image_count: 0,
            ts: None,
            text: "x".into(),
        };
        assert!(AssistantCell::from_persist(wrong).is_none());
    }

    // ── <think> block rendering ──────────────────────────────────

    #[test]
    fn leading_think_block_is_not_shown_raw_in_body() {
        // Regression: session 881fc081 dumped entire `<think>…</think>`
        // into scrollback as literal text. Splitting + collapsing
        // must be the only way a closed think block surfaces.
        let c = AssistantCell::from_markdown(
            "<think>\nThe user is asking X.\nI should do Y.\n</think>\n\nI am Astra.",
        );
        let out = render(&c, 60, 5);
        assert!(
            !out.contains("<think>") && !out.contains("</think>"),
            "think tags must not leak to the rendered body: {out}"
        );
        assert!(
            !out.contains("The user is asking X"),
            "think INNER content must be hidden once closed: {out}"
        );
        assert!(
            out.contains("Thought") && out.contains("2 lines") && out.contains("token"),
            "collapsed header missing: {out}"
        );
        assert!(
            out.lines()
                .next()
                .unwrap_or_default()
                .starts_with("● Thought"),
            "closed thinking needs a terminal marker: {out}"
        );
        assert!(out.contains("I am Astra"), "body missing: {out}");
    }

    #[test]
    fn closed_think_header_pluralisation_handles_single_line() {
        let c = AssistantCell::from_markdown("<think>just one</think>\n\nbody");
        let out = render(&c, 60, 3);
        assert!(
            out.contains("Thought") && out.contains("1 line") && out.contains("token"),
            "singular form for one-line think: {out}"
        );
    }

    #[test]
    fn thinking_envelope_never_leaks_as_assistant_markdown() {
        let c = AssistantCell::from_markdown(
            "<thinking>inspect the runtime state first</thinking>\n\n# Result\n\n- Ready",
        );
        let out = render(&c, 80, 5);
        assert!(
            !out.contains("<thinking>") && !out.contains("</thinking>"),
            "thinking protocol tags must not reach the transcript: {out}"
        );
        assert!(
            !out.contains("inspect the runtime state first"),
            "closed thinking content must collapse: {out}"
        );
        assert!(out.contains("Thought") && out.contains("Result") && out.contains("Ready"));
    }

    #[test]
    fn live_projection_uses_markdown_before_finalization() {
        let mut c = AssistantCell::new_streaming();
        c.push_delta("# Result\n\n- ship the patch\n- run the tests");
        let lines = c.live_viewport_lines(80, 8);
        let rendered = buffer_to_string(&draw_widget(
            ratatui::widgets::Paragraph::new(lines).wrap(ratatui::widgets::Wrap { trim: false }),
            80,
            8,
        ));
        assert!(rendered.contains("Result"), "{rendered}");
        assert!(
            !rendered.contains("# Result"),
            "live text must not briefly fall back to raw Markdown: {rendered}"
        );
        assert!(rendered.contains("ship the patch") && rendered.contains("run the tests"));
    }

    #[test]
    fn mid_body_think_tag_is_not_treated_as_metadata() {
        // The model might discuss HTML tags. Only a LEADING `<think>`
        // at the very start of the reply counts; a later one is
        // just prose (which pulldown-cmark escapes anyway).
        let c = AssistantCell::from_markdown("The token <think> is used for…");
        let out = render(&c, 60, 2);
        assert!(
            !out.contains("Thought"),
            "non-leading think tag shouldn't trigger collapse: {out}"
        );
    }

    #[test]
    fn trailing_think_block_keeps_the_reply_and_hides_the_draft() {
        for source in [
            "Visible completed answer.<think>private draft</think>",
            "Visible completed answer.<thinking>private draft</thinking> \n",
        ] {
            let cell = AssistantCell::from_markdown(source);
            assert_eq!(
                cell.split_think(),
                (Some("private draft"), true, "Visible completed answer.")
            );
            let rendered = render(&cell, 80, 4);
            assert!(rendered.contains("Visible completed answer."), "{rendered}");
            assert!(!rendered.contains("private draft"), "{rendered}");
        }
    }

    #[test]
    fn clipboard_excludes_open_and_closed_private_tags_between_answer_fragments() {
        for tag in ["think", "thinking", "reflect", "inner_monologue"] {
            let mut cell = AssistantCell::new_streaming();
            cell.push_delta(&format!("visible<{tag}>private"));
            assert_eq!(cell.clipboard_body(), "visible");
            cell.push_delta(&format!("</{tag}> reply"));
            assert_eq!(cell.clipboard_body(), "visible reply");
        }
    }

    #[test]
    fn escaped_and_code_think_examples_remain_visible() {
        for source in [
            r"Visible example. \<inner_monologue>literal example",
            "Visible example. \x60<inner_monologue>literal example\x60",
            "Visible example.\n\n\x60\x60\x60xml\n<inner_monologue>literal example",
            r"Visible example. \<think>literal example\</think>",
            "Visible example. \x60<think>literal example</think>\x60",
            "Visible example.\n\n\x60\x60\x60xml\n<think>literal example</think>",
        ] {
            let cell = AssistantCell::from_markdown(source);
            assert_eq!(cell.clipboard_body(), source);
            let rendered = render(&cell, 80, 6);
            assert!(rendered.contains("literal example"), "{rendered}");
            assert!(!rendered.contains("Thought"), "{rendered}");
        }
    }

    #[test]
    fn streaming_think_shows_indicator_and_recent_lines() {
        // While the `<think>` block is still open we show
        // `Thought · N lines · N tokens` plus a scrolling preview of the latest
        // rows of internal monologue (see `LIVE_THINK_PREVIEW_MAX_ROWS`).
        // With only two lines of content, the whole body fits in
        // the preview window — no overflow counter, both rows
        // visible.
        let mut c = AssistantCell::new_streaming();
        c.push_delta("<think>\nstep one\nstep two in progres");
        let out = render(&c, 80, 5);
        assert!(out.contains("Thought"), "live indicator missing: {out}");
        assert!(
            out.lines()
                .next()
                .unwrap_or_default()
                .starts_with("Thought"),
            "outer live gutter owns the marker: {out}"
        );
        assert!(
            !out.contains("● Thought"),
            "live marker must not double up: {out}"
        );
        assert!(out.contains("2 lines"), "line count missing: {out}");
        assert!(out.contains("token"), "token count missing: {out}");
        assert!(
            out.contains("step two in progres"),
            "latest thinking line missing: {out}"
        );
        assert!(
            out.contains("step one"),
            "earlier line must stay visible under the window cap: {out}"
        );
        // Body hasn't arrived yet — no settled-body guide gutter.
        assert!(
            !out.contains('│'),
            "body gutter shouldn't render while still thinking: {out}"
        );
    }

    #[test]
    fn streaming_think_preview_caps_and_shows_counter_on_overflow() {
        // Once the running think body exceeds the preview window,
        // the oldest rows drop off and a `⋯ +N more` counter takes
        // the first slot so the user sees there's hidden content.
        let mut c = AssistantCell::new_streaming();
        let total_rows = LIVE_THINK_PREVIEW_MAX_ROWS + 4;
        let padding: Vec<String> = (1..=total_rows).map(|i| format!("row {i}")).collect();
        c.push_delta(&format!("<think>\n{}", padding.join("\n")));
        let out = render(&c, 80, (LIVE_THINK_PREVIEW_MAX_ROWS + 2) as u16);
        let hidden = total_rows - (LIVE_THINK_PREVIEW_MAX_ROWS - 1);
        assert!(
            out.contains(&format!("⋯ +{hidden} more")),
            "overflow counter missing: {out}"
        );
        assert!(
            !out.contains("row 1 "),
            "oldest row must have scrolled off: {out}"
        );
        assert!(
            out.contains(&format!("row {total_rows}")),
            "most recent row must be visible: {out}"
        );
    }

    #[test]
    fn transition_from_open_to_closed_think_swaps_to_collapsed_header() {
        let mut c = AssistantCell::new_streaming();
        c.push_delta("<think>one\ntwo\nthree</think>\n\nanswer");
        let out = render(&c, 60, 5);
        assert!(
            out.contains("Thought") && out.contains("3 lines") && out.contains("token"),
            "collapsed header with line count: {out}"
        );
        assert!(
            out.contains("● Thought"),
            "closed thinking marker missing: {out}"
        );
        assert!(out.contains("answer"), "body still visible: {out}");
    }

    #[test]
    fn bare_trailing_close_tag_treats_prose_as_thinking() {
        // Regression: MiniMax / GLM / DeepSeek strip the opening
        // `<think>` tag before the CLI sees it (thinking content
        // comes through the separate reasoning channel) but the
        // closing `</think>` tag leaks into the main body stream.
        // So a cell that looks like `preamble prose</think>` is
        // entirely thinking — the "prose" is leaked reasoning.
        let c = AssistantCell::from_markdown(
            "The user wants me to review the commit. Let me fetch the diff.</think>",
        );
        let out = render(&c, 80, 3);
        assert!(
            out.contains("Thought"),
            "bare trailing `</think>` must trigger collapse: {out}"
        );
        assert!(
            !out.contains("The user wants me to review"),
            "leaked thinking prose must not show: {out}"
        );
    }

    #[test]
    fn mid_body_close_tag_is_not_treated_as_thinking_terminator() {
        // Regression: a code review of the `<think>` handling code
        // literally contains the string `</think>` inline (e.g.
        // `` `</think>` `` in backticks). If we collapsed on any
        // `</think>` the review would get truncated mid-body.
        // Real leaked-thinking cells END with `</think>`; prose
        // references appear mid-sentence, so "ends with" is the
        // discriminator.
        let c = AssistantCell::from_markdown(
            "The review of the `</think>` handler found a bug: the splitter\n\
             treats bare `</think>` mentions as if they were real terminators,\n\
             which truncates prose that discusses the tag.",
        );
        let out = render(&c, 80, 5);
        assert!(
            !out.contains("Thought"),
            "mid-body `</think>` must NOT trigger collapse: {out}"
        );
        assert!(
            out.contains("truncates prose"),
            "entire prose must render — no silent truncation: {out}"
        );
    }

    #[test]
    fn leading_close_tag_alone_renders_empty_thought_header() {
        // First assistant cell in a turn can be just `</think>` —
        // the model closed a reasoning window but hasn't emitted
        // body content yet. We still want a header so the user
        // sees that thinking happened.
        let c = AssistantCell::from_markdown("</think>");
        let out = render(&c, 60, 2);
        assert!(
            out.contains("Thought"),
            "bare leading `</think>` should still collapse: {out}"
        );
        assert!(!out.contains("</think>"), "tag must not appear raw: {out}");
    }

    #[test]
    fn thinking_cell_that_ends_with_close_tag_collapses_entirely() {
        // Real MiniMax pattern: each thinking segment is its own
        // assistant cell whose content ENDS with `</think>`. The
        // body — if any — arrives in a later cell without tags.
        let c = AssistantCell::from_markdown(
            "The user wants a commit review. Let me fetch the diff first.</think>",
        );
        let out = render(&c, 80, 2);
        assert!(
            out.contains("Thought"),
            "source that ends with `</think>` is fully leaked thinking: {out}"
        );
        assert!(
            !out.contains("The user wants a commit review"),
            "leaked thinking prose must not render: {out}"
        );
    }

    #[test]
    fn think_block_stays_in_persisted_markdown() {
        // Think content is part of the on-disk transcript — a
        // future `/think on` or analysis tool might surface it.
        // The render layer collapses, but persistence is raw.
        let c = AssistantCell::from_markdown("<think>reason</think>\n\nbody");
        match c.to_persist().unwrap() {
            TurnEvent::Assistant { markdown, .. } => {
                assert!(markdown.contains("<think>"), "disk should keep tags");
                assert!(markdown.contains("reason"), "disk should keep inner");
            }
            _ => panic!("wrong variant"),
        }
    }

    #[tokio::test]
    async fn local_scrollback_opens_while_layout_is_busy() {
        use crate::tui::bottom_pane::transcript_view::{
            TranscriptItem, TranscriptItemId, TranscriptSnapshot, TranscriptView,
        };
        let cell = std::sync::Arc::new(AssistantCell::from_markdown("busy layout"));
        let snapshot = TranscriptSnapshot::new(vec![TranscriptItem::committed(
            TranscriptItemId::from_widget_id(1),
            cell.clone(),
            0,
        )]);
        let cache = cell.render_cache.lock().unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let runtime = tokio::runtime::Handle::current();
        let worker = std::thread::spawn(move || {
            let _guard = runtime.enter();
            let view = TranscriptView::local_scrollback(
                snapshot,
                24,
                80,
                "session".into(),
                1,
                crate::tui::frame_requester::FrameRequester::test_dummy(),
                std::sync::Arc::new(tokio::sync::Semaphore::new(1)),
            );
            let _ = tx.send(view);
        });
        let opened = rx.recv_timeout(std::time::Duration::from_secs(3));
        let dismissed = opened.is_ok_and(|mut view| {
            use crate::tui::bottom_pane::view::BottomPaneView;
            use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
            view.handle_key(KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE));
            view.is_complete()
        });
        drop(cache);
        worker.join().unwrap();
        assert!(dismissed, "opening or closing L waited for the layout lock");
    }

    #[tokio::test]
    async fn local_scrollback_resize_does_not_wait_for_committed_layout() {
        use crate::tui::bottom_pane::transcript_view::{
            TranscriptItem, TranscriptItemId, TranscriptSnapshot, TranscriptView,
        };
        use crate::tui::bottom_pane::view::BottomPaneView;
        use crate::tui::frame_requester::FrameRequester;
        use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
        use std::time::{Duration, Instant};

        let cell = std::sync::Arc::new(AssistantCell::from_markdown("busy layout"));
        let snapshot = TranscriptSnapshot::new(vec![TranscriptItem::committed(
            TranscriptItemId::from_widget_id(1),
            cell.clone(),
            0,
        )]);
        let (draw, mut drawn) = tokio::sync::mpsc::channel(1);
        let frames = FrameRequester::new(draw);
        let mut view = TranscriptView::local_scrollback(
            snapshot,
            24,
            80,
            "session".into(),
            1,
            frames.clone(),
            std::sync::Arc::new(tokio::sync::Semaphore::new(1)),
        );
        tokio::time::timeout(Duration::from_secs(5), drawn.recv())
            .await
            .unwrap()
            .unwrap();
        view.pre_draw_tick(Instant::now());
        let cache = cell.render_cache.lock().unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let runtime = tokio::runtime::Handle::current();
        let worker = std::thread::spawn(move || {
            let _guard = runtime.enter();
            view.fit_workspace(24, 40);
            view.fit_workspace(18, 34);
            view.handle_key(KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE));
            let _ = tx.send(view.is_complete());
        });
        let result = rx.recv_timeout(Duration::from_secs(3));
        drop(cache);
        worker.join().unwrap();
        assert_eq!(
            result,
            Ok(true),
            "resizing L blocked input on the layout lock"
        );
    }

    #[tokio::test]
    async fn local_scrollback_filter_and_expand_do_not_wait_for_committed_layout() {
        use crate::tui::bottom_pane::transcript_view::{
            TranscriptItem, TranscriptItemId, TranscriptSnapshot, TranscriptView,
        };
        use crate::tui::bottom_pane::view::BottomPaneView;
        use crate::tui::frame_requester::FrameRequester;
        use crate::tui::history_cell::{system::SystemCell, user::UserCell};
        use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
        use ratatui::{buffer::Buffer, layout::Rect};
        use std::time::{Duration, Instant};

        let render = |view: &TranscriptView| {
            let area = Rect::new(0, 0, 80, 24);
            let mut buffer = Buffer::empty(area);
            view.render(area, &mut buffer);
            crate::tui::testing::render::buffer_to_string(&buffer)
        };

        let cell = std::sync::Arc::new(AssistantCell::from_markdown("busy assistant reply"));
        let snapshot = TranscriptSnapshot::new(vec![
            TranscriptItem::committed(
                TranscriptItemId::from_widget_id(1),
                std::sync::Arc::new(SystemCell::info("system-only-marker")),
                0,
            ),
            TranscriptItem::committed(
                TranscriptItemId::from_widget_id(2),
                std::sync::Arc::new(UserCell::new("user-prompt-marker")),
                0,
            ),
            TranscriptItem::committed(TranscriptItemId::from_widget_id(3), cell.clone(), 0),
        ]);
        let (draw, mut drawn) = tokio::sync::mpsc::channel(4);
        let frames = FrameRequester::new(draw);
        let mut view = TranscriptView::local_scrollback(
            snapshot,
            24,
            80,
            "session".into(),
            1,
            frames.clone(),
            std::sync::Arc::new(tokio::sync::Semaphore::new(1)),
        );
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                drawn.recv().await.unwrap();
                view.pre_draw_tick(Instant::now());
                if render(&view).contains("busy assistant reply") {
                    break;
                }
            }
        })
        .await
        .expect("initial local history did not load");

        // Hold the committed Markdown layout mutex while pressing F (filter)
        // and Enter (expand). Neither input may block the UI thread.
        let cache = cell.render_cache.lock().unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let runtime = tokio::runtime::Handle::current();
        let worker = std::thread::spawn(move || {
            let _guard = runtime.enter();
            // All -> Conversation includes both UserCell and AssistantCell.
            view.handle_key(KeyEvent::new(KeyCode::Char('f'), KeyModifiers::NONE));
            let _ = tx.send(view);
        });
        let view_after_filter = rx.recv_timeout(Duration::from_secs(3));
        drop(cache);
        worker.join().unwrap();
        let mut view = view_after_filter.expect("pressing F blocked on the layout lock");

        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                drawn.recv().await.unwrap();
                view.pre_draw_tick(Instant::now());
                let screen = render(&view);
                if screen.contains("Showing conversation")
                    && screen.contains("user-prompt-marker")
                    && screen.contains("busy assistant reply")
                    && !screen.contains("system-only-marker")
                {
                    break;
                }
            }
        })
        .await
        .expect("filtered local history did not finish after layout lock released");

        // Pressing F and then Esc while the lock is held again must dismiss
        // immediately without waiting for the background rebuild.
        let cache = cell.render_cache.lock().unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let runtime = tokio::runtime::Handle::current();
        let worker = std::thread::spawn(move || {
            let _guard = runtime.enter();
            view.handle_key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE));
            view.handle_key(KeyEvent::new(KeyCode::Char('f'), KeyModifiers::NONE));
            view.handle_key(KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE));
            let _ = tx.send(view.is_complete());
        });
        let dismissed = rx.recv_timeout(Duration::from_secs(3));
        drop(cache);
        worker.join().unwrap();
        assert_eq!(
            dismissed,
            Ok(true),
            "filter/expand + Esc blocked on the layout lock"
        );
    }

    #[tokio::test]
    async fn local_scrollback_dismissal_drops_waiting_snapshots() {
        use crate::tui::bottom_pane::transcript_view::{
            TranscriptItem, TranscriptItemId, TranscriptSnapshot, TranscriptView,
        };
        use crate::tui::bottom_pane::view::BottomPaneView;
        use crate::tui::frame_requester::FrameRequester;
        use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
        let frames = FrameRequester::test_dummy();
        let slot = std::sync::Arc::new(tokio::sync::Semaphore::new(1));
        let open = |cell| {
            let snapshot = TranscriptSnapshot::new(vec![TranscriptItem::committed(
                TranscriptItemId::from_widget_id(1),
                cell,
                0,
            )]);
            TranscriptView::local_scrollback(
                snapshot,
                24,
                80,
                "session".into(),
                1,
                frames.clone(),
                slot.clone(),
            )
        };
        let dismiss = |mut view: TranscriptView| {
            view.handle_key(KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE));
            assert!(view.is_complete());
        };
        let held = std::sync::Arc::new(AssistantCell::from_markdown("first"));
        let cache = held.render_cache.lock().unwrap();
        dismiss(open(held.clone()));
        for text in ["second", "third", "fourth"] {
            let next = std::sync::Arc::new(AssistantCell::from_markdown(text));
            let released = std::sync::Arc::downgrade(&next);
            dismiss(open(next));
            assert!(
                released.upgrade().is_none(),
                "dismissed view retained {text}"
            );
        }
        drop(cache);
    }

    #[test]
    fn compact_history_remains_available_during_scrollback_layout() {
        let cell = std::sync::Arc::new(AssistantCell::from_markdown("ready tail"));
        let cache = cell.render_cache.lock().unwrap();
        let (send, receive) = std::sync::mpsc::channel();
        let preview = std::sync::Arc::clone(&cell);
        let worker = std::thread::spawn(move || {
            let (lines, _) = preview.compact_history_rows(80, 4);
            let _ = send.send(line_text(
                &lines.into_iter().map(|r| r.line).collect::<Vec<_>>(),
            ));
        });
        let result = receive.recv_timeout(std::time::Duration::from_secs(3));
        drop(cache);
        worker.join().unwrap();
        assert!(
            result
                .expect("preview waited for layout")
                .contains("ready tail")
        );
    }

    #[test]
    fn compact_history_bounds_one_long_fence_before_copying_prepared_rows() {
        let code = format!("{}  newest  value", "x".repeat(1_000_000));
        let cell = AssistantCell::from_markdown(format!("```\n{code}\n```"));
        cell.prepare_scrollback_layout(80);
        for budget in [4, 48] {
            let (rows, omitted) = cell.compact_history_rows(80, budget);
            assert!(omitted);
            assert!(rows.len() <= budget);
            assert!(rows.iter().all(|row| row.line.width() <= 80));
            let tail = rows
                .iter()
                .map(|row| row.line.to_string())
                .collect::<String>();
            assert!(tail.ends_with("  newest  value"));
            assert!(code.ends_with(&tail));
        }
        let (rows, _, complete) = cell.scrollback_rows_chunk(80, 0, usize::MAX);
        assert!(complete);
        assert!(rows.iter().any(|row| row.line.to_string().ends_with(&code)));
    }

    #[test]
    fn compact_history_preview_is_bounded_and_preserves_scrollback_layout() {
        let source = (0..1_200)
            .map(|index| format!("line-{index}"))
            .collect::<Vec<_>>()
            .join("\n\n");
        let cell = AssistantCell::from_markdown(source);

        let (lines, _) = cell.compact_history_rows(80, 4);
        assert!(lines.len() <= 4);
        assert!(
            line_text(&lines.into_iter().map(|r| r.line).collect::<Vec<_>>()).contains("line-1199")
        );
        assert!(
            !cell.has_scrollback_layout(80),
            "an unprepared preview synchronously built the full layout"
        );

        cell.prepare_scrollback_layout(80);
        let (lines, omitted) = cell.compact_history_rows(80, 4);
        assert!(omitted);
        assert!(lines.len() <= 4);
        assert!(
            line_text(&lines.into_iter().map(|r| r.line).collect::<Vec<_>>()).contains("line-1199")
        );

        let _ = cell.compact_history_rows(40, 4);
        assert!(
            cell.has_scrollback_layout(80),
            "the lightweight preview replaced the prepared width-80 layout"
        );
        assert!(
            !cell.has_scrollback_layout(40),
            "the lightweight preview synchronously prepared a width-40 layout"
        );
    }

    // ── Snapshots ────────────────────────────────────────────────

    #[test]
    fn snapshot_simple_paragraph_60() {
        let c = AssistantCell::from_markdown("Here is the plan:\n\n- step one\n- step two");
        crate::tui::testing::assert_tui_snapshot!("assistant_paragraph_60", render(&c, 60, 5));
    }

    #[test]
    fn snapshot_with_inline_code_60() {
        let c = AssistantCell::from_markdown("Use `cargo build` to compile the project.");
        crate::tui::testing::assert_tui_snapshot!("assistant_inline_code_60", render(&c, 60, 2));
    }

    #[test]
    fn snapshot_closed_think_then_body_60() {
        let c = AssistantCell::from_markdown(
            "<think>\nThe user is asking a question.\nI will answer briefly.\n</think>\n\nHello — happy to help.",
        );
        crate::tui::testing::assert_tui_snapshot!("assistant_think_closed_60", render(&c, 60, 3));
    }

    #[test]
    fn snapshot_streaming_think_preview_80() {
        let mut c = AssistantCell::new_streaming();
        c.push_delta("<think>\nFirst, let me think about the structure.\nActually, the user wants a concise answer.");
        // Height 4: header + 2 preview rows (under cap) + one spare
        // row. The preview no longer single-lines — it scrolls like
        // `ReasoningCell` — so both thinking rows must appear.
        crate::tui::testing::assert_tui_snapshot!(
            "assistant_think_streaming_80",
            render(&c, 80, 4)
        );
    }
}
