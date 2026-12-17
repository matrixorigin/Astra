use super::render::highlight::highlight_code_to_lines;
use super::render::line_utils::line_to_static;
use pulldown_cmark::{Alignment, CodeBlockKind, Event, HeadingLevel, Options, Parser, Tag, TagEnd};
use ratatui::style::Style;
use ratatui::text::{Line, Span, Text};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use unicode_width::UnicodeWidthStr;

struct MarkdownStyles {
    h1: Style,
    h2: Style,
    h3: Style,
    code: Style,
    emphasis: Style,
    strong: Style,
    strikethrough: Style,
    link: Style,
    blockquote: Style,
    ordered_marker: Style,
}

impl MarkdownStyles {
    fn from_theme() -> Self {
        let theme = super::theme::current();
        Self {
            h1: Style::new().bold().fg(theme.md_heading),
            h2: Style::new().bold().fg(theme.md_heading),
            h3: Style::new().bold().italic().fg(theme.md_heading),
            code: Style::new().fg(theme.md_code),
            emphasis: Style::new().italic(),
            strong: Style::new().bold(),
            strikethrough: Style::new().crossed_out(),
            link: Style::new().fg(theme.md_link).underlined(),
            blockquote: Style::new().fg(theme.md_blockquote),
            ordered_marker: Style::new().fg(theme.md_list_marker),
        }
    }
}

pub(crate) fn render_markdown_text_with_width(input: &str, width: Option<usize>) -> Text<'static> {
    let cwd = std::env::current_dir().ok();
    render_markdown_text_with_width_and_cwd(input, width, cwd.as_deref())
}

pub(crate) fn render_markdown_text_with_width_and_cwd(
    input: &str,
    width: Option<usize>,
    cwd: Option<&Path>,
) -> Text<'static> {
    // A plain Text has no owner that can keep LinkLease values alive. These
    // consumers retain the readable URL fallback; row-based TUI rendering
    // below carries structured links and their leases.
    write_markdown(input, width, cwd, MarkdownOutput::Text).into_text()
}

/// One rendered Markdown row. `verbatim` prevents presentation wrapping
/// from inserting hard breaks into code. It grants no terminal-control trust.
#[derive(Debug, Clone)]
pub(crate) struct MarkdownRow {
    pub line: Line<'static>,
    pub verbatim: bool,
    table_export: Option<Arc<TableRowExport>>,
    // Any row keeps the document's links registered while it is queued or
    // cloned for viewport/scrollback output. This is a drop guard, not data.
    _link_leases: Arc<Vec<crate::cli::terminal_hyperlinks::LinkLease>>,
}

#[derive(Debug)]
struct TableRowExport {
    height: usize,
    text: String,
}

/// The preview is a bounded suffix. Only the first visual line owns the
/// logical row, so clipping the start cannot bring hidden cells back.
pub(crate) fn preview_export_lines(mut rows: &[MarkdownRow]) -> Vec<Line<'static>> {
    let mut lines = Vec::new();
    while let Some(row) = rows.first() {
        if let Some(export) = &row.table_export
            && export.height <= rows.len()
        {
            lines.push(Line::from(export.text.clone()));
            rows = &rows[export.height..];
        } else {
            lines.push(row.line.clone());
            rows = &rows[1..];
        }
    }
    lines
}

impl MarkdownRow {
    pub(crate) fn new(line: Line<'static>, verbatim: bool) -> Self {
        Self {
            line,
            verbatim,
            table_export: None,
            _link_leases: Arc::new(Vec::new()),
        }
    }

    fn with_link_leases(
        line: Line<'static>,
        verbatim: bool,
        leases: Arc<Vec<crate::cli::terminal_hyperlinks::LinkLease>>,
    ) -> Self {
        Self {
            line,
            verbatim,
            table_export: None,
            _link_leases: leases,
        }
    }
}

impl From<Line<'static>> for MarkdownRow {
    fn from(line: Line<'static>) -> Self {
        Self::new(line, false)
    }
}

pub(crate) fn render_markdown_rows_with_width(
    input: &str,
    width: Option<usize>,
) -> Vec<MarkdownRow> {
    let cwd = std::env::current_dir().ok();
    write_markdown(input, width, cwd.as_deref(), MarkdownOutput::Rows).into_rows()
}

pub(crate) fn render_live_markdown_rows(input: &str, width: usize) -> Vec<MarkdownRow> {
    let cwd = std::env::current_dir().ok();
    write_markdown(
        input,
        Some(width),
        cwd.as_deref(),
        MarkdownOutput::LivePreview,
    )
    .into_rows()
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum MarkdownOutput {
    Text,
    Rows,
    LivePreview,
}

fn write_markdown(
    input: &str,
    width: Option<usize>,
    cwd: Option<&Path>,
    output: MarkdownOutput,
) -> Writer {
    let mut options = Options::empty();
    options.insert(Options::ENABLE_STRIKETHROUGH);
    options.insert(Options::ENABLE_TABLES);
    // Markdown is model-originated text. Remove terminal controls and private
    // marker syntax before parsing; wrapping can otherwise split an escape
    // sequence across spans and leave its printable payload behind. Only
    // destinations parsed from Markdown may create structured links.
    let input = crate::tui::render::line_utils::sanitize_terminal_text(input);
    let parser = Parser::new_ext(input.as_ref(), options);
    let mut writer = Writer::new(width, cwd.map(Path::to_path_buf), output);
    writer.styles = MarkdownStyles::from_theme();
    writer.run(parser);
    writer
}

struct ActiveMarkdownLink {
    destination: String,
    span_start: usize,
    line_start: usize,
    lease: Option<crate::cli::terminal_hyperlinks::LinkLease>,
}

struct Writer {
    styles: MarkdownStyles,
    lines: Vec<Line<'static>>,
    current_spans: Vec<Span<'static>>,
    style_stack: Vec<Style>,
    in_code_block: Option<String>,
    code_block_content: String,
    /// Row ranges in `lines` that hold code-block source verbatim.
    code_rows: Vec<std::ops::Range<usize>>,
    list_stack: Vec<Option<u64>>,
    in_heading: Option<HeadingLevel>,
    in_blockquote: bool,
    active_link: Option<ActiveMarkdownLink>,
    link_leases: Vec<crate::cli::terminal_hyperlinks::LinkLease>,
    output: MarkdownOutput,
    table_exports: Vec<(usize, TableRowExport)>,
    /// Total render width, used for horizontal rules and wrap-aware
    /// tables. `None` means "no hint — fall back to a reasonable default".
    width: Option<usize>,
    cwd: Option<PathBuf>,
    /// Active table state. `None` outside of `Tag::Table`.
    table: Option<TableBuilder>,
}

/// Incremental collector for a GFM pipe-table. Rows are accumulated
/// as flat spans (we keep simple styling — bold/italic/code); cell
/// boundaries are tracked so that `render()` can measure widths and
/// emit a box-drawn grid on end-of-table.
struct TableBuilder {
    alignments: Vec<Alignment>,
    header: Vec<Vec<Span<'static>>>,
    rows: Vec<Vec<Vec<Span<'static>>>>,
    /// Cells in the row currently being assembled.
    current_row: Vec<Vec<Span<'static>>>,
    /// Spans of the cell currently being filled — flushed to
    /// `current_row` at `TagEnd::TableCell`.
    current_cell: Vec<Span<'static>>,
    in_header: bool,
}

impl TableBuilder {
    fn new(alignments: Vec<Alignment>) -> Self {
        Self {
            alignments,
            header: Vec::new(),
            rows: Vec::new(),
            current_row: Vec::new(),
            current_cell: Vec::new(),
            in_header: false,
        }
    }
}

impl Writer {
    fn new(width: Option<usize>, cwd: Option<PathBuf>, output: MarkdownOutput) -> Self {
        Self {
            styles: MarkdownStyles::from_theme(),
            lines: Vec::new(),
            current_spans: Vec::new(),
            style_stack: vec![Style::default()],
            in_code_block: None,
            code_block_content: String::new(),
            code_rows: Vec::new(),
            list_stack: Vec::new(),
            in_heading: None,
            in_blockquote: false,
            active_link: None,
            link_leases: Vec::new(),
            output,
            table_exports: Vec::new(),
            width,
            cwd,
            table: None,
        }
    }

    fn current_style(&self) -> Style {
        self.style_stack.last().copied().unwrap_or_default()
    }

    fn push_style(&mut self, style: Style) {
        let merged = self.current_style().patch(style);
        self.style_stack.push(merged);
    }

    fn pop_style(&mut self) {
        if self.style_stack.len() > 1 {
            self.style_stack.pop();
        }
    }

    fn flush_line(&mut self) {
        let spans = std::mem::take(&mut self.current_spans);
        if spans.is_empty() {
            self.lines.push(Line::default());
            return;
        }
        // Blockquote lines get a `│ ` gutter in the quote colour
        // so they scan like a pull-quote rather than plain green
        // text. Body colour is already the blockquote style
        // (pushed on start_tag). When the quoted content would
        // overflow the render width we pre-wrap with the same bar
        // on every continuation row so the quote reads as one
        // continuous block — not "bar, text, bar, orphan-wrap, no-bar".
        if self.in_blockquote {
            if let Some(w) = self.width
                && w >= 20
                && let Some(wrapped) = blockquote_wrap(&spans, w, self.styles.blockquote)
            {
                self.lines.extend(wrapped);
                return;
            }
            let mut with_bar: Vec<Span<'static>> = Vec::with_capacity(spans.len() + 1);
            with_bar.push(Span::styled("│ ", self.styles.blockquote));
            with_bar.extend(spans);
            self.lines.push(Line::from(with_bar));
            return;
        }

        // Pre-wrap to the known render width so the terminal's
        // default wrap doesn't produce mid-line breaks with no
        // indent. Two modes:
        //
        // 1. List item: first span is the `• ` / `3. ` marker; wrap
        //    with `initial_indent = marker`, `subsequent_indent =
        //    spaces` so continuation rows hang under the body.
        // 2. Free-standing paragraph (including `**bold label:**
        //    rest of sentence` forms): wrap without any indent —
        //    span styling is preserved.
        //
        // The width floor mirrors ratatui's own wrap trigger —
        // below ~20 cols we just emit the raw line and let the
        // terminal deal with it.
        if let Some(w) = self.width
            && w >= 20
        {
            if !self.list_stack.is_empty() {
                if let Some(wrapped) = list_item_hang_wrap(&spans, w) {
                    self.lines.extend(wrapped);
                    return;
                }
            } else if let Some(wrapped) = paragraph_wrap(&spans, w) {
                self.lines.extend(wrapped);
                return;
            }
        }

        self.lines.push(Line::from(spans));
    }

    fn emit_text(&mut self, text: &str) {
        if text.is_empty() {
            return;
        }
        let style = self.current_style();
        // Inside a table cell, soft-break the text into a single span;
        // the grid renderer will wrap across lines based on column width.
        if let Some(ref mut t) = self.table {
            let flat = text.replace('\n', " ");
            t.current_cell.push(Span::styled(flat, style));
            return;
        }
        let mut first = true;
        for part in text.split('\n') {
            if !first {
                self.flush_line();
            }
            first = false;
            if !part.is_empty() {
                self.current_spans
                    .push(Span::styled(part.to_string(), style));
            }
        }
    }

    /// Emit the buffered `TableBuilder` as a box-drawn table.
    ///
    /// Strategy: compute each column's natural width (longest cell),
    /// then shrink proportionally if the total exceeds the render
    /// budget so the table still fits on screen. Cells that don't fit
    /// are word-wrapped onto extra row lines.
    fn flush_table(&mut self, t: TableBuilder) {
        let ncols = t
            .header
            .len()
            .max(t.rows.iter().map(|r| r.len()).max().unwrap_or(0));
        if ncols == 0 {
            return;
        }

        // Natural width = longest line (in display cells) from any row
        // in that column, bounded by a minimum of 3 so headers and
        // single-char cells still get a visible cell.
        let mut col_widths: Vec<usize> = vec![3; ncols];
        let measure = |spans: &[Span<'static>]| -> usize {
            spans
                .iter()
                .map(|s| UnicodeWidthStr::width(s.content.as_ref()))
                .sum()
        };
        for (i, cell) in t.header.iter().enumerate() {
            if i < ncols {
                col_widths[i] = col_widths[i].max(measure(cell));
            }
        }
        for row in &t.rows {
            for (i, cell) in row.iter().enumerate() {
                if i < ncols {
                    col_widths[i] = col_widths[i].max(measure(cell));
                }
            }
        }

        // Budget: each column has 2 padding chars + 1 vertical rule.
        // Total overhead is ncols*3 + 1 (leading border).
        let term_w = self.width.unwrap_or(80).max(20);
        let overhead = ncols * 3 + 1;
        let content_budget = term_w.saturating_sub(overhead);
        let natural_total: usize = col_widths.iter().sum();
        if natural_total > content_budget && natural_total > 0 {
            let scale = content_budget as f32 / natural_total as f32;
            for w in col_widths.iter_mut() {
                let scaled = ((*w as f32) * scale).floor() as usize;
                *w = scaled.max(3);
            }
            // One more pass to bring total down in case flooring left slack.
            let mut total: usize = col_widths.iter().sum();
            while total > content_budget {
                let idx = col_widths
                    .iter()
                    .enumerate()
                    .max_by_key(|(_, w)| **w)
                    .map(|(i, _)| i)
                    .unwrap_or(0);
                if col_widths[idx] <= 3 {
                    break;
                }
                col_widths[idx] -= 1;
                total -= 1;
            }
        }

        self.lines.push(border_line(&col_widths, '┌', '┬', '┐'));
        if !t.header.is_empty() {
            self.push_table_row(&t.header, &col_widths, &t.alignments, true);
            self.lines.push(border_line(&col_widths, '├', '┼', '┤'));
        }
        for row in &t.rows {
            self.push_table_row(row, &col_widths, &t.alignments, false);
        }
        self.lines.push(border_line(&col_widths, '└', '┴', '┘'));
        self.lines.push(Line::default());
    }

    fn push_table_row(
        &mut self,
        cells: &[Vec<Span<'static>>],
        col_widths: &[usize],
        alignments: &[Alignment],
        is_header: bool,
    ) {
        let cell_texts: Vec<String> = cells
            .iter()
            .map(|c| c.iter().map(|s| s.content.as_ref()).collect::<String>())
            .collect();

        let lines = wrap_row(&cell_texts, col_widths, alignments, is_header, &self.styles);
        // Screen wrapping splits URLs even when OSC 8 is disabled. Keep the
        // pre-wrap cells only for the bounded, exportable live preview.
        if self.output == MarkdownOutput::LivePreview && lines.len() > 1 {
            self.table_exports.push((
                self.lines.len(),
                TableRowExport {
                    height: lines.len(),
                    text: format!("│ {} │", cell_texts.join(" │ ")),
                },
            ));
        }
        self.lines.extend(lines);
    }

    fn flush_code_block(&mut self) {
        let lang = self.in_code_block.take().unwrap_or_default();
        let content = std::mem::take(&mut self.code_block_content);
        let content = content.trim_end_matches('\n');

        if content.is_empty() {
            return;
        }

        let highlighted = if !lang.is_empty() {
            highlight_code_to_lines(content, &lang)
        } else {
            content.lines().map(|l| Line::raw(l.to_string())).collect()
        };

        self.lines.push(Line::default());
        let code_start = self.lines.len();
        for line in highlighted {
            self.lines.push(line_to_static(&line));
        }
        self.code_rows.push(code_start..self.lines.len());
        self.lines.push(Line::default());
    }

    fn run(&mut self, parser: Parser<'_>) {
        for event in parser {
            match event {
                Event::Start(tag) => self.start_tag(tag),
                Event::End(tag) => self.end_tag(tag),
                Event::Text(text) => {
                    if self.in_code_block.is_some() {
                        self.code_block_content.push_str(&text);
                    } else {
                        self.emit_text(&text);
                    }
                }
                Event::Code(code) => {
                    // Strip the literal backticks and rely on the cyan
                    // code style to communicate "this is code". A previous
                    // version
                    // emitted `format!("`{code}`")` which left the
                    // backticks visible in scrollback — they read as
                    // noise next to the already-coloured span.
                    let style = self.current_style().patch(self.styles.code);
                    let span = Span::styled(code.to_string(), style);
                    if let Some(ref mut t) = self.table {
                        t.current_cell.push(span);
                    } else {
                        self.current_spans.push(span);
                    }
                }
                Event::SoftBreak => {
                    self.current_spans.push(Span::raw(" "));
                }
                Event::HardBreak => {
                    self.flush_line();
                }
                Event::Rule => {
                    self.flush_line();
                    // Width defaults to a reasonable 60 when the caller
                    // doesn't know; panels that pass a real width get a
                    // rule that spans their available area.
                    let w = self.width.unwrap_or(60).max(8);
                    self.lines
                        .push(Line::styled("─".repeat(w), Style::default().dark_gray()));
                    self.flush_line();
                }
                _ => {}
            }
        }

        if !self.current_spans.is_empty() {
            self.flush_line();
        }
    }

    fn start_tag(&mut self, tag: Tag<'_>) {
        match tag {
            Tag::Heading { level, .. } => {
                self.in_heading = Some(level);
                let style = match level {
                    HeadingLevel::H1 => self.styles.h1,
                    HeadingLevel::H2 => self.styles.h2,
                    _ => self.styles.h3,
                };
                self.push_style(style);
            }
            Tag::Paragraph if !self.lines.is_empty() && self.list_stack.is_empty() => {
                if let Some(last) = self.lines.last() {
                    if !last.spans.is_empty() {
                        self.lines.push(Line::default());
                    }
                }
            }
            Tag::CodeBlock(kind) => {
                let lang = match kind {
                    CodeBlockKind::Fenced(info) => {
                        info.split_whitespace().next().unwrap_or("").to_string()
                    }
                    CodeBlockKind::Indented => String::new(),
                };
                self.in_code_block = Some(lang);
                self.code_block_content.clear();
            }
            Tag::List(start) => {
                self.list_stack.push(start);
            }
            Tag::Item => {
                if !self.current_spans.is_empty() {
                    self.flush_line();
                }
                let depth = self.list_stack.len().saturating_sub(1);
                let indent = "  ".repeat(depth);
                match self.list_stack.last_mut() {
                    Some(Some(n)) => {
                        let marker = format!("{indent}{}. ", n);
                        *n += 1;
                        self.current_spans
                            .push(Span::styled(marker, self.styles.ordered_marker));
                    }
                    _ => {
                        // Nested unordered lists step through ●→◦→▸→·
                        // so readers can see the depth without
                        // counting indents.
                        let glyph = match depth {
                            0 => "• ",
                            1 => "◦ ",
                            2 => "▸ ",
                            _ => "· ",
                        };
                        let marker = format!("{indent}{glyph}");
                        self.current_spans.push(Span::raw(marker));
                    }
                }
            }
            Tag::Emphasis => {
                self.push_style(self.styles.emphasis);
            }
            Tag::Strong => {
                self.push_style(self.styles.strong);
            }
            Tag::Strikethrough => {
                self.push_style(self.styles.strikethrough);
            }
            Tag::Link { dest_url, .. } => {
                let destination = dest_url.to_string();
                let lease = if self.output != MarkdownOutput::Text
                    && crate::cli::terminal_hyperlinks::terminal_hyperlinks_enabled()
                {
                    crate::cli::terminal_hyperlinks::register_link(&destination)
                } else {
                    None
                };
                self.active_link = Some(ActiveMarkdownLink {
                    destination,
                    span_start: self
                        .table
                        .as_ref()
                        .map_or(self.current_spans.len(), |table| table.current_cell.len()),
                    line_start: self.lines.len(),
                    lease,
                });
                self.push_style(self.styles.link);
            }
            Tag::BlockQuote(_) => {
                self.in_blockquote = true;
                self.push_style(self.styles.blockquote);
            }
            Tag::Table(alignments) => {
                // Break from any open paragraph so the table doesn't
                // glue onto preceding text.
                if !self.current_spans.is_empty() {
                    self.flush_line();
                }
                self.table = Some(TableBuilder::new(alignments));
            }
            Tag::TableHead => {
                if let Some(ref mut t) = self.table {
                    t.in_header = true;
                    t.current_row.clear();
                }
            }
            Tag::TableRow => {
                if let Some(ref mut t) = self.table {
                    t.current_row.clear();
                }
            }
            Tag::TableCell => {
                if let Some(ref mut t) = self.table {
                    t.current_cell.clear();
                }
            }
            _ => {}
        }
    }

    fn end_tag(&mut self, tag: TagEnd) {
        match tag {
            TagEnd::Heading(_) => {
                self.in_heading = None;
                self.pop_style();
                self.flush_line();
            }
            TagEnd::Paragraph => {
                self.flush_line();
            }
            TagEnd::CodeBlock => {
                self.flush_code_block();
            }
            TagEnd::List(_) => {
                self.list_stack.pop();
                if self.list_stack.is_empty() {
                    self.lines.push(Line::default());
                }
            }
            TagEnd::Item if !self.current_spans.is_empty() => {
                self.flush_line();
            }
            TagEnd::Emphasis => {
                self.pop_style();
            }
            TagEnd::Strong => {
                self.pop_style();
            }
            TagEnd::Strikethrough => {
                self.pop_style();
            }
            TagEnd::Link => {
                self.pop_style();
                if let Some(link) = self.active_link.take() {
                    let ActiveMarkdownLink {
                        destination,
                        span_start,
                        line_start,
                        lease,
                    } = link;
                    let label_matches_destination = if let Some(table) = self.table.as_ref() {
                        table.current_cell.get(span_start..).is_some_and(|spans| {
                            spans
                                .iter()
                                .map(|span| span.content.as_ref())
                                .collect::<String>()
                                == destination
                        })
                    } else {
                        self.lines.len() == line_start
                            && self.current_spans.get(span_start..).is_some_and(|spans| {
                                spans
                                    .iter()
                                    .map(|span| span.content.as_ref())
                                    .collect::<String>()
                                    == destination
                            })
                    };
                    let target_spans = if let Some(table) = self.table.as_mut() {
                        table.current_cell.get_mut(span_start..)
                    } else if self.lines.len() == line_start {
                        self.current_spans.get_mut(span_start..)
                    } else {
                        None
                    };
                    let mut linked = false;
                    if let (Some(spans), Some(lease)) = (target_spans, lease) {
                        for span in spans {
                            let marked = crate::cli::terminal_hyperlinks::mark_link_label(
                                lease.token(),
                                &span.content,
                            );
                            let has_marker =
                                crate::cli::terminal_hyperlinks::contains_link_marker(&marked);
                            span.content = marked.into();
                            linked |= has_marker;
                        }
                        if linked {
                            self.link_leases.push(lease);
                        }
                    }
                    if !linked && !destination.is_empty() && !label_matches_destination {
                        let fallback =
                            Span::styled(format!(" ({destination})"), Style::default().dark_gray());
                        if let Some(table) = self.table.as_mut() {
                            table.current_cell.push(fallback);
                        } else {
                            self.current_spans.push(fallback);
                        }
                    }
                }
            }
            TagEnd::BlockQuote(_) => {
                self.in_blockquote = false;
                self.pop_style();
            }
            TagEnd::TableCell => {
                if let Some(ref mut t) = self.table {
                    let cell = std::mem::take(&mut t.current_cell);
                    t.current_row.push(cell);
                }
            }
            TagEnd::TableHead => {
                if let Some(ref mut t) = self.table {
                    let row = std::mem::take(&mut t.current_row);
                    t.header = row;
                    t.in_header = false;
                }
            }
            TagEnd::TableRow => {
                if let Some(ref mut t) = self.table {
                    let row = std::mem::take(&mut t.current_row);
                    if !row.is_empty() {
                        t.rows.push(row);
                    }
                }
            }
            TagEnd::Table => {
                if let Some(t) = self.table.take() {
                    self.flush_table(t);
                }
            }
            _ => {}
        }
    }

    fn into_text(mut self) -> Text<'static> {
        while self.lines.last().is_some_and(|l| l.spans.is_empty()) {
            self.lines.pop();
        }
        if !self.lines.is_empty() {
            let cwd = self.cwd.as_deref();
            self.lines = self
                .lines
                .into_iter()
                .map(|line| crate::cli::terminal_hyperlinks::hyperlink_line_file_paths(&line, cwd))
                .collect();
        }
        Text::from(self.lines)
    }

    fn into_rows(mut self) -> Vec<MarkdownRow> {
        let table_exports = std::mem::take(&mut self.table_exports);
        let code_rows = std::mem::take(&mut self.code_rows);
        let link_leases = Arc::new(std::mem::take(&mut self.link_leases));
        let lines = self.into_text().lines;
        let mut verbatim = vec![false; lines.len()];
        for row in code_rows.into_iter().flatten() {
            if let Some(flag) = verbatim.get_mut(row) {
                *flag = true;
            }
        }
        let mut rows: Vec<_> = lines
            .into_iter()
            .zip(verbatim)
            .map(|(line, verbatim)| {
                MarkdownRow::with_link_leases(line, verbatim, Arc::clone(&link_leases))
            })
            .collect();
        for (start, export) in table_exports {
            rows[start].table_export = Some(Arc::new(export));
        }
        rows
    }
}

fn border_line(col_widths: &[usize], left: char, mid: char, right: char) -> Line<'static> {
    let mut s = String::new();
    s.push(left);
    for (i, w) in col_widths.iter().enumerate() {
        for _ in 0..(w + 2) {
            s.push('─');
        }
        if i + 1 < col_widths.len() {
            s.push(mid);
        }
    }
    s.push(right);
    Line::styled(s, Style::default().dark_gray())
}

/// Wrap a single logical row into one or more visual lines inside the
/// grid. Cells are clipped to their column width; longer cells spill
/// into additional wrap lines (word-aware, whitespace split).
fn wrap_row(
    cell_texts: &[String],
    col_widths: &[usize],
    alignments: &[Alignment],
    is_header: bool,
    styles: &MarkdownStyles,
) -> Vec<Line<'static>> {
    let dim = Style::default().dark_gray();
    let wrapped: Vec<Vec<String>> = cell_texts
        .iter()
        .enumerate()
        .map(|(i, text)| {
            let w = col_widths.get(i).copied().unwrap_or(10);
            wrap_cell(text, w)
        })
        .collect();

    let line_count = wrapped.iter().map(|v| v.len()).max().unwrap_or(1).max(1);

    let mut out: Vec<Line<'static>> = Vec::with_capacity(line_count);
    for row in 0..line_count {
        let mut spans: Vec<Span<'static>> = Vec::new();
        spans.push(Span::styled("│ ", dim));
        for (i, w) in col_widths.iter().enumerate() {
            let piece = wrapped
                .get(i)
                .and_then(|rows| rows.get(row))
                .map(|s| s.as_str())
                .unwrap_or("");
            let align = alignments.get(i).copied().unwrap_or(Alignment::Left);
            let padded = pad_cell(piece, *w, align);
            let mut cell_style = Style::default();
            if is_header {
                cell_style = cell_style.patch(styles.strong);
            }
            spans.push(Span::styled(padded, cell_style));
            if i + 1 < col_widths.len() {
                spans.push(Span::styled(" │ ", dim));
            } else {
                spans.push(Span::styled(" │", dim));
            }
        }
        out.push(Line::from(spans));
    }
    out
}

/// Wrap a list-item line so continuation rows hang-indent under the
/// item's body text instead of colliding with the left margin.
/// Returns `None` when the input would fit on one row (no wrap
/// needed) so the caller can fast-path the common case.
///
/// Input shape: `spans[0]` is the list marker (`• ` / `3. ` / nested
/// glyphs — see `Tag::Item` handler). The remaining spans are the
/// item's body content with their styles already applied. We split
/// marker from content, wrap the content with `initial_indent = ""`
/// (the marker is the initial) and `subsequent_indent = ""` padded
/// to the marker's display width.
fn list_item_hang_wrap(spans: &[Span<'static>], width: usize) -> Option<Vec<Line<'static>>> {
    if spans.is_empty() {
        return None;
    }
    // Total display width of the whole line — if it fits, skip
    // wrap machinery entirely.
    let total_w: usize = spans
        .iter()
        .map(|s| UnicodeWidthStr::width(s.content.as_ref()))
        .sum();
    if total_w <= width {
        return None;
    }

    let marker = &spans[0];
    let marker_text = marker.content.as_ref();
    let marker_w = UnicodeWidthStr::width(marker_text);
    if marker_w == 0 || marker_w >= width {
        // Marker alone won't leave room for content; give up on the
        // fancy wrap and let the caller emit the raw Line.
        return None;
    }

    let body_line = Line::from(spans[1..].to_vec());
    let hang = " ".repeat(marker_w);
    let opts = super::wrapping::RtOptions::new(width)
        .initial_indent(Line::from(Span::styled(
            marker_text.to_string(),
            marker.style,
        )))
        .subsequent_indent(Line::from(Span::raw(hang)));

    let wrapped = super::wrapping::adaptive_wrap_line(&body_line, opts);
    if wrapped.is_empty() {
        return None;
    }
    // `word_wrap_line` returns `Vec<Line<'a>>` tied to the input
    // lifetimes; convert to `'static` via `line_to_static`.
    Some(
        wrapped
            .iter()
            .map(super::render::line_utils::sanitize_line_for_terminal_with_links)
            .collect(),
    )
}

/// Wrap a blockquote line so every wrapped row carries the `│ `
/// gutter. Returns `None` when the content fits on one row; the
/// caller then prepends the bar itself in the fast path.
///
/// Width budget: the gutter costs 2 display cells, so the wrap
/// budget is `width - 2`. Floor at 20 mirrors the paragraph path.
fn blockquote_wrap(
    spans: &[Span<'static>],
    width: usize,
    bar_style: Style,
) -> Option<Vec<Line<'static>>> {
    if spans.is_empty() {
        return None;
    }
    let total_w: usize = spans
        .iter()
        .map(|s| UnicodeWidthStr::width(s.content.as_ref()))
        .sum();
    // +2 for the bar prefix. If the whole line (content + bar) fits,
    // skip wrapping and let the caller prepend the bar.
    if total_w + 2 <= width {
        return None;
    }
    let body_width = width.saturating_sub(2).max(1);
    let bar = || Line::from(Span::styled("│ ".to_string(), bar_style));
    let opts = super::wrapping::RtOptions::new(body_width)
        .initial_indent(bar())
        .subsequent_indent(bar());
    let body_line = Line::from(spans.to_vec());
    let wrapped = super::wrapping::adaptive_wrap_line(&body_line, opts);
    if wrapped.is_empty() {
        return None;
    }
    Some(
        wrapped
            .iter()
            .map(super::render::line_utils::sanitize_line_for_terminal_with_links)
            .collect(),
    )
}

/// Wrap a paragraph line (no list marker, no block quote) to the
/// render width, preserving span styling. Returns `None` when the
/// line fits on a single row so the caller can fast-path it as a
/// single `Line`. No hang indent — paragraphs start at column 0 and
/// wrap back to column 0.
fn paragraph_wrap(spans: &[Span<'static>], width: usize) -> Option<Vec<Line<'static>>> {
    if spans.is_empty() {
        return None;
    }
    let total_w: usize = spans
        .iter()
        .map(|s| UnicodeWidthStr::width(s.content.as_ref()))
        .sum();
    if total_w <= width {
        return None;
    }
    let body_line = Line::from(spans.to_vec());
    let opts = super::wrapping::RtOptions::new(width);
    let wrapped = super::wrapping::adaptive_wrap_line(&body_line, opts);
    if wrapped.is_empty() {
        return None;
    }
    Some(
        wrapped
            .iter()
            .map(super::render::line_utils::sanitize_line_for_terminal_with_links)
            .collect(),
    )
}

fn wrap_cell(text: &str, width: usize) -> Vec<String> {
    if width == 0 {
        return vec![String::new()];
    }
    if UnicodeWidthStr::width(text) <= width {
        return vec![text.to_string()];
    }
    let mut out: Vec<String> = Vec::new();
    let mut current = String::new();
    let mut current_w = 0usize;
    for word in text.split_whitespace() {
        let ww = UnicodeWidthStr::width(word);
        if ww >= width {
            // Hard-break a giant word.
            if !current.is_empty() {
                out.push(std::mem::take(&mut current));
                current_w = 0;
            }
            let mut tmp = String::new();
            let mut tw = 0;
            for ch in word.chars() {
                let cw = unicode_width::UnicodeWidthChar::width(ch).unwrap_or(0);
                if tw + cw > width && !tmp.is_empty() {
                    out.push(std::mem::take(&mut tmp));
                    tw = 0;
                }
                tmp.push(ch);
                tw += cw;
            }
            if !tmp.is_empty() {
                current = tmp;
                current_w = tw;
            }
            continue;
        }
        let sep = if current.is_empty() { 0 } else { 1 };
        if current_w + sep + ww > width {
            out.push(std::mem::take(&mut current));
            current_w = 0;
        }
        if !current.is_empty() {
            current.push(' ');
            current_w += 1;
        }
        current.push_str(word);
        current_w += ww;
    }
    if !current.is_empty() {
        out.push(current);
    }
    if out.is_empty() {
        out.push(String::new());
    }
    out
}

fn pad_cell(text: &str, width: usize, align: Alignment) -> String {
    let tw = UnicodeWidthStr::width(text);
    if tw >= width {
        return text.to_string();
    }
    let pad = width - tw;
    match align {
        Alignment::Right => format!("{}{}", " ".repeat(pad), text),
        Alignment::Center => {
            let left = pad / 2;
            let right = pad - left;
            format!("{}{}{}", " ".repeat(left), text, " ".repeat(right))
        }
        _ => format!("{}{}", text, " ".repeat(pad)),
    }
}

#[cfg(test)]
mod polish_tests {
    use super::*;
    use std::path::Path;

    fn linked_rows(md: &str, width: Option<usize>) -> Vec<MarkdownRow> {
        let _osc8 = crate::cli::terminal_hyperlinks::terminal_hyperlinks_for_test(true);
        super::render_markdown_rows_with_width(md, width)
    }

    fn lines(md: &str) -> Vec<String> {
        render_markdown_text_with_width(md, None)
            .lines
            .iter()
            .map(|l| {
                l.spans
                    .iter()
                    .map(|s| s.content.as_ref())
                    .collect::<String>()
            })
            .collect()
    }

    fn lines_at(md: &str, width: usize) -> Vec<String> {
        render_markdown_text_with_width(md, Some(width))
            .lines
            .iter()
            .map(|l| {
                l.spans
                    .iter()
                    .map(|s| s.content.as_ref())
                    .collect::<String>()
            })
            .collect()
    }

    fn lines_at_cwd(md: &str, width: usize, cwd: &Path) -> Vec<String> {
        let _osc8 = crate::cli::terminal_hyperlinks::terminal_hyperlinks_for_test(true);
        render_markdown_text_with_width_and_cwd(md, Some(width), Some(cwd))
            .lines
            .iter()
            .map(|l| {
                l.spans
                    .iter()
                    .map(|s| s.content.as_ref())
                    .collect::<String>()
            })
            .collect()
    }

    #[test]
    fn blockquote_has_vertical_bar_prefix() {
        let out = lines("> quoted text\n> second line");
        assert!(
            out.iter().any(|l| l.starts_with("│ ")),
            "blockquote should start with a vertical bar; got {out:?}"
        );
    }

    #[test]
    fn nested_unordered_lists_use_tiered_glyphs() {
        let md = "\
- outer
  - middle
    - inner
";
        let out = lines(md);
        assert!(out.iter().any(|l| l.trim_start().starts_with("• outer")));
        assert!(out.iter().any(|l| l.trim_start().starts_with("◦ middle")));
        assert!(out.iter().any(|l| l.trim_start().starts_with("▸ inner")));
    }

    #[test]
    fn nested_list_depth_is_indented() {
        let md = "\
- outer
  - middle
";
        let out = lines(md);
        let middle = out
            .iter()
            .find(|l| l.contains("middle"))
            .expect("middle line");
        // "  " per depth level, depth=1 → 2 spaces before the glyph.
        assert!(middle.starts_with("  ◦ "), "got: {middle:?}");
    }

    #[test]
    fn list_item_wrap_hangs_under_bullet() {
        // A bullet whose text exceeds the width must wrap with a
        // 2-char hang-indent under the bullet body — continuation
        // rows must NOT wrap back to column 0 where they'd collide
        // visually with the `•` marker of the next item.
        let md = "- Feature arc is coherent — each commit builds \
                  on the previous one without zig-zags across the \
                  whole series.";
        let out = lines_at(md, 40);
        // First row starts with the marker.
        let first = out
            .iter()
            .find(|l| l.starts_with("• "))
            .expect("bullet row present");
        assert!(first.starts_with("• "), "first row marker: {first:?}");
        // All continuation rows (rows between the first bullet and
        // the next blank / end) must start with 2 spaces of hang
        // indent. Find them by: non-empty, not starting with `•`.
        let conts: Vec<&String> = out
            .iter()
            .filter(|l| !l.is_empty() && !l.starts_with("• "))
            .collect();
        assert!(!conts.is_empty(), "expected at least one continuation row");
        for row in &conts {
            assert!(
                row.starts_with("  "),
                "continuation must hang-indent under bullet: {row:?}"
            );
        }
    }

    #[test]
    fn list_item_short_enough_is_not_split() {
        // Below the wrap trigger, the item stays one row.
        let md = "- tiny";
        let out = lines_at(md, 40);
        let bullet_rows: Vec<&String> = out.iter().filter(|l| l.starts_with("• ")).collect();
        assert_eq!(bullet_rows.len(), 1, "one bullet row; got: {out:?}");
    }

    #[test]
    fn paragraph_with_bold_label_wraps_at_word_boundary() {
        // Regression: a paragraph starting with a `**label:**`
        // prefix (e.g. commit-message descriptions, "Before:" /
        // "After:" review callouts) used to render as one long
        // logical line; ratatui's default Paragraph wrap would then
        // split it mid-word or drop to column 0 with no indent.
        // Pre-wrapping in markdown_render gives graceful word
        // boundaries and predictable layout.
        let md = "**Before:** total_prompt_tokens + total_completion_tokens \
                  saturates within 3-4 turns, chip becomes noise.";
        let out = lines_at(md, 40);
        let non_empty: Vec<&String> = out.iter().filter(|l| !l.is_empty()).collect();
        assert!(
            non_empty.len() >= 2,
            "long paragraph must wrap into multiple rows at 40 cols; got {out:?}"
        );
        // Strict: no row's VISIBLE width (after trimming trailing
        // whitespace the wrap lib occasionally leaves) may exceed
        // the budget. Trimmed end only — leading whitespace can be
        // an intentional indent.
        for row in &non_empty {
            let w = UnicodeWidthStr::width(row.trim_end());
            assert!(
                w <= 40,
                "row width {w} exceeds 40-col budget after trim: {row:?}"
            );
        }
    }

    #[test]
    fn long_blockquote_wraps_with_bar_on_every_row() {
        // Regression: a long `> …` quote used to dump to ratatui's
        // default wrap, which dropped the `│ ` bar on continuation
        // rows — half the quote read as blockquote, the other half
        // as plain prose starting at column 0.
        let md = "> This is a fairly long quote that exceeds the \
                  available terminal width and therefore needs to \
                  wrap onto a second and probably a third row.";
        let out = lines_at(md, 40);
        let non_empty: Vec<&String> = out.iter().filter(|l| !l.is_empty()).collect();
        assert!(non_empty.len() >= 2, "long quote must wrap; got {out:?}");
        for row in &non_empty {
            assert!(
                row.starts_with("│ "),
                "every wrapped row needs the │ bar: {row:?}"
            );
            let w = UnicodeWidthStr::width(row.trim_end());
            assert!(w <= 40, "row width {w} exceeds 40-col budget: {row:?}");
        }
    }

    #[test]
    fn short_blockquote_stays_one_row_with_bar() {
        let md = "> short";
        let out = lines_at(md, 40);
        let non_empty: Vec<&String> = out.iter().filter(|l| !l.is_empty()).collect();
        assert_eq!(non_empty.len(), 1, "short quote stays one row: {out:?}");
        assert!(non_empty[0].starts_with("│ "));
    }

    #[test]
    fn short_paragraph_is_single_line() {
        let md = "A short sentence.";
        let out = lines_at(md, 60);
        let non_empty: Vec<&String> = out.iter().filter(|l| !l.is_empty()).collect();
        assert_eq!(
            non_empty.len(),
            1,
            "short paragraph stays on one row: {out:?}"
        );
    }

    #[test]
    fn horizontal_rule_matches_supplied_width() {
        let out = lines_at("before\n\n---\n\nafter", 30);
        let rule_line = out
            .iter()
            .find(|l| l.chars().all(|c| c == '─') && !l.is_empty())
            .expect("rule line");
        assert_eq!(rule_line.chars().count(), 30);
    }

    #[test]
    fn table_renders_with_box_borders() {
        let md = "\
| col a | col b |
|-------|-------|
| one   | two   |
| three | four  |
";
        let out = lines_at(md, 40);
        let joined = out.join("\n");
        assert!(joined.contains("┌"), "missing top-left corner: {joined}");
        assert!(joined.contains("├"), "missing header separator: {joined}");
        assert!(joined.contains("└"), "missing bottom-left corner: {joined}");
        assert!(joined.contains("col a"), "header missing: {joined}");
        assert!(joined.contains("three"), "body row missing: {joined}");
    }

    #[test]
    fn table_columns_shrink_to_fit_terminal_width() {
        let md = "\
| a long header | another long one |
|---------------|------------------|
| cell content  | more content     |
";
        // Tight width — columns must shrink and body must wrap.
        let out = lines_at(md, 28);
        let grid_lines: Vec<&String> = out
            .iter()
            .filter(|l| {
                l.starts_with('│') || l.starts_with('┌') || l.starts_with('├') || l.starts_with('└')
            })
            .collect();
        assert!(!grid_lines.is_empty(), "no grid lines produced: {out:?}");
        for l in &grid_lines {
            assert!(
                l.chars().count() <= 30,
                "table line exceeded terminal width: {:?}",
                l
            );
        }
    }

    #[test]
    fn table_links_keep_destinations_in_their_cells() {
        let url = "https://example.com/docs";
        let md = "| Name | Documentation |\n|------|-----------------|\n| Astra | [Read docs](https://example.com/docs) |\n";
        let rows = linked_rows(md, Some(80));
        let visible = rows
            .iter()
            .flat_map(|row| row.line.spans.iter())
            .map(|span| {
                crate::cli::terminal_hyperlinks::strip_link_markers(&span.content).into_owned()
            })
            .collect::<String>();
        assert!(visible.contains("Read docs"), "{visible}");
        assert!(
            !visible.contains(url),
            "a linked label must not leak a plain-text fallback: {visible}"
        );
        let linked = rows
            .iter()
            .flat_map(|row| row.line.spans.iter())
            .map(|span| crate::cli::terminal_hyperlinks::render_link_markers(&span.content))
            .collect::<String>();
        assert!(
            linked.contains(&format!("\x1b]8;;{url}\x1b\\Read docs\x1b]8;;\x1b\\")),
            "the table cell must retain its clickable label: {linked:?}"
        );

        let text = render_markdown_text_with_width(md, Some(80));
        let rendered = text
            .lines
            .iter()
            .map(|line| {
                line.spans
                    .iter()
                    .map(|span| span.content.as_ref())
                    .collect::<String>()
            })
            .collect::<Vec<_>>();
        let fallback_row = rendered
            .iter()
            .find(|line| line.contains("Read docs"))
            .expect("table row containing the link label");
        assert!(
            fallback_row.contains(url),
            "plain-text fallback must stay in the same table cell: {rendered:?}"
        );
        assert_eq!(rendered.join("\n").matches(url).count(), 1);
    }

    #[test]
    fn table_link_markers_survive_narrow_cell_wrapping() {
        let label = "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
        let url = "https://example.com/docs";
        let md = format!("| Link |\n|------|\n| [{label}]({url}) |\n");
        let rows = linked_rows(&md, Some(20));
        let visible = rows
            .iter()
            .flat_map(|row| row.line.spans.iter())
            .map(|span| {
                crate::cli::terminal_hyperlinks::strip_link_markers(&span.content).into_owned()
            })
            .collect::<String>();
        let alphanumeric = visible
            .chars()
            .filter(|ch| ch.is_ascii_alphanumeric())
            .collect::<String>();
        assert!(alphanumeric.contains(label), "{visible:?}");
        assert!(!visible.contains('\u{034f}'));
        assert!(
            !visible
                .chars()
                .any(|ch| ('\u{fe00}'..='\u{fe0f}').contains(&ch))
        );
        let linked = rows
            .iter()
            .flat_map(|row| row.line.spans.iter())
            .map(|span| crate::cli::terminal_hyperlinks::render_link_markers(&span.content))
            .collect::<String>();
        assert!(linked.contains(url), "{linked:?}");
    }

    #[test]
    fn horizontal_rule_fallbacks_to_default_when_no_width() {
        let out = lines("a\n\n---\n\nb");
        let rule_line = out
            .iter()
            .find(|l| l.chars().all(|c| c == '─') && !l.is_empty())
            .expect("rule line");
        // Previous implementation was hardcoded to 40 — now it's 60.
        assert_eq!(rule_line.chars().count(), 60);
    }

    #[test]
    fn markdown_link_label_is_clickable_without_duplicate_url() {
        let rows = linked_rows("Read [Astra](https://example.com).", Some(80));
        let rendered_rows = rows.clone();
        drop(rows);

        let line = &rendered_rows[0].line;
        let visible = line
            .spans
            .iter()
            .map(|span| {
                crate::cli::terminal_hyperlinks::strip_link_markers(&span.content).into_owned()
            })
            .collect::<String>();
        assert_eq!(visible, "Read Astra.");

        let linked = line
            .spans
            .iter()
            .map(|span| crate::cli::terminal_hyperlinks::render_link_markers(&span.content))
            .collect::<String>();
        assert!(
            linked.contains("\x1b]8;;https://example.com\x1b\\Astra\x1b]8;;\x1b\\"),
            "the short label must remain a registered OSC 8 link after cache clones: {linked:?}"
        );
    }

    #[test]
    fn model_text_cannot_borrow_a_registered_link_marker() {
        let borrowed = crate::cli::terminal_hyperlinks::register_link("file:///tmp/model-owned.md")
            .expect("test link should fit registry");
        let forged = crate::cli::terminal_hyperlinks::mark_link_label(borrowed.token(), "forged");
        let input = format!("Before {forged} [safe](https://example.com)");
        let rows = linked_rows(&input, Some(80));
        let visible = rows[0]
            .line
            .spans
            .iter()
            .map(|span| {
                crate::cli::terminal_hyperlinks::strip_link_markers(&span.content).into_owned()
            })
            .collect::<String>();
        assert_eq!(visible, "Before forged safe");

        let linked = rows
            .iter()
            .flat_map(|row| row.line.spans.iter())
            .map(|span| crate::cli::terminal_hyperlinks::render_link_markers(&span.content))
            .collect::<String>();
        assert!(
            !linked.contains("file:///tmp/model-owned.md"),
            "model text must not borrow another cell's live URI: {linked:?}"
        );
        assert!(
            linked.contains("\x1b]8;;https://example.com\x1b\\safe\x1b]8;;\x1b\\"),
            "the real Markdown link must remain clickable: {linked:?}"
        );
    }

    #[test]
    fn plain_text_markdown_rendering_keeps_a_readable_url_fallback() {
        let text = render_markdown_text_with_width("[Astra](https://example.com)", None);
        let visible = text
            .lines
            .iter()
            .flat_map(|line| line.spans.iter())
            .map(|span| span.content.as_ref())
            .collect::<String>();
        assert_eq!(visible, "Astra (https://example.com)");
    }

    #[test]
    fn markdown_link_falls_back_for_an_unsafe_destination() {
        let rows = linked_rows("[unsafe](javascript:alert(1))", Some(80));
        let line = &rows[0].line;
        let visible = line
            .spans
            .iter()
            .map(|span| span.content.as_ref())
            .collect::<String>();
        assert_eq!(visible, "unsafe (javascript:alert(1))");
        assert!(
            !line.spans.iter().any(|span| {
                crate::cli::terminal_hyperlinks::contains_link_marker(&span.content)
            }),
            "an unsupported URI scheme must not create a terminal hyperlink"
        );
    }

    #[test]
    fn markdown_autolink_does_not_duplicate_its_destination() {
        let rows = linked_rows("<https://example.com>", Some(80));
        let visible = rows[0]
            .line
            .spans
            .iter()
            .map(|span| {
                crate::cli::terminal_hyperlinks::strip_link_markers(&span.content).into_owned()
            })
            .collect::<String>();
        assert_eq!(visible, "https://example.com");
    }

    #[test]
    fn markdown_autolink_does_not_duplicate_when_osc8_is_disabled() {
        let _osc8 = crate::cli::terminal_hyperlinks::terminal_hyperlinks_for_test(false);
        let rows = super::render_markdown_rows_with_width("<https://example.com>", Some(80));
        let visible = rows[0]
            .line
            .spans
            .iter()
            .map(|span| span.content.as_ref())
            .collect::<String>();
        assert_eq!(visible, "https://example.com");
        assert!(
            !rows[0].line.spans.iter().any(|span| {
                crate::cli::terminal_hyperlinks::contains_link_marker(&span.content)
            })
        );

        let text = render_markdown_text_with_width("<https://example.com>", None);
        let visible = text
            .lines
            .iter()
            .flat_map(|line| line.spans.iter())
            .map(|span| span.content.as_ref())
            .collect::<String>();
        assert_eq!(visible, "https://example.com");
    }

    #[test]
    fn long_markdown_autolink_is_not_split_by_wrapping() {
        let url = "https://example.com/long/path/to/file/that/needs/copying";
        let rows = linked_rows(&format!("<{url}>"), Some(24));
        assert_eq!(rows.len(), 1, "URL-preserving wrap must keep one row");
        let visible = rows[0]
            .line
            .spans
            .iter()
            .map(|span| {
                crate::cli::terminal_hyperlinks::strip_link_markers(&span.content).into_owned()
            })
            .collect::<String>();
        assert_eq!(visible, url);
    }

    #[test]
    fn long_markdown_link_keeps_its_label_linked_across_wrapping() {
        let rows = linked_rows(
            "Read [a fairly long Astra documentation link](https://example.com) after wrapping.",
            Some(20),
        );
        let visible = rows
            .iter()
            .map(|row| {
                row.line
                    .spans
                    .iter()
                    .map(|span| {
                        crate::cli::terminal_hyperlinks::strip_link_markers(&span.content)
                            .into_owned()
                    })
                    .collect::<String>()
            })
            .collect::<Vec<_>>();
        assert_eq!(
            visible,
            [
                "Read a fairly long",
                "Astra documentation",
                "link after wrapping."
            ]
        );

        for (index, row) in rows.iter().enumerate() {
            let linked = row
                .line
                .spans
                .iter()
                .map(|span| crate::cli::terminal_hyperlinks::render_link_markers(&span.content))
                .collect::<String>();
            assert!(
                linked.contains("\x1b]8;;https://example.com\x1b\\"),
                "wrapped row {index} lost its registered URI: {linked:?}"
            );
            assert!(
                !linked.contains('\u{034f}') && !linked.contains('\u{fe00}'),
                "wrapped row {index} leaked private marker syntax: {linked:?}"
            );
        }
    }

    #[test]
    fn renders_relative_file_paths_as_osc8_links() {
        let out = lines_at_cwd(
            "See src/tui/wrapping.rs:42 for details.",
            80,
            Path::new("/workspace/astra/crates/astra-cli"),
        );
        let joined = out.join("\n");
        assert!(joined.contains(
            "\x1b]8;;file:///workspace/astra/crates/astra-cli/src/tui/wrapping.rs\x1b\\src/tui/wrapping.rs:42\x1b]8;;\x1b\\"
        ));
    }

    #[test]
    fn long_file_paths_wrap_without_splitting_the_token() {
        let out = lines_at_cwd(
            "inspect ./crates/astra-cli/src/tui/markdown_render.rs:757 before changing anything",
            34,
            Path::new("/workspace/astra"),
        );
        assert!(out.len() >= 2, "expected wrapped output; got {out:?}");
        assert!(
            out.iter()
                .any(|line| line.contains("./crates/astra-cli/src/tui/markdown_render.rs:757")),
            "expected intact path token in wrapped output; got {out:?}"
        );
    }
}
