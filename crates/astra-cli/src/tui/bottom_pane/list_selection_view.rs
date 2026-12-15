use std::cell::Cell;

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use ratatui::{
    buffer::Buffer,
    layout::Rect,
    style::{Modifier, Style},
    text::{Line, Span},
    widgets::Widget,
};
use unicode_segmentation::UnicodeSegmentation;
use unicode_width::UnicodeWidthStr;

use crate::tui::{glyphs, history_cell::truncate_by_width};

use super::view::{BottomPaneView, CancellationEvent, ViewCompletion, ViewResult};

pub(crate) struct SelectionItem {
    pub name: String,
    pub description: Option<String>,
    pub is_current: bool,
}

pub(crate) struct ListSelectionView {
    command: Option<String>,
    items: Vec<SelectionItem>,
    header: Option<String>,
    footer_hint: String,
    selected: usize,
    matches: Vec<usize>,
    page_rows: Cell<usize>,
    stacked: bool,
    filter: String,
    completed: bool,
    /// Semantic outcomes indexed by the immutable source order. Filtering and
    /// rendering can change positions, but acceptance always resolves through
    /// the original row index rather than its display text.
    results: Vec<ViewResult>,
    accepted_result: Option<ViewResult>,
    tab_result: Option<ViewResult>,
}

impl ListSelectionView {
    pub fn with_stacked_descriptions(mut self) -> Self {
        self.stacked = true;
        self
    }

    pub fn with_command(mut self, command: impl Into<String>) -> Self {
        self.command = Some(command.into());
        self
    }

    const DEFAULT_FOOTER_HINT: &str = "↑↓ select · Enter choose · Esc close · Type to filter";

    pub fn new(items: Vec<SelectionItem>, header: Option<String>) -> Self {
        let initial_sel = items.iter().position(|i| i.is_current).unwrap_or(0);
        Self {
            command: None,
            matches: (0..items.len()).collect(),
            page_rows: Cell::new(MAX_VISIBLE),
            items,
            header,
            footer_hint: Self::DEFAULT_FOOTER_HINT.into(),
            selected: initial_sel,
            stacked: false,
            filter: String::new(),
            completed: false,
            results: Vec::new(),
            accepted_result: None,
            tab_result: None,
        }
    }

    /// Attach one semantic outcome to every immutable source row. A picker
    /// without a complete mapping would close without a meaningful action, so
    /// reject that programmer error at construction time.
    pub fn with_results(mut self, results: Vec<ViewResult>) -> Self {
        assert_eq!(
            results.len(),
            self.items.len(),
            "each selectable row must carry a typed outcome"
        );
        self.results = results;
        self
    }

    pub fn with_tab_result(mut self, result: ViewResult) -> Self {
        self.tab_result = Some(result);
        self
    }

    pub fn with_footer_hint(mut self, hint: impl Into<String>) -> Self {
        self.footer_hint = hint.into();
        self
    }

    fn refilter(&mut self, preserve_selection: bool) {
        let previous = self.matches.get(self.selected).copied();
        let needle = self.filter.to_lowercase();
        self.matches.clear();
        self.matches
            .extend(self.items.iter().enumerate().filter_map(|(index, item)| {
                (needle.is_empty()
                    || item.name.to_lowercase().contains(&needle)
                    || (self.stacked
                        && item
                            .description
                            .as_ref()
                            .is_some_and(|d| d.to_lowercase().contains(&needle))))
                .then_some(index)
            }));
        self.selected = if preserve_selection {
            previous
                .and_then(|source| self.matches.iter().position(|idx| *idx == source))
                .unwrap_or(0)
        } else {
            0
        };
    }

    fn current_suffix(item: &SelectionItem, width: u16) -> &'static str {
        if !item.is_current {
            ""
        } else if width < 32 {
            " *"
        } else {
            " (current)"
        }
    }

    // Move a clipped description to its own row only for the focused item.
    fn detail(&self, width: u16) -> Option<&str> {
        let item = &self.items[*self.matches.get(self.selected)?];
        let description = item.description.as_deref().filter(|s| !s.is_empty())?;
        let cells =
            6 + item.name.width() + Self::current_suffix(item, width).width() + description.width();
        (cells > usize::from(width)).then_some(description)
    }

    fn accept(&mut self) {
        if let Some(result) = self
            .matches
            .get(self.selected)
            .and_then(|&idx| self.results.get(idx))
        {
            self.accepted_result = Some(result.clone());
            self.completed = true;
        }
    }
}

const MAX_VISIBLE: usize = 12;
const FILTER_LIMIT: usize = 256;

pub(super) fn selection_window(
    selected: usize,
    count: usize,
    rows: usize,
) -> std::ops::Range<usize> {
    let start = selected
        .saturating_sub(rows / 2)
        .min(count.saturating_sub(rows));
    start..(start + rows).min(count)
}

// Long model names and paths often differ only in their final component.
fn compact_name(name: &str, width: usize) -> String {
    if width < 6 || name.width() <= width {
        return truncate_by_width(name, width);
    }
    let mut tail = 0;
    let mut start = name.len();
    for (idx, grapheme) in name.grapheme_indices(true).rev() {
        if tail + grapheme.width() > width / 3 {
            break;
        }
        tail += grapheme.width();
        start = idx;
    }
    format!(
        "{}{}",
        truncate_by_width(name, width - tail),
        &name[start..]
    )
}

impl BottomPaneView for ListSelectionView {
    fn command_path(&self) -> Option<&str> {
        self.command.as_deref()
    }

    fn render(&self, mut area: Rect, buf: &mut Buffer) {
        if area.is_empty() {
            return;
        }
        let theme = crate::tui::theme::current();
        let dim = Style::default().fg(theme.dim);
        let width = usize::from(area.width);
        let count = self.matches.len();
        let show_header = area.height > 1 && (self.header.is_some() || !self.filter.is_empty());
        let height = area.height - u16::from(show_header);
        let stacked = self.stacked && height >= 2;
        let stride = if stacked { 2 } else { 1 };
        let detail = self.detail(area.width).filter(|_| !stacked && height > 1);
        let rows = usize::from((height - u16::from(detail.is_some())) / stride).min(MAX_VISIBLE);
        if show_header {
            let title = self.header.as_deref().unwrap_or_default();
            let right = if !self.filter.is_empty() {
                format!(
                    "Filter · {}",
                    compact_name(&self.filter, width.saturating_sub(11))
                )
            } else if count > rows {
                format!("{}/{}", (self.selected + 1).min(count), count)
            } else {
                String::new()
            };
            let available =
                width.saturating_sub(2 + right.width() + usize::from(!right.is_empty()));
            let title = truncate_by_width(title, available);
            let gap = width.saturating_sub(2 + title.width() + right.width());
            Line::from(vec![
                Span::styled(format!("  {title}"), Style::default().fg(theme.fg).bold()),
                Span::styled(format!("{}{right}", " ".repeat(gap)), dim),
            ])
            .render(Rect::new(area.x, area.y, area.width, 1), buf);
            area.y += 1;
            area.height -= 1;
        }

        if count == 0 {
            let message = if self.items.is_empty() {
                "  No options available"
            } else {
                "  No matches · Ctrl+U clear"
            };
            Line::styled(message, dim).render(area, buf);
            return;
        }

        self.page_rows.set(rows);
        let selected_style = Style::default()
            .fg(theme.selected_fg)
            .bg(theme.selected_bg)
            .add_modifier(Modifier::BOLD);
        let range = selection_window(self.selected, count, rows);
        let detail_y = area.y + range.len() as u16;
        for (row, index) in range.enumerate() {
            let item = &self.items[self.matches[index]];
            let selected = index == self.selected;
            let marker = if selected {
                glyphs::current().prompt
            } else {
                "  "
            };
            let current = Self::current_suffix(item, area.width);
            let indent = if width < 24 { "" } else { "  " };
            let budget = width.saturating_sub(indent.len() + marker.width() + current.width());
            if stacked {
                let y = area.y + row as u16 * stride;
                let style = if selected {
                    selected_style
                } else {
                    Style::default().fg(theme.fg)
                };
                let name = truncate_by_width(&item.name, budget);
                Line::styled(format!("{indent}{marker}{name}{current}"), style)
                    .render(Rect::new(area.x, y, area.width, 1), buf);
                let description =
                    truncate_by_width(item.description.as_deref().unwrap_or_default(), budget);
                Line::styled(
                    format!("{indent}  {description}"),
                    if selected {
                        Style::default().fg(theme.accent)
                    } else {
                        dim
                    },
                )
                .render(Rect::new(area.x, y + 1, area.width, 1), buf);
                continue;
            }
            let name = compact_name(&item.name, budget);
            let label = format!("{indent}{marker}{name}{current}");
            let available = width.saturating_sub(label.width() + 2);
            let mut line = Line::from(label);
            if let Some(description) = &item.description
                && (!selected || detail.is_none())
                && available >= 5
            {
                let description = truncate_by_width(description, available);
                line.push_span(Span::styled(
                    format!("  {description}"),
                    if selected { selected_style } else { dim },
                ));
            }
            let row_area = Rect::new(area.x, area.y + row as u16, area.width, 1);
            if selected {
                buf.set_style(row_area, selected_style);
                line = line.style(selected_style);
            }
            line.render(row_area, buf);
        }
        if let Some(detail) = detail {
            let text = truncate_by_width(detail, width.saturating_sub(2));
            Line::styled(format!("  {text}"), Style::default().fg(theme.fg))
                .render(Rect::new(area.x, detail_y, area.width, 1), buf);
        }
    }

    fn desired_height(&self, width: u16) -> u16 {
        let header = u16::from(self.header.is_some() || !self.filter.is_empty());
        if self.stacked && !self.matches.is_empty() {
            return header + 2 * self.matches.len().min(MAX_VISIBLE / 2) as u16;
        }
        header
            + self.matches.len().clamp(1, MAX_VISIBLE) as u16
            + u16::from(self.detail(width).is_some())
    }

    fn hint_keys(&self) -> Option<String> {
        if self.items.is_empty() {
            return Some("Esc close".into());
        }
        if self.matches.is_empty() {
            return Some("Ctrl+U clear filter · Esc close".into());
        }
        if !self.filter.is_empty() {
            return Some(self.footer_hint.replace("Type to filter", "Ctrl+U clear"));
        }
        Some(self.footer_hint.clone())
    }

    fn reserve_status_footer(&self) -> bool {
        true
    }

    fn handle_paste(&mut self, text: &str) -> bool {
        if !self.items.is_empty() {
            self.filter.extend(
                text.trim()
                    .chars()
                    .filter(|ch| !ch.is_control())
                    .take(FILTER_LIMIT.saturating_sub(self.filter.chars().count())),
            );
            self.refilter(false);
        }
        true
    }

    fn handle_key(&mut self, key: KeyEvent) {
        let len = self.matches.len();
        match key.code {
            KeyCode::Up if len > 0 => self.selected = (self.selected + len - 1) % len,
            KeyCode::Down if len > 0 => self.selected = (self.selected + 1) % len,
            KeyCode::Home => self.selected = 0,
            KeyCode::End => self.selected = len.saturating_sub(1),
            KeyCode::PageUp => self.selected = self.selected.saturating_sub(self.page_rows.get()),
            KeyCode::PageDown => {
                self.selected = (self.selected + self.page_rows.get()).min(len.saturating_sub(1))
            }
            KeyCode::Tab if key.modifiers.is_empty() && self.tab_result.is_some() => {
                self.accepted_result = self.tab_result.take();
                self.completed = true;
            }
            KeyCode::Enter if key.modifiers.is_empty() => self.accept(),
            KeyCode::Esc => self.completed = true,
            KeyCode::Backspace => {
                if self.filter.pop().is_some() {
                    self.refilter(true);
                }
            }
            KeyCode::Char('u') if key.modifiers == KeyModifiers::CONTROL => {
                self.filter.clear();
                self.refilter(true);
            }
            KeyCode::Char(c)
                if !self.items.is_empty()
                    && crate::tui::event::is_text_key(&key)
                    && self.filter.chars().count() < FILTER_LIMIT =>
            {
                self.filter.push(c);
                self.refilter(false);
            }
            _ => {}
        }
    }

    fn cursor_pos(&self, _area: Rect) -> Option<(u16, u16)> {
        None
    }

    fn slash_reclaims_focus(&self) -> bool {
        true
    }

    fn on_ctrl_c(&mut self) -> CancellationEvent {
        self.completed = true;
        CancellationEvent::Consumed
    }

    fn references_memory(&self, id: &str) -> bool {
        self.results.iter().any(|result| matches!(result,
            ViewResult::Memory(row) if crate::cli::slash::slash_memory::memory_result_id(&row.memory) == Some(id)
        ))
    }

    fn take_detail_selection(&mut self) -> Option<ViewResult> {
        if matches!(
            self.accepted_result,
            Some(ViewResult::Memory(_) | ViewResult::WorkSelection { .. })
        ) {
            self.completed = false;
            self.accepted_result.take()
        } else {
            None
        }
    }

    fn dismiss_after_child_accept(&self) -> bool {
        matches!(
            self.results.first(),
            Some(ViewResult::Memory(_) | ViewResult::WorkSelection { .. })
        )
    }

    fn is_complete(&self) -> bool {
        self.completed
    }

    fn completion(&self) -> Option<ViewCompletion> {
        if self.completed {
            Some(ViewCompletion {
                result: self.accepted_result.clone(),
                reopen: None,
            })
        } else {
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{ListSelectionView, SelectionItem};
    use crate::tui::bottom_pane::view::{BottomPaneView, ViewResult};
    use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
    use unicode_width::UnicodeWidthStr;

    fn key(code: KeyCode) -> KeyEvent {
        KeyEvent::new(code, KeyModifiers::NONE)
    }

    // A wide grapheme owns the following terminal cell. Counting that
    // cell's blank placeholder again corrupts both display width and CJK text.
    fn visible_text(buf: &ratatui::buffer::Buffer) -> String {
        let area = buf.area();
        let mut out = String::new();
        for y in area.y..area.bottom() {
            let mut x = area.x;
            while x < area.right() {
                let symbol = buf[(x, y)].symbol();
                out.push_str(symbol);
                x += symbol.width().max(1) as u16;
            }
            out.push('\n');
        }
        out
    }

    #[test]
    fn default_footer_explains_filtering() {
        let view = ListSelectionView::new(vec![], Some("Pick one".into()));
        assert_eq!(view.hint_keys().as_deref(), Some("Esc close"));
    }

    #[test]
    fn empty_picker_explains_that_there_are_no_options() {
        let view = ListSelectionView::new(vec![], Some("Pick one".into()));
        let area = ratatui::layout::Rect::new(0, 0, 24, 2);
        let mut buffer = ratatui::buffer::Buffer::empty(area);
        view.render(area, &mut buffer);
        let screen = visible_text(&buffer);
        assert!(screen.contains("No options available"), "{screen}");
        assert_eq!(view.hint_keys().as_deref(), Some("Esc close"));
    }

    #[test]
    fn selected_row_stays_visible_in_a_short_picker() {
        let items = ["First", "Second", "Last"]
            .into_iter()
            .map(|name| SelectionItem {
                name: name.into(),
                description: None,
                is_current: false,
            })
            .collect();
        let mut view = ListSelectionView::new(items, Some("Select model".into()));
        view.handle_key(key(KeyCode::Up));

        let area = ratatui::layout::Rect::new(0, 0, 28, 2);
        let mut buffer = ratatui::buffer::Buffer::empty(area);
        view.render(area, &mut buffer);
        let screen = visible_text(&buffer);
        assert!(screen.contains("› Last"), "{screen}");
    }

    #[test]
    fn long_cjk_names_are_truncated_to_the_visible_row_width() {
        let view = ListSelectionView::new(
            vec![SelectionItem {
                name: "模型选择与上下文窗口配置".into(),
                description: Some("描述也很长".into()),
                is_current: true,
            }],
            Some("Select model".into()),
        );
        let area = ratatui::layout::Rect::new(0, 0, 18, 2);
        let mut buffer = ratatui::buffer::Buffer::empty(area);
        view.render(area, &mut buffer);
        let screen = visible_text(&buffer);
        assert!(
            screen.contains('…'),
            "long CJK name should be marked: {screen}"
        );
        assert!(screen.lines().all(|line| line.width() <= 18), "{screen}");
    }

    #[test]
    fn stacked_rows_filter_by_metadata_and_keep_the_selected_record_on_resize() {
        use ratatui::{buffer::Buffer, layout::Rect};
        let items = [
            "first", "second", "third", "fourth", "fifth", "sixth", "last",
        ]
        .map(|tag| SelectionItem {
            name: format!("项目发布流程及复核步骤 {tag}"),
            description: Some(format!("标签 {tag}")),
            is_current: false,
        });
        let mut view =
            ListSelectionView::new(items.into(), Some("Memory".into())).with_stacked_descriptions();
        view.handle_key(key(KeyCode::End));
        for height in [2, 3, 5, view.desired_height(20)] {
            let area = Rect::new(0, 0, 20, height);
            let mut buffer = Buffer::empty(area);
            view.render(area, &mut buffer);
            let screen = visible_text(&buffer);
            assert!(screen.contains("项目") && screen.contains('…'), "{screen}");
            if height >= 3 {
                assert!(screen.contains("标签 last"), "{screen}");
                assert!(screen.contains("7/7"), "{screen}");
            }
        }
        view.handle_paste("标签 second");
        assert_eq!(view.matches, vec![1]);
    }

    #[test]
    fn typing_k_filters_candidates_before_accepting() {
        let mut view = ListSelectionView::new(
            vec![
                SelectionItem {
                    name: "Fast general work".into(),
                    description: None,
                    is_current: false,
                },
                SelectionItem {
                    name: "Kimi (Anthropic)".into(),
                    description: None,
                    is_current: false,
                },
            ],
            Some("Select model".into()),
        )
        .with_results(vec![
            ViewResult::Model {
                name: "deepseek-v4-flash".into(),
            },
            ViewResult::Model {
                name: "deepseek-v4-flash-anthropic".into(),
            },
        ]);

        for ch in "kimi".chars() {
            view.handle_key(key(KeyCode::Char(ch)));
        }
        view.handle_key(key(KeyCode::Enter));

        assert_eq!(
            view.completion().and_then(|completion| completion.result),
            Some(ViewResult::Model {
                name: "deepseek-v4-flash-anthropic".into(),
            })
        );
    }
    #[test]
    fn pasted_filter_resets_highlight_and_backspace_keeps_the_source_row() {
        let names = ["First", "模型甲", "模型乙", "Last"];
        let items = names
            .iter()
            .map(|&name| SelectionItem {
                name: name.into(),
                description: None,
                is_current: false,
            })
            .collect();
        let mut view = ListSelectionView::new(items, Some("A long picker title".into()))
            .with_results(
                names
                    .iter()
                    .map(|&name| ViewResult::Model { name: name.into() })
                    .collect(),
            )
            .with_footer_hint("Enter choose · Esc close");
        view.handle_key(key(KeyCode::End));
        assert!(view.handle_paste("not-found"));
        assert!(view.hint_keys().unwrap().contains("Ctrl+U"));
        view.handle_key(key(KeyCode::Enter));
        assert!(!view.is_complete());
        view.handle_key(KeyEvent::new(KeyCode::Char('u'), KeyModifiers::CONTROL));
        view.handle_key(key(KeyCode::End));
        assert!(view.handle_paste("模型\n"));
        assert_eq!(view.selected, 0);
        view.handle_key(key(KeyCode::Down));
        view.handle_key(key(KeyCode::Backspace));
        view.handle_key(key(KeyCode::Backspace));
        view.handle_key(key(KeyCode::Enter));
        assert_eq!(
            view.completion().unwrap().result,
            Some(ViewResult::Model {
                name: "模型乙".into()
            })
        );
    }

    #[test]
    fn short_pages_show_distinct_name_suffixes_and_the_selected_description() {
        use ratatui::{buffer::Buffer, layout::Rect};
        let items = (0..8)
            .map(|i| SelectionItem {
                name: format!("very-long-model-name-with-shared-prefix-{i}"),
                description: Some(format!("模型选项 {i}")),
                is_current: false,
            })
            .collect();
        let mut view = ListSelectionView::new(items, Some("Select".into()));
        let area = Rect::new(0, 0, 24, 4);
        let mut buffer = Buffer::empty(area);
        view.render(area, &mut buffer);
        view.handle_key(key(KeyCode::PageDown));
        let mut buffer = Buffer::empty(area);
        view.render(area, &mut buffer);
        let screen = visible_text(&buffer);
        assert_eq!(view.selected, 2);
        assert!(
            screen.contains("prefix-2") || screen.contains("fix-2"),
            "{screen}"
        );
        assert!(screen.contains("模型选项 2"), "{screen}");
        assert!(view.reserve_status_footer());
    }
}
