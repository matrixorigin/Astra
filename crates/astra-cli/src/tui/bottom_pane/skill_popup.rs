use ratatui::{
    buffer::Buffer,
    layout::Rect,
    style::{Modifier, Style},
    text::{Line, Span},
    widgets::Widget,
};

use unicode_width::UnicodeWidthStr;

const MAX_VISIBLE: usize = 10;

#[derive(Clone)]
pub(crate) struct SkillItem {
    pub name: String,
    pub description: String,
    pub source: String,
}

pub(crate) struct SkillPopup {
    items: Vec<SkillItem>,
    filter: String,
    matches: Vec<usize>,
    selected: Option<usize>,
}

impl SkillPopup {
    pub fn new(items: Vec<SkillItem>) -> Self {
        Self {
            matches: (0..items.len()).collect(),
            items,
            filter: String::new(),
            selected: Some(0),
        }
    }

    pub fn refresh(&mut self, items: Vec<SkillItem>) {
        let selected = self.selected_name();
        self.items = items;
        self.refilter();
        self.selected = self
            .matches
            .iter()
            .position(|&i| Some(&self.items[i].name) == selected.as_ref());
    }

    pub fn set_filter(&mut self, text: &str) {
        let filter = text.strip_prefix('$').unwrap_or("").to_lowercase();
        if filter != self.filter {
            self.filter = filter;
            self.refilter();
            self.selected = Some(0);
        }
    }

    fn refilter(&mut self) {
        self.matches.clear();
        self.matches
            .extend(self.items.iter().enumerate().filter_map(|(i, item)| {
                (self.filter.is_empty()
                    || item.name.to_lowercase().contains(&self.filter)
                    || item.description.to_lowercase().contains(&self.filter))
                .then_some(i)
            }));
    }

    pub fn move_up(&mut self) {
        let len = self.matches.len();
        if len > 0 {
            self.selected = Some((self.selected.unwrap_or(0) + len - 1) % len);
        }
    }

    pub fn move_down(&mut self) {
        let len = self.matches.len();
        if len > 0 {
            self.selected = Some(self.selected.map_or(0, |i| (i + 1) % len));
        }
    }

    pub fn selected_name(&self) -> Option<String> {
        let index = *self.matches.get(self.selected?)?;
        Some(self.items[index].name.clone())
    }

    pub fn is_empty(&self) -> bool {
        self.matches.is_empty()
    }

    pub fn height(&self) -> u16 {
        self.matches.len().min(MAX_VISIBLE) as u16 + 1
    }

    pub fn render(&self, area: Rect, buf: &mut Buffer) {
        use crate::tui::history_cell::truncate_by_width;
        if area.is_empty() {
            return;
        }
        let theme = crate::tui::theme::current();
        let dim = Style::default().fg(theme.dim);
        if self.is_empty() {
            Line::styled("Skills changed · Esc close", dim).render(area, buf);
            return;
        }
        let capacity = usize::from(area.height.saturating_sub(1).max(1)).min(MAX_VISIBLE);
        let start = (self.selected.unwrap_or(0) + 1).saturating_sub(capacity);
        for (row, &i) in self.matches.iter().skip(start).take(capacity).enumerate() {
            let item = &self.items[i];
            let selected = Some(row + start) == self.selected;
            let marker = if selected {
                crate::tui::glyphs::current().prompt
            } else {
                "  "
            };
            let style = if selected {
                Style::default()
                    .fg(theme.selected_fg)
                    .bg(theme.selected_bg)
                    .add_modifier(Modifier::BOLD)
            } else {
                Style::default().fg(theme.fg)
            };
            let width = usize::from(area.width).saturating_sub(2);
            let name = truncate_by_width(&item.name, if width < 36 { width } else { width / 2 });
            let pad = 18_usize.saturating_sub(name.width()).clamp(1, 18);
            let mut spans = vec![Span::styled(marker, style), Span::styled(name, style)];
            if width >= 36 {
                spans.push(Span::styled(
                    format!("{}[{}] {}", " ".repeat(pad), item.source, item.description),
                    dim,
                ));
            }
            buf.set_line(area.x, area.y + row as u16, &Line::from(spans), area.width);
        }
        if area.height > 1 {
            let hint = if self.selected.is_none() {
                "Skills changed · ↑↓ select · Esc close"
            } else {
                "Enter insert · ↑↓ select · Esc close"
            };
            super::render_hint_bar(
                hint,
                Rect::new(area.x, area.bottom() - 1, area.width, 1),
                buf,
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn short_window_follows_the_selected_skill_through_refresh() {
        let mut items = (0..6)
            .map(|n| SkillItem {
                name: format!("检查{n}"),
                source: "Test".into(),
                description: String::new(),
            })
            .collect::<Vec<_>>();
        let mut popup = SkillPopup::new(items.clone());
        popup.move_up();
        let area = Rect::new(0, 0, 16, 2);
        let mut buf = Buffer::empty(area);
        popup.render(area, &mut buf);
        let text = crate::tui::testing::render::buffer_to_string(&buf);
        assert!(text.replace(' ', "").contains("检查5"), "{text}");
        assert_eq!(buf[(2, 0)].symbol(), "检");
        assert_eq!(buf[(4, 0)].symbol(), "查");
        items.reverse();
        popup.refresh(items);
        assert_eq!(popup.selected_name().as_deref(), Some("检查5"));
        popup.refresh(vec![]);
        assert!(popup.selected_name().is_none());
    }
}
