use crossterm::event::{KeyCode, KeyEvent};
use ratatui::{
    buffer::Buffer,
    layout::Rect,
    style::{Modifier, Style},
    text::{Line, Span},
    widgets::Widget,
};
use unicode_width::UnicodeWidthStr;

use super::view::{BottomPaneView, CancellationEvent, ViewCompletion};
use crate::cli::command_registry::{self, CommandGroup, CommandMeta};

const MAX_CMD_ROWS: usize = 10;
const TAB_ROWS: u16 = 1;
const DETAIL_ROWS: u16 = 1;
const MIN_VIEW_HEIGHT: u16 = TAB_ROWS + DETAIL_ROWS + 1;

fn visible_command_rows(height: u16, command_count: usize) -> usize {
    usize::from(height.saturating_sub(TAB_ROWS + DETAIL_ROWS))
        .min(MAX_CMD_ROWS)
        .min(command_count)
}

struct GroupData {
    title: &'static str,
    commands: Vec<&'static CommandMeta>,
}

pub(crate) struct HelpView {
    groups: Vec<GroupData>,
    active_tab: usize,
    selected_cmd: usize,
    completed: bool,
    accepted: Option<String>,
}

impl HelpView {
    pub fn new() -> Self {
        let mut groups = Vec::with_capacity(CommandGroup::ALL.len() + 1);
        let featured: Vec<&'static CommandMeta> = command_registry::tui_commands()
            .filter(|m| m.is_primary() && !m.name.contains(' '))
            .collect();
        if !featured.is_empty() {
            groups.push(GroupData {
                title: "Featured",
                commands: featured,
            });
        }
        groups.extend(CommandGroup::ALL.iter().filter_map(|&group| {
            let commands: Vec<&'static CommandMeta> = command_registry::commands_by_group(group)
                .filter(|m| !m.name.contains(' '))
                .collect();
            (!commands.is_empty()).then_some(GroupData {
                title: group.title(),
                commands,
            })
        }));
        Self {
            groups,
            active_tab: 0,
            selected_cmd: 0,
            completed: false,
            accepted: None,
        }
    }

    fn active_commands(&self) -> &[&'static CommandMeta] {
        &self.groups[self.active_tab].commands
    }

    fn visible_command_range(&self, height: u16) -> std::ops::Range<usize> {
        let commands = self.active_commands();
        let visible_rows = visible_command_rows(height, commands.len());
        let visible_start = self
            .selected_cmd
            .saturating_add(1)
            .saturating_sub(visible_rows);
        visible_start
            ..visible_start
                .saturating_add(visible_rows)
                .min(commands.len())
    }
}

impl BottomPaneView for HelpView {
    fn render(&self, area: Rect, buf: &mut Buffer) {
        if area.width < 10 || area.height < MIN_VIEW_HEIGHT {
            return;
        }

        let theme = crate::tui::theme::current();
        let dim = Style::default().fg(theme.dim);
        let tab = Style::default()
            .fg(theme.accent)
            .add_modifier(Modifier::BOLD);
        let selected = Style::default()
            .fg(theme.selected_fg)
            .bg(theme.selected_bg)
            .add_modifier(Modifier::BOLD);
        let width = usize::from(area.width);
        let group = &self.groups[self.active_tab];
        let total_width: usize = self.groups.iter().map(|g| g.title.width() + 2).sum();
        let heading = if total_width + 2 <= width {
            Line::from(
                self.groups
                    .iter()
                    .enumerate()
                    .map(|(index, g)| {
                        if index == self.active_tab {
                            Span::styled(format!("[{}]", g.title), tab)
                        } else {
                            Span::styled(format!(" {} ", g.title), dim)
                        }
                    })
                    .collect::<Vec<_>>(),
            )
        } else {
            Line::styled(
                format!(
                    "{}  {}/{}",
                    group.title,
                    self.active_tab + 1,
                    self.groups.len()
                ),
                tab,
            )
        };
        buf.set_line(area.x, area.y, &heading, area.width);
        let cmds = self.active_commands();
        let visible = self.visible_command_range(area.height);
        let command_y = area.y + TAB_ROWS;
        let name_width = cmds
            .iter()
            .map(|meta| meta.name.width())
            .max()
            .unwrap_or_default()
            .min(width.saturating_sub(4));
        let desc_width = width.saturating_sub(name_width + 4);
        if let Some(meta) = cmds.get(self.selected_cmd) {
            let usage =
                crate::tui::slash_menu::popup::command_detail(meta, None, width.saturating_sub(2));
            buf.set_stringn(
                area.x + 2,
                command_y + visible.len() as u16,
                usage,
                width.saturating_sub(2),
                dim,
            );
        }
        for (i, &meta) in cmds
            .iter()
            .enumerate()
            .skip(visible.start)
            .take(visible.len())
        {
            let y = command_y + (i - visible.start) as u16;
            let is_sel = i == self.selected_cmd;

            let name = crate::tui::history_cell::truncate_by_width(meta.name, name_width);
            let gap = " ".repeat(name_width.saturating_sub(name.width()) + 2);
            let desc = crate::tui::history_cell::truncate_by_width(meta.description, desc_width);
            let marker = if is_sel {
                crate::tui::glyphs::current().prompt
            } else {
                "  "
            };
            let name_style = if is_sel { selected } else { Style::default() };
            let desc_style = if is_sel { selected } else { dim };
            let row = Rect::new(area.x, y, area.width, 1);
            if is_sel {
                buf.set_style(row, selected);
            }
            Widget::render(
                Line::from(vec![
                    Span::styled(format!("{marker}{name}{gap}"), name_style),
                    Span::styled(desc, desc_style),
                ]),
                row,
                buf,
            );
        }
    }

    fn desired_height(&self, _width: u16) -> u16 {
        let cmds_h = self.active_commands().len().min(MAX_CMD_ROWS) as u16;
        TAB_ROWS + DETAIL_ROWS + cmds_h
    }

    fn handle_key(&mut self, key: KeyEvent) {
        let cmd_count = self.active_commands().len();
        match key.code {
            KeyCode::Left => {
                if self.active_tab > 0 {
                    self.active_tab -= 1;
                } else {
                    self.active_tab = self.groups.len() - 1;
                }
                self.selected_cmd = 0;
            }
            KeyCode::Right => {
                self.active_tab = (self.active_tab + 1) % self.groups.len();
                self.selected_cmd = 0;
            }
            KeyCode::Up if cmd_count > 0 => {
                self.selected_cmd = if self.selected_cmd == 0 {
                    cmd_count - 1
                } else {
                    self.selected_cmd - 1
                };
            }
            KeyCode::Down if cmd_count > 0 => {
                self.selected_cmd = (self.selected_cmd + 1) % cmd_count;
            }
            KeyCode::Home => self.selected_cmd = 0,
            KeyCode::End => self.selected_cmd = cmd_count.saturating_sub(1),
            KeyCode::Enter | KeyCode::Tab => {
                if let Some(meta) = self.active_commands().get(self.selected_cmd) {
                    self.accepted = Some(meta.name.to_string());
                    self.completed = true;
                }
            }
            KeyCode::Esc => {
                self.completed = true;
            }
            _ => {}
        }
    }

    fn cursor_pos(&self, _area: Rect) -> Option<(u16, u16)> {
        None
    }

    fn on_ctrl_c(&mut self) -> CancellationEvent {
        self.completed = true;
        CancellationEvent::Consumed
    }

    fn is_complete(&self) -> bool {
        self.completed
    }

    fn completion(&self) -> Option<ViewCompletion> {
        if self.completed {
            Some(ViewCompletion {
                result: self
                    .accepted
                    .clone()
                    .map(super::view::ViewResult::InsertCommand),
                reopen: None,
            })
        } else {
            None
        }
    }

    fn slash_reclaims_focus(&self) -> bool {
        true
    }

    fn hint_keys(&self) -> Option<String> {
        Some(format!(
            "↑↓ select · ←/→ section · Enter insert · Esc close · / commands · {} background",
            crate::tui::background_shortcut::ctrl_b_background_shortcut()
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tui::bottom_pane::view::ViewResult;

    fn selected_command_line(view: &HelpView, area: Rect) -> String {
        let mut buffer = Buffer::empty(area);
        view.render(area, &mut buffer);

        let selected_bg = crate::tui::theme::current().selected_bg;
        let selected_y = (area.y + 1..area.bottom())
            .find(|&y| {
                let cell = &buffer[(area.x, y)];
                cell.bg == selected_bg && cell.modifier.contains(Modifier::BOLD)
            })
            .expect("the selected command is rendered in the visible area");

        (area.x..area.right())
            .map(|x| buffer[(x, selected_y)].symbol())
            .collect()
    }

    #[test]
    fn help_browser_groups_every_tui_root_once() {
        let view = HelpView::new();
        let mut expected: Vec<_> = command_registry::tui_commands()
            .filter(|command| !command.name.contains(' '))
            .map(|command| command.name)
            .collect();
        let mut listed: Vec<_> = view
            .groups
            .iter()
            .skip(1) // Featured is a convenience tab; category tabs are the catalog.
            .flat_map(|group| group.commands.iter().map(|command| command.name))
            .collect();
        expected.sort_unstable();
        listed.sort_unstable();

        assert_eq!(listed.len(), expected.len());
        assert_eq!(listed, expected);
    }

    #[test]
    fn featured_tab_contains_the_curated_primary_actions() {
        let view = HelpView::new();
        let featured: Vec<_> = view.groups[0]
            .commands
            .iter()
            .map(|command| command.name)
            .collect();

        assert_eq!(
            featured,
            [
                "/help", "/model", "/clear", "/history", "/compact", "/resume", "/stop", "/plan",
                "/work", "/context", "/agent",
            ]
        );
    }

    #[test]
    fn featured_selection_stays_visible_when_short_and_after_resize() {
        let mut view = HelpView::new();
        let featured: Vec<_> = view
            .active_commands()
            .iter()
            .map(|command| command.name)
            .collect();
        let short = Rect::new(0, 0, 80, 8);

        for &command in &featured {
            let selected_line = selected_command_line(&view, short);
            assert!(
                selected_line.contains(command),
                "selected command {command} should remain visible in an 80x8 view; got:\n{selected_line}"
            );
            view.handle_key(crate::tui::testing::keys::key(KeyCode::Down));
        }

        assert_eq!(
            view.selected_cmd, 0,
            "Down wraps to the first featured action"
        );
        assert!(selected_command_line(&view, short).contains(featured[0]));

        for _ in 0..6 {
            view.handle_key(crate::tui::testing::keys::key(KeyCode::Down));
        }
        assert_eq!(view.selected_cmd, 6);
        assert!(selected_command_line(&view, short).contains(featured[6]));

        let resized = Rect::new(0, 0, 80, 14);
        assert!(selected_command_line(&view, resized).contains(featured[6]));

        view.handle_key(crate::tui::testing::keys::key(KeyCode::Enter));
        assert_eq!(
            view.completion().and_then(|completion| completion.result),
            Some(ViewResult::InsertCommand(featured[6].to_string()))
        );
    }
}
