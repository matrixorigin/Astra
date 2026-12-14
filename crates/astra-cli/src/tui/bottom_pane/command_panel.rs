//! Shared geometry for focused views. Command panels borrow the hint row for
//! their lower edge and keep the session status outside the panel.

use super::{BottomPaneView, TaskStatus, hint_line};
use crate::tui::{glyphs, history_cell::truncate_by_width, theme};
use ratatui::{
    buffer::Buffer,
    layout::Rect,
    style::{Modifier, Style},
    text::{Line, Span},
    widgets::{Block, Widget},
};

use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

// Keep a usable 16-column editor inside the side margins. Removing the top
// and bottom edges on a short screen must not change text wrapping.
fn horizontal_inset(command: bool, width: u16) -> u16 {
    u16::from(command && width >= 18)
}

// Keep the editable end of a long query, value, or path in view.
pub(super) fn tail_by_width(text: &str, width: usize) -> String {
    if text.width() <= width {
        return text.into();
    }
    if width == 0 {
        return String::new();
    }
    let mut remaining = width - 1;
    let mut start = text.len();
    for (idx, c) in text.char_indices().rev() {
        let n = c.width().unwrap_or(0);
        if n > remaining {
            break;
        }
        remaining -= n;
        start = idx;
    }
    format!("{}{}", glyphs::current().truncation, &text[start..])
}

pub(super) fn desired_height(view: &dyn BottomPaneView, width: u16, approval: bool) -> u16 {
    let command = view.command_path().is_some();
    let edges = 2 * horizontal_inset(command, width);
    view.desired_height(width - edges)
        .saturating_add(edges)
        .saturating_add(u16::from(approval))
        .saturating_add(u16::from(command || view.reserve_status_footer()))
        .saturating_add(u16::from(edges == 0 && view.hint_keys().is_some()))
}

pub(super) struct ViewLayout {
    pub body: Rect,
    pub frame: Option<Rect>,
    pub approval: Option<Rect>,
    pub status: Option<Rect>,
    pub hint: Option<Rect>,
}

impl ViewLayout {
    pub(super) fn new(area: Rect, view: &dyn BottomPaneView, approval: bool, hint: bool) -> Self {
        let command = view.command_path().is_some();
        let conversation = view.conversation_tab_id().is_some();
        // Keep approval attention visible even when an editor is compressed.
        let approval = approval && area.height > if conversation { 3 } else { 1 };
        let available = area.height.saturating_sub(u16::from(approval));
        let inset = horizontal_inset(command, area.width);
        let body_width = area.width - 2 * inset;
        let minimum = if command && available < 6 {
            // Short panels (e.g. an empty list) should still get their frame
            // at their natural height. Longer panels retain at least 3 rows.
            view.desired_height(body_width).clamp(1, 3)
        } else if command || conversation {
            3
        } else {
            1
        };
        let spare = available.saturating_sub(minimum);
        let framed = inset > 0 && spare >= 3;
        let hint = hint && !framed && spare > 0;
        let status = (command || view.reserve_status_footer()) && spare > u16::from(hint);
        let mut panel = area;
        panel.height = available.saturating_sub(u16::from(hint) + u16::from(status));
        let mut y = panel.bottom();
        let mut row = |show: bool| {
            show.then(|| {
                let row = Rect::new(area.x, y, area.width, 1);
                y += 1;
                row
            })
        };
        let vertical = u16::from(framed);
        Self {
            body: Rect::new(
                area.x + inset,
                area.y + vertical,
                body_width,
                panel.height - 2 * vertical,
            ),
            frame: framed.then_some(panel),
            approval: row(approval),
            status: row(status),
            hint: row(hint),
        }
    }
}

pub(super) fn render_frame(
    view: &dyn BottomPaneView,
    area: Rect,
    hint: Option<&str>,
    task: &TaskStatus,
    buf: &mut Buffer,
) {
    let Some(path) = view.command_path() else {
        return;
    };
    let theme = theme::current();
    let edge = glyphs::current().panel_border;
    let width = usize::from(area.width) - 2;
    let path = truncate_by_width(path, width.saturating_sub(4));
    let mut heading = Line::from(vec![
        Span::raw(edge.horizontal_top),
        Span::styled(
            format!(" {path} "),
            Style::default()
                .fg(theme.accent)
                .add_modifier(Modifier::BOLD | Modifier::REVERSED),
        ),
    ]);
    let mut frame = Block::bordered()
        .border_set(edge)
        .border_style(Style::default().fg(theme.gutter_frozen));
    let mut remaining = width.saturating_sub(heading.width() + 1);
    if task.is_active() {
        let label = Line::styled(
            format!(" {} ", task.display_label()),
            Style::default().fg(theme.accent).bold(),
        );
        if label.width() <= remaining {
            remaining -= label.width();
            frame = frame.title_top(label.right_aligned());
        }
    }
    if let Some(title) = view.command_title(remaining)
        && title.width() <= remaining
    {
        for span in title.spans {
            let style = title.style.patch(span.style);
            heading.push_span(span.style(style));
        }
    }
    frame = frame.title_top(heading);
    if let Some(hint) = hint {
        let mut keys = hint_line(hint, width.saturating_sub(4));
        if keys.spans.len() > 1 {
            keys.spans[0] = Span::raw(format!("{} ", edge.horizontal_bottom));
            keys.spans.push(Span::raw(" "));
            frame = frame.title_bottom(keys);
        }
    }
    frame.render(area, buf);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tui::bottom_pane::{
        BottomPane,
        config_edit_view::ConfigEditView,
        context_panel_view::ContextPanelView,
        help_view::HelpView,
        info_view::InfoView,
        list_selection_view::{ListSelectionView, SelectionItem},
        login_view::{LoginMode, LoginView},
        session_picker_view::SessionPickerView,
        timeline_view::TimelineView,
        worktrees_view::WorktreesView,
    };
    use crate::tui::{
        context_panel::ContextBreakdown,
        session_picker::{SessionDiscovery, discovery::StaticSessionSource},
        timeline::{Timeline, model::StaticTurnSource},
        worktrees::WorktreeList,
    };
    use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

    fn paint(pane: &BottomPane, area: Rect) -> Buffer {
        let mut buf = Buffer::empty(area);
        pane.render(area, &mut buf);
        buf
    }

    fn row(buf: &Buffer, y: u16) -> String {
        (buf.area.x..buf.area.right())
            .map(|x| buf[(x, y)].symbol())
            .collect()
    }

    #[test]
    fn command_path_activity_actions_and_status_have_distinct_rows() {
        let mut pane = BottomPane::new();
        pane.set_task_status(TaskStatus::WaitingModel);
        pane.footer.model = Some("chat-model".into());
        pane.footer.cwd = Some("~/project".into());
        pane.footer.git_branch = None;
        pane.push_view(Box::new(
            InfoView::from_plain("Session totals", vec!["7 turns".into()])
                .with_command("/session analyze"),
        ));
        let area = Rect::new(3, 2, 92, pane.desired_height(92));
        assert_eq!(area.height, 5);
        let buf = paint(&pane, area);
        let heading = row(&buf, area.y);
        assert!(heading.contains("/session analyze"), "{heading}");
        assert!(heading.contains("Waiting for model"), "{heading}");
        let start = heading.find("/session").unwrap();
        let x = area.x + heading[..start].chars().count() as u16;
        assert!(buf[(x, area.y)].modifier.contains(Modifier::REVERSED));
        assert!(row(&buf, area.y + 1).contains("Session totals"));
        assert!(row(&buf, area.y + 2).contains("7 turns"));
        assert!(row(&buf, area.bottom() - 2).contains("Esc close"));
        let status = row(&buf, area.bottom() - 1);
        assert!(
            status.contains("chat-model") && status.contains("~/project"),
            "{status}"
        );
        pane.set_task_status(TaskStatus::Idle);
        assert!(!row(&paint(&pane, area), area.y).contains("Waiting for model"));
    }

    #[test]
    fn dedicated_command_panels_keep_their_titles_without_nested_frames() {
        let views: Vec<(&str, &str, Box<dyn BottomPaneView>)> = vec![
            ("/help", "Featured", Box::new(HelpView::new())),
            (
                "/config",
                "Settings",
                Box::new(ConfigEditView::new(Default::default())),
            ),
            (
                "/timeline",
                "Timeline",
                Box::new(TimelineView::new(Timeline::new(
                    StaticTurnSource::new(vec![]),
                    "session",
                ))),
            ),
            (
                "/worktrees",
                "Worktrees",
                Box::new(WorktreesView::new(WorktreeList::new(vec![]))),
            ),
            (
                "/context",
                "Context",
                Box::new(ContextPanelView::new(ContextBreakdown::empty())),
            ),
            (
                "/resume",
                "Recent sessions",
                Box::new(SessionPickerView::new(SessionDiscovery::new(
                    StaticSessionSource::new(vec![]),
                    0,
                ))),
            ),
        ];
        let edge = glyphs::current().panel_border;
        for (path, title, view) in views {
            let mut pane = BottomPane::new();
            pane.push_view(view);
            let area = Rect::new(0, 0, 96, pane.desired_height(96));
            let buf = paint(&pane, area);
            let text = crate::tui::testing::render::buffer_to_string(&buf);
            assert!(row(&buf, 0).contains(path), "{text}");
            assert!(text.contains(title), "{text}");
            assert!(row(&buf, area.bottom() - 2).contains("Esc"), "{text}");
            for y in 1..area.bottom() - 2 {
                assert_eq!(buf[(0, y)].symbol(), edge.vertical_left, "{text}");
                assert_eq!(buf[(95, y)].symbol(), edge.vertical_right, "{text}");
                assert!(!row(&buf, y).contains('┌'), "{text}");
            }
        }
    }

    #[test]
    fn session_filter_keeps_its_editable_end_visible_beside_the_running_turn() {
        let mut pane = BottomPane::new();
        pane.set_task_status(TaskStatus::Dispatching);
        let mut picker =
            SessionPickerView::new(SessionDiscovery::new(StaticSessionSource::new(vec![]), 0));
        picker.handle_paste("filtered search with a long prefix 末尾");
        pane.push_view(Box::new(picker));
        let area = Rect::new(0, 0, 42, pane.desired_height(42));
        let buf = paint(&pane, area);
        let header = row(&buf, 0).replace(' ', "");
        assert!(
            header.contains("/resume") && header.contains("末尾") && header.contains("Sending"),
            "{header}"
        );
        assert!(row(&buf, area.bottom() - 2).contains("Ctrl+U"));
    }

    #[test]
    fn compact_panels_keep_the_selection_and_unmarked_views_keep_their_layout() {
        let mut pane = BottomPane::new();
        pane.push_view(Box::new(InfoView::from_plain(
            "Ordinary dialog",
            vec!["answer".into()],
        )));
        assert_eq!(pane.desired_height(60), 4);
        assert!(row(&paint(&pane, Rect::new(0, 0, 60, 4)), 0).contains("Ordinary dialog"));
        pane.push_view(Box::new(
            ListSelectionView::new(
                vec![SelectionItem {
                    name: "Choose".into(),
                    description: None,
                    is_current: false,
                }],
                Some("Options".into()),
            )
            .with_command("/model"),
        ));
        for (width, height) in [(12, 1), (36, 1), (36, 2), (36, 3), (36, 4), (36, 5)] {
            let buf = paint(&pane, Rect::new(0, 0, width, height));
            let text = crate::tui::testing::render::buffer_to_string(&buf);
            assert!(text.contains("Choose"), "{width}x{height}: {text}");
            assert_eq!(text.contains("/model"), height == 5, "{text}");
        }
    }

    #[test]
    fn short_panels_scroll_within_one_wrapped_record_across_frames() {
        let area = Rect::new(0, 0, 40, 5);
        let source = ["A", "B", "C", "D", "E", "F"]
            .map(|letter| format!("{} ", letter.repeat(37)))
            .concat();
        for command in ["/memory show", "/diff"] {
            let mut pane = BottomPane::new();
            let view = InfoView::from_plain("Output", vec![source.clone()]).with_command(command);
            pane.push_view(Box::new(if command == "/diff" {
                view.with_data_rows()
            } else {
                view
            }));
            for expected in ["A", "B", "C", "D"] {
                assert!(pane.desired_height(area.width) > area.height);
                let buf = paint(&pane, area);
                assert!(pane.cursor_position(area).is_none());
                assert_eq!(row(&buf, 1).trim(), expected.repeat(37), "{command}");
                pane.handle_key(KeyEvent::new(KeyCode::Down, KeyModifiers::NONE));
            }
        }
    }

    #[test]
    fn command_form_cursor_tracks_its_field_with_or_without_a_frame() {
        let mut pane = BottomPane::new();
        let mut login = LoginView::new(LoginMode::Register);
        login.handle_key(KeyEvent::new(KeyCode::Tab, KeyModifiers::NONE));
        login.handle_key(KeyEvent::new(KeyCode::Char('X'), KeyModifiers::NONE));
        pane.push_view(Box::new(login));
        for (width, height) in [(16, 1), (32, 2), (32, 6), (80, 9)] {
            let area = Rect::new(4, 2, width, height);
            let buf = paint(&pane, area);
            let (x, y) = pane.cursor_position(area).expect("visible field caret");
            assert_eq!(buf[(x - 1, y)].symbol(), "X", "{width}x{height}");
            if height >= 6 {
                assert!(row(&buf, area.y).contains("/register"));
            }
        }
    }
}
