//! Background task switcher.
//!
//! Opened with Shift+Down or /tasks. The list, details and output share
//! the task registry and keep the user's conversation draft parked.

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use ratatui::{buffer::Buffer, layout::Rect};
use std::cell::Cell;

pub(crate) mod detail_render;
pub(crate) mod fanout_header;
pub(crate) mod list_render;
pub(crate) mod types;

pub(crate) use types::{
    BackgroundTaskFanoutMembership, BackgroundTaskKind, BackgroundTaskRow, BackgroundTaskRowInit,
    BackgroundTaskStatus, LiveControlState, Mode,
};

use list_render::background_task_list_entries;
use types::{BackgroundTaskStatusExt, PAGE_STEP, sort_rows};

use super::view::{
    BottomPaneView, BottomPaneViewAction, CancellationEvent, ViewActionDisposition,
    ViewActionRequest,
};

pub(crate) struct BackgroundTaskView {
    rows: Vec<BackgroundTaskRow>,
    selected: usize,
    completed: bool,
    mode: Mode,
    detail_scroll: Cell<usize>,
    pending_action: Option<ViewActionRequest>,
}

impl BackgroundTaskView {
    pub(crate) fn new(rows: Vec<BackgroundTaskRow>) -> Self {
        Self::new_with_selected(rows, None)
    }

    pub(crate) fn new_with_selected(
        rows: Vec<BackgroundTaskRow>,
        selected_id: Option<&str>,
    ) -> Self {
        let mut view = Self {
            rows: sort_rows(rows),
            selected: 0,
            completed: false,
            mode: Mode::List,
            detail_scroll: Cell::new(0),
            pending_action: None,
        };
        if let Some(selected_id) = selected_id
            && let Some(idx) = view.rows.iter().position(|row| row.id == selected_id)
        {
            view.selected = idx;
        } else if selected_id.is_none()
            && let Some(idx) = view
                .rows
                .iter()
                .position(|row| !row.dismissed && row.needs_attention)
        {
            view.selected = idx;
        }
        view.clamp_selection();
        view
    }

    pub(crate) fn replace_rows(&mut self, rows: Vec<BackgroundTaskRow>) {
        self.replace_rows_with_selected(rows, None);
    }

    pub(crate) fn replace_rows_with_selected(
        &mut self,
        rows: Vec<BackgroundTaskRow>,
        selected_id: Option<&str>,
    ) {
        let current_selected_id = self.rows.get(self.selected).map(|row| row.id.clone());
        let rows = sort_rows(rows);
        let selected_idx = selected_id.and_then(|id| rows.iter().position(|row| row.id == id));
        let fallback_idx = current_selected_id
            .as_ref()
            .and_then(|id| rows.iter().position(|row| row.id.as_str() == id))
            .or_else(|| rows.first().map(|_| 0));
        self.selected = selected_idx
            .or(fallback_idx)
            .unwrap_or(0)
            .min(rows.len().saturating_sub(1));
        let next_selected_id = rows.get(self.selected).map(|row| row.id.as_str());
        if current_selected_id.as_deref() != next_selected_id {
            self.mode = Mode::List;
            self.detail_scroll.set(0);
        }
        self.rows = rows;
        self.clamp_selection();
    }

    fn clamp_selection(&mut self) {
        if self.rows.is_empty() {
            self.selected = 0;
        } else {
            self.selected = self.selected.min(self.rows.len() - 1);
        }
    }

    fn selected_row(&self) -> Option<&BackgroundTaskRow> {
        self.rows.get(self.selected)
    }

    fn move_up(&mut self) {
        let indices = self.selectable_row_indices();
        if indices.is_empty() {
            return;
        }
        let pos = self.selected_visual_position(&indices).unwrap_or(0);
        let next_pos = if pos == 0 { indices.len() - 1 } else { pos - 1 };
        self.selected = indices[next_pos];
    }

    fn move_down(&mut self) {
        let indices = self.selectable_row_indices();
        if indices.is_empty() {
            return;
        }
        let pos = self.selected_visual_position(&indices).unwrap_or(0);
        self.selected = indices[(pos + 1) % indices.len()];
    }

    fn move_page_up(&mut self) {
        let indices = self.selectable_row_indices();
        if indices.is_empty() {
            return;
        }
        let pos = self.selected_visual_position(&indices).unwrap_or(0);
        self.selected = indices[pos.saturating_sub(PAGE_STEP)];
    }

    fn move_page_down(&mut self) {
        let indices = self.selectable_row_indices();
        if indices.is_empty() {
            return;
        }
        let pos = self.selected_visual_position(&indices).unwrap_or(0);
        self.selected = indices[pos.saturating_add(PAGE_STEP).min(indices.len() - 1)];
    }

    fn select_home(&mut self) {
        if let Some(idx) = self.selectable_row_indices().first() {
            self.selected = *idx;
        }
    }

    fn select_end(&mut self) {
        if let Some(idx) = self.selectable_row_indices().last() {
            self.selected = *idx;
        }
    }

    fn select_visible_ordinal(&mut self, ordinal: usize) {
        if let Some(idx) = self.selectable_row_indices().get(ordinal) {
            self.selected = *idx;
        }
    }

    fn selectable_row_indices(&self) -> Vec<usize> {
        background_task_list_entries(&self.rows)
            .into_iter()
            .filter_map(|entry| entry.row_index())
            .collect()
    }

    fn selected_visual_position(&self, indices: &[usize]) -> Option<usize> {
        indices.iter().position(|idx| *idx == self.selected)
    }

    fn request_stop(&mut self) {
        if let Some(row) = self.selected_row()
            && row.status.can_kill()
            && row.live_control.can_stop()
        {
            self.pending_action = Some(ViewActionRequest {
                action: BottomPaneViewAction::StopBackgroundTask {
                    task_id: row.id.clone(),
                },
                disposition: ViewActionDisposition::KeepOpen,
            });
        }
    }

    fn request_dismiss(&mut self) {
        if let Some(row) = self.selected_row()
            && row.can_dismiss()
        {
            self.pending_action = Some(ViewActionRequest {
                action: BottomPaneViewAction::DismissBackgroundTask {
                    task_id: row.id.clone(),
                },
                disposition: ViewActionDisposition::KeepOpen,
            });
        }
    }

    fn request_input(&mut self) {
        if let Some(row) = self.selected_row()
            && row.input_available
            && row.live_control.can_stop()
        {
            self.pending_action = Some(ViewActionRequest {
                action: BottomPaneViewAction::BeginShellInput {
                    task_id: row.id.clone(),
                },
                disposition: ViewActionDisposition::KeepOpen,
            });
        }
    }

    fn request_local_output(&mut self) {
        if let Some(row) = self.selected_row()
            && row.kind == BackgroundTaskKind::Shell
        {
            self.pending_action = Some(ViewActionRequest {
                action: BottomPaneViewAction::ViewShellOutput {
                    task_id: row.id.clone(),
                    attachment_epoch: None,
                },
                disposition: ViewActionDisposition::KeepOpen,
            });
        }
    }
}

impl BottomPaneView for BackgroundTaskView {
    fn command_path(&self) -> Option<&str> {
        Some("/tasks")
    }

    fn render(&self, area: Rect, buf: &mut Buffer) {
        if area.height == 0 || area.width == 0 {
            return;
        }
        match self.mode {
            Mode::List => list_render::render_list(&self.rows, self.selected, area, buf),
            Mode::Detail => {
                let scroll = detail_render::render_detail(
                    self.selected_row(),
                    area,
                    buf,
                    self.detail_scroll.get(),
                    |fallback_area, fallback_buf| {
                        list_render::render_list(
                            &self.rows,
                            self.selected,
                            fallback_area,
                            fallback_buf,
                        );
                    },
                );
                self.detail_scroll.set(scroll);
            }
        }
    }

    fn desired_height(&self, _width: u16) -> u16 {
        match self.mode {
            Mode::List => (background_task_list_entries(&self.rows).len().max(1) as u16)
                .saturating_add(1)
                .min(10),
            Mode::Detail => 14,
        }
    }

    fn handle_key(&mut self, key: KeyEvent) {
        if crate::tui::event::is_background_task_manage_key(&key) {
            self.completed = true;
            return;
        }
        if key
            .modifiers
            .intersects(KeyModifiers::CONTROL | KeyModifiers::ALT | KeyModifiers::SUPER)
        {
            return;
        }
        match self.mode {
            Mode::List => match key.code {
                KeyCode::Char('i') => self.request_input(),
                KeyCode::Char('v') => self.request_local_output(),
                KeyCode::Up | KeyCode::Char('k') => self.move_up(),
                KeyCode::Down | KeyCode::Char('j') => self.move_down(),
                KeyCode::PageUp => self.move_page_up(),
                KeyCode::PageDown => self.move_page_down(),
                KeyCode::Home => self.select_home(),
                KeyCode::End if !self.rows.is_empty() => self.select_end(),
                KeyCode::Char(ch) if ('1'..='9').contains(&ch) => {
                    self.select_visible_ordinal(ch as usize - '1' as usize);
                }
                KeyCode::Enter | KeyCode::Right | KeyCode::Char('o') | KeyCode::Char('O')
                    if !self.rows.is_empty() =>
                {
                    self.mode = Mode::Detail;
                    self.detail_scroll.set(0);
                }
                KeyCode::Char('d') | KeyCode::Char('D') => {
                    self.request_dismiss();
                }
                KeyCode::Char('s') | KeyCode::Char('S') | KeyCode::Char('x') | KeyCode::Delete => {
                    self.request_stop();
                }
                KeyCode::Esc | KeyCode::Left | KeyCode::Char('q') => self.completed = true,
                _ => {}
            },
            Mode::Detail => match key.code {
                KeyCode::Char('i') => self.request_input(),
                KeyCode::Char('v') => self.request_local_output(),
                KeyCode::Up | KeyCode::Char('k') => {
                    self.detail_scroll
                        .set(self.detail_scroll.get().saturating_sub(1));
                }
                KeyCode::Down | KeyCode::Char('j') => {
                    self.detail_scroll
                        .set(self.detail_scroll.get().saturating_add(1));
                }
                KeyCode::PageUp => {
                    self.detail_scroll
                        .set(self.detail_scroll.get().saturating_sub(PAGE_STEP));
                }
                KeyCode::PageDown => {
                    self.detail_scroll
                        .set(self.detail_scroll.get().saturating_add(PAGE_STEP));
                }
                KeyCode::Home => self.detail_scroll.set(0),
                KeyCode::End => self.detail_scroll.set(usize::MAX),
                KeyCode::Char('d') | KeyCode::Char('D') => {
                    self.request_dismiss();
                }
                KeyCode::Char('s') | KeyCode::Char('S') | KeyCode::Char('x') | KeyCode::Delete => {
                    self.request_stop();
                }
                KeyCode::Esc | KeyCode::Left => self.mode = Mode::List,
                KeyCode::Char('q') => self.completed = true,
                _ => {}
            },
        }
    }

    fn cursor_pos(&self, _area: Rect) -> Option<(u16, u16)> {
        None
    }

    fn is_complete(&self) -> bool {
        self.completed
    }

    fn take_action_request(&mut self) -> Option<ViewActionRequest> {
        self.pending_action.take()
    }

    fn on_ctrl_c(&mut self) -> CancellationEvent {
        self.completed = true;
        CancellationEvent::Consumed
    }

    fn refresh_background_task_rows(&mut self, rows: Vec<BackgroundTaskRow>) -> bool {
        self.replace_rows(rows);
        true
    }

    fn refresh_background_task_rows_selecting(
        &mut self,
        rows: Vec<BackgroundTaskRow>,
        selected_id: Option<&str>,
    ) -> bool {
        self.replace_rows_with_selected(rows, selected_id);
        true
    }

    fn accepts_background_task_rows(&self) -> bool {
        true
    }

    fn hint_keys(&self) -> Option<String> {
        let Some(row) = self.selected_row() else {
            return Some("Esc close".into());
        };
        let mut hints = match self.mode {
            Mode::List => vec!["Enter details", "Esc close", "↑↓ select"],
            Mode::Detail => vec!["Esc list"],
        };
        if row.status.can_kill() && row.live_control.can_stop() {
            hints.push("S stop");
        }
        if row.input_available && row.live_control.can_stop() {
            hints.push("I send input");
        }
        if row.kind == BackgroundTaskKind::Shell {
            hints.push("V output");
        }
        if row.can_dismiss() {
            hints.push("d dismiss");
        }
        if self.mode == Mode::Detail {
            hints.push("↑↓ scroll");
        }
        Some(hints.join(" · "))
    }

    fn owns_primary_canvas(&self) -> bool {
        true
    }

    fn reserve_status_footer(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tui::testing::render::{buffer_to_string, draw_widget};
    use crossterm::event::{KeyEventKind, KeyEventState, KeyModifiers};
    use ratatui::widgets::Widget;

    fn key(code: KeyCode) -> KeyEvent {
        KeyEvent {
            code,
            modifiers: KeyModifiers::NONE,
            kind: KeyEventKind::Press,
            state: KeyEventState::NONE,
        }
    }

    fn row(id: &str, status: &str, title: &str) -> BackgroundTaskRow {
        BackgroundTaskRow::shell(
            id,
            BackgroundTaskStatus::parse(status).expect("valid test status"),
            1500,
            title,
            Some(format!("/tmp/{id}.stdout")),
            Some("line one\nline two".to_string()),
            Some(17),
        )
    }

    fn row_without_output(id: &str, status: &str, title: &str) -> BackgroundTaskRow {
        BackgroundTaskRow::shell(
            id,
            BackgroundTaskStatus::parse(status).expect("valid test status"),
            1500,
            title,
            Some(format!("/tmp/{id}.stdout")),
            None,
            None,
        )
    }

    fn typed_row(
        id: &str,
        kind: BackgroundTaskKind,
        status: &str,
        title: &str,
    ) -> BackgroundTaskRow {
        BackgroundTaskRow::new(
            BackgroundTaskRowInit::new(id, kind, status, 1500, title).with_output(
                Some(format!("/tmp/{id}.stdout")),
                Some("line one\nline two".to_string()),
                Some(17),
            ),
        )
    }

    fn fanout(
        group_id: &str,
        target_count: usize,
        slot_index: usize,
    ) -> BackgroundTaskFanoutMembership {
        BackgroundTaskFanoutMembership {
            group_id: group_id.to_string(),
            group_title: "review fanout".to_string(),
            target_count,
            slot_index,
            slot_label: format!("slot task {slot_index}"),
        }
    }

    fn render(view: &BackgroundTaskView, width: u16, height: u16) -> String {
        struct ViewWidget<'a>(&'a BackgroundTaskView);
        impl Widget for ViewWidget<'_> {
            fn render(self, area: Rect, buf: &mut Buffer) {
                self.0.render(area, buf);
            }
        }
        buffer_to_string(&draw_widget(ViewWidget(view), width, height))
    }

    #[test]
    fn task_switcher_prioritizes_live_and_unobserved_work_without_hiding_history() {
        let mut rows = vec![row("running", "running", "build").with_timing(Some(5_000), None)];
        for index in 0..32 {
            let mut failed = row(&format!("failed-{index:02}"), "failed", "check")
                .with_timing(Some(index), Some(100 + index))
                .with_terminal_attention(false, false);
            failed.terminal_unobserved = index >= 17;
            rows.push(failed);
            rows.push(
                row(&format!("done-{index:02}"), "completed", "inspection")
                    .with_timing(Some(index), Some(1_000 + index))
                    .with_terminal_attention(false, false),
            );
        }
        let mut view = BackgroundTaskView::new(rows.clone());
        assert_eq!(
            view.rows.len(),
            65,
            "all retained outputs remain inspectable"
        );
        assert_eq!(view.rows[0].id, "running");
        assert!(view.rows[1..16].iter().all(|row| row.terminal_unobserved));
        assert_eq!(
            view.rows[16].id, "done-31",
            "recent history precedes old observed failures"
        );
        view.replace_rows_with_selected(rows, Some("failed-00"));
        assert_eq!(view.selected_row().unwrap().id, "failed-00");
        view.request_local_output();
        assert!(
            matches!(view.pending_action.as_ref().map(|request| &request.action),
            Some(BottomPaneViewAction::ViewShellOutput { task_id, .. }) if task_id == "failed-00")
        );
    }

    #[test]
    fn list_order_uses_activity_and_recency_without_elapsed_time_noise() {
        let view = BackgroundTaskView::new(vec![
            row("third", "completed", "third task").with_timing(Some(300), Some(350)),
            row("first", "running", "first task").with_timing(Some(100), None),
            row("second", "waiting_for_input", "second task").with_timing(Some(200), None),
        ]);

        assert_eq!(
            view.rows
                .iter()
                .map(|row| row.id.as_str())
                .collect::<Vec<_>>(),
            vec!["second", "first", "third"]
        );

        let refreshed = sort_rows(vec![
            row("third", "failed", "third task").with_timing(Some(300), Some(350)),
            BackgroundTaskRow::shell(
                "first",
                BackgroundTaskStatus::Completed,
                99_000,
                "first task",
                None,
                None,
                None,
            )
            .with_timing(Some(100), Some(400)),
            BackgroundTaskRow::shell(
                "second",
                BackgroundTaskStatus::Running,
                1,
                "second task",
                None,
                None,
                None,
            )
            .with_timing(Some(200), None),
        ]);
        assert_eq!(
            refreshed
                .iter()
                .map(|row| row.id.as_str())
                .collect::<Vec<_>>(),
            vec!["second", "third", "first"]
        );
    }

    #[test]
    fn list_keeps_fanout_slots_contiguous_and_in_slot_order() {
        let view = BackgroundTaskView::new(vec![
            row("slot-3", "failed", "third")
                .with_timing(Some(300), Some(350))
                .with_fanout(fanout("review-1", 3, 2)),
            row("unrelated", "running", "unrelated").with_timing(Some(150), None),
            row("slot-1", "completed", "first")
                .with_timing(Some(100), Some(180))
                .with_fanout(fanout("review-1", 3, 0)),
            row("slot-2", "running", "second")
                .with_timing(Some(200), None)
                .with_fanout(fanout("review-1", 3, 1)),
        ]);

        assert_eq!(
            view.rows
                .iter()
                .map(|row| row.id.as_str())
                .collect::<Vec<_>>(),
            vec!["slot-1", "slot-2", "slot-3", "unrelated"]
        );
    }

    #[test]
    fn refresh_preserves_selected_identity_when_fanout_activity_changes() {
        let mut view = BackgroundTaskView::new_with_selected(
            vec![
                row("unrelated", "running", "unrelated").with_timing(Some(100), None),
                row("slot-2", "running", "second")
                    .with_timing(Some(200), None)
                    .with_fanout(fanout("review-1", 3, 1)),
            ],
            Some("slot-2"),
        );
        assert_eq!(
            view.selected_row().map(|row| row.id.as_str()),
            Some("slot-2")
        );

        // Slot 2 completes while an older live slot is discovered. Re-rank
        // the group using current facts without changing selected identity.
        view.replace_rows(vec![
            row("slot-1", "running", "first")
                .with_timing(Some(50), None)
                .with_fanout(fanout("review-1", 3, 0)),
            row("unrelated", "running", "unrelated").with_timing(Some(100), None),
            row("slot-2", "completed", "second")
                .with_timing(Some(200), Some(300))
                .with_fanout(fanout("review-1", 3, 1)),
        ]);

        assert_eq!(
            view.rows
                .iter()
                .map(|row| row.id.as_str())
                .collect::<Vec<_>>(),
            vec!["unrelated", "slot-1", "slot-2"]
        );
        assert_eq!(
            view.selected_row().map(|row| row.id.as_str()),
            Some("slot-2")
        );
    }

    #[test]
    fn task_switcher_selects_attention_and_dismisses_terminal_shell() {
        let mut view = BackgroundTaskView::new(vec![
            row("done", "completed", "done task").with_terminal_attention(false, false),
            row("bad", "failed", "cancelled cargo check")
                .with_terminal_attention(true, true)
                .with_dismissible(true),
        ]);
        assert_eq!(view.selected_row().map(|row| row.id.as_str()), Some("bad"));

        view.handle_key(KeyEvent::new(KeyCode::Char('d'), KeyModifiers::NONE));
        let request = view.pending_action.take().expect("dismiss action");
        assert!(matches!(
            request.action,
            BottomPaneViewAction::DismissBackgroundTask { task_id } if task_id == "bad"
        ));

        view.replace_rows(vec![
            row("bad", "failed", "cancelled cargo check")
                .with_terminal_attention(true, true)
                .with_dismissible(true)
                .with_dismissed(true),
        ]);
        assert!(view.selected_row().is_some_and(|row| row.dismissed));
        view.handle_key(KeyEvent::new(KeyCode::Char('d'), KeyModifiers::NONE));
        assert!(view.pending_action.is_none(), "dismissal is idempotent");
    }

    #[test]
    fn dismiss_hint_requires_an_actionable_shell_warning() {
        let mut agent = BackgroundTaskView::new(vec![typed_row(
            "agent",
            BackgroundTaskKind::LocalAgent,
            "failed",
            "review auth",
        )]);
        agent.handle_key(key(KeyCode::Enter));
        let rendered = render(&agent, 120, 14);
        assert!(!rendered.contains("d dismiss"), "{rendered}");
        agent.handle_key(key(KeyCode::Char('d')));
        assert!(agent.pending_action.is_none());

        let mut cancelled = BackgroundTaskView::new(vec![
            row("cancelled", "cancelled", "quiet cancellation")
                .with_terminal_attention(false, false),
        ]);
        cancelled.handle_key(key(KeyCode::Enter));
        let rendered = render(&cancelled, 120, 14);
        assert!(!rendered.contains("d dismiss"), "{rendered}");
        cancelled.handle_key(key(KeyCode::Char('d')));
        assert!(cancelled.pending_action.is_none());

        let mut stale = BackgroundTaskView::new(vec![
            row("stale", "unavailable", "restored running task")
                .with_live_control(LiveControlState::StaleHandle)
                .with_terminal_attention(true, true),
        ]);
        stale.handle_key(key(KeyCode::Enter));
        let rendered = render(&stale, 120, 14);
        assert!(!rendered.contains("d dismiss"), "{rendered}");
        assert!(
            rendered.contains("no confirmed terminal result"),
            "{rendered}"
        );
        stale.handle_key(key(KeyCode::Char('d')));
        assert!(stale.pending_action.is_none());
    }

    #[test]
    fn new_with_selected_selects_matching_row_after_sort() {
        let view = BackgroundTaskView::new_with_selected(
            vec![
                row("done", "completed", "done task"),
                row("run", "running", "running task"),
                row("wait", "waiting_for_input", "waiting task"),
            ],
            Some("run"),
        );

        assert_eq!(view.selected_row().map(|row| row.id.as_str()), Some("run"));
    }

    #[test]
    fn list_renders_typed_task_kinds_beyond_shell() {
        let view = BackgroundTaskView::new(vec![
            typed_row(
                "agent-1",
                BackgroundTaskKind::LocalAgent,
                "waiting_for_input",
                "review auth flow",
            ),
            typed_row(
                "cloud-1",
                BackgroundTaskKind::CloudSession,
                "running",
                "remote plan run",
            ),
            typed_row(
                "main-1",
                BackgroundTaskKind::MainSession,
                "failed",
                "main turn",
            ),
            typed_row(
                "mon-1",
                BackgroundTaskKind::Monitor,
                "running",
                "watch tests",
            ),
        ]);

        let text = render(&view, 120, 8);
        assert!(text.contains("local agent"), "{text}");
        assert!(text.contains("cloud session"), "{text}");
        assert!(text.contains("main session"), "{text}");
        assert!(text.contains("monitor"), "{text}");
        assert!(
            text.find("review auth flow").unwrap() < text.find("remote plan run").unwrap(),
            "typed rows must retain deterministic identity order: {text}"
        );
        assert!(
            text.find("remote plan run").unwrap() < text.find("main turn").unwrap(),
            "a status transition must not promote a row and make the list jump: {text}"
        );
    }

    #[test]
    fn list_groups_fanout_local_agents_under_target_header() {
        let view = BackgroundTaskView::new(vec![
            typed_row(
                "agent-auth",
                BackgroundTaskKind::LocalAgent,
                "running",
                "auth review",
            )
            .with_fanout(fanout("review-1", 3, 0)),
            typed_row(
                "agent-storage",
                BackgroundTaskKind::LocalAgent,
                "cancelled",
                "storage review",
            )
            .with_fanout(fanout("review-1", 3, 1)),
            typed_row(
                "agent-api",
                BackgroundTaskKind::LocalAgent,
                "running",
                "API review",
            )
            .with_fanout(fanout("review-1", 3, 2)),
        ]);

        let text = render(&view, 120, 6);
        assert!(text.contains("review fanout"), "{text}");
        assert!(text.contains("3 target"), "{text}");
        assert!(text.contains("2 running"), "{text}");
        assert!(text.contains("1 stopped"), "{text}");
        assert!(text.contains("slot 1: slot task 0"), "{text}");
        assert!(text.contains("slot 2: slot task 1"), "{text}");
        assert!(text.contains("slot 3: slot task 2"), "{text}");
    }

    #[test]
    fn list_navigation_follows_visible_fanout_grouping_order() {
        let mut view = BackgroundTaskView::new_with_selected(
            vec![
                typed_row(
                    "agent-failed",
                    BackgroundTaskKind::LocalAgent,
                    "failed",
                    "failed review",
                )
                .with_fanout(fanout("review-1", 2, 0)),
                typed_row(
                    "standalone",
                    BackgroundTaskKind::Shell,
                    "running",
                    "cargo test",
                ),
                typed_row(
                    "agent-done",
                    BackgroundTaskKind::LocalAgent,
                    "completed",
                    "completed review",
                )
                .with_fanout(fanout("review-1", 2, 1)),
            ],
            Some("standalone"),
        );

        assert_eq!(
            view.selected_row().map(|row| row.id.as_str()),
            Some("standalone")
        );

        view.handle_key(key(KeyCode::Down));
        assert_eq!(
            view.selected_row().map(|row| row.id.as_str()),
            Some("agent-failed")
        );

        view.handle_key(key(KeyCode::Char('3')));
        assert_eq!(
            view.selected_row().map(|row| row.id.as_str()),
            Some("agent-done")
        );
    }

    #[test]
    fn narrow_list_preserves_status_and_command_preview_for_long_ids() {
        let view = BackgroundTaskView::new(vec![row(
            "bg-shell-1234567890abcdef",
            "running",
            "cargo test -p astra-cli --all-targets --all-features",
        )]);

        let text = render(&view, 48, 3);
        assert!(text.contains("running"), "{text}");
        assert!(text.contains("cargo"), "{text}");
        assert!(
            !text.contains("bg-shell-1234567890abcdef"),
            "long id should be compacted before it hides the command: {text}"
        );
    }

    #[test]
    fn narrow_detail_leaves_actions_to_the_same_footer_as_other_views() {
        let mut view = BackgroundTaskView::new(vec![row("bg-shell-1", "running", "long command")]);
        view.handle_key(key(KeyCode::Enter));

        let area = Rect::new(0, 0, 24, 1);
        let mut buffer = Buffer::empty(area);
        let hints = view
            .hint_keys()
            .expect("task details have a shortcut footer");
        super::super::render_hint_bar(&hints, area, &mut buffer);
        let text = buffer_to_string(&buffer);
        assert!(text.contains("Esc list · S stop"), "{text}");
        assert!(!render(&view, 24, 14).contains("actions:"));
    }

    #[test]
    fn enter_opens_detail_for_selected_row() {
        let mut view = BackgroundTaskView::new(vec![
            row("first", "running", "first command"),
            row("second", "running", "second command"),
        ]);
        view.handle_key(key(KeyCode::Down));
        view.handle_key(key(KeyCode::Enter));

        let text = render(&view, 90, 12);
        assert!(text.contains("second"));
        assert!(text.contains("shell"));
        assert!(text.contains("running"));
        assert!(text.contains("second command"));
        assert!(text.contains("/tmp/second.stdout"));
        assert!(text.contains("line one"));
        assert!(text.contains("Latest output"));
        let hints = view.hint_keys().unwrap();
        assert!(
            hints.contains("Esc list") && hints.contains("S stop"),
            "{hints}"
        );
    }

    #[test]
    fn detail_renders_output_offsets_lines_and_terminal_reason() {
        let mut view = BackgroundTaskView::new(vec![
            BackgroundTaskRow::shell(
                "fail",
                BackgroundTaskStatus::Failed,
                41_200,
                "npm test",
                Some("/tmp/fail.stdout".to_string()),
                Some("test failed".to_string()),
                Some(13_244),
            )
            .with_output_stats(Some(8192), Some(312))
            .with_terminal(Some(1), Some("exit code 1".to_string())),
        ]);

        view.handle_key(key(KeyCode::Enter));
        let text = render(&view, 100, 14);
        assert!(text.contains("offset 8192 -> 13244"), "{text}");
        assert!(text.contains("13244 bytes"), "{text}");
        assert!(text.contains("312 lines"), "{text}");
        assert!(text.contains("exit 1"), "{text}");
        assert!(text.contains("reason exit code 1"), "{text}");
    }

    #[test]
    fn detail_shows_local_capture_paths_for_interactive_shell() {
        let row = BackgroundTaskRow::shell(
            "task",
            BackgroundTaskStatus::Running,
            0,
            "interactive",
            None,
            None,
            None,
        )
        .with_local_capture_paths(Some(("/private/stdout".into(), "/private/stderr".into())));
        let mut view = BackgroundTaskView::new(vec![row]);
        view.handle_key(key(KeyCode::Enter));
        let text = render(&view, 100, 14);
        assert!(text.contains("local stdout /private/stdout"), "{text}");
        assert!(text.contains("local stderr /private/stderr"), "{text}");
    }

    #[test]
    fn detail_keeps_actionable_diagnostics_visible_and_scrolls_secondary_metadata() {
        let mut view = BackgroundTaskView::new(vec![
            BackgroundTaskRow::shell(
                "diagnostic",
                BackgroundTaskStatus::Failed,
                41_200,
                "cargo test --workspace",
                Some("/tmp/diagnostic.stdout".to_string()),
                Some("line one\nline two\nline three".to_string()),
                Some(13_244),
            )
            .with_output_stats(Some(8192), Some(312))
            .with_terminal(Some(1), Some("exit code 1".to_string()))
            .with_live_control(LiveControlState::StaleHandle)
            .with_no_recent_output(Some(47_000)),
        ]);

        view.handle_key(key(KeyCode::Enter));
        let top = render(&view, 120, 14);
        assert!(top.contains("reason exit code 1"), "{top}");
        assert!(
            top.contains("control restored snapshot · no live control"),
            "{top}"
        );
        assert!(
            top.contains("activity no output observed for 47.0s · advisory only"),
            "{top}"
        );
        assert!(top.contains("ref /tmp/diagnostic.stdout"), "{top}");

        // The low-priority counters may be below the initial viewport, but
        // detail navigation must make them reachable without losing the same
        // selected task or replacing the live output surface.
        view.handle_key(key(KeyCode::End));
        let bottom = render(&view, 120, 14);
        assert!(
            bottom.contains("cargo test --workspace · failed"),
            "{bottom}"
        );
        assert!(!bottom.contains("stale · failed"), "{bottom}");
        assert!(bottom.contains("output offset 8192 -> 13244"), "{bottom}");
        assert!(bottom.contains("exit 1"), "{bottom}");

        // Refreshing the same work unit must keep the reading position. A
        // resize still clamps that position to the new viewport instead of
        // exposing stale blank rows.
        let mut refreshed = view.rows[0].clone();
        refreshed.elapsed_ms = 42_000;
        view.replace_rows(vec![refreshed]);
        let refreshed_bottom = render(&view, 120, 14);
        assert!(
            refreshed_bottom.contains("output offset 8192 -> 13244"),
            "{refreshed_bottom}"
        );
        view.handle_key(key(KeyCode::End));
        let _narrow = render(&view, 120, 8);
        let resized = render(&view, 120, 20);
        assert!(resized.contains("reason exit code 1"), "{resized}");

        // Losing the selected task returns to the list. An approval or stop
        // action must never silently pick up the replacing task's identity.
        view.replace_rows(vec![row("replacement", "running", "replacement task")]);
        let replacement = render(&view, 120, 14);
        assert!(
            replacement.contains("Background tasks") && replacement.contains("replacement task"),
            "{replacement}"
        );
        assert!(view.hint_keys().unwrap().contains("Enter details"));
        view.handle_key(key(KeyCode::Enter));
        assert!(render(&view, 120, 14).contains("replacement task · running"));
    }

    #[test]
    fn detail_renders_started_ended_and_elapsed() {
        let mut view = BackgroundTaskView::new(vec![
            BackgroundTaskRow::shell(
                "timed",
                BackgroundTaskStatus::Completed,
                2_000,
                "cargo test",
                None,
                None,
                None,
            )
            .with_timing(Some(0), Some(2_000))
            .with_terminal_attention(false, false),
        ]);

        let list = render(&view, 120, 5);
        assert!(
            list.lines().any(|line| line.contains("Task")
                && line.contains("State")
                && line.contains("Time")),
            "{list}"
        );
        assert!(
            list.lines().any(|line| line.contains("cargo test")
                && line.contains("completed")
                && line.trim_end().ends_with("2.0s")),
            "{list}"
        );
        view.handle_key(key(KeyCode::Enter));
        let text = render(&view, 120, 10);
        assert!(text.contains("started 1970-01-01 00:00:00Z"), "{text}");
        assert!(text.contains("ended 1970-01-01 00:00:02Z"), "{text}");
        assert!(text.contains("elapsed 2.0s"), "{text}");
    }

    #[test]
    fn quiet_shell_remains_running_and_surfaces_factual_activity_advisory() {
        let mut view = BackgroundTaskView::new(vec![
            row("quiet", "running", "cargo test --workspace").with_no_recent_output(Some(47_000)),
        ]);

        let list = render(&view, 100, 5);
        assert!(list.contains("running"), "{list}");
        assert!(!list.contains("needs input"), "{list}");

        view.handle_key(key(KeyCode::Enter));
        let detail = render(&view, 100, 14);
        assert!(
            detail.contains("no output observed for 47.0s · advisory only"),
            "{detail}"
        );
    }

    #[test]
    fn waiting_for_input_renders_as_needs_input_not_internal_state() {
        let mut view =
            BackgroundTaskView::new(vec![row("wait", "waiting_for_input", "prompting command")]);

        let list = render(&view, 100, 5);
        assert!(list.contains("1 needs input"), "{list}");
        assert!(list.contains("needs input"), "{list}");
        assert!(!list.contains("waiting_for_input"), "{list}");

        view.handle_key(key(KeyCode::Enter));
        let detail = render(&view, 100, 8);
        assert!(detail.contains(" · needs input"), "{detail}");
        assert!(!detail.contains("waiting_for_input"), "{detail}");
    }

    #[test]
    fn pending_status_renders_explicitly() {
        let mut view =
            BackgroundTaskView::new(vec![row_without_output("queued", "pending", "queued task")]);

        let list = render(&view, 100, 4);
        assert!(list.contains("pending"), "{list}");
        assert!(!list.contains("unknown"), "{list}");

        view.handle_key(key(KeyCode::Enter));
        let detail = render(&view, 100, 10);
        assert!(detail.contains("Pending · no output yet"), "{detail}");
        assert!(!detail.contains("No output captured yet"), "{detail}");
    }

    #[test]
    fn restored_unavailable_shell_keeps_stale_label_without_cleanup_warning() {
        let mut view = BackgroundTaskView::new(vec![
            row("restored", "unavailable", "sleep 120")
                .with_live_control(LiveControlState::StaleHandle)
                .with_terminal_attention(true, true)
                .with_outcome_unknown(true),
        ]);

        let list = render(&view, 100, 5);
        assert!(list.contains("stale · unavailable"), "{list}");
        assert!(!list.contains("cleanup unconfirmed"), "{list}");
        assert!(!list.contains("outcome unknown"), "{list}");

        view.handle_key(key(KeyCode::Enter));
        let detail = render(&view, 100, 14);
        assert!(detail.contains("stale · unavailable"), "{detail}");
        assert!(!detail.contains("cleanup unconfirmed"), "{detail}");
        assert!(!detail.contains("outcome unknown"), "{detail}");
    }

    #[test]
    fn restored_outcome_unknown_remains_visible_after_dismissal() {
        let mut view = BackgroundTaskView::new(vec![
            row("failed", "failed", "cargo test")
                .with_live_control(LiveControlState::StaleHandle)
                .with_terminal(Some(1), None)
                .with_terminal_attention(true, true)
                .with_outcome_unknown(true)
                .with_dismissed(true),
        ]);

        let list = render(&view, 100, 5);
        assert!(
            list.contains("failed · exit 1 · unknown · dismissed"),
            "{list}"
        );
        assert!(!list.contains("cleanup unconfirmed"), "{list}");

        view.handle_key(key(KeyCode::Enter));
        let detail = render(&view, 100, 14);
        assert!(detail.contains("failed · dismissed"), "{detail}");
        assert!(detail.contains("warning outcome unknown"), "{detail}");
        assert!(!detail.contains("cleanup unconfirmed"), "{detail}");
    }

    #[test]
    fn restored_combined_notices_and_dismissal_fit_within_eighty_columns() {
        let mut view = BackgroundTaskView::new(vec![
            row("failed", "failed", "cargo test")
                .with_live_control(LiveControlState::StaleHandle)
                .with_terminal(Some(1), None)
                .with_terminal_attention(true, true)
                .with_outcome_unknown(true)
                .with_cleanup_unconfirmed(true)
                .with_dismissed(true),
        ]);

        let list = render(&view, 80, 5);
        assert!(
            list.contains("failed · exit 1 · unknown · cleanup · dismissed"),
            "{list}"
        );

        view.handle_key(key(KeyCode::Enter));
        let detail = render(&view, 80, 14);
        assert!(detail.contains("failed · dismissed"), "{detail}");
        assert!(detail.contains("warning outcome unknown"), "{detail}");
        assert!(detail.contains("warning cleanup unconfirmed"), "{detail}");
        assert!(!detail.contains("cleanup u…"), "{detail}");
    }

    #[test]
    fn restored_terminal_shells_render_as_history_with_exit_codes() {
        for (id, status, exit_code, expected) in [
            ("completed", "completed", 0, "completed · exit 0"),
            ("cancelled", "cancelled", 137, "stopped · exit 137"),
            ("failed", "failed", 1, "failed · exit 1"),
        ] {
            let mut view = BackgroundTaskView::new(vec![
                row(id, status, "sleep 120")
                    .with_live_control(LiveControlState::StaleHandle)
                    .with_terminal(Some(exit_code), None)
                    .with_terminal_attention(false, false),
            ]);

            let list = render(&view, 100, 5);
            assert!(list.contains(expected), "{list}");
            assert!(!list.contains("stale ·"), "{list}");

            view.handle_key(key(KeyCode::Enter));
            let detail = render(&view, 100, 14);
            assert!(
                detail.contains(expected.split(" · ").next().unwrap()),
                "{detail}"
            );
            assert!(detail.contains(&exit_code.to_string()), "{detail}");
            assert!(!detail.contains("stale ·"), "{detail}");
        }
    }

    #[test]
    fn short_detail_keeps_warnings_and_dismiss_reachable_above_output() {
        let mut task = row("failed", "failed", "build")
            .with_outcome_unknown(true)
            .with_cleanup_unconfirmed(true)
            .with_dismissible(true);
        task.output_tail = Some("one\ntwo\nthree\nfour\nfive\nsix\nseven\nlast".into());
        let mut view = BackgroundTaskView::new(vec![task]);
        view.handle_key(key(KeyCode::Enter));
        for height in [11, 6] {
            view.handle_key(key(KeyCode::Home));
            let mut seen = render(&view, 100, height);
            for _ in 0..2 {
                view.handle_key(key(KeyCode::Down));
                seen.push_str(&render(&view, 100, height));
            }
            for value in [
                "outcome unknown",
                "cleanup unconfirmed",
                "d dismiss",
                "last",
            ] {
                assert!(seen.contains(value), "{value} missing at {height}: {seen}");
            }
        }
    }

    #[test]
    fn restored_cancelled_shell_keeps_cleanup_warning_visible() {
        let mut view = BackgroundTaskView::new(vec![
            row("cancelled", "cancelled", "sleep 120")
                .with_live_control(LiveControlState::StaleHandle)
                .with_terminal(Some(137), None)
                .with_terminal_attention(true, true)
                .with_cleanup_unconfirmed(true)
                .with_dismissible(true),
        ]);

        let list = render(&view, 100, 5);
        assert!(list.contains("stopped · exit 137 · cleanup"), "{list}");
        assert!(!list.contains("stale · stopped"), "{list}");

        view.handle_key(key(KeyCode::Enter));
        let detail = render(&view, 100, 14);
        assert!(detail.contains(" · stopped"), "{detail}");
        assert!(detail.contains("warning cleanup unconfirmed"), "{detail}");
        assert!(detail.contains("137"), "{detail}");
        assert!(detail.contains("d dismiss"), "{detail}");
        assert!(
            !detail.contains("restored running/stopping state"),
            "{detail}"
        );
    }

    #[test]
    fn stale_snapshot_preserves_last_observed_status_and_disables_stop() {
        let mut view = BackgroundTaskView::new(vec![
            row_without_output("stale", "running", "restored long command")
                .with_live_control(LiveControlState::StaleHandle),
        ]);

        let list = render(&view, 100, 5);
        assert!(list.contains("running"), "{list}");
        assert!(list.contains("stale · running"), "{list}");
        assert!(!list.contains("1 running"), "{list}");
        assert!(list.contains("restored long command"), "{list}");

        view.handle_key(key(KeyCode::Enter));
        let detail = render(&view, 100, 12);
        assert!(detail.contains("stale · running"), "{detail}");
        assert!(
            detail.contains("control restored snapshot · no live control"),
            "{detail}"
        );
        assert!(
            detail.contains("No output retained · last known status"),
            "{detail}"
        );
        let hints = view.hint_keys().expect("available actions");
        assert!(!hints.contains("S stop"), "{hints}");
        assert!(!detail.contains("No output captured yet"), "{detail}");
        assert!(hints.contains("Esc list"), "{hints}");
        assert!(!detail.contains("stop"), "{detail}");

        view.handle_key(key(KeyCode::Char('s')));
        assert!(
            view.take_action_request().is_none(),
            "stale handles must not emit stop actions"
        );
    }

    #[test]
    fn accepted_stop_is_visible_and_cannot_be_requested_twice() {
        let mut view = BackgroundTaskView::new(vec![row_without_output(
            "stopping",
            "stopping",
            "long command",
        )]);

        let list = render(&view, 100, 5);
        assert!(list.contains("1 stopping"), "{list}");
        assert!(
            list.lines()
                .any(|line| line.contains("long command") && line.contains("stopping")),
            "{list}"
        );

        view.handle_key(key(KeyCode::Enter));
        let detail = render(&view, 100, 10);
        assert!(detail.contains("long command · stopping"), "{detail}");
        assert!(
            detail.contains("Stopping · no output captured yet"),
            "{detail}"
        );
        assert!(!detail.contains("stop · return"), "{detail}");

        view.handle_key(key(KeyCode::Char('s')));
        assert!(view.take_action_request().is_none());
    }

    #[test]
    fn stop_action_emits_selected_task_id_and_keeps_view_open() {
        let mut view = BackgroundTaskView::new(vec![
            row("first", "running", "first command"),
            row("second", "running", "second command"),
        ]);
        view.handle_key(key(KeyCode::Down));
        view.handle_key(key(KeyCode::Char('s')));

        assert_eq!(
            view.take_action_request(),
            Some(ViewActionRequest {
                action: BottomPaneViewAction::StopBackgroundTask {
                    task_id: "second".into(),
                },
                disposition: ViewActionDisposition::KeepOpen,
            })
        );
        assert!(view.take_action_request().is_none());
        assert!(!view.is_complete());
    }

    #[test]
    fn stop_is_inert_for_terminal_rows() {
        let mut view = BackgroundTaskView::new(vec![row("done", "completed", "done task")]);
        view.handle_key(key(KeyCode::Char('s')));

        assert!(view.take_action_request().is_none());
        assert!(!view.is_complete());
    }

    #[test]
    fn refresh_preserves_selection_by_id() {
        let mut view = BackgroundTaskView::new(vec![
            row("first", "running", "first command"),
            row("second", "running", "second command"),
        ]);
        view.handle_key(key(KeyCode::Down));
        view.replace_rows(vec![
            row("second", "waiting_for_input", "second command"),
            row("first", "running", "first command"),
        ]);

        assert_eq!(
            view.selected_row().map(|row| row.id.as_str()),
            Some("second")
        );
    }

    #[test]
    fn refresh_can_select_explicit_id_after_sort() {
        let mut view = BackgroundTaskView::new(vec![
            row("first", "running", "first command"),
            row("second", "running", "second command"),
        ]);

        view.replace_rows_with_selected(
            vec![
                row("first", "running", "first command"),
                row("new", "waiting_for_input", "new command"),
                row("second", "running", "second command"),
            ],
            Some("new"),
        );

        assert_eq!(view.selected_row().map(|row| row.id.as_str()), Some("new"));
    }

    #[test]
    fn esc_from_detail_returns_to_list_and_q_closes() {
        let mut view = BackgroundTaskView::new(vec![row("task", "running", "cmd")]);
        view.handle_key(key(KeyCode::Enter));
        view.handle_key(key(KeyCode::Esc));

        let text = render(&view, 80, 5);
        assert!(text.contains("Background tasks"));
        assert!(!view.is_complete());

        view.handle_key(key(KeyCode::Char('q')));
        assert!(view.is_complete());
    }

    #[test]
    fn detail_is_the_live_output_surface_without_a_transcript_action() {
        let mut view = BackgroundTaskView::new(vec![
            row("first", "running", "first command"),
            row("second", "running", "second command"),
        ]);
        view.handle_key(key(KeyCode::Down));
        view.handle_key(key(KeyCode::Enter));
        view.handle_key(key(KeyCode::Char('o')));

        assert!(view.take_action_request().is_none());
        assert!(!view.is_complete());
    }

    #[test]
    fn local_output_is_available_when_shell_stdin_is_closed() {
        let mut view = BackgroundTaskView::new(vec![row("shell", "running", "command")]);
        assert!(!view.selected_row().unwrap().input_available);
        view.handle_key(key(KeyCode::Char('v')));
        assert!(
            matches!(view.take_action_request(), Some(ViewActionRequest {
            action: BottomPaneViewAction::ViewShellOutput { task_id, attachment_epoch: None },
            disposition: ViewActionDisposition::KeepOpen,
        }) if task_id == "shell")
        );
    }

    #[test]
    fn local_agent_detail_keeps_output_in_panel_and_offers_stop() {
        let mut view = BackgroundTaskView::new(vec![typed_row(
            "agent-1",
            BackgroundTaskKind::LocalAgent,
            "running",
            "review auth flow",
        )]);
        view.handle_key(key(KeyCode::Enter));

        let detail = render(&view, 80, 12);
        assert!(view.hint_keys().unwrap().contains("S stop"));
        assert!(detail.contains("Latest output"), "{detail}");
        assert!(detail.contains("review auth flow · running"), "{detail}");

        view.handle_key(key(KeyCode::Char('o')));
        assert!(view.take_action_request().is_none());

        view.handle_key(key(KeyCode::Char('s')));
        assert!(matches!(
            view.take_action_request(),
            Some(ViewActionRequest {
                action: BottomPaneViewAction::StopBackgroundTask { task_id },
                disposition: ViewActionDisposition::KeepOpen,
            }) if task_id == "agent-1"
        ));
    }

    #[test]
    fn detail_prioritizes_the_newest_output_lines() {
        let output = (0..12)
            .map(|index| format!("line-{index:02}"))
            .collect::<Vec<_>>()
            .join("\n");
        let mut view = BackgroundTaskView::new(vec![BackgroundTaskRow::shell(
            "tail",
            BackgroundTaskStatus::Running,
            1_500,
            "streaming command",
            Some("/tmp/tail.stdout".into()),
            Some(output),
            Some(95),
        )]);
        view.handle_key(key(KeyCode::Enter));

        let detail = render(&view, 80, 14);
        assert!(detail.contains("line-11"), "{detail}");
        assert!(detail.contains("line-10"), "{detail}");
        assert!(!detail.contains("line-00"), "{detail}");
        assert!(view.hint_keys().unwrap().contains("S stop"));
    }
}
