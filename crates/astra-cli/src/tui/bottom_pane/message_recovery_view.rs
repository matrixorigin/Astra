use std::cell::Cell;

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use ratatui::{
    buffer::Buffer,
    layout::Rect,
    style::{Style, Stylize},
    text::{Line, Span},
    widgets::{Paragraph, Widget, Wrap},
};

use super::{
    PendingUserIntent, PendingUserIntentCustody, PendingUserIntentTarget,
    paste_burst::{BurstDecision, PasteBurstDetector},
    view::{
        BottomPaneView, BottomPaneViewAction, CancellationEvent, ViewActionDisposition,
        ViewActionRequest,
    },
};

const PAGE_STEP: usize = 5;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    List,
    Detail,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ConfirmationOperation {
    Discard,
    Restore,
}

#[derive(Clone, PartialEq, Eq)]
struct PendingConfirmation {
    operation: ConfirmationOperation,
    intent_id: String,
}

#[derive(Clone, PartialEq, Eq)]
struct MessageRow {
    intent: PendingUserIntent,
    notice: Option<String>,
}

/// A local-only projection of pending root messages. Opening or navigating
/// this view performs no authentication, network, or model-turn operation.
pub(crate) struct MessageRecoveryView {
    rows: Vec<MessageRow>,
    selected: usize,
    mode: Mode,
    list_scroll: Cell<usize>,
    detail_scroll: Cell<usize>,
    detail_max_scroll: Cell<usize>,
    confirmation: Option<PendingConfirmation>,
    paste_burst: PasteBurstDetector,
    pending_action: Option<ViewActionRequest>,
    completed: bool,
}

impl MessageRecoveryView {
    pub(crate) fn new(intents: Vec<PendingUserIntent>) -> Self {
        Self {
            rows: intents
                .into_iter()
                .map(|intent| MessageRow {
                    intent,
                    notice: None,
                })
                .collect(),
            selected: 0,
            mode: Mode::List,
            list_scroll: Cell::new(0),
            detail_scroll: Cell::new(0),
            detail_max_scroll: Cell::new(0),
            confirmation: None,
            paste_burst: PasteBurstDetector::new(),
            pending_action: None,
            completed: false,
        }
    }

    fn selected_row(&self) -> Option<&MessageRow> {
        self.rows.get(self.selected)
    }

    fn selected_row_mut(&mut self) -> Option<&mut MessageRow> {
        self.rows.get_mut(self.selected)
    }

    fn reject_input(&mut self, message: &str) {
        if let Some(row) = self.selected_row_mut() {
            row.notice = Some(message.to_owned());
        }
    }

    fn move_up(&mut self) {
        self.selected = self.selected.saturating_sub(1);
    }

    fn move_down(&mut self) {
        if self.selected + 1 < self.rows.len() {
            self.selected += 1;
        }
    }

    fn intent_visible_in(intent: &PendingUserIntent, session_id: Option<&str>, epoch: u64) -> bool {
        if !matches!(intent.target, PendingUserIntentTarget::ActiveRun) {
            return false;
        }
        intent.root_scope.as_ref().is_none_or(|scope| {
            scope.visible_in(session_id, epoch)
                || (intent.status == astra_turn_types::UserIntentStatus::Returned
                    && scope.returned_unbound_visible_in(session_id))
        })
    }

    fn status(row: &MessageRow) -> String {
        let intent = &row.intent;
        if intent.status == astra_turn_types::UserIntentStatus::Returned {
            return "Local only · not used by the server".into();
        }
        if intent.custody == PendingUserIntentCustody::Unconfirmed {
            if intent.status == astra_turn_types::UserIntentStatus::AcceptedRemote {
                return "Server received · outcome unknown".into();
            }
            if intent
                .root_scope
                .as_ref()
                .is_some_and(|scope| scope.originating_turn_is_active())
            {
                return "Delivery unknown · waiting for the current task".into();
            }
            return "Delivery unknown · no message was resent".into();
        }
        match intent.status {
            astra_turn_types::UserIntentStatus::AcceptedRemote => {
                "Server received · waiting for the current task".into()
            }
            astra_turn_types::UserIntentStatus::Applied => "Server confirmed applied".into(),
            _ => "Waiting locally".into(),
        }
    }

    fn preview(text: &str) -> String {
        let preview = text
            .lines()
            .map(str::trim)
            .find(|line| !line.is_empty())
            .unwrap_or("");
        let mut chars = preview.chars();
        let preview: String = chars.by_ref().take(72).collect();
        if chars.next().is_some() {
            format!("{preview}…")
        } else {
            preview.to_string()
        }
    }

    fn request_restore(&mut self) {
        let Some(row) = self.selected_row() else {
            return;
        };
        if row.intent.status != astra_turn_types::UserIntentStatus::Returned {
            return;
        }
        self.confirmation = Some(PendingConfirmation {
            operation: ConfirmationOperation::Restore,
            intent_id: row.intent.intent_id.clone(),
        });
    }

    fn request_check(&mut self) {
        let Some(row) = self.selected_row() else {
            return;
        };
        if row.intent.custody != PendingUserIntentCustody::Unconfirmed {
            return;
        }
        let intent_id = row.intent.intent_id.clone();
        let available = row
            .intent
            .root_scope
            .as_ref()
            .is_some_and(|scope| scope.recovery_context().is_some());
        if !available {
            self.reject_input(
                "Status check is available after the original task ends with a valid server identity; no message was resent.",
            );
            return;
        }
        self.pending_action = Some(ViewActionRequest {
            action: BottomPaneViewAction::CheckUnconfirmedRootGuidance { intent_id },
            disposition: ViewActionDisposition::KeepOpen,
        });
    }

    fn request_copy(&mut self) {
        let Some(row) = self.selected_row() else {
            return;
        };
        if row.intent.custody != PendingUserIntentCustody::Unconfirmed {
            return;
        }
        self.pending_action = Some(ViewActionRequest {
            action: BottomPaneViewAction::CopyUnconfirmedRootGuidance {
                intent_id: row.intent.intent_id.clone(),
                text: row.intent.text.clone(),
            },
            disposition: ViewActionDisposition::KeepOpen,
        });
    }

    fn request_discard(&mut self) {
        let Some(row) = self.selected_row() else {
            return;
        };
        if row.intent.custody != PendingUserIntentCustody::Unconfirmed {
            return;
        }
        self.confirmation = Some(PendingConfirmation {
            operation: ConfirmationOperation::Discard,
            intent_id: row.intent.intent_id.clone(),
        });
    }

    fn confirm_selection(&mut self) {
        let Some(confirmation) = self.confirmation.take() else {
            return;
        };
        let Some(row) = self
            .rows
            .iter()
            .find(|row| row.intent.intent_id == confirmation.intent_id)
        else {
            return;
        };
        let action = match confirmation.operation {
            ConfirmationOperation::Discard
                if row.intent.custody == PendingUserIntentCustody::Unconfirmed =>
            {
                BottomPaneViewAction::DismissUnconfirmedRootGuidance {
                    intent_id: confirmation.intent_id,
                }
            }
            ConfirmationOperation::Restore
                if row.intent.status == astra_turn_types::UserIntentStatus::Returned =>
            {
                BottomPaneViewAction::RecoverReturnedRootGuidance {
                    intent_id: confirmation.intent_id,
                }
            }
            _ => return,
        };
        self.mode = Mode::List;
        // Keep the modal alive until the user explicitly closes it. Trailing
        // keys from the same input burst must never reach the composer.
        self.pending_action = Some(ViewActionRequest {
            action,
            disposition: ViewActionDisposition::KeepOpen,
        });
    }

    fn request_next(&mut self) {
        let Some(row) = self.selected_row() else {
            return;
        };
        self.pending_action = Some(ViewActionRequest {
            action: BottomPaneViewAction::NextRecoverableGuidance {
                after_intent_id: row.intent.intent_id.clone(),
            },
            disposition: ViewActionDisposition::KeepOpen,
        });
    }

    fn suppress_paste_burst_key(&mut self, key: KeyEvent, now: std::time::Instant) -> bool {
        let modified = key
            .modifiers
            .intersects(KeyModifiers::CONTROL | KeyModifiers::ALT | KeyModifiers::SUPER);
        if let KeyCode::Char(c) = key.code
            && !modified
        {
            let fast_input = self.paste_burst.plain_input(now).is_some();
            let decision = self.paste_burst.on_char(c, now);
            if fast_input || matches!(decision, BurstDecision::Buffered) {
                // This view has no editor tick to flush the detector. Drop the
                // bytes immediately, keeping only the trailing-key guard.
                self.paste_burst.cancel(now);
                self.confirmation = None;
                self.reject_input("Input not inserted · read-only");
                return true;
            }
            return false;
        }
        if self.paste_burst.guarded_input(now).is_some() {
            self.confirmation = None;
            return true;
        }
        false
    }

    fn ensure_selected_visible(&self, height: usize) {
        if self.rows.is_empty() || height == 0 {
            self.list_scroll.set(0);
            return;
        }
        let mut scroll = self
            .list_scroll
            .get()
            .min(self.rows.len().saturating_sub(height.min(self.rows.len())));
        if self.selected < scroll {
            scroll = self.selected;
        } else if self.selected >= scroll + height {
            scroll = self.selected + 1 - height;
        }
        self.list_scroll.set(scroll);
    }

    fn scroll_detail_to(&self, position: usize) {
        self.detail_scroll
            .set(position.min(self.detail_max_scroll.get()));
    }

    fn detail_logical_lines<'a>(
        row: &'a MessageRow,
        status: &'a str,
        theme: &crate::tui::theme::Theme,
    ) -> impl Iterator<Item = (&'a str, Style)> {
        let header = [(status, Style::default().bold()), ("", Style::default())];
        let body = row
            .intent
            .text
            .split('\n')
            .map(|line| (line, Style::default()));
        let notice = row.notice.as_deref().into_iter().flat_map(move |text| {
            [
                ("", Style::default()),
                (text, Style::default().fg(theme.warn)),
            ]
        });
        header.into_iter().chain(body).chain(notice)
    }

    fn wrapped_row_count(text: &str, width: usize) -> usize {
        let width = width.max(1);
        if text.is_empty() {
            return 1;
        }
        let sanitized = crate::tui::render::line_utils::sanitize_terminal_text_for_buffer(text);
        if sanitized.is_empty() {
            return 1;
        }
        if sanitized.bytes().all(|b| (0x20..=0x7e).contains(&b)) {
            return sanitized.len().div_ceil(width);
        }
        let mut max_row = 0usize;
        crate::tui::wrapping::walk_data_line(&sanitized, width, |_, _, row, _| {
            max_row = row;
            true
        });
        max_row + 1
    }

    fn collect_wrapped_slice(
        text: &str,
        style: Style,
        width: usize,
        start_row: usize,
        end_row: usize,
        out: &mut Vec<Line<'static>>,
    ) {
        if start_row >= end_row {
            return;
        }
        let width = width.max(1);
        if text.is_empty() {
            if start_row == 0 {
                out.push(Line::from("").style(style));
            }
            return;
        }
        let sanitized = crate::tui::render::line_utils::sanitize_terminal_text_for_buffer(text);
        if sanitized.is_empty() {
            if start_row == 0 {
                out.push(Line::from("").style(style));
            }
            return;
        }
        if sanitized.bytes().all(|b| (0x20..=0x7e).contains(&b)) {
            let total_rows = sanitized.len().div_ceil(width);
            let limit = end_row.min(total_rows);
            for row in start_row..limit {
                let start = row * width;
                let end = (start + width).min(sanitized.len());
                out.push(Line::from(sanitized[start..end].to_owned()).style(style));
            }
            return;
        }
        let needed = end_row - start_row;
        let mut rows: Vec<String> = Vec::with_capacity(needed);
        crate::tui::wrapping::walk_data_line(&sanitized, width, |_, part, row, _| {
            if row >= end_row {
                return false;
            }
            if row >= start_row {
                let rel = row - start_row;
                while rows.len() <= rel {
                    rows.push(String::new());
                }
                rows[rel].push_str(part);
            }
            true
        });
        if rows.is_empty() && start_row == 0 {
            out.push(Line::from("").style(style));
            return;
        }
        for row_text in rows {
            out.push(Line::from(row_text).style(style));
        }
    }

    fn refresh_rows(
        &mut self,
        intents: &[&PendingUserIntent],
        session_id: Option<&str>,
        epoch: u64,
    ) -> bool {
        let visible: Vec<_> = intents
            .iter()
            .copied()
            .filter(|intent| Self::intent_visible_in(intent, session_id, epoch))
            .collect();
        let selected_id = self.selected_row().map(|row| row.intent.intent_id.clone());
        let mut refreshed = Vec::with_capacity(visible.len() + 1);

        // Pending rows always come from the canonical collection. An Applied
        // row may remain only as a terminal outcome in this already-open view.
        for old_row in &self.rows {
            if let Some(intent) = visible
                .iter()
                .copied()
                .find(|intent| intent.intent_id == old_row.intent.intent_id)
            {
                refreshed.push(MessageRow {
                    intent: intent.clone(),
                    notice: old_row.notice.clone(),
                });
            } else if old_row.intent.status == astra_turn_types::UserIntentStatus::Applied
                && Self::intent_visible_in(&old_row.intent, session_id, epoch)
            {
                refreshed.push(old_row.clone());
            }
        }
        for intent in visible {
            if !self
                .rows
                .iter()
                .any(|row| row.intent.intent_id == intent.intent_id)
            {
                refreshed.push(MessageRow {
                    intent: intent.clone(),
                    notice: None,
                });
            }
        }

        let preserved_selection = selected_id.as_ref().and_then(|intent_id| {
            refreshed
                .iter()
                .position(|row| &row.intent.intent_id == intent_id)
        });
        let selected = preserved_selection
            .unwrap_or_else(|| self.selected.min(refreshed.len().saturating_sub(1)));
        let confirmation_invalidated = self.confirmation.as_ref().is_some_and(|confirmation| {
            refreshed.get(selected).is_none_or(|row| {
                row.intent.intent_id != confirmation.intent_id
                    || match confirmation.operation {
                        ConfirmationOperation::Discard => {
                            row.intent.custody != PendingUserIntentCustody::Unconfirmed
                        }
                        ConfirmationOperation::Restore => {
                            row.intent.status != astra_turn_types::UserIntentStatus::Returned
                        }
                    }
            })
        });
        if confirmation_invalidated {
            self.confirmation = None;
        }
        let changed =
            self.rows != refreshed || self.selected != selected || confirmation_invalidated;
        if changed {
            self.rows = refreshed;
            self.selected = selected;
            if preserved_selection.is_none() {
                self.detail_scroll.set(0);
                self.detail_max_scroll.set(0);
            }
        }
        changed
    }
}

impl BottomPaneView for MessageRecoveryView {
    fn command_path(&self) -> Option<&str> {
        Some("/messages")
    }

    fn visible_in_attachment(&self, session_id: Option<&str>, epoch: u64) -> bool {
        self.rows
            .iter()
            .all(|row| Self::intent_visible_in(&row.intent, session_id, epoch))
    }

    fn refresh_message_recovery_rows(
        &mut self,
        intents: &[&PendingUserIntent],
        session_id: Option<&str>,
        epoch: u64,
    ) -> bool {
        self.refresh_rows(intents, session_id, epoch)
    }

    fn select_message_recovery(&mut self, intent_id: &str) -> bool {
        let Some(index) = self
            .rows
            .iter()
            .position(|row| row.intent.intent_id == intent_id)
        else {
            return false;
        };
        self.selected = index;
        self.mode = Mode::List;
        self.confirmation = None;
        self.detail_scroll.set(0);
        self.detail_max_scroll.set(0);
        true
    }

    fn render(&self, area: Rect, buf: &mut Buffer) {
        if area.height == 0 || area.width == 0 {
            return;
        }
        let theme = crate::tui::theme::current();
        if let Some(confirmation) = &self.confirmation {
            self.render_confirmation(confirmation, area, buf);
            return;
        }
        match self.mode {
            Mode::List => {
                if self.rows.is_empty() {
                    Paragraph::new("No messages waiting for delivery or recovery.")
                        .style(Style::default().fg(theme.dim))
                        .render(area, buf);
                    return;
                }
                let notice = self.selected_row().and_then(|row| row.notice.as_deref());
                let height = area.height - u16::from(notice.is_some() && area.height > 1);
                self.ensure_selected_visible(height as usize);
                let scroll = self.list_scroll.get();
                let lines = self
                    .rows
                    .iter()
                    .enumerate()
                    .skip(scroll)
                    .take(height as usize)
                    .map(|(index, row)| {
                        let marker = if index == self.selected { "› " } else { "  " };
                        let status = match (area.height, notice) {
                            (1, Some(text)) => Span::styled(text, Style::default().fg(theme.warn)),
                            _ => Span::styled(Self::status(row), Style::default().fg(theme.fg)),
                        };
                        Line::from(vec![
                            Span::styled(marker, Style::default().fg(theme.accent)),
                            status,
                            Span::styled(
                                format!(" · {}", Self::preview(&row.intent.text)),
                                Style::default().fg(theme.dim),
                            ),
                        ])
                    });
                let mut lines: Vec<_> = lines.collect();
                if let Some(text) = notice
                    && area.height > 1
                {
                    lines.push(Line::from(text).style(Style::default().fg(theme.warn)));
                }
                Paragraph::new(lines).render(area, buf);
            }
            Mode::Detail => {
                let Some(row) = self.selected_row() else {
                    self.completed_view(area, buf);
                    return;
                };
                let width = usize::from(area.width);
                let viewport_height = usize::from(area.height);
                let status = Self::status(row);
                let total_rows: usize = Self::detail_logical_lines(row, &status, theme)
                    .map(|(text, _)| Self::wrapped_row_count(text, width))
                    .fold(0usize, usize::saturating_add);
                let max_scroll = total_rows.saturating_sub(viewport_height);
                self.detail_max_scroll.set(max_scroll);
                let scroll = self.detail_scroll.get().min(max_scroll);
                self.detail_scroll.set(scroll);

                let visible_end = scroll.saturating_add(viewport_height);
                let mut visible_lines = Vec::with_capacity(viewport_height);
                let mut row_offset = 0usize;
                for (text, style) in Self::detail_logical_lines(row, &status, theme) {
                    if row_offset >= visible_end {
                        break;
                    }
                    let line_rows = Self::wrapped_row_count(text, width);
                    let line_end = row_offset.saturating_add(line_rows);
                    if line_end > scroll {
                        let start_in_line = scroll.saturating_sub(row_offset);
                        let end_in_line = visible_end.min(line_end).saturating_sub(row_offset);
                        Self::collect_wrapped_slice(
                            text,
                            style,
                            width,
                            start_in_line,
                            end_in_line,
                            &mut visible_lines,
                        );
                    }
                    row_offset = line_end;
                }
                Paragraph::new(visible_lines).render(area, buf);
            }
        }
    }

    fn desired_height(&self, _width: u16) -> u16 {
        if self.confirmation.is_some() {
            return 7;
        }
        match self.mode {
            Mode::List => (self.rows.len().max(1) as u16).saturating_add(1).min(10),
            Mode::Detail => 14,
        }
    }

    fn handle_key_at(&mut self, key: KeyEvent, now: std::time::Instant) {
        let modified = key
            .modifiers
            .intersects(KeyModifiers::CONTROL | KeyModifiers::ALT | KeyModifiers::SUPER);
        if key.code == KeyCode::Esc && !modified {
            self.handle_key(key);
            return;
        }
        if !self.suppress_paste_burst_key(key, now) {
            self.handle_key(key);
        }
    }

    fn handle_key(&mut self, key: KeyEvent) {
        if self.confirmation.is_some() {
            let modified = key
                .modifiers
                .intersects(KeyModifiers::CONTROL | KeyModifiers::ALT | KeyModifiers::SUPER);
            match key.code {
                KeyCode::Char('y') | KeyCode::Char('Y') if !modified => {
                    self.confirm_selection();
                }
                KeyCode::Char('n') | KeyCode::Char('N') | KeyCode::Esc if !modified => {
                    self.confirmation = None;
                }
                _ => self.confirmation = None,
            }
            return;
        }
        if key.modifiers == KeyModifiers::ALT {
            match key.code {
                KeyCode::Char('n')
                    if self.mode == Mode::Detail
                        && self.selected_row().is_some_and(|row| {
                            row.intent.custody == PendingUserIntentCustody::Unconfirmed
                        }) =>
                {
                    self.request_check();
                }
                KeyCode::Char('n') => self.request_next(),
                KeyCode::Char('c') => self.request_copy(),
                KeyCode::Char('d') => self.request_discard(),
                _ => {}
            }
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
                KeyCode::Up | KeyCode::Char('k') => self.move_up(),
                KeyCode::Down | KeyCode::Char('j') => self.move_down(),
                KeyCode::PageUp => self.selected = self.selected.saturating_sub(PAGE_STEP),
                KeyCode::PageDown => {
                    self.selected =
                        (self.selected + PAGE_STEP).min(self.rows.len().saturating_sub(1));
                }
                KeyCode::Home => self.selected = 0,
                KeyCode::End => self.selected = self.rows.len().saturating_sub(1),
                KeyCode::Enter | KeyCode::Right | KeyCode::Char('o') if !self.rows.is_empty() => {
                    self.mode = Mode::Detail;
                    self.detail_scroll.set(0);
                    self.detail_max_scroll.set(0);
                }
                KeyCode::Char('r') | KeyCode::Char('R') => self.request_restore(),
                KeyCode::Char('n') | KeyCode::Char('N') => self.request_next(),
                KeyCode::Char('c') | KeyCode::Char('C') => self.request_check(),
                KeyCode::Char('y') | KeyCode::Char('Y') => self.request_copy(),
                KeyCode::Char('d') | KeyCode::Char('D') => self.request_discard(),
                KeyCode::Esc | KeyCode::Left => self.completed = true,
                _ => {}
            },
            Mode::Detail => match key.code {
                KeyCode::Up | KeyCode::Char('k') => {
                    self.scroll_detail_to(self.detail_scroll.get().saturating_sub(1));
                }
                KeyCode::Down | KeyCode::Char('j') => {
                    self.scroll_detail_to(self.detail_scroll.get().saturating_add(1));
                }
                KeyCode::PageUp => {
                    self.scroll_detail_to(self.detail_scroll.get().saturating_sub(PAGE_STEP));
                }
                KeyCode::PageDown => {
                    self.scroll_detail_to(self.detail_scroll.get().saturating_add(PAGE_STEP));
                }
                KeyCode::Home => self.scroll_detail_to(0),
                KeyCode::End => self.scroll_detail_to(self.detail_max_scroll.get()),
                KeyCode::Char('c') | KeyCode::Char('C') => self.request_check(),
                KeyCode::Char('y') | KeyCode::Char('Y') => self.request_copy(),
                KeyCode::Char('d') | KeyCode::Char('D') => self.request_discard(),
                KeyCode::Esc | KeyCode::Left => self.mode = Mode::List,
                _ => self.reject_input("Input not inserted · read-only"),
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

    fn handle_paste(&mut self, _text: &str) -> bool {
        self.confirmation = None;
        self.reject_input("Paste not inserted · read-only");
        true
    }

    fn pending_paste_tail_at(
        &mut self,
        now: std::time::Instant,
    ) -> Option<super::paste_burst::PasteTail> {
        // Esc/Left explicitly returns focus to the composer. In particular
        // the Y that restored a plan must not consume its next submit key.
        if self.completed {
            return None;
        }
        self.paste_burst.pending_tail(now)
    }

    fn is_in_paste_burst(&self) -> bool {
        self.paste_burst.is_active()
    }

    fn pre_draw_tick(&mut self, now: std::time::Instant) {
        let _ = self.paste_burst.flush_if_due(now);
    }

    fn update_root_guidance_status(
        &mut self,
        intent_id: &str,
        status: astra_turn_types::UserIntentStatus,
    ) {
        if let Some(row) = self.rows.iter_mut().find(|row| {
            row.intent.intent_id == intent_id
                && row
                    .intent
                    .root_scope
                    .as_ref()
                    .is_none_or(|scope| scope.owner_can_view())
        }) {
            row.intent.status = status;
            if matches!(
                status,
                astra_turn_types::UserIntentStatus::Applied
                    | astra_turn_types::UserIntentStatus::Returned
            ) {
                row.intent.custody = PendingUserIntentCustody::Run;
            }
            row.notice = None;
        }
    }

    fn root_guidance_copy_scope(
        &self,
        intent_id: &str,
    ) -> Option<std::sync::Arc<super::RootIntentScope>> {
        self.rows
            .iter()
            .find(|row| row.intent.intent_id == intent_id)
            .and_then(|row| row.intent.root_scope())
    }

    fn root_guidance_check_notice(&mut self, intent_id: &str, message: Option<&str>) {
        if let Some(row) = self
            .rows
            .iter_mut()
            .find(|row| row.intent.intent_id == intent_id)
        {
            row.notice = message.map(str::to_owned);
        }
    }

    fn hint_keys(&self) -> Option<String> {
        if let Some(confirmation) = &self.confirmation {
            return Some(
                match confirmation.operation {
                    ConfirmationOperation::Discard => "Y confirm discard · N/Esc cancel",
                    ConfirmationOperation::Restore => "Y confirm restore · N/Esc cancel",
                }
                .into(),
            );
        }
        let Some(row) = self.selected_row() else {
            return Some("Esc close".into());
        };
        let returned = row.intent.status == astra_turn_types::UserIntentStatus::Returned;
        let unconfirmed = row.intent.custody == PendingUserIntentCustody::Unconfirmed;
        let checkable = unconfirmed
            && row
                .intent
                .root_scope
                .as_ref()
                .is_some_and(|scope| scope.recovery_context().is_some());
        Some(
            match (self.mode, returned, unconfirmed, checkable) {
                (Mode::List, true, _, _) => "↑↓ select · Enter details · N next · R restore · Esc",
                (Mode::List, _, true, true) => {
                    "Enter details · N next · C check · Y copy · D discard"
                }
                (Mode::List, _, true, false) => "Enter details · N next · Y copy · D discard",
                (Mode::List, _, _, _) => "↑↓ select · Enter details · N next · Esc close",
                (Mode::Detail, _, true, true) => {
                    "↑↓ scroll · C check · Y copy · D discard · Esc list"
                }
                (Mode::Detail, _, true, false) => "↑↓ scroll · Y copy · D discard · Esc list",
                (Mode::Detail, _, _, _) => "↑↓ scroll · Esc list",
            }
            .into(),
        )
    }

    fn slash_reclaims_focus(&self) -> bool {
        true
    }
}

impl MessageRecoveryView {
    fn render_confirmation(
        &self,
        confirmation: &PendingConfirmation,
        area: Rect,
        buf: &mut Buffer,
    ) {
        let theme = crate::tui::theme::current();
        let Some(row) = self
            .rows
            .iter()
            .find(|row| row.intent.intent_id == confirmation.intent_id)
        else {
            Paragraph::new("The message is no longer pending.").render(area, buf);
            return;
        };
        let (title, warning, action) = match confirmation.operation {
            ConfirmationOperation::Discard => (
                "Discard this local message?",
                "The run may still apply it. This cannot be undone.",
                "Y confirm discard",
            ),
            ConfirmationOperation::Restore => (
                "Restore this message to the composer?",
                "The current draft will be parked. Nothing will be sent automatically.",
                "Y confirm restore",
            ),
        };
        Paragraph::new(vec![
            Line::from(title).bold(),
            Line::from(""),
            Line::from(warning),
            Line::from(""),
            Line::from(format!("Message: {}", Self::preview(&row.intent.text)))
                .style(Style::default().fg(theme.dim)),
            Line::from(""),
            Line::from(format!("{action} · N/Esc cancel")).style(Style::default().fg(theme.accent)),
        ])
        .wrap(Wrap { trim: false })
        .render(area, buf);
    }

    fn completed_view(&self, area: Rect, buf: &mut Buffer) {
        Paragraph::new("The message is no longer pending.").render(area, buf);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn intent(
        id: &str,
        text: &str,
        status: astra_turn_types::UserIntentStatus,
        custody: PendingUserIntentCustody,
    ) -> PendingUserIntent {
        PendingUserIntent {
            intent_id: id.into(),
            delivery: astra_turn_types::UserIntentDelivery::GuideCurrentRun,
            status,
            text: text.into(),
            wire_text: None,
            retry_draft: None,
            target: PendingUserIntentTarget::ActiveRun,
            turn_id: Some("turn".into()),
            next_turn_position: 0,
            custody,
            root_scope: None,
        }
    }

    fn render(view: &MessageRecoveryView, height: u16) -> String {
        let area = Rect::new(0, 0, 100, height);
        let mut buffer = Buffer::empty(area);
        view.render(area, &mut buffer);
        crate::tui::testing::render::buffer_to_string(&buffer)
    }

    #[test]
    fn canonical_refresh_preserves_selection_and_terminal_outcome() {
        let a = intent(
            "a",
            "message A",
            astra_turn_types::UserIntentStatus::AcceptedLocal,
            PendingUserIntentCustody::Unconfirmed,
        );
        let b = intent(
            "b",
            "message B",
            astra_turn_types::UserIntentStatus::AcceptedLocal,
            PendingUserIntentCustody::Client,
        );
        let mut view = MessageRecoveryView::new(vec![a, b.clone()]);
        view.handle_key(KeyEvent::new(KeyCode::Down, KeyModifiers::NONE));
        view.update_root_guidance_status("a", astra_turn_types::UserIntentStatus::Applied);

        let returned = intent(
            "b",
            "message B",
            astra_turn_types::UserIntentStatus::Returned,
            PendingUserIntentCustody::Run,
        );
        assert!(view.refresh_message_recovery_rows(&[&returned], None, 0));

        assert_eq!(view.rows.len(), 2);
        assert_eq!(
            view.rows[0].intent.status,
            astra_turn_types::UserIntentStatus::Applied
        );
        assert_eq!(
            view.rows[1].intent.status,
            astra_turn_types::UserIntentStatus::Returned
        );
        assert_eq!(view.selected_row().unwrap().intent.intent_id, "b");
        let rendered = render(&view, 4);
        assert!(rendered.contains("Server confirmed applied"));
        assert!(rendered.contains("Local only"));
        assert!(!rendered.contains("Waiting locally"));
        assert!(!view.refresh_message_recovery_rows(&[&returned], None, 0));
    }

    #[test]
    fn list_shows_receipt_result_without_opening_details() {
        let mut view = MessageRecoveryView::new(vec![intent(
            "root",
            "my message",
            astra_turn_types::UserIntentStatus::AcceptedLocal,
            PendingUserIntentCustody::Unconfirmed,
        )]);
        for notice in [
            "No server receipt was found",
            "The receipt check failed temporarily",
        ] {
            view.root_guidance_check_notice("root", Some(notice));
            let list = render(&view, 1);
            assert!(list.contains(notice), "{list}");
            assert!(list.contains("my message"));
            let list = render(&view, 2);
            assert!(
                list.contains("Delivery unknown") && list.contains(notice),
                "{list}"
            );
        }
        view.root_guidance_check_notice("root", None);
        assert!(!render(&view, 1).contains("failed temporarily"));
    }

    #[test]
    fn list_scroll_keeps_the_selected_message_visible() {
        let rows = (0..16)
            .map(|index| {
                intent(
                    &format!("intent-{index:02}"),
                    &format!("message-{index:02}"),
                    astra_turn_types::UserIntentStatus::Returned,
                    PendingUserIntentCustody::Run,
                )
            })
            .collect();
        let mut view = MessageRecoveryView::new(rows);
        view.handle_key(KeyEvent::new(KeyCode::End, KeyModifiers::NONE));

        let rendered = render(&view, 6);
        let selected = rendered
            .lines()
            .find(|line| line.contains('›'))
            .expect("selected row remains rendered");
        assert!(selected.contains("message-15"), "{rendered}");
        assert!(!rendered.contains("message-00"), "{rendered}");
        assert!(view.list_scroll.get() > 0);
    }

    #[test]
    fn detail_preserves_newlines_and_bounds_scrolling() {
        let mut view = MessageRecoveryView::new(vec![intent(
            "message",
            "first-line\nsecond-line\n\nthird-line\n",
            astra_turn_types::UserIntentStatus::Returned,
            PendingUserIntentCustody::Run,
        )]);
        view.handle_key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE));

        let rendered = render(&view, 8);
        assert!(rendered.contains("first-line"));
        assert!(rendered.contains("second-line"));
        assert!(rendered.contains("third-line"));
        assert!(!rendered.contains("first-linesecond-line"));
        let lines: Vec<_> = rendered.lines().collect();
        let second = lines
            .iter()
            .position(|line| line.contains("second-line"))
            .unwrap();
        assert!(lines[second + 1].trim().is_empty(), "{rendered}");

        let _ = render(&view, 3);
        for _ in 0..20 {
            view.handle_key(KeyEvent::new(KeyCode::PageDown, KeyModifiers::NONE));
        }
        let _ = render(&view, 3);
        assert!(view.detail_max_scroll.get() > 0);
        assert_eq!(view.detail_scroll.get(), view.detail_max_scroll.get());
    }

    #[test]
    fn detail_scrolls_past_u16_line_limit_to_the_final_retained_row() {
        let line_count = usize::from(u16::MAX) + 5_000;
        let mut text = String::with_capacity(line_count * 2 + 24);
        text.push_str("FIRST-ROW-MARKER\n");
        for _ in 1..line_count {
            text.push_str("x\n");
        }
        text.push_str("FINAL-ROW-MARKER-70K");
        let mut view = MessageRecoveryView::new(vec![intent(
            "large-returned",
            &text,
            astra_turn_types::UserIntentStatus::Returned,
            PendingUserIntentCustody::Run,
        )]);
        view.handle_key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE));

        let top = render(&view, 6);
        assert!(top.contains("FIRST-ROW-MARKER"), "{top}");
        assert!(!top.contains("FINAL-ROW-MARKER-70K"), "{top}");
        assert!(
            view.detail_max_scroll.get() > usize::from(u16::MAX),
            "expected detail_max_scroll > u16::MAX, got {}",
            view.detail_max_scroll.get()
        );

        view.handle_key(KeyEvent::new(KeyCode::End, KeyModifiers::NONE));
        let bottom = render(&view, 6);
        assert!(
            bottom.contains("FINAL-ROW-MARKER-70K"),
            "expected final row past u16::MAX to be visible: {bottom}"
        );
        assert_eq!(view.detail_scroll.get(), view.detail_max_scroll.get());

        view.handle_key(KeyEvent::new(KeyCode::PageUp, KeyModifiers::NONE));
        assert_eq!(
            view.detail_scroll.get(),
            view.detail_max_scroll.get() - PAGE_STEP
        );
        view.handle_key(KeyEvent::new(KeyCode::Home, KeyModifiers::NONE));
        let back_at_top = render(&view, 6);
        assert!(back_at_top.contains("FIRST-ROW-MARKER"), "{back_at_top}");
        assert_eq!(view.detail_scroll.get(), 0);
    }

    #[test]
    fn detail_scrolls_single_long_wrapped_line_past_u16_rows() {
        // A single logical line without newlines whose wrapped visual rows
        // exceed u16::MAX at a narrow width must still slice only the visible
        // window and reach its tail marker.
        let width: u16 = 10;
        let prefix = "HEAD012345";
        let tail = "TAIL-END99";
        let body_len = (usize::from(u16::MAX) + 100) * usize::from(width);
        let mut text = String::with_capacity(prefix.len() + body_len + tail.len());
        text.push_str(prefix);
        for _ in 0..body_len {
            text.push('a');
        }
        text.push_str(tail);
        let mut view = MessageRecoveryView::new(vec![intent(
            "single-long-line",
            &text,
            astra_turn_types::UserIntentStatus::Returned,
            PendingUserIntentCustody::Run,
        )]);
        view.handle_key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE));

        let render_narrow = |view: &MessageRecoveryView| {
            let area = Rect::new(0, 0, width, 6);
            let mut buffer = Buffer::empty(area);
            view.render(area, &mut buffer);
            crate::tui::testing::render::buffer_to_string(&buffer)
        };

        let top = render_narrow(&view);
        assert!(top.contains(prefix), "{top}");
        assert!(view.detail_max_scroll.get() > usize::from(u16::MAX));

        view.handle_key(KeyEvent::new(KeyCode::End, KeyModifiers::NONE));
        let bottom = render_narrow(&view);
        assert!(bottom.contains(tail), "{bottom}");
    }

    #[test]
    fn unknown_message_exposes_copy_and_discard_without_restore() {
        let mut view = MessageRecoveryView::new(vec![intent(
            "unknown",
            "original text",
            astra_turn_types::UserIntentStatus::AcceptedLocal,
            PendingUserIntentCustody::Unconfirmed,
        )]);

        view.handle_key(KeyEvent::new(KeyCode::Char('c'), KeyModifiers::ALT));
        assert!(matches!(
            view.take_action_request(),
            Some(ViewActionRequest {
                action: BottomPaneViewAction::CopyUnconfirmedRootGuidance { intent_id, text },
                disposition: ViewActionDisposition::KeepOpen,
            }) if intent_id == "unknown" && text == "original text"
        ));
        view.handle_key(KeyEvent::new(KeyCode::Char('d'), KeyModifiers::ALT));
        assert!(view.take_action_request().is_none());
        view.handle_key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE));
        assert!(view.take_action_request().is_none());
        assert!(view.confirmation.is_none());
        assert!(!render(&view, 7).contains("Discard this local message?"));
        view.handle_key(KeyEvent::new(KeyCode::Char('d'), KeyModifiers::ALT));
        view.handle_key(KeyEvent::new(KeyCode::Char('y'), KeyModifiers::NONE));
        assert!(matches!(
            view.take_action_request(),
            Some(ViewActionRequest {
                action: BottomPaneViewAction::DismissUnconfirmedRootGuidance { intent_id },
                disposition: ViewActionDisposition::KeepOpen,
            }) if intent_id == "unknown"
        ));
        view.handle_key(KeyEvent::new(KeyCode::Char('r'), KeyModifiers::NONE));
        assert!(view.take_action_request().is_none());
        view.handle_key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE));
        view.handle_key(KeyEvent::new(KeyCode::Char('n'), KeyModifiers::ALT));
        assert!(view.take_action_request().is_none());
        assert!(render(&view, 6).contains("Status check is available after"));
    }

    #[test]
    fn restore_requires_confirmation_and_keeps_the_view_open() {
        let mut view = MessageRecoveryView::new(vec![intent(
            "returned",
            "restore this text",
            astra_turn_types::UserIntentStatus::Returned,
            PendingUserIntentCustody::Run,
        )]);
        view.handle_key(KeyEvent::new(KeyCode::Char('r'), KeyModifiers::NONE));
        view.handle_key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE));
        assert!(view.take_action_request().is_none());
        assert!(view.confirmation.is_none());
        assert!(!render(&view, 7).contains("Restore this message to the composer?"));

        view.handle_key(KeyEvent::new(KeyCode::Char('r'), KeyModifiers::NONE));
        view.handle_key(KeyEvent::new(KeyCode::Char('y'), KeyModifiers::NONE));
        assert!(matches!(
            view.take_action_request(),
            Some(ViewActionRequest {
                action: BottomPaneViewAction::RecoverReturnedRootGuidance { intent_id },
                disposition: ViewActionDisposition::KeepOpen,
            }) if intent_id == "returned"
        ));
        view.handle_key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE));
        assert!(!view.is_complete());
    }

    #[test]
    fn deploy_burst_cancels_confirmation_without_discarding() {
        let mut view = MessageRecoveryView::new(vec![intent(
            "unknown",
            "original text",
            astra_turn_types::UserIntentStatus::AcceptedLocal,
            PendingUserIntentCustody::Unconfirmed,
        )]);
        let start = std::time::Instant::now();
        for (index, c) in "deploy".chars().enumerate() {
            view.handle_key_at(
                KeyEvent::new(KeyCode::Char(c), KeyModifiers::NONE),
                start + std::time::Duration::from_millis(index as u64),
            );
        }

        assert!(view.take_action_request().is_none());
        assert!(view.confirmation.is_none());
        assert_eq!(
            view.rows[0].intent.custody,
            PendingUserIntentCustody::Unconfirmed
        );

        view.handle_key_at(
            KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE),
            start + std::time::Duration::from_millis(6),
        );
        assert!(view.is_complete());
        assert!(view.take_action_request().is_none());
    }

    #[test]
    fn read_only_input_cannot_close_the_view_or_block_later_actions() {
        let mut view = MessageRecoveryView::new(vec![intent(
            "unknown",
            "original text",
            astra_turn_types::UserIntentStatus::AcceptedLocal,
            PendingUserIntentCustody::Unconfirmed,
        )]);
        let start = std::time::Instant::now();
        let at = |ms| start + std::time::Duration::from_millis(ms);
        for (index, c) in "query".chars().enumerate() {
            view.handle_key_at(
                KeyEvent::new(KeyCode::Char(c), KeyModifiers::NONE),
                at(index as u64),
            );
            assert!(!view.is_complete());
        }
        view.handle_key_at(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE), at(6));
        assert!(view.take_action_request().is_none());
        view.handle_key_at(
            KeyEvent::new(KeyCode::Char('d'), KeyModifiers::ALT),
            at(250),
        );
        assert!(render(&view, 7).contains("Discard this local message?"));
    }

    #[test]
    fn returned_receipt_invalidates_discard_confirmation() {
        let mut view = MessageRecoveryView::new(vec![intent(
            "unknown",
            "original text",
            astra_turn_types::UserIntentStatus::AcceptedLocal,
            PendingUserIntentCustody::Unconfirmed,
        )]);
        view.handle_key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE));
        view.handle_key(KeyEvent::new(KeyCode::Char('d'), KeyModifiers::NONE));
        assert!(view.confirmation.is_some());

        let returned = intent(
            "unknown",
            "original text",
            astra_turn_types::UserIntentStatus::Returned,
            PendingUserIntentCustody::Run,
        );
        assert!(view.refresh_message_recovery_rows(&[&returned], None, 0));

        assert!(view.confirmation.is_none());
        let rendered = render(&view, 8);
        assert!(rendered.contains("Local only"));
        assert!(!rendered.contains("Discard this local message?"));
        view.handle_key(KeyEvent::new(KeyCode::Char('y'), KeyModifiers::NONE));
        assert!(view.take_action_request().is_none());
    }

    #[test]
    fn list_alt_n_requests_the_next_recoverable_message() {
        let mut view = MessageRecoveryView::new(vec![intent(
            "root",
            "root text",
            astra_turn_types::UserIntentStatus::AcceptedLocal,
            PendingUserIntentCustody::Unconfirmed,
        )]);
        view.handle_key(KeyEvent::new(KeyCode::Char('n'), KeyModifiers::ALT));
        assert!(matches!(
            view.take_action_request(),
            Some(ViewActionRequest {
                action: BottomPaneViewAction::NextRecoverableGuidance { after_intent_id },
                disposition: ViewActionDisposition::KeepOpen,
            }) if after_intent_id == "root"
        ));
    }
}
