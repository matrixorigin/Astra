//! Focused input for guiding one durable agent run.
//!
//! The durable run identity is routing metadata, never prompt syntax. The
//! user sees the agent name and writes ordinary language; submission leaves
//! this view as a typed action owned by the workbench.

use std::{cell::Cell, sync::Arc};

use crossterm::event::{KeyCode, KeyEvent};
use ratatui::{
    buffer::Buffer,
    layout::Rect,
    style::{Modifier, Style},
    text::{Line, Span},
    widgets::{Block, BorderType, Borders, Widget},
};

use super::textarea::{TextArea, TextAreaAction};
use super::view::{
    BottomPaneView, BottomPaneViewAction, CancellationEvent, ViewActionDisposition,
    ViewActionRequest,
};

enum InputPurpose {
    Guide(crate::tui::event_loop::AgentGuideTarget),
    Returned {
        target: crate::tui::event_loop::AgentGuideTarget,
        recipient: crate::tui::event_loop::AgentGuideTarget,
        intent_id: String,
        uncertain: bool,
    },
    RootGuidance {
        intent_id: String,
        status: Option<astra_turn_types::UserIntentStatus>,
        scope: Option<Arc<super::RootIntentScope>>,
    },
    RootApplied {
        cell_id: u64,
        scope: Arc<super::RootIntentScope>,
    },
    Continue(crate::tui::event_loop::SessionContinuationTarget),
    Shell {
        task_id: String,
        attachment_epoch: u64,
    },
}

pub(crate) struct TaskInputView {
    purpose: InputPurpose,
    recovery_navigation_id: Option<String>,
    input: TextArea,
    input_width: Cell<u16>,
    error: Option<String>,
    guidance_check_notice: Option<String>,
    acknowledged_unknown: Vec<String>,
    local_preview: Option<(String, String)>,
    completed: bool,
    pending_action: Option<ViewActionRequest>,
}

impl TaskInputView {
    fn child_owner_can_view(&self) -> bool {
        match &self.purpose {
            InputPurpose::Returned { target, .. } => target.owner_can_view_draft(),
            InputPurpose::Guide(target) => target.owner_can_view_draft(),
            _ => true,
        }
    }

    pub(crate) fn for_shell(
        task_id: String,
        attachment_epoch: u64,
        draft: String,
        error: Option<String>,
    ) -> Self {
        let mut input = TextArea::new();
        input.set_text(&draft);
        Self {
            purpose: InputPurpose::Shell {
                task_id,
                attachment_epoch,
            },
            recovery_navigation_id: None,
            input,
            input_width: Cell::new(1),
            error,
            guidance_check_notice: None,
            acknowledged_unknown: Vec::new(),
            local_preview: None,
            completed: false,
            pending_action: None,
        }
    }
    pub(crate) fn new(target: crate::tui::event_loop::AgentGuideTarget) -> Self {
        Self {
            purpose: InputPurpose::Guide(target),
            recovery_navigation_id: None,
            input: TextArea::new(),
            input_width: Cell::new(1),
            error: None,
            guidance_check_notice: None,
            acknowledged_unknown: Vec::new(),
            local_preview: None,
            completed: false,
            pending_action: None,
        }
    }

    pub(crate) fn for_continuation(
        target: crate::tui::event_loop::SessionContinuationTarget,
        draft: String,
        error: Option<String>,
    ) -> Self {
        let mut input = TextArea::new();
        input.set_text(&draft);
        Self {
            purpose: InputPurpose::Continue(target),
            recovery_navigation_id: None,
            input,
            input_width: Cell::new(1),
            error,
            guidance_check_notice: None,
            acknowledged_unknown: Vec::new(),
            local_preview: None,
            completed: false,
            pending_action: None,
        }
    }

    pub(crate) fn with_draft(
        target: crate::tui::event_loop::AgentGuideTarget,
        draft: String,
        error: impl Into<String>,
    ) -> Self {
        let mut view = Self::new(target);
        view.input.set_text(&draft);
        view.error = Some(error.into());
        view
    }

    pub(crate) fn returned(
        target: crate::tui::event_loop::AgentGuideTarget,
        recipient: crate::tui::event_loop::AgentGuideTarget,
        intent_id: String,
        text: &str,
        uncertain: bool,
    ) -> Self {
        let mut view = Self::new(target.clone());
        view.recovery_navigation_id = Some(intent_id.clone());
        view.purpose = InputPurpose::Returned {
            target,
            recipient,
            intent_id,
            uncertain,
        };
        view.input.set_text(text);
        view
    }

    pub(crate) fn returned_with_error(
        target: crate::tui::event_loop::AgentGuideTarget,
        recipient: crate::tui::event_loop::AgentGuideTarget,
        intent_id: String,
        text: &str,
        error: &str,
        acknowledged_unknown: Vec<String>,
    ) -> Self {
        let mut view = Self::returned(target, recipient, intent_id, text, false);
        view.error = Some(error.into());
        view.acknowledged_unknown = acknowledged_unknown;
        view
    }

    pub(crate) fn unconfirmed_root(
        intent_id: String,
        text: &str,
        received: bool,
        scope: Option<Arc<super::RootIntentScope>>,
    ) -> Self {
        let mut input = TextArea::new();
        input.set_text(text);
        input.move_to_document_boundary(false);
        Self {
            recovery_navigation_id: Some(intent_id.clone()),
            purpose: InputPurpose::RootGuidance {
                intent_id,
                status: received.then_some(astra_turn_types::UserIntentStatus::AcceptedRemote),
                scope,
            },
            input,
            input_width: Cell::new(1),
            error: None,
            guidance_check_notice: None,
            acknowledged_unknown: Vec::new(),
            local_preview: None,
            completed: false,
            pending_action: None,
        }
    }

    pub(crate) fn applied_root(
        cell_id: u64,
        scope: Arc<super::RootIntentScope>,
        text: &str,
    ) -> Self {
        let mut input = TextArea::new();
        input.set_text(text);
        input.move_to_document_boundary(false);
        Self {
            purpose: InputPurpose::RootApplied { cell_id, scope },
            recovery_navigation_id: None,
            input,
            input_width: Cell::new(1),
            error: None,
            guidance_check_notice: None,
            acknowledged_unknown: Vec::new(),
            local_preview: None,
            completed: false,
            pending_action: None,
        }
    }

    pub(crate) fn with_local_preview(mut self, preview: Option<(String, String)>) -> Self {
        self.local_preview =
            preview.filter(|(stdout, stderr)| !stdout.is_empty() || !stderr.is_empty());
        self
    }

    pub(crate) fn with_uncertain_draft(
        target: crate::tui::event_loop::AgentGuideTarget,
        draft: String,
        earlier_intents: Vec<String>,
    ) -> Self {
        let mut view = Self::with_draft(
            target,
            draft,
            "Earlier delivery is unknown and may arrive later. Enter again to send anyway.",
        );
        view.acknowledged_unknown = earlier_intents;
        view
    }

    fn preview_height(&self, area: Rect) -> u16 {
        if self.local_preview.is_some() && area.width >= 5 {
            area.height.saturating_sub(6).min(3)
        } else {
            0
        }
    }

    fn input_area(&self, area: Rect) -> Rect {
        let preview_height = self.preview_height(area);
        let extra_notice = u16::from(self.error.is_some() && self.guidance_check_notice.is_some());
        Rect::new(
            area.x.saturating_add(2),
            area.y.saturating_add(2).saturating_add(preview_height),
            area.width.saturating_sub(4),
            area.height
                .saturating_sub(4 + extra_notice)
                .saturating_sub(preview_height),
        )
    }

    fn navigate_read_only(&mut self, key: KeyEvent) -> bool {
        match key.code {
            KeyCode::Esc => self.completed = true,
            KeyCode::Up => self.input.move_vertical(false, self.input_width.get()),
            KeyCode::Down => self.input.move_vertical(true, self.input_width.get()),
            KeyCode::PageUp | KeyCode::PageDown => {
                for _ in 0..5 {
                    self.input
                        .move_vertical(key.code == KeyCode::PageDown, self.input_width.get());
                }
            }
            KeyCode::Home | KeyCode::End => self
                .input
                .move_to_document_boundary(key.code == KeyCode::End),
            KeyCode::Left | KeyCode::Right => {
                self.input.handle_key(key);
            }
            _ => return false,
        }
        true
    }

    fn handle_read_only_key(&mut self, key: KeyEvent) {
        if !self.navigate_read_only(key) {
            self.error = Some("Input not inserted · read-only. Copy with Alt+C.".into());
        }
    }

    fn submit(&mut self) {
        if matches!(
            self.purpose,
            InputPurpose::Returned {
                uncertain: true,
                ..
            }
        ) {
            self.error = Some(
                "Delivery is unknown and may still be used. Copy or discard explicitly.".into(),
            );
            return;
        }
        let content = if matches!(
            self.purpose,
            InputPurpose::Shell { .. } | InputPurpose::Returned { .. }
        ) {
            self.input.text().to_owned()
        } else {
            self.input.text().trim().to_string()
        };
        if content.trim().is_empty() && !matches!(self.purpose, InputPurpose::Shell { .. }) {
            self.error = Some("Write an instruction before sending.".into());
            return;
        }
        self.pending_action = Some(ViewActionRequest {
            action: match &self.purpose {
                InputPurpose::Guide(target) => BottomPaneViewAction::SubmitAgentGuide {
                    target: target.clone(),
                    content,
                    acknowledged_unknown: self.acknowledged_unknown.clone(),
                },
                InputPurpose::Returned {
                    target,
                    recipient,
                    intent_id,
                    ..
                } => BottomPaneViewAction::RetryReturnedAgentGuide {
                    target: target.clone(),
                    recipient: recipient.clone(),
                    intent_id: intent_id.clone(),
                    content,
                    acknowledged_unknown: self.acknowledged_unknown.clone(),
                },
                InputPurpose::RootGuidance { .. } => {
                    unreachable!("unknown delivery cannot be retried")
                }
                InputPurpose::RootApplied { .. } => unreachable!("a receipt cannot be sent"),
                InputPurpose::Continue(target) => BottomPaneViewAction::SubmitSessionContinuation {
                    target: target.clone(),
                    content,
                },
                InputPurpose::Shell {
                    task_id,
                    attachment_epoch,
                } => BottomPaneViewAction::SubmitShellInput {
                    task_id: task_id.clone(),
                    attachment_epoch: *attachment_epoch,
                    input: Some(content),
                },
            },
            disposition: ViewActionDisposition::Close,
        });
    }
}

impl BottomPaneView for TaskInputView {
    fn visible_in_attachment(&self, session_id: Option<&str>, epoch: u64) -> bool {
        match &self.purpose {
            InputPurpose::RootApplied { scope, .. } => scope.visible_in(session_id, epoch),
            InputPurpose::RootGuidance {
                scope: Some(scope), ..
            } => scope.visible_in(session_id, epoch),
            InputPurpose::Returned { target, .. } => target.can_view_draft(session_id, epoch),
            InputPurpose::Guide(target) => target.can_view_draft(session_id, epoch),
            _ => true,
        }
    }

    fn prepare_detached_editor(&mut self) -> Option<usize> {
        if matches!(
            self.purpose,
            InputPurpose::Returned { .. } | InputPurpose::Guide(_)
        ) {
            let text = self.input.prepare_for_parking();
            let strings = self
                .acknowledged_unknown
                .iter()
                .map(String::capacity)
                .sum::<usize>()
                + self
                    .recovery_navigation_id
                    .as_ref()
                    .map_or(0, String::capacity)
                + self.error.as_ref().map_or(0, String::capacity)
                + self
                    .guidance_check_notice
                    .as_ref()
                    .map_or(0, String::capacity)
                + self
                    .local_preview
                    .as_ref()
                    .map_or(0, |(a, b)| a.capacity() + b.capacity());
            Some(text.saturating_add(strings))
        } else {
            None
        }
    }

    fn can_park_for_explicit_switch(&self) -> bool {
        match &self.purpose {
            InputPurpose::Guide(target) | InputPurpose::Returned { target, .. } => {
                target.has_bound_session()
            }
            _ => true,
        }
    }

    fn bind_initial_agent_session(&mut self, session_id: &str, epoch: u64) {
        match &self.purpose {
            InputPurpose::Guide(target) => target.bind_initial_session(session_id, epoch),
            InputPurpose::Returned {
                target, recipient, ..
            } => {
                target.bind_initial_session(session_id, epoch);
                recipient.bind_initial_session(session_id, epoch);
            }
            _ => {}
        }
    }

    fn update_root_guidance_status(
        &mut self,
        intent_id: &str,
        status: astra_turn_types::UserIntentStatus,
    ) {
        if let InputPurpose::RootGuidance {
            intent_id: id,
            status: current,
            ..
        } = &mut self.purpose
            && id == intent_id
        {
            *current = Some(status);
            self.guidance_check_notice = None;
            if matches!(
                status,
                astra_turn_types::UserIntentStatus::Applied
                    | astra_turn_types::UserIntentStatus::Returned
            ) {
                self.recovery_navigation_id = None;
            }
        }
    }

    fn root_guidance_copy_scope(&self, intent_id: &str) -> Option<Arc<super::RootIntentScope>> {
        match &self.purpose {
            InputPurpose::RootGuidance {
                intent_id: id,
                scope: Some(scope),
                ..
            } if id == intent_id => Some(scope.clone()),
            _ => None,
        }
    }

    fn root_guidance_check_notice(&mut self, intent_id: &str, message: Option<&str>) {
        if matches!(&self.purpose, InputPurpose::RootGuidance { intent_id: id, .. } if id == intent_id)
        {
            self.guidance_check_notice = message.map(str::to_owned);
        }
    }

    fn agent_guidance_check_notice(
        &mut self,
        original: &crate::tui::event_loop::AgentGuideTarget,
        requester: &crate::tui::event_loop::AgentGuideTarget,
        intent_id: &str,
        message: Option<&str>,
    ) {
        if matches!(&self.purpose,
            InputPurpose::Returned { target, recipient, intent_id: id, .. }
                if id == intent_id
                    && target.same_execution(original)
                    && recipient.same_execution(requester))
        {
            self.guidance_check_notice = message.map(str::to_owned);
        }
    }

    fn refresh_agent_guide_recipient(
        &mut self,
        target: &crate::tui::event_loop::AgentGuideTarget,
        intent_id: &str,
        new_recipient: &crate::tui::event_loop::AgentGuideTarget,
    ) {
        if let InputPurpose::Returned {
            target: original,
            recipient,
            intent_id: id,
            ..
        } = &mut self.purpose
            && id == intent_id
            && original.same_execution(target)
        {
            *recipient = new_recipient.clone();
        }
    }
    fn is_recoverable_guidance(&self, intent: &super::PendingUserIntent) -> bool {
        match (&self.purpose, &intent.target) {
            (
                InputPurpose::RootGuidance { intent_id, .. },
                super::PendingUserIntentTarget::ActiveRun,
            ) => intent_id == &intent.intent_id,
            (
                InputPurpose::Returned {
                    intent_id, target, ..
                },
                super::PendingUserIntentTarget::AgentRun { target: owner },
            ) => intent_id == &intent.intent_id && target.same_execution(owner),
            _ => false,
        }
    }
    fn resolve_agent_guide(
        &mut self,
        target: &crate::tui::event_loop::AgentGuideTarget,
        intent_id: &str,
        status: astra_turn_types::UserIntentStatus,
    ) -> bool {
        let InputPurpose::Returned {
            target: original,
            recipient,
            intent_id: id,
            uncertain,
        } = &mut self.purpose
        else {
            return false;
        };
        if id != intent_id || !original.same_execution(target) {
            return false;
        }
        self.guidance_check_notice = None;
        match status {
            astra_turn_types::UserIntentStatus::Returned => {
                *uncertain = false;
                self.error = Some(
                    "The agent did not use the message. You may edit and send it again.".into(),
                );
            }
            astra_turn_types::UserIntentStatus::Applied => {
                let recipient = recipient.clone();
                self.purpose = InputPurpose::Guide(recipient);
                self.error =
                    Some("The original message was received. This draft has not been sent.".into());
            }
            _ => return false,
        }
        true
    }

    fn render(&self, area: Rect, buf: &mut Buffer) {
        if area.width == 0 || area.height == 0 {
            return;
        }
        let theme = crate::tui::theme::current();
        if !self.child_owner_can_view() {
            Block::default()
                .title(" Sign in as the draft owner to view this message ")
                .borders(Borders::ALL)
                .border_type(BorderType::Rounded)
                .border_style(Style::default().fg(theme.gutter_frozen))
                .render(area, buf);
            return;
        }
        if matches!(&self.purpose,
            InputPurpose::RootApplied { scope, .. }
            | InputPurpose::RootGuidance { scope: Some(scope), .. } if !scope.owner_can_view())
        {
            return;
        }
        let (title, name, state, placeholder) = match &self.purpose {
            InputPurpose::Guide(target) => (
                " Message ",
                target.agent_name(),
                " ",
                "What would you like this agent to do?",
            ),
            InputPurpose::Returned {
                target, uncertain, ..
            } => {
                if *uncertain {
                    (
                        " Draft ",
                        target.agent_name(),
                        " · original message outcome unknown ",
                        "",
                    )
                } else {
                    (
                        " Unsent draft ",
                        target.agent_name(),
                        " · previous message not used ",
                        "",
                    )
                }
            }
            InputPurpose::RootGuidance { status, .. } => (
                " Message ",
                "main conversation",
                match status {
                    Some(astra_turn_types::UserIntentStatus::Applied) => " · applied · read-only ",
                    Some(astra_turn_types::UserIntentStatus::Returned) => {
                        " · not used · read-only "
                    }
                    Some(astra_turn_types::UserIntentStatus::AcceptedRemote) => {
                        " · received; outcome unknown · read-only "
                    }
                    _ => " · delivery unknown · read-only ",
                },
                "",
            ),
            InputPurpose::RootApplied { .. } => (
                " Earlier message ",
                "main conversation",
                " · applied to original task · read-only ",
                "",
            ),
            InputPurpose::Continue(_) => (
                " Next message ",
                "main conversation",
                " · after this turn ",
                "What would you like to do next?",
            ),
            InputPurpose::Shell { task_id, .. } => (
                " Send input ",
                task_id.as_str(),
                " · running ",
                "Input goes only to this process.",
            ),
        };
        let block = Block::default()
            .borders(Borders::ALL)
            .border_type(BorderType::Rounded)
            .border_style(Style::default().fg(theme.gutter_frozen))
            .title(Line::from(vec![
                Span::styled(
                    title,
                    Style::default()
                        .fg(theme.accent)
                        .add_modifier(Modifier::BOLD),
                ),
                Span::styled(name, Style::default().fg(theme.fg)),
                Span::styled(state, Style::default().fg(theme.success)),
            ]));
        block.render(area, buf);

        let preview_height = self.preview_height(area);
        if let Some((stdout, stderr)) = &self.local_preview
            && preview_height > 0
        {
            let x = area.x.saturating_add(2);
            let width = usize::from(area.width.saturating_sub(4));
            buf.set_stringn(
                x,
                area.y.saturating_add(2),
                "Local output",
                width,
                Style::default().fg(theme.dim),
            );
            let available = usize::from(preview_height.saturating_sub(1));
            let lines: Vec<String> = if !stdout.is_empty() && !stderr.is_empty() && available >= 2 {
                vec![
                    format!("stdout: {}", stdout.lines().next_back().unwrap_or("")),
                    format!("stderr: {}", stderr.lines().next_back().unwrap_or("")),
                ]
            } else {
                let stream = if stdout.is_empty() { stderr } else { stdout };
                stream
                    .lines()
                    .rev()
                    .take(available)
                    .collect::<Vec<_>>()
                    .into_iter()
                    .rev()
                    .map(str::to_owned)
                    .collect()
            };
            for (index, line) in lines.into_iter().enumerate() {
                let tail: String = line
                    .chars()
                    .rev()
                    .take(width)
                    .collect::<Vec<_>>()
                    .into_iter()
                    .rev()
                    .collect();
                buf.set_stringn(
                    x,
                    area.y.saturating_add(3 + index as u16),
                    tail,
                    width,
                    Style::default().fg(theme.fg),
                );
            }
        }
        let input_area = self.input_area(area);
        self.input_width.set(input_area.width.max(1));
        if self.input.is_empty() {
            buf.set_string(
                input_area.x,
                input_area.y,
                placeholder,
                Style::default().fg(theme.dim),
            );
        } else {
            self.input.render(input_area, buf);
        }
        let notice_y = area.y.saturating_add(area.height.saturating_sub(2));
        if let Some(error) = &self.error {
            buf.set_stringn(
                area.x.saturating_add(2),
                notice_y.saturating_sub(u16::from(self.guidance_check_notice.is_some())),
                error,
                usize::from(area.width.saturating_sub(4)),
                Style::default().fg(theme.error),
            );
        }
        if let Some(check) = &self.guidance_check_notice {
            buf.set_stringn(
                area.x.saturating_add(2),
                notice_y,
                check,
                usize::from(area.width.saturating_sub(4)),
                Style::default().fg(theme.error),
            );
        }
    }

    fn desired_height(&self, width: u16) -> u16 {
        self.input
            .desired_height(width.saturating_sub(4))
            .saturating_add(4)
            .max(7)
            .saturating_add(u16::from(
                self.error.is_some() && self.guidance_check_notice.is_some(),
            ))
            .saturating_add(if self.local_preview.is_some() { 3 } else { 0 })
    }

    fn handle_key(&mut self, key: KeyEvent) {
        self.handle_key_at(key, std::time::Instant::now());
    }

    fn handle_key_at(&mut self, key: KeyEvent, now: std::time::Instant) {
        if !self.child_owner_can_view() {
            if key.code == KeyCode::Esc {
                self.completed = true;
            }
            return;
        }
        if let InputPurpose::RootApplied { cell_id, .. } = &self.purpose {
            let cell_id = *cell_id;
            if key.modifiers == crossterm::event::KeyModifiers::ALT {
                let action = match key.code {
                    KeyCode::Char('c') => {
                        Some(BottomPaneViewAction::CopyAppliedRootGuidance { cell_id })
                    }
                    KeyCode::Char('n') => Some(BottomPaneViewAction::OpenAppliedRootGuidance {
                        after_cell_id: Some(cell_id),
                    }),
                    _ => None,
                };
                if let Some(action) = action {
                    let disposition =
                        if matches!(action, BottomPaneViewAction::OpenAppliedRootGuidance { .. }) {
                            ViewActionDisposition::Close
                        } else {
                            ViewActionDisposition::KeepOpen
                        };
                    self.pending_action = Some(ViewActionRequest {
                        action,
                        disposition,
                    });
                    return;
                }
            }
            self.handle_read_only_key(key);
            return;
        }
        if self.recovery_navigation_id.is_some()
            && key.modifiers == crossterm::event::KeyModifiers::ALT
            && key.code == KeyCode::Char('r')
        {
            self.pending_action = Some(ViewActionRequest {
                action: BottomPaneViewAction::OpenAppliedRootGuidance {
                    after_cell_id: None,
                },
                disposition: ViewActionDisposition::KeepOpen,
            });
            return;
        }
        if key.modifiers == crossterm::event::KeyModifiers::ALT && key.code == KeyCode::Char('n') {
            if let Some(intent_id) = &self.recovery_navigation_id {
                self.pending_action = Some(ViewActionRequest {
                    action: BottomPaneViewAction::NextRecoverableGuidance {
                        after_intent_id: intent_id.clone(),
                    },
                    disposition: ViewActionDisposition::KeepOpen,
                });
                return;
            }
        }
        if let InputPurpose::RootGuidance {
            intent_id, status, ..
        } = &self.purpose
            && key.modifiers == crossterm::event::KeyModifiers::ALT
        {
            let action = match key.code {
                KeyCode::Char('c') => Some(BottomPaneViewAction::CopyUnconfirmedRootGuidance {
                    intent_id: intent_id.clone(),
                    text: self.input.text().to_owned(),
                }),
                KeyCode::Char('d')
                    if !matches!(
                        status,
                        Some(
                            astra_turn_types::UserIntentStatus::Applied
                                | astra_turn_types::UserIntentStatus::Returned
                        )
                    ) =>
                {
                    Some(BottomPaneViewAction::DismissUnconfirmedRootGuidance {
                        intent_id: intent_id.clone(),
                    })
                }
                _ => None,
            };
            if let Some(action) = action {
                let disposition = if matches!(
                    action,
                    BottomPaneViewAction::DismissUnconfirmedRootGuidance { .. }
                ) {
                    ViewActionDisposition::Close
                } else {
                    ViewActionDisposition::KeepOpen
                };
                self.pending_action = Some(ViewActionRequest {
                    action,
                    disposition,
                });
                return;
            }
        }
        if let InputPurpose::Returned {
            target, intent_id, ..
        } = &self.purpose
        {
            if key.modifiers == crossterm::event::KeyModifiers::ALT {
                let action = match key.code {
                    KeyCode::Char('c') => {
                        self.input.flush_pending_paste_at(now);
                        Some(BottomPaneViewAction::CopyReturnedAgentGuide {
                            target: target.clone(),
                            intent_id: intent_id.clone(),
                            text: self.input.text().to_owned(),
                        })
                    }
                    KeyCode::Char('d') => Some(BottomPaneViewAction::DismissReturnedAgentGuide {
                        target: target.clone(),
                        intent_id: intent_id.clone(),
                    }),
                    _ => None,
                };
                if let Some(action) = action {
                    let disposition = if matches!(
                        action,
                        BottomPaneViewAction::DismissReturnedAgentGuide { .. }
                    ) {
                        ViewActionDisposition::Close
                    } else {
                        ViewActionDisposition::KeepOpen
                    };
                    self.pending_action = Some(ViewActionRequest {
                        action,
                        disposition,
                    });
                    return;
                }
            }
        }
        if matches!(self.purpose, InputPurpose::RootGuidance { .. }) {
            self.handle_read_only_key(key);
            return;
        }
        if key.code == KeyCode::Char('d')
            && key
                .modifiers
                .contains(crossterm::event::KeyModifiers::CONTROL)
            && let InputPurpose::Shell {
                task_id,
                attachment_epoch,
            } = &self.purpose
        {
            self.pending_action = Some(ViewActionRequest {
                action: BottomPaneViewAction::SubmitShellInput {
                    task_id: task_id.clone(),
                    attachment_epoch: *attachment_epoch,
                    input: None,
                },
                disposition: ViewActionDisposition::Close,
            });
            return;
        }
        if key.code == KeyCode::Esc {
            self.completed = true;
            return;
        }
        self.error = None;
        match self.input.handle_key_at(key, now) {
            TextAreaAction::Submit => self.submit(),
            TextAreaAction::Cancel | TextAreaAction::Quit => self.completed = true,
            _ => {}
        }
    }

    fn cursor_pos(&self, area: Rect) -> Option<(u16, u16)> {
        if self.completed || self.pending_action.is_some() || !self.child_owner_can_view() {
            None
        } else {
            self.input.cursor_position(self.input_area(area))
        }
    }

    fn on_ctrl_c(&mut self) -> CancellationEvent {
        self.completed = true;
        CancellationEvent::Consumed
    }

    fn is_complete(&self) -> bool {
        self.completed
    }

    fn prefer_esc_to_handle_key_event(&self) -> bool {
        true
    }

    fn is_in_paste_burst(&self) -> bool {
        self.input.paste_burst_active()
    }

    fn pending_paste_tail_at(
        &mut self,
        now: std::time::Instant,
    ) -> Option<super::paste_burst::PasteTail> {
        self.input.pending_paste_tail_at(now)
    }

    fn handle_paste(&mut self, text: &str) -> bool {
        if !self.child_owner_can_view() {
            return true;
        }
        if matches!(
            self.purpose,
            InputPurpose::RootApplied { .. } | InputPurpose::RootGuidance { .. }
        ) {
            self.error = Some("Paste not inserted · read-only. Copy with Alt+C.".into());
            return true;
        }
        self.input.insert_str(text);
        self.error = None;
        true
    }

    fn pre_draw_tick(&mut self, now: std::time::Instant) {
        self.input.flush_paste_burst_at(now);
    }

    fn hint_keys(&self) -> Option<String> {
        if !self.child_owner_can_view() {
            return Some("Esc close".into());
        }
        let root_check_available = matches!(
            &self.purpose,
            InputPurpose::RootGuidance {
                scope: Some(scope),
                ..
            } if scope.recovery_context().is_some()
        );
        Some(
            if matches!(self.purpose, InputPurpose::RootApplied { .. }) {
                "Read-only · ↑↓ scroll · Alt+N next · Alt+C copy · Esc close"
            } else if matches!(
                self.purpose,
                InputPurpose::RootGuidance {
                    status: Some(
                        astra_turn_types::UserIntentStatus::Applied
                            | astra_turn_types::UserIntentStatus::Returned
                    ),
                    ..
                }
            ) {
                "Alt+C copy · Esc close, then /messages reviews returned messages"
            } else if matches!(self.purpose, InputPurpose::RootGuidance { .. })
                && root_check_available
            {
                "Read-only · Alt+N check · Alt+C copy · Alt+D discard · Esc keep"
            } else if matches!(self.purpose, InputPurpose::RootGuidance { .. }) {
                "Read-only · Alt+N next · Alt+C copy · Alt+D discard · Esc keep"
            } else if matches!(
                self.purpose,
                InputPurpose::Returned {
                    uncertain: true,
                    ..
                }
            ) {
                "Esc loses unsaved edits · Alt+N next/check · Alt+C copy · Alt+D discard"
            } else if matches!(self.purpose, InputPurpose::Returned { .. }) {
                "Esc loses unsaved edits · Enter retry · Alt+N next/check · Alt+C copy · Alt+D discard"
            } else if matches!(self.purpose, InputPurpose::Shell { .. }) {
                "Enter send line · Ctrl+D close input · Esc cancel"
            } else if !self.acknowledged_unknown.is_empty() {
                "Enter send anyway · Shift+Enter newline · Esc cancel"
            } else if self.recovery_navigation_id.is_some() {
                "Enter send · Alt+N next/check · Shift+Enter newline · Esc cancel"
            } else {
                "Enter send · Shift+Enter newline · Esc cancel"
            }
            .into(),
        )
    }

    fn take_action_request(&mut self) -> Option<ViewActionRequest> {
        self.pending_action.take()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crossterm::event::KeyModifiers;

    fn key(code: KeyCode) -> KeyEvent {
        KeyEvent::new(code, KeyModifiers::NONE)
    }

    #[test]
    fn unknown_root_message_rejects_edits_and_copies_the_original() {
        let mut view = TaskInputView::unconfirmed_root("root".into(), "start", false, None);
        for key in [
            KeyEvent::new(KeyCode::Char('界'), KeyModifiers::NONE),
            KeyEvent::new(KeyCode::Char('u'), KeyModifiers::CONTROL),
            KeyEvent::new(KeyCode::Char('y'), KeyModifiers::CONTROL),
            KeyEvent::new(KeyCode::Enter, KeyModifiers::SHIFT),
        ] {
            view.handle_key(key);
        }
        assert_eq!(view.input.text(), "start");
        assert!(!view.is_in_paste_burst());
        assert!(view.handle_paste(&"x".repeat(1024 * 1024)));
        assert_eq!(view.input.text(), "start");
        assert!(
            view.error
                .as_deref()
                .unwrap()
                .contains("Paste not inserted")
        );
        view.handle_key(KeyEvent::new(KeyCode::Char('c'), KeyModifiers::ALT));
        assert!(
            matches!(view.take_action_request(), Some(ViewActionRequest {
            action: BottomPaneViewAction::CopyUnconfirmedRootGuidance { text, .. }, ..
        }) if text == "start")
        );
    }

    #[test]
    fn shell_input_preserves_blank_lines_whitespace_and_target_epoch() {
        for draft in ["", "  answer  "] {
            let mut view = TaskInputView::for_shell("task-1".into(), 7, draft.into(), None);
            view.handle_key(key(KeyCode::Enter));
            assert!(
                matches!(view.take_action_request(), Some(ViewActionRequest {
                action: BottomPaneViewAction::SubmitShellInput { task_id, attachment_epoch:7, input:Some(content) }, ..
            }) if task_id == "task-1" && content == draft)
            );
        }
        let mut view = TaskInputView::for_shell("task-1".into(), 7, String::new(), None);
        view.handle_key(KeyEvent::new(KeyCode::Char('d'), KeyModifiers::CONTROL));
        assert!(matches!(
            view.take_action_request(),
            Some(ViewActionRequest {
                action: BottomPaneViewAction::SubmitShellInput {
                    attachment_epoch: 7,
                    input: None,
                    ..
                },
                ..
            })
        ));
    }

    #[test]
    fn shell_input_shows_local_output_without_changing_the_input() {
        let mut view = TaskInputView::for_shell("task-1".into(), 7, "answer".into(), None)
            .with_local_preview(Some(("Open http://127.0.0.1:3000".into(), "notice".into())));
        let area = Rect::new(0, 0, 80, 10);
        let mut buffer = Buffer::empty(area);
        view.render(area, &mut buffer);
        let visible: String = buffer.content().iter().map(|cell| cell.symbol()).collect();
        assert!(visible.contains("Open http://127.0.0.1:3000"), "{visible}");
        assert!(visible.contains("notice"), "{visible}");
        view.handle_key(key(KeyCode::Enter));
        assert!(
            matches!(view.take_action_request(), Some(ViewActionRequest {
            action: BottomPaneViewAction::SubmitShellInput { input: Some(content), .. }, ..
        }) if content == "answer")
        );
    }

    #[test]
    fn submit_is_typed_and_does_not_expose_run_identity_as_text() {
        let target = crate::tui::event_loop::AgentGuideTarget::capture(
            "Reviewer".into(),
            "run-7".into(),
            crate::tui::agent_run_projection::AgentControlTarget::DurableRun {
                run_id: "run-7".into(),
            },
            astra_thin_client::ThinClient::new("http://127.0.0.1:1", None).unwrap(),
            Some("session".into()),
            0,
            None,
        );
        let mut view = TaskInputView::new(target.clone());
        assert!(view.handle_paste("inspect the failing test"));
        view.handle_key(key(KeyCode::Enter));
        assert!(matches!(
            view.take_action_request(),
            Some(ViewActionRequest {
                action: BottomPaneViewAction::SubmitAgentGuide {
                    target: submitted_target,
                    content,
                    acknowledged_unknown,
                },
                disposition: ViewActionDisposition::Close,
            }) if acknowledged_unknown.is_empty() && submitted_target == target
                && content == "inspect the failing test"
        ));

        let mut warned = TaskInputView::with_uncertain_draft(
            target.clone(),
            "second message".into(),
            vec!["prior-intent".into()],
        );
        assert!(warned.hint_keys().unwrap().contains("Enter send anyway"));
        warned.handle_key(key(KeyCode::Enter));
        assert!(matches!(
            warned.take_action_request(),
            Some(ViewActionRequest {
                action: BottomPaneViewAction::SubmitAgentGuide {
                    target: submitted_target,
                    content,
                    acknowledged_unknown: prior,
                },
                disposition: ViewActionDisposition::Close,
            }) if submitted_target == target && content == "second message" && prior == ["prior-intent"]
        ));

        let mut uncertain = TaskInputView::returned(
            target.clone(),
            target,
            "unknown".into(),
            "first message",
            true,
        );
        assert!(!uncertain.hint_keys().unwrap().contains("Read-only"));
        uncertain.handle_key(key(KeyCode::Enter));
        assert!(uncertain.take_action_request().is_none());
        assert!(
            uncertain
                .error
                .as_deref()
                .unwrap()
                .contains("may still be used")
        );
        uncertain.handle_key(KeyEvent::new(KeyCode::Char('d'), KeyModifiers::ALT));
        assert!(
            matches!(uncertain.take_action_request(), Some(ViewActionRequest {
            action: BottomPaneViewAction::DismissReturnedAgentGuide { intent_id, .. }, ..
        }) if intent_id == "unknown")
        );
        let mut root = TaskInputView::unconfirmed_root("root".into(), "first message", false, None);
        assert!(root.hint_keys().unwrap().contains("Read-only"));
        root.handle_key(key(KeyCode::Enter));
        assert!(root.take_action_request().is_none());
        root.handle_key(KeyEvent::new(KeyCode::Char('d'), KeyModifiers::ALT));
        assert!(
            matches!(root.take_action_request(), Some(ViewActionRequest {
            action: BottomPaneViewAction::DismissUnconfirmedRootGuidance { intent_id }, ..
        }) if intent_id == "root")
        );
    }

    #[test]
    fn empty_submit_keeps_view_open_and_paste_stays_in_focused_input() {
        let mut view = TaskInputView::new(crate::tui::event_loop::AgentGuideTarget::capture(
            "Reviewer".into(),
            "run-7".into(),
            crate::tui::agent_run_projection::AgentControlTarget::LocalAgent {
                agent_id: "agent-1".into(),
            },
            astra_thin_client::ThinClient::new("http://127.0.0.1:1", None).unwrap(),
            Some("session".into()),
            0,
            None,
        ));
        view.handle_key(key(KeyCode::Enter));
        assert!(view.take_action_request().is_none());
        assert!(!view.is_complete());
        assert!(view.handle_paste("retry with narrower scope"));
        assert_eq!(view.input.text(), "retry with narrower scope");
    }
}
