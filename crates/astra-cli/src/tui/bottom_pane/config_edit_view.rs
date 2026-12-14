//! Search and edit user or project defaults. The existing config router
//! handles the typed save action and applies the effective settings.

use astra_config::config_overlay::{
    SettingItem, SettingKind, apply_edit, build_settings_catalog, filter_settings,
};
use astra_config::runtime_config::RuntimeConfig;
use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use ratatui::{
    buffer::Buffer,
    layout::Rect,
    style::Style,
    text::{Line, Span},
    widgets::{Paragraph, Widget, Wrap},
};
use serde_json::Value;
use unicode_width::UnicodeWidthStr;

use super::command_panel::tail_by_width;

use crate::tui::{event::is_text_key, glyphs, history_cell::truncate_by_width, theme};

use super::view::{
    BottomPaneView, CancellationEvent, ConfigEditDisposition, ViewCompletion, ViewResult,
};

// ─── Public API ──────────────────────────────────────────────────────────

/// What the caller (`tui::mod`) should do after this view completes.
/// The view never touches disk itself — it only decides the next step.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum ConfigEditAction {
    /// View still live, nothing to do yet.
    None,
    /// Outer Esc on a clean view — discard nothing, close the panel.
    Cancelled,
    /// Dirty save-prompt is currently on screen; caller should not
    /// pop the view yet. This mainly matters for the test surface.
    PromptingSave,
    /// User picked "Save to ~/.astra/config/runtime.toml".
    SaveToUser,
    /// User picked "Save to ./.astra/config/runtime.toml".
    SaveToProject,
    /// User picked "Discard changes" from the save prompt.
    Discarded,
}

struct Change {
    id: String,
    before: String,
    after: String,
}

pub(crate) struct ConfigEditView {
    original: RuntimeConfig,
    working: RuntimeConfig,
    // The catalog may change in several places at once (e.g. trace profiles).
    // Refresh the diff on accepted edits and the visible rows on filter changes.
    catalog: Vec<SettingItem>,
    visible: Vec<SettingItem>,
    changes: Vec<Change>,
    filter: String,
    selected: usize,
    inner: Option<Box<dyn InnerEditor>>,
    save_prompt: Option<SavePrompt>,
    preview: Option<usize>,
    save_body: Option<String>,
    completed: bool,
    action: ConfigEditAction,
}

impl ConfigEditView {
    pub(crate) fn new(config: RuntimeConfig) -> Self {
        let catalog = build_settings_catalog(&config);
        Self {
            visible: catalog.clone(),
            catalog,
            changes: Vec::new(),
            original: config.clone(),
            working: config,
            filter: String::new(),
            selected: 0,
            inner: None,
            save_prompt: None,
            preview: None,
            save_body: None,
            completed: false,
            action: ConfigEditAction::None,
        }
    }

    /// Consume the view and yield the edited config. Callers use this
    /// after observing `pending_action() == SaveToUser | SaveToProject`
    /// to get the final snapshot to persist.
    pub(crate) fn into_working(self) -> RuntimeConfig {
        self.working
    }

    pub(crate) fn pending_action(&self) -> ConfigEditAction {
        self.action.clone()
    }

    pub(crate) fn is_dirty(&self) -> bool {
        !self.changes.is_empty()
    }

    // ── test-only accessors ────────────────────────────────────────

    #[cfg(test)]
    pub(crate) fn visible_ids(&self) -> Vec<String> {
        self.visible.iter().map(|i| i.id.clone()).collect()
    }

    #[cfg(test)]
    pub(crate) fn selected_id_for_test(&self) -> Option<String> {
        self.current_item().map(|i| i.id.clone())
    }

    #[cfg(test)]
    pub(crate) fn select_by_id(&mut self, id: &str) {
        self.filter.clear();
        self.refilter();
        self.selected = self
            .visible
            .iter()
            .position(|i| i.id == id)
            .expect("unknown setting");
    }

    #[cfg(test)]
    pub(crate) fn has_inner_editor(&self) -> bool {
        self.inner.is_some()
    }

    #[cfg(test)]
    pub(crate) fn inner_editor_kind(&self) -> Option<&'static str> {
        self.inner.as_ref().map(|e| e.kind_label())
    }

    #[cfg(test)]
    pub(crate) fn working_config_for_test(&self) -> &RuntimeConfig {
        &self.working
    }

    #[cfg(test)]
    pub(crate) fn save_prompt_open_for_test(&self) -> bool {
        self.save_prompt.is_some()
    }

    #[cfg(test)]
    pub(crate) fn preview_open_for_test(&self) -> bool {
        self.preview.is_some()
    }

    fn current_item(&self) -> Option<&SettingItem> {
        self.visible.get(self.selected)
    }

    fn refilter(&mut self) {
        let filtered = filter_settings(&self.catalog, &self.filter);
        self.selected = self
            .current_item()
            .and_then(|previous| filtered.iter().position(|item| item.id == previous.id))
            .unwrap_or(0);
        self.visible = filtered;
    }

    fn update_working(&mut self, mut config: RuntimeConfig) {
        self.catalog = build_settings_catalog(&config);
        self.changes = build_settings_catalog(&self.original)
            .into_iter()
            .zip(&self.catalog)
            .filter(|(before, after)| before.id == after.id && before.value != after.value)
            .map(|(before, after)| Change {
                id: before.id,
                before: render_value_short(&before.value),
                after: render_value_short(&after.value),
            })
            .collect();
        // The catalog shows effective values. Reverting a single option
        // must also restore inheritance, even while other edits are pending.
        let changed = |id: &str| self.changes.iter().any(|change| change.id == id);
        if !changed("tui.show_tips") {
            config.tui.show_tips = self.original.tui.show_tips;
        }
        if !changed("tui.theme") {
            config.tui.theme = self.original.tui.theme;
        }
        if !changed("tui.glyphs") {
            config.tui.glyphs = self.original.tui.glyphs;
        }
        if !changed("tui.background") {
            config.tui.background = self.original.tui.background;
        }
        if !changed("explain.report_format") {
            config.explain.report_format = self.original.explain.report_format;
        }
        if !changed("compression.compression_threshold")
            && !changed("compression.preserve_recent_turns")
        {
            config.compression.strategy = self.original.compression.strategy.clone();
        }
        self.working = if self.changes.is_empty() {
            self.original.clone()
        } else {
            config
        };
        self.refilter();
    }

    fn open_editor_for(&mut self, item: SettingItem) {
        let editor: Box<dyn InnerEditor> = match &item.kind {
            SettingKind::Bool => Box::new(BoolEditor::new(&item)),
            SettingKind::Number { .. } | SettingKind::Text => Box::new(ValueEditor::new(&item)),
            SettingKind::Enum { options } => Box::new(EnumEditor::new(&item, options.clone())),
        };
        self.inner = Some(editor);
    }

    fn handle_outer_key(&mut self, key: KeyEvent) {
        let len = self.visible.len().max(1);
        match key.code {
            KeyCode::Up => {
                self.selected = if self.selected == 0 {
                    len - 1
                } else {
                    self.selected - 1
                };
            }
            KeyCode::Down => {
                self.selected = (self.selected + 1) % len;
            }
            KeyCode::Home => self.selected = 0,
            KeyCode::End => self.selected = len - 1,
            KeyCode::Enter => {
                if let Some(item) = self.current_item().cloned() {
                    self.open_editor_for(item);
                }
            }
            KeyCode::Esc => {
                if self.is_dirty() {
                    self.save_prompt = Some(SavePrompt::new());
                    self.action = ConfigEditAction::PromptingSave;
                } else {
                    self.completed = true;
                    self.action = ConfigEditAction::Cancelled;
                }
            }
            KeyCode::Backspace => {
                self.filter.pop();
                self.refilter();
            }
            KeyCode::Char('u') if key.modifiers == KeyModifiers::CONTROL => {
                self.filter.clear();
                self.refilter();
            }
            KeyCode::Char(c) if is_text_key(&key) && self.filter.len() < 256 => {
                self.filter.push(c);
                self.refilter();
            }
            _ => {}
        }
    }
}

impl BottomPaneView for ConfigEditView {
    fn command_path(&self) -> Option<&str> {
        Some("/config")
    }

    fn render(&self, area: Rect, buf: &mut Buffer) {
        if area.width == 0 || area.height == 0 {
            return;
        }

        if let Some(selected) = self.preview {
            self.render_preview(selected, area, buf);
            return;
        }
        if let Some(prompt) = &self.save_prompt {
            self.render_save_prompt(prompt, area, buf);
            return;
        }

        // Reserve the editor's rows before laying out the list. Opening an
        // editor on the last visible item must never cover the selection.
        let mut list = area;
        if let Some(width) = detail_width(area.width) {
            list.width -= width + 2;
            if let Some(detail) = self.detail() {
                let edge = glyphs::current().panel_border.vertical_left;
                let style = Style::default().fg(theme::current().gutter_frozen);
                for y in area.y..area.bottom() {
                    buf.set_string(list.right(), y, edge, style);
                }
                detail.render(Rect::new(list.right() + 2, area.y, width, area.height), buf);
            }
        }
        // When filtering leaves only a few rows, keep the focused control
        // next to the result instead of stranding it at the bottom.
        let content_height = self.visible.len() as u16 + 2;
        if let Some(inner) = &self.inner {
            let height = inner.desired_height(list.width).min(list.height);
            list.height = (list.height - height).min(content_height);
            inner.render(Rect::new(list.x, list.bottom(), list.width, height), buf);
        } else if area.width < 74
            && area.height >= 5
            && let Some(item) = self.current_item()
        {
            list.height = (list.height - 2).min(content_height);
            let dim = Style::default().fg(theme::current().dim);
            let timing = timing_label(&item.id);
            Line::styled(
                format!("  {timing}"),
                Style::default().fg(theme::current().accent),
            )
            .render(Rect::new(area.x, list.bottom(), area.width, 1), buf);
            let help = truncate_by_width(
                setting_help(item),
                usize::from(area.width.saturating_sub(2)),
            );
            Line::styled(format!("  {help}"), dim)
                .render(Rect::new(area.x, list.bottom() + 1, area.width, 1), buf);
        }
        self.render_list(list, buf);
    }

    fn handle_paste(&mut self, text: &str) -> bool {
        // A paste belongs to this modal, even when the focused control
        // cannot accept text. Never let it leak into the parked composer.
        if let Some(inner) = &mut self.inner {
            inner.handle_paste(text);
        } else if self.save_prompt.is_none() {
            for c in text.trim().chars().filter(|c| !c.is_control()) {
                if self.filter.len() >= 256 {
                    break;
                }
                self.filter.push(c);
            }
            self.refilter();
        }
        true
    }

    fn desired_height(&self, width: u16) -> u16 {
        const MAX_ROWS: u16 = 15;
        if self.preview.is_some() {
            let rows = if width < 64 { 2 } else { 1 };
            return (1 + self.changes.len() as u16 * rows).clamp(3, MAX_ROWS);
        }
        if self.save_prompt.is_some() {
            return if width < 74 { 10 } else { 7 };
        }
        if self.visible.is_empty() {
            return 3;
        }
        let mut rows = 1 + self.visible.len() as u16;
        if rows >= MAX_ROWS {
            return MAX_ROWS;
        }
        let detail = detail_width(width);
        if let Some(editor) = &self.inner {
            let list_width = detail.map_or(width, |w| width - w - 2);
            rows += 1 + editor.desired_height(list_width);
        } else if detail.is_none() {
            rows += 3; // gap, timing and compact explanation
        }
        if let Some(width) = detail
            && let Some(text) = self.detail()
        {
            rows = rows.max(text.line_count(width) as u16);
        }
        rows.clamp(5, MAX_ROWS)
    }

    fn handle_key(&mut self, key: KeyEvent) {
        if let Some(selected) = self.preview {
            let last = self.changes.len().saturating_sub(1);
            self.preview = match key.code {
                KeyCode::Up => Some(selected.saturating_sub(1)),
                KeyCode::Down => Some((selected + 1).min(last)),
                KeyCode::Home => Some(0),
                KeyCode::End => Some(last),
                _ => None,
            };
            return;
        }

        // Save prompt takes precedence over the edit list.
        if let Some(ref mut prompt) = self.save_prompt {
            match prompt.handle_key(key) {
                SavePromptOutcome::Pending => {}
                choice @ (SavePromptOutcome::SaveToUser | SavePromptOutcome::SaveToProject) => {
                    if matches!(choice, SavePromptOutcome::SaveToProject)
                        && self
                            .changes
                            .iter()
                            .any(|change| change.id == "memory.enabled")
                    {
                        prompt.error =
                            Some("Memory is a user setting. Choose Save to user.".into());
                        return;
                    }
                    // An empty TOML document would silently save built-in
                    // defaults. Keep the draft open if serialization fails.
                    match toml::to_string(&self.working) {
                        Ok(body) => self.save_body = Some(body),
                        Err(error) => {
                            prompt.error = Some(format!("Could not prepare settings. {error}"));
                            return;
                        }
                    }
                    self.action = if matches!(choice, SavePromptOutcome::SaveToUser) {
                        ConfigEditAction::SaveToUser
                    } else {
                        ConfigEditAction::SaveToProject
                    };
                    self.save_prompt = None;
                    self.completed = true;
                }
                SavePromptOutcome::OpenPreview => {
                    self.preview = Some(0);
                }
                SavePromptOutcome::Discard => {
                    self.update_working(self.original.clone());
                    self.save_prompt = None;
                    self.action = ConfigEditAction::Discarded;
                    self.completed = true;
                }
                SavePromptOutcome::BackToEdit => {
                    self.save_prompt = None;
                    self.action = ConfigEditAction::None;
                }
            }
            return;
        }

        // Inner editor absorbs keys while open.
        if let Some(ref mut inner) = self.inner {
            match inner.handle_key(key) {
                InnerOutcome::Pending => {}
                InnerOutcome::Cancel => {
                    self.inner = None;
                }
                InnerOutcome::Accept(value) => {
                    let id = inner.item_id().to_string();
                    // Re-applying an unchanged trace option can implicitly
                    // switch the whole profile to custom.
                    if self
                        .visible
                        .get(self.selected)
                        .is_some_and(|item| item.value == value)
                    {
                        self.inner = None;
                        return;
                    }
                    match apply_edit(self.working.clone(), &id, value) {
                        Ok(next) => {
                            self.update_working(next);
                            self.inner = None;
                        }
                        Err(err) => {
                            inner.set_error(err.to_string());
                        }
                    }
                }
            }
            return;
        }

        self.handle_outer_key(key);
    }

    fn cursor_pos(&self, _area: Rect) -> Option<(u16, u16)> {
        None
    }

    fn on_ctrl_c(&mut self) -> CancellationEvent {
        self.update_working(self.original.clone());
        self.completed = true;
        self.action = ConfigEditAction::Cancelled;
        CancellationEvent::Consumed
    }

    fn is_complete(&self) -> bool {
        self.completed
    }

    fn completion(&self) -> Option<ViewCompletion> {
        if !self.completed {
            return None;
        }
        let (disposition, body) = match self.action {
            ConfigEditAction::SaveToUser => {
                (ConfigEditDisposition::SaveUser, self.save_body.clone()?)
            }
            ConfigEditAction::SaveToProject => {
                (ConfigEditDisposition::SaveProject, self.save_body.clone()?)
            }
            ConfigEditAction::Discarded => (ConfigEditDisposition::Discard, String::new()),
            ConfigEditAction::Cancelled => (ConfigEditDisposition::Cancel, String::new()),
            _ => return None,
        };
        Some(ViewCompletion {
            result: Some(ViewResult::ConfigEdit {
                disposition,
                toml_body: body,
            }),
            reopen: None,
        })
    }

    fn prefer_esc_to_handle_key_event(&self) -> bool {
        // We handle Esc with state (dirty vs clean vs in-child). The
        // BottomPane dispatcher must route Esc to us first.
        true
    }

    fn hint_keys(&self) -> Option<String> {
        if self.preview.is_some() {
            return Some("↑↓ review · Esc back".into());
        }
        if self.save_prompt.is_some() {
            return Some("↑↓ select · Enter confirm · Esc back".into());
        }
        if let Some(inner) = &self.inner {
            return Some(inner.hint_keys().to_string());
        }
        let esc = if self.is_dirty() {
            "Esc review"
        } else {
            "Esc close"
        };
        let filter = if self.filter.is_empty() {
            ""
        } else {
            " · Ctrl+U clear filter"
        };
        Some(format!("↑↓ select · Enter edit · {esc}{filter}"))
    }

    fn reserve_status_footer(&self) -> bool {
        true
    }
}

impl ConfigEditView {
    fn render_list(&self, mut area: Rect, buf: &mut Buffer) {
        if area.height == 0 {
            return;
        }
        let theme = theme::current();
        let dim = Style::default().fg(theme.dim);
        if area.height >= 2 {
            let sep = glyphs::current().status_separator;
            let count = self.visible.len();
            let status = if self.is_dirty() {
                format!("{} changed", self.changes.len())
            } else {
                format!("{}/{}", (self.selected + 1).min(count), count)
            };
            let width = usize::from(area.width);
            let room = width.saturating_sub(status.width() + 1);
            let label = if self.filter.is_empty() {
                let title = format!("  Settings{sep}type to filter");
                if title.width() <= room {
                    title
                } else {
                    "  Settings".into()
                }
            } else {
                format!(
                    "  Filter{sep}{}",
                    tail_by_width(&self.filter, room.saturating_sub(8 + sep.width()))
                )
            };
            let gap = width.saturating_sub(label.width() + status.width());
            let status_style = if self.is_dirty() {
                Style::default().fg(theme.warn)
            } else {
                dim
            };
            Line::from(vec![
                Span::styled(label, dim),
                Span::raw(" ".repeat(gap)),
                Span::styled(status, status_style),
            ])
            .render(take_line(&mut area), buf);
        }
        if self.visible.is_empty() {
            Line::styled("  No matching settings", dim).render(take_line(&mut area), buf);
            if area.height > 0 {
                Line::styled("  Ctrl+U clears the filter", dim).render(take_line(&mut area), buf);
            }
            return;
        }

        let width = usize::from(area.width.saturating_sub(2));
        let rows = usize::from(area.height);
        let start = (self.selected + 1).saturating_sub(rows);
        for (index, item) in self.visible.iter().enumerate().skip(start).take(rows) {
            let focused = self.inner.is_none() && index == self.selected;
            let changed = self.changes.iter().any(|change| change.id == item.id);
            let value = render_value_short(&item.value);
            let value = truncate_by_width(&value, (width / 2).max(3));
            let space = width.saturating_sub(value.width() + usize::from(changed) + 1);
            let label = truncate_by_width(short_label(item), space);
            let gap = width.saturating_sub(label.width() + value.width() + usize::from(changed));
            let marker = if focused {
                glyphs::current().prompt
            } else {
                "  "
            };
            let value_style = if focused {
                selected_style()
            } else if changed {
                Style::default().fg(theme.warn)
            } else {
                dim
            };
            let star = if changed { "*" } else { "" };
            Line::from(vec![
                Span::raw(format!("{marker}{label}{}", " ".repeat(gap))),
                Span::styled(format!("{star}{value}"), value_style),
            ])
            .style(if focused {
                selected_style()
            } else {
                Style::default()
            })
            .render(take_line(&mut area), buf);
        }
    }

    fn detail(&self) -> Option<Paragraph<'_>> {
        let item = self.current_item()?;
        let theme = theme::current();
        let dim = Style::default().fg(theme.dim);
        let accent = Style::default().fg(theme.accent);
        let mut lines = vec![
            Line::styled(short_label(item), Style::default().bold()),
            Line::styled(item.id.as_str(), dim),
            Line::styled(timing_label(&item.id), accent),
            Line::raw(""),
            Line::from(setting_help(item)),
        ];
        match &item.kind {
            SettingKind::Number { min, max, .. } => {
                lines.push(Line::styled(format!("Range {min}–{max}"), dim))
            }
            SettingKind::Enum { options } => lines.push(Line::styled(
                options.join(glyphs::current().status_separator),
                dim,
            )),
            SettingKind::Text => lines.push(Line::styled("#RRGGBB or auto", dim)),
            SettingKind::Bool => {}
        }
        if let Some(change) = self.changes.iter().find(|change| change.id == item.id) {
            lines.push(Line::raw(""));
            lines.push(Line::styled(
                format!("Unsaved   {} → {}", change.before, change.after),
                Style::default().fg(theme.warn),
            ));
        }
        Some(Paragraph::new(lines).wrap(Wrap { trim: true }))
    }
}

fn detail_width(width: u16) -> Option<u16> {
    (width >= 74).then(|| width - (u32::from(width) * 55 / 100) as u16 - 2)
}

fn take_line(area: &mut Rect) -> Rect {
    let line = Rect::new(area.x, area.y, area.width, 1);
    area.y += 1;
    area.height -= 1;
    line
}

fn selected_style() -> Style {
    let theme = theme::current();
    Style::default()
        .fg(theme.selected_fg)
        .bg(theme.selected_bg)
        .bold()
}

fn short_label(item: &SettingItem) -> &str {
    item.label
        .split_once(" (")
        .map_or(&item.label, |(label, _)| label)
}

fn timing_label(id: &str) -> &'static str {
    match id {
        "tui.show_tips" => "Immediately on save",
        "tui.theme" | "tui.glyphs" | "tui.background" => "Next launch",
        _ => "Next turn unless overridden",
    }
}

fn setting_help(item: &SettingItem) -> &str {
    match item.id.as_str() {
        "compression.compression_threshold" => {
            "Compact at this fraction of the context window. Editing selects custom compression."
        }
        "compression.preserve_recent_turns" => {
            "Keep this many recent turns intact. Editing selects custom compression."
        }
        "compression.preserve_tool_calls" => "Keep tool calls when summarizing older turns.",
        "memory.enabled" => {
            "Use saved preferences in new chats. Allow memory tools and compaction reads from the next turn. /memory stays available."
        }
        "memory.retrieval_top_k" => "Limit how many memories a search returns.",
        "trace.profile" => "A preset can change trace levels, categories and destinations.",
        "trace.min_level" => "Record events at this severity or higher.",
        "trace.tool_calls" => "Include tool calls in traces.",
        "trace.llm_exchanges" => "Full payloads may include private messages and tool output.",
        "trace.thinking" => "Include model reasoning in traces.",
        "tui.show_tips" => "Show tips in the input box.",
        "tui.theme" => "Choose a palette or match the terminal automatically.",
        "tui.glyphs" => "Use ASCII if symbols display incorrectly.",
        "tui.background" => "Help the auto theme match the terminal background.",
        "explain.report_format" => "Choose the output format for Explain Analyze.",
        _ => &item.label,
    }
}

fn render_value_short(v: &Value) -> String {
    match v {
        Value::Bool(value) => (if *value { "On" } else { "Off" }).to_string(),
        Value::Number(n) => n.to_string(),
        Value::String(s) => s.clone(),
        Value::Null => "null".into(),
        other => other.to_string(),
    }
}

// ─── Inner editors ───────────────────────────────────────────────────────

trait InnerEditor: Send {
    fn render(&self, area: Rect, buf: &mut Buffer);
    fn desired_height(&self, _width: u16) -> u16 {
        3
    }
    fn handle_key(&mut self, key: KeyEvent) -> InnerOutcome;
    fn item_id(&self) -> &str;
    fn hint_keys(&self) -> &'static str;
    fn kind_label(&self) -> &'static str;
    fn set_error(&mut self, _message: String) {}
    fn handle_paste(&mut self, _text: &str) -> bool {
        false
    }
}

enum InnerOutcome {
    Pending,
    Cancel,
    Accept(Value),
}

// ── Bool ──────────────────────────────────────────────────────────────
//
// Two-option picker — same visual pattern as EnumEditor so users have
// a single mental model for "pick one of these". Space/Tab keeps the
// "flip" shortcut from the earlier single-value editor for muscle
// memory, but the primary UI is ↑↓ + Enter.

struct BoolEditor {
    id: String,
    label: String,
    /// 0 = false row, 1 = true row. Initialised to the current value so
    /// the cursor opens on whichever option is live.
    selected: usize,
}

impl BoolEditor {
    fn new(item: &SettingItem) -> Self {
        let current = item.value_as_bool().unwrap_or(false);
        Self {
            id: item.id.clone(),
            label: short_label(item).to_owned(),
            selected: if current { 1 } else { 0 },
        }
    }

    fn current_value(&self) -> bool {
        self.selected == 1
    }
}

fn render_choices(
    label: &str,
    options: &[impl AsRef<str>],
    selected: usize,
    mut area: Rect,
    buf: &mut Buffer,
) {
    if area.height > 1 {
        Line::styled(format!("  {label}"), Style::default().bold())
            .render(take_line(&mut area), buf);
    }
    let rows = usize::from(area.height);
    let start = (selected + 1).saturating_sub(rows);
    for (index, option) in options.iter().enumerate().skip(start).take(rows) {
        let (marker, style) = if index == selected {
            (glyphs::current().prompt, selected_style())
        } else {
            ("  ", Style::default().fg(theme::current().dim))
        };
        Line::styled(format!("{marker}{}", option.as_ref()), style)
            .render(take_line(&mut area), buf);
    }
}

impl InnerEditor for BoolEditor {
    fn render(&self, area: Rect, buf: &mut Buffer) {
        render_choices(&self.label, &["Off", "On"], self.selected, area, buf);
    }

    fn handle_key(&mut self, key: KeyEvent) -> InnerOutcome {
        match key.code {
            KeyCode::Up | KeyCode::Down | KeyCode::Char(' ') | KeyCode::Tab => {
                // All four keys swap the selection. Arrow keys match
                // EnumEditor (the norm); space/tab preserves the old
                // "flip" muscle memory.
                self.selected = 1 - self.selected;
                InnerOutcome::Pending
            }
            KeyCode::Enter => InnerOutcome::Accept(Value::Bool(self.current_value())),
            KeyCode::Esc => InnerOutcome::Cancel,
            _ => InnerOutcome::Pending,
        }
    }

    fn item_id(&self) -> &str {
        &self.id
    }
    fn hint_keys(&self) -> &'static str {
        "↑↓ select · Space toggle · Enter apply · Esc back"
    }
    fn kind_label(&self) -> &'static str {
        "bool"
    }
}

// ── Text and number ────────────────────────────────────────────────────────────

struct ValueEditor {
    id: String,
    label: String,
    buffer: String,
    error: Option<String>,
    number: Option<(f64, f64, bool)>,
}

impl ValueEditor {
    fn new(item: &SettingItem) -> Self {
        let number = match &item.kind {
            SettingKind::Number {
                min,
                max,
                allow_fraction,
            } => Some((*min, *max, *allow_fraction)),
            _ => None,
        };
        let buffer = item
            .value_as_number()
            .map(|n| {
                if n.fract() == 0.0 {
                    format!("{}", n as i64)
                } else {
                    n.to_string()
                }
            })
            .or_else(|| item.value_as_string())
            .unwrap_or_default();
        Self {
            id: item.id.clone(),
            label: short_label(item).to_owned(),
            buffer,
            error: None,
            number,
        }
    }

    fn try_commit(&mut self) -> Option<Value> {
        // Accept fractions only for knobs declared as fractional. Integer
        // knobs still reject values that would silently round.
        let trimmed = self.buffer.trim();
        let Some((min, max, allow_fraction)) = self.number else {
            return Some(Value::from(trimmed));
        };
        let parsed: Result<f64, _> = trimmed.parse();
        match parsed {
            Ok(n) if n.is_finite() => {
                if !allow_fraction && n.fract() != 0.0 {
                    self.error = Some(format!("Fractional values not allowed: {}", self.buffer));
                    return None;
                }
                if n < min || n > max {
                    self.error = Some(format!(
                        "Out of range: {} not in [{}, {}]",
                        self.buffer, min, max
                    ));
                    return None;
                }
                self.error = None;
                if allow_fraction {
                    Some(Value::from(n))
                } else {
                    Some(Value::from(n as i64))
                }
            }
            _ => {
                self.error = Some(self.parse_error_message(trimmed));
                None
            }
        }
    }

    fn refresh_inline_error(&mut self) {
        let trimmed = self.buffer.trim();
        self.error = if self.number.is_some() && Self::is_incomplete_number(trimmed) {
            Some(Self::incomplete_number_message())
        } else {
            None
        };
    }

    fn is_incomplete_number(trimmed: &str) -> bool {
        matches!(trimmed, "." | "-" | "-.")
    }

    fn incomplete_number_message() -> String {
        "Incomplete number: add a digit (try 0.5)".to_string()
    }

    fn parse_error_message(&self, trimmed: &str) -> String {
        if trimmed.is_empty() {
            "Enter a number before saving".to_string()
        } else if Self::is_incomplete_number(trimmed) {
            Self::incomplete_number_message()
        } else {
            format!("Not a number: {}", self.buffer)
        }
    }
}

impl InnerEditor for ValueEditor {
    fn render(&self, mut area: Rect, buf: &mut Buffer) {
        let theme = theme::current();
        if area.height >= 3 {
            Line::styled(format!("  {}", self.label), Style::default().bold())
                .render(take_line(&mut area), buf);
        }
        let value = tail_by_width(&self.buffer, usize::from(area.width.saturating_sub(3)));
        Line::styled(
            format!("{}{value}_", glyphs::current().prompt),
            Style::default().fg(theme.accent).bold(),
        )
        .render(take_line(&mut area), buf);
        if area.height == 0 {
            return;
        }
        if let Some(err) = &self.error {
            Paragraph::new(err.as_str())
                .style(Style::default().fg(theme.error))
                .wrap(Wrap { trim: true })
                .render(area, buf);
        } else {
            let hint = match self.number {
                Some((min, max, _)) => format!("  Range {min}–{max}"),
                None => "  #RRGGBB or auto".into(),
            };
            Line::styled(hint, Style::default().fg(theme.dim)).render(area, buf);
        }
    }

    fn desired_height(&self, _width: u16) -> u16 {
        if self.error.is_some() { 4 } else { 3 }
    }

    fn handle_key(&mut self, key: KeyEvent) -> InnerOutcome {
        match key.code {
            KeyCode::Esc => InnerOutcome::Cancel,
            KeyCode::Enter => match self.try_commit() {
                Some(v) => InnerOutcome::Accept(v),
                None => InnerOutcome::Pending,
            },
            KeyCode::Char('u') if key.modifiers == KeyModifiers::CONTROL => {
                self.buffer.clear();
                self.error = None;
                InnerOutcome::Pending
            }
            KeyCode::Backspace => {
                self.buffer.pop();
                self.refresh_inline_error();
                InnerOutcome::Pending
            }
            KeyCode::Char(c) if self.number.is_none() && is_text_key(&key) => {
                if self.buffer.len() < 64 {
                    self.buffer.push(c);
                    self.error = None;
                }
                InnerOutcome::Pending
            }
            KeyCode::Char(c)
                if is_text_key(&key)
                    && self.buffer.len() < 64
                    && (c.is_ascii_digit() || c == '-') =>
            {
                if c != '-'
                    || (self.number.is_some_and(|(min, _, _)| min < 0.0) && self.buffer.is_empty())
                {
                    self.buffer.push(c);
                    self.refresh_inline_error();
                }
                InnerOutcome::Pending
            }
            KeyCode::Char('.')
                if is_text_key(&key)
                    && self.number.is_some_and(|(_, _, fraction)| fraction)
                    && !self.buffer.contains('.') =>
            {
                self.buffer.push('.');
                self.refresh_inline_error();
                InnerOutcome::Pending
            }
            _ => InnerOutcome::Pending,
        }
    }

    fn item_id(&self) -> &str {
        &self.id
    }
    fn hint_keys(&self) -> &'static str {
        "Enter apply · Esc back · Ctrl+U clear"
    }
    fn kind_label(&self) -> &'static str {
        if self.number.is_some() {
            "number"
        } else {
            "text"
        }
    }
    fn handle_paste(&mut self, text: &str) -> bool {
        self.buffer = text
            .trim()
            .chars()
            .filter(|ch| !ch.is_control())
            .take(64)
            .collect();
        self.error = None;
        true
    }
    fn set_error(&mut self, message: String) {
        self.error = Some(message);
    }
}

// ── Enum ──────────────────────────────────────────────────────────────

struct EnumEditor {
    id: String,
    label: String,
    options: Vec<String>,
    selected: usize,
}

impl EnumEditor {
    fn new(item: &SettingItem, options: Vec<String>) -> Self {
        let current = item.value_as_string().unwrap_or_default();
        let selected = options.iter().position(|o| o == &current).unwrap_or(0);
        Self {
            id: item.id.clone(),
            label: short_label(item).to_owned(),
            options,
            selected,
        }
    }
}

impl InnerEditor for EnumEditor {
    fn render(&self, area: Rect, buf: &mut Buffer) {
        render_choices(&self.label, &self.options, self.selected, area, buf);
    }

    fn desired_height(&self, _width: u16) -> u16 {
        (1 + self.options.len() as u16).min(8)
    }

    fn handle_key(&mut self, key: KeyEvent) -> InnerOutcome {
        let len = self.options.len().max(1);
        match key.code {
            KeyCode::Up => {
                self.selected = if self.selected == 0 {
                    len - 1
                } else {
                    self.selected - 1
                };
                InnerOutcome::Pending
            }
            KeyCode::Down => {
                self.selected = (self.selected + 1) % len;
                InnerOutcome::Pending
            }
            KeyCode::Enter => {
                let v = self.options.get(self.selected).cloned().unwrap_or_default();
                InnerOutcome::Accept(Value::String(v))
            }
            KeyCode::Esc => InnerOutcome::Cancel,
            _ => InnerOutcome::Pending,
        }
    }

    fn item_id(&self) -> &str {
        &self.id
    }
    fn hint_keys(&self) -> &'static str {
        "↑↓ select · Enter apply · Esc back"
    }
    fn kind_label(&self) -> &'static str {
        "enum"
    }
}

// ─── Save prompt ─────────────────────────────────────────────────────────
//
// Four-row picker: save to user / save to project / preview / discard.
// Arrow keys move the cursor (matches Bool/Enum editor UX); Enter commits
// the highlighted row; numeric/letter shortcuts bypass navigation for
// muscle memory.
//
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SavePromptRow {
    SaveUser,
    SaveProject,
    Preview,
    Discard,
}

const SAVE_PROMPT_ROWS: [SavePromptRow; 4] = [
    SavePromptRow::SaveUser,
    SavePromptRow::SaveProject,
    SavePromptRow::Preview,
    SavePromptRow::Discard,
];

struct SavePrompt {
    selected: usize,
    user_path: String,
    project_path: String,
    error: Option<String>,
}

impl SavePrompt {
    fn new() -> Self {
        Self {
            selected: 0,
            user_path: user_path_label(),
            project_path: project_path_label(),
            error: None,
        }
    }

    fn handle_key(&mut self, key: KeyEvent) -> SavePromptOutcome {
        if !key.modifiers.is_empty()
            && !(key.modifiers == KeyModifiers::SHIFT && matches!(key.code, KeyCode::Char(_)))
        {
            return SavePromptOutcome::Pending;
        }
        match key.code {
            // Arrow navigation + Enter — primary UX.
            KeyCode::Up => {
                self.selected = if self.selected == 0 {
                    SAVE_PROMPT_ROWS.len() - 1
                } else {
                    self.selected - 1
                };
                SavePromptOutcome::Pending
            }
            KeyCode::Down => {
                self.selected = (self.selected + 1) % SAVE_PROMPT_ROWS.len();
                SavePromptOutcome::Pending
            }
            KeyCode::Enter => row_outcome(SAVE_PROMPT_ROWS[self.selected]),

            // Muscle-memory shortcuts — one key = one choice, no
            // navigation needed.
            KeyCode::Char('1') | KeyCode::Char('u') | KeyCode::Char('U') => {
                SavePromptOutcome::SaveToUser
            }
            KeyCode::Char('2') | KeyCode::Char('p') | KeyCode::Char('P') => {
                SavePromptOutcome::SaveToProject
            }
            KeyCode::Char('v') | KeyCode::Char('V') => SavePromptOutcome::OpenPreview,
            KeyCode::Char('d') | KeyCode::Char('D') => SavePromptOutcome::Discard,
            KeyCode::Esc | KeyCode::Char('b') | KeyCode::Char('B') => SavePromptOutcome::BackToEdit,
            _ => SavePromptOutcome::Pending,
        }
    }
}

fn row_outcome(row: SavePromptRow) -> SavePromptOutcome {
    match row {
        SavePromptRow::SaveUser => SavePromptOutcome::SaveToUser,
        SavePromptRow::SaveProject => SavePromptOutcome::SaveToProject,
        SavePromptRow::Preview => SavePromptOutcome::OpenPreview,
        SavePromptRow::Discard => SavePromptOutcome::Discard,
    }
}

enum SavePromptOutcome {
    Pending,
    SaveToUser,
    SaveToProject,
    OpenPreview,
    Discard,
    BackToEdit,
}

/// Show the same resolved paths used by configuration loading and saving.
fn user_path_label() -> String {
    astra_config::runtime_config::user_runtime_config_path()
        .map(|path| path.display().to_string())
        .unwrap_or_else(|| "~/.astra/config/runtime.toml".to_string())
}

fn project_path_label() -> String {
    std::env::current_dir()
        .map(|d| d.join(".astra/config/runtime.toml").display().to_string())
        .unwrap_or_else(|_| "./.astra/config/runtime.toml".to_string())
}

impl ConfigEditView {
    fn render_save_prompt(&self, prompt: &SavePrompt, mut area: Rect, buf: &mut Buffer) {
        let theme = theme::current();
        let dim = Style::default().fg(theme.dim);
        let sep = glyphs::current().status_separator;
        if area.height > 1 {
            Line::from(vec![
                Span::styled("  Save changes?", Style::default().bold()),
                Span::styled(format!("{sep}{} changed", self.changes.len()), dim),
            ])
            .render(take_line(&mut area), buf);
        }
        let choices = [
            ("[1] Save for user", Some(&prompt.user_path)),
            ("[2] Save for project", Some(&prompt.project_path)),
            ("[v] Preview changes", None),
            ("[d] Discard changes", None),
        ];
        let rows = usize::from(area.height).min(choices.len());
        let start = (prompt.selected + 1).saturating_sub(rows);
        // Use separate lines when the full path would crowd the scope.
        let separate_paths = area.height >= 7 && area.width < 74;
        for (index, (label, path)) in choices.into_iter().enumerate().skip(start).take(rows) {
            let focused = index == prompt.selected;
            let (marker, style) = if focused {
                (glyphs::current().prompt, selected_style())
            } else {
                ("  ", Style::default())
            };
            let mut line = Line::styled(format!("{marker}{label}"), style);
            if !separate_paths && let Some(path) = path {
                let remaining = usize::from(area.width).saturating_sub(line.width() + sep.width());
                if remaining >= 12 {
                    line.push_span(Span::styled(
                        format!("{sep}{}", tail_by_width(path, remaining)),
                        dim,
                    ));
                }
            }
            line.render(take_line(&mut area), buf);
            if separate_paths && let Some(path) = path {
                let path = tail_by_width(path, usize::from(area.width.saturating_sub(4)));
                Line::styled(format!("    {path}"), dim).render(take_line(&mut area), buf);
            }
        }
        if area.height > 0 {
            if let Some(error) = &prompt.error {
                Paragraph::new(error.as_str())
                    .style(Style::default().fg(theme.error))
                    .wrap(Wrap { trim: true })
                    .render(area, buf);
                return;
            }
            let hint = match SAVE_PROMPT_ROWS[prompt.selected] {
                SavePromptRow::SaveUser => {
                    "Replaces user defaults. Project settings take priority."
                }
                SavePromptRow::SaveProject => "Replaces project defaults for this directory.",
                SavePromptRow::Preview => "Review the edited settings before saving.",
                SavePromptRow::Discard => "Lose all unsaved edits and close settings.",
            };
            if area.height >= 3 {
                take_line(&mut area);
            }
            area.x += 2.min(area.width);
            area.width = area.width.saturating_sub(2);
            Paragraph::new(hint)
                .style(dim)
                .wrap(Wrap { trim: true })
                .render(area, buf);
        }
    }

    fn render_preview(&self, selected: usize, mut area: Rect, buf: &mut Buffer) {
        let theme = theme::current();
        let dim = Style::default().fg(theme.dim);
        if area.height > 1 {
            Line::styled(
                format!(
                    "  Preview changes{}{} / {}",
                    glyphs::current().status_separator,
                    selected + 1,
                    self.changes.len()
                ),
                Style::default().bold(),
            )
            .render(take_line(&mut area), buf);
        }
        let two_lines = area.width < 64 && area.height >= 2;
        let rows = usize::from(area.height) / if two_lines { 2 } else { 1 };
        let start = (selected + 1).saturating_sub(rows);
        for (index, change) in self.changes.iter().enumerate().skip(start).take(rows) {
            let focused = index == selected;
            let marker = if focused {
                glyphs::current().prompt
            } else {
                "  "
            };
            let before = format!("{} → ", change.before);
            let width = usize::from(area.width.saturating_sub(2));
            let id_width = if two_lines {
                width
            } else {
                width
                    .saturating_sub(before.width() + change.after.width() + 2)
                    .max(width / 3)
            };
            let id = truncate_by_width(&change.id, id_width);
            let style = if focused {
                selected_style()
            } else {
                Style::default()
            };
            let mut line = Line::styled(format!("{marker}{id}"), style);
            if two_lines {
                line.render(take_line(&mut area), buf);
                line = Line::default();
            }
            line.push_span(Span::styled(format!("  {before}"), dim));
            line.push_span(Span::styled(
                change.after.as_str(),
                Style::default().fg(theme.accent).bold(),
            ));
            line.render(take_line(&mut area), buf);
        }
    }
}
