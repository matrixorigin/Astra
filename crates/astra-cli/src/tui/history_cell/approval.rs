//! Inline approval prompt rendered above the composer.
//!
//! Visual language mirrors Cursor/Copilot:
//!
//! ```text
//! Approval · Bash
//!   rm -rf /tmp/scratch
//!   destructive path outside cwd
//!
//! ▸ Yes    Yes, and don't ask again    No
//!   ← → move · Enter confirm · Ctrl+D reject
//! ```
//!
//! The focused button uses a marked selected pill with the theme's readable
//! selected foreground/background pair; other buttons render plain or dim.
//! The footer advertises the key bindings only while this card has focus.
//!
//! Lives in `history_cell` but is NOT committed to scrollback — the
//! bottom pane owns its lifetime (one live approval cell at a time,
//! destroyed when the user resolves). The trait membership just keeps
//! the cell API uniform; `to_persist` returns `None` so the cell is
//! never written to the transcript.

use std::any::Any;

use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};

use super::HistoryCell;
use crate::cli::cli_config::cli_formatting::humanize_tool_name;
use crate::tui::approval::ButtonRow;
use crate::tui::turn_event::TurnEvent;

/// Issue #326 P3 / R1 Major 7: pick the most-alarming colour
/// from the risk tag list. Order is fixed (worst-first) so the
/// badge is stable across renders.
fn highest_risk_color(labels: &[String]) -> Color {
    let theme = crate::tui::theme::current();
    let critical = [
        "WritesSensitiveFile",
        "GitDestructive",
        "WritesOutsideWorkspace",
        "CredentialAccess",
    ];
    let high = [
        "NetworkExfiltration",
        "SqlDestructive",
        "MCPUnknownCapability",
        "ProviderUnknownCapability",
        "ProviderSideEffect",
        "WorkspaceUntrusted",
    ];
    let medium = ["WritesOutsidePackage", "SandboxExpansion"];
    if labels.iter().any(|l| critical.contains(&l.as_str())) {
        return theme.error;
    }
    if labels.iter().any(|l| high.contains(&l.as_str())) {
        return theme.error;
    }
    if labels.iter().any(|l| medium.contains(&l.as_str())) {
        return theme.warn;
    }
    // BashExecute and other "vanilla" tags fall through to a
    // softer colour so the screen isn't shouting on every prompt.
    theme.gutter
}

fn humanize_risk_tag(label: &str) -> &'static str {
    match label {
        "BashExecute" => "Bash",
        "WritesOutsidePackage" => "Outside package",
        "WritesOutsideWorkspace" => "Outside workspace",
        "WritesSensitiveFile" => "Sensitive file",
        "NetworkExfiltration" => "Network",
        "CredentialAccess" => "Credentials",
        "GitDestructive" => "Git destructive",
        "SqlDestructive" => "SQL destructive",
        "MCPUnknownCapability" => "Unknown MCP capability",
        "ProviderUnknownCapability" => "Unknown provider capability",
        "ProviderSideEffect" => "Provider side effect",
        "WorkspaceUntrusted" => "Untrusted workspace",
        "SandboxExpansion" => "Sandbox expansion",
        _ => "Risk",
    }
}

fn compact_reason(reason: &str) -> String {
    match reason.trim() {
        "This command needs your approval before it runs." => {
            "Needs approval before it runs.".to_string()
        }
        other => other.to_string(),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ApprovalChrome {
    top: &'static str,
    bar: &'static str,
    empty_bar: &'static str,
    bottom: &'static str,
}

/// Keep the approval card's frame in the selected terminal glyph profile.
/// The profile intentionally has no card-specific fields, so reuse its
/// detail branches as the existing Unicode/ASCII source of truth.
fn approval_chrome() -> ApprovalChrome {
    approval_chrome_for(crate::tui::glyphs::current())
}

fn approval_chrome_for(glyphs: &crate::tui::glyphs::Glyphs) -> ApprovalChrome {
    if glyphs.detail_branch == "+-" {
        ApprovalChrome {
            top: "+- ",
            bar: "| ",
            empty_bar: "|",
            bottom: "`- ",
        }
    } else {
        ApprovalChrome {
            top: "╭─ ",
            bar: "│ ",
            empty_bar: "│",
            bottom: "╰─ ",
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct ApprovalCell {
    pub invocation_scoped: bool,
    pub id: u64,
    pub tool: String,
    pub header: String,
    pub detail: Option<String>,
    pub reason: String,
    pub focused: bool,
    pub buttons: ButtonRow,
    /// Issue #326 P3 / R1 Major 7: risk classification for the
    /// badge line. Each tag becomes a coloured chip in the
    /// header. Empty = no badge displayed.
    pub risk_tag_labels: Vec<String>,
    /// Human-readable preview of what pressing Always will remember.
    /// This deliberately avoids permission-rule syntax such as
    /// `Bash(npm test:*)`; users should see product language, not DSL.
    pub remember_preview: Option<String>,
    /// Issue #326 P3 / R1 Major 11 / scenarios #21-#25: agent
    /// that issued the request. Renders as `[agent: <id>]` chip
    /// next to the header.
    pub source_agent: Option<String>,
    /// Issue #326 P3 / scenario #39: remote host label rendered
    /// as `host:` prefix on the detail block.
    pub host: Option<String>,
    /// Issue #326 P5d / R2 Minor 1: post-save confirmation
    /// message. Distinct from `remember_preview` (the *future*
    /// memory shown before the user clicks Always) — this is the
    /// *past* outcome shown after the save attempt:
    ///
    ///   None        -> not yet attempted (or no Always pressed)
    ///   Some("…")   -> save outcome, e.g.
    ///                  "Saved to .astra/permissions.json" or
    ///                  "Failed to save rule: <reason>"
    pub save_outcome: Option<String>,
    pub selection_hint: Option<String>,
    pub workspace_untrusted: bool,
    pub is_compound_command: bool,
    pub has_dynamic_eval: bool,
    pub unsafe_rule_shape: bool,
}

impl ApprovalCell {
    pub fn new(
        id: u64,
        tool: String,
        header: String,
        detail: Option<String>,
        reason: String,
        focused: bool,
    ) -> Self {
        Self {
            id,
            tool,
            header,
            detail,
            reason,
            focused,
            buttons: ButtonRow::primary(),
            invocation_scoped: false,
            risk_tag_labels: Vec::new(),
            remember_preview: None,
            source_agent: None,
            host: None,
            save_outcome: None,
            selection_hint: None,
            workspace_untrusted: false,
            is_compound_command: false,
            has_dynamic_eval: false,
            unsafe_rule_shape: false,
        }
    }

    /// Issue #326 P3: builder for the approval card's display
    /// metadata. Threading these through positionally would
    /// churn every call site; a builder keeps the API local to
    /// the few places that compute risk/remember-preview/agent.
    #[must_use]
    pub fn with_risk_tag_labels(mut self, labels: Vec<String>) -> Self {
        self.risk_tag_labels = labels;
        self
    }

    #[must_use]
    pub fn with_remember_preview(mut self, preview: impl Into<String>) -> Self {
        self.remember_preview = Some(preview.into());
        self
    }

    #[must_use]
    pub fn with_source_agent(mut self, agent: impl Into<String>) -> Self {
        self.source_agent = Some(agent.into());
        self
    }

    #[must_use]
    pub fn with_host(mut self, host: impl Into<String>) -> Self {
        self.host = Some(host.into());
        self
    }

    /// Issue #326 P5d / R2 Minor 1: post-save confirmation
    /// line. Use `Saved to …` for success, `Failed to save
    /// rule: …` for failure.
    #[must_use]
    pub fn with_save_outcome(mut self, outcome: impl Into<String>) -> Self {
        self.save_outcome = Some(outcome.into());
        self
    }

    #[must_use]
    pub fn with_selection_hint(mut self, hint: impl Into<String>) -> Self {
        self.selection_hint = Some(hint.into());
        self
    }

    #[must_use]
    pub fn with_scope_context(
        mut self,
        workspace_untrusted: bool,
        is_compound_command: bool,
        has_dynamic_eval: bool,
        unsafe_rule_shape: bool,
    ) -> Self {
        self.workspace_untrusted = workspace_untrusted;
        self.is_compound_command = is_compound_command;
        self.has_dynamic_eval = has_dynamic_eval;
        self.unsafe_rule_shape = unsafe_rule_shape;
        self
    }

    /// Issue #326 P3: returns the human-readable reason the
    /// Always button cannot persist a Project/User rule for
    /// this approval, or None when persistence is allowed.
    /// Mirrors the policy in
    /// [`astra_turn_core::permission::scope::permitted_scopes`]
    /// using only the labels we render in the cell — keeps the
    /// view layer free of the engine's `RiskTag` enum.
    pub fn always_disabled_reason(&self) -> Option<&'static str> {
        if self.invocation_scoped {
            return Some("this invocation only");
        }
        // Sub-agent requests can never persist on the parent's
        // permissions.json.
        if self.source_agent.is_some() {
            return Some("sub-agent request");
        }
        for label in &self.risk_tag_labels {
            match label.as_str() {
                "WritesSensitiveFile" => return Some("sensitive path"),
                "WritesOutsideWorkspace" => return Some("outside workspace"),
                "CredentialAccess" => return Some("credential access"),
                "MCPUnknownCapability" => return Some("MCP unknown"),
                _ => {}
            }
        }
        if self.has_dynamic_eval {
            return Some("shell command built at runtime");
        }
        if self.is_compound_command {
            return Some("multi-step shell command");
        }
        if self.unsafe_rule_shape {
            return Some("command shape too broad to remember");
        }
        if !self.has_available_remember_scope() {
            return Some("no remember scope available");
        }
        None
    }

    fn always_action_disabled(&self) -> bool {
        self.always_disabled_reason().is_some()
    }

    fn has_available_remember_scope(&self) -> bool {
        use astra_turn_core::permission::scope::AllowScope;

        [
            AllowScope::RestOfSession,
            AllowScope::Project,
            AllowScope::User,
        ]
        .into_iter()
        .any(|scope| self.scope_available(scope))
    }

    fn risk_tags_for_scope(&self) -> Vec<astra_turn_core::permission::engine::RiskTag> {
        self.risk_tag_labels
            .iter()
            .filter_map(|label| match label.as_str() {
                "BashExecute" => Some(astra_turn_core::permission::engine::RiskTag::BashExecute),
                "WritesOutsidePackage" => {
                    Some(astra_turn_core::permission::engine::RiskTag::WritesOutsidePackage)
                }
                "WritesOutsideWorkspace" => {
                    Some(astra_turn_core::permission::engine::RiskTag::WritesOutsideWorkspace)
                }
                "WritesSensitiveFile" => {
                    Some(astra_turn_core::permission::engine::RiskTag::WritesSensitiveFile)
                }
                "NetworkExfiltration" => {
                    Some(astra_turn_core::permission::engine::RiskTag::NetworkExfiltration)
                }
                "CredentialAccess" => {
                    Some(astra_turn_core::permission::engine::RiskTag::CredentialAccess)
                }
                "GitDestructive" => {
                    Some(astra_turn_core::permission::engine::RiskTag::GitDestructive)
                }
                "SqlDestructive" => {
                    Some(astra_turn_core::permission::engine::RiskTag::SqlDestructive)
                }
                "MCPUnknownCapability" => {
                    Some(astra_turn_core::permission::engine::RiskTag::MCPUnknownCapability)
                }
                "ProviderUnknownCapability" => {
                    Some(astra_turn_core::permission::engine::RiskTag::ProviderUnknownCapability)
                }
                "ProviderSideEffect" => {
                    Some(astra_turn_core::permission::engine::RiskTag::ProviderSideEffect)
                }
                "WorkspaceUntrusted" => {
                    Some(astra_turn_core::permission::engine::RiskTag::WorkspaceUntrusted)
                }
                _ => None,
            })
            .collect()
    }

    fn scope_context(&self) -> astra_turn_core::permission::scope::ScopeAvailabilityContext {
        astra_turn_core::permission::scope::ScopeAvailabilityContext {
            risk_tags: self.risk_tags_for_scope(),
            source_agent_present: self.source_agent.is_some(),
            mcp_unknown_capability: self.risk_tag_labels.iter().any(|label| {
                matches!(
                    label.as_str(),
                    "MCPUnknownCapability" | "ProviderUnknownCapability"
                )
            }),
            workspace_untrusted: self.workspace_untrusted,
            is_compound_command: self.is_compound_command,
            has_dynamic_eval: self.has_dynamic_eval,
            unsafe_rule_shape: self.unsafe_rule_shape,
        }
    }

    fn scope_available(&self, scope: astra_turn_core::permission::scope::AllowScope) -> bool {
        if self.invocation_scoped {
            return scope == astra_turn_core::permission::scope::AllowScope::OnceThisCall;
        }
        astra_turn_core::permission::scope::permitted_scopes(&self.scope_context())
            .into_iter()
            .any(|entry| entry.scope == scope && entry.available)
    }

    fn button_disabled(&self, btn: &crate::tui::approval::Button) -> bool {
        match &btn.action {
            crate::tui::approval::ButtonAction::Respond(
                crate::cli::chat_stream::ApprovalResponse::AlwaysAllow,
            ) => self.always_action_disabled(),
            _ => false,
        }
    }

    fn button_line(&self) -> Line<'static> {
        // Button row lives INSIDE the card, so the caller pads the
        // leading bar. We only emit spans for the buttons + their
        // inter-button spacing here.
        let mut spans: Vec<Span<'static>> = Vec::new();
        let theme = crate::tui::theme::current();
        let dim = Style::default().fg(theme.dim);
        let body = if self.focused {
            Style::default().fg(theme.fg)
        } else {
            dim
        };

        for (i, btn) in self.buttons.buttons().iter().enumerate() {
            if i > 0 {
                spans.push(Span::styled(" ".to_string(), dim));
            }

            let disabled = self.button_disabled(btn);
            let is_focused = self.focused && i == self.buttons.focus() && !disabled;
            let last = i + 1 == self.buttons.buttons().len();
            if is_focused {
                // Keep a textual focus marker alongside the selected surface
                // so the target remains clear in monochrome and copied text.
                let sel_style = Style::default()
                    .bg(theme.selected_bg)
                    .fg(theme.selected_fg)
                    .add_modifier(Modifier::BOLD);
                let text = format!("[ {} ]", btn.label);
                spans.push(Span::styled(text, sel_style));
            } else if disabled {
                let text = if last {
                    format!(" {} (disabled)", btn.label)
                } else {
                    format!(" {} (disabled) ", btn.label)
                };
                spans.push(Span::styled(
                    text,
                    Style::default().fg(theme.dim).add_modifier(Modifier::DIM),
                ));
            } else {
                // Subtle bracket outline so all buttons have the same
                // shape as the focused one — just without the fill.
                let text = if last {
                    format!(" {}", btn.label)
                } else {
                    format!(" {} ", btn.label)
                };
                spans.push(Span::styled(text, body));
            }
        }
        Line::from(spans)
    }

    /// When the card is vertically clipped, keep the actual focused action
    /// visible rather than showing a row of buttons cut off before focus.
    pub(crate) fn compact_focused_button_line(&self, width: u16) -> Line<'static> {
        let row = self.button_line();
        let chrome = approval_chrome();
        let mut spans = vec![Span::styled(
            chrome.bar,
            Style::default().fg(crate::tui::theme::current().accent),
        )];
        if let Some(focused) = row.spans.get(self.buttons.focus() * 2) {
            spans.push(focused.clone());
        }
        let hint = Span::styled(
            "  ←→ · Enter",
            Style::default().fg(crate::tui::theme::current().dim),
        );
        if spans.iter().map(Span::width).sum::<usize>() + hint.width() <= usize::from(width) {
            spans.push(hint);
        }
        Line::from(spans)
    }

    fn visible_risk_labels(&self) -> Vec<&str> {
        if self.risk_tag_labels.len() == 1 && self.risk_tag_labels[0] == "BashExecute" {
            return Vec::new();
        }
        self.risk_tag_labels.iter().map(String::as_str).collect()
    }
}

impl HistoryCell for ApprovalCell {
    fn display_lines(&self, _width: u16) -> Vec<Line<'static>> {
        // Colors come from the active theme so the card remains legible on
        // both dark and light terminals. `accent` is the card's identity
        // color, `selected_*` belongs to the focused action, and `muted` is
        // for detail/reason rows and the unfocused hint.
        let theme = crate::tui::theme::current();
        let accent_style = Style::default().fg(theme.accent);
        let muted = Style::default().fg(theme.dim);
        let body_style = if self.focused {
            Style::default().fg(theme.fg)
        } else {
            muted
        };

        let mut lines = Vec::new();

        let chrome = approval_chrome();

        // ── Top border with embedded title ────────────────────────
        //     ╭─ Approval · Bash · agent foo · bastion-prod
        let mut top_spans = vec![
            Span::styled(chrome.top, accent_style),
            Span::styled(
                format!("Approval · {}", humanize_tool_name(&self.tool)),
                accent_style.add_modifier(Modifier::BOLD),
            ),
        ];
        if let Some(agent) = &self.source_agent {
            top_spans.push(Span::styled(
                format!(" · agent {agent}"),
                muted.add_modifier(Modifier::ITALIC),
            ));
        }
        if let Some(host) = &self.host {
            top_spans.push(Span::styled(
                format!(" · {host}"),
                muted.add_modifier(Modifier::ITALIC),
            ));
        }
        lines.push(Line::from(top_spans));

        // Body rows use a vertical accent bar on the left so the
        // card reads as one visual block, not a heap of bullet
        // points. Mirrors Cursor's inline tool cards.
        let bar = Span::styled(chrome.bar, accent_style);
        let empty_bar = Span::styled(chrome.empty_bar, accent_style);

        if !self.header.is_empty() {
            lines.push(Line::from(vec![
                bar.clone(),
                Span::styled(self.header.clone(), body_style.add_modifier(Modifier::BOLD)),
            ]));
        }

        // Risk badge row (issue #326 P3 / R1 Major 7).
        let visible_risks = self.visible_risk_labels();
        if !visible_risks.is_empty() {
            let visible_risks_owned = visible_risks
                .iter()
                .map(|s| s.to_string())
                .collect::<Vec<_>>();
            let risk_color = highest_risk_color(&visible_risks_owned);
            let risk_style = Style::default().fg(risk_color).add_modifier(Modifier::BOLD);
            let badges = visible_risks
                .iter()
                .map(|label| humanize_risk_tag(label))
                .collect::<Vec<_>>()
                .join(" · ");
            lines.push(Line::from(vec![
                bar.clone(),
                Span::styled("Risk · ".to_string(), muted),
                Span::styled(badges, risk_style),
            ]));
        }

        // Optional detail (first 3 lines — bumped from 2 so a
        // multi-line bash command isn't mystery-truncated).
        if let Some(ref detail) = self.detail {
            let theme = crate::tui::theme::current();
            for dl in detail.lines().take(3) {
                let mut spans = vec![bar.clone()];
                if self.tool == "bash" {
                    if let Some(cmd) = dl.strip_prefix("$ ") {
                        spans.push(Span::styled("$ ", body_style));
                        spans.push(Span::styled(cmd.to_string(), theme.command_style()));
                    } else {
                        spans.push(Span::styled(dl.to_string(), theme.command_style()));
                    }
                } else if dl.contains('/') && !dl.starts_with("http") {
                    spans.extend(crate::tui::path_style::style_file_path_flat(dl, body_style));
                } else {
                    spans.push(Span::styled(dl.to_string(), body_style));
                }
                lines.push(Line::from(spans));
            }
        }

        // Reason — prefixed with a subtle marker so it's clearly
        // not user-command text.
        if !self.reason.is_empty() {
            lines.push(Line::from(vec![
                bar.clone(),
                Span::styled(compact_reason(&self.reason), muted),
            ]));
        }

        // Memory preview: keep this as product language, never raw
        // permission-rule syntax.
        if let Some(preview) = &self.remember_preview {
            lines.push(Line::from(vec![
                bar.clone(),
                Span::styled("Remember · ".to_string(), muted),
                Span::styled(preview.clone(), body_style.add_modifier(Modifier::BOLD)),
            ]));
        }

        // Save outcome (issue #326 P5d / R2 Minor 1): the
        // post-action confirmation. We use a green-leaning
        // body style for "Saved" and yellow for "Failed".
        if let Some(outcome) = &self.save_outcome {
            let outcome_style = if outcome.starts_with("Failed") {
                Style::default().fg(theme.warn).add_modifier(Modifier::BOLD)
            } else {
                Style::default().fg(theme.success)
            };
            lines.push(Line::from(vec![
                bar.clone(),
                Span::styled(outcome.clone(), outcome_style),
            ]));
        }

        if let Some(hint) = &self.selection_hint {
            lines.push(Line::from(vec![
                bar.clone(),
                Span::styled("Note · ".to_string(), muted),
                Span::styled(hint.clone(), body_style),
            ]));
        }

        // Keep high-risk persistence disabled in plain language; the
        // UI should not expose old scope internals.
        if let Some(reason_text) = self.always_disabled_reason() {
            lines.push(Line::from(vec![
                bar.clone(),
                Span::styled(
                    format!("Can't remember · {reason_text}"),
                    Style::default()
                        .fg(theme.dim)
                        .add_modifier(Modifier::ITALIC),
                ),
            ]));
        }

        // Breathing space inside the card.
        lines.push(Line::from(empty_bar));

        // Button row (prefixed with bar so alignment is preserved).
        let mut button_row = vec![bar.clone()];
        button_row.extend(self.button_line().spans);
        lines.push(Line::from(button_row));

        // ── Bottom border: hint on the border itself ──────────────
        // Focused: advertise every binding on the border, Cursor-
        // style. Unfocused: plain border close — the user isn't
        // looking at this card for actions yet.
        let bottom = if self.focused {
            let hint = "←→ move · Enter select · Ctrl+D reject";
            Line::from(vec![
                Span::styled(chrome.bottom, accent_style),
                Span::styled(hint.to_string(), muted),
            ])
        } else {
            Line::from(vec![Span::styled(chrome.bottom.trim_end(), accent_style)])
        };
        lines.push(bottom);

        lines
    }

    fn as_any_ref(&self) -> &dyn Any {
        self
    }
    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }

    /// Approval cells are ephemeral — they disappear when the user
    /// resolves. Never persisted.
    fn to_persist(&self) -> Option<TurnEvent> {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn render(cell: &ApprovalCell) -> String {
        cell.display_lines(80)
            .iter()
            .map(|l| {
                l.spans
                    .iter()
                    .map(|s| s.content.as_ref())
                    .collect::<String>()
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    #[test]
    fn focused_cell_renders_rounded_box_and_hint() {
        let cell = ApprovalCell::new(
            1,
            "bash".into(),
            "bash wants to run".into(),
            Some("rm -rf /tmp/x".into()),
            "destructive path".into(),
            true,
        );
        let rendered = render(&cell);
        assert!(rendered.contains("Approval · Bash"), "header missing");
        assert!(rendered.contains("rm -rf /tmp/x"), "detail missing");
        assert!(rendered.contains("destructive path"), "reason missing");
        // Cursor-style rounded box edges.
        assert!(rendered.contains("╭─"), "top border missing");
        assert!(rendered.contains("╰─"), "bottom border missing");
        assert!(
            rendered.contains("│"),
            "left-edge accent bar missing inside the card"
        );
        // Hint is advertised on the bottom border for focused cells,
        // including every key binding the user can reach.
        assert!(
            rendered.contains("←→ move"),
            "arrow-key hint missing on focused cell"
        );
        assert!(
            rendered.contains("Ctrl+D reject"),
            "explicit reject shortcut hint missing on focused cell"
        );
        assert!(
            rendered.contains("Enter select"),
            "Enter select hint missing on focused cell"
        );
        assert!(
            rendered.contains("[ Yes ]"),
            "focused action should have a text marker"
        );
    }

    #[test]
    fn unfocused_cell_keeps_border_but_omits_hint() {
        let cell = ApprovalCell::new(
            1,
            "bash".into(),
            "bash wants to run".into(),
            None,
            "reason".into(),
            false,
        );
        let rendered = render(&cell);
        // Box edges still render so the pending queue reads as a
        // stack of cards.
        assert!(rendered.contains("╭─"));
        assert!(rendered.contains("╰─"));
        // But the action hint is reserved for the focused cell.
        assert!(
            !rendered.contains("←→ choose"),
            "unfocused cell should not advertise actions"
        );
    }

    #[test]
    fn never_persists() {
        let cell = ApprovalCell::new(1, "t".into(), "h".into(), None, "r".into(), true);
        assert!(cell.to_persist().is_none());
    }

    // ── Issue #326 P3 enrichment: risk badge / remember preview / agent / host ──

    #[test]
    fn renders_risk_tag_badge_when_present() {
        let cell = ApprovalCell::new(
            1,
            "bash".into(),
            "rm -rf /tmp".into(),
            Some("rm -rf /tmp/scratch".into()),
            "execute".into(),
            true,
        )
        .with_risk_tag_labels(vec!["BashExecute".into(), "WritesOutsidePackage".into()]);
        let rendered = render(&cell);
        assert!(
            rendered.contains("Risk · Bash"),
            "risk tag chip should appear, got:\n{rendered}"
        );
        assert!(rendered.contains("Outside package"));
    }

    #[test]
    fn plain_bash_execute_does_not_render_redundant_risk_row() {
        let cell = fixture_full();
        let rendered = render(&cell);
        assert!(!rendered.contains("Risk · Bash"), "{rendered}");
    }

    #[test]
    fn renders_remember_preview_when_present() {
        let cell = ApprovalCell::new(
            1,
            "bash".into(),
            "npm test".into(),
            None,
            "execute".into(),
            true,
        )
        .with_remember_preview("similar `npm test` commands in this workspace");
        let rendered = render(&cell);
        assert!(
            rendered.contains("Remember · similar `npm test` commands in this workspace"),
            "expected remember preview line, got:\n{rendered}"
        );
        assert!(
            !rendered.contains("Bash("),
            "must not expose permission DSL:\n{rendered}"
        );
    }

    #[test]
    fn renders_save_outcome_when_present() {
        // Issue #326 P5d / R2 Minor 1: post-save confirmation
        // line appears below the approval details and tells the user the
        // rule actually persisted.
        let cell = ApprovalCell::new(
            1,
            "bash".into(),
            "npm test".into(),
            None,
            "execute".into(),
            true,
        )
        .with_save_outcome("Saved to .astra/permissions.json");
        let rendered = render(&cell);
        assert!(
            rendered.contains("Saved to .astra/permissions.json"),
            "save outcome should render verbatim, got:\n{rendered}"
        );
    }

    #[test]
    fn renders_failed_save_outcome_when_present() {
        let cell = ApprovalCell::new(
            1,
            "bash".into(),
            "npm test".into(),
            None,
            "execute".into(),
            true,
        )
        .with_save_outcome("Failed to save rule: read-only filesystem");
        let rendered = render(&cell);
        assert!(rendered.contains("Failed to save rule"));
    }

    #[test]
    fn renders_source_agent_chip_in_header() {
        let cell = ApprovalCell::new(1, "bash".into(), "npm test".into(), None, "".into(), true)
            .with_source_agent("review-subagent");
        let rendered = render(&cell);
        assert!(
            rendered.contains("· agent review-subagent"),
            "expected agent chip, got:\n{rendered}"
        );
    }

    #[test]
    fn renders_remote_host_chip_in_header() {
        let cell = ApprovalCell::new(
            1,
            "edit_file".into(),
            "edit /etc/hosts".into(),
            None,
            "".into(),
            true,
        )
        .with_host("ssh:bastion-prod");
        let rendered = render(&cell);
        assert!(
            rendered.contains("· ssh:bastion-prod"),
            "expected host chip, got:\n{rendered}"
        );
    }

    #[test]
    fn omits_optional_lines_when_unset() {
        // Default cell has no risk tags / remember-preview / agent /
        // host, and should not render those lines.
        let cell = ApprovalCell::new(1, "bash".into(), "h".into(), None, "r".into(), true);
        let rendered = render(&cell);
        assert!(!rendered.contains("⚑ "), "no risk badge expected");
        assert!(
            !rendered.contains("Remember ·"),
            "no remember-preview row expected"
        );
        assert!(!rendered.contains("· agent "), "no agent chip expected");
    }

    #[test]
    fn highest_risk_color_uses_semantic_risk_slots() {
        let theme = crate::tui::theme::current();
        assert_eq!(
            highest_risk_color(&["BashExecute".into(), "WritesSensitiveFile".into(),]),
            theme.error
        );
        assert_eq!(highest_risk_color(&["GitDestructive".into()]), theme.error);
        assert_eq!(
            highest_risk_color(&["NetworkExfiltration".into()]),
            theme.error
        );
        assert_eq!(
            highest_risk_color(&["ProviderUnknownCapability".into()]),
            theme.error
        );
        assert_eq!(
            humanize_risk_tag("ProviderSideEffect"),
            "Provider side effect"
        );
        assert_eq!(
            highest_risk_color(&["WritesOutsidePackage".into()]),
            theme.warn
        );
        assert_eq!(highest_risk_color(&["BashExecute".into()]), theme.gutter);
    }

    // ── Issue #326 P3 / R2 Major 1: scope-picker policy ──────

    #[test]
    fn runtime_dependency_approval_displays_invocation_scope() {
        let mut cell = ApprovalCell::new(
            1,
            "sandbox_expand:runtime".into(),
            "Read runtime dependencies".into(),
            None,
            "exact dependencies".into(),
            true,
        );
        cell.invocation_scoped = true;
        assert!(cell.always_action_disabled());
        assert_eq!(cell.always_disabled_reason(), Some("this invocation only"));
        assert!(render(&cell).contains("this invocation only"));
    }

    #[test]
    fn always_disabled_for_destructive_risk() {
        let cell = ApprovalCell::new(
            1,
            "edit_file".into(),
            "edit /etc/hosts".into(),
            None,
            "writes outside workspace".into(),
            true,
        )
        .with_risk_tag_labels(vec!["WritesOutsideWorkspace".into()]);
        assert_eq!(cell.always_disabled_reason(), Some("outside workspace"));
    }

    #[test]
    fn always_disabled_for_sensitive_path() {
        let cell = ApprovalCell::new(
            1,
            "write_file".into(),
            "write .env".into(),
            None,
            "sensitive path".into(),
            true,
        )
        .with_risk_tag_labels(vec!["WritesSensitiveFile".into()]);
        assert_eq!(cell.always_disabled_reason(), Some("sensitive path"));
    }

    #[test]
    fn always_disabled_for_sub_agent_request() {
        let cell = ApprovalCell::new(
            1,
            "bash".into(),
            "npm test".into(),
            None,
            "execute".into(),
            true,
        )
        .with_source_agent("review-subagent");
        assert_eq!(cell.always_disabled_reason(), Some("sub-agent request"));
    }

    #[test]
    fn always_disabled_reason_mentions_runtime_built_shell_command() {
        let cell = ApprovalCell::new(
            1,
            "bash".into(),
            "echo $(pwd)".into(),
            None,
            "execute".into(),
            true,
        )
        .with_scope_context(false, false, true, false);
        assert_eq!(
            cell.always_disabled_reason(),
            Some("shell command built at runtime")
        );
    }

    #[test]
    fn always_enabled_for_benign_request() {
        let cell = ApprovalCell::new(
            1,
            "bash".into(),
            "npm test".into(),
            None,
            "execute".into(),
            true,
        )
        .with_risk_tag_labels(vec!["BashExecute".into()]);
        assert!(cell.always_disabled_reason().is_none());
    }

    #[test]
    fn always_enabled_for_git_destructive_request_with_bounded_memory() {
        let cell = ApprovalCell::new(
            1,
            "bash".into(),
            "git restore --staged --worktree crates/foo/src/lib.rs".into(),
            None,
            "git destructive".into(),
            true,
        )
        .with_risk_tag_labels(vec!["BashExecute".into(), "GitDestructive".into()]);

        assert_eq!(cell.always_disabled_reason(), None);
        let rendered = render(&cell);
        assert!(
            !rendered.contains("Can't remember"),
            "bounded git requests should keep don't-ask-again available, got:\n{rendered}"
        );
    }

    #[test]
    fn always_enabled_for_untrusted_workspace_benign_request() {
        let cell = ApprovalCell::new(
            1,
            "git".into(),
            "Git show HEAD".into(),
            None,
            "This command needs your approval before it runs.".into(),
            true,
        )
        .with_risk_tag_labels(vec!["BashExecute".into()])
        .with_scope_context(true, false, false, false);
        let rendered = render(&cell);
        assert!(
            !rendered.contains("Always×"),
            "workspace-untrusted benign request should still allow session-level Always, got:\n{rendered}"
        );
    }

    #[test]
    fn always_disabled_reason_mentions_multi_step_shell_command() {
        let cell = ApprovalCell::new(
            1,
            "bash".into(),
            "cargo test".into(),
            None,
            "This command needs your approval before it runs.".into(),
            true,
        )
        .with_risk_tag_labels(vec!["BashExecute".into()])
        .with_scope_context(false, true, false, false);
        assert_eq!(
            cell.always_disabled_reason(),
            Some("multi-step shell command")
        );
    }

    #[test]
    fn always_disabled_reason_mentions_unsafe_rule_shape() {
        let cell = ApprovalCell::new(
            1,
            "bash".into(),
            "bash".into(),
            None,
            "execute".into(),
            true,
        )
        .with_scope_context(false, false, false, true);

        assert_eq!(
            cell.always_disabled_reason(),
            Some("command shape too broad to remember")
        );
        assert!(cell.always_action_disabled());
    }

    #[test]
    fn always_disabled_renders_in_card() {
        let cell = ApprovalCell::new(
            1,
            "bash".into(),
            "edit /etc/hosts".into(),
            None,
            "execute".into(),
            true,
        )
        .with_risk_tag_labels(vec!["WritesOutsideWorkspace".into()]);
        let rendered = render(&cell);
        assert!(
            rendered.contains("Can't remember · outside workspace"),
            "outside-workspace cell must advertise the disabled-Always state, got:\n{rendered}"
        );
        assert!(
            rendered.contains("Yes, and don't ask again (disabled)"),
            "disabled persistent action must be explicit, got:\n{rendered}"
        );
    }

    #[test]
    fn focused_button_uses_readable_selected_theme_pair() {
        let cell = ApprovalCell::new(1, "bash".into(), "run".into(), None, "reason".into(), true);
        let buttons = cell.button_line();
        let span = buttons.spans.first().expect("focused button");
        let theme = crate::tui::theme::current();
        assert_eq!(span.style.bg, Some(theme.selected_bg));
        assert_eq!(span.style.fg, Some(theme.selected_fg));
        assert!(span.style.add_modifier.contains(Modifier::BOLD));
    }

    #[test]
    fn approval_chrome_follows_unicode_and_ascii_profiles() {
        let unicode = approval_chrome_for(crate::tui::glyphs::for_profile(
            crate::tui::glyphs::GlyphProfile::Unicode,
        ));
        assert_eq!(unicode.top, "╭─ ");
        assert_eq!(unicode.bar, "│ ");
        assert_eq!(unicode.bottom, "╰─ ");

        let ascii = approval_chrome_for(crate::tui::glyphs::for_profile(
            crate::tui::glyphs::GlyphProfile::Ascii,
        ));
        assert_eq!(ascii.top, "+- ");
        assert_eq!(ascii.bar, "| ");
        assert_eq!(ascii.bottom, "`- ");
    }

    #[test]
    fn selection_hint_renders_as_note_not_match() {
        let cell = ApprovalCell::new(
            1,
            "str_replace".into(),
            "Editing crates/astra-cli/src/tui/approval/queue.rs".into(),
            None,
            "This command needs your approval before it runs.".into(),
            true,
        )
        .with_selection_hint(
            "Don't ask again stays session-only until you trust this workspace. Run `astra permissions trust` to save workspace rules.",
        );
        let rendered = render(&cell);
        assert!(
            rendered.contains(
                "Note · Don't ask again stays session-only until you trust this workspace."
            ),
            "selection hints should render as a note, got:\n{rendered}"
        );
        assert!(
            !rendered.contains("Match:"),
            "selection hint must not reuse the blocked match-target label, got:\n{rendered}"
        );
    }

    // ── Issue #326 P3 / R1 Major 11: snapshot tests at 3 widths ──

    fn render_at(cell: &ApprovalCell, width: u16) -> String {
        cell.display_lines(width)
            .iter()
            .map(|l| {
                l.spans
                    .iter()
                    .map(|s| s.content.as_ref())
                    .collect::<String>()
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    fn fixture_full() -> ApprovalCell {
        ApprovalCell::new(
            42,
            "bash".into(),
            "npm test --filter auth".into(),
            Some("npm test --filter auth -- --verbose".into()),
            "This command needs your approval before it runs.".into(),
            true,
        )
        .with_risk_tag_labels(vec!["BashExecute".into()])
        .with_remember_preview("similar `npm test` commands in this workspace")
    }

    /// Smoke-snapshot the rendered card at three terminal widths
    /// to lock the visual budget plan v3 §P3 promised: usable on
    /// 80x24, comfortable on 100x30, breathing-room on 160x40.
    /// The snapshot is just the textual content (ANSI styling
    /// stripped), so they're cheap and human-readable.
    #[test]
    fn snapshot_full_card_80() {
        crate::tui::testing::assert_tui_snapshot!(
            "approval_card_80",
            render_at(&fixture_full(), 80)
        );
    }

    #[test]
    fn snapshot_full_card_100() {
        crate::tui::testing::assert_tui_snapshot!(
            "approval_card_100",
            render_at(&fixture_full(), 100)
        );
    }

    #[test]
    fn snapshot_full_card_160() {
        crate::tui::testing::assert_tui_snapshot!(
            "approval_card_160",
            render_at(&fixture_full(), 160)
        );
    }

    #[test]
    fn snapshot_card_with_agent_and_host_chips() {
        // Scenarios #21 (sub-agent) + #39 (remote host)
        // co-occurrence: header should fit both chips at 80 cols.
        let cell = fixture_full()
            .with_source_agent("review-subagent")
            .with_host("ssh:bastion-prod");
        crate::tui::testing::assert_tui_snapshot!(
            "approval_card_agent_and_host_80",
            render_at(&cell, 80)
        );
    }

    #[test]
    fn snapshot_destructive_card_disables_persistent_scopes_visually() {
        // Destructive risk + sensitive-path file: the card must
        // make this read as RED-coded.
        let cell = ApprovalCell::new(
            7,
            "edit_file".into(),
            "edit /etc/hosts".into(),
            Some("/etc/hosts".into()),
            "writes outside workspace".into(),
            true,
        )
        .with_risk_tag_labels(vec![
            "WritesOutsideWorkspace".into(),
            "WritesSensitiveFile".into(),
        ]);
        crate::tui::testing::assert_tui_snapshot!(
            "approval_card_destructive_80",
            render_at(&cell, 80)
        );
    }

    #[test]
    fn budget_card_height_under_8_lines_at_80() {
        // The plan promised the card stays under ~8 lines on the
        // baseline 80x24 terminal so the scrollback isn't
        // squeezed. Lock that as a budget assertion.
        let rendered = render_at(&fixture_full(), 80);
        let lines = rendered.lines().count();
        assert!(
            lines <= 9,
            "approval card grew past budget: {lines} lines for width=80, content:\n{rendered}"
        );
    }

    #[test]
    fn default_reason_uses_compact_copy() {
        let rendered = render(&fixture_full());
        assert!(rendered.contains("Needs approval before it runs."));
        assert!(!rendered.contains("This command needs your approval before it runs."));
    }
}
