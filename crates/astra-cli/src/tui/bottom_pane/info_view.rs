use std::cell::{Cell, Ref, RefCell};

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
use crate::tui::{
    inspection::{InspectorFactStatus, WorkbenchInspection},
    theme,
};

const MAX_VISIBLE: usize = 14;

#[derive(Default)]
struct Reflow {
    width: u16,
    rows: Vec<Line<'static>>,
    // Visual row where each source line starts, for width changes.
    starts: Vec<usize>,
}

fn label_column(label: &str, width: usize) -> String {
    let gap = width.saturating_sub(label.width()).max(1);
    format!("{label}{}", " ".repeat(gap))
}

/// A read-only scrollable text view for displaying command output inline.
pub(crate) struct InfoView {
    command: Option<String>,
    title: String,
    lines: Vec<Line<'static>>,
    scroll: Cell<usize>,
    completed: bool,
    reopen: Option<String>,
    memory_id: Option<String>,
    prepare_delete: bool,
    primary_workspace: bool,
    data_rows: bool,
    // Immutable source lines need reflow only when the terminal width changes.
    layout: RefCell<Reflow>,
    visible_rows: Cell<usize>,
}

impl InfoView {
    pub fn with_command(mut self, command: impl Into<String>) -> Self {
        self.command = Some(command.into());
        self
    }

    pub fn new(title: String, lines: Vec<Line<'static>>) -> Self {
        Self {
            command: None,
            title,
            lines,
            scroll: Cell::new(0),
            completed: false,
            reopen: None,
            memory_id: None,
            prepare_delete: false,
            primary_workspace: false,
            data_rows: false,
            layout: RefCell::default(),
            visible_rows: Cell::new(MAX_VISIBLE),
        }
    }

    // Keep the identity for invalidation even when it cannot be used as a positional argument.
    fn can_prepare_delete(&self) -> bool {
        self.memory_id
            .as_deref()
            .is_some_and(|id| !id.starts_with('-'))
    }

    pub fn with_memory_id(mut self, id: &str) -> Self {
        self.memory_id = Some(id.to_owned());
        self
    }

    pub fn with_reopen(mut self, parent: &str) -> Self {
        self.reopen = Some(parent.to_string());
        self
    }

    /// Raw data such as a patch contains significant tabs and spaces.
    pub fn with_data_rows(mut self) -> Self {
        self.data_rows = true;
        self
    }

    /// Give a dense evidence report the full reading area.
    pub fn with_primary_workspace(mut self) -> Self {
        self.primary_workspace = true;
        self
    }

    pub fn from_plain(title: &str, text: Vec<String>) -> Self {
        // Plain command output is still primary content. Rendering the entire
        // panel as dim makes facts, diagnostics, and action guidance read as
        // inactive chrome; callers that need a secondary line can provide a
        // structured view instead.
        let content = Style::default().fg(theme::current().fg);
        let lines: Vec<Line<'static>> = text
            .into_iter()
            .map(|s| Line::from(Span::styled(s, content)))
            .collect();
        Self::new(title.to_string(), lines)
    }

    pub fn from_key_value(title: &str, pairs: Vec<(&str, String)>) -> Self {
        let theme = theme::current();
        let dim = Style::default().fg(theme.dim);
        let val_style = Style::default().fg(theme.fg);
        let column = pairs
            .iter()
            .map(|(key, _)| key.width() + 3)
            .max()
            .unwrap_or(0)
            .min(16);
        let lines: Vec<Line<'static>> = pairs
            .into_iter()
            .map(|(key, val)| {
                Line::from(vec![
                    Span::styled(
                        format!("  {}", label_column(&format!("{key}:"), column)),
                        dim,
                    ),
                    Span::styled(val, val_style),
                ])
            })
            .collect();
        Self::new(title.to_string(), lines)
    }

    /// Present an inspection payload without treating missing evidence as a
    /// successful value.  Keeping the status until this final render step
    /// makes the same facts safe to reuse in non-TUI surfaces.
    pub fn from_inspection(title: &str, inspection: WorkbenchInspection) -> Self {
        let theme = theme::current();
        let dim = Style::default().fg(theme.dim);
        let heading = Style::default()
            .fg(theme.accent)
            .add_modifier(Modifier::BOLD);
        let observed = Style::default().fg(theme.fg);
        let unavailable = Style::default().fg(theme.dim);
        let degraded = Style::default().fg(theme.error);
        let mut lines = Vec::new();

        for (section_index, section) in inspection.sections.into_iter().enumerate() {
            if section_index > 0 {
                lines.push(Line::default());
            }
            lines.push(Line::from(Span::styled(section.title, heading)));
            lines.push(Line::from(vec![
                Span::styled("  Source · ", dim),
                Span::styled(section.source, dim),
            ]));
            for fact in section.facts {
                let value_style = match fact.status {
                    InspectorFactStatus::Observed => observed,
                    InspectorFactStatus::NotRecorded => unavailable,
                    InspectorFactStatus::Degraded => degraded,
                };
                let marker = match fact.status {
                    InspectorFactStatus::Observed => "  ",
                    InspectorFactStatus::NotRecorded => "  · ",
                    InspectorFactStatus::Degraded => "  ! ",
                };
                lines.push(Line::from(vec![
                    Span::styled(marker, dim),
                    Span::styled(label_column(&fact.label, 22), dim),
                    Span::styled(fact.value, value_style),
                ]));
            }
        }

        Self::new(title.to_string(), lines)
    }

    /// Render a typed reflection without flattening its observations,
    /// evidence, and advisory proposals into one indistinguishable log.  A
    /// reflection is read-only evidence: this view intentionally exposes no
    /// implicit apply action.
    pub fn from_reflection(
        title: &str,
        provenance: &str,
        report: astra_services::reflect::ReflectReport,
    ) -> Self {
        let theme = theme::current();
        let dim = Style::default().fg(theme.dim);
        let heading = Style::default()
            .fg(theme.accent)
            .add_modifier(Modifier::BOLD);
        let normal = Style::default().fg(theme.fg);
        let warn = Style::default().fg(theme.warn);
        let error = Style::default().fg(theme.error);
        let advisory = Style::default().fg(theme.accent);
        let mut lines = vec![
            Line::from(Span::styled("Provenance", heading)),
            Line::from(vec![
                Span::styled("  Source · ", dim),
                Span::styled(provenance.to_string(), normal),
            ]),
            Line::from(vec![
                Span::styled("  Coverage · ", dim),
                Span::styled(
                    format!(
                        "{} · {} · {} events",
                        report.data_coverage.overall,
                        report.data_coverage.source,
                        report.data_coverage.events,
                    ),
                    normal,
                ),
            ]),
            Line::from(vec![
                Span::styled("  Scope · ", dim),
                Span::styled(
                    format!(
                        "{} / {} · {} · {}",
                        report.topic, report.facet, report.horizon, report.depth
                    ),
                    dim,
                ),
            ]),
        ];

        if !report.summary.trim().is_empty() {
            lines.push(Line::default());
            lines.push(Line::from(Span::styled("Summary", heading)));
            lines.push(Line::from(Span::styled(
                format!("  {}", report.summary),
                normal,
            )));
        }

        for coverage_warning in &report.data_coverage.warnings {
            lines.push(Line::from(vec![
                Span::styled("  Coverage warning · ", warn),
                Span::styled(coverage_warning.clone(), warn),
            ]));
        }

        if !report.observations.is_empty() {
            lines.push(Line::default());
            lines.push(Line::from(Span::styled("Observed findings", heading)));
            for observation in &report.observations {
                let style = match observation.severity.as_str() {
                    "critical" | "error" | "failed" => error,
                    "warning" | "warn" => warn,
                    _ => normal,
                };
                lines.push(Line::from(vec![
                    Span::styled(format!("  [{}] ", observation.severity), style),
                    Span::styled(observation.summary.clone(), style),
                ]));
                lines.push(Line::from(vec![
                    Span::styled("    observation · ", dim),
                    Span::styled(observation.ref_id.clone(), dim),
                ]));
                if !observation.evidence_refs.is_empty() {
                    lines.push(Line::from(vec![
                        Span::styled("    evidence refs · ", dim),
                        Span::styled(compact_refs(&observation.evidence_refs), dim),
                    ]));
                }
            }
        }

        if !report.failure_clusters.is_empty() {
            lines.push(Line::default());
            lines.push(Line::from(Span::styled("Failure clusters", heading)));
            for cluster in &report.failure_clusters {
                lines.push(Line::from(Span::styled(
                    format!("  {} · {}", cluster.label, cluster.summary),
                    warn,
                )));
                lines.push(Line::from(vec![
                    Span::styled("    cluster · ", dim),
                    Span::styled(cluster.cluster_ref.clone(), dim),
                ]));
            }
        }

        if !report.evidence.is_empty() {
            lines.push(Line::default());
            lines.push(Line::from(Span::styled("Evidence", heading)));
            for evidence in &report.evidence {
                lines.push(Line::from(vec![
                    Span::styled(format!("  {} · ", evidence.evidence_class), dim),
                    Span::styled(evidence.summary.clone(), normal),
                ]));
                lines.push(Line::from(vec![
                    Span::styled("    source · ", dim),
                    Span::styled(evidence.source.clone(), dim),
                ]));
                lines.push(Line::from(vec![
                    Span::styled("    ref · ", dim),
                    Span::styled(evidence.ref_id.clone(), dim),
                ]));
            }
        }

        if !report.action_hints.is_empty() {
            lines.push(Line::default());
            lines.push(Line::from(Span::styled("Advisory next steps", heading)));
            for hint in &report.action_hints {
                lines.push(Line::from(vec![
                    Span::styled(format!("  {} · ", hint.target_type), advisory),
                    Span::styled(hint.summary.clone(), advisory),
                ]));
                if !hint.observation_refs.is_empty() {
                    lines.push(Line::from(vec![
                        Span::styled("    supported by · ", dim),
                        Span::styled(compact_refs(&hint.observation_refs), dim),
                    ]));
                }
            }
        }

        if report.budget_result.truncated {
            let omitted = &report.budget_result.omitted;
            lines.push(Line::default());
            lines.push(Line::from(Span::styled(
                format!(
                    "Evidence bounded · omitted {} observations, {} previews, {} hints",
                    omitted.observations, omitted.evidence_previews, omitted.action_hints
                ),
                warn,
            )));
            if let Some(cursor) = report.budget_result.next_cursor.as_deref() {
                lines.push(Line::from(Span::styled(
                    format!("  Continuation cursor · {cursor}"),
                    dim,
                )));
            }
        }

        if report.observations.is_empty()
            && report.evidence.is_empty()
            && report.action_hints.is_empty()
            && report.failure_clusters.is_empty()
        {
            lines.push(Line::default());
            lines.push(Line::from(Span::styled(
                "No observation records were returned for this scope.",
                dim,
            )));
        }

        Self::new(title.to_string(), lines)
    }

    fn wrapped_lines(&self, width: u16) -> Ref<'_, [Line<'static>]> {
        let width = width.max(1);
        if self.layout.borrow().width != width {
            let mut next = Reflow {
                width,
                ..Reflow::default()
            };
            for line in &self.lines {
                next.starts.push(next.rows.len());
                if self.data_rows {
                    let (parts, clipped) = crate::tui::wrapping::wrap_data_line(
                        &line.to_string(),
                        usize::from(width),
                        32_000usize.saturating_sub(next.rows.len()),
                    );
                    let style = line.spans.first().map_or(line.style, |span| span.style);
                    next.rows
                        .extend(parts.into_iter().map(|part| Line::styled(part, style)));
                    if clipped {
                        next.rows.push(Line::from(
                            "… Preview clipped. Narrow the path or widen the terminal.",
                        ));
                        break;
                    }
                } else {
                    let cols = usize::from(width);
                    let mut opts = crate::tui::wrapping::RtOptions::new(cols);
                    // Key/value and command/description rows have a padded
                    // first span. Drop excess padding before breaking a
                    // model id, path or CJK word in a narrow terminal.
                    let compact;
                    let line = if let [key, value] = &line.spans[..]
                        && key.content.starts_with("  ")
                        && key.content.ends_with(' ')
                        && line.width() > cols
                        && cols >= 12
                    {
                        let label = format!("{}  ", key.content.trim_end());
                        if label.width() + value.width() > cols {
                            next.rows.extend(crate::tui::wrapping::word_wrap_lines(
                                [Line::styled(key.content.trim_end().to_owned(), key.style)],
                                cols,
                            ));
                            let indent = Line::raw("    ");
                            opts = opts
                                .initial_indent(indent.clone())
                                .subsequent_indent(indent);
                            compact = Line::from(value.clone());
                        } else {
                            compact =
                                Line::from(vec![Span::styled(label, key.style), value.clone()]);
                        }
                        &compact
                    } else {
                        line
                    };
                    next.rows
                        .extend(crate::tui::wrapping::word_wrap_lines([line], opts));
                }
            }
            let mut old = self.layout.borrow_mut();
            let top = self.scroll.get();
            if top > 0 {
                // Keep the same source record in view. An explicit jump to
                // the bottom follows the end even if the new width wraps it.
                let source = old
                    .starts
                    .partition_point(|&start| start <= top)
                    .saturating_sub(1);
                let anchor = if top.saturating_add(self.visible_rows.get()) >= old.rows.len() {
                    usize::MAX
                } else {
                    next.starts.get(source).copied().unwrap_or(usize::MAX)
                };
                self.scroll.set(anchor);
            }
            *old = next;
        }
        Ref::map(self.layout.borrow(), |layout| layout.rows.as_slice())
    }
}

fn compact_refs(refs: &[String]) -> String {
    let mut values: Vec<&str> = refs.iter().take(2).map(String::as_str).collect();
    if refs.len() > values.len() {
        values.push("…");
    }
    values.join(" · ")
}

impl BottomPaneView for InfoView {
    fn references_memory(&self, id: &str) -> bool {
        self.memory_id.as_deref() == Some(id)
    }

    fn command_path(&self) -> Option<&str> {
        self.command.as_deref()
    }

    fn render(&self, mut area: Rect, buf: &mut Buffer) {
        if area.is_empty() {
            return;
        }
        let theme = theme::current();
        let dim = Style::default().fg(theme.dim);
        let lines = self.wrapped_lines(area.width);
        let header = area.height > 1;
        let mut capacity = usize::from(area.height - u16::from(header));
        if !self.primary_workspace {
            capacity = capacity.min(MAX_VISIBLE);
        }
        let last = lines.len().saturating_sub(capacity);
        let scroll = self.scroll.get().min(last);
        self.scroll.set(scroll);
        self.visible_rows.set(capacity);
        let end = (scroll + capacity).min(lines.len());

        if header {
            let width = usize::from(area.width);
            let position = if last == 0 {
                String::new()
            } else if width >= 32 {
                format!("  {}–{end} of {}", scroll + 1, lines.len())
            } else {
                format!(" {end}/{}", lines.len())
            };
            let title = crate::tui::history_cell::truncate_by_width(
                &self.title,
                width.saturating_sub(2 + position.width()),
            );
            let gap = width.saturating_sub(2 + title.width() + position.width());
            Line::from(vec![
                Span::styled(format!("  {title}"), Style::default().fg(theme.fg).bold()),
                Span::styled(format!("{}{position}", " ".repeat(gap)), dim),
            ])
            .render(Rect::new(area.x, area.y, area.width, 1), buf);
            area.y += 1;
            area.height -= 1;
        }
        if lines.is_empty() {
            Line::styled("  No results", dim).render(area, buf);
            return;
        }
        for (offset, line) in lines[scroll..end].iter().enumerate() {
            line.render(
                Rect::new(area.x, area.y + offset as u16, area.width, 1),
                buf,
            );
        }
    }

    fn desired_height(&self, width: u16) -> u16 {
        let rows = self.wrapped_lines(width).len().clamp(1, MAX_VISIBLE);
        1 + rows as u16
    }

    fn hint_keys(&self) -> Option<String> {
        let back = if self.reopen.is_some() {
            "Esc back"
        } else {
            "Esc close"
        };
        if self.can_prepare_delete() {
            return Some(format!("{back} · Del prepare deletion · ↑↓ scroll"));
        }
        let rows = self.layout.borrow().rows.len().max(self.lines.len());
        if rows > 1 {
            Some(format!("{back} · ↑↓ scroll · PgUp/PgDn page"))
        } else {
            Some(back.into())
        }
    }

    fn reserve_status_footer(&self) -> bool {
        true
    }

    fn handle_key(&mut self, key: KeyEvent) {
        let page = self.visible_rows.get().max(1);
        let width = self.layout.get_mut().width;
        let last = self
            .wrapped_lines(if width == 0 { 80 } else { width })
            .len()
            .saturating_sub(page);
        let scroll = self.scroll.get().min(last);
        let next = match key.code {
            KeyCode::Up | KeyCode::Char('k') => scroll.saturating_sub(1),
            KeyCode::Down | KeyCode::Char('j') => (scroll + 1).min(last),
            KeyCode::PageUp => scroll.saturating_sub(page),
            KeyCode::PageDown => (scroll + page).min(last),
            KeyCode::Home => 0,
            KeyCode::End => last,
            KeyCode::Delete if key.modifiers.is_empty() => {
                if self.can_prepare_delete() {
                    self.prepare_delete = true;
                    self.reopen = None;
                    self.completed = true;
                }
                return;
            }
            KeyCode::Enter | KeyCode::Esc => {
                self.completed = true;
                return;
            }
            _ => return,
        };
        self.scroll.set(next);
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

    fn is_complete(&self) -> bool {
        self.completed
    }

    fn completion(&self) -> Option<ViewCompletion> {
        if self.completed {
            Some(ViewCompletion {
                result: self
                    .memory_id
                    .as_ref()
                    .filter(|_| self.prepare_delete)
                    .map(|id| {
                        super::view::ViewResult::InsertCommand(format!(
                            "/memory forget {}",
                            shell_words::quote(id)
                        ))
                    }),
                reopen: self.reopen.clone(),
            })
        } else {
            None
        }
    }

    fn owns_primary_canvas(&self) -> bool {
        self.primary_workspace
    }
}

#[cfg(test)]
mod tests {
    use super::InfoView;
    use crate::tui::{
        bottom_pane::view::BottomPaneView,
        inspection::{InspectorFact, InspectorFactStatus, InspectorSection, WorkbenchInspection},
        theme,
    };
    use crossterm::event::{KeyCode, KeyEvent};

    #[test]
    fn cost_scenario_qualification_survives_narrow_render() {
        let state = crate::cli::session::session_state::SessionState::default();
        let rows = crate::cli::session::session_stats_scan::current_rate_cost_rows(&state);
        let view = InfoView::from_key_value("Current-rate Cost Scenario", rows);
        for width in [40, 60] {
            let area = ratatui::layout::Rect::new(0, 0, width, 20);
            let mut buffer = ratatui::buffer::Buffer::empty(area);
            view.render(area, &mut buffer);
            let rendered = (0..area.height)
                .map(|y| {
                    (0..area.width)
                        .map(|x| buffer[(x, y)].symbol())
                        .collect::<String>()
                })
                .collect::<Vec<_>>()
                .join("\n");
            for expected in [
                "observed counters",
                "not a session bill",
                "coverage",
                "attribution",
            ] {
                assert!(rendered.contains(expected), "width={width}: {rendered}");
            }
            assert_eq!(rendered.matches("unknown").count(), 2);
        }
    }

    #[test]
    fn narrow_key_values_drop_padding_before_wrapping_the_value() {
        let view = InfoView::from_key_value(
            "Session",
            vec![
                ("Model", "gpt-6-luna(thinking:max)".into()),
                ("Terminal width", "42".into()),
                (
                    "Workspace",
                    "中文目录在很窄的窗口里也应该保留一段完整的说明".into(),
                ),
            ],
        );
        let rows: Vec<String> = view
            .wrapped_lines(40)
            .iter()
            .map(ToString::to_string)
            .collect();
        assert!(rows[0].contains("gpt-6-luna(thinking:max)"), "{rows:?}");
        assert!(rows.last().unwrap().starts_with("    "), "{rows:?}");
    }

    #[test]
    fn plain_info_content_uses_primary_reading_contrast() {
        let view = InfoView::from_plain("Info", vec!["actual content".into()]);

        assert_eq!(view.lines[0].spans[0].style.fg, Some(theme::current().fg));
    }

    #[test]
    fn long_mixed_content_wraps_by_display_cells_and_scrolls_by_rows() {
        let mut view = InfoView::from_plain(
            "Info",
            vec!["路径 src/输入.rs：这是一个很长的说明，继续读取结果。".into()],
        );
        let wrapped = view.wrapped_lines(12);
        assert!(wrapped.len() > 2, "content should wrap: {wrapped:?}");
        assert!(wrapped.iter().all(|line| line.width() <= 12));
        drop(wrapped);

        let area = ratatui::layout::Rect::new(0, 0, 12, 3);
        let mut buffer = ratatui::buffer::Buffer::empty(area);
        view.render(area, &mut buffer);
        view.handle_key(KeyEvent::new(
            KeyCode::Down,
            crossterm::event::KeyModifiers::NONE,
        ));
        assert_eq!(view.scroll.get(), 1, "Down should advance one visible row");
        assert_eq!(
            usize::from(view.desired_height(12)),
            view.wrapped_lines(12).len() + 1
        );
    }

    #[test]
    fn evidence_reports_can_explicitly_own_the_primary_workspace() {
        let view = InfoView::from_plain("Evidence", vec!["fact".into()]).with_primary_workspace();

        assert!(view.owns_primary_canvas());
    }

    #[test]
    fn inspection_view_keeps_missing_and_degraded_evidence_distinct() {
        let view = InfoView::from_inspection(
            "Inspector",
            WorkbenchInspection {
                sections: vec![InspectorSection {
                    key: "state",
                    title: "State".into(),
                    source: "test evidence".into(),
                    facts: vec![
                        InspectorFact {
                            label: "Trace".into(),
                            value: "not recorded".into(),
                            status: InspectorFactStatus::NotRecorded,
                        },
                        InspectorFact {
                            label: "Persistence".into(),
                            value: "write failed".into(),
                            status: InspectorFactStatus::Degraded,
                        },
                    ],
                }],
            },
        );

        assert_eq!(view.lines[2].spans[2].style.fg, Some(theme::current().dim));
        assert_eq!(
            view.lines[3].spans[2].style.fg,
            Some(theme::current().error)
        );
    }

    #[test]
    fn reflection_view_keeps_findings_and_advisories_semantically_distinct() {
        let report = serde_json::from_value(serde_json::json!({
            "schema_version": 1,
            "tool": "reflect",
            "session_id": "session-test",
            "analysis_view": "overview",
            "topic": "execution",
            "facet": "errors",
            "depth": "diagnostic",
            "horizon": "session",
            "source_policy": "auto",
            "include_context": false,
            "model_requests": astra_services::reflect::ModelRequestCapture::default(),
            "data_coverage": {
                "overall": "fresh",
                "source": "session_journal",
                "events": 1
            },
            "observations": [{
                "ref_id": "urn:astra:observation:local:reflect:session:0",
                "topic": "execution",
                "facet": "errors",
                "kind": "tool_error",
                "severity": "warning",
                "summary": "The command failed",
                "confidence": {"evidence": 0.9},
                "evidence_refs": ["urn:astra:artifact:local:reflect:session:0"]
            }],
            "evidence": [{
                "ref_id": "urn:astra:artifact:local:reflect:session:0",
                "evidence_class": "observed_evidence",
                "source": "session_journal",
                "summary": "permission denied",
                "confidence": {"evidence": 0.9}
            }],
            "action_hints": [{
                "target_type": "user_guidance",
                "summary": "Narrow the scope",
                "confidence": {"evidence": 0.9},
                "observation_refs": ["urn:astra:observation:local:reflect:session:0"]
            }]
        }))
        .expect("valid current reflection payload");

        let view = InfoView::from_reflection("Reflection", "local artifacts", report);

        let rendered: Vec<String> = view
            .lines
            .iter()
            .map(|line| {
                line.spans
                    .iter()
                    .map(|span| span.content.as_ref())
                    .collect()
            })
            .collect();
        let finding = rendered
            .iter()
            .position(|line| line.contains("The command failed"))
            .unwrap();
        let advisory = rendered
            .iter()
            .position(|line| line.contains("Narrow the scope"))
            .unwrap();
        assert_eq!(
            view.lines[finding].spans[0].style.fg,
            Some(theme::current().warn)
        );
        assert_eq!(
            view.lines[advisory].spans[0].style.fg,
            Some(theme::current().accent)
        );
        assert!(rendered.iter().any(|line| {
            line.contains("evidence refs · urn:astra:artifact:local:reflect:session:0")
        }));
        assert!(
            rendered
                .iter()
                .any(|line| line.contains("source · session_journal"))
        );
        assert!(rendered.iter().any(|line| {
            line.contains("supported by · urn:astra:observation:local:reflect:session:0")
        }));
    }
    #[test]
    fn reports_show_content_in_one_row_and_follow_the_end_on_reflow() {
        use ratatui::{buffer::Buffer, layout::Rect};
        let mut view = InfoView::from_plain(
            "Report",
            vec!["start".into(), "很长的状态值".repeat(8), "last".into()],
        );
        let render = |view: &InfoView, width, height| {
            let area = Rect::new(0, 0, width, height);
            let mut buf = Buffer::empty(area);
            view.render(area, &mut buf);
            crate::tui::testing::render::buffer_to_string(&buf)
        };
        assert!(render(&view, 40, 1).contains("start"));
        view.handle_key(crate::tui::testing::keys::key(KeyCode::End));
        assert!(render(&view, 12, 3).contains("last"));
        assert!(render(&view, 60, 3).contains("last"));
        view.handle_key(crate::tui::testing::keys::key(KeyCode::Home));
        assert!(render(&view, 20, 2).contains("start"));
        assert!(view.reserve_status_footer());
        assert!(view.hint_keys().unwrap().contains("Esc close"));
    }

    #[test]
    fn wide_keys_have_a_separator_and_empty_reports_have_an_explanation() {
        use ratatui::{buffer::Buffer, layout::Rect};
        let view =
            InfoView::from_key_value("Report", vec![("非常长的中文配置名称", "value".into())]);
        assert!(view.lines[0].to_string().contains(": value"));
        let view = InfoView::from_plain("Empty", vec![]);
        let area = Rect::new(0, 0, 40, view.desired_height(40));
        let mut buffer = Buffer::empty(area);
        view.render(area, &mut buffer);
        let text = crate::tui::testing::render::buffer_to_string(&buffer);
        assert!(
            text.contains("Empty") && text.contains("No results"),
            "{text}"
        );
    }
}
