//! Two-pane session picker widget: list on the left, detail on the right.
//!
//! ```text
//! ┌ Recent sessions · 2 ───────────────────────── Filter · tui ─┐
//! │▌ refactor tui approval                                      │
//! │    1h ago · 12 turns · ~/astra · enhance_tui                │
//! │  initial setup                                              │
//! │    2h ago · 3 turns · ~/astra · main                        │
//! │                                                              │
//! │  refactor tui approval                                       │
//! │  Session · sess_abc123                                       │
//! │  Updated · 1h ago                                            │
//! │  Model · sonnet-4.6                                          │
//! └──────────────────────────────────────────────────────────────┘
//! ```
//!
//! Narrow terminals (< 70 cols) collapse to a single-column list.

use ratatui::buffer::Buffer;
use ratatui::layout::{Constraint, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Paragraph, Widget, Wrap};

use super::SessionDiscovery;

const MIN_SPLIT_WIDTH: u16 = 70;
pub(crate) const MAX_VISIBLE_ROWS: u16 = 12;

/// Desired total height: 2 rows per entry (header + summary), plus
/// border and filter hint. Bounded by MAX_VISIBLE_ROWS.
pub(crate) fn desired_height(disco: &SessionDiscovery) -> u16 {
    if disco.is_empty() {
        return 3; // border + empty state
    }
    let rows = (disco.len() as u16 * 2).min(MAX_VISIBLE_ROWS);
    rows + 2
}

pub(crate) fn render(disco: &SessionDiscovery, area: Rect, buf: &mut Buffer) {
    if area.width == 0 || area.height == 0 {
        return;
    }

    // At one or two rows the current choice matters more than a border.
    if area.height < 3 {
        if disco.is_empty() {
            Paragraph::new("No matches · Ctrl+U clear").render(area, buf);
        } else {
            render_list(disco, area, buf, false);
        }
        return;
    }
    let title = title_line(disco);
    let outer = Block::default()
        .borders(Borders::ALL)
        .title(title)
        .border_style(Style::default().fg(Color::DarkGray));
    let inner = outer.inner(area);
    outer.render(area, buf);
    render_content(disco, inner, buf);
}

pub(crate) fn render_content(disco: &SessionDiscovery, inner: Rect, buf: &mut Buffer) {
    if inner.is_empty() {
        return;
    }
    if disco.is_empty() {
        let msg = if disco.filter().is_empty() {
            "  no previous sessions yet — run one to resume it later"
        } else {
            "  no sessions match the filter"
        };
        Paragraph::new(Line::from(Span::styled(
            msg,
            Style::default().add_modifier(Modifier::DIM),
        )))
        .render(inner, buf);
        return;
    }

    if inner.width < MIN_SPLIT_WIDTH {
        render_list(disco, inner, buf, false);
        return;
    }

    let chunks =
        Layout::horizontal([Constraint::Percentage(60), Constraint::Percentage(40)]).split(inner);
    render_list(disco, chunks[0], buf, true);
    render_detail(disco, chunks[1], buf);
}

pub(crate) fn title_line(disco: &SessionDiscovery) -> Line<'static> {
    let total = format!(" Recent sessions · {} ", disco.len());
    let mut spans = vec![Span::styled(
        total,
        Style::default()
            .fg(crate::tui::theme::current().accent)
            .add_modifier(Modifier::BOLD),
    )];
    if !disco.filter().is_empty() {
        spans.push(Span::styled(
            format!("Filter · {} ", disco.filter()),
            Style::default().fg(Color::Yellow),
        ));
    }
    Line::from(spans)
}

fn render_list(disco: &SessionDiscovery, area: Rect, buf: &mut Buffer, two_pane: bool) {
    let dim = Style::default().fg(Color::DarkGray);
    let matches = disco.matches();
    let selected = disco.selected().unwrap_or(0);

    // Window around selection so it stays visible.
    let rows_per_entry = if area.height < 4 { 1 } else { 2 };
    let max_rows = area.height as usize;
    let entries_visible = (max_rows / rows_per_entry).max(1);
    let (start, end) = window_around(selected, matches.len(), entries_visible);

    let theme = crate::tui::theme::current();
    let mut lines: Vec<Line<'static>> = Vec::with_capacity((end - start) * 2);
    for (idx, entry) in matches[start..end].iter().enumerate() {
        let absolute = start + idx;
        let is_selected = absolute == selected;

        let gutter = if is_selected {
            Span::styled("▌ ", Style::default().fg(theme.gutter))
        } else {
            Span::raw("  ")
        };

        let primary_style = if is_selected {
            Style::default()
                .fg(theme.accent)
                .add_modifier(Modifier::BOLD)
        } else {
            Style::default()
        };
        let summary_style = if is_selected {
            Style::default().add_modifier(Modifier::BOLD)
        } else {
            Style::default()
        };

        let age = short_age(&entry.updated_at);
        let turns = format!("{} turns", entry.turn_count);
        let cwd = shorten_path(&entry.cwd, 30);
        let summary = entry
            .name
            .as_deref()
            .or(entry.summary.as_deref())
            .unwrap_or("(no summary)")
            .to_string();

        let mut header_spans: Vec<Span<'static>> = vec![gutter];
        if entry.persistence_warning.is_some() {
            header_spans.push(Span::styled(
                "Persistence degraded · ",
                Style::default().fg(Color::Yellow),
            ));
        }
        header_spans.push(Span::styled(summary, summary_style));
        let mut meta_spans: Vec<Span<'static>> = vec![Span::raw("    ")];
        meta_spans.push(Span::styled(
            format!("{age:>7}"),
            Style::default().fg(Color::Yellow),
        ));
        meta_spans.push(Span::styled(" · ", dim));
        meta_spans.push(Span::styled(turns, primary_style));
        meta_spans.push(Span::styled(" · ", dim));
        meta_spans.push(Span::styled(cwd, primary_style));
        if !two_pane && let Some(warning) = &entry.persistence_warning {
            meta_spans = vec![
                Span::raw("    "),
                Span::styled(warning.clone(), Style::default().fg(Color::Yellow)),
            ];
        }
        let mut header_line = Line::from(header_spans);
        let mut summary_line = Line::from(meta_spans);
        if is_selected {
            let bg = Style::default().bg(theme.selected_bg);
            header_line = header_line.style(bg);
            summary_line = summary_line.style(bg);
        }
        lines.push(header_line);
        if rows_per_entry == 2 {
            lines.push(summary_line);
        }
    }

    Paragraph::new(lines).render(area, buf);
}

fn render_detail(disco: &SessionDiscovery, area: Rect, buf: &mut Buffer) {
    let Some(entry) = disco.selected_entry() else {
        return;
    };

    let dim = Style::default().fg(Color::DarkGray);
    let accent = Style::default().fg(crate::tui::theme::current().accent);
    let bold = Style::default().add_modifier(Modifier::BOLD);

    let mut lines: Vec<Line<'static>> = Vec::new();
    lines.push(Line::from(Span::styled(entry.model.clone(), bold)));
    if let Some(b) = entry.git_branch.as_deref() {
        let head = entry
            .git_head
            .as_deref()
            .map(|h| format!(" @ {}", &h[..7.min(h.len())]))
            .unwrap_or_default();
        lines.push(Line::from(Span::styled(format!("{b}{head}"), dim)));
    }

    lines.push(Line::from(vec![
        Span::styled(capitalise_status(&entry.status), accent),
        Span::styled(" · ", dim),
        Span::styled(short_age(&entry.updated_at), dim),
    ]));
    lines.push(Line::from(Span::styled(shorten_path(&entry.cwd, 34), dim)));

    let stats = vec![
        Span::styled(format!("{} turns", entry.turn_count), dim),
        Span::styled(" · ", dim),
        Span::styled(
            format!("{} tokens", fmt_tokens(entry.tokens_in + entry.tokens_out)),
            dim,
        ),
    ];
    lines.push(Line::from(stats));
    let mut tail = vec![Span::styled(entry.id.clone(), dim)];
    if let Some(c) = entry.cost_usd {
        tail.push(Span::styled(" · ", dim));
        tail.push(Span::styled(format!("${c:.2} spent"), dim));
    }
    if entry.checkpoints > 0 {
        tail.push(Span::styled(" · ", dim));
        tail.push(Span::styled(format!("{} saved", entry.checkpoints), dim));
    }
    lines.push(Line::from(tail));

    if let Some(warning) = entry.persistence_warning.as_deref() {
        lines.push(Line::from(Span::styled(
            format!("Persistence degraded: {warning}"),
            Style::default().fg(Color::Yellow),
        )));
    }
    if let Some(sum) = entry.summary.as_deref() {
        lines.push(Line::default());
        lines.push(Line::from(Span::styled(sum.to_string(), dim)));
    }

    Paragraph::new(lines)
        .wrap(Wrap { trim: false })
        .render(area, buf);
}

fn capitalise_status(status: &str) -> String {
    let mut chars = status.chars();
    let Some(first) = chars.next() else {
        return String::new();
    };
    let mut out = String::new();
    out.push(first.to_ascii_uppercase());
    out.extend(chars);
    out
}

fn window_around(selected: usize, total: usize, visible: usize) -> (usize, usize) {
    if total <= visible {
        return (0, total);
    }
    let above = 1.min(selected);
    let start = selected.saturating_sub(above);
    let end = (start + visible).min(total);
    let start = end.saturating_sub(visible);
    (start, end)
}

fn shorten_path(p: &str, max: usize) -> String {
    if p.chars().count() <= max {
        return p.to_string();
    }
    let tail: String = p.chars().skip(p.chars().count() - (max - 1)).collect();
    format!("…{tail}")
}

fn fmt_tokens(n: u64) -> String {
    if n < 1000 {
        n.to_string()
    } else if n < 1_000_000 {
        format!("{:.1}k", n as f64 / 1000.0)
    } else {
        format!("{:.1}M", n as f64 / 1_000_000.0)
    }
}

/// Short relative age label. Production renders relative to wall-clock
/// now; tests use a fixed clock so snapshot output does not drift daily.
fn short_age(iso: &str) -> String {
    short_age_at(iso, age_clock_now())
}

fn age_clock_now() -> chrono::DateTime<chrono::Utc> {
    #[cfg(test)]
    {
        chrono::DateTime::parse_from_rfc3339("2026-05-08T12:00:00Z")
            .expect("valid fixed session-picker test clock")
            .with_timezone(&chrono::Utc)
    }
    #[cfg(not(test))]
    {
        chrono::Utc::now()
    }
}

fn short_age_at(iso: &str, now: chrono::DateTime<chrono::Utc>) -> String {
    let Ok(dt) = chrono::DateTime::parse_from_rfc3339(iso) else {
        return iso.chars().take(10).collect();
    };
    let secs = now
        .signed_duration_since(dt.with_timezone(&chrono::Utc))
        .num_seconds()
        .max(0);
    if secs < 60 {
        "just now".to_string()
    } else if secs < 3600 {
        format!("{}m ago", secs / 60)
    } else if secs < 86_400 {
        format!("{}h ago", secs / 3600)
    } else {
        format!("{}d ago", secs / 86_400)
    }
}

#[cfg(test)]
mod tests {
    use super::super::discovery::{SessionDiscovery, SessionEntry, StaticSessionSource};
    use super::*;
    use crate::tui::testing::render::{buffer_to_string, draw_widget};

    #[allow(clippy::too_many_arguments)]
    fn mk(
        id: &str,
        cwd: &str,
        branch: &str,
        turns: u32,
        tin: u64,
        tout: u64,
        cost: Option<f64>,
        sum: &str,
        iso: &str,
    ) -> SessionEntry {
        SessionEntry {
            id: id.into(),
            cwd: cwd.into(),
            git_branch: Some(branch.into()),
            git_head: Some("616d4cf81".into()),
            turn_count: turns,
            tokens_in: tin,
            tokens_out: tout,
            cost_usd: cost,
            name: None,
            summary: Some(sum.into()),
            persistence_warning: None,
            status: "completed".into(),
            model: "sonnet-4.6".into(),
            updated_at: iso.into(),
            checkpoints: 2,
        }
    }

    fn fixture() -> SessionDiscovery {
        // Use ISO timestamps far in the past so `short_age` yields
        // stable "days ago" values independent of when the test runs.
        let src = StaticSessionSource::new(vec![
            mk(
                "sess_abc123",
                "~/astra",
                "enhance_tui",
                12,
                8100,
                3400,
                Some(0.42),
                "refactor tui approval",
                "2024-01-15T10:00:00Z",
            ),
            mk(
                "sess_def456",
                "~/astra",
                "main",
                3,
                1200,
                600,
                Some(0.05),
                "initial setup",
                "2024-01-15T08:00:00Z",
            ),
            mk(
                "sess_xyz789",
                "~/other",
                "feat/login",
                20,
                42000,
                18000,
                Some(3.10),
                "add auth flow with OAuth",
                "2024-01-14T12:00:00Z",
            ),
        ]);
        SessionDiscovery::new(src, 10)
    }

    struct PickerWidget<'a>(&'a SessionDiscovery);
    impl Widget for PickerWidget<'_> {
        fn render(self, area: Rect, buf: &mut Buffer) {
            render(self.0, area, buf);
        }
    }

    fn render_picker(d: &SessionDiscovery, w: u16, h: u16) -> String {
        let buf = draw_widget(PickerWidget(d), w, h);
        buffer_to_string(&buf)
    }

    #[test]
    fn named_session_shows_persistence_warning_even_without_details_pane() {
        let mut entry = mk(
            "s",
            "~/astra",
            "main",
            1,
            0,
            0,
            None,
            "task summary",
            "2024-01-15T10:00:00Z",
        );
        entry.name = Some("Named task".into());
        entry.persistence_warning = Some("failed to append turn event".into());
        let picker = SessionDiscovery::new(StaticSessionSource::new(vec![entry]), 10);
        let narrow = render_picker(&picker, 60, 10);
        assert!(
            narrow.contains("Persistence degraded")
                && narrow.contains("Named task")
                && narrow.contains("failed to append turn event"),
            "{narrow}"
        );
        let wide = render_picker(&picker, 160, 14);
        assert!(
            wide.contains("failed to append turn event") && wide.contains("task summary"),
            "{wide}"
        );
    }

    #[test]
    fn long_names_keep_the_selected_session_visible() {
        let mut entries: Vec<_> = fixture().matches().into_iter().cloned().collect();
        entries[0].name = Some("名前 long session ".repeat(15));
        let mut picker = SessionDiscovery::new(StaticSessionSource::new(entries), 10);
        picker.move_down();
        picker.move_down();
        let selected = picker.selected_entry().unwrap().summary.as_deref().unwrap();
        let screen = render_picker(&picker, 80, 8);
        assert!(
            screen
                .lines()
                .any(|line| line.contains('▌') && line.contains(selected)),
            "{screen}"
        );
    }

    #[test]
    fn snapshot_three_sessions_default_selection() {
        let d = fixture();
        crate::tui::testing::assert_tui_snapshot!(
            "session_picker_default_100x10",
            render_picker(&d, 100, 10)
        );
    }

    #[test]
    fn snapshot_filtered_to_single_match() {
        let mut d = fixture();
        d.set_filter("auth");
        crate::tui::testing::assert_tui_snapshot!(
            "session_picker_filter_auth_100x10",
            render_picker(&d, 100, 10)
        );
    }

    #[test]
    fn snapshot_narrow_collapses_to_single_pane() {
        let d = fixture();
        crate::tui::testing::assert_tui_snapshot!(
            "session_picker_narrow_60x10",
            render_picker(&d, 60, 10)
        );
    }

    #[test]
    fn snapshot_empty_state_no_filter() {
        let src = StaticSessionSource::new(vec![]);
        let d = SessionDiscovery::new(src, 10);
        crate::tui::testing::assert_tui_snapshot!(
            "session_picker_empty_80x4",
            render_picker(&d, 80, 4)
        );
    }

    #[test]
    fn snapshot_empty_after_filter() {
        let mut d = fixture();
        d.set_filter("zzz_nope");
        crate::tui::testing::assert_tui_snapshot!(
            "session_picker_empty_filtered_80x4",
            render_picker(&d, 80, 4)
        );
    }

    #[test]
    fn snapshot_selection_moved_down() {
        let mut d = fixture();
        d.move_down();
        crate::tui::testing::assert_tui_snapshot!(
            "session_picker_second_selected_100x10",
            render_picker(&d, 100, 10)
        );
    }

    // ─── Pure unit tests ──────────────────────────────────────────

    #[test]
    fn shorten_path_preserves_short() {
        assert_eq!(shorten_path("~/astra", 30), "~/astra");
    }

    #[test]
    fn shorten_path_tail_ellipsizes() {
        let s = shorten_path("/workspace/astra/very/deep/path/inside", 20);
        assert!(s.starts_with('…'));
        assert!(s.chars().count() <= 20);
    }

    #[test]
    fn fmt_tokens_compact() {
        assert_eq!(fmt_tokens(42), "42");
        assert_eq!(fmt_tokens(1200), "1.2k");
        assert_eq!(fmt_tokens(2_500_000), "2.5M");
    }

    #[test]
    fn desired_height_scales_with_entries() {
        let d = fixture();
        // 3 entries × 2 rows = 6, plus border (2) = 8.
        assert_eq!(desired_height(&d), 8);
    }

    #[test]
    fn desired_height_empty_uses_minimum() {
        let src = StaticSessionSource::new(vec![]);
        let d = SessionDiscovery::new(src, 10);
        assert_eq!(desired_height(&d), 3);
    }
}
