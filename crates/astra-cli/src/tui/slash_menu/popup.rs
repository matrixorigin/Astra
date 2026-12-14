//! Inline command discovery under the composer.

use ratatui::buffer::Buffer;
use ratatui::layout::Rect;
use ratatui::style::{Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::Widget;
use unicode_width::UnicodeWidthStr;

use super::{SlashItem, SlashMenu};
use crate::tui::history_cell::truncate_by_width;

const MAX_VISIBLE_ROWS: u16 = 9;

pub(crate) fn desired_composer_height(menu: &SlashMenu) -> u16 {
    if menu.is_empty() {
        1
    } else {
        menu.len().min(usize::from(MAX_VISIBLE_ROWS)) as u16 + 1
    }
}

pub(crate) fn render_composer(menu: &SlashMenu, draft: &str, area: Rect, buf: &mut Buffer) {
    if area.is_empty() {
        return;
    }
    let theme = crate::tui::theme::current();
    let dim = Style::default().fg(theme.dim);
    let width = usize::from(area.width);
    if menu.is_empty() {
        let message = match (width, menu.is_subcommand_mode()) {
            (0..22, _) => "  No matches",
            (_, true) => "  No matching actions",
            (_, false) => "  No matching commands",
        };
        let mut line = Line::styled(message, dim);
        let gap = crate::tui::glyphs::current().status_separator;
        if line.width() + gap.width() + "Esc close".width() <= width {
            line.push_span(Span::styled(gap, dim));
            line.push_span(Span::styled("Esc", Style::default().fg(theme.accent_dim())));
            line.push_span(Span::styled(" close", dim));
        }
        buf.set_line(area.x, area.y, &line, area.width);
        return;
    }

    let selected = menu.selected().unwrap_or(0);
    let enter = menu.enter_item(draft);
    let detail = area.height > 1 && width >= 16;
    let slots = (area.height - u16::from(detail)).min(MAX_VISIBLE_ROWS);
    let (start, end) = window_around(selected, menu.len(), usize::from(slots));
    // Keep columns steady when scrolling. Long dynamic paths can use the
    // entire row instead of forcing every other description off screen.
    let name_limit = if width >= 30 {
        (width - 4) / 2
    } else {
        width.saturating_sub(2)
    };
    let name_width = (0..menu.len())
        .filter_map(|index| menu.item(index))
        .map(|item| item.display_name().width())
        .filter(|&len| len <= name_limit)
        .max()
        .unwrap_or_default();
    let desc_width = width.saturating_sub(name_width + 4);
    let highlights = menu.match_indices();
    for absolute in start..end {
        let Some(item) = menu.item(absolute) else {
            continue;
        };
        let index = absolute - start;
        let focused = selected == absolute && (!menu.is_subcommand_mode() || enter.is_some());
        let marker = if focused {
            crate::tui::glyphs::current().prompt
        } else {
            "  "
        };
        let marker_style = Style::default().fg(theme.accent).bold();
        let mut spans = vec![Span::styled(marker, marker_style)];
        let show_description = item.display_name().width() <= name_width && desc_width >= 12;
        let name = truncate_by_width(item.display_name(), width.saturating_sub(2));
        spans.extend(render_name_spans(
            &name,
            highlights
                .get(absolute)
                .map_or(&[], |indices| indices.as_slice()),
            name_width,
            focused,
            theme,
        ));
        if show_description {
            let style = if focused {
                Style::default().fg(theme.selected_fg)
            } else {
                dim
            };
            spans.push(Span::styled(
                format!("  {}", truncate_by_width(&item.description, desc_width)),
                style,
            ));
        }
        let line = Line::from(spans);
        let rect = Rect::new(area.x, area.y + index as u16, area.width, 1);
        if focused {
            Widget::render(
                crate::tui::render::line_utils::FullRowParagraph::new(vec![
                    line.style(Style::default().bg(theme.selected_bg)),
                ]),
                rect,
                buf,
            );
        } else {
            line.render(rect, buf);
        }
    }
    if detail && let Some(item) = menu.selected_item() {
        let row = area.y + (end - start) as u16;
        let mut available = width - 2;
        if end - start < menu.len() {
            let range = format!("{}-{}/{}", start + 1, end, menu.len());
            if range.width() + 16 <= available {
                available -= range.width() + 2;
                buf.set_string(area.right() - range.width() as u16, row, range, dim);
            }
        }
        // The popup stays attached to the editor. Echo the same command
        // label as an opened panel without taking another line from chat.
        let badge = if menu.is_subcommand_mode() {
            " Actions "
        } else {
            " Commands "
        };
        let full_hint = action_hint(item, draft, enter.is_some(), usize::MAX);
        let mut x = area.x + 2;
        if full_hint.width() + badge.width() + 2 <= available {
            buf.set_string(
                x,
                row,
                badge,
                Style::default().fg(theme.accent).bold().reversed(),
            );
            x += badge.width() as u16 + 2;
            available -= badge.width() + 2;
        }
        let hint = if full_hint.width() <= available {
            full_hint
        } else {
            action_hint(item, draft, enter.is_some(), available)
        };
        buf.set_line(x, row, &hint, available as u16);
    }
}

/// Show one primary action. An unselected child is only a Tab completion,
/// so Enter still belongs to the typed parent or the unmodified draft.
fn action_hint(item: &SlashItem, draft: &str, accepts_item: bool, width: usize) -> Line<'static> {
    let theme = crate::tui::theme::current();
    let key = Style::default().fg(theme.accent_dim());
    let dim = Style::default().fg(theme.dim);
    let glyphs = crate::tui::glyphs::current();
    let arrows = if glyphs.prompt.is_ascii() {
        "Up/Down"
    } else {
        "↑↓"
    };
    let (chord, verb, path, secondary) = if accepts_item {
        let usage = item
            .command()
            .map_or_else(|| item.name.to_string(), |(meta, sub)| meta.tui_usage(sub));
        let verb = if item.requires_argument() {
            "edit"
        } else {
            "run"
        };
        let secondary = if !item.subcommands.is_empty() || !item.extra_subcommands.is_empty() {
            Some(("Tab", "actions"))
        } else {
            None
        };
        ("Enter", verb, usage, secondary)
    } else if item
        .name
        .split_once(' ')
        .is_some_and(|(root, _)| root == draft.trim_end())
    {
        (
            "Enter",
            "run",
            draft.trim_end().to_owned(),
            Some((arrows, "select")),
        )
    } else {
        (
            "Tab",
            "insert",
            item.name.to_string(),
            Some((arrows, "select")),
        )
    };
    // Keep a complete path and its arguments ahead of optional labels.
    let mut spans = vec![Span::styled(chord, key)];
    let label = if chord.width() + verb.width() + path.width() + 2 <= width {
        format!(" {verb} {path}")
    } else {
        format!(
            " {}",
            truncate_by_width(&path, width.saturating_sub(chord.width() + 1))
        )
    };
    let used = chord.width() + label.width();
    spans.push(Span::styled(label, dim));
    if let Some((chord, label)) = secondary
        && used + glyphs.status_separator.width() + chord.width() + 1 + label.width() <= width
    {
        spans.push(Span::styled(glyphs.status_separator, dim));
        spans.push(Span::styled(chord, key));
        spans.push(Span::styled(format!(" {label}"), dim));
    }
    Line::from(spans)
}

/// Include examples in the help browser when there is room.
pub(crate) fn command_detail(
    meta: &crate::cli::command_registry::CommandMeta,
    sub: Option<&str>,
    width: usize,
) -> String {
    let usage = meta.tui_usage(sub);
    let name = meta.name.trim_start_matches('/');
    let example = meta.usage_examples.iter().find(|example| {
        example
            .strip_prefix(name)
            .and_then(|s| s.strip_prefix(' '))
            .is_some_and(|args| {
                sub.is_none_or(|path| {
                    args.strip_prefix(path)
                        .is_some_and(|rest| rest.starts_with(' '))
                })
            })
    });
    let extra = if let Some(example) = example {
        format!("e.g. /{example}")
    } else if sub.is_none() && !meta.visible_tui_subcommands().is_empty() {
        format!("Tab for {} actions", meta.visible_tui_subcommands().len())
    } else {
        meta.group.title().to_owned()
    };
    let gap = crate::tui::glyphs::current().status_separator;
    if usage.width() + gap.width() + extra.width() <= width {
        format!("{usage}{gap}{extra}")
    } else {
        usage
    }
}

/// Split `name` into styled spans so that character indices in
/// `match_indices` render with the accent colour + UNDERLINE, and the
/// whole string is padded to `col_width` characters.
fn render_name_spans(
    name: &str,
    match_indices: &[u32],
    col_width: usize,
    is_selected: bool,
    theme: &crate::tui::theme::Theme,
) -> Vec<Span<'static>> {
    let base_name = if is_selected {
        Style::default()
            .fg(theme.accent)
            .add_modifier(Modifier::BOLD)
    } else {
        Style::default().fg(theme.fg)
    };
    let matched = base_name
        .fg(theme.accent)
        .add_modifier(Modifier::UNDERLINED);

    let mut spans: Vec<Span<'static>> = Vec::new();
    if match_indices.is_empty() {
        spans.push(Span::styled(name.to_string(), base_name));
    } else {
        // Walk char-by-char, grouping runs of (matched?).
        let mut cur = String::new();
        let mut cur_hit = false;
        for (i, ch) in name.chars().enumerate() {
            let hit = match_indices.contains(&(i as u32));
            if hit != cur_hit && !cur.is_empty() {
                spans.push(Span::styled(
                    std::mem::take(&mut cur),
                    if cur_hit { matched } else { base_name },
                ));
            }
            cur.push(ch);
            cur_hit = hit;
        }
        if !cur.is_empty() {
            spans.push(Span::styled(cur, if cur_hit { matched } else { base_name }));
        }
    }

    // Trailing padding to align into `col_width`.
    let name_width = name.width();
    if col_width > name_width {
        spans.push(Span::raw(" ".repeat(col_width - name_width)));
    }

    spans
}

/// Compute the half-open range `[start, end)` so the selected row stays
/// visible with at most `max_rows` slots. Centres the selection when
/// possible so the user sees context above AND below.
fn window_around(selected: usize, total: usize, max_rows: usize) -> (usize, usize) {
    if max_rows == 0 || total == 0 {
        return (0, 0);
    }
    if total <= max_rows {
        return (0, total);
    }
    // Keep ~half above when possible.
    let above = (max_rows / 2).min(selected);
    let start = selected.saturating_sub(above);
    let end = (start + max_rows).min(total);
    let start = end.saturating_sub(max_rows);
    (start, end)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tui::testing::render::{buffer_to_string, draw_widget};

    fn menu_fixture() -> SlashMenu {
        SlashMenu::new(vec![
            SlashItem::simple("/help", "Show keyboard shortcuts"),
            SlashItem::simple("/history", "Open the session transcript"),
            SlashItem::simple("/model", "Choose a model and thinking depth"),
        ])
    }

    struct Picker<'a>(&'a SlashMenu, &'a str);

    impl Widget for Picker<'_> {
        fn render(self, area: Rect, buf: &mut Buffer) {
            render_composer(self.0, self.1, area, buf);
        }
    }

    #[test]
    fn command_and_action_labels_yield_to_the_actual_enter_target() {
        let mut menu = SlashMenu::new(vec![SlashItem {
            subcommands: &[("list", "Show sessions")],
            ..SlashItem::simple("/session", "This session")
        }]);
        menu.go_first();
        let root = buffer_to_string(&draw_widget(Picker(&menu, "/"), 80, 2));
        assert!(
            root.contains("Commands") && root.contains("Enter run /session"),
            "{root}"
        );
        menu.set_filter("/session ");
        let child = buffer_to_string(&draw_widget(Picker(&menu, "/session "), 80, 2));
        assert!(
            child.contains("Actions") && child.contains("Enter run /session"),
            "{child}"
        );
        let tiny = buffer_to_string(&draw_widget(Picker(&menu, "/session "), 22, 2));
        assert!(
            tiny.contains("Enter run /session") && !tiny.contains("Actions"),
            "{tiny}"
        );
    }

    #[test]
    fn one_row_shows_the_selected_action() {
        let mut menu = menu_fixture();
        menu.go_last();
        let output = buffer_to_string(&draw_widget(Picker(&menu, "/"), 24, 1));
        assert!(output.contains("/model"), "{output}");
    }

    #[test]
    fn fuzzy_match_shows_only_the_matching_command() {
        let mut menu = menu_fixture();
        menu.set_filter("/hstry");
        assert_eq!(desired_composer_height(&menu), 2);
        let output = buffer_to_string(&draw_widget(Picker(&menu, "/hstry"), 80, 1));
        assert!(output.contains("/history"), "{output}");
    }

    #[test]
    fn narrow_menu_keeps_long_dynamic_paths_and_short_row_descriptions() {
        let path = "inspect reports:measure_workspace_size";
        let mut menu = SlashMenu::new(vec![SlashItem {
            subcommands: &[("list", "Connected servers")],
            extra_subcommands: vec![(path.into(), "A long tool description".into())],
            ..SlashItem::simple("/mcp", "Tools")
        }]);
        menu.set_filter("/mcp ");
        let output = buffer_to_string(&draw_widget(Picker(&menu, "/mcp "), 42, 3));
        assert!(output.contains("list  Connected servers"), "{output}");
        assert!(output.contains(path), "{output}");
    }

    #[test]
    fn empty_child_list_offers_a_way_out_without_a_second_hint_row() {
        let mut menu = SlashMenu::new(vec![SlashItem {
            subcommands: &[("list", "Connected servers")],
            ..SlashItem::simple("/mcp", "Tools")
        }]);
        let draft = "/mcp zzz";
        menu.set_filter(draft);
        assert_eq!(desired_composer_height(&menu), 1);
        let output = buffer_to_string(&draw_widget(Picker(&menu, draft), 42, 1));
        assert!(output.contains("No matching actions"), "{output}");
        assert!(output.contains("Esc close"), "{output}");
    }
}
