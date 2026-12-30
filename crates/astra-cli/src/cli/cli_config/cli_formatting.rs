//! CLI output formatting utilities.
//!
//! Helper functions for formatting CLI output: truncation, path shortening,
//! byte sizes, durations, and diff previews/colorization.

use crossterm::style::{Color, Stylize, style};
use serde_json::Value;
use std::borrow::Cow;

use crate::diff_utils::parse_hunk_header;

pub use astra_text_utils::str_preview::{shorten_path, truncate_line};

pub(crate) const RTK_DESCRIPTION_PREFIX: &str = "[RTK] ";

pub(crate) fn friendly_tool_display_name(name: &str) -> String {
    match name {
        "bash" => "Bash".into(),
        "read" | "read_file" => "Read".into(),
        "write_file" => "Write file".into(),
        "str_replace" => "Replace text".into(),
        "grep" | "glob" => "Search".into(),
        "list_dir" => "List directory".into(),
        "memory" => "Memory".into(),
        "tool_search" => "Load tools".into(),
        _ => humanize_tool_name(name),
    }
}

pub(crate) fn humanize_tool_name(name: &str) -> String {
    let mut out = String::new();
    for (i, part) in name.split('_').filter(|part| !part.is_empty()).enumerate() {
        if i > 0 {
            out.push(' ');
        }
        let mut chars = part.chars();
        if let Some(first) = chars.next() {
            out.push(first.to_ascii_uppercase());
            out.extend(chars);
        }
    }
    if out.is_empty() {
        name.to_string()
    } else {
        out
    }
}

/// Unified diff for CLI summaries: `str_replace` / `multi_edit` sentinels, or `write_file` JSON field.
pub fn extract_cli_diff_block(output: &str) -> Option<Cow<'_, str>> {
    let start_marker = "<<<ASTRA_UNIFIED_DIFF>>>";
    let end_marker = "<<<END_ASTRA_UNIFIED_DIFF>>>";
    if let Some(start) = output.find(start_marker) {
        let after = &output[start + start_marker.len()..];
        let end = after.find(end_marker).unwrap_or(after.len());
        let block = after[..end].trim();
        if !block.is_empty() {
            return Some(Cow::Borrowed(block));
        }
    }
    let v = serde_json::from_str::<Value>(output.trim()).ok()?;
    let diff = v.get("_cli_unified_diff")?.as_str()?;
    if diff.is_empty() {
        return None;
    }
    Some(Cow::Owned(diff.to_string()))
}

const MAX_COLORIZED_DIFF_LINES: usize = 500;
const MAX_COLORIZED_DIFF_CHANGED_LINES: usize = 200;

/// Colorize a unified diff into a compact summary with green +lines and red -lines.
/// Shows context around changes for better understanding.
pub fn colorize_diff_summary(diff: &str) -> String {
    let owned_preview;
    let diff = if diff.lines().count() > MAX_COLORIZED_DIFF_LINES {
        owned_preview = compact_unified_diff_preview(diff, MAX_COLORIZED_DIFF_CHANGED_LINES);
        owned_preview.as_str()
    } else {
        diff
    };

    let mut parts = Vec::new();
    let mut old_line = 0u32;
    let mut new_line = 0u32;

    for (line, kind) in diff_lines(diff, DiffSource::Preview) {
        if line.starts_with("@@") {
            if let DiffLineKind::Hunk(old_start, new_start) = kind {
                old_line = old_start;
                new_line = new_start;
            }
            parts.push(format!("{}", line.cyan()));
            continue;
        }
        if kind == DiffLineKind::FileHeader {
            let rendered = line
                .strip_prefix("--- a/")
                .or_else(|| line.strip_prefix("+++ b/"))
                .map(|path| shorten_path(path, 60))
                .unwrap_or_else(|| line.to_string());
            parts.push(format!("{}", rendered.dim().bold()));
            continue;
        }
        if let Some(code) = line.strip_prefix('+') {
            new_line += 1;
            let prefix = format!("{:>4} + ", new_line);
            let body = format!("{prefix}{code}");
            parts.push(render_terminal_diff_change(
                body,
                Color::Rgb {
                    r: 132,
                    g: 231,
                    b: 189,
                },
                Color::Rgb {
                    r: 19,
                    g: 49,
                    b: 40,
                },
                Color::DarkGreen,
            ));
            continue;
        }
        if let Some(code) = line.strip_prefix('-') {
            old_line += 1;
            let prefix = format!("{:>4} - ", old_line);
            let body = format!("{prefix}{code}");
            parts.push(render_terminal_diff_change(
                body,
                Color::Rgb {
                    r: 255,
                    g: 163,
                    b: 166,
                },
                Color::Rgb {
                    r: 59,
                    g: 33,
                    b: 39,
                },
                Color::DarkRed,
            ));
            continue;
        }
        if line.starts_with(' ') {
            old_line += 1;
            new_line += 1;
            let prefix = format!("{:>4}   ", new_line);
            parts.push(format!("{}{}", prefix.dim(), line[1..].dim()));
            continue;
        }
        parts.push(format!("{}", line.dim()));
    }

    parts.join("\n")
}

/// Render a compact `git diff` statistic as one neutral change surface.
///
/// A stat mixes additions and deletions, so colouring the whole row green or
/// red lies about its meaning. The surface is deliberately slate; the `+` and
/// `-` remain readable data rather than terminal escape sequences smuggled
/// into a summary string.
pub fn colorize_git_diff_stat_summary(summary: &str) -> String {
    summary
        .lines()
        .enumerate()
        .map(|(index, line)| {
            if index == 0 && looks_like_git_diff_stat(line) {
                render_terminal_diff_stat_row(format!("    {}", line.trim()))
            } else {
                format!("    {}", line.dim())
            }
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn looks_like_git_diff_stat(line: &str) -> bool {
    let line = line.trim();
    line.starts_with('+') && line.contains(" -") && line.contains(" in ")
}

/// Render a changed row as one low-saturation semantic surface. The direct
/// streaming CLI cannot hand a typed [`ratatui::text::Line`] to the TUI, so it
/// must apply the same visual contract itself: on a truecolor terminal, paint
/// the entire physical row with the restrained edit surface; on weaker
/// terminals retain a readable foreground instead of falling back to a
/// fluorescent ANSI background.
fn render_terminal_diff_change(
    body: String,
    truecolor_fg: Color,
    truecolor_bg: Color,
    ansi_fg: Color,
) -> String {
    // EL executes while this row's style is active. Unlike width-sized space
    // padding, it works without a queryable TTY and never arms auto-wrap at
    // the terminal's final column.
    let row = format!("{body}\x1b[K");
    if terminal_supports_truecolor() {
        format!("{}", style(row).with(truecolor_fg).on(truecolor_bg))
    } else {
        format!("{}", style(row).with(ansi_fg))
    }
}

fn render_terminal_diff_stat_row(body: String) -> String {
    let row = format!("{body}\x1b[K");
    if terminal_supports_truecolor() {
        format!(
            "{}",
            style(row)
                .with(Color::Rgb {
                    r: 204,
                    g: 215,
                    b: 229,
                })
                .on(Color::Rgb {
                    r: 31,
                    g: 42,
                    b: 55,
                })
        )
    } else {
        format!("{}", style(row).with(Color::Cyan))
    }
}

fn terminal_supports_truecolor() -> bool {
    supports_color::on_cached(supports_color::Stream::Stderr).is_some_and(|level| level.has_16m)
        || std::env::var("COLORTERM")
            .map(|value| {
                let value = value.to_ascii_lowercase();
                value.contains("truecolor") || value.contains("24bit")
            })
            .unwrap_or(false)
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum DiffSource {
    /// Structured edit receipts contain one path, even for multi_edit.
    SingleFileEdit,
    /// Plain output and compact previews may contain several files.
    Preview,
}

#[derive(PartialEq, Eq)]
pub(crate) enum DiffLineKind {
    Hunk(u32, u32),
    FileHeader,
    Addition,
    Deletion,
    Other,
}

// A hunk's optional function name can itself contain signed tokens.
fn preview_hunk_start(line: &str) -> Option<(u32, u32)> {
    parse_hunk_header(line.strip_prefix("@@")?.split("@@").next()?)
}

/// Compact previews drop context and Git markers, but only emit a hunk
/// when it contains a change. A header-like first edit is still content,
/// even if it is immediately followed by the next hunk.
pub(crate) fn diff_lines(
    diff: &str,
    source: DiffSource,
) -> impl Iterator<Item = (&str, DiffLineKind)> {
    let mut lines = diff.lines();
    let mut explicit_boundaries = source == DiffSource::SingleFileEdit;
    let mut in_hunk = false;
    let mut saw_change = false;
    std::iter::from_fn(move || {
        let line = lines.next()?;
        if line.starts_with("diff --git ") {
            explicit_boundaries = true;
            in_hunk = false;
        } else if line.starts_with("@@") {
            if let Some((old, new)) = preview_hunk_start(line) {
                in_hunk = true;
                saw_change = false;
                return Some((line, DiffLineKind::Hunk(old, new)));
            }
            in_hunk = false;
        } else if in_hunk && saw_change && !explicit_boundaries && line.starts_with("--- ") {
            let mut next = lines.clone();
            if next.next().is_some_and(|s| s.starts_with("+++ "))
                && next.next().and_then(preview_hunk_start).is_some()
            {
                in_hunk = false;
            }
        }

        let kind = if !in_hunk && (line.starts_with("--- ") || line.starts_with("+++ ")) {
            DiffLineKind::FileHeader
        } else if line.starts_with('+') {
            saw_change = true;
            DiffLineKind::Addition
        } else if line.starts_with('-') {
            saw_change = true;
            DiffLineKind::Deletion
        } else {
            DiffLineKind::Other
        };
        Some((line, kind))
    })
}

// The empty side of a pure insertion/deletion starts at the preceding line.
fn compact_range(before: u32, count: u32) -> String {
    match count {
        0 => format!("{before},0"),
        1 => before.saturating_add(1).to_string(),
        n => format!("{},{n}", before.saturating_add(1)),
    }
}

/// Keep the first N changes. Removing context creates gaps, so start a new
/// hunk at each gap using the line numbers from the original input.
pub fn compact_unified_diff_preview(diff: &str, max_changed_lines: usize) -> String {
    compact_unified_diff_preview_from(diff, max_changed_lines, DiffSource::Preview)
}

pub(crate) fn compact_unified_diff_preview_from(
    diff: &str,
    max_changed_lines: usize,
    source: DiffSource,
) -> String {
    if max_changed_lines == 0 {
        return String::new();
    }

    let mut preview = Vec::new();
    let mut pending_file_headers: Vec<&str> = Vec::new();
    let mut hunk = None;
    let mut skipped_context = false;
    let mut changes = Vec::new();
    let mut shown = 0;
    let mut remaining = 0usize;
    // A missing-newline annotation does not split a change group.
    let mut lines = diff_lines(diff, source)
        .filter(|(line, kind)| *kind != DiffLineKind::Other || line.starts_with(' '))
        .peekable();
    while let Some((line, kind)) = lines.next() {
        match kind {
            DiffLineKind::FileHeader => {
                if line.starts_with("--- ") {
                    pending_file_headers.clear();
                    hunk = None;
                }
                pending_file_headers.push(line);
                continue;
            }
            DiffLineKind::Hunk(old, new) => {
                hunk = Some((line, old, new));
                skipped_context = false;
                continue;
            }
            DiffLineKind::Other => {
                if let Some((_, old, new)) = &mut hunk {
                    *old = old.saturating_add(1);
                    *new = new.saturating_add(1);
                    skipped_context = true;
                }
                continue;
            }
            DiffLineKind::Addition | DiffLineKind::Deletion => {}
        }
        if shown == max_changed_lines {
            remaining += 1;
            continue;
        }

        preview.extend(pending_file_headers.drain(..).map(str::to_string));
        changes.clear();
        changes.push(line);
        shown += 1;
        while shown < max_changed_lines
            && let Some((change, _)) = lines.next_if(|(_, kind)| {
                matches!(kind, DiffLineKind::Addition | DiffLineKind::Deletion)
            })
        {
            changes.push(change);
            shown += 1;
        }

        // Omitting context can put a literal ---/+++ pair immediately before
        // the next @@. Start that pair in its own hunk to keep it unambiguous.
        let before_gap = lines
            .peek()
            .is_some_and(|(_, kind)| *kind == DiffLineKind::Other);
        let split = shown < max_changed_lines
            && lines.peek().is_some_and(|(_, kind)| {
                matches!(kind, DiffLineKind::Other | DiffLineKind::Hunk(..))
            })
            && matches!(changes.as_slice(), [_, .., del, add] if del.starts_with("--- ") && add.starts_with("+++ "));
        let cut = if split {
            changes.len() - 2
        } else {
            changes.len()
        };
        for group in [&changes[..cut], &changes[cut..]] {
            if group.is_empty() {
                continue;
            }
            if let Some((header, old, new)) = &mut hunk {
                let removed = group.iter().filter(|s| s.starts_with('-')).count() as u32;
                let added = group.len() as u32 - removed;
                let heading = if skipped_context || before_gap || split {
                    let suffix = header.splitn(3, "@@").nth(2).unwrap_or_default();
                    format!(
                        "@@ -{} +{} @@{suffix}",
                        compact_range(*old, removed),
                        compact_range(*new, added)
                    )
                } else {
                    header.to_string()
                };
                preview.push(heading);
                *old = old.saturating_add(removed);
                *new = new.saturating_add(added);
            }
            preview.extend(group.iter().map(|line| line.to_string()));
        }
    }

    if remaining > 0 {
        preview.push(format!("… +{remaining} more changed lines"));
    }

    preview.join("\n")
}

/// Format a byte count at human scale (B, KiB, MiB, GiB).
pub fn format_byte_size(bytes: usize) -> String {
    if bytes < 1024 {
        format!("{bytes}B")
    } else if bytes < 1024 * 1024 {
        format!("{:.1}KB", bytes as f64 / 1024.0)
    } else {
        format!("{:.1}MB", bytes as f64 / (1024.0 * 1024.0))
    }
}

/// Format duration as a human-friendly suffix for the tool description line.
/// Returns e.g. " 42ms", " 3.2s", " 1m 4s", " 12m 30s".
pub fn format_duration_suffix(ms: u64) -> String {
    if ms < 1_000 {
        return format!(" {ms}ms");
    }
    let secs = ms / 1_000;
    if secs < 60 {
        let frac = (ms % 1_000) / 100;
        if frac > 0 {
            format!(" {secs}.{frac}s")
        } else {
            format!(" {secs}s")
        }
    } else {
        let m = secs / 60;
        let s = secs % 60;
        if s > 0 {
            format!(" {m}m {s}s")
        } else {
            format!(" {m}m")
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        colorize_diff_summary, colorize_git_diff_stat_summary, compact_unified_diff_preview,
        extract_cli_diff_block, format_byte_size, format_duration_suffix, shorten_path,
        truncate_line,
    };

    #[test]
    fn test_truncate_line() {
        assert_eq!(truncate_line("hello", 10), "hello");
        assert_eq!(truncate_line("hello world", 5), "hell…");
        assert_eq!(truncate_line("line1\nline2", 20), "line1");
    }

    #[test]
    fn test_shorten_path() {
        assert_eq!(shorten_path("short.txt", 20), "short.txt");
        // "/a/b/c/d/e/file.txt" is 19 chars, use max_chars=15 to trigger shortening
        assert_eq!(shorten_path("/a/b/c/d/e/file.txt", 15), ".../e/file.txt");
        // When filename is too long relative to max_chars, it gets truncated directly
        assert_eq!(shorten_path("/a/very_long_filename.txt", 10), "very_long…");
        // When there's room for .../parent/filename (16 chars: "/a/b/c/short.txt")
        assert_eq!(shorten_path("/a/b/c/short.txt", 14), ".../short.txt");
    }

    #[test]
    fn test_format_byte_size() {
        assert_eq!(format_byte_size(100), "100B");
        assert_eq!(format_byte_size(1024), "1.0KB");
        assert_eq!(format_byte_size(1024 * 1024), "1.0MB");
    }

    #[test]
    fn test_format_duration_suffix() {
        assert_eq!(format_duration_suffix(42), " 42ms");
        assert_eq!(format_duration_suffix(500), " 500ms");
        assert_eq!(format_duration_suffix(1000), " 1s");
        assert_eq!(format_duration_suffix(1500), " 1.5s");
        assert_eq!(format_duration_suffix(65000), " 1m 5s");
    }

    #[test]
    fn test_extract_cli_diff_block_sentinel() {
        let embedded = "+++ b/f\n+ok\n";
        let out = format!("<<<ASTRA_UNIFIED_DIFF>>>{embedded}<<<END_ASTRA_UNIFIED_DIFF>>>");
        let got = extract_cli_diff_block(&out).expect("diff");
        assert_eq!(got.as_ref(), embedded.trim());
    }

    #[test]
    fn test_extract_cli_diff_block_json() {
        let diff_body = "--- a/x.js\n+++ b/x.js\n@@ -1,1 +1,1 @@\n-old\n+new\n";
        let out = serde_json::json!({
            "success": true,
            "bytes_written": 3u32,
            "path": "/tmp/x.js",
            "_cli_unified_diff": diff_body,
        })
        .to_string();
        let got = extract_cli_diff_block(&out).expect("diff");
        assert_eq!(got.as_ref(), diff_body);
    }

    #[test]
    fn compact_unified_diff_preview_keeps_headers_and_correct_fold_count() {
        let diff = "\
diff --git a/src/a.rs b/src/a.rs\n\
--- a/src/a.rs\n\
+++ b/src/a.rs\n\
@@ -10,3 +10,4 @@\n\
-old1\n\
+new1\n\
-old2\n\
+new2\n\
+new3\n";
        let preview = compact_unified_diff_preview(diff, 3);
        assert_eq!(
            preview,
            "\
--- a/src/a.rs\n\
+++ b/src/a.rs\n\
@@ -10,3 +10,4 @@\n\
-old1\n\
+new1\n\
-old2\n\
… +2 more changed lines"
        );
    }

    #[test]
    fn header_like_edits_survive_compaction_and_count_toward_the_limit() {
        let first = "--- a/one\n+++ b/one\n@@ -41 +99 @@ total = a - b\n--- a/old\n+++ b/new";
        let raw = format!("{first}\n@@ -50 +108 @@\n-x\n+y\n");
        let preview = compact_unified_diff_preview(&raw, 2);
        assert_eq!(preview, format!("{first}\n… +2 more changed lines"));
        let rendered = strip_ansi(&colorize_diff_summary(&preview));
        assert!(rendered.contains("  41 - -- a/old"), "{rendered}");
        assert!(rendered.contains("  99 + ++ b/new"), "{rendered}");
    }

    #[test]
    fn compact_groups_preserve_empty_sides_and_ignore_newline_annotations() {
        let raw = "@@ -3,4 +5,4 @@\n before\n-extra\n middle\n+added\n-old\n\\ No newline at end of file\n+new\n";
        let preview = compact_unified_diff_preview(raw, 4);
        assert_eq!(
            preview,
            "@@ -4 +5,0 @@\n-extra\n@@ -6 +7,2 @@\n+added\n-old\n+new"
        );
        assert_eq!(
            compact_unified_diff_preview(raw, 2),
            "@@ -4 +5,0 @@\n-extra\n@@ -5,0 +7 @@\n+added\n… +2 more changed lines"
        );
    }

    #[test]
    fn colorize_diff_summary_renders_line_numbers_from_hunks() {
        let preview = "\
--- a/src/a.rs\n\
+++ b/src/a.rs\n\
@@ -41,2 +41,2 @@\n\
-old\n\
+new";
        let rendered = colorize_diff_summary(preview);
        let stripped = strip_ansi(&rendered);
        assert!(stripped.contains("src/a.rs"));
        assert!(stripped.contains("@@ -41,2 +41,2 @@"));
        assert!(stripped.contains("  41 - old"), "{stripped}");
        assert!(stripped.contains("  41 + new"), "{stripped}");
    }

    #[test]
    fn colorize_diff_summary_hard_caps_large_input_in_release_builds() {
        let mut diff = String::from("--- a/src/a.rs\n+++ b/src/a.rs\n@@ -1,1 +1,300 @@\n");
        for i in 0..600 {
            diff.push_str(&format!("+line-{i}\n"));
        }

        let rendered = colorize_diff_summary(&diff);
        let stripped = strip_ansi(&rendered);
        assert!(stripped.contains("… +400 more changed lines"), "{stripped}");
        assert!(!stripped.contains("line-599"), "{stripped}");
    }

    #[test]
    fn git_diff_stat_uses_a_neutral_diff_surface_not_a_success_colour() {
        let rendered = colorize_git_diff_stat_summary(
            "+21 -18 in 1 file(s)\n      pkg/frontend/plan_cache.go",
        );
        // `strip_ansi` intentionally strips SGR styling only. EL is a
        // terminal geometry command, so remove it separately when asserting
        // visible cells while retaining the explicit geometry assertion below.
        let visible = rendered.replace("\x1b[K", "");
        let stripped = strip_ansi(&visible);
        let rows = stripped.lines().collect::<Vec<_>>();
        assert_eq!(rows[0], "    +21 -18 in 1 file(s)");
        assert_eq!(rows[1], "          pkg/frontend/plan_cache.go");
        assert!(
            rendered
                .lines()
                .next()
                .unwrap_or_default()
                .contains("\x1b[K"),
            "the neutral stat surface must erase through the physical row edge: {rendered:?}"
        );
    }

    #[test]
    fn compact_unified_diff_preview_handles_multiple_files() {
        let diff = "\
diff --git a/src/a.rs b/src/a.rs\n\
--- a/src/a.rs\n\
+++ b/src/a.rs\n\
@@ -1,1 +1,1 @@\n\
-old-a\n\
+new-a\n\
diff --git a/src/b.rs b/src/b.rs\n\
--- a/src/b.rs\n\
+++ b/src/b.rs\n\
@@ -10,1 +10,2 @@\n\
-old-b\n\
+new-b\n\
+new-b2\n";
        let preview = compact_unified_diff_preview(diff, 3);
        assert!(preview.contains("--- a/src/a.rs"));
        assert!(preview.contains("+++ b/src/a.rs"));
        assert!(preview.contains("--- a/src/b.rs"));
        assert!(preview.contains("+++ b/src/b.rs"));
        assert!(preview.contains("-old-b"));
        assert!(preview.contains("… +2 more changed lines"));
    }

    /// Helper to strip ANSI escape codes for testing
    fn strip_ansi(s: &str) -> String {
        let re = regex::Regex::new(r"\x1b\[[0-9;]*m").unwrap();
        re.replace_all(s, "").to_string()
    }
}
