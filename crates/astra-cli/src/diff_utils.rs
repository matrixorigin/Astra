//! Shared unified-diff parsing for compact previews and terminal rendering.

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum DiffLineKind {
    Hunk(u32, u32),
    FileHeader,
    Addition,
    Deletion,
    Other,
}

/// Return the preceding line and the number of lines consumed by this side.
/// Empty ranges already point to the preceding line.
fn range(text: &str) -> Option<(u32, u32)> {
    let (start, count) = text.split_once(',').unwrap_or((text, "1"));
    let start = start.parse::<u32>().ok()?;
    let count = count.parse::<u32>().ok()?;
    Some((start.saturating_sub(u32::from(count != 0)), count))
}

fn hunk_header(line: &str) -> Option<((u32, u32), (u32, u32))> {
    let mut parts = line.strip_prefix("@@ ")?.split_whitespace();
    let (old, removed) = range(parts.next()?.strip_prefix('-')?)?;
    let (new, added) = range(parts.next()?.strip_prefix('+')?)?;
    (parts.next()? == "@@").then_some(((old, new), (removed, added)))
}

/// Inside a hunk, "--- " and "+++ " can be ordinary changed lines. Consume
/// old and new ranges independently, including context on both sides.
pub(crate) fn diff_lines(diff: &str) -> impl Iterator<Item = (&str, DiffLineKind)> {
    let mut remaining = (0u32, 0u32);
    diff.lines().map(move |line| {
        let kind = if line.starts_with("@@") {
            remaining = (0, 0);
            if let Some(((old, new), counts)) = hunk_header(line) {
                remaining = counts;
                DiffLineKind::Hunk(old, new)
            } else {
                DiffLineKind::Other
            }
        } else if line.starts_with("diff --git ") {
            remaining = (0, 0);
            DiffLineKind::Other
        } else if remaining == (0, 0) && (line.starts_with("--- ") || line.starts_with("+++ ")) {
            DiffLineKind::FileHeader
        } else if line.starts_with('+') {
            remaining.1 = remaining.1.saturating_sub(1);
            DiffLineKind::Addition
        } else if line.starts_with('-') {
            remaining.0 = remaining.0.saturating_sub(1);
            DiffLineKind::Deletion
        } else {
            if line.starts_with(' ') {
                remaining.0 = remaining.0.saturating_sub(1);
                remaining.1 = remaining.1.saturating_sub(1);
            }
            DiffLineKind::Other
        };
        (line, kind)
    })
}

#[cfg(test)]
mod tests {
    use super::{DiffLineKind::*, diff_lines, hunk_header};

    #[test]
    fn hunk_ranges_ignore_function_text_and_preserve_empty_sides() {
        assert_eq!(
            hunk_header("@@ -41,2 +99 @@ method -1 +2"),
            Some(((40, 98), (2, 1)))
        );
        assert_eq!(hunk_header("@@ -8,0 +9 @@"), Some(((8, 8), (0, 1))));
        for bad in [
            "@@ malformed @@",
            "@@ -41,2 @@",
            "@@ +99,3 @@",
            "@@ -1,x +2 @@",
        ] {
            assert_eq!(hunk_header(bad), None);
        }
    }

    #[test]
    fn header_like_edits_end_at_the_declared_ranges() {
        let raw =
            "@@ -1,2 +4 @@\n-gone\n--- old\n+++ new\n@@ -5 +7 @@\n-x\n+y\n--- a/two\n+++ b/two\n";
        let kinds: Vec<_> = diff_lines(raw).map(|(_, kind)| kind).collect();
        assert_eq!(
            kinds,
            [
                Hunk(0, 3),
                Deletion,
                Deletion,
                Addition,
                Hunk(4, 6),
                Deletion,
                Addition,
                FileHeader,
                FileHeader
            ]
        );
    }
}
