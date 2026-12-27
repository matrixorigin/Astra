/// Parse a unified diff hunk header `@@ -old_start,old_count +new_start,new_count @@`.
/// Returns (old_start-1, new_start-1) — the line *before* the first changed line,
/// so callers can increment before rendering each line.
pub(crate) fn parse_hunk_header(header: &str) -> Option<(u32, u32)> {
    let mut old_start: Option<u32> = None;
    let mut new_start: Option<u32> = None;
    for part in header.split_whitespace() {
        if let Some(s) = part.strip_prefix('-') {
            old_start = s.split(',').next()?.parse().ok();
        } else if let Some(s) = part.strip_prefix('+') {
            new_start = s.split(',').next()?.parse().ok();
        }
    }
    Some((old_start?.saturating_sub(1), new_start?.saturating_sub(1)))
}

/// Parse both the pre-change line numbers and the source line counts in a hunk.
pub(crate) fn parse_hunk_header_with_counts(header: &str) -> Option<((u32, u32), (u32, u32))> {
    let mut old_range: Option<(u32, u32)> = None;
    let mut new_range: Option<(u32, u32)> = None;
    for part in header.split_whitespace() {
        let (value, target) = if let Some(value) = part.strip_prefix('-') {
            (value, &mut old_range)
        } else if let Some(value) = part.strip_prefix('+') {
            (value, &mut new_range)
        } else {
            continue;
        };
        let mut fields = value.split(',');
        let start = fields.next()?.parse().ok()?;
        let count = fields.next().unwrap_or("1").parse().ok()?;
        *target = Some((start, count));
    }
    let (old_start, old_count) = old_range?;
    let (new_start, new_count) = new_range?;
    Some((
        (old_start.saturating_sub(1), new_start.saturating_sub(1)),
        (old_count, new_count),
    ))
}

#[cfg(test)]
mod tests {
    use super::{parse_hunk_header, parse_hunk_header_with_counts};

    #[test]
    fn parse_hunk_header_returns_pre_change_line_numbers() {
        assert_eq!(parse_hunk_header("@@ -41,2 +99,3 @@"), Some((40, 98)));
    }

    #[test]
    fn parse_hunk_header_returns_line_counts() {
        assert_eq!(
            parse_hunk_header_with_counts("@@ -41,2 +99 @@"),
            Some(((40, 98), (2, 1)))
        );
    }

    #[test]
    fn parse_hunk_header_preserves_start_only_compatibility() {
        let header = "@@ -41,invalid +99,3 @@";
        assert_eq!(parse_hunk_header(header), Some((40, 98)));
        assert_eq!(parse_hunk_header_with_counts(header), None);
    }

    #[test]
    fn parse_hunk_header_rejects_invalid_headers() {
        assert_eq!(parse_hunk_header("@@ malformed @@"), None);
        assert_eq!(parse_hunk_header("@@ -41,2 @@"), None);
        assert_eq!(parse_hunk_header("@@ +99,3 @@"), None);
    }
}
