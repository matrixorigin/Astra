//! Compact complete content records before the shared subprocess output budget.
//! Keep the native filename/line delimiter for subsequent ignore checks and paging.
use astra_text_utils::live_redaction::LiveRedactor;
use regex::Regex;

use super::{
    GREP_MAX_RENDERED_LINE_CHARS, RAW_GREP_OUTPUT_LIMIT, SearchOutputMode,
    extract_search_result_path, grep_match_excerpt,
};

const MAX_RECORD_BYTES: usize = 1024 * 1024;

/// Keep native framing through sorting and ignore filtering. Skipped rows only
/// need their location, leaving the byte budget for rows on the requested page.
#[derive(Clone, Default)]
pub(super) enum Projection {
    #[default]
    Full,
    Locations,
    SkipFirst(usize),
    PageLocations(std::sync::Arc<std::collections::HashSet<String>>),
}

fn content_prefix(line: &str) -> Option<&str> {
    let path = extract_search_result_path(line, SearchOutputMode::Content)?;
    let rest = line.get(path.len() + 1..)?;
    let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
    if digits == 0 || !matches!(rest.as_bytes().get(digits), Some(b':' | b'-')) {
        return None;
    }
    line.get(..path.len() + digits + 2)
}

impl Projection {
    pub(super) fn skips_location(&self, line: &str) -> bool {
        matches!(self, Self::PageLocations(keys) if content_prefix(line).is_some_and(|prefix| !keys.contains(prefix.strip_prefix("./").unwrap_or(prefix))))
    }
}

pub(super) struct GrepCapture {
    redactor: LiveRedactor,
    regex: Option<Regex>,
    projection: Projection,
    record: String,
    oversized: bool,
    remaining: usize,
}

impl GrepCapture {
    pub(super) fn new(regex: Option<Regex>, projection: Projection) -> Self {
        Self {
            redactor: LiveRedactor::default(),
            regex,
            projection,
            record: String::new(),
            oversized: false,
            remaining: RAW_GREP_OUTPUT_LIMIT + 1,
        }
    }

    pub(super) fn push(&mut self, text: &str) -> String {
        if self.remaining == 0 {
            return String::new();
        }
        let safe = self.redactor.append_committed(text.as_bytes());
        self.collect(&safe)
    }

    pub(super) fn finish(&mut self, text: &str) -> String {
        let mut output = self.push(text);
        if self.remaining > 0 {
            // Resolve scanner lookahead at EOF. A trailing incomplete backend
            // record must retain its framing for the normal parser to reject it.
            let mut safe = self.redactor.append_committed(b"\n");
            safe.push_str(&self.redactor.snapshot().text);
            output.push_str(&self.collect(safe.strip_suffix('\n').unwrap_or(&safe)));
            if !self.record.is_empty() {
                output.push_str(&self.project());
            }
        }
        output
    }

    fn collect(&mut self, safe: &str) -> String {
        let mut output = String::new();
        for part in safe.split_inclusive('\n') {
            let body = part.strip_suffix('\n').unwrap_or(part);
            if !self.oversized {
                let keep = body.floor_char_boundary(
                    MAX_RECORD_BYTES
                        .saturating_sub(self.record.len())
                        .min(body.len()),
                );
                self.record.push_str(&body[..keep]);
                self.oversized |= keep < body.len();
            }
            if part.ends_with('\n') {
                let projected = self.project();
                output.push_str(&projected);
                output.push('\n');
                self.remaining = self.remaining.saturating_sub(projected.len() + 1);
                self.record.clear();
                self.oversized = false;
                if self.remaining == 0 {
                    break;
                }
            }
        }
        output
    }

    fn project(&mut self) -> String {
        let line = &self.record;
        if matches!(self.projection, Projection::Full | Projection::SkipFirst(0))
            && !self.oversized
            && line.chars().nth(GREP_MAX_RENDERED_LINE_CHARS).is_none()
        {
            return line.clone();
        }
        let skip = match &mut self.projection {
            Projection::SkipFirst(remaining) if *remaining > 0 => {
                *remaining -= 1;
                true
            }
            Projection::Locations => true,
            _ => self.projection.skips_location(line),
        };
        let Some(prefix) = content_prefix(line) else {
            return line.chars().take(GREP_MAX_RENDERED_LINE_CHARS).collect();
        };
        if skip {
            return prefix.to_owned();
        }
        if !self.oversized && line.chars().nth(GREP_MAX_RENDERED_LINE_CHARS).is_none() {
            return line.clone();
        }
        let notice = if self.oversized {
            format!(" [matching record exceeds {MAX_RECORD_BYTES} bytes]")
        } else {
            String::new()
        };
        let excerpt = grep_match_excerpt(
            &line[prefix.len()..],
            self.regex.as_ref(),
            GREP_MAX_RENDERED_LINE_CHARS.saturating_sub(prefix.chars().count() + notice.len()),
        );
        format!("{prefix}{excerpt}{notice}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn credentials_remain_redacted_across_record_and_pipe_boundaries() {
        let mut capture = GrepCapture::new(Some(Regex::new("needle").unwrap()), Projection::Full);
        let stream = format!(
            "file:1:-----BEGIN PRIVATE KEY-----\nfile:2:{}needle sensitive-body\nfile:3:-----END PRIVATE KEY-----\nfile:4:needle public\n",
            "x".repeat(1600)
        );
        let mut result = String::new();
        for bytes in stream.as_bytes().chunks(47) {
            result.push_str(&capture.push(std::str::from_utf8(bytes).unwrap()));
        }
        result.push_str(&capture.finish(""));
        assert!(!result.contains("sensitive-body"));
        assert!(result.contains("file:4:needle public"));
    }

    #[test]
    fn retained_record_is_a_contiguous_utf8_prefix() {
        let mut capture = GrepCapture::new(None, Projection::Full);
        capture.collect(&"x".repeat(MAX_RECORD_BYTES - 1));
        capture.collect("界");
        capture.collect("y");
        assert_eq!(capture.record.len(), MAX_RECORD_BYTES - 1);
        assert!(!capture.record.ends_with('y'));
    }

    #[test]
    fn over_limit_record_preserves_its_location_and_the_next_record() {
        let mut capture = GrepCapture::new(None, Projection::Full);
        assert!(capture.collect("file\x004:").is_empty());
        for _ in 0..MAX_RECORD_BYTES / 4096 {
            assert!(capture.collect(&"x".repeat(4096)).is_empty());
        }
        let rows = capture.collect("\nfile\x005:sentinel\n");
        assert!(rows.starts_with("file\x004:xxx"));
        assert!(rows.ends_with(&format!(
            " [matching record exceeds {MAX_RECORD_BYTES} bytes]\nfile\x005:sentinel\n"
        )));
    }
}
