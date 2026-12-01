//! Compact complete content records before the shared subprocess output budget.
//! Keep the native filename/line delimiter for subsequent ignore checks and paging.
use astra_text_utils::live_redaction::LiveRedactor;
use regex::Regex;

use super::{RAW_GREP_OUTPUT_LIMIT, SearchOutputMode, extract_search_result_path};

const WINDOW_BYTES: usize = 500;
const MAX_RECORD_BYTES: usize = 1024 * 1024;

pub(super) struct GrepCapture {
    redactor: LiveRedactor,
    regex: Option<Regex>,
    record: String,
    oversized: bool,
    remaining: usize,
}

impl GrepCapture {
    pub(super) fn new(regex: Option<Regex>) -> Self {
        Self {
            redactor: LiveRedactor::default(),
            regex,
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
            let keep = body.floor_char_boundary(
                MAX_RECORD_BYTES
                    .saturating_sub(self.record.len())
                    .min(body.len()),
            );
            self.record.push_str(&body[..keep]);
            self.oversized |= keep < body.len();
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

    fn project(&self) -> String {
        let line = &self.record;
        if line.len() <= WINDOW_BYTES && !self.oversized {
            return line.clone();
        }
        let Some(path) = extract_search_result_path(line, SearchOutputMode::Content) else {
            // Keep malformed framing visible to the native parser.
            return line[..line.floor_char_boundary(WINDOW_BYTES)].to_owned();
        };
        let metadata = &line[path.len()..];
        let Some(suffix) = metadata.get(1..) else {
            return line.clone();
        };
        let number = suffix.bytes().take_while(u8::is_ascii_digit).count();
        let Some(content) = suffix.get(number + 1..) else {
            return line.clone();
        };
        let prefix = &line[..line.len() - content.len()];
        if self.oversized {
            return format!("{prefix}[matching record exceeds {MAX_RECORD_BYTES} bytes]");
        }
        let offset = self
            .regex
            .as_ref()
            .and_then(|re| re.find(content))
            .map_or(0, |m| m.start());
        let start = content.floor_char_boundary(offset.saturating_sub(WINDOW_BYTES / 4));
        let end = content.floor_char_boundary((start + WINDOW_BYTES).min(content.len()));
        format!(
            "{prefix}{}{}{}",
            if start > 0 { "…" } else { "" },
            &content[start..end],
            if end < content.len() { "…" } else { "" }
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn credentials_remain_redacted_across_record_and_pipe_boundaries() {
        let mut capture = GrepCapture::new(Some(Regex::new("needle").unwrap()));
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
    fn over_limit_record_preserves_its_location_and_the_next_record() {
        let mut capture = GrepCapture::new(None);
        assert!(capture.collect("file\x004:").is_empty());
        for _ in 0..MAX_RECORD_BYTES / 4096 {
            assert!(capture.collect(&"x".repeat(4096)).is_empty());
        }
        let rows = capture.collect("\nfile\x005:sentinel\n");
        assert_eq!(
            rows,
            format!(
                "file\x004:[matching record exceeds {MAX_RECORD_BYTES} bytes]\nfile\x005:sentinel\n"
            )
        );
    }
}
