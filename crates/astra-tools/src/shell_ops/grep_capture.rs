//! Compact complete content records before the shared subprocess output budget.
//! Keep the native filename/line delimiter for subsequent ignore checks and paging.
use std::collections::{BTreeSet, HashMap, HashSet};
use std::path::Path;
use std::sync::{Arc, Mutex};

use astra_text_utils::live_redaction::LiveRedactor;
use regex::Regex;

use super::{GREP_MAX_RENDERED_LINE_CHARS, RAW_GREP_OUTPUT_LIMIT, grep_match_excerpt};

const MAX_RECORD_BYTES: usize = 1024 * 1024;

/// Keep native framing through sorting and ignore filtering. Skipped rows only
/// need their location, leaving the byte budget for rows on the requested page.
#[derive(Clone, Default)]
pub(super) enum Projection {
    #[default]
    Full,
    Index(Arc<Mutex<BodyCache>>),
    SkipFirst(usize),
    PageLocations(Arc<PageLocations>),
}

pub(super) struct PageLocations {
    keys: HashSet<String>,
    pub(super) paths: BTreeSet<String>,
}

impl PageLocations {
    /// Only these directories lead to an indexed file. External targets may
    /// have system aliases above their explicitly authorized root.
    pub(super) fn directories(&self, target: &Path) -> BTreeSet<&Path> {
        let mut directories = BTreeSet::new();
        for file in &self.paths {
            for dir in Path::new(file).ancestors().skip(1) {
                if dir.as_os_str().is_empty()
                    || (target.is_absolute() && !dir.starts_with(target))
                    || !directories.insert(dir)
                {
                    break;
                }
            }
        }
        directories
    }

    pub(super) fn for_replayed_files(
        paths: BTreeSet<String>,
        selected: &[String],
        cached: &mut HashMap<String, String>,
    ) -> Self {
        let mut keys = HashSet::new();
        for key in selected.iter().filter_map(|row| content_prefix(row)) {
            if key
                .split_once('\0')
                .is_some_and(|(path, _)| paths.contains(path))
            {
                // A replacement may have identical line numbers and lengths. Drop
                // even cached rows so a partial replay cannot mix file revisions.
                cached.remove(key);
                keys.insert(key.to_owned());
            }
        }
        Self { keys, paths }
    }
}

pub(super) fn content_prefix(line: &str) -> Option<&str> {
    let (path, rest) = line.split_once('\0')?;
    let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
    if digits == 0 || !matches!(rest.as_bytes().get(digits), Some(b':' | b'-')) {
        return None;
    }
    line.get(..path.len() + digits + 2)
}

/// Keep a bounded sample of already-redacted bodies while the independent,
/// bounded location stream goes through normal path filtering and sorting.
#[derive(Default)]
pub(super) struct BodyCache {
    bytes: usize,
    pub(super) rows: HashMap<String, String>,
}

impl BodyCache {
    fn insert(&mut self, key: &str, row: &str) {
        let cost = key.len() + row.len() + 1;
        if self.bytes + cost <= RAW_GREP_OUTPUT_LIMIT && !self.rows.contains_key(key) {
            self.bytes += cost;
            self.rows.insert(key.to_owned(), row.to_owned());
        }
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
            if !self.record.is_empty()
                && let Some(row) = self.project()
            {
                output.push_str(&row);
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
                // Normalize the completed record before caching, sizing or replaying it.
                if !self.oversized && self.record.ends_with('\r') {
                    self.record.pop();
                }
                if let Some(projected) = self.project() {
                    output.push_str(&projected);
                    output.push('\n');
                    self.remaining = self.remaining.saturating_sub(projected.len() + 1);
                }
                self.record.clear();
                self.oversized = false;
                if self.remaining == 0 {
                    break;
                }
            }
        }
        output
    }

    fn project(&mut self) -> Option<String> {
        let line = self.record.strip_prefix("./").unwrap_or(&self.record);
        let skip = if let Projection::SkipFirst(left) = &mut self.projection
            && *left > 0
        {
            *left -= 1;
            true
        } else {
            false
        };
        let Some(prefix) = content_prefix(line) else {
            if line == "--" && matches!(self.projection, Projection::PageLocations(_)) {
                // Context separators are already represented in the sorted index.
                return None;
            }
            // Preserve invalid native framing for the existing parser to reject.
            return Some(line.chars().take(GREP_MAX_RENDERED_LINE_CHARS).collect());
        };
        if skip {
            return Some(prefix.to_owned());
        }
        if let Projection::PageLocations(selected) = &self.projection
            && !selected.keys.contains(prefix)
        {
            return None;
        }
        let row = if !self.oversized && line.chars().nth(GREP_MAX_RENDERED_LINE_CHARS).is_none() {
            line.to_owned()
        } else {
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
        };
        if let Projection::Index(cache) = &self.projection {
            cache.lock().expect("grep cache lock").insert(prefix, &row);
            // Charge the native framing too, including its record terminator.
            return Some(format!("{prefix}{}", row.len() + 1));
        }
        Some(row)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn credentials_remain_redacted_across_record_and_pipe_boundaries() {
        let mut capture = GrepCapture::new(Some(Regex::new("needle").unwrap()), Projection::Full);
        let stream = format!(
            "file\x001:-----BEGIN PRIVATE KEY-----\nfile\x002:{}needle sensitive-body\nfile\x003:-----END PRIVATE KEY-----\nfile\x004:needle public\n",
            "x".repeat(1600)
        );
        let mut result = String::new();
        for bytes in stream.as_bytes().chunks(47) {
            result.push_str(&capture.push(std::str::from_utf8(bytes).unwrap()));
        }
        result.push_str(&capture.finish(""));
        assert!(!result.contains("sensitive-body"));
        assert!(result.contains("file\x004:needle public"));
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
