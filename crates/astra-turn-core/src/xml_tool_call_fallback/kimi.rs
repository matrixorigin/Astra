//! Recovery and streaming display filtering for Kimi / Moonshot native
//! tool-call markup leaks.
//!
//! When an OpenAI-compatible gateway intermittently leaks Moonshot / Kimi
//! native tool-call control tokens into `delta.content` with empty
//! `tool_calls`, two envelope families appear:
//!
//! 1. **Kimi K2 section tokens**:
//!    `<|tool_calls_section_begin|><|tool_call_begin|>functions.bash:0<|tool_call_argument_begin|>{"command":"ls"}<|tool_call_end|><|tool_calls_section_end|>`
//! 2. **Moonshot `<|open|>tools<|sep|>` envelopes**:
//!    `<|open|>tools<|sep|><|open|>call tool="bash"<|sep|>{"command":"ls"}<|close|>call<|sep|><|close|>tools<|sep|>`
//!
//! All recognition honors Markdown/HTML literal ranges computed by the shared
//! DSML lexer so documentation or code examples quoting these tokens remain
//! untouched.

use serde_json::{Value, json};
use std::ops::Range;
use uuid::Uuid;

use super::{DegradedCallFormat, ParsedDegradedCall, in_literal};

const SECTION_BEGIN: &str = "<|tool_calls_section_begin|>";
const SECTION_END: &str = "<|tool_calls_section_end|>";
const CALL_BEGIN: &str = "<|tool_call_begin|>";
const ARG_BEGIN: &str = "<|tool_call_argument_begin|>";
const CALL_END: &str = "<|tool_call_end|>";

const OPEN_TOOLS: &str = "<|open|>tools<|sep|>";
const CLOSE_TOOLS_SEP: &str = "<|close|>tools<|sep|>";
const CLOSE_TOOLS_BARE: &str = "<|close|>tools";
const OPEN_CALL_PREFIX: &str = "<|open|>call";
const SEP: &str = "<|sep|>";
const CLOSE_CALL_SEP: &str = "<|close|>call<|sep|>";
const CLOSE_CALL_BARE: &str = "<|close|>call";

const STREAM_OPENERS: [&str; 4] = [SECTION_BEGIN, CALL_BEGIN, OPEN_TOOLS, OPEN_CALL_PREFIX];

#[derive(Default)]
pub(super) struct KimiDecoded {
    pub calls: Vec<ParsedDegradedCall>,
    pub strip_ranges: Vec<Range<usize>>,
    pub has_unparseable_leak: bool,
}

fn find_outside_literals_in(
    text: &str,
    needle: &str,
    from: usize,
    limit: usize,
    literals: &[Range<usize>],
) -> Option<usize> {
    let limit = limit.min(text.len());
    let mut cursor = from;
    while cursor < limit {
        let rel = text[cursor..limit].find(needle)?;
        let pos = cursor + rel;
        if !in_literal(literals, pos) {
            return Some(pos);
        }
        cursor = pos + 1;
        while cursor < limit && !text.is_char_boundary(cursor) {
            cursor += 1;
        }
    }
    None
}

fn find_outside_literals(
    text: &str,
    needle: &str,
    from: usize,
    literals: &[Range<usize>],
) -> Option<usize> {
    find_outside_literals_in(text, needle, from, text.len(), literals)
}

fn normalize_kimi_tool_name(raw: &str) -> Option<String> {
    let mut name = raw.trim();
    if let Some(stripped) = name
        .strip_prefix("functions.")
        .or_else(|| name.strip_prefix("function."))
    {
        name = stripped;
    }
    if let Some((prefix, suffix)) = name.rsplit_once(':')
        && !prefix.is_empty()
        && !suffix.is_empty()
        && suffix.bytes().all(|b| b.is_ascii_digit())
    {
        name = prefix;
    }
    let name = name.trim();
    if name.is_empty()
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
    {
        return None;
    }
    Some(name.to_owned())
}

fn parse_kimi_call_attributes(attrs: &str) -> Option<String> {
    let mut rest = attrs.trim();
    while !rest.is_empty() {
        let key_end = rest
            .bytes()
            .take_while(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
            .count();
        if key_end == 0 {
            return None;
        }
        let key = &rest[..key_end];
        rest = rest[key_end..].trim_start();
        let after_eq = rest.strip_prefix('=')?;
        rest = after_eq.trim_start();
        let value = if let Some(quote) = rest.chars().next().filter(|c| matches!(c, '"' | '\'')) {
            let after_quote = &rest[1..];
            let end = after_quote.find(quote)?;
            let val = &after_quote[..end];
            rest = after_quote[end + 1..].trim_start();
            val
        } else {
            let end = rest.find(char::is_whitespace).unwrap_or(rest.len());
            let val = &rest[..end];
            rest = rest[end..].trim_start();
            val
        };
        if matches!(key, "tool" | "name") {
            return normalize_kimi_tool_name(value);
        }
    }
    None
}

fn parse_json_object_args(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Some("{}".to_string());
    }
    let parsed: Value = serde_json::from_str(trimmed).ok()?;
    parsed.is_object().then(|| parsed.to_string())
}

fn make_tool_call(name: String, arguments: String) -> Value {
    let id = format!("kimifb_{}", &Uuid::new_v4().to_string()[..8]);
    json!({
        "id": id,
        "type": "function",
        "function": {
            "name": name,
            "arguments": arguments,
        }
    })
}

fn parse_k2_calls_in_slice(
    text: &str,
    start_offset: usize,
    end_offset: usize,
    literals: &[Range<usize>],
    out: &mut Vec<ParsedDegradedCall>,
) -> (usize, bool) {
    let mut cursor = start_offset;
    let mut count = 0;
    let mut unparseable = false;
    while let Some(start) = find_outside_literals_in(text, CALL_BEGIN, cursor, end_offset, literals)
    {
        let after_begin = start + CALL_BEGIN.len();
        let Some(arg_rel) = text[after_begin..end_offset].find(ARG_BEGIN) else {
            unparseable = true;
            break;
        };
        let arg_pos = after_begin + arg_rel;
        let raw_name = &text[after_begin..arg_pos];
        let after_arg = arg_pos + ARG_BEGIN.len();
        let Some(end_rel) = text[after_arg..end_offset].find(CALL_END) else {
            unparseable = true;
            break;
        };
        let end_pos = after_arg + end_rel;
        let raw_args = &text[after_arg..end_pos];
        let call_end = end_pos + CALL_END.len();
        if let (Some(name), Some(args)) = (
            normalize_kimi_tool_name(raw_name),
            parse_json_object_args(raw_args),
        ) {
            out.push(ParsedDegradedCall {
                span: start..call_end,
                call: make_tool_call(name, args),
                explicit_dsml: true,
                format: DegradedCallFormat::KimiNative,
            });
            count += 1;
        } else {
            unparseable = true;
        }
        cursor = call_end;
    }
    (count, unparseable)
}

fn parse_open_calls_in_slice(
    text: &str,
    start_offset: usize,
    end_offset: usize,
    literals: &[Range<usize>],
    out: &mut Vec<ParsedDegradedCall>,
) -> (usize, bool) {
    let mut cursor = start_offset;
    let mut count = 0;
    let mut unparseable = false;
    while let Some(start) =
        find_outside_literals_in(text, OPEN_CALL_PREFIX, cursor, end_offset, literals)
    {
        let after_prefix = start + OPEN_CALL_PREFIX.len();
        // `<|open|>call` must be followed by whitespace or `<|sep|>`.
        let next_ok = text[after_prefix..end_offset].starts_with(SEP)
            || text[after_prefix..end_offset]
                .chars()
                .next()
                .is_some_and(char::is_whitespace);
        if !next_ok {
            cursor = after_prefix;
            continue;
        }
        let Some(sep_rel) = text[after_prefix..end_offset].find(SEP) else {
            unparseable = true;
            break;
        };
        let sep_pos = after_prefix + sep_rel;
        let attrs = &text[after_prefix..sep_pos];
        let body_start = sep_pos + SEP.len();
        let close = text[body_start..end_offset]
            .find(CLOSE_CALL_SEP)
            .map(|r| (r, CLOSE_CALL_SEP.len()))
            .or_else(|| {
                text[body_start..end_offset]
                    .find(CLOSE_CALL_BARE)
                    .map(|r| (r, CLOSE_CALL_BARE.len()))
            });
        let Some((close_rel, close_len)) = close else {
            unparseable = true;
            break;
        };
        let body_end = body_start + close_rel;
        let call_end = body_end + close_len;
        let raw_args = &text[body_start..body_end];
        if let (Some(name), Some(args)) = (
            parse_kimi_call_attributes(attrs),
            parse_json_object_args(raw_args),
        ) {
            out.push(ParsedDegradedCall {
                span: start..call_end,
                call: make_tool_call(name, args),
                explicit_dsml: true,
                format: DegradedCallFormat::KimiNative,
            });
            count += 1;
        } else {
            unparseable = true;
        }
        cursor = call_end;
    }
    (count, unparseable)
}

fn next_kimi_opener(
    text: &str,
    from: usize,
    literals: &[Range<usize>],
) -> Option<(usize, &'static str)> {
    let mut best: Option<(usize, &'static str)> = None;
    for opener in STREAM_OPENERS {
        let mut search_from = from;
        while let Some(pos) = find_outside_literals(text, opener, search_from, literals) {
            if opener == OPEN_CALL_PREFIX {
                let after = pos + opener.len();
                let valid = text[after..].starts_with(SEP)
                    || text[after..]
                        .chars()
                        .next()
                        .is_some_and(char::is_whitespace);
                if !valid {
                    search_from = after;
                    continue;
                }
            }
            if best.is_none_or(|(best_pos, _)| pos < best_pos) {
                best = Some((pos, opener));
            }
            break;
        }
    }
    best
}

pub(super) fn decode(text: &str, literals: &[Range<usize>]) -> KimiDecoded {
    let mut decoded = KimiDecoded::default();
    let mut cursor = 0;
    while let Some((start, opener)) = next_kimi_opener(text, cursor, literals) {
        match opener {
            SECTION_BEGIN => {
                let inner_start = start + SECTION_BEGIN.len();
                let (inner_end, span_end, truncated) = if let Some(end_pos) =
                    find_outside_literals(text, SECTION_END, inner_start, literals)
                {
                    (end_pos, end_pos + SECTION_END.len(), false)
                } else {
                    (text.len(), text.len(), true)
                };
                let (count, unparseable) = parse_k2_calls_in_slice(
                    text,
                    inner_start,
                    inner_end,
                    literals,
                    &mut decoded.calls,
                );
                decoded.strip_ranges.push(start..span_end);
                if count == 0 || unparseable || truncated {
                    decoded.has_unparseable_leak = true;
                }
                cursor = span_end;
            }
            CALL_BEGIN => {
                let (span_end, truncated) = if let Some(end_pos) =
                    find_outside_literals(text, CALL_END, start + CALL_BEGIN.len(), literals)
                {
                    (end_pos + CALL_END.len(), false)
                } else {
                    (text.len(), true)
                };
                let (count, unparseable) =
                    parse_k2_calls_in_slice(text, start, span_end, literals, &mut decoded.calls);
                decoded.strip_ranges.push(start..span_end);
                if count == 0 || unparseable || truncated {
                    decoded.has_unparseable_leak = true;
                }
                cursor = span_end;
            }
            OPEN_TOOLS => {
                let inner_start = start + OPEN_TOOLS.len();
                let close = find_outside_literals(text, CLOSE_TOOLS_SEP, inner_start, literals)
                    .map(|pos| (pos, pos + CLOSE_TOOLS_SEP.len()))
                    .or_else(|| {
                        find_outside_literals(text, CLOSE_TOOLS_BARE, inner_start, literals)
                            .map(|pos| (pos, pos + CLOSE_TOOLS_BARE.len()))
                    });
                let (inner_end, span_end, truncated) = match close {
                    Some((inner_end, span_end)) => (inner_end, span_end, false),
                    None => (text.len(), text.len(), true),
                };
                let (count, unparseable) = parse_open_calls_in_slice(
                    text,
                    inner_start,
                    inner_end,
                    literals,
                    &mut decoded.calls,
                );
                decoded.strip_ranges.push(start..span_end);
                if count == 0 || unparseable || truncated {
                    decoded.has_unparseable_leak = true;
                }
                cursor = span_end;
            }
            OPEN_CALL_PREFIX => {
                let after = start + OPEN_CALL_PREFIX.len();
                let close = find_outside_literals(text, CLOSE_CALL_SEP, after, literals)
                    .map(|pos| pos + CLOSE_CALL_SEP.len())
                    .or_else(|| {
                        find_outside_literals(text, CLOSE_CALL_BARE, after, literals)
                            .map(|pos| pos + CLOSE_CALL_BARE.len())
                    });
                let (span_end, truncated) = match close {
                    Some(span_end) => (span_end, false),
                    None => (text.len(), true),
                };
                let (count, unparseable) =
                    parse_open_calls_in_slice(text, start, span_end, literals, &mut decoded.calls);
                decoded.strip_ranges.push(start..span_end);
                if count == 0 || unparseable || truncated {
                    decoded.has_unparseable_leak = true;
                }
                cursor = span_end;
            }
            _ => break,
        }
    }
    decoded
}

pub(super) fn strip_for_display(text: &str, literals: &[Range<usize>]) -> String {
    let decoded = decode(text, literals);
    if decoded.strip_ranges.is_empty() {
        return text.to_owned();
    }
    let mut out = String::with_capacity(text.len());
    let mut cursor = 0;
    for range in decoded.strip_ranges {
        if range.start < cursor || range.end > text.len() {
            continue;
        }
        out.push_str(&text[cursor..range.start]);
        cursor = range.end;
    }
    out.push_str(&text[cursor..]);
    out
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StreamHiddenKind {
    Section,
    SingleK2Call,
    OpenTools,
    SingleOpenCall,
}

impl StreamHiddenKind {
    fn closers(self) -> &'static [&'static str] {
        match self {
            Self::Section => &[SECTION_END],
            Self::SingleK2Call => &[CALL_END],
            Self::OpenTools => &[CLOSE_TOOLS_SEP, CLOSE_TOOLS_BARE],
            Self::SingleOpenCall => &[CLOSE_CALL_SEP, CLOSE_CALL_BARE],
        }
    }
}

/// Incremental display filter for non-literal text segments emitted by
/// [`super::DsmlToolCallStreamFilter`].
#[derive(Debug, Default)]
pub(super) struct KimiStreamFilter {
    pending: String,
    hidden: Option<StreamHiddenKind>,
}

impl KimiStreamFilter {
    pub(super) fn push(&mut self, chunk: &str, finish: bool) -> String {
        self.pending.push_str(chunk);
        let mut visible = String::new();
        loop {
            if let Some(kind) = self.hidden {
                let closers = kind.closers();
                // Prefer the longer closer (`<|close|>tools<|sep|>`) when the
                // shorter prefix (`<|close|>tools`) sits right at the tail and
                // more chunks may arrive.
                let mut matched: Option<(usize, usize)> = None;
                for &closer in closers {
                    if let Some(pos) = self.pending.find(closer) {
                        let end = pos + closer.len();
                        if !finish
                            && closer == CLOSE_TOOLS_BARE
                            && self.pending[pos..].len() < CLOSE_TOOLS_SEP.len()
                            && CLOSE_TOOLS_SEP.starts_with(&self.pending[pos..])
                        {
                            // Wait for potential `<|sep|>` suffix.
                            self.pending.drain(..pos);
                            return visible;
                        }
                        if !finish
                            && closer == CLOSE_CALL_BARE
                            && self.pending[pos..].len() < CLOSE_CALL_SEP.len()
                            && CLOSE_CALL_SEP.starts_with(&self.pending[pos..])
                        {
                            self.pending.drain(..pos);
                            return visible;
                        }
                        matched = Some((pos, end));
                        break;
                    }
                }
                if let Some((_, end)) = matched {
                    self.pending.drain(..end);
                    self.hidden = None;
                    continue;
                }
                if finish {
                    self.pending.clear();
                    return visible;
                }
                let keep = max_partial_suffix_len(&self.pending, closers);
                let drop_len = self.pending.len().saturating_sub(keep);
                if drop_len > 0 {
                    self.pending.drain(..drop_len);
                }
                return visible;
            }

            if let Some((pos, opener, kind)) = find_stream_opener(&self.pending, finish) {
                visible.push_str(&self.pending[..pos]);
                self.pending.drain(..pos + opener.len());
                self.hidden = Some(kind);
                continue;
            }

            if finish {
                visible.push_str(&self.pending);
                self.pending.clear();
                return visible;
            }

            let keep = max_partial_opener_suffix_len(&self.pending);
            let flush_len = self.pending.len().saturating_sub(keep);
            if flush_len > 0 {
                visible.push_str(&self.pending[..flush_len]);
                self.pending.drain(..flush_len);
            }
            return visible;
        }
    }

    pub(super) fn is_hidden(&self) -> bool {
        self.hidden.is_some()
    }

    pub(super) fn flush_before_literal(&mut self) -> String {
        if self.hidden.is_some() {
            return String::new();
        }
        std::mem::take(&mut self.pending)
    }
}

fn find_stream_opener(text: &str, finish: bool) -> Option<(usize, &'static str, StreamHiddenKind)> {
    let mut best: Option<(usize, &'static str, StreamHiddenKind)> = None;
    for (opener, kind) in [
        (SECTION_BEGIN, StreamHiddenKind::Section),
        (CALL_BEGIN, StreamHiddenKind::SingleK2Call),
        (OPEN_TOOLS, StreamHiddenKind::OpenTools),
        (OPEN_CALL_PREFIX, StreamHiddenKind::SingleOpenCall),
    ] {
        let mut from = 0;
        while let Some(rel) = text[from..].find(opener) {
            let pos = from + rel;
            if opener == OPEN_CALL_PREFIX {
                let after = pos + opener.len();
                let rest = &text[after..];
                if rest.is_empty() && !finish {
                    // Hold back until we see whitespace or `<|sep|>`.
                    break;
                }
                let valid =
                    rest.starts_with(SEP) || rest.chars().next().is_some_and(char::is_whitespace);
                if !valid {
                    from = after;
                    continue;
                }
            }
            if best.is_none_or(|(best_pos, _, _)| pos < best_pos) {
                best = Some((pos, opener, kind));
            }
            break;
        }
    }
    best
}

fn max_partial_opener_suffix_len(text: &str) -> usize {
    let max_opener = STREAM_OPENERS.iter().map(|s| s.len()).max().unwrap_or(0);
    let mut best = max_partial_suffix_len(text, &STREAM_OPENERS);
    // Also hold back exact `<|open|>call` at the tail until the next char arrives.
    if text.ends_with(OPEN_CALL_PREFIX) {
        best = best.max(OPEN_CALL_PREFIX.len());
    }
    best.min(max_opener)
}

fn max_partial_suffix_len(text: &str, patterns: &[&str]) -> usize {
    let max_len = patterns
        .iter()
        .map(|p| p.len().saturating_sub(1))
        .max()
        .unwrap_or(0)
        .min(text.len());
    let start_floor = text.len().saturating_sub(max_len);
    for (idx, _) in text.char_indices() {
        if idx < start_floor {
            continue;
        }
        let tail = &text[idx..];
        if patterns.iter().any(|pattern| pattern.starts_with(tail)) {
            return tail.len();
        }
    }
    0
}
