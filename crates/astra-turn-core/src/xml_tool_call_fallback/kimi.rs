//! Recovery and streaming display suppression for Kimi / Moonshot native
//! tool-call markup leaked into assistant text:
//!
//! - Kimi K2 section/call tokens:
//!   `<|tool_calls_section_begin|><|tool_call_begin|>functions.bash:0<|tool_call_argument_begin|>{"command":"ls"}<|tool_call_end|><|tool_calls_section_end|>`
//! - Moonshot `<|open|>tools<|sep|>` envelopes:
//!   `<|open|>tools<|sep|><|open|>call tool="bash"<|sep|>{"command":"ls"}<|close|>call<|sep|><|close|>tools<|sep|>`
//!
//! Both decoding and streaming display share the same boundary rules:
//! - Markdown / HTML literals outside tool arguments are preserved as data.
//! - Once a tool argument JSON value begins, its bytes are consumed opaquely
//!   (respecting JSON strings and brace nesting) so embedded HTML, Markdown, or
//!   control tokens cannot close a call early or corrupt surrounding prose.
//! - Moonshot closers match the earliest `<|close|>call` / `<|close|>tools`
//!   and consume an optional `<|sep|>` only at that exact position.

use super::{DegradedCallFormat, ParsedDegradedCall};
use serde_json::{Value, json};
use std::ops::Range;
use uuid::Uuid;

const SECTION_BEGIN: &str = "<|tool_calls_section_begin|>";
const SECTION_END: &str = "<|tool_calls_section_end|>";
const CALL_BEGIN: &str = "<|tool_call_begin|>";
const ARG_BEGIN: &str = "<|tool_call_argument_begin|>";
const CALL_END: &str = "<|tool_call_end|>";

const OPEN_TOOLS: &str = "<|open|>tools<|sep|>";
const CLOSE_TOOLS_BARE: &str = "<|close|>tools";
const OPEN_CALL_PREFIX: &str = "<|open|>call";
const CLOSE_CALL_BARE: &str = "<|close|>call";
const SEP: &str = "<|sep|>";

const STREAM_OPENERS: [&str; 4] = [SECTION_BEGIN, CALL_BEGIN, OPEN_TOOLS, OPEN_CALL_PREFIX];

#[derive(Debug, Default)]
pub(super) struct KimiDecoded {
    pub calls: Vec<ParsedDegradedCall>,
    pub strip_ranges: Vec<Range<usize>>,
    pub has_unparseable_leak: bool,
}

fn in_literal(literals: &[Range<usize>], pos: usize) -> bool {
    literals
        .get(literals.partition_point(|range| range.end <= pos))
        .is_some_and(|range| range.contains(&pos))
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

fn is_valid_open_call_after(rest: &str) -> bool {
    rest.starts_with(SEP) || rest.chars().next().is_some_and(char::is_whitespace)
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

/// Strictly validate the entire Moonshot `<|open|>call ...` attribute header up
/// to its own `<|sep|>`. Rejects nested `<|` control tokens, duplicate/conflicting
/// `tool`/`name` attributes, unclosed quotes, and malformed trailing tokens.
fn parse_kimi_call_attributes(attrs: &str) -> Option<String> {
    if attrs.contains("<|") {
        return None;
    }
    let mut rest = attrs.trim();
    let mut selected_name: Option<String> = None;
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
            let trailing = &after_quote[end + 1..];
            if !trailing.is_empty() && !trailing.chars().next().is_some_and(char::is_whitespace) {
                return None;
            }
            rest = trailing.trim_start();
            val
        } else {
            let end = rest.find(char::is_whitespace).unwrap_or(rest.len());
            let val = &rest[..end];
            if val.is_empty() {
                return None;
            }
            rest = rest[end..].trim_start();
            val
        };
        if matches!(key, "tool" | "name") {
            let normalized = normalize_kimi_tool_name(value)?;
            if selected_name.is_some() {
                // Reject duplicate or conflicting tool/name attributes.
                return None;
            }
            selected_name = Some(normalized);
        }
    }
    selected_name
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

/// Incremental JSON value boundary tracker so tool-call JSON arguments are
/// consumed as opaque data (ignoring HTML tags, Markdown syntax, and Kimi
/// control tokens inside JSON strings) in both complete decoding and streaming.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum JsonArgState {
    #[default]
    AwaitingStart,
    InJson {
        depth: usize,
        in_string: bool,
        escaped: bool,
    },
    Done,
}

impl JsonArgState {
    /// Advance across `bytes`, returning the byte offset immediately after the
    /// opaque JSON value finishes (or immediately if the first non-whitespace
    /// byte is not `{` or `[`), or `None` if more bytes are needed.
    fn advance(&mut self, s: &str) -> Option<usize> {
        let bytes = s.as_bytes();
        let mut idx = 0;
        while idx < bytes.len() {
            match *self {
                Self::Done => return Some(idx),
                Self::AwaitingStart => {
                    let b = bytes[idx];
                    if b.is_ascii_whitespace() {
                        idx += 1;
                    } else if b == b'{' || b == b'[' {
                        *self = Self::InJson {
                            depth: 1,
                            in_string: false,
                            escaped: false,
                        };
                        idx += 1;
                    } else {
                        *self = Self::Done;
                        return Some(idx);
                    }
                }
                Self::InJson {
                    mut depth,
                    mut in_string,
                    mut escaped,
                } => {
                    let b = bytes[idx];
                    idx += 1;
                    if in_string {
                        if escaped {
                            escaped = false;
                        } else if b == b'\\' {
                            escaped = true;
                        } else if b == b'"' {
                            in_string = false;
                        }
                    } else {
                        match b {
                            b'"' => in_string = true,
                            b'{' | b'[' => depth += 1,
                            b'}' | b']' => {
                                depth -= 1;
                                if depth == 0 {
                                    *self = Self::Done;
                                    return Some(idx);
                                }
                            }
                            _ => {}
                        }
                    }
                    *self = Self::InJson {
                        depth,
                        in_string,
                        escaped,
                    };
                }
            }
        }
        None
    }
}

/// Find the earliest occurrence of `bare` (`<|close|>call` or `<|close|>tools`)
/// in `text[from..limit]`, consuming an immediately following `<|sep|>` only at
/// that exact position.
fn find_earliest_close_token(
    text: &str,
    bare: &str,
    from: usize,
    limit: usize,
) -> Option<(usize, usize)> {
    let limit = limit.min(text.len());
    let rel = text[from..limit].find(bare)?;
    let start = from + rel;
    let after_bare = start + bare.len();
    let end = if text[after_bare..limit].starts_with(SEP) {
        after_bare + SEP.len()
    } else {
        after_bare
    };
    Some((start, end))
}

/// Find the byte offset after an opaque JSON argument value starting at
/// `arg_start`, or `arg_start` if the argument does not begin with `{`/`[`, or
/// `None` if a `{`/`[` JSON value was truncated before closing.
fn scan_opaque_json_arg_end(text: &str, arg_start: usize) -> Option<usize> {
    let mut scanner = JsonArgState::AwaitingStart;
    scanner
        .advance(&text[arg_start..])
        .map(|rel| arg_start + rel)
}

#[derive(Debug)]
struct SingleCallParse {
    next_cursor: usize,
    call: Option<ParsedDegradedCall>,
    unparseable: bool,
}

/// Parse a single K2 `<|tool_call_begin|>...<|tool_call_argument_begin|>...<|tool_call_end|>`
/// starting at `start` (which already begins with `CALL_BEGIN`), consuming its
/// JSON arguments opaquely so embedded control tokens or HTML cannot break
/// boundaries.
fn parse_single_k2_call(text: &str, start: usize, in_section: bool) -> SingleCallParse {
    let after_begin = start + CALL_BEGIN.len();
    let next_section_end = if in_section {
        text[after_begin..]
            .find(SECTION_END)
            .map(|r| after_begin + r)
    } else {
        None
    };
    let next_nested_call = text[after_begin..]
        .find(CALL_BEGIN)
        .map(|r| after_begin + r);
    let arg_pos = text[after_begin..].find(ARG_BEGIN).map(|r| after_begin + r);
    let Some(arg_pos) = arg_pos else {
        return SingleCallParse {
            next_cursor: next_section_end.unwrap_or(text.len()),
            call: None,
            unparseable: true,
        };
    };
    if let Some(nested) = next_nested_call
        && nested < arg_pos
    {
        return SingleCallParse {
            next_cursor: nested,
            call: None,
            unparseable: true,
        };
    }
    if let Some(sec_end) = next_section_end
        && sec_end < arg_pos
    {
        return SingleCallParse {
            next_cursor: sec_end,
            call: None,
            unparseable: true,
        };
    }

    let raw_name = &text[after_begin..arg_pos];
    let after_arg = arg_pos + ARG_BEGIN.len();
    let Some(search_from) = scan_opaque_json_arg_end(text, after_arg) else {
        return SingleCallParse {
            next_cursor: text.len(),
            call: None,
            unparseable: true,
        };
    };
    let Some(end_rel) = text[search_from..].find(CALL_END) else {
        return SingleCallParse {
            next_cursor: if in_section {
                text[search_from..]
                    .find(SECTION_END)
                    .map(|r| search_from + r)
                    .unwrap_or(text.len())
            } else {
                text.len()
            },
            call: None,
            unparseable: true,
        };
    };
    let end_pos = search_from + end_rel;
    let call_end = end_pos + CALL_END.len();
    let raw_args = &text[after_arg..end_pos];
    if let (Some(name), Some(args)) = (
        normalize_kimi_tool_name(raw_name),
        parse_json_object_args(raw_args),
    ) {
        SingleCallParse {
            next_cursor: call_end,
            call: Some(ParsedDegradedCall {
                span: start..call_end,
                call: make_tool_call(name, args),
                explicit_dsml: true,
                format: DegradedCallFormat::KimiNative,
            }),
            unparseable: false,
        }
    } else {
        SingleCallParse {
            next_cursor: call_end,
            call: None,
            unparseable: true,
        }
    }
}

/// Parse a single Moonshot `<|open|>call ...<|sep|>...<|close|>call[<|sep|>]`
/// starting at `start` (which already begins with `OPEN_CALL_PREFIX`).
/// Rejects malformed/nested headers so one tool's arguments can never bind to
/// an earlier malformed header.
fn parse_single_open_call(text: &str, start: usize, in_tools: bool) -> SingleCallParse {
    let after_prefix = start + OPEN_CALL_PREFIX.len();
    let next_tools_close = if in_tools {
        find_earliest_close_token(text, CLOSE_TOOLS_BARE, after_prefix, text.len()).map(|(s, _)| s)
    } else {
        None
    };
    let next_nested_call = text[after_prefix..]
        .find(OPEN_CALL_PREFIX)
        .map(|r| after_prefix + r)
        .filter(|&pos| is_valid_open_call_after(&text[pos + OPEN_CALL_PREFIX.len()..]));
    let sep_pos = text[after_prefix..].find(SEP).map(|r| after_prefix + r);

    // If a nested `<|open|>call` appears before `<|sep|>`, this header is
    // malformed: stop before the nested opener so it is parsed independently
    // and never lends its payload to the malformed outer header.
    if let Some(nested) = next_nested_call
        && sep_pos.is_none_or(|sep| nested < sep)
    {
        return SingleCallParse {
            next_cursor: nested,
            call: None,
            unparseable: true,
        };
    }
    if let Some(close_tools) = next_tools_close
        && sep_pos.is_none_or(|sep| close_tools < sep)
    {
        return SingleCallParse {
            next_cursor: close_tools,
            call: None,
            unparseable: true,
        };
    }
    let Some(sep_pos) = sep_pos else {
        return SingleCallParse {
            next_cursor: text.len(),
            call: None,
            unparseable: true,
        };
    };

    let attrs = &text[after_prefix..sep_pos];
    let body_start = sep_pos + SEP.len();
    let Some(search_from) = scan_opaque_json_arg_end(text, body_start) else {
        return SingleCallParse {
            next_cursor: text.len(),
            call: None,
            unparseable: true,
        };
    };
    let Some((body_end, call_end)) =
        find_earliest_close_token(text, CLOSE_CALL_BARE, search_from, text.len())
    else {
        return SingleCallParse {
            next_cursor: if in_tools {
                find_earliest_close_token(text, CLOSE_TOOLS_BARE, search_from, text.len())
                    .map(|(s, _)| s)
                    .unwrap_or(text.len())
            } else {
                text.len()
            },
            call: None,
            unparseable: true,
        };
    };
    let raw_args = &text[body_start..body_end];
    if let (Some(name), Some(args)) = (
        parse_kimi_call_attributes(attrs),
        parse_json_object_args(raw_args),
    ) {
        SingleCallParse {
            next_cursor: call_end,
            call: Some(ParsedDegradedCall {
                span: start..call_end,
                call: make_tool_call(name, args),
                explicit_dsml: true,
                format: DegradedCallFormat::KimiNative,
            }),
            unparseable: false,
        }
    } else {
        SingleCallParse {
            next_cursor: call_end,
            call: None,
            unparseable: true,
        }
    }
}

/// Parse an entire K2 `<|tool_calls_section_begin|>...<|tool_calls_section_end|>`
/// envelope starting at `start`. Gaps between calls honor Markdown/HTML literal
/// ranges so fenced examples inside section markers produce no calls, while
/// each real call's JSON argument body is consumed opaquely.
fn parse_k2_section(text: &str, start: usize, out: &mut Vec<ParsedDegradedCall>) -> (usize, bool) {
    let mut cursor = start + SECTION_BEGIN.len();
    let mut count = 0usize;
    let mut unparseable = false;
    loop {
        let gap = &text[cursor..];
        let gap_literals = super::dsml::literal_ranges(gap);
        let next_call = find_outside_literals_in(gap, CALL_BEGIN, 0, gap.len(), &gap_literals)
            .map(|rel| cursor + rel);
        let next_end = find_outside_literals_in(gap, SECTION_END, 0, gap.len(), &gap_literals)
            .map(|rel| cursor + rel);

        match (next_call, next_end) {
            (Some(call_pos), Some(end_pos)) if call_pos < end_pos => {
                let parsed = parse_single_k2_call(text, call_pos, true);
                if let Some(call) = parsed.call {
                    out.push(call);
                    count += 1;
                }
                if parsed.unparseable {
                    unparseable = true;
                }
                if parsed.next_cursor <= call_pos {
                    return (text.len(), true);
                }
                cursor = parsed.next_cursor;
            }
            (_, Some(end_pos)) => {
                let span_end = end_pos + SECTION_END.len();
                return (span_end, count == 0 || unparseable);
            }
            (Some(call_pos), None) => {
                let parsed = parse_single_k2_call(text, call_pos, true);
                if let Some(call) = parsed.call {
                    out.push(call);
                    count += 1;
                }
                unparseable = true;
                if parsed.next_cursor <= call_pos {
                    return (text.len(), true);
                }
                cursor = parsed.next_cursor;
            }
            (None, None) => {
                return (text.len(), true);
            }
        }
    }
}

/// Parse an entire Moonshot `<|open|>tools<|sep|>...<|close|>tools[<|sep|>]`
/// envelope starting at `start`.
fn parse_open_tools_section(
    text: &str,
    start: usize,
    out: &mut Vec<ParsedDegradedCall>,
) -> (usize, bool) {
    let mut cursor = start + OPEN_TOOLS.len();
    let mut count = 0usize;
    let mut unparseable = false;
    loop {
        let gap = &text[cursor..];
        let gap_literals = super::dsml::literal_ranges(gap);
        let next_call = {
            let mut search = 0;
            let mut found = None;
            while let Some(rel) =
                find_outside_literals_in(gap, OPEN_CALL_PREFIX, search, gap.len(), &gap_literals)
            {
                let after = rel + OPEN_CALL_PREFIX.len();
                if is_valid_open_call_after(&gap[after..]) {
                    found = Some(cursor + rel);
                    break;
                }
                search = after;
            }
            found
        };
        let next_end = find_outside_literals_in(gap, CLOSE_TOOLS_BARE, 0, gap.len(), &gap_literals)
            .map(|rel| {
                let abs = cursor + rel;
                let after_bare = abs + CLOSE_TOOLS_BARE.len();
                let end = if text[after_bare..].starts_with(SEP) {
                    after_bare + SEP.len()
                } else {
                    after_bare
                };
                (abs, end)
            });

        match (next_call, next_end) {
            (Some(call_pos), Some((end_pos, _))) if call_pos < end_pos => {
                let parsed = parse_single_open_call(text, call_pos, true);
                if let Some(call) = parsed.call {
                    out.push(call);
                    count += 1;
                }
                if parsed.unparseable {
                    unparseable = true;
                }
                if parsed.next_cursor <= call_pos {
                    return (text.len(), true);
                }
                cursor = parsed.next_cursor;
            }
            (_, Some((_, span_end))) => {
                return (span_end, count == 0 || unparseable);
            }
            (Some(call_pos), None) => {
                let parsed = parse_single_open_call(text, call_pos, true);
                if let Some(call) = parsed.call {
                    out.push(call);
                    count += 1;
                }
                unparseable = true;
                if parsed.next_cursor <= call_pos {
                    return (text.len(), true);
                }
                cursor = parsed.next_cursor;
            }
            (None, None) => {
                return (text.len(), true);
            }
        }
    }
}

/// Find the earliest Kimi opener candidate in `text[from..]` (ignoring Markdown
/// literals, which the caller verifies via the outer `dsml::Lexer`).
fn find_next_raw_opener(text: &str, from: usize) -> Option<(usize, &'static str)> {
    let mut best: Option<(usize, &'static str)> = None;
    for opener in STREAM_OPENERS {
        let mut cursor = from;
        while let Some(rel) = text[cursor..].find(opener) {
            let pos = cursor + rel;
            if opener == OPEN_CALL_PREFIX {
                let after = pos + opener.len();
                if !is_valid_open_call_after(&text[after..]) {
                    cursor = after;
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

/// Decode all Kimi / Moonshot tool-call envelopes in `text` while keeping
/// surrounding Markdown/HTML literals and opaque tool JSON completely isolated:
/// - Bytes outside Kimi envelopes are checked by `dsml::Lexer` so fenced/inline
///   code and HTML `<pre>`/`<code>` examples are never decoded as calls.
/// - Once a Kimi envelope opens outside literals, its entire span (including
///   HTML tags, backticks, or control tokens inside JSON strings) is consumed
///   without ever exposing tool JSON to the outer Markdown/HTML lexer.
pub(super) fn decode(text: &str) -> KimiDecoded {
    let mut decoded = KimiDecoded::default();
    let mut sanitized_prefix = String::new();
    let mut cursor = 0usize;

    while let Some((opener_pos, opener)) = find_next_raw_opener(text, cursor) {
        // Check whether `opener_pos` sits inside a Markdown/HTML literal in the
        // sanitized view where all previously parsed Kimi envelopes (and their
        // opaque JSON arguments) have been removed.
        let check_offset = sanitized_prefix.len() + (opener_pos - cursor);
        let opener_is_literal = if sanitized_prefix.is_empty() && cursor == 0 {
            let literals = super::dsml::literal_ranges(text);
            in_literal(&literals, check_offset)
        } else {
            let mut probe = String::with_capacity(sanitized_prefix.len() + (text.len() - cursor));
            probe.push_str(&sanitized_prefix);
            probe.push_str(&text[cursor..]);
            let literals = super::dsml::literal_ranges(&probe);
            in_literal(&literals, check_offset)
        };
        let opener_end = opener_pos + opener.len();
        if opener_is_literal {
            sanitized_prefix.push_str(&text[cursor..opener_end]);
            cursor = opener_end;
            continue;
        }

        // Preserve prose before this envelope in `sanitized_prefix`, omitting
        // the envelope itself so HTML/Markdown inside tool JSON cannot pollute
        // subsequent calls or trailing prose.
        sanitized_prefix.push_str(&text[cursor..opener_pos]);

        let (span_end, has_leak) = match opener {
            SECTION_BEGIN => parse_k2_section(text, opener_pos, &mut decoded.calls),
            CALL_BEGIN => {
                let parsed = parse_single_k2_call(text, opener_pos, false);
                if let Some(call) = parsed.call {
                    decoded.calls.push(call);
                }
                (parsed.next_cursor, parsed.unparseable)
            }
            OPEN_TOOLS => parse_open_tools_section(text, opener_pos, &mut decoded.calls),
            OPEN_CALL_PREFIX => {
                let parsed = parse_single_open_call(text, opener_pos, false);
                if let Some(call) = parsed.call {
                    decoded.calls.push(call);
                }
                (parsed.next_cursor, parsed.unparseable)
            }
            _ => break,
        };

        decoded.strip_ranges.push(opener_pos..span_end);
        if has_leak {
            decoded.has_unparseable_leak = true;
        }
        cursor = span_end.max(opener_end);
    }

    decoded
}

pub(super) fn strip_for_display(text: &str) -> String {
    let decoded = decode(text);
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

// ─── Streaming Display Filter ───────────────────────────────────────────────

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum K2CallStreamPhase {
    Header,
    Args(JsonArgState),
    AfterArgs,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OpenCallStreamPhase {
    Header,
    Args(JsonArgState),
    AfterArgs,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StreamHiddenState {
    K2Section {
        in_call: Option<K2CallStreamPhase>,
    },
    SingleK2Call(K2CallStreamPhase),
    OpenTools {
        in_call: Option<OpenCallStreamPhase>,
    },
    SingleOpenCall(OpenCallStreamPhase),
}

/// Incremental display filter for Kimi / Moonshot native tool-call envelopes.
///
/// Outside a Kimi envelope, `push_non_literal` filters prose fragments emitted
/// by `dsml::Lexer`. The moment an opener activates hidden mode, the enclosing
/// `DsmlToolCallStreamFilter` routes raw bytes directly to `consume_hidden`
/// (bypassing `dsml::Lexer` completely) until the matching closer finishes so
/// HTML/Markdown/control tokens inside tool argument JSON never leak or corrupt
/// outer Markdown state.
#[derive(Debug, Default)]
pub(super) struct KimiStreamFilter {
    pending: String,
    hidden: Option<StreamHiddenState>,
}

impl KimiStreamFilter {
    pub(super) fn is_hidden(&self) -> bool {
        self.hidden.is_some()
    }

    /// Return the byte offset right after the earliest candidate Kimi opener in
    /// `chunk` (when not currently hidden), so `DsmlToolCallStreamFilter` can
    /// feed only up to the opener into `dsml::Lexer` and immediately switch to
    /// raw `consume_hidden` for the argument JSON that follows.
    pub(super) fn earliest_opener_split_in(&self, chunk: &str) -> Option<usize> {
        if self.hidden.is_some() {
            return None;
        }
        // Fast path: if neither pending tail nor chunk contains '<', no opener
        // can appear here.
        if !self.pending.contains('<') && !chunk.contains('<') {
            return None;
        }
        let mut combined = String::with_capacity(self.pending.len() + chunk.len());
        combined.push_str(&self.pending);
        combined.push_str(chunk);
        let (pos, opener, _) = find_stream_opener(&combined, false)?;
        let mut end_in_combined = pos + opener.len();
        if opener == OPEN_CALL_PREFIX {
            // Include the validating whitespace / `<|sep|>` byte if present.
            if combined[end_in_combined..].starts_with(SEP) {
                end_in_combined += SEP.len();
            } else if let Some(ch) = combined[end_in_combined..].chars().next() {
                end_in_combined += ch.len_utf8();
            }
        }
        let split = end_in_combined.saturating_sub(self.pending.len());
        (split > 0 && split <= chunk.len()).then_some(split)
    }

    /// Feed a non-literal fragment emitted by `dsml::Lexer` when not hidden.
    pub(super) fn push(&mut self, chunk: &str, finish: bool) -> String {
        self.pending.push_str(chunk);
        let mut visible = String::new();
        loop {
            if self.hidden.is_some() {
                let Some(_) = self.step_hidden(finish) else {
                    return visible;
                };
                continue;
            }
            if let Some((pos, opener, state)) = find_stream_opener(&self.pending, finish) {
                visible.push_str(&self.pending[..pos]);
                self.pending.drain(..pos + opener.len());
                self.hidden = Some(state);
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

    /// Consume raw bytes directly while `self.is_hidden()` is `true`, bypassing
    /// `dsml::Lexer`. Returns `Some(remainder)` when the Kimi envelope closes
    /// (leaving `self.is_hidden() == false`), or `None` if still inside the
    /// hidden envelope.
    pub(super) fn consume_hidden(&mut self, raw_chunk: &str, finish: bool) -> Option<String> {
        debug_assert!(self.hidden.is_some());
        self.pending.push_str(raw_chunk);
        self.step_hidden(finish)
    }

    /// Advance the hidden Kimi state machine over `self.pending`.
    /// Returns `Some(remainder)` when `self.hidden` transitions to `None`.
    fn step_hidden(&mut self, finish: bool) -> Option<String> {
        loop {
            let state = self.hidden?;
            match state {
                StreamHiddenState::K2Section { in_call } => match in_call {
                    None => {
                        let next_call = self.pending.find(CALL_BEGIN);
                        let next_end = self.pending.find(SECTION_END);
                        match (next_call, next_end) {
                            (Some(c), Some(e)) if c < e => {
                                self.pending.drain(..c + CALL_BEGIN.len());
                                self.hidden = Some(StreamHiddenState::K2Section {
                                    in_call: Some(K2CallStreamPhase::Header),
                                });
                            }
                            (_, Some(e)) => {
                                self.pending.drain(..e + SECTION_END.len());
                                self.hidden = None;
                                return Some(std::mem::take(&mut self.pending));
                            }
                            (Some(c), None) => {
                                self.pending.drain(..c + CALL_BEGIN.len());
                                self.hidden = Some(StreamHiddenState::K2Section {
                                    in_call: Some(K2CallStreamPhase::Header),
                                });
                            }
                            (None, None) => {
                                if finish {
                                    self.pending.clear();
                                    return None;
                                }
                                let keep = max_partial_suffix_len(
                                    &self.pending,
                                    &[CALL_BEGIN, SECTION_END],
                                );
                                let drop_len = self.pending.len().saturating_sub(keep);
                                if drop_len > 0 {
                                    self.pending.drain(..drop_len);
                                }
                                return None;
                            }
                        }
                    }
                    Some(phase) => {
                        let res = self.step_k2_call_phase(phase, true, finish);
                        match res {
                            CallStep::NeedMore => return None,
                            CallStep::Pause(next_phase) => {
                                self.hidden = Some(StreamHiddenState::K2Section {
                                    in_call: Some(next_phase),
                                });
                                return None;
                            }
                            CallStep::Updated(next_phase) => {
                                self.hidden = Some(StreamHiddenState::K2Section {
                                    in_call: Some(next_phase),
                                });
                            }
                            CallStep::CallClosed => {
                                self.hidden = Some(StreamHiddenState::K2Section { in_call: None });
                            }
                            CallStep::SectionClosed => {
                                self.hidden = None;
                                return Some(std::mem::take(&mut self.pending));
                            }
                        }
                    }
                },
                StreamHiddenState::SingleK2Call(phase) => {
                    match self.step_k2_call_phase(phase, false, finish) {
                        CallStep::NeedMore => return None,
                        CallStep::Pause(next_phase) => {
                            self.hidden = Some(StreamHiddenState::SingleK2Call(next_phase));
                            return None;
                        }
                        CallStep::Updated(next_phase) => {
                            self.hidden = Some(StreamHiddenState::SingleK2Call(next_phase));
                        }
                        CallStep::CallClosed | CallStep::SectionClosed => {
                            self.hidden = None;
                            return Some(std::mem::take(&mut self.pending));
                        }
                    }
                }
                StreamHiddenState::OpenTools { in_call } => match in_call {
                    None => {
                        let next_call = find_valid_open_call_stream(&self.pending, finish);
                        let next_end = self.pending.find(CLOSE_TOOLS_BARE);
                        match (next_call, next_end) {
                            (Some(c), Some(e)) if c < e => {
                                self.pending.drain(..c + OPEN_CALL_PREFIX.len());
                                self.hidden = Some(StreamHiddenState::OpenTools {
                                    in_call: Some(OpenCallStreamPhase::Header),
                                });
                            }
                            (_, Some(e)) => {
                                let after_bare = e + CLOSE_TOOLS_BARE.len();
                                let tail = &self.pending[after_bare..];
                                if !finish && tail.len() < SEP.len() && SEP.starts_with(tail) {
                                    // Wait to see whether `<|sep|>` immediately follows.
                                    self.pending.drain(..e);
                                    return None;
                                }
                                let end = if tail.starts_with(SEP) {
                                    after_bare + SEP.len()
                                } else {
                                    after_bare
                                };
                                self.pending.drain(..end);
                                self.hidden = None;
                                return Some(std::mem::take(&mut self.pending));
                            }
                            (Some(c), None) => {
                                self.pending.drain(..c + OPEN_CALL_PREFIX.len());
                                self.hidden = Some(StreamHiddenState::OpenTools {
                                    in_call: Some(OpenCallStreamPhase::Header),
                                });
                            }
                            (None, None) => {
                                if finish {
                                    self.pending.clear();
                                    return None;
                                }
                                let mut keep = max_partial_suffix_len(
                                    &self.pending,
                                    &[OPEN_CALL_PREFIX, CLOSE_TOOLS_BARE],
                                );
                                if self.pending.ends_with(OPEN_CALL_PREFIX) {
                                    keep = keep.max(OPEN_CALL_PREFIX.len());
                                }
                                let drop_len = self.pending.len().saturating_sub(keep);
                                if drop_len > 0 {
                                    self.pending.drain(..drop_len);
                                }
                                return None;
                            }
                        }
                    }
                    Some(phase) => match self.step_open_call_phase(phase, true, finish) {
                        CallStep::NeedMore => return None,
                        CallStep::Pause(next_phase) => {
                            self.hidden = Some(StreamHiddenState::OpenTools {
                                in_call: Some(next_phase),
                            });
                            return None;
                        }
                        CallStep::Updated(next_phase) => {
                            self.hidden = Some(StreamHiddenState::OpenTools {
                                in_call: Some(next_phase),
                            });
                        }
                        CallStep::CallClosed => {
                            self.hidden = Some(StreamHiddenState::OpenTools { in_call: None });
                        }
                        CallStep::SectionClosed => {
                            self.hidden = None;
                            return Some(std::mem::take(&mut self.pending));
                        }
                    },
                },
                StreamHiddenState::SingleOpenCall(phase) => {
                    match self.step_open_call_phase(phase, false, finish) {
                        CallStep::NeedMore => return None,
                        CallStep::Pause(next_phase) => {
                            self.hidden = Some(StreamHiddenState::SingleOpenCall(next_phase));
                            return None;
                        }
                        CallStep::Updated(next_phase) => {
                            self.hidden = Some(StreamHiddenState::SingleOpenCall(next_phase));
                        }
                        CallStep::CallClosed | CallStep::SectionClosed => {
                            self.hidden = None;
                            return Some(std::mem::take(&mut self.pending));
                        }
                    }
                }
            }
        }
    }

    fn step_k2_call_phase(
        &mut self,
        phase: K2CallStreamPhase,
        in_section: bool,
        finish: bool,
    ) -> CallStep<K2CallStreamPhase> {
        match phase {
            K2CallStreamPhase::Header => {
                let next_arg = self.pending.find(ARG_BEGIN);
                let next_sec = in_section.then(|| self.pending.find(SECTION_END)).flatten();
                match (next_arg, next_sec) {
                    (Some(a), Some(s)) if s < a => {
                        self.pending.drain(..s + SECTION_END.len());
                        CallStep::SectionClosed
                    }
                    (Some(a), _) => {
                        self.pending.drain(..a + ARG_BEGIN.len());
                        CallStep::Updated(K2CallStreamPhase::Args(JsonArgState::AwaitingStart))
                    }
                    (None, Some(s)) => {
                        self.pending.drain(..s + SECTION_END.len());
                        CallStep::SectionClosed
                    }
                    (None, None) => {
                        if finish {
                            self.pending.clear();
                            return CallStep::NeedMore;
                        }
                        let patterns: &[&str] = if in_section {
                            &[ARG_BEGIN, SECTION_END]
                        } else {
                            &[ARG_BEGIN]
                        };
                        let keep = max_partial_suffix_len(&self.pending, patterns);
                        let drop_len = self.pending.len().saturating_sub(keep);
                        if drop_len > 0 {
                            self.pending.drain(..drop_len);
                        }
                        CallStep::NeedMore
                    }
                }
            }
            K2CallStreamPhase::Args(mut json) => {
                if let Some(consumed) = json.advance(&self.pending) {
                    self.pending.drain(..consumed);
                    CallStep::Updated(K2CallStreamPhase::AfterArgs)
                } else {
                    self.pending.clear();
                    CallStep::Pause(K2CallStreamPhase::Args(json))
                }
            }
            K2CallStreamPhase::AfterArgs => {
                let next_end = self.pending.find(CALL_END);
                let next_sec = in_section.then(|| self.pending.find(SECTION_END)).flatten();
                match (next_end, next_sec) {
                    (Some(e), Some(s)) if s < e => {
                        self.pending.drain(..s + SECTION_END.len());
                        CallStep::SectionClosed
                    }
                    (Some(e), _) => {
                        self.pending.drain(..e + CALL_END.len());
                        CallStep::CallClosed
                    }
                    (None, Some(s)) => {
                        self.pending.drain(..s + SECTION_END.len());
                        CallStep::SectionClosed
                    }
                    (None, None) => {
                        if finish {
                            self.pending.clear();
                            return CallStep::NeedMore;
                        }
                        let patterns: &[&str] = if in_section {
                            &[CALL_END, SECTION_END]
                        } else {
                            &[CALL_END]
                        };
                        let keep = max_partial_suffix_len(&self.pending, patterns);
                        let drop_len = self.pending.len().saturating_sub(keep);
                        if drop_len > 0 {
                            self.pending.drain(..drop_len);
                        }
                        CallStep::NeedMore
                    }
                }
            }
        }
    }

    fn step_open_call_phase(
        &mut self,
        phase: OpenCallStreamPhase,
        in_tools: bool,
        finish: bool,
    ) -> CallStep<OpenCallStreamPhase> {
        match phase {
            OpenCallStreamPhase::Header => {
                let next_sep = self.pending.find(SEP);
                let next_nested = find_valid_open_call_stream(&self.pending, finish);
                let next_tools = in_tools
                    .then(|| self.pending.find(CLOSE_TOOLS_BARE))
                    .flatten();
                if let Some(n) = next_nested
                    && next_sep.is_none_or(|s| n < s)
                    && next_tools.is_none_or(|t| n < t)
                {
                    self.pending.drain(..n + OPEN_CALL_PREFIX.len());
                    return CallStep::Updated(OpenCallStreamPhase::Header);
                }
                if let Some(t) = next_tools
                    && next_sep.is_none_or(|s| t < s)
                {
                    let after_bare = t + CLOSE_TOOLS_BARE.len();
                    let tail = &self.pending[after_bare..];
                    if !finish && tail.len() < SEP.len() && SEP.starts_with(tail) {
                        self.pending.drain(..t);
                        return CallStep::NeedMore;
                    }
                    let end = if tail.starts_with(SEP) {
                        after_bare + SEP.len()
                    } else {
                        after_bare
                    };
                    self.pending.drain(..end);
                    return CallStep::SectionClosed;
                }
                if let Some(s) = next_sep {
                    self.pending.drain(..s + SEP.len());
                    return CallStep::Updated(OpenCallStreamPhase::Args(
                        JsonArgState::AwaitingStart,
                    ));
                }
                if finish {
                    self.pending.clear();
                    return CallStep::NeedMore;
                }
                let patterns: &[&str] = if in_tools {
                    &[SEP, OPEN_CALL_PREFIX, CLOSE_TOOLS_BARE]
                } else {
                    &[SEP, OPEN_CALL_PREFIX]
                };
                let mut keep = max_partial_suffix_len(&self.pending, patterns);
                if self.pending.ends_with(OPEN_CALL_PREFIX) {
                    keep = keep.max(OPEN_CALL_PREFIX.len());
                }
                let drop_len = self.pending.len().saturating_sub(keep);
                if drop_len > 0 {
                    self.pending.drain(..drop_len);
                }
                CallStep::NeedMore
            }
            OpenCallStreamPhase::Args(mut json) => {
                if let Some(consumed) = json.advance(&self.pending) {
                    self.pending.drain(..consumed);
                    CallStep::Updated(OpenCallStreamPhase::AfterArgs)
                } else {
                    self.pending.clear();
                    CallStep::Pause(OpenCallStreamPhase::Args(json))
                }
            }
            OpenCallStreamPhase::AfterArgs => {
                let next_close = self.pending.find(CLOSE_CALL_BARE);
                let next_tools = in_tools
                    .then(|| self.pending.find(CLOSE_TOOLS_BARE))
                    .flatten();
                match (next_close, next_tools) {
                    (Some(c), Some(t)) if t < c => {
                        let after_bare = t + CLOSE_TOOLS_BARE.len();
                        let tail = &self.pending[after_bare..];
                        if !finish && tail.len() < SEP.len() && SEP.starts_with(tail) {
                            self.pending.drain(..t);
                            return CallStep::NeedMore;
                        }
                        let end = if tail.starts_with(SEP) {
                            after_bare + SEP.len()
                        } else {
                            after_bare
                        };
                        self.pending.drain(..end);
                        CallStep::SectionClosed
                    }
                    (Some(c), _) => {
                        let after_bare = c + CLOSE_CALL_BARE.len();
                        let tail = &self.pending[after_bare..];
                        if !finish && tail.len() < SEP.len() && SEP.starts_with(tail) {
                            self.pending.drain(..c);
                            return CallStep::NeedMore;
                        }
                        let end = if tail.starts_with(SEP) {
                            after_bare + SEP.len()
                        } else {
                            after_bare
                        };
                        self.pending.drain(..end);
                        CallStep::CallClosed
                    }
                    (None, Some(t)) => {
                        let after_bare = t + CLOSE_TOOLS_BARE.len();
                        let tail = &self.pending[after_bare..];
                        if !finish && tail.len() < SEP.len() && SEP.starts_with(tail) {
                            self.pending.drain(..t);
                            return CallStep::NeedMore;
                        }
                        let end = if tail.starts_with(SEP) {
                            after_bare + SEP.len()
                        } else {
                            after_bare
                        };
                        self.pending.drain(..end);
                        CallStep::SectionClosed
                    }
                    (None, None) => {
                        if finish {
                            self.pending.clear();
                            return CallStep::NeedMore;
                        }
                        let patterns: &[&str] = if in_tools {
                            &[CLOSE_CALL_BARE, CLOSE_TOOLS_BARE]
                        } else {
                            &[CLOSE_CALL_BARE]
                        };
                        let keep = max_partial_suffix_len(&self.pending, patterns);
                        let drop_len = self.pending.len().saturating_sub(keep);
                        if drop_len > 0 {
                            self.pending.drain(..drop_len);
                        }
                        CallStep::NeedMore
                    }
                }
            }
        }
    }

    pub(super) fn flush_before_literal(&mut self) -> String {
        if self.hidden.is_some() {
            return String::new();
        }
        std::mem::take(&mut self.pending)
    }
}

enum CallStep<P> {
    NeedMore,
    Pause(P),
    Updated(P),
    CallClosed,
    SectionClosed,
}

fn find_valid_open_call_stream(text: &str, finish: bool) -> Option<usize> {
    let mut from = 0;
    while let Some(rel) = text[from..].find(OPEN_CALL_PREFIX) {
        let pos = from + rel;
        let after = pos + OPEN_CALL_PREFIX.len();
        let rest = &text[after..];
        if rest.is_empty() && !finish {
            return None;
        }
        if is_valid_open_call_after(rest) {
            return Some(pos);
        }
        from = after;
    }
    None
}

fn find_stream_opener(
    text: &str,
    finish: bool,
) -> Option<(usize, &'static str, StreamHiddenState)> {
    let mut best: Option<(usize, &'static str, StreamHiddenState)> = None;
    for (opener, state) in [
        (
            SECTION_BEGIN,
            StreamHiddenState::K2Section { in_call: None },
        ),
        (
            CALL_BEGIN,
            StreamHiddenState::SingleK2Call(K2CallStreamPhase::Header),
        ),
        (OPEN_TOOLS, StreamHiddenState::OpenTools { in_call: None }),
        (
            OPEN_CALL_PREFIX,
            StreamHiddenState::SingleOpenCall(OpenCallStreamPhase::Header),
        ),
    ] {
        let mut from = 0;
        while let Some(rel) = text[from..].find(opener) {
            let pos = from + rel;
            if opener == OPEN_CALL_PREFIX {
                let after = pos + opener.len();
                let rest = &text[after..];
                if rest.is_empty() && !finish {
                    break;
                }
                if !is_valid_open_call_after(rest) {
                    from = after;
                    continue;
                }
            }
            if best.is_none_or(|(best_pos, _, _)| pos < best_pos) {
                best = Some((pos, opener, state));
            }
            break;
        }
    }
    best
}

fn max_partial_opener_suffix_len(text: &str) -> usize {
    let max_opener = STREAM_OPENERS.iter().map(|s| s.len()).max().unwrap_or(0);
    let mut best = max_partial_suffix_len(text, &STREAM_OPENERS);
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
