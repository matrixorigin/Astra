//! Unified O(n) incremental recovery and streaming display filter for Kimi /
//! Moonshot native tool-call markup leaked into assistant text:
//!
//! - Kimi K2 section/call tokens:
//!   `<|tool_calls_section_begin|><|tool_call_begin|>functions.bash:0<|tool_call_argument_begin|>{"command":"ls"}<|tool_call_end|><|tool_calls_section_end|>`
//! - Moonshot `<|open|>tools<|sep|>` envelopes:
//!   `<|open|>tools<|sep|><|open|>call tool="bash"<|sep|>{"command":"ls"}<|close|>call<|sep|><|close|>tools<|sep|>`
//!
//! Both complete decoding (`decode`) and streaming display
//! (`DsmlToolCallStreamFilter`) run the exact same incremental state machine
//! (`KimiStreamEngine`):
//! - Markdown / HTML literals in outer prose AND in section gaps between calls
//!   are recognized incrementally via `dsml::Lexer` so fenced/inline examples
//!   never open or close real envelopes.
//! - Once a tool call opens, its header and JSON arguments bypass Markdown/HTML
//!   lexing completely and consume JSON opaquely (respecting JSON strings,
//!   escapes, and `{}`/`[]` nesting).
//! - Missing call closers are bounded by the next section closer or independent
//!   opener so a malformed call cannot swallow subsequent prose or sections.
//! - Every byte is scanned incrementally in O(n) with no suffix re-lexing.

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

const OPEN_CALL_WITH_SEP: &str = "<|open|>call<|sep|>";
const CLOSE_CALL_WITH_SEP: &str = "<|close|>call<|sep|>";
const CLOSE_TOOLS_WITH_SEP: &str = "<|close|>tools<|sep|>";

/// Maximum byte length of any token plus its validating separator/char.
const MAX_SEAM_HALF: usize = 40;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum KimiToken {
    SectionBegin,
    SectionEnd,
    CallBegin,
    ArgBegin,
    CallEnd,
    OpenTools,
    CloseToolsBare,
    OpenCallPrefix,
    CloseCallBare,
    Sep,
}

impl KimiToken {
    const fn as_str(self) -> &'static str {
        match self {
            Self::SectionBegin => SECTION_BEGIN,
            Self::SectionEnd => SECTION_END,
            Self::CallBegin => CALL_BEGIN,
            Self::ArgBegin => ARG_BEGIN,
            Self::CallEnd => CALL_END,
            Self::OpenTools => OPEN_TOOLS,
            Self::CloseToolsBare => CLOSE_TOOLS_BARE,
            Self::OpenCallPrefix => OPEN_CALL_PREFIX,
            Self::CloseCallBare => CLOSE_CALL_BARE,
            Self::Sep => SEP,
        }
    }

    const fn partial_pattern(self) -> &'static str {
        match self {
            Self::OpenCallPrefix => OPEN_CALL_WITH_SEP,
            Self::CloseCallBare => CLOSE_CALL_WITH_SEP,
            Self::CloseToolsBare => CLOSE_TOOLS_WITH_SEP,
            _ => self.as_str(),
        }
    }
}

const OUTER_OPENERS: &[KimiToken] = &[
    KimiToken::SectionBegin,
    KimiToken::CallBegin,
    KimiToken::OpenTools,
    KimiToken::OpenCallPrefix,
];

const K2_GAP_TOKENS: &[KimiToken] = &[
    KimiToken::CallBegin,
    KimiToken::SectionEnd,
    KimiToken::SectionBegin,
    KimiToken::OpenTools,
];

const OPEN_TOOLS_GAP_TOKENS: &[KimiToken] = &[
    KimiToken::OpenCallPrefix,
    KimiToken::CloseToolsBare,
    KimiToken::SectionBegin,
    KimiToken::OpenTools,
];

const K2_HEADER_SECTION_TOKENS: &[KimiToken] = &[
    KimiToken::ArgBegin,
    KimiToken::CallEnd,
    KimiToken::SectionEnd,
    KimiToken::CallBegin,
    KimiToken::SectionBegin,
    KimiToken::OpenTools,
    KimiToken::OpenCallPrefix,
];

const K2_HEADER_SINGLE_TOKENS: &[KimiToken] = &[
    KimiToken::ArgBegin,
    KimiToken::CallEnd,
    KimiToken::CallBegin,
    KimiToken::SectionBegin,
    KimiToken::OpenTools,
    KimiToken::OpenCallPrefix,
];

const K2_AFTER_ARGS_SECTION_TOKENS: &[KimiToken] = &[
    KimiToken::CallEnd,
    KimiToken::SectionEnd,
    KimiToken::CallBegin,
    KimiToken::SectionBegin,
    KimiToken::OpenTools,
    KimiToken::OpenCallPrefix,
];

const K2_AFTER_ARGS_SINGLE_TOKENS: &[KimiToken] = &[
    KimiToken::CallEnd,
    KimiToken::CallBegin,
    KimiToken::SectionBegin,
    KimiToken::OpenTools,
    KimiToken::OpenCallPrefix,
];

const OPEN_HEADER_TOOLS_TOKENS: &[KimiToken] = &[
    KimiToken::Sep,
    KimiToken::CloseCallBare,
    KimiToken::CloseToolsBare,
    KimiToken::OpenCallPrefix,
    KimiToken::OpenTools,
    KimiToken::SectionBegin,
    KimiToken::CallBegin,
];

const OPEN_HEADER_SINGLE_TOKENS: &[KimiToken] = &[
    KimiToken::Sep,
    KimiToken::CloseCallBare,
    KimiToken::OpenCallPrefix,
    KimiToken::OpenTools,
    KimiToken::SectionBegin,
    KimiToken::CallBegin,
];

const OPEN_AFTER_ARGS_TOOLS_TOKENS: &[KimiToken] = &[
    KimiToken::CloseCallBare,
    KimiToken::CloseToolsBare,
    KimiToken::OpenCallPrefix,
    KimiToken::OpenTools,
    KimiToken::SectionBegin,
    KimiToken::CallBegin,
];

const OPEN_AFTER_ARGS_SINGLE_TOKENS: &[KimiToken] = &[
    KimiToken::CloseCallBare,
    KimiToken::OpenCallPrefix,
    KimiToken::OpenTools,
    KimiToken::SectionBegin,
    KimiToken::CallBegin,
];

#[derive(Debug, Default)]
pub(super) struct KimiDecoded {
    pub calls: Vec<ParsedDegradedCall>,
    pub strip_ranges: Vec<Range<usize>>,
    pub has_unparseable_leak: bool,
    pub visible_text: String,
    pub visible_literals: Vec<Range<usize>>,
}

fn is_valid_open_call_after(rest: &str) -> bool {
    rest.starts_with(SEP) || rest.chars().next().is_some_and(char::is_whitespace)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TokenMatch {
    Found {
        pos: usize,
        token: KimiToken,
        len: usize,
    },
    WaitAt(usize),
    None,
}

/// Single-pass O(distance-to-match) scanner for any allowed Kimi token,
/// leveraging the fact that every Kimi / Moonshot marker starts with `"<|"`.
fn find_next_token(text: &str, from: usize, allowed: &[KimiToken], finish: bool) -> TokenMatch {
    let mut cursor = from;
    while let Some(rel) = text[cursor..].find("<|") {
        let pos = cursor + rel;
        let tail = &text[pos..];
        for &tok in allowed {
            let pat = tok.as_str();
            if let Some(after) = tail.strip_prefix(pat) {
                match tok {
                    KimiToken::OpenCallPrefix => {
                        if !finish && after.len() < SEP.len() && SEP.starts_with(after) {
                            return TokenMatch::WaitAt(pos);
                        }
                        if !is_valid_open_call_after(after) {
                            continue;
                        }
                        return TokenMatch::Found {
                            pos,
                            token: tok,
                            len: pat.len(),
                        };
                    }
                    KimiToken::CloseCallBare | KimiToken::CloseToolsBare => {
                        if !finish && after.len() < SEP.len() && SEP.starts_with(after) {
                            return TokenMatch::WaitAt(pos);
                        }
                        let len = if after.starts_with(SEP) {
                            pat.len() + SEP.len()
                        } else {
                            pat.len()
                        };
                        return TokenMatch::Found {
                            pos,
                            token: tok,
                            len,
                        };
                    }
                    _ => {
                        return TokenMatch::Found {
                            pos,
                            token: tok,
                            len: pat.len(),
                        };
                    }
                }
            }
        }
        cursor = pos + 2;
    }
    TokenMatch::None
}

fn max_partial_suffix_len(text: &str, allowed: &[KimiToken]) -> usize {
    let max_len = allowed
        .iter()
        .map(|tok| tok.partial_pattern().len().saturating_sub(1))
        .max()
        .unwrap_or(0)
        .min(text.len());
    let start_floor = text.len().saturating_sub(max_len);
    for (idx, _) in text.char_indices() {
        if idx < start_floor {
            continue;
        }
        let tail = &text[idx..];
        if allowed
            .iter()
            .any(|tok| tok.partial_pattern().starts_with(tail))
        {
            return tail.len();
        }
    }
    0
}

fn tail_slice_max_bytes(s: &str, max_bytes: usize) -> &str {
    if s.len() <= max_bytes {
        return s;
    }
    let mut start = s.len() - max_bytes;
    while start < s.len() && !s.is_char_boundary(start) {
        start += 1;
    }
    &s[start..]
}

fn head_slice_max_bytes(s: &str, max_bytes: usize) -> &str {
    if s.len() <= max_bytes {
        return s;
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

/// Return the earliest split byte offset in `chunk` immediately after a
/// candidate token in `allowed` (checking a bounded O(1) seam across
/// `pending + lexer_tail + chunk` first, then scanning `chunk` in-place with
/// zero allocation).
fn earliest_split_for_lexer(
    pending: &str,
    lexer_tail: &str,
    chunk: &str,
    allowed: &[KimiToken],
) -> Option<usize> {
    if chunk.is_empty() {
        return None;
    }
    if !pending.contains('<') && !lexer_tail.contains('<') && !chunk.contains('<') {
        return None;
    }

    // 1. Check bounded seam across `(pending + lexer_tail)` and start of `chunk`.
    if !pending.is_empty() || !lexer_tail.is_empty() {
        let combined_prefix_len = pending.len() + lexer_tail.len();
        let mut seam = String::with_capacity(MAX_SEAM_HALF * 2);
        if combined_prefix_len <= MAX_SEAM_HALF {
            seam.push_str(pending);
            seam.push_str(lexer_tail);
        } else if lexer_tail.len() >= MAX_SEAM_HALF {
            seam.push_str(tail_slice_max_bytes(lexer_tail, MAX_SEAM_HALF));
        } else {
            let need_from_pending = MAX_SEAM_HALF - lexer_tail.len();
            seam.push_str(tail_slice_max_bytes(pending, need_from_pending));
            seam.push_str(lexer_tail);
        }
        let seam_prefix_len = seam.len();
        seam.push_str(head_slice_max_bytes(chunk, MAX_SEAM_HALF));

        if let TokenMatch::Found { pos, token, len } = find_next_token(&seam, 0, allowed, false) {
            let mut end_in_seam = pos + len;
            if token == KimiToken::OpenCallPrefix {
                if seam[end_in_seam..].starts_with(SEP) {
                    end_in_seam += SEP.len();
                } else if let Some(ch) = seam[end_in_seam..].chars().next() {
                    end_in_seam += ch.len_utf8();
                }
            }
            if end_in_seam > seam_prefix_len {
                let split = end_in_seam - seam_prefix_len;
                if split > 0 && split <= chunk.len() && chunk.is_char_boundary(split) {
                    return Some(split);
                }
            }
        }
    }

    // 2. Scan `chunk` in-place (zero allocation, stops at the first match).
    if let TokenMatch::Found { pos, token, len } = find_next_token(chunk, 0, allowed, false) {
        let mut end = pos + len;
        if token == KimiToken::OpenCallPrefix {
            if chunk[end..].starts_with(SEP) {
                end += SEP.len();
            } else if let Some(ch) = chunk[end..].chars().next() {
                end += ch.len_utf8();
            }
        }
        return (end > 0 && end <= chunk.len()).then_some(end);
    }

    None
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
    /// Advance across `s`, returning the byte offset immediately after the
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CallPhase {
    Header,
    Args(JsonArgState),
    AfterArgs,
}

#[derive(Debug)]
struct ActiveCall {
    call_start: usize,
    phase: CallPhase,
    header_buf: String,
    args_buf: String,
}

impl ActiveCall {
    fn new(call_start: usize) -> Self {
        Self {
            call_start,
            phase: CallPhase::Header,
            header_buf: String::new(),
            args_buf: String::new(),
        }
    }
}

#[derive(Debug)]
struct SectionGapState {
    lexer: super::dsml::Lexer,
    pending: String,
    emitted_offset: usize,
    pending_offset: usize,
}

impl SectionGapState {
    fn new(start_offset: usize) -> Self {
        Self {
            lexer: super::dsml::Lexer::default(),
            pending: String::new(),
            emitted_offset: start_offset,
            pending_offset: start_offset,
        }
    }
}

#[derive(Debug)]
enum HiddenKind {
    K2Section {
        gap: SectionGapState,
        valid_calls: usize,
        unparseable: bool,
        in_call: Option<ActiveCall>,
    },
    SingleK2Call {
        call: ActiveCall,
        unparseable: bool,
    },
    OpenTools {
        gap: SectionGapState,
        valid_calls: usize,
        unparseable: bool,
        in_call: Option<ActiveCall>,
    },
    SingleOpenCall {
        call: ActiveCall,
        unparseable: bool,
    },
}

#[derive(Debug)]
struct HiddenEnvelope {
    envelope_start: usize,
    cursor_offset: usize,
    call_pending: String,
    kind: HiddenKind,
}

enum CallOutcome {
    NeedMore,
    ClosedClean {
        call_span: Range<usize>,
        header: String,
        args: String,
        end_offset: usize,
    },
    ClosedMalformed {
        end_offset: usize,
    },
    RestartInSection {
        next_call_start: usize,
    },
    SectionClosed {
        end_offset: usize,
    },
    BoundaryToOuter {
        boundary_offset: usize,
        remainder: String,
    },
}

/// Unified incremental Kimi + DSML engine shared by `DsmlToolCallStreamFilter`
/// (streaming) and `kimi::decode` (complete recovery, stripping, validation).
#[derive(Debug)]
pub(super) struct KimiStreamEngine {
    collect_calls: bool,
    outer_lexer: super::dsml::Lexer,
    outer_pending: String,
    outer_emitted_offset: usize,
    outer_pending_offset: usize,
    hidden: Option<HiddenEnvelope>,
    decoded: KimiDecoded,
}

impl KimiStreamEngine {
    pub(super) fn new_streaming() -> Self {
        Self {
            collect_calls: false,
            outer_lexer: super::dsml::Lexer::new_streaming(),
            outer_pending: String::new(),
            outer_emitted_offset: 0,
            outer_pending_offset: 0,
            hidden: None,
            decoded: KimiDecoded::default(),
        }
    }

    fn new_decoder() -> Self {
        Self {
            collect_calls: true,
            outer_lexer: super::dsml::Lexer::default(),
            outer_pending: String::new(),
            outer_emitted_offset: 0,
            outer_pending_offset: 0,
            hidden: None,
            decoded: KimiDecoded::default(),
        }
    }

    pub(super) fn push(&mut self, chunk: &str, finish: bool) -> String {
        let mut visible_out = String::new();
        self.drive_slice(chunk, finish, &mut visible_out);
        visible_out
    }

    fn emit_visible(&mut self, text: &str, literal: bool, visible_out: &mut String) {
        if text.is_empty() {
            return;
        }
        if self.collect_calls {
            let start = self.decoded.visible_text.len();
            self.decoded.visible_text.push_str(text);
            let end = self.decoded.visible_text.len();
            if literal {
                if let Some(last) = self.decoded.visible_literals.last_mut()
                    && last.end == start
                {
                    last.end = end;
                } else {
                    self.decoded.visible_literals.push(start..end);
                }
            }
        } else {
            visible_out.push_str(text);
        }
    }

    fn drive_slice(&mut self, mut remaining: &str, finish: bool, visible_out: &mut String) {
        loop {
            if self.hidden.is_some() {
                if let Some((span_end, after_hidden)) = self.consume_hidden(remaining, finish) {
                    self.outer_emitted_offset = span_end;
                    if after_hidden.is_empty() && !finish {
                        return;
                    }
                    self.drive_slice(&after_hidden, finish, visible_out);
                    return;
                }
                return;
            }

            if !remaining.is_empty()
                && !self.outer_lexer.is_in_hidden_dsml()
                && let Some(split) = earliest_split_for_lexer(
                    &self.outer_pending,
                    self.outer_lexer.buffered_tail(),
                    remaining,
                    OUTER_OPENERS,
                )
            {
                let (head, tail) = remaining.split_at(split);
                self.feed_outer_lexer(head, false, visible_out);
                remaining = tail;
                continue;
            }

            self.feed_outer_lexer(remaining, finish, visible_out);
            return;
        }
    }

    fn feed_outer_lexer(&mut self, chunk: &str, finish: bool, visible_out: &mut String) {
        let pieces = self.outer_lexer.push_pieces(chunk, finish);
        let mut deferred_after_hidden: Option<(usize, String)> = None;

        for piece in pieces {
            let piece_start = self.outer_emitted_offset;
            self.outer_emitted_offset += piece.text.len();

            if let Some((_, buf)) = deferred_after_hidden.as_mut() {
                buf.push_str(&piece.text);
                continue;
            }

            if self.hidden.is_some() {
                if let Some((span_end, rem)) = self.consume_hidden(&piece.text, false) {
                    deferred_after_hidden = Some((span_end, rem));
                }
                continue;
            }

            if !piece.visible {
                let flushed = std::mem::take(&mut self.outer_pending);
                self.emit_visible(&flushed, false, visible_out);
                continue;
            }

            if piece.literal {
                let flushed = std::mem::take(&mut self.outer_pending);
                self.emit_visible(&flushed, false, visible_out);
                self.emit_visible(&piece.text, true, visible_out);
                continue;
            }

            if self.outer_pending.is_empty() {
                self.outer_pending_offset = piece_start;
            }
            self.outer_pending.push_str(&piece.text);
            self.drain_outer_pending(false, visible_out);
        }

        if let Some((span_end, rem)) = deferred_after_hidden {
            self.outer_emitted_offset = span_end;
            self.drive_slice(&rem, finish, visible_out);
            return;
        }

        if finish {
            if self.hidden.is_some() {
                if let Some((span_end, rem)) = self.consume_hidden("", true) {
                    self.outer_emitted_offset = span_end;
                    self.drive_slice(&rem, true, visible_out);
                }
            } else {
                self.drain_outer_pending(true, visible_out);
            }
        }
    }

    fn drain_outer_pending(&mut self, finish: bool, visible_out: &mut String) {
        loop {
            if self.hidden.is_some() {
                if let Some((span_end, after_hidden)) = self.consume_hidden("", finish) {
                    self.outer_pending = after_hidden;
                    self.outer_pending_offset = span_end;
                    continue;
                }
                return;
            }

            match find_next_token(&self.outer_pending, 0, OUTER_OPENERS, finish) {
                TokenMatch::Found { pos, token, len } => {
                    if pos > 0 {
                        let prefix = self.outer_pending[..pos].to_owned();
                        self.emit_visible(&prefix, false, visible_out);
                    }
                    let envelope_start = self.outer_pending_offset + pos;
                    let after_opener_offset = envelope_start + len;
                    let tail = self.outer_pending.split_off(pos + len);
                    self.outer_pending.clear();
                    self.enter_hidden(envelope_start, after_opener_offset, token, tail);
                    continue;
                }
                TokenMatch::WaitAt(pos) => {
                    if pos > 0 {
                        let prefix = self.outer_pending[..pos].to_owned();
                        self.emit_visible(&prefix, false, visible_out);
                        self.outer_pending.drain(..pos);
                        self.outer_pending_offset += pos;
                    }
                    return;
                }
                TokenMatch::None => {
                    if finish {
                        let flushed = std::mem::take(&mut self.outer_pending);
                        self.emit_visible(&flushed, false, visible_out);
                        return;
                    }
                    let keep = max_partial_suffix_len(&self.outer_pending, OUTER_OPENERS);
                    let flush_len = self.outer_pending.len().saturating_sub(keep);
                    if flush_len > 0 {
                        let prefix = self.outer_pending[..flush_len].to_owned();
                        self.emit_visible(&prefix, false, visible_out);
                        self.outer_pending.drain(..flush_len);
                        self.outer_pending_offset += flush_len;
                    }
                    return;
                }
            }
        }
    }

    fn enter_hidden(
        &mut self,
        envelope_start: usize,
        after_opener_offset: usize,
        token: KimiToken,
        initial_tail: String,
    ) {
        let kind = match token {
            KimiToken::SectionBegin => HiddenKind::K2Section {
                gap: SectionGapState::new(after_opener_offset),
                valid_calls: 0,
                unparseable: false,
                in_call: None,
            },
            KimiToken::CallBegin => HiddenKind::SingleK2Call {
                call: ActiveCall::new(envelope_start),
                unparseable: false,
            },
            KimiToken::OpenTools => HiddenKind::OpenTools {
                gap: SectionGapState::new(after_opener_offset),
                valid_calls: 0,
                unparseable: false,
                in_call: None,
            },
            KimiToken::OpenCallPrefix => HiddenKind::SingleOpenCall {
                call: ActiveCall::new(envelope_start),
                unparseable: false,
            },
            _ => unreachable!("enter_hidden only called for outer openers"),
        };
        self.hidden = Some(HiddenEnvelope {
            envelope_start,
            cursor_offset: after_opener_offset,
            call_pending: initial_tail,
            kind,
        });
    }

    fn record_closed_envelope(
        &mut self,
        envelope_start: usize,
        span_end: usize,
        unparseable: bool,
    ) {
        if self.collect_calls {
            self.decoded.strip_ranges.push(envelope_start..span_end);
            if unparseable {
                self.decoded.has_unparseable_leak = true;
            }
        }
    }

    fn maybe_record_k2_call(&mut self, span: Range<usize>, header: &str, args: &str) -> bool {
        if !self.collect_calls {
            return true;
        }
        if let (Some(name), Some(parsed_args)) = (
            normalize_kimi_tool_name(header),
            parse_json_object_args(args),
        ) {
            self.decoded.calls.push(ParsedDegradedCall {
                span,
                call: make_tool_call(name, parsed_args),
                explicit_dsml: true,
                format: DegradedCallFormat::KimiNative,
            });
            true
        } else {
            false
        }
    }

    fn maybe_record_open_call(&mut self, span: Range<usize>, header: &str, args: &str) -> bool {
        if !self.collect_calls {
            return true;
        }
        if let (Some(name), Some(parsed_args)) = (
            parse_kimi_call_attributes(header),
            parse_json_object_args(args),
        ) {
            self.decoded.calls.push(ParsedDegradedCall {
                span,
                call: make_tool_call(name, parsed_args),
                explicit_dsml: true,
                format: DegradedCallFormat::KimiNative,
            });
            true
        } else {
            false
        }
    }

    /// Consume raw bytes while inside a hidden Kimi envelope.
    /// Returns `Some((span_end, remainder))` when the envelope closes.
    fn consume_hidden(&mut self, raw_chunk: &str, finish: bool) -> Option<(usize, String)> {
        let mut env = self.hidden.take()?;
        if !raw_chunk.is_empty() {
            env.call_pending.push_str(raw_chunk);
        }

        loop {
            match &mut env.kind {
                HiddenKind::K2Section {
                    gap,
                    valid_calls,
                    unparseable,
                    in_call,
                } => {
                    if let Some(call) = in_call.as_mut() {
                        match step_k2_call(
                            call,
                            &mut env.call_pending,
                            &mut env.cursor_offset,
                            true,
                            self.collect_calls,
                            finish,
                        ) {
                            CallOutcome::NeedMore => {
                                if finish {
                                    *unparseable = true;
                                    let end = env.cursor_offset + env.call_pending.len();
                                    env.call_pending.clear();
                                    self.record_closed_envelope(env.envelope_start, end, true);
                                    return None;
                                }
                                self.hidden = Some(env);
                                return None;
                            }
                            CallOutcome::ClosedClean {
                                call_span,
                                header,
                                args,
                                end_offset,
                            } => {
                                if self.maybe_record_k2_call(call_span, &header, &args) {
                                    *valid_calls += 1;
                                } else {
                                    *unparseable = true;
                                }
                                *in_call = None;
                                *gap = SectionGapState::new(end_offset);
                                continue;
                            }
                            CallOutcome::ClosedMalformed { end_offset } => {
                                *unparseable = true;
                                *in_call = None;
                                *gap = SectionGapState::new(end_offset);
                                continue;
                            }
                            CallOutcome::RestartInSection { next_call_start } => {
                                *unparseable = true;
                                *in_call = Some(ActiveCall::new(next_call_start));
                                continue;
                            }
                            CallOutcome::SectionClosed { end_offset } => {
                                *unparseable = true;
                                let rem = std::mem::take(&mut env.call_pending);
                                self.record_closed_envelope(env.envelope_start, end_offset, true);
                                return Some((end_offset, rem));
                            }
                            CallOutcome::BoundaryToOuter {
                                boundary_offset,
                                remainder,
                            } => {
                                *unparseable = true;
                                self.record_closed_envelope(
                                    env.envelope_start,
                                    boundary_offset,
                                    true,
                                );
                                return Some((boundary_offset, remainder));
                            }
                        }
                    } else {
                        let raw_for_gap = std::mem::take(&mut env.call_pending);
                        match step_section_gap(
                            gap,
                            &raw_for_gap,
                            K2_GAP_TOKENS,
                            KimiToken::CallBegin,
                            KimiToken::SectionEnd,
                            finish,
                        ) {
                            GapOutcome::NeedMore => {
                                if finish {
                                    let end = gap.emitted_offset;
                                    self.record_closed_envelope(env.envelope_start, end, true);
                                    return None;
                                }
                                self.hidden = Some(env);
                                return None;
                            }
                            GapOutcome::StartCall {
                                call_start,
                                after_opener_offset,
                                remainder,
                            } => {
                                *in_call = Some(ActiveCall::new(call_start));
                                env.cursor_offset = after_opener_offset;
                                env.call_pending = remainder;
                                continue;
                            }
                            GapOutcome::CloseSection {
                                end_offset,
                                remainder,
                            } => {
                                let has_leak = *valid_calls == 0 || *unparseable;
                                self.record_closed_envelope(
                                    env.envelope_start,
                                    end_offset,
                                    has_leak,
                                );
                                return Some((end_offset, remainder));
                            }
                            GapOutcome::OuterOpener {
                                boundary_offset,
                                remainder,
                            } => {
                                self.record_closed_envelope(
                                    env.envelope_start,
                                    boundary_offset,
                                    true,
                                );
                                return Some((boundary_offset, remainder));
                            }
                        }
                    }
                }
                HiddenKind::SingleK2Call { call, unparseable } => {
                    match step_k2_call(
                        call,
                        &mut env.call_pending,
                        &mut env.cursor_offset,
                        false,
                        self.collect_calls,
                        finish,
                    ) {
                        CallOutcome::NeedMore => {
                            if finish {
                                let end = env.cursor_offset + env.call_pending.len();
                                env.call_pending.clear();
                                self.record_closed_envelope(env.envelope_start, end, true);
                                return None;
                            }
                            self.hidden = Some(env);
                            return None;
                        }
                        CallOutcome::ClosedClean {
                            call_span,
                            header,
                            args,
                            end_offset,
                        } => {
                            let ok = self.maybe_record_k2_call(call_span, &header, &args);
                            let rem = std::mem::take(&mut env.call_pending);
                            self.record_closed_envelope(
                                env.envelope_start,
                                end_offset,
                                !ok || *unparseable,
                            );
                            return Some((end_offset, rem));
                        }
                        CallOutcome::ClosedMalformed { end_offset }
                        | CallOutcome::SectionClosed { end_offset } => {
                            let rem = std::mem::take(&mut env.call_pending);
                            self.record_closed_envelope(env.envelope_start, end_offset, true);
                            return Some((end_offset, rem));
                        }
                        CallOutcome::BoundaryToOuter {
                            boundary_offset,
                            remainder,
                        } => {
                            self.record_closed_envelope(env.envelope_start, boundary_offset, true);
                            return Some((boundary_offset, remainder));
                        }
                        CallOutcome::RestartInSection { .. } => {
                            unreachable!("single K2 call does not restart in section")
                        }
                    }
                }
                HiddenKind::OpenTools {
                    gap,
                    valid_calls,
                    unparseable,
                    in_call,
                } => {
                    if let Some(call) = in_call.as_mut() {
                        match step_open_call(
                            call,
                            &mut env.call_pending,
                            &mut env.cursor_offset,
                            true,
                            self.collect_calls,
                            finish,
                        ) {
                            CallOutcome::NeedMore => {
                                if finish {
                                    *unparseable = true;
                                    let end = env.cursor_offset + env.call_pending.len();
                                    env.call_pending.clear();
                                    self.record_closed_envelope(env.envelope_start, end, true);
                                    return None;
                                }
                                self.hidden = Some(env);
                                return None;
                            }
                            CallOutcome::ClosedClean {
                                call_span,
                                header,
                                args,
                                end_offset,
                            } => {
                                if self.maybe_record_open_call(call_span, &header, &args) {
                                    *valid_calls += 1;
                                } else {
                                    *unparseable = true;
                                }
                                *in_call = None;
                                *gap = SectionGapState::new(end_offset);
                                continue;
                            }
                            CallOutcome::ClosedMalformed { end_offset } => {
                                *unparseable = true;
                                *in_call = None;
                                *gap = SectionGapState::new(end_offset);
                                continue;
                            }
                            CallOutcome::RestartInSection { next_call_start } => {
                                *unparseable = true;
                                *in_call = Some(ActiveCall::new(next_call_start));
                                continue;
                            }
                            CallOutcome::SectionClosed { end_offset } => {
                                *unparseable = true;
                                let rem = std::mem::take(&mut env.call_pending);
                                self.record_closed_envelope(env.envelope_start, end_offset, true);
                                return Some((end_offset, rem));
                            }
                            CallOutcome::BoundaryToOuter {
                                boundary_offset,
                                remainder,
                            } => {
                                *unparseable = true;
                                self.record_closed_envelope(
                                    env.envelope_start,
                                    boundary_offset,
                                    true,
                                );
                                return Some((boundary_offset, remainder));
                            }
                        }
                    } else {
                        let raw_for_gap = std::mem::take(&mut env.call_pending);
                        match step_section_gap(
                            gap,
                            &raw_for_gap,
                            OPEN_TOOLS_GAP_TOKENS,
                            KimiToken::OpenCallPrefix,
                            KimiToken::CloseToolsBare,
                            finish,
                        ) {
                            GapOutcome::NeedMore => {
                                if finish {
                                    let end = gap.emitted_offset;
                                    self.record_closed_envelope(env.envelope_start, end, true);
                                    return None;
                                }
                                self.hidden = Some(env);
                                return None;
                            }
                            GapOutcome::StartCall {
                                call_start,
                                after_opener_offset,
                                remainder,
                            } => {
                                *in_call = Some(ActiveCall::new(call_start));
                                env.cursor_offset = after_opener_offset;
                                env.call_pending = remainder;
                                continue;
                            }
                            GapOutcome::CloseSection {
                                end_offset,
                                remainder,
                            } => {
                                let has_leak = *valid_calls == 0 || *unparseable;
                                self.record_closed_envelope(
                                    env.envelope_start,
                                    end_offset,
                                    has_leak,
                                );
                                return Some((end_offset, remainder));
                            }
                            GapOutcome::OuterOpener {
                                boundary_offset,
                                remainder,
                            } => {
                                self.record_closed_envelope(
                                    env.envelope_start,
                                    boundary_offset,
                                    true,
                                );
                                return Some((boundary_offset, remainder));
                            }
                        }
                    }
                }
                HiddenKind::SingleOpenCall { call, unparseable } => {
                    match step_open_call(
                        call,
                        &mut env.call_pending,
                        &mut env.cursor_offset,
                        false,
                        self.collect_calls,
                        finish,
                    ) {
                        CallOutcome::NeedMore => {
                            if finish {
                                let end = env.cursor_offset + env.call_pending.len();
                                env.call_pending.clear();
                                self.record_closed_envelope(env.envelope_start, end, true);
                                return None;
                            }
                            self.hidden = Some(env);
                            return None;
                        }
                        CallOutcome::ClosedClean {
                            call_span,
                            header,
                            args,
                            end_offset,
                        } => {
                            let ok = self.maybe_record_open_call(call_span, &header, &args);
                            let rem = std::mem::take(&mut env.call_pending);
                            self.record_closed_envelope(
                                env.envelope_start,
                                end_offset,
                                !ok || *unparseable,
                            );
                            return Some((end_offset, rem));
                        }
                        CallOutcome::ClosedMalformed { end_offset }
                        | CallOutcome::SectionClosed { end_offset } => {
                            let rem = std::mem::take(&mut env.call_pending);
                            self.record_closed_envelope(env.envelope_start, end_offset, true);
                            return Some((end_offset, rem));
                        }
                        CallOutcome::BoundaryToOuter {
                            boundary_offset,
                            remainder,
                        } => {
                            self.record_closed_envelope(env.envelope_start, boundary_offset, true);
                            return Some((boundary_offset, remainder));
                        }
                        CallOutcome::RestartInSection { .. } => {
                            unreachable!("single Open call does not restart in section")
                        }
                    }
                }
            }
        }
    }
}

enum GapOutcome {
    NeedMore,
    StartCall {
        call_start: usize,
        after_opener_offset: usize,
        remainder: String,
    },
    CloseSection {
        end_offset: usize,
        remainder: String,
    },
    OuterOpener {
        boundary_offset: usize,
        remainder: String,
    },
}

/// Literal-aware incremental scanner for bytes inside a K2 or Moonshot section
/// gap (`in_call == None`). Uses `gap.lexer` (`dsml::Lexer`) so fenced/inline
/// examples containing closing markers or call openers are ignored in both
/// streaming and complete decoding.
fn step_section_gap(
    gap: &mut SectionGapState,
    raw: &str,
    allowed: &[KimiToken],
    call_opener: KimiToken,
    section_closer: KimiToken,
    finish: bool,
) -> GapOutcome {
    let mut remaining = raw;
    loop {
        // If `gap.pending` is waiting on a bare `<|close|>tools` and the next
        // raw byte cannot begin `<|sep|>`, finalize the bare close immediately
        // before feeding trailing Markdown/HTML (e.g. `` `code` ``) into `gap.lexer`.
        if section_closer == KimiToken::CloseToolsBare
            && !remaining.is_empty()
            && gap.lexer.buffered_tail().is_empty()
            && gap.pending.ends_with(CLOSE_TOOLS_BARE)
            && !remaining.starts_with('<')
        {
            if let TokenMatch::Found { pos, token, len } =
                find_next_token(&gap.pending, 0, allowed, true)
                && token == section_closer
            {
                let end_offset = gap.pending_offset + pos + len;
                let mut rem = gap.pending.split_off(pos + len);
                rem.push_str(remaining);
                gap.pending.clear();
                return GapOutcome::CloseSection {
                    end_offset,
                    remainder: rem,
                };
            }
        }

        let (head, tail, chunk_finish) = if !remaining.is_empty()
            && let Some(split) = earliest_split_for_lexer(
                &gap.pending,
                gap.lexer.buffered_tail(),
                remaining,
                allowed,
            ) {
            let (h, t) = remaining.split_at(split);
            (h, t, false)
        } else {
            (remaining, "", finish)
        };

        let pieces = gap.lexer.push_pieces(head, chunk_finish);
        let mut iter = pieces.into_iter();
        while let Some(piece) = iter.next() {
            let piece_start = gap.emitted_offset;
            gap.emitted_offset += piece.text.len();

            if piece.literal {
                gap.pending.clear();
                continue;
            }

            if gap.pending.is_empty() {
                gap.pending_offset = piece_start;
            }
            gap.pending.push_str(&piece.text);

            match find_next_token(&gap.pending, 0, allowed, false) {
                TokenMatch::Found { pos, token, len } => {
                    let tok_abs_start = gap.pending_offset + pos;
                    let tok_abs_end = tok_abs_start + len;
                    let mut rem = if token == call_opener || token == section_closer {
                        gap.pending.split_off(pos + len)
                    } else {
                        gap.pending.split_off(pos)
                    };
                    gap.pending.clear();
                    for leftover in iter {
                        rem.push_str(&leftover.text);
                    }
                    rem.push_str(tail);

                    if token == call_opener {
                        return GapOutcome::StartCall {
                            call_start: tok_abs_start,
                            after_opener_offset: tok_abs_end,
                            remainder: rem,
                        };
                    }
                    if token == section_closer {
                        return GapOutcome::CloseSection {
                            end_offset: tok_abs_end,
                            remainder: rem,
                        };
                    }
                    return GapOutcome::OuterOpener {
                        boundary_offset: tok_abs_start,
                        remainder: rem,
                    };
                }
                TokenMatch::WaitAt(pos) => {
                    if pos > 0 {
                        gap.pending.drain(..pos);
                        gap.pending_offset += pos;
                    }
                }
                TokenMatch::None => {
                    let keep = max_partial_suffix_len(&gap.pending, allowed);
                    let drop_len = gap.pending.len().saturating_sub(keep);
                    if drop_len > 0 {
                        gap.pending.drain(..drop_len);
                        gap.pending_offset += drop_len;
                    }
                }
            }
        }

        if tail.is_empty() {
            if chunk_finish {
                if let TokenMatch::Found { pos, token, len } =
                    find_next_token(&gap.pending, 0, allowed, true)
                {
                    let tok_abs_start = gap.pending_offset + pos;
                    let tok_abs_end = tok_abs_start + len;
                    if token == call_opener {
                        let rem = gap.pending.split_off(pos + len);
                        gap.pending.clear();
                        return GapOutcome::StartCall {
                            call_start: tok_abs_start,
                            after_opener_offset: tok_abs_end,
                            remainder: rem,
                        };
                    }
                    if token == section_closer {
                        let rem = gap.pending.split_off(pos + len);
                        gap.pending.clear();
                        return GapOutcome::CloseSection {
                            end_offset: tok_abs_end,
                            remainder: rem,
                        };
                    }
                    let rem = gap.pending.split_off(pos);
                    gap.pending.clear();
                    return GapOutcome::OuterOpener {
                        boundary_offset: tok_abs_start,
                        remainder: rem,
                    };
                }
                gap.pending.clear();
            }
            return GapOutcome::NeedMore;
        }
        remaining = tail;
    }
}

fn step_k2_call(
    call: &mut ActiveCall,
    pending: &mut String,
    cursor_offset: &mut usize,
    in_section: bool,
    collect_calls: bool,
    finish: bool,
) -> CallOutcome {
    loop {
        match call.phase {
            CallPhase::Header => {
                let allowed = if in_section {
                    K2_HEADER_SECTION_TOKENS
                } else {
                    K2_HEADER_SINGLE_TOKENS
                };
                match find_next_token(pending, 0, allowed, finish) {
                    TokenMatch::Found { pos, token, len } => match token {
                        KimiToken::ArgBegin => {
                            if collect_calls {
                                call.header_buf.push_str(&pending[..pos]);
                            }
                            pending.drain(..pos + len);
                            *cursor_offset += pos + len;
                            call.phase = CallPhase::Args(JsonArgState::AwaitingStart);
                            continue;
                        }
                        KimiToken::CallEnd => {
                            pending.drain(..pos + len);
                            *cursor_offset += pos + len;
                            return CallOutcome::ClosedMalformed {
                                end_offset: *cursor_offset,
                            };
                        }
                        KimiToken::SectionEnd => {
                            pending.drain(..pos + len);
                            *cursor_offset += pos + len;
                            return CallOutcome::SectionClosed {
                                end_offset: *cursor_offset,
                            };
                        }
                        KimiToken::CallBegin if in_section => {
                            let next_start = *cursor_offset + pos;
                            pending.drain(..pos + len);
                            *cursor_offset += pos + len;
                            return CallOutcome::RestartInSection {
                                next_call_start: next_start,
                            };
                        }
                        _ => {
                            let boundary_offset = *cursor_offset + pos;
                            let remainder = pending.split_off(pos);
                            pending.clear();
                            return CallOutcome::BoundaryToOuter {
                                boundary_offset,
                                remainder,
                            };
                        }
                    },
                    TokenMatch::WaitAt(pos) => {
                        if pos > 0 {
                            if collect_calls {
                                call.header_buf.push_str(&pending[..pos]);
                            }
                            pending.drain(..pos);
                            *cursor_offset += pos;
                        }
                        return CallOutcome::NeedMore;
                    }
                    TokenMatch::None => {
                        if finish {
                            return CallOutcome::NeedMore;
                        }
                        let keep = max_partial_suffix_len(pending, allowed);
                        let drop_len = pending.len().saturating_sub(keep);
                        if drop_len > 0 {
                            if collect_calls {
                                call.header_buf.push_str(&pending[..drop_len]);
                            }
                            pending.drain(..drop_len);
                            *cursor_offset += drop_len;
                        }
                        return CallOutcome::NeedMore;
                    }
                }
            }
            CallPhase::Args(mut json) => {
                if let Some(consumed) = json.advance(pending) {
                    if collect_calls {
                        call.args_buf.push_str(&pending[..consumed]);
                    }
                    pending.drain(..consumed);
                    *cursor_offset += consumed;
                    call.phase = CallPhase::AfterArgs;
                    continue;
                }
                if collect_calls {
                    call.args_buf.push_str(pending);
                }
                *cursor_offset += pending.len();
                pending.clear();
                call.phase = CallPhase::Args(json);
                return CallOutcome::NeedMore;
            }
            CallPhase::AfterArgs => {
                let allowed = if in_section {
                    K2_AFTER_ARGS_SECTION_TOKENS
                } else {
                    K2_AFTER_ARGS_SINGLE_TOKENS
                };
                match find_next_token(pending, 0, allowed, finish) {
                    TokenMatch::Found { pos, token, len } => match token {
                        KimiToken::CallEnd => {
                            if collect_calls {
                                call.args_buf.push_str(&pending[..pos]);
                            }
                            pending.drain(..pos + len);
                            *cursor_offset += pos + len;
                            let end_offset = *cursor_offset;
                            return CallOutcome::ClosedClean {
                                call_span: call.call_start..end_offset,
                                header: std::mem::take(&mut call.header_buf),
                                args: std::mem::take(&mut call.args_buf),
                                end_offset,
                            };
                        }
                        KimiToken::SectionEnd => {
                            pending.drain(..pos + len);
                            *cursor_offset += pos + len;
                            return CallOutcome::SectionClosed {
                                end_offset: *cursor_offset,
                            };
                        }
                        KimiToken::CallBegin if in_section => {
                            let next_start = *cursor_offset + pos;
                            pending.drain(..pos + len);
                            *cursor_offset += pos + len;
                            return CallOutcome::RestartInSection {
                                next_call_start: next_start,
                            };
                        }
                        _ => {
                            let boundary_offset = *cursor_offset + pos;
                            let remainder = pending.split_off(pos);
                            pending.clear();
                            return CallOutcome::BoundaryToOuter {
                                boundary_offset,
                                remainder,
                            };
                        }
                    },
                    TokenMatch::WaitAt(pos) => {
                        if pos > 0 {
                            if collect_calls {
                                call.args_buf.push_str(&pending[..pos]);
                            }
                            pending.drain(..pos);
                            *cursor_offset += pos;
                        }
                        return CallOutcome::NeedMore;
                    }
                    TokenMatch::None => {
                        if finish {
                            return CallOutcome::NeedMore;
                        }
                        let keep = max_partial_suffix_len(pending, allowed);
                        let drop_len = pending.len().saturating_sub(keep);
                        if drop_len > 0 {
                            if collect_calls {
                                call.args_buf.push_str(&pending[..drop_len]);
                            }
                            pending.drain(..drop_len);
                            *cursor_offset += drop_len;
                        }
                        return CallOutcome::NeedMore;
                    }
                }
            }
        }
    }
}

fn step_open_call(
    call: &mut ActiveCall,
    pending: &mut String,
    cursor_offset: &mut usize,
    in_tools: bool,
    collect_calls: bool,
    finish: bool,
) -> CallOutcome {
    loop {
        match call.phase {
            CallPhase::Header => {
                let allowed = if in_tools {
                    OPEN_HEADER_TOOLS_TOKENS
                } else {
                    OPEN_HEADER_SINGLE_TOKENS
                };
                match find_next_token(pending, 0, allowed, finish) {
                    TokenMatch::Found { pos, token, len } => match token {
                        KimiToken::Sep => {
                            if collect_calls {
                                call.header_buf.push_str(&pending[..pos]);
                            }
                            pending.drain(..pos + len);
                            *cursor_offset += pos + len;
                            call.phase = CallPhase::Args(JsonArgState::AwaitingStart);
                            continue;
                        }
                        KimiToken::CloseCallBare => {
                            pending.drain(..pos + len);
                            *cursor_offset += pos + len;
                            return CallOutcome::ClosedMalformed {
                                end_offset: *cursor_offset,
                            };
                        }
                        KimiToken::CloseToolsBare => {
                            pending.drain(..pos + len);
                            *cursor_offset += pos + len;
                            return CallOutcome::SectionClosed {
                                end_offset: *cursor_offset,
                            };
                        }
                        KimiToken::OpenCallPrefix if in_tools => {
                            let next_start = *cursor_offset + pos;
                            pending.drain(..pos + len);
                            *cursor_offset += pos + len;
                            return CallOutcome::RestartInSection {
                                next_call_start: next_start,
                            };
                        }
                        _ => {
                            let boundary_offset = *cursor_offset + pos;
                            let remainder = pending.split_off(pos);
                            pending.clear();
                            return CallOutcome::BoundaryToOuter {
                                boundary_offset,
                                remainder,
                            };
                        }
                    },
                    TokenMatch::WaitAt(pos) => {
                        if pos > 0 {
                            if collect_calls {
                                call.header_buf.push_str(&pending[..pos]);
                            }
                            pending.drain(..pos);
                            *cursor_offset += pos;
                        }
                        return CallOutcome::NeedMore;
                    }
                    TokenMatch::None => {
                        if finish {
                            return CallOutcome::NeedMore;
                        }
                        let keep = max_partial_suffix_len(pending, allowed);
                        let drop_len = pending.len().saturating_sub(keep);
                        if drop_len > 0 {
                            if collect_calls {
                                call.header_buf.push_str(&pending[..drop_len]);
                            }
                            pending.drain(..drop_len);
                            *cursor_offset += drop_len;
                        }
                        return CallOutcome::NeedMore;
                    }
                }
            }
            CallPhase::Args(mut json) => {
                if let Some(consumed) = json.advance(pending) {
                    if collect_calls {
                        call.args_buf.push_str(&pending[..consumed]);
                    }
                    pending.drain(..consumed);
                    *cursor_offset += consumed;
                    call.phase = CallPhase::AfterArgs;
                    continue;
                }
                if collect_calls {
                    call.args_buf.push_str(pending);
                }
                *cursor_offset += pending.len();
                pending.clear();
                call.phase = CallPhase::Args(json);
                return CallOutcome::NeedMore;
            }
            CallPhase::AfterArgs => {
                let allowed = if in_tools {
                    OPEN_AFTER_ARGS_TOOLS_TOKENS
                } else {
                    OPEN_AFTER_ARGS_SINGLE_TOKENS
                };
                match find_next_token(pending, 0, allowed, finish) {
                    TokenMatch::Found { pos, token, len } => match token {
                        KimiToken::CloseCallBare => {
                            if collect_calls {
                                call.args_buf.push_str(&pending[..pos]);
                            }
                            pending.drain(..pos + len);
                            *cursor_offset += pos + len;
                            let end_offset = *cursor_offset;
                            return CallOutcome::ClosedClean {
                                call_span: call.call_start..end_offset,
                                header: std::mem::take(&mut call.header_buf),
                                args: std::mem::take(&mut call.args_buf),
                                end_offset,
                            };
                        }
                        KimiToken::CloseToolsBare => {
                            pending.drain(..pos + len);
                            *cursor_offset += pos + len;
                            return CallOutcome::SectionClosed {
                                end_offset: *cursor_offset,
                            };
                        }
                        KimiToken::OpenCallPrefix if in_tools => {
                            let next_start = *cursor_offset + pos;
                            pending.drain(..pos + len);
                            *cursor_offset += pos + len;
                            return CallOutcome::RestartInSection {
                                next_call_start: next_start,
                            };
                        }
                        _ => {
                            let boundary_offset = *cursor_offset + pos;
                            let remainder = pending.split_off(pos);
                            pending.clear();
                            return CallOutcome::BoundaryToOuter {
                                boundary_offset,
                                remainder,
                            };
                        }
                    },
                    TokenMatch::WaitAt(pos) => {
                        if pos > 0 {
                            if collect_calls {
                                call.args_buf.push_str(&pending[..pos]);
                            }
                            pending.drain(..pos);
                            *cursor_offset += pos;
                        }
                        return CallOutcome::NeedMore;
                    }
                    TokenMatch::None => {
                        if finish {
                            return CallOutcome::NeedMore;
                        }
                        let keep = max_partial_suffix_len(pending, allowed);
                        let drop_len = pending.len().saturating_sub(keep);
                        if drop_len > 0 {
                            if collect_calls {
                                call.args_buf.push_str(&pending[..drop_len]);
                            }
                            pending.drain(..drop_len);
                            *cursor_offset += drop_len;
                        }
                        return CallOutcome::NeedMore;
                    }
                }
            }
        }
    }
}

/// Decode all Kimi / Moonshot tool-call envelopes in `text` in a single O(n)
/// pass using the exact same incremental boundary state machine as streaming.
pub(super) fn decode(text: &str) -> KimiDecoded {
    let mut engine = KimiStreamEngine::new_decoder();
    let _ = engine.push(text, true);
    engine.decoded
}
