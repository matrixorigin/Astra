//! Unified O(n) incremental recovery and streaming display filter for Kimi /
//! Moonshot native tool-call markup leaked into assistant text:
//!
//! - Kimi K2 section/call tokens:
//!   `<|tool_calls_section_begin|><|tool_call_begin|>functions.bash:0<|tool_call_argument_begin|>{"command":"ls"}<|tool_call_end|><|tool_calls_section_end|>`
//! - Moonshot `<|open|>tools<|sep|>` envelopes:
//!   `<|open|>tools<|sep|><|open|>call tool="bash"<|sep|>{"command":"ls"}<|close|>call<|sep|><|close|>tools<|sep|>`
//!
//! Both complete decoding (`decode`) and streaming display
//! (`DsmlToolCallStreamFilter`) run the exact same iterative O(n)-time,
//! O(1)-extra-space incremental state machine (`KimiStreamEngine`):
//! - Markdown / HTML literals in outer prose AND in section gaps between calls
//!   are recognized incrementally via `dsml::Lexer` so fenced/inline examples
//!   never open or close real envelopes.
//! - Once a tool call opens, its header and JSON arguments bypass Markdown/HTML
//!   lexing completely and consume JSON opaquely (respecting JSON strings,
//!   escapes, and `{}`/`[]` nesting).
//! - Missing call closers are bounded by the next section closer or independent
//!   opener so a malformed call cannot swallow subsequent prose or sections.
//! - Chunks are scanned via an iterative borrowed cursor without copying
//!   remaining suffixes across adjacent calls or sections.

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

const ESCAPED_K2_SECTION_CLOSERS: &[KimiToken] = &[KimiToken::SectionEnd];

const ESCAPED_OPEN_TOOLS_CLOSERS: &[KimiToken] = &[KimiToken::CloseToolsBare];

/// Split tokens used while inside an escaped native section so both its
/// matching closer and any genuine opener following an unclosed paragraph break
/// are separated before `outer_lexer` can inspect call argument payloads.
const ESCAPED_K2_SPLIT_TOKENS: &[KimiToken] = &[
    KimiToken::SectionEnd,
    KimiToken::SectionBegin,
    KimiToken::CallBegin,
    KimiToken::OpenTools,
    KimiToken::OpenCallPrefix,
];

const ESCAPED_OPEN_TOOLS_SPLIT_TOKENS: &[KimiToken] = &[
    KimiToken::CloseToolsBare,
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
    pub dsml_tags: Vec<super::dsml::Tag>,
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

        if let Some(end) = lexer_boundary(&seam, allowed)
            && end > seam_prefix_len
        {
            return Some(end - seam_prefix_len);
        }
    }
    lexer_boundary(chunk, allowed)
}

/// Split *before* optional lookahead so the Markdown lexer cannot consume
/// bytes belonging to the next frame or to visible prose.
fn lexer_boundary(text: &str, allowed: &[KimiToken]) -> Option<usize> {
    match find_next_token(text, 0, allowed, false) {
        TokenMatch::Found {
            pos,
            token: KimiToken::OpenCallPrefix,
            len,
        } => {
            let after = &text[pos + len..];
            let extra = if after.starts_with(SEP) {
                SEP.len()
            } else {
                after.chars().next()?.len_utf8()
            };
            Some(pos + len + extra)
        }
        TokenMatch::WaitAt(pos) if text[pos..].starts_with(CLOSE_TOOLS_BARE) => {
            Some(pos + CLOSE_TOOLS_BARE.len())
        }
        TokenMatch::Found { pos, len, .. } => Some(pos + len),
        _ => None,
    }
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
    /// Consume JSON up to its end or a protocol closer outside a string.
    /// Leave a split closer in the input until its identity is known.
    fn advance(&mut self, s: &str, closers: &[&str]) -> usize {
        let bytes = s.as_bytes();
        let mut idx = 0;
        while idx < bytes.len() {
            match *self {
                Self::Done => return idx,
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
                        return idx;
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
                            b'<' => {
                                let tail = &s[idx - 1..];
                                for closer in closers {
                                    if tail.starts_with(closer) {
                                        *self = Self::Done;
                                        return idx - 1;
                                    }
                                    if closer.starts_with(tail) {
                                        return idx - 1;
                                    }
                                }
                            }
                            b'{' | b'[' => depth += 1,
                            b'}' | b']' => {
                                depth -= 1;
                                if depth == 0 {
                                    *self = Self::Done;
                                    return idx;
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
        idx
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
    escaped_lt_offsets: Vec<usize>,
}

impl SectionGapState {
    fn new(start_offset: usize) -> Self {
        Self {
            lexer: super::dsml::Lexer::default(),
            pending: String::new(),
            emitted_offset: start_offset,
            pending_offset: start_offset,
            escaped_lt_offsets: Vec::new(),
        }
    }

    fn take_escaped_lt(&mut self, offset: usize) -> bool {
        if let Some(idx) = self
            .escaped_lt_offsets
            .iter()
            .position(|&pos| pos == offset)
        {
            self.escaped_lt_offsets.remove(idx);
            true
        } else {
            false
        }
    }

    fn prune_escaped_lt(&mut self) {
        let floor = self.pending_offset;
        self.escaped_lt_offsets.retain(|&pos| pos >= floor);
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
    /// Only retains tiny incomplete token fragments between pushes (or rare
    /// in-batch replay prefixes); never copies the unread suffix of a chunk.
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
    },
}

enum HiddenStepResult {
    StillHidden,
    Closed {
        span_end: usize,
        prefix_remainder: Option<String>,
        consumed: usize,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EscapedSection {
    K2Section { paragraph_epoch: usize },
    OpenTools { paragraph_epoch: usize },
}

impl EscapedSection {
    const fn paragraph_epoch(self) -> usize {
        match self {
            Self::K2Section { paragraph_epoch } | Self::OpenTools { paragraph_epoch } => {
                paragraph_epoch
            }
        }
    }
}

fn push_coalesced_range(ranges: &mut Vec<Range<usize>>, range: Range<usize>) {
    if range.is_empty() {
        return;
    }
    if let Some(last) = ranges.last_mut()
        && last.end == range.start
    {
        last.end = range.end;
    } else {
        ranges.push(range);
    }
}

/// Unified iterative O(n) Kimi + DSML engine shared by
/// `DsmlToolCallStreamFilter` (streaming) and `kimi::decode` (complete
/// recovery, stripping, validation).
#[derive(Debug)]
pub(super) struct KimiStreamEngine {
    collect_calls: bool,
    outer_lexer: super::dsml::Lexer,
    outer_pending: String,
    outer_emitted_offset: usize,
    outer_pending_offset: usize,
    outer_escaped_lt_offsets: Vec<usize>,
    escaped_section: Option<EscapedSection>,
    last_paragraph_epoch: usize,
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
            outer_escaped_lt_offsets: Vec::new(),
            escaped_section: None,
            last_paragraph_epoch: 0,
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
            outer_escaped_lt_offsets: Vec::new(),
            escaped_section: None,
            last_paragraph_epoch: 0,
            hidden: None,
            decoded: KimiDecoded::default(),
        }
    }

    fn take_outer_escaped_lt(&mut self, offset: usize) -> bool {
        if let Some(idx) = self
            .outer_escaped_lt_offsets
            .iter()
            .position(|&pos| pos == offset)
        {
            self.outer_escaped_lt_offsets.remove(idx);
            true
        } else {
            false
        }
    }

    fn prune_outer_escaped_lt(&mut self) {
        let floor = self.outer_pending_offset;
        self.outer_escaped_lt_offsets.retain(|&pos| pos >= floor);
    }

    pub(super) fn push(&mut self, chunk: &str, finish: bool) -> String {
        let mut visible_out = String::new();
        self.drive_iterative(chunk, finish, &mut visible_out);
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

    /// Strictly iterative driver advancing a borrowed cursor over `chunk` with
    /// zero suffix copies and O(1) stack depth. `owned_stack` only holds tiny
    /// pre-chunk boundary prefixes (e.g. <= 32-byte WaitAt rollbacks or rare
    /// unclosed-backtick replay tails).
    fn drive_iterative(&mut self, chunk: &str, finish: bool, visible_out: &mut String) {
        let mut chunk_pos = 0usize;
        let mut owned_stack: Vec<(String, usize)> = Vec::new();

        loop {
            while let Some((buf, pos)) = owned_stack.last() {
                if *pos >= buf.len() {
                    owned_stack.pop();
                } else {
                    break;
                }
            }

            let using_owned = !owned_stack.is_empty();
            let is_final_segment = if using_owned {
                finish && chunk_pos == chunk.len() && owned_stack.len() == 1
            } else {
                finish
            };

            if self.hidden.is_some() {
                let res = if using_owned {
                    let (buf, pos) = owned_stack.last().unwrap();
                    self.consume_hidden(&buf[*pos..], is_final_segment)
                } else {
                    self.consume_hidden(&chunk[chunk_pos..], is_final_segment)
                };
                match res {
                    HiddenStepResult::StillHidden => {
                        if using_owned {
                            owned_stack.pop();
                            if !owned_stack.is_empty() || chunk_pos < chunk.len() || finish {
                                continue;
                            }
                        }
                        return;
                    }
                    HiddenStepResult::Closed {
                        span_end,
                        prefix_remainder,
                        consumed,
                    } => {
                        self.outer_emitted_offset = span_end;
                        if using_owned {
                            let top = owned_stack.last_mut().unwrap();
                            top.1 += consumed;
                            if top.1 >= top.0.len() {
                                owned_stack.pop();
                            }
                        } else {
                            chunk_pos += consumed;
                        }
                        if let Some(prefix) = prefix_remainder
                            && !prefix.is_empty()
                        {
                            owned_stack.push((prefix, 0));
                        }
                        if owned_stack.is_empty() && chunk_pos >= chunk.len() && !finish {
                            return;
                        }
                        continue;
                    }
                }
            }

            // Resolve a pending `<|close|>tools` optional `<|sep|>` boundary for
            // an escaped Moonshot section before `outer_lexer` sees a following
            // genuine call opener.
            if matches!(self.escaped_section, Some(EscapedSection::OpenTools { .. }))
                && let Some(prefix) = self.outer_pending.strip_prefix(CLOSE_TOOLS_BARE)
                && let Some(needed) = SEP.strip_prefix(prefix)
                && !needed.is_empty()
            {
                let next_slice = if using_owned {
                    let (buf, pos) = owned_stack.last().unwrap();
                    &buf[*pos..]
                } else {
                    &chunk[chunk_pos..]
                };
                if !next_slice.is_empty()
                    && !next_slice.starts_with(needed)
                    && (is_final_segment || !needed.starts_with(next_slice))
                {
                    let closer = self.outer_pending[..CLOSE_TOOLS_BARE.len()].to_owned();
                    self.emit_visible(&closer, true, visible_out);
                    self.outer_pending.drain(..CLOSE_TOOLS_BARE.len());
                    self.outer_pending_offset += CLOSE_TOOLS_BARE.len();
                    self.prune_outer_escaped_lt();
                    self.escaped_section = None;
                    continue;
                }
                if next_slice.starts_with(needed) {
                    let deferred = if using_owned {
                        let (buf, pos) = owned_stack.pop().unwrap();
                        let head_end = pos + needed.len();
                        let deferred =
                            self.feed_outer_lexer(&buf[pos..head_end], false, visible_out);
                        if head_end < buf.len() {
                            owned_stack.push((buf, head_end));
                        }
                        deferred
                    } else {
                        let head = &chunk[chunk_pos..chunk_pos + needed.len()];
                        chunk_pos += needed.len();
                        self.feed_outer_lexer(head, false, visible_out)
                    };
                    if let Some((span_end, rem)) = deferred {
                        self.outer_emitted_offset = span_end;
                        if !rem.is_empty() {
                            owned_stack.push((rem, 0));
                        }
                    }
                    continue;
                }
            }

            // Outer prose mode: always check Kimi opener boundaries (even when
            // currently inside hidden DSML) so a DSML close followed by a Kimi
            // opener in the same chunk resumes Kimi boundary splitting before
            // the outer lexer can retain bytes belonging to the Kimi envelope.
            let split_tokens = match self.escaped_section {
                None => OUTER_OPENERS,
                Some(EscapedSection::K2Section { .. }) => ESCAPED_K2_SPLIT_TOKENS,
                Some(EscapedSection::OpenTools { .. }) => ESCAPED_OPEN_TOOLS_SPLIT_TOKENS,
            };
            let split = if using_owned {
                let (buf, pos) = owned_stack.last().unwrap();
                let slice = &buf[*pos..];
                earliest_split_for_lexer(
                    &self.outer_pending,
                    self.outer_lexer.buffered_tail(),
                    slice,
                    split_tokens,
                )
            } else {
                let slice = &chunk[chunk_pos..];
                earliest_split_for_lexer(
                    &self.outer_pending,
                    self.outer_lexer.buffered_tail(),
                    slice,
                    split_tokens,
                )
            };

            if let Some(split) = split {
                let deferred = if using_owned {
                    let (buf, pos) = owned_stack.pop().unwrap();
                    let head_end = pos + split;
                    let deferred = self.feed_outer_lexer(&buf[pos..head_end], false, visible_out);
                    if head_end < buf.len() {
                        owned_stack.push((buf, head_end));
                    }
                    deferred
                } else {
                    let head = &chunk[chunk_pos..chunk_pos + split];
                    chunk_pos += split;
                    self.feed_outer_lexer(head, false, visible_out)
                };
                if let Some((span_end, rem)) = deferred {
                    self.outer_emitted_offset = span_end;
                    if !rem.is_empty() {
                        owned_stack.push((rem, 0));
                    }
                }
                continue;
            }

            let deferred = if using_owned {
                let (buf, pos) = owned_stack.pop().unwrap();
                self.feed_outer_lexer(&buf[pos..], is_final_segment, visible_out)
            } else {
                let slice = &chunk[chunk_pos..];
                chunk_pos = chunk.len();
                self.feed_outer_lexer(slice, is_final_segment, visible_out)
            };

            if let Some((span_end, rem)) = deferred {
                self.outer_emitted_offset = span_end;
                if !rem.is_empty() {
                    owned_stack.push((rem, 0));
                    continue;
                }
                if finish && owned_stack.is_empty() && chunk_pos >= chunk.len() {
                    continue;
                }
            }

            if using_owned && (!owned_stack.is_empty() || chunk_pos < chunk.len() || finish) {
                continue;
            }
            return;
        }
    }

    fn feed_outer_lexer(
        &mut self,
        chunk: &str,
        finish: bool,
        visible_out: &mut String,
    ) -> Option<(usize, String)> {
        let dsml_tags_before = self.decoded.dsml_tags.len();
        let capture = self
            .collect_calls
            .then_some((&mut self.decoded.dsml_tags, self.outer_emitted_offset));
        let pieces = self.outer_lexer.push_pieces(chunk, finish, capture);
        let mut deferred_after_hidden: Option<(usize, String)> = None;
        let mut escaped_section_ranges: Vec<Range<usize>> = Vec::new();

        for piece in pieces {
            let piece_start = self.outer_emitted_offset;
            self.outer_emitted_offset += piece.text.len();
            self.last_paragraph_epoch = piece.paragraph_epoch;

            if let Some((_, buf)) = deferred_after_hidden.as_mut() {
                buf.push_str(&piece.text);
                continue;
            }

            if self.hidden.is_some() {
                if let HiddenStepResult::Closed {
                    span_end,
                    prefix_remainder,
                    consumed,
                } = self.consume_hidden(&piece.text, false)
                {
                    let mut rem = prefix_remainder.unwrap_or_default();
                    rem.push_str(&piece.text[consumed..]);
                    deferred_after_hidden = Some((span_end, rem));
                }
                continue;
            }

            if let Some(section) = self.escaped_section
                && piece.paragraph_epoch != section.paragraph_epoch()
            {
                self.drain_outer_pending(true, section.paragraph_epoch(), visible_out);
                self.escaped_section = None;
                self.outer_escaped_lt_offsets.clear();
            }

            if !piece.visible {
                self.drain_outer_pending(true, piece.paragraph_epoch, visible_out);
                self.outer_escaped_lt_offsets.clear();
                if self.escaped_section.is_some() {
                    self.emit_visible(&piece.text, true, visible_out);
                    push_coalesced_range(
                        &mut escaped_section_ranges,
                        piece_start..piece_start + piece.text.len(),
                    );
                }
                continue;
            }

            if piece.literal {
                self.drain_outer_pending(true, piece.paragraph_epoch, visible_out);
                self.outer_escaped_lt_offsets.clear();
                self.emit_visible(&piece.text, true, visible_out);
                if self.escaped_section.is_some() {
                    push_coalesced_range(
                        &mut escaped_section_ranges,
                        piece_start..piece_start + piece.text.len(),
                    );
                }
                continue;
            }

            if self.outer_pending.is_empty() {
                self.outer_pending_offset = piece_start;
            }
            if piece.escaped_start && piece.text.starts_with('<') {
                self.outer_escaped_lt_offsets.push(piece_start);
            }
            let was_escaped_section = self.escaped_section.is_some();
            self.outer_pending.push_str(&piece.text);
            self.drain_outer_pending(false, piece.paragraph_epoch, visible_out);
            if was_escaped_section {
                push_coalesced_range(
                    &mut escaped_section_ranges,
                    piece_start..piece_start + piece.text.len(),
                );
            }
        }

        if !escaped_section_ranges.is_empty() {
            let mut idx = dsml_tags_before;
            while idx < self.decoded.dsml_tags.len() {
                if super::in_literal(
                    &escaped_section_ranges,
                    self.decoded.dsml_tags[idx].span.start,
                ) {
                    self.decoded.dsml_tags.remove(idx);
                } else {
                    idx += 1;
                }
            }
        }

        if let Some(deferred) = deferred_after_hidden {
            return Some(deferred);
        }

        if finish {
            if self.hidden.is_some() {
                if let HiddenStepResult::Closed {
                    span_end,
                    prefix_remainder,
                    ..
                } = self.consume_hidden("", true)
                {
                    return Some((span_end, prefix_remainder.unwrap_or_default()));
                }
            } else {
                self.drain_outer_pending(true, self.last_paragraph_epoch, visible_out);
            }
        }
        None
    }

    fn drain_outer_pending(
        &mut self,
        finish: bool,
        paragraph_epoch: usize,
        visible_out: &mut String,
    ) {
        loop {
            if self.hidden.is_some() {
                if let HiddenStepResult::Closed {
                    span_end,
                    prefix_remainder,
                    ..
                } = self.consume_hidden("", finish)
                {
                    self.outer_pending = prefix_remainder.unwrap_or_default();
                    self.outer_pending_offset = span_end;
                    self.outer_escaped_lt_offsets.clear();
                    continue;
                }
                return;
            }

            if let Some(section) = self.escaped_section {
                let closers = match section {
                    EscapedSection::K2Section { .. } => ESCAPED_K2_SECTION_CLOSERS,
                    EscapedSection::OpenTools { .. } => ESCAPED_OPEN_TOOLS_CLOSERS,
                };
                match find_next_token(&self.outer_pending, 0, closers, finish) {
                    TokenMatch::Found { pos, len, .. } => {
                        let consumed_end = pos + len;
                        let literal_text = self.outer_pending[..consumed_end].to_owned();
                        self.emit_visible(&literal_text, true, visible_out);
                        self.outer_pending.drain(..consumed_end);
                        self.outer_pending_offset += consumed_end;
                        self.prune_outer_escaped_lt();
                        self.escaped_section = None;
                        continue;
                    }
                    TokenMatch::WaitAt(pos) => {
                        if pos > 0 {
                            let prefix = self.outer_pending[..pos].to_owned();
                            self.emit_visible(&prefix, true, visible_out);
                            self.outer_pending.drain(..pos);
                            self.outer_pending_offset += pos;
                            self.prune_outer_escaped_lt();
                        }
                        return;
                    }
                    TokenMatch::None => {
                        if finish {
                            let flushed = std::mem::take(&mut self.outer_pending);
                            self.emit_visible(&flushed, true, visible_out);
                            self.outer_escaped_lt_offsets.clear();
                            return;
                        }
                        let keep = max_partial_suffix_len(&self.outer_pending, closers);
                        let flush_len = self.outer_pending.len().saturating_sub(keep);
                        if flush_len > 0 {
                            let prefix = self.outer_pending[..flush_len].to_owned();
                            self.emit_visible(&prefix, true, visible_out);
                            self.outer_pending.drain(..flush_len);
                            self.outer_pending_offset += flush_len;
                            self.prune_outer_escaped_lt();
                        }
                        return;
                    }
                }
            }

            match find_next_token(&self.outer_pending, 0, OUTER_OPENERS, finish) {
                TokenMatch::Found { pos, token, len } => {
                    let envelope_start = self.outer_pending_offset + pos;
                    if self.take_outer_escaped_lt(envelope_start) {
                        if pos > 0 {
                            let prefix = self.outer_pending[..pos].to_owned();
                            self.emit_visible(&prefix, false, visible_out);
                        }
                        let marker = self.outer_pending[pos..pos + len].to_owned();
                        self.emit_visible(&marker, true, visible_out);
                        self.outer_pending.drain(..pos + len);
                        self.outer_pending_offset += pos + len;
                        self.prune_outer_escaped_lt();
                        self.escaped_section = match token {
                            KimiToken::SectionBegin => {
                                Some(EscapedSection::K2Section { paragraph_epoch })
                            }
                            KimiToken::OpenTools => {
                                Some(EscapedSection::OpenTools { paragraph_epoch })
                            }
                            _ => None,
                        };
                        continue;
                    }
                    if pos > 0 {
                        let prefix = self.outer_pending[..pos].to_owned();
                        self.emit_visible(&prefix, false, visible_out);
                    }
                    let after_opener_offset = envelope_start + len;
                    let tail = self.outer_pending.split_off(pos + len);
                    self.outer_pending.clear();
                    self.outer_escaped_lt_offsets.clear();
                    self.enter_hidden(envelope_start, after_opener_offset, token, tail);
                    continue;
                }
                TokenMatch::WaitAt(pos) => {
                    if pos > 0 {
                        let prefix = self.outer_pending[..pos].to_owned();
                        self.emit_visible(&prefix, false, visible_out);
                        self.outer_pending.drain(..pos);
                        self.outer_pending_offset += pos;
                        self.prune_outer_escaped_lt();
                    }
                    return;
                }
                TokenMatch::None => {
                    if finish {
                        let flushed = std::mem::take(&mut self.outer_pending);
                        self.emit_visible(&flushed, false, visible_out);
                        self.outer_escaped_lt_offsets.clear();
                        return;
                    }
                    let keep = max_partial_suffix_len(&self.outer_pending, OUTER_OPENERS);
                    let flush_len = self.outer_pending.len().saturating_sub(keep);
                    if flush_len > 0 {
                        let prefix = self.outer_pending[..flush_len].to_owned();
                        self.emit_visible(&prefix, false, visible_out);
                        self.outer_pending.drain(..flush_len);
                        self.outer_pending_offset += flush_len;
                        self.prune_outer_escaped_lt();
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
                format: DegradedCallFormat::KimiK2,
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
                format: DegradedCallFormat::Moonshot,
            });
            true
        } else {
            false
        }
    }

    /// Consume raw bytes while inside a hidden Kimi envelope by advancing an
    /// iterative borrowed cursor `pos` over `remaining`, without copying the
    /// unread suffix of `remaining`.
    fn consume_hidden(&mut self, remaining: &str, finish: bool) -> HiddenStepResult {
        let Some(mut env) = self.hidden.take() else {
            return HiddenStepResult::StillHidden;
        };
        let mut pos = 0usize;

        loop {
            match &mut env.kind {
                HiddenKind::K2Section {
                    gap,
                    valid_calls,
                    unparseable,
                    in_call,
                } => {
                    if let Some(call) = in_call.as_mut() {
                        let (outcome, prefix_rem) = advance_call_with_cursor(
                            call,
                            &mut env.call_pending,
                            &mut env.cursor_offset,
                            remaining,
                            &mut pos,
                            true,
                            false,
                            self.collect_calls,
                            finish,
                        );
                        match outcome {
                            CallOutcome::NeedMore => {
                                if pos < remaining.len() {
                                    continue;
                                }
                                if finish {
                                    *unparseable = true;
                                    let end = env.cursor_offset + env.call_pending.len();
                                    env.call_pending.clear();
                                    self.record_closed_envelope(env.envelope_start, end, true);
                                    return HiddenStepResult::StillHidden;
                                }
                                self.hidden = Some(env);
                                return HiddenStepResult::StillHidden;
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
                                if let Some(prefix) = prefix_rem {
                                    env.call_pending = prefix;
                                }
                                continue;
                            }
                            CallOutcome::ClosedMalformed { end_offset } => {
                                *unparseable = true;
                                *in_call = None;
                                *gap = SectionGapState::new(end_offset);
                                if let Some(prefix) = prefix_rem {
                                    env.call_pending = prefix;
                                }
                                continue;
                            }
                            CallOutcome::RestartInSection { next_call_start } => {
                                *unparseable = true;
                                *in_call = Some(ActiveCall::new(next_call_start));
                                if let Some(prefix) = prefix_rem {
                                    env.call_pending = prefix;
                                }
                                continue;
                            }
                            CallOutcome::SectionClosed { end_offset } => {
                                *unparseable = true;
                                self.record_closed_envelope(env.envelope_start, end_offset, true);
                                return HiddenStepResult::Closed {
                                    span_end: end_offset,
                                    prefix_remainder: prefix_rem,
                                    consumed: pos,
                                };
                            }
                            CallOutcome::BoundaryToOuter { boundary_offset } => {
                                *unparseable = true;
                                self.record_closed_envelope(
                                    env.envelope_start,
                                    boundary_offset,
                                    true,
                                );
                                return HiddenStepResult::Closed {
                                    span_end: boundary_offset,
                                    prefix_remainder: prefix_rem,
                                    consumed: pos,
                                };
                            }
                        }
                    } else {
                        // First flush any tiny pre-chunk prefix left in `call_pending`
                        // before scanning `&remaining[pos..]` zero-copy.
                        let using_prefix = !env.call_pending.is_empty();
                        let prefix_buf = if using_prefix {
                            std::mem::take(&mut env.call_pending)
                        } else {
                            String::new()
                        };
                        let (gap_slice, gap_finish) = if using_prefix {
                            (prefix_buf.as_str(), finish && pos == remaining.len())
                        } else {
                            (&remaining[pos..], finish)
                        };
                        match step_section_gap(
                            gap,
                            gap_slice,
                            K2_GAP_TOKENS,
                            KimiToken::CallBegin,
                            KimiToken::SectionEnd,
                            gap_finish,
                        ) {
                            GapOutcome::NeedMore => {
                                if using_prefix {
                                    if pos < remaining.len() || finish {
                                        continue;
                                    }
                                    self.hidden = Some(env);
                                    return HiddenStepResult::StillHidden;
                                }
                                if finish {
                                    let end = gap.emitted_offset;
                                    self.record_closed_envelope(env.envelope_start, end, true);
                                    return HiddenStepResult::StillHidden;
                                }
                                self.hidden = Some(env);
                                return HiddenStepResult::StillHidden;
                            }
                            GapOutcome::StartCall {
                                call_start,
                                after_opener_offset,
                                consumed,
                                mut extra_prefix,
                            } => {
                                if using_prefix {
                                    extra_prefix.push_str(&prefix_buf[consumed..]);
                                } else {
                                    pos += consumed;
                                }
                                *in_call = Some(ActiveCall::new(call_start));
                                env.cursor_offset = after_opener_offset;
                                env.call_pending = extra_prefix;
                                continue;
                            }
                            GapOutcome::CloseSection {
                                end_offset,
                                consumed,
                                mut extra_prefix,
                            } => {
                                if using_prefix {
                                    extra_prefix.push_str(&prefix_buf[consumed..]);
                                } else {
                                    pos += consumed;
                                }
                                let has_leak = *valid_calls == 0 || *unparseable;
                                self.record_closed_envelope(
                                    env.envelope_start,
                                    end_offset,
                                    has_leak,
                                );
                                return HiddenStepResult::Closed {
                                    span_end: end_offset,
                                    prefix_remainder: (!extra_prefix.is_empty())
                                        .then_some(extra_prefix),
                                    consumed: pos,
                                };
                            }
                            GapOutcome::OuterOpener {
                                boundary_offset,
                                consumed,
                                mut extra_prefix,
                            } => {
                                if using_prefix {
                                    extra_prefix.push_str(&prefix_buf[consumed..]);
                                } else {
                                    pos += consumed;
                                }
                                self.record_closed_envelope(
                                    env.envelope_start,
                                    boundary_offset,
                                    true,
                                );
                                return HiddenStepResult::Closed {
                                    span_end: boundary_offset,
                                    prefix_remainder: (!extra_prefix.is_empty())
                                        .then_some(extra_prefix),
                                    consumed: pos,
                                };
                            }
                        }
                    }
                }
                HiddenKind::SingleK2Call { call, unparseable } => {
                    let (outcome, prefix_rem) = advance_call_with_cursor(
                        call,
                        &mut env.call_pending,
                        &mut env.cursor_offset,
                        remaining,
                        &mut pos,
                        false,
                        false,
                        self.collect_calls,
                        finish,
                    );
                    match outcome {
                        CallOutcome::NeedMore => {
                            if pos < remaining.len() {
                                continue;
                            }
                            if finish {
                                let end = env.cursor_offset + env.call_pending.len();
                                env.call_pending.clear();
                                self.record_closed_envelope(env.envelope_start, end, true);
                                return HiddenStepResult::StillHidden;
                            }
                            self.hidden = Some(env);
                            return HiddenStepResult::StillHidden;
                        }
                        CallOutcome::ClosedClean {
                            call_span,
                            header,
                            args,
                            end_offset,
                        } => {
                            let ok = self.maybe_record_k2_call(call_span, &header, &args);
                            self.record_closed_envelope(
                                env.envelope_start,
                                end_offset,
                                !ok || *unparseable,
                            );
                            return HiddenStepResult::Closed {
                                span_end: end_offset,
                                prefix_remainder: prefix_rem,
                                consumed: pos,
                            };
                        }
                        CallOutcome::ClosedMalformed { end_offset }
                        | CallOutcome::SectionClosed { end_offset } => {
                            self.record_closed_envelope(env.envelope_start, end_offset, true);
                            return HiddenStepResult::Closed {
                                span_end: end_offset,
                                prefix_remainder: prefix_rem,
                                consumed: pos,
                            };
                        }
                        CallOutcome::BoundaryToOuter { boundary_offset } => {
                            self.record_closed_envelope(env.envelope_start, boundary_offset, true);
                            return HiddenStepResult::Closed {
                                span_end: boundary_offset,
                                prefix_remainder: prefix_rem,
                                consumed: pos,
                            };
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
                        let (outcome, prefix_rem) = advance_call_with_cursor(
                            call,
                            &mut env.call_pending,
                            &mut env.cursor_offset,
                            remaining,
                            &mut pos,
                            true,
                            true,
                            self.collect_calls,
                            finish,
                        );
                        match outcome {
                            CallOutcome::NeedMore => {
                                if pos < remaining.len() {
                                    continue;
                                }
                                if finish {
                                    *unparseable = true;
                                    let end = env.cursor_offset + env.call_pending.len();
                                    env.call_pending.clear();
                                    self.record_closed_envelope(env.envelope_start, end, true);
                                    return HiddenStepResult::StillHidden;
                                }
                                self.hidden = Some(env);
                                return HiddenStepResult::StillHidden;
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
                                if let Some(prefix) = prefix_rem {
                                    env.call_pending = prefix;
                                }
                                continue;
                            }
                            CallOutcome::ClosedMalformed { end_offset } => {
                                *unparseable = true;
                                *in_call = None;
                                *gap = SectionGapState::new(end_offset);
                                if let Some(prefix) = prefix_rem {
                                    env.call_pending = prefix;
                                }
                                continue;
                            }
                            CallOutcome::RestartInSection { next_call_start } => {
                                *unparseable = true;
                                *in_call = Some(ActiveCall::new(next_call_start));
                                if let Some(prefix) = prefix_rem {
                                    env.call_pending = prefix;
                                }
                                continue;
                            }
                            CallOutcome::SectionClosed { end_offset } => {
                                *unparseable = true;
                                self.record_closed_envelope(env.envelope_start, end_offset, true);
                                return HiddenStepResult::Closed {
                                    span_end: end_offset,
                                    prefix_remainder: prefix_rem,
                                    consumed: pos,
                                };
                            }
                            CallOutcome::BoundaryToOuter { boundary_offset } => {
                                *unparseable = true;
                                self.record_closed_envelope(
                                    env.envelope_start,
                                    boundary_offset,
                                    true,
                                );
                                return HiddenStepResult::Closed {
                                    span_end: boundary_offset,
                                    prefix_remainder: prefix_rem,
                                    consumed: pos,
                                };
                            }
                        }
                    } else {
                        let using_prefix = !env.call_pending.is_empty();
                        let prefix_buf = if using_prefix {
                            std::mem::take(&mut env.call_pending)
                        } else {
                            String::new()
                        };
                        let (gap_slice, gap_finish) = if using_prefix {
                            (prefix_buf.as_str(), finish && pos == remaining.len())
                        } else {
                            (&remaining[pos..], finish)
                        };
                        match step_section_gap(
                            gap,
                            gap_slice,
                            OPEN_TOOLS_GAP_TOKENS,
                            KimiToken::OpenCallPrefix,
                            KimiToken::CloseToolsBare,
                            gap_finish,
                        ) {
                            GapOutcome::NeedMore => {
                                if using_prefix {
                                    if pos < remaining.len() || finish {
                                        continue;
                                    }
                                    self.hidden = Some(env);
                                    return HiddenStepResult::StillHidden;
                                }
                                if finish {
                                    let end = gap.emitted_offset;
                                    self.record_closed_envelope(env.envelope_start, end, true);
                                    return HiddenStepResult::StillHidden;
                                }
                                self.hidden = Some(env);
                                return HiddenStepResult::StillHidden;
                            }
                            GapOutcome::StartCall {
                                call_start,
                                after_opener_offset,
                                consumed,
                                mut extra_prefix,
                            } => {
                                if using_prefix {
                                    extra_prefix.push_str(&prefix_buf[consumed..]);
                                } else {
                                    pos += consumed;
                                }
                                *in_call = Some(ActiveCall::new(call_start));
                                env.cursor_offset = after_opener_offset;
                                env.call_pending = extra_prefix;
                                continue;
                            }
                            GapOutcome::CloseSection {
                                end_offset,
                                consumed,
                                mut extra_prefix,
                            } => {
                                if using_prefix {
                                    extra_prefix.push_str(&prefix_buf[consumed..]);
                                } else {
                                    pos += consumed;
                                }
                                let has_leak = *valid_calls == 0 || *unparseable;
                                self.record_closed_envelope(
                                    env.envelope_start,
                                    end_offset,
                                    has_leak,
                                );
                                return HiddenStepResult::Closed {
                                    span_end: end_offset,
                                    prefix_remainder: (!extra_prefix.is_empty())
                                        .then_some(extra_prefix),
                                    consumed: pos,
                                };
                            }
                            GapOutcome::OuterOpener {
                                boundary_offset,
                                consumed,
                                mut extra_prefix,
                            } => {
                                if using_prefix {
                                    extra_prefix.push_str(&prefix_buf[consumed..]);
                                } else {
                                    pos += consumed;
                                }
                                self.record_closed_envelope(
                                    env.envelope_start,
                                    boundary_offset,
                                    true,
                                );
                                return HiddenStepResult::Closed {
                                    span_end: boundary_offset,
                                    prefix_remainder: (!extra_prefix.is_empty())
                                        .then_some(extra_prefix),
                                    consumed: pos,
                                };
                            }
                        }
                    }
                }
                HiddenKind::SingleOpenCall { call, unparseable } => {
                    let (outcome, prefix_rem) = advance_call_with_cursor(
                        call,
                        &mut env.call_pending,
                        &mut env.cursor_offset,
                        remaining,
                        &mut pos,
                        false,
                        true,
                        self.collect_calls,
                        finish,
                    );
                    match outcome {
                        CallOutcome::NeedMore => {
                            if pos < remaining.len() {
                                continue;
                            }
                            if finish {
                                let end = env.cursor_offset + env.call_pending.len();
                                env.call_pending.clear();
                                self.record_closed_envelope(env.envelope_start, end, true);
                                return HiddenStepResult::StillHidden;
                            }
                            self.hidden = Some(env);
                            return HiddenStepResult::StillHidden;
                        }
                        CallOutcome::ClosedClean {
                            call_span,
                            header,
                            args,
                            end_offset,
                        } => {
                            let ok = self.maybe_record_open_call(call_span, &header, &args);
                            self.record_closed_envelope(
                                env.envelope_start,
                                end_offset,
                                !ok || *unparseable,
                            );
                            return HiddenStepResult::Closed {
                                span_end: end_offset,
                                prefix_remainder: prefix_rem,
                                consumed: pos,
                            };
                        }
                        CallOutcome::ClosedMalformed { end_offset }
                        | CallOutcome::SectionClosed { end_offset } => {
                            self.record_closed_envelope(env.envelope_start, end_offset, true);
                            return HiddenStepResult::Closed {
                                span_end: end_offset,
                                prefix_remainder: prefix_rem,
                                consumed: pos,
                            };
                        }
                        CallOutcome::BoundaryToOuter { boundary_offset } => {
                            self.record_closed_envelope(env.envelope_start, boundary_offset, true);
                            return HiddenStepResult::Closed {
                                span_end: boundary_offset,
                                prefix_remainder: prefix_rem,
                                consumed: pos,
                            };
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

/// Step an active K2 or Moonshot call using a borrowed cursor into `remaining`.
/// - When `call_pending` is empty (the common path), scans `&remaining[*pos..]`
///   directly with zero copying of unread bytes.
/// - When `call_pending` holds an incomplete boundary fragment from an earlier
///   push, pulls at most `MAX_SEAM_HALF` bytes from `remaining` to resolve the
///   seam, then reconciles any unused pulled bytes back onto `*pos`.
#[allow(clippy::too_many_arguments)]
fn advance_call_with_cursor(
    call: &mut ActiveCall,
    call_pending: &mut String,
    cursor_offset: &mut usize,
    remaining: &str,
    pos: &mut usize,
    in_section: bool,
    is_open: bool,
    collect_calls: bool,
    finish: bool,
) -> (CallOutcome, Option<String>) {
    if call_pending.is_empty() {
        let slice = &remaining[*pos..];
        let (outcome, consumed, keep_tail) = if is_open {
            step_open_call_slice(
                call,
                slice,
                cursor_offset,
                in_section,
                collect_calls,
                finish,
            )
        } else {
            step_k2_call_slice(
                call,
                slice,
                cursor_offset,
                in_section,
                collect_calls,
                finish,
            )
        };
        *pos += consumed;
        if let Some(tail) = keep_tail {
            call_pending.push_str(tail);
        }
        return (outcome, None);
    }

    // Seam path: pull at most `MAX_SEAM_HALF` bytes from `remaining`.
    let pulled = if *pos < remaining.len() {
        let head = head_slice_max_bytes(&remaining[*pos..], MAX_SEAM_HALF);
        call_pending.push_str(head);
        *pos += head.len();
        head.len()
    } else {
        0
    };
    let local_finish = finish && *pos == remaining.len();
    let (outcome, consumed, keep_tail) = if is_open {
        step_open_call_slice(
            call,
            call_pending.as_str(),
            cursor_offset,
            in_section,
            collect_calls,
            local_finish,
        )
    } else {
        step_k2_call_slice(
            call,
            call_pending.as_str(),
            cursor_offset,
            in_section,
            collect_calls,
            local_finish,
        )
    };
    if matches!(outcome, CallOutcome::NeedMore) {
        if let Some(tail) = keep_tail {
            let tail_len = tail.len();
            let drain_len = call_pending.len().saturating_sub(tail_len);
            if drain_len > 0 {
                call_pending.drain(..drain_len);
            }
        } else if consumed > 0 {
            call_pending.drain(..consumed);
        }
        return (CallOutcome::NeedMore, None);
    }

    // Transition occurred at `consumed` within `call_pending`.
    // Reconcile the unread tail `call_pending[consumed..]` back onto `*pos` so
    // any bytes pulled from `remaining` stay borrowed in `remaining`.
    let leftover = call_pending.len().saturating_sub(consumed);
    if leftover <= pulled {
        *pos -= leftover;
        call_pending.clear();
        (outcome, None)
    } else {
        *pos -= pulled;
        let prefix_len = leftover - pulled;
        let prefix = call_pending[consumed..consumed + prefix_len].to_owned();
        call_pending.clear();
        (outcome, Some(prefix))
    }
}

enum GapOutcome {
    NeedMore,
    StartCall {
        call_start: usize,
        after_opener_offset: usize,
        consumed: usize,
        extra_prefix: String,
    },
    CloseSection {
        end_offset: usize,
        consumed: usize,
        extra_prefix: String,
    },
    OuterOpener {
        boundary_offset: usize,
        consumed: usize,
        extra_prefix: String,
    },
}

/// Literal-aware incremental scanner for bytes inside a K2 or Moonshot section
/// gap (`in_call == None`). Advances an iterative cursor over `raw` without
/// copying the unread tail of `raw`.
fn step_section_gap(
    gap: &mut SectionGapState,
    raw: &str,
    allowed: &[KimiToken],
    call_opener: KimiToken,
    section_closer: KimiToken,
    finish: bool,
) -> GapOutcome {
    let mut raw_pos = 0usize;
    loop {
        let remaining = &raw[raw_pos..];

        // Only a confirmed, non-literal close reaches this boundary. Keep
        // at most a separator prefix across pushes and replay it on mismatch.
        if section_closer == KimiToken::CloseToolsBare
            && let Some(prefix) = gap.pending.strip_prefix(CLOSE_TOOLS_BARE)
            && let Some(needed) = SEP.strip_prefix(prefix)
        {
            let bare_end = gap.pending_offset + CLOSE_TOOLS_BARE.len();
            if remaining.starts_with(needed) {
                return GapOutcome::CloseSection {
                    end_offset: bare_end + SEP.len(),
                    consumed: raw_pos + needed.len(),
                    extra_prefix: String::new(),
                };
            }
            if !finish && needed.starts_with(remaining) {
                gap.pending.push_str(remaining);
                return GapOutcome::NeedMore;
            }
            return GapOutcome::CloseSection {
                end_offset: bare_end,
                consumed: raw_pos,
                extra_prefix: prefix.to_owned(),
            };
        }

        let (head, next_pos, chunk_finish) = if !remaining.is_empty()
            && let Some(split) = earliest_split_for_lexer(
                &gap.pending,
                gap.lexer.buffered_tail(),
                remaining,
                allowed,
            ) {
            (&remaining[..split], raw_pos + split, false)
        } else {
            (remaining, raw.len(), finish)
        };

        let pieces = gap.lexer.push_pieces(head, chunk_finish, None);
        let mut iter = pieces.into_iter();
        while let Some(piece) = iter.next() {
            let piece_start = gap.emitted_offset;
            gap.emitted_offset += piece.text.len();

            if piece.literal {
                gap.pending.clear();
                gap.escaped_lt_offsets.clear();
                continue;
            }

            if gap.pending.is_empty() {
                gap.pending_offset = piece_start;
            }
            if piece.escaped_start && piece.text.starts_with('<') {
                gap.escaped_lt_offsets.push(piece_start);
            }
            gap.pending.push_str(&piece.text);

            loop {
                match find_next_token(&gap.pending, 0, allowed, false) {
                    TokenMatch::Found { pos, token, len } => {
                        let tok_abs_start = gap.pending_offset + pos;
                        if gap.take_escaped_lt(tok_abs_start) {
                            gap.pending.drain(..pos + len);
                            gap.pending_offset += pos + len;
                            gap.prune_escaped_lt();
                            continue;
                        }
                        let tok_abs_end = tok_abs_start + len;
                        let mut extra_prefix = if token == call_opener || token == section_closer {
                            gap.pending.split_off(pos + len)
                        } else {
                            gap.pending.split_off(pos)
                        };
                        gap.pending.clear();
                        gap.escaped_lt_offsets.clear();
                        for leftover in iter {
                            extra_prefix.push_str(&leftover.text);
                        }

                        if token == call_opener {
                            return GapOutcome::StartCall {
                                call_start: tok_abs_start,
                                after_opener_offset: tok_abs_end,
                                consumed: next_pos,
                                extra_prefix,
                            };
                        }
                        if token == section_closer {
                            return GapOutcome::CloseSection {
                                end_offset: tok_abs_end,
                                consumed: next_pos,
                                extra_prefix,
                            };
                        }
                        return GapOutcome::OuterOpener {
                            boundary_offset: tok_abs_start,
                            consumed: next_pos,
                            extra_prefix,
                        };
                    }
                    TokenMatch::WaitAt(pos) => {
                        if pos > 0 {
                            gap.pending.drain(..pos);
                            gap.pending_offset += pos;
                            gap.prune_escaped_lt();
                        }
                        break;
                    }
                    TokenMatch::None => {
                        let keep = max_partial_suffix_len(&gap.pending, allowed);
                        let drop_len = gap.pending.len().saturating_sub(keep);
                        if drop_len > 0 {
                            gap.pending.drain(..drop_len);
                            gap.pending_offset += drop_len;
                            gap.prune_escaped_lt();
                        }
                        break;
                    }
                }
            }
        }

        raw_pos = next_pos;
        if raw_pos >= raw.len() {
            if chunk_finish {
                while let TokenMatch::Found { pos, token, len } =
                    find_next_token(&gap.pending, 0, allowed, true)
                {
                    let tok_abs_start = gap.pending_offset + pos;
                    if gap.take_escaped_lt(tok_abs_start) {
                        gap.pending.drain(..pos + len);
                        gap.pending_offset += pos + len;
                        gap.prune_escaped_lt();
                        continue;
                    }
                    let tok_abs_end = tok_abs_start + len;
                    if token == call_opener {
                        let extra_prefix = gap.pending.split_off(pos + len);
                        gap.pending.clear();
                        gap.escaped_lt_offsets.clear();
                        return GapOutcome::StartCall {
                            call_start: tok_abs_start,
                            after_opener_offset: tok_abs_end,
                            consumed: raw_pos,
                            extra_prefix,
                        };
                    }
                    if token == section_closer {
                        let extra_prefix = gap.pending.split_off(pos + len);
                        gap.pending.clear();
                        gap.escaped_lt_offsets.clear();
                        return GapOutcome::CloseSection {
                            end_offset: tok_abs_end,
                            consumed: raw_pos,
                            extra_prefix,
                        };
                    }
                    let extra_prefix = gap.pending.split_off(pos);
                    gap.pending.clear();
                    gap.escaped_lt_offsets.clear();
                    return GapOutcome::OuterOpener {
                        boundary_offset: tok_abs_start,
                        consumed: raw_pos,
                        extra_prefix,
                    };
                }
                gap.pending.clear();
                gap.escaped_lt_offsets.clear();
            }
            return GapOutcome::NeedMore;
        }
    }
}

fn consume_arguments(
    call: &mut ActiveCall,
    mut json: JsonArgState,
    rest: &str,
    closers: &[&str],
    collect: bool,
) -> (usize, bool) {
    let consumed = json.advance(rest, closers);
    if collect {
        call.args_buf.push_str(&rest[..consumed]);
    }
    let complete = matches!(json, JsonArgState::Done);
    call.phase = if complete {
        CallPhase::AfterArgs
    } else {
        CallPhase::Args(json)
    };
    (consumed, complete)
}

/// Borrowed-slice stepper for a K2 call. Returns `(outcome, consumed_bytes, keep_tail)`
/// where `keep_tail` (only set on `NeedMore` when `!finish`) is the tiny
/// incomplete boundary suffix to retain in `call_pending`.
fn step_k2_call_slice<'a>(
    call: &mut ActiveCall,
    slice: &'a str,
    cursor_offset: &mut usize,
    in_section: bool,
    collect_calls: bool,
    finish: bool,
) -> (CallOutcome, usize, Option<&'a str>) {
    let mut pos = 0usize;
    loop {
        let rest = &slice[pos..];
        match call.phase {
            CallPhase::Header => {
                let allowed = if in_section {
                    K2_HEADER_SECTION_TOKENS
                } else {
                    K2_HEADER_SINGLE_TOKENS
                };
                match find_next_token(rest, 0, allowed, finish) {
                    TokenMatch::Found {
                        pos: rel,
                        token,
                        len,
                    } => match token {
                        KimiToken::ArgBegin => {
                            if collect_calls {
                                call.header_buf.push_str(&rest[..rel]);
                            }
                            pos += rel + len;
                            *cursor_offset += rel + len;
                            call.phase = CallPhase::Args(JsonArgState::AwaitingStart);
                            continue;
                        }
                        KimiToken::CallEnd => {
                            pos += rel + len;
                            *cursor_offset += rel + len;
                            return (
                                CallOutcome::ClosedMalformed {
                                    end_offset: *cursor_offset,
                                },
                                pos,
                                None,
                            );
                        }
                        KimiToken::SectionEnd => {
                            pos += rel + len;
                            *cursor_offset += rel + len;
                            return (
                                CallOutcome::SectionClosed {
                                    end_offset: *cursor_offset,
                                },
                                pos,
                                None,
                            );
                        }
                        KimiToken::CallBegin if in_section => {
                            let next_start = *cursor_offset + rel;
                            pos += rel + len;
                            *cursor_offset += rel + len;
                            return (
                                CallOutcome::RestartInSection {
                                    next_call_start: next_start,
                                },
                                pos,
                                None,
                            );
                        }
                        _ => {
                            let boundary_offset = *cursor_offset + rel;
                            pos += rel;
                            *cursor_offset += rel;
                            return (CallOutcome::BoundaryToOuter { boundary_offset }, pos, None);
                        }
                    },
                    TokenMatch::WaitAt(rel) => {
                        if rel > 0 {
                            if collect_calls {
                                call.header_buf.push_str(&rest[..rel]);
                            }
                            *cursor_offset += rel;
                        }
                        return (CallOutcome::NeedMore, slice.len(), Some(&rest[rel..]));
                    }
                    TokenMatch::None => {
                        if finish {
                            *cursor_offset += rest.len();
                            return (CallOutcome::NeedMore, slice.len(), None);
                        }
                        let keep = max_partial_suffix_len(rest, allowed);
                        let drop_len = rest.len().saturating_sub(keep);
                        if drop_len > 0 {
                            if collect_calls {
                                call.header_buf.push_str(&rest[..drop_len]);
                            }
                            *cursor_offset += drop_len;
                        }
                        return (
                            CallOutcome::NeedMore,
                            slice.len(),
                            (keep > 0).then_some(&rest[drop_len..]),
                        );
                    }
                }
            }
            CallPhase::Args(json) => {
                let closers: &[&str] = if in_section {
                    &[CALL_END, SECTION_END]
                } else {
                    &[CALL_END]
                };
                let (consumed, complete) =
                    consume_arguments(call, json, rest, closers, collect_calls);
                pos += consumed;
                *cursor_offset += consumed;
                if !complete {
                    return (
                        CallOutcome::NeedMore,
                        slice.len(),
                        (pos < slice.len()).then_some(&slice[pos..]),
                    );
                }
            }
            CallPhase::AfterArgs => {
                let allowed = if in_section {
                    K2_AFTER_ARGS_SECTION_TOKENS
                } else {
                    K2_AFTER_ARGS_SINGLE_TOKENS
                };
                match find_next_token(rest, 0, allowed, finish) {
                    TokenMatch::Found {
                        pos: rel,
                        token,
                        len,
                    } => match token {
                        KimiToken::CallEnd => {
                            if collect_calls {
                                call.args_buf.push_str(&rest[..rel]);
                            }
                            pos += rel + len;
                            *cursor_offset += rel + len;
                            let end_offset = *cursor_offset;
                            return (
                                CallOutcome::ClosedClean {
                                    call_span: call.call_start..end_offset,
                                    header: std::mem::take(&mut call.header_buf),
                                    args: std::mem::take(&mut call.args_buf),
                                    end_offset,
                                },
                                pos,
                                None,
                            );
                        }
                        KimiToken::SectionEnd => {
                            pos += rel + len;
                            *cursor_offset += rel + len;
                            return (
                                CallOutcome::SectionClosed {
                                    end_offset: *cursor_offset,
                                },
                                pos,
                                None,
                            );
                        }
                        KimiToken::CallBegin if in_section => {
                            let next_start = *cursor_offset + rel;
                            pos += rel + len;
                            *cursor_offset += rel + len;
                            return (
                                CallOutcome::RestartInSection {
                                    next_call_start: next_start,
                                },
                                pos,
                                None,
                            );
                        }
                        _ => {
                            let boundary_offset = *cursor_offset + rel;
                            pos += rel;
                            *cursor_offset += rel;
                            return (CallOutcome::BoundaryToOuter { boundary_offset }, pos, None);
                        }
                    },
                    TokenMatch::WaitAt(rel) => {
                        if rel > 0 {
                            if collect_calls {
                                call.args_buf.push_str(&rest[..rel]);
                            }
                            *cursor_offset += rel;
                        }
                        return (CallOutcome::NeedMore, slice.len(), Some(&rest[rel..]));
                    }
                    TokenMatch::None => {
                        if finish {
                            *cursor_offset += rest.len();
                            return (CallOutcome::NeedMore, slice.len(), None);
                        }
                        let keep = max_partial_suffix_len(rest, allowed);
                        let drop_len = rest.len().saturating_sub(keep);
                        if drop_len > 0 {
                            if collect_calls {
                                call.args_buf.push_str(&rest[..drop_len]);
                            }
                            *cursor_offset += drop_len;
                        }
                        return (
                            CallOutcome::NeedMore,
                            slice.len(),
                            (keep > 0).then_some(&rest[drop_len..]),
                        );
                    }
                }
            }
        }
    }
}

/// Borrowed-slice stepper for a Moonshot `<|open|>call` envelope.
fn step_open_call_slice<'a>(
    call: &mut ActiveCall,
    slice: &'a str,
    cursor_offset: &mut usize,
    in_tools: bool,
    collect_calls: bool,
    finish: bool,
) -> (CallOutcome, usize, Option<&'a str>) {
    let mut pos = 0usize;
    loop {
        let rest = &slice[pos..];
        match call.phase {
            CallPhase::Header => {
                let allowed = if in_tools {
                    OPEN_HEADER_TOOLS_TOKENS
                } else {
                    OPEN_HEADER_SINGLE_TOKENS
                };
                match find_next_token(rest, 0, allowed, finish) {
                    TokenMatch::Found {
                        pos: rel,
                        token,
                        len,
                    } => match token {
                        KimiToken::Sep => {
                            if collect_calls {
                                call.header_buf.push_str(&rest[..rel]);
                            }
                            pos += rel + len;
                            *cursor_offset += rel + len;
                            call.phase = CallPhase::Args(JsonArgState::AwaitingStart);
                            continue;
                        }
                        KimiToken::CloseCallBare => {
                            pos += rel + len;
                            *cursor_offset += rel + len;
                            return (
                                CallOutcome::ClosedMalformed {
                                    end_offset: *cursor_offset,
                                },
                                pos,
                                None,
                            );
                        }
                        KimiToken::CloseToolsBare => {
                            pos += rel + len;
                            *cursor_offset += rel + len;
                            return (
                                CallOutcome::SectionClosed {
                                    end_offset: *cursor_offset,
                                },
                                pos,
                                None,
                            );
                        }
                        KimiToken::OpenCallPrefix if in_tools => {
                            let next_start = *cursor_offset + rel;
                            pos += rel + len;
                            *cursor_offset += rel + len;
                            return (
                                CallOutcome::RestartInSection {
                                    next_call_start: next_start,
                                },
                                pos,
                                None,
                            );
                        }
                        _ => {
                            let boundary_offset = *cursor_offset + rel;
                            pos += rel;
                            *cursor_offset += rel;
                            return (CallOutcome::BoundaryToOuter { boundary_offset }, pos, None);
                        }
                    },
                    TokenMatch::WaitAt(rel) => {
                        if rel > 0 {
                            if collect_calls {
                                call.header_buf.push_str(&rest[..rel]);
                            }
                            *cursor_offset += rel;
                        }
                        return (CallOutcome::NeedMore, slice.len(), Some(&rest[rel..]));
                    }
                    TokenMatch::None => {
                        if finish {
                            *cursor_offset += rest.len();
                            return (CallOutcome::NeedMore, slice.len(), None);
                        }
                        let keep = max_partial_suffix_len(rest, allowed);
                        let drop_len = rest.len().saturating_sub(keep);
                        if drop_len > 0 {
                            if collect_calls {
                                call.header_buf.push_str(&rest[..drop_len]);
                            }
                            *cursor_offset += drop_len;
                        }
                        return (
                            CallOutcome::NeedMore,
                            slice.len(),
                            (keep > 0).then_some(&rest[drop_len..]),
                        );
                    }
                }
            }
            CallPhase::Args(json) => {
                let closers: &[&str] = if in_tools {
                    &[CLOSE_CALL_BARE, CLOSE_TOOLS_BARE]
                } else {
                    &[CLOSE_CALL_BARE]
                };
                let (consumed, complete) =
                    consume_arguments(call, json, rest, closers, collect_calls);
                pos += consumed;
                *cursor_offset += consumed;
                if !complete {
                    return (
                        CallOutcome::NeedMore,
                        slice.len(),
                        (pos < slice.len()).then_some(&slice[pos..]),
                    );
                }
            }
            CallPhase::AfterArgs => {
                let allowed = if in_tools {
                    OPEN_AFTER_ARGS_TOOLS_TOKENS
                } else {
                    OPEN_AFTER_ARGS_SINGLE_TOKENS
                };
                match find_next_token(rest, 0, allowed, finish) {
                    TokenMatch::Found {
                        pos: rel,
                        token,
                        len,
                    } => match token {
                        KimiToken::CloseCallBare => {
                            if collect_calls {
                                call.args_buf.push_str(&rest[..rel]);
                            }
                            pos += rel + len;
                            *cursor_offset += rel + len;
                            let end_offset = *cursor_offset;
                            return (
                                CallOutcome::ClosedClean {
                                    call_span: call.call_start..end_offset,
                                    header: std::mem::take(&mut call.header_buf),
                                    args: std::mem::take(&mut call.args_buf),
                                    end_offset,
                                },
                                pos,
                                None,
                            );
                        }
                        KimiToken::CloseToolsBare => {
                            pos += rel + len;
                            *cursor_offset += rel + len;
                            return (
                                CallOutcome::SectionClosed {
                                    end_offset: *cursor_offset,
                                },
                                pos,
                                None,
                            );
                        }
                        KimiToken::OpenCallPrefix if in_tools => {
                            let next_start = *cursor_offset + rel;
                            pos += rel + len;
                            *cursor_offset += rel + len;
                            return (
                                CallOutcome::RestartInSection {
                                    next_call_start: next_start,
                                },
                                pos,
                                None,
                            );
                        }
                        _ => {
                            let boundary_offset = *cursor_offset + rel;
                            pos += rel;
                            *cursor_offset += rel;
                            return (CallOutcome::BoundaryToOuter { boundary_offset }, pos, None);
                        }
                    },
                    TokenMatch::WaitAt(rel) => {
                        if rel > 0 {
                            if collect_calls {
                                call.args_buf.push_str(&rest[..rel]);
                            }
                            *cursor_offset += rel;
                        }
                        return (CallOutcome::NeedMore, slice.len(), Some(&rest[rel..]));
                    }
                    TokenMatch::None => {
                        if finish {
                            *cursor_offset += rest.len();
                            return (CallOutcome::NeedMore, slice.len(), None);
                        }
                        let keep = max_partial_suffix_len(rest, allowed);
                        let drop_len = rest.len().saturating_sub(keep);
                        if drop_len > 0 {
                            if collect_calls {
                                call.args_buf.push_str(&rest[..drop_len]);
                            }
                            *cursor_offset += drop_len;
                        }
                        return (
                            CallOutcome::NeedMore,
                            slice.len(),
                            (keep > 0).then_some(&rest[drop_len..]),
                        );
                    }
                }
            }
        }
    }
}

/// Extend confirmed calls only across their own delimiters. The display
/// filter also hides incomplete sections and prose in gaps, neither of
/// which can authorize a preceding bare invocation.
pub(super) fn include_call_delimiters(text: &str, decoded: &mut KimiDecoded) {
    let mut remaining = decoded.calls.as_mut_slice();
    for span in &decoded.strip_ranges {
        let count = remaining
            .iter()
            .take_while(|c| c.span.start < span.end)
            .count();
        let (calls, tail) = remaining.split_at_mut(count);
        remaining = tail;
        let raw = &text[span.clone()];
        let (open, close, separator) =
            if raw.starts_with(SECTION_BEGIN) && raw.ends_with(SECTION_END) {
                (SECTION_BEGIN, SECTION_END, "")
            } else if raw.starts_with(OPEN_TOOLS) && raw.ends_with(CLOSE_TOOLS_WITH_SEP) {
                (OPEN_TOOLS, CLOSE_TOOLS_WITH_SEP, SEP)
            } else if raw.starts_with(OPEN_TOOLS) && raw.ends_with(CLOSE_TOOLS_BARE) {
                (OPEN_TOOLS, CLOSE_TOOLS_BARE, SEP)
            } else {
                continue;
            };
        super::include_call_delimiters(
            text,
            calls,
            span.clone(),
            span.start + open.len()..span.end - close.len(),
            separator,
        );
    }
}

/// Decode all Kimi / Moonshot tool-call envelopes in `text` in a single O(n)
/// pass using the exact same iterative boundary state machine as streaming.
pub(super) fn decode(text: &str) -> KimiDecoded {
    let mut engine = KimiStreamEngine::new_decoder();
    let _ = engine.push(text, true);
    engine.decoded
}
