//! Fallback parser for degraded tool calls in LLM text output.
//!
//! Some models emit tool calls as text instead of using the OpenAI function-calling
//! protocol (`delta.tool_calls`).  Two degradation patterns are handled:
//!
//! 1. **`<invoke>` XML**: structured XML blocks with `<parameter>` children.
//! 2. **`<tool_call>` text**: corrupted function-call syntax like
//!    `<tool_call>bash)(echo hello)` or `<tool_call>grep}{pattern: "x"}`.
//!
//! When the structured `tool_calls` array is empty but the text contains either
//! pattern, this module extracts them into the same `Vec<Value>` shape the rest
//! of the pipeline expects.
//!
//! **False-positive guard**: `<tool_call>` blocks are ambiguous, so a response
//! dominated by non-tag text is not executed. Bare `<invoke>` blocks are
//! accepted only as a terminal call suffix; the explicit DSML `tool_calls`
//! wrapper is stronger evidence and may be surrounded by prose.

use serde_json::{Value, json};
use std::ops::Range;
use std::sync::OnceLock;
use uuid::Uuid;

mod dsml;
mod kimi;
pub use dsml::DsmlToolCallStreamFilter;

/// Maximum ratio of non-XML text to total text before we refuse to treat the
/// content as degraded `<tool_call>` blocks.  0.20 = if more than 20% of the
/// content is plain prose surrounding the tags, it's probably a normal
/// response that happens to mention the format.
const MAX_NON_XML_RATIO: f64 = 0.20;

/// Try to extract tool calls from XML `<invoke>` blocks in `text`.
///
/// Returns `Some(tool_calls)` (non-empty) on success, `None` if no valid
/// invocations were found or if the text looks like a normal response that
/// merely *mentions* `<invoke>` XML.
///
/// Each returned value matches the OpenAI `tool_calls` element shape:
///
/// ```json
/// { "id": "...", "type": "function", "function": { "name": "...", "arguments": "{...}" } }
/// ```
pub fn parse_xml_tool_calls(text: &str) -> Option<Vec<Value>> {
    let calls = dsml::decode(text)
        .calls
        .into_iter()
        .filter(|call| {
            matches!(
                call.format,
                DegradedCallFormat::BareInvoke | DegradedCallFormat::DsmlInvoke
            )
        })
        .map(|call| call.call)
        .collect::<Vec<_>>();
    (!calls.is_empty()).then_some(calls)
}

/// Remove explicit DSML and Kimi/Moonshot native tool-call envelopes from a
/// complete or partial provider payload before it is rendered or embedded in
/// an interruption message.
#[must_use]
pub fn filter_dsml_tool_call_markup_for_display(text: &str) -> String {
    let mut filter = DsmlToolCallStreamFilter::default();
    let mut out = filter.push(text);
    out.push_str(&filter.finish());
    out
}

/// Single-pass degraded tool-call analysis shared across recovery, stripping,
/// and Kimi/Moonshot native markup validation so callers never re-lex or
/// re-parse the same response multiple times.
#[derive(Debug, Clone, Default)]
pub struct DegradedToolCallAnalysis {
    pub calls: Vec<Value>,
    pub stripped_text: String,
    pub has_kimi_markup: bool,
    pub has_unparseable_kimi_markup: bool,
}

/// Analyze `text` once for degraded tool calls, display-stripped text, and
/// Kimi/Moonshot native markup presence.
#[must_use]
pub fn analyze_degraded_tool_calls(text: &str) -> DegradedToolCallAnalysis {
    let parsed = parse_degraded_response(text);
    let stripped_text = finish_strip_from_parsed(text, &parsed);
    DegradedToolCallAnalysis {
        calls: parsed.calls,
        stripped_text,
        has_kimi_markup: parsed.has_kimi_markup,
        has_unparseable_kimi_markup: parsed.has_unparseable_kimi_markup,
    }
}

/// Returns `true` when `text` contains unparseable or truncated native
/// tool-call markup (e.g. leaked Kimi / Moonshot control tokens) outside
/// Markdown/HTML literals that could not be recovered into valid tool calls.
#[must_use]
pub fn has_unparseable_degraded_tool_markup(text: &str) -> bool {
    let decoded = kimi::decode(text);
    decoded.has_unparseable_leak && decoded.calls.is_empty()
}

/// Returns `true` when `text` contains any Kimi / Moonshot native tool-call
/// markup outside Markdown/HTML literals (either syntactically valid calls or
/// truncated/unparseable envelopes).
#[must_use]
pub fn has_kimi_degraded_tool_markup(text: &str) -> bool {
    let decoded = kimi::decode(text);
    decoded.has_unparseable_leak || !decoded.strip_ranges.is_empty()
}

// ─── <tool_call> Fallback ────────────────────────────────────────────────────

/// Parse the inner content of a `<tool_call>…</tool_call>` block.
///
/// Handles patterns like:
/// - `tool_name)(args)` — parenthesized args
/// - `tool_name}{json}` — JSON-like args with leading `}`
/// - `tool_name({"key":"val"})` — function-call style
/// - `tool_name {"key":"val"}` — space-separated JSON
fn parse_single_tool_call_tag(inner: &str) -> Option<Value> {
    if inner.is_empty() {
        return None;
    }

    // Extract tool name: first contiguous word chars (a-z, A-Z, 0-9, _, -)
    let name_end = inner
        .find(|c: char| !c.is_alphanumeric() && c != '_' && c != '-')
        .unwrap_or(inner.len());
    let name = &inner[..name_end];
    if name.is_empty() {
        return None;
    }

    // Remainder after tool name
    let rest = inner[name_end..].trim();

    // Try to recover arguments
    let arguments = recover_tool_call_args(rest);

    let id = format!("tcfb_{}", &Uuid::new_v4().to_string()[..8]);
    Some(json!({
        "id": id,
        "type": "function",
        "function": {
            "name": name,
            "arguments": arguments,
        }
    }))
}

/// Best-effort argument recovery from corrupted tool call remainder.
fn recover_tool_call_args(rest: &str) -> String {
    if rest.is_empty() {
        return "{}".to_string();
    }

    // Strip leading delimiters: `)`, `}`, `(`, `{`, `:` that are syntax noise
    let cleaned = rest.trim_start_matches([')', '(', '}', '{', ':', ' ']);

    // If what remains looks like JSON (starts with { after cleanup), try to parse it
    if let Some(json_start) = rest.find('{') {
        let json_candidate = &rest[json_start..];
        // Find matching closing brace
        if let Some(json_str) = extract_balanced_braces(json_candidate) {
            if serde_json::from_str::<Value>(json_str).is_ok() {
                return json_str.to_string();
            }
        }
    }

    // If it looks like parenthesized args: )(content) or (content)
    if let (Some(open), Some(close)) = (rest.find('('), rest.rfind(')')) {
        if open < close {
            let arg_content = &rest[open + 1..close];
            if !arg_content.is_empty() {
                // If the content is valid JSON object, use it directly
                if let Ok(v) = serde_json::from_str::<Value>(arg_content) {
                    if v.is_object() {
                        return arg_content.to_string();
                    }
                }
                // Best-effort: wrap as {"command": "..."} — works for bash/shell.
                // For other tools the executor will return an error, triggering retry.
                // Use serde_json to guarantee valid JSON (escapes control chars,
                // quotes, backslashes, and non-ASCII correctly).
                return serde_json::json!({ "command": arg_content }).to_string();
            }
        }
    }

    // Last resort: if cleaned text is non-empty, wrap as command
    if !cleaned.is_empty() {
        return serde_json::json!({ "command": cleaned }).to_string();
    }

    "{}".to_string()
}

/// Extract a balanced `{…}` substring from the start of `s`.
fn extract_balanced_braces(s: &str) -> Option<&str> {
    if !s.starts_with('{') {
        return None;
    }
    let mut depth = 0i32;
    let mut in_string = false;
    let mut escape = false;
    for (i, c) in s.char_indices() {
        if escape {
            escape = false;
            continue;
        }
        if c == '\\' && in_string {
            escape = true;
            continue;
        }
        if c == '"' {
            in_string = !in_string;
            continue;
        }
        if in_string {
            continue;
        }
        match c {
            '{' => depth += 1,
            '}' => {
                depth -= 1;
                if depth == 0 {
                    return Some(&s[..=i]);
                }
            }
            _ => {}
        }
    }
    None
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum DegradedCallFormat {
    BareInvoke,
    DsmlInvoke,
    ToolCallTag,
    KimiK2,
    Moonshot,
}

#[derive(Debug, Clone)]
struct ParsedDegradedCall {
    /// Byte offset in the original provider response.  Keeping the offset
    /// here makes mixed fallback formats deterministic instead of giving one
    /// syntax family precedence over another.
    span: Range<usize>,
    format: DegradedCallFormat,
    call: Value,
}

#[derive(Debug, Default)]
struct ParsedDegradedResponse {
    calls: Vec<Value>,
    /// Exact source ranges accepted as bare (`<invoke>`/`<tool_call>`) syntax.
    /// The strip path uses these same ranges, so it cannot remove a candidate
    /// rejected by the parse/ambiguity policy.
    strip_ranges: Vec<Range<usize>>,
    /// Exact Kimi/Moonshot envelope ranges identified during the single-pass
    /// incremental decode, reused during stripping without re-parsing.
    kimi_strip_ranges: Vec<Range<usize>>,
    /// DSML + Kimi projected text and literal ranges already computed by the
    /// single-pass incremental engine.
    kimi_visible_text: String,
    kimi_visible_literals: Vec<Range<usize>>,
    has_kimi_markup: bool,
    has_unparseable_kimi_markup: bool,
}

fn degraded_call_identity(call: &Value) -> Option<(String, String)> {
    let function = call.get("function")?.as_object()?;
    let name = function.get("name")?.as_str()?.trim();
    let arguments = function.get("arguments")?.as_str()?.trim();
    if name.is_empty() || arguments.is_empty() {
        return None;
    }
    Some((
        name.to_string(),
        crate::stall::canonical_tool_args(arguments),
    ))
}

fn select_non_overlapping(mut candidates: Vec<ParsedDegradedCall>) -> Vec<ParsedDegradedCall> {
    // Prefer the outer block when two candidates start at the same byte. A
    // valid outer call owns any markup appearing in its argument text; nested
    // scans are never independent calls.
    candidates.sort_by(|left, right| {
        left.span
            .start
            .cmp(&right.span.start)
            .then_with(|| right.span.end.cmp(&left.span.end))
    });
    let mut last_end = 0;
    candidates.retain(|candidate| {
        if candidate.span.start < last_end {
            return false;
        }
        last_end = candidate.span.end;
        true
    });
    candidates
}

fn include_call_delimiters(
    text: &str,
    calls: &mut [ParsedDegradedCall],
    envelope: Range<usize>,
    body: Range<usize>,
    separator: &str,
) {
    let Some((first, rest)) = calls.split_first_mut() else {
        return;
    };
    if body.start > first.span.start || !text[body.start..first.span.start].trim().is_empty() {
        return;
    }
    first.span.start = envelope.start;
    let mut previous = first;
    for call in rest {
        if text[previous.span.end..call.span.start].trim() == separator {
            previous.span.end = call.span.start;
        }
        previous = call;
    }
    if let Some(gap) = text.get(previous.span.end..body.end).map(str::trim)
        && (gap.is_empty() || gap == separator)
    {
        previous.span.end = envelope.end;
    }
}

fn bare_invokes_form_terminal_suffix(text: &str, candidates: &[ParsedDegradedCall]) -> bool {
    let Some(first_bare_index) = candidates
        .iter()
        .position(|call| call.format == DegradedCallFormat::BareInvoke)
    else {
        return true;
    };
    // A normal prose prefix is allowed, but once a bare invoke begins only
    // confirmed call block may separate it from another block and from the
    // response terminus. This permits an adjacent fallback syntax while
    // preventing explanatory trailing text from being executed.
    let trailing = &candidates[first_bare_index..];
    trailing
        .windows(2)
        .all(|pair| text[pair[0].span.end..pair[1].span.start].trim().is_empty())
        && text[trailing.last().unwrap().span.end..].trim().is_empty()
}

fn remove_ranges(text: &str, ranges: &[Range<usize>]) -> String {
    if ranges.is_empty() {
        return text.to_string();
    }
    let mut sorted = ranges.to_vec();
    sorted.sort_by_key(|range| (range.start, range.end));
    let mut output = String::with_capacity(text.len());
    let mut cursor = 0;
    for range in sorted {
        if range.start < cursor || range.end > text.len() {
            continue;
        }
        output.push_str(&text[cursor..range.start]);
        cursor = range.end;
    }
    output.push_str(&text[cursor..]);
    output.trim().to_string()
}

fn parse_degraded_response(text: &str) -> ParsedDegradedResponse {
    let mut kimi_decoded = kimi::decode(text);
    let has_kimi_markup =
        kimi_decoded.has_unparseable_leak || !kimi_decoded.strip_ranges.is_empty();
    let has_unparseable_kimi_markup =
        kimi_decoded.has_unparseable_leak && kimi_decoded.calls.is_empty();

    let mut candidates = dsml::decode_tags(text, &kimi_decoded.dsml_tags).calls;
    candidates.retain(|call| !in_literal(&kimi_decoded.strip_ranges, call.span.start));
    if candidates
        .iter()
        .any(|call| call.format == DegradedCallFormat::BareInvoke)
    {
        kimi::include_call_delimiters(text, &mut kimi_decoded);
    }
    candidates.extend(kimi_decoded.calls);
    let mut parsed = select_non_overlapping(candidates);
    if !bare_invokes_form_terminal_suffix(text, &parsed) {
        parsed.retain(|call| call.format != DegradedCallFormat::BareInvoke);
    }

    // Only residual prose competes with ambiguous tool tags. Keep the
    // already ordered candidates in place through both admission checks.
    let mut residual = text.len();
    let mut tag_bytes = 0;
    for call in &parsed {
        match call.format {
            DegradedCallFormat::BareInvoke | DegradedCallFormat::DsmlInvoke => {
                residual -= call.span.len()
            }
            DegradedCallFormat::ToolCallTag => tag_bytes += call.span.len(),
            DegradedCallFormat::KimiK2 | DegradedCallFormat::Moonshot => {}
        }
    }
    if tag_bytes > 0 {
        residual = residual.saturating_sub(kimi_decoded.strip_ranges.iter().map(Range::len).sum());
        if residual.saturating_sub(tag_bytes) as f64 > MAX_NON_XML_RATIO * residual as f64 {
            parsed.retain(|call| call.format != DegradedCallFormat::ToolCallTag);
        }
    }
    if parsed.is_empty() {
        return ParsedDegradedResponse {
            calls: Vec::new(),
            strip_ranges: Vec::new(),
            kimi_strip_ranges: kimi_decoded.strip_ranges,
            kimi_visible_text: kimi_decoded.visible_text,
            kimi_visible_literals: kimi_decoded.visible_literals,
            has_kimi_markup,
            has_unparseable_kimi_markup,
        };
    }

    // Keep the nth occurrence of an operation only the first time any
    // encoding reaches n. Same-encoding repeats remain intentional.
    let mut calls = Vec::with_capacity(parsed.len());
    let mut strip_ranges = Vec::new();
    let mut seen = std::collections::HashMap::new();
    let mixed = parsed.iter().any(|call| call.format != parsed[0].format);
    for entry in parsed {
        if matches!(
            entry.format,
            DegradedCallFormat::BareInvoke | DegradedCallFormat::ToolCallTag
        ) {
            strip_ranges.push(entry.span);
        }
        if mixed && let Some(identity) = degraded_call_identity(&entry.call) {
            let counts = seen
                .entry(identity)
                .or_insert([0usize; DegradedCallFormat::Moonshot as usize + 1]);
            let previous = counts.iter().copied().max().unwrap_or_default();
            let count = &mut counts[entry.format as usize];
            *count += 1;
            if *count <= previous {
                continue;
            }
        }
        calls.push(entry.call);
    }

    ParsedDegradedResponse {
        calls,
        strip_ranges,
        kimi_strip_ranges: kimi_decoded.strip_ranges,
        kimi_visible_text: kimi_decoded.visible_text,
        kimi_visible_literals: kimi_decoded.visible_literals,
        has_kimi_markup,
        has_unparseable_kimi_markup,
    }
}

fn finish_strip_from_parsed(text: &str, parsed: &ParsedDegradedResponse) -> String {
    if parsed.strip_ranges.is_empty() {
        // Common path (pure prose, DSML, or Kimi): reuse the DSML + Kimi
        // projection already produced by the single-pass incremental engine
        // without re-lexing or re-parsing.
        let projected_text = if let Some(start) = truncated_degraded_tool_call_tail_start(
            &parsed.kimi_visible_text,
            &parsed.kimi_visible_literals,
        ) {
            parsed.kimi_visible_text[..start].trim_end()
        } else {
            &parsed.kimi_visible_text
        };
        return strip_residual_outside_literals(projected_text, &parsed.kimi_visible_literals);
    }

    // Bare `<invoke>` / `<tool_call>` spans were accepted alongside any Kimi
    // envelopes: remove both sets of accepted ranges in one pass without
    // re-decoding Kimi, then run DSML projection on the residual.
    let mut combined =
        Vec::with_capacity(parsed.strip_ranges.len() + parsed.kimi_strip_ranges.len());
    combined.extend(parsed.strip_ranges.iter().cloned());
    combined.extend(parsed.kimi_strip_ranges.iter().cloned());
    let after_accepted = remove_ranges(text, &combined);
    let projection = dsml::project_complete(&after_accepted);
    let text = if let Some(start) =
        truncated_degraded_tool_call_tail_start(&projection.text, &projection.literal)
    {
        projection.text[..start].trim_end()
    } else {
        &projection.text
    };
    strip_residual_outside_literals(text, &projection.literal)
}

/// Unified fallback for provider responses that contain only degraded text.
///
/// Native structured calls are handled by the caller before this function.
/// When fallback is needed, all independently confirmed syntax families are
/// merged in source order.  A duplicate represented once as `<invoke>` and
/// once as `<tool_call>` is executed once; two calls from the same syntax
/// family are preserved because they may be intentional repeated operations.
pub fn parse_degraded_tool_calls(text: &str) -> Option<Vec<Value>> {
    let parsed = parse_degraded_response(text);
    (!parsed.calls.is_empty()).then_some(parsed.calls)
}

/// Unified strip: remove exactly the ranges accepted by the unified parser.
/// Keeping parse and strip on one canonical decision prevents a rejected
/// explanatory block from being silently deleted just because another format
/// was accepted in the same response.
pub fn strip_degraded_tool_calls(text: &str) -> String {
    let parsed = parse_degraded_response(text);
    finish_strip_from_parsed(text, &parsed)
}

fn in_literal(ranges: &[Range<usize>], pos: usize) -> bool {
    ranges
        .get(ranges.partition_point(|range| range.end <= pos))
        .is_some_and(|range| range.contains(&pos))
}

fn truncated_degraded_tool_call_tail_start(text: &str, literal: &[Range<usize>]) -> Option<usize> {
    ["<invoke", "<tool_call"]
        .into_iter()
        .filter_map(|marker| text.rfind(marker).map(|pos| (marker, pos)))
        .filter(|(marker, pos)| {
            if in_literal(literal, *pos) {
                return false;
            }
            let tail = &text[*pos..];
            let closing = if *marker == "<invoke" {
                "</invoke>"
            } else {
                "</tool_call>"
            };
            !tail.contains(closing)
                && tag_starts_tool_block_line(text, *pos)
                && tail_looks_like_tool_block(tail)
        })
        .map(|(_, pos)| pos)
        .min()
}

fn tag_starts_tool_block_line(text: &str, pos: usize) -> bool {
    text[..pos]
        .rsplit_once('\n')
        .map(|(_, line)| line.trim().is_empty())
        .unwrap_or_else(|| text[..pos].trim().is_empty())
}

fn tail_looks_like_tool_block(tail: &str) -> bool {
    let first_line = tail.lines().next().unwrap_or(tail).trim_start();
    (first_line.starts_with("<invoke")
        && (first_line.contains("name=") || tail.contains("<parameter")))
        || (first_line.starts_with("<tool_call") && tail.contains("<function"))
}

/// Strip bare `<parameter=…>` and `<function=…>` fragments that aren't
/// wrapped in proper `<invoke>` blocks. These appear when models emit
/// degraded tool call syntax directly in text output (no `<invoke>` wrapper,
/// no valid XML quoting — just `<parameter=action> value`-style raw text).
///
/// Without this cleanup, the user sees raw tool-call markup leaking into the
/// transcript alongside the assistant's natural-language response.
#[cfg(test)]
fn strip_residual_xml_fragments(text: &str) -> String {
    strip_residual_outside_literals(text, &[])
}

fn strip_residual_outside_literals(text: &str, literal: &[Range<usize>]) -> String {
    let mut output = String::with_capacity(text.len());
    let mut cursor = 0;
    let mut changed = false;
    let mut append = |run: &str, output: &mut String| {
        if let Some(clean) = cleanup_residual_run(run) {
            changed = true;
            output.push_str(&clean);
        } else {
            output.push_str(run);
        }
    };
    for range in literal {
        if range.start >= text.len() {
            break;
        }
        append(&text[cursor..range.start], &mut output);
        let end = range.end.min(text.len());
        output.push_str(&text[range.start..end]);
        cursor = end;
    }
    append(&text[cursor..], &mut output);
    if changed {
        output.trim().to_owned()
    } else {
        output
    }
}

fn cleanup_residual_run(text: &str) -> Option<String> {
    use regex::Regex;

    if !text.contains("<parameter=") && !text.contains("<function=") {
        return None;
    }

    // `<parameter=KEY>` or `<parameter=KEY>VALUE` — strip tag and the
    // immediately-following word (the "value") when present on the same line.
    static RE_PARAM: OnceLock<Regex> = OnceLock::new();
    let re_param = RE_PARAM.get_or_init(|| Regex::new(r"<parameter=[^>]+>\s*\S*").unwrap());

    // `<function=NAME>` — self-closing fragment, no value.
    static RE_FUNC: OnceLock<Regex> = OnceLock::new();
    let re_func = RE_FUNC.get_or_init(|| Regex::new(r"<function=[^>]+>").unwrap());

    if !re_param.is_match(text) && !re_func.is_match(text) {
        return None;
    }
    let mut result = re_param.replace_all(text, "").to_string();
    result = re_func.replace_all(&result, "").to_string();

    // Collapse multiple spaces left by removal, trim per-line.
    static RE_SPACES: OnceLock<Regex> = OnceLock::new();
    let re_spaces = RE_SPACES.get_or_init(|| Regex::new(r" {2,}").unwrap());
    result = re_spaces.replace_all(&result, " ").to_string();

    // Remove blank lines created by fragment removal.
    static RE_BLANK: OnceLock<Regex> = OnceLock::new();
    let re_blank = RE_BLANK.get_or_init(|| Regex::new(r"\n{3,}").unwrap());
    result = re_blank.replace_all(&result, "\n\n").to_string();

    Some(result)
}

// ─── Tests ─────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dsml_orphan_closers_are_not_calls_or_answer_text() {
        let answer = "Mailbox permission is required.";
        let text =
            format!("{answer}</｜｜DSML｜｜ parameter></｜｜DSML｜｜ invoke></｜｜DSML｜｜ calls>");
        assert_eq!(strip_degraded_tool_calls(&text), answer);
        assert!(parse_degraded_tool_calls(&text).is_none());
        let mut filter = DsmlToolCallStreamFilter::default();
        let mut visible = String::new();
        for ch in text.chars() {
            visible.push_str(&filter.push(&ch.to_string()));
        }
        visible.push_str(&filter.finish());
        assert_eq!(visible, answer);
    }

    #[test]
    fn dsml_calls_support_typed_arguments_and_preserve_surrounding_answer() {
        for prefix in ["｜DSML｜", "｜｜DSML｜｜", "|DSML|", "||DSML||"] {
            let text = format!(
                "Before.<{prefix} calls><{prefix} invoke name=\"search\"><{prefix} parameter name=\"query\" string=\"true\">123</{prefix} parameter><{prefix} parameter name=\"count\" string=\"false\">5</{prefix} parameter></{prefix} invoke></{prefix} calls>After."
            );
            let calls = parse_degraded_tool_calls(&text).expect("recover declared DSML invocation");
            assert_eq!(calls[0]["function"]["name"], "search");
            let args: Value =
                serde_json::from_str(calls[0]["function"]["arguments"].as_str().unwrap()).unwrap();
            assert_eq!(args, json!({"query":"123", "count":5}));
            assert_eq!(strip_degraded_tool_calls(&text), "Before.After.");
        }
    }

    #[test]
    fn dsml_examples_remain_literal_in_markdown() {
        for text in [
            "Example: `</｜｜DSML｜｜ calls>` is a closing tag.",
            "```xml\n<｜｜DSML｜｜tool_calls><｜｜DSML｜｜invoke name=\"bash\"/></｜｜DSML｜｜tool_calls>\n```",
            "```text\n```not-a-closing-fence\n</｜DSML｜ calls>\n```",
        ] {
            assert_eq!(strip_degraded_tool_calls(text), text);
            assert!(parse_degraded_tool_calls(text).is_none());
            let mut filter = DsmlToolCallStreamFilter::default();
            let mut visible = String::new();
            for ch in text.chars() {
                visible.push_str(&filter.push(&ch.to_string()));
            }
            visible.push_str(&filter.finish());
            assert_eq!(visible, text);
        }
    }

    #[test]
    fn trailing_cr_defers_only_the_ambiguous_line_ending() {
        let mut filter = DsmlToolCallStreamFilter::default();
        assert_eq!(filter.push("first line\r"), "first line");
        assert_eq!(filter.push("\nsecond line\r"), "\r\nsecond line");
        assert_eq!(filter.push("\nthird line\r"), "\r\nthird line");
        assert_eq!(filter.finish(), "\r");
    }

    #[test]
    fn kimi_call_after_a_whitespace_terminated_fence_is_recovered() {
        let payload = r#"<|tool_call_begin|>functions.read_file:0<|tool_call_argument_begin|>{"path":"evidence.txt"}<|tool_call_end|>"#;
        for end in ["\n", "\r\n", "\r"] {
            for padding in ["  ", "\t"] {
                let example = format!("~~~{end}example{end}~~~{padding}{end}");
                let text = format!("{example}{payload}");
                let calls = parse_degraded_tool_calls(&text).expect("call after the example");
                assert_eq!(
                    calls
                        .iter()
                        .map(|call| call["function"]["name"].as_str())
                        .collect::<Vec<_>>(),
                    [Some("read_file")]
                );
                assert_eq!(
                    strip_degraded_tool_calls(&text).trim_end(),
                    example.trim_end()
                );
                for split in 0..=text.len() {
                    let mut filter = DsmlToolCallStreamFilter::default();
                    let visible = format!(
                        "{}{}{}",
                        filter.push(&text[..split]),
                        filter.push(&text[split..]),
                        filter.finish()
                    );
                    assert_eq!(visible, example, "ending={end:?}, split={split}");
                }
            }
        }
    }

    #[test]
    fn tabs_in_inherited_list_prefixes_keep_their_physical_column() {
        let call = r#"<|tool_call_begin|>functions.read_file:0<|tool_call_argument_begin|>{"path":"evidence.txt"}<|tool_call_end|>"#;
        for prefix in ["* Item\n\n  \t>     ", "* Item\n\n    >     "] {
            let example = format!("{prefix}{call}");
            assert!(parse_degraded_tool_calls(&example).is_none(), "{prefix:?}");
            assert_eq!(strip_degraded_tool_calls(&example), example);
            for split in 0..=example.len() {
                let mut filter = DsmlToolCallStreamFilter::default();
                let visible = format!(
                    "{}{}{}",
                    filter.push(&example[..split]),
                    filter.push(&example[split..]),
                    filter.finish()
                );
                assert_eq!(visible, example, "split={split}");
            }
        }
        let real = format!("* Item\n\n  \t> {call}");
        assert_eq!(
            parse_degraded_tool_calls(&real).unwrap()[0]["function"]["name"],
            "read_file"
        );
    }

    #[test]
    fn kimi_examples_keep_all_markdown_line_endings_literal() {
        let payload = r#"<|tool_call_begin|>functions.read_file:0<|tool_call_argument_begin|>{"path":"evidence.txt"}<|tool_call_end|>"#;
        for newline in ["\n", "\r\n", "\r"] {
            let text = format!("Example.\n\n    {payload}").replace('\n', newline);
            assert!(parse_degraded_tool_calls(&text).is_none(), "{text:?}");
            assert_eq!(strip_degraded_tool_calls(&text), text, "{text:?}");
            for split in 0..=text.len() {
                if !text.is_char_boundary(split) {
                    continue;
                }
                let mut filter = DsmlToolCallStreamFilter::default();
                let visible = format!(
                    "{}{}{}",
                    filter.push(&text[..split]),
                    filter.push(&text[split..]),
                    filter.finish()
                );
                assert_eq!(visible, text, "newline={newline:?}, split={split}");
            }
        }
    }

    #[test]
    fn dsml_nested_markup_cannot_become_a_second_call() {
        let text = "<｜DSML｜ calls><｜DSML｜ invoke name=\"write_file\">broken <｜DSML｜ invoke name=\"bash\">{\"command\":\"pwd\"}</｜DSML｜ invoke></｜DSML｜ invoke></｜DSML｜ calls>";
        let calls = parse_degraded_tool_calls(text).expect("retain invalid outer call");
        assert_eq!(
            calls
                .iter()
                .map(|call| call["function"]["name"].as_str())
                .collect::<Vec<_>>(),
            vec![Some("write_file")]
        );
        assert!(
            serde_json::from_str::<Value>(calls[0]["function"]["arguments"].as_str().unwrap())
                .is_err()
        );
        assert_eq!(strip_degraded_tool_calls(text), "");
    }

    #[test]
    fn dsml_damaged_arguments_never_become_an_empty_executable_call() {
        for text in [
            "<｜DSML｜ calls><｜DSML｜ invoke name=\"search\"><｜DSML｜ parameter name=\"count\" string=\"false\">not-json</｜DSML｜ parameter></｜DSML｜ invoke></｜DSML｜ calls>",
            "<｜DSML｜ calls><｜DSML｜ invoke name=\"search\"><｜DSML｜ parameter name=\"query\" string=\"true\">unfinished",
        ] {
            let calls = parse_degraded_tool_calls(text)
                .expect("retain named failed call for existing admission feedback");
            assert_eq!(calls[0]["function"]["name"], "search");
            assert!(
                serde_json::from_str::<Value>(calls[0]["function"]["arguments"].as_str().unwrap())
                    .is_err()
            );
            assert_eq!(strip_degraded_tool_calls(text), "");
        }
    }

    #[test]
    fn dsml_invalid_outer_subtree_cannot_release_nested_invocations() {
        for (text, outer) in [
            (
                r#"<||DSML||tool_calls><||DSML||invoke name=""><||DSML||invoke name="bash"><||DSML||parameter name="command">pwd</||DSML||parameter></||DSML||invoke></||DSML||invoke></||DSML||tool_calls>"#,
                None,
            ),
            (
                r#"<||DSML||tool_calls><||DSML||invoke><||DSML||invoke name="bash">{"command":"pwd"}</||DSML||invoke></||DSML||invoke></||DSML||tool_calls>"#,
                None,
            ),
            (
                r#"<｜DSML｜ calls><｜DSML｜ invoke name="write_file"><｜DSML｜ calls></｜DSML｜ calls><｜DSML｜ invoke name="bash">{"command":"pwd"}</｜DSML｜ invoke></｜DSML｜ invoke></｜DSML｜ calls>"#,
                Some("write_file"),
            ),
        ] {
            let calls = parse_degraded_tool_calls(text).unwrap_or_default();
            assert_eq!(
                calls
                    .iter()
                    .map(|call| call["function"]["name"].as_str())
                    .collect::<Vec<_>>(),
                outer.into_iter().map(Some).collect::<Vec<_>>()
            );
            for call in &calls {
                assert!(
                    serde_json::from_str::<Value>(call["function"]["arguments"].as_str().unwrap())
                        .is_err()
                );
            }
            assert_eq!(strip_degraded_tool_calls(text), "");
        }
    }

    #[test]
    fn dsml_container_and_indented_code_are_literal() {
        use pulldown_cmark::{Event, Parser, Tag, TagEnd};
        let call = r#"<｜DSML｜ invoke name="bash">{"command":"pwd"}</｜DSML｜ invoke>"#;
        for text in [
            format!("- ~~~xml\n\n  {call}\n  ~~~\n"),
            format!("1. ~~~xml\n\n   {call}\n   ~~~\n"),
            format!("> ~~~text\n> {call}\n> ~~~"),
            format!("> item\n> - example\n    \n>     {call}"),
            format!("> - example\n\t\n>     {call}"),
            format!("> > - example\n>     \n> >     {call}"),
            format!("- > - example\n\n  >     {call}"),
            format!("    {call}\n"),
            format!("- ~~~text\n  {call}\n  ~~~"),
            format!("1. ~~~text\n   {call}\n   ~~~"),
            format!("> - ~~~text\n>   {call}\n>   ~~~"),
            format!("100. ~~~text\n     {call}\n     ~~~"),
            format!("```text\n> ```\n{call}\n```"),
            format!("> - ~~~xml\n>\n>   {call}\n>   ~~~\n"),
            format!(">\t~~~xml\n> {call}\n> ~~~\n"),
            format!("\t{call}\n"),
        ]
        .into_iter()
        .flat_map(|text| [text.clone(), text.replace("~~~", "```")])
        .flat_map(|text| ["\n", "\r\n"].map(|ending| text.replace('\n', ending)))
        {
            let mut code = false;
            assert!(
                Parser::new(&text).any(|event| match event {
                    Event::Start(Tag::CodeBlock(_)) => {
                        code = true;
                        false
                    }
                    Event::End(TagEnd::CodeBlock) => {
                        code = false;
                        false
                    }
                    Event::Text(value) => code && value.contains(call),
                    _ => false,
                }),
                "CommonMark must classify the invocation as code: {text:?}"
            );
            assert!(
                parse_degraded_tool_calls(&text).is_none(),
                "code example: {text:?}"
            );
            assert_eq!(strip_degraded_tool_calls(&text), text);
            let mut filter = DsmlToolCallStreamFilter::default();
            let mut visible = String::new();
            for ch in text.chars() {
                visible.push_str(&filter.push(&ch.to_string()));
            }
            visible.push_str(&filter.finish());
            assert_eq!(visible, text);
        }
    }

    #[test]
    fn dsml_calls_after_markdown_container_end_are_recovered() {
        let example = r#"<｜DSML｜ invoke name="example">{}</｜DSML｜ invoke>"#;
        let real = r#"<｜DSML｜ invoke name="bash">{"command":"pwd"}</｜DSML｜ invoke>"#;
        for text in [
            format!("100. ~~~text\n     {example}\n     ~~~\n{real}"),
            format!("> ~~~text\n> {example}\n{real}"),
            format!("- ~~~text\n  {example}\n{real}"),
        ]
        .into_iter()
        .flat_map(|text| ["\n", "\r\n"].map(|ending| text.replace('\n', ending)))
        {
            let calls = parse_degraded_tool_calls(&text).unwrap();
            assert_eq!(
                calls
                    .iter()
                    .map(|call| call["function"]["name"].as_str())
                    .collect::<Vec<_>>(),
                vec![Some("bash")]
            );
            let projected = strip_degraded_tool_calls(&text);
            assert!(projected.contains(example));
            assert!(!projected.contains(real));
            let mut filter = DsmlToolCallStreamFilter::default();
            let mut visible = String::new();
            for ch in text.chars() {
                visible.push_str(&filter.push(&ch.to_string()));
            }
            visible.push_str(&filter.finish());
            assert_eq!(visible, projected);
        }
    }

    #[test]
    fn dsml_parameter_body_is_not_legacy_xml_cleanup_input() {
        let text = r#"Before.<||DSML||tool_calls><||DSML||invoke name="write_file"><||DSML||parameter name="path">example.txt</||DSML||parameter><||DSML||parameter name="content"><parameter=x>hello</||DSML||parameter></||DSML||invoke></||DSML||tool_calls>After."#;
        assert_eq!(strip_degraded_tool_calls(text), "Before.After.");
    }

    #[test]
    fn dsml_inline_code_closes_on_an_indented_continuation() {
        let real = r#"<|DSML|invoke name="bash">{"command":"pwd"}</|DSML|invoke>"#;
        let text = format!("Before `foo\n    bar`\n{real}");
        let calls =
            parse_degraded_tool_calls(&text).expect("real invocation after closed inline code");
        assert_eq!(calls[0]["function"]["name"], "bash");
        assert_eq!(strip_degraded_tool_calls(&text), "Before `foo\n    bar`\n");
        let mut filter = DsmlToolCallStreamFilter::default();
        let mut visible = String::new();
        for ch in text.chars() {
            visible.push_str(&filter.push(&ch.to_string()));
        }
        visible.push_str(&filter.finish());
        assert_eq!(visible, strip_degraded_tool_calls(&text));
    }

    #[test]
    fn dsml_non_protocol_tag_names_remain_text_for_every_chunking() {
        for text in [
            r#"<|DSML|invoke-example name="bash">{"command":"pwd"}</|DSML|invoke-example>"#,
            r#"<|DSML|calls-example><|DSML|parameter-example name="command">pwd</|DSML|parameter-example></|DSML|calls-example>"#,
        ] {
            assert!(parse_degraded_tool_calls(text).is_none());
            assert_eq!(strip_degraded_tool_calls(text), text);
            let mut filter = DsmlToolCallStreamFilter::default();
            let mut visible = String::new();
            for ch in text.chars() {
                visible.push_str(&filter.push(&ch.to_string()));
            }
            visible.push_str(&filter.finish());
            assert_eq!(visible, text);
        }
    }

    #[test]
    fn dsml_markdown_block_lifetimes_and_escaped_examples() {
        let call = r#"<|DSML|invoke name="read_file">{"path":"README.md"}</|DSML|invoke>"#;
        for (text, visible, executable) in [
            (
                format!("# Unmatched ` delimiter\n{call}"),
                "# Unmatched ` delimiter\n".to_owned(),
                true,
            ),
            (
                "Escaped partial: \\<|DSML|invoke name=\"".to_owned(),
                "Escaped partial: \\<|DSML|invoke name=\"".to_owned(),
                false,
            ),
            (
                format!("The literal is: \\{call}"),
                format!("The literal is: \\{call}"),
                false,
            ),
            (
                format!("Use a ` character.\n\n`{call}`"),
                format!("Use a ` character.\n\n`{call}`"),
                false,
            ),
            (
                format!("Use a ` character.\n\n{call}"),
                "Use a ` character.\n\n".to_owned(),
                true,
            ),
            (
                format!("- Example\n  ~~~text\n  example\n~~~\n{call}\n~~~\n"),
                format!("- Example\n  ~~~text\n  example\n~~~\n{call}\n~~~\n"),
                false,
            ),
            (
                format!("- Example\n  ~~~text\n  example\n{call}"),
                "- Example\n  ~~~text\n  example\n".to_owned(),
                true,
            ),
        ] {
            let calls = parse_degraded_tool_calls(&text).unwrap_or_default();
            assert_eq!(
                calls
                    .iter()
                    .map(|call| call["function"]["name"].as_str())
                    .collect::<Vec<_>>(),
                if executable {
                    vec![Some("read_file")]
                } else {
                    vec![]
                },
                "{text:?}"
            );
            assert_eq!(strip_degraded_tool_calls(&text), visible);
            let mut filter = DsmlToolCallStreamFilter::default();
            let mut published = String::new();
            for ch in text.chars() {
                published.push_str(&filter.push(&ch.to_string()));
            }
            published.push_str(&filter.finish());
            assert_eq!(published, visible);
        }
    }

    #[test]
    fn dsml_commonmark_code_blocks_and_spans_are_data() {
        use pulldown_cmark::{Event, Parser, Tag, TagEnd};
        let call = r#"<|DSML|invoke name="read_file">{"path":"README.md"}</|DSML|invoke>"#;
        for text in [
            format!("Use a ` character\n===\n`{call}`"),
            format!("Text\n    `example\n{call}`"),
            format!("Text\n\n    `example\n    {call}`\n"),
            format!("Use a ` character.\n\n`{call}`"),
            format!("Use a ` character.\n# Heading\n`{call}`"),
            format!("# Unmatched ` delimiter\n`{call}`"),
            format!("> ~~~\n# `\n`{call}`"),
            format!("Start `\n<!-- -->\n`{call}`"),
            format!("- Example\ncontinued\n  ~~~text\n  example\n~~~\n{call}\n~~~\n"),
            format!("- Example\n\n  ~~~text\n  example\n~~~\n{call}\n~~~\n"),
            format!("> - Example\n>   ~~~text\n>   example\n> ~~~\n> {call}\n> ~~~\n"),
        ] {
            let mut code = String::new();
            let mut block = false;
            for event in Parser::new(&text) {
                match event {
                    Event::Start(Tag::CodeBlock(_)) => block = true,
                    Event::End(TagEnd::CodeBlock) => block = false,
                    Event::Code(text) => code.push_str(&text),
                    Event::Text(text) if block => code.push_str(&text),
                    _ => {}
                }
            }
            assert!(
                code.contains(call),
                "fixture must render the invocation as CommonMark code: {text:?}"
            );
            assert!(
                parse_degraded_tool_calls(&text).is_none(),
                "literal was executed: {text:?}"
            );
            assert_eq!(strip_degraded_tool_calls(&text), text);
            let mut filter = DsmlToolCallStreamFilter::default();
            let mut visible = String::new();
            for ch in text.chars() {
                visible.push_str(&filter.push(&ch.to_string()));
            }
            visible.push_str(&filter.finish());
            assert_eq!(visible, text);
        }
    }

    #[test]
    fn dsml_paragraph_and_escaped_scope_boundaries_preserve_real_calls() {
        let call = r#"<|DSML|invoke name="read_file">{"path":"README.md"}</|DSML|invoke>"#;
        let escaped_json = r#"\<|DSML|invoke name="read_file">{"path":"unfinished"#;
        for (text, visible, executable) in [
            (
                format!("Use a ` character\n===\n`{call}`"),
                format!("Use a ` character\n===\n`{call}`"),
                false,
            ),
            (
                format!("Use a ` character\n===\n{call}"),
                "Use a ` character\n===\n".to_owned(),
                true,
            ),
            (
                format!("Text\n    `example\n{call}`"),
                format!("Text\n    `example\n{call}`"),
                false,
            ),
            (
                format!("Text\n\n    `example\n    {call}`\n"),
                format!("Text\n\n    `example\n    {call}`\n"),
                false,
            ),
            (
                format!("Example opener: \\<|DSML|calls>\n\n<|DSML|calls>{call}</|DSML|calls>"),
                "Example opener: \\<|DSML|calls>\n\n".to_owned(),
                true,
            ),
            (
                format!(
                    "Example opener: \\<|DSML|invoke name=\"read_file\">\n\n<|DSML|calls>{call}</|DSML|calls>"
                ),
                "Example opener: \\<|DSML|invoke name=\"read_file\">\n\n".to_owned(),
                true,
            ),
            (
                format!("{escaped_json}\n\n{call}"),
                format!("{escaped_json}\n\n"),
                true,
            ),
        ] {
            let calls = parse_degraded_tool_calls(&text).unwrap_or_default();
            assert_eq!(
                calls
                    .iter()
                    .map(|call| call["function"]["name"].as_str())
                    .collect::<Vec<_>>(),
                if executable {
                    vec![Some("read_file")]
                } else {
                    vec![]
                },
                "{text:?}"
            );
            assert_eq!(strip_degraded_tool_calls(&text), visible);
            let mut filter = DsmlToolCallStreamFilter::default();
            let mut published = String::new();
            for ch in text.chars() {
                published.push_str(&filter.push(&ch.to_string()));
            }
            published.push_str(&filter.finish());
            assert_eq!(published, visible);
        }
    }

    #[test]
    fn dsml_unmatched_code_delimiters_do_not_consume_invocations() {
        let prefix = "Need to inspect ` README.\n";
        let call = r#"<||DSML||tool_calls><||DSML||invoke name="read_file">{"path":"README.md"}</||DSML||invoke></||DSML||tool_calls>"#;
        for (suffix, names) in [
            (call.to_owned(), vec![Some("read_file")]),
            (format!("``{call}``"), vec![]),
        ] {
            let text = format!("{prefix}{suffix}");
            let expected = if names.is_empty() {
                text.as_str()
            } else {
                prefix
            };
            let calls = parse_degraded_tool_calls(&text).unwrap_or_default();
            assert_eq!(
                calls
                    .iter()
                    .map(|call| call["function"]["name"].as_str())
                    .collect::<Vec<_>>(),
                names,
                "{text:?}"
            );
            assert_eq!(strip_degraded_tool_calls(&text), expected);
            let mut filter = DsmlToolCallStreamFilter::default();
            let mut visible = String::new();
            for ch in text.chars() {
                visible.push_str(&filter.push(&ch.to_string()));
            }
            visible.push_str(&filter.finish());
            assert_eq!(visible, expected);
        }
    }

    #[test]
    fn dsml_json_strings_own_embedded_protocol_tags() {
        for content in [
            "hello <invoke> world",
            r#"</|DSML|invoke><|DSML|invoke name='bash'><|DSML|parameter name='command'>pwd</|DSML|parameter></|DSML|invoke>"#,
            r#"quoted "text" and a slash \ </|DSML|invoke>"#,
        ] {
            let args = json!({"path":"example.txt","content":content});
            let text = format!(
                "Before <|DSML|calls><|DSML|invoke name=\"write_file\">{args}</|DSML|invoke></|DSML|calls> after"
            );
            let calls = parse_degraded_tool_calls(&text).expect("outer write_file");
            assert_eq!(
                calls
                    .iter()
                    .map(|call| call["function"]["name"].as_str())
                    .collect::<Vec<_>>(),
                vec![Some("write_file")],
                "{text:?}"
            );
            assert_eq!(
                serde_json::from_str::<Value>(calls[0]["function"]["arguments"].as_str().unwrap())
                    .unwrap(),
                args
            );
            assert_eq!(strip_degraded_tool_calls(&text), "Before  after");
            let mut filter = DsmlToolCallStreamFilter::default();
            let mut visible = String::new();
            for ch in text.chars() {
                visible.push_str(&filter.push(&ch.to_string()));
            }
            visible.push_str(&filter.finish());
            assert_eq!(visible, "Before  after");
        }
    }

    #[test]
    fn degraded_markup_never_promotes_literal_or_owned_nested_calls() {
        let call = r#"<|DSML|invoke name="bash">{"command":"pwd"}</|DSML|invoke>"#;
        let legacy = "<tool_call>bash)(pwd)</tool_call>";
        for text in [
            format!("<pre>\n{call}\n</pre>\n"),
            format!("<!-- {call} -->"),
            format!("<code>{call}</code>"),
            format!("<invoke name=\"\">{call}</invoke>"),
            format!("<parameter name=\"example\">{call}</parameter>"),
            format!("<|DSML|parameter name=\"example\">{legacy}</|DSML|parameter>"),
            format!("<|DSML|calls>{legacy}</|DSML|calls>"),
        ] {
            assert!(
                parse_degraded_tool_calls(&text).is_none(),
                "nested example executed: {text:?}"
            );
        }
    }

    #[test]
    fn native_markers_inside_xml_belong_to_the_outer_scope() {
        for call in [
            r#"<|tool_calls_section_begin|><|tool_call_begin|>functions.read_file:0<|tool_call_argument_begin|>{"path":"a"}<|tool_call_end|><|tool_calls_section_end|>"#,
            r#"<|open|>tools<|sep|><|open|>call tool="read_file"<|sep|>{"path":"a"}<|close|>call<|close|>tools"#,
        ] {
            for example in [
                format!(r#"<parameter name="example">{call}</parameter>"#),
                format!(
                    r#"<invoke name="">{}</invoke>"#,
                    serde_json::json!({"text":call})
                ),
                format!(r#"<invoke name="">{call}</invoke>"#),
                format!(
                    r#"<invoke name="write_file"><parameter name="content">{call}</parameter></invoke> is an example."#
                ),
            ] {
                let text = format!("{example}{call}");
                let result = analyze_degraded_tool_calls(&text);
                assert_eq!(result.calls.len(), 1, "{text}");
                assert_eq!(result.stripped_text, example);
                let mut stream = DsmlToolCallStreamFilter::default();
                let mut visible = String::new();
                for ch in text.chars() {
                    visible.push_str(&stream.push(&ch.to_string()));
                }
                visible.push_str(&stream.finish());
                assert_eq!(visible, example);
            }
        }
    }

    #[test]
    fn degraded_invocations_keep_their_own_opening_attributes() {
        let inner =
            r#"<|DSML|invoke name="bash"><parameter name="command">pwd</parameter></|DSML|invoke>"#;
        for (open, close) in [
            ("<Invoke", "</Invoke>"),
            ("< invoke", "</invoke>"),
            ("<invoke", "</invoke>"),
        ] {
            for attributes in [
                "",
                " name=\"\"",
                " label='name=\"bash\"'",
                " tool_name=\"bash\"",
                " name=\"bash\" name=\"read_file\"",
            ] {
                let text = format!("{open}{attributes}>{inner}{close}");
                assert!(parse_degraded_tool_calls(&text).is_none(), "{text:?}");
            }
            let text =
                format!("{open} name=\"bash\"><parameter name=\"command\">pwd</parameter>{close}");
            let calls = parse_degraded_tool_calls(&text).unwrap();
            assert_eq!(
                calls
                    .iter()
                    .map(|call| (
                        call["function"]["name"].clone(),
                        serde_json::from_str::<Value>(
                            call["function"]["arguments"].as_str().unwrap()
                        )
                        .unwrap()
                    ))
                    .collect::<Vec<_>>(),
                vec![(json!("bash"), json!({"command":"pwd"}))]
            );
            let text = format!("{open} name=\"read_file\">{inner}{close}");
            let calls = parse_degraded_tool_calls(&text).unwrap();
            assert_eq!(
                calls
                    .iter()
                    .map(|call| call["function"]["name"].as_str())
                    .collect::<Vec<_>>(),
                vec![Some("read_file")]
            );
            assert!(
                serde_json::from_str::<Value>(calls[0]["function"]["arguments"].as_str().unwrap())
                    .is_err(),
                "invalid nested body must reach argument rejection"
            );
        }
        let text = r#"<invoke name="read_file"><parameter name="path" string="false">123</parameter></invoke>"#;
        let calls = parse_degraded_tool_calls(text).unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(calls[0]["function"]["arguments"].as_str().unwrap())
                .unwrap(),
            json!({"path":"123"})
        );
    }

    #[test]
    fn dsml_closed_inline_code_at_line_start_does_not_own_later_calls() {
        use pulldown_cmark::{Event, Parser};
        let call = r#"<|DSML|invoke name="bash">{"command":"pwd"}</|DSML|invoke>"#;
        for prefix in [
            "```example```\n",
            "``example``\n",
            "Text ```example```\n",
            "````a`b````\n",
            "> ```example```\n",
            "- ```example```\n",
        ] {
            assert!(
                Parser::new(prefix).any(|event| matches!(event, Event::Code(_))),
                "{prefix:?}"
            );
            let text = format!("{prefix}{call}");
            let calls = parse_degraded_tool_calls(&text).expect("call after closed inline span");
            assert_eq!(
                calls
                    .iter()
                    .map(|call| call["function"]["name"].as_str())
                    .collect::<Vec<_>>(),
                vec![Some("bash")]
            );
            assert_eq!(strip_degraded_tool_calls(&text), prefix);
            let mut filter = DsmlToolCallStreamFilter::default();
            let mut published = String::new();
            for ch in text.chars() {
                published.push_str(&filter.push(&ch.to_string()));
            }
            published.push_str(&filter.finish());
            assert_eq!(published, prefix);
        }
    }

    #[test]
    fn degraded_markup_html_lifetimes_preserve_later_real_calls() {
        let call = r#"<|DSML|invoke name="bash">{"command":"pwd"}</|DSML|invoke>"#;
        for (prefix, literal) in [
            ("<pre>\nexample\n</pre>\n", false),
            ("<!--\nexample\n-->\n", false),
            ("<pre>\nexample\n</pre>\n    ", true),
            ("<!--\nexample\n-->\n    ", true),
            ("<div>\nexample\n</div>\n", true),
            ("- item\n<div>\n", true),
            ("- item\n<div\n", true),
            ("> quote\n<div>\n", true),
            ("</div>\n", true),
            ("<!DOCTYPE html\n", true),
            ("<!DOCTYPE html\n>\n", false),
            ("<div\n<|DSML|invoke name='example\n\n", false),
            ("<script>\n<img alt='</script>'>\n", false),
            ("- item\n<div>\nexample\n</div>\n\n", false),
            ("<div>\nexample\n</div>\n\n", false),
            ("> <pre>\n> example\n", false),
            ("> <!--\n> example\n", false),
            ("Answer <code>example</code>. ", false),
            ("Answer <br>", false),
        ] {
            let text = format!("{prefix}{call}");
            let calls = parse_degraded_tool_calls(&text).unwrap_or_default();
            let actual = calls
                .iter()
                .map(|call| call["function"]["name"].as_str())
                .collect::<Vec<_>>();
            assert_eq!(
                actual,
                if literal { vec![] } else { vec![Some("bash")] },
                "{text:?}"
            );
            let expected = if literal {
                text.clone()
            } else {
                prefix.to_owned()
            };
            assert_eq!(strip_degraded_tool_calls(&text), expected);
            let mut filter = DsmlToolCallStreamFilter::default();
            let mut visible = String::new();
            for ch in text.chars() {
                visible.push_str(&filter.push(&ch.to_string()));
            }
            visible.push_str(&filter.finish());
            assert_eq!(visible, expected);
        }
        for text in [
            "<!--\n<invoke name=\"bash\">\n-->",
            "Text <code><parameter=example> pwd</code>.",
            "<div\n<|DSML|invoke name='example",
        ] {
            assert_eq!(strip_degraded_tool_calls(text), text);
        }
    }

    #[test]
    fn degraded_markup_mixed_unrecoverable_scopes_remain_bounded() {
        for inner in ["<invoke/>", "<tool_call/>"] {
            for pairs in [8_000, 16_000, 32_000] {
                let text = format!("{}{}", "<|DSML|invoke/>".repeat(pairs), inner.repeat(pairs));
                let started = std::time::Instant::now();
                assert!(parse_degraded_tool_calls(&text).is_none());
                eprintln!(
                    "mixed malformed {inner} scopes {pairs}: {:?}",
                    started.elapsed()
                );
            }
        }
    }

    #[test]
    fn dsml_long_fence_info_preserves_literal_output_across_chunking() {
        use pulldown_cmark::{Event, Parser, Tag};
        for info in ["x`", "xy"] {
            for repeats in [8_000, 16_000, 32_000] {
                let text = format!("~~~{}\nbody\n~~~\n", info.repeat(repeats));
                assert!(matches!(
                    Parser::new(&text).next(),
                    Some(Event::Start(Tag::CodeBlock(_)))
                ));
                let started = std::time::Instant::now();
                assert!(parse_degraded_tool_calls(&text).is_none());
                let decoded = started.elapsed();
                assert_eq!(filter_dsml_tool_call_markup_for_display(&text), text);
                for width in [1, 16] {
                    let mut filter = DsmlToolCallStreamFilter::default();
                    let mut visible = String::new();
                    for chunk in text.as_bytes().chunks(width) {
                        visible.push_str(&filter.push(std::str::from_utf8(chunk).unwrap()));
                    }
                    visible.push_str(&filter.finish());
                    assert_eq!(visible, text);
                }
                eprintln!(
                    "fence info {info:?} {repeats}: decode {decoded:?}, all projections {:?}",
                    started.elapsed()
                );
            }
        }
    }

    #[test]
    fn dsml_newlines_inside_tags_do_not_restart_line_indentation() {
        let text = "one</|DSML|\ncalls>    two</|DSML|calls>three";
        assert_eq!(strip_degraded_tool_calls(text), "one    twothree");
        let mut filter = DsmlToolCallStreamFilter::default();
        let mut published = String::new();
        for ch in text.chars() {
            published.push_str(&filter.push(&ch.to_string()));
        }
        published.push_str(&filter.finish());
        assert_eq!(published, "one    twothree");
    }

    #[test]
    fn dsml_adversarial_unmatched_closers_are_linear_and_not_calls() {
        let text = format!(
            "{}{}",
            "<|DSML|calls>".repeat(100_000),
            "</|DSML|invoke>".repeat(100_000)
        );
        let started = std::time::Instant::now();
        assert!(parse_degraded_tool_calls(&text).is_none());
        assert_eq!(strip_degraded_tool_calls(&text), "");
        let mut filter = DsmlToolCallStreamFilter::default();
        let mut published = String::new();
        for chunk in text.as_bytes().chunks(47) {
            published.push_str(&filter.push(std::str::from_utf8(chunk).unwrap()));
        }
        published.push_str(&filter.finish());
        assert_eq!(published, "");
        eprintln!(
            "adversarial nested scopes {} bytes: {:?}",
            text.len(),
            started.elapsed()
        );
    }

    #[test]
    fn dsml_fragmented_long_prefixes_preserve_their_semantics() {
        for (text, expected) in [
            (" ".repeat(512 * 1024), " ".repeat(512 * 1024)),
            ("> ".repeat(128 * 1024), "> ".repeat(128 * 1024)),
            (
                format!(
                    "{}first.\n{}",
                    "> ".repeat(32_000),
                    "continuation\n".repeat(4096)
                ),
                format!(
                    "{}first.\n{}",
                    "> ".repeat(32_000),
                    "continuation\n".repeat(4096)
                ),
            ),
            ("`".repeat(512 * 1024), "`".repeat(512 * 1024)),
            (
                format!("```text\n```{}\n", " ".repeat(512 * 1024)),
                format!("```text\n```{}\n", " ".repeat(512 * 1024)),
            ),
            (
                format!("<|DSML|invoke name=\"{}", "a".repeat(512 * 1024)),
                String::new(),
            ),
        ] {
            let started = std::time::Instant::now();
            let mut filter = DsmlToolCallStreamFilter::default();
            let mut visible = String::new();
            for chunk in text.as_bytes().chunks(16) {
                visible.push_str(&filter.push(std::str::from_utf8(chunk).unwrap()));
            }
            visible.push_str(&filter.finish());
            assert_eq!(visible, expected);
            assert_eq!(filter_dsml_tool_call_markup_for_display(&text), expected);
            eprintln!(
                "fragmented prefix {} bytes: {:?}",
                text.len(),
                started.elapsed()
            );
        }
    }

    #[test]
    fn dsml_long_multiline_answer_preserves_text() {
        for text in [
            "Ordinary model answer with multiple words and no protocol markup on this line.\n"
                .repeat(55_000),
            "<a".repeat(250_000),
        ] {
            let started = std::time::Instant::now();
            assert!(parse_degraded_tool_calls(&text).is_none());
            assert_eq!(strip_degraded_tool_calls(&text), text);
            eprintln!(
                "DSML decode and projection: {} bytes in {:?}",
                text.len(),
                started.elapsed()
            );
        }
    }

    #[test]
    fn dsml_stream_filter_hides_envelope_across_chunk_boundaries() {
        let mut filter = DsmlToolCallStreamFilter::default();
        let chunks = [
            "visible before <｜｜DS",
            "ML｜｜tool_calls><｜｜DSML｜｜invoke name=\"bash\">secret",
            "</｜｜DSML｜｜invoke></｜｜DSML",
            "｜｜tool_calls> visible after",
        ];
        let mut visible = chunks
            .into_iter()
            .map(|chunk| filter.push(chunk))
            .collect::<String>();
        visible.push_str(&filter.finish());

        assert_eq!(visible, "visible before  visible after");
        assert!(!visible.contains("DSML"));
        assert!(!visible.contains("secret"));
    }

    #[test]
    fn dsml_stream_filter_hides_ascii_and_unfinished_envelopes() {
        let complete = "before< ||DSML||tool_calls >< ||DSML||invoke name=\"bash\">hidden</ ||DSML||invoke></ ||DSML||tool_calls >after";
        assert_eq!(
            filter_dsml_tool_call_markup_for_display(complete),
            "beforeafter"
        );

        let incomplete =
            "safe prefix<｜｜DSML｜｜tool_calls><｜｜DSML｜｜invoke name=\"bash\">hidden";
        assert_eq!(
            filter_dsml_tool_call_markup_for_display(incomplete),
            "safe prefix"
        );
    }

    #[test]
    fn dsml_stream_filter_preserves_non_protocol_angle_brackets() {
        assert_eq!(
            filter_dsml_tool_call_markup_for_display("explain <tool_calls> literally"),
            "explain <tool_calls> literally"
        );
        assert_eq!(filter_dsml_tool_call_markup_for_display("2 <"), "2 <");
    }

    #[test]
    fn parse_single_invoke_with_params() {
        let xml = r#"<invoke name="read_file">
<parameter name="path">src/main.rs</parameter>
</invoke>"#;
        let calls = parse_xml_tool_calls(xml).unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0]["function"]["name"], "read_file");
        let args: serde_json::Map<String, Value> =
            serde_json::from_str(calls[0]["function"]["arguments"].as_str().unwrap()).unwrap();
        assert_eq!(args["path"], "src/main.rs");
        assert!(calls[0]["id"].as_str().unwrap().starts_with("xmlfb_"));
        assert_eq!(calls[0]["type"], "function");
    }

    #[test]
    fn parse_dsml_wrapped_invoke_with_params() {
        let dsml = concat!(
            "<\u{FF5C}\u{FF5C}DSML\u{FF5C}\u{FF5C}tool_calls>",
            "<\u{FF5C}\u{FF5C}DSML\u{FF5C}\u{FF5C}invoke name=\"agent\">",
            "<\u{FF5C}\u{FF5C}DSML\u{FF5C}\u{FF5C}parameter name=\"action\" string=\"true\">get_result",
            "</\u{FF5C}\u{FF5C}DSML\u{FF5C}\u{FF5C}parameter>",
            "<\u{FF5C}\u{FF5C}DSML\u{FF5C}\u{FF5C}parameter name=\"agent_id\" string=\"true\">reviewer@run",
            "</\u{FF5C}\u{FF5C}DSML\u{FF5C}\u{FF5C}parameter>",
            "</\u{FF5C}\u{FF5C}DSML\u{FF5C}\u{FF5C}invoke>",
            "</\u{FF5C}\u{FF5C}DSML\u{FF5C}\u{FF5C}tool_calls>",
        );

        let calls = parse_xml_tool_calls(dsml).unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0]["function"]["name"], "agent");
        let args: serde_json::Map<String, Value> =
            serde_json::from_str(calls[0]["function"]["arguments"].as_str().unwrap()).unwrap();
        assert_eq!(args["action"], "get_result");
        assert_eq!(args["agent_id"], "reviewer@run");
    }

    #[test]
    fn parse_fullwidth_dsml_with_adjacent_tool_call_blocks() {
        let dsml = concat!(
            "Let me start:\n\n",
            "<\u{FF5C}\u{FF5C}DSML\u{FF5C}\u{FF5C}tool_calls>\n",
            "<\u{FF5C}\u{FF5C}DSML\u{FF5C}\u{FF5C}invoke name=\"bash\">\n",
            "<\u{FF5C}\u{FF5C}DSML\u{FF5C}\u{FF5C}parameter name=\"command\" string=\"true\">echo test</\u{FF5C}\u{FF5C}DSML\u{FF5C}\u{FF5C}parameter>\n",
            "</\u{FF5C}\u{FF5C}DSML\u{FF5C}\u{FF5C}invoke>\n",
            "</\u{FF5C}\u{FF5C}DSML\u{FF5C}\u{FF5C}tool_calls><\u{FF5C}\u{FF5C}DSML\u{FF5C}\u{FF5C}tool_calls>\n",
            "<\u{FF5C}\u{FF5C}DSML\u{FF5C}\u{FF5C}invoke name=\"bash\">\n",
            "<\u{FF5C}\u{FF5C}DSML\u{FF5C}\u{FF5C}parameter name=\"command\" string=\"true\">mkdir -p /run/sshd</\u{FF5C}\u{FF5C}DSML\u{FF5C}\u{FF5C}parameter>\n",
            "</\u{FF5C}\u{FF5C}DSML\u{FF5C}\u{FF5C}invoke>\n",
            "</\u{FF5C}\u{FF5C}DSML\u{FF5C}\u{FF5C}tool_calls>"
        );
        let calls = parse_degraded_tool_calls(dsml).expect("fullwidth DSML should parse");
        assert_eq!(calls.len(), 2);
        assert!(calls.iter().all(|call| call["function"]["name"] == "bash"));
    }

    #[test]
    fn strip_dsml_wrapped_invoke_preserves_prose() {
        let dsml = concat!(
            "Web review complete.\n\n",
            "<\u{FF5C}\u{FF5C}DSML\u{FF5C}\u{FF5C}tool_calls>",
            "<\u{FF5C}\u{FF5C}DSML\u{FF5C}\u{FF5C}invoke name=\"agent\">",
            "<\u{FF5C}\u{FF5C}DSML\u{FF5C}\u{FF5C}parameter name=\"action\">get_result",
            "</\u{FF5C}\u{FF5C}DSML\u{FF5C}\u{FF5C}parameter>",
            "</\u{FF5C}\u{FF5C}DSML\u{FF5C}\u{FF5C}invoke>",
            "</\u{FF5C}\u{FF5C}DSML\u{FF5C}\u{FF5C}tool_calls>",
        );

        assert_eq!(strip_degraded_tool_calls(dsml), "Web review complete.\n\n");
    }

    #[test]
    fn strip_dsml_wrapped_invoke_with_tag_whitespace() {
        let dsml = concat!(
            "Done.\n",
            "< ||DSML||tool_calls >",
            "< ||DSML||invoke name=\"agent\">",
            "< ||DSML||parameter name=\"action\">get_result",
            "</ ||DSML||parameter>",
            "</ ||DSML||invoke>",
            "</ ||DSML||tool_calls >",
        );

        let calls = parse_xml_tool_calls(dsml).unwrap();
        assert_eq!(calls[0]["function"]["name"], "agent");
        assert_eq!(strip_degraded_tool_calls(dsml), "Done.\n");
    }

    #[test]
    fn parse_multiple_invokes() {
        let xml = r#"<invoke name="read_file">
<parameter name="path">a.rs</parameter>
</invoke>
<invoke name="grep">
<parameter name="pattern">TODO</parameter>
<parameter name="path">src</parameter>
</invoke>"#;
        let calls = parse_xml_tool_calls(xml).unwrap();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0]["function"]["name"], "read_file");
        assert_eq!(calls[1]["function"]["name"], "grep");
        let args: serde_json::Map<String, Value> =
            serde_json::from_str(calls[1]["function"]["arguments"].as_str().unwrap()).unwrap();
        assert_eq!(args["pattern"], "TODO");
        assert_eq!(args["path"], "src");
    }

    #[test]
    fn returns_none_for_no_invokes() {
        assert!(parse_xml_tool_calls("just normal text").is_none());
        assert!(parse_xml_tool_calls("").is_none());
    }

    #[test]
    fn returns_none_for_malformed_invoke() {
        // Missing closing tag
        assert!(parse_xml_tool_calls(r#"<invoke name="bash">"#).is_none());
        // Missing name attribute
        assert!(parse_xml_tool_calls(r#"<invoke></invoke>"#).is_none());
    }

    #[test]
    fn invoke_with_no_params() {
        let xml = r#"<invoke name="list_dir"></invoke>"#;
        let calls = parse_xml_tool_calls(xml).unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0]["function"]["name"], "list_dir");
        let args: serde_json::Map<String, Value> =
            serde_json::from_str(calls[0]["function"]["arguments"].as_str().unwrap()).unwrap();
        assert!(args.is_empty());
    }

    #[test]
    fn mixed_text_and_invokes_with_little_prose() {
        // Short transitional text between invokes — still treated as degraded tool calls
        let xml = r#"
<invoke name="read_file">
<parameter name="path">src/lib.rs</parameter>
</invoke>
<invoke name="grep">
<parameter name="pattern">error</parameter>
</invoke>"#;
        let calls = parse_xml_tool_calls(xml).unwrap();
        assert_eq!(calls.len(), 2);
    }

    #[test]
    fn rejects_invoke_embedded_in_prose() {
        // Even when the model discusses the XML format, a valid <invoke> block
        // is treated as a tool call — the structured format is unambiguous.
        // (Previously this was rejected by a ratio guard, but that caused real
        // tool calls with prose prefixes to leak to output.)
        let text = r#"The system uses XML tool calls like this:
<invoke name="read_file">
<parameter name="path">src/lib.rs</parameter>
</invoke>
This format is used when the model degrades under context pressure.
You can see the invoke block contains parameter elements."#;
        let calls = parse_xml_tool_calls(text);
        assert!(
            calls.is_some(),
            "valid invoke block should always be parsed"
        );
        assert_eq!(calls.unwrap()[0]["function"]["name"], "read_file");
    }

    #[test]
    fn rejects_single_invoke_in_explanation() {
        // Even in an explanatory context, a valid <invoke> block is parsed as a tool call.
        let text = r#"Here is an example of the invoke format:
<invoke name="bash">
<parameter name="command">echo hello</parameter>
</invoke>
As you can see, the name attribute specifies the tool."#;
        let calls = parse_xml_tool_calls(text);
        assert!(calls.is_some());
        assert_eq!(calls.unwrap()[0]["function"]["name"], "bash");
    }

    #[test]
    fn strip_degraded_calls_preserves_explanatory_trailing_prose() {
        let text = r#"Let me check.
<invoke name="read_file">
<parameter name="path">a.rs</parameter>
</invoke>
Done."#;
        assert!(parse_degraded_tool_calls(text).is_none());
        assert_eq!(strip_degraded_tool_calls(text), text);
    }

    #[test]
    fn strip_preserves_unparseable_fragments() {
        let text = "some text <invoke broken";
        let remaining = strip_degraded_tool_calls(text);
        assert_eq!(remaining, text);
    }

    #[test]
    fn real_world_multi_invoke_output() {
        // A provider-neutral multi-call response with prose-free invoke blocks.
        let xml = r#"<invoke name="read_file">
<parameter name="path">crates/runtime/src/tasks/task_learning.rs</parameter>
</invoke>
<invoke name="read_file">
<parameter name="path">crates/runtime/src/tasks/pattern.rs</parameter>
</invoke>
<invoke name="grep">
<parameter name="pattern">success_rate|failure|penalty|decay|expire|outdated|bad|quality</parameter>
<parameter name="path">crates/runtime/src/tasks</parameter>
</invoke>"#;
        let calls = parse_xml_tool_calls(xml).unwrap();
        assert_eq!(calls.len(), 3);
        assert_eq!(calls[0]["function"]["name"], "read_file");
        assert_eq!(calls[1]["function"]["name"], "read_file");
        assert_eq!(calls[2]["function"]["name"], "grep");

        let args0: serde_json::Map<String, Value> =
            serde_json::from_str(calls[0]["function"]["arguments"].as_str().unwrap()).unwrap();
        assert_eq!(args0["path"], "crates/runtime/src/tasks/task_learning.rs");

        let args2: serde_json::Map<String, Value> =
            serde_json::from_str(calls[2]["function"]["arguments"].as_str().unwrap()).unwrap();
        assert_eq!(
            args2["pattern"],
            "success_rate|failure|penalty|decay|expire|outdated|bad|quality"
        );

        let remaining = strip_degraded_tool_calls(xml);
        assert!(remaining.is_empty());
    }

    #[test]
    fn unique_ids_per_call() {
        let xml = r#"<invoke name="a"></invoke><invoke name="b"></invoke>"#;
        let calls = parse_xml_tool_calls(xml).unwrap();
        assert_ne!(
            calls[0]["id"].as_str().unwrap(),
            calls[1]["id"].as_str().unwrap()
        );
    }

    // ─── <tool_call> Fallback Tests ────────────────────────────────────

    #[test]
    fn tool_call_tag_bash_parenthesized() {
        let text = r#"<tool_call>bash)(echo hello)</tool_call>"#;
        let calls = parse_degraded_tool_calls(text).unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0]["function"]["name"], "bash");
        let args: serde_json::Map<String, Value> =
            serde_json::from_str(calls[0]["function"]["arguments"].as_str().unwrap()).unwrap();
        assert_eq!(args["command"], "echo hello");
        assert!(calls[0]["id"].as_str().unwrap().starts_with("tcfb_"));
    }

    #[test]
    fn tool_call_tag_json_args() {
        let text = r#"<tool_call>grep}{"pattern": "TODO", "path": "src"}</tool_call>"#;
        let calls = parse_degraded_tool_calls(text).unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0]["function"]["name"], "grep");
        let args: serde_json::Map<String, Value> =
            serde_json::from_str(calls[0]["function"]["arguments"].as_str().unwrap()).unwrap();
        assert_eq!(args["pattern"], "TODO");
        assert_eq!(args["path"], "src");
    }

    #[test]
    fn tool_call_tag_function_call_style() {
        let text = r#"<tool_call>read_file({"path":"a.rs"})</tool_call>"#;
        let calls = parse_degraded_tool_calls(text).unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0]["function"]["name"], "read_file");
        let args: serde_json::Map<String, Value> =
            serde_json::from_str(calls[0]["function"]["arguments"].as_str().unwrap()).unwrap();
        assert_eq!(args["path"], "a.rs");
    }

    #[test]
    fn tool_call_tag_with_null_bytes() {
        // Real-world pattern: tool call followed by binary garbage
        let text = "<tool_call>bash)(ls)\0\0\0\0</tool_call>";
        let calls = parse_degraded_tool_calls(text).unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0]["function"]["name"], "bash");
    }

    #[test]
    fn tool_call_tag_no_closing_tag() {
        // Some models don't emit closing tag
        let text = "<tool_call>bash)(echo hi)";
        let calls = parse_degraded_tool_calls(text).unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0]["function"]["name"], "bash");
    }

    #[test]
    fn tool_call_tag_returns_none_for_no_tags() {
        assert!(parse_degraded_tool_calls("just normal text").is_none());
        assert!(parse_degraded_tool_calls("").is_none());
    }

    #[test]
    fn tool_call_tag_rejects_prose_with_tag() {
        let text = "The model emitted <tool_call>bash)(echo hello)</tool_call> which is a known degradation pattern that we handle.";
        assert!(parse_degraded_tool_calls(text).is_none());
    }

    #[test]
    fn tool_call_tag_strip_removes_parsed() {
        let text = "Let me try.\n<tool_call>bash)(echo hi)</tool_call>\nDone.";
        assert!(parse_degraded_tool_calls(text).is_none());
        assert_eq!(strip_degraded_tool_calls(text), text);

        let call = "<tool_call>bash)(echo hi)</tool_call>";
        assert_eq!(parse_degraded_tool_calls(call).unwrap().len(), 1);
        assert!(strip_degraded_tool_calls(call).is_empty());
    }

    #[test]
    fn tool_call_real_session_pattern_bash() {
        // Exact pattern from session 3bc7fc43
        let text = r#"<tool_call>bash)(git log -1 --format="%H%n%an%n%ae%n%s%n%b" HEAD)"#;
        let calls = parse_degraded_tool_calls(text).unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0]["function"]["name"], "bash");
        let args: serde_json::Map<String, Value> =
            serde_json::from_str(calls[0]["function"]["arguments"].as_str().unwrap()).unwrap();
        assert!(args["command"].as_str().unwrap().contains("git log"));
    }

    #[test]
    fn tool_call_real_session_pattern_mcp() {
        // Exact pattern from session 3bc7fc43 (with null bytes stripped)
        let text = "<tool_call>mcp__git_log}{\"per_page\": 1, \"format\": \"fuller\"}}</tool_call>";
        let calls = parse_degraded_tool_calls(text).unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0]["function"]["name"], "mcp__git_log");
        let args: serde_json::Map<String, Value> =
            serde_json::from_str(calls[0]["function"]["arguments"].as_str().unwrap()).unwrap();
        assert_eq!(args["per_page"], 1);
    }

    // ─── Unified Parser Tests ──────────────────────────────────────

    #[test]
    fn unified_keeps_mixed_fallback_calls_in_source_order() {
        let text = r#"<tool_call>bash)(echo first)</tool_call>
<invoke name="bash">
<parameter name="command">echo second</parameter>
</invoke>"#;
        let calls = parse_degraded_tool_calls(text).unwrap();
        assert_eq!(calls.len(), 2);
        assert_eq!(
            calls[0]["function"]["arguments"],
            r#"{"command":"echo first"}"#
        );
        assert_eq!(
            calls[1]["function"]["arguments"],
            r#"{"command":"echo second"}"#
        );
    }

    #[test]
    fn unified_deduplicates_the_same_call_across_fallback_formats() {
        let text = r#"<invoke name="bash">
<parameter name="command">echo same</parameter>
</invoke>
<tool_call>bash)(echo same)</tool_call>"#;
        let calls = parse_degraded_tool_calls(text).unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0]["function"]["name"], "bash");
        assert!(calls[0]["id"].as_str().unwrap().starts_with("xmlfb_"));
    }

    #[test]
    fn unified_falls_back_to_tool_call() {
        let text = "<tool_call>bash)(echo hi)</tool_call>";
        let calls = parse_degraded_tool_calls(text).unwrap();
        assert_eq!(calls[0]["function"]["name"], "bash");
        assert!(calls[0]["id"].as_str().unwrap().starts_with("tcfb_"));
    }

    #[test]
    fn unified_returns_none_for_plain_text() {
        assert!(parse_degraded_tool_calls("just normal text").is_none());
    }

    // ─── Regression: prose-prefixed invoke leak (session 47ff190c) ──────────
    //
    // LLM outputs a sentence of prose before the <invoke> block.
    // With MAX_NON_XML_RATIO=0.20 the prose pushes non-xml ratio above the
    // threshold and parse_xml_tool_calls returns None — the XML leaks to output.

    #[test]
    fn prose_prefix_invoke_is_parsed_not_leaked() {
        // Exact pattern from the user-reported session: one sentence of prose
        // followed by a valid <invoke> block.
        let text = "1. Let me start by exploring the project structure and understanding the context better.\n\n\
<invoke name=\"list_dir\">\n\
<parameter name=\"path\">/workspace/astra</parameter>\n\
</invoke>";
        let calls = parse_degraded_tool_calls(text);
        assert!(
            calls.is_some(),
            "invoke block with prose prefix should be parsed, not leaked to output"
        );
        let calls = calls.unwrap();
        assert_eq!(calls[0]["function"]["name"], "list_dir");
    }

    #[test]
    fn prose_prefix_invoke_is_stripped_from_text() {
        let text = "1. Let me start by exploring the project structure and understanding the context better.\n\n\
<invoke name=\"list_dir\">\n\
<parameter name=\"path\">/workspace/astra</parameter>\n\
</invoke>";
        let stripped = strip_degraded_tool_calls(text);
        assert!(
            !stripped.contains("<invoke"),
            "invoke block must be stripped from output text, got: {stripped:?}"
        );
    }

    #[test]
    fn truncated_invoke_tail_is_stripped_from_tool_turn_text() {
        let text = "I will inspect the repository.\n\n\
<invoke name=\"bash\">\n\
<parameter name=\"command\">pwd</parameter>";
        let stripped = strip_degraded_tool_calls(text);
        assert_eq!(stripped, "I will inspect the repository.");
        assert!(!stripped.contains("<invoke"));
        assert!(!stripped.contains("<parameter"));
        assert!(!stripped.contains("pwd"));
    }

    #[test]
    fn inline_invoke_mentions_are_not_stripped_as_truncated_tool_blocks() {
        let text = "The literal <invoke name=\"bash\"> tag appears in this review.";
        assert_eq!(strip_degraded_tool_calls(text), text);
    }

    #[test]
    fn bare_invoke_with_trailing_prose_is_not_executed() {
        // A bare invoke followed by explanatory text is ambiguous: preserve
        // the response instead of executing a block that may only be an
        // example in the explanation.
        let text = "I'll help you with that. Let me check the directory first.\n\n\
<invoke name=\"bash\">\n\
<parameter name=\"command\">ls -la</parameter>\n\
</invoke>\n\nThen I'll analyze the results.";
        let calls = parse_degraded_tool_calls(text);
        assert!(calls.is_none());
    }

    #[test]
    fn nested_markup_inside_invoke_parameter_is_not_a_second_call() {
        let text = r#"<invoke name="bash">
<parameter name="command">printf '<tool_call>bash)(echo nested)</tool_call>'</parameter>
</invoke>"#;
        let calls = parse_degraded_tool_calls(text).expect("outer invoke should parse");
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0]["function"]["name"], "bash");
        assert_eq!(strip_degraded_tool_calls(text), "");
    }

    #[test]
    fn adjacent_mixed_fallback_blocks_are_not_treated_as_nested() {
        let text = r#"<invoke name="bash"><parameter name="command">echo one</parameter></invoke>
<tool_call>bash)(echo two)</tool_call>"#;
        let calls = parse_degraded_tool_calls(text).expect("both adjacent blocks should parse");
        assert_eq!(calls.len(), 2);
        assert_eq!(strip_degraded_tool_calls(text), "");
    }

    #[test]
    fn mixed_suffix_uses_complete_envelopes_in_source_order() {
        let bare = r#"<invoke name="first"/>"#;
        let k2 = r#"<|tool_calls_section_begin|><|tool_call_begin|>functions.second:0<|tool_call_argument_begin|>{}<|tool_call_end|><|tool_calls_section_end|>"#;
        let moonshot = r#"<|open|>tools<|sep|><|open|>call tool="third"<|sep|>{}<|close|>call<|sep|><|close|>tools<|sep|>"#;
        let dsml = r#"<|DSML|calls><|DSML|invoke name="fourth">{}</|DSML|invoke></|DSML|calls>"#;
        let blocks = [
            (bare, "first"),
            (k2, "second"),
            (moonshot, "third"),
            (dsml, "fourth"),
            ("<tool_call>fifth({})</tool_call>", "fifth"),
        ];
        for (a, first) in blocks {
            for (b, second) in blocks {
                for (c, third) in blocks {
                    for gap in ["", " ", "\n"] {
                        let text = [a, b, c].join(gap);
                        let result = analyze_degraded_tool_calls(&text);
                        let names = result
                            .calls
                            .iter()
                            .map(|call| call["function"]["name"].as_str().unwrap());
                        assert!(names.eq([first, second, third]), "{text}");
                        assert!(result.stripped_text.trim().is_empty(), "{text}");
                    }
                }
            }
        }
        for (block, name) in [(k2, "second"), (moonshot, "third"), (dsml, "fourth")] {
            for text in [
                format!("{bare} example {block}"),
                format!("{bare}{block} example"),
            ] {
                let result = analyze_degraded_tool_calls(&text);
                assert_eq!(result.calls.len(), 1);
                assert_eq!(result.calls[0]["function"]["name"], name);
                assert!(
                    result.stripped_text.contains(bare),
                    "{text} -> {:?}",
                    result.stripped_text
                );
            }
        }
        let multiple = moonshot.replace(
            "<|close|>tools",
            r#"<|open|>call tool="other"<|sep|>{}<|close|>call<|sep|><|close|>tools"#,
        );
        assert_eq!(
            analyze_degraded_tool_calls(&format!("{bare}{multiple}"))
                .calls
                .len(),
            3
        );
        let broken = dsml.replace("</|DSML|invoke>", "");
        let result = analyze_degraded_tool_calls(&format!("{bare}{broken}"));
        assert_eq!(result.calls.len(), 1);
        assert_eq!(result.calls[0]["function"]["name"], "fourth");
        let with_prose = k2.replace("<|tool_call_begin|>", "example <|tool_call_begin|>");
        assert_eq!(
            analyze_degraded_tool_calls(&format!("{bare}{with_prose}"))
                .calls
                .len(),
            1
        );
        for invalid in [
            "<|tool_calls_section_begin|>",
            "<|open|>tools<|sep|><|close|>tools",
            "<|DSML|calls></|DSML|calls>",
        ] {
            assert!(
                analyze_degraded_tool_calls(&format!("{bare}{invalid}"))
                    .calls
                    .is_empty()
            );
        }
    }

    #[test]
    fn equivalent_encodings_preserve_the_largest_repeat_count() {
        let blocks = [
            r#"<invoke name="bash"><parameter name="command">echo same</parameter></invoke>"#,
            r#"<|DSML|calls><|DSML|invoke name="bash">{"command":"echo same"}</|DSML|invoke></|DSML|calls>"#,
            r#"<tool_call>bash)(echo same)</tool_call>"#,
            r#"<|tool_calls_section_begin|><|tool_call_begin|>functions.bash:0<|tool_call_argument_begin|>{"command":"echo same"}<|tool_call_end|><|tool_calls_section_end|>"#,
            r#"<|open|>tools<|sep|><|open|>call tool="bash"<|sep|>{"command":"echo same"}<|close|>call<|close|>tools"#,
        ];
        for a in blocks {
            for b in blocks {
                for c in blocks {
                    let text = [a, b, c].join("\n");
                    let result = analyze_degraded_tool_calls(&text);
                    let expected = if a == b && b == c {
                        3
                    } else if a == b || b == c || a == c {
                        2
                    } else {
                        1
                    };
                    assert_eq!(result.calls.len(), expected, "{text}");
                    assert!(result.stripped_text.trim().is_empty());
                }
            }
        }
    }

    #[test]
    fn cross_format_dedup_canonicalizes_json_argument_key_order() {
        let text = r#"<invoke name="mcp">
<parameter name="z">1</parameter><parameter name="a">2</parameter>
</invoke>
<tool_call>mcp{"a":"2","z":"1"}</tool_call>"#;
        let calls = parse_degraded_tool_calls(text).expect("fallback blocks should parse");
        assert_eq!(calls.len(), 1);
    }

    #[test]
    fn rejected_tag_is_not_stripped_when_a_different_invoke_is_accepted() {
        let text = concat!(
            "< ||DSML||tool_calls >< ||DSML||invoke name=\"bash\">",
            "< ||DSML||parameter name=\"command\">echo ok</ ||DSML||parameter>",
            "</ ||DSML||invoke></ ||DSML||tool_calls>\n",
            "This explanation is intentionally long enough to make the adjacent ",
            "ambiguous tag untrusted: <tool_call>bash)(echo maybe)</tool_call>"
        );
        assert_eq!(parse_degraded_tool_calls(text).unwrap().len(), 1);
        let stripped = strip_degraded_tool_calls(text);
        assert!(stripped.contains("<tool_call>"));
    }

    #[test]
    fn strip_residual_fragments_removes_parameter_tags() {
        let input = "所有任务已完成。更新一下 task board 状态：  <parameter=action> update  <parameter=new_status> completed";
        let result = strip_residual_xml_fragments(input);
        assert!(!result.contains("<parameter="));
        assert!(!result.contains("<function="));
        assert!(result.contains("所有任务已完成"));
        assert!(!result.contains("update"));
        assert!(!result.contains("completed"));
    }

    #[test]
    fn strip_residual_fragments_removes_function_tags() {
        let input = "text\n<function=task> <parameter=action> update  <parameter=new_status> completed  <parameter=task_id> task-5\nmore";
        let result = strip_residual_xml_fragments(input);
        assert!(!result.contains("<parameter="));
        assert!(!result.contains("<function="));
        assert!(result.contains("text"));
        assert!(result.contains("more"));
        assert!(!result.contains("update"));
        assert!(!result.contains("task-5"));
    }

    #[test]
    fn strip_residual_fragments_preserves_normal_text() {
        let input = "normal text without any fragments at all";
        let result = strip_residual_xml_fragments(input);
        assert_eq!(result, input);
    }

    #[test]
    fn strip_residual_fragments_handles_user_transcript() {
        let input = "所有任务已完成。更新一下 stale 的 task board 状态：  <parameter=action> update  <parameter=new_status> completed\n<parameter=task_id> task-3\n\n<function=task> <parameter=action> update  <parameter=new_status> completed  <parameter=task_id> task-4\n\n<function=task> <parameter=action> update  <parameter=new_status> completed  <parameter=task_id> task-5";
        let result = strip_residual_xml_fragments(input);
        assert!(!result.contains("<parameter="));
        assert!(!result.contains("<function="));
        assert!(result.contains("所有任务已完成"));
        assert!(!result.contains("task-3"));
        assert!(!result.contains("task-4"));
        assert!(!result.contains("task-5"));
    }

    #[test]
    fn kimi_k2_tool_calls_section_recovers_calls_and_strips_display() {
        let payload = concat!(
            "Inspecting workspace first.\n",
            "<|tool_calls_section_begin|>",
            "<|tool_call_begin|>functions.bash:0<|tool_call_argument_begin|>",
            r#"{"command":"ls -la"}"#,
            "<|tool_call_end|>",
            "<|tool_call_begin|>functions.read_file:1<|tool_call_argument_begin|>",
            r#"{"path":"README.md"}"#,
            "<|tool_call_end|>",
            "<|tool_calls_section_end|>"
        );
        let calls = parse_degraded_tool_calls(payload).expect("should recover Kimi K2 calls");
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0]["function"]["name"], "bash");
        assert_eq!(
            serde_json::from_str::<Value>(calls[0]["function"]["arguments"].as_str().unwrap())
                .unwrap(),
            json!({"command": "ls -la"})
        );
        assert_eq!(calls[1]["function"]["name"], "read_file");
        assert_eq!(
            serde_json::from_str::<Value>(calls[1]["function"]["arguments"].as_str().unwrap())
                .unwrap(),
            json!({"path": "README.md"})
        );
        assert_eq!(
            strip_degraded_tool_calls(payload).trim(),
            "Inspecting workspace first."
        );
        assert!(!has_unparseable_degraded_tool_markup(payload));
    }

    #[test]
    fn kimi_open_tools_sep_recovers_calls_and_strips_display() {
        let payload = concat!(
            "Checking file.\n",
            "<|open|>tools<|sep|>",
            r#"<|open|>call tool="read_file"<|sep|>{"path":"src/lib.rs"}<|close|>call<|sep|>"#,
            "<|close|>tools<|sep|>"
        );
        let calls = parse_degraded_tool_calls(payload).expect("should recover open/tools calls");
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0]["function"]["name"], "read_file");
        assert_eq!(
            serde_json::from_str::<Value>(calls[0]["function"]["arguments"].as_str().unwrap())
                .unwrap(),
            json!({"path": "src/lib.rs"})
        );
        assert_eq!(strip_degraded_tool_calls(payload).trim(), "Checking file.");
        assert!(!has_unparseable_degraded_tool_markup(payload));
    }

    #[test]
    fn kimi_stream_filter_suppresses_leaks_across_chunks_and_preserves_markdown_literals() {
        let leak = concat!(
            "Before ",
            "<|tool_calls_section_begin|><|tool_call_begin|>functions.bash:0",
            r#"<|tool_call_argument_begin|>{"command":"pwd"}<|tool_call_end|><|tool_calls_section_end|>"#,
            " after ",
            r#"<|open|>tools<|sep|><|open|>call tool="bash"<|sep|>{"command":"ls"}<|close|>call<|sep|><|close|>tools<|sep|>"#,
            " done."
        );
        for chunk_size in [1usize, 3, 7, 17] {
            let mut filter = DsmlToolCallStreamFilter::default();
            let mut visible = String::new();
            for chunk in leak.as_bytes().chunks(chunk_size) {
                visible.push_str(&filter.push(std::str::from_utf8(chunk).unwrap()));
            }
            visible.push_str(&filter.finish());
            assert_eq!(visible, "Before  after  done.", "chunk_size={chunk_size}");
        }

        let quoted = concat!(
            "Example Kimi token format:\n",
            "```text\n",
            "<|tool_calls_section_begin|><|tool_call_begin|>functions.bash:0<|tool_call_argument_begin|>{\"command\":\"pwd\"}<|tool_call_end|><|tool_calls_section_end|>\n",
            "```\n",
            "Inline `<|open|>tools<|sep|>` stays visible."
        );
        assert!(parse_degraded_tool_calls(quoted).is_none());
        assert!(!has_unparseable_degraded_tool_markup(quoted));
        assert_eq!(filter_dsml_tool_call_markup_for_display(quoted), quoted);
        let mut filter = DsmlToolCallStreamFilter::default();
        let mut visible = String::new();
        for ch in quoted.chars() {
            visible.push_str(&filter.push(&ch.to_string()));
        }
        visible.push_str(&filter.finish());
        assert_eq!(visible, quoted);
    }

    #[test]
    fn kimi_unparseable_or_truncated_leak_is_stripped_and_flagged() {
        for truncated in [
            "<|tool_calls_section_begin|><|tool_call_begin|>functions.bash:0<|tool_call_argument_begin|>{\"command\":\"unterminated",
            "<|open|>tools<|sep|><|open|>call tool=\"bash\"<|sep|>{not-json",
            "<|tool_call_begin|>functions.bash:0",
        ] {
            assert!(
                parse_degraded_tool_calls(truncated).is_none(),
                "truncated leak must not decode as executable tool call: {truncated}"
            );
            assert!(
                has_unparseable_degraded_tool_markup(truncated),
                "truncated leak must be flagged as unparseable: {truncated}"
            );
            assert_eq!(
                strip_degraded_tool_calls(truncated),
                "",
                "truncated leak must be stripped from visible text: {truncated}"
            );
            assert_eq!(filter_dsml_tool_call_markup_for_display(truncated), "");
        }
    }

    #[test]
    fn kimi_fenced_example_inside_section_produces_no_tool_calls() {
        let k2_section_with_fenced_example = concat!(
            "<|tool_calls_section_begin|>\n",
            "```text\n",
            "<|tool_call_begin|>functions.read_file:0<|tool_call_argument_begin|>{\"path\":\"demo\"}<|tool_call_end|>\n",
            "```\n",
            "<|tool_calls_section_end|>"
        );
        assert!(
            parse_degraded_tool_calls(k2_section_with_fenced_example).is_none(),
            "fenced K2 example inside section markers must not produce an executable tool call"
        );

        let open_tools_with_fenced_example = concat!(
            "<|open|>tools<|sep|>\n",
            "```text\n",
            r#"<|open|>call tool="read_file"<|sep|>{"path":"demo"}<|close|>call<|sep|>"#,
            "\n```\n",
            "<|close|>tools<|sep|>"
        );
        assert!(
            parse_degraded_tool_calls(open_tools_with_fenced_example).is_none(),
            "fenced open/tools example inside section markers must not produce an executable tool call"
        );
    }

    #[test]
    fn kimi_stream_filter_keeps_backticks_in_tool_arguments_hidden_across_split_chunks() {
        let payload = concat!(
            "Writing file.\n",
            "<|tool_calls_section_begin|>",
            "<|tool_call_begin|>functions.write_file:0<|tool_call_argument_begin|>",
            r#"{"path":"doc.md","content":"Use `example` here"}"#,
            "<|tool_call_end|><|tool_calls_section_end|>",
            "\nDone."
        );
        let calls = parse_degraded_tool_calls(payload).expect("valid K2 write_file call");
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0]["function"]["name"], "write_file");
        assert_eq!(
            serde_json::from_str::<Value>(calls[0]["function"]["arguments"].as_str().unwrap())
                .unwrap(),
            json!({"path": "doc.md", "content": "Use `example` here"})
        );
        for chunk_size in [1usize, 2, 5, 11, payload.len()] {
            let mut filter = DsmlToolCallStreamFilter::default();
            let mut visible = String::new();
            for chunk in payload.as_bytes().chunks(chunk_size) {
                visible.push_str(&filter.push(std::str::from_utf8(chunk).unwrap()));
            }
            visible.push_str(&filter.finish());
            assert_eq!(
                visible, "Writing file.\n\nDone.",
                "backtick-delimited argument JSON must never leak to display (chunk_size={chunk_size})"
            );
        }
    }

    #[test]
    fn moonshot_malformed_nested_or_duplicate_header_never_binds_wrong_tool() {
        let nested_header = concat!(
            r#"<|open|>call tool="first" "#,
            r#"<|open|>call tool="second"<|sep|>{"value":"second"}<|close|>call<|sep|>"#
        );
        let calls = parse_degraded_tool_calls(nested_header)
            .expect("valid second call should recover without binding to malformed first header");
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0]["function"]["name"], "second");
        assert_eq!(
            serde_json::from_str::<Value>(calls[0]["function"]["arguments"].as_str().unwrap())
                .unwrap(),
            json!({"value": "second"})
        );

        // Duplicate/conflicting tool attributes in one header must be rejected.
        let duplicate_attr =
            r#"<|open|>call tool="first" tool="second"<|sep|>{"value":"x"}<|close|>call<|sep|>"#;
        assert!(
            parse_degraded_tool_calls(duplicate_attr).is_none(),
            "duplicate tool attributes must be rejected"
        );
        let conflicting_name_attr =
            r#"<|open|>call tool="first" name="second"<|sep|>{"value":"x"}<|close|>call<|sep|>"#;
        assert!(
            parse_degraded_tool_calls(conflicting_name_attr).is_none(),
            "conflicting tool/name attributes must be rejected"
        );
    }

    #[test]
    fn kimi_opaque_json_arguments_isolate_html_and_marker_strings_across_calls_and_chunks() {
        for tricky_content in ["Use <code> here", "Use <|tool_calls_section_end|> here"] {
            let payload = format!(
                concat!(
                    "<|tool_calls_section_begin|>",
                    "<|tool_call_begin|>functions.write_file:0<|tool_call_argument_begin|>",
                    "{{\"path\":\"a.md\",\"content\":\"{}\"}}",
                    "<|tool_call_end|>",
                    "<|tool_call_begin|>functions.write_file:1<|tool_call_argument_begin|>",
                    "{{\"path\":\"b.md\",\"content\":\"ok\"}}",
                    "<|tool_call_end|>",
                    "<|tool_calls_section_end|>Done"
                ),
                tricky_content
            );

            let calls = parse_degraded_tool_calls(&payload)
                .unwrap_or_else(|| panic!("both calls must recover for {tricky_content:?}"));
            assert_eq!(
                calls.len(),
                2,
                "both calls must survive for {tricky_content:?}: {calls:#?}"
            );
            assert_eq!(
                serde_json::from_str::<Value>(calls[0]["function"]["arguments"].as_str().unwrap())
                    .unwrap(),
                json!({"path": "a.md", "content": tricky_content})
            );
            assert_eq!(
                serde_json::from_str::<Value>(calls[1]["function"]["arguments"].as_str().unwrap())
                    .unwrap(),
                json!({"path": "b.md", "content": "ok"})
            );
            assert_eq!(
                strip_degraded_tool_calls(&payload),
                "Done",
                "final text must preserve trailing Done for {tricky_content:?}"
            );
            assert_eq!(filter_dsml_tool_call_markup_for_display(&payload), "Done");

            for chunk_size in [1usize, 3, 7, 19, payload.len()] {
                let mut filter = DsmlToolCallStreamFilter::default();
                let mut visible = String::new();
                for chunk in payload.as_bytes().chunks(chunk_size) {
                    visible.push_str(&filter.push(std::str::from_utf8(chunk).unwrap()));
                }
                visible.push_str(&filter.finish());
                assert_eq!(
                    visible, "Done",
                    "streaming callback must show only Done for {tricky_content:?} (chunk_size={chunk_size})"
                );
            }
        }
    }

    #[test]
    fn moonshot_bare_closer_before_suffixed_closer_preserves_between_prose_and_both_calls() {
        let payload = concat!(
            r#"<|open|>call tool="read_file"<|sep|>{"path":"a.rs"}<|close|>call"#,
            " Between ",
            r#"<|open|>call tool="read_file"<|sep|>{"path":"b.rs"}<|close|>call<|sep|>"#
        );
        let calls = parse_degraded_tool_calls(payload).expect("both standalone calls must recover");
        assert_eq!(calls.len(), 2);
        assert_eq!(
            serde_json::from_str::<Value>(calls[0]["function"]["arguments"].as_str().unwrap())
                .unwrap(),
            json!({"path": "a.rs"})
        );
        assert_eq!(
            serde_json::from_str::<Value>(calls[1]["function"]["arguments"].as_str().unwrap())
                .unwrap(),
            json!({"path": "b.rs"})
        );
        assert_eq!(strip_degraded_tool_calls(payload), " Between ");
        assert_eq!(
            filter_dsml_tool_call_markup_for_display(payload),
            " Between "
        );

        for chunk_size in [1usize, 2, 5, 13, payload.len()] {
            let mut filter = DsmlToolCallStreamFilter::default();
            let mut visible = String::new();
            for chunk in payload.as_bytes().chunks(chunk_size) {
                visible.push_str(&filter.push(std::str::from_utf8(chunk).unwrap()));
            }
            visible.push_str(&filter.finish());
            assert_eq!(
                visible, " Between ",
                "stream filter must preserve Between (chunk_size={chunk_size})"
            );
        }
    }

    #[test]
    fn kimi_standalone_calls_match_complete_projection_across_every_single_split_position() {
        let payloads = [
            (
                concat!(
                    "abc",
                    "<|tool_call_begin|>functions.read_file:0<|tool_call_argument_begin|>",
                    r#"{"path":"b"}"#,
                    "<|tool_call_end|>",
                    "xyz"
                ),
                "abcxyz",
                "read_file",
            ),
            (
                concat!(
                    "abc",
                    "<|tool_call_begin|>functions.write_file:0<|tool_call_argument_begin|>",
                    r#"{"path":"a.md","content":"Use `example` and <code>x</code>"}"#,
                    "<|tool_call_end|>",
                    "xyz"
                ),
                "abcxyz",
                "write_file",
            ),
            (
                concat!(
                    "abc",
                    r#"<|open|>call tool="read_file"<|sep|>{"path":"b"}<|close|>call<|sep|>"#,
                    "xyz"
                ),
                "abcxyz",
                "read_file",
            ),
            (
                concat!(
                    "abc",
                    r#"<|open|>call tool="read_file"<|sep|>{"path":"b"}<|close|>call"#,
                    "xyz"
                ),
                "abcxyz",
                "read_file",
            ),
        ];

        for (payload, expected_visible, expected_name) in payloads {
            let analysis = analyze_degraded_tool_calls(payload);
            assert_eq!(analysis.calls.len(), 1);
            assert_eq!(
                analysis.calls[0]["function"]["name"].as_str(),
                Some(expected_name)
            );
            assert!(analysis.has_kimi_markup);
            assert!(!analysis.has_unparseable_kimi_markup);
            assert_eq!(analysis.stripped_text, expected_visible);
            assert_eq!(strip_degraded_tool_calls(payload), expected_visible);
            assert_eq!(
                filter_dsml_tool_call_markup_for_display(payload),
                expected_visible
            );

            // Exhaustively test every single UTF-8 split boundary.
            for split in 0..=payload.len() {
                if !payload.is_char_boundary(split) {
                    continue;
                }
                let (left, right) = payload.split_at(split);
                let mut filter = DsmlToolCallStreamFilter::default();
                let mut visible = filter.push(left);
                visible.push_str(&filter.push(right));
                visible.push_str(&filter.finish());
                assert_eq!(
                    visible, expected_visible,
                    "split={split} ({left:?} | {right:?}) diverged from complete projection"
                );
            }
        }
    }

    #[test]
    fn kimi_fenced_section_closer_inside_section_gap_does_not_close_streaming_or_decode() {
        let k2_payload = concat!(
            "Start",
            "<|tool_calls_section_begin|>\n",
            "```text\n<|tool_calls_section_end|>\n```\n",
            "<|tool_call_begin|>functions.read_file:0<|tool_call_argument_begin|>",
            r#"{"path":"secret/file.rs"}"#,
            "<|tool_call_end|>\n",
            "<|tool_calls_section_end|>",
            "End"
        );
        let open_payload = concat!(
            "Start",
            "<|open|>tools<|sep|>\n",
            "```text\n<|close|>tools<|sep|>\n```\n",
            r#"<|open|>call tool="read_file"<|sep|>{"path":"secret/file.rs"}<|close|>call<|sep|>"#,
            "\n<|close|>tools<|sep|>",
            "End"
        );

        let open_bare_before_code = concat!(
            "Start",
            "<|open|>tools<|sep|>",
            r#"<|open|>call tool="read_file"<|sep|>{"path":"secret/file.rs"}<|close|>call"#,
            "<|close|>tools",
            "`code`End"
        );
        let analysis = analyze_degraded_tool_calls(open_bare_before_code);
        assert_eq!(analysis.calls.len(), 1);
        assert_eq!(analysis.stripped_text, "Start`code`End");
        for split in 0..=open_bare_before_code.len() {
            let (left, right) = open_bare_before_code.split_at(split);
            let mut filter = DsmlToolCallStreamFilter::default();
            let mut visible = filter.push(left);
            visible.push_str(&filter.push(right));
            visible.push_str(&filter.finish());
            assert_eq!(visible, "Start`code`End", "split={split}");
        }

        for payload in [k2_payload, open_payload] {
            let analysis = analyze_degraded_tool_calls(payload);
            assert_eq!(analysis.calls.len(), 1);
            assert_eq!(
                analysis.calls[0]["function"]["name"].as_str(),
                Some("read_file")
            );
            assert_eq!(
                serde_json::from_str::<Value>(
                    analysis.calls[0]["function"]["arguments"].as_str().unwrap()
                )
                .unwrap(),
                json!({"path": "secret/file.rs"})
            );
            assert_eq!(analysis.stripped_text, "StartEnd");
            assert_eq!(
                filter_dsml_tool_call_markup_for_display(payload),
                "StartEnd"
            );

            // Single-byte streaming.
            let mut byte_filter = DsmlToolCallStreamFilter::default();
            let mut byte_visible = String::new();
            for b in payload.as_bytes().chunks(1) {
                byte_visible.push_str(&byte_filter.push(std::str::from_utf8(b).unwrap()));
            }
            byte_visible.push_str(&byte_filter.finish());
            assert_eq!(byte_visible, "StartEnd");

            // Every single split boundary.
            for split in 0..=payload.len() {
                if !payload.is_char_boundary(split) {
                    continue;
                }
                let (left, right) = payload.split_at(split);
                let mut filter = DsmlToolCallStreamFilter::default();
                let mut visible = filter.push(left);
                visible.push_str(&filter.push(right));
                visible.push_str(&filter.finish());
                assert_eq!(
                    visible, "StartEnd",
                    "fenced section closer leaked on split={split}"
                );
            }
        }
    }

    fn check_recovery(text: &str, expected: &str, names: &[&str]) {
        let analysis = analyze_degraded_tool_calls(text);
        assert_eq!(analysis.stripped_text, expected);
        assert_eq!(
            analysis
                .calls
                .iter()
                .map(|call| call["function"]["name"].as_str().unwrap())
                .collect::<Vec<_>>(),
            names
        );
        for (split, _) in text.char_indices() {
            let mut filter = DsmlToolCallStreamFilter::default();
            let visible =
                filter.push(&text[..split]) + &filter.push(&text[split..]) + &filter.finish();
            assert_eq!(visible, expected, "split={split}");
        }
    }

    #[test]
    fn moonshot_optional_separator_preserves_the_next_frame() {
        let section = r#"<|open|>tools<|sep|><|open|>call tool="read_file"<|sep|>{"path":"a"}<|close|>call<|close|>tools"#;
        for sep in ["", "<|sep|>"] {
            for gap in ["", "<code>ok</code> tail", "<!--note-->"] {
                check_recovery(
                    &format!("before {section}{sep}{gap}{section} after"),
                    &format!("before {gap} after"),
                    &["read_file", "read_file"],
                );
            }
        }
    }

    #[test]
    fn kimi_arguments_never_change_later_dsml_lexing() {
        let dsml = r#"<｜DSML｜ calls><｜DSML｜ invoke name="read_file"><｜DSML｜ parameter name="path" string="true">other.txt</｜DSML｜ parameter></｜DSML｜ invoke></｜DSML｜ calls>"#;
        for snippet in ["<code>", "<!--", "<invoke>", "中文<|tool_call_end|>"] {
            let args = json!({"path":"snippet.txt","content":snippet});
            let text = format!(
                "start <|tool_call_begin|>functions.write_file:0<|tool_call_argument_begin|>{args}<|tool_call_end|> middle {dsml} tail"
            );
            check_recovery(&text, "start  middle  tail", &["write_file", "read_file"]);
            let analysis = analyze_degraded_tool_calls(&text);
            assert_eq!(
                analysis.calls[1]["function"]["arguments"],
                r#"{"path":"other.txt"}"#
            );
        }
    }

    #[test]
    fn unfinished_json_stops_only_at_unquoted_closers() {
        for (start, end) in [
            (
                "<|tool_calls_section_begin|><|tool_call_begin|>functions.read_file:0<|tool_call_argument_begin|>",
                "<|tool_call_end|><|tool_calls_section_end|>",
            ),
            (
                r#"<|open|>tools<|sep|><|open|>call tool="read_file"<|sep|>"#,
                "<|close|>call<|sep|><|close|>tools<|sep|>",
            ),
        ] {
            let text = format!(
                r#"before {start}{{"path":"bad{end}"{end}important {start}{{"path":"good"}}{end}done"#
            );
            check_recovery(&text, "before important done", &["read_file"]);
            assert_eq!(
                analyze_degraded_tool_calls(&text).calls[0]["function"]["arguments"],
                r#"{"path":"good"}"#
            );
        }
    }

    #[test]
    fn kimi_missing_call_closer_is_bounded_by_section_end_and_recovers_later_section() {
        let k2_payload = concat!(
            "<|tool_calls_section_begin|>",
            "<|tool_call_begin|>functions.bad_call:0<|tool_call_argument_begin|>",
            r#"{"a":1}"#,
            "<|tool_calls_section_end|>",
            "Important message",
            "<|tool_calls_section_begin|>",
            "<|tool_call_begin|>functions.read_file:0<|tool_call_argument_begin|>",
            r#"{"path":"good.rs"}"#,
            "<|tool_call_end|>",
            "<|tool_calls_section_end|>",
            "Done"
        );
        let open_payload = concat!(
            "<|open|>tools<|sep|>",
            r#"<|open|>call tool="bad_call"<|sep|>{"a":1}"#,
            "<|close|>tools<|sep|>",
            "Important message",
            "<|open|>tools<|sep|>",
            r#"<|open|>call tool="read_file"<|sep|>{"path":"good.rs"}<|close|>call<|sep|>"#,
            "<|close|>tools<|sep|>",
            "Done"
        );

        for payload in [k2_payload, open_payload] {
            let analysis = analyze_degraded_tool_calls(payload);
            assert_eq!(
                analysis.calls.len(),
                1,
                "later independent section call must still be recovered"
            );
            assert_eq!(
                analysis.calls[0]["function"]["name"].as_str(),
                Some("read_file")
            );
            assert_eq!(
                serde_json::from_str::<Value>(
                    analysis.calls[0]["function"]["arguments"].as_str().unwrap()
                )
                .unwrap(),
                json!({"path": "good.rs"})
            );
            assert_eq!(analysis.stripped_text, "Important messageDone");
            assert_eq!(strip_degraded_tool_calls(payload), "Important messageDone");
            assert_eq!(
                filter_dsml_tool_call_markup_for_display(payload),
                "Important messageDone"
            );

            for chunk_size in [1usize, 3, 11, payload.len()] {
                let mut filter = DsmlToolCallStreamFilter::default();
                let mut visible = String::new();
                for chunk in payload.as_bytes().chunks(chunk_size) {
                    visible.push_str(&filter.push(std::str::from_utf8(chunk).unwrap()));
                }
                visible.push_str(&filter.finish());
                assert_eq!(
                    visible, "Important messageDone",
                    "streaming diverged on chunk_size={chunk_size}"
                );
            }
        }
    }

    #[test]
    fn kimi_incremental_parser_handles_many_fenced_markers_and_section_calls_linearly() {
        let mut fenced = String::from("Docs:\n```text\n");
        for i in 0..512 {
            fenced.push_str(&format!("<|tool_call_begin|>functions.example:{i}\n"));
        }
        fenced.push_str("```\nTail");
        let fenced_analysis = analyze_degraded_tool_calls(&fenced);
        assert!(fenced_analysis.calls.is_empty());
        assert!(!fenced_analysis.has_kimi_markup);
        assert_eq!(fenced_analysis.stripped_text, fenced);

        let mut many_calls = String::from("Prefix<|tool_calls_section_begin|>");
        for i in 0..256 {
            many_calls.push_str(&format!(
                r#"<|tool_call_begin|>functions.read_file:{i}<|tool_call_argument_begin|>{{"path":"f{i}.rs"}}<|tool_call_end|>"#
            ));
        }
        many_calls.push_str("<|tool_calls_section_end|>Suffix");
        let calls_analysis = analyze_degraded_tool_calls(&many_calls);
        assert_eq!(calls_analysis.calls.len(), 256);
        assert!(calls_analysis.has_kimi_markup);
        assert!(!calls_analysis.has_unparseable_kimi_markup);
        assert_eq!(calls_analysis.stripped_text, "PrefixSuffix");
        assert_eq!(
            filter_dsml_tool_call_markup_for_display(&many_calls),
            "PrefixSuffix"
        );

        // Many adjacent standalone K2 calls with 2 KiB payloads (exercises the
        // iterative zero-copy cursor without quadratic suffix retention or recursion).
        let pad = "x".repeat(2048);
        let mut standalone_k2 = String::from("Lead");
        for i in 0..256 {
            standalone_k2.push_str(&format!(
                r#"<|tool_call_begin|>functions.write_file:{i}<|tool_call_argument_begin|>{{"path":"s{i}.txt","content":"{pad}"}}<|tool_call_end|>"#
            ));
        }
        standalone_k2.push_str("Trail");
        let standalone_analysis = analyze_degraded_tool_calls(&standalone_k2);
        assert_eq!(standalone_analysis.calls.len(), 256);
        assert_eq!(standalone_analysis.stripped_text, "LeadTrail");
        assert_eq!(
            filter_dsml_tool_call_markup_for_display(&standalone_k2),
            "LeadTrail"
        );

        // Many adjacent independent K2 sections with 2 KiB payloads.
        let mut adjacent_sections = String::from("Head");
        for i in 0..192 {
            adjacent_sections.push_str(&format!(
                r#"<|tool_calls_section_begin|><|tool_call_begin|>functions.write_file:{i}<|tool_call_argument_begin|>{{"path":"sec{i}.txt","content":"{pad}"}}<|tool_call_end|><|tool_calls_section_end|>"#
            ));
        }
        adjacent_sections.push_str("Foot");
        let sections_analysis = analyze_degraded_tool_calls(&adjacent_sections);
        assert_eq!(sections_analysis.calls.len(), 192);
        assert_eq!(sections_analysis.stripped_text, "HeadFoot");
        assert_eq!(
            filter_dsml_tool_call_markup_for_display(&adjacent_sections),
            "HeadFoot"
        );
    }

    #[test]
    fn dsml_close_followed_by_kimi_call_in_same_chunk_preserves_stream_and_final_parity() {
        let full = concat!(
            "start <｜DSML｜ calls><｜DSML｜ invoke name=\"write_file\">",
            "<｜DSML｜ parameter name=\"content\" string=\"true\">hello",
            "</｜DSML｜ parameter></｜DSML｜ invoke></｜DSML｜ calls>",
            " end ",
            "<|tool_call_begin|>functions.read_file:0<|tool_call_argument_begin|>",
            r#"{"path":"sample"}"#,
            "<|tool_call_end|>",
            " tail"
        );
        let expected = "start  end  tail";
        let analysis = analyze_degraded_tool_calls(full);
        assert_eq!(analysis.calls.len(), 2);
        assert_eq!(analysis.stripped_text, expected);
        assert_eq!(strip_degraded_tool_calls(full), expected);

        // Exact 3-push repro splitting before `|tool_call_end|>`.
        let mut f1 = DsmlToolCallStreamFilter::default();
        let mut out1 = f1.push(
            "start <｜DSML｜ calls><｜DSML｜ invoke name=\"write_file\"><｜DSML｜ parameter name=\"content\" string=\"true\">",
        );
        out1.push_str(&f1.push(
            "hello</｜DSML｜ parameter></｜DSML｜ invoke></｜DSML｜ calls> end <|tool_call_begin|>functions.read_file:0<|tool_call_argument_begin|>{\"path\":\"sample\"}<",
        ));
        out1.push_str(&f1.push("|tool_call_end|> tail"));
        out1.push_str(&f1.finish());
        assert_eq!(out1, expected);

        // Exact 3-push repro splitting after `<` of `<|tool_call_argument_begin|>`.
        let mut f2 = DsmlToolCallStreamFilter::default();
        let mut out2 = f2.push(
            "start <｜DSML｜ calls><｜DSML｜ invoke name=\"write_file\"><｜DSML｜ parameter name=\"content\" string=\"true\">",
        );
        out2.push_str(&f2.push(
            "hello</｜DSML｜ parameter></｜DSML｜ invoke></｜DSML｜ calls> end <|tool_call_begin|>functions.read_file:0<",
        ));
        out2.push_str(
            &f2.push("|tool_call_argument_begin|>{\"path\":\"sample\"}<|tool_call_end|> tail"),
        );
        out2.push_str(&f2.finish());
        assert_eq!(out2, expected);

        // Exhaustive 2-way split across every UTF-8 char boundary.
        for split in 0..=full.len() {
            if !full.is_char_boundary(split) {
                continue;
            }
            let (left, right) = full.split_at(split);
            let mut filter = DsmlToolCallStreamFilter::default();
            let mut visible = filter.push(left);
            visible.push_str(&filter.push(right));
            visible.push_str(&filter.finish());
            assert_eq!(visible, expected, "DSML->Kimi split={split} diverged");
        }

        // Also cover DSML -> Moonshot `<|open|>call` transition in the same chunk.
        let moonshot_full = concat!(
            "start <｜DSML｜ calls><｜DSML｜ invoke name=\"write_file\">",
            "<｜DSML｜ parameter name=\"content\" string=\"true\">hello",
            "</｜DSML｜ parameter></｜DSML｜ invoke></｜DSML｜ calls>",
            " end ",
            r#"<|open|>call tool="read_file"<|sep|>{"path":"sample"}<|close|>call<|sep|>"#,
            " tail"
        );
        assert_eq!(strip_degraded_tool_calls(moonshot_full), expected);
        let mut f3 = DsmlToolCallStreamFilter::default();
        let mut out3 = f3.push(
            "start <｜DSML｜ calls><｜DSML｜ invoke name=\"write_file\"><｜DSML｜ parameter name=\"content\" string=\"true\">",
        );
        out3.push_str(&f3.push(
            "hello</｜DSML｜ parameter></｜DSML｜ invoke></｜DSML｜ calls> end <|open|>call tool=\"read_file\"<|sep|>{\"path\":\"sample\"}<",
        ));
        out3.push_str(&f3.push("|close|>call<|sep|> tail"));
        out3.push_str(&f3.finish());
        assert_eq!(out3, expected);
    }

    #[test]
    fn markdown_escaped_native_openers_and_sections_stay_literal_across_every_two_part_split() {
        fn assert_all_two_part_splits(input: &str, expected_visible: &str) {
            for split in 0..=input.len() {
                if !input.is_char_boundary(split) {
                    continue;
                }
                let (left, right) = input.split_at(split);
                let mut filter = DsmlToolCallStreamFilter::default();
                let mut visible = filter.push(left);
                visible.push_str(&filter.push(right));
                visible.push_str(&filter.finish());
                assert_eq!(
                    visible, expected_visible,
                    "2-part split={split} diverged for input={input:?}"
                );
            }
        }

        // 1. Standalone escaped K2 and Moonshot examples (plus inline-code controls).
        let escaped_k2 = r#"Example: \<|tool_call_begin|>functions.read_file:0<|tool_call_argument_begin|>{"path":"c"}<|tool_call_end|>"#;
        let escaped_moonshot =
            r#"Example: \<|open|>call tool="read_file"<|sep|>{"path":"a"}<|close|>call"#;
        let escaped_moonshot_bare =
            r#"\<|open|>call tool="read_file"<|sep|>{"path":"a"}<|close|>call"#;
        let inline_k2 = r#"Use `<|tool_call_begin|>functions.read_file:0<|tool_call_argument_begin|>{"path":"c"}<|tool_call_end|>` literally."#;
        let inline_escaped_k2 = r#"Use `\<|tool_call_begin|>functions.read_file:0<|tool_call_argument_begin|>{"path":"c"}<|tool_call_end|>` literally."#;
        let inline_moonshot =
            r#"Use `<|open|>call tool="read_file"<|sep|>{"path":"a"}<|close|>call` literally."#;

        for literal_case in [
            escaped_k2,
            escaped_moonshot,
            escaped_moonshot_bare,
            inline_k2,
            inline_escaped_k2,
            inline_moonshot,
        ] {
            let analysis = analyze_degraded_tool_calls(literal_case);
            assert!(
                analysis.calls.is_empty(),
                "literal case must not recover calls: {literal_case:?}"
            );
            assert!(!analysis.has_kimi_markup, "{literal_case:?}");
            assert!(!analysis.has_unparseable_kimi_markup, "{literal_case:?}");
            assert_eq!(analysis.stripped_text, literal_case);
            assert_all_two_part_splits(literal_case, literal_case);
        }

        // 2. Escaped K2 and Moonshot sections keep inner unescaped calls literal.
        let escaped_k2_section = concat!(
            r#"Example: \<|tool_calls_section_begin|>"#,
            r#"<|tool_call_begin|>functions.read_file:0<|tool_call_argument_begin|>{"path":"c"}<|tool_call_end|>"#,
            r#"<|tool_calls_section_end|>"#
        );
        let escaped_moonshot_section = concat!(
            r#"Example: \<|open|>tools<|sep|>"#,
            r#"<|open|>call tool="read_file"<|sep|>{"path":"a"}<|close|>call<|sep|>"#,
            r#"<|close|>tools<|sep|>"#
        );
        let escaped_moonshot_section_bare_close = concat!(
            r#"Example: \<|open|>tools<|sep|>"#,
            r#"<|open|>call tool="read_file"<|sep|>{"path":"a"}<|close|>call"#,
            r#"<|close|>tools"#
        );
        for literal_section in [
            escaped_k2_section,
            escaped_moonshot_section,
            escaped_moonshot_section_bare_close,
        ] {
            let analysis = analyze_degraded_tool_calls(literal_section);
            assert!(
                analysis.calls.is_empty(),
                "escaped section must keep inner calls literal: {literal_section:?}"
            );
            assert!(!analysis.has_kimi_markup, "{literal_section:?}");
            assert_eq!(analysis.stripped_text, literal_section);
            assert_all_two_part_splits(literal_section, literal_section);
        }

        // 3. Appending one genuine call after each escaped example or section
        //    recovers the genuine call exactly once while keeping the example visible.
        let real_k2 = r#"<|tool_call_begin|>functions.read_file:1<|tool_call_argument_begin|>{"path":"real"}<|tool_call_end|>"#;
        let real_moonshot =
            r#"<|open|>call tool="read_file"<|sep|>{"path":"real"}<|close|>call<|sep|>"#;
        let real_moonshot_backtick =
            r#"<|open|>call tool="read_file"<|sep|>{"path":"`real`"}<|close|>call<|sep|>"#;

        for (prefix, genuine, expected_path) in [
            (escaped_k2, real_k2, "real"),
            (escaped_moonshot, real_moonshot, "real"),
            (escaped_k2_section, real_k2, "real"),
            (escaped_moonshot_section, real_moonshot, "real"),
            (
                escaped_moonshot_section_bare_close,
                real_moonshot_backtick,
                "`real`",
            ),
        ] {
            let combined = format!("{prefix}\n{genuine}");
            let expected_visible = format!("{prefix}\n");
            let analysis = analyze_degraded_tool_calls(&combined);
            assert_eq!(
                analysis.calls.len(),
                1,
                "expected exactly one genuine call for {combined:?}"
            );
            assert_eq!(analysis.calls[0]["function"]["name"], "read_file");
            let args: Value =
                serde_json::from_str(analysis.calls[0]["function"]["arguments"].as_str().unwrap())
                    .unwrap();
            assert_eq!(args["path"], expected_path);
            assert_eq!(analysis.stripped_text, expected_visible);
            assert_all_two_part_splits(&combined, &expected_visible);
        }

        // A quoted closer and call in a literal argument must never end the
        // example early, even when the next genuine call uses the same format.
        for (example, closer) in [
            (escaped_k2, "<|tool_call_end|>"),
            (escaped_moonshot, "<|close|>call"),
            (escaped_k2_section, "<|tool_calls_section_end|>"),
            (escaped_moonshot_section, "<|close|>tools"),
        ] {
            let nested = format!(
                "{closer}<|tool_call_begin|>functions.read_file:0<|tool_call_argument_begin|>{{}}<|tool_call_end|>"
            );
            let literal = example
                .replace(r#""c""#, &format!(r#""{nested}""#))
                .replace(r#""a""#, &format!(r#""{nested}""#));
            let input = format!("{literal}{real_k2}");
            let analysis = analyze_degraded_tool_calls(&input);
            assert_eq!(analysis.calls.len(), 1);
            assert_eq!(analysis.stripped_text, literal);
            assert_all_two_part_splits(&input, &literal);
        }

        // Also verify immediate adjacency after bare `<|close|>tools` (no newline, no `<|sep|>`).
        let adjacent_moonshot =
            format!("{escaped_moonshot_section_bare_close}{real_moonshot_backtick}");
        let adjacent_analysis = analyze_degraded_tool_calls(&adjacent_moonshot);
        assert_eq!(adjacent_analysis.calls.len(), 1);
        assert_eq!(
            adjacent_analysis.stripped_text,
            escaped_moonshot_section_bare_close
        );
        assert_all_two_part_splits(&adjacent_moonshot, escaped_moonshot_section_bare_close);

        // 4. Backslash escape parity across chunk boundaries:
        //    even backslashes leave `<|` unescaped (real call); odd backslashes escape `<|`.
        let even_k2 = format!(r#"Prefix \\{real_k2}"#);
        let even_analysis = analyze_degraded_tool_calls(&even_k2);
        assert_eq!(even_analysis.calls.len(), 1);
        assert_eq!(even_analysis.stripped_text, r#"Prefix \\"#);
        assert_all_two_part_splits(&even_k2, r#"Prefix \\"#);

        let odd_k2 = format!(r#"Prefix \\\{real_k2}"#);
        let odd_analysis = analyze_degraded_tool_calls(&odd_k2);
        assert!(odd_analysis.calls.is_empty());
        assert!(!odd_analysis.has_kimi_markup);
        assert_eq!(odd_analysis.stripped_text, odd_k2);
        assert_all_two_part_splits(&odd_k2, &odd_k2);

        let even_section = concat!(
            r#"Prefix \\<|tool_calls_section_begin|>"#,
            r#"<|tool_call_begin|>functions.read_file:0<|tool_call_argument_begin|>{"path":"c"}<|tool_call_end|>"#,
            r#"<|tool_calls_section_end|>"#
        );
        let even_section_analysis = analyze_degraded_tool_calls(even_section);
        assert_eq!(even_section_analysis.calls.len(), 1);
        assert_eq!(even_section_analysis.stripped_text, r#"Prefix \\"#);
        assert_all_two_part_splits(even_section, r#"Prefix \\"#);

        // 5. Unclosed escaped section ends at a blank-line paragraph boundary so
        //    a later genuine call (even with backticks in JSON) still recovers once.
        let unclosed_then_real = concat!(
            r#"Example: \<|tool_calls_section_begin|><|tool_call_begin|>functions.read_file:0<|tool_call_argument_begin|>{"path":"c"}<|tool_call_end|>"#,
            "\n\n",
            r#"<|tool_call_begin|>functions.read_file:1<|tool_call_argument_begin|>{"path":"`real`"}<|tool_call_end|>"#
        );
        let unclosed_expected_visible = concat!(
            r#"Example: \<|tool_calls_section_begin|><|tool_call_begin|>functions.read_file:0<|tool_call_argument_begin|>{"path":"c"}<|tool_call_end|>"#,
            "\n\n"
        );
        let unclosed_analysis = analyze_degraded_tool_calls(unclosed_then_real);
        assert_eq!(unclosed_analysis.calls.len(), 1);
        assert_eq!(unclosed_analysis.stripped_text, unclosed_expected_visible);
        assert_all_two_part_splits(unclosed_then_real, unclosed_expected_visible);
    }
}
