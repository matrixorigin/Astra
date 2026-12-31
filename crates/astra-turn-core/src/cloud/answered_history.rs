//! Receipts on settled answers and their compact, historical representation.
//! Only the runtime pairs turns. A model can shorten an answer, never mark a
//! request complete or supply the user's text.
use astra_core::model_wire::token_estimate::{
    estimate_appended_prose_tokens, estimate_str_tokens, prefix_within_tokens,
};
use serde_json::{Value, json};

pub use astra_core::model_wire::COMPLETED_ANSWER_FOR as COMPLETED_FOR;
pub const ANSWERED: &str = "_astra_answered_history";
const ANSWER_TOKENS: usize = 160;
const MAX_QUOTES: usize = 8;
const OMITTED: &str = "[Answer omitted]";

/// Called only on a successful terminal commit, after canonical sanitization.
pub fn bind_final_answer(message: &mut Value, run: &str, text: &str) {
    if message["role"] == "assistant"
        && message.get("tool_calls").is_none()
        && message
            .get(crate::prompt_facing::INCOMPLETE_TOOL_GROUP_FIELD)
            .is_none()
        && !text.trim().is_empty()
        && message["content"]
            .as_str()
            .is_some_and(|s| s.trim() == text.trim())
    {
        message[COMPLETED_FOR] = json!(run);
    }
}

pub(crate) fn completed_answer(message: &Value) -> Option<(&str, &str)> {
    if message["role"] != "assistant"
        || astra_turn_types::is_runtime_owned_message(message)
        || message.get("tool_calls").is_some()
        || message
            .get(crate::prompt_facing::INCOMPLETE_TOOL_GROUP_FIELD)
            .is_some()
    {
        return None;
    }
    let run = message.get(COMPLETED_FOR)?.as_str()?;
    let text = message["content"].as_str()?;
    (!run.is_empty() && !text.trim().is_empty()).then_some((run, text))
}

fn opening(message: &Value) -> Option<&str> {
    let input = astra_turn_types::run_user_input_provenance(message)?;
    (input.opening && message["content"].is_string()).then_some(input.run_id)
}

/// Pair only a removed terminal answer with a retained opening from the same
/// run. Retained intervening input, guidance and tool rounds block the pair.
pub fn paired_answers(source: &[Value], keep: &[bool]) -> Vec<Option<usize>> {
    assert_eq!(source.len(), keep.len());
    let mut paired = vec![None; source.len()];
    let mut answer = None;
    for (index, message) in source.iter().enumerate().rev() {
        if !keep[index] {
            if let Some((run, _)) = completed_answer(message) {
                answer = Some((run, index));
            }
            continue;
        }
        let pending = answer.take();
        let Some(run) = opening(message) else {
            continue;
        };
        if let Some((_, answer)) = pending.filter(|(owner, _)| *owner == run) {
            paired[index] = Some(answer);
        }
    }
    paired
}

pub fn long_replies_from_pairs<'a>(
    source: &'a [Value],
    paired: &'a [Option<usize>],
) -> impl Iterator<Item = usize> + 'a {
    let mut candidates = paired
        .iter()
        .rev()
        .filter_map(|answer| {
            let index = (*answer)?;
            let (_, text) = completed_answer(&source[index])?;
            (prefix_within_tokens(text, ANSWER_TOKENS).len() < text.len()).then_some(index)
        })
        .take(MAX_QUOTES)
        .collect::<Vec<_>>();
    for message in source {
        if candidates.is_empty() {
            break;
        }
        if message["role"] != "assistant" {
            continue;
        }
        match &message["content"] {
            Value::String(text) => remove_reply_label_collisions(text, &mut candidates),
            Value::Array(parts) => {
                for part in parts {
                    if matches!(part["type"].as_str(), Some("text" | "output_text"))
                        && let Some(text) = part
                            .get("text")
                            .or_else(|| part.get("content"))
                            .and_then(Value::as_str)
                    {
                        remove_reply_label_collisions(text, &mut candidates);
                        if candidates.is_empty() {
                            break;
                        }
                    }
                }
            }
            _ => {}
        }
    }
    candidates.into_iter()
}

fn remove_reply_label_collisions(text: &str, candidates: &mut Vec<usize>) {
    for line in text.lines() {
        let Some((id, _)) = answer_line(line.trim_start()) else {
            continue;
        };
        candidates.retain(|candidate| *candidate != id);
        if candidates.is_empty() {
            break;
        }
    }
}

/// Reuse the existing summary inference for the same pairable prefix answers
/// that the rewrite can attach. Indices remain relative to the supplied source.
pub fn long_replies(source: &[Value], keep: &[bool]) -> Vec<usize> {
    let paired = paired_answers(source, keep);
    long_replies_from_pairs(source, &paired).collect()
}

fn answer_line(line: &str) -> Option<(usize, &str)> {
    let (id, text) = line.strip_prefix("[Reply ")?.split_once(']')?;
    if id.is_empty()
        || !id.bytes().all(|byte| byte.is_ascii_digit())
        || (id.len() > 1 && id.starts_with('0'))
        || (!text.is_empty() && !text.starts_with(' '))
    {
        return None;
    }
    Some((id.parse().ok()?, text.trim()))
}

pub struct PreparedSummary {
    summary: Value,
    notes: std::collections::HashMap<usize, String>,
}

impl PreparedSummary {
    pub fn semantic(source: &[Value], keep: &[bool], mut summary: Value) -> Self {
        let requested = long_replies(source, keep);
        let notes = split_notes(&mut summary, &requested);
        Self { summary, notes }
    }

    pub fn mechanical(summary: Value) -> Self {
        Self {
            summary,
            notes: std::collections::HashMap::new(),
        }
    }
}

/// Consume only direct physical note lines from top-level paragraphs in Current
/// State. Nested block and inline containers keep examples inert. Unrequested
/// notes remain anonymous global-summary text: their conclusion is useful, but
/// an internal source index must never escape into the handoff.
fn split_notes(
    summary: &mut Value,
    requested: &[usize],
) -> std::collections::HashMap<usize, String> {
    use pulldown_cmark::{Event, Parser, Tag};

    let mut notes = std::collections::HashMap::new();
    let Some(text) = summary["content"]
        .as_str()
        .filter(|s| s.contains("[Reply "))
    else {
        return notes;
    };
    let mut body = String::with_capacity(text.len());
    let mut last_end = 0;
    let mut current_state = false;
    let mut paragraph = false;
    let mut nesting = 0usize;
    for (event, range) in Parser::new(text).into_offset_iter() {
        match event {
            Event::Start(tag) => {
                if nesting == 0 {
                    match tag {
                        Tag::Heading { .. } => {
                            current_state = text[range].trim() == "### Current State";
                        }
                        Tag::Paragraph => paragraph = current_state,
                        _ => {}
                    }
                }
                nesting += 1;
            }
            Event::End(_) => {
                nesting = nesting.saturating_sub(1);
                if nesting == 0 {
                    paragraph = false;
                }
            }
            Event::Text(_) if current_state && paragraph && nesting == 1 => {
                let start = range.start;
                if start < last_end
                    || (start != 0 && text.as_bytes()[start - 1] != b'\n')
                    || !text[start..].starts_with("[Reply ")
                {
                    continue;
                }
                let line = text[start..].lines().next().expect("reply line");
                let Some((id, note)) = answer_line(line) else {
                    continue;
                };
                body.push_str(&text[last_end..start]);
                if requested.contains(&id) {
                    notes
                        .entry(id)
                        .and_modify(|value: &mut String| value.clear())
                        .or_insert_with(|| note.to_owned());
                } else {
                    body.push_str(note);
                }
                last_end = start + line.len();
            }
            _ => {}
        }
    }
    if last_end != 0 {
        body.push_str(&text[last_end..]);
        summary["content"] = Value::String(body);
    }
    notes
}

/// The original user message stays canonical, including its identity and
/// semantics. Only attach a receipt when its own terminal answer leaves and
/// no intervening retained control, guidance or tool round needs that anchor.
/// `message_tokens` measures the actual provider-visible batch projection.
/// The summary is installed before the omission baseline is measured so its
/// evidence role, leading preamble and adjacent answered runs are all charged.
pub fn attach_answers<F>(
    source: &[Value],
    keep: &[bool],
    prepared: PreparedSummary,
    retained: &mut Vec<Value>,
    summary_index: usize,
    budget: usize,
    message_tokens: F,
) where
    F: Fn(&[Value]) -> usize,
{
    struct QuoteCandidate {
        row: usize,
        quote: String,
        delta: usize,
    }

    let PreparedSummary { summary, notes } = prepared;
    let paired = paired_answers(source, keep);
    let before = message_tokens(source);
    let mut candidates = Vec::new();
    let mut row_index = retained.len();
    for (index, message) in source.iter().enumerate().rev() {
        if !keep[index] {
            continue;
        }
        row_index -= 1;
        let row = &mut retained[row_index];
        if opening(message).is_none() {
            continue;
        }
        let quote = if let Some(existing) = message.get(ANSWERED).and_then(Value::as_str) {
            if evidence(message).is_some() {
                existing.to_owned()
            } else {
                OMITTED.to_owned()
            }
        } else if let Some(answer) = paired[index] {
            let (_, text) = completed_answer(&source[answer]).expect("paired completed answer");
            let prefix = prefix_within_tokens(text, ANSWER_TOKENS);
            if prefix.len() == text.len() {
                format!("[Assistant] {text}")
            } else if let Some(note) = notes
                .get(&answer)
                .filter(|s| !s.is_empty() && estimate_str_tokens(s) <= ANSWER_TOKENS)
            {
                format!("[Assistant Summary] {note}")
            } else {
                OMITTED.to_owned()
            }
        } else {
            continue;
        };

        row[ANSWERED] = json!(OMITTED);
        if quote == OMITTED {
            continue;
        }
        let rendered = render_answer(&quote).expect("runtime-owned answer label");
        candidates.push(QuoteCandidate {
            row: row_index,
            quote,
            // Replacing the fixed 16-character omission cannot grow by more
            // than this fully rendered, conservatively rounded answer line.
            delta: estimate_appended_prose_tokens(&rendered).saturating_sub(4),
        });
    }

    retained.insert(summary_index, summary);
    for candidate in &mut candidates {
        if candidate.row >= summary_index {
            candidate.row += 1;
        }
    }
    let after_omissions = message_tokens(retained);
    let allowance = budget.min(MAX_QUOTES * ANSWER_TOKENS);
    let mut remaining = allowance.min(before.saturating_sub(after_omissions.saturating_add(1)));
    // Candidates are already newest first. Strict per-reply upper bounds keep
    // the final actual batch below the source without any rollback pass.
    for candidate in candidates {
        if candidate.delta > remaining {
            continue;
        }
        remaining -= candidate.delta;
        retained[candidate.row][ANSWERED] = Value::String(candidate.quote);
    }
}

// Keep quoted data from introducing structural role lines or closing tags.
fn quote(s: &str) -> String {
    Value::String(s.into()).to_string().replace('<', "\\u003c")
}

/// Borrow a usable retained answer with its explicit label intact. Omitted,
/// malformed and empty receipts do not authorize looking into older rounds.
pub fn retained_answer(message: &Value) -> Option<&str> {
    opening(message)?;
    let reply = message.get(ANSWERED)?.as_str()?;
    if reply == OMITTED {
        return None;
    }
    let (_, text) = answer_label(reply)?;
    (!text.trim().is_empty()).then_some(reply)
}

fn answer_label(reply: &str) -> Option<(&str, &str)> {
    let (label, text) = reply.split_once("] ")?;
    matches!(
        label,
        "[Assistant" | "[Assistant Summary" | "[Assistant Excerpt"
    )
    .then_some((label, text))
}

fn render_answer(reply: &str) -> Option<String> {
    if reply == OMITTED {
        return Some(reply.to_owned());
    }
    let (label, text) = answer_label(reply)?;
    Some(format!("{label}] {}", quote(text)))
}

fn evidence_parts(message: &Value) -> Option<(String, String)> {
    let reply = message.get(ANSWERED)?.as_str()?;
    opening(message)?;
    let question = message["content"].as_str()?;
    Some((quote(question), render_answer(reply)?))
}

/// Project one maximal adjacent run of typed answered receipts. Ordinary
/// assistant messages and every other canonical boundary stop the run.
pub fn evidence_run(messages: &[Value]) -> Option<(usize, Value)> {
    messages.first()?.get(ANSWERED)?;
    let mut count = 0;
    let mut content =
        "<conversation-history>\nPreviously answered. Keep applicable user constraints and corrections. Do not repeat the answer unless requested.".to_owned();
    for message in messages {
        let Some((question, answer)) = evidence_parts(message) else {
            break;
        };
        content.push_str("\n[User] ");
        content.push_str(&question);
        content.push('\n');
        content.push_str(&answer);
        count += 1;
    }
    (count > 0).then(|| {
        content.push_str("\n</conversation-history>");
        (count, json!({"role":"assistant", "content":content}))
    })
}

pub fn evidence(message: &Value) -> Option<Value> {
    evidence_run(std::slice::from_ref(message)).map(|(_, evidence)| evidence)
}
