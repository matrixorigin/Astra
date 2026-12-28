//! Receipts on settled answers and their compact, historical representation.
//! Only the runtime pairs turns. A model can shorten an answer, never mark a
//! request complete or supply the user's text.
use astra_core::model_wire::token_estimate::{estimate_str_tokens, prefix_within_tokens};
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

/// Reuse the existing summary inference. Indices refer to the input to the
/// rewrite, before private provider fields or empty responses are stripped.
pub fn long_replies(history: &[Value]) -> impl Iterator<Item = usize> + '_ {
    history
        .iter()
        .enumerate()
        .rev()
        .filter_map(|(index, message)| {
            let (_, text) = completed_answer(message)?;
            (prefix_within_tokens(text, ANSWER_TOKENS).len() < text.len()).then_some(index)
        })
        .take(MAX_QUOTES)
}

fn answer_line(line: &str) -> Option<(usize, &str)> {
    let (id, text) = line.strip_prefix("[Reply ")?.split_once("] ")?;
    Some((id.parse().ok()?, text.trim()))
}

/// Consume only runtime-requested reply notes. A missing or ambiguous note is
/// not a summary: quote a clearly identified excerpt of the actual response.
fn split_notes(summary: &mut Value, source: &[Value]) -> std::collections::HashMap<usize, String> {
    let mut notes = std::collections::HashMap::new();
    let Some(text) = summary["content"]
        .as_str()
        .filter(|s| s.contains("[Reply "))
    else {
        return notes;
    };
    let requested = long_replies(source).collect::<Vec<_>>();
    let mut body = String::new();
    for line in text.split_inclusive('\n') {
        if let Some((id, note)) = answer_line(line.trim().trim_start_matches("- "))
            && requested.contains(&id)
        {
            notes
                .entry(id)
                .and_modify(|v: &mut String| v.clear())
                .or_insert_with(|| note.to_owned());
        } else {
            body.push_str(line);
        }
    }
    summary["content"] = Value::String(body);
    notes
}

/// The original user message stays canonical, including its identity and
/// semantics. Only attach a receipt when its own terminal answer leaves and
/// no intervening retained control, guidance or tool round needs that anchor.
pub fn attach_answers(
    source: &[Value],
    keep: &[bool],
    summary: &mut Value,
    retained: &mut [Value],
    budget: usize,
) {
    let notes = split_notes(summary, source);
    let mut answer = None;
    let mut remaining = budget.min(MAX_QUOTES * ANSWER_TOKENS);
    let mut rows = retained.iter_mut().rev();
    for (i, message) in source.iter().enumerate().rev() {
        if !keep[i] {
            if let Some((run, text)) = completed_answer(message) {
                answer = Some((run, text, i));
            }
            continue;
        }
        let row = rows.next().expect("one retained row per keep bit");
        let pending = answer.take();
        let Some(run) = opening(message) else {
            continue;
        };
        let quote = if let Some(existing) = message.get(ANSWERED).and_then(Value::as_str) {
            existing.to_owned()
        } else if let Some((_, text, index)) = pending.filter(|(owner, _, _)| *owner == run) {
            let prefix = prefix_within_tokens(text, ANSWER_TOKENS);
            if prefix.len() == text.len() {
                format!("[Assistant] {text}")
            } else if let Some(note) = notes
                .get(&index)
                .filter(|s| !s.is_empty() && estimate_str_tokens(s) <= ANSWER_TOKENS)
            {
                format!("[Assistant Summary] {note}")
            } else {
                format!("[Assistant Excerpt] {prefix}…")
            }
        } else {
            continue;
        };
        let cost = estimate_str_tokens(&quote);
        row[ANSWERED] = if cost <= remaining {
            remaining -= cost;
            Value::String(quote)
        } else {
            json!(OMITTED)
        };
    }
}

pub fn evidence(message: &Value) -> Option<Value> {
    let reply = message.get(ANSWERED)?.as_str()?;
    opening(message)?;
    let question = message["content"].as_str()?;
    // Keep quoted data from introducing structural role lines or closing tags.
    let quote = |s: &str| Value::String(s.into()).to_string().replace('<', "\\u003c");
    let answer = if reply == OMITTED {
        reply.to_owned()
    } else {
        let (label, text) = reply.split_once("] ")?;
        if !matches!(
            label,
            "[Assistant" | "[Assistant Summary" | "[Assistant Excerpt"
        ) {
            return None;
        }
        format!("{label}] {}", quote(text))
    };
    Some(json!({"role":"assistant", "content":format!(
        "<conversation-history>\nPreviously answered. Keep applicable user constraints and corrections. Do not repeat the answer unless requested.\n[User] {}\n{answer}\n</conversation-history>", quote(question)
    )}))
}
