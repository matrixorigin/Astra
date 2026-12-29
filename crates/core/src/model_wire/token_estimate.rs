//! Token estimates describe provider-visible content, not encrypted storage size.
use serde_json::Value;

/// Unicode-aware token estimation for a string.
///
/// BPE tokenizers (GPT-4, Claude, etc.) encode dense non-ASCII scripts
/// (CJK, kana, Hangul, Cyrillic, Arabic, etc.) at roughly 1.5 tokens per
/// character on average. A single character often splits into 2 BPE tokens,
/// while common bigrams merge back. We use 3/2 integer arithmetic for a
/// conservative estimate without floating point. ASCII text averages ~4 bytes
/// per token.
///
/// JSON content uses ~2 bytes per token due to many single-character tokens
/// (`{`, `}`, `:`, `,`, `"`). Detected by leading `{` or `[`.
///
/// Emoji typically consume 2-3 tokens each, so they use a separate 2.5-token
/// estimate. All non-ASCII text not classified as emoji uses the dense-script
/// estimate; this avoids brittle Unicode block allowlists.
pub fn estimate_str_tokens(s: &str) -> usize {
    let mut cost = TextCost::default();
    for ch in s.chars() {
        cost.add(ch);
    }
    cost.tokens(ascii_divisor(s))
}

/// Upper bound for prose appended to an existing ASCII-oriented message.
/// Unlike `estimate_str_tokens`, ASCII is rounded up rather than down.
pub fn estimate_appended_prose_tokens(s: &str) -> usize {
    let mut cost = TextCost::default();
    for ch in s.chars() {
        cost.add(ch);
    }
    cost.tokens(4) + usize::from(cost.ascii % 4 != 0)
}

/// Longest UTF-8 prefix that fits the same estimate as `estimate_str_tokens`.
pub fn prefix_within_tokens(s: &str, budget: usize) -> &str {
    let mut cost = TextCost::default();
    let mut divisor = 4;
    let mut leading = true;
    for (offset, ch) in s.char_indices() {
        if leading && !ch.is_ascii_whitespace() {
            divisor = ascii_divisor(&s[offset..]);
            leading = false;
        }
        cost.add(ch);
        if cost.tokens(divisor) > budget {
            return &s[..offset];
        }
    }
    s
}

#[derive(Default)]
struct TextCost {
    ascii: usize,
    dense: usize,
    emoji: usize,
}

impl TextCost {
    fn add(&mut self, ch: char) {
        if ch.is_ascii() {
            self.ascii += 1;
        } else if is_emoji_like(ch) {
            self.emoji += 1;
        } else {
            self.dense += 1;
        }
    }

    fn tokens(&self, divisor: usize) -> usize {
        (self.dense * 3).div_ceil(2) + (self.emoji * 5).div_ceil(2) + self.ascii / divisor
    }
}

fn ascii_divisor(text: &str) -> usize {
    match text.bytes().find(|b| !b.is_ascii_whitespace()) {
        Some(b'{' | b'[') => 2,
        _ => 4,
    }
}

fn is_emoji_like(ch: char) -> bool {
    matches!(
        ch as u32,
        0x1F000..=0x1FAFF // pictographs, flags, symbols, supplemental emoji
            | 0x2600..=0x27BF // miscellaneous symbols and dingbats
            | 0xFE00..=0xFE0F // variation selectors used in emoji presentation
    )
}

pub fn estimate_json_tokens(value: &serde_json::Value) -> usize {
    match value {
        serde_json::Value::Null | serde_json::Value::Bool(_) => 1,
        serde_json::Value::Number(number) => estimate_str_tokens(&number.to_string()).max(1),
        serde_json::Value::String(text) => estimate_str_tokens(text).saturating_add(1),
        serde_json::Value::Array(items) => items
            .iter()
            .map(estimate_json_tokens)
            .fold(1_usize, usize::saturating_add),
        serde_json::Value::Object(map) => map
            .iter()
            .map(|(key, value)| {
                estimate_str_tokens(key)
                    .saturating_add(1)
                    .saturating_add(estimate_json_tokens(value))
            })
            .fold(1_usize, usize::saturating_add),
    }
}

/// Opaque continuation bytes have no known token conversion. Only provider
/// usage can account for their contribution to the input window.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MessageTokenEstimate {
    pub text_tokens: usize,
    pub opaque_bytes: usize,
    pub transport_metadata_bytes: usize,
}

/// Recognize the canonical data URL shape admitted for user images.
pub fn inline_image_url(part: &Value) -> Option<&str> {
    if part["type"] != "image_url"
        || part.as_object()?.len() != 2
        || part["image_url"].as_object()?.len() != 1
    {
        return None;
    }
    let url = part["image_url"]["url"].as_str()?;
    let (header, data) = url.split_once(',')?;
    (matches!(
        header,
        "data:image/png;base64"
            | "data:image/jpeg;base64"
            | "data:image/webp;base64"
            | "data:image/gif;base64"
    ) && !data.is_empty())
    .then_some(url)
}

pub fn measure_message(message: &Value) -> MessageTokenEstimate {
    let Some(object) = message.as_object() else {
        return MessageTokenEstimate {
            text_tokens: estimate_json_tokens(message),
            ..Default::default()
        };
    };
    let canonical = matches!(
        object.get("role").and_then(Value::as_str),
        Some("system" | "user" | "assistant" | "tool")
    );
    let reasoning = object.get("type").and_then(Value::as_str) == Some("reasoning");
    let mut result = MessageTokenEstimate {
        text_tokens: 1,
        ..Default::default()
    };
    for (key, value) in object {
        if canonical
            && matches!(
                key.as_str(),
                super::RUN_USER_INPUT_PROVENANCE_FIELD | super::COMPLETED_ANSWER_FOR
            )
        {
            continue;
        }
        if canonical && key == super::responses::CONTINUATION_KEY {
            result.transport_metadata_bytes = json_string_bytes(value);
            if let Some(items) = value.get("items").and_then(Value::as_array) {
                for item in items.iter().filter(|item| item["type"] == "reasoning") {
                    let opaque = item
                        .get(super::responses::SEALED_ITEM)
                        .and_then(|sealed| sealed.get("ciphertext"))
                        .or_else(|| item.get("encrypted_content"))
                        .and_then(Value::as_str);
                    if let Some(opaque) = opaque {
                        result.add_opaque(opaque);
                    }
                }
            }
        } else if key == "content"
            && object.get("role").and_then(Value::as_str) == Some("user")
            && value.is_array()
        {
            // Image token usage depends on the provider and resolution. Count the
            // message envelope and text here; encoded transport bytes are not text.
            let tokens = value
                .as_array()
                .expect("array checked")
                .iter()
                .map(|part| {
                    if inline_image_url(part).is_some() {
                        1
                    } else {
                        estimate_json_tokens(part)
                    }
                })
                .fold(1usize, usize::saturating_add);
            result.text_tokens = result
                .text_tokens
                .saturating_add(estimate_str_tokens(key) + 1)
                .saturating_add(tokens);
        } else if reasoning && key == "encrypted_content" && value.is_string() {
            result.add_opaque(value.as_str().expect("string checked"));
        } else {
            result.text_tokens = result
                .text_tokens
                .saturating_add(estimate_str_tokens(key))
                .saturating_add(1)
                .saturating_add(estimate_json_tokens(value));
        }
    }
    result
}

impl MessageTokenEstimate {
    fn add_opaque(&mut self, encoded: &str) {
        self.opaque_bytes = self.opaque_bytes.saturating_add(encoded.len());
    }
}

/// Storage metadata is not provider text. Byte accounting does not walk the
/// ciphertext as Unicode or serialize a second full request.
pub fn continuation_metadata_bytes(message: &Value) -> usize {
    message
        .get(super::responses::CONTINUATION_KEY)
        .map_or(0, json_string_bytes)
}

/// Lower bound on serialized size. Counts unescaped keys and strings only,
/// without scanning large strings, allocating or changing replay metadata.
pub fn json_string_bytes(value: &Value) -> usize {
    match value {
        Value::String(value) => value.len(),
        Value::Array(values) => values
            .iter()
            .map(json_string_bytes)
            .fold(0, usize::saturating_add),
        Value::Object(values) => values
            .iter()
            .map(|(key, value)| key.len().saturating_add(json_string_bytes(value)))
            .fold(0, usize::saturating_add),
        _ => 0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn bounded_prefix_matches_full_estimator_at_every_boundary() {
        for text in [
            "plain text followed by 猫🚲",
            "       [1, 2]",
            "  {猫}",
            "éé🎉x",
            "",
        ] {
            for budget in 0..=estimate_str_tokens(text) {
                let prefix = prefix_within_tokens(text, budget);
                assert!(estimate_str_tokens(prefix) <= budget);
                if let Some(next) = text[prefix.len()..].chars().next() {
                    assert!(estimate_str_tokens(&text[..prefix.len() + next.len_utf8()]) > budget);
                }
            }
        }
    }

    #[test]
    fn user_image_encoding_is_not_prompt_text() {
        let message = |data: &str| json!({"role":"user","content":[{"type":"text","text":"inspect"},{"type":"image_url","image_url":{"url":format!("data:image/png;base64,{data}")}}]});
        let small = message("AAAA");
        let large = message(&"AAAA".repeat(80));
        assert_eq!(
            measure_message(&small).text_tokens,
            measure_message(&large).text_tokens
        );
        assert!(
            measure_message(&json!({"role":"user","content":large.to_string()})).text_tokens
                > measure_message(&large).text_tokens
        );
    }

    #[test]
    fn sealed_storage_is_uncertainty_not_plaintext_occupancy() {
        let plain = json!({"role":"assistant","content":"answer"});
        let mut sealed = plain.clone();
        sealed[super::super::responses::CONTINUATION_KEY] = json!({"items":[{"type":"reasoning","_astra_sealed_item":{"ciphertext":"a".repeat(100_000)}}]});
        let measured = measure_message(&sealed);
        assert_eq!(measured.text_tokens, measure_message(&plain).text_tokens);
        assert_eq!(measured.opaque_bytes, 100_000);
        assert!(measured.transport_metadata_bytes > measured.opaque_bytes);
    }

    #[test]
    fn opened_reasoning_keeps_text_and_reports_opaque_separately() {
        let measured = measure_message(
            &json!({"type":"reasoning","content":[{"type":"reasoning_text","text":"reasoning text"}],"encrypted_content":"opaque"}),
        );
        assert!(measured.text_tokens > 0);
        assert_eq!(measured.opaque_bytes, 6);
        let mut schema =
            json!({"type":"object","properties":{"_astra_responses":{"type":"string"}}});
        assert_eq!(
            measure_message(&schema).text_tokens,
            estimate_json_tokens(&schema)
        );
        schema["description"] = json!("more context");
        assert!(measure_message(&schema).text_tokens > 0);
    }
}
