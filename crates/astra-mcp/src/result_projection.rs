//! Bounded, credential-safe projections of provider-authored JSON.

use serde_json::{Map, Value};

const OMITTED: &str = "[omitted: MCP result size limit]";
const ARRAY_OMITTED: &str = "[omitted]";
const SMALL_ENTRY_BYTES: usize = 256;

fn small_sibling_budget(budget: usize, count: usize) -> usize {
    (budget / count.max(1)).max((budget / 4).min(SMALL_ENTRY_BYTES))
}

pub(crate) fn truncate_text(text: String, budget: usize) -> String {
    if text.len() <= budget {
        return text;
    }
    const NOTICE_LEN: usize = "\n[truncated]".len();
    if budget < NOTICE_LEN {
        return String::new();
    }
    astra_text_utils::credential_redaction::truncate_redacted_output(text, budget - NOTICE_LEN)
}

fn project_oversized_string(
    text: &str,
    key: Option<&str>,
    budget: usize,
) -> Option<(Value, usize, bool)> {
    if let Some(replacement) = key.and_then(|key| {
        astra_text_utils::credential_redaction::credential_json_field_redaction(key, text)
    }) {
        let safe = Value::String(replacement.to_string());
        let size = serde_json::to_vec(&safe).ok()?.len();
        return (size <= budget).then_some((safe, size, true));
    }
    const NOTICE: &str = " [truncated]";
    let prefix_len = budget.saturating_sub(NOTICE.len() + 2);
    let end = text.floor_char_boundary(prefix_len.min(text.len()));
    let prefix = &text[..end];
    let mut prefix = prefix.to_string();
    astra_text_utils::credential_redaction::redact_unparsed_credential_json(
        &mut prefix,
        end < text.len(),
    );
    if !prefix.is_empty() {
        let safe =
            astra_text_utils::credential_redaction::redact_credentials_for_display_streaming(
                &prefix,
                usize::MAX,
            )
            .ok()?
            .0;
        let content_budget = budget.saturating_sub(NOTICE.len() + 2);
        let mut limit = content_budget;
        loop {
            let mut preview = astra_text_utils::credential_redaction::truncate_redacted_output(
                safe.clone(),
                limit,
            );
            if safe.len() > limit {
                preview.truncate(preview.len().saturating_sub("\n[truncated]".len()));
            }
            preview.push_str(NOTICE);
            let safe = Value::String(preview);
            let size = serde_json::to_vec(&safe).ok()?.len();
            if size <= budget {
                return Some((safe, size, true));
            }
            if limit == 0 {
                break;
            }
            // JSON escaping can expand a text preview. Scale down its original
            // byte limit while keeping redaction markers intact.
            let encoded_bytes = size.saturating_sub(NOTICE.len() + 2).max(1);
            limit = (limit.saturating_mul(content_budget) / encoded_bytes).min(limit - 1);
        }
    }
    let size = OMITTED.len() + 2;
    (size <= budget).then(|| (Value::String(OMITTED.to_string()), size, true))
}

/// Bound an untrusted provider message before copying or parsing a huge string.
pub(crate) fn project_text(text: &str, budget: usize) -> String {
    if text.len() > budget {
        // Decode manageable JSON before projecting it, so escaped keys and
        // nested values use the same classifier as structured MCP content.
        if text.len() <= astra_turn_types::TOOL_INVOCATION_RESULT_MAX_BYTES
            && budget > "\n[truncated]".len() + 4
            && text.trim_start().starts_with(['{', '[', '"'])
            && let Ok(value) = serde_json::from_str::<Value>(text)
        {
            let (safe, truncated) = project_json(&value, budget - "\n[truncated]".len());
            let mut rendered = safe.to_string();
            if truncated {
                rendered.push_str("\n[truncated]");
            }
            return rendered;
        }
        return project_oversized_string(text, None, budget)
            .and_then(|(value, _, _)| value.as_str().map(ToString::to_string))
            .unwrap_or_else(|| OMITTED.to_string());
    }
    let mut value = Value::String(text.to_string());
    astra_text_utils::credential_redaction::redact_credentials_in_json_with_embedded_json(
        &mut value,
    );
    truncate_text(value.as_str().unwrap_or_default().to_string(), budget)
}

/// Project a provider value within a serialized byte budget. Large leaves are
/// clipped or omitted individually so one long field does not hide its siblings.
/// The caller must surface the returned truncation flag alongside the value.
pub fn project_json(value: &Value, budget: usize) -> (Value, bool) {
    fn project(value: &Value, key: Option<&str>, budget: usize) -> Option<(Value, usize, bool)> {
        use astra_text_utils::credential_redaction::{
            redact_credentials_in_json_field, redact_credentials_in_json_with_embedded_json,
        };

        if astra_turn_types::json_serialized_fits(value, budget as u64).unwrap_or(false) {
            let mut safe = value.clone();
            redact_credentials_in_json_with_embedded_json(&mut safe);
            if let Some(key) = key {
                redact_credentials_in_json_field(&mut safe, key);
            }
            let size = serde_json::to_vec(&safe).ok()?.len();
            if size <= budget {
                return Some((safe, size, false));
            }
        }

        match value {
            Value::Object(fields) if budget >= 2 => {
                let mut projected = Map::new();
                let mut size = 2;
                let mut truncated = false;
                let mut suffix = 2;
                // Preserve small independent fields before spending the rest
                // of the budget on large siblings, irrespective of key order.
                let share = small_sibling_budget(budget, fields.len());
                let (small, large): (Vec<_>, Vec<_>) = fields.iter().partition(|(key, value)| {
                    // Include the key in the budget; a tiny value can
                    // otherwise hide a very large field.
                    astra_turn_types::json_serialized_fits(&(*key, *value), share as u64)
                        .unwrap_or(false)
                });
                let small_len = small.len();
                let mut large_remaining = large.len();
                let inherited = key.filter(|key| {
                    astra_text_utils::credential_redaction::json_field_contains_unconditional_credentials(key)
                });
                for (index, (field_key, value)) in small.into_iter().chain(large).enumerate() {
                    let divisor = if index >= small_len {
                        let divisor = large_remaining;
                        large_remaining -= 1;
                        divisor
                    } else {
                        1
                    };
                    if budget.saturating_sub(size) < 5 {
                        truncated = true;
                        break;
                    }
                    if field_key.len() > budget.saturating_sub(size) {
                        truncated = true;
                        continue;
                    }
                    let safe_key =
                        astra_text_utils::credential_redaction::redact_credentials_for_display(
                            field_key,
                        )
                        .0;
                    let mut unique_key = safe_key.clone();
                    while projected.contains_key(&unique_key) {
                        unique_key = format!("{safe_key} [{suffix}]");
                        suffix += 1;
                    }
                    let key_size = serde_json::to_vec(&unique_key).ok()?.len();
                    let overhead = key_size + 1 + usize::from(!projected.is_empty());
                    let Some(remaining) = budget.checked_sub(size + overhead) else {
                        truncated = true;
                        continue;
                    };
                    let child_budget = remaining / divisor;
                    if let Some((value, value_size, clipped)) =
                        project(value, inherited.or(Some(field_key)), child_budget)
                    {
                        projected.insert(unique_key, value);
                        size += overhead + value_size;
                        truncated |= clipped;
                    } else {
                        truncated = true;
                    }
                }
                Some((Value::Object(projected), size, truncated))
            }
            Value::Array(values) if budget >= 2 => {
                fn insert_array_entry(
                    projected: &mut Vec<Option<Value>>,
                    size: &mut usize,
                    index: usize,
                    value: &Value,
                    key: Option<&str>,
                    budget: usize,
                    divisor: usize,
                ) -> Option<bool> {
                    let placeholder_size = ARRAY_OMITTED.len() + 2;
                    let replacing = index < projected.len();
                    let overhead = if replacing {
                        if projected[index].is_some() {
                            return None;
                        }
                        0
                    } else {
                        let gaps = index - projected.len();
                        gaps.checked_mul(placeholder_size + 1)?
                            .checked_sub(usize::from(projected.is_empty() && gaps > 0))?
                            .checked_add(usize::from(index > 0))?
                    };
                    let available = budget
                        .checked_sub(*size)?
                        .checked_add(if replacing { placeholder_size } else { 0 })?
                        .checked_sub(overhead)?;
                    let entry_budget = (available / divisor).max(OMITTED.len() + 2).min(available);
                    let (value, value_size, truncated) = project(value, key, entry_budget)?;
                    if replacing {
                        *size = *size - placeholder_size + value_size;
                        projected[index] = Some(value);
                    } else {
                        projected.resize(index, None);
                        projected.push(Some(value));
                        *size += overhead + value_size;
                    }
                    Some(truncated)
                }

                let mut projected = Vec::new();
                let mut size = 2;
                let mut truncated = false;
                // A long array must not turn a compact correction or artifact
                // into a "large" entry merely by dividing its budget by N.
                let share = small_sibling_budget(budget, values.len());
                let is_small = |value: &Value| {
                    astra_turn_types::json_serialized_fits(value, share as u64).unwrap_or(false)
                };
                let mut large_remaining = 0;
                // Reserve small independent entries before projecting large
                // ones, including placeholders for their original positions.
                for (index, value) in values.iter().enumerate() {
                    if !is_small(value) {
                        large_remaining += 1;
                        continue;
                    }
                    truncated |=
                        insert_array_entry(&mut projected, &mut size, index, value, key, budget, 1)
                            .unwrap_or(true);
                }
                for (index, value) in values.iter().enumerate() {
                    if is_small(value) {
                        continue;
                    }
                    truncated |= insert_array_entry(
                        &mut projected,
                        &mut size,
                        index,
                        value,
                        key,
                        budget,
                        large_remaining,
                    )
                    .unwrap_or(true);
                    large_remaining -= 1;
                }
                truncated |= projected.iter().any(Option::is_none);
                Some((
                    Value::Array(
                        projected
                            .into_iter()
                            .map(|value| {
                                value.unwrap_or_else(|| Value::String(ARRAY_OMITTED.to_string()))
                            })
                            .collect(),
                    ),
                    size,
                    truncated,
                ))
            }
            Value::String(text) => project_oversized_string(text, key, budget),
            _ => None,
        }
    }

    project(value, None, budget)
        .map(|(value, _, truncated)| (value, truncated))
        .unwrap_or((Value::Null, true))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn projection_retains_small_siblings_and_redacts_nested_secrets() {
        let embedded = json!({"body": json!({"api_key": "short-secret"}).to_string()});
        let data = json!({
            "allowed": ["list_issues"],
            "details": "x".repeat(200_000),
            "embedded": embedded.to_string(),
            "field": "operation",
            "https://user:secret-in-key@example.test/path": "safe detail",
        });
        let (safe, truncated) = project_json(&data, 10_000);
        let encoded = safe.to_string();
        assert!(truncated);
        assert!(encoded.len() <= 10_000);
        assert_eq!(safe["field"], "operation");
        assert_eq!(safe["allowed"][0], "list_issues");
        assert!(!encoded.contains("short-secret"));
        assert!(!encoded.contains("secret-in-key"));
        assert!(safe["details"].as_str().unwrap().starts_with("xxxxx"));
        assert!(encoded.contains("truncated"));
    }

    #[test]
    fn projection_respects_the_byte_budget_after_redaction() {
        let data = json!({"password":"x", "nested":["😀😀😀", {"token":"short"}]});
        for budget in 4..100 {
            let (safe, _) = project_json(&data, budget);
            assert!(safe.to_string().len() <= budget, "budget={budget}: {safe}");
            assert!(!safe.to_string().contains("\"password\":\"x\""));
        }
    }

    #[test]
    fn credential_classification_uses_the_full_field_before_clipping() {
        for key in ["token", "sessionToken", "accessKey"] {
            let data = Value::Object(Map::from_iter([(
                key.to_string(),
                Value::String("z".repeat(100)),
            )]));
            for budget in 4..80 {
                let (safe, _) = project_json(&data, budget);
                assert!(!safe.to_string().contains('z'), "key={key} budget={budget}");
                assert!(safe.to_string().len() <= budget);
            }
        }

        let data = json!({
            "api_key": ["z".repeat(200)],
            "credentials": {"token": "z".repeat(200)},
            "field": "operation",
        });
        for budget in [32, 64, 100, 200, 1_000] {
            let (safe, _) = project_json(&data, budget);
            assert!(!safe.to_string().contains('z'), "budget={budget}");
            assert!(safe.to_string().len() <= budget);
        }
    }

    #[test]
    fn oversized_secret_fields_and_encoded_json_do_not_expose_previews() {
        let secret = "private-value-".repeat(20_000);
        let nested = format!("{{\\\"api_key\\\":\\\"{secret}\\\"}}");
        let data = json!({"password":secret, "encoded":nested});
        let (safe, truncated) = project_json(&data, 10_000);
        assert!(truncated);
        assert!(!safe.to_string().contains("private-value"));

        let json_text = format!(
            "{{\"field\":\"operation\",\"accessToken\":\"short\",\"details\":\"{}\"}}",
            "x".repeat(20_000)
        );
        let (safe, truncated) = project_json(&Value::String(json_text), 10_000);
        assert!(truncated);
        let safe = safe.as_str().unwrap();
        assert!(safe.contains("operation"));
        assert!(!safe.contains("short"));
    }

    #[test]
    fn oversized_text_preserves_safe_context_and_redacts_partial_credentials() {
        for text in [
            format!(
                r#"{{"field":"operation","accessToken":"sensitive-value","data":"{}"}}"#,
                "x".repeat(20_000)
            ),
            format!(
                "ERROR: invalid operation. Allowed: list_issues. {}",
                "x".repeat(20_000)
            ),
        ] {
            let safe = project_text(&text, 10_000);
            assert!(safe.contains("operation"), "{safe}");
            assert!(!safe.contains("sensitive-value"));
            assert!(safe.len() <= 10_000);
            assert!(safe.contains("truncated"));
        }

        let text = format!(r#"{{"accessToken":"{}"#, "sensitive-value".repeat(2_000));
        let safe = project_text(&text, 10_000);
        assert!(!safe.contains("sensitive-value"));
        assert!(safe.contains("truncated"));

        // Even if truncation ends in the middle of a secret, the visible
        // prefix must be removed before the preview leaves the MCP boundary.
        for padding in 9_950..10_020 {
            let text = format!(
                r#"{}{{"accessToken":"sensitive-value","field":"operation"}}{}"#,
                "x".repeat(padding),
                "x".repeat(100)
            );
            let safe = project_text(&text, 10_000);
            assert!(!safe.contains(r#""accessToken":"s"#), "padding={padding}");
        }

        // JSON string escaping must not make the serialized preview exceed
        // its budget even when most visible bytes require escaping.
        let (safe, truncated) = project_json(
            &Value::String(format!("operation {}", "\"\n".repeat(20_000))),
            10_000,
        );
        assert!(truncated);
        assert!(safe.as_str().unwrap().contains("operation"));
        assert!(safe.to_string().len() <= 10_000);
    }

    #[test]
    fn large_arrays_do_not_hide_independent_fields_or_artifacts() {
        let input = json!({
            "a": (0..2_000).map(|i| format!("value_{i:04}_{}", "x".repeat(60))).collect::<Vec<_>>(),
            "allowed": ["list_issues"],
            "artifacts": [{"artifact_id":"artifact_file_1", "type":"file", "data":{"file_id":"file_1"}}],
            "field": "operation",
        });
        let (safe, truncated) = project_json(&input, 100_000);
        assert!(truncated);
        assert!(safe.to_string().len() <= 100_000);
        assert_eq!(safe["field"], "operation");
        assert_eq!(safe["allowed"][0], "list_issues");
        assert_eq!(safe["artifacts"][0]["artifact_id"], "artifact_file_1");
        assert!(!safe["a"].as_array().unwrap().is_empty());
    }

    #[test]
    fn oversized_array_preserves_later_evidence_in_original_order() {
        let input = json!([
            {"details": "x".repeat(200_000)},
            {"artifact_id": "artifact_file_1", "allowed": ["list_issues"]},
        ]);
        let (safe, truncated) = project_json(&input, 10_000);
        assert!(truncated);
        assert!(safe.to_string().len() <= 10_000);
        assert!(safe[0]["details"].as_str().unwrap().starts_with('x'));
        assert_eq!(safe[1]["artifact_id"], "artifact_file_1");
        assert_eq!(safe[1]["allowed"][0], "list_issues");

        let input = json!([
            10_000_000_000_000_000_000u64,
            10_000_000_000_000_000_001u64,
            {"id": "A"},
        ]);
        let (safe, truncated) = project_json(&input, 48);
        assert!(truncated);
        assert!(safe.to_string().len() <= 48);
        assert_eq!(safe[0], 10_000_000_000_000_000_000u64);
        assert_eq!(safe[1], ARRAY_OMITTED);
        assert_eq!(safe[2]["id"], "A");

        let input = json!([
            10_000_000_000_000_000_000u64,
            {"details": "x".repeat(200_000)},
            {"id": "A"}
        ]);
        let (safe, truncated) = project_json(&input, 44);
        assert!(truncated);
        assert!(safe.to_string().len() <= 44);
        assert_eq!(safe[0], ARRAY_OMITTED);
        assert_eq!(safe[2]["id"], "A");
    }

    #[test]
    fn array_projection_respects_budgets_without_shifting_entries() {
        let input = json!([
            {"details": "x".repeat(500)},
            10_000_000_000_000_000_000u64,
            {"id": "evidence"},
            {"password": 473829},
        ]);
        for budget in 4..256 {
            let (safe, truncated) = project_json(&input, budget);
            assert!(safe.to_string().len() <= budget, "budget={budget}");
            assert!(!safe.to_string().contains("473829"), "budget={budget}");
            if let Some(values) = safe.as_array() {
                assert!(values.len() <= 4);
                if values.len() > 2 && values[2] != ARRAY_OMITTED {
                    assert!(values[2].is_object(), "budget={budget}");
                    if let Some(id) = values[2].get("id") {
                        assert_eq!(id, "evidence", "budget={budget}");
                    }
                }
                if values.iter().any(|value| value == ARRAY_OMITTED) {
                    assert!(truncated, "budget={budget}");
                }
            }
        }
    }

    #[test]
    fn large_uniform_arrays_keep_a_useful_prefix_under_a_small_budget() {
        let input = json!(vec!["x"; 2_000]);
        let (safe, truncated) = project_json(&input, 1_000);
        assert!(truncated);
        assert!(safe.to_string().len() <= 1_000);
        let values = safe.as_array().unwrap();
        assert!(values.len() > 100);
        assert!(values.iter().all(|value| value == "x"));
    }

    #[test]
    fn many_large_array_entries_do_not_starve_a_small_artifact() {
        let mut input = vec![json!({"details": "x".repeat(5_000)}); 40];
        input.push(json!({
            "artifact_id": "artifact_file_1469",
            "allowed": ["list_issues"]
        }));
        let (safe, truncated) = project_json(&Value::Array(input), 2_000);
        assert!(truncated);
        assert!(safe.to_string().len() <= 2_000);
        assert_eq!(safe[40]["artifact_id"], "artifact_file_1469");
        assert_eq!(safe[40]["allowed"][0], "list_issues");
    }

    #[test]
    fn many_large_object_fields_do_not_starve_small_evidence() {
        let mut input = Map::new();
        for index in 0..40 {
            input.insert(format!("details_{index:02}"), json!("x".repeat(5_000)));
        }
        input.insert(
            "evidence".into(),
            json!({"artifact_id": "artifact_file_1469", "allowed": ["list_issues"]}),
        );
        let (safe, truncated) = project_json(&Value::Object(input), 2_000);
        assert!(truncated);
        assert!(safe.to_string().len() <= 2_000);
        assert_eq!(safe["evidence"]["artifact_id"], "artifact_file_1469");
        assert_eq!(safe["evidence"]["allowed"][0], "list_issues");

        let mut input = Map::new();
        input.insert(format!("a{}", "x".repeat(1_940)), json!(1));
        input.insert(
            "evidence".into(),
            json!({"artifact_id": "artifact_file_1469", "allowed": ["list_issues"]}),
        );
        let (safe, truncated) = project_json(&Value::Object(input), 2_000);
        assert!(truncated);
        assert!(safe.to_string().len() <= 2_000);
        assert_eq!(safe["evidence"]["artifact_id"], "artifact_file_1469");
    }

    #[test]
    fn oversized_text_never_exposes_unicode_escaped_or_numeric_credentials() {
        for secret in [
            r#"{"\u0070assword":"fake-secret-473829""#,
            r#"{"password":473829"#,
        ] {
            let text = format!("{secret},\"details\":\"{}\"}}", "x".repeat(200_000));
            let safe = project_text(&text, 10_000);
            assert!(!safe.contains("fake-secret-473829"));
            assert!(!safe.contains("473829"));
            assert!(safe.len() <= 10_000);
        }

        let text = format!(
            r#"{{"field":"operation","\u0070assword":"fake-secret","details":"{}"}}"#,
            "x".repeat(200_000)
        );
        let safe = project_text(&text, 10_000);
        assert!(safe.contains("operation"));
        assert!(safe.contains("details"));
        assert!(!safe.contains("fake-secret"));

        // Prose, malformed JSON, and JSON exceeding the decode budget cannot
        // establish the meaning of an escaped key. Keep only the safe prefix.
        for text in [
            r#"operation: {"\u0070assword":"fake-secret"}"#.to_string(),
            r#"operation: {"\u0070assword":"fake-secret"#.to_string(),
            format!(
                r#"operation: {{"\u0070assword":"fake-secret","details":"{}"}}"#,
                "x".repeat(300_000)
            ),
        ] {
            let text = format!("{text}{}", "y".repeat(20_000));
            let safe = project_text(&text, 10_000);
            assert!(safe.contains("operation"));
            assert!(safe.contains("truncated"));
            assert!(!safe.contains("fake-secret"));
        }

        let oversized = format!(
            r#"{{"field":"operation","\u0070assword":"fake-secret","details":"{}"}}"#,
            "x".repeat(300_000)
        );
        let safe = project_text(&oversized, 10_000);
        assert!(!safe.contains("fake-secret"));
        assert!(safe.contains("truncated") || safe.contains("omitted"));
        let (nested, _) = project_json(&json!({"message": oversized}), 10_000);
        assert!(!nested.to_string().contains("fake-secret"));

        for padding in 9_940..10_010 {
            let text = format!(
                r#"{}{{"\u0070assword":"fake-boundary-secret"}}{}"#,
                "x".repeat(padding),
                "x".repeat(100)
            );
            let safe = project_text(&text, 10_000);
            assert!(!safe.contains(r#""\u0070assword":"f"#));
        }

        for length in [200_000, 300_000] {
            let text = format!(
                r#"{{"field":"operation","api_key":[473829,"fake-array-secret"],"details":"{}"}}"#,
                "x".repeat(length)
            );
            let safe = project_text(&text, 10_000);
            assert!(!safe.contains("473829"));
            assert!(!safe.contains("fake-array-secret"));
            assert!(safe.contains("operation"));
            assert!(safe.len() <= 10_000);
        }

        let text = format!(
            r#"{{"page_token":42,"token":10000000000000000001,"details":"{}"}}"#,
            "x".repeat(300_000)
        );
        let safe = project_text(&text, 10_000);
        assert!(safe.contains(r#""page_token":42"#));
        assert!(!safe.contains("10000000000000000001"));

        for key in ["sessionToken", "providerSessionToken"] {
            let text = format!(
                r#"{{"field":"operation","{key}":"fakeSessionToken1234567890","details":"{}"}}"#,
                "x".repeat(300_000)
            );
            let safe = project_text(&text, 10_000);
            assert!(!safe.contains("fakeSessionToken1234567890"), "key={key}");
            assert!(safe.contains("operation"));
        }

        for key in [
            "password",
            "passwd",
            "api_key",
            "accessToken",
            "sessionToken",
            "providerSessionToken",
            "private_key",
            "credentials",
        ] {
            for (value, escaped_value, secret) in [
                (
                    r#""fakeSecretToken1234567890""#,
                    r#"\"fakeSecretToken1234567890\""#,
                    "fakeSecretToken1234567890",
                ),
                (
                    "10000000000000000001",
                    "10000000000000000001",
                    "10000000000000000001",
                ),
            ] {
                let plain = format!(
                    r#"{{"field":"operation","{key}":{value},"details":"{}"}}"#,
                    "x".repeat(300_000)
                );
                let escaped = format!(
                    r#"upstream: {{\"{key}\":{escaped_value},\"field\":\"operation\"}}{}"#,
                    "x".repeat(20_000)
                );
                for text in [plain, escaped] {
                    let safe = project_text(&text, 10_000);
                    assert!(!safe.contains(secret), "key={key}");
                    assert!(safe.len() <= 10_000);
                }
            }
        }

        for padding in 9_940..10_010 {
            let text = format!(
                r#"{}{{"sessionToken":"fakeSessionToken1234567890"}}{}"#,
                "x".repeat(padding),
                "x".repeat(100)
            );
            let safe = project_text(&text, 10_000);
            assert!(!safe.contains(r#""sessionToken":"f"#));

            let text = format!(
                r#"{}{{"sessionToken":10000000000000000001}}{}"#,
                "x".repeat(padding),
                "x".repeat(100)
            );
            let safe = project_text(&text, 10_000);
            assert!(!safe.contains(r#""sessionToken":1"#), "padding={padding}");
        }
    }

    #[test]
    fn colliding_redacted_keys_keep_as_many_values_as_the_budget_allows() {
        let mut input = Map::new();
        for i in 0..2_000 {
            input.insert(format!("https://user{i}:pass@example.test/"), json!(i));
        }
        let (safe, truncated) = project_json(&Value::Object(input), 100_000);
        assert!(truncated);
        assert!(safe.as_object().unwrap().len() > 1_000);
        assert!(safe.to_string().len() <= 100_000);
        assert!(!safe.to_string().contains(":pass@"));
    }
}
