//! Bounded, local JSON Schema subset for recorded answers. No reference resolution.
use super::{ServerContext, wire::Reject};
use regex::Regex;
use serde_json::{Number, Value, json};
use std::sync::LazyLock;

// Compare decimal values without rounding the original token through f64.
// Ignore the sign here because we only compare a token with its own encoding.
fn decimal(token: &str) -> Option<(String, i64)> {
    let (mantissa, exponent) = match token.split_once(['e', 'E']) {
        Some((m, e)) => (m, e.parse::<i64>().ok()?),
        None => (token, 0),
    };
    let mantissa = mantissa.trim_start_matches('-');
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let digits = format!("{whole}{fraction}");
    let significant = digits.trim_end_matches('0');
    if significant.is_empty() {
        return Some((String::new(), 0));
    }
    let scale = exponent.checked_add(whole.len() as i64 - significant.len() as i64)?;
    Some((significant.trim_start_matches('0').into(), scale))
}

// Canonicalize integral floats for enum equality, even inside objects and arrays.
// A native i64/u64 must never pass through f64.
fn canonical_number(number: &Number) -> Option<Number> {
    if number.is_f64() {
        let n = number.as_f64()?;
        if n.fract() == 0.0 {
            return Number::from_i128(n as i128);
        }
    }
    Some(number.clone())
}

fn normalize(value: &mut Value, floats: &mut bool) -> Option<()> {
    match value {
        Value::Array(values) => values.iter_mut().try_for_each(|v| normalize(v, floats)),
        Value::Object(fields) => fields.values_mut().try_for_each(|v| normalize(v, floats)),
        Value::Number(number) if number.is_f64() => {
            *floats = true;
            *number = canonical_number(number)?;
            Some(())
        }
        _ => Some(()),
    }
}

// The strict parser already checked syntax and duplicate keys. Only inspect
// the original tokens if a decimal, exponent or overflowing integer was seen.
fn exact_numbers(raw: &str, value: &mut Value) -> bool {
    let mut floats = false;
    if normalize(value, &mut floats).is_none() {
        return false;
    }
    if !floats {
        return true;
    }
    // Skip entire JSON strings, including escaped quotes and numeric-looking text.
    static TOKENS: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r#""(?:[^"\\]|\\.)*"|-?[0-9][0-9.eE+-]*"#).unwrap());
    TOKENS.find_iter(raw).all(|token| {
        let token = token.as_str();
        if token.starts_with('"') {
            return true;
        }
        let Ok(number) = token.parse::<Number>() else {
            return false;
        };
        if !number.is_f64() {
            return true;
        }
        let Some(number) = canonical_number(&number) else {
            return false;
        };
        decimal(token).is_some_and(|n| Some(n) == decimal(&number.to_string()))
    })
}

pub(super) fn validate(raw: &str, schema: &mut Value) -> Result<(), Reject> {
    if !exact_numbers(raw, schema) || schema.to_string().len() > 16384 || !valid_node(schema, 0) {
        return Err(Reject(-32602, "unsupported_output_schema", None));
    }
    Ok(())
}

fn valid_node(schema: &Value, depth: u8) -> bool {
    let Some(fields) = schema.as_object() else {
        return false;
    };
    let Some(kind) = schema["type"].as_str() else {
        return false;
    };
    if depth > 12
        || !matches!(
            kind,
            "object" | "array" | "string" | "integer" | "number" | "boolean" | "null"
        )
    {
        return false;
    }
    fields.iter().all(|(key, v)| match key.as_str() {
        "type" => true,
        "description" | "title" => v.is_string(),
        "enum" => v.as_array().is_some_and(|a| {
            !a.is_empty() && a.len() <= 64 && a.iter().enumerate().all(|(i, x)| !a[..i].contains(x))
        }),
        "properties" if kind == "object" => v
            .as_object()
            .is_some_and(|props| props.values().all(|p| valid_node(p, depth + 1))),
        "required" if kind == "object" => v.as_array().is_some_and(|keys| {
            keys.iter()
                .enumerate()
                .all(|(i, k)| k.is_string() && !keys[..i].contains(k))
        }),
        "additionalProperties" if kind == "object" => v.is_boolean(),
        "items" if kind == "array" => valid_node(v, depth + 1),
        "minItems" | "maxItems" if kind == "array" => v.is_u64(),
        "minLength" | "maxLength" if kind == "string" => v.is_u64(),
        _ => false,
    })
}

fn conforms(schema: &Value, value: &Value) -> bool {
    if schema["enum"]
        .as_array()
        .is_some_and(|allowed| !allowed.contains(value))
    {
        return false;
    }
    let size = |n: usize, min: &str, max: &str| {
        (n as u64) >= schema[min].as_u64().unwrap_or(0)
            && (n as u64) <= schema[max].as_u64().unwrap_or(u64::MAX)
    };
    match schema["type"].as_str() {
        Some("object") => value.as_object().is_some_and(|obj| {
            schema["required"]
                .as_array()
                .into_iter()
                .flatten()
                .all(|k| k.as_str().is_some_and(|k| obj.contains_key(k)))
                && obj.iter().all(|(key, v)| {
                    schema["properties"].get(key).map_or_else(
                        || schema["additionalProperties"] != false,
                        |sub| conforms(sub, v),
                    )
                })
        }),
        Some("array") => value.as_array().is_some_and(|a| {
            size(a.len(), "minItems", "maxItems")
                && schema
                    .get("items")
                    .is_none_or(|item| a.iter().all(|v| conforms(item, v)))
        }),
        Some("string") => value
            .as_str()
            .is_some_and(|v| size(v.chars().count(), "minLength", "maxLength")),
        Some("integer") => value.is_i64() || value.is_u64(),
        Some("number") => value.is_number(),
        Some("boolean") => value.is_boolean(),
        Some("null") => value.is_null(),
        _ => false,
    }
}

pub(super) fn project(schema: Option<&Value>, text: String, params: &mut Value) -> Value {
    if let Some(schema) = schema {
        if let Ok(mut value) = astra_turn_types::parse_unique_json(text.as_bytes())
            && exact_numbers(&text, &mut value)
            && conforms(schema, &value)
        {
            return json!([{"type":"json","value":value}]);
        }
        params["outputError"] = json!({"code":"output_schema_mismatch"});
    }
    json!([{"type":"text","text":text}])
}

pub(super) fn artifact_path(thread: &str, handle: &str) -> Result<String, Reject> {
    astra_runtime::server::explain_snapshot_id(handle)
        .filter(|id| id.len() == 64 && id.bytes().all(|b| b.is_ascii_hexdigit()))
        .and_then(|id| astra_thin_client::paths::session_artifact(thread, id))
        .ok_or(Reject(-32000, "artifact_unavailable", None))
}

pub(super) async fn artifact(
    ctx: &ServerContext,
    token: &str,
    user: &str,
    thread: &str,
    handle: &str,
    path: &str,
) -> Result<String, Reject> {
    use astra_runtime::server::verified_explain_snapshot;
    let unavailable = || Reject(-32000, "artifact_unavailable", None);
    let record = ctx
        .api
        .get_bearer_path_query_json::<astra_services::StoredSessionArtifact>(token, path, &[])
        .await
        .map_err(|_| unavailable())?;
    let bytes = verified_explain_snapshot(&record, handle, user, thread).ok_or_else(unavailable)?;
    if bytes.len() > 256 * 1024 {
        return Err(Reject(-32000, "artifact_too_large", None));
    }
    String::from_utf8(bytes).map_err(|_| unavailable())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn never_publish_a_rounded_answer() {
        for (schema, answer) in [
            (json!({"type":"integer"}), "18446744073709551617"),
            (json!({"type":"integer"}), "-9223372036854775809"),
            (json!({"type":"integer"}), "9007199254740992.5"),
            (json!({"type":"number"}), "9007199254740993.0"),
            (json!({"type":"number"}), "1e-400"),
            (
                json!({"type":"object"}),
                r#"{"values":[0.10000000000000001]}"#,
            ),
        ] {
            let mut params = json!({"status":"completed"});
            assert_eq!(
                project(Some(&schema), answer.into(), &mut params),
                json!([{"type":"text","text":answer}])
            );
            assert_eq!(params["outputError"]["code"], "output_schema_mismatch");
            assert_eq!(params["status"], "completed");
        }
    }

    #[test]
    fn equivalent_numbers_match_inside_enum_values() {
        let raw_schema =
            r#"{"type":"array","enum":[[1,0.0,0.125,9007199254740993]],"title":"\"1e-400\""}"#;
        let mut schema = astra_turn_types::parse_unique_json(raw_schema.as_bytes()).unwrap();
        validate(raw_schema, &mut schema).unwrap();
        let raw = "[1.0,-0,125e-3,9007199254740993]";
        let mut params = json!({});
        assert_eq!(
            project(Some(&schema), raw.into(), &mut params),
            json!([{"type":"json","value":[1,0,0.125,9007199254740993u64]}])
        );
        assert!(params.get("outputError").is_none());
    }

    #[test]
    fn reject_lossy_or_duplicate_schema_enum_numbers() {
        for raw in [
            r#"{"type":"integer","enum":[1,1.0]}"#,
            r#"{"type":"number","enum":[9007199254740992.5]}"#,
            r#"{"type":"object","enum":[{"n":1e-400}]}"#,
        ] {
            let mut schema = astra_turn_types::parse_unique_json(raw.as_bytes()).unwrap();
            assert_eq!(
                validate(raw, &mut schema).unwrap_err().1,
                "unsupported_output_schema"
            );
        }
    }

    #[test]
    fn recorded_json_and_mismatch_preserve_run_status() {
        let mut schema = json!({"type":"object","properties":{"n":{"type":"integer"}},"required":["n"],"additionalProperties":false});
        validate(&schema.to_string(), &mut schema).unwrap();
        let mut p = json!({"status":"completed"});
        assert_eq!(
            project(Some(&schema), r#"{"n":42}"#.into(), &mut p)[0]["value"]["n"],
            42
        );
        for answer in [
            r#"{"n":1,"n":2}"#,
            r#"{"n":false}"#,
            r#"{"n":1,"extra":0}"#,
            "{}",
            "42 trailing",
        ] {
            assert_eq!(
                project(Some(&schema), answer.into(), &mut p)[0]["text"],
                answer
            );
            assert_eq!(p["outputError"]["code"], "output_schema_mismatch");
            assert_eq!(p["status"], "completed");
        }
        for mut schema in [
            json!({"type":"object","$ref":"https://example.invalid"}),
            json!({"type":"array","items":{"type":"invalid"}}),
            json!({"type":"string","pattern":"foo"}),
        ] {
            assert!(validate(&schema.to_string(), &mut schema).is_err());
        }
    }
}
