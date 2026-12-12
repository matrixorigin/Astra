//! Shared image input for CLI, Server admission and Run replay.

pub const DEFAULT_MAX_IMAGE_BYTES: usize = 10 * 1024 * 1024;
pub const MAX_IMAGE_BYTES_ENV: &str = "ASTRA_IMAGE_MAX_BYTES";
pub const MAX_IMAGE_PARTS: usize = 4;
/// Decoded bytes across all images in one message. Leave room for the
/// encoded images and text in the durable 8 MiB message record.
pub const MAX_MESSAGE_IMAGE_BYTES: usize = 2 * 1024 * 1024;
pub const MESSAGE_IMAGE_LIMIT_NOTICE: &str =
    "Images in one message can total at most 2 MiB. Resize the image or send fewer images.";

/// Size of a padded Base64 payload. Admission separately checks its syntax.
fn decoded_payload_bytes(payload: &str) -> usize {
    (payload.len() / 4 * 3).saturating_sub(if payload.ends_with("==") {
        2
    } else {
        usize::from(payload.ends_with('='))
    })
}

pub fn image_parts(parts: &[serde_json::Value]) -> impl Iterator<Item = &serde_json::Value> {
    parts.iter().filter(|part| part["type"] == "image_url")
}

/// Build canonical user content from the submitted text and image parts.
/// Admission owns validation. Other attachment types travel separately.
pub fn user_content(text: &str, parts: &[serde_json::Value]) -> serde_json::Value {
    let mut images = image_parts(parts).peekable();
    if images.peek().is_none() {
        return serde_json::Value::String(text.to_owned());
    }
    let text = (!text.is_empty()).then(|| serde_json::json!({"type":"text", "text":text}));
    serde_json::Value::Array(text.into_iter().chain(images.cloned()).collect())
}

/// Count even malformed image parts. Admission validates their shape and Base64
/// separately, after the inexpensive aggregate size check.
pub fn message_image_usage(parts: &[serde_json::Value]) -> (usize, usize) {
    let mut count = 0;
    let mut bytes = 0usize;
    for part in image_parts(parts) {
        count += 1;
        if let Some((_, payload)) = part["image_url"]["url"]
            .as_str()
            .and_then(|url| url.split_once(','))
        {
            bytes = bytes.saturating_add(decoded_payload_bytes(payload));
        }
    }
    (count, bytes)
}

pub const BASE_CHAT_BODY_BYTES: usize = 4 * 1024 * 1024;
pub const IMAGE_JSON_OVERHEAD_BYTES: usize = 64 * 1024;

/// HTTP budget for the existing text body plus Base64-encoded images and
/// their JSON envelope, including separate padding for each image.
pub fn chat_body_bytes_for_limit(max_image_bytes: usize) -> usize {
    let decoded = max_image_bytes
        .saturating_mul(MAX_IMAGE_PARTS)
        .min(MAX_MESSAGE_IMAGE_BYTES);
    let encoded_images = decoded.div_ceil(3) * 4 + 4 * MAX_IMAGE_PARTS;
    BASE_CHAT_BODY_BYTES
        .saturating_add(encoded_images)
        .saturating_add(IMAGE_JSON_OVERHEAD_BYTES)
}

pub fn max_chat_body_bytes() -> Result<usize, String> {
    Ok(chat_body_bytes_for_limit(max_image_bytes()?))
}

/// Return the configured decoded-image limit. Invalid configuration is
/// reported instead of silently weakening or changing the intended limit.
pub fn max_image_bytes() -> Result<usize, String> {
    match std::env::var(MAX_IMAGE_BYTES_ENV) {
        Ok(raw) => parse_max_image_bytes(Some(&raw)),
        Err(std::env::VarError::NotPresent) => Ok(DEFAULT_MAX_IMAGE_BYTES),
        Err(std::env::VarError::NotUnicode(_)) => Err(format!(
            "{MAX_IMAGE_BYTES_ENV} must contain a positive integer number of bytes"
        )),
    }
}

fn parse_max_image_bytes(raw: Option<&str>) -> Result<usize, String> {
    let Some(raw) = raw else {
        return Ok(DEFAULT_MAX_IMAGE_BYTES);
    };
    raw.trim()
        .parse::<usize>()
        .ok()
        .filter(|value| *value > 0)
        .ok_or_else(|| {
            format!("{MAX_IMAGE_BYTES_ENV} must contain a positive integer number of bytes")
        })
}

/// Identify the supported image format from its bytes, independently of the
/// caller-declared MIME type.
pub fn detect_image_mime(bytes: &[u8]) -> Option<&'static str> {
    if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        Some("image/png")
    } else if bytes.starts_with(&[0xff, 0xd8, 0xff]) {
        Some("image/jpeg")
    } else if bytes.len() >= 12 && bytes.starts_with(b"RIFF") && &bytes[8..12] == b"WEBP" {
        Some("image/webp")
    } else if bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a") {
        Some("image/gif")
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn image_limit_defaults_to_ten_mib_and_accepts_positive_overrides() {
        assert_eq!(DEFAULT_MAX_IMAGE_BYTES, 10 * 1024 * 1024);
        assert_eq!(parse_max_image_bytes(None), Ok(DEFAULT_MAX_IMAGE_BYTES));
        assert_eq!(
            parse_max_image_bytes(Some("20971520")),
            Ok(20 * 1024 * 1024)
        );
        assert_eq!(parse_max_image_bytes(Some(" 1048576 ")), Ok(1024 * 1024));
    }

    #[test]
    fn invalid_image_limits_are_rejected() {
        for invalid in ["", "0", "-1", "10MB", "1.5"] {
            assert!(parse_max_image_bytes(Some(invalid)).is_err(), "{invalid}");
        }
    }

    #[test]
    fn message_budget_counts_images_and_accounts_for_individual_padding() {
        let parts = serde_json::json!([
            {"type":"text","text":"abc"},
            {"type":"image_url","image_url":{"url":"data:image/png;base64,AQ=="}},
            {"type":"image_url","image_url":{"url":"data:image/png;base64,AQI="}},
            {"type":"image_url","image_url":{"url":"data:image/png;base64,AQID"}},
            {"type":"image_url"}
        ]);
        assert_eq!(message_image_usage(parts.as_array().unwrap()), (4, 6));
    }

    #[test]
    fn route_budget_covers_default_single_and_multi_image_requests() {
        let budget = chat_body_bytes_for_limit(DEFAULT_MAX_IMAGE_BYTES);
        assert!(budget >= BASE_CHAT_BODY_BYTES + MAX_MESSAGE_IMAGE_BYTES.div_ceil(3) * 4);
        assert!(budget < 8 * 1024 * 1024);
        assert!(chat_body_bytes_for_limit(1024) < budget);
    }

    #[test]
    fn detects_all_supported_formats_and_rejects_other_bytes() {
        for (bytes, expected) in [
            (&b"\x89PNG\r\n\x1a\n"[..], "image/png"),
            (&b"\xff\xd8\xff\xe0"[..], "image/jpeg"),
            (&b"RIFF\x04\x00\x00\x00WEBP"[..], "image/webp"),
            (&b"GIF89a"[..], "image/gif"),
        ] {
            assert_eq!(detect_image_mime(bytes), Some(expected));
        }
        assert_eq!(detect_image_mime(b"plain text"), None);
    }
}
