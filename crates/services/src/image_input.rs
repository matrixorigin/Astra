//! Shared image-input limits for CLI clipboard reads and Server admission.

pub const DEFAULT_MAX_IMAGE_BYTES: usize = 10 * 1024 * 1024;
pub const MAX_IMAGE_BYTES_ENV: &str = "ASTRA_IMAGE_MAX_BYTES";
pub const MAX_IMAGE_PARTS: usize = 4;
pub const BASE_CHAT_BODY_BYTES: usize = 4 * 1024 * 1024;
pub const IMAGE_JSON_OVERHEAD_BYTES: usize = 64 * 1024;

/// HTTP budget for the existing text body plus Base64-encoded images and
/// their JSON envelope. Four maximum-size images are therefore admissible.
pub fn chat_body_bytes_for_limit(max_image_bytes: usize) -> usize {
    let encoded_image = max_image_bytes
        .div_ceil(3)
        .saturating_mul(4)
        .saturating_add(4);
    let encoded_images = encoded_image.saturating_mul(MAX_IMAGE_PARTS);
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
}

#[cfg(test)]
mod body_budget_tests {
    use super::*;

    #[test]
    fn route_budget_covers_default_single_and_multi_image_requests() {
        let per_image = DEFAULT_MAX_IMAGE_BYTES;
        let one_encoded = per_image.div_ceil(3) * 4 + 4;
        let four_encoded = MAX_IMAGE_PARTS * one_encoded;
        let budget = chat_body_bytes_for_limit(per_image);

        assert_eq!(MAX_IMAGE_PARTS, 4);
        assert!(budget >= BASE_CHAT_BODY_BYTES + one_encoded + IMAGE_JSON_OVERHEAD_BYTES);
        assert!(budget >= BASE_CHAT_BODY_BYTES + four_encoded + IMAGE_JSON_OVERHEAD_BYTES);
    }
}

#[cfg(test)]
mod image_format_tests {
    use super::*;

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
