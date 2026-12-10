//! Shared image-input limits for CLI clipboard reads and Server admission.

pub const DEFAULT_MAX_IMAGE_BYTES: usize = 10 * 1024 * 1024;
pub const MAX_IMAGE_BYTES_ENV: &str = "ASTRA_IMAGE_MAX_BYTES";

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
