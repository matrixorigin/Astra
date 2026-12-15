//! Platform boundary for managed Edge processes.
//!
//! Unix keeps the existing supervised-background implementation. Other
//! platforms retain the foreground Edge protocol while explicitly rejecting
//! lifecycle operations that would otherwise silently run in the foreground.

#[cfg(not(unix))]
mod non_unix;
#[cfg(unix)]
mod unix;

#[cfg(not(unix))]
pub use non_unix::*;
#[cfg(unix)]
pub use unix::*;

fn list_cell(value: &str) -> String {
    let mut cell = String::new();
    for ch in value.chars() {
        if ch.is_control() {
            cell.extend(ch.escape_default());
        } else {
            cell.push(ch);
        }
    }
    cell
}

/// Keep URL credentials out of summaries and hints without changing the
/// destination used for matching a local record.
pub(crate) fn display_server_url(raw: &str) -> String {
    let Ok(mut url) = reqwest::Url::parse(raw) else {
        return "<invalid URL>".into();
    };
    if !matches!(url.scheme(), "ws" | "wss" | "http" | "https") || !url.has_host() {
        return "<invalid URL>".into();
    }
    if url.username().is_empty()
        && url.password().is_none()
        && url.query().is_none()
        && url.fragment().is_none()
    {
        return list_cell(raw);
    }
    let _ = url.set_username("");
    let _ = url.set_password(None);
    url.set_query(None);
    url.set_fragment(None);
    format!("{url} (redacted)")
}

#[cfg(test)]
mod tests {
    use super::display_server_url;

    #[test]
    fn windows_foreground_edge_displays_only_safe_server_urls() {
        assert_eq!(
            display_server_url("wss://example.test/edge/ws"),
            "wss://example.test/edge/ws"
        );
        assert_eq!(
            display_server_url("https://user:example@example.test/path?q=example#section"),
            "https://example.test/path (redacted)"
        );
        assert_eq!(display_server_url("not a URL"), "<invalid URL>");
        assert_eq!(
            display_server_url("https://example.test/a\nb"),
            r"https://example.test/a\nb"
        );
    }
}
