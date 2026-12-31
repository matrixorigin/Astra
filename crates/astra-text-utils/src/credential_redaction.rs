//! Shared credential redaction and safe edit-reference support for text boundaries.
//!
//! Tool output is redacted before it reaches the model.  An exact-text editor
//! still needs a way to address a redacted span without learning the secret,
//! so markers carry only a process-keyed opaque reference.  The editor resolves
//! that reference against the raw file at execution time and fails closed
//! unless exactly one span matches.

use regex::{Regex, bytes::Regex as BytesRegex};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, OnceLock},
};
use uuid::Uuid;

struct CredentialPattern {
    regex: &'static Regex,
    label: &'static str,
    secret_capture: Option<&'static str>,
}

fn credential_patterns() -> &'static [CredentialPattern] {
    credential_patterns_for_stream(false)
}

pub(crate) fn live_credential_patterns() -> Vec<&'static str> {
    credential_patterns_for_stream(true)
        .iter()
        .map(|pattern| pattern.regex.as_str())
        .chain(std::iter::once(pem_header_regex().as_str()))
        .collect()
}

fn credential_patterns_for_stream(streaming: bool) -> &'static [CredentialPattern] {
    static PATTERNS: OnceLock<Vec<CredentialPattern>> = OnceLock::new();
    static STREAMING_PATTERNS: OnceLock<Vec<CredentialPattern>> = OnceLock::new();

    macro_rules! pat_min {
        ($re:expr, $minimum:expr, $label:expr, $capture:expr) => {{
            static REGULAR: OnceLock<Regex> = OnceLock::new();
            static STREAMING: OnceLock<Regex> = OnceLock::new();
            let (slot, minimum) = if streaming {
                (&STREAMING, 1)
            } else {
                (&REGULAR, $minimum)
            };
            CredentialPattern {
                regex: slot.get_or_init(|| {
                    Regex::new(&format!($re, minimum)).expect("credential pattern regex")
                }),
                label: $label,
                secret_capture: $capture,
            }
        }};
    }

    macro_rules! pat_stream {
        ($regular:expr, $live:expr, $label:expr) => {{
            static REGULAR: OnceLock<Regex> = OnceLock::new();
            static STREAMING: OnceLock<Regex> = OnceLock::new();
            let (slot, pattern) = if streaming {
                (&STREAMING, $live)
            } else {
                (&REGULAR, $regular)
            };
            CredentialPattern {
                regex: slot.get_or_init(|| Regex::new(pattern).expect("credential pattern regex")),
                label: $label,
                secret_capture: None,
            }
        }};
    }

    macro_rules! password_arg {
        ($separator:literal, $first:literal) => {{
            static RE: OnceLock<Regex> = OnceLock::new();
            CredentialPattern {
                regex: RE.get_or_init(|| {
                    // A shell word may join plain, quoted and escaped parts.
                    // A quote followed by a JSON delimiter ends the enclosing
                    // string rather than opening another quoted part.
                    let separator = $separator;
                    let first = $first;
                    let option = r"(?i)(?:^|[^[:alnum:]_-])--?(?:password|passphrase|passwd)";
                    let quoted = r#"\\"(?:[^"\\]|\\[^"])*(?:\\")?|'(?:\\.|[^'\\])*'?"#;
                    let double = r#""(?:\\.|[^"\\])*"?"#;
                    let continued = r#""(?:"|[ \t]*(?:\\.|[^\s"\\,}\]])(?:\\.|[^"\\])*"?)"#;
                    let rest = r#"(?:\\.|[^\s"'\\;|&<>])"#;
                    Regex::new(&format!(
                        "{option}{separator}(?P<secret>(?:{quoted}|{double}|{first})(?:{quoted}|{continued}|{rest})*)"
                    ))
                    .expect("password argument regex")
                }),
                label: "PASSWORD_ARGUMENT",
                secret_capture: Some("secret"),
            }
        }};
    }

    macro_rules! quoted_secret_key {
        () => {
            r"(?:password|passwd|secret(?:[_-]?key)?|[a-z0-9_-]*api[_-]?key|[a-z0-9_-]*access[_-]?key|access[_-]?token|auth[_-]?token|refresh[_-]?token|id[_-]?token|bearer[_-]?token|client[_-]?secret|private[_-]?key|secret[_-]?access[_-]?key|authorization|credentials?)"
        };
    }

    let patterns = if streaming {
        &STREAMING_PATTERNS
    } else {
        &PATTERNS
    };
    patterns.get_or_init(|| {
        let mut rules = vec![
            pat_stream!(
                r"AKIA[0-9A-Z]{16}",
                r"AKIA[0-9A-Z]+",
                "AWS_ACCESS_KEY"
            ),
            pat_min!(
                r#"(?i)(?:aws_secret_access_key|aws_secret_key|\[\s*['"]?(?:aws_secret_access_key|aws_secret_key)['"]?\s*\]|['"](?:aws_secret_access_key|aws_secret_key)['"])\s*[=:]\s*['"]?(?P<secret>[A-Za-z0-9/+=._-]{{{},}})"#,
                30,
                "AWS_SECRET_KEY",
                Some("secret")
            ),
            pat_min!(
                r#"(?i)(?:--?(?:token|api[-_]?key|access[-_]?token|auth[-_]?token))(?:\s+|=)\s*(?:\\*['"])?(?P<secret>[A-Za-z0-9._\-/+=]{{{},}})"#,
                20,
                "TOKEN_ARGUMENT",
                Some("secret")
            ),
            pat_stream!(
                r"(?:gh[pousr]_[A-Za-z0-9_]{36,}|github_pat_[A-Za-z0-9_]{20,})",
                r"(?:gh[pousr]_[A-Za-z0-9_]+|github_pat_[A-Za-z0-9_]+)",
                "GITHUB_TOKEN"
            ),
            // Provider tokens are secrets on their own: users routinely paste
            // them into tool output without an assignment or CLI wrapper.
            pat_min!(
                r"(?:^|[^[:alnum:]_])(?P<secret>sk-proj-[A-Za-z0-9_-]{{{},}})",
                20,
                "OPENAI_TOKEN",
                Some("secret")
            ),
            pat_min!(
                r"(?:^|[^[:alnum:]_])(?P<secret>sk-ant-[A-Za-z0-9_-]{{{},}})",
                20,
                "ANTHROPIC_TOKEN",
                Some("secret")
            ),
            pat_stream!(
                r"xox[bpoas]-[A-Za-z0-9-]{10,}",
                r"xox[bpoas]-[A-Za-z0-9-]+",
                "SLACK_TOKEN"
            ),
            pat_stream!(
                r"glpat-[A-Za-z0-9_\-]{20,}",
                r"glpat-[A-Za-z0-9_\-]+",
                "GITLAB_TOKEN"
            ),
            // Hugging Face user-access tokens are opaque bearer credentials.
            // The public `hf_` prefix is fixed while the body is
            // case-sensitive alphanumeric data; accept the documented
            // minimum body length so a direct tool output cannot expose one
            // merely because it lacks an assignment/CLI flag wrapper.
            pat_stream!(
                r"hf_[A-Za-z0-9]{34,}",
                r"hf_[A-Za-z0-9]+",
                "HUGGINGFACE_TOKEN"
            ),
            pat_min!(
                r"(?i)Bearer\s+[A-Za-z0-9._\-/+=]{{{},}}",
                40,
                "BEARER_TOKEN",
                None
            ),
            // HTTP Basic carries a base64(user:pass) credential.  Redact only
            // the encoded value so the auth scheme remains useful context,
            // including valid credentials shorter than eight characters.
            pat_min!(
                r#"(?i)(?:authorization|proxy-authorization)\s*:\s*basic\s+(?P<secret>[A-Za-z0-9+/=._\-]{{{},}})"#,
                1,
                "HTTP_BASIC_AUTH",
                Some("secret")
            ),
            // Only the equals form can bind a leading dash unambiguously.
            password_arg!(r"=", r#"(?:\\.|[^\s"'\\;|&<>])"#),
            password_arg!(r"[ \t]+", r#"(?:\\.|[^\s"'\\;|&<>-])"#),
            CredentialPattern {
                // URI userinfo can be empty, contain multiple colons, or be
                // a token without a password. A later @ can extend userinfo,
                // so consume through the last @ before the authority ends.
                regex: {
                    static RE: OnceLock<Regex> = OnceLock::new();
                    RE.get_or_init(|| Regex::new(r"://[^/?#\s]*@").expect("URL authority regex"))
                },
                label: "CONNECTION_CREDENTIAL",
                secret_capture: None,
            },
            pat_min!(
                concat!(
                    r#"(?i)\\+['"]"#, quoted_secret_key!(),
                    r#"\\+['"]\s*[=:]\s*\\+['"](?P<secret>(?:\\\\(?:\\.|[^\\'"\r\n])|\\[^'"\r\n]|[^\\'"\r\n]){{{},}})"#,
                ),
                1,
                "SECRET_ASSIGNMENT",
                Some("secret")
            ),
            pat_min!(
                concat!(
                    r#"(?i)['"]"#, quoted_secret_key!(),
                    r#"['"]\s*[=:]\s*['"](?P<secret>(?:\\.|[^\\'"\r\n]){{{},}})"#,
                ),
                1,
                "SECRET_ASSIGNMENT",
                Some("secret")
            ),
            pat_min!(
                concat!(
                    r#"(?i)\\*['"]"#, quoted_secret_key!(),
                    r#"\\*['"]\s*[=:]\s*(?P<secret>-?[0-9]{{{},}}[0-9.eE+-]*)"#,
                ),
                1,
                "SECRET_ASSIGNMENT",
                Some("secret")
            ),
            pat_min!(
                r#"(?i)\\*['"]token\\*['"]\s*[=:]\s*\\*['"](?P<secret>[A-Za-z0-9._:/+=-]{{{},}})"#,
                20,
                "SECRET_ASSIGNMENT",
                Some("secret")
            ),
            pat_min!(
                r#"(?i)\\*['"]token\\*['"]\s*[=:]\s*(?P<secret>-?[0-9]{{{},}}[0-9.eE+-]*)"#,
                20,
                "SECRET_ASSIGNMENT",
                Some("secret")
            ),
            pat_min!(
                r#"(?i)(?:password|passwd|secret_key|api_key|apikey|access_token|auth_token|secret_access_key|\[\s*['"]?(?:password|passwd|secret_key|api_key|apikey|access_token|auth_token|secret_access_key)['"]?\s*\]|['"](?:password|passwd|secret_key|api_key|apikey|access_token|auth_token|secret_access_key)['"])\s*[=:]\s*['"]?(?P<secret>[^\s'"]{{{},}})"#,
                12,
                "SECRET_ASSIGNMENT",
                Some("secret")
            ),
        ];
        // Live output already protects Bearer values of any length. For
        // complete text an explicit header disambiguates short values.
        if !streaming {
            rules.push(pat_min!(
                r"(?i)\bauthorization[ \t]*:[ \t]*(?P<secret>Bearer[ \t]+[A-Za-z0-9._\-/+=]{{{},}})",
                1,
                "BEARER_TOKEN",
                Some("secret")
            ));
        }
        rules
    })
}

fn credential_secret_matches<'text: 'pattern, 'pattern>(
    text: &'text str,
    pattern: &'pattern CredentialPattern,
    envelopes: &'pattern RedactionEnvelopeIndex,
    overlapping: bool,
) -> impl Iterator<Item = regex::Match<'text>> + 'pattern {
    let matches: Box<dyn Iterator<Item = regex::Match<'text>> + 'pattern> = if overlapping {
        // A live match can consume the beginning of another context,
        // e.g. `Bearer xBearer `, whose value arrives after the first
        // match. Revisit possible starts near the end of each match.
        // Context keywords are short, so this lookback remains bounded
        // for long values. Bare token patterns consume their entire
        // character run and do not need overlapping matching.
        const LOOKBACK: usize = 320;
        let mut next = 0;
        Box::new(std::iter::from_fn(move || {
            if next > text.len() {
                return None;
            }
            let captures = pattern.regex.captures_at(text, next)?;
            let whole = captures.get(0)?;
            let matched = pattern
                .secret_capture
                .and_then(|name| captures.name(name))
                .unwrap_or(whole);
            next = whole.end().saturating_sub(LOOKBACK).max(whole.start() + 1);
            while next < text.len() && !text.is_char_boundary(next) {
                next += 1;
            }
            Some(matched)
        }))
    } else if let Some(secret_capture) = pattern.secret_capture {
        Box::new(
            pattern
                .regex
                .captures_iter(text)
                .filter_map(move |captures| captures.name(secret_capture)),
        )
    } else {
        Box::new(pattern.regex.find_iter(text))
    };
    matches.filter(|matched| {
        !envelopes.contains(matched.start(), matched.end())
            && !credential_match_is_explicit_placeholder(matched.as_str())
    })
}

/// Deliberate documentation/configuration placeholders are public contract
/// text, not credentials. Redacting them makes a secret-removal workflow
/// impossible to verify and can drive an agent into repeatedly rewriting an
/// already-safe value. Keep this grammar intentionally narrow: only a whole
/// lower-case `<your-...>` value is exempt, never a prefix/suffix containing
/// additional bytes.
fn is_explicit_placeholder_value(value: &str) -> bool {
    let value = value.trim().trim_matches(['\'', '"']);
    let Some(body) = value
        .strip_prefix("<your-")
        .and_then(|value| value.strip_suffix('>'))
    else {
        return false;
    };
    (3..=128).contains(&body.len())
        && body.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || b"-._".contains(&byte)
        })
}

fn credential_match_is_explicit_placeholder(matched: &str) -> bool {
    if let Some(authority) = matched
        .strip_prefix("://")
        .and_then(|value| value.strip_suffix('@'))
    {
        if authority.contains('@') {
            return false;
        }
        return match authority.split_once(':') {
            Some((username, password)) => {
                (username.is_empty() || is_explicit_placeholder_value(username))
                    && is_explicit_placeholder_value(password)
            }
            None => is_explicit_placeholder_value(authority),
        };
    }
    matched
        .rfind(['=', ':'])
        .is_some_and(|separator| is_explicit_placeholder_value(&matched[separator + 1..]))
        || is_explicit_placeholder_value(matched)
}

const PEM_MAX_BYTES: usize = 64 * 1024;

fn pem_header_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"-----BEGIN (?:[A-Z ]{0,64}PRIVATE KEY|PGP PRIVATE KEY BLOCK)-----")
            .expect("PEM header regex")
    })
}

fn pem_end_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"-----END (?:[A-Z ]{0,64}PRIVATE KEY|PGP PRIVATE KEY BLOCK)-----")
            .expect("PEM end regex")
    })
}

fn pem_header_bytes_regex() -> &'static BytesRegex {
    static RE: OnceLock<BytesRegex> = OnceLock::new();
    RE.get_or_init(|| BytesRegex::new(pem_header_regex().as_str()).expect("PEM header bytes regex"))
}

fn pem_end_bytes_regex() -> &'static BytesRegex {
    static RE: OnceLock<BytesRegex> = OnceLock::new();
    RE.get_or_init(|| BytesRegex::new(pem_end_regex().as_str()).expect("PEM end bytes regex"))
}

/// Return private-key header spans in a bounded presentation fragment.
///
/// This is intentionally metadata-only: callers use the spans to decide
/// whether a head/tail window may have omitted the beginning of a PEM block;
/// no credential bytes are retained by this helper.
pub fn private_key_header_ranges(text: &str) -> Vec<(usize, usize)> {
    private_key_header_markers(text)
        .into_iter()
        .map(|(start, end, _)| (start, end))
        .collect()
}

/// Return private-key header spans together with their normalized marker kind.
/// The kind is metadata only and lets a bounded stream scanner pair a header
/// with the correct END marker without retaining key material.
pub fn private_key_header_markers(text: &str) -> Vec<(usize, usize, String)> {
    pem_header_regex()
        .find_iter(text)
        .filter_map(|matched| {
            pem_marker_kind(matched.as_str(), "-----BEGIN ")
                .map(|kind| (matched.start(), matched.end(), kind.to_string()))
        })
        .collect()
}

/// Return private-key END marker spans together with their normalized kind.
pub fn private_key_end_markers(text: &str) -> Vec<(usize, usize, String)> {
    pem_end_regex()
        .find_iter(text)
        .filter_map(|matched| {
            pem_marker_kind(matched.as_str(), "-----END ")
                .map(|kind| (matched.start(), matched.end(), kind.to_string()))
        })
        .collect()
}

/// Byte-oriented counterpart used by streaming output owners.  PEM markers
/// are ASCII, so their offsets remain raw-byte offsets even when arbitrary
/// binary output surrounds them.
pub fn private_key_header_markers_bytes(text: &[u8]) -> Vec<(usize, usize, String)> {
    overlapping_pem_markers(text, pem_header_bytes_regex(), "-----BEGIN ")
}

/// Byte-oriented counterpart to [`private_key_end_markers`].
pub fn private_key_end_markers_bytes(text: &[u8]) -> Vec<(usize, usize, String)> {
    overlapping_pem_markers(text, pem_end_bytes_regex(), "-----END ")
}

fn overlapping_pem_markers(
    text: &[u8],
    regex: &BytesRegex,
    prefix: &str,
) -> Vec<(usize, usize, String)> {
    let mut markers = Vec::new();
    let mut next = 0;
    while let Some(matched) = regex.find_at(text, next) {
        if let Ok(marker) = std::str::from_utf8(matched.as_bytes())
            && let Some(kind) = pem_marker_kind(marker, prefix)
        {
            markers.push((matched.start(), matched.end(), kind.to_string()));
        }
        next = matched.end().saturating_sub(5).max(matched.start() + 1);
    }
    markers
}

/// Return the PEM type carried by a complete BEGIN/END marker, for example
/// `RSA PRIVATE KEY`.  Matching the type is part of the safety boundary: an
/// unrelated END marker must never terminate a private-key span early.
fn pem_marker_kind<'a>(marker: &'a str, prefix: &str) -> Option<&'a str> {
    marker
        .strip_prefix(prefix)
        .and_then(|value| value.strip_suffix("-----"))
        .filter(|value| {
            !value.is_empty()
                && value
                    .chars()
                    .all(|character| character.is_ascii_uppercase() || character == ' ')
                && (value.ends_with("PRIVATE KEY") || *value == "PGP PRIVATE KEY BLOCK")
        })
}

const MARKER_PREFIX: &str = "[REDACTED:";
const REDACTION_REFERENCE_ERROR: &str = "Error: redaction reference is invalid, stale, forged, or ambiguous. Re-read the target and preserve one complete marker with its surrounding non-secret context.";

fn reference_key() -> &'static [u8; 32] {
    static KEY: OnceLock<[u8; 32]> = OnceLock::new();
    KEY.get_or_init(|| {
        // Process-local keying makes markers opaque bearer capabilities. A
        // marker copied into another process or after restart cannot be
        // resolved; within this process it remains intentionally short-lived
        // and is still gated by exact single-match source resolution.
        let first = Uuid::new_v4();
        let second = Uuid::new_v4();
        let mut key = [0_u8; 32];
        key[..16].copy_from_slice(first.as_bytes());
        key[16..].copy_from_slice(second.as_bytes());
        key
    })
}

fn marker(label: &str, value: &str) -> String {
    let label = marker_label_code(label).expect("credential pattern has marker code");
    let nonce = Uuid::new_v4().simple().to_string();
    let value_mac = marker_value_mac(label, &nonce, value);
    // The value MAC is intentionally not independently verifiable: it binds
    // the opaque reference to the raw source bytes at edit time. The issuer
    // tag proves provenance during later display passes without revealing or
    // storing the raw value in a global registry.
    let issuer_mac = marker_issuer_mac(label, &nonce);
    format!("{MARKER_PREFIX}{label}:{nonce}:{value_mac}:{issuer_mac}]")
}

/// Redact high-confidence credential patterns before model context.
///
/// The marker contains an opaque, process-keyed reference so an exact-text
/// editor can later resolve a redacted anchor against the raw file without
/// exposing the value or providing an offline guess oracle.
pub fn redact_credentials_in_text(text: &str) -> (String, usize) {
    render_redaction(text, true, false, false, usize::MAX).expect("unbounded edit projection")
}

/// Redact text at a presentation boundary without minting edit authority.
pub fn redact_credentials_for_display(text: &str) -> (String, usize) {
    render_redaction(text, false, false, false, usize::MAX).expect("unbounded display projection")
}

/// Bound intermediate display projections as well as their final size.
pub fn redact_credentials_for_display_bounded(
    text: &str,
    max_bytes: usize,
) -> Result<(String, usize), &'static str> {
    render_redaction(text, false, false, false, max_bytes)
}

/// Redact a growing preview conservatively before slicing it for display.
pub fn redact_credentials_for_display_streaming(
    text: &str,
    max_bytes: usize,
) -> Result<(String, usize), &'static str> {
    render_redaction(text, false, true, false, max_bytes)
}

fn render_redaction(
    text: &str,
    edit_capable: bool,
    streaming: bool,
    partial: bool,
    max_bytes: usize,
) -> Result<(String, usize), &'static str> {
    if text.len() > max_bytes {
        return Err("Safe output projection exceeds the bounded display limit.");
    }
    let mut result = String::new();
    let mut cursor = 0;
    let mut total = 0;
    for_each_redaction_span(text, streaming, partial, |span| {
        append_safe_projection(&mut result, &text[cursor..span.start], max_bytes)?;
        if edit_capable && span.editable {
            append_safe_projection(
                &mut result,
                &marker(span.label, &text[span.start..span.end]),
                max_bytes,
            )?;
        } else {
            append_safe_projection(&mut result, MARKER_PREFIX, max_bytes)?;
            append_safe_projection(&mut result, span.label, max_bytes)?;
            append_safe_projection(&mut result, "]", max_bytes)?;
        }
        cursor = span.end;
        total += 1;
        Ok(())
    })?;
    append_safe_projection(&mut result, &text[cursor..], max_bytes)?;
    Ok((result, total))
}

fn append_safe_projection(
    output: &mut String,
    text: &str,
    limit: usize,
) -> Result<(), &'static str> {
    let needed = output
        .len()
        .checked_add(text.len())
        .filter(|size| *size <= limit)
        .ok_or("Safe output projection exceeds the bounded display limit.")?;
    if needed > output.capacity() {
        let capacity = output.capacity().saturating_mul(2).max(needed).min(limit);
        output.reserve_exact(capacity - output.len());
    }
    output.push_str(text);
    Ok(())
}

/// A complete BEGIN sentinel with an unfinished label is not yet classifiable.
/// Once the full header is present, `pem_spans` owns the entire key body.
fn pending_pem_header(text: &str) -> Option<usize> {
    const BEGIN: &str = "-----BEGIN ";
    if let Some(start) = text.rfind(BEGIN) {
        let rest = &text[start + BEGIN.len()..];
        let complete = pem_header_regex()
            .find_at(text, start)
            .is_some_and(|matched| matched.start() == start);
        if !complete {
            let letters = rest
                .bytes()
                .take_while(|b| b.is_ascii_uppercase() || *b == b' ')
                .count();
            let suffix = &rest[letters..];
            if letters <= 75
                && (suffix.is_empty()
                    || ((rest[..letters].ends_with("PRIVATE KEY")
                        || &rest[..letters] == "PGP PRIVATE KEY BLOCK")
                        && suffix.len() < 5
                        && suffix.bytes().all(|b| b == b'-')))
            {
                return Some(start);
            }
        }
    }
    None
}

fn pending_url_authority(text: &str) -> Option<usize> {
    let start = text.rfind("://")?;
    let authority = &text[start + 3..];
    if authority
        .chars()
        .any(|ch| ch.is_whitespace() || matches!(ch, '/' | '?' | '#'))
    {
        return None;
    }
    // Even a previous @ can still be part of userinfo if more bytes arrive.
    Some(start)
}

pub(crate) fn pending_display_start(text: &str) -> Option<usize> {
    pending_pem_header(text)
        .into_iter()
        .chain(pending_url_authority(text))
        .min()
}

#[derive(Clone, Copy)]
struct RedactionSpan {
    start: usize,
    end: usize,
    label: &'static str,
    editable: bool,
}

/// Merge overlapping rules on the original text before replacing any bytes.
/// The same groups are used by presentation, line windows and edit references.
fn for_each_redaction_span(
    text: &str,
    streaming: bool,
    partial: bool,
    mut emit: impl FnMut(RedactionSpan) -> Result<(), &'static str>,
) -> Result<(), &'static str> {
    let patterns = credential_patterns_for_stream(streaming);
    let envelopes = redaction_envelope_index(text);
    let mut streams: Vec<_> = patterns
        .iter()
        .map(|pattern| {
            let overlapping = pattern.secret_capture.is_some()
                || pattern.label == "BEARER_TOKEN"
                || (!streaming && pattern.label == "AWS_ACCESS_KEY");
            credential_secret_matches(text, pattern, &envelopes, overlapping).peekable()
        })
        .collect();
    let mut pem = pem_spans(text).peekable();
    let mut extra = Vec::new();
    if partial {
        let first_header = pem_header_regex().find(text).map(|m| m.start());
        let mut search_from = 0;
        let mut last_end = None;
        while let Some(end) = pem_end_regex().find_at(text, search_from) {
            if first_header.is_some_and(|header| header <= end.start()) {
                break;
            }
            last_end = Some(first_header.map_or(end.end(), |header| end.end().min(header)));
            search_from = end.end() - 5;
        }
        if let Some(end) = last_end {
            extra.push(RedactionSpan {
                start: 0,
                end,
                label: "PRIVATE_KEY",
                editable: false,
            });
        }
    }
    if streaming {
        if let Some(start) = pending_pem_header(text) {
            extra.push(RedactionSpan {
                start,
                end: text.len(),
                label: "PRIVATE_KEY",
                editable: false,
            });
        }
        if let Some(start) = pending_url_authority(text) {
            extra.push(RedactionSpan {
                start,
                end: text.len(),
                label: "URL_AUTHORITY_PENDING",
                editable: false,
            });
        }
    }
    extra.sort_unstable_by_key(|span| (span.start, std::cmp::Reverse(span.end)));
    let mut extra = extra.into_iter().peekable();
    let mut active: Option<RedactionSpan> = None;
    loop {
        let mut selected = streams
            .iter_mut()
            .enumerate()
            .filter_map(|(i, stream)| {
                stream
                    .peek()
                    .map(|m| (m.start(), std::cmp::Reverse(m.end()), i))
            })
            .min();
        if let Some(span) = pem.peek() {
            let key = (span.start, std::cmp::Reverse(span.end), patterns.len());
            if selected.is_none_or(|current| key < current) {
                selected = Some(key);
            }
        }
        if let Some(span) = extra.peek() {
            let key = (span.start, std::cmp::Reverse(span.end), patterns.len() + 1);
            if selected.is_none_or(|current| key < current) {
                selected = Some(key);
            }
        }
        let Some((_, _, source)) = selected else {
            break;
        };
        let span = if source < patterns.len() {
            let matched = streams[source].next().expect("peeked credential");
            // A flag written with '=' also looks like a generic assignment.
            // The argument grammar knows where shell operators end the word.
            if patterns[source].label == "SECRET_ASSIGNMENT"
                && streams.iter_mut().zip(patterns).any(|(stream, pattern)| {
                    pattern.label == "PASSWORD_ARGUMENT"
                        && stream
                            .peek()
                            .is_some_and(|arg| arg.start() == matched.start())
                })
            {
                continue;
            }
            RedactionSpan {
                start: matched.start(),
                end: matched.end(),
                label: patterns[source].label,
                editable: true,
            }
        } else if source == patterns.len() {
            let span = pem.next().expect("peeked PEM");
            RedactionSpan {
                start: span.start,
                end: span.end,
                label: "PRIVATE_KEY",
                editable: span.complete,
            }
        } else {
            extra.next().expect("peeked partial span")
        };
        if let Some(current) = active.as_mut()
            && span.start < current.end
        {
            current.end = current.end.max(span.end);
            current.editable &= span.editable;
            if span.label == "PRIVATE_KEY" {
                current.label = "PRIVATE_KEY";
            }
        } else {
            if let Some(mut previous) = active.replace(span) {
                if previous.label == "PRIVATE_KEY" && previous.end - previous.start > PEM_MAX_BYTES
                {
                    previous.editable = false;
                }
                emit(previous)?;
            }
        }
    }
    if let Some(mut last) = active {
        if last.label == "PRIVATE_KEY" && last.end - last.start > PEM_MAX_BYTES {
            last.editable = false;
        }
        emit(last)?;
    }
    Ok(())
}

/// Redact a bounded tail/head capture whose first byte may be in the middle
/// of a PEM block. An orphan END marker is treated as key material only for
/// this explicitly partial-input path; complete source/RPC views use the
/// ordinary display function and preserve unrelated documentation footers.
pub fn redact_credentials_for_display_partial(text: &str) -> (String, usize) {
    render_redaction(text, false, false, true, usize::MAX).expect("unbounded display projection")
}

struct PemSpan {
    start: usize,
    end: usize,
    complete: bool,
}

/// One source of truth for full reads, line windows and edit references.
fn pem_spans(text: &str) -> impl Iterator<Item = PemSpan> + '_ {
    let mut cursor = 0;
    std::iter::from_fn(move || {
        let header = pem_header_regex().find_at(text, cursor)?;
        let (mut end, mut complete) = pem_block_end(text, header);
        // END and a following BEGIN can share five dashes. Treat all
        // overlapping blocks as one source span and one edit reference.
        while complete && end < text.len() {
            let Some(next) = pem_header_regex().find_at(text, end.saturating_sub(5)) else {
                break;
            };
            if next.start() >= end {
                break;
            }
            (end, complete) = pem_block_end(text, next);
        }
        cursor = end;
        Some(PemSpan {
            start: header.start(),
            end,
            complete,
        })
    })
}

fn pem_block_end(text: &str, header: regex::Match<'_>) -> (usize, bool) {
    let max_end = header.start().saturating_add(PEM_MAX_BYTES);
    if let Some(end) = pem_end_regex().find_at(text, header.end())
        && end.end() <= max_end
        && pem_marker_kind(end.as_str(), "-----END ")
            == pem_marker_kind(header.as_str(), "-----BEGIN ")
        && pem_header_regex()
            .find_at(text, header.start() + 1)
            .is_none_or(|nested| nested.start() >= end.start())
    {
        return (end.end(), true);
    }
    // Missing, mismatched, nested or oversized blocks cannot delimit key data.
    (text.len(), false)
}

const DISPLAY_SECRET_FIELD_MARKER: &str = "[REDACTED:SECRET_FIELD]";

/// Whether the field name identifies credentials without relying on a value's
/// shape. This context also applies to strings inside its object or array.
pub fn json_field_contains_unconditional_credentials(key: &str) -> bool {
    is_high_confidence_secret_key(Some(key), "")
}

/// Apply the same key-aware decision to a complete value before an untrusted
/// field is clipped. A short preview alone may not reveal a token's shape.
pub fn credential_json_field_redaction(key: &str, value: &str) -> Option<&'static str> {
    (is_high_confidence_secret_key(Some(key), value)
        && !value.trim().is_empty()
        && !is_explicit_placeholder_value(value)
        && (!value.trim().starts_with(MARKER_PREFIX) || !is_exact_opaque_reference(value)))
    .then_some(DISPLAY_SECRET_FIELD_MARKER)
}

// Return the value offset and its known credential key, or an escape offset
// when the key cannot be identified without decoding the surrounding text.
fn unparsed_credential_json(text: &str) -> Option<(usize, Option<&str>)> {
    if !text.contains([':', '=', '\\']) {
        return None;
    }
    static FIELD: OnceLock<Regex> = OnceLock::new();
    let field = FIELD
        .get_or_init(|| {
            Regex::new(
                r#"(?:"(?P<quoted>[^"\\\r\n]+)"|\b(?P<bare>[\p{L}\p{N}_-]+))\s*[=:]\s*(?P<value>"|[\[{0-9-])"#,
            )
            .expect("unparsed JSON field regex")
        })
        .captures_iter(text)
        .find_map(|captures| {
            let key = captures.name("quoted").or_else(|| captures.name("bare"))?;
            // A complete value is classified below. This shape admits every
            // key that could identify a credential before its value is known.
            is_high_confidence_secret_key(Some(key.as_str()), "01234567890123456789")
                .then(|| (captures.name("value").expect("field value").start(), Some(key.as_str())))
        });
    static ESCAPED_FIELD: OnceLock<Regex> = OnceLock::new();
    let escaped_prefix = &text[..field.map_or(text.len(), |(index, _)| index)];
    let escaped_field = ESCAPED_FIELD
        .get_or_init(|| {
            Regex::new(r#"\\+"(?P<key>[\p{L}\p{N}_-]+)\\+"\s*[=:]\s*(?P<value>\\+"|[\[{0-9-])"#)
                .expect("escaped JSON field regex")
        })
        .captures_iter(escaped_prefix)
        .find_map(|captures| {
            let key = captures.name("key")?.as_str();
            let possible = is_high_confidence_secret_key(Some(key), "01234567890123456789");
            // Unconditional ASCII keys already have a shared plaintext
            // redaction pattern. Conditional or unsupported keys must fail
            // closed because their escaped value cannot be decoded here.
            let reserved = key
                .get(.."_astra_tool_result_".len())
                .is_some_and(|prefix| prefix.eq_ignore_ascii_case("_astra_tool_result_"));
            let value = captures.name("value")?;
            let scalar = matches!(text.as_bytes()[value.start()], b'\\' | b'-' | b'0'..=b'9');
            let plaintext_safe = key.is_ascii()
                && is_high_confidence_secret_key(Some(key), "")
                && !reserved
                && scalar;
            (possible && !plaintext_safe).then(|| (value.start(), None))
        });
    let candidate = match (field, escaped_field) {
        (Some(left), Some(right)) => Some(if left.0 <= right.0 { left } else { right }),
        (Some(value), None) | (None, Some(value)) => Some(value),
        (None, None) => None,
    };
    // Scan for escapes only before the next field. This keeps repeated
    // independent fields linear even if a later suffix contains escapes.
    let prefix = &text[..candidate.map_or(text.len(), |(index, _)| index)];
    if !prefix.contains('\\') {
        return candidate;
    }
    static ESCAPED_KEY: OnceLock<Regex> = OnceLock::new();
    static DELIMITER: OnceLock<Regex> = OnceLock::new();
    // Match complete keys before fragments. An escape in an ordinary field
    // name need not discard the rest of a source file. Encoded delimiters,
    // nested quoting, malformed keys and possible credentials stay closed.
    let escaped_key = ESCAPED_KEY
        .get_or_init(|| {
            Regex::new(concat!(
                r#"(?P<key>"(?:\\.|[^"\\\r\n])*?\\.(?:\\.|[^"\\\r\n])*?")\s*:"#,
                r#"|\\u[0-9a-fA-F]{4}(?:[^"\\]|\\[^"])*\\*"\s*:"#,
            ))
            .expect("JSON key escape regex")
        })
        .captures_iter(prefix)
        .find_map(|captures| {
            let Some(key) = captures.name("key") else {
                return Some(captures.get(0)?.start());
            };
            if !prefix[..key.start()].ends_with('\\')
                && let Ok(name) = serde_json::from_str::<String>(key.as_str())
                && name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
                && !is_high_confidence_secret_key(Some(&name), "01234567890123456789")
            {
                return None;
            }
            Some(key.start() + key.as_str().find('\\')?)
        });
    // An encoded quote, colon, backslash, or bracket can conceal the
    // boundaries of an embedded key until a surrounding JSON string decodes.
    let delimiter = DELIMITER
        .get_or_init(|| {
            Regex::new(r"\\u00(?:22|3[aA]|5[bBcCdD]|7[bBdD])")
                .expect("escaped JSON delimiter regex")
        })
        .find(prefix)
        .map(|matched| matched.start());
    if let Some(index) = escaped_key.into_iter().chain(delimiter).min() {
        Some((index, None))
    } else {
        candidate
    }
}

/// A successfully parsed JSON value cannot prove its original text safe if a
/// duplicate key hid an earlier value. Check the decoded keys before retaining
/// that text, including duplicates inside overwritten objects and arrays.
fn has_ambiguous_json_keys(input: &str) -> bool {
    use serde::de::{DeserializeSeed, MapAccess, SeqAccess, Visitor};

    // Two object entries require at least two literal colons. Colons inside
    // strings can cause an extra check, but cannot hide an actual duplicate.
    if input.bytes().filter(|byte| *byte == b':').nth(1).is_none() {
        return false;
    }

    struct UniqueKeys;

    impl<'de> DeserializeSeed<'de> for UniqueKeys {
        type Value = ();

        fn deserialize<D>(self, deserializer: D) -> Result<(), D::Error>
        where
            D: serde::Deserializer<'de>,
        {
            deserializer.deserialize_any(self)
        }
    }

    impl<'de> Visitor<'de> for UniqueKeys {
        type Value = ();

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("JSON without duplicate object keys")
        }

        fn visit_bool<E>(self, _: bool) -> Result<(), E> {
            Ok(())
        }

        fn visit_i64<E>(self, _: i64) -> Result<(), E> {
            Ok(())
        }

        fn visit_u64<E>(self, _: u64) -> Result<(), E> {
            Ok(())
        }

        fn visit_f64<E>(self, _: f64) -> Result<(), E> {
            Ok(())
        }

        fn visit_str<E>(self, _: &str) -> Result<(), E> {
            Ok(())
        }

        fn visit_unit<E>(self) -> Result<(), E> {
            Ok(())
        }

        fn visit_seq<A>(self, mut sequence: A) -> Result<(), A::Error>
        where
            A: SeqAccess<'de>,
        {
            while sequence.next_element_seed(UniqueKeys)?.is_some() {}
            Ok(())
        }

        fn visit_map<A>(self, mut map: A) -> Result<(), A::Error>
        where
            A: MapAccess<'de>,
        {
            let mut keys = HashSet::new();
            while let Some(key) = map.next_key::<String>()? {
                if !keys.insert(key) {
                    return Err(serde::de::Error::custom("duplicate JSON object key"));
                }
                map.next_value_seed(UniqueKeys)?;
            }
            Ok(())
        }
    }

    let mut deserializer = serde_json::Deserializer::from_str(input);
    UniqueKeys.deserialize(&mut deserializer).is_err()
}

/// Redact credential fields in unparsed provider text. A number at the end of
/// a truncated fragment is not a complete value, even if JSON accepts it.
pub fn redact_unparsed_credential_json(text: &mut String, input_truncated: bool) -> usize {
    static LITERAL_LIST: std::sync::LazyLock<Regex> = std::sync::LazyLock::new(|| {
        Regex::new(r#"\A\[(?:[ \t,]|\r?\n(?: *[0-9]+\t)?|"[a-zA-Z0-9_.-]*")*\];[ \t]*(?:\r?\n|\z)"#)
            .expect("literal list boundary")
    });

    if unparsed_credential_json(text).is_none() {
        return 0;
    }
    let mut rendered = String::with_capacity(text.len());
    let mut cursor = 0;
    let mut count = 0;
    while let Some((offset, key)) = unparsed_credential_json(&text[cursor..]) {
        let offset = cursor + offset;
        rendered.push_str(&text[cursor..offset]);
        if let Some(key) = key {
            // A previous pass may have replaced a scalar with a bare marker.
            // Only a complete, standalone marker can end this field.
            let tail = &text[offset..];
            if tail.starts_with(MARKER_PREFIX)
                && let Some(end) = tail.find(']')
            {
                let (marker, rest) = tail.split_at(end + 1);
                if (rest.is_empty() || rest.starts_with([',', '}', ']', '\r', '\n']))
                    && (is_exact_opaque_reference(marker) || is_display_marker(marker))
                {
                    rendered.push_str(marker);
                    cursor = offset + marker.len();
                    continue;
                }
            }
            // Decode one complete field, not the surrounding prose or
            // later text blocks. Its original key supplies the policy context.
            let mut stream =
                serde_json::Deserializer::from_str(&text[offset..]).into_iter::<Value>();
            if let Some(Ok(mut value)) = stream.next() {
                let end = offset + stream.byte_offset();
                if input_truncated && end == text.len() && value.is_number() {
                    rendered.push_str("[REDACTED:UNPARSED_JSON]");
                    cursor = end;
                    count += 1;
                    continue;
                }
                let redacted = redact_credentials_in_json_field(&mut value, key)
                    + redact_credentials_in_json_with_embedded_json(&mut value);
                if redacted == 0 && !has_ambiguous_json_keys(&text[offset..end]) {
                    rendered.push_str(&text[offset..end]);
                } else {
                    rendered.push_str(&value.to_string());
                    // Discarding ambiguous source fields is a conservative
                    // redaction even when the surviving value is harmless.
                    count += redacted.max(1);
                }
                cursor = end;
                continue;
            }
        }
        // Numbered source and trailing commas can invalidate an otherwise
        // delimited array. Withhold the entire literal, but resume scanning
        // after an unambiguous statement boundary. Never guess at nested,
        // escaped, or incomplete values.
        if key.is_some()
            && text[offset..].starts_with('[')
            && text[..offset].trim_end().ends_with('=')
            && let Some(list) = LITERAL_LIST.find(&text[offset..])
        {
            rendered.push_str("[REDACTED:SECRET_ASSIGNMENT]\n");
            cursor = offset + list.end();
            count += 1;
            continue;
        }
        rendered.push_str(
            "[REDACTED:UNPARSED_JSON] [remaining output withheld: unparsed sensitive content]",
        );
        cursor = text.len();
        count += 1;
        break;
    }
    rendered.push_str(&text[cursor..]);
    if count > 0 {
        *text = rendered;
    }
    count
}

/// Apply the non-owning display boundary to every string nested in a JSON
/// value. Callback metadata is extensible, so sanitizing only the top-level
/// output would leave status/fields usable as a raw secret lane. Object keys
/// provide an additional provider-neutral signal for structured credentials;
/// low-confidence keys such as pagination/revision tokens are deliberately
/// excluded to avoid turning ordinary cursors into secrets.
pub fn redact_credentials_in_json(value: &mut Value) -> usize {
    redact_json_value(value, None)
}

/// Redact provider-owned JSON that may contain JSON-encoded upstream errors.
/// Ordinary protocol fields use `redact_credentials_in_json`, which deliberately
/// does not reinterpret strings such as function arguments.
pub fn redact_credentials_in_json_with_embedded_json(value: &mut Value) -> usize {
    fn redact_embedded(value: &mut Value, depth: usize) -> usize {
        match value {
            Value::String(text) => {
                let input = text.trim();
                if input.starts_with(['{', '[', '"'])
                    && let Ok(mut embedded) = serde_json::from_str::<Value>(input)
                {
                    if depth >= 16 {
                        *text = "[REDACTED: embedded JSON nesting limit]".to_string();
                        return 1;
                    }
                    let count = redact_embedded(&mut embedded, depth + 1)
                        + redact_credentials_in_json(&mut embedded);
                    let ambiguous = count == 0 && has_ambiguous_json_keys(input);
                    if count > 0 || ambiguous {
                        *text = embedded.to_string();
                    }
                    // Propagate ambiguity so an enclosing JSON string cannot
                    // restore the discarded raw fields.
                    return count + usize::from(ambiguous);
                }
                redact_unparsed_credential_json(text, false)
            }
            Value::Array(values) => values
                .iter_mut()
                .map(|value| redact_embedded(value, depth.saturating_add(1)))
                .sum(),
            Value::Object(values) => {
                let mut count = 0;
                let mut renamed = Vec::new();
                for (key, value) in values.iter_mut() {
                    count += redact_embedded(value, depth.saturating_add(1));
                    let (safe_key, redactions) = redact_credentials_for_display(key);
                    count += redactions;
                    if redactions > 0 {
                        renamed.push((key.clone(), safe_key));
                    }
                }
                // Avoid rescanning earlier collisions for every provider key.
                let mut suffix = 2;
                for (key, safe_key) in renamed {
                    let value = values.remove(&key).expect("JSON key exists");
                    let mut unique_key = safe_key.clone();
                    while values.contains_key(&unique_key) {
                        unique_key = format!("{safe_key} [{suffix}]");
                        suffix += 1;
                    }
                    values.insert(unique_key, value);
                }
                count
            }
            Value::Null | Value::Bool(_) | Value::Number(_) => 0,
        }
    }

    redact_embedded(value, 0) + redact_credentials_in_json(value)
}

/// Redact one structured field while retaining its key-aware fallback. This
/// is used by protocol boundaries that walk a message graph themselves (for
/// example, to skip an already-normalized nested tool-argument document).
pub fn redact_credentials_in_json_field(value: &mut Value, key: &str) -> usize {
    redact_json_value(value, Some(key))
}

fn redact_json_value(value: &mut Value, object_key: Option<&str>) -> usize {
    match value {
        Value::String(text) => {
            let (redacted, mut count) = redact_credentials_for_display(text);
            // A generic JSON boundary must not parse protocol-specific
            // `function.arguments`, but it still has to redact credential
            // syntax contained in that string.  The assistant-message
            // boundary parses valid tool arguments separately; this fallback
            // only performs display redaction and never rewrites JSON inside a
            // string.
            if let Some(replacement) =
                object_key.and_then(|key| credential_json_field_redaction(key, text))
            {
                *text = replacement.to_string();
                count = count.max(1);
            } else if count > 0 {
                *text = redacted;
            }
            count
        }
        Value::Array(values) => values
            .iter_mut()
            .map(|value| redact_json_value(value, object_key))
            .sum(),
        Value::Object(values) => {
            let mut count = 0;
            let inherited =
                object_key.filter(|key| json_field_contains_unconditional_credentials(key));
            for (key, child) in values.iter_mut() {
                count += redact_json_value(child, inherited.or(Some(key)));
            }
            count
        }
        Value::Number(number) => {
            if object_key.is_some_and(|key| {
                credential_json_field_redaction(key, &number.to_string()).is_some()
            }) {
                *value = Value::String(DISPLAY_SECRET_FIELD_MARKER.to_string());
                1
            } else {
                0
            }
        }
        Value::Null | Value::Bool(_) => 0,
    }
}

fn is_high_confidence_secret_key(key: Option<&str>, value: &str) -> bool {
    let Some(key) = key else {
        return false;
    };
    let normalized = normalize_json_key(key);
    // Internal artifact ownership fields are reserved protocol metadata. They
    // are exempt only when a canonical tool-message boundary has validated
    // them; any nested/invalid occurrence must be treated as sensitive data,
    // rather than becoming a bypass merely because the key is implementation
    // specific.
    if matches!(
        normalized.as_str(),
        "_astra_tool_result_run_id" | "_astra_tool_result_artifact"
    ) {
        return true;
    }
    if normalized.is_empty() || is_metadata_key(&normalized) {
        return false;
    }
    if normalized == "token" {
        return credential_value_shape(value);
    }
    if matches!(
        normalized.as_str(),
        "api_key"
            | "apikey"
            | "access_key"
            | "access_token"
            | "auth_token"
            | "authorization"
            | "password"
            | "passwd"
            | "secret"
            | "secret_key"
            | "secret_access_key"
            | "client_secret"
            | "private_key"
            | "refresh_token"
            | "id_token"
            | "bearer_token"
            | "credential"
    ) {
        return true;
    }

    // `credentials` is also a typed policy-state field in runtime
    // environment advertisements.  Only the finite, serde-stable enum
    // values are exempt.  Shape heuristics are intentionally not used here:
    // short or punctuation-bearing secrets are still secrets, and a generic
    // JSON boundary must fail closed for every value outside the protocol
    // enum.
    if normalized == "credentials" {
        return !matches!(value, "disabled" | "user_approved" | "scoped_injection");
    }

    // Prefixes such as `x-` and `provider-` are common in transport
    // metadata.  Treat only the explicit API-key family as authoritative;
    // arbitrary `*_key` names are ordinary domain data surprisingly often.
    if normalized.ends_with("_api_key") || normalized.ends_with("_access_key") {
        return true;
    }

    // Keep the heuristic bounded.  A name containing these words is not
    // enough by itself (`secret_name`, `credential_id`); require a plausible
    // opaque value after excluding metadata qualifiers.  Likewise, generic
    // `*_token` fields include design/pagination tokens and need shape
    // evidence plus a credential-oriented prefix.
    if normalized.contains("secret") || normalized.contains("credential") {
        return credential_value_shape(value);
    }
    if normalized.ends_with("_token") {
        let prefix = normalized.trim_end_matches("_token");
        let credential_prefix = [
            "access", "auth", "bearer", "client", "csrf", "id", "oauth", "refresh", "service",
            "session", "api", "hf",
        ];
        return credential_prefix
            .iter()
            .any(|candidate| prefix == *candidate || prefix.ends_with(&format!("_{candidate}")))
            && credential_value_shape(value);
    }
    false
}

fn is_metadata_key(normalized: &str) -> bool {
    [
        "_id",
        "_name",
        "_version",
        "_path",
        "_type",
        "_reference",
        "_ref",
        "_label",
        "_description",
        "_url",
    ]
    .iter()
    .any(|suffix| normalized.ends_with(suffix))
        || normalized.starts_with("page_")
        || normalized.starts_with("cursor_")
        || normalized.starts_with("revision_")
        || normalized.starts_with("continuation_")
        || normalized.starts_with("offset_")
        || matches!(
            normalized,
            "page" | "cursor" | "revision" | "continuation" | "offset"
        )
}

fn normalize_json_key(key: &str) -> String {
    let mut normalized = String::with_capacity(key.len() + 4);
    let mut previous_was_lower_or_digit = false;
    for ch in key.trim().chars() {
        if ch.is_ascii_uppercase() && previous_was_lower_or_digit {
            normalized.push('_');
        }
        if ch == '-' || ch == ' ' {
            normalized.push('_');
            previous_was_lower_or_digit = false;
        } else {
            normalized.push(ch.to_ascii_lowercase());
            previous_was_lower_or_digit = ch.is_ascii_lowercase() || ch.is_ascii_digit();
        }
    }
    normalized
}

fn credential_value_shape(value: &str) -> bool {
    let value = value.trim();
    value.len() >= 20
        && value
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ".:/_+=-".contains(ch))
}

/// Redact a line window using the same source groups as a complete read.
/// Complete single-line credentials retain edit references; a group crossing
/// a line boundary or containing a PEM is represented by a display marker.
pub fn redact_line_window(raw: &str, start_line: usize, end_line: usize) -> String {
    redact_line_window_with_status(raw, start_line, end_line).0
}

/// Also report whether any source span in the selected lines was hidden.
/// Use the redactor's decision rather than looking for marker text in output.
pub fn redact_line_window_with_status(
    raw: &str,
    start_line: usize,
    end_line: usize,
) -> (String, bool) {
    let start_line = start_line.max(1);
    if end_line < start_line {
        return (String::new(), false);
    }
    let mut selected_start = None;
    let mut selected_end = 0;
    let mut offset = 0;
    for (index, segment) in raw.split_inclusive('\n').enumerate() {
        let line = index + 1;
        if line == start_line {
            selected_start = Some(offset);
        }
        offset += segment.len();
        if line >= start_line {
            selected_end = offset;
        }
        if line >= end_line {
            break;
        }
    }
    let Some(selected_start) = selected_start else {
        return (String::new(), false);
    };
    let mut groups = Vec::new();
    for_each_redaction_span(raw, false, false, |span| {
        if span.end > selected_start && span.start < selected_end {
            groups.push(span);
        }
        Ok(())
    })
    .expect("unbounded redaction scan");

    let mut output = Vec::new();
    let mut group_index = 0;
    let mut line_start = selected_start;
    for segment in raw[selected_start..selected_end].split_inclusive('\n') {
        let line = segment
            .strip_suffix('\n')
            .map_or(segment, |line| line.strip_suffix('\r').unwrap_or(line));
        let line_end = line_start + line.len();
        let segment_end = line_start + segment.len();
        while group_index < groups.len() && groups[group_index].end <= line_start {
            group_index += 1;
        }
        let mut last = group_index;
        while last < groups.len() && groups[last].start < segment_end {
            last += 1;
        }
        let relevant = &groups[group_index..last];
        if let Some(span) = relevant.iter().find(|span| {
            span.label == "PRIVATE_KEY"
                || !span.editable
                || span.start < line_start
                || span.end > line_end
        }) {
            output.push(format!("{MARKER_PREFIX}{}]", span.label));
        } else {
            let mut rendered = String::new();
            let mut cursor = line_start;
            for span in relevant {
                rendered.push_str(&raw[cursor..span.start]);
                rendered.push_str(&marker(span.label, &raw[span.start..span.end]));
                cursor = span.end;
            }
            rendered.push_str(&raw[cursor..line_end]);
            output.push(rendered);
        }
        line_start = segment_end;
    }
    (output.join("\n"), !groups.is_empty())
}

/// Truncate already-redacted text without cutting through an executor marker.
/// Raw credentials must be removed before this function is called; its second
/// invariant is preserving a complete edit anchor for the bytes that remain.
pub fn truncate_redacted_output(mut output: String, max_bytes: usize) -> String {
    if output.len() <= max_bytes {
        return output;
    }
    let end = output.floor_char_boundary(max_bytes);
    let mut cut = output[..end]
        .rfind('\n')
        .filter(|&pos| pos > end / 2)
        .map(|pos| pos + 1)
        .unwrap_or(end);
    for (start, end) in redaction_marker_ranges(&output) {
        if start < cut && cut < end {
            cut = start;
        }
    }
    output.truncate(cut);
    output.push_str("\n[truncated]");
    output
}

/// Truncate a presentation string using head+tail semantics while treating
/// both edit-capable and display-only redaction markers as atomic spans.
/// This is used by bounded transports (RPC/run_script): a marker split at a
/// window boundary is not a useful reference and can also re-expose a secret
/// fragment on the next page.
pub fn truncate_redacted_head_tail(output: &str, max_bytes: usize) -> String {
    if output.len() <= max_bytes {
        return output.to_string();
    }
    if max_bytes == 0 {
        return format!(
            "... [OUTPUT TRUNCATED — {} bytes omitted out of {} total] ...",
            output.len(),
            output.len()
        );
    }

    let head_target = (max_bytes as f64 * 0.4) as usize;
    let tail_target = max_bytes.saturating_sub(head_target);
    let mut head_end = output.floor_char_boundary(head_target);
    let mut tail_start = output.ceil_char_boundary(output.len().saturating_sub(tail_target));
    let ranges = redaction_marker_ranges(output);

    // Expand a boundary to include a marker when that does not overlap the
    // opposite side; otherwise drop the partial marker rather than emitting a
    // fragment.  The result may use slightly fewer than `max_bytes`, which is
    // preferable to breaking the transport/edit contract.
    for (start, end) in &ranges {
        if *start < head_end && head_end < *end {
            if *end <= tail_start {
                head_end = *end;
            } else {
                head_end = *start;
            }
        }
        if *start < tail_start && tail_start < *end {
            if head_end <= *start {
                tail_start = *start;
            } else {
                tail_start = *end;
            }
        }
    }
    if head_end > tail_start {
        tail_start = head_end;
    }

    let head = &output[..head_end];
    let tail = &output[tail_start..];
    let omitted = output.len().saturating_sub(head.len() + tail.len());
    format!(
        "{head}\n\n... [OUTPUT TRUNCATED — {omitted} bytes omitted out of {} total] ...\n\n{tail}",
        output.len()
    )
}

/// Return non-overlapping slices within hard byte and character limits.
/// Shrink at marker boundaries so the caller can reserve an exact omission notice.
pub fn bounded_redacted_ends(text: &str, chars: usize, bytes: usize) -> (&str, &str) {
    let mut left = text.floor_char_boundary((bytes / 2).min(text.len()));
    left = text[..left]
        .char_indices()
        .nth(chars / 2)
        .map_or(left, |(i, _)| i);
    let mut right = text.ceil_char_boundary(text.len().saturating_sub(bytes - bytes / 2));
    right = text[right..]
        .char_indices()
        .rev()
        .nth(chars - chars / 2)
        .map_or(right, |(i, ch)| right + i + ch.len_utf8())
        .max(left);
    for (start, end) in redaction_marker_ranges(text) {
        if start < left && left < end {
            left = start;
        }
        if start < right && right < end {
            right = end;
        }
    }
    (&text[..left], &text[right..])
}

/// Character-budget counterpart used by the model-message boundary.  Rust's
/// string slices are byte-indexed, while the model contract is expressed in
/// characters; keep the same atomic-marker rules without turning a CJK/emoji
/// boundary into a byte overrun.
pub fn truncate_redacted_head_tail_chars(output: &str, max_chars: usize) -> String {
    truncate_redacted_head_tail_chars_with_marker(output, max_chars).0
}

/// Return the byte span inserted by this renderer. Consumers can distinguish
/// the omission notice from identical text in a user log without parsing it.
pub fn truncate_redacted_head_tail_chars_with_marker(
    output: &str,
    max_chars: usize,
) -> (String, Option<std::ops::Range<usize>>) {
    let total_chars = output.chars().count();
    if total_chars <= max_chars {
        return (output.to_string(), None);
    }
    if max_chars == 0 {
        let marker = "[… truncated output …]";
        return (marker.to_string(), Some(0..marker.len()));
    }
    let head_chars = max_chars * 2 / 5;
    let tail_chars = max_chars.saturating_sub(head_chars);
    let mut head_end = output
        .char_indices()
        .nth(head_chars)
        .map(|(index, _)| index)
        .unwrap_or(output.len());
    let tail_start_char = total_chars.saturating_sub(tail_chars);
    let mut tail_start = output
        .char_indices()
        .nth(tail_start_char)
        .map(|(index, _)| index)
        .unwrap_or(output.len());
    for (start, end) in redaction_marker_ranges(output) {
        if start < head_end && head_end < end {
            if end <= tail_start {
                head_end = end;
            } else {
                head_end = start;
            }
        }
        if start < tail_start && tail_start < end {
            if head_end <= start {
                tail_start = start;
            } else {
                tail_start = end;
            }
        }
    }
    if head_end > tail_start {
        tail_start = head_end;
    }
    let head = &output[..head_end];
    let tail = &output[tail_start..];
    let omitted = total_chars.saturating_sub(head.chars().count() + tail.chars().count());
    let rendered = format!("{head}\n\n[… truncated {omitted} characters …]\n\n{tail}");
    let marker = head.len()..rendered.len() - tail.len();
    (rendered, Some(marker))
}

/// Return a bounded window from a non-owning presentation stream.
///
/// The input is redacted before offsets are interpreted.  This is important
/// for restored/background/RPC output: an offset copied from a raw stream can
/// otherwise land in the middle of a credential and make the remaining bytes
/// unrecognisable to the matcher.  A window never contains a partial redaction
/// marker.  Offsets and totals in the return value are in the safe view.
pub fn redacted_output_window(
    raw: &str,
    offset: usize,
    max_bytes: usize,
) -> (String, usize, usize, usize) {
    let (safe, _) = redact_credentials_for_display(raw);
    SafeOutputProjection::new(safe).window(offset, max_bytes)
}

/// A reusable, display-safe presentation view.
///
/// The projection owns only redacted text and precomputes its marker spans and
/// line count. Consumers that page a large artifact can therefore reuse one
/// immutable view instead of rescanning and copying the complete string for
/// every window. Raw credential bytes never enter this type.
#[derive(Clone, Debug)]
pub struct SafeOutputProjection {
    text: Arc<str>,
    marker_ranges: Arc<Vec<(usize, usize)>>,
    total_lines: usize,
}

impl SafeOutputProjection {
    pub fn new(text: String) -> Self {
        Self::try_new_bounded(text, usize::MAX).expect("unbounded projection")
    }

    /// Bound both the safe text and its marker index before caching or paging.
    pub fn try_new_bounded(text: String, max_heap_bytes: usize) -> Result<Self, &'static str> {
        let max_markers = max_heap_bytes
            .checked_sub(text.len())
            .ok_or("Safe output projection exceeds the bounded display limit.")?
            / std::mem::size_of::<(usize, usize)>();
        let ranges = redaction_marker_ranges_bounded(&text, max_markers)?;
        let total_lines = text.lines().count();
        Ok(Self {
            text: Arc::<str>::from(text),
            marker_ranges: Arc::new(ranges),
            total_lines,
        })
    }

    pub fn text(&self) -> &str {
        &self.text
    }

    pub fn total_bytes(&self) -> usize {
        self.text.len()
    }

    pub fn heap_bytes(&self) -> usize {
        self.text.len().saturating_add(
            self.marker_ranges
                .capacity()
                .saturating_mul(std::mem::size_of::<(usize, usize)>()),
        )
    }

    pub fn total_lines(&self) -> usize {
        self.total_lines
    }

    pub fn window(&self, offset: usize, max_bytes: usize) -> (String, usize, usize, usize) {
        let safe = self.text();
        let total_bytes = safe.len();
        if max_bytes == 0 || safe.is_empty() {
            let start = offset.min(total_bytes);
            return (String::new(), start, total_bytes, self.total_lines);
        }

        // A tiny page can skip one marker and land in the next adjacent
        // marker; normalize repeatedly so no page ever returns a partial
        // marker.
        let mut start = safe.ceil_char_boundary(offset.min(total_bytes));
        loop {
            if let Some((_, marker_end)) = self
                .marker_ranges
                .iter()
                .find(|(marker_start, marker_end)| *marker_start < start && start < *marker_end)
            {
                start = *marker_end;
                continue;
            }
            if start >= total_bytes {
                return (String::new(), total_bytes, total_bytes, self.total_lines);
            }

            let mut end =
                safe.floor_char_boundary(start.saturating_add(max_bytes).min(total_bytes));
            if let Some((marker_start, marker_end)) = self
                .marker_ranges
                .iter()
                .find(|(marker_start, marker_end)| *marker_start < end && end < *marker_end)
            {
                if *marker_start <= start {
                    start = *marker_end;
                    continue;
                }
                end = *marker_start;
            }
            if end < start {
                end = start;
            }
            return (
                safe[start..end].to_string(),
                end,
                total_bytes,
                self.total_lines,
            );
        }
    }
}

/// Window an already display-safe string.  Callers that own a cached safe
/// projection can avoid rescanning the same artifact on every page while
/// preserving the exact marker/offset contract of [`redacted_output_window`].
pub fn safe_output_window(
    safe: &str,
    offset: usize,
    max_bytes: usize,
) -> (String, usize, usize, usize) {
    SafeOutputProjection::new(safe.to_string()).window(offset, max_bytes)
}

/// Return a display-safe tail without cutting through a redaction marker.
/// This is used for compact local-agent summaries where a head+tail window
/// would change the established tail-only UX.
pub fn redacted_output_tail_chars(raw: &str, max_chars: usize) -> String {
    let (safe, _) = redact_credentials_for_display(raw);
    let total_chars = safe.chars().count();
    if total_chars <= max_chars {
        return safe;
    }
    let mut start = safe
        .char_indices()
        .nth(total_chars.saturating_sub(max_chars))
        .map(|(index, _)| index)
        .unwrap_or(0);
    for (marker_start, marker_end) in redaction_marker_ranges(&safe) {
        if marker_start < start && start < marker_end {
            start = marker_end;
            break;
        }
    }
    safe[start..].to_string()
}

fn redaction_marker_ranges(text: &str) -> Vec<(usize, usize)> {
    redaction_marker_ranges_bounded(text, usize::MAX).expect("unbounded marker index")
}

fn redaction_marker_ranges_bounded(
    text: &str,
    max_markers: usize,
) -> Result<Vec<(usize, usize)>, &'static str> {
    let mut ranges = Vec::<(usize, usize)>::new();
    let mut opaque = marker_regex().find_iter(text).peekable();
    let mut display = display_marker_regex().find_iter(text).peekable();
    loop {
        let marker = match (opaque.peek(), display.peek()) {
            (Some(a), Some(b)) if a.start() <= b.start() => opaque.next(),
            (Some(_), Some(_)) => display.next(),
            (Some(_), None) => opaque.next(),
            (None, Some(_)) => display.next(),
            (None, None) => break,
        }
        .expect("peeked marker");
        if let Some((_, end)) = ranges.last_mut()
            && marker.start() <= *end
        {
            *end = (*end).max(marker.end());
            continue;
        }
        if ranges.len() == max_markers {
            return Err("Safe output projection exceeds the bounded display limit.");
        }
        if ranges.len() == ranges.capacity() {
            let desired = ranges.capacity().saturating_mul(2).max(1).min(max_markers);
            ranges.reserve_exact(desired - ranges.len());
            if ranges.capacity() > max_markers {
                return Err("Safe output projection exceeds the bounded display limit.");
            }
        }
        ranges.push((marker.start(), marker.end()));
    }
    Ok(ranges)
}

struct RedactionEnvelopeIndex(Vec<(usize, usize)>);

impl RedactionEnvelopeIndex {
    fn contains(&self, start: usize, end: usize) -> bool {
        let index = self
            .0
            .partition_point(|(marker_start, _)| *marker_start <= start);
        index > 0 && self.0[index - 1].1 >= end
    }
}

fn is_display_marker(marker: &str) -> bool {
    marker
        .strip_prefix(MARKER_PREFIX)
        .and_then(|value| value.strip_suffix(']'))
        .is_some_and(|label| {
            label == "PRIVATE_KEY"
                || credential_patterns()
                    .iter()
                    .any(|pattern| pattern.label == label)
        })
}

fn redaction_envelope_index(text: &str) -> RedactionEnvelopeIndex {
    if !text.contains(MARKER_PREFIX) {
        return RedactionEnvelopeIndex(Vec::new());
    }
    let mut ranges: Vec<_> = marker_regex()
        .find_iter(text)
        .filter(|marker| opaque_reference(marker.as_str()))
        .chain(
            display_marker_regex()
                .find_iter(text)
                .filter(|marker| is_display_marker(marker.as_str())),
        )
        .map(|marker| (marker.start(), marker.end()))
        .collect();
    ranges.sort_unstable_by_key(|&(start, _)| start);
    // Keep the largest end of a single preceding envelope; merging adjacent
    // ranges would incorrectly exempt a secret spanning two separate markers.
    let mut max_end = 0;
    for (_, end) in &mut ranges {
        max_end = max_end.max(*end);
        *end = max_end;
    }
    RedactionEnvelopeIndex(ranges)
}

// Transport preserves a constrained, non-secret envelope without asserting
// authenticity. Only the original executor may authenticate and resolve it.
fn opaque_reference(marker: &str) -> bool {
    let Some(captures) = marker_regex().captures(marker) else {
        return false;
    };
    let Some(label) = captures.get(1) else {
        return false;
    };
    captures.get(4).is_some()
        && (label.as_str() == "K1"
            || credential_patterns()
                .iter()
                .any(|pattern| marker_label_code(pattern.label) == Some(label.as_str())))
}

fn trusted_marker(marker: &str) -> bool {
    let Some(captures) = marker_regex().captures(marker) else {
        return false;
    };
    let (Some(label), Some(nonce), Some(issuer_mac)) =
        (captures.get(1), captures.get(2), captures.get(4))
    else {
        // Legacy markers bind their MAC to the raw value and therefore cannot
        // authenticate themselves at a non-owning display boundary. They are
        // still resolved below when the owner supplies the raw source.
        return false;
    };
    // Authentication is process-local. Presentation separately preserves
    // constrained opaque envelopes, without granting edit authority.
    marker_issuer_matches(label.as_str(), nonce.as_str(), issuer_mac.as_str())
}

fn is_exact_opaque_reference(text: &str) -> bool {
    let trimmed = text.trim();
    let Some(matched) = marker_regex().find(trimmed) else {
        return false;
    };
    matched.start() == 0 && matched.end() == trimmed.len() && opaque_reference(matched.as_str())
}

/// Return `(trusted_executor_marker, any_marker)` for presentation notes.
/// A complete marker from another executor remains opaque transport text but
/// is intentionally not treated as locally editable.
pub fn redaction_marker_status(text: &str) -> (bool, bool) {
    let trusted = marker_regex()
        .find_iter(text)
        .any(|marker| trusted_marker(marker.as_str()));
    let any = marker_regex().is_match(text) || display_marker_regex().is_match(text);
    (trusted, any)
}

fn marker_label_code(label: &str) -> Option<&'static str> {
    match label {
        "PRIVATE_KEY" => Some("K1"),
        "AWS_ACCESS_KEY" => Some("C1"),
        "AWS_SECRET_KEY" => Some("C2"),
        "GITHUB_TOKEN" => Some("C3"),
        "HUGGINGFACE_TOKEN" => Some("C8"),
        "BEARER_TOKEN" => Some("C4"),
        "CONNECTION_CREDENTIAL" => Some("C5"),
        "SECRET_ASSIGNMENT" => Some("C6"),
        "TOKEN_ARGUMENT" => Some("C7"),
        "OPENAI_TOKEN" => Some("C9"),
        "ANTHROPIC_TOKEN" => Some("C10"),
        "SLACK_TOKEN" => Some("C11"),
        "GITLAB_TOKEN" => Some("C12"),
        "HTTP_BASIC_AUTH" => Some("C13"),
        "PASSWORD_ARGUMENT" => Some("C14"),
        _ => None,
    }
}

fn marker_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        // Parse the short-lived three-field shape only so it can be
        // recognized and rejected safely during a rolling upgrade. New
        // markers always include the fourth issuer MAC; callers must not
        // treat the legacy shape as an authenticated capability.
        Regex::new(
            r"\[REDACTED:([A-Z][A-Z0-9_]*):([0-9a-f]{32}):([0-9a-f]{32})(?::([0-9a-f]{32}))?\]",
        )
        .expect("redaction marker regex")
    })
}

fn display_marker_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"\[REDACTED:[A-Z][A-Z0-9_]*\]").expect("display redaction marker regex")
    })
}

pub fn reject_redaction_markers_in_replacement(replacement: &str) -> Result<(), String> {
    if replacement.contains(MARKER_PREFIX)
        || marker_regex().is_match(replacement)
        || display_marker_regex().is_match(replacement)
    {
        return Err(
            "Error: replacement text must not contain a redaction reference marker. Use ordinary non-secret text instead."
                .to_string(),
        );
    }
    Ok(())
}

fn digest_hex(tag: &[u8], label: &str, nonce: &str, value: Option<&str>) -> String {
    let mut mac = Sha256::new();
    mac.update(tag);
    mac.update(reference_key());
    mac.update(label.as_bytes());
    mac.update(nonce.as_bytes());
    if let Some(value) = value {
        mac.update(value.as_bytes());
    }
    mac.finalize()
        .iter()
        .take(16)
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>()
}

fn marker_value_mac(label: &str, nonce: &str, value: &str) -> String {
    digest_hex(
        b"astra-redaction-reference-v1-value",
        label,
        nonce,
        Some(value),
    )
}

fn marker_issuer_mac(label: &str, nonce: &str) -> String {
    digest_hex(b"astra-redaction-reference-v1-issuer", label, nonce, None)
}

fn marker_mac_matches(label: &str, nonce: &str, value: &str, expected: &str) -> bool {
    marker_value_mac(label, nonce, value) == expected
}

fn marker_issuer_matches(label: &str, nonce: &str, expected: &str) -> bool {
    marker_issuer_mac(label, nonce) == expected
}

/// Resolve an old-text anchor containing redaction markers against raw content.
///
/// `Ok(None)` means the anchor contains no supported marker and should be
/// handled by ordinary exact/fuzzy matching.  A marker-bearing anchor only
/// succeeds when its complete non-secret context and every opaque reference match
/// exactly one raw span.  Ambiguous, malformed, or forged references fail
/// closed with a safe error and never return credential bytes in the message.
pub fn resolve_redacted_anchor(
    content: &str,
    anchor: &str,
    replace_all: bool,
) -> Result<Option<String>, String> {
    if !anchor.contains(MARKER_PREFIX) {
        return Ok(None);
    }
    if replace_all {
        return Err(REDACTION_REFERENCE_ERROR.to_string());
    }

    struct ReferenceCandidates<'a> {
        spans: Vec<(usize, usize)>,
        values: Vec<&'a str>,
    }

    let mut resolved = String::new();
    let mut cursor = 0usize;
    let mut marker_ranges = Vec::new();
    let mut source_matches: HashMap<&str, ReferenceCandidates<'_>> = HashMap::new();
    let mut canonical_spans = None;
    for matched in marker_regex().captures_iter(anchor) {
        let whole = matched
            .get(0)
            .expect("marker capture must contain whole match");
        let label = matched
            .get(1)
            .map(|value| value.as_str())
            .unwrap_or_default();
        let nonce = matched
            .get(2)
            .map(|value| value.as_str())
            .unwrap_or_default();
        let mac = matched
            .get(3)
            .map(|value| value.as_str())
            .unwrap_or_default();
        let Some(issuer_mac) = matched.get(4).map(|value| value.as_str()) else {
            // Three-field markers predate the issuer MAC and cannot prove
            // provenance at an edit/display boundary.  Keeping their legacy
            // value-MAC resolver alive would turn persisted or forged model
            // text into a bearer edit capability across rolling upgrades.
            return Err(REDACTION_REFERENCE_ERROR.to_string());
        };
        if !marker_issuer_matches(label, nonce, issuer_mac) {
            return Err(REDACTION_REFERENCE_ERROR.to_string());
        }
        let groups = canonical_spans.get_or_insert_with(|| {
            let mut groups = Vec::new();
            for_each_redaction_span(content, false, false, |span| {
                groups.push(span);
                Ok(())
            })
            .expect("unbounded redaction scan");
            groups
        });
        let candidates = source_matches.entry(label).or_insert_with(|| {
            let spans: Vec<_> = groups
                .iter()
                .filter(|span| span.editable && marker_label_code(span.label) == Some(label))
                .map(|span| (span.start, span.end))
                .collect();
            let mut seen = HashSet::new();
            let values = spans
                .iter()
                .map(|&(start, end)| &content[start..end])
                .filter(|value| seen.insert(*value))
                .collect();
            ReferenceCandidates { spans, values }
        });
        let Some(value) = candidates
            .values
            .iter()
            .copied()
            .find(|value| marker_mac_matches(label, nonce, value, mac))
        else {
            return Err(REDACTION_REFERENCE_ERROR.to_string());
        };
        append_safe_projection(&mut resolved, &anchor[cursor..whole.start()], content.len())
            .map_err(|_| REDACTION_REFERENCE_ERROR.to_string())?;
        let start = resolved.len();
        append_safe_projection(&mut resolved, value, content.len())
            .map_err(|_| REDACTION_REFERENCE_ERROR.to_string())?;
        marker_ranges.push((label, start, resolved.len()));
        cursor = whole.end();
    }

    if marker_ranges.is_empty() {
        return Err(REDACTION_REFERENCE_ERROR.to_string());
    }
    append_safe_projection(&mut resolved, &anchor[cursor..], content.len())
        .map_err(|_| REDACTION_REFERENCE_ERROR.to_string())?;
    let Some(start) = content.find(resolved.as_str()) else {
        return Err(REDACTION_REFERENCE_ERROR.to_string());
    };
    // The editor consumes the returned raw anchor using ordinary substring
    // replacement. Reject any other raw occurrence, even a noncanonical or
    // overlapping one that did not qualify as a redacted candidate.
    if crate::first_two_match_positions(content, &resolved).is_some() {
        return Err(REDACTION_REFERENCE_ERROR.to_string());
    }
    for (label, relative_start, relative_end) in marker_ranges {
        let range = (start + relative_start, start + relative_end);
        if !source_matches
            .get(label)
            .is_some_and(|candidates| candidates.spans.binary_search(&range).is_ok())
        {
            return Err(REDACTION_REFERENCE_ERROR.to_string());
        }
    }
    Ok(Some(resolved))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn url_authorities_remain_private_until_complete_and_public_hosts_stay_visible() {
        for authority in [
            "alice:secretvalue@host",
            ":secretvalue@host",
            "alice:part:secretvalue@host",
            "secretvalue@host",
            "alice@secretvalue@host",
            "alice:secret%40value@host",
        ] {
            let prefix = "https://";
            let raw = format!("{prefix}{authority}/path\n");
            for end in prefix.len() + 1..=raw.len() {
                let safe = redact_credentials_for_display_streaming(&raw[..end], usize::MAX)
                    .unwrap()
                    .0;
                assert!(
                    safe.starts_with("https[REDACTED:"),
                    "authority leaked at {end}: {safe:?}"
                );
            }
            let settled = redact_credentials_for_display(&raw).0;
            assert!(!settled.contains("secret"), "{settled}");
            let (editable, _) = redact_credentials_in_text(&raw);
            assert!(!editable.contains("secret"), "{editable}");
            assert_eq!(
                resolve_redacted_anchor(&raw, &editable, false).unwrap(),
                Some(raw)
            );
        }

        for url in [
            "http://127.0.0.1:3000\n",
            "https://example.test:8443/path@elsewhere",
            "https://example.test:8443?email=a@b",
            "https://example.test:8443#contact@host",
            "http://[::1]:3000 ",
        ] {
            assert_eq!(
                redact_credentials_for_display_streaming(url, usize::MAX)
                    .unwrap()
                    .0,
                url
            );
            assert_eq!(redact_credentials_for_display(url).0, url);
        }
        let pending = redact_credentials_for_display_streaming("http://localhost:3000", usize::MAX)
            .unwrap()
            .0;
        assert!(pending.contains("URL_AUTHORITY_PENDING"), "{pending}");
    }

    #[test]
    fn url_placeholder_exemptions_do_not_hide_other_userinfo() {
        for authority in [
            "user:secretvalue:<your-token>@host",
            "user@secretvalue:<your-token>@host",
            "secretvalue:<your-token>@host",
        ] {
            let raw = format!("https://{authority}/");
            let safe = redact_credentials_for_display(&raw).0;
            assert!(!safe.contains("secretvalue"), "{safe}");
            let safe_live = redact_credentials_for_display_streaming(&raw, usize::MAX)
                .unwrap()
                .0;
            let safe_editable = redact_credentials_in_text(&raw).0;
            assert!(!safe_live.contains("secretvalue"), "{safe_live}");
            assert!(!safe_editable.contains("secretvalue"), "{safe_editable}");
        }
        for url in [
            "https://<your-token>@host/",
            "https://<your-user>:<your-token>@host/",
            "https://:<your-token>@host/",
        ] {
            assert_eq!(redact_credentials_for_display(url).0, url);
        }
    }

    #[test]
    fn bearer_header_keeps_the_field_name_and_redacts_short_values() {
        for size in [12, 32, 40, 64] {
            let value = "x".repeat(size);
            let header = format!("Authorization: Bearer {value}");
            let (safe, count) = redact_credentials_for_display(&header);
            assert_eq!(count, 1);
            assert_eq!(safe, "Authorization: [REDACTED:BEARER_TOKEN]");
        }
        assert_eq!(redact_credentials_for_display("Bearer short").1, 0);
        assert_eq!(
            redact_credentials_for_display(&format!("Bearer {}", "x".repeat(40))).1,
            1
        );
    }

    #[test]
    fn streaming_display_conservatively_redacts_short_contextual_values() {
        for raw in [
            "password=short ",
            "AWS_SECRET_KEY=short ",
            "--token short ",
            "Bearer short ",
        ] {
            let (live, count) = redact_credentials_for_display_streaming(raw, usize::MAX).unwrap();
            assert!(count > 0 && !live.contains("short"), "{raw:?}: {live}");
        }
        let raw = "password=short ";
        assert_eq!(redact_credentials_for_display(raw).0, raw);
        for prompt in [
            "Confirm? ",
            "确认？ ",
            "Password: ",
            "Password:",
            "继续？",
            "running",
        ] {
            assert_eq!(
                redact_credentials_for_display_streaming(prompt, usize::MAX)
                    .unwrap()
                    .0,
                prompt
            );
        }
    }

    #[test]
    fn streaming_keeps_public_prefixes_visible_until_secret_bytes_arrive() {
        for prefix in ["-", "A", "g", "h", "AKIA", "ghp_", "hf_", "-----BEGIN"] {
            assert_eq!(
                redact_credentials_for_display_streaming(prefix, usize::MAX)
                    .unwrap()
                    .0,
                prefix
            );
        }
        for prefix in ["AKIA", "ghp_", "hf_"] {
            for end in 1..=prefix.len() {
                assert_eq!(
                    redact_credentials_for_display_streaming(&prefix[..end], usize::MAX)
                        .unwrap()
                        .0,
                    &prefix[..end]
                );
            }
            let secret = format!("{prefix}Z");
            assert!(
                !redact_credentials_for_display_streaming(&secret, usize::MAX)
                    .unwrap()
                    .0
                    .contains(&secret)
            );
        }
        let pem = "-----BEGIN PRIVATE KEY-----\nbody";
        for end in 1..="-----BEGIN".len() {
            assert_eq!(
                redact_credentials_for_display_streaming(&pem[..end], usize::MAX)
                    .unwrap()
                    .0,
                &pem[..end]
            );
        }
        assert!(
            !redact_credentials_for_display_streaming(pem, usize::MAX)
                .unwrap()
                .0
                .contains("body")
        );
    }

    #[test]
    fn streaming_display_never_exposes_known_secret_prefixes() {
        for (prefix, secret, suffix) in [
            ("password=", "zzzzzzzzzzzz", "\n"),
            (r#"{"accessToken":""#, "zzzzzzzzzzzz", r#""}"#),
            (r#"{\"accessKey\":\""#, "zzzzzzzzzzzz", r#"\"}"#),
            ("Bearer ", "zzzzzzzzzzzz", "\n"),
            ("AKIA", "ZZZZZZZZZZZZZZZZ", "\n"),
            ("ghp_", "zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz", "\n"),
            ("hf_", "zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz", "\n"),
            ("https://user:", "zzzzzzzz", "@example.test\n"),
            (
                "-----BEGIN PRIVATE KEY-----\n",
                "zzzzzzzz",
                "\n-----END PRIVATE KEY-----",
            ),
        ] {
            let text = format!("{prefix}{secret}{suffix}");
            for end in prefix.len() + 1..=text.len() {
                let preview = redact_credentials_for_display_streaming(&text[..end], usize::MAX)
                    .unwrap()
                    .0;
                assert!(
                    !preview.contains(&secret[..1]),
                    "secret prefix leaked at byte {end}: {preview:?}"
                );
            }
        }

        let overlapping = format!("password=fooBearer {}", "z".repeat(40));
        let preview = redact_credentials_for_display_streaming(&overlapping, usize::MAX)
            .unwrap()
            .0;
        assert!(
            !preview.contains("foo") && !preview.contains('z'),
            "{preview}"
        );
        let complete_token = format!("ghp_{}h", "a".repeat(35));
        let preview = redact_credentials_for_display_streaming(&complete_token, usize::MAX)
            .unwrap()
            .0;
        assert!(!preview.contains(&complete_token), "{preview}");
        for raw in ["prefixghp_z", "prefixAKIAZ", "prefixhf_z"] {
            let preview = redact_credentials_for_display_streaming(raw, usize::MAX)
                .unwrap()
                .0;
            assert!(
                !preview.ends_with('z') && !preview.ends_with('Z'),
                "{raw:?}: {preview:?}"
            );
        }
    }

    #[test]
    fn envelope_index_preserves_single_valid_marker_boundaries() {
        let text = format!(
            "[REDACTED:PRIVATE_KEY][REDACTED:GITHUB_TOKEN][REDACTED:UNKNOWN][REDACTED:C3:{0}:{0}:{0}][REDACTED:C3:{0}:{0}]",
            "a".repeat(32)
        );
        let index = redaction_envelope_index(&text);
        let markers: Vec<_> = display_marker_regex()
            .find_iter(&text)
            .chain(marker_regex().find_iter(&text))
            .collect();
        for marker in &markers {
            let valid = marker.as_str().contains("PRIVATE_KEY")
                || marker.as_str().contains("GITHUB_TOKEN")
                || (marker.as_str().starts_with("[REDACTED:C3:")
                    && marker.as_str().matches(':').count() == 4);
            assert_eq!(
                index.contains(marker.start(), marker.end()),
                valid,
                "{marker:?}"
            );
        }
        let first = &markers[0];
        let second = &markers[1];
        assert!(
            !index.contains(first.start(), second.end()),
            "adjacent markers are not one envelope"
        );
    }

    #[test]
    fn streaming_projection_rejects_expansion_over_budget() {
        let input = "password=z ".repeat(20);
        assert!(redact_credentials_for_display_streaming(&input, input.len()).is_err());
        let safe = "[REDACTED:GITHUB_TOKEN]".to_string();
        assert!(SafeOutputProjection::try_new_bounded(safe.clone(), safe.len()).is_err());
        let projection =
            SafeOutputProjection::try_new_bounded(safe.clone(), safe.len() + 64).unwrap();
        assert!(projection.heap_bytes() <= safe.len() + 64);
        assert_eq!(projection.text(), safe);
    }

    #[test]
    fn streaming_redacts_nested_contexts_at_every_chunk_boundary() {
        for prefix in [
            "Bearer xBearer ",
            "--token --token ",
            "password=password = ",
            "aws_secret_key=aws_secret_key = ",
        ] {
            let text = format!("{prefix}{} ", "z".repeat(48));
            for end in prefix.len() + 1..=text.len() {
                let preview = redact_credentials_for_display_streaming(&text[..end], usize::MAX)
                    .unwrap()
                    .0;
                assert!(!preview.contains('z'), "{prefix:?} byte {end}: {preview:?}");
            }
        }
        let text = "password=foo-----BEGIN PRIVATE";
        let preview = redact_credentials_for_display_streaming(text, usize::MAX)
            .unwrap()
            .0;
        assert!(!preview.contains("foo"), "{preview:?}");
    }

    #[test]
    fn streaming_nested_contexts_cover_long_values_and_whitespace() {
        for size in [319, 320, 321, 4096] {
            let value = "a".repeat(size);
            let whitespace = " ".repeat(size);
            for text in [
                format!("Bearer {value}Bearer{whitespace}zzzz"),
                format!("--token {value}--token{whitespace}zzzz"),
                format!("password={value}password{whitespace}={whitespace}zzzz"),
            ] {
                let preview = redact_credentials_for_display_streaming(&text, usize::MAX)
                    .unwrap()
                    .0;
                assert!(!preview.contains("zzzz"), "{size}: {preview:?}");
            }
        }
    }

    #[test]
    fn streaming_withholds_an_unfinished_url_authority() {
        let text = "https://alice:zzzz@example.test/path";
        for end in "https://a".len()..=text.len() {
            let preview = redact_credentials_for_display_streaming(&text[..end], usize::MAX)
                .unwrap()
                .0;
            assert!(!preview.contains("alice"), "byte {end}: {preview:?}");
            assert!(!preview.contains('z'), "byte {end}: {preview:?}");
        }
        let ordinary = "https://alice/path ";
        assert_eq!(
            redact_credentials_for_display_streaming(ordinary, usize::MAX)
                .unwrap()
                .0,
            ordinary
        );
    }

    #[test]
    fn bounded_settled_redaction_stops_before_projection_expansion() {
        let input = "password=abcdefghijkl ".repeat(100);
        assert!(redact_credentials_for_display_bounded(&input, input.len()).is_err());
        assert_eq!(
            redact_credentials_for_display_bounded(&input, input.len() * 3).unwrap(),
            redact_credentials_for_display(&input)
        );
        let adjacent = "[REDACTED:PRIVATE_KEY][REDACTED:GITHUB_TOKEN]";
        assert_eq!(
            redaction_marker_ranges_bounded(adjacent, 1).unwrap().len(),
            1
        );
    }

    #[test]
    fn partial_pem_redaction_handles_many_orphan_end_markers() {
        let prefix = "partial-key-----END PRIVATE KEY-----".repeat(10_000);
        let text = format!(
            "{prefix}visible\n-----BEGIN PRIVATE KEY-----\nsecret\n-----END PRIVATE KEY-----\nafter"
        );
        let (safe, count) = redact_credentials_for_display_partial(&text);
        assert_eq!(count, 2);
        assert_eq!(safe.matches("[REDACTED:PRIVATE_KEY]").count(), 2);
        assert!(safe.contains("visible\n[REDACTED:PRIVATE_KEY]\nafter"));
        assert!(!safe.contains("partial-key") && !safe.contains("secret"));
    }

    #[test]
    fn partial_pem_redaction_preserves_an_overlapping_begin_marker() {
        for suffix in ["", "\n-----END PRIVATE KEY-----\nafter"] {
            let raw = format!(
                "prefix-----END PRIVATE KEY-----BEGIN PRIVATE KEY-----\nprivate-body{suffix}"
            );
            let (safe, count) = redact_credentials_for_display_partial(&raw);
            assert!(!safe.contains("private-body"), "{safe:?}");
            assert_eq!(count, 2, "{safe:?}");
            if !suffix.is_empty() {
                assert!(safe.ends_with("\nafter"), "{safe:?}");
            }
        }
        let adjacent = "prefix-----END PRIVATE KEY-----END PRIVATE KEY-----after";
        let (safe, count) = redact_credentials_for_display_partial(adjacent);
        assert_eq!(count, 1);
        assert_eq!(safe, "[REDACTED:PRIVATE_KEY]after");
    }

    #[test]
    fn overlapping_pem_blocks_share_one_safe_edit_reference() {
        let raw = concat!(
            "before\n-----BEGIN PRIVATE KEY-----\nFIRST_BODY\n",
            "-----END PRIVATE KEY-----BEGIN PRIVATE KEY-----\nSECOND_BODY\n",
            "-----END PRIVATE KEY-----\nafter"
        );
        let (editable, count) = redact_credentials_in_text(raw);
        assert_eq!(count, 1);
        for safe in [
            editable.clone(),
            redact_credentials_for_display(raw).0,
            redact_credentials_for_display_streaming(raw, usize::MAX)
                .unwrap()
                .0,
            redact_line_window(raw, 4, 4),
        ] {
            assert!(
                !safe.contains("FIRST_BODY") && !safe.contains("SECOND_BODY"),
                "{safe:?}"
            );
        }
        assert_eq!(
            resolve_redacted_anchor(raw, &editable, false).unwrap(),
            Some(raw.into())
        );
        let marker = marker_regex().find(&editable).unwrap().as_str();
        assert!(
            resolve_redacted_anchor(raw, marker, false)
                .unwrap()
                .is_some()
        );

        let incomplete = raw.replace("-----END PRIVATE KEY-----\nafter", "unterminated");
        let editable = redact_credentials_in_text(&incomplete).0;
        assert!(!editable.contains("SECOND_BODY"));
        assert!(resolve_redacted_anchor(&incomplete, &editable, false).is_err());
    }

    #[test]
    fn pem_line_window_uses_all_blocks_on_the_same_line() {
        let raw = concat!(
            "before\n-----BEGIN PRIVATE KEY-----\nFIRST_BODY\n",
            "-----END PRIVATE KEY----- -----BEGIN PRIVATE KEY-----\n",
            "SECOND_BODY\n-----END PRIVATE KEY-----\nafter\n"
        );
        assert_eq!(redact_line_window(raw, 5, 5), "[REDACTED:PRIVATE_KEY]");
        assert_eq!(redact_line_window(raw, 7, 7), "after");
    }

    #[test]
    fn overlapping_pem_edit_reference_respects_size_limit() {
        for (body_len, resolvable) in [(32_000, true), (33_000, false)] {
            let body = "A".repeat(body_len);
            let raw = format!(
                "-----BEGIN PRIVATE KEY-----\n{body}\n-----END PRIVATE KEY-----BEGIN PRIVATE KEY-----\n{body}\n-----END PRIVATE KEY-----"
            );
            let editable = redact_credentials_in_text(&raw).0;
            let resolved = resolve_redacted_anchor(&raw, &editable, false);
            assert_eq!(resolved.is_ok(), resolvable, "body length {body_len}");
            if resolvable {
                assert_eq!(resolved.unwrap(), Some(raw));
            }
        }
    }

    #[test]
    fn pem_edit_anchors_resolve_chains_and_many_separate_blocks() {
        let chain = concat!(
            "-----BEGIN RSA PRIVATE KEY-----\nfirst\n-----END RSA PRIVATE KEY-----",
            "BEGIN EC PRIVATE KEY-----\nsecond\n-----END EC PRIVATE KEY-----",
            "BEGIN PRIVATE KEY-----\nthird\n-----END PRIVATE KEY-----"
        );
        let (safe, count) = redact_credentials_in_text(chain);
        assert_eq!(count, 1);
        assert_eq!(
            resolve_redacted_anchor(chain, &safe, false).unwrap(),
            Some(chain.into())
        );

        let many = (0..120)
            .map(|i| format!("-----BEGIN PRIVATE KEY-----\nkey{i}\n-----END PRIVATE KEY-----"))
            .collect::<Vec<_>>()
            .join("\n");
        let (safe, count) = redact_credentials_in_text(&many);
        assert_eq!(count, 120);
        assert_eq!(
            resolve_redacted_anchor(&many, &safe, false).unwrap(),
            Some(many)
        );

        let mixed = concat!(
            "-----BEGIN PRIVATE KEY-----\nfirst\n-----END PRIVATE KEY-----\n",
            "password=abcdefghijklmnop\n",
            "-----BEGIN PRIVATE KEY-----\nsecond\n-----END PRIVATE KEY-----"
        );
        let (safe, count) = redact_credentials_in_text(mixed);
        assert_eq!(count, 3);
        assert_eq!(
            resolve_redacted_anchor(mixed, &safe, false).unwrap(),
            Some(mixed.into())
        );
    }

    #[test]
    fn pem_anchor_search_checks_overlapping_candidate_locations() {
        for duplicate in [false, true] {
            let blocks = (0..3)
                .map(|i| {
                    format!(
                        "-----BEGIN PRIVATE KEY-----\nkey{}\n-----END PRIVATE KEY-----",
                        if duplicate { 0 } else { i }
                    )
                })
                .collect::<Vec<_>>();
            let raw = blocks.join("\n");
            let safe = redact_credentials_in_text(&raw).0;
            let markers = safe.lines().collect::<Vec<_>>();
            let anchor = markers[1..].join("\n");
            let resolved = resolve_redacted_anchor(&raw, &anchor, false);
            if duplicate {
                assert!(
                    resolved.is_err(),
                    "overlapping candidates must be ambiguous"
                );
            } else {
                assert_eq!(resolved.unwrap(), Some(blocks[1..].join("\n")));
            }
        }
    }

    #[test]
    fn pem_anchor_rejects_an_overlapping_noncanonical_raw_occurrence() {
        let first = "-----BEGIN PRIVATE KEY-----\nfirst\n-----END PRIVATE KEY-----";
        let second = "-----BEGIN PRIVATE KEY-----\nsecond\n-----END PRIVATE KEY-----";
        let raw = format!("{first}{}{second}-", &second[5..]);
        let (safe, count) = redact_credentials_in_text(&raw);
        assert_eq!(count, 2);
        let anchor = &safe[safe.rfind(MARKER_PREFIX).unwrap()..];
        assert!(resolve_redacted_anchor(&raw, anchor, false).is_err());
    }

    #[test]
    fn redaction_anchor_cannot_expand_past_the_source_size() {
        let raw = "-----BEGIN PRIVATE KEY-----\nkey\n-----END PRIVATE KEY-----";
        let marker = redact_credentials_in_text(raw).0;
        assert!(resolve_redacted_anchor(raw, &marker.repeat(10_000), false).is_err());
    }

    #[test]
    fn redaction_anchor_resolves_values_issued_by_overlapping_rules() {
        let aws_key = ["AK", "IA", "ABCDEFGHIJKLMNOP"].concat();
        let raw = format!("--token abcdefghijklmnopqrst{aws_key}\n--token abcdefghijklmnopqrst\n");
        let (safe, count) = redact_credentials_in_text(&raw);
        assert_eq!(count, 2);
        assert_eq!(
            resolve_redacted_anchor(&raw, &safe, false).unwrap(),
            Some(raw)
        );
    }

    #[test]
    fn overlapping_rules_redact_and_resolve_the_original_secret_group() {
        let aws_key = ["AK", "IA", "ABCDEFGHIJKLMNOP"].concat();
        for raw in [
            format!("--token {aws_key}suffixsuffixsuffix"),
            format!("password=prefix{aws_key}"),
            format!("--token abcdefghijklmnopqrst{aws_key}"),
            "password=fooBearer zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz".to_owned(),
        ] {
            let (editable, count) = redact_credentials_in_text(&raw);
            let display = redact_credentials_for_display(&raw).0;
            assert_eq!(count, 1, "{editable}");
            assert!(!editable.contains(&aws_key) && !editable.contains("zzzz"));
            assert!(!display.contains("suffixsuffixsuffix") && !display.contains("zzzz"));
            assert_eq!(
                resolve_redacted_anchor(&raw, &editable, false).unwrap(),
                Some(raw)
            );
        }
    }

    #[test]
    fn line_window_uses_context_from_the_complete_source() {
        let raw = format!("Bearer\n{}\nafter", "x".repeat(40));
        let line = redact_line_window(&raw, 2, 2);
        assert!(!line.contains(&"x".repeat(40)), "{line}");
        assert_eq!(line, "[REDACTED:BEARER_TOKEN]");

        let raw = format!("AWS_SECRET_KEY=\n{}\nafter", "x".repeat(30));
        let line = redact_line_window(&raw, 2, 2);
        assert!(!line.contains(&"x".repeat(30)), "{line}");
        assert_eq!(
            resolve_redacted_anchor(&raw, &line, false).unwrap(),
            Some("x".repeat(30))
        );

        let crlf = format!(
            "before\r\nAWS_SECRET_KEY=\r\n{}\r\nafter\r\n",
            "x".repeat(30)
        );
        let line = redact_line_window(&crlf, 3, 3);
        assert_eq!(
            resolve_redacted_anchor(&crlf, &line, false).unwrap(),
            Some("x".repeat(30))
        );
        assert_eq!(redact_line_window(&crlf, 0, 1), "before");
        assert_eq!(redact_line_window(&crlf, 5, 9), "");
        assert_eq!(redact_line_window(&crlf, 3, 2), "");
    }

    #[test]
    fn nested_pem_headers_conceal_the_unbounded_remainder() {
        for between in ["\nOUTER_BODY\n-----", ""] {
            let raw = format!(
                "-----BEGIN PRIVATE KEY-----{between}BEGIN PRIVATE KEY-----\nINNER_BODY\n-----END PRIVATE KEY-----\nOUTER_SECRET\n-----END PRIVATE KEY-----\nafter"
            );
            let editable = redact_credentials_in_text(&raw).0;
            for safe in [
                editable.clone(),
                redact_credentials_for_display(&raw).0,
                redact_credentials_for_display_streaming(&raw, usize::MAX)
                    .unwrap()
                    .0,
                redact_line_window(&raw, 1, raw.lines().count()),
            ] {
                assert!(
                    !safe.contains("INNER_BODY") && !safe.contains("OUTER_SECRET"),
                    "{safe:?}"
                );
            }
            assert!(resolve_redacted_anchor(&raw, &editable, false).is_err());
        }
    }

    #[test]
    fn byte_pem_scanner_handles_chunk_boundary_and_bounded_labels() {
        let kind = format!("{}PRIVATE KEY", "A".repeat(64));
        let header = format!("-----BEGIN {kind}-----");
        let mut bytes = vec![b'x'; 4096 - 3];
        bytes.extend_from_slice(header.as_bytes());
        let markers = private_key_header_markers_bytes(&bytes);
        assert_eq!(markers.len(), 1);
        assert_eq!(markers[0].0, 4096 - 3);

        let overlong = format!("-----BEGIN {}PRIVATE KEY-----", "A".repeat(65));
        assert!(private_key_header_markers_bytes(overlong.as_bytes()).is_empty());
    }

    #[test]
    fn marker_is_non_secret_and_resolves_exactly() {
        let raw = "clone https://ghp_abcdefghijklmnopqrstuvwxyz0123456789@github.com/a/b.git";
        let (redacted, count) = redact_credentials_in_text(raw);
        assert_eq!(count, 1);
        assert!(!redacted.contains("ghp_"));
        let resolved = resolve_redacted_anchor(raw, &redacted, false)
            .expect("reference should parse")
            .expect("marker should resolve");
        assert_eq!(resolved, raw);
    }

    #[test]
    fn direct_huggingface_token_is_redacted_and_resolves_exactly() {
        let token = "hf_AbCdEfGhIjKlMnOpQrStUvWxYz0123456789";
        let raw = format!("credential probe returned '{token}'");

        let (redacted, count) = redact_credentials_in_text(&raw);
        assert_eq!(count, 1);
        assert!(!redacted.contains(token));
        assert!(redacted.contains("[REDACTED:C8:"));
        assert_eq!(
            resolve_redacted_anchor(&raw, &redacted, false)
                .expect("reference should parse")
                .expect("marker should resolve"),
            raw
        );

        let (display, count) = redact_credentials_for_display(&raw);
        assert_eq!(count, 1);
        assert!(!display.contains(token));
        assert!(display.contains("[REDACTED:HUGGINGFACE_TOKEN]"));
        assert!(resolve_redacted_anchor(&raw, &display, false).is_err());
    }

    #[test]
    fn indexed_secret_assignments_are_redacted_and_resolve_exactly() {
        let secret = ["D4w8z9wKN1aVeT3BpQj6", "kIuN7wH8X0M9KfV5OqzF"].concat();
        let raw = format!(r#"os.environ["AWS_SECRET_ACCESS_KEY"] = "{secret}""#);
        let (redacted, count) = redact_credentials_in_text(&raw);
        assert_eq!(count, 1);
        assert!(!redacted.contains(&secret));
        let resolved = resolve_redacted_anchor(&raw, &redacted, false)
            .expect("indexed assignment reference should parse")
            .expect("indexed assignment marker should resolve");
        assert_eq!(resolved, raw);
    }

    #[test]
    fn assignment_references_preserve_public_syntax_and_bind_only_the_value() {
        let secret = "synthetic-sensitive-value-0123456789";
        for (prefix, suffix) in [
            ("export AWS_SECRET_ACCESS_KEY='", "'\nnext=42\n"),
            ("AWS_SECRET_KEY=", "\nnext=42\n"),
            (
                "os.environ[\"AWS_SECRET_ACCESS_KEY\"] = \"",
                "\"\nnext=42\n",
            ),
            ("password = \"", "\";\nnext=42\n"),
            ("auth_token=", "\nnext=42\n"),
            ("config['api_key'] = '", "'\nnext=42\n"),
        ] {
            let raw = format!("{prefix}{secret}{suffix}");
            let (view, count) = redact_credentials_in_text(&raw);
            assert_eq!(count, 1);
            assert!(!view.contains(secret));
            assert!(
                view.starts_with(prefix),
                "public assignment prefix was hidden"
            );
            assert!(view.ends_with(suffix), "public trailing syntax was hidden");
            let marker = &view[prefix.len()..view.len() - suffix.len()];
            assert_eq!(
                resolve_redacted_anchor(&raw, marker, false)
                    .unwrap()
                    .unwrap(),
                secret
            );
            assert_eq!(
                resolve_redacted_anchor(&raw, &view, false)
                    .unwrap()
                    .unwrap(),
                raw
            );
            assert_eq!(redact_credentials_in_text(&view), (view.clone(), 0));
            let (display, count) = redact_credentials_for_display(&raw);
            assert_eq!(count, 1, "overlapping rules must not count one value twice");
            assert_eq!(
                redact_credentials_for_display(&display),
                (display.clone(), 0)
            );
            assert!(resolve_redacted_anchor(&raw, &display, false).is_err());
            assert!(display.starts_with(prefix) && display.ends_with(suffix));
            assert!(!display.contains(secret));
        }
    }

    #[test]
    fn explicit_your_placeholders_remain_visible_while_real_credentials_are_redacted() {
        let safe = concat!(
            "AWS_SECRET_ACCESS_KEY=<your-aws-secret-access-key>\n",
            "os.environ[\"SECRET_ACCESS_KEY\"] = \"<your-secret-access-key>\"\n",
            "git clone https://<your-github-token>@github.com/example/repo.git\n",
            "tool --token <your-service-token>\n",
        );
        let real = concat!(
            "AWS_SECRET_ACCESS_KEY=abcdefghijklmnopqrstuvwxyz0123456789\n",
            "git clone https://user:abcdefghijklmnopqrstuvwxyz123456@github.com/example/repo.git\n",
        );

        let (redacted, count) = redact_credentials_in_text(&format!("{safe}{real}"));
        assert_eq!(count, 2);
        assert!(redacted.starts_with(safe));
        assert!(!redacted.contains("abcdefghijklmnopqrstuvwxyz0123456789"));
        assert!(!redacted.contains("abcdefghijklmnopqrstuvwxyz123456"));
    }

    #[test]
    fn structured_secret_field_keeps_only_the_narrow_explicit_placeholder() {
        let mut safe = serde_json::json!({
            "api_key": "<your-service-api-key>",
            "password": "<your-database-password>",
        });
        assert_eq!(redact_credentials_in_json(&mut safe), 0);
        assert_eq!(safe["api_key"], "<your-service-api-key>");
        assert_eq!(safe["password"], "<your-database-password>");

        let mut unsafe_value = serde_json::json!({"api_key": "not-a-placeholder-secret"});
        assert_eq!(redact_credentials_in_json(&mut unsafe_value), 1);
        assert_eq!(unsafe_value["api_key"], DISPLAY_SECRET_FIELD_MARKER);
    }

    #[test]
    fn explicit_placeholder_near_misses_remain_secret() {
        for candidate in [
            "<your-service-token>-live",
            "prefix-<your-service-token>",
            "<YOUR-service-token>",
            "<your-service token>",
            "<your->",
        ] {
            let mut value = serde_json::json!({"api_key": candidate});
            assert_eq!(
                redact_credentials_in_json(&mut value),
                1,
                "near-miss placeholder was incorrectly trusted: {candidate}"
            );
            assert_eq!(value["api_key"], DISPLAY_SECRET_FIELD_MARKER);
        }

        let raw = "AWS_SECRET_ACCESS_KEY=<your-service-token>-live";
        let (redacted, count) = redact_credentials_in_text(raw);
        assert_eq!(count, 1);
        assert!(!redacted.contains("<your-service-token>-live"));
    }

    #[test]
    fn token_argument_redaction_is_provider_neutral_and_resolves() {
        let raw = concat!(
            "tool --token hf_abcdefghijklmnopqrstuvwxyz123456 ",
            "--auth-token=tok_abcdefghijklmnopqrstuvwxyz123456 ",
            "--api-key \"key_abcdefghijklmnopqrstuvwxyz123456\"",
        );
        let (redacted, count) = redact_credentials_in_text(raw);
        assert_eq!(count, 3);
        for secret in [
            "hf_abcdefghijklmnopqrstuvwxyz123456",
            "tok_abcdefghijklmnopqrstuvwxyz123456",
            "key_abcdefghijklmnopqrstuvwxyz123456",
        ] {
            assert!(!redacted.contains(secret));
        }
        assert!(redacted.contains("tool --token [REDACTED:C7:"));
        assert!(redacted.contains(" --auth-token=[REDACTED:C7:"));
        assert!(redacted.contains(" --api-key \"[REDACTED:C7:"));
        let resolved = resolve_redacted_anchor(raw, &redacted, false)
            .expect("token argument reference should parse")
            .expect("token argument marker should resolve");
        assert_eq!(resolved, raw);
    }

    #[test]
    fn token_argument_display_redaction_preserves_non_secret_cli_syntax() {
        let raw = concat!(
            "tool --token hf_abcdefghijklmnopqrstuvwxyz123456 ",
            "--auth-token=tok_abcdefghijklmnopqrstuvwxyz123456 ",
            "--api-key \"key_abcdefghijklmnopqrstuvwxyz123456\"",
        );
        let (redacted, count) = redact_credentials_for_display(raw);
        assert_eq!(count, 3);
        assert_eq!(
            redacted,
            concat!(
                "tool --token [REDACTED:TOKEN_ARGUMENT] ",
                "--auth-token=[REDACTED:TOKEN_ARGUMENT] ",
                "--api-key \"[REDACTED:TOKEN_ARGUMENT]\"",
            )
        );
    }

    #[test]
    fn token_arguments_in_json_strings_are_redacted_before_escaping() {
        let raw = r#"{"cmd":"--api-key \"quoted-test-secret-987654321\""}"#;
        let secret = "quoted-test-secret-987654321";
        for input in [raw.to_owned(), serde_json::to_string(raw).unwrap()] {
            let (safe, count) = redact_credentials_for_display(&input);
            assert_eq!(count, 1, "{safe}");
            assert!(!safe.contains("quoted-test-secret-987654321"));
            assert!(serde_json::from_str::<Value>(&safe).is_ok(), "{safe}");
            let editable = redact_credentials_in_text(&input).0;
            assert_eq!(
                resolve_redacted_anchor(&input, &editable, false).unwrap(),
                Some(input.clone())
            );
            let start = input.find(secret).unwrap();
            for length in 1..=secret.len() {
                let live =
                    redact_credentials_for_display_streaming(&input[..start + length], usize::MAX)
                        .unwrap()
                        .0;
                assert!(
                    !live.contains(&secret[..length]),
                    "prefix length {length}: {live}"
                );
            }
        }
    }

    #[test]
    fn legacy_three_field_marker_is_not_an_edit_capability_during_upgrade() {
        let raw = "clone https://ghp_abcdefghijklmnopqrstuvwxyz0123456789@github.com/a/b.git";
        let nonce = "0123456789abcdef0123456789abcdef";
        let mac = digest_hex(
            b"astra-redaction-reference-v1",
            "GITHUB_TOKEN",
            nonce,
            Some("ghp_abcdefghijklmnopqrstuvwxyz0123456789"),
        );
        let legacy = format!("{MARKER_PREFIX}GITHUB_TOKEN:{nonce}:{mac}]");
        let error = resolve_redacted_anchor(
            raw,
            &raw.replace("ghp_abcdefghijklmnopqrstuvwxyz0123456789", &legacy),
            false,
        )
        .expect_err("legacy marker must fail closed");
        assert_eq!(error, REDACTION_REFERENCE_ERROR);
        let (display, count) = redact_credentials_for_display(
            &raw.replace("ghp_abcdefghijklmnopqrstuvwxyz0123456789", &legacy),
        );
        // The entire URI userinfo is now concealed, even if it happens to
        // contain a legacy marker; that marker still grants no edit authority.
        assert_eq!(count, 1);
        assert!(!display.contains(&legacy));
    }

    #[test]
    fn forged_legacy_marker_cannot_hide_a_secret_shaped_field() {
        let nonce = "0123456789abcdef0123456789abcdef";
        let mac = "fedcba9876543210fedcba9876543210";
        let legacy = format!("{MARKER_PREFIX}AWS_SECRET_KEY:{nonce}:{mac}]");
        let (source, source_count) = redact_credentials_in_text(&legacy);
        assert!(source_count > 0);
        assert!(!source.contains(nonce));
        let (display, count) = redact_credentials_for_display(&legacy);
        assert!(count > 0, "the embedded assignment must be redacted");
        assert!(!display.contains(nonce));
        let mut nested = serde_json::json!({"status": legacy, "fields": [legacy]});
        assert!(redact_credentials_in_json(&mut nested) > 0);
        assert!(!nested.to_string().contains(nonce));
    }

    #[test]
    fn pem_redaction_covers_the_entire_private_key_block() {
        let raw = concat!(
            "before\n",
            "-----BEGIN RSA PRIVATE KEY-----\n",
            "MIIEOWIBAAKCAQEA_SENTINEL_BODY_SHOULD_NOT_LEAK\n",
            "-----END RSA PRIVATE KEY-----\n",
            "after"
        );
        let (redacted, count) = redact_credentials_in_text(raw);
        assert_eq!(count, 1);
        assert!(!redacted.contains("SENTINEL_BODY_SHOULD_NOT_LEAK"));
        assert!(!redacted.contains("BEGIN RSA PRIVATE KEY"));
        let resolved = resolve_redacted_anchor(raw, &redacted, false)
            .expect("PEM marker should parse")
            .expect("PEM marker should resolve");
        assert_eq!(resolved, raw);
        let marker_only = redacted
            .lines()
            .find(|line| line.starts_with("[REDACTED:K1:"))
            .expect("PEM marker should be present");
        let resolved_marker_only = resolve_redacted_anchor(raw, marker_only, false)
            .expect("standalone PEM marker should parse")
            .expect("standalone PEM marker should resolve");
        assert_eq!(
            resolved_marker_only,
            "-----BEGIN RSA PRIVATE KEY-----\nMIIEOWIBAAKCAQEA_SENTINEL_BODY_SHOULD_NOT_LEAK\n-----END RSA PRIVATE KEY-----"
        );
    }

    #[test]
    fn malformed_pem_header_conceals_the_remaining_output() {
        let raw = "-----BEGIN PRIVATE KEY-----\nUNTERMINATED_SECRET_BODY\nafter";
        let (redacted, count) = redact_credentials_in_text(raw);
        assert_eq!(count, 1);
        assert!(!redacted.contains("UNTERMINATED_SECRET_BODY"));
        assert!(!redacted.contains("after"));
    }

    #[test]
    fn complete_display_view_does_not_treat_an_orphan_pem_footer_as_a_key() {
        let raw = "documentation\n-----END RSA PRIVATE KEY-----\nordinary suffix";
        let (redacted, count) = redact_credentials_for_display(raw);
        assert_eq!(count, 0);
        assert_eq!(redacted, raw);

        let (partial, partial_count) = redact_credentials_for_display_partial(raw);
        assert_eq!(partial_count, 1);
        assert!(partial.contains("ordinary suffix"));
        assert!(!partial.contains("documentation"));
    }

    #[test]
    fn mismatched_pem_end_is_fail_closed_for_full_and_range_views() {
        let raw = concat!(
            "-----BEGIN RSA PRIVATE KEY-----\n",
            "BODY_BEFORE_MISMATCH\n",
            "-----END EC PRIVATE KEY-----\n",
            "BODY_AFTER_MISMATCH\n",
            "ordinary suffix"
        );
        let (redacted, count) = redact_credentials_in_text(raw);
        assert_eq!(count, 1);
        assert!(!redacted.contains("BODY_BEFORE_MISMATCH"));
        assert!(!redacted.contains("BODY_AFTER_MISMATCH"));
        assert!(!redacted.contains("ordinary suffix"));

        let range = redact_line_window(raw, 4, 5);
        assert!(!range.contains("BODY_AFTER_MISMATCH"));
        assert!(!range.contains("ordinary suffix"));
    }

    #[test]
    fn line_window_conceals_pem_when_range_starts_inside_block() {
        let raw = concat!(
            "before\n",
            "-----BEGIN RSA PRIVATE KEY-----\n",
            "PRIVATE_BODY_SENTINEL\n",
            "-----END RSA PRIVATE KEY-----\n",
            "after\n"
        );
        let body_only = redact_line_window(raw, 3, 3);
        assert_eq!(body_only, "[REDACTED:PRIVATE_KEY]");
        assert!(!body_only.contains("PRIVATE_BODY_SENTINEL"));
        let end_only = redact_line_window(raw, 4, 5);
        assert!(!end_only.contains("PRIVATE_BODY_SENTINEL"));
    }

    #[test]
    fn safe_window_uses_redacted_offsets_and_never_splits_marker() {
        let raw = "prefix AWS_ACCESS_KEY_ID=AKIAIOSFODNN7EXAMPLE suffix";
        let (safe, _) = redact_credentials_for_display(raw);
        let marker_start = safe.find("[REDACTED:").expect("display marker");
        let inside = marker_start + 3;

        let (first, first_end, total, _) = redacted_output_window(raw, 0, marker_start + 2);
        assert!(!first.contains("[REDACTED:"));
        assert_eq!(first_end, marker_start);
        assert_eq!(total, safe.len());

        let (second, second_end, _, _) = redacted_output_window(raw, inside, 64);
        assert!(!second.contains("[REDACTED:"));
        assert!(second_end > first_end);
        assert!(!second.contains("AKIAIOSFODNN7EXAMPLE"));
    }

    #[test]
    fn safe_window_skips_adjacent_markers_when_page_is_smaller_than_one() {
        let raw = "AKIAIOSFODNN7EXAMPLEAKIAIOSFODNN7EXAMPLE";
        let (page, end, total, _) = redacted_output_window(raw, 0, 1);
        assert!(
            page.is_empty(),
            "a one-byte page must not expose marker fragments"
        );
        assert_eq!(end, total);
        assert!(!page.contains("[REDACTED:"));
    }

    #[test]
    fn safe_tail_does_not_emit_a_partial_marker() {
        let raw = format!("prefix {} suffix", "AKIAIOSFODNN7EXAMPLE");
        let tail = redacted_output_tail_chars(&raw, 12);
        assert!(!tail.contains("[REDACTED:"));
        assert!(!tail.contains("AKIAIOSFODNN7EXAMPLE"));
        assert!(tail.ends_with("suffix"));
    }

    #[test]
    fn executor_marker_survives_a_non_owning_display_pass() {
        let raw = "AWS_SECRET_KEY=abcdefghijklmnopqrstuvwxyz0123456789";
        let (issued, _) = redact_credentials_in_text(raw);
        let (display, count) = redact_credentials_for_display(&issued);
        assert_eq!(count, 0);
        assert_eq!(display, issued);
    }

    #[test]
    fn reference_round_trip_crosses_processes_without_transferring_edit_authority() {
        use std::io::{BufRead, Write};
        const CHILD: &str = "ASTRA_TEST_REFERENCE_SOURCE_PROCESS";
        let raw = "password=\"synthetic-sensitive-body-long-enough\";\n";
        if std::env::var_os(CHILD).is_some() {
            let issued = redact_credentials_in_text(raw).0;
            println!(
                "ASTRA_REFERENCE {}",
                serde_json::to_string(&issued).unwrap()
            );
            std::io::stdout().flush().unwrap();
            let mut line = String::new();
            std::io::stdin().read_line(&mut line).unwrap();
            let returned: String = serde_json::from_str(&line).unwrap();
            assert_eq!(returned, issued);
            assert_eq!(
                resolve_redacted_anchor(raw, &returned, false)
                    .unwrap()
                    .as_deref(),
                Some(raw)
            );
            return;
        }
        // The reference must start on its own line. With one test thread,
        // verbose libtest prefixes it with the test name and both peers wait.
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "credential_redaction::tests::reference_round_trip_crosses_processes_without_transferring_edit_authority",
                "--nocapture",
                "--quiet",
            ])
            .env(CHILD, "1")
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn().unwrap();
        let mut output = std::io::BufReader::new(child.stdout.take().unwrap());
        let reference = loop {
            let mut line = String::new();
            assert!(
                output.read_line(&mut line).unwrap() > 0,
                "source failed before issuing a reference"
            );
            if let Some(json) = line.strip_prefix("ASTRA_REFERENCE ") {
                break serde_json::from_str::<String>(json).unwrap();
            }
        };
        let safe = redact_credentials_for_display(&reference).0;
        assert_eq!(safe, reference);
        assert_eq!(redaction_marker_status(&safe), (false, true));
        assert!(resolve_redacted_anchor(raw, &safe, false).is_err());
        let mut nested = serde_json::json!({"output": safe});
        redact_credentials_in_json(&mut nested);
        let mut input = child.stdin.take().unwrap();
        writeln!(
            input,
            "{}",
            serde_json::to_string(nested["output"].as_str().unwrap()).unwrap()
        )
        .unwrap();
        drop(input);
        for line in output.lines() {
            line.unwrap();
        }
        assert!(child.wait().unwrap().success());
    }

    #[test]
    fn transport_opacity_never_grants_edit_authenticity_or_hides_adjacent_secrets() {
        let foreign = "[REDACTED:C6:00000000000000000000000000000000:00000000000000000000000000000000:00000000000000000000000000000000]";
        let raw = "password=\"synthetic-sensitive-body-long-enough\"";
        assert_eq!(redact_credentials_for_display(foreign).0, foreign);
        assert_eq!(redaction_marker_status(foreign), (false, true));
        assert!(resolve_redacted_anchor(raw, foreign, false).is_err());
        let mut nested = serde_json::json!({"nested": {"password": foreign}});
        assert_eq!(redact_credentials_in_json(&mut nested), 0);
        assert_eq!(nested["nested"]["password"], foreign);
        for suffix in ["adjacent-sensitive-body", " adjacent-sensitive-body"] {
            let mut value = serde_json::json!({"password": format!("{foreign}{suffix}")});
            assert!(redact_credentials_in_json(&mut value) > 0);
            assert!(!value.to_string().contains("adjacent-sensitive-body"));
        }
        for malformed in [
            foreign.replace(":C6:", ":UNKNOWN:"),
            foreign.replace(":000", ":GGG"),
        ] {
            let mut value = serde_json::json!({"password": malformed});
            assert!(redact_credentials_in_json(&mut value) > 0);
            assert_eq!(value["password"], DISPLAY_SECRET_FIELD_MARKER);
        }
        for marker in [
            "[REDACTED:AWS_SECRET_KEY]",
            "[REDACTED:UNKNOWN]",
            "[REDACTED:AWS_SECRET_KEY",
        ] {
            let wrapped = format!("password=\"{marker}adjacent-sensitive-body\"");
            let (safe, count) = redact_credentials_for_display(&wrapped);
            assert_eq!(count, 1);
            assert!(!safe.contains("adjacent-sensitive-body"));
        }
    }

    #[test]
    fn forged_or_ambiguous_reference_fails_closed() {
        let raw = "a AKIAIOSFODNN7EXAMPLE\nb AKIAIOSFODNN7EXAMPLE";
        let (redacted, _) = redact_credentials_in_text(raw);
        let marker = redacted
            .split_whitespace()
            .nth(1)
            .expect("marker should be present");
        assert!(resolve_redacted_anchor(raw, marker, false).is_err());
        assert!(resolve_redacted_anchor(raw, marker, true).is_err());
        assert!(
            resolve_redacted_anchor(
                "AKIAIOSFODNN7EXAMPLE",
                "[REDACTED:AWS_ACCESS_KEY:0000000000000000]",
                false
            )
            .is_err()
        );
    }

    #[test]
    fn ordinary_anchor_is_not_interpreted_as_reference() {
        assert_eq!(
            resolve_redacted_anchor("plain", "plain", false).unwrap(),
            None
        );
    }

    #[test]
    fn replacement_cannot_smuggle_a_reference_marker() {
        assert!(reject_redaction_markers_in_replacement(
            "[REDACTED:AWS_ACCESS_KEY:00000000000000000000000000000000:00000000000000000000000000000000:00000000000000000000000000000000]"
        )
        .is_err());
        assert!(reject_redaction_markers_in_replacement("[REDACTED:AWS_ACCESS_KEY]").is_err());
        assert!(reject_redaction_markers_in_replacement("[REDACTED:unknown:marker]").is_err());
        assert!(reject_redaction_markers_in_replacement("ordinary text").is_ok());
    }

    #[test]
    fn display_redaction_is_not_an_edit_capability() {
        let raw = "AWS_ACCESS_KEY_ID=AKIAIOSFODNN7EXAMPLE";
        let (display, count) = redact_credentials_for_display(raw);
        assert_eq!(count, 1);
        assert_eq!(display, "AWS_ACCESS_KEY_ID=[REDACTED:AWS_ACCESS_KEY]");
        assert!(resolve_redacted_anchor(raw, &display, false).is_err());
    }

    #[test]
    fn nested_json_redaction_covers_status_and_metadata() {
        let mut value = serde_json::json!({
            "status": "AWS_ACCESS_KEY=AKIAIOSFODNN7EXAMPLE",
            "fields": ["password=super-secret-value-1234"],
        });
        assert_eq!(redact_credentials_in_json(&mut value), 2);
        let encoded = value.to_string();
        assert!(!encoded.contains("AKIAIOSFODNN7EXAMPLE"));
        assert!(!encoded.contains("super-secret-value-1234"));
    }

    #[test]
    fn structured_secret_keys_redact_values_without_losing_json_shape() {
        let secret = "hf_abcdefghijklmnopqrstuvwxyz123456";
        let mut value = serde_json::json!({
            "api_key": secret,
            "accessToken": "camel-case-secret-value-123456",
            "credentials": "opaque-credential-value-123456",
            "auth_token": "token-value-that-is-long-enough-123456",
            "path": "src/main.rs",
            "revision_token": "ordinary-pagination-revision",
            "output_key": "ordinary-output-key",
            "idempotency_key": "ordinary-idempotency-key",
        });

        let count = redact_credentials_in_json(&mut value);
        assert_eq!(count, 4);
        assert!(!value.to_string().contains(secret));
        assert_eq!(value["path"], "src/main.rs");
        assert_eq!(value["revision_token"], "ordinary-pagination-revision");
        assert_eq!(value["output_key"], "ordinary-output-key");
        assert_eq!(value["idempotency_key"], "ordinary-idempotency-key");
        assert_eq!(value["api_key"], DISPLAY_SECRET_FIELD_MARKER);
        assert!(
            value["auth_token"]
                .as_str()
                .unwrap()
                .starts_with("[REDACTED:")
        );
    }

    #[test]
    fn typed_runtime_policy_credentials_enum_is_not_redacted_as_a_secret() {
        for policy in ["disabled", "user_approved", "scoped_injection"] {
            let mut value = serde_json::json!({
                "runtime_environment_advertisement": {
                    "binding": {"policy": {"credentials": policy}}
                }
            });

            assert_eq!(redact_credentials_in_json(&mut value), 0, "{policy}");
            assert_eq!(
                value["runtime_environment_advertisement"]["binding"]["policy"]["credentials"],
                policy
            );
        }
    }

    #[test]
    fn credentials_key_redacts_values_outside_typed_policy_enum() {
        for secret in [
            "s3cr3t!",
            "short",
            "secret value with spaces",
            "opaque-credential-value-123456",
        ] {
            let mut value = serde_json::json!({"credentials": secret});
            assert_eq!(redact_credentials_in_json(&mut value), 1, "{secret}");
            assert_eq!(value["credentials"], DISPLAY_SECRET_FIELD_MARKER);
        }
    }

    #[test]
    fn structured_numeric_credentials_are_redacted_without_hiding_domain_numbers() {
        let mut value = serde_json::json!({
            "password": 473829,
            "credentials": {"accessKey": 731945},
            "api_key": [918273],
            "token": 3,
            "accessToken": 10_000_000_000_000_000_001u64,
            "page_token": 10_000_000_000_000_000_001u64,
            "count": 42,
            "enabled": true,
        });
        redact_credentials_in_json_with_embedded_json(&mut value);
        assert_eq!(value["password"], DISPLAY_SECRET_FIELD_MARKER);
        assert_eq!(
            value["credentials"]["accessKey"],
            DISPLAY_SECRET_FIELD_MARKER
        );
        assert_eq!(value["api_key"][0], DISPLAY_SECRET_FIELD_MARKER);
        assert_eq!(value["token"], 3);
        assert_eq!(value["accessToken"], DISPLAY_SECRET_FIELD_MARKER);
        assert_eq!(value["page_token"], 10_000_000_000_000_000_001u64);
        assert_eq!(value["count"], 42);
        assert_eq!(value["enabled"], true);

        let mut long_token = serde_json::json!({"token": 10_000_000_000_000_000_001u64});
        redact_credentials_in_json(&mut long_token);
        assert_eq!(long_token["token"], DISPLAY_SECRET_FIELD_MARKER);
    }

    #[test]
    fn provider_text_decodes_json_before_redaction_and_fails_closed_on_unparsed_escapes() {
        for text in [
            r#"{"\u0070assword":473829,"field":"operation"}"#,
            r#"{"password":473829,"field":"operation"}"#,
        ] {
            let mut encoded = serde_json::json!({"message": text});
            redact_credentials_in_json_with_embedded_json(&mut encoded);
            let parsed: Value = serde_json::from_str(encoded["message"].as_str().unwrap()).unwrap();
            assert!(
                parsed["password"]
                    .as_str()
                    .is_some_and(|value| value.starts_with("[REDACTED:"))
            );
            assert_eq!(parsed["field"], "operation");
        }

        for text in [
            r#"upstream: {"\u0070assword":"fake-secret","field":"operation"}"#,
            r#"upstream: {"\u0070assword":"fake-secret"#,
            r#"upstream: {"foo\n_api_key":"fake-secret","field":"operation"}"#,
            r#"upstream: {\"\u0070assword\":\"fake-secret\"}"#,
            r#"upstream: {\"sessionToken\":\"fake-secret-value-123456\",\"field\":\"operation\"}"#,
            r#"upstream: {\"sessionToken\":473829,\"field\":\"operation\"}"#,
            r#"upstream: {\"api_key\":[\"fake-secret\"],\"field\":\"operation\"}"#,
            r#"upstream: {\u0022\u0070assword\u0022\u003a\u0022fake-secret\u0022}"#,
            r#"upstream: {"api_key":{"value":"fake-secret"}}"#,
            r#"upstream: {"api_key":[473829,"fake-secret"]}"#,
            "upstream: {\"api_key\":\n {\"value\":\"fake-secret\"},\"field\":\"operation\"}",
            "upstream: {\"api_key\":\n {\"value\":\"fake-secret\"",
        ] {
            let mut value = serde_json::json!({"message": text});
            redact_credentials_in_json_with_embedded_json(&mut value);
            let safe = value["message"].as_str().unwrap();
            assert!(safe.starts_with("upstream:"));
            assert!(!safe.contains("fake-secret"));
            assert!(!safe.contains("473829"));
        }

        let mut value = serde_json::json!({
            "message": r#"upstream: {"api_key":[473829,"fake-secret"],"field":"operation"} after"#
        });
        redact_credentials_in_json_with_embedded_json(&mut value);
        let safe = value["message"].as_str().unwrap();
        assert!(!safe.contains("473829"));
        assert!(!safe.contains("fake-secret"));
        assert!(safe.contains("operation"));
        assert!(safe.ends_with(" after"));

        for text in [
            r#"source: "\u0061" is an escaped character"#,
            r#"upstream: {"message":"\u0061","field":"operation"}"#,
            r#"upstream: {"pageToken":"ordinary-token-value-123456","field":"operation"}"#,
            r#"upstream: {"revisionToken":"ordinary-token-value-123456","field":"operation"}"#,
        ] {
            let mut value = serde_json::json!({"message": text});
            assert_eq!(redact_credentials_in_json_with_embedded_json(&mut value), 0);
            assert_eq!(value["message"], text);
        }

        let mut full = r#"upstream: {"sessionToken":123"#.to_string();
        let mut fragment = full.clone();
        assert_eq!(redact_unparsed_credential_json(&mut full, false), 0);
        assert!(full.contains("123"));
        assert!(redact_unparsed_credential_json(&mut fragment, true) > 0);
        assert!(!fragment.contains("123"));
    }

    #[test]
    fn numbered_source_bounds_a_complete_literal_list_without_disclosing_its_values() {
        let mut source =
            "19\tlet credential_names = [\n20\t    \"alpha\", \"beta\",\n21\t];\n22\tinspect();"
                .to_owned();
        redact_unparsed_credential_json(&mut source, false);
        assert!(source.ends_with("22\tinspect();"), "{source}");
        assert!(!source.contains("alpha"));
        assert_eq!(redact_unparsed_credential_json(&mut source, false), 0);

        for fragment in [
            "password = [\n2\t\"private-value\",\n3\t];\n4\tinspect();",
            "credential_names = [\n2\t\"private-value\"]suffix",
            "credential_names = [\n2\t\"private-value\",\n3\t[other]];",
        ] {
            let mut text = fragment.to_owned();
            redact_unparsed_credential_json(&mut text, false);
            assert!(!text.contains("private-value"), "{text}");
        }
    }

    #[test]
    fn unparsed_fields_preserve_safe_source_and_keep_ambiguous_values_closed() {
        let mut source = r#"prefix {"t\u0079pe":"", "password": [REDACTED:SECRET_ASSIGNMENT]}
next line {"api_key": 473829} after"#
            .to_string();
        assert_eq!(redact_unparsed_credential_json(&mut source, false), 1);
        assert!(source.contains("next line"));
        assert!(source.ends_with(" after"));
        assert!(!source.contains("473829"));
        for fragment in [
            r#"{"pass\u0077ord":"fake-secret"#,
            r#"{"password":[REDACTED:SECRET_ASSIGNMENT]fake-secret"#,
            r#"{"password":[REDACTED:UNKNOWN],fake-secret"#,
            r#"{"password":[REDACTED:LABEL,fake-secret"#,
            r#"{"t\u0079pe":"", "\u0070assword":"fake-secret"}"#,
            r#"{"t\u0079pe":"", \"\u0070assword\":\"fake-secret\"}"#,
        ] {
            let mut text = fragment.to_owned();
            assert!(redact_unparsed_credential_json(&mut text, false) > 0);
            assert!(!text.contains("fake-secret"), "{text}");
        }
    }

    #[test]
    fn embedded_duplicate_keys_cannot_hide_credentials_in_overwritten_values() {
        for text in [
            r#"{"\u0070assword":"fake-hidden-secret","password":"","field":"operation"}"#,
            r#"{"data":{"\u0070assword":"fake-hidden-secret"},"data":{},"field":"operation"}"#,
            r#"{"d\u0061ta":[{"\u0070assword":"fake-hidden-secret"}],"data":[],"field":"operation"}"#,
            r#"{"\u0070assword":473829,"password":null,"field":"operation"}"#,
        ] {
            for input in [
                text.to_string(),
                serde_json::json!({"message":text}).to_string(),
            ] {
                let mut value = serde_json::json!({"upstream": input});
                assert!(redact_credentials_in_json_with_embedded_json(&mut value) > 0);
                let encoded = value.to_string();
                assert!(!encoded.contains("fake-hidden-secret"), "{encoded}");
                assert!(!encoded.contains("473829"), "{encoded}");
                assert!(encoded.contains("operation"), "{encoded}");
            }
        }

        for safe in [
            r#"{ "data": {"value": 1}, "field": "operation" }"#,
            r#"{ "\u0064ata": [{"value":1},{"value":2}], "field": "operation" }"#,
        ] {
            let mut value = serde_json::json!({"upstream": safe});
            assert_eq!(redact_credentials_in_json_with_embedded_json(&mut value), 0);
            assert_eq!(value["upstream"], safe);
        }

        // Even without a known credential, ambiguous JSON is normalized to
        // the parser's last-value semantics while unrelated evidence remains.
        let mut ambiguous =
            serde_json::json!({"upstream": r#"{"value":1,"value":2,"field":"operation"}"#});
        assert!(redact_credentials_in_json_with_embedded_json(&mut ambiguous) > 0);
        let normalized: Value =
            serde_json::from_str(ambiguous["upstream"].as_str().unwrap()).unwrap();
        assert_eq!(normalized["value"], 2);
        assert_eq!(normalized["field"], "operation");

        let mut prose = r#"upstream: {"sessionToken":{"data":{"\u0070assword":"fake-hidden-secret"},"data":{}},"field":"operation"} after"#.to_string();
        assert!(redact_unparsed_credential_json(&mut prose, false) > 0);
        assert!(!prose.contains("fake-hidden-secret"));
        assert!(prose.contains("operation"));
        assert!(prose.ends_with(" after"));
    }

    #[test]
    fn generic_json_sanitizer_does_not_parse_function_arguments() {
        let mut message = serde_json::json!({
            "function": {"arguments": "ordinary expression"}
        });

        redact_credentials_in_json(&mut message);
        assert_eq!(message["function"]["arguments"], "ordinary expression");
    }

    #[test]
    fn generic_json_sanitizer_redacts_credentials_inside_function_arguments() {
        let secret = "hf_abcdefghijklmnopqrstuvwxyz123456";
        let mut message = serde_json::json!({
            "function": {"arguments": format!("tool --token {secret}")}
        });

        assert_eq!(redact_credentials_in_json(&mut message), 1);
        assert!(!message.to_string().contains(secret));
        assert!(
            message["function"]["arguments"]
                .as_str()
                .is_some_and(|text| text.contains("[REDACTED:"))
        );
    }

    #[test]
    fn provider_error_projection_redacts_encoded_json_without_rewriting_safe_text() {
        let nested = serde_json::json!({
            "body": serde_json::json!({"api_key":"short-secret", "field":"operation"}).to_string()
        });
        let original_safe = serde_json::json!({"body":"{ \"field\": \"operation\" }"}).to_string();
        let mut value = serde_json::json!({"upstream": nested.to_string(), "safe":original_safe});
        assert!(redact_credentials_in_json_with_embedded_json(&mut value) > 0);
        assert!(!value.to_string().contains("short-secret"));
        assert_eq!(value["safe"], original_safe);
        assert!(value.to_string().contains("operation"));

        let mut prose = serde_json::json!({
            "message": r#"upstream returned {\"api_key\":\"fake-long-secret-value-123456\"}"#
        });
        assert!(redact_credentials_in_json_with_embedded_json(&mut prose) > 0);
        assert!(!prose.to_string().contains("fake-long-secret-value-123456"));
        let mut short_prose = serde_json::json!({
            "message": r#"upstream returned {\"api_key\":\"short\"}"#
        });
        assert!(redact_credentials_in_json_with_embedded_json(&mut short_prose) > 0);
        assert!(!short_prose.to_string().contains("short"));
        for message in [
            r#"upstream returned {"accessToken":"fake-secret","field":"operation"}"#,
            r#"upstream returned {"accessToken":"fake-secret"#,
            r#"upstream returned {"accessKey":"fake-secret","field":"operation"}"#,
            r#"upstream returned {"token":"fake-secret-longer-than-20","field":"operation"}"#,
            r#"upstream returned {\"accessToken\":\"fake-secret\",\"field\":\"operation\"}"#,
            r#"upstream returned {"accessToken":"fake\"secret","field":"operation"}"#,
        ] {
            let mut value = serde_json::json!({"message": message});
            assert!(redact_credentials_in_json_with_embedded_json(&mut value) > 0);
            let safe = value["message"].as_str().unwrap();
            assert!(!safe.contains("fake"));
            assert!(!safe.contains("secret"));
            if message.contains("operation") {
                assert!(safe.contains("operation"), "{safe}");
            }
        }
        let (safe, _) = redact_credentials_for_display(r#"password=abc\long-secret-value"#);
        assert!(!safe.contains("long-secret-value"));
        let mut compound = serde_json::json!({
            "password": "unmatched-secret-prefix token=another-secret-value-123456"
        });
        redact_credentials_in_json_with_embedded_json(&mut compound);
        assert!(!compound.to_string().contains("unmatched-secret-prefix"));

        let mut nested = serde_json::json!({"field":"safe"}).to_string();
        for _ in 0..12 {
            nested = serde_json::json!({"body":nested}).to_string();
        }
        let mut nested = serde_json::json!({"upstream":nested});
        assert!(redact_credentials_in_json_with_embedded_json(&mut nested) > 0);
        assert!(nested.to_string().contains("nesting limit"));

        let mut keyed = serde_json::json!({
            "https://user:short-secret@example.test/path": "details"
        });
        assert!(redact_credentials_in_json_with_embedded_json(&mut keyed) > 0);
        assert!(!keyed.to_string().contains("short-secret"));
        assert!(keyed.to_string().contains("details"));
        let mut colliding = serde_json::json!({
            "https://a:secret1@example.test/": "first",
            "https://b:secret2@example.test/": "second",
        });
        redact_credentials_in_json_with_embedded_json(&mut colliding);
        assert_eq!(colliding.as_object().unwrap().len(), 2);
        assert!(!colliding.to_string().contains("secret1"));
        assert!(!colliding.to_string().contains("secret2"));

        let mut containers = serde_json::json!({
            "api_key": ["fake-array-secret"],
            "credentials": {"token": "fake-nested-secret", "status": "user_approved"},
            "result": {"field": "operation"},
        });
        redact_credentials_in_json(&mut containers);
        assert!(!containers.to_string().contains("fake-array-secret"));
        assert!(!containers.to_string().contains("fake-nested-secret"));
        assert_eq!(containers["credentials"]["status"], "user_approved");
        assert_eq!(containers["result"]["field"], "operation");
    }

    #[test]
    fn trusted_executor_marker_under_secret_key_stays_editable_and_atomic() {
        let (marker, count) = redact_credentials_in_text("AKIAIOSFODNN7EXAMPLE");
        assert_eq!(count, 1);
        let mut value = serde_json::json!({"api_key": marker});
        redact_credentials_in_json(&mut value);
        assert_eq!(value["api_key"], marker);
    }

    #[test]
    fn trusted_marker_does_not_hide_adjacent_value_under_secret_key() {
        let (marker, count) = redact_credentials_in_text("AKIAIOSFODNN7EXAMPLE");
        assert_eq!(count, 1);
        let mut value = serde_json::json!({
            "api_key": format!("{marker} adjacent-unmatched-secret")
        });
        assert_eq!(redact_credentials_in_json(&mut value), 1);
        assert_eq!(value["api_key"], DISPLAY_SECRET_FIELD_MARKER);
    }

    #[test]
    fn structured_key_classifier_handles_transport_aliases_without_domain_false_positives() {
        let mut value = serde_json::json!({
            "x-api-key": "short-but-still-secret",
            "providerApiKey": "provider-secret",
            "secret_name": "ordinary-name",
            "credential_id": "ordinary-id",
            "design_token": "ordinary-design-token",
            "access_token": "short-but-still-secret",
        });

        assert_eq!(redact_credentials_in_json(&mut value), 3);
        assert_eq!(value["secret_name"], "ordinary-name");
        assert_eq!(value["credential_id"], "ordinary-id");
        assert_eq!(value["design_token"], "ordinary-design-token");
        assert_eq!(value["x-api-key"], DISPLAY_SECRET_FIELD_MARKER);
        assert_eq!(value["providerApiKey"], DISPLAY_SECRET_FIELD_MARKER);
        assert_eq!(value["access_token"], DISPLAY_SECRET_FIELD_MARKER);
    }

    #[test]
    fn forged_full_marker_cannot_hide_secret_text() {
        let forged = "[REDACTED:SECRET_KEY:0123456789abcdef0123456789abcdef:00000000000000000000000000000000:00000000000000000000000000000000]";
        let (redacted, count) = redact_credentials_for_display(forged);
        assert!(count > 0);
        assert!(!redacted.contains("0123456789abcdef0123456789abcdef"));
    }
}
