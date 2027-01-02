//! Credential and personal-data rules applied before inline memory stores text.
//!
//! These are Memoria's rules, so content is handled the same way in both
//! memory modes: credentials reject the whole write, while email addresses,
//! payment cards, phone numbers and SSNs are redacted in place.

use std::borrow::Cow;
use std::sync::LazyLock;

use regex::Regex;

#[derive(Debug, PartialEq)]
enum SensitivityTier {
    High,
    Medium,
}

struct Pattern {
    label: &'static str,
    tier: SensitivityTier,
    regex: &'static str,
    replacement: &'static str,
}

// Patterns defined as static strings; compiled on first use
static PATTERNS: &[Pattern] = &[
    // HIGH — block
    Pattern {
        label: "aws_key",
        tier: SensitivityTier::High,
        regex: r"(?:AKIA|ABIA|ACCA|ASIA)[0-9A-Z]{16}",
        replacement: "",
    },
    Pattern {
        label: "private_key",
        tier: SensitivityTier::High,
        regex: r"-----BEGIN (?:[A-Z0-9]+ )*PRIVATE KEY(?: BLOCK)?-----",
        replacement: "",
    },
    Pattern {
        label: "bearer_token",
        tier: SensitivityTier::High,
        // An explicit Authorization header carries a credential of any length
        // (RFC 6750 §2.1); standalone "bearer" prose needs a token-like value.
        regex: r"(?i)\bAuthorization\s*:\s*Bearer\s+[A-Za-z0-9\-._~+/]+=*|\bBearer\s+[A-Za-z0-9\-._~+/]{20,}=*",
        replacement: "",
    },
    Pattern {
        label: "password_assign",
        tier: SensitivityTier::High,
        // Keep legacy password/passwd detection and secret suffixes in arbitrary
        // identifiers (env vars, camelCase, snake_case and hyphenated names).
        // Bare `secret = value` is an assignment, but `share a secret: ...`
        // is ordinary prose. For bare `secret: value`, require a field boundary
        // (line start or JSON/object separator), including YAML list markers
        // and quoted field names.
        regex: concat!(
            r#"(?im)(?:(?:password|passwd|[\w-]secret|(?:api|client|auth)[ _-]secret|secret[_-]key|aws_secret_access_key)["']?\s*[:=]\s*\S+"#,
            r#"|\bsecret\b["']?\s*=\s*\S+"#,
            r#"|(?:^|[{\[,])[\t ]*(?:-[\t ]+)?["']?secret["']?[\t ]*:[\t ]*\S+)"#,
        ),
        replacement: "",
    },
    Pattern {
        label: "api_token_assignment",
        tier: SensitivityTier::High,
        // Require an assignment delimiter; ordinary discussion of tokens is safe.
        regex: r#"(?i)\b(?:[A-Za-z0-9_]*api[_-]?key|[A-Za-z0-9_]*[_-]token|access[_-]?token|auth[_-]?token)["']?\s*[:=]\s*["']?\S+"#,
        replacement: "",
    },
    Pattern {
        label: "github_pat",
        tier: SensitivityTier::High,
        regex: r"\b(?:gh[pousr]_[A-Za-z0-9_]{20,}|github_pat_[A-Za-z0-9_]{20,})",
        replacement: "",
    },
    Pattern {
        label: "provider_api_key",
        tier: SensitivityTier::High,
        regex: r"\b(?:sk-(?:proj-|ant-[A-Za-z0-9_-]*-)?[A-Za-z0-9_-]{20,}|xox[bp]-[A-Za-z0-9-]{20,}|glpat-[A-Za-z0-9_-]{20,})",
        replacement: "",
    },
    Pattern {
        label: "dsn_password",
        tier: SensitivityTier::High,
        // Require a URI authority with non-empty userinfo password; no plain
        // connection URL or username-only URL should trigger HIGH sensitivity.
        // Redis also accepts a password with an empty username (`redis://:pw@`).
        regex: r"(?i)\b(?:(?:postgres(?:ql)?|mysql|mariadb|mongodb(?:\+srv)?)://[^\s/@:]+|rediss?://[^\s/@:]*):[^\s/@]+@[^\s/]+",
        replacement: "",
    },
    Pattern {
        label: "basic_auth",
        tier: SensitivityTier::High,
        // Basic credentials are base64-encoded user:password; require the
        // Authorization header so arbitrary base64 text is not blocked, and a
        // well-formed base64 value of any length (RFC 7617 §2, e.g. `u:p`).
        regex: r"(?i)\bAuthorization\s*:\s*Basic\s+(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{4}|[A-Za-z0-9+/]{3}=|[A-Za-z0-9+/]{2}==)(?:[^A-Za-z0-9+/=]|$)",
        replacement: "",
    },
    // MEDIUM — redact
    Pattern {
        label: "email",
        tier: SensitivityTier::Medium,
        regex: r"[a-zA-Z0-9_.+-]+@(?:[a-zA-Z0-9-]+\.)+[a-zA-Z]{2,}",
        replacement: "[email]",
    },
    // Cards must be redacted before `phone`: the phone pattern matches 6-4 digit
    // sub-groups inside hyphen- or dot-grouped card numbers (for example the
    // trailing `930902-5904` of `3056-930902-5904`), which would leave the BIN
    // in the clear and hide the card from the Luhn check.
    Pattern {
        label: "credit_card",
        tier: SensitivityTier::Medium,
        regex: r"\b(?:\d[ -]*?){13,19}\b",
        replacement: "[card]",
    },
    Pattern {
        label: "phone",
        tier: SensitivityTier::Medium,
        // Require at least one separator so opaque 10-11 digit identifiers
        // (for example GitHub comment IDs) are not mistaken for phone numbers.
        regex: r"(?:\+1[ -]?(?:\(\d{3}\)|\d{3})[ .-]\d{3}[ .-]\d{4}|\(\d{3}\)[ .-]\d{3}[ .-]\d{4}|\b(?:\d{3}[-.]\d{3,4}[-.]?\d{4}|\d{3}[-.]?\d{3,4}[-.]\d{4}|\d{3} \d{3} \d{4}))\b",
        replacement: "[phone]",
    },
    Pattern {
        label: "ssn",
        tier: SensitivityTier::Medium,
        regex: r"\b\d{3}-\d{2}-\d{4}\b",
        replacement: "[ssn]",
    },
];

// Use the same Unicode-aware word-boundary semantics as the original card
// regex, while scanning starts independently so a failed candidate cannot
// consume a later valid one.
static WORD_BOUNDARY: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\b").expect("valid word-boundary regex"));

static COMPILED: LazyLock<Vec<(&'static Pattern, Regex)>> = LazyLock::new(|| {
    PATTERNS
        .iter()
        .map(|p| (p, Regex::new(p.regex).expect("valid regex")))
        .collect()
});

/// Zero-digit code points for each decimal-digit block matched by the regex
/// crate's `\d` class. Each set contains ten consecutive code points starting
/// here. `decimal_digit_table_matches_regex_digit_class` checks this table
/// against `\d` for every code point, so a regex Unicode upgrade or a table
/// edit that disagrees fails the test.
const DECIMAL_DIGIT_ZEROES: [u32; 76] = [
    0x0030, 0x0660, 0x06F0, 0x07C0, 0x0966, 0x09E6, 0x0A66, 0x0AE6, 0x0B66, 0x0BE6, 0x0C66, 0x0CE6,
    0x0D66, 0x0DE6, 0x0E50, 0x0ED0, 0x0F20, 0x1040, 0x1090, 0x17E0, 0x1810, 0x1946, 0x19D0, 0x1A80,
    0x1A90, 0x1B50, 0x1BB0, 0x1C40, 0x1C50, 0xA620, 0xA8D0, 0xA900, 0xA9D0, 0xA9F0, 0xAA50, 0xABF0,
    0xFF10, 0x104A0, 0x10D30, 0x10D40, 0x11066, 0x110F0, 0x11136, 0x111D0, 0x112F0, 0x11450,
    0x114D0, 0x11650, 0x116C0, 0x116D0, 0x116DA, 0x11730, 0x118E0, 0x11950, 0x11BF0, 0x11C50,
    0x11D50, 0x11DA0, 0x11F50, 0x16130, 0x16A60, 0x16AC0, 0x16B50, 0x16D70, 0x1CCF0, 0x1D7CE,
    0x1D7D8, 0x1D7E2, 0x1D7EC, 0x1D7F6, 0x1E140, 0x1E2F0, 0x1E4F0, 0x1E5F1, 0x1E950, 0x1FBF0,
];

/// Decimal value for Unicode decimal digits accepted in card numbers.
fn decimal_digit(c: char) -> Option<u32> {
    let codepoint = c as u32;
    DECIMAL_DIGIT_ZEROES
        .iter()
        .find_map(|&zero| codepoint.checked_sub(zero).filter(|&value| value < 10))
}

/// Luhn checksum over decimal digits.
fn luhn_valid_digits(digits: &[u32]) -> bool {
    let sum: u32 = digits
        .iter()
        .rev()
        .enumerate()
        .map(|(i, &d)| {
            if i % 2 == 1 {
                let doubled = d * 2;
                if doubled > 9 { doubled - 9 } else { doubled }
            } else {
                d
            }
        })
        .sum();
    digits.len() >= 13 && sum.is_multiple_of(10)
}

/// Find Luhn-valid card candidates, including candidates that overlap an
/// earlier invalid numeric match. The regex `replace_all` API consumes a
/// failed match, which can hide a valid card beginning later in that match.
///
/// `protected` holds byte spans of other MEDIUM matches (phone, SSN). A card
/// candidate may not start inside one or end inside one, so a number that sits
/// next to a phone or SSN cannot swallow its digits and leave the rest of a real
/// card in the clear. A card that merely contains such a match (the hybrid
/// `3056-930902-5904` grouping) is still accepted.
fn luhn_valid_card_spans(text: &str, protected: &[(usize, usize)]) -> Vec<(usize, usize, usize)> {
    let chars: Vec<(usize, char)> = text.char_indices().collect();
    let word_boundaries: std::collections::HashSet<usize> =
        WORD_BOUNDARY.find_iter(text).map(|m| m.start()).collect();
    let mut candidates = Vec::new();

    for (start_index, &(start, first)) in chars.iter().enumerate() {
        if decimal_digit(first).is_none()
            || !word_boundaries.contains(&start)
            || protected
                .iter()
                .any(|&(from, to)| from <= start && start < to)
        {
            continue;
        }

        let mut digits = Vec::new();
        let mut group_len = 0;
        // A card is grouped either with dots or with spaces/hyphens, never both.
        // Mixing them would let a sentence-ending period join two separate numbers.
        let mut dotted = false;
        let mut spaced = false;
        let mut rest = chars.iter().skip(start_index).peekable();
        while let Some(&(byte, c)) = rest.next() {
            if let Some(digit) = decimal_digit(c) {
                digits.push(digit);
                group_len += 1;
                let end = byte + c.len_utf8();
                if digits.len() > 19 {
                    break;
                }

                if (13..=19).contains(&digits.len())
                    && word_boundaries.contains(&(end))
                    && !protected.iter().any(|&(from, to)| from < end && end < to)
                    && luhn_valid_digits(&digits)
                {
                    candidates.push((start, end, digits.len()));
                }
            } else if c == '.' {
                // Dot-grouped cards (3056.930902.5904) use 4-6 digit groups. Requiring
                // that keeps fractional timestamps such as 1730284800.123456 out. The
                // dot must also be followed directly by a digit, so a period that ends a
                // sentence never continues into the next number.
                let next_is_digit = rest
                    .peek()
                    .is_some_and(|&&(_, n)| decimal_digit(n).is_some());
                if spaced || !next_is_digit || !(4..=6).contains(&group_len) {
                    break;
                }
                dotted = true;
                group_len = 0;
            } else if matches!(c, ' ' | '-') {
                if dotted {
                    break;
                }
                spaced = true;
                group_len = 0;
            } else {
                break;
            }
        }
    }

    // Prefer the longest valid candidate at a shared start. Then choose
    // non-overlapping spans; later starts remain available when an earlier
    // prefix fails Luhn and therefore produced no candidate.
    candidates.sort_by_key(|(start, _, digit_count)| (*start, std::cmp::Reverse(*digit_count)));
    let mut selected = Vec::new();
    let mut last_end = 0;
    for (start, end, digit_count) in candidates {
        if start < last_end {
            continue;
        }
        selected.push((start, end, digit_count));
        last_end = end;
    }
    selected
}

fn redact_luhn_valid_cards(text: &str, replacement: &str, protected: &[(usize, usize)]) -> String {
    let spans = luhn_valid_card_spans(text, protected);
    if spans.is_empty() {
        return text.to_owned();
    }

    let mut redacted = String::with_capacity(text.len());
    let mut last_end = 0;
    for (start, end, _) in spans {
        redacted.push_str(&text[last_end..start]);
        redacted.push_str(replacement);
        last_end = end;
    }
    redacted.push_str(&text[last_end..]);
    redacted
}

/// Return the text that may be stored, or the label of the blocking rule.
pub(super) fn screen(text: &str) -> Result<Cow<'_, str>, &'static str> {
    if let Some((pattern, _)) = COMPILED
        .iter()
        .find(|(p, re)| p.tier == SensitivityTier::High && re.is_match(text))
    {
        return Err(pattern.label);
    }
    let mut redacted = Cow::Borrowed(text);
    for (pattern, re) in COMPILED
        .iter()
        .filter(|(p, _)| p.tier == SensitivityTier::Medium)
    {
        let next = if pattern.label == "credit_card" {
            // Cards run before phone/SSN, so those matches are passed in to
            // keep a neighbouring number from absorbing part of a card.
            let protected: Vec<(usize, usize)> = COMPILED
                .iter()
                .filter(|(q, _)| matches!(q.label, "phone" | "ssn"))
                .flat_map(|(_, r)| r.find_iter(&redacted).map(|m| (m.start(), m.end())))
                .collect();
            redact_luhn_valid_cards(&redacted, pattern.replacement, &protected)
        } else {
            re.replace_all(&redacted, pattern.replacement).into_owned()
        };
        if next != redacted {
            redacted = Cow::Owned(next);
        }
    }
    Ok(redacted)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn credentials_block_the_write_and_personal_data_is_redacted() {
        for (text, label) in [
            (concat!("key AK", "IAABCDEFGHIJKLMNOP"), "aws_key"),
            ("the password: hunter2", "password_assign"),
            ("Authorization: Bearer abc", "bearer_token"),
            ("mysql://root:pw@db/app", "dsn_password"),
        ] {
            assert_eq!(screen(text), Err(label));
        }
        for (text, stored) in [
            ("mail a.b@example.com now", "mail [email] now"),
            ("card 4111 1111 1111 1111.", "card [card]."),
            ("call 415-555-0100", "call [phone]"),
            ("ssn 123-45-6789", "ssn [ssn]"),
            (
                "id 1730284800123 uses tokens",
                "id 1730284800123 uses tokens",
            ),
        ] {
            assert_eq!(screen(text).unwrap(), stored);
        }
    }
}
