use astra_text_utils::credential_redaction::{
    private_key_end_markers, private_key_end_markers_bytes, private_key_header_markers,
    private_key_header_markers_bytes, redact_credentials_for_display,
    redact_credentials_for_display_streaming,
};
use astra_text_utils::live_redaction::LiveRedactor;

fn assert_hidden(input: &str, secret: &str) {
    let (redacted, count) = redact_credentials_for_display(input);
    assert!(count > 0, "credential was not recognized: {input}");
    assert!(
        !redacted.contains(secret),
        "credential remained visible: {redacted}"
    );
}

#[test]
fn redacts_pgp_private_key_blocks_and_recognizes_both_markers() {
    let body = "c3ludGhldGljLXBncC1wcml2YXRlLWtleS1ib2R5";
    let input = format!(
        "-----BEGIN PGP PRIVATE KEY BLOCK-----\nVersion: synthetic\n\n{body}\n-----END PGP PRIVATE KEY BLOCK-----"
    );

    assert_eq!(private_key_header_markers(&input).len(), 1);
    assert_eq!(private_key_end_markers(&input).len(), 1);
    assert_eq!(private_key_header_markers_bytes(input.as_bytes()).len(), 1);
    assert_eq!(private_key_end_markers_bytes(input.as_bytes()).len(), 1);
    assert_hidden(&input, body);
}

#[test]
fn redacts_fine_grained_github_personal_access_tokens() {
    let token = format!("github_pat_{}", "A".repeat(64));
    assert_hidden(&format!("token is {token}"), &token);
}

#[test]
fn password_option_does_not_consume_the_next_option() {
    let input = "demo --password --verbose";
    let (redacted, count) = redact_credentials_for_display(input);
    assert_eq!(count, 0, "a following option was treated as a password");
    assert_eq!(redacted, input);
}

#[test]
fn non_pgp_block_suffix_is_not_a_pgp_marker() {
    let input = "-----BEGIN RSA PRIVATE KEY BLOCK-----";
    assert!(private_key_header_markers(input).is_empty());
    assert!(private_key_header_markers_bytes(input.as_bytes()).is_empty());
    let end = "-----END RSA PRIVATE KEY BLOCK-----";
    assert!(private_key_end_markers(end).is_empty());
    assert!(private_key_end_markers_bytes(end.as_bytes()).is_empty());
}

#[test]
fn redacts_a_streaming_pgp_private_key_body() {
    let body = "c3ludGhldGljLXBncC1wcml2YXRlLWtleS1ib2R5";
    let input = format!("-----BEGIN PGP PRIVATE KEY BLOCK-----\n{body}");
    let (redacted, count) = redact_credentials_for_display_streaming(&input, 4096).unwrap();
    assert!(count > 0, "streaming PGP body was not recognized");
    assert!(
        !redacted.contains(body),
        "streaming PGP body remained visible"
    );
}

#[test]
fn redacts_a_streaming_pgp_header_split_at_closing_dashes() {
    let body = "c3ludGhldGljLXBncC1wcml2YXRlLWtleS1ib2R5";
    for dash_count in 1..=4 {
        let mut stream = LiveRedactor::default();
        let partial_header = format!("-----BEGIN PGP PRIVATE KEY BLOCK{}", "-".repeat(dash_count));
        let emitted = stream.append_committed(partial_header.as_bytes());
        let snapshot = stream.snapshot().text;
        assert!(
            !emitted.contains("BEGIN PGP PRIVATE KEY BLOCK")
                && !snapshot.contains("BEGIN PGP PRIVATE KEY BLOCK"),
            "partial PGP header escaped after {dash_count} closing dashes: {snapshot}"
        );

        let completion = format!(
            "{}\n{body}\n-----END PGP PRIVATE KEY BLOCK-----\n",
            "-".repeat(5 - dash_count)
        );
        let emitted = stream.append_committed(completion.as_bytes());
        let snapshot = stream.snapshot().text;
        assert!(
            !emitted.contains(body) && !snapshot.contains(body),
            "PGP body escaped after a {dash_count}-dash header split: {snapshot}"
        );
    }
}

#[test]
fn streaming_non_pgp_private_key_headers_wait_for_closing_dashes() {
    for label in ["RSA PRIVATE KEY", "EC PRIVATE KEY"] {
        for dash_count in 1..=4 {
            let partial = format!("-----BEGIN {label}{}", "-".repeat(dash_count));
            let (redacted, _) = redact_credentials_for_display_streaming(&partial, 4096).unwrap();
            assert!(
                !redacted.contains(&format!("BEGIN {label}")),
                "partial {label} header escaped after {dash_count} closing dashes: {redacted}"
            );
        }
    }
}

#[test]
fn redacts_short_http_basic_credentials() {
    let input = "Authorization: Basic dTpw";
    let (redacted, count) = redact_credentials_for_display(input);
    assert_eq!(count, 1, "short Basic credential was not recognized");
    assert!(
        !redacted.contains("dTpw"),
        "Basic credential remained visible"
    );
    assert!(redacted.contains("Authorization: Basic"));

    let (streaming, streaming_count) =
        redact_credentials_for_display_streaming(input, 4096).unwrap();
    assert_eq!(streaming_count, 1);
    assert!(!streaming.contains("dTpw"));
}

#[test]
fn redacts_unquoted_password_with_punctuation() {
    let input = "demo --password p@ssw0rd --verbose";
    let (redacted, count) = redact_credentials_for_display(input);
    assert_eq!(count, 1, "password argument was not recognized");
    assert!(!redacted.contains("p@ssw0rd"), "password remained visible");
    assert!(
        !redacted.contains("@ssw0rd"),
        "password suffix remained visible"
    );
    assert!(redacted.contains("--verbose"));

    let (streaming, streaming_count) =
        redact_credentials_for_display_streaming(input, 4096).unwrap();
    assert_eq!(streaming_count, 1);
    assert!(!streaming.contains("p@ssw0rd"));
    assert!(!streaming.contains("@ssw0rd"));
    assert!(streaming.contains("--verbose"));
}

#[test]
fn redacts_password_starting_with_punctuation() {
    let input = "demo --password @secret --verbose";
    let (redacted, count) = redact_credentials_for_display(input);
    assert_eq!(count, 1, "punctuation-prefixed password was not recognized");
    assert!(!redacted.contains("@secret"), "password remained visible");
    assert!(redacted.contains("--verbose"));

    let (streaming, streaming_count) =
        redact_credentials_for_display_streaming(input, 4096).unwrap();
    assert_eq!(streaming_count, 1);
    assert!(!streaming.contains("@secret"));
    assert!(streaming.contains("--verbose"));
}

#[test]
fn redacts_hyphenated_password_after_equals() {
    let input = "demo --password=-secret --verbose";
    let (redacted, count) = redact_credentials_for_display(input);
    assert!(
        count > 0,
        "equals-form hyphenated password was not recognized: {redacted}"
    );
    assert!(!redacted.contains("-secret"), "{redacted}");
    assert!(redacted.contains("--verbose"));

    let (streaming, streaming_count) =
        redact_credentials_for_display_streaming(input, 4096).unwrap();
    assert_eq!(streaming_count, 1);
    assert!(!streaming.contains("-secret"), "{streaming}");
    assert!(streaming.contains("--verbose"));
}

#[test]
fn redacts_escaped_quotes_in_password_values() {
    for input in [
        r#"tool --password "abc\"def" --verbose"#,
        r#"tool --password 'abc\'def' --verbose"#,
    ] {
        let (redacted, count) = redact_credentials_for_display(input);
        assert_eq!(
            count, 1,
            "escaped-quote password was not recognized: {input}"
        );
        assert!(
            !redacted.contains("def"),
            "password suffix remained visible: {redacted}"
        );
        assert!(redacted.contains("--verbose"));

        let (streaming, streaming_count) =
            redact_credentials_for_display_streaming(input, 4096).unwrap();
        assert_eq!(streaming_count, 1);
        assert!(
            !streaming.contains("def"),
            "streaming password suffix remained visible: {streaming}"
        );
        assert!(streaming.contains("--verbose"));
    }
}

#[test]
fn redacts_bare_provider_tokens() {
    for prefix in ["sk-proj-", "sk-ant-", "glpat-"] {
        let token = format!("{prefix}{}", "aB3_".repeat(12));
        assert_hidden(&format!("credential: {token}"), &token);
    }
    for prefix in ["xoxb-", "xoxp-"] {
        let token = format!("{prefix}{}", "aB3".repeat(16));
        assert_hidden(&format!("credential: {token}"), &token);
    }
}

#[test]
fn streaming_redacts_partial_provider_tokens_and_short_passwords() {
    let token = format!("github_pat_{}", "A".repeat(12));
    let input = format!("token {token}");
    let (redacted, count) = redact_credentials_for_display_streaming(&input, 4096).unwrap();
    assert!(count > 0);
    assert!(!redacted.contains(&token));

    let (redacted, count) = redact_credentials_for_display_streaming("--password x", 4096).unwrap();
    assert!(count > 0);
    assert!(!redacted.contains("password x"));
}

#[test]
fn redacts_http_basic_credentials_but_preserves_the_scheme() {
    let secret = "dXNlcjpwYXNzd29yZA==";
    let input = format!("Authorization: Basic {secret}");
    let (redacted, count) = redact_credentials_for_display(&input);

    assert!(count > 0);
    assert!(!redacted.contains(secret));
    assert!(redacted.contains("Authorization: Basic "));
}

#[test]
fn redacts_explicit_password_arguments_including_short_and_quoted_values() {
    for (input, secret) in [
        ("tool --password=hunter2 --verbose", "hunter2"),
        ("tool --password x --verbose", "x"),
        ("tool --password='two words' --verbose", "two words"),
    ] {
        assert_hidden(input, secret);
    }
}
