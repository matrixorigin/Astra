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
fn preserves_auth_scheme_and_options_in_complete_and_streamed_output() {
    for (prefix, value) in [
        ("Authorization: Basic ", "dTpw"),
        ("Proxy-Authorization: basic ", "dXNlcjpwYXNzd29yZA=="),
        ("demo --password ", "p@ssw0rd"),
        ("demo --password ", "@secret"),
        ("demo --passwd=", "-secret"),
        ("demo --password=", "--value"),
        ("demo --passphrase ", "x"),
        ("demo --password=", "'two words'"),
        ("demo --password ", r#""abc\"def""#),
        ("demo -passphrase ", r#"'abc\'def'"#),
    ] {
        let input = format!("{prefix}{value} --verbose");
        for (output, count) in [
            redact_credentials_for_display(&input),
            redact_credentials_for_display_streaming(&input, 4096).unwrap(),
        ] {
            assert_eq!(count, 1, "{output}");
            let mask = output
                .strip_prefix(prefix)
                .and_then(|s| s.strip_suffix(" --verbose"))
                .expect("surrounding evidence preserved");
            assert!(
                matches!(
                    mask,
                    "[REDACTED:HTTP_BASIC_AUTH]" | "[REDACTED:PASSWORD_ARGUMENT]"
                ),
                "{output}"
            );
        }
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
fn password_arguments_preserve_shell_and_json_evidence() {
    let mask = "[REDACTED:PASSWORD_ARGUMENT]";
    for (raw, expected) in [
        (
            r#"{"cmd":"demo --password sample","exit":1,"status":"failed"}"#,
            r#"{"cmd":"demo --password MASK","exit":1,"status":"failed"}"#,
        ),
        (
            r#"{"cmd":"demo --passwd=\"two words\"","ok":false}"#,
            r#"{"cmd":"demo --passwd=MASK","ok":false}"#,
        ),
        (
            "demo --password sample;echo failed",
            "demo --password MASK;echo failed",
        ),
        ("demo --password=sample|wc -c", "demo --password=MASK|wc -c"),
        (
            "demo --password 'a;b | c'&&exit 4",
            "demo --password MASK&&exit 4",
        ),
        (
            r"demo --password two\ words 2>out",
            "demo --password MASK 2>out",
        ),
        (
            r#"demo --password=one"two three"'four' && go"#,
            "demo --password=MASK && go",
        ),
        (
            r#"demo --password 'two words'tail;echo ok"#,
            "demo --password MASK;echo ok",
        ),
        ("--password=long-synthetic-value|wc", "--password=MASK|wc"),
        ("change-password settings", "change-password settings"),
        (
            "task-proj-12345678901234567890",
            "task-proj-12345678901234567890",
        ),
        ("task-proj-demo pending", "task-proj-demo pending"),
    ] {
        let expected = expected.replace("MASK", mask);
        let rendered = redact_credentials_for_display(raw).0;
        assert_eq!(rendered, expected, "{raw}");
        if raw.starts_with('{') {
            assert!(serde_json::from_str::<serde_json::Value>(&rendered).is_ok());
        }
        assert_eq!(
            redact_credentials_for_display_streaming(raw, 4096)
                .unwrap()
                .0,
            expected,
            "{raw}"
        );
        let mut live = LiveRedactor::default();
        for byte in raw.as_bytes() {
            live.append(std::slice::from_ref(byte));
        }
        assert_eq!(live.snapshot().text, expected, "{raw}");
    }
}
