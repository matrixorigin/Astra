use super::spawn_mock;
use crate::cli::cli_config::cli_args::Command;
use crate::cli::command_router::execute_cli_command;
use crate::cli::session::session_state::SessionState;
use crate::tests::isolate_credentials;
use axum::{Router, routing::get};

// ── command_router ────────────────────────────────────────────────────

#[serial_test::serial]
#[tokio::test]
async fn execute_cli_health_command_reports_healthy_without_auth() {
    let _creds_dir = isolate_credentials();
    let app = Router::new().route(
        "/health",
        get(|| async { axum::Json(serde_json::json!({"status": "ok"})) }),
    );
    let base = spawn_mock(app).await;
    let api = astra_thin_client::ThinClient::new(&base, None).unwrap();
    let result = execute_cli_command(
        Some(Command::Health),
        Some("nonexistent-profile".to_string()),
        None,
        false,
        None,
        &api,
        false,
        &crate::cli::cli_config::cli_context::CliContext::default(),
    )
    .await;
    assert_eq!(result.unwrap(), crate::cli::exit_code::ExitCode::Success);
}

#[serial_test::serial]
#[tokio::test]
async fn execute_cli_health_command_fails_for_unhealthy_service() {
    let _creds_dir = isolate_credentials();
    let app = Router::new().route(
        "/health",
        get(|| async { axum::Json(serde_json::json!({"status": "unhealthy"})) }),
    );
    let base = spawn_mock(app).await;
    let api = astra_thin_client::ThinClient::new(&base, None).unwrap();
    let result = execute_cli_command(
        Some(Command::Health),
        Some("nonexistent-profile".to_string()),
        None,
        false,
        None,
        &api,
        false,
        &crate::cli::cli_config::cli_context::CliContext::default(),
    )
    .await;
    assert_eq!(result.unwrap(), crate::cli::exit_code::ExitCode::ApiError);
}

// ── chat_turn pure functions ──────────────────────────────────────────

#[test]
fn prepare_input_keeps_plain_user_message() {
    let state = SessionState::default();
    for message in [
        "hello",
        "review @url:https://example.com/reference",
        "explain @README.md",
        "review @file:src/main.rs:10-20",
        "review @folder:src",
        "review @diff",
        "review @staged",
    ] {
        let result = crate::cli::session::session_input::prepare_input(message, &state);
        assert_eq!(result.user_message, message);
        assert!(result.runtime_required_texts.is_empty());
    }
}

#[test]
fn history_as_messages_normal_turns() {
    let history = vec![
        ("q1".to_string(), "a1".to_string()),
        ("q2".to_string(), "a2".to_string()),
    ];
    let msgs = crate::cli::session::session_projection::history_as_messages(&history);
    assert_eq!(msgs.len(), 4);
    assert_eq!(msgs[0]["role"], "user");
    assert_eq!(msgs[1]["role"], "assistant");
}

#[test]
fn history_as_messages_compacted_turn() {
    let history = vec![("".to_string(), "summary".to_string())];
    let msgs = crate::cli::session::session_projection::history_as_messages(&history);
    assert_eq!(msgs.len(), 1);
    assert_eq!(msgs[0]["role"], "assistant");
}

#[tokio::test]
async fn memory_command_forwards_list_options_and_reports_show_and_forget_failures() {
    use crate::cli::cli_config::cli_args::Cli;
    use crate::cli::slash::slash_memory::execute_memory_command;
    use clap::Parser;
    use serde_json::json;
    use wiremock::matchers::{body_json, method, path, query_param};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    let server = MockServer::start().await;
    let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
    let invoke = |args: &[&str]| {
        let cli = Cli::try_parse_from(["astra", "memory"].into_iter().chain(args.iter().copied()))
            .unwrap();
        let Some(Command::Memory(args)) = cli.command else {
            panic!("expected memory command");
        };
        execute_memory_command(&api, "fixture-token", args.command)
    };
    for (args, limit) in [
        (&[][..], "20"),
        (&["list", "--type", "semantic", "--limit", "3"][..], "3"),
    ] {
        let mut mock = Mock::given(method("GET"))
            .and(path("/memory/list"))
            .and(query_param("limit", limit));
        if limit == "3" {
            mock = mock.and(query_param("memory_type", "semantic"));
        }
        mock.respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "items":[{"memory_id":"known","memory_type":"semantic","content":"synthetic preference"}],
            "next_cursor":null
        }))).expect(1).mount(&server).await;
        invoke(args).await.unwrap();
    }

    Mock::given(method("GET"))
        .and(path("/memory/list"))
        .and(query_param("memory_type", "working"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "items":[{"memory_id":"unknown","content":"missing type"}],"next_cursor":null
        })))
        .expect(1)
        .mount(&server)
        .await;
    assert!(
        invoke(&["list", "--type", "working", "--limit", "1"])
            .await
            .unwrap_err()
            .contains("unexpected type")
    );

    let cursor = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    for (page, reason) in [
        (
            json!({"items":[{"memory_id":cursor,"content":"same page"}],"next_cursor":cursor}),
            "inconsistent page",
        ),
        (
            json!({"items":[{"memory_id":"other","content":"note"}],"next_cursor":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}),
            "inconsistent page",
        ),
        (
            json!({"items":[{"memory_id":"m"}],"next_cursor":null}),
            "without content",
        ),
        (
            json!({"items":[],"next_cursor":null,"skipped":true}),
            "not confirmed",
        ),
    ] {
        let _page = Mock::given(method("GET"))
            .and(path("/memory/list"))
            .and(query_param("limit", "2"))
            .respond_with(ResponseTemplate::new(200).set_body_json(page))
            .expect(1)
            .mount_as_scoped(&server)
            .await;
        assert!(
            invoke(&["list", "--limit", "2", "--cursor", cursor])
                .await
                .unwrap_err()
                .contains(reason)
        );
    }

    for (id, body) in [
        (
            "known",
            json!({"memory_id":"known","content":"synthetic preference"}),
        ),
        ("missing", serde_json::Value::Null),
        ("mismatch", json!({"memory_id":"another","content":"other"})),
        ("malformed", json!({"memory_id":"malformed"})),
    ] {
        Mock::given(method("GET"))
            .and(path(format!("/memory/expand/{id}")))
            .respond_with(ResponseTemplate::new(200).set_body_json(body))
            .expect(1)
            .mount(&server)
            .await;
    }
    invoke(&["show", "known"]).await.unwrap();
    assert_eq!(
        invoke(&["show", "missing"]).await.unwrap_err(),
        "Memory not found."
    );

    assert!(
        invoke(&["show", "mismatch"])
            .await
            .unwrap_err()
            .contains("requested ID")
    );
    assert!(
        invoke(&["show", "malformed"])
            .await
            .unwrap_err()
            .contains("content")
    );

    for (id, response) in [
        (
            "partial",
            ResponseTemplate::new(206).set_body_json(
                json!({"status":"completed","deleted_count":1,"unresolved_count":0}),
            ),
        ),
        (
            "accepted",
            ResponseTemplate::new(202).set_body_json(
                json!({"status":"completed","deleted_count":1,"unresolved_count":0}),
            ),
        ),
        (
            "known",
            ResponseTemplate::new(200).set_body_json(
                json!({"status":"completed","deleted_count":1,"unresolved_count":0}),
            ),
        ),
        (
            "missing",
            ResponseTemplate::new(404).set_body_json(json!({"detail":"Memory not found"})),
        ),
        (
            "pending",
            ResponseTemplate::new(200).set_body_json(json!({"status":"accepted"})),
        ),
    ] {
        Mock::given(method("POST"))
            .and(path("/memory/purge"))
            .and(body_json(
                json!({"memory_ids":[id],"reason":"synthetic test"}),
            ))
            .respond_with(response)
            .expect(1)
            .mount(&server)
            .await;
    }
    for id in ["accepted", "partial"] {
        assert!(
            invoke(&["forget", id, "--reason", "synthetic test"])
                .await
                .is_err()
        );
    }
    invoke(&["forget", "known", "--reason", "synthetic test"])
        .await
        .unwrap();
    assert!(
        invoke(&["forget", "missing", "--reason", "synthetic test"])
            .await
            .unwrap_err()
            .contains("Memory not found")
    );
    assert!(
        invoke(&["forget", "pending", "--reason", "synthetic test"])
            .await
            .unwrap_err()
            .contains("not confirmed deleted")
    );
}

#[tokio::test]
async fn memory_search_distinguishes_no_matches_from_failed_requests() {
    use serde_json::json;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};
    let server = MockServer::start().await;
    let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
    use crate::cli::cli_config::cli_args::{MemorySearchArgs, MemorySubcommand};
    use crate::cli::slash::slash_memory::execute_memory_command;
    for (query, response, expected_error) in [
        (
            "two words",
            ResponseTemplate::new(200).set_body_json(json!([])),
            None,
        ),
        (
            "oversized",
            ResponseTemplate::new(200).set_body_bytes(vec![
                b' ';
                astra_server_types::MEMORY_LIST_MAX_RESPONSE_BYTES
                    + 1
            ]),
            Some("byte capture limit"),
        ),
        (
            "retired",
            ResponseTemplate::new(200).set_body_json(json!([{
                "memory_id":"m","memory_type":"profile","content":"stale","is_active":false
            }])),
            Some("inactive or unconfirmed"),
        ),
        (
            "conflict",
            ResponseTemplate::new(200).set_body_json(json!([
                {"memory_id":"m","memory_type":"profile","content":"old"},
                {"memory_id":"m","memory_type":"profile","content":"new"}
            ])),
            Some("conflicting versions"),
        ),
        (
            "wrong type",
            ResponseTemplate::new(200)
                .set_body_json(json!([{"memory_id":"m","memory_type":"working"}])),
            Some("unexpected type"),
        ),
        (
            "rejected",
            ResponseTemplate::new(403),
            Some("Memory search failed"),
        ),
        (
            "invalid",
            ResponseTemplate::new(200).set_body_json(json!({})),
            Some("Invalid memory search response"),
        ),
    ] {
        Mock::given(method("POST"))
            .and(path("/memory/search"))
            .and(wiremock::matchers::body_partial_json(
                json!({"query":query,"memory_types":["profile"]}),
            ))
            .respond_with(response)
            .expect(1)
            .mount(&server)
            .await;
        let result = execute_memory_command(
            &api,
            "fixture-token",
            Some(MemorySubcommand::Search(MemorySearchArgs {
                memory_type: Some("profile".into()),
                query: vec![query.into()],
            })),
        )
        .await;
        match expected_error {
            Some(message) => assert!(result.unwrap_err().contains(message)),
            None => result.unwrap(),
        }
    }
    assert!(
        execute_memory_command(
            &api,
            "fixture-token",
            Some(MemorySubcommand::Search(MemorySearchArgs {
                memory_type: Some("profile".into()),
                query: vec![String::new()]
            }))
        )
        .await
        .is_err()
    );
}
