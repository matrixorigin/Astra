use crate::cli::{
    cli_config::cli_utils::{map_thin_err, urlencoding},
    session::session_state::SessionState,
};

use astra_thin_client::SessionCreateRequest;

/// Create a fresh server session without publishing it as the profile's
/// resumable session yet. The identity is provisional until its first turn is
/// durably admitted; this prevents an admission failure from making an empty
/// draft the next process's implicit recovery target.
pub(crate) async fn create_server_session_identity(
    api: &astra_thin_client::ThinClient,
    token: &str,
) -> Result<String, String> {
    create_server_session(api, token, SessionCreateRequest::default()).await
}

pub(crate) async fn create_server_session(
    api: &astra_thin_client::ThinClient,
    token: &str,
    mut request: SessionCreateRequest,
) -> Result<String, String> {
    // Known MOI providers require a per-creation reference. Ordinary Astra
    // requests must omit it, since the Server owns provider authorization.
    if token.starts_with("moi-user-token-v1.")
        || crate::cli::runner_terminal_auth::is_terminal_token(token)
    {
        request
            .client_session_ref
            .get_or_insert_with(|| uuid::Uuid::new_v4().to_string());
    }
    let value = api
        .create_session(Some(token), &request)
        .await
        .map_err(map_thin_err)?;
    let session_id = value
        .get("session_id")
        .or_else(|| value.get("id"))
        .and_then(|value| value.as_str())
        .filter(|session_id| !session_id.trim().is_empty())
        .ok_or_else(|| "session service returned no session identity".to_string())?
        .to_string();

    Ok(session_id)
}

/// Retain a Runner session creation reference while its response may be lost.
/// The pending slot belongs to one creation intent on the current attachment.
async fn create_server_session_for_intent(
    api: &astra_thin_client::ThinClient,
    token: &str,
    pending_ref: &mut Option<String>,
) -> Result<String, String> {
    let mut request = SessionCreateRequest::default();
    if crate::cli::runner_terminal_auth::is_terminal_token(token) {
        request.client_session_ref = Some(
            pending_ref
                .get_or_insert_with(|| uuid::Uuid::new_v4().to_string())
                .clone(),
        );
    }
    create_server_session(api, token, request).await
}

/// Bind the first authoritative identity to an otherwise sessionless runtime.
///
/// Startup may already have installed long-lived producers (notably the
/// dynamic-agent spawner) against the pristine session-scoped registries.
/// Initial identity discovery is not a session transition, so rotating those
/// registries here would split producers from their consumers. Actual session
/// transitions continue to go through [`start_fresh_session`].
pub(crate) async fn bind_initial_session(
    api: &astra_thin_client::ThinClient,
    _profile: Option<&str>,
    token: &str,
    state: &mut SessionState,
) -> Result<String, String> {
    if state.session_id.is_some()
        || state.run_id.is_some()
        || state.turn != 0
        || !state.history.is_empty()
    {
        return Err("initial session identity requires a pristine sessionless runtime".to_string());
    }
    let (config, version) =
        crate::cli::session::session_startup::prepare_session_runtime_config(state, None)?;
    let session_id =
        create_server_session_for_intent(api, token, &mut state.pending_initial_session_ref)
            .await?;
    state.set_session_id(session_id.clone());
    crate::cli::session::session_startup::apply_session_runtime_config(state, config, version);
    crate::cli::session::session_startup::initialize_journal_for_launch_pub(state, &session_id);
    state.remember_bound_session_model(&session_id);
    Ok(session_id)
}

pub(crate) async fn start_fresh_session(
    api: &astra_thin_client::ThinClient,
    token: &str,
    state: &mut SessionState,
) -> Result<String, String> {
    let (config, version) =
        crate::cli::session::session_startup::prepare_session_runtime_config(state, None)?;
    let preferred = state.model_preference_for_rebind(None).await;
    let session_id =
        create_server_session_for_intent(api, token, &mut state.pending_fresh_session_ref).await?;
    state.prepare_for_session_rebind().await;
    state.reset_for_new_session();
    if let Some(choice) = preferred {
        state.apply_saved_model(choice);
    } else {
        state.drop_previous_model_preference();
    }
    state.set_session_id(session_id.clone());
    crate::cli::session::session_startup::apply_session_runtime_config(state, config, version);
    crate::cli::session::session_startup::initialize_journal_for_launch_pub(state, &session_id);
    state.remember_bound_session_model(&session_id);
    Ok(session_id)
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ParsedReflectArgs {
    topic: String,
    facet: Option<String>,
    depth: String,
    question: Option<String>,
    diff: bool,
}

impl ParsedReflectArgs {
    fn request(&self, last_n: i32) -> astra_services::reflect::ReflectRequest {
        astra_services::reflect::ReflectRequest::from_observation_params(
            Some(self.topic.as_str()),
            self.facet.as_deref(),
            Some(self.depth.as_str()),
            None,
            last_n,
            self.question.as_deref().unwrap_or(""),
        )
    }
}

/// Authoritative source used to build a user-visible reflection. The source is
/// part of the result because an equivalent-looking report from a local journal
/// versus the server has different freshness and recovery guarantees.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReflectEvidenceSource {
    LocalArtifacts,
    Server,
}

/// A read-only reflection result. It deliberately contains no apply/mutation
/// action: plan, task, memory, and permission changes remain separate typed
/// workflows that can consume its evidence later.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ReflectSurface {
    Diff {
        body: String,
    },
    Report {
        session_id: String,
        source: ReflectEvidenceSource,
        body: String,
    },
}

/// Load a reflection through the same fallback order in every interactive
/// surface: local canonical artifacts first, then the durable server only when
/// local state is absent. Local corruption remains an error instead of being
/// hidden by a remote result.
pub(crate) async fn load_reflect_surface(
    state: &SessionState,
    api: &astra_thin_client::ThinClient,
    profile: Option<&str>,
    token: Option<&str>,
    arg: &str,
) -> Result<ReflectSurface, String> {
    let session_id = state
        .session_id
        .as_deref()
        .filter(|session_id| !session_id.trim().is_empty())
        .ok_or_else(|| "Reflect needs an active session.".to_string())?
        .to_string();
    let reflect_args = parse_reflect_args(arg);

    if reflect_args.diff {
        return Ok(ReflectSurface::Diff {
            body: render_reflect_diff(state),
        });
    }

    load_reflect_report_for_session_with_args(&session_id, api, profile, token, reflect_args).await
}

/// Whether a reflection request is the local, immediately available diff
/// variant. The workbench uses this to keep purely local inspection on the
/// input path while scheduling report retrieval as a background effect.
pub(crate) fn is_reflect_diff_request(arg: &str) -> bool {
    parse_reflect_args(arg).diff
}

/// Load a read-only reflection report for an already captured session
/// identity. This keeps local-artifact-first fallback identical across CLI,
/// Server Only and Edge+Server without retaining a mutable `SessionState`
/// borrow while filesystem or server evidence is pending.
pub(crate) async fn load_reflect_report_for_session(
    session_id: &str,
    api: &astra_thin_client::ThinClient,
    profile: Option<&str>,
    token: Option<&str>,
    arg: &str,
) -> Result<ReflectSurface, String> {
    let reflect_args = parse_reflect_args(arg);
    if reflect_args.diff {
        return Err("Reflection diff needs the live session state.".into());
    }
    load_reflect_report_for_session_with_args(session_id, api, profile, token, reflect_args).await
}

async fn load_reflect_report_for_session_with_args(
    session_id: &str,
    api: &astra_thin_client::ThinClient,
    profile: Option<&str>,
    token: Option<&str>,
    reflect_args: ParsedReflectArgs,
) -> Result<ReflectSurface, String> {
    if let Some(body) =
        crate::cli::self_command::try_render_reflect_surface_for_session_with_profile(
            session_id,
            reflect_args.request(20),
            profile,
        )
        .await?
    {
        return Ok(ReflectSurface::Report {
            session_id: session_id.to_string(),
            source: ReflectEvidenceSource::LocalArtifacts,
            body,
        });
    }

    let token = token.ok_or_else(|| {
        "Reflect needs local session artifacts or a logged-in server session.".to_string()
    })?;
    let rel = reflect_request_path(session_id, &reflect_args);
    let body = api
        .get_authed_path_text(token, &rel)
        .await
        .map_err(|error| format!("Reflect failed: {error}"))?;
    Ok(ReflectSurface::Report {
        session_id: session_id.to_string(),
        source: ReflectEvidenceSource::Server,
        body,
    })
}

fn reflect_request_path(session_id: &str, reflect_args: &ParsedReflectArgs) -> String {
    let mut rel = astra_thin_client::paths::chat_session_reflect(session_id)
        .trim_start_matches('/')
        .to_string();
    let mut query_parts: Vec<String> = Vec::new();
    if reflect_args.topic != "overview" {
        query_parts.push(format!("topic={}", urlencoding(&reflect_args.topic)));
    }
    if let Some(facet) = reflect_args.facet.as_deref() {
        query_parts.push(format!("facet={}", urlencoding(facet)));
    }
    if reflect_args.depth != "diagnostic" {
        query_parts.push(format!("depth={}", urlencoding(&reflect_args.depth)));
    }
    if let Some(question) = reflect_args
        .question
        .as_deref()
        .filter(|question| !question.is_empty())
    {
        query_parts.push(format!("question={}", urlencoding(question)));
    }
    if !query_parts.is_empty() {
        rel = format!("{rel}?{}", query_parts.join("&"));
    }
    rel
}

fn parse_reflect_args(arg: &str) -> ParsedReflectArgs {
    let trimmed = arg.trim();
    if trimmed.is_empty() {
        return ParsedReflectArgs {
            topic: "overview".to_string(),
            facet: None,
            depth: "diagnostic".to_string(),
            question: None,
            diff: false,
        };
    }

    let tokens: Vec<&str> = trimmed.split_whitespace().collect();
    let first = normalize_reflect_token(tokens[0]);
    if first == "diff" {
        return ParsedReflectArgs {
            topic: "overview".to_string(),
            facet: None,
            depth: "diagnostic".to_string(),
            question: None,
            diff: true,
        };
    }

    let mut topic = "overview".to_string();
    let mut facet = None;
    let mut depth = "diagnostic".to_string();
    let mut question_start = 0usize;
    let mut parsed_topic = false;

    if let Some((head, tail)) = first.split_once('/')
        && is_reflect_topic(head)
    {
        topic = head.to_string();
        parsed_topic = true;
        if !tail.is_empty() {
            facet = Some(tail.to_string());
        }
        question_start = 1;
    } else if is_reflect_topic(&first) {
        topic = first.clone();
        parsed_topic = true;
        question_start = 1;
    }

    if parsed_topic && facet.is_none() && question_start < tokens.len() {
        let candidate = normalize_reflect_token(tokens[question_start]);
        if is_reflect_facet(&candidate) {
            facet = Some(candidate);
            question_start += 1;
        }
    }

    if question_start < tokens.len() {
        let candidate = normalize_reflect_token(tokens[question_start]);
        if is_reflect_depth(&candidate) {
            depth = candidate;
            question_start += 1;
        }
    } else if !parsed_topic && is_reflect_depth(&first) {
        depth = first;
        question_start = 1;
    }

    let question = (question_start < tokens.len()).then(|| tokens[question_start..].join(" "));

    ParsedReflectArgs {
        topic,
        facet,
        depth,
        question,
        diff: false,
    }
}

fn normalize_reflect_token(token: &str) -> String {
    token.trim().to_ascii_lowercase().replace('-', "_")
}

fn is_reflect_topic(token: &str) -> bool {
    matches!(token, "overview" | "runtime" | "execution" | "knowledge")
}

fn is_reflect_depth(token: &str) -> bool {
    matches!(token, "hint" | "summary" | "diagnostic" | "forensic")
}

fn is_reflect_facet(token: &str) -> bool {
    matches!(
        token,
        "overview"
            | "summary"
            | "question"
            | "errors"
            | "failures"
            | "tools"
            | "trace"
            | "performance"
            | "latency"
            | "cost"
            | "context"
            | "memory"
            | "progress"
            | "loop"
            | "cache"
    )
}

/// Render a compact diff view of what the agent has learned this session
/// vs the last cloud-synced baseline. Auto-populated — reads directly
/// from `SessionState` without any new plumbing.
///
/// Output enumerates tool-health entries whose execution failure rate, call
/// count, input-validation rejects, or presence changed since last sync.
/// When nothing changed (e.g. fresh session) the output is an explicit
/// "no delta" line.
pub(crate) fn render_reflect_diff(state: &SessionState) -> String {
    use std::collections::HashMap;
    use std::fmt::Write;

    let mut out = String::new();
    let sep = "─".repeat(38);
    let _ = writeln!(out, "\n  ─── reflect diff {sep}");

    let synced: HashMap<&str, &astra_turn_core::tool_health_persistence::ToolHealthEntry> = state
        .synced_tool_health_entries
        .iter()
        .map(|e| (e.name.as_str(), e))
        .collect();

    let mut rows: Vec<String> = Vec::new();
    for cur in &state.tool_health_entries {
        match synced.get(cur.name.as_str()) {
            None => {
                rows.push(format!(
                    "  + {name:20}  new · {calls} calls · {rate:.0}% fail · {invalid} input rejects",
                    name = cur.name,
                    calls = cur.total_calls,
                    rate = cur.failure_rate * 100.0,
                    invalid = cur.input_validation_failures,
                ));
            }
            Some(prev) => {
                let rate_delta = cur.failure_rate - prev.failure_rate;
                let call_delta = cur.total_calls as i64 - prev.total_calls as i64;
                let invalid_delta =
                    cur.input_validation_failures as i64 - prev.input_validation_failures as i64;
                if call_delta == 0 && rate_delta.abs() < 0.005 && invalid_delta == 0 {
                    continue;
                }
                let sign = if rate_delta >= 0.0 { "+" } else { "" };
                rows.push(format!(
                    "  ~ {name:20}  Δcalls {call_delta:+} · Δfail {sign}{rate:.0}% (now {now:.0}%) · Δinput {invalid_delta:+}",
                    name = cur.name,
                    rate = rate_delta * 100.0,
                    now = cur.failure_rate * 100.0,
                    invalid_delta = invalid_delta,
                ));
            }
        }
    }

    if rows.is_empty() {
        let _ = writeln!(
            out,
            "  no delta since last sync · {} tools tracked",
            state.tool_health_entries.len()
        );
    } else {
        for row in rows {
            let _ = writeln!(out, "{row}");
        }
    }
    out
}

/// Decode the current reflection contract. Callers retain this typed payload
/// until presentation so evidence, scope, and advisory proposals cannot be
/// mistaken for a flat diagnostic text blob.
pub(crate) fn parse_reflection_report(
    body: &str,
) -> Result<astra_services::reflect::ReflectReport, String> {
    serde_json::from_str(body)
        .map_err(|error| format!("Reflection returned an invalid typed report: {error}"))
}

#[cfg(test)]
mod tests {
    use super::{SessionState, parse_reflect_args, parse_reflection_report, render_reflect_diff};

    #[tokio::test]
    async fn moi_session_creation_sends_one_reference_and_preserves_work_fields() {
        use serde_json::json;
        use wiremock::{
            Mock, MockServer, ResponseTemplate,
            matchers::{method, path},
        };
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/sessions"))
            .respond_with(ResponseTemplate::new(201).set_body_json(json!({"session_id":"new"})))
            .expect(2)
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        for token in [
            "moi-user-token-v1.synthetic",
            "moi-runner-terminal-v1.synthetic",
        ] {
            super::create_server_session(
                &api,
                token,
                super::SessionCreateRequest {
                    title: Some("Work".into()),
                    metadata: Some(serde_json::Map::from_iter([(
                        "created_by".into(),
                        json!("tui_work_start"),
                    )])),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        }
        let mut refs = std::collections::HashSet::new();
        for request in server.received_requests().await.unwrap() {
            let body: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
            let reference =
                uuid::Uuid::parse_str(body["client_session_ref"].as_str().unwrap()).unwrap();
            assert!(refs.insert(reference));
            assert_eq!(body["title"], "Work");
            assert_eq!(body["metadata"]["created_by"], "tui_work_start");
        }
    }

    #[tokio::test]
    async fn runner_terminal_retries_initial_session_with_the_same_reference() {
        use wiremock::{
            Mock, MockServer, ResponseTemplate,
            matchers::{method, path},
        };

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/sessions"))
            .respond_with(ResponseTemplate::new(503))
            .expect(2)
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let token = "moi-runner-terminal-v1.synthetic";
        let mut state = SessionState::default();
        for _ in 0..2 {
            assert!(
                super::bind_initial_session(&api, None, token, &mut state)
                    .await
                    .is_err()
            );
            assert!(state.session_id.is_none());
        }
        let requests = server.received_requests().await.unwrap();
        let references: Vec<_> = requests
            .iter()
            .map(|request| {
                let body: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
                uuid::Uuid::parse_str(body["client_session_ref"].as_str().unwrap()).unwrap()
            })
            .collect();
        assert_eq!(references[0], references[1]);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn runner_terminal_clear_retries_the_same_creation_and_then_starts_a_new_one() {
        use std::sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        };
        use wiremock::{
            Mock, MockServer, Request, ResponseTemplate,
            matchers::{method, path},
        };

        let (_sessions, _journal) = crate::tests::isolated_sessions_dir();
        let _home = crate::test_utils::HomeGuard::temp();
        let server = MockServer::start().await;
        let first = Arc::new(AtomicBool::new(true));
        Mock::given(method("POST"))
            .and(path("/sessions"))
            .respond_with(move |request: &Request| {
                let body: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
                let reference = body["client_session_ref"].as_str().unwrap();
                // The server derives the committed session identity from the reference.
                let response = serde_json::json!({"session_id": reference});
                if first.swap(false, Ordering::Relaxed) {
                    ResponseTemplate::new(503)
                } else {
                    ResponseTemplate::new(201).set_body_json(response)
                }
            })
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let token = "moi-runner-terminal-v1.synthetic";
        let mut state = SessionState::default();
        state.set_session_id("existing");
        assert!(
            super::start_fresh_session(&api, token, &mut state)
                .await
                .is_err()
        );
        assert_eq!(state.session_id.as_deref(), Some("existing"));
        let recovered = super::start_fresh_session(&api, token, &mut state)
            .await
            .unwrap();
        assert_eq!(state.session_id.as_deref(), Some(recovered.as_str()));
        let committed_reference = |request: &Request| {
            let body: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
            body["client_session_ref"].as_str().unwrap().to_owned()
        };
        let requests = server.received_requests().await.unwrap();
        assert_eq!(recovered, committed_reference(&requests[0]));
        assert_eq!(recovered, committed_reference(&requests[1]));
        let next = super::start_fresh_session(&api, token, &mut state)
            .await
            .unwrap();
        assert_ne!(recovered, next);
        assert_eq!(state.session_id.as_deref(), Some(next.as_str()));
    }

    #[tokio::test]
    async fn session_creation_uses_a_plain_request() {
        use wiremock::{
            Mock, MockServer, ResponseTemplate,
            matchers::{body_json, method, path},
        };
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/sessions"))
            .and(body_json(serde_json::json!({})))
            .respond_with(
                ResponseTemplate::new(201).set_body_json(serde_json::json!({"session_id":"new"})),
            )
            .expect(1)
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        assert_eq!(
            super::create_server_session_identity(&api, "token")
                .await
                .unwrap(),
            "new"
        );
    }

    #[test]
    fn parse_reflect_args_recognises_diff_branch() {
        let args = parse_reflect_args("diff");
        assert!(args.diff);
        assert_eq!(args.topic, "overview");
        assert_eq!(args.facet, None);
        assert_eq!(args.depth, "diagnostic");
        assert_eq!(args.question, None);
    }

    #[test]
    fn reflection_parser_preserves_typed_evidence_and_advisory_proposals() {
        let body = serde_json::json!({
            "schema_version": 1,
            "tool": "reflect",
            "session_id": "74eff903-30bb-45df-b36d-5826f1a4638c",
            "analysis_view": "overview",
            "topic": "execution",
            "facet": "errors",
            "depth": "diagnostic",
            "horizon": "session",
            "source_policy": "auto",
            "include_context": false,
            "data_coverage": {
                "overall": "fresh",
                "source": "session_journal",
                "events": 9,
                "decisions": 2
            },
            "summary": "One repeated failure is supported by local evidence.",
            "model_requests": astra_services::reflect::ModelRequestCapture::default(),
            "observations": [{
                "ref_id": "urn:astra:observation:local:reflect:session:diagnosis:0",
                "topic": "execution",
                "facet": "errors",
                "kind": "diagnosis:permission",
                "severity": "warning",
                "summary": "Repeated command failure",
                "confidence": {"evidence": 0.9},
                "evidence_refs": ["urn:astra:artifact:local:reflect:session:sample:0"]
            }],
            "evidence": [{
                "ref_id": "urn:astra:artifact:local:reflect:session:sample:0",
                "evidence_class": "observed_evidence",
                "source": "session_journal",
                "summary": "permission denied",
                "confidence": {"evidence": 0.9}
            }],
            "action_hints": [{
                "target_type": "user_guidance",
                "summary": "Narrow the command scope",
                "confidence": {"evidence": 0.9},
                "observation_refs": ["urn:astra:observation:local:reflect:session:diagnosis:0"]
            }]
        })
        .to_string();

        let report = parse_reflection_report(&body).expect("current reflect payload");
        assert_eq!(report.data_coverage.events, 9);
        assert_eq!(
            report.observations[0].evidence_refs[0],
            report.evidence[0].ref_id
        );
        assert_eq!(report.evidence[0].source, "session_journal");
        assert_eq!(report.action_hints[0].target_type, "user_guidance");
        assert_eq!(
            report.action_hints[0].observation_refs[0],
            report.observations[0].ref_id
        );
    }

    #[test]
    fn render_reflect_diff_reports_no_delta_on_fresh_session() {
        let state = crate::cli::session::session_state::SessionState::default();
        let out = render_reflect_diff(&state);
        assert!(out.contains("reflect diff"), "header present: {out}");
        assert!(
            out.contains("no delta since last sync"),
            "fresh session should say no delta: {out}"
        );
    }

    #[test]
    fn render_reflect_diff_surfaces_new_and_drifting_tools() {
        use astra_turn_core::tool_health_persistence::ToolHealthEntry;
        let mut state = crate::cli::session::session_state::SessionState::default();
        // Baseline had "grep" at 10 calls / 10% fail.
        state.synced_tool_health_entries = vec![ToolHealthEntry {
            name: "grep".into(),
            total_calls: 10,
            total_failures: 1,
            input_validation_failures: 0,
            failure_rate: 0.10,
            last_updated_epoch: 0,
            recent_outcomes: vec![],
        }];
        // Now grep has drifted up, and "glob" is new.
        state.tool_health_entries = vec![
            ToolHealthEntry {
                name: "grep".into(),
                total_calls: 14,
                total_failures: 5,
                input_validation_failures: 2,
                failure_rate: 0.36,
                last_updated_epoch: 0,
                recent_outcomes: vec![],
            },
            ToolHealthEntry {
                name: "glob".into(),
                total_calls: 3,
                total_failures: 0,
                input_validation_failures: 0,
                failure_rate: 0.0,
                last_updated_epoch: 0,
                recent_outcomes: vec![],
            },
        ];
        let out = render_reflect_diff(&state);
        assert!(out.contains("grep"), "drifting tool shown: {out}");
        assert!(out.contains("glob"), "new tool shown: {out}");
        assert!(out.contains("new"), "new marker: {out}");
        assert!(out.contains("Δcalls +4"), "grep call delta surfaced: {out}");
        assert!(
            out.contains("Δinput +2"),
            "caller misuse delta surfaced: {out}"
        );
    }

    #[test]
    fn parse_reflect_args_splits_topic_facet_and_question() {
        let args = parse_reflect_args("execution/errors why did bash fail");
        assert!(!args.diff);
        assert_eq!(args.topic, "execution");
        assert_eq!(args.facet.as_deref(), Some("errors"));
        assert_eq!(args.depth, "diagnostic");
        assert_eq!(args.question.as_deref(), Some("why did bash fail"));
    }

    #[test]
    fn parse_reflect_args_accepts_depth_after_topic_facet() {
        let args = parse_reflect_args("execution/trace forensic why did it fail");
        assert_eq!(args.topic, "execution");
        assert_eq!(args.facet.as_deref(), Some("trace"));
        assert_eq!(args.depth, "forensic");
        assert_eq!(args.question.as_deref(), Some("why did it fail"));
    }

    #[test]
    fn parse_reflect_args_accepts_depth_without_topic() {
        let args = parse_reflect_args("summary what happened");
        assert_eq!(args.topic, "overview");
        assert_eq!(args.facet, None);
        assert_eq!(args.depth, "summary");
        assert_eq!(args.question.as_deref(), Some("what happened"));
    }

    #[test]
    fn parse_reflect_args_accepts_separate_topic_and_facet() {
        let args = parse_reflect_args("runtime performance why was bash slow");
        assert_eq!(args.topic, "runtime");
        assert_eq!(args.facet.as_deref(), Some("performance"));
        assert_eq!(args.depth, "diagnostic");
        assert_eq!(args.question.as_deref(), Some("why was bash slow"));
    }

    #[test]
    fn parse_reflect_args_treats_freeform_as_question() {
        let args = parse_reflect_args("performance why was bash slow");
        assert_eq!(args.topic, "overview");
        assert_eq!(args.facet, None);
        assert_eq!(args.depth, "diagnostic");
        assert_eq!(
            args.question.as_deref(),
            Some("performance why was bash slow")
        );
    }

    #[test]
    fn parse_reflect_args_does_not_accept_removed_focus_shortcuts() {
        let args = parse_reflect_args("skill_failure why did bash fail");
        assert_eq!(args.topic, "overview");
        assert_eq!(args.facet, None);
        assert_eq!(args.depth, "diagnostic");
        assert_eq!(
            args.question.as_deref(),
            Some("skill_failure why did bash fail")
        );
    }

    #[test]
    fn parse_reflect_args_does_not_accept_unimplemented_adaptation_topic() {
        let args = parse_reflect_args("adaptation/signals forensic");
        assert_eq!(args.topic, "overview");
        assert_eq!(args.facet, None);
        assert_eq!(args.depth, "diagnostic");
        assert_eq!(
            args.question.as_deref(),
            Some("adaptation/signals forensic")
        );
    }

    #[test]
    fn parse_reflect_args_empty_defaults_to_overview() {
        let args = parse_reflect_args("");
        assert_eq!(args.topic, "overview");
        assert_eq!(args.facet, None);
        assert_eq!(args.depth, "diagnostic");
        assert_eq!(args.question, None);
    }
}
