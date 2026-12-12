//! Thin facade for one-shot/headless chat turns.
//!
//! One admitted conversation stays bound to its selected session. A missing
//! session is a failure, not authority to create another and replay its input.
use crate::cli::chat_stream::{
    ApprovalRequestTx, BasicCliChatContext, ChatTurnParams, stream_chat_sse,
};
use crate::cli::permission_manager::PermissionManager;
use crate::cli::stream::streaming_types::{StreamResult, TurnFailure};

const SESSION_BINDING_CANCEL_DEADLINE: std::time::Duration = std::time::Duration::from_secs(5);

#[cfg(test)]
async fn cancel_exact_run_until_settled(
    api: &astra_thin_client::ThinClient,
    token: &str,
    run_id: &str,
) -> Result<(), String> {
    cancel_exact_run_until_settled_with_deadline(
        api,
        token,
        run_id,
        None,
        tokio::time::Instant::now() + SESSION_BINDING_CANCEL_DEADLINE,
    )
    .await
    .map(|_| ())
}

/// Resolve the cancellation bearer for one captured owner. `rejected` is
/// `Some` only for the single reactive refresh after a 401 so the checked
/// refresh persistence cannot loop. Every wait uses the same absolute deadline.
/// Owner drift or an unrefreshable source fails closed: never fall back to
/// another binding, profile, or environment bearer.
async fn owner_cancel_bearer(
    api: &astra_thin_client::ThinClient,
    owner: &crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot,
    rejected: Option<&str>,
    deadline: tokio::time::Instant,
) -> Result<String, String> {
    if !owner.is_current() {
        return Err("captured owner is no longer current".to_string());
    }
    let resolved = tokio::time::timeout_at(
        deadline,
        crate::cli::session::session_runtime::owner_access_token(api, owner, rejected),
    )
    .await
    .map_err(|_| "bearer resolution timed out".to_string())?;
    if !owner.is_current() {
        return Err("captured owner changed during bearer resolution".to_string());
    }
    resolved
        .ok_or_else(|| "captured owner credentials are unavailable or unrefreshable".to_string())
}

pub(crate) async fn cancel_exact_run_until_settled_with_deadline(
    api: &astra_thin_client::ThinClient,
    token: &str,
    run_id: &str,
    owner: Option<&crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot>,
    deadline: tokio::time::Instant,
) -> Result<Option<bool>, String> {
    cancel_exact_run_settlement(api, token, run_id, owner, deadline)
        .await
        .map(|receipt| receipt.context_not_saved)
}

pub(super) struct CancelSettlement {
    pub(super) status: Option<astra_turn_core::chat_turn_sse_dispatch::DurableRunTerminalStatus>,
    pub(super) context_not_saved: Option<bool>,
}

pub(super) async fn cancel_exact_run_settlement(
    api: &astra_thin_client::ThinClient,
    token: &str,
    run_id: &str,
    owner: Option<&crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot>,
    deadline: tokio::time::Instant,
) -> Result<CancelSettlement, String> {
    // The captured owner, when present, supplies every bearer for the exact
    // cancellation request; an inherited transport provider must not replace
    // it with another binding at dispatch. A `None` owner keeps the original
    // explicit token and cannot borrow a profile.
    let api = api.clone().without_bearer_provider();
    let mut last_error = None;
    // At most one reactive refresh/repost after a 401 across the whole loop.
    let mut reactive_refresh_used = false;
    let mut cancellation_accepted = false;
    let mut poll_delay = std::time::Duration::from_millis(100);
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            let suffix = last_error
                .map(|error: String| format!("; last cancellation error: {error}"))
                .unwrap_or_default();
            return Err(format!(
                "exact-run cancellation did not settle run {run_id}{suffix}"
            ));
        }
        let attempt_token = match owner {
            Some(owner) => match owner_cancel_bearer(&api, owner, None, deadline).await {
                Ok(resolved) => resolved,
                Err(reason) => {
                    return Err(format!(
                        "exact-run cancellation for run {run_id} failed closed: {reason}"
                    ));
                }
            },
            None => token.to_owned(),
        };
        if tokio::time::Instant::now() >= deadline {
            return Err(format!("cancellation timed out for run {run_id}"));
        }
        let request = async {
            if cancellation_accepted {
                api.get_run_execution_settlement(Some(&attempt_token), run_id)
                    .await
            } else {
                api.cancel_run(Some(&attempt_token), run_id).await
            }
        };
        let attempt_deadline = deadline.min(
            tokio::time::Instant::now()
                + crate::cli::stream::streaming_types::INTERACTIVE_CANCEL_TIMEOUT,
        );
        match tokio::time::timeout_at(attempt_deadline, request).await {
            Ok(Ok(response)) => {
                if response.get("run_id").and_then(serde_json::Value::as_str) != Some(run_id) {
                    return Err(
                        "cancellation response did not confirm the exact run identity".into(),
                    );
                }
                match response
                    .get("execution_settled")
                    .and_then(serde_json::Value::as_bool)
                {
                    Some(true) => {
                        return Ok(CancelSettlement {
                            status: response["status"].as_str().and_then(astra_turn_core::chat_turn_sse_dispatch::DurableRunTerminalStatus::from_wire),
                            context_not_saved: response["context_not_saved"].as_bool(),
                        });
                    }
                    Some(false) => cancellation_accepted = true,
                    None => {
                        return Err(
                            "cancellation response has no execution-settlement proof".into()
                        );
                    }
                }
                last_error = None;
            }
            Ok(Err(error)) => match &error {
                _ if cancellation_accepted && error.cancellation_recovery().is_some() => {
                    cancellation_accepted = false;
                    last_error = Some(error.to_string());
                }
                astra_thin_client::ThinClientError::Api { status, .. }
                    if *status == reqwest::StatusCode::UNAUTHORIZED =>
                {
                    let Some(owner) = owner else {
                        return Err(format!(
                            "exact-run cancellation for run {run_id} was rejected with 401 and remains unsettled; last error: {error}"
                        ));
                    };
                    if reactive_refresh_used {
                        return Err(format!(
                            "exact-run cancellation for run {run_id} was rejected with 401 again after its one refresh and remains unsettled; last error: {error}"
                        ));
                    }
                    reactive_refresh_used = true;
                    let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                    if remaining.is_zero() {
                        return Err(format!(
                            "exact-run cancellation did not settle run {run_id}; last cancellation error: {error}"
                        ));
                    }
                    match owner_cancel_bearer(&api, owner, Some(&attempt_token), deadline).await {
                        // One repost of the same exact cancellation, within
                        // the same deadline and run id; nothing else replays.
                        Ok(_) => {}
                        Err(reason) => {
                            return Err(format!(
                                "exact-run cancellation for run {run_id} failed closed after its one refresh attempt ({reason}); last error: {error}"
                            ));
                        }
                    }
                }
                astra_thin_client::ThinClientError::Api { status, .. }
                    if *status == reqwest::StatusCode::FORBIDDEN =>
                {
                    return Err(format!(
                        "exact-run cancellation for run {run_id} was rejected with 403 and remains unsettled; last error: {error}"
                    ));
                }
                _ => {
                    // DELETE is the idempotent cancellation operation for one
                    // exact durable run. A transport/5xx failure is not proof
                    // that execution is settled, so keep the lease and retry
                    // within the bounded request settlement window.
                    last_error = Some(error.to_string());
                }
            },
            Err(_) => {
                last_error = Some("request timed out".to_owned());
            }
        }
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        tokio::time::sleep(remaining.min(poll_delay)).await;
        poll_delay = (poll_delay * 2).min(std::time::Duration::from_secs(1));
    }
}

fn exact_run_id_from_turn_result(
    result: &Result<StreamResult, TurnFailure>,
    incremental_state: Option<&astra_turn_core::turn_event_sink::IncrementalTurnState>,
) -> Option<String> {
    let observed = match result {
        Ok(_) => None,
        Err(failure) => failure.partial.remote_cancel_run_id.clone(),
    };
    observed
        .filter(|run_id| !run_id.trim().is_empty())
        .or_else(|| {
            incremental_state
                .and_then(|state| state.snapshot().run_id)
                .filter(|run_id| !run_id.trim().is_empty())
        })
}

async fn settle_request_session_binding_failure(
    api: &astra_thin_client::ThinClient,
    token: &str,
    auth_owner: Option<&crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot>,
    request_lease: Option<
        &crate::cli::session::session_execution_lease::RequestSessionExecutionLease,
    >,
    incremental_state: Option<&astra_turn_core::turn_event_sink::IncrementalTurnState>,
    user_cancel: Option<&tokio_util::sync::CancellationToken>,
    result: Result<StreamResult, TurnFailure>,
) -> Result<StreamResult, TurnFailure> {
    settle_request_session_binding_failure_with_cancel_deadline(
        api,
        token,
        auth_owner,
        request_lease,
        incremental_state,
        (user_cancel, SESSION_BINDING_CANCEL_DEADLINE),
        result,
    )
    .await
}

async fn settle_request_session_binding_failure_with_cancel_deadline(
    api: &astra_thin_client::ThinClient,
    token: &str,
    auth_owner: Option<&crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot>,
    request_lease: Option<
        &crate::cli::session::session_execution_lease::RequestSessionExecutionLease,
    >,
    incremental_state: Option<&astra_turn_core::turn_event_sink::IncrementalTurnState>,
    cancellation: (
        Option<&tokio_util::sync::CancellationToken>,
        std::time::Duration,
    ),
    result: Result<StreamResult, TurnFailure>,
) -> Result<StreamResult, TurnFailure> {
    let (user_cancel, cancel_deadline) = cancellation;
    let binding_failure = request_lease.and_then(|lease| lease.failure());
    let remote_cancel_required = matches!(
        &result,
        Err(failure) if failure.partial.remote_cancel_required
    );
    if binding_failure.is_none() && !remote_cancel_required {
        return result;
    }
    // A lost stream or unconfirmed tool callback is a client-observation
    // failure, not user authority. DELETE persists a user cancellation; leave
    // the server-owned run under its existing durable ownership instead.
    // The local lease remains held through canonical partial commit, while
    // server session-slot admission owns any still-active remote run.
    if binding_failure.is_none()
        && !user_cancel.is_some_and(|token| token.is_cancelled())
        && matches!(&result, Err(failure) if failure.is_clean_internal_stream_detach()
            || (failure.partial.callback_failure.is_some()
                && failure.partial.output_transport_failure.is_none()))
    {
        return result;
    }
    // A callback may identify a child run. A session lease belongs to the
    // physical root, so its settlement must use only the verified root ID.
    let must_cancel_physical_root = binding_failure.is_some()
        || matches!(&result, Err(failure) if failure.partial.callback_failure.is_some()
            && (user_cancel.is_some_and(|token| token.is_cancelled())
                || failure.partial.output_transport_failure.is_some()));
    let exact_run_id = if must_cancel_physical_root {
        let root = match &result {
            Ok(result) => result.run_id.clone(),
            Err(failure) => failure.partial.run_id.clone(),
        };
        root.filter(|run_id| !run_id.trim().is_empty()).or_else(|| {
            incremental_state
                .and_then(|state| state.snapshot().run_id)
                .filter(|run_id| !run_id.trim().is_empty())
        })
    } else {
        exact_run_id_from_turn_result(&result, incremental_state)
    };
    let cancellation = match exact_run_id.as_deref() {
        Some(run_id) => {
            let deadline = tokio::time::Instant::now() + cancel_deadline;
            cancel_exact_run_until_settled_with_deadline(
                api,
                token,
                run_id,
                auth_owner,
                deadline,
            )
            .await
        }
        None => Err(
            "remote owner cleanup could not cancel the exact run because no authoritative run id was observed"
                .to_string(),
        ),
    };
    let (cancellation_error, context_observation) = match cancellation {
        Ok(observation) => (None, Some(observation)),
        Err(error) => (Some(error), None),
    };
    let root_run_id = match &result {
        Ok(result) => result.run_id.as_deref(),
        Err(failure) => failure.partial.run_id.as_deref(),
    };
    let context_observation = context_observation.map(|observation| {
        if root_run_id.is_some() && root_run_id == exact_run_id.as_deref() {
            observation
        } else {
            None
        }
    });
    if let Some(request_lease) = request_lease {
        if cancellation_error.is_some() {
            request_lease.retain_unsettled_owner_until_process_exit();
        } else {
            request_lease.mark_remote_execution_settled();
        }
    }
    match result {
        Err(mut turn_failure) => {
            if turn_failure.partial.callback_failure.is_none() {
                turn_failure.partial.observed_run_terminal = None;
            }
            let callback_detach_without_binding =
                binding_failure.is_none() && turn_failure.partial.callback_failure.is_some();
            let mut error = if let Some(failure) = binding_failure {
                let mut error = failure.message;
                if turn_failure.error != error && !turn_failure.error.is_empty() {
                    error.push_str("; stream failure: ");
                    error.push_str(&turn_failure.error);
                }
                error
            } else {
                turn_failure.error.clone()
            };
            if let Some(cancellation_error) = cancellation_error.as_deref() {
                if !error.is_empty() {
                    error.push_str("; ");
                }
                error.push_str(cancellation_error);
            }
            if callback_detach_without_binding {
                note_headless_callback_cancel_outcome(
                    &mut error,
                    exact_run_id.as_deref(),
                    turn_failure.partial.session_id.as_deref(),
                    cancellation_error.as_deref(),
                );
            }
            turn_failure.error = error;
            turn_failure.partial.cancel_context_not_saved = context_observation;
            if cancellation_error.is_none() {
                turn_failure.partial.remote_cancel_required = false;
                turn_failure.partial.remote_cancel_run_id = None;
            } else {
                turn_failure.partial.remote_cancel_required = true;
                if must_cancel_physical_root || turn_failure.partial.remote_cancel_run_id.is_none()
                {
                    turn_failure.partial.remote_cancel_run_id = exact_run_id;
                }
            }
            Err(turn_failure)
        }
        Ok(result) => Err(TurnFailure {
            error: {
                let mut error = binding_failure
                    .map(|failure| failure.message)
                    .unwrap_or_else(|| "remote owner cleanup required".to_string());
                if let Some(cancellation_error) = cancellation_error.as_deref() {
                    error.push_str("; ");
                    error.push_str(cancellation_error);
                }
                error
            },
            partial: crate::PartialTurnData {
                session_id: result.session_id,
                run_id: result.run_id,
                partial_text: result.full_text,
                tools_used: result.tools_used,
                tool_call_records: result.tool_call_records,
                tool_calls_count: result.tool_calls_count,
                prompt_tokens: result.prompt_tokens,
                completion_tokens: result.completion_tokens,
                cache_read_tokens: result.cache_read_tokens,
                cache_creation_tokens: result.cache_creation_tokens,
                llm_rounds: result.llm_rounds,
                token_usage_coverage: result.token_usage_coverage,
                interruption: result.interruption,
                cancel_context_not_saved: context_observation,
                remote_cancel_required: cancellation_error.is_some(),
                remote_cancel_run_id: cancellation_error
                    .is_some()
                    .then_some(exact_run_id)
                    .flatten(),
                ..Default::default()
            },
        }),
    }
}

fn note_headless_callback_cancel_outcome(
    error: &mut String,
    run_id: Option<&str>,
    session_id: Option<&str>,
    cancellation_error: Option<&str>,
) {
    if !error.is_empty() {
        error.push(' ');
    }
    match cancellation_error {
        None => {
            let run_id = run_id
                .map(str::trim)
                .filter(|run_id| !run_id.is_empty())
                .unwrap_or("the exact run");
            error.push_str(&format!("Exact server run {run_id} cancellation settled."));
        }
        Some(_) => {
            error.push_str(
                &crate::cli::stream::streaming_types::headless_unconfirmed_cancel_notice(
                    session_id,
                ),
            );
        }
    }
}

/// A closed public stdout pipe is a conventional pipeline terminal only after
/// the facade has positively settled the exact durable owner. Other output
/// failures and incomplete cleanup remain hard errors.
pub(crate) fn is_settled_stdout_closure(failure: &TurnFailure) -> bool {
    failure.partial.output_transport_failure
        == Some(crate::cli::stream::streaming_types::OutputTransportFailure::Closed)
        && !failure.partial.remote_cancel_required
        && failure.partial.callback_failure.is_none()
}

#[derive(Clone, Default)]
pub(crate) struct BasicCliTurnOptions {
    pub(crate) client_action_id: Option<uuid::Uuid>,
    pub(crate) pre_loaded_messages: Option<Vec<serde_json::Value>>,
    pub(crate) deferred_tool_activations: Vec<astra_turn_types::DeferredToolActivation>,
    pub(crate) append_system_prompt: Option<String>,
    pub(crate) cancel_token: Option<std::sync::Arc<tokio_util::sync::CancellationToken>>,
    pub(crate) execution_time_budget: Option<crate::cli::chat_stream::ExecutionTimeBudgetClock>,
    pub(crate) incremental_state:
        Option<std::sync::Arc<astra_turn_core::turn_event_sink::IncrementalTurnState>>,
    pub(crate) executor_observer: Option<crate::cli::chat_stream::CliExecutorObserver>,
    pub(crate) request_session_execution_lease: Option<
        std::sync::Arc<crate::cli::session::session_execution_lease::RequestSessionExecutionLease>,
    >,
    pub(crate) approval_request_tx: Option<ApprovalRequestTx>,
    /// Authoritative 1-based outer-session turn restored before any auxiliary
    /// inference or main bridge request is admitted.
    pub(crate) turn_index: Option<u32>,
}

pub(crate) async fn execute_basic_cli_turn<'a>(
    ctx: &'a BasicCliChatContext<'a>,
    token: &'a str,
    session_id: Option<&'a str>,
    perm_manager: &'a mut PermissionManager,
    mut options: BasicCliTurnOptions,
) -> Result<StreamResult, TurnFailure> {
    let mut params = ChatTurnParams::basic_cli(ctx, token, session_id, perm_manager);
    params.client_action_id = options.client_action_id;
    // Use the single owner snapshot captured when the BasicCliChatContext was
    // built; every retry and cancellation re-entry of this submitted turn
    // shares that one immutable captured owner. Never recapture a later login.
    let auth_owner = ctx.auth_owner.clone();
    params.auth_owner = auth_owner.clone();
    params.pre_loaded_messages = options.pre_loaded_messages;
    params.deferred_tool_activations = Some(&mut options.deferred_tool_activations);
    params.append_system_prompt = options.append_system_prompt;
    let user_cancel = options.cancel_token.clone();
    params.cancel_token = options.cancel_token;
    params.execution_time_budget = options.execution_time_budget;
    params.incremental_state = options.incremental_state.clone();
    params.executor_observer = options.executor_observer;
    params.request_session_execution_lease = options.request_session_execution_lease.clone();
    params.approval_request_tx = options.approval_request_tx;
    if let Some(turn_index) = options.turn_index {
        params.turn_index = turn_index.max(1);
    }
    let result = stream_chat_sse(params).await;
    if options.client_action_id.is_some() {
        // App-server observes and stops the action using its Server-verified
        // binding. The stream can fail before giving us a physical Run ID.
        return result;
    }
    settle_request_session_binding_failure(
        ctx.api,
        token,
        auth_owner.as_ref(),
        options.request_session_execution_lease.as_deref(),
        options.incremental_state.as_deref(),
        user_cancel.as_deref(),
        result,
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::{
        cancel_exact_run_until_settled, is_settled_stdout_closure,
        settle_request_session_binding_failure,
        settle_request_session_binding_failure_with_cancel_deadline,
    };

    #[serial_test::serial]
    #[tokio::test]
    async fn accepted_cancellation_observes_settlement_without_reposting() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        Mock::given(method("DELETE"))
            .and(path("/chat/runs/exact"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "run_id":"exact", "status":"cancellation_requested", "execution_settled":false
            })))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/chat/runs/exact/cancel"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "run_id":"exact", "status":"cancelled", "execution_settled":true
            })))
            .expect(1)
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        cancel_exact_run_until_settled(&api, "token", "exact")
            .await
            .expect("settled");
    }

    #[tokio::test]
    async fn terminal_cancellation_without_execution_settlement_stays_unconfirmed() {
        use std::time::Duration;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let unsettled = serde_json::json!({
            "run_id":"exact", "status":"cancelled", "execution_settled":false
        });
        Mock::given(method("DELETE"))
            .and(path("/chat/runs/exact"))
            .respond_with(ResponseTemplate::new(200).set_body_json(unsettled.clone()))
            .expect(1)
            .mount(&server)
            .await;
        let (observed, mut observations) = tokio::sync::mpsc::unbounded_channel();
        Mock::given(method("GET"))
            .and(path("/chat/runs/exact/cancel"))
            .respond_with(move |_: &wiremock::Request| {
                let _ = observed.send(());
                ResponseTemplate::new(200).set_body_json(unsettled.clone())
            })
            .expect(2..)
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let cancel = super::cancel_exact_run_until_settled_with_deadline(
            &api,
            "token",
            "exact",
            None,
            tokio::time::Instant::now() + Duration::from_secs(10),
        );
        let expire = async {
            tokio::time::timeout(Duration::from_secs(10), async {
                observations.recv().await.expect("first settlement check");
                observations.recv().await.expect("second settlement check");
            })
            .await
            .expect("unsettled cancellation must keep checking");
            // The second check proves the first false response was consumed.
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(11)).await;
        };
        let (result, ()) = tokio::join!(cancel, expire);
        tokio::time::resume();
        let error = result.expect_err("a terminal status is not execution settlement");
        assert!(
            error.contains("did not settle") || error.contains("timed out"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn expired_owner_observation_reissues_only_the_exact_cancel_command() {
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        let commands = Arc::new(AtomicUsize::new(0));
        let observed = commands.clone();
        Mock::given(method("DELETE")).and(path("/chat/runs/exact"))
            .respond_with(move |_: &wiremock::Request| {
                let settled = observed.fetch_add(1, Ordering::SeqCst) > 0;
                ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "run_id":"exact", "status":if settled { "cancelled" } else { "cancellation_requested" },
                    "execution_settled":settled
                }))
            }).expect(2).mount(&server).await;
        Mock::given(method("GET"))
            .and(path("/chat/runs/exact/cancel"))
            .respond_with(ResponseTemplate::new(409).set_body_json(serde_json::json!({
                "error_code":"cancellation_recovery_required"
            })))
            .expect(1)
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        cancel_exact_run_until_settled(&api, "token", "exact")
            .await
            .unwrap();
        assert_eq!(commands.load(Ordering::SeqCst), 2);
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn captured_owner_cancel_refreshes_once_and_requires_execution_settlement() {
        use crate::cli::cli_config::cli_utils::{CredentialsFile, Profile, save_credentials};
        use crate::cli::session::session_runtime::capture_admitted_auth_owner;
        use wiremock::matchers::{header, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let _credentials = crate::tests::isolate_credentials();
        let _identity = crate::cli::cli_config::cli_utils::install_cli_profile_identity_for_test(
            "default",
            Some("cancel-owner"),
        )
        .unwrap();
        for (second_status, settles) in [(200, true), (401, false), (403, false), (200, false)] {
            let admitted_token = "old-cancel";
            let mut creds = CredentialsFile::default();
            creds.profiles.insert(
                "default".into(),
                Profile {
                    account_id: Some("cancel-owner".into()),
                    access_token: Some(admitted_token.into()),
                    refresh_token: Some("old-refresh".into()),
                    ..Default::default()
                },
            );
            save_credentials(&creds).unwrap();
            let server = MockServer::start().await;
            Mock::given(method("DELETE"))
                .and(path("/chat/runs/exact-owner-run"))
                .and(header("authorization", format!("Bearer {admitted_token}")))
                .respond_with(ResponseTemplate::new(401))
                .expect(1)
                .mount(&server)
                .await;
            Mock::given(method("POST")).and(path("/auth/refresh"))
                .respond_with(ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({"user_id":"cancel-owner", "access_token":"new-cancel", "refresh_token":"new-refresh"})))
                .expect(1).mount(&server).await;
            Mock::given(method("DELETE"))
                .and(path("/chat/runs/exact-owner-run"))
                .and(header("authorization", "Bearer new-cancel"))
                .respond_with(
                    ResponseTemplate::new(second_status).set_body_json(
                            serde_json::json!({"run_id":"exact-owner-run", "status":"cancelled", "execution_settled":settles}),
                        ),
                )
                .expect(1)
                .mount(&server)
                .await;
            Mock::given(method("GET"))
                .and(path("/chat/runs/exact-owner-run/cancel"))
                .and(header("authorization", "Bearer new-cancel"))
                .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "run_id":"exact-owner-run", "status":"cancelled", "execution_settled":true
                })))
                .expect(u64::from(second_status == 200 && !settles))
                .mount(&server)
                .await;
            let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
            let owner = capture_admitted_auth_owner(&api, None, admitted_token)
                .await
                .unwrap();
            let start = tokio::time::Instant::now();
            let result = super::cancel_exact_run_until_settled_with_deadline(
                &api,
                admitted_token,
                "exact-owner-run",
                Some(&owner),
                start + std::time::Duration::from_secs(10),
            )
            .await;
            assert_eq!(
                result.is_ok(),
                second_status == 200,
                "status={second_status}, result={result:?}"
            );
            let requests = server.received_requests().await.unwrap();
            assert!(requests.iter().all(|r| r.url.path() == "/auth/refresh"
                || r.url.path() == "/chat/runs/exact-owner-run"
                || r.url.path() == "/chat/runs/exact-owner-run/cancel"));
            if second_status == 401 || second_status == 403 {
                let error = result.as_ref().unwrap_err();
                assert!(error.contains(&second_status.to_string()), "{error}");
                assert!(error.contains("remains unsettled"), "{error}");
                assert_eq!(
                    requests
                        .iter()
                        .filter(|r| r.method.as_str() == "DELETE")
                        .count(),
                    2
                );
            }
        }
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn captured_owner_cancel_keeps_original_deadline_after_refresh() {
        use crate::cli::cli_config::cli_utils::{CredentialsFile, Profile, save_credentials};
        use crate::cli::session::session_runtime::capture_admitted_auth_owner;
        use axum::{
            Json, Router,
            http::HeaderMap,
            routing::{delete, post},
        };
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };
        use std::time::Duration;
        use tokio::sync::{Notify, mpsc};

        async fn wait_for_phase<T>(receiver: &mut mpsc::UnboundedReceiver<T>, phase: &str) -> T {
            // This is only an I/O watchdog. The cancellation deadline uses the
            // independently paused Tokio clock, not this wall-clock allowance.
            let started = std::time::Instant::now();
            loop {
                match receiver.try_recv() {
                    Ok(value) => return value,
                    Err(mpsc::error::TryRecvError::Empty) => {}
                    Err(error) => panic!("{phase} channel closed: {error}"),
                }
                assert!(
                    started.elapsed() < Duration::from_secs(10),
                    "{phase} was not reached"
                );
                tokio::task::yield_now().await;
            }
        }

        // Positive control: the same response is valid under a genuinely longer
        // deadline, so a transport/auth failure cannot masquerade as this regression.
        for budget_ms in [400, 640] {
            let _credentials = crate::tests::isolate_credentials();
            let _identity =
                crate::cli::cli_config::cli_utils::install_cli_profile_identity_for_test(
                    "default",
                    Some("cancel-owner"),
                )
                .unwrap();
            // Proactively refresh before DELETE, as in the stale-duration regression.
            // Reactive refresh would start a new loop and recompute its duration.
            let token = "eyJhbGciOiJub25lIn0.eyJleHAiOjF9.signature";
            let mut creds = CredentialsFile::default();
            creds.profiles.insert(
                "default".into(),
                Profile {
                    account_id: Some("cancel-owner".into()),
                    access_token: Some(token.into()),
                    refresh_token: Some("old-refresh".into()),
                    ..Default::default()
                },
            );
            save_credentials(&creds).unwrap();
            let refresh_calls = Arc::new(AtomicUsize::new(0));
            let cancel_calls = Arc::new(AtomicUsize::new(0));
            let release_refresh = Arc::new(Notify::new());
            let release_cancel = Arc::new(Notify::new());
            let (refresh_seen, mut refresh_arrivals) = mpsc::unbounded_channel();
            let (cancel_seen, mut cancel_arrivals) = mpsc::unbounded_channel();
            let refresh_count = refresh_calls.clone();
            let refresh_gate = release_refresh.clone();
            let cancel_count = cancel_calls.clone();
            let cancel_gate = release_cancel.clone();
            let app = Router::new()
                .route("/auth/refresh", post(move |Json(body): Json<serde_json::Value>| {
                    let (calls, seen, gate) = (refresh_count.clone(), refresh_seen.clone(), refresh_gate.clone());
                    async move {
                        assert_eq!(body["refresh_token"], "old-refresh");
                        calls.fetch_add(1, Ordering::SeqCst);
                        seen.send(()).unwrap();
                        gate.notified().await;
                        Json(serde_json::json!({"user_id":"cancel-owner", "access_token":"new-cancel", "refresh_token":"new-refresh"}))
                    }
                }))
                .route("/chat/runs/exact-owner-run", delete(move |headers: HeaderMap| {
                    let (calls, seen, gate) = (cancel_count.clone(), cancel_seen.clone(), cancel_gate.clone());
                    async move {
                        assert_eq!(headers["authorization"], "Bearer new-cancel");
                        calls.fetch_add(1, Ordering::SeqCst);
                        seen.send(()).unwrap();
                        gate.notified().await;
                        Json(serde_json::json!({"run_id":"exact-owner-run", "status":"cancelled", "execution_settled":true}))
                    }
                }));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let api = astra_thin_client::ThinClient::new(
                &format!("http://{}", listener.local_addr().unwrap()),
                None,
            )
            .unwrap();
            let server = tokio::spawn(async move {
                axum::serve(listener, app).await.unwrap();
            });
            let owner = capture_admitted_auth_owner(&api, None, token)
                .await
                .unwrap();
            // The phase waiter remains runnable while real socket I/O proceeds;
            // only explicit transitions below advance the paused clock.
            tokio::time::pause();
            let started = tokio::time::Instant::now();
            let (completion_tx, mut completion_rx) = mpsc::unbounded_channel();
            let cancel = async {
                let result = super::cancel_exact_run_until_settled_with_deadline(
                    &api,
                    token,
                    "exact-owner-run",
                    Some(&owner),
                    started + Duration::from_millis(budget_ms),
                )
                .await;
                completion_tx.send(result).unwrap();
            };
            let drive_phases = async {
                wait_for_phase(&mut refresh_arrivals, "credential refresh").await;
                tokio::time::advance(Duration::from_millis(240)).await;
                release_refresh.notify_one();
                // A received authenticated DELETE proves refresh and persistence
                // completed, and that the HTTP phase really used the remaining time.
                wait_for_phase(&mut cancel_arrivals, "authenticated cancellation").await;
                tokio::time::advance(Duration::from_millis(170)).await;
                // In the short case, wait for the timeout before releasing the
                // response, so timer and response cannot race at the deadline.
                if budget_ms == 400 {
                    let result = wait_for_phase(&mut completion_rx, "cancellation timeout").await;
                    release_cancel.notify_one();
                    result
                } else {
                    release_cancel.notify_one();
                    wait_for_phase(&mut completion_rx, "cancellation result").await
                }
            };
            let ((), result) = tokio::join!(cancel, drive_phases);
            let elapsed = started.elapsed();
            tokio::time::resume();
            server.abort();
            if budget_ms == 400 {
                let error = result.expect_err("refresh must not restart the cancellation budget");
                assert!(
                    error.contains("cancellation timed out"),
                    "unexpected phase failure: {error}"
                );
            } else {
                result.expect(
                    "the same late response must settle when the deadline actually permits it",
                );
            }
            assert_eq!(elapsed, Duration::from_millis(410));
            assert_eq!(refresh_calls.load(Ordering::SeqCst), 1);
            assert_eq!(cancel_calls.load(Ordering::SeqCst), 1);
        }
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn captured_owner_cannot_adopt_an_unknown_same_account_login_for_cancel() {
        use crate::cli::cli_config::cli_utils::{CredentialsFile, Profile, save_credentials};
        let _credentials = crate::tests::isolate_credentials();
        let _identity = crate::cli::cli_config::cli_utils::install_cli_profile_identity_for_test(
            "default",
            Some("cancel-owner"),
        )
        .unwrap();
        let mut creds = CredentialsFile::default();
        creds.profiles.insert(
            "default".into(),
            Profile {
                account_id: Some("cancel-owner".into()),
                access_token: Some("original".into()),
                refresh_token: Some("original-refresh".into()),
                ..Default::default()
            },
        );
        save_credentials(&creds).unwrap();
        let server = wiremock::MockServer::start().await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let owner = crate::cli::session::session_runtime::capture_admitted_auth_owner(
            &api, None, "original",
        )
        .await
        .unwrap();
        creds.profiles.get_mut("default").unwrap().access_token = Some("replacement".into());
        save_credentials(&creds).unwrap();
        let result = super::cancel_exact_run_until_settled_with_deadline(
            &api,
            "original",
            "never-rebind",
            Some(&owner),
            tokio::time::Instant::now() + std::time::Duration::from_secs(1),
        )
        .await;
        assert!(result.is_err());
        assert!(server.received_requests().await.unwrap().is_empty());
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn binding_cleanup_failure_preserves_cumulative_stream_telemetry() {
        let (_sessions, _guard) = crate::tests::isolated_sessions_dir();
        let api = astra_thin_client::ThinClient::new("http://127.0.0.1:1", None).unwrap();
        let first = format!("telemetry-bind-first-{}", uuid::Uuid::new_v4());
        let second = format!("telemetry-bind-second-{}", uuid::Uuid::new_v4());
        let holder =
            crate::cli::session::session_execution_lease::RequestSessionExecutionLease::new(Some(
                &first,
            ))
            .unwrap();
        holder.bind(&second).unwrap_err();
        let result = crate::cli::stream::streaming_types::StreamResult {
            llm_rounds: Some(7),
            tool_calls_count: 11,
            token_usage_coverage: astra_turn_core::chat_turn_sse_dispatch::TokenUsageCoverage {
                attempts: 7,
                provider_reported: 6,
                unavailable: 1,
            },
            ..Default::default()
        };

        let failure = settle_request_session_binding_failure(
            &api,
            "token",
            None,
            Some(holder.as_ref()),
            None,
            None,
            Ok(result),
        )
        .await
        .expect_err("cleanup failure must become a TurnFailure");

        assert_eq!(failure.partial.llm_rounds, Some(7));
        assert_eq!(failure.partial.tool_calls_count, 11);
        assert_eq!(failure.partial.token_usage_coverage.attempts, 7);
        assert_eq!(failure.partial.token_usage_coverage.provider_reported, 6);
        assert_eq!(failure.partial.token_usage_coverage.unavailable, 1);
    }

    #[tokio::test]
    async fn callback_detach_headless_does_not_cancel_the_server_run() {
        use wiremock::matchers::{header, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("DELETE"))
            .and(path("/chat/runs/run-callback"))
            .and(header("authorization", "Bearer token"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "run_id": "run-callback",
                "status": "cancelled",
                "execution_settled": true,
            })))
            .expect(0)
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let user_cancel = tokio_util::sync::CancellationToken::new();
        let physical_stream_cancel = user_cancel.child_token();
        physical_stream_cancel.cancel();

        let settled = settle_request_session_binding_failure(
            &api,
            "token",
            None,
            None,
            None,
            Some(&user_cancel),
            Err(crate::cli::stream::streaming_types::TurnFailure {
                error: crate::cli::stream::stream_render::edge_callback_detach_message(
                    "The approval receipt is unconfirmed",
                    &"HTTP error: error sending request",
                ),
                partial: crate::PartialTurnData {
                    session_id: Some("sess-active".into()),
                    callback_failure: Some(astra_core::ClassifiedError::new(
                        astra_core::ErrorKind::Unknown,
                        "callback failed",
                    )),
                    remote_cancel_required: true,
                    remote_cancel_run_id: Some("run-callback".into()),
                    ..Default::default()
                },
            }),
        )
        .await
        .unwrap_err();

        assert!(settled.error.contains("This client detached"));
        assert!(settled.error.contains("receipt"));
        assert!(!settled.error.contains("astra session cancel"));
        assert!(!settled.error.contains("not confirmed"));
        assert!(!settled.error.contains("will be cancelled"));
        assert!(settled.partial.remote_cancel_required);
    }

    #[tokio::test]
    async fn callback_detach_cancels_only_the_verified_root_on_user_cancel_or_output_failure() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        for (user_cancelled, has_root) in [(true, true), (false, true), (true, false)] {
            let server = MockServer::start().await;
            Mock::given(method("DELETE"))
                .and(path("/chat/runs/run-root"))
                .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "run_id": "run-root", "status": "cancelled", "execution_settled": true,
                })))
                .expect(u64::from(has_root))
                .mount(&server)
                .await;
            Mock::given(method("DELETE"))
                .and(path("/chat/runs/run-child"))
                .respond_with(ResponseTemplate::new(200))
                .expect(0)
                .mount(&server)
                .await;
            let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
            let cancel = tokio_util::sync::CancellationToken::new();
            if user_cancelled {
                cancel.cancel();
            }
            let failure = settle_request_session_binding_failure(
                &api,
                "token",
                None,
                None,
                None,
                Some(&cancel),
                Err(super::TurnFailure {
                    error: "callback was not confirmed".into(),
                    partial: crate::PartialTurnData {
                        callback_failure: Some(astra_core::ClassifiedError::new(
                            astra_core::ErrorKind::Unknown,
                            "callback failed",
                        )),
                        remote_cancel_required: true,
                        run_id: has_root.then(|| "run-root".into()),
                        remote_cancel_run_id: Some("run-child".into()),
                        output_transport_failure: (!user_cancelled).then_some(
                            crate::cli::stream::streaming_types::OutputTransportFailure::Closed,
                        ),
                        ..Default::default()
                    },
                }),
            )
            .await
            .unwrap_err();
            assert_eq!(failure.partial.remote_cancel_required, !has_root);
            if !user_cancelled && has_root {
                assert!(
                    !is_settled_stdout_closure(&failure),
                    "a callback failure remains a hard error after output cleanup"
                );
            }
            if !has_root {
                assert!(failure.error.contains("no authoritative run id"));
            }
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn internal_stream_failure_does_not_persist_user_cancellation() {
        use wiremock::MockServer;

        let (_sessions, _guard) = crate::tests::isolated_sessions_dir();
        let session_id = format!("stream-failure-{}", uuid::Uuid::new_v4());
        let holder =
            crate::cli::session::session_execution_lease::RequestSessionExecutionLease::new(Some(
                &session_id,
            ))
            .unwrap();
        let server = MockServer::start().await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let failure = settle_request_session_binding_failure(
            &api,
            "token",
            None,
            Some(holder.as_ref()),
            None,
            None,
            Err(crate::cli::stream::streaming_types::TurnFailure {
                error: "The model response connection failed.".to_string(),
                partial: crate::PartialTurnData {
                    session_id: Some(session_id.clone()),
                    interruption: Some(serde_json::json!({"kind": "stream_transport"})),
                    remote_cancel_required: true,
                    remote_cancel_run_id: Some("run-stream-failure".to_string()),
                    ..Default::default()
                },
            }),
        )
        .await
        .expect_err("the original stream failure remains a hard error");

        assert_eq!(failure.error, "The model response connection failed.");
        assert!(failure.partial.remote_cancel_required);
        assert!(
            astra_services::session_journal::SessionExecutionLease::try_acquire(&session_id)
                .is_err(),
            "the caller still owns the local lease through canonical partial commit"
        );
        drop(holder);
        assert!(
            astra_services::session_journal::SessionExecutionLease::try_acquire(&session_id)
                .is_ok(),
            "an internal stream failure must not quarantine the local lock for process lifetime"
        );
        assert!(
            server.received_requests().await.unwrap().is_empty(),
            "internal stream cleanup must not call the user cancellation endpoint"
        );
    }

    #[tokio::test]
    async fn stdout_closure_cancels_exact_run_once_before_becoming_pipeline_terminal() {
        use wiremock::matchers::{header, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("DELETE"))
            .and(path("/chat/runs/run-output-closed"))
            .and(header("authorization", "Bearer token"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "run_id": "run-output-closed",
                "status": "cancelled",
                "execution_settled": true,
            })))
            .expect(1)
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();

        let settled = settle_request_session_binding_failure(
            &api,
            "token",
            None,
            None,
            None,
            None,
            Err(crate::cli::stream::streaming_types::TurnFailure {
                error: "stdout output transport closed by its consumer".to_string(),
                partial: crate::PartialTurnData {
                    remote_cancel_required: true,
                    remote_cancel_run_id: Some("run-output-closed".to_string()),
                    output_transport_failure: Some(
                        crate::cli::stream::streaming_types::OutputTransportFailure::Closed,
                    ),
                    ..Default::default()
                },
            }),
        )
        .await
        .unwrap_err();

        assert!(is_settled_stdout_closure(&settled));
        assert!(!settled.partial.remote_cancel_required);
        assert_eq!(settled.partial.remote_cancel_run_id, None);
    }

    #[test]
    fn output_failure_or_unsettled_owner_remains_a_hard_error() {
        use crate::cli::stream::streaming_types::{
            OutputTransportFailure, PartialTurnData, TurnFailure,
        };

        let failed = TurnFailure {
            error: "stdout output transport failed".into(),
            partial: PartialTurnData {
                output_transport_failure: Some(OutputTransportFailure::Failed),
                ..Default::default()
            },
        };
        assert!(!is_settled_stdout_closure(&failed));

        let unsettled = TurnFailure {
            error: "stdout closed; cancellation failed".into(),
            partial: PartialTurnData {
                output_transport_failure: Some(OutputTransportFailure::Closed),
                remote_cancel_required: true,
                remote_cancel_run_id: Some("run-unsettled".into()),
                ..Default::default()
            },
        };
        assert!(!is_settled_stdout_closure(&unsettled));
        let callback_failed = TurnFailure {
            error: "stdout closed and tool callback was unconfirmed".into(),
            partial: PartialTurnData {
                output_transport_failure: Some(OutputTransportFailure::Closed),
                callback_failure: Some(astra_core::ClassifiedError::new(
                    astra_core::ErrorKind::Unknown,
                    "callback failed",
                )),
                ..Default::default()
            },
        };
        assert!(!is_settled_stdout_closure(&callback_failed));

        // Facade exits must never infer output ownership from a process-global
        // closed sink. A simultaneous hard runtime error has no typed output
        // cause and therefore remains the command's non-141 failure.
        let concurrent_hard_error = TurnFailure {
            error: "provider authentication failed while stdout was closed".into(),
            partial: PartialTurnData::default(),
        };
        assert!(!is_settled_stdout_closure(&concurrent_hard_error));
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn binding_failure_cancels_the_exact_run_and_reports_settled_failure() {
        let (_sessions, _guard) = crate::tests::isolated_sessions_dir();
        use wiremock::matchers::{header, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("DELETE"))
            .and(path("/chat/runs/run-binding-failure"))
            .and(header("authorization", "Bearer token"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "run_id": "run-binding-failure",
                "execution_settled": true,
            })))
            .expect(1)
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let first = format!("bind-failure-first-{}", uuid::Uuid::new_v4());
        let second = format!("bind-failure-second-{}", uuid::Uuid::new_v4());
        let holder =
            crate::cli::session::session_execution_lease::RequestSessionExecutionLease::new(Some(
                &first,
            ))
            .unwrap();
        holder.bind(&second).unwrap_err();

        let settled = settle_request_session_binding_failure(
            &api,
            "token",
            None,
            Some(holder.as_ref()),
            None,
            None,
            Err(crate::cli::stream::streaming_types::TurnFailure {
                error: "stream cancelled after identity failure".to_string(),
                partial: crate::PartialTurnData {
                    interruption: Some(serde_json::json!({"kind": "stream_transport"})),
                    remote_cancel_required: true,
                    run_id: Some("run-binding-failure".to_string()),
                    remote_cancel_run_id: Some("run-binding-failure".to_string()),
                    ..Default::default()
                },
            }),
        )
        .await
        .unwrap_err();

        assert!(settled.error.contains("changed within one request"));
        assert!(!settled.partial.remote_cancel_required);
        assert_eq!(settled.partial.remote_cancel_run_id, None);
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn binding_failure_with_child_callback_cancels_only_the_root() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let (_sessions, _guard) = crate::tests::isolated_sessions_dir();
        for has_root in [true, false] {
            let server = MockServer::start().await;
            Mock::given(method("DELETE"))
                .and(path("/chat/runs/run-root"))
                .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "run_id": "run-root", "execution_settled": true,
                })))
                .expect(u64::from(has_root))
                .mount(&server)
                .await;
            Mock::given(method("DELETE"))
                .and(path("/chat/runs/run-child"))
                .respond_with(ResponseTemplate::new(200))
                .expect(0)
                .mount(&server)
                .await;
            let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
            let session = format!("binding-child-root-{}", uuid::Uuid::new_v4());
            let holder =
                crate::cli::session::session_execution_lease::RequestSessionExecutionLease::new(
                    Some(&session),
                )
                .unwrap();
            holder.bind("different-session").unwrap_err();
            let failure = settle_request_session_binding_failure(
                &api,
                "token",
                None,
                Some(holder.as_ref()),
                None,
                None,
                Err(super::TurnFailure {
                    error: "child callback failed".into(),
                    partial: crate::PartialTurnData {
                        run_id: has_root.then(|| "run-root".into()),
                        callback_failure: Some(astra_core::ClassifiedError::new(
                            astra_core::ErrorKind::Unknown,
                            "callback failed",
                        )),
                        remote_cancel_required: true,
                        remote_cancel_run_id: Some("run-child".into()),
                        ..Default::default()
                    },
                }),
            )
            .await
            .unwrap_err();
            assert_eq!(failure.partial.remote_cancel_required, !has_root);
            assert!(failure.error.contains("child callback failed"));
            if !has_root {
                assert!(failure.error.contains("no authoritative run id"));
                assert!(failure.partial.remote_cancel_run_id.is_none());
                drop(holder);
                assert!(
                    astra_services::session_journal::SessionExecutionLease::try_acquire(&session)
                        .is_err()
                );
            }
        }
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn cancel_transport_failure_preserves_unsettled_remote_owner_and_session_lease() {
        let (_sessions, _guard) = crate::tests::isolated_sessions_dir();
        use wiremock::matchers::{header, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("DELETE"))
            .and(path("/chat/runs/run-unsettled"))
            .and(header("authorization", "Bearer token"))
            .respond_with(ResponseTemplate::new(503))
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let first = format!("bind-unsettled-first-{}", uuid::Uuid::new_v4());
        let second = format!("bind-unsettled-second-{}", uuid::Uuid::new_v4());
        let holder =
            crate::cli::session::session_execution_lease::RequestSessionExecutionLease::new(Some(
                &first,
            ))
            .unwrap();
        holder.bind(&second).unwrap_err();

        let unsettled = settle_request_session_binding_failure_with_cancel_deadline(
            &api,
            "token",
            None,
            Some(holder.as_ref()),
            None,
            (None, std::time::Duration::from_millis(75)),
            Err(crate::cli::stream::streaming_types::TurnFailure {
                error: "stream cancelled after identity failure".to_string(),
                partial: crate::PartialTurnData {
                    remote_cancel_required: true,
                    run_id: Some("run-unsettled".to_string()),
                    remote_cancel_run_id: Some("run-unsettled".to_string()),
                    ..Default::default()
                },
            }),
        )
        .await
        .unwrap_err();

        assert!(unsettled.partial.remote_cancel_required);
        assert_eq!(
            unsettled.partial.remote_cancel_run_id.as_deref(),
            Some("run-unsettled")
        );
        drop(holder);
        assert!(
            astra_services::session_journal::SessionExecutionLease::try_acquire(&first).is_err(),
            "an unsettled remote owner must retain its lease after the request returns"
        );
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn exact_cancel_retries_transient_failure_until_settled_while_lease_is_held() {
        let (_sessions, _guard) = crate::tests::isolated_sessions_dir();
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        use wiremock::matchers::{header, method, path};
        use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

        #[derive(Clone)]
        struct SettleWhenAllowed {
            calls: std::sync::Arc<AtomicUsize>,
            allow_settlement: std::sync::Arc<AtomicBool>,
        }

        impl Respond for SettleWhenAllowed {
            fn respond(&self, _request: &Request) -> ResponseTemplate {
                let call = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
                if call == 1 {
                    return ResponseTemplate::new(503);
                }
                ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "run_id": "run-session-binding",
                    "execution_settled": self.allow_settlement.load(Ordering::SeqCst),
                }))
            }
        }

        let server = MockServer::start().await;
        let calls = std::sync::Arc::new(AtomicUsize::new(0));
        // Hold the execution-settlement fact until the assertion, rather than
        // relying on a 100ms scheduling window under parallel test load.
        let allow_settlement = std::sync::Arc::new(AtomicBool::new(false));
        Mock::given(method("DELETE"))
            .and(path("/chat/runs/run-session-binding"))
            .and(header("authorization", "Bearer token"))
            .respond_with(SettleWhenAllowed {
                calls: calls.clone(),
                allow_settlement: allow_settlement.clone(),
            })
            .expect(2..)
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let session_id = format!("cancel-lease-lifetime-{}", uuid::Uuid::new_v4());
        let holder =
            crate::cli::session::session_execution_lease::RequestSessionExecutionLease::new(Some(
                &session_id,
            ))
            .unwrap();

        let task = tokio::spawn(async move {
            let _holder = holder;
            cancel_exact_run_until_settled(&api, "token", "run-session-binding").await
        });
        while calls.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        assert!(
            astra_services::session_journal::SessionExecutionLease::try_acquire(&session_id)
                .is_err(),
            "the session lease must remain held throughout cancel-and-settle"
        );
        allow_settlement.store(true, Ordering::SeqCst);
        task.await.unwrap().unwrap();
        astra_services::session_journal::SessionExecutionLease::try_acquire(&session_id)
            .expect("settled request releases its lease");
    }
}
