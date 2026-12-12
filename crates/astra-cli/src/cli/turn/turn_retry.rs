//! Retry orchestration for recoverable turn failures.

use super::turn_failure_reporting::turn_failure_diagnostic;
use super::turn_settlement::{
    TurnDispatch, settle_failed_turn, settle_interrupted_turn, settle_successful_turn,
};
use super::turn_stream_runner::{TurnAttempt, TurnExecutionInput, TurnExecutionRequest};
use crate::cli::session::session_state::SessionState;

pub(crate) const ATTACHMENT_RECOVERY_TIMEOUT: std::time::Duration =
    std::time::Duration::from_secs(30);
// A raced or incomplete tree should be repaired promptly, without turning a
// persistent invisible blocker into accelerated status polling.
const MAX_BUSY_REFRESH_HINTS: u8 = 2;

struct BusyObservation<'a> {
    observer: &'a dyn super::turn_entry::SessionRunObserver,
    session_id: &'a str,
}

impl Drop for BusyObservation<'_> {
    fn drop(&mut self) {
        self.observer.set_waiting(self.session_id, false);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TurnSettlementOutcome {
    NotStarted,
    Succeeded,
    Interrupted,
    Failed,
}

pub(crate) async fn settle_turn_attempt(
    state: &mut SessionState,
    dispatch: &mut TurnDispatch<'_, '_>,
    attempt: TurnAttempt,
    run_chat_turn: impl for<'a> Fn(
        TurnExecutionRequest<'a>,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = TurnAttempt> + 'a>,
    >,
) -> Result<TurnSettlementOutcome, String> {
    let mut attempt = attempt;
    let mut busy_rejections = 0_u8;
    let mut attachment_refreshed = false;
    let mut auth_refreshed = false;
    let mut attempted_at = dispatch.turn_start;
    let mut busy_observation = None;
    // Each rejection refers to the bearer actually used on that attempt,
    // which may already have rotated during a busy or continuation wait.
    let mut attempted_token = std::borrow::Cow::Borrowed(dispatch.token);
    loop {
        match attempt {
            TurnAttempt::NotStarted(failure) => {
                invalidate_attempt_auth(state);
                if state.has_turn_input(dispatch.line)
                    && can_wait_for_busy_admission(&failure)
                    && let Some((observer, _)) = dispatch.ctx.run_observer
                {
                    // A new busy interval confirms authentication and may
                    // advance the attached continuation before it ends.
                    auth_refreshed = false;
                    attachment_refreshed = false;
                    let attachment_epoch = state.session_attachment_epoch;
                    if !turn_retry_scope_current(state, dispatch, attachment_epoch) {
                        restore_busy_input(
                            state,
                            dispatch,
                            "The account or conversation changed. Your message was not sent.",
                        );
                        return Ok(TurnSettlementOutcome::NotStarted);
                    }
                    if busy_observation.is_none() {
                        observer.set_waiting(dispatch.session_id, true);
                        busy_observation = Some(BusyObservation {
                            observer,
                            session_id: dispatch.session_id,
                        });
                    }
                    let after = std::time::Instant::now();
                    // Promptly repair a raced or incomplete view, then wait
                    // for existing notices or safety reads if a blocker stays.
                    if busy_rejections < MAX_BUSY_REFRESH_HINTS
                        && !state
                            .tui_cancel_token
                            .as_ref()
                            .is_some_and(|token| token.is_cancelled())
                    {
                        observer.request_session_refresh(dispatch.session_id);
                    }
                    if busy_rejections == 0 {
                        dispatch.ui.show_info(
                            "The session is busy. Your message is queued; Astra will retry when the session appears available. Ctrl+C stops waiting; Ctrl+G opens tasks.",
                        );
                    }
                    busy_rejections = busy_rejections.saturating_add(1);
                    let cancellation = state.tui_cancel_token.clone();
                    let cancelled_token = cancellation.clone();
                    let cancelled = async move {
                        match cancelled_token.as_deref() {
                            Some(token) => token.cancelled().await,
                            None => std::future::pending().await,
                        }
                    };
                    tokio::pin!(cancelled);
                    loop {
                        if !turn_retry_scope_current(state, dispatch, attachment_epoch) {
                            restore_busy_input(
                                state,
                                dispatch,
                                "The account or conversation changed. Your message was not sent.",
                            );
                            return Ok(TurnSettlementOutcome::NotStarted);
                        }
                        if cancellation
                            .as_ref()
                            .is_some_and(|token| token.is_cancelled())
                        {
                            restore_busy_input(
                                state,
                                dispatch,
                                "Stopped waiting. Your message was not sent; the previous task may still be running.",
                            );
                            return Ok(TurnSettlementOutcome::NotStarted);
                        }
                        match observer.retry_hint_after(dispatch.session_id, after) {
                            super::turn_entry::SessionRunRetryHint::Ready => break,
                            super::turn_entry::SessionRunRetryHint::Unavailable(message) => {
                                restore_busy_input(state, dispatch, message);
                                return Ok(TurnSettlementOutcome::NotStarted);
                            }
                            super::turn_entry::SessionRunRetryHint::Wait => {}
                        }
                        if observer.capacity_hint_since(dispatch.session_id, attempted_at) {
                            break;
                        }
                        tokio::select! {
                            biased;
                            _ = &mut cancelled => {
                                restore_busy_input(state, dispatch, "Stopped waiting. Your message was not sent; the previous task may still be running.");
                                return Ok(TurnSettlementOutcome::NotStarted);
                            }
                            _ = observer.retry_wakeup().notified() => {}
                            _ = tokio::time::sleep(std::time::Duration::from_secs(1)) => {}
                        }
                    }
                    let auth = crate::cli::session::session_runtime::AdmittedAuth::new(
                        dispatch.token,
                        dispatch.auth_owner.cloned().or_else(|| {
                            dispatch
                                .admitted_server_turn
                                .and_then(|turn| turn.auth_owner.clone())
                        }),
                    );
                    let bearer = match wait_for_turn_credential(
                        state,
                        dispatch,
                        &auth,
                        None,
                        true,
                        attachment_epoch,
                    )
                    .await
                    {
                        Ok(bearer) => bearer,
                        Err(message) => {
                            restore_busy_input(state, dispatch, message);
                            return Ok(TurnSettlementOutcome::NotStarted);
                        }
                    };
                    if cancellation
                        .as_ref()
                        .is_some_and(|token| token.is_cancelled())
                    {
                        restore_busy_input(
                            state,
                            dispatch,
                            "Stopped waiting. Your message was not sent; the previous task may still be running.",
                        );
                        return Ok(TurnSettlementOutcome::NotStarted);
                    }
                    if !turn_retry_scope_current(state, dispatch, attachment_epoch) {
                        restore_busy_input(
                            state,
                            dispatch,
                            "The account or conversation changed. Your message was not sent.",
                        );
                        return Ok(TurnSettlementOutcome::NotStarted);
                    }
                    // Keep the admitted bearer bound to this owner; a newly installed
                    // provider must not substitute another account during dispatch.
                    let retry_api = dispatch.ctx.api.clone().without_bearer_provider();
                    let mut request = retry_request(state, dispatch, &bearer);
                    request.input.api = &retry_api;
                    attempted_at = std::time::Instant::now();
                    attempt = run_chat_turn(request).await;
                    attempted_token = std::borrow::Cow::Owned(bearer);
                    continue;
                }
                if !attachment_refreshed
                    && can_recover_server_attachment(&failure)
                    && dispatch.ctx.permits_admission(state)
                    && let Some(admitted) = dispatch.admitted_server_turn
                {
                    attachment_refreshed = true;
                    attempt = match refresh_stale_continuation(
                        state,
                        dispatch.session_id,
                        &attempted_token,
                        admitted,
                    )
                    .await
                    {
                        Ok(bearer) if dispatch.ctx.permits_admission(state) => {
                            attempted_at = std::time::Instant::now();
                            let attempt =
                                run_chat_turn(retry_request(state, dispatch, &bearer)).await;
                            attempted_token = std::borrow::Cow::Owned(bearer);
                            attempt
                        }
                        Ok(_) => {
                            settle_not_started_turn(state, dispatch, &failure);
                            return Ok(TurnSettlementOutcome::NotStarted);
                        }
                        Err(error) => TurnAttempt::NotStarted(Box::new(crate::TurnFailure {
                            error,
                            partial: crate::PartialTurnData {
                                session_id: Some(dispatch.session_id.to_owned()),
                                ..Default::default()
                            },
                        })),
                    };
                    continue;
                }
                if !auth_refreshed {
                    let retry_started = std::time::Instant::now();
                    match try_retry_after_auth_refresh(
                        state,
                        dispatch,
                        &attempted_token,
                        &failure,
                        &run_chat_turn,
                    )
                    .await
                    {
                        Ok(Some((retry, token))) => {
                            auth_refreshed = true;
                            attempted_at = retry_started;
                            attempt = retry;
                            attempted_token = std::borrow::Cow::Owned(token);
                            continue;
                        }
                        Ok(None) => {}
                        Err(message) => {
                            restore_busy_input(state, dispatch, message);
                            return Ok(TurnSettlementOutcome::NotStarted);
                        }
                    }
                }
                settle_not_started_turn(state, dispatch, &failure);
                return Ok(TurnSettlementOutcome::NotStarted);
            }
            attempt => return Ok(settle_attempt_without_retry(state, dispatch, attempt).await),
        }
    }
}

pub(super) fn is_rejected_server_admission(failure: &crate::TurnFailure) -> bool {
    failure.partial.admission_rejected
        && !failure.partial.prior_admission_ambiguous
        && failure.partial.run_id.is_none()
}

pub(super) fn is_rejected_busy_server_admission(failure: &crate::TurnFailure) -> bool {
    is_rejected_server_admission(failure)
        && matches!(
            failure.partial.error_code.as_deref(),
            Some("session_execution_slot_occupied" | "session_execution_busy")
        )
}

fn can_wait_for_busy_admission(failure: &crate::TurnFailure) -> bool {
    use astra_services::session_context_coordinator::SessionExecutionBlocker;

    if !is_rejected_busy_server_admission(failure) {
        return false;
    }
    if failure.partial.error_code.as_deref() == Some("session_execution_slot_occupied") {
        return true;
    }
    matches!(
        failure
            .partial
            .error_metadata
            .as_ref()
            .and_then(
                |metadata| serde_json::from_value(metadata["execution_blocker"].clone()).ok()
            ),
        Some(SessionExecutionBlocker::ActiveRun | SessionExecutionBlocker::WriterOrReservation)
    )
}

pub(super) fn turn_retry_scope_current(
    state: &SessionState,
    dispatch: &TurnDispatch<'_, '_>,
    attachment_epoch: u64,
) -> bool {
    dispatch
        .ctx
        .run_observer
        .is_none_or(|(_, owner)| owner.is_current())
        && dispatch.auth_owner.is_none_or(|owner| owner.is_current())
        && state.session_id.as_deref() == Some(dispatch.session_id)
        && state.session_attachment_epoch == attachment_epoch
        && dispatch.ctx.permits_admission(state)
}

/// Retry only outcomes the credential owner proves are safe. The same loop
/// serves an idle-session retry and an explicitly rejected bearer.
async fn wait_for_turn_credential(
    state: &SessionState,
    dispatch: &mut TurnDispatch<'_, '_>,
    auth: &crate::cli::session::session_runtime::AdmittedAuth,
    rejected: Option<&str>,
    retry_transient: bool,
    attachment_epoch: u64,
) -> Result<String, &'static str> {
    use crate::cli::session::session_runtime::AccessMiss;

    const STOPPED: &str = "Stopped waiting. Your message was not sent.";
    const CHANGED: &str = "The account or conversation changed. Your message was not sent.";
    const FAILED: &str =
        "Could not refresh the account that sent this message. Your message was not sent.";
    const REAUTH: &str =
        "Sign-in could not be confirmed. Your message was not sent; sign in and retry.";
    let cancellation = state.tui_cancel_token.clone();
    let cancelled_token = cancellation.clone();
    let cancelled = async move {
        match cancelled_token.as_deref() {
            Some(token) => token.cancelled().await,
            None => std::future::pending().await,
        }
    };
    tokio::pin!(cancelled);
    let api = dispatch.admitted_server_turn.map_or_else(
        || dispatch.ctx.api.clone().without_bearer_provider(),
        |turn| turn.api.clone(),
    );
    let mut retry_delay = std::time::Duration::from_secs(1);
    loop {
        if !turn_retry_scope_current(state, dispatch, attachment_epoch) {
            return Err(CHANGED);
        }
        if cancellation
            .as_ref()
            .is_some_and(|token| token.is_cancelled())
        {
            return Err(STOPPED);
        }
        let access = async {
            if retry_transient {
                auth.access_token_result(&api, rejected).await
            } else {
                auth.access_token(&api, rejected)
                    .await
                    .ok_or(AccessMiss::Unavailable)
            }
        };
        let retryable = match wait_for_pre_admission_recovery(cancellation.as_deref(), access).await
        {
            Ok(Ok(bearer)) => {
                if cancellation
                    .as_ref()
                    .is_some_and(|token| token.is_cancelled())
                {
                    return Err(STOPPED);
                }
                if !turn_retry_scope_current(state, dispatch, attachment_epoch) {
                    return Err(CHANGED);
                }
                return Ok(bearer);
            }
            Ok(Err(AccessMiss::ReauthenticationRequired | AccessMiss::NotLoggedIn)) => {
                return Err(REAUTH);
            }
            Ok(Err(AccessMiss::AccountChanged)) => {
                return Err(CHANGED);
            }
            Ok(Err(miss)) => retry_transient && miss.is_transient(),
            Err(_)
                if retry_transient
                    && !cancellation
                        .as_ref()
                        .is_some_and(|token| token.is_cancelled()) =>
            {
                tokio::select! {
                    biased;
                    _ = &mut cancelled => return Err(STOPPED),
                    result = tokio::time::timeout(std::time::Duration::from_secs(1), auth.can_retry_after_timeout()) => matches!(result, Ok(true)),
                }
            }
            _ => false,
        };
        if !retryable {
            return Err(
                if cancellation
                    .as_ref()
                    .is_some_and(|token| token.is_cancelled())
                {
                    STOPPED
                } else {
                    FAILED
                },
            );
        }
        if retry_delay == std::time::Duration::from_secs(1) {
            dispatch.ui.show_info(
                "Waiting for sign-in to become available. Your message is still queued.",
            );
        }
        tokio::select! {
            biased;
            _ = &mut cancelled => return Err(STOPPED),
            _ = tokio::time::sleep(retry_delay) => {}
        }
        retry_delay = (retry_delay * 2).min(std::time::Duration::from_secs(30));
    }
}

fn restore_busy_input(
    state: &mut SessionState,
    dispatch: &mut TurnDispatch<'_, '_>,
    message: &str,
) {
    state.tui_stream_event_tx = None;
    dispatch.ui.show_warning(message);
    let _ = dispatch.ui.restore_input(
        dispatch.restore_line.unwrap_or(dispatch.line),
        Some(dispatch.session_id),
    );
}

pub(super) fn can_refresh_rejected_server_auth(failure: &crate::TurnFailure) -> bool {
    is_rejected_server_admission(failure)
        && failure.partial.failure_kind == Some(astra_core::ErrorKind::Auth)
        && failure
            .partial
            .error_metadata
            .as_ref()
            .is_some_and(|metadata| {
                metadata
                    .get("http_status")
                    .and_then(serde_json::Value::as_u64)
                    == Some(401)
            })
}

pub(super) fn can_recover_server_attachment(failure: &crate::TurnFailure) -> bool {
    is_rejected_server_admission(failure)
        && matches!(
            failure.partial.error_code.as_deref(),
            Some("session_continuation_stale" | "session_resume_required")
        )
}

pub(super) async fn refresh_stale_continuation(
    state: &mut SessionState,
    session_id: &str,
    token: &str,
    admitted: &super::turn_entry::AdmittedServerTurn,
) -> Result<String, String> {
    let attachment_current = |state: &SessionState| {
        admitted.attachment_owner.is_current()
            && state
                .server_resume_attachment
                .as_ref()
                .is_some_and(|(cursor, epoch)| {
                    cursor.session_id == session_id && *epoch == state.session_attachment_epoch
                })
    };
    if !attachment_current(state) {
        return Err("Server attachment changed before recovery; restore the session again".into());
    }
    let (bundle, bearer) = wait_for_pre_admission_recovery(
        state.tui_cancel_token.as_deref(),
        crate::cli::session::session_restore_client::fetch_cloud_continuation_with_bearer(
            &admitted.api,
            session_id,
            token,
            admitted.auth_owner.as_ref(),
        ),
    )
    .await??;
    if !attachment_current(state) {
        return Err("Server attachment changed during recovery; restore the session again".into());
    }
    let continuation = bundle
        .and_then(crate::cli::session::session_continuation::continuation_from_resume_bundle)
        .ok_or("Server continuation is unavailable or failed causal validation")?;
    let (current, _) = state
        .server_resume_attachment
        .as_mut()
        .expect("attachment was checked");
    let next = continuation.resume.cursor;
    if next.owner_id != current.owner_id
        || next.session_id != current.session_id
        || next.branch_id != current.branch_id
        || next.conversation_seq < current.conversation_seq
    {
        return Err("Server continuation no longer matches the attached Session".into());
    }
    *current = next;
    state.history = crate::cli::session::session_continuation::history_pairs_from_messages(
        &continuation.messages,
    );
    state.deferred_tool_activations = continuation.deferred_tool_activations;
    Ok(bearer)
}

async fn wait_for_pre_admission_recovery<T>(
    cancellation: Option<&tokio_util::sync::CancellationToken>,
    recovery: impl std::future::Future<Output = T>,
) -> Result<T, &'static str> {
    let cancelled = async {
        match cancellation {
            Some(token) => token.cancelled().await,
            None => std::future::pending().await,
        }
    };
    tokio::select! {
        biased;
        _ = cancelled => Err("Recovery was cancelled before the message was sent"),
        result = tokio::time::timeout(ATTACHMENT_RECOVERY_TIMEOUT, recovery) =>
            result.map_err(|_| "Recovery timed out before the message was sent"),
    }
}

fn invalidate_attempt_auth(state: &SessionState) {
    if let Some(control) =
        astra_core::sync_poison::recover_mutex_lock(&state.active_turn_local_run_control).as_ref()
    {
        control.invalidate_admitted_auth();
    }
}

async fn try_retry_after_auth_refresh(
    state: &mut SessionState,
    dispatch: &mut TurnDispatch<'_, '_>,
    attempted_token: &str,
    failure: &crate::TurnFailure,
    run_chat_turn: &impl for<'a> Fn(
        TurnExecutionRequest<'a>,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = TurnAttempt> + 'a>,
    >,
) -> Result<Option<(TurnAttempt, String)>, &'static str> {
    if !dispatch.ctx.permits_admission(state) {
        return Ok(None);
    }
    let owner = if let Some(server_turn) = dispatch.admitted_server_turn {
        if !server_turn.attachment_owner.is_current() {
            return Ok(None);
        }
        server_turn.auth_owner.as_ref()
    } else if let Some(admission) = &dispatch.ctx.admission {
        dispatch
            .auth_owner
            .filter(|owner| *owner == admission.owner)
    } else {
        dispatch.auth_owner
    };
    let Some(auth) = super::turn_auth_retry::prepare_auth_refresh_retry(owner, failure) else {
        // Static environment bearers never acquire profile refresh authority.
        return Ok(None);
    };
    let retry_transient =
        dispatch.ctx.run_observer.is_some() && state.has_turn_input(dispatch.line);
    dispatch.ui.show_info("Refreshing your sign-in…");
    let new_token = match wait_for_turn_credential(
        state,
        dispatch,
        &auth,
        Some(attempted_token),
        retry_transient,
        state.session_attachment_epoch,
    )
    .await
    {
        Ok(token) => token,
        Err(message) if retry_transient => return Err(message),
        Err(message) => {
            dispatch.ui.show_warning(message);
            return Ok(None);
        }
    };
    if !turn_retry_scope_current(state, dispatch, state.session_attachment_epoch) {
        return Ok(None);
    }

    let retry_api = dispatch.ctx.api.clone().without_bearer_provider();
    let mut request = retry_request(state, dispatch, &new_token);
    request.input.api = &retry_api;
    let attempt = run_chat_turn(request).await;
    Ok(Some((attempt, new_token)))
}

fn retry_request<'a>(
    state: &'a mut SessionState,
    dispatch: &'a TurnDispatch<'_, '_>,
    token: &'a str,
) -> TurnExecutionRequest<'a> {
    TurnExecutionRequest {
        state,
        input: TurnExecutionInput {
            api: dispatch.ctx.api,

            token,
            message: dispatch.effective_line,
            user_intent: dispatch.user_intent,
            input_runtime_required_texts: dispatch.input_runtime_required_texts,
            input_runtime_volatile_texts: dispatch.input_runtime_volatile_texts,
            session_id: dispatch.session_id,
            admitted_server_turn: dispatch.admitted_server_turn,
            semantic_query_override: dispatch.semantic_query_override,
            explain_analyze_terminal_degraded: dispatch.ctx.explain_analyze_terminal_degraded,
            auth_owner: dispatch.auth_owner,
        },
    }
}

async fn settle_attempt_without_retry(
    state: &mut SessionState,
    dispatch: &mut TurnDispatch<'_, '_>,
    retry: TurnAttempt,
) -> TurnSettlementOutcome {
    let retry = super::turn_reconnect::recover_interactive_attempt(state, dispatch, retry).await;
    state.tui_stream_event_tx = None;
    match retry {
        TurnAttempt::NotStarted(failure) => {
            invalidate_attempt_auth(state);
            settle_not_started_turn(state, dispatch, &failure);
            TurnSettlementOutcome::NotStarted
        }
        TurnAttempt::Interrupted(result) => {
            if let Err(failure) = result.as_ref()
                && super::turn_stream_runner::failure_before_turn_start(failure)
            {
                // Stop never authorizes a retry. With no Run there is nothing to journal.
                settle_not_started_turn(state, dispatch, failure);
                return TurnSettlementOutcome::NotStarted;
            }
            settle_interrupted_turn(state, dispatch, *result).await;
            TurnSettlementOutcome::Interrupted
        }
        TurnAttempt::Completed(result) => match *result {
            Ok(result) => {
                if settle_successful_turn(state, dispatch, result).await {
                    TurnSettlementOutcome::Succeeded
                } else {
                    TurnSettlementOutcome::Failed
                }
            }
            Err(mut retry_failure) => {
                settle_failed_turn(state, dispatch, &mut retry_failure).await;
                TurnSettlementOutcome::Failed
            }
        },
    }
}

fn settle_not_started_turn(
    state: &mut SessionState,
    dispatch: &mut TurnDispatch<'_, '_>,
    failure: &crate::TurnFailure,
) {
    state.tui_stream_event_tx = None;
    let line = dispatch.restore_line.unwrap_or(dispatch.line);
    if is_rejected_busy_server_admission(failure) {
        if !state.has_turn_input(line) {
            dispatch.ui.show_warning(
                "The session is busy. Background updates will be kept for your next message.",
            );
            return;
        }
        super::turn_failure_reporting::report_admission_rejection(
            state,
            line,
            failure,
            dispatch.ui,
        );
        return;
    }
    dispatch.ui.show_error(&turn_failure_diagnostic(failure));
    if state.has_turn_input(line) {
        let _ = dispatch.ui.restore_input(line, state.session_id.as_deref());
    }
}

#[cfg(test)]
mod tests {
    use super::{TurnAttempt, settle_turn_attempt};
    use crate::cli::session::session_state::SessionState;
    use crate::cli::turn::turn_entry::{SessionRunObserver, TurnContext};
    use crate::cli::turn::turn_settlement::TurnDispatch;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Instant;

    struct TestRunObserver {
        session_id: String,
        last_quiet_read: std::sync::Mutex<Option<Instant>>,
        last_capacity_hint: std::sync::Mutex<Option<Instant>>,
        retry_wakeup: tokio::sync::Notify,
        busy_notifications: AtomicUsize,
        authentication_unavailable: std::sync::atomic::AtomicBool,
        waiting: std::sync::atomic::AtomicBool,
    }

    impl Default for TestRunObserver {
        fn default() -> Self {
            Self {
                session_id: "session-1".into(),
                last_quiet_read: std::sync::Mutex::new(None),
                last_capacity_hint: std::sync::Mutex::new(None),
                retry_wakeup: tokio::sync::Notify::new(),
                busy_notifications: AtomicUsize::new(0),
                authentication_unavailable: std::sync::atomic::AtomicBool::new(false),
                waiting: std::sync::atomic::AtomicBool::new(false),
            }
        }
    }

    impl TestRunObserver {
        fn observe_quiet(&self) {
            *self.last_quiet_read.lock().unwrap() = Some(Instant::now());
            self.retry_wakeup.notify_one();
        }

        fn observe_capacity(&self) {
            *self.last_capacity_hint.lock().unwrap() = Some(Instant::now());
            self.retry_wakeup.notify_one();
        }
    }

    impl SessionRunObserver for TestRunObserver {
        fn set_waiting(&self, session_id: &str, waiting: bool) {
            if session_id == self.session_id {
                self.waiting.store(waiting, Ordering::SeqCst);
            }
        }

        fn capacity_hint_since(&self, session_id: &str, after: Instant) -> bool {
            session_id == self.session_id
                && self
                    .last_capacity_hint
                    .lock()
                    .unwrap()
                    .is_some_and(|at| at >= after)
        }

        fn retry_wakeup(&self) -> &tokio::sync::Notify {
            &self.retry_wakeup
        }

        fn request_session_refresh(&self, session_id: &str) {
            if session_id == self.session_id {
                self.busy_notifications.fetch_add(1, Ordering::SeqCst);
            }
        }

        fn waiting_task(
            &self,
            _: &str,
            _: &str,
            _: &mut crate::cli::turn::RunWaitFilter,
        ) -> Option<String> {
            None
        }

        fn retry_hint_after(
            &self,
            session_id: &str,
            after: Instant,
        ) -> super::super::turn_entry::SessionRunRetryHint {
            if session_id == self.session_id
                && self.authentication_unavailable.load(Ordering::SeqCst)
            {
                return super::super::turn_entry::SessionRunRetryHint::Unavailable(
                    "Could not verify your account while waiting. Your message was not sent; reconnect or sign in and try again.",
                );
            }
            if session_id == self.session_id.as_str()
                && self
                    .last_quiet_read
                    .lock()
                    .unwrap()
                    .is_some_and(|read| read >= after)
            {
                super::super::turn_entry::SessionRunRetryHint::Ready
            } else {
                super::super::turn_entry::SessionRunRetryHint::Wait
            }
        }
    }

    fn busy_failure(ambiguous: bool) -> crate::TurnFailure {
        let metadata = serde_json::json!({"admission_state": "rejected"});
        crate::TurnFailure {
            error: "session already has an active run".into(),
            partial: crate::PartialTurnData {
                error_code: Some("session_execution_slot_occupied".into()),
                admission_rejected: !ambiguous
                    && crate::cli::chat_stream::is_pre_admission_rejection(Some(&metadata), None),
                error_metadata: Some(metadata),
                prior_admission_ambiguous: ambiguous,
                ..Default::default()
            },
        }
    }

    #[test]
    fn rejected_server_auth_retry_requires_an_unambiguous_unstarted_attempt() {
        let rejected = || crate::TurnFailure {
            error: "server bearer rejected".into(),
            partial: crate::PartialTurnData {
                admission_rejected: true,
                failure_kind: Some(astra_core::ErrorKind::Auth),
                error_metadata: Some(serde_json::json!({"http_status": 401})),
                ..Default::default()
            },
        };
        assert!(super::can_refresh_rejected_server_auth(&rejected()));
        for change in [
            |p: &mut crate::PartialTurnData| p.admission_rejected = false,
            |p: &mut crate::PartialTurnData| p.prior_admission_ambiguous = true,
            |p: &mut crate::PartialTurnData| p.run_id = Some("existing-run".into()),
            |p: &mut crate::PartialTurnData| p.failure_kind = Some(astra_core::ErrorKind::Network),
            |p: &mut crate::PartialTurnData| {
                p.error_metadata = Some(serde_json::json!({"http_status": 403}))
            },
        ] {
            let mut failure = rejected();
            change(&mut failure.partial);
            assert!(!super::can_refresh_rejected_server_auth(&failure));
        }
    }

    #[tokio::test(start_paused = true)]
    #[serial_test::serial]
    async fn busy_session_queues_only_a_proven_unadmitted_message() {
        let _credentials = crate::tests::isolate_credentials();
        let ambiguous = busy_failure(true);
        assert!(!super::is_rejected_busy_server_admission(&ambiguous));
        assert!(!super::super::turn_stream_runner::failure_before_turn_start(&ambiguous));
        let text = Some("new message");
        for (
            cancel,
            session_changed,
            has_observer,
            busy_twice,
            line,
            auth_failure,
            raced_release,
        ) in [
            (false, false, true, false, text, false, false),
            (true, false, true, false, text, false, false),
            (false, true, true, false, text, false, false),
            (false, false, false, false, text, false, false),
            (false, false, true, true, text, false, false),
            (false, false, true, true, text, false, true),
            (false, false, true, false, None, false, false),
            (false, false, true, false, text, true, false),
            (false, false, true, false, Some(""), false, false),
        ] {
            let background = line.is_none();
            let line = line.unwrap_or_default();
            let api = astra_thin_client::ThinClient::new("http://127.0.0.1:9", None).unwrap();
            let observer = TestRunObserver::default();
            let owner = crate::cli::cli_config::cli_utils::cli_owner_auth_snapshot();
            let ctx = TurnContext {
                api: &api,
                profile: None,
                admission: None,
                post_commit_tx: None,
                explain_analyze_terminal_degraded: None,
                run_observer: has_observer
                    .then_some((&observer as &dyn SessionRunObserver, &owner)),
            };
            let token = std::sync::Arc::new(tokio_util::sync::CancellationToken::new());
            let mut state = SessionState {
                session_id: Some(
                    if session_changed {
                        "other-session"
                    } else {
                        "session-1"
                    }
                    .into(),
                ),
                tui_cancel_token: Some(token.clone()),
                ..SessionState::default()
            };
            if line.is_empty() && !background {
                state.image_submission =
                    Some(crate::cli::session::session_state::ImageSubmission {
                        submission_id: "image-only".into(),
                        parts: vec![serde_json::json!({"type":"image_url"})],
                    });
            }
            let mut ui = crate::tests::TestUi::default();
            let mut dispatch = TurnDispatch {
                ctx: &ctx,
                line,
                restore_line: None,
                effective_line: line,
                user_intent: line,
                input_runtime_required_texts: &[],
                input_runtime_volatile_texts: &[],
                token: "token",
                session_id: "session-1",
                admitted_server_turn: None,
                semantic_query_override: None,
                turn_start: Instant::now(),
                ui: &mut ui,
                turn_usage_sink: None,
                auth_owner: None,
            };
            let calls = AtomicUsize::new(0);
            let attempt = TurnAttempt::NotStarted(Box::new(busy_failure(false)));
            let action = async {
                tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                assert_eq!(calls.load(Ordering::SeqCst), 0);
                if cancel {
                    token.cancel();
                } else if auth_failure {
                    observer
                        .authentication_unavailable
                        .store(true, Ordering::SeqCst);
                } else {
                    observer.observe_quiet();
                    if busy_twice {
                        while calls.load(Ordering::SeqCst) == 0 {
                            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                        }
                        if !raced_release {
                            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                            assert_eq!(
                                calls.load(Ordering::SeqCst),
                                1,
                                "a fresh read is required before another retry"
                            );
                            observer.observe_quiet();
                        }
                    }
                }
            };
            let (outcome, ()) = tokio::join!(
                settle_turn_attempt(&mut state, &mut dispatch, attempt, |request| {
                    assert_eq!(request.input.message, line);
                    let call = calls.fetch_add(1, Ordering::SeqCst);
                    if busy_twice && call == 0 && raced_release {
                        // The release arrives before this POST reports busy.
                        observer.observe_capacity();
                    }
                    Box::pin(async move {
                        let failure = if busy_twice && call == 0 {
                            busy_failure(false)
                        } else {
                            crate::TurnFailure {
                                error: "rejected for a different reason".into(),
                                partial: Default::default(),
                            }
                        };
                        TurnAttempt::NotStarted(Box::new(failure))
                    })
                }),
                action,
            );
            assert_eq!(outcome.unwrap(), super::TurnSettlementOutcome::NotStarted);
            assert!(!observer.waiting.load(Ordering::SeqCst));
            assert_eq!(
                calls.load(Ordering::SeqCst),
                usize::from(
                    !cancel && !session_changed && has_observer && !background && !auth_failure
                ) * (1 + usize::from(busy_twice))
            );
            if background {
                assert!(ui.restored_inputs.is_empty());
                assert!(
                    ui.warnings
                        .iter()
                        .any(|warning| warning.contains("Background updates"))
                );
            } else {
                assert_eq!(ui.restored_inputs, vec![line]);
                if auth_failure {
                    assert!(
                        ui.warnings
                            .iter()
                            .any(|warning| warning.contains("Could not verify your account"))
                    );
                }
            }
        }
    }

    #[test]
    fn only_transient_busy_blockers_use_the_run_observer() {
        for (blocker, wait) in [
            ("active_run", true),
            ("writer_or_reservation", true),
            ("binding_not_ready", false),
            ("unresolved_tool", false),
            ("owner_unavailable", false),
            ("unknown", false),
        ] {
            let mut failure = busy_failure(false);
            failure.partial.error_code = Some("session_execution_busy".into());
            failure.partial.error_metadata = Some(serde_json::json!({
                "admission_state": "rejected", "execution_blocker": blocker
            }));
            assert_eq!(
                super::can_wait_for_busy_admission(&failure),
                wait,
                "{blocker}"
            );
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn disconnected_stream_then_busy_retries_preserve_control_and_notifications() {
        use crate::cli::mock_llm::{MockLlmServer, MockScenario};
        use crate::cli::turn::turn_entry::{
            ChatInput, InteractiveTurnOutcome, handle_chat_input_with_ui,
        };

        let _home = crate::test_utils::HomeGuard::temp();
        let (_sessions, _sessions_guard) = crate::tests::isolated_sessions_dir();
        let _credentials = crate::tests::isolate_credentials();
        let server = MockLlmServer::start(MockScenario::DisconnectThenBusyThenComplete)
            .await
            .unwrap();
        let api = astra_thin_client::ThinClient::new(&server.base_url, None).unwrap();
        let observer = TestRunObserver {
            session_id: "mock-session".into(),
            ..Default::default()
        };
        let owner = crate::cli::cli_config::cli_utils::cli_owner_auth_snapshot();
        let (stream_tx, _stream_rx) = tokio::sync::mpsc::channel(256);
        let (approval_tx, _approval_rx) = tokio::sync::mpsc::channel(16);
        let (ask_tx, _ask_rx) = tokio::sync::mpsc::channel(16);
        let mut state = SessionState {
            session_id: Some("mock-session".into()),
            model: Some("gpt-5".into()),
            tui_render_policy: Some(crate::cli::stream::stream_render::RenderPolicy::Silent),
            tui_stream_event_tx: Some(stream_tx.clone()),
            tui_approval_request_tx: Some(approval_tx),
            tui_ask_user_request_tx: Some(ask_tx),
            tui_cancel_token: Some(std::sync::Arc::new(
                tokio_util::sync::CancellationToken::new(),
            )),
            ..SessionState::default()
        };
        let mut ui = crate::tests::TestUi::default();
        let context = || TurnContext {
            api: &api,
            profile: None,
            admission: None,
            post_commit_tx: None,
            explain_analyze_terminal_degraded: None,
            run_observer: Some((&observer, &owner)),
        };

        let first = handle_chat_input_with_ui(
            ChatInput::Conversation("original task".into()),
            Some("token"),
            crate::cli::session::session_runtime::AccessMiss::NotLoggedIn,
            &mut state,
            context(),
            &mut ui,
        )
        .await
        .unwrap();
        assert!(matches!(first, InteractiveTurnOutcome::Failed(_)));
        assert_eq!(server.received_requests().len(), 1);
        assert!(
            state
                .active_turn_local_run_control
                .lock()
                .unwrap()
                .is_none()
        );
        state.tui_stream_event_tx = Some(stream_tx);
        let turn_control = super::super::local_run_control::LocalRunControl::shared();
        *state.active_turn_local_run_control.lock().unwrap() = Some(turn_control.clone());
        let active_control = state.active_turn_local_run_control.clone();

        let release = async {
            tokio::time::timeout(std::time::Duration::from_secs(10), async {
                while observer.busy_notifications.load(Ordering::SeqCst) < 1 {
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("the follow-up reaches admission");
            assert_eq!(
                server.received_requests().len(),
                2,
                "busy input must wait before retry"
            );
            turn_control
                .accept_runtime_notification("background task finished")
                .unwrap();
            // A quiet snapshot is only a hint: the Server can still reject
            // this retry because the tree is partial or admission raced it.
            observer.observe_quiet();
            tokio::time::timeout(std::time::Duration::from_secs(10), async {
                while server.received_requests().len() < 3
                    || turn_control.admitted_auth().borrow().is_some()
                {
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("the second busy rejection enters a fresh wait");
            assert_eq!(server.received_requests().len(), 3);
            assert!(
                active_control
                    .lock()
                    .unwrap()
                    .as_ref()
                    .is_some_and(|current| std::sync::Arc::ptr_eq(current, &turn_control))
            );
            assert!(
                turn_control.admitted_auth().borrow().is_none(),
                "a rejected attempt must not bind TUI controls to a nonexistent Run"
            );
            observer.observe_quiet();
            tokio::time::timeout(std::time::Duration::from_secs(10), async {
                while server.received_requests().len() < 4
                    || turn_control.admitted_auth().borrow().is_some()
                {
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("a further definite busy rejection keeps the message queued");
            server.finish_disconnected_run();
            observer.observe_quiet();
        };
        let (second, ()) = tokio::join!(
            handle_chat_input_with_ui(
                ChatInput::Conversation("follow-up".into()),
                Some("token"),
                crate::cli::session::session_runtime::AccessMiss::NotLoggedIn,
                &mut state,
                context(),
                &mut ui,
            ),
            release,
        );
        assert!(
            matches!(second.unwrap(), InteractiveTurnOutcome::Completed(_)),
            "{:?}",
            ui.errors
        );
        let requests = server.received_requests();
        assert_eq!(requests.len(), 5);
        assert_eq!(requests[0]["message"], "original task");
        assert_eq!(requests[1]["message"], "follow-up");
        assert_eq!(requests[2]["message"], "follow-up");
        assert_eq!(requests[3]["message"], "follow-up");
        assert_eq!(requests[4]["message"], "follow-up");
        for request in &requests[2..] {
            assert!(
                request.to_string().contains("background task finished"),
                "the accepted retry must retain facts sent to a rejected attempt"
            );
        }
        assert!(turn_control.take_pending_runtime_notifications().is_empty());
        assert!(server.cancellation_requests().is_empty());
        assert!(ui.restored_inputs.is_empty());
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn ordinary_session_recovers_a_rejected_server_bearer_and_keeps_its_stream() {
        use crate::cli::cli_config::cli_utils::{self, CredentialsFile, Profile};
        use crate::cli::mock_llm::{MockLlmServer, MockScenario};
        use crate::cli::turn::turn_entry::{
            ChatInput, InteractiveTurnOutcome, handle_chat_input_with_ui,
        };
        use axum::{Json, Router, routing::post};

        let _home = crate::test_utils::HomeGuard::temp();
        let (_sessions, _sessions_guard) = crate::tests::isolated_sessions_dir();
        let _credentials = crate::tests::isolate_credentials();
        let _env = crate::test_utils::ProcessEnvGuard::remove("ASTRA_ACCESS_TOKEN");
        let mut credentials = CredentialsFile::default();
        credentials.profiles.insert(
            "default".into(),
            Profile {
                account_id: Some("owner".into()),
                access_token: Some("access-a".into()),
                refresh_token: Some("refresh-a".into()),
                ..Default::default()
            },
        );
        cli_utils::save_credentials(&credentials).unwrap();
        let _identity =
            cli_utils::install_cli_profile_identity_for_test("default", Some("owner")).unwrap();
        let refreshes = std::sync::Arc::new(AtomicUsize::new(0));
        let calls = refreshes.clone();
        let routes = Router::new().route("/auth/refresh", post(move |Json(body): Json<serde_json::Value>| {
            let calls = calls.clone();
            async move {
                assert_eq!(body["refresh_token"], "refresh-a");
                calls.fetch_add(1, Ordering::SeqCst);
                Json(serde_json::json!({"user_id":"owner", "access_token":"access-b", "refresh_token":"refresh-b"}))
            }
        }));
        let server =
            MockLlmServer::start_with_routes(MockScenario::AuthRejectedOnceThenComplete, routes)
                .await
                .unwrap();
        let api = astra_thin_client::ThinClient::new(&server.base_url, None).unwrap();
        let (stream_tx, mut stream_rx) = tokio::sync::mpsc::channel(256);
        let (approval_tx, _approval_rx) = tokio::sync::mpsc::channel(16);
        let (ask_tx, _ask_rx) = tokio::sync::mpsc::channel(16);
        let mut state = SessionState {
            session_id: Some("mock-session".into()),
            model: Some("gpt-5".into()),
            tui_render_policy: Some(crate::cli::stream::stream_render::RenderPolicy::Silent),
            tui_stream_event_tx: Some(stream_tx),
            tui_approval_request_tx: Some(approval_tx),
            tui_ask_user_request_tx: Some(ask_tx),
            ..SessionState::default()
        };
        let mut ui = crate::tests::TestUi::default();
        let context = TurnContext {
            api: &api,
            profile: None,
            admission: None,
            post_commit_tx: None,
            explain_analyze_terminal_degraded: None,
            run_observer: None,
        };
        assert!(state.server_resume_attachment.is_none());
        let outcome = handle_chat_input_with_ui(
            ChatInput::Conversation("follow-up".into()),
            Some("access-a"),
            crate::cli::session::session_runtime::AccessMiss::NotLoggedIn,
            &mut state,
            context,
            &mut ui,
        )
        .await
        .unwrap();
        assert!(
            matches!(outcome, InteractiveTurnOutcome::Completed(_)),
            "{:?}",
            ui.errors
        );
        let requests = server.received_requests();
        assert_eq!(requests.len(), 2);
        assert!(
            requests
                .iter()
                .all(|request| request["message"] == "follow-up")
        );
        assert_eq!(refreshes.load(Ordering::SeqCst), 1);
        assert!(ui.restored_inputs.is_empty());
        let mut received_answer = false;
        while let Ok(event) = stream_rx.try_recv() {
            if let crate::cli::chat_stream::StreamEvent::Token { text, .. } = event {
                received_answer |=
                    text.contains("Message received after the session became available.");
            }
        }
        assert!(
            received_answer,
            "the successful retry must retain its TUI stream"
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn restored_session_recovers_new_stale_heads_after_busy_intervals() {
        use crate::cli::cli_config::cli_utils;
        use astra_turn_core::active_conversation::ActiveConversation;
        use wiremock::{
            Mock, MockServer, ResponseTemplate,
            matchers::{method, path, query_param},
        };

        let (_dir, _sessions) = crate::tests::isolated_sessions_dir();
        let _credentials = crate::tests::isolate_credentials();
        let session_id = "busy-restored-turn";
        let first = ActiveConversation::empty(&cli_utils::cli_user_id(), session_id)
            .unwrap()
            .prepare_commit(
                1,
                None,
                vec![serde_json::json!({"role":"user","content":"first"})],
            )
            .unwrap()
            .next;
        let latest = first
            .prepare_commit(
                2,
                None,
                vec![
                    serde_json::json!({"role":"user","content":"first"}),
                    serde_json::json!({"role":"assistant","content":"answer"}),
                ],
            )
            .unwrap()
            .next;
        let newer = latest
            .prepare_commit(
                3,
                None,
                vec![
                    serde_json::json!({"role":"user","content":"first"}),
                    serde_json::json!({"role":"assistant","content":"answer"}),
                    serde_json::json!({"role":"user","content":"next"}),
                    serde_json::json!({"role":"assistant","content":"new answer"}),
                ],
            )
            .unwrap()
            .next;
        for (scenario, expected_resumes, expected_attempts) in [
            ("stale-stale", 1, 1),
            ("busy-stop", 0, 1),
            ("busy-stale", 1, 2),
            ("stale-busy-stale", 2, 3),
        ] {
            let server = MockServer::start().await;
            let resumes = std::sync::Arc::new(AtomicUsize::new(0));
            let responses = resumes.clone();
            let heads = [latest.clone(), newer.clone()];
            Mock::given(method("POST"))
                .and(path(format!("/sessions/{session_id}/resume")))
                .and(query_param("continuation_only", "true"))
                .respond_with(move |_: &wiremock::Request| {
                    let count = responses.fetch_add(1, Ordering::SeqCst);
                    let head = &heads[count.min(1)];
                    ResponseTemplate::new(200).set_body_json(serde_json::json!({
                        "session_id": session_id,
                        "resume_bundle": astra_turn_types::ResumeBundleV1 {
                            schema_version: astra_turn_types::RESUME_BUNDLE_SCHEMA_VERSION,
                            source: astra_turn_types::ResumeSourceV1::CanonicalJournal,
                            cursor: head.cursor().clone(), conversation_messages: head.materialize(),
                            materialized_conversation_root_hash: None, degraded_reasons: Vec::new(),
                            repair_actions: Vec::new(), projections: Default::default(),
                        }
                    }))
                }).expect(expected_resumes).mount(&server).await;
            let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
            let mut state = SessionState::default();
            state.set_session_id(session_id);
            state.server_resume_attachment =
                Some((first.cursor().clone(), state.session_attachment_epoch));
            let admission = super::super::turn_entry::acquire_interactive_turn_admission(
                &mut state, &api, None,
            )
            .unwrap()
            .unwrap();
            let admitted = admission.server_turn.as_ref().unwrap();
            let observer = TestRunObserver {
                session_id: session_id.into(),
                ..Default::default()
            };
            let owner = cli_utils::cli_owner_auth_snapshot();
            let ctx = TurnContext {
                api: &admitted.api,
                profile: None,
                admission: None,
                post_commit_tx: None,
                run_observer: Some((&observer, &owner)),
                explain_analyze_terminal_degraded: None,
            };
            let mut ui = crate::tests::TestUi::default();
            let mut dispatch = TurnDispatch {
                ctx: &ctx,
                line: "follow-up",
                restore_line: None,
                effective_line: "follow-up",
                user_intent: "follow-up",
                input_runtime_required_texts: &[],
                input_runtime_volatile_texts: &[],
                token: "token",
                session_id,
                admitted_server_turn: Some(admitted),
                semantic_query_override: None,
                turn_start: Instant::now(),
                ui: &mut ui,
                turn_usage_sink: None,
                auth_owner: None,
            };
            let stale = || crate::TurnFailure {
                error: "stale".into(),
                partial: crate::PartialTurnData {
                    admission_rejected: true,
                    error_code: Some("session_continuation_stale".into()),
                    ..Default::default()
                },
            };
            let stop = || crate::TurnFailure {
                error: "stop".into(),
                partial: crate::PartialTurnData {
                    admission_rejected: true,
                    ..Default::default()
                },
            };
            let initial = if scenario.starts_with("busy") {
                busy_failure(false)
            } else {
                stale()
            };
            let attempts = std::cell::Cell::new(0);
            let settle = settle_turn_attempt(
                &mut state,
                &mut dispatch,
                TurnAttempt::NotStarted(Box::new(initial)),
                |request| {
                    let n = attempts.get() + 1;
                    attempts.set(n);
                    let expected = match (scenario, n) {
                        ("busy-stop" | "busy-stale", 1) => first.cursor(),
                        ("stale-busy-stale", 3) => newer.cursor(),
                        _ => latest.cursor(),
                    };
                    assert_eq!(
                        &request.state.server_resume_attachment.as_ref().unwrap().0,
                        expected
                    );
                    assert_eq!(request.input.message, "follow-up");
                    assert_eq!(request.input.token, "token");
                    if expected == latest.cursor() {
                        assert_eq!(request.state.history, [("first".into(), "answer".into())]);
                    } else if expected == newer.cursor() {
                        assert_eq!(
                            request.state.history,
                            [
                                ("first".into(), "answer".into()),
                                ("next".into(), "new answer".into()),
                            ]
                        );
                    }
                    Box::pin(async move {
                        let failure = match (scenario, n) {
                            ("stale-stale", 1) | ("busy-stale", 1) | ("stale-busy-stale", 2) => {
                                stale()
                            }
                            ("stale-busy-stale", 1) => busy_failure(false),
                            _ => stop(),
                        };
                        TurnAttempt::NotStarted(Box::new(failure))
                    })
                },
            );
            let wake = async {
                if scenario.contains("busy") {
                    while observer.busy_notifications.load(Ordering::SeqCst) == 0 {
                        tokio::task::yield_now().await;
                    }
                    observer.observe_quiet();
                }
            };
            let (outcome, ()) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
                tokio::join!(settle, wake)
            })
            .await
            .expect("queued retry must make progress");
            assert_eq!(outcome.unwrap(), super::TurnSettlementOutcome::NotStarted);
            assert_eq!(attempts.get(), expected_attempts, "{scenario}");
            assert_eq!(
                resumes.load(Ordering::SeqCst),
                expected_resumes as usize,
                "{scenario}"
            );
            assert_eq!(ui.restored_inputs, ["follow-up"]);
            server.verify().await;
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn busy_retry_refreshes_the_bearer_rejected_on_the_retry() {
        for attached in [true, false] {
            check_busy_retry_auth_refresh(attached).await;
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn queued_rejected_bearer_recovers_only_safe_refresh_failures() {
        use crate::cli::cli_config::cli_utils::{self, CredentialsFile, Profile};
        use crate::tui::{TuiAppEvent, ui_adapter::TuiUiAdapter};
        use axum::{Json, Router, http::StatusCode, routing::post};

        let (_sessions, _sessions_guard) = crate::tests::isolated_sessions_dir();
        let _credentials = crate::tests::isolate_credentials();
        let _env = crate::test_utils::ProcessEnvGuard::remove("ASTRA_ACCESS_TOKEN");
        for ambiguous in [false, true] {
            let mut credentials = CredentialsFile::default();
            credentials.profiles.insert(
                "default".into(),
                Profile {
                    account_id: Some("owner".into()),
                    access_token: Some("access-a".into()),
                    refresh_token: Some("refresh-a".into()),
                    ..Default::default()
                },
            );
            cli_utils::save_credentials(&credentials).unwrap();
            let _identity =
                cli_utils::install_cli_profile_identity_for_test("default", Some("owner")).unwrap();
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let address = listener.local_addr().unwrap();
            drop(listener);
            let api =
                astra_thin_client::ThinClient::new(&format!("http://{address}"), None).unwrap();
            let owner = crate::cli::session::session_runtime::capture_admitted_auth_owner(
                &api, None, "access-a",
            )
            .await
            .unwrap();
            let sid = if ambiguous {
                "queued-auth-unknown"
            } else {
                "queued-auth-offline"
            };
            let mut state = SessionState::default();
            state.set_session_id(sid);
            state.journal = Some(astra_services::session_journal::JournalWriter::new(sid).unwrap());
            let observer = TestRunObserver {
                session_id: sid.into(),
                ..Default::default()
            };
            let ctx = TurnContext {
                api: &api,
                profile: None,
                admission: None,
                post_commit_tx: None,
                run_observer: Some((&observer, &owner)),
                explain_analyze_terminal_degraded: None,
            };
            let restored =
                std::sync::Arc::new(std::sync::Mutex::new(std::collections::VecDeque::new()));
            let (ui_tx, mut ui_rx) = tokio::sync::mpsc::channel(16);
            let mut ui = TuiUiAdapter::new(ui_tx, restored.clone(), "queued-auth", None, None);
            let mut dispatch = TurnDispatch {
                ctx: &ctx,
                line: "follow-up",
                restore_line: None,
                effective_line: "follow-up",
                user_intent: "follow-up",
                input_runtime_required_texts: &[],
                input_runtime_volatile_texts: &[],
                token: "access-a",
                session_id: sid,
                admitted_server_turn: None,
                semantic_query_override: None,
                turn_start: Instant::now(),
                ui: &mut ui,
                turn_usage_sink: None,
                auth_owner: Some(&owner),
            };
            let attempted = std::sync::Mutex::new(Vec::new());
            let settle = settle_turn_attempt(
                &mut state,
                &mut dispatch,
                TurnAttempt::NotStarted(Box::new(busy_failure(false))),
                |request| {
                    let mut attempts = attempted.lock().unwrap();
                    attempts.push(request.input.token.to_owned());
                    let first = attempts.len() == 1;
                    drop(attempts);
                    Box::pin(async move {
                        if first {
                            TurnAttempt::NotStarted(Box::new(crate::TurnFailure {
                                error: "bearer rejected".into(),
                                partial: crate::PartialTurnData {
                                    admission_rejected: true,
                                    failure_kind: Some(astra_core::ErrorKind::Auth),
                                    error_metadata: Some(serde_json::json!({"http_status":401})),
                                    ..Default::default()
                                },
                            }))
                        } else {
                            TurnAttempt::Completed(Box::new(Ok(crate::tests::stub_stream_result(
                                "done",
                            ))))
                        }
                    })
                },
            );
            let requests = std::sync::Arc::new(AtomicUsize::new(0));
            let count = requests.clone();
            let app = Router::new().route("/auth/refresh", post(move |Json(body): Json<serde_json::Value>| {
                let count = count.clone();
                async move {
                    assert_eq!(body["refresh_token"], "refresh-a");
                    count.fetch_add(1, Ordering::SeqCst);
                    if ambiguous {
                        (StatusCode::SERVICE_UNAVAILABLE, Json(serde_json::json!({"error":"unknown"})))
                    } else {
                        (StatusCode::OK, Json(serde_json::json!({"user_id":"owner", "access_token":"access-b", "refresh_token":"refresh-b"})))
                    }
                }
            }));
            let driver = async {
                while observer.busy_notifications.load(Ordering::SeqCst) == 0 {
                    tokio::task::yield_now().await;
                }
                if !ambiguous {
                    observer.observe_quiet();
                    loop {
                        match ui_rx.recv().await {
                            Some(TuiAppEvent::SystemInfo(message))
                                if message.contains("Waiting for sign-in") =>
                            {
                                break;
                            }
                            Some(_) => {}
                            None => panic!("queued message stopped before connectivity returned"),
                        }
                    }
                }
                let listener = tokio::net::TcpListener::bind(address).await.unwrap();
                let (shutdown, stopped) = tokio::sync::oneshot::channel::<()>();
                let server = tokio::spawn(async move {
                    axum::serve(listener, app)
                        .with_graceful_shutdown(async {
                            let _ = stopped.await;
                        })
                        .await
                        .unwrap();
                });
                if ambiguous {
                    observer.observe_quiet();
                }
                loop {
                    let count = attempted.lock().unwrap().len();
                    if (ambiguous && requests.load(Ordering::SeqCst) == 1)
                        || (!ambiguous && count == 2)
                    {
                        break;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
                let _ = shutdown.send(());
                server.await.unwrap();
            };
            let (outcome, ()) = tokio::time::timeout(std::time::Duration::from_secs(15), async {
                tokio::join!(settle, driver)
            })
            .await
            .expect("queued authentication recovery must settle");
            assert_eq!(requests.load(Ordering::SeqCst), 1);
            if ambiguous {
                assert_eq!(outcome.unwrap(), super::TurnSettlementOutcome::NotStarted);
                assert_eq!(*attempted.lock().unwrap(), ["access-a"]);
                assert_eq!(restored.lock().unwrap()[0].text, "follow-up");
            } else {
                assert_eq!(outcome.unwrap(), super::TurnSettlementOutcome::Succeeded);
                assert_eq!(*attempted.lock().unwrap(), ["access-a", "access-b"]);
                assert!(restored.lock().unwrap().is_empty());
            }
        }
    }

    async fn check_busy_retry_auth_refresh(attached: bool) {
        use crate::cli::cli_config::cli_utils::{self, CredentialsFile, Profile};
        use crate::cli::session::session_runtime::{AdmittedAuth, capture_admitted_auth_owner};
        use crate::cli::turn::turn_entry::acquire_interactive_turn_admission;
        use astra_turn_core::active_conversation::ActiveConversation;
        use wiremock::matchers::{body_json, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let (_sessions, _sessions_guard) = crate::tests::isolated_sessions_dir();
        let _credentials = crate::tests::isolate_credentials();
        let _env = crate::test_utils::ProcessEnvGuard::remove("ASTRA_ACCESS_TOKEN");
        let mut credentials = CredentialsFile::default();
        credentials.profiles.insert(
            "default".into(),
            Profile {
                account_id: Some("owner".into()),
                access_token: Some("access-a".into()),
                refresh_token: Some("refresh-a".into()),
                ..Default::default()
            },
        );
        cli_utils::save_credentials(&credentials).unwrap();
        let _identity =
            cli_utils::install_cli_profile_identity_for_test("default", Some("owner")).unwrap();
        let server = MockServer::start().await;
        for (refresh, next_access, next_refresh) in [
            ("refresh-a", "access-b", "refresh-b"),
            ("refresh-b", "access-c", "refresh-c"),
        ] {
            Mock::given(method("POST"))
                .and(path("/auth/refresh"))
                .and(body_json(serde_json::json!({"refresh_token":refresh})))
                .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "user_id":"owner", "access_token":next_access, "refresh_token":next_refresh,
                })))
                .expect(1)
                .mount(&server)
                .await;
        }
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let owner = capture_admitted_auth_owner(&api, None, "access-a")
            .await
            .unwrap();
        let sid = "busy-auth-rotation";
        let cursor = ActiveConversation::empty("owner", sid)
            .unwrap()
            .cursor()
            .clone();
        let mut state = SessionState::default();
        state.set_session_id(sid);
        if attached {
            state.server_resume_attachment = Some((cursor, state.session_attachment_epoch));
        }
        let admission = acquire_interactive_turn_admission(&mut state, &api, Some(&owner))
            .unwrap()
            .unwrap();
        let admitted = admission.server_turn.as_ref();
        assert_eq!(admitted.is_some(), attached);
        // The queued turn captured A, but another authorized operation rotated
        // it to B before the busy slot became available.
        assert_eq!(
            AdmittedAuth::Owner(owner.clone())
                .access_token(&api, Some("access-a"))
                .await
                .as_deref(),
            Some("access-b")
        );
        let observer = TestRunObserver {
            session_id: sid.into(),
            ..Default::default()
        };
        let ctx = TurnContext {
            api: &api,
            profile: None,
            admission: None,
            post_commit_tx: None,
            run_observer: Some((&observer, &owner)),
            explain_analyze_terminal_degraded: None,
        };
        let mut ui = crate::tests::TestUi::default();
        let mut dispatch = TurnDispatch {
            ctx: &ctx,
            line: "follow-up",
            restore_line: None,
            effective_line: "follow-up",
            user_intent: "follow-up",
            input_runtime_required_texts: &[],
            input_runtime_volatile_texts: &[],
            token: "access-a",
            session_id: sid,
            admitted_server_turn: admitted,
            semantic_query_override: None,
            turn_start: Instant::now(),
            ui: &mut ui,
            turn_usage_sink: None,
            auth_owner: Some(&owner),
        };
        let attempted = std::sync::Mutex::new(Vec::new());
        let settle = settle_turn_attempt(
            &mut state,
            &mut dispatch,
            TurnAttempt::NotStarted(Box::new(busy_failure(false))),
            |request| {
                let mut attempts = attempted.lock().unwrap();
                attempts.push(request.input.token.to_owned());
                let first = attempts.len() == 1;
                drop(attempts);
                Box::pin(async move {
                    let failure = if first {
                        crate::TurnFailure {
                            error: "retry bearer rejected".into(),
                            partial: crate::PartialTurnData {
                                failure_kind: Some(astra_core::ErrorKind::Auth),
                                admission_rejected: true,
                                error_metadata: Some(serde_json::json!({"http_status":401})),
                                ..Default::default()
                            },
                        }
                    } else {
                        crate::TurnFailure {
                            error: "stop after retry".into(),
                            partial: crate::PartialTurnData {
                                admission_rejected: true,
                                ..Default::default()
                            },
                        }
                    };
                    if super::super::turn_stream_runner::failure_before_turn_start(&failure) {
                        TurnAttempt::NotStarted(Box::new(failure))
                    } else {
                        TurnAttempt::Completed(Box::new(Err(failure)))
                    }
                })
            },
        );
        let wake = async {
            while observer.busy_notifications.load(Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
            observer.observe_quiet();
        };
        let (outcome, ()) = tokio::join!(settle, wake);
        assert_eq!(outcome.unwrap(), super::TurnSettlementOutcome::NotStarted);
        assert_eq!(*attempted.lock().unwrap(), ["access-b", "access-c"]);
        assert_eq!(ui.restored_inputs, ["follow-up"]);
        server.verify().await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn queued_input_waits_for_native_refresh_and_remains_cancellable() {
        use crate::cli::cli_config::cli_utils;
        use crate::tui::TuiAppEvent;
        use crate::tui::ui_adapter::TuiUiAdapter;
        use fs2::FileExt;

        let (_sessions, _sessions_guard) = crate::tests::isolated_sessions_dir();
        let _credentials = crate::tests::isolate_credentials();
        let _env = crate::test_utils::ProcessEnvGuard::remove("ASTRA_ACCESS_TOKEN");
        let root = tempfile::tempdir().unwrap();
        let store =
            astra_credentials::native::NativeStore::with_directory(root.path().join("native"));
        let mut session = crate::cli::native_auth::test_session();
        session.environment.astra_url = "http://127.0.0.1:9".into();
        session.expires_at = astra_credentials::native::unix_now().unwrap() - 1;
        let (session, _) = store.publish(session).unwrap();
        let binding = crate::cli::native_auth::binding_for_test(store, session.clone());
        let _active = crate::cli::native_auth::install_active_for_test(binding.clone());
        let _identity = cli_utils::install_cli_profile_identity_for_test(
            &binding.profile_name(),
            Some(&session.astra_user_id),
        )
        .unwrap();
        let lock = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(
                root.path()
                    .join("native")
                    .join(format!("refresh-{}.lock", session.environment.key())),
            )
            .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            lock.set_permissions(std::fs::Permissions::from_mode(0o600))
                .unwrap();
        }
        FileExt::lock_exclusive(&lock).unwrap();

        let api = astra_thin_client::ThinClient::new(&session.environment.astra_url, None).unwrap();
        let owner = crate::cli::session::session_runtime::capture_admitted_auth_owner(
            &api,
            None,
            &session.access_token,
        )
        .await
        .unwrap();
        let observer = TestRunObserver {
            session_id: "queued-native".into(),
            ..Default::default()
        };
        let cancel = std::sync::Arc::new(tokio_util::sync::CancellationToken::new());
        let mut state = SessionState {
            tui_cancel_token: Some(cancel.clone()),
            ..Default::default()
        };
        state.set_session_id("queued-native");
        let context = TurnContext {
            api: &api,
            profile: None,
            admission: None,
            post_commit_tx: None,
            run_observer: Some((&observer, &owner)),
            explain_analyze_terminal_degraded: None,
        };
        let restore_queue =
            std::sync::Arc::new(std::sync::Mutex::new(std::collections::VecDeque::new()));
        let (ui_tx, mut ui_rx) = tokio::sync::mpsc::channel(16);
        let mut ui = TuiUiAdapter::new(
            ui_tx,
            restore_queue.clone(),
            "queued-submission",
            None,
            None,
        );
        let mut dispatch = TurnDispatch {
            ctx: &context,
            line: "follow-up",
            restore_line: None,
            effective_line: "follow-up",
            user_intent: "follow-up",
            input_runtime_required_texts: &[],
            input_runtime_volatile_texts: &[],
            token: &session.access_token,
            session_id: "queued-native",
            admitted_server_turn: None,
            semantic_query_override: None,
            turn_start: Instant::now(),
            ui: &mut ui,
            turn_usage_sink: None,
            auth_owner: Some(&owner),
        };
        let completed = std::sync::atomic::AtomicBool::new(false);
        let attempt = async {
            let result = settle_turn_attempt(
                &mut state,
                &mut dispatch,
                TurnAttempt::NotStarted(Box::new(busy_failure(false))),
                |_| {
                    Box::pin(async {
                        panic!("the message must not be sent while authentication is pending")
                    })
                },
            )
            .await;
            completed.store(true, Ordering::SeqCst);
            result
        };
        let stop = async {
            while observer.busy_notifications.load(Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
            observer.observe_quiet();
            loop {
                match ui_rx.recv().await {
                    Some(TuiAppEvent::SystemInfo(message))
                        if message.contains("Waiting for sign-in") =>
                    {
                        break;
                    }
                    Some(_) => {}
                    None => panic!("the queued turn stopped before reporting its pending sign-in"),
                }
            }
            assert!(
                !completed.load(Ordering::SeqCst),
                "a pending refresh must not restore the input"
            );
            cancel.cancel();
        };
        let (outcome, ()) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            tokio::join!(attempt, stop)
        })
        .await
        .expect("cancellation must stop the wait");
        assert_eq!(outcome.unwrap(), super::TurnSettlementOutcome::NotStarted);
        let restored = restore_queue.lock().unwrap();
        assert_eq!(restored.len(), 1);
        assert_eq!(restored[0].text, "follow-up");
        drop(lock);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn server_preflight_retry_uses_only_its_admitted_owner_and_preserves_request_inputs() {
        use crate::cli::cli_config::cli_utils::{self, CredentialsFile, Profile};
        use crate::cli::turn::turn_entry::acquire_interactive_turn_admission;
        use astra_turn_core::active_conversation::ActiveConversation;
        use wiremock::matchers::{body_json, header, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let (_sessions, _sessions_guard) = crate::tests::isolated_sessions_dir();
        let _credentials = crate::tests::isolate_credentials();
        for (bound_owner, server_rejection, stop, busy_after_auth) in [
            (false, true, false, false),
            (true, true, false, false),
            (true, false, false, false),
            (true, true, true, false),
            (true, true, false, true),
        ] {
            let retries = bound_owner && !stop;
            let mut credentials = CredentialsFile::default();
            credentials.current_profile = Some("ambient-other".into());
            credentials.profiles.insert(
                "default".into(),
                Profile {
                    account_id: Some("admitted-owner".into()),
                    access_token: Some("owner-old-access".into()),
                    refresh_token: Some("owner-refresh".into()),
                    ..Default::default()
                },
            );
            credentials.profiles.insert(
                "ambient-other".into(),
                Profile {
                    account_id: Some("foreign-owner".into()),
                    access_token: Some("foreign-access".into()),
                    refresh_token: Some("foreign-refresh".into()),
                    ..Default::default()
                },
            );
            cli_utils::save_credentials(&credentials).unwrap();
            let _identity =
                cli_utils::install_cli_profile_identity_for_test("default", Some("admitted-owner"))
                    .unwrap();
            let server = MockServer::start().await;
            Mock::given(method("POST")).and(path("/auth/refresh"))
                .and(body_json(serde_json::json!({"refresh_token":"owner-refresh"})))
                .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "user_id":"admitted-owner", "access_token":"owner-rotated-access", "refresh_token":"owner-rotated-refresh",
                }))).expect(u64::from(retries)).mount(&server).await;
            Mock::given(method("POST"))
                .and(path("/admission-token-probe"))
                .and(header("authorization", "Bearer owner-rotated-access"))
                .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
                .expect(u64::from(retries) * (1 + u64::from(busy_after_auth)))
                .mount(&server)
                .await;
            let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
            let sid = format!(
                "server-preflight-retry-{bound_owner}-{server_rejection}-{stop}-{busy_after_auth}"
            );
            let messages = vec![
                serde_json::json!({"role":"user", "content":"Server question"}),
                serde_json::json!({"role":"assistant", "content":"Server answer"}),
            ];
            let remote = ActiveConversation::empty("admitted-owner", &sid)
                .unwrap()
                .prepare_commit(3, None, messages.clone())
                .unwrap()
                .next;
            let bearer = if bound_owner {
                "owner-old-access"
            } else {
                "explicit-environment-bearer"
            };
            let auth_owner = if bound_owner {
                Some(
                    crate::cli::session::session_runtime::capture_admitted_auth_owner(
                        &api, None, bearer,
                    )
                    .await
                    .unwrap(),
                )
            } else {
                None
            };
            let mut state = SessionState::default();
            state.set_session_id(&sid);
            state.server_resume_attachment =
                Some((remote.cursor().clone(), state.session_attachment_epoch));
            let mut credential_lock = auth_owner.as_ref().map(|owner| {
                owner
                    .legacy_binding
                    .as_ref()
                    .unwrap()
                    .pair
                    .try_lock()
                    .unwrap()
            });
            // The first capture already proved the bearer. Admission must work
            // while a concurrent rotation owns the same credential lock.
            let admission =
                acquire_interactive_turn_admission(&mut state, &api, auth_owner.as_ref())
                    .unwrap()
                    .unwrap();
            let admitted = admission.server_turn.as_ref().unwrap();
            if !stop {
                drop(credential_lock.take());
            }
            let cancellation = std::sync::Arc::new(tokio_util::sync::CancellationToken::new());
            state.tui_cancel_token = Some(cancellation.clone());
            state.turn = 20;
            let run_control = super::super::local_run_control::LocalRunControl::shared();
            run_control.publish_admitted_auth(
                crate::cli::session::session_runtime::AdmittedAuth::new(bearer, None),
            );
            let mut attempt_auth = run_control.admitted_auth();
            let _ = attempt_auth.borrow_and_update();
            *state.active_turn_local_run_control.lock().unwrap() = Some(run_control.clone());
            let observer = TestRunObserver {
                session_id: sid.clone(),
                ..Default::default()
            };
            let observer_owner = cli_utils::cli_owner_auth_snapshot();
            let ctx = TurnContext {
                api: &api,
                profile: None,
                admission: None,
                post_commit_tx: None,
                run_observer: busy_after_auth
                    .then_some((&observer as &dyn SessionRunObserver, &observer_owner)),
                explain_analyze_terminal_degraded: None,
            };
            let mut ui = crate::tests::TestUi::default();
            let mut dispatch = TurnDispatch {
                ctx: &ctx,
                line: "continue",
                restore_line: None,
                effective_line: "continue",
                user_intent: "continue",
                input_runtime_required_texts: &[],
                input_runtime_volatile_texts: &[],
                token: bearer,
                session_id: &sid,
                admitted_server_turn: Some(admitted),
                semantic_query_override: None,
                turn_start: Instant::now(),
                ui: &mut ui,
                turn_usage_sink: None,
                auth_owner: None,
            };
            let attempt = TurnAttempt::NotStarted(Box::new(crate::TurnFailure {
                error: "typed authentication rejection".into(),
                partial: crate::PartialTurnData {
                    error_code: Some(astra_core::ErrorKind::Auth.as_str().into()),
                    failure_kind: Some(astra_core::ErrorKind::Auth),
                    admission_rejected: server_rejection,
                    error_metadata: Some(if server_rejection {
                        serde_json::json!({"http_status":401})
                    } else {
                        serde_json::json!({"source":"model_access", "http_status":401})
                    }),
                    ..Default::default()
                },
            }));
            let observed = std::sync::Arc::new(std::sync::Mutex::new(None));
            let captured = observed.clone();
            let attempts = std::sync::Arc::new(AtomicUsize::new(0));
            let captured_attempts = attempts.clone();
            let settlement = settle_turn_attempt(
                &mut state,
                &mut dispatch,
                attempt,
                move |request| {
                    let captured = captured.clone();
                    let run_control = run_control.clone();
                    let captured_attempts = captured_attempts.clone();
                    Box::pin(async move {
                        assert!(
                            run_control.admitted_auth().borrow().is_none(),
                            "the failed attempt must be invalidated before retry"
                        );
                        let inputs = crate::cli::turn::turn_stream_runner::probe_admitted_retry_request_for_test(request).await;
                        *captured.lock().unwrap() = Some(inputs);
                        let number = captured_attempts.fetch_add(1, Ordering::SeqCst);
                        let failure = if busy_after_auth && number == 0 {
                            busy_failure(false)
                        } else {
                            crate::TurnFailure {
                                error: "deterministic stop after inspecting retry inputs".into(),
                                partial: Default::default(),
                            }
                        };
                        TurnAttempt::NotStarted(Box::new(failure))
                    })
                },
            );
            let outcome = if stop {
                tokio::pin!(settlement);
                tokio::select! {
                    biased;
                    _ = &mut settlement => panic!("refresh cannot finish while the credential lock is held"),
                    _ = tokio::task::yield_now() => {}
                }
                cancellation.cancel();
                tokio::time::timeout(std::time::Duration::from_secs(2), settlement)
                    .await
                    .expect("Stop releases the turn while the credential lock is still held")
            } else if busy_after_auth {
                let wake = async {
                    while attempts.load(Ordering::SeqCst) == 0 {
                        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                    observer.observe_quiet();
                };
                tokio::join!(settlement, wake).0
            } else {
                settlement.await
            }
            .unwrap();
            drop(admission);
            assert!(
                astra_services::session_journal::SessionExecutionLease::try_acquire(&sid).is_ok()
            );
            assert_eq!(ui.restored_inputs, ["continue"]);
            assert_eq!(outcome, super::TurnSettlementOutcome::NotStarted);
            assert!(attempt_auth.has_changed().unwrap());
            assert!(attempt_auth.borrow().is_none());
            assert_eq!(
                *observed.lock().unwrap(),
                retries.then(|| (
                    "owner-rotated-access".to_string(),
                    21,
                    remote.cursor().clone()
                ))
            );
            assert_eq!(
                state.turn, 20,
                "preflight retry must not allocate a local terminal"
            );
            let requests = server.received_requests().await.unwrap();
            assert_eq!(
                requests.len(),
                if retries {
                    2 + usize::from(busy_after_auth)
                } else {
                    0
                },
                "only a current owner may start an uncancelled refresh and retry"
            );
            assert_eq!(
                cli_utils::load_credentials().profiles["ambient-other"]
                    .access_token
                    .as_deref(),
                Some("foreign-access")
            );
        }
    }

    #[tokio::test]
    async fn unstarted_initial_and_retry_preserve_input_and_recovery_state() {
        let api = astra_thin_client::ThinClient::new("http://127.0.0.1:1", None).unwrap();
        let ctx = TurnContext {
            api: &api,
            profile: None,
            post_commit_tx: None,
            run_observer: None,
            admission: None,
            explain_analyze_terminal_degraded: None,
        };
        for (retry, local, cancelled, restore) in [
            (false, false, false, None),
            (true, false, false, None),
            (false, true, false, None),
            (true, true, false, None),
            (false, true, true, None),
            (true, true, true, None),
            (false, true, false, Some("/plan inspect")),
            (true, true, true, Some("/plan inspect")),
        ] {
            let mut state = SessionState {
                session_id: Some("same-session".into()),
                turn: 7,
                resume_guidance: Some("unfinished evidence".into()),
                diagnostics_context: Some("diagnostic".into()),
                pending_bg_notifications: vec!["child complete".into()],
                resume_restricted_tools: vec!["bash".into()],
                ..SessionState::default()
            };
            let mut ui = crate::tests::TestUi::default();
            let usage = std::sync::Arc::new(std::sync::Mutex::new(None));
            let mut dispatch = TurnDispatch {
                ctx: &ctx,
                line: "/model literal task",
                restore_line: restore,
                effective_line: "/model literal task",
                user_intent: "/model literal task",
                input_runtime_required_texts: &[],
                input_runtime_volatile_texts: &[],
                token: "token",
                session_id: "same-session",
                admitted_server_turn: None,
                semantic_query_override: None,
                turn_start: Instant::now(),
                ui: &mut ui,
                turn_usage_sink: Some(&usage),
                auth_owner: None,
            };
            let failure = if local {
                crate::TurnFailure {
                    error: "administrator must repair the coordination host".into(),
                    partial: crate::PartialTurnData {
                        server_admission_not_dispatched: true,
                        error_code: Some("workspace_host_unsupported".into()),
                        failure_kind: Some(astra_core::ErrorKind::ToolUnavailable),
                        ..Default::default()
                    },
                }
            } else {
                crate::TurnFailure {
                    error: "model selection rejected".into(),
                    partial: Default::default(),
                }
            };
            let attempt = if cancelled {
                TurnAttempt::Interrupted(Box::new(Err(failure)))
            } else {
                TurnAttempt::NotStarted(Box::new(failure))
            };
            let outcome = if retry {
                super::settle_attempt_without_retry(&mut state, &mut dispatch, attempt).await
            } else {
                settle_turn_attempt(&mut state, &mut dispatch, attempt, |_| {
                    Box::pin(async { panic!("preflight rejection cannot execute a turn") })
                })
                .await
                .unwrap()
            };
            assert_eq!(outcome, super::TurnSettlementOutcome::NotStarted);
            assert_eq!(state.turn, 7);
            assert!(state.history.is_empty());
            assert_eq!(state.session_id.as_deref(), Some("same-session"));
            assert_eq!(
                state.resume_guidance.as_deref(),
                Some("unfinished evidence")
            );
            assert_eq!(state.diagnostics_context.as_deref(), Some("diagnostic"));
            assert_eq!(state.pending_bg_notifications[0].content, "child complete");
            assert_eq!(state.resume_restricted_tools, ["bash"]);
            assert_eq!(
                ui.restored_inputs,
                [restore.unwrap_or("/model literal task")]
            );
            assert_eq!(
                ui.errors,
                [if local {
                    "[workspace_host_unsupported] administrator must repair the coordination host"
                } else {
                    "model selection rejected"
                }]
            );
            assert!(usage.lock().unwrap().is_none());
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn executed_failure_preserves_partial_delivery_without_auth_or_session_replay() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        for error in [
            "session not found: sess-stale",
            "API Error (401): Could not validate credentials",
        ] {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/sessions"))
                .respond_with(ResponseTemplate::new(500))
                .expect(0)
                .mount(&server)
                .await;
            let (_sessions, _sessions_guard) = crate::tests::isolated_sessions_dir();
            let _credentials_guard = crate::tests::isolate_credentials();
            use crate::cli::cli_config::cli_utils::{CredentialsFile, Profile, save_credentials};
            let mut credentials = CredentialsFile::default();
            credentials.profiles.insert(
                "default".into(),
                Profile {
                    account_id: Some("user-id-1".into()),
                    access_token: Some("token".into()),
                    refresh_token: Some("refresh-token".into()),
                    ..Default::default()
                },
            );
            save_credentials(&credentials).unwrap();
            Mock::given(method("POST"))
                .and(path("/auth/refresh"))
                .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "user_id": "user-id-1",
                    "access_token": "new-token", "refresh_token": "new-refresh-token"
                })))
                .expect(0)
                .mount(&server)
                .await;
            let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
            let ctx = TurnContext {
                api: &api,
                profile: None,
                post_commit_tx: None,
                run_observer: None,
                admission: None,
                explain_analyze_terminal_degraded: None,
            };
            let mut ui = crate::tests::TestUi::default();
            let mut state = SessionState {
                session_id: Some("sess-stale".into()),
                last_turn_interrupted: true,
                ..SessionState::default()
            };
            let usage = std::sync::Arc::new(std::sync::Mutex::new(None));
            let mut dispatch = TurnDispatch {
                ctx: &ctx,
                line: "continue",
                restore_line: None,
                effective_line: "continue",
                user_intent: "continue",
                input_runtime_required_texts: &[],
                input_runtime_volatile_texts: &[],
                token: "token",
                session_id: "sess-stale",
                admitted_server_turn: None,
                semantic_query_override: None,
                turn_start: Instant::now(),
                ui: &mut ui,
                turn_usage_sink: Some(&usage),
                auth_owner: None,
            };
            let attempt = TurnAttempt::Completed(Box::new(Err(crate::TurnFailure {
                error: error.into(),
                partial: crate::PartialTurnData {
                    error_code: Some(astra_core::ErrorKind::Auth.as_str().into()),
                    error_metadata: Some(
                        serde_json::json!({"source": "model_access", "http_status": 401}),
                    ),
                    partial_text: "Already observed output".into(),
                    prompt_tokens: 17,
                    completion_tokens: 3,
                    ..Default::default()
                },
            })));

            let retry_calls = std::sync::atomic::AtomicUsize::new(0);
            let outcome = settle_turn_attempt(&mut state, &mut dispatch, attempt, |_| {
                retry_calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Box::pin(async { panic!("executed failure must not authorize a replay") })
            })
            .await
            .unwrap();

            assert_eq!(outcome, super::TurnSettlementOutcome::Failed);
            assert_eq!(retry_calls.load(std::sync::atomic::Ordering::SeqCst), 0);
            assert_eq!(state.session_id.as_deref(), Some("sess-stale"));
            assert_eq!(
                state.last_response.as_deref(),
                Some("Already observed output")
            );
            {
                let usage = usage.lock().unwrap();
                let usage = usage.as_ref().expect("partial usage retained");
                assert_eq!(usage.prompt_tokens, 17);
                assert_eq!(usage.completion_tokens, 3);
            }
            server.verify().await;
        }
    }
}
