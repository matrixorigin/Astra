use super::{AppServerFailure, AppState, requested_thread_id};
use crate::cli::session::session_runtime::AdmittedAuth;
use crate::cli::turn::local_run_control::LocalRunControl;
use astra_thin_client::{RunUserIntentRequest, ThinClient, ThinClientError};
use astra_turn_core::turn_event_sink::IncrementalTurnState;
use astra_turn_types::{UserIntentDelivery, UserIntentStatus};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tokio::{sync::Mutex, time::Instant};

const DEADLINE: Duration = Duration::from_secs(12);

#[derive(Clone)]
pub(super) struct RunGuidance {
    pub(super) progress: Arc<IncrementalTurnState>,
    pub(super) auth: AdmittedAuth,
}

#[derive(Clone)]
pub(super) struct RunGuidanceBinding {
    pub(super) run_id: String,
    pub(super) auth: AdmittedAuth,
    pub(super) request: RunUserIntentRequest,
}

fn not_sent(message: impl Into<String>) -> AppServerFailure {
    AppServerFailure {
        code: "guidance_not_sent",
        ..AppServerFailure::turn_failed(message)
    }
}

fn unconfirmed(run_id: &str, intent_id: &str) -> AppServerFailure {
    AppServerFailure {
        code: "guidance_unconfirmed",
        commit_unknown: true,
        ..AppServerFailure::turn_failed("The Server did not confirm guidance delivery.")
    }
    .with_guidance_receipt(run_id, intent_id)
}

async fn current_run(
    state: &Mutex<AppState>,
    thread_id: &str,
    turn_id: &str,
    deadline: Instant,
) -> Result<(AdmittedAuth, String), AppServerFailure> {
    loop {
        {
            let state = state.lock().await;
            let active = state
                .active_turn
                .as_ref()
                .filter(|turn| turn.thread_id == thread_id && turn.turn_id == turn_id)
                .filter(|turn| !turn.cancel.is_cancelled())
                .ok_or_else(|| not_sent("The requested turn is no longer active."))?;
            if let Some(guidance) = &active.guidance {
                if guidance.progress.observed_settled_root_terminal() {
                    return Err(not_sent("The requested run has already finished."));
                }
                if let Some(run_id) = guidance
                    .progress
                    .run_id
                    .lock()
                    .ok()
                    .and_then(|id| id.clone())
                {
                    return Ok((guidance.auth.clone(), run_id));
                }
            }
        }
        if Instant::now() >= deadline {
            return Err(not_sent(
                "The Server has not admitted the requested run yet.",
            ));
        }
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
}

pub(super) async fn submit(
    api: &ThinClient,
    state: &Mutex<AppState>,
    params: &Value,
) -> Result<Value, AppServerFailure> {
    let thread_id = requested_thread_id(params)
        .map_err(not_sent)?
        .ok_or_else(|| not_sent("turn/guide requires threadId."))?;
    let turn_id = params["turnId"]
        .as_str()
        .filter(|value| !value.is_empty())
        .ok_or_else(|| not_sent("turn/guide requires turnId."))?;
    let intent_id = params["intentId"]
        .as_str()
        .filter(|id| uuid::Uuid::parse_str(id).is_ok())
        .ok_or_else(|| not_sent("turn/guide requires a UUID intentId."))?;
    let text = params["text"]
        .as_str()
        .ok_or_else(|| not_sent("turn/guide requires text."))?;
    let requested_run_id = match params.get("runId") {
        None | Some(Value::Null) => None,
        Some(Value::String(run_id)) if !run_id.is_empty() => Some(run_id.as_str()),
        _ => return Err(not_sent("turn/guide runId must be a non-empty string.")),
    };
    let input = LocalRunControl::guidance_input(text, None, &[]).map_err(not_sent)?;
    let key = (thread_id.clone(), turn_id.to_owned(), intent_id.to_owned());
    let existing = state.lock().await.guidance_bindings.get(&key).cloned();
    let deadline = Instant::now() + DEADLINE;
    let (auth, run_id, request) = if let Some(binding) = existing {
        if requested_run_id.is_some_and(|run_id| run_id != binding.run_id) {
            return Err(
                not_sent("The guidance runId does not match its original Run.")
                    .with_guidance_receipt(&binding.run_id, intent_id),
            );
        }
        if binding.request.input != input {
            return Err(
                not_sent("The intentId is already bound to different guidance content.")
                    .with_guidance_receipt(&binding.run_id, intent_id),
            );
        }
        (binding.auth, binding.run_id, binding.request)
    } else {
        let (auth, run_id) = current_run(state, &thread_id, turn_id, deadline).await?;
        if requested_run_id.is_some_and(|requested| requested != run_id) {
            return Err(
                not_sent("The guidance runId does not match the active Run.")
                    .with_guidance_receipt(&run_id, intent_id),
            );
        }
        let request = RunUserIntentRequest {
            intent_id: intent_id.to_owned(),
            delivery: UserIntentDelivery::GuideCurrentRun,
            input,
        };
        (auth, run_id, request)
    };

    let api = api.clone().without_bearer_provider();
    let token = tokio::time::timeout_at(deadline, auth.access_token(&api, None))
        .await
        .ok()
        .flatten()
        .ok_or_else(|| {
            not_sent("Authentication was unavailable for the active turn.")
                .with_guidance_receipt(&run_id, intent_id)
        })?;
    if Instant::now() >= deadline {
        return Err(
            not_sent("Authentication was unavailable before the deadline.")
                .with_guidance_receipt(&run_id, intent_id),
        );
    }
    if !state.lock().await.guidance_bindings.contains_key(&key) {
        // A first submission still requires a live active turn after token
        // refresh. Retained bindings skip this fence so an admitted intent can
        // be reconciled after settlement through the Server's exact retry.
        current_run(state, &thread_id, turn_id, deadline).await?;
        state.lock().await.guidance_bindings.insert(
            key,
            RunGuidanceBinding {
                run_id: run_id.clone(),
                auth: auth.clone(),
                request: request.clone(),
            },
        );
    }
    let result = tokio::time::timeout_at(
        deadline,
        api.submit_run_user_intent(Some(&token), &run_id, &request),
    )
    .await;
    match result {
        Ok(Ok(ack))
            if ack.run_id == run_id
                && ack.intent_id == intent_id
                && ack.status == UserIntentStatus::AcceptedRemote
                && ack.event_index >= 0 =>
        {
            Ok(json!({
                "runId": ack.run_id,
                "intentId": ack.intent_id,
                "status": ack.status,
                "duplicate": ack.duplicate,
                "eventIndex": ack.event_index,
            }))
        }
        Ok(Err(ThinClientError::Api { status, .. }))
            if status.is_client_error() && status.as_u16() != 408 =>
        {
            Err(
                not_sent(format!("The Server rejected guidance (HTTP {status})."))
                    .with_guidance_receipt(&run_id, intent_id),
            )
        }
        _ => Err(unconfirmed(&run_id, intent_id)),
    }
}
