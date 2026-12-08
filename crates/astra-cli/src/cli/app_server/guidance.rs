use super::{AppServerFailure, AppState, JsonWriter, requested_thread_id};
use crate::cli::chat_stream::StreamEvent;
use crate::cli::session::session_runtime::AdmittedAuth;
use crate::cli::turn::local_run_control::LocalRunControl;
use astra_thin_client::{RunUserIntentRequest, ThinClient, ThinClientError};
use astra_turn_types::{UserIntentDelivery, UserIntentStatus};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::{sync::Mutex, time::Instant};

const DEADLINE: Duration = Duration::from_secs(12);
pub(super) const QUEUE_CAPACITY: usize = 32;
const MAX_BINDINGS: usize = 64;
const MAX_ID_BYTES: usize = 512;

#[derive(Clone)]
pub(super) struct RunGuidance {
    pub(super) run_id: Option<String>,
    pub(super) auth: AdmittedAuth,
}

pub(super) async fn bind_run(
    state: &Mutex<AppState>,
    thread_id: &str,
    turn_id: &str,
    run_id: &str,
) {
    if let Some(guidance) = state
        .lock()
        .await
        .active_turn
        .as_mut()
        .filter(|turn| turn.thread_id == thread_id && turn.turn_id == turn_id)
        .and_then(|turn| turn.guidance.as_mut())
    {
        guidance.run_id.get_or_insert_with(|| run_id.to_owned());
    }
}

pub(super) struct RunGuidanceBinding {
    run_id: String,
    auth: AdmittedAuth,
    input_hash: [u8; 32],
    content_hash: [u8; 32],
    // A receipt or disposition is authoritative acceptance. Keep it while
    // the turn is live so an exact retry cannot forget an observed fact.
    accepted: Mutex<Option<AcceptedGuidance>>,
}

struct AcceptedGuidance {
    event_index: usize,
    written: bool,
}

type GuidanceKey = (String, String, String);

pub(super) fn not_sent(message: impl Into<String>) -> AppServerFailure {
    AppServerFailure {
        code: "guidance_not_sent",
        guidance_attempt_not_admitted: true,
        ..AppServerFailure::turn_failed(message)
    }
}

/// Parse before queueing so unused fields and invalid/oversized input cannot
/// accumulate while an earlier request waits on the Server.
pub(super) struct GuidanceRequest {
    thread_id: String,
    turn_id: String,
    intent_id: String,
    run_id: Option<String>,
    input: Value,
    input_hash: [u8; 32],
    content_hash: [u8; 32],
    deadline: Instant,
}

impl GuidanceRequest {
    pub(super) fn parse(params: &Value) -> Result<Self, AppServerFailure> {
        let thread_id = requested_thread_id(params)
            .map_err(not_sent)?
            .filter(|id| id.len() <= MAX_ID_BYTES)
            .ok_or_else(|| not_sent("turn/guide requires a valid threadId."))?;
        let turn_id = params["turnId"]
            .as_str()
            .filter(|id| !id.is_empty() && id.len() <= MAX_ID_BYTES)
            .ok_or_else(|| not_sent("turn/guide requires a valid turnId."))?;
        let intent_id = params["intentId"]
            .as_str()
            .filter(|id| uuid::Uuid::parse_str(id).is_ok())
            .ok_or_else(|| not_sent("turn/guide requires a UUID intentId."))?;
        let text = params["text"]
            .as_str()
            .ok_or_else(|| not_sent("turn/guide requires text."))?;
        let run_id = match params.get("runId") {
            None | Some(Value::Null) => None,
            Some(Value::String(id)) if !id.is_empty() && id.len() <= MAX_ID_BYTES => {
                Some(id.clone())
            }
            _ => {
                return Err(not_sent(
                    "turn/guide runId must be a valid non-empty string.",
                ));
            }
        };
        let input = LocalRunControl::guidance_input(text, None, &[]).map_err(not_sent)?;
        Ok(Self {
            thread_id,
            turn_id: turn_id.to_owned(),
            intent_id: intent_id.to_owned(),
            run_id,
            input,
            input_hash: Sha256::digest(text.as_bytes()).into(),
            content_hash: Sha256::digest(text.trim().as_bytes()).into(),
            deadline: Instant::now() + DEADLINE,
        })
    }

    pub(super) async fn queue_full(&self, state: &Mutex<AppState>) -> AppServerFailure {
        let state = state.lock().await;
        let run_id = state
            .guidance_bindings
            .get(&(
                self.thread_id.clone(),
                self.turn_id.clone(),
                self.intent_id.clone(),
            ))
            .map(|binding| binding.run_id.clone())
            .or_else(|| self.run_id.clone())
            .or_else(|| {
                state
                    .active_turn
                    .as_ref()
                    .filter(|turn| turn.thread_id == self.thread_id && turn.turn_id == self.turn_id)
                    .and_then(|turn| turn.guidance.as_ref())
                    .and_then(|guidance| guidance.run_id.clone())
            });
        let failure = not_sent("Too many queued guidance requests. This request was not queued.");
        unconfirmed_prior(failure, run_id.as_deref(), &self.intent_id)
    }
}

pub(super) struct Submission {
    key: GuidanceKey,
    binding: Option<Arc<RunGuidanceBinding>>,
    outcome: Result<Value, AppServerFailure>,
}

async fn remove_binding(
    state: &Mutex<AppState>,
    key: &GuidanceKey,
    binding: &Arc<RunGuidanceBinding>,
) {
    let mut state = state.lock().await;
    if state
        .guidance_bindings
        .get(key)
        .is_some_and(|current| Arc::ptr_eq(current, binding))
    {
        state.guidance_bindings.remove(key);
    }
}

impl Submission {
    pub(super) async fn write(self, writer: &JsonWriter, id: Value) -> Result<(), String> {
        let Some(binding) = self.binding else {
            return match self.outcome {
                Ok(value) => super::write_response(writer, id, value).await,
                Err(failure) => super::write_response_failure(writer, id, &failure).await,
            };
        };
        let mut accepted_index = binding.accepted.lock().await;
        if let Ok(value) = &self.outcome
            && let Some(index) = value["eventIndex"]
                .as_u64()
                .and_then(|n| usize::try_from(n).ok())
        {
            accepted_index.get_or_insert(AcceptedGuidance {
                event_index: index,
                written: false,
            });
        }
        let outcome = match self.outcome {
            Err(failure) if failure.code == "guidance_unconfirmed" => {
                if let Some(accepted) = accepted_index.as_ref() {
                    Ok(json!({
                        "runId": binding.run_id,
                        "intentId": self.key.2,
                        "status": UserIntentStatus::AcceptedRemote,
                        "duplicate": null,
                        "eventIndex": accepted.event_index,
                    }))
                } else {
                    Err(failure)
                }
            }
            outcome => outcome,
        };
        let is_accepted = outcome.is_ok();
        let result = match outcome {
            Ok(value) => super::write_response(writer, id, value).await,
            Err(failure) => super::write_response_failure(writer, id, &failure).await,
        };
        if is_accepted
            && result.is_ok()
            && let Some(accepted) = accepted_index.as_mut()
        {
            accepted.written = true;
        }
        result
    }
}

/// Forward an authoritative disposition. The same lock orders it with an
/// in-flight RPC reply, even when stdout is slow.
pub(super) async fn forward_disposition(
    state: &Mutex<AppState>,
    writer: &JsonWriter,
    thread_id: &str,
    turn_id: &str,
    run_id: Option<&str>,
    event: StreamEvent,
) -> Result<(), String> {
    let (intent_id, delivery, event_index, content) = match &event {
        StreamEvent::UserIntentApplied {
            intent_id,
            delivery,
            event_index,
            content,
            ..
        }
        | StreamEvent::UserIntentReturned {
            intent_id,
            delivery,
            event_index,
            content,
            ..
        } => (intent_id, delivery, *event_index, content),
        _ => return super::write_stream_notification(writer, event).await,
    };
    let key = (thread_id.to_owned(), turn_id.to_owned(), intent_id.clone());
    let binding = state.lock().await.guidance_bindings.get(&key).cloned();
    let Some(binding) = binding.filter(|binding| {
        *delivery == UserIntentDelivery::GuideCurrentRun && run_id == Some(binding.run_id.as_str())
    }) else {
        return super::write_stream_notification(writer, event).await;
    };
    let mut accepted = binding.accepted.lock().await;
    if <[u8; 32]>::from(Sha256::digest(content.as_bytes())) != binding.content_hash
        || accepted
            .as_ref()
            .is_some_and(|previous| previous.event_index != event_index)
    {
        return super::write_notification(writer, "turn/status", json!({
            "threadId": thread_id, "turnId": turn_id, "status": "unconfirmed",
            "message": "The Server sent a guidance outcome that conflicts with the pending input.",
        })).await;
    }
    let known = accepted.get_or_insert(AcceptedGuidance {
        event_index,
        written: false,
    });
    let result = super::write_stream_notification(writer, event).await;
    if result.is_ok() {
        known.written = true;
    }
    result
}

/// Confirmed facts need only live until the turn settles. Unconfirmed facts
/// remain available for exact retry, subject to the process-wide bound.
pub(super) fn release_confirmed(state: &mut AppState, thread_id: &str, turn_id: &str) {
    state
        .guidance_bindings
        .retain(|(thread, turn, _), binding| {
            thread != thread_id
                || turn != turn_id
                || !binding
                    .accepted
                    .try_lock()
                    .is_ok_and(|value| value.as_ref().is_some_and(|known| known.written))
        });
}

fn unconfirmed(run_id: &str, intent_id: &str) -> AppServerFailure {
    AppServerFailure {
        code: "guidance_unconfirmed",
        commit_unknown: true,
        ..AppServerFailure::turn_failed("The Server did not confirm guidance delivery.")
    }
    .with_guidance_receipt(run_id, intent_id)
}

fn still_unconfirmed(run_id: &str, intent_id: &str, message: &str) -> AppServerFailure {
    AppServerFailure {
        message: message.into(),
        ..unconfirmed(run_id, intent_id)
    }
}

fn unconfirmed_prior(
    mut failure: AppServerFailure,
    run_id: Option<&str>,
    intent_id: &str,
) -> AppServerFailure {
    failure.code = "guidance_unconfirmed";
    failure.commit_unknown = true;
    failure.retryable = false;
    failure.message.push_str(
        " An earlier attempt, if any, may have been accepted; its outcome is unconfirmed.",
    );
    failure.guidance_run_id = run_id.map(Into::into);
    failure.guidance_intent_id = Some(intent_id.into());
    failure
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
                if let Some(run_id) = &guidance.run_id {
                    return Ok((guidance.auth.clone(), run_id.clone()));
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
    params: GuidanceRequest,
) -> Submission {
    let key = (
        params.thread_id.clone(),
        params.turn_id.clone(),
        params.intent_id.clone(),
    );
    let input_hash = params.input_hash;
    let requested_run_id = params.run_id.clone();
    let sent = AtomicBool::new(false);
    let (turn_changed, another_turn_active) = {
        let state = state.lock().await;
        (
            state.turn_changed.clone(),
            state.active_turn.as_ref().is_some_and(|turn| {
                turn.thread_id != params.thread_id || turn.turn_id != params.turn_id
            }),
        )
    };
    if another_turn_active {
        return submit_inner(api, state, params, false, &turn_changed, &sent).await;
    }
    tokio::select! {
        biased;
        result = submit_inner(api, state, params, true, &turn_changed, &sent) => result,
        _ = turn_changed.cancelled() => {
            // The flag describes this attempt only; an earlier attempt may
            // still have reached the Server. Preserve the original identity.
            let binding = state.lock().await.guidance_bindings.get(&key).cloned()
                .filter(|binding| binding.input_hash == input_hash
                    && requested_run_id.as_deref().is_none_or(|run_id| run_id == binding.run_id)
                    && !matches!(&binding.auth, AdmittedAuth::Owner(owner) if !owner.is_current()));
            let run_id = binding.as_ref().map(|binding| binding.run_id.as_str())
                .or(requested_run_id.as_deref());
            let failure = if sent.load(Ordering::Relaxed) {
                AppServerFailure::turn_failed("The active turn changed while guidance was being submitted.")
            } else {
                not_sent("The active turn changed before this guidance attempt was sent.")
            };
            let failure = unconfirmed_prior(failure, run_id, &key.2);
            Submission { key, binding, outcome: Err(failure) }
        }
    }
}

async fn submit_inner(
    api: &ThinClient,
    state: &Mutex<AppState>,
    params: GuidanceRequest,
    allow_remote: bool,
    turn_changed: &tokio_util::sync::CancellationToken,
    sent: &AtomicBool,
) -> Submission {
    let key = (
        params.thread_id.clone(),
        params.turn_id.clone(),
        params.intent_id.clone(),
    );
    let mut reply_binding = None;
    let outcome = async {
        let GuidanceRequest {
            thread_id,
            turn_id,
            intent_id,
            run_id: requested_run_id,
            input,
            input_hash,
            content_hash,
            deadline,
        } = params;
        let existing = state.lock().await.guidance_bindings.get(&key).cloned();
        let was_unconfirmed = existing.is_some();
        if Instant::now() >= deadline {
            let run_id = existing
                .as_ref()
                .map(|binding| binding.run_id.as_str())
                .or(requested_run_id.as_deref());
            let failure = not_sent("Guidance expired in the queue before it could be sent.");
            return Err(unconfirmed_prior(failure, run_id, &intent_id));
        }
        let (auth, run_id) = if let Some(binding) = existing {
            let different_run = requested_run_id
                .as_deref()
                .is_some_and(|run_id| run_id != binding.run_id);
            if different_run || binding.input_hash != input_hash {
                let message = "This intent is bound to different guidance. Retry with its original runId and text.";
                let failure = if binding.accepted.lock().await.is_some() {
                    AppServerFailure {
                        code: "guidance_identity_conflict",
                        ..not_sent(message)
                    }.with_guidance_receipt(&binding.run_id, &intent_id)
                } else {
                    let mut failure = still_unconfirmed(&binding.run_id, &intent_id, message);
                    failure.guidance_attempt_not_admitted = true;
                    failure
                };
                return Err(failure);
            }
            reply_binding = Some(binding.clone());
            if matches!(&binding.auth, AdmittedAuth::Owner(owner) if !owner.is_current()) {
                return Err(unconfirmed_prior(
                    not_sent("Authentication was unavailable for the original turn."),
                    Some(&binding.run_id),
                    &intent_id,
                ));
            }
            if let Some(accepted) = binding.accepted.lock().await.as_ref() {
                return Ok(json!({
                    "runId": binding.run_id,
                    "intentId": intent_id,
                    "status": UserIntentStatus::AcceptedRemote,
                    "duplicate": null,
                    "eventIndex": accepted.event_index,
                }));
            }
            (binding.auth.clone(), binding.run_id.clone())
        } else {
            let (auth, run_id) = current_run(state, &thread_id, &turn_id, deadline)
                .await
                .map_err(|failure| {
                    unconfirmed_prior(failure, requested_run_id.as_deref(), &intent_id)
                })?;
            if let Some(requested) = requested_run_id
                .as_deref()
                .filter(|requested| *requested != run_id)
            {
                return Err(unconfirmed_prior(
                    not_sent("The guidance runId does not match the active Run."),
                    Some(requested),
                    &intent_id,
                ));
            }
            (auth, run_id)
        };
        if !allow_remote {
            return Err(unconfirmed_prior(
                not_sent("Another turn is active. Retry the earlier guidance after it settles."),
                Some(&run_id),
                &intent_id,
            ));
        }
        let request = RunUserIntentRequest {
            intent_id: intent_id.clone(),
            delivery: UserIntentDelivery::GuideCurrentRun,
            input,
        };

        let api = api.clone().without_bearer_provider();
        let token = tokio::time::timeout_at(deadline, auth.access_token(&api, None))
            .await
            .ok()
            .flatten()
            .ok_or_else(|| {
                unconfirmed_prior(
                    not_sent("Authentication was unavailable for the active turn."),
                    Some(&run_id),
                    &intent_id,
                )
            })?;
        if Instant::now() >= deadline {
            return Err(unconfirmed_prior(
                not_sent("Authentication was unavailable before the deadline."),
                Some(&run_id),
                &intent_id,
            ));
        }
        let ready_to_send = || {
            let message = if turn_changed.is_cancelled() {
                Some("The active turn changed before this guidance was sent.")
            } else if Instant::now() >= deadline {
                Some("Guidance expired before it could be sent.")
            } else {
                None
            };
            match message {
                Some(message) => Err(unconfirmed_prior(not_sent(message), Some(&run_id), &intent_id)),
                None => Ok(()),
            }
        };
        if !was_unconfirmed {
            // A first submission still requires a live active turn after token
            // refresh. Retained bindings skip this fence so an admitted intent can
            // be reconciled after settlement through the Server's exact retry.
            let (_, active_run_id) = current_run(state, &thread_id, &turn_id, deadline)
                .await
                .map_err(|failure| unconfirmed_prior(failure, Some(&run_id), &intent_id))?;
            if active_run_id != run_id {
                return Err(unconfirmed_prior(
                    not_sent("The active Run changed before guidance was sent."),
                    Some(&run_id),
                    &intent_id,
                ));
            }
            let prior = {
                let guard = state.lock().await;
                guard.guidance_bindings.iter()
                    .filter(|((thread, turn, _), _)| thread == &thread_id && turn == &turn_id)
                    .map(|((_, _, intent), binding)| (intent.clone(), binding.clone()))
                    .collect::<Vec<_>>()
            };
            for (blocker, binding) in prior {
                let accepted = tokio::time::timeout_at(deadline, binding.accepted.lock())
                    .await
                    .map_err(|_| unconfirmed_prior(
                        not_sent("Guidance expired while waiting for an earlier receipt."),
                        Some(&run_id),
                        &intent_id,
                    ))?;
                if accepted.is_none() {
                    let message = "Earlier guidance for this turn is unconfirmed. Retry that exact intent before sending new guidance.";
                    let mut failure = unconfirmed_prior(not_sent(message), Some(&run_id), &intent_id);
                    failure.guidance_blocking_intent_id = Some(blocker.into_boxed_str());
                    return Err(failure);
                }
            }
            let mut guard = state.lock().await;
            ready_to_send()?;
            if !guard.active_turn.as_ref().is_some_and(|turn| {
                turn.thread_id == thread_id && turn.turn_id == turn_id && !turn.cancel.is_cancelled()
            }) {
                return Err(unconfirmed_prior(
                    not_sent("The requested turn is no longer active."),
                    Some(&run_id),
                    &intent_id,
                ));
            }
            if guard.guidance_bindings.len() >= MAX_BINDINGS {
                // Preserve uncertain facts for the active turn. Eviction of an
                // older fact never asserts its outcome; later retries remain
                // unconfirmed if the original binding is no longer available.
                let evict = guard.guidance_bindings.iter().find_map(|(key, binding)| {
                    binding.accepted.try_lock().ok()?.is_some().then(|| key.clone())
                }).or_else(|| guard.guidance_bindings.iter().find_map(|(key, binding)| {
                    let _accepted = binding.accepted.try_lock().ok()?;
                    (key.0 != thread_id || key.1 != turn_id).then(|| key.clone())
                }));
                if let Some(key) = evict {
                    guard.guidance_bindings.remove(&key);
                } else {
                    let message = "Too many unconfirmed guidance requests. Retry an earlier intent before sending more.";
                    return Err(unconfirmed_prior(not_sent(message), Some(&run_id), &intent_id));
                }
            }
            let binding = Arc::new(RunGuidanceBinding {
                run_id: run_id.clone(),
                auth: auth.clone(),
                input_hash,
                content_hash,
                accepted: Mutex::new(None),
            });
            guard.guidance_bindings.insert(key.clone(), binding.clone());
            reply_binding = Some(binding);
            sent.store(true, Ordering::Relaxed);
        } else {
            ready_to_send()?;
            sent.store(true, Ordering::Relaxed);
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
            Ok(Err(ThinClientError::Api { status, ref body }))
                if status.is_client_error() && status.as_u16() != 408 =>
            {
                let error_code = if status == reqwest::StatusCode::CONFLICT {
                    serde_json::from_str::<Value>(body)
                        .ok()
                        .and_then(|value| value["error_code"].as_str().map(str::to_owned))
                } else {
                    None
                };
                if error_code.as_deref() == Some("run_intent_run_terminal") {
                    // An exact duplicate is checked before terminal status.
                    state.lock().await.guidance_bindings.remove(&key);
                    return Err(AppServerFailure {
                        code: "guidance_intent_not_admitted",
                        ..not_sent("The run finished before this guidance was accepted. Submit it as a new turn.")
                    }.with_guidance_receipt(&run_id, &intent_id));
                }
                if error_code.as_deref() == Some("run_intent_identity_conflict") {
                    // The submitted input matched this binding, but the
                    // Server says that identity belongs to different facts.
                    if let Some(binding) = reply_binding.take() {
                        remove_binding(state, &key, &binding).await;
                    }
                    return Err(still_unconfirmed(
                        &run_id,
                        &intent_id,
                        "The intent is already bound to different guidance. Retry with the original text.",
                    ));
                }
                if !was_unconfirmed && let Some(binding) = reply_binding.as_ref() {
                    remove_binding(state, &key, binding).await;
                }
                Err(unconfirmed_prior(
                    not_sent(format!("The Server rejected guidance (HTTP {status}).")),
                    Some(&run_id),
                    &intent_id,
                ))
            }
            _ => Err(unconfirmed(&run_id, &intent_id)),
        }
    }
    .await;
    Submission {
        key,
        binding: reply_binding,
        outcome,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cli::app_server::ActiveTurn;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio_util::sync::CancellationToken;
    use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};

    fn active(turn_id: &str) -> ActiveTurn {
        ActiveTurn {
            thread_id: "thread".into(),
            turn_id: turn_id.into(),
            cancel: Arc::new(CancellationToken::new()),
            guidance: Some(RunGuidance {
                run_id: Some("run".into()),
                auth: AdmittedAuth::Static(Arc::from("fixture-token")),
            }),
        }
    }

    fn request(turn_id: &str, intent_id: &str, text: &str) -> GuidanceRequest {
        GuidanceRequest::parse(&json!({
            "threadId": "thread", "turnId": turn_id,
            "intentId": intent_id, "text": text,
        }))
        .unwrap()
    }

    async fn call(
        api: &ThinClient,
        state: &Mutex<AppState>,
        writer: &JsonWriter,
        request: GuidanceRequest,
    ) -> Result<Value, AppServerFailure> {
        let submission = submit(api, state, request).await;
        let outcome = submission.outcome.clone();
        submission.write(writer, Value::Null).await.unwrap();
        outcome
    }

    #[tokio::test(start_paused = true)]
    async fn queued_guidance_deadline_starts_before_the_worker_runs() {
        let api = ThinClient::new("http://127.0.0.1:1", None).unwrap();
        let state = Mutex::new(AppState::default());
        state.lock().await.active_turn = Some(active("turn"));
        let intent = uuid::Uuid::new_v4().to_string();
        let queued = request("turn", &intent, "first");
        let mut retry = request("turn", &intent, "first");
        retry.run_id = Some("run".into());

        tokio::time::advance(DEADLINE).await;
        let expired = submit(&api, &state, queued).await.outcome.unwrap_err();
        assert_eq!(expired.code, "guidance_unconfirmed");
        assert!(expired.commit_unknown);
        assert!(expired.guidance_attempt_not_admitted);
        assert_eq!(expired.guidance_intent_id.as_deref(), Some(intent.as_str()));
        assert!(expired.message.contains("expired in the queue"));
        let uncertain = submit(&api, &state, retry).await.outcome.unwrap_err();
        assert_eq!(uncertain.code, "guidance_unconfirmed");
        assert!(uncertain.commit_unknown);
        assert!(state.lock().await.guidance_bindings.is_empty());
    }

    #[tokio::test]
    async fn changing_turn_during_binding_reports_unsent_attempt() {
        let api = ThinClient::new("http://127.0.0.1:1", None).unwrap();
        let state = Mutex::new(AppState::default());
        let mut turn = active("turn");
        turn.guidance = None;
        state.lock().await.active_turn = Some(turn);
        let intent = uuid::Uuid::new_v4().to_string();
        let future = submit(&api, &state, request("turn", &intent, "first"));
        tokio::pin!(future);
        assert!(futures_util::poll!(future.as_mut()).is_pending());
        state.lock().await.notify_turn_changed();
        let failure = future.await.outcome.unwrap_err();
        assert_eq!(failure.code, "guidance_unconfirmed");
        assert!(failure.commit_unknown);
        assert!(failure.guidance_attempt_not_admitted);
        assert!(state.lock().await.guidance_bindings.is_empty());
    }

    async fn fixture(mode: Arc<AtomicUsize>, calls: Arc<AtomicUsize>) -> (MockServer, ThinClient) {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(move |req: &wiremock::Request| {
                calls.fetch_add(1, Ordering::SeqCst);
                match mode.load(Ordering::SeqCst) {
                    1 => ResponseTemplate::new(408),
                    2 => ResponseTemplate::new(401),
                    3 => ResponseTemplate::new(409)
                        .set_body_json(json!({"error_code": "run_intent_run_terminal"})),
                    4 => ResponseTemplate::new(409)
                        .set_body_json(json!({"error_code": "run_intent_identity_conflict"})),
                    _ => {
                        let body: Value = serde_json::from_slice(&req.body).unwrap();
                        ResponseTemplate::new(200).set_body_json(json!({
                            "run_id": "run", "intent_id": body["intent_id"],
                            "status": "accepted_remote", "duplicate": false, "event_index": 1,
                        }))
                    }
                }
            })
            .mount(&server)
            .await;
        let api = ThinClient::new(&server.uri(), None).unwrap();
        (server, api)
    }

    fn insert_known_receipt(state: &mut AppState) -> Arc<RunGuidanceBinding> {
        let first = uuid::Uuid::new_v4().to_string();
        let original = request("turn", &first, "first");
        let binding = Arc::new(RunGuidanceBinding {
            run_id: "run".into(),
            auth: AdmittedAuth::Static(Arc::from("fixture-token")),
            input_hash: original.input_hash,
            content_hash: original.content_hash,
            accepted: Mutex::new(Some(AcceptedGuidance {
                event_index: 1,
                written: false,
            })),
        });
        state.active_turn = Some(active("turn"));
        state
            .guidance_bindings
            .insert(("thread".into(), "turn".into(), first), binding.clone());
        binding
    }

    #[tokio::test]
    async fn known_receipt_being_written_does_not_block_later_guidance() {
        let mode = Arc::new(AtomicUsize::new(0));
        let calls = Arc::new(AtomicUsize::new(0));
        let (_server, api) = fixture(mode, calls.clone()).await;
        let state = Mutex::new(AppState::default());
        let binding = insert_known_receipt(&mut *state.lock().await);
        let held_receipt = binding.accepted.lock().await;
        let later = uuid::Uuid::new_v4().to_string();
        let future = submit(&api, &state, request("turn", &later, "later"));
        tokio::pin!(future);
        assert!(futures_util::poll!(future.as_mut()).is_pending());
        drop(held_receipt);
        let reply = future.await.outcome.unwrap();
        assert_eq!(reply["intentId"], later);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn stopping_while_waiting_for_receipt_does_not_send_later_guidance() {
        let api = ThinClient::new("http://127.0.0.1:1", None).unwrap();
        let state = Mutex::new(AppState::default());
        let binding = insert_known_receipt(&mut *state.lock().await);
        let held_receipt = binding.accepted.lock().await;
        let later = uuid::Uuid::new_v4().to_string();
        let future = submit(&api, &state, request("turn", &later, "later"));
        tokio::pin!(future);
        assert!(futures_util::poll!(future.as_mut()).is_pending());
        state
            .lock()
            .await
            .active_turn
            .as_ref()
            .unwrap()
            .cancel
            .cancel();
        drop(held_receipt);
        let failure = future.await.outcome.unwrap_err();
        assert!(failure.guidance_attempt_not_admitted);
        assert_eq!(state.lock().await.guidance_bindings.len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn waiting_for_receipt_respects_guidance_deadline() {
        for release_at_deadline in [false, true] {
            let api = ThinClient::new("http://127.0.0.1:1", None).unwrap();
            let state = Mutex::new(AppState::default());
            let binding = insert_known_receipt(&mut *state.lock().await);
            let mut held_receipt = Some(binding.accepted.lock().await);
            let later = uuid::Uuid::new_v4().to_string();
            let future = submit(&api, &state, request("turn", &later, "later"));
            tokio::pin!(future);
            assert!(futures_util::poll!(future.as_mut()).is_pending());
            tokio::time::advance(DEADLINE).await;
            if release_at_deadline {
                drop(held_receipt.take());
            }
            let failure = future.await.outcome.unwrap_err();
            assert!(failure.guidance_attempt_not_admitted);
            assert!(failure.message.contains("expired"));
            drop(held_receipt);
            assert_eq!(state.lock().await.guidance_bindings.len(), 1);
        }
    }

    #[tokio::test]
    async fn observed_acceptance_survives_exact_retry_and_is_bounded() {
        let mode = Arc::new(AtomicUsize::new(0));
        let calls = Arc::new(AtomicUsize::new(0));
        let (_server, api) = fixture(mode.clone(), calls.clone()).await;
        let state = Mutex::new(AppState::default());
        let writer = JsonWriter::start(|_| Ok(()));
        state.lock().await.active_turn = Some(active("turn"));
        let intent = uuid::Uuid::new_v4().to_string();
        call(&api, &state, &writer, request("turn", &intent, "first"))
            .await
            .unwrap();
        forward_disposition(
            &state,
            &writer,
            "thread",
            "turn",
            Some("run"),
            StreamEvent::UserIntentApplied {
                intent_id: intent.clone(),
                delivery: UserIntentDelivery::GuideCurrentRun,
                status: UserIntentStatus::Applied,
                event_index: 1,
                content: "first".into(),
            },
        )
        .await
        .unwrap();
        mode.store(1, Ordering::SeqCst);
        let retry = call(&api, &state, &writer, request("turn", &intent, "first"))
            .await
            .unwrap();
        assert_eq!(retry["eventIndex"], 1);
        assert!(retry["duplicate"].is_null());
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "known acceptance needs no new POST"
        );
        let changed = call(&api, &state, &writer, request("turn", &intent, "different"))
            .await
            .unwrap_err();
        assert_eq!(changed.code, "guidance_identity_conflict");
        assert!(!changed.commit_unknown && changed.guidance_attempt_not_admitted);
        mode.store(0, Ordering::SeqCst);
        for _ in 0..(MAX_BINDINGS + 1) {
            let id = uuid::Uuid::new_v4().to_string();
            call(&api, &state, &writer, request("turn", &id, "later"))
                .await
                .unwrap();
        }
        assert!(state.lock().await.guidance_bindings.len() <= MAX_BINDINGS);
        let mut guard = state.lock().await;
        release_confirmed(&mut guard, "thread", "turn");
        assert!(guard.guidance_bindings.is_empty());
    }

    #[tokio::test]
    async fn uncertain_guidance_reports_the_blocker_and_can_be_reconciled() {
        let mode = Arc::new(AtomicUsize::new(1));
        let calls = Arc::new(AtomicUsize::new(0));
        let (_server, api) = fixture(mode.clone(), calls.clone()).await;
        let state = Mutex::new(AppState::default());
        let writer = JsonWriter::start(|_| Ok(()));
        state.lock().await.active_turn = Some(active("turn"));
        let first = uuid::Uuid::new_v4().to_string();
        let failure = call(&api, &state, &writer, request("turn", &first, "first"))
            .await
            .unwrap_err();
        assert_eq!(failure.code, "guidance_unconfirmed");
        assert!(!failure.guidance_attempt_not_admitted);
        let later = uuid::Uuid::new_v4().to_string();
        let blocked = call(&api, &state, &writer, request("turn", &later, "later"))
            .await
            .unwrap_err();
        assert!(blocked.guidance_attempt_not_admitted);
        assert_eq!(
            blocked.guidance_blocking_intent_id.as_deref(),
            Some(first.as_str())
        );
        let response = super::super::response_failure_value(json!(1), &blocked);
        assert_eq!(response["error"]["data"]["attemptNotAdmitted"], true);
        assert_eq!(response["error"]["data"]["blockingIntentId"], first);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let changed = call(&api, &state, &writer, request("turn", &first, "changed"))
            .await
            .unwrap_err();
        assert_eq!(changed.code, "guidance_unconfirmed");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        mode.store(2, Ordering::SeqCst);
        let retry = call(&api, &state, &writer, request("turn", &first, "first"))
            .await
            .unwrap_err();
        assert!(retry.commit_unknown && retry.guidance_attempt_not_admitted);
        mode.store(0, Ordering::SeqCst);
        call(&api, &state, &writer, request("turn", &first, "first"))
            .await
            .unwrap();
        call(&api, &state, &writer, request("turn", &later, "later"))
            .await
            .unwrap();

        release_confirmed(&mut *state.lock().await, "thread", "turn");
        mode.store(2, Ordering::SeqCst);
        let rejected = uuid::Uuid::new_v4().to_string();
        let rejection = call(
            &api,
            &state,
            &writer,
            request("turn", &rejected, "rejected"),
        )
        .await
        .unwrap_err();
        assert!(rejection.guidance_attempt_not_admitted && rejection.commit_unknown);
        assert!(state.lock().await.guidance_bindings.is_empty());

        mode.store(1, Ordering::SeqCst);
        let conflict_id = uuid::Uuid::new_v4().to_string();
        call(
            &api,
            &state,
            &writer,
            request("turn", &conflict_id, "conflict"),
        )
        .await
        .unwrap_err();
        mode.store(4, Ordering::SeqCst);
        call(
            &api,
            &state,
            &writer,
            request("turn", &conflict_id, "conflict"),
        )
        .await
        .unwrap_err();
        assert!(state.lock().await.guidance_bindings.is_empty());
    }

    #[tokio::test]
    async fn old_unknowns_cannot_exhaust_guidance_for_new_turns() {
        let mode = Arc::new(AtomicUsize::new(1));
        let calls = Arc::new(AtomicUsize::new(0));
        let (_server, api) = fixture(mode.clone(), calls).await;
        let state = Mutex::new(AppState::default());
        let writer = JsonWriter::start(|_| Ok(()));
        for i in 0..MAX_BINDINGS {
            let turn = format!("turn-{i}");
            state.lock().await.active_turn = Some(active(&turn));
            let id = uuid::Uuid::new_v4().to_string();
            call(&api, &state, &writer, request(&turn, &id, "uncertain"))
                .await
                .unwrap_err();
        }
        state.lock().await.active_turn = Some(active("new-turn"));
        mode.store(0, Ordering::SeqCst);
        let id = uuid::Uuid::new_v4().to_string();
        call(&api, &state, &writer, request("new-turn", &id, "new"))
            .await
            .unwrap();
        assert_eq!(state.lock().await.guidance_bindings.len(), MAX_BINDINGS);
    }

    #[tokio::test]
    async fn failed_receipt_output_preserves_exact_retry_after_settlement() {
        let calls = Arc::new(AtomicUsize::new(0));
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with({
                let calls = calls.clone();
                move |req: &wiremock::Request| {
                    let duplicate = calls.fetch_add(1, Ordering::SeqCst) != 0;
                    let body: Value = serde_json::from_slice(&req.body).unwrap();
                    ResponseTemplate::new(200).set_body_json(json!({
                        "run_id": "run", "intent_id": body["intent_id"],
                        "status": "accepted_remote", "duplicate": duplicate, "event_index": 7,
                    }))
                }
            })
            .mount(&server)
            .await;
        let api = ThinClient::new(&server.uri(), None).unwrap();
        let state = Mutex::new(AppState::default());
        state.lock().await.active_turn = Some(active("turn"));
        let intent = uuid::Uuid::new_v4().to_string();
        let failed_writer = JsonWriter::start(|_| Err("fixture output unavailable".into()));
        let first = submit(&api, &state, request("turn", &intent, "same text")).await;
        assert!(first.write(&failed_writer, json!(1)).await.is_err());
        assert_eq!(state.lock().await.guidance_bindings.len(), 1);

        state.lock().await.active_turn = None;
        release_confirmed(&mut *state.lock().await, "thread", "turn");
        assert_eq!(state.lock().await.guidance_bindings.len(), 1);
        let output = Arc::new(std::sync::Mutex::new(Vec::new()));
        let captured = output.clone();
        let writer = JsonWriter::start(move |line| {
            captured.lock().unwrap().push(line.to_owned());
            Ok(())
        });
        submit(&api, &state, request("turn", &intent, "same text"))
            .await
            .write(&writer, json!(2))
            .await
            .unwrap();
        let reply: Value = serde_json::from_str(&output.lock().unwrap()[0]).unwrap();
        assert!(reply["result"]["duplicate"].is_null());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        release_confirmed(&mut *state.lock().await, "thread", "turn");
        assert!(state.lock().await.guidance_bindings.is_empty());
    }
}
