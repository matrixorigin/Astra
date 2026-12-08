use super::{AppServerFailure, AppState, JsonWriter, requested_thread_id};
use crate::cli::chat_stream::StreamEvent;
use crate::cli::session::session_runtime::AdmittedAuth;
use crate::cli::turn::local_run_control::LocalRunControl;
use astra_thin_client::{RunUserIntentRequest, ThinClient, ThinClientError};
use astra_turn_core::turn_event_sink::IncrementalTurnState;
use astra_turn_types::{UserIntentDelivery, UserIntentStatus};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{sync::Arc, time::Duration};
use tokio::{sync::Mutex, time::Instant};

const DEADLINE: Duration = Duration::from_secs(12);
pub(super) const QUEUE_CAPACITY: usize = 32;
const MAX_UNCONFIRMED: usize = 64;
const MAX_ID_BYTES: usize = 512;

#[derive(Clone)]
pub(super) struct RunGuidance {
    pub(super) progress: Arc<IncrementalTurnState>,
    pub(super) auth: AdmittedAuth,
}

pub(super) struct RunGuidanceBinding {
    run_id: String,
    auth: AdmittedAuth,
    input_hash: [u8; 32],
    content_hash: [u8; 32],
    // Serializes the receipt and disposition writes for this intent, without
    // holding the app state lock while stdout is slow.
    disposition: Mutex<Option<usize>>,
}

type GuidanceKey = (String, String, String);

pub(super) fn not_sent(message: impl Into<String>) -> AppServerFailure {
    AppServerFailure {
        code: "guidance_not_sent",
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
                    .and_then(|guidance| guidance.progress.run_id.lock().ok()?.clone())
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
    pub(super) async fn write(
        self,
        state: &Mutex<AppState>,
        writer: &JsonWriter,
        id: Value,
    ) -> Result<(), String> {
        let Some(binding) = self.binding else {
            return match self.outcome {
                Ok(value) => super::write_response(writer, id, value).await,
                Err(failure) => super::write_response_failure(writer, id, &failure).await,
            };
        };
        let disposition = binding.disposition.lock().await;
        let outcome = match self.outcome {
            Err(failure) if failure.code == "guidance_unconfirmed" => {
                if let Some(event_index) = *disposition {
                    Ok(json!({
                        "runId": binding.run_id,
                        "intentId": self.key.2,
                        "status": UserIntentStatus::AcceptedRemote,
                        "duplicate": null,
                        "eventIndex": event_index,
                    }))
                } else {
                    Err(failure)
                }
            }
            outcome => outcome,
        };
        let accepted = outcome.is_ok();
        let result = match outcome {
            Ok(value) => super::write_response(writer, id, value).await,
            Err(failure) => super::write_response_failure(writer, id, &failure).await,
        };
        if accepted && result.is_ok() {
            remove_binding(state, &self.key, &binding).await;
        }
        result
    }
}

/// Forward an authoritative disposition and release its binding only after a
/// successful stdout write. The same lock orders it with an in-flight RPC reply.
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
    let mut disposition = binding.disposition.lock().await;
    if <[u8; 32]>::from(Sha256::digest(content.as_bytes())) != binding.content_hash
        || disposition.is_some_and(|previous| previous != event_index)
    {
        return super::write_notification(writer, "turn/status", json!({
            "threadId": thread_id, "turnId": turn_id, "status": "unconfirmed",
            "message": "The Server sent a guidance outcome that conflicts with the pending input.",
        })).await;
    }
    let result = super::write_stream_notification(writer, event).await;
    if result.is_ok() {
        *disposition = Some(event_index);
        remove_binding(state, &key, &binding).await;
    }
    result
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
    failure.guidance_run_id = run_id.map(str::to_owned);
    failure.guidance_intent_id = Some(intent_id.to_owned());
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
    params: GuidanceRequest,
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
            if requested_run_id
                .as_deref()
                .is_some_and(|run_id| run_id != binding.run_id)
            {
                return Err(still_unconfirmed(
                    &binding.run_id,
                    &intent_id,
                    "The original guidance is still unconfirmed. Retry with its original runId and text.",
                ));
            }
            if binding.input_hash != input_hash {
                return Err(still_unconfirmed(
                    &binding.run_id,
                    &intent_id,
                    "The original guidance is still unconfirmed. Retry with the original text.",
                ));
            }
            reply_binding = Some(binding.clone());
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
            let mut guard = state.lock().await;
            if guard
                .guidance_bindings
                .keys()
                .any(|(thread, turn, _)| thread == &thread_id && turn == &turn_id)
            {
                let message = "Earlier guidance for this turn is unconfirmed. Retry that exact intent before sending new guidance.";
                return Err(unconfirmed_prior(not_sent(message), Some(&run_id), &intent_id));
            }
            if guard.guidance_bindings.len() >= MAX_UNCONFIRMED {
                let message = "Too many unconfirmed guidance requests. Retry an earlier intent before sending more.";
                return Err(unconfirmed_prior(not_sent(message), Some(&run_id), &intent_id));
            }
            let binding = Arc::new(RunGuidanceBinding {
                run_id: run_id.clone(),
                auth: auth.clone(),
                input_hash,
                content_hash,
                disposition: Mutex::new(None),
            });
            guard.guidance_bindings.insert(key.clone(), binding.clone());
            reply_binding = Some(binding);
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
                    return Err(not_sent(
                        "The run finished before this guidance was accepted. Submit it as a new turn.",
                    )
                    .with_guidance_receipt(&run_id, &intent_id));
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
        let progress = Arc::new(IncrementalTurnState::default());
        *progress.run_id.lock().unwrap() = Some("run".into());
        ActiveTurn {
            thread_id: "thread".into(),
            turn_id: turn_id.into(),
            cancel: Arc::new(CancellationToken::new()),
            guidance: Some(RunGuidance {
                progress,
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
        submission.write(state, writer, Value::Null).await.unwrap();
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
        assert_eq!(expired.guidance_intent_id.as_deref(), Some(intent.as_str()));
        assert!(expired.message.contains("expired in the queue"));
        let uncertain = submit(&api, &state, retry).await.outcome.unwrap_err();
        assert_eq!(uncertain.code, "guidance_unconfirmed");
        assert!(uncertain.commit_unknown);
        assert!(state.lock().await.guidance_bindings.is_empty());
    }

    #[tokio::test]
    async fn confirmed_guidance_is_released_and_uncertain_requests_are_bounded() {
        // 0: accepted, 1: response lost, 2: auth rejection, 3: terminal, 4: identity conflict.
        let mode = Arc::new(AtomicUsize::new(0));
        let calls = Arc::new(AtomicUsize::new(0));
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with({
                let mode = mode.clone();
                let calls = calls.clone();
                move |req: &wiremock::Request| {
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
                                "status": "accepted_remote", "duplicate": true, "event_index": 1,
                            }))
                        }
                    }
                }
            })
            .mount(&server)
            .await;
        let api = ThinClient::new(&server.uri(), None).unwrap();
        let state = Mutex::new(AppState::default());
        let writer = JsonWriter::start(|_| Ok(()));

        state.lock().await.active_turn = Some(active("turn"));
        for _ in 0..(MAX_UNCONFIRMED + 1) {
            let intent = uuid::Uuid::new_v4().to_string();
            call(&api, &state, &writer, request("turn", &intent, "accepted"))
                .await
                .unwrap();
        }
        assert!(state.lock().await.guidance_bindings.is_empty());

        mode.store(2, Ordering::SeqCst);
        let rejected = uuid::Uuid::new_v4().to_string();
        let rejected = call(
            &api,
            &state,
            &writer,
            request("turn", &rejected, "rejected"),
        )
        .await
        .unwrap_err();
        assert_eq!(rejected.code, "guidance_unconfirmed");
        assert!(rejected.message.contains("HTTP 401"));
        assert!(state.lock().await.guidance_bindings.is_empty());

        // A rejected retry without runId cannot decide whether an earlier
        // successful attempt was received by the client.
        mode.store(0, Ordering::SeqCst);
        let prior = uuid::Uuid::new_v4().to_string();
        call(&api, &state, &writer, request("turn", &prior, "prior"))
            .await
            .unwrap();
        mode.store(2, Ordering::SeqCst);
        let retry = call(&api, &state, &writer, request("turn", &prior, "prior"))
            .await
            .unwrap_err();
        assert_eq!(retry.code, "guidance_unconfirmed");
        assert!(retry.commit_unknown);
        assert!(state.lock().await.guidance_bindings.is_empty());

        mode.store(1, Ordering::SeqCst);
        let first = uuid::Uuid::new_v4().to_string();
        let failure = call(&api, &state, &writer, request("turn", &first, "uncertain"))
            .await
            .unwrap_err();
        assert_eq!(failure.code, "guidance_unconfirmed");
        let mut expired_retry = request("turn", &first, "uncertain");
        expired_retry.deadline = Instant::now() - Duration::from_secs(1);
        let count = calls.load(Ordering::SeqCst);
        let failure = call(&api, &state, &writer, expired_retry)
            .await
            .unwrap_err();
        assert_eq!(failure.code, "guidance_unconfirmed");
        assert_eq!(calls.load(Ordering::SeqCst), count);
        assert_eq!(state.lock().await.guidance_bindings.len(), 1);
        mode.store(4, Ordering::SeqCst);
        let conflict = call(&api, &state, &writer, request("turn", &first, "uncertain"))
            .await
            .unwrap_err();
        assert_eq!(conflict.code, "guidance_unconfirmed");
        assert!(state.lock().await.guidance_bindings.is_empty());
        mode.store(1, Ordering::SeqCst);
        assert_eq!(
            call(&api, &state, &writer, request("turn", &first, "uncertain"))
                .await
                .unwrap_err()
                .code,
            "guidance_unconfirmed"
        );
        let output = Arc::new(std::sync::Mutex::new(Vec::new()));
        let captured = output.clone();
        let event_writer = JsonWriter::start(move |line| {
            captured.lock().unwrap().push(line.to_owned());
            Ok(())
        });
        forward_disposition(
            &state,
            &event_writer,
            "thread",
            "turn",
            Some("run"),
            StreamEvent::UserIntentApplied {
                intent_id: first.clone(),
                delivery: UserIntentDelivery::GuideCurrentRun,
                status: UserIntentStatus::Applied,
                event_index: 7,
                content: "different input".into(),
            },
        )
        .await
        .unwrap();
        let warning: Value = serde_json::from_str(&output.lock().unwrap()[0]).unwrap();
        assert_eq!(warning["method"], "turn/status");
        assert_eq!(warning["params"]["status"], "unconfirmed");
        assert_eq!(state.lock().await.guidance_bindings.len(), 1);
        let count = calls.load(Ordering::SeqCst);
        let later = uuid::Uuid::new_v4().to_string();
        assert_eq!(
            call(&api, &state, &writer, request("turn", &later, "later"))
                .await
                .unwrap_err()
                .code,
            "guidance_unconfirmed"
        );
        assert_eq!(
            calls.load(Ordering::SeqCst),
            count,
            "later guidance cannot overtake an uncertain request"
        );
        let changed = call(&api, &state, &writer, request("turn", &first, "changed"))
            .await
            .unwrap_err();
        assert_eq!(changed.code, "guidance_unconfirmed");
        assert!(changed.commit_unknown);
        assert_eq!(state.lock().await.guidance_bindings.len(), 1);

        let mut terminal_intent = String::new();
        for i in 1..MAX_UNCONFIRMED {
            let turn = format!("turn-{i}");
            state.lock().await.active_turn = Some(active(&turn));
            let intent = uuid::Uuid::new_v4().to_string();
            if i == 1 {
                terminal_intent = intent.clone();
            }
            assert_eq!(
                call(&api, &state, &writer, request(&turn, &intent, "uncertain"))
                    .await
                    .unwrap_err()
                    .code,
                "guidance_unconfirmed"
            );
        }
        assert_eq!(state.lock().await.guidance_bindings.len(), MAX_UNCONFIRMED);
        state.lock().await.active_turn = Some(active("overflow"));
        let count = calls.load(Ordering::SeqCst);
        let overflow = uuid::Uuid::new_v4().to_string();
        assert!(
            call(&api, &state, &writer, request("overflow", &overflow, "new"))
                .await
                .unwrap_err()
                .message
                .contains("Too many unconfirmed")
        );
        assert_eq!(calls.load(Ordering::SeqCst), count);

        state.lock().await.active_turn = None;
        mode.store(3, Ordering::SeqCst);
        let terminal = call(
            &api,
            &state,
            &writer,
            request("turn-1", &terminal_intent, "uncertain"),
        )
        .await
        .unwrap_err();
        assert!(terminal.message.contains("Submit it as a new turn"));
        assert_eq!(
            state.lock().await.guidance_bindings.len(),
            MAX_UNCONFIRMED - 1
        );

        // A later auth rejection must not erase the still-unconfirmed first POST.
        mode.store(2, Ordering::SeqCst);
        assert_eq!(
            call(&api, &state, &writer, request("turn", &first, "uncertain"))
                .await
                .unwrap_err()
                .code,
            "guidance_unconfirmed"
        );
        assert_eq!(
            state.lock().await.guidance_bindings.len(),
            MAX_UNCONFIRMED - 1
        );
        mode.store(0, Ordering::SeqCst);
        let receipt = call(&api, &state, &writer, request("turn", &first, "uncertain"))
            .await
            .unwrap();
        assert_eq!(receipt["duplicate"], true);
        assert_eq!(
            state.lock().await.guidance_bindings.len(),
            MAX_UNCONFIRMED - 2
        );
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
        assert!(first.write(&state, &failed_writer, json!(1)).await.is_err());
        assert_eq!(state.lock().await.guidance_bindings.len(), 1);

        state.lock().await.active_turn = None;
        let output = Arc::new(std::sync::Mutex::new(Vec::new()));
        let captured = output.clone();
        let writer = JsonWriter::start(move |line| {
            captured.lock().unwrap().push(line.to_owned());
            Ok(())
        });
        submit(&api, &state, request("turn", &intent, "same text"))
            .await
            .write(&state, &writer, json!(2))
            .await
            .unwrap();
        let reply: Value = serde_json::from_str(&output.lock().unwrap()[0]).unwrap();
        assert_eq!(reply["result"]["duplicate"], true);
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert!(state.lock().await.guidance_bindings.is_empty());
    }
}
