use super::{AppServerFailure, AppState, requested_thread_id};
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

#[derive(Clone)]
pub(super) struct RunGuidanceBinding {
    pub(super) run_id: String,
    pub(super) auth: AdmittedAuth,
    pub(super) input_hash: [u8; 32],
}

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
        })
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

fn still_unconfirmed(run_id: &str, intent_id: &str, message: &str) -> AppServerFailure {
    AppServerFailure {
        message: message.into(),
        ..unconfirmed(run_id, intent_id)
    }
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
) -> Result<Value, AppServerFailure> {
    let GuidanceRequest {
        thread_id,
        turn_id,
        intent_id,
        run_id: requested_run_id,
        input,
        input_hash,
    } = params;
    let key = (thread_id.clone(), turn_id.clone(), intent_id.clone());
    let existing = state.lock().await.guidance_bindings.get(&key).cloned();
    let was_unconfirmed = existing.is_some();
    let deadline = Instant::now() + DEADLINE;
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
        (binding.auth, binding.run_id)
    } else {
        let (auth, run_id) = current_run(state, &thread_id, &turn_id, deadline).await?;
        if requested_run_id
            .as_deref()
            .is_some_and(|requested| requested != run_id)
        {
            return Err(
                not_sent("The guidance runId does not match the active Run.")
                    .with_guidance_receipt(&run_id, &intent_id),
            );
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
            if was_unconfirmed {
                still_unconfirmed(
                    &run_id,
                    &intent_id,
                    "Authentication is unavailable; the original guidance remains unconfirmed.",
                )
            } else {
                not_sent("Authentication was unavailable for the active turn.")
                    .with_guidance_receipt(&run_id, &intent_id)
            }
        })?;
    if Instant::now() >= deadline {
        return Err(if was_unconfirmed {
            still_unconfirmed(
                &run_id,
                &intent_id,
                "Authentication timed out; the original guidance remains unconfirmed.",
            )
        } else {
            not_sent("Authentication was unavailable before the deadline.")
                .with_guidance_receipt(&run_id, &intent_id)
        });
    }
    if !was_unconfirmed {
        // A first submission still requires a live active turn after token
        // refresh. Retained bindings skip this fence so an admitted intent can
        // be reconciled after settlement through the Server's exact retry.
        let (_, active_run_id) = current_run(state, &thread_id, &turn_id, deadline).await?;
        if active_run_id != run_id {
            return Err(not_sent("The active Run changed before guidance was sent."));
        }
        let mut guard = state.lock().await;
        if guard
            .guidance_bindings
            .keys()
            .any(|(thread, turn, _)| thread == &thread_id && turn == &turn_id)
        {
            return Err(not_sent(
                "Earlier guidance for this turn is unconfirmed. Retry that exact intent before sending new guidance.",
            ));
        }
        if guard.guidance_bindings.len() >= MAX_UNCONFIRMED {
            return Err(not_sent(
                "Too many unconfirmed guidance requests. Retry an earlier intent before sending more.",
            ));
        }
        guard.guidance_bindings.insert(
            key.clone(),
            RunGuidanceBinding {
                run_id: run_id.clone(),
                auth: auth.clone(),
                input_hash,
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
            state.lock().await.guidance_bindings.remove(&key);
            Ok(json!({
                "runId": ack.run_id,
                "intentId": ack.intent_id,
                "status": ack.status,
                "duplicate": ack.duplicate,
                "eventIndex": ack.event_index,
            }))
        }
        Ok(Err(ThinClientError::Api { status, ref body }))
            if status == reqwest::StatusCode::CONFLICT
                && serde_json::from_str::<Value>(body)
                    .ok()
                    .and_then(|value| value["error_code"].as_str().map(str::to_owned))
                    .as_deref()
                    == Some("run_intent_run_terminal") =>
        {
            // The Server checks for an exact duplicate before reporting a
            // terminal Run, so this also settles an earlier uncertain POST.
            state.lock().await.guidance_bindings.remove(&key);
            Err(not_sent(
                "The run finished before this guidance was accepted. Submit it as a new turn.",
            )
            .with_guidance_receipt(&run_id, &intent_id))
        }
        Ok(Err(ThinClientError::Api { status, .. }))
            if status.is_client_error() && status.as_u16() != 408 =>
        {
            if was_unconfirmed {
                return Err(still_unconfirmed(
                    &run_id,
                    &intent_id,
                    "The retry was rejected; the original guidance remains unconfirmed.",
                ));
            }
            state.lock().await.guidance_bindings.remove(&key);
            Err(
                not_sent(format!("The Server rejected guidance (HTTP {status})."))
                    .with_guidance_receipt(&run_id, &intent_id),
            )
        }
        _ => Err(unconfirmed(&run_id, &intent_id)),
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

    #[tokio::test]
    async fn confirmed_guidance_is_released_and_uncertain_requests_are_bounded() {
        // 0: accepted, 1: response lost, 2: auth rejection, 3: terminal Run.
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

        state.lock().await.active_turn = Some(active("turn"));
        for _ in 0..(MAX_UNCONFIRMED + 1) {
            let intent = uuid::Uuid::new_v4().to_string();
            submit(&api, &state, request("turn", &intent, "accepted"))
                .await
                .unwrap();
        }
        assert!(state.lock().await.guidance_bindings.is_empty());

        mode.store(2, Ordering::SeqCst);
        let rejected = uuid::Uuid::new_v4().to_string();
        assert_eq!(
            submit(&api, &state, request("turn", &rejected, "rejected"))
                .await
                .unwrap_err()
                .code,
            "guidance_not_sent"
        );
        assert!(state.lock().await.guidance_bindings.is_empty());

        mode.store(1, Ordering::SeqCst);
        let first = uuid::Uuid::new_v4().to_string();
        let failure = submit(&api, &state, request("turn", &first, "uncertain"))
            .await
            .unwrap_err();
        assert_eq!(failure.code, "guidance_unconfirmed");
        let count = calls.load(Ordering::SeqCst);
        let later = uuid::Uuid::new_v4().to_string();
        assert_eq!(
            submit(&api, &state, request("turn", &later, "later"))
                .await
                .unwrap_err()
                .code,
            "guidance_not_sent"
        );
        assert_eq!(
            calls.load(Ordering::SeqCst),
            count,
            "later guidance cannot overtake an uncertain request"
        );
        let changed = submit(&api, &state, request("turn", &first, "changed"))
            .await
            .unwrap_err();
        assert_eq!(changed.code, "guidance_unconfirmed");
        assert!(changed.commit_unknown);

        let mut terminal_intent = String::new();
        for i in 1..MAX_UNCONFIRMED {
            let turn = format!("turn-{i}");
            state.lock().await.active_turn = Some(active(&turn));
            let intent = uuid::Uuid::new_v4().to_string();
            if i == 1 {
                terminal_intent = intent.clone();
            }
            assert_eq!(
                submit(&api, &state, request(&turn, &intent, "uncertain"))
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
            submit(&api, &state, request("overflow", &overflow, "new"))
                .await
                .unwrap_err()
                .message
                .contains("Too many unconfirmed")
        );
        assert_eq!(calls.load(Ordering::SeqCst), count);

        state.lock().await.active_turn = None;
        mode.store(3, Ordering::SeqCst);
        let terminal = submit(
            &api,
            &state,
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
            submit(&api, &state, request("turn", &first, "uncertain"))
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
        let receipt = submit(&api, &state, request("turn", &first, "uncertain"))
            .await
            .unwrap();
        assert_eq!(receipt["duplicate"], true);
        assert_eq!(
            state.lock().await.guidance_bindings.len(),
            MAX_UNCONFIRMED - 2
        );
    }
}
