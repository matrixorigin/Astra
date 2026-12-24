//! Root-scoped Work receipt and answer shared by terminal and one-shot clients.
use astra_thin_client::{StreamEvent, ThinClientError};

#[derive(Debug, Clone)]
pub(crate) enum WorkContinueOutcome {
    Completed,
    Failed(String),
    Waiting(String),
    Paused,
    Cancelled,
    Unknown(String),
    Rejected(String),
}

pub(crate) struct WorkReply {
    pub run_id: Option<String>,
    pub text: String,
    pub outcome: WorkContinueOutcome,
}

pub(crate) fn stream_event_run_id(event: &StreamEvent) -> Option<&str> {
    match event {
        StreamEvent::RunStarted { run_id, .. }
        | StreamEvent::RunPaused { run_id }
        | StreamEvent::RunWaiting { run_id, .. }
        | StreamEvent::RunResumed { run_id }
        | StreamEvent::RunCancelled { run_id }
        | StreamEvent::RunInterrupted { run_id, .. }
        | StreamEvent::RunFinished { run_id, .. } => run_id.as_deref(),
        // `run_error` carries the producer identity in its raw wire payload.
        StreamEvent::RunError { raw, .. }
        | StreamEvent::Error { raw, .. }
        | StreamEvent::TurnComplete { raw, .. } => {
            raw.get("run_id").and_then(|value| value.as_str())
        }
        // Work streams announce their admitted root before the first physical
        // `run_started`. The thin client keeps this forward-compatible event
        // in `Other`; use it only for the explicit Work envelope so a child
        // `agent_spawned` event can never become the root identity.
        StreamEvent::Other { event_type, raw } if event_type == "work_turn_started" => {
            raw.get("run_id").and_then(|value| value.as_str())
        }
        _ => None,
    }
}

fn diagnostic(message: &str, raw: &serde_json::Value) -> Option<String> {
    let message = message.trim();
    let code = raw["error_code"]
        .as_str()
        .or_else(|| raw["code"].as_str())
        .filter(|code| !code.trim().is_empty());
    match (message, code) {
        ("", None) => None,
        ("", Some(code)) => Some(code.to_owned()),
        (_, Some(code)) if code != message => Some(format!("{message} ({code})")),
        _ => Some(message.to_owned()),
    }
}

pub(crate) fn work_stream_terminal_outcome(
    event: &StreamEvent,
    root_run_id: Option<&str>,
    previous_error: Option<&str>,
) -> Option<WorkContinueOutcome> {
    if stream_event_run_id(event)? != root_run_id? {
        return None;
    }
    match event {
        StreamEvent::RunFinished {
            owner_generation: None,
            ..
        } => None,
        StreamEvent::RunFinished {
            status: Some(status),
            error,
            raw,
            ..
        } => {
            let cause = diagnostic(error.as_deref().unwrap_or_default(), raw);
            Some(match status.as_str() {
                "completed" if cause.is_none() => WorkContinueOutcome::Completed,
                "delegated" => WorkContinueOutcome::Waiting("Execution was delegated".to_owned()),
                "paused" => WorkContinueOutcome::Paused,
                "cancelled" => WorkContinueOutcome::Cancelled,
                status => WorkContinueOutcome::Failed(
                    cause
                        .or_else(|| previous_error.map(str::to_owned))
                        .unwrap_or_else(|| format!("Work run ended with status `{status}`")),
                ),
            })
        }
        StreamEvent::RunFinished { status: None, .. } => Some(WorkContinueOutcome::Unknown(
            "Work run ended without a terminal status".to_string(),
        )),
        StreamEvent::RunCancelled { .. } => Some(WorkContinueOutcome::Cancelled),
        // The producer emits interruption before its paused receipt/projection.
        StreamEvent::RunInterrupted { .. } => None,
        StreamEvent::RunPaused { .. } => Some(WorkContinueOutcome::Paused),
        StreamEvent::RunWaiting {
            execution_live: Some(false),
            ..
        } => None,
        StreamEvent::RunWaiting { reason, .. } => Some(WorkContinueOutcome::Waiting(
            reason
                .clone()
                .unwrap_or_else(|| "Work is waiting for input".to_string()),
        )),
        _ => None,
    }
}

pub(crate) async fn observe_work_stream(
    mut stream: impl futures_util::Stream<Item = Result<StreamEvent, ThinClientError>> + Unpin,
    recovering: bool,
    mut progress: impl FnMut(&StreamEvent, &str),
) -> WorkReply {
    let mut text = String::new();
    let mut run_id = None;
    let mut requires_turn_complete = true;
    let mut text_done_seen = false;
    let mut pending = None;
    let mut last_error: Option<String> = None;
    let outcome = loop {
        let Some(event) = futures_util::StreamExt::next(&mut stream).await else {
            // The thin client only reports clean exhaustion after [DONE].
            if !requires_turn_complete && let Some(receipt) = pending.take() {
                break receipt;
            }
            let reason = if pending.is_some() {
                "The run ended, but its final response projection was not confirmed."
            } else {
                "Work response ended before completion"
            };
            break WorkContinueOutcome::Unknown(reason.into());
        };
        let event = match event {
            Ok(event) => event,
            Err(error) => {
                let interrupted = match error {
                    ThinClientError::Api { status, body } => {
                        let detail = crate::cli::cli_config::cli_utils::read_api_error(
                            status.as_u16(),
                            &body,
                        );
                        if !recovering
                            && status.is_client_error()
                            && status != reqwest::StatusCode::REQUEST_TIMEOUT
                        {
                            WorkContinueOutcome::Rejected(format!(
                                "Work turn was not accepted: {detail}"
                            ))
                        } else {
                            WorkContinueOutcome::Unknown(format!(
                                "The Work response was inconclusive: {detail}"
                            ))
                        }
                    }
                    error => WorkContinueOutcome::Unknown(format!(
                        "Work response was interrupted before completion: {error}"
                    )),
                };
                break interrupted;
            }
        };
        if let StreamEvent::Other { event_type, raw } = &event
            && event_type == "work_turn_started"
        {
            // ThinClient validates the envelope against the requested Work and branch.
            run_id = stream_event_run_id(&event).map(str::to_owned);
            requires_turn_complete = raw["requires_turn_complete"] == true;
            continue;
        }
        let matches_root =
            stream_event_run_id(&event).is_none_or(|id| Some(id) == run_id.as_deref());
        // A replay may still report an interrupted observation after its
        // receipt. Never replace the settled answer with trailing text.
        if matches!(pending, Some(WorkContinueOutcome::Completed))
            && matches!(
                event,
                StreamEvent::TextDelta { .. } | StreamEvent::TextDone { .. }
            )
        {
            continue;
        }
        match &event {
            StreamEvent::RunResumed { run_id: Some(id) }
                if Some(id) == run_id.as_ref()
                    && matches!(
                        pending,
                        Some(WorkContinueOutcome::Paused | WorkContinueOutcome::Waiting(_))
                    ) =>
            {
                pending = None;
                last_error = None;
                text_done_seen = false;
            }
            StreamEvent::TextDelta { content, .. } => {
                let Some(delta) = content.as_str().filter(|_| !text_done_seen) else {
                    continue;
                };
                text.push_str(delta);
            }
            StreamEvent::TextDone { full_text, .. } => {
                // Durable replay can supply or correct the whole answer.
                if let Some(content) = full_text.as_str() {
                    text = content.to_owned();
                    text_done_seen = true;
                }
            }
            StreamEvent::TurnComplete {
                assistant_text,
                raw,
                ..
            } if matches_root
                && requires_turn_complete
                && raw
                    .get("continuation_owner")
                    .and_then(serde_json::Value::as_str)
                    == Some("server") =>
            {
                let Some(receipt) = pending.take() else {
                    continue;
                };
                if let Some(answer) = assistant_text {
                    text.clone_from(answer);
                }
                break receipt;
            }
            StreamEvent::Error {
                message, raw, code, ..
            } if matches_root
                && (code.as_deref() == Some("stream_observation_interrupted")
                    || (pending.is_some() && raw["error_kind"] == "contract_violation")) =>
            {
                break WorkContinueOutcome::Unknown(message.clone());
            }
            StreamEvent::RunError { message, raw, .. }
            | StreamEvent::Error { message, raw, .. }
                if matches_root && pending.is_none() =>
            {
                if let Some(cause) = diagnostic(message, raw) {
                    last_error = Some(cause);
                }
            }
            _ => {}
        }
        progress(&event, &text);
        if let Some(terminal) =
            work_stream_terminal_outcome(&event, run_id.as_deref(), last_error.as_deref())
        {
            // Attachments replay from cursor zero. A later resume may
            // supersede a historical pause or wait in the same response.
            let needs_confirmation = match terminal {
                WorkContinueOutcome::Completed => true,
                WorkContinueOutcome::Paused => {
                    !requires_turn_complete || matches!(event, StreamEvent::RunFinished { .. })
                }
                WorkContinueOutcome::Waiting(_) => !requires_turn_complete,
                _ => false,
            };
            if !needs_confirmation {
                break terminal;
            }
            pending = Some(terminal);
        }
    };
    let outcome = match (outcome, pending) {
        (WorkContinueOutcome::Unknown(reason), Some(WorkContinueOutcome::Completed)) => {
            WorkContinueOutcome::Unknown(format!(
                "Execution completed, but response delivery is unconfirmed. Do not resubmit. {reason}"
            ))
        }
        (outcome, _) => outcome,
    };
    let outcome = match (outcome, last_error) {
        (WorkContinueOutcome::Unknown(reason), Some(cause)) if cause != reason => {
            WorkContinueOutcome::Unknown(format!("{cause}\n{reason}"))
        }
        (outcome, _) => outcome,
    };
    WorkReply {
        run_id,
        text,
        outcome,
    }
}
