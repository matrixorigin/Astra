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

pub(crate) fn work_stream_terminal_outcome(
    event: &StreamEvent,
    root_run_id: Option<&str>,
) -> Option<WorkContinueOutcome> {
    let root_lifecycle = match event {
        StreamEvent::RunFinished { .. }
        | StreamEvent::RunPaused { .. }
        | StreamEvent::RunWaiting { .. }
        | StreamEvent::RunCancelled { .. }
        | StreamEvent::RunInterrupted { .. } => match root_run_id {
            Some(root) => {
                stream_event_run_id(event).is_some_and(|event_run_id| event_run_id == root)
            }
            None => false,
        },
        // Diagnostics do not settle an admitted Work. A definitive rejection
        // before its root is known still closes the request normally.
        StreamEvent::Error {
            retryable: false,
            code,
            ..
        } => {
            (root_run_id.is_none() || code.as_deref() == Some("stream_observation_interrupted"))
                && root_run_id
                    .is_none_or(|root| stream_event_run_id(event).is_none_or(|id| id == root))
        }
        StreamEvent::TurnComplete { .. } | StreamEvent::Done { .. } => false,
        _ => false,
    };
    if !root_lifecycle {
        return None;
    }
    match event {
        StreamEvent::Error {
            message,
            code,
            retryable: false,
            ..
        } => Some(
            if code.as_deref() == Some("stream_observation_interrupted") {
                WorkContinueOutcome::Unknown(message.clone())
            } else {
                WorkContinueOutcome::Failed(match code {
                    Some(code) if !code.trim().is_empty() => format!("{message} ({code})"),
                    _ => message.clone(),
                })
            },
        ),
        StreamEvent::RunFinished {
            owner_generation: None,
            ..
        } => None,
        StreamEvent::RunFinished {
            status: Some(status),
            error,
            ..
        } => Some(match status.as_str() {
            "completed" if error.is_none() => WorkContinueOutcome::Completed,
            "completed" => WorkContinueOutcome::Failed(
                error
                    .clone()
                    .unwrap_or_else(|| "Work reported completion with an error".to_string()),
            ),
            "delegated" => WorkContinueOutcome::Waiting("Execution was delegated".to_owned()),
            "paused" => WorkContinueOutcome::Paused,
            "cancelled" => WorkContinueOutcome::Cancelled,
            status => WorkContinueOutcome::Failed(
                error
                    .clone()
                    .unwrap_or_else(|| format!("Work run ended with status `{status}`")),
            ),
        }),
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
    let mut outcome = None;
    let mut run_id = None;
    let mut text_done_seen = false;
    loop {
        let Some(event) = futures_util::StreamExt::next(&mut stream).await else {
            if matches!(
                outcome,
                Some(WorkContinueOutcome::Completed | WorkContinueOutcome::Paused)
            ) {
                outcome = Some(WorkContinueOutcome::Unknown(
                    "The run ended, but its final response projection was not confirmed.".into(),
                ));
            }
            break;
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
                outcome = Some(match (outcome, interrupted) {
                    (
                        Some(WorkContinueOutcome::Unknown(cause)),
                        WorkContinueOutcome::Unknown(observation),
                    ) => WorkContinueOutcome::Unknown(format!("{cause}\n{observation}")),
                    (_, outcome) => outcome,
                });
                break;
            }
        };
        if run_id.is_none()
            && let StreamEvent::Other { event_type, raw } = &event
            && event_type == "work_turn_started"
        {
            run_id = raw
                .get("run_id")
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned);
        }
        let matches_root = run_id
            .as_deref()
            .is_none_or(|root| stream_event_run_id(&event).is_none_or(|id| id == root));
        let pending_projection = matches!(
            outcome,
            Some(WorkContinueOutcome::Completed | WorkContinueOutcome::Paused)
        );
        match &event {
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
                && pending_projection
                && raw
                    .get("continuation_owner")
                    .and_then(serde_json::Value::as_str)
                    == Some("server") =>
            {
                if let Some(answer) = assistant_text {
                    text.clone_from(answer);
                }
                break;
            }
            StreamEvent::Error { message, raw, .. }
                if matches_root
                    && pending_projection
                    && raw.get("error_kind").and_then(serde_json::Value::as_str)
                        == Some("contract_violation") =>
            {
                outcome = Some(WorkContinueOutcome::Unknown(message.clone()));
                break;
            }
            StreamEvent::RunError { message, .. } | StreamEvent::Error { message, .. }
                if matches_root && outcome.is_none() =>
            {
                outcome = Some(WorkContinueOutcome::Unknown(message.clone()));
            }
            _ => {}
        }
        progress(&event, &text);
        if let Some(terminal) = work_stream_terminal_outcome(&event, run_id.as_deref()) {
            let awaiting_projection =
                matches!(&event, StreamEvent::RunFinished { index: None, .. })
                    && matches!(
                        terminal,
                        WorkContinueOutcome::Completed | WorkContinueOutcome::Paused
                    );
            outcome = Some(match (outcome, terminal) {
                (
                    Some(WorkContinueOutcome::Unknown(cause)),
                    WorkContinueOutcome::Unknown(observation),
                ) if cause != observation => {
                    WorkContinueOutcome::Unknown(format!("{cause}\n{observation}"))
                }
                (_, terminal) => terminal,
            });
            if !awaiting_projection {
                break;
            }
        }
    }

    let outcome = outcome.unwrap_or_else(|| {
        WorkContinueOutcome::Unknown("Work response ended before completion".to_string())
    });
    WorkReply {
        run_id,
        text,
        outcome,
    }
}
