//! Read the Server's existing Run after the original stream loses custody.
use std::time::Duration;

use astra_thin_client::{ThinClient, ThinClientError, sse::RunStreamFrame};
use astra_turn_core::chat_turn_sse_dispatch::{
    DurableRunTerminalStatus, durable_run_terminal_from_event, parse_user_intent_disposition,
};
use futures_util::StreamExt;
use serde_json::{Value, json};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

use super::{AppState, JsonWriter, TurnOutcome, write_notification};
use crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot;
use crate::cli::session::session_runtime::AdmittedAuth;

pub(super) struct Observation<'a> {
    pub thread_id: &'a str,
    pub action_id: &'a str,
    pub stop: &'a CancellationToken,
    pub state: &'a Mutex<AppState>,
    /// The caller has already observed this action being admitted. A
    /// temporarily missing Run must never cause another submission.
    pub admitted: bool,
}

impl Observation<'_> {
    async fn status(
        &self,
        writer: &JsonWriter,
        status: &str,
        message: Option<&str>,
    ) -> Result<(), String> {
        write_notification(writer, "turn/status", json!({
            "threadId":self.thread_id, "turnId":self.action_id, "status":status, "message":message,
        })).await
    }

    pub(super) async fn follow(
        self,
        api: &ThinClient,
        writer: &JsonWriter,
        owner: CliOwnerAuthSnapshot,
    ) -> Result<TurnOutcome, String> {
        let auth = AdmittedAuth::Owner(owner.clone());
        let mut bound_run = {
            let mut state = self.state.lock().await;
            state
                .active_turn
                .as_mut()
                .filter(|turn| turn.thread_id == self.thread_id && turn.turn_id == self.action_id)
                .and_then(|active| {
                    active
                        .guidance
                        .get_or_insert_with(|| super::guidance::RunGuidance {
                            run_id: None,
                            auth: auth.clone(),
                        })
                        .run_id
                        .clone()
                })
        };
        let api = api.clone().without_bearer_provider();
        let mut rejected = None;
        let mut cursor = 0;
        let mut announced_run = false;
        let mut answer = None;
        let mut usage = None;
        let mut paused = None;
        let mut stopping = false;
        let mut stop_confirmed = false;
        let mut last_status = None;
        let mut last_problem = None;
        // None means this item's preview has encountered markup whose final
        // interpretation requires the canonical output and tool facts.
        let mut preview = Some(String::new());
        const INITIAL_DELAY: Duration = Duration::from_millis(250);
        let mut delay = None;
        let mut misses = 0;

        loop {
            if misses >= (if stopping { 3 } else { 5 }) {
                return Ok(TurnOutcome::Deferred("observation_unavailable"));
            }
            // Back off only between attempts. Once the budget is exhausted,
            // report the deferred outcome immediately, including on auth misses.
            if let Some(delay) = &mut delay {
                wait(self.stop, stopping, delay).await;
            } else {
                delay = Some(INITIAL_DELAY);
            }
            misses += 1;
            stopping |= self.stop.is_cancelled();
            let status = if stopping { "stopping" } else { "reconnecting" };
            if last_status != Some(status) {
                self.status(writer, status, None).await?;
                last_status = Some(status);
            }
            let result = tokio::select! {
                _ = self.stop.cancelled(), if !stopping => continue,
                token = tokio::time::timeout(Duration::from_secs(10), auth.access_token(&api, rejected.as_deref())) => token,
            };
            let Some(token) = result.ok().flatten() else {
                self.problem(writer, &mut last_problem, "Sign in with the account that started this task to continue checking its status.").await?;
                continue;
            };

            if let Some(run_id) = bound_run.as_deref().filter(|_| stopping && !stop_confirmed) {
                let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
                match crate::cli::turn::turn_facade::cancel_exact_run_until_settled_with_deadline(
                    &api,
                    &token,
                    run_id,
                    Some(&owner),
                    deadline,
                )
                .await
                {
                    Ok(_) => stop_confirmed = true,
                    Err(error) => {
                        tracing::debug!(%run_id, %error, "stop remains unconfirmed");
                        self.problem(
                            writer,
                            &mut last_problem,
                            "The Server has not confirmed stop. The request is still pending.",
                        )
                        .await?;
                    }
                }
            }

            let mut events =
                Box::pin(api.observe_chat_action(self.action_id, self.thread_id, cursor, &token));
            let mut connected = false;
            let retry_stop = tokio::time::sleep(Duration::from_secs(3));
            tokio::pin!(retry_stop);
            loop {
                let idle = if connected {
                    Duration::from_secs(astra_services::runs::SSE_HEARTBEAT_INTERVAL_SECS * 3)
                } else {
                    // Includes the bounded Server read of the initial replay page.
                    Duration::from_secs(35)
                };
                let next = tokio::select! {
                    _ = self.stop.cancelled(), if !stopping => break,
                    _ = &mut retry_stop, if stopping && bound_run.is_some() && !stop_confirmed => break,
                    frame = tokio::time::timeout(idle, events.next()) => frame.ok().flatten(),
                };
                let event = match next {
                    Some(Ok(RunStreamFrame::Event(event))) => event,
                    Some(Ok(RunStreamFrame::End {
                        next_index: Some(end),
                    })) if connected && end >= cursor => {
                        if let Some(error) = paused.take()
                            && (!self.stop.is_cancelled() || stop_confirmed)
                        {
                            return self
                                .finish(
                                    writer,
                                    DurableRunTerminalStatus::Paused,
                                    cursor.checked_sub(1),
                                    error,
                                    answer,
                                    usage,
                                )
                                .await;
                        }
                        break;
                    }
                    Some(Err(ThinClientError::Api { status, .. })) => {
                        self.server_error(
                            writer,
                            status.as_u16(),
                            &token,
                            &mut rejected,
                            &mut last_problem,
                        )
                        .await?;
                        break;
                    }
                    Some(Err(ThinClientError::ResponseTooLarge { .. })) => {
                        self.problem(writer, &mut last_problem, "A Server event was too large to read. The task outcome is still unconfirmed.").await?;
                        break;
                    }
                    _ => break,
                };
                match event.get("type").and_then(Value::as_str) {
                    Some("error") => {
                        if !self.admitted
                            && bound_run.is_none()
                            && event["error_code"] == "chat_action_not_visible"
                        {
                            if !self.stop.is_cancelled() {
                                return Ok(TurnOutcome::Deferred("action_not_visible"));
                            }
                            if !stopping || !owner.is_current() {
                                break;
                            }
                            match api.stop_chat_action_before_admission(self.action_id, self.thread_id, &token).await {
                                Ok(receipt)
                                    if receipt.action_id == self.action_id && receipt.session_id == self.thread_id =>
                                {
                                    if receipt.stopped_before_admission {
                                        return Ok(TurnOutcome::stopped_before_admission(self.thread_id, true));
                                    }
                                }
                                Err(ThinClientError::Api { status, .. })
                                    if matches!(status.as_u16(), 401 | 403) =>
                                {
                                    self.server_error(writer, status.as_u16(), &token, &mut rejected, &mut last_problem)
                                        .await?;
                                }
                                _ => self.problem(
                                    writer,
                                    &mut last_problem,
                                    "The Server has not confirmed stop. The request is still pending.",
                                )
                                .await?,
                            }
                            break;
                        }
                        if let Some(status) = event["http_status"]
                            .as_u64()
                            .and_then(|status| u16::try_from(status).ok())
                        {
                            self.server_error(
                                writer,
                                status,
                                &token,
                                &mut rejected,
                                &mut last_problem,
                            )
                            .await?;
                        }
                        break;
                    }
                    Some("session_info") => {
                        let valid = event["run_id"]
                            .as_str()
                            .filter(|id| astra_thin_client::paths::is_safe_path_segment(id));
                        let Some(run_id) = valid.filter(|run_id| {
                            event["session_id"] == self.thread_id
                                && bound_run.as_deref().is_none_or(|bound| bound == *run_id)
                        }) else {
                            self.problem(
                                writer,
                                &mut last_problem,
                                "The Server did not confirm the original task identity.",
                            )
                            .await?;
                            break;
                        };
                        let newly_bound = bound_run.is_none();
                        if newly_bound {
                            bound_run = Some(run_id.to_owned());
                            super::guidance::bind_run(
                                self.state,
                                self.thread_id,
                                self.action_id,
                                run_id,
                            )
                            .await;
                        }
                        if !announced_run {
                            super::write_admitted(writer, self.thread_id, self.action_id).await?;
                            super::write_run_bound(writer, self.thread_id, self.action_id, run_id)
                                .await?;
                            announced_run = true;
                        }
                        if !connected && !stopping {
                            self.status(writer, "connected", None).await?;
                            last_status = Some("connected");
                        }
                        connected = true;
                        rejected = None;
                        last_problem = None;
                        if newly_bound && stopping {
                            // The observer supplied the identity for the first
                            // time. Send pending Stop before waiting for output.
                            break;
                        }
                        continue;
                    }
                    _ if !connected => continue,
                    _ => {}
                }

                if event
                    .get("run_id")
                    .and_then(Value::as_str)
                    .is_some_and(|id| Some(id) != bound_run.as_deref())
                {
                    continue;
                }
                let position = event["index"]
                    .as_u64()
                    .and_then(|index| u32::try_from(index).ok());
                if position.is_some_and(|position| position < cursor) {
                    continue;
                }
                match event.get("type").and_then(Value::as_str) {
                    Some("text_snapshot") => {
                        if let Some(text) = event["text"].as_str() {
                            preview = Some(String::new());
                            let text = preview_chunk(&mut preview, text);
                            write_notification(
                                writer,
                                "item/agentMessage/snapshot",
                                json!({"text":text, "turnId":self.action_id,
                                    "model_item_id":event["model_item_id"]}),
                            )
                            .await?;
                        }
                    }
                    Some("text_delta") if position.is_none() => {
                        if let Some(text) = event["content"].as_str() {
                            let text = preview_chunk(&mut preview, text);
                            if !text.is_empty() {
                                write_notification(
                                    writer,
                                    "item/agentMessage/delta",
                                    json!({"delta":text, "turnId":self.action_id,
                                        "model_item_id":event["model_item_id"]}),
                                )
                                .await?;
                            }
                        }
                    }
                    Some("text_done") if position.is_some() => {
                        answer = event["full_text"].as_str().map(str::to_owned);
                    }
                    Some("artifact_publication") if position.is_some() => {
                        if let Ok(publication) =
                            astra_turn_types::ArtifactPublicationV1::from_wire(&event)
                            && Some(publication.run_id.as_str()) == bound_run.as_deref()
                        {
                            write_notification(
                                writer,
                                "turn/artifactPublication",
                                publication.to_wire(),
                            )
                            .await?;
                        }
                    }
                    Some("tool_call_end") if position.is_some() => {
                        if let (Some(id), Some(tool), Some(status)) = (
                            event["call_id"].as_str(),
                            event["tool"].as_str(),
                            tool_outcome(&event),
                        ) {
                            write_notification(
                                writer,
                                "item/completed",
                                super::tool_completion_params(
                                    id,
                                    tool,
                                    &status,
                                    event["duration_ms"].as_u64(),
                                    Some(&event),
                                ),
                            )
                            .await?;
                        }
                    }
                    Some("user_intent_applied" | "user_intent_returned") if position.is_some() => {
                        let parsed = if event["run_id"].as_str() != bound_run.as_deref() {
                            Err(
                                "The Server sent guidance without the original Run identity. The outcome is unconfirmed.",
                            )
                        } else {
                            parse_user_intent_disposition(&event).map_err(|_| "The Server sent an invalid guidance outcome. The outcome is unconfirmed.")
                        };
                        match parsed {
                            Err(message) => {
                                self.problem(writer, &mut last_problem, message).await?
                            }
                            Ok((intent, status)) => {
                                use crate::cli::chat_stream::StreamEvent;
                                let disposition = match status {
                                    astra_turn_types::UserIntentStatus::Returned => {
                                        StreamEvent::UserIntentReturned {
                                            intent_id: intent.intent_id,
                                            delivery: intent.delivery,
                                            status,
                                            event_index: intent.event_index,
                                            content: intent.content,
                                        }
                                    }
                                    _ => StreamEvent::UserIntentApplied {
                                        intent_id: intent.intent_id,
                                        delivery: intent.delivery,
                                        status,
                                        event_index: intent.event_index,
                                        content: intent.content,
                                    },
                                };
                                super::guidance::forward_disposition(
                                    self.state,
                                    writer,
                                    self.thread_id,
                                    self.action_id,
                                    bound_run.as_deref(),
                                    disposition,
                                )
                                .await?;
                            }
                        }
                    }
                    Some("usage") if event["usage_scope"] == "run_total" => {
                        usage = event["input_tokens"]
                            .as_u64()
                            .zip(event["output_tokens"].as_u64());
                    }
                    Some("run_resumed") if position.is_some() => {
                        answer = None;
                        usage = None;
                        paused = None;
                        write_notification(
                            writer,
                            "turn/status",
                            json!({
                                "threadId":self.thread_id, "turnId":self.action_id,
                                "status":"resumed", "eventIndex":position,
                            }),
                        )
                        .await?;
                    }
                    Some("run_paused" | "run_interrupted") if position.is_some() => {
                        paused = Some(event["message"].as_str().map(str::to_owned));
                    }
                    Some("run_waiting")
                        if position.is_some() && event["execution_live"] == false =>
                    {
                        paused = Some(event["reason"].as_str().map(str::to_owned));
                    }
                    Some("run_finished") if position.is_some() => {
                        let Ok(Some(terminal)) = durable_run_terminal_from_event(&event) else {
                            break;
                        };
                        if Some(terminal.run_id.as_str()) != bound_run.as_deref() {
                            continue;
                        }
                        if terminal.status == DurableRunTerminalStatus::Paused {
                            if paused.is_none() {
                                paused = Some(terminal.error);
                            }
                        } else if let Some(generation) = terminal.owner_generation {
                            let confirmed = tools_confirmed(&event, &terminal.run_id, generation);
                            if let Some(wire) = &writer.1 {
                                wire.confirmed(confirmed);
                            }
                            if !confirmed {
                                super::warn_unconfirmed_tool_outcomes(writer, self.action_id).await;
                            }
                            return self
                                .finish(
                                    writer,
                                    terminal.status,
                                    position,
                                    terminal.error,
                                    answer,
                                    usage,
                                )
                                .await;
                        } else {
                            break;
                        }
                    }
                    _ => {}
                }
                if let Some(next) = position.and_then(|position| position.checked_add(1)) {
                    if next > cursor {
                        misses = 0;
                    }
                    cursor = next;
                    delay = Some(INITIAL_DELAY);
                }
            }
        }
    }

    async fn problem(
        &self,
        writer: &JsonWriter,
        previous: &mut Option<&'static str>,
        message: &'static str,
    ) -> Result<(), String> {
        if *previous != Some(message) {
            self.status(writer, "unconfirmed", Some(message)).await?;
            *previous = Some(message);
        }
        Ok(())
    }

    async fn server_error(
        &self,
        writer: &JsonWriter,
        status: u16,
        token: &str,
        rejected: &mut Option<String>,
        problem: &mut Option<&'static str>,
    ) -> Result<(), String> {
        match status {
            401 => *rejected = Some(token.to_owned()),
            403 => self.problem(writer, problem, "The Server denied access to the original task. Check your account and its access.").await?,
            404 => self.problem(writer, problem, "The original task is not visible yet. Its outcome is still unconfirmed.").await?,
            _ => {}
        }
        Ok(())
    }

    async fn finish(
        &self,
        writer: &JsonWriter,
        status: DurableRunTerminalStatus,
        event_index: Option<u32>,
        error: Option<String>,
        answer: Option<String>,
        usage: Option<(u64, u64)>,
    ) -> Result<TurnOutcome, String> {
        if let Err(error) = super::write_turn_output(writer, answer.as_deref(), usage).await {
            tracing::debug!(%error, "confirmed chat action output unavailable");
        }
        Ok(TurnOutcome::Terminal {
            thread_id: self.thread_id.to_owned(),
            status,
            event_index,
            error,
            refresh_thread: true,
        })
    }
}

fn preview_chunk(pending: &mut Option<String>, text: &str) -> String {
    let Some(buffer) = pending.as_mut() else {
        return String::new();
    };
    buffer.push_str(text);
    match crate::cli::stream::streaming_md::preview_markup_boundary(buffer) {
        Some((pos, true)) => {
            let visible = buffer[..pos].to_owned();
            *pending = None;
            visible
        }
        Some((pos, false)) => {
            let tail = buffer.split_off(pos);
            std::mem::replace(buffer, tail)
        }
        None => std::mem::take(buffer),
    }
}

fn tool_outcome(event: &Value) -> Option<String> {
    use crate::cli::stream::stream_render::{
        normalized_server_tool_completion_status, server_tool_completion_is_authoritative,
        server_tool_completion_output, server_tool_start_fields,
    };
    let tool = event["tool"].as_str()?;
    if event.get("executed").is_some_and(Value::is_null) {
        return Some("unknown".into());
    }
    if tool == "agent_fanout" {
        let (_, _, args) = server_tool_start_fields(event)?;
        // A result without the original control action cannot establish what
        // the group receipt means for this invocation.
        args["action"].as_str()?;
        let output = server_tool_completion_output(event);
        return server_tool_completion_is_authoritative(event, tool, &output)
            .ok()?
            .then(|| normalized_server_tool_completion_status(tool, &args, event, &output));
    }
    event["status"]
        .as_str()
        .filter(|status| !matches!(*status, "running" | "pending"))
        .or_else(|| {
            event["success"]
                .as_bool()
                .map(|success| if success { "completed" } else { "failed" })
        })
        .map(str::to_owned)
}

fn tools_confirmed(event: &Value, run_id: &str, generation: u64) -> bool {
    use astra_turn_types::tool_ledger_receipt::ToolLedgerReceipt;
    event
        .get("tool_ledger_receipt")
        .and_then(|value| serde_json::from_value::<ToolLedgerReceipt>(value.clone()).ok())
        .is_some_and(|receipt| {
            receipt.run_id == run_id
                && receipt.owner_generation == generation
                && receipt.is_complete()
                && receipt.result_classes.unknown == 0
                && receipt.result_classes.started_unknown == 0
        })
}

async fn wait(stop: &CancellationToken, stopping: bool, delay: &mut Duration) {
    tokio::select! {
        _ = stop.cancelled(), if !stopping => return,
        _ = tokio::time::sleep(crate::cli::edge_lifecycle::jitter(*delay)) => {}
    }
    *delay = (*delay * 2).min(Duration::from_secs(15));
}

#[cfg(test)]
mod tests {
    use super::preview_chunk;

    #[test]
    fn preview_holds_split_private_and_tool_markup_without_hiding_other_text() {
        for marker in [
            "<think>secret</think>",
            "<thinking>secret</thinking>",
            "<reflect>secret</reflect>",
            "<inner_monologue>secret</inner_monologue>",
            "<invoke name=\"shell\">secret</invoke>",
            "<tool_call>secret</tool_call>",
            "<parameter=command>secret",
            "<function=shell>secret",
            "<|DSML|tool_calls>secret",
            "<｜DSML｜tool_calls>secret",
        ] {
            let input = format!("visible {marker} trailing");
            let mut pending = Some(String::new());
            let visible: String = input
                .chars()
                .map(|ch| preview_chunk(&mut pending, &ch.to_string()))
                .collect();
            assert_eq!(visible, "visible ", "{marker}");
        }
        for input in ["x < 3", "<invoker> is ordinary", "<div>markup</div>"] {
            let mut pending = Some(String::new());
            let visible: String = input
                .chars()
                .map(|ch| preview_chunk(&mut pending, &ch.to_string()))
                .collect();
            assert_eq!(visible, input);
        }
    }
}
