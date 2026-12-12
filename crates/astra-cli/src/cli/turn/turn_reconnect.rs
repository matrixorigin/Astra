//! Observe an already admitted interactive Run. This lane has no tool executor.
use std::{
    collections::{HashMap, HashSet},
    time::Duration,
};

use astra_server_types::{SessionRunLifecycleStatus, SessionRunTreeSnapshot};
use astra_thin_client::{ThinClient, ThinClientError, sse::RunStreamFrame};
use astra_turn_core::chat_turn_sse_dispatch::{
    ChatTurnSseAccum, DurableRunTerminal, DurableRunTerminalStatus, SseRenderEffect,
    dispatch_chat_turn_sse_event_block, durable_run_terminal_from_event,
};
use futures_util::StreamExt;

use super::turn_settlement::TurnDispatch;
use super::turn_stream_runner::TurnAttempt;
use crate::cli::chat_stream::StreamEvent;
use crate::cli::session::{
    session_continuation, session_restore_client, session_runtime::AdmittedAuth,
    session_state::SessionState,
};
use crate::cli::stream::stream_render::{
    agent_control_action, agent_control_label, agent_id_from_args, agent_id_from_output,
    normalized_server_tool_completion_status, server_tool_completion_output,
    server_tool_start_fields,
};

use astra_turn_types::{ArtifactPublicationResult, ArtifactPublicationV1, CanonicalTokenUsage};

struct ReplayedUsage {
    counts: CanonicalTokenUsage,
    qualified: Option<CanonicalTokenUsage>,
}

struct RecoveredRun {
    terminal: DurableRunTerminal,
    answer: Option<String>,
    model_item_id: Option<String>,
    ledger: Option<astra_turn_types::tool_ledger_receipt::ToolLedgerReceipt>,
    usage: Option<ReplayedUsage>,
}

#[derive(Default)]
struct ReconnectProjection<'a> {
    tx: Option<&'a tokio::sync::mpsc::Sender<StreamEvent>>,
    accum: ChatTurnSseAccum,
    last_display_index: Option<u32>,
    unindexed_warnings: HashSet<String>,
    explain_requested: bool,
    publication: Option<ArtifactPublicationV1>,
    // Retain an authoritative terminal even if the caller stops observing
    // while we are still waiting for the report publication.
    pending_explain: Option<(tokio::time::Instant, RecoveredRun)>,
    stop_hint: String,
}

impl ReconnectProjection<'_> {
    async fn send(&self, event: StreamEvent) -> Result<(), String> {
        if let Some(tx) = self.tx {
            tokio::time::timeout(Duration::from_secs(2), tx.send(event))
                .await
                .ok()
                .and_then(Result::ok)
                .ok_or("The terminal could not display the reconnected task. Use /resume to inspect it.")?;
        }
        Ok(())
    }

    async fn apply_read_only(
        &mut self,
        event: &serde_json::Value,
        indexed: bool,
    ) -> Result<(), String> {
        // Only pass presentation facts to the shared SSE parser. Tool and
        // interaction work must never reach an executor from replay.
        let effects = dispatch_chat_turn_sse_event_block(
            &format!("data: {event}\n\n"),
            &mut self.accum,
            &mut Vec::new(),
        );
        for effect in effects {
            match effect {
                SseRenderEffect::SystemWarning(message) => {
                    if indexed || self.unindexed_warnings.insert(message.clone()) {
                        self.send(StreamEvent::SystemWarning(message)).await?;
                    }
                }
                SseRenderEffect::GuidanceDisposition { intent, status } => {
                    if let Some(event) =
                        crate::cli::stream::stream_render::guidance_disposition_event(
                            intent, status,
                        )
                    {
                        self.send(event).await?;
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }

    fn publication_for(&self, terminal: &DurableRunTerminal) -> Option<&ArtifactPublicationV1> {
        self.publication.as_ref().filter(|fact| {
            terminal.run_id == fact.run_id
                && terminal.owner_generation == Some(fact.execution_owner_generation)
        })
    }

    fn take_pending_run(&mut self) -> Option<RecoveredRun> {
        self.pending_explain.take().map(|(_, run)| run)
    }

    fn take_pending_run_if_ready(&mut self) -> Option<RecoveredRun> {
        let now = tokio::time::Instant::now();
        let ready = self
            .pending_explain
            .as_ref()
            .is_some_and(|(deadline, run)| {
                *deadline <= now || self.publication_for(&run.terminal).is_some()
            });
        if ready { self.take_pending_run() } else { None }
    }

    async fn finish_explain(
        &mut self,
        terminal: Option<&DurableRunTerminal>,
    ) -> Result<(), String> {
        if !self.explain_requested {
            return Ok(());
        }
        let publication = terminal
            .and_then(|terminal| self.publication_for(terminal))
            .cloned();
        let published = publication.as_ref().is_some_and(|fact| {
            fact.recorded && matches!(fact.result, ArtifactPublicationResult::Published { .. })
        });
        let events = std::mem::take(&mut self.accum.explain_analyze_events);
        let snapshot = match terminal {
            Some(terminal)
                if published && !self.accum.explain_analyze_degraded && !events.is_empty() =>
            {
                StreamEvent::ExplainAnalyzeRecovery {
                    run_id: terminal.run_id.clone(),
                    events,
                    complete: true,
                }
            }
            _ => StreamEvent::ExplainAnalyzeSnapshot {
                events,
                delivery_degraded: true,
            },
        };
        self.send(snapshot).await?;
        if let Some(publication) = publication {
            self.send(StreamEvent::ArtifactPublication(publication))
                .await?;
        } else if terminal.is_some() {
            self.send(StreamEvent::SystemWarning(
                "Astra could not confirm the Explain Analyze report after reconnecting. Use /explain to check for the saved report.".into(),
            )).await?;
        }
        Ok(())
    }
}

fn check_http_status(
    status: u16,
    token: &str,
    rejected: &mut Option<String>,
) -> Result<(), String> {
    // Refresh once per rejected bearer. Keeping the last token allows a later
    // rotation to be rejected and refreshed without retrying the same token.
    if status == 401 && rejected.as_deref() != Some(token) {
        *rejected = Some(token.to_owned());
        Ok(())
    } else if matches!(status, 408 | 429 | 500..=599) {
        Ok(())
    } else {
        Err(format!(
            "The Server cannot reopen this task (HTTP {status}). Use /session status for its current state."
        ))
    }
}

const DESCENDANT_STATE_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_OBSERVATION_TIME: Duration = Duration::from_secs(10 * 60);
// The Server's live attachment waits up to five seconds for publication.
const EXPLAIN_RECONNECT_GRACE: Duration = Duration::from_secs(10);

pub(super) fn reconnectable(failure: &crate::TurnFailure, session: &str) -> bool {
    failure.is_clean_internal_stream_detach()
        && matches!(
            failure.partial.failure_kind,
            Some(astra_core::ErrorKind::StreamTransport | astra_core::ErrorKind::StreamIdle)
        )
        && failure.partial.session_id.as_deref() == Some(session)
        && failure.partial.run_id.as_deref().is_some_and(|run| {
            failure
                .partial
                .remote_cancel_run_id
                .as_deref()
                .is_none_or(|id| id == run)
        })
}

fn waiting_action(waiting_for: Option<&str>) -> Option<&'static str> {
    match waiting_for? {
        "tool_approval" => Some("your approval"),
        "user_input" => Some("your answer"),
        "provider_interaction" => Some("your response to a provider request"),
        _ => None,
    }
}

fn interaction_wait_kind(event: &serde_json::Value) -> Option<&str> {
    match event["type"].as_str()? {
        "approval_required" | "approval_batch_required" => Some("tool_approval"),
        "user_prompt_required" => Some("user_input"),
        "provider_interaction_required" => Some("provider_interaction"),
        "run_waiting" if waiting_action(event["waiting_for"].as_str()).is_some() => {
            event["waiting_for"].as_str()
        }
        _ => None,
    }
}

fn waiting_descendant(tree: &SessionRunTreeSnapshot, root_id: &str) -> Option<&'static str> {
    if tree
        .runs
        .iter()
        .any(|node| node.run_id == root_id && node.status.is_terminal())
    {
        return None;
    }
    tree.runs
        .iter()
        .filter(|node| {
            node.run_id != root_id
                && node.root_run_id.as_deref() == Some(root_id)
                && node.status == SessionRunLifecycleStatus::Waiting
        })
        .find_map(|node| waiting_action(node.waiting_for.as_deref()))
}

async fn reconcile_descendant_waits(
    api: &ThinClient,
    token: &str,
    session_id: &str,
    run_id: &str,
    stop_hint: &str,
) -> Result<bool, String> {
    let Ok(Ok(tree)) = tokio::time::timeout(
        DESCENDANT_STATE_TIMEOUT,
        api.get_session_run_tree(Some(token), session_id, 200),
    )
    .await
    else {
        return Ok(false);
    };
    if tree.session_id != session_id {
        return Err("The Server returned a different session while checking child tasks.".into());
    }
    if let Some(action) = waiting_descendant(&tree, run_id) {
        return Err(format!("A child task is waiting for {action}. {stop_hint}"));
    }
    Ok(!tree.truncated)
}

fn unconfirmed_tool_hint(projection: &ReconnectProjection<'_>) -> String {
    format!(
        "A local tool result could not be confirmed after reconnecting. The session may still be waiting for it. {}",
        projection.stop_hint,
    )
}

async fn retry_after_disconnect(delay: &mut Duration) {
    tokio::time::sleep(crate::cli::edge_lifecycle::jitter(*delay)).await;
    *delay = (*delay * 2).min(Duration::from_secs(5));
}

async fn retry_before_report_deadline(delay: &mut Duration, projection: &ReconnectProjection<'_>) {
    if let Some((deadline, _)) = projection.pending_explain.as_ref() {
        let _ = tokio::time::timeout_at(*deadline, retry_after_disconnect(delay)).await;
    } else {
        retry_after_disconnect(delay).await;
    }
}

fn commit_root_cursor(cursor: &mut u32, delay: &mut Duration, index: u32) -> Result<(), String> {
    *cursor = index
        .checked_add(1)
        .ok_or_else(|| "The task event cursor overflowed.".to_owned())?;
    *delay = Duration::from_millis(250);
    Ok(())
}

fn recovered_tool_completion_events(event: &serde_json::Value) -> Vec<StreamEvent> {
    let Some((Some(tool_use_id), name, args)) = server_tool_start_fields(event) else {
        return Vec::new();
    };
    let output = server_tool_completion_output(event);
    let status = normalized_server_tool_completion_status(&name, &args, event, &output);
    let duration_ms = event
        .get("duration_ms")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(0);
    let description = name.clone();
    let parent_tool_use_id = event
        .get("parent_tool_use_id")
        .and_then(serde_json::Value::as_str)
        .map(ToString::to_string);
    let mut recovered = Vec::with_capacity(2);

    if parent_tool_use_id.is_none()
        && name == "agent"
        && let Some(action) = agent_control_action(&args)
    {
        recovered.push(StreamEvent::AgentControlCompleted {
            action: action.to_string(),
            label: agent_control_label(&args, description.clone()),
            status: status.clone(),
            duration_ms,
            output: Some(output.clone()),
            tool_use_id: tool_use_id.clone(),
            agent_id: agent_id_from_output(&output).or_else(|| agent_id_from_args(&args)),
        });
    }

    recovered.push(StreamEvent::ToolCompleted {
        name,
        description,
        status,
        duration_ms,
        output_summary: None,
        output: Some(output),
        tool_use_id,
        parent_tool_use_id,
        server_terminal: None,
    });
    recovered
}

async fn observe(
    api: &ThinClient,
    session_id: &str,
    run_id: &str,
    auth: &AdmittedAuth,
    projection: &mut ReconnectProjection<'_>,
) -> Result<RecoveredRun, String> {
    projection.accum.run_id = Some(run_id.to_owned());
    let api = api.clone().without_bearer_provider();
    let mut cursor = 0;
    let mut answer = None;
    let mut model_item_id = None;
    let mut rejected = None;
    let mut delay = Duration::from_millis(250);
    let mut paused = false;
    let mut usage = None;
    let mut checked_interactions_through = 0;
    let mut pending_tools = HashMap::<String, HashSet<String>>::new();
    loop {
        if let Some(run) = projection.take_pending_run_if_ready() {
            return Ok(run);
        }
        let token_timeout =
            projection
                .pending_explain
                .as_ref()
                .map_or(Duration::from_secs(30), |(deadline, _)| {
                    Duration::from_secs(30)
                        .min(deadline.saturating_duration_since(tokio::time::Instant::now()))
                });
        let token = match tokio::time::timeout(
            token_timeout,
            auth.access_token_result(&api, rejected.as_deref()),
        )
        .await
        {
            Ok(Ok(token)) => token,
            Ok(Err(error)) if error.is_transient() => {
                retry_before_report_deadline(&mut delay, projection).await;
                continue;
            }
            Err(_) if projection.pending_explain.is_some() => {
                return Ok(projection
                    .take_pending_run()
                    .expect("pending Explain retains the confirmed terminal"));
            }
            Err(_) if matches!(tokio::time::timeout(Duration::from_secs(1), auth.can_retry_after_timeout()).await, Ok(true)) => {
                retry_before_report_deadline(&mut delay, projection).await;
                continue;
            }
            Err(_) => return Err("Could not confirm sign-in for the original task. Use /session status after checking your connection.".into()),
            Ok(Err(error)) => {
                if let Some(run) = projection.take_pending_run() {
                    return Ok(run);
                }
                return Err(error.user_warning().trim().to_owned());
            }
        };
        let starting_cursor = cursor;
        let mut stream = Box::pin(api.observe_run(run_id, cursor, &token));
        let mut connected = false;
        let mut idle_deadline = tokio::time::Instant::now() + Duration::from_secs(45);
        loop {
            let wait = projection
                .pending_explain
                .as_ref()
                .map_or(Duration::from_secs(45), |(deadline, _)| {
                    deadline.saturating_duration_since(tokio::time::Instant::now())
                });
            if wait.is_zero() {
                break;
            }
            let (frame, timed_out) = if connected && projection.pending_explain.is_none() {
                match tokio::time::timeout_at(idle_deadline, stream.next()).await {
                    Ok(frame) => (frame, false),
                    Err(_) => (None, true),
                }
            } else {
                match tokio::time::timeout(wait, stream.next()).await {
                    Ok(frame) => (frame, false),
                    Err(_) => (None, true),
                }
            };
            let Some(frame) = frame else {
                if timed_out
                    && connected
                    && projection.pending_explain.is_none()
                    && pending_tools.values().any(|requests| !requests.is_empty())
                {
                    return Err(unconfirmed_tool_hint(projection));
                }
                // EOF only ends this attachment. Keep the durable tool request and
                // committed cursor for a read-only reattachment of the same run.
                break;
            };
            idle_deadline = tokio::time::Instant::now() + Duration::from_secs(45);
            let event = match frame {
                Ok(RunStreamFrame::Event(event)) => event,
                Ok(RunStreamFrame::End {
                    next_index: Some(end),
                }) if projection.pending_explain.is_none()
                    && connected
                    && paused
                    && end >= cursor =>
                {
                    return Err(
                        "The original task is waiting. Open /session status for its next action."
                            .into(),
                    );
                }
                Ok(RunStreamFrame::End { .. }) | Err(ThinClientError::Http(_)) => break,
                Err(ThinClientError::Api { status, .. }) => {
                    if let Err(error) = check_http_status(status.as_u16(), &token, &mut rejected) {
                        if let Some(run) = projection.take_pending_run() {
                            return Ok(run);
                        }
                        return Err(error);
                    }
                    break;
                }
                Err(_) if projection.pending_explain.is_some() => break,
                Err(_) => {
                    return Err("The Server returned an unreadable task observation. Use /session status for the original task.".into());
                }
            };
            let kind = event["type"].as_str();
            if kind == Some("session_info") {
                if event["session_id"] != session_id || event["run_id"] != run_id {
                    return Err("The Server returned a different task while reconnecting.".into());
                }
                if !connected {
                    let tree_complete = reconcile_descendant_waits(
                        &api,
                        &token,
                        session_id,
                        run_id,
                        &projection.stop_hint,
                    )
                    .await?;
                    if !tree_complete {
                        tracing::debug!(
                            session_id,
                            run_id,
                            "child task snapshot unavailable or truncated; relying on observed interactions"
                        );
                    }
                    connected = true;
                }
                continue;
            }
            let event_run = event["run_id"].as_str();
            let child_event = event_run.is_some_and(|id| id != run_id);
            if kind == Some("error") && !child_event {
                let status = event["http_status"]
                    .as_u64()
                    .and_then(|n| u16::try_from(n).ok());
                if status == Some(401) {
                    if let Err(error) = check_http_status(401, &token, &mut rejected) {
                        if let Some(run) = projection.take_pending_run() {
                            return Ok(run);
                        }
                        return Err(error);
                    }
                    break;
                }
                if projection.pending_explain.is_some() {
                    break;
                }
                if event["code"] == "stream_observation_interrupted"
                    && event["error_kind"] == "stream_transport"
                    && status.is_none()
                    && event["run_id"] == run_id
                {
                    let diagnostic = astra_logging::redact_known_secret_patterns(
                        event["message"].as_str().unwrap_or_default(),
                    );
                    tracing::warn!(
                        run_id,
                        code = "stream_observation_interrupted",
                        diagnostic = ?diagnostic.chars().take(512).collect::<String>(),
                        "retrying interrupted task observation"
                    );
                    break;
                }
                let status = status.ok_or(
                    "The Server could not reopen this task. Use /session status for details.",
                )?;
                check_http_status(status, &token, &mut rejected)?;
                break;
            }
            if !connected {
                return Err("The Server did not confirm the original task identity.".into());
            }
            if !child_event
                && event["session_id"]
                    .as_str()
                    .is_some_and(|id| id != session_id)
            {
                return Err("The Server returned an event for a different session.".into());
            }
            // The server projects the final run total just before the indexed receipt.
            // It shares the receipt's replay position and can be delivered again.
            if kind == Some("usage") && !child_event && event["usage_scope"] == "run_total" {
                let counts = if event.get("qualified_usage").is_some_and(|v| v.is_null()) {
                    CanonicalTokenUsage::new(None, None, None, None)?
                } else {
                    CanonicalTokenUsage::from_json(&event)?
                };
                let qualified = event
                    .get("qualified_usage")
                    .filter(|v| !v.is_null())
                    .map(CanonicalTokenUsage::from_json)
                    .transpose()?;
                usage = Some(ReplayedUsage { counts, qualified });
                continue;
            }
            let index = event["index"].as_u64().and_then(|i| u32::try_from(i).ok());
            if !child_event && index.is_some_and(|index| index < cursor) {
                continue;
            }
            // Child interactions can arrive without a root cursor. The
            // authenticated root attachment establishes their ancestry, but
            // we still verify the current wait before recommending action.
            if projection.pending_explain.is_none()
                && let (Some(request_run), Some(expected_wait)) =
                    (event_run, interaction_wait_kind(&event))
                && (child_event || index.is_none_or(|index| index >= checked_interactions_through))
            {
                let status = match tokio::time::timeout(
                    Duration::from_secs(30),
                    api.get_run(Some(&token), request_run),
                )
                .await
                {
                    Ok(Ok(status)) => status,
                    Ok(Err(ThinClientError::Api { status, .. }))
                        if child_event && status.as_u16() == 404 =>
                    {
                        continue;
                    }
                    Ok(Err(ThinClientError::Api { status, .. })) if !child_event => {
                        check_http_status(status.as_u16(), &token, &mut rejected)?;
                        break;
                    }
                    Err(_) | Ok(Err(ThinClientError::Http(_))) if !child_event => break,
                    _ => {
                        return Err(format!(
                            "A task requested your input, but Astra could not confirm its current state. {}",
                            projection.stop_hint
                        ));
                    }
                };
                let expected_session = if child_event {
                    event["session_id"].as_str()
                } else {
                    Some(session_id)
                };
                if status["run_id"] != request_run
                    || status["session_id"].as_str().is_none_or(|actual| {
                        expected_session.is_some_and(|expected| actual != expected)
                    })
                {
                    return Err("The Server returned a different task while checking its pending interaction.".into());
                }
                rejected = None;
                if status["status"] == "waiting"
                    && status["waiting_for"] == expected_wait
                    && let Some(action) = waiting_action(status["waiting_for"].as_str())
                {
                    let task = if child_event {
                        "A child task"
                    } else {
                        "The original task"
                    };
                    return Err(format!(
                        "{task} is waiting for {action}. {}",
                        projection.stop_hint
                    ));
                }
                if !child_event {
                    checked_interactions_through = status["events_count"]
                        .as_u64()
                        .and_then(|n| u32::try_from(n).ok())
                        .unwrap_or(0);
                }
            }
            match kind {
                Some("tool_request") if projection.pending_explain.is_none() => {
                    if let (Some(owner), Some(request_id)) =
                        (event_run, event["request_id"].as_str())
                        && !request_id.is_empty()
                    {
                        pending_tools
                            .entry(owner.to_owned())
                            .or_default()
                            .insert(request_id.to_owned());
                    }
                }
                Some("tool_call_end") => {
                    // A root replay can omit run_id on the result envelope.
                    // Live descendant events carry an explicit owner.
                    if let Some(requests) = pending_tools.get_mut(event_run.unwrap_or(run_id))
                        && let Some(call_id) = event["call_id"].as_str()
                    {
                        requests.remove(call_id);
                    }
                    if !child_event {
                        for completion in recovered_tool_completion_events(&event) {
                            projection.send(completion).await?;
                        }
                    }
                }
                Some("run_finished" | "run_resumed") => {
                    if let Some(owner) = event_run {
                        pending_tools.remove(owner);
                    }
                }
                _ => {}
            }
            if child_event {
                continue;
            }
            match kind {
                Some("warning" | "user_intent_applied" | "user_intent_returned") => {
                    if matches!(auth, AdmittedAuth::Owner(owner) if !owner.is_current()) {
                        return Err("The account changed while reconnecting.".into());
                    }
                    // A confirmed Stop can race a completed Run and open a
                    // fresh observation from zero. Keep UI delivery idempotent.
                    if index.is_none_or(|index| {
                        projection
                            .last_display_index
                            .is_none_or(|last| index > last)
                    }) {
                        if let Err(error) =
                            projection.apply_read_only(&event, index.is_some()).await
                        {
                            if projection.pending_explain.is_some() {
                                break;
                            }
                            return Err(error);
                        }
                        if index.is_some() {
                            projection.last_display_index = index;
                        }
                    }
                }
                Some("explain_analyze" | "stream_gap") if projection.explain_requested => {
                    projection.apply_read_only(&event, index.is_some()).await?;
                }
                Some("artifact_publication") if projection.explain_requested => {
                    if let Ok(fact) = ArtifactPublicationV1::from_wire(&event)
                        && fact.run_id == run_id
                    {
                        projection.publication = Some(fact);
                        if projection.pending_explain.as_ref().is_some_and(|(_, run)| {
                            projection.publication_for(&run.terminal).is_some()
                        }) {
                            break;
                        }
                    }
                }
                _ => {}
            }
            if event_run != Some(run_id) || index.is_none() || projection.pending_explain.is_some()
            {
                if let Some(index) = index {
                    commit_root_cursor(&mut cursor, &mut delay, index)?;
                }
                continue;
            }
            match kind {
                Some("run_resumed") => {
                    answer = None;
                    model_item_id = None;
                    paused = false;
                    usage = None;
                    projection.publication = None;
                    projection.accum.explain_analyze_events.clear();
                    projection.accum.explain_analyze_event_index.clear();
                }
                Some("text_done") => {
                    answer = event["full_text"].as_str().map(str::to_owned);
                    model_item_id = event["model_item_id"].as_str().map(str::to_owned);
                }
                Some("run_finished") => {
                    let outcome = durable_run_terminal_from_event(&event)?
                        .ok_or("The Server did not confirm the task outcome.")?;
                    if outcome.status == DurableRunTerminalStatus::Paused {
                        paused = true;
                        let index =
                            index.ok_or("The Server returned an unindexed task terminal.")?;
                        commit_root_cursor(&mut cursor, &mut delay, index)?;
                        continue;
                    }
                    if outcome.owner_generation.is_none() {
                        return Err("The Server did not confirm the task owner.".into());
                    }
                    let ledger = serde_json::from_value(event["tool_ledger_receipt"].clone()).ok();
                    let run = RecoveredRun {
                        terminal: outcome,
                        answer: answer.take(),
                        model_item_id: model_item_id.take(),
                        ledger,
                        usage: usage.take(),
                    };
                    if !projection.explain_requested
                        || projection.publication_for(&run.terminal).is_some()
                    {
                        return Ok(run);
                    }
                    projection.pending_explain =
                        Some((tokio::time::Instant::now() + EXPLAIN_RECONNECT_GRACE, run));
                }
                Some("run_paused" | "run_interrupted") => paused = true,
                Some("run_waiting") if event["execution_live"] == false => paused = true,
                _ => {}
            }
            if let Some(index) = index {
                commit_root_cursor(&mut cursor, &mut delay, index)?;
            }
        }
        // An EOF after the terminal is not publication proof. Reattach until the
        // matching report arrives or the bounded grace period expires.
        let pending_report_deadline = projection
            .pending_explain
            .as_ref()
            .map(|(deadline, _)| *deadline);
        let pending_report_ready = projection
            .pending_explain
            .as_ref()
            .is_some_and(|(_, run)| projection.publication_for(&run.terminal).is_some());
        let now = tokio::time::Instant::now();
        if pending_report_ready || pending_report_deadline.is_some_and(|deadline| deadline <= now) {
            return projection.take_pending_run().ok_or_else(|| {
                "The confirmed task result was lost while waiting for its report.".into()
            });
        }
        if let Some(deadline) = pending_report_deadline {
            let _ = tokio::time::timeout_at(deadline, retry_after_disconnect(&mut delay)).await;
            continue;
        }
        if cursor > starting_cursor {
            continue;
        }
        retry_after_disconnect(&mut delay).await;
    }
}

fn stop_interaction_hint(api: &ThinClient, profile: Option<&str>, session_id: &str) -> String {
    use crate::cli::stream::streaming_types::session_cancel_and_resume_commands;
    let (cli, needs_endpoint) = crate::cli::cli_config::cli_utils::recovery_cli(api, profile);
    let Some((cancel, resume)) = session_cancel_and_resume_commands(&cli, Some(session_id)) else {
        return "Open /sessions to find the original session.".into();
    };
    let endpoint = if needs_endpoint {
        "Set ASTRA_API_URL to the current Server URL before running these commands. "
    } else {
        ""
    };
    format!(
        "{endpoint}To stop outstanding work in this session, run {cancel}. Then use {resume} to continue."
    )
}

pub(super) async fn recover_interactive_attempt(
    state: &mut SessionState,
    dispatch: &mut TurnDispatch<'_, '_>,
    attempt: TurnAttempt,
) -> TurnAttempt {
    let TurnAttempt::Completed(mut result) = attempt else {
        return attempt;
    };
    let Err(failure) = result.as_mut() else {
        return TurnAttempt::Completed(result);
    };
    let (Some(stop), Some(run_id)) = (
        state.tui_cancel_token.as_ref(),
        failure.partial.run_id.as_deref(),
    ) else {
        return TurnAttempt::Completed(result);
    };
    if !reconnectable(failure, dispatch.session_id)
        || state.session_id.as_deref() != Some(dispatch.session_id)
        || !dispatch.ctx.permits_admission(state)
    {
        return TurnAttempt::Completed(result);
    }
    let api = dispatch.ctx.api;
    let auth = AdmittedAuth::new(dispatch.token, dispatch.auth_owner.cloned());
    let stream_events = state.tui_stream_event_tx.clone();
    let mut projection = ReconnectProjection {
        tx: stream_events.as_ref(),
        explain_requested: state.explain != crate::ExplainMode::Off,
        stop_hint: stop_interaction_hint(api, dispatch.ctx.profile, dispatch.session_id),
        ..Default::default()
    };
    let stop_observation_timeout = super::turn_retry::ATTACHMENT_RECOVERY_TIMEOUT
        + if projection.explain_requested {
            EXPLAIN_RECONNECT_GRACE
        } else {
            Duration::ZERO
        };
    dispatch
        .ui
        .show_status("Connection interrupted. Reconnecting to the original task…");
    let recovered = tokio::select! {
        biased;
        _ = stop.cancelled() => {
            if let Some(run) = projection.take_pending_run() {
                Ok(run)
            } else {
                let deadline = tokio::time::Instant::now() + crate::cli::stream::streaming_types::INTERACTIVE_CANCEL_TIMEOUT;
                match super::turn_facade::cancel_exact_run_settlement(api, dispatch.token, run_id, dispatch.auth_owner, deadline).await {
                Ok(receipt) if receipt.status == Some(DurableRunTerminalStatus::Cancelled) => {
                    failure.partial.remote_cancel_required = false;
                    failure.partial.cancel_context_not_saved = Some(receipt.context_not_saved);
                    failure.partial.failure_kind = Some(astra_core::ErrorKind::Cancelled);
                    failure.error = "Stop requested; the original task has settled.".into();
                    return TurnAttempt::Interrupted(result);
                }
                Ok(_) => {
                    // Completion can win the race with Stop. Read the durable outcome even
                    // when an older settlement endpoint omits the status.
                    failure.partial.remote_cancel_required = false;
                    match tokio::time::timeout(stop_observation_timeout, observe(api, dispatch.session_id, run_id, &auth, &mut projection)).await {
                        Ok(outcome) => outcome,
                        Err(_) => projection.take_pending_run().ok_or_else(|| "The original task settled, but its result could not be read. Use /resume to inspect its history.".into()),
                    }
                }
                Err(error) => Err(format!("Stop could not be confirmed for the original task: {error}")),
                }
            }
        }
        observed = tokio::time::timeout(MAX_OBSERVATION_TIME, observe(api, dispatch.session_id, run_id, &auth, &mut projection)) =>
            observed.unwrap_or_else(|_| projection.take_pending_run().ok_or_else(|| "Could not confirm the original task within ten minutes. Open /session status to check it.".into())),
    };
    if !dispatch.ctx.permits_admission(state)
        || dispatch.auth_owner.is_some_and(|owner| !owner.is_current())
    {
        failure.error = "The account or conversation changed while reconnecting.".into();
        return TurnAttempt::Completed(result);
    }
    use crate::cli::stream::streaming_types::{
        AppliedStreamUserIntent, merge_applied_user_intents,
    };
    merge_applied_user_intents(
        &mut failure.partial.applied_user_intents,
        std::mem::take(&mut projection.accum.applied_user_intents)
            .into_iter()
            .map(|intent| AppliedStreamUserIntent {
                intent_id: intent.intent_id,
                delivery: intent.delivery,
                status: astra_turn_types::UserIntentStatus::Applied,
                event_index: intent.event_index,
                content: intent.content,
            })
            .collect(),
    );
    if let Err(diagnostic) = projection
        .finish_explain(recovered.as_ref().ok().map(|run| &run.terminal))
        .await
    {
        tracing::debug!(%diagnostic, "reconnected Explain projection could not reach the terminal");
    }
    let recovered = match recovered {
        Ok(observed) => observed,
        Err(reason) => {
            failure.error = reason;
            return TurnAttempt::Completed(result);
        }
    };
    let terminal = &recovered.terminal;
    let mut answer = recovered.answer.unwrap_or_default();
    let ledger = recovered.ledger.filter(|receipt| {
        Some(receipt.owner_generation) == terminal.owner_generation
            && receipt.run_id == terminal.run_id
            && receipt.validate().is_ok()
    });
    crate::cli::stream::stream_render::sanitize_observed_stream_text(
        &mut answer,
        ledger.as_ref().is_none_or(|receipt| receipt.attempted > 0),
    );
    let unknown_tools = ledger.as_ref().is_some_and(|receipt| {
        receipt.result_classes.unknown > 0 || receipt.result_classes.started_unknown > 0
    });
    let unknown_warning =
        "The outcome of a tool call is unknown. Verify its effects before repeating it.";
    let output_error = if answer.is_empty() {
        None
    } else {
        projection
            .send(StreamEvent::RecoveredAnswer {
                model_item_id: recovered.model_item_id.clone(),
                text: answer.clone(),
            })
            .await
            .err()
    };
    let unknown_reported = unknown_tools
        && stream_events.is_some()
        && projection
            .send(StreamEvent::SystemWarning(unknown_warning.into()))
            .await
            .is_ok();

    failure.partial.remote_cancel_required = false;
    failure.partial.observed_run_terminal = Some(terminal.clone());
    if terminal.status != DurableRunTerminalStatus::Completed {
        failure.error = format!(
            "The original task is {}. {}",
            terminal.status.as_str(),
            terminal
                .error
                .as_deref()
                .unwrap_or("Use /session status for details.")
        );
        if unknown_tools && !unknown_reported {
            failure.error.push(' ');
            failure.error.push_str(unknown_warning);
        }
        if !answer.is_empty() {
            failure.partial.partial_text = answer;
            failure.partial.partial_text_model_item_id = recovered.model_item_id;
        }
        if let Some(ledger) = &ledger {
            failure.partial.tool_calls_count = ledger.attempted;
            failure.partial.tool_outcomes =
                crate::cli::stream::streaming_types::canonical_tool_outcomes(
                    ledger.canonical_aggregate(),
                    ledger.attempted,
                );
        }
        failure.partial.failure_kind = terminal.error_kind;
        failure.partial.interruption = terminal
            .interruption
            .as_ref()
            .map(|record| record.to_json());
        return TurnAttempt::Completed(result);
    }
    if unknown_tools && !unknown_reported {
        failure.error = format!("The original task finished. {unknown_warning}");
        return TurnAttempt::Completed(result);
    }
    if output_error.is_some() {
        failure.error = "The original task finished, but the terminal closed before its reply could be displayed. Use /resume to read it.".into();
        return TurnAttempt::Completed(result);
    }
    let continuation = async {
        let expected = terminal.canonical_context_cursor.as_ref()?;
        if !session_continuation::local_journal_privacy_allows_resume(dispatch.session_id).ok()? {
            return None;
        }
        let (bundle, _) = session_restore_client::fetch_cloud_continuation_with_bearer(
            api,
            dispatch.session_id,
            dispatch.token,
            dispatch.auth_owner,
        )
        .await
        .ok()?;
        let continuation = session_continuation::continuation_from_resume_bundle(bundle?)?;
        (expected == &continuation.resume.cursor && expected.session_id == dispatch.session_id)
            .then_some(continuation)
    };
    // Once completion is confirmed, Stop cannot change it. Finish the bounded history read.
    let continuation =
        tokio::time::timeout(super::turn_retry::ATTACHMENT_RECOVERY_TIMEOUT, continuation)
            .await
            .ok()
            .flatten();
    let Some(continuation) = continuation.filter(|_| {
        dispatch.ctx.permits_admission(state)
            && dispatch.auth_owner.is_none_or(|owner| owner.is_current())
    }) else {
        failure.error = "The original task finished. Its conversation could not be restored automatically. Use /resume to reopen its history.".into();
        return TurnAttempt::Completed(result);
    };
    if let Some((current, epoch)) = state.server_resume_attachment.as_mut() {
        let next = &continuation.resume.cursor;
        if *epoch != state.session_attachment_epoch
            || next.owner_id != current.owner_id
            || next.session_id != current.session_id
            || next.branch_id != current.branch_id
            || next.schema_version != current.schema_version
            || next.conversation_seq <= current.conversation_seq
        {
            failure.error = "The task finished on a different conversation revision. Use /resume to inspect its history.".into();
            return TurnAttempt::Completed(result);
        }
        *current = next.clone();
    }
    let mut partial = std::mem::take(&mut failure.partial);
    let mut aggregate = ledger
        .as_ref()
        .map(|receipt| receipt.canonical_aggregate())
        .unwrap_or_default();
    if ledger.is_none() {
        aggregate.consistent = false;
    }
    let mut transcript = partial.run_transcript_messages;
    if let Some(message) =
        astra_turn_core::agentic_turn_ingest::terminal_assistant_message_to_append(
            &transcript,
            &answer,
            recovered.model_item_id.as_deref(),
        )
    {
        transcript.push(message);
    }
    if let Some(usage) = recovered.usage {
        partial.qualified_usage = usage.qualified;
        partial.prompt_tokens = usage.counts.input_tokens().unwrap_or(0);
        partial.completion_tokens = usage.counts.output_tokens().unwrap_or(0);
        partial.cache_read_tokens = usage.counts.cached_input_tokens().unwrap_or(0);
        partial.cache_creation_tokens = usage.counts.cache_creation_tokens().unwrap_or(0);
    }
    *result = Ok(crate::StreamResult {
        session_id: partial.session_id,
        run_id: partial.run_id,
        full_text: answer,
        qualified_usage: partial.qualified_usage,
        prompt_tokens: partial.prompt_tokens,
        completion_tokens: partial.completion_tokens,
        cache_read_tokens: partial.cache_read_tokens,
        cache_creation_tokens: partial.cache_creation_tokens,
        tool_calls_count: ledger
            .as_ref()
            .map_or(partial.tool_calls_count, |receipt| receipt.attempted),
        tool_ledger_aggregate: aggregate,
        server_terminal_unverified: !aggregate.is_complete_for(aggregate.attempted)
            || aggregate.result_classes.unknown > 0
            || aggregate.result_classes.started_unknown > 0,
        tool_record_coverage_partial: true,
        server_terminal_authoritative: true,
        tool_call_records: partial.tool_call_records,
        tools_used: partial.tools_used,
        usage_attribution: partial.usage_attribution,
        stall_events: partial.stall_events,
        verdict_events: partial.verdict_events,
        last_heavy_checkpoint: partial.last_heavy_checkpoint,
        llm_rounds: partial.llm_rounds,
        token_usage_coverage: partial.token_usage_coverage,
        applied_user_intents: partial.applied_user_intents,
        run_transcript_messages: transcript,
        final_messages: continuation.messages,
        deferred_tool_activations: continuation.deferred_tool_activations,
        observed_run_terminal: Some(Box::new(recovered.terminal)),
        ..Default::default()
    });
    TurnAttempt::Completed(result)
}

#[cfg(test)]
mod tests;
