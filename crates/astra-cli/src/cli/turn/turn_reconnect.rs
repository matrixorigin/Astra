//! Observe an already admitted interactive Run. This lane has no tool executor.
use std::{
    collections::{HashMap, HashSet, VecDeque},
    time::{Duration, Instant as StdInstant},
};
use tokio::time::Instant;

use astra_server_types::{SessionRunLifecycleStatus, SessionRunNode, SessionRunTreeSnapshot};
use astra_thin_client::{ThinClient, ThinClientError, sse::RunStreamFrame};
use astra_turn_core::chat_turn_sse_dispatch::{
    ChatTurnSseAccum, DurableRunTerminal, DurableRunTerminalStatus, SseRenderEffect,
    dispatch_chat_turn_sse_event_block, durable_run_terminal_from_event,
};
use futures_util::{
    FutureExt, StreamExt,
    future::{BoxFuture, Fuse, FusedFuture},
};

use super::turn_entry::SessionRunObserver;
use super::turn_retry::turn_retry_scope_current;
use super::turn_settlement::TurnDispatch;
use super::turn_stream_runner::TurnAttempt;
use crate::cli::chat_stream::StreamEvent;
use crate::cli::session::{
    session_continuation, session_restore_client, session_runtime::AdmittedAuth,
    session_state::SessionState,
};
use crate::cli::stream::stream_render::{
    agent_control_action, agent_control_label, agent_id_from_args, agent_id_from_output,
    memory_completion, normalized_server_tool_completion_status, server_tool_completion_output,
    server_tool_start_fields, work_task_board_update_from_server_event,
};
use crate::cli::stream::streaming_types::UsageAttribution;

use astra_turn_types::{ArtifactPublicationResult, ArtifactPublicationV1, CanonicalTokenUsage};

struct ReplayedUsage {
    counts: CanonicalTokenUsage,
    qualified: Option<CanonicalTokenUsage>,
}

struct RecoveredRun {
    terminal: DurableRunTerminal,
    provider_error: Option<astra_services::models::ModelErrorMetadata>,
    answer: Option<String>,
    model_item_id: Option<String>,
    usage: Option<ReplayedUsage>,
    request_usage: Option<astra_turn_types::RequestTokenUsage>,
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
    pending_explain: Option<(Instant, RecoveredRun)>,
    stop_hint: String,
    observer: Option<&'a dyn SessionRunObserver>,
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
        if let Some(update) = work_task_board_update_from_server_event(event) {
            return self.send(StreamEvent::WorkTaskBoardUpdate(update)).await;
        }
        if event["type"] == "tool_call_end" {
            for completion in recovered_tool_completion_events(event, self.accum.run_id.as_deref())
            {
                self.send(completion).await?;
            }
            return Ok(());
        }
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
                SseRenderEffect::Compaction(event) => {
                    if let Some(tx) = self.tx {
                        crate::cli::stream::stream_render::try_send_observation(
                            tx,
                            &StreamEvent::Compaction(event),
                        );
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
        let now = Instant::now();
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
        attribution: &mut UsageAttribution,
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
                *attribution = UsageAttribution::from_explain_analyze_events(
                    &events,
                    attribution.primary_model.take(),
                    false,
                );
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
        return Ok(());
    }
    check_read_status(status)
}

fn check_read_status(status: u16) -> Result<(), String> {
    if matches!(status, 408 | 429 | 500..=599) {
        Ok(())
    } else {
        Err(format!(
            "The Server cannot reopen this task (HTTP {status}). Use /session status for its current state."
        ))
    }
}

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

/// The newest journal entry known not to require input for this Run.
/// A child resume on the parent stream has no index, so it also fences
/// tree reads that were already in flight.
#[derive(Default)]
struct WaitBoundary {
    through: Option<i64>,
    unindexed_resume: Option<StdInstant>,
}

impl WaitBoundary {
    fn covers(&self, index: i64) -> bool {
        self.through.is_some_and(|last| index <= last)
    }
}

pub(crate) struct RunWaitFilter {
    pub(crate) since: StdInstant,
    runs: HashMap<String, WaitBoundary>,
    root_terminal: bool,
}

impl RunWaitFilter {
    pub(crate) fn new(since: StdInstant) -> Self {
        Self {
            since,
            runs: HashMap::new(),
            root_terminal: false,
        }
    }

    pub(crate) fn resumed(&mut self, id: &str, index: Option<i64>) {
        let run = self.runs.entry(id.to_owned()).or_default();
        if index.is_some() {
            run.through = run.through.max(index);
        } else {
            run.unindexed_resume = Some(StdInstant::now());
        }
    }

    // Tree and GET responses can arrive in either order. Only evidence
    // from the Run itself can retire a wait at the same journal position.
    fn observe_status(
        &mut self,
        id: &str,
        root: bool,
        status: SessionRunLifecycleStatus,
        index: Option<i64>,
        waiting_for: Option<&str>,
        tree_started: Option<StdInstant>,
    ) -> Option<String> {
        if root && status.is_terminal() {
            self.root_terminal = true;
            return None;
        }
        let action = match (status, waiting_for) {
            // The tree masks the child's own status without changing its journal.
            (SessionRunLifecycleStatus::Paused, Some("ancestor_paused")) => return None,
            (SessionRunLifecycleStatus::Waiting, reason) => waiting_action(reason),
            _ => None,
        };
        let Some(action) = action else {
            if let Some(run) = self.runs.get_mut(id) {
                run.through = run.through.max(index);
            }
            return None;
        };
        if let Some(run) = self.runs.get(id)
            && (index.is_some_and(|i| run.covers(i))
                || tree_started
                    .zip(run.unindexed_resume)
                    .is_some_and(|(start, resume)| start < resume))
        {
            return None;
        }
        let task = if root {
            "The original task"
        } else {
            "A child task"
        };
        Some(format!("{task} is waiting for {action}."))
    }

    pub(crate) fn waiting_task(
        &mut self,
        tree: &SessionRunTreeSnapshot,
        root_id: &str,
        started_at: StdInstant,
    ) -> Option<String> {
        let mut observe = |node: &SessionRunNode| {
            self.observe_status(
                &node.run_id,
                node.run_id == root_id,
                node.status,
                Some(node.run_event_high_watermark),
                node.waiting_for.as_deref(),
                Some(started_at),
            )
        };
        if let Some(root) = tree.runs.iter().find(|node| node.run_id == root_id) {
            let message = observe(root);
            if root.status.is_terminal() || message.is_some() {
                return message;
            }
        }
        tree.runs
            .iter()
            .filter(|node| node.root_run_id.as_deref() == Some(root_id) && node.run_id != root_id)
            .find_map(observe)
    }
}

type StatusRead<'a> = Fuse<BoxFuture<'a, Result<Option<serde_json::Value>, String>>>;

struct PendingInteraction<'a> {
    id: String,
    session: Option<String>,
    index: Option<u32>,
    unindexed_hints: HashSet<(&'static str, String)>,
    changed_during_read: bool,
    read: StatusRead<'a>,
}

impl<'a> PendingInteraction<'a> {
    fn start(&mut self, api: &'a ThinClient, auth: &'a AdmittedAuth, token: &str, root_id: &str) {
        self.changed_during_read = false;
        let read = read_interaction(
            api,
            auth,
            token.to_owned(),
            self.id.clone(),
            self.session.clone(),
            self.id == root_id,
        );
        self.read = async move {
            tokio::time::timeout(Duration::from_secs(30), read)
                .await
                .unwrap_or(Ok(None))
        }
        .boxed()
        .fuse();
    }
}

// Keep one lazy read per distinct Run across reconnects. A ready frame wins
// over both sources of interaction evidence, including a buffered terminal.
struct InteractionChecks<'a> {
    auth: &'a AdmittedAuth,
    tree: Option<&'a dyn SessionRunObserver>,
    pending: VecDeque<PendingInteraction<'a>>,
    api: &'a ThinClient,
    token: String,
    session_id: &'a str,
    root_id: &'a str,
    waits: RunWaitFilter,
}

impl<'a> InteractionChecks<'a> {
    fn new(
        api: &'a ThinClient,
        auth: &'a AdmittedAuth,
        session_id: &'a str,
        root_id: &'a str,
    ) -> Self {
        Self {
            api,
            auth,
            token: String::new(),
            tree: None,
            pending: VecDeque::new(),
            session_id,
            root_id,
            waits: RunWaitFilter::new(StdInstant::now()),
        }
    }

    fn refresh(&self) {
        if let Some(observer) = self.tree {
            observer.request_session_refresh(self.session_id);
        }
    }

    fn observe_resume(&mut self, id: &str, index: Option<u32>, request_id: Option<&str>) {
        self.waits.resumed(id, index.map(i64::from));
        // A resolution alone may cover just one member of a batch.
        // A resume supersedes the older GET. Keep a later indexed
        // prompt or a different live request already seen on this Run.
        if let Some(position) = self.pending.iter().position(|check| check.id == id) {
            let mut check = self.pending.remove(position).expect("matched pending Run");
            let still_waiting = if let Some(resumed_index) = index {
                check.index.is_some_and(|index| index > resumed_index)
            } else if let Some(request_id) = request_id {
                check
                    .unindexed_hints
                    .retain(|(kind, id)| *kind == "request" && id != request_id);
                !check.unindexed_hints.is_empty()
            } else {
                false
            };
            if still_waiting {
                check.start(self.api, self.auth, &self.token, self.root_id);
                self.pending.push_back(check);
            }
        }
    }

    fn observe_interaction(
        &mut self,
        id: &str,
        session: Option<&str>,
        index: Option<u32>,
        event: &serde_json::Value,
    ) {
        let resumed = match event["type"].as_str() {
            Some("run_resumed") => true,
            Some(
                "approval_required"
                | "approval_batch_required"
                | "user_prompt_required"
                | "provider_interaction_required",
            ) => false,
            Some("run_waiting") if waiting_action(event["waiting_for"].as_str()).is_some() => false,
            _ => return,
        };
        // Only streamed interactions have competing reads. Beyond one tree,
        // fence older snapshots but keep the evidence for outstanding GETs.
        let limit = super::SESSION_RUN_NODE_LIMIT as usize;
        if self.waits.runs.len() >= limit && !self.waits.runs.contains_key(id) {
            self.waits.since = StdInstant::now();
            let pending: HashSet<_> = self.pending.iter().map(|check| check.id.as_str()).collect();
            self.waits
                .runs
                .retain(|id, _| pending.contains(id.as_str()));
            if pending.len() >= limit {
                self.refresh();
                return;
            }
        }
        if resumed {
            self.observe_resume(id, index, event["request_id"].as_str());
            return;
        }
        if let Some(index) = index
            && self
                .waits
                .runs
                .get(id)
                .is_some_and(|run| run.covers(i64::from(index)))
        {
            return;
        }
        let check = if let Some(check) = self.pending.iter_mut().find(|check| check.id == id) {
            check
        } else {
            self.waits.runs.entry(id.to_owned()).or_default();
            let expected = if id == self.root_id {
                Some(self.session_id)
            } else {
                session
            };
            self.pending.push_back_mut(PendingInteraction {
                id: id.to_owned(),
                session: expected.map(str::to_owned),
                index: None,
                unindexed_hints: HashSet::new(),
                changed_during_read: false,
                read: Fuse::terminated(),
            })
        };
        if let Some(index) = index {
            if check.index.is_some_and(|last| index <= last) {
                return;
            }
            check.index = Some(index);
            check.unindexed_hints.clear();
        } else {
            // The parent stream omits child journal indexes. Compare just
            // the current request or batch, without retaining a history.
            let mut hints: HashSet<_> = event["request_id"]
                .as_str()
                .into_iter()
                .chain(
                    event["requests"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(|item| item["request_id"].as_str()),
                )
                .filter(|id| !id.is_empty())
                .map(|id| ("request", id.to_owned()))
                .collect();
            if hints.is_empty() {
                let wait = event["waiting_for"]
                    .as_str()
                    .or_else(|| event["type"].as_str())
                    .unwrap_or_default();
                hints.insert(("wait", wait.to_owned()));
            }
            if hints.is_subset(&check.unindexed_hints) {
                return;
            }
            check.unindexed_hints = hints;
            check.index = None;
        }
        check.changed_during_read = true;
        if check.read.is_terminated() {
            check.start(self.api, self.auth, &self.token, self.root_id);
        }
    }

    // Reuse the observer's backoff and stream reattachment. An unavailable
    // Run never occupies an active slot while waiting for another opportunity.
    fn retry_unconfirmed(&mut self) {
        for check in &mut self.pending {
            if check.read.is_terminated() {
                check.start(self.api, self.auth, &self.token, self.root_id);
            }
        }
    }

    async fn during<T>(
        &mut self,
        future: impl Future<Output = T>,
        stop_hint: &str,
    ) -> Result<T, String> {
        tokio::pin!(future);
        let message = loop {
            // A terminal snapshot ends interaction checks, including in-flight
            // child GETs. Only the original stream can deliver the actual reply.
            if self.waits.root_terminal {
                self.pending.clear();
                self.tree = None;
                return Ok(future.await);
            }
            let (index, read) = tokio::select! {
                biased;
                value = &mut future => return Ok(value),
                message = async {
                    let observer = self.tree?;
                    observer.retry_wakeup().notified().await;
                    observer.waiting_task(self.session_id, self.root_id, &mut self.waits)
                }, if self.tree.is_some() => {
                    if let Some(message) = message {
                        break message;
                    }
                    if !self.waits.root_terminal {
                        self.retry_unconfirmed();
                    }
                    continue;
                }
                result = std::future::poll_fn(|cx| {
                    for (i, check) in self.pending.iter_mut().enumerate()
                        .filter(|(_, check)| !check.read.is_terminated()).take(2)
                    {
                        if let std::task::Poll::Ready(result) = check.read.poll_unpin(cx) {
                            return std::task::Poll::Ready((i, result));
                        }
                    }
                    std::task::Poll::Pending
                }) => result,
            };
            if let Some(message) = self.apply_read(index, read)? {
                break message;
            }
        };
        if matches!(self.auth, AdmittedAuth::Owner(owner) if !owner.is_current()) {
            return Err("The account changed while reconnecting.".into());
        }
        Err(format!("{message} {stop_hint}"))
    }

    fn apply_read(
        &mut self,
        index: usize,
        read: Result<Option<serde_json::Value>, String>,
    ) -> Result<Option<String>, String> {
        let mut check = self.pending.remove(index).expect("selected pending Run");
        let root = check.id == self.root_id;
        let status = match read {
            Ok(Some(status)) => status,
            Err(error) if root => return Err(error),
            Err(_) => {
                // Permanent child rejection cannot end observation of the root.
                self.refresh();
                return Ok(None);
            }
            Ok(None) => {
                self.pending.push_back(check);
                return Ok(None);
            }
        };
        // GET exposes an exclusive count. Tree nodes and replay use the
        // inclusive journal index, scoped to the same Run.
        let through = status["events_count"]
            .as_i64()
            .filter(|n| *n >= 0)
            .map(|n| n - 1);
        let covered = match (check.index, through) {
            (Some(index), Some(last)) => i64::from(index) <= last,
            _ => !check.changed_during_read,
        };
        if !covered {
            if check.changed_during_read {
                check.start(self.api, self.auth, &self.token, self.root_id);
            }
            self.pending.push_back(check);
            return Ok(None);
        }
        let Ok(lifecycle) = serde::Deserialize::deserialize(&status["status"]) else {
            self.pending.push_back(check);
            return Ok(None);
        };
        Ok(self.waits.observe_status(
            &check.id,
            root,
            lifecycle,
            through,
            status["waiting_for"].as_str(),
            None,
        ))
    }

    async fn backoff(
        &mut self,
        delay: &mut Duration,
        projection: &ReconnectProjection<'_>,
    ) -> Result<(), String> {
        let mut wait = crate::cli::edge_lifecycle::jitter(*delay);
        if let Some((deadline, _)) = projection.pending_explain.as_ref() {
            wait = wait.min(deadline.saturating_duration_since(Instant::now()));
        }
        self.during(tokio::time::sleep(wait), &projection.stop_hint)
            .await?;
        *delay = (*delay * 2).min(Duration::from_secs(5));
        Ok(())
    }
}

async fn read_interaction(
    api: &ThinClient,
    auth: &AdmittedAuth,
    token: String,
    id: String,
    expected_session: Option<String>,
    root: bool,
) -> Result<Option<serde_json::Value>, String> {
    if matches!(auth, AdmittedAuth::Owner(owner) if !owner.is_current()) {
        return Err("The account changed while reconnecting.".into());
    }
    let mut status = api.get_run(Some(&token), &id).await;
    if root && matches!(&status, Err(ThinClientError::Api { status, .. }) if status.as_u16() == 401)
    {
        let fresh = match auth.access_token_result(api, Some(&token)).await {
            Ok(fresh) => fresh,
            Err(error) if error.is_transient() => return Ok(None),
            Err(error) => return Err(error.user_warning().trim().to_owned()),
        };
        status = api.get_run(Some(&fresh), &id).await;
    }
    match status {
        Ok(status)
            if status["run_id"] == id
                && status["session_id"].as_str().is_some_and(|session| {
                    expected_session
                        .as_deref()
                        .is_none_or(|expected| session == expected)
                }) =>
        {
            Ok(Some(status))
        }
        Ok(_) => Err(
            "The Server returned a different task while checking its pending interaction.".into(),
        ),
        Err(ThinClientError::Api { status, .. }) => {
            check_read_status(status.as_u16())?;
            Ok(None)
        }
        // A lost or truncated GET response says nothing about the Run.
        Err(ThinClientError::Http(_) | ThinClientError::Json(_)) => Ok(None),
        Err(_) => Err("The Server returned an unreadable task status.".into()),
    }
}

fn commit_root_cursor(cursor: &mut u32, delay: &mut Duration, index: u32) -> Result<(), String> {
    *cursor = index
        .checked_add(1)
        .ok_or_else(|| "The task event cursor overflowed.".to_owned())?;
    *delay = Duration::from_millis(250);
    Ok(())
}

fn recovered_tool_completion_events(
    event: &serde_json::Value,
    bound_run: Option<&str>,
) -> Vec<StreamEvent> {
    let Some((Some(tool_use_id), name, args)) = server_tool_start_fields(event) else {
        return Vec::new();
    };
    let output = server_tool_completion_output(event);
    let status = normalized_server_tool_completion_status(&name, &args, event, &output);
    let duration_ms = event
        .get("duration_ms")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(0);
    let description = if name == "memory" {
        memory_completion(&args, &status, &output)
    } else {
        name.clone()
    };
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
        run_id: event["run_id"].as_str().or(bound_run).map(str::to_owned),
        output: (name != "memory").then_some(output),
        name,
        description,
        status,
        duration_ms,
        output_summary: None,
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
    let mut checks = InteractionChecks::new(&api, auth, session_id, run_id);
    loop {
        if let Some(run) = projection.take_pending_run_if_ready() {
            return Ok(run);
        }
        let token_timeout =
            projection
                .pending_explain
                .as_ref()
                .map_or(Duration::from_secs(30), |(deadline, _)| {
                    Duration::from_secs(30).min(deadline.saturating_duration_since(Instant::now()))
                });
        let access = tokio::time::timeout(
            token_timeout,
            auth.access_token_result(&api, rejected.as_deref()),
        );
        let token = match checks.during(access, &projection.stop_hint).await? {
            Ok(Ok(token)) => token,
            Ok(Err(error)) if error.is_transient() => {
                checks.backoff(&mut delay, projection).await?;
                continue;
            }
            Err(_) if projection.pending_explain.is_some() => {
                return Ok(projection
                    .take_pending_run()
                    .expect("pending Explain retains the confirmed terminal"));
            }
            Err(_) if matches!(tokio::time::timeout(Duration::from_secs(1), auth.can_retry_after_timeout()).await, Ok(true)) => {
                checks.backoff(&mut delay, projection).await?;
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
        // Terminal usage projections precede their receipt on one attachment.
        // If those frames are interrupted, the next attachment replays them.
        projection.accum.current_request_usage = None;
        projection.accum.current_request_input_tokens = None;
        checks.token = token;
        let mut stream = Box::pin(api.observe_run(run_id, cursor, &checks.token));
        let mut connected = false;
        loop {
            let deadline = if let Some((deadline, _)) = projection.pending_explain.as_ref() {
                if *deadline <= Instant::now() {
                    break;
                }
                *deadline
            } else {
                Instant::now() + Duration::from_secs(45)
            };
            let next = tokio::time::timeout_at(deadline, stream.next());
            let frame = match checks.during(next, &projection.stop_hint).await? {
                Ok(Some(frame)) => frame,
                Ok(None) | Err(_) => break,
            };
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
                    if let Err(error) =
                        check_http_status(status.as_u16(), &checks.token, &mut rejected)
                    {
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
            if matches!(auth, AdmittedAuth::Owner(owner) if !owner.is_current()) {
                return Err("The account changed while reconnecting.".into());
            }
            if kind == Some("session_info") {
                if event["session_id"] != session_id || event["run_id"] != run_id {
                    return Err("The Server returned a different task while reconnecting.".into());
                }
                if !connected && !checks.waits.root_terminal {
                    checks.retry_unconfirmed();
                    if checks.tree.is_none()
                        && let Some(observer) = projection.observer
                    {
                        checks.tree = Some(observer);
                        checks.waits.since = StdInstant::now();
                        checks.refresh();
                    }
                }
                connected = true;
                continue;
            }
            let event_run = event["run_id"].as_str();
            let child = event_run.filter(|id| *id != run_id);
            if kind == Some("error") && child.is_none() {
                let status = event["http_status"]
                    .as_u64()
                    .and_then(|n| u16::try_from(n).ok());
                if status == Some(401) {
                    if let Err(error) = check_http_status(401, &checks.token, &mut rejected) {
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
                check_http_status(status, &checks.token, &mut rejected)?;
                break;
            }
            if !connected {
                return Err("The Server did not confirm the original task identity.".into());
            }
            let event_session = event["session_id"].as_str();
            if child.is_none() && event_session.is_some_and(|id| id != session_id) {
                return Err("The Server returned an event for a different session.".into());
            }
            let index = event["index"].as_u64().and_then(|i| u32::try_from(i).ok());
            if !checks.waits.root_terminal
                && let Some(id) = event_run
                && (child.is_some() || index.is_none_or(|i| i >= cursor))
            {
                checks.observe_interaction(id, event_session, index, &event);
            }
            if child.is_some() {
                continue;
            }
            // The server projects the final run total just before the indexed receipt.
            // It shares the receipt's replay position and can be delivered again.
            if kind == Some("usage") && event["usage_scope"] == "run_total" {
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
                projection.accum.record_last_request_usage(&event);
                continue;
            }
            if kind == Some("context_usage") {
                projection.accum.record_last_request_usage(&event);
                continue;
            }
            if index.is_some_and(|index| index < cursor) {
                continue;
            }
            if kind == Some("stream_gap") && event["repair"] == "refresh_run_snapshot" {
                checks.refresh();
            }
            match kind {
                // Explain can keep this attachment open after the root settles.
                // Late notices must enter neither the UI nor the savings ledger.
                Some("compaction") if projection.pending_explain.is_some() => {}
                Some(
                    "warning"
                    | "compaction"
                    | "user_intent_applied"
                    | "user_intent_returned"
                    | "tool_call_end"
                    | astra_server_types::WORK_TASK_BOARD_UPDATE_EVENT_TYPE,
                ) => {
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
                    projection.accum.current_request_usage = None;
                    projection.accum.current_request_input_tokens = None;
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
                    // The observed endpoint emits these projections only for
                    // its root, immediately before the durable terminal.
                    projection.accum.usage_is_run_total = true;
                    let request_usage = outcome.last_request_context.as_ref().and_then(|context| {
                        projection.accum.apply_terminal_request_context(context);
                        projection.accum.current_request_usage
                    });
                    let run = RecoveredRun {
                        terminal: outcome,
                        provider_error: event
                            .as_object()
                            .and_then(astra_services::models::ModelErrorMetadata::from_details),
                        answer: answer.take(),
                        model_item_id: model_item_id.take(),
                        usage: usage.take(),
                        request_usage,
                    };
                    if !projection.explain_requested
                        || projection.publication_for(&run.terminal).is_some()
                    {
                        return Ok(run);
                    }
                    checks.waits.root_terminal = true;
                    projection.pending_explain =
                        Some((Instant::now() + EXPLAIN_RECONNECT_GRACE, run));
                }
                Some("run_paused" | "run_interrupted") => paused = true,
                Some("run_waiting") if event["execution_live"] == false => paused = true,
                _ => {}
            }
            if let Some(index) = index {
                commit_root_cursor(&mut cursor, &mut delay, index)?;
            }
        }
        // A publication can arrive after the terminal on a later attachment.
        if let Some(run) = projection.take_pending_run_if_ready() {
            return Ok(run);
        }
        if projection.pending_explain.is_some()
            || cursor == starting_cursor
            || !checks.pending.is_empty()
        {
            checks.backoff(&mut delay, projection).await?;
        }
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

/// A replay can confirm a reduction without supplying another request snapshot.
/// Keep the original request evidence intact and never manufacture a trace.
fn record_replayed_compression(
    state: &SessionState,
    pending: Option<&mut (u32, serde_json::Value)>,
) {
    let turn = state.turn.saturating_add(1);
    let snapshot = pending.and_then(|(index, trace)| {
        if *index != turn || trace["session_id"].as_str() != state.session_id.as_deref() {
            return None;
        }
        let serde_json::Value::Bool(flag) =
            trace.pointer_mut("/token_budget/compression_triggered")?
        else {
            return None;
        };
        *flag = true;
        Some(trace)
    });

    let Some(session) = state.observability_session.as_deref() else {
        return;
    };
    let mut session = astra_core::sync_poison::recover_rwlock_write(session);
    if Some(session.session_id.as_str()) != state.session_id.as_deref() {
        return;
    }
    session.record_compression(turn);
    // A turn can capture multiple requests. Only update the in-memory twin.
    if let (Some(trace), Some(snapshot)) = (session.context_traces.last_mut(), snapshot)
        && snapshot["session_id"] == trace.session_id
        && snapshot["turn_id"] == trace.turn_id
        && snapshot["timestamp"] == serde_json::json!(trace.timestamp)
    {
        trace.token_budget.compression_triggered = true;
    }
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
    let attachment_epoch = state.session_attachment_epoch;
    if !reconnectable(failure, dispatch.session_id)
        || !turn_retry_scope_current(state, dispatch, attachment_epoch)
    {
        return TurnAttempt::Completed(result);
    }
    let api = dispatch.ctx.api;
    let auth = AdmittedAuth::new(dispatch.token, dispatch.auth_owner.cloned());
    let stream_events = state.tui_stream_event_tx.clone();
    let mut projection = ReconnectProjection {
        tx: stream_events.as_ref(),
        accum: ChatTurnSseAccum {
            projected_compactions: std::mem::take(&mut failure.partial.projected_compactions),
            ..Default::default()
        },
        observer: dispatch.ctx.run_observer.map(|(observer, _)| observer),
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
        .show_info("Connection interrupted. Reconnecting to the original task in read-only mode. New local tool calls need a follow-up message.");
    let mut recovered = tokio::select! {
        biased;
        _ = stop.cancelled() => projection.take_pending_run().map(Ok),
        observed = tokio::time::timeout(MAX_OBSERVATION_TIME, observe(api, dispatch.session_id, run_id, &auth, &mut projection)) =>
            Some(observed.unwrap_or_else(|_| projection.take_pending_run().ok_or_else(|| "Could not confirm the original task within ten minutes. Open /session status to check it.".into()))),
    };
    if recovered.is_none() {
        dispatch
            .ui
            .show_info("Stop requested. Waiting for the Server to confirm…");
        let deadline = Instant::now() + MAX_OBSERVATION_TIME;
        match super::turn_facade::cancel_exact_run_settlement(
            api,
            dispatch.token,
            run_id,
            dispatch.auth_owner,
            deadline,
        )
        .await
        {
            Ok(receipt) => {
                failure.partial.remote_cancel_required = false;
                if receipt.status == Some(DurableRunTerminalStatus::Cancelled) {
                    failure.partial.cancel_context_not_saved = Some(receipt.context_not_saved);
                    failure.partial.failure_kind = Some(astra_core::ErrorKind::Cancelled);
                    failure.error = "Stop confirmed for the original task.".into();
                } else {
                    // Completion can win the race with Stop. Read the durable outcome.
                    projection.observer = None;
                    recovered = Some(match tokio::time::timeout(
                        stop_observation_timeout,
                        observe(api, dispatch.session_id, run_id, &auth, &mut projection),
                    ).await {
                        Ok(outcome) => outcome,
                        Err(_) => projection.take_pending_run().ok_or_else(|| "The original task settled, but its result could not be read. Use /resume to inspect its history.".into()),
                    });
                }
            }
            Err(error) => {
                tracing::debug!(%error, run_id, "could not confirm reconnect stop");
                recovered = Some(Err(format!(
                    "The Server did not confirm the stop request. {}",
                    projection.stop_hint
                )));
            }
        }
    }
    if !turn_retry_scope_current(state, dispatch, attachment_epoch) {
        failure.error = "The account or conversation changed while reconnecting.".into();
        return TurnAttempt::Completed(result);
    }
    // The live attachment finalized its trace before we started observing.
    // Reconcile once here, before success, failure or cancellation can commit.
    if projection.accum.projected_compactions.take_tokens_freed() > 0 {
        record_replayed_compression(
            state,
            failure.partial.pending_context_assembly_trace.as_mut(),
        );
    }
    use crate::cli::stream::streaming_types::{
        AppliedStreamUserIntent, RemoteGuidanceProjection, merge_applied_user_intents,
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
    // A detach can precede the live guidance projection. Reserve its
    // transcript position before appending the recovered answer. Settlement
    // merges any late receipts here without rewriting the Server's history.
    let transcript_start = failure.partial.run_transcript_messages.len();
    let guidance = failure
        .partial
        .remote_guidance_projection
        .get_or_insert_with(|| RemoteGuidanceProjection {
            run_id: run_id.to_owned(),
            message_start: None,
            transcript_start,
            projected_count: 0,
            replies: Vec::new(),
        });
    guidance.message_start = None;
    // A confirmed cancellation still journals guidance applied before Stop.
    let Some(recovered) = recovered else {
        return TurnAttempt::Interrupted(result);
    };
    if let Err(diagnostic) = projection
        .finish_explain(
            recovered.as_ref().ok().map(|run| &run.terminal),
            &mut failure.partial.usage_attribution,
        )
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
    // A confirmed run total replaces the interrupted stream's partial counts,
    // even if the run failed or the subsequent history read is unavailable.
    let partial = &mut failure.partial;
    partial.remote_cancel_required = false;
    partial.observed_run_terminal = Some(terminal.clone());
    partial.apply_terminal_rounds();
    if let Some(usage) = recovered.usage {
        partial.qualified_usage = usage.qualified;
        partial.prompt_tokens = usage.counts.input_tokens().unwrap_or(0);
        partial.completion_tokens = usage.counts.output_tokens().unwrap_or(0);
        partial.cache_read_tokens = usage.counts.cached_input_tokens().unwrap_or(0);
        partial.cache_creation_tokens = usage.counts.cache_creation_tokens().unwrap_or(0);
    }

    // The terminal owns the local evidence even if delivery or the separate
    // continuation read fails. Only a matching cursor may advance history.
    let completed = terminal.status == DurableRunTerminalStatus::Completed;
    let _ = projection
        .send(StreamEvent::RecoveredRequestContext {
            window: terminal
                .last_request_context
                .as_ref()
                .map(|context| context.window),
            usage: recovered.request_usage,
        })
        .await;
    let aggregate = if let Some(aggregate) = terminal.tool_ledger {
        partial.tool_calls_count = aggregate.attempted;
        partial.tool_outcomes = crate::cli::stream::streaming_types::canonical_tool_outcomes(
            aggregate,
            aggregate.attempted,
        );
        aggregate
    } else {
        astra_turn_types::tool_ledger_receipt::ToolLedgerCanonicalAggregate {
            consistent: false,
            ..Default::default()
        }
    };
    let mut answer = recovered.answer.unwrap_or_default();
    crate::cli::stream::stream_render::sanitize_observed_stream_text(
        &mut answer,
        !aggregate.consistent || aggregate.attempted > 0,
    );
    let has_answer = !answer.is_empty();
    if completed || has_answer {
        partial.partial_text = answer;
        partial.partial_text_model_item_id = recovered.model_item_id;
    }
    if completed
        && let Some(message) =
            astra_turn_core::agentic_turn_ingest::terminal_assistant_message_to_append(
                &partial.run_transcript_messages,
                &partial.partial_text,
                partial.partial_text_model_item_id.as_deref(),
            )
    {
        partial.run_transcript_messages.push(message);
    }
    let unknown_tools =
        aggregate.result_classes.unknown > 0 || aggregate.result_classes.started_unknown > 0;
    let unknown_warning =
        "The outcome of a tool call is unknown. Verify its effects before repeating it.";
    let output_failed = has_answer
        && projection
            .send(StreamEvent::RecoveredAnswer {
                model_item_id: partial.partial_text_model_item_id.clone(),
                text: partial.partial_text.clone(),
            })
            .await
            .is_err();
    let unknown_reported = unknown_tools
        && stream_events.is_some()
        && projection
            .send(StreamEvent::SystemWarning(unknown_warning.into()))
            .await
            .is_ok();

    if !completed {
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
        // The owner terminal supersedes the disconnect that led to replay.
        partial.failure_kind = terminal.error_kind;
        partial.error_code = terminal.error_kind.map(|kind| kind.as_str().to_owned());
        partial.error_metadata = recovered.provider_error.map(|e| e.wire_fields().into());
        partial.interruption = terminal
            .interruption
            .as_ref()
            .map(|record| record.to_json());
        return TurnAttempt::Completed(result);
    }
    if unknown_tools && !unknown_reported {
        failure.error = format!("The original task finished. {unknown_warning}");
        return TurnAttempt::Completed(result);
    }
    if output_failed {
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
    let Some(continuation) =
        continuation.filter(|_| turn_retry_scope_current(state, dispatch, attachment_epoch))
    else {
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
    let partial = std::mem::take(partial);
    *result = Ok(crate::StreamResult {
        session_id: partial.session_id,
        run_id: partial.run_id,
        pending_context_assembly_trace: partial.pending_context_assembly_trace,
        full_text: partial.partial_text,
        qualified_usage: partial.qualified_usage,
        prompt_tokens: partial.prompt_tokens,
        completion_tokens: partial.completion_tokens,
        cache_read_tokens: partial.cache_read_tokens,
        cache_creation_tokens: partial.cache_creation_tokens,
        tool_calls_count: partial.tool_calls_count,
        tool_ledger_aggregate: aggregate,
        server_terminal_unverified: !aggregate.is_complete_for(aggregate.attempted)
            || unknown_tools,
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
        remote_guidance_projection: partial.remote_guidance_projection,
        run_transcript_messages: partial.run_transcript_messages,
        final_messages: continuation.messages,
        deferred_tool_activations: continuation.deferred_tool_activations,
        observed_run_terminal: Some(Box::new(recovered.terminal)),
        ..Default::default()
    });
    TurnAttempt::Completed(result)
}

#[cfg(test)]
mod tests;
