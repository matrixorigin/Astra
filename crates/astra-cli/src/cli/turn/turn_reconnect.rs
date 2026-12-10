//! Observe an already admitted interactive Run. This lane has no tool executor.
use std::time::Duration;

use astra_thin_client::{ThinClient, ThinClientError, sse::RunStreamFrame};
use astra_turn_core::chat_turn_sse_dispatch::{
    DurableRunTerminal, DurableRunTerminalStatus, durable_run_terminal_from_event,
};
use futures_util::StreamExt;

use super::turn_settlement::TurnDispatch;
use super::turn_stream_runner::TurnAttempt;
use crate::cli::session::{
    session_continuation, session_restore_client, session_runtime::AdmittedAuth,
    session_state::SessionState,
};

use astra_turn_types::CanonicalTokenUsage;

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

fn check_http_status(
    status: u16,
    token: &str,
    rejected: &mut Option<String>,
) -> Result<(), String> {
    if status == 401 && rejected.is_none() {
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

async fn retry_after_disconnect(delay: &mut Duration) {
    tokio::time::sleep(crate::cli::edge_lifecycle::jitter(*delay)).await;
    *delay = (*delay * 2).min(Duration::from_secs(5));
}

async fn observe(
    api: &ThinClient,
    session_id: &str,
    run_id: &str,
    auth: &AdmittedAuth,
) -> Result<RecoveredRun, String> {
    let api = api.clone().without_bearer_provider();
    let mut cursor = 0;
    let mut answer = None;
    let mut model_item_id = None;
    let mut rejected = None;
    let mut delay = Duration::from_millis(250);
    let mut paused = false;
    let mut usage = None;
    loop {
        let token = match tokio::time::timeout(
            Duration::from_secs(30),
            auth.access_token_result(&api, rejected.as_deref()),
        )
        .await
        {
            Ok(Ok(token)) => token,
            Ok(Err(error)) if error.is_transient() => {
                retry_after_disconnect(&mut delay).await;
                continue;
            }
            Err(_) if matches!(tokio::time::timeout(Duration::from_secs(1), auth.can_retry_after_timeout()).await, Ok(true)) => {
                retry_after_disconnect(&mut delay).await;
                continue;
            }
            Err(_) => return Err("Could not confirm sign-in for the original task. Use /session status after checking your connection.".into()),
            Ok(Err(error)) => return Err(error.user_warning().trim().to_owned()),
        };
        let starting_cursor = cursor;
        let mut stream = Box::pin(api.observe_run(run_id, cursor, &token));
        let mut connected = false;
        while let Ok(Some(frame)) =
            tokio::time::timeout(Duration::from_secs(45), stream.next()).await
        {
            let event = match frame {
                Ok(RunStreamFrame::Event(event)) => event,
                Ok(RunStreamFrame::End {
                    next_index: Some(end),
                }) if connected && paused && end >= cursor => {
                    return Err(
                        "The original task is waiting. Open /session status for its next action."
                            .into(),
                    );
                }
                Ok(RunStreamFrame::End { .. }) | Err(ThinClientError::Http(_)) => break,
                Err(ThinClientError::Api { status, .. }) => {
                    check_http_status(status.as_u16(), &token, &mut rejected)?;
                    break;
                }
                Err(_) => {
                    return Err("The Server returned an unreadable task observation. Use /session status for the original task.".into());
                }
            };
            let kind = event["type"].as_str();
            if kind == Some("session_info") {
                if event["session_id"] != session_id || event["run_id"] != run_id {
                    return Err("The Server returned a different task while reconnecting.".into());
                }
                connected = true;
                rejected = None;
                continue;
            }
            if kind == Some("error") {
                let status = event["http_status"]
                    .as_u64()
                    .and_then(|n| u16::try_from(n).ok())
                    .ok_or(
                        "The Server could not reopen this task. Use /session status for details.",
                    )?;
                check_http_status(status, &token, &mut rejected)?;
                break;
            }
            if !connected {
                return Err("The Server did not confirm the original task identity.".into());
            }
            if event["run_id"].as_str().is_some_and(|id| id != run_id) {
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
                continue;
            }
            let Some(index) = event["index"].as_u64().and_then(|i| u32::try_from(i).ok()) else {
                continue;
            };
            if index < cursor {
                continue;
            }
            cursor = index
                .checked_add(1)
                .ok_or("The task event cursor overflowed.")?;
            delay = Duration::from_millis(250);

            if event["run_id"] != run_id {
                continue;
            }
            match kind {
                Some("run_resumed") => {
                    answer = None;
                    model_item_id = None;
                    paused = false;
                    usage = None;
                }
                Some("text_done") => {
                    answer = event["full_text"].as_str().map(str::to_owned);
                    model_item_id = event["model_item_id"].as_str().map(str::to_owned);
                }
                Some("run_finished") => {
                    let terminal = durable_run_terminal_from_event(&event)?
                        .ok_or("The Server did not confirm the task outcome.")?;
                    if terminal.status == DurableRunTerminalStatus::Paused {
                        paused = true;
                        continue;
                    }
                    if terminal.owner_generation.is_none() {
                        return Err("The Server did not confirm the task owner.".into());
                    }
                    let ledger = serde_json::from_value(event["tool_ledger_receipt"].clone()).ok();
                    return Ok(RecoveredRun {
                        terminal,
                        answer,
                        model_item_id,
                        ledger,
                        usage,
                    });
                }
                Some("run_paused" | "run_interrupted") => paused = true,
                Some("run_waiting") if event["execution_live"] == false => paused = true,
                _ => {}
            }
        }
        if cursor > starting_cursor {
            continue;
        }
        retry_after_disconnect(&mut delay).await;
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
    if !failure.is_clean_internal_stream_detach()
        || !matches!(
            failure.partial.failure_kind,
            Some(astra_core::ErrorKind::StreamTransport | astra_core::ErrorKind::StreamIdle)
        )
        || state.session_id.as_deref() != Some(dispatch.session_id)
        || failure.partial.session_id.as_deref() != Some(dispatch.session_id)
        || failure
            .partial
            .remote_cancel_run_id
            .as_deref()
            .is_some_and(|id| id != run_id)
        || !dispatch.ctx.permits_admission(state)
    {
        return TurnAttempt::Completed(result);
    }
    let api = dispatch.ctx.api;
    let auth = AdmittedAuth::new(dispatch.token, dispatch.auth_owner.cloned());
    dispatch
        .ui
        .show_status("Connection interrupted. Reconnecting to the original task…");
    let recovered = tokio::select! {
        biased;
        _ = stop.cancelled() => {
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
                    match tokio::time::timeout(super::turn_retry::ATTACHMENT_RECOVERY_TIMEOUT, observe(api, dispatch.session_id, run_id, &auth)).await {
                        Ok(outcome) => outcome,
                        Err(_) => Err("The original task settled, but its result could not be read. Use /resume to inspect its history.".into()),
                    }
                }
                Err(error) => Err(format!("Stop could not be confirmed for the original task: {error}")),
            }
        }
        observed = observe(api, dispatch.session_id, run_id, &auth) => observed,
    };
    let recovered = match recovered {
        Ok(observed)
            if dispatch.ctx.permits_admission(state)
                && dispatch.auth_owner.is_none_or(|owner| owner.is_current()) =>
        {
            observed
        }
        Ok(_) => {
            failure.error = "The account or conversation changed while reconnecting.".into();
            return TurnAttempt::Completed(result);
        }
        Err(reason) => {
            failure.error = reason;
            return TurnAttempt::Completed(result);
        }
    };
    let terminal = &recovered.terminal;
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
        failure.partial.failure_kind = terminal.error_kind;
        failure.partial.interruption = terminal
            .interruption
            .as_ref()
            .map(|record| record.to_json());
        return TurnAttempt::Completed(result);
    }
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
    if !answer.is_empty() && answer != failure.partial.partial_text {
        dispatch.ui.show_info(&format!("Recovered reply\n{answer}"));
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
