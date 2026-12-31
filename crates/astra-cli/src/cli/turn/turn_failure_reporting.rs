//! User-facing and stateful failure reporting for failed turns.

use std::time::Instant;

use crate::cli::auth_flow::{is_auth_error, is_llm_provider_auth_error};
use crate::cli::cli_config::cli_utils::persist_profile_last_session_or_warn;
use crate::cli::session::session_side_effects::schedule_journal_ingestion;
use crate::cli::session::session_startup;
use crate::cli::session::session_state::SessionState;
use astra_services::session_journal;

pub(crate) fn turn_failure_diagnostic(failure: &crate::TurnFailure) -> String {
    let mut message = match failure.partial.error_code.as_deref() {
        Some(code) if failure.partial.server_admission_not_dispatched => {
            format!("[{code}] {}", failure.error)
        }
        _ => failure.error.clone(),
    };
    append_cancelled_context_notice(&mut message, failure.partial.cancel_context_not_saved);
    message
}

pub(crate) fn append_cancelled_context_notice(
    message: &mut String,
    observation: Option<Option<bool>>,
) {
    if let Some(observation) = observation
        && let Some(notice) = super::turn_cancellation::cancelled_context_notice(observation)
        && !message.contains(notice)
    {
        message.push_str("; ");
        message.push_str(notice);
    }
}

pub(crate) async fn reconcile_and_report_turn_failure(
    state: &mut SessionState,
    profile: Option<&str>,
    line: &str,
    failure: &mut crate::TurnFailure,
    turn_start: Instant,
    ui: &mut dyn crate::cli::ui_adapter::ReplUiAdapter,
) {
    // A closed primary stream can still have a server-applied user intent.
    // Wait for any one-shot reconciliation before committing the failure.
    let active_run_control =
        astra_core::sync_poison::recover_mutex_lock(&state.active_turn_local_run_control)
            .as_ref()
            .cloned();
    if let Some(run_control) = active_run_control {
        if !run_control
            .wait_for_remote_user_intent_dispositions(std::time::Duration::from_secs(5))
            .await
        {
            ui.show_warning(
                "Turn failed before durable guidance disposition reconciliation completed; canonical server history remains authoritative.",
            );
        }
        crate::cli::stream::streaming_types::merge_applied_user_intents(
            &mut failure.partial.applied_user_intents,
            run_control.take_remotely_applied_user_intents(),
        );
    }
    if let Some(projection) = failure.partial.remote_guidance_projection.take()
        && !projection.reconcile_transcript(
            &mut failure.partial.run_transcript_messages,
            &failure.partial.applied_user_intents,
        )
    {
        ui.show_warning(
            "Applied guidance could not be reconciled into the local transcript; canonical server history remains authoritative.",
        );
    }

    report_turn_failure(state, profile, line, failure, turn_start, ui);
}

fn workbench_status_hint(
    ui: &dyn crate::cli::ui_adapter::ReplUiAdapter,
    current_session: Option<&str>,
    session: Option<&str>,
) -> Option<&'static str> {
    if session.is_some() && session == current_session {
        ui.current_session_status_hint()
    } else {
        None
    }
}

pub(crate) fn last_tool_delivery_details(state: &SessionState) -> Option<&str> {
    let event = state.last_turn_event.as_ref()?;
    if event.session_id != state.session_id {
        return None;
    }
    event
        .metadata
        .as_ref()?
        .get("tool_delivery_details")?
        .as_str()
}

/// Render a server admission rejection without pretending that a model turn
/// or durable Run existed. The HTTP request reached the server, but admission
/// stopped it before any model or tool work ran. Keep the newly-created Session
/// attached, return the draft to the composer, and make recovery explicit;
/// never silently restore another Session.
pub(crate) fn report_admission_rejection(
    state: &mut SessionState,
    line: &str,
    failure: &crate::TurnFailure,
    ui: &mut dyn crate::cli::ui_adapter::ReplUiAdapter,
) {
    let draft_restored =
        state.has_turn_input(line) && ui.restore_input(line, state.session_id.as_deref());
    if !is_llm_provider_auth_error(&failure.error)
        && (failure.partial.failure_kind == Some(astra_core::ErrorKind::Auth)
            || is_auth_error(&failure.error))
    {
        let mut message = String::from("Session expired. Run /login to refresh.\n");
        if draft_restored {
            message.push_str("  Your message was not sent; the draft is back in the composer.\n");
        }
        message.push_str("  No model or tool ran.");
        ui.show_error(&message);
        return;
    }
    if failure.partial.error_code.as_deref() == Some("execution_binding_provider_required") {
        let mut message = String::from(
            "[execution_binding_provider_required] Execution provider registration or selection is required\n",
        );
        if draft_restored {
            message.push_str("  Your message was not sent; the draft is back in the composer.\n");
        }
        message.push_str("  For this checkout, run /login again or restart Astra to register local execution.\n  If using another provider, reconnect or select that provider before retrying.\n  No model or tool ran.");
        ui.show_error(&message);
        return;
    }
    if failure.partial.error_code.as_deref() == Some("session_unavailable") {
        let mut message = String::from("Session is unavailable\n");
        if draft_restored {
            message.push_str("  Your message was not sent; the draft is back in the composer.\n");
        }
        message.push_str(
            "  Choose an available session, then send your message again.\n  No model or tool ran.",
        );
        ui.show_error(&message);
        return;
    }
    let code = failure.partial.error_code.as_deref();
    if matches!(
        code,
        Some(
            "session_writer_conflict"
                | "session_execution_slot_occupied"
                | "session_execution_busy"
        )
    ) {
        use astra_services::session_context_coordinator::SessionExecutionBlocker;
        let metadata = failure.partial.error_metadata.as_ref();
        let session_id = metadata
            .and_then(|m| m["session_id"].as_str())
            .or(failure.partial.session_id.as_deref())
            .or(state.session_id.as_deref());
        let blocker = metadata.and_then(|m| {
            serde_json::from_value::<SessionExecutionBlocker>(m["execution_blocker"].clone()).ok()
        });
        let cursor_changed = code == Some("session_writer_conflict")
            && metadata.and_then(|m| m["recovery_action"].as_str()) == Some("retry_session");
        let mut message = if let Some(blocker) = blocker {
            format!("This session is busy because {}.\n", blocker.explanation())
        } else if cursor_changed {
            "This conversation was updated before your message could be sent.\n".into()
        } else if code == Some("session_execution_busy") {
            "This session is busy.\n".into()
        } else {
            "Another task is still using this conversation.\n".into()
        };
        message.push_str(if draft_restored {
            "Your new message was not sent. Your draft has been kept.\n"
        } else {
            "Your new message was not sent.\n"
        });
        let recovery = if blocker == Some(SessionExecutionBlocker::WriterOrReservation) {
            "Retry after the current write finishes.".to_owned()
        } else if cursor_changed {
            "Send the draft again in this session.".to_owned()
        } else {
            workbench_status_hint(ui, state.session_id.as_deref(), session_id)
                .map(str::to_owned)
                .unwrap_or_else(|| {
                    crate::cli::stream::streaming_types::session_execution_recovery(
                        session_id, None,
                    )
                })
        };
        message.push_str(&recovery);
        ui.show_error(&message);
        return;
    }
    let mut message = format!("{}\n", failure.error);
    message.push_str(&admission_rejection_message(draft_restored));
    message.push_str("  No model or tool ran.");
    ui.show_error(&message);
}

fn admission_rejection_message(draft_restored: bool) -> String {
    let mut message = String::from("Request rejected before execution\n");
    if draft_restored {
        message.push_str("  Your message was not sent; the draft is back in the composer.\n");
    } else {
        message.push_str("  Your message was not sent; review the error before retrying.\n");
    }
    message
}

fn append_provider_details(message: &mut String, metadata: &serde_json::Value) {
    use astra_core::error_kind::{ProviderStreamDiagnostic, validated_stream_failure_reason};
    if let Some(reason) = metadata["stream_failure_reason"]
        .as_str()
        .and_then(validated_stream_failure_reason)
    {
        message.push_str(&format!("\nStream · {reason}"));
    }
    if let Some(status @ 100..=599) = metadata["provider_http_status"].as_u64() {
        message.push_str(&format!(" · HTTP {status}"));
    }
    if let Some(d) = ProviderStreamDiagnostic::from_value(&metadata["provider_diagnostic"]) {
        if d.policy.is_none()
            && d.code.label().is_none()
            && d.error_type.label().is_none()
            && d.event_status.is_none()
        {
            message.push_str("\nThe provider gave no reason Astra could verify.");
            if metadata["provider_request_id"]
                .as_str()
                .and_then(astra_core::validated_llm_provider_request_id)
                .is_some()
            {
                message.push_str(" Give the request ID to the provider for investigation.");
            }
        }
        message.push_str(&format!(
            "\nProvider event · code {} · type {}",
            d.code.description(),
            d.error_type.description()
        ));
        if let Some(status) = d.event_status {
            let meaning = match status {
                401 | 403 => "access denied",
                402 => "payment required",
                408 | 504 => "request timed out",
                413 => "request too large",
                429 => "request rate or quota limit",
                500..=599 => "provider or gateway failure",
                _ => "request rejected",
            };
            message.push_str(&format!(" · status {status} ({meaning})"));
        }
        if let Some(id) = d.fingerprint {
            message.push_str(&format!(" · reference {id}"));
        }
    }
    if let Some(delivery) =
        astra_core::error_kind::StreamDeliveryEvidence::from_value(&metadata["stream_delivery"])
    {
        use astra_core::error_kind::StreamDeliveryEvidence::*;
        message.push_str("\nStream evidence · ");
        message.push_str(match delivery {
            NoOutputObserved => "No answer or tool call observed before the error.",
            ReasoningOnly => "Only reasoning observed before the error.",
            AssistantText => "Answer text had already started.",
            ToolSelection => {
                "The model had started a tool call. Execution is not confirmed by this event."
            }
            UnverifiedFrame => "A stream frame could not be verified.",
            UnverifiedEvent => "A stream event could not rule out output.",
            ResponseIdChanged => "The response ID changed during streaming.",
            ExtraData => "Additional data followed the error.",
            TailTimeout => "Timed out waiting for the stream to close.",
            TailInterrupted => "The stream was interrupted before closure could be verified.",
        });
    }
}

fn provider_policy_message(metadata: &serde_json::Value) -> Option<&'static str> {
    astra_core::error_kind::ProviderStreamDiagnostic::from_value(&metadata["provider_diagnostic"])?
        .policy_message()
}

// Revalidate the local journal before displaying any provider fields.
pub(crate) fn last_provider_details(state: &SessionState) -> Option<String> {
    let event = state.last_turn_event.as_ref()?;
    if event.event_type != session_journal::JournalEventType::TurnError
        || event.session_id.as_ref()? != state.session_id.as_ref()?
        || event.turn != Some(state.turn)
    {
        return None;
    }
    let metadata = event.metadata.as_ref()?;
    let kind = astra_core::ErrorKind::parse_tag(metadata["error_kind"].as_str()?)?;
    let provider = astra_services::models::ModelErrorMetadata::from_details(
        metadata["provider"].as_object()?,
    )?
    .wire_fields();
    let mut message = format!("Last model request · {}", kind.as_str());
    if let Some(block) = provider
        .get("recovery_block")
        .and_then(serde_json::Value::as_str)
    {
        message.push_str(&format!(" · recovery blocked ({block})"));
    }
    if let Some(id) = provider
        .get("provider_request_id")
        .and_then(serde_json::Value::as_str)
    {
        message.push_str(&format!("\nRequest · {id}"));
    }
    let provider = serde_json::Value::Object(provider);
    if kind == astra_core::ErrorKind::ProviderFailure
        && let Some(reason) = provider_policy_message(&provider)
    {
        message.push_str(&format!("\n{reason}"));
    }
    append_provider_details(&mut message, &provider);
    Some(message)
}

fn stopped_model_request(failure: &crate::TurnFailure) -> Option<String> {
    use astra_turn_core::chat_turn_sse_dispatch::DurableRunTerminalStatus;
    let partial = &failure.partial;
    let terminal = partial.observed_run_terminal.as_ref()?;
    if terminal.status != DurableRunTerminalStatus::Failed
        || partial.run_id.as_deref() != Some(terminal.run_id.as_str())
    {
        return None;
    }
    use astra_core::ErrorKind;
    use astra_core::error_kind::ProviderRecoveryBlock;
    let policy = partial
        .error_metadata
        .as_ref()
        .and_then(provider_policy_message)
        .filter(|_| terminal.error_kind == Some(ErrorKind::ProviderFailure));
    let mut message = match terminal.error_kind? {
        ErrorKind::ProviderFailure => policy.unwrap_or_else(|| {
            if partial
                .error_metadata
                .as_ref()
                .is_some_and(|m| m["stream_failure_reason"] == "provider_error_event")
            {
                "The provider opened the stream, then returned an error."
            } else {
                "The provider stopped the response."
            }
        }),
        ErrorKind::StreamTransport if partial.error_metadata.as_ref().is_some_and(|m| m["stream_failure_reason"] == "timeout_before_headers") => {
            "The connection timed out before response headers arrived. The provider may have received the request."
        }
        ErrorKind::StreamTransport if partial.error_metadata.as_ref().is_some_and(|m| m["stream_failure_reason"] == "eof_before_headers") => {
            "The connection closed before response headers arrived. The provider may have received the request."
        }
        ErrorKind::StreamTransport | ErrorKind::StreamIdle => {
            "The model response was interrupted and this run stopped."
        }
        ErrorKind::ProviderDeadline if terminal.recovery_block.is_some() => {
            "The model request timed out and this run stopped."
        }
        ErrorKind::ServerError if terminal.recovery_block.is_some() => {
            "The model provider reported an error and this run stopped."
        }
        _ => return None,
    }
    .to_owned();
    // A failed root can carry only the local tool receipts. Label those
    // observations without turning an incomplete list into a run total.
    let ledger = partial.canonical_tool_outcomes();
    let tools = ledger.cloned().unwrap_or_else(|| {
        session_journal::ToolOutcomeSummary::from_records(&partial.tool_call_records)
    });
    let unknown = tools.unknown.saturating_add(tools.started_unknown);
    if ledger.is_none() && tools.requested < partial.tool_calls_count {
        message.push_str(&format!(
            "\nLocal records cover {} requests. Astra observed at least {} tool requests.",
            tools.requested, partial.tool_calls_count
        ));
    }
    if tools.requested > 0 {
        let label = if ledger.is_some() {
            "Tool calls"
        } else {
            "Observed tool calls"
        };
        message.push_str(&format!(
            "\n{label} · {} succeeded · {} failed",
            tools.succeeded, tools.failed
        ));
        for (count, label) in [
            (tools.rejected, "rejected"),
            (tools.reused, "reused"),
            (tools.suppressed, "suppressed"),
            (tools.deferred, "deferred"),
        ] {
            if count > 0 {
                message.push_str(&format!(" · {count} {label}"));
            }
        }
        if ledger.is_some() || unknown > 0 {
            message.push_str(&format!(" · {unknown} unconfirmed"));
        }
    }
    if unknown > 0 {
        message.push_str("\nCheck the effects of unconfirmed calls before repeating them.");
    } else if ledger.is_none() && (partial.tool_calls_count > 0 || tools.requested > 0) {
        message.push_str("\nCheck prior tool results before repeating any actions.");
    }
    message.push('\n');
    message.push_str(match terminal.recovery_block {
        Some(ProviderRecoveryBlock::InsufficientCooldownTime) =>
            "Too little time remained for the retry delay. Astra stopped without retrying.",
        Some(ProviderRecoveryBlock::RecoveryExhausted) if policy.is_some() =>
            "The retry has been used. If you think this was a mistake, ask the provider to review it.",
        _ if policy.is_some() => "Astra stopped without another attempt. If you think this was a mistake, ask the provider to review it.",
        Some(ProviderRecoveryBlock::MissingRecoveryEvidence) | None if terminal.error_kind == Some(ErrorKind::ProviderFailure) => {
            "Astra could not confirm a temporary failure and did not retry automatically.\nAsk why it stopped, continue in this session, or switch with /model. See /session status details."
        }
        Some(ProviderRecoveryBlock::RecoveryExhausted) => {
            "Astra already tried to recover once. Continue in this session or try another model."
        }
        Some(ProviderRecoveryBlock::NoTurnsRemaining) => {
            "No turns remained for automatic recovery. Continue in this session."
        }
        Some(ProviderRecoveryBlock::OutputOrUncertainDelivery) => {
            "Astra could not rule out partial output. Review it before continuing in this session."
        }
        Some(ProviderRecoveryBlock::DoneBeforeTerminal) => {
            "The provider ended the stream before confirming completion. Continue in this session."
        }
        Some(_) => "Astra could not confirm that retrying was safe. Continue in this session.",
        None => "Ask Astra to continue in this session, or use /model to switch models first.",
    });
    message.push_str(crate::cli::ui_adapter::ERROR_DETAILS);
    message.push_str(&failure.error);
    if let Some(metadata) = &partial.error_metadata {
        append_provider_details(&mut message, metadata);
    }
    Some(message)
}

pub(crate) fn report_turn_failure(
    state: &mut SessionState,
    profile: Option<&str>,
    line: &str,
    failure: &crate::TurnFailure,
    turn_start: Instant,
    ui: &mut dyn crate::cli::ui_adapter::ReplUiAdapter,
) {
    // Only the callback owner can identify its diagnostics. A provider error
    // may contain the same heading, including in the same failed turn.
    let delivery = failure
        .partial
        .callback_failure
        .as_ref()
        .and_then(|callback| {
            let (summary, details) = callback
                .message
                .split_once(crate::cli::ui_adapter::ERROR_DETAILS)?;
            Some((
                failure.error.replacen(&callback.message, summary, 1),
                details,
            ))
        });
    let error_kind = failure
        .partial
        .failure_kind
        .unwrap_or_else(|| astra_core::ClassifiedError::from(failure.error.clone()).kind);
    // Use the same bounded projection for live continuation and journal replay.
    let provider = failure
        .partial
        .error_metadata
        .as_ref()
        .and_then(serde_json::Value::as_object)
        .and_then(astra_services::models::ModelErrorMetadata::from_details)
        .map(|provider| serde_json::Value::Object(provider.wire_fields()));
    let policy_guidance = provider
        .as_ref()
        .filter(|_| {
            error_kind == astra_core::ErrorKind::ProviderFailure
                && !failure.partial.prior_admission_ambiguous
                && failure.partial.callback_failure.is_none()
        })
        .and_then(astra_turn_core::interruption::provider_policy_guidance);
    let user_error = delivery
        .as_ref()
        .map(|(summary, _)| summary.as_str())
        .or(policy_guidance.as_deref())
        .unwrap_or(&failure.error);
    if failure.partial.prior_admission_ambiguous {
        ui.show_error("  Server execution state is unknown: a dispatched request may have run without a confirmed outcome. Inspect the session before retrying; do not resend the message until its execution state is confirmed.");
    } else if failure.partial.callback_failure.is_some() {
        // A freshly admitted first turn binds its server session below.
        let session = failure.partial.session_id.as_deref();
        let workbench = workbench_status_hint(ui, state.session_id.as_deref().or(session), session);
        let mut message = user_error.to_owned();
        if failure.partial.observed_run_terminal.is_none() {
            message.push('\n');
            let hint = workbench.map(str::to_owned).unwrap_or_else(|| {
                crate::cli::stream::streaming_types::session_execution_recovery(
                    session,
                    failure.partial.run_id.as_deref(),
                )
            });
            message.push_str(&hint);
        }
        if let Some((_, details)) = &delivery {
            if workbench.is_some() {
                message.push_str("\nFor technical details, use /session status details.");
            } else {
                message.push_str(crate::cli::ui_adapter::ERROR_DETAILS);
                message.push_str(details);
            }
        }
        ui.show_error(&message);
    } else if is_llm_provider_auth_error(&failure.error) {
        ui.show_error("  LLM provider credentials invalid — check model API key configuration.");
    } else if is_auth_error(&failure.error) {
        ui.show_error("  Session expired. Run /login to refresh.");
    } else if let Some(message) = stopped_model_request(failure) {
        ui.show_error(&message);
    } else if failure.partial.observed_run_terminal.is_none()
        && failure.partial.run_id.is_some()
        && matches!(
            failure.partial.failure_kind,
            Some(astra_core::ErrorKind::StreamIdle | astra_core::ErrorKind::StreamTransport)
        )
        && ui.current_session_status_hint().is_some()
    {
        ui.show_error(&format!(
            "The connection to the task was interrupted. It may still be running.\nYou can send your next message here; Astra can queue it if the server confirms the session is busy.\n{}",
            failure.error
        ));
    } else {
        ui.show_error(&format!(
            "  {} {}",
            crate::cli::theme::icon_err(),
            user_error
        ));
    }
    if let Some(observation) = failure.partial.cancel_context_not_saved
        && let Some(notice) = super::turn_cancellation::cancelled_context_notice(observation)
    {
        ui.show_warning(notice);
    }

    // A failed turn can still be a real, resumable session. Publish the
    // profile pointer at the first authoritative admission boundary (the
    // server session plus its physical Run), while keeping pure admission
    // rejections out of recovery state. Waiting for success here would lose
    // the only recovery pointer after provider/tool/stream failures.
    if !failure.partial.admission_rejected
        && failure
            .partial
            .run_id
            .as_deref()
            .is_some_and(|run_id| !run_id.trim().is_empty())
        && let Some(session_id) = failure
            .partial
            .session_id
            .as_deref()
            .filter(|session_id| !session_id.trim().is_empty())
    {
        persist_profile_last_session_or_warn(
            profile,
            session_id,
            "turn_failure_reporting:admitted_turn_failure",
        );
    }

    if state.journal.is_none()
        && let Some(sid) = failure
            .partial
            .session_id
            .as_deref()
            .filter(|session_id| !session_id.is_empty())
    {
        session_startup::initialize_journal_pub(state, sid);
        state.set_session_id(sid.to_string());
    }

    super::turn_runtime_state::update_from_turn_failure(state, failure);

    let mut err_event = session_journal::JournalEvent::turn_error(
        state.session_id.as_deref(),
        state.turn + 1,
        astra_core::model_override::normalize_model_override(state.model.as_deref()),
        line,
        user_error,
        turn_start.elapsed().as_millis() as u64,
    );
    {
        let mut metadata = serde_json::json!({
            "error_kind": error_kind.as_str(),
            "retryable": error_kind.is_retryable(),
            "guidance": policy_guidance.as_deref().unwrap_or_else(|| error_kind.guidance()),
            "stall_count": failure.partial.stall_events.len(),
            "verdict_count": failure.partial.verdict_events.len(),
            "has_local_runtime_checkpoint": failure.partial.last_heavy_checkpoint.is_some(),
            "partial_tool_calls": failure.partial.tool_calls_count,
            "tool_outcomes": failure.partial.tool_outcomes,
        });
        if let Some(provider) = provider {
            metadata["provider"] = provider;
        }
        if let Some((_, details)) = delivery {
            metadata["tool_delivery_details"] = details.into();
        }
        err_event.metadata = Some(metadata);
    }
    crate::cli::stream::streaming_types::apply_partial_turn_data_to_error_event(
        &mut err_event,
        &failure.partial,
    );
    err_event = err_event.with_turn_inputs(
        &failure.partial.run_transcript_messages,
        &failure.partial.applied_user_intents,
    );
    // This producer owns the root turn; missing admission identity remains
    // unknown rather than being inferred from a user message or turn number.
    err_event.producer_scope = failure
        .partial
        .run_id
        .as_ref()
        .filter(|run_id| !run_id.trim().is_empty())
        .map(|run_id| session_journal::JournalProducerScope {
            run_id: run_id.clone(),
            parent_run_id: None,
            agent_id: Some("root".into()),
            local_turn: None,
        });

    // The live continuation and restart hydration must be byte-for-byte the
    // same projection of the same durable TurnError fact. Partial assistant
    // output remains diagnostic evidence, never canonical conversation input.
    state
        .history
        .extend(crate::cli::session::session_runtime::turn_error_history_pairs(&err_event));

    if let Some(journal) = state.journal.as_ref() {
        let primary = journal.append(&err_event);
        let mut transcript_events = crate::cli::stream::streaming_types::root_run_transcript_events(
            state.session_id.as_deref(),
            failure.partial.run_id.as_deref(),
            &failure.partial.run_transcript_messages,
        );
        // Never publish a trace for a retry or a missing primary turn.
        if primary.is_ok()
            && !session_journal::journal_content_redact_enabled()
            && let Some((_, trace)) = &failure.partial.pending_context_assembly_trace
        {
            transcript_events.push(
                session_journal::JournalEvent::context_assembly_recorded(
                    state.session_id.as_deref(),
                    state.turn + 1,
                    trace.clone(),
                )
                .with_run_id(failure.partial.run_id.as_deref()),
            );
        }
        // Preserve independent transcript evidence even if the primary write failed.
        let details = journal.append_bulk(&transcript_events);
        for (part, result) in [("turn", primary), ("run details", details)] {
            if let Err(error) = result {
                let message = format!("failed to persist interrupted {part}: {error}");
                tracing::warn!(%error, "{message}");
                ui.show_error(&format!("  {} {message}", crate::cli::theme::icon_err()));
                state.session_persistence_error =
                    Some(match state.session_persistence_error.take() {
                        Some(existing) => format!("{existing}; {message}"),
                        None => message,
                    });
            }
        }
        // Even a failed append may have written complete records.
        schedule_journal_ingestion(journal);
    }

    state.last_turn_event = Some(err_event);

    // A final failed settlement still consumed a user-visible turn. Keep the
    // local turn cursor aligned with the turn_error written above so the next
    // bridge request cannot reuse a stale explicit session_turn.
    state.turn += 1;
    if let Some((_, trace)) = &failure.partial.pending_context_assembly_trace {
        super::turn_commit::cache_pending_context_assembly_trace(state, trace);
    }

    if !failure.partial.partial_text.is_empty() {
        state.last_response = Some(failure.partial.partial_text.as_str().into());
    }
}

#[cfg(test)]
mod tests {
    use super::{admission_rejection_message, report_admission_rejection, report_turn_failure};
    use crate::cli::session::session_state::SessionState;
    use crate::tests::heavy_checkpoint_with_runtime_state;
    use astra_services::session_journal;
    use std::time::Instant;

    #[test]
    fn stopped_stream_preserves_diagnostics_and_uses_only_confirmed_tool_counts() {
        use astra_turn_core::chat_turn_sse_dispatch::durable_run_terminal_from_event;
        let terminal = |kind: &str| {
            let event = astra_services::runs::transform_run_event_for_client(serde_json::json!({
                "event_type":"run_finished",
                "data":{"run_id":"run-1","status":"failed","owner_generation":1,"error_kind":kind,
                    "source":"provider_recovery",
                    "recovery_block":"recovery_exhausted"}
            }));
            durable_run_terminal_from_event(&event).unwrap()
        };
        let mut failure = crate::TurnFailure {
            error: "[stream_transport] model stream ended (request_id=req_test)".into(),
            partial: crate::PartialTurnData {
                run_id: Some("run-1".into()),
                observed_run_terminal: terminal("stream_transport"),
                tool_calls_count: 68,
                tool_outcomes: Some(session_journal::ToolOutcomeSummary {
                    requested: 68,
                    executed: 68,
                    succeeded: 64,
                    failed: 4,
                    ..Default::default()
                }),
                ..Default::default()
            },
        };
        failure.partial.error_metadata = Some(serde_json::json!({
            "source":"provider_response", "stream_failure_reason":"connection_reset",
            "stream_delivery":"tool_selection"
        }));
        let message = super::stopped_model_request(&failure).unwrap();
        assert!(message.contains("The model had started a tool call"));
        assert!(!message.contains("Provider event"));
        failure.partial.error_metadata = Some(serde_json::json!({
            "source":"provider_recovery","stream_failure_reason":"eof_before_headers"
        }));
        let message = super::stopped_model_request(&failure).unwrap();
        assert!(message.contains("before response headers"));
        assert!(message.contains("may have received"));
        assert!(message.contains("already tried to recover once"));
        failure.partial.error_metadata = Some(serde_json::json!({
            "source":"provider_recovery","stream_failure_reason":"timeout_before_headers"
        }));
        let message = super::stopped_model_request(&failure).unwrap();
        assert!(message.contains("timed out before response headers"));
        assert!(message.contains("may have received"));
        failure.partial.error_metadata = None;
        let message = super::stopped_model_request(&failure).unwrap();
        assert!(message.contains("run stopped"));
        assert!(message.contains("64 succeeded · 4 failed · 0 unconfirmed"));
        assert!(message.contains("already tried to recover once"));
        assert!(message.ends_with(&failure.error));
        let tools = failure.partial.tool_outcomes.as_mut().unwrap();
        tools.started_unknown = 1;
        tools.succeeded -= 1;
        for (kind, explanation) in [
            ("stream_transport", "interrupted"),
            ("stream_idle", "interrupted"),
            ("provider_deadline", "timed out"),
            ("server_error", "provider reported an error"),
        ] {
            failure.partial.observed_run_terminal = terminal(kind);
            let message = super::stopped_model_request(&failure).unwrap();
            assert!(message.contains(explanation));
            assert!(message.contains("already tried to recover once"));
            assert!(message.contains("effects of unconfirmed calls"));
        }
        failure
            .partial
            .observed_run_terminal
            .as_mut()
            .unwrap()
            .recovery_block = None;
        assert!(super::stopped_model_request(&failure).is_none());
        failure
            .partial
            .observed_run_terminal
            .as_mut()
            .unwrap()
            .error_kind = Some(astra_core::ErrorKind::ProviderFailure);
        failure.partial.error_metadata = Some(serde_json::json!({
            "stream_failure_reason":"provider_error_event", "provider_http_status":200,
            "provider_request_id":"req_0123456789abcdef",
            "provider_diagnostic":{"code":"unrecognized","error_type":"unrecognized","fingerprint":123},
            "message":"private upstream text"
        }));
        let message = super::stopped_model_request(&failure).unwrap();
        assert!(message.contains("Stream · provider_error_event · HTTP 200"));
        assert!(message.contains("Give the request ID to the provider"));
        assert!(message.contains("reference 123"));
        failure.partial.error_metadata.as_mut().unwrap()["provider_diagnostic"]["event_status"] =
            503.into();
        let with_status = super::stopped_model_request(&failure).unwrap();
        assert!(with_status.contains("status 503 (provider or gateway failure)"));
        assert!(!with_status.contains("Give the request ID"));
        failure.partial.error_metadata.as_mut().unwrap()["provider_diagnostic"] = serde_json::json!({
            "code":{"recognized":"cyber_policy"},"error_type":{"recognized":"invalid_request_error"},"policy":"cybersecurity"
        });
        let policy = super::stopped_model_request(&failure).unwrap();
        assert!(policy.contains("cybersecurity policy") && !policy.contains("switch with /model"));
        assert!(!policy.contains("private upstream text"));
        failure
            .partial
            .observed_run_terminal
            .as_mut()
            .unwrap()
            .recovery_block =
            Some(astra_core::error_kind::ProviderRecoveryBlock::InsufficientCooldownTime);
        assert!(
            super::stopped_model_request(&failure)
                .unwrap()
                .contains("Too little time")
        );
        assert!(!message.contains("private upstream text"));
        assert!(message.contains("did not retry automatically"));
        assert!(message.contains("continue in this session"));
        assert!(message.contains("effects of unconfirmed calls"));
        failure.partial.observed_run_terminal = terminal("stream_transport");
        failure.partial.tool_calls_count = 69;
        assert!(
            !super::stopped_model_request(&failure)
                .unwrap()
                .contains("succeeded")
        );
        failure.partial.tool_outcomes = None;
        failure.partial.tool_call_records = [true, false]
            .map(|ok| session_journal::ToolCallRecord {
                name: "bash".into(),
                ok,
                disposition: Some(session_journal::ToolCallDisposition::Executed),
                ..Default::default()
            })
            .to_vec();
        failure
            .partial
            .tool_call_records
            .push(session_journal::ToolCallRecord {
                name: "read_file".into(),
                disposition: Some(session_journal::ToolCallDisposition::Rejected),
                ..Default::default()
            });
        let observed = super::stopped_model_request(&failure).unwrap();
        assert!(observed.contains("Local records cover 3 requests."));
        assert!(observed.contains("at least 69 tool requests"));
        assert!(!observed.contains("of 69"));
        assert!(observed.contains("1 rejected"));
        assert!(observed.contains("Observed tool calls · 1 succeeded · 1 failed"));
        assert!(!observed.contains("0 unconfirmed"));
        assert!(failure.partial.canonical_tool_outcomes().is_none());
        failure.partial.run_id = Some("other".into());
        assert!(super::stopped_model_request(&failure).is_none());
        failure.partial.observed_run_terminal = None;
        assert!(super::stopped_model_request(&failure).is_none());
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn tui_stream_failure_explains_the_remote_run_can_still_be_active() {
        use crate::tui::{TuiAppEvent, ui_adapter::TuiUiAdapter};
        let (_sessions, _journal) = crate::tests::isolated_sessions_dir();
        let _credentials = crate::tests::isolate_credentials();
        let (tx, mut rx) = tokio::sync::mpsc::channel(8);
        let mut ui = TuiUiAdapter::new(tx, Default::default(), "submission", None, None);
        let mut state = SessionState {
            session_id: Some("session-1".into()),
            ..SessionState::default()
        };
        let failure = crate::TurnFailure {
            error: "stream idle timeout after 300000ms".into(),
            partial: crate::PartialTurnData {
                session_id: Some("session-1".into()),
                run_id: Some("run-1".into()),
                failure_kind: Some(astra_core::ErrorKind::StreamIdle),
                ..Default::default()
            },
        };
        report_turn_failure(&mut state, None, "hello", &failure, Instant::now(), &mut ui);
        let TuiAppEvent::TurnError(message) = rx.try_recv().unwrap() else {
            panic!("expected the interrupted task message");
        };
        assert!(message.contains("may still be running"));
        assert!(message.contains("next message"));
        assert!(message.contains("stream idle timeout"));
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn callback_recovery_keeps_diagnostics_local_and_scopes_the_next_action() {
        use crate::tui::{TuiAppEvent, ui_adapter::TuiUiAdapter};
        let (_sessions, _journal) = crate::tests::isolated_sessions_dir();
        let _credentials = crate::tests::isolate_credentials();
        let (tx, mut rx) = tokio::sync::mpsc::channel(4);
        let mut ui = TuiUiAdapter::new(tx, Default::default(), "submission", None, None);
        let mut state = SessionState::default();
        let raw = format!(
            "Bash reported success on this device.{}HTTP 405 · request-id-42",
            crate::cli::ui_adapter::ERROR_DETAILS
        );
        let mut failure = crate::TurnFailure {
            error: format!(
                "Provider diagnostic{}provider-only\n{raw}",
                crate::cli::ui_adapter::ERROR_DETAILS
            ),
            partial: crate::PartialTurnData {
                callback_failure: Some(astra_core::ClassifiedError::new(
                    astra_core::ErrorKind::Unknown,
                    raw,
                )),
                session_id: Some("session-1".into()),
                run_id: Some("run-1".into()),
                ..Default::default()
            },
        };
        report_turn_failure(
            &mut state,
            None,
            "original",
            &failure,
            Instant::now(),
            &mut ui,
        );
        let TuiAppEvent::TurnError(feedback) = rx.try_recv().unwrap() else {
            panic!("expected recovery");
        };
        assert!(feedback.contains("Bash reported success") && feedback.contains("provider-only"));
        assert!(feedback.contains("Alt+S") && feedback.contains("/session status details"));
        assert!(!feedback.contains("HTTP") && !feedback.contains("request-id-42"));
        assert_eq!(
            state.last_turn_event.as_ref().unwrap().error.as_deref(),
            Some(
                "Provider diagnostic\n\nTechnical details\nprovider-only\nBash reported success on this device."
            )
        );

        assert_eq!(
            super::last_tool_delivery_details(&state),
            Some("HTTP 405 · request-id-42")
        );
        state.set_session_id("other-session");
        assert_eq!(super::last_tool_delivery_details(&state), None);

        // A shell user with only a run ID still gets a usable command and support evidence.
        failure.partial.session_id = None;
        let mut line = crate::tests::TestUi::default();
        report_turn_failure(
            &mut SessionState::default(),
            None,
            "original",
            &failure,
            Instant::now(),
            &mut line,
        );
        assert!(line.errors[0].contains("astra session status --run run-1"));
        assert!(line.errors[0].contains("HTTP 405 · request-id-42"));

        failure.partial.callback_failure = None;
        failure.partial.session_id = Some("other-session".into());
        report_turn_failure(
            &mut state,
            None,
            "ordinary provider failure",
            &failure,
            Instant::now(),
            &mut line,
        );
        assert!(super::last_tool_delivery_details(&state).is_none());
    }

    #[test]
    #[serial_test::serial]
    fn callback_auth_failure_keeps_scoped_details_in_user_output() {
        let (_tmp, _guard) = crate::tests::isolated_sessions_dir();
        let mut state = SessionState::default();
        let mut ui = crate::tests::TestUi::default();
        let failure = crate::TurnFailure {
            error: "HTTP 401: callback request=req-a was not confirmed".into(),
            partial: crate::PartialTurnData {
                callback_failure: Some(astra_core::ClassifiedError::new(
                    astra_core::ErrorKind::Unknown,
                    "callback failed",
                )),
                ..Default::default()
            },
        };
        report_turn_failure(
            &mut state,
            None,
            "request",
            &failure,
            Instant::now(),
            &mut ui,
        );
        assert!(ui.errors.join("\n").contains("request=req-a"));
    }

    #[test]
    fn line_surface_does_not_claim_a_composer_restore() {
        let mut line_ui = crate::cli::ui_adapter::LineUiAdapter;
        assert!(!crate::cli::ui_adapter::ReplUiAdapter::restore_input(
            &mut line_ui,
            "draft",
            Some("session-current"),
        ));
        let message = admission_rejection_message(false);
        assert!(message.contains("review the error before retrying"));
        assert!(!message.contains("back in the composer"));
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn failed_settlement_drains_closed_fanout_guidance_before_turn_error_commit() {
        let (_tmp, _g) = crate::tests::isolated_sessions_dir();
        let sid = format!("failed-guidance-tail-{}", uuid::Uuid::new_v4());
        let control = crate::cli::turn::local_run_control::LocalRunControl::shared();
        control.expect_remote_user_intent_disposition("intent-failed-tail", 1);
        control.record_remotely_applied_user_intent(
            crate::cli::stream::streaming_types::AppliedStreamUserIntent {
                intent_id: "intent-failed-tail".into(),
                delivery: astra_turn_types::UserIntentDelivery::GuideCurrentRun,
                status: astra_turn_types::UserIntentStatus::Applied,
                event_index: 23,
                content: "stop old work".into(),
            },
        );
        let mut state = SessionState {
            journal: Some(session_journal::JournalWriter::new(&sid).unwrap()),
            session_id: Some(sid),
            ..Default::default()
        };
        *astra_core::sync_poison::recover_mutex_lock(&state.active_turn_local_run_control) =
            Some(control);
        let _credentials = crate::tests::isolate_credentials();
        let mut credentials = crate::cli::cli_config::cli_utils::CredentialsFile::default();
        credentials.profiles.insert(
            "default".into(),
            crate::cli::cli_config::cli_utils::Profile {
                access_token: Some("synthetic-observed-token".into()),
                ..Default::default()
            },
        );
        crate::cli::cli_config::cli_utils::save_credentials(&credentials).unwrap();
        let server = wiremock::MockServer::start().await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let usage =
            astra_turn_types::CanonicalTokenUsage::new(Some(17), None, None, Some(3)).unwrap();
        let mut failure = crate::TurnFailure {
            error: "callback failed".into(),
            partial: crate::PartialTurnData {
                run_id: Some("closed-failure".into()),
                prompt_tokens: 17,
                completion_tokens: 3,
                qualified_usage: Some(usage),
                applied_user_intents: vec![
                    crate::cli::stream::streaming_types::AppliedStreamUserIntent {
                        intent_id: "intent-newer".into(),
                        delivery: astra_turn_types::UserIntentDelivery::GuideCurrentRun,
                        status: astra_turn_types::UserIntentStatus::Applied,
                        event_index: 30,
                        content: "newer instruction".into(),
                    },
                ],
                ..Default::default()
            },
        };
        let ctx = crate::cli::turn::turn_entry::TurnContext {
            api: &api,
            profile: None,
            post_commit_tx: None,
            run_observer: None,
            admission: None,
            explain_analyze_terminal_degraded: None,
        };
        let mut ui = crate::tests::TestUi::default();
        let bound_session = state.session_id.clone().unwrap();
        let mut dispatch = crate::cli::turn::turn_settlement::TurnDispatch {
            ctx: &ctx,
            line: "original",
            restore_line: None,
            effective_line: "original",
            user_intent: "original",
            input_runtime_required_texts: &[],
            input_runtime_volatile_texts: &[],
            token: "synthetic-observed-token",
            session_id: &bound_session,
            admitted_server_turn: None,
            semantic_query_override: None,
            turn_start: Instant::now(),
            ui: &mut ui,
            turn_usage_sink: None,
            auth_owner: None,
        };
        crate::cli::turn::turn_settlement::settle_failed_turn(
            &mut state,
            &mut dispatch,
            &mut failure,
        )
        .await;
        assert!(
            server.received_requests().await.unwrap().is_empty(),
            "failure reporting must not query accounting or refresh tokens"
        );
        assert_eq!(failure.partial.qualified_usage, Some(usage));
        assert_eq!(failure.partial.prompt_tokens, 17);
        assert_eq!(failure.partial.completion_tokens, 3);
        let event = state.last_turn_event.as_ref().unwrap();
        assert_eq!(
            event.metadata.as_ref().unwrap()["token_usage_qualified"],
            true
        );
        assert_eq!(event.tokens_in, Some(17));

        let intents = state
            .last_turn_event
            .as_ref()
            .and_then(|event| event.metadata.as_ref())
            .and_then(|metadata| metadata.get("user_intents"))
            .and_then(serde_json::Value::as_array)
            .expect("durable applied guidance");
        assert_eq!(intents[0]["intent_id"], "intent-failed-tail");
        assert_eq!(intents[0]["content"], "stop old work");
        assert_eq!(intents[1]["intent_id"], "intent-newer");
        assert_eq!(
            state.history,
            vec![
                (
                    "original".to_string(),
                    "[Previous turn failed: callback failed]".to_string()
                ),
                (
                    "stop old work".to_string(),
                    "[Previous turn failed: callback failed]".to_string()
                ),
                (
                    "newer instruction".to_string(),
                    "[Previous turn failed: callback failed]".to_string()
                ),
            ],
            "the online continuation must retain the same original+guidance facts as restart"
        );
    }

    #[test]
    fn report_turn_failure_persists_filtered_partial_metrics() {
        let qualified = session_journal::ToolOutcomeSummary {
            requested: 2,
            executed: 1,
            succeeded: 1,
            suppressed: 1,
            ..Default::default()
        };
        let mismatched = session_journal::ToolOutcomeSummary {
            requested: 3,
            executed: 1,
            succeeded: 1,
            suppressed: 2,
            ..Default::default()
        };
        // Two retained records do not prove complete run accounting. Only
        // the qualified aggregate may supply the journal's executed count.
        for (tool_outcomes, expected_count, expected_outcomes) in [
            (Some(qualified.clone()), Some(1), Some(qualified)),
            (None, None, None),
            (Some(mismatched), None, None),
        ] {
            let (_tmp, _g) = crate::tests::isolated_sessions_dir();
            let sid = format!("test-turn-failure-{}", uuid::Uuid::new_v4());
            let mut state = SessionState {
                journal: Some(session_journal::JournalWriter::new(&sid).unwrap()),
                session_id: Some(sid.clone()),
                model: Some("gpt-5".into()),
                ..Default::default()
            };
            let failure = crate::TurnFailure {
                error: "provider failure".into(),
                partial: crate::PartialTurnData {
                    failure_kind: Some(astra_core::ErrorKind::ProviderFailure),
                    error_metadata: Some(serde_json::json!({
                        "source":"provider_response","stream_failure_reason":"provider_error_event",
                        "provider_diagnostic":{"code":{"recognized":"cyber_policy"},"error_type":"missing","policy":"cybersecurity"},
                        "message":"untrusted raw provider text"
                    })),
                    tool_call_records: vec![
                        session_journal::ToolCallRecord {
                            name: "bash".into(),
                            disposition: Some(session_journal::ToolCallDisposition::Suppressed),
                            skill_reentry_count: Some(1),
                            result_preview: Some(
                                "Skipped: the skill already completed this work.".into(),
                            ),
                            ..Default::default()
                        },
                        session_journal::ToolCallRecord {
                            name: "read_file".into(),
                            ok: true,
                            disposition: Some(session_journal::ToolCallDisposition::Executed),
                            result_preview: Some("contents".into()),
                            ..Default::default()
                        },
                    ],
                    tools_used: vec!["read_file".into()],
                    run_id: Some("run-failure-1".into()),
                    llm_rounds: Some(3),
                    prompt_tokens: 13,
                    completion_tokens: 7,
                    tool_calls_count: 2,
                    tool_outcomes,
                    partial_text: "Partial analysis".into(),
                    ..Default::default()
                },
            };

            report_turn_failure(
                &mut state,
                None,
                "show session metrics",
                &failure,
                Instant::now(),
                &mut crate::cli::ui_adapter::LineUiAdapter,
            );

            let event = state.last_turn_event.as_ref().expect("turn_error event");
            let metadata = event.metadata.as_ref().unwrap();
            assert!(
                metadata["guidance"]
                    .as_str()
                    .unwrap()
                    .contains("cybersecurity policy")
            );
            assert!(!metadata.to_string().contains("untrusted raw provider text"));
            assert_eq!(event.llm_rounds, Some(3));
            assert_eq!(event.tool_count, expected_count);
            assert_eq!(event.tool_outcomes, expected_outcomes);
            assert_eq!(event.turn, Some(1));
            assert_eq!(event.tools_used, Some(vec!["read_file".into()]));
            assert_eq!(event.tokens_in, None);
            assert_eq!(event.tokens_out, None);
            assert!(
                event
                    .metadata
                    .as_ref()
                    .unwrap()
                    .get("partial_tokens_in")
                    .is_none(),
                "an unqualified counter must not be published as token evidence"
            );
            assert_eq!(event.tool_calls.as_ref().map(Vec::len), Some(2));
            assert_eq!(
                state.turn, 1,
                "failed turn settlement must advance the local turn cursor"
            );
            assert_eq!(state.history.len(), 1);
            assert_eq!(
                state.history[0],
                (
                    "show session metrics".to_string(),
                    format!(
                        "[Previous turn failed: {}]",
                        metadata["guidance"].as_str().unwrap()
                    )
                ),
                "live continuation must use the same canonical TurnError projection as restart"
            );
            assert_eq!(
                state.history,
                crate::cli::session::session_runtime::turn_error_history_pairs(event),
                "online and restart projections must remain byte-for-byte identical"
            );
            assert_eq!(state.last_response.as_deref(), Some("Partial analysis"));

            let events = session_journal::read_journal_for_owner(
                state.journal.as_ref().unwrap().owner_scope(),
                &sid,
            )
            .unwrap();
            let persisted = events.last().expect("persisted turn_error");
            assert_eq!(persisted.tool_count, expected_count);
            assert_eq!(persisted.tool_outcomes, expected_outcomes);
            assert_eq!(persisted.tools_used, Some(vec!["read_file".into()]));
            assert_eq!(persisted.tool_calls.as_ref().map(Vec::len), Some(2));
            assert_eq!(
                persisted.metadata.as_ref().unwrap()["run_id"],
                "run-failure-1"
            );
            let scope = persisted
                .producer_scope
                .as_ref()
                .expect("exact root producer");
            assert_eq!(scope.run_id, "run-failure-1");
            assert_eq!(scope.agent_id.as_deref(), Some("root"));
            assert!(scope.parent_run_id.is_none());
        }
    }

    #[test]
    fn image_only_failure_survives_journal_restore() {
        let (_tmp, _g) = crate::tests::isolated_sessions_dir();
        let sid = uuid::Uuid::new_v4().to_string();
        let mut state = SessionState {
            journal: Some(session_journal::JournalWriter::new(&sid).unwrap()),
            session_id: Some(sid.clone()),
            ..Default::default()
        };
        let failure = crate::TurnFailure {
            error: "provider stream ended".into(),
            partial: crate::PartialTurnData {
                run_id: Some("image-failure".into()),
                run_transcript_messages: vec![
                    serde_json::json!({"role":"user","content":"","image_count":1}),
                ],
                ..Default::default()
            },
        };
        report_turn_failure(
            &mut state,
            None,
            "",
            &failure,
            Instant::now(),
            &mut crate::tests::TestUi::default(),
        );
        assert_eq!(
            state.history,
            vec![(
                String::new(),
                "[Previous turn failed: provider stream ended]".into()
            )]
        );
        assert_eq!(
            crate::cli::session::session_runtime::restore_history_from_journal(&sid).unwrap(),
            state.history
        );
    }

    #[test]
    fn report_turn_failure_persists_no_context_previews_under_redaction() {
        // Run the real policy in isolation from tests sharing this process.
        if std::env::var(session_journal::ASTRA_JOURNAL_CONTENT_REDACT_ENV).as_deref() != Ok("1") {
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", std::thread::current().name().unwrap()])
                .env(session_journal::ASTRA_JOURNAL_CONTENT_REDACT_ENV, "1")
                .status()
                .unwrap();
            assert!(status.success());
            return;
        }
        let (_tmp, _g) = crate::tests::isolated_sessions_dir();
        let sid = "redacted-failed-context";
        let mut state = SessionState {
            session_id: Some(sid.into()),
            journal: Some(session_journal::JournalWriter::new(sid).unwrap()),
            ..Default::default()
        };
        let mut trace = astra_turn_core::context_assembly_trace::ContextAssemblyTrace::default();
        trace.memory.query = "private-memory-query".into();
        let failure = crate::TurnFailure {
            error: "provider stream ended".into(),
            partial: crate::PartialTurnData {
                pending_context_assembly_trace: Some((1, trace.to_json_value())),
                run_id: Some("failed-run".into()),
                ..Default::default()
            },
        };
        report_turn_failure(
            &mut state,
            None,
            "hello",
            &failure,
            Instant::now(),
            &mut crate::cli::ui_adapter::LineUiAdapter,
        );
        let events = session_journal::read_journal(sid).unwrap();
        assert!(
            events
                .iter()
                .any(|e| e.event_type == session_journal::JournalEventType::TurnError)
        );
        assert!(events.iter().all(|e| e.context_assembly_trace.is_none()));
        assert!(
            !std::fs::read_to_string(session_journal::journal_file_path(sid))
                .unwrap()
                .contains("private-memory-query")
        );
    }

    #[test]
    fn report_turn_failure_persists_captured_root_run_items() {
        let (_tmp, _g) = crate::tests::isolated_sessions_dir();
        let sid = format!("test-turn-failure-transcript-{}", uuid::Uuid::new_v4());
        let mut state = SessionState {
            journal: Some(session_journal::JournalWriter::new(&sid).unwrap()),
            session_id: Some(sid.clone()),
            model: Some("gpt-5".into()),
            ..Default::default()
        };
        let failure = crate::TurnFailure {
            error: "provider stream ended".into(),
            partial: crate::PartialTurnData {
                pending_context_assembly_trace: Some((
                    99,
                    astra_turn_core::context_assembly_trace::ContextAssemblyTrace {
                        session_id: sid.clone(),
                        turn_id: "failed-request".into(),
                        ..Default::default()
                    }
                    .to_json_value(),
                )),
                run_id: Some("run-root-failure-1".into()),
                partial_text: "partial answer".into(),
                run_transcript_messages: vec![
                    serde_json::json!({"role": "user", "content": "review this change"}),
                    serde_json::json!({"role": "assistant", "tool_calls": [{"id": "call-1"}]}),
                    serde_json::json!({"role": "tool", "tool_call_id": "call-1", "content": "partial result"}),
                ],
                ..Default::default()
            },
        };

        report_turn_failure(
            &mut state,
            None,
            "review this change",
            &failure,
            Instant::now(),
            &mut crate::cli::ui_adapter::LineUiAdapter,
        );

        let events = session_journal::read_journal_for_owner(
            state.journal.as_ref().unwrap().owner_scope(),
            &sid,
        )
        .expect("journal should be readable");
        let cached = state.latest_context_assembly_trace.as_ref().unwrap();
        assert_eq!(cached.local_turn, 1);
        assert_eq!(cached.trace.turn_id, "failed-request");
        let recorded = events
            .iter()
            .find(|event| event.context_assembly_trace.is_some())
            .unwrap();
        assert_eq!(recorded.turn, Some(1));
        assert_eq!(
            recorded.metadata.as_ref().unwrap()["run_id"],
            "run-root-failure-1"
        );
        assert_eq!(
            recorded.context_assembly_trace.as_ref().unwrap()["turn_id"],
            "failed-request"
        );
        let items = events
            .into_iter()
            .filter_map(|event| event.transcript_item)
            .collect::<Vec<_>>();
        assert_eq!(items.len(), 3);
        assert!(items.iter().all(|item| item.run_id == "run-root-failure-1"));
        assert_eq!(
            items.iter().map(|item| item.item_seq).collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
        assert_eq!(items[2].message["content"], "partial result");
    }

    #[test]
    fn report_turn_failure_updates_runtime_recovery_state_from_partial_checkpoint() {
        let (_tmp, _g) = crate::tests::isolated_sessions_dir();
        let sid = format!("test-turn-failure-runtime-{}", uuid::Uuid::new_v4());
        let mut state = SessionState {
            journal: Some(session_journal::JournalWriter::new(&sid).unwrap()),
            session_id: Some(sid),
            runtime_pipeline_state: Some(serde_json::json!({"old": true})),
            runtime_compaction_state: Some(serde_json::json!({"old": true})),
            runtime_consecutive_context_window_errors: 9,
            ..Default::default()
        };
        let failure = crate::TurnFailure {
            error: "context window exceeded".into(),
            partial: crate::PartialTurnData {
                last_heavy_checkpoint: Some(heavy_checkpoint_with_runtime_state(
                    serde_json::json!({"stats": {"ema": 0.91}}),
                    serde_json::json!({
                        "attempt_count": 5,
                        "cumulative_tokens_freed": 21000,
                        "last_tokens_freed": 1000,
                        "last_was_insufficient": true,
                    }),
                    3,
                )),
                ..Default::default()
            },
        };

        report_turn_failure(
            &mut state,
            None,
            "continue",
            &failure,
            Instant::now(),
            &mut crate::cli::ui_adapter::LineUiAdapter,
        );

        assert_eq!(
            state.runtime_pipeline_state,
            Some(serde_json::json!({"stats": {"ema": 0.91}}))
        );
        assert_eq!(
            state.runtime_compaction_state,
            Some(serde_json::json!({
                "attempt_count": 5,
                "cumulative_tokens_freed": 21000,
                "last_tokens_freed": 1000,
                "last_was_insufficient": true,
            }))
        );
        assert_eq!(state.runtime_consecutive_context_window_errors, 3);
    }

    #[test]
    fn report_turn_failure_preserves_runtime_recovery_state_without_partial_checkpoint() {
        let mut state = SessionState {
            runtime_pipeline_state: Some(serde_json::json!({"previous": true})),
            runtime_compaction_state: Some(serde_json::json!({"attempt_count": 2})),
            runtime_consecutive_context_window_errors: 2,
            ..Default::default()
        };
        let failure = crate::TurnFailure {
            error: "network reset before checkpoint".into(),
            partial: crate::PartialTurnData::default(),
        };

        report_turn_failure(
            &mut state,
            None,
            "continue",
            &failure,
            Instant::now(),
            &mut crate::cli::ui_adapter::LineUiAdapter,
        );

        assert_eq!(
            state.runtime_pipeline_state,
            Some(serde_json::json!({"previous": true}))
        );
        assert_eq!(
            state.turn, 1,
            "transport failures without journal persistence still consume a local turn"
        );
        assert_eq!(
            state.runtime_compaction_state,
            Some(serde_json::json!({"attempt_count": 2}))
        );
        assert_eq!(state.runtime_consecutive_context_window_errors, 2);
    }

    #[test]
    #[serial_test::serial]
    fn report_turn_failure_bootstraps_missing_journal_from_partial_session_id() {
        let (_tmp, _g) = crate::tests::isolated_sessions_dir();
        let sid = format!("bootstrap-turn-failure-{}", uuid::Uuid::new_v4());
        let mut state = SessionState {
            model: Some("gpt-5".into()),
            ..Default::default()
        };
        let failure = crate::TurnFailure {
            error: "transport reset".into(),
            partial: crate::PartialTurnData {
                session_id: Some(sid.clone()),
                partial_text: "partial".into(),
                ..Default::default()
            },
        };

        report_turn_failure(
            &mut state,
            None,
            "retry",
            &failure,
            Instant::now(),
            &mut crate::cli::ui_adapter::LineUiAdapter,
        );

        assert!(
            state.journal.is_some(),
            "journal should bootstrap from partial sid"
        );
        assert_eq!(state.session_id.as_deref(), Some(sid.as_str()));
        assert_eq!(
            state.turn, 1,
            "bootstrapped turn_error must advance the local turn cursor"
        );
        let events = session_journal::read_journal(&sid).unwrap();
        assert!(
            events
                .iter()
                .any(|event| event.event_type == session_journal::JournalEventType::TurnError),
            "turn error should be persisted after journal bootstrap"
        );
    }

    #[test]
    fn writer_conflict_names_the_active_session_and_keeps_the_draft() {
        let mut state = SessionState {
            session_id: Some("sess-from-state".into()),
            ..SessionState::default()
        };
        let failure = crate::TurnFailure {
            error: "[invalid_request] Error: another controller owns this canonical session branch"
                .into(),
            partial: crate::PartialTurnData {
                error_code: Some("session_writer_conflict".into()),
                error_metadata: Some(serde_json::json!({
                    "admission_state": "rejected",
                    "recovery_action": "wait_or_cancel_session",
                    "session_id": "sess-active"
                })),
                admission_rejected: true,
                ..Default::default()
            },
        };
        let mut ui = crate::tests::TestUi::default();

        report_admission_rejection(&mut state, "list workspaces", &failure, &mut ui);

        assert_eq!(ui.restored_inputs, vec!["list workspaces"]);
        let shown = ui.errors.join("\n");
        assert!(shown.contains("Another task is still using this conversation"));
        assert!(shown.contains("astra session status sess-active"));
        assert!(!shown.contains("astra session cancel"));
        assert!(!shown.contains("invalid_request"));
        assert!(!shown.contains("will be cancelled"));
    }

    #[test]
    fn cursor_only_writer_conflict_asks_for_retry_without_cancellation() {
        let mut state = SessionState::default();
        let failure = crate::TurnFailure {
            error: "conflict".into(),
            partial: crate::PartialTurnData {
                error_code: Some("session_writer_conflict".into()),
                error_metadata: Some(serde_json::json!({
                    "admission_state": "rejected",
                    "recovery_action": "retry_session",
                    "session_id": "sess-active"
                })),
                admission_rejected: true,
                ..Default::default()
            },
        };
        let mut ui = crate::tests::TestUi::default();

        report_admission_rejection(&mut state, "list workspaces", &failure, &mut ui);

        let shown = ui.errors.join("\n");
        assert!(shown.contains("conversation was updated"));
        assert!(shown.contains("Send the draft again"));
        assert!(!shown.contains("astra session cancel"));
        assert!(!shown.contains("astra --resume"));
    }

    #[test]
    #[serial_test::serial]
    fn ambiguous_prior_admission_never_claims_no_execution_or_restores_a_draft() {
        let (_sessions, _journal) = crate::tests::isolated_sessions_dir();
        let _credentials = crate::tests::isolate_credentials();
        let mut state = SessionState::default();
        let failure = crate::TurnFailure {
            error: "last physical attempt rejected".into(),
            partial: crate::PartialTurnData {
                error_code: Some("execution_binding_provider_required".into()),
                error_metadata: Some(serde_json::json!({"admission_state":"rejected"})),
                prior_admission_ambiguous: true,
                ..Default::default()
            },
        };
        let mut ui = crate::tests::TestUi::default();
        super::report_turn_failure(
            &mut state,
            None,
            "possibly executed message",
            &failure,
            Instant::now(),
            &mut ui,
        );
        assert!(ui.restored_inputs.is_empty());
        let shown = ui.errors.join("\n");
        assert!(shown.contains("unknown") && shown.contains("do not resend"));
        assert!(!shown.contains("No model or tool ran"));
    }

    #[test]
    fn missing_execution_registration_restores_input_with_login_recovery() {
        let mut state = SessionState::default();
        let failure = crate::TurnFailure {
            error: "legacy generic invalid_request text".into(),
            partial: crate::PartialTurnData {
                error_code: Some("execution_binding_provider_required".into()),
                error_metadata: Some(serde_json::json!({"admission_state":"rejected"})),
                admission_rejected: true,
                ..Default::default()
            },
        };
        let mut ui = crate::tests::TestUi::default();
        report_admission_rejection(&mut state, "my first message", &failure, &mut ui);
        assert_eq!(ui.restored_inputs, vec!["my first message"]);
        let shown = ui.errors.join("\n");
        assert!(shown.contains("execution_binding_provider_required"));
        assert!(shown.contains("/login"));
        assert!(shown.contains("No model or tool ran"));
        assert!(!shown.contains("busy") && !shown.contains("session cancel"));
    }

    #[test]
    fn unavailable_session_rejection_restores_the_draft_with_appropriate_recovery() {
        let mut state = SessionState {
            session_id: Some("unavailable-session".into()),
            ..Default::default()
        };
        let failure = crate::TurnFailure {
            error: "Session unavailable".into(),
            partial: crate::PartialTurnData {
                error_code: Some("session_unavailable".into()),
                admission_rejected: true,
                ..Default::default()
            },
        };
        let mut ui = crate::tests::TestUi::default();
        report_admission_rejection(&mut state, "my unsent message", &failure, &mut ui);
        assert_eq!(ui.restored_inputs, vec!["my unsent message"]);
        assert_eq!(state.session_id.as_deref(), Some("unavailable-session"));
        let shown = ui.errors.join("\n");
        assert!(shown.contains("Session is unavailable"));
        assert!(shown.contains("Choose an available session"));
        assert!(shown.contains("No model or tool ran"));
        assert!(
            !shown.contains("busy") && !shown.contains("session cancel"),
            "{shown}"
        );
    }

    #[test]
    fn occupied_execution_preserves_the_draft_and_reports_the_observed_blocker() {
        for (code, blocker, reason, hint) in [
            (
                "session_execution_slot_occupied",
                None,
                "Another task is still using",
                "astra session status session-blocked",
            ),
            (
                "session_execution_busy",
                Some("unresolved_tool"),
                "no confirmed outcome",
                "astra session status session-blocked",
            ),
            (
                "session_execution_busy",
                Some("writer_or_reservation"),
                "write or turn admission",
                "Retry after the current write",
            ),
        ] {
            let mut state = SessionState {
                session_id: Some("session-blocked".into()),
                ..Default::default()
            };
            let failure = crate::TurnFailure {
                error: "conflict".into(),
                partial: crate::PartialTurnData {
                    error_code: Some(code.into()),
                    admission_rejected: true,
                    error_metadata: Some(serde_json::json!({"execution_blocker":blocker})),
                    ..Default::default()
                },
            };
            let mut ui = crate::tests::TestUi::default();
            report_admission_rejection(&mut state, "continue", &failure, &mut ui);
            assert_eq!(ui.restored_inputs, vec!["continue"]);
            let shown = ui.errors.join("\n");
            assert!(shown.contains(reason) && shown.contains(hint), "{shown}");
            assert!(!shown.contains("astra session cancel"));
        }
    }

    #[test]
    #[serial_test::serial]
    fn admitted_turn_failure_publishes_the_new_recovery_pointer() {
        let (_tmp, _sessions) = crate::tests::isolated_sessions_dir();
        let _credentials = crate::tests::isolate_credentials();
        let mut credentials = crate::cli::cli_config::cli_utils::CredentialsFile::default();
        credentials.profiles.insert(
            "default".to_string(),
            crate::cli::cli_config::cli_utils::Profile {
                last_session_id: Some("previous-session".to_string()),
                ..Default::default()
            },
        );
        crate::cli::cli_config::cli_utils::save_credentials(&credentials).unwrap();

        let session_id = format!("admitted-failure-{}", uuid::Uuid::new_v4());
        let mut state = SessionState {
            journal: Some(session_journal::JournalWriter::new(&session_id).unwrap()),
            session_id: Some(session_id.clone()),
            ..Default::default()
        };
        let failure = crate::TurnFailure {
            error: "provider stream ended".into(),
            partial: crate::PartialTurnData {
                session_id: Some(session_id.clone()),
                run_id: Some("run-authoritative".into()),
                ..Default::default()
            },
        };

        report_turn_failure(
            &mut state,
            None,
            "continue",
            &failure,
            Instant::now(),
            &mut crate::tests::TestUi::default(),
        );

        assert_eq!(
            crate::cli::cli_config::cli_utils::load_credentials().profiles["default"]
                .last_session_id
                .as_deref(),
            Some(session_id.as_str()),
            "an admitted failed turn must remain explicitly resumable"
        );
    }
}
