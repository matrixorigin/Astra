//! Structured JSONL event writer for `--stream-events` mode.
//!
//! When enabled, reads from the `StreamEventTx` channel and writes one JSON
//! object per line to an explicitly named machine-event file. stderr remains
//! diagnostic output and can never contaminate this protocol.

use crate::cli::chat_stream::{StreamEvent, StreamEventRx};
use std::io::Write;
use std::path::Path;

const THINKING_CHUNK_FLUSH_INTERVAL: std::time::Duration = std::time::Duration::from_millis(100);
const THINKING_CHUNK_FLUSH_BYTES: usize = 8 * 1024;

/// Provenance captured by the CLI that owns this machine-event file.
/// Credentials and mutable authentication bindings never enter the protocol.
#[derive(serde::Serialize)]
pub(crate) struct StreamEventOwner {
    pub(crate) account_id: Option<String>,
    pub(crate) profile_name: Option<String>,
    pub(crate) api_origin: String,
}

impl StreamEventOwner {
    pub(crate) fn capture(api: &astra_thin_client::ThinClient) -> Result<Self, String> {
        let api_origin = api.api_origin();
        let url = url::Url::parse(&api_origin).map_err(|_| "invalid machine-event API origin")?;
        if !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err(
                "machine-event API origin must not contain credentials, query, or fragment".into(),
            );
        }
        let (profile_name, account_id) =
            crate::cli::cli_config::cli_utils::installed_cli_owner_metadata();
        Ok(Self {
            account_id,
            profile_name,
            api_origin,
        })
    }
}

pub(crate) fn spawn_file_writer(
    mut rx: StreamEventRx,
    path: &Path,
    owner: StreamEventOwner,
) -> std::io::Result<tokio::task::JoinHandle<std::io::Result<()>>> {
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    if !parent.is_dir() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            "stream-event parent directory does not exist",
        ));
    }
    let mut options = std::fs::OpenOptions::new();
    options.create_new(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600).custom_flags(libc::O_NOFOLLOW);
    }
    let file = options.open(path)?;
    Ok(tokio::spawn(async move {
        let mut writer = std::io::BufWriter::new(file);
        let mut write_error = None;
        write_stream_events(&mut rx, &owner, |json, flush_after| {
            if let Err(error) = writeln!(writer, "{json}") {
                write_error = Some(error);
                return false;
            }
            if flush_after && let Err(error) = writer.flush() {
                write_error = Some(error);
                return false;
            }
            true
        })
        .await;
        if let Some(error) = write_error {
            // BufWriter retries buffered bytes on drop, even after a partial write.
            let _ = writer.into_parts();
            return Err(error);
        }
        writer.flush()
    }))
}

async fn write_stream_events(
    rx: &mut StreamEventRx,
    owner: &StreamEventOwner,
    mut emit: impl FnMut(String, bool) -> bool,
) {
    let mut thinking = String::new();
    let mut thinking_model_item_id = None;
    let mut flush = tokio::time::interval_at(
        tokio::time::Instant::now() + THINKING_CHUNK_FLUSH_INTERVAL,
        THINKING_CHUNK_FLUSH_INTERVAL,
    );
    flush.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        tokio::select! {
            event = rx.recv() => {
                let Some(event) = event else {
                    if !thinking.is_empty() {
                        let _ = emit(event_to_json(&StreamEvent::ThinkingChunk { model_item_id: thinking_model_item_id.clone(), text: std::mem::take(&mut thinking) }, owner), false);
                    }
                    return;
                };
                match event {
                    StreamEvent::ThinkingChunk { model_item_id, text } => {
                        if !thinking.is_empty() && thinking_model_item_id != model_item_id {
                            if !emit(event_to_json(&StreamEvent::ThinkingChunk { model_item_id: thinking_model_item_id.clone(), text: std::mem::take(&mut thinking) }, owner), false) {
                                break;
                            }
                        }
                        thinking_model_item_id = model_item_id;
                        thinking.push_str(&text);
                        if thinking.len() >= THINKING_CHUNK_FLUSH_BYTES {
                            if !emit(event_to_json(&StreamEvent::ThinkingChunk { model_item_id: thinking_model_item_id.clone(), text: std::mem::take(&mut thinking) }, owner), false) {
                                break;
                            }
                        }
                    }
                    event => {
                        // Preserve causal order at every structural/lifecycle
                        // boundary while collapsing only adjacent preview
                        // fragments.
                        if !thinking.is_empty() {
                            if !emit(event_to_json(&StreamEvent::ThinkingChunk { model_item_id: thinking_model_item_id.clone(), text: std::mem::take(&mut thinking) }, owner), false) {
                                break;
                            }
                        }
                        // Make lifecycle/structural evidence promptly visible
                        // to timeout observers without turning token streaming
                        // into one filesystem flush per model delta.
                        let flush_after = !matches!(event, StreamEvent::Token { .. });
                        if !emit(event_to_json(&event, owner), flush_after) {
                            break;
                        }
                    }
                }
            }
            _ = flush.tick(), if !thinking.is_empty() => {
                if !emit(event_to_json(&StreamEvent::ThinkingChunk { model_item_id: thinking_model_item_id.clone(), text: std::mem::take(&mut thinking) }, owner), false) {
                    break;
                }
            }
        }
    }

    // The one-shot event file is a secondary copy. Closing its receiver
    // would abort the primary SSE observer and could hide an identity change
    // or a terminal result. Stop writing and encoding, but keep accepting
    // events until the producer settles. The caller reports the first error.
    while rx.recv().await.is_some() {}
}

fn event_to_json(event: &StreamEvent, owner: &StreamEventOwner) -> String {
    let value = match event {
        StreamEvent::SessionBound(session_id) => {
            serde_json::json!({"type": "session_bound", "session_id": session_id, "owner": owner})
        }
        StreamEvent::RunBound(run_id) => {
            serde_json::json!({"type": "run_bound", "run_id": run_id, "owner": owner})
        }
        StreamEvent::RunModelOutcome {
            run_id,
            session_id,
            outcome,
        } => {
            serde_json::json!({"type":"run_model_outcome", "run_id":run_id,
                "session_id":session_id, "outcome":outcome, "owner":owner})
        }
        StreamEvent::ContextWindowPolicy {
            raw_window_tokens,
            usable_input_tokens,
        } => serde_json::json!({
            "type": "context_window_policy",
            "raw_window_tokens": raw_window_tokens,
            "usable_input_tokens": usable_input_tokens,
        }),
        StreamEvent::ContextWindowEstimated(usage) => {
            serde_json::json!({
                "type": "context_window_estimated",
                "used_tokens": usage.used_tokens,
                "limit_tokens": usage.limit_tokens,
                "source": usage.source,
            })
        }
        StreamEvent::ContextSystemPromptTokens(tokens) => {
            serde_json::json!({"type": "context_system_prompt_tokens", "tokens": tokens})
        }
        StreamEvent::ContextWindowMeasured(tokens) => {
            serde_json::json!({"type": "context_window_measured", "used_tokens": tokens})
        }
        StreamEvent::RequestTokenUsage(usage) => serde_json::json!({
            "type": "request_token_usage",
            "fresh_input_tokens": usage.map(|usage| usage.fresh_input_tokens),
            "cache_read_tokens": usage.map(|usage| usage.cache_read_tokens),
            "cache_creation_tokens": usage.map(|usage| usage.cache_creation_tokens),
            "output_tokens": usage.map(|usage| usage.output_tokens),
        }),
        StreamEvent::RecoveredRequestContext { window, usage } => serde_json::json!({
            "type": "recovered_request_context",
            "window": window,
            "usage": usage,
        }),
        StreamEvent::RuntimeFeedback(frame) => serde_json::json!({
            "type": "runtime_feedback",
            "runtime_feedback": frame,
        }),
        StreamEvent::Token {
            model_item_id,
            text,
        } => {
            serde_json::json!({"type": "token", "model_item_id": model_item_id, "text": text})
        }
        StreamEvent::RecoveredAnswer {
            model_item_id,
            text,
        } => serde_json::json!({
            "type": "text_done", "model_item_id": model_item_id, "full_text": text,
        }),
        StreamEvent::Thinking(active) => {
            serde_json::json!({"type": "thinking", "active": active})
        }
        StreamEvent::ThinkingChunk {
            model_item_id,
            text,
        } => {
            serde_json::json!({"type": "thinking_chunk", "model_item_id": model_item_id, "text": text})
        }
        StreamEvent::ToolStarted {
            name,
            description,
            tool_use_id,
            parent_tool_use_id,
        } => {
            serde_json::json!({
                "type": "tool_started",
                "name": name,
                "description": description,
                "tool_use_id": tool_use_id,
                "parent_tool_use_id": parent_tool_use_id,
            })
        }
        StreamEvent::AgentControlStarted {
            action,
            label,
            tool_use_id,
            agent_id,
            fanout_slot,
            fanout_title,
        } => {
            serde_json::json!({
                "type": "agent_control_started",
                "action": action,
                "label": label,
                "tool_use_id": tool_use_id,
                "agent_id": agent_id,
                "fanout_slot": fanout_slot,
                "fanout_title": fanout_title,
            })
        }
        StreamEvent::ToolCompleted {
            run_id: _,
            name,
            description,
            status,
            duration_ms,
            output_summary,
            output,
            tool_use_id,
            parent_tool_use_id,
            server_terminal,
        } => {
            serde_json::json!({
                "type": "tool_completed",
                "name": name,
                "description": description,
                "status": status,
                "duration_ms": duration_ms,
                "output_summary": output_summary,
                "output": output,
                "tool_use_id": tool_use_id,
                "parent_tool_use_id": parent_tool_use_id,
                "server_terminal": server_terminal,
            })
        }
        StreamEvent::WorkTaskBoardUpdate(update) => serde_json::json!({
            "type": astra_server_types::WORK_TASK_BOARD_UPDATE_EVENT_TYPE,
            "task_board_update": update,
        }),
        StreamEvent::AskUserPrompted { request_id, prompt } => {
            serde_json::json!({
                "type": "ask_user_prompted",
                "request_id": request_id,
                "prompt": prompt,
            })
        }
        StreamEvent::AskUserResolved {
            request_id,
            resolution,
        } => {
            serde_json::json!({
                "type": "ask_user_resolved",
                "request_id": request_id,
                "resolution": resolution,
            })
        }
        StreamEvent::AgentControlCompleted {
            action,
            label,
            status,
            duration_ms,
            output,
            tool_use_id,
            agent_id,
        } => {
            serde_json::json!({
                "type": "agent_control_completed",
                "action": action,
                "label": label,
                "status": status,
                "duration_ms": duration_ms,
                "output": output,
                "tool_use_id": tool_use_id,
                "agent_id": agent_id,
            })
        }
        StreamEvent::WaitingForModel => {
            serde_json::json!({"type": "waiting_for_model"})
        }
        StreamEvent::ModelResponding => {
            serde_json::json!({"type": "model_responding"})
        }
        StreamEvent::AssistantOutputSettled => {
            serde_json::json!({"type": "assistant_output_settled"})
        }
        StreamEvent::RunInterrupted { user_message } => {
            serde_json::json!({
                "type": "run_interrupted",
                "user_message": user_message,
            })
        }
        StreamEvent::SystemWarning(message) => {
            serde_json::json!({"type": "warning", "message": message})
        }
        StreamEvent::RuntimeWait { waiting } => {
            serde_json::json!({"type":"runtime_wait", "reason":"agent_input", "waiting":waiting})
        }
        StreamEvent::StatusLine(text) | StreamEvent::SystemInfo(text) => {
            serde_json::json!({"type": "status", "text": text})
        }
        StreamEvent::UserIntentApplied {
            intent_id,
            delivery,
            status,
            event_index,
            content,
        } => {
            serde_json::json!({
                "type": "user_intent_applied",
                "intent_id": intent_id,
                "delivery": delivery,
                "status": status,
                "event_index": event_index,
                "content": content,
            })
        }
        StreamEvent::UserIntentReturned {
            intent_id,
            delivery,
            status,
            event_index,
            content,
        } => {
            serde_json::json!({
                "type": "user_intent_returned",
                "intent_id": intent_id,
                "delivery": delivery,
                "status": status,
                "event_index": event_index,
                "content": content,
            })
        }
        StreamEvent::AgentLive(event) => {
            serde_json::json!({
                "type": "agent_live",
                "event": event,
            })
        }
        StreamEvent::AgentLiveGap(gap) => {
            serde_json::json!({
                "type": "agent_live_gap",
                "gap": gap,
            })
        }
        StreamEvent::AgentCommunication(event) => {
            let mut value = serde_json::to_value(event).unwrap_or_default();
            if let Some(object) = value.as_object_mut() {
                object.insert(
                    "type".to_string(),
                    serde_json::Value::String("agent_communication".to_string()),
                );
            }
            value
        }
        StreamEvent::ToolOutput { name, lines, bytes } => {
            serde_json::json!({
                "type": "tool_output",
                "name": name,
                "lines": lines,
                "bytes": bytes,
            })
        }
        StreamEvent::PermissionAutoApproved { tool, reason } => {
            serde_json::json!({"type": "permission_auto_approved", "tool": tool, "reason": reason})
        }
        StreamEvent::ArtifactPublication(outcome) => outcome.to_wire(),
        StreamEvent::ExplainAnalyze(event) => {
            let mut value = serde_json::to_value(event).unwrap_or_default();
            if let Some(object) = value.as_object_mut() {
                object.insert(
                    "type".to_string(),
                    serde_json::Value::String(
                        astra_turn_types::EXPLAIN_ANALYZE_EVENT_TYPE.to_string(),
                    ),
                );
            }
            value
        }
        StreamEvent::ExplainAnalyzeRecovery {
            events, complete, ..
        } => serde_json::json!({
            "type": "explain_analyze_snapshot",
            "events": events,
            "delivery_degraded": !complete,
        }),
        StreamEvent::ExplainAnalyzeSnapshot {
            events,
            delivery_degraded,
        } => serde_json::json!({
            "type": "explain_analyze_snapshot",
            "events": events,
            "delivery_degraded": delivery_degraded,
        }),
        StreamEvent::ExplainAnalyzeGap => serde_json::json!({
            "type": "stream_gap",
            "explain_analyze_recovered": false,
        }),
        StreamEvent::VerdictReport(_) | StreamEvent::ChatActionAdmitted => {
            serde_json::json!({"type": "ignored"})
        }
        StreamEvent::Compaction(event) => {
            serde_json::json!({
                "type": "compaction",
                "kind": event.kind,
                "pressure": event.pressure,
                "tokens_freed": event.tokens_freed,
                "tokens_before": event.tokens_before,
                "tokens_after": event.tokens_after,
                "max_tokens": event.max_tokens,
                "summary": event.summary,
            })
        }
    };
    serde_json::to_string(&value).unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::{StreamEventOwner, spawn_file_writer, write_stream_events};
    use crate::cli::chat_stream::StreamEvent;
    use astra_turn_core::compaction_types::{CompactionEvent, CompactionKind};

    fn test_owner() -> StreamEventOwner {
        StreamEventOwner {
            account_id: Some("owner-a".into()),
            profile_name: Some("profile-a".into()),
            api_origin: "https://astra.example".into(),
        }
    }

    fn event_to_json(event: &StreamEvent) -> String {
        super::event_to_json(event, &test_owner())
    }

    #[test]
    fn hook_config_diagnostics_have_a_machine_warning_event() {
        let message = "Hook configuration .astra/hooks.json: invalid configuration";
        let wire: serde_json::Value =
            serde_json::from_str(&event_to_json(&StreamEvent::SystemWarning(message.into())))
                .unwrap();
        assert_eq!(wire["type"], "warning");
        assert_eq!(wire["message"], message);
    }

    #[test]
    fn machine_owner_preserves_endpoint_identity_without_serializing_url_secrets() {
        let _credentials = crate::test_utils::isolate_credentials();
        let owner = crate::cli::cli_config::cli_utils::installed_cli_owner_metadata();
        let api = astra_thin_client::ThinClient::new("https://astra.example/api/", None).unwrap();
        let captured = StreamEventOwner::capture(&api).unwrap();
        assert_eq!(captured.api_origin, "https://astra.example/api");
        assert_eq!(captured.account_id, owner.1);
        assert_eq!(captured.profile_name, owner.0);
        for endpoint in [
            "https://private-user:private-password@astra.example",
            "https://astra.example?token=private-token",
            "https://astra.example#private-fragment",
        ] {
            let api = astra_thin_client::ThinClient::new(endpoint, None).unwrap();
            let error = StreamEventOwner::capture(&api)
                .err()
                .expect("secret-bearing URLs must not enter the machine protocol");
            assert!(!error.contains("private-"));
        }
    }

    #[tokio::test]
    async fn adjacent_thinking_chunks_are_coalesced_before_structural_events() {
        for ids in [[None, None], [Some("A"), Some("A")], [Some("A"), Some("B")]] {
            let (tx, mut rx) = crate::cli::chat_stream::stream_event_channel();
            tx.send(StreamEvent::ThinkingChunk {
                model_item_id: ids[0].map(str::to_owned),
                text: "a".into(),
            })
            .await
            .unwrap();
            tx.send(StreamEvent::ThinkingChunk {
                model_item_id: ids[1].map(str::to_owned),
                text: "b".into(),
            })
            .await
            .unwrap();
            tx.send(StreamEvent::Thinking(false)).await.unwrap();
            drop(tx);

            let mut lines = Vec::new();
            write_stream_events(&mut rx, &test_owner(), |line, _| {
                lines.push(line);
                true
            })
            .await;

            let same_item = ids[0] == ids[1];
            assert_eq!(lines.len(), if same_item { 2 } else { 3 }, "{lines:?}");
            let chunk: serde_json::Value = serde_json::from_str(&lines[0]).unwrap();
            let boundary: serde_json::Value = serde_json::from_str(lines.last().unwrap()).unwrap();
            assert_eq!(chunk["type"], "thinking_chunk");
            assert_eq!(chunk["text"], if same_item { "ab" } else { "a" });
            assert_eq!(chunk["model_item_id"], serde_json::json!(ids[0]));
            if !same_item {
                let next: serde_json::Value = serde_json::from_str(&lines[1]).unwrap();
                assert_eq!(next["text"], "b");
                assert_eq!(next["model_item_id"], serde_json::json!(ids[1]));
            }
            assert_eq!(boundary["type"], "thinking");
            assert_eq!(boundary["active"], false);
        }
    }

    #[tokio::test]
    async fn failed_event_file_drains_later_events_without_retrying_writes() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        let (failed, failure) = tokio::sync::oneshot::channel();
        let writer = tokio::spawn(async move {
            let mut failed = Some(failed);
            write_stream_events(&mut rx, &test_owner(), |_, _| {
                failed
                    .take()
                    .expect("must not retry a failed write")
                    .send(())
                    .unwrap();
                false
            })
            .await;
        });
        tx.send(StreamEvent::SessionBound("first".into()))
            .await
            .unwrap();
        failure.await.unwrap();
        // The writer has failed before either of these events arrives.
        tx.send(StreamEvent::RunBound("run".into())).await.unwrap();
        tx.send(StreamEvent::SessionBound("changed".into()))
            .await
            .unwrap();
        drop(tx);
        writer.await.unwrap();
    }

    fn runtime_feedback_frame() -> astra_turn_core::context_feedback::RuntimeFeedbackFrame {
        serde_json::from_value(serde_json::json!({
            "schema_version": 4,
            "identity": {
                "session_id": "session-live",
                "run_id": "run-live",
                "agent_id": "orchestrator",
                "model_id": "deepseek-v4-flash",
                "topology": "cli_server"
            },
            "progress": {
                "session_turn": 1,
                "agentic_round_index": 2,
                "llm_rounds_completed": 3,
                "slice_round_limit": 60,
                "slice_rounds_remaining": 57
            },
            "context": {"compaction_tier": "normal"},
            "was_truncated": false,
            "policy_feedback": {"state": "not_evaluated"}
        }))
        .unwrap()
    }

    #[test]
    fn token_event_serializes() {
        let json = event_to_json(&StreamEvent::Token {
            model_item_id: None,
            text: "hello".into(),
        });
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(v["type"], "token");
        assert_eq!(v["text"], "hello");
    }

    #[test]
    fn run_interrupted_event_serializes_only_the_safe_message() {
        let json = event_to_json(&StreamEvent::RunInterrupted {
            user_message: "Progress is saved. Continue to resume.".into(),
        });
        let value: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(value["type"], "run_interrupted");
        assert_eq!(
            value["user_message"],
            "Progress is saved. Continue to resume."
        );
        assert!(value.get("error_detail").is_none());
    }

    #[test]
    fn session_bound_event_serializes_server_identity() {
        let json = event_to_json(&StreamEvent::SessionBound(
            "550e8400-e29b-41d4-a716-446655440000".into(),
        ));
        let value: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(value["type"], "session_bound");
        assert_eq!(value["session_id"], "550e8400-e29b-41d4-a716-446655440000");
    }

    #[test]
    fn thinking_event_serializes() {
        let json = event_to_json(&StreamEvent::Thinking(true));
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(v["type"], "thinking");
        assert_eq!(v["active"], true);
    }

    #[test]
    fn context_window_events_preserve_measurement_provenance() {
        let estimated = event_to_json(&StreamEvent::ContextWindowEstimated(
            astra_turn_types::ContextWindowUsage::estimated(12_000, 160_000),
        ));
        let estimated: serde_json::Value = serde_json::from_str(&estimated).unwrap();
        assert_eq!(estimated["type"], "context_window_estimated");
        assert_eq!(estimated["used_tokens"], 12_000);
        assert_eq!(estimated["source"], "estimated");

        let measured = event_to_json(&StreamEvent::ContextWindowMeasured(Some(18_000)));
        let measured: serde_json::Value = serde_json::from_str(&measured).unwrap();
        assert_eq!(measured["type"], "context_window_measured");
        assert_eq!(measured["used_tokens"], 18_000);

        let lanes = event_to_json(&StreamEvent::RequestTokenUsage(Some(
            astra_turn_types::RequestTokenUsage {
                fresh_input_tokens: 200,
                cache_read_tokens: 800,
                cache_creation_tokens: 100,
                output_tokens: 50,
            },
        )));
        let lanes: serde_json::Value = serde_json::from_str(&lanes).unwrap();
        assert_eq!(lanes["type"], "request_token_usage");
        assert_eq!(lanes["fresh_input_tokens"], 200);
        assert_eq!(lanes["cache_read_tokens"], 800);
        assert_eq!(lanes["cache_creation_tokens"], 100);
        assert_eq!(lanes["output_tokens"], 50);

        let cleared: serde_json::Value =
            serde_json::from_str(&event_to_json(&StreamEvent::RequestTokenUsage(None))).unwrap();
        for lane in [
            "fresh_input_tokens",
            "cache_read_tokens",
            "cache_creation_tokens",
            "output_tokens",
        ] {
            assert_eq!(cleared.get(lane), Some(&serde_json::Value::Null));
        }
        let cleared: serde_json::Value =
            serde_json::from_str(&event_to_json(&StreamEvent::ContextWindowMeasured(None)))
                .unwrap();
        assert_eq!(cleared.get("used_tokens"), Some(&serde_json::Value::Null));
    }

    #[test]
    fn runtime_feedback_event_preserves_the_canonical_frame() {
        let frame = runtime_feedback_frame();
        let json = event_to_json(&StreamEvent::RuntimeFeedback(Box::new(frame.clone())));
        let value: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(value["type"], "runtime_feedback");
        assert_eq!(value["runtime_feedback"], serde_json::json!(frame));
    }

    #[test]
    fn explain_analyze_event_serializes_as_the_typed_wire_fact() {
        let fact = astra_turn_types::ExplainAnalyzeEventV1 {
            auxiliary_usage: None,
            auxiliary_details: None,
            schema_version: astra_turn_types::EXPLAIN_ANALYZE_SCHEMA_VERSION,
            event_id: "clock-1:1".into(),
            run_id: "run-1".into(),
            turn_id: "turn-1".into(),
            node_id: "turn-1/provider/0".into(),
            parent_node_id: Some("turn-1".into()),
            dependency_node_ids: Vec::new(),
            producer_id: "server-loop".into(),
            clock_domain_id: "clock-1".into(),
            kind: astra_turn_types::ExplainAnalyzeNodeKindV1::ProviderAttempt,
            round_index: Some(0),
            attempt_index: Some(0),
            label: "Provider attempt".into(),
            transition: astra_turn_types::ExplainAnalyzeTransitionV1::Finished,
            elapsed_ms: 82,
            start_elapsed_ms: Some(12),
            duration_ms: Some(70),
            outcome: Some(astra_turn_types::ExplainAnalyzeOutcomeV1::Succeeded),
            decision_detail: None,
            usage: None,
            context: None,
            coverage_gaps: Vec::new(),
        };
        let value: serde_json::Value =
            serde_json::from_str(&event_to_json(&StreamEvent::ExplainAnalyze(fact.clone())))
                .expect("valid JSONL event");
        assert_eq!(value["type"], "explain_analyze");
        assert_eq!(value["schema_version"], 1);
        assert_eq!(value["event_id"], fact.event_id);
        assert_eq!(value["kind"], "provider_attempt");
        assert_eq!(value["duration_ms"], 70);
        assert!(value.get("text").is_none());
    }

    #[test]
    fn tool_started_event_serializes() {
        let json = event_to_json(&StreamEvent::ToolStarted {
            name: "bash".into(),
            description: "ls -la".into(),
            tool_use_id: "tu_01H000000000000000000001".into(),
            parent_tool_use_id: None,
        });
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(v["type"], "tool_started");
        assert_eq!(v["name"], "bash");
        assert_eq!(v["tool_use_id"], "tu_01H000000000000000000001");
        // Parent field is present as null when absent so consumers can rely on the key
        assert!(v.get("parent_tool_use_id").is_some());
        assert!(v["parent_tool_use_id"].is_null());
    }

    #[test]
    fn tool_started_event_with_parent_serializes() {
        let json = event_to_json(&StreamEvent::ToolStarted {
            name: "bash".into(),
            description: "ls -la".into(),
            tool_use_id: "tu_child".into(),
            parent_tool_use_id: Some("tu_parent".into()),
        });
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(v["parent_tool_use_id"], "tu_parent");
    }

    #[test]
    fn agent_control_started_serializes_fanout_slot() {
        use astra_turn_core::orchestration_fanout_group::AgentFanoutSlotIdentity;

        let json = event_to_json(&StreamEvent::AgentControlStarted {
            action: "spawn".into(),
            label: "auth reviewer".into(),
            tool_use_id: "spawn-tu".into(),
            agent_id: None,
            fanout_slot: Some(
                AgentFanoutSlotIdentity::new("review-1", 3, 1, Some("storage".into())).unwrap(),
            ),
            fanout_title: Some("review fanout".into()),
        });
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(v["type"], "agent_control_started");
        assert_eq!(v["fanout_title"], "review fanout");
        assert_eq!(v["fanout_slot"]["group_id"], "review-1");
        assert_eq!(v["fanout_slot"]["target_count"], 3);
        assert_eq!(v["fanout_slot"]["slot_index"], 1);
        assert_eq!(v["fanout_slot"]["slot_id"], "storage");
    }

    #[test]
    fn tool_completed_event_serializes() {
        let json = event_to_json(&StreamEvent::ToolCompleted {
            run_id: None,
            name: "read_file".into(),
            description: "src/main.rs".into(),
            status: "completed".into(),
            duration_ms: 42,
            output_summary: Some("150 lines".into()),
            output: None,
            tool_use_id: "tu_01H000000000000000000002".into(),
            parent_tool_use_id: None,
            server_terminal: None,
        });
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(v["type"], "tool_completed");
        assert_eq!(v["duration_ms"], 42);
        assert_eq!(v["output_summary"], "150 lines");
        assert_eq!(v["tool_use_id"], "tu_01H000000000000000000002");
        assert!(v["server_terminal"].is_null());
    }

    #[test]
    fn tool_completed_preserves_same_call_rejection_evidence() {
        let evidence = serde_json::json!({
            "disposition": "rejected",
            "executed": false,
            "terminal_event_type": "tool_call_rejected",
        });
        let json = event_to_json(&StreamEvent::ToolCompleted {
            run_id: None,
            name: "git".into(),
            description: "invalid arguments".into(),
            status: "rejected".into(),
            duration_ms: 0,
            output_summary: None,
            output: Some("Invalid arguments before dispatch".into()),
            tool_use_id: "call-rejected".into(),
            parent_tool_use_id: None,
            server_terminal: Some(evidence.clone()),
        });
        let value: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(value["server_terminal"], evidence);
        assert_eq!(value["tool_use_id"], "call-rejected");
    }

    #[test]
    fn ask_user_prompted_event_serializes() {
        let json = event_to_json(&StreamEvent::AskUserPrompted {
            request_id: "ask_1".into(),
            prompt: serde_json::json!({
                "prompt": {"question_count": 2, "headers": ["Scope", "Notes"]},
                "source": "tui"
            }),
        });
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(v["type"], "ask_user_prompted");
        assert_eq!(v["request_id"], "ask_1");
        assert_eq!(v["prompt"]["prompt"]["question_count"], 2);
        assert_eq!(v["prompt"]["source"], "tui");
    }

    #[test]
    fn ask_user_resolved_event_serializes() {
        let json = event_to_json(&StreamEvent::AskUserResolved {
            request_id: "ask_1".into(),
            resolution: serde_json::json!({
                "response": {"outcome": "submitted", "answered_question_count": 2}
            }),
        });
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(v["type"], "ask_user_resolved");
        assert_eq!(v["request_id"], "ask_1");
        assert_eq!(v["resolution"]["response"]["outcome"], "submitted");
    }

    #[test]
    fn all_event_types_produce_valid_json() {
        let events = vec![
            StreamEvent::Token {
                model_item_id: None,
                text: "x".into(),
            },
            StreamEvent::Thinking(false),
            StreamEvent::ThinkingChunk {
                model_item_id: None,
                text: "hmm".into(),
            },
            StreamEvent::ToolStarted {
                name: "t".into(),
                description: "d".into(),
                tool_use_id: "tu_test".into(),
                parent_tool_use_id: None,
            },
            StreamEvent::AgentControlStarted {
                action: "spawn".into(),
                label: "agent".into(),
                tool_use_id: "tu_agent".into(),
                agent_id: None,
                fanout_slot: None,
                fanout_title: None,
            },
            StreamEvent::ToolCompleted {
                run_id: None,
                name: "t".into(),
                description: "d".into(),
                status: "completed".into(),
                duration_ms: 0,
                output_summary: None,
                output: None,
                tool_use_id: "tu_test".into(),
                parent_tool_use_id: None,
                server_terminal: None,
            },
            StreamEvent::AskUserPrompted {
                request_id: "ask_evt".into(),
                prompt: serde_json::json!({"prompt": {"question_count": 1}}),
            },
            StreamEvent::AskUserResolved {
                request_id: "ask_evt".into(),
                resolution: serde_json::json!({"response": {"outcome": "submitted"}}),
            },
            StreamEvent::RuntimeWait { waiting: true },
            StreamEvent::WaitingForModel,
            StreamEvent::ModelResponding,
            StreamEvent::StatusLine("done".into()),
            StreamEvent::UserIntentApplied {
                intent_id: "input-1".into(),
                delivery: astra_turn_types::UserIntentDelivery::GuideCurrentRun,
                status: astra_turn_types::UserIntentStatus::Applied,
                event_index: 1,
                content: "guide".into(),
            },
            StreamEvent::Compaction(CompactionEvent {
                kind: CompactionKind::Microcompact,
                pressure: 0.5,
                tokens_freed: 1000,
                tokens_before: 30000,
                tokens_after: 29000,
                max_tokens: 64000,
                messages_removed: 2,
                messages_after: 18,
                layer_descriptions: vec![],
                summary: "test".into(),
            }),
        ];
        for event in &events {
            let json = event_to_json(event);
            let v: serde_json::Value = serde_json::from_str(&json).unwrap();
            assert!(v["type"].is_string(), "missing type field: {json}");
        }
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn file_writer_drains_only_valid_json_lines() {
        let _credentials = crate::test_utils::isolate_credentials();
        let _owner_a = crate::cli::cli_config::cli_utils::install_cli_profile_identity_for_test(
            "profile-a",
            Some("owner-a"),
        )
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("events.jsonl");
        let (tx, rx) = crate::cli::chat_stream::stream_event_channel();
        let api = astra_thin_client::ThinClient::new("https://astra.example", None).unwrap();
        let captured = StreamEventOwner::capture(&api).unwrap();
        let handle = spawn_file_writer(rx, &path, captured).unwrap();
        let _owner_b = crate::cli::cli_config::cli_utils::install_cli_profile_identity_for_test(
            "profile-b",
            Some("owner-b"),
        )
        .unwrap();
        tx.send(StreamEvent::SessionBound("session-a".into()))
            .await
            .unwrap();
        tx.send(StreamEvent::RunBound("run-a".into()))
            .await
            .unwrap();
        tx.send(StreamEvent::ToolStarted {
            name: "bash".into(),
            description: "dangerous command warning remains on stderr".into(),
            tool_use_id: "call-1".into(),
            parent_tool_use_id: None,
        })
        .await
        .unwrap();
        tx.send(StreamEvent::ToolCompleted {
            run_id: None,
            name: "bash".into(),
            description: "dangerous command was allowed by permissive mode".into(),
            status: "completed".into(),
            duration_ms: 1,
            output_summary: Some("done".into()),
            output: None,
            tool_use_id: "call-1".into(),
            parent_tool_use_id: None,
            server_terminal: None,
        })
        .await
        .unwrap();
        drop(tx);
        handle.await.unwrap().unwrap();

        let contents = std::fs::read_to_string(path).unwrap();
        let lines = contents.lines().collect::<Vec<_>>();
        assert_eq!(lines.len(), 4);
        for line in &lines {
            let event: serde_json::Value = serde_json::from_str(line).unwrap();
            assert!(event.get("type").is_some());
        }
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(lines[2]).unwrap()["tool_use_id"],
            "call-1"
        );
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(lines[3]).unwrap()["tool_use_id"],
            "call-1"
        );
        for (index, kind, id_key, id) in [
            (0, "session_bound", "session_id", "session-a"),
            (1, "run_bound", "run_id", "run-a"),
        ] {
            let event: serde_json::Value = serde_json::from_str(lines[index]).unwrap();
            assert_eq!(event["type"], kind);
            assert_eq!(event[id_key], id);
            assert_eq!(event["owner"]["account_id"], "owner-a");
            assert_eq!(event["owner"]["profile_name"], "profile-a");
            assert_eq!(event["owner"]["api_origin"], "https://astra.example");
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(dir.path().join("events.jsonl"))
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777,
                0o600
            );
        }
    }

    #[tokio::test]
    async fn file_writer_refuses_existing_destination() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("events.jsonl");
        std::fs::write(&path, "user-owned").unwrap();
        let (_tx, rx) = crate::cli::chat_stream::stream_event_channel();

        let error = spawn_file_writer(rx, &path, test_owner()).unwrap_err();

        assert_eq!(error.kind(), std::io::ErrorKind::AlreadyExists);
        assert_eq!(std::fs::read_to_string(path).unwrap(), "user-owned");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn file_writer_refuses_symlink_destination() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("target");
        let path = dir.path().join("events.jsonl");
        std::fs::write(&target, "user-owned").unwrap();
        std::os::unix::fs::symlink(&target, &path).unwrap();
        let (_tx, rx) = crate::cli::chat_stream::stream_event_channel();

        let error = spawn_file_writer(rx, &path, test_owner()).unwrap_err();

        assert_eq!(error.kind(), std::io::ErrorKind::AlreadyExists);
        assert_eq!(std::fs::read_to_string(target).unwrap(), "user-owned");
    }

    #[test]
    fn token_with_chinese_and_emoji() {
        let json = event_to_json(&StreamEvent::Token {
            model_item_id: None,
            text: "你好世界 🌍".into(),
        });
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(v["text"], "你好世界 🌍");
    }

    #[test]
    fn token_empty_string() {
        let json = event_to_json(&StreamEvent::Token {
            model_item_id: None,
            text: "".into(),
        });
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(v["text"], "");
    }

    #[test]
    fn tool_name_with_special_chars() {
        let json = event_to_json(&StreamEvent::ToolStarted {
            name: "mcp__memoria/search".into(),
            description: "query=\"test\"".into(),
            tool_use_id: "tu_test".into(),
            parent_tool_use_id: None,
        });
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(v["name"], "mcp__memoria/search");
        assert!(v["description"].as_str().unwrap().contains("query="));
    }

    #[test]
    fn tool_completed_null_summary() {
        let json = event_to_json(&StreamEvent::ToolCompleted {
            run_id: None,
            name: "bash".into(),
            description: "ls".into(),
            status: "completed".into(),
            duration_ms: 5,
            output_summary: None,
            output: None,
            tool_use_id: "tu_test".into(),
            parent_tool_use_id: None,
            server_terminal: None,
        });
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert!(v["output_summary"].is_null());
    }

    #[test]
    fn status_line_preserves_content() {
        let json = event_to_json(&StreamEvent::StatusLine("⚠️ warning: 1 clippy lint".into()));
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(v["type"], "status");
        assert!(v["text"].as_str().unwrap().contains("clippy"));
    }

    #[test]
    fn user_intent_applied_serializes_typed_identity() {
        let json = event_to_json(&StreamEvent::UserIntentApplied {
            intent_id: "input-7".into(),
            delivery: astra_turn_types::UserIntentDelivery::GuideCurrentRun,
            status: astra_turn_types::UserIntentStatus::Applied,
            event_index: 7,
            content: "change course".into(),
        });
        let value: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(value["type"], "user_intent_applied");
        assert_eq!(value["intent_id"], "input-7");
        assert_eq!(value["delivery"], "guide_current_run");
        assert_eq!(value["status"], "applied");
        assert_eq!(value["event_index"], 7);
        assert_eq!(value["content"], "change course");
    }

    #[test]
    fn compaction_event_serializes() {
        let event = CompactionEvent {
            kind: CompactionKind::Microcompact,
            pressure: 0.82,
            tokens_freed: 4500,
            tokens_before: 32000,
            tokens_after: 27500,
            max_tokens: 64000,
            messages_removed: 5,
            messages_after: 25,
            layer_descriptions: vec!["microcompact: ~4500 tokens".into()],
            summary: "freed 4500 tokens".into(),
        };
        let json = event_to_json(&StreamEvent::Compaction(event));
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(v["type"], "compaction");
        assert_eq!(v["kind"], "microcompact");
        assert_eq!(v["pressure"], 0.82);
        assert_eq!(v["tokens_freed"], 4500);
        assert_eq!(v["tokens_before"], 32000);
        assert_eq!(v["tokens_after"], 27500);
        assert_eq!(v["max_tokens"], 64000);
        assert_eq!(v["summary"], "freed 4500 tokens");
    }

    #[test]
    fn agent_live_event_uses_stable_structured_json() {
        let json = event_to_json(&StreamEvent::AgentLive(
            astra_turn_core::agent_live_event::AgentLiveEvent {
                run_id: "test-run".into(),
                agent_id: "reviewer@abc12345".into(),
                kind: astra_turn_core::agent_live_event::AgentLiveEventKind::ToolCompleted {
                    name: "bash".into(),
                    description: "cargo test".into(),
                    status: "completed".into(),
                    duration_ms: 42,
                    output_summary: Some("ok".into()),
                    output: None,
                    tool_use_id: "tool-1".into(),
                },
            },
        ));
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(v["type"], "agent_live");
        assert_eq!(v["event"]["agent_id"], "reviewer@abc12345");
        assert_eq!(v["event"]["kind"]["type"], "tool_completed");
        assert_eq!(v["event"]["kind"]["tool_use_id"], "tool-1");
    }

    #[test]
    fn agent_live_thinking_delta_is_jsonl_safe() {
        let json = event_to_json(&StreamEvent::AgentLive(
            astra_turn_core::agent_live_event::AgentLiveEvent {
                run_id: "child-run".into(),
                agent_id: "reviewer@child-run".into(),
                kind: astra_turn_core::agent_live_event::AgentLiveEventKind::ThinkingDelta {
                    model_item_id: Some("test-model-item".into()),
                    text: "checking the client boundary".into(),
                },
            },
        ));
        let value: serde_json::Value = serde_json::from_str(&json).expect("valid JSONL event");
        assert_eq!(value["type"], "agent_live");
        assert_eq!(value["event"]["kind"]["type"], "thinking_delta");
        assert_eq!(
            value["event"]["kind"]["text"],
            "checking the client boundary"
        );
    }
}
